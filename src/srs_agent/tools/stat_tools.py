"""v7.0-Lean 参数化确定性统计工具引擎（Pure Python stdlib + DuckDB，零 scipy/numpy 依赖）。

导出契约：
- `STAT_TOOL_OPS`: 6 大确定性统计原语名称元组；
- `run_stat_tool(rt, *, op, dataset_ids, params=None, mounts=None, scope=None) -> ToolArtifact`；
- 纯 Python 统计原语（单测直调，误差 < 1e-4 vs scipy 参考公式，固定随机种子 seed=42）：
  - `mann_whitney_u_test(a, b)`（含精确同秩 ties 修正与连续性校正 + Cliff's delta）
  - `ks_2samp_test(a, b)`（精确经验 CDF 最大距离 D + Kolmogorov 渐近级数 P 值）
  - `bootstrap_diff_ci(a, b, *, is_dbm=False, n_boot=1000, alpha=0.05, seed=42)`（支持 dBm 线性域功率均值）
  - `validate_where_fragment(where_sql, view="v_l1_srs_valid")`（SYS-02 强制 AST 护栏）

符号方向约定：
- 双样本原语 `mann_whitney_u_test(a, b)` 与 `bootstrap_diff_ci(a, b)` 均采用 `first - second`（即 `a` 相对 `b`：
  `a > b` 时 `z_score > 0`、`cliffs_delta > 0`、`diff_mean > 0`、`diff_median > 0`）；
- `op="compare_groups"` 以 `label_a` 为基线组、`label_b` 为目标组，统一按 `B - A`（目标减基线）计算所有差值与效应量，
  与 `data/metrics.py::compute_ab_comparison`（`delta_b_minus_a`）口径 100% 一致。
"""

from __future__ import annotations

import collections
import inspect
import math
import random
import re
import time
from typing import Any, Literal, Sequence

import duckdb

from ..data.duckdb_session import open_session_duckdb, resolve_session_scs_khz
from ..data.header_norm import ARRAY_COL_RE, sql_ident
from ..data.metrics import (
    LINEAR_POWER_MAX_DBM,
    LINEAR_POWER_MIN_DBM,
    compute_activation_ratios_three_tier,
    is_linear_power_field,
)
from ..data.waveform import scan_changepoints, scan_co_moving_metrics
from ..knowledge.causal_graph import find_causal_graph_for_metric
from ..reporting.chart_spec import (
    build_heatmap_chart_spec,
    build_pie_or_bar_chart_spec,
    build_scatter_chart_spec,
)
from ..safe_sql import (
    ALLOWED_VIEWS,
    UnsafeSqlError,
    _lex_strip_sql,
    analyze_and_validate_readonly_sql,
    validate_readonly_sql,
)
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    AnalyzeSeriesOp,
    ArtifactRef,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ClaimableMetric,
    ComputeStatsOp,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
    safe_json_dumps,
    sanitize_json_value,
)
from .analyze_series import run_analyze_series
from .compute_stats import _detect_tdd_remote_cli_decay, run_compute_stats
from .joint_analysis import run_joint_ambr_analysis
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint
from .render_chart import render_causal_coupling_chart, run_render_chart

STAT_TOOL_OPS: tuple[str, ...] = (
    "compare_groups",
    "audit_confounders",
    "decision_stump_scan",
    "co_moving_causal_scan",
    "array_channel_stats",
    "domain_workflow",
)

CAUSAL_PROBE_OPS: tuple[str, ...] = (
    "anchor_anomaly_window",
    "decompose_window_contrast",
    "scan_t0_switches_and_comutations",
)

ALL_STAT_TOOL_OPS: tuple[str, ...] = STAT_TOOL_OPS + CAUSAL_PROBE_OPS

MAX_STAT_CLAIMS: int = 24
MAX_DOMAIN_WORKFLOW_CLAIMS: int = 200


def _open_session_duckdb_compat(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    catalog_sentinels: dict[str, list[Any]] | None = None,
) -> Any:
    """兼容调用 open_session_duckdb：若底层支持 catalog 参数则自动透传 rt.catalog，确保 scale/CODE_AGENT 哨兵/arrays list_transform 生效。"""
    kwargs: dict[str, Any] = {
        "dataset_ids": dataset_ids,
        "mounts": mounts,
        "scope": scope,
        "catalog_sentinels": catalog_sentinels,
        "threads": rt.settings.duckdb_threads,
        "memory_limit": rt.settings.duckdb_memory_limit,
    }
    try:
        if "catalog" in inspect.signature(open_session_duckdb).parameters and getattr(rt, "catalog", None) is not None:
            kwargs["catalog"] = rt.catalog
    except Exception:
        pass
    return open_session_duckdb(rt.db, **kwargs)

_SQRT_2: float = math.sqrt(2.0)
_SQRT_2PI: float = math.sqrt(2.0 * math.pi)

# 树桩与坐标防泄漏：禁止纳入相关性归因或无监督树桩的坐标/身份/单调递增列
_NON_PHYSICAL_COORD_COLS_LOWER: frozenset[str] = frozenset(
    {
        "record_id",
        "file_row_id",
        "radio_slot",
        "frmnum",
        "tti",
        "slotidx",
        "slotid",
        "subfrmnum",
        "slot_in_frame",
        "wall_time_ms",
        "wall_time_hms",
        "radio_time_label",
        "ts_epoch_ms",
        "ts_rel_sec",
        "sounding_round_id",
        "uwtticnt1",
        "uwtime",
        "uwdate",
        "timestamp",
        "time_ms",
        "epoch_ms",
        "dataset_id",
        "file_id",
        "crnti",
        "segment_id",
        "domain_id",
        "flow_status",
        "csv_structure_status",
        "alias_label",
        "role_arm",
        "row_id",
        "line_no",
        "seq",
        "index",
    }
)

_CORR_EXTRA_EXCLUDE_LOWER: frozenset[str] = _NON_PHYSICAL_COORD_COLS_LOWER | frozenset(
    {
        "cell_key",
        "cell_id",
        "logiccellid",
        "l2phycellinst",
    }
)

_DEFAULT_CONFOUNDER_CANDIDATES: tuple[str, ...] = (
    "freqUserRbNum",
    "bwpId",
    "compFlag",
    "rxAntNum",
    "ueLayerNum",
    "txAntNum",
    "preSinr",
    "preSinr_round_p50",
    "spfPreSinr",
    "preSinrUeCurr",
    "usrRsrp",
    "usrRsrp_round_dbm",
    "cell_key",
    "cell_id",
    "taValue",
    "ulPrbNum",
    "schedRank",
    "schRank",
    "ambr",
    "srsUeNiDb",
)

# V-68 (W3-F1 T1): 无论调用方是否显式指定 candidate_confounders，始终并入当前视图存在的核心强弱场/带宽混杂列
_CORE_FIELD_CONFOUNDERS: tuple[str, ...] = (
    "preSinr",
    "preSinr_round_p50",
    "spfPreSinr",
    "usrRsrp",
    "usrRsrp_round_dbm",
    "freqUserRbNum",
)

_PSEUDO_NON_MEASUREMENT_UNITS_LOWER: frozenset[str] = frozenset(
    {"raw", "id", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "none", "null"}
)


def _sanitize_display_unit(unit: str | None) -> str:
    """剥离伪单位（raw/id/flag/enum 等非物理量纲），防止泄漏至 ClaimableMetric 与摘要。"""
    u = str(unit or "").strip()
    if u.lower() in _PSEUDO_NON_MEASUREMENT_UNITS_LOWER:
        return ""
    return u

_CATEGORICAL_CONFOUNDER_LOWER: frozenset[str] = frozenset(
    {
        "bwpid",
        "compflag",
        "cell_key",
        "cell_id",
        "ambr",
        "role_arm",
        "ktcidx",
        "symidx",
        "uelayernum",
        "rxantnum",
        "txantnum",
    }
)

_ANTENNA_INDEXED_ARRAY_LOWER: frozenset[str] = frozenset(
    {
        "isrsrp",
        "antsinr",
        "antrsrp",
        "antni",
        "antpwr",
        "rxantrsrp",
        "rxantni",
        "rxantsinr",
    }
)

_NUMERIC_DUCKDB_TYPES: tuple[str, ...] = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "FLOAT",
    "DOUBLE",
    "DECIMAL",
    "REAL",
    "INT",
)

_WORKFLOW_ALIASES: dict[str, str] = {
    "spf_audit": "spf_audit",
    "activation_ratio": "spf_audit",
    "changepoint": "changepoint",
    "changepoint_diagnose": "changepoint",
    "joint_l1_l2": "joint_l1_l2",
    "joint_ambr_5step": "joint_l1_l2",
    "joint_l1_l2_ambr": "joint_l1_l2",
    "tdd_cli": "tdd_cli",
    "tdd_cli_scan": "tdd_cli",
    "tdd_cli_interference": "tdd_cli",
    "ta_causal": "ta_causal",
    "ta_causal_graph": "ta_causal",
    "waveform_suite": "waveform_suite",
    "waveform": "waveform_suite",
    "multi_stream_waveform": "waveform_suite",
    "vector_waveform": "waveform_suite",
}

_RATIO_NAME_RE = re.compile(r"(pct|ratio|rate)", re.IGNORECASE)


# ---------------------------------------------------------------------------
# 1. Pure-Python 统计基础原语（零 scipy / numpy 依赖，精度 < 1e-4）
# ---------------------------------------------------------------------------


def _clean_numeric_seq(vals: Sequence[Any], *, is_dbm: bool = False) -> list[float]:
    out: list[float] = []
    for v in vals:
        if v is None or isinstance(v, bool):
            continue
        try:
            fv = float(v)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(fv):
            continue
        if is_dbm and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM):
            continue
        out.append(fv)
    return out


def quantile_linear(sorted_vals: Sequence[float], q: float) -> float:
    """线性插值分位数（与 DuckDB QUANTILE_CONT / NumPy linear 完全一致）。"""
    n = len(sorted_vals)
    if n == 0:
        raise ValueError("Cannot compute quantile of an empty sequence")
    if n == 1:
        return float(sorted_vals[0])
    q_clamped = min(1.0, max(0.0, float(q)))
    pos = q_clamped * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return float(sorted_vals[lo])
    frac = pos - lo
    return float(sorted_vals[lo]) * (1.0 - frac) + float(sorted_vals[hi]) * frac


def rf_linear_power_mean(values: Sequence[float]) -> float | None:
    """5G 射频绝对功率线性域均值 10*log10(mean(10^(x/10)))，严格过滤 [-200, 100] dBm 防溢出。"""
    valid = _clean_numeric_seq(values, is_dbm=True)
    if not valid:
        return None
    avg_lin = sum(10.0 ** (x / 10.0) for x in valid) / len(valid)
    if avg_lin <= 0.0 or not math.isfinite(avg_lin):
        return None
    res = 10.0 * math.log10(avg_lin)
    return res if math.isfinite(res) else None


def _rank_with_ties(values: Sequence[float]) -> tuple[list[float], list[int]]:
    """计算 1-indexed 平均秩（mid-rank）并返回每个同秩组大小 t > 1 列表。"""
    n = len(values)
    indexed = sorted(enumerate(values), key=lambda kv: kv[1])
    ranks = [0.0] * n
    tie_sizes: list[int] = []
    i = 0
    while i < n:
        j = i
        vi = indexed[i][1]
        while j + 1 < n and indexed[j + 1][1] == vi:
            j += 1
        t = j - i + 1
        avg_r = (i + j) * 0.5 + 1.0
        for k in range(i, j + 1):
            ranks[indexed[k][0]] = avg_r
        if t > 1:
            tie_sizes.append(t)
        i = j + 1
    return ranks, tie_sizes


def pearson_corr(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """纯 Python Pearson 线性相关系数。"""
    n = len(xs)
    if n < 3 or n != len(ys):
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    sxx = 0.0
    syy = 0.0
    sxy = 0.0
    for x, y in zip(xs, ys):
        dx = x - mx
        dy = y - my
        sxx += dx * dx
        syy += dy * dy
        sxy += dx * dy
    denom = math.sqrt(sxx * syy)
    if denom <= 1e-15 or not math.isfinite(denom):
        return None
    r = max(-1.0, min(1.0, sxy / denom))
    return r if math.isfinite(r) else None


def spearman_rank_corr(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """纯 Python 含同秩修正的 Spearman 秩相关系数。"""
    if len(xs) < 3 or len(xs) != len(ys):
        return None
    rx, _ = _rank_with_ties(xs)
    ry, _ = _rank_with_ties(ys)
    return pearson_corr(rx, ry)


def _approx_corr_pvalue(r: float | None, n: int) -> float | None:
    """基于 Fisher-z / Student-t 正态近似的双侧相关显著性 P 值。"""
    if r is None or n < 4:
        return None
    ar = abs(r)
    if ar >= 1.0 - 1e-12:
        return 0.0
    df = n - 2
    t_stat = ar * math.sqrt(df / max(1e-15, 1.0 - ar * ar))
    # Wallace / Bailey 近似将 t(df) 映射到标准正态 z（对 df>=3 均精确）
    z_equiv = math.sqrt(df * math.log1p((t_stat * t_stat) / df)) * (1.0 - 1.0 / (4.0 * df))
    p = math.erfc(max(0.0, z_equiv) / _SQRT_2)
    return min(1.0, max(0.0, p))


def mann_whitney_u_test(a: Sequence[float], b: Sequence[float]) -> dict[str, float]:
    """双样本 Mann-Whitney U 非参数检验（含精确同秩 ties 方差修正、连续性校正与 Cliff's delta）。

    与 `scipy.stats.mannwhitneyu(a, b, alternative='two-sided', method='asymptotic', use_continuity=True)`
    数值一致（误差 < 1e-10）。`u_stat` 为样本 `a` 对应的 U1；`cliffs_delta = 2*U1/(n1*n2) - 1`
    在 `a > b` 时为正，在 `a < b` 时为负。
    """
    ca = _clean_numeric_seq(a)
    cb = _clean_numeric_seq(b)
    n1 = len(ca)
    n2 = len(cb)
    if n1 == 0 or n2 == 0:
        return {
            "u_stat": 0.0,
            "z_score": 0.0,
            "p_value": 1.0,
            "cliffs_delta": 0.0,
        }

    # 联合排序并计算精确平均秩与同秩修正项
    combined: list[tuple[float, int]] = [(v, 0) for v in ca] + [(v, 1) for v in cb]
    combined.sort(key=lambda item: item[0])

    n_total = n1 + n2
    rank_sum_a = 0.0
    tie_cubic_sum = 0.0
    i = 0
    while i < n_total:
        j = i
        vi = combined[i][0]
        cnt_a = 1 if combined[i][1] == 0 else 0
        while j + 1 < n_total and combined[j + 1][0] == vi:
            j += 1
            if combined[j][1] == 0:
                cnt_a += 1
        t = j - i + 1
        avg_rank = (i + j) * 0.5 + 1.0
        rank_sum_a += cnt_a * avg_rank
        if t > 1:
            tie_cubic_sum += float(t * (t * t - 1))
        i = j + 1

    u1 = rank_sum_a - (n1 * (n1 + 1)) * 0.5
    # 浮点舍入保护
    u1 = max(0.0, min(float(n1 * n2), u1))
    mu = (n1 * n2) * 0.5
    cliffs_delta = (2.0 * u1) / float(n1 * n2) - 1.0
    cliffs_delta = max(-1.0, min(1.0, cliffs_delta))

    if n_total <= 1:
        return {
            "u_stat": float(u1),
            "z_score": 0.0,
            "p_value": 1.0,
            "cliffs_delta": float(cliffs_delta),
        }

    tie_corr = tie_cubic_sum / float(n_total * (n_total - 1))
    var_u = (n1 * n2 / 12.0) * ((n_total + 1.0) - tie_corr)
    if var_u <= 1e-15:
        return {
            "u_stat": float(u1),
            "z_score": 0.0,
            "p_value": 1.0,
            "cliffs_delta": float(cliffs_delta),
        }

    sigma = math.sqrt(var_u)
    diff = u1 - mu
    abs_diff = abs(diff)
    if abs_diff <= 0.5:
        z_score = 0.0
        p_value = 1.0
    else:
        z_mag = (abs_diff - 0.5) / sigma
        z_score = math.copysign(z_mag, diff)
        p_value = min(1.0, max(0.0, math.erfc(z_mag / _SQRT_2)))

    return {
        "u_stat": float(u1),
        "z_score": float(z_score),
        "p_value": float(p_value),
        "cliffs_delta": float(cliffs_delta),
    }


def _kolmogorov_sf(x: float) -> float:
    """Kolmogorov 分布右尾概率 P(K > x)，与 scipy.stats.kstwobign.sf(x) 一致（精度 < 1e-12）。"""
    if x <= 0.0:
        return 1.0
    if x < 0.05:
        return 1.0
    if x < 0.27:
        # Jacobi theta 变换：对小 x 在 3~4 项内达双精度收敛
        inv_8x2 = (math.pi * math.pi) / (8.0 * x * x)
        total = 0.0
        for k in range(1, 20):
            odd = 2 * k - 1
            term = math.exp(-(odd * odd) * inv_8x2)
            total += term
            if term < 1e-16:
                break
        cdf = (_SQRT_2PI / x) * total
        return min(1.0, max(0.0, 1.0 - cdf))

    # 大/中等 x：标准交替 Kolmogorov 级数 2 * sum_{k=1}^inf (-1)^(k-1) exp(-2 k^2 x^2)
    x2 = -2.0 * x * x
    total = 0.0
    for k in range(1, 250):
        term = math.exp(x2 * (k * k))
        if k & 1:
            total += term
        else:
            total -= term
        if term < 1e-16:
            break
    return min(1.0, max(0.0, 2.0 * total))


def ks_2samp_test(a: Sequence[float], b: Sequence[float]) -> dict[str, float]:
    """双样本 Kolmogorov-Smirnov 检验（精确经验 CDF 最大距离 D + Kolmogorov 渐近级数 P 值）。

    与 `scipy.stats.ks_2samp(a, b, method='asymp')` 一致（误差 < 1e-10）。
    """
    sa = sorted(_clean_numeric_seq(a))
    sb = sorted(_clean_numeric_seq(b))
    n1 = len(sa)
    n2 = len(sb)
    if n1 == 0 or n2 == 0:
        return {
            "ks_stat": 0.0,
            "d_stat": 0.0,
            "p_value": 1.0,
        }

    i = 0
    j = 0
    d_max = 0.0
    while i < n1 and j < n2:
        va = sa[i]
        vb = sb[j]
        if va < vb:
            while i < n1 and sa[i] == va:
                i += 1
        elif vb < va:
            while j < n2 and sb[j] == vb:
                j += 1
        else:
            while i < n1 and sa[i] == va:
                i += 1
            while j < n2 and sb[j] == vb:
                j += 1
        diff = abs(i / n1 - j / n2)
        if diff > d_max:
            d_max = diff

    en = (n1 * n2) / float(n1 + n2)
    p_value = _kolmogorov_sf(d_max * math.sqrt(en))
    return {
        "ks_stat": float(d_max),
        "d_stat": float(d_max),
        "p_value": float(p_value),
    }


def bootstrap_diff_ci(
    a: Sequence[float],
    b: Sequence[float],
    *,
    is_dbm: bool = False,
    n_boot: int = 1000,
    alpha: float = 0.05,
    seed: int = 42,
) -> dict[str, float]:
    """固定种子双样本非参数 Bootstrap 差值置信区间（默认 seed=42，计算 a - b）。

    当 `is_dbm=True` 时过滤 `[-200, 100]` dBm 并按线性功率域均值 `10*log10(mean(10^(x/10)))`
    计算 `diff_mean` 及 `ci_low`/`ci_high`，同时输出 `diff_median` 与 `median_ci_low`/`median_ci_high`。
    """
    ca = _clean_numeric_seq(a, is_dbm=is_dbm)
    cb = _clean_numeric_seq(b, is_dbm=is_dbm)
    na = len(ca)
    nb = len(cb)
    if na == 0 or nb == 0:
        return {
            "diff_mean": 0.0,
            "diff_median": 0.0,
            "ci_low": 0.0,
            "ci_high": 0.0,
            "median_ci_low": 0.0,
            "median_ci_high": 0.0,
        }

    sa = sorted(ca)
    sb = sorted(cb)
    med_a = quantile_linear(sa, 0.5)
    med_b = quantile_linear(sb, 0.5)
    diff_median = med_a - med_b

    if is_dbm:
        lin_a = [10.0 ** (x / 10.0) for x in ca]
        lin_b = [10.0 ** (x / 10.0) for x in cb]
        mean_a = 10.0 * math.log10(sum(lin_a) / na)
        mean_b = 10.0 * math.log10(sum(lin_b) / nb)
    else:
        lin_a = []
        lin_b = []
        mean_a = sum(ca) / na
        mean_b = sum(cb) / nb
    diff_mean = mean_a - mean_b

    n_iter = max(10, int(n_boot))
    rng = random.Random(int(seed))
    boot_means: list[float] = []
    boot_meds: list[float] = []

    if is_dbm:
        # 索引抽样同时驱动线性均值与中位数，避免每次重算 10^(x/10)
        idx_a_pool = list(range(na))
        idx_b_pool = list(range(nb))
        for _ in range(n_iter):
            ia = rng.choices(idx_a_pool, k=na)
            ib = rng.choices(idx_b_pool, k=nb)
            la = sum(lin_a[k] for k in ia) / na
            lb = sum(lin_b[k] for k in ib) / nb
            boot_means.append(10.0 * math.log10(la) - 10.0 * math.log10(lb))
            ba_sorted = sorted(ca[k] for k in ia)
            bb_sorted = sorted(cb[k] for k in ib)
            boot_meds.append(quantile_linear(ba_sorted, 0.5) - quantile_linear(bb_sorted, 0.5))
    else:
        for _ in range(n_iter):
            ba = rng.choices(ca, k=na)
            bb = rng.choices(cb, k=nb)
            boot_means.append((sum(ba) / na) - (sum(bb) / nb))
            ba.sort()
            bb.sort()
            boot_meds.append(quantile_linear(ba, 0.5) - quantile_linear(bb, 0.5))

    boot_means.sort()
    boot_meds.sort()
    q_lo = max(0.0, min(0.5, float(alpha) * 0.5))
    q_hi = 1.0 - q_lo

    return {
        "diff_mean": float(diff_mean),
        "diff_median": float(diff_median),
        "ci_low": float(quantile_linear(boot_means, q_lo)),
        "ci_high": float(quantile_linear(boot_means, q_hi)),
        "median_ci_low": float(quantile_linear(boot_meds, q_lo)),
        "median_ci_high": float(quantile_linear(boot_meds, q_hi)),
    }


# ---------------------------------------------------------------------------
# 2. SYS-02 强制 WHERE 片段 AST 护栏与公共辅助函数
# ---------------------------------------------------------------------------


def validate_where_fragment(where_sql: str, view: str = "v_l1_srs_valid") -> str:
    """SYS-02 强制 AST 护栏：校验 WHERE 条件片段，阻断分号、括号逃逸、子查询越权及系统/文件函数。"""
    clean_view = str(view or "v_l1_srs_valid").strip().lower()
    if clean_view not in ALLOWED_VIEWS:
        raise UnsafeSqlError(
            f"禁止在非白名单视图 {view!r} 上执行条件过滤（允许视图: {sorted(ALLOWED_VIEWS)}）"
        )
    raw = str(where_sql or "").strip()
    if not raw:
        return "TRUE"

    # 1. 词法级括号平衡与分号检查：彻底阻断 `1=1) OR (1=1` / `1=1) UNION ALL ...` 逃逸
    stripped, semi_positions = _lex_strip_sql(raw)
    if semi_positions or ";" in stripped:
        raise UnsafeSqlError("WHERE 条件片段禁止包含分号或多语句")
    depth = 0
    for ch in stripped:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                raise UnsafeSqlError("WHERE 条件片段检测到非法提前闭合括号（疑似子句逃逸）")
    if depth != 0:
        raise UnsafeSqlError("WHERE 条件片段存在未闭合括号")

    # 2. 强制通过 safe_sql.validate_readonly_sql 校验标准探针与围栏探针
    validate_readonly_sql(
        f"SELECT 1 FROM {clean_view} WHERE ({raw})",
        allowed_views=ALLOWED_VIEWS,
        enforce_dbm_guard=False,
    )
    validate_readonly_sql(
        f"SELECT 1 FROM {clean_view} WHERE (\n{raw}\n) AND (1 = 1)",
        allowed_views=ALLOWED_VIEWS,
        enforce_dbm_guard=False,
    )
    return raw


validate_safe_where_fragment = validate_where_fragment


def _normalize_mounts(mounts: Any) -> list[SessionDatasetMount] | None:
    if mounts is None:
        return None
    out: list[SessionDatasetMount] = []
    for item in mounts:
        if isinstance(item, SessionDatasetMount):
            out.append(item)
        elif isinstance(item, dict):
            d = dict(item)
            d.setdefault("session_id", "stat_session")
            out.append(SessionDatasetMount.model_validate(d))
    return out


def _normalize_scope(scope: Any) -> ScopeFilter | None:
    if scope is None:
        return None
    if isinstance(scope, ScopeFilter):
        return scope
    if isinstance(scope, dict):
        return ScopeFilter.model_validate(scope)
    return None


def _compact_digest(op: str, params: dict[str, Any]) -> str:
    compact = safe_json_dumps(params, sort_keys=True, separators=(",", ":"))
    return f"{op}:{compact}"[:220]


def _describe_view_cols(con: duckdb.DuckDBPyConnection, view: str) -> dict[str, str]:
    """返回视图 {col_name: UPPER_DUCKDB_TYPE} 映射（0 行元数据查询）。"""
    rows = con.execute(f"DESCRIBE {view}").fetchall()
    return {str(r[0]): str(r[1]).upper() for r in rows}


_COL_SHORTHAND_ALIASES: dict[str, tuple[str, ...]] = {
    "postsinr": ("postSinrPerUe[0]", "postSinrPerUe"),
    "bfgain": ("instBfSinrGain[0]", "instBfSinrGain"),
    "presinr": ("preSinr_round_p50",),
    "usrrsrp": ("usrRsrp_round_dbm",),
}


def _resolve_col_name(col: str | None, col_types: dict[str, str]) -> str | None:
    if not col:
        return None
    target = str(col).strip()
    if target in col_types:
        return target
    t_low = target.lower()
    lower_map = {real_c.lower(): real_c for real_c in col_types}
    if t_low in lower_map:
        return lower_map[t_low]
    # Scalarized [0] array column alias (e.g. postSinrPerUe -> postSinrPerUe[0])
    if "[" not in target:
        idx0_key = f"{t_low}[0]"
        if idx0_key in lower_map:
            return lower_map[idx0_key]
    # Shorthand alias fallback (only when exact/case-insensitive match is absent)
    for cand in _COL_SHORTHAND_ALIASES.get(t_low, ()):
        c_low = cand.lower()
        if c_low in lower_map:
            return lower_map[c_low]
    return None


def _is_numeric_duckdb_type(dtype: str) -> bool:
    u = str(dtype or "").upper()
    if "[" in u or "LIST" in u or "STRUCT" in u or "MAP" in u:
        return False
    return any(u.startswith(prefix) for prefix in _NUMERIC_DUCKDB_TYPES)


def _source_type_for_view(view: str) -> str:
    return "l2_537" if "l2_537" in view.lower() else "l1_srs"


def _detect_is_dbm(rt: ToolRuntime, col: str, view: str, explicit: bool | None) -> bool:
    if explicit is not None:
        return bool(explicit)
    st = _source_type_for_view(view)
    unit = rt.catalog.get_field_unit(col, st) or rt.catalog.get_field_unit(col, "l1_srs")
    if is_linear_power_field(col, unit=unit):
        return True
    meta = rt.catalog.get_field_meta(col, st) or rt.catalog.get_field_meta(col, "l1_srs")
    if isinstance(meta, dict):
        role = str(meta.get("physical_role") or "").upper()
        if role in ("SIGNAL_POWER", "INTERFERENCE_NOISE") and str(unit).strip().lower() != "db":
            return True
    return False


def _get_field_unit_safe(rt: ToolRuntime, col: str, view: str) -> str:
    st = _source_type_for_view(view)
    u = rt.catalog.get_field_unit(col, st) or rt.catalog.get_field_unit(col, "l1_srs") or ""
    return _sanitize_display_unit(u)


def _get_sentinels_set(rt: ToolRuntime, col: str, view: str) -> set[float]:
    st = _source_type_for_view(view)
    smap = rt.catalog.get_sentinels_map(st)
    vals = smap.get(col) or rt.catalog.get_sentinels_map("l1_srs").get(col) or []
    out: set[float] = set()
    for v in vals:
        try:
            out.add(float(v))
        except (TypeError, ValueError):
            pass
    return out


def _check_audit_row_count(con: duckdb.DuckDBPyConnection, meta: dict[str, Any]) -> int:
    if not meta.get("has_l1"):
        return 0
    try:
        row = con.execute("SELECT COUNT(*) FROM v_audit_rows").fetchone()
        return int(row[0] or 0) if row else 0
    except Exception:
        return 0


def _make_claim(
    *,
    path: str,
    value: float | int | str | None,
    unit: str,
    label: str,
    digest: str,
    sample_size: int | None,
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete",
    is_exact_ratio: bool = False,
) -> ClaimableMetric:
    clean_val = sanitize_json_value(value)
    return ClaimableMetric(
        metric_path=path,
        value=clean_val,
        unit=_sanitize_display_unit(unit),
        label=label,
        is_exact_ratio=is_exact_ratio,
        coverage_status=coverage_status,
        provenance_kind="stat_tool",
        sql_or_op_digest=digest,
        sample_size=int(sample_size) if sample_size is not None else None,
    )


def _round_opt(val: float | None, ndigits: int = 4) -> float | None:
    if val is None or not math.isfinite(val):
        return None
    return round(float(val), ndigits)


def _view_exists(con: duckdb.DuckDBPyConnection, view: str) -> bool:
    try:
        con.execute(f"DESCRIBE {view}")
        return True
    except Exception:
        return False


def _filter_samples(
    raw_vals: Sequence[Any],
    *,
    sentinels: set[float],
    is_dbm: bool,
) -> tuple[list[float], int]:
    """清洗 NaN/Inf、字典哨兵与 dBm 合法区间 [-200, 100]，返回 (valid_floats, excluded_cnt)。"""
    valid: list[float] = []
    excluded = 0
    for v in raw_vals:
        if v is None or isinstance(v, bool):
            continue
        try:
            fv = float(v)
        except (TypeError, ValueError):
            excluded += 1
            continue
        if not math.isfinite(fv):
            excluded += 1
            continue
        if sentinels and fv in sentinels:
            excluded += 1
            continue
        if is_dbm and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM):
            excluded += 1
            continue
        valid.append(fv)
    return valid, excluded


def _binary_entropy(pos: int, total: int) -> float:
    if total <= 0 or pos <= 0 or pos >= total:
        return 0.0
    p = pos / float(total)
    q = 1.0 - p
    return -(p * math.log2(p) + q * math.log2(q))


# ---------------------------------------------------------------------------
# 3. Op 1: compare_groups
# ---------------------------------------------------------------------------


def _exec_compare_groups(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    view = str(params.get("view") or "v_l1_srs_valid").strip().lower()
    metric_raw = str(params.get("metric_col") or params.get("metric") or "").strip()
    if not metric_raw:
        raise ValueError("compare_groups 缺少必填参数 metric_col")

    group_a_raw = params.get("group_a_where")
    group_b_raw = params.get("group_b_where")
    if not group_a_raw or not group_b_raw:
        raise ValueError("compare_groups 缺少必填参数 group_a_where / group_b_where")

    where_a = validate_where_fragment(str(group_a_raw), view=view)
    where_b = validate_where_fragment(str(group_b_raw), view=view)

    label_a = str(params.get("label_a") or params.get("group_a_label") or "A")
    label_b = str(params.get("label_b") or params.get("group_b_label") or "B")
    strata_raw = params.get("strata_col")
    min_n_warn = max(1, int(params.get("min_n_warn", 10)))
    n_boot = max(50, int(params.get("n_boot", 1000)))
    seed = int(params.get("seed", 42))
    explicit_dbm = params.get("is_dbm")
    if explicit_dbm is not None:
        explicit_dbm = bool(explicit_dbm)

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        if not _view_exists(con, view):
            raise ValueError(f"视图 {view} 在当前挂载数据集中不可用")

        col_types = _describe_view_cols(con, view)
        real_metric = _resolve_col_name(metric_raw, col_types)
        if not real_metric:
            raise ValueError(f"指标列 {metric_raw!r} 不存在于视图 {view}")

        real_strata = _resolve_col_name(str(strata_raw), col_types) if strata_raw else None
        if strata_raw and not real_strata:
            limitations.append(f"分层列 {strata_raw!r} 不存在于视图 {view}，跳过分层加权差值检验")

        is_dbm = _detect_is_dbm(rt, real_metric, view, explicit_dbm)
        unit = _get_field_unit_safe(rt, real_metric, view) or ("dBm" if is_dbm else "")
        diff_unit = "dB" if unit.lower() == "dbm" else unit
        sent_set = _get_sentinels_set(rt, real_metric, view)
        mq = sql_ident(real_metric)

        def _fetch_group(where_frag: str) -> tuple[list[float], dict[str, list[float]], int]:
            if real_strata:
                sq = sql_ident(real_strata)
                rows = con.execute(
                    f"SELECT TRY_CAST({mq} AS DOUBLE), CAST({sq} AS VARCHAR) "
                    f"FROM {view} WHERE ({where_frag}) AND {mq} IS NOT NULL"
                ).fetchall()
                vals: list[float] = []
                by_stratum: dict[str, list[float]] = collections.defaultdict(list)
                excl = 0
                for v_raw, s_raw in rows:
                    if v_raw is None:
                        continue
                    fv = float(v_raw)
                    if not math.isfinite(fv) or (sent_set and fv in sent_set) or (
                        is_dbm and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM)
                    ):
                        excl += 1
                        continue
                    vals.append(fv)
                    if s_raw is not None:
                        by_stratum[str(s_raw)].append(fv)
                return vals, dict(by_stratum), excl

            rows = con.execute(
                f"SELECT TRY_CAST({mq} AS DOUBLE) FROM {view} WHERE ({where_frag}) AND {mq} IS NOT NULL"
            ).fetchall()
            vals, excl = _filter_samples([r[0] for r in rows], sentinels=sent_set, is_dbm=is_dbm)
            return vals, {}, excl

        vals_a, strata_a, excl_a = _fetch_group(where_a)
        vals_b, strata_b, excl_b = _fetch_group(where_b)

    n_a = len(vals_a)
    n_b = len(vals_b)
    n_total = n_a + n_b
    small_sample_warning = min(n_a, n_b) < min_n_warn
    if small_sample_warning:
        limitations.append(
            f"[SMALL_SAMPLE] 存在小样本分组（{label_a} N={n_a}, {label_b} N={n_b} < {min_n_warn}），"
            "显著性检验功效受限，禁止下达绝对性能/配置缺陷定论。"
        )
    if excl_a + excl_b > 0:
        limitations.append(f"已自动过滤 {excl_a + excl_b} 条非有限/哨兵/超物理区间样本")

    def _group_stats(vals: list[float]) -> dict[str, float | None]:
        if not vals:
            return {"mean": None, "p50": None, "p95": None, "iqr": None}
        sv = sorted(vals)
        mean_v = rf_linear_power_mean(vals) if is_dbm else (sum(vals) / len(vals))
        p25 = quantile_linear(sv, 0.25)
        p50 = quantile_linear(sv, 0.50)
        p75 = quantile_linear(sv, 0.75)
        p95 = quantile_linear(sv, 0.95)
        return {
            "mean": _round_opt(mean_v, 4),
            "p50": _round_opt(p50, 4),
            "p95": _round_opt(p95, 4),
            "iqr": _round_opt(p75 - p25, 4),
        }

    st_a = _group_stats(vals_a)
    st_b = _group_stats(vals_b)

    # 统一采用 B - A（目标组减基线组）口径
    if n_a > 0 and n_b > 0:
        # 大样本时自动封顶 Bootstrap 迭代次以保障低延迟，小/中样本全量 n_boot
        eff_boot = min(n_boot, 400) if max(n_a, n_b) > 8000 else n_boot
        boot = bootstrap_diff_ci(vals_b, vals_a, is_dbm=is_dbm, n_boot=eff_boot, alpha=0.05, seed=seed)
        mw = mann_whitney_u_test(vals_b, vals_a)
        ks = ks_2samp_test(vals_b, vals_a)
        diff_mean = _round_opt(boot["diff_mean"], 4)
        diff_p50 = _round_opt(boot["diff_median"], 4)
        ci_low = _round_opt(boot["ci_low"], 4)
        ci_high = _round_opt(boot["ci_high"], 4)
        med_ci_low = _round_opt(boot["median_ci_low"], 4)
        med_ci_high = _round_opt(boot["median_ci_high"], 4)
        mw_p = _round_opt(mw["p_value"], 6)
        mw_u = _round_opt(mw["u_stat"], 2)
        mw_z = _round_opt(mw["z_score"], 4)
        cliffs_d = _round_opt(mw["cliffs_delta"], 4)
        ks_d = _round_opt(ks["ks_stat"], 4)
        ks_p = _round_opt(ks["p_value"], 6)
    else:
        diff_mean = diff_p50 = ci_low = ci_high = med_ci_low = med_ci_high = None
        mw_p = mw_u = mw_z = cliffs_d = ks_d = ks_p = None
        limitations.append("至少一组有效样本量为 0，无法计算双组显著性检验与差值置信区间")

    # 可选分层加权差值（Simpson's Paradox 检测）
    strata_summary: list[dict[str, Any]] = []
    weighted_diff_mean: float | None = None
    weighted_diff_p50: float | None = None
    simpson_reversal = False

    if real_strata and strata_a and strata_b:
        common_keys = sorted(set(strata_a.keys()) & set(strata_b.keys()))
        w_sum = 0.0
        dm_acc = 0.0
        dp_acc = 0.0
        rev_weight = 0.0
        rev_w_p50 = 0.0
        rev_c_p50 = 0
        rev_w_mean = 0.0
        rev_c_mean = 0
        for sk in common_keys:
            va_s = strata_a[sk]
            vb_s = strata_b[sk]
            if not va_s or not vb_s:
                continue
            sa_s = _group_stats(va_s)
            sb_s = _group_stats(vb_s)
            if sa_s["mean"] is None or sb_s["mean"] is None or sa_s["p50"] is None or sb_s["p50"] is None:
                continue
            dm_s = round(sb_s["mean"] - sa_s["mean"], 4)
            dp_s = round(sb_s["p50"] - sa_s["p50"], 4)
            w_s = float(len(va_s) + len(vb_s))
            w_sum += w_s
            dm_acc += w_s * dm_s
            dp_acc += w_s * dp_s
            strata_summary.append(
                {
                    "stratum": sk,
                    "n_a": len(va_s),
                    "n_b": len(vb_s),
                    "mean_a": sa_s["mean"],
                    "mean_b": sb_s["mean"],
                    "p50_a": sa_s["p50"],
                    "p50_b": sb_s["p50"],
                    "diff_mean": dm_s,
                    "diff_p50": dp_s,
                }
            )
            if diff_p50 is not None and abs(diff_p50) > 1e-6 and (dp_s * diff_p50 < 0):
                rev_w_p50 += w_s
                rev_c_p50 += 1
            if diff_mean is not None and abs(diff_mean) > 1e-6 and (dm_s * diff_mean < 0):
                rev_w_mean += w_s
                rev_c_mean += 1

        if w_sum > 0:
            weighted_diff_mean = round(dm_acc / w_sum, 4)
            weighted_diff_p50 = round(dp_acc / w_sum, 4)
            n_st = len(strata_summary)
            maj_cnt = max(1, (n_st + 1) // 2)
            p50_rev = (
                n_st >= 1
                and diff_p50 is not None
                and abs(diff_p50) > 1e-6
                and abs(weighted_diff_p50) > 1e-6
                and (weighted_diff_p50 * diff_p50 < 0)
                and rev_w_p50 > 0.5 * w_sum
                and rev_c_p50 >= maj_cnt
            )
            mean_rev = (
                n_st >= 1
                and diff_mean is not None
                and abs(diff_mean) > 1e-6
                and abs(weighted_diff_mean) > 1e-6
                and (weighted_diff_mean * diff_mean < 0)
                and rev_w_mean > 0.5 * w_sum
                and rev_c_mean >= maj_cnt
            )
            if p50_rev or mean_rev:
                simpson_reversal = True
                limitations.append(
                    f"[SIMPSON_PARADOX] 按 {real_strata} 分层后加权差值(P50={weighted_diff_p50}, Mean={weighted_diff_mean}) "
                    f"与总体差值(P50={diff_p50}, Mean={diff_mean}) 方向反转，存在显著混杂偏差！"
                )

    summary_dict: dict[str, Any] = {
        "op": "compare_groups",
        "view": view,
        "metric_col": real_metric,
        "unit": unit,
        "diff_unit": diff_unit,
        "is_dbm": is_dbm,
        "diff_convention": f"{label_b} - {label_a}",
        "label_a": label_a,
        "label_b": label_b,
        "n_a": n_a,
        "n_b": n_b,
        "mean_a": st_a["mean"],
        "mean_b": st_b["mean"],
        "p50_a": st_a["p50"],
        "p50_b": st_b["p50"],
        "p95_a": st_a["p95"],
        "p95_b": st_b["p95"],
        "iqr_a": st_a["iqr"],
        "iqr_b": st_b["iqr"],
        "diff_mean": diff_mean,
        "diff_p50": diff_p50,
        "ci_low": ci_low,
        "ci_high": ci_high,
        "median_ci_low": med_ci_low,
        "median_ci_high": med_ci_high,
        "mann_whitney": {
            "u_stat": mw_u,
            "z_score": mw_z,
            "p_value": mw_p,
            "cliffs_delta": cliffs_d,
        },
        "p_value": mw_p,
        "cliffs_delta": cliffs_d,
        "ks_d": ks_d,
        "ks_p": ks_p,
        "small_sample_warning": small_sample_warning,
        "strata_col": real_strata,
        "strata_summary": strata_summary,
        "weighted_stratified_diff_mean": weighted_diff_mean,
        "weighted_stratified_diff_p50": weighted_diff_p50,
        "simpson_reversal": simpson_reversal,
        "rows": [
            {
                "group": label_a,
                "n": n_a,
                "mean": st_a["mean"],
                "p50": st_a["p50"],
                "p95": st_a["p95"],
                "iqr": st_a["iqr"],
            },
            {
                "group": label_b,
                "n": n_b,
                "mean": st_b["mean"],
                "p50": st_b["p50"],
                "p95": st_b["p95"],
                "iqr": st_b["iqr"],
            },
        ],
    }

    mean_label = "线性功率均值" if is_dbm else "均值"
    claim_specs: list[tuple[str, Any, str, str, int]] = [
        ("$.n_a", n_a, "条", f"{label_a} 有效样本量 ({real_metric})", n_a),
        ("$.n_b", n_b, "条", f"{label_b} 有效样本量 ({real_metric})", n_b),
        ("$.mean_a", st_a["mean"], unit, f"{label_a} {real_metric} {mean_label}", n_a),
        ("$.mean_b", st_b["mean"], unit, f"{label_b} {real_metric} {mean_label}", n_b),
        ("$.p50_a", st_a["p50"], unit, f"{label_a} {real_metric} P50 中位数", n_a),
        ("$.p50_b", st_b["p50"], unit, f"{label_b} {real_metric} P50 中位数", n_b),
        ("$.p95_a", st_a["p95"], unit, f"{label_a} {real_metric} P95", n_a),
        ("$.p95_b", st_b["p95"], unit, f"{label_b} {real_metric} P95", n_b),
        ("$.diff_mean", diff_mean, diff_unit, f"{real_metric} {mean_label}差 ({label_b}-{label_a})", n_total),
        ("$.diff_p50", diff_p50, diff_unit, f"{real_metric} P50 中位数差 ({label_b}-{label_a})", n_total),
        ("$.ci_low", ci_low, diff_unit, f"{real_metric} 差值 95% Bootstrap CI 下界", n_total),
        ("$.ci_high", ci_high, diff_unit, f"{real_metric} 差值 95% Bootstrap CI 上界", n_total),
        ("$.p_value", mw_p, "", f"{real_metric} Mann-Whitney U 检验 P 值", n_total),
        ("$.cliffs_delta", cliffs_d, "", f"{real_metric} Cliff's delta 效应量 ({label_b} vs {label_a})", n_total),
        ("$.ks_d", ks_d, "", f"{real_metric} KS 双样本统计量 D", n_total),
        ("$.ks_p", ks_p, "", f"{real_metric} KS 检验 P 值", n_total),
    ]
    if weighted_diff_mean is not None:
        claim_specs.append(
            (
                "$.weighted_stratified_diff_mean",
                weighted_diff_mean,
                diff_unit,
                f"按 {real_strata} 分层加权{mean_label}差 ({label_b}-{label_a})",
                n_total,
            )
        )
    if weighted_diff_p50 is not None:
        claim_specs.append(
            (
                "$.weighted_stratified_diff_p50",
                weighted_diff_p50,
                diff_unit,
                f"按 {real_strata} 分层加权 P50 差 ({label_b}-{label_a})",
                n_total,
            )
        )

    for cpath, cval, cunit, clbl, cn in claim_specs[:MAX_STAT_CLAIMS]:
        if cval is not None:
            claims[cpath] = _make_claim(
                path=cpath,
                value=cval,
                unit=cunit,
                label=clbl,
                digest=digest,
                sample_size=cn,
                coverage_status=cov_status,
            )

    _du_sfx = f" {diff_unit}" if diff_unit else ""
    highlights = (
        f"compare_groups({real_metric}, {label_b} vs {label_a}): "
        f"N_A={n_a}, N_B={n_b}, P50={st_a['p50']}→{st_b['p50']} (Δ={diff_p50}{_du_sfx}), "
        f"{mean_label}={st_a['mean']}→{st_b['mean']} (Δ={diff_mean}{_du_sfx}, 95% CI [{ci_low}, {ci_high}]), "
        f"MW p={mw_p}, Cliff's δ={cliffs_d}, KS D={ks_d}"
    )
    if simpson_reversal:
        highlights += f"；警告：按 {real_strata} 分层出现辛普森悖论反转(分层ΔP50={weighted_diff_p50})"

    ev_type = EvidenceType.STRATIFIED_COMPARISON if real_strata else EvidenceType.GROUP_COMPARISON
    return rt.register_artifact(
        tool_name="stat_tool",
        op="compare_groups",
        evidence_type=ev_type,
        grain=DrillLevel.CELL,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="compare_groups",
            dataset_ids=dataset_ids,
            metrics=[real_metric],
            evidence_type=ev_type,
            drill_level=DrillLevel.CELL,
            scope=scope,
        ),
        row_count=n_total,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=summary_dict["rows"],
        units={real_metric: unit},
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# 4. Op 2: audit_confounders
# ---------------------------------------------------------------------------


def _exec_audit_confounders(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    view = str(params.get("view") or "v_l1_srs_valid").strip().lower()
    if view not in ALLOWED_VIEWS:
        raise UnsafeSqlError(f"非白名单视图: {view!r}")

    group_a_raw = params.get("group_a_where")
    group_b_raw = params.get("group_b_where")
    group_col_raw = params.get("group_col")
    target_metric_raw = params.get("target_metric") or params.get("metric_col") or params.get("target_col")
    cand_raw = params.get("candidate_confounders") or params.get("check_cols")
    strata_raw = params.get("strata_col")
    smd_threshold = float(params.get("smd_threshold", 0.25))
    tvd_threshold = float(params.get("tvd_threshold", 0.15))
    ks_alpha = float(params.get("ks_alpha", 0.01))

    if group_a_raw:
        validate_where_fragment(str(group_a_raw), view=view)
    if group_b_raw:
        validate_where_fragment(str(group_b_raw), view=view)

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        if not _view_exists(con, view):
            raise ValueError(f"视图 {view} 在当前挂载数据集中不可用")

        col_types = _describe_view_cols(con, view)

        # 解析双组 WHERE 条件（支持显式 group_a_where/group_b_where、group_col 或双数据集自动推演）
        if group_a_raw and group_b_raw:
            where_a = validate_where_fragment(str(group_a_raw), view=view)
            where_b = validate_where_fragment(str(group_b_raw), view=view)
        else:
            gcol = _resolve_col_name(str(group_col_raw), col_types) if group_col_raw else None
            if gcol is None:
                if "role_arm" in col_types:
                    arms = [
                        str(r[0])
                        for r in con.execute(
                            f"SELECT DISTINCT CAST(role_arm AS VARCHAR) FROM {view} WHERE role_arm IS NOT NULL"
                        ).fetchall()
                    ]
                    if "A" in arms and "B" in arms:
                        gcol = "role_arm"
                if gcol is None and "dataset_id" in col_types and len(dataset_ids) >= 2:
                    gcol = "dataset_id"
            if gcol is None:
                raise ValueError("audit_confounders 需要 group_a_where & group_b_where（或有效的 group_col / 双臂挂载）")
            gq = sql_ident(gcol)
            dvals = [
                str(r[0])
                for r in con.execute(
                    f"SELECT DISTINCT CAST({gq} AS VARCHAR) FROM {view} WHERE {gq} IS NOT NULL ORDER BY 1 LIMIT 8"
                ).fetchall()
            ]
            if "A" in dvals and "B" in dvals:
                va, vb = "A", "B"
            elif len(dvals) >= 2:
                va, vb = dvals[0], dvals[1]
            else:
                raise ValueError(f"分组列 {gcol!r} 有效取值不足 2 个，无法执行混杂对比审计")
            va_esc = va.replace("'", "''")
            vb_esc = vb.replace("'", "''")
            where_a = validate_where_fragment(f"CAST({gq} AS VARCHAR) = '{va_esc}'", view=view)
            where_b = validate_where_fragment(f"CAST({gq} AS VARCHAR) = '{vb_esc}'", view=view)

        real_target = _resolve_col_name(str(target_metric_raw), col_types) if target_metric_raw else None
        real_strata_req = _resolve_col_name(str(strata_raw), col_types) if strata_raw else None

        # 解析候选混杂因子列表
        if isinstance(cand_raw, (list, tuple)) and cand_raw:
            candidates = [
                rc
                for c in cand_raw
                if (rc := _resolve_col_name(str(c), col_types)) is not None
            ]
            # V-68 (W3-F1 T1): 即使显式指定 candidate_confounders（如 ["srsUeNiDb"]），
            # 仍强制并入当前视图存在的核心强弱场/带宽混杂列，防止漏检 preSinr 辛普森反转
            for core_c in _CORE_FIELD_CONFOUNDERS:
                rc = _resolve_col_name(core_c, col_types)
                if rc is not None and (real_target is None or rc.lower() != real_target.lower()):
                    candidates.append(rc)
        else:
            candidates = [
                rc
                for c in _DEFAULT_CONFOUNDER_CANDIDATES
                if (rc := _resolve_col_name(c, col_types)) is not None
                and (real_target is None or rc.lower() != real_target.lower())
            ]
        # 去重保序
        seen_c: set[str] = set()
        candidates = [c for c in candidates if not (c.lower() in seen_c or seen_c.add(c.lower()))]

        n_a_row = con.execute(f"SELECT COUNT(*) FROM {view} WHERE ({where_a})").fetchone()
        n_b_row = con.execute(f"SELECT COUNT(*) FROM {view} WHERE ({where_b})").fetchone()
        n_a_total = int(n_a_row[0] or 0) if n_a_row else 0
        n_b_total = int(n_b_row[0] or 0) if n_b_row else 0
        n_total = n_a_total + n_b_total

        confounder_details: list[dict[str, Any]] = []
        imbalanced_confounders: list[str] = []
        confounders_checked: list[str] = []

        def _audit_single_confounder(
            cur_view: str,
            cur_col_types: dict[str, str],
            cur_where_a: str,
            cur_where_b: str,
            col: str,
        ) -> dict[str, Any] | None:
            cq = sql_ident(col)
            dtype = cur_col_types[col]
            is_num_type = _is_numeric_duckdb_type(dtype)
            is_cat_hint = col.lower() in _CATEGORICAL_CONFOUNDER_LOWER or not is_num_type

            rows_a = [
                r[0]
                for r in con.execute(
                    f"SELECT {cq} FROM {cur_view} WHERE ({cur_where_a}) AND {cq} IS NOT NULL"
                ).fetchall()
            ]
            rows_b = [
                r[0]
                for r in con.execute(
                    f"SELECT {cq} FROM {cur_view} WHERE ({cur_where_b}) AND {cq} IS NOT NULL"
                ).fetchall()
            ]
            if not rows_a or not rows_b:
                return None

            sent_c = _get_sentinels_set(rt, col, cur_view)
            is_dbm_c = _detect_is_dbm(rt, col, cur_view, None)

            smd_val: float | None = None
            ks_d_val: float | None = None
            ks_p_val: float | None = None
            tvd_val: float | None = None
            max_prop_delta: float | None = None
            mean_a_c: float | None = None
            mean_b_c: float | None = None
            imbalance_score = 0.0
            imbalanced = False

            if is_num_type:
                fa, _ = _filter_samples(rows_a, sentinels=sent_c, is_dbm=is_dbm_c)
                fb, _ = _filter_samples(rows_b, sentinels=sent_c, is_dbm=is_dbm_c)
                if fa and fb:
                    ma_arith = sum(fa) / len(fa)
                    mb_arith = sum(fb) / len(fb)
                    ma_lin = rf_linear_power_mean(fa) if is_dbm_c else None
                    mb_lin = rf_linear_power_mean(fb) if is_dbm_c else None
                    ma = ma_lin if ma_lin is not None else ma_arith
                    mb = mb_lin if mb_lin is not None else mb_arith
                    mean_a_c = round(ma, 4)
                    mean_b_c = round(mb, 4)
                    va = sum((x - ma_arith) ** 2 for x in fa) / max(1, len(fa) - 1) if len(fa) > 1 else 0.0
                    vb = sum((x - mb_arith) ** 2 for x in fb) / max(1, len(fb) - 1) if len(fb) > 1 else 0.0
                    denom_df = max(1, len(fa) + len(fb) - 2)
                    pooled_var = ((max(0, len(fa) - 1) * va) + (max(0, len(fb) - 1) * vb)) / denom_df
                    s_pool = math.sqrt(max(0.0, pooled_var))
                    if s_pool > 1e-12:
                        smd_val = round((mb - ma) / s_pool, 4)
                    elif abs(mb - ma) > 1e-9:
                        smd_val = 999.0 if mb > ma else -999.0
                    else:
                        smd_val = 0.0
                    ks_res = ks_2samp_test(fb, fa)
                    ks_d_val = round(ks_res["ks_stat"], 4)
                    ks_p_val = round(ks_res["p_value"], 6)
                    imbalance_score = max(imbalance_score, abs(smd_val))
                    if abs(smd_val) >= smd_threshold or (ks_res["p_value"] < ks_alpha and ks_res["ks_stat"] >= 0.15):
                        imbalanced = True

            # 对分类列或低基数离散数值列同时计算 TVD / 最大占比差
            str_a = [str(v) for v in rows_a]
            str_b = [str(v) for v in rows_b]
            uniq_vals = set(str_a) | set(str_b)
            if is_cat_hint or len(uniq_vals) <= 20:
                ca_cnt = collections.Counter(str_a)
                cb_cnt = collections.Counter(str_b)
                na_c = float(len(str_a))
                nb_c = float(len(str_b))
                l1 = 0.0
                mpd = 0.0
                for uv in uniq_vals:
                    pa = ca_cnt[uv] / na_c
                    pb = cb_cnt[uv] / nb_c
                    d = abs(pb - pa)
                    l1 += d
                    if d > mpd:
                        mpd = d
                tvd_val = round(0.5 * l1, 4)
                max_prop_delta = round(mpd, 4)
                imbalance_score = max(imbalance_score, tvd_val * 2.0)
                if tvd_val >= tvd_threshold or max_prop_delta >= tvd_threshold:
                    imbalanced = True

            return {
                "column": col,
                "kind": "categorical" if (is_cat_hint and not is_num_type) else ("discrete_numeric" if len(uniq_vals) <= 20 else "numeric"),
                "n_a": len(rows_a),
                "n_b": len(rows_b),
                "mean_a": mean_a_c,
                "mean_b": mean_b_c,
                "smd": smd_val,
                "ks_d": ks_d_val,
                "ks_p": ks_p_val,
                "tvd": tvd_val,
                "max_prop_delta": max_prop_delta,
                "imbalanced": imbalanced,
                "_score": round(imbalance_score, 4),
            }

        for col in candidates:
            detail = _audit_single_confounder(view, col_types, where_a, where_b, col)
            if detail is None:
                continue
            confounders_checked.append(col)
            confounder_details.append(detail)

        def _resolve_aux_group_wheres(
            aux_view: str,
            aux_col_types: dict[str, str],
        ) -> tuple[str | None, str | None]:
            if view == aux_view:
                return where_a, where_b
            aux_wa: str | None = None
            aux_wb: str | None = None
            if group_a_raw and group_b_raw:
                try:
                    _wa = validate_where_fragment(str(group_a_raw), view=aux_view)
                    _wb = validate_where_fragment(str(group_b_raw), view=aux_view)
                    _ca = con.execute(f"SELECT COUNT(*) FROM {aux_view} WHERE ({_wa})").fetchone()
                    _cb = con.execute(f"SELECT COUNT(*) FROM {aux_view} WHERE ({_wb})").fetchone()
                    if _ca and _cb and int(_ca[0] or 0) > 0 and int(_cb[0] or 0) > 0:
                        aux_wa, aux_wb = _wa, _wb
                except Exception:
                    aux_wa, aux_wb = None, None
            if aux_wa is None or aux_wb is None:
                aux_gcol: str | None = _resolve_col_name(str(group_col_raw), aux_col_types) if group_col_raw else None
                if aux_gcol is None and "role_arm" in aux_col_types:
                    try:
                        _arms = [
                            str(r[0])
                            for r in con.execute(
                                f"SELECT DISTINCT CAST(role_arm AS VARCHAR) FROM {aux_view} WHERE role_arm IS NOT NULL"
                            ).fetchall()
                        ]
                        if "A" in _arms and "B" in _arms:
                            aux_gcol = "role_arm"
                    except Exception:
                        pass
                if aux_gcol is None and "dataset_id" in aux_col_types and len(dataset_ids) >= 2:
                    aux_gcol = "dataset_id"
                if aux_gcol:
                    _gq = sql_ident(aux_gcol)
                    try:
                        _dvals = [
                            str(r[0])
                            for r in con.execute(
                                f"SELECT DISTINCT CAST({_gq} AS VARCHAR) FROM {aux_view} WHERE {_gq} IS NOT NULL ORDER BY 1 LIMIT 8"
                            ).fetchall()
                        ]
                        if "A" in _dvals and "B" in _dvals:
                            _va, _vb = "A", "B"
                        elif len(_dvals) >= 2:
                            _va, _vb = _dvals[0], _dvals[1]
                        else:
                            _va, _vb = None, None
                        if _va is not None and _vb is not None:
                            aux_wa = validate_where_fragment(
                                f"CAST({_gq} AS VARCHAR) = '{_va.replace(chr(39), chr(39) * 2)}'", view=aux_view
                            )
                            aux_wb = validate_where_fragment(
                                f"CAST({_gq} AS VARCHAR) = '{_vb.replace(chr(39), chr(39) * 2)}'", view=aux_view
                            )
                    except Exception:
                        aux_wa, aux_wb = None, None
            return aux_wa, aux_wb

        # V-72: 当在 L2 视图 (v_l2_537_valid / v_l2_537_tti) 上执行混杂审计且同库挂载 L1 时，
        # 通过升级后的 v_segment_window (时间对齐 ASOF JOIN) 提前核查核心 L1 无线环境混杂因子 (preSinr/usrRsrp/srsUeNiDb)。
        is_l2_view = view in ("v_l2_537_valid", "v_l2_537_tti")
        seg_view = "v_segment_window"
        seg_col_types: dict[str, str] = {}
        seg_where_a: str | None = None
        seg_where_b: str | None = None
        if is_l2_view and _view_exists(con, "v_l1_srs_valid") and _view_exists(con, seg_view):
            seg_col_types = _describe_view_cols(con, seg_view)
            seg_where_a, seg_where_b = _resolve_aux_group_wheres(seg_view, seg_col_types)
            if seg_where_a and seg_where_b:
                for l1_cf in ("preSinr", "usrRsrp", "srsUeNiDb"):
                    rc_seg = _resolve_col_name(l1_cf, seg_col_types)
                    if rc_seg and not any(c.lower() == rc_seg.lower() for c in confounders_checked):
                        det_seg = _audit_single_confounder(seg_view, seg_col_types, seg_where_a, seg_where_b, rc_seg)
                        if det_seg is not None:
                            det_seg["source_view"] = seg_view
                            confounders_checked.append(rc_seg)
                            confounder_details.append(det_seg)

        # 按失衡严重度降序排列（Python Timsort 稳定：精确并列时保留原序，确保 freqUserRbNum 精确并列时胜出）
        confounder_details.sort(key=lambda d: (1 if d["imbalanced"] else 0, round(float(d["_score"]), 4)), reverse=True)
        imbalanced_confounders = [d["column"] for d in confounder_details if d["imbalanced"]]
        for d in confounder_details:
            d.pop("_score", None)

        # 若指定了 target_metric（或回退探测出主 KPI），执行辛普森悖论分层反转审计
        simpson_reversal = False
        primary_simpson_reversal = False
        companion_l1_simpson_reversal = False
        strata_summary: list[dict[str, Any]] = []
        eff_strata_col: str | None = real_strata_req
        overall_diff_p50: float | None = None
        overall_diff_mean: float | None = None
        stratified_diff_p50: float | None = None
        stratified_diff_mean: float | None = None
        target_unit = ""
        strat_sample_size = n_total
        companion_l1_simpson: dict[str, Any] | None = None
        l2_cross_strat_succeeded = False
        strat_source_view = view

        # V-68 (W3-F1 T1): 无论是否传入了不可解析的跨层 target_metric（如在 L1 视图传 L2 指标），
        # 只要 real_target 为空且检出强弱场混杂因子失衡，即自动回退主 KPI 完成辛普森反转审计
        if real_target is None:
            _field_conf_lower = {"presinr", "presinr_round_p50", "spfpresinr"}
            if any(c.lower() in _field_conf_lower for c in imbalanced_confounders):
                for _fallback_kpi in ("postSinrPerUe[0]", "postSinr", "instBfSinrGain[0]", "bfgain_min_stream_val"):
                    _cand_t = _resolve_col_name(_fallback_kpi, col_types)
                    if _cand_t and _is_numeric_duckdb_type(col_types[_cand_t]):
                        real_target = _cand_t
                        break

        def _run_stratified_check(
            cur_view: str,
            cur_col_types: dict[str, str],
            cur_where_a: str,
            cur_where_b: str,
            cur_target: str,
            cur_strata: str,
        ) -> dict[str, Any] | None:
            cur_target_is_dbm = _detect_is_dbm(rt, cur_target, cur_view, None)
            cur_target_unit = _get_field_unit_safe(rt, cur_target, cur_view) or ("dBm" if cur_target_is_dbm else "")
            cur_target_sent = _get_sentinels_set(rt, cur_target, cur_view)
            tq = sql_ident(cur_target)
            sq = sql_ident(cur_strata)
            s_is_num = _is_numeric_duckdb_type(cur_col_types[cur_strata])

            def _fetch_target_strata(where_frag: str) -> list[tuple[float, Any]]:
                qrows = con.execute(
                    f"SELECT TRY_CAST({tq} AS DOUBLE), {sq} FROM {cur_view} "
                    f"WHERE ({where_frag}) AND {tq} IS NOT NULL AND {sq} IS NOT NULL"
                ).fetchall()
                out_pairs: list[tuple[float, Any]] = []
                for tv, sv in qrows:
                    if tv is None:
                        continue
                    fv = float(tv)
                    if not math.isfinite(fv) or (cur_target_sent and fv in cur_target_sent):
                        continue
                    if cur_target_is_dbm and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM):
                        continue
                    out_pairs.append((fv, sv))
                return out_pairs

            pairs_a = _fetch_target_strata(cur_where_a)
            pairs_b = _fetch_target_strata(cur_where_b)
            if not pairs_a or not pairs_b:
                return None

            all_va = [p[0] for p in pairs_a]
            all_vb = [p[0] for p in pairs_b]
            sa_all = sorted(all_va)
            sb_all = sorted(all_vb)
            overall_p50_a = quantile_linear(sa_all, 0.5)
            overall_p50_b = quantile_linear(sb_all, 0.5)
            overall_mean_a = rf_linear_power_mean(all_va) if cur_target_is_dbm else (sum(all_va) / len(all_va))
            overall_mean_b = rf_linear_power_mean(all_vb) if cur_target_is_dbm else (sum(all_vb) / len(all_vb))
            ov_dp = round(overall_p50_b - overall_p50_a, 4)
            ov_dm = round(overall_mean_b - overall_mean_a, 4) if (overall_mean_a is not None and overall_mean_b is not None) else None

            # 连续高基数分层列按四分位分桶，低基数直接按精确值分层
            all_s_raw = [p[1] for p in pairs_a] + [p[1] for p in pairs_b]
            uniq_s = {str(x) for x in all_s_raw}
            bin_edges: list[float] | None = None
            if s_is_num and len(uniq_s) > 8:
                s_nums = sorted(float(x) for x in all_s_raw if math.isfinite(float(x)))
                if len(s_nums) >= 8:
                    bin_edges = [
                        quantile_linear(s_nums, 0.25),
                        quantile_linear(s_nums, 0.50),
                        quantile_linear(s_nums, 0.75),
                    ]

            def _stratum_label(sv: Any) -> str:
                if bin_edges is None:
                    return str(sv)
                fv = float(sv)
                if fv <= bin_edges[0]:
                    return f"Q1(<={bin_edges[0]:.2f})"
                if fv <= bin_edges[1]:
                    return f"Q2({bin_edges[0]:.2f}~{bin_edges[1]:.2f}]"
                if fv <= bin_edges[2]:
                    return f"Q3({bin_edges[1]:.2f}~{bin_edges[2]:.2f}]"
                return f"Q4(>{bin_edges[2]:.2f})"

            ga_map: dict[str, list[float]] = collections.defaultdict(list)
            gb_map: dict[str, list[float]] = collections.defaultdict(list)
            for tv, sv in pairs_a:
                ga_map[_stratum_label(sv)].append(tv)
            for tv, sv in pairs_b:
                gb_map[_stratum_label(sv)].append(tv)

            cur_strata_summary: list[dict[str, Any]] = []
            w_tot = 0.0
            dp_acc = 0.0
            dm_acc = 0.0
            rev_w_p50 = 0.0
            rev_c_p50 = 0
            rev_w_mean = 0.0
            rev_c_mean = 0
            for sk in sorted(set(ga_map.keys()) & set(gb_map.keys())):
                va_s = ga_map[sk]
                vb_s = gb_map[sk]
                if len(va_s) < 2 or len(vb_s) < 2:
                    continue
                p50_a_s = quantile_linear(sorted(va_s), 0.5)
                p50_b_s = quantile_linear(sorted(vb_s), 0.5)
                m_a_s = rf_linear_power_mean(va_s) if cur_target_is_dbm else (sum(va_s) / len(va_s))
                m_b_s = rf_linear_power_mean(vb_s) if cur_target_is_dbm else (sum(vb_s) / len(vb_s))
                dp_s = round(p50_b_s - p50_a_s, 4)
                dm_s = round(m_b_s - m_a_s, 4) if (m_a_s is not None and m_b_s is not None) else dp_s
                w_s = float(len(va_s) + len(vb_s))
                w_tot += w_s
                dp_acc += w_s * dp_s
                dm_acc += w_s * dm_s
                if ov_dp is not None and abs(ov_dp) > 1e-6 and (dp_s * ov_dp < 0):
                    rev_w_p50 += w_s
                    rev_c_p50 += 1
                if ov_dm is not None and abs(ov_dm) > 1e-6 and (dm_s * ov_dm < 0):
                    rev_w_mean += w_s
                    rev_c_mean += 1
                cur_strata_summary.append(
                    {
                        "stratum": sk,
                        "n_a": len(va_s),
                        "n_b": len(vb_s),
                        "p50_a": round(p50_a_s, 4),
                        "p50_b": round(p50_b_s, 4),
                        "mean_a": _round_opt(m_a_s, 4),
                        "mean_b": _round_opt(m_b_s, 4),
                        "diff_p50": dp_s,
                        "diff_mean": dm_s,
                    }
                )

            st_dp: float | None = None
            st_dm: float | None = None
            is_rev = False
            if w_tot > 0:
                st_dp = round(dp_acc / w_tot, 4)
                st_dm = round(dm_acc / w_tot, 4)
                n_st = len(cur_strata_summary)
                maj_cnt = max(1, (n_st + 1) // 2)
                p50_rev = (
                    ov_dp is not None
                    and abs(ov_dp) > 1e-6
                    and abs(st_dp) > 1e-6
                    and (st_dp * ov_dp < 0)
                    and rev_w_p50 > 0.5 * w_tot
                    and rev_c_p50 >= maj_cnt
                )
                mean_rev = (
                    ov_dm is not None
                    and abs(ov_dm) > 1e-6
                    and abs(st_dm) > 1e-6
                    and (st_dm * ov_dm < 0)
                    and rev_w_mean > 0.5 * w_tot
                    and rev_c_mean >= maj_cnt
                )
                is_rev = bool(p50_rev or mean_rev)

            return {
                "strata_col": cur_strata,
                "target_metric": cur_target,
                "target_unit": cur_target_unit,
                "overall_diff_p50": ov_dp,
                "overall_diff_mean": ov_dm,
                "stratified_diff_p50": st_dp,
                "stratified_diff_mean": st_dm,
                "strata_summary": cur_strata_summary,
                "simpson_reversal": is_rev,
                "n_total": len(pairs_a) + len(pairs_b),
            }

        checked_strat_pairs: set[tuple[str, str, str]] = set()
        if real_target:
            target_is_dbm = _detect_is_dbm(rt, real_target, view, None)
            target_unit = _get_field_unit_safe(rt, real_target, view) or ("dBm" if target_is_dbm else "")

            # V-72: 当审计 L2 视图上的 L2 目标列且 L1 已挂载时，优先通过 v_segment_window
            # 按时间对齐的 L1 preSinr（及用户指定的 L1 分层列）直接对请求的 L2 目标列执行分层对比，
            # 保留 L2 目标列作为主 target_metric / strata_summary / stratified_diff_*！
            if is_l2_view and seg_col_types and seg_where_a and seg_where_b:
                seg_target = _resolve_col_name(real_target, seg_col_types)
                if seg_target and _is_numeric_duckdb_type(seg_col_types[seg_target]):
                    seg_strata_cands: list[str] = []
                    seen_seg_s: set[str] = set()
                    seg_req_s = _resolve_col_name(str(strata_raw), seg_col_types) if strata_raw else None
                    for cand_s in (
                        ([seg_req_s] if seg_req_s else [])
                        + [_resolve_col_name(c, seg_col_types) for c in ("preSinr", "usrRsrp", "srsUeNiDb")]
                        + [_resolve_col_name(c, seg_col_types) for c in imbalanced_confounders]
                    ):
                        if (
                            cand_s
                            and cand_s in seg_col_types
                            and cand_s.lower() != seg_target.lower()
                            and cand_s.lower() not in seen_seg_s
                        ):
                            seen_seg_s.add(cand_s.lower())
                            seg_strata_cands.append(cand_s)

                    seg_first: dict[str, Any] | None = None
                    seg_win: dict[str, Any] | None = None
                    for sc in seg_strata_cands:
                        checked_strat_pairs.add((seg_view.lower(), sc.lower(), seg_target.lower()))
                        res_seg = _run_stratified_check(seg_view, seg_col_types, seg_where_a, seg_where_b, seg_target, sc)
                        if res_seg is None or not res_seg.get("strata_summary"):
                            continue
                        if seg_first is None:
                            seg_first = res_seg
                        if res_seg["simpson_reversal"]:
                            seg_win = res_seg
                            break
                    chosen_seg = seg_win or seg_first
                    if chosen_seg is not None:
                        l2_cross_strat_succeeded = True
                        strat_source_view = seg_view
                        eff_strata_col = chosen_seg["strata_col"]
                        target_unit = chosen_seg["target_unit"] or target_unit
                        overall_diff_p50 = chosen_seg["overall_diff_p50"]
                        overall_diff_mean = chosen_seg["overall_diff_mean"]
                        stratified_diff_p50 = chosen_seg["stratified_diff_p50"]
                        stratified_diff_mean = chosen_seg["stratified_diff_mean"]
                        strata_summary = chosen_seg["strata_summary"]
                        strat_sample_size = chosen_seg["n_total"]
                        primary_simpson_reversal = bool(chosen_seg["simpson_reversal"])
                        simpson_reversal = primary_simpson_reversal
                        if primary_simpson_reversal:
                            limitations.append(
                                f"[SIMPSON_PARADOX] 跨层时间对齐({seg_view})检出 L2 目标指标 {real_target} "
                                f"总体差值(P50={overall_diff_p50}, Mean={overall_diff_mean}) "
                                f"与按 L1 {eff_strata_col} 分层加权差值(P50={stratified_diff_p50}, Mean={stratified_diff_mean}) "
                                "发生方向反转！严禁直接依据未分层总体均值下达优劣定论。"
                            )

            # 单视图分层扫描（非跨层 L2 或 v_segment_window 无有效匹配行时）
            if not l2_cross_strat_succeeded:
                # V-68 (W3-F1 T1): 按 [请求 strata_col, *按失衡严重度排序的 imbalanced_confounders] 依次分层扫描；
                # 任一候选触发辛普森反转即锁定该胜出分层列，杜绝单列盲区
                strata_candidates: list[str] = []
                seen_st: set[str] = set()
                for sc in ([real_strata_req] if real_strata_req else []) + list(imbalanced_confounders):
                    if sc and sc in col_types and sc.lower() != real_target.lower() and sc.lower() not in seen_st:
                        seen_st.add(sc.lower())
                        strata_candidates.append(sc)
                if not strata_candidates and confounders_checked:
                    for sc in confounders_checked:
                        if sc in col_types and sc.lower() != real_target.lower():
                            strata_candidates.append(sc)
                            break

                first_res: dict[str, Any] | None = None
                winning_res: dict[str, Any] | None = None
                for sc in strata_candidates:
                    checked_strat_pairs.add((view.lower(), sc.lower(), real_target.lower()))
                    res_sc = _run_stratified_check(view, col_types, where_a, where_b, real_target, sc)
                    if res_sc is None:
                        continue
                    if first_res is None:
                        first_res = res_sc
                    if res_sc["simpson_reversal"]:
                        winning_res = res_sc
                        break

                chosen_res = winning_res or first_res
                if chosen_res is not None:
                    eff_strata_col = chosen_res["strata_col"]
                    target_unit = chosen_res["target_unit"] or target_unit
                    overall_diff_p50 = chosen_res["overall_diff_p50"]
                    overall_diff_mean = chosen_res["overall_diff_mean"]
                    stratified_diff_p50 = chosen_res["stratified_diff_p50"]
                    stratified_diff_mean = chosen_res["stratified_diff_mean"]
                    strata_summary = chosen_res["strata_summary"]
                    strat_sample_size = chosen_res["n_total"]
                    primary_simpson_reversal = bool(chosen_res["simpson_reversal"])
                    simpson_reversal = primary_simpson_reversal
                    if primary_simpson_reversal:
                        limitations.append(
                            f"[SIMPSON_PARADOX] 目标指标 {real_target} 总体差值(P50={overall_diff_p50}, Mean={overall_diff_mean}) "
                            f"与按 {eff_strata_col} 分层加权差值(P50={stratified_diff_p50}, Mean={stratified_diff_mean}) "
                            "发生方向反转！严禁直接依据未分层总体均值下达优劣定论。"
                        )
                elif eff_strata_col is None and strata_candidates:
                    eff_strata_col = strata_candidates[0]

        # V-73: 当主目标尚未检出辛普森反转且同库存在 v_l1_srs_valid 时，执行伴随 L1 preSinr -> postSinrPerUe[0]
        # 辛普森反转检查；结果严格隔离在 companion_l1_simpson 与 companion_l1_simpson_reversal 中，
        # 绝不覆写主 target_metric / strata_col / strata_summary / stratified_diff_*！
        if not primary_simpson_reversal and _view_exists(con, "v_l1_srs_valid"):
            l1_view = "v_l1_srs_valid"
            l1_col_types = col_types if view == l1_view else _describe_view_cols(con, l1_view)
            l1_pre_col: str | None = None
            for _cand_pre in ("preSinr", "preSinr_round_p50", "spfPreSinr"):
                _rc_pre = _resolve_col_name(_cand_pre, l1_col_types)
                if _rc_pre and _is_numeric_duckdb_type(l1_col_types[_rc_pre]):
                    l1_pre_col = _rc_pre
                    break
            l1_target_col: str | None = None
            for _cand_tgt in ("postSinrPerUe[0]", "postSinr", "instBfSinrGain[0]"):
                _rc_tgt = _resolve_col_name(_cand_tgt, l1_col_types)
                if _rc_tgt and _is_numeric_duckdb_type(l1_col_types[_rc_tgt]):
                    l1_target_col = _rc_tgt
                    break

            already_checked_exact = (
                bool(l1_pre_col and l1_target_col)
                and (l1_view.lower(), l1_pre_col.lower(), l1_target_col.lower()) in checked_strat_pairs
            )

            l1_where_a: str | None = None
            l1_where_b: str | None = None
            if not already_checked_exact and l1_pre_col and l1_target_col:
                l1_where_a, l1_where_b = _resolve_aux_group_wheres(l1_view, l1_col_types)

            if not already_checked_exact and l1_pre_col and l1_target_col and l1_where_a and l1_where_b:
                l1_res = _run_stratified_check(l1_view, l1_col_types, l1_where_a, l1_where_b, l1_target_col, l1_pre_col)
                if l1_res and l1_res["simpson_reversal"]:
                    l1_pre_detail = _audit_single_confounder(l1_view, l1_col_types, l1_where_a, l1_where_b, l1_pre_col)
                    if l1_pre_detail is not None:
                        l1_pre_detail.pop("_score", None)
                        l1_pre_detail["imbalanced"] = True
                        l1_pre_detail["source_view"] = l1_view
                        if not any(d["column"].lower() == l1_pre_col.lower() for d in confounder_details):
                            confounder_details.insert(0, l1_pre_detail)
                    if not any(c.lower() == l1_pre_col.lower() for c in confounders_checked):
                        confounders_checked.append(l1_pre_col)
                    if not any(c.lower() == l1_pre_col.lower() for c in imbalanced_confounders):
                        imbalanced_confounders.insert(0, l1_pre_col)

                    companion_l1_simpson_reversal = True
                    simpson_reversal = True
                    companion_l1_simpson = {
                        "view": l1_view,
                        "target_metric": l1_target_col,
                        "strata_col": l1_pre_col,
                        "simpson_reversal": True,
                        "overall_diff_p50": l1_res["overall_diff_p50"],
                        "overall_diff_mean": l1_res["overall_diff_mean"],
                        "stratified_diff_p50": l1_res["stratified_diff_p50"],
                        "stratified_diff_mean": l1_res["stratified_diff_mean"],
                        "strata_summary": l1_res["strata_summary"],
                        "n_total": l1_res["n_total"],
                    }
                    limitations.append(
                        f"[SIMPSON_PARADOX] 伴随 L1 ({l1_view}) 审计检出目标指标 {l1_target_col} 总体差值"
                        f"(P50={l1_res['overall_diff_p50']}, Mean={l1_res['overall_diff_mean']}) 与按 {l1_pre_col} 分层加权差值"
                        f"(P50={l1_res['stratified_diff_p50']}, Mean={l1_res['stratified_diff_mean']}) 发生方向反转！"
                        "严禁直接依据未分层总体均值下达优劣定论。"
                    )

    if imbalanced_confounders:
        limitations.append(
            f"检出 {len(imbalanced_confounders)} 个分布失衡混杂因子: {', '.join(imbalanced_confounders)}"
        )

    audit_event = {
        "op": "audit_confounders",
        "view": view,
        "strat_source_view": strat_source_view,
        "confounders_checked": confounders_checked,
        "imbalanced_confounders": imbalanced_confounders,
        "simpson_reversal": simpson_reversal,
        "primary_simpson_reversal": primary_simpson_reversal,
        "companion_l1_simpson_reversal": companion_l1_simpson_reversal,
        "strata_col": eff_strata_col,
        "target_metric": real_target,
        "overall_diff_p50": overall_diff_p50,
        "overall_diff_mean": overall_diff_mean,
        "stratified_diff_p50": stratified_diff_p50,
        "stratified_diff_mean": stratified_diff_mean,
        "strata_summary": strata_summary,
    }

    summary_dict: dict[str, Any] = {
        "op": "audit_confounders",
        "view": view,
        "strat_source_view": strat_source_view,
        "cross_layer_l2_stratified": l2_cross_strat_succeeded,
        "n_a": n_a_total,
        "n_b": n_b_total,
        "target_metric": real_target,
        "strata_col": eff_strata_col,
        "confounders_checked": confounders_checked,
        "imbalanced_confounders": imbalanced_confounders,
        "confounder_details": confounder_details,
        "simpson_reversal": simpson_reversal,
        "primary_simpson_reversal": primary_simpson_reversal,
        "companion_l1_simpson_reversal": companion_l1_simpson_reversal,
        "overall_diff_p50": overall_diff_p50,
        "overall_diff_mean": overall_diff_mean,
        "stratified_diff_p50": stratified_diff_p50,
        "stratified_diff_mean": stratified_diff_mean,
        "strata_summary": strata_summary,
        "audit_event": audit_event,
        "rows": confounder_details,
    }
    if companion_l1_simpson is not None:
        summary_dict["companion_l1_simpson"] = companion_l1_simpson

    diff_u = "dB" if target_unit.lower() == "dbm" else _sanitize_display_unit(target_unit)
    claims["$.confounders_checked_cnt"] = _make_claim(
        path="$.confounders_checked_cnt",
        value=len(confounders_checked),
        unit="个",
        label="已核查混杂协变量数",
        digest=digest,
        sample_size=n_total,
        coverage_status=cov_status,
    )
    claims["$.imbalanced_confounders_cnt"] = _make_claim(
        path="$.imbalanced_confounders_cnt",
        value=len(imbalanced_confounders),
        unit="个",
        label="检出分布失衡混杂因子数",
        digest=digest,
        sample_size=n_total,
        coverage_status=cov_status,
    )
    for item in confounder_details[:5]:
        cname = item["column"]
        if len(claims) >= MAX_STAT_CLAIMS - 8:
            break
        if item["smd"] is not None:
            claims[f"$.confounder.{cname}.smd"] = _make_claim(
                path=f"$.confounder.{cname}.smd",
                value=item["smd"],
                unit="",
                label=f"混杂因子 {cname} 标准化均值差 (SMD)",
                digest=digest,
                sample_size=item["n_a"] + item["n_b"],
                coverage_status=cov_status,
            )
        if item["tvd"] is not None and len(claims) < MAX_STAT_CLAIMS - 7:
            claims[f"$.confounder.{cname}.tvd"] = _make_claim(
                path=f"$.confounder.{cname}.tvd",
                value=item["tvd"],
                unit="",
                label=f"混杂因子 {cname} 分布总变差距离 (TVD)",
                digest=digest,
                sample_size=item["n_a"] + item["n_b"],
                coverage_status=cov_status,
            )

    if real_target:
        for cpath, cval, clbl in (
            ("$.overall_diff_p50", overall_diff_p50, f"{real_target} 未分层总体 P50 差值 (B-A)"),
            ("$.overall_diff_mean", overall_diff_mean, f"{real_target} 未分层总体均值差 (B-A)"),
            ("$.stratified_diff_p50", stratified_diff_p50, f"{real_target} 按 {eff_strata_col} 分层加权 P50 差值 (B-A)"),
            ("$.stratified_diff_mean", stratified_diff_mean, f"{real_target} 按 {eff_strata_col} 分层加权均值差 (B-A)"),
        ):
            if cval is not None and len(claims) < MAX_STAT_CLAIMS:
                claims[cpath] = _make_claim(
                    path=cpath,
                    value=cval,
                    unit=diff_u,
                    label=clbl,
                    digest=digest,
                    sample_size=strat_sample_size,
                    coverage_status=cov_status,
                )
        for st_item in strata_summary[:4]:
            if len(claims) >= MAX_STAT_CLAIMS:
                break
            sk = st_item["stratum"]
            claims[f"$.strata.{sk}.diff_p50"] = _make_claim(
                path=f"$.strata.{sk}.diff_p50",
                value=st_item["diff_p50"],
                unit=diff_u,
                label=f"{eff_strata_col}={sk} 分层内 {real_target} P50 差值 (B-A)",
                digest=digest,
                sample_size=st_item["n_a"] + st_item["n_b"],
                coverage_status=cov_status,
            )
    if companion_l1_simpson is not None and len(claims) < MAX_STAT_CLAIMS:
        _c_tgt = companion_l1_simpson["target_metric"]
        _c_st = companion_l1_simpson["strata_col"]
        if companion_l1_simpson.get("stratified_diff_p50") is not None:
            claims["$.companion_l1_simpson.stratified_diff_p50"] = _make_claim(
                path="$.companion_l1_simpson.stratified_diff_p50",
                value=companion_l1_simpson["stratified_diff_p50"],
                unit="dB",
                label=f"伴随 L1 {_c_tgt} 按 {_c_st} 分层加权 P50 差值 (B-A)",
                digest=digest,
                sample_size=int(companion_l1_simpson.get("n_total") or n_total),
                coverage_status=cov_status,
            )

    highlights = (
        f"audit_confounders({view}): 核查 {len(confounders_checked)} 个协变量，"
        f"失衡={imbalanced_confounders or '无'}"
    )
    if real_target:
        if primary_simpson_reversal:
            highlights += (
                f"；{real_target} 总体ΔP50={overall_diff_p50} vs 分层({eff_strata_col})ΔP50={stratified_diff_p50}，"
                f"主目标辛普森反转=True"
            )
        elif companion_l1_simpson_reversal and companion_l1_simpson is not None:
            highlights += (
                f"；{real_target} 总体ΔP50={overall_diff_p50} vs 分层({eff_strata_col})ΔP50={stratified_diff_p50}，"
                f"主目标未反转（伴随 L1 {companion_l1_simpson['target_metric']} 按 {companion_l1_simpson['strata_col']} 分层检出辛普森反转=True）"
            )
        else:
            highlights += (
                f"；{real_target} 总体ΔP50={overall_diff_p50} vs 分层({eff_strata_col})ΔP50={stratified_diff_p50}，"
                f"辛普森反转=False"
            )
    elif companion_l1_simpson_reversal and companion_l1_simpson is not None:
        highlights += (
            f"；伴随 L1 {companion_l1_simpson['target_metric']} 按 {companion_l1_simpson['strata_col']} 分层检出辛普森反转=True"
        )

    return rt.register_artifact(
        tool_name="stat_tool",
        op="audit_confounders",
        evidence_type=EvidenceType.CONFOUNDER_CHECK,
        grain=DrillLevel.CELL,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="audit_confounders",
            dataset_ids=dataset_ids,
            metrics=[real_target] if real_target else confounders_checked[:4],
            evidence_type=EvidenceType.CONFOUNDER_CHECK,
            drill_level=DrillLevel.CELL,
            scope=scope,
        ),
        row_count=n_total,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=confounder_details[:12],
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# 5. Op 3: decision_stump_scan
# ---------------------------------------------------------------------------


def _format_num_threshold(val: float) -> str:
    if abs(val - round(val)) < 1e-6 and abs(val) < 1e9:
        return str(int(round(val)))
    return f"{val:.4f}".rstrip("0").rstrip(".")


def _exec_decision_stump_scan(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    view = str(params.get("view") or "v_l1_srs_valid").strip().lower()
    target_cond_raw = str(params.get("target_condition_sql") or "").strip()
    if not target_cond_raw:
        raise ValueError("decision_stump_scan 缺少必填参数 target_condition_sql")

    clean_target_cond = validate_where_fragment(target_cond_raw, view=view)
    where_raw = params.get("where_sql")
    clean_where = validate_where_fragment(str(where_raw), view=view) if where_raw else "TRUE"

    cand_raw = params.get("candidate_features") or params.get("candidate_cols")
    top_k = max(1, min(20, int(params.get("top_k", 5))))
    max_rows = max(100, min(200000, int(params.get("max_rows", 50000))))

    # 提取 target_condition_sql 中引用的列，自动选列时排除目标列本身避免平凡泄漏规则
    target_plan = analyze_and_validate_readonly_sql(
        f"SELECT 1 FROM {view} WHERE ({clean_target_cond})",
        allowed_views=ALLOWED_VIEWS,
        enforce_dbm_guard=False,
    )
    target_ref_cols_lower = {c.lower() for c in target_plan.referenced_columns}

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        if not _view_exists(con, view):
            raise ValueError(f"视图 {view} 在当前挂载数据集中不可用")

        col_types = _describe_view_cols(con, view)
        st_name = _source_type_for_view(view)
        excluded_coords: list[str] = []

        if isinstance(cand_raw, (list, tuple)) and cand_raw:
            features = []
            for c in cand_raw:
                rc = _resolve_col_name(str(c), col_types)
                if rc is None:
                    continue
                if rc.lower() in _NON_PHYSICAL_COORD_COLS_LOWER or rt.catalog.is_non_physical_field(rc, st_name):
                    excluded_coords.append(rc)
                    continue
                features.append(rc)
        else:
            # 自动优选安全标量数值/低基数分类特征（排除 ID/时间坐标列与目标条件自身列）
            mapped_feats: list[str] = []
            other_feats: list[str] = []
            for cname, ctype in col_types.items():
                clow = cname.lower()
                if clow in target_ref_cols_lower:
                    continue
                if clow in _NON_PHYSICAL_COORD_COLS_LOWER or rt.catalog.is_non_physical_field(cname, st_name):
                    excluded_coords.append(cname)
                    continue
                if "[" in ctype or "LIST" in ctype or "STRUCT" in ctype:
                    continue
                if rt.catalog.is_mapped_field(cname, st_name):
                    mapped_feats.append(cname)
                else:
                    other_feats.append(cname)
            features = (mapped_feats + other_feats)[:48]

        if not features:
            limitations.append("未找到可用的候选特征列，无法执行决策树桩扫描")
            summary_dict = {
                "op": "decision_stump_scan",
                "view": view,
                "target_condition_sql": clean_target_cond,
                "n_total": 0,
                "n_positive": 0,
                "base_rate": 0.0,
                "excluded_coordinate_count": len(set(excluded_coords)),
                "top_rules": [],
                "rows": [],
            }
            return rt.register_artifact(
                tool_name="stat_tool",
                op="decision_stump_scan",
                evidence_type=EvidenceType.SUBGROUP_RANK,
                grain=DrillLevel.RECORD,
                coverage_status=cov_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="decision_stump_scan",
                    dataset_ids=dataset_ids,
                    metrics=[],
                    evidence_type=EvidenceType.SUBGROUP_RANK,
                    drill_level=DrillLevel.RECORD,
                    scope=scope,
                ),
                row_count=0,
                brief_highlights="无可用候选特征列",
                summary_dict=summary_dict,
                claimable_metrics={},
                limitations=limitations,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        sel_cols_sql = ", ".join(sql_ident(f) for f in features)
        rows = con.execute(
            f"""
            SELECT CASE WHEN ({clean_target_cond}) THEN 1 ELSE 0 END AS __y, {sel_cols_sql}
            FROM {view}
            WHERE ({clean_where})
            LIMIT {max_rows}
            """
        ).fetchall()

    n_total = len(rows)
    y_mask = 0
    for idx, r in enumerate(rows):
        if r[0] == 1:
            y_mask |= 1 << idx
    n_pos = y_mask.bit_count()
    base_rate = (n_pos / float(n_total)) if n_total > 0 else 0.0
    h_base = _binary_entropy(n_pos, n_total)

    top_rules: list[dict[str, Any]] = []
    if n_total >= 4 and 0 < n_pos < n_total:
        min_support = max(3, min(10, int(0.01 * n_total)))
        min_support = min(min_support, max(2, n_pos))

        def _eval_mask(mask: int, rule_expr: str, feat_list: list[str]) -> dict[str, Any] | None:
            sup = mask.bit_count()
            if sup < min_support or sup >= n_total:
                return None
            tp = (mask & y_mask).bit_count()
            if tp <= 0:
                return None
            hit_rate = tp / float(sup)
            if hit_rate <= base_rate + 1e-9:
                return None
            recall = tp / float(n_pos)
            lift = hit_rate / base_rate
            f1 = (2.0 * hit_rate * recall / (hit_rate + recall)) if (hit_rate + recall) > 0 else 0.0
            out_n = n_total - sup
            out_pos = n_pos - tp
            h_cond = (sup / float(n_total)) * _binary_entropy(tp, sup) + (
                out_n / float(n_total)
            ) * _binary_entropy(out_pos, out_n)
            ig = max(0.0, h_base - h_cond)
            return {
                "rule_expr": rule_expr,
                "features": feat_list,
                "arity": len(feat_list),
                "hit_rate": round(hit_rate, 4),
                "base_rate": round(base_rate, 4),
                "lift": round(lift, 4),
                "recall": round(recall, 4),
                "f1": round(f1, 4),
                "info_gain": round(ig, 6),
                "support_n": sup,
                "hit_n": tp,
                "_mask": mask,
                "_score": ig * (1.0 + 0.15 * min(lift, 25.0)) + 0.05 * f1,
            }

        single_pool: list[dict[str, Any]] = []
        best_per_feature: list[dict[str, Any]] = []

        for f_idx, fname in enumerate(features):
            col_pos = f_idx + 1
            is_num = _is_numeric_duckdb_type(col_types[fname])
            sent_f = _get_sentinels_set(rt, fname, view)
            feat_candidates: list[dict[str, Any]] = []

            if is_num:
                val_to_mask: dict[float, int] = collections.defaultdict(int)
                valid_vals: list[float] = []
                for r_idx, r in enumerate(rows):
                    v = r[col_pos]
                    if v is None or isinstance(v, bool):
                        continue
                    fv = float(v)
                    if not math.isfinite(fv) or (sent_f and fv in sent_f):
                        continue
                    val_to_mask[fv] |= 1 << r_idx
                    valid_vals.append(fv)

                if len(val_to_mask) < 2:
                    continue

                sorted_uniq = sorted(val_to_mask.keys())
                # 低基数离散数值：精确枚举等值条件 + 全部相邻边界
                if len(sorted_uniq) <= 24:
                    prefix_mask = 0
                    all_valid_mask = 0
                    for v_u in sorted_uniq:
                        all_valid_mask |= val_to_mask[v_u]
                    for u_i, v_u in enumerate(sorted_uniq):
                        m_eq = val_to_mask[v_u]
                        if len(sorted_uniq) <= 12:
                            ev = _eval_mask(m_eq, f"{fname} = {_format_num_threshold(v_u)}", [fname])
                            if ev:
                                feat_candidates.append(ev)
                        if u_i > 0:
                            # `< v_u` 与 `>= v_u` 精确边界（可直接命中如 freqUserRbNum < 32！）
                            ev_lt = _eval_mask(prefix_mask, f"{fname} < {_format_num_threshold(v_u)}", [fname])
                            if ev_lt:
                                feat_candidates.append(ev_lt)
                            m_ge = all_valid_mask ^ prefix_mask
                            ev_ge = _eval_mask(m_ge, f"{fname} >= {_format_num_threshold(v_u)}", [fname])
                            if ev_ge:
                                feat_candidates.append(ev_ge)
                        prefix_mask |= m_eq
                else:
                    # 连续数值：19 个等距分位点（5%..95%）
                    valid_vals.sort()
                    cutpoints = sorted({quantile_linear(valid_vals, q / 20.0) for q in range(1, 20)})
                    all_valid_mask = 0
                    for m_v in val_to_mask.values():
                        all_valid_mask |= m_v
                    sorted_items = sorted(val_to_mask.items(), key=lambda kv: kv[0])
                    ptr = 0
                    prefix_mask = 0
                    for cp in cutpoints:
                        while ptr < len(sorted_items) and sorted_items[ptr][0] <= cp:
                            prefix_mask |= sorted_items[ptr][1]
                            ptr += 1
                        ev_le = _eval_mask(prefix_mask, f"{fname} <= {_format_num_threshold(cp)}", [fname])
                        if ev_le:
                            feat_candidates.append(ev_le)
                        m_gt = all_valid_mask ^ prefix_mask
                        ev_gt = _eval_mask(m_gt, f"{fname} > {_format_num_threshold(cp)}", [fname])
                        if ev_gt:
                            feat_candidates.append(ev_gt)
            else:
                # 分类特征：测试每个高频取值 `col = 'v'`
                cat_masks: dict[str, int] = collections.defaultdict(int)
                for r_idx, r in enumerate(rows):
                    v = r[col_pos]
                    if v is None:
                        continue
                    cat_masks[str(v)] |= 1 << r_idx
                if len(cat_masks) < 2 or len(cat_masks) > 50:
                    continue
                for cv, cm in cat_masks.items():
                    cv_esc = cv.replace("'", "''")
                    ev = _eval_mask(cm, f"{fname} = '{cv_esc}'", [fname])
                    if ev:
                        feat_candidates.append(ev)

            if feat_candidates:
                # 每个特征保留按综合分最优与按召回加权 Lift 最优的前 2 条，确保 AND 复合条件的必要因子入池
                feat_candidates.sort(key=lambda d: (d["_score"], d["info_gain"], d["lift"]), reverse=True)
                best_per_feature.append(feat_candidates[0])
                single_pool.append(feat_candidates[0])
                by_rec_lift = max(feat_candidates, key=lambda d: (d["recall"] * d["lift"], d["info_gain"]))
                if by_rec_lift["rule_expr"] != feat_candidates[0]["rule_expr"]:
                    single_pool.append(by_rec_lift)

        # Pairwise 2-特征 AND 组合挖掘（使用 C 级 int.bit_count，毫秒级完成）
        single_pool.sort(key=lambda d: (d["_score"], d["info_gain"], d["recall"] * d["lift"]), reverse=True)
        pair_inputs = single_pool[:48]
        pair_candidates: list[dict[str, Any]] = []
        for i in range(len(pair_inputs)):
            r1 = pair_inputs[i]
            f1_name = r1["features"][0]
            m1 = r1["_mask"]
            for j in range(i + 1, len(pair_inputs)):
                r2 = pair_inputs[j]
                f2_name = r2["features"][0]
                if f1_name == f2_name:
                    continue
                comb_mask = m1 & r2["_mask"]
                if comb_mask == m1 or comb_mask == r2["_mask"]:
                    continue
                ev_pair = _eval_mask(
                    comb_mask,
                    f"{r1['rule_expr']} AND {r2['rule_expr']}",
                    [f1_name, f2_name],
                )
                if ev_pair is None:
                    continue
                # 仅保留相较两个单特征父规则均有实质 Lift 与信息增益/F1 提升的 2 维组合规则
                if ev_pair["lift"] > max(r1["lift"], r2["lift"]) * 1.03 and (
                    ev_pair["info_gain"] > max(r1["info_gain"], r2["info_gain"]) * 1.01
                    or ev_pair["f1"] > max(r1["f1"], r2["f1"]) * 1.03
                ):
                    pair_candidates.append(ev_pair)

        all_candidates = best_per_feature + pair_candidates
        all_candidates.sort(key=lambda d: (d["_score"], d["info_gain"], d["f1"], d["lift"]), reverse=True)

        seen_masks: set[int] = set()
        for item in all_candidates:
            m_bits = item["_mask"]
            if m_bits in seen_masks:
                continue
            seen_masks.add(m_bits)
            clean_rule = {k: v for k, v in item.items() if not k.startswith("_")}
            # 检测与高纯度规则 90%+ 共现的必要协同特征条件（解决真复合门限下子集掩码被单特征吸收导致的协同特征遗漏，如 freqUserRbNum<32 AND ktcIdx=2）
            item_pos_mask = m_bits & y_mask
            item_pos_cnt = item_pos_mask.bit_count()
            co_exprs: list[str] = []
            co_feats: list[str] = []
            if item_pos_cnt > 0 and float(item.get("hit_rate") or 0.0) >= 0.75:
                item_feat_set = set(item["features"])
                for peer in single_pool:
                    p_feat = peer["features"][0]
                    if p_feat in item_feat_set or p_feat in co_feats:
                        continue
                    if float(peer.get("lift") or 0.0) < 1.15:
                        continue
                    overlap = (item_pos_mask & peer["_mask"]).bit_count()
                    if overlap / float(item_pos_cnt) >= 0.90:
                        co_exprs.append(str(peer["rule_expr"]))
                        co_feats.append(p_feat)
                        if len(co_exprs) >= 2:
                            break
            if co_exprs:
                clean_rule["co_occurring_conditions"] = co_exprs
                clean_rule["joint_rule_expr"] = f"{clean_rule['rule_expr']} AND {' AND '.join(co_exprs)}"
                clean_rule["joint_features"] = [*clean_rule["features"], *co_feats]
            clean_rule["rank"] = len(top_rules) + 1
            top_rules.append(clean_rule)
            if len(top_rules) >= top_k:
                break
    elif n_pos == 0:
        limitations.append("目标异常条件命中 0 条样本，无法挖掘区分阈值规则")
    elif n_pos == n_total:
        limitations.append("全量样本 100% 命中目标条件（无阴性对照样本），无法构建区分树桩")

    summary_dict = {
        "op": "decision_stump_scan",
        "view": view,
        "target_condition_sql": clean_target_cond,
        "where_sql": clean_where,
        "n_total": n_total,
        "n_positive": n_pos,
        "base_rate": round(base_rate, 4),
        "features_scanned_cnt": len(features),
        "excluded_coordinate_count": len(set(excluded_coords)),
        "top_rules": top_rules,
        "rows": top_rules,
    }

    claims["$.n_total"] = _make_claim(
        path="$.n_total",
        value=n_total,
        unit="条",
        label="树桩扫描有效总样本数",
        digest=digest,
        sample_size=n_total,
        coverage_status=cov_status,
    )
    claims["$.n_positive"] = _make_claim(
        path="$.n_positive",
        value=n_pos,
        unit="条",
        label="目标条件命中样本数",
        digest=digest,
        sample_size=n_total,
        coverage_status=cov_status,
    )
    claims["$.base_rate"] = _make_claim(
        path="$.base_rate",
        value=round(base_rate, 4),
        unit="ratio",
        label="目标条件基线命中率",
        digest=digest,
        sample_size=n_total,
        coverage_status=cov_status,
        is_exact_ratio=(cov_status == "partial"),
    )

    for r_i, rule in enumerate(top_rules[:3]):
        expr = str(rule.get("joint_rule_expr") or rule["rule_expr"])
        for r_k, r_u, r_lbl in (
            ("hit_rate", "ratio", f"Top-{r_i+1} 规则({expr})命中率"),
            ("lift", "x", f"Top-{r_i+1} 规则({expr})Lift 提升倍数"),
            ("support_n", "条", f"Top-{r_i+1} 规则({expr})样本支持度"),
            ("info_gain", "bits", f"Top-{r_i+1} 规则({expr})信息增益"),
        ):
            if len(claims) >= MAX_STAT_CLAIMS:
                break
            claims[f"$.top_rules[{r_i}].{r_k}"] = _make_claim(
                path=f"$.top_rules[{r_i}].{r_k}",
                value=rule[r_k],
                unit=r_u,
                label=r_lbl,
                digest=digest,
                sample_size=rule["support_n"],
                coverage_status=cov_status,
                is_exact_ratio=(r_k == "hit_rate" and cov_status == "partial"),
            )

    if top_rules:
        best = top_rules[0]
        best_expr = str(best.get("joint_rule_expr") or best["rule_expr"])
        second_part = ""
        if len(top_rules) >= 2:
            r2 = top_rules[1]
            r2_expr = str(r2.get("joint_rule_expr") or r2["rule_expr"])
            second_part = (
                f"; Top-2 [{r2_expr}] 命中率={r2['hit_rate']:.3f}, Lift={r2['lift']:.2f}x"
            )
        highlights = (
            f"decision_stump_scan(N={n_total}, pos={n_pos}, base={base_rate:.3f}): "
            f"Top-1 规则 [{best_expr}] 命中率={best['hit_rate']:.3f}, "
            f"Lift={best['lift']:.2f}x, 支持度={best['support_n']}条, IG={best['info_gain']:.4f}"
            f"{second_part}"
        )
    else:
        highlights = f"decision_stump_scan(N={n_total}, pos={n_pos}): 未检出显著高 Lift 特征阈值规则"

    return rt.register_artifact(
        tool_name="stat_tool",
        op="decision_stump_scan",
        evidence_type=EvidenceType.SUBGROUP_RANK,
        grain=DrillLevel.RECORD,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="decision_stump_scan",
            dataset_ids=dataset_ids,
            metrics=[r["features"][0] for r in top_rules[:3]] or features[:3],
            evidence_type=EvidenceType.SUBGROUP_RANK,
            drill_level=DrillLevel.RECORD,
            scope=scope,
        ),
        row_count=n_total,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=top_rules[:10],
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# 6. Op 4: co_moving_causal_scan
# ---------------------------------------------------------------------------


def _extract_causal_prior_map(target_col: str, knowledge_dir: Any) -> dict[str, str]:
    """从领域因果图（若存在）提取与 target_col 关联的已知候选驱动指标先验说明。"""
    priors: dict[str, str] = {}
    cg = find_causal_graph_for_metric(target_col, knowledge_dir)
    if not isinstance(cg, dict):
        return priors
    for hyp in cg.get("hypotheses") or []:
        if not isinstance(hyp, dict):
            continue
        h_id = str(hyp.get("id") or "")
        h_title = str(hyp.get("title") or hyp.get("name") or h_id)
        for crit in (hyp.get("confirm_criteria") or []) + (hyp.get("support_criteria") or []) + (hyp.get("criteria") or []):
            if not isinstance(crit, dict):
                continue
            m = crit.get("metric") or crit.get("metric_name")
            if m:
                priors[str(m).lower()] = f"causal_graph:{h_id}({h_title})"
            for mm in crit.get("metrics") or []:
                priors[str(mm).lower()] = f"causal_graph:{h_id}({h_title})"
    return priors


def _exec_co_moving_causal_scan(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    view = str(params.get("view") or "v_l1_srs_valid").strip().lower()
    target_raw = str(params.get("target_col") or params.get("anchor_metric") or "").strip()
    if not target_raw:
        raise ValueError("co_moving_causal_scan 缺少必填参数 target_col")

    where_raw = params.get("where_sql")
    clean_where = validate_where_fragment(str(where_raw), view=view) if where_raw else "TRUE"
    cand_raw = params.get("candidate_cols")
    top_k = max(1, min(25, int(params.get("top_k", 8))))
    max_rows = max(100, min(200000, int(params.get("max_rows", 50000))))

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}
    excluded_coords: list[str] = []

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        if not _view_exists(con, view):
            raise ValueError(f"视图 {view} 在当前挂载数据集中不可用")

        col_types = _describe_view_cols(con, view)
        real_target = _resolve_col_name(target_raw, col_types)
        if not real_target:
            raise ValueError(f"目标列 {target_raw!r} 不存在于视图 {view}")

        st_name = _source_type_for_view(view)
        if isinstance(cand_raw, (list, tuple)) and cand_raw:
            candidates: list[str] = []
            for c in cand_raw:
                rc = _resolve_col_name(str(c), col_types)
                if rc is None or rc.lower() == real_target.lower():
                    continue
                if rc.lower() in _CORR_EXTRA_EXCLUDE_LOWER or rt.catalog.is_non_physical_field(rc, st_name):
                    excluded_coords.append(rc)
                    continue
                if _is_numeric_duckdb_type(col_types[rc]):
                    candidates.append(rc)
        else:
            mapped_num: list[str] = []
            other_num: list[str] = []
            for cname, ctype in col_types.items():
                clow = cname.lower()
                if clow == real_target.lower():
                    continue
                if clow in _CORR_EXTRA_EXCLUDE_LOWER or rt.catalog.is_non_physical_field(cname, st_name):
                    excluded_coords.append(cname)
                    continue
                if not _is_numeric_duckdb_type(ctype):
                    continue
                if rt.catalog.is_mapped_field(cname, st_name):
                    mapped_num.append(cname)
                else:
                    other_num.append(cname)
            candidates = (mapped_num + other_num)[:60]

        sel_sql = ", ".join([f"TRY_CAST({sql_ident(real_target)} AS DOUBLE)"] + [
            f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in candidates
        ])
        rows = con.execute(
            f"""
            SELECT {sel_sql}
            FROM {view}
            WHERE ({clean_where}) AND {sql_ident(real_target)} IS NOT NULL
            LIMIT {max_rows}
            """
        ).fetchall()

    n_rows = len(rows)
    target_sent = _get_sentinels_set(rt, real_target, view)
    target_is_dbm = _detect_is_dbm(rt, real_target, view, None)
    priors = _extract_causal_prior_map(real_target, rt.settings.knowledge_dir)

    results: list[dict[str, Any]] = []
    for c_idx, cname in enumerate(candidates):
        col_pos = c_idx + 1
        c_sent = _get_sentinels_set(rt, cname, view)
        c_is_dbm = _detect_is_dbm(rt, cname, view, None)
        xs: list[float] = []
        ys: list[float] = []
        for r in rows:
            tv = r[0]
            cv = r[col_pos]
            if tv is None or cv is None:
                continue
            ft = float(tv)
            fc = float(cv)
            if not (math.isfinite(ft) and math.isfinite(fc)):
                continue
            if (target_sent and ft in target_sent) or (c_sent and fc in c_sent):
                continue
            if target_is_dbm and not (LINEAR_POWER_MIN_DBM <= ft <= LINEAR_POWER_MAX_DBM):
                continue
            if c_is_dbm and not (LINEAR_POWER_MIN_DBM <= fc <= LINEAR_POWER_MAX_DBM):
                continue
            xs.append(fc)
            ys.append(ft)

        if len(xs) < 5:
            continue
        sp = spearman_rank_corr(xs, ys)
        pe = pearson_corr(xs, ys)
        if sp is None and pe is None:
            continue
        sp_val = round(sp, 4) if sp is not None else None
        pe_val = round(pe, 4) if pe is not None else None
        primary_r = sp if sp is not None else (pe or 0.0)
        pval = _approx_corr_pvalue(primary_r, len(xs))
        fctx = rt.catalog.get_field_context(cname, st_name)
        results.append(
            {
                "column": cname,
                "zh_name": fctx.get("zh_name") or "",
                "unit": fctx.get("unit") or "",
                "physical_role": fctx.get("physical_role") or "",
                "spearman_r": sp_val,
                "pearson_r": pe_val,
                "abs_spearman": round(abs(sp), 4) if sp is not None else 0.0,
                "p_value": round(pval, 6) if pval is not None else None,
                "n_pairs": len(xs),
                "direction": "positive" if primary_r >= 0 else "negative",
                "causal_prior": priors.get(cname.lower()),
            }
        )

    results.sort(
        key=lambda d: (
            d["abs_spearman"],
            abs(d["pearson_r"]) if d["pearson_r"] is not None else 0.0,
        ),
        reverse=True,
    )
    top_results = results[:top_k]

    summary_dict: dict[str, Any] = {
        "op": "co_moving_causal_scan",
        "view": view,
        "target_col": real_target,
        "where_sql": clean_where,
        "n_rows": n_rows,
        "candidates_scanned": len(candidates),
        "excluded_coordinate_count": len(set(excluded_coords)),
        "excluded_coordinate_cols": sorted(set(excluded_coords)),
        "co_moving_metrics": top_results,
        "rows": top_results,
    }

    claims["$.n_rows"] = _make_claim(
        path="$.n_rows",
        value=n_rows,
        unit="条",
        label=f"{real_target} 伴随因果扫描有效样本数",
        digest=digest,
        sample_size=n_rows,
        coverage_status=cov_status,
    )
    for idx, item in enumerate(top_results):
        cname = item["column"]
        if item["spearman_r"] is not None and len(claims) < MAX_STAT_CLAIMS:
            claims[f"$.co_moving[{idx}].spearman_r"] = _make_claim(
                path=f"$.co_moving[{idx}].spearman_r",
                value=item["spearman_r"],
                unit="",
                label=f"{cname} 与 {real_target} Spearman 秩相关系数",
                digest=digest,
                sample_size=item["n_pairs"],
                coverage_status=cov_status,
            )
        if item["pearson_r"] is not None and len(claims) < MAX_STAT_CLAIMS:
            claims[f"$.co_moving[{idx}].pearson_r"] = _make_claim(
                path=f"$.co_moving[{idx}].pearson_r",
                value=item["pearson_r"],
                unit="",
                label=f"{cname} 与 {real_target} Pearson 线性相关系数",
                digest=digest,
                sample_size=item["n_pairs"],
                coverage_status=cov_status,
            )

    if top_results:
        top_str = ", ".join(
            f"{it['column']}(ρ={it['spearman_r']}, r={it['pearson_r']})" for it in top_results[:4]
        )
        highlights = (
            f"co_moving_causal_scan({real_target}, N={n_rows}, 已自动剔除 {len(set(excluded_coords))} 个非物理坐标/索引列，报告中勿罗列被剔除的坐标列名): "
            f"Top 伴随物理指标 = {top_str}"
        )
    else:
        highlights = f"co_moving_causal_scan({real_target}, N={n_rows}): 未检出显著伴随物理指标"

    return rt.register_artifact(
        tool_name="stat_tool",
        op="co_moving_causal_scan",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RECORD,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="co_moving_causal_scan",
            dataset_ids=dataset_ids,
            metrics=[real_target] + [it["column"] for it in top_results[:3]],
            evidence_type=EvidenceType.METRIC_COUPLING,
            drill_level=DrillLevel.RECORD,
            scope=scope,
        ),
        row_count=n_rows,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=top_results,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# 7. Op 5: array_channel_stats
# ---------------------------------------------------------------------------


def _is_array_sentinel(v: float, *, extra_sentinels: set[float], is_dbm: bool) -> bool:
    if not math.isfinite(v):
        return True
    if v <= -30000.0 or v >= 30000.0 or v == 65535.0:
        return True
    if extra_sentinels and v in extra_sentinels:
        return True
    if is_dbm and not (LINEAR_POWER_MIN_DBM <= v <= LINEAR_POWER_MAX_DBM):
        return True
    return False


def _summarize_channel_buckets(
    buckets: dict[int, list[float]],
    *,
    is_dbm: bool,
    outlier_z_threshold: float,
) -> dict[str, Any]:
    channel_stats: list[dict[str, Any]] = []
    for idx in sorted(buckets.keys()):
        vals = buckets[idx]
        if not vals:
            continue
        sv = sorted(vals)
        p50 = quantile_linear(sv, 0.50)
        mean_v = rf_linear_power_mean(vals) if is_dbm else (sum(vals) / len(vals))
        channel_stats.append(
            {
                "index": idx,
                "count": len(vals),
                "rf_dbm_mean": _round_opt(mean_v, 4) if is_dbm else None,
                "mean": _round_opt(mean_v, 4),
                "p50": round(p50, 4),
                "min": round(sv[0], 4),
                "max": round(sv[-1], 4),
            }
        )

    if not channel_stats:
        return {
            "active_channel_count": 0,
            "global_median": None,
            "global_spread_db": None,
            "min_channel": None,
            "max_channel": None,
            "outlier_indices": [],
            "channel_stats": [],
        }

    p50_list = [c["p50"] for c in channel_stats]
    global_median = quantile_linear(sorted(p50_list), 0.50)
    abs_devs = sorted(abs(x - global_median) for x in p50_list)
    mad = quantile_linear(abs_devs, 0.50)
    robust_sigma = 1.4826 * mad
    mean_p50 = sum(p50_list) / len(p50_list)
    std_p50 = math.sqrt(sum((x - mean_p50) ** 2 for x in p50_list) / len(p50_list))

    # 稳健尺度：正常有波动时用 1.4826*MAD；若多数基线通道完全一致导致 MAD=0，退化到 min(std, 1.0)
    if robust_sigma > 1e-6:
        scale = robust_sigma
    elif std_p50 > 1e-6:
        scale = min(std_p50, 1.0) if is_dbm else std_p50
    else:
        scale = 0.0

    min_dev_floor = 1.5 if is_dbm else 1e-6
    outliers: list[dict[str, Any]] = []
    for c in channel_stats:
        dev = c["p50"] - global_median
        c["deviation_db"] = round(dev, 4)
        z = (dev / scale) if scale > 1e-12 else 0.0
        c["z_score"] = round(z, 4)
        if scale > 1e-12 and abs(z) >= outlier_z_threshold and abs(dev) >= min_dev_floor:
            outliers.append(
                {
                    "index": c["index"],
                    "p50": c["p50"],
                    "rf_dbm_mean": c["rf_dbm_mean"],
                    "mean": c["mean"],
                    "count": c["count"],
                    "deviation_db": c["deviation_db"],
                    "z_score": c["z_score"],
                    "direction": "low" if dev < 0 else "high",
                }
            )

    outliers.sort(key=lambda d: abs(d["deviation_db"]), reverse=True)
    min_ch = min(channel_stats, key=lambda d: d["p50"])
    max_ch = max(channel_stats, key=lambda d: d["p50"])
    spread = round(max_ch["p50"] - min_ch["p50"], 4)

    return {
        "active_channel_count": len(channel_stats),
        "global_median": round(global_median, 4),
        "global_spread_db": spread,
        "min_channel": min_ch,
        "max_channel": max_ch,
        "outlier_indices": outliers,
        "channel_stats": channel_stats,
    }


def _exec_array_channel_stats(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    array_col_raw = str(params.get("array_col") or "").strip()
    if not array_col_raw:
        raise ValueError("array_channel_stats 缺少必填参数 array_col")

    where_raw = params.get("where_sql")
    clean_where = validate_where_fragment(str(where_raw), view="v_l1_srs_valid") if where_raw else "TRUE"
    group_by_raw = params.get("group_by")
    trim_col_explicit = "trim_col" in params and params["trim_col"] is not None
    trim_col_raw = params.get("trim_col", "rxAntNum")
    explicit_dbm = params.get("is_dbm")
    if explicit_dbm is not None:
        is_dbm = bool(explicit_dbm)
    else:
        alow = array_col_raw.lower()
        is_dbm = is_linear_power_field(array_col_raw) or any(
            tok in alow for tok in ("rsrp", "ni", "sinr", "pwr", "power", "rssi")
        )
    outlier_z = float(params.get("outlier_z_threshold", 2.5))

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    extra_sent = _get_sentinels_set(rt, array_col_raw, "v_l1_srs_valid")
    unit = _get_field_unit_safe(rt, array_col_raw, "v_l1_srs_valid") or ("dBm" if is_dbm else "")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    rows_scanned = 0
    max_effective_len = 0
    source_used = "v_l1_srs_arrays"
    real_trim_col: str | None = None
    real_group_col: str | None = None
    all_buckets: dict[int, list[float]] = collections.defaultdict(list)
    grouped_buckets: dict[str, dict[int, list[float]]] = collections.defaultdict(
        lambda: collections.defaultdict(list)
    )

    def _safe_arr_float(raw_el: Any) -> float | None:
        if raw_el is None or isinstance(raw_el, bool):
            return None
        try:
            fv = float(raw_el)
        except (TypeError, ValueError):
            return None
        return fv if math.isfinite(fv) else None

    def _safe_trim_int(raw_tv: Any) -> int | None:
        if raw_tv is None or isinstance(raw_tv, bool):
            return None
        try:
            iv = int(raw_tv)
        except (TypeError, ValueError):
            return None
        return iv if iv > 0 else None

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"

        has_l1 = _view_exists(con, "v_l1_srs_valid")
        has_arr = _view_exists(con, "v_l1_srs_arrays")
        l1_types = _describe_view_cols(con, "v_l1_srs_valid") if has_l1 else {}
        arr_types = _describe_view_cols(con, "v_l1_srs_arrays") if has_arr else {}

        scaled_meta = meta.get("scaled_columns") if isinstance(meta.get("scaled_columns"), dict) else {}
        arr_scaled_meta = meta.get("array_scaled_columns") if isinstance(meta.get("array_scaled_columns"), dict) else {}
        scaled_cols_low = {str(k).lower() for k in scaled_meta.keys()} | {str(k).lower() for k in arr_scaled_meta.keys()}

        real_arr_col = _resolve_col_name(array_col_raw, arr_types) if has_arr else None
        if group_by_raw:
            real_group_col = _resolve_col_name(str(group_by_raw), l1_types) or _resolve_col_name(
                str(group_by_raw), arr_types
            )
            if real_group_col is None and str(group_by_raw).lower() == "cell_id":
                real_group_col = _resolve_col_name("cell_key", l1_types)

        if trim_col_raw:
            t_in_arr = _resolve_col_name(str(trim_col_raw), arr_types) if has_arr else None
            t_in_l1 = _resolve_col_name(str(trim_col_raw), l1_types) if has_l1 else None
            real_trim_col = t_in_arr or t_in_l1
        else:
            t_in_arr = t_in_l1 = None

        if real_arr_col is not None:
            # 流式读取 v_l1_srs_arrays（严禁物化整张宽数组表；兼容 list_transform 已掩码/缩放的 NULL 与 DOUBLE 元素）
            aq = sql_ident(real_arr_col)
            view_already_scaled = real_arr_col.lower() in scaled_cols_low
            eff_extra_sent = set() if view_already_scaled else extra_sent
            if has_l1 and "record_id" in arr_types and "record_id" in l1_types:
                trim_expr = (
                    f"TRY_CAST(a.{sql_ident(t_in_arr)} AS INTEGER)"
                    if t_in_arr
                    else (f"TRY_CAST(m.{sql_ident(t_in_l1)} AS INTEGER)" if t_in_l1 else "NULL")
                )
                grp_expr = "NULL"
                if real_group_col:
                    grp_expr = (
                        f"CAST(m.{sql_ident(real_group_col)} AS VARCHAR)"
                        if real_group_col in l1_types
                        else f"CAST(a.{sql_ident(real_group_col)} AS VARCHAR)"
                    )
                join_cond = "m.record_id = a.record_id"
                if "dataset_id" in arr_types and "dataset_id" in l1_types:
                    join_cond += " AND m.dataset_id = a.dataset_id"
                # 将 where_sql 安全作用在 v_l1_srs_valid 子查询上，避免列别名冲突
                stream_sql = (
                    f"SELECT a.{aq}, {trim_expr}, {grp_expr} "
                    f"FROM (SELECT * FROM v_l1_srs_valid WHERE ({clean_where})) AS m "
                    f"JOIN v_l1_srs_arrays AS a ON {join_cond} "
                    f"WHERE a.{aq} IS NOT NULL"
                )
            else:
                trim_expr = f"TRY_CAST({sql_ident(t_in_arr)} AS INTEGER)" if t_in_arr else "NULL"
                grp_expr = (
                    f"CAST({sql_ident(real_group_col)} AS VARCHAR)"
                    if (real_group_col and real_group_col in arr_types)
                    else "NULL"
                )
                stream_sql = f"SELECT {aq}, {trim_expr}, {grp_expr} FROM v_l1_srs_arrays WHERE {aq} IS NOT NULL"

            is_ant_array = (
                real_arr_col.lower() in _ANTENNA_INDEXED_ARRAY_LOWER
                or "ant" in real_arr_col.lower()
                and not real_arr_col.lower().startswith("freq")
            )
            cur = con.execute(stream_sql)
            while True:
                batch = cur.fetchmany(1024)
                if not batch:
                    break
                for arr_val, trim_val, grp_val in batch:
                    if not isinstance(arr_val, (list, tuple)) or not arr_val:
                        continue
                    rows_scanned += 1
                    arr_len = len(arr_val)
                    eff_len = arr_len
                    tv_int = _safe_trim_int(trim_val)
                    if tv_int is not None and arr_len > tv_int:
                        # 天线数组或显式指定 trim_col 时严格按 rxAntNum 截断；
                        # freq* 子带数组若尾部全为合法非哨兵值且未显式强截断，则保留全部子带（兼顾 OM-08 与 OM-09）
                        if trim_col_explicit or is_ant_array:
                            eff_len = tv_int
                        else:
                            tail_sample = arr_val[tv_int : min(arr_len, tv_int + 16)]
                            has_tail_sentinel = False
                            for x in tail_sample:
                                fx = _safe_arr_float(x)
                                if fx is None or _is_array_sentinel(fx, extra_sentinels=eff_extra_sent, is_dbm=is_dbm):
                                    has_tail_sentinel = True
                                    break
                            if has_tail_sentinel:
                                eff_len = tv_int
                    if eff_len > max_effective_len:
                        max_effective_len = eff_len
                    g_key = str(grp_val) if grp_val is not None else "ALL"
                    for idx in range(eff_len):
                        fv = _safe_arr_float(arr_val[idx])
                        if fv is None:
                            continue
                        if _is_array_sentinel(fv, extra_sentinels=eff_extra_sent, is_dbm=is_dbm):
                            continue
                        all_buckets[idx].append(fv)
                        if real_group_col:
                            grouped_buckets[g_key][idx].append(fv)
        elif has_l1:
            # 兜底：若数组以扁平列 array_col[0..K] 存于 v_l1_srs_valid
            source_used = "v_l1_srs_valid_flat"
            flat_members: list[tuple[int, str]] = []
            target_low = array_col_raw.lower()
            for cname in l1_types:
                m = ARRAY_COL_RE.match(cname)
                if m and m.group(1).lower() == target_low:
                    flat_members.append((int(m.group(2)), cname))
            flat_members.sort(key=lambda kv: kv[0])
            if not flat_members:
                raise ValueError(
                    f"长数组列 {array_col_raw!r} 既不存在于 v_l1_srs_arrays，也无扁平展开列于 v_l1_srs_valid"
                )
            real_arr_col = array_col_raw
            view_already_scaled = target_low in scaled_cols_low or any(
                cn.lower() in scaled_cols_low for _, cn in flat_members
            )
            eff_extra_sent = set() if view_already_scaled else extra_sent
            trim_sel = f"TRY_CAST({sql_ident(t_in_l1)} AS INTEGER)" if t_in_l1 else "NULL"
            grp_sel = f"CAST({sql_ident(real_group_col)} AS VARCHAR)" if real_group_col else "NULL"
            cols_sql = ", ".join(f"TRY_CAST({sql_ident(cn)} AS DOUBLE)" for _, cn in flat_members)
            cur = con.execute(
                f"SELECT {trim_sel}, {grp_sel}, {cols_sql} FROM v_l1_srs_valid WHERE ({clean_where})"
            )
            while True:
                batch = cur.fetchmany(1024)
                if not batch:
                    break
                for row in batch:
                    rows_scanned += 1
                    trim_val, grp_val = row[0], row[1]
                    tv_int = _safe_trim_int(trim_val)
                    g_key = str(grp_val) if grp_val is not None else "ALL"
                    for pos, (arr_idx, _) in enumerate(flat_members):
                        if tv_int is not None and arr_idx >= tv_int and (
                            trim_col_explicit or target_low in _ANTENNA_INDEXED_ARRAY_LOWER
                        ):
                            continue
                        fv = _safe_arr_float(row[pos + 2])
                        if fv is None:
                            continue
                        if _is_array_sentinel(fv, extra_sentinels=eff_extra_sent, is_dbm=is_dbm):
                            continue
                        all_buckets[arr_idx].append(fv)
                        if real_group_col:
                            grouped_buckets[g_key][arr_idx].append(fv)
                        if arr_idx + 1 > max_effective_len:
                            max_effective_len = arr_idx + 1
        else:
            raise ValueError("当前会话未挂载可读 L1 SRS 数组或主表视图")

    global_res = _summarize_channel_buckets(all_buckets, is_dbm=is_dbm, outlier_z_threshold=outlier_z)
    by_group_res: dict[str, Any] = {}
    if real_group_col and grouped_buckets:
        for gk in sorted(grouped_buckets.keys())[:12]:
            by_group_res[gk] = _summarize_channel_buckets(
                grouped_buckets[gk], is_dbm=is_dbm, outlier_z_threshold=outlier_z
            )

    summary_dict: dict[str, Any] = {
        "op": "array_channel_stats",
        "array_col": real_arr_col or array_col_raw,
        "source": source_used,
        "where_sql": clean_where,
        "group_by": real_group_col,
        "trim_col": real_trim_col,
        "is_dbm": is_dbm,
        "unit": unit,
        "rows_scanned": rows_scanned,
        "max_effective_len": max_effective_len,
        "active_channel_count": global_res["active_channel_count"],
        "global_median": global_res["global_median"],
        "global_spread_db": global_res["global_spread_db"],
        "min_channel": global_res["min_channel"],
        "max_channel": global_res["max_channel"],
        "outlier_indices": global_res["outlier_indices"],
        "channel_stats": global_res["channel_stats"],
        "by_group": by_group_res,
        "rows": global_res["channel_stats"],
    }

    diff_u = "dB" if unit.lower() == "dbm" else unit
    claims["$.active_channel_count"] = _make_claim(
        path="$.active_channel_count",
        value=global_res["active_channel_count"],
        unit="个",
        label=f"{summary_dict['array_col']} 有效通道/子带数",
        digest=digest,
        sample_size=rows_scanned,
        coverage_status=cov_status,
    )
    if global_res["global_median"] is not None:
        claims["$.global_median"] = _make_claim(
            path="$.global_median",
            value=global_res["global_median"],
            unit=unit,
            label=f"{summary_dict['array_col']} 全通道中位数基线",
            digest=digest,
            sample_size=rows_scanned,
            coverage_status=cov_status,
        )
    if global_res["global_spread_db"] is not None:
        claims["$.global_spread_db"] = _make_claim(
            path="$.global_spread_db",
            value=global_res["global_spread_db"],
            unit=diff_u,
            label=f"{summary_dict['array_col']} 通道间极差 (Max-Min)",
            digest=digest,
            sample_size=rows_scanned,
            coverage_status=cov_status,
        )
    claims["$.outlier_count"] = _make_claim(
        path="$.outlier_count",
        value=len(global_res["outlier_indices"]),
        unit="个",
        label=f"{summary_dict['array_col']} 离群异常通道数",
        digest=digest,
        sample_size=rows_scanned,
        coverage_status=cov_status,
    )
    if global_res["min_channel"]:
        mc = global_res["min_channel"]
        claims["$.min_channel.p50"] = _make_claim(
            path="$.min_channel.p50",
            value=mc["p50"],
            unit=unit,
            label=f"{summary_dict['array_col']}[{mc['index']}] 最弱通道 P50",
            digest=digest,
            sample_size=mc["count"],
            coverage_status=cov_status,
        )
    if global_res["max_channel"]:
        xc = global_res["max_channel"]
        claims["$.max_channel.p50"] = _make_claim(
            path="$.max_channel.p50",
            value=xc["p50"],
            unit=unit,
            label=f"{summary_dict['array_col']}[{xc['index']}] 最强通道 P50",
            digest=digest,
            sample_size=xc["count"],
            coverage_status=cov_status,
        )

    for oi in global_res["outlier_indices"][:6]:
        if len(claims) + 2 > MAX_STAT_CLAIMS:
            break
        idx_i = oi["index"]
        claims[f"$.outliers[{idx_i}].p50"] = _make_claim(
            path=f"$.outliers[{idx_i}].p50",
            value=oi["p50"],
            unit=unit,
            label=f"离群通道 {summary_dict['array_col']}[{idx_i}] P50",
            digest=digest,
            sample_size=oi["count"],
            coverage_status=cov_status,
        )
        claims[f"$.outliers[{idx_i}].deviation_db"] = _make_claim(
            path=f"$.outliers[{idx_i}].deviation_db",
            value=oi["deviation_db"],
            unit=diff_u,
            label=f"离群通道 {summary_dict['array_col']}[{idx_i}] 相对阵列中位数偏离量",
            digest=digest,
            sample_size=oi["count"],
            coverage_status=cov_status,
        )

    if global_res["outlier_indices"]:
        out_str = ", ".join(
            f"[{o['index']}](P50={o['p50']}, Δ={o['deviation_db']:+.2f}{diff_u})"
            for o in global_res["outlier_indices"][:5]
        )
        highlights = (
            f"array_channel_stats({summary_dict['array_col']}, 有效通道={global_res['active_channel_count']}, "
            f"扫描={rows_scanned}行, 基线={global_res['global_median']}{unit}, 极差={global_res['global_spread_db']}{diff_u}): "
            f"检出离群通道 {out_str}"
        )
    else:
        highlights = (
            f"array_channel_stats({summary_dict['array_col']}, 有效通道={global_res['active_channel_count']}, "
            f"扫描={rows_scanned}行, 基线={global_res['global_median']}{unit}, 极差={global_res['global_spread_db']}{diff_u}): "
            "未检出显著离群异常通道"
        )

    return rt.register_artifact(
        tool_name="stat_tool",
        op="array_channel_stats",
        evidence_type=EvidenceType.STATS_SUMMARY,
        grain=DrillLevel.RECORD,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="array_channel_stats",
            dataset_ids=dataset_ids,
            metrics=[summary_dict["array_col"]],
            evidence_type=EvidenceType.STATS_SUMMARY,
            drill_level=DrillLevel.RECORD,
            scope=scope,
        ),
        row_count=rows_scanned,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=global_res["channel_stats"][:20],
        units={summary_dict["array_col"]: unit},
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# 8. Op 6: domain_workflow
# ---------------------------------------------------------------------------


def _select_top_claims(
    src_claims: dict[str, ClaimableMetric],
    *,
    digest: str,
    default_sample_size: int | None,
    priority_keywords: tuple[str, ...] = (),
    max_claims: int = MAX_DOMAIN_WORKFLOW_CLAIMS,
) -> dict[str, ClaimableMetric]:
    """将底层领域工具产物 Claim 规范化为 Provenance 2.0 stat_tool Claim（默认支持最多 200 条，破除 12/24 条截断）。"""

    def _priority(item: tuple[str, ClaimableMetric]) -> tuple[int, str]:
        k = item[0].lower()
        for rank, kw in enumerate(priority_keywords):
            if kw in k:
                return (rank, k)
        return (len(priority_keywords) + 1, k)

    ordered = sorted(src_claims.items(), key=_priority)
    out: dict[str, ClaimableMetric] = {}
    for k, cm in ordered[:max_claims]:
        out[k] = cm.model_copy(
            update={
                "unit": _sanitize_display_unit(cm.unit),
                "provenance_kind": "stat_tool",
                "sql_or_op_digest": digest,
                "sample_size": cm.sample_size if cm.sample_size is not None else default_sample_size,
            }
        )
    return out


def _pack_child_chart_refs(chart_arts: Sequence[ToolArtifact]) -> tuple[list[dict[str, Any]], list[str]]:
    """将工作流产出的所有子图表 ToolArtifact 去重序列化为 ArtifactRef dict 列表与 ID 列表，供 harness 无损透传。"""
    refs: list[dict[str, Any]] = []
    ids: list[str] = []
    seen: set[str] = set()
    for ca in chart_arts:
        if ca is None:
            continue
        aid = str(getattr(ca, "artifact_id", "") or "")
        if not aid or aid in seen:
            continue
        seen.add(aid)
        ref = ArtifactRef.model_validate(ca.model_dump())
        refs.append(ref.model_dump(mode="json"))
        ids.append(aid)
    return refs, ids


def _register_workflow_chart_spec(
    rt: ToolRuntime,
    *,
    spec: ChartSpec,
    dataset_ids: list[str],
    metrics: list[str],
    drill_level: DrillLevel,
    row_count: int,
    brief_highlights: str,
    scope: ScopeFilter | None,
    op: str,
    qfp_payload: dict[str, Any],
    extra_summary: dict[str, Any] | None = None,
) -> ToolArtifact:
    """将工作流内部直接构建的 ChartSpec 注册为标准 ToolArtifact（落盘 chart_spec.json + chart.html）。"""
    qfp_c = compute_query_fingerprint(qfp_payload)
    if (cached := rt.get_cached(qfp_c)) is not None:
        return cached
    final_ev = CHART_TYPE_TO_EVIDENCE[spec.chart_type]
    sd = {
        "chart_type": spec.chart_type.value,
        "metric": metrics[0] if metrics else "",
        "series_count": len(spec.series),
        "mark_lines_count": len(spec.mark_lines),
        "title": spec.title,
        **(extra_summary or {}),
    }
    return rt.register_artifact(
        tool_name="render_chart",
        op=op,
        evidence_type=final_ev,
        grain=drill_level,
        coverage_status=spec.coverage_status,
        query_fingerprint=qfp_c,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op=op,
            dataset_ids=dataset_ids,
            metrics=metrics,
            evidence_type=final_ev,
            drill_level=drill_level,
            scope=scope,
        ),
        row_count=row_count,
        brief_highlights=brief_highlights,
        summary_dict=sd,
        chart_spec=spec,
        latency_ms=0.0,
    )


def _check_spf_core_columns(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    flag_field: str,
    where_sql: str,
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
) -> dict[str, Any]:
    """REG-P1-04 缺列/全空护栏：检查 SPF 核心列（codeUsrSpfFlag / srsSpfSwitch）是否存在且有非空观测值。"""
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        has_l1 = _view_exists(con, "v_l1_srs_valid")
        if not has_l1:
            return {
                "has_l1": False,
                "spf_columns_available": False,
                "flag_col_present": False,
                "flag_non_null_cnt": 0,
                "switch_col_present": False,
                "switch_non_null_cnt": 0,
                "scanned_rows": 0,
                "missing_spf_columns": [flag_field, "srsSpfSwitch"],
            }
        avail = set(_describe_view_cols(con, "v_l1_srs_valid").keys())
        tot_row = con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE ({where_sql})").fetchone()
        scanned_rows = int(tot_row[0] or 0) if tot_row else 0

        flag_present = flag_field in avail
        flag_non_null = 0
        if flag_present:
            r_f = con.execute(
                f"SELECT COUNT({sql_ident(flag_field)}) FROM v_l1_srs_valid WHERE ({where_sql})"
            ).fetchone()
            flag_non_null = int(r_f[0] or 0) if r_f else 0

        sw_present = "srsSpfSwitch" in avail
        sw_non_null = 0
        if sw_present:
            r_s = con.execute(
                f'SELECT COUNT("srsSpfSwitch") FROM v_l1_srs_valid WHERE ({where_sql})'
            ).fetchone()
            sw_non_null = int(r_s[0] or 0) if r_s else 0

        missing_cols: list[str] = []
        if not flag_present or flag_non_null == 0:
            missing_cols.append(flag_field)
        if not sw_present or sw_non_null == 0:
            missing_cols.append("srsSpfSwitch")

        # 只要核心生效状态列（codeUsrSpfFlag）缺失或 100% NULL，即无法计算 SPF 生效率
        available = bool(flag_present and flag_non_null > 0)
        return {
            "has_l1": True,
            "spf_columns_available": available,
            "flag_col_present": flag_present,
            "flag_non_null_cnt": flag_non_null,
            "switch_col_present": sw_present,
            "switch_non_null_cnt": sw_non_null,
            "scanned_rows": scanned_rows,
            "missing_spf_columns": missing_cols,
        }


def _apply_where_to_scope_best_effort(
    scope: ScopeFilter | None,
    clean_where: str,
) -> tuple[ScopeFilter | None, list[str] | None]:
    """将 where_sql 中常见的 cell_key / crnti / ambr 过滤条件平滑映射到 ScopeFilter 与 target_ambrs。"""
    if not clean_where or clean_where.strip().upper() in ("TRUE", "1=1"):
        return scope, None
    eff_scope = scope.model_copy(deep=True) if scope is not None else ScopeFilter()
    touched = False
    target_ambrs: list[str] | None = None

    m_cell = re.findall(r"\bcell_key\s*=\s*'([^']+)'", clean_where, re.IGNORECASE)
    if m_cell:
        eff_scope.cell_keys = list(dict.fromkeys([*(eff_scope.cell_keys or []), *m_cell]))
        touched = True

    m_crnti = re.findall(r"\bcrnti\s*=\s*(\d+)", clean_where, re.IGNORECASE)
    if m_crnti:
        eff_scope.crntis = list(dict.fromkeys([*(eff_scope.crntis or []), *(int(x) for x in m_crnti)]))
        touched = True

    m_ambr = re.findall(r"\bambr\s*=\s*'([^']+)'", clean_where, re.IGNORECASE)
    if m_ambr:
        target_ambrs = list(dict.fromkeys(m_ambr))

    return (eff_scope if touched else scope), target_ambrs


def _detect_unpushed_where_predicates(clean_where: str) -> str | None:
    """检测 where_sql 中无法映射到 ScopeFilter/target_ambrs (cell_key/crnti/ambr 等值) 的残余谓词。"""
    raw = str(clean_where or "").strip()
    if not raw or raw.upper() in ("TRUE", "1=1", "1 = 1"):
        return None
    if re.search(r"\bOR\b", raw, re.IGNORECASE):
        return raw
    rem = re.sub(r"\bcell_key\s*=\s*'[^']*'", " ", raw, flags=re.IGNORECASE)
    rem = re.sub(r"\bcrnti\s*=\s*\d+", " ", rem, flags=re.IGNORECASE)
    rem = re.sub(r"\bambr\s*=\s*'[^']*'", " ", rem, flags=re.IGNORECASE)
    rem = re.sub(r"\b(?:AND|TRUE)\b", " ", rem, flags=re.IGNORECASE)
    rem = re.sub(r"\b1\s*=\s*1\b", " ", rem)
    rem = re.sub(r"[\s()]+", " ", rem).strip()
    return rem if rem else None


def _extrema_preserving_xy_decimate(pts: list[list[float]], max_pts: int) -> list[list[float]]:
    """4-tuple (first, min, max, last) per-bucket extrema-preserving decimation on [x, y] pairs (docs/11:232-235)."""
    n = len(pts)
    if n <= max_pts or max_pts <= 0:
        return pts
    if max_pts < 4:
        step = (n - 1) / float(max(1, max_pts - 1))
        return [pts[int(round(i * step))] for i in range(max_pts)]
    num_buckets = max(1, max_pts // 4)
    out: list[list[float]] = []
    for b in range(num_buckets):
        start = int(b * n / num_buckets)
        end = int((b + 1) * n / num_buckets)
        if b == num_buckets - 1:
            end = n
        if start >= end:
            continue
        bucket = pts[start:end]
        b_len = len(bucket)
        if b_len <= 4:
            out.extend(bucket)
            continue
        min_i = 0
        max_i = 0
        min_v: float | None = None
        max_v: float | None = None
        for idx_i, pt in enumerate(bucket):
            fy = float(pt[1])
            if not math.isfinite(fy):
                continue
            if min_v is None or fy < min_v:
                min_v = fy
                min_i = idx_i
            if max_v is None or fy > max_v:
                max_v = fy
                max_i = idx_i
        for pi in sorted({0, min_i, max_i, b_len - 1}):
            out.append(bucket[pi])
    return out


def _build_spf_charts_from_activation(
    rt: ToolRuntime,
    *,
    activation_per_ds: dict[str, Any],
    flag_field: str,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    where_sql: str,
    cov_status: str,
) -> list[ToolArtifact]:
    """从自定义 where_sql 切片下的 SPF 统计结果构建 2 张原生图表（生效状态饼图 + 5 条件 OFF 漏斗柱状图）。"""
    labels = rt.get_dataset_labels(dataset_ids, mounts)
    on_c = off_c = null_c = other_c = dtx_c = 0
    off_tot = 0
    reason_accum: dict[str, dict[str, Any]] = {}
    res_off_sum = 0
    unk_off_sum = 0

    for ar in (activation_per_ds or {}).values():
        if not isinstance(ar, dict):
            continue
        fn = ar.get("funnel") or {}
        on_c += int(fn.get("flag_on_cnt") or 0)
        off_c += int(fn.get("flag_off_cnt") or 0)
        null_c += int(fn.get("flag_null_cnt") or 0)
        other_c += int(fn.get("flag_other_cnt") or 0)
        dtx_c += int(fn.get("dtx_excluded_rows") or 0)
        ob = ar.get("off_breakdown") or {}
        off_tot += int(ob.get("off_total") or 0)
        res_off_sum += int(ob.get("residual_off_cnt") or 0)
        unk_off_sum += int(ob.get("unfilled_off_unknown_cnt") or 0)
        for r_item in ob.get("reasons") or []:
            if not r_item.get("available"):
                continue
            cid = str(r_item.get("condition_id") or r_item.get("short_label") or "")
            if cid not in reason_accum:
                reason_accum[cid] = {"name": str(r_item.get("short_label") or cid), "value": 0}
            reason_accum[cid]["value"] += int(r_item.get("cnt") or 0)

    pie_cats: list[dict[str, Any]] = []
    for lbl, cnt in (
        ("生效 (ON=1)", on_c),
        ("未生效 (OFF=0)", off_c),
        ("标志位为空 (NULL)", null_c),
        ("DTX 排除 (resourceDtxStatus≠0)", dtx_c),
        ("其他异常值", other_c),
    ):
        if cnt > 0:
            pie_cats.append({"name": lbl, "value": cnt})
    pie_tot = sum(int(c["value"]) for c in pie_cats)
    if pie_tot > 0:
        for c in pie_cats:
            c["pct"] = round(int(c["value"]) / pie_tot * 100.0, 2)

    pie_spec = build_pie_or_bar_chart_spec(
        artifact_id="pending",
        title=f"{flag_field} (SPF 生效状态) 构成统计",
        categories=pie_cats,
        dataset_labels=labels,
        drill_level=DrillLevel.RECORD,
        mutually_exclusive=True,
        force_bar=False,
        coverage_status=cov_status,
    )
    pie_art = _register_workflow_chart_spec(
        rt,
        spec=pie_spec,
        dataset_ids=dataset_ids,
        metrics=[flag_field],
        drill_level=DrillLevel.RECORD,
        row_count=pie_tot,
        brief_highlights=f"已生成 {flag_field} SPF 生效状态环形图（where={where_sql}，样本={pie_tot}）",
        scope=scope,
        op="spf_pie",
        qfp_payload={"tool": "wf_chart", "wf": "spf_pie", "ds": sorted(dataset_ids), "where": where_sql, "flag": flag_field},
    )

    bar_cats: list[dict[str, Any]] = []
    for item in reason_accum.values():
        v = int(item["value"])
        bar_cats.append(
            {
                "name": item["name"],
                "value": v,
                "pct": round((v / off_tot) * 100.0, 2) if off_tot > 0 else 0.0,
            }
        )
    if res_off_sum > 0:
        bar_cats.append(
            {
                "name": "残余待查 (5条件全满足)",
                "value": res_off_sum,
                "pct": round((res_off_sum / off_tot) * 100.0, 2) if off_tot > 0 else 0.0,
            }
        )
    if unk_off_sum > 0:
        bar_cats.append(
            {
                "name": "条件列缺失/为空未明",
                "value": unk_off_sum,
                "pct": round((unk_off_sum / off_tot) * 100.0, 2) if off_tot > 0 else 0.0,
            }
        )
    bar_spec = build_pie_or_bar_chart_spec(
        artifact_id="pending",
        title=f"SPF 未生效原因非互斥拆解（OFF 总计 {off_tot} 条）",
        categories=bar_cats,
        dataset_labels=labels,
        drill_level=DrillLevel.RECORD,
        mutually_exclusive=False,
        force_bar=True,
        coverage_status=cov_status,
    )
    bar_art = _register_workflow_chart_spec(
        rt,
        spec=bar_spec,
        dataset_ids=dataset_ids,
        metrics=[flag_field],
        drill_level=DrillLevel.RECORD,
        row_count=off_tot,
        brief_highlights=f"已生成 SPF 未生效 5 条件漏斗柱状图（where={where_sql}，OFF={off_tot}）",
        scope=scope,
        op="spf_off_funnel_bar",
        qfp_payload={"tool": "wf_chart", "wf": "spf_bar", "ds": sorted(dataset_ids), "where": where_sql, "flag": flag_field},
    )
    return [pie_art, bar_art]


def _extract_spf_residual_metrics(activation_per_ds: dict[str, Any]) -> tuple[float, float, float | None, float | None]:
    """从 activation_ratio 结果提取 (residual_off_ratio, residual_of_eval_ratio, sounding_round_on_ratio, record_on_ratio)。"""
    res_off_sum = 0
    off_tot_sum = 0
    eval_tot_sum = 0
    rnd_on = 0
    rnd_tot = 0
    rec_on = 0
    rec_tot = 0
    for ar in (activation_per_ds or {}).values():
        if not isinstance(ar, dict) or not ar.get("available"):
            continue
        ob = ar.get("off_breakdown") or {}
        res_off_sum += int(ob.get("residual_off_cnt") or 0)
        off_tot_sum += int(ob.get("off_total") or 0)
        fn = ar.get("funnel") or {}
        eval_tot_sum += int(fn.get("evaluated_rows") or 0)
        rnd = ar.get("sounding_round") or {}
        rnd_on += int(rnd.get("on_cnt") or 0)
        rnd_tot += int(rnd.get("total") or 0)
        rec = ar.get("record") or {}
        rec_on += int(rec.get("on_cnt") or 0)
        rec_tot += int(rec.get("total") or 0)

    residual_off_ratio = min(1.0, max(0.0, res_off_sum / float(off_tot_sum))) if off_tot_sum > 0 else 0.0
    residual_eval_ratio = min(1.0, max(0.0, res_off_sum / float(eval_tot_sum))) if eval_tot_sum > 0 else 0.0
    sr_on_ratio = round(rnd_on / float(rnd_tot), 6) if rnd_tot > 0 else None
    rc_on_ratio = round(rec_on / float(rec_tot), 6) if rec_tot > 0 else None
    return round(residual_off_ratio, 6), round(residual_eval_ratio, 6), sr_on_ratio, rc_on_ratio


def _exec_domain_workflow(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    raw_wf = str(params.get("workflow") or params.get("workflow_id") or "").strip().lower()
    workflow = _WORKFLOW_ALIASES.get(raw_wf)
    if not workflow:
        raise ValueError(
            f"未知 domain_workflow: {raw_wf!r}（支持: spf_audit, changepoint, joint_l1_l2, tdd_cli, ta_causal, waveform_suite）"
        )

    where_raw = params.get("where_sql")
    is_custom_where = bool(where_raw and str(where_raw).strip().upper() not in ("TRUE", "1=1"))
    clean_where = validate_safe_where_fragment(str(where_raw), view="v_l1_srs_valid") if where_raw else "TRUE"

    if workflow == "spf_audit":
        flag_field = str(params.get("flag_field") or "codeUsrSpfFlag")

        # REG-P1-04：前置检查 SPF 核心状态列是否存在且非全空（严禁缺列/全 NULL 误报 0% 或“主开关关闭/SINR不达标”）
        spf_col_check = _check_spf_core_columns(
            rt,
            dataset_ids=dataset_ids,
            flag_field=flag_field,
            where_sql=clean_where,
            mounts=mounts,
            scope=scope,
        )
        if not spf_col_check["spf_columns_available"]:
            boundary_note = "当前日志未采集/未携带 SPF 核心状态列，无法计算生效率"
            scanned_n = int(spf_col_check.get("scanned_rows") or 0)
            missing_cols = list(spf_col_check.get("missing_spf_columns") or [flag_field, "srsSpfSwitch"])
            claims_missing: dict[str, ClaimableMetric] = {
                "$.scanned_rows": _make_claim(
                    path="$.scanned_rows",
                    value=scanned_n,
                    unit="条",
                    label="已扫描有效 L1 SRS 记录数（缺 SPF 核心状态列）",
                    digest=digest,
                    sample_size=scanned_n,
                    coverage_status="partial",
                )
            }
            norm_summary_missing: dict[str, Any] = {
                "op": "domain_workflow",
                "workflow": "spf_audit",
                "where_sql": clean_where,
                "flag_field": flag_field,
                "spf_columns_available": False,
                "missing_spf_columns": missing_cols,
                "flag_col_present": bool(spf_col_check.get("flag_col_present")),
                "flag_non_null_cnt": int(spf_col_check.get("flag_non_null_cnt") or 0),
                "switch_col_present": bool(spf_col_check.get("switch_col_present")),
                "switch_non_null_cnt": int(spf_col_check.get("switch_non_null_cnt") or 0),
                "scanned_rows": scanned_n,
                "boundary_note": boundary_note,
                "sounding_round_on_ratio": None,
                "record_on_ratio": None,
                "residual_off_ratio": None,
                "residual_off_of_evaluated_ratio": None,
                "child_chart_refs": [],
                "child_chart_artifact_ids": [],
                "chart_artifact_ids": [],
            }
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:spf_audit",
                evidence_type=EvidenceType.ACTIVATION_RATIO,
                grain=DrillLevel.SOUNDING_ROUND,
                coverage_status="partial",
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:spf_audit",
                    dataset_ids=dataset_ids,
                    metrics=[flag_field],
                    evidence_type=EvidenceType.ACTIVATION_RATIO,
                    drill_level=DrillLevel.SOUNDING_ROUND,
                    scope=scope,
                ),
                row_count=scanned_n,
                brief_highlights=(
                    f"{boundary_note}（缺失/全空列: {', '.join(missing_cols)}，共扫描 {scanned_n} 条记录；"
                    "严禁据此推断 0% 生效、主开关关闭或 SINR 不达标）"
                ),
                summary_dict=norm_summary_missing,
                claimable_metrics=claims_missing,
                limitations=[
                    f"{boundary_note}（缺失/全空列: {', '.join(missing_cols)}）。"
                    "严禁将缺列或全 NULL 误判为 0% 生效、主开关关闭或 SINR 不达标。"
                ],
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        if not is_custom_where:
            delegated = run_compute_stats(
                rt,
                op=ComputeStatsOp.ACTIVATION_RATIO,
                dataset_ids=dataset_ids,
                flag_field=flag_field,
                mounts=mounts,
                scope=scope,
            )
            act_map = delegated.summary_dict.get("activation") or {}
            res_ratio, res_eval_ratio, sr_on, rc_on = _extract_spf_residual_metrics(act_map)

            # REG-P1-01：无损产出 SPF 生效状态饼图 + 5 条件 OFF 漏斗柱状图 (>=2 张原生 ChartSpec)
            spf_chart_arts: list[ToolArtifact] = []
            try:
                spf_chart_arts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.PIE,
                        dataset_ids=dataset_ids,
                        metric=flag_field,
                        category_field=flag_field,
                        drill_level=DrillLevel.RECORD,
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            try:
                spf_chart_arts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.BAR,
                        dataset_ids=dataset_ids,
                        metric=flag_field,
                        category_field="spf_off_reasons",
                        mutually_exclusive=False,
                        drill_level=DrillLevel.RECORD,
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            child_refs, child_ids = _pack_child_chart_refs(spf_chart_arts)

            # 补充 spfModelType (0=3D, 1=4D, 仅在 codeUsrSpfFlag=1 生效态下有效) 占比统计，1 步完整回答 W3-A2
            m34_summary: dict[str, Any] = {}
            m34_hl = ""
            try:
                sent_m = rt.catalog.get_sentinels_map("l1_srs")
                with _open_session_duckdb_compat(
                    rt,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    catalog_sentinels=sent_m,
                ) as (con_m, _meta_m):
                    cols_m = _describe_view_cols(con_m, "v_l1_srs_valid")
                    if "spfModelType" in cols_m and flag_field in cols_m:
                        fq = sql_ident(flag_field)
                        row_m = con_m.execute(
                            f"""
                            SELECT
                                COUNT(*) AS total_n,
                                COUNT(*) FILTER (WHERE TRY_CAST({fq} AS INTEGER) = 1) AS on_n,
                                COUNT(*) FILTER (WHERE TRY_CAST({fq} AS INTEGER) = 1 AND TRY_CAST(spfModelType AS INTEGER) = 0) AS cnt_3d,
                                COUNT(*) FILTER (WHERE TRY_CAST({fq} AS INTEGER) = 1 AND TRY_CAST(spfModelType AS INTEGER) = 1) AS cnt_4d
                            FROM v_l1_srs_valid
                            """
                        ).fetchone()
                        if row_m and int(row_m[0] or 0) > 0:
                            tot_n = int(row_m[0] or 0)
                            on_n = int(row_m[1] or 0)
                            c3d = int(row_m[2] or 0)
                            c4d = int(row_m[3] or 0)
                            if c3d > 0 or c4d > 0:
                                p3d_tot = round((c3d / tot_n) * 100.0, 2)
                                p4d_tot = round((c4d / tot_n) * 100.0, 2)
                                p3d_on = round((c3d / on_n) * 100.0, 2) if on_n > 0 else 0.0
                                p4d_on = round((c4d / on_n) * 100.0, 2) if on_n > 0 else 0.0
                                m34_summary = {
                                    "available": True,
                                    "total_records": tot_n,
                                    "on_records": on_n,
                                    "count_3d": c3d,
                                    "count_4d": c4d,
                                    "pct_3d_of_total": p3d_tot,
                                    "pct_4d_of_total": p4d_tot,
                                    "pct_3d_of_on": p3d_on,
                                    "pct_4d_of_on": p4d_on,
                                }
                                m34_hl = (
                                    f" | 生效模型分布(codeUsrSpfFlag=1): 3D={c3d}条(占全量{p3d_tot}%/占生效{p3d_on}%), "
                                    f"4D={c4d}条(占全量{p4d_tot}%/占生效{p4d_on}%)"
                                )
            except Exception:
                m34_summary = {}

            norm_summary = dict(delegated.summary_dict)
            norm_summary["op"] = "domain_workflow"
            norm_summary["workflow"] = "spf_audit"
            norm_summary["where_sql"] = clean_where
            norm_summary["spf_columns_available"] = True
            norm_summary["delegated_artifact_id"] = delegated.artifact_id
            norm_summary["residual_off_ratio"] = res_ratio
            norm_summary["residual_off_of_evaluated_ratio"] = res_eval_ratio
            norm_summary["sounding_round_on_ratio"] = sr_on
            norm_summary["record_on_ratio"] = rc_on
            if m34_summary:
                norm_summary["model_type_3d_4d"] = m34_summary
            norm_summary["child_chart_refs"] = child_refs
            norm_summary["child_chart_artifact_ids"] = child_ids
            norm_summary["chart_artifact_ids"] = child_ids

            norm_claims = _select_top_claims(
                delegated.claimable_metrics,
                digest=digest,
                default_sample_size=delegated.row_count,
                priority_keywords=(
                    "sounding_round.on_ratio",
                    "record.on_ratio",
                    "residual_off_cnt",
                    "residual_off_pct",
                    "explained_off_pct",
                    "sounding_round.total",
                    "sounding_round.on_cnt",
                    "record.total",
                    "flag_on_cnt",
                    "flag_off_cnt",
                    "reasons[0]",
                    "reasons[1]",
                    "reasons[2]",
                    "reasons[3]",
                    "reasons[4]",
                ),
                max_claims=max(8, MAX_DOMAIN_WORKFLOW_CLAIMS - (7 if m34_summary else 1)),
            )
            if m34_summary:
                tot_m = int(m34_summary["total_records"])
                on_m = int(m34_summary["on_records"])
                for k_c, val_c, u_c, lbl_c, ss_c in (
                    ("$.spf_model_type.count_3d", m34_summary["count_3d"], "条", "SPF 生效态 3D 模型样本数 (spfModelType=0)", tot_m),
                    ("$.spf_model_type.pct_3d_of_total", m34_summary["pct_3d_of_total"], "%", "SPF 3D 模型占全量比例", tot_m),
                    ("$.spf_model_type.pct_3d_of_on", m34_summary["pct_3d_of_on"], "%", "SPF 3D 模型占生效态比例", on_m),
                    ("$.spf_model_type.count_4d", m34_summary["count_4d"], "条", "SPF 生效态 4D 模型样本数 (spfModelType=1)", tot_m),
                    ("$.spf_model_type.pct_4d_of_total", m34_summary["pct_4d_of_total"], "%", "SPF 4D 模型占全量比例", tot_m),
                    ("$.spf_model_type.pct_4d_of_on", m34_summary["pct_4d_of_on"], "%", "SPF 4D 模型占生效态比例", on_m),
                ):
                    norm_claims[k_c] = _make_claim(
                        path=k_c,
                        value=val_c,
                        unit=u_c,
                        label=lbl_c,
                        digest=digest,
                        sample_size=ss_c,
                        coverage_status=delegated.coverage_status,
                        is_exact_ratio=(u_c == "%" and delegated.coverage_status == "partial"),
                    )
            norm_claims["$.residual_off_ratio"] = _make_claim(
                path="$.residual_off_ratio",
                value=res_ratio,
                unit="ratio",
                label="SPF 5条件全满足仍未生效残余比例 (residual_off / off_total)",
                digest=digest,
                sample_size=delegated.row_count,
                coverage_status=delegated.coverage_status,
                is_exact_ratio=(delegated.coverage_status == "partial"),
            )
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:spf_audit",
                evidence_type=EvidenceType.ACTIVATION_RATIO,
                grain=DrillLevel.SOUNDING_ROUND,
                coverage_status=delegated.coverage_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:spf_audit",
                    dataset_ids=dataset_ids,
                    metrics=[flag_field],
                    evidence_type=EvidenceType.ACTIVATION_RATIO,
                    drill_level=DrillLevel.SOUNDING_ROUND,
                    scope=scope,
                ),
                row_count=delegated.row_count,
                brief_highlights=(
                    f"{delegated.brief_highlights} | residual_off_ratio={res_ratio:.4f}{m34_hl}"
                    f" | 已产出 {len(child_ids)} 张套图"
                ),
                summary_dict=norm_summary,
                claimable_metrics=norm_claims,
                limitations=list(delegated.limitations),
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        # 自定义 where_sql 切片下的零拷贝视图过滤 SPF 审计（同步产出 2 张原生图表）
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        per_ds: dict[str, Any] = {}
        claims: dict[str, ClaimableMetric] = {}
        limitations: list[str] = []
        row_count = 0
        cov_status: Literal["complete", "partial"] = "complete"
        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            if _check_audit_row_count(con, meta) > 0:
                cov_status = "partial"
            con.execute("ALTER VIEW v_l1_srs_valid RENAME TO __base_v_l1_srs_valid;")
            con.execute(
                f"CREATE TEMP VIEW v_l1_srs_valid AS SELECT * FROM __base_v_l1_srs_valid WHERE ({clean_where});"
            )
            avail = set(_describe_view_cols(con, "v_l1_srs_valid").keys())
            for did in dataset_ids:
                ar = compute_activation_ratios_three_tier(con, flag_field, dataset_id=did, available_cols=avail)
                per_ds[did] = ar
                if ar.get("available"):
                    row_count += int(ar["record"]["total"])
        res_ratio, res_eval_ratio, sr_on, rc_on = _extract_spf_residual_metrics(per_ds)
        spf_where_charts = _build_spf_charts_from_activation(
            rt,
            activation_per_ds=per_ds,
            flag_field=flag_field,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            where_sql=clean_where,
            cov_status=cov_status,
        )
        child_refs, child_ids = _pack_child_chart_refs(spf_where_charts)

        claims["$.residual_off_ratio"] = _make_claim(
            path="$.residual_off_ratio",
            value=res_ratio,
            unit="ratio",
            label="SPF 残余未生效比例 (where_sql 切片)",
            digest=digest,
            sample_size=row_count,
            coverage_status=cov_status,
            is_exact_ratio=(cov_status == "partial"),
        )
        if sr_on is not None:
            claims["$.sounding_round_on_ratio"] = _make_claim(
                path="$.sounding_round_on_ratio",
                value=sr_on,
                unit="ratio",
                label="SPF 轮发去重级生效占比 (where_sql 切片)",
                digest=digest,
                sample_size=row_count,
                coverage_status=cov_status,
                is_exact_ratio=True,
            )
        if rc_on is not None:
            claims["$.record_on_ratio"] = _make_claim(
                path="$.record_on_ratio",
                value=rc_on,
                unit="ratio",
                label="SPF 原始记录级生效占比 (where_sql 切片)",
                digest=digest,
                sample_size=row_count,
                coverage_status=cov_status,
                is_exact_ratio=True,
            )
        norm_summary = {
            "op": "domain_workflow",
            "workflow": "spf_audit",
            "where_sql": clean_where,
            "flag_field": flag_field,
            "spf_columns_available": True,
            "activation": per_ds,
            "residual_off_ratio": res_ratio,
            "residual_off_of_evaluated_ratio": res_eval_ratio,
            "sounding_round_on_ratio": sr_on,
            "record_on_ratio": rc_on,
            "child_chart_refs": child_refs,
            "child_chart_artifact_ids": child_ids,
            "chart_artifact_ids": child_ids,
        }
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:spf_audit",
            evidence_type=EvidenceType.ACTIVATION_RATIO,
            grain=DrillLevel.SOUNDING_ROUND,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:spf_audit",
                dataset_ids=dataset_ids,
                metrics=[flag_field],
                evidence_type=EvidenceType.ACTIVATION_RATIO,
                drill_level=DrillLevel.SOUNDING_ROUND,
                scope=scope,
            ),
            row_count=row_count,
            brief_highlights=(
                f"spf_audit(where={clean_where}): N={row_count}, 轮发去重占比={sr_on}, "
                f"记录级占比={rc_on}, residual_off_ratio={res_ratio:.4f} | 已产出 {len(child_ids)} 张套图"
            ),
            summary_dict=norm_summary,
            claimable_metrics=claims,
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "changepoint":
        raw_m_param = (
            params.get("metrics")
            or params.get("metric")
            or params.get("metric_col")
            or params.get("column")
            or params.get("y_col")
            or params.get("target_metric")
            or params.get("metric_name")
        )
        explicit_metric_supplied = bool(raw_m_param)
        m_param = raw_m_param or "taValue"
        metrics_list = [str(x).strip() for x in m_param if str(x).strip()] if isinstance(m_param, (list, tuple)) else [str(m_param).strip()]
        if not metrics_list:
            metrics_list = ["taValue"]

        # 将 bfgain / instBfSinrGain / instBfSinrGain[*] 自动展开为数据集中真实存在的全部活跃流列 instBfSinrGain[0..K-1]
        is_bfgain_wildcard = any(
            m.lower() in ("bfgain", "instbfsinrgain", "instbfsinrgain[*]") for m in metrics_list
        )
        if is_bfgain_wildcard:
            with _open_session_duckdb_compat(rt, dataset_ids=dataset_ids, mounts=mounts) as (con, _meta):
                cols_info = con.execute("DESCRIBE v_l1_srs_valid").fetchall()
                bf_cols = sorted(
                    [str(r[0]) for r in cols_info if re.fullmatch(r"instBfSinrGain\[\d+\]", str(r[0]))],
                    key=lambda c: int(re.search(r"\[(\d+)\]", c).group(1)),  # type: ignore[union-attr]
                )
            if bf_cols:
                metrics_list = bf_cols

        if not explicit_metric_supplied:
            # 若调用方未显式传 metric 且 taValue 为常数平坦列，严禁静默输出无关的平坦 taValue 散点图误判“整体平稳无阶跃”
            try:
                with _open_session_duckdb_compat(rt, dataset_ids=dataset_ids, mounts=mounts) as (con, _meta):
                    ta_rng = con.execute(
                        "SELECT MAX(CAST(taValue AS DOUBLE)) - MIN(CAST(taValue AS DOUBLE)) FROM v_l1_srs_valid WHERE taValue IS NOT NULL"
                    ).fetchone()
                    if ta_rng and ta_rng[0] is not None and float(ta_rng[0]) <= 1e-6:
                        raise ValueError(
                            "domain_workflow(workflow='changepoint') 未指定 metric 参数且默认列 taValue 全程恒定无波动；"
                            "请显式传入目标指标参数，例如 params={'workflow': 'changepoint', 'metric': 'instBfSinrGain[*]'} "
                            "或 params={'workflow': 'changepoint', 'metric': 'usrRsrp'}。"
                        )
            except ValueError:
                raise
            except Exception:
                pass

        if not is_custom_where:
            delegated = run_analyze_series(
                rt,
                op=AnalyzeSeriesOp.CHANGEPOINT,
                dataset_ids=dataset_ids,
                metrics=metrics_list,
                mounts=mounts,
                scope=scope,
            )
            cp_charts: list[ToolArtifact] = []
            cp_scan = delegated.summary_dict.get("changepoint_scan") if isinstance(delegated.summary_dict, dict) else {}
            cp_markers = (
                cp_scan.get("clustered_events") or cp_scan.get("changepoints") or []
                if isinstance(cp_scan, dict)
                else []
            )
            try:
                if len(metrics_list) >= 2 and all(re.fullmatch(r"instBfSinrGain\[\d+\]", m) for m in metrics_list):
                    from .render_chart import run_emit_chart

                    cp_charts.append(
                        run_emit_chart(
                            rt,
                            dataset_ids=dataset_ids,
                            chart_type="scatter",
                            title="各空间流瞬时赋形增益 (instBfSinrGain[*]) 时序变化",
                            x_col="ts_epoch_ms",
                            y_cols=["instBfSinrGain[*]"],
                            facet_col="cell_key",
                            mounts=mounts,
                            scope=scope,
                        )
                    )
                else:
                    cp_charts.append(
                        run_render_chart(
                            rt,
                            chart_type=ChartType.SCATTER,
                            dataset_ids=dataset_ids,
                            metric=metrics_list[0],
                            drill_level=DrillLevel.RESOURCE,
                            changepoint_markers=cp_markers if isinstance(cp_markers, list) else None,
                            mounts=mounts,
                            scope=scope,
                        )
                    )
            except Exception:
                pass
            child_refs, child_ids = _pack_child_chart_refs(cp_charts)

            norm_summary = dict(delegated.summary_dict)
            norm_summary["op"] = "domain_workflow"
            norm_summary["workflow"] = "changepoint"
            norm_summary["metrics"] = metrics_list
            norm_summary["where_sql"] = clean_where
            norm_summary["delegated_artifact_id"] = delegated.artifact_id
            norm_summary["child_chart_refs"] = child_refs
            norm_summary["child_chart_artifact_ids"] = child_ids
            norm_summary["chart_artifact_ids"] = child_ids
            norm_claims = _select_top_claims(
                delegated.claimable_metrics,
                digest=digest,
                default_sample_size=delegated.row_count,
                priority_keywords=(
                    "event_cluster_count",
                    "sustained_step_episode_count",
                    "isolated_spike_episode_count",
                    "total_detected_changepoints",
                    "total_samples",
                    "clustered_events[0]",
                    "clustered_events[1]",
                    "cross_cell_divergences[0]",
                ),
                max_claims=MAX_DOMAIN_WORKFLOW_CLAIMS,
            )
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:changepoint",
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                grain=DrillLevel.RESOURCE,
                coverage_status=delegated.coverage_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:changepoint",
                    dataset_ids=dataset_ids,
                    metrics=metrics_list,
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    drill_level=DrillLevel.RESOURCE,
                    scope=scope,
                ),
                row_count=delegated.row_count,
                brief_highlights=delegated.brief_highlights,
                summary_dict=norm_summary,
                claimable_metrics=norm_claims,
                limitations=list(delegated.limitations),
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        cp_where_charts: list[ToolArtifact] = []
        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            cov_status = "partial" if _check_audit_row_count(con, meta) > 0 else "complete"
            con.execute("ALTER VIEW v_l1_srs_valid RENAME TO __base_v_l1_srs_valid;")
            con.execute(
                f"CREATE TEMP VIEW v_l1_srs_valid AS SELECT * FROM __base_v_l1_srs_valid WHERE ({clean_where});"
            )
            if _view_exists(con, "v_l1_srs_raw"):
                con.execute("ALTER VIEW v_l1_srs_raw RENAME TO __base_v_l1_srs_raw;")
                con.execute(
                    f"CREATE TEMP VIEW v_l1_srs_raw AS SELECT * FROM __base_v_l1_srs_raw WHERE ({clean_where});"
                )
            avail = set(_describe_view_cols(con, "v_l1_srs_valid").keys())
            m0 = next((x for x in metrics_list if x in avail), metrics_list[0])
            session_scs = resolve_session_scs_khz(rt.db, con, dataset_ids, meta)
            cp = scan_changepoints(
                con,
                m0,
                dataset_id=dataset_ids[0] if dataset_ids else None,
                available_cols=avail,
                scs_khz=session_scs,
                actual_time_range=meta.get("actual_time_range"),
            )
            if m0 in avail and "radio_slot" in avail:
                try:
                    sc_spec = build_scatter_chart_spec(
                        con,
                        artifact_id="pending",
                        metric=m0,
                        dataset_labels=rt.get_dataset_labels(dataset_ids, mounts),
                        available_cols=avail,
                        sentinels=sentinels_map.get(m0),
                        drill_level=DrillLevel.RESOURCE,
                        scs_khz=session_scs,
                        changepoint_markers=cp.get("clustered_events") or cp.get("changepoints") or None,
                    )
                    cp_where_charts.append(
                        _register_workflow_chart_spec(
                            rt,
                            spec=sc_spec,
                            dataset_ids=dataset_ids,
                            metrics=[m0],
                            drill_level=DrillLevel.RESOURCE,
                            row_count=sum(len(s.data) for s in sc_spec.series),
                            brief_highlights=f"已生成 {m0} 变点散点图（where={clean_where}）",
                            scope=scope,
                            op="changepoint_scatter",
                            qfp_payload={"tool": "wf_chart", "wf": "cp_sc", "ds": sorted(dataset_ids), "m": m0, "where": clean_where},
                        )
                    )
                except Exception:
                    pass
        child_refs, child_ids = _pack_child_chart_refs(cp_where_charts)
        ep_cnt = int(cp.get("event_cluster_count") or 0)
        tot_samples = int(cp.get("total_samples") or 0)
        claims = {
            "$.changepoint_scan.event_cluster_count": _make_claim(
                path="$.changepoint_scan.event_cluster_count",
                value=ep_cnt,
                unit="次",
                label=f"{m0} 独立突变事件簇数 (where_sql 切片)",
                digest=digest,
                sample_size=tot_samples,
                coverage_status=cov_status,
            ),
            "$.changepoint_scan.total_samples": _make_claim(
                path="$.changepoint_scan.total_samples",
                value=tot_samples,
                unit="条",
                label=f"{m0} 变点扫描有效样本数",
                digest=digest,
                sample_size=tot_samples,
                coverage_status=cov_status,
            ),
        }
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:changepoint",
            evidence_type=EvidenceType.CHANGEPOINT_SCAN,
            grain=DrillLevel.RESOURCE,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:changepoint",
                dataset_ids=dataset_ids,
                metrics=[m0],
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=tot_samples,
            brief_highlights=f"changepoint({m0}, where={clean_where}): 检出 {ep_cnt} 处独立突变事件簇 (N={tot_samples})",
            summary_dict={
                "op": "domain_workflow",
                "workflow": "changepoint",
                "where_sql": clean_where,
                "changepoint_scan": cp,
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            },
            claimable_metrics=claims,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "joint_l1_l2":
        flag_field = str(params.get("feature_flag_field") or params.get("flag_field") or "codeUsrSpfFlag")
        target_ambrs = params.get("target_ambrs")
        focus_mode = str(params.get("focus_mode") or "full")
        eff_scope, where_ambrs = _apply_where_to_scope_best_effort(scope, clean_where)
        unpushed_where = _detect_unpushed_where_predicates(clean_where)
        eff_target_ambrs = list(target_ambrs) if target_ambrs else where_ambrs
        delegated, chart_arts = run_joint_ambr_analysis(
            rt,
            dataset_ids=dataset_ids,
            feature_flag_field=flag_field,
            target_ambrs=eff_target_ambrs,
            mounts=mounts,
            scope=eff_scope,
            focus_mode=focus_mode,
        )
        # REG-P1-03：无损透传全部 15 张跨层联动图 ArtifactRef 及完整 60+ 核心指标 Claim
        child_refs, child_ids = _pack_child_chart_refs(chart_arts)
        norm_summary = dict(delegated.summary_dict)
        norm_summary["op"] = "domain_workflow"
        norm_summary["workflow"] = "joint_l1_l2"
        norm_summary["where_sql"] = clean_where
        norm_summary["delegated_artifact_id"] = delegated.artifact_id
        norm_summary["child_chart_refs"] = child_refs
        norm_summary["child_chart_artifact_ids"] = child_ids
        norm_summary["chart_artifact_ids"] = child_ids
        joint_limitations = list(delegated.limitations)
        if unpushed_where:
            norm_summary["unpushed_where_predicates"] = unpushed_where
            joint_limitations.append(
                f"[WHERE_NOT_PUSHED_DOWN] domain_workflow:joint_l1_l2 仅支持将 cell_key / crnti / ambr 等值条件下推至联合分析范围；"
                f"其余 where_sql 条件 ({unpushed_where}) 未下推，当前结果覆盖匹配范围内的全量样本。如需按该条件精确切片，请使用 run_sql 或因果探针。"
            )
        _joint_wl = delegated.summary_dict.get("queried_entity_whitelist")
        if not isinstance(_joint_wl, dict):
            _joint_wl = {}
            _ds_map = delegated.summary_dict.get("datasets")
            if isinstance(_ds_map, dict):
                _wl_sets: dict[str, list[Any]] = {
                    "ambr": [],
                    "crnti": [],
                    "cell_key": [],
                    "bwpId": [],
                    "wall_time_hms": [],
                }
                _wl_seen: dict[str, set[str]] = {k: set() for k in _wl_sets}

                def _wl_add(bk: str, rv: Any) -> None:
                    if rv is None or isinstance(rv, bool):
                        return
                    s = str(rv).strip()
                    if s and s not in _wl_seen[bk] and len(_wl_sets[bk]) < 500:
                        _wl_seen[bk].add(s)
                        _wl_sets[bk].append(rv)

                for _dobj in _ds_map.values():
                    if not isinstance(_dobj, dict):
                        continue
                    for _ak, _ainfo in ((_dobj.get("ambr_mapping") or {}).get("ambrs") or {}).items():
                        _wl_add("ambr", _ak)
                        if isinstance(_ainfo, dict):
                            for _ck in _ainfo.get("crnti_list") or []:
                                _wl_add("crnti", _ck)
                            for _tf in ("start_time", "end_time"):
                                _mt = re.search(r"\b(\d{1,2}:\d{2}:\d{2})\b", str(_ainfo.get(_tf) or ""))
                                if _mt:
                                    _wl_add("wall_time_hms", ":".join(p.zfill(2) for p in _mt.group(1).split(":")))
                    for _sa in (_dobj.get("l1_summary") or {}).values():
                        if isinstance(_sa, dict):
                            for _cell in _sa.get("cells") or []:
                                _wl_add("cell_key", _cell)
                            for _bwp in _sa.get("bwp_values") or []:
                                _wl_add("bwpId", _bwp)
                _joint_wl = {k: v for k, v in _wl_sets.items() if v}
        norm_summary["queried_entity_whitelist"] = dict(_joint_wl)
        norm_claims = _select_top_claims(
            delegated.claimable_metrics,
            digest=digest,
            default_sample_size=delegated.row_count,
            priority_keywords=(
                "delta",
                "spectral_efficiency",
                "srs_weight_ratio_pct",
                "mean_schrank",
                "on_ratio",
                "total_ambr_count",
                "instbfsinrgain",
                "chereliarho",
                "usrrsrp",
                "presinr",
                "tb0schmcs",
            ),
            max_claims=max(MAX_DOMAIN_WORKFLOW_CLAIMS, len(delegated.claimable_metrics)),
        )
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:joint_l1_l2",
            evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
            grain=DrillLevel.SEGMENT,
            coverage_status=delegated.coverage_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:joint_l1_l2",
                dataset_ids=dataset_ids,
                metrics=["ambr", "spectral_efficiency"],
                evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
                drill_level=DrillLevel.SEGMENT,
                scope=eff_scope,
            ),
            row_count=delegated.row_count,
            brief_highlights=f"{delegated.brief_highlights} | 已无损透传 {len(child_ids)} 张跨层联动图",
            summary_dict=norm_summary,
            claimable_metrics=norm_claims,
            limitations=joint_limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "tdd_cli":
        metric = str(params.get("metric") or params.get("metric_col") or "srsUeNiDb")
        group_by = str(params.get("group_by") or "symIdx")
        if not is_custom_where:
            delegated = run_compute_stats(
                rt,
                op=ComputeStatsOp.RANK_SUBGROUPS,
                dataset_ids=dataset_ids,
                metrics=[metric],
                group_by=group_by,
                mounts=mounts,
                scope=scope,
            )
            # REG-P1-02：无损产出 NI 时序散点图 + Slot×Sym×Ktc×RB 二维时频热力图 (>=2 张原生 ChartSpec)
            cli_charts: list[ToolArtifact] = []
            try:
                cli_charts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.SCATTER,
                        dataset_ids=dataset_ids,
                        metric=metric,
                        drill_level=DrillLevel.RESOURCE,
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            try:
                cli_charts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.HEATMAP,
                        dataset_ids=dataset_ids,
                        metric=metric,
                        drill_level=DrillLevel.SYM_RB,
                        agg_func="p50",
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            child_refs, child_ids = _pack_child_chart_refs(cli_charts)

            norm_summary = dict(delegated.summary_dict)
            norm_summary["op"] = "domain_workflow"
            norm_summary["workflow"] = "tdd_cli"
            norm_summary["where_sql"] = clean_where
            norm_summary["delegated_artifact_id"] = delegated.artifact_id
            norm_summary["child_chart_refs"] = child_refs
            norm_summary["child_chart_artifact_ids"] = child_ids
            norm_summary["chart_artifact_ids"] = child_ids
            norm_claims = _select_top_claims(
                delegated.claimable_metrics,
                digest=digest,
                default_sample_size=delegated.row_count,
                priority_keywords=(
                    "tdd_remote_cli_fingerprint",
                    "ktc_spread",
                    "per_cell_freq_ni",
                    "subgroups[0]",
                    "subgroups[1]",
                ),
                max_claims=MAX_DOMAIN_WORKFLOW_CLAIMS,
            )
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:tdd_cli",
                evidence_type=EvidenceType.SUBGROUP_RANK,
                grain=DrillLevel.SYM_RB,
                coverage_status=delegated.coverage_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:tdd_cli",
                    dataset_ids=dataset_ids,
                    metrics=[metric],
                    evidence_type=EvidenceType.SUBGROUP_RANK,
                    drill_level=DrillLevel.SYM_RB,
                    scope=scope,
                ),
                row_count=delegated.row_count,
                brief_highlights=f"{delegated.brief_highlights} | 已产出 {len(child_ids)} 张时频干扰套图",
                summary_dict=norm_summary,
                claimable_metrics=norm_claims,
                limitations=list(delegated.limitations),
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        # 带自定义 where_sql 切片的 TDD CLI 符号衰减扫描（同步产出 NI 散点 + 2D Slot×Sym×Ktc×RB 热力图）
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        cli_where_charts: list[ToolArtifact] = []
        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            cov_status = "partial" if _check_audit_row_count(con, meta) > 0 else "complete"
            con.execute("ALTER VIEW v_l1_srs_valid RENAME TO __base_v_l1_srs_valid;")
            con.execute(
                f"CREATE TEMP VIEW v_l1_srs_valid AS SELECT * FROM __base_v_l1_srs_valid WHERE ({clean_where});"
            )
            if _view_exists(con, "v_l1_srs_raw"):
                con.execute("ALTER VIEW v_l1_srs_raw RENAME TO __base_v_l1_srs_raw;")
                con.execute(
                    f"CREATE TEMP VIEW v_l1_srs_raw AS SELECT * FROM __base_v_l1_srs_raw WHERE ({clean_where});"
                )
            col_types = _describe_view_cols(con, "v_l1_srs_valid")
            avail = set(col_types.keys())
            rm = _resolve_col_name(metric, col_types) or metric
            mq = sql_ident(rm)
            rows_sym = con.execute(
                f"""
                SELECT TRY_CAST(symIdx AS BIGINT) AS sy,
                       QUANTILE_CONT(TRY_CAST({mq} AS DOUBLE), 0.50) AS p50,
                       COUNT({mq}) AS n
                FROM v_l1_srs_valid
                WHERE symIdx IS NOT NULL AND {mq} IS NOT NULL
                GROUP BY 1
                ORDER BY 1
                """
            ).fetchall()
            labels_cli = rt.get_dataset_labels(dataset_ids, mounts)
            session_scs = resolve_session_scs_khz(rt.db, con, dataset_ids, meta)
            if rm in avail and "radio_slot" in avail:
                try:
                    sc_spec = build_scatter_chart_spec(
                        con,
                        artifact_id="pending",
                        metric=rm,
                        dataset_labels=labels_cli,
                        available_cols=avail,
                        sentinels=sentinels_map.get(rm),
                        drill_level=DrillLevel.RESOURCE,
                        scs_khz=session_scs,
                    )
                    cli_where_charts.append(
                        _register_workflow_chart_spec(
                            rt,
                            spec=sc_spec,
                            dataset_ids=dataset_ids,
                            metrics=[rm],
                            drill_level=DrillLevel.RESOURCE,
                            row_count=sum(len(s.data) for s in sc_spec.series),
                            brief_highlights=f"已生成 {rm} 时序散点图（where={clean_where}）",
                            scope=scope,
                            op="tdd_cli_scatter",
                            qfp_payload={"tool": "wf_chart", "wf": "cli_sc", "ds": sorted(dataset_ids), "m": rm, "where": clean_where},
                        )
                    )
                except Exception:
                    pass
                try:
                    m_unit = _sanitize_display_unit(rt.catalog.get_field_unit(rm, "l1_srs"))
                    hm_spec = build_heatmap_chart_spec(
                        con,
                        artifact_id="pending",
                        metric=rm,
                        dataset_labels=labels_cli,
                        available_cols=avail,
                        drill_level=DrillLevel.SYM_RB,
                        scs_khz=session_scs,
                        agg_func="p50",
                        metric_unit=m_unit,
                    )
                    cli_where_charts.append(
                        _register_workflow_chart_spec(
                            rt,
                            spec=hm_spec,
                            dataset_ids=dataset_ids,
                            metrics=[rm],
                            drill_level=DrillLevel.SYM_RB,
                            row_count=sum(len(s.data) for s in hm_spec.series),
                            brief_highlights=f"已生成 {rm} Slot×Sym×Ktc×RB 2D 时频热力图（where={clean_where}）",
                            scope=scope,
                            op="tdd_cli_heatmap",
                            qfp_payload={"tool": "wf_chart", "wf": "cli_hm", "ds": sorted(dataset_ids), "m": rm, "where": clean_where},
                        )
                    )
                except Exception:
                    pass

        child_refs, child_ids = _pack_child_chart_refs(cli_where_charts)
        sym_list = [(int(r[0]), float(r[1]), int(r[2])) for r in rows_sym if r[0] is not None and r[1] is not None]
        n_tot = sum(x[2] for x in sym_list)
        det = _detect_tdd_remote_cli_decay(sym_list)
        claims = {}
        if det:
            claims["$.tdd_remote_cli_fingerprint.decay_db"] = _make_claim(
                path="$.tdd_remote_cli_fingerprint.decay_db",
                value=det["decay_db"],
                unit="dB",
                label=f"TDD远端CLI符号衰减量 (sym{det['early_sym']}→sym{det['late_sym']})",
                digest=digest,
                sample_size=n_tot,
                coverage_status=cov_status,
            )
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:tdd_cli",
            evidence_type=EvidenceType.SUBGROUP_RANK,
            grain=DrillLevel.SYM_RB,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:tdd_cli",
                dataset_ids=dataset_ids,
                metrics=[rm],
                evidence_type=EvidenceType.SUBGROUP_RANK,
                drill_level=DrillLevel.SYM_RB,
                scope=scope,
            ),
            row_count=n_tot,
            brief_highlights=(
                f"tdd_cli({rm}, where={clean_where}): "
                + (
                    f"命中符号衰减指纹 sym{det['early_sym']}→sym{det['late_sym']} 衰减={det['decay_db']} dB"
                    if det
                    else "未检出明显前序到后序符号衰减指纹"
                )
                + f" | 已产出 {len(child_ids)} 张时频干扰套图"
            ),
            summary_dict={
                "op": "domain_workflow",
                "workflow": "tdd_cli",
                "where_sql": clean_where,
                "tdd_remote_cli_fingerprint": det or {"detected": False},
                "rows": [{"symIdx": s, "p50": round(p, 4), "n": n} for s, p, n in sym_list],
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            },
            claimable_metrics=claims,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "waveform_suite":
        req_wf_view = str(params.get("view") or "").strip().lower() or None
        raw_metrics_param = (
            params.get("metrics")
            or params.get("y_cols")
            or params.get("metric")
            or params.get("metric_col")
        )
        max_pts_per_series = max(16, min(4000, int(params.get("max_points_per_series", 2500))))
        max_streams = max(1, min(8, int(params.get("max_streams", 8))))
        max_cells = max(1, min(12, int(params.get("max_cells", 6))))
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        wf_limitations: list[str] = []
        wf_charts: list[ToolArtifact] = []
        wf_claims: dict[str, ClaimableMetric] = {}
        labels = rt.get_dataset_labels(dataset_ids, mounts)

        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            audit_cnt = _check_audit_row_count(con, meta)
            cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
            if audit_cnt > 0:
                wf_limitations.append(
                    f"检测到 v_audit_rows 存在 {audit_cnt} 条流控截断或结构异常行，波形套图已标记 coverage_status='partial'。"
                )

            if req_wf_view and _view_exists(con, req_wf_view):
                wf_view = req_wf_view
            elif req_wf_view in ("l2", "l2_537", "v_l2_537_valid", "v_l2_537_tti") and _view_exists(con, "v_l2_537_valid"):
                wf_view = "v_l2_537_valid"
            elif meta.get("has_l1") and _view_exists(con, "v_l1_srs_valid"):
                wf_view = "v_l1_srs_valid"
            elif meta.get("has_l2") and _view_exists(con, "v_l2_537_valid"):
                wf_view = "v_l2_537_valid"
            else:
                raise ValueError("waveform_suite 未找到可用 L1/L2 视图")

            wf_where = validate_safe_where_fragment(str(where_raw), view=wf_view) if where_raw else "TRUE"
            col_types = _describe_view_cols(con, wf_view)
            has_arr_wf = (not ("l2" in wf_view)) and _view_exists(con, "v_l1_srs_arrays")
            arr_types_wf = _describe_view_cols(con, "v_l1_srs_arrays") if has_arr_wf else {}
            wf_scs = resolve_session_scs_khz(rt.db, con, dataset_ids, meta)
            is_l2_wf = "l2" in wf_view
            st_wf = "l2_537" if is_l2_wf else "l1_srs"
            arr_expr_map: dict[str, str] = {}

            def _expand_wf_family(prefix: str) -> list[str]:
                pat = re.compile(rf"^{re.escape(prefix)}\[(\d+)\]$", re.IGNORECASE)
                matched = [
                    (int(m.group(1)), c)
                    for c in col_types
                    if (m := pat.match(c)) is not None and _is_numeric_duckdb_type(col_types[c])
                ]
                if matched:
                    matched.sort(key=lambda pair: pair[0])
                    return [c for _, c in matched[:max_streams]]
                # 5~8 流长数组由 ETL 折叠存入 v_l1_srs_arrays 的 LIST 列，按 1-indexed 下标无损展开
                if arr_types_wf:
                    real_arr = _resolve_col_name(prefix, arr_types_wf)
                    if real_arr and ("[]" in arr_types_wf[real_arr] or "LIST" in arr_types_wf[real_arr].upper()):
                        try:
                            r_len = con.execute(
                                f"SELECT MAX(len({sql_ident(real_arr)})) FROM v_l1_srs_arrays WHERE {sql_ident(real_arr)} IS NOT NULL"
                            ).fetchone()
                            k_len = min(max_streams, int(r_len[0] or 0)) if r_len else 0
                        except Exception:
                            k_len = 0
                        if k_len > 0:
                            out_cols: list[str] = []
                            for idx_s in range(k_len):
                                vcol = f"{real_arr}[{idx_s}]"
                                arr_expr_map[vcol] = f"TRY_CAST(a.{sql_ident(real_arr)}[{idx_s + 1}] AS DOUBLE)"
                                out_cols.append(vcol)
                            return out_cols
                return []

            # 组装面板定义: list[(panel_id, panel_title, cols_in_panel)]
            panels: list[tuple[str, str, list[str]]] = []
            seen_panel_cols: set[str] = set()

            if raw_metrics_param:
                req_list = (
                    [str(x).strip() for x in raw_metrics_param if str(x).strip()]
                    if isinstance(raw_metrics_param, (list, tuple))
                    else [str(raw_metrics_param).strip()]
                )
                grouped_fams: dict[str, list[str]] = {}
                scalar_bucket: list[str] = []
                for rm in req_list:
                    rm_low = rm.lower()
                    fam_key: str | None = None
                    if rm_low in ("bfgain", "bf_gain", "instbfsinrgain", "instbfsinrgain[*]"):
                        fam_key = "instBfSinrGain"
                    elif rm_low in ("postsinr", "postsinrperue", "postsinrperue[*]"):
                        fam_key = "postSinrPerUe"
                    elif rm_low in ("portrsrp", "portfreqrsrpuser", "portfreqrsrpuser[*]"):
                        fam_key = "portFreqRsrpUser"
                    elif rm_low in ("chereliarho", "chereliarho[*]"):
                        fam_key = "cheReliaRho"
                    elif rm.endswith("[*]"):
                        fam_key = rm[:-3].strip()

                    if fam_key is not None:
                        exp_cols = _expand_wf_family(fam_key)
                        if exp_cols:
                            grouped_fams.setdefault(fam_key, [])
                            for ec in exp_cols:
                                if ec.lower() not in seen_panel_cols:
                                    seen_panel_cols.add(ec.lower())
                                    grouped_fams[fam_key].append(ec)
                            continue

                    rc = _resolve_col_name(rm, col_types)
                    if rc and _is_numeric_duckdb_type(col_types[rc]) and rc.lower() not in seen_panel_cols:
                        seen_panel_cols.add(rc.lower())
                        m_arr = re.match(r"^([A-Za-z0-9_]+)\[\d+\]$", rc)
                        if m_arr:
                            grouped_fams.setdefault(m_arr.group(1), []).append(rc)
                        else:
                            scalar_bucket.append(rc)
                    else:
                        # 支持显式指定某折叠流元素（如 instBfSinrGain[5]）
                        m_idx_req = re.match(r"^([A-Za-z0-9_]+)\[(\d+)\]$", rm)
                        if m_idx_req and arr_types_wf:
                            real_arr = _resolve_col_name(m_idx_req.group(1), arr_types_wf)
                            s_i = int(m_idx_req.group(2))
                            if real_arr and s_i < max_streams:
                                vcol = f"{real_arr}[{s_i}]"
                                if vcol.lower() not in seen_panel_cols:
                                    seen_panel_cols.add(vcol.lower())
                                    arr_expr_map[vcol] = f"TRY_CAST(a.{sql_ident(real_arr)}[{s_i + 1}] AS DOUBLE)"
                                    grouped_fams.setdefault(real_arr, []).append(vcol)
                                continue
                        exp_cols = _expand_wf_family(rm)
                        if exp_cols:
                            grouped_fams.setdefault(rm, [])
                            for ec in exp_cols:
                                if ec.lower() not in seen_panel_cols:
                                    seen_panel_cols.add(ec.lower())
                                    grouped_fams[rm].append(ec)

                for fk, fcols in grouped_fams.items():
                    if fcols:
                        fcols.sort(
                            key=lambda c: int(m.group(1)) if (m := re.search(r"\[(\d+)\]", c)) else 0
                        )
                        panels.append((fk, f"{fk} 多流联动波形 ({len(fcols)} 流)", fcols[:max_streams]))
                if scalar_bucket:
                    panels.append(("scalar_metrics", f"{', '.join(scalar_bucket[:3])} 多小区联动波形", scalar_bucket[:max_streams]))
            else:
                if not is_l2_wf:
                    for fk, f_zh in (
                        ("instBfSinrGain", "瞬时赋形增益 instBfSinrGain"),
                        ("postSinrPerUe", "赋形后 SINR postSinrPerUe"),
                        ("portFreqRsrpUser", "分端口功率 portFreqRsrpUser"),
                    ):
                        exp_cols = _expand_wf_family(fk)
                        if exp_cols and len(panels) < 2:
                            panels.append((fk, f"{f_zh} 多流高保真联动波形 ({len(exp_cols)} 流)", exp_cols))
                            seen_panel_cols.update(c.lower() for c in exp_cols)
                    for sc_cand, sc_zh in (
                        ("usrRsrp", "用户接收功率 usrRsrp"),
                        ("preSinr", "赋形前 preSinr"),
                        ("srsUeNiDb", "用户底噪 srsUeNiDb"),
                    ):
                        rc = _resolve_col_name(sc_cand, col_types)
                        if rc and _is_numeric_duckdb_type(col_types[rc]) and rc.lower() not in seen_panel_cols:
                            panels.append((rc, f"{sc_zh} 多小区同步波形", [rc]))
                            seen_panel_cols.add(rc.lower())
                            if len(panels) >= 3:
                                break
                else:
                    for sc_cand, sc_zh in (
                        ("tb0SchMcs", "调度 MCS tb0SchMcs"),
                        ("dlMcs", "下行 MCS dlMcs"),
                        ("schRank", "实际调度流数 schRank"),
                        ("se_byte_per_rb", "单 RB 谱效 se_byte_per_rb"),
                    ):
                        rc = _resolve_col_name(sc_cand, col_types)
                        if rc and _is_numeric_duckdb_type(col_types[rc]) and rc.lower() not in seen_panel_cols:
                            panels.append((rc, f"{sc_zh} 多小区同步波形", [rc]))
                            seen_panel_cols.add(rc.lower())
                            if len(panels) >= 3:
                                break

            all_needed_cols: list[str] = []
            seen_all_c: set[str] = set()
            for _, _, pcols in panels:
                for c in pcols:
                    if c.lower() not in seen_all_c:
                        seen_all_c.add(c.lower())
                        all_needed_cols.append(c)

            if not all_needed_cols:
                raise ValueError(f"waveform_suite 在视图 {wf_view} 中未找到可绘制的数值波形列")

            ts_col = "ts_epoch_ms" if "ts_epoch_ms" in col_types else ("radio_slot" if "radio_slot" in col_types else "file_row_id")
            x_unit: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
            wall_col = "wall_time_hms" if "wall_time_hms" in col_types else ("uwTime" if "uwTime" in col_types else None)
            cell_col = _resolve_col_name("cell_key", col_types) or _resolve_col_name("logicCellId", col_types)

            tsq = sql_ident(ts_col)
            uses_arr_join = bool(arr_expr_map and any(c in arr_expr_map for c in all_needed_cols))
            if uses_arr_join and "record_id" in col_types and "record_id" in arr_types_wf:
                join_cond_wf = "m.record_id = a.record_id"
                if "dataset_id" in col_types and "dataset_id" in arr_types_wf:
                    join_cond_wf += " AND m.dataset_id = a.dataset_id"
                wall_expr = f"CAST(m.{sql_ident(wall_col)} AS VARCHAR)" if wall_col else "''"
                cell_expr = f"COALESCE(NULLIF(TRIM(CAST(m.{sql_ident(cell_col)} AS VARCHAR)), ''), 'default_cell')" if cell_col else "'default_cell'"
                m_selects = ", ".join(
                    arr_expr_map[c] if c in arr_expr_map else f"TRY_CAST(m.{sql_ident(c)} AS DOUBLE)"
                    for c in all_needed_cols
                )
                rows_wf = con.execute(
                    f"""
                    SELECT TRY_CAST(m.{tsq} AS DOUBLE), {wall_expr}, {cell_expr}, {m_selects}
                    FROM (SELECT * FROM {wf_view} WHERE ({wf_where}) AND {tsq} IS NOT NULL) AS m
                    LEFT JOIN v_l1_srs_arrays AS a ON {join_cond_wf}
                    ORDER BY TRY_CAST(m.{tsq} AS DOUBLE) ASC
                    """
                ).fetchall()
            else:
                wall_expr = f"CAST({sql_ident(wall_col)} AS VARCHAR)" if wall_col else "''"
                cell_expr = f"COALESCE(NULLIF(TRIM(CAST({sql_ident(cell_col)} AS VARCHAR)), ''), 'default_cell')" if cell_col else "'default_cell'"
                m_selects = ", ".join(f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in all_needed_cols)
                rows_wf = con.execute(
                    f"""
                    SELECT TRY_CAST({tsq} AS DOUBLE), {wall_expr}, {cell_expr}, {m_selects}
                    FROM {wf_view}
                    WHERE ({wf_where}) AND {tsq} IS NOT NULL
                    ORDER BY TRY_CAST({tsq} AS DOUBLE) ASC
                    """
                ).fetchall()

            if not rows_wf:
                raise ValueError(f"waveform_suite 在视图 {wf_view} (where={wf_where}) 中无有效数据行")

            col_idx_map = {c: 3 + idx_c for idx_c, c in enumerate(all_needed_cols)}
            is_dbm_map = {c: _detect_is_dbm(rt, c, wf_view, None) for c in all_needed_cols}
            sent_map_c = {c: _get_sentinels_set(rt, c, wf_view) for c in all_needed_cols}
            unit_map_c = {
                c: _sanitize_display_unit(_get_field_unit_safe(rt, c, wf_view)) or ("dBm" if is_dbm_map[c] else "")
                for c in all_needed_cols
            }

            # 按 cell_key 聚拢高精时间序列，确保每个小区、每条流享有独立保极值配额
            by_cell_col: dict[str, dict[str, list[list[float]]]] = {}
            by_stream_all: dict[str, list[float]] = {c: [] for c in all_needed_cols}
            cell_order: list[str] = []
            seen_cells: set[str] = set()
            global_min_x: float | None = None
            global_max_x: float | None = None
            first_wall = ""
            last_wall = ""
            wall_samples: list[str] = []
            seen_walls: set[str] = set()

            for row in rows_wf:
                rx = row[0]
                if rx is None or isinstance(rx, bool):
                    continue
                fx = float(rx)
                if not math.isfinite(fx):
                    continue
                ck = str(row[2] or "default_cell").strip() or "default_cell"
                if ck not in seen_cells:
                    if len(cell_order) >= max_cells:
                        continue
                    seen_cells.add(ck)
                    cell_order.append(ck)
                    by_cell_col[ck] = {c: [] for c in all_needed_cols}
                if global_min_x is None or fx < global_min_x:
                    global_min_x = fx
                if global_max_x is None or fx > global_max_x:
                    global_max_x = fx
                w_str = str(row[1] or "").strip()
                if w_str:
                    w_core = w_str.split(".")[0]
                    if not first_wall:
                        first_wall = w_core
                    last_wall = w_core
                    if len(wall_samples) < 64 and w_core not in seen_walls:
                        seen_walls.add(w_core)
                        wall_samples.append(w_core)

                cell_map = by_cell_col[ck]
                for c in all_needed_cols:
                    rv = row[col_idx_map[c]]
                    if rv is None or isinstance(rv, bool):
                        continue
                    fy = float(rv)
                    if not math.isfinite(fy):
                        continue
                    if sent_map_c[c] and fy in sent_map_c[c]:
                        continue
                    if is_dbm_map[c] and not (LINEAR_POWER_MIN_DBM <= fy <= LINEAR_POWER_MAX_DBM):
                        continue
                    cell_map[c].append([fx, round(fy, 4)])
                    by_stream_all[c].append(fy)

            per_cell_summary: dict[str, dict[str, Any]] = {}
            per_stream_summary: dict[str, dict[str, Any]] = {}
            total_plotted_pts = 0
            any_downsampled = False

            for c in all_needed_cols:
                vals_c = by_stream_all[c]
                if not vals_c:
                    continue
                s_vals = sorted(vals_c)
                is_dbm_c = is_dbm_map[c]
                mean_c = rf_linear_power_mean(vals_c) if is_dbm_c else (sum(vals_c) / len(vals_c))
                per_stream_summary[c] = {
                    "column": c,
                    "unit": unit_map_c[c],
                    "is_dbm": is_dbm_c,
                    "n": len(vals_c),
                    "p50": round(quantile_linear(s_vals, 0.5), 4),
                    "mean": round(float(mean_c), 4) if mean_c is not None else None,
                    "min": round(s_vals[0], 4),
                    "max": round(s_vals[-1], 4),
                }

            for p_idx, (panel_id, panel_title, pcols) in enumerate(panels):
                series_specs: list[ChartSeriesSpec] = []
                panel_raw_pts = 0
                panel_plotted_pts = 0
                panel_downsampled = False
                multi_cell = len(cell_order) >= 2

                for ck in cell_order:
                    cell_stat = per_cell_summary.setdefault(ck, {})
                    for c in pcols:
                        raw_pts = by_cell_col[ck].get(c) or []
                        if not raw_pts:
                            continue
                        raw_n = len(raw_pts)
                        panel_raw_pts += raw_n
                        ys_cell = [p[1] for p in raw_pts]
                        ys_sorted = sorted(ys_cell)
                        is_dbm_c = is_dbm_map[c]
                        mean_cell = rf_linear_power_mean(ys_cell) if is_dbm_c else (sum(ys_cell) / len(ys_cell))
                        dec_pts = _extrema_preserving_xy_decimate(raw_pts, max_pts_per_series)
                        is_ds = len(dec_pts) < raw_n
                        if is_ds:
                            panel_downsampled = True
                            any_downsampled = True
                        panel_plotted_pts += len(dec_pts)
                        total_plotted_pts += len(dec_pts)
                        cell_stat[c] = {
                            "n": raw_n,
                            "plotted_points": len(dec_pts),
                            "downsampled": is_ds,
                            "unit": unit_map_c[c],
                            "is_dbm": is_dbm_c,
                            "p50": round(quantile_linear(ys_sorted, 0.5), 4),
                            "mean": round(float(mean_cell), 4) if mean_cell is not None else None,
                            "min": round(ys_sorted[0], 4),
                            "max": round(ys_sorted[-1], 4),
                        }
                        s_name = f"小区 {ck} · {c}" if multi_cell else c
                        s_id = f"wf_{panel_id}_{ck}_{c}".replace("[", "_").replace("]", "")
                        series_specs.append(
                            ChartSeriesSpec(
                                series_id=s_id,
                                name=s_name,
                                channel_role="normal",
                                data=dec_pts,
                            )
                        )

                if not series_specs:
                    continue

                p_unit = unit_map_c.get(pcols[0], "")
                y_label = f"{panel_id} ({p_unit})" if p_unit else panel_id
                is_short_win = (
                    x_unit == "epoch_ms"
                    and global_min_x is not None
                    and global_max_x is not None
                    and (global_max_x - global_min_x) < 5000.0
                )
                x_axis_name = (
                    "时间 (HH:MM:SS.mmm)"
                    if is_short_win
                    else ("时间 (HH:MM:SS)" if x_unit == "epoch_ms" else "空口帧-时隙 (SFN / Slot)")
                )
                sub_bits = [
                    f"小区={len(cell_order)} ({', '.join(cell_order[:4])})",
                    f"序列={len(series_specs)}",
                    f"SCS={wf_scs}kHz",
                ]
                if first_wall and last_wall:
                    sub_bits.append(f"时间窗={first_wall}~{last_wall}")
                sub_bits.append(
                    f"保极值降采样 {panel_raw_pts}→{panel_plotted_pts} 点"
                    if panel_downsampled
                    else f"全量无损 {panel_plotted_pts} 点"
                )

                wf_spec = ChartSpec(
                    artifact_id="pending",
                    chart_type=ChartType.SCATTER,
                    title=panel_title,
                    subtitle=" · ".join(sub_bits),
                    x_axis_name=x_axis_name,
                    y_axes=[{"name": y_label}],
                    series=series_specs,
                    mark_lines=[],
                    dataset_labels=labels,
                    drill_level=DrillLevel.RESOURCE,
                    coverage_status=cov_status,
                    x_unit=x_unit,
                    scs_khz=wf_scs,
                )
                c_qfp = compute_query_fingerprint(
                    {
                        "tool": "stat_tool",
                        "op": "domain_workflow:waveform_suite:chart",
                        "panel": panel_id,
                        "idx": p_idx,
                        "ds": sorted(dataset_ids),
                        "view": wf_view,
                        "where": wf_where,
                        "cols": pcols,
                        "max_pts": max_pts_per_series,
                    }
                )
                c_art = rt.register_artifact(
                    tool_name="render_chart",
                    op=f"waveform_suite:{panel_id}",
                    evidence_type=CHART_TYPE_TO_EVIDENCE[wf_spec.chart_type],
                    grain=DrillLevel.RESOURCE,
                    coverage_status=cov_status,
                    query_fingerprint=c_qfp,
                    semantic_fingerprint=compute_semantic_fingerprint(
                        tool_name="render_chart",
                        op=f"waveform_suite:{panel_id}",
                        dataset_ids=dataset_ids,
                        metrics=pcols[:4],
                        evidence_type=CHART_TYPE_TO_EVIDENCE[wf_spec.chart_type],
                        drill_level=DrillLevel.RESOURCE,
                        scope=scope,
                    ),
                    row_count=panel_plotted_pts,
                    brief_highlights=(
                        f"已生成 {panel_title}（{len(series_specs)} 条曲线，{panel_plotted_pts} 点，"
                        f"SCS={wf_scs}kHz，保极值4元组降采样={'是' if panel_downsampled else '否'}）"
                    ),
                    summary_dict={
                        "chart_mode": "waveform_suite",
                        "panel_id": panel_id,
                        "title": wf_spec.title,
                        "cells": cell_order,
                        "metrics": pcols,
                        "series_count": len(series_specs),
                        "raw_points": panel_raw_pts,
                        "plotted_points": panel_plotted_pts,
                        "downsampled": panel_downsampled,
                        "scs_khz": wf_scs,
                        "x_unit": x_unit,
                    },
                    chart_spec=wf_spec,
                    latency_ms=(time.perf_counter() - t0) * 1000.0,
                )
                wf_charts.append(c_art)

        child_refs, child_ids = _pack_child_chart_refs(wf_charts)
        n_rows_wf = len(rows_wf)
        stream_cols_used = [c for c in all_needed_cols if "[" in c]

        # 注册全局、按流、按小区可核验断言
        wf_claims["$.waveform.cells_count"] = _make_claim(
            path="$.waveform.cells_count",
            value=len(cell_order),
            unit="个",
            label="波形套图覆盖小区数",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )
        wf_claims["$.waveform.streams_count"] = _make_claim(
            path="$.waveform.streams_count",
            value=len(stream_cols_used) if stream_cols_used else len(all_needed_cols),
            unit="流" if stream_cols_used else "列",
            label="波形套图覆盖空间流/指标数",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )
        wf_claims["$.waveform.charts_count"] = _make_claim(
            path="$.waveform.charts_count",
            value=len(wf_charts),
            unit="张",
            label="波形套图产出联动图数",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )
        wf_claims["$.waveform.scs_khz"] = _make_claim(
            path="$.waveform.scs_khz",
            value=wf_scs,
            unit="kHz",
            label="波形套图子载波间隔 SCS",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )

        for c, st_c in per_stream_summary.items():
            if len(wf_claims) >= MAX_DOMAIN_WORKFLOW_CLAIMS - 12:
                break
            u_c = st_c["unit"]
            n_c = int(st_c["n"])
            wf_claims[f"$.waveform.stream.{c}.p50"] = _make_claim(
                path=f"$.waveform.stream.{c}.p50",
                value=st_c["p50"],
                unit=u_c,
                label=f"{c} 全窗中位数 (P50)",
                digest=digest,
                sample_size=n_c,
                coverage_status=cov_status,
            )
            if st_c.get("mean") is not None:
                lbl_m = f"{c} 全窗线性功率均值" if st_c["is_dbm"] else f"{c} 全窗均值"
                wf_claims[f"$.waveform.stream.{c}.mean"] = _make_claim(
                    path=f"$.waveform.stream.{c}.mean",
                    value=st_c["mean"],
                    unit=u_c,
                    label=lbl_m,
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )
            wf_claims[f"$.waveform.stream.{c}.min"] = _make_claim(
                path=f"$.waveform.stream.{c}.min",
                value=st_c["min"],
                unit=u_c,
                label=f"{c} 全窗最小值",
                digest=digest,
                sample_size=n_c,
                coverage_status=cov_status,
            )
            wf_claims[f"$.waveform.stream.{c}.max"] = _make_claim(
                path=f"$.waveform.stream.{c}.max",
                value=st_c["max"],
                unit=u_c,
                label=f"{c} 全窗最大值",
                digest=digest,
                sample_size=n_c,
                coverage_status=cov_status,
            )

        for ck in cell_order:
            c_map = per_cell_summary.get(ck) or {}
            for c, st_cc in c_map.items():
                if len(wf_claims) >= MAX_DOMAIN_WORKFLOW_CLAIMS - 4:
                    break
                u_c = st_cc["unit"]
                n_c = int(st_cc["n"])
                wf_claims[f"$.waveform.cell.{ck}.{c}.p50"] = _make_claim(
                    path=f"$.waveform.cell.{ck}.{c}.p50",
                    value=st_cc["p50"],
                    unit=u_c,
                    label=f"小区 {ck} {c} 中位数 (P50)",
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )
                wf_claims[f"$.waveform.cell.{ck}.{c}.min"] = _make_claim(
                    path=f"$.waveform.cell.{ck}.{c}.min",
                    value=st_cc["min"],
                    unit=u_c,
                    label=f"小区 {ck} {c} 最小值",
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )
                wf_claims[f"$.waveform.cell.{ck}.{c}.max"] = _make_claim(
                    path=f"$.waveform.cell.{ck}.{c}.max",
                    value=st_cc["max"],
                    unit=u_c,
                    label=f"小区 {ck} {c} 最大值",
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )

        wf_whitelist: dict[str, list[Any]] = {}
        if cell_order:
            wf_whitelist["cell_key"] = list(cell_order)
        if wall_samples:
            wf_whitelist["wall_time_hms"] = list(wall_samples)

        wf_hl = (
            f"waveform_suite({wf_view}): 已完成 {len(cell_order)} 个小区 × {len(all_needed_cols)} 项指标/空间流"
            f"高保真同步波形审计（SCS={wf_scs}kHz，时间轴={ts_col}，"
            f"窗={first_wall or 'N/A'}~{last_wall or 'N/A'}），"
            f"无损产出 {len(child_ids)} 张联动波形图（共 {total_plotted_pts} 点）"
        )
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:waveform_suite",
            evidence_type=EvidenceType.SCATTER_CHART,
            grain=DrillLevel.RESOURCE,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:waveform_suite",
                dataset_ids=dataset_ids,
                metrics=all_needed_cols[:6],
                evidence_type=EvidenceType.SCATTER_CHART,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=n_rows_wf,
            brief_highlights=wf_hl,
            summary_dict={
                "op": "domain_workflow",
                "workflow": "waveform_suite",
                "view": wf_view,
                "where_sql": wf_where,
                "scs_khz": wf_scs,
                "x_axis_col": ts_col,
                "x_unit": x_unit,
                "decimation": "extrema_4tuple_first_min_max_last",
                "any_downsampled": any_downsampled,
                "cells": cell_order,
                "metrics": all_needed_cols,
                "streams": stream_cols_used,
                "synchronized_time_range_ms": [global_min_x, global_max_x]
                if (global_min_x is not None and global_max_x is not None)
                else None,
                "synchronized_wall_range": [first_wall, last_wall] if (first_wall and last_wall) else None,
                "per_cell_summary": per_cell_summary,
                "per_stream_summary": per_stream_summary,
                "queried_entity_whitelist": wf_whitelist,
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            },
            claimable_metrics=wf_claims,
            limitations=wf_limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # workflow == "ta_causal"
    metric = str(params.get("metric") or params.get("metric_col") or "taValue")
    event_anchor = params.get("event_anchor")
    peer_cell = params.get("peer_cell")
    scan_all = bool(params.get("scan_all", True))
    eff_scope, _ = _apply_where_to_scope_best_effort(scope, clean_where)
    delegated = run_analyze_series(
        rt,
        op=AnalyzeSeriesOp.COUPLING,
        dataset_ids=dataset_ids,
        metrics=[metric],
        mounts=mounts,
        scope=eff_scope,
        event_anchor=event_anchor,
        scan_all=scan_all,
        peer_cell=peer_cell,
    )
    ta_charts: list[ToolArtifact] = []
    sd_del = delegated.summary_dict if isinstance(delegated.summary_dict, dict) else {}
    sb = sd_del.get("series_bundle") or sd_del.get("coupling_series_bundle")
    if isinstance(sb, dict) and sb.get("primary_series"):
        try:
            ta_charts.append(
                render_causal_coupling_chart(
                    rt,
                    series_bundle=sb,
                    dataset_ids=dataset_ids,
                    drill_level=DrillLevel.CELL,
                    mounts=mounts,
                    scope=eff_scope,
                )
            )
        except Exception:
            pass
    if not ta_charts:
        try:
            ta_charts.append(
                run_render_chart(
                    rt,
                    chart_type=ChartType.SCATTER,
                    dataset_ids=dataset_ids,
                    metric=metric,
                    drill_level=DrillLevel.RESOURCE,
                    mounts=mounts,
                    scope=eff_scope,
                )
            )
        except Exception:
            pass
    child_refs, child_ids = _pack_child_chart_refs(ta_charts)

    norm_summary = dict(delegated.summary_dict)
    norm_summary["op"] = "domain_workflow"
    norm_summary["workflow"] = "ta_causal"
    norm_summary["where_sql"] = clean_where
    norm_summary["delegated_artifact_id"] = delegated.artifact_id
    norm_summary["child_chart_refs"] = child_refs
    norm_summary["child_chart_artifact_ids"] = child_ids
    norm_summary["chart_artifact_ids"] = child_ids
    norm_claims = _select_top_claims(
        delegated.claimable_metrics,
        digest=digest,
        default_sample_size=delegated.row_count,
        priority_keywords=("causal", "did", "co_moving", "spearman", "lag", "flip"),
        max_claims=MAX_DOMAIN_WORKFLOW_CLAIMS,
    )
    return rt.register_artifact(
        tool_name="stat_tool",
        op="domain_workflow:ta_causal",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RESOURCE,
        coverage_status=delegated.coverage_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="domain_workflow:ta_causal",
            dataset_ids=dataset_ids,
            metrics=[metric],
            evidence_type=EvidenceType.METRIC_COUPLING,
            drill_level=DrillLevel.RESOURCE,
            scope=eff_scope,
        ),
        row_count=delegated.row_count,
        brief_highlights=delegated.brief_highlights,
        summary_dict=norm_summary,
        claimable_metrics=norm_claims,
        limitations=list(delegated.limitations),
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# 9. 统一调度入口 run_stat_tool
# ---------------------------------------------------------------------------


def run_stat_tool(
    rt: ToolRuntime,
    *,
    op: str,
    dataset_ids: list[str],
    params: dict[str, Any] | None = None,
    mounts: list[SessionDatasetMount] | list[dict[str, Any]] | None = None,
    scope: ScopeFilter | dict[str, Any] | None = None,
) -> ToolArtifact:
    """v7.0-Lean 参数化确定性统计工具统一调度入口（支持 6 大正交统计原语）。"""
    t0 = time.perf_counter()
    clean_op = str(op or "").strip()
    if clean_op not in ALL_STAT_TOOL_OPS:
        raise ValueError(f"未知 stat_tool 算子 {op!r}（允许值: {ALL_STAT_TOOL_OPS}）")

    eff_params = dict(params or {})
    norm_mounts = _normalize_mounts(mounts)
    norm_scope = _normalize_scope(scope)

    qfp = compute_query_fingerprint(
        {
            "tool": "stat_tool",
            "op": clean_op,
            "ds": sorted(dataset_ids),
            "params": eff_params,
            "scope": norm_scope.model_dump() if norm_scope else {},
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    digest = _compact_digest(clean_op, eff_params)

    if clean_op in CAUSAL_PROBE_OPS:
        from .causal_probes import (
            exec_anchor_anomaly_window,
            exec_decompose_window_contrast,
            exec_scan_t0_switches_and_comutations,
        )

        if clean_op == "anchor_anomaly_window":
            return exec_anchor_anomaly_window(
                rt,
                dataset_ids=dataset_ids,
                params=eff_params,
                mounts=norm_mounts,
                scope=norm_scope,
                qfp=qfp,
                digest=digest,
                t0=t0,
            )
        if clean_op == "decompose_window_contrast":
            return exec_decompose_window_contrast(
                rt,
                dataset_ids=dataset_ids,
                params=eff_params,
                mounts=norm_mounts,
                scope=norm_scope,
                qfp=qfp,
                digest=digest,
                t0=t0,
            )
        return exec_scan_t0_switches_and_comutations(
            rt,
            dataset_ids=dataset_ids,
            params=eff_params,
            mounts=norm_mounts,
            scope=norm_scope,
            qfp=qfp,
            digest=digest,
            t0=t0,
        )

    if clean_op == "compare_groups":
        return _exec_compare_groups(
            rt,
            dataset_ids=dataset_ids,
            params=eff_params,
            mounts=norm_mounts,
            scope=norm_scope,
            qfp=qfp,
            digest=digest,
            t0=t0,
        )
    if clean_op == "audit_confounders":
        return _exec_audit_confounders(
            rt,
            dataset_ids=dataset_ids,
            params=eff_params,
            mounts=norm_mounts,
            scope=norm_scope,
            qfp=qfp,
            digest=digest,
            t0=t0,
        )
    if clean_op == "decision_stump_scan":
        return _exec_decision_stump_scan(
            rt,
            dataset_ids=dataset_ids,
            params=eff_params,
            mounts=norm_mounts,
            scope=norm_scope,
            qfp=qfp,
            digest=digest,
            t0=t0,
        )
    if clean_op == "co_moving_causal_scan":
        return _exec_co_moving_causal_scan(
            rt,
            dataset_ids=dataset_ids,
            params=eff_params,
            mounts=norm_mounts,
            scope=norm_scope,
            qfp=qfp,
            digest=digest,
            t0=t0,
        )
    if clean_op == "array_channel_stats":
        return _exec_array_channel_stats(
            rt,
            dataset_ids=dataset_ids,
            params=eff_params,
            mounts=norm_mounts,
            scope=norm_scope,
            qfp=qfp,
            digest=digest,
            t0=t0,
        )
    return _exec_domain_workflow(
        rt,
        dataset_ids=dataset_ids,
        params=eff_params,
        mounts=norm_mounts,
        scope=norm_scope,
        qfp=qfp,
        digest=digest,
        t0=t0,
    )


__all__ = [
    "STAT_TOOL_OPS",
    "CAUSAL_PROBE_OPS",
    "ALL_STAT_TOOL_OPS",
    "run_stat_tool",
    "mann_whitney_u_test",
    "ks_2samp_test",
    "bootstrap_diff_ci",
    "validate_where_fragment",
    "validate_safe_where_fragment",
    "rf_linear_power_mean",
    "quantile_linear",
    "pearson_corr",
    "spearman_rank_corr",
]
