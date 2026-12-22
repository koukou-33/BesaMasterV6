"""v7.2 参数化确定性统计工具引擎（Pure Python stdlib + DuckDB，零 scipy/numpy 依赖）。

模块解耦架构（OPT-13）：
- `stat_tools.py`（本文件）：`run_stat_tool` 统一调度入口、纯 Python 统计原语、DuckDB/字典基础辅助、
  `decision_stump_scan`、`co_moving_causal_scan`、OPT-07 线索辅助与 100% 向后兼容重导出；
- `stat_confounders.py`：`compare_groups`、`_audit_single_confounder`、`_exec_audit_confounders`、`_exec_array_channel_stats`；
- `stat_workflows.py`：`_exec_domain_workflow`（六大标准成套报告工作流）与工作流图表辅助函数。

导出契约：
- `STAT_TOOL_OPS`: 6 大确定性统计原语名称元组；
- `run_stat_tool(rt, *, op, dataset_ids, params=None, mounts=None, scope=None) -> ToolArtifact`；
- 纯 Python 统计原语（单测直调，误差 < 1e-4 vs scipy 参考公式，固定随机种子 seed=42）：
  - `mann_whitney_u_test(a, b)`（含精确同秩 ties 修正与连续性校正 + Cliff's delta）
  - `ks_2samp_test(a, b)`（精确经验 CDF 最大距离 D + Kolmogorov 渐近级数 P 值）
  - `bootstrap_diff_ci(a, b, *, is_dbm=False, n_boot=1000, alpha=0.05, seed=42)`（支持 dBm 线性域功率均值）
  - `validate_where_fragment(where_sql, view="v_l1_srs_valid")`（SYS-02 强制 AST 护栏）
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

from ..data.duckdb_session import open_session_duckdb
from ..data.header_norm import sql_ident
from ..data.metrics import (
    LINEAR_POWER_MAX_DBM,
    LINEAR_POWER_MIN_DBM,
    is_linear_power_field,
)
from ..knowledge.catalog import fmt_col_zh, sql_col_ref
from ..knowledge.causal_graph import find_causal_graph_for_metric
from ..safe_sql import (
    ALLOWED_VIEWS,
    UnsafeSqlError,
    _lex_strip_sql,
    analyze_and_validate_readonly_sql,
    validate_readonly_sql,
)
from ..schemas import (
    ArtifactRef,
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
    safe_json_dumps,
    sanitize_json_value,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint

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



# ---------------------------------------------------------------------------
# 2b. OPT-07 宏算子初筛雷达 → 自由 SQL 深度解剖线索结构化契约
# ---------------------------------------------------------------------------


def build_drilldown_candidate(
    *,
    kind: str,
    view: str,
    dimension: str,
    metric: str,
    suggested_where: str,
    reason: str,
    crnti: int | None = None,
    resource_id: int | None = None,
    column: str | None = None,
    status: str | None = None,
    suggested_sql_hint: str | None = None,
) -> dict[str, Any]:
    """构造单条结构化待自由 SQL 追查线索（OPT-07，不替模型下死结论，仅提供精确切片线索）。"""
    item: dict[str, Any] = {
        "kind": str(kind),
        "view": str(view),
        "dimension": str(dimension),
        "metric": str(metric),
        "suggested_where": str(suggested_where).strip(),
        "reason": str(reason).strip(),
    }
    if crnti is not None:
        item["crnti"] = int(crnti)
    if resource_id is not None:
        item["resource_id"] = int(resource_id)
    if column:
        item["column"] = str(column)
    if status:
        item["status"] = str(status)
    if suggested_sql_hint:
        item["suggested_sql_hint"] = str(suggested_sql_hint).strip()
    return item


def format_drilldown_highlights(
    candidates: Sequence[dict[str, Any]],
    *,
    max_items: int = 3,
) -> str:
    """将 Top 1~3 条 drilldown_candidates 压缩为单行 brief_highlights 追击提示（空列表返回空串）。"""
    if not candidates:
        return ""
    parts: list[str] = []
    for idx, c in enumerate(candidates[:max_items], start=1):
        dim = c.get("column") or (f"crnti={c['crnti']}" if c.get("crnti") is not None else c.get("dimension") or "slice")
        sw = str(c.get("suggested_where") or "").strip()
        rsn = str(c.get("reason") or "").strip()
        where_tag = f" [WHERE {sw}]" if sw else ""
        parts.append(f"[{idx}] {dim}{where_tag}: {rsn}")
    return "待自由SQL追查线索(drilldown_candidates)：" + "；".join(parts)


def build_drilldown_next_mining_leads(
    candidates: Sequence[dict[str, Any]],
    *,
    max_items: int = 3,
) -> list[dict[str, str]]:
    """将 Top 1~3 条 drilldown_candidates 转为标准 next_mining_leads ({label, question}) 结构。"""
    leads: list[dict[str, str]] = []
    for c in candidates[:max_items]:
        dim = str(c.get("column") or (f"CRNTI={c['crnti']}" if c.get("crnti") is not None else c.get("dimension") or "子切片"))
        sw = str(c.get("suggested_where") or "").strip()
        view = str(c.get("view") or "v_l1_srs_valid")
        metric = str(c.get("metric") or "")
        rsn = str(c.get("reason") or "").strip()
        label = f"下钻 {dim}" + (f" ({metric})" if metric and metric != dim else "")
        question = f"在 {view} 中按 {sw or dim} 切片执行 SQL 深度核查（{rsn}）"
        leads.append({"label": label[:48], "question": question[:220]})
    return leads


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
            fref = sql_col_ref(fname)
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
                            ev = _eval_mask(m_eq, f"{fref} = {_format_num_threshold(v_u)}", [fname])
                            if ev:
                                feat_candidates.append(ev)
                        if u_i > 0:
                            # `< v_u` 与 `>= v_u` 精确边界（可直接命中如 freqUserRbNum < 32！）
                            ev_lt = _eval_mask(prefix_mask, f"{fref} < {_format_num_threshold(v_u)}", [fname])
                            if ev_lt:
                                feat_candidates.append(ev_lt)
                            m_ge = all_valid_mask ^ prefix_mask
                            ev_ge = _eval_mask(m_ge, f"{fref} >= {_format_num_threshold(v_u)}", [fname])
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
                        ev_le = _eval_mask(prefix_mask, f"{fref} <= {_format_num_threshold(cp)}", [fname])
                        if ev_le:
                            feat_candidates.append(ev_le)
                        m_gt = all_valid_mask ^ prefix_mask
                        ev_gt = _eval_mask(m_gt, f"{fref} > {_format_num_threshold(cp)}", [fname])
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
                    ev = _eval_mask(cm, f"{fref} = '{cv_esc}'", [fname])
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

    drilldown_candidates: list[dict[str, Any]] = []
    for rule in top_rules[:3]:
        if float(rule.get("lift") or 0.0) >= 1.25 and int(rule.get("support_n") or 0) >= 5:
            r_expr = str(rule.get("joint_rule_expr") or rule["rule_expr"])
            feat_main = str((rule.get("features") or ["feature"])[0])
            drilldown_candidates.append(
                build_drilldown_candidate(
                    kind="stump_rule_slice",
                    view=view,
                    dimension=feat_main,
                    column=feat_main,
                    metric=clean_target_cond,
                    suggested_where=r_expr,
                    reason=(
                        f"规则切片 [{r_expr}] 命中率={rule['hit_rate']:.3f} "
                        f"(Lift={rule['lift']:.2f}x, n={rule['support_n']}, IG={rule['info_gain']:.4f})，"
                        "建议用 run_sql 在该子集按 crnti/resourceId/伴随列深度核查"
                    ),
                    suggested_sql_hint=f"SELECT crnti, COUNT(*) FROM {view} WHERE {r_expr} GROUP BY 1",
                )
            )
    summary_dict["drilldown_candidates"] = drilldown_candidates
    if drilldown_candidates:
        summary_dict["next_mining_leads"] = build_drilldown_next_mining_leads(drilldown_candidates, max_items=3)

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
    dd_hl_stump = format_drilldown_highlights(drilldown_candidates, max_items=3)
    if dd_hl_stump:
        highlights = f"{highlights}；{dd_hl_stump}"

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

    drilldown_candidates: list[dict[str, Any]] = []
    for item in top_results[:3]:
        sp_abs = float(item.get("abs_spearman") or 0.0)
        pe_abs = abs(float(item["pearson_r"])) if item.get("pearson_r") is not None else 0.0
        if max(sp_abs, pe_abs) >= 0.35:
            cname = str(item["column"])
            is_unmapped_c = not rt.catalog.is_mapped_field(cname, st_name)
            c_disp = fmt_col_zh(cname, item.get("zh_name"), is_unmapped=is_unmapped_c)
            c_ref = sql_col_ref(cname)
            t_ref = sql_col_ref(real_target)
            drilldown_candidates.append(
                build_drilldown_candidate(
                    kind="co_moving_lead",
                    view=view,
                    dimension=cname,
                    column=cname,
                    metric=real_target,
                    suggested_where=f"{c_ref} IS NOT NULL",
                    reason=(
                        f"{c_disp} 与 {real_target} 显著共变 "
                        f"(ρ={item['spearman_r']}, r={item['pearson_r']}, n={item['n_pairs']})，"
                        f"建议用 run_sql 按 {cname} 分桶或按 crnti/resourceId 分层核查混杂与因果方向"
                    ),
                    suggested_sql_hint=f"SELECT crnti, AVG({c_ref}), AVG({t_ref}) FROM {view} WHERE {c_ref} IS NOT NULL GROUP BY 1",
                )
            )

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
        "drilldown_candidates": drilldown_candidates,
    }
    if drilldown_candidates:
        summary_dict["next_mining_leads"] = build_drilldown_next_mining_leads(drilldown_candidates, max_items=3)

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
    dd_hl_cm = format_drilldown_highlights(drilldown_candidates, max_items=3)
    if dd_hl_cm:
        highlights = f"{highlights}；{dd_hl_cm}"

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
    if "treat_crntis_as_single_ue" in eff_params and eff_params["treat_crntis_as_single_ue"] is not None:
        eff_params["treat_crntis_as_single_ue"] = bool(eff_params["treat_crntis_as_single_ue"])
    elif (
        clean_op == "decompose_window_contrast"
        and isinstance(eff_params.get("anchor"), dict)
        and eff_params["anchor"].get("treat_crntis_as_single_ue")
    ):
        eff_params["treat_crntis_as_single_ue"] = True
    norm_mounts = _normalize_mounts(mounts)
    norm_scope = _normalize_scope(scope)

    qfp_payload: dict[str, Any] = {
        "tool": "stat_tool",
        "op": clean_op,
        "ds": sorted(dataset_ids),
        "params": eff_params,
        "scope": norm_scope.model_dump() if norm_scope else {},
    }
    if eff_params.get("treat_crntis_as_single_ue"):
        qfp_payload["treat_crntis_as_single_ue"] = True
    qfp = compute_query_fingerprint(qfp_payload)
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    digest = _compact_digest(clean_op, eff_params)

    if clean_op in CAUSAL_PROBE_OPS:
        if clean_op == "anchor_anomaly_window":
            from .anchor_detector import exec_anchor_anomaly_window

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
            from .window_decomposer import exec_decompose_window_contrast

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
        from .t0_comutation_scanner import exec_scan_t0_switches_and_comutations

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
        from .stat_confounders import _exec_compare_groups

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
        from .stat_confounders import _exec_audit_confounders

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
        from .stat_confounders import _exec_array_channel_stats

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
    from .stat_workflows import _exec_domain_workflow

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




# ---------------------------------------------------------------------------
# 10. OPT-13 零循环依赖向后兼容重导出（PEP 562 __getattr__）
# ---------------------------------------------------------------------------

_LAZY_REEXPORTS: dict[str, tuple[str, str]] = {
    "compare_groups": (".stat_confounders", "compare_groups"),
    "_exec_compare_groups": (".stat_confounders", "_exec_compare_groups"),
    "_audit_single_confounder": (".stat_confounders", "_audit_single_confounder"),
    "_exec_audit_confounders": (".stat_confounders", "_exec_audit_confounders"),
    "_is_array_sentinel": (".stat_confounders", "_is_array_sentinel"),
    "_summarize_channel_buckets": (".stat_confounders", "_summarize_channel_buckets"),
    "_exec_array_channel_stats": (".stat_confounders", "_exec_array_channel_stats"),
    "_register_workflow_chart_spec": (".stat_workflows", "_register_workflow_chart_spec"),
    "_check_spf_core_columns": (".stat_workflows", "_check_spf_core_columns"),
    "_apply_where_to_scope_best_effort": (".stat_workflows", "_apply_where_to_scope_best_effort"),
    "_detect_unpushed_where_predicates": (".stat_workflows", "_detect_unpushed_where_predicates"),
    "_build_spf_charts_from_activation": (".stat_workflows", "_build_spf_charts_from_activation"),
    "_extract_spf_residual_metrics": (".stat_workflows", "_extract_spf_residual_metrics"),
    "_exec_domain_workflow": (".stat_workflows", "_exec_domain_workflow"),
}


def __getattr__(name: str) -> Any:
    if name in _LAZY_REEXPORTS:
        import importlib

        rel_mod, attr = _LAZY_REEXPORTS[name]
        mod = importlib.import_module(rel_mod, __name__.rsplit(".", 1)[0])
        val = getattr(mod, attr)
        globals()[name] = val
        return val
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals().keys()) | set(_LAZY_REEXPORTS.keys()))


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
    "compare_groups",  # noqa: F822
    "build_drilldown_candidate",
    "format_drilldown_highlights",
    "build_drilldown_next_mining_leads",
]
