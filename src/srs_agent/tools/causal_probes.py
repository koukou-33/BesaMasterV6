"""v7.1 Wave 3 锁定 ContrastAnchor 的百毫秒级表内微观深挖探针（Pure Python + DuckDB，零 scipy/numpy）。

导出三大协同深挖算子（挂载于 run_stat_tool 扩展 op）：
1. `exec_anchor_anomaly_window` (`op="anchor_anomaly_window"`):
   - 在连续时间轴 `ts_epoch_ms` 上执行 O(N) 前缀和稳健变点定锚，输出原生 `wall_time_hms ('HH:MM:SS')` + `SFN, Slot` 的 `ContrastAnchor` 与带 `[W_ref | t0 | W_anom]` 标记的高保真时序图；
2. `exec_decompose_window_contrast` (`op="decompose_window_contrast"`):
   - 在严格对齐的 `[W_ref vs W_anom]` 内一次性完成 L2 537（吞吐 5 因子 + `schRank` 分层 `dlMcs & bler_pct` 交叉矩阵 + `weightTypeDlsch`）与 L1 SRS（`[0..K-1]` 全流 `bfgain/postSinr/cheReliaRho` + 分 `resourceId` 功率/底噪/SINR/DTX + `symIdx × ktcIdx` 底噪）无稀释拆解；
3. `exec_scan_t0_switches_and_comutations` (`op="scan_t0_switches_and_comutations"`):
   - Pass A：控制面主动配置开关 (`STATIC_CONFIG_SWITCH`) 与运行态被动标志 (`RUNTIME_PASSIVE_FLAG`) 严格分层审计；
   - Pass B：0ms Parquet RowGroup Metadata 预裁剪（剔除全空/零方差常数列 + 4 层非物理列过滤），严防 4,186 列宽表全扫 OOM，提取 Top-20 真实伴随跳变（绑定 `signal_chain_ontology.yaml` 四类极性与工程死区 + `v1.yaml` 中文语义卡）+ 同小区多用户共现率 + `INV-PHY-1..4` 物理一致性证伪审计。
"""

from __future__ import annotations

import collections
import datetime as dt
import math
import re
import time
from pathlib import Path
from typing import Any, Literal, Sequence

import duckdb

from ..data.duckdb_session import _parquet_list_sql
from ..data.header_norm import sql_ident
from ..data.metrics import LINEAR_POWER_MAX_DBM, LINEAR_POWER_MIN_DBM
from ..data.waveform import _is_monotonic_clock_or_counter, _is_non_physical_column
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    ChartMarkLine,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ClaimableMetric,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
    sanitize_json_value,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint
from .stat_tools import (
    _check_audit_row_count,
    _describe_view_cols,
    _detect_is_dbm,
    _filter_samples,
    _get_field_unit_safe,
    _get_sentinels_set,
    _is_numeric_duckdb_type,
    _make_claim,
    _open_session_duckdb_compat,
    _pack_child_chart_refs,
    _resolve_col_name,
    _round_opt,
    _view_exists,
    mann_whitney_u_test,
    quantile_linear,
    rf_linear_power_mean,
    validate_where_fragment,
)

_MAX_CLIF_SAMPLES: int = 360
_DEFAULT_TOP_K: int = 20
_DEFAULT_MAX_SCAN_COLS: int = 160
_MAX_PROBE_CLAIMS: int = 160
_PSEUDO_NON_MEASUREMENT_UNITS_LOWER: frozenset[str] = frozenset(
    {"raw", "id", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "none", "null"}
)


def _clean_display_unit(unit: str | None) -> str:
    """剔除非物理量纲伪单位（如 raw/id/flag/enum），避免污染图表坐标轴、摘要与账本。"""
    u = str(unit or "").strip()
    if not u or u.lower() in _PSEUDO_NON_MEASUREMENT_UNITS_LOWER:
        return ""
    return u


_UTC_EPOCH_MS_MIN: float = 946_684_800_000.0    # 2000-01-01T00:00:00Z
_UTC_EPOCH_MS_MAX: float = 4_102_444_800_000.0  # 2100-01-01T00:00:00Z
_INVALID_T0_WALL_TOKENS_LOWER: frozenset[str] = frozenset({"t0", "n/a", "none", "null"})


def _clean_wall_hms_candidate(val: Any) -> str | None:
    """清洗变点墙钟标签，剔除空串、占位词（t0/n/a/none/null）与样本序号占位（#...）。"""
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() in _INVALID_T0_WALL_TOKENS_LOWER or s.startswith("#"):
        return None
    return s


def _utc_hms_from_epoch_ms(ts_ms: Any) -> str | None:
    """仅当 ts_ms 为有限非 bool 且严格位于 2000-01-01..2100-01-01 UTC 毫秒域时转换为 HH:MM:SS。"""
    if ts_ms is None or isinstance(ts_ms, bool):
        return None
    try:
        fv = float(ts_ms)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(fv) or not (_UTC_EPOCH_MS_MIN <= fv <= _UTC_EPOCH_MS_MAX):
        return None
    try:
        return dt.datetime.fromtimestamp(fv / 1000.0, tz=dt.timezone.utc).strftime("%H:%M:%S")
    except (OSError, OverflowError, ValueError):
        return None


def _backfill_anchor_wall_hms(anchor: ContrastAnchor) -> ContrastAnchor:
    """规范化并安全补齐 ContrastAnchor.changepoint_wall_hms（保留 NO_SIGNIFICANT_MUTATION 的 None）。"""
    cleaned = _clean_wall_hms_candidate(anchor.changepoint_wall_hms)
    if cleaned is not None:
        if cleaned != anchor.changepoint_wall_hms:
            return anchor.model_copy(update={"changepoint_wall_hms": cleaned})
        return anchor

    ts_hms = _utc_hms_from_epoch_ms(anchor.changepoint_ts_ms)
    if ts_hms is None and anchor.ref_ts_ms != anchor.anom_ts_ms and anchor.anom_ts_ms:
        ts_hms = _utc_hms_from_epoch_ms(anchor.anom_ts_ms[0])
    if ts_hms is not None:
        return anchor.model_copy(update={"changepoint_wall_hms": ts_hms})
    if anchor.changepoint_wall_hms is not None:
        return anchor.model_copy(update={"changepoint_wall_hms": None})
    return anchor


def _resolve_anchor_wall_hms(
    anchor: ContrastAnchor,
    *,
    fallback_t0_x: float | None = None,
    x_unit: str = "epoch_ms",
) -> str | None:
    """解析用于标题/markLine/摘要的有效变点墙钟 HH:MM:SS；不可得时返回 None（绝不返回 't0'）。"""
    cleaned = _clean_wall_hms_candidate(anchor.changepoint_wall_hms)
    if cleaned is not None:
        return cleaned
    from_cp = _utc_hms_from_epoch_ms(anchor.changepoint_ts_ms)
    if from_cp is not None:
        return from_cp
    if x_unit == "epoch_ms":
        from_fb = _utc_hms_from_epoch_ms(fallback_t0_x)
        if from_fb is not None:
            return from_fb
    return None


def _format_t0_desc(t0_wall: str | None, t0_rad: str | None) -> str:
    """去重拼接变点墙钟与空口 SFN/Slot（避免 09:20:16 / 09:20:16 (SFN 600, Slot 0) 重复）。"""
    w = _clean_wall_hms_candidate(t0_wall) or ""
    r = str(t0_rad or "").strip()
    if r.lower() in _INVALID_T0_WALL_TOKENS_LOWER:
        r = ""
    if r:
        if w and r.startswith(w):
            return r
        if w and w not in r:
            return f"{w} ({r})"
        return r
    return w or "N/A"


def _format_t0_markline_label(t0_label: str | None, sfn_slot: str | None) -> str:
    """生成简洁无重复的变点 t0 markLine 标签。"""
    desc = _format_t0_desc(t0_label, sfn_slot)
    if not desc or desc.strip().lower() in ("", "n/a", "t0", "none", "null"):
        return "t0"
    return f"t0 {desc}"


def _is_degenerate_anchor(anchor: ContrastAnchor) -> bool:
    """判定锚点是否退化（无单变点坐标或基线窗与异常窗完全重合）。"""
    return anchor.changepoint_ts_ms is None or tuple(anchor.ref_ts_ms) == tuple(anchor.anom_ts_ms)


def _is_no_changepoint_anchor(anchor: ContrastAnchor) -> bool:
    """判定锚点是否明确属于全窗无单变点体制（changepoint_ts_ms=None 且 ref_ts_ms==anom_ts_ms）。"""
    return anchor.changepoint_ts_ms is None and tuple(anchor.ref_ts_ms) == tuple(anchor.anom_ts_ms)


def _resolve_scs_khz_for_probe(
    rt: ToolRuntime | None,
    con: duckdb.DuckDBPyConnection | None = None,
    *,
    dataset_ids: Sequence[str] | None = None,
    view: str | None = None,
    col_types: dict[str, str] | None = None,
    explicit_scs: int | None = None,
) -> int:
    """从显式参数、DuckDB 视图 scs_khz 列或 DatasetAsset 元数据解析子载波间隔（默认 30 kHz）。"""
    if explicit_scs is not None and not isinstance(explicit_scs, bool):
        try:
            sv = float(explicit_scs)
            if math.isfinite(sv) and sv > 0:
                return max(15, int(round(sv)))
        except (TypeError, ValueError):
            pass

    if con is not None:
        views_to_check: list[tuple[str, dict[str, str] | None]] = []
        if view:
            views_to_check.append((view, col_types))
        for fallback_v in ("v_l1_srs_valid", "v_l2_537_valid"):
            if fallback_v != view and _view_exists(con, fallback_v):
                views_to_check.append((fallback_v, None))
        for v_name, v_cols in views_to_check:
            try:
                cols_map = v_cols if v_cols is not None else _describe_view_cols(con, v_name)
                scs_col = _resolve_col_name("scs_khz", cols_map)
                if scs_col:
                    row = con.execute(
                        f"SELECT TRY_CAST({sql_ident(scs_col)} AS INTEGER) FROM {v_name} "
                        f"WHERE {sql_ident(scs_col)} IS NOT NULL LIMIT 1"
                    ).fetchone()
                    if row and row[0] is not None and not isinstance(row[0], bool):
                        sv = float(row[0])
                        if math.isfinite(sv) and sv > 0:
                            return max(15, int(round(sv)))
            except Exception:
                continue

    if rt is not None and dataset_ids and getattr(rt, "db", None) is not None and hasattr(rt.db, "get_dataset"):
        for ds_id in dataset_ids:
            try:
                ds_obj = rt.db.get_dataset(ds_id)
                ds_scs = getattr(ds_obj, "scs_khz", None) if ds_obj is not None else None
                if ds_scs is not None and not isinstance(ds_scs, bool):
                    sv = float(ds_scs)
                    if math.isfinite(sv) and sv > 0:
                        return max(15, int(round(sv)))
            except Exception:
                continue
    return 30



def _subsample_evenly(vals: list[float], max_n: int = _MAX_CLIF_SAMPLES) -> list[float]:
    n = len(vals)
    if n <= max_n:
        return vals
    step = (n - 1) / float(max_n - 1)
    return [vals[int(round(i * step))] for i in range(max_n)]


def _fast_cliffs_delta(ref_vals: list[float], anom_vals: list[float]) -> float:
    """计算 anom 相对 ref 的 Cliff's delta（anom > ref 为正，anom < ref 为负）。"""
    if not ref_vals or not anom_vals:
        return 0.0
    a = _subsample_evenly(anom_vals, _MAX_CLIF_SAMPLES)
    b = _subsample_evenly(ref_vals, _MAX_CLIF_SAMPLES)
    res = mann_whitney_u_test(a, b)
    return float(res.get("cliffs_delta") or 0.0)


def _robust_z_shift(ref_vals: list[float], anom_vals: list[float]) -> float:
    """稳健 Z 偏移量：|P50_anom - P50_ref| / max(IQR_ref/1.349, MAD_ref*1.4826, std_ref, 1e-4)。"""
    if not ref_vals or not anom_vals:
        return 0.0
    s_ref = sorted(ref_vals)
    s_anom = sorted(anom_vals)
    p50_ref = quantile_linear(s_ref, 0.5)
    p50_anom = quantile_linear(s_anom, 0.5)
    iqr_ref = quantile_linear(s_ref, 0.75) - quantile_linear(s_ref, 0.25)
    mad_ref = quantile_linear(sorted(abs(x - p50_ref) for x in s_ref), 0.5)
    mean_ref = sum(s_ref) / len(s_ref)
    std_ref = math.sqrt(sum((x - mean_ref) ** 2 for x in s_ref) / max(1, len(s_ref) - 1)) if len(s_ref) > 1 else 0.0
    scale = max(iqr_ref / 1.349, mad_ref * 1.4826, std_ref * 0.5, 1e-4)
    return abs(p50_anom - p50_ref) / scale


def _summarize_group(vals: list[float], *, is_dbm: bool = False) -> tuple[float, float]:
    """返回 (center_val, p50_val)：dBm 功率字段主值取线性域均值，其余取 P50。"""
    s = sorted(vals)
    p50 = quantile_linear(s, 0.5)
    if is_dbm:
        lin = rf_linear_power_mean(vals)
        return (lin if lin is not None else p50), p50
    return p50, p50


def _detect_optimal_changepoint_idx(
    ys: list[float],
    *,
    min_seg: int = 5,
    preferred_sign: int = 0,
) -> tuple[int, float]:
    """O(N) 前缀和最优单变点定位（等价单变点 PELT/CUSUM SSE 最小化）。

    preferred_sign:
      -1: 优先寻找下跌变点（post < pre）；
      +1: 优先寻找抬升变点（post > pre）；
       0: 寻找任意方向最大显著阶跃。
    """
    n = len(ys)
    eff_min = max(2, min(min_seg, n // 4))
    if n < 2 * eff_min:
        return max(1, n // 2), 0.0

    pref = [0.0] * (n + 1)
    for i, y in enumerate(ys):
        pref[i + 1] = pref[i] + y
    total = pref[n]

    best_idx = n // 2
    best_score = -1.0
    best_any_idx = n // 2
    best_any_score = -1.0

    for k in range(eff_min, n - eff_min + 1):
        n1 = float(k)
        n2 = float(n - k)
        m1 = pref[k] / n1
        m2 = (total - pref[k]) / n2
        diff = m2 - m1
        # SSE reduction = (n1 * n2 / n) * (m2 - m1)^2 -> sqrt 保持量纲直观
        score = abs(diff) * math.sqrt((n1 * n2) / float(n))
        if score > best_any_score:
            best_any_score = score
            best_any_idx = k
        if preferred_sign == 0 or (preferred_sign < 0 and diff < 0) or (preferred_sign > 0 and diff > 0):
            if score > best_score:
                best_score = score
                best_idx = k

    if best_score > 0:
        return best_idx, best_score
    return best_any_idx, max(0.0, best_any_score)


def _parse_anchor_input(raw_anchor: Any) -> ContrastAnchor | None:
    if isinstance(raw_anchor, ContrastAnchor):
        return _backfill_anchor_wall_hms(raw_anchor)
    if isinstance(raw_anchor, dict) and raw_anchor.get("ref_ts_ms") and raw_anchor.get("anom_ts_ms"):
        try:
            return _backfill_anchor_wall_hms(ContrastAnchor.model_validate(raw_anchor))
        except Exception:
            return None
    return None


def _pick_default_view_and_metric(
    con: duckdb.DuckDBPyConnection,
    meta: dict[str, Any],
    req_view: str | None,
    req_metric: str | None,
) -> tuple[str, str, dict[str, str]]:
    """自动选择最优视图与目标观测列（同时兼容纯 L2 537、纯 L1 SRS 与混合挂载）。"""
    avail_views = [v for v in (meta.get("available_views") or []) if _view_exists(con, v)]
    l2_candidates = ("se_byte_per_rb", "tb_total_bytes", "dlMcs", "tb0SchMcs", "bler_pct", "bler", "allocRbNum", "rbNum")
    l1_candidates = ("instBfSinrGain[0]", "instBfSinrGain[2]", "postSinrPerUe[0]", "usrRsrp", "preSinr", "srsUeNiDb", "taValue", "cheReliaRho[0]")
    req_metric_clean = re.sub(r"\[\*\]$", "", req_metric).strip() if req_metric else None

    if req_view and _view_exists(con, req_view):
        cols = _describe_view_cols(con, req_view)
        if req_metric_clean:
            rm = _resolve_col_name(req_metric_clean, cols)
            if rm:
                return req_view, rm, cols
            # 允许传数组族基名（如 instBfSinrGain / instBfSinrGain[*] -> instBfSinrGain[0]）
            arr_hits = sorted(
                (c for c in cols if c.lower().startswith(req_metric_clean.lower() + "[")),
                key=lambda x: int(m.group(1)) if (m := re.search(r"\[(\d+)\]", x)) else 999,
            )
            if arr_hits:
                return req_view, arr_hits[0], cols
        cand_list = l2_candidates if "l2" in req_view else l1_candidates
        for c in cand_list:
            rm = _resolve_col_name(c, cols)
            if rm:
                return req_view, rm, cols

    # 若未指定视图但指定了指标，优先在包含该指标的视图中匹配
    if req_metric_clean:
        search_order = [v for v in ("v_l2_537_valid", "v_l1_srs_valid", "v_l1_ue_sounding_round") if v in avail_views]
        for v in search_order:
            cols = _describe_view_cols(con, v)
            rm = _resolve_col_name(req_metric_clean, cols)
            if rm:
                return v, rm, cols
            arr_hits = sorted(
                (c for c in cols if c.lower().startswith(req_metric_clean.lower() + "[")),
                key=lambda x: int(m.group(1)) if (m := re.search(r"\[(\d+)\]", x)) else 999,
            )
            if arr_hits:
                return v, arr_hits[0], cols

    # 兜底：有 L2 且无指定指标时优先 L2 吞吐/谱效，否则 L1
    for v, cands in (("v_l2_537_valid", l2_candidates), ("v_l1_srs_valid", l1_candidates)):
        if v in avail_views:
            cols = _describe_view_cols(con, v)
            for c in cands:
                rm = _resolve_col_name(c, cols)
                if rm:
                    return v, rm, cols

    raise ValueError(f"当前会话无可用视图或目标指标列（metric={req_metric!r}, view={req_view!r}, available={avail_views}）")


def _build_anchor_ts_filter_sql(
    col_types: dict[str, str],
    ts_range: tuple[float, float],
) -> str:
    lo, hi = float(min(ts_range[0], ts_range[1])), float(max(ts_range[0], ts_range[1]))
    if "ts_epoch_ms" in col_types:
        return f"ts_epoch_ms >= {lo:.6f} AND ts_epoch_ms <= {hi:.6f}"
    if "radio_slot" in col_types:
        return f"radio_slot >= {lo:.6f} AND radio_slot <= {hi:.6f}"
    return "TRUE"


def _resolve_anchor_window_filters(
    con: duckdb.DuckDBPyConnection,
    view: str,
    col_types: dict[str, str],
    anchor: ContrastAnchor,
    extra_where: str = "TRUE",
) -> tuple[str, str]:
    """解析对齐的 (w_ref, w_anom) SQL 过滤条件：
    1. 优先使用同源精确连续毫秒轴 `ts_epoch_ms`；
    2. 当跨层（如 L2 537 定锚 → L1 SRS 拆解）因独立 SFN 折返域导致 `ts_epoch_ms` 无交集时，
       自动回退至原生整秒墙钟 `wall_time_hms` + 空口 `frmNum (SFN)` 精确对齐，确保跨层零丢样本。
    """
    w_ref = _build_anchor_ts_filter_sql(col_types, anchor.ref_ts_ms)
    w_anom = _build_anchor_ts_filter_sql(col_types, anchor.anom_ts_ms)
    try:
        cnts = con.execute(
            f"SELECT COUNT(*) FILTER (WHERE {w_ref}), COUNT(*) FILTER (WHERE {w_anom}) "
            f"FROM {view} WHERE ({extra_where})"
        ).fetchone()
        if cnts and int(cnts[0] or 0) > 0 and int(cnts[1] or 0) > 0:
            return w_ref, w_anom
    except Exception:
        pass

    # 跨层时钟域偏移兜底：用原生 wall_time_hms (+ 可选 SFN 精确秒内分界) 对齐
    if "wall_time_hms" in col_types and anchor.changepoint_wall_hms:
        t0_hms = str(anchor.changepoint_wall_hms).strip()
        ref_start = str((anchor.ref_wall_range or (None, None))[0] or "").strip()
        anom_end = str((anchor.anom_wall_range or (None, None))[1] or "").strip()
        m_sfn = re.search(r"SFN\s+(\d+)", str(anchor.changepoint_sfn_slot or ""), re.IGNORECASE)
        if m_sfn and "frmNum" in col_types:
            t0_sfn = int(m_sfn.group(1))
            ref_lo = f"wall_time_hms >= '{ref_start}' AND " if ref_start else ""
            anom_hi = f" AND wall_time_hms <= '{anom_end}'" if anom_end else ""
            cand_ref = f"({ref_lo}(wall_time_hms < '{t0_hms}' OR (wall_time_hms = '{t0_hms}' AND TRY_CAST(frmNum AS INTEGER) < {t0_sfn})))"
            cand_anom = f"((wall_time_hms > '{t0_hms}' OR (wall_time_hms = '{t0_hms}' AND TRY_CAST(frmNum AS INTEGER) >= {t0_sfn})){anom_hi})"
        else:
            ref_lo = f"wall_time_hms >= '{ref_start}' AND " if ref_start else ""
            anom_hi = f" AND wall_time_hms <= '{anom_end}'" if anom_end else ""
            cand_ref = f"({ref_lo}wall_time_hms < '{t0_hms}')"
            cand_anom = f"(wall_time_hms >= '{t0_hms}'{anom_hi})"
        try:
            cnts2 = con.execute(
                f"SELECT COUNT(*) FILTER (WHERE {cand_ref}), COUNT(*) FILTER (WHERE {cand_anom}) "
                f"FROM {view} WHERE ({extra_where})"
            ).fetchone()
            if cnts2 and int(cnts2[0] or 0) > 0 and int(cnts2[1] or 0) > 0:
                return cand_ref, cand_anom
        except Exception:
            pass

    return w_ref, w_anom


def _extrema_preserving_indices(ys: Sequence[float], max_pts: int) -> list[int]:
    """4-tuple (first, min, max, last) per-bucket extrema-preserving index decimation (docs/11:232-235)."""
    n = len(ys)
    if n <= max_pts or max_pts <= 0:
        return list(range(n))
    if max_pts < 4:
        step = (n - 1) / float(max(1, max_pts - 1))
        return [int(round(i * step)) for i in range(max_pts)]
    num_buckets = max(1, max_pts // 4)
    idxs: list[int] = []
    for b in range(num_buckets):
        start = int(b * n / num_buckets)
        end = int((b + 1) * n / num_buckets)
        if b == num_buckets - 1:
            end = n
        if start >= end:
            continue
        b_len = end - start
        if b_len <= 4:
            idxs.extend(range(start, end))
            continue
        min_i = start
        max_i = start
        min_v: float | None = None
        max_v: float | None = None
        for idx_i in range(start, end):
            yv = ys[idx_i]
            if yv is None or isinstance(yv, bool):
                continue
            try:
                fy = float(yv)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(fy):
                continue
            if min_v is None or fy < min_v:
                min_v = fy
                min_i = idx_i
            if max_v is None or fy > max_v:
                max_v = fy
                max_i = idx_i
        idxs.extend(sorted({start, min_i, max_i, end - 1}))
    return idxs


def _extrema_preserving_xy_points(pts: list[list[float]], max_pts: int) -> list[list[float]]:
    """4-tuple (first, min, max, last) per-bucket extrema-preserving decimation on [x, y] pairs."""
    if len(pts) <= max_pts or max_pts <= 0:
        return pts
    ys = [p[1] for p in pts]
    idxs = _extrema_preserving_indices(ys, max_pts)
    return [pts[i] for i in idxs]


def _emit_anchor_chart(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    metric_name: str,
    unit: str,
    xs_wall: list[str],
    ys: list[float],
    anchor: ContrastAnchor,
    digest: str,
    xs_ts_ms: list[float] | None = None,
    no_mutation: bool = False,
    delta_val: float | None = None,
    diff_unit: str = "",
    scs_khz: int | None = None,
) -> ToolArtifact | None:
    """产出带有 [W_ref | t0 | W_anom] 变点竖线的原生 ECharts 时序图（无显著突变时输出无伪造变点线的稳定性扫描图）。"""
    if (not xs_wall and not xs_ts_ms) or not ys:
        return None
    n = len(ys)
    max_pts = 1500
    idxs = _extrema_preserving_indices(ys, max_pts) if n > max_pts else list(range(n))

    zh = rt.catalog.get_semantic_card(metric_name).get("zh_name") or metric_name

    # ECharts scatter xAxis uses numeric type="value"; passing string wall-clock X causes all points to be dropped.
    use_numeric_ts = False
    parsed_ts: list[float] = []
    if xs_ts_ms is not None and len(xs_ts_ms) == n:
        try:
            for v in xs_ts_ms:
                if isinstance(v, bool):
                    raise TypeError("bool is not a numeric timestamp")
                fv = float(v)
                if not math.isfinite(fv):
                    raise ValueError("non-finite timestamp")
                parsed_ts.append(fv)
            use_numeric_ts = bool(parsed_ts)
        except (TypeError, ValueError):
            parsed_ts = []
            use_numeric_ts = False

    cp_ts = anchor.changepoint_ts_ms
    valid_cp_ts: float | None = (
        float(cp_ts)
        if (cp_ts is not None and not isinstance(cp_ts, bool) and math.isfinite(float(cp_ts)))
        else None
    )
    clean_cp_wall = _clean_wall_hms_candidate(anchor.changepoint_wall_hms)

    x_unit: Literal["slot", "epoch_ms"]
    is_short_win = False
    if use_numeric_ts:
        series_data: list[list[Any]] = [[float(parsed_ts[i]), round(ys[i], 4)] for i in idxs]
        x_unit = "epoch_ms"
        is_short_win = (max(parsed_ts) - min(parsed_ts)) < 5000.0
        if valid_cp_ts is not None:
            t0_x_slot = valid_cp_ts
        else:
            t0_x_slot = float(parsed_ts[n // 2])
        x_axis_name = "时间 (HH:MM:SS.mmm)" if is_short_win else "时间 (HH:MM:SS)"
    else:
        series_data = [[i, round(ys[i], 4)] for i in idxs]
        x_unit = "slot"
        if clean_cp_wall and xs_wall and clean_cp_wall in xs_wall:
            t0_x_slot = float(xs_wall.index(clean_cp_wall))
        else:
            t0_x_slot = float(n // 2)
        x_axis_name = "样本序号"

    t0_wall = _resolve_anchor_wall_hms(
        anchor,
        fallback_t0_x=(valid_cp_ts if use_numeric_ts else None),
        x_unit=x_unit,
    )
    if t0_wall is None and xs_wall:
        t0_wall = _clean_wall_hms_candidate(xs_wall[len(xs_wall) // 2])

    clean_unit = _clean_display_unit(unit)
    labels = rt.get_dataset_labels(dataset_ids, mounts)

    if no_mutation:
        mark_lines: list[ChartMarkLine] = []
        if use_numeric_ts and parsed_ts and (is_short_win or not anchor.ref_wall_range or anchor.ref_wall_range[0] == anchor.ref_wall_range[1]):
            ms_or_wall_range = f"{_fmt_epoch_ms_hms(min(parsed_ts))}~{_fmt_epoch_ms_hms(max(parsed_ts))}"
        elif anchor.ref_wall_range and anchor.ref_wall_range[0] and anchor.ref_wall_range[1]:
            ms_or_wall_range = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}"
        elif xs_wall:
            ms_or_wall_range = f"{xs_wall[0]}~{xs_wall[-1]}"
        else:
            ms_or_wall_range = "全窗"
        d_val = 0.0 if delta_val is None else float(delta_val)
        du = _clean_display_unit(diff_unit)
        chart_title = f"{zh} 时序稳定性扫描（全窗平稳，无显著突变）"
        chart_subtitle = (
            f"全窗平稳 · {ms_or_wall_range} · Δ={d_val:+.2f}{du}（未超工程死区，无单变点或周期性帧内/时隙内突变）"
        )
        chart_brief = f"已生成 {zh} 时序稳定性扫描图（全窗平稳，无显著突变，共 {len(series_data)} 点）"
        chart_summary: dict[str, Any] = {
            "chart_mode": "anchor_stability_scan",
            "mutation_regime": "NO_SIGNIFICANT_MUTATION",
            "metric": metric_name,
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": None,
            "changepoint_sfn_slot": None,
            "title": chart_title,
        }
        qfp_op = "anchor_stability_scan_chart"
    else:
        mark_lines = [
            ChartMarkLine(
                x_slot=t0_x_slot,
                kind="changepoint",
                label=_format_t0_markline_label(t0_wall, anchor.changepoint_sfn_slot),
                grid_index=0,
            )
        ]
        t0_desc = _format_t0_desc(t0_wall, anchor.changepoint_sfn_slot)
        ref_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "W_ref"
        anom_lbl = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "W_anom"
        if (ref_lbl == anom_lbl or is_short_win) and anchor.ref_ts_ms and anchor.anom_ts_ms:
            def _fmt_ms(v: float) -> str:
                d = dt.datetime.fromtimestamp(v / 1000.0, tz=dt.timezone.utc)
                return f"{d.strftime('%H:%M:%S')}.{int(round(v % 1000)) % 1000:03d}"
            ref_lbl = f"{_fmt_ms(anchor.ref_ts_ms[0])}~{_fmt_ms(anchor.ref_ts_ms[1])}"
            anom_lbl = f"{_fmt_ms(anchor.anom_ts_ms[0])}~{_fmt_ms(anchor.anom_ts_ms[1])}"
        chart_title = f"{zh} 变点定锚时序图（t0={t0_wall}）" if t0_wall else f"{zh} 变点定锚时序图"
        chart_subtitle = f"正常基线窗 {ref_lbl} vs 异常劣化窗 {anom_lbl} · {anchor.changepoint_sfn_slot or ''}".strip(" ·")
        chart_brief = (
            f"已生成 {zh} 变点定锚时序图（t0={t0_desc}，共 {len(series_data)} 点）"
            if (t0_desc and t0_desc != "N/A")
            else f"已生成 {zh} 变点定锚时序图（共 {len(series_data)} 点）"
        )
        chart_summary = {
            "chart_mode": "anchor_anomaly_window",
            "metric": metric_name,
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": t0_wall,
            "changepoint_sfn_slot": anchor.changepoint_sfn_slot,
            "title": chart_title,
        }
        qfp_op = "anchor_anomaly_window_chart"

    eff_scs = _resolve_scs_khz_for_probe(rt, dataset_ids=dataset_ids, explicit_scs=scs_khz)
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=chart_title,
        subtitle=chart_subtitle,
        x_axis_name=x_axis_name,
        y_axes=[{"name": f"{zh} ({clean_unit})" if clean_unit else zh}],
        series=[
            ChartSeriesSpec(
                series_id=f"anchor_{metric_name}",
                name=f"{zh} ({metric_name})",
                channel_role="normal",
                data=series_data,
            )
        ],
        mark_lines=mark_lines,
        dataset_labels=labels,
        drill_level=DrillLevel.CELL,
        coverage_status="complete",
        x_unit=x_unit,
        scs_khz=eff_scs,
    )
    qfp = compute_query_fingerprint(
        {
            "tool": "render_chart",
            "op": qfp_op,
            "ds": sorted(dataset_ids),
            "metric": metric_name,
            "anchor_id": anchor.anchor_id,
            "digest": digest,
        }
    )
    return rt.register_artifact(
        tool_name="render_chart",
        op="anchor_anomaly_window",
        evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op="anchor_anomaly_window",
            dataset_ids=dataset_ids,
            metrics=[metric_name],
            evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
            drill_level=DrillLevel.CELL,
            scope=scope,
        ),
        row_count=len(series_data),
        brief_highlights=chart_brief,
        summary_dict=chart_summary,
        chart_spec=spec,
        latency_ms=1.0,
    )


def _emit_multi_series_anchor_chart(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    op_tag: str,
    title: str,
    y_axis_name: str,
    unit: str,
    series_entries: Sequence[tuple[str, str, list[float], list[float]]],
    anchor: ContrastAnchor,
    digest: str,
    metrics: list[str],
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms",
    fallback_t0_x: float | None = None,
    drill_level: DrillLevel = DrillLevel.CELL,
    scs_khz: int | None = None,
) -> ToolArtifact | None:
    """产出带有 t0 变点竖线的原生 ECharts 多曲线时序散点图（无单变点时自动切换全窗时序图且不画伪造 t0 竖线）。"""
    max_pts_per_series = 1000
    series_specs: list[ChartSeriesSpec] = []
    all_xs: list[float] = []
    total_pts = 0

    for sid, sname, xs_raw, ys_raw in series_entries:
        pts: list[list[float]] = []
        for xv, yv in zip(xs_raw, ys_raw):
            if isinstance(xv, bool) or isinstance(yv, bool):
                continue
            try:
                fx = float(xv)
                fy = float(yv)
            except (TypeError, ValueError):
                continue
            if not (math.isfinite(fx) and math.isfinite(fy)):
                continue
            pts.append([fx, round(fy, 4)])
        if not pts:
            continue
        if len(pts) > max_pts_per_series:
            pts = _extrema_preserving_xy_points(pts, max_pts_per_series)
        all_xs.extend(p[0] for p in pts)
        total_pts += len(pts)
        series_specs.append(
            ChartSeriesSpec(
                series_id=sid,
                name=sname,
                channel_role="normal",
                data=pts,
            )
        )

    if len(series_specs) < 2 or not all_xs:
        return None

    min_x = min(all_xs)
    max_x = max(all_xs)
    no_changepoint = _is_no_changepoint_anchor(anchor)
    clean_unit = _clean_display_unit(unit)
    eff_y_name = f"{y_axis_name} ({clean_unit})" if (clean_unit and f"({clean_unit})" not in y_axis_name) else y_axis_name
    is_short_win = x_unit == "epoch_ms" and (max_x - min_x) < 5000.0
    x_axis_name = "时间 (HH:MM:SS.mmm)" if is_short_win else ("时间 (HH:MM:SS)" if x_unit == "epoch_ms" else "样本序号")
    labels = rt.get_dataset_labels(dataset_ids, mounts)

    if no_changepoint:
        t0_wall = None
        t0_desc = "N/A"
        mark_lines: list[ChartMarkLine] = []
        eff_title = re.sub(r"[（(]\s*t0\s*=[^）)]*[）)]", "", title, flags=re.IGNORECASE)
        eff_title = eff_title.replace("变点对比时序图", "全窗时序图").strip()
        if x_unit == "epoch_ms" and (
            is_short_win or not anchor.ref_wall_range or anchor.ref_wall_range[0] == anchor.ref_wall_range[1]
        ):
            full_lbl = f"{_fmt_epoch_ms_hms(min_x)}~{_fmt_epoch_ms_hms(max_x)}"
        elif anchor.ref_wall_range and anchor.ref_wall_range[0] and anchor.ref_wall_range[1]:
            full_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}"
        else:
            full_lbl = ""
        subtitle = f"全窗时序 {full_lbl}".strip()
        summary_sfn_slot = None
    else:
        t0_x_slot: float | None = None
        cp_ts = anchor.changepoint_ts_ms
        if cp_ts is not None and not isinstance(cp_ts, bool) and math.isfinite(float(cp_ts)):
            fcp = float(cp_ts)
            if min_x <= fcp <= max_x:
                t0_x_slot = fcp
        if t0_x_slot is None and fallback_t0_x is not None and not isinstance(fallback_t0_x, bool) and math.isfinite(float(fallback_t0_x)):
            ffb = float(fallback_t0_x)
            if min_x <= ffb <= max_x:
                t0_x_slot = ffb
        if t0_x_slot is None:
            t0_x_slot = (min_x + max_x) / 2.0

        t0_wall = _resolve_anchor_wall_hms(anchor, fallback_t0_x=fallback_t0_x, x_unit=x_unit)
        t0_desc = _format_t0_desc(t0_wall, anchor.changepoint_sfn_slot)
        eff_title = title
        mark_lines = [
            ChartMarkLine(
                x_slot=t0_x_slot,
                kind="changepoint",
                label=_format_t0_markline_label(t0_wall, anchor.changepoint_sfn_slot),
                grid_index=0,
            )
        ]
        ref_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "W_ref"
        anom_lbl = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "W_anom"
        if (ref_lbl == anom_lbl or is_short_win) and anchor.ref_ts_ms and anchor.anom_ts_ms:
            ref_lbl = f"{_fmt_epoch_ms_hms(anchor.ref_ts_ms[0])}~{_fmt_epoch_ms_hms(anchor.ref_ts_ms[1])}"
            anom_lbl = f"{_fmt_epoch_ms_hms(anchor.anom_ts_ms[0])}~{_fmt_epoch_ms_hms(anchor.anom_ts_ms[1])}"
        subtitle = f"正常基线窗 {ref_lbl} vs 异常劣化窗 {anom_lbl} · {anchor.changepoint_sfn_slot or ''}".strip(" ·")
        summary_sfn_slot = anchor.changepoint_sfn_slot

    eff_scs = _resolve_scs_khz_for_probe(rt, dataset_ids=dataset_ids, explicit_scs=scs_khz)
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=eff_title,
        subtitle=subtitle,
        x_axis_name=x_axis_name,
        y_axes=[{"name": eff_y_name}],
        series=series_specs,
        mark_lines=mark_lines,
        dataset_labels=labels,
        drill_level=drill_level,
        coverage_status="complete",
        x_unit=x_unit,
        scs_khz=eff_scs,
    )
    qfp = compute_query_fingerprint(
        {
            "tool": "render_chart",
            "op": op_tag,
            "ds": sorted(dataset_ids),
            "metrics": metrics,
            "anchor_id": anchor.anchor_id,
            "digest": digest,
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached
    has_t0_in_title = bool(re.search(r"[（(]\s*t0\s*=", eff_title, re.IGNORECASE))
    hl_parts: list[str] = []
    if not no_changepoint and not has_t0_in_title and t0_desc and t0_desc != "N/A":
        hl_parts.append(f"t0={t0_desc}")
    hl_parts.append(f"{len(series_specs)} 条曲线")
    hl_parts.append(f"共 {total_pts} 点")
    return rt.register_artifact(
        tool_name="render_chart",
        op=op_tag,
        evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
        grain=drill_level,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op=op_tag,
            dataset_ids=dataset_ids,
            metrics=metrics,
            evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
            drill_level=drill_level,
            scope=scope,
        ),
        row_count=total_pts,
        brief_highlights=f"已生成 {eff_title}（{'，'.join(hl_parts)}）",
        summary_dict={
            "chart_mode": op_tag,
            "metrics": metrics,
            "series_count": len(series_specs),
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": t0_wall,
            "changepoint_sfn_slot": summary_sfn_slot,
            "title": spec.title,
        },
        chart_spec=spec,
        latency_ms=1.0,
    )


def _resolve_compatible_where_for_view(
    con: duckdb.DuckDBPyConnection,
    *,
    where_raw: str,
    target_view: str,
    target_cols: dict[str, str],
    anchor: ContrastAnchor,
) -> str:
    """将用户 WHERE 条件适配到目标视图；若跨视图引用了不存在列则安全回退到 anchor 实体过滤或 TRUE。"""
    if where_raw:
        try:
            cand = validate_where_fragment(where_raw, view=target_view)
            con.execute(f"SELECT 1 FROM {target_view} WHERE ({cand}) LIMIT 0")
            return cand
        except Exception:
            parts: list[str] = []
            if anchor.crntis and "crnti" in target_cols:
                in_u = ", ".join(str(int(u)) for u in anchor.crntis[:16])
                parts.append(f"TRY_CAST(crnti AS BIGINT) IN ({in_u})")
            if anchor.cell_keys and "cell_key" in target_cols:
                in_c = ", ".join("'" + str(c).replace("'", "''") + "'" for c in anchor.cell_keys[:8])
                parts.append(f"CAST(cell_key AS VARCHAR) IN ({in_c})")
            if parts:
                return " AND ".join(parts)
    return "TRUE"


def _query_and_emit_bfgain_streams_chart(
    rt: ToolRuntime,
    con: duckdb.DuckDBPyConnection,
    *,
    view: str,
    col_types: dict[str, str],
    where_sql: str,
    anchor: ContrastAnchor,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    digest: str,
    op_tag: str,
    fallback_t0_x: float | None = None,
    scs_khz: int | None = None,
) -> ToolArtifact | None:
    """查询并产出 instBfSinrGain[0..K-1] 多流时序散点图（带 t0 变点竖线；无单变点时输出全窗时序图）。"""
    bf_cols = sorted(
        (c for c in col_types if re.fullmatch(r"instBfSinrGain\[\d+\]", c, re.IGNORECASE)),
        key=lambda x: int(re.search(r"\[(\d+)\]", x).group(1)),  # type: ignore[union-attr]
    )
    if len(bf_cols) < 2:
        return None
    ts_col = "ts_epoch_ms" if "ts_epoch_ms" in col_types else ("radio_slot" if "radio_slot" in col_types else "file_row_id")
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
    tsq = sql_ident(ts_col)
    sel_cols = ", ".join(f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in bf_cols)
    rows = con.execute(
        f"""
        SELECT TRY_CAST({tsq} AS DOUBLE), {sel_cols}
        FROM {view}
        WHERE ({where_sql}) AND {tsq} IS NOT NULL
        ORDER BY TRY_CAST({tsq} AS DOUBLE) ASC
        """
    ).fetchall()
    if not rows:
        return None

    sent_sets = [_get_sentinels_set(rt, c, view) for c in bf_cols]
    per_xs: list[list[float]] = [[] for _ in bf_cols]
    per_ys: list[list[float]] = [[] for _ in bf_cols]
    for row in rows:
        r_ts = row[0]
        if r_ts is None or isinstance(r_ts, bool):
            continue
        fts = float(r_ts)
        if not math.isfinite(fts):
            continue
        for j, s_set in enumerate(sent_sets):
            yv = row[j + 1]
            if yv is None or isinstance(yv, bool):
                continue
            fy = float(yv)
            if not math.isfinite(fy) or (s_set and fy in s_set):
                continue
            per_xs[j].append(fts)
            per_ys[j].append(fy)

    series_entries: list[tuple[str, str, list[float], list[float]]] = []
    for j, col in enumerate(bf_cols):
        if not per_ys[j]:
            continue
        s_idx = int(re.search(r"\[(\d+)\]", col).group(1))  # type: ignore[union-attr]
        series_entries.append((f"stream_{s_idx}_{col}", f"流 {s_idx} ({col})", per_xs[j], per_ys[j]))
    if len(series_entries) < 2:
        return None

    no_changepoint = _is_no_changepoint_anchor(anchor)
    bf_unit = _clean_display_unit(_get_field_unit_safe(rt, bf_cols[0], view)) or "dB"
    k_cnt = len(series_entries)
    if no_changepoint:
        chart_title = f"各空间流赋形增益 instBfSinrGain[0..{k_cnt - 1}] 全窗时序图"
        eff_fb_t0 = None
    else:
        t0_wall = _resolve_anchor_wall_hms(anchor, fallback_t0_x=fallback_t0_x, x_unit=x_unit)
        t0_sfx = f"（t0={t0_wall}）" if t0_wall else ""
        chart_title = f"各空间流赋形增益 instBfSinrGain[0..{k_cnt - 1}] 变点对比时序图{t0_sfx}"
        eff_fb_t0 = fallback_t0_x
    eff_scs = _resolve_scs_khz_for_probe(
        rt, con, dataset_ids=dataset_ids, view=view, col_types=col_types, explicit_scs=scs_khz
    )
    return _emit_multi_series_anchor_chart(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        op_tag=op_tag,
        title=chart_title,
        y_axis_name="赋形增益 instBfSinrGain",
        unit=bf_unit,
        series_entries=series_entries,
        anchor=anchor,
        digest=digest,
        metrics=bf_cols,
        x_unit=x_unit,
        fallback_t0_x=eff_fb_t0,
        drill_level=DrillLevel.CELL,
        scs_khz=eff_scs,
    )


def _query_and_emit_resource_metric_chart(
    rt: ToolRuntime,
    con: duckdb.DuckDBPyConnection,
    *,
    view: str,
    col_types: dict[str, str],
    metric_col: str,
    where_sql: str,
    anchor: ContrastAnchor,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    digest: str,
    op_tag: str,
    fallback_t0_x: float | None = None,
    scs_khz: int | None = None,
) -> ToolArtifact | None:
    """查询并产出按 resourceId 分组着色的多曲线时序散点图（带 t0 变点竖线；无单变点时输出全窗时序图）。"""
    res_col = _resolve_col_name("resourceId", col_types)
    real_m = _resolve_col_name(metric_col, col_types)
    if not res_col or not real_m:
        return None
    ts_col = "ts_epoch_ms" if "ts_epoch_ms" in col_types else ("radio_slot" if "radio_slot" in col_types else "file_row_id")
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
    tsq = sql_ident(ts_col)
    rq = sql_ident(res_col)
    mq = sql_ident(real_m)
    rows = con.execute(
        f"""
        SELECT TRY_CAST({tsq} AS DOUBLE), CAST({rq} AS INTEGER), TRY_CAST({mq} AS DOUBLE)
        FROM {view}
        WHERE ({where_sql}) AND {tsq} IS NOT NULL AND {rq} IS NOT NULL AND {mq} IS NOT NULL
        ORDER BY TRY_CAST({tsq} AS DOUBLE) ASC
        """
    ).fetchall()
    if not rows:
        return None

    is_dbm = _detect_is_dbm(rt, real_m, view, None)
    sent_s = _get_sentinels_set(rt, real_m, view)
    by_rid: dict[int, tuple[list[float], list[float]]] = {}
    for r_ts, r_rid, r_val in rows:
        if r_ts is None or r_rid is None or r_val is None:
            continue
        if isinstance(r_ts, bool) or isinstance(r_val, bool):
            continue
        fts = float(r_ts)
        fy = float(r_val)
        if not (math.isfinite(fts) and math.isfinite(fy)):
            continue
        if sent_s and fy in sent_s:
            continue
        if is_dbm and not (LINEAR_POWER_MIN_DBM <= fy <= LINEAR_POWER_MAX_DBM):
            continue
        rid = int(r_rid)
        if rid not in by_rid:
            by_rid[rid] = ([], [])
        by_rid[rid][0].append(fts)
        by_rid[rid][1].append(fy)

    if len(by_rid) < 2:
        return None

    series_entries: list[tuple[str, str, list[float], list[float]]] = []
    for rid in sorted(by_rid.keys())[:8]:
        xs_r, ys_r = by_rid[rid]
        if xs_r:
            series_entries.append((f"res_{rid}_{real_m}", f"resourceId={rid}", xs_r, ys_r))
    if len(series_entries) < 2:
        return None

    st = "l2_537" if "l2" in view else "l1_srs"
    zh = rt.catalog.get_semantic_card(real_m, st).get("zh_name") or real_m
    unit_m = _clean_display_unit(_get_field_unit_safe(rt, real_m, view)) or ("dBm" if is_dbm else "")
    no_changepoint = _is_no_changepoint_anchor(anchor)
    if no_changepoint:
        chart_title = f"分 resourceId {zh} ({real_m}) 全窗时序图"
        eff_fb_t0 = None
    else:
        t0_wall = _resolve_anchor_wall_hms(anchor, fallback_t0_x=fallback_t0_x, x_unit=x_unit)
        t0_sfx = f"（t0={t0_wall}）" if t0_wall else ""
        chart_title = f"分 resourceId {zh} ({real_m}) 变点对比时序图{t0_sfx}"
        eff_fb_t0 = fallback_t0_x
    eff_scs = _resolve_scs_khz_for_probe(
        rt, con, dataset_ids=dataset_ids, view=view, col_types=col_types, explicit_scs=scs_khz
    )
    return _emit_multi_series_anchor_chart(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        op_tag=op_tag,
        title=chart_title,
        y_axis_name=zh,
        unit=unit_m,
        series_entries=series_entries,
        anchor=anchor,
        digest=digest,
        metrics=[real_m],
        x_unit=x_unit,
        fallback_t0_x=eff_fb_t0,
        drill_level=DrillLevel.RESOURCE,
        scs_khz=eff_scs,
    )



def _build_probe_entity_whitelist(
    anchor: ContrastAnchor,
    *,
    resource_ids: Sequence[int] | None = None,
    extra_crntis: Sequence[int] | None = None,
    extra_wall_hms: Sequence[str] | None = None,
) -> dict[str, list[Any]]:
    """从 ContrastAnchor 与探针扫描实体提取 Verifier 3.0 分桶白名单（修复 OM-16 探针查出的 CRNTI/小区/墙钟被误拦截）。"""
    out: dict[str, list[Any]] = {}
    crnti_all = sorted({int(x) for x in [*(anchor.crntis or []), *(extra_crntis or [])]})
    if crnti_all:
        out["crnti"] = crnti_all
    if anchor.cell_keys:
        out["cell_key"] = [str(x) for x in anchor.cell_keys]
    if anchor.ambrs:
        out["ambr"] = [str(x) for x in anchor.ambrs]
    if resource_ids:
        out["resourceId"] = sorted({int(r) for r in resource_ids})
    hms_vals: list[str] = []
    if anchor.changepoint_wall_hms:
        hms_vals.append(str(anchor.changepoint_wall_hms).strip())
    for t in (extra_wall_hms or ()):
        ts = str(t or "").strip()
        if ts and ts not in hms_vals:
            hms_vals.append(ts)
    for rng in (anchor.ref_wall_range, anchor.anom_wall_range):
        if isinstance(rng, (list, tuple)):
            for t in rng:
                if t and str(t).strip() and str(t).strip() not in hms_vals:
                    hms_vals.append(str(t).strip())
    if hms_vals:
        out["wall_time_hms"] = hms_vals
    if anchor.changepoint_sfn_slot:
        m_sfn = re.search(r"SFN\s*(\d+)", str(anchor.changepoint_sfn_slot), re.IGNORECASE)
        if m_sfn:
            out["frmNum"] = [int(m_sfn.group(1))]
    return out


def _fmt_epoch_ms_hms(ts_ms: float) -> str:
    d = dt.datetime.fromtimestamp(float(ts_ms) / 1000.0, tz=dt.timezone.utc)
    ms_part = int(round(float(ts_ms) % 1000.0)) % 1000
    return f"{d.strftime('%H:%M:%S')}.{ms_part:03d}"


def _emit_periodic_mutation_chart(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    metric_name: str,
    unit: str,
    dominant_dim: str,
    dominant_dim_label: str,
    pairing_level: str,
    series_entries: Sequence[tuple[str, str, list[float], list[float]]],
    sfn_range: tuple[int, int] | None,
    ms_range: tuple[str, str] | None,
    paired_count: int,
    total_pairs: int,
    persistence_ratio: float,
    digest: str,
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms",
    scs_khz: int | None = None,
) -> ToolArtifact | None:
    """产出周期性帧内/时隙内结构性突变的多系列散点图（按主突变维度着色，不画伪造单变点 t0 竖线）。"""
    max_pts_per_series = 1000
    series_specs: list[ChartSeriesSpec] = []
    all_xs: list[float] = []
    total_pts = 0

    for sid, sname, xs_raw, ys_raw in series_entries:
        pts: list[list[float]] = []
        for xv, yv in zip(xs_raw, ys_raw):
            if isinstance(xv, bool) or isinstance(yv, bool):
                continue
            try:
                fx = float(xv)
                fy = float(yv)
            except (TypeError, ValueError):
                continue
            if not (math.isfinite(fx) and math.isfinite(fy)):
                continue
            pts.append([fx, round(fy, 4)])
        if not pts:
            continue
        if len(pts) > max_pts_per_series:
            pts = _extrema_preserving_xy_points(pts, max_pts_per_series)
        all_xs.extend(p[0] for p in pts)
        total_pts += len(pts)
        series_specs.append(
            ChartSeriesSpec(
                series_id=sid,
                name=sname,
                channel_role="normal",
                data=pts,
            )
        )

    if len(series_specs) < 2 or not all_xs:
        return None

    is_short_win = x_unit == "epoch_ms" and (max(all_xs) - min(all_xs)) < 5000.0
    x_axis_name = "时间 (HH:MM:SS.mmm)" if is_short_win else ("时间 (HH:MM:SS)" if x_unit == "epoch_ms" else "空口帧-时隙 (SFN / Slot)")
    zh = rt.catalog.get_semantic_card(metric_name, "l1_srs").get("zh_name") or metric_name
    clean_unit = _clean_display_unit(unit)
    eff_y_name = f"{zh} ({clean_unit})" if clean_unit else zh
    pairing_zh = "时隙内" if pairing_level == "intra_slot" else "帧内"
    sub_parts = [f"周期性{pairing_zh}结构性突变 · 主维度 {dominant_dim_label}"]
    if ms_range:
        sub_parts.append(f"{ms_range[0]}~{ms_range[1]}")
    if sfn_range:
        sub_parts.append(f"SFN {sfn_range[0]}~{sfn_range[1]}")
    sub_parts.append(f"持续性 {paired_count}/{total_pairs} ({persistence_ratio * 100.0:.1f}%)")
    subtitle = " · ".join(sub_parts)

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    eff_scs = _resolve_scs_khz_for_probe(rt, dataset_ids=dataset_ids, explicit_scs=scs_khz)
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=f"{zh} ({metric_name}) 周期性{pairing_zh}突变分层时序图（按 {dominant_dim} 着色）",
        subtitle=subtitle,
        x_axis_name=x_axis_name,
        y_axes=[{"name": eff_y_name}],
        series=series_specs,
        mark_lines=[],
        dataset_labels=labels,
        drill_level=DrillLevel.RESOURCE,
        coverage_status="complete",
        x_unit=x_unit,
        scs_khz=eff_scs,
    )
    qfp = compute_query_fingerprint(
        {
            "tool": "render_chart",
            "op": "anchor_periodic_mutation_chart",
            "ds": sorted(dataset_ids),
            "metric": metric_name,
            "dim": dominant_dim,
            "digest": digest,
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached
    return rt.register_artifact(
        tool_name="render_chart",
        op="anchor_periodic_mutation",
        evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
        grain=DrillLevel.RESOURCE,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op="anchor_periodic_mutation",
            dataset_ids=dataset_ids,
            metrics=[metric_name],
            evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
            drill_level=DrillLevel.RESOURCE,
            scope=scope,
        ),
        row_count=total_pts,
        brief_highlights=f"已生成 {spec.title}（{len(series_specs)} 条分层曲线，共 {total_pts} 点，持续性 {persistence_ratio * 100.0:.1f}%）",
        summary_dict={
            "chart_mode": "anchor_periodic_mutation",
            "metric": metric_name,
            "dominant_dim": dominant_dim,
            "pairing_level": pairing_level,
            "series_count": len(series_specs),
            "title": spec.title,
        },
        chart_spec=spec,
        latency_ms=1.0,
    )


def _metric_periodic_threshold(rt: ToolRuntime, metric_col: str) -> float:
    pol = rt.catalog.get_metric_polarity_and_deadband(metric_col, source_type="l1_srs", mode="changepoint")
    db = float(pol.get("deadband") or 0.0)
    ml = metric_col.lower()
    if "rho" in ml or "ratio" in ml or "rate" in ml:
        return max(db * 2.0, 0.15)
    if ml == "ta" or ml.startswith("ta_") or "timingadvance" in ml:
        return max(db * 2.0, 2.0)
    return max(db * 2.0, 3.0)


def _scan_periodic_intra_frame_mutation(
    rt: ToolRuntime,
    con: duckdb.DuckDBPyConnection,
    *,
    where_raw: str,
    requested_metric: str,
    anchor: ContrastAnchor,
    pooled_n_ref: int,
    pooled_n_anom: int,
    pooled_delta: float,
    pooled_cliffs_delta: float,
    source_view: str,
    dataset_ids: Sequence[str] | None = None,
    scs_khz: int | None = None,
) -> dict[str, Any] | None:
    """决策3方案A：在细粒度 v_l1_srs_valid 上扫描周期性帧内/时隙内结构性突变。

    核心判别条件（严防误劫持正常单次阶跃变点）：
    1. 同一 radio frame（帧内）或同一 (SFN, slot_in_frame)（时隙内）存在 ≥2 个分组共现（配对数 ≥4）；
    2. 配对高-低组差值中位数 paired_jump >= 指标死区阈值，且逐帧/逐时隙持续性 >= 65%；
    3. 组内时序平稳性验证：各主分组自身前后半程跳变 < 0.55 * paired_jump（排除全组同步跳变的单变点场景）；
    4. 汇总时间轴单变点为边缘伪切分（min(n_ref, n_anom) <= max(10, 0.08*N)）或远弱于周期配对跳变，
       或原视图为已平均稀释的 v_l1_ue_sounding_round。
    """
    if not _view_exists(con, "v_l1_srs_valid"):
        return None
    fine_cols = _describe_view_cols(con, "v_l1_srs_valid")
    if not fine_cols:
        return None

    eff_scs = _resolve_scs_khz_for_probe(
        rt, con, dataset_ids=dataset_ids, view="v_l1_srs_valid", col_types=fine_cols, explicit_scs=scs_khz
    )
    slots_per_subframe = max(1, int(eff_scs) // 15)
    slots_per_frame = 10 * slots_per_subframe

    fine_where = _resolve_compatible_where_for_view(
        con,
        where_raw=where_raw,
        target_view="v_l1_srs_valid",
        target_cols=fine_cols,
        anchor=anchor,
    )

    sym_col = _resolve_col_name("ueSymPos", fine_cols) or _resolve_col_name("symIdx", fine_cols)
    res_col = _resolve_col_name("resourceId", fine_cols)
    ktc_col = _resolve_col_name("ktcIdx", fine_cols)
    frm_col = _resolve_col_name("frmNum", fine_cols)
    unw_sfn_col = _resolve_col_name("unwrapped_sfn", fine_cols)
    subfrm_col = _resolve_col_name("subFrmNum", fine_cols)
    slot_id_col = _resolve_col_name("slotId", fine_cols)
    slot_in_frm_col = _resolve_col_name("slot_in_frame", fine_cols)
    rs_col = _resolve_col_name("radio_slot", fine_cols)
    ts_col = "ts_epoch_ms" if "ts_epoch_ms" in fine_cols else (rs_col or "file_row_id")
    wall_col = "wall_time_hms" if "wall_time_hms" in fine_cols else ("uwTime" if "uwTime" in fine_cols else None)

    if slot_in_frm_col:
        slot_expr = f"TRY_CAST({sql_ident(slot_in_frm_col)} AS BIGINT)"
    elif subfrm_col and slot_id_col:
        slot_expr = (
            f"(TRY_CAST({sql_ident(subfrm_col)} AS BIGINT) * {slots_per_subframe} "
            f"+ TRY_CAST({sql_ident(slot_id_col)} AS BIGINT))"
        )
    elif rs_col:
        slot_expr = f"(TRY_CAST({sql_ident(rs_col)} AS BIGINT) % {slots_per_frame})"
    else:
        slot_expr = "NULL"

    frm_parts: list[str] = []
    if unw_sfn_col:
        frm_parts.append(f"TRY_CAST({sql_ident(unw_sfn_col)} AS BIGINT)")
    if rs_col:
        frm_parts.append(f"CAST(FLOOR(TRY_CAST({sql_ident(rs_col)} AS DOUBLE) / {float(slots_per_frame):.1f}) AS BIGINT)")
    if frm_col:
        frm_parts.append(f"TRY_CAST({sql_ident(frm_col)} AS BIGINT)")
    frm_key_expr = f"COALESCE({', '.join(frm_parts)})" if frm_parts else "NULL"
    frm_mod_expr = f"(TRY_CAST({sql_ident(frm_col)} AS BIGINT) % 1024)" if frm_col else f"({frm_key_expr} % 1024)"
    sym_expr = f"TRY_CAST({sql_ident(sym_col)} AS BIGINT)" if sym_col else "NULL"
    res_expr = f"TRY_CAST({sql_ident(res_col)} AS BIGINT)" if res_col else "NULL"
    ktc_expr = f"TRY_CAST({sql_ident(ktc_col)} AS BIGINT)" if ktc_col else "NULL"
    wall_expr = f"CAST({sql_ident(wall_col)} AS VARCHAR)" if wall_col else "''"

    # 构建候选扫描指标（优先保留请求指标映射，再纳入关键 L1 伴随指标）
    req_base = re.sub(r"_(mean|min|max|p50|p10|p90|std)$", "", requested_metric, flags=re.IGNORECASE)
    scan_cands_raw: list[str] = []
    if req_base:
        scan_cands_raw.append(req_base)
    if "bfgain" in requested_metric.lower() or "instbfsinrgain" in requested_metric.lower():
        scan_cands_raw.extend(["instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]"])
    scan_cands_raw.extend(["srsUeNiDb", "preSinr", "instBfSinrGain[0]", "postSinrPerUe[0]", "usrRsrp", "cheReliaRho[0]", "cheReliaRho"])

    scan_metrics: list[str] = []
    seen_sm: set[str] = set()
    for mc in scan_cands_raw:
        real_mc = _resolve_col_name(mc, fine_cols)
        if real_mc and real_mc.lower() not in seen_sm:
            seen_sm.add(real_mc.lower())
            scan_metrics.append(real_mc)
    if not scan_metrics:
        return None

    m_selects = ", ".join(f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in scan_metrics)
    order_parts = [f"TRY_CAST({sql_ident(ts_col)} AS DOUBLE) ASC"]
    if slot_expr != "NULL":
        order_parts.append(f"{slot_expr} ASC NULLS LAST")
    if sym_expr != "NULL":
        order_parts.append(f"{sym_expr} ASC NULLS LAST")
    order_clause = ", ".join(order_parts)
    rows = con.execute(
        f"""
        SELECT TRY_CAST({sql_ident(ts_col)} AS DOUBLE), {wall_expr}, {frm_key_expr}, {frm_mod_expr},
               {slot_expr}, {sym_expr}, {res_expr}, {ktc_expr}, {m_selects}
        FROM v_l1_srs_valid
        WHERE ({fine_where}) AND {sql_ident(ts_col)} IS NOT NULL
        ORDER BY {order_clause}
        LIMIT 20000
        """
    ).fetchall()
    if len(rows) < 8:
        return None

    # 解析行数据
    parsed_rows: list[dict[str, Any]] = []
    sent_by_m = {mc: _get_sentinels_set(rt, mc, "v_l1_srs_valid") for mc in scan_metrics}
    dbm_by_m = {mc: _detect_is_dbm(rt, mc, "v_l1_srs_valid", None) for mc in scan_metrics}
    for row in rows:
        r_ts = row[0]
        if r_ts is None or isinstance(r_ts, bool) or not math.isfinite(float(r_ts)):
            continue
        m_vals: dict[str, float] = {}
        for j, mc in enumerate(scan_metrics):
            rv = row[8 + j]
            if rv is None or isinstance(rv, bool):
                continue
            fv = float(rv)
            if not math.isfinite(fv):
                continue
            if sent_by_m[mc] and fv in sent_by_m[mc]:
                continue
            if dbm_by_m[mc] and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM):
                continue
            m_vals[mc] = fv
        if not m_vals:
            continue
        parsed_rows.append(
            {
                "ts": float(r_ts),
                "wall": str(row[1] or "").strip(),
                "frm_key": int(row[2]) if row[2] is not None else None,
                "frm_mod": int(row[3]) % 1024 if row[3] is not None else None,
                "slot_in_frame": int(row[4]) if row[4] is not None else None,
                "sym_pos": int(row[5]) if row[5] is not None else None,
                "resourceId": int(row[6]) if row[6] is not None else None,
                "ktcIdx": int(row[7]) if row[7] is not None else None,
                "metrics": m_vals,
            }
        )
    if len(parsed_rows) < 8:
        return None

    # 维度优先级：时域精细度优先（ueSymPos/symIdx > slot_in_frame > resourceId > ktcIdx）
    dim_specs: list[tuple[str, str, str, int]] = []
    if sym_col:
        dim_specs.append((sym_col, "sym_pos", f"时隙内符号 ({sym_col})", 4))
    dim_specs.append(("slot_in_frame", "slot_in_frame", "帧内时隙 (slot_in_frame)", 3))
    if res_col:
        dim_specs.append(("resourceId", "resourceId", "SRS 资源 (resourceId)", 2))
    if ktc_col:
        dim_specs.append(("ktcIdx", "ktcIdx", "梳齿索引 (ktcIdx)", 1))

    def _eval_dim_metric(dim_name: str, row_key: str, mc: str) -> dict[str, Any] | None:
        is_dbm = dbm_by_m[mc]
        thr = _metric_periodic_threshold(rt, mc)
        by_grp: dict[int, list[float]] = {}
        for pr in parsed_rows:
            gv = pr[row_key]
            mv = pr["metrics"].get(mc)
            if gv is None or mv is None:
                continue
            by_grp.setdefault(int(gv), []).append(mv)
        valid_grps = {g: vs for g, vs in by_grp.items() if len(vs) >= 4}
        if len(valid_grps) < 2 or len(valid_grps) > 16:
            return None

        grp_centers: dict[int, tuple[float, float, int]] = {}
        for g, vs in valid_grps.items():
            c_val, p50_val = _summarize_group(vs, is_dbm=is_dbm)
            grp_centers[g] = (c_val, p50_val, len(vs))

        g_hi = max(grp_centers.keys(), key=lambda g: grp_centers[g][0])
        g_lo = min(grp_centers.keys(), key=lambda g: grp_centers[g][0])
        spread = grp_centers[g_hi][0] - grp_centers[g_lo][0]
        if spread < thr:
            return None

        # 配对一致性检查：优先同 (frm_key, slot_in_frame) 时隙内配对（slot_in_frame 自身除外），否则同 frm_key 帧内配对
        pairing_level = "intra_frame"
        pair_buckets: dict[Any, dict[int, list[float]]] = {}
        if row_key != "slot_in_frame":
            slot_buckets: dict[tuple[int, int], dict[int, list[float]]] = {}
            for pr in parsed_rows:
                fk = pr["frm_key"]
                sl = pr["slot_in_frame"]
                gv = pr[row_key]
                mv = pr["metrics"].get(mc)
                if fk is None or sl is None or gv is None or mv is None or gv not in valid_grps:
                    continue
                slot_buckets.setdefault((fk, sl), {}).setdefault(int(gv), []).append(mv)
            co_slot = [b for b in slot_buckets.values() if g_hi in b and g_lo in b]
            if len(co_slot) >= 4:
                pairing_level = "intra_slot"
                pair_buckets = slot_buckets

        if not pair_buckets:
            frm_buckets: dict[int, dict[int, list[float]]] = {}
            for pr in parsed_rows:
                fk = pr["frm_key"]
                gv = pr[row_key]
                mv = pr["metrics"].get(mc)
                if fk is None or gv is None or mv is None or gv not in valid_grps:
                    continue
                frm_buckets.setdefault(fk, {}).setdefault(int(gv), []).append(mv)
            pair_buckets = frm_buckets

        pair_jumps: list[float] = []
        for b in pair_buckets.values():
            if g_hi in b and g_lo in b:
                hi_v = quantile_linear(b[g_hi], 0.5)
                lo_v = quantile_linear(b[g_lo], 0.5)
                pair_jumps.append(hi_v - lo_v)
        total_pairs = len(pair_jumps)
        if total_pairs < 4:
            return None

        paired_jump = quantile_linear(pair_jumps, 0.5)
        hit_pairs = sum(1 for d in pair_jumps if d >= 0.5 * thr)
        persistence = hit_pairs / float(total_pairs)
        if persistence < 0.65 or paired_jump < thr:
            return None

        # 组内时序平稳性防误劫持：若高/低组各自前半 vs 后半存在 >= 0.55 * paired_jump 的时间阶跃，则属全局变点而非周期突变
        for g_chk in (g_hi, g_lo):
            g_series = valid_grps[g_chk]
            half = len(g_series) // 2
            if half >= 4:
                v1, _ = _summarize_group(g_series[:half], is_dbm=is_dbm)
                v2, _ = _summarize_group(g_series[half:], is_dbm=is_dbm)
                if abs(v2 - v1) >= 0.55 * paired_jump:
                    return None

        norm_score = (paired_jump / max(thr, 1e-6)) * persistence
        return {
            "dim_name": dim_name,
            "row_key": row_key,
            "metric": mc,
            "is_dbm": is_dbm,
            "threshold": thr,
            "pairing_level": pairing_level,
            "g_hi": g_hi,
            "g_lo": g_lo,
            "val_hi": grp_centers[g_hi][0],
            "val_lo": grp_centers[g_lo][0],
            "p50_hi": grp_centers[g_hi][1],
            "p50_lo": grp_centers[g_lo][1],
            "n_hi": grp_centers[g_hi][2],
            "n_lo": grp_centers[g_lo][2],
            "group_stats": {
                str(g): {"center": round(v[0], 4), "p50": round(v[1], 4), "sample_size": v[2]}
                for g, v in sorted(grp_centers.items())
            },
            "spread": round(spread, 4),
            "paired_jump": round(paired_jump, 4),
            "hit_pairs": hit_pairs,
            "total_pairs": total_pairs,
            "persistence_ratio": round(persistence, 4),
            "norm_score": norm_score,
        }

    # 评估所有 (维度, 指标) 组合
    dim_hits: dict[str, list[dict[str, Any]]] = {}
    dim_meta = {d[0]: (d[1], d[2], d[3]) for d in dim_specs}
    for dim_name, row_key, _lbl, _prio in dim_specs:
        for mc in scan_metrics:
            res = _eval_dim_metric(dim_name, row_key, mc)
            if res is not None:
                dim_hits.setdefault(dim_name, []).append(res)

    if not dim_hits:
        return None

    # 选择主突变维度（综合命中指标数、归一化强度、时域精细度优先级）
    def _dim_rank(dname: str) -> tuple[float, int, int]:
        hits = dim_hits[dname]
        best_ns = max(h["norm_score"] for h in hits)
        prio = dim_meta[dname][2]
        # 若最佳强度相近（如 S2B 中 ueSymPos 与 resourceId 完全 1-to-1 共变），通过四舍五入分桶让时域优先级胜出
        return (round(best_ns, 2), len(hits), prio)

    dominant_dim = max(dim_hits.keys(), key=_dim_rank)
    dom_row_key, dom_dim_label, _ = dim_meta[dominant_dim]
    dom_hits = dim_hits[dominant_dim]
    dom_best_score = max(h["norm_score"] for h in dom_hits)

    # 检测共变维度（例如 S2B 中 ueSymPos=12/13 与 resourceId=0/1 100% 同步分裂）
    co_splitting_dims: list[str] = []
    for other_d, ohits in dim_hits.items():
        if other_d == dominant_dim:
            continue
        o_best = max(h["norm_score"] for h in ohits)
        if o_best >= 0.85 * dom_best_score:
            co_splitting_dims.append(other_d)

    # 选取主展示指标：若请求指标（或其基础列）在命中列表中优先用它，否则选 norm_score 最大指标
    primary_hit = next((h for h in dom_hits if h["metric"].lower() == req_base.lower()), None)
    if primary_hit is None:
        primary_hit = max(dom_hits, key=lambda h: h["norm_score"])

    # 最终防劫持守卫：若原单变点本身在细粒度视图上已非常均衡且强于周期跳变，不覆盖单变点
    n_tot_pooled = pooled_n_ref + pooled_n_anom
    is_edge_split = min(pooled_n_ref, pooled_n_anom) <= max(10, int(0.08 * n_tot_pooled))
    from_diluted_view = (source_view.lower() == "v_l1_ue_sounding_round")
    if (
        not from_diluted_view
        and not is_edge_split
        and primary_hit["metric"].lower() == req_base.lower()
        and abs(pooled_delta) >= 0.55 * primary_hit["paired_jump"]
        and abs(pooled_cliffs_delta) >= 0.50
    ):
        return None

    # 计算完整 SFN 范围与毫秒墙钟范围
    sfn_mods = [pr["frm_mod"] for pr in parsed_rows if pr["frm_mod"] is not None]
    sfn_range: tuple[int, int] | None = (min(sfn_mods), max(sfn_mods)) if sfn_mods else None
    ts_vals = [pr["ts"] for pr in parsed_rows]
    wall_vals = [pr["wall"] for pr in parsed_rows if pr["wall"]]
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
    ms_range: tuple[str, str] | None = (
        (_fmt_epoch_ms_hms(min(ts_vals)), _fmt_epoch_ms_hms(max(ts_vals)))
        if (x_unit == "epoch_ms" and ts_vals)
        else None
    )
    wall_range: tuple[str, str] | None = (wall_vals[0], wall_vals[-1]) if wall_vals else None

    # 为主展示指标按主维度（及共变维度辅助标签）构造多系列曲线数据
    pm = primary_hit["metric"]
    co_row_key = dim_meta[co_splitting_dims[0]][0] if co_splitting_dims else None
    co_dim_name = co_splitting_dims[0] if co_splitting_dims else None
    by_dom_pts: dict[int, tuple[list[float], list[float], set[int]]] = {}
    for pr in parsed_rows:
        gv = pr[dom_row_key]
        mv = pr["metrics"].get(pm)
        if gv is None or mv is None:
            continue
        gi = int(gv)
        if gi not in by_dom_pts:
            by_dom_pts[gi] = ([], [], set())
        by_dom_pts[gi][0].append(pr["ts"])
        by_dom_pts[gi][1].append(mv)
        if co_row_key and pr[co_row_key] is not None:
            by_dom_pts[gi][2].add(int(pr[co_row_key]))

    series_entries: list[tuple[str, str, list[float], list[float]]] = []
    for gi in sorted(by_dom_pts.keys())[:8]:
        xs_g, ys_g, co_vals = by_dom_pts[gi]
        if len(xs_g) < 2:
            continue
        lbl_base = f"Slot {gi}" if dominant_dim == "slot_in_frame" else f"{dominant_dim}={gi}"
        if co_dim_name and len(co_vals) == 1:
            co_v = next(iter(co_vals))
            lbl_base = f"{lbl_base} ({co_dim_name}={co_v})"
        series_entries.append((f"periodic_{dominant_dim}_{gi}", lbl_base, xs_g, ys_g))

    # 整理全部受影响指标（按归一化跳变排序）
    affected_metrics: list[dict[str, Any]] = []
    for h in sorted(dom_hits, key=lambda x: x["norm_score"], reverse=True):
        mc = h["metric"]
        u_m = _clean_display_unit(_get_field_unit_safe(rt, mc, "v_l1_srs_valid")) or ("dBm" if h["is_dbm"] else "")
        diff_u = "dB" if u_m.lower() == "dbm" else u_m
        zh_m = rt.catalog.get_semantic_card(mc, "l1_srs").get("zh_name") or mc
        affected_metrics.append(
            {
                "metric": mc,
                "zh_name": zh_m,
                "unit": u_m,
                "diff_unit": diff_u,
                "g_hi": h["g_hi"],
                "g_lo": h["g_lo"],
                "val_hi": round(h["val_hi"], 4),
                "val_lo": round(h["val_lo"], 4),
                "n_hi": h["n_hi"],
                "n_lo": h["n_lo"],
                "paired_jump": h["paired_jump"],
                "hit_pairs": h["hit_pairs"],
                "total_pairs": h["total_pairs"],
                "persistence_ratio": h["persistence_ratio"],
                "group_stats": h["group_stats"],
            }
        )

    # 收集实体白名单字段
    distinct_slots = sorted({int(pr["slot_in_frame"]) for pr in parsed_rows if pr["slot_in_frame"] is not None})
    distinct_syms = sorted({int(pr["sym_pos"]) for pr in parsed_rows if pr["sym_pos"] is not None})
    distinct_res = sorted({int(pr["resourceId"]) for pr in parsed_rows if pr["resourceId"] is not None})

    return {
        "dominant_dim": dominant_dim,
        "dominant_dim_label": dom_dim_label,
        "co_splitting_dims": co_splitting_dims,
        "pairing_level": primary_hit["pairing_level"],
        "primary_metric": pm,
        "primary_unit": _clean_display_unit(_get_field_unit_safe(rt, pm, "v_l1_srs_valid")) or ("dBm" if primary_hit["is_dbm"] else ""),
        "primary_hit": primary_hit,
        "affected_metrics": affected_metrics,
        "sfn_range": sfn_range,
        "wall_range": wall_range,
        "ms_range": ms_range,
        "x_unit": x_unit,
        "series_entries": series_entries,
        "total_rows": len(parsed_rows),
        "distinct_slots": distinct_slots,
        "distinct_syms": distinct_syms,
        "sym_col_name": sym_col or "symIdx",
        "distinct_res": distinct_res,
        "scs_khz": eff_scs,
    }


# ---------------------------------------------------------------------------
# Probe 1: anchor_anomaly_window
# ---------------------------------------------------------------------------


def exec_anchor_anomaly_window(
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
    """现象定锚算子（三模检测）：自动识别单次体制阶跃变点 (SINGLE_CHANGEPOINT)、周期性帧内/时隙内结构性突变 (PERIODIC_INTRA_FRAME_MUTATION) 或全窗平稳无显著突变 (NO_SIGNIFICANT_MUTATION)。"""
    req_view = str(params.get("view") or "").strip().lower() or None
    req_metric = str(params.get("metric_col") or params.get("metric") or "").strip() or None
    where_raw = str(params.get("where_sql") or "").strip()
    direction = str(params.get("direction") or "auto").strip().lower()
    min_seg = max(2, int(params.get("min_segment_rows", 5)))

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        view, real_metric, col_types = _pick_default_view_and_metric(con, meta, req_view, req_metric)
        st = "l2_537" if "l2" in view else "l1_srs"
        eff_scs = _resolve_scs_khz_for_probe(
            rt, con, dataset_ids=dataset_ids, view=view, col_types=col_types
        )

        clean_where = validate_where_fragment(where_raw, view=view) if where_raw else "TRUE"

        # Issue 4 (V-70) & W3-D1/W3-C2 (V-72): 构造候选扫描列：
        # 1) 若未指定 req_metric（req_metric is None）：L1 先扫描全部展开的 instBfSinrGain[0..K-1] 空间流，
        #    若全部平稳（NEGLIGIBLE_DRIFT）则自动回退扫描核心 L1 指标（postSinrPerUe[0]/preSinr/srsUeNiDb/usrRsrp/taValue/cheReliaRho[0]）；
        #    避免默认只看单一平稳流（如 [2]）而在平稳段伪定锚。
        # 2) 若传入未锁定流号的向量族基名（如 instBfSinrGain / instBfSinrGain[*] / postSinrPerUe / bfgain），
        #    自动展开扫描全部 [0..K-1] 空间流并锁定真实最强变点。
        # 3) 若传入派生跨流统计列（bfgain_stream_spread_db / bfgain_min_stream_val）或未显式锁定单条索引流的 L1 标量列，
        #    当主列返回 NEGLIGIBLE_DRIFT（如 4 流同步下跌导致 spread≈0 dB）时，自动回退扫描 instBfSinrGain[0..K-1] 与 postSinrPerUe[0..K-1]；
        #    若用户显式锁定单一索引流（如 instBfSinrGain[2]）做平稳性/不变性验证，则严禁越权回退！
        def _sorted_array_family(family_prefix: str) -> list[str]:
            return sorted(
                (c for c in col_types if re.fullmatch(rf"{re.escape(family_prefix)}\[\d+\]", c, re.IGNORECASE)),
                key=lambda x: int(re.search(r"\[(\d+)\]", x).group(1)),  # type: ignore[union-attr]
            )

        primary_candidates: list[str] = [real_metric]
        fallback_candidates: list[str] = []
        if req_metric is None:
            if st == "l1_srs":
                bf_cols = _sorted_array_family("instBfSinrGain")
                if bf_cols:
                    primary_candidates = bf_cols
                seen_p = {c.lower() for c in primary_candidates}
                core_l1_fb = (
                    real_metric,
                    "postSinrPerUe[0]",
                    "preSinr",
                    "srsUeNiDb",
                    "usrRsrp",
                    "taValue",
                    "cheReliaRho[0]",
                    "bfgain_min_stream_val",
                )
                for c_raw in core_l1_fb:
                    rc = _resolve_col_name(c_raw, col_types)
                    if rc and rc.lower() not in seen_p:
                        seen_p.add(rc.lower())
                        fallback_candidates.append(rc)
            else:
                seen_p = {c.lower() for c in primary_candidates}
                for c_raw in ("se_byte_per_rb", "tb_total_bytes", "dlMcs", "tb0SchMcs", "bler_pct", "bler", "allocRbNum", "rbNum"):
                    rc = _resolve_col_name(c_raw, col_types)
                    if rc and rc.lower() not in seen_p:
                        seen_p.add(rc.lower())
                        fallback_candidates.append(rc)
        else:
            is_pinned_index = bool(re.search(r"\[\d+\]$", req_metric))
            if not is_pinned_index:
                req_family = re.sub(r"\[\*\]$", "", req_metric).strip()
                req_fam_low = req_family.lower()
                is_bfgain_agg_or_family = req_fam_low in (
                    "bfgain_stream_spread_db",
                    "bfgain_min_stream_val",
                    "bfgain",
                    "bf_gain",
                    "instbfsinrgain",
                )
                if req_fam_low in ("bfgain", "bf_gain"):
                    arr_cols = _sorted_array_family("instBfSinrGain")
                    if len(arr_cols) >= 2:
                        primary_candidates = arr_cols
                elif req_fam_low not in ("bfgain_stream_spread_db", "bfgain_min_stream_val"):
                    arr_cols = _sorted_array_family(req_family)
                    if len(arr_cols) >= 2:
                        primary_candidates = arr_cols

                # 仅当显式请求跨流聚合/BFGain 指标时才回退扫描 instBfSinrGain[0..K-1]/postSinrPerUe[0..K-1]，
                # 严禁劫持任意平稳标量 L1 指标（如 taValue / usrRsrp / srsUeNiDb / kFactor）！
                if st == "l1_srs" and is_bfgain_agg_or_family:
                    seen_fb = {c.lower() for c in primary_candidates}
                    for c_raw in (
                        *_sorted_array_family("instBfSinrGain"),
                        "bfgain_min_stream_val",
                        *_sorted_array_family("postSinrPerUe"),
                    ):
                        rc = _resolve_col_name(c_raw, col_types)
                        if rc and rc.lower() not in seen_fb:
                            seen_fb.add(rc.lower())
                            fallback_candidates.append(rc)

        ts_col = "ts_epoch_ms" if "ts_epoch_ms" in col_types else ("radio_slot" if "radio_slot" in col_types else "file_row_id")
        wall_expr = "CAST(wall_time_hms AS VARCHAR)" if "wall_time_hms" in col_types else (
            "CAST(uwTime AS VARCHAR)" if "uwTime" in col_types else "''"
        )
        radio_expr = "CAST(radio_time_label AS VARCHAR)" if "radio_time_label" in col_types else (
            "CASE WHEN frmNum IS NOT NULL THEN CONCAT('SFN ', CAST(frmNum AS VARCHAR)) ELSE '' END"
            if "frmNum" in col_types
            else "''"
        )
        cell_expr = "CAST(cell_key AS VARCHAR)" if "cell_key" in col_types else "''"
        crnti_expr = "TRY_CAST(crnti AS BIGINT)" if "crnti" in col_types else "NULL"
        ambr_expr = "CAST(ambr AS VARCHAR)" if "ambr" in col_types else "''"

        def _evaluate_candidate_metric(cand_m: str) -> dict[str, Any] | None:
            is_dbm_c = _detect_is_dbm(rt, cand_m, view, None)
            sent_c = _get_sentinels_set(rt, cand_m, view)
            pol_c = rt.catalog.get_metric_polarity_and_deadband(cand_m, source_type=st, mode="changepoint")
            if direction == "drop":
                pref_sign = -1
            elif direction == "spike":
                pref_sign = 1
            elif pol_c["better_direction"] == "HIGHER_IS_BETTER":
                pref_sign = -1
            elif pol_c["better_direction"] == "LOWER_IS_BETTER":
                pref_sign = 1
            else:
                pref_sign = 0

            mq = sql_ident(cand_m)
            tsq = sql_ident(ts_col)
            rows = con.execute(
                f"""
                SELECT TRY_CAST({tsq} AS DOUBLE), {wall_expr}, {radio_expr}, {cell_expr}, {crnti_expr}, {ambr_expr}, TRY_CAST({mq} AS DOUBLE)
                FROM {view}
                WHERE ({clean_where}) AND {mq} IS NOT NULL AND {tsq} IS NOT NULL
                ORDER BY TRY_CAST({tsq} AS DOUBLE) ASC
                """
            ).fetchall()

            ts_l: list[float] = []
            wall_l: list[str] = []
            radio_l: list[str] = []
            crnti_l: list[int | None] = []
            cell_set: set[str] = set()
            crnti_set: set[int] = set()
            ambr_set: set[str] = set()
            y_l: list[float] = []
            for r_ts, r_wall, r_rad, r_cell, r_crnti, r_ambr, r_y in rows:
                if r_ts is None or r_y is None:
                    continue
                fy = float(r_y)
                if not math.isfinite(fy) or (sent_c and fy in sent_c):
                    continue
                if is_dbm_c and not (LINEAR_POWER_MIN_DBM <= fy <= LINEAR_POWER_MAX_DBM):
                    continue
                ts_l.append(float(r_ts))
                wall_l.append(str(r_wall or "").strip())
                radio_l.append(str(r_rad or "").strip())
                if r_cell:
                    cell_set.add(str(r_cell))
                uid_val: int | None = None
                if r_crnti is not None:
                    try:
                        uid_val = int(r_crnti)
                        crnti_set.add(uid_val)
                    except (TypeError, ValueError):
                        uid_val = None
                crnti_l.append(uid_val)
                if r_ambr and str(r_ambr).strip() and str(r_ambr).upper() != "UNKNOWN":
                    ambr_set.add(str(r_ambr).strip())
                y_l.append(fy)

            if len(y_l) < 4:
                return None
            cp_i, cp_sc = _detect_optimal_changepoint_idx(y_l, min_seg=min_seg, preferred_sign=pref_sign)
            ref_y = y_l[:cp_i]
            anom_y = y_l[cp_i:]
            if not ref_y or not anom_y:
                return None
            vb_c, p50_b = _summarize_group(ref_y, is_dbm=is_dbm_c)
            va_c, p50_a = _summarize_group(anom_y, is_dbm=is_dbm_c)
            cd_c = _fast_cliffs_delta(ref_y, anom_y)
            ev_c = rt.catalog.evaluate_metric_shift(cand_m, vb_c, va_c, cliffs_delta=cd_c, source_type=st, mode="changepoint")
            ev_v = str(ev_c.get("verdict") or "NEGLIGIBLE_DRIFT")
            v_tier = 2 if ev_v == "DEGRADED" else (1 if ev_v in ("IMPROVED", "NEUTRAL_STATE_SHIFT") else 0)
            ev_db = float(ev_c.get("deadband") or 0.0)
            ev_rel = bool(ev_c.get("relative_deadband"))
            eff_d = (abs(va_c - vb_c) / max(abs(vb_c), 1e-9)) if ev_rel else abs(va_c - vb_c)
            norm_mag = (eff_d / ev_db) if ev_db > 0.0 else abs(va_c - vb_c)
            cand_rank = (v_tier, round(norm_mag, 6), abs(va_c - vb_c), cp_sc)

            # V-72 (J4 多用户单 UE 变点防稀释): 当数据含 2..16 个独立 CRNTI 时，逐 CRNTI 执行变点扫描；
            # 若汇总 1D 序列被平稳 UE 稀释/掩盖了单一 UE 的断崖跳变，自动提升该单 UE 变点并保留全量 per_crnti_anomalies。
            all_crntis_sorted = sorted(crnti_set)
            per_crnti_anomalies: list[dict[str, Any]] = []
            per_crnti_series: list[tuple[str, str, list[float], list[float]]] = []
            per_crnti_promoted = False
            eff_crntis = all_crntis_sorted[:8]

            if 2 <= len(all_crntis_sorted) <= 16:
                by_ue: dict[int, tuple[list[float], list[str], list[str], list[float]]] = {}
                for _ts, _w, _rad, _uid, _y in zip(ts_l, wall_l, radio_l, crnti_l, y_l):
                    if _uid is None:
                        continue
                    b_u = by_ue.setdefault(_uid, ([], [], [], []))
                    b_u[0].append(_ts)
                    b_u[1].append(_w)
                    b_u[2].append(_rad)
                    b_u[3].append(_y)

                ue_scan_all: list[dict[str, Any]] = []
                for uid in all_crntis_sorted:
                    if uid not in by_ue:
                        continue
                    u_ts, u_wall, u_rad, u_y = by_ue[uid]
                    if len(u_ts) >= 2 and len(per_crnti_series) < 8:
                        per_crnti_series.append((f"crnti_{uid}_{cand_m}", f"CRNTI={uid}", u_ts, u_y))
                    if len(u_y) < 4:
                        continue
                    u_cp, u_sc = _detect_optimal_changepoint_idx(u_y, min_seg=min_seg, preferred_sign=pref_sign)
                    u_ref_y = u_y[:u_cp]
                    u_anom_y = u_y[u_cp:]
                    if not u_ref_y or not u_anom_y:
                        continue
                    u_vb, u_p50_b = _summarize_group(u_ref_y, is_dbm=is_dbm_c)
                    u_va, u_p50_a = _summarize_group(u_anom_y, is_dbm=is_dbm_c)
                    u_cd = _fast_cliffs_delta(u_ref_y, u_anom_y)
                    u_ev = rt.catalog.evaluate_metric_shift(
                        cand_m, u_vb, u_va, cliffs_delta=u_cd, source_type=st, mode="changepoint"
                    )
                    u_v = str(u_ev.get("verdict") or "NEGLIGIBLE_DRIFT")
                    u_tier = 2 if u_v == "DEGRADED" else (1 if u_v in ("IMPROVED", "NEUTRAL_STATE_SHIFT") else 0)
                    u_db = float(u_ev.get("deadband") or 0.0)
                    u_rel = bool(u_ev.get("relative_deadband"))
                    u_eff_d = (abs(u_va - u_vb) / max(abs(u_vb), 1e-9)) if u_rel else abs(u_va - u_vb)
                    u_norm = (u_eff_d / u_db) if u_db > 0.0 else abs(u_va - u_vb)
                    u_rank = (u_tier, round(u_norm, 6), abs(u_va - u_vb), u_sc)
                    u_t0_ts = float(u_ts[u_cp])
                    u_t0_wall = (u_wall[u_cp] or None) or _utc_hms_from_epoch_ms(u_t0_ts)
                    u_t0_rad = u_rad[u_cp] or None
                    u_ref_w = (u_wall[0], u_wall[max(0, u_cp - 1)]) if (u_wall[0] and u_wall[max(0, u_cp - 1)]) else None
                    u_anom_w = (u_wall[u_cp], u_wall[-1]) if (u_wall[u_cp] and u_wall[-1]) else None
                    ue_scan_all.append(
                        {
                            "crnti": uid,
                            "metric": cand_m,
                            "verdict": u_v,
                            "norm_mag": u_norm,
                            "rank": u_rank,
                            "t0_ts_ms": u_t0_ts,
                            "t0_wall_hms": u_t0_wall,
                            "t0_sfn_slot": u_t0_rad,
                            "ref_wall_range": list(u_ref_w) if u_ref_w else None,
                            "anom_wall_range": list(u_anom_w) if u_anom_w else None,
                            "val_before": round(u_vb, 4),
                            "val_after": round(u_va, 4),
                            "delta": round(u_va - u_vb, 4),
                            "abs_delta": round(abs(u_va - u_vb), 4),
                            "cliffs_delta": round(u_cd, 4),
                            "n_ref": len(u_ref_y),
                            "n_anom": len(u_anom_y),
                            "_raw": {
                                "ts_list": u_ts,
                                "wall_list": u_wall,
                                "radio_list": u_rad,
                                "y_list": u_y,
                                "cp_idx": u_cp,
                                "cp_score": u_sc,
                                "ref_y": u_ref_y,
                                "anom_y": u_anom_y,
                                "val_before": u_vb,
                                "val_after": u_va,
                                "p50_before": u_p50_b,
                                "p50_after": u_p50_a,
                                "cliffs_delta": u_cd,
                                "shift_eval": u_ev,
                            },
                        }
                    )

                anom_ues = sorted(
                    [u for u in ue_scan_all if u["verdict"] != "NEGLIGIBLE_DRIFT"],
                    key=lambda x: x["rank"],
                    reverse=True,
                )
                for u in anom_ues:
                    per_crnti_anomalies.append(
                        {k: v for k, v in u.items() if k not in ("_raw", "rank", "norm_mag")}
                    )

                if anom_ues:
                    best_ue = anom_ues[0]
                    pooled_missed = ev_v == "NEGLIGIBLE_DRIFT"
                    has_flat_peer = any(
                        u_item["crnti"] != best_ue["crnti"]
                        and (
                            u_item["verdict"] == "NEGLIGIBLE_DRIFT"
                            or abs(u_item["delta"]) < 0.4 * max(abs(best_ue["delta"]), 1e-9)
                        )
                        for u_item in ue_scan_all
                    )
                    pooled_masked = (
                        best_ue["verdict"] == "DEGRADED"
                        and has_flat_peer
                        and (
                            best_ue["norm_mag"] > norm_mag * 1.20
                            or abs(best_ue["delta"]) > abs(va_c - vb_c) * 1.20
                            or abs(best_ue["cliffs_delta"]) > abs(cd_c) + 0.15
                        )
                    )
                    if pooled_missed or pooled_masked:
                        raw_u = best_ue["_raw"]
                        ts_l = raw_u["ts_list"]
                        wall_l = raw_u["wall_list"]
                        radio_l = raw_u["radio_list"]
                        y_l = raw_u["y_list"]
                        cp_i = raw_u["cp_idx"]
                        cp_sc = raw_u["cp_score"]
                        ref_y = raw_u["ref_y"]
                        anom_y = raw_u["anom_y"]
                        vb_c = raw_u["val_before"]
                        va_c = raw_u["val_after"]
                        p50_b = raw_u["p50_before"]
                        p50_a = raw_u["p50_after"]
                        cd_c = raw_u["cliffs_delta"]
                        ev_c = raw_u["shift_eval"]
                        cand_rank = best_ue["rank"]
                        eff_crntis = [int(best_ue["crnti"])]
                        per_crnti_promoted = True

            return {
                "rank": cand_rank,
                "metric": cand_m,
                "is_dbm": is_dbm_c,
                "ts_list": ts_l,
                "wall_list": wall_l,
                "radio_list": radio_l,
                "cell_keys": sorted(cell_set)[:8],
                "crntis": eff_crntis,
                "all_crntis": all_crntis_sorted[:16],
                "ambrs": sorted(ambr_set)[:8],
                "y_list": y_l,
                "cp_idx": cp_i,
                "cp_score": cp_sc,
                "ref_y": ref_y,
                "anom_y": anom_y,
                "val_before": vb_c,
                "val_after": va_c,
                "p50_before": p50_b,
                "p50_after": p50_a,
                "cliffs_delta": cd_c,
                "shift_eval": ev_c,
                "per_crnti_anomalies": per_crnti_anomalies,
                "per_crnti_series": per_crnti_series,
                "per_crnti_promoted": per_crnti_promoted,
            }

        best_bundle: dict[str, Any] | None = None
        for cand_m in primary_candidates:
            b = _evaluate_candidate_metric(cand_m)
            if b is not None and (best_bundle is None or b["rank"] > best_bundle["rank"]):
                best_bundle = b

        if fallback_candidates and (best_bundle is None or best_bundle["shift_eval"]["verdict"] == "NEGLIGIBLE_DRIFT"):
            for cand_m in fallback_candidates:
                b = _evaluate_candidate_metric(cand_m)
                if b is None:
                    continue
                if best_bundle is None:
                    best_bundle = b
                elif b["shift_eval"]["verdict"] != "NEGLIGIBLE_DRIFT" and b["rank"] > best_bundle["rank"]:
                    best_bundle = b

        if best_bundle is None:
            raise ValueError(f"anchor_anomaly_window 在视图 {view} 中未找到足够有效样本（metric={real_metric}）")

        m_best = best_bundle["metric"]
        ts_list = best_bundle["ts_list"]
        wall_list = best_bundle["wall_list"]
        radio_list = best_bundle["radio_list"]
        cp_idx = best_bundle["cp_idx"]
        t0_ms = ts_list[cp_idx]
        t0_wall = wall_list[cp_idx] or None
        t0_rad = radio_list[cp_idx] or None
        ref_w_start = wall_list[0] or ""
        ref_w_end = wall_list[max(0, cp_idx - 1)] or ""
        anom_w_start = wall_list[cp_idx] or ""
        anom_w_end = wall_list[-1] or ""

        anchor = ContrastAnchor(
            anchor_id=f"anc_{digest[:8]}",
            cell_keys=best_bundle["cell_keys"],
            crntis=best_bundle["crntis"],
            ambrs=best_bundle["ambrs"],
            ref_ts_ms=(float(ts_list[0]), float(ts_list[max(0, cp_idx - 1)])),
            anom_ts_ms=(float(t0_ms), float(ts_list[-1])),
            changepoint_ts_ms=float(t0_ms),
            changepoint_wall_hms=t0_wall,
            changepoint_sfn_slot=t0_rad,
            ref_wall_range=(ref_w_start, ref_w_end) if (ref_w_start and ref_w_end) else None,
            anom_wall_range=(anom_w_start, anom_w_end) if (anom_w_start and anom_w_end) else None,
            trigger_metric=m_best,
        )

        # ── 决策3方案A：细粒度周期性帧内/时隙内结构性突变双模扫描 ────────────
        periodic_res = _scan_periodic_intra_frame_mutation(
            rt,
            con,
            where_raw=where_raw,
            requested_metric=req_metric or m_best,
            anchor=anchor,
            pooled_n_ref=len(best_bundle["ref_y"]),
            pooled_n_anom=len(best_bundle["anom_y"]),
            pooled_delta=(best_bundle["val_after"] - best_bundle["val_before"]),
            pooled_cliffs_delta=best_bundle["cliffs_delta"],
            source_view=view,
            dataset_ids=dataset_ids,
            scs_khz=eff_scs,
        )
        if periodic_res is not None:
            dom_dim = periodic_res["dominant_dim"]
            dom_lbl = periodic_res["dominant_dim_label"]
            co_dims = periodic_res["co_splitting_dims"]
            pairing_lvl = periodic_res["pairing_level"]
            pairing_zh = "时隙内" if pairing_lvl == "intra_slot" else "帧内"
            pm = periodic_res["primary_metric"]
            pm_unit = periodic_res["primary_unit"]
            pm_diff_unit = "dB" if pm_unit.lower() == "dbm" else pm_unit
            pm_zh = rt.catalog.get_semantic_card(pm, "l1_srs").get("zh_name") or pm
            ph = periodic_res["primary_hit"]
            sfn_rng = periodic_res["sfn_range"]
            ms_rng = periodic_res["ms_range"]
            wall_rng = periodic_res["wall_range"]

            # 覆盖 anchor 为全窗口元信息（不伪造尾部 N=5 单变点，且 changepoint_wall_hms / changepoint_sfn_slot 必须置 None！）
            sfn_span_txt = f"SFN {sfn_rng[0]}~{sfn_rng[1]}" if sfn_rng else (t0_rad or "")
            periodic_anchor = ContrastAnchor(
                anchor_id=f"anc_{digest[:8]}",
                cell_keys=best_bundle["cell_keys"],
                crntis=best_bundle["crntis"],
                ambrs=best_bundle["ambrs"],
                ref_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                anom_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                changepoint_ts_ms=None,
                changepoint_wall_hms=None,
                changepoint_sfn_slot=None,
                ref_wall_range=wall_rng,
                anom_wall_range=wall_rng,
                trigger_metric=pm,
            )

            p_chart = _emit_periodic_mutation_chart(
                rt,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                metric_name=pm,
                unit=pm_unit,
                dominant_dim=dom_dim,
                dominant_dim_label=dom_lbl,
                pairing_level=pairing_lvl,
                series_entries=periodic_res["series_entries"],
                sfn_range=sfn_rng,
                ms_range=ms_rng,
                paired_count=ph["hit_pairs"],
                total_pairs=ph["total_pairs"],
                persistence_ratio=ph["persistence_ratio"],
                digest=digest,
                x_unit=periodic_res["x_unit"],
                scs_khz=periodic_res.get("scs_khz") or eff_scs,
            )
            emitted_p_charts = [p_chart] if p_chart is not None else []
            child_refs, child_ids = _pack_child_chart_refs(emitted_p_charts)

            p_total_rows = int(periodic_res["total_rows"])
            p_claims: dict[str, ClaimableMetric] = {
                "periodic.total_rows": _make_claim(
                    path="periodic.total_rows",
                    value=p_total_rows,
                    unit="条",
                    label=f"周期性{pairing_zh}突变扫描全窗总样本数",
                    digest=digest,
                    sample_size=p_total_rows,
                    coverage_status=cov_status,
                ),
            }
            for am in periodic_res["affected_metrics"]:
                mc = am["metric"]
                zh_m = am["zh_name"]
                u_m = am["unit"]
                du_m = am["diff_unit"]
                p_claims[f"periodic.{mc}.val_hi"] = _make_claim(
                    path=f"periodic.{mc}.val_hi",
                    value=am["val_hi"],
                    unit=u_m,
                    label=f"{zh_m} 高值组 ({dom_dim}={am['g_hi']}) 中心值",
                    digest=digest,
                    sample_size=am["n_hi"],
                    coverage_status=cov_status,
                )
                p_claims[f"periodic.{mc}.val_lo"] = _make_claim(
                    path=f"periodic.{mc}.val_lo",
                    value=am["val_lo"],
                    unit=u_m,
                    label=f"{zh_m} 低值组 ({dom_dim}={am['g_lo']}) 中心值",
                    digest=digest,
                    sample_size=am["n_lo"],
                    coverage_status=cov_status,
                )
                p_claims[f"periodic.{mc}.paired_jump"] = _make_claim(
                    path=f"periodic.{mc}.paired_jump",
                    value=am["paired_jump"],
                    unit=du_m,
                    label=f"{zh_m} {pairing_zh}配对跳变幅度 ({dom_dim}={am['g_hi']} vs {am['g_lo']})",
                    digest=digest,
                    sample_size=am["total_pairs"],
                    coverage_status=cov_status,
                )
                p_claims[f"periodic.{mc}.persistence_pct"] = _make_claim(
                    path=f"periodic.{mc}.persistence_pct",
                    value=round(am["persistence_ratio"] * 100.0, 2),
                    unit="%",
                    label=f"{zh_m} {pairing_zh}突变持续命中率 ({am['hit_pairs']}/{am['total_pairs']})",
                    digest=digest,
                    sample_size=am["total_pairs"],
                    coverage_status=cov_status,
                )

            p_wl = _build_probe_entity_whitelist(
                periodic_anchor,
                resource_ids=periodic_res["distinct_res"],
            )
            if sfn_rng:
                p_wl["frmNum"] = sorted({sfn_rng[0], sfn_rng[1]})
            if periodic_res["distinct_slots"]:
                p_wl["slot_in_frame"] = periodic_res["distinct_slots"]
                p_wl["radio_slot"] = periodic_res["distinct_slots"]
            if periodic_res["distinct_syms"]:
                p_wl[periodic_res["sym_col_name"]] = periodic_res["distinct_syms"]
                p_wl["symIdx"] = periodic_res["distinct_syms"]

            co_txt = f"（与 {', '.join(co_dims)} 同步分裂）" if co_dims else ""
            aff_brief = "；".join(
                f"{am['metric']}: {dom_dim}={am['g_hi']}({am['val_hi']:.2f}{am['unit']}) vs {dom_dim}={am['g_lo']}({am['val_lo']:.2f}{am['unit']}), Δ={am['paired_jump']:.2f}{am['diff_unit']}"
                for am in periodic_res["affected_metrics"][:4]
            )
            hl_p = (
                f"检测到周期性{pairing_zh}结构性突变（PERIODIC_INTRA_FRAME_MUTATION，非单次阶跃变点）："
                f"主突变维度 {dom_lbl}{co_txt}，覆盖 {sfn_span_txt or '全窗'}（共 {p_total_rows} 条样本），"
                f"配对持续性 {ph['hit_pairs']}/{ph['total_pairs']} ({ph['persistence_ratio'] * 100.0:.1f}%)。"
                f"关键指标分裂：{aff_brief}。"
            )
            periodic_payload = {
                "dominant_dim": dom_dim,
                "dominant_dim_label": dom_lbl,
                "co_splitting_dims": co_dims,
                "pairing_level": pairing_lvl,
                "primary_metric": pm,
                "primary_unit": pm_unit,
                "sfn_range": list(sfn_rng) if sfn_rng else None,
                "wall_range": list(wall_rng) if wall_rng else None,
                "ms_range": list(ms_rng) if ms_rng else None,
                "g_hi": ph["g_hi"],
                "g_lo": ph["g_lo"],
                "val_hi": round(ph["val_hi"], 4),
                "val_lo": round(ph["val_lo"], 4),
                "paired_jump": ph["paired_jump"],
                "hit_pairs": ph["hit_pairs"],
                "total_pairs": ph["total_pairs"],
                "total_rows": p_total_rows,
                "persistence_ratio": ph["persistence_ratio"],
                "group_stats": ph["group_stats"],
                "affected_metrics": periodic_res["affected_metrics"],
            }
            summary_p = {
                "op": "anchor_anomaly_window",
                "mutation_regime": "PERIODIC_INTRA_FRAME_MUTATION",
                "view": "v_l1_srs_valid",
                "requested_view": view,
                "metric": pm,
                "unit": pm_unit,
                "diff_unit": pm_diff_unit,
                "anchor": periodic_anchor.model_dump(),
                "periodic_mutation": periodic_payload,
                "queried_entity_whitelist": p_wl,
                "n_ref": ph["n_lo"],
                "n_anom": ph["n_hi"],
                "total_rows": p_total_rows,
                "val_before": round(ph["val_lo"], 4),
                "val_after": round(ph["val_hi"], 4),
                "delta": round(ph["paired_jump"], 4),
                "cliffs_delta": round(ph["persistence_ratio"], 4),
                "shift_eval": {
                    "verdict": "PERIODIC_MUTATION",
                    "detail": f"{pairing_zh}周期性结构突变 ({dom_dim}={ph['g_hi']} vs {ph['g_lo']})",
                },
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            }
            return rt.register_artifact(
                tool_name="stat_tool",
                op="anchor_anomaly_window",
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                grain=DrillLevel.RESOURCE,
                coverage_status=cov_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="anchor_anomaly_window",
                    dataset_ids=dataset_ids,
                    metrics=[pm],
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    drill_level=DrillLevel.RESOURCE,
                    scope=scope,
                ),
                row_count=p_total_rows,
                brief_highlights=hl_p,
                summary_dict=summary_p,
                claimable_metrics=p_claims,
                limitations=limitations,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        unit = _clean_display_unit(_get_field_unit_safe(rt, m_best, view)) or ("dBm" if best_bundle["is_dbm"] else "")
        diff_unit = "dB" if unit.lower() == "dbm" else unit
        zh = rt.catalog.get_semantic_card(m_best, st).get("zh_name") or m_best
        vb = best_bundle["val_before"]
        va = best_bundle["val_after"]
        delta = va - vb
        n_ref = len(best_bundle["ref_y"])
        n_anom = len(best_bundle["anom_y"])
        n_tot = n_ref + n_anom

        # ── Issue 2 (V-70): 第 3 种体制 NO_SIGNIFICANT_MUTATION（阴性对照 / 全窗平稳无显著突变）──
        ev_best = best_bundle["shift_eval"]
        ev_db = float(ev_best.get("deadband") or 0.0)
        ev_rel = bool(ev_best.get("relative_deadband"))
        eff_mag = (abs(delta) / max(abs(vb), 1e-9)) if ev_rel else abs(delta)
        exceeds_deadband = (eff_mag >= ev_db) if ev_db > 0.0 else (abs(delta) > 1e-12)
        below_half_deadband = ev_db > 0.0 and eff_mag < 0.5 * ev_db
        is_edge_split_nm = min(n_ref, n_anom) <= max(10, int(0.08 * n_tot))
        is_no_significant_mutation = (
            ev_best.get("verdict") == "NEGLIGIBLE_DRIFT"
            and not exceeds_deadband
            and (abs(float(best_bundle["cliffs_delta"])) < 0.45 or below_half_deadband or is_edge_split_nm)
        )

        if is_no_significant_mutation:
            full_wall_range = (wall_list[0], wall_list[-1]) if (wall_list and wall_list[0] and wall_list[-1]) else None
            no_mut_anchor = ContrastAnchor(
                anchor_id=f"anc_{digest[:8]}",
                cell_keys=best_bundle["cell_keys"],
                crntis=best_bundle["crntis"],
                ambrs=best_bundle["ambrs"],
                ref_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                anom_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                changepoint_ts_ms=None,
                changepoint_wall_hms=None,
                changepoint_sfn_slot=None,
                ref_wall_range=full_wall_range,
                anom_wall_range=full_wall_range,
                trigger_metric=m_best,
            )
            chart_art = _emit_anchor_chart(
                rt,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                metric_name=m_best,
                unit=unit,
                xs_wall=[w or f"#{i}" for i, w in enumerate(wall_list)],
                ys=best_bundle["y_list"],
                anchor=no_mut_anchor,
                digest=digest,
                xs_ts_ms=ts_list,
                no_mutation=True,
                delta_val=delta,
                diff_unit=diff_unit,
                scs_khz=eff_scs,
            )
            emitted_nm_charts: list[ToolArtifact] = [chart_art] if chart_art is not None else []
            child_refs, child_ids = _pack_child_chart_refs(emitted_nm_charts)

            overall_val, _ = _summarize_group(best_bundle["y_list"], is_dbm=best_bundle["is_dbm"])
            is_short_nm = ts_col == "ts_epoch_ms" and bool(ts_list) and (max(ts_list) - min(ts_list)) < 5000.0
            if ts_col == "ts_epoch_ms" and ts_list and (is_short_nm or not full_wall_range or full_wall_range[0] == full_wall_range[1]):
                span_lbl = f"{_fmt_epoch_ms_hms(min(ts_list))}~{_fmt_epoch_ms_hms(max(ts_list))}"
            elif full_wall_range:
                span_lbl = f"{full_wall_range[0]}~{full_wall_range[1]}"
            else:
                span_lbl = "全窗"

            ref_lbl_nm = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "前段"
            anom_lbl_nm = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "后段"
            nm_claims: dict[str, ClaimableMetric] = {
                f"anchor.{m_best}.overall_val": _make_claim(
                    path=f"anchor.{m_best}.overall_val",
                    value=round(overall_val, 4),
                    unit=unit,
                    label=f"{zh} 全窗平稳中心值 ({span_lbl})",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.ref_val": _make_claim(
                    path=f"anchor.{m_best}.ref_val",
                    value=round(vb, 4),
                    unit=unit,
                    label=f"{zh} 前段基线窗均值/P50 ({ref_lbl_nm})",
                    digest=digest,
                    sample_size=n_ref,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.anom_val": _make_claim(
                    path=f"anchor.{m_best}.anom_val",
                    value=round(va, 4),
                    unit=unit,
                    label=f"{zh} 后段对比窗均值/P50 ({anom_lbl_nm})",
                    digest=digest,
                    sample_size=n_anom,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.delta": _make_claim(
                    path=f"anchor.{m_best}.delta",
                    value=round(delta, 4),
                    unit=diff_unit,
                    label=f"{zh} 全窗最大分段差值 (未超工程死区)",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.abs_delta": _make_claim(
                    path=f"anchor.{m_best}.abs_delta",
                    value=round(abs(delta), 4),
                    unit=diff_unit,
                    label=f"{zh} 全窗最大绝对波动幅度 (未超工程死区)",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.cliffs_delta": _make_claim(
                    path=f"anchor.{m_best}.cliffs_delta",
                    value=round(best_bundle["cliffs_delta"], 4),
                    unit="",
                    label=f"{zh} Cliff's delta 效应量",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
            }

            nm_wl = _build_probe_entity_whitelist(
                no_mut_anchor, extra_crntis=best_bundle.get("all_crntis")
            )
            sfn_nums_nm: list[int] = []
            for rl in (radio_list[0] if radio_list else "", radio_list[-1] if radio_list else ""):
                m_sfn_nm = re.search(r"SFN\s*(\d+)", str(rl or ""), re.IGNORECASE)
                if m_sfn_nm:
                    sfn_nums_nm.append(int(m_sfn_nm.group(1)))
            if sfn_nums_nm:
                nm_wl["frmNum"] = sorted(set(sfn_nums_nm))

            hl_nm = (
                f"经单变点及周期性帧内/时隙内双模扫描，全窗平稳无显著突变"
                f"（NO_SIGNIFICANT_MUTATION / NEGLIGIBLE_DRIFT，{zh}({m_best}) 全窗={overall_val:.2f}{unit}，"
                f"W_ref={vb:.2f}{unit} (n={n_ref}) → W_anom={va:.2f}{unit} (n={n_anom})，"
                f"Δ={delta:+.2f}{diff_unit}，Cliff's δ={best_bundle['cliffs_delta']:+.3f}，未超工程死区）。"
            )
            summary_nm = {
                "op": "anchor_anomaly_window",
                "mutation_regime": "NO_SIGNIFICANT_MUTATION",
                "view": view,
                "metric": m_best,
                "unit": unit,
                "diff_unit": diff_unit,
                "anchor": no_mut_anchor.model_dump(),
                "queried_entity_whitelist": nm_wl,
                "n_ref": n_ref,
                "n_anom": n_anom,
                "overall_val": round(overall_val, 4),
                "val_before": round(vb, 4),
                "val_after": round(va, 4),
                "delta": round(delta, 4),
                "cliffs_delta": round(best_bundle["cliffs_delta"], 4),
                "shift_eval": ev_best,
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            }
            return rt.register_artifact(
                tool_name="stat_tool",
                op="anchor_anomaly_window",
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                grain=DrillLevel.CELL,
                coverage_status=cov_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="anchor_anomaly_window",
                    dataset_ids=dataset_ids,
                    metrics=[m_best],
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    drill_level=DrillLevel.CELL,
                    scope=scope,
                ),
                row_count=n_tot,
                brief_highlights=hl_nm,
                summary_dict=summary_nm,
                claimable_metrics=nm_claims,
                limitations=limitations,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        chart_art = _emit_anchor_chart(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            metric_name=m_best,
            unit=unit,
            xs_wall=[w or f"#{i}" for i, w in enumerate(wall_list)],
            ys=best_bundle["y_list"],
            anchor=anchor,
            digest=digest,
            xs_ts_ms=ts_list,
            scs_khz=eff_scs,
        )
        emitted_charts: list[ToolArtifact] = [chart_art] if chart_art is not None else []

        # V-72 (J4 多用户): 若检测到逐 CRNTI 异常且存在 ≥2 个 CRNTI 曲线，补发分 CRNTI 多曲线时序对比图
        per_crnti_anoms: list[dict[str, Any]] = list(best_bundle.get("per_crnti_anomalies") or [])
        per_crnti_series: list[tuple[str, str, list[float], list[float]]] = list(best_bundle.get("per_crnti_series") or [])
        if per_crnti_anoms and len(per_crnti_series) >= 2:
            x_unit_ue: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
            t0_sfx_ue = f"（t0={t0_wall}）" if t0_wall else ""
            ue_chart = _emit_multi_series_anchor_chart(
                rt,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                op_tag=f"anchor_{m_best}_by_crnti",
                title=f"分 CRNTI {zh} ({m_best}) 变点对比时序图{t0_sfx_ue}",
                y_axis_name=zh,
                unit=unit,
                series_entries=per_crnti_series,
                anchor=anchor,
                digest=digest,
                metrics=[m_best],
                x_unit=x_unit_ue,
                drill_level=DrillLevel.SEGMENT,
                scs_khz=eff_scs,
            )
            if ue_chart is not None:
                emitted_charts.append(ue_chart)

        # V-68: 针对 bfgain*/instBfSinrGain* 自动补发 4-stream 多曲线时序散点图；
        # 针对 usrRsrp/srsUeNiDb/preSinr 自动补发分 resourceId 着色多曲线时序散点图
        m_low = m_best.lower()
        req_m_low = (req_metric or "").lower()
        is_bf_metric = any(tok in m_low or tok in req_m_low for tok in ("bfgain", "instbfsinrgain"))
        res_base_metric: str | None = None
        for cand_base in ("usrRsrp", "srsUeNiDb", "preSinr"):
            cl = cand_base.lower()
            if m_low == cl or m_low.startswith(cl + "_") or req_m_low == cl or req_m_low.startswith(cl + "_"):
                res_base_metric = cand_base
                break

        if is_bf_metric:
            bf_view = view
            bf_cols = col_types
            bf_where = clean_where
            if not any(re.fullmatch(r"instBfSinrGain\[\d+\]", c, re.IGNORECASE) for c in bf_cols):
                if _view_exists(con, "v_l1_srs_valid"):
                    bf_view = "v_l1_srs_valid"
                    bf_cols = _describe_view_cols(con, bf_view)
                    bf_where = _resolve_compatible_where_for_view(
                        con, where_raw=where_raw, target_view=bf_view, target_cols=bf_cols, anchor=anchor
                    )
            bf_multi_art = _query_and_emit_bfgain_streams_chart(
                rt,
                con,
                view=bf_view,
                col_types=bf_cols,
                where_sql=bf_where,
                anchor=anchor,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                digest=digest,
                op_tag="anchor_bfgain_streams",
                scs_khz=eff_scs,
            )
            if bf_multi_art is not None:
                emitted_charts.append(bf_multi_art)
        elif res_base_metric is not None:
            res_view = view
            res_cols = col_types
            res_where = clean_where
            if not (_resolve_col_name("resourceId", res_cols) and _resolve_col_name(res_base_metric, res_cols)):
                if _view_exists(con, "v_l1_srs_valid"):
                    res_view = "v_l1_srs_valid"
                    res_cols = _describe_view_cols(con, res_view)
                    res_where = _resolve_compatible_where_for_view(
                        con, where_raw=where_raw, target_view=res_view, target_cols=res_cols, anchor=anchor
                    )
            res_multi_art = _query_and_emit_resource_metric_chart(
                rt,
                con,
                view=res_view,
                col_types=res_cols,
                metric_col=res_base_metric,
                where_sql=res_where,
                anchor=anchor,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                digest=digest,
                op_tag=f"anchor_{res_base_metric}_by_resource",
                scs_khz=eff_scs,
            )
            if res_multi_art is not None:
                emitted_charts.append(res_multi_art)

        child_refs, child_ids = _pack_child_chart_refs(emitted_charts)

        ref_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "W_ref"
        anom_lbl = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "W_anom"
        claims: dict[str, ClaimableMetric] = {
            f"anchor.{m_best}.ref_val": _make_claim(
                path=f"anchor.{m_best}.ref_val",
                value=round(vb, 4),
                unit=unit,
                label=f"{zh} 正常基线窗均值/P50 ({ref_lbl})",
                digest=digest,
                sample_size=n_ref,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.anom_val": _make_claim(
                path=f"anchor.{m_best}.anom_val",
                value=round(va, 4),
                unit=unit,
                label=f"{zh} 异常劣化窗均值/P50 ({anom_lbl})",
                digest=digest,
                sample_size=n_anom,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.delta": _make_claim(
                path=f"anchor.{m_best}.delta",
                value=round(delta, 4),
                unit=diff_unit,
                label=f"{zh} 变点前后差值 (W_anom - W_ref)",
                digest=digest,
                sample_size=n_tot,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.abs_delta": _make_claim(
                path=f"anchor.{m_best}.abs_delta",
                value=round(abs(delta), 4),
                unit=diff_unit,
                label=f"{zh} 变点前后绝对变化幅度",
                digest=digest,
                sample_size=n_tot,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.cliffs_delta": _make_claim(
                path=f"anchor.{m_best}.cliffs_delta",
                value=round(best_bundle["cliffs_delta"], 4),
                unit="",
                label=f"{zh} Cliff's delta 效应量",
                digest=digest,
                sample_size=n_tot,
                coverage_status=cov_status,
            ),
        }

        for u_anom in per_crnti_anoms[:4]:
            uid = int(u_anom["crnti"])
            u_t0 = u_anom.get("t0_wall_hms") or "N/A"
            u_n_ref = int(u_anom["n_ref"])
            u_n_anom = int(u_anom["n_anom"])
            u_n_tot = u_n_ref + u_n_anom
            if len(claims) + 4 <= _MAX_PROBE_CLAIMS:
                claims[f"anchor.crnti_{uid}.{m_best}.ref_val"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.ref_val",
                    value=u_anom["val_before"],
                    unit=unit,
                    label=f"CRNTI={uid} {zh} 正常基线窗均值/P50 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_ref,
                    coverage_status=cov_status,
                )
                claims[f"anchor.crnti_{uid}.{m_best}.anom_val"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.anom_val",
                    value=u_anom["val_after"],
                    unit=unit,
                    label=f"CRNTI={uid} {zh} 异常劣化窗均值/P50 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_anom,
                    coverage_status=cov_status,
                )
                claims[f"anchor.crnti_{uid}.{m_best}.delta"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.delta",
                    value=u_anom["delta"],
                    unit=diff_unit,
                    label=f"CRNTI={uid} {zh} 变点前后差值 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_tot,
                    coverage_status=cov_status,
                )
                claims[f"anchor.crnti_{uid}.{m_best}.abs_delta"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.abs_delta",
                    value=u_anom["abs_delta"],
                    unit=diff_unit,
                    label=f"CRNTI={uid} {zh} 变点前后绝对变化幅度 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_tot,
                    coverage_status=cov_status,
                )

        hl = (
            f"定锚 {zh}({m_best}) 变点 t0={_format_t0_desc(t0_wall, t0_rad)}："
            f"W_ref={vb:.2f}{unit} (n={n_ref}) → W_anom={va:.2f}{unit} (n={n_anom})，"
            f"Δ={delta:+.2f}{diff_unit}，Cliff's δ={best_bundle['cliffs_delta']:+.3f}，"
            f"极性裁决={best_bundle['shift_eval']['verdict']}。"
        )
        if per_crnti_anoms:
            ue_brief = "；".join(
                f"CRNTI={a['crnti']} @ t0={a.get('t0_wall_hms') or 'N/A'} "
                f"({a['val_before']:.2f}→{a['val_after']:.2f}{unit}, Δ={a['delta']:+.2f}{diff_unit})"
                for a in per_crnti_anoms[:4]
            )
            hl = f"{hl} 多用户逐 CRNTI 扫描命中：{ue_brief}。"

        extra_ue_hms = [str(a["t0_wall_hms"]) for a in per_crnti_anoms if a.get("t0_wall_hms")]
        summary: dict[str, Any] = {
            "op": "anchor_anomaly_window",
            "mutation_regime": "SINGLE_CHANGEPOINT",
            "view": view,
            "metric": m_best,
            "unit": unit,
            "diff_unit": diff_unit,
            "anchor": anchor.model_dump(),
            "queried_entity_whitelist": _build_probe_entity_whitelist(
                anchor,
                extra_crntis=best_bundle.get("all_crntis"),
                extra_wall_hms=extra_ue_hms,
            ),
            "n_ref": n_ref,
            "n_anom": n_anom,
            "val_before": round(vb, 4),
            "val_after": round(va, 4),
            "delta": round(delta, 4),
            "cliffs_delta": round(best_bundle["cliffs_delta"], 4),
            "shift_eval": best_bundle["shift_eval"],
            "child_chart_refs": child_refs,
            "child_chart_artifact_ids": child_ids,
            "chart_artifact_ids": child_ids,
        }
        if per_crnti_anoms:
            summary["per_crnti_anomalies"] = per_crnti_anoms
            summary["per_crnti_promoted"] = bool(best_bundle.get("per_crnti_promoted"))
        if req_metric is not None and m_best.lower() != real_metric.lower():
            summary["requested_metric"] = req_metric
            summary["fallback_from_requested_metric"] = True
        return rt.register_artifact(
            tool_name="stat_tool",
            op="anchor_anomaly_window",
            evidence_type=EvidenceType.CHANGEPOINT_SCAN,
            grain=DrillLevel.CELL,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="anchor_anomaly_window",
                dataset_ids=dataset_ids,
                metrics=[m_best],
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                drill_level=DrillLevel.CELL,
                scope=scope,
            ),
            row_count=n_tot,
            brief_highlights=hl,
            summary_dict=summary,
            claimable_metrics=claims,
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )


# ---------------------------------------------------------------------------
# Probe 2: decompose_window_contrast
# ---------------------------------------------------------------------------


def _ensure_anchor_for_probe(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
) -> ContrastAnchor:
    parsed = _parse_anchor_input(params.get("anchor"))
    if parsed is not None:
        return parsed
    # 支持直接透传扁平 ref_ts_ms / anom_ts_ms
    if params.get("ref_ts_ms") and params.get("anom_ts_ms"):
        r0 = params["ref_ts_ms"]
        a0 = params["anom_ts_ms"]
        return _backfill_anchor_wall_hms(
            ContrastAnchor(
                anchor_id=str(params.get("anchor_id") or "anc_inline"),
                ref_ts_ms=(float(r0[0]), float(r0[1])),
                anom_ts_ms=(float(a0[0]), float(a0[1])),
                changepoint_ts_ms=float(params["changepoint_ts_ms"]) if params.get("changepoint_ts_ms") is not None else float(a0[0]),
                changepoint_wall_hms=params.get("changepoint_wall_hms"),
                changepoint_sfn_slot=params.get("changepoint_sfn_slot"),
                trigger_metric=params.get("metric_col") or params.get("metric"),
            )
        )
    # 自动执行一次轻量定锚
    sub_params = {
        k: v
        for k, v in params.items()
        if k in ("view", "metric_col", "metric", "where_sql", "direction", "min_segment_rows")
    }
    sub_qfp = compute_query_fingerprint({"tool": "stat_tool", "op": "anchor_anomaly_window", "ds": sorted(dataset_ids), "params": sub_params})
    anc_art = exec_anchor_anomaly_window(
        rt,
        dataset_ids=dataset_ids,
        params=sub_params,
        mounts=mounts,
        scope=scope,
        qfp=sub_qfp,
        digest=sub_qfp[:10],
        t0=time.perf_counter(),
    )
    return _backfill_anchor_wall_hms(ContrastAnchor.model_validate(anc_art.summary_dict["anchor"]))


def exec_decompose_window_contrast(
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
    """同锚点跨层与多子维无稀释拆解算子：在严格对齐的 [W_ref vs W_anom] 内同时拆解 L2 537 与 L1 SRS 全流/全资源。"""
    anchor = _ensure_anchor_for_probe(rt, dataset_ids=dataset_ids, params=params, mounts=mounts, scope=scope)
    where_raw = str(params.get("where_sql") or "").strip()
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}
    anomalous_streams: list[int] = []
    anomalous_resource_ids: list[int] = []
    intact_resource_ids: list[int] = []

    if _is_degenerate_anchor(anchor):
        diag_reason = (
            "当前锚点无有效单变点分界（changepoint_ts_ms 为空或 W_ref 与 W_anom 完全重合，"
            "属于周期性帧内/时隙内突变或全窗平稳无突变体制），已跳过退化窗口前后对比拆解以避免伪造 delta=0.0 声明与左轴伪 t0 图表。"
            "建议改用按 ueSymPos / slot_in_frame / resourceId / crnti 分组的 SQL 对比或周期性突变结论。"
        )
        limitations.append(diag_reason)
        active_sub_entities = {
            "cell_keys": list(anchor.cell_keys),
            "crntis": list(anchor.crntis),
            "anomalous_streams": [],
            "anomalous_resource_ids": [],
            "intact_resource_ids": [],
        }
        return rt.register_artifact(
            tool_name="stat_tool",
            op="decompose_window_contrast",
            evidence_type=EvidenceType.METRIC_COUPLING,
            grain=DrillLevel.RESOURCE,
            coverage_status="complete",
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="decompose_window_contrast",
                dataset_ids=dataset_ids,
                metrics=[anchor.trigger_metric or "window_contrast"],
                evidence_type=EvidenceType.METRIC_COUPLING,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=0,
            brief_highlights=diag_reason,
            summary_dict={
                "op": "decompose_window_contrast",
                "skipped_degenerate_anchor": True,
                "reason": "NO_CHANGEPOINT_ANCHOR",
                "anchor": anchor.model_dump(),
                "queried_entity_whitelist": _build_probe_entity_whitelist(anchor),
                "l2_decomposition": {},
                "l1_decomposition": {},
                "active_sub_entities": active_sub_entities,
                "child_chart_refs": [],
                "child_chart_artifact_ids": [],
                "chart_artifact_ids": [],
            },
            claimable_metrics={},
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    l2_section: dict[str, Any] = {}
    l1_section: dict[str, Any] = {}
    decomp_charts: list[ToolArtifact] = []
    total_rows = 0

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        eff_scs = _resolve_scs_khz_for_probe(rt, con, dataset_ids=dataset_ids)

        # ── Part A: L2 537 跨维拆解 ──────────────────────────────────────────
        if meta.get("has_l2") and _view_exists(con, "v_l2_537_valid"):
            l2_cols = _describe_view_cols(con, "v_l2_537_valid")
            w_l2 = _resolve_compatible_where_for_view(
                con,
                where_raw=where_raw,
                target_view="v_l2_537_valid",
                target_cols=l2_cols,
                anchor=anchor,
            )
            w_ref, w_anom = _resolve_anchor_window_filters(con, "v_l2_537_valid", l2_cols, anchor, w_l2)

            l2_metrics_map = {
                "tb_total_bytes": _resolve_col_name("tb_total_bytes", l2_cols),
                "se_byte_per_rb": _resolve_col_name("se_byte_per_rb", l2_cols),
                "allocRbNum": _resolve_col_name("allocRbNum", l2_cols) or _resolve_col_name("rbNum", l2_cols),
                "schRank": _resolve_col_name("schRank", l2_cols) or _resolve_col_name("schedRank", l2_cols),
                "suRank": _resolve_col_name("suRank", l2_cols),
                "dlMcs": _resolve_col_name("dlMcs", l2_cols) or _resolve_col_name("tb0SchMcs", l2_cols),
                "bler_pct": _resolve_col_name("bler_pct", l2_cols) or _resolve_col_name("bler", l2_cols),
            }
            wt_col = _resolve_col_name("weightTypeDlsch", l2_cols)

            l2_contrasts: list[dict[str, Any]] = []
            for canonical, real_c in l2_metrics_map.items():
                if not real_c:
                    continue
                q = sql_ident(real_c)
                ra = [float(r[0]) for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l2_537_valid WHERE ({w_l2}) AND ({w_ref}) AND {q} IS NOT NULL").fetchall() if r[0] is not None and math.isfinite(float(r[0]))]
                rb = [float(r[0]) for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l2_537_valid WHERE ({w_l2}) AND ({w_anom}) AND {q} IS NOT NULL").fetchall() if r[0] is not None and math.isfinite(float(r[0]))]
                if not ra or not rb:
                    continue
                total_rows = max(total_rows, len(ra) + len(rb))
                # 吞吐/BLER/PRB/Rank/MCS 均值更有工程物理可加性
                ma = sum(ra) / len(ra)
                mb = sum(rb) / len(rb)
                p50_a = quantile_linear(sorted(ra), 0.5)
                p50_b = quantile_linear(sorted(rb), 0.5)
                cd = _fast_cliffs_delta(ra, rb)
                ev = rt.catalog.evaluate_metric_shift(canonical, ma, mb, cliffs_delta=cd, source_type="l2_537", mode="changepoint")
                unit_c = _clean_display_unit(ev["unit"]) or _clean_display_unit(_get_field_unit_safe(rt, real_c, "v_l2_537_valid"))
                pct_val = round(((mb - ma) / abs(ma)) * 100.0, 2) if abs(ma) > 1e-9 else None
                l2_contrasts.append(
                    {
                        "metric": canonical,
                        "column": real_c,
                        "n_ref": len(ra),
                        "n_anom": len(rb),
                        "mean_ref": round(ma, 4),
                        "mean_anom": round(mb, 4),
                        "p50_ref": round(p50_a, 4),
                        "p50_anom": round(p50_b, 4),
                        "delta": round(mb - ma, 4),
                        "pct_change": pct_val,
                        "cliffs_delta": round(cd, 4),
                        "verdict": ev["verdict"],
                        "unit": unit_c,
                    }
                )
                zh = rt.catalog.get_semantic_card(canonical, "l2_537").get("zh_name") or canonical
                if len(claims) < _MAX_PROBE_CLAIMS:
                    claims[f"l2.{canonical}.ref"] = _make_claim(
                        path=f"l2.{canonical}.ref",
                        value=round(ma, 4),
                        unit=unit_c,
                        label=f"L2 {zh} 正常窗均值",
                        digest=digest,
                        sample_size=len(ra),
                        coverage_status=cov_status,
                    )
                    claims[f"l2.{canonical}.anom"] = _make_claim(
                        path=f"l2.{canonical}.anom",
                        value=round(mb, 4),
                        unit=unit_c,
                        label=f"L2 {zh} 异常窗均值",
                        digest=digest,
                        sample_size=len(rb),
                        coverage_status=cov_status,
                    )
                    claims[f"l2.{canonical}.delta"] = _make_claim(
                        path=f"l2.{canonical}.delta",
                        value=round(mb - ma, 4),
                        unit=unit_c,
                        label=f"L2 {zh} 前后差值",
                        digest=digest,
                        sample_size=len(ra) + len(rb),
                        coverage_status=cov_status,
                    )
                    if pct_val is not None and len(claims) < _MAX_PROBE_CLAIMS:
                        claims[f"l2.{canonical}.pct_change"] = _make_claim(
                            path=f"l2.{canonical}.pct_change",
                            value=pct_val,
                            unit="%",
                            label=f"L2 {zh} 前后变化百分比",
                            digest=digest,
                            sample_size=len(ra) + len(rb),
                            coverage_status=cov_status,
                        )

            # 按 schRank 分层的 dlMcs & bler_pct 交叉矩阵（抓出 INV-PHY-2 单码字高 Rank 误码暴增）
            rank_matrix: list[dict[str, Any]] = []
            r_col = l2_metrics_map.get("schRank")
            m_col = l2_metrics_map.get("dlMcs")
            b_col = l2_metrics_map.get("bler_pct")
            if r_col and (m_col or b_col):
                rq = sql_ident(r_col)
                mq = sql_ident(m_col) if m_col else "NULL"
                bq = sql_ident(b_col) if b_col else "NULL"
                ref_by_r: dict[int, tuple[int, float | None, float | None]] = {}
                anom_by_r: dict[int, tuple[int, float | None, float | None]] = {}
                for target_map, w_ts in ((ref_by_r, w_ref), (anom_by_r, w_anom)):
                    qrows = con.execute(
                        f"""
                        SELECT CAST(ROUND(TRY_CAST({rq} AS DOUBLE)) AS INTEGER) AS rk,
                               COUNT(*) AS cnt,
                               AVG(TRY_CAST({mq} AS DOUBLE)) AS avg_mcs,
                               AVG(TRY_CAST({bq} AS DOUBLE)) AS avg_bler
                        FROM v_l2_537_valid
                        WHERE ({w_l2}) AND ({w_ts}) AND {rq} IS NOT NULL
                        GROUP BY 1 ORDER BY 1
                        """
                    ).fetchall()
                    for rk, cnt, avg_mcs, avg_bler in qrows:
                        if rk is not None:
                            target_map[int(rk)] = (
                                int(cnt),
                                round(float(avg_mcs), 4) if avg_mcs is not None else None,
                                round(float(avg_bler), 4) if avg_bler is not None else None,
                            )
                for rk in sorted(set(ref_by_r.keys()) | set(anom_by_r.keys())):
                    nr, mr, br = ref_by_r.get(rk, (0, None, None))
                    na, ma_, ba = anom_by_r.get(rk, (0, None, None))
                    mcs_d = round(ma_ - mr, 4) if (mr is not None and ma_ is not None) else None
                    bler_d = round(ba - br, 4) if (br is not None and ba is not None) else None
                    row_entry = {
                        "schRank": rk,
                        "n_ref": nr,
                        "n_anom": na,
                        "mcs_ref": mr,
                        "mcs_anom": ma_,
                        "mcs_delta": mcs_d,
                        "bler_ref": br,
                        "bler_anom": ba,
                        "bler_delta": bler_d,
                    }
                    rank_matrix.append(row_entry)
                    if len(claims) < _MAX_PROBE_CLAIMS:
                        if br is not None:
                            claims[f"l2.rank{rk}.bler_ref"] = _make_claim(
                                path=f"l2.rank{rk}.bler_ref",
                                value=br,
                                unit="%",
                                label=f"L2 schRank={rk} 正常窗平均 BLER",
                                digest=digest,
                                sample_size=nr,
                                coverage_status=cov_status,
                            )
                        if ba is not None:
                            claims[f"l2.rank{rk}.bler_anom"] = _make_claim(
                                path=f"l2.rank{rk}.bler_anom",
                                value=ba,
                                unit="%",
                                label=f"L2 schRank={rk} 异常窗平均 BLER",
                                digest=digest,
                                sample_size=na,
                                coverage_status=cov_status,
                            )
                        if bler_d is not None:
                            claims[f"l2.rank{rk}.bler_delta"] = _make_claim(
                                path=f"l2.rank{rk}.bler_delta",
                                value=bler_d,
                                unit="%",
                                label=f"L2 schRank={rk} 平均 BLER 前后差值",
                                digest=digest,
                                sample_size=nr + na,
                                coverage_status=cov_status,
                            )
                        if mr is not None:
                            claims[f"l2.rank{rk}.mcs_ref"] = _make_claim(
                                path=f"l2.rank{rk}.mcs_ref",
                                value=mr,
                                unit="",
                                label=f"L2 schRank={rk} 正常窗平均 MCS",
                                digest=digest,
                                sample_size=nr,
                                coverage_status=cov_status,
                            )
                        if ma_ is not None:
                            claims[f"l2.rank{rk}.mcs_anom"] = _make_claim(
                                path=f"l2.rank{rk}.mcs_anom",
                                value=ma_,
                                unit="",
                                label=f"L2 schRank={rk} 异常窗平均 MCS",
                                digest=digest,
                                sample_size=na,
                                coverage_status=cov_status,
                            )
                        if mcs_d is not None:
                            claims[f"l2.rank{rk}.mcs_delta"] = _make_claim(
                                path=f"l2.rank{rk}.mcs_delta",
                                value=mcs_d,
                                unit="",
                                label=f"L2 schRank={rk} 平均 MCS 前后差值",
                                digest=digest,
                                sample_size=nr + na,
                                coverage_status=cov_status,
                            )

            # weightTypeDlsch 占比分布对比
            weight_dist: dict[str, dict[str, float]] = {}
            if wt_col:
                wq = sql_ident(wt_col)
                for win_name, w_ts in (("ref", w_ref), ("anom", w_anom)):
                    wrows = con.execute(
                        f"SELECT CAST({wq} AS VARCHAR), COUNT(*) FROM v_l2_537_valid "
                        f"WHERE ({w_l2}) AND ({w_ts}) AND {wq} IS NOT NULL GROUP BY 1"
                    ).fetchall()
                    tot_w = sum(int(c) for _, c in wrows)
                    if tot_w > 0:
                        weight_dist[win_name] = {str(k): round((int(c) / tot_w) * 100.0, 2) for k, c in wrows}

            l2_section = {
                "metric_contrasts": l2_contrasts,
                "rank_stratified_matrix": rank_matrix,
                "weight_type_distribution_pct": weight_dist,
            }

        # ── Part B: L1 SRS 全流 [0..K-1] 与分 resourceId 无稀释拆解 ─────────
        if meta.get("has_l1") and _view_exists(con, "v_l1_srs_valid"):
            l1_cols = _describe_view_cols(con, "v_l1_srs_valid")
            w_l1 = _resolve_compatible_where_for_view(
                con,
                where_raw=where_raw,
                target_view="v_l1_srs_valid",
                target_cols=l1_cols,
                anchor=anchor,
            )
            w_ref, w_anom = _resolve_anchor_window_filters(con, "v_l1_srs_valid", l1_cols, anchor, w_l1)

            # 1) 空间流 [0..K-1] 全流对比
            stream_families = ("instBfSinrGain", "postSinrPerUe", "cheReliaRho")
            stream_contrasts: dict[str, list[dict[str, Any]]] = {}
            for fam in stream_families:
                fam_cols = sorted(
                    (c for c in l1_cols if re.fullmatch(rf"{re.escape(fam)}\[\d+\]", c, re.IGNORECASE)),
                    key=lambda x: int(re.search(r"\[(\d+)\]", x).group(1)),  # type: ignore[union-attr]
                )
                if not fam_cols:
                    continue
                items: list[dict[str, Any]] = []
                for col in fam_cols:
                    s_idx = int(re.search(r"\[(\d+)\]", col).group(1))  # type: ignore[union-attr]
                    q = sql_ident(col)
                    sent_c = _get_sentinels_set(rt, col, "v_l1_srs_valid")
                    ra_raw = [r[0] for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l1_srs_valid WHERE ({w_l1}) AND ({w_ref}) AND {q} IS NOT NULL").fetchall()]
                    rb_raw = [r[0] for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l1_srs_valid WHERE ({w_l1}) AND ({w_anom}) AND {q} IS NOT NULL").fetchall()]
                    ra, _ = _filter_samples(ra_raw, sentinels=sent_c, is_dbm=False)
                    rb, _ = _filter_samples(rb_raw, sentinels=sent_c, is_dbm=False)
                    if not ra or not rb:
                        continue
                    total_rows = max(total_rows, len(ra) + len(rb))
                    p50_a = quantile_linear(sorted(ra), 0.5)
                    p50_b = quantile_linear(sorted(rb), 0.5)
                    cd = _fast_cliffs_delta(ra, rb)
                    ev = rt.catalog.evaluate_metric_shift(col, p50_a, p50_b, cliffs_delta=cd, source_type="l1_srs", mode="changepoint")
                    unit_c = _clean_display_unit(ev["unit"]) or _clean_display_unit(_get_field_unit_safe(rt, col, "v_l1_srs_valid"))
                    items.append(
                        {
                            "stream_idx": s_idx,
                            "column": col,
                            "n_ref": len(ra),
                            "n_anom": len(rb),
                            "p50_ref": round(p50_a, 4),
                            "p50_anom": round(p50_b, 4),
                            "delta": round(p50_b - p50_a, 4),
                            "cliffs_delta": round(cd, 4),
                            "verdict": ev["verdict"],
                            "unit": unit_c,
                        }
                    )
                    if ev["verdict"] == "DEGRADED" and s_idx not in anomalous_streams:
                        anomalous_streams.append(s_idx)
                    # V-68: 全流注册 instBfSinrGain / postSinrPerUe / cheReliaRho [0..K-1]（含完好流，防 Verifier 3.0 误杀完好流对比数值）
                    if len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.stream.{col}.ref"] = _make_claim(
                            path=f"l1.stream.{col}.ref",
                            value=round(p50_a, 4),
                            unit=unit_c,
                            label=f"L1 {col} 正常窗 P50",
                            digest=digest,
                            sample_size=len(ra),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.stream.{col}.anom"] = _make_claim(
                            path=f"l1.stream.{col}.anom",
                            value=round(p50_b, 4),
                            unit=unit_c,
                            label=f"L1 {col} 异常窗 P50",
                            digest=digest,
                            sample_size=len(rb),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.stream.{col}.delta"] = _make_claim(
                            path=f"l1.stream.{col}.delta",
                            value=round(p50_b - p50_a, 4),
                            unit=unit_c,
                            label=f"L1 {col} 前后差值",
                            digest=digest,
                            sample_size=len(ra) + len(rb),
                            coverage_status=cov_status,
                        )
                if items:
                    stream_contrasts[fam] = items

            # 2) 按 resourceId 逐资源对比 usrRsrp / srsUeNiDb / preSinr / resourceDtxStatus
            resource_contrasts: list[dict[str, Any]] = []
            res_col = _resolve_col_name("resourceId", l1_cols)
            rsrp_col = _resolve_col_name("usrRsrp", l1_cols)
            ni_col = _resolve_col_name("srsUeNiDb", l1_cols)
            sinr_col = _resolve_col_name("preSinr", l1_cols)
            dtx_col = _resolve_col_name("resourceDtxStatus", l1_cols)
            if res_col and (rsrp_col or ni_col or sinr_col):
                res_q = sql_ident(res_col)
                sel_cols = [f"CAST({res_q} AS INTEGER) AS rid"]
                sel_cols.append(f"TRY_CAST({sql_ident(rsrp_col)} AS DOUBLE)" if rsrp_col else "NULL")
                sel_cols.append(f"TRY_CAST({sql_ident(ni_col)} AS DOUBLE)" if ni_col else "NULL")
                sel_cols.append(f"TRY_CAST({sql_ident(sinr_col)} AS DOUBLE)" if sinr_col else "NULL")
                sel_cols.append(f"TRY_CAST({sql_ident(dtx_col)} AS DOUBLE)" if dtx_col else "NULL")

                def _fetch_res_map(w_ts: str) -> dict[int, dict[str, list[float]]]:
                    qrows = con.execute(
                        f"SELECT {', '.join(sel_cols)} FROM v_l1_srs_valid WHERE ({w_l1}) AND ({w_ts}) AND {res_q} IS NOT NULL"
                    ).fetchall()
                    out_m: dict[int, dict[str, list[float]]] = collections.defaultdict(
                        lambda: {"rsrp": [], "ni": [], "sinr": [], "dtx": []}
                    )
                    for rid, r_rsrp, r_ni, r_sinr, r_dtx in qrows:
                        if rid is None:
                            continue
                        bucket = out_m[int(rid)]
                        if r_rsrp is not None and math.isfinite(float(r_rsrp)) and LINEAR_POWER_MIN_DBM <= float(r_rsrp) <= LINEAR_POWER_MAX_DBM:
                            bucket["rsrp"].append(float(r_rsrp))
                        if r_ni is not None and math.isfinite(float(r_ni)) and LINEAR_POWER_MIN_DBM <= float(r_ni) <= LINEAR_POWER_MAX_DBM:
                            bucket["ni"].append(float(r_ni))
                        if r_sinr is not None and math.isfinite(float(r_sinr)):
                            bucket["sinr"].append(float(r_sinr))
                        if r_dtx is not None and math.isfinite(float(r_dtx)):
                            bucket["dtx"].append(float(r_dtx))
                    return out_m

                rmap_ref = _fetch_res_map(w_ref)
                rmap_anom = _fetch_res_map(w_anom)
                for rid in sorted(set(rmap_ref.keys()) | set(rmap_anom.keys())):
                    b_ref = rmap_ref.get(rid, {"rsrp": [], "ni": [], "sinr": [], "dtx": []})
                    b_anom = rmap_anom.get(rid, {"rsrp": [], "ni": [], "sinr": [], "dtx": []})
                    rsrp_ref_lin = rf_linear_power_mean(b_ref["rsrp"]) if b_ref["rsrp"] else None
                    rsrp_anom_lin = rf_linear_power_mean(b_anom["rsrp"]) if b_anom["rsrp"] else None
                    rsrp_ref_p50 = quantile_linear(sorted(b_ref["rsrp"]), 0.5) if b_ref["rsrp"] else None
                    rsrp_anom_p50 = quantile_linear(sorted(b_anom["rsrp"]), 0.5) if b_anom["rsrp"] else None
                    rsrp_delta = round(rsrp_anom_lin - rsrp_ref_lin, 4) if (rsrp_ref_lin is not None and rsrp_anom_lin is not None) else None
                    rsrp_verdict = "NEGLIGIBLE_DRIFT"
                    if rsrp_ref_lin is not None and rsrp_anom_lin is not None:
                        cd_r = _fast_cliffs_delta(b_ref["rsrp"], b_anom["rsrp"])
                        rsrp_verdict = rt.catalog.evaluate_metric_shift(
                            "usrRsrp", rsrp_ref_lin, rsrp_anom_lin, cliffs_delta=cd_r, source_type="l1_srs", mode="changepoint"
                        )["verdict"]
                        if rsrp_verdict == "DEGRADED":
                            anomalous_resource_ids.append(rid)
                        else:
                            intact_resource_ids.append(rid)

                    ni_ref_lin = rf_linear_power_mean(b_ref["ni"]) if b_ref["ni"] else None
                    ni_anom_lin = rf_linear_power_mean(b_anom["ni"]) if b_anom["ni"] else None
                    ni_delta = round(ni_anom_lin - ni_ref_lin, 4) if (ni_ref_lin is not None and ni_anom_lin is not None) else None
                    sinr_ref_p50 = quantile_linear(sorted(b_ref["sinr"]), 0.5) if b_ref["sinr"] else None
                    sinr_anom_p50 = quantile_linear(sorted(b_anom["sinr"]), 0.5) if b_anom["sinr"] else None
                    dtx_ref = round((sum(1 for x in b_ref["dtx"] if x > 0) / len(b_ref["dtx"])) * 100.0, 2) if b_ref["dtx"] else None
                    dtx_anom = round((sum(1 for x in b_anom["dtx"] if x > 0) / len(b_anom["dtx"])) * 100.0, 2) if b_anom["dtx"] else None

                    resource_contrasts.append(
                        {
                            "resourceId": rid,
                            "n_ref": max(len(b_ref["rsrp"]), len(b_ref["ni"]), len(b_ref["sinr"])),
                            "n_anom": max(len(b_anom["rsrp"]), len(b_anom["ni"]), len(b_anom["sinr"])),
                            "usrRsrp_ref_mean_dbm": _round_opt(rsrp_ref_lin, 4),
                            "usrRsrp_anom_mean_dbm": _round_opt(rsrp_anom_lin, 4),
                            "usrRsrp_ref_p50_dbm": _round_opt(rsrp_ref_p50, 4),
                            "usrRsrp_anom_p50_dbm": _round_opt(rsrp_anom_p50, 4),
                            "usrRsrp_delta_db": rsrp_delta,
                            "usrRsrp_verdict": rsrp_verdict,
                            "srsUeNiDb_ref_mean_dbm": _round_opt(ni_ref_lin, 4),
                            "srsUeNiDb_anom_mean_dbm": _round_opt(ni_anom_lin, 4),
                            "srsUeNiDb_delta_db": ni_delta,
                            "preSinr_ref_p50_db": _round_opt(sinr_ref_p50, 4),
                            "preSinr_anom_p50_db": _round_opt(sinr_anom_p50, 4),
                            "resourceDtxStatus_ref_pct": dtx_ref,
                            "resourceDtxStatus_anom_pct": dtx_anom,
                        }
                    )
                    if rsrp_ref_lin is not None and rsrp_anom_lin is not None and len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.usrRsrp_ref"] = _make_claim(
                            path=f"l1.res{rid}.usrRsrp_ref",
                            value=round(rsrp_ref_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 正常窗 RSRP 线性均值",
                            digest=digest,
                            sample_size=len(b_ref["rsrp"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.usrRsrp_anom"] = _make_claim(
                            path=f"l1.res{rid}.usrRsrp_anom",
                            value=round(rsrp_anom_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 异常窗 RSRP 线性均值",
                            digest=digest,
                            sample_size=len(b_anom["rsrp"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.usrRsrp_delta"] = _make_claim(
                            path=f"l1.res{rid}.usrRsrp_delta",
                            value=round(rsrp_anom_lin - rsrp_ref_lin, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} RSRP 前后差值",
                            digest=digest,
                            sample_size=len(b_ref["rsrp"]) + len(b_anom["rsrp"]),
                            coverage_status=cov_status,
                        )
                    if ni_ref_lin is not None and ni_anom_lin is not None and len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.ni_ref"] = _make_claim(
                            path=f"l1.res{rid}.ni_ref",
                            value=round(ni_ref_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 正常窗底噪 NI 线性均值",
                            digest=digest,
                            sample_size=len(b_ref["ni"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.ni_anom"] = _make_claim(
                            path=f"l1.res{rid}.ni_anom",
                            value=round(ni_anom_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 异常窗底噪 NI 线性均值",
                            digest=digest,
                            sample_size=len(b_anom["ni"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.ni_delta"] = _make_claim(
                            path=f"l1.res{rid}.ni_delta",
                            value=round(ni_anom_lin - ni_ref_lin, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} 底噪 NI 前后差值",
                            digest=digest,
                            sample_size=len(b_ref["ni"]) + len(b_anom["ni"]),
                            coverage_status=cov_status,
                        )
                    if sinr_ref_p50 is not None and sinr_anom_p50 is not None and len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.sinr_ref"] = _make_claim(
                            path=f"l1.res{rid}.sinr_ref",
                            value=round(sinr_ref_p50, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} 正常窗 preSinr 中位数",
                            digest=digest,
                            sample_size=len(b_ref["sinr"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.sinr_anom"] = _make_claim(
                            path=f"l1.res{rid}.sinr_anom",
                            value=round(sinr_anom_p50, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} 异常窗 preSinr 中位数",
                            digest=digest,
                            sample_size=len(b_anom["sinr"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.sinr_delta"] = _make_claim(
                            path=f"l1.res{rid}.sinr_delta",
                            value=round(sinr_anom_p50 - sinr_ref_p50, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} preSinr 前后差值",
                            digest=digest,
                            sample_size=len(b_ref["sinr"]) + len(b_anom["sinr"]),
                            coverage_status=cov_status,
                        )
                    if dtx_ref is not None and dtx_anom is not None and len(claims) < _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.dtx_anom_pct"] = _make_claim(
                            path=f"l1.res{rid}.dtx_anom_pct",
                            value=round(dtx_anom, 2),
                            unit="%",
                            label=f"L1 resourceId={rid} 异常窗 DTX 占比",
                            digest=digest,
                            sample_size=len(b_anom["dtx"]),
                            coverage_status=cov_status,
                        )

            # 3) 按 ueSymPos (回退 symIdx) x ktcIdx 对比底噪分布（若存在）
            tf_ni_contrast: list[dict[str, Any]] = []
            sym_col = _resolve_col_name("ueSymPos", l1_cols) or _resolve_col_name("symIdx", l1_cols)
            ktc_col = _resolve_col_name("ktcIdx", l1_cols)
            if sym_col and ni_col:
                sym_q = sql_ident(sym_col)
                ni_q = sql_ident(ni_col)
                ktc_sel = f"CAST({sql_ident(ktc_col)} AS INTEGER)" if ktc_col else "0"
                ref_tf: dict[tuple[int, int], float] = {}
                anom_tf: dict[tuple[int, int], float] = {}
                for target_m, w_ts in ((ref_tf, w_ref), (anom_tf, w_anom)):
                    qrows = con.execute(
                        f"""
                        SELECT CAST({sym_q} AS INTEGER), {ktc_sel},
                               rf_dbm_mean(TRY_CAST({ni_q} AS DOUBLE))
                        FROM v_l1_srs_valid
                        WHERE ({w_l1}) AND ({w_ts}) AND {sym_q} IS NOT NULL AND {ni_q} IS NOT NULL
                        GROUP BY 1, 2
                        """
                    ).fetchall()
                    for sy, kt, val in qrows:
                        if sy is not None and val is not None and math.isfinite(float(val)):
                            target_m[(int(sy), int(kt or 0))] = round(float(val), 4)
                sym_out_key = "ueSymPos" if sym_col.lower() == "uesympos" else "symIdx"
                for key in sorted(set(ref_tf.keys()) | set(anom_tf.keys()))[:24]:
                    vr = ref_tf.get(key)
                    va = anom_tf.get(key)
                    tf_ni_contrast.append(
                        {
                            sym_out_key: key[0],
                            "ktcIdx": key[1],
                            "ni_ref_dbm": vr,
                            "ni_anom_dbm": va,
                            "ni_delta_db": round(va - vr, 4) if (vr is not None and va is not None) else None,
                        }
                    )

            # 4) V-68: 自动产出最多 2 张原生多曲线时序图（4-stream instBfSinrGain + 分 resourceId usrRsrp）
            w_l1_win = f"(({w_l1}) AND (({w_ref}) OR ({w_anom})))"
            ts_col_l1 = "ts_epoch_ms" if "ts_epoch_ms" in l1_cols else ("radio_slot" if "radio_slot" in l1_cols else "file_row_id")
            l1_t0_x: float | None = None
            try:
                t0_row = con.execute(
                    f"SELECT MIN(TRY_CAST({sql_ident(ts_col_l1)} AS DOUBLE)) FROM v_l1_srs_valid "
                    f"WHERE ({w_l1}) AND ({w_anom}) AND {sql_ident(ts_col_l1)} IS NOT NULL"
                ).fetchone()
                if t0_row and t0_row[0] is not None and math.isfinite(float(t0_row[0])):
                    l1_t0_x = float(t0_row[0])
            except Exception:
                l1_t0_x = None

            if len(stream_contrasts.get("instBfSinrGain") or []) >= 2:
                bf_chart = _query_and_emit_bfgain_streams_chart(
                    rt,
                    con,
                    view="v_l1_srs_valid",
                    col_types=l1_cols,
                    where_sql=w_l1_win,
                    anchor=anchor,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    digest=digest,
                    op_tag="decompose_bfgain_streams",
                    fallback_t0_x=l1_t0_x,
                    scs_khz=eff_scs,
                )
                if bf_chart is not None:
                    decomp_charts.append(bf_chart)

            if len(resource_contrasts) >= 2 and rsrp_col:
                res_chart = _query_and_emit_resource_metric_chart(
                    rt,
                    con,
                    view="v_l1_srs_valid",
                    col_types=l1_cols,
                    metric_col=rsrp_col,
                    where_sql=w_l1_win,
                    anchor=anchor,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    digest=digest,
                    op_tag="decompose_usrRsrp_by_resource",
                    fallback_t0_x=l1_t0_x,
                    scs_khz=eff_scs,
                )
                if res_chart is not None:
                    decomp_charts.append(res_chart)

            l1_section = {
                "stream_contrasts": stream_contrasts,
                "resource_contrasts": resource_contrasts,
                "sym_ktc_ni_contrast": tf_ni_contrast,
                "anomalous_streams": sorted(anomalous_streams),
                "anomalous_resource_ids": sorted(anomalous_resource_ids),
                "intact_resource_ids": sorted(intact_resource_ids),
            }

    child_refs, child_ids = _pack_child_chart_refs(decomp_charts[:2])

    active_sub_entities = {
        "cell_keys": list(anchor.cell_keys),
        "crntis": list(anchor.crntis),
        "anomalous_streams": sorted(anomalous_streams),
        "anomalous_resource_ids": sorted(anomalous_resource_ids),
        "intact_resource_ids": sorted(intact_resource_ids),
    }

    parts_hl: list[str] = [f"同锚点 [{anchor.ref_wall_range or 'W_ref'} vs {anchor.anom_wall_range or 'W_anom'}] 跨层拆解完成："]
    if l2_section.get("metric_contrasts"):
        deg_l2 = [f"{x['metric']}({x['delta']:+.2f}{x['unit']})" for x in l2_section["metric_contrasts"] if x["verdict"] == "DEGRADED"]
        parts_hl.append("L2 劣化项=" + (", ".join(deg_l2) if deg_l2 else "无显著劣化"))
    if anomalous_streams:
        parts_hl.append(f"L1 异常空间流={anomalous_streams}")
    if anomalous_resource_ids:
        parts_hl.append(f"L1 掉底 resourceId={anomalous_resource_ids} (完好={intact_resource_ids})")

    return rt.register_artifact(
        tool_name="stat_tool",
        op="decompose_window_contrast",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RESOURCE,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="decompose_window_contrast",
            dataset_ids=dataset_ids,
            metrics=[anchor.trigger_metric or "window_contrast"],
            evidence_type=EvidenceType.METRIC_COUPLING,
            drill_level=DrillLevel.RESOURCE,
            scope=scope,
        ),
        row_count=total_rows,
        brief_highlights="；".join(parts_hl),
        summary_dict={
            "op": "decompose_window_contrast",
            "anchor": anchor.model_dump(),
            "queried_entity_whitelist": _build_probe_entity_whitelist(
                anchor,
                resource_ids=[*anomalous_resource_ids, *intact_resource_ids],
            ),
            "l2_decomposition": l2_section,
            "l1_decomposition": l1_section,
            "active_sub_entities": active_sub_entities,
            "child_chart_refs": child_refs,
            "child_chart_artifact_ids": child_ids,
            "chart_artifact_ids": child_ids,
        },
        claimable_metrics=claims,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# Probe 3: scan_t0_switches_and_comutations (0ms Parquet Metadata Pre-Pruning)
# ---------------------------------------------------------------------------

# OPT-01: 算子入口硬剔除系统坐标与内部身份列（严禁进入伴随跳变、开关审计、摘要与账本）
_SYSTEM_COORD_EXCLUDE_LOWER: frozenset[str] = frozenset(
    {
        "radio_slot",
        "record_id",
        "file_row_id",
        "ts_epoch_ms",
        "ts_rel_sec",
        "sounding_round_id",
        "wall_time_ms",
        "wall_time_hms",
        "radio_time_label",
        "dataset_id",
        "file_id",
        "domain_id",
        "segment_id",
        "flow_status",
        "csv_structure_status",
        "role_arm",
        "alias_label",
        "cell_key",
        "crnti",
        "slot_in_frame",
        "row_id",
        "line_no",
        "seq",
        "index",
    }
)

# OPT-12 / Gate E: 未映射列双层隔离契约声明
_UNMAPPED_COMUTATION_NOTICE: str = (
    "字典未登记物理定义，仅作原始异动线索，严禁根据英文缩写臆测其物理含义"
)


def _prune_columns_via_parquet_metadata(
    con: duckdb.DuckDBPyConnection,
    parquet_paths: list[str],
    all_cols: dict[str, str],
    catalog: Any,
    *,
    exclude_cols_lower: set[str],
    source_type: str = "l1_srs",
) -> tuple[list[str], dict[str, Any]]:
    """0ms Parquet RowGroup Metadata 预裁剪：零数据页 I/O 剪除全空列、零方差常数列及 4 层非物理列。"""
    t_m0 = time.perf_counter()
    total_cols = len(all_cols)
    pruned_empty_or_const = 0
    pruned_non_physical = 0
    pruned_non_numeric = 0

    col_stats: dict[str, list[Any]] = {}  # col -> [total_num_values, min_str_or_num, max_str_or_num, all_null_rg]
    used_parquet_meta = False

    if parquet_paths:
        try:
            plist = _parquet_list_sql(parquet_paths)
            meta_rows = con.execute(
                f"""
                SELECT path_in_schema, num_values, stats_null_count, stats_min_value, stats_max_value
                FROM parquet_metadata({plist})
                """
            ).fetchall()
            used_parquet_meta = True
            for path_name, num_vals, null_cnt, smin, smax in meta_rows:
                cname = str(path_name or "")
                if cname not in all_cols:
                    continue
                nv = int(num_vals or 0)
                nc = int(null_cnt or 0) if null_cnt is not None else 0
                non_null = max(0, nv - nc) if null_cnt is not None else nv
                entry = col_stats.get(cname)
                if entry is None:
                    entry = [0, None, None, False]  # [non_null_sum, min_v, max_v, has_distinct_bounds]
                    col_stats[cname] = entry
                entry[0] += non_null
                if smin is not None and smax is not None:
                    smin_s = str(smin).strip()
                    smax_s = str(smax).strip()
                    try:
                        fmin = float(smin_s)
                        fmax = float(smax_s)
                        if math.isfinite(fmin) and math.isfinite(fmax):
                            entry[1] = fmin if entry[1] is None else min(float(entry[1]), fmin)
                            entry[2] = fmax if entry[2] is None else max(float(entry[2]), fmax)
                            if abs(float(entry[2]) - float(entry[1])) > 1e-12:
                                entry[3] = True
                            continue
                    except (TypeError, ValueError):
                        pass
                    if smin_s != smax_s:
                        entry[3] = True
                    elif entry[1] is not None and str(entry[1]) != smin_s:
                        entry[3] = True
                    else:
                        entry[1] = smin_s
                        entry[2] = smax_s
                elif non_null > 0:
                    # 无 min/max stats 时保守保留
                    entry[3] = True
        except Exception:
            used_parquet_meta = False

    surviving: list[str] = []
    for cname, dtype in all_cols.items():
        clow = cname.lower()
        if clow in exclude_cols_lower or clow in _SYSTEM_COORD_EXCLUDE_LOWER:
            pruned_non_physical += 1
            continue
        if catalog is not None and catalog.is_non_physical_field(cname, source_type):
            pruned_non_physical += 1
            continue
        if not _is_numeric_duckdb_type(dtype):
            pruned_non_numeric += 1
            continue
        if used_parquet_meta and cname in col_stats:
            st_info = col_stats[cname]
            # 全空列 或 零方差常数列直接 0ms 剪除
            if st_info[0] <= 0 or (st_info[1] is not None and st_info[2] is not None and not st_info[3]):
                pruned_empty_or_const += 1
                continue
        if _is_non_physical_column(cname, catalog=catalog):
            pruned_non_physical += 1
            continue
        surviving.append(cname)

    meta_ms = (time.perf_counter() - t_m0) * 1000.0
    stats = {
        "used_parquet_metadata": used_parquet_meta,
        "total_columns": total_cols,
        "pruned_empty_or_constant": pruned_empty_or_const,
        "pruned_non_physical": pruned_non_physical,
        "pruned_non_numeric": pruned_non_numeric,
        "surviving_active_columns": len(surviving),
        "metadata_prune_ms": round(meta_ms, 2),
    }
    return surviving, stats


def exec_scan_t0_switches_and_comutations(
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
    """变点 t0 参数开关剥离与 4,186 列元数据预裁剪伴随跳变全提取算子。"""
    anchor = _ensure_anchor_for_probe(rt, dataset_ids=dataset_ids, params=params, mounts=mounts, scope=scope)
    where_raw = str(params.get("where_sql") or "").strip()
    top_k = max(5, min(50, int(params.get("top_k", _DEFAULT_TOP_K))))
    max_scan_cols = max(20, min(320, int(params.get("max_scan_cols", _DEFAULT_MAX_SCAN_COLS))))

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    if _is_degenerate_anchor(anchor):
        diag_reason = (
            "当前锚点无有效单变点分界（changepoint_ts_ms 为空或 W_ref 与 W_anom 完全重合，"
            "属于周期性帧内/时隙内突变或全窗平稳无突变体制），已跳过 t0 开关翻转与伴随跳变审计，"
            "避免在 W_ref==W_anom 上产出 delta=0.0 与伪 INV-PHY-3 开关零翻转证伪结论。"
        )
        limitations.append(diag_reason)
        return rt.register_artifact(
            tool_name="stat_tool",
            op="scan_t0_switches_and_comutations",
            evidence_type=EvidenceType.METRIC_COUPLING,
            grain=DrillLevel.RESOURCE,
            coverage_status="complete",
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="scan_t0_switches_and_comutations",
                dataset_ids=dataset_ids,
                metrics=[anchor.trigger_metric or "t0_comutations"],
                evidence_type=EvidenceType.METRIC_COUPLING,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=0,
            brief_highlights=diag_reason,
            summary_dict={
                "op": "scan_t0_switches_and_comutations",
                "skipped_degenerate_anchor": True,
                "reason": "NO_CHANGEPOINT_ANCHOR",
                "anchor": anchor.model_dump(),
                "queried_entity_whitelist": _build_probe_entity_whitelist(anchor),
                "static_switches_audit": [],
                "passive_flags_audit": [],
                "active_switch_flips_total": None,
                "changed_static_switches": [],
                "changed_passive_flags": [],
                "metadata_pruning_stats": {},
                "top_comutations": [],
                "verified_comutations": [],
                "unmapped_raw_leads": [],
                "key_invariants": [],
                "front_end_diagnostic_comutations": [],
                "peer_ue_audit": {},
                "physics_audit": {
                    "INV-PHY-1_partial_resource_split": {
                        "triggered": False,
                        "degraded_resource_ids": [],
                        "intact_resource_ids": [],
                        "ni_degraded": False,
                        "refutes_external_environment": False,
                    },
                    "INV-PHY-3_static_switches_zero_flip": {
                        "triggered": False,
                        "active_switch_flips_total": None,
                        "changed_static_switches": [],
                        "changed_passive_flags": [],
                        "refutes_switch_change": False,
                    },
                    "INV-PHY-4_peer_ue_cooccurrence": {},
                    "front_end_diagnostic_comutations": [],
                    "both_refuted": False,
                    "recommended_verdict": None,
                },
            },
            claimable_metrics={},
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # 收集底层 Parquet 路径供 0ms 元数据预裁剪使用
    l1_main_paths: list[str] = []
    l2_main_paths: list[str] = []
    for did in dataset_ids:
        for sf in rt.db.get_source_files(did):
            if sf.get("status") != "READY":
                continue
            mp = sf.get("main_parquet") or ""
            if not mp or not Path(mp).exists():
                continue
            if sf.get("source_type") == "l2_537":
                l2_main_paths.append(mp)
            else:
                l1_main_paths.append(mp)

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"

        req_view_scan = str(params.get("view") or "").strip().lower()
        if req_view_scan and _view_exists(con, req_view_scan):
            view = req_view_scan
        elif req_view_scan in ("l2", "l2_537", "v_l2_537_valid", "v_l2_537_tti") and _view_exists(con, "v_l2_537_valid"):
            view = "v_l2_537_valid"
        elif req_view_scan in ("l1", "l1_srs", "v_l1_srs_valid", "v_l1_srs_resource") and _view_exists(con, "v_l1_srs_valid"):
            view = "v_l1_srs_valid"
        else:
            view = "v_l1_srs_valid" if (meta.get("has_l1") and _view_exists(con, "v_l1_srs_valid")) else "v_l2_537_valid"
        if not _view_exists(con, view):
            raise ValueError(f"scan_t0_switches_and_comutations 无可用视图（available={meta.get('available_views')}）")
        st = "l2_537" if "l2" in view else "l1_srs"
        pq_paths = l2_main_paths if st == "l2_537" else l1_main_paths

        all_cols = _describe_view_cols(con, view)
        clean_where = _resolve_compatible_where_for_view(
            con,
            where_raw=where_raw,
            target_view=view,
            target_cols=all_cols,
            anchor=anchor,
        )
        w_ref, w_anom = _resolve_anchor_window_filters(con, view, all_cols, anchor, clean_where)
        ts_col = "ts_epoch_ms" if "ts_epoch_ms" in all_cols else ("radio_slot" if "radio_slot" in all_cols else "file_row_id")

        # ── Pass A: 控制面主动配置开关 vs 运行态被动标志严格分层审计 ───────
        static_switch_cols: list[str] = []
        passive_flag_cols: list[str] = []
        for cname in all_cols:
            if cname.lower() in _SYSTEM_COORD_EXCLUDE_LOWER or rt.catalog.is_non_physical_field(cname, st):
                continue
            crole = rt.catalog.get_metric_causal_role(cname, st)
            if crole == "STATIC_CONFIG_SWITCH":
                static_switch_cols.append(cname)
            elif crole == "RUNTIME_PASSIVE_FLAG":
                passive_flag_cols.append(cname)

        def _audit_discrete_cols(cols_to_check: list[str], role_label: str) -> list[dict[str, Any]]:
            if not cols_to_check:
                return []
            tsq = sql_ident(ts_col)
            sel = ", ".join(sql_ident(c) for c in cols_to_check)
            ref_rows = con.execute(
                f"SELECT {sel} FROM {view} WHERE ({clean_where}) AND ({w_ref}) ORDER BY {tsq} ASC"
            ).fetchall()
            anom_rows = con.execute(
                f"SELECT {sel} FROM {view} WHERE ({clean_where}) AND ({w_anom}) ORDER BY {tsq} ASC"
            ).fetchall()
            results: list[dict[str, Any]] = []
            for idx_c, col in enumerate(cols_to_check):
                rv = [r[idx_c] for r in ref_rows if r[idx_c] is not None]
                av = [r[idx_c] for r in anom_rows if r[idx_c] is not None]
                if not rv and not av:
                    continue
                ref_cnt = collections.Counter(str(x) for x in rv)
                anom_cnt = collections.Counter(str(x) for x in av)
                ref_mode = ref_cnt.most_common(1)[0][0] if ref_cnt else None
                anom_mode = anom_cnt.most_common(1)[0][0] if anom_cnt else None
                # 统计跨窗口与时间序列内部翻转次数
                seq_all = [str(x) for x in rv] + [str(x) for x in av]
                flips = sum(1 for i in range(1, len(seq_all)) if seq_all[i] != seq_all[i - 1])
                changed_at_t0 = bool(ref_mode is not None and anom_mode is not None and ref_mode != anom_mode)
                # 若 ref/anom 占比分布发生显著跃迁也视为 changed_at_t0
                if not changed_at_t0 and rv and av:
                    all_k = set(ref_cnt.keys()) | set(anom_cnt.keys())
                    tvd = 0.5 * sum(abs(anom_cnt[k] / len(av) - ref_cnt[k] / len(rv)) for k in all_k)
                    if tvd >= 0.25:
                        changed_at_t0 = True
                card = rt.catalog.get_semantic_card(col, st)
                results.append(
                    {
                        "column": col,
                        "zh_name": card["zh_name"],
                        "causal_role": role_label,
                        "physical_role": card["physical_role"],
                        "ref_mode": ref_mode,
                        "anom_mode": anom_mode,
                        "ref_distinct": sorted(ref_cnt.keys())[:8],
                        "anom_distinct": sorted(anom_cnt.keys())[:8],
                        "flips_count": flips,
                        "changed_at_t0": changed_at_t0,
                        "n_ref": len(rv),
                        "n_anom": len(av),
                    }
                )
            results.sort(key=lambda x: (1 if x["changed_at_t0"] else 0, x["flips_count"]), reverse=True)
            return results

        static_switches_audit = _audit_discrete_cols(static_switch_cols, "STATIC_CONFIG_SWITCH")
        passive_flags_audit = _audit_discrete_cols(passive_flag_cols, "RUNTIME_PASSIVE_FLAG")

        active_switch_flips_total = sum(
            max(1, int(x["flips_count"])) if x["changed_at_t0"] else 0 for x in static_switches_audit
        )
        changed_static_switches = [x["column"] for x in static_switches_audit if x["changed_at_t0"]]
        changed_passive_flags = [x["column"] for x in passive_flags_audit if x["changed_at_t0"]]

        claims["switches.active_flips_total"] = _make_claim(
            path="switches.active_flips_total",
            value=active_switch_flips_total,
            unit="次",
            label="变点 t0 处主动配置开关翻转总次数",
            digest=digest,
            sample_size=len(static_switches_audit),
            coverage_status=cov_status,
        )

        # ── Pass B: 0ms Parquet 元数据预裁剪 + 窄 SQL 伴随跳变全提取 ─────────
        already_audited_lower = {c.lower() for c in static_switch_cols + passive_flag_cols}
        surviving_cols, pruning_stats = _prune_columns_via_parquet_metadata(
            con,
            pq_paths,
            all_cols,
            rt.catalog,
            exclude_cols_lower=already_audited_lower,
            source_type=st,
        )
        # 优先保留关键物理/诊断列，再补入其余活跃列（保证 4,186 列宽表下只投影百余活跃列）
        priority_cols: list[str] = []
        other_cols: list[str] = []
        for c in surviving_cols:
            crole = rt.catalog.get_metric_causal_role(c, st)
            if crole in ("BEAMFORMING_GAIN_SINR", "FRONT_END_DIAGNOSTIC") or rt.catalog.is_mapped_field(c, st):
                priority_cols.append(c)
            else:
                other_cols.append(c)
        scan_cols = (priority_cols + other_cols)[:max_scan_cols]
        pruning_stats["scanned_active_columns"] = len(scan_cols)

        comutations: list[dict[str, Any]] = []
        invariants: list[dict[str, Any]] = []
        front_end_comutations: list[dict[str, Any]] = []
        total_rows = 0

        chunk_size = 64
        for ci in range(0, len(scan_cols), chunk_size):
            chunk = scan_cols[ci : ci + chunk_size]
            sel_exprs = ", ".join(f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in chunk)
            ref_rows = con.execute(
                f"SELECT {sel_exprs} FROM {view} WHERE ({clean_where}) AND ({w_ref})"
            ).fetchall()
            anom_rows = con.execute(
                f"SELECT {sel_exprs} FROM {view} WHERE ({clean_where}) AND ({w_anom})"
            ).fetchall()
            total_rows = max(total_rows, len(ref_rows) + len(anom_rows))

            for j, col in enumerate(chunk):
                is_dbm_c = _detect_is_dbm(rt, col, view, None)
                sent_c = _get_sentinels_set(rt, col, view)
                rv_raw = [r[j] for r in ref_rows]
                av_raw = [r[j] for r in anom_rows]
                rv, _ = _filter_samples(rv_raw, sentinels=sent_c, is_dbm=is_dbm_c)
                av, _ = _filter_samples(av_raw, sentinels=sent_c, is_dbm=is_dbm_c)
                if len(rv) < 3 or len(av) < 3:
                    continue
                # 防未命名单调计数器进入伴随列表
                combined = rv + av
                if not rt.catalog.is_mapped_field(col, st) and _is_monotonic_clock_or_counter(combined):
                    continue

                vb, _ = _summarize_group(rv, is_dbm=is_dbm_c)
                va, _ = _summarize_group(av, is_dbm=is_dbm_c)
                cd = _fast_cliffs_delta(rv, av)
                rz = _robust_z_shift(rv, av)
                ev = rt.catalog.evaluate_metric_shift(col, vb, va, cliffs_delta=cd, source_type=st, mode="changepoint")
                card = rt.catalog.get_semantic_card(col, st)
                unit_c = _clean_display_unit(card["unit"]) or _clean_display_unit(ev["unit"]) or ("dBm" if is_dbm_c else "")
                diff_unit_c = "dB" if unit_c.lower() == "dbm" else unit_c

                entry = {
                    "column": col,
                    "zh_name": card["zh_name"],
                    "physical_role": card["physical_role"],
                    "causal_role": card["causal_role"],
                    "data_level": card["data_level"],
                    "status": card["status"],
                    "code_ref": card["code_ref"],
                    "notes": card["notes"],
                    "unit": unit_c,
                    "diff_unit": diff_unit_c,
                    "n_ref": len(rv),
                    "n_anom": len(av),
                    "val_before": round(vb, 4),
                    "val_after": round(va, 4),
                    "delta": round(va - vb, 4),
                    "cliffs_delta": round(cd, 4),
                    "robust_z": round(rz, 3),
                    "better_direction": ev["better_direction"],
                    "deadband": ev["deadband"],
                    "verdict": ev["verdict"],
                }

                if ev["verdict"] == "NEGLIGIBLE_DRIFT":
                    invariants.append(entry)
                else:
                    comutations.append(entry)
                    if card["causal_role"] == "FRONT_END_DIAGNOSTIC":
                        front_end_comutations.append(entry)

        # 按效应量与稳健 Z 降序排列伴随跳变（DEGRADED / NEUTRAL_STATE_SHIFT / IMPROVED 全如实标明极性）
        comutations.sort(
            key=lambda x: (
                1 if x["verdict"] == "DEGRADED" else (0.8 if x["verdict"] == "NEUTRAL_STATE_SHIFT" else 0.7),
                abs(float(x["cliffs_delta"])),
                min(50.0, float(x["robust_z"])),
            ),
            reverse=True,
        )
        top_comutations = comutations[:top_k]

        # OPT-12 & Gate E: 置信度双层隔离输出（严格互斥的 verified_comutations vs unmapped_raw_leads）
        verified_comutations: list[dict[str, Any]] = []
        unmapped_raw_leads: list[dict[str, Any]] = []
        for item in comutations:
            st_u = str(item.get("status") or "").strip().upper()
            eff_sz = round(abs(float(item.get("cliffs_delta") or 0.0)), 4)
            if st_u in {"VERIFIED", "CODE_VERIFIED"}:
                if len(verified_comutations) < top_k:
                    v_item = dict(item)
                    v_item["effect_size"] = eff_sz
                    verified_comutations.append(v_item)
            else:
                if len(unmapped_raw_leads) < top_k:
                    unmapped_raw_leads.append(
                        {
                            "column": item["column"],
                            "val_before": item["val_before"],
                            "val_after": item["val_after"],
                            "before_to_after": f"{item['val_before']} -> {item['val_after']}",
                            "delta": item["delta"],
                            "effect_size": eff_sz,
                            "notice": _UNMAPPED_COMUTATION_NOTICE,
                        }
                    )

        # 关键恒定不变量保留前 12 项（优先核心物理列）
        invariants.sort(key=lambda x: (1 if x["status"] in ("VERIFIED", "CODE_VERIFIED") else 0, x["n_ref"] + x["n_anom"]), reverse=True)
        key_invariants = invariants[:12]

        # ── Pass C: 同小区多 crnti 用户共现率审计 (INV-PHY-4) + 分资源共传播审计 (INV-PHY-1) ──
        peer_ue_audit: dict[str, Any] = {
            "total_ue_count": 0,
            "degraded_ue_count": 0,
            "peer_ue_count": 0,
            "peer_ue_degraded_count": 0,
            "peer_ue_cooccurrence_rate": None,
            "isolated_single_ue": None,
            "cell_wide_common_cause": False,
        }
        scanned_peer_crntis: list[int] = []
        probe_metric_for_peer = anchor.trigger_metric or _resolve_col_name("usrRsrp", all_cols) or _resolve_col_name("cheReliaRho[0]", all_cols)
        if "crnti" in all_cols and probe_metric_for_peer and probe_metric_for_peer in all_cols:
            target_crntis_set = set(anchor.crntis or [])
            pq_m = sql_ident(probe_metric_for_peer)
            is_dbm_p = _detect_is_dbm(rt, probe_metric_for_peer, view, None)
            cell_filter = ""
            if anchor.cell_keys and "cell_key" in all_cols:
                in_cells = ", ".join("'" + str(c).replace("'", "''") + "'" for c in anchor.cell_keys)
                cell_filter = f" AND CAST(cell_key AS VARCHAR) IN ({in_cells})"
            ref_peers = con.execute(
                f"SELECT TRY_CAST(crnti AS BIGINT), TRY_CAST({pq_m} AS DOUBLE) FROM {view} WHERE ({w_ref}) {cell_filter} AND crnti IS NOT NULL AND {pq_m} IS NOT NULL"
            ).fetchall()
            anom_peers = con.execute(
                f"SELECT TRY_CAST(crnti AS BIGINT), TRY_CAST({pq_m} AS DOUBLE) FROM {view} WHERE ({w_anom}) {cell_filter} AND crnti IS NOT NULL AND {pq_m} IS NOT NULL"
            ).fetchall()
            u_ref: dict[int, list[float]] = collections.defaultdict(list)
            u_anom: dict[int, list[float]] = collections.defaultdict(list)
            for u, val in ref_peers:
                if u is not None and val is not None and math.isfinite(float(val)):
                    u_ref[int(u)].append(float(val))
            for u, val in anom_peers:
                if u is not None and val is not None and math.isfinite(float(val)):
                    u_anom[int(u)].append(float(val))
            scanned_peer_crntis = sorted(set(u_ref.keys()) | set(u_anom.keys()))[:32]
            all_common_ues = sorted(set(u_ref.keys()) & set(u_anom.keys()))
            if len(all_common_ues) >= 2:
                ue_degraded: dict[int, bool] = {}
                for u_id in all_common_ues:
                    if len(u_ref[u_id]) < 2 or len(u_anom[u_id]) < 2:
                        continue
                    vb_p, _ = _summarize_group(u_ref[u_id], is_dbm=is_dbm_p)
                    va_p, _ = _summarize_group(u_anom[u_id], is_dbm=is_dbm_p)
                    ev_p = rt.catalog.evaluate_metric_shift(probe_metric_for_peer, vb_p, va_p, source_type=st, mode="changepoint")
                    ue_degraded[u_id] = bool(ev_p["verdict"] == "DEGRADED")
                if ue_degraded:
                    tot_ues = len(ue_degraded)
                    deg_tot = sum(1 for v in ue_degraded.values() if v)
                    # 若 anchor 锁定了单用户子集，则 peer 为其余用户；若 anchor 覆盖全小区，则全小区多用户共现率即 peer 共现率
                    strict_peers = [u for u in ue_degraded if u not in target_crntis_set]
                    eval_cohort = strict_peers if strict_peers else list(ue_degraded.keys())
                    peer_deg = sum(1 for u in eval_cohort if ue_degraded[u])
                    rate = peer_deg / float(len(eval_cohort))
                    peer_ue_audit = {
                        "total_ue_count": tot_ues,
                        "degraded_ue_count": deg_tot,
                        "peer_ue_count": len(eval_cohort),
                        "peer_ue_degraded_count": peer_deg,
                        "peer_ue_cooccurrence_rate": round(rate, 4),
                        "isolated_single_ue": bool(deg_tot == 1 and tot_ues >= 2),
                        "cell_wide_common_cause": bool(deg_tot >= 2 and rate >= 0.5),
                    }

        # 检查 INV-PHY-1（部分 resourceId 掉底而同刻同频其余 resourceId 完好且 NI 平稳）
        partial_res_degraded: list[int] = []
        partial_res_intact: list[int] = []
        ni_degraded = False
        if "resourceId" in all_cols and "usrRsrp" in all_cols:
            rq = sql_ident("resourceId")
            pq = sql_ident("usrRsrp")
            r_ref_rows = con.execute(
                f"SELECT CAST({rq} AS INTEGER), TRY_CAST({pq} AS DOUBLE) FROM {view} WHERE ({clean_where}) AND ({w_ref}) AND {rq} IS NOT NULL AND {pq} IS NOT NULL"
            ).fetchall()
            r_anom_rows = con.execute(
                f"SELECT CAST({rq} AS INTEGER), TRY_CAST({pq} AS DOUBLE) FROM {view} WHERE ({clean_where}) AND ({w_anom}) AND {rq} IS NOT NULL AND {pq} IS NOT NULL"
            ).fetchall()
            rr_map: dict[int, list[float]] = collections.defaultdict(list)
            ra_map: dict[int, list[float]] = collections.defaultdict(list)
            for rid, val in r_ref_rows:
                if rid is not None and val is not None and LINEAR_POWER_MIN_DBM <= float(val) <= LINEAR_POWER_MAX_DBM:
                    rr_map[int(rid)].append(float(val))
            for rid, val in r_anom_rows:
                if rid is not None and val is not None and LINEAR_POWER_MIN_DBM <= float(val) <= LINEAR_POWER_MAX_DBM:
                    ra_map[int(rid)].append(float(val))
            for rid in sorted(set(rr_map.keys()) & set(ra_map.keys())):
                vb_r = rf_linear_power_mean(rr_map[rid])
                va_r = rf_linear_power_mean(ra_map[rid])
                if vb_r is not None and va_r is not None:
                    ev_r = rt.catalog.evaluate_metric_shift("usrRsrp", vb_r, va_r, source_type=st, mode="changepoint")
                    if ev_r["verdict"] == "DEGRADED":
                        partial_res_degraded.append(rid)
                    else:
                        partial_res_intact.append(rid)

        for item in comutations:
            if item["column"].lower() == "srsuenidb" and item["verdict"] == "DEGRADED":
                ni_degraded = True
                break

        refutes_switch = bool(active_switch_flips_total == 0)
        refutes_external_env = bool(partial_res_degraded and partial_res_intact and not ni_degraded)
        both_refuted = bool(refutes_switch and refutes_external_env)

        physics_audit = {
            "INV-PHY-1_partial_resource_split": {
                "triggered": refutes_external_env,
                "degraded_resource_ids": partial_res_degraded,
                "intact_resource_ids": partial_res_intact,
                "ni_degraded": ni_degraded,
                "refutes_external_environment": refutes_external_env,
            },
            "INV-PHY-3_static_switches_zero_flip": {
                "triggered": refutes_switch,
                "active_switch_flips_total": active_switch_flips_total,
                "changed_static_switches": changed_static_switches,
                "changed_passive_flags": changed_passive_flags,
                "refutes_switch_change": refutes_switch,
            },
            "INV-PHY-4_peer_ue_cooccurrence": peer_ue_audit,
            "front_end_diagnostic_comutations": [x["column"] for x in front_end_comutations[:8]],
            "both_refuted": both_refuted,
            "recommended_verdict": "BOTH_REFUTED" if both_refuted else None,
        }

        # 注册 Top 伴随跳变（含前后实测值与差值）及多用户共现率进真值账本，减少 Verifier 3.0 返工
        for item in top_comutations[:10]:
            col = item["column"]
            is_verified_col = str(item.get("status") or "").upper() in {"VERIFIED", "CODE_VERIFIED"}
            zh = item["zh_name"] if is_verified_col else f"{col}（未入典原始异动线索）"
            n_tot_c = item["n_ref"] + item["n_anom"]
            claims[f"comut.{col}.delta"] = _make_claim(
                path=f"comut.{col}.delta",
                value=item["delta"],
                unit=item["diff_unit"] if is_verified_col else "",
                label=f"{zh} 变点前后差值 ({item['verdict']})" if is_verified_col else f"{zh} 变点前后差值",
                digest=digest,
                sample_size=n_tot_c,
                coverage_status=cov_status,
            )
            if len(claims) < 42:
                claims[f"comut.{col}.val_before"] = _make_claim(
                    path=f"comut.{col}.val_before",
                    value=item["val_before"],
                    unit=item["unit"] if is_verified_col else "",
                    label=f"{zh} 正常窗实测值",
                    digest=digest,
                    sample_size=item["n_ref"],
                    coverage_status=cov_status,
                )
                claims[f"comut.{col}.val_after"] = _make_claim(
                    path=f"comut.{col}.val_after",
                    value=item["val_after"],
                    unit=item["unit"] if is_verified_col else "",
                    label=f"{zh} 异常窗实测值",
                    digest=digest,
                    sample_size=item["n_anom"],
                    coverage_status=cov_status,
                )
        # V-68: 注册 Top-6 关键恒定不变量前后实测值与差值进真值账本（供证伪/稳态对照引用）
        for inv in key_invariants[:6]:
            col = inv["column"]
            zh = inv["zh_name"]
            n_tot_i = inv["n_ref"] + inv["n_anom"]
            claims[f"invariant.{col}.val_before"] = _make_claim(
                path=f"invariant.{col}.val_before",
                value=inv["val_before"],
                unit=inv["unit"],
                label=f"{zh} 正常窗实测值 (恒定不变量)",
                digest=digest,
                sample_size=inv["n_ref"],
                coverage_status=cov_status,
            )
            claims[f"invariant.{col}.val_after"] = _make_claim(
                path=f"invariant.{col}.val_after",
                value=inv["val_after"],
                unit=inv["unit"],
                label=f"{zh} 异常窗实测值 (恒定不变量)",
                digest=digest,
                sample_size=inv["n_anom"],
                coverage_status=cov_status,
            )
            claims[f"invariant.{col}.delta"] = _make_claim(
                path=f"invariant.{col}.delta",
                value=inv["delta"],
                unit=inv["diff_unit"],
                label=f"{zh} 变点前后差值 (恒定不变量)",
                digest=digest,
                sample_size=n_tot_i,
                coverage_status=cov_status,
            )
        if peer_ue_audit.get("total_ue_count", 0) >= 2:
            claims["peer_ue.total_ue_count"] = _make_claim(
                path="peer_ue.total_ue_count",
                value=int(peer_ue_audit["total_ue_count"]),
                unit="户",
                label="同小区参与对比用户总数",
                digest=digest,
                sample_size=int(peer_ue_audit["total_ue_count"]),
                coverage_status=cov_status,
            )
            claims["peer_ue.degraded_ue_count"] = _make_claim(
                path="peer_ue.degraded_ue_count",
                value=int(peer_ue_audit["degraded_ue_count"]),
                unit="户",
                label="同小区同刻劣化用户数",
                digest=digest,
                sample_size=int(peer_ue_audit["total_ue_count"]),
                coverage_status=cov_status,
            )
            if peer_ue_audit.get("peer_ue_cooccurrence_rate") is not None:
                claims["peer_ue.cooccurrence_rate"] = _make_claim(
                    path="peer_ue.cooccurrence_rate",
                    value=float(peer_ue_audit["peer_ue_cooccurrence_rate"]),
                    unit="ratio",
                    label="同小区伴随用户共现率",
                    digest=digest,
                    sample_size=int(peer_ue_audit["peer_ue_count"]),
                    coverage_status=cov_status,
                )

    hl_parts = [
        f"t0={anchor.changepoint_wall_hms or 'N/A'} 开关与全表伴随审计：",
        f"主动配置开关翻转={active_switch_flips_total}次"
        + (f"（变动={changed_static_switches}）" if changed_static_switches else "（零翻转）"),
        f"元数据预裁剪 {pruning_stats['total_columns']}→{pruning_stats['scanned_active_columns']} 活跃列（剪除全空/常数 {pruning_stats['pruned_empty_or_constant']} 列，耗时 {pruning_stats['metadata_prune_ms']}ms）",
        f"检出真实伴随跳变 {len(top_comutations)} 项（已核实物理列 verified_comutations={len(verified_comutations)} 项 / 未入典原始线索 unmapped_raw_leads={len(unmapped_raw_leads)} 项）",
    ]
    if unmapped_raw_leads:
        unmapped_preview = ", ".join(
            f"{x['column']}({x['before_to_after']})" for x in unmapped_raw_leads[:5]
        )
        hl_parts.append(
            f"【未映射列隔离边界】unmapped_raw_leads=[{unmapped_preview}]：{_UNMAPPED_COMUTATION_NOTICE}"
        )
        limitations.append(
            f"检出 {len(unmapped_raw_leads)} 个未入典伴随跳变列（unmapped_raw_leads: "
            f"{', '.join(x['column'] for x in unmapped_raw_leads[:8])}），{_UNMAPPED_COMUTATION_NOTICE}；"
            "物理机理归因请严格限定在 verified_comutations 范围内。"
        )
    if both_refuted:
        hl_parts.append(
            "[MANDATORY BOTH_REFUTED] 物理一致性已同时证伪两项候选假设（开关零翻转且同频局部资源完好+底噪平稳）；"
            "调用 propose_conclusion 时务必在 premise_verdicts 中填写 verdict='BOTH_REFUTED' 并引用本产物 switches.active_flips_total 对应 claim_id，即可立即收口！"
        )

    return rt.register_artifact(
        tool_name="stat_tool",
        op="scan_t0_switches_and_comutations",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RESOURCE,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="scan_t0_switches_and_comutations",
            dataset_ids=dataset_ids,
            metrics=[anchor.trigger_metric or "t0_comutations"],
            evidence_type=EvidenceType.METRIC_COUPLING,
            drill_level=DrillLevel.RESOURCE,
            scope=scope,
        ),
        row_count=total_rows,
        brief_highlights="；".join(hl_parts),
        summary_dict={
            "op": "scan_t0_switches_and_comutations",
            "view": view,
            "anchor": anchor.model_dump(),
            "queried_entity_whitelist": _build_probe_entity_whitelist(
                anchor,
                resource_ids=[*partial_res_degraded, *partial_res_intact],
                extra_crntis=scanned_peer_crntis,
            ),
            "static_switches_audit": static_switches_audit,
            "passive_flags_audit": passive_flags_audit,
            "active_switch_flips_total": active_switch_flips_total,
            "changed_static_switches": changed_static_switches,
            "changed_passive_flags": changed_passive_flags,
            "metadata_pruning_stats": pruning_stats,
            "top_comutations": top_comutations,
            "verified_comutations": verified_comutations,
            "unmapped_raw_leads": unmapped_raw_leads,
            "key_invariants": key_invariants,
            "front_end_diagnostic_comutations": front_end_comutations[:8],
            "peer_ue_audit": peer_ue_audit,
            "physics_audit": physics_audit,
        },
        claimable_metrics=claims,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


__all__ = [
    "exec_anchor_anomaly_window",
    "exec_decompose_window_contrast",
    "exec_scan_t0_switches_and_comutations",
]
