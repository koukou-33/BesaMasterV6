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

import datetime as dt
import math
import re
import time
from pathlib import Path
from typing import Any, Literal, Sequence

import duckdb

from ..data.header_norm import sql_ident
from ..data.metrics import LINEAR_POWER_MAX_DBM, LINEAR_POWER_MIN_DBM
from ..reporting.chart_provenance import (
    build_provenance_select_exprs,
    downsample_xy_with_provenance,
    extract_provenance_from_tuple,
    normalize_series_provenance,
    resolve_chart_file_map,
)
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    ChartMarkLine,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ContrastAnchor,
    DrillLevel,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint
from .stat_tools import (
    _describe_view_cols,
    _detect_is_dbm,
    _get_field_unit_safe,
    _get_sentinels_set,
    _resolve_col_name,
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



def _resolve_probe_file_map(
    rt: ToolRuntime,
    dataset_ids: Sequence[str],
    meta: dict[str, Any] | None,
    file_idx_map: dict[str, int] | None,
) -> dict[int, str]:
    """统一解析探针自动子图的 `ChartSpec.file_map: dict[int, str]`（缺 `meta` 时回退查 `rt.db.list_source_files`）。"""
    extra_fid_labels: dict[str, str] = {}
    if not (isinstance(meta, dict) and isinstance(meta.get("file_map"), dict) and meta.get("file_map")):
        for did in dataset_ids or ():
            try:
                for sf in rt.db.list_source_files(str(did)) or []:
                    if isinstance(sf, dict):
                        fid = str(sf.get("file_id") or "").strip()
                        uri = str(sf.get("original_uri") or sf.get("display_name") or "").strip()
                    else:
                        fid = str(getattr(sf, "file_id", "") or "").strip()
                        uri = str(getattr(sf, "original_uri", "") or getattr(sf, "display_name", "") or "").strip()
                    if fid and uri:
                        extra_fid_labels[fid] = Path(uri).name
            except Exception:
                continue
    return resolve_chart_file_map(
        meta,
        extra_file_map=extra_fid_labels if extra_fid_labels else None,
        file_idx_map=file_idx_map,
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
    series_entries: Sequence[tuple[Any, ...]],
    anchor: ContrastAnchor,
    digest: str,
    metrics: list[str],
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms",
    fallback_t0_x: float | None = None,
    drill_level: DrillLevel = DrillLevel.CELL,
    scs_khz: int | None = None,
    file_map: dict[int, str] | None = None,
) -> ToolArtifact | None:
    """产出带有 t0 变点竖线的原生 ECharts 多曲线时序散点图（含点级 csv_times/pointers/file_map 溯源；无单变点时自动切换全窗时序图且不画伪造 t0 竖线）。"""
    max_pts_per_series = 1000
    series_specs: list[ChartSeriesSpec] = []
    all_xs: list[float] = []
    total_pts = 0

    for entry in series_entries:
        sid = str(entry[0])
        sname = str(entry[1])
        xs_raw = entry[2]
        ys_raw = entry[3]
        ct_raw = entry[4] if len(entry) >= 5 else None
        ptr_raw = entry[5] if len(entry) >= 6 else None
        has_ct_in = ct_raw is not None and len(ct_raw) == len(xs_raw)
        has_ptr_in = ptr_raw is not None and len(ptr_raw) == len(xs_raw)

        xs_clean: list[float] = []
        ys_clean: list[float] = []
        ct_clean: list[Any] = []
        ptr_clean: list[Any] = []
        for idx_pt, (xv, yv) in enumerate(zip(xs_raw, ys_raw)):
            if isinstance(xv, bool) or isinstance(yv, bool):
                continue
            try:
                fx = float(xv)
                fy = float(yv)
            except (TypeError, ValueError):
                continue
            if not (math.isfinite(fx) and math.isfinite(fy)):
                continue
            xs_clean.append(fx)
            ys_clean.append(round(fy, 4))
            if has_ct_in:
                ct_clean.append(ct_raw[idx_pt])
            if has_ptr_in:
                ptr_clean.append(ptr_raw[idx_pt])
        if not xs_clean:
            continue
        xs_ds, ys_ds, ct_ds, ptr_ds = downsample_xy_with_provenance(
            xs_clean,
            ys_clean,
            ct_clean if has_ct_in else None,
            ptr_clean if has_ptr_in else None,
            max_points=max_pts_per_series,
        )
        pts = [[float(x), round(float(y), 4)] for x, y in zip(xs_ds, ys_ds)]
        out_ct, out_ptr = normalize_series_provenance(len(pts), ct_ds if has_ct_in else None, ptr_ds if has_ptr_in else None)
        all_xs.extend(p[0] for p in pts)
        total_pts += len(pts)
        series_specs.append(
            ChartSeriesSpec(
                series_id=sid,
                name=sname,
                channel_role="normal",
                data=pts,
                csv_times=out_ct,
                pointers=out_ptr,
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
        file_map=dict(file_map or {}),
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
    apply_anchor_scope: bool = True,
) -> str:
    """将用户 WHERE 条件适配到目标视图，并在未显式限定 crnti/cell_key 时默认拼入 anchor.crntis 与 anchor.cell_keys 过滤。

    彻底杜绝多用户小区场景下异常 UE（如 crnti=1001, -120.5 dBm）与同小区正常 peer UE（如 crnti=1002, -83.0 dBm）
    在 where_raw=='' 时被混池稀释；跨层视图若锚点实体无交集则安全回退。显式全小区 peer 审计可传 `apply_anchor_scope=False`。
    """
    base_where = ""
    if where_raw:
        try:
            cand = validate_where_fragment(where_raw, view=target_view)
            con.execute(f"SELECT 1 FROM {target_view} WHERE ({cand}) LIMIT 0")
            base_where = cand
        except Exception:
            base_where = ""

    if not apply_anchor_scope:
        return base_where or "TRUE"

    has_crnti_pred = bool(re.search(r"(?<![A-Za-z0-9_])crnti(?![A-Za-z0-9_])", base_where, re.IGNORECASE))
    has_cell_pred = bool(re.search(r"(?<![A-Za-z0-9_])cell_key(?![A-Za-z0-9_])", base_where, re.IGNORECASE))

    crnti_col = _resolve_col_name("crnti", target_cols)
    cell_col = _resolve_col_name("cell_key", target_cols)
    is_stitched_single_ue = bool(getattr(anchor, "treat_crntis_as_single_ue", False))

    crnti_clause: str | None = None
    if not has_crnti_pred and anchor.crntis and crnti_col and not (is_stitched_single_ue and len(anchor.crntis) >= 16):
        in_u = ", ".join(str(int(u)) for u in anchor.crntis[:16])
        crnti_clause = f"TRY_CAST({sql_ident(crnti_col)} AS BIGINT) IN ({in_u})"

    cell_clause: str | None = None
    if not has_cell_pred and anchor.cell_keys and cell_col:
        in_c = ", ".join("'" + str(c).replace("'", "''") + "'" for c in anchor.cell_keys[:8])
        cell_clause = f"CAST({sql_ident(cell_col)} AS VARCHAR) IN ({in_c})"

    anchor_parts = [p for p in (crnti_clause, cell_clause) if p]
    if not anchor_parts:
        return base_where or "TRUE"

    def _join_where(b: str, extras: list[str]) -> str:
        if b and extras:
            return f"({b}) AND " + " AND ".join(extras)
        if b:
            return b
        if extras:
            return " AND ".join(extras)
        return "TRUE"

    combined = _join_where(base_where, anchor_parts)
    try:
        hit = con.execute(f"SELECT 1 FROM {target_view} WHERE ({combined}) LIMIT 1").fetchone()
        if hit is not None:
            return combined
    except Exception:
        pass

    # 若跨层视图（如 L1 锚点切到 L2 视图）同时加 cell_key+crnti 无命中，尝试仅保留 crnti 过滤，仍无命中再回退 base_where / TRUE
    if crnti_clause and cell_clause:
        crnti_only = _join_where(base_where, [crnti_clause])
        try:
            hit2 = con.execute(f"SELECT 1 FROM {target_view} WHERE ({crnti_only}) LIMIT 1").fetchone()
            if hit2 is not None:
                return crnti_only
        except Exception:
            pass
        cell_only = _join_where(base_where, [cell_clause])
        try:
            hit3 = con.execute(f"SELECT 1 FROM {target_view} WHERE ({cell_only}) LIMIT 1").fetchone()
            if hit3 is not None:
                return cell_only
        except Exception:
            pass

    return base_where or "TRUE"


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
    meta: dict[str, Any] | None = None,
) -> ToolArtifact | None:
    """查询并产出 instBfSinrGain[0..K-1] 多流时序散点图（带 t0 变点竖线与点级溯源；无单变点时输出全窗时序图）。"""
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
    prov_exprs = build_provenance_select_exprs(col_types.keys())
    prov_sel = ", ".join(prov_exprs)
    rows = con.execute(
        f"""
        SELECT TRY_CAST({tsq} AS DOUBLE), {sel_cols}, {prov_sel}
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
    per_ct: list[list[Any]] = [[] for _ in bf_cols]
    per_ptr: list[list[Any]] = [[] for _ in bf_cols]
    file_idx_map: dict[str, int] = {}
    prov_offset = 1 + len(bf_cols)
    for row in rows:
        r_ts = row[0]
        if r_ts is None or isinstance(r_ts, bool):
            continue
        fts = float(r_ts)
        if not math.isfinite(fts):
            continue
        ct_row, ptr_row = extract_provenance_from_tuple(row[prov_offset:], file_idx_map)
        for j, s_set in enumerate(sent_sets):
            yv = row[j + 1]
            if yv is None or isinstance(yv, bool):
                continue
            fy = float(yv)
            if not math.isfinite(fy) or (s_set and fy in s_set):
                continue
            per_xs[j].append(fts)
            per_ys[j].append(fy)
            per_ct[j].append(ct_row)
            per_ptr[j].append(ptr_row)

    series_entries: list[tuple[str, str, list[float], list[float], list[Any], list[Any]]] = []
    for j, col in enumerate(bf_cols):
        if not per_ys[j]:
            continue
        s_idx = int(re.search(r"\[(\d+)\]", col).group(1))  # type: ignore[union-attr]
        series_entries.append((f"stream_{s_idx}_{col}", f"流 {s_idx} ({col})", per_xs[j], per_ys[j], per_ct[j], per_ptr[j]))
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
    chart_file_map = _resolve_probe_file_map(rt, dataset_ids, meta, file_idx_map)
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
        file_map=chart_file_map,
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
    meta: dict[str, Any] | None = None,
) -> ToolArtifact | None:
    """查询并产出按 resourceId 分组着色的多曲线时序散点图（带 t0 变点竖线与点级溯源；无单变点时输出全窗时序图）。"""
    res_col = _resolve_col_name("resourceId", col_types)
    real_m = _resolve_col_name(metric_col, col_types)
    if not res_col or not real_m:
        return None
    ts_col = "ts_epoch_ms" if "ts_epoch_ms" in col_types else ("radio_slot" if "radio_slot" in col_types else "file_row_id")
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
    tsq = sql_ident(ts_col)
    rq = sql_ident(res_col)
    mq = sql_ident(real_m)
    prov_exprs = build_provenance_select_exprs(col_types.keys())
    prov_sel = ", ".join(prov_exprs)
    rows = con.execute(
        f"""
        SELECT TRY_CAST({tsq} AS DOUBLE), CAST({rq} AS INTEGER), TRY_CAST({mq} AS DOUBLE), {prov_sel}
        FROM {view}
        WHERE ({where_sql}) AND {tsq} IS NOT NULL AND {rq} IS NOT NULL AND {mq} IS NOT NULL
        ORDER BY TRY_CAST({tsq} AS DOUBLE) ASC
        """
    ).fetchall()
    if not rows:
        return None

    is_dbm = _detect_is_dbm(rt, real_m, view, None)
    sent_s = _get_sentinels_set(rt, real_m, view)
    by_rid: dict[int, tuple[list[float], list[float], list[Any], list[Any]]] = {}
    file_idx_map: dict[str, int] = {}
    for row in rows:
        r_ts, r_rid, r_val = row[0], row[1], row[2]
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
        ct_row, ptr_row = extract_provenance_from_tuple(row[3:], file_idx_map)
        if rid not in by_rid:
            by_rid[rid] = ([], [], [], [])
        by_rid[rid][0].append(fts)
        by_rid[rid][1].append(fy)
        by_rid[rid][2].append(ct_row)
        by_rid[rid][3].append(ptr_row)

    if len(by_rid) < 2:
        return None

    series_entries: list[tuple[str, str, list[float], list[float], list[Any], list[Any]]] = []
    for rid in sorted(by_rid.keys())[:8]:
        xs_r, ys_r, ct_r, ptr_r = by_rid[rid]
        if xs_r:
            series_entries.append((f"res_{rid}_{real_m}", f"resourceId={rid}", xs_r, ys_r, ct_r, ptr_r))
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
    chart_file_map = _resolve_probe_file_map(rt, dataset_ids, meta, file_idx_map)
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
        file_map=chart_file_map,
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
    from .anchor_detector import exec_anchor_anomaly_window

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



# ---------------------------------------------------------------------------
# OPT-13 零循环依赖向后兼容重导出（PEP 562 __getattr__）
# ---------------------------------------------------------------------------

_LAZY_REEXPORTS: dict[str, tuple[str, str]] = {
    "exec_anchor_anomaly_window": (".anchor_detector", "exec_anchor_anomaly_window"),
    "_emit_anchor_chart": (".anchor_detector", "_emit_anchor_chart"),
    "_emit_periodic_mutation_chart": (".anchor_detector", "_emit_periodic_mutation_chart"),
    "_metric_periodic_threshold": (".anchor_detector", "_metric_periodic_threshold"),
    "_scan_periodic_intra_frame_mutation": (".anchor_detector", "_scan_periodic_intra_frame_mutation"),
    "exec_decompose_window_contrast": (".window_decomposer", "exec_decompose_window_contrast"),
    "exec_scan_t0_switches_and_comutations": (".t0_comutation_scanner", "exec_scan_t0_switches_and_comutations"),
    "_prune_columns_via_parquet_metadata": (".t0_comutation_scanner", "_prune_columns_via_parquet_metadata"),
    "_SYSTEM_COORD_EXCLUDE_LOWER": (".t0_comutation_scanner", "_SYSTEM_COORD_EXCLUDE_LOWER"),
    "_UNMAPPED_COMUTATION_NOTICE": (".t0_comutation_scanner", "_UNMAPPED_COMUTATION_NOTICE"),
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
    "exec_anchor_anomaly_window",  # noqa: F822
    "exec_decompose_window_contrast",  # noqa: F822
    "exec_scan_t0_switches_and_comutations",  # noqa: F822
]
