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


def _format_t0_desc(t0_wall: str | None, t0_rad: str | None) -> str:
    """去重拼接变点墙钟与空口 SFN/Slot（避免 09:20:16 / 09:20:16 (SFN 600, Slot 0) 重复）。"""
    w = str(t0_wall or "").strip()
    r = str(t0_rad or "").strip()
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
    if not desc or desc == "N/A":
        return "t0"
    return f"t0 {desc}"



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
        return raw_anchor
    if isinstance(raw_anchor, dict) and raw_anchor.get("ref_ts_ms") and raw_anchor.get("anom_ts_ms"):
        try:
            return ContrastAnchor.model_validate(raw_anchor)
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
    l1_candidates = ("instBfSinrGain[2]", "instBfSinrGain[0]", "usrRsrp", "preSinr", "taValue", "srsUeNiDb", "cheReliaRho[0]")

    if req_view and _view_exists(con, req_view):
        cols = _describe_view_cols(con, req_view)
        if req_metric:
            rm = _resolve_col_name(req_metric, cols)
            if rm:
                return req_view, rm, cols
            # 允许传数组族基名（如 instBfSinrGain -> instBfSinrGain[0]）
            arr_hits = sorted(c for c in cols if c.lower().startswith(req_metric.lower() + "["))
            if arr_hits:
                return req_view, arr_hits[0], cols
        cand_list = l2_candidates if "l2" in req_view else l1_candidates
        for c in cand_list:
            rm = _resolve_col_name(c, cols)
            if rm:
                return req_view, rm, cols

    # 若未指定视图但指定了指标，优先在包含该指标的视图中匹配
    if req_metric:
        search_order = [v for v in ("v_l2_537_valid", "v_l1_srs_valid", "v_l1_ue_sounding_round") if v in avail_views]
        for v in search_order:
            cols = _describe_view_cols(con, v)
            rm = _resolve_col_name(req_metric, cols)
            if rm:
                return v, rm, cols
            arr_hits = sorted(c for c in cols if c.lower().startswith(req_metric.lower() + "["))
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
) -> ToolArtifact | None:
    """产出带有 [W_ref | t0 | W_anom] 变点竖线的原生 ECharts 时序图。"""
    if (not xs_wall and not xs_ts_ms) or not ys:
        return None
    n = len(ys)
    max_pts = 1500
    if n > max_pts:
        step = (n - 1) / float(max_pts - 1)
        idxs = [int(round(i * step)) for i in range(max_pts)]
    else:
        idxs = list(range(n))

    zh = rt.catalog.get_semantic_card(metric_name).get("zh_name") or metric_name
    t0_label = anchor.changepoint_wall_hms or (xs_wall[len(xs_wall) // 2] if xs_wall else "t0")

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

    x_unit: Literal["slot", "epoch_ms"]
    if use_numeric_ts:
        series_data: list[list[Any]] = [[float(parsed_ts[i]), round(ys[i], 4)] for i in idxs]
        x_unit = "epoch_ms"
        cp_ts = anchor.changepoint_ts_ms
        if cp_ts is not None and not isinstance(cp_ts, bool) and math.isfinite(float(cp_ts)):
            t0_x_slot = float(cp_ts)
        else:
            t0_x_slot = float(parsed_ts[n // 2])
        x_axis_name = "时间 (HH:MM:SS)"
    else:
        series_data = [[i, round(ys[i], 4)] for i in idxs]
        x_unit = "slot"
        if anchor.changepoint_wall_hms and xs_wall and anchor.changepoint_wall_hms in xs_wall:
            t0_x_slot = float(xs_wall.index(anchor.changepoint_wall_hms))
        else:
            t0_x_slot = float(n // 2)
        x_axis_name = "样本序号"

    mark_lines: list[ChartMarkLine] = [
        ChartMarkLine(
            x_slot=t0_x_slot,
            kind="changepoint",
            label=_format_t0_markline_label(t0_label, anchor.changepoint_sfn_slot),
            grid_index=0,
        )
    ]
    clean_unit = _clean_display_unit(unit)
    t0_desc = _format_t0_desc(t0_label, anchor.changepoint_sfn_slot)
    labels = rt.get_dataset_labels(dataset_ids, mounts)
    ref_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "W_ref"
    anom_lbl = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "W_anom"
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=f"{zh} 变点定锚时序图（t0={t0_label}）",
        subtitle=f"正常基线窗 {ref_lbl} vs 异常劣化窗 {anom_lbl} · {anchor.changepoint_sfn_slot or ''}".strip(" ·"),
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
    )
    qfp = compute_query_fingerprint(
        {
            "tool": "render_chart",
            "op": "anchor_anomaly_window_chart",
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
        brief_highlights=f"已生成 {zh} 变点定锚时序图（t0={t0_desc}，共 {len(series_data)} 点）",
        summary_dict={
            "chart_mode": "anchor_anomaly_window",
            "metric": metric_name,
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": t0_label,
            "changepoint_sfn_slot": anchor.changepoint_sfn_slot,
            "title": spec.title,
        },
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
) -> ToolArtifact | None:
    """产出带有 t0 变点竖线的原生 ECharts 多曲线时序散点图（用于 4-stream bfgain 或分 resourceId 对比）。"""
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
            step = (len(pts) - 1) / float(max_pts_per_series - 1)
            pts = [pts[int(round(i * step))] for i in range(max_pts_per_series)]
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

    t0_label = anchor.changepoint_wall_hms or "t0"
    t0_desc = _format_t0_desc(t0_label, anchor.changepoint_sfn_slot)
    clean_unit = _clean_display_unit(unit)
    eff_y_name = f"{y_axis_name} ({clean_unit})" if (clean_unit and f"({clean_unit})" not in y_axis_name) else y_axis_name
    x_axis_name = "时间 (HH:MM:SS)" if x_unit == "epoch_ms" else "样本序号"

    mark_lines: list[ChartMarkLine] = [
        ChartMarkLine(
            x_slot=t0_x_slot,
            kind="changepoint",
            label=_format_t0_markline_label(t0_label, anchor.changepoint_sfn_slot),
            grid_index=0,
        )
    ]
    labels = rt.get_dataset_labels(dataset_ids, mounts)
    ref_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "W_ref"
    anom_lbl = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "W_anom"
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=title,
        subtitle=f"正常基线窗 {ref_lbl} vs 异常劣化窗 {anom_lbl} · {anchor.changepoint_sfn_slot or ''}".strip(" ·"),
        x_axis_name=x_axis_name,
        y_axes=[{"name": eff_y_name}],
        series=series_specs,
        mark_lines=mark_lines,
        dataset_labels=labels,
        drill_level=drill_level,
        coverage_status="complete",
        x_unit=x_unit,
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
        brief_highlights=f"已生成 {title}（t0={t0_desc}，{len(series_specs)} 条曲线，共 {total_pts} 点）",
        summary_dict={
            "chart_mode": op_tag,
            "metrics": metrics,
            "series_count": len(series_specs),
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": t0_label,
            "changepoint_sfn_slot": anchor.changepoint_sfn_slot,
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
) -> ToolArtifact | None:
    """查询并产出 instBfSinrGain[0..K-1] 多流时序散点图（带 t0 变点竖线）。"""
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

    t0_label = anchor.changepoint_wall_hms or "t0"
    bf_unit = _clean_display_unit(_get_field_unit_safe(rt, bf_cols[0], view)) or "dB"
    k_cnt = len(series_entries)
    return _emit_multi_series_anchor_chart(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        op_tag=op_tag,
        title=f"各空间流赋形增益 instBfSinrGain[0..{k_cnt - 1}] 变点对比时序图（t0={t0_label}）",
        y_axis_name="赋形增益 instBfSinrGain",
        unit=bf_unit,
        series_entries=series_entries,
        anchor=anchor,
        digest=digest,
        metrics=bf_cols,
        x_unit=x_unit,
        fallback_t0_x=fallback_t0_x,
        drill_level=DrillLevel.CELL,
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
) -> ToolArtifact | None:
    """查询并产出按 resourceId 分组着色的多曲线时序散点图（带 t0 变点竖线）。"""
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
    t0_label = anchor.changepoint_wall_hms or "t0"
    return _emit_multi_series_anchor_chart(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        op_tag=op_tag,
        title=f"分 resourceId {zh} ({real_m}) 变点对比时序图（t0={t0_label}）",
        y_axis_name=zh,
        unit=unit_m,
        series_entries=series_entries,
        anchor=anchor,
        digest=digest,
        metrics=[real_m],
        x_unit=x_unit,
        fallback_t0_x=fallback_t0_x,
        drill_level=DrillLevel.RESOURCE,
    )



def _build_probe_entity_whitelist(
    anchor: ContrastAnchor,
    *,
    resource_ids: Sequence[int] | None = None,
    extra_crntis: Sequence[int] | None = None,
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
    """现象定锚算子：在 ts_epoch_ms 轴上定位最优单变点 t0 与 [W_ref, W_anom]，返回 ContrastAnchor + 标记时序图。"""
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

        clean_where = validate_where_fragment(where_raw, view=view) if where_raw else "TRUE"

        # 若用户传入向量族基名（如 instBfSinrGain），自动扫描全部展开流 [0..K-1] 并选中变点幅度最大的流
        candidate_metrics = [real_metric]
        if req_metric and "[" not in req_metric:
            arr_cols = sorted(
                (c for c in col_types if re.fullmatch(rf"{re.escape(req_metric)}\[\d+\]", c, re.IGNORECASE)),
                key=lambda x: int(re.search(r"\[(\d+)\]", x).group(1)),  # type: ignore[union-attr]
            )
            if len(arr_cols) >= 2:
                candidate_metrics = arr_cols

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

        best_bundle: dict[str, Any] | None = None
        for cand_m in candidate_metrics:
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

            ts_list: list[float] = []
            wall_list: list[str] = []
            radio_list: list[str] = []
            cell_set: set[str] = set()
            crnti_set: set[int] = set()
            ambr_set: set[str] = set()
            y_list: list[float] = []
            for r_ts, r_wall, r_rad, r_cell, r_crnti, r_ambr, r_y in rows:
                if r_ts is None or r_y is None:
                    continue
                fy = float(r_y)
                if not math.isfinite(fy) or (sent_c and fy in sent_c):
                    continue
                if is_dbm_c and not (LINEAR_POWER_MIN_DBM <= fy <= LINEAR_POWER_MAX_DBM):
                    continue
                ts_list.append(float(r_ts))
                wall_list.append(str(r_wall or "").strip())
                radio_list.append(str(r_rad or "").strip())
                if r_cell:
                    cell_set.add(str(r_cell))
                if r_crnti is not None:
                    try:
                        crnti_set.add(int(r_crnti))
                    except (TypeError, ValueError):
                        pass
                if r_ambr and str(r_ambr).strip() and str(r_ambr).upper() != "UNKNOWN":
                    ambr_set.add(str(r_ambr).strip())
                y_list.append(fy)

            if len(y_list) < 4:
                continue
            cp_idx, cp_score = _detect_optimal_changepoint_idx(y_list, min_seg=min_seg, preferred_sign=pref_sign)
            ref_y = y_list[:cp_idx]
            anom_y = y_list[cp_idx:]
            if not ref_y or not anom_y:
                continue
            vb, p50_b = _summarize_group(ref_y, is_dbm=is_dbm_c)
            va, p50_a = _summarize_group(anom_y, is_dbm=is_dbm_c)
            cd = _fast_cliffs_delta(ref_y, anom_y)
            ev = rt.catalog.evaluate_metric_shift(cand_m, vb, va, cliffs_delta=cd, source_type=st, mode="changepoint")
            cand_rank = (1 if ev["verdict"] == "DEGRADED" else 0, abs(va - vb), cp_score)
            if best_bundle is None or cand_rank > best_bundle["rank"]:
                best_bundle = {
                    "rank": cand_rank,
                    "metric": cand_m,
                    "is_dbm": is_dbm_c,
                    "ts_list": ts_list,
                    "wall_list": wall_list,
                    "radio_list": radio_list,
                    "cell_keys": sorted(cell_set)[:8],
                    "crntis": sorted(crnti_set)[:8],
                    "ambrs": sorted(ambr_set)[:8],
                    "y_list": y_list,
                    "cp_idx": cp_idx,
                    "cp_score": cp_score,
                    "ref_y": ref_y,
                    "anom_y": anom_y,
                    "val_before": vb,
                    "val_after": va,
                    "p50_before": p50_b,
                    "p50_after": p50_a,
                    "cliffs_delta": cd,
                    "shift_eval": ev,
                }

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

        unit = _clean_display_unit(_get_field_unit_safe(rt, m_best, view)) or ("dBm" if best_bundle["is_dbm"] else "")
        diff_unit = "dB" if unit.lower() == "dbm" else unit
        zh = rt.catalog.get_semantic_card(m_best, st).get("zh_name") or m_best
        vb = best_bundle["val_before"]
        va = best_bundle["val_after"]
        delta = va - vb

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
        )
        emitted_charts: list[ToolArtifact] = [chart_art] if chart_art is not None else []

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
            )
            if res_multi_art is not None:
                emitted_charts.append(res_multi_art)

        child_refs, child_ids = _pack_child_chart_refs(emitted_charts)

        n_ref = len(best_bundle["ref_y"])
        n_anom = len(best_bundle["anom_y"])
        n_tot = n_ref + n_anom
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

        hl = (
            f"定锚 {zh}({m_best}) 变点 t0={_format_t0_desc(t0_wall, t0_rad)}："
            f"W_ref={vb:.2f}{unit} (n={n_ref}) → W_anom={va:.2f}{unit} (n={n_anom})，"
            f"Δ={delta:+.2f}{diff_unit}，Cliff's δ={best_bundle['cliffs_delta']:+.3f}，"
            f"极性裁决={best_bundle['shift_eval']['verdict']}。"
        )

        summary = {
            "op": "anchor_anomaly_window",
            "view": view,
            "metric": m_best,
            "unit": unit,
            "diff_unit": diff_unit,
            "anchor": anchor.model_dump(),
            "queried_entity_whitelist": _build_probe_entity_whitelist(anchor),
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
        return ContrastAnchor(
            anchor_id=str(params.get("anchor_id") or "anc_inline"),
            ref_ts_ms=(float(r0[0]), float(r0[1])),
            anom_ts_ms=(float(a0[0]), float(a0[1])),
            changepoint_ts_ms=float(params["changepoint_ts_ms"]) if params.get("changepoint_ts_ms") is not None else float(a0[0]),
            changepoint_wall_hms=params.get("changepoint_wall_hms"),
            changepoint_sfn_slot=params.get("changepoint_sfn_slot"),
            trigger_metric=params.get("metric_col") or params.get("metric"),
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
    return ContrastAnchor.model_validate(anc_art.summary_dict["anchor"])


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

        # ── Part A: L2 537 跨维拆解 ──────────────────────────────────────────
        if meta.get("has_l2") and _view_exists(con, "v_l2_537_valid"):
            l2_cols = _describe_view_cols(con, "v_l2_537_valid")
            w_l2 = validate_where_fragment(where_raw, view="v_l2_537_valid") if where_raw else "TRUE"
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
            w_l1 = validate_where_fragment(where_raw, view="v_l1_srs_valid") if where_raw else "TRUE"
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

            # 3) 按 symIdx x ktcIdx 对比底噪分布（若存在）
            tf_ni_contrast: list[dict[str, Any]] = []
            sym_col = _resolve_col_name("symIdx", l1_cols)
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
                for key in sorted(set(ref_tf.keys()) | set(anom_tf.keys()))[:24]:
                    vr = ref_tf.get(key)
                    va = anom_tf.get(key)
                    tf_ni_contrast.append(
                        {
                            "symIdx": key[0],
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


def _prune_columns_via_parquet_metadata(
    con: duckdb.DuckDBPyConnection,
    parquet_paths: list[str],
    all_cols: dict[str, str],
    catalog: Any,
    *,
    exclude_cols_lower: set[str],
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
        if cname.lower() in exclude_cols_lower:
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

        view = "v_l1_srs_valid" if (meta.get("has_l1") and _view_exists(con, "v_l1_srs_valid")) else "v_l2_537_valid"
        if not _view_exists(con, view):
            raise ValueError(f"scan_t0_switches_and_comutations 无可用视图（available={meta.get('available_views')}）")
        st = "l2_537" if "l2" in view else "l1_srs"
        pq_paths = l2_main_paths if st == "l2_537" else l1_main_paths

        all_cols = _describe_view_cols(con, view)
        clean_where = validate_where_fragment(where_raw, view=view) if where_raw else "TRUE"
        w_ref, w_anom = _resolve_anchor_window_filters(con, view, all_cols, anchor, clean_where)
        ts_col = "ts_epoch_ms" if "ts_epoch_ms" in all_cols else ("radio_slot" if "radio_slot" in all_cols else "file_row_id")

        # ── Pass A: 控制面主动配置开关 vs 运行态被动标志严格分层审计 ───────
        static_switch_cols: list[str] = []
        passive_flag_cols: list[str] = []
        for cname in all_cols:
            if cname.lower() in {"dataset_id", "file_id", "cell_key", "crnti", "role_arm", "alias_label", "flow_status", "csv_structure_status", "ts_epoch_ms", "ts_rel_sec", "wall_time_hms", "radio_time_label"}:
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
                in_cells = ", ".join(f"'{c}'" for c in anchor.cell_keys)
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

        for item in top_comutations:
            if item["column"].lower() == "srsuenidb" and item["verdict"] == "DEGRADED":
                ni_degraded = True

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
            zh = item["zh_name"]
            n_tot_c = item["n_ref"] + item["n_anom"]
            claims[f"comut.{col}.delta"] = _make_claim(
                path=f"comut.{col}.delta",
                value=item["delta"],
                unit=item["diff_unit"],
                label=f"{zh} 变点前后差值 ({item['verdict']})",
                digest=digest,
                sample_size=n_tot_c,
                coverage_status=cov_status,
            )
            if len(claims) < 42:
                claims[f"comut.{col}.val_before"] = _make_claim(
                    path=f"comut.{col}.val_before",
                    value=item["val_before"],
                    unit=item["unit"],
                    label=f"{zh} 正常窗实测值",
                    digest=digest,
                    sample_size=item["n_ref"],
                    coverage_status=cov_status,
                )
                claims[f"comut.{col}.val_after"] = _make_claim(
                    path=f"comut.{col}.val_after",
                    value=item["val_after"],
                    unit=item["unit"],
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
        f"检出真实伴随跳变 {len(top_comutations)} 项",
    ]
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
