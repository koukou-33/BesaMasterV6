"""自由探索自定义 ECharts 图表构建引擎（从 `chart_spec.py` 拆分模块化）。

包含以下高内聚子模块：
- 向量通配符展开 (`expand_vector_y_cols`) 与双面板规范化 (`_normalize_dual_panel_metrics`)；
- 散点图（单面板 / 双面板同步联动 + 恒等分面自动去重）；
- 条形图跨量纲防压扁保护（Decision 4A，已拆分至 `chart_bar_scales.py` 并在此重导出）；
- CDF（预计算透传与去重原始 ECDF）；
- 热力图（强约束 `visualMap.dimension = 2` 与多面板分面）；
- 环形饼图与统一 `build_custom_chart_spec()` 入口。
"""

from __future__ import annotations

import hashlib
import re
from typing import Any, Literal

from ..schemas import ChartSeriesSpec, DrillLevel, sanitize_json_value
from .chart_bar_scales import (  # noqa: F401
    _CUSTOM_EDITORIAL_PALETTE,
    _HOMOGENEOUS_ENTITY_XCOL_RE,
    _INTEGER_AXIS_RE,
    _MELTED_GENERIC_YCOL_RE,
    _MELTED_KPI_CAT_TOKEN_RE,
    _MELTED_KPI_XCOL_RE,
    _NON_FINITE_STRINGS,
    _CustomChartState,
    _append_subtitle_note,
    _base_custom_option,
    _build_custom_bar,
    _build_custom_bar_dual_y_axis,
    _build_custom_bar_normalized,
    _build_custom_bar_small_multiples,
    _build_custom_bar_standard,
    _clean_category_value,
    _cluster_by_scale,
    _column_has_any_value,
    _compute_category_x_axis_layout,
    _detect_bar_scale_protection,
    _detect_col_is_numeric,
    _downsample_category_indices,
    _downsample_xy_minmax,
    _downsample_xy_minmax_indices,
    _extract_category_units,
    _fmt_compact_bar_val,
    _is_integer_axis_metric,
    _is_melted_multi_kpi_bar,
    _make_bar_x_axis,
    _parse_finite_number,
    _record_missing_y_cols,
    _resolve_row_col,
    _sort_axis_categories,
    _sort_facet_keys,
)


# ============================================================================
# Constants & Vector / Dual-Panel Normalization
# ============================================================================

_CUSTOM_CHART_TYPES: frozenset[str] = frozenset({"scatter", "bar", "cdf", "heatmap", "pie"})

MAX_POINTS_PER_SERIES: int = 2500
GLOBAL_MAX_POINTS: int = 12000

_VECTOR_WILDCARD_RE = re.compile(r"^([^\[\]]+)\[\*\]$")
_VECTOR_RANGE_RE = re.compile(r"^([^\[\]]+)\[(\d+)(?:\.\.|-|,)(\d+)\]$")
_VECTOR_MEMBER_RE = re.compile(r"^([^\[\]]+)\[(\d+)\]$")


_CUSTOM_HEATMAP_COLORS: list[str] = [
    "#1e3a8a",
    "#0284c7",
    "#10b981",
    "#eab308",
    "#f97316",
    "#ef4444",
]

_PHYSICAL_AXIS_LABELS: dict[str, str] = {
    "ts_epoch_ms": "时间 (HH:MM:SS)",
    "wall_time_hms": "墙钟时间 (HH:MM:SS)",
    "ts_rel_sec": "相对时间 (秒)",
    "radio_slot": "空口帧-时隙 (SFN / Slot)",
    "slot_in_frame": "帧内时隙 (Slot 0~19)",
    "uesympos": "时隙内符号位置 (ueSymPos)",
    "symidx": "符号索引 (symIdx)",
    "frmnum": "系统帧号 (SFN)",
    "ktcidx": "梳齿索引 (ktcIdx)",
    "resourceid": "SRS 资源 (resourceId)",
}

_PRECOMPUTED_CDF_COL_RE = re.compile(
    r"^(?:e?cdf|cum_?prob|cume_?dist|cum_?pct|cum_?ratio|percentile|pct_?rank|cdf_?pct|cdf_?val|cumulative_?prob(?:ability)?)$",
    re.IGNORECASE,
)


def expand_vector_y_cols(
    y_cols: list[str] | tuple[str, ...],
    available_cols: list[str] | tuple[str, ...] | set[str] | None = None,
    *,
    active_vector_dims: dict[str, int] | None = None,
) -> list[str]:
    """展开 `y_cols` 中的多流向量通配符（如 `instBfSinrGain[*]`、`postSinrPerUe[0..3]`）。"""
    avail_list = [str(c).strip() for c in (available_cols or []) if str(c or "").strip()]
    dims_low: dict[str, int] = {}
    if isinstance(active_vector_dims, dict):
        for dk, dv in active_vector_dims.items():
            try:
                iv = int(dv)
            except (TypeError, ValueError):
                continue
            if iv > 0:
                dims_low[str(dk).strip().lower()] = iv

    avail_by_base: dict[str, list[tuple[int, str]]] = {}
    for col in avail_list:
        m = _VECTOR_MEMBER_RE.match(col)
        if m:
            avail_by_base.setdefault(m.group(1).strip().lower(), []).append((int(m.group(2)), col))
    for base_k in avail_by_base:
        avail_by_base[base_k].sort(key=lambda kv: (kv[0], kv[1]))

    expanded: list[str] = []
    seen_low: set[str] = set()

    def _push(name: str) -> None:
        nl = name.lower()
        if nl not in seen_low:
            seen_low.add(nl)
            expanded.append(name)

    for raw_item in y_cols or []:
        item = str(raw_item or "").strip()
        if not item:
            continue
        m_wc = _VECTOR_WILDCARD_RE.match(item)
        if m_wc:
            base = m_wc.group(1).strip()
            base_low = base.lower()
            k_dim = dims_low.get(base_low)
            matched = avail_by_base.get(base_low) or []
            if matched:
                if k_dim is not None and k_dim > 0:
                    filtered = [col for idx, col in matched if 0 <= idx < k_dim]
                    chosen = filtered if filtered else [col for _, col in matched]
                else:
                    chosen = [col for _, col in matched]
                for col in chosen:
                    _push(col)
            elif k_dim is not None and k_dim > 0:
                for idx in range(k_dim):
                    _push(f"{base}[{idx}]")
            else:
                _push(item)
            continue

        m_rng = _VECTOR_RANGE_RE.match(item)
        if m_rng:
            base = m_rng.group(1).strip()
            lo = int(m_rng.group(2))
            hi = int(m_rng.group(3))
            if hi < lo:
                lo, hi = hi, lo
            base_low = base.lower()
            matched_map = {idx: col for idx, col in (avail_by_base.get(base_low) or [])}
            for idx in range(lo, min(hi, lo + 63) + 1):
                _push(matched_map.get(idx, f"{base}[{idx}]"))
            continue

        _push(item)

    return expanded


def _normalize_dual_panel_metrics(
    dual_panel_metrics: Any | None,
    default_facet_col: str | None = None,
    primary_y_cols: list[str] | None = None,
) -> list[dict[str, Any]] | None:
    """将可选 `dual_panel_metrics` 规范化为 2 个面板配置 `[{"y_cols": [...], "label": str, "facet_col": str|None}, ...]`。"""
    if not dual_panel_metrics:
        return None

    clean_primary = [str(c).strip() for c in (primary_y_cols or []) if str(c or "").strip()]
    raw_panels: list[Any] = []
    if isinstance(dual_panel_metrics, str) and dual_panel_metrics.strip():
        if clean_primary:
            raw_panels = [clean_primary, [dual_panel_metrics.strip()]]
    elif isinstance(dual_panel_metrics, dict):
        for pair in (("top", "bottom"), ("upper", "lower"), ("panel_1", "panel_2"), ("panel1", "panel2"), ("p1", "p2")):
            if pair[0] in dual_panel_metrics and pair[1] in dual_panel_metrics:
                raw_panels = [dual_panel_metrics[pair[0]], dual_panel_metrics[pair[1]]]
                break
        if not raw_panels:
            vals = list(dual_panel_metrics.values())
            if len(vals) >= 2:
                raw_panels = vals[:2]
            elif len(vals) == 1 and clean_primary:
                raw_panels = [clean_primary, vals[0]]
    elif isinstance(dual_panel_metrics, (list, tuple)):
        items = [x for x in dual_panel_metrics if x is not None and (not isinstance(x, str) or x.strip())]
        if len(items) == 1 and clean_primary:
            raw_panels = [clean_primary, items[0]]
        elif len(items) >= 2:
            if (
                clean_primary
                and all(isinstance(x, str) for x in items)
                and not ({c.lower() for c in clean_primary} & {str(x).strip().lower() for x in items})
            ):
                raw_panels = [clean_primary, [str(x).strip() for x in items]]
            else:
                raw_panels = list(items[:2])

    if len(raw_panels) < 2:
        return None

    panels: list[dict[str, Any]] = []
    for idx, rp in enumerate(raw_panels[:2]):
        p_facet = default_facet_col
        p_label = ""
        p_ycols: list[str] = []
        if isinstance(rp, dict):
            raw_y = rp.get("y_cols") or rp.get("metrics") or rp.get("cols") or rp.get("y_col") or rp.get("metric")
            if isinstance(raw_y, (list, tuple)):
                p_ycols = [str(c).strip() for c in raw_y if str(c or "").strip()]
            elif raw_y:
                p_ycols = [str(raw_y).strip()]
            p_label = str(rp.get("label") or rp.get("title") or rp.get("y_axis_name") or "").strip()
            if "facet_col" in rp:
                fc_v = rp.get("facet_col")
                p_facet = str(fc_v).strip() if fc_v and str(fc_v).strip() else None
        elif isinstance(rp, (list, tuple)):
            p_ycols = [str(c).strip() for c in rp if str(c or "").strip()]
        elif isinstance(rp, str) and rp.strip():
            p_ycols = [rp.strip()]

        if not p_ycols:
            return None
        panels.append(
            {
                "panel_idx": idx,
                "y_cols": p_ycols,
                "label": p_label,
                "facet_col": p_facet,
            }
        )
    return panels


def _downsample_cdf_points(
    points: list[list[float]],
    max_points: int,
) -> tuple[list[list[float]], bool]:
    """单调 CDF 曲线确定性步长降采样，始终保留最小/最大端点（含 100% 尾点）。"""
    n = len(points)
    if n <= max_points:
        return points, False
    if max_points <= 2:
        return ([points[0]] if max_points == 1 else [points[0], points[-1]]), True

    out: list[list[float]] = [points[0]]
    inner_slots = max_points - 2
    step_span = (n - 2) / float(inner_slots + 1)
    prev_idx = 0
    for k in range(1, inner_slots + 1):
        idx = int(round(k * step_span))
        idx = max(prev_idx + 1, min(n - 2, idx))
        if idx >= n - 1:
            break
        out.append(points[idx])
        prev_idx = idx
    out.append(points[-1])
    return out[:max_points], True


def _format_physical_axis_name(col_name: str, *, short_ms: bool = False) -> str:
    clean = str(col_name or "").strip()
    low = clean.lower()
    if low == "ts_epoch_ms" and short_ms:
        return "时间 (HH:MM:SS.mmm)"
    return _PHYSICAL_AXIS_LABELS.get(low, clean)


def _extract_row_slot_sym(
    row: dict[str, Any],
    *,
    can_encode_slot: bool,
    can_encode_sym: bool,
    slots_per_subframe: int,
    slots_per_frame: int,
) -> tuple[float | None, int | None]:
    if not can_encode_slot:
        return None, None
    rs_val, _ = _parse_finite_number(_resolve_row_col(row, "radio_slot"))
    slot_num: float | None = None
    if rs_val is not None:
        slot_num = round(rs_val, 4)
    else:
        frm_val, _ = _parse_finite_number(_resolve_row_col(row, "frmNum"))
        if frm_val is not None:
            sfn = int(round(frm_val)) % 1024
            sl_in_frm, _ = _parse_finite_number(_resolve_row_col(row, "slot_in_frame"))
            if sl_in_frm is not None:
                sl_i = int(round(sl_in_frm))
            else:
                sf_v, _ = _parse_finite_number(_resolve_row_col(row, "subFrmNum"))
                sid_v, _ = _parse_finite_number(_resolve_row_col(row, "slotId"))
                if sf_v is not None and sid_v is not None:
                    sl_i = int(round(sf_v)) * slots_per_subframe + int(round(sid_v))
                elif sid_v is not None:
                    sl_i = int(round(sid_v))
                else:
                    sl_i = 0
            slot_num = float(sfn * slots_per_frame + sl_i)
    sym_num: int | None = None
    if slot_num is not None and can_encode_sym:
        sv, _ = _parse_finite_number(_resolve_row_col(row, "ueSymPos"))
        if sv is None:
            sv, _ = _parse_finite_number(_resolve_row_col(row, "symIdx"))
        if sv is not None:
            sym_num = int(round(sv))
    return slot_num, sym_num


def _series_pts_identical(pts_a: list[list[Any]], pts_b: list[list[Any]], *, x_is_numeric: bool) -> bool:
    if len(pts_a) != len(pts_b) or not pts_a:
        return False
    if x_is_numeric:
        sa = sorted(pts_a, key=lambda p: (float(p[0]), float(p[1])))
        sb = sorted(pts_b, key=lambda p: (float(p[0]), float(p[1])))
        for pa, pb in zip(sa, sb):
            if abs(float(pa[1]) - float(pb[1])) > 1e-6:
                return False
            if abs(float(pa[0]) - float(pb[0])) > 50.0:
                return False
        return True
    return pts_a == pts_b


def _extract_row_csv_time(row: dict[str, Any]) -> list[Any] | None:
    """提取逐行原始 CSV 时间八元组 `[uwDate, uwTime, frmNum, subFrmNum, slotVal, slotCol, symVal, symCol]`。"""
    raw_date = _resolve_row_col(row, "uwDate")
    date_s = str(raw_date).strip() if raw_date is not None and str(raw_date).strip() else None
    raw_time = _resolve_row_col(row, "uwTime")
    time_s = str(raw_time).strip() if raw_time is not None and str(raw_time).strip() else None

    frm_f, _ = _parse_finite_number(_resolve_row_col(row, "frmNum"))
    frm_i = int(round(frm_f)) if frm_f is not None else None

    subf_f, _ = _parse_finite_number(_resolve_row_col(row, "subFrmNum"))
    subf_i = int(round(subf_f)) if subf_f is not None else None

    slot_val: int | None = None
    slot_col: str | None = None
    for sc in ("slotId", "slotNo", "slotIdx"):
        sf, _ = _parse_finite_number(_resolve_row_col(row, sc))
        if sf is not None:
            slot_val = int(round(sf))
            slot_col = sc
            break

    sym_val: int | None = None
    sym_col: str | None = None
    for syc in ("ueSymPos", "symIdx"):
        syf, _ = _parse_finite_number(_resolve_row_col(row, syc))
        if syf is not None:
            sym_val = int(round(syf))
            sym_col = syc
            break

    if all(v is None for v in (date_s, time_s, frm_i, subf_i, slot_val)):
        return None
    return [date_s, time_s, frm_i, subf_i, slot_val, slot_col, sym_val, sym_col]


def _extract_row_pointer(
    row: dict[str, Any],
    file_idx_map: dict[str, int],
    *,
    fallback_slot: float | None,
    fallback_sym: int | None,
) -> list[int] | None:
    rec_f, _ = _parse_finite_number(_resolve_row_col(row, "record_id"))
    rid_f, _ = _parse_finite_number(_resolve_row_col(row, "file_row_id"))
    if rec_f is None and rid_f is None:
        return None
    rec_i = int(round(rec_f)) if rec_f is not None else -1
    rid_i = int(round(rid_f)) if rid_f is not None else -1
    raw_fid = _resolve_row_col(row, "file_id")
    fid_s = str(raw_fid).strip() if raw_fid is not None and str(raw_fid).strip() else ""
    f_idx = file_idx_map.setdefault(fid_s, len(file_idx_map)) if fid_s else 0
    rs_f, _ = _parse_finite_number(_resolve_row_col(row, "radio_slot"))
    r_slot = int(round(rs_f)) if rs_f is not None else (int(round(fallback_slot)) if fallback_slot is not None else 0)
    sym_i = fallback_sym if fallback_sym is not None else 0
    return [rec_i, f_idx, rid_i, r_slot, sym_i]


def _collect_scatter_panel_series(
    state: _CustomChartState,
    *,
    panel_y_cols: list[str],
    panel_facet: str | None,
    grid_idx: int,
    x_is_numeric: bool,
    x_cat_index: dict[str, int],
    can_encode_slot: bool,
    can_encode_sym: bool,
) -> tuple[list[tuple[int, str, str, list[list[Any]], list[list[Any]], list[Any], list[list[int]]]], list[str]]:
    """按分面与指标列组装散点面板序列，并自动去重恒等分面（W1-BUG-05），同时保留逐点原始 CSV 时间与行溯源指针。"""
    use_f = bool(panel_facet and _column_has_any_value(state.clean_rows, panel_facet))
    grps: dict[str, list[dict[str, Any]]] = {}
    f_vals: list[str] = []
    if use_f and panel_facet:
        raw_fk: list[str] = []
        seen_fk: set[str] = set()
        for r in state.clean_rows:
            fk, bad_f = _clean_category_value(_resolve_row_col(r, panel_facet))
            if bad_f:
                state.non_finite_cnt += 1
            fk_use = fk if fk is not None else "未分组"
            if fk_use not in seen_fk:
                seen_fk.add(fk_use)
                raw_fk.append(fk_use)
            grps.setdefault(fk_use, []).append(r)
        f_vals = _sort_axis_categories(
            raw_fk,
            numeric_sort=False,
            is_ambr=(panel_facet.lower() == "ambr"),
        )
    else:
        grps["__all__"] = state.clean_rows

    by_facet_y: dict[tuple[str, str], tuple[list[list[Any]], list[list[Any]], list[Any], list[list[int]]]] = {}
    g_order = f_vals if use_f else ["__all__"]
    for g_key in g_order:
        g_rows = grps.get(g_key, [])
        for yc in panel_y_cols:
            pts: list[list[Any]] = []
            s_pts: list[list[Any]] = []
            csv_ts: list[Any] = []
            ptrs: list[list[int]] = []
            any_ct = False
            any_ptr = False
            for r in g_rows:
                yv, bad_y = _parse_finite_number(_resolve_row_col(r, yc))
                if bad_y:
                    state.non_finite_cnt += 1
                if yv is None:
                    continue
                y_round = round(yv, 6)
                slot_num: float | None = None
                sym_num: int | None = None
                if x_is_numeric:
                    xv, bad_x = _parse_finite_number(_resolve_row_col(r, state.x_col))
                    if bad_x:
                        state.non_finite_cnt += 1
                    if xv is None:
                        continue
                    x_round = round(xv, 6)
                    slot_num, sym_num = _extract_row_slot_sym(
                        r,
                        can_encode_slot=can_encode_slot,
                        can_encode_sym=can_encode_sym,
                        slots_per_subframe=state.slots_per_subframe,
                        slots_per_frame=state.slots_per_frame,
                    )
                    if slot_num is not None:
                        state.has_slot_dim = True
                        if sym_num is not None:
                            state.has_sym_dim = True
                            pts.append([x_round, y_round, slot_num, sym_num])
                        else:
                            pts.append([x_round, y_round, slot_num])
                    else:
                        pts.append([x_round, y_round])
                    s_pts.append([x_round, y_round])
                else:
                    xc, bad_x = _clean_category_value(_resolve_row_col(r, state.x_col))
                    if bad_x:
                        state.non_finite_cnt += 1
                    if xc is None:
                        continue
                    pts.append([xc, y_round])
                    s_pts.append([x_cat_index.get(xc, 0), y_round])
                ct_item = _extract_row_csv_time(r)
                if ct_item is not None:
                    any_ct = True
                    state.has_csv_time = True
                csv_ts.append(ct_item)
                ptr_item = _extract_row_pointer(
                    r,
                    state.file_idx_map,
                    fallback_slot=slot_num,
                    fallback_sym=ct_item[6] if (ct_item is not None and ct_item[6] is not None) else sym_num,
                )
                if ptr_item is not None:
                    any_ptr = True
                ptrs.append(ptr_item if ptr_item is not None else [-1, 0, -1, 0, 0])
            if pts:
                by_facet_y[(g_key, yc)] = (
                    pts,
                    s_pts,
                    csv_ts if any_ct else [],
                    ptrs if any_ptr else [],
                )

    if use_f and panel_facet and len(f_vals) >= 2 and len(panel_y_cols) > 1:
        all_yc_identical = True
        any_non_empty = False
        for yc in panel_y_cols:
            facet_pts_list = [by_facet_y[(gk, yc)][0] for gk in f_vals if (gk, yc) in by_facet_y]
            if len(facet_pts_list) < 2:
                continue
            any_non_empty = True
            ref_pts = facet_pts_list[0]
            if not all(_series_pts_identical(ref_pts, other, x_is_numeric=x_is_numeric) for other in facet_pts_list[1:]):
                all_yc_identical = False
                break
        if any_non_empty and all_yc_identical:
            dedup_collected: list[tuple[int, str, str, list[list[Any]], list[list[Any]], list[Any], list[list[int]]]] = []
            for yc in panel_y_cols:
                first_quad = next((by_facet_y[(gk, yc)] for gk in f_vals if (gk, yc) in by_facet_y), None)
                if first_quad is not None:
                    dedup_collected.append(
                        (grid_idx, yc, yc, first_quad[0], first_quad[1], first_quad[2], first_quad[3])
                    )
            state.deduped_identical_facets.append(
                {
                    "grid_index": grid_idx,
                    "facet_col": panel_facet,
                    "collapsed_facet_count": len(f_vals),
                    "retained_series_count": len(dedup_collected),
                }
            )
            return dedup_collected, []

    collected: list[tuple[int, str, str, list[list[Any]], list[list[Any]], list[Any], list[list[int]]]] = []
    for g_key in g_order:
        for yc in panel_y_cols:
            quad = by_facet_y.get((g_key, yc))
            if quad is None:
                continue
            pts, s_pts, csv_ts, ptrs = quad
            if use_f:
                s_name = f"{g_key} · {yc}" if len(panel_y_cols) > 1 else str(g_key)
            else:
                s_name = yc
            collected.append((grid_idx, yc, s_name, pts, s_pts, csv_ts, ptrs))
    return collected, f_vals


def _make_scatter_x_axis(
    state: _CustomChartState,
    *,
    grid_idx: int,
    show_name: bool,
    x_is_numeric: bool,
    x_categories: list[str],
) -> dict[str, Any]:
    if x_is_numeric:
        axis_lbl: dict[str, Any] = {"color": "#94a3b8", "fontSize": 10.5, "hideOverlap": True}
        if state.x_is_epoch_ms:
            axis_lbl["formatter"] = (
                "{HH}:{mm}:{ss}.{SSS}"
                if (state.x_span_ms is not None and state.x_span_ms < 5000.0)
                else "{HH}:{mm}:{ss}"
            )
        ax: dict[str, Any] = {
            "type": "time" if state.x_is_epoch_ms else "value",
            "gridIndex": grid_idx,
            "scale": True,
            "name": (state.x_axis_name if show_name else ""),
            "nameLocation": "middle",
            "nameGap": 26,
            "nameTextStyle": {"fontSize": 11.5, "color": "#94a3b8"},
            "axisLine": {"lineStyle": {"color": "#334155"}},
            "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
            "axisLabel": axis_lbl,
        }
        if not state.x_is_epoch_ms and _is_integer_axis_metric(state.x_col):
            ax["minInterval"] = 1
        return ax
    cat_rot, cat_intv, cat_hide, cat_gap, _cat_bot = _compute_category_x_axis_layout(x_categories)
    cat_lbl: dict[str, Any] = {
        "color": "#94a3b8",
        "fontSize": 10.5,
        "rotate": cat_rot,
        "hideOverlap": cat_hide,
    }
    if cat_intv is not None:
        cat_lbl["interval"] = cat_intv
    return {
        "type": "category",
        "gridIndex": grid_idx,
        "data": x_categories,
        "name": (state.x_axis_name if show_name else ""),
        "nameLocation": "middle",
        "nameGap": cat_gap,
        "nameTextStyle": {"fontSize": 11.5, "color": "#94a3b8"},
        "axisLine": {"lineStyle": {"color": "#334155"}},
        "splitLine": {"show": False},
        "axisLabel": cat_lbl,
    }


def _append_dedup_facet_note(state: _CustomChartState) -> None:
    if state.deduped_identical_facets:
        dedup_note = "；".join(
            f"已自动去重恒等 {d['facet_col']} 分面({d['collapsed_facet_count']}→1)，保留 {d['retained_series_count']} 条独立流曲线"
            for d in state.deduped_identical_facets
        )
        state.subtitle = _append_subtitle_note(state.subtitle, dedup_note)


def _build_custom_scatter_dual_panel(
    state: _CustomChartState,
    *,
    x_is_numeric: bool,
    x_categories: list[str],
    x_cat_index: dict[str, int],
    can_encode_slot: bool,
    can_encode_sym: bool,
) -> dict[str, Any]:
    assert state.dual_panels is not None
    state.is_dual_panel = True
    state.panel_count_eff = 2
    raw_series_all: list[tuple[int, str, str, list[list[Any]], list[list[Any]], list[Any], list[list[int]]]] = []
    for p_idx, p_cfg in enumerate(state.dual_panels):
        p_col, p_fv = _collect_scatter_panel_series(
            state,
            panel_y_cols=p_cfg["y_cols"],
            panel_facet=p_cfg["facet_col"],
            grid_idx=p_idx,
            x_is_numeric=x_is_numeric,
            x_cat_index=x_cat_index,
            can_encode_slot=can_encode_slot,
            can_encode_sym=can_encode_sym,
        )
        raw_series_all.extend(p_col)
        if not p_col:
            state.empty_panels.append(p_idx)
        if p_idx == 0 and p_fv:
            state.facet_values = p_fv

    seen_ren: set[str] = set()
    for _gi, yc, _sn, _pts, _spts, _ct, _ptrs in raw_series_all:
        if yc.lower() not in seen_ren:
            seen_ren.add(yc.lower())
            state.rendered_y_cols.append(yc)
    _record_missing_y_cols(state, seen_ren)
    _append_dedup_facet_note(state)

    n_series_tot = max(1, len(raw_series_all))
    eff_cap = state.cap if (n_series_tot * state.cap <= state.global_cap) else max(2, state.global_cap // n_series_tot)

    ec_series: list[dict[str, Any]] = []
    legend_names: list[str] = []
    seen_leg: set[str] = set()
    all_num_xs: list[float] = []

    for g_idx, yc, s_name, pts, s_pts, csv_ts, ptrs in raw_series_all:
        state.points_before += len(pts)
        sel_idxs, did_ds = _downsample_xy_minmax_indices(pts, eff_cap, y_idx=1)
        if did_ds:
            state.any_downsampled = True
            ds_pts = [pts[i] for i in sel_idxs]
            ds_spec_pts = [s_pts[i] for i in sel_idxs]
            ds_csv_ts = [csv_ts[i] for i in sel_idxs] if csv_ts else []
            ds_ptrs = [ptrs[i] for i in sel_idxs] if ptrs else []
        else:
            ds_pts = pts
            ds_spec_pts = s_pts
            ds_csv_ts = csv_ts
            ds_ptrs = ptrs
        state.points_after += len(ds_pts)
        if x_is_numeric:
            for p in ds_pts:
                if isinstance(p[0], (int, float)):
                    all_num_xs.append(float(p[0]))

        eff_sname = s_name if s_name not in seen_leg else f"P{g_idx + 1} · {s_name}"
        seen_leg.add(eff_sname)
        legend_names.append(eff_sname)
        state.series_point_counts[eff_sname] = {"before": len(pts), "after": len(ds_pts)}
        is_large = len(ds_pts) > 500
        ec_series.append(
            {
                "name": eff_sname,
                "type": "scatter",
                "xAxisIndex": g_idx,
                "yAxisIndex": g_idx,
                "large": is_large,
                "symbolSize": 5 if is_large else 7,
                "itemStyle": {"opacity": 0.85 if is_large else 0.92},
                "data": ds_pts,
            }
        )
        state.spec_series.append(
            ChartSeriesSpec(
                series_id=f"custom_dp_g{g_idx}_{len(state.spec_series)}_{yc}",
                name=eff_sname,
                grid_index=g_idx,
                channel_role="normal",
                symbol="circle",
                large=is_large,
                data=ds_spec_pts,
                pointers=ds_ptrs,
                csv_times=ds_csv_ts,
            ).model_dump()
        )

    show_legend = len(legend_names) > 1
    option, grid_top = _base_custom_option(
        title=state.title,
        subtitle=state.subtitle,
        show_legend=show_legend,
        legend_names=legend_names if show_legend else None,
    )
    option["tooltip"] = {
        "trigger": "axis",
        "axisPointer": {"type": "cross"},
        "backgroundColor": "rgba(15,23,42,0.95)",
        "borderColor": "#334155",
        "textStyle": {"color": "#e2e8f0", "fontSize": 12},
    }
    option["axisPointer"] = {"link": [{"xAxisIndex": "all"}]}
    dp_bottom = 82
    if not x_is_numeric:
        _, _, _, _, cat_bot_dp = _compute_category_x_axis_layout(x_categories)
        dp_bottom = max(82, cat_bot_dp + 24)
    option["grid"] = [
        {"left": 74, "right": 48, "top": grid_top, "height": "28%"},
        {"left": 74, "right": 48, "top": "57%", "bottom": dp_bottom},
    ]

    x_axes_dp = [
        _make_scatter_x_axis(state, grid_idx=0, show_name=False, x_is_numeric=x_is_numeric, x_categories=x_categories),
        _make_scatter_x_axis(state, grid_idx=1, show_name=True, x_is_numeric=x_is_numeric, x_categories=x_categories),
    ]
    if x_is_numeric and all_num_xs:
        x_lo, x_hi = min(all_num_xs), max(all_num_xs)
        for ax in x_axes_dp:
            ax["min"] = x_lo
            ax["max"] = x_hi
    option["xAxis"] = x_axes_dp

    y_axes_dp: list[dict[str, Any]] = []
    for p_idx, p_cfg in enumerate(state.dual_panels):
        p_lbl = p_cfg["label"] or f"Panel {p_idx + 1}"
        ya: dict[str, Any] = {
            "type": "value",
            "gridIndex": p_idx,
            "scale": True,
            "name": p_lbl,
            "nameGap": 14,
            "nameTextStyle": {"fontSize": 11.5, "color": "#38bdf8"},
            "axisLine": {"lineStyle": {"color": "#334155"}},
            "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
            "axisLabel": {"color": "#94a3b8", "fontSize": 10.5},
        }
        if len(p_cfg["y_cols"]) == 1 and _is_integer_axis_metric(p_cfg["y_cols"][0]):
            ya["minInterval"] = 1
        y_axes_dp.append(ya)
        state.spec_y_axes.append(
            {
                "name": p_lbl,
                "metric": p_cfg["y_cols"][0],
                "grid_index": p_idx,
                "integer_axis": bool(len(p_cfg["y_cols"]) == 1 and _is_integer_axis_metric(p_cfg["y_cols"][0])),
            }
        )
        state.spec_facet_cells.append(p_lbl)

    option["yAxis"] = y_axes_dp
    option["dataZoom"] = [
        {"type": "inside", "xAxisIndex": [0, 1]},
        {
            "type": "slider",
            "xAxisIndex": [0, 1],
            "bottom": 8,
            "height": 18,
            "borderColor": "#334155",
            "backgroundColor": "#111827",
            "fillerColor": "rgba(26,197,232,0.18)",
            "textStyle": {"color": "#94a3b8", "fontSize": 10},
        },
    ]
    option["series"] = ec_series
    return option


def _build_custom_scatter_single_panel(
    state: _CustomChartState,
    *,
    x_is_numeric: bool,
    x_categories: list[str],
    x_cat_index: dict[str, int],
    can_encode_slot: bool,
    can_encode_sym: bool,
) -> dict[str, Any]:
    eff_y_cols = list(state.y_cols)
    raw_series_all, state.facet_values = _collect_scatter_panel_series(
        state,
        panel_y_cols=eff_y_cols,
        panel_facet=state.facet_col,
        grid_idx=0,
        x_is_numeric=x_is_numeric,
        x_cat_index=x_cat_index,
        can_encode_slot=can_encode_slot,
        can_encode_sym=can_encode_sym,
    )
    seen_ren: set[str] = set()
    for _gi, yc, _sn, _pts, _spts, _ct, _ptrs in raw_series_all:
        if yc.lower() not in seen_ren:
            seen_ren.add(yc.lower())
            state.rendered_y_cols.append(yc)
    _record_missing_y_cols(state, seen_ren)
    _append_dedup_facet_note(state)

    n_series_tot = max(1, len(raw_series_all))
    eff_cap = state.cap if (n_series_tot * state.cap <= state.global_cap) else max(2, state.global_cap // n_series_tot)

    ec_series: list[dict[str, Any]] = []
    legend_names: list[str] = []
    for _g_idx, yc, s_name, pts, s_pts, csv_ts, ptrs in raw_series_all:
        state.points_before += len(pts)
        sel_idxs, did_ds = _downsample_xy_minmax_indices(pts, eff_cap, y_idx=1)
        if did_ds:
            state.any_downsampled = True
            ds_pts = [pts[i] for i in sel_idxs]
            ds_spec_pts = [s_pts[i] for i in sel_idxs]
            ds_csv_ts = [csv_ts[i] for i in sel_idxs] if csv_ts else []
            ds_ptrs = [ptrs[i] for i in sel_idxs] if ptrs else []
        else:
            ds_pts = pts
            ds_spec_pts = s_pts
            ds_csv_ts = csv_ts
            ds_ptrs = ptrs
        state.points_after += len(ds_pts)
        state.series_point_counts[s_name] = {"before": len(pts), "after": len(ds_pts)}
        legend_names.append(s_name)
        is_large = len(ds_pts) > 500
        ec_series.append(
            {
                "name": s_name,
                "type": "scatter",
                "large": is_large,
                "symbolSize": 5 if is_large else 7,
                "itemStyle": {"opacity": 0.85 if is_large else 0.92},
                "data": ds_pts,
            }
        )
        state.spec_series.append(
            ChartSeriesSpec(
                series_id=f"custom_sc_{len(state.spec_series)}_{yc}",
                name=s_name,
                grid_index=0,
                channel_role="normal",
                symbol="circle",
                large=is_large,
                data=ds_spec_pts,
                pointers=ds_ptrs,
                csv_times=ds_csv_ts,
            ).model_dump()
        )

    show_legend = len(legend_names) > 1
    option, grid_top = _base_custom_option(
        title=state.title,
        subtitle=state.subtitle,
        show_legend=show_legend,
        legend_names=legend_names if show_legend else None,
    )
    y_name = eff_y_cols[0] if len(eff_y_cols) == 1 else "数值"
    use_zoom = bool(x_is_numeric and state.points_after > 200)
    if use_zoom:
        grid_bottom = 84
    elif not x_is_numeric:
        _, _, _, _, cat_bot_sc = _compute_category_x_axis_layout(x_categories)
        grid_bottom = max(52, cat_bot_sc)
    else:
        grid_bottom = 52
    option["grid"] = {"left": 74, "right": 48, "top": grid_top, "bottom": grid_bottom}

    x_axis_opt = _make_scatter_x_axis(state, grid_idx=0, show_name=True, x_is_numeric=x_is_numeric, x_categories=x_categories)
    x_axis_opt.pop("gridIndex", None)

    y_axis_opt: dict[str, Any] = {
        "type": "value",
        "scale": True,
        "name": y_name,
        "nameGap": 14,
        "nameTextStyle": {"fontSize": 11.5, "color": "#38bdf8"},
        "axisLine": {"lineStyle": {"color": "#334155"}},
        "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
        "axisLabel": {"color": "#94a3b8", "fontSize": 10.5},
    }
    if _is_integer_axis_metric(y_name):
        y_axis_opt["minInterval"] = 1

    option["xAxis"] = x_axis_opt
    option["yAxis"] = y_axis_opt
    if use_zoom:
        option["dataZoom"] = [
            {"type": "inside", "xAxisIndex": 0},
            {
                "type": "slider",
                "xAxisIndex": 0,
                "bottom": 8,
                "height": 18,
                "borderColor": "#334155",
                "backgroundColor": "#111827",
                "fillerColor": "rgba(26,197,232,0.18)",
                "textStyle": {"color": "#94a3b8", "fontSize": 10},
            },
        ]
    option["series"] = ec_series
    state.spec_y_axes = [{"name": y_name, "metric": y_name, "grid_index": 0, "integer_axis": _is_integer_axis_metric(y_name)}]
    state.spec_facet_cells = [y_name]
    return option


def _build_custom_scatter(state: _CustomChartState) -> dict[str, Any]:
    x_is_numeric = _detect_col_is_numeric(state.clean_rows, state.x_col) if state.clean_rows else True
    state.x_is_epoch_ms = bool(x_is_numeric and state.x_col.lower() == "ts_epoch_ms")
    if state.x_is_epoch_ms and state.clean_rows:
        ep_xs: list[float] = []
        for r in state.clean_rows:
            xv, bad = _parse_finite_number(_resolve_row_col(r, state.x_col))
            if not bad and xv is not None:
                ep_xs.append(xv)
        if ep_xs:
            state.x_span_ms = max(ep_xs) - min(ep_xs)
            if state.x_span_ms < 5000.0:
                state.x_axis_name = _format_physical_axis_name(state.x_col, short_ms=True)

    can_encode_slot = bool(
        state.x_is_epoch_ms
        and state.clean_rows
        and (_column_has_any_value(state.clean_rows, "radio_slot") or _column_has_any_value(state.clean_rows, "frmNum"))
    )
    can_encode_sym = bool(
        can_encode_slot
        and (_column_has_any_value(state.clean_rows, "ueSymPos") or _column_has_any_value(state.clean_rows, "symIdx"))
    )

    x_categories: list[str] = []
    x_cat_index: dict[str, int] = {}
    if not x_is_numeric:
        for r in state.clean_rows:
            xc, bad_x = _clean_category_value(_resolve_row_col(r, state.x_col))
            if bad_x:
                state.non_finite_cnt += 1
                continue
            if xc is not None and xc not in x_cat_index:
                x_cat_index[xc] = len(x_categories)
                x_categories.append(xc)

    if state.dual_panels:
        return _build_custom_scatter_dual_panel(
            state,
            x_is_numeric=x_is_numeric,
            x_categories=x_categories,
            x_cat_index=x_cat_index,
            can_encode_slot=can_encode_slot,
            can_encode_sym=can_encode_sym,
        )
    return _build_custom_scatter_single_panel(
        state,
        x_is_numeric=x_is_numeric,
        x_categories=x_categories,
        x_cat_index=x_cat_index,
        can_encode_slot=can_encode_slot,
        can_encode_sym=can_encode_sym,
    )


# ----------------------------------------------------------------------------
# CDF Chart Builder
# ----------------------------------------------------------------------------


def _build_custom_cdf(state: _CustomChartState) -> dict[str, Any]:
    numeric_y_cols = [
        c for c in state.y_cols
        if _column_has_any_value(state.clean_rows, c) and _detect_col_is_numeric(state.clean_rows, c)
    ]
    x_has_val = _column_has_any_value(state.clean_rows, state.x_col)
    x_is_num = _detect_col_is_numeric(state.clean_rows, state.x_col) if x_has_val else False
    eff_facet = state.facet_col if (state.facet_col and _column_has_any_value(state.clean_rows, state.facet_col)) else None

    precomp_y_cols: list[str] = []
    precomp_scale = 100.0
    if x_has_val and x_is_num and numeric_y_cols:
        cand_pre = [c for c in numeric_y_cols if _PRECOMPUTED_CDF_COL_RE.match(c.strip())]
        if cand_pre and len(cand_pre) == len(numeric_y_cols):
            all_in_range = True
            max_y_seen = 0.0
            for pc in cand_pre:
                for r in state.clean_rows:
                    yv, _ = _parse_finite_number(_resolve_row_col(r, pc))
                    if yv is not None:
                        if yv < -1e-6 or yv > 100.0001:
                            all_in_range = False
                            break
                        if yv > max_y_seen:
                            max_y_seen = yv
                if not all_in_range:
                    break
            if all_in_range:
                precomp_y_cols = cand_pre
                precomp_scale = 100.0 if max_y_seen <= 1.0001 else 1.0

    groups_c: dict[str, list[dict[str, Any]]] = {}
    if not precomp_y_cols and numeric_y_cols and x_has_val and not x_is_num and eff_facet is None:
        eff_facet = state.x_col

    if eff_facet:
        raw_fkeys_c: list[str] = []
        seen_fc: set[str] = set()
        for r in state.clean_rows:
            fk, bad_f = _clean_category_value(_resolve_row_col(r, eff_facet))
            if bad_f:
                state.non_finite_cnt += 1
            fk_use = fk if fk is not None else "未分组"
            if fk_use not in seen_fc:
                seen_fc.add(fk_use)
                raw_fkeys_c.append(fk_use)
            groups_c.setdefault(fk_use, []).append(r)
        state.facet_values = _sort_axis_categories(
            raw_fkeys_c,
            numeric_sort=(eff_facet.lower() != "ambr"),
            is_ambr=(eff_facet.lower() == "ambr"),
        )
        group_order_c = state.facet_values
    else:
        groups_c["__all__"] = state.clean_rows
        group_order_c = ["__all__"]

    ec_series: list[dict[str, Any]] = []
    legend_names: list[str] = []
    seen_ren_c: set[str] = set()

    if precomp_y_cols:
        state.precomputed_cdf = True
        for g_key in group_order_c:
            g_rows = groups_c.get(g_key, [])
            for pc in precomp_y_cols:
                xy_pairs: list[tuple[float, float]] = []
                for r in g_rows:
                    xv, bad_x = _parse_finite_number(_resolve_row_col(r, state.x_col))
                    yv, bad_y = _parse_finite_number(_resolve_row_col(r, pc))
                    if bad_x:
                        state.non_finite_cnt += 1
                    if bad_y:
                        state.non_finite_cnt += 1
                    if xv is not None and yv is not None:
                        xy_pairs.append((xv, max(0.0, min(100.0, yv * precomp_scale))))
                if not xy_pairs:
                    continue
                if pc.lower() not in seen_ren_c:
                    seen_ren_c.add(pc.lower())
                    state.rendered_y_cols.append(pc)
                xy_pairs.sort(key=lambda t: (t[0], t[1]))
                dedup_pts: list[list[float]] = []
                for xv, y_pct in xy_pairs:
                    rx = round(xv, 4)
                    ry = round(y_pct, 2)
                    if dedup_pts and dedup_pts[-1][0] == rx:
                        if ry > dedup_pts[-1][1]:
                            dedup_pts[-1][1] = ry
                    else:
                        dedup_pts.append([rx, ry])
                state.points_before += len(xy_pairs)
                ds_pts, did_ds = _downsample_cdf_points(dedup_pts, state.cap)
                if did_ds or len(xy_pairs) > state.cap:
                    state.any_downsampled = True
                state.points_after += len(ds_pts)

                if eff_facet:
                    s_name = f"{g_key} · {pc}" if len(precomp_y_cols) > 1 else str(g_key)
                else:
                    s_name = state.x_col if len(precomp_y_cols) == 1 else pc
                legend_names.append(s_name)
                ec_series.append(
                    {
                        "name": s_name,
                        "type": "line",
                        "showSymbol": False,
                        "smooth": False,
                        "lineStyle": {"width": 2},
                        "data": ds_pts,
                    }
                )
                state.spec_series.append(
                    ChartSeriesSpec(
                        series_id=f"custom_cdf_{len(state.spec_series)}_{pc}",
                        name=s_name,
                        grid_index=0,
                        channel_role="cdf_curve",
                        symbol="none",
                        large=False,
                        data=[[p[0], round(p[1] / 100.0, 4)] for p in ds_pts],
                    ).model_dump()
                )
        state.x_axis_name = state.x_col or "Metric Value"
    else:
        if numeric_y_cols:
            metric_cols = list(numeric_y_cols)
        elif x_has_val and x_is_num:
            metric_cols = [state.x_col]
        else:
            metric_cols = list(state.y_cols) or ([state.x_col] if state.x_col else [])

        dedup_metrics: list[str] = []
        seen_m: set[str] = set()
        for mc in metric_cols:
            if mc.lower() not in seen_m:
                seen_m.add(mc.lower())
                dedup_metrics.append(mc)
        metric_cols = dedup_metrics

        for g_key in group_order_c:
            g_rows = groups_c.get(g_key, [])
            for mc in metric_cols:
                vals_sorted: list[float] = []
                for r in g_rows:
                    fv, bad_v = _parse_finite_number(_resolve_row_col(r, mc))
                    if bad_v:
                        state.non_finite_cnt += 1
                    if fv is not None:
                        vals_sorted.append(fv)
                if not vals_sorted:
                    continue
                if mc.lower() not in seen_ren_c:
                    seen_ren_c.add(mc.lower())
                    state.rendered_y_cols.append(mc)
                vals_sorted.sort()
                n_v = len(vals_sorted)
                dedup_pts = []
                for i, v in enumerate(vals_sorted):
                    rx = round(v, 4)
                    pct = round(((i + 1) / n_v) * 100.0, 2)
                    if dedup_pts and dedup_pts[-1][0] == rx:
                        dedup_pts[-1][1] = pct
                    else:
                        dedup_pts.append([rx, pct])
                state.points_before += n_v
                ds_pts, did_ds = _downsample_cdf_points(dedup_pts, state.cap)
                if did_ds or n_v > state.cap:
                    state.any_downsampled = True
                state.points_after += len(ds_pts)

                if eff_facet:
                    s_name = f"{g_key} · {mc}" if len(metric_cols) > 1 else str(g_key)
                else:
                    s_name = mc
                legend_names.append(s_name)
                ec_series.append(
                    {
                        "name": s_name,
                        "type": "line",
                        "showSymbol": False,
                        "smooth": False,
                        "lineStyle": {"width": 2},
                        "data": ds_pts,
                    }
                )
                state.spec_series.append(
                    ChartSeriesSpec(
                        series_id=f"custom_cdf_{len(state.spec_series)}_{mc}",
                        name=s_name,
                        grid_index=0,
                        channel_role="cdf_curve",
                        symbol="none",
                        large=False,
                        data=[[p[0], round(p[1] / 100.0, 4)] for p in ds_pts],
                    ).model_dump()
                )
        state.x_axis_name = metric_cols[0] if len(metric_cols) == 1 else (state.x_col or "Metric Value")

    _record_missing_y_cols(state, seen_ren_c)

    show_legend = len(legend_names) > 1
    option, grid_top = _base_custom_option(
        title=state.title,
        subtitle=state.subtitle,
        show_legend=show_legend,
        legend_names=legend_names if show_legend else None,
    )
    option["tooltip"] = {
        "trigger": "axis",
        "axisPointer": {"type": "line"},
        "backgroundColor": "rgba(15,23,42,0.95)",
        "borderColor": "#334155",
        "textStyle": {"color": "#e2e8f0", "fontSize": 12},
    }
    option["grid"] = {"left": 68, "right": 28, "top": grid_top, "bottom": 48}
    option["xAxis"] = {
        "type": "value",
        "scale": True,
        "name": state.x_axis_name,
        "nameLocation": "middle",
        "nameGap": 28,
        "nameTextStyle": {"fontSize": 11.5, "color": "#94a3b8"},
        "axisLine": {"lineStyle": {"color": "#334155"}},
        "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
        "axisLabel": {"color": "#94a3b8", "fontSize": 10.5, "hideOverlap": True},
    }
    option["yAxis"] = {
        "type": "value",
        "min": 0,
        "max": 100,
        "name": "CDF (%)",
        "nameTextStyle": {"fontSize": 11.5, "color": "#38bdf8"},
        "axisLine": {"lineStyle": {"color": "#334155"}},
        "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
        "axisLabel": {"color": "#94a3b8", "fontSize": 10.5, "formatter": "{value}%"},
    }
    option["series"] = ec_series
    state.spec_y_axes = [{"name": "CDF (0~100%)", "min": 0.0, "max": 1.0, "grid_index": 0}]
    state.spec_facet_cells = [state.x_axis_name]
    return option


# ----------------------------------------------------------------------------
# Heatmap Chart Builder (visualMap.dimension = 2)
# ----------------------------------------------------------------------------


def _build_custom_heatmap(state: _CustomChartState) -> dict[str, Any]:
    y_cat_col = state.y_cols[0] if len(state.y_cols) >= 1 else ""
    val_col: str | None = None
    group_facet_col: str | None = None
    if len(state.y_cols) >= 2:
        val_col = state.y_cols[1]
        if state.facet_col and state.facet_col.lower() not in {state.x_col.lower(), y_cat_col.lower(), val_col.lower()}:
            if _column_has_any_value(state.clean_rows, state.facet_col):
                group_facet_col = state.facet_col
    elif len(state.y_cols) == 1 and state.facet_col:
        if _column_has_any_value(state.clean_rows, state.facet_col) and _detect_col_is_numeric(state.clean_rows, state.facet_col):
            val_col = state.facet_col
        elif _column_has_any_value(state.clean_rows, y_cat_col) and _detect_col_is_numeric(state.clean_rows, y_cat_col):
            val_col = y_cat_col
            y_cat_col = state.facet_col
        else:
            val_col = state.facet_col

    raw_xs: list[str] = []
    raw_ys: list[str] = []
    raw_facets_h: list[str] = []
    seen_xh: set[str] = set()
    seen_yh: set[str] = set()
    seen_fh: set[str] = set()
    cell_buckets: dict[tuple[str, str, str], list[float]] = {}

    for r in state.clean_rows:
        xc, bad_x = _clean_category_value(_resolve_row_col(r, state.x_col))
        yc, bad_y = _clean_category_value(_resolve_row_col(r, y_cat_col)) if y_cat_col else ("0", False)
        if bad_x:
            state.non_finite_cnt += 1
        if bad_y:
            state.non_finite_cnt += 1
        if xc is None or yc is None:
            continue

        if val_col is not None:
            zv, bad_z = _parse_finite_number(_resolve_row_col(r, val_col))
            if bad_z:
                state.non_finite_cnt += 1
            if zv is None:
                continue
        else:
            zv = 1.0

        if group_facet_col:
            fk, bad_f = _clean_category_value(_resolve_row_col(r, group_facet_col))
            if bad_f:
                state.non_finite_cnt += 1
            fk_use = fk if fk is not None else "default"
            if fk_use not in seen_fh:
                seen_fh.add(fk_use)
                raw_facets_h.append(fk_use)
        else:
            fk_use = "__all__"

        if xc not in seen_xh:
            seen_xh.add(xc)
            raw_xs.append(xc)
        if yc not in seen_yh:
            seen_yh.add(yc)
            raw_ys.append(yc)
        cell_buckets.setdefault((fk_use, xc, yc), []).append(zv)

    x_categories = _sort_axis_categories(raw_xs, numeric_sort=True, is_ambr=(state.x_col.lower() == "ambr"))
    y_categories = _sort_axis_categories(raw_ys, numeric_sort=True, is_ambr=(y_cat_col.lower() == "ambr"))

    if group_facet_col:
        state.facet_values = _sort_axis_categories(
            raw_facets_h,
            numeric_sort=(group_facet_col.lower() != "ambr"),
            is_ambr=(group_facet_col.lower() == "ambr"),
        )
        panel_keys = state.facet_values or ["default"]
    else:
        panel_keys = ["__all__"]

    n_panels = max(1, len(panel_keys))
    option, grid_top = _base_custom_option(
        title=state.title,
        subtitle=state.subtitle,
        show_legend=False,
    )
    option["tooltip"] = {
        "trigger": "item",
        "backgroundColor": "rgba(15,23,42,0.95)",
        "borderColor": "#334155",
        "textStyle": {"color": "#e2e8f0", "fontSize": 12},
    }

    all_z_vals: list[float] = []
    ec_series: list[dict[str, Any]] = []
    grids_opt: list[dict[str, Any]] = []
    x_axes_opt: list[dict[str, Any]] = []
    y_axes_opt: list[dict[str, Any]] = []

    usable_pct = 74.0 if n_panels > 1 else 72.0
    gap_pct = 7.0 if n_panels > 1 else 0.0
    each_pct = max(16.0, (usable_pct - gap_pct * (n_panels - 1)) / n_panels)
    top_pct_base = 17.0 if state.subtitle else 14.0

    for pi, pkey in enumerate(panel_keys):
        raw_cells: list[list[Any]] = []
        for xi, xc in enumerate(x_categories):
            for yi, yc in enumerate(y_categories):
                vals = cell_buckets.get((pkey, xc, yc))
                if not vals:
                    continue
                z_agg = float(len(vals)) if val_col is None else round(sum(vals) / len(vals), 4)
                raw_cells.append([xi, yi, z_agg, len(vals)])

        state.points_before += len(raw_cells)
        ds_cells, did_ds = _downsample_xy_minmax(raw_cells, state.cap, y_idx=2)
        if did_ds:
            state.any_downsampled = True
        state.points_after += len(ds_cells)
        for cell in ds_cells:
            all_z_vals.append(float(cell[2]))

        p_label = (val_col or "count") if pkey == "__all__" else f"{pkey} · {val_col or 'count'}"
        if n_panels == 1:
            grids_opt.append({"left": 78, "right": 94, "top": grid_top, "bottom": 54})
        else:
            grids_opt.append(
                {
                    "left": 78,
                    "right": 94,
                    "top": f"{round(top_pct_base + pi * (each_pct + gap_pct), 2)}%",
                    "height": f"{round(each_pct, 2)}%",
                }
            )
        x_axes_opt.append(
            {
                "type": "category",
                "gridIndex": pi,
                "data": x_categories,
                "name": state.x_axis_name if pi == n_panels - 1 else "",
                "nameLocation": "middle",
                "nameGap": 34 if len(x_categories) > 10 else 26,
                "nameTextStyle": {"fontSize": 11, "color": "#94a3b8"},
                "axisLabel": {
                    "color": "#94a3b8",
                    "fontSize": 10,
                    "rotate": 30 if len(x_categories) > 10 else 0,
                    "hideOverlap": True,
                },
            }
        )
        y_axes_opt.append(
            {
                "type": "category",
                "gridIndex": pi,
                "data": y_categories,
                "name": y_cat_col if pkey == "__all__" else f"{y_cat_col} ({pkey})",
                "nameTextStyle": {"fontSize": 11, "color": "#38bdf8", "align": "left"},
                "axisLabel": {"color": "#94a3b8", "fontSize": 10},
            }
        )
        ec_series.append(
            {
                "name": p_label,
                "type": "heatmap",
                "xAxisIndex": pi,
                "yAxisIndex": pi,
                "data": ds_cells,
                "emphasis": {"itemStyle": {"borderColor": "#e2e8f0", "borderWidth": 1}},
            }
        )
        state.spec_series.append(
            ChartSeriesSpec(
                series_id=f"custom_hm_{pi}",
                name=p_label,
                grid_index=pi,
                channel_role="heatmap_grid",
                symbol="rect",
                large=False,
                data=ds_cells,
            ).model_dump()
        )
        state.spec_y_axes.append({"name": y_cat_col if pkey == "__all__" else f"{y_cat_col} ({pkey})", "grid_index": pi})
        state.spec_facet_cells.append(y_cat_col if pkey == "__all__" else pkey)

    v_min = min(all_z_vals) if all_z_vals else 0.0
    v_max = max(all_z_vals) if all_z_vals else 1.0
    if v_max <= v_min:
        v_max = v_min + 1.0
    state.visual_map_bounds = (round(v_min, 4), round(v_max, 4))

    option["grid"] = grids_opt[0] if n_panels == 1 else grids_opt
    option["xAxis"] = x_axes_opt[0] if n_panels == 1 else x_axes_opt
    option["yAxis"] = y_axes_opt[0] if n_panels == 1 else y_axes_opt
    option["visualMap"] = {
        "dimension": 2,
        "min": state.visual_map_bounds[0],
        "max": state.visual_map_bounds[1],
        "calculable": True,
        "orient": "vertical",
        "right": 12,
        "top": "center",
        "itemHeight": 180,
        "inRange": {"color": list(_CUSTOM_HEATMAP_COLORS)},
        "textStyle": {"color": "#94a3b8", "fontSize": 10.5},
    }
    option["series"] = ec_series
    return option


# ----------------------------------------------------------------------------
# Pie Chart Builder
# ----------------------------------------------------------------------------


def _build_custom_pie(state: _CustomChartState) -> dict[str, Any]:
    val_col_p = state.y_cols[0] if state.y_cols else None
    use_facet_p = bool(state.facet_col and _column_has_any_value(state.clean_rows, state.facet_col))
    totals: dict[str, float] = {}
    raw_order_p: list[str] = []

    for r in state.clean_rows:
        name_s, bad_n = _clean_category_value(_resolve_row_col(r, state.x_col))
        if bad_n:
            state.non_finite_cnt += 1
        if name_s is None:
            continue
        if use_facet_p and state.facet_col:
            fk, bad_f = _clean_category_value(_resolve_row_col(r, state.facet_col))
            if bad_f:
                state.non_finite_cnt += 1
            if fk is not None:
                name_s = f"{fk} · {name_s}"

        if val_col_p is not None:
            yv, bad_y = _parse_finite_number(_resolve_row_col(r, val_col_p))
            if bad_y:
                state.non_finite_cnt += 1
            if yv is None or yv < 0:
                continue
            add_v = yv
        else:
            add_v = 1.0

        if name_s not in totals:
            raw_order_p.append(name_s)
            totals[name_s] = 0.0
        totals[name_s] += add_v

    slices_raw = [
        {"name": k, "value": round(totals[k], 4)}
        for k in raw_order_p
        if totals[k] > 0
    ]
    slices_raw.sort(key=lambda d: (-float(d["value"]), str(d["name"])))
    state.points_before = len(slices_raw)
    if len(slices_raw) > state.cap:
        state.any_downsampled = True
        slices = slices_raw[: state.cap]
    else:
        slices = slices_raw
    state.points_after = len(slices)

    total_sum = sum(float(d["value"]) for d in slices)
    for d in slices:
        d["pct"] = round((float(d["value"]) / total_sum) * 100.0, 2) if total_sum > 0 else 0.0

    legend_names = [str(d["name"]) for d in slices]
    option, _ = _base_custom_option(
        title=state.title,
        subtitle=state.subtitle,
        show_legend=bool(legend_names),
        legend_names=legend_names,
    )
    option["tooltip"] = {
        "trigger": "item",
        "formatter": "{b}: {c} ({d}%)",
        "backgroundColor": "rgba(15,23,42,0.95)",
        "borderColor": "#334155",
        "textStyle": {"color": "#e2e8f0", "fontSize": 12},
    }
    center_y = "59%" if state.subtitle else "56%"
    option["series"] = [
        {
            "name": val_col_p or state.x_col or state.title,
            "type": "pie",
            "radius": ["42%", "68%"],
            "center": ["50%", center_y],
            "avoidLabelOverlap": True,
            "itemStyle": {
                "borderRadius": 5,
                "borderColor": "#0b1120",
                "borderWidth": 2,
            },
            "label": {
                "show": True,
                "color": "#e2e8f0",
                "fontSize": 11.5,
                "formatter": "{b}: {d}%",
            },
            "labelLine": {"length": 12, "length2": 10},
            "data": slices,
        }
    ]
    state.spec_series = [
        ChartSeriesSpec(
            series_id="custom_pie_ring",
            name=state.title,
            grid_index=0,
            channel_role="pie_ring",
            symbol="none",
            large=False,
            data=slices,
        ).model_dump()
    ]
    state.spec_facet_cells = [state.title]
    return option


# ============================================================================
# Public Entrypoint: build_custom_chart_spec
# ============================================================================


def build_custom_chart_spec(
    rows: list[dict[str, Any]],
    *,
    chart_type: Literal["scatter", "bar", "cdf", "heatmap", "pie"],
    title: str,
    x_col: str,
    y_cols: list[str],
    facet_col: str | None = None,
    subtitle: str = "",
    max_points_per_series: int = MAX_POINTS_PER_SERIES,
    global_max_points: int = GLOBAL_MAX_POINTS,
    active_vector_dims: dict[str, int] | None = None,
    dual_panel_metrics: Any | None = None,
    scs_khz: int = 30,
) -> dict[str, Any]:
    """BesaMaster v7.1 通用动态 ECharts 5 图表规约构建器（Channel A 高保真保极值直出）。

    支持 5 类图表（`scatter` / `bar` / `cdf` / `heatmap` / `pie`）、可选 `facet_col` 分面、
    多流向量通配符（如 `instBfSinrGain[*]`）与上下双面板联动（`dual_panel_metrics`）。
    """
    ct_norm = str(chart_type or "").strip().lower()
    if ct_norm not in _CUSTOM_CHART_TYPES:
        raise ValueError(f"Unsupported chart_type={chart_type!r}; expected one of {sorted(_CUSTOM_CHART_TYPES)}")

    cap = max(2, int(max_points_per_series or MAX_POINTS_PER_SERIES))
    global_cap = max(cap, int(global_max_points or GLOBAL_MAX_POINTS))
    eff_scs = max(15, int(scs_khz or 30))
    slots_per_subframe = max(1, eff_scs // 15)
    slots_per_frame = 10 * slots_per_subframe

    clean_rows = [r for r in (rows or []) if isinstance(r, dict)]
    row_available_cols: list[str] = []
    if clean_rows:
        seen_rc: set[str] = set()
        for r in clean_rows[:20]:
            for rk in r.keys():
                ks = str(rk)
                if ks not in seen_rc:
                    seen_rc.add(ks)
                    row_available_cols.append(ks)

    y_cols_raw = [str(c).strip() for c in (y_cols or []) if str(c or "").strip()]
    y_cols_clean = expand_vector_y_cols(
        y_cols_raw,
        row_available_cols,
        active_vector_dims=active_vector_dims,
    )
    x_col_clean = str(x_col or "").strip()
    facet_clean = str(facet_col).strip() if facet_col and str(facet_col).strip() else None
    title_str = str(title or f"{ct_norm.upper()} Chart").strip()
    subtitle_str = str(subtitle or "").strip()

    dual_panels = _normalize_dual_panel_metrics(
        dual_panel_metrics,
        default_facet_col=facet_clean,
        primary_y_cols=y_cols_clean,
    )
    if dual_panels:
        for p_cfg in dual_panels:
            p_cfg["y_cols"] = expand_vector_y_cols(
                p_cfg["y_cols"],
                row_available_cols,
                active_vector_dims=active_vector_dims,
            )
            if not p_cfg["label"]:
                p_cfg["label"] = p_cfg["y_cols"][0] if len(p_cfg["y_cols"]) == 1 else ", ".join(p_cfg["y_cols"][:3])

    requested_y_cols: list[str] = []
    if dual_panels:
        seen_req_y: set[str] = set()
        for p_cfg in dual_panels:
            for yc in p_cfg["y_cols"]:
                if yc.lower() not in seen_req_y:
                    seen_req_y.add(yc.lower())
                    requested_y_cols.append(yc)
    else:
        requested_y_cols = list(y_cols_clean)

    id_seed = (
        f"{ct_norm}|{title_str}|{x_col_clean}|{','.join(y_cols_clean)}|{facet_clean or ''}|"
        f"{'dual' if dual_panels else 'single'}|{len(clean_rows)}"
    )
    chart_id = f"custom_{hashlib.sha256(id_seed.encode('utf-8')).hexdigest()[:10]}"

    state = _CustomChartState(
        clean_rows=clean_rows,
        x_col=x_col_clean,
        y_cols=y_cols_clean,
        requested_y_cols=requested_y_cols,
        facet_col=facet_clean,
        title=title_str,
        subtitle=subtitle_str,
        cap=cap,
        global_cap=global_cap,
        eff_scs=eff_scs,
        slots_per_subframe=slots_per_subframe,
        slots_per_frame=slots_per_frame,
        dual_panels=dual_panels,
        x_axis_name=_format_physical_axis_name(x_col_clean),
    )

    if ct_norm == "scatter":
        option = _build_custom_scatter(state)
    elif ct_norm == "bar":
        option = _build_custom_bar(state)
    elif ct_norm == "cdf":
        option = _build_custom_cdf(state)
    elif ct_norm == "heatmap":
        option = _build_custom_heatmap(state)
    else:
        option = _build_custom_pie(state)

    is_empty = state.points_after == 0
    if is_empty:
        option["graphic"] = [
            {
                "type": "text",
                "left": "center",
                "top": "middle",
                "style": {
                    "text": "暂无可绘制有效数据",
                    "fill": "#94a3b8",
                    "fontSize": 14,
                    "fontWeight": 500,
                },
            }
        ]

    rendered_y_lower = {c.lower() for c in state.rendered_y_cols}
    missing_y_cols = (
        [c for c in state.requested_y_cols if c.lower() not in rendered_y_lower]
        if ct_norm in ("scatter", "bar", "cdf") and clean_rows
        else []
    )

    meta: dict[str, Any] = {
        "x_col": x_col_clean,
        "y_cols": y_cols_clean,
        "expanded_y_cols": y_cols_clean,
        "requested_y_cols": state.requested_y_cols,
        "rendered_y_cols": state.rendered_y_cols,
        "missing_y_cols": missing_y_cols,
        "empty_panels": state.empty_panels,
        "warnings": state.spec_warnings,
        "scale_protection_mode": state.scale_protection_mode,
        "scale_disparity_ratio": state.scale_disparity_ratio,
        "precomputed_cdf": state.precomputed_cdf,
        "facet_col": facet_clean,
        "facet_values": state.facet_values,
        "row_count": len(clean_rows),
        "series_count": len(option.get("series") or []),
        "max_points_per_series": cap,
        "global_max_points": global_cap,
        "dual_panel": state.is_dual_panel,
        "panel_count": state.panel_count_eff,
        "deduped_identical_facets": state.deduped_identical_facets,
        "series_point_counts": state.series_point_counts,
        "downsampled": state.any_downsampled,
        "points_before": state.points_before,
        "points_after": state.points_after,
        "sanitized_non_finite_count": state.non_finite_cnt,
        "empty": is_empty,
        "x_span_ms": round(state.x_span_ms, 3) if state.x_span_ms is not None else None,
        "has_slot_dim": state.has_slot_dim,
        "has_sym_dim": state.has_sym_dim,
        "has_csv_time": state.has_csv_time,
        "scs_khz": eff_scs,
    }

    clean_option = sanitize_json_value(option)
    clean_meta = sanitize_json_value(meta)
    clean_spec_series = sanitize_json_value(state.spec_series)

    result: dict[str, Any] = {
        "chart_id": chart_id,
        "artifact_id": chart_id,
        "schema_version": "chart_spec.v1",
        "title": title_str,
        "subtitle": state.subtitle,
        "chart_type": ct_norm,
        "drill_level": DrillLevel.RECORD.value,
        "scs_khz": eff_scs,
        "coverage_status": "partial" if is_empty else "complete",
        "x_unit": "epoch_ms" if state.x_is_epoch_ms else "slot",
        "file_map": {v: k for k, v in state.file_idx_map.items()},
        "x_axis_name": state.x_axis_name,
        "y_axes": sanitize_json_value(state.spec_y_axes),
        "facet_cells": state.spec_facet_cells or [title_str],
        "visual_map_bounds": list(state.visual_map_bounds) if state.visual_map_bounds is not None else None,
        "mark_lines": [],
        "series": clean_spec_series,
        "echarts_option": clean_option,
        "meta": clean_meta,
        "children_breakdown": {
            "mode": "custom_echarts",
            "chart_id": chart_id,
            "echarts_option": clean_option,
            "meta": clean_meta,
        },
    }
    return sanitize_json_value(result)
