"""自定义条形图跨量纲防压扁保护（Decision 4A）与通用自定义图基础原语（从 `chart_custom.py` 拆分）。

包含：
- 行解析、非有限数清洗、极值包络降采样与 `_CustomChartState` 共享状态容器；
- 跨量纲检测 (`_detect_bar_scale_protection`) 与双 Y 轴 / 多网格小多图 / 归一化 / 标准条形图构建器。
"""

from __future__ import annotations

import decimal
import math
import re
from dataclasses import dataclass, field
from typing import Any

from ..schemas import ChartSeriesSpec

_INTEGER_AXIS_RE = re.compile(
    r"\b(schRank|schedRank|suRank|ueLayerNum|selLayerNum|bwpId|symIdx|ktcIdx|combIdx)\b",
    re.IGNORECASE,
)


def _is_integer_axis_metric(name: Any) -> bool:
    """判断指标/纵轴名称是否属于离散整数轴（如 Rank/层数/BWP/符号/梳齿编号）。"""
    return bool(_INTEGER_AXIS_RE.search(str(name or "")))


def _sort_facet_keys(keys: list[str], is_ambr: bool) -> list[str]:
    if not is_ambr:
        return sorted(keys)
    from ..data.joint_l1_l2 import _natural_ambr_sort_key

    def _k(v: str) -> tuple[int, Any]:
        if v == "未匹配AMBR":
            return (1, (9, 0.0, v))
        return (0, _natural_ambr_sort_key(v))

    return sorted(keys, key=_k)


_CUSTOM_EDITORIAL_PALETTE: list[str] = [
    "#1ac5e8",  # Signal Cyan (primary accent)
    "#a78bfa",  # Editorial Violet
    "#34d399",  # Signal Emerald
    "#f59e0b",  # Warm Amber
    "#fb7185",  # Alert Rose
    "#60a5fa",  # Mineral Blue
    "#2dd4bf",  # Deep Teal
    "#fb923c",  # Copper Orange
    "#e879f9",  # Soft Magenta
    "#94a3b8",  # Neutral Slate
]

_NON_FINITE_STRINGS: frozenset[str] = frozenset(
    {"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}
)

_MELTED_KPI_XCOL_RE = re.compile(
    r"(?:kpi|metric|indicator|param|field|item|name|指标|参数|维度|名称)",
    re.IGNORECASE,
)
_MELTED_KPI_CAT_TOKEN_RE = re.compile(
    r"(?:bytes?|tb_?total|tb0|rb|mcs|rank|bler|sinr|rsrp|ni|gain|rho|pct|ratio|se|throughput|"
    r"谱效|吞吐|字节|流数|误块|增益|功率|底噪|效率|占比|%|dBm?)",
    re.IGNORECASE,
)
_MELTED_GENERIC_YCOL_RE = re.compile(
    r"^(?:val(?:ue)?|avg_?val|mean_?val|metric_?val|score|num|v|arm_?[ab]|before|after|baseline|feature|数值|均值|实测值)$",
    re.IGNORECASE,
)
_HOMOGENEOUS_ENTITY_XCOL_RE = re.compile(
    r"^(?:symidx|uesympos|resourceid|cell_?key|logiccellid|crnti|ambr|bwpid|ktcidx|frmnum|slot_?in_?frame|radio_?slot|reason|spf_?off_?reasons)$",
    re.IGNORECASE,
)


# ============================================================================
# Row Parsing, Sanitization, Sorting & Downsampling Helpers
# ============================================================================


def _resolve_row_col(row: dict[str, Any], col: str) -> Any:
    """精确匹配列名，若缺失则回退到大小写不敏感匹配。"""
    if not col:
        return None
    if col in row:
        return row[col]
    col_low = col.lower()
    for k, v in row.items():
        if str(k).lower() == col_low:
            return v
    return None


def _parse_finite_number(val: Any) -> tuple[float | None, bool]:
    """解析有限浮点数，返回 `(finite_float_or_none, was_non_finite)`。"""
    if val is None or isinstance(val, bool):
        return None, False
    if isinstance(val, int):
        return float(val), False
    if isinstance(val, float):
        if math.isfinite(val):
            return val, False
        return None, True
    if isinstance(val, decimal.Decimal):
        try:
            fv = float(val)
        except (TypeError, ValueError, OverflowError):
            return None, True
        return (fv, False) if math.isfinite(fv) else (None, True)
    if isinstance(val, str):
        s = val.strip()
        if not s or "_" in s:
            return None, False
        if s.lower() in _NON_FINITE_STRINGS:
            return None, True
        try:
            fv = float(s)
        except (TypeError, ValueError):
            return None, False
        return (fv, False) if math.isfinite(fv) else (None, True)
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None, False
    return (fv, False) if math.isfinite(fv) else (None, True)


def _clean_category_value(val: Any) -> tuple[str | None, bool]:
    """将任意标量规范化为可读分类标签，拦截 NaN/Inf 字符串或非有限浮点。"""
    if val is None:
        return None, False
    if isinstance(val, bool):
        return ("true" if val else "false"), False
    if isinstance(val, int):
        return str(val), False
    if isinstance(val, float):
        if not math.isfinite(val):
            return None, True
        if abs(val - round(val)) < 1e-9:
            return str(int(round(val))), False
        return f"{val:.6g}", False
    if isinstance(val, decimal.Decimal):
        fv, bad = _parse_finite_number(val)
        if bad or fv is None:
            return None, bad
        if abs(fv - round(fv)) < 1e-9:
            return str(int(round(fv))), False
        return f"{fv:.6g}", False
    s = str(val).strip()
    if not s:
        return None, False
    if s.lower() in _NON_FINITE_STRINGS:
        return None, True
    return s, False


def _sort_axis_categories(keys: list[str], *, numeric_sort: bool = True, is_ambr: bool = False) -> list[str]:
    """对分类键做确定性排序：AMBR 走自然速率序，全数值键走数值序，否则保持文本稳定序。"""
    if not keys:
        return []
    if is_ambr:
        return _sort_facet_keys(keys, is_ambr=True)
    if numeric_sort:
        parsed: list[tuple[float, str]] = []
        all_num = True
        for k in keys:
            fv, _ = _parse_finite_number(k)
            if fv is None:
                all_num = False
                break
            parsed.append((fv, k))
        if all_num:
            parsed.sort(key=lambda t: (t[0], t[1]))
            return [k for _, k in parsed]
    return sorted(keys)


def _downsample_xy_minmax_indices(
    points: list[list[Any]],
    max_points: int,
    *,
    y_idx: int = 1,
) -> tuple[list[int], bool]:
    """确定性四元组保极值包络降采样索引，保证主序列与平行 `csv_times`/`pointers` 严格 1:1 对齐。"""
    n = len(points)
    if n <= max_points:
        return list(range(n)), False
    if max_points <= 2:
        return ([0] if max_points == 1 else [0, n - 1]), True
    if max_points == 3:
        min_i = 0
        max_i = 0
        min_v: float | None = None
        max_v: float | None = None
        for idx, pt in enumerate(points):
            yv = pt[y_idx] if len(pt) > y_idx else None
            if isinstance(yv, (int, float)) and not isinstance(yv, bool) and math.isfinite(yv):
                fv = float(yv)
                if min_v is None or fv < min_v:
                    min_v, min_i = fv, idx
                if max_v is None or fv > max_v:
                    max_v, max_i = fv, idx
        mid_i = max_i if max_i not in (0, n - 1) else (min_i if min_i not in (0, n - 1) else n // 2)
        return sorted({0, mid_i, n - 1}), True

    n_slices = max(1, max_points // 4)
    selected_indices: list[int] = []
    seen: set[int] = set()

    for s_idx in range(n_slices):
        lo = (s_idx * n) // n_slices
        hi = ((s_idx + 1) * n) // n_slices
        if lo >= hi:
            continue
        last_i = hi - 1
        min_i = lo
        max_i = lo
        min_v = None
        max_v = None
        for idx in range(lo, hi):
            pt = points[idx]
            yv = pt[y_idx] if len(pt) > y_idx else None
            if isinstance(yv, (int, float)) and not isinstance(yv, bool) and math.isfinite(yv):
                fv = float(yv)
                if min_v is None or fv < min_v:
                    min_v = fv
                    min_i = idx
                if max_v is None or fv > max_v:
                    max_v = fv
                    max_i = idx
        for cand in sorted({lo, min_i, max_i, last_i}):
            if cand not in seen:
                seen.add(cand)
                selected_indices.append(cand)

    if len(selected_indices) > max_points:
        selected_indices = selected_indices[: max_points - 1] + [n - 1]
    return selected_indices, True


def _downsample_xy_minmax(
    points: list[list[Any]],
    max_points: int,
    *,
    y_idx: int = 1,
) -> tuple[list[list[Any]], bool]:
    """确定性四元组保极值包络降采样（per-slice `(first, min, max, last)`），严格保证输出长度 <= max_points。"""
    idxs, did_ds = _downsample_xy_minmax_indices(points, max_points, y_idx=y_idx)
    if not did_ds:
        return points, False
    return [points[i] for i in idxs], True


def _downsample_category_indices(
    n_cats: int,
    max_points: int,
    series_values: list[list[float | None]],
) -> tuple[list[int], bool]:
    """当条形图分类数超过上限时，确定性保极值+等步长筛选分类索引。"""
    if n_cats <= max_points:
        return list(range(n_cats)), False
    proxy_pts: list[list[Any]] = []
    for i in range(n_cats):
        vals = [
            float(sv[i])
            for sv in series_values
            if i < len(sv) and sv[i] is not None and math.isfinite(float(sv[i]))
        ]
        rep = max(vals) if vals else 0.0
        proxy_pts.append([i, rep])
    sampled, did = _downsample_xy_minmax(proxy_pts, max_points, y_idx=1)
    return [int(p[0]) for p in sampled], did


def _detect_col_is_numeric(rows: list[dict[str, Any]], col: str) -> bool:
    """判断指定列在 rows 中的有效非空值是否全部为有限数值。"""
    saw_any = False
    for r in rows:
        raw = _resolve_row_col(r, col)
        if raw is None:
            continue
        if isinstance(raw, str) and not raw.strip():
            continue
        fv, bad = _parse_finite_number(raw)
        if bad:
            continue
        if fv is None:
            return False
        saw_any = True
    return saw_any


def _column_has_any_value(rows: list[dict[str, Any]], col: str) -> bool:
    """检查列在 rows 中是否存在至少一个非空有效值。"""
    if not col:
        return False
    for r in rows:
        raw = _resolve_row_col(r, col)
        if raw is None:
            continue
        if isinstance(raw, str) and not raw.strip():
            continue
        _, bad = _parse_finite_number(raw)
        if bad:
            continue
        return True
    return False


def _compute_category_x_axis_layout(categories: list[str]) -> tuple[int, int | None, bool, int, int]:
    """计算分类 X 轴防遮挡/防隐藏布局，返回 `(rotate_x, interval, hide_overlap, name_gap, grid_bottom)`。"""
    n = len(categories)
    max_len = max((len(str(c)) for c in categories), default=0)
    total_len = sum(len(str(c)) for c in categories)
    should_rotate = (n > 5) or (max_len >= 10) or (total_len > 48)
    rotate_x = 30 if should_rotate else 0
    interval: int | None = 0 if n <= 12 else None
    hide_overlap = False if n <= 12 else True
    if rotate_x:
        grid_bottom = 86 if max_len >= 14 else 74
        name_gap = 58 if max_len >= 14 else 48
    else:
        grid_bottom = 48
        name_gap = 28
    return rotate_x, interval, hide_overlap, name_gap, grid_bottom


def _cluster_by_scale(named_mags: list[tuple[str, float]], disparity_ratio: float = 20.0) -> list[list[str]]:
    """按数量级对 `(name, positive_max_abs)` 聚类：当同簇内 `max / min >= disparity_ratio` 时切分为新簇。"""
    valid = [(name, float(mag)) for name, mag in named_mags if mag > 0 and math.isfinite(mag)]
    if not valid:
        return []
    valid.sort(key=lambda t: t[1])
    clusters: list[list[str]] = [[valid[0][0]]]
    cluster_min = valid[0][1]
    for name, mag in valid[1:]:
        if mag / cluster_min >= disparity_ratio:
            clusters.append([name])
            cluster_min = mag
        else:
            clusters[-1].append(name)
    order_idx = {name: idx for idx, (name, _) in enumerate(named_mags)}
    for cl in clusters:
        cl.sort(key=lambda n: order_idx.get(n, 0))
    clusters.sort(key=lambda cl: min(order_idx.get(n, 0) for n in cl))
    return clusters


def _extract_category_units(
    rows: list[dict[str, Any]],
    x_col: str,
    x_categories: list[str],
) -> dict[str, str]:
    """若表中含 unit/units/单位 列，为每个 x_category 提取对应物理单位。"""
    unit_col: str | None = None
    for r in rows[:20]:
        for k in r.keys():
            if str(k).strip().lower() in ("unit", "units", "metric_unit", "单位"):
                unit_col = str(k)
                break
        if unit_col:
            break
    if not unit_col:
        return {}
    cat_set = set(x_categories)
    out: dict[str, str] = {}
    for r in rows:
        xc, _ = _clean_category_value(_resolve_row_col(r, x_col))
        if xc is None or xc not in cat_set or xc in out:
            continue
        raw_u = _resolve_row_col(r, unit_col)
        if raw_u is not None:
            u_s = str(raw_u).strip()
            if u_s and u_s.lower() not in ("none", "null", "-", "—"):
                out[xc] = u_s
    return out


def _is_melted_multi_kpi_bar(
    x_col: str,
    y_col: str,
    x_categories: list[str],
    rows: list[dict[str, Any]],
    cat_units: dict[str, str],
) -> bool:
    """判断单 Y 列条形图是否为异量纲长表（melted multi-KPI，如 tb_total_bytes vs su_rank/bler）。"""
    if len(x_categories) < 2:
        return False
    distinct_units = {u.lower() for u in cat_units.values() if u}
    if len(distinct_units) >= 2:
        return True
    if _HOMOGENEOUS_ENTITY_XCOL_RE.match(x_col.strip()):
        return False
    kpi_cat_hits = sum(1 for c in x_categories if _MELTED_KPI_CAT_TOKEN_RE.search(str(c)))
    if kpi_cat_hits >= 2:
        return True
    if _MELTED_KPI_XCOL_RE.search(x_col.strip()) and (
        kpi_cat_hits >= 1 or _MELTED_GENERIC_YCOL_RE.match(y_col.strip())
    ):
        return True
    return False


def _fmt_compact_bar_val(val: float, unit: str = "") -> str:
    """格式化条形图数据标签：保留清晰有效数字并附带可选单位。"""
    av = abs(val)
    if av >= 1000.0:
        s = f"{val:.1f}".rstrip("0").rstrip(".")
    elif av >= 10.0:
        s = f"{val:.2f}".rstrip("0").rstrip(".")
    elif av >= 1.0:
        s = f"{val:.2f}".rstrip("0").rstrip(".")
    else:
        s = f"{val:.3f}".rstrip("0").rstrip(".")
    u = str(unit or "").strip()
    if not u:
        return s
    return f"{s}{u}" if u in ("%", "pp") else f"{s} {u}"


def _base_custom_option(
    *,
    title: str,
    subtitle: str,
    show_legend: bool,
    legend_names: list[str] | None = None,
) -> tuple[dict[str, Any], int]:
    """构建 BesaMaster 编辑级暗色海洋墨水主题 ECharts 5 基础配置，并返回防重叠的 grid_top。"""
    sub_clean = str(subtitle or "").strip()
    has_sub = bool(sub_clean)
    sub_lines = max(1, (len(sub_clean) + 71) // 72) if has_sub else 0
    extra_sub_px = max(0, sub_lines - 1) * 16
    legend_top = (58 + extra_sub_px) if has_sub else 40
    if show_legend:
        grid_top = (122 + extra_sub_px) if has_sub else 98
    else:
        grid_top = (94 + extra_sub_px) if has_sub else 66

    option: dict[str, Any] = {
        "backgroundColor": "#0b1120",
        "useUTC": True,
        "color": list(_CUSTOM_EDITORIAL_PALETTE),
        "title": {
            "text": str(title or ""),
            "subtext": sub_clean,
            "left": 16,
            "top": 10,
            "itemGap": 6,
            "textStyle": {"fontSize": 14, "fontWeight": 600, "color": "#e2e8f0"},
            "subtextStyle": {"fontSize": 11.5, "color": "#94a3b8"},
        },
        "tooltip": {
            "trigger": "item",
            "backgroundColor": "rgba(15,23,42,0.95)",
            "borderColor": "#334155",
            "textStyle": {"color": "#e2e8f0", "fontSize": 12},
        },
    }
    if show_legend:
        leg: dict[str, Any] = {
            "show": True,
            "type": "scroll",
            "top": legend_top,
            "left": 16,
            "right": 24,
            "itemWidth": 14,
            "itemHeight": 10,
            "itemGap": 16,
            "textStyle": {"fontSize": 11.5, "color": "#cbd5e1"},
            "pageTextStyle": {"color": "#94a3b8"},
        }
        if legend_names is not None:
            leg["data"] = list(legend_names)
        option["legend"] = leg
    else:
        option["legend"] = {"show": False}
    return option, grid_top


# ============================================================================
# Modular Custom Chart Builders
# ============================================================================


@dataclass
class _CustomChartState:
    clean_rows: list[dict[str, Any]]
    x_col: str
    y_cols: list[str]
    requested_y_cols: list[str]
    facet_col: str | None
    title: str
    subtitle: str
    cap: int
    global_cap: int
    eff_scs: int
    slots_per_subframe: int
    slots_per_frame: int
    dual_panels: list[dict[str, Any]] | None
    non_finite_cnt: int = 0
    points_before: int = 0
    points_after: int = 0
    any_downsampled: bool = False
    facet_values: list[str] = field(default_factory=list)
    visual_map_bounds: tuple[float, float] | None = None
    spec_series: list[dict[str, Any]] = field(default_factory=list)
    spec_y_axes: list[dict[str, Any]] = field(default_factory=list)
    spec_facet_cells: list[str] = field(default_factory=list)
    series_point_counts: dict[str, dict[str, int]] = field(default_factory=dict)
    rendered_y_cols: list[str] = field(default_factory=list)
    empty_panels: list[int] = field(default_factory=list)
    spec_warnings: list[str] = field(default_factory=list)
    scale_protection_mode: str | None = None
    scale_disparity_ratio: float | None = None
    precomputed_cdf: bool = False
    panel_count_eff: int = 1
    x_axis_name: str = ""
    is_dual_panel: bool = False
    deduped_identical_facets: list[dict[str, Any]] = field(default_factory=list)
    x_is_epoch_ms: bool = False
    x_span_ms: float | None = None
    has_slot_dim: bool = False
    has_sym_dim: bool = False
    has_csv_time: bool = False
    file_idx_map: dict[str, int] = field(default_factory=dict)


def _append_subtitle_note(subtitle: str, note: str) -> str:
    return f"{subtitle} · {note}" if subtitle else note


def _record_missing_y_cols(
    state: _CustomChartState,
    seen_rendered_lower: set[str],
) -> None:
    miss = [c for c in state.requested_y_cols if c.lower() not in seen_rendered_lower]
    if miss and state.clean_rows:
        w_msg = f"缺失或全空未绘制列: {', '.join(miss)}"
        state.spec_warnings.append(w_msg)
        state.subtitle = _append_subtitle_note(state.subtitle, f"⚠️ {w_msg}")


# ----------------------------------------------------------------------------
# Bar Chart & Cross-Scale Flattening Protection (Decision 4A)
# ----------------------------------------------------------------------------


def _make_bar_x_axis(
    x_axis_name: str,
    cats: list[str],
    *,
    grid_idx: int | None = None,
    show_name: bool = True,
) -> tuple[dict[str, Any], int]:
    rot, intv, hide_ov, n_gap, g_bot = _compute_category_x_axis_layout(cats)
    ax_lbl: dict[str, Any] = {
        "color": "#94a3b8",
        "fontSize": 10.5,
        "rotate": rot,
        "hideOverlap": hide_ov,
    }
    if intv is not None:
        ax_lbl["interval"] = intv
    ax_opt: dict[str, Any] = {
        "type": "category",
        "data": cats,
        "name": x_axis_name if show_name else "",
        "nameLocation": "middle",
        "nameGap": n_gap,
        "nameTextStyle": {"fontSize": 11.5, "color": "#94a3b8"},
        "axisLine": {"lineStyle": {"color": "#334155"}},
        "axisLabel": ax_lbl,
    }
    if grid_idx is not None:
        ax_opt["gridIndex"] = grid_idx
    return ax_opt, g_bot


def _detect_bar_scale_protection(
    state: _CustomChartState,
    *,
    x_categories: list[str],
    series_specs_raw: list[tuple[str, str, list[float | None]]],
) -> tuple[list[list[str]], list[list[str]], dict[str, str]]:
    """检测条形图跨量纲压扁风险 (>=20x)，更新 state.scale_protection_mode/subtitle。"""
    multi_y_clusters: list[list[str]] = []
    melted_cat_clusters: list[list[str]] = []
    cat_units: dict[str, str] = {}

    if len(state.rendered_y_cols) >= 2:
        yc_mags: list[tuple[str, float]] = []
        for yc in state.rendered_y_cols:
            m_val = 0.0
            for s_yc, _sn, vals_row in series_specs_raw:
                if s_yc != yc:
                    continue
                for v in vals_row:
                    if v is not None and math.isfinite(v):
                        av = abs(float(v))
                        if av > m_val:
                            m_val = av
            yc_mags.append((yc, m_val))
        nz_mags = [(yc, m) for yc, m in yc_mags if m > 0]
        if len(nz_mags) >= 2:
            ratio = max(m for _, m in nz_mags) / min(m for _, m in nz_mags)
            if ratio >= 20.0:
                state.scale_disparity_ratio = round(ratio, 2)
                multi_y_clusters = _cluster_by_scale(nz_mags, disparity_ratio=20.0)
                in_cl = {c for cl in multi_y_clusters for c in cl}
                for yc, _ in yc_mags:
                    if yc not in in_cl and multi_y_clusters:
                        multi_y_clusters[0].append(yc)
                if len(multi_y_clusters) == 2:
                    state.scale_protection_mode = "dual_y_axis"
                    state.subtitle = _append_subtitle_note(
                        state.subtitle,
                        f"自动双 Y 轴防压扁（跨度 {state.scale_disparity_ratio:g}x）",
                    )
                elif len(multi_y_clusters) >= 3:
                    state.scale_protection_mode = "small_multiples"
                    state.subtitle = _append_subtitle_note(
                        state.subtitle,
                        f"自动按 {len(multi_y_clusters)} 个量纲分面板防压扁（跨度 {state.scale_disparity_ratio:g}x）",
                    )
    elif len(state.rendered_y_cols) == 1 and len(x_categories) >= 2:
        cat_units = _extract_category_units(state.clean_rows, state.x_col, x_categories)
        cat_mags: list[tuple[str, float]] = []
        for ci, cat in enumerate(x_categories):
            m_val = 0.0
            for _yc, _sn, vals_row in series_specs_raw:
                v = vals_row[ci] if ci < len(vals_row) else None
                if v is not None and math.isfinite(v):
                    av = abs(float(v))
                    if av > m_val:
                        m_val = av
            cat_mags.append((cat, m_val))
        nz_cat_mags = [(c, m) for c, m in cat_mags if m > 0]
        if len(nz_cat_mags) >= 2:
            ratio = max(m for _, m in nz_cat_mags) / min(m for _, m in nz_cat_mags)
            if ratio >= 20.0 and _is_melted_multi_kpi_bar(
                state.x_col, state.rendered_y_cols[0], x_categories, state.clean_rows, cat_units
            ):
                state.scale_disparity_ratio = round(ratio, 2)
                melted_cat_clusters = _cluster_by_scale(nz_cat_mags, disparity_ratio=20.0)
                in_cl_c = {c for cl in melted_cat_clusters for c in cl}
                for c, _ in cat_mags:
                    if c not in in_cl_c and melted_cat_clusters:
                        melted_cat_clusters[0].append(c)
                if 2 <= len(melted_cat_clusters) <= 3:
                    state.scale_protection_mode = "small_multiples"
                    state.subtitle = _append_subtitle_note(
                        state.subtitle,
                        f"自动按 {len(melted_cat_clusters)} 个量纲分面板防压扁（跨度 {state.scale_disparity_ratio:g}x）",
                    )
                elif len(melted_cat_clusters) >= 4:
                    state.scale_protection_mode = "normalized_with_raw_labels"
                    state.subtitle = _append_subtitle_note(
                        state.subtitle,
                        f"归一化柱高(0~100%)+原始值标注防压扁（跨度 {state.scale_disparity_ratio:g}x）",
                    )
    return multi_y_clusters, melted_cat_clusters, cat_units


def _build_custom_bar_dual_y_axis(
    state: _CustomChartState,
    option: dict[str, Any],
    *,
    grid_top: int,
    x_categories: list[str],
    series_specs_raw: list[tuple[str, str, list[float | None]]],
    multi_y_clusters: list[list[str]],
) -> None:
    c0_set = set(multi_y_clusters[0])
    left_name = ", ".join(multi_y_clusters[0][:3]) + ("..." if len(multi_y_clusters[0]) > 3 else "")
    right_name = ", ".join(multi_y_clusters[1][:3]) + ("..." if len(multi_y_clusters[1]) > 3 else "")
    x_axis_bar, grid_bottom = _make_bar_x_axis(state.x_axis_name, x_categories, grid_idx=None, show_name=True)
    option["grid"] = {"left": 74, "right": 78, "top": grid_top, "bottom": grid_bottom}
    option["xAxis"] = x_axis_bar
    ya_left: dict[str, Any] = {
        "type": "value",
        "position": "left",
        "name": left_name,
        "nameGap": 14,
        "nameTextStyle": {"fontSize": 11.5, "color": "#38bdf8"},
        "axisLine": {"show": True, "lineStyle": {"color": "#38bdf8"}},
        "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
        "axisLabel": {"color": "#94a3b8", "fontSize": 10.5},
    }
    if len(multi_y_clusters[0]) == 1 and _is_integer_axis_metric(multi_y_clusters[0][0]):
        ya_left["minInterval"] = 1
    ya_right: dict[str, Any] = {
        "type": "value",
        "position": "right",
        "name": right_name,
        "nameGap": 14,
        "nameTextStyle": {"fontSize": 11.5, "color": "#f59e0b"},
        "axisLine": {"show": True, "lineStyle": {"color": "#f59e0b"}},
        "splitLine": {"show": False},
        "axisLabel": {"color": "#cbd5e1", "fontSize": 10.5},
    }
    if len(multi_y_clusters[1]) == 1 and _is_integer_axis_metric(multi_y_clusters[1][0]):
        ya_right["minInterval"] = 1
    option["yAxis"] = [ya_left, ya_right]

    ec_series: list[dict[str, Any]] = []
    for idx_s, (yc, s_name, vals_row) in enumerate(series_specs_raw):
        y_idx = 0 if yc in c0_set else 1
        ec_series.append(
            {
                "name": s_name,
                "type": "bar",
                "yAxisIndex": y_idx,
                "barMaxWidth": 28 if len(series_specs_raw) <= 2 else 20,
                "itemStyle": {"borderRadius": [3, 3, 0, 0]},
                "emphasis": {"focus": "series"},
                "label": {"show": len(x_categories) <= 10, "position": "top", "color": "#cbd5e1", "fontSize": 10},
                "data": vals_row,
            }
        )
        if idx_s == 0:
            state.spec_series.append(
                ChartSeriesSpec(
                    series_id="custom_bar_primary",
                    name=s_name,
                    grid_index=0,
                    channel_role="bar_rank",
                    symbol="none",
                    large=False,
                    data=[{"name": cat, "value": v} for cat, v in zip(x_categories, vals_row) if v is not None],
                ).model_dump()
            )
    option["series"] = ec_series
    state.spec_y_axes = [
        {"name": left_name, "metric": multi_y_clusters[0][0], "grid_index": 0, "y_axis_index": 0},
        {"name": right_name, "metric": multi_y_clusters[1][0], "grid_index": 0, "y_axis_index": 1},
    ]
    state.spec_facet_cells = [f"{left_name} | {right_name}"]


def _build_custom_bar_small_multiples(
    state: _CustomChartState,
    option: dict[str, Any],
    *,
    grid_top: int,
    x_categories: list[str],
    series_specs_raw: list[tuple[str, str, list[float | None]]],
    multi_y_clusters: list[list[str]],
    melted_cat_clusters: list[list[str]],
    cat_units: dict[str, str],
) -> None:
    is_melted_sm = len(melted_cat_clusters) >= 2 and not multi_y_clusters
    clusters_use = melted_cat_clusters if is_melted_sm else multi_y_clusters
    n_grids = len(clusters_use)
    state.panel_count_eff = n_grids

    grids_sm: list[dict[str, Any]] = []
    x_axes_sm: list[dict[str, Any]] = []
    y_axes_sm: list[dict[str, Any]] = []
    ec_series: list[dict[str, Any]] = []

    if n_grids == 2:
        _, last_bot = _make_bar_x_axis(
            state.x_axis_name,
            clusters_use[1] if is_melted_sm else x_categories,
            grid_idx=1,
            show_name=True,
        )
        grids_sm = [
            {"left": 74, "right": 32, "top": grid_top, "height": "28%"},
            {"left": 74, "right": 32, "top": "57%", "bottom": max(54, last_bot)},
        ]
    else:
        each_h = 115
        gap_h = 62
        for gi in range(n_grids):
            grids_sm.append({"left": 74, "right": 32, "top": grid_top + gi * (each_h + gap_h), "height": each_h})

    cat_to_idx = {cat: ci for ci, cat in enumerate(x_categories)}
    for gi, cl_items in enumerate(clusters_use):
        if is_melted_sm:
            g_cats = list(cl_items)
            g_xax, _ = _make_bar_x_axis(state.x_axis_name, g_cats, grid_idx=gi, show_name=(gi == n_grids - 1))
            x_axes_sm.append(g_xax)
            units_in_cl = sorted({cat_units[c] for c in g_cats if c in cat_units})
            unit_tag = f" ({'/'.join(units_in_cl[:2])})" if units_in_cl else ""
            g_yname = f"{state.rendered_y_cols[0]}{unit_tag} · 面板 {gi + 1}"
            y_axes_sm.append(
                {
                    "type": "value",
                    "gridIndex": gi,
                    "name": g_yname,
                    "nameGap": 12,
                    "nameTextStyle": {"fontSize": 11, "color": "#38bdf8"},
                    "axisLine": {"lineStyle": {"color": "#334155"}},
                    "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
                    "axisLabel": {"color": "#94a3b8", "fontSize": 10.5},
                }
            )
            state.spec_y_axes.append({"name": g_yname, "metric": state.rendered_y_cols[0], "grid_index": gi})
            state.spec_facet_cells.append(g_yname)
            for idx_s, (_yc, s_name, vals_row) in enumerate(series_specs_raw):
                sub_data: list[Any] = []
                for cat in g_cats:
                    ci = cat_to_idx[cat]
                    rv = vals_row[ci]
                    if rv is None:
                        sub_data.append(None)
                    else:
                        u_s = cat_units.get(cat, "")
                        sub_data.append(
                            {
                                "value": rv,
                                "rawValue": rv,
                                "rawUnit": u_s,
                                "rawFormatted": _fmt_compact_bar_val(rv, u_s),
                                "label": {
                                    "show": True,
                                    "position": "top",
                                    "color": "#e2e8f0",
                                    "fontSize": 10,
                                    "formatter": _fmt_compact_bar_val(rv, u_s),
                                },
                            }
                        )
                ec_series.append(
                    {
                        "name": s_name,
                        "type": "bar",
                        "xAxisIndex": gi,
                        "yAxisIndex": gi,
                        "barMaxWidth": 32 if len(series_specs_raw) <= 2 else 22,
                        "itemStyle": {"borderRadius": [3, 3, 0, 0]},
                        "emphasis": {"focus": "series"},
                        "data": sub_data,
                    }
                )
                if idx_s == 0:
                    state.spec_series.append(
                        ChartSeriesSpec(
                            series_id=f"custom_bar_sm_{gi}",
                            name=f"{s_name} ({g_yname})",
                            grid_index=gi,
                            channel_role="bar_rank",
                            symbol="none",
                            large=False,
                            data=[
                                {"name": cat, "value": vals_row[cat_to_idx[cat]]}
                                for cat in g_cats
                                if vals_row[cat_to_idx[cat]] is not None
                            ],
                        ).model_dump()
                    )
        else:
            cl_set = set(cl_items)
            g_xax, _ = _make_bar_x_axis(state.x_axis_name, x_categories, grid_idx=gi, show_name=(gi == n_grids - 1))
            x_axes_sm.append(g_xax)
            g_yname = ", ".join(cl_items[:3]) + ("..." if len(cl_items) > 3 else "")
            ya_sm: dict[str, Any] = {
                "type": "value",
                "gridIndex": gi,
                "name": g_yname,
                "nameGap": 12,
                "nameTextStyle": {"fontSize": 11, "color": "#38bdf8"},
                "axisLine": {"lineStyle": {"color": "#334155"}},
                "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
                "axisLabel": {"color": "#94a3b8", "fontSize": 10.5},
            }
            if len(cl_items) == 1 and _is_integer_axis_metric(cl_items[0]):
                ya_sm["minInterval"] = 1
            y_axes_sm.append(ya_sm)
            state.spec_y_axes.append({"name": g_yname, "metric": cl_items[0], "grid_index": gi})
            state.spec_facet_cells.append(g_yname)
            first_in_g = True
            for yc, s_name, vals_row in series_specs_raw:
                if yc not in cl_set:
                    continue
                ec_series.append(
                    {
                        "name": s_name,
                        "type": "bar",
                        "xAxisIndex": gi,
                        "yAxisIndex": gi,
                        "barMaxWidth": 28,
                        "itemStyle": {"borderRadius": [3, 3, 0, 0]},
                        "emphasis": {"focus": "series"},
                        "label": {"show": len(x_categories) <= 10, "position": "top", "color": "#e2e8f0", "fontSize": 10},
                        "data": vals_row,
                    }
                )
                if first_in_g:
                    first_in_g = False
                    state.spec_series.append(
                        ChartSeriesSpec(
                            series_id=f"custom_bar_sm_{gi}",
                            name=s_name,
                            grid_index=gi,
                            channel_role="bar_rank",
                            symbol="none",
                            large=False,
                            data=[{"name": cat, "value": v} for cat, v in zip(x_categories, vals_row) if v is not None],
                        ).model_dump()
                    )

    option["grid"] = grids_sm
    option["xAxis"] = x_axes_sm
    option["yAxis"] = y_axes_sm
    option["series"] = ec_series


def _build_custom_bar_normalized(
    state: _CustomChartState,
    option: dict[str, Any],
    *,
    grid_top: int,
    x_categories: list[str],
    series_specs_raw: list[tuple[str, str, list[float | None]]],
    cat_units: dict[str, str],
) -> None:
    x_axis_bar, grid_bottom = _make_bar_x_axis(state.x_axis_name, x_categories, grid_idx=None, show_name=True)
    option["grid"] = {"left": 74, "right": 28, "top": grid_top, "bottom": grid_bottom}
    option["xAxis"] = x_axis_bar
    option["yAxis"] = {
        "type": "value",
        "min": 0,
        "max": 112,
        "name": "归一化柱高 (% · 柱顶为精确原始值)",
        "nameGap": 14,
        "nameTextStyle": {"fontSize": 11.5, "color": "#38bdf8"},
        "axisLine": {"lineStyle": {"color": "#334155"}},
        "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
        "axisLabel": {"color": "#94a3b8", "fontSize": 10.5, "formatter": "{value}%"},
    }
    all_pos_logs = [
        math.log10(abs(v))
        for _yc, _sn, vals_row in series_specs_raw
        for v in vals_row
        if v is not None and abs(v) > 0
    ]
    log_lo = min(all_pos_logs) if all_pos_logs else 0.0
    log_hi = max(all_pos_logs) if all_pos_logs else 1.0
    log_span = max(log_hi - log_lo, 1e-6)

    ec_series: list[dict[str, Any]] = []
    for idx_s, (_yc, s_name, vals_row) in enumerate(series_specs_raw):
        norm_items: list[Any] = []
        for ci, (cat, rv) in enumerate(zip(x_categories, vals_row)):
            if rv is None:
                norm_items.append(None)
                continue
            u_s = cat_units.get(cat, "")
            raw_lbl = _fmt_compact_bar_val(rv, u_s)
            if len(series_specs_raw) > 1:
                c_scale = max(
                    (abs(vr[ci]) for _, _, vr in series_specs_raw if ci < len(vr) and vr[ci] is not None),
                    default=0.0,
                )
                norm_h = round(max(12.0, (abs(rv) / c_scale) * 100.0), 2) if (c_scale > 0 and abs(rv) > 0) else 0.0
            else:
                norm_h = (
                    round(18.0 + ((math.log10(abs(rv)) - log_lo) / log_span) * 82.0, 2)
                    if abs(rv) > 0
                    else 0.0
                )
            norm_items.append(
                {
                    "value": norm_h,
                    "rawValue": rv,
                    "rawUnit": u_s,
                    "rawFormatted": raw_lbl,
                    "label": {
                        "show": True,
                        "position": "top",
                        "color": "#e2e8f0",
                        "fontSize": 10.5,
                        "formatter": raw_lbl,
                    },
                }
            )
        ec_series.append(
            {
                "name": s_name,
                "type": "bar",
                "barMaxWidth": 28 if len(series_specs_raw) <= 2 else 20,
                "itemStyle": {"borderRadius": [3, 3, 0, 0]},
                "emphasis": {"focus": "series"},
                "data": norm_items,
            }
        )
        if idx_s == 0:
            state.spec_series.append(
                ChartSeriesSpec(
                    series_id="custom_bar_primary",
                    name=s_name,
                    grid_index=0,
                    channel_role="bar_rank",
                    symbol="none",
                    large=False,
                    data=[
                        {"name": cat, "value": v, "unit": cat_units.get(cat, "")}
                        for cat, v in zip(x_categories, vals_row)
                        if v is not None
                    ],
                ).model_dump()
            )
    option["series"] = ec_series
    y_name = state.rendered_y_cols[0] if state.rendered_y_cols else "数值"
    state.spec_y_axes = [{"name": "归一化柱高 (%)", "metric": y_name, "grid_index": 0}]
    state.spec_facet_cells = [y_name]


def _build_custom_bar_standard(
    state: _CustomChartState,
    option: dict[str, Any],
    *,
    grid_top: int,
    x_categories: list[str],
    series_specs_raw: list[tuple[str, str, list[float | None]]],
) -> None:
    x_axis_bar, grid_bottom = _make_bar_x_axis(state.x_axis_name, x_categories, grid_idx=None, show_name=True)
    option["grid"] = {"left": 68, "right": 26, "top": grid_top, "bottom": grid_bottom}
    option["xAxis"] = x_axis_bar
    y_name = state.y_cols[0] if len(state.y_cols) == 1 else "数值"
    y_axis_opt: dict[str, Any] = {
        "type": "value",
        "name": y_name,
        "nameTextStyle": {"fontSize": 11.5, "color": "#38bdf8"},
        "axisLine": {"lineStyle": {"color": "#334155"}},
        "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
        "axisLabel": {"color": "#94a3b8", "fontSize": 10.5},
    }
    if _is_integer_axis_metric(y_name):
        y_axis_opt["minInterval"] = 1
    option["yAxis"] = y_axis_opt

    ec_series: list[dict[str, Any]] = []
    for idx_s, (_yc, s_name, vals_row) in enumerate(series_specs_raw):
        ec_series.append(
            {
                "name": s_name,
                "type": "bar",
                "barMaxWidth": 28 if len(series_specs_raw) <= 2 else 20,
                "itemStyle": {"borderRadius": [3, 3, 0, 0]},
                "emphasis": {"focus": "series"},
                "data": vals_row,
            }
        )
        if idx_s == 0:
            state.spec_series.append(
                ChartSeriesSpec(
                    series_id="custom_bar_primary",
                    name=s_name,
                    grid_index=0,
                    channel_role="bar_rank",
                    symbol="none",
                    large=False,
                    data=[{"name": cat, "value": v} for cat, v in zip(x_categories, vals_row) if v is not None],
                ).model_dump()
            )
    option["series"] = ec_series
    state.spec_y_axes = [{"name": y_name, "metric": y_name, "grid_index": 0}]
    state.spec_facet_cells = [y_name]


def _build_custom_bar(state: _CustomChartState) -> dict[str, Any]:
    eff_y_cols = list(state.y_cols)
    use_facet = bool(state.facet_col and _column_has_any_value(state.clean_rows, state.facet_col))
    x_order: list[str] = []
    seen_x: set[str] = set()
    raw_fkeys_b: list[str] = []
    seen_fb: set[str] = set()
    accum: dict[tuple[str, str, str], list[float]] = {}

    for r in state.clean_rows:
        xc, bad_x = _clean_category_value(_resolve_row_col(r, state.x_col))
        if bad_x:
            state.non_finite_cnt += 1
        if xc is None:
            continue
        if xc not in seen_x:
            seen_x.add(xc)
            x_order.append(xc)

        if use_facet and state.facet_col:
            fk, bad_f = _clean_category_value(_resolve_row_col(r, state.facet_col))
            if bad_f:
                state.non_finite_cnt += 1
            fk_use = fk if fk is not None else "未分组"
            if fk_use not in seen_fb:
                seen_fb.add(fk_use)
                raw_fkeys_b.append(fk_use)
        else:
            fk_use = "__all__"

        for yc in eff_y_cols:
            yv, bad_y = _parse_finite_number(_resolve_row_col(r, yc))
            if bad_y:
                state.non_finite_cnt += 1
            if yv is None:
                continue
            accum.setdefault((fk_use, yc, xc), []).append(yv)

    if use_facet and x_order and _detect_col_is_numeric(state.clean_rows, state.x_col):
        x_categories = _sort_axis_categories(x_order, numeric_sort=True, is_ambr=False)
    else:
        x_categories = x_order

    if use_facet and state.facet_col:
        state.facet_values = _sort_axis_categories(
            raw_fkeys_b,
            numeric_sort=(state.facet_col.lower() != "ambr"),
            is_ambr=(state.facet_col.lower() == "ambr"),
        )
        group_order_b = state.facet_values
    else:
        group_order_b = ["__all__"]

    series_specs_raw: list[tuple[str, str, list[float | None]]] = []
    seen_ren_b: set[str] = set()
    for g_key in group_order_b:
        for yc in eff_y_cols:
            vals_row: list[float | None] = []
            has_any_val = False
            for xc in x_categories:
                bucket = accum.get((g_key, yc, xc))
                if bucket:
                    vals_row.append(round(sum(bucket) / len(bucket), 6))
                    has_any_val = True
                else:
                    vals_row.append(None)
            if not has_any_val:
                continue
            if yc.lower() not in seen_ren_b:
                seen_ren_b.add(yc.lower())
                state.rendered_y_cols.append(yc)
            if use_facet:
                s_name = f"{g_key} · {yc}" if len(eff_y_cols) > 1 else f"{state.facet_col}={g_key}"
            else:
                s_name = yc
            series_specs_raw.append((yc, s_name, vals_row))

    _record_missing_y_cols(state, seen_ren_b)

    n_cats_raw = len(x_categories)
    if series_specs_raw:
        state.points_before = n_cats_raw * len(series_specs_raw)
        keep_idxs, did_ds = _downsample_category_indices(
            n_cats_raw,
            state.cap,
            [vals for _, _, vals in series_specs_raw],
        )
        if did_ds:
            state.any_downsampled = True
            x_categories = [x_categories[i] for i in keep_idxs]
            series_specs_raw = [
                (yc, sname, [vals[i] for i in keep_idxs]) for yc, sname, vals in series_specs_raw
            ]
        state.points_after = len(x_categories) * len(series_specs_raw)

    multi_y_clusters, melted_cat_clusters, cat_units = _detect_bar_scale_protection(
        state,
        x_categories=x_categories,
        series_specs_raw=series_specs_raw,
    )

    legend_names = [s[1] for s in series_specs_raw]
    show_legend = len(legend_names) > 1
    option, grid_top = _base_custom_option(
        title=state.title,
        subtitle=state.subtitle,
        show_legend=show_legend,
        legend_names=legend_names if show_legend else None,
    )
    option["tooltip"] = {
        "trigger": "axis",
        "axisPointer": {"type": "shadow"},
        "backgroundColor": "rgba(15,23,42,0.95)",
        "borderColor": "#334155",
        "textStyle": {"color": "#e2e8f0", "fontSize": 12},
    }

    if state.scale_protection_mode == "dual_y_axis" and len(multi_y_clusters) == 2:
        _build_custom_bar_dual_y_axis(
            state,
            option,
            grid_top=grid_top,
            x_categories=x_categories,
            series_specs_raw=series_specs_raw,
            multi_y_clusters=multi_y_clusters,
        )
    elif state.scale_protection_mode == "small_multiples" and (len(multi_y_clusters) >= 3 or len(melted_cat_clusters) >= 2):
        _build_custom_bar_small_multiples(
            state,
            option,
            grid_top=grid_top,
            x_categories=x_categories,
            series_specs_raw=series_specs_raw,
            multi_y_clusters=multi_y_clusters,
            melted_cat_clusters=melted_cat_clusters,
            cat_units=cat_units,
        )
    elif state.scale_protection_mode == "normalized_with_raw_labels":
        _build_custom_bar_normalized(
            state,
            option,
            grid_top=grid_top,
            x_categories=x_categories,
            series_specs_raw=series_specs_raw,
            cat_units=cat_units,
        )
    else:
        _build_custom_bar_standard(
            state,
            option,
            grid_top=grid_top,
            x_categories=x_categories,
            series_specs_raw=series_specs_raw,
        )
    return option
