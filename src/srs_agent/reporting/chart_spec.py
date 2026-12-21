"""ECharts 5 同源声明式 ChartSpec 构建器（适配 large:true 三序列散点、symIdx×RB 热力与自动条形降级）。"""

from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import math
import re
from typing import Any, Literal

import duckdb

from ..data.header_norm import sql_ident
from ..schemas import (
    ChartMarkLine,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    DrillLevel,
    sanitize_json_value,
)

_INTEGER_AXIS_RE = re.compile(
    r"\b(schRank|schedRank|suRank|ueLayerNum|selLayerNum|bwpId|symIdx|ktcIdx|combIdx)\b",
    re.IGNORECASE,
)


def _is_integer_axis_metric(name: Any) -> bool:
    """判断指标/纵轴名称是否属于离散整数轴（如 Rank/层数/BWP/符号/梳齿编号）。"""
    return bool(_INTEGER_AXIS_RE.search(str(name or "")))


def _normalize_ktc_val(raw: Any) -> int | str | None:
    """规范化梳齿编号值为 int（优先）或去空白 str，空值返回 None。"""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s or s.lower() == "none":
        return None
    try:
        fv = float(s)
        if math.isfinite(fv) and abs(fv - round(fv)) < 1e-6:
            return int(round(fv))
    except (TypeError, ValueError):
        pass
    return s


def _parse_wall_utc_ms(date_str: Any, time_str: Any) -> int | None:
    """将 CSV 的 uwDate/uwTime 解析为墙钟 UTC 毫秒（前端统一用 getUTC* 渲染，杜绝跨时区偏移）。"""
    if not time_str:
        return None
    ts = str(time_str).strip()
    if not ts:
        return None
    ds = str(date_str).strip() if date_str else "1970-01-01"
    if not ds or ds.lower() == "none":
        ds = "1970-01-01"
    for fmt in ("%Y/%m/%d %H:%M:%S.%f", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            parsed = dt.datetime.strptime(f"{ds} {ts}", fmt).replace(tzinfo=dt.timezone.utc)
            return int(round(parsed.timestamp() * 1000))
        except ValueError:
            continue
    return None


def _format_utc_hms_ms(epoch_ms: int) -> str:
    d = dt.datetime.fromtimestamp(epoch_ms / 1000.0, tz=dt.timezone.utc)
    return d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"


def _sort_facet_keys(keys: list[str], is_ambr: bool) -> list[str]:
    if not is_ambr:
        return sorted(keys)
    from ..data.joint_l1_l2 import _natural_ambr_sort_key

    def _k(v: str) -> tuple[int, Any]:
        if v == "未匹配AMBR":
            return (1, (9, 0.0, v))
        return (0, _natural_ambr_sort_key(v))

    return sorted(keys, key=_k)


def _resolve_facet_dim(
    facet_col: str | None, available_cols: set[str] | None
) -> tuple[str, bool, str]:
    """返回 (facet_sql_expr, is_ambr_facet, facet_unit_label)。"""
    cols_ok = available_cols is None or ("ambr" in available_cols)
    if facet_col == "ambr" and cols_ok and available_cols is not None and "ambr" in available_cols:
        return "COALESCE(NULLIF(TRIM(CAST(ambr AS VARCHAR)), ''), '未匹配AMBR')", True, "AMBR"
    has_cell = available_cols is None or ("cell_key" in available_cols)
    return ("COALESCE(cell_key, 'unknown_cell')" if has_cell else "'default_cell'"), False, "小区"


def _resolve_duckdb_scs_khz(
    con: duckdb.DuckDBPyConnection | None,
    available_cols: set[str] | None,
    scs_khz: int | None,
    table_name: str = "v_l1_srs_raw",
) -> int:
    """解析有效子载波间隔 SCS (kHz)：显式参数优先，否则当视图含 scs_khz 列时自动从 DuckDB 读取，兜底 30。"""
    if scs_khz is not None and not isinstance(scs_khz, bool):
        try:
            sv = float(scs_khz)
            if math.isfinite(sv) and sv > 0:
                return max(15, int(round(sv)))
        except (TypeError, ValueError):
            pass
    if con is not None and (available_cols is None or "scs_khz" in available_cols):
        cand_tables = (table_name, "v_l1_srs_valid") if table_name != "v_l1_srs_valid" else ("v_l1_srs_valid", "v_l1_srs_raw")
        for tbl in cand_tables:
            try:
                row = con.execute(f"SELECT scs_khz FROM {tbl} WHERE scs_khz IS NOT NULL LIMIT 1").fetchone()
                if row and row[0] is not None and not isinstance(row[0], bool):
                    sv = float(row[0])
                    if math.isfinite(sv) and sv > 0:
                        return max(15, int(round(sv)))
            except Exception:
                continue
    return 30


def build_cdf_chart_spec(
    con: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    metric: str,
    dataset_labels: dict[str, str],
    available_cols: set[str] | None = None,
    drill_level: DrillLevel = DrillLevel.CELL,
    scs_khz: int | None = None,
    facet_col: str | None = None,
) -> ChartSpec:
    eff_scs = _resolve_duckdb_scs_khz(con, available_cols, scs_khz, "v_l1_srs_valid")
    mq = sql_ident(metric)
    cell_expr, is_ambr_facet, facet_lbl = _resolve_facet_dim(facet_col, available_cols)
    has_facet_filter = is_ambr_facet or available_cols is None or ("cell_key" in available_cols)

    raw_cells = [
        str(r[0])
        for r in con.execute(
            f"SELECT DISTINCT {cell_expr} AS ck FROM v_l1_srs_valid WHERE {mq} IS NOT NULL ORDER BY ck"
        ).fetchall()
    ]
    cells_ordered = _sort_facet_keys(raw_cells, is_ambr_facet) or ["default_cell"]
    cell_to_grid = {ck: idx for idx, ck in enumerate(cells_ordered)}

    series: list[ChartSeriesSpec] = []
    y_axes: list[dict[str, Any]] = []
    for ck in cells_ordered:
        g_idx = cell_to_grid[ck]
        ax_tag = f"AMBR {ck}" if is_ambr_facet else ck
        y_axes.append({"name": f"CDF ({ax_tag})", "min": 0.0, "max": 1.0, "grid_index": g_idx, "cell_key": ck})
        ck_lit = ck.replace("'", "''")
        for idx, (did, label) in enumerate(dataset_labels.items()):
            dlit = did.replace("'", "''")
            where_cell = f"AND {cell_expr} = '{ck_lit}'" if has_facet_filter else ""
            vals = [
                float(r[0])
                for r in con.execute(
                    f"SELECT {mq} FROM v_l1_srs_valid WHERE dataset_id = '{dlit}' {where_cell} AND {mq} IS NOT NULL ORDER BY {mq}"
                ).fetchall()
            ]
            n = len(vals)
            if n == 0:
                continue
            step = max(1, n // 200)
            pts = [[round(vals[i], 4), round((i + 1) / n, 4)] for i in range(0, n, step)]
            if pts[-1][0] != round(vals[-1], 4):
                pts.append([round(vals[-1], 4), 1.0])
            series.append(
                ChartSeriesSpec(
                    series_id=f"cdf_{ck}_{idx}_{did}",
                    name=f"{ax_tag} · {label}" if len(cells_ordered) > 1 else label,
                    grid_index=g_idx,
                    channel_role="cdf_curve",
                    symbol="none",
                    large=False,
                    data=pts,
                )
            )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.CDF,
        title=f"{metric} 分 {facet_lbl} 累积分布对比 (CDF)" if len(cells_ordered) > 1 else f"{metric} 累积分布对比 (CDF)",
        drill_level=drill_level,
        scs_khz=eff_scs,
        dataset_labels=dataset_labels,
        facet_cells=cells_ordered,
        x_axis_name=metric,
        y_axes=y_axes,
        series=series,
    )


def build_scatter_chart_spec(
    con: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    metric: str,
    dataset_labels: dict[str, str],
    available_cols: set[str],
    sentinels: list[int | float] | None = None,
    extreme_bounds: tuple[float, float] | None = None,
    drill_level: DrillLevel = DrillLevel.RESOURCE,
    scs_khz: int | None = None,
    max_points: int = 100_000,
    changepoint_markers: list[dict[str, Any]] | None = None,
    facet_col: str | None = None,
) -> ChartSpec:
    """严格遵循 ECharts 5 large:true 工程护栏：
    1. 多小区（或按 AMBR 分面）场景下拆分为独立子图（独立 grid_index），避免基线叠加遮挡；
    2. 所有子图锁定统一帧级对齐横轴 shared_x_frame_bounds（按每帧 slot 数取整，如 30kHz 为 20 slot/帧），
       同时附带墙钟时间锚点 (time_anchor_slot, time_anchor_epoch_ms)，前端横轴渲染为人类可读时间 (HH:MM:SS.mmm)；
    3. 每子图内拆分为 normal / extreme / sentinel_top 独立序列。
    """
    eff_scs = _resolve_duckdb_scs_khz(con, available_cols, scs_khz, "v_l1_srs_raw")
    mq = sql_ident(metric)
    if "ueSymPos" in available_cols and "symIdx" in available_cols:
        sym_expr = "COALESCE(ueSymPos, symIdx, 0)"
    elif "ueSymPos" in available_cols:
        sym_expr = "COALESCE(ueSymPos, 0)"
    elif "symIdx" in available_cols:
        sym_expr = "COALESCE(symIdx, 0)"
    else:
        sym_expr = "0"
    bwp_expr = "bwpId" if "bwpId" in available_cols else "NULL"
    rb_expr = "freqUserRbNum" if "freqUserRbNum" in available_cols else "NULL"
    res_expr = "COALESCE(resourceId, 0)" if "resourceId" in available_cols else "0"
    cell_expr, is_ambr_facet, facet_lbl = _resolve_facet_dim(facet_col, available_cols)
    date_expr = "uwDate" if "uwDate" in available_cols else "NULL"
    time_expr = "uwTime" if "uwTime" in available_cols else "NULL"

    base_where = f"flow_status = 'VALID_FLOW' AND radio_slot IS NOT NULL AND {mq} IS NOT NULL"
    cnt_row = con.execute(f"SELECT COUNT(*) FROM v_l1_srs_raw WHERE {base_where}").fetchone()
    total_raw_pts = int(cnt_row[0] or 0) if cnt_row else 0
    if total_raw_pts > int(max_points):
        stride = max(2, (total_raw_pts + int(max_points) - 1) // int(max_points))
        rows = con.execute(
            f"""
            WITH numbered AS (
                SELECT record_id, file_id, file_row_id, radio_slot, {sym_expr} AS _sym, {mq} AS _val,
                       {res_expr} AS _res, {bwp_expr} AS _bwp, {rb_expr} AS _rb, {cell_expr} AS _ck,
                       {date_expr} AS _wd, {time_expr} AS _wt,
                       ROW_NUMBER() OVER (PARTITION BY {cell_expr} ORDER BY radio_slot, file_row_id) - 1 AS _rn
                FROM v_l1_srs_raw
                WHERE {base_where}
            )
            SELECT record_id, file_id, file_row_id, radio_slot, _sym, _val, _res, _bwp, _rb, _ck, _wd, _wt
            FROM numbered
            WHERE (_rn % {stride}) = 0
            ORDER BY radio_slot, file_row_id
            LIMIT {int(max_points)}
            """
        ).fetchall()
    else:
        rows = con.execute(
            f"""
            SELECT record_id, file_id, file_row_id, radio_slot, {sym_expr}, {mq}, {res_expr}, {bwp_expr}, {rb_expr}, {cell_expr}, {date_expr}, {time_expr}
            FROM v_l1_srs_raw
            WHERE {base_where}
            ORDER BY radio_slot, file_row_id
            """
        ).fetchall()

    sent_set = set(float(v) for v in (sentinels or []))
    cells_ordered = _sort_facet_keys(list({str(r[9]) for r in rows}), is_ambr_facet) or ["default_cell"]
    cell_to_grid = {ck: idx for idx, ck in enumerate(cells_ordered)}

    normal_buckets: dict[tuple[str, int], list[list[float]]] = {}
    normal_ptrs: dict[tuple[str, int], list[list[int]]] = {}
    extreme_by_cell: dict[str, list[list[float]]] = {}
    extreme_ptrs: dict[str, list[list[int]]] = {}
    sentinel_by_cell: dict[str, list[list[float]]] = {}
    sentinel_ptrs: dict[str, list[list[int]]] = {}
    mark_lines: list[ChartMarkLine] = []

    file_idx_map: dict[str, int] = {}
    prev_bwp_by_cell: dict[str, Any] = {}
    prev_rb_by_cell: dict[str, Any] = {}
    min_slot: int | None = None
    max_slot: int | None = None
    min_x_val: float | None = None
    max_x_val: float | None = None
    wall_samples: list[tuple[float, int, str]] = []  # (x_slot_with_sym, epoch_ms, date_str)

    for rec_id, fid, row_id, r_slot, sym_idx, val, res_id, bwp, rb_num, cell_k, uw_date, uw_time in rows:
        ck = str(cell_k)
        g_idx = cell_to_grid[ck]
        rs = int(r_slot)
        sym_pos = int(sym_idx) if sym_idx is not None else 0
        min_slot = rs if min_slot is None else min(min_slot, rs)
        max_slot = rs if max_slot is None else max(max_slot, rs)

        f_idx = file_idx_map.setdefault(str(fid), len(file_idx_map))
        x_val = round(float(rs) + float(sym_pos) / 14.0, 4)
        min_x_val = x_val if min_x_val is None else min(min_x_val, x_val)
        max_x_val = x_val if max_x_val is None else max(max_x_val, x_val)
        ptr = [int(rec_id), f_idx, int(row_id), rs, sym_pos]
        fv = float(val)

        w_ms = _parse_wall_utc_ms(uw_date, uw_time)
        if w_ms is not None:
            wall_samples.append((x_val, w_ms, str(uw_date).strip()))

        if ck in prev_bwp_by_cell and bwp != prev_bwp_by_cell[ck]:
            mark_lines.append(
                ChartMarkLine(
                    x_slot=x_val,
                    kind="bwp_switch",
                    label=f"{ck} bwpId:{prev_bwp_by_cell[ck]}→{bwp}",
                    grid_index=g_idx,
                )
            )
        if ck in prev_rb_by_cell and rb_num != prev_rb_by_cell[ck]:
            mark_lines.append(
                ChartMarkLine(
                    x_slot=x_val,
                    kind="rb_num_change",
                    label=f"{ck} RB:{prev_rb_by_cell[ck]}→{rb_num}",
                    grid_index=g_idx,
                )
            )
        prev_bwp_by_cell[ck] = bwp
        prev_rb_by_cell[ck] = rb_num

        if fv in sent_set:
            sentinel_by_cell.setdefault(ck, []).append([x_val, 0.0, fv])
            sentinel_ptrs.setdefault(ck, []).append(ptr)
        elif extreme_bounds and (fv < extreme_bounds[0] or fv > extreme_bounds[1]):
            extreme_by_cell.setdefault(ck, []).append([x_val, round(fv, 4)])
            extreme_ptrs.setdefault(ck, []).append(ptr)
        else:
            key = (ck, int(res_id))
            normal_buckets.setdefault(key, []).append([x_val, round(fv, 4)])
            normal_ptrs.setdefault(key, []).append(ptr)

    # 计算帧级对齐的共享 X 轴边界 + 决策1方案A 全域整秒边界精确标定墙钟锚点（30 kHz 下 1 slot = 0.5 ms，每帧 20 slot = 10 ms；15 kHz 下 1 slot = 1.0 ms，每帧 10 slot = 10 ms）
    slots_per_subframe = max(1, eff_scs // 15)
    slots_per_frame = 10 * slots_per_subframe
    slot_ms = 1.0 / slots_per_subframe
    shared_frame_bounds: tuple[int, int] | None = None
    time_anchor_slot: int | None = None
    time_anchor_epoch_ms: int | None = None
    subtitle = ""

    if min_slot is not None and max_slot is not None:
        aligned_min = (min_slot // slots_per_frame) * slots_per_frame
        aligned_max = ((max_slot // slots_per_frame) + 1) * slots_per_frame
        shared_frame_bounds = (aligned_min, aligned_max)
        time_anchor_slot = aligned_min
        # 决策2方案A：副标题优先展示原始 CSV 可检索的 mod-1024 SFN，跨 10.24s 周期时附注周期跨度
        start_sfn_raw = min_slot // slots_per_frame
        end_sfn_raw = max_slot // slots_per_frame
        start_sfn_mod = start_sfn_raw % 1024
        end_sfn_mod = end_sfn_raw % 1024
        cycle_span = (end_sfn_raw // 1024) - (start_sfn_raw // 1024)
        if cycle_span > 0:
            sfn_span_str = f"SFN {start_sfn_mod} → {end_sfn_mod} (跨 {cycle_span} 周期)"
        else:
            sfn_span_str = f"SFN {start_sfn_mod}~{end_sfn_mod}"

        if wall_samples:
            ref_date = wall_samples[0][2]
            has_frac = any((w_ms % 1000) != 0 for _, w_ms, _ in wall_samples)
            distinct_secs = {w_ms // 1000 for _, w_ms, _ in wall_samples}
            if has_frac:
                t0_cands = sorted(w_ms - (xv - aligned_min) * slot_ms for xv, w_ms, _ in wall_samples)
                t0_f = t0_cands[len(t0_cands) // 2]
            else:
                lbs = [w_ms - (xv - aligned_min) * slot_ms for xv, w_ms, _ in wall_samples]
                ubs = [w_ms + 1000.0 - (xv - aligned_min) * slot_ms for xv, w_ms, _ in wall_samples]
                lb_ms = max(lbs)
                ub_ms = min(ubs)
                if len(distinct_secs) >= 2:
                    if lb_ms < ub_ms:
                        t0_f = 0.5 * (lb_ms + ub_ms)
                    else:
                        mid_cands = sorted(w_ms + 500.0 - (xv - aligned_min) * slot_ms for xv, w_ms, _ in wall_samples)
                        med_t0 = mid_cands[len(mid_cands) // 2]
                        first_x, first_w, _ = wall_samples[0]
                        clamp_lo = first_w - (first_x - aligned_min) * slot_ms
                        clamp_hi = first_w + 999.0 - (first_x - aligned_min) * slot_ms
                        t0_f = max(clamp_lo, min(clamp_hi, med_t0))
                else:
                    t0_f = lb_ms
            if not has_frac:
                earliest_wall_ms = float(min(w_ms for _, w_ms, _ in wall_samples))
                if t0_f < earliest_wall_ms and (earliest_wall_ms < ub_ms or len(distinct_secs) == 1):
                    t0_f = earliest_wall_ms
            time_anchor_epoch_ms = int(round(t0_f))
            eff_min_x = min_x_val if min_x_val is not None else float(min_slot)
            eff_max_x = max_x_val if max_x_val is not None else float(max_slot)
            start_ms = int(round(time_anchor_epoch_ms + (eff_min_x - time_anchor_slot) * slot_ms))
            end_ms = int(round(time_anchor_epoch_ms + (eff_max_x - time_anchor_slot) * slot_ms))
            subtitle = (
                f"{ref_date} {_format_utc_hms_ms(start_ms)} ~ {_format_utc_hms_ms(end_ms)}"
                f" · {sfn_span_str} · {eff_scs}kHz"
            )
        else:
            dur_s = (aligned_max - aligned_min) * slot_ms / 1000.0
            subtitle = (
                f"相对时长 0.000s ~ +{dur_s:.3f}s"
                f" · {sfn_span_str} · {eff_scs}kHz"
            )

    series: list[ChartSeriesSpec] = []
    y_axes: list[dict[str, Any]] = []
    is_int_axis = _is_integer_axis_metric(metric)
    for ck in cells_ordered:
        g_idx = cell_to_grid[ck]
        ya_entry: dict[str, Any] = {
            "name": f"{metric} ({facet_lbl} {ck})",
            "metric": metric,
            "grid_index": g_idx,
            "cell_key": ck,
        }
        if is_int_axis:
            ya_entry["integer_axis"] = True
        y_axes.append(ya_entry)

        for (_, rk) in sorted(k for k in normal_buckets.keys() if k[0] == ck):
            series.append(
                ChartSeriesSpec(
                    series_id=f"normal_{ck}_res_{rk}",
                    name=f"{facet_lbl} {ck} · resourceId={rk}",
                    grid_index=g_idx,
                    channel_role="normal",
                    symbol="circle",
                    large=True,
                    data=normal_buckets[(ck, rk)],
                    pointers=normal_ptrs[(ck, rk)],
                )
            )
        if ck in extreme_by_cell:
            series.append(
                ChartSeriesSpec(
                    series_id=f"extreme_{ck}",
                    name=f"{facet_lbl} {ck} · 物理极端值 (◇)",
                    grid_index=g_idx,
                    channel_role="extreme",
                    symbol="diamond",
                    large=False,
                    data=extreme_by_cell[ck],
                    pointers=extreme_ptrs[ck],
                )
            )
        if ck in sentinel_by_cell:
            series.append(
                ChartSeriesSpec(
                    series_id=f"sentinel_{ck}",
                    name=f"{facet_lbl} {ck} · 列级哨兵通道 (✕)",
                    grid_index=g_idx,
                    channel_role="sentinel_top",
                    symbol="path_cross",
                    large=False,
                    data=sentinel_by_cell[ck],
                    pointers=sentinel_ptrs[ck],
                )
            )

    for cp in changepoint_markers or []:
        ck = str(cp.get("cell_key", ""))
        if ck in cell_to_grid and cp.get("radio_slot") is not None:
            mark_lines.append(
                ChartMarkLine(
                    x_slot=float(cp["radio_slot"]),
                    kind="changepoint",
                    label=f"突变 {cp.get('wall_time', '')} ({cp.get('value_before')}→{cp.get('value_after')})",
                    grid_index=cell_to_grid[ck],
                )
            )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.SCATTER,
        title=f"{metric} 分{facet_lbl}独立散点图（时间轴帧级对齐）",
        subtitle=subtitle,
        drill_level=drill_level,
        scs_khz=eff_scs,
        dataset_labels=dataset_labels,
        file_map={v: k for k, v in file_idx_map.items()},
        facet_cells=cells_ordered,
        shared_x_frame_bounds=shared_frame_bounds,
        time_anchor_slot=time_anchor_slot,
        time_anchor_epoch_ms=time_anchor_epoch_ms,
        x_axis_name=f"时间 (HH:MM:SS.mmm · 多{facet_lbl}帧级对齐)" if time_anchor_epoch_ms is not None else f"相对时间 (+s · 多{facet_lbl}帧级对齐)",
        y_axes=y_axes,
        mark_lines=mark_lines[:30],
        series=series,
    )


def build_heatmap_chart_spec(
    con: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    metric: str,
    dataset_labels: dict[str, str],
    available_cols: set[str],
    drill_level: DrillLevel = DrillLevel.FREQ_RB,
    agg_func: str = "p50",
    scs_khz: int | None = None,
    metric_unit: str = "",
    facet_col: str | None = None,
) -> ChartSpec:
    """构建 2D 时频热力图或 Slot×Sym×Ktc×RB 符号级指纹热力图（按小区或 AMBR 独立子图，不同时隙与梳齿绝不混叠，无数据严格留空不补 0）。"""
    eff_scs = _resolve_duckdb_scs_khz(con, available_cols, scs_khz, "v_l1_srs_valid")
    mq = sql_ident(metric)
    mqd = f"CAST({mq} AS DOUBLE)"
    lin_valid = f"isfinite({mqd}) AND {mqd} BETWEEN -200.0 AND 100.0"
    safe_lin_sql = (
        f"CASE WHEN COUNT({mq}) FILTER (WHERE {lin_valid}) > 0 "
        f"THEN 10.0 * LOG10(AVG(POW(10.0, (CASE WHEN {lin_valid} THEN {mqd} ELSE NULL END) / 10.0)) "
        f"FILTER (WHERE {lin_valid})) ELSE NULL END"
    )
    agg_sql = {
        "p50": f"QUANTILE_CONT({mq}, 0.50)",
        "p95": f"QUANTILE_CONT({mq}, 0.95)",
        "linear_mean": safe_lin_sql,
        "mean": f"AVG({mq})",
        "count": f"COUNT({mq})",
    }.get(agg_func.lower(), f"QUANTILE_CONT({mq}, 0.50)")

    slots_per_subframe = max(1, eff_scs // 15)
    slots_per_frame = 10 * slots_per_subframe
    if "subFrmNum" in available_cols and "slotId" in available_cols:
        slot_expr = (
            f"COALESCE(CAST(subFrmNum * {slots_per_subframe} + slotId AS BIGINT), "
            f"CAST(radio_slot % {slots_per_frame} AS BIGINT))"
        )
    elif "slotId" in available_cols:
        slot_expr = f"COALESCE(CAST(slotId AS BIGINT), CAST(radio_slot % {slots_per_frame} AS BIGINT))"
    else:
        slot_expr = f"CAST(radio_slot % {slots_per_frame} AS BIGINT)"

    ktc_col = next((c for c in ("ktcIdx", "combIdx", "combOffset", "ktcType") if c in available_cols), None)
    ktc_type_col = "ktcType" if ("ktcType" in available_cols and ktc_col != "ktcType") else None
    y_col = "CAST(FLOOR(freqUserRbStart / 16) * 16 AS BIGINT)" if "freqUserRbStart" in available_cols else "CAST(0 AS BIGINT)"
    cell_expr, is_ambr_facet, facet_lbl = _resolve_facet_dim(facet_col, available_cols)
    clean_unit = str(metric_unit or "").strip()
    unit_suffix = f" ({clean_unit})" if clean_unit else ""

    if drill_level == DrillLevel.SYM_RB:
        has_sym = ("ueSymPos" in available_cols) or ("symIdx" in available_cols)
        if "ueSymPos" in available_cols and "symIdx" in available_cols:
            sym_expr = "COALESCE(CAST(ueSymPos AS BIGINT), CAST(symIdx AS BIGINT), 0)"
        elif "ueSymPos" in available_cols:
            sym_expr = "COALESCE(CAST(ueSymPos AS BIGINT), 0)"
        elif "symIdx" in available_cols:
            sym_expr = "COALESCE(CAST(symIdx AS BIGINT), 0)"
        else:
            sym_expr = "CAST(0 AS BIGINT)"
        ktc_expr = f"CAST({sql_ident(ktc_col)} AS VARCHAR)" if ktc_col else "NULL"

        rows = con.execute(
            f"""
            SELECT {cell_expr} AS ck, {slot_expr} AS sl, {sym_expr} AS sy, {ktc_expr} AS kt,
                   {y_col} AS yb, {agg_sql} AS z_val, COUNT({mq}) AS cnt
            FROM v_l1_srs_valid
            WHERE {mq} IS NOT NULL AND radio_slot IS NOT NULL
            GROUP BY ck, sl, sy, kt, yb
            ORDER BY ck, sl, sy, kt, yb
            """
        ).fetchall()

        valid_rows: list[tuple[str, int, int, int | str | None, int, float, int]] = []
        for ck, sl, sy, kt, yb, zv, cnt in rows:
            if sl is None or zv is None:
                continue
            raw_fv = float(zv)
            if not math.isfinite(raw_fv):
                continue
            sl_i = int(sl)
            sy_i = int(sy) if sy is not None else 0
            yb_i = int(yb) if yb is not None else 0
            kt_norm = _normalize_ktc_val(kt)
            valid_rows.append((str(ck), sl_i, sy_i, kt_norm, yb_i, round(raw_fv, 3), int(cnt)))

        cells_ordered = _sort_facet_keys(list({r[0] for r in valid_rows}), is_ambr_facet) or ["default_cell"]
        cell_to_grid = {ck: idx for idx, ck in enumerate(cells_ordered)}

        distinct_x_pairs = sorted({(r[1], r[2]) for r in valid_rows})
        x_bins = [
            {"key": f"S{sl}·sym{sy}" if has_sym else f"S{sl}", "slot": sl, "sym": sy}
            for sl, sy in distinct_x_pairs
        ]
        x_pair_to_idx = {pair: idx for idx, pair in enumerate(distinct_x_pairs)}

        rb_buckets = sorted({r[4] for r in valid_rows})
        rb_to_idx = {rb: idx for idx, rb in enumerate(rb_buckets)}

        raw_ktcs = {r[3] for r in valid_rows if r[3] is not None}
        distinct_ktcs: list[int | str] = sorted(
            raw_ktcs,
            key=lambda v: (0, int(v), "") if isinstance(v, int) else (1, 0, str(v)),
        )
        has_ktc = ktc_col is not None and len(distinct_ktcs) > 0

        cells_bd: dict[str, list[list[Any]]] = {ck: [] for ck in cells_ordered}
        pts_by_cell: dict[str, list[list[Any]]] = {ck: [] for ck in cells_ordered}
        all_zs: list[float] = []
        for ck, sl_i, sy_i, kt_norm, yb_i, fv, cnt_i in valid_rows:
            x_idx = x_pair_to_idx[(sl_i, sy_i)]
            rb_idx = rb_to_idx[yb_i]
            cells_bd[ck].append([x_idx, rb_idx, fv, cnt_i, sl_i, sy_i, kt_norm])
            if has_ktc:
                pts_by_cell[ck].append([x_idx, yb_i, fv, cnt_i, kt_norm])
            else:
                pts_by_cell[ck].append([x_idx, yb_i, fv, cnt_i])
            all_zs.append(fv)

        vbounds = (min(all_zs), max(all_zs)) if all_zs else None
        series: list[ChartSeriesSpec] = []
        y_axes: list[dict[str, Any]] = []
        for ck in cells_ordered:
            g_idx = cell_to_grid[ck]
            ax_tag = f"AMBR {ck}" if is_ambr_facet else ck
            y_axes.append(
                {
                    "name": f"RB×Ktc ({ax_tag})" if (has_ktc and len(distinct_ktcs) > 1) else f"RB ({ax_tag})",
                    "grid_index": g_idx,
                    "cell_key": ck,
                }
            )
            series.append(
                ChartSeriesSpec(
                    series_id=f"heatmap_{ck}",
                    name=f"{facet_lbl} {ck} · {metric} ({agg_func})",
                    grid_index=g_idx,
                    channel_role="heatmap_grid",
                    symbol="rect",
                    large=False,
                    data=pts_by_cell[ck],
                )
            )

        if has_ktc:
            dim_label = "Slot×Sym×Ktc×RB" if has_sym else "Slot×Ktc×RB"
        else:
            dim_label = "Slot×Sym×RB" if has_sym else "Slot×RB"

        return ChartSpec(
            artifact_id=artifact_id,
            chart_type=ChartType.HEATMAP,
            title=f"{metric}{unit_suffix} 分{facet_lbl} 2D 热力图 ({dim_label} · {agg_func})",
            drill_level=drill_level,
            scs_khz=eff_scs,
            dataset_labels=dataset_labels,
            facet_cells=cells_ordered,
            x_axis_name="帧内 Slot · symIdx" if has_sym else "帧内 Slot",
            y_axes=y_axes,
            visual_map_bounds=vbounds,
            series=series,
            children_breakdown={
                "mode": "slot_sym_ktc_heatmap",
                "metric": metric,
                "metric_unit": clean_unit,
                "agg_func": agg_func,
                "facet_label": facet_lbl,
                "has_slot": True,
                "has_sym": has_sym,
                "has_ktc": has_ktc,
                "ktc_col": ktc_col,
                "ktc_type_col": ktc_type_col,
                "ktc_values": distinct_ktcs,
                "x_bins": x_bins,
                "rb_buckets": rb_buckets,
                "cells": cells_bd,
            },
        )

    # 非 SYM_RB（FREQ_RB）：时间窗 × RB 热力图（0.5s 桶 = 500 * slots_per_subframe，15kHz=500 slots，30kHz=1000 slots）
    bucket_slots = 500 * slots_per_subframe
    x_col = f"CAST(FLOOR(radio_slot / {bucket_slots}) AS BIGINT)"
    rows = con.execute(
        f"""
        SELECT {cell_expr} AS ck, {x_col} AS xb, {y_col} AS yb, {agg_sql} AS z_val, COUNT({mq}) AS cnt
        FROM v_l1_srs_valid
        WHERE {mq} IS NOT NULL AND radio_slot IS NOT NULL
        GROUP BY ck, xb, yb
        ORDER BY ck, xb, yb
        """
    ).fetchall()

    cells_ordered = _sort_facet_keys(list({str(r[0]) for r in rows}), is_ambr_facet) or ["default_cell"]
    cell_to_grid = {ck: idx for idx, ck in enumerate(cells_ordered)}
    pts_by_cell = {ck: [] for ck in cells_ordered}
    all_zs = []
    for ck, xb, yb, zv, cnt in rows:
        if xb is not None and zv is not None:
            raw_fv = float(zv)
            if not math.isfinite(raw_fv):
                continue
            fv = round(raw_fv, 3)
            pts_by_cell[str(ck)].append([int(xb), int(yb), fv, int(cnt)])
            all_zs.append(fv)

    vbounds = (min(all_zs), max(all_zs)) if all_zs else None

    # 为时频热力图提取墙钟时间锚点
    time_anchor_slot: int | None = None
    time_anchor_epoch_ms: int | None = None
    if "uwDate" in available_cols and "uwTime" in available_cols:
        ref = con.execute(
            "SELECT radio_slot, uwDate, uwTime FROM v_l1_srs_valid WHERE radio_slot IS NOT NULL AND uwDate IS NOT NULL AND uwTime IS NOT NULL ORDER BY radio_slot LIMIT 1"
        ).fetchone()
        if ref is not None:
            w_ms = _parse_wall_utc_ms(ref[1], ref[2])
            if w_ms is not None:
                time_anchor_slot = int(ref[0])
                time_anchor_epoch_ms = w_ms

    series = []
    y_axes = []
    for ck in cells_ordered:
        g_idx = cell_to_grid[ck]
        ax_tag = f"AMBR {ck}" if is_ambr_facet else ck
        y_axes.append({"name": f"RB ({ax_tag})", "grid_index": g_idx, "cell_key": ck})
        series.append(
            ChartSeriesSpec(
                series_id=f"heatmap_{ck}",
                name=f"{facet_lbl} {ck} · {metric} ({agg_func})",
                grid_index=g_idx,
                channel_role="heatmap_grid",
                symbol="rect",
                large=False,
                data=pts_by_cell[ck],
            )
        )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.HEATMAP,
        title=f"{metric}{unit_suffix} 分{facet_lbl} 2D 热力图 (时间窗 × RB · {agg_func})",
        drill_level=drill_level,
        scs_khz=eff_scs,
        dataset_labels=dataset_labels,
        facet_cells=cells_ordered,
        time_anchor_slot=time_anchor_slot,
        time_anchor_epoch_ms=time_anchor_epoch_ms,
        x_axis_name="时间窗 (HH:MM:SS / 0.5s 桶)",
        y_axes=y_axes,
        visual_map_bounds=vbounds,
        series=series,
        children_breakdown={
            "mode": "time_rb_heatmap",
            "metric": metric,
            "metric_unit": clean_unit,
            "agg_func": agg_func,
            "bucket_slots": bucket_slots,
        },
    )


def build_pie_or_bar_chart_spec(
    *,
    artifact_id: str,
    title: str,
    categories: list[dict[str, Any]],
    dataset_labels: dict[str, str],
    drill_level: DrillLevel = DrillLevel.RECORD,
    mutually_exclusive: bool = True,
    force_bar: bool = False,
    coverage_status: str = "complete",
    scs_khz: int = 30,
    children_breakdown: dict[str, Any] | None = None,
) -> ChartSpec:
    """互斥守恒构成渲染 PIE_CHART；若非互斥（Σ>100%）或批量横向对比（>=3 数据集）自动降级为 BAR_CHART。"""
    downgraded = force_bar or (not mutually_exclusive) or (len(dataset_labels) >= 3)
    chart_type = ChartType.BAR if downgraded else ChartType.PIE
    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=chart_type,
        title=title,
        drill_level=drill_level,
        coverage_status=coverage_status,  # type: ignore[arg-type]
        scs_khz=max(15, int(scs_khz or 30)),
        dataset_labels=dataset_labels,
        children_breakdown=children_breakdown,
        guardrail_downgraded_from="pie" if downgraded and not force_bar else None,
        series=[
            ChartSeriesSpec(
                series_id="bar_rank" if downgraded else "pie_ring",
                name=title,
                channel_role="bar_rank" if downgraded else "pie_ring",
                symbol="none",
                large=False,
                data=categories,
            )
        ],
    )


def build_joint_timeseries_chart_spec(
    *,
    artifact_id: str,
    title: str,
    subtitle: str,
    x_axis_name: str = "时间 (HH:MM:SS)",
    facets: list[dict[str, Any]],
    dataset_labels: dict[str, str],
    drill_level: DrillLevel = DrillLevel.SEGMENT,
    coverage_status: str = "complete",
    scs_khz: int = 30,
) -> ChartSpec:
    """构建 L2 537 / L1 SRS 联合分析多面板纯散点时序图（横轴 HH:MM:SS epoch_ms，默认纯散点杜绝跨断块/跨小区飞线，
    支持特性标志位右轴阶梯叠加、bwpId 切换 / bwpReConfigFlag=1 竖虚线，以及分小区与 A/B 两组并列子图拉齐对比）。

    每个 facet 格式：
      {
        "facet_label": "AMBR 1000 · 小区 101_0 · Arm A",
        "y_axis_name": "Rank (Arm A)",
        "series": [
          {"name": "suRank", "data": [[x_ms, y], ...], "role": "normal"},
          {"name": "codeUsrSpfFlag", "data": [[x_ms, 0/1], ...], "role": "flag_overlay"},
        ],
        "mark_lines": [{"x_ms": ..., "kind": "bwp_switch"|"bwp_reconfig", "label": "BWP 0→1"}],
      }
    """
    facet_cells: list[str] = []
    y_axes: list[dict[str, Any]] = []
    all_series: list[ChartSeriesSpec] = []
    all_mark_lines: list[ChartMarkLine] = []

    for g_idx, fc in enumerate(facets):
        f_lbl = str(fc.get("facet_label") or f"panel_{g_idx}")
        facet_cells.append(f_lbl)
        y_name = str(fc.get("y_axis_name") or f_lbl)
        fc_series = fc.get("series") or []
        is_int_facet = _is_integer_axis_metric(y_name) or any(
            _is_integer_axis_metric(s_cfg.get("name"))
            for s_cfg in fc_series
            if isinstance(s_cfg, dict) and str(s_cfg.get("role") or "normal") != "flag_overlay"
        )
        ya_entry: dict[str, Any] = {
            "name": y_name,
            "grid_index": g_idx,
            "cell_key": f_lbl,
        }
        if is_int_facet:
            ya_entry["integer_axis"] = True
        y_axes.append(ya_entry)
        for s_idx, s_cfg in enumerate(fc_series):
            raw_pts = s_cfg.get("data") or []
            if not raw_pts:
                continue
            pts = sorted(raw_pts, key=lambda p: p[0])
            role = str(s_cfg.get("role") or "normal")
            if role == "flag_overlay" and len(pts) > 1:
                # 特性标志位右轴阶梯覆层在 >30s 断档处主动插入 null 断开，绝不跨空白时段拉长横线
                gapped: list[list[Any]] = [pts[0]]
                for prev_p, cur_p in zip(pts, pts[1:]):
                    if isinstance(prev_p[0], (int, float)) and isinstance(cur_p[0], (int, float)):
                        if (cur_p[0] - prev_p[0]) > 30_000:
                            gapped.append([prev_p[0] + 1, None])
                    gapped.append(cur_p)
                pts = gapped
            is_scatter = role in ("normal", "extreme", "sentinel_top")
            all_series.append(
                ChartSeriesSpec(
                    series_id=f"joint_g{g_idx}_s{s_idx}_{s_cfg.get('name', 'metric')}",
                    name=str(s_cfg.get("name") or f"series_{s_idx}"),
                    grid_index=g_idx,
                    channel_role=role,  # type: ignore[arg-type]
                    symbol="circle" if is_scatter else ("none" if len(pts) > 80 else "circle"),
                    large=bool(is_scatter and len(pts) > 500),
                    data=pts,
                )
            )
        for ml in fc.get("mark_lines") or []:
            all_mark_lines.append(
                ChartMarkLine(
                    x_slot=float(ml["x_ms"]),
                    kind=str(ml.get("kind") or "bwp_switch"),  # type: ignore[arg-type]
                    label=str(ml.get("label") or "BWP"),
                    grid_index=g_idx,
                )
            )

    # V-41：跨所有分面拉齐纵轴量程（忽略 flag_overlay 与 sentinel_top），确保 A/B 两组及多小区上下对比可直接目视对齐
    meas_ys: list[float] = []
    for s in all_series:
        if s.channel_role in ("flag_overlay", "sentinel_top"):
            continue
        for pt in s.data:
            if isinstance(pt, (list, tuple)) and len(pt) >= 2:
                yv = _to_finite_float(pt[1])
                if yv is not None:
                    meas_ys.append(yv)

    shared_y_bounds: list[float] | None = None
    if meas_ys:
        raw_min = min(meas_ys)
        raw_max = max(meas_ys)
        span = raw_max - raw_min
        y_names_joined = " ".join(str(ya.get("name") or "") for ya in y_axes).lower()
        is_rho_norm = ("ρ" in y_names_joined or "rho" in y_names_joined) and raw_min >= -0.05 and raw_max <= 1.15
        is_small_rank = (
            "rank" in y_names_joined
            and raw_min >= 0.0
            and raw_max <= 8.5
            and all(abs(v - round(v)) < 1e-6 for v in meas_ys[:200])
        )
        if is_rho_norm:
            pad = max(0.04, span * 0.08)
            y_lo = max(0.0, round(raw_min - pad, 3))
            y_hi = min(1.05, round(max(raw_max + pad, y_lo + 0.1), 3))
        elif is_small_rank:
            y_lo = 0.0
            y_hi = float(max(1, int(math.ceil(raw_max + 0.5))))
        else:
            pad = max(0.5, abs(raw_max) * 0.15) if span <= 1e-9 else span * 0.08
            y_lo = round(raw_min - pad, 3)
            y_hi = round(raw_max + pad, 3)
        shared_y_bounds = [y_lo, y_hi]
        for ya in y_axes:
            ya["min"] = y_lo
            ya["max"] = y_hi

    children_bd: dict[str, Any] = {}
    if shared_y_bounds is not None:
        children_bd["shared_y_bounds"] = shared_y_bounds

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.SCATTER,
        title=title,
        subtitle=subtitle,
        drill_level=drill_level,
        coverage_status=coverage_status,  # type: ignore[arg-type]
        scs_khz=max(15, int(scs_khz or 30)),
        x_unit="epoch_ms",
        dataset_labels=dataset_labels,
        x_axis_name=x_axis_name,
        y_axes=y_axes,
        facet_cells=facet_cells or ["default"],
        mark_lines=all_mark_lines,
        series=all_series,
        children_breakdown=children_bd,
    )


def build_joint_group_metric_compare_chart_spec(
    *,
    artifact_id: str,
    ambr_key: str,
    title: str,
    subtitle: str,
    label_a: str,
    label_b: str,
    l2_diffs: dict[str, dict[str, Any]],
    l1_diffs: dict[str, dict[str, Any]],
    dataset_labels: dict[str, str] | None = None,
    drill_level: DrillLevel = DrillLevel.SEGMENT,
    coverage_status: str = "complete",
    scs_khz: int = 30,
) -> ChartSpec:
    """V-41：构建“相同指标在不同组（Arm A vs Arm B）的变化对比图”（3 面板同量纲布局）：
    - 顶栏：全量核心 L1+L2 指标跨组变化全景（相对变化 % 或 dB 差值，附精确 A→B 标签；RSRP/NI 优先线性功率域均值）；
    - 左下：比例类指标（0~100% 统一纵轴）A/B 并列分组柱图；
    - 右下：调度性能与增益指标 A/B 并列分组柱图。
    """
    delta_items: list[dict[str, Any]] = []
    overview_specs = (
        ("l1", ("linear_mean_usrRsrp", "mean_usrRsrp"), "L1 RSRP", "dBm", True),
        ("l1", ("linear_mean_srsUeNiDb", "mean_srsUeNiDb"), "L1 NI底噪", "dBm", True),
        ("l1", ("mean_preSinr",), "L1 SINR", "dB", True),
        ("l1", ("feature_activation_ratio_pct",), "特性生效%", "%", False),
        ("l1", ("mean_cheReliaRho_0_norm",), "ρ[0]/32767", "", False),
        ("l1", ("mean_instBfSinrGain_0",), "BF增益[0]", "dB", True),
        ("l2", ("srs_weight_ratio_pct",), "SRS权%", "%", False),
        ("l2", ("su_ratio_pct",), "SU占比%", "%", False),
        ("l2", ("mean_schRank",), "均值schRank", "", False),
        ("l2", ("mean_tb0SchMcs",), "均值tb0MCS", "", False),
        ("l2", ("spectral_efficiency",), "L2 谱效", "Byte/RB", False),
    )
    for layer, candidate_keys, short_lbl, unit, prefer_db_delta in overview_specs:
        src = l1_diffs if layer == "l1" else l2_diffs
        key = ""
        item: dict[str, Any] = {}
        va: float | None = None
        vb: float | None = None
        for cand_k in candidate_keys:
            cand_item = src.get(cand_k) or {}
            cand_va = _to_finite_float(cand_item.get("a"))
            cand_vb = _to_finite_float(cand_item.get("b"))
            if cand_va is not None and cand_vb is not None:
                key = cand_k
                item = cand_item
                va = cand_va
                vb = cand_vb
                break
        if va is None or vb is None:
            continue
        delta = _to_finite_float(item.get("delta"))
        rel_pct = _to_finite_float(item.get("rel_pct"))
        if delta is None:
            delta = round(vb - va, 4)
        # 对占比类(%)展示百分点差(pp)，对 dB/dBm 展示绝对 dB 差，对其他正数指标展示相对变化 %
        if unit == "%":
            bar_val = round(delta, 2)
            bar_unit = "pp"
            bar_label = f"{bar_val:+.1f}pp"
        elif prefer_db_delta:
            bar_val = round(delta, 2)
            bar_unit = "dB"
            bar_label = f"{bar_val:+.2f}dB"
        elif rel_pct is not None:
            bar_val = round(rel_pct, 2)
            bar_unit = "%"
            bar_label = f"{bar_val:+.1f}%"
        else:
            bar_val = round(delta, 2)
            bar_unit = unit
            bar_label = f"{bar_val:+.2f}"
        delta_items.append(
            {
                "key": key,
                "layer": "L1 SRS" if layer == "l1" else "L2 537",
                "name": short_lbl,
                "full_label": str(item.get("label") or short_lbl),
                "unit": unit,
                "a": round(va, 4),
                "b": round(vb, 4),
                "delta": round(delta, 4),
                "rel_pct": round(rel_pct, 2) if rel_pct is not None else None,
                "bar_val": bar_val,
                "bar_unit": bar_unit,
                "bar_label": bar_label,
            }
        )

    ratio_items: list[dict[str, Any]] = []
    ratio_specs = (
        ("l1", "feature_activation_ratio_pct", "特性生效%", 1.0),
        ("l2", "srs_weight_ratio_pct", "SRS权%", 1.0),
        ("l2", "pmi_weight_ratio_pct", "PMI权%", 1.0),
        ("l2", "openloop_weight_ratio_pct", "开环权%", 1.0),
        ("l2", "su_ratio_pct", "SU占比%", 1.0),
        ("l1", "mean_cheReliaRho_0_norm", "ρ[0]×100%", 100.0),
    )
    for layer, key, short_lbl, scale in ratio_specs:
        src = l1_diffs if layer == "l1" else l2_diffs
        item = src.get(key) or {}
        va = _to_finite_float(item.get("a"))
        vb = _to_finite_float(item.get("b"))
        if va is None and vb is None:
            continue
        ratio_items.append(
            {
                "name": short_lbl,
                "a": round(va * scale, 2) if va is not None else None,
                "b": round(vb * scale, 2) if vb is not None else None,
                "unit": "%",
            }
        )

    perf_items: list[dict[str, Any]] = []
    perf_specs = (
        ("l2", "spectral_efficiency", "L2谱效", "Byte/RB"),
        ("l2", "mean_suRank", "suRank", ""),
        ("l2", "mean_schRank", "schRank", ""),
        ("l2", "mean_cw0SuMcs", "suMCS", ""),
        ("l2", "mean_tb0SchMcs", "schMCS", ""),
        ("l1", "mean_preSinr", "preSinr", "dB"),
        ("l1", "mean_instBfSinrGain_0", "BF增益[0]", "dB"),
    )
    for layer, key, short_lbl, unit in perf_specs:
        src = l1_diffs if layer == "l1" else l2_diffs
        item = src.get(key) or {}
        va = _to_finite_float(item.get("a"))
        vb = _to_finite_float(item.get("b"))
        if va is None and vb is None:
            continue
        perf_items.append(
            {
                "name": short_lbl,
                "a": round(va, 2) if va is not None else None,
                "b": round(vb, 2) if vb is not None else None,
                "unit": unit,
            }
        )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.BAR,
        title=title,
        subtitle=subtitle,
        drill_level=drill_level,
        coverage_status=coverage_status,  # type: ignore[arg-type]
        scs_khz=max(15, int(scs_khz or 30)),
        dataset_labels=dataset_labels or {"arm_a": label_a, "arm_b": label_b},
        x_axis_name="核心指标",
        y_axes=[
            {"name": "跨组变化幅度", "grid_index": 0},
            {"name": "比例对比 (%)", "grid_index": 1, "min": 0.0, "max": 100.0},
            {"name": "调度与增益实测值", "grid_index": 2},
        ],
        facet_cells=["跨组变化总览", "比例类指标 (%)", "调度与增益实测"],
        series=[
            ChartSeriesSpec(
                series_id="joint_group_delta_overview",
                name=f"{label_a} → {label_b} 跨组变化",
                grid_index=0,
                channel_role="bar_rank",
                symbol="none",
                large=False,
                data=[
                    {
                        "name": it["name"],
                        "value": it["bar_val"],
                        "pct": it["rel_pct"],
                        "a": it["a"],
                        "b": it["b"],
                        "delta": it["delta"],
                        "unit": it["unit"],
                        "bar_label": it["bar_label"],
                    }
                    for it in delta_items
                ],
            )
        ],
        children_breakdown={
            "mode": "joint_group_compare",
            "ambr": ambr_key,
            "label_a": label_a,
            "label_b": label_b,
            "delta_items": delta_items,
            "ratio_items": ratio_items,
            "perf_items": perf_items,
        },
    )


def build_joint_ambr_activation_chart_spec(
    *,
    artifact_id: str,
    title: str,
    subtitle: str,
    feature_flag_field: str,
    arm_labels: list[str],
    items: list[dict[str, Any]],
    dataset_labels: dict[str, str] | None = None,
    drill_level: DrillLevel = DrillLevel.SEGMENT,
    coverage_status: str = "complete",
    scs_khz: int = 30,
) -> ChartSpec:
    """V-42：构建全量 AMBR 特性生效比例专向对比图（主口径=非空有效样本生效比例，显式标出 NULL 占比与无 SRS 匹配 AMBR）。"""
    first_arm_data = []
    for it in items:
        arms = it.get("arms") or []
        a0 = arms[0] if arms else {}
        first_arm_data.append(
            {
                "name": f"AMBR {it['ambr']}",
                "value": a0.get("non_null_pct") if a0.get("non_null_pct") is not None else 0.0,
                "status": a0.get("status") or "no_srs_match",
                "pct": a0.get("non_null_pct"),
            }
        )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.BAR,
        title=title,
        subtitle=subtitle,
        drill_level=drill_level,
        coverage_status=coverage_status,  # type: ignore[arg-type]
        scs_khz=max(15, int(scs_khz or 30)),
        dataset_labels=dataset_labels or {},
        x_axis_name="AMBR 用户",
        y_axes=[
            {"name": f"{feature_flag_field} 非空有效生效比例 (%)", "grid_index": 0, "min": 0.0, "max": 100.0},
        ],
        facet_cells=["按 AMBR 特性生效比例（非空有效口径）"],
        series=[
            ChartSeriesSpec(
                series_id="ambr_activation_primary",
                name=f"{arm_labels[0]} 非空生效比例 (%)" if arm_labels else "非空生效比例 (%)",
                grid_index=0,
                channel_role="bar_rank",
                symbol="none",
                large=False,
                data=first_arm_data,
            )
        ],
        children_breakdown={
            "mode": "joint_ambr_activation",
            "feature_flag_field": feature_flag_field,
            "arm_labels": arm_labels,
            "items": items,
        },
    )


_DID_PATTERN_LABELS: dict[str, str] = {
    "cell_exclusive_jump": "单小区独有跳变",
    "common_drift_threshold_gap": "同漂移/基线差",
    "common_drift_no_gap": "同向漂移",
}


def _to_finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def _parse_time_label_to_utc_ms(label: Any, date_hint: str | None = None) -> int | None:
    """将 HH:MM:SS(.mmm) 或带日期的墙钟字符串解析为 UTC 毫秒。"""
    if label is None:
        return None
    text = str(label).strip()
    if not text or text.startswith("+"):
        return None
    if "T" in text and ("-" in text or "/" in text):
        parts = text.split("T", 1)
        return _parse_wall_utc_ms(parts[0], parts[1].rstrip("Z"))
    if " " in text:
        parts = text.split(" ", 1)
        parsed = _parse_wall_utc_ms(parts[0], parts[1])
        if parsed is not None:
            return parsed
    return _parse_wall_utc_ms(date_hint or "1970-01-01", text)


def _extract_xy_points(
    raw: Any,
    shared_x: list[float] | None,
    x_scale: float,
) -> list[list[float]]:
    """兼容平行数组 / [[x, y], ...] / 字典列表 / {frame_seq, values} 等多种序列格式。"""
    if raw is None:
        return []
    if isinstance(raw, dict):
        for k in ("points", "data", "xy"):
            if k in raw and raw[k] is not None:
                return _extract_xy_points(raw[k], shared_x, x_scale)
        xs_raw = (
            raw.get("epoch_ms")
            or raw.get("radio_slots")
            or raw.get("radio_slot")
            or raw.get("slots")
            or raw.get("frame_seq")
            or raw.get("x")
        )
        ys_raw = raw.get("values") if "values" in raw else raw.get("y")
        if isinstance(ys_raw, (list, tuple)):
            xs_use = [_to_finite_float(v) for v in xs_raw] if isinstance(xs_raw, (list, tuple)) else shared_x
            if xs_use is None:
                return []
            pts: list[list[float]] = []
            for x_v, y_v in zip(xs_use, ys_raw):
                xf = _to_finite_float(x_v)
                yf = _to_finite_float(y_v)
                if xf is not None and yf is not None:
                    pts.append([round(xf * x_scale, 4), round(yf, 4)])
            return pts
        return []

    if not isinstance(raw, (list, tuple)) or len(raw) == 0:
        return []

    first_non_none = next((item for item in raw if item is not None), None)
    if first_non_none is None:
        return []

    pts_out: list[list[float]] = []
    if isinstance(first_non_none, (list, tuple)):
        for pair in raw:
            if not isinstance(pair, (list, tuple)) or len(pair) < 2:
                continue
            xf = _to_finite_float(pair[0])
            yf = _to_finite_float(pair[1])
            if xf is not None and yf is not None:
                pts_out.append([round(xf * x_scale, 4), round(yf, 4)])
        return pts_out

    if isinstance(first_non_none, dict):
        for rec in raw:
            if not isinstance(rec, dict):
                continue
            x_raw = (
                rec.get("x")
                if "x" in rec
                else rec.get("frame_seq")
                if "frame_seq" in rec
                else rec.get("radio_slot")
                if "radio_slot" in rec
                else rec.get("epoch_ms")
            )
            y_raw = (
                rec.get("y")
                if "y" in rec
                else rec.get("value")
                if "value" in rec
                else rec.get("val")
            )
            xf = _to_finite_float(x_raw)
            yf = _to_finite_float(y_raw)
            if xf is not None and yf is not None:
                pts_out.append([round(xf * x_scale, 4), round(yf, 4)])
        return pts_out

    # 1D 标量数组：与 shared_x 对齐
    if shared_x is None:
        return []
    for x_v, y_v in zip(shared_x, raw):
        xf = _to_finite_float(x_v)
        yf = _to_finite_float(y_v)
        if xf is not None and yf is not None:
            pts_out.append([round(xf * x_scale, 4), round(yf, 4)])
    return pts_out


def _extract_cell_pair(
    entry: dict[str, Any],
    *,
    target_cell: str,
    peer_cell: str | None,
    shared_x: list[float] | None,
    x_scale: float,
) -> tuple[list[list[float]], list[list[float]]]:
    """从单个指标条目提取 (target_points, peer_points)，兼容多种键名与 cells 字典。"""
    entry_x = shared_x
    for xk in ("frame_seq", "radio_slots", "radio_slot", "slots", "epoch_ms"):
        if isinstance(entry.get(xk), (list, tuple)) and entry.get(xk):
            parsed_x = [_to_finite_float(v) for v in entry[xk]]
            if any(v is not None for v in parsed_x):
                entry_x = [v if v is not None else float("nan") for v in parsed_x]
                break

    cells_map = entry.get("cells") if isinstance(entry.get("cells"), dict) else {}

    target_raw = None
    for tk in ("target_values", "target_cell_values", "target_points", "target_series", "target", target_cell):
        if tk in entry and entry[tk] is not None:
            target_raw = entry[tk]
            break
    if target_raw is None and target_cell in cells_map:
        target_raw = cells_map[target_cell]

    peer_raw = None
    for pk in ("peer_values", "peer_cell_values", "peer_points", "peer_series", "peer"):
        if pk in entry and entry[pk] is not None:
            peer_raw = entry[pk]
            break
    if peer_raw is None and peer_cell:
        if peer_cell in entry and entry[peer_cell] is not None:
            peer_raw = entry[peer_cell]
        elif peer_cell in cells_map:
            peer_raw = cells_map[peer_cell]

    return (
        _extract_xy_points(target_raw, entry_x, x_scale),
        _extract_xy_points(peer_raw, entry_x, x_scale),
    )


def _normalize_threshold_meta(
    item: dict[str, Any],
    bundle_thresholds: dict[str, Any],
) -> dict[str, Any] | None:
    """规范化面板阈值 T* 元信息，生成简洁可读的水平参考线标签。"""
    metric = str(item.get("metric") or item.get("name") or "")
    raw_th = item.get("threshold")
    if raw_th is None:
        raw_th = item.get("threshold_rule")
    if raw_th is None and metric and metric in bundle_thresholds:
        raw_th = bundle_thresholds[metric]

    val: float | None = None
    direction = str(item.get("threshold_direction") or "").strip()
    p_trig = _to_finite_float(item.get("p_anomaly_triggered"))
    lift = _to_finite_float(item.get("lift"))
    custom_label = str(item.get("threshold_label") or "").strip()

    if isinstance(raw_th, dict):
        for vk in ("threshold", "value", "t_star", "split_value"):
            cand = _to_finite_float(raw_th.get(vk))
            if cand is not None:
                val = cand
                break
        direction = str(raw_th.get("direction") or raw_th.get("op") or direction).strip()
        if p_trig is None:
            p_trig = _to_finite_float(raw_th.get("p_anomaly_triggered") or raw_th.get("trigger_anomaly_rate"))
        if lift is None:
            lift = _to_finite_float(raw_th.get("lift"))
        custom_label = str(raw_th.get("label") or custom_label).strip()
    else:
        val = _to_finite_float(raw_th)
        if val is None:
            val = _to_finite_float(item.get("threshold_value") or item.get("t_star"))

    if val is None:
        return None

    val_str = f"{val:g}"
    op_str = f"{direction} " if direction else "= "
    if custom_label:
        label = custom_label
    else:
        parts = [f"T* {op_str}{val_str}"]
        if p_trig is not None:
            pct = p_trig * 100.0 if 0.0 <= p_trig <= 1.0 else p_trig
            parts.append(f"异常率 {pct:.0f}%")
        elif lift is not None:
            parts.append(f"lift {lift:.1f}x")
        label = " | ".join(parts)

    return {
        "value": round(val, 4),
        "direction": direction or None,
        "p_anomaly_triggered": round(p_trig, 4) if p_trig is not None else None,
        "lift": round(lift, 3) if lift is not None else None,
        "label": label,
    }


def _format_causal_panel_title(
    metric: str,
    *,
    is_primary: bool,
    target_cell: str,
    peer_cell: str | None,
    temporal_role: str | None,
    lead_frames: int | float | None,
    did_pattern: str | None,
    has_threshold: bool,
) -> tuple[str, str]:
    """返回 (panel_title_with_badge, short_badge)。"""
    tags: list[str] = []
    if is_primary:
        tags.append("主异常指标")
        if peer_cell:
            tags.append(f"{target_cell} vs {peer_cell}")
        else:
            tags.append(str(target_cell))
    else:
        role_u = str(temporal_role or "").strip().upper()
        lf = _to_finite_float(lead_frames)
        if role_u:
            if lf is not None and abs(lf) > 0:
                lf_i = int(round(lf))
                if role_u == "LEADING":
                    tags.append(f"LEADING +{abs(lf_i)}frm")
                elif role_u == "LAGGING":
                    tags.append(f"LAGGING -{abs(lf_i)}frm")
                else:
                    sign = "+" if lf_i > 0 else ""
                    tags.append(f"{role_u} {sign}{lf_i}frm")
            else:
                tags.append(role_u)
        if did_pattern:
            tags.append(_DID_PATTERN_LABELS.get(str(did_pattern), str(did_pattern)))
        if has_threshold:
            tags.append("阈值触发")

    badge = " | ".join(tags)
    full = f"{metric} [{badge}]" if badge else metric
    return full, badge


def _extract_vertical_markers(
    series_bundle: dict[str, Any],
    *,
    x_unit: str,
    slots_per_frame: int,
    primary_metric: str,
    date_hint: str | None,
) -> list[dict[str, Any]]:
    """提取全子图共享的垂直虚线事件锚点（主异常突变点 + 领先/阈值触发点 + 离散状态翻转点）。"""
    raw_markers = series_bundle.get("markers")
    marker_items: list[dict[str, Any]] = []
    if isinstance(raw_markers, list):
        marker_items = [m for m in raw_markers if isinstance(m, dict)]
    elif isinstance(raw_markers, dict):
        for mk, mv in raw_markers.items():
            if isinstance(mv, dict):
                merged = dict(mv)
                merged.setdefault("kind", mk)
                marker_items.append(merged)
            elif _to_finite_float(mv) is not None:
                marker_items.append({"kind": mk, "frame_seq": mv})

    out: list[dict[str, Any]] = []
    seen: set[tuple[float, str]] = set()
    has_primary = False

    def _resolve_marker_x(m: dict[str, Any]) -> float | None:
        if x_unit == "epoch_ms":
            em = _to_finite_float(m.get("epoch_ms") or m.get("x_ms"))
            if em is not None:
                return em
            tl = m.get("time_label") or m.get("wall_time")
            parsed_ms = _parse_time_label_to_utc_ms(tl, date_hint)
            return float(parsed_ms) if parsed_ms is not None else None
        # slot 模式：若显式给 radio_slot/x_slot 则直接使用，否则按 frame_seq * slots_per_frame 换算
        rs = _to_finite_float(m.get("radio_slot") if "radio_slot" in m else m.get("x_slot"))
        if rs is not None:
            return rs
        fs = _to_finite_float(
            m.get("frame_seq")
            if "frame_seq" in m
            else m.get("event_frame_seq")
            if "event_frame_seq" in m
            else m.get("x_frame")
            if "x_frame" in m
            else m.get("x")
        )
        if fs is not None:
            return fs * float(slots_per_frame)
        return None

    for m in marker_items:
        x_val = _resolve_marker_x(m)
        if x_val is None:
            continue
        raw_kind = str(m.get("kind") or m.get("type") or "leading_onset").strip().lower()
        if any(k in raw_kind for k in ("primary", "event", "jump", "changepoint")):
            canon_kind = "primary_jump"
            spec_kind = "changepoint"
            color = "#f43f5e"
            has_primary = True
        elif any(k in raw_kind for k in ("flip", "bwp", "discrete", "config")):
            canon_kind = "discrete_flip"
            spec_kind = "bwp_switch"
            color = "#a78bfa"
        elif "threshold" in raw_kind or "cross" in raw_kind:
            canon_kind = "leading_threshold_cross"
            spec_kind = "feature_toggle"
            color = "#34d399"
        else:
            canon_kind = "leading_onset"
            spec_kind = "feature_toggle"
            color = "#22d3ee"

        dedup_key = (round(x_val, 3), canon_kind)
        if dedup_key in seen:
            continue
        seen.add(dedup_key)

        time_lbl = str(m.get("time_label") or m.get("wall_time") or "").strip()
        m_metric = str(m.get("metric") or "").strip()
        custom_lbl = str(m.get("label") or m.get("name") or "").strip()
        if custom_lbl:
            lbl = custom_lbl
        elif canon_kind == "primary_jump":
            lbl = f"{primary_metric} 突变" + (f" @{time_lbl}" if time_lbl else "")
        elif canon_kind == "discrete_flip":
            lbl = f"状态翻转{f' ({m_metric})' if m_metric else ''}" + (f" @{time_lbl}" if time_lbl else "")
        elif canon_kind == "leading_threshold_cross":
            lbl = f"阈值穿越{f' ({m_metric})' if m_metric else ''}" + (f" @{time_lbl}" if time_lbl else "")
        else:
            lbl = f"领先变化{f' ({m_metric})' if m_metric else ''}" + (f" @{time_lbl}" if time_lbl else "")

        out.append(
            {
                "x_value": round(x_val, 4),
                "kind": canon_kind,
                "spec_kind": spec_kind,
                "label": lbl,
                "metric": m_metric or None,
                "time_label": time_lbl or None,
                "color": color,
            }
        )

    # 若 markers 中未包含主异常突变点，自动从顶层 event_radio_slot / event_frame_seq 补齐
    if not has_primary:
        ev_stub: dict[str, Any] = {}
        for k in ("event_radio_slot", "event_slot", "event_frame_seq", "event_epoch_ms"):
            if series_bundle.get(k) is not None:
                if k in ("event_radio_slot", "event_slot"):
                    ev_stub["radio_slot"] = series_bundle[k]
                elif k == "event_epoch_ms":
                    ev_stub["epoch_ms"] = series_bundle[k]
                else:
                    ev_stub["frame_seq"] = series_bundle[k]
        ev_x = _resolve_marker_x(ev_stub)
        if ev_x is not None:
            ev_tl = str(series_bundle.get("event_time_label") or series_bundle.get("event_wall_time") or "").strip()
            lbl = f"{primary_metric} 突变" + (f" @{ev_tl}" if ev_tl else "")
            out.insert(
                0,
                {
                    "x_value": round(ev_x, 4),
                    "kind": "primary_jump",
                    "spec_kind": "changepoint",
                    "label": lbl,
                    "metric": primary_metric,
                    "time_label": ev_tl or None,
                    "color": "#f43f5e",
                },
            )

    return out


def build_causal_coupling_chart_spec(
    series_bundle: dict[str, Any],
    title: str | None = None,
    subtitle: str | None = None,
    *,
    artifact_id: str = "pending",
    dataset_labels: dict[str, str] | None = None,
    drill_level: DrillLevel = DrillLevel.CELL,
    coverage_status: str = "complete",
    scs_khz: int | None = None,
) -> ChartSpec:
    """构建同步联动双小区 + 多指标因果堆叠图 ChartSpec（ECharts 5 多 grid 垂直联动）。

    布局与交互特性：
    - Grid 0（顶部主图）：主异常指标（如 taValue），同时叠加异常小区（高亮实线）与对照小区（平稳虚线，若存在）。
    - Grid 1..K（下方最多 3 个联动子图）：Top Leading / DiD 差异 / 阈值触发指标，展示统一对齐时间轴下的双小区曲线，
      并附带时序角色 & DiD 标签徽章（如 `preSinr [LEADING +12frm | 阈值触发]`）。
    - 全面板统一对齐 X 轴（帧级对齐 + 墙钟 HH:MM:SS.mmm 锚点）、全局 axisPointer 联动、底部共享 dataZoom 与横向框选。
    - 贯穿全子图的垂直虚线 markLine（主异常突变时刻 + 领先/阈值触发时刻）以及携阈值面板的水平虚线 markLine（T*）。
    """
    bundle = series_bundle if isinstance(series_bundle, dict) else {}
    primary_cfg = bundle.get("primary_series") if isinstance(bundle.get("primary_series"), dict) else {}

    primary_metric = str(
        bundle.get("primary_metric")
        or primary_cfg.get("metric")
        or primary_cfg.get("name")
        or "primary_metric"
    )
    target_cell = str(
        bundle.get("target_cell")
        or primary_cfg.get("target_cell")
        or "target_cell"
    )
    raw_peer = bundle.get("peer_cell") if bundle.get("peer_cell") is not None else primary_cfg.get("peer_cell")
    peer_cell = str(raw_peer).strip() if raw_peer is not None and str(raw_peer).strip() else None

    eff_scs = int(scs_khz or bundle.get("scs_khz") or 30)
    slots_per_subframe = max(1, eff_scs // 15)
    slots_per_frame = int(bundle.get("slots_per_frame") or (10 * slots_per_subframe))

    # 解析共享 X 轴坐标体系（优先使用精确 radio_slot 与 time_anchor_slot 对齐，否则用 frame_seq * slots_per_frame，支持 epoch_ms）
    raw_epoch_xs = bundle.get("epoch_ms") or bundle.get("timestamps_ms")
    raw_slot_xs = bundle.get("radio_slots") or bundle.get("radio_slot") or bundle.get("slots")
    raw_frame_xs = bundle.get("frame_seq") or bundle.get("frames")

    if bundle.get("x_unit") == "epoch_ms" or (raw_epoch_xs and not raw_frame_xs and not raw_slot_xs):
        x_unit: str = "epoch_ms"
        x_scale = 1.0
        shared_x_raw = raw_epoch_xs
    elif raw_slot_xs:
        x_unit = "slot"
        x_scale = 1.0
        shared_x_raw = raw_slot_xs
    else:
        x_unit = "slot"
        x_scale = float(slots_per_frame)
        shared_x_raw = raw_frame_xs

    shared_x: list[float] | None = None
    if isinstance(shared_x_raw, (list, tuple)) and shared_x_raw:
        shared_x = [
            fv if (fv := _to_finite_float(v)) is not None else float("nan")
            for v in shared_x_raw
        ]

    # 收集顶层阈值映射（支持 dict 或 rule list 两种常见形式）
    bundle_thresholds: dict[str, Any] = {}
    for th_key in ("threshold_info", "threshold_rules", "thresholds"):
        th_src = bundle.get(th_key)
        if isinstance(th_src, dict):
            for k, v in th_src.items():
                bundle_thresholds.setdefault(str(k), v)
        elif isinstance(th_src, list):
            for rule in th_src:
                if isinstance(rule, dict) and rule.get("metric"):
                    bundle_thresholds.setdefault(str(rule["metric"]), rule)

    # 墙钟时间锚点（让前端和离线 HTML 统一渲染 HH:MM:SS.mmm）
    date_hint = str(bundle.get("uw_date") or bundle.get("date") or "").strip() or None
    time_anchor_slot: int | None = (
        int(bundle["time_anchor_slot"])
        if bundle.get("time_anchor_slot") is not None
        else None
    )
    time_anchor_epoch_ms: int | None = (
        int(bundle["time_anchor_epoch_ms"])
        if bundle.get("time_anchor_epoch_ms") is not None
        else None
    )
    time_labels = bundle.get("time_labels") or bundle.get("wall_times") or []
    if x_unit == "slot" and (time_anchor_slot is None or time_anchor_epoch_ms is None):
        if shared_x and isinstance(time_labels, (list, tuple)):
            for x_v, t_lbl in zip(shared_x, time_labels):
                xf = _to_finite_float(x_v)
                if xf is None:
                    continue
                t_ms = _parse_time_label_to_utc_ms(t_lbl, date_hint)
                if t_ms is not None:
                    time_anchor_slot = int(round(xf * x_scale))
                    time_anchor_epoch_ms = t_ms
                    break

    # 组装面板定义：Panel 0 = 主指标，Panel 1..3 = 最多 3 个联动指标
    coupled_raw = bundle.get("coupled_series") or []
    coupled_items = [c for c in coupled_raw if isinstance(c, dict)][:3]

    panels_input: list[tuple[bool, dict[str, Any]]] = [(True, primary_cfg or {"metric": primary_metric})]
    for c_item in coupled_items:
        panels_input.append((False, c_item))

    facet_cells: list[str] = []
    y_axes: list[dict[str, Any]] = []
    all_series: list[ChartSeriesSpec] = []
    panel_metas: list[dict[str, Any]] = []
    series_meta: dict[str, dict[str, Any]] = {}
    all_x_vals: list[float] = []

    for gi, (is_primary, p_cfg) in enumerate(panels_input):
        m_name = primary_metric if is_primary else str(p_cfg.get("metric") or p_cfg.get("name") or f"metric_{gi}")
        t_pts, p_pts = _extract_cell_pair(
            p_cfg,
            target_cell=target_cell,
            peer_cell=peer_cell,
            shared_x=shared_x,
            x_scale=x_scale,
        )
        # 若顶层直接挂了 target_values/peer_values 作为主指标兜底
        if is_primary and not t_pts and not p_pts:
            t_pts, p_pts = _extract_cell_pair(
                bundle,
                target_cell=target_cell,
                peer_cell=peer_cell,
                shared_x=shared_x,
                x_scale=x_scale,
            )

        for pt in t_pts:
            all_x_vals.append(pt[0])
        for pt in p_pts:
            all_x_vals.append(pt[0])

        temporal_role = None if is_primary else p_cfg.get("temporal_role")
        lead_frames = (
            None
            if is_primary
            else (
                p_cfg.get("lead_frames")
                if p_cfg.get("lead_frames") is not None
                else p_cfg.get("onset_lead_frames")
                if p_cfg.get("onset_lead_frames") is not None
                else p_cfg.get("best_lag_frames")
            )
        )
        did_pattern = None if is_primary else p_cfg.get("did_pattern")
        th_meta = None if is_primary else _normalize_threshold_meta(p_cfg, bundle_thresholds)
        unit = str(p_cfg.get("unit") or "").strip()

        panel_title, badge = _format_causal_panel_title(
            m_name,
            is_primary=is_primary,
            target_cell=target_cell,
            peer_cell=peer_cell if p_pts else None,
            temporal_role=temporal_role,
            lead_frames=lead_frames,
            did_pattern=did_pattern,
            has_threshold=th_meta is not None,
        )
        facet_cells.append(panel_title)
        is_int_axis = _is_integer_axis_metric(m_name)
        y_axis_entry: dict[str, Any] = {
            "name": f"{m_name} ({unit})" if unit else m_name,
            "panel_title": panel_title,
            "badge": badge,
            "metric": m_name,
            "grid_index": gi,
            "cell_key": panel_title,
            "is_primary": is_primary,
            "temporal_role": temporal_role,
            "lead_frames": lead_frames,
            "did_pattern": did_pattern,
            "threshold": th_meta,
        }
        if is_int_axis:
            y_axis_entry["integer_axis"] = True
        y_axes.append(y_axis_entry)
        panel_metas.append(
            {
                "grid_index": gi,
                "metric": m_name,
                "panel_title": panel_title,
                "badge": badge,
                "is_primary": is_primary,
                "temporal_role": temporal_role,
                "lead_frames": lead_frames,
                "did_pattern": did_pattern,
                "unit": unit,
                "threshold": th_meta,
                "integer_axis": is_int_axis,
            }
        )

        # Target cell 曲线（高亮异常线）
        t_sid = f"causal_g{gi}_target_{m_name}"
        t_name = f"{m_name} · {target_cell} (异常小区)" if is_primary else f"{m_name} · {target_cell}"
        all_series.append(
            ChartSeriesSpec(
                series_id=t_sid,
                name=t_name,
                grid_index=gi,
                channel_role="line_metric",
                symbol="circle" if len(t_pts) <= 45 else "none",
                large=False,
                data=t_pts,
            )
        )
        series_meta[t_sid] = {
            "cell_role": "target",
            "cell_key": target_cell,
            "metric": m_name,
            "is_primary": is_primary,
            "grid_index": gi,
        }

        # Peer cell 曲线（平稳对照虚线，可选）
        if peer_cell and p_pts:
            p_sid = f"causal_g{gi}_peer_{m_name}"
            p_name = f"{m_name} · {peer_cell} (对照小区)" if is_primary else f"{m_name} · {peer_cell} (对照)"
            all_series.append(
                ChartSeriesSpec(
                    series_id=p_sid,
                    name=p_name,
                    grid_index=gi,
                    channel_role="line_metric",
                    symbol="none",
                    large=False,
                    data=p_pts,
                )
            )
            series_meta[p_sid] = {
                "cell_role": "peer",
                "cell_key": peer_cell,
                "metric": m_name,
                "is_primary": is_primary,
                "grid_index": gi,
            }

    # 提取贯穿所有面板的垂直虚线事件锚点
    v_markers = _extract_vertical_markers(
        bundle,
        x_unit=x_unit,
        slots_per_frame=slots_per_frame,
        primary_metric=primary_metric,
        date_hint=date_hint,
    )
    for vm in v_markers:
        all_x_vals.append(float(vm["x_value"]))

    # 若仍缺少墙钟锚点，尝试使用主异常点的 (x_value, time_label) 作为墙钟锚点
    if x_unit == "slot" and (time_anchor_slot is None or time_anchor_epoch_ms is None):
        for vm in v_markers:
            if vm.get("time_label"):
                t_ms = _parse_time_label_to_utc_ms(vm["time_label"], date_hint)
                if t_ms is not None:
                    time_anchor_slot = int(round(float(vm["x_value"])))
                    time_anchor_epoch_ms = t_ms
                    break

    # 将垂直虚线同步铺设到所有子图面板（0..K），保证纵贯全局联动对照
    mark_lines: list[ChartMarkLine] = []
    for gi in range(len(panels_input)):
        for vm in v_markers:
            mark_lines.append(
                ChartMarkLine(
                    x_slot=float(vm["x_value"]),
                    kind=vm["spec_kind"],  # type: ignore[arg-type]
                    label=str(vm["label"]),
                    grid_index=gi,
                )
            )

    shared_frame_bounds: tuple[int, int] | None = None
    if x_unit == "slot" and all_x_vals:
        lo = int(math.floor(min(all_x_vals)))
        hi = int(math.ceil(max(all_x_vals)))
        if hi <= lo:
            lo -= slots_per_frame
            hi += slots_per_frame
        shared_frame_bounds = (lo, hi)
        if time_anchor_slot is None:
            time_anchor_slot = lo

    # 自动构造清晰标题与副标题
    if not title:
        if peer_cell:
            title = f"{primary_metric} 双小区多指标因果联动图（{target_cell} vs {peer_cell}）"
        else:
            title = f"{primary_metric} 多指标因果联动图（{target_cell}）"

    if subtitle is None:
        sub_parts: list[str] = []
        ev_tl = str(bundle.get("event_time_label") or bundle.get("event_wall_time") or "").strip()
        ev_fs = bundle.get("event_frame_seq")
        if ev_tl:
            sub_parts.append(f"异常时刻 {ev_tl}")
        elif ev_fs is not None:
            sub_parts.append(f"异常帧 SFN {ev_fs}")
        if coupled_items:
            sub_parts.append(f"同步联动 {len(coupled_items)} 项关键指标")
        th_cnt = sum(1 for pm in panel_metas if pm.get("threshold") is not None)
        if th_cnt:
            sub_parts.append(f"含 {th_cnt} 条阈值 T* 参考线")
        sub_parts.append(f"{eff_scs}kHz 帧级对齐")
        subtitle = " · ".join(sub_parts)

    x_axis_name = (
        "时间 (HH:MM:SS.mmm · 全子图帧级同步)"
        if (x_unit == "epoch_ms" or time_anchor_epoch_ms is not None)
        else "相对时间 (+s / SFN · 全子图帧级同步)"
    )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.SCATTER,
        title=title,
        subtitle=subtitle,
        drill_level=drill_level,
        coverage_status=coverage_status,  # type: ignore[arg-type]
        scs_khz=eff_scs,
        x_unit=x_unit,  # type: ignore[arg-type]
        dataset_labels=dataset_labels or {},
        x_axis_name=x_axis_name,
        y_axes=y_axes,
        facet_cells=facet_cells or [primary_metric],
        shared_x_frame_bounds=shared_frame_bounds,
        time_anchor_slot=time_anchor_slot,
        time_anchor_epoch_ms=time_anchor_epoch_ms,
        mark_lines=mark_lines,
        series=all_series,
        children_breakdown={
            "mode": "causal_coupling",
            "primary_metric": primary_metric,
            "target_cell": target_cell,
            "peer_cell": peer_cell,
            "panel_count": len(panel_metas),
            "panels": panel_metas,
            "vertical_markers": v_markers,
            "series_meta": series_meta,
        },
    )


# ============================================================================
# BesaMaster v7.0-Lean: Dynamic Custom ECharts 5 ChartSpec Builder
# ============================================================================

_CUSTOM_CHART_TYPES: frozenset[str] = frozenset({"scatter", "bar", "cdf", "heatmap", "pie"})

MAX_POINTS_PER_SERIES: int = 2500
GLOBAL_MAX_POINTS: int = 12000

_VECTOR_WILDCARD_RE = re.compile(r"^([^\[\]]+)\[\*\]$")
_VECTOR_RANGE_RE = re.compile(r"^([^\[\]]+)\[(\d+)(?:\.\.|-|,)(\d+)\]$")
_VECTOR_MEMBER_RE = re.compile(r"^([^\[\]]+)\[(\d+)\]$")


def expand_vector_y_cols(
    y_cols: list[str] | tuple[str, ...],
    available_cols: list[str] | tuple[str, ...] | set[str] | None = None,
    *,
    active_vector_dims: dict[str, int] | None = None,
) -> list[str]:
    """展开 `y_cols` 中的多流向量通配符（如 `instBfSinrGain[*]`、`postSinrPerUe[0..3]`）。

    优先级：
    1. 在 `available_cols` 中匹配 `base[k]` 并按数值索引升序排列；
    2. 若提供 `active_vector_dims` 且命中该族活跃维数 `K > 0`：
       - 若 `available_cols` 有匹配列，截断至 `k < K`（若截断后非空）；
       - 若 `available_cols` 尚未提供或无匹配列，直接生成 `[f"{base}[0]", ..., f"{base}[K-1]"]`；
    3. 非通配列原样保留并去重保序。
    """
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

    # 按 base.lower() 建索引 -> [(idx, exact_col_name), ...]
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
    """将可选 `dual_panel_metrics` 规范化为 2 个面板配置 `[{"y_cols": [...], "label": str, "facet_col": str|None}, ...]`。

    兼容两种调用口径：
    1) 完整双面板配置：2 个 dict / 2 个 list / `{"top": ..., "bottom": ...}` / 与 y_cols 重叠的 2 元素列表；
    2) 副面板口径（investigator 工具 schema）：`y_cols=[主指标...]` + `dual_panel_metrics=["副指标"]`（或仅含副指标的字符串列表），
       自动合并为 `[Panel 1: primary_y_cols, Panel 2: secondary_cols]`，绝不因仅有 1 项而静默退化为单面板！
    """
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

_CUSTOM_HEATMAP_COLORS: list[str] = [
    "#1e3a8a",
    "#0284c7",
    "#10b981",
    "#eab308",
    "#f97316",
    "#ef4444",
]

_NON_FINITE_STRINGS: frozenset[str] = frozenset(
    {"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}
)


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
    # 兼容 NumPy/Pandas 标量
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


def _downsample_xy_minmax(
    points: list[list[Any]],
    max_points: int,
    *,
    y_idx: int = 1,
) -> tuple[list[list[Any]], bool]:
    """确定性四元组保极值包络降采样（per-slice `(first, min, max, last)`），严格保证输出长度 <= max_points。

    - 若点数 `<= max_points`，100% 原始无损返回；
    - 若超限，将 `[0, n)` 划分为 `max(1, max_points // 4)` 个微切片，每片按原序去重保留 `(first, min, max, last)`，
      100% 保留全局首尾点、全局 MIN/MAX 以及每一处瞬态掉坑/尖峰跳变沿。
    """
    n = len(points)
    if n <= max_points:
        return points, False
    if max_points <= 2:
        picked = [points[0]] if max_points == 1 else [points[0], points[-1]]
        return picked, True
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
        idxs = sorted({0, mid_i, n - 1})
        return [points[i] for i in idxs], True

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
        # 按索引升序去重发射 (first, min, max, last) 四元组包络
        for cand in sorted({lo, min_i, max_i, last_i}):
            if cand not in seen:
                seen.add(cand)
                selected_indices.append(cand)

    if len(selected_indices) > max_points:
        selected_indices = selected_indices[: max_points - 1] + [n - 1]
    return [points[i] for i in selected_indices], True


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


def _downsample_category_indices(
    n_cats: int,
    max_points: int,
    series_values: list[list[float | None]],
) -> tuple[list[int], bool]:
    """当条形图分类数超过上限时，确定性保极值+等步长筛选分类索引。"""
    if n_cats <= max_points:
        return list(range(n_cats)), False
    # 构造复合代表值（每类跨序列最大绝对值），复用保极值降采样逻辑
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


def _format_physical_axis_name(col_name: str, *, short_ms: bool = False) -> str:
    clean = str(col_name or "").strip()
    low = clean.lower()
    if low == "ts_epoch_ms" and short_ms:
        return "时间 (HH:MM:SS.mmm)"
    return _PHYSICAL_AXIS_LABELS.get(low, clean)


_PRECOMPUTED_CDF_COL_RE = re.compile(
    r"^(?:e?cdf|cum_?prob|cume_?dist|cum_?pct|cum_?ratio|percentile|pct_?rank|cdf_?pct|cdf_?val|cumulative_?prob(?:ability)?)$",
    re.IGNORECASE,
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


def _compute_category_x_axis_layout(categories: list[str]) -> tuple[int, int | None, bool, int, int]:
    """计算分类 X 轴防遮挡/防隐藏布局，返回 `(rotate_x, interval, hide_overlap, name_gap, grid_bottom)`。

    规则：
    - 当分类数 > 5 或最长标签 >= 10 字符或总字符宽 > 48 时启用 30° 旋转；
    - 当分类数 <= 12 时强制 `interval = 0` 且 `hideOverlap = False`，确保 6 类等全部标签 100% 可见不被跳藏。
    """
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
    # 按原始输入顺序重排各簇及其成员，保持用户习惯的展示次序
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
    # 估算长副标题换行行数，避免 show_legend=False 时 Y 轴 name 与副标题碰撞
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
    多流向量通配符（如 `instBfSinrGain[*]`）与上下双面板联动（`dual_panel_metrics`）：
    - 严格清洗 `NaN` / `Inf` / `None`，绝不向 JSON-bound ECharts option 泄漏非有限数；
    - 每条独立子序列各自享有 `max_points_per_series`（默认 2,500，总图上限 12,000）配额，
      绝不因前序小区/流占满配额而截断后续序列；超限时采用四元组 `(first, min, max, last)` 包络降采样；
    - 热力图强制写入 `visualMap.dimension = 2`，彻底杜绝额外 tooltip 元数据污染色阶映射；
    - 应用 BesaMaster 编辑级暗色调色板与防重叠 title/legend/grid 布局；
    - 返回同时兼容 `chart_html.py`、`ChartSpec` 与 Web Workbench 的字典（含 `chart_id`, `title`,
      `subtitle`, `chart_type`, `echarts_option`, `meta` 以及标准 `ChartSpec` 字段）。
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

    id_seed = (
        f"{ct_norm}|{title_str}|{x_col_clean}|{','.join(y_cols_clean)}|{facet_clean or ''}|"
        f"{'dual' if dual_panels else 'single'}|{len(clean_rows)}"
    )
    chart_id = f"custom_{hashlib.sha256(id_seed.encode('utf-8')).hexdigest()[:10]}"

    non_finite_cnt = 0
    points_before = 0
    points_after = 0
    any_downsampled = False
    facet_values: list[str] = []
    visual_map_bounds: tuple[float, float] | None = None
    spec_series: list[dict[str, Any]] = []
    spec_y_axes: list[dict[str, Any]] = []
    spec_facet_cells: list[str] = []
    series_point_counts: dict[str, dict[str, int]] = {}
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
    rendered_y_cols: list[str] = []
    empty_panels: list[int] = []
    spec_warnings: list[str] = []
    scale_protection_mode: str | None = None
    scale_disparity_ratio: float | None = None
    precomputed_cdf = False
    panel_count_eff = 1
    x_axis_name = _format_physical_axis_name(x_col_clean)
    is_dual_panel = False
    deduped_identical_facets: list[dict[str, Any]] = []
    x_is_epoch_ms = False
    x_span_ms: float | None = None
    has_slot_dim = False
    has_sym_dim = False

    # ------------------------------------------------------------------
    # 1. SCATTER (Single-Panel Multi-Stream/Facet OR Stacked Dual-Panel)
    # ------------------------------------------------------------------
    if ct_norm == "scatter":
        x_is_numeric = _detect_col_is_numeric(clean_rows, x_col_clean) if clean_rows else True
        x_is_epoch_ms = bool(x_is_numeric and x_col_clean.lower() == "ts_epoch_ms")
        if x_is_epoch_ms and clean_rows:
            _ep_xs: list[float] = []
            for _r in clean_rows:
                _xv, _bad = _parse_finite_number(_resolve_row_col(_r, x_col_clean))
                if not _bad and _xv is not None:
                    _ep_xs.append(_xv)
            if _ep_xs:
                x_span_ms = max(_ep_xs) - min(_ep_xs)
                if x_span_ms < 5000.0:
                    x_axis_name = _format_physical_axis_name(x_col_clean, short_ms=True)

        can_encode_slot = bool(
            x_is_epoch_ms
            and clean_rows
            and (_column_has_any_value(clean_rows, "radio_slot") or _column_has_any_value(clean_rows, "frmNum"))
        )
        can_encode_sym = bool(
            can_encode_slot
            and (_column_has_any_value(clean_rows, "ueSymPos") or _column_has_any_value(clean_rows, "symIdx"))
        )

        def _extract_row_slot_sym(row: dict[str, Any]) -> tuple[float | None, int | None]:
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

        x_categories: list[str] = []
        x_cat_index: dict[str, int] = {}
        if not x_is_numeric:
            for r in clean_rows:
                xc, bad_x = _clean_category_value(_resolve_row_col(r, x_col_clean))
                if bad_x:
                    non_finite_cnt += 1
                    continue
                if xc is not None and xc not in x_cat_index:
                    x_cat_index[xc] = len(x_categories)
                    x_categories.append(xc)

        def _series_pts_identical(pts_a: list[list[Any]], pts_b: list[list[Any]]) -> bool:
            if len(pts_a) != len(pts_b) or not pts_a:
                return False
            # Compare Y sequences directly (sorted by X when numeric) so UE-level columns
            # broadcast across resourceId=0..3 with identical Y trajectories collapse cleanly.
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

        def _collect_panel_series(
            panel_y_cols: list[str],
            panel_facet: str | None,
            grid_idx: int,
        ) -> tuple[list[tuple[int, str, str, list[list[Any]], list[list[Any]]]], list[str]]:
            nonlocal non_finite_cnt, has_slot_dim, has_sym_dim
            use_f = bool(panel_facet and _column_has_any_value(clean_rows, panel_facet))
            grps: dict[str, list[dict[str, Any]]] = {}
            f_vals: list[str] = []
            if use_f and panel_facet:
                raw_fk: list[str] = []
                seen_fk: set[str] = set()
                for r in clean_rows:
                    fk, bad_f = _clean_category_value(_resolve_row_col(r, panel_facet))
                    if bad_f:
                        non_finite_cnt += 1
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
                grps["__all__"] = clean_rows

            by_facet_y: dict[tuple[str, str], tuple[list[list[Any]], list[list[Any]]]] = {}
            g_order = f_vals if use_f else ["__all__"]
            for g_key in g_order:
                g_rows = grps.get(g_key, [])
                for yc in panel_y_cols:
                    pts: list[list[Any]] = []
                    s_pts: list[list[Any]] = []
                    for r in g_rows:
                        yv, bad_y = _parse_finite_number(_resolve_row_col(r, yc))
                        if bad_y:
                            non_finite_cnt += 1
                        if yv is None:
                            continue
                        y_round = round(yv, 6)
                        if x_is_numeric:
                            xv, bad_x = _parse_finite_number(_resolve_row_col(r, x_col_clean))
                            if bad_x:
                                non_finite_cnt += 1
                            if xv is None:
                                continue
                            x_round = round(xv, 6)
                            slot_num, sym_num = _extract_row_slot_sym(r)
                            if slot_num is not None:
                                has_slot_dim = True
                                if sym_num is not None:
                                    has_sym_dim = True
                                    pts.append([x_round, y_round, slot_num, sym_num])
                                else:
                                    pts.append([x_round, y_round, slot_num])
                            else:
                                pts.append([x_round, y_round])
                            s_pts.append([x_round, y_round])
                        else:
                            xc, bad_x = _clean_category_value(_resolve_row_col(r, x_col_clean))
                            if bad_x:
                                non_finite_cnt += 1
                            if xc is None:
                                continue
                            pts.append([xc, y_round])
                            s_pts.append([x_cat_index.get(xc, 0), y_round])
                    if pts:
                        by_facet_y[(g_key, yc)] = (pts, s_pts)

            # W1-BUG-05: 当多流向量列（如 instBfSinrGain[0..3]）按 resourceId 分面后各分面轨迹完全恒等时，
            # 自动去重恒等分面，仅保留 K 条独立流曲线，避免 16 条重合图例冗余堆叠。
            if use_f and panel_facet and len(f_vals) >= 2 and len(panel_y_cols) > 1:
                all_yc_identical = True
                any_non_empty = False
                for yc in panel_y_cols:
                    facet_pts_list = [by_facet_y[(gk, yc)][0] for gk in f_vals if (gk, yc) in by_facet_y]
                    if len(facet_pts_list) < 2:
                        continue
                    any_non_empty = True
                    ref_pts = facet_pts_list[0]
                    if not all(_series_pts_identical(ref_pts, other) for other in facet_pts_list[1:]):
                        all_yc_identical = False
                        break
                if any_non_empty and all_yc_identical:
                    dedup_collected: list[tuple[int, str, str, list[list[Any]], list[list[Any]]]] = []
                    for yc in panel_y_cols:
                        first_pair = next((by_facet_y[(gk, yc)] for gk in f_vals if (gk, yc) in by_facet_y), None)
                        if first_pair is not None:
                            dedup_collected.append((grid_idx, yc, yc, first_pair[0], first_pair[1]))
                    deduped_identical_facets.append(
                        {
                            "grid_index": grid_idx,
                            "facet_col": panel_facet,
                            "collapsed_facet_count": len(f_vals),
                            "retained_series_count": len(dedup_collected),
                        }
                    )
                    return dedup_collected, []

            collected: list[tuple[int, str, str, list[list[Any]], list[list[Any]]]] = []
            for g_key in g_order:
                for yc in panel_y_cols:
                    pair = by_facet_y.get((g_key, yc))
                    if pair is None:
                        continue
                    pts, s_pts = pair
                    if use_f:
                        s_name = f"{g_key} · {yc}" if len(panel_y_cols) > 1 else str(g_key)
                    else:
                        s_name = yc
                    collected.append((grid_idx, yc, s_name, pts, s_pts))
            return collected, f_vals

        def _make_scatter_x_axis(grid_idx: int, show_name: bool) -> dict[str, Any]:
            if x_is_numeric:
                axis_lbl: dict[str, Any] = {"color": "#94a3b8", "fontSize": 10.5, "hideOverlap": True}
                if x_is_epoch_ms:
                    axis_lbl["formatter"] = (
                        "{HH}:{mm}:{ss}.{SSS}"
                        if (x_span_ms is not None and x_span_ms < 5000.0)
                        else "{HH}:{mm}:{ss}"
                    )
                ax: dict[str, Any] = {
                    "type": "time" if x_is_epoch_ms else "value",
                    "gridIndex": grid_idx,
                    "scale": True,
                    "name": (x_axis_name if show_name else ""),
                    "nameLocation": "middle",
                    "nameGap": 26,
                    "nameTextStyle": {"fontSize": 11.5, "color": "#94a3b8"},
                    "axisLine": {"lineStyle": {"color": "#334155"}},
                    "splitLine": {"lineStyle": {"color": "rgba(148,163,184,0.12)"}},
                    "axisLabel": axis_lbl,
                }
                if not x_is_epoch_ms and _is_integer_axis_metric(x_col_clean):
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
                "name": (x_axis_name if show_name else ""),
                "nameLocation": "middle",
                "nameGap": cat_gap,
                "nameTextStyle": {"fontSize": 11.5, "color": "#94a3b8"},
                "axisLine": {"lineStyle": {"color": "#334155"}},
                "splitLine": {"show": False},
                "axisLabel": cat_lbl,
            }

        if dual_panels:
            is_dual_panel = True
            panel_count_eff = 2
            raw_series_all: list[tuple[int, str, str, list[list[Any]], list[list[Any]]]] = []
            for p_idx, p_cfg in enumerate(dual_panels):
                p_col, p_fv = _collect_panel_series(p_cfg["y_cols"], p_cfg["facet_col"], p_idx)
                raw_series_all.extend(p_col)
                if not p_col:
                    empty_panels.append(p_idx)
                if p_idx == 0 and p_fv:
                    facet_values = p_fv

            seen_ren_s: set[str] = set()
            for _gi, yc, _sn, _pts, _spts in raw_series_all:
                if yc.lower() not in seen_ren_s:
                    seen_ren_s.add(yc.lower())
                    rendered_y_cols.append(yc)
            miss_sc = [c for c in requested_y_cols if c.lower() not in seen_ren_s]
            if miss_sc and clean_rows:
                w_msg = f"缺失或全空未绘制列: {', '.join(miss_sc)}"
                spec_warnings.append(w_msg)
                subtitle_str = f"{subtitle_str} · ⚠️ {w_msg}" if subtitle_str else f"⚠️ {w_msg}"

            if deduped_identical_facets:
                dedup_note = "；".join(
                    f"已自动去重恒等 {d['facet_col']} 分面({d['collapsed_facet_count']}→1)，保留 {d['retained_series_count']} 条独立流曲线"
                    for d in deduped_identical_facets
                )
                subtitle_str = f"{subtitle_str} · {dedup_note}" if subtitle_str else dedup_note

            n_series_tot = max(1, len(raw_series_all))
            eff_cap = cap if (n_series_tot * cap <= global_cap) else max(2, global_cap // n_series_tot)

            ec_series: list[dict[str, Any]] = []
            legend_names: list[str] = []
            seen_leg: set[str] = set()
            all_num_xs: list[float] = []

            for g_idx, yc, s_name, pts, s_pts in raw_series_all:
                points_before += len(pts)
                ds_pts, did_ds = _downsample_xy_minmax(pts, eff_cap, y_idx=1)
                if did_ds:
                    any_downsampled = True
                    ds_spec_pts, _ = _downsample_xy_minmax(s_pts, eff_cap, y_idx=1)
                else:
                    ds_spec_pts = s_pts
                points_after += len(ds_pts)
                if x_is_numeric:
                    for p in ds_pts:
                        if isinstance(p[0], (int, float)):
                            all_num_xs.append(float(p[0]))

                eff_sname = s_name if s_name not in seen_leg else f"P{g_idx + 1} · {s_name}"
                seen_leg.add(eff_sname)
                legend_names.append(eff_sname)
                series_point_counts[eff_sname] = {"before": len(pts), "after": len(ds_pts)}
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
                spec_series.append(
                    ChartSeriesSpec(
                        series_id=f"custom_dp_g{g_idx}_{len(spec_series)}_{yc}",
                        name=eff_sname,
                        grid_index=g_idx,
                        channel_role="normal",
                        symbol="circle",
                        large=is_large,
                        data=ds_spec_pts,
                    ).model_dump()
                )

            show_legend = len(legend_names) > 1
            option, grid_top = _base_custom_option(
                title=title_str,
                subtitle=subtitle_str,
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
                _make_scatter_x_axis(0, show_name=False),
                _make_scatter_x_axis(1, show_name=True),
            ]
            if x_is_numeric and all_num_xs:
                x_lo, x_hi = min(all_num_xs), max(all_num_xs)
                for ax in x_axes_dp:
                    ax["min"] = x_lo
                    ax["max"] = x_hi
            option["xAxis"] = x_axes_dp

            y_axes_dp: list[dict[str, Any]] = []
            for p_idx, p_cfg in enumerate(dual_panels):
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
                spec_y_axes.append(
                    {
                        "name": p_lbl,
                        "metric": p_cfg["y_cols"][0],
                        "grid_index": p_idx,
                        "integer_axis": bool(len(p_cfg["y_cols"]) == 1 and _is_integer_axis_metric(p_cfg["y_cols"][0])),
                    }
                )
                spec_facet_cells.append(p_lbl)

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
        else:
            eff_y_cols = list(y_cols_clean)
            raw_series_all, facet_values = _collect_panel_series(eff_y_cols, facet_clean, 0)
            seen_ren_s2: set[str] = set()
            for _gi, yc, _sn, _pts, _spts in raw_series_all:
                if yc.lower() not in seen_ren_s2:
                    seen_ren_s2.add(yc.lower())
                    rendered_y_cols.append(yc)
            miss_sc2 = [c for c in requested_y_cols if c.lower() not in seen_ren_s2]
            if miss_sc2 and clean_rows:
                w_msg = f"缺失或全空未绘制列: {', '.join(miss_sc2)}"
                spec_warnings.append(w_msg)
                subtitle_str = f"{subtitle_str} · ⚠️ {w_msg}" if subtitle_str else f"⚠️ {w_msg}"

            if deduped_identical_facets:
                dedup_note = "；".join(
                    f"已自动去重恒等 {d['facet_col']} 分面({d['collapsed_facet_count']}→1)，保留 {d['retained_series_count']} 条独立流曲线"
                    for d in deduped_identical_facets
                )
                subtitle_str = f"{subtitle_str} · {dedup_note}" if subtitle_str else dedup_note
            n_series_tot = max(1, len(raw_series_all))
            eff_cap = cap if (n_series_tot * cap <= global_cap) else max(2, global_cap // n_series_tot)

            ec_series = []
            legend_names = []
            for _g_idx, yc, s_name, pts, s_pts in raw_series_all:
                points_before += len(pts)
                ds_pts, did_ds = _downsample_xy_minmax(pts, eff_cap, y_idx=1)
                if did_ds:
                    any_downsampled = True
                    ds_spec_pts, _ = _downsample_xy_minmax(s_pts, eff_cap, y_idx=1)
                else:
                    ds_spec_pts = s_pts
                points_after += len(ds_pts)
                series_point_counts[s_name] = {"before": len(pts), "after": len(ds_pts)}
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
                spec_series.append(
                    ChartSeriesSpec(
                        series_id=f"custom_sc_{len(spec_series)}_{yc}",
                        name=s_name,
                        grid_index=0,
                        channel_role="normal",
                        symbol="circle",
                        large=is_large,
                        data=ds_spec_pts,
                    ).model_dump()
                )

            show_legend = len(legend_names) > 1
            option, grid_top = _base_custom_option(
                title=title_str,
                subtitle=subtitle_str,
                show_legend=show_legend,
                legend_names=legend_names if show_legend else None,
            )
            y_name = eff_y_cols[0] if len(eff_y_cols) == 1 else "数值"
            use_zoom = bool(x_is_numeric and points_after > 200)
            if use_zoom:
                grid_bottom = 84
            elif not x_is_numeric:
                _, _, _, _, cat_bot_sc = _compute_category_x_axis_layout(x_categories)
                grid_bottom = max(52, cat_bot_sc)
            else:
                grid_bottom = 52
            option["grid"] = {"left": 74, "right": 48, "top": grid_top, "bottom": grid_bottom}

            x_axis_opt = _make_scatter_x_axis(0, show_name=True)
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
            spec_y_axes = [{"name": y_name, "metric": y_name, "grid_index": 0, "integer_axis": _is_integer_axis_metric(y_name)}]
            spec_facet_cells = [y_name]

    # ------------------------------------------------------------------
    # 2. BAR (Decision 4 Option A: Cross-Scale Flattening Protection)
    # ------------------------------------------------------------------
    elif ct_norm == "bar":
        eff_y_cols = list(y_cols_clean)
        use_facet = bool(facet_clean and _column_has_any_value(clean_rows, facet_clean))
        x_order: list[str] = []
        seen_x: set[str] = set()
        raw_fkeys_b: list[str] = []
        seen_fb: set[str] = set()

        # (facet_key, y_col, x_cat) -> list of finite values (mean on duplicates)
        accum: dict[tuple[str, str, str], list[float]] = {}
        for r in clean_rows:
            xc, bad_x = _clean_category_value(_resolve_row_col(r, x_col_clean))
            if bad_x:
                non_finite_cnt += 1
            if xc is None:
                continue
            if xc not in seen_x:
                seen_x.add(xc)
                x_order.append(xc)

            if use_facet and facet_clean:
                fk, bad_f = _clean_category_value(_resolve_row_col(r, facet_clean))
                if bad_f:
                    non_finite_cnt += 1
                fk_use = fk if fk is not None else "未分组"
                if fk_use not in seen_fb:
                    seen_fb.add(fk_use)
                    raw_fkeys_b.append(fk_use)
            else:
                fk_use = "__all__"

            for yc in eff_y_cols:
                yv, bad_y = _parse_finite_number(_resolve_row_col(r, yc))
                if bad_y:
                    non_finite_cnt += 1
                if yv is None:
                    continue
                accum.setdefault((fk_use, yc, xc), []).append(yv)

        # 分面且横轴全数值时按数值序排列（例如 OM-19 symIdx 0..13），否则保留 SQL ORDER BY 序
        if use_facet and x_order and _detect_col_is_numeric(clean_rows, x_col_clean):
            x_categories = _sort_axis_categories(x_order, numeric_sort=True, is_ambr=False)
        else:
            x_categories = x_order

        if use_facet and facet_clean:
            facet_values = _sort_axis_categories(
                raw_fkeys_b,
                numeric_sort=(facet_clean.lower() != "ambr"),
                is_ambr=(facet_clean.lower() == "ambr"),
            )
            group_order_b = facet_values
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
                        mean_v = round(sum(bucket) / len(bucket), 6)
                        vals_row.append(mean_v)
                        has_any_val = True
                    else:
                        vals_row.append(None)
                if not has_any_val:
                    continue
                if yc.lower() not in seen_ren_b:
                    seen_ren_b.add(yc.lower())
                    rendered_y_cols.append(yc)
                if use_facet:
                    s_name = f"{g_key} · {yc}" if len(eff_y_cols) > 1 else f"{facet_clean}={g_key}"
                else:
                    s_name = yc
                series_specs_raw.append((yc, s_name, vals_row))

        miss_bar = [c for c in requested_y_cols if c.lower() not in seen_ren_b]
        if miss_bar and clean_rows:
            w_msg = f"缺失或全空未绘制列: {', '.join(miss_bar)}"
            spec_warnings.append(w_msg)
            subtitle_str = f"{subtitle_str} · ⚠️ {w_msg}" if subtitle_str else f"⚠️ {w_msg}"

        n_cats_raw = len(x_categories)
        if series_specs_raw:
            points_before = n_cats_raw * len(series_specs_raw)
            keep_idxs, did_ds = _downsample_category_indices(
                n_cats_raw,
                cap,
                [vals for _, _, vals in series_specs_raw],
            )
            if did_ds:
                any_downsampled = True
                x_categories = [x_categories[i] for i in keep_idxs]
                series_specs_raw = [
                    (yc, sname, [vals[i] for i in keep_idxs]) for yc, sname, vals in series_specs_raw
                ]
            points_after = len(x_categories) * len(series_specs_raw)

        # 检测跨量纲压扁风险 (>= 20x)
        multi_y_clusters: list[list[str]] = []
        melted_cat_clusters: list[list[str]] = []
        cat_units: dict[str, str] = {}

        if len(rendered_y_cols) >= 2:
            yc_mags: list[tuple[str, float]] = []
            for yc in rendered_y_cols:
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
                    scale_disparity_ratio = round(ratio, 2)
                    multi_y_clusters = _cluster_by_scale(nz_mags, disparity_ratio=20.0)
                    # 把全零列并入第一个簇
                    in_cl = {c for cl in multi_y_clusters for c in cl}
                    for yc, _ in yc_mags:
                        if yc not in in_cl and multi_y_clusters:
                            multi_y_clusters[0].append(yc)
                    if len(multi_y_clusters) == 2:
                        scale_protection_mode = "dual_y_axis"
                        subtitle_str = (
                            f"{subtitle_str} · 自动双 Y 轴防压扁（跨度 {scale_disparity_ratio:g}x）"
                            if subtitle_str
                            else f"自动双 Y 轴防压扁（跨度 {scale_disparity_ratio:g}x）"
                        )
                    elif len(multi_y_clusters) >= 3:
                        scale_protection_mode = "small_multiples"
                        subtitle_str = (
                            f"{subtitle_str} · 自动按 {len(multi_y_clusters)} 个量纲分面板防压扁（跨度 {scale_disparity_ratio:g}x）"
                            if subtitle_str
                            else f"自动按 {len(multi_y_clusters)} 个量纲分面板防压扁（跨度 {scale_disparity_ratio:g}x）"
                        )
        elif len(rendered_y_cols) == 1 and len(x_categories) >= 2:
            cat_units = _extract_category_units(clean_rows, x_col_clean, x_categories)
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
                    x_col_clean, rendered_y_cols[0], x_categories, clean_rows, cat_units
                ):
                    scale_disparity_ratio = round(ratio, 2)
                    melted_cat_clusters = _cluster_by_scale(nz_cat_mags, disparity_ratio=20.0)
                    in_cl_c = {c for cl in melted_cat_clusters for c in cl}
                    for c, _ in cat_mags:
                        if c not in in_cl_c and melted_cat_clusters:
                            melted_cat_clusters[0].append(c)
                    if 2 <= len(melted_cat_clusters) <= 3:
                        scale_protection_mode = "small_multiples"
                        subtitle_str = (
                            f"{subtitle_str} · 自动按 {len(melted_cat_clusters)} 个量纲分面板防压扁（跨度 {scale_disparity_ratio:g}x）"
                            if subtitle_str
                            else f"自动按 {len(melted_cat_clusters)} 个量纲分面板防压扁（跨度 {scale_disparity_ratio:g}x）"
                        )
                    elif len(melted_cat_clusters) >= 4:
                        scale_protection_mode = "normalized_with_raw_labels"
                        subtitle_str = (
                            f"{subtitle_str} · 归一化柱高(0~100%)+原始值标注防压扁（跨度 {scale_disparity_ratio:g}x）"
                            if subtitle_str
                            else f"归一化柱高(0~100%)+原始值标注防压扁（跨度 {scale_disparity_ratio:g}x）"
                        )

        def _make_bar_x_axis(cats: list[str], *, grid_idx: int | None = None, show_name: bool = True) -> tuple[dict[str, Any], int]:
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

        legend_names = [s[1] for s in series_specs_raw]
        show_legend = len(legend_names) > 1
        option, grid_top = _base_custom_option(
            title=title_str,
            subtitle=subtitle_str,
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

        if scale_protection_mode == "dual_y_axis" and len(multi_y_clusters) == 2:
            # 2 个显著量纲簇 -> 双 Y 轴 (左 yAxisIndex=0, 右 yAxisIndex=1)
            c0_set = set(multi_y_clusters[0])
            left_name = ", ".join(multi_y_clusters[0][:3]) + ("..." if len(multi_y_clusters[0]) > 3 else "")
            right_name = ", ".join(multi_y_clusters[1][:3]) + ("..." if len(multi_y_clusters[1]) > 3 else "")
            x_axis_bar, grid_bottom = _make_bar_x_axis(x_categories, grid_idx=None, show_name=True)
            option["grid"] = {
                "left": 74,
                "right": 78,
                "top": grid_top,
                "bottom": grid_bottom,
            }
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

            ec_series = []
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
                    spec_series.append(
                        ChartSeriesSpec(
                            series_id="custom_bar_primary",
                            name=s_name,
                            grid_index=0,
                            channel_role="bar_rank",
                            symbol="none",
                            large=False,
                            data=[
                                {"name": cat, "value": v}
                                for cat, v in zip(x_categories, vals_row)
                                if v is not None
                            ],
                        ).model_dump()
                    )
            option["series"] = ec_series
            spec_y_axes = [
                {"name": left_name, "metric": multi_y_clusters[0][0], "grid_index": 0, "y_axis_index": 0},
                {"name": right_name, "metric": multi_y_clusters[1][0], "grid_index": 0, "y_axis_index": 1},
            ]
            spec_facet_cells = [f"{left_name} | {right_name}"]

        elif scale_protection_mode == "small_multiples" and (len(multi_y_clusters) >= 3 or len(melted_cat_clusters) >= 2):
            # 多量纲簇 (>=3 multi-y_cols 或 2~3 melted multi-KPI 簇) -> 多网格小多图 (multi-grid)
            is_melted_sm = len(melted_cat_clusters) >= 2 and not multi_y_clusters
            clusters_use = melted_cat_clusters if is_melted_sm else multi_y_clusters
            n_grids = len(clusters_use)
            panel_count_eff = n_grids

            grids_sm: list[dict[str, Any]] = []
            x_axes_sm: list[dict[str, Any]] = []
            y_axes_sm: list[dict[str, Any]] = []
            ec_series = []

            if n_grids == 2:
                _, last_bot = _make_bar_x_axis(clusters_use[1] if is_melted_sm else x_categories, grid_idx=1, show_name=True)
                grids_sm = [
                    {"left": 74, "right": 32, "top": grid_top, "height": "28%"},
                    {"left": 74, "right": 32, "top": "57%", "bottom": max(54, last_bot)},
                ]
            else:
                each_h = 115
                gap_h = 62
                for gi in range(n_grids):
                    grids_sm.append(
                        {
                            "left": 74,
                            "right": 32,
                            "top": grid_top + gi * (each_h + gap_h),
                            "height": each_h,
                        }
                    )

            cat_to_idx = {cat: ci for ci, cat in enumerate(x_categories)}
            for gi, cl_items in enumerate(clusters_use):
                if is_melted_sm:
                    g_cats = list(cl_items)
                    g_xax, _ = _make_bar_x_axis(g_cats, grid_idx=gi, show_name=(gi == n_grids - 1))
                    x_axes_sm.append(g_xax)
                    units_in_cl = sorted({cat_units[c] for c in g_cats if c in cat_units})
                    unit_tag = f" ({'/'.join(units_in_cl[:2])})" if units_in_cl else ""
                    g_yname = f"{rendered_y_cols[0]}{unit_tag} · 面板 {gi + 1}"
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
                    spec_y_axes.append({"name": g_yname, "metric": rendered_y_cols[0], "grid_index": gi})
                    spec_facet_cells.append(g_yname)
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
                            spec_series.append(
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
                    g_xax, _ = _make_bar_x_axis(x_categories, grid_idx=gi, show_name=(gi == n_grids - 1))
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
                    spec_y_axes.append({"name": g_yname, "metric": cl_items[0], "grid_index": gi})
                    spec_facet_cells.append(g_yname)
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
                            spec_series.append(
                                ChartSeriesSpec(
                                    series_id=f"custom_bar_sm_{gi}",
                                    name=s_name,
                                    grid_index=gi,
                                    channel_role="bar_rank",
                                    symbol="none",
                                    large=False,
                                    data=[
                                        {"name": cat, "value": v}
                                        for cat, v in zip(x_categories, vals_row)
                                        if v is not None
                                    ],
                                ).model_dump()
                            )

            option["grid"] = grids_sm
            option["xAxis"] = x_axes_sm
            option["yAxis"] = y_axes_sm
            option["series"] = ec_series

        elif scale_protection_mode == "normalized_with_raw_labels":
            # >=4 量纲簇的长表多 KPI：归一化柱高 (0~100%) + 原始精确值+单位标注，小指标绝不压扁至 0px
            x_axis_bar, grid_bottom = _make_bar_x_axis(x_categories, grid_idx=None, show_name=True)
            option["grid"] = {
                "left": 74,
                "right": 28,
                "top": grid_top,
                "bottom": grid_bottom,
            }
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
            # 单序列用对数压缩映射至 [18%, 100%]；多序列按每类最大值做 0~100% 组内归一化
            all_pos_logs = [
                math.log10(abs(v))
                for _yc, _sn, vals_row in series_specs_raw
                for v in vals_row
                if v is not None and abs(v) > 0
            ]
            log_lo = min(all_pos_logs) if all_pos_logs else 0.0
            log_hi = max(all_pos_logs) if all_pos_logs else 1.0
            log_span = max(log_hi - log_lo, 1e-6)

            ec_series = []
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
                    spec_series.append(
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
            y_name = rendered_y_cols[0] if rendered_y_cols else "数值"
            spec_y_axes = [{"name": "归一化柱高 (%)", "metric": y_name, "grid_index": 0}]
            spec_facet_cells = [y_name]

        else:
            x_axis_bar, grid_bottom = _make_bar_x_axis(x_categories, grid_idx=None, show_name=True)
            option["grid"] = {
                "left": 68,
                "right": 26,
                "top": grid_top,
                "bottom": grid_bottom,
            }
            option["xAxis"] = x_axis_bar
            y_name = eff_y_cols[0] if len(eff_y_cols) == 1 else "数值"
            y_axis_opt = {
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

            ec_series = []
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
                    spec_series.append(
                        ChartSeriesSpec(
                            series_id="custom_bar_primary",
                            name=s_name,
                            grid_index=0,
                            channel_role="bar_rank",
                            symbol="none",
                            large=False,
                            data=[
                                {"name": cat, "value": v}
                                for cat, v in zip(x_categories, vals_row)
                                if v is not None
                            ],
                        ).model_dump()
                    )
            option["series"] = ec_series
            spec_y_axes = [{"name": y_name, "metric": y_name, "grid_index": 0}]
            spec_facet_cells = [y_name]

    # ------------------------------------------------------------------
    # 3. CDF (Pre-computed CDF pass-through OR Deduplicated Raw ECDF, y-axis 0~100%)
    # ------------------------------------------------------------------
    elif ct_norm == "cdf":
        # 解析 CDF 度量列与分组列：
        # 1) 若 x_col 为数值指标且 y_cols 为预计算 CDF 列 (cdf/ecdf/cum_prob 在 [0,1] 或 [0,100])，直接绘制，绝不做二次 CDF！
        # 2) 否则对原始采样值计算 ECDF，并对相同 X 值去重（取最大累计概率），杜绝悬停 500 行重复 tooltip。
        numeric_y_cols = [c for c in y_cols_clean if _column_has_any_value(clean_rows, c) and _detect_col_is_numeric(clean_rows, c)]
        x_has_val = _column_has_any_value(clean_rows, x_col_clean)
        x_is_num = _detect_col_is_numeric(clean_rows, x_col_clean) if x_has_val else False

        eff_facet = facet_clean if (facet_clean and _column_has_any_value(clean_rows, facet_clean)) else None

        precomp_y_cols: list[str] = []
        precomp_scale = 100.0
        if x_has_val and x_is_num and numeric_y_cols:
            cand_pre = [c for c in numeric_y_cols if _PRECOMPUTED_CDF_COL_RE.match(c.strip())]
            if cand_pre and len(cand_pre) == len(numeric_y_cols):
                all_in_range = True
                max_y_seen = 0.0
                for pc in cand_pre:
                    for r in clean_rows:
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
            eff_facet = x_col_clean

        if eff_facet:
            raw_fkeys_c: list[str] = []
            seen_fc: set[str] = set()
            for r in clean_rows:
                fk, bad_f = _clean_category_value(_resolve_row_col(r, eff_facet))
                if bad_f:
                    non_finite_cnt += 1
                fk_use = fk if fk is not None else "未分组"
                if fk_use not in seen_fc:
                    seen_fc.add(fk_use)
                    raw_fkeys_c.append(fk_use)
                groups_c.setdefault(fk_use, []).append(r)
            facet_values = _sort_axis_categories(
                raw_fkeys_c,
                numeric_sort=(eff_facet.lower() != "ambr"),
                is_ambr=(eff_facet.lower() == "ambr"),
            )
            group_order_c = facet_values
        else:
            groups_c["__all__"] = clean_rows
            group_order_c = ["__all__"]

        ec_series = []
        legend_names = []
        seen_ren_c: set[str] = set()

        if precomp_y_cols:
            precomputed_cdf = True
            for g_key in group_order_c:
                g_rows = groups_c.get(g_key, [])
                for pc in precomp_y_cols:
                    xy_pairs: list[tuple[float, float]] = []
                    for r in g_rows:
                        xv, bad_x = _parse_finite_number(_resolve_row_col(r, x_col_clean))
                        yv, bad_y = _parse_finite_number(_resolve_row_col(r, pc))
                        if bad_x:
                            non_finite_cnt += 1
                        if bad_y:
                            non_finite_cnt += 1
                        if xv is not None and yv is not None:
                            xy_pairs.append((xv, max(0.0, min(100.0, yv * precomp_scale))))
                    if not xy_pairs:
                        continue
                    if pc.lower() not in seen_ren_c:
                        seen_ren_c.add(pc.lower())
                        rendered_y_cols.append(pc)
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
                    points_before += len(xy_pairs)
                    ds_pts, did_ds = _downsample_cdf_points(dedup_pts, cap)
                    if did_ds or len(xy_pairs) > cap:
                        any_downsampled = True
                    points_after += len(ds_pts)

                    if eff_facet:
                        s_name = f"{g_key} · {pc}" if len(precomp_y_cols) > 1 else str(g_key)
                    else:
                        s_name = x_col_clean if len(precomp_y_cols) == 1 else pc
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
                    spec_series.append(
                        ChartSeriesSpec(
                            series_id=f"custom_cdf_{len(spec_series)}_{pc}",
                            name=s_name,
                            grid_index=0,
                            channel_role="cdf_curve",
                            symbol="none",
                            large=False,
                            data=[[p[0], round(p[1] / 100.0, 4)] for p in ds_pts],
                        ).model_dump()
                    )
            x_axis_name = x_col_clean or "Metric Value"
        else:
            if numeric_y_cols:
                metric_cols = list(numeric_y_cols)
            elif x_has_val and x_is_num:
                metric_cols = [x_col_clean]
            else:
                metric_cols = list(y_cols_clean) or ([x_col_clean] if x_col_clean else [])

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
                            non_finite_cnt += 1
                        if fv is not None:
                            vals_sorted.append(fv)
                    if not vals_sorted:
                        continue
                    if mc.lower() not in seen_ren_c:
                        seen_ren_c.add(mc.lower())
                        rendered_y_cols.append(mc)
                    vals_sorted.sort()
                    n_v = len(vals_sorted)
                    # 对相同 X 值去重，取每个唯一 X 的最大累计概率 F(x)=P(X<=x)，杜绝悬停 500 行重复 tooltip
                    dedup_pts = []
                    for i, v in enumerate(vals_sorted):
                        rx = round(v, 4)
                        pct = round(((i + 1) / n_v) * 100.0, 2)
                        if dedup_pts and dedup_pts[-1][0] == rx:
                            dedup_pts[-1][1] = pct
                        else:
                            dedup_pts.append([rx, pct])
                    points_before += n_v
                    ds_pts, did_ds = _downsample_cdf_points(dedup_pts, cap)
                    if did_ds or n_v > cap:
                        any_downsampled = True
                    points_after += len(ds_pts)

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
                    # 兼容 chart_html.py 的 [0, 1] CDF 纵轴规约
                    spec_series.append(
                        ChartSeriesSpec(
                            series_id=f"custom_cdf_{len(spec_series)}_{mc}",
                            name=s_name,
                            grid_index=0,
                            channel_role="cdf_curve",
                            symbol="none",
                            large=False,
                            data=[[p[0], round(p[1] / 100.0, 4)] for p in ds_pts],
                        ).model_dump()
                    )
            x_axis_name = metric_cols[0] if len(metric_cols) == 1 else (x_col_clean or "Metric Value")

        miss_cdf = [c for c in requested_y_cols if c.lower() not in seen_ren_c]
        if miss_cdf and clean_rows:
            w_msg = f"缺失或全空未绘制列: {', '.join(miss_cdf)}"
            spec_warnings.append(w_msg)
            subtitle_str = f"{subtitle_str} · ⚠️ {w_msg}" if subtitle_str else f"⚠️ {w_msg}"

        show_legend = len(legend_names) > 1
        option, grid_top = _base_custom_option(
            title=title_str,
            subtitle=subtitle_str,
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
            "name": x_axis_name,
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
        spec_y_axes = [{"name": "CDF (0~100%)", "min": 0.0, "max": 1.0, "grid_index": 0}]
        spec_facet_cells = [x_axis_name]

    # ------------------------------------------------------------------
    # 4. HEATMAP (MUST set visualMap.dimension = 2)
    # ------------------------------------------------------------------
    elif ct_norm == "heatmap":
        y_cat_col = y_cols_clean[0] if len(y_cols_clean) >= 1 else ""
        val_col: str | None = None
        group_facet_col: str | None = None
        if len(y_cols_clean) >= 2:
            val_col = y_cols_clean[1]
            if facet_clean and facet_clean.lower() not in {x_col_clean.lower(), y_cat_col.lower(), val_col.lower()}:
                if _column_has_any_value(clean_rows, facet_clean):
                    group_facet_col = facet_clean
        elif len(y_cols_clean) == 1 and facet_clean:
            if _column_has_any_value(clean_rows, facet_clean) and _detect_col_is_numeric(clean_rows, facet_clean):
                val_col = facet_clean
            elif _column_has_any_value(clean_rows, y_cat_col) and _detect_col_is_numeric(clean_rows, y_cat_col):
                # 兜底：若 facet_col 为分类、y_cols[0] 为数值，则互换为 Y=facet_col, Z=y_cols[0]
                val_col = y_cat_col
                y_cat_col = facet_clean
            else:
                val_col = facet_clean

        raw_xs: list[str] = []
        raw_ys: list[str] = []
        raw_facets_h: list[str] = []
        seen_xh: set[str] = set()
        seen_yh: set[str] = set()
        seen_fh: set[str] = set()
        # (facet_key, x_cat, y_cat) -> list of z values
        cell_buckets: dict[tuple[str, str, str], list[float]] = {}

        for r in clean_rows:
            xc, bad_x = _clean_category_value(_resolve_row_col(r, x_col_clean))
            yc, bad_y = _clean_category_value(_resolve_row_col(r, y_cat_col)) if y_cat_col else ("0", False)
            if bad_x:
                non_finite_cnt += 1
            if bad_y:
                non_finite_cnt += 1
            if xc is None or yc is None:
                continue

            if val_col is not None:
                zv, bad_z = _parse_finite_number(_resolve_row_col(r, val_col))
                if bad_z:
                    non_finite_cnt += 1
                if zv is None:
                    continue
            else:
                zv = 1.0

            if group_facet_col:
                fk, bad_f = _clean_category_value(_resolve_row_col(r, group_facet_col))
                if bad_f:
                    non_finite_cnt += 1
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

        x_categories = _sort_axis_categories(raw_xs, numeric_sort=True, is_ambr=(x_col_clean.lower() == "ambr"))
        y_categories = _sort_axis_categories(raw_ys, numeric_sort=True, is_ambr=(y_cat_col.lower() == "ambr"))
        x_to_i = {x: i for i, x in enumerate(x_categories)}
        y_to_i = {y: i for i, y in enumerate(y_categories)}

        if group_facet_col:
            facet_values = _sort_axis_categories(
                raw_facets_h,
                numeric_sort=(group_facet_col.lower() != "ambr"),
                is_ambr=(group_facet_col.lower() == "ambr"),
            )
            panel_keys = facet_values or ["default"]
        else:
            panel_keys = ["__all__"]

        n_panels = max(1, len(panel_keys))
        option, grid_top = _base_custom_option(
            title=title_str,
            subtitle=subtitle_str,
            show_legend=False,
        )
        option["tooltip"] = {
            "trigger": "item",
            "backgroundColor": "rgba(15,23,42,0.95)",
            "borderColor": "#334155",
            "textStyle": {"color": "#e2e8f0", "fontSize": 12},
        }

        all_z_vals: list[float] = []
        ec_series = []
        grids_opt: list[dict[str, Any]] = []
        x_axes_opt: list[dict[str, Any]] = []
        y_axes_opt: list[dict[str, Any]] = []

        usable_pct = 74.0 if n_panels > 1 else 72.0
        gap_pct = 7.0 if n_panels > 1 else 0.0
        each_pct = max(16.0, (usable_pct - gap_pct * (n_panels - 1)) / n_panels)
        top_pct_base = 17.0 if subtitle_str else 14.0

        for pi, pkey in enumerate(panel_keys):
            raw_cells: list[list[Any]] = []
            for xi, xc in enumerate(x_categories):
                for yi, yc in enumerate(y_categories):
                    vals = cell_buckets.get((pkey, xc, yc))
                    if not vals:
                        continue
                    z_agg = float(len(vals)) if val_col is None else round(sum(vals) / len(vals), 4)
                    # [x_idx, y_idx, z_val, sample_cnt] -> visualMap.dimension=2 精确锁定 index 2!
                    raw_cells.append([xi, yi, z_agg, len(vals)])

            points_before += len(raw_cells)
            ds_cells, did_ds = _downsample_xy_minmax(raw_cells, cap, y_idx=2)
            if did_ds:
                any_downsampled = True
            points_after += len(ds_cells)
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
                    "name": x_axis_name if pi == n_panels - 1 else "",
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
            spec_series.append(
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
            spec_y_axes.append({"name": y_cat_col if pkey == "__all__" else f"{y_cat_col} ({pkey})", "grid_index": pi})
            spec_facet_cells.append(y_cat_col if pkey == "__all__" else pkey)

        v_min = min(all_z_vals) if all_z_vals else 0.0
        v_max = max(all_z_vals) if all_z_vals else 1.0
        if v_max <= v_min:
            v_max = v_min + 1.0
        visual_map_bounds = (round(v_min, 4), round(v_max, 4))

        option["grid"] = grids_opt[0] if n_panels == 1 else grids_opt
        option["xAxis"] = x_axes_opt[0] if n_panels == 1 else x_axes_opt
        option["yAxis"] = y_axes_opt[0] if n_panels == 1 else y_axes_opt
        option["visualMap"] = {
            "dimension": 2,
            "min": visual_map_bounds[0],
            "max": visual_map_bounds[1],
            "calculable": True,
            "orient": "vertical",
            "right": 12,
            "top": "center",
            "itemHeight": 180,
            "inRange": {"color": list(_CUSTOM_HEATMAP_COLORS)},
            "textStyle": {"color": "#94a3b8", "fontSize": 10.5},
        }
        option["series"] = ec_series

    # ------------------------------------------------------------------
    # 5. PIE (Clean Donut Styling)
    # ------------------------------------------------------------------
    else:
        val_col_p = y_cols_clean[0] if y_cols_clean else None
        use_facet_p = bool(facet_clean and _column_has_any_value(clean_rows, facet_clean))
        totals: dict[str, float] = {}
        raw_order_p: list[str] = []

        for r in clean_rows:
            name_s, bad_n = _clean_category_value(_resolve_row_col(r, x_col_clean))
            if bad_n:
                non_finite_cnt += 1
            if name_s is None:
                continue
            if use_facet_p and facet_clean:
                fk, bad_f = _clean_category_value(_resolve_row_col(r, facet_clean))
                if bad_f:
                    non_finite_cnt += 1
                if fk is not None:
                    name_s = f"{fk} · {name_s}"

            if val_col_p is not None:
                yv, bad_y = _parse_finite_number(_resolve_row_col(r, val_col_p))
                if bad_y:
                    non_finite_cnt += 1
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
        points_before = len(slices_raw)
        if len(slices_raw) > cap:
            any_downsampled = True
            slices = slices_raw[:cap]
        else:
            slices = slices_raw
        points_after = len(slices)

        total_sum = sum(float(d["value"]) for d in slices)
        for d in slices:
            d["pct"] = round((float(d["value"]) / total_sum) * 100.0, 2) if total_sum > 0 else 0.0

        legend_names = [str(d["name"]) for d in slices]
        option, _ = _base_custom_option(
            title=title_str,
            subtitle=subtitle_str,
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
        center_y = "59%" if subtitle_str else "56%"
        option["series"] = [
            {
                "name": val_col_p or x_col_clean or title_str,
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
        spec_series = [
            ChartSeriesSpec(
                series_id="custom_pie_ring",
                name=title_str,
                grid_index=0,
                channel_role="pie_ring",
                symbol="none",
                large=False,
                data=slices,
            ).model_dump()
        ]
        spec_facet_cells = [title_str]

    # 空数据优雅占位提示（永不崩溃、零 NaN）
    is_empty = points_after == 0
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

    rendered_y_lower = {c.lower() for c in rendered_y_cols}
    missing_y_cols = (
        [c for c in requested_y_cols if c.lower() not in rendered_y_lower]
        if ct_norm in ("scatter", "bar", "cdf") and clean_rows
        else []
    )

    meta: dict[str, Any] = {
        "x_col": x_col_clean,
        "y_cols": y_cols_clean,
        "expanded_y_cols": y_cols_clean,
        "requested_y_cols": requested_y_cols,
        "rendered_y_cols": rendered_y_cols,
        "missing_y_cols": missing_y_cols,
        "empty_panels": empty_panels,
        "warnings": spec_warnings,
        "scale_protection_mode": scale_protection_mode,
        "scale_disparity_ratio": scale_disparity_ratio,
        "precomputed_cdf": precomputed_cdf,
        "facet_col": facet_clean,
        "facet_values": facet_values,
        "row_count": len(clean_rows),
        "series_count": len(option.get("series") or []),
        "max_points_per_series": cap,
        "global_max_points": global_cap,
        "dual_panel": is_dual_panel,
        "panel_count": panel_count_eff,
        "deduped_identical_facets": deduped_identical_facets,
        "series_point_counts": series_point_counts,
        "downsampled": any_downsampled,
        "points_before": points_before,
        "points_after": points_after,
        "sanitized_non_finite_count": non_finite_cnt,
        "empty": is_empty,
        "x_span_ms": round(x_span_ms, 3) if x_span_ms is not None else None,
        "has_slot_dim": has_slot_dim,
        "has_sym_dim": has_sym_dim,
        "scs_khz": eff_scs,
    }

    clean_option = sanitize_json_value(option)
    clean_meta = sanitize_json_value(meta)
    clean_spec_series = sanitize_json_value(spec_series)

    result: dict[str, Any] = {
        "chart_id": chart_id,
        "artifact_id": chart_id,
        "schema_version": "chart_spec.v1",
        "title": title_str,
        "subtitle": subtitle_str,
        "chart_type": ct_norm,
        "drill_level": DrillLevel.RECORD.value,
        "scs_khz": eff_scs,
        "coverage_status": "partial" if is_empty else "complete",
        "x_unit": "epoch_ms" if x_is_epoch_ms else "slot",
        "x_axis_name": x_axis_name,
        "y_axes": sanitize_json_value(spec_y_axes),
        "facet_cells": spec_facet_cells or [title_str],
        "visual_map_bounds": list(visual_map_bounds) if visual_map_bounds is not None else None,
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


