"""ECharts 5 同源声明式 ChartSpec 构建器（适配 large:true 三序列散点、symIdx×RB 热力与自动条形降级）。"""

from __future__ import annotations

import datetime as dt
import math
import re
from typing import Any

import duckdb

from ..data.header_norm import sql_ident
from ..schemas import (
    ChartMarkLine,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    DrillLevel,
)
from .chart_provenance import (
    NULL_POINTER,
    normalize_series_provenance,
    resolve_chart_file_map,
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
        sym_col_name: str | None = "ueSymPos"
    elif "ueSymPos" in available_cols:
        sym_expr = "COALESCE(ueSymPos, 0)"
        sym_col_name = "ueSymPos"
    elif "symIdx" in available_cols:
        sym_expr = "COALESCE(symIdx, 0)"
        sym_col_name = "symIdx"
    else:
        sym_expr = "0"
        sym_col_name = None
    bwp_expr = "bwpId" if "bwpId" in available_cols else "NULL"
    rb_expr = "freqUserRbNum" if "freqUserRbNum" in available_cols else "NULL"
    res_expr = "COALESCE(resourceId, 0)" if "resourceId" in available_cols else "0"
    cell_expr, is_ambr_facet, facet_lbl = _resolve_facet_dim(facet_col, available_cols)
    date_expr = "uwDate" if "uwDate" in available_cols else "NULL"
    time_expr = "uwTime" if "uwTime" in available_cols else "NULL"
    frm_expr = "frmNum" if "frmNum" in available_cols else "NULL"
    subf_expr = "subFrmNum" if "subFrmNum" in available_cols else "NULL"
    if "slotId" in available_cols:
        slot_expr, slot_col_name = "slotId", "slotId"
    elif "slotNo" in available_cols:
        slot_expr, slot_col_name = "slotNo", "slotNo"
    else:
        slot_expr, slot_col_name = "NULL", None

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
                       {frm_expr} AS _frm, {subf_expr} AS _subf, {slot_expr} AS _sl,
                       ROW_NUMBER() OVER (PARTITION BY {cell_expr} ORDER BY radio_slot, file_row_id) - 1 AS _rn
                FROM v_l1_srs_raw
                WHERE {base_where}
            )
            SELECT record_id, file_id, file_row_id, radio_slot, _sym, _val, _res, _bwp, _rb, _ck, _wd, _wt, _frm, _subf, _sl
            FROM numbered
            WHERE (_rn % {stride}) = 0
            ORDER BY radio_slot, file_row_id
            LIMIT {int(max_points)}
            """
        ).fetchall()
    else:
        rows = con.execute(
            f"""
            SELECT record_id, file_id, file_row_id, radio_slot, {sym_expr}, {mq}, {res_expr}, {bwp_expr}, {rb_expr}, {cell_expr}, {date_expr}, {time_expr}, {frm_expr}, {subf_expr}, {slot_expr}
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
    normal_csv_times: dict[tuple[str, int], list[Any]] = {}
    extreme_by_cell: dict[str, list[list[float]]] = {}
    extreme_ptrs: dict[str, list[list[int]]] = {}
    extreme_csv_times: dict[str, list[Any]] = {}
    sentinel_by_cell: dict[str, list[list[float]]] = {}
    sentinel_ptrs: dict[str, list[list[int]]] = {}
    sentinel_csv_times: dict[str, list[Any]] = {}
    mark_lines: list[ChartMarkLine] = []

    file_idx_map: dict[str, int] = {}
    prev_bwp_by_cell: dict[str, Any] = {}
    prev_rb_by_cell: dict[str, Any] = {}
    min_slot: int | None = None
    max_slot: int | None = None
    min_x_val: float | None = None
    max_x_val: float | None = None
    wall_samples: list[tuple[float, int, str]] = []  # (x_slot_with_sym, epoch_ms, date_str)

    for rec_id, fid, row_id, r_slot, sym_idx, val, res_id, bwp, rb_num, cell_k, uw_date, uw_time, frm_v, subf_v, sl_v in rows:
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
        csv_t = [
            str(uw_date).strip() if uw_date is not None and str(uw_date).strip() else None,
            str(uw_time).strip() if uw_time is not None and str(uw_time).strip() else None,
            int(frm_v) if frm_v is not None else None,
            int(subf_v) if subf_v is not None else None,
            int(sl_v) if sl_v is not None else None,
            slot_col_name if sl_v is not None else None,
            sym_pos if sym_col_name is not None else None,
            sym_col_name,
        ]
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
            sentinel_csv_times.setdefault(ck, []).append(csv_t)
        elif extreme_bounds and (fv < extreme_bounds[0] or fv > extreme_bounds[1]):
            extreme_by_cell.setdefault(ck, []).append([x_val, round(fv, 4)])
            extreme_ptrs.setdefault(ck, []).append(ptr)
            extreme_csv_times.setdefault(ck, []).append(csv_t)
        else:
            key = (ck, int(res_id))
            normal_buckets.setdefault(key, []).append([x_val, round(fv, 4)])
            normal_ptrs.setdefault(key, []).append(ptr)
            normal_csv_times.setdefault(key, []).append(csv_t)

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
                    csv_times=normal_csv_times[(ck, rk)],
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
                    csv_times=extreme_csv_times[ck],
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
                    csv_times=sentinel_csv_times[ck],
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
    file_map: dict[Any, Any] | None = None,
) -> ChartSpec:
    """构建 L2 537 / L1 SRS 联合分析多面板纯散点时序图（横轴 HH:MM:SS epoch_ms，默认纯散点杜绝跨断块/跨小区飞线，
    支持特性标志位右轴阶梯叠加、bwpId 切换 / bwpReConfigFlag=1 竖虚线，以及分小区与 A/B 两组并列子图拉齐对比）。

    每个 facet 格式：
      {
        "facet_label": "AMBR 1000 · 小区 101_0 · Arm A",
        "y_axis_name": "Rank (Arm A)",
        "series": [
          {"name": "suRank", "data": [[x_ms, y], ...], "role": "normal", "csv_times": [...], "pointers": [...]},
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
            n_raw = len(raw_pts)
            raw_cts = s_cfg.get("csv_times") if isinstance(s_cfg.get("csv_times"), list) and len(s_cfg.get("csv_times")) == n_raw else None
            raw_ptrs = s_cfg.get("pointers") if isinstance(s_cfg.get("pointers"), list) and len(s_cfg.get("pointers")) == n_raw else None
            order = sorted(range(n_raw), key=lambda i: raw_pts[i][0])
            pts = [raw_pts[i] for i in order]
            cts_aligned: list[Any] | None = [raw_cts[i] for i in order] if raw_cts is not None else None
            ptrs_aligned: list[Any] | None = [raw_ptrs[i] for i in order] if raw_ptrs is not None else None
            role = str(s_cfg.get("role") or "normal")
            if role == "flag_overlay" and len(pts) > 1:
                # 特性标志位右轴阶梯覆层在 >30s 断档处主动插入 null 断开，绝不跨空白时段拉长横线；同步对齐 csv_times/pointers
                gapped: list[list[Any]] = [pts[0]]
                gapped_cts: list[Any] | None = [cts_aligned[0]] if cts_aligned is not None else None
                gapped_ptrs: list[Any] | None = [ptrs_aligned[0]] if ptrs_aligned is not None else None
                for k_idx in range(1, len(pts)):
                    prev_p, cur_p = pts[k_idx - 1], pts[k_idx]
                    if isinstance(prev_p[0], (int, float)) and isinstance(cur_p[0], (int, float)):
                        if (cur_p[0] - prev_p[0]) > 30_000:
                            gapped.append([prev_p[0] + 1, None])
                            if gapped_cts is not None:
                                gapped_cts.append(None)
                            if gapped_ptrs is not None:
                                gapped_ptrs.append(list(NULL_POINTER))
                    gapped.append(cur_p)
                    if gapped_cts is not None and cts_aligned is not None:
                        gapped_cts.append(cts_aligned[k_idx])
                    if gapped_ptrs is not None and ptrs_aligned is not None:
                        gapped_ptrs.append(ptrs_aligned[k_idx])
                pts = gapped
                cts_aligned = gapped_cts
                ptrs_aligned = gapped_ptrs

            norm_cts, norm_ptrs = normalize_series_provenance(len(pts), cts_aligned, ptrs_aligned)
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
                    pointers=norm_ptrs,
                    csv_times=norm_cts,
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

    resolved_fmap = resolve_chart_file_map(None, file_map) if file_map else {}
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
        file_map=resolved_fmap,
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
        ("l1", ("mean_cheReliaRho_0_norm",), "ρ[0]", "", False),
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


def _extract_xy_points_with_indices(
    raw: Any,
    shared_x: list[float] | None,
    x_scale: float,
) -> tuple[list[list[float]], list[int]]:
    """提取 `[[x, y], ...]` 并返回保留的原始下标，确保过滤掉 None 帧后仍与 `csv_times`/`pointers` 1:1 对齐。"""
    if raw is None:
        return [], []
    if isinstance(raw, dict):
        for key in ("points", "data", "xy"):
            if key in raw:
                return _extract_xy_points_with_indices(raw[key], shared_x, x_scale)
        ys_raw = raw.get("values") or raw.get("y") or raw.get("vals")
        xs_raw = raw.get("x") or raw.get("frame_seq") or raw.get("radio_slots") or raw.get("epoch_ms")
        if isinstance(ys_raw, (list, tuple)):
            xs_use = (
                [_to_finite_float(v) for v in xs_raw]
                if isinstance(xs_raw, (list, tuple))
                else shared_x
            )
            if xs_use is None:
                return [], []
            pts: list[list[float]] = []
            idxs: list[int] = []
            for idx_i, (x_v, y_v) in enumerate(zip(xs_use, ys_raw)):
                xf = _to_finite_float(x_v)
                yf = _to_finite_float(y_v)
                if xf is not None and yf is not None:
                    pts.append([round(xf * x_scale, 4), round(yf, 4)])
                    idxs.append(idx_i)
            return pts, idxs
        return [], []

    if not isinstance(raw, (list, tuple)) or len(raw) == 0:
        return [], []
    first_non_none = next((item for item in raw if item is not None), None)
    if first_non_none is None:
        return [], []

    pts_out: list[list[float]] = []
    idxs_out: list[int] = []
    if isinstance(first_non_none, (list, tuple)):
        for idx_i, pair in enumerate(raw):
            if not isinstance(pair, (list, tuple)) or len(pair) < 2:
                continue
            xf = _to_finite_float(pair[0])
            yf = _to_finite_float(pair[1])
            if xf is not None and yf is not None:
                pts_out.append([round(xf * x_scale, 4), round(yf, 4)])
                idxs_out.append(idx_i)
        return pts_out, idxs_out

    if isinstance(first_non_none, dict):
        for idx_i, rec in enumerate(raw):
            if not isinstance(rec, dict):
                continue
            x_raw = (
                rec.get("x") if "x" in rec else rec.get("frame_seq") if "frame_seq" in rec else rec.get("radio_slot") if "radio_slot" in rec else rec.get("epoch_ms")
            )
            y_raw = rec.get("y") if "y" in rec else rec.get("value") if "value" in rec else rec.get("val")
            xf = _to_finite_float(x_raw)
            yf = _to_finite_float(y_raw)
            if xf is not None and yf is not None:
                pts_out.append([round(xf * x_scale, 4), round(yf, 4)])
                idxs_out.append(idx_i)
        return pts_out, idxs_out

    if shared_x is None:
        return [], []
    for idx_i, (x_v, y_v) in enumerate(zip(shared_x, raw)):
        xf = _to_finite_float(x_v)
        yf = _to_finite_float(y_v)
        if xf is not None and yf is not None:
            pts_out.append([round(xf * x_scale, 4), round(yf, 4)])
            idxs_out.append(idx_i)
    return pts_out, idxs_out


def _extract_cell_pair_with_indices(
    entry: dict[str, Any],
    *,
    target_cell: str,
    peer_cell: str | None,
    shared_x: list[float] | None,
    x_scale: float,
) -> tuple[list[list[float]], list[int], list[list[float]], list[int]]:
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
    t_pts, t_idxs = _extract_xy_points_with_indices(target_raw, entry_x, x_scale)
    p_pts, p_idxs = _extract_xy_points_with_indices(peer_raw, entry_x, x_scale)
    return t_pts, t_idxs, p_pts, p_idxs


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

    def _align_prov_list(raw_list: Any, n_pts: int, kept_idxs: list[int]) -> list[Any] | None:
        if not isinstance(raw_list, list) or n_pts <= 0:
            return None
        if len(raw_list) == n_pts:
            return list(raw_list)
        if kept_idxs and len(kept_idxs) == n_pts and max(kept_idxs) < len(raw_list):
            return [raw_list[i] for i in kept_idxs]
        return None

    for gi, (is_primary, p_cfg) in enumerate(panels_input):
        m_name = primary_metric if is_primary else str(p_cfg.get("metric") or p_cfg.get("name") or f"metric_{gi}")
        t_pts, t_idxs, p_pts, p_idxs = _extract_cell_pair_with_indices(
            p_cfg,
            target_cell=target_cell,
            peer_cell=peer_cell,
            shared_x=shared_x,
            x_scale=x_scale,
        )
        # 若顶层直接挂了 target_values/peer_values 作为主指标兜底
        if is_primary and not t_pts and not p_pts:
            t_pts, t_idxs, p_pts, p_idxs = _extract_cell_pair_with_indices(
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
        t_csv_raw = p_cfg.get("target_csv_times") or p_cfg.get("csv_times") or bundle.get("target_csv_times") or bundle.get("csv_times")
        t_ptr_raw = p_cfg.get("target_pointers") or p_cfg.get("pointers") or bundle.get("target_pointers") or bundle.get("pointers")
        t_cts, t_ptrs = normalize_series_provenance(
            len(t_pts),
            _align_prov_list(t_csv_raw, len(t_pts), t_idxs),
            _align_prov_list(t_ptr_raw, len(t_pts), t_idxs),
        )
        all_series.append(
            ChartSeriesSpec(
                series_id=t_sid,
                name=t_name,
                grid_index=gi,
                channel_role="line_metric",
                symbol="circle" if len(t_pts) <= 45 else "none",
                large=False,
                data=t_pts,
                pointers=t_ptrs,
                csv_times=t_cts,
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
            p_csv_raw = p_cfg.get("peer_csv_times") or bundle.get("peer_csv_times") or bundle.get("csv_times")
            p_ptr_raw = p_cfg.get("peer_pointers") or bundle.get("peer_pointers")
            p_cts, p_ptrs = normalize_series_provenance(
                len(p_pts),
                _align_prov_list(p_csv_raw, len(p_pts), p_idxs),
                _align_prov_list(p_ptr_raw, len(p_pts), p_idxs),
            )
            all_series.append(
                ChartSeriesSpec(
                    series_id=p_sid,
                    name=p_name,
                    grid_index=gi,
                    channel_role="line_metric",
                    symbol="none",
                    large=False,
                    data=p_pts,
                    pointers=p_ptrs,
                    csv_times=p_cts,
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
    resolved_fmap = resolve_chart_file_map(
        None,
        bundle.get("file_map"),
        file_idx_map=bundle.get("file_idx_map") if isinstance(bundle.get("file_idx_map"), dict) else None,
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
        file_map=resolved_fmap,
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
# BesaMaster v7.0-Lean: Dynamic Custom ECharts 5 ChartSpec Builder (re-exports)
# Implementation modularized in srs_agent.reporting.chart_custom
# ============================================================================

from .chart_custom import (  # noqa: E402, F401
    GLOBAL_MAX_POINTS,
    MAX_POINTS_PER_SERIES,
    _CUSTOM_CHART_TYPES,
    _CUSTOM_EDITORIAL_PALETTE,
    _CUSTOM_HEATMAP_COLORS,
    _HOMOGENEOUS_ENTITY_XCOL_RE,
    _MELTED_GENERIC_YCOL_RE,
    _MELTED_KPI_CAT_TOKEN_RE,
    _MELTED_KPI_XCOL_RE,
    _NON_FINITE_STRINGS,
    _PHYSICAL_AXIS_LABELS,
    _PRECOMPUTED_CDF_COL_RE,
    _VECTOR_MEMBER_RE,
    _VECTOR_RANGE_RE,
    _VECTOR_WILDCARD_RE,
    _base_custom_option,
    _clean_category_value,
    _cluster_by_scale,
    _column_has_any_value,
    _compute_category_x_axis_layout,
    _detect_col_is_numeric,
    _downsample_category_indices,
    _downsample_cdf_points,
    _downsample_xy_minmax,
    _extract_category_units,
    _fmt_compact_bar_val,
    _format_physical_axis_name,
    _is_melted_multi_kpi_bar,
    _normalize_dual_panel_metrics,
    _parse_finite_number,
    _resolve_row_col,
    _sort_axis_categories,
    build_custom_chart_spec,
    expand_vector_y_cols,
)
