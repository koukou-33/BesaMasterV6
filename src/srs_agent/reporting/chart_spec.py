"""ECharts 5 同源声明式 ChartSpec 构建器（适配 large:true 三序列散点、symIdx×RB 热力与自动条形降级）。"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any

import duckdb

from ..data.header_norm import sql_ident
from ..schemas import ChartMarkLine, ChartSeriesSpec, ChartSpec, ChartType, DrillLevel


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


def build_cdf_chart_spec(
    con: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    metric: str,
    dataset_labels: dict[str, str],
    available_cols: set[str] | None = None,
    drill_level: DrillLevel = DrillLevel.CELL,
) -> ChartSpec:
    mq = sql_ident(metric)
    has_cell = available_cols is None or ("cell_key" in available_cols)
    cell_expr = "COALESCE(cell_key, 'unknown_cell')" if has_cell else "'default_cell'"

    raw_cells = [
        str(r[0])
        for r in con.execute(
            f"SELECT DISTINCT {cell_expr} AS ck FROM v_l1_srs_valid WHERE {mq} IS NOT NULL ORDER BY ck"
        ).fetchall()
    ]
    cells_ordered = raw_cells or ["default_cell"]
    cell_to_grid = {ck: idx for idx, ck in enumerate(cells_ordered)}

    series: list[ChartSeriesSpec] = []
    y_axes: list[dict[str, Any]] = []
    for ck in cells_ordered:
        g_idx = cell_to_grid[ck]
        y_axes.append({"name": f"CDF ({ck})", "min": 0.0, "max": 1.0, "grid_index": g_idx, "cell_key": ck})
        ck_lit = ck.replace("'", "''")
        for idx, (did, label) in enumerate(dataset_labels.items()):
            dlit = did.replace("'", "''")
            where_cell = f"AND {cell_expr} = '{ck_lit}'" if has_cell else ""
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
                    name=f"{ck} · {label}" if len(cells_ordered) > 1 else label,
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
        title=f"{metric} 分小区累积分布对比 (CDF)" if len(cells_ordered) > 1 else f"{metric} 累积分布对比 (CDF)",
        drill_level=drill_level,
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
    scs_khz: int = 30,
    max_points: int = 100_000,
    changepoint_markers: list[dict[str, Any]] | None = None,
) -> ChartSpec:
    """严格遵循 ECharts 5 large:true 工程护栏：
    1. 多小区场景下按 cell_key 拆分为独立子图（独立 grid_index），避免不同小区基线叠加遮挡；
    2. 所有小区子图锁定统一帧级对齐横轴 shared_x_frame_bounds（按每帧 slot 数取整，如 30kHz 为 20 slot/帧），
       同时附带墙钟时间锚点 (time_anchor_slot, time_anchor_epoch_ms)，前端横轴渲染为人类可读时间 (HH:MM:SS.mmm)；
    3. 每小区内拆分为 normal / extreme / sentinel_top 独立序列。
    """
    mq = sql_ident(metric)
    sym_expr = "COALESCE(symIdx, 0)" if "symIdx" in available_cols else "0"
    bwp_expr = "bwpId" if "bwpId" in available_cols else "NULL"
    rb_expr = "freqUserRbNum" if "freqUserRbNum" in available_cols else "NULL"
    res_expr = "COALESCE(resourceId, 0)" if "resourceId" in available_cols else "0"
    cell_expr = "COALESCE(cell_key, 'unknown_cell')" if "cell_key" in available_cols else "'default_cell'"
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
    cells_ordered = sorted({str(r[9]) for r in rows}) or ["default_cell"]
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
    first_wall_ref: tuple[int, int, str] | None = None  # (radio_slot, epoch_ms, date_str)

    for rec_id, fid, row_id, r_slot, sym_idx, val, res_id, bwp, rb_num, cell_k, uw_date, uw_time in rows:
        ck = str(cell_k)
        g_idx = cell_to_grid[ck]
        rs = int(r_slot)
        min_slot = rs if min_slot is None else min(min_slot, rs)
        max_slot = rs if max_slot is None else max(max_slot, rs)

        if first_wall_ref is None:
            w_ms = _parse_wall_utc_ms(uw_date, uw_time)
            if w_ms is not None:
                first_wall_ref = (rs, w_ms, str(uw_date).strip())

        f_idx = file_idx_map.setdefault(str(fid), len(file_idx_map))
        x_val = round(float(rs) + float(sym_idx) / 14.0, 4)
        ptr = [int(rec_id), f_idx, int(row_id), rs, int(sym_idx)]
        fv = float(val)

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

    # 计算帧级对齐的共享 X 轴边界 + 墙钟时间锚点（30 kHz 下 1 slot = 0.5 ms，每帧 20 slot = 10 ms）
    slots_per_subframe = max(1, scs_khz // 15)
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
        if first_wall_ref is not None:
            ref_slot, ref_ms, ref_date = first_wall_ref
            time_anchor_epoch_ms = int(round(ref_ms - (ref_slot - aligned_min) * slot_ms))
            end_ms = int(round(time_anchor_epoch_ms + (aligned_max - aligned_min) * slot_ms))
            subtitle = (
                f"{ref_date} {_format_utc_hms_ms(time_anchor_epoch_ms)} ~ {_format_utc_hms_ms(end_ms)}"
                f" · SFN {aligned_min // slots_per_frame}~{aligned_max // slots_per_frame} · {scs_khz}kHz"
            )
        else:
            dur_s = (aligned_max - aligned_min) * slot_ms / 1000.0
            subtitle = (
                f"相对时长 0.000s ~ +{dur_s:.3f}s"
                f" · SFN {aligned_min // slots_per_frame}~{aligned_max // slots_per_frame} · {scs_khz}kHz"
            )

    series: list[ChartSeriesSpec] = []
    y_axes: list[dict[str, Any]] = []
    for ck in cells_ordered:
        g_idx = cell_to_grid[ck]
        y_axes.append({"name": f"{metric} (小区 {ck})", "grid_index": g_idx, "cell_key": ck})

        for (_, rk) in sorted(k for k in normal_buckets.keys() if k[0] == ck):
            series.append(
                ChartSeriesSpec(
                    series_id=f"normal_{ck}_res_{rk}",
                    name=f"小区 {ck} · resourceId={rk}",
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
                    name=f"小区 {ck} · 物理极端值 (◇)",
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
                    name=f"小区 {ck} · 列级哨兵通道 (✕)",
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
        title=f"{metric} 分小区独立散点图（时间轴帧级对齐）",
        subtitle=subtitle,
        drill_level=drill_level,
        scs_khz=scs_khz,
        dataset_labels=dataset_labels,
        file_map={v: k for k, v in file_idx_map.items()},
        facet_cells=cells_ordered,
        shared_x_frame_bounds=shared_frame_bounds,
        time_anchor_slot=time_anchor_slot,
        time_anchor_epoch_ms=time_anchor_epoch_ms,
        x_axis_name="时间 (HH:MM:SS.mmm · 多小区帧级对齐)" if time_anchor_epoch_ms is not None else "相对时间 (+s · 多小区帧级对齐)",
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
    scs_khz: int = 30,
) -> ChartSpec:
    """构建 2D 时频热力图或 symIdx×RB TDD 大气波导符号级指纹热力图（按小区独立子图，无数据严格留空不补 0）。"""
    mq = sql_ident(metric)
    agg_sql = {
        "p50": f"QUANTILE_CONT({mq}, 0.50)",
        "p95": f"QUANTILE_CONT({mq}, 0.95)",
        "linear_mean": f"10.0 * LOG10(AVG(POW(10.0, {mq} / 10.0)))",
        "mean": f"AVG({mq})",
        "count": f"COUNT({mq})",
    }.get(agg_func.lower(), f"QUANTILE_CONT({mq}, 0.50)")

    x_col = "symIdx" if (drill_level == DrillLevel.SYM_RB and "symIdx" in available_cols) else "CAST(FLOOR(radio_slot / 1000) AS BIGINT)"
    y_col = "CAST(FLOOR(freqUserRbStart / 16) * 16 AS BIGINT)" if "freqUserRbStart" in available_cols else "0"
    cell_expr = "COALESCE(cell_key, 'unknown_cell')" if "cell_key" in available_cols else "'default_cell'"

    rows = con.execute(
        f"""
        SELECT {cell_expr} AS ck, {x_col} AS xb, {y_col} AS yb, {agg_sql} AS z_val, COUNT({mq}) AS cnt
        FROM v_l1_srs_valid
        WHERE {mq} IS NOT NULL AND radio_slot IS NOT NULL
        GROUP BY ck, xb, yb
        ORDER BY ck, xb, yb
        """
    ).fetchall()

    cells_ordered = sorted({str(r[0]) for r in rows}) or ["default_cell"]
    cell_to_grid = {ck: idx for idx, ck in enumerate(cells_ordered)}
    pts_by_cell: dict[str, list[list[Any]]] = {ck: [] for ck in cells_ordered}
    all_zs: list[float] = []
    for ck, xb, yb, zv, cnt in rows:
        if xb is not None and zv is not None:
            fv = round(float(zv), 3)
            pts_by_cell[str(ck)].append([int(xb), int(yb), fv, int(cnt)])
            all_zs.append(fv)

    vbounds = (min(all_zs), max(all_zs)) if all_zs else None

    # 为时频热力图提取墙钟时间锚点
    time_anchor_slot: int | None = None
    time_anchor_epoch_ms: int | None = None
    if drill_level != DrillLevel.SYM_RB and "uwDate" in available_cols and "uwTime" in available_cols:
        ref = con.execute(
            f"SELECT radio_slot, uwDate, uwTime FROM v_l1_srs_valid WHERE radio_slot IS NOT NULL AND uwDate IS NOT NULL AND uwTime IS NOT NULL ORDER BY radio_slot LIMIT 1"
        ).fetchone()
        if ref is not None:
            w_ms = _parse_wall_utc_ms(ref[1], ref[2])
            if w_ms is not None:
                time_anchor_slot = int(ref[0])
                time_anchor_epoch_ms = w_ms

    series: list[ChartSeriesSpec] = []
    y_axes: list[dict[str, Any]] = []
    for ck in cells_ordered:
        g_idx = cell_to_grid[ck]
        y_axes.append({"name": f"RB ({ck})", "grid_index": g_idx, "cell_key": ck})
        series.append(
            ChartSeriesSpec(
                series_id=f"heatmap_{ck}",
                name=f"小区 {ck} · {metric} ({agg_func})",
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
        title=f"{metric} 分小区 2D 热力图 ({'symIdx × RB' if drill_level == DrillLevel.SYM_RB else '时间窗 × RB'} · {agg_func})",
        drill_level=drill_level,
        scs_khz=scs_khz,
        dataset_labels=dataset_labels,
        facet_cells=cells_ordered,
        time_anchor_slot=time_anchor_slot,
        time_anchor_epoch_ms=time_anchor_epoch_ms,
        x_axis_name="symIdx (0..13)" if drill_level == DrillLevel.SYM_RB else "时间窗 (HH:MM:SS / 0.5s 桶)",
        y_axes=y_axes,
        visual_map_bounds=vbounds,
        series=series,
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
) -> ChartSpec:
    """构建 L2 537 / L1 SRS 联合分析多曲线时序图（横轴 HH:MM:SS epoch_ms，支持特性标志位右轴阶梯叠加、
    bwpId 切换 / bwpReConfigFlag=1 竖虚线，以及 A/B 两组并列子图拉齐对比）。

    每个 facet 格式：
      {
        "facet_label": "AMBR 1000 · Arm A",
        "y_axis_name": "Rank (Arm A)",
        "series": [
          {"name": "suRank", "data": [[x_ms, y], ...], "role": "line_metric"},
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
        y_axes.append(
            {
                "name": str(fc.get("y_axis_name") or f_lbl),
                "grid_index": g_idx,
                "cell_key": f_lbl,
            }
        )
        for s_idx, s_cfg in enumerate(fc.get("series") or []):
            pts = s_cfg.get("data") or []
            if not pts:
                continue
            role = str(s_cfg.get("role") or "line_metric")
            all_series.append(
                ChartSeriesSpec(
                    series_id=f"joint_g{g_idx}_s{s_idx}_{s_cfg.get('name', 'metric')}",
                    name=str(s_cfg.get("name") or f"series_{s_idx}"),
                    grid_index=g_idx,
                    channel_role=role,  # type: ignore[arg-type]
                    symbol="none" if len(pts) > 80 else "circle",
                    large=False,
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

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.SCATTER,
        title=title,
        subtitle=subtitle,
        drill_level=drill_level,
        coverage_status=coverage_status,  # type: ignore[arg-type]
        x_unit="epoch_ms",
        dataset_labels=dataset_labels,
        x_axis_name=x_axis_name,
        y_axes=y_axes,
        facet_cells=facet_cells or ["default"],
        mark_lines=all_mark_lines,
        series=all_series,
    )
