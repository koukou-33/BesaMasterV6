"""ECharts 5 同源声明式 ChartSpec 构建器（适配 large:true 三序列散点、symIdx×RB 热力与自动条形降级）。"""

from __future__ import annotations

import math
from typing import Any

import duckdb

from ..data.header_norm import sql_ident
from ..schemas import ChartMarkLine, ChartSeriesSpec, ChartSpec, ChartType, DrillLevel


def build_cdf_chart_spec(
    con: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    metric: str,
    dataset_labels: dict[str, str],
    drill_level: DrillLevel = DrillLevel.CELL,
) -> ChartSpec:
    mq = sql_ident(metric)
    series: list[ChartSeriesSpec] = []
    for idx, (did, label) in enumerate(dataset_labels.items()):
        dlit = did.replace("'", "''")
        vals = [
            float(r[0])
            for r in con.execute(
                f"SELECT {mq} FROM v_l1_srs_valid WHERE dataset_id = '{dlit}' AND {mq} IS NOT NULL ORDER BY {mq}"
            ).fetchall()
        ]
        n = len(vals)
        if n == 0:
            continue
        # 压缩采样至最多 200 个分位点，既轻量又精确还原曲线
        step = max(1, n // 200)
        pts = [[round(vals[i], 4), round((i + 1) / n, 4)] for i in range(0, n, step)]
        if pts[-1][0] != round(vals[-1], 4):
            pts.append([round(vals[-1], 4), 1.0])
        series.append(
            ChartSeriesSpec(
                series_id=f"cdf_{idx}_{did}",
                name=label,
                channel_role="cdf_curve",
                symbol="none",
                large=False,
                data=pts,
            )
        )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.CDF,
        title=f"{metric} 累积分布对比 (CDF)",
        drill_level=drill_level,
        dataset_labels=dataset_labels,
        x_axis_name=metric,
        y_axes=[{"name": "CDF", "min": 0.0, "max": 1.0}],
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
) -> ChartSpec:
    """严格遵循 ECharts 5 large:true 工程护栏：
    1. 多小区场景下按 cell_key 拆分为独立子图（独立 grid_index），避免不同小区基线叠加遮挡；
    2. 所有小区子图锁定统一帧级对齐横轴 shared_x_frame_bounds（按每帧 slot 数取整，如 30kHz 为 20 slot/帧），
       实现跨小区同 SFN 帧垂直同步比对；
    3. 每小区内拆分为 normal / extreme / sentinel_top 独立序列。
    """
    mq = sql_ident(metric)
    sym_expr = "COALESCE(symIdx, 0)" if "symIdx" in available_cols else "0"
    bwp_expr = "bwpId" if "bwpId" in available_cols else "NULL"
    rb_expr = "freqUserRbNum" if "freqUserRbNum" in available_cols else "NULL"
    res_expr = "COALESCE(resourceId, 0)" if "resourceId" in available_cols else "0"
    cell_expr = "COALESCE(cell_key, 'unknown_cell')" if "cell_key" in available_cols else "'default_cell'"

    rows = con.execute(
        f"""
        SELECT record_id, file_id, file_row_id, radio_slot, {sym_expr}, {mq}, {res_expr}, {bwp_expr}, {rb_expr}, {cell_expr}
        FROM v_l1_srs_raw
        WHERE flow_status = 'VALID_FLOW' AND radio_slot IS NOT NULL AND {mq} IS NOT NULL
        ORDER BY radio_slot, file_row_id
        LIMIT {int(max_points)}
        """
    ).fetchall()

    sent_set = set(float(v) for v in (sentinels or []))
    cells_ordered = sorted({str(r[9]) for r in rows}) or ["default_cell"]
    cell_to_grid = {ck: idx for idx, ck in enumerate(cells_ordered)}

    # 按 (cell_key, resourceId) 组织正常点，按 cell_key 组织极端值与哨兵点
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

    for rec_id, fid, row_id, r_slot, sym_idx, val, res_id, bwp, rb_num, cell_k in rows:
        ck = str(cell_k)
        rs = int(r_slot)
        min_slot = rs if min_slot is None else min(min_slot, rs)
        max_slot = rs if max_slot is None else max(max_slot, rs)

        f_idx = file_idx_map.setdefault(str(fid), len(file_idx_map))
        x_val = round(float(rs) + float(sym_idx) / 14.0, 4)
        ptr = [int(rec_id), f_idx, int(row_id), rs, int(sym_idx)]
        fv = float(val)

        if ck in prev_bwp_by_cell and bwp != prev_bwp_by_cell[ck]:
            mark_lines.append(ChartMarkLine(x_slot=x_val, kind="bwp_switch", label=f"{ck} bwpId:{prev_bwp_by_cell[ck]}→{bwp}"))
        if ck in prev_rb_by_cell and rb_num != prev_rb_by_cell[ck]:
            mark_lines.append(ChartMarkLine(x_slot=x_val, kind="rb_num_change", label=f"{ck} RB:{prev_rb_by_cell[ck]}→{rb_num}"))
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

    # 计算帧级对齐的共享 X 轴边界（30 kHz 下每帧 20 slot，向下/向上取整至整 SFN 帧边界）
    slots_per_frame = 10 * max(1, scs_khz // 15)
    shared_frame_bounds: tuple[int, int] | None = None
    if min_slot is not None and max_slot is not None:
        aligned_min = (min_slot // slots_per_frame) * slots_per_frame
        aligned_max = ((max_slot // slots_per_frame) + 1) * slots_per_frame
        shared_frame_bounds = (aligned_min, aligned_max)

    series: list[ChartSeriesSpec] = []
    y_axes: list[dict[str, Any]] = []
    for ck in cells_ordered:
        g_idx = cell_to_grid[ck]
        y_axes.append({"name": f"{metric} ({ck})", "grid_index": g_idx, "cell_key": ck})

        for (_, rk) in sorted(k for k in normal_buckets.keys() if k[0] == ck):
            series.append(
                ChartSeriesSpec(
                    series_id=f"normal_{ck}_res_{rk}",
                    name=f"{ck} · resourceId={rk}",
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
                    name=f"{ck} · 物理极端值 (◇)",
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
                    name=f"{ck} · 列级哨兵通道 (✕)",
                    grid_index=g_idx,
                    channel_role="sentinel_top",
                    symbol="path_cross",
                    large=False,
                    data=sentinel_by_cell[ck],
                    pointers=sentinel_ptrs[ck],
                )
            )

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.SCATTER,
        title=f"{metric} 分小区独立散点图（帧级 SFN 共享横轴对齐）",
        drill_level=drill_level,
        scs_khz=scs_khz,
        dataset_labels=dataset_labels,
        file_map={v: k for k, v in file_idx_map.items()},
        facet_cells=cells_ordered,
        shared_x_frame_bounds=shared_frame_bounds,
        x_axis_name="SFN 无线帧 / radio_slot（多小区帧级对齐）",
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
) -> ChartSpec:
    """构建 2D 时频热力图或 symIdx×RB TDD 大气波导符号级指纹热力图（无数据严格留空不补 0）。"""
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

    rows = con.execute(
        f"""
        SELECT {x_col} AS xb, {y_col} AS yb, {agg_sql} AS z_val, COUNT({mq}) AS cnt
        FROM v_l1_srs_valid
        WHERE {mq} IS NOT NULL AND radio_slot IS NOT NULL
        GROUP BY xb, yb
        ORDER BY xb, yb
        """
    ).fetchall()

    pts = [[int(r[0]), int(r[1]), round(float(r[2]), 3), int(r[3])] for r in rows if r[0] is not None and r[2] is not None]
    zs = [p[2] for p in pts]
    vbounds = (min(zs), max(zs)) if zs else None

    return ChartSpec(
        artifact_id=artifact_id,
        chart_type=ChartType.HEATMAP,
        title=f"{metric} 2D 热力图 ({'symIdx × RB' if drill_level == DrillLevel.SYM_RB else 'slot_bin × RB'} · {agg_func})",
        drill_level=drill_level,
        dataset_labels=dataset_labels,
        x_axis_name="symIdx (0..13)" if drill_level == DrillLevel.SYM_RB else "radio_slot_bin (1k slots)",
        y_axes=[{"name": "RB Start Bin (16-RB)"}],
        visual_map_bounds=vbounds,
        series=[
            ChartSeriesSpec(
                series_id="heatmap_main",
                name=f"{metric} ({agg_func})",
                channel_role="heatmap_grid",
                symbol="rect",
                large=False,
                data=pts,
            )
        ],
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
