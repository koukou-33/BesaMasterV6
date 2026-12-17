"""原子工具 4：render_chart（产出统一 ECharts 5 ChartSpec JSON + 离线单文件 HTML）。"""

from __future__ import annotations

import time
from typing import Any

from ..data.duckdb_session import bind_primary_metric_view, open_session_duckdb
from ..data.header_norm import sql_ident
from ..reporting.chart_spec import (
    build_causal_coupling_chart_spec,
    build_cdf_chart_spec,
    build_heatmap_chart_spec,
    build_pie_or_bar_chart_spec,
    build_scatter_chart_spec,
)
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    ChartSpec,
    ChartType,
    DrillLevel,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint


def render_causal_coupling_chart(
    rt: ToolRuntime,
    *,
    series_bundle: dict[str, Any],
    dataset_ids: list[str],
    title: str | None = None,
    subtitle: str | None = None,
    drill_level: DrillLevel = DrillLevel.CELL,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    scs_khz: int | None = None,
) -> ToolArtifact:
    """将 extract_causal_coupling_series 输出渲染为同步多面板因果联动图并注册为标准 ToolArtifact。"""
    t0 = time.perf_counter()
    bundle = series_bundle if isinstance(series_bundle, dict) else {}
    primary_cfg = bundle.get("primary_series") if isinstance(bundle.get("primary_series"), dict) else {}
    primary_metric = str(bundle.get("primary_metric") or primary_cfg.get("metric") or "primary_metric")
    target_cell = str(bundle.get("target_cell") or primary_cfg.get("target_cell") or "target_cell")
    peer_cell = bundle.get("peer_cell") if bundle.get("peer_cell") is not None else primary_cfg.get("peer_cell")
    coupled_metrics = [
        str(item.get("metric") or item.get("name") or "")
        for item in (bundle.get("coupled_series") or [])[:3]
        if isinstance(item, dict)
    ]

    qfp = compute_query_fingerprint(
        {
            "tool": "render_chart",
            "chart_type": "causal_coupling",
            "ds": sorted(dataset_ids),
            "primary_metric": primary_metric,
            "target_cell": target_cell,
            "peer_cell": peer_cell,
            "coupled_metrics": coupled_metrics,
            "event_frame_seq": bundle.get("event_frame_seq"),
            "event_radio_slot": bundle.get("event_radio_slot"),
            "marker_cnt": len(bundle.get("markers") or []),
            "title": title,
            "subtitle": subtitle,
            "grain": drill_level.value,
            "scope": scope.model_dump() if scope else {},
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    spec = build_causal_coupling_chart_spec(
        bundle,
        title=title,
        subtitle=subtitle,
        artifact_id="pending",
        dataset_labels=labels,
        drill_level=drill_level,
        scs_khz=scs_khz,
    )
    cb = spec.children_breakdown if isinstance(spec.children_breakdown, dict) else {}
    panels = cb.get("panels") if isinstance(cb.get("panels"), list) else []
    panel_count = len(panels) or len(spec.facet_cells)
    v_markers = cb.get("vertical_markers") if isinstance(cb.get("vertical_markers"), list) else []
    th_count = sum(1 for p in panels if isinstance(p, dict) and p.get("threshold") is not None)
    pts_cnt = sum(len(s.data) for s in spec.series)

    peer_desc = f"{target_cell} vs {peer_cell}" if peer_cell else target_cell
    hl = (
        f"已生成 {primary_metric} 因果联动同步堆叠图（{peer_desc}，{panel_count} 个同步子图，"
        f"{len(v_markers)} 条事件竖虚线，{th_count} 条阈值 T* 水平线，共 {pts_cnt} 点）"
    )
    final_ev = CHART_TYPE_TO_EVIDENCE[spec.chart_type]
    return rt.register_artifact(
        tool_name="render_chart",
        op="causal_coupling",
        evidence_type=final_ev,
        grain=drill_level,
        coverage_status=spec.coverage_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op="causal_coupling",
            dataset_ids=dataset_ids,
            metrics=[primary_metric, *[m for m in coupled_metrics if m]],
            evidence_type=final_ev,
            drill_level=drill_level,
            scope=scope,
        ),
        row_count=pts_cnt,
        brief_highlights=hl,
        summary_dict={
            "chart_mode": "causal_coupling",
            "chart_type": spec.chart_type.value,
            "metric": primary_metric,
            "primary_metric": primary_metric,
            "target_cell": target_cell,
            "peer_cell": peer_cell,
            "coupled_metrics": coupled_metrics,
            "panel_count": panel_count,
            "series_count": len(spec.series),
            "mark_lines_count": len(spec.mark_lines),
            "vertical_marker_count": len(v_markers),
            "threshold_count": th_count,
            "title": spec.title,
        },
        chart_spec=spec,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


def run_render_chart(
    rt: ToolRuntime,
    *,
    chart_type: ChartType | str,
    dataset_ids: list[str],
    metric: str = "srsUeNiDb",
    drill_level: DrillLevel = DrillLevel.CELL,
    agg_func: str = "p50",
    category_field: str | None = None,
    mutually_exclusive: bool = True,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    changepoint_markers: list[dict[str, Any]] | None = None,
    series_bundle: dict[str, Any] | None = None,
    title: str | None = None,
    subtitle: str | None = None,
    facet_col: str | None = None,
) -> ToolArtifact:
    if isinstance(chart_type, str) and chart_type.strip().lower() == "causal_coupling":
        if not isinstance(series_bundle, dict):
            raise ValueError("chart_type='causal_coupling' requires a series_bundle dict")
        return render_causal_coupling_chart(
            rt,
            series_bundle=series_bundle,
            dataset_ids=dataset_ids,
            title=title,
            subtitle=subtitle,
            drill_level=drill_level,
            mounts=mounts,
            scope=scope,
        )

    t0 = time.perf_counter()
    req_ct = ChartType(chart_type)
    qfp = compute_query_fingerprint(
        {
            "tool": "render_chart",
            "chart_type": req_ct.value,
            "ds": sorted(dataset_ids),
            "metric": metric,
            "grain": drill_level.value,
            "agg_func": agg_func,
            "cat": category_field,
            "excl": mutually_exclusive,
            "cp_cnt": len(changepoint_markers or []),
            "facet_col": facet_col,
            "scope": scope.model_dump() if scope else {},
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    field_meta = rt.catalog.get_field_meta(metric, "l1_srs") or {}
    ext_cfg = field_meta.get("extreme_bounds")
    ext_bounds = (float(ext_cfg["low"]), float(ext_cfg["high"])) if isinstance(ext_cfg, dict) else None

    with open_session_duckdb(
        rt.db,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
        threads=rt.settings.duckdb_threads,
        memory_limit=rt.settings.duckdb_memory_limit,
    ) as (con, meta):
        has_l1 = bool(meta.get("has_l1"))
        active_src, avail = bind_primary_metric_view(con, meta, [metric] if metric else [])
        default_order = (
            ("schRank", "schedRank", "bler", "tb0SchMcs", "dlMcs", "allocRbNum", "rbNum")
            if active_src == "l2_537"
            else ("srsUeNiDb", "usrRsrp", "preSinr", "taValue")
        )
        eff_metric = metric if metric in avail else next(
            (m for m in default_order if m in avail), metric
        )
        eff_facet_col = facet_col if (facet_col and facet_col in avail) else None
        facet_lbl = "AMBR" if eff_facet_col == "ambr" else "小区"

        limitations: list[str] = []
        if active_src == "none":
            spec = build_pie_or_bar_chart_spec(
                artifact_id="pending",
                title=f"{eff_metric} 暂无可绘制数据",
                categories=[],
                dataset_labels=labels,
                drill_level=drill_level,
                mutually_exclusive=mutually_exclusive,
                coverage_status="partial",
            )
            pts_cnt = 0
            hl = "缺少可读 L1 SRS 或 L2 537 数据视图，无法绘图"
            limitations.append(hl)
        elif req_ct in (ChartType.CDF, ChartType.SCATTER, ChartType.HEATMAP) and (
            not eff_metric or eff_metric not in avail
        ):
            missing_lbl = eff_metric or metric or "目标指标"
            lim_msg = f"指标 `{missing_lbl}` 在当前数据集中全为空（已被稀疏裁剪）或不存在，无可绘制点"
            spec = ChartSpec(
                artifact_id="pending",
                chart_type=req_ct,
                title=f"{missing_lbl} 暂无可绘制数据",
                subtitle=lim_msg,
                drill_level=drill_level,
                coverage_status="partial",
                dataset_labels=labels,
                series=[],
            )
            pts_cnt = 0
            hl = lim_msg
            limitations.append(lim_msg)
        elif req_ct == ChartType.CDF:
            spec = build_cdf_chart_spec(
                con,
                artifact_id="pending",
                metric=eff_metric,
                dataset_labels=labels,
                available_cols=avail,
                drill_level=drill_level,
                facet_col=eff_facet_col,
            )
            pts_cnt = sum(len(s.data) for s in spec.series)
            hl = f"已生成 {eff_metric} 分{facet_lbl} CDF 分布图（{len(spec.facet_cells)} {facet_lbl} / {len(spec.series)} 条曲线）"

        elif req_ct == ChartType.SCATTER:
            spec = build_scatter_chart_spec(
                con,
                artifact_id="pending",
                metric=eff_metric,
                dataset_labels=labels,
                available_cols=avail,
                sentinels=sentinels_map.get(eff_metric),
                extreme_bounds=ext_bounds,
                drill_level=drill_level,
                changepoint_markers=changepoint_markers,
                facet_col=eff_facet_col,
            )
            pts_cnt = sum(len(s.data) for s in spec.series)
            hl = (
                f"已生成 {eff_metric} 分{facet_lbl}散点图（共 {pts_cnt} 点，"
                f"含 {len(spec.mark_lines)} 条配置/突变参考线）"
            )

        elif req_ct == ChartType.HEATMAP:
            metric_unit = rt.catalog.get_field_unit(eff_metric, active_src) or ""
            spec = build_heatmap_chart_spec(
                con,
                artifact_id="pending",
                metric=eff_metric,
                dataset_labels=labels,
                available_cols=avail,
                drill_level=drill_level,
                agg_func=agg_func,
                metric_unit=metric_unit,
                facet_col=eff_facet_col,
            )
            pts_cnt = sum(len(s.data) for s in spec.series)
            cb_hm = spec.children_breakdown if isinstance(spec.children_breakdown, dict) else {}
            if cb_hm.get("mode") == "slot_sym_ktc_heatmap":
                dim_tag = "Slot×Sym×Ktc×RB" if cb_hm.get("has_ktc") else "Slot×Sym×RB"
                hl = f"已生成 {eff_metric} 分{facet_lbl} {dim_tag} 热力图（{pts_cnt} 个非空网格，聚合={agg_func}）"
            else:
                hl = f"已生成 {eff_metric} 分{facet_lbl} 2D 热力图（{pts_cnt} 个非空网格，聚合={agg_func}）"

        else:
            # PIE 或 BAR：按 category_field 统计构成，若非互斥或 >=3 数据集自动降级为 BAR_CHART
            cat_col = category_field or ("ueLayerNum" if "ueLayerNum" in avail else "cell_key")
            categories: list[dict[str, Any]] = []
            chart_title = f"{cat_col} 构成统计"
            pie_cov = "complete"

            if cat_col in ("spf_off_reasons", "codeUsrSpfFlag") and not has_l1:
                chart_title = f"{cat_col}（缺失 L1 SRS 数据）"
                pie_cov = "partial"
            elif cat_col == "spf_off_reasons":
                from ..data.metrics import compute_activation_ratios_three_tier

                ds_t = dataset_ids[0] if dataset_ids else None
                ar = compute_activation_ratios_three_tier(
                    con, "codeUsrSpfFlag", dataset_id=ds_t, available_cols=avail
                )
                ob = ar.get("off_breakdown") or {}
                off_tot = int(ob.get("off_total") or 0)
                for r_item in ob.get("reasons") or []:
                    if r_item.get("available"):
                        categories.append(
                            {
                                "name": str(r_item["short_label"]),
                                "value": int(r_item["cnt"]),
                                "pct": float(r_item["pct_of_off"]),
                            }
                        )
                if int(ob.get("residual_off_cnt") or 0) > 0:
                    categories.append(
                        {
                            "name": "残余待查 (5条件全满足)",
                            "value": int(ob["residual_off_cnt"]),
                            "pct": float(ob.get("residual_off_pct") or 0.0),
                        }
                    )
                if int(ob.get("unfilled_off_unknown_cnt") or 0) > 0:
                    categories.append(
                        {
                            "name": "条件列缺失/为空未明",
                            "value": int(ob["unfilled_off_unknown_cnt"]),
                            "pct": float(ob.get("unfilled_off_unknown_pct") or 0.0),
                        }
                    )
                chart_title = f"SPF 未生效原因非互斥拆解（OFF 总计 {off_tot} 条）"
                mutually_exclusive = False
                pie_cov = str(ar.get("coverage_status") or "complete")
            elif cat_col == "codeUsrSpfFlag":
                dtx_has = "resourceDtxStatus" in avail
                dtx_case = (
                    "CASE WHEN resourceDtxStatus IS NOT NULL AND TRY_CAST(resourceDtxStatus AS DOUBLE) != 0 THEN 'DTX 排除 (resourceDtxStatus≠0)' "
                    if dtx_has
                    else "CASE "
                )
                if cat_col in avail:
                    cq = sql_ident(cat_col)
                    rows = con.execute(
                        f"""
                        SELECT {dtx_case}
                               WHEN {cq} IS NULL THEN '标志位为空 (NULL)'
                               WHEN TRY_CAST({cq} AS DOUBLE) = 1 THEN '生效 (ON=1)'
                               WHEN TRY_CAST({cq} AS DOUBLE) = 0 THEN '未生效 (OFF=0)'
                               ELSE CONCAT('其他值 (', CAST({cq} AS VARCHAR), ')')
                               END AS k,
                               COUNT(*) AS c
                        FROM v_l1_srs_valid
                        GROUP BY k
                        ORDER BY c DESC
                        """
                    ).fetchall()
                    categories = [{"name": str(r[0]), "value": int(r[1])} for r in rows if int(r[1]) > 0]
                    chart_title = "codeUsrSpfFlag (SPF 生效状态) 构成统计"
                    if any("NULL" in c["name"] or "DTX" in c["name"] for c in categories):
                        pie_cov = "partial"
                else:
                    # ETL 裁剪了全空列：按流控后有效样本显式展示“标志位为空 (NULL)”及 DTX 分布
                    if dtx_has:
                        rows = con.execute(
                            """
                            SELECT CASE WHEN resourceDtxStatus IS NOT NULL AND TRY_CAST(resourceDtxStatus AS DOUBLE) != 0
                                        THEN 'DTX 排除 (resourceDtxStatus≠0)'
                                        ELSE '标志位为空 (NULL)' END AS k,
                                   COUNT(*) AS c
                            FROM v_l1_srs_valid
                            GROUP BY k
                            ORDER BY c DESC
                            """
                        ).fetchall()
                        categories = [{"name": str(r[0]), "value": int(r[1])} for r in rows if int(r[1]) > 0]
                    else:
                        cnt = int(con.execute("SELECT COUNT(*) FROM v_l1_srs_valid").fetchone()[0])
                        if cnt > 0:
                            categories = [{"name": "标志位为空 (NULL)", "value": cnt}]
                    chart_title = "codeUsrSpfFlag (SPF 生效状态) 构成统计（标志位全空/缺失）"
                    pie_cov = "partial"
                if has_l1:
                    try:
                        if int(con.execute("SELECT COUNT(*) FROM v_audit_rows").fetchone()[0]) > 0:
                            pie_cov = "partial"
                    except Exception:
                        pass
            elif cat_col in avail:
                cq = sql_ident(cat_col)
                rows = con.execute(
                    f"SELECT COALESCE(CAST({cq} AS VARCHAR), 'NULL') AS k, COUNT(*) AS c FROM v_l1_srs_valid GROUP BY k ORDER BY c DESC LIMIT 20"
                ).fetchall()
                categories = [{"name": str(r[0]), "value": int(r[1])} for r in rows]

            # 为互斥环形图每个扇区附加百分比 pct，便于前端与 JSON 直接展示“数值 + 占比”
            tot_v = sum(int(c["value"]) for c in categories)
            if tot_v > 0:
                for c in categories:
                    if "pct" not in c:
                        c["pct"] = round(int(c["value"]) / tot_v * 100.0, 2)

            spec = build_pie_or_bar_chart_spec(
                artifact_id="pending",
                title=chart_title,
                categories=categories,
                dataset_labels=labels,
                drill_level=drill_level,
                mutually_exclusive=mutually_exclusive,
                force_bar=(req_ct == ChartType.BAR or cat_col == "spf_off_reasons"),
                coverage_status=pie_cov,
            )
            pts_cnt = tot_v
            hl = f"已生成 {cat_col} {'条形图(BAR)' if spec.chart_type == ChartType.BAR else '环形图(PIE)'}（{len(categories)} 类，总样本 {pts_cnt}）"

    final_ev = CHART_TYPE_TO_EVIDENCE[spec.chart_type]
    return rt.register_artifact(
        tool_name="render_chart",
        op=spec.chart_type.value,
        evidence_type=final_ev,
        grain=drill_level,
        coverage_status=spec.coverage_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op=spec.chart_type.value,
            dataset_ids=dataset_ids,
            metrics=[eff_metric],
            evidence_type=final_ev,
            drill_level=drill_level,
            scope=scope,
        ),
        row_count=pts_cnt,
        brief_highlights=hl,
        summary_dict={
            "chart_type": spec.chart_type.value,
            "metric": eff_metric,
            "series_count": len(spec.series),
            "mark_lines_count": len(spec.mark_lines),
            "guardrail_downgraded_from": spec.guardrail_downgraded_from,
        },
        chart_spec=spec,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
