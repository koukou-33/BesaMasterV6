"""原子工具 4：render_chart（产出统一 ECharts 5 ChartSpec JSON + 离线单文件 HTML）。"""

from __future__ import annotations

import datetime as dt
import hashlib
import inspect
import json
import math
import re
import time
import uuid
from pathlib import Path
from typing import Any, Literal

from ..agent.crnti_topology import detect_macro_crnti_handoffs
from ..data.duckdb_session import bind_primary_metric_view, open_session_duckdb
from ..data.header_norm import sql_ident
from ..data.metrics import LINEAR_POWER_MAX_DBM, LINEAR_POWER_MIN_DBM, is_linear_power_field
from ..reporting.chart_html import render_chart_html
from ..reporting.chart_provenance import PROVENANCE_COLS, build_missing_ycols_error_summary
from ..reporting.chart_spec import (
    GLOBAL_MAX_POINTS,
    MAX_POINTS_PER_SERIES,
    _normalize_dual_panel_metrics,
    build_causal_coupling_chart_spec,
    build_cdf_chart_spec,
    build_custom_chart_spec,
    build_heatmap_chart_spec,
    build_pie_or_bar_chart_spec,
    build_scatter_chart_spec,
    expand_vector_y_cols,
)
from ..safe_sql import (
    ALLOWED_VIEWS,
    UnsafeSqlError,
    analyze_and_validate_readonly_sql,
    run_sandboxed_sql,
)
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    ChartSpec,
    ChartType,
    ClaimableMetric,
    DrillLevel,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
    safe_json_dumps,
    sanitize_json_value,
)
from .drilldown_and_sql import (
    _AUTO_CLAIM_MAX_ROWS,
    _AUTO_CLAIM_SKIP_COLS_LOWER,
    _PSEUDO_NON_MEASUREMENT_UNITS_LOWER,
    _RATIO_COL_RE,
    _SAMPLE_SIZE_COL_NAMES,
    _WIDE_VIEW_COL_THRESHOLD,
    _WIDE_VIEW_STAR_MAX_LIMIT,
    _build_narrow_recipe_select_sql,
    _extract_row_sample_size,
    _is_aggregated_sql,
    _resolve_sql_memory_limit,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint

_EMIT_CHART_SQL_MAX_ROWS: int = 200_000


def _open_session_duckdb_compat(
    rt: Any,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    sentinels_map: dict[str, list[Any]] | None = None,
    memory_limit: str | None = None,
    defer_views: bool = False,
) -> Any:
    """兼容调用 open_session_duckdb，若底层支持 catalog 参数则自动透传 rt.catalog。"""
    kwargs: dict[str, Any] = {
        "dataset_ids": dataset_ids,
        "mounts": mounts,
        "scope": scope,
        "catalog_sentinels": sentinels_map,
        "threads": getattr(getattr(rt, "settings", None), "duckdb_threads", 2),
        "memory_limit": memory_limit or getattr(getattr(rt, "settings", None), "duckdb_memory_limit", "512MB"),
        "defer_views": defer_views,
    }
    try:
        sig_params = inspect.signature(open_session_duckdb).parameters
        if "catalog" in sig_params and getattr(rt, "catalog", None) is not None:
            kwargs["catalog"] = rt.catalog
    except Exception:
        pass
    return open_session_duckdb(rt.db, **kwargs)


def _resolve_scs_khz(
    rt: Any,
    dataset_ids: list[str] | None,
    *,
    con: Any | None = None,
    available_cols: set[str] | None = None,
    rows: list[dict[str, Any]] | None = None,
    explicit_scs: int | None = None,
) -> int:
    """统一解析子载波间隔 SCS (kHz)：显式参数 -> rows -> DuckDB 视图 -> rt.db.get_dataset -> 兜底 30。"""
    if explicit_scs is not None and not isinstance(explicit_scs, bool):
        try:
            sv = float(explicit_scs)
            if math.isfinite(sv) and sv > 0:
                return max(15, int(round(sv)))
        except (TypeError, ValueError):
            pass

    if rows:
        for r in rows[:20]:
            if not isinstance(r, dict):
                continue
            raw_scs = r.get("scs_khz")
            if raw_scs is None:
                for rk, rv in r.items():
                    if str(rk).lower() == "scs_khz":
                        raw_scs = rv
                        break
            if raw_scs is not None and not isinstance(raw_scs, bool):
                try:
                    sv = float(raw_scs)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(sv) and sv > 0:
                    return max(15, int(round(sv)))

    if con is not None and (available_cols is None or "scs_khz" in available_cols):
        for tbl in ("v_l1_srs_raw", "v_l1_srs_valid"):
            try:
                row = con.execute(f"SELECT scs_khz FROM {tbl} WHERE scs_khz IS NOT NULL LIMIT 1").fetchone()
                if row and row[0] is not None and not isinstance(row[0], bool):
                    sv = float(row[0])
                    if math.isfinite(sv) and sv > 0:
                        return max(15, int(round(sv)))
            except Exception:
                continue

    if dataset_ids and getattr(rt, "db", None) is not None and hasattr(rt.db, "get_dataset"):
        for did in dataset_ids:
            try:
                ds_obj = rt.db.get_dataset(did)
                ds_scs = getattr(ds_obj, "scs_khz", None) if ds_obj is not None else None
                if ds_scs is not None and not isinstance(ds_scs, bool):
                    sv = float(ds_scs)
                    if math.isfinite(sv) and sv > 0:
                        return max(15, int(round(sv)))
            except Exception:
                continue

    return 30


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
    eff_scs = _resolve_scs_khz(
        rt,
        dataset_ids,
        explicit_scs=scs_khz if scs_khz is not None else bundle.get("scs_khz"),
    )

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
            "scs_khz": eff_scs,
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
        scs_khz=eff_scs,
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
    art = rt.register_artifact(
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
            "scs_khz": eff_scs,
            "title": spec.title,
        },
        chart_spec=spec,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
    if "title" in getattr(type(art), "model_fields", {}) and not getattr(art, "title", ""):
        setattr(art, "title", spec.title)
        if art.summary_json_path:
            Path(art.summary_json_path).write_text(art.model_dump_json(indent=2), encoding="utf-8")
    return art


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
    scs_khz: int | None = None,
) -> ToolArtifact:
    if isinstance(chart_type, str) and chart_type.strip().lower() == "causal_coupling":
        if not isinstance(series_bundle, dict):
            raise ValueError("chart_type='causal_coupling' requires a series_bundle dict")
        cc_scs = _resolve_scs_khz(
            rt,
            dataset_ids,
            explicit_scs=scs_khz if scs_khz is not None else series_bundle.get("scs_khz"),
        )
        return render_causal_coupling_chart(
            rt,
            series_bundle=series_bundle,
            dataset_ids=dataset_ids,
            title=title,
            subtitle=subtitle,
            drill_level=drill_level,
            mounts=mounts,
            scope=scope,
            scs_khz=cc_scs,
        )

    t0 = time.perf_counter()
    req_ct = ChartType(chart_type)
    pre_scs = _resolve_scs_khz(rt, dataset_ids, explicit_scs=scs_khz)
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
            "scs_khz": pre_scs,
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

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        sentinels_map=sentinels_map,
    ) as (con, meta):
        has_l1 = bool(meta.get("has_l1"))
        active_src, avail = bind_primary_metric_view(con, meta, [metric] if metric else [])
        eff_scs = _resolve_scs_khz(
            rt,
            dataset_ids,
            con=con,
            available_cols=avail,
            explicit_scs=scs_khz,
        )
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
                scs_khz=eff_scs,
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
                scs_khz=eff_scs,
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
                scs_khz=eff_scs,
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
                scs_khz=eff_scs,
                changepoint_markers=changepoint_markers,
                facet_col=eff_facet_col,
            )
            pts_cnt = sum(len(s.data) for s in spec.series)
            hl = (
                f"已生成 {eff_metric} 分{facet_lbl}散点图（共 {pts_cnt} 点，"
                f"含 {len(spec.mark_lines)} 条配置/突变参考线）"
            )

        elif req_ct == ChartType.HEATMAP:
            raw_metric_unit = str(rt.catalog.get_field_unit(eff_metric, active_src) or "").strip()
            metric_unit = "" if raw_metric_unit.lower() in _PSEUDO_NON_MEASUREMENT_UNITS_LOWER else raw_metric_unit
            spec = build_heatmap_chart_spec(
                con,
                artifact_id="pending",
                metric=eff_metric,
                dataset_labels=labels,
                available_cols=avail,
                drill_level=drill_level,
                agg_func=agg_func,
                scs_khz=eff_scs,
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
                scs_khz=eff_scs,
            )
            pts_cnt = tot_v
            hl = f"已生成 `{chart_title}` {'条形图(BAR)' if spec.chart_type == ChartType.BAR else '环形图(PIE)'}（{len(categories)} 类，总样本 {pts_cnt}）"

    final_ev = CHART_TYPE_TO_EVIDENCE[spec.chart_type]
    art = rt.register_artifact(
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
            "title": spec.title,
            "metric": eff_metric,
            "scs_khz": spec.scs_khz,
            "series_count": len(spec.series),
            "mark_lines_count": len(spec.mark_lines),
            "guardrail_downgraded_from": spec.guardrail_downgraded_from,
        },
        chart_spec=spec,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
    if "title" in getattr(type(art), "model_fields", {}) and not getattr(art, "title", ""):
        setattr(art, "title", spec.title)
        if art.summary_json_path:
            Path(art.summary_json_path).write_text(art.model_dump_json(indent=2), encoding="utf-8")
    return art


# ============================================================================
# BesaMaster v7.0-Lean: Dynamic Custom Chart Primitive (`run_emit_chart`)
# ============================================================================

_NESTED_ROW_KEYS: tuple[str, ...] = (
    "rows",
    "sql_rows",
    "records",
    "items",
    "data",
    "table",
    "groups",
    "subgroups",
    "top_rules",
    "rules",
    "channels",
    "buckets",
    "series_rows",
    "results",
    "points",
)


def _as_dict_rows(candidate: Any) -> list[dict[str, Any]]:
    if not isinstance(candidate, list) or not candidate:
        return []
    return [r for r in candidate if isinstance(r, dict)]


def _load_artifact_from_json_path(path_val: Any) -> dict[str, Any] | None:
    if not path_val:
        return None
    try:
        p = Path(str(path_val))
        if p.exists() and p.is_file():
            loaded = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                return loaded
    except Exception:
        return None
    return None


def _locate_source_artifact(
    rt: Any,
    source_artifact_id: str,
    prior_artifacts: list[Any] | None = None,
) -> Any | None:
    """按优先级检索前序产物：prior_artifacts -> rt.artifact_store -> rt.load_artifact -> rt._cache -> 磁盘目录。"""
    target_id = str(source_artifact_id or "").strip()
    if not target_id:
        return None

    # 1. 在 prior_artifacts 中查找（支持 ToolArtifact / ArtifactRef / dict）
    for item in prior_artifacts or []:
        if item is None:
            continue
        item_id = (
            str(item.get("artifact_id") or "")
            if isinstance(item, dict)
            else str(getattr(item, "artifact_id", "") or "")
        )
        if item_id != target_id:
            continue
        # 若为完整产物（含 summary_dict / sample_rows / rows）直接返回；若仅为轻量 ArtifactRef 则尝试补读落盘 summary.json
        if isinstance(item, dict):
            if item.get("summary_dict") or item.get("sample_rows") or item.get("rows"):
                return item
            loaded = _load_artifact_from_json_path(item.get("summary_json_path"))
            if loaded is not None:
                return loaded
            return item
        if getattr(item, "summary_dict", None) or getattr(item, "sample_rows", None):
            return item
        loaded = _load_artifact_from_json_path(getattr(item, "summary_json_path", None))
        if loaded is not None:
            return loaded
        break

    # 2. 兼容 duck-typed rt.artifact_store（dict / mapping / loader 对象）
    store = getattr(rt, "artifact_store", None)
    if store is not None:
        if isinstance(store, dict) and target_id in store:
            return store[target_id]
        if hasattr(store, "get") and callable(store.get):
            try:
                hit = store.get(target_id)
                if hit is not None:
                    return hit
            except Exception:
                pass
        if hasattr(store, "load_artifact") and callable(store.load_artifact):
            try:
                hit = store.load_artifact(target_id)
                if hit is not None:
                    return hit
            except Exception:
                pass

    # 3. 标准 ToolRuntime.load_artifact(artifact_id)
    if hasattr(rt, "load_artifact") and callable(rt.load_artifact):
        try:
            hit = rt.load_artifact(target_id)
            if hit is not None:
                return hit
        except Exception:
            pass

    # 4. 进程内缓存回溯（ToolRuntime._cache）
    cache = getattr(rt, "_cache", None)
    if isinstance(cache, dict):
        for art in cache.values():
            if getattr(art, "artifact_id", None) == target_id:
                return art

    # 5. 直接扫描 rt.artifacts_dir / rt.settings.artifacts_dir
    for base_dir in (
        getattr(rt, "artifacts_dir", None),
        getattr(getattr(rt, "settings", None), "artifacts_dir", None),
    ):
        if base_dir is not None:
            loaded = _load_artifact_from_json_path(Path(base_dir) / target_id / "summary.json")
            if loaded is not None:
                return loaded

    return None


def _extract_rows_from_artifact(
    art_obj: Any,
    *,
    x_col: str = "",
    y_cols: list[str] | tuple[str, ...] = (),
) -> list[dict[str, Any]]:
    """从 ToolArtifact 或字典产物中提取列表型行数据（兼容 summary_dict['rows']、sample_rows、sql_rows 与嵌套结构）。"""
    if art_obj is None:
        return []

    if isinstance(art_obj, dict):
        summary_dict = art_obj.get("summary_dict") if isinstance(art_obj.get("summary_dict"), dict) else {}
        sample_rows = art_obj.get("sample_rows")
        direct_rows = _as_dict_rows(art_obj.get("rows"))
    else:
        raw_sd = getattr(art_obj, "summary_dict", None)
        summary_dict = raw_sd if isinstance(raw_sd, dict) else {}
        sample_rows = getattr(art_obj, "sample_rows", None)
        direct_rows = []

    # 1. 优先显式 summary_dict["rows"] 或顶层 rows
    explicit_rows = _as_dict_rows(summary_dict.get("rows"))
    if explicit_rows:
        return explicit_rows
    if direct_rows:
        return direct_rows

    # 2. 在 sample_rows 与 summary_dict["sql_rows"] 间选取覆盖行数更多者（如 run_safe_sql_tool 保留 50 行 sample_rows）
    sr_rows = _as_dict_rows(sample_rows)
    sql_rows = _as_dict_rows(summary_dict.get("sql_rows"))
    if sr_rows or sql_rows:
        return sr_rows if len(sr_rows) >= len(sql_rows) else sql_rows

    # 3. 检索常见嵌套行列表键
    for key in _NESTED_ROW_KEYS:
        cand = _as_dict_rows(summary_dict.get(key))
        if cand:
            return cand

    # 4. 单层深度回溯：优先匹配包含目标列名的嵌套 list[dict]
    want_cols_low = {c.lower() for c in [x_col, *y_cols] if str(c or "").strip()}
    fallback_rows: list[dict[str, Any]] = []
    for val in summary_dict.values():
        if isinstance(val, list):
            cand = _as_dict_rows(val)
            if cand:
                row_keys_low = {str(k).lower() for k in cand[0].keys()}
                if want_cols_low and (row_keys_low & want_cols_low):
                    return cand
                if not fallback_rows:
                    fallback_rows = cand
        elif isinstance(val, dict):
            for nested_k in _NESTED_ROW_KEYS:
                cand = _as_dict_rows(val.get(nested_k))
                if cand:
                    row_keys_low = {str(k).lower() for k in cand[0].keys()}
                    if want_cols_low and (row_keys_low & want_cols_low):
                        return cand
                    if not fallback_rows:
                        fallback_rows = cand
    return fallback_rows


def _resolve_artifacts_dir(rt: Any) -> Path | None:
    direct = getattr(rt, "artifacts_dir", None)
    if direct is not None:
        return Path(direct)
    settings = getattr(rt, "settings", None)
    s_dir = getattr(settings, "artifacts_dir", None) if settings is not None else None
    if s_dir is not None:
        return Path(s_dir)
    return None


def _persist_merged_chart_spec_json(
    chart_spec_path: Path,
    chart_spec_model: ChartSpec,
    custom_spec: dict[str, Any],
) -> None:
    """在 chart_spec.json 同时保留标准 ChartSpec 字段与顶层 chart_id/echarts_option/meta，供工作台与 API 无缝消费。"""
    merged = chart_spec_model.model_dump()
    merged["chart_id"] = custom_spec.get("chart_id") or chart_spec_model.artifact_id
    merged["echarts_option"] = custom_spec.get("echarts_option") or {}
    merged["meta"] = custom_spec.get("meta") or {}
    chart_spec_path.parent.mkdir(parents=True, exist_ok=True)
    chart_spec_path.write_text(safe_json_dumps(merged, indent=2), encoding="utf-8")


_SQL_WILDCARD_COL_RE = re.compile(r'"?([A-Za-z_][A-Za-z0-9_]*)\[\*\]"?')
_WALL_HMS_STRICT_RE = re.compile(r"^\s*(\d{1,2}):(\d{2}):(\d{2})(?:\.\d+)?\s*$")
_SFN_PAREN_RE = re.compile(r"\((SFN[^)]+)\)")


def _extract_sql_from_artifact(art_obj: Any) -> str | None:
    """从前序产物中提取底层可执行 SQL（优先 executed_sql -> sql -> clean_sql）。"""
    if art_obj is None:
        return None
    if isinstance(art_obj, dict):
        sd = art_obj.get("summary_dict") if isinstance(art_obj.get("summary_dict"), dict) else {}
        for cand in (sd.get("executed_sql"), sd.get("sql"), sd.get("clean_sql"), art_obj.get("executed_sql")):
            if isinstance(cand, str) and cand.strip():
                return cand.strip()
        return None
    raw_sd = getattr(art_obj, "summary_dict", None)
    sd = raw_sd if isinstance(raw_sd, dict) else {}
    for cand in (sd.get("executed_sql"), sd.get("sql"), sd.get("clean_sql")):
        if isinstance(cand, str) and cand.strip():
            return cand.strip()
    return None


def _expand_sql_vector_wildcards(
    sql_text: str,
    available_cols: list[str],
    active_vector_dims: dict[str, int] | None = None,
) -> str:
    """将 SQL 中的 `base[*]` 向量通配符展开为 `"base[0]", "base[1]", ...`（跳过单引号字符串内部）。"""
    if "[*]" not in sql_text:
        return sql_text

    def _replace_outside_quotes(text: str) -> str:
        out_parts: list[str] = []
        i = 0
        n = len(text)
        buf_start = 0
        while i < n:
            ch = text[i]
            if ch == "'":
                # 先处理引号前的普通 SQL 片段
                if i > buf_start:
                    out_parts.append(_expand_segment(text[buf_start:i]))
                j = i + 1
                while j < n:
                    if text[j] == "'":
                        if j + 1 < n and text[j + 1] == "'":
                            j += 2
                            continue
                        j += 1
                        break
                    j += 1
                out_parts.append(text[i:j])
                i = j
                buf_start = j
            else:
                i += 1
        if buf_start < n:
            out_parts.append(_expand_segment(text[buf_start:]))
        return "".join(out_parts)

    def _expand_segment(seg: str) -> str:
        def _sub(m: re.Match[str]) -> str:
            base = m.group(1)
            cols = expand_vector_y_cols([f"{base}[*]"], available_cols, active_vector_dims=active_vector_dims)
            if cols and not any(c.endswith("[*]") for c in cols):
                return ", ".join(sql_ident(c) for c in cols)
            return m.group(0)

        return _SQL_WILDCARD_COL_RE.sub(_sub, seg)

    return _replace_outside_quotes(sql_text)


_CSV_TIME_PROV_CANDIDATES: tuple[str, ...] = PROVENANCE_COLS

_AGG_FUNC_NAMES_LOWER: frozenset[str] = frozenset(
    {
        "count",
        "avg",
        "sum",
        "min",
        "max",
        "median",
        "stddev",
        "stddev_samp",
        "stddev_pop",
        "var_samp",
        "var_pop",
        "arg_min",
        "arg_max",
        "percentile_cont",
        "percentile_disc",
        "quantile",
        "quantile_cont",
        "quantile_disc",
        "string_agg",
        "list",
        "array_agg",
        "rf_p50",
        "rf_dbm_mean",
        "rf_linear_mean_dbm",
    }
)


_SQL_CLAUSE_KW_UPPER: frozenset[str] = frozenset(
    {"WHERE", "ORDER", "LIMIT", "OFFSET", "FETCH", "GROUP", "HAVING", "QUALIFY", "WINDOW", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "ON", "USING"}
)

_SQL_BLOCK_REST_KW_UPPER: frozenset[str] = frozenset(
    {"JOIN", "GROUP", "HAVING", "UNION", "INTERSECT", "EXCEPT"}
)


def _strip_sql_literals_and_comments(sql_text: str) -> str:
    """将引号字面量与注释替换为空格（保持字符索引 1:1 对齐），用于安全扫描顶层 SQL 结构。"""
    out = list(sql_text)
    n = len(sql_text)
    i = 0
    while i < n:
        ch = sql_text[i]
        if ch in ("'", '"'):
            q = ch
            out[i] = " "
            i += 1
            while i < n:
                if sql_text[i] == q:
                    out[i] = " "
                    i += 1
                    if i < n and sql_text[i] == q:
                        out[i] = " "
                        i += 1
                        continue
                    break
                out[i] = " "
                i += 1
        elif ch == "-" and i + 1 < n and sql_text[i + 1] == "-":
            while i < n and sql_text[i] != "\n":
                out[i] = " "
                i += 1
        elif ch == "/" and i + 1 < n and sql_text[i + 1] == "*":
            out[i] = " "
            out[i + 1] = " "
            i += 2
            while i < n:
                if sql_text[i] == "*" and i + 1 < n and sql_text[i + 1] == "/":
                    out[i] = " "
                    out[i + 1] = " "
                    i += 2
                    break
                out[i] = " "
                i += 1
        else:
            i += 1
    return "".join(out)


def _top_level_tokens(masked_sql: str) -> list[tuple[str, int, int]]:
    """提取括号深度为 0 的顶层词法单元 `(token, start, end)`。"""
    toks: list[tuple[str, int, int]] = []
    depth = 0
    n = len(masked_sql)
    i = 0
    while i < n:
        ch = masked_sql[i]
        if ch == "(":
            depth += 1
            i += 1
        elif ch == ")":
            depth = max(0, depth - 1)
            i += 1
        elif depth == 0:
            if ch.isalnum() or ch == "_":
                j = i + 1
                while j < n and (masked_sql[j].isalnum() or masked_sql[j] == "_"):
                    j += 1
                toks.append((masked_sql[i:j], i, j))
                i = j
            elif ch in (",", "*"):
                toks.append((ch, i, i + 1))
                i += 1
            else:
                i += 1
        else:
            i += 1
    return toks


def _try_inject_csv_time_columns(
    sql_text: str,
    view_cols_map: dict[str, list[str]],
) -> tuple[str, set[str]]:
    """对单视图、无聚合的明细绘图 SQL 自动补齐原始 CSV 时间与行溯源列，确保用户可见时间与 CSV 严格对齐。

    若 SQL 包含 WITH / GROUP BY / DISTINCT / JOIN / 集合运算 / 聚合函数 / SELECT *，则原样返回不做改写。
    """
    clean = str(sql_text or "").strip().rstrip(";").strip()
    if not clean:
        return sql_text, set()

    masked = _strip_sql_literals_and_comments(clean)
    toks = _top_level_tokens(masked)
    if len(toks) < 3 or toks[0][0].upper() != "SELECT":
        return sql_text, set()
    if toks[1][0].upper() == "DISTINCT":
        return sql_text, set()

    from_idx = next((idx for idx, (t, _, _) in enumerate(toks) if t.upper() == "FROM"), None)
    if from_idx is None or from_idx <= 1:
        return sql_text, set()

    _, sel_end = toks[0][1], toks[0][2]
    from_start, from_end = toks[from_idx][1], toks[from_idx][2]

    # 拒绝 SELECT *（顶层星号）
    if any(t == "*" for t, _, _ in toks[1:from_idx]):
        return sql_text, set()

    # 拒绝 JOIN / GROUP BY / HAVING / UNION / INTERSECT / EXCEPT
    rest_toks = toks[from_idx + 1 :]
    if any(t.upper() in _SQL_BLOCK_REST_KW_UPPER for t, _, _ in rest_toks):
        return sql_text, set()

    # 拒绝 SELECT 子句中出现任意聚合函数
    masked_sel = masked[sel_end:from_start]
    for m_fn in re.finditer(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(", masked_sel):
        if m_fn.group(1).lower() in _AGG_FUNC_NAMES_LOWER:
            return sql_text, set()

    # 拒绝 FROM 子句中的逗号隐式 JOIN（FROM 后到首个子句关键字之间出现顶层逗号）
    for t, _, _ in rest_toks:
        tu = t.upper()
        if tu in _SQL_CLAUSE_KW_UPPER:
            break
        if t == ",":
            return sql_text, set()

    # 解析单视图名与可选别名
    rest_raw = clean[from_end:]
    m_tbl = re.match(
        r'^\s*(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*))(?:\s+(?:AS\s+)?(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*)))?',
        rest_raw,
        flags=re.IGNORECASE,
    )
    if not m_tbl:
        return sql_text, set()
    vname = (m_tbl.group(1) or m_tbl.group(2) or "").strip()
    avail = view_cols_map.get(vname)
    if not avail:
        return sql_text, set()

    raw_alias = (m_tbl.group(3) or m_tbl.group(4) or "").strip()
    tbl_alias = "" if (not raw_alias or raw_alias.upper() in _SQL_CLAUSE_KW_UPPER) else raw_alias

    # 提取 SELECT 已有输出列名/别名集合，避免重复列
    comma_pos = [st for t, st, _ in toks[1:from_idx] if t == ","]
    seg_bounds = [sel_end, *comma_pos, from_start]
    existing_out_lower: set[str] = set()
    for b_idx in range(len(seg_bounds) - 1):
        seg = clean[seg_bounds[b_idx] : seg_bounds[b_idx + 1]].lstrip(", ").strip()
        if not seg:
            continue
        m_as = re.search(r'\bAS\s+(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_\[\]]*))\s*$', seg, flags=re.IGNORECASE)
        if m_as:
            existing_out_lower.add((m_as.group(1) or m_as.group(2) or "").strip().lower())
            continue
        m_col = re.match(
            r'^(?:[A-Za-z_][A-Za-z0-9_]*\.)?(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*))\s*$',
            seg,
        )
        if m_col:
            existing_out_lower.add((m_col.group(1) or m_col.group(2) or "").strip().lower())

    actual_by_lower = {c.lower(): c for c in avail}
    injected: set[str] = set()
    inject_exprs: list[str] = []
    for cand in _CSV_TIME_PROV_CANDIDATES:
        real_c = actual_by_lower.get(cand.lower())
        if real_c is None or real_c.lower() in existing_out_lower:
            continue
        q_col = sql_ident(real_c)
        inject_exprs.append(f"{sql_ident(tbl_alias)}.{q_col}" if tbl_alias else q_col)
        existing_out_lower.add(real_c.lower())
        injected.add(real_c)

    if not injected:
        return sql_text, set()

    enriched = clean[:from_start].rstrip() + ", " + ", ".join(inject_exprs) + " " + clean[from_start:]
    return enriched, injected


def _execute_chart_sql_direct(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    sql: str,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    max_rows: int = _EMIT_CHART_SQL_MAX_ROWS,
    enrich_csv_time: bool = False,
) -> tuple[list[dict[str, Any]], str, int, dict[str, int], list[str]]:
    """Channel A 直连只读 DuckDB 执行绘图 SQL（经 safe_sql AST 校验与按需列裁剪物化，彻底绕开 50/500 行截断）。"""
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs") if getattr(rt, "catalog", None) is not None else {}
    eff_mem_limit = _resolve_sql_memory_limit(
        getattr(getattr(rt, "settings", None), "duckdb_memory_limit", "512MB"), cap_mb=512
    )
    timeout_s = float(getattr(getattr(rt, "settings", None), "sql_timeout_s", 15.0))
    audit_row_cnt = 0
    active_vector_dims: dict[str, int] = {}
    all_avail_cols: list[str] = []

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        sentinels_map=sentinels_map,
        memory_limit=eff_mem_limit,
        defer_views=False,
    ) as (con, meta):
        recipes: dict[str, dict[str, Any]] = meta.get("_view_recipes") or {}
        if isinstance(meta.get("active_vector_dims"), dict):
            active_vector_dims = dict(meta["active_vector_dims"])
        seen_c: set[str] = set()
        for clist in (meta.get("l1_columns") or [], meta.get("l2_columns") or []):
            for cn in clist:
                cs = str(cn)
                if cs not in seen_c:
                    seen_c.add(cs)
                    all_avail_cols.append(cs)

        eff_sql = _expand_sql_vector_wildcards(sql, all_avail_cols, active_vector_dims)
        plan = analyze_and_validate_readonly_sql(
            eff_sql,
            allowed_views=ALLOWED_VIEWS,
            catalog=getattr(rt, "catalog", None),
        )

        # 检查流控/结构异常行数（用于 coverage_status 标注）
        if meta.get("has_l1"):
            try:
                aud_recipe = recipes.get("v_audit_rows")
                if aud_recipe:
                    aud_row = con.execute(
                        f"SELECT COUNT(*) FROM {aud_recipe['read_src_sql']} AS src WHERE {aud_recipe['where_sql']}"
                    ).fetchone()
                else:
                    aud_row = con.execute("SELECT COUNT(*) FROM v_audit_rows").fetchone()
                audit_row_cnt = int(aud_row[0] or 0) if aud_row else 0
            except Exception:
                audit_row_cnt = 0

        # 收集当前会话实际已创建的视图集合
        existing_views: set[str] = set()
        try:
            v_rows = con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()
            existing_views = {str(r[0]) for r in v_rows if r and r[0]}
        except Exception:
            for cand_v in ALLOWED_VIEWS:
                try:
                    con.execute(f"DESCRIBE {cand_v}")
                    existing_views.add(cand_v)
                except Exception:
                    pass

        missing_views = [v for v in sorted(plan.referenced_views) if v not in existing_views and v not in recipes]
        if missing_views:
            raise ValueError(
                f"当前会话未挂载视图 {missing_views}；当前可用视图: {sorted(existing_views)}"
            )

        from ..data import duckdb_session as _ds_mod

        narrow_builder = getattr(_ds_mod, "build_narrow_recipe_select_sql", None)

        # 先探查每个引用视图的实际列集合，以便按需注入原始 CSV 时间与行溯源列
        view_actual_cols: dict[str, tuple[list[str], bool]] = {}
        for vname in sorted(plan.referenced_views):
            recipe = recipes.get(vname)
            if vname in existing_views:
                actual_cols = [str(r[0]) for r in con.execute(f"DESCRIBE {vname}").fetchall()]
                use_recipe = bool(recipe is not None and callable(narrow_builder))
            elif recipe is not None:
                actual_cols = list(recipe.get("columns") or [])
                use_recipe = True
            else:
                actual_cols = [str(r[0]) for r in con.execute(f"DESCRIBE {vname}").fetchall()]
                use_recipe = False
            view_actual_cols[vname] = (actual_cols, use_recipe)
            for cn in actual_cols:
                if cn not in seen_c:
                    seen_c.add(cn)
                    all_avail_cols.append(cn)

        exec_sql = plan.clean_sql
        injected_cols: set[str] = set()
        if enrich_csv_time and len(plan.referenced_views) == 1:
            exec_sql, injected_cols = _try_inject_csv_time_columns(
                plan.clean_sql,
                {vn: vc[0] for vn, vc in view_actual_cols.items()},
            )

        # 按需列裁剪物化，确保 lock_external_access=True 下可读、保留 scale/时间四元组/派生列且宽表零 OOM
        for vname in sorted(plan.referenced_views):
            recipe = recipes.get(vname)
            actual_cols, use_recipe = view_actual_cols[vname]
            eff_builder = narrow_builder if callable(narrow_builder) else _build_narrow_recipe_select_sql
            actual_by_lower = {c.lower(): c for c in actual_cols}
            view_has_star = vname in plan.star_views

            if view_has_star:
                if len(actual_cols) > _WIDE_VIEW_COL_THRESHOLD and (
                    plan.top_limit is None or plan.top_limit > _WIDE_VIEW_STAR_MAX_LIMIT
                ):
                    raise UnsafeSqlError(
                        f"宽表视图 '{vname}' 包含 {len(actual_cols)} 列（>{_WIDE_VIEW_COL_THRESHOLD} 列），"
                        f"禁止无小 LIMIT 的 SELECT *，请显式指定绘图所需列。"
                    )
                if len(actual_cols) > _WIDE_VIEW_COL_THRESHOLD:
                    mat_lim = max(1, min(_WIDE_VIEW_STAR_MAX_LIMIT, int(plan.top_limit or _WIDE_VIEW_STAR_MAX_LIMIT)))
                    if use_recipe and recipe is not None:
                        mat_sql = eff_builder(recipe, None, star_limit=mat_lim)
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS {mat_sql};")
                    else:
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS SELECT * FROM {vname} LIMIT {mat_lim};")
                else:
                    if use_recipe and recipe is not None:
                        mat_sql = eff_builder(recipe, None)
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS {mat_sql};")
                    else:
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS SELECT * FROM {vname};")
            else:
                needed_cols: list[str] = []
                seen_low: set[str] = set()
                for rc in sorted(set(plan.referenced_columns) | injected_cols):
                    rc_low = rc.lower()
                    real_c = actual_by_lower.get(rc_low)
                    if real_c is not None and rc_low not in seen_low:
                        needed_cols.append(real_c)
                        seen_low.add(rc_low)
                if not needed_cols:
                    fallback_col = actual_by_lower.get("dataset_id") or (actual_cols[0] if actual_cols else None)
                    if fallback_col is not None:
                        needed_cols = [fallback_col]
                if use_recipe and recipe is not None:
                    mat_sql = eff_builder(recipe, needed_cols)
                    con.execute(f"CREATE TEMP TABLE __mat_{vname} AS {mat_sql};")
                else:
                    proj_sql = ", ".join(sql_ident(c) for c in needed_cols) if needed_cols else "1 AS __dummy"
                    con.execute(f"CREATE TEMP TABLE __mat_{vname} AS SELECT {proj_sql} FROM {vname};")

        # 卸载原始视图后重命名物化临时表，避免任何外部文件访问
        for v_drop in sorted(existing_views):
            try:
                con.execute(f"DROP VIEW IF EXISTS {sql_ident(v_drop)};")
            except Exception:
                pass
        for vname in sorted(plan.referenced_views):
            con.execute(f"ALTER TABLE __mat_{vname} RENAME TO {vname};")

        rows = run_sandboxed_sql(
            con,
            exec_sql,
            timeout_seconds=timeout_s,
            max_rows=max_rows,
            lock_external_access=True,
            allowed_views=ALLOWED_VIEWS,
            catalog=getattr(rt, "catalog", None),
            enforce_dbm_guard=True,
        )

    return rows, plan.clean_sql, audit_row_cnt, active_vector_dims, all_avail_cols


def _format_native_hms(val: Any) -> str | None:
    """将时间字段严格规范为原生整秒 `HH:MM:SS`（不拼假 `.mmm`）。"""
    if val is None:
        return None
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val)):
        fv = float(val)
        # Unix epoch_ms (year >= 1973) -> UTC HH:MM:SS（不拼假毫秒）
        if fv >= 1e11:
            d = dt.datetime.fromtimestamp(fv / 1000.0, tz=dt.timezone.utc)
            return d.strftime("%H:%M:%S")
        return None
    s = str(val).strip()
    if not s:
        return None
    # 处理带日期前缀的时间串，如 '2026/10/11 01:33:52'
    if " " in s:
        s = s.split(" ")[-1].strip()
    s = s.split(".")[0].strip()
    m = _WALL_HMS_STRICT_RE.match(s)
    if m:
        return f"{int(m.group(1)):02d}:{int(m.group(2)):02d}:{int(m.group(3)):02d}"
    return None


def _extract_native_time_coord(row: dict[str, Any], x_col: str) -> tuple[str, str | None]:
    """从单行记录提取 `(native_wall_time_hms_or_x, sfn_slot_or_none)`，绝不拼假 `.mmm`。"""
    wall_hms: str | None = None
    for tk in ("wall_time_hms", "uwTime", "uwtime"):
        if tk in row and row[tk] is not None:
            wall_hms = _format_native_hms(row[tk])
            if wall_hms:
                break
    if wall_hms is None and x_col:
        raw_x = row.get(x_col)
        if raw_x is None:
            xl = x_col.lower()
            for k, v in row.items():
                if str(k).lower() == xl:
                    raw_x = v
                    break
        wall_hms = _format_native_hms(raw_x)
        if wall_hms is None and raw_x is not None:
            if isinstance(raw_x, float) and math.isfinite(raw_x):
                wall_hms = str(int(round(raw_x))) if abs(raw_x - round(raw_x)) < 1e-6 else f"{raw_x:.3f}"
            else:
                wall_hms = str(raw_x).strip()[:24]

    sfn_slot: str | None = None
    frm = row.get("frmNum") if "frmNum" in row else row.get("frmnum")
    sl = row.get("slotId") if "slotId" in row else (row.get("slotIdx") if "slotIdx" in row else row.get("slotid"))
    if frm is not None and not isinstance(frm, bool):
        try:
            frm_i = int(float(frm))
            if sl is not None and not isinstance(sl, bool):
                sfn_slot = f"SFN {frm_i}, Slot {int(float(sl))}"
            else:
                sfn_slot = f"SFN {frm_i}"
        except (TypeError, ValueError):
            pass
    if sfn_slot is None:
        rtl = row.get("radio_time_label")
        if isinstance(rtl, str) and rtl.strip():
            m_sfn = _SFN_PAREN_RE.search(rtl)
            if m_sfn:
                sfn_slot = m_sfn.group(1)
    if sfn_slot is None:
        rslot = row.get("radio_slot")
        if rslot is not None and not isinstance(rslot, bool):
            try:
                sfn_slot = f"slot {int(float(rslot))}"
            except (TypeError, ValueError):
                pass
    return (wall_hms or ""), sfn_slot


def _linear_dbm_mean_safe(vals: list[float]) -> float | None:
    valid = [v for v in vals if math.isfinite(v) and LINEAR_POWER_MIN_DBM <= v <= LINEAR_POWER_MAX_DBM]
    if not valid:
        return None
    avg_lin = sum(10.0 ** (v / 10.0) for v in valid) / len(valid)
    if avg_lin <= 0.0 or not math.isfinite(avg_lin):
        return None
    return 10.0 * math.log10(avg_lin)


def _quantile_p50(vals: list[float]) -> float:
    sv = sorted(vals)
    n = len(sv)
    mid = n // 2
    if n % 2 == 1:
        return sv[mid]
    return 0.5 * (sv[mid - 1] + sv[mid])


def _segment_piecewise_regimes(
    vals: list[float],
    times: list[str],
    sfns: list[str | None],
    *,
    max_segments: int = 4,
    is_dbm: bool = False,
) -> list[dict[str, Any]]:
    """使用 O(n) 前缀和贪心方差最小化切分 1~4 个稳态/突变物理体制段落（纯 Python <1ms）。"""
    n = len(vals)
    if n == 0:
        return []

    def _fmt_coord(t_hms: str, sfn_s: str | None) -> str:
        if t_hms and sfn_s:
            return f"{t_hms} ({sfn_s})"
        return t_hms or (sfn_s or "")

    def _pack_seg(seg_idx: int, lo: int, hi: int, prev_p50: float | None) -> dict[str, Any]:
        sub = vals[lo:hi]
        p50_v = round(_quantile_p50(sub), 3)
        mean_raw = _linear_dbm_mean_safe(sub) if is_dbm else (sum(sub) / len(sub))
        mean_v = round(mean_raw, 3) if mean_raw is not None else p50_v
        span = f"{times[lo]}~{times[hi - 1]}" if (times[lo] or times[hi - 1]) else ""
        entry: dict[str, Any] = {
            "seg": seg_idx,
            "n": hi - lo,
            "span": span,
            "p50": p50_v,
        }
        if abs(mean_v - p50_v) > 0.05:
            entry["mean"] = mean_v
        if sfns[lo] or sfns[hi - 1]:
            entry["sfn"] = f"{sfns[lo] or ''}~{sfns[hi - 1] or ''}".strip("~")
        if prev_p50 is not None:
            entry["delta"] = round(p50_v - prev_p50, 3)
        return entry

    if n < 8 or max_segments <= 1:
        return [_pack_seg(1, 0, n, None)]

    # O(n) 前缀和加速任意区间 SSE 计算
    ps = [0.0] * (n + 1)
    ps2 = [0.0] * (n + 1)
    for i, v in enumerate(vals):
        ps[i + 1] = ps[i] + v
        ps2[i + 1] = ps2[i] + v * v

    def _seg_sse(lo: int, hi: int) -> float:
        cnt = hi - lo
        if cnt <= 1:
            return 0.0
        s = ps[hi] - ps[lo]
        s2 = ps2[hi] - ps2[lo]
        return max(0.0, s2 - (s * s) / cnt)

    total_sse = _seg_sse(0, n)
    global_std = math.sqrt(total_sse / n) if n > 0 else 0.0
    if global_std < 1e-6:
        return [_pack_seg(1, 0, n, None)]

    min_seg = max(4, n // 12)
    min_jump = max(0.5, 0.35 * global_std)
    segments: list[tuple[int, int]] = [(0, n)]

    while len(segments) < max_segments:
        best_gain = 0.0
        best_choice: tuple[int, int] | None = None
        for s_idx, (lo, hi) in enumerate(segments):
            if hi - lo < 2 * min_seg:
                continue
            parent_sse = _seg_sse(lo, hi)
            if parent_sse <= 1e-9:
                continue
            # 大序列采用步长采样候选切分点（最多评估 ~200 个切分点，<0.3ms）
            step = max(1, (hi - lo - 2 * min_seg) // 200)
            for k in range(lo + min_seg, hi - min_seg + 1, step):
                gain = parent_sse - (_seg_sse(lo, k) + _seg_sse(k, hi))
                if gain <= best_gain:
                    continue
                if gain / parent_sse < 0.20:
                    continue
                m_left = (ps[k] - ps[lo]) / (k - lo)
                m_right = (ps[hi] - ps[k]) / (hi - k)
                if abs(m_right - m_left) < min_jump:
                    continue
                best_gain = gain
                best_choice = (s_idx, k)
        if best_choice is None:
            break
        s_idx, split_k = best_choice
        lo, hi = segments[s_idx]
        segments[s_idx : s_idx + 1] = [(lo, split_k), (split_k, hi)]

    out: list[dict[str, Any]] = []
    prev_p50: float | None = None
    for idx, (lo, hi) in enumerate(segments, start=1):
        seg_d = _pack_seg(idx, lo, hi, prev_p50)
        prev_p50 = float(seg_d["p50"])
        out.append(seg_d)
    return out


def _build_regime_digest(
    rows: list[dict[str, Any]],
    *,
    x_col: str,
    y_cols: list[str],
    facet_col: str | None = None,
    dual_panel_metrics: Any | None = None,
    catalog: Any | None = None,
    max_series: int = 6,
    max_regimes: int = 4,
) -> dict[str, Any]:
    """Channel B：构建紧凑体制分段认知摘要（严格 <400 Tokens，原生整秒 HH:MM:SS + SFN/Slot，绝不拼假 .mmm）。"""
    if not rows:
        return {"series_count": 0, "series": [], "summary_line": ""}

    target_y_cols: list[str] = list(y_cols)
    dp_norm = _normalize_dual_panel_metrics(
        dual_panel_metrics,
        default_facet_col=facet_col,
        primary_y_cols=y_cols,
    )
    if dp_norm:
        seen_yc: set[str] = {c.lower() for c in target_y_cols}
        for pc in dp_norm:
            for c in pc["y_cols"]:
                if c.lower() not in seen_yc:
                    seen_yc.add(c.lower())
                    target_y_cols.append(c)

    if not target_y_cols:
        return {"series_count": 0, "series": [], "summary_line": ""}

    def _row_val(r: dict[str, Any], col: str) -> Any:
        if col in r:
            return r[col]
        cl = col.lower()
        for k, v in r.items():
            if str(k).lower() == cl:
                return v
        return None

    def _fmt_coord(t_hms: str, sfn_s: str | None) -> str:
        if t_hms and sfn_s:
            return f"{t_hms} ({sfn_s})"
        return t_hms or (sfn_s or "")

    use_facet = bool(facet_col and any(_row_val(r, facet_col) is not None for r in rows[:50]))
    grouped: dict[str, list[dict[str, Any]]] = {}
    if use_facet and facet_col:
        for r in rows:
            fv = _row_val(r, facet_col)
            gk = str(fv).strip() if fv is not None and str(fv).strip() else "未分组"
            grouped.setdefault(gk, []).append(r)
        group_keys = sorted(grouped.keys())
    else:
        grouped["__all__"] = rows
        group_keys = ["__all__"]

    est_series = len(group_keys) * len(target_y_cols)
    # W3-C2: 多分面多流图 (如 4 resource × 4 stream = 16 序列) 绝不把 eff_max_regimes 压成 1，
    # 必须保持 >= 2 才能做阶跃检测，并扫描全部序列的 step_alerts 后再截断 series_digests 至 max_series。
    eff_max_regimes = max(2, max_regimes if est_series <= 2 else 2)
    scan_series_cap = max(max_series, 64)

    all_scanned: list[tuple[bool, float, dict[str, Any], str]] = []
    step_alert_items: list[tuple[float, str]] = []
    scanned_cnt = 0

    for gk in group_keys:
        g_rows = grouped[gk]
        for yc in target_y_cols:
            if scanned_cnt >= scan_series_cap:
                break
            vals: list[float] = []
            times: list[str] = []
            sfns: list[str | None] = []
            for r in g_rows:
                raw_y = _row_val(r, yc)
                if raw_y is None or isinstance(raw_y, bool):
                    continue
                try:
                    fv = float(raw_y)
                except (TypeError, ValueError):
                    continue
                if not math.isfinite(fv):
                    continue
                t_hms, sfn_s = _extract_native_time_coord(r, x_col)
                vals.append(fv)
                times.append(t_hms)
                sfns.append(sfn_s)
            if not vals:
                continue
            scanned_cnt += 1

            is_dbm = is_linear_power_field(yc)
            if not is_dbm and catalog is not None and hasattr(catalog, "get_field_unit"):
                try:
                    u_str = str(catalog.get_field_unit(yc, "l1_srs") or "").strip().lower()
                    if u_str == "dbm":
                        is_dbm = True
                except Exception:
                    pass

            p50_v = round(_quantile_p50(vals), 3)
            mean_raw = _linear_dbm_mean_safe(vals) if is_dbm else (sum(vals) / len(vals))
            mean_v = round(mean_raw, 3) if mean_raw is not None else p50_v

            min_i = 0
            max_i = 0
            for idx, v in enumerate(vals):
                if v < vals[min_i]:
                    min_i = idx
                if v > vals[max_i]:
                    max_i = idx

            regimes = _segment_piecewise_regimes(vals, times, sfns, max_segments=eff_max_regimes, is_dbm=is_dbm)
            s_label = (f"{gk}·{yc}" if len(target_y_cols) > 1 else gk) if use_facet else yc

            step_note = ""
            has_alert = False
            alert_mag = 0.0
            if len(regimes) >= 2:
                r0_p50 = float(regimes[0].get("p50", p50_v))
                r1_p50 = float(regimes[-1].get("p50", p50_v))
                step_delta = round(r1_p50 - r0_p50, 2)
                if abs(step_delta) >= 3.0 or (abs(step_delta) >= 1.5 and abs(step_delta) >= 0.25 * max(abs(r0_p50), 1.0)):
                    t_turn = str(regimes[-1].get("start") or "").strip() or "?"
                    step_note = f", 阶跃@{t_turn}: {round(r0_p50, 2)}->{round(r1_p50, 2)}({step_delta:+g})"
                    has_alert = True
                    alert_mag = abs(step_delta)
                    step_alert_items.append(
                        (
                            alert_mag,
                            f"{s_label}@{t_turn}({round(r0_p50, 2)}->{round(r1_p50, 2)}, delta={step_delta:+g})",
                        )
                    )

            series_entry: dict[str, Any] = {
                "series": s_label,
                "point_count": len(vals),
                "start": _fmt_coord(times[0], sfns[0]),
                "end": _fmt_coord(times[-1], sfns[-1]),
                "p50": p50_v,
                "mean": mean_v,
                "min": {"value": round(vals[min_i], 3), "time": _fmt_coord(times[min_i], sfns[min_i])},
                "max": {"value": round(vals[max_i], 3), "time": _fmt_coord(times[max_i], sfns[max_i])},
                "regimes": regimes,
            }
            if is_dbm:
                series_entry["mean_kind"] = "linear_dbm"

            span_txt = f"[{times[0]}~{times[-1]}]" if (times[0] and times[-1]) else ""
            compact_str = (
                f"{s_label}(N={len(vals)}{span_txt}, P50={p50_v}, min={round(vals[min_i], 2)}, max={round(vals[max_i], 2)}, {len(regimes)}段{step_note})"
            )
            all_scanned.append((has_alert, alert_mag, series_entry, compact_str))
        if scanned_cnt >= scan_series_cap:
            break

    # 优先保留触发阶跃警示的序列，随后保留常规序，最后截断至 max_series（同时确保 step_alerts 覆盖全部序列扫描结果）
    alerting_rows = [item for item in all_scanned if item[0]]
    normal_rows = [item for item in all_scanned if not item[0]]
    ordered_kept = (alerting_rows + normal_rows)[:max_series]

    series_digests = [item[2] for item in ordered_kept]
    compact_parts = [item[3] for item in ordered_kept[:4]]
    step_alert_items.sort(key=lambda t: -t[0])
    step_alerts = [msg for _, msg in step_alert_items[:6]]

    summary_line = "; ".join(compact_parts)
    if step_alerts:
        summary_line = (
            f"{summary_line} | ⚠️ 时序阶跃警示({'; '.join(step_alerts)})："
            "存在显著时序突变，严禁仅凭全窗分组中位数宣称平稳无漂移，请调用 anchor_anomaly_window 精确定位时刻与落差"
        )

    return sanitize_json_value(
        {
            "series_count": len(series_digests),
            "scanned_series_count": len(all_scanned),
            "series": series_digests,
            "step_alerts": step_alerts,
            "summary_line": summary_line,
        }
    )


def _build_inline_sql_claims(
    rows: list[dict[str, Any]],
    *,
    clean_sql: str,
    title: str,
    audit_row_cnt: int,
    regime_digest: dict[str, Any],
) -> dict[str, ClaimableMetric]:
    """为 inline_sql 绘图结果构建 Provenance 2.0 `sandbox_sql` Claim（小表按行、长序列按体制摘要）。"""
    claims: dict[str, ClaimableMetric] = {}
    sql_digest = clean_sql[:220]
    cm_fields = set(getattr(ClaimableMetric, "model_fields", {}).keys())
    has_prov_fields = {"provenance_kind", "sql_or_op_digest", "sample_size"}.issubset(cm_fields)

    if len(rows) <= _AUTO_CLAIM_MAX_ROWS:
        sql_is_agg = _is_aggregated_sql(clean_sql)
        for i, row in enumerate(rows):
            if not isinstance(row, dict):
                continue
            grp_lbl = ""
            for gk in ("role_arm", "rank_group", "group_label", "cell_key", "bucket", "grp"):
                if gk in row and row[gk] is not None:
                    grp_lbl = f"[{row[gk]}] "
                    break
            row_n = _extract_row_sample_size(row, len(rows), is_aggregated=sql_is_agg)
            for col_k, val in row.items():
                if isinstance(val, bool) or not isinstance(val, (int, float)):
                    continue
                col_low = str(col_k).lower()
                if col_low in _AUTO_CLAIM_SKIP_COLS_LOWER or col_low == "slotno":
                    continue
                fval = float(val)
                if not math.isfinite(fval):
                    continue
                if col_low.endswith("_pct") or "pct" in col_low:
                    unit_s = "ratio" if (isinstance(val, float) and 0.0 < abs(fval) <= 1.0) else "%"
                elif col_low.endswith("_ratio") or "ratio" in col_low or col_low.endswith("_rate"):
                    unit_s = "ratio"
                elif col_low.endswith("_cnt") or col_low.endswith("_count") or col_low in _SAMPLE_SIZE_COL_NAMES:
                    unit_s = "条"
                else:
                    unit_s = ""
                rval = round(fval, 4) if isinstance(val, float) else int(val)
                is_partial_ratio = bool(audit_row_cnt > 0 and _RATIO_COL_RE.search(col_k))
                cm_kwargs: dict[str, Any] = {
                    "metric_path": f"$.sql_rows[{i}].{col_k}",
                    "value": rval,
                    "unit": unit_s,
                    "label": f"{title} {grp_lbl}{col_k}".strip(),
                    "is_exact_ratio": is_partial_ratio,
                    "coverage_status": "partial" if is_partial_ratio else "complete",
                }
                if has_prov_fields:
                    cm_kwargs["provenance_kind"] = "sandbox_sql"
                    cm_kwargs["sql_or_op_digest"] = sql_digest
                    cm_kwargs["sample_size"] = row_n
                claims[f"$.sql_rows[{i}].{col_k}"] = ClaimableMetric(**cm_kwargs)
        return claims

    # 长序列：从 regime_digest 提炼紧凑每序列统计 Claim（全部带 provenance_kind='sandbox_sql'）
    for idx, sd in enumerate((regime_digest.get("series") or [])[:8]):
        s_name = str(sd.get("series") or f"s{idx}")
        pt_n = int(sd.get("point_count") or 0)
        for field_k, val_raw, lbl_sfx in (
            ("p50", sd.get("p50"), "P50"),
            ("mean", sd.get("mean"), "均值"),
            ("min", (sd.get("min") or {}).get("value"), "最小值"),
            ("max", (sd.get("max") or {}).get("value"), "最大值"),
        ):
            if val_raw is None or isinstance(val_raw, bool):
                continue
            try:
                fv = float(val_raw)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(fv):
                continue
            mpath = f"$.regime_digest.series[{idx}].{field_k}"
            cm_kwargs = {
                "metric_path": mpath,
                "value": round(fv, 4),
                "unit": "dBm" if sd.get("mean_kind") == "linear_dbm" else "",
                "label": f"{title} [{s_name}] {lbl_sfx}",
                "is_exact_ratio": False,
                "coverage_status": "partial" if audit_row_cnt > 0 else "complete",
            }
            if has_prov_fields:
                cm_kwargs["provenance_kind"] = "sandbox_sql"
                cm_kwargs["sql_or_op_digest"] = sql_digest
                cm_kwargs["sample_size"] = pt_n
            claims[mpath] = ClaimableMetric(**cm_kwargs)
    return claims


def _extract_crnti_handoff_markers(
    rows: list[dict[str, Any]],
    *,
    x_col: str,
    max_markers: int = 12,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int, list[int]]:
    """按数值时间轴稳定排序 rows 并委托 `detect_macro_crnti_handoffs`（300ms 宏观驻留防抖）提取真实跨 CRNTI 切换边界。"""
    if not rows:
        return rows, [], 0, []

    def _ci_get(r: dict[str, Any], col_name: str) -> Any:
        if not col_name:
            return None
        if col_name in r:
            return r[col_name]
        low = col_name.lower()
        for k, v in r.items():
            if str(k).lower() == low:
                return v
        return None

    def _as_finite_float(v: Any) -> float | None:
        if v is None or isinstance(v, bool):
            return None
        try:
            fv = float(v)
        except (TypeError, ValueError):
            return None
        return fv if math.isfinite(fv) else None

    sort_col: str | None = None
    for cand in ("ts_epoch_ms", "radio_slot", x_col):
        if cand and any(isinstance(r, dict) and _as_finite_float(_ci_get(r, cand)) is not None for r in rows[:50]):
            sort_col = cand
            break

    if sort_col is not None:
        indexed = list(enumerate(rows))
        indexed.sort(
            key=lambda item: (
                0 if (isinstance(item[1], dict) and _as_finite_float(_ci_get(item[1], sort_col)) is not None) else 1,
                _as_finite_float(_ci_get(item[1], sort_col)) or 0.0 if isinstance(item[1], dict) else 0.0,
                item[0],
            )
        )
        ordered_rows = [r for _, r in indexed]
    else:
        ordered_rows = list(rows)

    seen_crntis: set[int] = set()
    first_row_by_crnti: dict[str, dict[str, Any]] = {}
    for r in ordered_rows:
        if not isinstance(r, dict):
            continue
        raw_c = _ci_get(r, "crnti")
        if raw_c is None or isinstance(raw_c, bool):
            continue
        fc = _as_finite_float(raw_c)
        c_key = str(int(round(fc))) if fc is not None else str(raw_c).strip()
        if not c_key:
            continue
        if fc is not None:
            seen_crntis.add(int(round(fc)))
        first_row_by_crnti.setdefault(c_key, r)

    ts_key = sort_col or "ts_epoch_ms"
    eff_tol = 300 if ts_key.lower() == "ts_epoch_ms" else 0
    macro_events = detect_macro_crnti_handoffs(ordered_rows, overlap_tol_ms=eff_tol, ts_key=ts_key)

    markers: list[dict[str, Any]] = []
    for ev in macro_events[:max_markers]:
        from_c = ev.get("from_crnti")
        to_c = ev.get("to_crnti")
        ts_val = ev.get("handoff_ts_ms")
        to_row = first_row_by_crnti.get(str(to_c))
        raw_x = _ci_get(to_row, x_col) if isinstance(to_row, dict) else None
        fx = _as_finite_float(raw_x)
        x_val: Any = (
            ts_val
            if (x_col and x_col.lower() == ts_key.lower() and ts_val is not None)
            else (fx if fx is not None else (raw_x if raw_x is not None else ts_val))
        )
        ts_ms = (
            float(ts_val)
            if (ts_key.lower() == "ts_epoch_ms" and ts_val is not None)
            else (_as_finite_float(_ci_get(to_row, "ts_epoch_ms")) if isinstance(to_row, dict) else None)
        )
        markers.append(
            {
                "from_crnti": from_c,
                "to_crnti": to_c,
                "x_value": x_val,
                "ts_epoch_ms": ts_ms,
                "wall_time_hms": ev.get("handoff_wall") or None,
                "label": f"切换 CRNTI {from_c}→{to_c}",
            }
        )

    return ordered_rows, markers, len(macro_events), sorted(seen_crntis)


def _inject_crnti_handoff_marklines(
    custom_spec: dict[str, Any],
    markers: list[dict[str, Any]],
) -> None:
    """向 custom_spec['echarts_option'] 主序列注入跨 CRNTI 切换垂直虚线 markLine（保留已有 markLine.data）。"""
    if not markers or not isinstance(custom_spec, dict):
        return
    echarts_opt = custom_spec.get("echarts_option")
    if not isinstance(echarts_opt, dict):
        return
    series_list = echarts_opt.get("series")
    if not isinstance(series_list, list) or not series_list:
        return
    primary_series = next(
        (s for s in series_list if isinstance(s, dict) and str(s.get("type") or "").lower() in ("scatter", "line")),
        series_list[0] if isinstance(series_list[0], dict) else None,
    )
    if not isinstance(primary_series, dict):
        return

    new_ml_items: list[dict[str, Any]] = []
    spec_mls = list(custom_spec.get("mark_lines") or [])
    for idx_m, m in enumerate(markers[:12]):
        xv = m.get("x_value")
        if xv is None:
            continue
        color = "#38bdf8" if idx_m % 2 == 0 else "#f59e0b"
        lbl = str(m.get("label") or f"切换 CRNTI {m.get('from_crnti')}→{m.get('to_crnti')}")
        new_ml_items.append(
            {
                "xAxis": xv,
                "name": lbl,
                "lineStyle": {
                    "color": color,
                    "type": "dashed",
                    "width": 1.5,
                    "opacity": 0.85,
                },
                "label": {
                    "show": True,
                    "formatter": lbl,
                    "position": "insideEndTop",
                    "fontSize": 10,
                    "color": color,
                },
            }
        )
        if isinstance(xv, (int, float)) and not isinstance(xv, bool) and math.isfinite(float(xv)):
            spec_mls.append(
                {
                    "x_slot": float(xv),
                    "kind": "feature_toggle",
                    "label": lbl,
                    "grid_index": 0,
                }
            )

    if not new_ml_items:
        return
    existing_ml = primary_series.get("markLine")
    if isinstance(existing_ml, dict):
        existing_data = list(existing_ml.get("data") or [])
        existing_ml["data"] = existing_data + new_ml_items
        existing_ml.setdefault("silent", True)
        existing_ml.setdefault("symbol", ["none", "none"])
    else:
        primary_series["markLine"] = {
            "silent": True,
            "symbol": ["none", "none"],
            "animation": False,
            "data": new_ml_items,
        }
    custom_spec["mark_lines"] = spec_mls
    cb = custom_spec.get("children_breakdown")
    if isinstance(cb, dict):
        cb["echarts_option"] = echarts_opt


def run_emit_chart(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    chart_type: Literal["scatter", "bar", "cdf", "heatmap", "pie"],
    title: str,
    x_col: str,
    y_cols: list[str],
    source_artifact_id: str | None = None,
    inline_sql: str | None = None,
    facet_col: str | None = None,
    subtitle: str = "",
    dual_panel_metrics: Any | None = None,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    prior_artifacts: list[Any] | None = None,
    scs_khz: int | None = None,
    treat_crntis_as_single_ue: bool = False,
) -> ToolArtifact:
    """BesaMaster v7.1 高保真数图双通道原语（`emit_chart`）。

    Channel A（DuckDB -> ECharts 保极值直出，彻底破除 50 行截断）：
    a) 若提供 `source_artifact_id`，优先提取来源产物中的 `executed_sql`/`sql`/`clean_sql` 直连只读 DuckDB
       全量拉取绘图序列（每序列独立 2,500 点配额、全局 12,000 点上限、四元组保极值降采样）；
       仅在无可执行 SQL 时回退读取来源产物 `summary_dict["rows"]` / `sample_rows`；
    b) 否则若提供 `inline_sql`，经 `safe_sql` AST 安全校验后直连只读 DuckDB 拉取全量绘图序列并继承
       `sandbox_sql` Provenance 2.0 断言；
    c) 支持 `y_cols` 多流向量通配符（如 `"instBfSinrGain[*]"`）自动展开与可选 `dual_panel_metrics` 上下双面板联动；

    Channel B（Tool -> LLM 紧凑体制分段摘要 `<400 Tokens`）：
    - 在 `summary_dict["regime_digest"]` 附带每序列点数、原生整秒 `wall_time_hms` + `SFN/Slot`、P50/线性均值/极值
      及 1~4 段自动切分体制摘要。
    """
    t0 = time.perf_counter()
    ct_norm = str(chart_type or "").strip().lower()
    req_ct = ChartType(ct_norm)
    y_cols_input = [str(c).strip() for c in (y_cols or []) if str(c or "").strip()]
    ds_list = list(dataset_ids or [])
    single_ue_stitch = bool(treat_crntis_as_single_ue)

    rows: list[dict[str, Any]] = []
    limitations: list[str] = []
    inherited_claims: dict[str, ClaimableMetric] = {}
    eff_source_id: str | None = str(source_artifact_id).strip() if source_artifact_id else None
    source_mode = "empty"
    inherited_coverage: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"
    executed_sql_clean: str | None = None
    audit_row_cnt = 0
    active_vector_dims: dict[str, int] = {}
    sql_available_cols: list[str] = []

    if eff_source_id:
        source_mode = "source_artifact"
        src_art = _locate_source_artifact(rt, eff_source_id, prior_artifacts=prior_artifacts)
        if src_art is None:
            limitations.append(f"未找到指定来源产物 '{eff_source_id}'，已生成空数据诊断占位图。")
        else:
            src_sql = _extract_sql_from_artifact(src_art)
            if src_sql and ds_list and getattr(rt, "db", None) is not None:
                try:
                    rows, executed_sql_clean, audit_row_cnt, active_vector_dims, sql_available_cols = (
                        _execute_chart_sql_direct(
                            rt,
                            dataset_ids=ds_list,
                            sql=src_sql,
                            mounts=mounts,
                            scope=scope,
                            enrich_csv_time=(ct_norm == "scatter"),
                        )
                    )
                    source_mode = "source_artifact_sql"
                except Exception:
                    rows = _extract_rows_from_artifact(src_art, x_col=x_col, y_cols=y_cols_input)
            else:
                rows = _extract_rows_from_artifact(src_art, x_col=x_col, y_cols=y_cols_input)

            if not rows:
                limitations.append(f"来源产物 '{eff_source_id}' 未包含可绘制的行数据，已生成空数据诊断占位图。")
            src_cov = (
                src_art.get("coverage_status")
                if isinstance(src_art, dict)
                else getattr(src_art, "coverage_status", None)
            )
            if src_cov in ("complete", "partial", "assumed_complete", "unknown"):
                inherited_coverage = src_cov
            elif audit_row_cnt > 0:
                inherited_coverage = "partial"
    elif inline_sql and str(inline_sql).strip():
        source_mode = "inline_sql"
        rows, executed_sql_clean, audit_row_cnt, active_vector_dims, sql_available_cols = _execute_chart_sql_direct(
            rt,
            dataset_ids=ds_list,
            sql=str(inline_sql),
            mounts=mounts,
            scope=scope,
            enrich_csv_time=(ct_norm == "scatter"),
        )
        if audit_row_cnt > 0:
            inherited_coverage = "partial"
            limitations.append(
                f"检测到 v_audit_rows 存在 {audit_row_cnt} 条流控截断或结构异常行，图表标注 coverage_status='partial'。"
            )
        if not rows:
            limitations.append("inline_sql 查询返回 0 行结果，已生成空数据诊断占位图。")
    else:
        limitations.append("未提供 source_artifact_id 或 inline_sql 数据源，已生成空数据诊断占位图。")

    # 结合查询结果列与会话活跃向量维数展开多流通配符（如 instBfSinrGain[*] -> [0..3]）
    row_cols_for_expand: list[str] = list(sql_available_cols)
    seen_ec: set[str] = {c.lower() for c in row_cols_for_expand}
    for r in rows[:20]:
        if isinstance(r, dict):
            for rk in r.keys():
                ks = str(rk)
                if ks.lower() not in seen_ec:
                    seen_ec.add(ks.lower())
                    row_cols_for_expand.append(ks)
    y_cols_list = expand_vector_y_cols(
        y_cols_input,
        row_cols_for_expand,
        active_vector_dims=active_vector_dims,
    )

    # D8 / L1L2_3: 绘图前强校验 y_cols ⊆ rows[0].keys()；缺列直接返回可自修结构化错误，不落盘残图
    if rows and isinstance(rows[0], dict):
        avail_cols = [str(k) for k in rows[0].keys()]
        avail_low = {c.lower() for c in avail_cols}
        req_y_check: list[str] = list(y_cols_list)
        if dual_panel_metrics:
            for p_cfg in _normalize_dual_panel_metrics(dual_panel_metrics, default_facet_col=facet_col, primary_y_cols=y_cols_list) or []:
                for pyc in expand_vector_y_cols(p_cfg.get("y_cols") or [], row_cols_for_expand, active_vector_dims=active_vector_dims):
                    if pyc.lower() not in {x.lower() for x in req_y_check}:
                        req_y_check.append(pyc)
        missing_req_y = [c for c in req_y_check if c.lower() not in avail_low]
        if missing_req_y:
            err_msg, err_summary = build_missing_ycols_error_summary(
                chart_type=req_ct.value, title=title, x_col=x_col, y_cols=y_cols_list,
                missing_y_cols=missing_req_y, available_columns=avail_cols,
                source_mode=source_mode, source_artifact_id=eff_source_id, row_count=len(rows),
            )
            return ToolArtifact(
                artifact_id=f"art_err_{uuid.uuid4().hex[:10]}", tool_name="emit_chart",
                evidence_type=CHART_TYPE_TO_EVIDENCE[req_ct], grain=DrillLevel.RECORD, coverage_status="partial",
                query_fingerprint=compute_query_fingerprint({"tool": "emit_chart_err", "missing": missing_req_y, "title": title}),
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="emit_chart", op=f"emit_{req_ct.value}_missing_y_cols", dataset_ids=ds_list,
                    metrics=missing_req_y, evidence_type=CHART_TYPE_TO_EVIDENCE[req_ct], drill_level=DrillLevel.RECORD, scope=scope,
                ),
                parquet_path=None, summary_json_path="", chart_spec_path=None, chart_html_path=None,
                sha256=hashlib.sha256(safe_json_dumps(err_summary).encode("utf-8")).hexdigest()[:16],
                row_count=len(rows), brief_highlights=err_msg, limitations=[*limitations, err_msg],
                summary_dict=err_summary, claimable_metrics={}, sample_rows=rows[:5], units={},
            )

    eff_facet_col = facet_col
    handoff_markers: list[dict[str, Any]] = []
    handoff_total_cnt = 0
    stitched_crntis: list[int] = []
    if single_ue_stitch:
        if eff_facet_col and str(eff_facet_col).strip().lower() == "crnti":
            eff_facet_col = None
        if rows:
            rows, handoff_markers, handoff_total_cnt, stitched_crntis = _extract_crnti_handoff_markers(
                rows, x_col=x_col, max_markers=12
            )

    if (
        eff_facet_col
        and rows
        and len(y_cols_list) >= 3
        and str(eff_facet_col).strip().lower() not in ("cell_key", "role_arm", "alias_label", "logiccellid")
    ):
        fc_low = str(eff_facet_col).strip().lower()
        distinct_facets: set[str] = set()
        for r in rows[:400]:
            if not isinstance(r, dict):
                continue
            fv = r.get(eff_facet_col)
            if fv is None:
                for rk, rv in r.items():
                    if str(rk).lower() == fc_low:
                        fv = rv
                        break
            if fv is not None and str(fv).strip():
                distinct_facets.add(str(fv).strip())
        if len(distinct_facets) >= 2 and len(distinct_facets) * len(y_cols_list) > 8:
            limitations.append(
                f"已自动合并冗余分面 facet_col={eff_facet_col!r}（避免 {len(distinct_facets)}×{len(y_cols_list)}={len(distinct_facets) * len(y_cols_list)} 条重叠图例），"
                f"保留 {len(y_cols_list)} 条独立向量曲线。"
            )
            eff_facet_col = None

    eff_subtitle = str(subtitle or "").strip()
    if not rows and not eff_subtitle:
        eff_subtitle = limitations[0] if limitations else "暂无可绘制数据"
    elif rows:
        # 决策4方案A：短窗口(<5s)且副标题缺少毫秒/SFN信息时，自动补全精确毫秒跨度与模1024 SFN范围
        ep_vals: list[float] = []
        sfn_vals: list[int] = []
        for _r in rows:
            if not isinstance(_r, dict):
                continue
            _ep = _r.get("ts_epoch_ms")
            if isinstance(_ep, (int, float)) and math.isfinite(float(_ep)):
                ep_vals.append(float(_ep))
            _fn = _r.get("frmNum")
            if _fn is None:
                _fn = _r.get("frmnum")
            if isinstance(_fn, (int, float)) and math.isfinite(float(_fn)):
                sfn_vals.append(int(_fn) % 1024)
        if ep_vals and (max(ep_vals) - min(ep_vals)) < 5000.0:
            _t0_dt = dt.datetime.fromtimestamp(min(ep_vals) / 1000.0, tz=dt.timezone.utc)
            _t1_dt = dt.datetime.fromtimestamp(max(ep_vals) / 1000.0, tz=dt.timezone.utc)
            _ms_span = f"{_t0_dt.strftime('%H:%M:%S')}.{int(round(min(ep_vals) % 1000)):03d}~{_t1_dt.strftime('%H:%M:%S')}.{int(round(max(ep_vals) % 1000)):03d}"
            _sfn_tag = f" · SFN {min(sfn_vals)}~{max(sfn_vals)}" if sfn_vals else ""
            if not eff_subtitle:
                eff_subtitle = f"短窗口 {_ms_span}{_sfn_tag}"
            elif "SFN" not in eff_subtitle and _sfn_tag:
                eff_subtitle = f"{eff_subtitle} · {_ms_span}{_sfn_tag}"

    eff_scs = _resolve_scs_khz(
        rt,
        ds_list,
        rows=rows,
        explicit_scs=scs_khz,
    )

    custom_spec = build_custom_chart_spec(
        rows,
        chart_type=ct_norm,  # type: ignore[arg-type]
        title=title,
        x_col=x_col,
        y_cols=y_cols_list,
        facet_col=eff_facet_col,
        subtitle=eff_subtitle,
        max_points_per_series=MAX_POINTS_PER_SERIES,
        global_max_points=GLOBAL_MAX_POINTS,
        active_vector_dims=active_vector_dims,
        dual_panel_metrics=dual_panel_metrics,
        scs_khz=eff_scs,
    )
    if single_ue_stitch and handoff_markers:
        _inject_crnti_handoff_marklines(custom_spec, handoff_markers)

    # Channel B：构建紧凑体制分段认知摘要（<400 Tokens）
    regime_digest = _build_regime_digest(
        rows,
        x_col=x_col,
        y_cols=y_cols_list,
        facet_col=eff_facet_col,
        dual_panel_metrics=dual_panel_metrics,
        catalog=getattr(rt, "catalog", None),
    )
    handoff_note = ""
    if single_ue_stitch:
        ts_list_str = ", ".join(
            f"{m.get('wall_time_hms') or m.get('x_value')}({m['from_crnti']}→{m['to_crnti']})"
            for m in handoff_markers[:6]
        )
        handoff_note = (
            f"单终端接力串联 {len(stitched_crntis)} 个 CRNTI，共 {handoff_total_cnt} 次切换"
            + (f"（参考线: {ts_list_str}）" if ts_list_str else "")
        )
        regime_digest["treat_crntis_as_single_ue"] = True
        regime_digest["crnti_handoff_count"] = handoff_total_cnt
        regime_digest["crnti_handoff_markers"] = handoff_markers
        if regime_digest.get("summary_line"):
            regime_digest["summary_line"] = f"{regime_digest['summary_line']} | {handoff_note}"
        else:
            regime_digest["summary_line"] = handoff_note

    if source_mode == "inline_sql" and executed_sql_clean and rows:
        inherited_claims = _build_inline_sql_claims(
            rows,
            clean_sql=executed_sql_clean,
            title=title,
            audit_row_cnt=audit_row_cnt,
            regime_digest=regime_digest,
        )

    eff_coverage: Literal["complete", "partial", "assumed_complete", "unknown"] = (
        "partial" if (not rows or custom_spec.get("meta", {}).get("empty")) else inherited_coverage
    )

    labels = (
        rt.get_dataset_labels(ds_list, mounts)
        if hasattr(rt, "get_dataset_labels") and callable(rt.get_dataset_labels)
        else {did: did for did in ds_list}
    )

    chart_spec_model = ChartSpec.model_validate(
        {
            **custom_spec,
            "dataset_labels": labels,
            "coverage_status": eff_coverage,
        }
    )

    meta_info = custom_spec.get("meta") if isinstance(custom_spec.get("meta"), dict) else {}
    pts_after = int(meta_info.get("points_after") or 0)
    series_cnt = int(meta_info.get("series_count") or 0)
    downsampled = bool(meta_info.get("downsampled"))
    missing_y_cols = list(meta_info.get("missing_y_cols") or [])
    rendered_y_cols = list(meta_info.get("rendered_y_cols") or [])
    empty_panels = list(meta_info.get("empty_panels") or [])
    spec_warnings = list(meta_info.get("warnings") or [])
    scale_protection_mode = meta_info.get("scale_protection_mode")

    if missing_y_cols:
        miss_lim = (
            f"请求的列 {missing_y_cols} 在查询结果中缺失或全为空，未能绘制"
            f"（已绘制列: {rendered_y_cols or []}）"
        )
        if miss_lim not in limitations:
            limitations.append(miss_lim)
    if empty_panels:
        ep_lim = f"双面板图存在空面板索引 {empty_panels}（对应指标列在数据中无有效值）"
        if ep_lim not in limitations:
            limitations.append(ep_lim)

    if not rows or meta_info.get("empty"):
        hl = f"动态图表 `{title}` ({req_ct.value}) 无有效可绘制数据（已生成诊断占位图）"
    else:
        ds_note = "，已触发四元组保极值降采样" if downsampled else ""
        dp_note = "，双面板联动" if meta_info.get("dual_panel") else ""
        miss_note = f"，⚠️ 缺失未绘制列: {', '.join(missing_y_cols)}" if missing_y_cols else ""
        digest_tail = f" | 体制摘要: {regime_digest['summary_line']}" if regime_digest.get("summary_line") else ""
        hl = (
            f"已生成动态 {req_ct.value.upper()} 图 `{title}`"
            f"（来源={source_mode}，{len(rows)} 行输入，{series_cnt} 条序列，共 {pts_after} 绘制点{dp_note}{ds_note}{miss_note}）"
            f"{digest_tail}"
        )

    rows_digest = hashlib.sha256(safe_json_dumps(rows[:50], sort_keys=True).encode("utf-8")).hexdigest()[:12]
    qfp = compute_query_fingerprint(
        {
            "tool": "emit_chart",
            "chart_type": req_ct.value,
            "ds": sorted(ds_list),
            "title": title,
            "subtitle": eff_subtitle,
            "x_col": x_col,
            "y_cols": y_cols_list,
            "facet_col": facet_col,
            "dual_panel_metrics": dual_panel_metrics,
            "source_artifact_id": eff_source_id,
            "inline_sql": inline_sql,
            "rows_digest": rows_digest,
            "row_cnt": len(rows),
            "scs_khz": eff_scs,
            "treat_crntis_as_single_ue": single_ue_stitch,
            "scope": scope.model_dump() if scope else {},
        }
    )
    final_ev = CHART_TYPE_TO_EVIDENCE[req_ct]
    sfp = compute_semantic_fingerprint(
        tool_name="emit_chart",
        op=f"emit_{req_ct.value}",
        dataset_ids=ds_list,
        metrics=[c for c in [x_col, *y_cols_list] if c],
        evidence_type=final_ev,
        drill_level=DrillLevel.RECORD,
        scope=scope,
    )

    summary_dict: dict[str, Any] = {
        "chart_mode": "custom_echarts",
        "chart_type": req_ct.value,
        "title": title,
        "subtitle": custom_spec.get("subtitle") or eff_subtitle,
        "x_col": x_col,
        "y_cols": y_cols_list,
        "rendered_y_cols": rendered_y_cols,
        "missing_y_cols": missing_y_cols,
        "empty_panels": empty_panels,
        "warnings": spec_warnings,
        "scale_protection_mode": scale_protection_mode,
        "scs_khz": eff_scs,
        "facet_col": eff_facet_col,
        "dual_panel": bool(meta_info.get("dual_panel")),
        "source_mode": source_mode,
        "source_artifact_id": eff_source_id,
        "inline_sql": inline_sql,
        "executed_sql": executed_sql_clean,
        "row_count": len(rows),
        "series_count": series_cnt,
        "points_after": pts_after,
        "downsampled": downsampled,
        "empty": bool(meta_info.get("empty")),
        "regime_digest": regime_digest,
        "chart_spec": custom_spec,
        "chart_path": None,
        "chart_spec_path": None,
    }
    if single_ue_stitch:
        summary_dict["treat_crntis_as_single_ue"] = True
        summary_dict["stitched_crntis"] = stitched_crntis
        summary_dict["crnti_handoff_markers"] = handoff_markers
        summary_dict["crnti_handoff_count"] = handoff_total_cnt

    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    # 标准 ToolRuntime 注册与持久化路径（自动渲染 chart.html + 落盘 summary.json）
    if hasattr(rt, "register_artifact") and callable(rt.register_artifact):
        art = rt.register_artifact(
            tool_name="emit_chart",
            op=f"emit_{req_ct.value}",
            evidence_type=final_ev,
            grain=DrillLevel.RECORD,
            coverage_status=eff_coverage,
            query_fingerprint=qfp,
            semantic_fingerprint=sfp,
            row_count=len(rows),
            brief_highlights=hl,
            summary_dict=summary_dict,
            claimable_metrics=inherited_claims,
            sample_rows=rows[:20],
            limitations=limitations,
            chart_spec=chart_spec_model,
            latency_ms=elapsed_ms,
        )
        # 同步 artifact_id、chart_path 与含顶层 echarts_option/meta 的 chart_spec.json
        synced_custom = dict(custom_spec)
        synced_custom["artifact_id"] = art.artifact_id
        art.summary_dict["chart_spec"] = synced_custom
        art.summary_dict["chart_path"] = art.chart_html_path
        art.summary_dict["chart_spec_path"] = art.chart_spec_path
        if "title" in getattr(type(art), "model_fields", {}) and not getattr(art, "title", ""):
            setattr(art, "title", title)

        if art.chart_spec_path:
            synced_model = chart_spec_model.model_copy(update={"artifact_id": art.artifact_id})
            _persist_merged_chart_spec_json(Path(art.chart_spec_path), synced_model, synced_custom)
        if art.summary_json_path:
            Path(art.summary_json_path).write_text(art.model_dump_json(indent=2), encoding="utf-8")
        return art

    # 轻量/Mock 运行时兜底路径（兼容仅暴露 rt.artifacts_dir 的测试替身）
    art_id = f"art_{uuid.uuid4().hex[:10]}"
    synced_custom = dict(custom_spec)
    synced_custom["artifact_id"] = art_id
    synced_model = chart_spec_model.model_copy(update={"artifact_id": art_id})

    artifacts_dir = _resolve_artifacts_dir(rt)
    chart_spec_path_str: str | None = None
    chart_html_path_str: str | None = None
    summary_path_str = ""

    if artifacts_dir is not None:
        art_dir = artifacts_dir / art_id
        art_dir.mkdir(parents=True, exist_ok=True)
        cs_path = art_dir / "chart_spec.json"
        ch_path = art_dir / "chart.html"
        sum_path = art_dir / "summary.json"
        _persist_merged_chart_spec_json(cs_path, synced_model, synced_custom)
        render_chart_html(synced_model, ch_path)
        chart_spec_path_str = str(cs_path)
        chart_html_path_str = str(ch_path)
        summary_path_str = str(sum_path)
    else:
        render_chart_html(synced_model, None)

    summary_dict["chart_spec"] = synced_custom
    summary_dict["chart_path"] = chart_html_path_str
    summary_dict["chart_spec_path"] = chart_spec_path_str
    sha = hashlib.sha256(safe_json_dumps(summary_dict).encode("utf-8")).hexdigest()[:16]

    art = ToolArtifact(
        artifact_id=art_id,
        tool_name="emit_chart",
        evidence_type=final_ev,
        grain=DrillLevel.RECORD,
        coverage_status=eff_coverage,
        query_fingerprint=qfp,
        semantic_fingerprint=sfp,
        parquet_path=None,
        summary_json_path=summary_path_str,
        chart_spec_path=chart_spec_path_str,
        chart_html_path=chart_html_path_str,
        sha256=sha,
        row_count=len(rows),
        brief_highlights=hl,
        limitations=limitations,
        summary_dict=summary_dict,
        claimable_metrics=inherited_claims,
        sample_rows=rows[:20],
        units={},
    )
    if "title" in getattr(type(art), "model_fields", {}) and not getattr(art, "title", ""):
        setattr(art, "title", title)
    if summary_path_str:
        Path(summary_path_str).write_text(art.model_dump_json(indent=2), encoding="utf-8")
    return art

