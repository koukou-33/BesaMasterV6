"""原子工具 4：render_chart（产出统一 ECharts 5 ChartSpec JSON + 离线单文件 HTML）。"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from pathlib import Path
from typing import Any, Literal

from ..data.duckdb_session import bind_primary_metric_view, open_session_duckdb
from ..data.header_norm import sql_ident
from ..reporting.chart_html import render_chart_html
from ..reporting.chart_spec import (
    build_causal_coupling_chart_spec,
    build_cdf_chart_spec,
    build_custom_chart_spec,
    build_heatmap_chart_spec,
    build_pie_or_bar_chart_spec,
    build_scatter_chart_spec,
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
)
from .drilldown_and_sql import run_safe_sql_tool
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
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    prior_artifacts: list[Any] | None = None,
) -> ToolArtifact:
    """BesaMaster v7.0-Lean 通用动态图表原语（`emit_chart`）。

    数据源解析优先级：
    a) 若提供 `source_artifact_id`，从 `prior_artifacts` / `rt.artifact_store` / `rt.load_artifact` 定位产物并提取行数据；
    b) 否则若提供 `inline_sql`，委托 `run_safe_sql_tool(...)` 在只读沙箱中执行查询，完整保留 SQL 安全防线与 Provenance 2.0 断言；
    c) 若两者均无有效行，返回优雅的空图/诊断 `ToolArtifact` 而绝不崩溃。
    """
    t0 = time.perf_counter()
    ct_norm = str(chart_type or "").strip().lower()
    req_ct = ChartType(ct_norm)
    y_cols_list = [str(c).strip() for c in (y_cols or []) if str(c or "").strip()]
    ds_list = list(dataset_ids or [])

    rows: list[dict[str, Any]] = []
    limitations: list[str] = []
    inherited_claims: dict[str, ClaimableMetric] = {}
    eff_source_id: str | None = str(source_artifact_id).strip() if source_artifact_id else None
    source_mode = "empty"
    inherited_coverage: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"

    if eff_source_id:
        source_mode = "source_artifact"
        src_art = _locate_source_artifact(rt, eff_source_id, prior_artifacts=prior_artifacts)
        if src_art is None:
            limitations.append(f"未找到指定来源产物 '{eff_source_id}'，已生成空数据诊断占位图。")
        else:
            rows = _extract_rows_from_artifact(src_art, x_col=x_col, y_cols=y_cols_list)
            if not rows:
                limitations.append(f"来源产物 '{eff_source_id}' 未包含可绘制的行数据，已生成空数据诊断占位图。")
            src_cov = (
                src_art.get("coverage_status")
                if isinstance(src_art, dict)
                else getattr(src_art, "coverage_status", None)
            )
            if src_cov in ("complete", "partial", "assumed_complete", "unknown"):
                inherited_coverage = src_cov
    elif inline_sql and str(inline_sql).strip():
        source_mode = "inline_sql"
        # 严格复用 run_safe_sql_tool，完整保留 AST 安全校验、列裁剪物化、dBm 护栏与 Provenance 2.0 Claim
        sql_art = run_safe_sql_tool(
            rt,
            dataset_ids=ds_list,
            sql=str(inline_sql),
            purpose=f"emit_chart:{title}",
            mounts=mounts,
            scope=scope,
        )
        eff_source_id = sql_art.artifact_id
        rows = _extract_rows_from_artifact(sql_art, x_col=x_col, y_cols=y_cols_list)
        if sql_art.claimable_metrics:
            inherited_claims = dict(sql_art.claimable_metrics)
        if sql_art.limitations:
            limitations.extend(sql_art.limitations)
        inherited_coverage = sql_art.coverage_status
        if not rows:
            limitations.append("inline_sql 查询返回 0 行结果，已生成空数据诊断占位图。")
    else:
        limitations.append("未提供 source_artifact_id 或 inline_sql 数据源，已生成空数据诊断占位图。")

    eff_subtitle = str(subtitle or "").strip()
    if not rows and not eff_subtitle:
        eff_subtitle = limitations[0] if limitations else "暂无可绘制数据"

    custom_spec = build_custom_chart_spec(
        rows,
        chart_type=ct_norm,  # type: ignore[arg-type]
        title=title,
        x_col=x_col,
        y_cols=y_cols_list,
        facet_col=facet_col,
        subtitle=eff_subtitle,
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

    if not rows or meta_info.get("empty"):
        hl = f"动态图表 `{title}` ({req_ct.value}) 无有效可绘制数据（已生成诊断占位图）"
    else:
        ds_note = "，已触发保极值降采样" if downsampled else ""
        hl = (
            f"已生成动态 {req_ct.value.upper()} 图 `{title}`"
            f"（来源={source_mode}，{len(rows)} 行输入，{series_cnt} 条序列，共 {pts_after} 绘制点{ds_note}）"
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
            "source_artifact_id": eff_source_id,
            "inline_sql": inline_sql,
            "rows_digest": rows_digest,
            "row_cnt": len(rows),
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
        "subtitle": eff_subtitle,
        "x_col": x_col,
        "y_cols": y_cols_list,
        "facet_col": facet_col,
        "source_mode": source_mode,
        "source_artifact_id": eff_source_id,
        "inline_sql": inline_sql,
        "row_count": len(rows),
        "series_count": series_cnt,
        "points_after": pts_after,
        "downsampled": downsampled,
        "empty": bool(meta_info.get("empty")),
        "chart_spec": custom_spec,
        "chart_path": None,
        "chart_spec_path": None,
    }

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
    if summary_path_str:
        Path(summary_path_str).write_text(art.model_dump_json(indent=2), encoding="utf-8")
    return art

