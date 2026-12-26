"""v7.2 领域标准成套诊断工作流模块（从 stat_tools.py 解耦，OPT-13）。

涵盖六大标准看家工作流 (`spf_audit`, `changepoint`, `joint_l1_l2`, `tdd_cli`, `ta_causal`, `waveform_suite`)
及其图表生成与残余 OFF 比例提取辅助函数。
"""

from __future__ import annotations

import math
import re
import time
from typing import Any, Literal

from ..data.duckdb_session import resolve_session_scs_khz
from ..data.header_norm import sql_ident
from ..data.metrics import (
    LINEAR_POWER_MAX_DBM,
    LINEAR_POWER_MIN_DBM,
    compute_activation_ratios_three_tier,
)
from ..data.waveform import scan_changepoints
from ..reporting.chart_provenance import (
    PROVENANCE_COLS,
    build_provenance_select_exprs,
    downsample_xy_with_provenance,
    extract_provenance_from_tuple,
    normalize_series_provenance,
    resolve_chart_file_map,
)
from ..reporting.chart_spec import (
    build_heatmap_chart_spec,
    build_pie_or_bar_chart_spec,
    build_scatter_chart_spec,
)
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    AnalyzeSeriesOp,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ClaimableMetric,
    ComputeStatsOp,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .analyze_series import run_analyze_series
from .compute_stats import _detect_tdd_remote_cli_decay, run_compute_stats
from .joint_analysis import run_joint_ambr_analysis
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint
from .render_chart import render_causal_coupling_chart, run_render_chart
from .stat_tools import (
    MAX_DOMAIN_WORKFLOW_CLAIMS,
    _WORKFLOW_ALIASES,
    _check_audit_row_count,
    _describe_view_cols,
    _detect_is_dbm,
    _extrema_preserving_xy_decimate,
    _get_field_unit_safe,
    _get_sentinels_set,
    _is_numeric_duckdb_type,
    _make_claim,
    _open_session_duckdb_compat,
    _pack_child_chart_refs,
    _resolve_col_name,
    _sanitize_display_unit,
    _select_top_claims,
    _view_exists,
    build_drilldown_candidate,
    build_drilldown_next_mining_leads,
    format_drilldown_highlights,
    quantile_linear,
    rf_linear_power_mean,
    validate_safe_where_fragment,
)


def _register_workflow_chart_spec(
    rt: ToolRuntime,
    *,
    spec: ChartSpec,
    dataset_ids: list[str],
    metrics: list[str],
    drill_level: DrillLevel,
    row_count: int,
    brief_highlights: str,
    scope: ScopeFilter | None,
    op: str,
    qfp_payload: dict[str, Any],
    extra_summary: dict[str, Any] | None = None,
) -> ToolArtifact:
    """将工作流内部直接构建的 ChartSpec 注册为标准 ToolArtifact（落盘 chart_spec.json + chart.html）。"""
    qfp_c = compute_query_fingerprint(qfp_payload)
    if (cached := rt.get_cached(qfp_c)) is not None:
        return cached
    final_ev = CHART_TYPE_TO_EVIDENCE[spec.chart_type]
    sd = {
        "chart_type": spec.chart_type.value,
        "metric": metrics[0] if metrics else "",
        "series_count": len(spec.series),
        "mark_lines_count": len(spec.mark_lines),
        "title": spec.title,
        **(extra_summary or {}),
    }
    return rt.register_artifact(
        tool_name="render_chart",
        op=op,
        evidence_type=final_ev,
        grain=drill_level,
        coverage_status=spec.coverage_status,
        query_fingerprint=qfp_c,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op=op,
            dataset_ids=dataset_ids,
            metrics=metrics,
            evidence_type=final_ev,
            drill_level=drill_level,
            scope=scope,
        ),
        row_count=row_count,
        brief_highlights=brief_highlights,
        summary_dict=sd,
        chart_spec=spec,
        latency_ms=0.0,
    )


def _check_spf_core_columns(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    flag_field: str,
    where_sql: str,
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
) -> dict[str, Any]:
    """REG-P1-04 缺列/全空护栏：检查 SPF 核心列（codeUsrSpfFlag / srsSpfSwitch）是否存在且有非空观测值。"""
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        has_l1 = _view_exists(con, "v_l1_srs_valid")
        if not has_l1:
            return {
                "has_l1": False,
                "spf_columns_available": False,
                "flag_col_present": False,
                "flag_non_null_cnt": 0,
                "switch_col_present": False,
                "switch_non_null_cnt": 0,
                "scanned_rows": 0,
                "missing_spf_columns": [flag_field, "srsSpfSwitch"],
            }
        avail = set(_describe_view_cols(con, "v_l1_srs_valid").keys())
        tot_row = con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE ({where_sql})").fetchone()
        scanned_rows = int(tot_row[0] or 0) if tot_row else 0

        flag_present = flag_field in avail
        flag_non_null = 0
        if flag_present:
            r_f = con.execute(
                f"SELECT COUNT({sql_ident(flag_field)}) FROM v_l1_srs_valid WHERE ({where_sql})"
            ).fetchone()
            flag_non_null = int(r_f[0] or 0) if r_f else 0

        sw_present = "srsSpfSwitch" in avail
        sw_non_null = 0
        if sw_present:
            r_s = con.execute(
                f'SELECT COUNT("srsSpfSwitch") FROM v_l1_srs_valid WHERE ({where_sql})'
            ).fetchone()
            sw_non_null = int(r_s[0] or 0) if r_s else 0

        missing_cols: list[str] = []
        if not flag_present or flag_non_null == 0:
            missing_cols.append(flag_field)
        if not sw_present or sw_non_null == 0:
            missing_cols.append("srsSpfSwitch")

        # 只要核心生效状态列（codeUsrSpfFlag）缺失或 100% NULL，即无法计算 SPF 生效率
        available = bool(flag_present and flag_non_null > 0)
        return {
            "has_l1": True,
            "spf_columns_available": available,
            "flag_col_present": flag_present,
            "flag_non_null_cnt": flag_non_null,
            "switch_col_present": sw_present,
            "switch_non_null_cnt": sw_non_null,
            "scanned_rows": scanned_rows,
            "missing_spf_columns": missing_cols,
        }


def _apply_where_to_scope_best_effort(
    scope: ScopeFilter | None,
    clean_where: str,
) -> tuple[ScopeFilter | None, list[str] | None]:
    """将 where_sql 中常见的 cell_key / crnti / ambr 过滤条件平滑映射到 ScopeFilter 与 target_ambrs。"""
    if not clean_where or clean_where.strip().upper() in ("TRUE", "1=1"):
        return scope, None
    eff_scope = scope.model_copy(deep=True) if scope is not None else ScopeFilter()
    touched = False
    target_ambrs: list[str] | None = None

    m_cell = re.findall(r"\bcell_key\s*=\s*'([^']+)'", clean_where, re.IGNORECASE)
    if m_cell:
        eff_scope.cell_keys = list(dict.fromkeys([*(eff_scope.cell_keys or []), *m_cell]))
        touched = True

    m_crnti = re.findall(r"\bcrnti\s*=\s*(\d+)", clean_where, re.IGNORECASE)
    if m_crnti:
        eff_scope.crntis = list(dict.fromkeys([*(eff_scope.crntis or []), *(int(x) for x in m_crnti)]))
        touched = True

    m_ambr = re.findall(r"\bambr\s*=\s*'([^']+)'", clean_where, re.IGNORECASE)
    if m_ambr:
        target_ambrs = list(dict.fromkeys(m_ambr))

    return (eff_scope if touched else scope), target_ambrs


def _detect_unpushed_where_predicates(clean_where: str) -> str | None:
    """检测 where_sql 中无法映射到 ScopeFilter/target_ambrs (cell_key/crnti/ambr 等值) 的残余谓词。"""
    raw = str(clean_where or "").strip()
    if not raw or raw.upper() in ("TRUE", "1=1", "1 = 1"):
        return None
    if re.search(r"\bOR\b", raw, re.IGNORECASE):
        return raw
    rem = re.sub(r"\bcell_key\s*=\s*'[^']*'", " ", raw, flags=re.IGNORECASE)
    rem = re.sub(r"\bcrnti\s*=\s*\d+", " ", rem, flags=re.IGNORECASE)
    rem = re.sub(r"\bambr\s*=\s*'[^']*'", " ", rem, flags=re.IGNORECASE)
    rem = re.sub(r"\b(?:AND|TRUE)\b", " ", rem, flags=re.IGNORECASE)
    rem = re.sub(r"\b1\s*=\s*1\b", " ", rem)
    rem = re.sub(r"[\s()]+", " ", rem).strip()
    return rem if rem else None




def _build_spf_charts_from_activation(
    rt: ToolRuntime,
    *,
    activation_per_ds: dict[str, Any],
    flag_field: str,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    where_sql: str,
    cov_status: str,
) -> list[ToolArtifact]:
    """从自定义 where_sql 切片下的 SPF 统计结果构建 2 张原生图表（生效状态饼图 + 5 条件 OFF 漏斗柱状图）。"""
    labels = rt.get_dataset_labels(dataset_ids, mounts)
    on_c = off_c = null_c = other_c = dtx_c = 0
    off_tot = 0
    reason_accum: dict[str, dict[str, Any]] = {}
    res_off_sum = 0
    unk_off_sum = 0

    for ar in (activation_per_ds or {}).values():
        if not isinstance(ar, dict):
            continue
        fn = ar.get("funnel") or {}
        on_c += int(fn.get("flag_on_cnt") or 0)
        off_c += int(fn.get("flag_off_cnt") or 0)
        null_c += int(fn.get("flag_null_cnt") or 0)
        other_c += int(fn.get("flag_other_cnt") or 0)
        dtx_c += int(fn.get("dtx_excluded_rows") or 0)
        ob = ar.get("off_breakdown") or {}
        off_tot += int(ob.get("off_total") or 0)
        res_off_sum += int(ob.get("residual_off_cnt") or 0)
        unk_off_sum += int(ob.get("unfilled_off_unknown_cnt") or 0)
        for r_item in ob.get("reasons") or []:
            if not r_item.get("available"):
                continue
            cid = str(r_item.get("condition_id") or r_item.get("short_label") or "")
            if cid not in reason_accum:
                reason_accum[cid] = {"name": str(r_item.get("short_label") or cid), "value": 0}
            reason_accum[cid]["value"] += int(r_item.get("cnt") or 0)

    pie_cats: list[dict[str, Any]] = []
    for lbl, cnt in (
        ("生效 (ON=1)", on_c),
        ("未生效 (OFF=0)", off_c),
        ("标志位为空 (NULL)", null_c),
        ("DTX 排除 (resourceDtxStatus≠0)", dtx_c),
        ("其他异常值", other_c),
    ):
        if cnt > 0:
            pie_cats.append({"name": lbl, "value": cnt})
    pie_tot = sum(int(c["value"]) for c in pie_cats)
    if pie_tot > 0:
        for c in pie_cats:
            c["pct"] = round(int(c["value"]) / pie_tot * 100.0, 2)

    pie_spec = build_pie_or_bar_chart_spec(
        artifact_id="pending",
        title=f"{flag_field} (SPF 生效状态) 构成统计",
        categories=pie_cats,
        dataset_labels=labels,
        drill_level=DrillLevel.RECORD,
        mutually_exclusive=True,
        force_bar=False,
        coverage_status=cov_status,
    )
    pie_art = _register_workflow_chart_spec(
        rt,
        spec=pie_spec,
        dataset_ids=dataset_ids,
        metrics=[flag_field],
        drill_level=DrillLevel.RECORD,
        row_count=pie_tot,
        brief_highlights=f"已生成 {flag_field} SPF 生效状态环形图（where={where_sql}，样本={pie_tot}）",
        scope=scope,
        op="spf_pie",
        qfp_payload={"tool": "wf_chart", "wf": "spf_pie", "ds": sorted(dataset_ids), "where": where_sql, "flag": flag_field},
    )

    bar_cats: list[dict[str, Any]] = []
    for item in reason_accum.values():
        v = int(item["value"])
        bar_cats.append(
            {
                "name": item["name"],
                "value": v,
                "pct": round((v / off_tot) * 100.0, 2) if off_tot > 0 else 0.0,
            }
        )
    if res_off_sum > 0:
        bar_cats.append(
            {
                "name": "残余待查 (5条件全满足)",
                "value": res_off_sum,
                "pct": round((res_off_sum / off_tot) * 100.0, 2) if off_tot > 0 else 0.0,
            }
        )
    if unk_off_sum > 0:
        bar_cats.append(
            {
                "name": "条件列缺失/为空未明",
                "value": unk_off_sum,
                "pct": round((unk_off_sum / off_tot) * 100.0, 2) if off_tot > 0 else 0.0,
            }
        )
    bar_spec = build_pie_or_bar_chart_spec(
        artifact_id="pending",
        title=f"SPF 未生效原因非互斥拆解（OFF 总计 {off_tot} 条）",
        categories=bar_cats,
        dataset_labels=labels,
        drill_level=DrillLevel.RECORD,
        mutually_exclusive=False,
        force_bar=True,
        coverage_status=cov_status,
    )
    bar_art = _register_workflow_chart_spec(
        rt,
        spec=bar_spec,
        dataset_ids=dataset_ids,
        metrics=[flag_field],
        drill_level=DrillLevel.RECORD,
        row_count=off_tot,
        brief_highlights=f"已生成 SPF 未生效 5 条件漏斗柱状图（where={where_sql}，OFF={off_tot}）",
        scope=scope,
        op="spf_off_funnel_bar",
        qfp_payload={"tool": "wf_chart", "wf": "spf_bar", "ds": sorted(dataset_ids), "where": where_sql, "flag": flag_field},
    )
    return [pie_art, bar_art]


def _extract_spf_residual_metrics(activation_per_ds: dict[str, Any]) -> tuple[float, float, float | None, float | None]:
    """从 activation_ratio 结果提取 (residual_off_ratio, residual_of_eval_ratio, sounding_round_on_ratio, record_on_ratio)。"""
    res_off_sum = 0
    off_tot_sum = 0
    eval_tot_sum = 0
    rnd_on = 0
    rnd_tot = 0
    rec_on = 0
    rec_tot = 0
    for ar in (activation_per_ds or {}).values():
        if not isinstance(ar, dict) or not ar.get("available"):
            continue
        ob = ar.get("off_breakdown") or {}
        res_off_sum += int(ob.get("residual_off_cnt") or 0)
        off_tot_sum += int(ob.get("off_total") or 0)
        fn = ar.get("funnel") or {}
        eval_tot_sum += int(fn.get("evaluated_rows") or 0)
        rnd = ar.get("sounding_round") or {}
        rnd_on += int(rnd.get("on_cnt") or 0)
        rnd_tot += int(rnd.get("total") or 0)
        rec = ar.get("record") or {}
        rec_on += int(rec.get("on_cnt") or 0)
        rec_tot += int(rec.get("total") or 0)

    residual_off_ratio = min(1.0, max(0.0, res_off_sum / float(off_tot_sum))) if off_tot_sum > 0 else 0.0
    residual_eval_ratio = min(1.0, max(0.0, res_off_sum / float(eval_tot_sum))) if eval_tot_sum > 0 else 0.0
    sr_on_ratio = round(rnd_on / float(rnd_tot), 6) if rnd_tot > 0 else None
    rc_on_ratio = round(rec_on / float(rec_tot), 6) if rec_tot > 0 else None
    return round(residual_off_ratio, 6), round(residual_eval_ratio, 6), sr_on_ratio, rc_on_ratio


def _run_single_ue_stitched_anchor(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    metric_col: str,
    where_sql: str,
    view: str | None,
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    params: dict[str, Any],
) -> ToolArtifact:
    """OPT-16: 以全局 ts_epoch_ms 串联单物理终端时间轴执行变点与跨 CRNTI 切换边界跳变检测。"""
    from .anchor_detector import exec_anchor_anomaly_window

    sub_params: dict[str, Any] = {
        "metric_col": metric_col,
        "treat_crntis_as_single_ue": True,
    }
    if view:
        sub_params["view"] = str(view).strip().lower()
    if where_sql and where_sql.strip().upper() not in ("TRUE", "1=1"):
        sub_params["where_sql"] = where_sql.strip()
    for opt_k in ("direction", "min_segment_rows"):
        if opt_k in params and params[opt_k] is not None:
            sub_params[opt_k] = params[opt_k]
    sub_qfp = compute_query_fingerprint(
        {
            "tool": "stat_tool",
            "op": "anchor_anomaly_window",
            "ds": sorted(dataset_ids),
            "params": sub_params,
            "scope": scope.model_dump() if scope else {},
            "treat_crntis_as_single_ue": True,
        }
    )
    if (cached := rt.get_cached(sub_qfp)) is not None:
        return cached
    return exec_anchor_anomaly_window(
        rt,
        dataset_ids=dataset_ids,
        params=sub_params,
        mounts=mounts,
        scope=scope,
        qfp=sub_qfp,
        digest=sub_qfp[:10],
        t0=time.perf_counter(),
        treat_crntis_as_single_ue=True,
    )


def _exec_domain_workflow(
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
    raw_wf = str(params.get("workflow") or params.get("workflow_id") or "").strip().lower()
    workflow = _WORKFLOW_ALIASES.get(raw_wf)
    if not workflow:
        raise ValueError(
            f"未知 domain_workflow: {raw_wf!r}（支持: spf_audit, changepoint, joint_l1_l2, tdd_cli, ta_causal, waveform_suite）"
        )

    where_raw = params.get("where_sql")
    is_custom_where = bool(where_raw and str(where_raw).strip().upper() not in ("TRUE", "1=1"))
    clean_where = validate_safe_where_fragment(str(where_raw), view="v_l1_srs_valid") if where_raw else "TRUE"
    treat_crntis_as_single_ue = bool(params.get("treat_crntis_as_single_ue", False))

    if workflow == "spf_audit":
        flag_field = str(params.get("flag_field") or "codeUsrSpfFlag")

        # REG-P1-04：前置检查 SPF 核心状态列是否存在且非全空（严禁缺列/全 NULL 误报 0% 或“主开关关闭/SINR不达标”）
        spf_col_check = _check_spf_core_columns(
            rt,
            dataset_ids=dataset_ids,
            flag_field=flag_field,
            where_sql=clean_where,
            mounts=mounts,
            scope=scope,
        )
        if not spf_col_check["spf_columns_available"]:
            boundary_note = "当前日志未采集/未携带 SPF 核心状态列，无法计算生效率"
            scanned_n = int(spf_col_check.get("scanned_rows") or 0)
            missing_cols = list(spf_col_check.get("missing_spf_columns") or [flag_field, "srsSpfSwitch"])
            claims_missing: dict[str, ClaimableMetric] = {
                "$.scanned_rows": _make_claim(
                    path="$.scanned_rows",
                    value=scanned_n,
                    unit="条",
                    label="已扫描有效 L1 SRS 记录数（缺 SPF 核心状态列）",
                    digest=digest,
                    sample_size=scanned_n,
                    coverage_status="partial",
                )
            }
            norm_summary_missing: dict[str, Any] = {
                "op": "domain_workflow",
                "workflow": "spf_audit",
                "where_sql": clean_where,
                "flag_field": flag_field,
                "spf_columns_available": False,
                "missing_spf_columns": missing_cols,
                "flag_col_present": bool(spf_col_check.get("flag_col_present")),
                "flag_non_null_cnt": int(spf_col_check.get("flag_non_null_cnt") or 0),
                "switch_col_present": bool(spf_col_check.get("switch_col_present")),
                "switch_non_null_cnt": int(spf_col_check.get("switch_non_null_cnt") or 0),
                "scanned_rows": scanned_n,
                "boundary_note": boundary_note,
                "sounding_round_on_ratio": None,
                "record_on_ratio": None,
                "residual_off_ratio": None,
                "residual_off_of_evaluated_ratio": None,
                "child_chart_refs": [],
                "child_chart_artifact_ids": [],
                "chart_artifact_ids": [],
            }
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:spf_audit",
                evidence_type=EvidenceType.ACTIVATION_RATIO,
                grain=DrillLevel.SOUNDING_ROUND,
                coverage_status="partial",
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:spf_audit",
                    dataset_ids=dataset_ids,
                    metrics=[flag_field],
                    evidence_type=EvidenceType.ACTIVATION_RATIO,
                    drill_level=DrillLevel.SOUNDING_ROUND,
                    scope=scope,
                ),
                row_count=scanned_n,
                brief_highlights=(
                    f"{boundary_note}（缺失/全空列: {', '.join(missing_cols)}，共扫描 {scanned_n} 条记录；"
                    "严禁据此推断 0% 生效、主开关关闭或 SINR 不达标）"
                ),
                summary_dict=norm_summary_missing,
                claimable_metrics=claims_missing,
                limitations=[
                    f"{boundary_note}（缺失/全空列: {', '.join(missing_cols)}）。"
                    "严禁将缺列或全 NULL 误判为 0% 生效、主开关关闭或 SINR 不达标。"
                ],
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        if not is_custom_where:
            delegated = run_compute_stats(
                rt,
                op=ComputeStatsOp.ACTIVATION_RATIO,
                dataset_ids=dataset_ids,
                flag_field=flag_field,
                mounts=mounts,
                scope=scope,
            )
            act_map = delegated.summary_dict.get("activation") or {}
            res_ratio, res_eval_ratio, sr_on, rc_on = _extract_spf_residual_metrics(act_map)

            # REG-P1-01：无损产出 SPF 生效状态饼图 + 5 条件 OFF 漏斗柱状图 (>=2 张原生 ChartSpec)
            spf_chart_arts: list[ToolArtifact] = []
            try:
                spf_chart_arts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.PIE,
                        dataset_ids=dataset_ids,
                        metric=flag_field,
                        category_field=flag_field,
                        drill_level=DrillLevel.RECORD,
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            try:
                spf_chart_arts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.BAR,
                        dataset_ids=dataset_ids,
                        metric=flag_field,
                        category_field="spf_off_reasons",
                        mutually_exclusive=False,
                        drill_level=DrillLevel.RECORD,
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            child_refs, child_ids = _pack_child_chart_refs(spf_chart_arts)

            # 补充 spfModelType (0=3D, 1=4D, 仅在 codeUsrSpfFlag=1 生效态下有效) 占比统计，1 步完整回答 W3-A2
            m34_summary: dict[str, Any] = {}
            m34_hl = ""
            try:
                sent_m = rt.catalog.get_sentinels_map("l1_srs")
                with _open_session_duckdb_compat(
                    rt,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    catalog_sentinels=sent_m,
                ) as (con_m, _meta_m):
                    cols_m = _describe_view_cols(con_m, "v_l1_srs_valid")
                    if "spfModelType" in cols_m and flag_field in cols_m:
                        fq = sql_ident(flag_field)
                        row_m = con_m.execute(
                            f"""
                            SELECT
                                COUNT(*) AS total_n,
                                COUNT(*) FILTER (WHERE TRY_CAST({fq} AS INTEGER) = 1) AS on_n,
                                COUNT(*) FILTER (WHERE TRY_CAST({fq} AS INTEGER) = 1 AND TRY_CAST(spfModelType AS INTEGER) = 0) AS cnt_3d,
                                COUNT(*) FILTER (WHERE TRY_CAST({fq} AS INTEGER) = 1 AND TRY_CAST(spfModelType AS INTEGER) = 1) AS cnt_4d
                            FROM v_l1_srs_valid
                            """
                        ).fetchone()
                        if row_m and int(row_m[0] or 0) > 0:
                            tot_n = int(row_m[0] or 0)
                            on_n = int(row_m[1] or 0)
                            c3d = int(row_m[2] or 0)
                            c4d = int(row_m[3] or 0)
                            if c3d > 0 or c4d > 0:
                                p3d_tot = round((c3d / tot_n) * 100.0, 2)
                                p4d_tot = round((c4d / tot_n) * 100.0, 2)
                                p3d_on = round((c3d / on_n) * 100.0, 2) if on_n > 0 else 0.0
                                p4d_on = round((c4d / on_n) * 100.0, 2) if on_n > 0 else 0.0
                                m34_summary = {
                                    "available": True,
                                    "total_records": tot_n,
                                    "on_records": on_n,
                                    "count_3d": c3d,
                                    "count_4d": c4d,
                                    "pct_3d_of_total": p3d_tot,
                                    "pct_4d_of_total": p4d_tot,
                                    "pct_3d_of_on": p3d_on,
                                    "pct_4d_of_on": p4d_on,
                                }
                                m34_hl = (
                                    f" | 生效模型分布(codeUsrSpfFlag=1): 3D={c3d}条(占全量{p3d_tot}%/占生效{p3d_on}%), "
                                    f"4D={c4d}条(占全量{p4d_tot}%/占生效{p4d_on}%)"
                                )
            except Exception:
                m34_summary = {}

            norm_summary = dict(delegated.summary_dict)
            norm_summary["op"] = "domain_workflow"
            norm_summary["workflow"] = "spf_audit"
            norm_summary["where_sql"] = clean_where
            norm_summary["spf_columns_available"] = True
            norm_summary["delegated_artifact_id"] = delegated.artifact_id
            norm_summary["residual_off_ratio"] = res_ratio
            norm_summary["residual_off_of_evaluated_ratio"] = res_eval_ratio
            norm_summary["sounding_round_on_ratio"] = sr_on
            norm_summary["record_on_ratio"] = rc_on
            if m34_summary:
                norm_summary["model_type_3d_4d"] = m34_summary
            norm_summary["child_chart_refs"] = child_refs
            norm_summary["child_chart_artifact_ids"] = child_ids
            norm_summary["chart_artifact_ids"] = child_ids

            norm_claims = _select_top_claims(
                delegated.claimable_metrics,
                digest=digest,
                default_sample_size=delegated.row_count,
                priority_keywords=(
                    "sounding_round.on_ratio",
                    "record.on_ratio",
                    "residual_off_cnt",
                    "residual_off_pct",
                    "explained_off_pct",
                    "sounding_round.total",
                    "sounding_round.on_cnt",
                    "record.total",
                    "flag_on_cnt",
                    "flag_off_cnt",
                    "reasons[0]",
                    "reasons[1]",
                    "reasons[2]",
                    "reasons[3]",
                    "reasons[4]",
                ),
                max_claims=max(8, MAX_DOMAIN_WORKFLOW_CLAIMS - (7 if m34_summary else 1)),
            )
            if m34_summary:
                tot_m = int(m34_summary["total_records"])
                on_m = int(m34_summary["on_records"])
                for k_c, val_c, u_c, lbl_c, ss_c in (
                    ("$.spf_model_type.count_3d", m34_summary["count_3d"], "条", "SPF 生效态 3D 模型样本数 (spfModelType=0)", tot_m),
                    ("$.spf_model_type.pct_3d_of_total", m34_summary["pct_3d_of_total"], "%", "SPF 3D 模型占全量比例", tot_m),
                    ("$.spf_model_type.pct_3d_of_on", m34_summary["pct_3d_of_on"], "%", "SPF 3D 模型占生效态比例", on_m),
                    ("$.spf_model_type.count_4d", m34_summary["count_4d"], "条", "SPF 生效态 4D 模型样本数 (spfModelType=1)", tot_m),
                    ("$.spf_model_type.pct_4d_of_total", m34_summary["pct_4d_of_total"], "%", "SPF 4D 模型占全量比例", tot_m),
                    ("$.spf_model_type.pct_4d_of_on", m34_summary["pct_4d_of_on"], "%", "SPF 4D 模型占生效态比例", on_m),
                ):
                    norm_claims[k_c] = _make_claim(
                        path=k_c,
                        value=val_c,
                        unit=u_c,
                        label=lbl_c,
                        digest=digest,
                        sample_size=ss_c,
                        coverage_status=delegated.coverage_status,
                        is_exact_ratio=(u_c == "%" and delegated.coverage_status == "partial"),
                    )
            norm_claims["$.residual_off_ratio"] = _make_claim(
                path="$.residual_off_ratio",
                value=res_ratio,
                unit="ratio",
                label="SPF 5条件全满足仍未生效残余比例 (residual_off / off_total)",
                digest=digest,
                sample_size=delegated.row_count,
                coverage_status=delegated.coverage_status,
                is_exact_ratio=(delegated.coverage_status == "partial"),
            )
            spf_dd_candidates: list[dict[str, Any]] = []
            if res_ratio > 0.05:
                spf_dd_candidates.append(
                    build_drilldown_candidate(
                        kind="residual_off_slice",
                        view="v_l1_srs_valid",
                        dimension="residual_off",
                        metric="residual_off_ratio",
                        suggested_where=f"{flag_field} = 0",
                        reason=(
                            f"SPF 满足基础门限仍未生效的残余 OFF 比例={res_ratio * 100.0:.2f}% (>5%)，"
                            "建议用 run_sql 对该残余子集按 crnti/bwpId/resourceId/伴随参数排查隐蔽阻塞因素"
                        ),
                        suggested_sql_hint=f"SELECT crnti, resourceId, COUNT(*) FROM v_l1_srs_valid WHERE {flag_field} = 0 GROUP BY 1, 2",
                    )
                )
            norm_summary["drilldown_candidates"] = spf_dd_candidates
            if spf_dd_candidates:
                norm_summary["next_mining_leads"] = build_drilldown_next_mining_leads(spf_dd_candidates, max_items=3)
            spf_dd_hl = format_drilldown_highlights(spf_dd_candidates, max_items=3)
            spf_hl_out = (
                f"{delegated.brief_highlights} | residual_off_ratio={res_ratio:.4f}{m34_hl}"
                f" | 已产出 {len(child_ids)} 张套图"
                + (f"；{spf_dd_hl}" if spf_dd_hl else "")
            )
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:spf_audit",
                evidence_type=EvidenceType.ACTIVATION_RATIO,
                grain=DrillLevel.SOUNDING_ROUND,
                coverage_status=delegated.coverage_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:spf_audit",
                    dataset_ids=dataset_ids,
                    metrics=[flag_field],
                    evidence_type=EvidenceType.ACTIVATION_RATIO,
                    drill_level=DrillLevel.SOUNDING_ROUND,
                    scope=scope,
                ),
                row_count=delegated.row_count,
                brief_highlights=spf_hl_out,
                summary_dict=norm_summary,
                claimable_metrics=norm_claims,
                limitations=list(delegated.limitations),
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        # 自定义 where_sql 切片下的零拷贝视图过滤 SPF 审计（同步产出 2 张原生图表）
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        per_ds: dict[str, Any] = {}
        claims: dict[str, ClaimableMetric] = {}
        limitations: list[str] = []
        row_count = 0
        cov_status: Literal["complete", "partial"] = "complete"
        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            if _check_audit_row_count(con, meta) > 0:
                cov_status = "partial"
            con.execute("ALTER VIEW v_l1_srs_valid RENAME TO __base_v_l1_srs_valid;")
            con.execute(
                f"CREATE TEMP VIEW v_l1_srs_valid AS SELECT * FROM __base_v_l1_srs_valid WHERE ({clean_where});"
            )
            avail = set(_describe_view_cols(con, "v_l1_srs_valid").keys())
            for did in dataset_ids:
                ar = compute_activation_ratios_three_tier(con, flag_field, dataset_id=did, available_cols=avail)
                per_ds[did] = ar
                if ar.get("available"):
                    row_count += int(ar["record"]["total"])
        res_ratio, res_eval_ratio, sr_on, rc_on = _extract_spf_residual_metrics(per_ds)
        spf_where_charts = _build_spf_charts_from_activation(
            rt,
            activation_per_ds=per_ds,
            flag_field=flag_field,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            where_sql=clean_where,
            cov_status=cov_status,
        )
        child_refs, child_ids = _pack_child_chart_refs(spf_where_charts)

        claims["$.residual_off_ratio"] = _make_claim(
            path="$.residual_off_ratio",
            value=res_ratio,
            unit="ratio",
            label="SPF 残余未生效比例 (where_sql 切片)",
            digest=digest,
            sample_size=row_count,
            coverage_status=cov_status,
            is_exact_ratio=(cov_status == "partial"),
        )
        if sr_on is not None:
            claims["$.sounding_round_on_ratio"] = _make_claim(
                path="$.sounding_round_on_ratio",
                value=sr_on,
                unit="ratio",
                label="SPF 轮发去重级生效占比 (where_sql 切片)",
                digest=digest,
                sample_size=row_count,
                coverage_status=cov_status,
                is_exact_ratio=True,
            )
        if rc_on is not None:
            claims["$.record_on_ratio"] = _make_claim(
                path="$.record_on_ratio",
                value=rc_on,
                unit="ratio",
                label="SPF 原始记录级生效占比 (where_sql 切片)",
                digest=digest,
                sample_size=row_count,
                coverage_status=cov_status,
                is_exact_ratio=True,
            )
        spf_w_dd: list[dict[str, Any]] = []
        if res_ratio > 0.05:
            spf_w_dd.append(
                build_drilldown_candidate(
                    kind="residual_off_slice",
                    view="v_l1_srs_valid",
                    dimension="residual_off",
                    metric="residual_off_ratio",
                    suggested_where=f"({clean_where}) AND ({flag_field} = 0)",
                    reason=(
                        f"where_sql 切片内满足基础门限仍未生效的残余 OFF 比例={res_ratio * 100.0:.2f}% (>5%)，"
                        "建议用 run_sql 在该残余子集按 crnti/bwpId/resourceId/伴随参数排查隐蔽阻塞因素"
                    ),
                )
            )
        norm_summary = {
            "op": "domain_workflow",
            "workflow": "spf_audit",
            "where_sql": clean_where,
            "flag_field": flag_field,
            "spf_columns_available": True,
            "activation": per_ds,
            "residual_off_ratio": res_ratio,
            "residual_off_of_evaluated_ratio": res_eval_ratio,
            "sounding_round_on_ratio": sr_on,
            "record_on_ratio": rc_on,
            "drilldown_candidates": spf_w_dd,
            "child_chart_refs": child_refs,
            "child_chart_artifact_ids": child_ids,
            "chart_artifact_ids": child_ids,
        }
        if spf_w_dd:
            norm_summary["next_mining_leads"] = build_drilldown_next_mining_leads(spf_w_dd, max_items=3)
        spf_w_dd_hl = format_drilldown_highlights(spf_w_dd, max_items=3)
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:spf_audit",
            evidence_type=EvidenceType.ACTIVATION_RATIO,
            grain=DrillLevel.SOUNDING_ROUND,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:spf_audit",
                dataset_ids=dataset_ids,
                metrics=[flag_field],
                evidence_type=EvidenceType.ACTIVATION_RATIO,
                drill_level=DrillLevel.SOUNDING_ROUND,
                scope=scope,
            ),
            row_count=row_count,
            brief_highlights=(
                f"spf_audit(where={clean_where}): N={row_count}, 轮发去重占比={sr_on}, "
                f"记录级占比={rc_on}, residual_off_ratio={res_ratio:.4f} | 已产出 {len(child_ids)} 张套图"
                + (f"；{spf_w_dd_hl}" if spf_w_dd_hl else "")
            ),
            summary_dict=norm_summary,
            claimable_metrics=claims,
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "changepoint":
        raw_m_param = (
            params.get("metrics")
            or params.get("metric")
            or params.get("metric_col")
            or params.get("column")
            or params.get("y_col")
            or params.get("target_metric")
            or params.get("metric_name")
        )
        explicit_metric_supplied = bool(raw_m_param)
        m_param = raw_m_param or "taValue"
        metrics_list = [str(x).strip() for x in m_param if str(x).strip()] if isinstance(m_param, (list, tuple)) else [str(m_param).strip()]
        if not metrics_list:
            metrics_list = ["taValue"]

        # 将 bfgain / instBfSinrGain / instBfSinrGain[*] 自动展开为数据集中真实存在的全部活跃流列 instBfSinrGain[0..K-1]
        is_bfgain_wildcard = any(
            m.lower() in ("bfgain", "instbfsinrgain", "instbfsinrgain[*]") for m in metrics_list
        )
        if is_bfgain_wildcard:
            with _open_session_duckdb_compat(rt, dataset_ids=dataset_ids, mounts=mounts) as (con, _meta):
                cols_info = con.execute("DESCRIBE v_l1_srs_valid").fetchall()
                bf_cols = sorted(
                    [str(r[0]) for r in cols_info if re.fullmatch(r"instBfSinrGain\[\d+\]", str(r[0]))],
                    key=lambda c: int(re.search(r"\[(\d+)\]", c).group(1)),  # type: ignore[union-attr]
                )
            if bf_cols:
                metrics_list = bf_cols

        if not explicit_metric_supplied:
            # 若调用方未显式传 metric 且 taValue 为常数平坦列，严禁静默输出无关的平坦 taValue 散点图误判“整体平稳无阶跃”
            try:
                with _open_session_duckdb_compat(rt, dataset_ids=dataset_ids, mounts=mounts) as (con, _meta):
                    ta_rng = con.execute(
                        "SELECT MAX(CAST(taValue AS DOUBLE)) - MIN(CAST(taValue AS DOUBLE)) FROM v_l1_srs_valid WHERE taValue IS NOT NULL"
                    ).fetchone()
                    if ta_rng and ta_rng[0] is not None and float(ta_rng[0]) <= 1e-6:
                        raise ValueError(
                            "domain_workflow(workflow='changepoint') 未指定 metric 参数且默认列 taValue 全程恒定无波动；"
                            "请显式传入目标指标参数，例如 params={'workflow': 'changepoint', 'metric': 'instBfSinrGain[*]'} "
                            "或 params={'workflow': 'changepoint', 'metric': 'usrRsrp'}。"
                        )
            except ValueError:
                raise
            except Exception:
                pass

        if treat_crntis_as_single_ue:
            req_m_single = str(raw_m_param) if (raw_m_param and not isinstance(raw_m_param, (list, tuple))) else metrics_list[0]
            anc_art = _run_single_ue_stitched_anchor(
                rt,
                dataset_ids=dataset_ids,
                metric_col=req_m_single,
                where_sql=str(where_raw or ""),
                view=params.get("view"),
                mounts=mounts,
                scope=scope,
                params=params,
            )
            anc_sd = anc_art.summary_dict if isinstance(anc_art.summary_dict, dict) else {}
            cp_regime = str(anc_sd.get("mutation_regime") or "NO_SIGNIFICANT_MUTATION")
            is_cp = cp_regime == "SINGLE_CHANGEPOINT"
            anc_dict = anc_sd.get("anchor") if isinstance(anc_sd.get("anchor"), dict) else {}
            m_best = str(anc_sd.get("metric") or metrics_list[0])
            clustered_ev = (
                [
                    {
                        "metric": m_best,
                        "t0_wall_hms": anc_dict.get("changepoint_wall_hms"),
                        "t0_ts_ms": anc_dict.get("changepoint_ts_ms"),
                        "val_before": anc_sd.get("val_before"),
                        "val_after": anc_sd.get("val_after"),
                        "delta": anc_sd.get("delta"),
                        "t0_coincides_with_crnti_handoff": bool(anc_sd.get("t0_coincides_with_crnti_handoff")),
                        "t0_handoff_transition": anc_sd.get("t0_handoff_transition"),
                    }
                ]
                if is_cp
                else []
            )
            cp_claims = dict(anc_art.claimable_metrics)
            cp_claims["$.changepoint_scan.event_cluster_count"] = _make_claim(
                path="$.changepoint_scan.event_cluster_count",
                value=len(clustered_ev),
                unit="次",
                label=f"{m_best} 单终端串联独立突变事件数",
                digest=digest,
                sample_size=anc_art.row_count,
                coverage_status=anc_art.coverage_status,
            )
            cp_claims["$.changepoint_scan.total_samples"] = _make_claim(
                path="$.changepoint_scan.total_samples",
                value=anc_art.row_count,
                unit="条",
                label=f"{m_best} 单终端串联变点扫描有效样本数",
                digest=digest,
                sample_size=anc_art.row_count,
                coverage_status=anc_art.coverage_status,
            )
            stitched_child_refs = list(anc_sd.get("child_chart_refs") or [])
            stitched_child_ids = list(anc_sd.get("child_chart_artifact_ids") or [])
            norm_summary = {
                "op": "domain_workflow",
                "workflow": "changepoint",
                "metrics": metrics_list,
                "metric": m_best,
                "where_sql": clean_where,
                "treat_crntis_as_single_ue": True,
                "stitched_crntis": list(anc_sd.get("stitched_crntis") or []),
                "crnti_handoff_events": list(anc_sd.get("crnti_handoff_events") or []),
                "t0_coincides_with_crnti_handoff": bool(anc_sd.get("t0_coincides_with_crnti_handoff")),
                "t0_handoff_transition": anc_sd.get("t0_handoff_transition"),
                "mutation_regime": cp_regime,
                "anchor": anc_dict,
                "val_before": anc_sd.get("val_before"),
                "val_after": anc_sd.get("val_after"),
                "delta": anc_sd.get("delta"),
                "cliffs_delta": anc_sd.get("cliffs_delta"),
                "shift_eval": anc_sd.get("shift_eval"),
                "changepoint_scan": {
                    "metric": m_best,
                    "event_cluster_count": len(clustered_ev),
                    "total_samples": anc_art.row_count,
                    "clustered_events": clustered_ev,
                    "treat_crntis_as_single_ue": True,
                },
                "delegated_artifact_id": anc_art.artifact_id,
                "child_chart_refs": stitched_child_refs,
                "child_chart_artifact_ids": stitched_child_ids,
                "chart_artifact_ids": stitched_child_ids,
            }
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:changepoint",
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                grain=DrillLevel.RESOURCE,
                coverage_status=anc_art.coverage_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:changepoint",
                    dataset_ids=dataset_ids,
                    metrics=metrics_list,
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    drill_level=DrillLevel.RESOURCE,
                    scope=scope,
                ),
                row_count=anc_art.row_count,
                brief_highlights=anc_art.brief_highlights,
                summary_dict=norm_summary,
                claimable_metrics=cp_claims,
                limitations=list(anc_art.limitations),
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        if not is_custom_where:
            delegated = run_analyze_series(
                rt,
                op=AnalyzeSeriesOp.CHANGEPOINT,
                dataset_ids=dataset_ids,
                metrics=metrics_list,
                mounts=mounts,
                scope=scope,
            )
            cp_charts: list[ToolArtifact] = []
            cp_scan = delegated.summary_dict.get("changepoint_scan") if isinstance(delegated.summary_dict, dict) else {}
            cp_markers = (
                cp_scan.get("clustered_events") or cp_scan.get("changepoints") or []
                if isinstance(cp_scan, dict)
                else []
            )
            try:
                if len(metrics_list) >= 2 and all(re.fullmatch(r"instBfSinrGain\[\d+\]", m) for m in metrics_list):
                    from .render_chart import run_emit_chart

                    cp_charts.append(
                        run_emit_chart(
                            rt,
                            dataset_ids=dataset_ids,
                            chart_type="scatter",
                            title="各空间流瞬时赋形增益 (instBfSinrGain[*]) 时序变化",
                            x_col="ts_epoch_ms",
                            y_cols=["instBfSinrGain[*]"],
                            facet_col="cell_key",
                            mounts=mounts,
                            scope=scope,
                        )
                    )
                else:
                    cp_charts.append(
                        run_render_chart(
                            rt,
                            chart_type=ChartType.SCATTER,
                            dataset_ids=dataset_ids,
                            metric=metrics_list[0],
                            drill_level=DrillLevel.RESOURCE,
                            changepoint_markers=cp_markers if isinstance(cp_markers, list) else None,
                            mounts=mounts,
                            scope=scope,
                        )
                    )
            except Exception:
                pass
            child_refs, child_ids = _pack_child_chart_refs(cp_charts)

            norm_summary = dict(delegated.summary_dict)
            norm_summary["op"] = "domain_workflow"
            norm_summary["workflow"] = "changepoint"
            norm_summary["metrics"] = metrics_list
            norm_summary["where_sql"] = clean_where
            norm_summary["delegated_artifact_id"] = delegated.artifact_id
            norm_summary["child_chart_refs"] = child_refs
            norm_summary["child_chart_artifact_ids"] = child_ids
            norm_summary["chart_artifact_ids"] = child_ids
            norm_claims = _select_top_claims(
                delegated.claimable_metrics,
                digest=digest,
                default_sample_size=delegated.row_count,
                priority_keywords=(
                    "event_cluster_count",
                    "sustained_step_episode_count",
                    "isolated_spike_episode_count",
                    "total_detected_changepoints",
                    "total_samples",
                    "clustered_events[0]",
                    "clustered_events[1]",
                    "cross_cell_divergences[0]",
                ),
                max_claims=MAX_DOMAIN_WORKFLOW_CLAIMS,
            )
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:changepoint",
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                grain=DrillLevel.RESOURCE,
                coverage_status=delegated.coverage_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:changepoint",
                    dataset_ids=dataset_ids,
                    metrics=metrics_list,
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    drill_level=DrillLevel.RESOURCE,
                    scope=scope,
                ),
                row_count=delegated.row_count,
                brief_highlights=delegated.brief_highlights,
                summary_dict=norm_summary,
                claimable_metrics=norm_claims,
                limitations=list(delegated.limitations),
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        cp_where_charts: list[ToolArtifact] = []
        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            cov_status = "partial" if _check_audit_row_count(con, meta) > 0 else "complete"
            con.execute("ALTER VIEW v_l1_srs_valid RENAME TO __base_v_l1_srs_valid;")
            con.execute(
                f"CREATE TEMP VIEW v_l1_srs_valid AS SELECT * FROM __base_v_l1_srs_valid WHERE ({clean_where});"
            )
            if _view_exists(con, "v_l1_srs_raw"):
                con.execute("ALTER VIEW v_l1_srs_raw RENAME TO __base_v_l1_srs_raw;")
                con.execute(
                    f"CREATE TEMP VIEW v_l1_srs_raw AS SELECT * FROM __base_v_l1_srs_raw WHERE ({clean_where});"
                )
            avail = set(_describe_view_cols(con, "v_l1_srs_valid").keys())
            m0 = next((x for x in metrics_list if x in avail), metrics_list[0])
            session_scs = resolve_session_scs_khz(rt.db, con, dataset_ids, meta)
            cp = scan_changepoints(
                con,
                m0,
                dataset_id=dataset_ids[0] if dataset_ids else None,
                available_cols=avail,
                scs_khz=session_scs,
                actual_time_range=meta.get("actual_time_range"),
            )
            if m0 in avail and "radio_slot" in avail:
                try:
                    sc_spec = build_scatter_chart_spec(
                        con,
                        artifact_id="pending",
                        metric=m0,
                        dataset_labels=rt.get_dataset_labels(dataset_ids, mounts),
                        available_cols=avail,
                        sentinels=sentinels_map.get(m0),
                        drill_level=DrillLevel.RESOURCE,
                        scs_khz=session_scs,
                        changepoint_markers=cp.get("clustered_events") or cp.get("changepoints") or None,
                    )
                    cp_where_charts.append(
                        _register_workflow_chart_spec(
                            rt,
                            spec=sc_spec,
                            dataset_ids=dataset_ids,
                            metrics=[m0],
                            drill_level=DrillLevel.RESOURCE,
                            row_count=sum(len(s.data) for s in sc_spec.series),
                            brief_highlights=f"已生成 {m0} 变点散点图（where={clean_where}）",
                            scope=scope,
                            op="changepoint_scatter",
                            qfp_payload={"tool": "wf_chart", "wf": "cp_sc", "ds": sorted(dataset_ids), "m": m0, "where": clean_where},
                        )
                    )
                except Exception:
                    pass
        child_refs, child_ids = _pack_child_chart_refs(cp_where_charts)
        ep_cnt = int(cp.get("event_cluster_count") or 0)
        tot_samples = int(cp.get("total_samples") or 0)
        claims = {
            "$.changepoint_scan.event_cluster_count": _make_claim(
                path="$.changepoint_scan.event_cluster_count",
                value=ep_cnt,
                unit="次",
                label=f"{m0} 独立突变事件簇数 (where_sql 切片)",
                digest=digest,
                sample_size=tot_samples,
                coverage_status=cov_status,
            ),
            "$.changepoint_scan.total_samples": _make_claim(
                path="$.changepoint_scan.total_samples",
                value=tot_samples,
                unit="条",
                label=f"{m0} 变点扫描有效样本数",
                digest=digest,
                sample_size=tot_samples,
                coverage_status=cov_status,
            ),
        }
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:changepoint",
            evidence_type=EvidenceType.CHANGEPOINT_SCAN,
            grain=DrillLevel.RESOURCE,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:changepoint",
                dataset_ids=dataset_ids,
                metrics=[m0],
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=tot_samples,
            brief_highlights=f"changepoint({m0}, where={clean_where}): 检出 {ep_cnt} 处独立突变事件簇 (N={tot_samples})",
            summary_dict={
                "op": "domain_workflow",
                "workflow": "changepoint",
                "where_sql": clean_where,
                "changepoint_scan": cp,
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            },
            claimable_metrics=claims,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "joint_l1_l2":
        flag_field = str(params.get("feature_flag_field") or params.get("flag_field") or "codeUsrSpfFlag")
        target_ambrs = params.get("target_ambrs")
        focus_mode = str(params.get("focus_mode") or "full")
        eff_scope, where_ambrs = _apply_where_to_scope_best_effort(scope, clean_where)
        unpushed_where = _detect_unpushed_where_predicates(clean_where)
        eff_target_ambrs = list(target_ambrs) if target_ambrs else where_ambrs
        delegated, chart_arts = run_joint_ambr_analysis(
            rt,
            dataset_ids=dataset_ids,
            feature_flag_field=flag_field,
            target_ambrs=eff_target_ambrs,
            mounts=mounts,
            scope=eff_scope,
            focus_mode=focus_mode,
        )
        # REG-P1-03：无损透传全部 15 张跨层联动图 ArtifactRef 及完整 60+ 核心指标 Claim
        child_refs, child_ids = _pack_child_chart_refs(chart_arts)
        norm_summary = dict(delegated.summary_dict)
        norm_summary["op"] = "domain_workflow"
        norm_summary["workflow"] = "joint_l1_l2"
        norm_summary["where_sql"] = clean_where
        norm_summary["delegated_artifact_id"] = delegated.artifact_id
        norm_summary["child_chart_refs"] = child_refs
        norm_summary["child_chart_artifact_ids"] = child_ids
        norm_summary["chart_artifact_ids"] = child_ids
        joint_limitations = list(delegated.limitations)
        if unpushed_where:
            norm_summary["unpushed_where_predicates"] = unpushed_where
            joint_limitations.append(
                f"[WHERE_NOT_PUSHED_DOWN] domain_workflow:joint_l1_l2 仅支持将 cell_key / crnti / ambr 等值条件下推至联合分析范围；"
                f"其余 where_sql 条件 ({unpushed_where}) 未下推，当前结果覆盖匹配范围内的全量样本。如需按该条件精确切片，请使用 run_sql 或因果探针。"
            )
        _joint_wl = delegated.summary_dict.get("queried_entity_whitelist")
        if not isinstance(_joint_wl, dict):
            _joint_wl = {}
            _ds_map = delegated.summary_dict.get("datasets")
            if isinstance(_ds_map, dict):
                _wl_sets: dict[str, list[Any]] = {
                    "ambr": [],
                    "crnti": [],
                    "cell_key": [],
                    "bwpId": [],
                    "wall_time_hms": [],
                }
                _wl_seen: dict[str, set[str]] = {k: set() for k in _wl_sets}

                def _wl_add(bk: str, rv: Any) -> None:
                    if rv is None or isinstance(rv, bool):
                        return
                    s = str(rv).strip()
                    if s and s not in _wl_seen[bk] and len(_wl_sets[bk]) < 500:
                        _wl_seen[bk].add(s)
                        _wl_sets[bk].append(rv)

                for _dobj in _ds_map.values():
                    if not isinstance(_dobj, dict):
                        continue
                    for _ak, _ainfo in ((_dobj.get("ambr_mapping") or {}).get("ambrs") or {}).items():
                        _wl_add("ambr", _ak)
                        if isinstance(_ainfo, dict):
                            for _ck in _ainfo.get("crnti_list") or []:
                                _wl_add("crnti", _ck)
                            for _tf in ("start_time", "end_time"):
                                _mt = re.search(r"\b(\d{1,2}:\d{2}:\d{2})\b", str(_ainfo.get(_tf) or ""))
                                if _mt:
                                    _wl_add("wall_time_hms", ":".join(p.zfill(2) for p in _mt.group(1).split(":")))
                    for _sa in (_dobj.get("l1_summary") or {}).values():
                        if isinstance(_sa, dict):
                            for _cell in _sa.get("cells") or []:
                                _wl_add("cell_key", _cell)
                            for _bwp in _sa.get("bwp_values") or []:
                                _wl_add("bwpId", _bwp)
                _joint_wl = {k: v for k, v in _wl_sets.items() if v}
        norm_summary["queried_entity_whitelist"] = dict(_joint_wl)
        norm_claims = _select_top_claims(
            delegated.claimable_metrics,
            digest=digest,
            default_sample_size=delegated.row_count,
            priority_keywords=(
                "delta",
                "spectral_efficiency",
                "srs_weight_ratio_pct",
                "mean_schrank",
                "on_ratio",
                "total_ambr_count",
                "instbfsinrgain",
                "chereliarho",
                "usrrsrp",
                "presinr",
                "tb0schmcs",
            ),
            max_claims=max(MAX_DOMAIN_WORKFLOW_CLAIMS, len(delegated.claimable_metrics)),
        )
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:joint_l1_l2",
            evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
            grain=DrillLevel.SEGMENT,
            coverage_status=delegated.coverage_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:joint_l1_l2",
                dataset_ids=dataset_ids,
                metrics=["ambr", "spectral_efficiency"],
                evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
                drill_level=DrillLevel.SEGMENT,
                scope=eff_scope,
            ),
            row_count=delegated.row_count,
            brief_highlights=f"{delegated.brief_highlights} | 已无损透传 {len(child_ids)} 张跨层联动图",
            summary_dict=norm_summary,
            claimable_metrics=norm_claims,
            limitations=joint_limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "tdd_cli":
        metric = str(params.get("metric") or params.get("metric_col") or "srsUeNiDb")
        group_by = str(params.get("group_by") or "symIdx")
        if not is_custom_where:
            delegated = run_compute_stats(
                rt,
                op=ComputeStatsOp.RANK_SUBGROUPS,
                dataset_ids=dataset_ids,
                metrics=[metric],
                group_by=group_by,
                mounts=mounts,
                scope=scope,
            )
            # REG-P1-02：无损产出 NI 时序散点图 + Slot×Sym×Ktc×RB 二维时频热力图 (>=2 张原生 ChartSpec)
            cli_charts: list[ToolArtifact] = []
            try:
                cli_charts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.SCATTER,
                        dataset_ids=dataset_ids,
                        metric=metric,
                        drill_level=DrillLevel.RESOURCE,
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            try:
                cli_charts.append(
                    run_render_chart(
                        rt,
                        chart_type=ChartType.HEATMAP,
                        dataset_ids=dataset_ids,
                        metric=metric,
                        drill_level=DrillLevel.SYM_RB,
                        agg_func="p50",
                        mounts=mounts,
                        scope=scope,
                    )
                )
            except Exception:
                pass
            child_refs, child_ids = _pack_child_chart_refs(cli_charts)

            norm_summary = dict(delegated.summary_dict)
            norm_summary["op"] = "domain_workflow"
            norm_summary["workflow"] = "tdd_cli"
            norm_summary["where_sql"] = clean_where
            norm_summary["delegated_artifact_id"] = delegated.artifact_id
            norm_summary["child_chart_refs"] = child_refs
            norm_summary["child_chart_artifact_ids"] = child_ids
            norm_summary["chart_artifact_ids"] = child_ids
            obs_row_count = int(delegated.row_count or 0)
            sg_list_cli = delegated.summary_dict.get("subgroups")
            if isinstance(sg_list_cli, list) and sg_list_cli:
                sg_obs_sum = sum(int(sg.get("n") or 0) for sg in sg_list_cli if isinstance(sg, dict))
                if sg_obs_sum > obs_row_count:
                    obs_row_count = sg_obs_sum
            norm_claims = _select_top_claims(
                delegated.claimable_metrics,
                digest=digest,
                default_sample_size=obs_row_count,
                priority_keywords=(
                    "tdd_remote_cli_fingerprint",
                    "ktc_spread",
                    "per_cell_freq_ni",
                    "subgroups[0]",
                    "subgroups[1]",
                ),
                max_claims=MAX_DOMAIN_WORKFLOW_CLAIMS,
            )
            return rt.register_artifact(
                tool_name="stat_tool",
                op="domain_workflow:tdd_cli",
                evidence_type=EvidenceType.SUBGROUP_RANK,
                grain=DrillLevel.SYM_RB,
                coverage_status=delegated.coverage_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="domain_workflow:tdd_cli",
                    dataset_ids=dataset_ids,
                    metrics=[metric],
                    evidence_type=EvidenceType.SUBGROUP_RANK,
                    drill_level=DrillLevel.SYM_RB,
                    scope=scope,
                ),
                row_count=obs_row_count,
                brief_highlights=f"{delegated.brief_highlights} | 已产出 {len(child_ids)} 张时频干扰套图",
                summary_dict=norm_summary,
                claimable_metrics=norm_claims,
                limitations=list(delegated.limitations),
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        # 带自定义 where_sql 切片的 TDD CLI 符号衰减扫描（同步产出 NI 散点 + 2D Slot×Sym×Ktc×RB 热力图）
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        cli_where_charts: list[ToolArtifact] = []
        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            cov_status = "partial" if _check_audit_row_count(con, meta) > 0 else "complete"
            con.execute("ALTER VIEW v_l1_srs_valid RENAME TO __base_v_l1_srs_valid;")
            con.execute(
                f"CREATE TEMP VIEW v_l1_srs_valid AS SELECT * FROM __base_v_l1_srs_valid WHERE ({clean_where});"
            )
            if _view_exists(con, "v_l1_srs_raw"):
                con.execute("ALTER VIEW v_l1_srs_raw RENAME TO __base_v_l1_srs_raw;")
                con.execute(
                    f"CREATE TEMP VIEW v_l1_srs_raw AS SELECT * FROM __base_v_l1_srs_raw WHERE ({clean_where});"
                )
            col_types = _describe_view_cols(con, "v_l1_srs_valid")
            avail = set(col_types.keys())
            rm = _resolve_col_name(metric, col_types) or metric
            mq = sql_ident(rm)
            rows_sym = con.execute(
                f"""
                SELECT TRY_CAST(symIdx AS BIGINT) AS sy,
                       QUANTILE_CONT(TRY_CAST({mq} AS DOUBLE), 0.50) AS p50,
                       COUNT({mq}) AS n
                FROM v_l1_srs_valid
                WHERE symIdx IS NOT NULL AND {mq} IS NOT NULL
                GROUP BY 1
                ORDER BY 1
                """
            ).fetchall()
            labels_cli = rt.get_dataset_labels(dataset_ids, mounts)
            session_scs = resolve_session_scs_khz(rt.db, con, dataset_ids, meta)
            if rm in avail and "radio_slot" in avail:
                try:
                    sc_spec = build_scatter_chart_spec(
                        con,
                        artifact_id="pending",
                        metric=rm,
                        dataset_labels=labels_cli,
                        available_cols=avail,
                        sentinels=sentinels_map.get(rm),
                        drill_level=DrillLevel.RESOURCE,
                        scs_khz=session_scs,
                    )
                    cli_where_charts.append(
                        _register_workflow_chart_spec(
                            rt,
                            spec=sc_spec,
                            dataset_ids=dataset_ids,
                            metrics=[rm],
                            drill_level=DrillLevel.RESOURCE,
                            row_count=sum(len(s.data) for s in sc_spec.series),
                            brief_highlights=f"已生成 {rm} 时序散点图（where={clean_where}）",
                            scope=scope,
                            op="tdd_cli_scatter",
                            qfp_payload={"tool": "wf_chart", "wf": "cli_sc", "ds": sorted(dataset_ids), "m": rm, "where": clean_where},
                        )
                    )
                except Exception:
                    pass
                try:
                    m_unit = _sanitize_display_unit(rt.catalog.get_field_unit(rm, "l1_srs"))
                    hm_spec = build_heatmap_chart_spec(
                        con,
                        artifact_id="pending",
                        metric=rm,
                        dataset_labels=labels_cli,
                        available_cols=avail,
                        drill_level=DrillLevel.SYM_RB,
                        scs_khz=session_scs,
                        agg_func="p50",
                        metric_unit=m_unit,
                    )
                    cli_where_charts.append(
                        _register_workflow_chart_spec(
                            rt,
                            spec=hm_spec,
                            dataset_ids=dataset_ids,
                            metrics=[rm],
                            drill_level=DrillLevel.SYM_RB,
                            row_count=sum(len(s.data) for s in hm_spec.series),
                            brief_highlights=f"已生成 {rm} Slot×Sym×Ktc×RB 2D 时频热力图（where={clean_where}）",
                            scope=scope,
                            op="tdd_cli_heatmap",
                            qfp_payload={"tool": "wf_chart", "wf": "cli_hm", "ds": sorted(dataset_ids), "m": rm, "where": clean_where},
                        )
                    )
                except Exception:
                    pass

        child_refs, child_ids = _pack_child_chart_refs(cli_where_charts)
        sym_list = [(int(r[0]), float(r[1]), int(r[2])) for r in rows_sym if r[0] is not None and r[1] is not None]
        n_tot = sum(x[2] for x in sym_list)
        det = _detect_tdd_remote_cli_decay(sym_list)
        claims = {}
        if det:
            det_n = (int(det.get("early_n") or 0) + int(det.get("late_n") or 0)) or n_tot
            claims["$.tdd_remote_cli_fingerprint.decay_db"] = _make_claim(
                path="$.tdd_remote_cli_fingerprint.decay_db",
                value=det["decay_db"],
                unit="dB",
                label=f"TDD远端CLI符号衰减量 (sym{det['early_sym']}→sym{det['late_sym']})",
                digest=digest,
                sample_size=det_n,
                coverage_status=cov_status,
            )
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:tdd_cli",
            evidence_type=EvidenceType.SUBGROUP_RANK,
            grain=DrillLevel.SYM_RB,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:tdd_cli",
                dataset_ids=dataset_ids,
                metrics=[rm],
                evidence_type=EvidenceType.SUBGROUP_RANK,
                drill_level=DrillLevel.SYM_RB,
                scope=scope,
            ),
            row_count=n_tot,
            brief_highlights=(
                f"tdd_cli({rm}, where={clean_where}): "
                + (
                    f"命中符号衰减指纹 sym{det['early_sym']}→sym{det['late_sym']} 衰减={det['decay_db']} dB"
                    if det
                    else "未检出明显前序到后序符号衰减指纹"
                )
                + f" | 已产出 {len(child_ids)} 张时频干扰套图"
            ),
            summary_dict={
                "op": "domain_workflow",
                "workflow": "tdd_cli",
                "where_sql": clean_where,
                "tdd_remote_cli_fingerprint": det or {"detected": False},
                "rows": [{"symIdx": s, "p50": round(p, 4), "n": n} for s, p, n in sym_list],
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            },
            claimable_metrics=claims,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    if workflow == "waveform_suite":
        req_wf_view = str(params.get("view") or "").strip().lower() or None
        raw_metrics_param = (
            params.get("metrics")
            or params.get("y_cols")
            or params.get("metric")
            or params.get("metric_col")
        )
        max_pts_per_series = max(16, min(4000, int(params.get("max_points_per_series", 2500))))
        max_streams = max(1, min(8, int(params.get("max_streams", 8))))
        max_cells = max(1, min(12, int(params.get("max_cells", 6))))
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        wf_limitations: list[str] = []
        wf_charts: list[ToolArtifact] = []
        wf_claims: dict[str, ClaimableMetric] = {}
        labels = rt.get_dataset_labels(dataset_ids, mounts)

        with _open_session_duckdb_compat(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
        ) as (con, meta):
            audit_cnt = _check_audit_row_count(con, meta)
            cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
            if audit_cnt > 0:
                wf_limitations.append(
                    f"检测到 v_audit_rows 存在 {audit_cnt} 条流控截断或结构异常行，波形套图已标记 coverage_status='partial'。"
                )

            if req_wf_view and _view_exists(con, req_wf_view):
                wf_view = req_wf_view
            elif req_wf_view in ("l2", "l2_537", "v_l2_537_valid", "v_l2_537_tti") and _view_exists(con, "v_l2_537_valid"):
                wf_view = "v_l2_537_valid"
            elif meta.get("has_l1") and _view_exists(con, "v_l1_srs_valid"):
                wf_view = "v_l1_srs_valid"
            elif meta.get("has_l2") and _view_exists(con, "v_l2_537_valid"):
                wf_view = "v_l2_537_valid"
            else:
                raise ValueError("waveform_suite 未找到可用 L1/L2 视图")

            wf_where = validate_safe_where_fragment(str(where_raw), view=wf_view) if where_raw else "TRUE"
            col_types = _describe_view_cols(con, wf_view)
            has_arr_wf = (not ("l2" in wf_view)) and _view_exists(con, "v_l1_srs_arrays")
            arr_types_wf = _describe_view_cols(con, "v_l1_srs_arrays") if has_arr_wf else {}
            wf_scs = resolve_session_scs_khz(rt.db, con, dataset_ids, meta)
            is_l2_wf = "l2" in wf_view
            arr_expr_map: dict[str, str] = {}

            def _expand_wf_family(prefix: str) -> list[str]:
                pat = re.compile(rf"^{re.escape(prefix)}\[(\d+)\]$", re.IGNORECASE)
                matched = [
                    (int(m.group(1)), c)
                    for c in col_types
                    if (m := pat.match(c)) is not None and _is_numeric_duckdb_type(col_types[c])
                ]
                if matched:
                    matched.sort(key=lambda pair: pair[0])
                    return [c for _, c in matched[:max_streams]]
                # 5~8 流长数组由 ETL 折叠存入 v_l1_srs_arrays 的 LIST 列，按 1-indexed 下标无损展开
                if arr_types_wf:
                    real_arr = _resolve_col_name(prefix, arr_types_wf)
                    if real_arr and ("[]" in arr_types_wf[real_arr] or "LIST" in arr_types_wf[real_arr].upper()):
                        try:
                            r_len = con.execute(
                                f"SELECT MAX(len({sql_ident(real_arr)})) FROM v_l1_srs_arrays WHERE {sql_ident(real_arr)} IS NOT NULL"
                            ).fetchone()
                            k_len = min(max_streams, int(r_len[0] or 0)) if r_len else 0
                        except Exception:
                            k_len = 0
                        if k_len > 0:
                            out_cols: list[str] = []
                            for idx_s in range(k_len):
                                vcol = f"{real_arr}[{idx_s}]"
                                arr_expr_map[vcol] = f"TRY_CAST(a.{sql_ident(real_arr)}[{idx_s + 1}] AS DOUBLE)"
                                out_cols.append(vcol)
                            return out_cols
                return []

            # 组装面板定义: list[(panel_id, panel_title, cols_in_panel)]
            panels: list[tuple[str, str, list[str]]] = []
            seen_panel_cols: set[str] = set()

            if raw_metrics_param:
                req_list = (
                    [str(x).strip() for x in raw_metrics_param if str(x).strip()]
                    if isinstance(raw_metrics_param, (list, tuple))
                    else [str(raw_metrics_param).strip()]
                )
                grouped_fams: dict[str, list[str]] = {}
                scalar_bucket: list[str] = []
                for rm in req_list:
                    rm_low = rm.lower()
                    fam_key: str | None = None
                    if rm_low in ("bfgain", "bf_gain", "instbfsinrgain", "instbfsinrgain[*]"):
                        fam_key = "instBfSinrGain"
                    elif rm_low in ("postsinr", "postsinrperue", "postsinrperue[*]"):
                        fam_key = "postSinrPerUe"
                    elif rm_low in ("portrsrp", "portfreqrsrpuser", "portfreqrsrpuser[*]"):
                        fam_key = "portFreqRsrpUser"
                    elif rm_low in ("chereliarho", "chereliarho[*]"):
                        fam_key = "cheReliaRho"
                    elif rm.endswith("[*]"):
                        fam_key = rm[:-3].strip()

                    if fam_key is not None:
                        exp_cols = _expand_wf_family(fam_key)
                        if exp_cols:
                            grouped_fams.setdefault(fam_key, [])
                            for ec in exp_cols:
                                if ec.lower() not in seen_panel_cols:
                                    seen_panel_cols.add(ec.lower())
                                    grouped_fams[fam_key].append(ec)
                            continue

                    rc = _resolve_col_name(rm, col_types)
                    if rc and _is_numeric_duckdb_type(col_types[rc]) and rc.lower() not in seen_panel_cols:
                        seen_panel_cols.add(rc.lower())
                        m_arr = re.match(r"^([A-Za-z0-9_]+)\[\d+\]$", rc)
                        if m_arr:
                            grouped_fams.setdefault(m_arr.group(1), []).append(rc)
                        else:
                            scalar_bucket.append(rc)
                    else:
                        # 支持显式指定某折叠流元素（如 instBfSinrGain[5]）
                        m_idx_req = re.match(r"^([A-Za-z0-9_]+)\[(\d+)\]$", rm)
                        if m_idx_req and arr_types_wf:
                            real_arr = _resolve_col_name(m_idx_req.group(1), arr_types_wf)
                            s_i = int(m_idx_req.group(2))
                            if real_arr and s_i < max_streams:
                                vcol = f"{real_arr}[{s_i}]"
                                if vcol.lower() not in seen_panel_cols:
                                    seen_panel_cols.add(vcol.lower())
                                    arr_expr_map[vcol] = f"TRY_CAST(a.{sql_ident(real_arr)}[{s_i + 1}] AS DOUBLE)"
                                    grouped_fams.setdefault(real_arr, []).append(vcol)
                                continue
                        exp_cols = _expand_wf_family(rm)
                        if exp_cols:
                            grouped_fams.setdefault(rm, [])
                            for ec in exp_cols:
                                if ec.lower() not in seen_panel_cols:
                                    seen_panel_cols.add(ec.lower())
                                    grouped_fams[rm].append(ec)

                for fk, fcols in grouped_fams.items():
                    if fcols:
                        fcols.sort(
                            key=lambda c: int(m.group(1)) if (m := re.search(r"\[(\d+)\]", c)) else 0
                        )
                        panels.append((fk, f"{fk} 多流联动波形 ({len(fcols)} 流)", fcols[:max_streams]))
                if scalar_bucket:
                    panels.append(("scalar_metrics", f"{', '.join(scalar_bucket[:3])} 多小区联动波形", scalar_bucket[:max_streams]))
            else:
                if not is_l2_wf:
                    for fk, f_zh in (
                        ("instBfSinrGain", "瞬时赋形增益 instBfSinrGain"),
                        ("postSinrPerUe", "赋形后 SINR postSinrPerUe"),
                        ("portFreqRsrpUser", "分端口功率 portFreqRsrpUser"),
                    ):
                        exp_cols = _expand_wf_family(fk)
                        if exp_cols and len(panels) < 2:
                            panels.append((fk, f"{f_zh} 多流高保真联动波形 ({len(exp_cols)} 流)", exp_cols))
                            seen_panel_cols.update(c.lower() for c in exp_cols)
                    for sc_cand, sc_zh in (
                        ("usrRsrp", "用户接收功率 usrRsrp"),
                        ("preSinr", "赋形前 preSinr"),
                        ("srsUeNiDb", "用户底噪 srsUeNiDb"),
                    ):
                        rc = _resolve_col_name(sc_cand, col_types)
                        if rc and _is_numeric_duckdb_type(col_types[rc]) and rc.lower() not in seen_panel_cols:
                            panels.append((rc, f"{sc_zh} 多小区同步波形", [rc]))
                            seen_panel_cols.add(rc.lower())
                            if len(panels) >= 3:
                                break
                else:
                    for sc_cand, sc_zh in (
                        ("tb0SchMcs", "调度 MCS tb0SchMcs"),
                        ("dlMcs", "下行 MCS dlMcs"),
                        ("schRank", "实际调度流数 schRank"),
                        ("se_byte_per_rb", "单 RB 谱效 se_byte_per_rb"),
                    ):
                        rc = _resolve_col_name(sc_cand, col_types)
                        if rc and _is_numeric_duckdb_type(col_types[rc]) and rc.lower() not in seen_panel_cols:
                            panels.append((rc, f"{sc_zh} 多小区同步波形", [rc]))
                            seen_panel_cols.add(rc.lower())
                            if len(panels) >= 3:
                                break

            all_needed_cols: list[str] = []
            seen_all_c: set[str] = set()
            for _, _, pcols in panels:
                for c in pcols:
                    if c.lower() not in seen_all_c:
                        seen_all_c.add(c.lower())
                        all_needed_cols.append(c)

            if not all_needed_cols:
                raise ValueError(f"waveform_suite 在视图 {wf_view} 中未找到可绘制的数值波形列")

            ts_col = "ts_epoch_ms" if "ts_epoch_ms" in col_types else ("radio_slot" if "radio_slot" in col_types else "file_row_id")
            x_unit: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
            wall_col = "wall_time_hms" if "wall_time_hms" in col_types else ("uwTime" if "uwTime" in col_types else None)
            cell_col = _resolve_col_name("cell_key", col_types) or _resolve_col_name("logicCellId", col_types)

            tsq = sql_ident(ts_col)
            uses_arr_join = bool(arr_expr_map and any(c in arr_expr_map for c in all_needed_cols))
            if uses_arr_join and "record_id" in col_types and "record_id" in arr_types_wf:
                join_cond_wf = "m.record_id = a.record_id"
                if "dataset_id" in col_types and "dataset_id" in arr_types_wf:
                    join_cond_wf += " AND m.dataset_id = a.dataset_id"
                wall_expr = f"CAST(m.{sql_ident(wall_col)} AS VARCHAR)" if wall_col else "''"
                cell_expr = f"COALESCE(NULLIF(TRIM(CAST(m.{sql_ident(cell_col)} AS VARCHAR)), ''), 'default_cell')" if cell_col else "'default_cell'"
                m_selects = ", ".join(
                    arr_expr_map[c] if c in arr_expr_map else f"TRY_CAST(m.{sql_ident(c)} AS DOUBLE)"
                    for c in all_needed_cols
                )
                prov_sel = ", ".join(build_provenance_select_exprs(col_types.keys(), table_alias="m"))
                rows_wf = con.execute(
                    f"""
                    SELECT TRY_CAST(m.{tsq} AS DOUBLE), {wall_expr}, {cell_expr}, {m_selects}, {prov_sel}
                    FROM (SELECT * FROM {wf_view} WHERE ({wf_where}) AND {tsq} IS NOT NULL) AS m
                    LEFT JOIN v_l1_srs_arrays AS a ON {join_cond_wf}
                    ORDER BY TRY_CAST(m.{tsq} AS DOUBLE) ASC
                    """
                ).fetchall()
            else:
                wall_expr = f"CAST({sql_ident(wall_col)} AS VARCHAR)" if wall_col else "''"
                cell_expr = f"COALESCE(NULLIF(TRIM(CAST({sql_ident(cell_col)} AS VARCHAR)), ''), 'default_cell')" if cell_col else "'default_cell'"
                m_selects = ", ".join(f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in all_needed_cols)
                prov_sel = ", ".join(build_provenance_select_exprs(col_types.keys()))
                rows_wf = con.execute(
                    f"""
                    SELECT TRY_CAST({tsq} AS DOUBLE), {wall_expr}, {cell_expr}, {m_selects}, {prov_sel}
                    FROM {wf_view}
                    WHERE ({wf_where}) AND {tsq} IS NOT NULL
                    ORDER BY TRY_CAST({tsq} AS DOUBLE) ASC
                    """
                ).fetchall()

            if not rows_wf:
                raise ValueError(f"waveform_suite 在视图 {wf_view} (where={wf_where}) 中无有效数据行")

            col_idx_map = {c: 3 + idx_c for idx_c, c in enumerate(all_needed_cols)}
            prov_start = 3 + len(all_needed_cols)
            prov_end = prov_start + len(PROVENANCE_COLS)
            wf_file_idx_map: dict[str, int] = {}
            is_dbm_map = {c: _detect_is_dbm(rt, c, wf_view, None) for c in all_needed_cols}
            sent_map_c = {c: _get_sentinels_set(rt, c, wf_view) for c in all_needed_cols}
            unit_map_c = {
                c: _sanitize_display_unit(_get_field_unit_safe(rt, c, wf_view)) or ("dBm" if is_dbm_map[c] else "")
                for c in all_needed_cols
            }

            # 按 cell_key 聚拢高精时间序列与平行溯源数组，确保每个小区、每条流享有独立保极值配额
            by_cell_col: dict[str, dict[str, list[list[float]]]] = {}
            by_cell_prov: dict[str, dict[str, tuple[list[Any], list[Any]]]] = {}
            by_stream_all: dict[str, list[float]] = {c: [] for c in all_needed_cols}
            cell_order: list[str] = []
            seen_cells: set[str] = set()
            global_min_x: float | None = None
            global_max_x: float | None = None
            first_wall = ""
            last_wall = ""
            wall_samples: list[str] = []
            seen_walls: set[str] = set()

            for row in rows_wf:
                rx = row[0]
                if rx is None or isinstance(rx, bool):
                    continue
                fx = float(rx)
                if not math.isfinite(fx):
                    continue
                ck = str(row[2] or "default_cell").strip() or "default_cell"
                if ck not in seen_cells:
                    if len(cell_order) >= max_cells:
                        continue
                    seen_cells.add(ck)
                    cell_order.append(ck)
                    by_cell_col[ck] = {c: [] for c in all_needed_cols}
                    by_cell_prov[ck] = {c: ([], []) for c in all_needed_cols}
                if global_min_x is None or fx < global_min_x:
                    global_min_x = fx
                if global_max_x is None or fx > global_max_x:
                    global_max_x = fx
                w_str = str(row[1] or "").strip()
                if w_str:
                    w_core = w_str.split(".")[0]
                    if not first_wall:
                        first_wall = w_core
                    last_wall = w_core
                    if len(wall_samples) < 64 and w_core not in seen_walls:
                        seen_walls.add(w_core)
                        wall_samples.append(w_core)

                row_ct, row_ptr = (
                    extract_provenance_from_tuple(row[prov_start:prov_end], wf_file_idx_map)
                    if len(row) >= prov_end
                    else (None, None)
                )
                cell_map = by_cell_col[ck]
                cell_pmap = by_cell_prov[ck]
                for c in all_needed_cols:
                    rv = row[col_idx_map[c]]
                    if rv is None or isinstance(rv, bool):
                        continue
                    fy = float(rv)
                    if not math.isfinite(fy):
                        continue
                    if sent_map_c[c] and fy in sent_map_c[c]:
                        continue
                    if is_dbm_map[c] and not (LINEAR_POWER_MIN_DBM <= fy <= LINEAR_POWER_MAX_DBM):
                        continue
                    cell_map[c].append([fx, round(fy, 4)])
                    cell_pmap[c][0].append(row_ct)
                    cell_pmap[c][1].append(row_ptr)
                    by_stream_all[c].append(fy)

            wf_chart_file_map = resolve_chart_file_map(meta, file_idx_map=wf_file_idx_map)
            per_cell_summary: dict[str, dict[str, Any]] = {}
            per_stream_summary: dict[str, dict[str, Any]] = {}
            total_plotted_pts = 0
            any_downsampled = False

            for c in all_needed_cols:
                vals_c = by_stream_all[c]
                if not vals_c:
                    continue
                s_vals = sorted(vals_c)
                is_dbm_c = is_dbm_map[c]
                mean_c = rf_linear_power_mean(vals_c) if is_dbm_c else (sum(vals_c) / len(vals_c))
                per_stream_summary[c] = {
                    "column": c,
                    "unit": unit_map_c[c],
                    "is_dbm": is_dbm_c,
                    "n": len(vals_c),
                    "p50": round(quantile_linear(s_vals, 0.5), 4),
                    "mean": round(float(mean_c), 4) if mean_c is not None else None,
                    "min": round(s_vals[0], 4),
                    "max": round(s_vals[-1], 4),
                }

            for p_idx, (panel_id, panel_title, pcols) in enumerate(panels):
                series_specs: list[ChartSeriesSpec] = []
                panel_raw_pts = 0
                panel_plotted_pts = 0
                panel_downsampled = False
                multi_cell = len(cell_order) >= 2

                for ck in cell_order:
                    cell_stat = per_cell_summary.setdefault(ck, {})
                    for c in pcols:
                        raw_pts = by_cell_col[ck].get(c) or []
                        if not raw_pts:
                            continue
                        raw_n = len(raw_pts)
                        panel_raw_pts += raw_n
                        ys_cell = [p[1] for p in raw_pts]
                        ys_sorted = sorted(ys_cell)
                        is_dbm_c = is_dbm_map[c]
                        mean_cell = rf_linear_power_mean(ys_cell) if is_dbm_c else (sum(ys_cell) / len(ys_cell))
                        raw_cts, raw_ptrs = by_cell_prov[ck][c]
                        xs_ds, ys_ds, cts_ds, ptrs_ds = downsample_xy_with_provenance(
                            [p[0] for p in raw_pts],
                            ys_cell,
                            raw_cts,
                            raw_ptrs,
                            max_points=max_pts_per_series,
                        )
                        dec_pts = [[x, y] for x, y in zip(xs_ds, ys_ds)]
                        norm_cts, norm_ptrs = normalize_series_provenance(len(dec_pts), cts_ds, ptrs_ds)
                        is_ds = len(dec_pts) < raw_n
                        if is_ds:
                            panel_downsampled = True
                            any_downsampled = True
                        panel_plotted_pts += len(dec_pts)
                        total_plotted_pts += len(dec_pts)
                        cell_stat[c] = {
                            "n": raw_n,
                            "plotted_points": len(dec_pts),
                            "downsampled": is_ds,
                            "unit": unit_map_c[c],
                            "is_dbm": is_dbm_c,
                            "p50": round(quantile_linear(ys_sorted, 0.5), 4),
                            "mean": round(float(mean_cell), 4) if mean_cell is not None else None,
                            "min": round(ys_sorted[0], 4),
                            "max": round(ys_sorted[-1], 4),
                        }
                        s_name = f"小区 {ck} · {c}" if multi_cell else c
                        s_id = f"wf_{panel_id}_{ck}_{c}".replace("[", "_").replace("]", "")
                        series_specs.append(
                            ChartSeriesSpec(
                                series_id=s_id,
                                name=s_name,
                                channel_role="normal",
                                data=dec_pts,
                                pointers=norm_ptrs,
                                csv_times=norm_cts,
                            )
                        )

                if not series_specs:
                    continue

                p_unit = unit_map_c.get(pcols[0], "")
                y_label = f"{panel_id} ({p_unit})" if p_unit else panel_id
                is_short_win = (
                    x_unit == "epoch_ms"
                    and global_min_x is not None
                    and global_max_x is not None
                    and (global_max_x - global_min_x) < 5000.0
                )
                x_axis_name = (
                    "时间 (HH:MM:SS.mmm)"
                    if is_short_win
                    else ("时间 (HH:MM:SS)" if x_unit == "epoch_ms" else "空口帧-时隙 (SFN / Slot)")
                )
                sub_bits = [
                    f"小区={len(cell_order)} ({', '.join(cell_order[:4])})",
                    f"序列={len(series_specs)}",
                    f"SCS={wf_scs}kHz",
                ]
                if first_wall and last_wall:
                    sub_bits.append(f"时间窗={first_wall}~{last_wall}")
                sub_bits.append(
                    f"保极值降采样 {panel_raw_pts}→{panel_plotted_pts} 点"
                    if panel_downsampled
                    else f"全量无损 {panel_plotted_pts} 点"
                )

                wf_spec = ChartSpec(
                    artifact_id="pending",
                    chart_type=ChartType.SCATTER,
                    title=panel_title,
                    subtitle=" · ".join(sub_bits),
                    x_axis_name=x_axis_name,
                    y_axes=[{"name": y_label}],
                    series=series_specs,
                    mark_lines=[],
                    dataset_labels=labels,
                    file_map=wf_chart_file_map,
                    drill_level=DrillLevel.RESOURCE,
                    coverage_status=cov_status,
                    x_unit=x_unit,
                    scs_khz=wf_scs,
                )
                c_qfp = compute_query_fingerprint(
                    {
                        "tool": "stat_tool",
                        "op": "domain_workflow:waveform_suite:chart",
                        "panel": panel_id,
                        "idx": p_idx,
                        "ds": sorted(dataset_ids),
                        "view": wf_view,
                        "where": wf_where,
                        "cols": pcols,
                        "max_pts": max_pts_per_series,
                    }
                )
                c_art = rt.register_artifact(
                    tool_name="render_chart",
                    op=f"waveform_suite:{panel_id}",
                    evidence_type=CHART_TYPE_TO_EVIDENCE[wf_spec.chart_type],
                    grain=DrillLevel.RESOURCE,
                    coverage_status=cov_status,
                    query_fingerprint=c_qfp,
                    semantic_fingerprint=compute_semantic_fingerprint(
                        tool_name="render_chart",
                        op=f"waveform_suite:{panel_id}",
                        dataset_ids=dataset_ids,
                        metrics=pcols[:4],
                        evidence_type=CHART_TYPE_TO_EVIDENCE[wf_spec.chart_type],
                        drill_level=DrillLevel.RESOURCE,
                        scope=scope,
                    ),
                    row_count=panel_plotted_pts,
                    brief_highlights=(
                        f"已生成 {panel_title}（{len(series_specs)} 条曲线，{panel_plotted_pts} 点，"
                        f"SCS={wf_scs}kHz，保极值4元组降采样={'是' if panel_downsampled else '否'}）"
                    ),
                    summary_dict={
                        "chart_mode": "waveform_suite",
                        "panel_id": panel_id,
                        "title": wf_spec.title,
                        "cells": cell_order,
                        "metrics": pcols,
                        "series_count": len(series_specs),
                        "raw_points": panel_raw_pts,
                        "plotted_points": panel_plotted_pts,
                        "downsampled": panel_downsampled,
                        "scs_khz": wf_scs,
                        "x_unit": x_unit,
                    },
                    chart_spec=wf_spec,
                    latency_ms=(time.perf_counter() - t0) * 1000.0,
                )
                wf_charts.append(c_art)

        child_refs, child_ids = _pack_child_chart_refs(wf_charts)
        n_rows_wf = len(rows_wf)
        stream_cols_used = [c for c in all_needed_cols if "[" in c]

        # 注册全局、按流、按小区可核验断言
        wf_claims["$.waveform.cells_count"] = _make_claim(
            path="$.waveform.cells_count",
            value=len(cell_order),
            unit="个",
            label="波形套图覆盖小区数",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )
        wf_claims["$.waveform.streams_count"] = _make_claim(
            path="$.waveform.streams_count",
            value=len(stream_cols_used) if stream_cols_used else len(all_needed_cols),
            unit="流" if stream_cols_used else "列",
            label="波形套图覆盖空间流/指标数",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )
        wf_claims["$.waveform.charts_count"] = _make_claim(
            path="$.waveform.charts_count",
            value=len(wf_charts),
            unit="张",
            label="波形套图产出联动图数",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )
        wf_claims["$.waveform.scs_khz"] = _make_claim(
            path="$.waveform.scs_khz",
            value=wf_scs,
            unit="kHz",
            label="波形套图子载波间隔 SCS",
            digest=digest,
            sample_size=n_rows_wf,
            coverage_status=cov_status,
        )

        for c, st_c in per_stream_summary.items():
            if len(wf_claims) >= MAX_DOMAIN_WORKFLOW_CLAIMS - 12:
                break
            u_c = st_c["unit"]
            n_c = int(st_c["n"])
            wf_claims[f"$.waveform.stream.{c}.p50"] = _make_claim(
                path=f"$.waveform.stream.{c}.p50",
                value=st_c["p50"],
                unit=u_c,
                label=f"{c} 全窗中位数 (P50)",
                digest=digest,
                sample_size=n_c,
                coverage_status=cov_status,
            )
            if st_c.get("mean") is not None:
                lbl_m = f"{c} 全窗线性功率均值" if st_c["is_dbm"] else f"{c} 全窗均值"
                wf_claims[f"$.waveform.stream.{c}.mean"] = _make_claim(
                    path=f"$.waveform.stream.{c}.mean",
                    value=st_c["mean"],
                    unit=u_c,
                    label=lbl_m,
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )
            wf_claims[f"$.waveform.stream.{c}.min"] = _make_claim(
                path=f"$.waveform.stream.{c}.min",
                value=st_c["min"],
                unit=u_c,
                label=f"{c} 全窗最小值",
                digest=digest,
                sample_size=n_c,
                coverage_status=cov_status,
            )
            wf_claims[f"$.waveform.stream.{c}.max"] = _make_claim(
                path=f"$.waveform.stream.{c}.max",
                value=st_c["max"],
                unit=u_c,
                label=f"{c} 全窗最大值",
                digest=digest,
                sample_size=n_c,
                coverage_status=cov_status,
            )

        for ck in cell_order:
            c_map = per_cell_summary.get(ck) or {}
            for c, st_cc in c_map.items():
                if len(wf_claims) >= MAX_DOMAIN_WORKFLOW_CLAIMS - 4:
                    break
                u_c = st_cc["unit"]
                n_c = int(st_cc["n"])
                wf_claims[f"$.waveform.cell.{ck}.{c}.p50"] = _make_claim(
                    path=f"$.waveform.cell.{ck}.{c}.p50",
                    value=st_cc["p50"],
                    unit=u_c,
                    label=f"小区 {ck} {c} 中位数 (P50)",
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )
                wf_claims[f"$.waveform.cell.{ck}.{c}.min"] = _make_claim(
                    path=f"$.waveform.cell.{ck}.{c}.min",
                    value=st_cc["min"],
                    unit=u_c,
                    label=f"小区 {ck} {c} 最小值",
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )
                wf_claims[f"$.waveform.cell.{ck}.{c}.max"] = _make_claim(
                    path=f"$.waveform.cell.{ck}.{c}.max",
                    value=st_cc["max"],
                    unit=u_c,
                    label=f"小区 {ck} {c} 最大值",
                    digest=digest,
                    sample_size=n_c,
                    coverage_status=cov_status,
                )

        wf_whitelist: dict[str, list[Any]] = {}
        if cell_order:
            wf_whitelist["cell_key"] = list(cell_order)
        if wall_samples:
            wf_whitelist["wall_time_hms"] = list(wall_samples)

        wf_hl = (
            f"waveform_suite({wf_view}): 已完成 {len(cell_order)} 个小区 × {len(all_needed_cols)} 项指标/空间流"
            f"高保真同步波形审计（SCS={wf_scs}kHz，时间轴={ts_col}，"
            f"窗={first_wall or 'N/A'}~{last_wall or 'N/A'}），"
            f"无损产出 {len(child_ids)} 张联动波形图（共 {total_plotted_pts} 点）"
        )
        return rt.register_artifact(
            tool_name="stat_tool",
            op="domain_workflow:waveform_suite",
            evidence_type=EvidenceType.SCATTER_CHART,
            grain=DrillLevel.RESOURCE,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="domain_workflow:waveform_suite",
                dataset_ids=dataset_ids,
                metrics=all_needed_cols[:6],
                evidence_type=EvidenceType.SCATTER_CHART,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=n_rows_wf,
            brief_highlights=wf_hl,
            summary_dict={
                "op": "domain_workflow",
                "workflow": "waveform_suite",
                "view": wf_view,
                "where_sql": wf_where,
                "scs_khz": wf_scs,
                "x_axis_col": ts_col,
                "x_unit": x_unit,
                "decimation": "extrema_4tuple_first_min_max_last",
                "any_downsampled": any_downsampled,
                "cells": cell_order,
                "metrics": all_needed_cols,
                "streams": stream_cols_used,
                "synchronized_time_range_ms": [global_min_x, global_max_x]
                if (global_min_x is not None and global_max_x is not None)
                else None,
                "synchronized_wall_range": [first_wall, last_wall] if (first_wall and last_wall) else None,
                "per_cell_summary": per_cell_summary,
                "per_stream_summary": per_stream_summary,
                "queried_entity_whitelist": wf_whitelist,
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            },
            claimable_metrics=wf_claims,
            limitations=wf_limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # workflow == "ta_causal"
    metric = str(params.get("metric") or params.get("metric_col") or "taValue")
    event_anchor = params.get("event_anchor")
    peer_cell = params.get("peer_cell")
    scan_all = bool(params.get("scan_all", True))
    eff_scope, _ = _apply_where_to_scope_best_effort(scope, clean_where)
    stitched_anc_art: ToolArtifact | None = None
    if treat_crntis_as_single_ue:
        stitched_anc_art = _run_single_ue_stitched_anchor(
            rt,
            dataset_ids=dataset_ids,
            metric_col=metric,
            where_sql=str(where_raw or ""),
            view=params.get("view"),
            mounts=mounts,
            scope=eff_scope,
            params=params,
        )
    delegated: ToolArtifact | None = None
    try:
        delegated = run_analyze_series(
            rt,
            op=AnalyzeSeriesOp.COUPLING,
            dataset_ids=dataset_ids,
            metrics=[metric],
            mounts=mounts,
            scope=eff_scope,
            event_anchor=event_anchor,
            scan_all=scan_all,
            peer_cell=peer_cell,
        )
    except Exception:
        if stitched_anc_art is None:
            raise

    ta_charts: list[ToolArtifact] = []
    sd_del = (delegated.summary_dict if (delegated is not None and isinstance(delegated.summary_dict, dict)) else {})
    sb = sd_del.get("series_bundle") or sd_del.get("coupling_series_bundle")
    if isinstance(sb, dict) and sb.get("primary_series"):
        try:
            ta_charts.append(
                render_causal_coupling_chart(
                    rt,
                    series_bundle=sb,
                    dataset_ids=dataset_ids,
                    drill_level=DrillLevel.CELL,
                    mounts=mounts,
                    scope=eff_scope,
                )
            )
        except Exception:
            pass
    if not ta_charts and stitched_anc_art is None:
        try:
            ta_charts.append(
                run_render_chart(
                    rt,
                    chart_type=ChartType.SCATTER,
                    dataset_ids=dataset_ids,
                    metric=metric,
                    drill_level=DrillLevel.RESOURCE,
                    mounts=mounts,
                    scope=eff_scope,
                )
            )
        except Exception:
            pass
    child_refs, child_ids = _pack_child_chart_refs(ta_charts)

    norm_summary = dict(sd_del)
    norm_summary["op"] = "domain_workflow"
    norm_summary["workflow"] = "ta_causal"
    norm_summary["where_sql"] = clean_where
    if delegated is not None:
        norm_summary["delegated_artifact_id"] = delegated.artifact_id
    norm_claims = _select_top_claims(
        delegated.claimable_metrics if delegated is not None else {},
        digest=digest,
        default_sample_size=delegated.row_count if delegated is not None else 0,
        priority_keywords=("causal", "did", "co_moving", "spearman", "lag", "flip"),
        max_claims=MAX_DOMAIN_WORKFLOW_CLAIMS,
    )
    eff_cov = delegated.coverage_status if delegated is not None else "complete"
    eff_rows = delegated.row_count if delegated is not None else 0
    eff_hl = delegated.brief_highlights if delegated is not None else ""
    eff_lims = list(delegated.limitations) if delegated is not None else []

    if stitched_anc_art is not None:
        anc_sd = stitched_anc_art.summary_dict if isinstance(stitched_anc_art.summary_dict, dict) else {}
        anc_refs = list(anc_sd.get("child_chart_refs") or [])
        anc_ids = list(anc_sd.get("child_chart_artifact_ids") or [])
        seen_cids = set(anc_ids)
        child_refs = anc_refs + [r for r in child_refs if r.get("artifact_id") not in seen_cids]
        child_ids = anc_ids + [cid for cid in child_ids if cid not in seen_cids]
        norm_summary.update(
            {
                "treat_crntis_as_single_ue": True,
                "stitched_crntis": list(anc_sd.get("stitched_crntis") or []),
                "crnti_handoff_events": list(anc_sd.get("crnti_handoff_events") or []),
                "t0_coincides_with_crnti_handoff": bool(anc_sd.get("t0_coincides_with_crnti_handoff")),
                "t0_handoff_transition": anc_sd.get("t0_handoff_transition"),
                "anchor": anc_sd.get("anchor"),
                "val_before": anc_sd.get("val_before"),
                "val_after": anc_sd.get("val_after"),
                "delta": anc_sd.get("delta"),
                "cliffs_delta": anc_sd.get("cliffs_delta"),
                "shift_eval": anc_sd.get("shift_eval"),
                "stitched_anchor_artifact_id": stitched_anc_art.artifact_id,
            }
        )
        merged_claims = dict(stitched_anc_art.claimable_metrics)
        for ck, cv in norm_claims.items():
            if len(merged_claims) >= MAX_DOMAIN_WORKFLOW_CLAIMS:
                break
            merged_claims.setdefault(ck, cv)
        norm_claims = merged_claims
        eff_rows = max(eff_rows, stitched_anc_art.row_count)
        if stitched_anc_art.coverage_status == "partial":
            eff_cov = "partial"
        eff_hl = f"{stitched_anc_art.brief_highlights} | 伴随耦合：{eff_hl}" if eff_hl else stitched_anc_art.brief_highlights
        eff_lims = list(stitched_anc_art.limitations) + [l for l in eff_lims if l not in stitched_anc_art.limitations]

    norm_summary["child_chart_refs"] = child_refs
    norm_summary["child_chart_artifact_ids"] = child_ids
    norm_summary["chart_artifact_ids"] = child_ids
    return rt.register_artifact(
        tool_name="stat_tool",
        op="domain_workflow:ta_causal",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RESOURCE,
        coverage_status=eff_cov,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="domain_workflow:ta_causal",
            dataset_ids=dataset_ids,
            metrics=[metric],
            evidence_type=EvidenceType.METRIC_COUPLING,
            drill_level=DrillLevel.RESOURCE,
            scope=eff_scope,
        ),
        row_count=eff_rows,
        brief_highlights=eff_hl,
        summary_dict=norm_summary,
        claimable_metrics=norm_claims,
        limitations=eff_lims,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )



__all__ = [
    "_register_workflow_chart_spec",
    "_check_spf_core_columns",
    "_apply_where_to_scope_best_effort",
    "_detect_unpushed_where_predicates",
    "_build_spf_charts_from_activation",
    "_extract_spf_residual_metrics",
    "_exec_domain_workflow",
]
