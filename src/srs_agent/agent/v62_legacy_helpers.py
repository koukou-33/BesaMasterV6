"""BesaMaster v6.2 旧轨辅助原语（事件发射、范围/指标解析、SQL 组装与单调用执行，从 `v62_legacy_nodes.py` 拆分）。"""

from __future__ import annotations

import re
from typing import Any

from ..cancel import get_active_cancel_token
from ..data.duckdb_session import bind_primary_metric_view, open_session_duckdb
from ..data.header_norm import sql_ident
from ..data.waveform import extract_causal_coupling_series
from ..knowledge.causal_graph import find_causal_graph_for_metric
from ..schemas import (
    AnalyzeSeriesOp,
    ChartType,
    ComputeStatsOp,
    DatasetAsset,
    DrillLevel,
    EvidenceType,
    HypothesisStatus,
    IntentParseResult,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
)
from ..tools.analyze_series import run_analyze_series
from ..tools.compute_stats import run_compute_stats
from ..tools.drilldown_and_sql import run_explain_result, run_safe_sql_tool
from ..tools.inspect_schema import run_inspect_schema
from ..tools.joint_analysis import run_joint_ambr_analysis
from ..tools.registry import ToolRuntime
from ..tools.render_chart import render_causal_coupling_chart, run_render_chart
from ..tools.search_knowledge import run_search_knowledge
from .state import AgentGraphState, PlannedToolCall


def emit_turn_event(
    event_name: str,
    state: AgentGraphState | dict[str, Any],
    *,
    node: str,
    step_no: int = 0,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """延迟绑定至 `harness_nodes.emit_turn_event`，避免循环导入并保留测试 monkeypatch 兼容性。"""
    from .harness_nodes import emit_turn_event as _emit_turn_event

    return _emit_turn_event(
        event_name,
        state,
        node=node,
        step_no=step_no,
        payload=payload,
    )


def get_cached_dataset_physical_meta(
    rt: ToolRuntime,
    dataset_ids: list[str],
) -> tuple[list[str], set[str], int]:
    """延迟绑定至 `harness_nodes.get_cached_dataset_physical_meta`，避免循环导入并保留缓存共享。"""
    from .harness_nodes import get_cached_dataset_physical_meta as _get_meta

    return _get_meta(rt, dataset_ids)


def build_execution_scope(
    *,
    memory: SessionWorkingMemory,
    base_session_scope: ScopeFilter,
    scope_override: ScopeFilter | None,
    intent: IntentParseResult,
) -> ScopeFilter:
    """构建确定性工具执行 ScopeFilter：
    融合会话全局约束（如 exclude_values 哨兵剔除）、M2 FocusFrame 时间/时隙/RB 焦点与本轮显式 scope_override；
    保持跨小区对比时 cell_keys 不被单边截断，确保双小区 DiD 完整可见且 T3->T4->T6 scope_hash 100% 恒定。
    """
    merged = base_session_scope.model_dump()
    for fld, vals in memory.background.scope_constraints.exclude_values.items():
        cur_vals = list(merged.get("exclude_values", {}).get(fld, []))
        for v in vals:
            if v not in cur_vals:
                cur_vals.append(v)
        merged.setdefault("exclude_values", {})[fld] = cur_vals

    if memory.active_plan is not None:
        f = memory.active_plan.focus
        if f.wall_time_range is not None and not intent.unparsed_time_warning:
            merged["wall_time_range"] = f.wall_time_range
        if f.slot_range is not None:
            merged["slot_range"] = f.slot_range
        if f.rb_range is not None:
            merged["rb_range"] = f.rb_range

    if intent.detected_time_range is not None and merged.get("wall_time_range") is None:
        merged["wall_time_range"] = intent.detected_time_range

    if scope_override is not None:
        for k, v in scope_override.model_dump(exclude_defaults=True).items():
            merged[k] = v

    return ScopeFilter.model_validate(merged)


def resolve_target_dataset_ids(
    intent: IntentParseResult,
    mounts: list[SessionDatasetMount],
) -> list[str]:
    b = intent.dataset_bindings
    if "A" in b and "B" in b:
        return [b["A"], b["B"]]
    if b:
        return list(b.values())
    return [m.dataset_id for m in mounts if m.enabled]


def resolve_target_metrics(
    rt: ToolRuntime,
    question: str,
    intent: IntentParseResult,
    memory: SessionWorkingMemory,
    *,
    datasets: list[DatasetAsset] | None = None,
    available_cols: set[str] | None = None,
) -> list[str]:
    if intent.target_metrics:
        if available_cols:
            # 将通用别名列对齐至实际存在列（如 schRank vs schedRank / instBfSinrGain[0]）
            aligned = rt.catalog.extract_metrics_for_datasets(
                question, datasets, available_cols=available_cols
            )
            if aligned and not any(m in available_cols for m in intent.target_metrics):
                intent.target_metrics = list(aligned)
                return aligned
        return list(intent.target_metrics)
    found = rt.catalog.extract_metrics_for_datasets(
        question, datasets, available_cols=available_cols
    )
    if found:
        intent.target_metrics = list(found)
        return found
    if memory.active_plan and memory.active_plan.focus.target_metrics:
        intent.target_metrics = list(memory.active_plan.focus.target_metrics)
        intent.inherited_from_context = True
        return list(memory.active_plan.focus.target_metrics)
    has_l1 = any("l1_srs" in (d.source_types or []) for d in (datasets or []))
    has_l2 = any("l2_537" in (d.source_types or []) for d in (datasets or []))
    if has_l2 and not has_l1:
        l2_cands = [
            c
            for c in ("schRank", "schedRank", "bler", "harqNackFlag", "tb0SchMcs", "dlMcs", "allocRbNum")
            if (available_cols is None or c in available_cols)
        ]
        if l2_cands:
            return l2_cands[:3]
    return ["usrRsrp", "srsUeNiDb", "preSinr"]


def _build_l2_rank_error_cross_sql(
    avail_cols: set[str],
    question: str,
) -> tuple[str, str]:
    """为纯 L2 537 条件交叉查询（如 '调度rank高(>1)，误码也高'）构造安全只读 SQL（IB-08）。"""
    rank_col = next((c for c in ("schRank", "schedRank", "suRank") if c in avail_cols), None)
    bler_col = next((c for c in ("bler", "dlBler", "tb0Bler", "ulBler", "iBler") if c in avail_cols), None)
    nack_col = next((c for c in ("harqNackFlag", "tb0AckNack") if c in avail_cols), None)
    err_col = "schErrCode" if "schErrCode" in avail_cols else None

    m_thr = re.search(r"[>＞]\s*(\d+)", question)
    rank_thr = int(m_thr.group(1)) if m_thr else 1

    if not rank_col:
        return (
            "SELECT cell_key, COUNT(*) AS cnt FROM v_l2_537_valid GROUP BY cell_key LIMIT 20",
            "L2 537 小区样本盘点",
        )

    rq = sql_ident(rank_col)
    agg_exprs = [
        "COUNT(*) AS total_cnt",
        f"ROUND(AVG(TRY_CAST({rq} AS DOUBLE)), 3) AS avg_rank",
    ]
    if bler_col:
        bq = sql_ident(bler_col)
        agg_exprs.extend(
            [
                f"ROUND(AVG(TRY_CAST({bq} AS DOUBLE)), 4) AS avg_bler",
                f"ROUND(QUANTILE_CONT(TRY_CAST({bq} AS DOUBLE), 0.50), 4) AS p50_bler",
                f"ROUND(QUANTILE_CONT(TRY_CAST({bq} AS DOUBLE), 0.95), 4) AS p95_bler",
                f"SUM(CASE WHEN TRY_CAST({bq} AS DOUBLE) > (CASE WHEN (SELECT MAX(TRY_CAST({bq} AS DOUBLE)) FROM v_l2_537_valid) > 1.5 THEN 10.0 ELSE 0.1 END) THEN 1 ELSE 0 END) AS high_bler_cnt",
                f"ROUND(100.0 * AVG(CASE WHEN TRY_CAST({bq} AS DOUBLE) > (CASE WHEN (SELECT MAX(TRY_CAST({bq} AS DOUBLE)) FROM v_l2_537_valid) > 1.5 THEN 10.0 ELSE 0.1 END) THEN 1.0 ELSE 0.0 END), 2) AS high_bler_pct",
            ]
        )
    if nack_col:
        nq = sql_ident(nack_col)
        nack_cond = (
            f"(TRY_CAST({nq} AS DOUBLE) > 0 "
            f"OR UPPER(TRIM(CAST({nq} AS VARCHAR))) IN ('NACK', 'NAK', 'ERR', 'FAIL', 'TRUE'))"
        )
        agg_exprs.extend(
            [
                f"SUM(CASE WHEN {nack_cond} THEN 1 ELSE 0 END) AS nack_cnt",
                f"ROUND(100.0 * AVG(CASE WHEN {nack_cond} THEN 1.0 ELSE 0.0 END), 2) AS nack_pct",
            ]
        )
    if err_col:
        eq = sql_ident(err_col)
        agg_exprs.extend(
            [
                f"SUM(CASE WHEN {eq} IS NOT NULL AND TRIM(CAST({eq} AS VARCHAR)) NOT IN ('0', '0x0', '0X0', '') THEN 1 ELSE 0 END) AS err_code_cnt",
                f"ROUND(100.0 * AVG(CASE WHEN {eq} IS NOT NULL AND TRIM(CAST({eq} AS VARCHAR)) NOT IN ('0', '0x0', '0X0', '') THEN 1.0 ELSE 0.0 END), 2) AS err_code_pct",
            ]
        )

    sql = (
        f"SELECT CASE WHEN TRY_CAST({rq} AS DOUBLE) > {rank_thr} THEN 'rank>{rank_thr}(高Rank)' "
        f"ELSE 'rank<={rank_thr}(低Rank)' END AS rank_group, "
        f"{', '.join(agg_exprs)} "
        f"FROM v_l2_537_valid WHERE {rq} IS NOT NULL GROUP BY rank_group ORDER BY rank_group"
    )
    purpose = f"L2 537 调度 {rank_col}>{rank_thr} 与误码/BLER/NACK 分组交叉对比"
    return sql, purpose


def _format_ui_focus_summary(memory: SessionWorkingMemory) -> str:
    if memory.active_plan is None:
        return "全局范围"
    f = memory.active_plan.focus
    parts: list[str] = []
    if f.target_metrics:
        parts.append("/".join(f.target_metrics[:3]))
    if f.wall_time_range and (f.wall_time_range[0] or f.wall_time_range[1]):
        parts.append(f"{f.wall_time_range[0] or '起点'}~{f.wall_time_range[1] or '终点'}")
    elif f.slot_range:
        parts.append(f"slot {f.slot_range[0]}~{f.slot_range[1]}")
    if f.event_anchor and f.event_anchor.sfn is not None:
        parts.append(f"SFN {f.event_anchor.sfn}")
    stage_zh = {
        "OBSERVE": "全局观测",
        "LOCALIZE": "异常定位",
        "CAUSAL_DEEP_DIVE": "因果深挖",
        "HYPOTHESIS_REFINEMENT": "假设精炼",
    }
    parts.append(stage_zh.get(f.stage.value, f.stage.value))
    return " · ".join(parts)


def _build_plan_updated_payload(memory: SessionWorkingMemory, plan_action: str) -> dict[str, Any]:
    plan = memory.active_plan
    if plan is None:
        return {}
    done_steps = sum(1 for s in plan.plan_steps if s.status in ("COMPLETED", "SKIPPED_REUSED"))
    cur_title = plan.plan_steps[-1].title if plan.plan_steps else plan.problem_statement
    hyp_counts = {st.value: 0 for st in HypothesisStatus}
    for h in plan.hypothesis_ledger:
        hyp_counts[h.status.value] = hyp_counts.get(h.status.value, 0) + 1
    return {
        "plan_id": plan.plan_id,
        "plan_action": plan_action,
        "problem_statement": plan.problem_statement,
        "focus": plan.focus.model_dump(mode="json"),
        "linked_plan_ids": list(plan.linked_plan_ids),
        "steps_progress": {
            "completed": done_steps,
            "total": len(plan.plan_steps),
            "current_title": cur_title,
        },
        "hypothesis_counts": hyp_counts,
        "ui_focus_summary": _format_ui_focus_summary(memory),
    }


def _evidence_to_planned_call(
    *,
    call_id: str,
    ev: EvidenceType,
    question: str,
    intent: IntentParseResult,
    ds_ids: list[str],
    metrics: list[str],
    scope: ScopeFilter,
    changepoint_markers: list[dict[str, Any]] | None = None,
    rationale: str = "",
    avail_cols: set[str] | None = None,
    has_l1: bool = True,
    has_l2: bool = False,
) -> PlannedToolCall:
    grain = intent.start_grain
    if ev == EvidenceType.SCHEMA_OVERVIEW:
        return PlannedToolCall(
            call_id=call_id,
            tool_name="inspect_schema",
            dataset_ids=ds_ids,
            drill_level=DrillLevel.CELL,
            scope_override=scope,
            expected_evidence=ev,
            rationale=rationale or "盘点数据集结构与覆盖度",
        )
    if ev == EvidenceType.JOINT_L1_L2_ANALYSIS:
        # IB-05 (J03)：若问句同时要求按 AMBR 看特性生效与 rank/MCS/谱效/权值趋势，使用 full 模式同步产出 rank/MCS 时序图
        focus_mode = (
            "feature_activation"
            if (
                intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
                and not re.search(r"rank|mcs|谱效|权值|吞吐|速率", question, re.IGNORECASE)
            )
            else "full"
        )
        return PlannedToolCall(
            call_id=call_id,
            tool_name="joint_ambr_analysis",
            op=focus_mode,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=grain,
            scope_override=scope,
            extra_params={"focus_mode": focus_mode},
            expected_evidence=ev,
            rationale=rationale or "执行 L2 537 + L1 SRS AMBR 拉齐联合分析",
        )
    if ev in (
        EvidenceType.STATS_SUMMARY,
        EvidenceType.GROUP_COMPARISON,
        EvidenceType.CONFOUNDER_CHECK,
        EvidenceType.STRATIFIED_COMPARISON,
        EvidenceType.SUBGROUP_RANK,
        EvidenceType.ACTIVATION_RATIO,
    ):
        op_map = {
            EvidenceType.STATS_SUMMARY: ComputeStatsOp.SUMMARY.value,
            EvidenceType.GROUP_COMPARISON: ComputeStatsOp.COMPARE_GROUPS.value,
            EvidenceType.CONFOUNDER_CHECK: ComputeStatsOp.CHECK_CONFOUNDERS.value,
            EvidenceType.STRATIFIED_COMPARISON: ComputeStatsOp.STRATIFY_COMPARE.value,
            EvidenceType.SUBGROUP_RANK: ComputeStatsOp.RANK_SUBGROUPS.value,
            EvidenceType.ACTIVATION_RATIO: ComputeStatsOp.ACTIVATION_RATIO.value,
        }
        is_tf_ni = bool(
            re.search(r"时频域|时频|符号级|symIdx|干扰分布", question, re.IGNORECASE)
        )
        is_per_ambr_l1 = (
            intent.matched_playbook_id != "cross_layer_l1_l2_v1"
            and bool(re.search(r"ambr", question, re.IGNORECASE))
            and (has_l1 and has_l2)
        )
        eff_grain = (
            DrillLevel.SOUNDING_ROUND
            if ev == EvidenceType.ACTIVATION_RATIO
            else (
                DrillLevel.CELL
                if ev in (EvidenceType.CONFOUNDER_CHECK, EvidenceType.STRATIFIED_COMPARISON)
                else (
                    DrillLevel.SYM_RB
                    if (ev == EvidenceType.SUBGROUP_RANK and is_tf_ni and not is_per_ambr_l1)
                    else grain
                )
            )
        )
        extra_p: dict[str, Any] = {}
        if ev == EvidenceType.SUBGROUP_RANK:
            if is_per_ambr_l1:
                extra_p["group_by"] = "ambr"
            elif is_tf_ni:
                extra_p["group_by"] = "symIdx"
        return PlannedToolCall(
            call_id=call_id,
            tool_name="compute_stats",
            op=op_map[ev],
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=eff_grain,
            scope_override=scope,
            extra_params=extra_p,
            expected_evidence=ev,
            rationale=rationale or f"执行统计计算 ({op_map[ev]})",
        )
    if ev in (
        EvidenceType.SERIES_PROFILE,
        EvidenceType.CHANGEPOINT_SCAN,
        EvidenceType.METRIC_COUPLING,
    ):
        op_s = {
            EvidenceType.SERIES_PROFILE: AnalyzeSeriesOp.PROFILE.value,
            EvidenceType.CHANGEPOINT_SCAN: AnalyzeSeriesOp.CHANGEPOINT.value,
            EvidenceType.METRIC_COUPLING: AnalyzeSeriesOp.COUPLING.value,
        }[ev]
        return PlannedToolCall(
            call_id=call_id,
            tool_name="analyze_series",
            op=op_s,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=grain,
            scope_override=scope,
            expected_evidence=ev,
            rationale=rationale or f"执行时序分析 ({op_s})",
        )
    if ev in (
        EvidenceType.CDF_CHART,
        EvidenceType.SCATTER_CHART,
        EvidenceType.HEATMAP_CHART,
        EvidenceType.PIE_CHART,
        EvidenceType.BAR_CHART,
    ):
        ct = {
            EvidenceType.CDF_CHART: ChartType.CDF.value,
            EvidenceType.SCATTER_CHART: ChartType.SCATTER.value,
            EvidenceType.HEATMAP_CHART: ChartType.HEATMAP.value,
            EvidenceType.PIE_CHART: ChartType.PIE.value,
            EvidenceType.BAR_CHART: ChartType.BAR.value,
        }[ev]
        cat_field: str | None = None
        is_feat = (
            intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
            or PrimaryIntent.FEATURE_AUDIT in intent.secondary_intents
        )
        if ct == ChartType.BAR.value and is_feat:
            cat_field = "spf_off_reasons"
        elif ct == ChartType.PIE.value and is_feat:
            cat_field = "codeUsrSpfFlag"
        is_per_ambr_chart = (
            intent.matched_playbook_id != "cross_layer_l1_l2_v1"
            and bool(re.search(r"ambr", question, re.IGNORECASE))
            and (has_l1 and has_l2)
            and ct in (ChartType.SCATTER.value, ChartType.HEATMAP.value, ChartType.CDF.value)
        )
        hm_grain = (
            DrillLevel.SYM_RB
            if (
                ct == ChartType.HEATMAP.value
                and (
                    re.search(r"时频域|时频|符号级|symIdx|干扰分布", question, re.IGNORECASE)
                    or (
                        is_per_ambr_chart
                        and bool(re.search(r"分布", question))
                        and (
                            bool(re.search(r"干扰|底噪|ni\b", question, re.IGNORECASE))
                            or (metrics and "ni" in str(metrics[0]).lower())
                        )
                    )
                )
            )
            else grain
        )
        return PlannedToolCall(
            call_id=call_id,
            tool_name="render_chart",
            op=ct,
            dataset_ids=ds_ids,
            metrics=[metrics[0]] if metrics else ["usrRsrp"],
            drill_level=hm_grain,
            scope_override=scope,
            extra_params={
                "category_field": cat_field,
                "changepoint_markers": changepoint_markers if ct == ChartType.SCATTER.value else None,
                "facet_col": "ambr" if is_per_ambr_chart else None,
            },
            expected_evidence=ev,
            rationale=rationale or f"渲染证据图表 ({ct})",
        )
    if ev == EvidenceType.EVIDENCE_DRILLDOWN:
        m_rec = re.search(r"record_id\s*=?\s*(\d+)", question, re.IGNORECASE)
        rec_id = int(m_rec.group(1)) if m_rec else None
        return PlannedToolCall(
            call_id=call_id,
            tool_name="explain_result",
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=DrillLevel.RECORD,
            scope_override=scope,
            extra_params={"record_id": rec_id},
            expected_evidence=ev,
            rationale=rationale or "单点记录与稀疏长数组微观回查",
        )
    if ev == EvidenceType.KNOWLEDGE_RETRIEVAL:
        kb_sources = ["l2_537"] if (has_l2 and not has_l1) else (["l1_srs", "l2_537"] if has_l2 else ["l1_srs"])
        return PlannedToolCall(
            call_id=call_id,
            tool_name="search_knowledge",
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=DrillLevel.CELL,
            extra_params={"query": question, "source_types": kb_sources, "top_k": 5},
            expected_evidence=ev,
            rationale=rationale or "检索第一性原理与字段规格知识库",
        )
    if has_l2 and not has_l1:
        sql_txt, sql_purpose = _build_l2_rank_error_cross_sql(avail_cols or set(), question)
    else:
        sql_txt = "SELECT cell_key, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY cell_key"
        sql_purpose = "默认小区盘点"
    return PlannedToolCall(
        call_id=call_id,
        tool_name="run_safe_sql",
        dataset_ids=ds_ids,
        drill_level=DrillLevel.CELL,
        scope_override=scope,
        extra_params={
            "sql": sql_txt,
            "purpose": sql_purpose,
        },
        expected_evidence=ev,
        rationale=rationale or f"执行安全只读 SQL ({sql_purpose})",
    )


def _execute_metric_coupling_call(
    *,
    rt: ToolRuntime,
    question: str,
    analysis_id: str,
    intent: IntentParseResult,
    mounts: list[SessionDatasetMount],
    scope: ScopeFilter,
    ds_ids: list[str],
    metrics: list[str],
    drill_level: DrillLevel,
    force_round2_checks: list[str] | None = None,
) -> tuple[ToolArtifact, list[ToolArtifact], dict[str, Any]]:
    """执行 METRIC_COUPLING（支持双指标配对 + 1-to-N 因果深挖 Round 1/Round 2 + 同步堆叠图）。
    动态通过 `srs_agent.agent.graph.evaluate_causal_hypotheses` 查找评估函数，100% 兼容外部 monkeypatch 测试！
    """
    from . import graph as _graph_mod

    eval_hyp_fn = _graph_mod.evaluate_causal_hypotheses

    ds_objs = [ds for did in ds_ids if (ds := rt.db.get_dataset(did)) is not None]
    _, avail_cols_hint, _ = get_cached_dataset_physical_meta(rt, ds_ids)
    explicit_in_q = rt.catalog.extract_metrics_for_datasets(
        question,
        ds_objs,
        available_cols=avail_cols_hint or None,
    )
    is_open_co_move = bool(
        re.search(
            r"(有没有什么指标|什么指标|哪些指标|其他指标|关联指标|跟随|一起变|同时变|共同变|伴随"
            r"|(?:和|与|跟)什么(?:相关|有关)|相关(?:因素|指标)"
            r"|是?开关(?:变化|翻转)?还是(?:测量|信道)|(?:测量|信道)(?:变化)?还是开关"
            r"|可能是什么引起|什么引起|什么导致|什么原因导致|进一步挖掘|挖掘.{0,8}(?:因果|关系)|根因|因果)",
            question,
            re.IGNORECASE,
        )
    )
    if len(explicit_in_q) >= 2 and not is_open_co_move and not force_round2_checks:
        art = run_analyze_series(
            rt,
            op=AnalyzeSeriesOp.COUPLING,
            dataset_ids=ds_ids,
            metrics=explicit_in_q[:2],
            drill_level=drill_level,
            mounts=mounts,
            scope=scope,
            event_anchor=intent.resolved_event_anchor,
            scan_all=False,
        )
        extra_pair_arts: list[ToolArtifact] = []
        pair_ctx: dict[str, Any] = {}
        pair_coup = dict(art.summary_dict.get("coupling") or {})
        if pair_coup.get("mode") == "pairwise_coupling" and art.row_count > 0:
            mx = str(pair_coup.get("metric_x") or explicit_in_q[0])
            my = str(pair_coup.get("metric_y") or explicit_in_q[1])
            per_cell_keys = sorted((pair_coup.get("per_cell") or {}).keys())
            t_cell = per_cell_keys[0] if per_cell_keys else None
            p_cell = per_cell_keys[1] if len(per_cell_keys) >= 2 else None
            try:
                sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
                ds_target = ds_ids[0] if ds_ids else None
                ds_obj = rt.db.get_dataset(ds_target) if ds_target else None
                scs_khz = int(getattr(ds_obj, "scs_khz", 30) or 30)
                with open_session_duckdb(
                    rt.db,
                    dataset_ids=ds_ids,
                    mounts=mounts,
                    scope=scope,
                    catalog_sentinels=sentinels_map,
                    threads=rt.settings.duckdb_threads,
                    memory_limit=rt.settings.duckdb_memory_limit,
                ) as (con, meta):
                    _, avail = bind_primary_metric_view(con, meta, [mx, my])
                    if mx in avail and my in avail:
                        series_bundle = extract_causal_coupling_series(
                            con,
                            primary_metric=mx,
                            target_cell=t_cell,
                            event_frame_seq=None,
                            top_metrics=[my],
                            peer_cell=p_cell,
                            window_frames=0,
                            max_points=600,
                            dataset_id=ds_target,
                            scs_khz=scs_khz,
                            available_cols=avail,
                        )
                        rho_s = pair_coup.get("spearman_rho")
                        sub_txt = (
                            f"同轴双指标趋势对照 · 全局 Spearman ρ={rho_s}"
                            if rho_s is not None
                            else "同轴双指标趋势对照"
                        )
                        chart_art = render_causal_coupling_chart(
                            rt,
                            series_bundle=series_bundle,
                            dataset_ids=ds_ids,
                            title=f"{mx} 与 {my} 双指标同轴联动趋势图",
                            subtitle=sub_txt,
                            drill_level=drill_level,
                            mounts=mounts,
                            scope=scope,
                            scs_khz=scs_khz,
                        )
                        extra_pair_arts.append(chart_art)
                        pair_ctx["causal_chart_artifact_id"] = chart_art.artifact_id
            except Exception as exc:
                rt.logger.emit(
                    "agent_trace",
                    "pairwise_coupling_chart_failed",
                    {"analysis_id": analysis_id, "error": str(exc)},
                )
        return art, extra_pair_arts, pair_ctx

    anchor_m = (
        (intent.resolved_event_anchor or {}).get("metric")
        or (metrics[0] if metrics else "taValue")
    )

    r1_art = run_analyze_series(
        rt,
        op=AnalyzeSeriesOp.COUPLING,
        dataset_ids=ds_ids,
        metrics=[str(anchor_m)],
        drill_level=drill_level,
        mounts=mounts,
        scope=scope,
        event_anchor=intent.resolved_event_anchor,
        scan_all=True,
    )
    r1_coup = dict(r1_art.summary_dict.get("coupling") or {})
    active_art = r1_art
    active_coup = r1_coup
    hypothesis_rounds = 1
    causal_eval: dict[str, Any] | None = None
    graph_id: str | None = None

    primary_metric = str(r1_coup.get("primary_metric") or r1_coup.get("anchor_metric") or anchor_m)
    causal_graph = find_causal_graph_for_metric(
        primary_metric,
        knowledge_dir=rt.settings.knowledge_dir,
    )
    if causal_graph is not None and r1_coup.get("mode") == "co_moving_scan":
        graph_id = str(causal_graph.get("id") or "")
        causal_eval = eval_hyp_fn(causal_graph, r1_coup, round2_evidence=None)
        followup = (causal_eval or {}).get("followup_plan") or {}
        if followup.get("should_run_round2") or force_round2_checks:
            tok = get_active_cancel_token()
            if tok is not None:
                tok.check()

            focus_metrics = list(
                dict.fromkeys(
                    [
                        str(m)
                        for m in (
                            list(followup.get("focus_metrics") or [])
                            + list(followup.get("check_discrete") or [])
                            + list(force_round2_checks or [])
                        )
                        if m
                    ]
                )
            )
            focus_arrays = list(
                dict.fromkeys([str(a) for a in (followup.get("focus_arrays") or []) if a])
            )
            r2_art = run_analyze_series(
                rt,
                op=AnalyzeSeriesOp.COUPLING,
                dataset_ids=ds_ids,
                metrics=[str(anchor_m)],
                drill_level=drill_level,
                mounts=mounts,
                scope=scope,
                event_anchor=intent.resolved_event_anchor,
                scan_all=True,
                peer_cell=r1_coup.get("peer_cell"),
                focus_metrics=focus_metrics or None,
                focus_arrays=focus_arrays or None,
            )
            hypothesis_rounds = 2
            r2_coup = dict(r2_art.summary_dict.get("coupling") or {})
            causal_eval = eval_hyp_fn(causal_graph, r1_coup, round2_evidence=r2_coup)
            active_art = r2_art
            active_coup = r2_coup

        top_h = (causal_eval or {}).get("top_hypothesis") or {}
        rt.logger.emit(
            "agent_trace",
            "causal_hypothesis_loop",
            {
                "analysis_id": analysis_id,
                "graph_id": graph_id,
                "primary_metric": primary_metric,
                "hypothesis_rounds": hypothesis_rounds,
                "top_hypothesis_id": top_h.get("id"),
                "top_hypothesis_status": top_h.get("status"),
                "round2_triggered": hypothesis_rounds >= 2,
                "followup_reason": ((causal_eval or {}).get("followup_plan") or {}).get("reason"),
            },
        )

    extra_arts: list[ToolArtifact] = []
    causal_chart_id: str | None = None
    if (
        active_coup.get("mode") == "co_moving_scan"
        and active_coup.get("target_cell")
        and active_coup.get("event_frame_seq") is not None
    ):
        chart_metrics: list[str] = []
        seen_cm: set[str] = {primary_metric}

        def _add_cm(m_cand: Any) -> None:
            ms = str(m_cand or "").strip()
            if ms and ms not in seen_cm and len(chart_metrics) < 3:
                seen_cm.add(ms)
                chart_metrics.append(ms)

        for ll in active_coup.get("lead_lag_analysis") or []:
            if ll.get("temporal_role") == "LEADING":
                _add_cm(ll.get("metric"))
        for tr in active_coup.get("threshold_rules") or []:
            _add_cm(tr.get("metric"))
        for dd in active_coup.get("did_comparison") or []:
            if dd.get("did_pattern") in ("common_drift_threshold_gap", "cell_exclusive_jump"):
                _add_cm(dd.get("metric"))
        for cm_item in active_coup.get("co_moving_metrics") or []:
            _add_cm(cm_item.get("metric"))

        if chart_metrics:
            try:
                sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
                ds_target = ds_ids[0] if ds_ids else None
                ds_obj = rt.db.get_dataset(ds_target) if ds_target else None
                scs_khz = int(getattr(ds_obj, "scs_khz", 30) or 30)
                lead_lag_map = {
                    str(x["metric"]): x
                    for x in (active_coup.get("lead_lag_analysis") or [])
                    if isinstance(x, dict) and x.get("metric")
                }
                did_map = {
                    str(x["metric"]): x
                    for x in (active_coup.get("did_comparison") or [])
                    if isinstance(x, dict) and x.get("metric")
                }
                with open_session_duckdb(
                    rt.db,
                    dataset_ids=ds_ids,
                    mounts=mounts,
                    scope=scope,
                    catalog_sentinels=sentinels_map,
                    threads=rt.settings.duckdb_threads,
                    memory_limit=rt.settings.duckdb_memory_limit,
                ) as (con, meta):
                    _, avail = bind_primary_metric_view(con, meta, [primary_metric, *chart_metrics])
                    valid_chart_metrics = [m for m in chart_metrics if m in avail]
                    if valid_chart_metrics and primary_metric in avail:
                        series_bundle = extract_causal_coupling_series(
                            con,
                            primary_metric=primary_metric,
                            target_cell=str(active_coup["target_cell"]),
                            event_frame_seq=int(active_coup["event_frame_seq"]),
                            top_metrics=valid_chart_metrics,
                            peer_cell=active_coup.get("peer_cell"),
                            window_frames=200,
                            max_points=600,
                            threshold_info=active_coup.get("threshold_rules") or None,
                            dataset_id=ds_target,
                            scs_khz=scs_khz,
                            available_cols=avail,
                            lead_lag_map=lead_lag_map,
                            did_map=did_map,
                        )
                        top_h_title = ((causal_eval or {}).get("top_hypothesis") or {}).get("title")
                        chart_art = render_causal_coupling_chart(
                            rt,
                            series_bundle=series_bundle,
                            dataset_ids=ds_ids,
                            title=f"{primary_metric} 双小区同步因果联动分析",
                            subtitle=str(top_h_title) if top_h_title else None,
                            drill_level=drill_level,
                            mounts=mounts,
                            scope=scope,
                            scs_khz=scs_khz,
                        )
                        extra_arts.append(chart_art)
                        causal_chart_id = chart_art.artifact_id
            except Exception as exc:
                rt.logger.emit(
                    "agent_trace",
                    "causal_coupling_chart_failed",
                    {"analysis_id": analysis_id, "error": str(exc)},
                )

    c_ctx: dict[str, Any] = {
        "hypothesis_rounds": hypothesis_rounds,
        "causal_graph_id": graph_id,
        "causal_evaluation": causal_eval,
        "causal_chart_artifact_id": causal_chart_id,
    }
    return active_art, extra_arts, c_ctx


def _execute_single_planned_call(
    *,
    rt: ToolRuntime,
    call: PlannedToolCall,
    question: str,
    analysis_id: str,
    intent: IntentParseResult,
    mounts: list[SessionDatasetMount],
    default_scope: ScopeFilter,
) -> tuple[ToolArtifact, list[ToolArtifact], dict[str, Any]]:
    eff_scope = call.scope_override or default_scope
    ds_ids = call.dataset_ids
    metrics = call.metrics or ["usrRsrp", "srsUeNiDb", "preSinr"]

    if call.tool_name == "inspect_schema":
        return run_inspect_schema(rt, dataset_ids=ds_ids, mounts=mounts, scope=eff_scope), [], {}

    if call.tool_name == "joint_ambr_analysis":
        focus_mode = str(call.extra_params.get("focus_mode") or call.op or "full")
        art, extras = run_joint_ambr_analysis(
            rt,
            dataset_ids=ds_ids,
            mounts=mounts,
            scope=eff_scope,
            focus_mode=focus_mode,
        )
        return art, extras, {}

    if call.tool_name == "compute_stats":
        op_enum = ComputeStatsOp(call.op or ComputeStatsOp.SUMMARY.value)
        art = run_compute_stats(
            rt,
            op=op_enum,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=call.drill_level,
            group_by=call.extra_params.get("group_by"),
            mounts=mounts,
            scope=eff_scope,
        )
        return art, [], {}

    if call.tool_name == "analyze_series":
        op_s = AnalyzeSeriesOp(call.op or AnalyzeSeriesOp.PROFILE.value)
        if op_s == AnalyzeSeriesOp.COUPLING:
            return _execute_metric_coupling_call(
                rt=rt,
                question=question,
                analysis_id=analysis_id,
                intent=intent,
                mounts=mounts,
                scope=eff_scope,
                ds_ids=ds_ids,
                metrics=metrics,
                drill_level=call.drill_level,
                force_round2_checks=call.extra_params.get("force_round2_checks"),
            )
        art = run_analyze_series(
            rt,
            op=op_s,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=call.drill_level,
            mounts=mounts,
            scope=eff_scope,
        )
        return art, [], {}

    if call.tool_name == "render_chart":
        ct = ChartType(call.op or ChartType.SCATTER.value)
        art = run_render_chart(
            rt,
            chart_type=ct,
            dataset_ids=ds_ids,
            metric=metrics[0],
            drill_level=call.drill_level,
            category_field=call.extra_params.get("category_field"),
            mounts=mounts,
            scope=eff_scope,
            changepoint_markers=call.extra_params.get("changepoint_markers"),
            facet_col=call.extra_params.get("facet_col"),
        )
        return art, [], {}

    if call.tool_name == "explain_result":
        art = run_explain_result(
            rt,
            dataset_ids=ds_ids,
            record_id=call.extra_params.get("record_id"),
            slot_range=eff_scope.slot_range,
            rb_range=eff_scope.rb_range,
            mounts=mounts,
            scope=eff_scope,
        )
        return art, [], {}

    if call.tool_name == "search_knowledge":
        art = run_search_knowledge(
            rt,
            query=str(call.extra_params.get("query") or question),
            source_types=list(call.extra_params.get("source_types") or ["l1_srs"]),
            top_k=int(call.extra_params.get("top_k") or 5),
        )
        return art, [], {}

    art = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        sql=str(
            call.extra_params.get("sql")
            or "SELECT cell_key, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY cell_key"
        ),
        purpose=str(call.extra_params.get("purpose") or "默认小区盘点"),
        mounts=mounts,
        scope=eff_scope,
    )
    return art, [], {}
