"""LangGraph 五节点有状态环图核心节点与条件边路由实现（v6.2）。

五节点闭环架构：
- Node 1 (`interpret_and_update_plan_node`)：前置红线 RL-1~RL-4 + 在线 LLM 解释器/离线规划器 + 更新 M1/M2/M3 + 后置红线 RL-5/RL-6
- Node 2 (`harness_planner_node`)：四段式 ContextAssembler + Tier-0/1/2 三档产物复用 + 跨计划关联 + 原生 interrupt() HITL 挂起恢复
- Node 3 (`execute_tools_node`)：前置 window_slots 变焦感知判重 + RAM 缓存记账 + DuckDB <50ms 强中断 + 假设账本/变点写回
- Node 4 (`closure_gate_node`)：0-LLM 五维确定性环路验收（PASS / LOOPBACK_TO_PLANNER / BUDGET_FREEZE）
- Node 5 (`synthesize_and_verify_node`)：全意图双层受控 {{claim:id}} 合成 + RF 频段/事实复合豁免 + <=2 轮自修复环
"""

from __future__ import annotations

from collections.abc import Callable
import contextvars
import datetime as dt
import hashlib
import inspect
from pathlib import Path
import re
import time
from typing import Any, Literal

import duckdb
from langgraph.config import get_stream_writer
from langgraph.types import interrupt

from ..cancel import OperationCancelledError, get_active_cancel_token
from ..data.duckdb_session import _SCHEMA_CACHE, bind_primary_metric_view, open_session_duckdb
from ..data.header_norm import sql_ident
from ..data.waveform import extract_causal_coupling_series
from ..knowledge.causal_graph import find_causal_graph_for_metric
from ..knowledge.playbook import PlaybookLibrary
from ..knowledge.skills import SKILL_IDS, SkillRegistry, run_load_skill
from ..llm.client import InternalLLMClient
from ..logging_ctx import (
    bind_log_context,
    get_turn_llm_usage,
    get_turn_prompt_cache_hit_tokens,
)
from ..reporting.renderer import render_final_report_markdown
from ..reporting.templates_by_intent import sanitize_chat_summary_text
from ..safe_sql import UnsafeSqlError
from ..schemas import (
    AnalysisContext,
    AnalyzeSeriesOp,
    ArtifactRef,
    BudgetConfig,
    ChartType,
    ClaimableMetric,
    ComputeStatsOp,
    ConclusionKind,
    ConclusionProposal,
    DatasetAsset,
    DomainFact,
    DrillLevel,
    EvidenceType,
    FactCategory,
    FinalReport,
    FocusFrame,
    GoalItem,
    HypothesisStatus,
    InputInterpretationResult,
    IntentParseResult,
    InvestigationPlan,
    InvestigationStage,
    PlanAction,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
    compute_scope_hash,
    safe_json_dumps,
    sanitize_json_value,
)
from ..tools.analyze_series import run_analyze_series
from ..tools.compute_stats import run_compute_stats
from ..tools.discover_workspace import run_discover_workspace
from ..tools.drilldown_and_sql import (
    _UWTIME_GUARD_GUIDANCE,
    SqlColumnNotFoundError,
    _open_session_duckdb_compat,
    build_small_group_auto_deltas,
    extract_queried_entity_whitelist,
    is_uwtime_guard_error,
    run_explain_result,
    run_safe_sql_tool,
)
from ..tools.inspect_schema import run_inspect_schema
from ..tools.joint_analysis import run_joint_ambr_analysis
from ..tools.registry import ToolRuntime, compute_zoom_invariant_semantic_fingerprint
from ..tools.render_chart import (
    render_causal_coupling_chart,
    run_emit_chart,
    run_render_chart,
)
from ..tools.search_knowledge import run_search_knowledge
from ..tools.stat_tools import run_stat_tool
from .context_assembler import ContextAssembler
from .critic_gate import (
    classify_boundary_mode,
    evaluate_critic_gate,
    evaluate_dispersion_signal_flags,
    is_query_in_dispersion_scope,
)
from .gate import (
    SemanticDedupGuard,
    estimate_effective_window_slots,
    evaluate_cyclic_closure_gate,
)
from .input_interpreter import interpret_input_online_or_offline
from .investigator import (
    _resolve_budgets,
    append_tool_result_message,
    record_sql_batch_round,
    record_sql_error_state,
    run_investigator_step,
)
from .memory import (
    _upsert_causal_evaluation_into_ledger,
    _upsert_known_event,
    apply_interpretation_to_memory,
    artifact_to_index_entry,
    collect_reusable_artifacts,
    compute_uncovered_verification_metrics,
    get_linked_plans,
    normalize_incoming_fact,
    parse_fact_from_raw_text,
    record_causal_probe_into_focus_state_25,
    refresh_hypothesis_physics_alignment,
    sync_focus_state_25_on_turn,
    sync_legacy_subject_assertion_into_memory,
)
from .redlines import check_v70_intake_redlines, enforce_rl6_monotonic_focus_lock
from .state import (
    AgentGraphState,
    PlannedToolCall,
    PlannerDecision,
    default_v70_state_fields,
)
from .synthesizer import (
    MAX_VERIFIER_REPAIRS,
    run_synthesis_superstep,
    synthesize_v70_report,
)

EventCallback = Callable[[str, dict[str, Any]], None]

_CTX_TURN_EVENT_CALLBACK: contextvars.ContextVar[EventCallback | None] = contextvars.ContextVar(
    "turn_event_callback",
    default=None,
)

# 进程内轻量数据集物理元数据缓存：fingerprint -> (known_cells, l1_columns, total_slots)
_DATASET_PHYSICAL_META_CACHE: dict[str, tuple[list[str], set[str], int]] = {}


def bind_turn_event_callback(
    cb: EventCallback | None,
) -> contextvars.Token[EventCallback | None]:
    return _CTX_TURN_EVENT_CALLBACK.set(cb)


def reset_turn_event_callback(
    token: contextvars.Token[EventCallback | None],
) -> None:
    _CTX_TURN_EVENT_CALLBACK.reset(token)


def emit_turn_event(
    event_name: str,
    state: AgentGraphState | dict[str, Any],
    *,
    node: str,
    step_no: int = 0,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """同时向 LangGraph custom stream writer 与调用方 event_callback 发射标准实时事件信封。"""
    started = float(state.get("started_at_monotonic") or time.perf_counter())
    envelope: dict[str, Any] = {
        "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
        "analysis_id": str(state.get("analysis_id") or ""),
        "session_id": str(state.get("session_id") or ""),
        "node": node,
        "step_no": int(step_no),
        "elapsed_ms": round(max(0.0, (time.perf_counter() - started) * 1000.0), 2),
        **payload,
    }
    try:
        writer = get_stream_writer()
        writer({"event": event_name, "data": envelope})
    except Exception:
        pass

    cb = _CTX_TURN_EVENT_CALLBACK.get()
    if cb is not None:
        try:
            cb(event_name, envelope)
        except Exception:
            pass
    return envelope


def get_cached_dataset_physical_meta(
    rt: ToolRuntime,
    dataset_ids: list[str],
) -> tuple[list[str], set[str], int]:
    """O(1) 进程内缓存获取挂载数据集的 (known_cells, active_columns, total_slots)；
    优先读取 L1 SRS，纯 L2 537 会话自动回退读取 L2 537 Parquet；在后续轮次直接命中内存字典。
    """
    parquet_paths: list[str] = []
    for did in dataset_ids:
        for sf in rt.db.get_source_files(did, source_type="l1_srs"):
            if sf.get("status") == "READY" and sf.get("main_parquet"):
                mp = str(sf["main_parquet"])
                if Path(mp).is_file():
                    parquet_paths.append(mp)

    if not parquet_paths:
        for did in dataset_ids:
            for sf in rt.db.get_source_files(did, source_type="l2_537"):
                if sf.get("status") == "READY" and sf.get("main_parquet"):
                    mp = str(sf["main_parquet"])
                    if Path(mp).is_file():
                        parquet_paths.append(mp)

    if not parquet_paths:
        return [], set(), 0

    cache_key = hashlib.sha1("|".join(sorted(parquet_paths)).encode("utf-8")).hexdigest()[:16]
    hit = _DATASET_PHYSICAL_META_CACHE.get(cache_key)
    if hit is not None:
        return list(hit[0]), set(hit[1]), int(hit[2])

    escaped = ["'" + p.replace("\\", "/").replace("'", "''") + "'" for p in parquet_paths]
    plist_sql = "[" + ", ".join(escaped) + "]"
    cols: list[str] = []
    cells: list[str] = []
    total_slots = 0
    try:
        with duckdb.connect(":memory:") as con:
            cached_cols = _SCHEMA_CACHE.get(cache_key)
            if cached_cols is not None:
                cols = list(cached_cols)
            else:
                desc_rows = con.execute(
                    f"DESCRIBE SELECT * FROM read_parquet({plist_sql}, union_by_name=true) LIMIT 0"
                ).fetchall()
                cols = [str(r[0]) for r in desc_rows]
                _SCHEMA_CACHE[cache_key] = cols

            col_set = set(cols)
            if "cell_key" in col_set:
                c_rows = con.execute(
                    f"SELECT DISTINCT cell_key FROM read_parquet({plist_sql}, union_by_name=true) "
                    "WHERE cell_key IS NOT NULL ORDER BY cell_key LIMIT 32"
                ).fetchall()
                cells = [str(r[0]) for r in c_rows if r[0]]
            if "radio_slot" in col_set:
                s_row = con.execute(
                    f"SELECT MIN(radio_slot), MAX(radio_slot) FROM read_parquet({plist_sql}, union_by_name=true)"
                ).fetchone()
                if s_row and s_row[0] is not None and s_row[1] is not None:
                    total_slots = max(1, int(s_row[1]) - int(s_row[0]))
    except Exception:
        pass

    res = (cells, set(cols), total_slots)
    _DATASET_PHYSICAL_META_CACHE[cache_key] = res
    return list(cells), set(cols), total_slots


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


# ============================================================================
# Node 1: interpret_and_update_plan_node
# ============================================================================


def interpret_and_update_plan_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    playbooks: PlaybookLibrary,
) -> dict[str, Any]:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    session_id = state["session_id"]
    analysis_id = state["analysis_id"]
    question = state["question"]
    bind_log_context(node_name="interpret_and_update_plan", step_no=0)

    sess = rt.db.get_session(session_id)
    if sess is None:
        raise ValueError(f"会话不存在: {session_id}")

    mounts = list(sess.mounted_datasets)
    datasets = [ds for m in mounts if (ds := rt.db.get_dataset(m.dataset_id)) is not None]
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    mount_hash = compute_mount_config_hash(mounts)

    known_cells, avail_cols, _ = get_cached_dataset_physical_meta(rt, enabled_ids)

    memory = rt.db.load_session_working_memory(session_id)
    if sess.subject_assertion:
        sync_legacy_subject_assertion_into_memory(
            memory,
            sess.subject_assertion,
            known_cells=known_cells,
        )

    base_scope_dict = rt.db.get_session_scope(session_id)
    base_scope = ScopeFilter.model_validate(base_scope_dict) if base_scope_dict else ScopeFilter()
    raw_override = state.get("scope_override")
    scope_override = ScopeFilter.model_validate(raw_override) if raw_override else None

    eff_pre_scope = base_scope
    if scope_override is not None:
        merged_pre = base_scope.model_dump()
        for k, v in scope_override.model_dump(exclude_defaults=True).items():
            merged_pre[k] = v
        eff_pre_scope = ScopeFilter.model_validate(merged_pre)

    pre_focus = (
        memory.active_plan.focus.model_copy(deep=True)
        if memory.active_plan is not None
        else None
    )
    pre_active_fact_ids = {f.fact_id for f in memory.background.active_facts()}

    interp, intent = interpret_input_online_or_offline(
        question,
        memory=memory,
        datasets=datasets,
        mounts=mounts,
        playbooks=playbooks,
        scope=eff_pre_scope,
        llm_client=llm_client,
        catalog=rt.catalog,
        known_cells=known_cells,
        turn_id=analysis_id,
    )

    if tok is not None:
        tok.check()

    # 若包含传统 subject_assertion 或会话控制动作，确定性同步回数据库与挂载角色
    if intent.detected_subject_assertion and intent.detected_subject_assertion != sess.subject_assertion:
        rt.db.update_session(session_id, subject_assertion=intent.detected_subject_assertion)

    if intent.control_actions:
        for act in intent.control_actions:
            if act.get("action") == "exclude_value":
                fld = str(act["field"])
                val = act["value"]
                cur = list(base_scope.exclude_values.get(fld, []))
                if val not in cur:
                    cur.append(val)
                base_scope.exclude_values[fld] = cur
                rt.db.update_session(session_id, active_scope=base_scope.model_dump())
            elif act.get("action") == "assign_role_arm":
                for m in mounts:
                    if m.dataset_id == act.get("dataset_id"):
                        m.role_arm = act["role_arm"]
                        rt.db.mount_dataset(m)
        sess = rt.db.get_session(session_id) or sess
        mounts = list(sess.mounted_datasets)
        mount_hash = compute_mount_config_hash(mounts)

    # 确定性归约更新四层工作记忆（草稿态，合法终态时由编排器原子提交）
    memory = apply_interpretation_to_memory(
        memory,
        interp,
        turn_id=analysis_id,
        known_cells=known_cells,
        mount_config_hash=mount_hash,
        matched_playbook_id=intent.matched_playbook_id,
    )
    if known_cells and memory.active_plan is not None and not memory.active_plan.focus.target_cells:
        memory.active_plan.focus.target_cells = list(known_cells)

    # RL-6 后置单调防退化硬锁二次核验
    memory, intent, rl6_locks = enforce_rl6_monotonic_focus_lock(
        pre_focus=pre_focus,
        memory=memory,
        interp=interp,
        intent=intent,
    )
    if rl6_locks:
        interp.redline_overrides.extend(rl6_locks)

    # 补全目标指标（避免后续 Planner 与报告落空）
    resolve_target_metrics(
        rt,
        question,
        intent,
        memory,
        datasets=datasets,
        available_cols=avail_cols,
    )
    if (
        memory.active_plan is not None
        and not memory.active_plan.focus.target_metrics
        and intent.target_metrics
        and intent.primary_intent != PrimaryIntent.SESSION_CONTROL
    ):
        memory.active_plan.focus.target_metrics = list(intent.target_metrics)

    eff_scope = build_execution_scope(
        memory=memory,
        base_session_scope=base_scope,
        scope_override=scope_override,
        intent=intent,
    )

    extra_ev: list[EvidenceType] = []
    if PrimaryIntent.METRIC_COUPLING in intent.secondary_intents:
        extra_ev.append(EvidenceType.METRIC_COUPLING)
    if PrimaryIntent.FEATURE_AUDIT in intent.secondary_intents:
        extra_ev.append(EvidenceType.ACTIVATION_RATIO)
    # IB-07 (M01)：复合问句并发盘点数据质量或突变扫描时，追加对应证据类型
    if PrimaryIntent.ANOMALY_DIAGNOSE in intent.secondary_intents:
        extra_ev.append(EvidenceType.CHANGEPOINT_SCAN)
    if PrimaryIntent.DATA_AUDIT in intent.secondary_intents:
        extra_ev.append(EvidenceType.SCHEMA_OVERVIEW)
    # UAT-05：多指标 ANOMALY_DIAGNOSE（如 "TA 和 RSRP 变化怎么样"）自动追加覆盖全部指标的 STATS_SUMMARY，确保次级指标具备定量统计与 ClaimableMetric
    if (
        intent.primary_intent == PrimaryIntent.ANOMALY_DIAGNOSE
        and len(intent.target_metrics) >= 2
        and EvidenceType.STATS_SUMMARY not in extra_ev
    ):
        extra_ev.append(EvidenceType.STATS_SUMMARY)
    # IB-01 (U01)：时频域 / 干扰分布特征分析追加符号级分组排行 + 时频热力图
    if intent.primary_intent in (
        PrimaryIntent.METRIC_OBSERVE,
        PrimaryIntent.ANOMALY_DIAGNOSE,
    ) and re.search(
        r"时频域|时频|频域|符号级|symIdx|子带|RB\s*分布|干扰分布",
        question,
        re.IGNORECASE,
    ):
        if EvidenceType.SUBGROUP_RANK not in extra_ev:
            extra_ev.append(EvidenceType.SUBGROUP_RANK)
        if EvidenceType.HEATMAP_CHART not in extra_ev:
            extra_ev.append(EvidenceType.HEATMAP_CHART)
    # IB-08 (S1/Q_USER)：纯 L2 537 调度 rank 与误码/BLER/NACK 联合条件查询追加只读交叉 SQL
    enabled_ds_objs = [d for d in datasets if d.dataset_id in set(enabled_ids)]
    has_l1_enabled = any("l1_srs" in (d.source_types or []) for d in enabled_ds_objs)
    has_l2_enabled = any("l2_537" in (d.source_types or []) for d in enabled_ds_objs)
    # V-53：L1+L2 双源下按 AMBR 拆维观测具体 L1 指标（如“每个ambr干扰的变化情况怎么样，分布如何”）
    if (
        has_l1_enabled
        and has_l2_enabled
        and intent.matched_playbook_id != "cross_layer_l1_l2_v1"
        and intent.primary_intent
        in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.METRIC_COUPLING)
        and re.search(r"ambr", question, re.IGNORECASE)
    ):
        if EvidenceType.SUBGROUP_RANK not in extra_ev:
            extra_ev.append(EvidenceType.SUBGROUP_RANK)
        is_ni_dist = bool(re.search(r"分布|时频|频域|符号|子带|热力", question, re.IGNORECASE)) and (
            bool(re.search(r"干扰|底噪|ni\b", question, re.IGNORECASE))
            or any("ni" in m.lower() for m in (intent.target_metrics or []))
        )
        if is_ni_dist and EvidenceType.HEATMAP_CHART not in extra_ev:
            extra_ev.append(EvidenceType.HEATMAP_CHART)
    if (
        has_l2_enabled
        and not has_l1_enabled
        and intent.primary_intent not in (
            PrimaryIntent.SESSION_CONTROL,
            PrimaryIntent.EXPLORATORY_OR_OOS,
        )
        and re.search(r"rank|流数", question, re.IGNORECASE)
        and re.search(r"误码|bler|nack|错包|错误码|误块", question, re.IGNORECASE)
    ):
        if EvidenceType.SQL_EXPLORATION not in extra_ev:
            extra_ev.append(EvidenceType.SQL_EXPLORATION)

    goals = playbooks.build_goal_ledger(intent.matched_playbook_id, extra_evidence_types=extra_ev)

    fast_mode: Literal["NONE", "SESSION_CONTROL", "OOS_REFUSAL"] = "NONE"
    if intent.primary_intent == PrimaryIntent.SESSION_CONTROL:
        fast_mode = "SESSION_CONTROL"
    elif intent.primary_intent == PrimaryIntent.EXPLORATORY_OR_OOS and not goals:
        fast_mode = "OOS_REFUSAL"

    post_active_facts = memory.background.active_facts()
    upserted_facts = [
        f.model_dump(mode="json")
        for f in post_active_facts
        if f.fact_id not in pre_active_fact_ids or f.source_turn_id == analysis_id
    ]
    superseded_ids = [
        f.fact_id
        for f in memory.background.domain_facts
        if f.fact_id in pre_active_fact_ids and f.status == "SUPERSEDED"
    ]

    if upserted_facts or superseded_ids or interp.metric_notes_to_upsert:
        digest_tags = [f.display_text or f"{f.fact_key}={f.value}" for f in post_active_facts[:8]]
        emit_turn_event(
            "memory_updated",
            state,
            node="interpret_and_update_plan",
            step_no=1,
            payload={
                "upserted_facts": upserted_facts,
                "superseded_fact_ids": superseded_ids,
                "active_facts_digest": digest_tags,
                "ui_step_label": f"更新背景知识 ({', '.join(digest_tags[:3])})" if digest_tags else "更新背景知识",
            },
        )

    if memory.active_plan is not None and fast_mode == "NONE":
        emit_turn_event(
            "plan_updated",
            state,
            node="interpret_and_update_plan",
            step_no=1,
            payload=_build_plan_updated_payload(memory, interp.plan_action.value),
        )

    linked_plans_objs = get_linked_plans(memory)
    linked_snapshots = [
        {
            "plan_id": lp.plan_id,
            "title": lp.title,
            "topic_signature": lp.topic_signature,
            "primary_intent": lp.focus.primary_intent.value,
            "conclusion_digest": lp.conclusion_digest,
        }
        for lp in linked_plans_objs
    ]

    init_changepoints = [intent.resolved_event_anchor] if intent.resolved_event_anchor else []

    rt.logger.emit("agent_trace", "intent_parsed", intent.model_dump(mode="json"))
    rt.logger.emit(
        "agent_trace",
        "input_interpreted",
        {
            "analysis_id": analysis_id,
            "utterance_kind": interp.utterance_kind,
            "plan_action": interp.plan_action.value,
            "primary_intent": intent.primary_intent.value,
            "interpreter_source": interp.interpreter_source,
            "upserted_fact_count": len(upserted_facts),
            "linked_plan_ids": [lp["plan_id"] for lp in linked_snapshots],
            "redline_overrides": interp.redline_overrides,
        },
    )

    usage = get_turn_llm_usage()
    return {
        "mounts": [m.model_dump(mode="json") for m in mounts],
        "datasets": [d.model_dump(mode="json") for d in datasets],
        "known_cells": known_cells,
        "mount_config_hash": mount_hash,
        "scope": eff_scope.model_dump(mode="json"),
        "working_memory": memory.model_dump(mode="json"),
        "linked_plans": linked_snapshots,
        "plan_action": interp.plan_action.value,
        "interpretation": interp.model_dump(mode="json"),
        "parsed_intent": intent.model_dump(mode="json"),
        "goals": [g.model_dump(mode="json") for g in goals],
        "fast_terminal_mode": fast_mode,
        "upserted_facts_in_turn": upserted_facts,
        "superseded_fact_ids_in_turn": superseded_ids,
        "detected_changepoints": init_changepoints,
        "planner_rounds": 0,
        "steps_taken": 0,
        "stalled_rounds": 0,
        "gate_loopbacks": 0,
        "cache_hits": rt.get_turn_cache_hits(),
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
        "repair_attempts": 0,
        "is_frozen": False,
        "turn_status": "RUNNING",
    }


def route_after_interpret(
    state: AgentGraphState,
) -> Literal["harness_planner", "synthesize_and_verify"]:
    if state.get("fast_terminal_mode") in ("SESSION_CONTROL", "OOS_REFUSAL"):
        return "synthesize_and_verify"
    return "harness_planner"


# ============================================================================
# Node 2: harness_planner_node
# ============================================================================


def harness_planner_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    playbooks: PlaybookLibrary,
    planner_hook: Callable[[dict[str, Any]], PlannerDecision | None] | None = None,
) -> dict[str, Any]:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    planner_rounds = int(state.get("planner_rounds") or 0)
    steps_taken = int(state.get("steps_taken") or 0)
    bind_log_context(node_name="harness_planner", step_no=steps_taken + 1)

    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    interp = InputInterpretationResult.model_validate(state["interpretation"])
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    datasets = [DatasetAsset.model_validate(d) for d in (state.get("datasets") or [])]
    eff_scope = ScopeFilter.model_validate(state.get("scope") or {})
    goals = [GoalItem.model_validate(g) for g in (state.get("goals") or [])]
    mount_hash = str(state.get("mount_config_hash") or compute_mount_config_hash(mounts))
    hitl_resumed = bool(state.get("hitl_resumed"))

    # 1. Native LangGraph HITL interrupt() Suspension & Safe Resume
    if (intent.ambiguity_reason or intent.confidence < 0.70 or interp.needs_clarification) and not hitl_resumed:
        hitl_prompt = (
            intent.ambiguity_reason
            or interp.clarification_prompt
            or "请确认待分析的目标数据集与分析口径。"
        )
        hitl_options = list(interp.clarification_options) or [
            {"id": "confirm_all", "label": "使用当前全部已启用数据集继续"},
            {"id": "cancel", "label": "取消本轮分析"},
        ]
        hitl_payload = {
            "trace_id": state["trace_id"],
            "question": state["question"],
            "scope": eff_scope.model_dump(mode="json"),
            "intent": intent.model_dump(mode="json"),
            "mount_config_hash": mount_hash,
            "hitl_prompt": hitl_prompt,
            "options": hitl_options,
        }
        rt.db.save_turn(
            analysis_id=state["analysis_id"],
            session_id=state["session_id"],
            parent_analysis_id=state.get("parent_analysis_id"),
            question=state["question"],
            parsed_intent=intent.model_dump(mode="json"),
            status="WAITING_HITL",
            stop_reason="HITL_CLARIFICATION_REQUIRED",
            mount_config_hash=mount_hash,
            checkpoint=hitl_payload,
            plan_id=memory.active_plan.plan_id if memory.active_plan else None,
            plan_action=interp.plan_action.value,
        )
        emit_turn_event(
            "planner_decision",
            state,
            node="harness_planner",
            step_no=steps_taken + 1,
            payload={
                "decision_mode": "REQUEST_HITL",
                "reused_artifact_ids": [],
                "planned_calls": [],
                "reasoning_brief": hitl_prompt,
                "ui_step_label": "等待用户澄清分析范围",
            },
        )
        emit_turn_event(
            "hitl_interrupt",
            state,
            node="harness_planner",
            step_no=steps_taken + 1,
            payload={
                "status": "WAITING_HITL",
                "mount_config_hash": mount_hash,
                "ambiguity_kind": "DATASET_OR_SCOPE_AMBIGUITY",
                "hitl_prompt": hitl_prompt,
                "options": hitl_options,
            },
        )

        # 原子冻结 SqliteSaver 检查点；待 Command(resume=...) 唤醒后继续往下执行
        resume_data = interrupt(hitl_payload)
        resume_dict = resume_data if isinstance(resume_data, dict) else {}

        if resume_dict.get("refreshed_mounts"):
            mounts = [SessionDatasetMount.model_validate(m) for m in resume_dict["refreshed_mounts"]]
            datasets = [ds for m in mounts if (ds := rt.db.get_dataset(m.dataset_id)) is not None]
            mount_hash = compute_mount_config_hash(mounts)

        if resume_dict.get("refreshed_working_memory"):
            refreshed_mem = SessionWorkingMemory.model_validate(resume_dict["refreshed_working_memory"])
            # 合入挂起期间通过工作台编辑的活跃事实，同时保留本轮 Node 1 已提取的草稿事实与计划
            for rf in refreshed_mem.background.active_facts():
                memory.background.upsert_fact(rf)

        res_slot = resume_dict.get("slot_range")
        res_rb = resume_dict.get("rb_range")
        user_choice = str(resume_dict.get("user_choice") or "")
        sel_ds = resume_dict.get("selected_dataset_ids")

        if res_slot is not None:
            eff_scope.slot_range = tuple(res_slot)  # type: ignore[assignment]
        if res_rb is not None:
            eff_scope.rb_range = tuple(res_rb)  # type: ignore[assignment]

        intent.ambiguity_reason = None
        intent.confidence = 1.0
        interp.needs_clarification = False
        hitl_resumed = True

        enabled_ids_now = [m.dataset_id for m in mounts if m.enabled]
        if res_slot is not None or res_rb is not None:
            intent.primary_intent = PrimaryIntent.MICRO_DRILLDOWN
            intent.matched_playbook_id = "micro_drilldown_v1"
            goals = playbooks.build_goal_ledger("micro_drilldown_v1")
        elif isinstance(sel_ds, list) and len(sel_ds) >= 2 and intent.primary_intent == PrimaryIntent.AB_COMPARISON:
            intent.dataset_bindings = {"A": str(sel_ds[0]), "B": str(sel_ds[1])}
        elif intent.primary_intent == PrimaryIntent.AB_COMPARISON and len(enabled_ids_now) == 1:
            # 用户在单数据集下显式确认 confirm_all -> 平滑转为单数据集指标观测执行
            intent.primary_intent = PrimaryIntent.METRIC_OBSERVE
            intent.dataset_cardinality = "SINGLE"
            intent.matched_playbook_id = "metric_observe_v1"
            intent.dataset_bindings = {"SINGLE": enabled_ids_now[0]}
            goals = playbooks.build_goal_ledger("metric_observe_v1")
            if memory.active_plan is not None:
                memory.active_plan.focus.primary_intent = PrimaryIntent.METRIC_OBSERVE
                memory.active_plan.focus.matched_playbook_id = "metric_observe_v1"

        rt.logger.emit(
            "feedback",
            "hitl_resumed",
            {
                "analysis_id": state["analysis_id"],
                "user_choice": user_choice,
                "slot_range": res_slot,
                "rb_range": res_rb,
            },
        )
        rt.db.save_turn(
            analysis_id=state["analysis_id"],
            session_id=state["session_id"],
            parent_analysis_id=state.get("parent_analysis_id"),
            question=f"{state['question']} [恢复确认: {user_choice or '框选区间'}]",
            parsed_intent=intent.model_dump(mode="json"),
            status="RUNNING",
            mount_config_hash=mount_hash,
            plan_id=memory.active_plan.plan_id if memory.active_plan else None,
            plan_action=interp.plan_action.value,
        )

    target_ds_ids = resolve_target_dataset_ids(intent, mounts)
    _, avail_cols, _ = get_cached_dataset_physical_meta(rt, target_ds_ids)
    target_ds_objs = [d for d in datasets if d.dataset_id in set(target_ds_ids)] or datasets
    has_l1 = any("l1_srs" in (d.source_types or []) for d in target_ds_objs)
    has_l2 = any("l2_537" in (d.source_types or []) for d in target_ds_objs)
    metrics = resolve_target_metrics(
        rt,
        state["question"],
        intent,
        memory,
        datasets=target_ds_objs,
        available_cols=avail_cols,
    )
    cur_scope_hash = compute_scope_hash(eff_scope, target_ds_ids, mount_hash)

    assembler = ContextAssembler(
        catalog=rt.catalog,
        playbooks=playbooks,
        knowledge_dir=rt.settings.knowledge_dir,
    )
    assembled_ctx = assembler.assemble(
        memory=memory,
        datasets=datasets,
        mounts=mounts,
        cur_scope_hash=cur_scope_hash,
        mount_config_hash=mount_hash,
        delta_verification_metrics=interp.delta_verification_metrics,
        gate_outcome=state.get("gate_outcome"),
        messages=state.get("messages"),
    )

    turn_artifacts: list[ArtifactRef] = [
        a if isinstance(a, ArtifactRef) else ArtifactRef.model_validate(a)
        for a in (state.get("turn_artifacts") or [])
    ]
    reused_ids: list[str] = list(state.get("reused_artifact_ids") or [])
    reused_refs: list[ArtifactRef] = []
    for aid in reused_ids:
        loaded = rt.load_artifact(aid)
        if loaded is not None:
            reused_refs.append(ArtifactRef.model_validate(loaded.model_dump()))

    produced_ev = {a.evidence_type for a in turn_artifacts} | {r.evidence_type for r in reused_refs}
    detected_cps = list(state.get("detected_changepoints") or [])
    need_spf_off_bar = bool(state.get("need_spf_off_bar"))
    causal_chart_id = state.get("causal_chart_artifact_id")
    plan_action_str = str(state.get("plan_action") or interp.plan_action.value)

    # 支持测试故障注入钩子（如 MT03 模拟首轮漏调 check_confounders 以验证 closure_gate 自动回环补证）
    if planner_hook is not None:
        hook_decision = planner_hook(
            {
                "planner_rounds": planner_rounds,
                "gate_loopbacks": int(state.get("gate_loopbacks") or 0),
                "intent": intent,
                "goals": goals,
                "target_ds_ids": target_ds_ids,
                "metrics": metrics,
                "scope": eff_scope,
                "produced_ev": produced_ev,
                "gate_outcome": state.get("gate_outcome"),
            }
        )
        if hook_decision is not None:
            emit_turn_event(
                "planner_decision",
                state,
                node="harness_planner",
                step_no=steps_taken + 1,
                payload={
                    "decision_mode": hook_decision.mode,
                    "reused_artifact_ids": list(hook_decision.reused_artifact_ids),
                    "planned_calls": [c.model_dump(mode="json") for c in hook_decision.tool_calls],
                    "reasoning_brief": hook_decision.reasoning_brief,
                    "ui_step_label": hook_decision.ui_step_label or "执行规划指令",
                },
            )
            ret_hook: dict[str, Any] = {
                "planner_decision": hook_decision.model_dump(mode="json"),
                "planner_rounds": planner_rounds + 1,
                "reused_artifact_ids": list(dict.fromkeys([*reused_ids, *hook_decision.reused_artifact_ids])),
                "assembled_context": assembled_ctx.to_state_digest(),
                "parsed_intent": intent.model_dump(mode="json"),
                "scope": eff_scope.model_dump(mode="json"),
                "working_memory": memory.model_dump(mode="json"),
                "goals": [g.model_dump(mode="json") for g in goals],
                "hitl_resumed": hitl_resumed,
            }
            if (state.get("gate_outcome") or {}).get("verdict") == "LOOPBACK_TO_PLANNER":
                ret_hook["gate_outcome"] = None
            return ret_hook

    decision: PlannerDecision | None = None

    # 2. Gate Loopback Remediation (Loop 2: closure_gate -> harness_planner)
    gate_out = state.get("gate_outcome") or {}
    stalled_rounds = int(state.get("stalled_rounds") or 0)
    consumed_gate_loopback = False
    if gate_out.get("verdict") == "LOOPBACK_TO_PLANNER" and planner_rounds > 0:
        consumed_gate_loopback = True
        missing_evs = list(gate_out.get("missing_evidence") or gate_out.get("missing_evidence_types") or [])
        missing_causal = list(gate_out.get("missing_causal_checks") or [])
        remediation_calls: list[PlannedToolCall] = []
        if stalled_rounds < 2:
            for idx_m, raw_ev_s in enumerate(missing_evs):
                try:
                    ev_enum = EvidenceType(str(raw_ev_s))
                except ValueError:
                    continue
                if ev_enum in produced_ev and not (
                    ev_enum == EvidenceType.METRIC_COUPLING and missing_causal
                ):
                    continue
                call = _evidence_to_planned_call(
                    call_id=f"tc_gate_{planner_rounds}_{idx_m + 1}",
                    ev=ev_enum,
                    question=state["question"],
                    intent=intent,
                    ds_ids=target_ds_ids,
                    metrics=metrics,
                    scope=eff_scope,
                    changepoint_markers=detected_cps,
                    rationale=f"Closure Gate 回环补齐缺失证据 {ev_enum.value}",
                    avail_cols=avail_cols,
                    has_l1=has_l1,
                    has_l2=has_l2,
                )
                if ev_enum == EvidenceType.METRIC_COUPLING and missing_causal:
                    call.extra_params["force_round2_checks"] = missing_causal
                remediation_calls.append(call)

        if remediation_calls:
            decision = PlannerDecision(
                mode="DELTA_QUERY" if reused_ids else "DISPATCH_TOOLS",
                reused_artifact_ids=reused_ids,
                tool_calls=remediation_calls,
                reasoning_brief=f"根据 Closure Gate 验收反馈补齐缺失证据: {missing_evs}",
                ui_step_label=f"补齐门禁缺失证据 ({', '.join(missing_evs[:2])})",
            )
        else:
            decision = PlannerDecision(
                mode="FINISH",
                reused_artifact_ids=reused_ids,
                reasoning_brief="无可执行增量补证工具，进入门禁终裁",
                ui_step_label="完成补证评估",
            )

    # 3. Tier-0 (REUSE_ONLY) & Tier-1 (REUSE_PLUS_DELTA) & Cross-Plan Correlation on Pass 0
    is_reactivated_with_facts = (
        plan_action_str == PlanAction.INIT_OR_SWITCH_PLAN.value
        and bool(interp.target_plan_id)
        and bool(state.get("upserted_facts_in_turn"))
    )
    if decision is None and planner_rounds == 0 and (
        plan_action_str == PlanAction.SUPPLEMENT_FACTS.value or is_reactivated_with_facts
    ):
        reusable_entries = collect_reusable_artifacts(
            memory,
            include_linked=True,
            scope_hash=cur_scope_hash,
            mount_config_hash=mount_hash,
        )
        valid_entries = [
            e for e in reusable_entries if rt.load_artifact(e.artifact_id) is not None
        ]
        if valid_entries:
            valid_aids = [e.artifact_id for e in valid_entries]
            reused_ev_types = list(dict.fromkeys(e.evidence_type for e in valid_entries))

            # 检查是否有尚未覆盖且真实存在于数据集中的增量核验物理指标（Tier-1 DELTA_QUERY vs Tier-0 REUSE_ONLY）
            uncovered_raw = compute_uncovered_verification_metrics(
                memory,
                list(interp.delta_verification_metrics),
                scope_hash=cur_scope_hash,
                mount_config_hash=mount_hash,
            )
            uncovered_existing: list[str] = []
            if uncovered_raw:
                _, avail_cols, _ = get_cached_dataset_physical_meta(rt, target_ds_ids)
                uncovered_existing = [m for m in uncovered_raw if m in avail_cols]

            if not uncovered_existing:
                # Tier 0: 0-DuckDB REUSE_ONLY 直通路径！
                goals = [
                    GoalItem(
                        goal_id="g_reuse_refinement",
                        description="零重算复用锁定焦点证据融合新背景事实复核假设",
                        required_evidence_types=reused_ev_types,
                        status="VERIFIED",
                        supporting_artifact_ids=list(valid_aids),
                    )
                ]
                if memory.active_plan and memory.active_plan.plan_steps:
                    memory.active_plan.plan_steps[-1].required_evidence_types = list(reused_ev_types)
                decision = PlannerDecision(
                    mode="REUSE_ONLY",
                    reused_artifact_ids=valid_aids,
                    tool_calls=[],
                    reasoning_brief="命中同作用域锁定焦点有效产物且核验指标已全覆盖，0-DuckDB 零重算直通物理合成",
                    ui_step_label=f"零重算复用历史焦点产物 ({len(valid_aids)} 项)",
                )
            else:
                # Tier 1: REUSE_PLUS_DELTA（保留 T3 主产物 + 在锁定窗口内仅派发 1 次定向增量统计！）
                delta_call = PlannedToolCall(
                    call_id="tc_tier1_delta_1",
                    tool_name="compute_stats",
                    op=ComputeStatsOp.SUMMARY.value,
                    dataset_ids=target_ds_ids,
                    metrics=uncovered_existing,
                    drill_level=intent.start_grain,
                    scope_override=eff_scope,
                    expected_evidence=EvidenceType.STATS_SUMMARY,
                    rationale=f"Tier-1 锁定窗口增量补查未覆盖物理佐证指标: {uncovered_existing}",
                )
                req_evs = list(dict.fromkeys([*reused_ev_types, EvidenceType.STATS_SUMMARY]))
                goals = [
                    GoalItem(
                        goal_id="g_tier1_reuse_base",
                        description="复用锁定焦点核心产物",
                        required_evidence_types=reused_ev_types,
                        status="VERIFIED",
                        supporting_artifact_ids=list(valid_aids),
                    ),
                    GoalItem(
                        goal_id="g_tier1_delta_verify",
                        description=f"增量核验未覆盖物理指标 {uncovered_existing}",
                        required_evidence_types=[EvidenceType.STATS_SUMMARY],
                        status="PENDING",
                    ),
                ]
                if memory.active_plan and memory.active_plan.plan_steps:
                    memory.active_plan.plan_steps[-1].required_evidence_types = req_evs
                decision = PlannerDecision(
                    mode="DELTA_QUERY",
                    reused_artifact_ids=valid_aids,
                    tool_calls=[delta_call],
                    reasoning_brief=f"复用既有主证据 ({len(valid_aids)} 项) 并在锁定窗口增量补查 {uncovered_existing}",
                    ui_step_label=f"复用主证据并增量核验 {', '.join(uncovered_existing[:2])}",
                )

    # 4. Cross-Plan Correlation (CROSS_PLAN_CORRELATE / active_plan.linked_plan_ids)
    if (
        decision is None
        and planner_rounds == 0
        and (
            plan_action_str == PlanAction.CROSS_PLAN_CORRELATE.value
            or bool(memory.active_plan and memory.active_plan.linked_plan_ids)
        )
    ):
        cross_entries = collect_reusable_artifacts(
            memory,
            include_linked=True,
            scope_hash=cur_scope_hash,
            mount_config_hash=mount_hash,
        )
        valid_cross = [e for e in cross_entries if rt.load_artifact(e.artifact_id) is not None]
        if valid_cross:
            cross_aids = [e.artifact_id for e in valid_cross]
            cross_evs = {e.evidence_type for e in valid_cross}
            reused_ids = list(dict.fromkeys([*reused_ids, *cross_aids]))
            produced_ev |= cross_evs
            for g in goals:
                if all(req in cross_evs for req in g.required_evidence_types):
                    g.status = "VERIFIED"
                    for e in valid_cross:
                        if e.evidence_type in g.required_evidence_types and e.artifact_id not in g.supporting_artifact_ids:
                            g.supporting_artifact_ids.append(e.artifact_id)

            if plan_action_str == PlanAction.CROSS_PLAN_CORRELATE.value:
                uncovered_cross = compute_uncovered_verification_metrics(
                    memory,
                    list(interp.delta_verification_metrics),
                    scope_hash=cur_scope_hash,
                    mount_config_hash=mount_hash,
                )
                _, avail_cols_c, _ = get_cached_dataset_physical_meta(rt, target_ds_ids) if uncovered_cross else ([], set(), 0)
                uncovered_cross_ok = [m for m in uncovered_cross if m in avail_cols_c]

                pending_after_cross = [
                    req
                    for g in goals
                    if g.status != "VERIFIED"
                    for req in g.required_evidence_types
                    if req not in produced_ev
                ]
                if not pending_after_cross and not uncovered_cross_ok:
                    ev_list_c = list(dict.fromkeys(e.evidence_type for e in valid_cross))
                    goals = [
                        GoalItem(
                            goal_id="g_cross_plan_reuse",
                            description="跨计划复用活跃计划与关联归档计划证据联合合成",
                            required_evidence_types=ev_list_c,
                            status="VERIFIED",
                            supporting_artifact_ids=list(reused_ids),
                        )
                    ]
                    if memory.active_plan and memory.active_plan.plan_steps:
                        memory.active_plan.plan_steps[-1].required_evidence_types = ev_list_c
                    decision = PlannerDecision(
                        mode="REUSE_ONLY",
                        reused_artifact_ids=reused_ids,
                        tool_calls=[],
                        reasoning_brief="已汇聚当前计划与关联归档计划可复用产物，直通跨计划联合合成",
                        ui_step_label=f"跨计划复用双主线证据 ({len(reused_ids)} 项)",
                    )
                elif uncovered_cross_ok and not pending_after_cross:
                    delta_c = PlannedToolCall(
                        call_id="tc_cross_delta_1",
                        tool_name="compute_stats",
                        op=ComputeStatsOp.SUMMARY.value,
                        dataset_ids=target_ds_ids,
                        metrics=uncovered_cross_ok,
                        drill_level=intent.start_grain,
                        scope_override=eff_scope,
                        expected_evidence=EvidenceType.STATS_SUMMARY,
                        rationale=f"跨计划关联增量补查指标 {uncovered_cross_ok}",
                    )
                    ev_list_c = list(dict.fromkeys([*(e.evidence_type for e in valid_cross), EvidenceType.STATS_SUMMARY]))
                    goals = [
                        GoalItem(
                            goal_id="g_cross_plan_delta",
                            description="跨计划关联主证据与增量指标补查",
                            required_evidence_types=ev_list_c,
                            status="PENDING",
                            supporting_artifact_ids=list(reused_ids),
                        )
                    ]
                    if memory.active_plan and memory.active_plan.plan_steps:
                        memory.active_plan.plan_steps[-1].required_evidence_types = ev_list_c
                    decision = PlannerDecision(
                        mode="DELTA_QUERY",
                        reused_artifact_ids=reused_ids,
                        tool_calls=[delta_c],
                        reasoning_brief=f"跨计划复用 ({len(reused_ids)} 项) 并增量补查 {uncovered_cross_ok}",
                        ui_step_label="跨计划复用并执行增量对比查询",
                    )

    # 5. Standard Cyclic Multi-Step & Conditional Playbook Scheduling (Loop 1)
    if decision is None:
        # 若因果联动步骤已生成同步多面板散点图，则自动满足 SCATTER_CHART 目标避免冗余重绘
        if causal_chart_id and EvidenceType.SCATTER_CHART not in produced_ev:
            produced_ev.add(EvidenceType.SCATTER_CHART)
            for g in goals:
                if EvidenceType.SCATTER_CHART in g.required_evidence_types:
                    if causal_chart_id not in g.supporting_artifact_ids:
                        g.supporting_artifact_ids.append(causal_chart_id)
                    if all(req in produced_ev for req in g.required_evidence_types):
                        g.status = "VERIFIED"

        pending_evs: list[EvidenceType] = []
        for g in goals:
            for req_ev in g.required_evidence_types:
                if req_ev not in produced_ev and req_ev not in pending_evs:
                    pending_evs.append(req_ev)

        if need_spf_off_bar and EvidenceType.BAR_CHART not in produced_ev and EvidenceType.BAR_CHART not in pending_evs:
            pending_evs.append(EvidenceType.BAR_CHART)

        if (
            intent.primary_intent == PrimaryIntent.ANOMALY_DIAGNOSE
            and len(metrics) >= 2
            and EvidenceType.STATS_SUMMARY not in produced_ev
            and EvidenceType.STATS_SUMMARY not in pending_evs
        ):
            pending_evs.append(EvidenceType.STATS_SUMMARY)

        if not pending_evs or stalled_rounds >= 2:
            decision = PlannerDecision(
                mode="FINISH",
                reused_artifact_ids=reused_ids,
                tool_calls=[],
                reasoning_brief=(
                    "检测到连续停滞轮次，交由 Closure Gate 冻结终裁"
                    if (pending_evs and stalled_rounds >= 2)
                    else "全部 Playbook 目标与条件拆解证据已采集完毕，进入 Closure Gate 验收"
                ),
                ui_step_label="证据采集完成，进入门禁验收",
            )
        else:
            # 保护顺序条件依赖：CHANGEPOINT_SCAN / ACTIVATION_RATIO / METRIC_COUPLING 先在 Phase 1 执行，
            # 以便下一轮 Loop 1 将检出的 changepoint_markers / off_total / causal_chart 注入后续图表工具！
            discovery_barriers = {
                EvidenceType.CHANGEPOINT_SCAN,
                EvidenceType.ACTIVATION_RATIO,
                EvidenceType.METRIC_COUPLING,
            }
            batch_evs: list[EvidenceType] = []
            for ev in pending_evs:
                batch_evs.append(ev)
                if ev in discovery_barriers:
                    break

            planned_calls = [
                _evidence_to_planned_call(
                    call_id=f"tc_{steps_taken + idx + 1}",
                    ev=ev,
                    question=state["question"],
                    intent=intent,
                    ds_ids=target_ds_ids,
                    metrics=metrics,
                    scope=eff_scope,
                    changepoint_markers=detected_cps,
                    avail_cols=avail_cols,
                    has_l1=has_l1,
                    has_l2=has_l2,
                )
                for idx, ev in enumerate(batch_evs)
            ]
            mode_val: Literal["DELTA_QUERY", "DISPATCH_TOOLS"] = (
                "DELTA_QUERY" if reused_ids else "DISPATCH_TOOLS"
            )
            ev_labels = ", ".join(e.value for e in batch_evs[:2])
            decision = PlannerDecision(
                mode=mode_val,
                reused_artifact_ids=reused_ids,
                tool_calls=planned_calls,
                reasoning_brief=f"派发原子证据采集步骤: {[e.value for e in batch_evs]}",
                ui_step_label=f"规划执行 {ev_labels}",
            )

    rt.logger.emit(
        "agent_trace",
        "planner_decided",
        {
            "analysis_id": state["analysis_id"],
            "planner_round": planner_rounds + 1,
            "mode": decision.mode,
            "reused_count": len(decision.reused_artifact_ids),
            "planned_tool_count": len(decision.tool_calls),
            "context_tokens": assembled_ctx.estimated_tokens,
        },
    )
    emit_turn_event(
        "planner_decision",
        state,
        node="harness_planner",
        step_no=steps_taken + 1,
        payload={
            "decision_mode": decision.mode,
            "reused_artifact_ids": list(decision.reused_artifact_ids),
            "planned_calls": [c.model_dump(mode="json") for c in decision.tool_calls],
            "reasoning_brief": decision.reasoning_brief,
            "ui_step_label": decision.ui_step_label,
        },
    )

    planner_updates: dict[str, Any] = {
        "planner_decision": decision.model_dump(mode="json"),
        "planner_rounds": planner_rounds + 1,
        "reused_artifact_ids": list(decision.reused_artifact_ids),
        "assembled_context": assembled_ctx.to_state_digest(),
        "parsed_intent": intent.model_dump(mode="json"),
        "scope": eff_scope.model_dump(mode="json"),
        "working_memory": memory.model_dump(mode="json"),
        "goals": [g.model_dump(mode="json") for g in goals],
        "hitl_resumed": hitl_resumed,
    }
    if consumed_gate_loopback:
        planner_updates["gate_outcome"] = None
    return planner_updates


def route_after_planner(
    state: AgentGraphState,
) -> Literal["execute_tools", "closure_gate"]:
    raw_dec = state.get("planner_decision") or {}
    mode = raw_dec.get("mode")
    calls = raw_dec.get("tool_calls") or []
    if mode in ("DELTA_QUERY", "DISPATCH_TOOLS") and len(calls) > 0:
        return "execute_tools"
    return "closure_gate"


# ============================================================================
# Node 3: execute_tools_node
# ============================================================================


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


def execute_tools_node(
    state: AgentGraphState,
    rt: ToolRuntime,
) -> dict[str, Any]:
    decision = PlannerDecision.model_validate(state.get("planner_decision") or {"mode": "FINISH"})
    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    datasets = [DatasetAsset.model_validate(d) for d in (state.get("datasets") or [])]
    default_scope = ScopeFilter.model_validate(state.get("scope") or {})
    goals = [GoalItem.model_validate(g) for g in (state.get("goals") or [])]
    mount_hash = str(state.get("mount_config_hash") or compute_mount_config_hash(mounts))

    dedup = SemanticDedupGuard.from_state(
        state.get("dedup_ledger"),
        state.get("dedup_bounds_ledger"),
    )
    steps_taken = int(state.get("steps_taken") or 0)
    stalled_rounds = int(state.get("stalled_rounds") or 0)
    detected_cps = list(state.get("detected_changepoints") or [])
    need_spf_off_bar = bool(state.get("need_spf_off_bar"))
    causal_context = dict(state.get("causal_context") or {})
    causal_chart_id = state.get("causal_chart_artifact_id")

    ds_map = {d.dataset_id: d for d in datasets}
    target_ds_ids = resolve_target_dataset_ids(intent, mounts)
    scs_khz = int(ds_map[target_ds_ids[0]].scs_khz) if (target_ds_ids and target_ds_ids[0] in ds_map) else 30
    _, _, dataset_total_slots = get_cached_dataset_physical_meta(rt, target_ds_ids)

    new_refs: list[ArtifactRef] = []
    new_messages: list[dict[str, Any]] = []
    produced_in_batch = 0

    for call in decision.tool_calls:
        tok = get_active_cancel_token()
        if tok is not None:
            tok.check()

        eff_scope = call.scope_override or default_scope
        zoom_fp = compute_zoom_invariant_semantic_fingerprint(
            tool_name=call.tool_name,
            op=call.op,
            dataset_ids=call.dataset_ids,
            metrics=call.metrics,
            evidence_type=call.expected_evidence,
            drill_level=call.drill_level,
            scope=eff_scope,
        )
        eff_win_slots = estimate_effective_window_slots(
            eff_scope,
            explicit_window_slots=call.extra_params.get("window_slots"),
            scs_khz=scs_khz,
            dataset_total_slots=dataset_total_slots or None,
        )
        is_dup, dup_reason = dedup.check_and_record(
            zoom_fp,
            window_slots=eff_win_slots,
            scope=eff_scope,
        )
        if is_dup:
            rt.logger.emit(
                "agent_trace",
                "semantic_dedup_evaluated",
                {
                    "analysis_id": state["analysis_id"],
                    "tool_name": call.tool_name,
                    "op": call.op,
                    "blocked": True,
                    "window_slots": eff_win_slots,
                    "reason": dup_reason,
                },
            )
            continue

        rt.logger.emit(
            "agent_trace",
            "semantic_dedup_evaluated",
            {
                "analysis_id": state["analysis_id"],
                "tool_name": call.tool_name,
                "op": call.op,
                "blocked": False,
                "window_slots": eff_win_slots,
            },
        )

        steps_taken += 1
        bind_log_context(node_name="execute_tools", step_no=steps_taken)

        wtr_str = (
            f"{eff_scope.wall_time_range[0] or '*'}~{eff_scope.wall_time_range[1] or '*'}"
            if eff_scope.wall_time_range
            else ("slot_brush" if eff_scope.slot_range else "FULL")
        )
        emit_turn_event(
            "tool_started",
            state,
            node="execute_tools",
            step_no=steps_taken,
            payload={
                "call_id": call.call_id,
                "tool_name": call.tool_name,
                "op": call.op,
                "evidence_type": call.expected_evidence.value,
                "dataset_ids": list(call.dataset_ids),
                "target_metrics": list(call.metrics),
                "scope_window": wtr_str,
                "ui_step_label": f"执行 {call.tool_name}" + (f"({call.op})" if call.op else ""),
            },
        )

        hits_before = rt.get_turn_cache_hits()
        t_call = time.perf_counter()
        art, extra_arts, c_ctx = _execute_single_planned_call(
            rt=rt,
            call=call,
            question=state["question"],
            analysis_id=state["analysis_id"],
            intent=intent,
            mounts=mounts,
            default_scope=default_scope,
        )
        call_latency_ms = round((time.perf_counter() - t_call) * 1000.0, 2)
        was_cache_hit = rt.get_turn_cache_hits() > hits_before

        if c_ctx:
            causal_context.update(c_ctx)
            if c_ctx.get("causal_chart_artifact_id"):
                causal_chart_id = c_ctx["causal_chart_artifact_id"]

        if call.expected_evidence == EvidenceType.CHANGEPOINT_SCAN:
            detected_cps = list(
                (art.summary_dict.get("changepoint_scan") or {}).get("changepoints") or []
            )
        if (
            call.expected_evidence == EvidenceType.ACTIVATION_RATIO
            and intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
        ):
            act_map = art.summary_dict.get("activation") or {}
            if any(
                int(((v or {}).get("off_breakdown") or {}).get("off_total") or 0) > 0
                for v in act_map.values()
            ):
                need_spf_off_bar = True

        all_produced = [art, *extra_arts]
        cur_scope_hash = compute_scope_hash(eff_scope, call.dataset_ids or target_ds_ids, mount_hash)

        for idx_a, prod_art in enumerate(all_produced):
            ref = ArtifactRef.model_validate(prod_art.model_dump())
            new_refs.append(ref)
            produced_in_batch += 1

            emit_turn_event(
                "artifact_ready",
                state,
                node="execute_tools",
                step_no=steps_taken,
                payload={
                    "artifact_id": prod_art.artifact_id,
                    "tool_name": prod_art.tool_name,
                    "evidence_type": prod_art.evidence_type.value,
                    "grain": prod_art.grain.value,
                    "coverage_status": prod_art.coverage_status,
                    "cache_hit": was_cache_hit if idx_a == 0 else False,
                    "row_count": prod_art.row_count,
                    "has_chart_spec": bool(prod_art.chart_spec_path),
                    "brief_highlights": prod_art.brief_highlights,
                    "tool_latency_ms": call_latency_ms if idx_a == 0 else 0.0,
                },
            )

            # 实时同步草稿态 SessionWorkingMemory (known_events / artifact_index / hypothesis_ledger)
            if memory.active_plan is not None:
                entry, ev_anchors, _ = artifact_to_index_entry(
                    prod_art,
                    turn_id=state["analysis_id"],
                    scope_hash=cur_scope_hash,
                    mount_config_hash=mount_hash,
                    dataset_ids=call.dataset_ids or target_ds_ids,
                    focus=memory.active_plan.focus,
                )
                existing_idx = next(
                    (i for i, x in enumerate(memory.active_plan.artifact_index) if x.artifact_id == entry.artifact_id),
                    None,
                )
                if existing_idx is not None:
                    memory.active_plan.artifact_index[existing_idx] = entry
                else:
                    memory.active_plan.artifact_index.append(entry)
                for ev_a in ev_anchors:
                    _upsert_known_event(memory.active_plan.focus, ev_a)

        if c_ctx and c_ctx.get("causal_evaluation") and memory.active_plan is not None:
            _upsert_causal_evaluation_into_ledger(
                memory.active_plan,
                c_ctx["causal_evaluation"],
                turn_id=state["analysis_id"],
                scope_hash=cur_scope_hash,
                mount_config_hash=mount_hash,
                default_artifact_id=art.artifact_id,
            )
            refresh_hypothesis_physics_alignment(memory, turn_id=state["analysis_id"])

        # 更新 GoalItem 状态与真实 artifact_id 绑定
        produced_evs_all = (
            {r.evidence_type for r in (state.get("turn_artifacts") or []) if isinstance(r, ArtifactRef)}
            | {
                EvidenceType(r["evidence_type"])
                for r in (state.get("turn_artifacts") or [])
                if isinstance(r, dict) and r.get("evidence_type")
            }
            | {r.evidence_type for r in new_refs}
        )
        for g in goals:
            for prod_art in all_produced:
                if prod_art.evidence_type in g.required_evidence_types or call.expected_evidence in g.required_evidence_types:
                    if prod_art.artifact_id not in g.supporting_artifact_ids:
                        g.supporting_artifact_ids.append(prod_art.artifact_id)
            if all(req in produced_evs_all for req in g.required_evidence_types) and g.supporting_artifact_ids:
                g.status = "VERIFIED"

        # 保结构配对写入 assistant.tool_calls 与 tool.tool_call_id（由 fold_and_append_messages 原地折叠旧步）
        new_messages.append(
            {
                "role": "assistant",
                "tool_calls": [{"id": call.call_id, "name": art.tool_name}],
            }
        )
        new_messages.append(
            {
                "role": "tool",
                "tool_call_id": call.call_id,
                "artifact_id": art.artifact_id,
                "evidence_type": art.evidence_type.value,
                "highlights": art.brief_highlights,
                "content": art.brief_highlights,
            }
        )

    if len(decision.tool_calls) > 0 and produced_in_batch == 0:
        stalled_rounds += 1
    elif produced_in_batch > 0:
        stalled_rounds = 0

    if memory.active_plan is not None and produced_in_batch > 0:
        emit_turn_event(
            "plan_updated",
            state,
            node="execute_tools",
            step_no=steps_taken,
            payload=_build_plan_updated_payload(memory, str(state.get("plan_action") or "")),
        )

    return {
        "turn_artifacts": [r.model_dump(mode="json") for r in new_refs],
        "messages": new_messages,
        "dedup_ledger": dedup.export_state(),
        "dedup_bounds_ledger": dedup.export_bounds_state(),
        "steps_taken": steps_taken,
        "stalled_rounds": stalled_rounds,
        "cache_hits": rt.get_turn_cache_hits(),
        "detected_changepoints": detected_cps,
        "need_spf_off_bar": need_spf_off_bar,
        "causal_context": causal_context,
        "causal_chart_artifact_id": causal_chart_id,
        "working_memory": memory.model_dump(mode="json"),
        "goals": [g.model_dump(mode="json") for g in goals],
    }


# ============================================================================
# Node 4: closure_gate_node
# ============================================================================


def closure_gate_node(
    state: AgentGraphState,
    rt: ToolRuntime,
) -> dict[str, Any]:
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    goals = [GoalItem.model_validate(g) for g in (state.get("goals") or [])]
    budget = BudgetConfig.model_validate(state.get("budget") or {})
    target_ds_ids = resolve_target_dataset_ids(intent, mounts)

    turn_refs: list[ArtifactRef] = [
        a if isinstance(a, ArtifactRef) else ArtifactRef.model_validate(a)
        for a in (state.get("turn_artifacts") or [])
    ]
    seen_ids = {r.artifact_id for r in turn_refs}
    effective_artifacts: list[ArtifactRef | ToolArtifact] = list(turn_refs)
    for aid in state.get("reused_artifact_ids") or []:
        if aid not in seen_ids:
            loaded = rt.load_artifact(aid)
            if loaded is not None:
                seen_ids.add(aid)
                effective_artifacts.append(loaded)

    started = float(state.get("started_at_monotonic") or time.perf_counter())
    elapsed_s = max(0.0, time.perf_counter() - started)
    steps_taken = int(state.get("steps_taken") or 0)
    stalled_rounds = int(state.get("stalled_rounds") or 0)
    gate_loopbacks = int(state.get("gate_loopbacks") or 0)
    usage = get_turn_llm_usage()
    causal_ctx = state.get("causal_context") or {}

    bind_log_context(node_name="closure_gate", step_no=steps_taken)

    outcome = evaluate_cyclic_closure_gate(
        primary_intent=intent.primary_intent,
        goals=goals,
        artifacts=effective_artifacts,
        required_dataset_ids=target_ds_ids,
        steps_taken=steps_taken,
        elapsed_seconds=elapsed_s,
        budget=budget,
        llm_calls_count=usage["llm_calls"],
        stalled_rounds=stalled_rounds,
        gate_loopbacks=gate_loopbacks,
        need_spf_off_bar=bool(state.get("need_spf_off_bar")),
        causal_evaluation=causal_ctx.get("causal_evaluation"),
        hypothesis_rounds=int(causal_ctx.get("hypothesis_rounds") or 1),
        plan_action=state.get("plan_action"),
    )

    rt.logger.emit(
        "agent_trace",
        "closure_gate_evaluated",
        {
            "analysis_id": state["analysis_id"],
            "verdict": outcome.verdict,
            "stop_reason": outcome.stop_reason,
            "missing_evidence": outcome.missing_evidence,
            "gate_loopbacks": gate_loopbacks,
            "steps_taken": steps_taken,
        },
    )

    updates: dict[str, Any] = {
        "gate_outcome": outcome.model_dump(mode="json"),
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
    }

    if outcome.verdict == "LOOPBACK_TO_PLANNER":
        next_loops = gate_loopbacks + 1
        updates["gate_loopbacks"] = next_loops
        emit_turn_event(
            "gate_loopback",
            state,
            node="closure_gate",
            step_no=steps_taken,
            payload={
                "loop_round": next_loops,
                "max_gate_loops": 2,
                "missing_evidence": list(outcome.missing_evidence),
                "rejection_reasons": list(outcome.rejection_reasons),
                "remediation_hint": outcome.remediation_hint,
                "remaining_step_budget": max(0, budget.max_steps - steps_taken),
                "ui_step_label": f"门禁回环补证 ({next_loops}/2)",
            },
        )
    elif outcome.verdict == "BUDGET_FREEZE":
        updates["is_frozen"] = True
        updates["turn_status"] = "PARTIAL_BUDGET"

    return updates


def route_after_closure_gate(
    state: AgentGraphState,
) -> Literal["harness_planner", "synthesize_and_verify"]:
    verdict = (state.get("gate_outcome") or {}).get("verdict")
    if verdict == "LOOPBACK_TO_PLANNER":
        return "harness_planner"
    return "synthesize_and_verify"


# ============================================================================
# Node 5: synthesize_and_verify_node
# ============================================================================


def synthesize_and_verify_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
) -> dict[str, Any]:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    steps_taken = int(state.get("steps_taken") or 0)
    repair_attempts = int(state.get("repair_attempts") or 0)
    bind_log_context(node_name="synthesize_and_verify", step_no=steps_taken + 1 + repair_attempts)

    analysis_id = state["analysis_id"]
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    fast_mode = state.get("fast_terminal_mode") or "NONE"

    # Fast-Path 1: 纯 SESSION_CONTROL 会话控制指令
    if fast_mode == "SESSION_CONTROL":
        act_briefs: list[str] = []
        for act in intent.control_actions:
            if act.get("action") == "exclude_value":
                act_briefs.append(f"剔除 `{act.get('field')}`={act.get('value')}")
            elif act.get("action") == "assign_role_arm":
                act_briefs.append(f"`{act.get('dataset_id')}` 设为 {act.get('role_arm')}")
            else:
                act_briefs.append(str(act.get("action") or act))
        ctrl_summary = (
            f"已应用会话控制配置：{'；'.join(act_briefs)}，后续查询将自动生效。"
            if act_briefs
            else "已执行会话控制指令，后续查询将自动生效。"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="CONCLUSIVE",
            stop_reason="SESSION_CONTROL_APPLIED",
            direct_answer=f"已执行会话控制指令：{intent.control_actions}，后续查询将自动生效。",
            chat_summary=sanitize_chat_summary_text(ctrl_summary),
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "turn_status": "COMPLETED",
        }

    # Fast-Path 2: 硬超域物理边界 OOS 诚实拒答
    if fast_mode == "OOS_REFUSAL":
        oos_summary = (
            "当前问题超出已挂载 L1 SRS / L2 537 数据域，无法从现有 CSV 直接定界。\n"
            "- 证据缺口：涉及 L3 信令、硬件告警或核心网等域外信息\n"
            "- 排查建议：结合网管告警与 L3 RRC 信令跟踪进一步定位"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="FACT_ONLY_NEED_EXPERT",
            stop_reason="OUT_OF_SCOPE_HONEST_REFUSAL",
            direct_answer=(
                "当前问题涉及超出 L1 SRS（及已挂载 L2 537）数据域的信息（如 L3 信令/硬件告警/核心网事件），"
                "系统无法从当前 CSV 证据直接定界，请结合网管告警或信令跟踪进一步排查。"
            ),
            chat_summary=oos_summary,
            boundary_and_gaps=["问题超出已接入数据源覆盖范围"],
            suggested_expert_actions=["检查对应基站网管告警与 L3 RRC 信令跟踪"],
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "turn_status": "COMPLETED_FACT_ONLY",
        }

    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    datasets = [DatasetAsset.model_validate(d) for d in (state.get("datasets") or [])]
    eff_scope = ScopeFilter.model_validate(state.get("scope") or {})
    budget = BudgetConfig.model_validate(state.get("budget") or {})

    # 按序按 ID 去重加载完整 ToolArtifact（本轮新产物 + 跨轮零重算复用产物，不在 State 中驻留原始 JSON）
    ordered_aids: list[str] = []
    for aid in state.get("reused_artifact_ids") or []:
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)
    for raw_ref in state.get("turn_artifacts") or []:
        aid = raw_ref.artifact_id if isinstance(raw_ref, ArtifactRef) else str(raw_ref.get("artifact_id") or "")
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)

    loaded_artifacts: list[ToolArtifact] = []
    for aid in ordered_aids:
        art = rt.load_artifact(aid)
        if art is not None:
            loaded_artifacts.append(art)

    subj_summary = memory.background.compile_subject_assertion_summary() or intent.detected_subject_assertion
    ctx = AnalysisContext(
        trace_id=state["trace_id"],
        session_id=state["session_id"],
        analysis_id=analysis_id,
        parent_analysis_id=state.get("parent_analysis_id"),
        question=state["question"],
        datasets=datasets,
        mounts=mounts,
        mount_config_hash=str(state.get("mount_config_hash") or ""),
        intent=intent,
        inherited_context=memory.to_legacy_inherited_context(),
        scope=eff_scope,
        primary_grain=intent.start_grain,
        execution_mode="PLAYBOOK" if intent.matched_playbook_id else "EXPLORATORY",
        subject_assertion=subj_summary,
        budget=budget,
    )

    gate_out = state.get("gate_outcome") or {}
    stop_reason = str(gate_out.get("stop_reason") or "GOALS_VERIFIED")
    is_frozen = bool(state.get("is_frozen") or gate_out.get("verdict") == "BUDGET_FREEZE")
    missing_descs = list(gate_out.get("missing_descriptions") or gate_out.get("rejection_reasons") or [])

    step_out = run_synthesis_superstep(
        rt=rt,
        llm_client=llm_client,
        ctx=ctx,
        memory=memory,
        plan_action=str(state.get("plan_action") or ""),
        artifacts=loaded_artifacts,
        stop_reason=stop_reason,
        is_frozen=is_frozen,
        gate_missing_descriptions=missing_descs,
        causal_context=state.get("causal_context"),
        repair_attempts=repair_attempts,
        prev_draft_report=state.get("draft_report_template"),
        prev_draft_chat=state.get("draft_chat_summary_template"),
        prev_diagnostics=state.get("verifier_diagnostics"),
    )

    usage = get_turn_llm_usage()

    if step_out["needs_repair"]:
        next_attempt = int(step_out["repair_attempts"])
        emit_turn_event(
            "verifier_repair",
            state,
            node="synthesize_and_verify",
            step_no=steps_taken + next_attempt,
            payload={
                "attempt": next_attempt,
                "max_repairs": MAX_VERIFIER_REPAIRS,
                "target_field": step_out["target_field"],
                "diagnostics": step_out["verifier_diagnostics"],
                "action": "SELF_REPAIR_RETRY",
                "ui_step_label": f"核验自修复 ({next_attempt}/{MAX_VERIFIER_REPAIRS})",
            },
        )
        return {
            "repair_attempts": next_attempt,
            "draft_report_template": step_out["draft_report_template"],
            "draft_chat_summary_template": step_out["draft_chat_summary_template"],
            "verifier_diagnostics": step_out["verifier_diagnostics"],
            "causal_context": step_out["causal_context"],
            "final_report": None,
            "llm_calls_count": usage["llm_calls"],
            "llm_tokens_in": usage["llm_tokens_in"],
            "llm_tokens_out": usage["llm_tokens_out"],
        }

    final_rep: FinalReport = step_out["final_report"]
    if final_rep.output_mode == "PARTIAL_BUDGET":
        final_status: Literal["COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"] = "PARTIAL_BUDGET"
    elif final_rep.output_mode == "CONCLUSIVE":
        final_status = "COMPLETED"
    else:
        final_status = "COMPLETED_FACT_ONLY"

    return {
        "final_report": final_rep.model_dump(mode="json"),
        "causal_context": step_out["causal_context"],
        "repair_attempts": int(step_out["repair_attempts"]),
        "verifier_diagnostics": [],
        "turn_status": final_status,
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
    }


def route_after_verify(
    state: AgentGraphState,
) -> Literal["repair_loop", "end"]:
    if state.get("final_report") is None:
        return "repair_loop"
    return "end"


# ============================================================================
# BesaMaster v7.0-Lean: Unified Single-Loop CodeAgent Nodes (Nodes 1 ~ 5)
# ============================================================================

_V70_ROLE_ARM_EQ_RE = re.compile(r"\brole_arm\s*=\s*['\"]([AB])['\"]", re.IGNORECASE)
_V70_ROLE_ARM_IN_RE = re.compile(
    r"\brole_arm\s+IN\s*\(\s*([^)]+)\)",
    re.IGNORECASE,
)


def is_v70_codeagent_enabled(llm_client: Any, settings: Any | None = None) -> bool:
    """判定是否启用 BesaMaster v7.0-Lean 统一单环 CodeAgent 主轨。

    100% 保护存量兼容：
    - `settings.playbook_only=True` -> False（强制走 v6.2 确定性 Playbook 轨）
    - 离线模式（`is_live=False`）或仅实现 `chat_json()` 的旧 mock LLM -> False（100% 走 v6.2 旧轨）
    - 在线且具备 `chat_messages` 能力的 LLM 客户端 -> True（走 v7.0 单环 CodeAgent 轨）
    """
    if settings is not None and bool(getattr(settings, "playbook_only", False)):
        return False
    return bool(
        llm_client is not None
        and bool(getattr(llm_client, "is_live", False))
        and callable(getattr(llm_client, "chat_messages", None))
    )


def _infer_covered_dataset_ids_for_query(
    *,
    call_ds_ids: list[str],
    has_ab_arms: bool,
    ab_arm_dataset_ids: dict[str, str],
    sql_or_where_texts: list[str],
    rows: list[dict[str, Any]] | None = None,
) -> list[str]:
    """推断单次 SQL / stat_tool 执行实际覆盖的 dataset_id 集合（供 SOL-01 INV-5 精确审计）。"""
    base_ids = [str(d) for d in call_ds_ids if d]
    if not has_ab_arms or len(ab_arm_dataset_ids) < 2:
        return base_ids

    arm_a_id = str(ab_arm_dataset_ids.get("A") or "")
    arm_b_id = str(ab_arm_dataset_ids.get("B") or "")
    combined_sql = "\n".join(t for t in sql_or_where_texts if t)

    if combined_sql:
        mentioned_arms: set[str] = set()
        for m in _V70_ROLE_ARM_EQ_RE.finditer(combined_sql):
            mentioned_arms.add(m.group(1).upper())
        for m_in in _V70_ROLE_ARM_IN_RE.finditer(combined_sql):
            inner = m_in.group(1)
            for arm_lit in re.findall(r"['\"]([AB])['\"]", inner, re.IGNORECASE):
                mentioned_arms.add(arm_lit.upper())
        if arm_a_id and arm_a_id in combined_sql:
            mentioned_arms.add("A")
        if arm_b_id and arm_b_id in combined_sql:
            mentioned_arms.add("B")
        if mentioned_arms == {"A"} and arm_a_id:
            return [arm_a_id]
        if mentioned_arms == {"B"} and arm_b_id:
            return [arm_b_id]

    if isinstance(rows, list) and rows:
        row_ds: list[str] = []
        has_arm_or_ds_col = False
        for row in rows:
            if not isinstance(row, dict):
                continue
            if "role_arm" in row or "dataset_id" in row:
                has_arm_or_ds_col = True
            raw_arm = str(row.get("role_arm") or "").strip().upper()
            if raw_arm in ab_arm_dataset_ids:
                did = str(ab_arm_dataset_ids[raw_arm])
                if did and did not in row_ds:
                    row_ds.append(did)
            raw_did = str(row.get("dataset_id") or "").strip()
            if raw_did and raw_did not in row_ds:
                row_ds.append(raw_did)
        if has_arm_or_ds_col and row_ds:
            return row_ds

    return base_ids


def _canonical_metric_token(col_or_mp: str) -> str:
    """提取指标规范特征根用于识别同一指标的新旧净值替换（如 raw_mean_srsMaxTmDelay vs clean_mean_srsMaxTmDelay）。"""
    s = str(col_or_mp or "").strip()
    if "::" in s:
        s = s.split("::", 1)[1]
    if "." in s:
        s = s.rsplit(".", 1)[-1]
    s = re.sub(
        r"^(?:raw|clean|valid|unfiltered|filtered|avg|mean|p50|median|max|min|std|rf_dbm_mean)_+",
        "",
        s,
        flags=re.IGNORECASE,
    )
    s = re.sub(
        r"_+(?:raw|clean|valid|unfiltered|filtered|avg|mean|p50|median|max|min|std|dbm|db|pct|ratio)$",
        "",
        s,
        flags=re.IGNORECASE,
    )
    return s.lower()


def supersede_tainted_claims(
    claim_registry: dict[str, Any],
    forbidden_tainted_values: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Verifier 3.0 证据池 SUPERSEDED_TAINTED 作废协议：
    当同一指标存在先前未过滤/raw 脏统计值（suspect_sentinel_unfiltered=True 或 >=10x 且 >=1000 的污染均值），
    且后续出现基于已清洗视图/过滤后的同源净值时，自动将旧条目状态置为 SUPERSEDED_TAINTED 并写入黑名单。
    同时兼容 dict 条目与 ClaimableMetric 模型实例；若传入 forbidden_tainted_values 列表则同步原位追加。
    """
    blacklist: list[dict[str, Any]] = forbidden_tainted_values if forbidden_tainted_values is not None else []
    seen_vals: set[float] = set()
    for item in blacklist:
        if isinstance(item, dict) and isinstance(item.get("value"), (int, float)):
            seen_vals.add(round(float(item["value"]), 4))
        elif isinstance(item, (int, float)):
            seen_vals.add(round(float(item), 4))

    def _get(obj: Any, attr: str, default: Any = None) -> Any:
        if isinstance(obj, dict):
            return obj.get(attr, default)
        return getattr(obj, attr, default)

    def _set_status(obj: Any, st: str) -> None:
        if isinstance(obj, dict):
            obj["status"] = st
        elif hasattr(obj, "status"):
            setattr(obj, "status", st)

    # 收集所有干净的活跃数值指标（按规范指标根索引）
    clean_by_root: dict[str, list[float]] = {}
    for _cid, entry in claim_registry.items():
        if not isinstance(entry, dict) and not hasattr(entry, "value"):
            continue
        if str(_get(entry, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED":
            val = _get(entry, "value")
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                rv = round(float(val), 4)
                if rv not in seen_vals:
                    seen_vals.add(rv)
                    blacklist.append(
                        {
                            "value": rv,
                            "unit": str(_get(entry, "unit", "") or ""),
                            "metric": str(_get(entry, "source_column") or _get(entry, "metric_path") or ""),
                            "reason": "SUPERSEDED_TAINTED 历史污染均值",
                        }
                    )
            continue
        if bool(_get(entry, "suspect_sentinel_unfiltered", False)):
            continue
        val = _get(entry, "value")
        if not isinstance(val, (int, float)) or isinstance(val, bool):
            continue
        root = _canonical_metric_token(str(_get(entry, "source_column") or _get(entry, "metric_path") or ""))
        if root:
            clean_by_root.setdefault(root, []).append(float(val))

    if not clean_by_root:
        return blacklist

    for _cid, entry in claim_registry.items():
        if not isinstance(entry, dict) and not hasattr(entry, "value"):
            continue
        if str(_get(entry, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED":
            continue
        val = _get(entry, "value")
        if not isinstance(val, (int, float)) or isinstance(val, bool):
            continue
        fval = float(val)
        root = _canonical_metric_token(str(_get(entry, "source_column") or _get(entry, "metric_path") or ""))
        clean_vals = clean_by_root.get(root) or []
        if not clean_vals:
            # 允许基于同一列关键字子串匹配（如 ext_delay vs avg_ext_delay）
            for c_root, c_vals in clean_by_root.items():
                if root and c_root and len(root) >= 4 and len(c_root) >= 4 and (root in c_root or c_root in root):
                    clean_vals = c_vals
                    break
        if not clean_vals:
            continue

        is_tainted = False
        if bool(_get(entry, "suspect_sentinel_unfiltered", False)):
            # 若存在同源净值且二者显著不同，直接作废旧 raw 脏值
            if any(abs(fval - cv) > max(1.0, 0.2 * abs(cv)) for cv in clean_vals):
                is_tainted = True
        elif abs(fval) >= 1000.0:
            # V-68 (W3-E1): 启发式断崖哨兵作废严格限定于 L1 哨兵易感列（严禁误杀干净 L2 537 指标
            # 如 tb_total_bytes / tb0TbByteLength / allocRbNum / bytes / v_l2_537 或显式 suspect_sentinel_unfiltered=False 产物）
            digest_s = str(_get(entry, "sql_or_op_digest", "") or "").lower()
            sig_s = " ".join(
                str(_get(entry, k, "") or "")
                for k in ("source_column", "metric_path", "label")
            ).lower()
            unit_low = str(_get(entry, "unit", "") or "").strip().lower()
            explicit_clean_flag = (
                ("suspect_sentinel_unfiltered" in entry and entry.get("suspect_sentinel_unfiltered") is False)
                if isinstance(entry, dict)
                else (
                    hasattr(entry, "suspect_sentinel_unfiltered")
                    and getattr(entry, "suspect_sentinel_unfiltered") is False
                )
            )
            is_raw_l1_digest = (
                ("v_l1_srs_raw" in digest_s)
                and ("v_l2_537" not in digest_s)
                and ("v_l1_srs_valid" not in digest_s)
            )
            is_l2_or_non_sentinel = bool(
                "v_l2_537" in digest_s
                or "v_l1_srs_valid" in digest_s
                or "v_l1_srs_resource" in digest_s
                or "v_l1_ue_sounding_round" in digest_s
                or unit_low
                in (
                    "条",
                    "个",
                    "行",
                    "次",
                    "byte",
                    "bytes",
                    "b",
                    "kb",
                    "mb",
                    "rb",
                    "prb",
                    "byte/rb",
                    "b/rb",
                    "mbps",
                    "kbps",
                    "bps",
                )
                or re.search(
                    r"(?:tb_total_bytes|tb0tbbytelength|tb1tbbytelength|tb_bytes|allocRbNum|alloc_rb|"
                    r"se_byte_per_rb|byte_per_rb|bytes?\b|bler|schmcs|sumcs|surank|schedrank|schrank|"
                    r"acknack|harq|ambr|v_l2_537|throughput|tpt|"
                    r"(?:^|_)(?:cnt|count|rows|total|records|num_records|record_num|samples|sample_num|row_num|users|ue_cnt)(?:$|_))",
                    sig_s,
                    re.IGNORECASE,
                )
            )
            is_l1_sentinel_prone = bool(
                is_raw_l1_digest
                or re.search(
                    r"(?:usrrsrp|srsuenidb|presinr|postsinr|instbfsinrgain|bfgain|chereliarho|"
                    r"tavalue|ta_value|portfreqrsrp|freqantni|sinr|rsrp|nidb|delay|phase|extlongtail)",
                    sig_s,
                    re.IGNORECASE,
                )
            )
            if (
                not is_l2_or_non_sentinel
                and is_l1_sentinel_prone
                and (not explicit_clean_flag or is_raw_l1_digest)
            ):
                min_clean = min(abs(cv) for cv in clean_vals)
                if abs(fval) >= max(1000.0, 10.0 * max(min_clean, 1.0)):
                    is_tainted = True

        if is_tainted:
            _set_status(entry, "SUPERSEDED_TAINTED")
            rv = round(fval, 4)
            if rv not in seen_vals:
                seen_vals.add(rv)
                blacklist.append(
                    {
                        "value": rv,
                        "unit": str(_get(entry, "unit", "") or ""),
                        "metric": str(_get(entry, "source_column") or _get(entry, "metric_path") or ""),
                        "reason": "SUPERSEDED_TAINTED 含哨兵未过滤脏统计值（已被同源净值替代）",
                    }
                )
    return blacklist


def merge_queried_entity_whitelists(
    base: dict[str, list[Any]] | None,
    incoming: dict[str, list[Any]] | None,
    *,
    max_per_bucket: int = 500,
) -> dict[str, list[Any]]:
    """按实体类型分桶合并 QueriedEntityWhitelist（严禁压成无类型整数池）。"""
    out: dict[str, list[Any]] = {}
    for src in (base or {}, incoming or {}):
        if not isinstance(src, dict):
            continue
        for bucket, vals in src.items():
            if not isinstance(vals, list):
                continue
            cur = out.setdefault(str(bucket), [])
            seen = {str(x) for x in cur}
            for v in vals:
                sv = str(v).strip()
                if sv and sv not in seen and len(cur) < max_per_bucket:
                    seen.add(sv)
                    cur.append(v)
    return out


_HARNESS_PSEUDO_DISPLAY_UNITS_LOWER: frozenset[str] = frozenset(
    {"raw", "id", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "none", "null"}
)


def _merge_artifact_claims_into_registry(
    claim_registry: dict[str, dict[str, Any]],
    artifact: ToolArtifact,
) -> tuple[dict[str, dict[str, Any]], int]:
    """将工具产物中的 ClaimableMetric 合入纯 JSON claim_registry，强制按 artifact_id 隔离去重键严防跨 SQL 覆写（P0-3）。"""
    mp_to_cid: dict[str, str] = {}
    for cid, entry in claim_registry.items():
        if isinstance(entry, dict) and entry.get("metric_path"):
            raw_existing_mp = str(entry["metric_path"])
            existing_aid = str(entry.get("artifact_id") or "").strip()
            if "::" in raw_existing_mp:
                mp_to_cid[raw_existing_mp] = str(cid)
            elif existing_aid:
                mp_to_cid[f"{existing_aid}::{raw_existing_mp}"] = str(cid)
            else:
                mp_to_cid[raw_existing_mp] = str(cid)

    next_idx = len(claim_registry) + 1
    new_briefs: dict[str, dict[str, Any]] = {}
    added_cnt = 0
    art_id = str(artifact.artifact_id or "art")

    for raw_mp, raw_cm in (artifact.claimable_metrics or {}).items():
        cm = (
            raw_cm
            if isinstance(raw_cm, ClaimableMetric)
            else ClaimableMetric.model_validate(raw_cm)
        )
        base_mp = str(cm.metric_path or raw_mp)
        scoped_mp = base_mp if "::" in base_mp else f"{art_id}::{base_mp}"
        if scoped_mp in mp_to_cid:
            cid = mp_to_cid[scoped_mp]
        else:
            while f"c{next_idx}" in claim_registry:
                next_idx += 1
            cid = f"c{next_idx}"
            next_idx += 1
            mp_to_cid[scoped_mp] = cid
            added_cnt += 1

        raw_unit = str(cm.unit or "").strip()
        clean_unit = "" if raw_unit.lower() in _HARNESS_PSEUDO_DISPLAY_UNITS_LOWER else raw_unit
        dumped = cm.model_dump(mode="json")
        dumped["metric_path"] = scoped_mp
        dumped["artifact_id"] = art_id
        dumped["unit"] = clean_unit
        claim_registry[cid] = dumped
        brief_item: dict[str, Any] = {
            "metric_path": base_mp,
            "label": cm.label,
            "value": cm.value,
            "unit": clean_unit,
            "sample_size": cm.sample_size,
            "coverage_status": cm.coverage_status,
        }
        if str(cm.status or "ACTIVE").upper() != "ACTIVE":
            brief_item["status"] = cm.status
        new_briefs[cid] = brief_item
    return new_briefs, added_cnt


def _build_compact_v70_tool_payload(
    *,
    tool_name: str,
    op_label: str,
    artifact: ToolArtifact,
    registered_claims: dict[str, dict[str, Any]],
    child_chart_refs: list[dict[str, Any]] | None = None,
    anti_dilution_warning: str | None = None,
) -> dict[str, Any]:
    """构造回传给 investigator_messages 的紧凑工具结果载荷（<= 1800 chars，削减冗余字段控制单轮 Token）。"""
    sd = artifact.summary_dict if isinstance(artifact.summary_dict, dict) else {}
    payload: dict[str, Any] = {
        "artifact_id": artifact.artifact_id,
        "tool_name": tool_name,
        "op": op_label,
        "row_count": artifact.row_count,
        "coverage_status": artifact.coverage_status,
        "brief_highlights": str(artifact.brief_highlights or "")[:240],
    }
    if anti_dilution_warning:
        payload["anti_dilution_warning"] = anti_dilution_warning
    if registered_claims:
        payload["registered_claims"] = registered_claims
    if artifact.limitations:
        payload["limitations"] = list(artifact.limitations[:3])

    if tool_name == "discover_workspace":
        for k in (
            "views_available",
            "matched_columns",
            "matched_count",
            "total_columns_indexed",
        ):
            if k in sd:
                payload[k] = sd[k]
    elif tool_name == "load_skill":
        # P0-4: 仅回传紧凑 sop_text 与缺列提醒，剔除与 sop_text 高度重复的原始大列表
        for k in ("skill_id", "title", "missing_columns_in_dataset", "sop_text"):
            if k in sd:
                payload[k] = sd[k]
    elif tool_name == "run_sql":
        rows = sd.get("sql_rows") if "sql_rows" in sd else sd.get("rows")
        if isinstance(rows, list):
            payload["rows"] = rows[:10]
            payload["total_rows"] = len(rows)
        if sd.get("truncation_hint"):
            payload["truncation_hint"] = sd["truncation_hint"]
        aud_n = sd.get("audit_row_count")
        if aud_n is None:
            aud_n = sd.get("audit_row_cnt")
        if aud_n is not None:
            payload["audit_row_count"] = int(aud_n or 0)
    elif tool_name == "run_stat_tool":
        compact_sd = {
            k: v
            for k, v in sd.items()
            if k not in ("raw_samples", "sample_values", "bootstrap_samples", "child_chart_refs", "excluded_coordinate_cols")
        }
        refs = child_chart_refs if child_chart_refs is not None else (
            sd.get("child_chart_refs") if isinstance(sd.get("child_chart_refs"), list) else []
        )
        if refs:
            compact_sd["child_chart_count"] = len(refs)
            compact_sd["child_chart_titles"] = [
                str(r.get("brief_highlights") or r.get("artifact_id") or "")[:64]
                for r in refs[:15]
                if isinstance(r, dict)
            ]
        payload["stat_summary"] = compact_sd
    elif tool_name == "emit_chart":
        chart_info: dict[str, Any] = {
            "chart_type": sd.get("chart_type") or op_label,
            "title": sd.get("title"),
            "row_count": artifact.row_count,
            "empty": bool(sd.get("empty")),
            "downsampled": bool(sd.get("downsampled")),
            "has_chart_spec": bool(artifact.chart_spec_path),
        }
        if sd.get("regime_digest"):
            chart_info["regime_digest"] = sd["regime_digest"]
        payload["chart"] = chart_info
    else:
        if sd:
            payload["summary"] = sd
    return sanitize_json_value(payload)


def _compute_subentity_dispersion_signal(
    con: duckdb.DuckDBPyConnection,
    meta: dict[str, Any],
    recipes: dict[str, dict[str, Any]],
    active_vector_dims: dict[str, int],
) -> dict[str, Any]:
    """Pure DuckDB single-shot lightweight dispersion probe (<15ms) over L1 SRS narrow columns.

    Computes:
    - Cross-resource RSRP spread within same `(bwpId, freqUserRbNum)` sounding rounds:
      `delta_p50_spread_db`, `p90_spread_db`, `p50_spread_db`, `min_pre_sinr_db`, `cross_bandwidth_only`
    - Cross-stream BFGain spread across active `instBfSinrGain[0..K-1]`:
      `delta_p50_bfgain_spread_db`, `p90_bfgain_spread_db`, `active_bfgain_dims`
    """
    if not meta.get("has_l1"):
        return {}
    rec = recipes.get("v_l1_srs_valid") or recipes.get("v_l1_srs_resource")
    if not isinstance(rec, dict) or not rec.get("read_src_sql"):
        return {}

    read_src_sql = str(rec["read_src_sql"])
    where_sql = str(rec.get("where_sql") or "TRUE")
    merged_sentinels: dict[str, list[Any]] = rec.get("merged_sentinels") or {}
    l1_cols = [str(c) for c in (meta.get("l1_columns") or rec.get("columns") or [])]
    l1_col_by_low = {c.lower(): c for c in l1_cols}

    sig: dict[str, Any] = {}

    def _clean_num_expr(col_real: str, lo: float, hi: float) -> str:
        q = sql_ident(col_real)
        s_vals = merged_sentinels.get(col_real) or []
        sent_clause = ""
        if s_vals:
            lits = ", ".join(str(v) for v in s_vals if isinstance(v, (int, float)))
            if lits:
                sent_clause = f" AND TRY_CAST(src.{q} AS DOUBLE) NOT IN ({lits})"
        return (
            f"CASE WHEN TRY_CAST(src.{q} AS DOUBLE) BETWEEN {lo} AND {hi}{sent_clause} "
            f"THEN TRY_CAST(src.{q} AS DOUBLE) ELSE NULL END"
        )

    # Part A: Cross-resource RSRP spread within same (bwpId, freqUserRbNum) & sounding round
    res_col = l1_col_by_low.get("resourceid")
    rsrp_col = l1_col_by_low.get("usrrsrp")
    sinr_col = l1_col_by_low.get("presinr")
    if res_col and rsrp_col:
        ds_expr = "src.dataset_id" if "dataset_id" in l1_col_by_low else "'ds'"
        cell_expr = f"src.{sql_ident(l1_col_by_low['cell_key'])}" if "cell_key" in l1_col_by_low else "'c'"
        crnti_expr = f"src.{sql_ident(l1_col_by_low['crnti'])}" if "crnti" in l1_col_by_low else "0"
        if "sounding_round_id" in l1_col_by_low:
            rnd_expr = f"src.{sql_ident(l1_col_by_low['sounding_round_id'])}"
        elif "radio_slot" in l1_col_by_low:
            rnd_expr = f"FLOOR(COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), 0.0) / 80.0)"
        elif "file_row_id" in l1_col_by_low:
            rnd_expr = f"FLOOR(COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0) / 4.0)"
        else:
            rnd_expr = "0"
        bwp_expr = f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['bwpid'])} AS BIGINT), -1)" if "bwpid" in l1_col_by_low else "0"
        rb_expr = f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['frequserrbnum'])} AS BIGINT), -1)" if "frequserrbnum" in l1_col_by_low else "0"
        ord_expr = (
            f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), "
            f"TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0)"
            if ("radio_slot" in l1_col_by_low and "file_row_id" in l1_col_by_low)
            else (
                f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), 0.0)"
                if "radio_slot" in l1_col_by_low
                else (
                    f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0)"
                    if "file_row_id" in l1_col_by_low
                    else "0.0"
                )
            )
        )
        rsrp_clean = _clean_num_expr(rsrp_col, -200.0, 100.0)
        sinr_clean = _clean_num_expr(sinr_col, -50.0, 80.0) if sinr_col else "NULL::DOUBLE"
        res_q = sql_ident(res_col)
        try:
            res_row = con.execute(
                f"""
                WITH rounds AS (
                    SELECT
                        {ds_expr} AS _ds,
                        {cell_expr} AS _cell,
                        {crnti_expr} AS _crnti,
                        {rnd_expr} AS _rnd,
                        {bwp_expr} AS _bwp,
                        {rb_expr} AS _rb,
                        MAX({rsrp_clean}) - MIN({rsrp_clean}) AS spread_db,
                        MIN({sinr_clean}) AS min_sinr,
                        MIN({ord_expr}) AS ord_val
                    FROM {read_src_sql} AS src
                    WHERE ({where_sql}) AND src.{res_q} IS NOT NULL
                    GROUP BY 1, 2, 3, 4, 5, 6
                    HAVING COUNT(DISTINCT src.{res_q}) >= 2
                       AND COUNT({rsrp_clean}) >= 2
                ),
                ranked AS (
                    SELECT
                        spread_db,
                        min_sinr,
                        ROW_NUMBER() OVER (ORDER BY ord_val) AS rn,
                        COUNT(*) OVER () AS tot
                    FROM rounds
                )
                SELECT
                    COUNT(*) AS round_cnt,
                    QUANTILE_CONT(spread_db, 0.50) AS p50_spread,
                    QUANTILE_CONT(spread_db, 0.90) AS p90_spread,
                    MAX(spread_db) AS max_spread,
                    CASE WHEN COUNT(min_sinr) >= 10
                         THEN QUANTILE_CONT(min_sinr, 0.10)
                         ELSE MIN(min_sinr) END AS min_pre_sinr,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn <= tot / 2.0) AS h1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot / 2.0) AS h1_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot / 2.0) AS h2_p50,
                    COUNT(*) FILTER (WHERE rn > tot / 2.0) AS h2_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn <= tot * 0.25) AS q1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot * 0.25) AS q1_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot * 0.75) AS q4_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.75) AS q4_n
                FROM ranked
                """
            ).fetchone()
            if res_row and int(res_row[0] or 0) > 0:
                round_cnt = int(res_row[0])
                p50_sp = float(res_row[1]) if res_row[1] is not None else 0.0
                p90_sp = float(res_row[2]) if res_row[2] is not None else 0.0
                max_sp = float(res_row[3]) if res_row[3] is not None else 0.0
                min_sinr_v = float(res_row[4]) if res_row[4] is not None else None
                h1_p50, h1_n = res_row[5], int(res_row[6] or 0)
                h2_p50, h2_n = res_row[7], int(res_row[8] or 0)
                delta_half = (
                    abs(float(h2_p50) - float(h1_p50))
                    if (h1_p50 is not None and h2_p50 is not None and h1_n >= 2 and h2_n >= 2)
                    else 0.0
                )
                q_vals: list[float] = []
                for qp_idx, qn_idx in ((9, 10), (11, 12), (13, 14), (15, 16)):
                    if res_row[qp_idx] is not None and int(res_row[qn_idx] or 0) >= 3:
                        q_vals.append(float(res_row[qp_idx]))
                delta_q = (max(q_vals) - min(q_vals)) if len(q_vals) >= 2 else 0.0
                delta_p50 = max(delta_half, delta_q)
                sig["same_bw_multi_res_rounds"] = round_cnt
                sig["p50_spread_db"] = round(p50_sp, 2)
                sig["p90_spread_db"] = round(p90_sp, 2)
                sig["max_spread_db"] = round(max_sp, 2)
                sig["delta_p50_spread_db"] = round(delta_p50, 2)
                if min_sinr_v is not None:
                    sig["min_pre_sinr_db"] = round(min_sinr_v, 2)
                sig["cross_bandwidth_only"] = False
            else:
                sig["same_bw_multi_res_rounds"] = 0
                sig["cross_bandwidth_only"] = True
        except Exception:
            pass

    # Part B: Cross-stream instBfSinrGain[0..K-1] spread (lambda-free list_max / list_min)
    bf_idx_cols: list[tuple[int, str]] = []
    bf_pat = re.compile(r"^instBfSinrGain\[(\d+)\]$", re.IGNORECASE)
    for c in l1_cols:
        m = bf_pat.match(c)
        if m:
            bf_idx_cols.append((int(m.group(1)), c))
    bf_idx_cols.sort(key=lambda x: x[0])
    active_bf_k = int(active_vector_dims.get("instBfSinrGain") or 0)
    if active_bf_k >= 2:
        bf_idx_cols = [pair for pair in bf_idx_cols if pair[0] < active_bf_k]
    else:
        bf_idx_cols = bf_idx_cols[:8]

    if len(bf_idx_cols) >= 2:
        clean_terms = [_clean_num_expr(cname, -100.0, 100.0) for _, cname in bf_idx_cols]
        list_expr = "[" + ", ".join(clean_terms) + "]"
        cnt_expr = " + ".join(f"(CASE WHEN ({t}) IS NOT NULL THEN 1 ELSE 0 END)" for t in clean_terms)
        ord_bf_expr = (
            f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), 0.0)"
            if "radio_slot" in l1_col_by_low
            else (
                f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0)"
                if "file_row_id" in l1_col_by_low
                else "0.0"
            )
        )
        try:
            bf_row = con.execute(
                f"""
                WITH bf_rows AS (
                    SELECT
                        (list_max({list_expr}) - list_min({list_expr})) AS bf_spread,
                        {ord_bf_expr} AS ord_val
                    FROM {read_src_sql} AS src
                    WHERE ({where_sql}) AND ({cnt_expr}) >= 2
                ),
                ranked AS (
                    SELECT
                        bf_spread,
                        ROW_NUMBER() OVER (ORDER BY ord_val) AS rn,
                        COUNT(*) OVER () AS tot
                    FROM bf_rows
                    WHERE bf_spread IS NOT NULL
                )
                SELECT
                    COUNT(*) AS bf_cnt,
                    QUANTILE_CONT(bf_spread, 0.50) AS p50_bf,
                    QUANTILE_CONT(bf_spread, 0.90) AS p90_bf,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn <= tot / 2.0) AS h1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot / 2.0) AS h1_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot / 2.0) AS h2_p50,
                    COUNT(*) FILTER (WHERE rn > tot / 2.0) AS h2_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn <= tot * 0.25) AS q1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot * 0.25) AS q1_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot * 0.75) AS q4_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.75) AS q4_n
                FROM ranked
                """
            ).fetchone()
            if bf_row and int(bf_row[0] or 0) > 0:
                p50_bf = float(bf_row[1]) if bf_row[1] is not None else 0.0
                p90_bf = float(bf_row[2]) if bf_row[2] is not None else 0.0
                h1_p50, h1_n = bf_row[3], int(bf_row[4] or 0)
                h2_p50, h2_n = bf_row[5], int(bf_row[6] or 0)
                delta_half_bf = (
                    abs(float(h2_p50) - float(h1_p50))
                    if (h1_p50 is not None and h2_p50 is not None and h1_n >= 2 and h2_n >= 2)
                    else 0.0
                )
                q_bf: list[float] = []
                for qp_idx, qn_idx in ((7, 8), (9, 10), (11, 12), (13, 14)):
                    if bf_row[qp_idx] is not None and int(bf_row[qn_idx] or 0) >= 3:
                        q_bf.append(float(bf_row[qp_idx]))
                delta_q_bf = (max(q_bf) - min(q_bf)) if len(q_bf) >= 2 else 0.0
                sig["active_bfgain_dims"] = len(bf_idx_cols)
                sig["p50_bfgain_spread_db"] = round(p50_bf, 2)
                sig["p90_bfgain_spread_db"] = round(p90_bf, 2)
                sig["delta_p50_bfgain_spread_db"] = round(max(delta_half_bf, delta_q_bf), 2)
        except Exception:
            pass

    if not sig:
        return {}
    res_tear, stream_tear = evaluate_dispersion_signal_flags(sig)
    sig["resource_tearing_detected"] = bool(res_tear)
    sig["stream_tearing_detected"] = bool(stream_tear)
    return sanitize_json_value(sig)


def _snapshot_workspace_metadata(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount],
    scope: ScopeFilter | None,
    compute_dispersion: bool = True,
) -> dict[str, Any]:
    """Wave 1 极速只读工作区元数据快照（defer_views=True，<15ms）：
    采集全部语义视图列名、活跃向量维数 [0..K-1]、自动检出哨兵、scale 双口径列及轻量防稀释撕裂信号。
    """
    empty: dict[str, Any] = {
        "active_view_columns": {},
        "available_views": [],
        "active_vector_dims": {},
        "auto_detected_sentinels": {},
        "scaled_columns": {},
        "subentity_dispersion_signal": {},
    }
    if not dataset_ids:
        return empty
    try:
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        with _open_session_duckdb_compat(
            rt.db,
            catalog=rt.catalog,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
            threads=1,
            memory_limit="256MB",
            defer_views=True,
        ) as (con, meta):
            view_cols: dict[str, list[str]] = {}
            recipes: dict[str, dict[str, Any]] = meta.get("_view_recipes") or {}
            ordered_vnames = (
                "v_l1_ue_sounding_round",
                "v_l1_srs_resource",
                "v_l1_srs_valid",
                "v_l1_timefreq_ni",
                "v_l1_srs_raw",
                "v_audit_rows",
                "v_l2_537_tti",
                "v_l2_537_valid",
            )
            for vname in ordered_vnames:
                rec = recipes.get(vname)
                if isinstance(rec, dict) and rec.get("columns"):
                    view_cols[vname] = [str(c) for c in rec["columns"]]
            for vname, rec in recipes.items():
                if vname not in view_cols and isinstance(rec, dict) and rec.get("columns"):
                    view_cols[str(vname)] = [str(c) for c in rec["columns"]]
            if not view_cols.get("v_l1_srs_valid") and meta.get("l1_columns"):
                view_cols["v_l1_srs_valid"] = [str(c) for c in meta["l1_columns"]]
            if not view_cols.get("v_l2_537_valid") and meta.get("l2_columns"):
                view_cols["v_l2_537_valid"] = [str(c) for c in meta["l2_columns"]]

            available_views: list[str] = []
            raw_av = meta.get("available_views")
            if isinstance(raw_av, list) and raw_av:
                available_views = [str(v) for v in raw_av if str(v) and str(v) != "v_l1_srs_arrays"]
            else:
                if meta.get("has_l1"):
                    available_views.extend(
                        [
                            "v_l1_ue_sounding_round",
                            "v_l1_srs_resource",
                            "v_l1_srs_valid",
                            "v_l1_timefreq_ni",
                            "v_l1_srs_raw",
                            "v_audit_rows",
                        ]
                    )
                if meta.get("has_l2"):
                    available_views.extend(["v_l2_537_tti", "v_l2_537_valid"])
                if meta.get("has_l1") and meta.get("has_l2"):
                    available_views.append("v_segment_window")

            # Active Vector Dimensions [0..K-1]
            active_vector_dims: dict[str, int] = {}
            raw_dims = meta.get("active_vector_dims")
            if isinstance(raw_dims, dict) and raw_dims:
                for k_fam, v_dim in raw_dims.items():
                    try:
                        vi = int(v_dim)
                        if vi > 0:
                            active_vector_dims[str(k_fam)] = vi
                    except (TypeError, ValueError):
                        continue
            elif meta.get("has_l1"):
                l1_cols = [str(c) for c in (meta.get("l1_columns") or view_cols.get("v_l1_srs_valid") or [])]
                for fam in ("instBfSinrGain", "postSinrPerUe", "portFreqRsrpUser", "cheReliaRho"):
                    fam_re = re.compile(rf"^{re.escape(fam)}\[(\d+)\]$")
                    idxs = sorted(int(m.group(1)) for c in l1_cols if (m := fam_re.match(c)))
                    if idxs:
                        active_vector_dims[fam] = max(idxs) + 1

            # Auto-Detected Sentinels
            raw_auto_s = meta.get("auto_detected_sentinels")
            auto_detected_sentinels: dict[str, Any] = (
                sanitize_json_value(raw_auto_s) if isinstance(raw_auto_s, dict) else {}
            )

            # Scaled Columns (Raw vs Physical Caliber)
            raw_scaled = meta.get("scaled_columns")
            scaled_columns: dict[str, Any] = (
                sanitize_json_value(raw_scaled) if isinstance(raw_scaled, dict) else {}
            )
            if not scaled_columns and meta.get("has_l1") and callable(
                getattr(rt.catalog, "get_column_scale_offset", None)
            ):
                for c in meta.get("l1_columns") or view_cols.get("v_l1_srs_valid") or []:
                    try:
                        sc_info = rt.catalog.get_column_scale_offset(str(c), source_type="l1_srs")
                    except Exception:
                        sc_info = None
                    if sc_info is not None:
                        s_val, o_val, u_val = sc_info
                        if s_val is not None and (abs(float(s_val) - 1.0) > 1e-12 or abs(float(o_val or 0.0)) > 1e-12):
                            scaled_columns[str(c)] = {
                                "scale": float(s_val),
                                "offset": float(o_val or 0.0),
                                "unit": str(u_val or ""),
                            }

            dispersion_sig: dict[str, Any] = {}
            if compute_dispersion and meta.get("has_l1"):
                dispersion_sig = _compute_subentity_dispersion_signal(
                    con, meta, recipes, active_vector_dims
                )

            return sanitize_json_value(
                {
                    "active_view_columns": view_cols,
                    "available_views": available_views,
                    "active_vector_dims": active_vector_dims,
                    "auto_detected_sentinels": auto_detected_sentinels,
                    "scaled_columns": scaled_columns,
                    "subentity_dispersion_signal": dispersion_sig,
                }
            )
    except Exception:
        return empty


def _snapshot_active_view_columns(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount],
    scope: ScopeFilter | None,
) -> dict[str, list[str]]:
    """P0-1: 极速只读元数据快照（defer_views=True，零全表扫描），获取当前会话各活跃视图真实列名清单。"""
    snap = _snapshot_workspace_metadata(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        compute_dispersion=False,
    )
    cols = snap.get("active_view_columns")
    return dict(cols) if isinstance(cols, dict) else {}


_V70_SUPPLEMENT_INTERROGATIVE_RE = re.compile(
    r"(?:为什么|为何|怎么|怎样|如何|是否|有没有|是不是|对比|比较|差异|差距|排名|top|多少|变化|"
    r"分布|趋势|突变|异常|画|图|查一下|看看|分析一下|重算|重新查|验证一下|请查|\?|？)",
    re.IGNORECASE,
)


def _trim_v70_checkpoint_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """在终态落盘前压缩过长的历史 tool 消息内容以控制 20 轮检查点体积 < 1MB，
    同时 100% 字节级保留 messages[0]（静态系统前缀）与 messages[1]（动态轮次上下文）。
    """
    out: list[dict[str, Any]] = []
    for idx, msg in enumerate(messages or []):
        cp = dict(msg)
        if idx >= 2 and cp.get("role") == "tool":
            content = str(cp.get("content") or "")
            if len(content) > 1000:
                cp["content"] = content[:600] + "... [checkpoint_trimmed]"
        out.append(cp)
    return out


# ---------------- v7.0 Node 1: 0-LLM Intake Guard ----------------


def v70_intake_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None = None,
    playbooks: PlaybookLibrary | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 1：100% 0-LLM 硬入口护栏、SOL-01 双臂常驻锁与 RL-4 参考线索提取。"""
    del llm_client, playbooks  # Node 1 严禁调用任何 LLM（llm_calls == 0）

    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    session_id = state["session_id"]
    analysis_id = state["analysis_id"]
    question = state["question"]
    bind_log_context(node_name="v70_intake", step_no=0)

    sess = rt.db.get_session(session_id)
    if sess is None:
        raise ValueError(f"会话不存在: {session_id}")

    mounts = list(sess.mounted_datasets)
    datasets = [ds for m in mounts if (ds := rt.db.get_dataset(m.dataset_id)) is not None]
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    mount_hash = compute_mount_config_hash(mounts)

    known_cells, _, _ = get_cached_dataset_physical_meta(rt, enabled_ids)

    memory = rt.db.load_session_working_memory(session_id)
    if sess.subject_assertion:
        sync_legacy_subject_assertion_into_memory(
            memory,
            sess.subject_assertion,
            known_cells=known_cells,
        )

    base_scope_dict = rt.db.get_session_scope(session_id)
    base_scope = ScopeFilter.model_validate(base_scope_dict) if base_scope_dict else ScopeFilter()
    raw_override = state.get("scope_override")
    scope_override = ScopeFilter.model_validate(raw_override) if raw_override else None

    merged_scope = base_scope.model_dump()
    for fld, vals in memory.background.scope_constraints.exclude_values.items():
        cur_vals = list(merged_scope.get("exclude_values", {}).get(fld, []))
        for v in vals:
            if v not in cur_vals:
                cur_vals.append(v)
        merged_scope.setdefault("exclude_values", {})[fld] = cur_vals
    if scope_override is not None:
        for k, v in scope_override.model_dump(exclude_defaults=True).items():
            merged_scope[k] = v
    eff_scope = ScopeFilter.model_validate(merged_scope)

    # 从历史工作记忆/状态继承 SOL-01 / FocusState 2.5 双臂上下文
    prior_ab_map: dict[str, str] = dict(state.get("ab_arm_dataset_ids") or {})
    prior_has_ab = bool(state.get("has_ab_arms"))
    if not prior_has_ab and memory.active_plan is not None:
        if getattr(memory.active_plan, "locked_arms", None):
            prior_ab_map = dict(memory.active_plan.locked_arms)
            if len(prior_ab_map) >= 2:
                prior_has_ab = True
        if not prior_has_ab:
            plan_ds: list[str] = []
            for entry in memory.active_plan.artifact_index:
                for d in entry.dataset_ids or []:
                    if d and str(d) not in plan_ds:
                        plan_ds.append(str(d))
            if len(plan_ds) >= 2:
                prior_has_ab = True
                prior_ab_map = {"A": plan_ds[0], "B": plan_ds[1]}

    intake = check_v70_intake_redlines(
        question,
        datasets=datasets,
        mounts=mounts,
        explicit_shortcut=state.get("explicit_shortcut"),
        scope=eff_scope,
        available_cells=known_cells,
        memory=memory,
        prior_has_ab_arms=prior_has_ab,
        prior_ab_arm_dataset_ids=prior_ab_map,
    )

    # 确定性执行 RL-2 会话控制指令（0-LLM）
    control_actions = list(intake.get("control_actions") or [])
    if control_actions:
        for act in control_actions:
            if act.get("action") == "exclude_value":
                fld = str(act["field"])
                val = act["value"]
                cur = list(base_scope.exclude_values.get(fld, []))
                if val not in cur:
                    cur.append(val)
                base_scope.exclude_values[fld] = cur
                eff_scope.exclude_values[fld] = list(cur)
                rt.db.update_session(session_id, active_scope=base_scope.model_dump())
            elif act.get("action") == "assign_role_arm":
                for m in mounts:
                    if m.dataset_id == act.get("dataset_id"):
                        m.role_arm = act["role_arm"]
                        rt.db.mount_dataset(m)
        sess = rt.db.get_session(session_id) or sess
        mounts = list(sess.mounted_datasets)
        mount_hash = compute_mount_config_hash(mounts)
        # 重新评估 SOL-01 双臂映射（防止 role_arm 指派后未同步）
        intake = check_v70_intake_redlines(
            question,
            datasets=datasets,
            mounts=mounts,
            explicit_shortcut=state.get("explicit_shortcut"),
            scope=eff_scope,
            available_cells=known_cells,
            memory=memory,
            prior_has_ab_arms=prior_has_ab,
            prior_ab_arm_dataset_ids=prior_ab_map,
        )

    # 0-LLM 背景事实抽取与 M1 记忆更新
    pre_active_ids = {f.fact_id for f in memory.background.active_facts()}
    extracted_facts, fact_residual = parse_fact_from_raw_text(
        question,
        known_cells=known_cells,
        source="USER_DIALOG",
        turn_id=analysis_id,
    )
    for fact in extracted_facts:
        norm_f = normalize_incoming_fact(fact, known_cells=known_cells, turn_id=analysis_id)
        memory.background.upsert_fact(norm_f)

    hints = dict(intake.get("preparsed_hints") or {})
    if hints.get("detected_assertion") and hints["detected_assertion"] != sess.subject_assertion:
        rt.db.update_session(session_id, subject_assertion=str(hints["detected_assertion"]))

    if hints.get("explicit_scope_reset"):
        eff_scope.wall_time_range = None
        eff_scope.slot_range = None
        eff_scope.rb_range = None

    post_active_facts = memory.background.active_facts()
    upserted_facts = [
        f.model_dump(mode="json")
        for f in post_active_facts
        if f.fact_id not in pre_active_ids or f.source_turn_id == analysis_id
    ]
    superseded_ids = [
        f.fact_id
        for f in memory.background.domain_facts
        if f.fact_id in pre_active_ids and f.status == "SUPERSEDED"
    ]
    if upserted_facts or superseded_ids:
        digest_tags = [f.display_text or f"{f.fact_key}={f.value}" for f in post_active_facts[:8]]
        emit_turn_event(
            "memory_updated",
            state,
            node="v70_intake",
            step_no=0,
            payload={
                "upserted_facts": upserted_facts,
                "superseded_fact_ids": superseded_ids,
                "active_facts_digest": digest_tags,
                "ui_step_label": f"更新背景知识 ({', '.join(digest_tags[:3])})" if digest_tags else "更新背景知识",
            },
        )

    has_ab_arms = bool(intake["has_ab_arms"])
    ab_arm_dataset_ids = dict(intake["ab_arm_dataset_ids"])
    user_restricted = bool(intake["user_restricted_single_arm"])
    target_ds_ids = list(intake["target_dataset_ids"])
    intake_route = str(intake["route"])
    fast_reason = str(intake["fast_terminal_mode"])

    # P1-3: Tier-0 纯背景事实补充直通复用（如 "补充背景：101是4.9G小区，302是2.6G小区"）
    reused_artifact_ids: list[str] = []
    tier0_reused_claim_registry: dict[str, dict[str, Any]] = {}
    tier0_supplement_proposal: dict[str, Any] | None = None
    is_pure_fact_supplement = bool(
        intake_route == "INVESTIGATOR"
        and extracted_facts
        and memory.active_plan is not None
        and len(memory.active_plan.artifact_index) > 0
        and not hints.get("wall_time_range")
        and not hints.get("metric_keywords")
        and not _V70_SUPPLEMENT_INTERROGATIVE_RE.search(fact_residual or "")
    )
    if is_pure_fact_supplement and memory.active_plan is not None:
        reusable_entries = [
            e
            for e in memory.active_plan.artifact_index
            if getattr(e, "reusable", True)
            and e.tool_name not in ("load_skill", "search_knowledge")
        ]
        # 优先复用最近一轮（或最近 6 个）同计划产物，保留数据与图表
        cand_aids: list[str] = []
        if reusable_entries:
            latest_tid = reusable_entries[-1].turn_id
            latest_turn_entries = [e for e in reusable_entries if e.turn_id == latest_tid]
            pick_entries = latest_turn_entries if latest_turn_entries else reusable_entries[-6:]
            for e in pick_entries[-6:]:
                if e.artifact_id and e.artifact_id not in cand_aids:
                    loaded = rt.load_artifact(e.artifact_id)
                    if loaded is not None:
                        cand_aids.append(e.artifact_id)
                        _merge_artifact_claims_into_registry(tier0_reused_claim_registry, loaded)
        if cand_aids and tier0_reused_claim_registry:
            reused_artifact_ids = cand_aids
            intake_route = "TIER0_SUPPLEMENT_FACTS"
            fact_desc = "、".join(
                str(f.get("display_text") or f.get("raw_statement") or "")
                for f in upserted_facts[:4]
                if f.get("display_text") or f.get("raw_statement")
            ) or question[:80]
            prior_concs = list(memory.active_plan.key_conclusions or [])[-2:]
            summary_pts = [
                f"已录入补充背景事实：{fact_desc}，并直接复用当前调查计划中已核验的引擎数据与图表产物（零重复查询），结合新背景事实复核并更新诊断解释。"
            ]
            for pc in prior_concs:
                if str(pc).strip():
                    summary_pts.append(f"前序已核验结论参考：{str(pc).strip()[:200]}")
            tier0_supplement_proposal = ConclusionProposal(
                conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
                summary_points=summary_pts,
            ).model_dump(mode="json")

    # P0-1 & Wave 1: 仅需走 SQL/调查器时采集当前会话各语义视图列名、活跃向量维数、自动哨兵、scale 双口径与防稀释信号（<15ms）
    ws_meta: dict[str, Any] = {
        "active_view_columns": {},
        "available_views": [],
        "active_vector_dims": {},
        "auto_detected_sentinels": {},
        "scaled_columns": {},
        "subentity_dispersion_signal": {},
    }
    if intake_route == "INVESTIGATOR" and target_ds_ids:
        ws_meta = _snapshot_workspace_metadata(
            rt,
            dataset_ids=target_ds_ids,
            mounts=mounts,
            scope=eff_scope,
            compute_dispersion=True,
        )
    active_view_columns: dict[str, list[str]] = dict(ws_meta.get("active_view_columns") or {})
    available_views: list[str] = list(ws_meta.get("available_views") or [])
    active_vector_dims: dict[str, int] = dict(ws_meta.get("active_vector_dims") or {})
    auto_detected_sentinels: dict[str, Any] = dict(ws_meta.get("auto_detected_sentinels") or {})
    scaled_columns: dict[str, Any] = dict(ws_meta.get("scaled_columns") or {})
    subentity_dispersion_signal: dict[str, Any] = dict(ws_meta.get("subentity_dispersion_signal") or {})

    # 更新 M2 active_plan 元数据（0-LLM，持久化 SOL-01 双臂上下文）
    if intake_route not in ("FAST_TERMINAL", "TIER0_META"):
        if memory.active_plan is None:
            focus_intent = (
                PrimaryIntent.AB_COMPARISON
                if (has_ab_arms and not user_restricted)
                else (
                    PrimaryIntent.MICRO_DRILLDOWN
                    if intake_route == "RL1_MICRO_DRILLDOWN"
                    else PrimaryIntent.METRIC_OBSERVE
                )
            )
            memory.active_plan = InvestigationPlan(
                session_id=session_id,
                title=question[:60] or "v7.0 自主调查计划",
                problem_statement=question[:240] or "v7.0 自主调查",
                root_question=question[:500] or "v7.0 自主调查",
                topic_signature="v70_codeagent",
                focus=FocusFrame(
                    primary_intent=focus_intent,
                    stage=InvestigationStage.OBSERVE,
                    target_cells=list(known_cells),
                    matched_playbook_id=(
                        "cross_layer_l1_l2_v1"
                        if intake_route == "EXPLICIT_SHORTCUT_JOINT_5STEP"
                        else None
                    ),
                ),
                created_at_turn_id=analysis_id,
                updated_at_turn_id=analysis_id,
            )
        else:
            if has_ab_arms and not user_restricted:
                if memory.active_plan.focus.primary_intent == PrimaryIntent.METRIC_OBSERVE:
                    memory.active_plan.focus.primary_intent = PrimaryIntent.AB_COMPARISON
            if known_cells and not memory.active_plan.focus.target_cells:
                memory.active_plan.focus.target_cells = list(known_cells)
            if hints.get("explicit_scope_reset"):
                memory.active_plan.focus.wall_time_range = None
                memory.active_plan.focus.slot_range = None
                memory.active_plan.focus.rb_range = None
            memory.active_plan.updated_at_turn_id = analysis_id

        # Wave 3: FocusState 2.5 跨轮正交切换归档、历史锚点无损回切与双臂硬锁同步
        fs25_sync = sync_focus_state_25_on_turn(
            memory,
            question,
            session_id=session_id,
            turn_id=analysis_id,
            locked_arms=ab_arm_dataset_ids if (has_ab_arms and not user_restricted) else None,
            user_restricted_single_arm=user_restricted,
            known_cells=known_cells,
        )
    else:
        fs25_sync = {"action": "SKIPPED_TERMINAL"}

    mounted_sources_set: set[str] = set()
    for ds_item in datasets:
        for st_item in getattr(ds_item, "source_types", None) or []:
            mounted_sources_set.add(str(st_item).strip().lower())
    boundary_mode = classify_boundary_mode(question, mounted_sources_set, catalog=rt.catalog)

    # 构造向后兼容的 IntentParseResult（供 graph._finalize_and_persist_turn 与 metadata_db 消费）
    if fast_reason == "SESSION_CONTROL":
        p_intent = PrimaryIntent.SESSION_CONTROL
        state_fast_mode: Literal["NONE", "SESSION_CONTROL", "OOS_REFUSAL"] = "SESSION_CONTROL"
    elif fast_reason == "OOS_REFUSAL":
        p_intent = PrimaryIntent.EXPLORATORY_OR_OOS
        state_fast_mode = "OOS_REFUSAL"
    elif intake_route == "RL1_MICRO_DRILLDOWN":
        p_intent = PrimaryIntent.MICRO_DRILLDOWN
        state_fast_mode = "NONE"
    elif has_ab_arms and not user_restricted:
        p_intent = PrimaryIntent.AB_COMPARISON
        state_fast_mode = "NONE"
    else:
        p_intent = PrimaryIntent.METRIC_OBSERVE
        state_fast_mode = "NONE"

    if has_ab_arms and not user_restricted:
        ds_bindings = dict(ab_arm_dataset_ids)
        cardinality: Literal["SINGLE", "PAIR_AB", "MULTI_BATCH", "META_ONLY"] = "PAIR_AB"
    elif target_ds_ids:
        ds_bindings = {"SINGLE": target_ds_ids[0]}
        cardinality = "SINGLE"
    else:
        ds_bindings = {}
        cardinality = "META_ONLY"

    parsed_intent_obj = IntentParseResult(
        primary_intent=p_intent,
        analysis_depth="DIAGNOSE" if intake_route == "INVESTIGATOR" else "OBSERVE",
        dataset_cardinality=cardinality,
        start_grain=DrillLevel.RECORD if intake_route == "RL1_MICRO_DRILLDOWN" else DrillLevel.CELL,
        matched_playbook_id=(
            "cross_layer_l1_l2_v1"
            if intake_route == "EXPLICIT_SHORTCUT_JOINT_5STEP"
            else None
        ),
        target_metrics=list(hints.get("metric_keywords") or [])[:6],
        detected_subject_assertion=hints.get("detected_assertion"),
        control_actions=control_actions,
        dataset_bindings=ds_bindings,
        confidence=0.98,
        oos_boundary_note=intake.get("oos_boundary_note"),
    )

    eff_tier = str(
        state.get("effort_tier")
        or getattr(rt.settings, "default_effort_tier", "STANDARD")
        or "STANDARD"
    ).strip().upper()
    v70_defaults = default_v70_state_fields(
        effort_tier=eff_tier,
        explicit_shortcut=intake.get("explicit_shortcut"),
        execution_track="v70_codeagent",
    )

    # 针对显式快捷按钮或 RL-1 框选回查，直接预填确定性工具调用（0-LLM 路由至 Node 3）
    initial_planner_decision: dict[str, Any] = {"action": "INVESTIGATE", "pending_tool_calls": []}
    if intake_route == "EXPLICIT_SHORTCUT_JOINT_5STEP":
        initial_planner_decision = {
            "action": "SHORTCUT_JOINT_5STEP",
            "pending_tool_calls": [
                {
                    "call_id": "v70_shortcut_joint_5step_1",
                    "name": "joint_ambr_analysis",
                    "arguments": {"focus_mode": "full"},
                }
            ],
        }
    elif intake_route == "RL1_MICRO_DRILLDOWN":
        initial_planner_decision = {
            "action": "SHORTCUT_RL1_MICRO",
            "pending_tool_calls": [
                {
                    "call_id": "v70_shortcut_rl1_1",
                    "name": "explain_result",
                    "arguments": {"record_id": intake.get("record_id")},
                }
            ],
        }

    assembled_ctx: dict[str, Any] = {
        "intake_route": intake_route,
        "fast_terminal_reason": fast_reason,
        "block_reason": intake.get("block_reason"),
        "tier0_reply": intake.get("tier0_reply"),
        "target_dataset_ids": target_ds_ids,
        "record_id": intake.get("record_id"),
        "has_brush": bool(intake.get("has_brush")),
        "oos_boundary_note": intake.get("oos_boundary_note"),
        "boundary_mode": boundary_mode,
        "mounted_sources": sorted(mounted_sources_set),
        "focus_state_25_sync": fs25_sync,
        "active_view_columns": active_view_columns,
        "available_views": available_views,
        "active_vector_dims": active_vector_dims,
        "auto_detected_sentinels": auto_detected_sentinels,
        "scaled_columns": scaled_columns,
        "subentity_dispersion_signal": subentity_dispersion_signal,
        "claim_registry": tier0_reused_claim_registry,
        "audit_row_count": 0,
    }

    # V-68 (BT-08): 同会话 mount_config_hash 未变更时，从 working_memory 跨轮继承已通过的 confounder audit_events，
    # 避免 Turn 2 / Turn 3 简单指标切片追问反复触发 INV-3 强制重跑 audit_confounders
    carried_audit_events: list[dict[str, Any]] = []
    if mount_hash:
        seen_audit_keys: set[str] = set()
        candidate_plans = ([memory.active_plan] if memory.active_plan is not None else []) + list(
            memory.archived_plans or []
        )
        for plan_obj in candidate_plans:
            for a_entry in getattr(plan_obj, "artifact_index", None) or []:
                if not getattr(a_entry, "reusable", True):
                    continue
                if str(getattr(a_entry, "mount_config_hash", "") or "") != mount_hash:
                    continue
                ev_raw = getattr(a_entry, "evidence_type", None)
                e_type = str(ev_raw.value if hasattr(ev_raw, "value") else (ev_raw or "")).strip().lower()
                e_op = str(getattr(a_entry, "op", "") or "").strip().lower()
                e_tool = str(getattr(a_entry, "tool_name", "") or "").strip().lower()
                is_conf_entry = (
                    e_type in ("confounder_check", "stratified_comparison", "joint_l1_l2_analysis")
                    or e_op in ("audit_confounders", "check_confounders", "stratify_compare", "joint_ambr_5step", "joint_l1_l2")
                    or e_tool == "joint_ambr_analysis"
                )
                if not is_conf_entry:
                    continue
                aid_str = str(getattr(a_entry, "artifact_id", "") or "").strip()
                if not aid_str:
                    continue
                loaded_aud = rt.load_artifact(aid_str)
                if loaded_aud is not None:
                    sd_aud = loaded_aud.summary_dict if isinstance(loaded_aud.summary_dict, dict) else {}
                    if isinstance(sd_aud.get("audit_event"), dict):
                        ev_obj = dict(sanitize_json_value(sd_aud["audit_event"]))
                        # 跨轮继承仅用于满足同挂载 INV-3 门禁，不把前轮的 simpson_reversal 强行带入新切片追问（如 W3-F1 T2）
                        if bool(ev_obj.get("simpson_reversal")):
                            ev_obj["prior_turn_simpson_reversal"] = True
                            ev_obj["simpson_reversal"] = False
                        ev_obj["carried_from_prior_turn"] = True
                        ev_obj.setdefault("carried_from_artifact_id", aid_str)
                        ev_obj.setdefault("mount_config_hash", mount_hash)
                        dedup_k = f"{ev_obj.get('op')}|{ev_obj.get('view')}|{aid_str}"
                        if dedup_k not in seen_audit_keys:
                            seen_audit_keys.add(dedup_k)
                            carried_audit_events.append(ev_obj)
                    elif e_tool == "joint_ambr_analysis" or e_type == "joint_l1_l2_analysis":
                        dedup_k = f"joint_ambr_5step|{aid_str}"
                        if dedup_k not in seen_audit_keys:
                            seen_audit_keys.add(dedup_k)
                            carried_audit_events.append(
                                {
                                    "op": "joint_ambr_5step",
                                    "dataset_ids": list(getattr(a_entry, "dataset_ids", None) or []),
                                    "carried_from_prior_turn": True,
                                    "carried_from_artifact_id": aid_str,
                                    "mount_config_hash": mount_hash,
                                }
                            )
                else:
                    dedup_k = f"{e_op or e_type}|{aid_str}"
                    if dedup_k not in seen_audit_keys:
                        seen_audit_keys.add(dedup_k)
                        carried_audit_events.append(
                            {
                                "op": e_op or ("joint_ambr_5step" if e_tool == "joint_ambr_analysis" else "audit_confounders"),
                                "carried_from_prior_turn": True,
                                "carried_from_artifact_id": aid_str,
                                "mount_config_hash": mount_hash,
                            }
                        )

    rt.logger.emit(
        "agent_trace",
        "v70_intake_completed",
        {
            "analysis_id": analysis_id,
            "route": intake_route,
            "fast_terminal_mode": fast_reason,
            "has_ab_arms": has_ab_arms,
            "user_restricted_single_arm": user_restricted,
            "explicit_shortcut": intake.get("explicit_shortcut"),
            "effort_tier": v70_defaults["effort_tier"],
            "active_view_cols_views": sorted(active_view_columns.keys()),
            "active_vector_dims": active_vector_dims,
            "auto_detected_sentinels_cnt": len(auto_detected_sentinels),
            "scaled_columns_cnt": len(scaled_columns),
            "dispersion_resource_tearing": bool(subentity_dispersion_signal.get("resource_tearing_detected")),
            "dispersion_stream_tearing": bool(subentity_dispersion_signal.get("stream_tearing_detected")),
            "tier0_reused_artifacts": len(reused_artifact_ids),
            "carried_audit_events_cnt": len(carried_audit_events),
            "llm_calls_in_intake": 0,
        },
    )

    usage = get_turn_llm_usage()
    return {
        **v70_defaults,
        "audit_events": carried_audit_events,
        "has_ab_arms": has_ab_arms,
        "ab_arm_dataset_ids": ab_arm_dataset_ids,
        "user_restricted_single_arm": user_restricted,
        "preparsed_hints": hints,
        "mounts": [m.model_dump(mode="json") for m in mounts],
        "datasets": [d.model_dump(mode="json") for d in datasets],
        "known_cells": known_cells,
        "mount_config_hash": mount_hash,
        "scope": eff_scope.model_dump(mode="json"),
        "working_memory": memory.model_dump(mode="json"),
        "linked_plans": [],
        "plan_action": (
            PlanAction.SUPPLEMENT_FACTS.value
            if intake_route == "TIER0_SUPPLEMENT_FACTS"
            else PlanAction.DEEPEN_INVESTIGATION.value
        ),
        "parsed_intent": parsed_intent_obj.model_dump(mode="json"),
        "goals": [],
        "reused_artifact_ids": reused_artifact_ids,
        "conclusion_proposal": tier0_supplement_proposal,
        "fast_terminal_mode": state_fast_mode,
        "upserted_facts_in_turn": upserted_facts,
        "superseded_fact_ids_in_turn": superseded_ids,
        "assembled_context": assembled_ctx,
        "planner_decision": initial_planner_decision,
        "planner_rounds": 0,
        "steps_taken": 0,
        "stalled_rounds": 0,
        "gate_loopbacks": 0,
        "cache_hits": rt.get_turn_cache_hits(),
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
        "prompt_cache_hit_tokens": get_turn_prompt_cache_hit_tokens(),
        "repair_attempts": 0,
        "is_frozen": False,
        "turn_status": "RUNNING",
    }


def route_after_v70_intake(
    state: AgentGraphState,
) -> Literal["v70_investigator", "v70_tool_executor", "v70_synthesizer"]:
    ctx = state.get("assembled_context") or {}
    route = str(ctx.get("intake_route") or "INVESTIGATOR")
    if route in ("FAST_TERMINAL", "TIER0_META", "TIER0_SUPPLEMENT_FACTS") or state.get("fast_terminal_mode") in (
        "SESSION_CONTROL",
        "OOS_REFUSAL",
    ):
        return "v70_synthesizer"
    if route in ("EXPLICIT_SHORTCUT_JOINT_5STEP", "RL1_MICRO_DRILLDOWN"):
        return "v70_tool_executor"
    return "v70_investigator"


# ---------------- v7.0 Node 2: Unified Investigator Agent ----------------


def v70_investigator_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    skill_registry: SkillRegistry | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 2：统一在线调查主脑（静态 System 前缀锁 KV Cache + 双协议工具调用）。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    inv_steps = int(state.get("investigator_steps") or 0)
    bind_log_context(node_name="v70_investigator", step_no=inv_steps + 1)

    registry = skill_registry or SkillRegistry(rt.settings.knowledge_dir)
    step_out = run_investigator_step(
        dict(state),
        llm_client=llm_client,
        skill_registry=registry,
        settings=rt.settings,
    )

    usage = get_turn_llm_usage()
    ctx_cache_hits = get_turn_prompt_cache_hit_tokens()
    llm_calls = max(int(usage.get("llm_calls") or 0), int(step_out.get("llm_calls_count") or 0))
    tokens_in = max(int(usage.get("llm_tokens_in") or 0), int(step_out.get("llm_tokens_in") or 0))
    tokens_out = max(int(usage.get("llm_tokens_out") or 0), int(step_out.get("llm_tokens_out") or 0))
    cache_hits = max(int(ctx_cache_hits or 0), int(step_out.get("prompt_cache_hit_tokens") or 0))

    action = str(step_out.get("investigator_action") or "PROPOSE_CONCLUSION")
    pending = list(step_out.get("pending_tool_calls") or [])
    cb_reason = step_out.get("circuit_breaker_reason")
    budget_exhausted = bool(step_out.get("investigator_budget_exhausted"))
    eff_max_steps = step_out.get("v70_effective_max_steps")

    emit_turn_event(
        "planner_decision",
        state,
        node="v70_investigator",
        step_no=int(step_out.get("investigator_steps") or inv_steps + 1),
        payload={
            "decision_mode": action,
            "planned_calls": [{"call_id": c.get("call_id"), "tool_name": c.get("name")} for c in pending],
            "circuit_breaker_reason": cb_reason,
            "ui_step_label": (
                f"规划调用 {', '.join(str(c.get('name')) for c in pending[:2])}"
                if pending
                else "提交阶段结论至反偏差门禁"
            ),
        },
    )

    prop_out = step_out.get("conclusion_proposal")
    # Wave 3 兜底：当 scan_t0_switches_and_comutations 已在账本中实证 physics_audit.both_refuted == True 且提案遗漏 BOTH_REFUTED 时，
    # 自动补齐经引擎核验的 BOTH_REFUTED 裁决，避免 W3-C1 T3 因遗漏双证伪跌入 PARTIAL_BUDGET
    if action != "EXECUTE_TOOLS" and isinstance(prop_out, dict):
        asm_ctx = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
        b_mode = str(state.get("boundary_mode") or asm_ctx.get("boundary_mode") or "STRICT_OBSERVABLE_ONLY").strip().upper()
        if b_mode == "USER_TRIGGERED_HYPOTHESIS_AUDIT":
            pvs_now = list(prop_out.get("premise_verdicts") or [])
            has_dual_or_ref = any(
                isinstance(pv, dict) and str(pv.get("verdict") or "").strip().upper() in ("BOTH_REFUTED", "REFUTED")
                for pv in pvs_now
            )
            if not has_dual_or_ref:
                has_both_ref_art = False
                for t_ref in state.get("turn_artifacts") or []:
                    aid = t_ref.artifact_id if isinstance(t_ref, ArtifactRef) else (
                        str(t_ref.get("artifact_id") or "") if isinstance(t_ref, dict) else ""
                    )
                    if not aid:
                        continue
                    loaded_a = rt.load_artifact(aid)
                    if loaded_a is not None and bool(((loaded_a.summary_dict or {}).get("physics_audit") or {}).get("both_refuted")):
                        has_both_ref_art = True
                        break
                if has_both_ref_art:
                    creg = asm_ctx.get("claim_registry") if isinstance(asm_ctx.get("claim_registry"), dict) else {}
                    flips_cid = next(
                        (
                            cid
                            for cid, cdict in creg.items()
                            if isinstance(cdict, dict)
                            and "switches.active_flips_total" in str(cdict.get("metric_path") or "")
                        ),
                        None,
                    )
                    if flips_cid:
                        prop_out = dict(prop_out)
                        pvs_now.append(
                            {
                                "premise_id": "p_physics_dual_refutation",
                                "premise_text": "二选一假设（外界传播环境恶化 vs 主动配置开关变更）",
                                "expected_direction": "EXISTS",
                                "verified_claim_id": flips_cid,
                                "actual_numeric_value": 0,
                                "verdict": "BOTH_REFUTED",
                            }
                        )
                        prop_out["premise_verdicts"] = pvs_now

        # V-68 (W3-F1 T1) 兜底：若本轮 audit_confounders 已实证 simpson_reversal=True 且提案缺少 REFUTED/BOTH_REFUTED
        # （例如预算耗尽走 _synthesize_fallback_proposal），自动注入锚定分层差值 Claim 的 REFUTED 裁决，避免误落 BUDGET_FREEZE
        pvs_simpson = list(prop_out.get("premise_verdicts") or [])
        has_ref_for_simpson = any(
            isinstance(pv, dict) and str(pv.get("verdict") or "").strip().upper() in ("REFUTED", "BOTH_REFUTED")
            for pv in pvs_simpson
        )
        if not has_ref_for_simpson:
            simpson_ev: dict[str, Any] | None = None
            simpson_aid: str | None = None
            for ev in state.get("audit_events") or []:
                if isinstance(ev, dict) and bool(ev.get("simpson_reversal")) and not bool(ev.get("carried_from_prior_turn")):
                    simpson_ev = ev
                    break
            for t_ref in state.get("turn_artifacts") or []:
                aid = t_ref.artifact_id if isinstance(t_ref, ArtifactRef) else (
                    str(t_ref.get("artifact_id") or "") if isinstance(t_ref, dict) else ""
                )
                if not aid:
                    continue
                loaded_a = rt.load_artifact(aid)
                if loaded_a is None or not isinstance(loaded_a.summary_dict, dict):
                    continue
                sd_a = loaded_a.summary_dict
                nested_a = sd_a.get("audit_event") if isinstance(sd_a.get("audit_event"), dict) else {}
                if bool(sd_a.get("simpson_reversal")) or bool(nested_a.get("simpson_reversal")):
                    simpson_ev = nested_a if nested_a else sd_a
                    simpson_aid = aid
                    break
            if simpson_ev is not None:
                creg = asm_ctx.get("claim_registry") if isinstance(asm_ctx.get("claim_registry"), dict) else {}
                strat_cands: list[tuple[int, str, float]] = []
                for cid, cdict in creg.items():
                    if not isinstance(cdict, dict):
                        continue
                    mp = str(cdict.get("metric_path") or "")
                    aid_c = str(cdict.get("artifact_id") or "")
                    aid_bonus = 0 if (simpson_aid and aid_c == simpson_aid) else 10
                    val_c = cdict.get("value")
                    if not isinstance(val_c, (int, float)) or isinstance(val_c, bool):
                        continue
                    fval = float(val_c)
                    if not (abs(fval) < float("inf")):
                        continue
                    if "stratified_diff_p50" in mp:
                        strat_cands.append((aid_bonus + 0, str(cid), fval))
                    elif "stratified_diff_mean" in mp:
                        strat_cands.append((aid_bonus + 1, str(cid), fval))
                    elif "$.strata." in mp and ".diff_" in mp:
                        strat_cands.append((aid_bonus + 2, str(cid), fval))
                if strat_cands:
                    strat_cands.sort(key=lambda x: x[0])
                    _, strat_cid, strat_val = strat_cands[0]
                    strata_col = str(simpson_ev.get("strata_col") or "preSinr")
                    prop_out = dict(prop_out)
                    pvs_simpson.append(
                        {
                            "premise_id": "p_simpson_refutation",
                            "premise_text": str(
                                state.get("question")
                                or f"未分层总体趋势存在辛普森反转（按 {strata_col} 分层后方向相反）"
                            )[:80],
                            "expected_direction": "DOWN" if strat_val > 0.0 else "UP",
                            "verified_claim_id": strat_cid,
                            "actual_numeric_value": strat_val,
                            "verdict": "REFUTED",
                        }
                    )
                    prop_out["premise_verdicts"] = pvs_simpson

    updates: dict[str, Any] = {
        "investigator_messages": step_out["investigator_messages"],
        "investigator_steps": int(step_out.get("investigator_steps") or inv_steps),
        "llm_calls_count": llm_calls,
        "llm_tokens_in": tokens_in,
        "llm_tokens_out": tokens_out,
        "prompt_cache_hit_tokens": cache_hits,
        "critic_feedback": None,
        "conclusion_proposal": prop_out,
        "next_mining_leads": list(
            step_out.get("next_mining_leads") or state.get("next_mining_leads") or []
        ),
        "planner_decision": {
            "action": action,
            "pending_tool_calls": pending,
            "circuit_breaker_reason": cb_reason,
            "investigator_budget_exhausted": budget_exhausted,
            "v70_effective_max_steps": eff_max_steps,
        },
        "planner_rounds": int(state.get("planner_rounds") or 0) + 1,
    }
    # P0-4: 仅硬熔断/LLM不可用置 is_frozen=True；常规步数收口交由 Node 4 Critic Gate 依据证据完备性判定 PASS vs BUDGET_FREEZE
    if cb_reason in ("sql_error_circuit_breaker_tripped", "llm_client_unavailable", "llm_returned_none"):
        updates["is_frozen"] = True
    return updates


def route_after_v70_investigator(
    state: AgentGraphState,
) -> Literal["v70_tool_executor", "v70_critic_gate"]:
    dec = state.get("planner_decision") or {}
    if dec.get("action") == "EXECUTE_TOOLS" and len(dec.get("pending_tool_calls") or []) > 0:
        return "v70_tool_executor"
    return "v70_critic_gate"


# ---------------- v7.0 Node 3: Deterministic Tool Executor ----------------


def v70_tool_executor_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    skill_registry: SkillRegistry | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 3：执行 5 大确定性安全原语与快捷工作流，统一采集 Provenance 2.0 Claim 与 SSE 事件。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    dec = state.get("planner_decision") or {}
    action = str(dec.get("action") or "EXECUTE_TOOLS")
    pending_calls = list(dec.get("pending_tool_calls") or [])

    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    eff_scope = ScopeFilter.model_validate(state.get("scope") or {})
    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    mount_hash = str(state.get("mount_config_hash") or compute_mount_config_hash(mounts))

    assembled_ctx = dict(state.get("assembled_context") or {})
    claim_registry: dict[str, dict[str, Any]] = dict(assembled_ctx.get("claim_registry") or {})
    audit_row_count = int(assembled_ctx.get("audit_row_count") or 0)

    has_ab_arms = bool(state.get("has_ab_arms"))
    ab_arm_dataset_ids: dict[str, str] = {
        str(k): str(v) for k, v in (state.get("ab_arm_dataset_ids") or {}).items() if v
    }
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    target_ds_ids = list(assembled_ctx.get("target_dataset_ids") or enabled_ids)

    steps_taken = int(state.get("steps_taken") or 0)
    investigator_messages = list(state.get("investigator_messages") or [])
    consecutive_sql_errors = dict(state.get("consecutive_sql_errors") or {})
    audit_events = list(state.get("audit_events") or [])
    queried_dataset_ids = list(state.get("queried_dataset_ids") or [])
    new_refs: list[ArtifactRef] = []

    registry = skill_registry or SkillRegistry(rt.settings.knowledge_dir)

    # 预收集前序 ToolArtifact 供 emit_chart(source_artifact_id=...) 使用
    prior_loaded_arts: list[ToolArtifact] = []
    seen_prior_aids: set[str] = set()
    for raw_ref in state.get("turn_artifacts") or []:
        aid = raw_ref.artifact_id if isinstance(raw_ref, ArtifactRef) else str(raw_ref.get("artifact_id") or "")
        if aid and aid not in seen_prior_aids:
            loaded = rt.load_artifact(aid)
            if loaded is not None:
                seen_prior_aids.add(aid)
                prior_loaded_arts.append(loaded)

    is_shortcut_run = action in ("SHORTCUT_JOINT_5STEP", "SHORTCUT_RL1_MICRO")

    # P0-1: 汇总当前活跃视图真实列名供 load_skill 标注缺失列
    active_view_cols_map = assembled_ctx.get("active_view_columns")
    flat_active_cols: set[str] = set()
    if isinstance(active_view_cols_map, dict):
        for col_list in active_view_cols_map.values():
            if isinstance(col_list, list):
                flat_active_cols.update(str(c) for c in col_list if str(c).strip())

    # P0-2: 按“整批全败的 LLM 推理轮次”累计 SQL 错误，而非按单批次内并行条数直接掐死
    batch_sql_ok = 0
    batch_sql_errs: list[str] = []

    # P0-4: 计算剩余调查轮次用于回执末尾提示，促使模型及时收口
    inv_steps_now = int(state.get("investigator_steps") or 0)
    eff_tier_now = str(state.get("effort_tier") or "STANDARD").strip().upper()
    eff_max_steps_now, _ = _resolve_budgets(
        eff_tier_now,
        rt.settings,
        critic_loopbacks=int(state.get("critic_loopbacks") or 0),
    )
    remaining_inv_rounds = max(0, eff_max_steps_now - inv_steps_now)

    def _build_round_budget_footer(has_chart_now: bool) -> str:
        if remaining_inv_rounds <= 1:
            return (
                "[FINAL_STEP_CONVERGE_WARNING | 剩余调查轮次: 最后 1 轮；"
                "严禁继续调用 run_sql 或 discover_workspace，否则将立即耗尽预算触发 PARTIAL_BUDGET！"
                "请立即基于已登记的 ClaimableMetric 调用 propose_conclusion 正常收口。]"
            )
        if remaining_inv_rounds == 2 and not has_chart_now:
            return (
                "[剩余调查轮次: 2 轮；当前尚未产出任何交互图表！"
                "若问句涉及趋势/对比/分布，请务必在本轮完成最后取数并并行调用 emit_chart（或 domain_workflow）出图，"
                "将最后 1 轮专留给 propose_conclusion 正常收口，避免耗尽预算。]"
            )
        if inv_steps_now >= 2 and has_chart_now:
            return (
                f"[剩余上限: {remaining_inv_rounds} 轮；证据与交互图表已就绪，"
                "请立即调用 propose_conclusion 收口，切勿继续发送冗余 SQL 消耗步数！]"
            )
        return (
            f"[剩余上限: {remaining_inv_rounds} 轮；"
            "核心证据与所需图表已齐时请直接调用 propose_conclusion 收口，无需用完所有轮次]"
        )

    last_tc_idx = len(pending_calls) - 1

    for idx_tc, tc in enumerate(pending_calls):
        tok = get_active_cancel_token()
        if tok is not None:
            tok.check()

        call_id = str(tc.get("call_id") or f"v70_call_{steps_taken + idx_tc + 1}")
        tool_name = str(tc.get("name") or "").strip()
        args = tc.get("arguments") if isinstance(tc.get("arguments"), dict) else {}

        steps_taken += 1
        bind_log_context(node_name="v70_tool_executor", step_no=steps_taken)

        # 确定展示标签与参数预览
        if tool_name == "run_sql":
            op_label = "sql"
            preview = str(args.get("sql") or "").strip()[:240]
            ui_label = f"执行只读 SQL ({str(args.get('purpose') or '数据查询')[:24]})"
        elif tool_name == "run_stat_tool":
            op_label = str(args.get("op") or "").strip()
            preview = safe_json_dumps(args.get("params") or {})[:240]
            ui_label = f"执行统计原语 ({op_label or 'stat'})"
        elif tool_name == "discover_workspace":
            op_label = "discover"
            preview = str(args.get("query") or args.get("column_pattern") or "workspace")[:200]
            ui_label = "侦察工作区列与覆盖度"
        elif tool_name == "load_skill":
            op_label = str(args.get("skill_id") or "").strip()
            preview = f"skill_id={op_label}"
            ui_label = f"加载诊断技能 ({op_label})"
        elif tool_name == "emit_chart":
            op_label = str(args.get("chart_type") or "bar").strip()
            preview = str(args.get("title") or args.get("inline_sql") or "")[:200]
            ui_label = f"渲染图表 ({op_label})"
        elif tool_name == "joint_ambr_analysis":
            op_label = str(args.get("focus_mode") or "full")
            preview = "explicit_shortcut=joint_5step"
            ui_label = "执行 5 步跨层联合分析"
        elif tool_name == "explain_result":
            op_label = "explain_result"
            preview = f"record_id={args.get('record_id')}"
            ui_label = "执行原始行微观回查"
        else:
            op_label = ""
            preview = safe_json_dumps(args)[:200]
            ui_label = f"执行 {tool_name}"

        emit_turn_event(
            "sql_or_tool_step",
            state,
            node="v70_tool_executor",
            step_no=steps_taken,
            payload={
                "step_no": steps_taken,
                "call_id": call_id,
                "tool_name": tool_name,
                "op": op_label,
                "phase": "started",
                "sql_or_params_preview": preview,
                "ui_step_label": ui_label,
            },
        )
        emit_turn_event(
            "tool_started",
            state,
            node="v70_tool_executor",
            step_no=steps_taken,
            payload={
                "call_id": call_id,
                "tool_name": tool_name,
                "op": op_label,
                "dataset_ids": list(target_ds_ids),
                "ui_step_label": ui_label,
            },
        )

        # 允许工具入参显式覆盖 dataset_ids 子集（受 enabled_ids 限制）
        raw_call_ds = args.get("dataset_ids")
        if isinstance(raw_call_ds, list) and raw_call_ds:
            enabled_set = set(enabled_ids)
            call_ds_ids = [str(d) for d in raw_call_ds if str(d) in enabled_set] or list(target_ds_ids)
        else:
            call_ds_ids = list(target_ds_ids)

        t_call = time.perf_counter()
        produced_arts: list[ToolArtifact] = []
        error_payload: dict[str, Any] | None = None

        try:
            if tool_name == "discover_workspace":
                raw_st = args.get("source_types")
                st_arg = tuple(str(x) for x in raw_st) if isinstance(raw_st, (list, tuple)) and raw_st else ("l1_srs", "l2_537")
                art = run_discover_workspace(
                    rt,
                    dataset_ids=call_ds_ids,
                    query=str(args.get("query") or ""),
                    column_pattern=str(args.get("column_pattern") or ""),
                    source_types=st_arg,
                    top_k=int(args.get("top_k") or 15),
                    mounts=mounts,
                    scope=eff_scope,
                )
                produced_arts = [art]

            elif tool_name == "load_skill":
                art = run_load_skill(
                    rt,
                    skill_id=str(args.get("skill_id") or "").strip(),
                    registry=registry,
                    active_columns=flat_active_cols or None,
                )
                produced_arts = [art]

            elif tool_name == "run_sql":
                sql_str = str(args.get("sql") or "").strip()
                purpose_str = str(args.get("purpose") or "").strip()
                art = run_safe_sql_tool(
                    rt,
                    dataset_ids=call_ds_ids,
                    sql=sql_str,
                    purpose=purpose_str,
                    mounts=mounts,
                    scope=eff_scope,
                )
                sd = art.summary_dict if isinstance(art.summary_dict, dict) else {}
                if sd.get("counts_toward_sql_breaker") is False or sd.get("uwTime_guard"):
                    # Wave 1: uwTime 时间解析护栏不计入 SQL 连续报错熔断次数！
                    error_payload = {
                        "error": str(sd.get("error") or "SafeSqlUwTimeError"),
                        "message": str(sd.get("message") or art.brief_highlights or _UWTIME_GUARD_GUIDANCE),
                        "fix_guidance": str(sd.get("fix_guidance") or _UWTIME_GUARD_GUIDANCE),
                        "counts_toward_sql_breaker": False,
                        "uwTime_guard": True,
                    }
                else:
                    produced_arts = [art]
                    batch_sql_ok += 1
                    sql_rows = sd.get("sql_rows") if "sql_rows" in sd else sd.get("rows")
                    covered = _infer_covered_dataset_ids_for_query(
                        call_ds_ids=call_ds_ids,
                        has_ab_arms=has_ab_arms,
                        ab_arm_dataset_ids=ab_arm_dataset_ids,
                        sql_or_where_texts=[sql_str],
                        rows=sql_rows if isinstance(sql_rows, list) else None,
                    )
                    for did in covered:
                        if did not in queried_dataset_ids:
                            queried_dataset_ids.append(did)
                    aud_val = sd.get("audit_row_count")
                    if aud_val is None:
                        aud_val = sd.get("audit_row_cnt")
                    audit_row_count = max(audit_row_count, int(aud_val or 0))

            elif tool_name == "run_stat_tool":
                stat_op = str(args.get("op") or "").strip()
                raw_params = args.get("params")
                stat_params = dict(raw_params) if isinstance(raw_params, dict) else {}
                if not stat_params:
                    stat_params = {
                        k: v for k, v in args.items() if k not in ("op", "params", "dataset_ids")
                    }
                # Wave 3: FocusState 2.5 自动继承 active_contrast_anchor（CE-01 T2/T3 & CE-08 T4），严禁继承退化锚点
                if (
                    stat_op in ("decompose_window_contrast", "scan_t0_switches_and_comutations")
                    and not stat_params.get("anchor")
                    and not stat_params.get("ref_ts_ms")
                    and memory.active_plan is not None
                    and memory.active_plan.active_contrast_anchor is not None
                ):
                    _anc_cur = memory.active_plan.active_contrast_anchor
                    if _anc_cur.changepoint_ts_ms is not None and tuple(_anc_cur.ref_ts_ms) != tuple(_anc_cur.anom_ts_ms):
                        stat_params["anchor"] = _anc_cur.model_dump(mode="json")

                art = run_stat_tool(
                    rt,
                    op=stat_op,
                    dataset_ids=call_ds_ids,
                    params=stat_params,
                    mounts=mounts,
                    scope=eff_scope,
                )
                produced_arts = [art]
                sd = art.summary_dict if isinstance(art.summary_dict, dict) else {}
                if stat_op in ("anchor_anomaly_window", "decompose_window_contrast", "scan_t0_switches_and_comutations"):
                    record_causal_probe_into_focus_state_25(
                        memory,
                        op=stat_op,
                        summary_dict=sd,
                        brief_highlights=art.brief_highlights,
                        turn_id=str(state.get("analysis_id") or ""),
                    )
                    _raw_anc = sd.get("anchor")
                    if isinstance(_raw_anc, dict) and _raw_anc.get("changepoint_ts_ms") is not None:
                        _r_ts = _raw_anc.get("ref_ts_ms")
                        _a_ts = _raw_anc.get("anom_ts_ms")
                        if (
                            isinstance(_r_ts, (list, tuple))
                            and isinstance(_a_ts, (list, tuple))
                            and len(_r_ts) == 2
                            and len(_a_ts) == 2
                            and tuple(_r_ts) != tuple(_a_ts)
                        ):
                            assembled_ctx["active_contrast_anchor"] = sanitize_json_value(_raw_anc)
                if stat_op == "audit_confounders" and isinstance(sd.get("audit_event"), dict):
                    audit_events.append(sanitize_json_value(sd["audit_event"]))
                where_texts = [
                    str(stat_params.get(k) or "")
                    for k in ("where_sql", "group_a_where", "group_b_where", "target_condition_sql")
                    if stat_params.get(k)
                ]
                covered = _infer_covered_dataset_ids_for_query(
                    call_ds_ids=call_ds_ids,
                    has_ab_arms=has_ab_arms,
                    ab_arm_dataset_ids=ab_arm_dataset_ids,
                    sql_or_where_texts=where_texts,
                    rows=None,
                )
                for did in covered:
                    if did not in queried_dataset_ids:
                        queried_dataset_ids.append(did)
                aud_val = sd.get("audit_row_count")
                if aud_val is None:
                    aud_val = sd.get("audit_row_cnt")
                audit_row_count = max(audit_row_count, int(aud_val or 0))

            elif tool_name == "emit_chart":
                raw_y = args.get("y_cols")
                y_cols = (
                    [str(c) for c in raw_y if str(c).strip()]
                    if isinstance(raw_y, list)
                    else ([str(raw_y)] if raw_y else [])
                )
                emit_kwargs: dict[str, Any] = {
                    "dataset_ids": call_ds_ids,
                    "chart_type": str(args.get("chart_type") or "bar"),
                    "title": str(args.get("title") or "Chart"),
                    "x_col": str(args.get("x_col") or ""),
                    "y_cols": y_cols,
                    "source_artifact_id": args.get("source_artifact_id"),
                    "inline_sql": args.get("inline_sql"),
                    "facet_col": args.get("facet_col"),
                    "subtitle": str(args.get("subtitle") or ""),
                    "mounts": mounts,
                    "scope": eff_scope,
                    "prior_artifacts": prior_loaded_arts,
                }
                if args.get("dual_panel_metrics") is not None:
                    try:
                        emit_sig = inspect.signature(run_emit_chart)
                        if "dual_panel_metrics" in emit_sig.parameters or any(
                            p.kind == inspect.Parameter.VAR_KEYWORD for p in emit_sig.parameters.values()
                        ):
                            emit_kwargs["dual_panel_metrics"] = args.get("dual_panel_metrics")
                    except (TypeError, ValueError):
                        pass
                art = run_emit_chart(rt, **emit_kwargs)
                produced_arts = [art]

            elif tool_name == "joint_ambr_analysis":
                focus_mode = str(args.get("focus_mode") or "full")
                art, extras = run_joint_ambr_analysis(
                    rt,
                    dataset_ids=call_ds_ids,
                    mounts=mounts,
                    scope=eff_scope,
                    focus_mode=focus_mode,
                )
                produced_arts = [art, *extras]
                for did in call_ds_ids:
                    if did not in queried_dataset_ids:
                        queried_dataset_ids.append(did)
                audit_events.append({"op": "joint_ambr_5step", "dataset_ids": list(call_ds_ids)})

            elif tool_name == "explain_result":
                art = run_explain_result(
                    rt,
                    dataset_ids=call_ds_ids,
                    record_id=args.get("record_id"),
                    slot_range=eff_scope.slot_range,
                    rb_range=eff_scope.rb_range,
                    mounts=mounts,
                    scope=eff_scope,
                )
                produced_arts = [art]
                for did in call_ds_ids:
                    if did not in queried_dataset_ids:
                        queried_dataset_ids.append(did)

            else:
                error_payload = {
                    "error": "UnknownToolError",
                    "tool_name": tool_name,
                    "message": (
                        f"未知工具 '{tool_name}'。可用原语：discover_workspace, load_skill, "
                        "run_sql, run_stat_tool, emit_chart, propose_conclusion。"
                    ),
                }

        except OperationCancelledError:
            raise
        except SqlColumnNotFoundError as exc:
            batch_sql_errs.append(f"col_not_found:{exc.missing_col}")
            error_payload = {
                "error": "SqlColumnNotFoundError",
                "missing_col": exc.missing_col,
                "referenced_views": exc.referenced_views,
                "other_views_with_col": exc.other_views_with_col,
                "suggestions": exc.suggestions,
                "candidate_columns": exc.candidate_columns,
                "message": str(exc),
            }
        except UnsafeSqlError as exc:
            if is_uwtime_guard_error(exc):
                # Wave 1: uwTime guard NEVER increments SQL circuit breaker
                error_payload = {
                    "error": "SafeSqlUwTimeError",
                    "message": str(exc) or _UWTIME_GUARD_GUIDANCE,
                    "fix_guidance": _UWTIME_GUARD_GUIDANCE,
                    "counts_toward_sql_breaker": False,
                    "uwTime_guard": True,
                }
            else:
                batch_sql_errs.append(f"unsafe_sql:{str(exc)[:80]}")
                error_payload = {
                    "error": "UnsafeSqlError",
                    "message": str(exc),
                    "fix_guidance": (
                        "请遵守只读视图沙箱规范：仅查询预清洗视图、对 dBm 绝对功率列使用 rf_dbm_mean(col)/rf_p50(col)、"
                        "禁止查 v_l1_srs_arrays（改用 run_stat_tool(op='array_channel_stats')）。"
                    ),
                }
        except KeyError as exc:
            error_payload = {
                "error": "KeyError",
                "message": str(exc),
                "available_skills": list(SKILL_IDS) if tool_name == "load_skill" else [],
            }
        except Exception as exc:
            if is_uwtime_guard_error(exc):
                error_payload = {
                    "error": "SafeSqlUwTimeError",
                    "message": str(exc) or _UWTIME_GUARD_GUIDANCE,
                    "fix_guidance": _UWTIME_GUARD_GUIDANCE,
                    "counts_toward_sql_breaker": False,
                    "uwTime_guard": True,
                }
            else:
                if tool_name == "run_sql":
                    batch_sql_errs.append(f"{type(exc).__name__}:{str(exc)[:80]}")
                error_payload = {
                    "error": type(exc).__name__,
                    "message": str(exc)[:400],
                }

        call_latency_ms = round((time.perf_counter() - t_call) * 1000.0, 2)

        if error_payload is not None:
            has_chart_so_far = any(bool(getattr(r, "chart_spec_path", None)) for r in new_refs)
            footer_for_msg = _build_round_budget_footer(has_chart_so_far) if idx_tc == last_tc_idx else None
            emit_turn_event(
                "sql_or_tool_step",
                state,
                node="v70_tool_executor",
                step_no=steps_taken,
                payload={
                    "step_no": steps_taken,
                    "call_id": call_id,
                    "tool_name": tool_name,
                    "op": op_label,
                    "phase": "error",
                    "sql_or_params_preview": preview,
                    "latency_ms": call_latency_ms,
                    "registered_claims_cnt": 0,
                    "error_hint": str(error_payload.get("message") or "")[:240],
                    "ui_step_label": f"{tool_name} 执行报错（准备自修）",
                },
            )
            if not is_shortcut_run:
                investigator_messages = append_tool_result_message(
                    investigator_messages,
                    call_id=call_id,
                    tool_name=tool_name,
                    payload_dict=error_payload,
                    budget_footer=footer_for_msg,
                )
            continue

        # 成功分支：合并 ClaimableMetric、记录 ArtifactRef（含 domain_workflow child_chart_refs 透传）、更新先验列表、发射 SSE
        primary_art = produced_arts[0]
        total_added_claims = 0
        merged_briefs: dict[str, dict[str, Any]] = {}
        cur_scope_hash = compute_scope_hash(eff_scope, call_ds_ids, mount_hash)
        seen_new_ref_ids: set[str] = {r.artifact_id for r in new_refs}
        collected_child_chart_refs: list[dict[str, Any]] = []

        for idx_a, prod_art in enumerate(produced_arts):
            ref = ArtifactRef.model_validate(prod_art.model_dump())
            if ref.artifact_id not in seen_new_ref_ids:
                seen_new_ref_ids.add(ref.artifact_id)
                new_refs.append(ref)
            if prod_art.artifact_id not in seen_prior_aids:
                seen_prior_aids.add(prod_art.artifact_id)
                prior_loaded_arts.append(prod_art)

            briefs, added = _merge_artifact_claims_into_registry(claim_registry, prod_art)
            merged_briefs.update(briefs)
            total_added_claims += added

            emit_turn_event(
                "artifact_ready",
                state,
                node="v70_tool_executor",
                step_no=steps_taken,
                payload={
                    "artifact_id": prod_art.artifact_id,
                    "tool_name": prod_art.tool_name,
                    "evidence_type": prod_art.evidence_type.value,
                    "grain": prod_art.grain.value,
                    "coverage_status": prod_art.coverage_status,
                    "cache_hit": False,
                    "row_count": prod_art.row_count,
                    "has_chart_spec": bool(prod_art.chart_spec_path),
                    "brief_highlights": prod_art.brief_highlights,
                    "tool_latency_ms": call_latency_ms if idx_a == 0 else 0.0,
                },
            )

            if memory.active_plan is not None:
                entry, ev_anchors, _ = artifact_to_index_entry(
                    prod_art,
                    turn_id=state["analysis_id"],
                    scope_hash=cur_scope_hash,
                    mount_config_hash=mount_hash,
                    dataset_ids=call_ds_ids,
                    focus=memory.active_plan.focus,
                )
                existing_idx = next(
                    (i for i, x in enumerate(memory.active_plan.artifact_index) if x.artifact_id == entry.artifact_id),
                    None,
                )
                if existing_idx is not None:
                    memory.active_plan.artifact_index[existing_idx] = entry
                else:
                    memory.active_plan.artifact_index.append(entry)
                for ev_a in ev_anchors:
                    _upsert_known_event(memory.active_plan.focus, ev_a)

            # Wave 1: 无损透传 domain_workflow 等产物携带的全部 child_chart_refs / child_chart_artifact_ids
            prod_sd = prod_art.summary_dict if isinstance(prod_art.summary_dict, dict) else {}
            raw_child_refs = prod_sd.get("child_chart_refs")
            child_ref_objs: list[ArtifactRef] = []
            seen_child_local: set[str] = set()
            if isinstance(raw_child_refs, list):
                for raw_cr in raw_child_refs:
                    try:
                        cr_obj = (
                            raw_cr if isinstance(raw_cr, ArtifactRef) else ArtifactRef.model_validate(raw_cr)
                        )
                    except Exception:
                        continue
                    if cr_obj.artifact_id and cr_obj.artifact_id not in seen_child_local:
                        seen_child_local.add(cr_obj.artifact_id)
                        child_ref_objs.append(cr_obj)
            raw_child_ids = prod_sd.get("child_chart_artifact_ids")
            if isinstance(raw_child_ids, list):
                for raw_cid in raw_child_ids:
                    cid_s = str(raw_cid or "").strip()
                    if not cid_s or cid_s in seen_child_local:
                        continue
                    loaded_c = rt.load_artifact(cid_s)
                    if loaded_c is not None:
                        seen_child_local.add(cid_s)
                        child_ref_objs.append(ArtifactRef.model_validate(loaded_c.model_dump()))

            for child_ref in child_ref_objs:
                collected_child_chart_refs.append(child_ref.model_dump(mode="json"))
                if child_ref.artifact_id not in seen_new_ref_ids:
                    seen_new_ref_ids.add(child_ref.artifact_id)
                    new_refs.append(child_ref)
                loaded_child = rt.load_artifact(child_ref.artifact_id)
                if loaded_child is not None:
                    if loaded_child.artifact_id not in seen_prior_aids:
                        seen_prior_aids.add(loaded_child.artifact_id)
                        prior_loaded_arts.append(loaded_child)
                    c_briefs, c_added = _merge_artifact_claims_into_registry(claim_registry, loaded_child)
                    merged_briefs.update(c_briefs)
                    total_added_claims += c_added
                    if memory.active_plan is not None:
                        c_entry, c_anchors, _ = artifact_to_index_entry(
                            loaded_child,
                            turn_id=state["analysis_id"],
                            scope_hash=cur_scope_hash,
                            mount_config_hash=mount_hash,
                            dataset_ids=call_ds_ids,
                            focus=memory.active_plan.focus,
                        )
                        c_existing = next(
                            (
                                i
                                for i, x in enumerate(memory.active_plan.artifact_index)
                                if x.artifact_id == c_entry.artifact_id
                            ),
                            None,
                        )
                        if c_existing is not None:
                            memory.active_plan.artifact_index[c_existing] = c_entry
                        else:
                            memory.active_plan.artifact_index.append(c_entry)
                        for ev_a in c_anchors:
                            _upsert_known_event(memory.active_plan.focus, ev_a)
                emit_turn_event(
                    "artifact_ready",
                    state,
                    node="v70_tool_executor",
                    step_no=steps_taken,
                    payload={
                        "artifact_id": child_ref.artifact_id,
                        "tool_name": child_ref.tool_name,
                        "evidence_type": child_ref.evidence_type.value,
                        "grain": child_ref.grain.value,
                        "coverage_status": child_ref.coverage_status,
                        "cache_hit": False,
                        "row_count": child_ref.row_count,
                        "has_chart_spec": bool(child_ref.chart_spec_path),
                        "brief_highlights": child_ref.brief_highlights,
                        "tool_latency_ms": 0.0,
                    },
                )

        emit_turn_event(
            "sql_or_tool_step",
            state,
            node="v70_tool_executor",
            step_no=steps_taken,
            payload={
                "step_no": steps_taken,
                "call_id": call_id,
                "tool_name": tool_name,
                "op": op_label,
                "phase": "completed",
                "sql_or_params_preview": preview,
                "latency_ms": call_latency_ms,
                "registered_claims_cnt": total_added_claims,
                "ui_step_label": f"完成 {ui_label}",
            },
        )

        # Wave 1: 若当前数据集存在严重子实体功率/流间撕裂且问句涉及功率/SINR/BFGain/Rank/速率，
        # 且本步 run_sql 尚未按 resourceId 分组或覆盖高阶流，则在回执中置顶防稀释提醒
        tool_anti_dilution_warn: str | None = None
        disp_sig = assembled_ctx.get("subentity_dispersion_signal")
        q_text = str(state.get("question") or "")
        if (
            tool_name == "run_sql"
            and isinstance(disp_sig, dict)
            and disp_sig
            and is_query_in_dispersion_scope(q_text)
        ):
            res_t, stream_t = evaluate_dispersion_signal_flags(disp_sig)
            sql_low = str(args.get("sql") or "").lower()
            warn_bits: list[str] = []
            if res_t and "resourceid" not in sql_low:
                sp_v = disp_sig.get("p90_spread_db") or disp_sig.get("delta_p50_spread_db") or 0.0
                warn_bits.append(
                    f"【防稀释警报】检测到同轮发跨 resourceId 严重功率撕裂（极差约 {float(sp_v):.1f} dB，全局均值已被稀释），"
                    "请按 resourceId 分组查 v_l1_srs_resource 拆解各资源独立轨迹。"
                )
            if stream_t and "instbfsinrgain[2]" not in sql_low and "instbfsinrgain[3]" not in sql_low:
                k_hi = max(1, int(disp_sig.get("active_bfgain_dims") or 4) - 1)
                warn_bits.append(
                    f"【防稀释警报】检测到高阶空间流塌陷，请查 v_l1_srs_resource 覆盖全部活跃流 instBfSinrGain[0..{k_hi}]。"
                )
            if warn_bits:
                tool_anti_dilution_warn = " ".join(warn_bits)

        if not is_shortcut_run:
            has_chart_so_far = any(bool(getattr(r, "chart_spec_path", None)) for r in new_refs)
            footer_for_msg = _build_round_budget_footer(has_chart_so_far) if idx_tc == last_tc_idx else None
            compact_payload = _build_compact_v70_tool_payload(
                tool_name=tool_name,
                op_label=op_label,
                artifact=primary_art,
                registered_claims=merged_briefs,
                child_chart_refs=collected_child_chart_refs or None,
                anti_dilution_warning=tool_anti_dilution_warn,
            )
            investigator_messages = append_tool_result_message(
                investigator_messages,
                call_id=call_id,
                tool_name=tool_name,
                payload_dict=compact_payload,
                budget_footer=footer_for_msg,
            )

    if batch_sql_ok > 0 or batch_sql_errs:
        consecutive_sql_errors = record_sql_batch_round(
            consecutive_sql_errors,
            sql_succeeded_in_round=batch_sql_ok,
            sql_errors_in_round=batch_sql_errs,
        )

    # Wave 2 (Verifier 3.0): 合并分桶实体白名单、小分组同列差值并执行 SUPERSEDED_TAINTED 脏均值作废
    merged_entities = merge_queried_entity_whitelists(
        assembled_ctx.get("queried_entity_whitelist"),
        None,
    )
    accum_deltas: list[dict[str, Any]] = list(assembled_ctx.get("auto_derived_deltas") or [])
    for loaded_a in prior_loaded_arts:
        a_sd = loaded_a.summary_dict if isinstance(loaded_a.summary_dict, dict) else {}
        rows_src = a_sd.get("sql_rows") if isinstance(a_sd.get("sql_rows"), list) else None
        if not rows_src and isinstance(getattr(loaded_a, "sample_rows", None), list):
            rows_src = loaded_a.sample_rows
        if isinstance(a_sd.get("queried_entity_whitelist"), dict):
            merged_entities = merge_queried_entity_whitelists(merged_entities, a_sd["queried_entity_whitelist"])
        elif rows_src:
            merged_entities = merge_queried_entity_whitelists(
                merged_entities, extract_queried_entity_whitelist(rows_src)
            )
        raw_deltas = a_sd.get("auto_derived_deltas")
        if not isinstance(raw_deltas, list) and rows_src:
            raw_deltas = build_small_group_auto_deltas(rows_src, catalog=getattr(rt, "catalog", None))
        if isinstance(raw_deltas, list):
            for d_item in raw_deltas:
                if isinstance(d_item, dict) and d_item not in accum_deltas and len(accum_deltas) < 256:
                    accum_deltas.append(d_item)
    if memory.active_plan is not None and memory.active_plan.active_contrast_anchor is not None:
        anc_m = memory.active_plan.active_contrast_anchor
        anc_ent: dict[str, list[Any]] = {}
        if anc_m.crntis:
            anc_ent["crnti"] = list(anc_m.crntis)
        if anc_m.cell_keys:
            anc_ent["cell_key"] = list(anc_m.cell_keys)
        if anc_m.ambrs:
            anc_ent["ambr"] = list(anc_m.ambrs)
        if anc_m.changepoint_wall_hms:
            anc_ent["wall_time_hms"] = [anc_m.changepoint_wall_hms]
        if anc_ent:
            merged_entities = merge_queried_entity_whitelists(merged_entities, anc_ent)

    tainted_blacklist = supersede_tainted_claims(
        claim_registry,
        list(assembled_ctx.get("forbidden_tainted_values") or []),
    )

    assembled_ctx["claim_registry"] = claim_registry
    assembled_ctx["audit_row_count"] = audit_row_count
    assembled_ctx["queried_entity_whitelist"] = merged_entities
    assembled_ctx["auto_derived_deltas"] = accum_deltas
    assembled_ctx["forbidden_tainted_values"] = tainted_blacklist

    updates: dict[str, Any] = {
        "turn_artifacts": [r.model_dump(mode="json") for r in new_refs],
        "steps_taken": steps_taken,
        "cache_hits": rt.get_turn_cache_hits(),
        "investigator_messages": investigator_messages,
        "consecutive_sql_errors": consecutive_sql_errors,
        "audit_events": audit_events,
        "queried_dataset_ids": queried_dataset_ids,
        "assembled_context": assembled_ctx,
        "working_memory": memory.model_dump(mode="json"),
    }

    if is_shortcut_run:
        # 快捷按钮（explicit_shortcut == "joint_5step" / RL-1）确定性直达合成节点，零额外回环
        proposal = ConclusionProposal(
            conclusion_kind=(
                ConclusionKind.AB_EVALUATION
                if (has_ab_arms and not state.get("user_restricted_single_arm"))
                else ConclusionKind.DESCRIPTIVE_OBSERVATION
            ),
            summary_points=[
                r.brief_highlights for r in new_refs[:4] if r.brief_highlights
            ]
            or ["已完成显式快捷确定性分析，请查看核验指标与图表。"],
        )
        updates["conclusion_proposal"] = proposal.model_dump(mode="json")
        updates["planner_decision"] = {"action": "SHORTCUT_DONE", "pending_tool_calls": []}
    else:
        updates["planner_decision"] = {"action": "TOOLS_COMPLETED", "pending_tool_calls": []}

    return updates


def route_after_v70_tool_executor(
    state: AgentGraphState,
) -> Literal["v70_investigator", "v70_synthesizer"]:
    dec = state.get("planner_decision") or {}
    if dec.get("action") == "SHORTCUT_DONE":
        return "v70_synthesizer"
    return "v70_investigator"


# ---------------- v7.0 Node 4: 2-Layer Anti-Bias Critic Gate ----------------


def v70_critic_gate_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None = None,
) -> dict[str, Any]:
    """v7.0-Lean / v7.1 Node 4：Layer A 0-LLM 科学不变量（INV-1~INV-7）+ Layer B DEEP_DIVE 独立审慎复核。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    steps_taken = int(state.get("steps_taken") or 0)
    bind_log_context(node_name="v70_critic_gate", step_no=steps_taken)

    # 加载完整 ToolArtifact 供 INV-1~INV-7 审计（不写回 checkpoint State）
    ordered_aids: list[str] = []
    for aid in state.get("reused_artifact_ids") or []:
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)
    for raw_ref in state.get("turn_artifacts") or []:
        aid = raw_ref.artifact_id if isinstance(raw_ref, ArtifactRef) else str(raw_ref.get("artifact_id") or "")
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)

    loaded_arts: list[dict[str, Any]] = []
    for aid in ordered_aids:
        loaded = rt.load_artifact(aid)
        if loaded is not None:
            loaded_arts.append(loaded.model_dump(mode="json"))

    assembled_ctx = state.get("assembled_context") or {}
    planner_dec = state.get("planner_decision") or {}
    cb_reason = str(planner_dec.get("circuit_breaker_reason") or "").strip()
    inv_budget_exhausted = bool(planner_dec.get("investigator_budget_exhausted"))
    eff_max_steps = planner_dec.get("v70_effective_max_steps")

    eval_state = dict(state)
    eval_state["artifacts"] = loaded_arts
    eval_state["claim_registry"] = dict(assembled_ctx.get("claim_registry") or {})
    eval_state["audit_row_count"] = int(assembled_ctx.get("audit_row_count") or 0)
    eval_state["subentity_dispersion_signal"] = dict(assembled_ctx.get("subentity_dispersion_signal") or {})
    eval_state["active_vector_dims"] = dict(assembled_ctx.get("active_vector_dims") or {})
    eval_state["boundary_mode"] = str(assembled_ctx.get("boundary_mode") or "STRICT_OBSERVABLE_ONLY")
    eval_state["investigator_budget_exhausted"] = inv_budget_exhausted
    eval_state["v70_effective_max_steps"] = eff_max_steps
    eval_state["circuit_breaker_reason"] = cb_reason

    gate_res = evaluate_critic_gate(eval_state, llm_client=llm_client)
    verdict = str(gate_res.get("verdict") or "PASS")
    layer = str(gate_res.get("layer") or "A")
    triggered_rules = list(gate_res.get("triggered_rules") or [])
    loopback_round = int(gate_res.get("loopback_round") or 0)
    feedback = str(gate_res.get("feedback") or "")

    emit_turn_event(
        "gate_evaluated",
        state,
        node="v70_critic_gate",
        step_no=steps_taken,
        payload={
            "layer": layer,
            "verdict": verdict,
            "triggered_rules": triggered_rules,
            "loopback_round": loopback_round,
            "latency_ms": float(gate_res.get("latency_ms") or 0.0),
            "ui_step_label": f"反偏差门禁 Layer {layer}: {verdict}",
        },
    )

    rt.logger.emit(
        "agent_trace",
        "v70_critic_gate_evaluated",
        {
            "analysis_id": state["analysis_id"],
            "layer": layer,
            "verdict": verdict,
            "triggered_rules": triggered_rules,
            "loopback_round": loopback_round,
            "latency_ms": gate_res.get("latency_ms"),
        },
    )

    usage = get_turn_llm_usage()
    gate_outcome_payload = {
        **gate_res,
        "stop_reason": (
            "BUDGET_FREEZE"
            if verdict == "BUDGET_FREEZE"
            else ("LOOPBACK_TO_PLANNER" if verdict == "LOOPBACK_TO_PLANNER" else "GOALS_VERIFIED")
        ),
    }

    updates: dict[str, Any] = {
        "gate_outcome": gate_outcome_payload,
        "llm_calls_count": max(int(usage.get("llm_calls") or 0), int(state.get("llm_calls_count") or 0)),
        "llm_tokens_in": max(int(usage.get("llm_tokens_in") or 0), int(state.get("llm_tokens_in") or 0)),
        "llm_tokens_out": max(int(usage.get("llm_tokens_out") or 0), int(state.get("llm_tokens_out") or 0)),
        "prompt_cache_hit_tokens": max(
            int(get_turn_prompt_cache_hit_tokens() or 0),
            int(state.get("prompt_cache_hit_tokens") or 0),
        ),
    }

    if verdict == "LOOPBACK_TO_PLANNER":
        updates["critic_loopbacks"] = max(int(state.get("critic_loopbacks") or 0) + 1, loopback_round)
        updates["gate_loopbacks"] = int(state.get("gate_loopbacks") or 0) + 1
        updates["critic_feedback"] = feedback
    elif verdict == "BUDGET_FREEZE":
        updates["is_frozen"] = True
        updates["critic_feedback"] = feedback or None
        updates["turn_status"] = "PARTIAL_BUDGET"
    else:
        # P0-4: 门禁 PASS（全部不变量满足）时，若非 SQL 熔断或 LLM 失败，不误标 PARTIAL_BUDGET
        if cb_reason not in ("sql_error_circuit_breaker_tripped", "llm_client_unavailable", "llm_returned_none"):
            updates["is_frozen"] = False
        updates["critic_feedback"] = None

    return updates


def route_after_v70_critic_gate(
    state: AgentGraphState,
) -> Literal["v70_investigator", "v70_synthesizer"]:
    verdict = str((state.get("gate_outcome") or {}).get("verdict") or "PASS")
    if verdict == "LOOPBACK_TO_PLANNER":
        return "v70_investigator"
    return "v70_synthesizer"


# ---------------- v7.0 Node 5: Verifier & Synthesizer ----------------


def v70_synthesizer_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 5：Provenance 2.0 报告合成、M1 事实回写、mining_leads_ready SSE 发射与终态收敛。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    steps_taken = int(state.get("steps_taken") or 0)
    bind_log_context(node_name="v70_synthesizer", step_no=steps_taken + 1)

    analysis_id = state["analysis_id"]
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    fast_mode = state.get("fast_terminal_mode") or "NONE"
    assembled_ctx = state.get("assembled_context") or {}
    fast_reason = str(assembled_ctx.get("fast_terminal_reason") or "NONE")

    # 0-LLM 极速终态 1：SESSION_CONTROL
    if fast_mode == "SESSION_CONTROL" or fast_reason == "SESSION_CONTROL":
        act_briefs: list[str] = []
        for act in intent.control_actions:
            if act.get("action") == "exclude_value":
                act_briefs.append(f"剔除 `{act.get('field')}`={act.get('value')}")
            elif act.get("action") == "assign_role_arm":
                act_briefs.append(f"`{act.get('dataset_id')}` 设为 {act.get('role_arm')}")
            else:
                act_briefs.append(str(act.get("action") or act))
        ctrl_summary = (
            f"已应用会话控制配置：{'；'.join(act_briefs)}，后续查询将自动生效。"
            if act_briefs
            else "已执行会话控制指令，后续查询将自动生效。"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="CONCLUSIVE",
            stop_reason="SESSION_CONTROL_APPLIED",
            direct_answer=f"已执行会话控制指令：{intent.control_actions}，后续查询将自动生效。",
            chat_summary=sanitize_chat_summary_text(ctrl_summary),
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "next_mining_leads": [],
            "turn_status": "COMPLETED",
        }

    # 0-LLM 极速终态 2：OOS_REFUSAL
    if fast_mode == "OOS_REFUSAL" or fast_reason == "OOS_REFUSAL":
        oos_summary = (
            "当前问题超出已挂载 L1 SRS / L2 537 数据域，无法从现有 CSV 直接定界。\n"
            "- 证据缺口：涉及 L3 信令、硬件告警或核心网等域外信息\n"
            "- 排查建议：结合网管告警与 L3 RRC 信令跟踪进一步定位"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="FACT_ONLY_NEED_EXPERT",
            stop_reason="OUT_OF_SCOPE_HONEST_REFUSAL",
            direct_answer=(
                "当前问题涉及超出 L1 SRS（及已挂载 L2 537）数据域的信息（如 L3 信令/硬件告警/核心网事件），"
                "系统无法从当前 CSV 证据直接定界，请结合网管告警或信令跟踪进一步排查。"
            ),
            chat_summary=oos_summary,
            boundary_and_gaps=["问题超出已接入数据源覆盖范围"],
            suggested_expert_actions=["检查对应基站网管告警与 L3 RRC 信令跟踪"],
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "next_mining_leads": [],
            "turn_status": "COMPLETED_FACT_ONLY",
        }

    # 0-LLM 极速终态 3：EMPTY_WORKSPACE / UNMAPPED_SOURCE
    if fast_reason in ("EMPTY_WORKSPACE", "UNMAPPED_SOURCE"):
        reason_txt = str(
            assembled_ctx.get("block_reason")
            or "当前会话未挂载可用数据源，请先入库或勾选数据集后再进行分析。"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="FACT_ONLY_NEED_EXPERT",
            stop_reason=fast_reason,
            direct_answer=reason_txt,
            chat_summary=sanitize_chat_summary_text(reason_txt),
            boundary_and_gaps=[reason_txt],
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "next_mining_leads": [],
            "turn_status": "COMPLETED_FACT_ONLY",
        }

    # 0-LLM 极速终态 4：TIER0_GREETING（问候/能力元查询）
    if fast_reason == "TIER0_GREETING":
        reply_txt = str(
            assembled_ctx.get("tier0_reply")
            or "您好，我是 BesaMaster v7.0 5G NR 无线诊断助手，请提出您要分析的数据指标或对比问题。"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="CONCLUSIVE",
            stop_reason="TIER0_META_RESPONSE",
            direct_answer=reply_txt,
            chat_summary=sanitize_chat_summary_text(reply_txt),
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "next_mining_leads": [],
            "turn_status": "COMPLETED",
        }

    # 常规 v7.0 合成：加载完整产物 + 回写 proposal 中的 M1 记忆事实
    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    known_cells = list(state.get("known_cells") or [])

    proposal = state.get("conclusion_proposal")
    if isinstance(proposal, dict):
        raw_facts = proposal.get("memory_facts_to_upsert") or []
        new_upserted: list[dict[str, Any]] = []
        for item in raw_facts:
            try:
                if isinstance(item, DomainFact):
                    fact_obj = item
                elif isinstance(item, dict):
                    fd = dict(item)
                    et = str(fd.get("entity_type") or "session")
                    eid = str(fd.get("entity_id") or "global")
                    attr = str(fd.get("attribute") or "note")
                    fd.setdefault("fact_key", f"{et}:{eid}:{attr}")
                    fd.setdefault(
                        "category",
                        FactCategory.ENTITY_PROFILE.value if et == "cell" else FactCategory.RADIO_TOPO_ENV.value,
                    )
                    fact_obj = DomainFact.model_validate(fd)
                else:
                    continue
                norm_f = normalize_incoming_fact(fact_obj, known_cells=known_cells, turn_id=analysis_id)
                stored, action_status = memory.background.upsert_fact(norm_f)
                if action_status in ("INSERTED", "SUPERSEDED"):
                    new_upserted.append(stored.model_dump(mode="json"))
            except Exception:
                continue
        if new_upserted:
            active_now = memory.background.active_facts()
            digest_tags = [f.display_text or f"{f.fact_key}={f.value}" for f in active_now[:8]]
            emit_turn_event(
                "memory_updated",
                state,
                node="v70_synthesizer",
                step_no=steps_taken + 1,
                payload={
                    "upserted_facts": new_upserted,
                    "superseded_fact_ids": [],
                    "active_facts_digest": digest_tags,
                    "ui_step_label": f"沉淀诊断记忆 ({len(new_upserted)} 项)",
                },
            )

    ordered_aids: list[str] = []
    for aid in state.get("reused_artifact_ids") or []:
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)
    for raw_ref in state.get("turn_artifacts") or []:
        aid = raw_ref.artifact_id if isinstance(raw_ref, ArtifactRef) else str(raw_ref.get("artifact_id") or "")
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)

    loaded_artifacts: list[ToolArtifact] = []
    for aid in ordered_aids:
        art = rt.load_artifact(aid)
        if art is not None:
            loaded_artifacts.append(art)

    claim_registry_models: dict[str, ClaimableMetric] = {}
    for cid, raw_cm in (assembled_ctx.get("claim_registry") or {}).items():
        try:
            claim_registry_models[str(cid)] = (
                raw_cm if isinstance(raw_cm, ClaimableMetric) else ClaimableMetric.model_validate(raw_cm)
            )
        except Exception:
            continue

    synth_state = dict(state)
    synth_state["working_memory"] = memory.model_dump(mode="json")
    synth_ctx = dict(assembled_ctx)
    if not synth_ctx.get("mounted_sources"):
        m_sources: list[str] = []
        for did in state.get("dataset_ids") or []:
            try:
                ds_rec = rt.db.get_dataset(str(did))
                for st_v in (getattr(ds_rec, "source_types", None) or []):
                    s_low = str(st_v).strip().lower()
                    if s_low and s_low not in m_sources:
                        m_sources.append(s_low)
            except Exception:
                continue
        if m_sources:
            synth_ctx["mounted_sources"] = m_sources
    synth_state["assembled_context"] = synth_ctx
    extra_bounds: list[str] = []
    if assembled_ctx.get("oos_boundary_note"):
        extra_bounds.append(str(assembled_ctx["oos_boundary_note"]))
    if extra_bounds:
        synth_state["boundary_and_gaps"] = [
            *list(synth_state.get("boundary_and_gaps") or []),
            *extra_bounds,
        ]

    synth_telemetry: dict[str, Any] = {}
    final_report = synthesize_v70_report(
        synth_state,
        llm_client=llm_client,
        claim_registry=claim_registry_models,
        artifacts=loaded_artifacts,
        conclusion_proposal=proposal,
        telemetry_out=synth_telemetry,
    )
    repair_attempts_used = int(synth_telemetry.get("repair_attempts") or 0)

    # 将本轮简明结论沉淀至 active_plan.key_conclusions，供后续 TIER0_SUPPLEMENT_FACTS 与跨轮记忆复用
    if memory.active_plan is not None and final_report.chat_summary:
        conc_line = final_report.chat_summary.replace("\n", " ").strip()[:220]
        if conc_line and (not memory.active_plan.key_conclusions or memory.active_plan.key_conclusions[-1] != conc_line):
            memory.active_plan.key_conclusions.append(conc_line)
            if len(memory.active_plan.key_conclusions) > 12:
                memory.active_plan.key_conclusions = memory.active_plan.key_conclusions[-12:]

    leads = list(final_report.next_mining_leads or [])
    if leads:
        emit_turn_event(
            "mining_leads_ready",
            state,
            node="v70_synthesizer",
            step_no=steps_taken + 1,
            payload={
                "leads": leads,
                "ui_step_label": f"生成 {len(leads)} 条下一步深挖建议",
            },
        )

    if final_report.output_mode == "PARTIAL_BUDGET":
        final_status: Literal["COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"] = "PARTIAL_BUDGET"
    elif final_report.output_mode == "CONCLUSIVE":
        final_status = "COMPLETED"
    else:
        final_status = "COMPLETED_FACT_ONLY"

    usage = get_turn_llm_usage()
    trimmed_inv_msgs = _trim_v70_checkpoint_messages(list(state.get("investigator_messages") or []))

    return {
        "final_report": final_report.model_dump(mode="json"),
        "working_memory": memory.model_dump(mode="json"),
        "next_mining_leads": leads,
        "investigator_messages": trimmed_inv_msgs,
        "repair_attempts": repair_attempts_used,
        "turn_status": final_status,
        "llm_calls_count": max(int(usage.get("llm_calls") or 0), int(state.get("llm_calls_count") or 0)),
        "llm_tokens_in": max(int(usage.get("llm_tokens_in") or 0), int(state.get("llm_tokens_in") or 0)),
        "llm_tokens_out": max(int(usage.get("llm_tokens_out") or 0), int(state.get("llm_tokens_out") or 0)),
        "prompt_cache_hit_tokens": max(
            int(get_turn_prompt_cache_hit_tokens() or 0),
            int(state.get("prompt_cache_hit_tokens") or 0),
        ),
    }

