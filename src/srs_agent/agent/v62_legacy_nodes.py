"""BesaMaster v6.2 确定性/Playbook 五节点旧轨实现（从 `harness_nodes.py` 拆分）。

保留 100% 离线 / `playbook_only` / `chat_json`-only mock 兼容：
- Node 1 (`interpret_and_update_plan_node`)：前置红线 RL-1~RL-4 + 解释器 + 更新 M1/M2/M3 + 后置红线 RL-5/RL-6
- Node 2 (`harness_planner_node`)：四段式 ContextAssembler + Tier-0/1/2 三档产物复用 + 跨计划关联 + 原生 interrupt() HITL
- Node 3 (`execute_tools_node`)：前置 window_slots 变焦感知判重 + RAM 缓存记账 + DuckDB 强中断 + 假设账本/变点写回
- Node 4 (`closure_gate_node`)：0-LLM 五维确定性环路验收（PASS / LOOPBACK_TO_PLANNER / BUDGET_FREEZE）
- Node 5 (`synthesize_and_verify_node`)：全意图双层受控 {{claim:id}} 合成 + <=2 轮自修复环

辅助工具函数已拆分至 `v62_legacy_helpers.py` 并在本模块显式重导出；
所有公共符号亦在 `srs_agent.agent.harness_nodes` 中显式重导出，以保证既有调用方与测试 100% 向后兼容。
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable
from typing import Any, Literal

from langgraph.types import interrupt

from ..cancel import get_active_cancel_token
from ..knowledge.playbook import PlaybookLibrary
from ..llm.client import InternalLLMClient
from ..logging_ctx import bind_log_context, get_turn_llm_usage
from ..reporting.renderer import render_final_report_markdown
from ..reporting.templates_by_intent import sanitize_chat_summary_text
from ..schemas import (
    AnalysisContext,
    ArtifactRef,
    BudgetConfig,
    ComputeStatsOp,
    DatasetAsset,
    EvidenceType,
    FinalReport,
    GoalItem,
    InputInterpretationResult,
    IntentParseResult,
    PlanAction,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
    compute_scope_hash,
)
from ..tools.registry import ToolRuntime, compute_zoom_invariant_semantic_fingerprint
from .context_assembler import ContextAssembler
from .gate import (
    SemanticDedupGuard,
    estimate_effective_window_slots,
    evaluate_cyclic_closure_gate,
)
from .input_interpreter import interpret_input_online_or_offline
from .memory import (
    _upsert_causal_evaluation_into_ledger,
    _upsert_known_event,
    apply_interpretation_to_memory,
    artifact_to_index_entry,
    collect_reusable_artifacts,
    compute_uncovered_verification_metrics,
    get_linked_plans,
    refresh_hypothesis_physics_alignment,
    sync_legacy_subject_assertion_into_memory,
)
from .redlines import enforce_rl6_monotonic_focus_lock
from .state import AgentGraphState, PlannedToolCall, PlannerDecision
from .synthesizer import MAX_VERIFIER_REPAIRS, run_synthesis_superstep
from .v62_legacy_helpers import (  # noqa: F401
    _build_l2_rank_error_cross_sql,
    _build_plan_updated_payload,
    _evidence_to_planned_call,
    _execute_metric_coupling_call,
    _execute_single_planned_call,
    _format_ui_focus_summary,
    build_execution_scope,
    emit_turn_event,
    get_cached_dataset_physical_meta,
    resolve_target_dataset_ids,
    resolve_target_metrics,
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

