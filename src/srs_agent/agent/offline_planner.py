"""计划感知的离线确定性规划器与领域背景事实抽取器（llm_client.is_live == False 同构回退引擎）。

保障无外部大模型 API Key 的内网/CI 环境下：
1. 既有 30 条单轮 Golden Evals 与全部 pytest 100% 零回归；
2. 完整支持 6 类 PlanAction（INIT_OR_SWITCH_PLAN / NARROW_SCOPE / DEEPEN_INVESTIGATION /
   SUPPLEMENT_FACTS / RESET_SCOPE / CROSS_PLAN_CORRELATE）、M1 事实/口径抽取与 M3 归档重激活。
"""

from __future__ import annotations

import re
from typing import Any, Literal

from ..knowledge.catalog import KnowledgeCatalog
from ..knowledge.playbook import PlaybookLibrary
from ..schemas import (
    STAGE_RANK,
    DatasetAsset,
    DomainFact,
    DrillLevel,
    FactCategory,
    FocusDelta,
    InheritedSessionContext,
    InputInterpretationResult,
    IntentParseResult,
    InvestigationStage,
    MetricDefinitionNote,
    PlanAction,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
)
from .memory import (
    align_cell_key,
    find_matching_archived_plan,
    parse_fact_from_raw_text,
)
from .redlines import (
    CELL_MENTION_RE,
    EXPLICIT_SCOPE_RESET_CMD_RE,
    FULL_RANGE_RESET_RE,
    PAIRWISE_TREND_INTERPRET_RE,
    enforce_rl5_post_intent_and_cardinality_guardrails,
    event_dict_to_anchor,
    infer_start_grain,
    preparse_pre_llm_redlines,
)

_INTERROGATIVE_CUE_RE = re.compile(
    r"(\?|？|吗|呢|怎么|如何|多少|几个|几次|哪些|什么|为什么|为何|是不是|有没有|是否存在|看看|看下|统计|对比|画出|盘点)",
    re.IGNORECASE,
)
_BACKREF_SWITCH_RE = re.compile(
    r"(回到(?:刚才|之前|前面|原来|早先|上一)|切回(?:刚才|之前|前面|原来)|继续看(?:刚才|之前|前面))",
    re.IGNORECASE,
)
_CROSS_PLAN_CORRELATE_RE = re.compile(
    r"(关联|联合.{0,10}(?:刚才|之前|前面)|结合(?:刚才|之前|前面).{0,16}(?:一起|当前|现在)|(?:跟|与|和)(?:刚才|之前|前面).{0,16}(?:关联|结合|一起|联系|有关|关系)|两个(?:问题|主线|现象).{0,8}(?:关联|关系|联系))",
    re.IGNORECASE,
)
_UDT_OR_TERMINAL_FACT_RE = re.compile(
    r"((?:这[一]?份数据|当前数据|本数据)\s*(?:是|为|属于)\s*udt(?:数据|单用户|拉网)?|udt\s*单用户(?:拉网)?|"
    r"测试(?:终端|用户|UE|设备)\s*(?:是|为)\s*[^，,。；;？?\n]{2,24})",
    re.IGNORECASE,
)
_METRIC_DEF_CLAUSE_RE = re.compile(
    r"(?:测量的是|测的是|指的是|代表的是|代表|定义为|对应的是|表示|经验门限(?:是|为)|门限(?:是|为))",
    re.IGNORECASE,
)
_CELL_NUM_TOKEN_RE = re.compile(
    r"(?:小区\s*)?((?:\d+_)?\d{1,5})\s*(?:号?小区)|小区\s*((?:\d+_)?\d{1,5})",
    re.IGNORECASE,
)
_REEVAL_WITH_FACTS_RE = re.compile(
    r"(重新评估|复核|解释(?:刚才|这个|这次|该)?|合理吗|吻合吗|符合吗|影响(?:刚才|结论)|说明什么)",
    re.IGNORECASE,
)


def extract_deterministic_domain_facts(
    question: str,
    known_cells: list[str],
    detected_subject_assertion: str | None = None,
    turn_id: str | None = None,
) -> tuple[list[DomainFact], str]:
    """确定性提取小区频段/天线/挂高/共站/UDT·单终端背景陈述，并返回剥离陈述子句后的剩余文本。"""
    facts, residual = parse_fact_from_raw_text(
        question,
        known_cells,
        source="USER_DIALOG",
        turn_id=turn_id,
    )
    has_subj_fact = any(f.fact_key == "session:global:subject_assertion" for f in facts)

    for m_udt in _UDT_OR_TERMINAL_FACT_RE.finditer(residual):
        stmt = m_udt.group(1).strip()
        if stmt and not has_subj_fact:
            facts.append(
                DomainFact(
                    fact_key="session:global:subject_assertion",
                    category=FactCategory.SUBJECT_ASSERTION,
                    entity_type="session",
                    entity_id="global",
                    attribute="subject_assertion",
                    value=stmt,
                    display_text=stmt[:36],
                    raw_statement=stmt,
                    source="USER_DIALOG",
                    source_turn_id=turn_id,
                )
            )
            has_subj_fact = True
        residual = residual.replace(m_udt.group(0), " ")

    if detected_subject_assertion and not has_subj_fact:
        facts.append(
            DomainFact(
                fact_key="session:global:subject_assertion",
                category=FactCategory.SUBJECT_ASSERTION,
                entity_type="session",
                entity_id="global",
                attribute="subject_assertion",
                value=detected_subject_assertion,
                display_text=detected_subject_assertion[:36],
                raw_statement=detected_subject_assertion,
                source="USER_DIALOG",
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(detected_subject_assertion, " ")

    return facts, residual.strip(" ，,。；;、")


def extract_deterministic_metric_notes(
    question: str,
    catalog: KnowledgeCatalog | None = None,
    turn_id: str | None = None,
) -> tuple[list[MetricDefinitionNote], str]:
    """提取用户在对话中补充的指标物理定义或经验门限（如 'ta测量的是首径，srsMaxTmDelay测量的是末径位置'）。"""
    notes: list[MetricDefinitionNote] = []
    q = (question or "").strip()
    if not q or not _METRIC_DEF_CLAUSE_RE.search(q):
        return notes, q

    kept_clauses: list[str] = []
    for seg in re.split(r"([，,；;。？?！!\n]+)", q):
        if not seg:
            continue
        if re.fullmatch(r"[，,；;。？?！!\n]+", seg):
            if kept_clauses:
                kept_clauses.append(seg)
            continue
        clause = seg.strip()
        if (
            len(clause) >= 4
            and _METRIC_DEF_CLAUSE_RE.search(clause)
            and not _INTERROGATIVE_CUE_RE.search(clause)
        ):
            matched_metrics = (
                catalog.extract_metrics_from_text(clause, source_type="l1_srs")
                if catalog is not None
                else []
            )
            m_name = matched_metrics[0] if matched_metrics else "custom_metric"
            kind: Literal[
                "UNIT_OR_SCALE_HINT",
                "CUSTOM_THRESHOLD",
                "INTERPRETATION_RULE",
                "SENTINEL_NOTE",
            ] = "CUSTOM_THRESHOLD" if "门限" in clause else "INTERPRETATION_RULE"
            notes.append(
                MetricDefinitionNote(
                    metric_name=m_name,
                    source_type="l1_srs",
                    note_kind=kind,
                    content=clause,
                    source_turn_id=turn_id,
                )
            )
        else:
            kept_clauses.append(clause)

    residual = "".join(kept_clauses).strip(" ，,。；;、")
    return notes, residual


def extract_mentioned_cells(question: str, known_cells: list[str]) -> list[str]:
    cells: list[str] = []
    for m in _CELL_NUM_TOKEN_RE.finditer(question):
        raw = (m.group(1) or m.group(2) or "").strip()
        if raw:
            aligned = align_cell_key(raw, known_cells)
            if aligned not in cells:
                cells.append(aligned)
    for ck in known_cells:
        if ck in question and ck not in cells:
            cells.append(ck)
    return cells


def build_default_rf_verification_metrics(facts: list[DomainFact]) -> list[str]:
    """当补充射频频段/挂高/天馈物理事实时，推荐供 Tier-1 检查是否已覆盖的物理佐证指标。"""
    if any(f.attribute in ("band", "antenna_height_m", "antenna_config") for f in facts):
        return ["usrRsrp", "srsMaxTmDelay"]
    return []


def plan_input_offline(
    question: str,
    *,
    memory: SessionWorkingMemory,
    datasets: list[DatasetAsset],
    mounts: list[SessionDatasetMount],
    playbooks: PlaybookLibrary,
    scope: ScopeFilter | None = None,
    catalog: KnowledgeCatalog | None = None,
    known_cells: list[str] | None = None,
    turn_id: str | None = None,
    inherited_context: InheritedSessionContext | None = None,
    pre_ctx: dict[str, Any] | None = None,
) -> tuple[InputInterpretationResult, IntentParseResult]:
    """离线计划感知输入解释器：联合输出 InputInterpretationResult 与 100% 兼容的 IntentParseResult。"""
    q = (question or "").strip()
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    eff_cells = list(known_cells or [])
    enabled_ds_objs = [d for d in datasets if d.dataset_id in set(enabled_ids)]
    explicit_metrics = (
        catalog.extract_metrics_for_datasets(q, enabled_ds_objs) if catalog else []
    )

    if pre_ctx is None:
        pre_ctx = preparse_pre_llm_redlines(
            q,
            enabled_ids=enabled_ids,
            scope=scope,
            explicit_metrics=explicit_metrics,
            memory=memory,
            inherited_context=inherited_context,
        )

    facts, residual_after_facts = extract_deterministic_domain_facts(
        q,
        eff_cells,
        detected_subject_assertion=pre_ctx["detected_assertion"],
        turn_id=turn_id,
    )
    metric_notes, residual = extract_deterministic_metric_notes(
        residual_after_facts,
        catalog=catalog,
        turn_id=turn_id,
    )
    mentioned_cells = extract_mentioned_cells(q, eff_cells)
    for f in facts:
        if f.entity_type == "cell" and f.entity_id and f.entity_id not in mentioned_cells:
            mentioned_cells.append(f.entity_id)

    # 1. Pre-Redline Fast Paths (RL-2 Pure Control / RL-1 Brush & Record / RL-3 OOS)
    if pre_ctx["hit_rl2_pure_control"]:
        intent = enforce_rl5_post_intent_and_cardinality_guardrails(
            q,
            proposed_intent=PrimaryIntent.SESSION_CONTROL,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            pre_ctx=pre_ctx,
            inherited_context=inherited_context,
            memory=memory,
        )
        interp = InputInterpretationResult(
            raw_question=q,
            utterance_kind="CONTROL_ONLY",
            plan_action=(
                PlanAction.SUPPLEMENT_FACTS
                if memory.active_plan is not None
                else PlanAction.INIT_OR_SWITCH_PLAN
            ),
            facts_to_upsert=facts,
            metric_notes_to_upsert=metric_notes,
            control_actions=list(pre_ctx["control_actions"]),
            candidate_intent=PrimaryIntent.SESSION_CONTROL,
            confidence=0.95,
            interpreter_source="pre_redline",
            redline_overrides=["RL2_SESSION_CONTROL"],
        )
        return interp, intent

    if pre_ctx["hit_rl1_micro"]:
        intent = enforce_rl5_post_intent_and_cardinality_guardrails(
            q,
            proposed_intent=PrimaryIntent.MICRO_DRILLDOWN,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            pre_ctx=pre_ctx,
            inherited_context=inherited_context,
            memory=memory,
        )
        act = (
            PlanAction.NARROW_SCOPE
            if (memory.active_plan is not None or pre_ctx["has_brush"])
            else PlanAction.INIT_OR_SWITCH_PLAN
        )
        interp = InputInterpretationResult(
            raw_question=q,
            utterance_kind="QUESTION",
            plan_action=act,
            facts_to_upsert=facts,
            metric_notes_to_upsert=metric_notes,
            control_actions=list(pre_ctx["control_actions"]),
            focus_updates=FocusDelta(
                proposed_stage=InvestigationStage.LOCALIZE,
                target_metrics_add=list(intent.target_metrics),
                slot_range=scope.slot_range if scope else None,
                rb_range=scope.rb_range if scope else None,
                time_range_source="brush" if pre_ctx["has_brush"] else "none",
                start_grain=DrillLevel.RECORD,
            ),
            candidate_intent=PrimaryIntent.MICRO_DRILLDOWN,
            dataset_bindings=dict(intent.dataset_bindings),
            confidence=0.98,
            interpreter_source="pre_redline",
            redline_overrides=["RL1_MICRO_DRILLDOWN"],
        )
        return interp, intent

    if pre_ctx["hit_rl3_oos"]:
        intent = enforce_rl5_post_intent_and_cardinality_guardrails(
            q,
            proposed_intent=PrimaryIntent.EXPLORATORY_OR_OOS,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            pre_ctx=pre_ctx,
            inherited_context=inherited_context,
            memory=memory,
        )
        interp = InputInterpretationResult(
            raw_question=q,
            utterance_kind="QUESTION",
            plan_action=(
                PlanAction.DEEPEN_INVESTIGATION
                if memory.active_plan is not None
                else PlanAction.INIT_OR_SWITCH_PLAN
            ),
            facts_to_upsert=facts,
            metric_notes_to_upsert=metric_notes,
            control_actions=list(pre_ctx["control_actions"]),
            candidate_intent=PrimaryIntent.EXPLORATORY_OR_OOS,
            confidence=0.95,
            interpreter_source="pre_redline",
            redline_overrides=["RL3_OOS_BOUNDARY"],
        )
        return interp, intent

    # 2. Check Cross-Plan Correlation vs Archived Plan Reactivation
    ev_anchor_obj = event_dict_to_anchor(
        pre_ctx["resolved_event_anchor"],
        fallback_metric=(
            explicit_metrics[0]
            if explicit_metrics
            else (
                memory.active_plan.focus.target_metrics[0]
                if (memory.active_plan and memory.active_plan.focus.target_metrics)
                else "taValue"
            )
        ),
    )

    probe_interp = InputInterpretationResult(
        raw_question=q,
        plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
        focus_updates=FocusDelta(resolved_event_anchor=ev_anchor_obj),
    )
    matched_archived = find_matching_archived_plan(memory, probe_interp)
    is_explicit_switch_back = bool(_BACKREF_SWITCH_RE.search(q))
    is_correlate_query = bool(
        memory.active_plan is not None
        and memory.archived_plans
        and not is_explicit_switch_back
        and _CROSS_PLAN_CORRELATE_RE.search(q)
    )

    if is_correlate_query:
        linked_ids = [matched_archived.plan_id] if matched_archived else [memory.archived_plans[0].plan_id]
        intent = enforce_rl5_post_intent_and_cardinality_guardrails(
            q,
            proposed_intent=None,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            pre_ctx=pre_ctx,
            inherited_context=inherited_context,
            memory=memory,
            plan_action=PlanAction.CROSS_PLAN_CORRELATE,
        )
        residual_metrics = (
            catalog.extract_metrics_from_text(residual, source_type="l1_srs") if (catalog and residual) else []
        )
        interp = InputInterpretationResult(
            raw_question=q,
            utterance_kind="MIXED_FACT_AND_QUESTION" if (facts or metric_notes) else "QUESTION",
            plan_action=PlanAction.CROSS_PLAN_CORRELATE,
            linked_plan_ids=linked_ids,
            facts_to_upsert=facts,
            metric_notes_to_upsert=metric_notes,
            control_actions=list(pre_ctx["control_actions"]),
            focus_updates=FocusDelta(
                proposed_stage=InvestigationStage.CAUSAL_DEEP_DIVE,
                target_metrics_add=residual_metrics,
                target_cells=mentioned_cells or None,
                resolved_event_anchor=ev_anchor_obj,
            ),
            delta_verification_metrics=residual_metrics,
            candidate_intent=intent.primary_intent,
            secondary_intents=list(intent.secondary_intents),
            dataset_bindings=dict(intent.dataset_bindings),
            time_parse_note=intent.time_parse_note,
            unparsed_time_warning=intent.unparsed_time_warning,
            needs_clarification=bool(intent.ambiguity_reason),
            clarification_prompt=intent.ambiguity_reason,
            confidence=intent.confidence,
            interpreter_source="offline_rule",
        )
        return interp, intent

    if matched_archived is not None:
        intent = enforce_rl5_post_intent_and_cardinality_guardrails(
            q,
            proposed_intent=matched_archived.focus.primary_intent,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            pre_ctx=pre_ctx,
            inherited_context=inherited_context,
            memory=memory,
            plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
            reactivated_plan_focus=matched_archived.focus,
        )
        has_interrogative = bool(_INTERROGATIVE_CUE_RE.search(residual))
        u_kind: Literal[
            "QUESTION",
            "DECLARATIVE_FACT",
            "MIXED_FACT_AND_QUESTION",
            "CONTROL_ONLY",
            "CLARIFICATION_REPLY",
        ] = (
            "MIXED_FACT_AND_QUESTION"
            if ((facts or metric_notes) and has_interrogative)
            else ("DECLARATIVE_FACT" if (facts or metric_notes) else "QUESTION")
        )
        interp = InputInterpretationResult(
            raw_question=q,
            utterance_kind=u_kind,
            plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
            target_plan_id=matched_archived.plan_id,
            updated_problem_statement=(
                f"重激活历史调查计划并融合最新背景事实复核 ({q[:64]})" if facts else None
            ),
            facts_to_upsert=facts,
            metric_notes_to_upsert=metric_notes,
            control_actions=list(pre_ctx["control_actions"]),
            focus_updates=FocusDelta(
                proposed_stage=(
                    InvestigationStage.HYPOTHESIS_REFINEMENT if facts else matched_archived.focus.stage
                ),
                resolved_event_anchor=ev_anchor_obj or matched_archived.focus.event_anchor,
            ),
            delta_verification_metrics=build_default_rf_verification_metrics(facts),
            candidate_intent=matched_archived.focus.primary_intent,
            secondary_intents=list(intent.secondary_intents),
            dataset_bindings=dict(intent.dataset_bindings),
            time_parse_note=intent.time_parse_note,
            unparsed_time_warning=intent.unparsed_time_warning,
            needs_clarification=bool(intent.ambiguity_reason),
            clarification_prompt=intent.ambiguity_reason,
            confidence=intent.confidence,
            interpreter_source="offline_rule",
        )
        return interp, intent

    # 3. Declarative Facts / SUPPLEMENT_FACTS Detection (T4 Anti-Regression Core)
    residual_metrics = (
        catalog.extract_metrics_from_text(residual, source_type="l1_srs") if (catalog and residual) else []
    )
    has_interrogative_residual = bool(_INTERROGATIVE_CUE_RE.search(residual))
    is_pairwise_residual = len(explicit_metrics) >= 2 and bool(PAIRWISE_TREND_INTERPRET_RE.search(q))

    if (facts or metric_notes) and not has_interrogative_residual and pre_ctx["detected_time_range"] is None:
        # 纯背景事实陈述（如 T4: "101是4.9G小区，302是2.6G小区"）
        if memory.active_plan is not None:
            intent = enforce_rl5_post_intent_and_cardinality_guardrails(
                q,
                proposed_intent=memory.active_plan.focus.primary_intent,
                datasets=datasets,
                mounts=mounts,
                playbooks=playbooks,
                pre_ctx=pre_ctx,
                inherited_context=inherited_context,
                memory=memory,
                plan_action=PlanAction.SUPPLEMENT_FACTS,
            )
            fact_summary = "、".join(f.display_text or f.raw_statement for f in facts) or q[:48]
            interp = InputInterpretationResult(
                raw_question=q,
                utterance_kind="DECLARATIVE_FACT",
                plan_action=PlanAction.SUPPLEMENT_FACTS,
                updated_problem_statement=f"结合补充背景事实（{fact_summary}）复核当前焦点根因假设",
                facts_to_upsert=facts,
                metric_notes_to_upsert=metric_notes,
                control_actions=list(pre_ctx["control_actions"]),
                focus_updates=FocusDelta(
                    proposed_stage=(
                        InvestigationStage.HYPOTHESIS_REFINEMENT
                        if STAGE_RANK[memory.active_plan.focus.stage]
                        >= STAGE_RANK[InvestigationStage.CAUSAL_DEEP_DIVE]
                        else memory.active_plan.focus.stage
                    ),
                ),
                delta_verification_metrics=build_default_rf_verification_metrics(facts),
                candidate_intent=memory.active_plan.focus.primary_intent,
                secondary_intents=list(intent.secondary_intents),
                dataset_bindings=dict(intent.dataset_bindings),
                time_parse_note=intent.time_parse_note,
                unparsed_time_warning=None,
                needs_clarification=bool(intent.ambiguity_reason),
                clarification_prompt=intent.ambiguity_reason,
                confidence=0.98 if not intent.ambiguity_reason else 0.65,
                interpreter_source="offline_rule",
            )
            return interp, intent

    if (
        facts
        and memory.active_plan is not None
        and has_interrogative_residual
        and not is_pairwise_residual
        and pre_ctx["detected_time_range"] is None
        and _REEVAL_WITH_FACTS_RE.search(residual)
        and len(residual_metrics) <= 1
    ):
        # 补充背景事实同时要求对当前焦点结论做物理复核（如 "101是4.9G，能解释刚才的突变吗？"）
        intent = enforce_rl5_post_intent_and_cardinality_guardrails(
            q,
            proposed_intent=memory.active_plan.focus.primary_intent,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            pre_ctx=pre_ctx,
            inherited_context=inherited_context,
            memory=memory,
            plan_action=PlanAction.SUPPLEMENT_FACTS,
        )
        delta_m = list(dict.fromkeys([*residual_metrics, *build_default_rf_verification_metrics(facts)]))
        interp = InputInterpretationResult(
            raw_question=q,
            utterance_kind="MIXED_FACT_AND_QUESTION",
            plan_action=PlanAction.SUPPLEMENT_FACTS,
            facts_to_upsert=facts,
            metric_notes_to_upsert=metric_notes,
            control_actions=list(pre_ctx["control_actions"]),
            focus_updates=FocusDelta(
                proposed_stage=InvestigationStage.HYPOTHESIS_REFINEMENT,
                target_metrics_add=residual_metrics,
            ),
            delta_verification_metrics=delta_m,
            candidate_intent=memory.active_plan.focus.primary_intent,
            secondary_intents=list(intent.secondary_intents),
            dataset_bindings=dict(intent.dataset_bindings),
            time_parse_note=intent.time_parse_note,
            unparsed_time_warning=None,
            needs_clarification=bool(intent.ambiguity_reason),
            clarification_prompt=intent.ambiguity_reason,
            confidence=0.96 if not intent.ambiguity_reason else 0.65,
            interpreter_source="offline_rule",
        )
        return interp, intent

    # 4. Explicit Scope Reset (RESET_SCOPE) vs Standard Question Routing
    prelim_intent = enforce_rl5_post_intent_and_cardinality_guardrails(
        q,
        proposed_intent=None,
        datasets=datasets,
        mounts=mounts,
        playbooks=playbooks,
        pre_ctx=pre_ctx,
        inherited_context=inherited_context,
        memory=memory,
    )

    plan_action = classify_question_plan_action(
        q=q,
        memory=memory,
        intent=prelim_intent,
        explicit_metrics=explicit_metrics,
        pre_ctx=pre_ctx,
    )

    if plan_action in (PlanAction.INIT_OR_SWITCH_PLAN, PlanAction.RESET_SCOPE):
        intent = enforce_rl5_post_intent_and_cardinality_guardrails(
            q,
            proposed_intent=None,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            pre_ctx=pre_ctx,
            inherited_context=inherited_context,
            memory=memory,
            plan_action=plan_action,
        )
    else:
        intent = prelim_intent

    u_kind_final: Literal[
        "QUESTION",
        "DECLARATIVE_FACT",
        "MIXED_FACT_AND_QUESTION",
        "CONTROL_ONLY",
        "CLARIFICATION_REPLY",
    ] = (
        "MIXED_FACT_AND_QUESTION"
        if ((facts or metric_notes) and has_interrogative_residual)
        else ("DECLARATIVE_FACT" if (facts or metric_notes) else "QUESTION")
    )

    proposed_stage = infer_stage_for_action_and_intent(plan_action, intent.primary_intent)
    trs_focus: Literal["explicit", "event_anchor", "inherited_plan", "brush", "none"] = (
        "event_anchor"
        if intent.time_range_source == "event_anchor"
        else (
            "explicit"
            if intent.time_range_source == "explicit"
            else ("inherited_plan" if intent.time_range_source == "inherited_turn" else "none")
        )
    )

    reset_dims: list[
        Literal["wall_time_range", "slot_range", "rb_range", "target_cells", "event_anchor", "all"]
    ] = (
        ["wall_time_range", "slot_range", "rb_range", "event_anchor"]
        if plan_action == PlanAction.RESET_SCOPE
        else []
    )

    focus_delta = FocusDelta(
        proposed_stage=proposed_stage,
        target_metrics_replace=(
            list(intent.target_metrics)
            if plan_action in (PlanAction.INIT_OR_SWITCH_PLAN, PlanAction.RESET_SCOPE) and intent.target_metrics
            else None
        ),
        target_metrics_add=(
            list(explicit_metrics or intent.target_metrics)
            if plan_action not in (PlanAction.INIT_OR_SWITCH_PLAN, PlanAction.RESET_SCOPE)
            else []
        ),
        target_cells=mentioned_cells or None,
        primary_cell=(
            ev_anchor_obj.cell_key
            if (ev_anchor_obj and ev_anchor_obj.cell_key)
            else (mentioned_cells[0] if len(mentioned_cells) >= 1 else None)
        ),
        peer_cell=(
            ev_anchor_obj.peer_cell
            if (ev_anchor_obj and ev_anchor_obj.peer_cell)
            else (mentioned_cells[1] if len(mentioned_cells) >= 2 else None)
        ),
        wall_time_range=(
            intent.detected_time_range
            if plan_action != PlanAction.RESET_SCOPE
            else None
        ),
        time_range_source=trs_focus if plan_action != PlanAction.RESET_SCOPE else "none",
        slot_range=scope.slot_range if scope else None,
        rb_range=scope.rb_range if scope else None,
        resolved_event_anchor=ev_anchor_obj if plan_action != PlanAction.RESET_SCOPE else None,
        start_grain=infer_start_grain(q, pre_ctx["detected_assertion"]),
    )

    interp = InputInterpretationResult(
        raw_question=q,
        utterance_kind=u_kind_final,
        plan_action=plan_action,
        facts_to_upsert=facts,
        metric_notes_to_upsert=metric_notes,
        control_actions=list(pre_ctx["control_actions"]),
        focus_updates=focus_delta,
        explicit_reset_dims=reset_dims,
        candidate_intent=intent.primary_intent,
        secondary_intents=list(intent.secondary_intents),
        dataset_bindings=dict(intent.dataset_bindings),
        time_parse_note=intent.time_parse_note,
        unparsed_time_warning=intent.unparsed_time_warning,
        needs_clarification=bool(intent.ambiguity_reason),
        clarification_prompt=intent.ambiguity_reason,
        clarification_options=(
            [
                {"id": "confirm_all", "label": "使用当前全部已启用数据集继续"},
                {"id": "cancel", "label": "取消本轮分析"},
            ]
            if intent.ambiguity_reason
            else []
        ),
        confidence=intent.confidence,
        interpreter_source="offline_rule",
    )
    return interp, intent


def classify_question_plan_action(
    *,
    q: str,
    memory: SessionWorkingMemory,
    intent: IntentParseResult,
    explicit_metrics: list[str],
    pre_ctx: dict[str, Any],
) -> PlanAction:
    """根据当前活跃计划焦点与本轮解析意图确定性归类提问的 PlanAction。"""
    if memory.active_plan is None:
        return PlanAction.INIT_OR_SWITCH_PLAN

    active_focus = memory.active_plan.focus
    primary = intent.primary_intent

    # 1. 显式回到全时段 / 全局指令，或用户输入了无法解析的时间表达式回退全量输出 -> RESET_SCOPE
    if EXPLICIT_SCOPE_RESET_CMD_RE.search(q):
        return PlanAction.RESET_SCOPE
    if pre_ctx.get("unparsed_time_warning") is not None and active_focus.wall_time_range is not None:
        return PlanAction.RESET_SCOPE

    # 2. 正交话题切换检测 -> INIT_OR_SWITCH_PLAN（无损归档旧计划，开启干净新主线）
    if primary in (
        PrimaryIntent.DATA_AUDIT,
        PrimaryIntent.AB_COMPARISON,
        PrimaryIntent.MULTI_BENCHMARK,
    ) and primary != active_focus.primary_intent:
        return PlanAction.INIT_OR_SWITCH_PLAN

    if primary == PrimaryIntent.FEATURE_AUDIT and active_focus.primary_intent != PrimaryIntent.FEATURE_AUDIT:
        return PlanAction.INIT_OR_SWITCH_PLAN

    if active_focus.primary_intent == PrimaryIntent.FEATURE_AUDIT and primary != PrimaryIntent.FEATURE_AUDIT:
        return PlanAction.INIT_OR_SWITCH_PLAN

    if (
        primary in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.ANOMALY_DIAGNOSE)
        and explicit_metrics
        and active_focus.target_metrics
        and set(explicit_metrics).isdisjoint(set(active_focus.target_metrics))
    ):
        if FULL_RANGE_RESET_RE.search(q) and primary == PrimaryIntent.METRIC_OBSERVE:
            return PlanAction.RESET_SCOPE
        return PlanAction.INIT_OR_SWITCH_PLAN

    if FULL_RANGE_RESET_RE.search(q):
        return PlanAction.RESET_SCOPE

    # 3. 同话题主线内收窄时间窗口或从全局摸底进入突变定位 -> NARROW_SCOPE
    if pre_ctx.get("detected_time_range") is not None and pre_ctx.get("time_range_source") == "explicit":
        return PlanAction.NARROW_SCOPE

    if (
        active_focus.stage == InvestigationStage.OBSERVE
        and primary in (PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.MICRO_DRILLDOWN)
    ):
        return PlanAction.NARROW_SCOPE

    # 4. 沿当前焦点继续下钻（事件锚点追问、伴随耦合扫描、特性原因追问） -> DEEPEN_INVESTIGATION
    return PlanAction.DEEPEN_INVESTIGATION


def infer_stage_for_action_and_intent(
    plan_action: PlanAction,
    primary_intent: PrimaryIntent,
) -> InvestigationStage:
    if plan_action == PlanAction.RESET_SCOPE:
        return InvestigationStage.OBSERVE
    if plan_action == PlanAction.SUPPLEMENT_FACTS:
        return InvestigationStage.HYPOTHESIS_REFINEMENT
    if plan_action in (PlanAction.DEEPEN_INVESTIGATION, PlanAction.CROSS_PLAN_CORRELATE):
        return InvestigationStage.CAUSAL_DEEP_DIVE
    if plan_action == PlanAction.NARROW_SCOPE:
        return (
            InvestigationStage.CAUSAL_DEEP_DIVE
            if primary_intent == PrimaryIntent.METRIC_COUPLING
            else InvestigationStage.LOCALIZE
        )
    # INIT_OR_SWITCH_PLAN
    if primary_intent == PrimaryIntent.METRIC_COUPLING:
        return InvestigationStage.CAUSAL_DEEP_DIVE
    if primary_intent in (PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.MICRO_DRILLDOWN):
        return InvestigationStage.LOCALIZE
    return InvestigationStage.OBSERVE
