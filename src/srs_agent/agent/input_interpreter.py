"""在线 LLM 结构化语义输入解释器（Node 1 Online 主轨，v6.2）。

当 llm_client.is_live == True 且未在 RL-1/RL-2/RL-3 前置红线终结时：
1. 注入当前挂载数据集与 known_cells、M1 活跃背景事实/指标口径、M2 活跃调查计划焦点与假设账本、
   M3 归档计划候选列表以及 RL-4 预解析时钟/事件锚点；
2. 单次 JSON 输出 InputInterpretationResult（联合解析 6 类 PlanAction、领域事实、跨计划关联与意图）；
3. 经 RL-5 基数/意图双向硬护栏与不变量 I3 校验后输出 (InputInterpretationResult, IntentParseResult)，
   同时 100% 兼容既有仅返回 {"primary_intent": "...", "confidence": ...} 的单测 Mock LLM 桩。
"""

from __future__ import annotations

import json
from typing import Any

from ..knowledge.catalog import KnowledgeCatalog
from ..knowledge.playbook import PlaybookLibrary
from ..llm.client import InternalLLMClient
from ..schemas import (
    DatasetAsset,
    DomainFact,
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
    find_matching_archived_plan,
    is_orthogonal_topic_switch,
    normalize_incoming_fact,
    should_converge_to_narrow_scope,
    should_force_archived_plan_reactivation,
)
from .offline_planner import (
    build_default_rf_verification_metrics,
    classify_question_plan_action,
    infer_stage_for_action_and_intent,
    plan_input_offline,
)
from .redlines import (
    enforce_rl5_post_intent_and_cardinality_guardrails,
    preparse_pre_llm_redlines,
)


def _build_interpreter_context_summary(
    *,
    memory: SessionWorkingMemory,
    datasets: list[DatasetAsset],
    mounts: list[SessionDatasetMount],
    known_cells: list[str],
    pre_ctx: dict[str, Any],
) -> dict[str, Any]:
    ds_map = {d.dataset_id: d for d in datasets}
    mounted_info = [
        {
            "dataset_id": m.dataset_id,
            "alias": m.alias_in_session or (ds_map[m.dataset_id].display_name if m.dataset_id in ds_map else m.dataset_id),
            "role_arm": m.role_arm,
            "enabled": m.enabled,
            "source_types": ds_map[m.dataset_id].source_types if m.dataset_id in ds_map else ["l1_srs"],
        }
        for m in mounts
        if m.enabled
    ]
    active_facts = [
        {
            "fact_key": f.fact_key,
            "category": f.category.value,
            "display_text": f.display_text,
            "value": f.value,
        }
        for f in memory.background.active_facts()[:16]
    ]
    ap = memory.active_plan
    active_plan_summary: dict[str, Any] | None = None
    if ap is not None:
        active_plan_summary = {
            "plan_id": ap.plan_id,
            "problem_statement": ap.problem_statement,
            "stage": ap.focus.stage.value,
            "primary_intent": ap.focus.primary_intent.value,
            "target_metrics": ap.focus.target_metrics,
            "co_focus_metrics": ap.focus.co_focus_metrics,
            "target_cells": ap.focus.target_cells,
            "wall_time_range": list(ap.focus.wall_time_range) if ap.focus.wall_time_range else None,
            "event_anchor": (
                {
                    "cell_key": ap.focus.event_anchor.cell_key,
                    "wall_time": ap.focus.event_anchor.wall_time,
                    "sfn": ap.focus.event_anchor.sfn,
                    "value_before": ap.focus.event_anchor.value_before,
                    "value_after": ap.focus.event_anchor.value_after,
                }
                if ap.focus.event_anchor
                else None
            ),
            "hypotheses": [
                {"id": h.hypothesis_id, "status": h.status.value, "score": h.confidence_score}
                for h in ap.hypothesis_ledger[:6]
            ],
        }
    archived_summaries = [
        {
            "plan_id": p.plan_id,
            "title": p.title,
            "topic_signature": p.topic_signature,
            "primary_intent": p.focus.primary_intent.value,
            "conclusion_digest": p.conclusion_digest[:160],
        }
        for p in memory.archived_plans[:6]
    ]
    return {
        "mounted_datasets": mounted_info,
        "known_cells": known_cells[:16],
        "m1_active_facts": active_facts,
        "m2_active_plan": active_plan_summary,
        "m3_archived_plans": archived_summaries,
        "rl4_preparsed": {
            "detected_time_range": list(pre_ctx["detected_time_range"]) if pre_ctx["detected_time_range"] else None,
            "time_range_source": pre_ctx["time_range_source"],
            "resolved_event_anchor": pre_ctx["resolved_event_anchor"],
            "explicit_metrics": pre_ctx["explicit_metrics"],
        },
    }


def _parse_llm_facts(
    raw_facts: Any,
    known_cells: list[str],
    turn_id: str | None,
) -> list[DomainFact]:
    out: list[DomainFact] = []
    if not isinstance(raw_facts, list):
        return out
    valid_cats = {c.value for c in FactCategory}
    valid_ents = {"cell", "ue", "site", "dataset", "metric", "session"}
    for item in raw_facts[:12]:
        if not isinstance(item, dict):
            continue
        attr = str(item.get("attribute") or "").strip()
        val = item.get("value")
        if not attr or val is None:
            continue
        ent_t = str(item.get("entity_type") or "cell").strip().lower()
        if ent_t not in valid_ents:
            ent_t = "session"
        ent_id = str(item.get("entity_id") or "global").strip() or "global"
        cat_s = str(item.get("category") or "ENTITY_PROFILE").strip().upper()
        cat = FactCategory(cat_s) if cat_s in valid_cats else FactCategory.ENTITY_PROFILE
        try:
            df = DomainFact(
                fact_key=str(item.get("fact_key") or ""),
                category=cat,
                entity_type=ent_t,  # type: ignore[arg-type]
                entity_id=ent_id,
                attribute=attr,
                value=val,
                unit=str(item.get("unit") or ""),
                display_text=str(item.get("display_text") or ""),
                raw_statement=str(item.get("raw_statement") or ""),
                physical_implication=str(item.get("physical_implication") or ""),
                source="USER_DIALOG",
                source_turn_id=turn_id,
            )
            out.append(normalize_incoming_fact(df, known_cells, turn_id=turn_id))
        except Exception:
            continue
    return out


def _parse_llm_metric_notes(raw_notes: Any, turn_id: str | None) -> list[MetricDefinitionNote]:
    out: list[MetricDefinitionNote] = []
    if not isinstance(raw_notes, list):
        return out
    valid_kinds = {"UNIT_OR_SCALE_HINT", "CUSTOM_THRESHOLD", "INTERPRETATION_RULE", "SENTINEL_NOTE"}
    for item in raw_notes[:8]:
        if not isinstance(item, dict):
            continue
        m_name = str(item.get("metric_name") or "").strip()
        content = str(item.get("content") or "").strip()
        if not m_name or not content:
            continue
        nk = str(item.get("note_kind") or "INTERPRETATION_RULE").strip().upper()
        if nk not in valid_kinds:
            nk = "INTERPRETATION_RULE"
        try:
            out.append(
                MetricDefinitionNote(
                    metric_name=m_name,
                    source_type=str(item.get("source_type") or "l1_srs"),
                    note_kind=nk,  # type: ignore[arg-type]
                    content=content,
                    source_turn_id=turn_id,
                )
            )
        except Exception:
            continue
    return out


def interpret_input_online_or_offline(
    question: str,
    *,
    memory: SessionWorkingMemory,
    datasets: list[DatasetAsset],
    mounts: list[SessionDatasetMount],
    playbooks: PlaybookLibrary,
    scope: ScopeFilter | None = None,
    llm_client: InternalLLMClient | None = None,
    catalog: KnowledgeCatalog | None = None,
    known_cells: list[str] | None = None,
    turn_id: str | None = None,
    inherited_context: InheritedSessionContext | None = None,
) -> tuple[InputInterpretationResult, IntentParseResult]:
    """Node 1 统一入口：先执行 RL-1~RL-4 前置红线，再按 llm_client.is_live 分流在线解释器或离线规划器，最后过 RL-5 硬护栏。"""
    q = (question or "").strip()
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    eff_cells = list(known_cells or [])
    enabled_ds_objs = [d for d in datasets if d.dataset_id in set(enabled_ids)]
    explicit_metrics = (
        catalog.extract_metrics_for_datasets(q, enabled_ds_objs) if catalog else []
    )

    pre_ctx = preparse_pre_llm_redlines(
        q,
        enabled_ids=enabled_ids,
        scope=scope,
        explicit_metrics=explicit_metrics,
        memory=memory,
        inherited_context=inherited_context,
    )

    # RL-1 / RL-2 / RL-3 前置确定性快路：0 LLM 调用直通
    if pre_ctx["hit_rl1_micro"] or pre_ctx["hit_rl2_pure_control"] or pre_ctx["hit_rl3_oos"]:
        return plan_input_offline(
            q,
            memory=memory,
            datasets=datasets,
            mounts=mounts,
            playbooks=playbooks,
            scope=scope,
            catalog=catalog,
            known_cells=eff_cells,
            turn_id=turn_id,
            inherited_context=inherited_context,
            pre_ctx=pre_ctx,
        )

    offline_interp, offline_intent = plan_input_offline(
        q,
        memory=memory,
        datasets=datasets,
        mounts=mounts,
        playbooks=playbooks,
        scope=scope,
        catalog=catalog,
        known_cells=eff_cells,
        turn_id=turn_id,
        inherited_context=inherited_context,
        pre_ctx=pre_ctx,
    )

    if not (llm_client is not None and getattr(llm_client, "is_live", False)):
        return offline_interp, offline_intent

    # Online LLM Structured Interpreter
    ctx_payload = _build_interpreter_context_summary(
        memory=memory,
        datasets=datasets,
        mounts=mounts,
        known_cells=eff_cells,
        pre_ctx=pre_ctx,
    )
    valid_intents_csv = ", ".join(p.value for p in PrimaryIntent)
    valid_actions_csv = ", ".join(a.value for a in PlanAction)

    sys_prompt = (
        "你是 5G NR SRS 意图路由器与四层工作记忆结构化语义解释器。请结合当前会话背景知识(m1_active_facts)、"
        "活跃调查计划(m2_active_plan)与归档计划(m3_archived_plans)，解析本轮用户输入并返回严格 JSON：\n"
        "{\n"
        '  "utterance_kind": "QUESTION | DECLARATIVE_FACT | MIXED_FACT_AND_QUESTION | CONTROL_ONLY",\n'
        f'  "plan_action": "{valid_actions_csv} 之一",\n'
        f'  "primary_intent": "{valid_intents_csv} 之一",\n'
        '  "target_plan_id": null,\n'
        '  "linked_plan_ids": [],\n'
        '  "updated_problem_statement": null,\n'
        '  "facts_to_upsert": [{"entity_type": "cell|site|session", "entity_id": "...", "attribute": "band|co_location|subject_assertion", "value": "...", "category": "ENTITY_PROFILE|RADIO_TOPO_ENV|SUBJECT_ASSERTION"}],\n'
        '  "metric_notes_to_upsert": [],\n'
        '  "delta_verification_metrics": [],\n'
        '  "confidence": 0.94,\n'
        '  "reasoning": "..."\n'
        "}\n"
        "核心规则（严格遵守）：\n"
        "1) DECLARATIVE_FACT & SUPPLEMENT_FACTS：当用户输入无线背景事实（如 '101是4.9G小区，302是2.6G小区'、共站拓扑、终端形态）且 m2_active_plan 存在时，"
        "必须提取 facts_to_upsert（小区号对齐 known_cells）、置 utterance_kind='DECLARATIVE_FACT'、plan_action='SUPPLEMENT_FACTS'，严禁清空既有时间窗或退化为 METRIC_OBSERVE！\n"
        "2) INIT_OR_SWITCH_PLAN（正交话题切换 / 历史归档计划重激活）：① 当用户切换到与 m2_active_plan 正交的全新诊断域（如正在查 TA 突变，改问 '这份数据的spf生效情况怎么样'）时返回 INIT_OR_SWITCH_PLAN；"
        "② 当用户明确回切/重激活 m3_archived_plans 中的历史计划（如 '回到刚才SFN 151的TA突变，如果101改成3.5G小区呢'、'切回之前的...'），必须返回 plan_action='INIT_OR_SWITCH_PLAN' 并填写对应的 target_plan_id（且 linked_plan_ids=[]），严禁返回 CROSS_PLAN_CORRELATE！\n"
        "3) NARROW_SCOPE（从全局观测收窄至局部定位）：当 m2_active_plan.stage == 'OBSERVE' 且原无局部时间窗，而本轮首次指定具体局部时间段（如 '01:34:54~01:34:56内是否存在突变'）定位异常时，必须返回 plan_action='NARROW_SCOPE'。\n"
        "4) CROSS_PLAN_CORRELATE：仅当用户明确要求把当前活跃计划 m2_active_plan 与 m3_archived_plans 联合关联分析（如 '结合刚才SPF和前面SFN 151一起关联分析有什么关系'）时才返回 CROSS_PLAN_CORRELATE 并填入 linked_plan_ids；单纯回切历史问题（'回到刚才...'）不可使用 CROSS_PLAN_CORRELATE。\n"
        "5) FEATURE_AUDIT：询问 SPF / codeUsrSpfFlag / srsSpfSwitch / 按 AMBR 生效比例或未生效原因时必须返回 FEATURE_AUDIT。\n"
        "6) METRIC_COUPLING：询问指标间联动/相关性/同步趋势，或追问某突变时间点伴随变化指标与成因时必须返回 METRIC_COUPLING。\n"
        "7) AB_COMPARISON 仅用于对比 2 份不同数据集（A/B 组）；已挂载 >=3 份数据集且询问横向对比/多份基准时必须返回 MULTI_BENCHMARK；单数据集内部比较不同小区（如 101 vs 302）严禁返回 AB_COMPARISON。\n"
        "8) MICRO_DRILLDOWN 仅用于明确指定 record_id、原始行回查、展开数组或框选区间。"
    )
    user_prompt = (
        f"本轮追问/问题: {q}\n"
        f"已启用数据集数: {len(enabled_ids)}\n"
        f"工作记忆上下文 JSON: {json.dumps(ctx_payload, ensure_ascii=False)}"
    )

    llm_res: dict[str, Any] | None = None
    try:
        raw_res = llm_client.chat_json(system_prompt=sys_prompt, user_prompt=user_prompt)
        if isinstance(raw_res, dict):
            llm_res = raw_res
    except Exception:
        llm_res = None

    if not llm_res:
        return offline_interp, offline_intent

    # 解析 LLM 返回的意图与结构化记忆动作（优雅兼容仅返回 primary_intent 的轻量测试桩）
    raw_intent_str = str(
        llm_res.get("primary_intent") or llm_res.get("candidate_intent") or ""
    ).strip()
    valid_intents = {p.value for p in PrimaryIntent}
    llm_raw_intent: str | None = raw_intent_str if raw_intent_str in valid_intents else None
    proposed_primary: PrimaryIntent | None = PrimaryIntent(llm_raw_intent) if llm_raw_intent else None

    # 合并确定性抽取与 LLM 抽取的领域事实（按 fact_key 去重，LLM 附加字段补强，确定性频段规范化保底）
    merged_facts: list[DomainFact] = list(offline_interp.facts_to_upsert)
    seen_fkeys = {f.fact_key for f in merged_facts}
    for lf in _parse_llm_facts(llm_res.get("facts_to_upsert"), eff_cells, turn_id):
        if lf.fact_key not in seen_fkeys:
            seen_fkeys.add(lf.fact_key)
            merged_facts.append(lf)

    merged_notes: list[MetricDefinitionNote] = list(offline_interp.metric_notes_to_upsert)
    seen_nkeys = {(n.metric_name, n.note_kind) for n in merged_notes}
    for ln in _parse_llm_metric_notes(llm_res.get("metric_notes_to_upsert"), turn_id):
        nk = (ln.metric_name, ln.note_kind)
        if nk not in seen_nkeys:
            seen_nkeys.add(nk)
            merged_notes.append(ln)

    raw_action_str = str(llm_res.get("plan_action") or "").strip().upper()
    valid_actions = {a.value for a in PlanAction}
    if raw_action_str in valid_actions:
        eff_action = PlanAction(raw_action_str)
    else:
        eff_action = offline_interp.plan_action

    raw_ukind = str(llm_res.get("utterance_kind") or "").strip().upper()
    valid_ukinds = {
        "QUESTION",
        "DECLARATIVE_FACT",
        "MIXED_FACT_AND_QUESTION",
        "CONTROL_ONLY",
        "CLARIFICATION_REPLY",
    }
    eff_ukind = raw_ukind if raw_ukind in valid_ukinds else offline_interp.utterance_kind

    # 不变量 I3：纯声明式背景事实在有活跃计划时强制收敛为 SUPPLEMENT_FACTS（归档重激活轮次除外）
    if (
        offline_interp.utterance_kind == "DECLARATIVE_FACT"
        and offline_interp.plan_action == PlanAction.SUPPLEMENT_FACTS
        and memory.active_plan is not None
        and not offline_interp.target_plan_id
    ):
        eff_ukind = "DECLARATIVE_FACT"
        eff_action = PlanAction.SUPPLEMENT_FACTS

    target_plan_id = (
        str(llm_res["target_plan_id"]).strip()
        if llm_res.get("target_plan_id")
        else offline_interp.target_plan_id
    )
    matched_archived_plan = None
    if target_plan_id:
        for ap in memory.archived_plans:
            if ap.plan_id == target_plan_id:
                matched_archived_plan = ap
                break
    if matched_archived_plan is None and memory.archived_plans:
        matched_archived_plan = find_matching_archived_plan(memory, offline_interp)

    reactivated_focus = matched_archived_plan.focus if (matched_archived_plan is not None and target_plan_id) else None

    linked_ids = list(offline_interp.linked_plan_ids)
    if isinstance(llm_res.get("linked_plan_ids"), list):
        for pid in llm_res["linked_plan_ids"]:
            pids = str(pid or "").strip()
            if pids and pids not in linked_ids:
                linked_ids.append(pids)
    if linked_ids and eff_action not in (PlanAction.CROSS_PLAN_CORRELATE, PlanAction.INIT_OR_SWITCH_PLAN):
        if offline_interp.plan_action == PlanAction.CROSS_PLAN_CORRELATE:
            eff_action = PlanAction.CROSS_PLAN_CORRELATE

    extra_overrides: list[str] = []

    # LIVE-07 确定性后置护栏：显式回切/重激活历史归档计划（如 MT02 T6 '回到刚才SFN 151的TA突变，如果101改成3.5G小区呢'）
    # 必须收敛为 INIT_OR_SWITCH_PLAN 重激活归档计划并恢复其完整焦点时间窗，严禁误走 CROSS_PLAN_CORRELATE 沿用空时间窗！
    if should_force_archived_plan_reactivation(
        memory,
        eff_action,
        q,
        matched_archived=matched_archived_plan,
    ):
        assert matched_archived_plan is not None
        extra_overrides.append(
            f"plan_action:{eff_action.value}->INIT_OR_SWITCH_PLAN(archived_plan_reactivation_lock)"
        )
        eff_action = PlanAction.INIT_OR_SWITCH_PLAN
        target_plan_id = matched_archived_plan.plan_id
        reactivated_focus = matched_archived_plan.focus
        linked_ids = []

    # 通过 RL-5 后置双向意图与数据集基数硬护栏
    guarded_intent = enforce_rl5_post_intent_and_cardinality_guardrails(
        q,
        proposed_intent=proposed_primary,
        llm_raw_intent=llm_raw_intent,
        datasets=datasets,
        mounts=mounts,
        playbooks=playbooks,
        pre_ctx=pre_ctx,
        inherited_context=inherited_context,
        memory=memory,
        plan_action=eff_action,
        reactivated_plan_focus=reactivated_focus,
    )

    # 若 LLM 未给出 plan_action（如仅返回 primary_intent 的测试桩），按护栏纠偏后的最终意图同步计算 plan_action
    if raw_action_str not in valid_actions and eff_action not in (
        PlanAction.SUPPLEMENT_FACTS,
        PlanAction.CROSS_PLAN_CORRELATE,
    ) and not target_plan_id:
        eff_action = classify_question_plan_action(
            q=q,
            memory=memory,
            intent=guarded_intent,
            explicit_metrics=explicit_metrics,
            pre_ctx=pre_ctx,
        )

    # LIVE-01 确定性后置护栏：正交诊断域切换（如 TA -> SPF FEATURE_AUDIT）严禁沿用 DEEPEN_INVESTIGATION 泄漏旧局部时间窗
    if (
        eff_action not in (
            PlanAction.INIT_OR_SWITCH_PLAN,
            PlanAction.CROSS_PLAN_CORRELATE,
            PlanAction.SUPPLEMENT_FACTS,
        )
        and is_orthogonal_topic_switch(
            memory.active_plan,
            guarded_intent.primary_intent,
            q,
            explicit_metrics=explicit_metrics,
            linked_plan_ids=linked_ids,
        )
    ):
        extra_overrides.append(f"plan_action:{eff_action.value}->INIT_OR_SWITCH_PLAN(orthogonal_topic_switch_lock)")
        eff_action = PlanAction.INIT_OR_SWITCH_PLAN
        # 仅保留本轮显式指定的时间窗，严禁把旧计划的局部时间窗/事件锚点带入正交新话题
        if pre_ctx["time_range_source"] != "explicit":
            guarded_intent = guarded_intent.model_copy(
                update={
                    "detected_time_range": None,
                    "time_range_source": "none",
                    "resolved_event_anchor": None,
                }
            )

    # LIVE-06 确定性后置护栏：全局 OBSERVE 首次引入局部时间/时隙窗定位异常时，规范收敛为 NARROW_SCOPE / LOCALIZE
    if should_converge_to_narrow_scope(
        memory.active_plan,
        eff_action,
        guarded_intent.primary_intent,
        has_explicit_time_or_slot=bool(
            pre_ctx["time_range_source"] == "explicit" or pre_ctx["has_brush"]
        ),
    ):
        extra_overrides.append("plan_action:DEEPEN_INVESTIGATION->NARROW_SCOPE(observe_to_localize_lock)")
        eff_action = PlanAction.NARROW_SCOPE

    delta_metrics = list(offline_interp.delta_verification_metrics)
    if isinstance(llm_res.get("delta_verification_metrics"), list):
        for dm in llm_res["delta_verification_metrics"]:
            dms = str(dm or "").strip()
            if dms and dms not in delta_metrics:
                delta_metrics.append(dms)
    for rf_m in build_default_rf_verification_metrics(merged_facts):
        if rf_m not in delta_metrics and (
            eff_action == PlanAction.SUPPLEMENT_FACTS or reactivated_focus is not None
        ):
            delta_metrics.append(rf_m)

    proposed_stage = (
        InvestigationStage.HYPOTHESIS_REFINEMENT
        if (reactivated_focus is not None and merged_facts)
        else infer_stage_for_action_and_intent(eff_action, guarded_intent.primary_intent)
    )
    raw_trs = guarded_intent.time_range_source
    focus_trs = "inherited_plan" if raw_trs == "inherited_turn" else raw_trs
    if focus_trs not in ("explicit", "event_anchor", "inherited_plan", "brush", "none"):
        focus_trs = "explicit" if guarded_intent.detected_time_range is not None else "none"
    focus_updates: FocusDelta = offline_interp.focus_updates.model_copy(
        update={
            "proposed_stage": proposed_stage,
            "wall_time_range": (
                guarded_intent.detected_time_range
                if eff_action != PlanAction.RESET_SCOPE
                else None
            ),
            "time_range_source": (
                focus_trs
                if eff_action != PlanAction.RESET_SCOPE and guarded_intent.detected_time_range is not None
                else "none"
            ),
            "resolved_event_anchor": (
                offline_interp.focus_updates.resolved_event_anchor
                or (reactivated_focus.event_anchor if reactivated_focus is not None else None)
                if (
                    eff_action != PlanAction.INIT_OR_SWITCH_PLAN
                    or pre_ctx["resolved_event_anchor"] is not None
                    or reactivated_focus is not None
                )
                else None
            ),
        }
    )

    redline_overrides = list(offline_interp.redline_overrides)
    if guarded_intent.guardrail_override_reason:
        redline_overrides.append(guarded_intent.guardrail_override_reason)
    redline_overrides.extend(extra_overrides)

    online_interp = InputInterpretationResult(
        raw_question=q,
        utterance_kind=eff_ukind,  # type: ignore[arg-type]
        plan_action=eff_action,
        target_plan_id=target_plan_id,
        linked_plan_ids=linked_ids,
        updated_problem_statement=(
            str(llm_res["updated_problem_statement"]).strip()
            if llm_res.get("updated_problem_statement")
            else offline_interp.updated_problem_statement
        ),
        facts_to_upsert=merged_facts,
        metric_notes_to_upsert=merged_notes,
        control_actions=list(guarded_intent.control_actions),
        focus_updates=focus_updates,
        delta_verification_metrics=delta_metrics,
        explicit_reset_dims=list(offline_interp.explicit_reset_dims)
        if eff_action == PlanAction.RESET_SCOPE
        else [],
        candidate_intent=guarded_intent.primary_intent,
        secondary_intents=list(guarded_intent.secondary_intents),
        dataset_bindings=dict(guarded_intent.dataset_bindings),
        time_parse_note=guarded_intent.time_parse_note,
        unparsed_time_warning=guarded_intent.unparsed_time_warning,
        needs_clarification=bool(guarded_intent.ambiguity_reason),
        clarification_prompt=guarded_intent.ambiguity_reason,
        clarification_options=(
            [
                {"id": "confirm_all", "label": "使用当前全部已启用数据集继续"},
                {"id": "cancel", "label": "取消本轮分析"},
            ]
            if guarded_intent.ambiguity_reason
            else []
        ),
        confidence=guarded_intent.confidence,
        interpreter_source="llm",
        redline_overrides=redline_overrides,
        reasoning=str(llm_res.get("reasoning") or ""),
    )
    return online_interp, guarded_intent
