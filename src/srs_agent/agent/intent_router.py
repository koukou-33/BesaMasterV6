"""两阶段混合意图路由器薄兼容门面（v6.2）。

内部统一委托 `redlines.py` + `input_interpreter.py` / `offline_planner.py`，
保持 `parse_intent_two_stage(...)` 及辅助解析函数 100% 向后兼容既有评测与单测。
"""

from __future__ import annotations

from ..knowledge.catalog import KnowledgeCatalog
from ..knowledge.playbook import PlaybookLibrary
from ..llm.client import InternalLLMClient
from ..schemas import (
    DatasetAsset,
    DrillLevel,
    FocusFrame,
    InheritedSessionContext,
    IntentParseResult,
    InvestigationPlan,
    InvestigationStage,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
)
from .input_interpreter import interpret_input_online_or_offline
from .memory import sync_legacy_subject_assertion_into_memory
from .redlines import (
    classify_primary_intent_rules as _classify_primary_intent_rules,
    event_dict_to_anchor,
    extract_subject_assertion as _extract_subject_assertion,
    is_intra_dataset_cell_comparison as _is_intra_dataset_cell_comparison,
    parse_wall_time_expression as _parse_wall_time_expression,
    resolve_event_reference as _resolve_event_reference,
    shift_hms as _shift_hms,
)


def _hydrate_transient_memory_from_legacy_context(
    inherited_context: InheritedSessionContext | None,
) -> SessionWorkingMemory:
    """当外部单测仅传入 v6.1 InheritedSessionContext 时，无损桥接为瞬态 SessionWorkingMemory。"""
    mem = SessionWorkingMemory(session_id="transient_router_session")
    if inherited_context is None:
        return mem
    if inherited_context.subject_assertion:
        sync_legacy_subject_assertion_into_memory(mem, inherited_context.subject_assertion)

    has_active_topic = bool(
        inherited_context.active_intent
        or inherited_context.active_metrics
        or inherited_context.active_time_range
        or inherited_context.known_events
    )
    if has_active_topic:
        act_intent = inherited_context.active_intent or PrimaryIntent.METRIC_OBSERVE
        stage = (
            InvestigationStage.CAUSAL_DEEP_DIVE
            if act_intent == PrimaryIntent.METRIC_COUPLING
            else (
                InvestigationStage.LOCALIZE
                if (
                    act_intent in (PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.MICRO_DRILLDOWN)
                    or inherited_context.active_time_range is not None
                )
                else InvestigationStage.OBSERVE
            )
        )
        known_anchors = [
            ea
            for raw in inherited_context.known_events
            if isinstance(raw, dict) and (ea := event_dict_to_anchor(raw)) is not None
        ]
        focus = FocusFrame(
            stage=stage,
            primary_intent=act_intent,
            primary_grain=DrillLevel.CELL,
            target_metrics=list(inherited_context.active_metrics),
            wall_time_range=inherited_context.active_time_range,
            time_range_source="inherited_plan" if inherited_context.active_time_range else "none",
            known_events=known_anchors,
        )
        mem.active_plan = InvestigationPlan(
            session_id=mem.session_id,
            problem_statement=inherited_context.root_question or "历史上下文主线",
            root_question=inherited_context.root_question or "历史上下文主线",
            focus=focus,
            key_conclusions=list(inherited_context.inherited_conclusions),
        )
    return mem


def parse_intent_two_stage(
    question: str,
    *,
    datasets: list[DatasetAsset],
    mounts: list[SessionDatasetMount],
    playbooks: PlaybookLibrary,
    scope: ScopeFilter | None = None,
    llm_client: InternalLLMClient | None = None,
    inherited_context: InheritedSessionContext | None = None,
    catalog: KnowledgeCatalog | None = None,
    working_memory: SessionWorkingMemory | None = None,
    known_cells: list[str] | None = None,
    turn_id: str | None = None,
) -> IntentParseResult:
    """正交四维十类意图解析向后兼容门面（委托 v6.2 Node 1 红线与双轨解释引擎）。"""
    mem = working_memory or _hydrate_transient_memory_from_legacy_context(inherited_context)
    _, intent = interpret_input_online_or_offline(
        question,
        memory=mem,
        datasets=datasets,
        mounts=mounts,
        playbooks=playbooks,
        scope=scope,
        llm_client=llm_client,
        catalog=catalog,
        known_cells=known_cells,
        turn_id=turn_id,
        inherited_context=inherited_context,
    )
    return intent


__all__ = [
    "parse_intent_two_stage",
    "_classify_primary_intent_rules",
    "_extract_subject_assertion",
    "_is_intra_dataset_cell_comparison",
    "_parse_wall_time_expression",
    "_resolve_event_reference",
    "_shift_hms",
]
