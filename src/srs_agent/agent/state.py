"""LangGraph 状态契约与确定性保结构 Reducers（v6.2）。

检查点零膨胀铁律（Zero-Bloat Checkpoint Rule）：
SqliteSaver 在每个 Superstep 完成后序列化 AgentGraphState。状态图中严禁存入完整 ToolArtifact
（含大体积 summary_dict / sample_rows）或 ChartSpec 序列点阵，仅存放轻量指针 ArtifactRef
与 SessionWorkingMemory 结构快照；Node 4 / Node 5 按需经 ToolRuntime.load_artifact(artifact_id) 加载。
"""

from __future__ import annotations

from typing import Annotated, Any, Literal, TypedDict

from pydantic import BaseModel, Field

from ..schemas import (
    ArtifactRef,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
)
from .gate import CyclicGateOutcome

GateOutcome = CyclicGateOutcome


class PlannedToolCall(BaseModel):
    """harness_planner 派发的单步工具调用指令（严格限定在 Layer 2 的 6+1/8 正交原子工具集内）。"""

    call_id: str
    tool_name: Literal[
        "inspect_schema",
        "compute_stats",
        "analyze_series",
        "render_chart",
        "explain_result",
        "run_safe_sql",
        "search_knowledge",
        "joint_ambr_analysis",
    ]
    op: str = ""
    dataset_ids: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)
    drill_level: DrillLevel = DrillLevel.CELL
    scope_override: ScopeFilter | None = None
    extra_params: dict[str, Any] = Field(default_factory=dict)
    expected_evidence: EvidenceType
    rationale: str = ""


class PlannerDecision(BaseModel):
    """Node 2 harness_planner 的五态结构化调度决策（与三档复用矩阵及实时 SSE 严格对齐）。"""

    mode: Literal[
        "REUSE_ONLY",       # Tier 0: 0-DuckDB 跨轮产物直接复用（直通 closure_gate）
        "DELTA_QUERY",      # Tier 1: 复用既有锚点主产物 + 派发 1~2 个窄窗增量补证工具
        "DISPATCH_TOOLS",   # Tier 2: 常规 Playbook / 自适应工具派发
        "REQUEST_HITL",     # 触发 LangGraph 原生 interrupt() 挂起请求用户澄清
        "FINISH",           # 本轮工具采集已齐备，进入 closure_gate 验收
    ]
    reused_artifact_ids: list[str] = Field(default_factory=list)
    tool_calls: list[PlannedToolCall] = Field(default_factory=list)
    hitl_prompt: str | None = None
    hitl_options: list[dict[str, str]] = Field(default_factory=list)
    reasoning_brief: str = ""
    ui_step_label: str = ""


class VerifierDiagnostic(BaseModel):
    """verifier.py 生成的细粒度可修复错误诊断项（直接注入 Node 5 Verify-Repair 自修复 Prompt）。"""

    target_field: Literal["report_markdown", "chat_summary", "claims"] = "report_markdown"
    error_kind: Literal[
        "UNDEFINED_CLAIM_TAG",
        "UNVERIFIED_BARE_NUMBER",
        "CLAIM_VALUE_OR_SIGN_MISMATCH",
        "PARTIAL_COVERAGE_RATIO_BAN",
        "FORBIDDEN_ARABIC_SECTION_NUMBER",
        "CHAT_SUMMARY_CONSTRAINT_VIOLATION",
    ] = "UNVERIFIED_BARE_NUMBER"
    offending_token: str = ""
    context_snippet: str = ""
    candidate_claims: list[str] = Field(default_factory=list)
    fix_instruction: str = ""


# ---------------- Structure-Preserving Reducers ----------------


def fold_and_append_messages(
    existing: list[dict[str, Any]] | None,
    new_items: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """保结构消息追加与原地折叠 Reducer：
    1. 严禁删减或拆散 assistant(tool_calls) 与对应 tool(tool_call_id) 消息配对，根绝 vLLM/SGLang HTTP 400；
    2. 自动将早于最近 keep_recent=2 个工具步的 ToolMessage.content 压缩为单行指针摘要。
    """
    merged = list(existing or []) + list(new_items or [])
    tool_indices = [i for i, m in enumerate(merged) if m.get("role") == "tool"]
    keep_recent = 2
    to_fold = set(tool_indices[:-keep_recent]) if len(tool_indices) > keep_recent else set()
    out: list[dict[str, Any]] = []
    for idx, msg in enumerate(merged):
        cp = dict(msg)
        if idx in to_fold and not str(cp.get("content", "")).startswith("[已落盘折叠"):
            cp["content"] = (
                f"[已落盘折叠 artifact_id={cp.get('artifact_id', 'unknown')}, "
                f"evidence_type={cp.get('evidence_type', '')}, "
                f"highlights={str(cp.get('highlights', ''))[:140]}]"
            )
        out.append(cp)
    return out


def upsert_artifact_refs(
    existing: list[ArtifactRef | dict[str, Any]] | None,
    new_refs: list[ArtifactRef | dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """按 artifact_id 保序去重合并轻量产物指针（统一以 JSON 原生 dict 落盘至检查点，兼容 dict 或 ArtifactRef 输入）。"""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in list(existing or []) + list(new_refs or []):
        ref = raw if isinstance(raw, ArtifactRef) else ArtifactRef.model_validate(raw)
        if ref.artifact_id not in seen:
            seen.add(ref.artifact_id)
            out.append(ref.model_dump(mode="json"))
    return out


def merge_dedup_ledger(
    existing: dict[str, int] | None,
    updates: dict[str, int] | None,
) -> dict[str, int]:
    """合并 zoom_invariant_semantic_fp -> window_slots 判重账本（支持跨 interrupt() 持久化）。"""
    merged = {str.__str__(k) if isinstance(k, str) else str(k): int(v) for k, v in (existing or {}).items()}
    if updates:
        for k, v in updates.items():
            merged[str.__str__(k) if isinstance(k, str) else str(k)] = int(v)
    return merged


def merge_dedup_bounds_ledger(
    existing: dict[str, list[list[Any]]] | None,
    updates: dict[str, list[list[Any]]] | None,
) -> dict[str, list[list[Any]]]:
    """合并 zoom_invariant_semantic_fp -> [[axis, lo, hi, window_slots], ...] 时间区间判重账本。"""
    merged: dict[str, list[list[Any]]] = {
        (str.__str__(k) if isinstance(k, str) else str(k)): [list(item) for item in (v or [])]
        for k, v in (existing or {}).items()
    }
    if updates:
        for k, v in updates.items():
            merged[str.__str__(k) if isinstance(k, str) else str(k)] = [list(item) for item in (v or [])]
    return merged


# ---------------- LangGraph 主状态契约 ----------------


class AgentGraphState(TypedDict, total=False):
    # 1. 请求与会话身份锚点
    trace_id: str
    session_id: str
    analysis_id: str
    parent_analysis_id: str | None
    question: str
    started_at_monotonic: float

    # 2. 挂载快照与防漂移哈希
    mounts: list[dict[str, Any]]
    datasets: list[dict[str, Any]]
    known_cells: list[str]
    mount_config_hash: str
    scope: dict[str, Any]
    scope_override: dict[str, Any] | None
    budget: dict[str, Any]

    # 3. 四层工作记忆快照与意图路由契约
    working_memory: dict[str, Any]
    linked_plans: list[dict[str, Any]]
    plan_action: str
    interpretation: dict[str, Any]
    parsed_intent: dict[str, Any]
    goals: list[dict[str, Any]]
    fast_terminal_mode: Literal["NONE", "SESSION_CONTROL", "OOS_REFUSAL"]
    upserted_facts_in_turn: list[dict[str, Any]]
    superseded_fact_ids_in_turn: list[str]

    # 4. Harness 规划与工具轨迹（绑定确定性 Reducers）
    messages: Annotated[list[dict[str, Any]], fold_and_append_messages]
    assembled_context: dict[str, Any]
    planner_decision: dict[str, Any]
    planner_rounds: int
    hitl_resumed: bool
    turn_artifacts: Annotated[list[dict[str, Any]], upsert_artifact_refs]
    reused_artifact_ids: list[str]
    dedup_ledger: Annotated[dict[str, int], merge_dedup_ledger]
    dedup_bounds_ledger: Annotated[dict[str, list[list[Any]]], merge_dedup_bounds_ledger]
    detected_changepoints: list[dict[str, Any]]
    need_spf_off_bar: bool
    causal_chart_artifact_id: str | None

    # 5. 预算、门禁与因果追踪计数器
    steps_taken: int
    stalled_rounds: int
    gate_loopbacks: int
    cache_hits: int
    llm_calls_count: int
    llm_tokens_in: int
    llm_tokens_out: int
    prompt_cache_hit_tokens: int
    causal_context: dict[str, Any]
    gate_outcome: dict[str, Any]
    is_frozen: bool

    # 6. 双层合成与零幻觉自修复状态
    draft_report_template: str | None
    draft_chat_summary_template: str | None
    repair_attempts: int
    verifier_diagnostics: list[dict[str, Any]]
    final_report: dict[str, Any] | None
    turn_status: Literal[
        "RUNNING",
        "WAITING_HITL",
        "COMPLETED",
        "COMPLETED_FACT_ONLY",
        "PARTIAL_BUDGET",
    ]

    # 7. BesaMaster v7.0-Lean 统一单环 CodeAgent 状态（100% 纯 JSON 原生类型，严守 STRICT_MSGPACK）
    effort_tier: str
    explicit_shortcut: str | None
    execution_track: Literal["v70_codeagent", "v62_legacy"]
    has_ab_arms: bool
    ab_arm_dataset_ids: dict[str, str]
    user_restricted_single_arm: bool
    preparsed_hints: dict[str, Any]
    investigator_messages: list[dict[str, Any]]
    investigator_steps: int
    consecutive_sql_errors: dict[str, int]
    audit_events: list[dict[str, Any]]
    queried_dataset_ids: list[str]
    conclusion_proposal: dict[str, Any] | None
    critic_loopbacks: int
    critic_feedback: str | None
    next_mining_leads: list[dict[str, str]]


def default_v70_state_fields(
    *,
    effort_tier: str = "STANDARD",
    explicit_shortcut: str | None = None,
    execution_track: Literal["v70_codeagent", "v62_legacy"] = "v62_legacy",
) -> dict[str, Any]:
    """返回纯 JSON 原生的 v7.0-Lean 初始状态字段字典（供 graph.py 构造 initial_state 与回退状态复用）。"""
    norm_tier = str(effort_tier or "STANDARD").strip().upper()
    if norm_tier not in ("STANDARD", "DEEP_DIVE"):
        norm_tier = "STANDARD"
    return {
        "prompt_cache_hit_tokens": 0,
        "effort_tier": norm_tier,
        "explicit_shortcut": str(explicit_shortcut) if explicit_shortcut else None,
        "execution_track": execution_track,
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "user_restricted_single_arm": False,
        "preparsed_hints": {},
        "investigator_messages": [],
        "investigator_steps": 0,
        "consecutive_sql_errors": {},
        "audit_events": [],
        "queried_dataset_ids": [],
        "conclusion_proposal": None,
        "critic_loopbacks": 0,
        "critic_feedback": None,
        "next_mining_leads": [],
    }
