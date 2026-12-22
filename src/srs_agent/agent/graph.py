"""五节点 LangGraph StateGraph 编排引擎、SqliteSaver 检查点容错与防漂移 HITL 恢复门面（v6.2）。

拓扑：
START -> interpret_and_update_plan -> harness_planner <-> execute_tools (Loop 1)
                                          |                  ^
                                          v                  | (Loop 2: LOOPBACK_TO_PLANNER)
                                     closure_gate -----------+
                                          |
                                          v
                                synthesize_and_verify <-> synthesize_and_verify (Loop 3: max_repairs=2) -> END

保持 `SRSOrchestrator`、`fold_old_tool_messages` 与 `evaluate_causal_hypotheses` 100% 向后兼容。
"""

from __future__ import annotations

from collections.abc import Callable
import contextlib
from pathlib import Path
import sqlite3
import time
from typing import Any
import uuid

from langgraph.checkpoint.memory import MemorySaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command

from ..cancel import CancellationToken, OperationCancelledError
from ..knowledge.causal_graph import evaluate_causal_hypotheses
from ..knowledge.playbook import PlaybookLibrary
from ..knowledge.skills import SkillRegistry
from ..llm.client import InternalLLMClient
from ..logging_ctx import (
    bind_log_context,
    get_turn_llm_usage,
    get_turn_prompt_cache_hit_tokens,
    mask_sensitive_text,
    start_turn_llm_usage_scope,
)
from ..reporting.renderer import render_final_report_markdown
from ..schemas import (
    ArtifactRef,
    BudgetConfig,
    DrillLevel,
    FinalReport,
    IntentParseResult,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
    compute_scope_hash,
)
from ..tools.registry import ToolRuntime
from . import harness_nodes as _nodes
from .harness_nodes import (
    EventCallback,
    ReasoningContentBuffer,
    bind_turn_event_callback,
    emit_turn_event,
    get_active_reasoning_buffer,
    is_v70_codeagent_enabled,
    reset_turn_event_callback,
    resolve_target_dataset_ids,
    turn_reasoning_buffer_scope,
)
from .memory import finalize_plan_after_turn
from .state import (
    AgentGraphState,
    PlannerDecision,
    default_v70_state_fields,
    fold_and_append_messages,
)
from .synthesizer import _filter_empty_placeholder_charts

_ALLOWED_MSGPACK_MODULES: list[tuple[str, str]] = [
    ("srs_agent.schemas", cls_name)
    for cls_name in (
        "ArtifactRef",
        "EvidenceType",
        "DrillLevel",
        "PrimaryIntent",
        "InvestigationStage",
        "PlanAction",
        "FactCategory",
        "HypothesisStatus",
        "ComputeStatsOp",
        "AnalyzeSeriesOp",
        "ChartType",
        "DataLevel",
        "EffortTier",
        "ConclusionKind",
        "PremiseVerdict",
        "ConclusionProposal",
        "ClaimableMetric",
        "VerifiedClaim",
        "TurnMetrics",
        "ContrastAnchor",
        "CohortRecipe",
        "HypothesisLedger",
    )
]


def fold_old_tool_messages(
    messages: list[dict[str, Any]],
    keep_recent: int = 2,
) -> list[dict[str, Any]]:
    """保结构消息折叠（100% 兼容 v6.1 单测导入）：仅折叠早于最近 keep_recent 轮的 ToolMessage.content，不删减 tool_call_id 配对。"""
    if keep_recent == 2:
        return fold_and_append_messages(messages, None)
    tool_indices = [i for i, m in enumerate(messages) if m.get("role") == "tool"]
    to_fold = set(tool_indices[:-keep_recent]) if len(tool_indices) > keep_recent else set()
    out: list[dict[str, Any]] = []
    for i, m in enumerate(messages):
        cp = dict(m)
        if i in to_fold and not str(cp.get("content", "")).startswith("[已落盘折叠"):
            cp["content"] = (
                f"[已落盘折叠 artifact_id={m.get('artifact_id', 'unknown')}, "
                f"highlights={str(m.get('highlights', ''))[:120]}]"
            )
        out.append(cp)
    return out


def _strip_reasoning_for_serde(obj: Any) -> Any:
    """Recursively strip any `reasoning_content` key before LangGraph checkpoint serialization,
    preserving exact container types / NamedTuples for `LANGGRAPH_STRICT_MSGPACK=true` (0 B stderr).
    """
    if isinstance(obj, dict):
        if "reasoning_content" in obj or any(
            isinstance(v, (dict, list, tuple)) or hasattr(v, "additional_kwargs")
            for v in obj.values()
        ):
            return {
                k: _strip_reasoning_for_serde(v)
                for k, v in obj.items()
                if k != "reasoning_content"
            }
        return obj
    if isinstance(obj, list):
        if any(
            isinstance(it, (dict, list, tuple)) or hasattr(it, "additional_kwargs")
            for it in obj
        ):
            return [_strip_reasoning_for_serde(it) for it in obj]
        return obj
    if type(obj) is tuple:
        if any(
            isinstance(it, (dict, list, tuple)) or hasattr(it, "additional_kwargs")
            for it in obj
        ):
            return tuple(_strip_reasoning_for_serde(it) for it in obj)
        return obj
    ak = getattr(obj, "additional_kwargs", None)
    if isinstance(ak, dict) and "reasoning_content" in ak and callable(getattr(obj, "model_copy", None)):
        clean_ak = {k: _strip_reasoning_for_serde(v) for k, v in ak.items() if k != "reasoning_content"}
        return obj.model_copy(update={"additional_kwargs": clean_ak})
    return obj


class _ZeroReasoningJsonPlusSerializer(JsonPlusSerializer):
    """Defense-in-depth serializer guaranteeing 0 B `reasoning_content` ever reaches SQLite checkpoints."""

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        return super().dumps_typed(_strip_reasoning_for_serde(obj))


def _create_checkpointer(
    checkpoint_db_path: Path,
) -> tuple[Any, sqlite3.Connection | None]:
    """优先启用 WAL + INCREMENTAL auto_vacuum + secure_delete 模式 SqliteSaver (langgraph_checkpoints.sqlite)；受限环境优雅降级至 MemorySaver。"""
    serde = _ZeroReasoningJsonPlusSerializer(allowed_msgpack_modules=_ALLOWED_MSGPACK_MODULES)
    try:
        from langgraph.checkpoint.sqlite import SqliteSaver

        checkpoint_db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(checkpoint_db_path),
            check_same_thread=False,
            timeout=30.0,
        )
        # ROB-02 & Gate D: 对新建检查点库开启 INCREMENTAL auto_vacuum 与 secure_delete，
        # 配合轮末裁剪即时覆写并回收已删除中间 superstep 的空闲页（确保 reasoning_content 残留 == 0 B）
        with contextlib.suppress(Exception):
            has_tables = bool(
                conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()
            )
            if not has_tables:
                conn.execute("PRAGMA auto_vacuum=INCREMENTAL;")
        with contextlib.suppress(Exception):
            conn.execute("PRAGMA secure_delete=ON;")
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        saver = SqliteSaver(conn, serde=serde)
        saver.setup()
        return saver, conn
    except Exception:
        return MemorySaver(serde=serde), None


def prune_session_checkpoints(
    conn: sqlite3.Connection | None,
    *,
    session_id: str,
    completed_thread_id: str | None = None,
    protected_thread_ids: set[str] | None = None,
    keep_recent_completed: int = 3,
    lock: Any | None = None,
    drop_entire_thread: bool = False,
) -> dict[str, int]:
    """ROB-02 & Breakpoint 4 检查点容量与零落盘治理：
    1. 对刚完结的 `completed_thread_id`：
       - `drop_entire_thread=True`（FAILED / CANCELLED 非可恢复中止轮次）：彻底删除该 `thread_id` 的全部 checkpoints
         （含 `latest_cid`）与 writes 并执行 `PRAGMA incremental_vacuum`；
       - `drop_entire_thread=False`（正常终态轮次）：仅保留最新终态 checkpoint，删除中间 superstep 与 writes；
    2. 对同一 `session_id` 下除 `WAITING_HITL` 保护线程外的所有已完结线程，按时间滑动窗口仅保留最近 `keep_recent_completed` 轮；
    3. 触发 `PRAGMA incremental_vacuum` 与 `PRAGMA wal_checkpoint(TRUNCATE)` 即时归还磁盘空间。
    """
    stats = {"pruned_supersteps": 0, "pruned_writes": 0, "pruned_old_threads": 0}
    if conn is None or not session_id:
        return stats
    protected = set(protected_thread_ids or ())
    guard = lock if lock is not None else contextlib.nullcontext()
    with contextlib.suppress(Exception):
        with guard:
            # 1) 压缩或彻底清除当前已终结线程
            if completed_thread_id and completed_thread_id not in protected:
                if drop_entire_thread:
                    cur1 = conn.execute(
                        "DELETE FROM checkpoints WHERE thread_id = ?",
                        (completed_thread_id,),
                    )
                    stats["pruned_supersteps"] += max(0, int(cur1.rowcount or 0))
                else:
                    row_latest = conn.execute(
                        "SELECT MAX(checkpoint_id) FROM checkpoints WHERE thread_id = ?",
                        (completed_thread_id,),
                    ).fetchone()
                    latest_cid = row_latest[0] if row_latest else None
                    if latest_cid is not None:
                        cur1 = conn.execute(
                            "DELETE FROM checkpoints WHERE thread_id = ? AND checkpoint_id != ?",
                            (completed_thread_id, latest_cid),
                        )
                        stats["pruned_supersteps"] += max(0, int(cur1.rowcount or 0))
                cur_w = conn.execute(
                    "DELETE FROM writes WHERE thread_id = ?",
                    (completed_thread_id,),
                )
                stats["pruned_writes"] += max(0, int(cur_w.rowcount or 0))

            # 2) 按会话滑动窗口淘汰更早期的已完结线程（严禁触碰任何 WAITING_HITL 保护线程）
            prefix = f"{session_id}:%"
            rows = conn.execute(
                """
                SELECT thread_id, MAX(checkpoint_id) AS latest_cid
                FROM checkpoints
                WHERE thread_id LIKE ?
                GROUP BY thread_id
                ORDER BY latest_cid DESC
                """,
                (prefix,),
            ).fetchall()
            completed_threads = [str(r[0]) for r in rows if str(r[0]) not in protected]
            to_drop = completed_threads[max(1, int(keep_recent_completed)) :]
            for tid in to_drop:
                conn.execute("DELETE FROM checkpoints WHERE thread_id = ?", (tid,))
                conn.execute("DELETE FROM writes WHERE thread_id = ?", (tid,))
                stats["pruned_old_threads"] += 1

            conn.commit()
            if (
                stats["pruned_supersteps"] > 0
                or stats["pruned_writes"] > 0
                or stats["pruned_old_threads"] > 0
                or drop_entire_thread
            ):
                # 必须显式消费游标并在无活跃事务下执行，SQLite 才会即时归还 freelist 空闲页并截断 WAL 文件
                av_row = conn.execute("PRAGMA auto_vacuum;").fetchone()
                av_mode = int(av_row[0]) if av_row and av_row[0] is not None else 0
                if av_mode == 2:
                    conn.execute("PRAGMA incremental_vacuum;").fetchall()
                    conn.commit()
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE);").fetchall()
    return stats


def build_srs_state_graph(
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    checkpoint_db_path: Path,
    *,
    playbooks: PlaybookLibrary | None = None,
    planner_hook: Callable[[dict[str, Any]], PlannerDecision | None] | None = None,
    node_fns: Any = _nodes,
) -> tuple[Any, sqlite3.Connection | None]:
    """构建编译期绑定的双轨有状态环图（v7.0-Lean 统一单环 + v6.2 确定性旧轨，按能力门禁自动分流）。"""
    pbs = playbooks or PlaybookLibrary(rt.settings.knowledge_dir)
    skill_registry = SkillRegistry(rt.settings.knowledge_dir)
    checkpointer, conn = _create_checkpointer(checkpoint_db_path)

    v70_intake_fn = getattr(node_fns, "v70_intake_node", _nodes.v70_intake_node)
    v70_investigator_fn = getattr(node_fns, "v70_investigator_node", _nodes.v70_investigator_node)
    v70_executor_fn = getattr(node_fns, "v70_tool_executor_node", _nodes.v70_tool_executor_node)
    v70_critic_fn = getattr(node_fns, "v70_critic_gate_node", _nodes.v70_critic_gate_node)
    v70_synth_fn = getattr(node_fns, "v70_synthesizer_node", _nodes.v70_synthesizer_node)

    route_v70_intake = getattr(node_fns, "route_after_v70_intake", _nodes.route_after_v70_intake)
    route_v70_inv = getattr(node_fns, "route_after_v70_investigator", _nodes.route_after_v70_investigator)
    route_v70_exec = getattr(node_fns, "route_after_v70_tool_executor", _nodes.route_after_v70_tool_executor)
    route_v70_critic = getattr(node_fns, "route_after_v70_critic_gate", _nodes.route_after_v70_critic_gate)

    def _route_entry(state: AgentGraphState) -> str:
        explicit_track = state.get("execution_track")
        if explicit_track == "v62_legacy":
            return "interpret_and_update_plan"
        if is_v70_codeagent_enabled(llm_client, rt.settings):
            return "v70_intake"
        return "interpret_and_update_plan"

    builder = StateGraph(AgentGraphState)

    # 1. Legacy v6.2 five-node track (100% preserved for offline / playbook_only / chat_json-only mocks)
    builder.add_node(
        "interpret_and_update_plan",
        lambda s: node_fns.interpret_and_update_plan_node(s, rt, llm_client, pbs),
    )
    builder.add_node(
        "harness_planner",
        lambda s: node_fns.harness_planner_node(s, rt, llm_client, pbs, planner_hook),
    )
    builder.add_node(
        "execute_tools",
        lambda s: node_fns.execute_tools_node(s, rt),
    )
    builder.add_node(
        "closure_gate",
        lambda s: node_fns.closure_gate_node(s, rt),
    )
    builder.add_node(
        "synthesize_and_verify",
        lambda s: node_fns.synthesize_and_verify_node(s, rt, llm_client),
    )

    # 2. BesaMaster v7.0-Lean unified single-loop CodeAgent track
    builder.add_node(
        "v70_intake",
        lambda s: v70_intake_fn(s, rt, llm_client, pbs),
    )
    builder.add_node(
        "v70_investigator",
        lambda s: v70_investigator_fn(s, rt, llm_client, skill_registry),
    )
    builder.add_node(
        "v70_tool_executor",
        lambda s: v70_executor_fn(s, rt, skill_registry),
    )
    builder.add_node(
        "v70_critic_gate",
        lambda s: v70_critic_fn(s, rt, llm_client),
    )
    builder.add_node(
        "v70_synthesizer",
        lambda s: v70_synth_fn(s, rt, llm_client),
    )

    # Entry capability gate
    builder.add_conditional_edges(
        START,
        _route_entry,
        {
            "v70_intake": "v70_intake",
            "interpret_and_update_plan": "interpret_and_update_plan",
        },
    )

    # Legacy v6.2 edges
    builder.add_conditional_edges(
        "interpret_and_update_plan",
        node_fns.route_after_interpret,
        {
            "harness_planner": "harness_planner",
            "synthesize_and_verify": "synthesize_and_verify",
        },
    )
    builder.add_conditional_edges(
        "harness_planner",
        node_fns.route_after_planner,
        {
            "execute_tools": "execute_tools",
            "closure_gate": "closure_gate",
        },
    )
    builder.add_edge("execute_tools", "harness_planner")
    builder.add_conditional_edges(
        "closure_gate",
        node_fns.route_after_closure_gate,
        {
            "harness_planner": "harness_planner",
            "synthesize_and_verify": "synthesize_and_verify",
        },
    )
    builder.add_conditional_edges(
        "synthesize_and_verify",
        node_fns.route_after_verify,
        {
            "repair_loop": "synthesize_and_verify",
            "end": END,
        },
    )

    # v7.0-Lean single-loop edges
    builder.add_conditional_edges(
        "v70_intake",
        route_v70_intake,
        {
            "v70_investigator": "v70_investigator",
            "v70_tool_executor": "v70_tool_executor",
            "v70_synthesizer": "v70_synthesizer",
        },
    )
    builder.add_conditional_edges(
        "v70_investigator",
        route_v70_inv,
        {
            "v70_tool_executor": "v70_tool_executor",
            "v70_critic_gate": "v70_critic_gate",
        },
    )
    builder.add_conditional_edges(
        "v70_tool_executor",
        route_v70_exec,
        {
            "v70_investigator": "v70_investigator",
            "v70_synthesizer": "v70_synthesizer",
            "__end__": END,
        },
    )
    builder.add_conditional_edges(
        "v70_critic_gate",
        route_v70_critic,
        {
            "v70_investigator": "v70_investigator",
            "v70_synthesizer": "v70_synthesizer",
        },
    )
    builder.add_edge("v70_synthesizer", END)

    return builder.compile(checkpointer=checkpointer), conn


def resume_hitl_turn_safely(
    compiled_graph: Any,
    rt: ToolRuntime,
    *,
    analysis_id: str,
    user_choice: str = "",
    slot_range: tuple[int, int] | None = None,
    rb_range: tuple[int, int] | None = None,
    selected_dataset_ids: list[str] | None = None,
    cancel_token: CancellationToken | None = None,
    event_callback: EventCallback | None = None,
    format_response_fn: Callable[[dict[str, Any], float], dict[str, Any]] | None = None,
    budget: BudgetConfig | None = None,
) -> dict[str, Any]:
    """恢复 LangGraph interrupt() 挂起轮次：强制校验 mount_config_hash、刷新 SessionWorkingMemory 并绑定 CancellationToken。"""
    turn = rt.db.get_turn(analysis_id)
    if turn is None:
        raise ValueError(f"轮次不存在: {analysis_id}")
    sess = rt.db.get_session(turn["session_id"])
    if sess is None:
        raise ValueError(f"会话不存在: {turn['session_id']}")

    cur_hash = compute_mount_config_hash(sess.mounted_datasets)
    saved_hash = turn.get("mount_config_hash") or ""
    if saved_hash and cur_hash != saved_hash:
        rt.logger.emit(
            "agent_trace",
            "mount_drift_blocked",
            {
                "analysis_id": analysis_id,
                "saved_hash": saved_hash,
                "current_hash": cur_hash,
            },
        )
        return {
            "status": "MOUNT_DRIFT_DETECTED",
            "analysis_id": analysis_id,
            "message": "挂起期间当前会话的参算数据集或 role_arm 配置已变更，为保证结果一致性已拦截旧检查点恢复，请基于最新配置发起新轮次。",
            "saved_mount_hash": saved_hash,
            "current_mount_hash": cur_hash,
        }

    if user_choice == "cancel":
        rt.db.save_turn(
            analysis_id=analysis_id,
            session_id=sess.session_id,
            parent_analysis_id=turn.get("parent_analysis_id"),
            question=turn["question"],
            parsed_intent=turn["parsed_intent"],
            status="CANCELLED",
            stop_reason="USER_CANCELLED",
            mount_config_hash=cur_hash,
        )
        return {"status": "CANCELLED", "analysis_id": analysis_id}

    t0 = time.perf_counter()
    latest_memory = rt.db.load_session_working_memory(sess.session_id)
    config: dict[str, Any] = {
        "configurable": {"thread_id": f"{sess.session_id}:{analysis_id}"},
        "recursion_limit": 64,
    }
    resume_payload = {
        "user_choice": user_choice,
        "slot_range": list(slot_range) if slot_range is not None else None,
        "rb_range": list(rb_range) if rb_range is not None else None,
        "selected_dataset_ids": selected_dataset_ids,
        "refreshed_mounts": [m.model_dump(mode="json") for m in sess.mounted_datasets],
        "refreshed_working_memory": latest_memory.model_dump(mode="json"),
        "resumed_at_monotonic": t0,
        "hitl_user_boundary": True,
    }

    tok = cancel_token or CancellationToken()
    cb_token = bind_turn_event_callback(event_callback)
    try:
        with tok.activate(), start_turn_llm_usage_scope(), rt.turn_cache_hit_scope(), turn_reasoning_buffer_scope():
            tok.check()
            has_live_ckpt = False
            try:
                snap = compiled_graph.get_state(config)
                has_live_ckpt = bool(snap and getattr(snap, "next", None))
            except Exception:
                has_live_ckpt = False

            if has_live_ckpt:
                final_state = compiled_graph.invoke(Command(resume=resume_payload), config=config)
            else:
                # 优雅兼容无 SqliteSaver 检查点的历史存量 WAITING_HITL 行恢复
                cp = turn.get("checkpoint") or {}
                ov_dict = dict(cp.get("scope") or {})
                if slot_range is not None:
                    ov_dict["slot_range"] = list(slot_range)
                if rb_range is not None:
                    ov_dict["rb_range"] = list(rb_range)
                fallback_init: AgentGraphState = {
                    "trace_id": str(cp.get("trace_id") or uuid.uuid4().hex[:12]),
                    "session_id": sess.session_id,
                    "analysis_id": analysis_id,
                    "parent_analysis_id": turn.get("parent_analysis_id"),
                    "question": str(turn["question"]),
                    "started_at_monotonic": t0,
                    "scope_override": ov_dict or None,
                    "budget": (budget or BudgetConfig()).model_dump(mode="json"),
                    "hitl_resumed": True,
                }
                final_state = compiled_graph.invoke(fallback_init, config=config)
    finally:
        reset_turn_event_callback(cb_token)

    return format_response_fn(dict(final_state), t0) if format_response_fn else dict(final_state)


class SRSOrchestrator:
    """五节点 LangGraph 有状态环图编排器（保持 v6.1 同步门面 100% 兼容，内置流式回调、全状态落库与防漂移 HITL）。"""

    def __init__(
        self,
        runtime: ToolRuntime,
        llm_client: InternalLLMClient | None = None,
        *,
        budget: BudgetConfig | None = None,
        planner_hook: Callable[[dict[str, Any]], PlannerDecision | None] | None = None,
    ) -> None:
        self.rt = runtime
        self.playbooks = PlaybookLibrary(runtime.settings.knowledge_dir)
        self.llm = llm_client or InternalLLMClient(runtime.settings)
        self.budget = budget or BudgetConfig()
        self.planner_hook = planner_hook
        self.compiled_graph, self._ckpt_conn = build_srs_state_graph(
            self.rt,
            self.llm,
            self.rt.settings.checkpoint_sqlite_path,
            playbooks=self.playbooks,
            planner_hook=self.planner_hook,
        )

    def close(self) -> None:
        if self._ckpt_conn is not None:
            with contextlib.suppress(Exception):
                self._ckpt_conn.close()
            self._ckpt_conn = None

    def __del__(self) -> None:
        self.close()

    def run_turn(
        self,
        *,
        session_id: str,
        question: str,
        scope_override: ScopeFilter | None = None,
        parent_analysis_id: str | None = None,
        analysis_id: str | None = None,
        cancel_token: CancellationToken | None = None,
        event_callback: EventCallback | None = None,
        effort_tier: str | None = None,
        explicit_shortcut: str | None = None,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        sess = self.rt.db.get_session(session_id)
        if sess is None:
            raise ValueError(f"会话不存在: {session_id}")

        trace_id = uuid.uuid4().hex[:12]
        eff_analysis_id = analysis_id or f"ana_{uuid.uuid4().hex[:10]}"
        mounts = sess.mounted_datasets
        enabled_ids = [m.dataset_id for m in mounts if m.enabled]
        mount_hash = compute_mount_config_hash(mounts)

        pre_mem = self.rt.db.load_session_working_memory(session_id)
        eff_parent_id = parent_analysis_id or pre_mem.last_valid_turn_id

        eff_effort_tier = str(
            effort_tier or getattr(self.rt.settings, "default_effort_tier", "STANDARD") or "STANDARD"
        ).strip().upper()
        if eff_effort_tier not in ("STANDARD", "DEEP_DIVE"):
            eff_effort_tier = "STANDARD"
        exec_track = (
            "v70_codeagent"
            if is_v70_codeagent_enabled(self.llm, self.rt.settings)
            else "v62_legacy"
        )

        bind_log_context(
            trace_id=trace_id,
            session_id=session_id,
            turn_id=eff_analysis_id,
            dataset_ids=enabled_ids,
            node_name="turn_start",
            step_no=0,
        )

        # L4-G1 闭环：分配 analysis_id 后毫秒级前置写库 status='RUNNING'
        self.rt.db.save_turn(
            analysis_id=eff_analysis_id,
            session_id=session_id,
            parent_analysis_id=eff_parent_id,
            question=question,
            parsed_intent={},
            status="RUNNING",
            mount_config_hash=mount_hash,
            plan_id=pre_mem.active_plan.plan_id if pre_mem.active_plan else None,
            effort_tier=eff_effort_tier,
        )

        config: dict[str, Any] = {
            "configurable": {"thread_id": f"{session_id}:{eff_analysis_id}"},
            "recursion_limit": 64,
        }
        v70_init = default_v70_state_fields(
            effort_tier=eff_effort_tier,
            explicit_shortcut=explicit_shortcut,
            execution_track=exec_track,  # type: ignore[arg-type]
        )
        initial_state: AgentGraphState = {
            "trace_id": trace_id,
            "session_id": session_id,
            "analysis_id": eff_analysis_id,
            "parent_analysis_id": eff_parent_id,
            "question": question,
            "started_at_monotonic": t0,
            "scope_override": scope_override.model_dump(mode="json", exclude_defaults=True) if scope_override else None,
            "budget": self.budget.model_dump(mode="json"),
            "hitl_resumed": False,
            **v70_init,  # type: ignore[typeddict-item]
        }

        tok = cancel_token or CancellationToken()
        cb_token = bind_turn_event_callback(event_callback)
        try:
            with tok.activate(), start_turn_llm_usage_scope(), self.rt.turn_cache_hit_scope(), turn_reasoning_buffer_scope():
                tok.check()
                final_state = dict(self.compiled_graph.invoke(initial_state, config=config))

                # Native LangGraph HITL interrupt() 冻结返回（不变量 I5：绝不提交草稿态工作记忆）
                if final_state.get("__interrupt__"):
                    intr_list = final_state["__interrupt__"]
                    intr_val = getattr(intr_list[0], "value", intr_list[0]) if intr_list else {}
                    cp_dict = intr_val if isinstance(intr_val, dict) else {}
                    hitl_out: dict[str, Any] = {
                        "status": "WAITING_HITL",
                        "analysis_id": eff_analysis_id,
                        "intent": cp_dict.get("intent") or final_state.get("parsed_intent") or {},
                        "hitl_prompt": cp_dict.get("hitl_prompt") or "请确认待分析的目标数据集与分析口径。",
                        "options": cp_dict.get("options") or [],
                    }
                    if cp_dict.get("reason"):
                        hitl_out["reason"] = str(cp_dict["reason"])
                    if cp_dict.get("missing_slot"):
                        hitl_out["missing_slot"] = str(cp_dict["missing_slot"])
                    if cp_dict.get("source_tool") == "request_clarification":
                        hitl_out["clarification"] = {
                            "question": hitl_out["hitl_prompt"],
                            "options": list(cp_dict.get("raw_options") or []),
                            "reason": str(cp_dict.get("reason") or ""),
                            "missing_slot": str(cp_dict.get("missing_slot") or ""),
                        }
                    return hitl_out

                if str(final_state.get("turn_status") or "") == "WAITING_HITL":
                    asm_h = final_state.get("assembled_context") if isinstance(final_state.get("assembled_context"), dict) else {}
                    pdec_h = final_state.get("planner_decision") if isinstance(final_state.get("planner_decision"), dict) else {}
                    cp_dict = asm_h.get("hitl_clarification") or pdec_h.get("clarification") or {}
                    if not isinstance(cp_dict, dict):
                        cp_dict = {}
                    return {
                        "status": "WAITING_HITL",
                        "analysis_id": eff_analysis_id,
                        "intent": cp_dict.get("intent") or final_state.get("parsed_intent") or {},
                        "hitl_prompt": cp_dict.get("hitl_prompt") or "请确认待分析的目标数据集与分析口径。",
                        "options": cp_dict.get("options") or [],
                        "reason": str(cp_dict.get("reason") or ""),
                        "missing_slot": str(cp_dict.get("missing_slot") or ""),
                        "clarification": {
                            "question": str(cp_dict.get("hitl_prompt") or ""),
                            "options": list(cp_dict.get("raw_options") or []),
                            "reason": str(cp_dict.get("reason") or ""),
                            "missing_slot": str(cp_dict.get("missing_slot") or ""),
                        },
                    }

                return self._finalize_and_persist_turn(final_state, t0=t0)

        except OperationCancelledError as cancel_exc:
            self._persist_aborted_turn(
                config=config,
                analysis_id=eff_analysis_id,
                session_id=session_id,
                parent_analysis_id=eff_parent_id,
                question=question,
                mount_hash=mount_hash,
                status="CANCELLED",
                stop_reason="USER_CANCELLED",
                error_code="USER_CANCELLED",
                error_message=mask_sensitive_text(str(cancel_exc))[:300],
                t0=t0,
            )
            raise

        except Exception as exc:
            safe_err = mask_sensitive_text(str(exc))
            self._persist_aborted_turn(
                config=config,
                analysis_id=eff_analysis_id,
                session_id=session_id,
                parent_analysis_id=eff_parent_id,
                question=question,
                mount_hash=mount_hash,
                status="FAILED",
                stop_reason="RUNTIME_EXCEPTION",
                error_code=type(exc).__name__,
                error_message=safe_err[:500],
                t0=t0,
            )
            raise

        finally:
            reset_turn_event_callback(cb_token)

    def resume_turn(
        self,
        *,
        analysis_id: str,
        user_choice: str = "",
        slot_range: tuple[int, int] | None = None,
        rb_range: tuple[int, int] | None = None,
        selected_dataset_ids: list[str] | None = None,
        cancel_token: CancellationToken | None = None,
        event_callback: EventCallback | None = None,
    ) -> dict[str, Any]:
        """恢复 WAITING_HITL 检查点或承接前端框选区间（强制核验 mount_config_hash 防漂移，绑定 CancellationToken）。"""
        turn = self.rt.db.get_turn(analysis_id)
        if turn is None:
            raise ValueError(f"轮次不存在: {analysis_id}")
        session_id = str(turn["session_id"])
        config: dict[str, Any] = {
            "configurable": {"thread_id": f"{session_id}:{analysis_id}"},
            "recursion_limit": 64,
        }
        t0 = time.perf_counter()
        try:
            res = resume_hitl_turn_safely(
                self.compiled_graph,
                self.rt,
                analysis_id=analysis_id,
                user_choice=user_choice,
                slot_range=slot_range,
                rb_range=rb_range,
                selected_dataset_ids=selected_dataset_ids,
                cancel_token=cancel_token,
                event_callback=event_callback,
                format_response_fn=lambda st, t_start: self._finalize_and_persist_turn(st, t0=t_start),
                budget=self.budget,
            )
            if isinstance(res, dict) and res.get("status") == "CANCELLED":
                self._prune_turn_checkpoints(
                    session_id=session_id,
                    completed_thread_id=f"{session_id}:{analysis_id}",
                    drop_entire_thread=True,
                )
            return res
        except OperationCancelledError as cancel_exc:
            self._persist_aborted_turn(
                config=config,
                analysis_id=analysis_id,
                session_id=session_id,
                parent_analysis_id=turn.get("parent_analysis_id"),
                question=str(turn["question"]),
                mount_hash=str(turn.get("mount_config_hash") or ""),
                status="CANCELLED",
                stop_reason="USER_CANCELLED",
                error_code="USER_CANCELLED",
                error_message=mask_sensitive_text(str(cancel_exc))[:300],
                t0=t0,
            )
            raise
        except ValueError:
            raise
        except Exception as exc:
            safe_err = mask_sensitive_text(str(exc))
            self._persist_aborted_turn(
                config=config,
                analysis_id=analysis_id,
                session_id=session_id,
                parent_analysis_id=turn.get("parent_analysis_id"),
                question=str(turn["question"]),
                mount_hash=str(turn.get("mount_config_hash") or ""),
                status="FAILED",
                stop_reason="RUNTIME_EXCEPTION",
                error_code=type(exc).__name__,
                error_message=safe_err[:500],
                t0=t0,
            )
            raise

    def _persist_aborted_turn(
        self,
        *,
        config: dict[str, Any],
        analysis_id: str,
        session_id: str,
        parent_analysis_id: str | None,
        question: str,
        mount_hash: str,
        status: str,
        stop_reason: str,
        error_code: str,
        error_message: str,
        t0: float,
    ) -> None:
        """L4-G2 / L4-G3 闭环：在重抛取消或未预期异常前，持久化 CANCELLED / FAILED 行与部分产物（绝不污染工作记忆）。"""
        partial_vals: dict[str, Any] = {}
        with contextlib.suppress(Exception):
            snap = self.compiled_graph.get_state(config)
            if snap and isinstance(getattr(snap, "values", None), dict):
                partial_vals = dict(snap.values)

        parsed_intent = partial_vals.get("parsed_intent") or {
            "primary_intent": PrimaryIntent.DATA_AUDIT.value,
            "analysis_depth": "OBSERVE",
            "dataset_cardinality": "SINGLE",
            "start_grain": DrillLevel.CELL.value,
        }
        raw_arts = partial_vals.get("turn_artifacts") or []
        partial_art_dicts = [
            a.model_dump(mode="json") if isinstance(a, ArtifactRef) else dict(a)
            for a in raw_arts
        ]
        err_report: dict[str, Any] | None = None
        if status == "FAILED":
            rep = FinalReport(
                analysis_id=analysis_id,
                output_mode="FACT_ONLY_NEED_EXPERT",
                stop_reason=stop_reason,
                direct_answer=f"当前诊断轮次执行遇到异常（{error_code}）：{error_message}",
                chat_summary=f"诊断执行异常：{error_message[:160]}。已保留会话工作记忆，可重试或调整筛选范围。",
                boundary_and_gaps=[f"运行时异常 ({error_code})：{error_message[:200]}"],
            )
            rep.rendered_markdown = render_final_report_markdown(rep)
            err_report = rep.model_dump(mode="json")

        usage = get_turn_llm_usage()
        eff_effort_tier = str(partial_vals.get("effort_tier") or "STANDARD").strip().upper()
        if eff_effort_tier not in ("STANDARD", "DEEP_DIVE"):
            eff_effort_tier = "STANDARD"
        cache_hit_tokens = max(
            int(get_turn_prompt_cache_hit_tokens() or 0),
            int(partial_vals.get("prompt_cache_hit_tokens") or 0),
        )
        eff_llm_calls = max(int(usage.get("llm_calls") or 0), int(partial_vals.get("llm_calls_count") or 0))
        eff_tokens_in = max(int(usage.get("llm_tokens_in") or 0), int(partial_vals.get("llm_tokens_in") or 0))
        eff_tokens_out = max(int(usage.get("llm_tokens_out") or 0), int(partial_vals.get("llm_tokens_out") or 0))

        self.rt.db.save_turn(
            analysis_id=analysis_id,
            session_id=session_id,
            parent_analysis_id=parent_analysis_id,
            question=question,
            parsed_intent=parsed_intent,
            status=status,
            stop_reason=stop_reason,
            error_code=error_code,
            error_message=error_message,
            mount_config_hash=mount_hash,
            report=err_report,
            artifacts=partial_art_dicts,
            plan_action=str(partial_vals.get("plan_action") or ""),
            effort_tier=eff_effort_tier,
            prompt_cache_hit_tokens=cache_hit_tokens,
        )
        latency_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
        self.rt.db.save_turn_metrics(
            analysis_id=analysis_id,
            session_id=session_id,
            primary_intent=str(parsed_intent.get("primary_intent") or ""),
            total_steps=int(partial_vals.get("steps_taken") or 0),
            latency_ms=latency_ms,
            gate_loopbacks=int(partial_vals.get("gate_loopbacks") or 0),
            verifier_repairs=int(partial_vals.get("repair_attempts") or 0),
            cache_hits=int(partial_vals.get("cache_hits") or self.rt.get_turn_cache_hits()),
            llm_calls=eff_llm_calls,
            llm_tokens_in=eff_tokens_in,
            llm_tokens_out=eff_tokens_out,
            prompt_cache_hit_tokens=cache_hit_tokens,
            effort_tier=eff_effort_tier,
            turn_status=status,
            output_mode="FACT_ONLY_NEED_EXPERT" if status == "FAILED" else "",
        )
        ev_name = "turn_cancelled" if status == "CANCELLED" else "turn_failed"
        self.rt.logger.emit(
            "agent_trace",
            ev_name,
            {
                "analysis_id": analysis_id,
                "status": status,
                "error_code": error_code,
                "error_message": error_message,
                "effort_tier": eff_effort_tier,
                "prompt_cache_hit_tokens": cache_hit_tokens,
                "latency_ms": round(latency_ms, 2),
            },
        )
        self._prune_turn_checkpoints(
            session_id=session_id,
            completed_thread_id=f"{session_id}:{analysis_id}",
            drop_entire_thread=(status in ("FAILED", "CANCELLED")),
        )

    def _finalize_and_persist_turn(
        self,
        final_state: dict[str, Any],
        *,
        t0: float,
    ) -> dict[str, Any]:
        """合法终态（COMPLETED / COMPLETED_FACT_ONLY / PARTIAL_BUDGET）统一原子提交器（不变量 I5）。"""
        analysis_id = str(final_state["analysis_id"])
        session_id = str(final_state["session_id"])
        parent_id = final_state.get("parent_analysis_id")
        question = str(final_state["question"])
        mount_hash = str(final_state.get("mount_config_hash") or "")
        plan_action = str(final_state.get("plan_action") or "")
        fast_mode = str(final_state.get("fast_terminal_mode") or "NONE")
        assembled_ctx = final_state.get("assembled_context") or {}
        v70_fast_reason = str(assembled_ctx.get("fast_terminal_reason") or "NONE") if isinstance(assembled_ctx, dict) else "NONE"
        eff_effort_tier = str(final_state.get("effort_tier") or "STANDARD").strip().upper()
        if eff_effort_tier not in ("STANDARD", "DEEP_DIVE"):
            eff_effort_tier = "STANDARD"
        exec_track = str(final_state.get("execution_track") or "v62_legacy")

        intent = IntentParseResult.model_validate(final_state["parsed_intent"])
        report = FinalReport.model_validate(final_state["final_report"])
        memory = SessionWorkingMemory.model_validate(final_state["working_memory"])
        mounts = [SessionDatasetMount.model_validate(m) for m in (final_state.get("mounts") or [])]
        eff_scope = ScopeFilter.model_validate(final_state.get("scope") or {})
        target_ds_ids = resolve_target_dataset_ids(intent, mounts)
        eff_scope_hash = compute_scope_hash(eff_scope, target_ds_ids, mount_hash)

        if report.output_mode == "PARTIAL_BUDGET":
            turn_status = "PARTIAL_BUDGET"
        elif report.output_mode == "CONCLUSIVE":
            turn_status = "COMPLETED"
        else:
            turn_status = "COMPLETED_FACT_ONLY"

        reused_ids: list[str] = list(final_state.get("reused_artifact_ids") or [])
        turn_refs: list[ArtifactRef] = [
            a if isinstance(a, ArtifactRef) else ArtifactRef.model_validate(a)
            for a in (final_state.get("turn_artifacts") or [])
        ]

        # 组装本轮完整有效产物引用列表（跨轮复用 + 本轮新增，保序去重，确保前端图表与外部核验器 100% 可达）
        effective_refs: list[ArtifactRef] = []
        effective_full_arts: list[ToolArtifact] = []
        seen_aids: set[str] = set()
        for aid in reused_ids:
            if aid not in seen_aids:
                loaded = self.rt.load_artifact(aid)
                if loaded is not None:
                    seen_aids.add(aid)
                    effective_full_arts.append(loaded)
                    effective_refs.append(ArtifactRef.model_validate(loaded.model_dump()))
        for ref in turn_refs:
            if ref.artifact_id not in seen_aids:
                seen_aids.add(ref.artifact_id)
                effective_refs.append(ref)
                loaded = self.rt.load_artifact(ref.artifact_id)
                if loaded is not None:
                    effective_full_arts.append(loaded)

        causal_ctx = dict(final_state.get("causal_context") or {})

        # 不变量 I5：原子定稿并提交 SessionWorkingMemory
        if fast_mode in ("SESSION_CONTROL", "OOS_REFUSAL") or v70_fast_reason in (
            "SESSION_CONTROL",
            "OOS_REFUSAL",
            "EMPTY_WORKSPACE",
            "UNMAPPED_SOURCE",
            "TIER0_GREETING",
        ):
            memory.last_valid_turn_id = analysis_id
            memory.memory_version += 1
            self.rt.db.save_session_working_memory(memory, turn_status=turn_status)
        else:
            memory = finalize_plan_after_turn(
                memory,
                turn_id=analysis_id,
                report=report,
                artifacts=effective_full_arts,
                causal_evaluation=causal_ctx.get("causal_evaluation"),
                dataset_ids=target_ds_ids,
                scope_hash=eff_scope_hash,
                mount_config_hash=mount_hash,
                reused_artifact_ids=reused_ids,
                turn_status=turn_status,
            )
            self.rt.db.save_session_working_memory(memory, turn_status=turn_status)

        plan_id = memory.active_plan.plan_id if memory.active_plan is not None else ""
        filtered_refs = _filter_empty_placeholder_charts(
            effective_refs,
            artifacts=effective_full_arts,
        )
        art_dicts = [r.model_dump(mode="json") for r in filtered_refs]

        usage = get_turn_llm_usage()
        eff_llm_calls = max(int(usage.get("llm_calls") or 0), int(final_state.get("llm_calls_count") or 0))
        eff_tokens_in = max(int(usage.get("llm_tokens_in") or 0), int(final_state.get("llm_tokens_in") or 0))
        eff_tokens_out = max(int(usage.get("llm_tokens_out") or 0), int(final_state.get("llm_tokens_out") or 0))
        prompt_cache_hit_tokens = max(
            int(get_turn_prompt_cache_hit_tokens() or 0),
            int(final_state.get("prompt_cache_hit_tokens") or 0),
        )

        self.rt.db.save_turn(
            analysis_id=analysis_id,
            session_id=session_id,
            parent_analysis_id=parent_id,
            question=question,
            parsed_intent=intent.model_dump(mode="json"),
            status=turn_status,
            stop_reason=report.stop_reason,
            mount_config_hash=mount_hash,
            report=report.model_dump(mode="json"),
            artifacts=art_dicts,
            plan_id=plan_id or None,
            plan_action=plan_action,
            memory_version_after=memory.memory_version,
            reused_artifact_ids=reused_ids,
            causal_context=causal_ctx,
            effort_tier=eff_effort_tier,
            prompt_cache_hit_tokens=prompt_cache_hit_tokens,
        )

        steps_taken = int(final_state.get("steps_taken") or 0)
        gate_loopbacks = int(final_state.get("gate_loopbacks") or 0)
        verifier_repairs = int(final_state.get("repair_attempts") or 0)
        cache_hits = max(int(final_state.get("cache_hits") or 0), self.rt.get_turn_cache_hits())
        latency_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)

        self.rt.db.save_turn_metrics(
            analysis_id=analysis_id,
            session_id=session_id,
            primary_intent=intent.primary_intent.value,
            total_steps=steps_taken,
            latency_ms=latency_ms,
            gate_rejections=gate_loopbacks,
            cache_hits=cache_hits,
            output_mode=report.output_mode,
            plan_id=plan_id,
            plan_action=plan_action,
            reused_artifact_cnt=len(reused_ids),
            gate_loopbacks=gate_loopbacks,
            verifier_repairs=verifier_repairs,
            llm_calls=eff_llm_calls,
            llm_tokens_in=eff_tokens_in,
            llm_tokens_out=eff_tokens_out,
            prompt_cache_hit_tokens=prompt_cache_hit_tokens,
            effort_tier=eff_effort_tier,
            turn_status=turn_status,
        )

        synth_repair_llm_calls = int(
            assembled_ctx.get("synthesizer_repair_llm_calls") or 0
        ) if isinstance(assembled_ctx, dict) else 0
        inv_llm_calls = int(
            assembled_ctx.get("investigator_llm_calls") or 0
        ) if isinstance(assembled_ctx, dict) else 0
        if inv_llm_calls == 0 and exec_track == "v70_codeagent" and eff_llm_calls > synth_repair_llm_calls:
            inv_llm_calls = max(0, eff_llm_calls - synth_repair_llm_calls)
        synth_direct_finalize = bool(
            assembled_ctx.get("synthesizer_direct_finalize")
        ) if isinstance(assembled_ctx, dict) else False
        surgical_degradation_applied = bool(
            assembled_ctx.get("surgical_degradation_applied")
        ) if isinstance(assembled_ctx, dict) else False

        metrics_payload = {
            "total_steps": steps_taken,
            "reused_artifact_cnt": len(reused_ids),
            "cache_hits": cache_hits,
            "gate_loopbacks": gate_loopbacks,
            "verifier_repairs": verifier_repairs,
            "llm_calls": eff_llm_calls,
            "investigator_llm_calls": inv_llm_calls,
            "synthesizer_repair_llm_calls": synth_repair_llm_calls,
            "synthesizer_direct_finalize": synth_direct_finalize,
            "surgical_degradation_applied": surgical_degradation_applied,
            "llm_tokens_in": eff_tokens_in,
            "llm_tokens_out": eff_tokens_out,
            "prompt_cache_hit_tokens": prompt_cache_hit_tokens,
            "effort_tier": eff_effort_tier,
            "execution_track": exec_track,
            "latency_ms": round(latency_ms, 2),
        }

        emit_turn_event(
            "report_ready",
            final_state,
            node="v70_synthesizer" if exec_track == "v70_codeagent" else "synthesize_and_verify",
            step_no=steps_taken + 1,
            payload={
                "status": turn_status,
                "output_mode": report.output_mode,
                "stop_reason": report.stop_reason,
                "intent": intent.model_dump(mode="json"),
                "report": report.model_dump(mode="json"),
                "artifacts": art_dicts,
                "turn_metrics": metrics_payload,
                "ui_step_label": "零幻觉核验通过",
            },
        )

        trace_payload: dict[str, Any] = {
            "analysis_id": analysis_id,
            "status": turn_status,
            "output_mode": report.output_mode,
            "stop_reason": report.stop_reason,
            "plan_id": plan_id,
            "plan_action": plan_action,
            "execution_track": exec_track,
            "effort_tier": eff_effort_tier,
            "steps": steps_taken,
            "reused_artifact_cnt": len(reused_ids),
            "cache_hits": cache_hits,
            "gate_loopbacks": gate_loopbacks,
            "verifier_repairs": verifier_repairs,
            "llm_calls": eff_llm_calls,
            "investigator_llm_calls": inv_llm_calls,
            "synthesizer_repair_llm_calls": synth_repair_llm_calls,
            "synthesizer_direct_finalize": synth_direct_finalize,
            "surgical_degradation_applied": surgical_degradation_applied,
            "prompt_cache_hit_tokens": prompt_cache_hit_tokens,
            "latency_ms": round(latency_ms, 2),
        }
        if causal_ctx:
            trace_payload["hypothesis_rounds"] = int(causal_ctx.get("hypothesis_rounds") or 1)
            if causal_ctx.get("causal_graph_id"):
                trace_payload["causal_graph_id"] = causal_ctx["causal_graph_id"]
            if "llm_synthesis_used" in causal_ctx:
                trace_payload["llm_synthesis_used"] = bool(causal_ctx["llm_synthesis_used"])
        self.rt.logger.emit("agent_trace", "turn_completed", trace_payload)

        turn_meta: dict[str, Any] = {
            "investigator_llm_calls": inv_llm_calls,
            "synthesizer_repair_llm_calls": synth_repair_llm_calls,
            "synthesizer_direct_finalize": synth_direct_finalize,
            "surgical_degradation_applied": surgical_degradation_applied,
        }
        if causal_ctx:
            turn_meta["hypothesis_rounds"] = int(causal_ctx.get("hypothesis_rounds") or 1)
            if causal_ctx.get("causal_graph_id"):
                turn_meta["causal_graph_id"] = causal_ctx["causal_graph_id"]
            if causal_ctx.get("causal_evaluation"):
                turn_meta["causal_evaluation"] = causal_ctx["causal_evaluation"]
            if "llm_synthesis_used" in causal_ctx:
                turn_meta["llm_synthesis_used"] = bool(causal_ctx["llm_synthesis_used"])
            if causal_ctx.get("llm_synthesis_fallback_reason"):
                turn_meta["llm_synthesis_fallback_reason"] = causal_ctx["llm_synthesis_fallback_reason"]
            if causal_ctx.get("causal_chart_artifact_id"):
                turn_meta["causal_chart_artifact_id"] = causal_ctx["causal_chart_artifact_id"]

        assembled_out = final_state.get("assembled_context") if isinstance(final_state.get("assembled_context"), dict) else {}
        result_payload: dict[str, Any] = {
            "status": turn_status,
            "analysis_id": analysis_id,
            "intent": intent.model_dump(),
            "report": report.model_dump(mode="json"),
            "artifacts": art_dicts,
            "plan_id": plan_id or None,
            "plan_action": plan_action,
            "memory_version": memory.memory_version,
            "reused_artifact_ids": reused_ids,
            "effort_tier": eff_effort_tier,
            "prompt_cache_hit_tokens": prompt_cache_hit_tokens,
            "execution_track": exec_track,
            "turn_metrics": metrics_payload,
        }
        if isinstance(assembled_out.get("queried_entity_whitelist"), dict) and assembled_out["queried_entity_whitelist"]:
            result_payload["queried_entity_whitelist"] = assembled_out["queried_entity_whitelist"]
        if isinstance(assembled_out.get("auto_derived_deltas"), list) and assembled_out["auto_derived_deltas"]:
            result_payload["auto_derived_deltas"] = assembled_out["auto_derived_deltas"]
        if turn_meta:
            result_payload["metadata"] = turn_meta
        self._prune_turn_checkpoints(session_id=session_id, completed_thread_id=f"{session_id}:{analysis_id}")
        return result_payload

    def _prune_turn_checkpoints(
        self,
        *,
        session_id: str,
        completed_thread_id: str,
        drop_entire_thread: bool = False,
    ) -> None:
        """ROB-02 & Breakpoint 4：轮次进入终态后压缩/清理当前线程检查点，并按窗口清理历史已完结线程（严格保护 WAITING_HITL）。"""
        if self._ckpt_conn is None or not session_id:
            return
        protected: set[str] = set()
        with contextlib.suppress(Exception):
            for t in self.rt.db.list_turns(session_id):
                if str(t.get("status") or "") == "WAITING_HITL" and t.get("analysis_id"):
                    protected.add(f"{session_id}:{t['analysis_id']}")
        ckpt_lock = getattr(getattr(self.compiled_graph, "checkpointer", None), "lock", None)
        prune_session_checkpoints(
            self._ckpt_conn,
            session_id=session_id,
            completed_thread_id=completed_thread_id,
            protected_thread_ids=protected,
            keep_recent_completed=3,
            lock=ckpt_lock,
            drop_entire_thread=drop_entire_thread,
        )


__all__ = [
    "ReasoningContentBuffer",
    "SRSOrchestrator",
    "_ZeroReasoningJsonPlusSerializer",
    "build_srs_state_graph",
    "evaluate_causal_hypotheses",
    "fold_and_append_messages",
    "fold_old_tool_messages",
    "get_active_reasoning_buffer",
    "prune_session_checkpoints",
    "resume_hitl_turn_safely",
    "turn_reasoning_buffer_scope",
]
