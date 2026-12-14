"""三节点单向编排引擎（plan_and_scope -> analyze_loop[保结构折叠+Closure Gate] -> synthesize_and_render）。"""

from __future__ import annotations

import json
from pathlib import Path
import re
import time
import uuid
from typing import Any

from ..data.duckdb_session import open_session_duckdb
from ..data.waveform import extract_causal_coupling_series
from ..knowledge.causal_graph import evaluate_causal_hypotheses, find_causal_graph_for_metric
from ..knowledge.playbook import PlaybookLibrary
from ..llm.client import InternalLLMClient
from ..logging_ctx import bind_log_context
from ..reporting.renderer import render_final_report_markdown
from ..schemas import (
    AnalysisContext,
    AnalyzeSeriesOp,
    ArtifactRef,
    ChartType,
    ComputeStatsOp,
    DrillLevel,
    EvidenceType,
    FinalReport,
    GoalItem,
    InheritedSessionContext,
    IntentParseResult,
    PrimaryIntent,
    ScopeFilter,
    ToolArtifact,
    VerifiedClaim,
    compute_mount_config_hash,
)
from ..tools.analyze_series import run_analyze_series
from ..tools.compute_stats import run_compute_stats
from ..tools.drilldown_and_sql import run_explain_result, run_safe_sql_tool
from ..tools.inspect_schema import run_inspect_schema
from ..tools.joint_analysis import run_joint_ambr_analysis
from ..tools.registry import ToolRuntime
from ..tools.render_chart import render_causal_coupling_chart, run_render_chart
from ..tools.search_knowledge import run_search_knowledge
from ..verifier import render_and_verify_direct_answer, verify_claims_against_artifacts
from .code_handoff import build_code_handoff_payload
from .gate import SemanticDedupGuard, evaluate_closure_gate
from .intent_router import parse_intent_two_stage


def fold_old_tool_messages(messages: list[dict[str, Any]], keep_recent: int = 2) -> list[dict[str, Any]]:
    """保结构消息折叠：严禁删减 AIMessage/ToolMessage 配对，仅将早于最近 keep_recent 轮的 ToolMessage.content 折叠为单行摘要。"""
    tool_indices = [i for i, m in enumerate(messages) if m.get("role") == "tool"]
    to_fold = set(tool_indices[:-keep_recent]) if len(tool_indices) > keep_recent else set()
    out: list[dict[str, Any]] = []
    for i, m in enumerate(messages):
        if i in to_fold:
            folded = dict(m)
            folded["content"] = f"[已落盘折叠 artifact_id={m.get('artifact_id', 'unknown')}, highlights={str(m.get('highlights', ''))[:120]}]"
            out.append(folded)
        else:
            out.append(dict(m))
    return out


class SRSOrchestrator:
    """三节点单向诊断编排器（内置 HITL 检查点挂起、mount_config_hash 漂移防护与零幻觉报告合成）。"""

    def __init__(self, runtime: ToolRuntime, llm_client: InternalLLMClient | None = None) -> None:
        self.rt = runtime
        self.playbooks = PlaybookLibrary(runtime.settings.knowledge_dir)
        self.llm = llm_client or InternalLLMClient(runtime.settings)

    def run_turn(
        self,
        *,
        session_id: str,
        question: str,
        scope_override: ScopeFilter | None = None,
        parent_analysis_id: str | None = None,
        cancel_token: Any | None = None,
    ) -> dict[str, Any]:
        import contextlib

        with cancel_token.activate() if cancel_token is not None else contextlib.nullcontext():
            return self._run_turn_impl(
                session_id=session_id,
                question=question,
                scope_override=scope_override,
                parent_analysis_id=parent_analysis_id,
                cancel_token=cancel_token,
            )

    def _run_turn_impl(
        self,
        *,
        session_id: str,
        question: str,
        scope_override: ScopeFilter | None = None,
        parent_analysis_id: str | None = None,
        cancel_token: Any | None = None,
    ) -> dict[str, Any]:
        if cancel_token is not None:
            cancel_token.check()
        t0 = time.perf_counter()
        sess = self.rt.db.get_session(session_id)
        if sess is None:
            raise ValueError(f"会话不存在: {session_id}")

        trace_id = uuid.uuid4().hex[:12]
        analysis_id = f"ana_{uuid.uuid4().hex[:10]}"
        mounts = sess.mounted_datasets
        datasets = [ds for m in mounts if (ds := self.rt.db.get_dataset(m.dataset_id)) is not None]
        enabled_ids = [m.dataset_id for m in mounts if m.enabled]
        mount_hash = compute_mount_config_hash(mounts)

        bind_log_context(
            trace_id=trace_id,
            session_id=session_id,
            turn_id=analysis_id,
            dataset_ids=enabled_ids,
            node_name="plan_and_scope",
            step_no=0,
        )

        # 合并会话持久化 scope 与本轮 scope_override
        base_scope_dict = self.rt.db.get_session_scope(session_id)
        scope = ScopeFilter.model_validate(base_scope_dict) if base_scope_dict else ScopeFilter()
        if scope_override is not None:
            merged = scope.model_dump()
            for k, v in scope_override.model_dump(exclude_defaults=True).items():
                merged[k] = v
            scope = ScopeFilter.model_validate(merged)

        # 构建多轮会话上下文（以首轮问题作为核心主线、叠加用户前提假设与历史活跃指标/意图）
        inherited_ctx = self._build_inherited_context(session_id, sess.subject_assertion)

        if cancel_token is not None:
            cancel_token.check()
        # Node 1: plan_and_scope（两阶段意图路由 + 多轮上下文继承 + 控制动作执行 + 前置 HITL 门禁）
        intent = parse_intent_two_stage(
            question,
            datasets=datasets,
            mounts=mounts,
            playbooks=self.playbooks,
            scope=scope,
            llm_client=self.llm,
            inherited_context=inherited_ctx,
            catalog=self.rt.catalog,
        )
        if cancel_token is not None:
            cancel_token.check()

        # 若本轮包含用户声明的业务前提假设（如 "所有crnti均为一个用户在拉网过程中重新接入的结果"），持久化到会话级 subject_assertion
        eff_assertion = intent.detected_subject_assertion or sess.subject_assertion
        if intent.detected_subject_assertion and intent.detected_subject_assertion != sess.subject_assertion:
            self.rt.db.update_session(session_id, subject_assertion=intent.detected_subject_assertion)

        # 若本轮问句包含墙钟时间范围限定（如 "01:32:59 之后"），仅作用于本轮 scope（不污染会话持久化范围）
        if intent.detected_time_range is not None and scope.wall_time_range is None:
            scope = scope.model_copy(update={"wall_time_range": intent.detected_time_range})

        # 若存在前置控制动作（如剔除哨兵值 / 修改 role_arm），先确定性落盘
        if intent.control_actions:
            for act in intent.control_actions:
                if act["action"] == "exclude_value":
                    fld = str(act["field"])
                    val = act["value"]
                    cur = list(scope.exclude_values.get(fld, []))
                    if val not in cur:
                        cur.append(val)
                    scope.exclude_values[fld] = cur
                    self.rt.db.update_session(session_id, active_scope=scope.model_dump())
                elif act["action"] == "assign_role_arm":
                    for m in mounts:
                        if m.dataset_id == act["dataset_id"]:
                            m.role_arm = act["role_arm"]
                            self.rt.db.mount_dataset(m)
            # 重算挂载哈希
            sess = self.rt.db.get_session(session_id) or sess
            mounts = sess.mounted_datasets
            mount_hash = compute_mount_config_hash(mounts)

        self.rt.logger.emit(
            "agent_trace",
            "intent_parsed",
            intent.model_dump(),
        )

        # 纯控制指令直接闭环返回
        if intent.primary_intent == PrimaryIntent.SESSION_CONTROL:
            report = FinalReport(
                analysis_id=analysis_id,
                output_mode="CONCLUSIVE",
                stop_reason="SESSION_CONTROL_APPLIED",
                direct_answer=f"已执行会话控制指令：{intent.control_actions}，后续查询将自动生效。",
            )
            report.rendered_markdown = render_final_report_markdown(report)
            self.rt.db.save_turn(
                analysis_id=analysis_id,
                session_id=session_id,
                parent_analysis_id=parent_analysis_id,
                question=question,
                parsed_intent=intent.model_dump(),
                status="COMPLETED",
                stop_reason=report.stop_reason,
                mount_config_hash=mount_hash,
                report=report.model_dump(),
            )
            return {"status": "COMPLETED", "analysis_id": analysis_id, "intent": intent.model_dump(), "report": report.model_dump(), "artifacts": []}

        # 前置门禁未过或置信度不足 -> WAITING_HITL 持久化检查点挂起
        if intent.ambiguity_reason or intent.confidence < 0.70:
            checkpoint = {
                "trace_id": trace_id,
                "question": question,
                "scope": scope.model_dump(),
                "intent": intent.model_dump(),
                "mount_config_hash": mount_hash,
                "hitl_prompt": intent.ambiguity_reason or "请确认待分析的目标数据集与分析口径。",
                "options": [
                    {"id": "confirm_all", "label": "使用当前全部已启用数据集继续"},
                    {"id": "cancel", "label": "取消本轮分析"},
                ],
            }
            self.rt.db.save_turn(
                analysis_id=analysis_id,
                session_id=session_id,
                parent_analysis_id=parent_analysis_id,
                question=question,
                parsed_intent=intent.model_dump(),
                status="WAITING_HITL",
                stop_reason="HITL_CLARIFICATION_REQUIRED",
                mount_config_hash=mount_hash,
                checkpoint=checkpoint,
            )
            return {
                "status": "WAITING_HITL",
                "analysis_id": analysis_id,
                "intent": intent.model_dump(),
                "hitl_prompt": checkpoint["hitl_prompt"],
                "options": checkpoint["options"],
            }

        ctx = AnalysisContext(
            trace_id=trace_id,
            session_id=session_id,
            analysis_id=analysis_id,
            parent_analysis_id=parent_analysis_id or (inherited_ctx.parent_analysis_id if inherited_ctx else None),
            question=question,
            datasets=datasets,
            mounts=mounts,
            mount_config_hash=mount_hash,
            intent=intent,
            inherited_context=inherited_ctx,
            scope=scope,
            primary_grain=intent.start_grain,
            execution_mode="PLAYBOOK" if intent.matched_playbook_id else "EXPLORATORY",
            subject_assertion=eff_assertion,
        )
        return self._execute_loop_and_synthesize(ctx, t0=t0)

    def _build_inherited_context(
        self, session_id: str, session_assertion: str | None
    ) -> InheritedSessionContext | None:
        """从当前会话的历史轮次提取核心主线问题（root_question）、活跃指标、上一轮意图、聚焦时间窗与历史突变事件库。"""
        prior_turns = self.rt.db.list_turns(session_id)
        if not prior_turns and not session_assertion:
            return None

        root_q = ""
        active_metrics: list[str] = []
        active_intent: PrimaryIntent | None = None
        active_time_range: tuple[str | None, str | None] | None = None
        parent_id: str | None = None
        conclusions: list[str] = []
        stacked: list[dict[str, Any]] = []
        eff_assertion = session_assertion
        known_events_by_turn: list[list[dict[str, Any]]] = []

        for t in prior_turns:
            q_txt = str(t.get("question") or "").strip()
            pi = t.get("parsed_intent") or {}
            pi_str = str(pi.get("primary_intent") or "")
            if not root_q and q_txt and pi_str != PrimaryIntent.SESSION_CONTROL.value:
                root_q = q_txt
            if pi.get("detected_subject_assertion"):
                eff_assertion = str(pi["detected_subject_assertion"])

            t_metrics = list(pi.get("target_metrics") or [])
            if not t_metrics and q_txt:
                t_metrics = self.rt.catalog.extract_metrics_from_text(q_txt, source_type="l1_srs")
            if t_metrics:
                active_metrics = t_metrics

            if pi_str in {p.value for p in PrimaryIntent} and pi_str != PrimaryIntent.SESSION_CONTROL.value:
                active_intent = PrimaryIntent(pi_str)

            # 跨轮追踪最近聚焦的时间过滤窗口（若某轮显式回到全时段则清空）
            det_tr = pi.get("detected_time_range")
            if isinstance(det_tr, (list, tuple)) and len(det_tr) == 2 and (det_tr[0] or det_tr[1]):
                active_time_range = (str(det_tr[0]) if det_tr[0] else None, str(det_tr[1]) if det_tr[1] else None)
            elif re.search(r"全时段|全局|全量|全部时间|整个过程|回到全局", q_txt):
                active_time_range = None

            # 从历史轮次落盘的 changepoint_scan 产物中提取已知突变事件，支撑后续“18突变到74这个时间点”事件指代解析
            turn_events: list[dict[str, Any]] = []
            for a_ref in t.get("artifacts") or []:
                if a_ref.get("evidence_type") == EvidenceType.CHANGEPOINT_SCAN.value and a_ref.get("summary_json_path"):
                    sp = Path(str(a_ref["summary_json_path"]))
                    if sp.exists():
                        try:
                            payload = json.loads(sp.read_text(encoding="utf-8"))
                            cps_raw = ((payload.get("summary_dict") or {}).get("changepoint_scan") or {}).get("changepoints") or []
                            m_name = ((payload.get("summary_dict") or {}).get("changepoint_scan") or {}).get("metric")
                            for ev in cps_raw:
                                turn_events.append(
                                    {
                                        "turn_id": t.get("analysis_id"),
                                        "metric": m_name or (t_metrics[0] if t_metrics else None),
                                        "cell_key": ev.get("cell_key"),
                                        "wall_time": ev.get("wall_time"),
                                        "sfn": ev.get("sfn"),
                                        "radio_slot": ev.get("radio_slot"),
                                        "value_before": ev.get("value_before"),
                                        "value_after": ev.get("value_after"),
                                        "step_delta": ev.get("step_delta"),
                                        "pattern": ev.get("pattern"),
                                        "significance_score": ev.get("significance_score", 0.0),
                                    }
                                )
                        except Exception:
                            pass
            if turn_events:
                turn_events.sort(key=lambda e: float(e.get("significance_score") or 0.0), reverse=True)
                known_events_by_turn.append(turn_events)

            parent_id = str(t.get("analysis_id") or parent_id or "") or None

            rep = t.get("report") or {}
            ans = str(rep.get("direct_answer") or "").strip()
            if ans:
                conclusions.append(ans[:240])
            stacked.append(
                {
                    "analysis_id": t.get("analysis_id"),
                    "question": q_txt,
                    "intent": pi_str,
                    "metrics": t_metrics,
                    "time_range": list(active_time_range) if active_time_range else None,
                    "direct_answer": ans[:200],
                }
            )

        # 按最新轮次优先合并历史已知事件并去重（确保 Turn 3 细化窗口检出的事件优先级高于 Turn 2 全时段）
        known_events: list[dict[str, Any]] = []
        seen_ev_keys: set[tuple[Any, ...]] = set()
        for t_evs in reversed(known_events_by_turn[-4:]):
            for ev in t_evs:
                k = (ev.get("cell_key"), ev.get("wall_time"), ev.get("sfn"), ev.get("value_before"), ev.get("value_after"))
                if k not in seen_ev_keys:
                    seen_ev_keys.add(k)
                    known_events.append(ev)
                    if len(known_events) >= 30:
                        break
            if len(known_events) >= 30:
                break

        return InheritedSessionContext(
            parent_analysis_id=parent_id,
            root_question=root_q,
            subject_assertion=eff_assertion,
            active_metrics=active_metrics,
            active_intent=active_intent,
            active_time_range=active_time_range,
            known_events=known_events,
            stacked_history=stacked[-6:],
            inherited_conclusions=conclusions[-4:],
        )

    def resume_turn(
        self,
        *,
        analysis_id: str,
        user_choice: str = "",
        slot_range: tuple[int, int] | None = None,
        rb_range: tuple[int, int] | None = None,
    ) -> dict[str, Any]:
        """恢复 WAITING_HITL 检查点或承接前端 ECharts brush 框选区间（强制核验 mount_config_hash 防漂移）。"""
        turn = self.rt.db.get_turn(analysis_id)
        if turn is None:
            raise ValueError(f"轮次不存在: {analysis_id}")
        sess = self.rt.db.get_session(turn["session_id"])
        if sess is None:
            raise ValueError(f"会话不存在: {turn['session_id']}")

        cur_hash = compute_mount_config_hash(sess.mounted_datasets)
        saved_hash = turn.get("mount_config_hash") or ""
        if saved_hash and cur_hash != saved_hash:
            return {
                "status": "MOUNT_DRIFT_DETECTED",
                "analysis_id": analysis_id,
                "message": "挂起期间当前会话的参算数据集或 role_arm 配置已变更，为保证结果一致性已拦截旧检查点恢复，请基于最新配置发起新轮次。",
                "saved_mount_hash": saved_hash,
                "current_mount_hash": cur_hash,
            }

        if user_choice == "cancel":
            self.rt.db.save_turn(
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

        self.rt.logger.emit(
            "feedback",
            "hitl_resumed",
            {"analysis_id": analysis_id, "user_choice": user_choice, "slot_range": slot_range, "rb_range": rb_range},
        )

        cp = turn.get("checkpoint") or {}
        scope = ScopeFilter.model_validate(cp.get("scope") or {})
        if slot_range is not None:
            scope.slot_range = slot_range
        if rb_range is not None:
            scope.rb_range = rb_range

        intent = IntentParseResult.model_validate(turn["parsed_intent"])
        intent.ambiguity_reason = None
        intent.confidence = 1.0
        if slot_range is not None or rb_range is not None:
            intent.primary_intent = PrimaryIntent.MICRO_DRILLDOWN
            intent.matched_playbook_id = "micro_drilldown_v1"

        datasets = [ds for m in sess.mounted_datasets if (ds := self.rt.db.get_dataset(m.dataset_id)) is not None]
        ctx = AnalysisContext(
            trace_id=cp.get("trace_id") or uuid.uuid4().hex[:12],
            session_id=sess.session_id,
            analysis_id=analysis_id,
            parent_analysis_id=turn.get("parent_analysis_id"),
            question=f"{turn['question']} [恢复确认: {user_choice or '框选区间'}]",
            datasets=datasets,
            mounts=sess.mounted_datasets,
            mount_config_hash=cur_hash,
            intent=intent,
            scope=scope,
            primary_grain=intent.start_grain,
            execution_mode="PLAYBOOK" if intent.matched_playbook_id else "EXPLORATORY",
        )
        return self._execute_loop_and_synthesize(ctx, t0=time.perf_counter())

    def _execute_loop_and_synthesize(self, ctx: AnalysisContext, *, t0: float) -> dict[str, Any]:
        # ---------- Node 2: analyze_loop ----------
        extra_ev: list[EvidenceType] = []
        if PrimaryIntent.METRIC_COUPLING in ctx.intent.secondary_intents:
            extra_ev.append(EvidenceType.METRIC_COUPLING)
        if PrimaryIntent.FEATURE_AUDIT in ctx.intent.secondary_intents:
            extra_ev.append(EvidenceType.ACTIVATION_RATIO)

        goals = self.playbooks.build_goal_ledger(ctx.intent.matched_playbook_id, extra_evidence_types=extra_ev)
        target_ds_ids = self._resolve_target_dataset_ids(ctx)
        metrics = self._resolve_target_metrics(ctx)

        artifacts: list[ToolArtifact] = []
        messages: list[dict[str, Any]] = []
        dedup = SemanticDedupGuard()
        gate_rejections = 0
        detected_changepoints: list[dict[str, Any]] = (
            [ctx.intent.resolved_event_anchor] if ctx.intent.resolved_event_anchor else []
        )
        need_spf_off_bar = False
        causal_context: dict[str, Any] = {}
        causal_chart_art: ToolArtifact | None = None

        # 处理超域 OOS 直接诚实拒答
        if ctx.intent.primary_intent == PrimaryIntent.EXPLORATORY_OR_OOS and not goals:
            report = FinalReport(
                analysis_id=ctx.analysis_id,
                output_mode="FACT_ONLY_NEED_EXPERT",
                stop_reason="OUT_OF_SCOPE_HONEST_REFUSAL",
                direct_answer="当前问题涉及超出 L1 SRS（及已挂载 L2 537）数据域的信息（如 L3 信令/硬件告警/核心网事件），系统无法从当前 CSV 证据直接定界，请结合网管告警或信令跟踪进一步排查。",
                boundary_and_gaps=["问题超出已接入数据源覆盖范围"],
                suggested_expert_actions=["检查对应基站网管告警与 L3 RRC 信令跟踪"],
            )
            report.rendered_markdown = render_final_report_markdown(report)
            self._persist_completed_turn(ctx, report, artifacts, t0, gate_rejections)
            return {
                "status": "COMPLETED_FACT_ONLY",
                "analysis_id": ctx.analysis_id,
                "intent": ctx.intent.model_dump(),
                "report": report.model_dump(),
                "artifacts": [],
            }

        from ..cancel import get_active_cancel_token

        step_no = 0
        for g in goals:
            for ev in g.required_evidence_types:
                tok = get_active_cancel_token()
                if tok is not None:
                    tok.check()
                step_no += 1
                bind_log_context(node_name="analyze_loop", step_no=step_no)
                extra_arts: list[ToolArtifact] = []
                if ev == EvidenceType.SCATTER_CHART and causal_chart_art is not None:
                    g.status = "VERIFIED"
                    if causal_chart_art.artifact_id not in g.supporting_artifact_ids:
                        g.supporting_artifact_ids.append(causal_chart_art.artifact_id)
                    continue
                if ev == EvidenceType.JOINT_L1_L2_ANALYSIS:
                    joint_focus = (
                        "feature_activation"
                        if ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
                        else "full"
                    )
                    art, extra_arts = run_joint_ambr_analysis(
                        self.rt,
                        dataset_ids=target_ds_ids,
                        mounts=ctx.mounts,
                        scope=ctx.scope,
                        focus_mode=joint_focus,
                    )
                elif ev == EvidenceType.METRIC_COUPLING:
                    art, extra_arts, c_ctx = self._dispatch_metric_coupling_step(
                        ctx, target_ds_ids, metrics
                    )
                    if c_ctx:
                        causal_context.update(c_ctx)
                        for ca in extra_arts:
                            if (ca.summary_dict or {}).get("chart_mode") == "causal_coupling":
                                causal_chart_art = ca
                                break
                else:
                    art = self._dispatch_evidence_step(
                        ctx, ev, target_ds_ids, metrics, changepoint_markers=detected_changepoints
                    )
                if ev == EvidenceType.CHANGEPOINT_SCAN:
                    detected_changepoints = list(
                        (art.summary_dict.get("changepoint_scan") or {}).get("changepoints") or []
                    )
                if ev == EvidenceType.ACTIVATION_RATIO and ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT:
                    act_map = art.summary_dict.get("activation") or {}
                    if any(
                        int(((v or {}).get("off_breakdown") or {}).get("off_total") or 0) > 0
                        for v in act_map.values()
                    ):
                        need_spf_off_bar = True
                is_dup, dup_reason = dedup.check_and_record(art.semantic_fingerprint)
                if is_dup:
                    self.rt.logger.emit("agent_trace", "semantic_dedup_blocked", {"reason": dup_reason})
                    continue
                artifacts.append(art)
                g.status = "VERIFIED"
                g.supporting_artifact_ids.append(art.artifact_id)
                for ca in extra_arts:
                    artifacts.append(ca)
                    g.supporting_artifact_ids.append(ca.artifact_id)
                messages.append({"role": "assistant", "tool_calls": [{"id": f"tc_{step_no}", "name": art.tool_name}]})
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": f"tc_{step_no}",
                        "artifact_id": art.artifact_id,
                        "highlights": art.brief_highlights,
                        "content": art.brief_highlights,
                    }
                )
                messages = fold_old_tool_messages(messages, keep_recent=2)

        # 条件步（对齐 feature_audit.yaml）：存在 SPF 未生效(OFF)样本时，自动追加非互斥多因拆解横向条形图
        if need_spf_off_bar and not any(a.evidence_type == EvidenceType.BAR_CHART for a in artifacts):
            step_no += 1
            bind_log_context(node_name="analyze_loop", step_no=step_no)
            bar_art = self._dispatch_evidence_step(
                ctx, EvidenceType.BAR_CHART, target_ds_ids, metrics, changepoint_markers=detected_changepoints
            )
            artifacts.append(bar_art)

        # 纯 Python Closure Gate 验收
        art_refs = [ArtifactRef.model_validate(a.model_dump()) for a in artifacts]
        gate_dec = evaluate_closure_gate(
            primary_intent=ctx.intent.primary_intent,
            goals=goals,
            artifacts=art_refs,
            required_dataset_ids=target_ds_ids,
            steps_taken=step_no,
            max_steps=ctx.budget.max_steps,
            elapsed_seconds=time.perf_counter() - t0,
            max_seconds=ctx.budget.max_seconds,
        )
        if not gate_dec.passed:
            gate_rejections += 1
            self.rt.logger.emit("agent_trace", "closure_gate_rejected", {"reasons": gate_dec.rejection_reasons})

        # ---------- Node 3: synthesize_and_render（冻结态 + claimable_metrics 选径 + {{claim:id}} 核验） ----------
        bind_log_context(node_name="synthesize_and_render", step_no=step_no + 1)
        report = self._synthesize_verified_report(
            ctx, artifacts, gate_dec.stop_reason, causal_context=causal_context
        )
        self._persist_completed_turn(
            ctx, report, artifacts, t0, gate_rejections, causal_context=causal_context
        )

        turn_meta: dict[str, Any] = {}
        if causal_context:
            turn_meta["hypothesis_rounds"] = int(causal_context.get("hypothesis_rounds") or 1)
            if causal_context.get("causal_graph_id"):
                turn_meta["causal_graph_id"] = causal_context["causal_graph_id"]
            if causal_context.get("causal_evaluation"):
                turn_meta["causal_evaluation"] = causal_context["causal_evaluation"]
            if "llm_synthesis_used" in causal_context:
                turn_meta["llm_synthesis_used"] = bool(causal_context["llm_synthesis_used"])
            if causal_context.get("llm_synthesis_fallback_reason"):
                turn_meta["llm_synthesis_fallback_reason"] = causal_context["llm_synthesis_fallback_reason"]
            if causal_context.get("causal_chart_artifact_id"):
                turn_meta["causal_chart_artifact_id"] = causal_context["causal_chart_artifact_id"]

        result_payload: dict[str, Any] = {
            "status": "COMPLETED" if report.output_mode == "CONCLUSIVE" else "COMPLETED_FACT_ONLY",
            "analysis_id": ctx.analysis_id,
            "intent": ctx.intent.model_dump(),
            "report": report.model_dump(),
            "artifacts": [a.model_dump() for a in art_refs],
        }
        if turn_meta:
            result_payload["metadata"] = turn_meta
        return result_payload

    def _resolve_target_dataset_ids(self, ctx: AnalysisContext) -> list[str]:
        b = ctx.intent.dataset_bindings
        if "A" in b and "B" in b:
            return [b["A"], b["B"]]
        if b:
            return list(b.values())
        return [m.dataset_id for m in ctx.mounts if m.enabled]

    def _resolve_target_metrics(self, ctx: AnalysisContext) -> list[str]:
        if ctx.intent.target_metrics:
            return list(ctx.intent.target_metrics)
        found = self.rt.catalog.extract_metrics_from_text(ctx.question, source_type="l1_srs")
        if found:
            ctx.intent.target_metrics = list(found)
            return found
        if ctx.inherited_context and ctx.inherited_context.active_metrics:
            ctx.intent.target_metrics = list(ctx.inherited_context.active_metrics)
            ctx.intent.inherited_from_context = True
            return list(ctx.inherited_context.active_metrics)
        return ["usrRsrp", "srsUeNiDb", "preSinr"]

    def _extract_metrics_from_question(self, q: str) -> list[str]:
        found = self.rt.catalog.extract_metrics_from_text(q, source_type="l1_srs")
        return found or ["usrRsrp", "srsUeNiDb", "preSinr"]

    def _dispatch_evidence_step(
        self,
        ctx: AnalysisContext,
        ev: EvidenceType,
        ds_ids: list[str],
        metrics: list[str],
        changepoint_markers: list[dict[str, Any]] | None = None,
    ) -> ToolArtifact:
        if ev == EvidenceType.SCHEMA_OVERVIEW:
            return run_inspect_schema(self.rt, dataset_ids=ds_ids, mounts=ctx.mounts, scope=ctx.scope)
        if ev == EvidenceType.STATS_SUMMARY:
            return run_compute_stats(
                self.rt, op=ComputeStatsOp.SUMMARY, dataset_ids=ds_ids, metrics=metrics,
                drill_level=ctx.primary_grain, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.GROUP_COMPARISON:
            return run_compute_stats(
                self.rt, op=ComputeStatsOp.COMPARE_GROUPS, dataset_ids=ds_ids, metrics=metrics,
                drill_level=ctx.primary_grain, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.CONFOUNDER_CHECK:
            return run_compute_stats(
                self.rt, op=ComputeStatsOp.CHECK_CONFOUNDERS, dataset_ids=ds_ids, metrics=metrics,
                drill_level=DrillLevel.CELL, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.STRATIFIED_COMPARISON:
            return run_compute_stats(
                self.rt, op=ComputeStatsOp.STRATIFY_COMPARE, dataset_ids=ds_ids, metrics=metrics,
                drill_level=DrillLevel.CELL, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.SUBGROUP_RANK:
            return run_compute_stats(
                self.rt, op=ComputeStatsOp.RANK_SUBGROUPS, dataset_ids=ds_ids, metrics=metrics,
                drill_level=ctx.primary_grain, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.ACTIVATION_RATIO:
            return run_compute_stats(
                self.rt, op=ComputeStatsOp.ACTIVATION_RATIO, dataset_ids=ds_ids, metrics=metrics,
                drill_level=DrillLevel.SOUNDING_ROUND, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.SERIES_PROFILE:
            return run_analyze_series(
                self.rt, op=AnalyzeSeriesOp.PROFILE, dataset_ids=ds_ids, metrics=metrics,
                drill_level=ctx.primary_grain, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.CHANGEPOINT_SCAN:
            return run_analyze_series(
                self.rt, op=AnalyzeSeriesOp.CHANGEPOINT, dataset_ids=ds_ids, metrics=metrics,
                drill_level=ctx.primary_grain, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.METRIC_COUPLING:
            art, _, _ = self._dispatch_metric_coupling_step(ctx, ds_ids, metrics)
            return art
        if ev in (EvidenceType.CDF_CHART, EvidenceType.SCATTER_CHART, EvidenceType.HEATMAP_CHART, EvidenceType.PIE_CHART, EvidenceType.BAR_CHART):
            ct = {
                EvidenceType.CDF_CHART: ChartType.CDF,
                EvidenceType.SCATTER_CHART: ChartType.SCATTER,
                EvidenceType.HEATMAP_CHART: ChartType.HEATMAP,
                EvidenceType.PIE_CHART: ChartType.PIE,
                EvidenceType.BAR_CHART: ChartType.BAR,
            }[ev]
            cat_field: str | None = None
            if ct == ChartType.BAR and (
                ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
                or PrimaryIntent.FEATURE_AUDIT in ctx.intent.secondary_intents
            ):
                cat_field = "spf_off_reasons"
            elif ct == ChartType.PIE and (
                ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
                or PrimaryIntent.FEATURE_AUDIT in ctx.intent.secondary_intents
            ):
                cat_field = "codeUsrSpfFlag"
            return run_render_chart(
                self.rt, chart_type=ct, dataset_ids=ds_ids, metric=metrics[0],
                drill_level=ctx.primary_grain, category_field=cat_field,
                mounts=ctx.mounts, scope=ctx.scope,
                changepoint_markers=changepoint_markers if ct == ChartType.SCATTER else None,
            )
        if ev == EvidenceType.EVIDENCE_DRILLDOWN:
            m_rec = re.search(r"record_id\s*=?\s*(\d+)", ctx.question, re.IGNORECASE)
            rec_id = int(m_rec.group(1)) if m_rec else None
            return run_explain_result(
                self.rt, dataset_ids=ds_ids, record_id=rec_id,
                slot_range=ctx.scope.slot_range, rb_range=ctx.scope.rb_range,
                mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev == EvidenceType.KNOWLEDGE_RETRIEVAL:
            return run_search_knowledge(self.rt, query=ctx.question, source_types=["l1_srs"], top_k=5)
        return run_safe_sql_tool(
            self.rt, dataset_ids=ds_ids, sql="SELECT cell_key, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY cell_key",
            purpose="默认小区盘点", mounts=ctx.mounts, scope=ctx.scope,
        )

    def _dispatch_metric_coupling_step(
        self,
        ctx: AnalysisContext,
        ds_ids: list[str],
        metrics: list[str],
    ) -> tuple[ToolArtifact, list[ToolArtifact], dict[str, Any]]:
        """执行 METRIC_COUPLING：支持经典双指标配对模式，以及全量因果深挖（Round 1 + 领域因果图 + 严格有界 <=2 轮 Round 2 + 同步堆叠图）。"""
        explicit_in_q = self.rt.catalog.extract_metrics_from_text(ctx.question, source_type="l1_srs")
        is_open_co_move = bool(
            re.search(
                r"(有没有什么指标|什么指标|哪些指标|其他指标|关联指标|跟随|一起变|同时变|共同变|伴随"
                r"|可能是什么引起|什么引起|什么导致|什么原因导致|进一步挖掘|挖掘.{0,8}(?:因果|关系)|根因|因果)",
                ctx.question,
                re.IGNORECASE,
            )
        )
        if len(explicit_in_q) >= 2 and not is_open_co_move:
            art = run_analyze_series(
                self.rt,
                op=AnalyzeSeriesOp.COUPLING,
                dataset_ids=ds_ids,
                metrics=explicit_in_q[:2],
                drill_level=ctx.primary_grain,
                mounts=ctx.mounts,
                scope=ctx.scope,
                event_anchor=ctx.intent.resolved_event_anchor,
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
                    sentinels_map = self.rt.catalog.get_sentinels_map("l1_srs")
                    ds_target = ds_ids[0] if ds_ids else None
                    ds_obj = self.rt.db.get_dataset(ds_target) if ds_target else None
                    scs_khz = int(getattr(ds_obj, "scs_khz", 30) or 30)
                    with open_session_duckdb(
                        self.rt.db,
                        dataset_ids=ds_ids,
                        mounts=ctx.mounts,
                        scope=ctx.scope,
                        catalog_sentinels=sentinels_map,
                        threads=self.rt.settings.duckdb_threads,
                        memory_limit=self.rt.settings.duckdb_memory_limit,
                    ) as (con, meta):
                        avail = set(meta["l1_columns"])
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
                            sub_txt = f"同轴双指标趋势对照 · 全局 Spearman ρ={rho_s}" if rho_s is not None else "同轴双指标趋势对照"
                            chart_art = render_causal_coupling_chart(
                                self.rt,
                                series_bundle=series_bundle,
                                dataset_ids=ds_ids,
                                title=f"{mx} 与 {my} 双指标同轴联动趋势图",
                                subtitle=sub_txt,
                                drill_level=ctx.primary_grain,
                                mounts=ctx.mounts,
                                scope=ctx.scope,
                                scs_khz=scs_khz,
                            )
                            extra_pair_arts.append(chart_art)
                            pair_ctx["causal_chart_artifact_id"] = chart_art.artifact_id
                except Exception as exc:
                    self.rt.logger.emit(
                        "agent_trace",
                        "pairwise_coupling_chart_failed",
                        {"analysis_id": ctx.analysis_id, "error": str(exc)},
                    )
            return art, extra_pair_arts, pair_ctx

        anchor_m = (
            (ctx.intent.resolved_event_anchor or {}).get("metric")
            or (metrics[0] if metrics else "taValue")
        )

        # Round 1: 全列预筛 + 离散翻转 + 双小区 DiD + Lead-Lag + 1D 阈值规则 + 数组切片
        r1_art = run_analyze_series(
            self.rt,
            op=AnalyzeSeriesOp.COUPLING,
            dataset_ids=ds_ids,
            metrics=[str(anchor_m)],
            drill_level=ctx.primary_grain,
            mounts=ctx.mounts,
            scope=ctx.scope,
            event_anchor=ctx.intent.resolved_event_anchor,
            scan_all=True,
        )
        r1_coup = dict(r1_art.summary_dict.get("coupling") or {})
        active_art = r1_art
        active_coup = r1_coup
        hypothesis_rounds = 1
        causal_eval: dict[str, Any] | None = None
        graph_id: str | None = None

        # Domain Causal Graph + Bounded Round 2 Hypothesis-Test Loop (严格上限 2 轮)
        primary_metric = str(r1_coup.get("primary_metric") or r1_coup.get("anchor_metric") or anchor_m)
        causal_graph = find_causal_graph_for_metric(
            primary_metric,
            knowledge_dir=self.rt.settings.knowledge_dir,
        )
        if causal_graph is not None and r1_coup.get("mode") == "co_moving_scan":
            graph_id = str(causal_graph.get("id") or "")
            causal_eval = evaluate_causal_hypotheses(causal_graph, r1_coup, round2_evidence=None)
            followup = causal_eval.get("followup_plan") or {}
            if followup.get("should_run_round2"):
                from ..cancel import get_active_cancel_token

                tok = get_active_cancel_token()
                if tok is not None:
                    tok.check()

                focus_metrics = list(
                    dict.fromkeys(
                        [
                            str(m)
                            for m in (list(followup.get("focus_metrics") or []) + list(followup.get("check_discrete") or []))
                            if m
                        ]
                    )
                )
                focus_arrays = list(
                    dict.fromkeys([str(a) for a in (followup.get("focus_arrays") or []) if a])
                )
                r2_art = run_analyze_series(
                    self.rt,
                    op=AnalyzeSeriesOp.COUPLING,
                    dataset_ids=ds_ids,
                    metrics=[str(anchor_m)],
                    drill_level=ctx.primary_grain,
                    mounts=ctx.mounts,
                    scope=ctx.scope,
                    event_anchor=ctx.intent.resolved_event_anchor,
                    scan_all=True,
                    peer_cell=r1_coup.get("peer_cell"),
                    focus_metrics=focus_metrics or None,
                    focus_arrays=focus_arrays or None,
                )
                hypothesis_rounds = 2
                r2_coup = dict(r2_art.summary_dict.get("coupling") or {})
                causal_eval = evaluate_causal_hypotheses(
                    causal_graph, r1_coup, round2_evidence=r2_coup
                )
                active_art = r2_art
                active_coup = r2_coup

            top_h = (causal_eval or {}).get("top_hypothesis") or {}
            self.rt.logger.emit(
                "agent_trace",
                "causal_hypothesis_loop",
                {
                    "analysis_id": ctx.analysis_id,
                    "graph_id": graph_id,
                    "primary_metric": primary_metric,
                    "hypothesis_rounds": hypothesis_rounds,
                    "top_hypothesis_id": top_h.get("id"),
                    "top_hypothesis_status": top_h.get("status"),
                    "round2_triggered": hypothesis_rounds >= 2,
                    "followup_reason": ((causal_eval or {}).get("followup_plan") or {}).get("reason"),
                },
            )

        # Synchronized Multi-Metric Causal Coupling Chart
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
                    sentinels_map = self.rt.catalog.get_sentinels_map("l1_srs")
                    ds_target = ds_ids[0] if ds_ids else None
                    ds_obj = self.rt.db.get_dataset(ds_target) if ds_target else None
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
                        self.rt.db,
                        dataset_ids=ds_ids,
                        mounts=ctx.mounts,
                        scope=ctx.scope,
                        catalog_sentinels=sentinels_map,
                        threads=self.rt.settings.duckdb_threads,
                        memory_limit=self.rt.settings.duckdb_memory_limit,
                    ) as (con, meta):
                        avail = set(meta["l1_columns"])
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
                                self.rt,
                                series_bundle=series_bundle,
                                dataset_ids=ds_ids,
                                title=f"{primary_metric} 双小区同步因果联动分析",
                                subtitle=str(top_h_title) if top_h_title else None,
                                drill_level=ctx.primary_grain,
                                mounts=ctx.mounts,
                                scope=ctx.scope,
                                scs_khz=scs_khz,
                            )
                            extra_arts.append(chart_art)
                            causal_chart_id = chart_art.artifact_id
                except Exception as exc:
                    self.rt.logger.emit(
                        "agent_trace",
                        "causal_coupling_chart_failed",
                        {"analysis_id": ctx.analysis_id, "error": str(exc)},
                    )

        causal_context: dict[str, Any] = {
            "hypothesis_rounds": hypothesis_rounds,
            "causal_graph_id": graph_id,
            "causal_evaluation": causal_eval,
            "causal_chart_artifact_id": causal_chart_id,
        }
        return active_art, extra_arts, causal_context

    @staticmethod
    def _clean_qualitative_evidence(text: str) -> str:
        """清洗定性描述文本中夹带的未注册裸数字括号片段，确保报告零幻觉核验 0 违规。"""
        s = re.sub(r"\s*\[.*\]\s*$", "", str(text or "")).strip()
        s = re.sub(r"\s*\[[^\]]*\]", "", s).strip()
        s = re.sub(r"[（(]\s*(?:lift|Δ|delta|score|z_shift|rho)[^）)]*[）)]", "", s, flags=re.IGNORECASE).strip()
        s = re.sub(r"[（(]\s*如[^）)]*\d[^）)]*[）)]", "", s).strip()
        return s

    def _build_deterministic_causal_report(
        self,
        *,
        ctx: AnalysisContext,
        coup_art: ToolArtifact,
        coup_data: dict[str, Any],
        claim_index: dict[tuple[str, str], str],
        causal_context: dict[str, Any],
        unparsed_warn_prefix: str,
        prefix: str,
    ) -> str:
        """构建零幻觉结构化 Markdown 因果深挖诊断报告（全部量化值均绑定 {{claim:id}}）。"""

        def _cc(mp: str) -> str | None:
            cid = claim_index.get((coup_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        anchor_m = coup_data.get("anchor_metric") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标")
        ev_a = coup_data.get("event_anchor") or ctx.intent.resolved_event_anchor or {}
        t_cell = coup_data.get("target_cell") or ev_a.get("cell_key")
        p_cell = coup_data.get("peer_cell")
        n_scan = int(coup_data.get("scanned_metric_count") or 0)
        n_pts = int(coup_data.get("paired_samples") or 0)
        c_ab = _cc("$.coupling.anchor_before")
        c_aa = _cc("$.coupling.anchor_after")
        h_rounds = int(causal_context.get("hypothesis_rounds") or 1)
        causal_eval = causal_context.get("causal_evaluation")

        ev_hdr_parts: list[str] = []
        if t_cell:
            ev_hdr_parts.append(f"小区 {t_cell}")
        if ev_a.get("wall_time"):
            ev_hdr_parts.append(f"{ev_a['wall_time']}")
        if ev_a.get("sfn") is not None:
            ev_hdr_parts.append(f"SFN {ev_a['sfn']}")
        ev_hdr = f"（{' · '.join(ev_hdr_parts)}）" if ev_hdr_parts else ""
        peer_hdr = f"，对照小区 {p_cell}" if p_cell else ""
        anchor_jump = f"，锚点 `{anchor_m}` 呈现 {c_ab} → {c_aa}" if (c_ab and c_aa) else ""
        round_hdr = (
            f"，完成{'双轮定向假说核查' if h_rounds >= 2 else '单轮全表因果扫描'}"
            if causal_eval
            else ""
        )

        sections: list[str] = [
            f"{unparsed_warn_prefix}{prefix}以 `{anchor_m}` 为锚点{ev_hdr}在局部窗口（{n_pts} 条样本）全表扫描 {n_scan} 个数值观测指标{anchor_jump}{peer_hdr}{round_hdr}："
        ]

        # 伴随变化核心列表与平稳对照（保持既有语义与字段断言兼容）
        co_list = coup_data.get("co_moving_metrics") or []
        st_list = coup_data.get("stable_reference_metrics") or []
        if co_list:
            co_lines: list[str] = [f"**显著跟随变化指标（检出 {len(co_list)} 个伴随指标）**"]
            for i, item in enumerate(co_list[:6]):
                m_name = item["metric"]
                cb = _cc(f"$.coupling.co_moving_metrics[{i}].val_before")
                ca = _cc(f"$.coupling.co_moving_metrics[{i}].val_after")
                cd = _cc(f"$.coupling.co_moving_metrics[{i}].delta")
                cr = _cc(f"$.coupling.co_moving_metrics[{i}].spearman_rho")
                segs: list[str] = []
                if cb and ca:
                    d_txt = f"，变化 {cd}" if cd else ""
                    segs.append(f"{cb} → {ca}{d_txt}")
                if cr:
                    segs.append(f"Spearman ρ={cr}")
                co_lines.append(f"- `{m_name}`：{'，'.join(segs)}" if segs else f"- `{m_name}`")
            sections.append("\n".join(co_lines))
        else:
            sections.append("- 在事件窗口内未检出与锚点显著同步跳变的伴随指标。")

        if st_list:
            st_lines: list[str] = ["**未跟随变化的关键平稳指标（排除参考）**"]
            for i, item in enumerate(st_list[:4]):
                m_name = item["metric"]
                cb = _cc(f"$.coupling.stable_reference_metrics[{i}].val_before")
                ca = _cc(f"$.coupling.stable_reference_metrics[{i}].val_after")
                if cb and ca:
                    st_lines.append(f"- `{m_name}`：{cb} → {ca}（平稳）")
                else:
                    st_lines.append(f"- `{m_name}`（平稳）")
            sections.append("\n".join(st_lines))

        # 一、双小区 DiD 差分对照
        did_list = coup_data.get("did_comparison") or []
        if did_list:
            pat_map = {
                "common_drift_threshold_gap": "同向共漂+基线电平差 (common_drift_threshold_gap)",
                "cell_exclusive_jump": "目标小区独占跳变 (cell_exclusive_jump)",
                "common_drift_no_gap": "同向共漂无基线差 (common_drift_no_gap)",
            }
            did_lines = ["**一、双小区 DiD 差分对照**"]
            for i, item in enumerate(did_list[:5]):
                m_name = item.get("metric", "")
                pat_lbl = pat_map.get(str(item.get("did_pattern") or ""), str(item.get("did_pattern") or ""))
                c_tpre = _cc(f"$.coupling.did_comparison[{i}].target_pre")
                c_tpost = _cc(f"$.coupling.did_comparison[{i}].target_post")
                c_td = _cc(f"$.coupling.did_comparison[{i}].target_delta")
                c_ppre = _cc(f"$.coupling.did_comparison[{i}].peer_pre")
                c_ppost = _cc(f"$.coupling.did_comparison[{i}].peer_post")
                c_pd = _cc(f"$.coupling.did_comparison[{i}].peer_delta")
                c_did = _cc(f"$.coupling.did_comparison[{i}].did_delta")
                c_pgap = _cc(f"$.coupling.did_comparison[{i}].pre_gap")
                parts_d: list[str] = []
                if c_tpre and c_tpost:
                    td_s = f"（变化 {c_td}）" if c_td else ""
                    parts_d.append(f"目标小区 {c_tpre} → {c_tpost}{td_s}")
                if c_ppre and c_ppost:
                    pd_s = f"（变化 {c_pd}）" if c_pd else ""
                    parts_d.append(f"对照小区 {c_ppre} → {c_ppost}{pd_s}")
                if c_did:
                    parts_d.append(f"DiD 差分 {c_did}")
                if c_pgap:
                    parts_d.append(f"事件前基线差 {c_pgap}")
                if parts_d:
                    did_lines.append(f"- `{m_name}` [{pat_lbl}]：{'，'.join(parts_d)}")
                else:
                    did_lines.append(f"- `{m_name}` [{pat_lbl}]")
            sections.append("\n".join(did_lines))

        # 二、Lead-Lag 领先/同步/滞后时序因果链
        ll_list = coup_data.get("lead_lag_analysis") or []
        if ll_list:
            role_map = {
                "LEADING": "领先 (LEADING)",
                "COINCIDENT": "同步 (COINCIDENT)",
                "LAGGING": "滞后 (LAGGING)",
            }
            ll_lines = ["**二、Lead-Lag 领先/同步/滞后时序因果链**"]
            for i, item in enumerate(ll_list[:5]):
                m_name = item.get("metric", "")
                role_lbl = role_map.get(str(item.get("temporal_role") or ""), str(item.get("temporal_role") or ""))
                c_lead = _cc(f"$.coupling.lead_lag_analysis[{i}].onset_lead_frames")
                c_lag = _cc(f"$.coupling.lead_lag_analysis[{i}].best_lag_frames")
                c_corr = _cc(f"$.coupling.lead_lag_analysis[{i}].peak_corr")
                parts_l: list[str] = []
                if c_lead:
                    parts_l.append(f"起偏领先 {c_lead} 帧")
                if c_lag:
                    parts_l.append(f"互相关峰值滞后 {c_lag} 帧")
                if c_corr:
                    parts_l.append(f"峰值相关 {c_corr}")
                ll_lines.append(
                    f"- `{m_name}` [{role_lbl}]：{'，'.join(parts_l)}"
                    if parts_l
                    else f"- `{m_name}` [{role_lbl}]"
                )
            sections.append("\n".join(ll_lines))

        # 三、非线性阈值触发规则与条件概率
        thr_list = coup_data.get("threshold_rules") or []
        if thr_list:
            thr_lines = ["**三、非线性阈值触发规则与条件概率**"]
            for i, item in enumerate(thr_list[:5]):
                m_name = item.get("metric", "")
                direction = str(item.get("direction") or "<")
                c_thr = _cc(f"$.coupling.threshold_rules[{i}].threshold")
                c_pt = _cc(f"$.coupling.threshold_rules[{i}].p_anomaly_triggered")
                c_pnt = _cc(f"$.coupling.threshold_rules[{i}].p_anomaly_not_triggered")
                c_lift = _cc(f"$.coupling.threshold_rules[{i}].lift")
                c_cl = _cc(f"$.coupling.threshold_rules[{i}].target_cross_lead_frames")
                c_pe = _cc(f"$.coupling.threshold_rules[{i}].peer_extreme_value")
                if not c_thr:
                    continue
                t_parts: list[str] = []
                if c_pt and c_pnt:
                    t_parts.append(f"触发态异常概率 {c_pt} vs 未触发态 {c_pnt}")
                if c_lift:
                    t_parts.append(f"提升度 Lift={c_lift}")
                if item.get("target_crossed_before_event") and c_cl:
                    t_parts.append(f"目标小区早于突变 {c_cl} 帧越阈")
                if item.get("peer_crossed") is False:
                    t_parts.append(f"对照小区未越阈（极值 {c_pe}）" if c_pe else "对照小区未越阈")
                elif item.get("peer_crossed") is True and c_pe:
                    t_parts.append(f"对照小区亦越阈（极值 {c_pe}）")
                thr_lines.append(f"- `{m_name} {direction}` {c_thr}：{'，'.join(t_parts)}")
            if len(thr_lines) > 1:
                sections.append("\n".join(thr_lines))

        # 四、离散状态/配置与数组级指标变化
        disc_list = coup_data.get("discrete_flips") or []
        arr_list = coup_data.get("array_metric_changes") or []
        if disc_list or arr_list:
            da_lines = ["**四、离散状态/配置与数组级指标变化**"]
            for i, item in enumerate(disc_list[:6]):
                m_name = item.get("metric", "")
                c_pre_r = _cc(f"$.coupling.discrete_flips[{i}].pre_top_rate")
                c_post_r = _cc(f"$.coupling.discrete_flips[{i}].post_top_rate")
                c_lf = _cc(f"$.coupling.discrete_flips[{i}].lead_frames")
                rate_txt = f"（主模态占比 {c_pre_r} → {c_post_r}）" if (c_pre_r and c_post_r) else ""
                if item.get("flipped"):
                    lf_txt = f"，首次翻转领先 {c_lf} 帧" if c_lf else ""
                    da_lines.append(f"- 离散/配置 `{m_name}`：发生状态翻转{rate_txt}{lf_txt}")
                else:
                    da_lines.append(f"- 离散/配置 `{m_name}`：事件窗内未翻转{rate_txt}")
            for i, item in enumerate(arr_list[:4]):
                m_name = item.get("metric_name", "")
                c_apre = _cc(f"$.coupling.array_metric_changes[{i}].target_pre")
                c_apost = _cc(f"$.coupling.array_metric_changes[{i}].target_post")
                c_ad = _cc(f"$.coupling.array_metric_changes[{i}].target_delta")
                c_pd = _cc(f"$.coupling.array_metric_changes[{i}].peer_delta")
                c_dd = _cc(f"$.coupling.array_metric_changes[{i}].did_delta")
                a_parts: list[str] = []
                if c_apre and c_apost:
                    a_parts.append(f"目标小区均值 {c_apre} → {c_apost}")
                if c_ad:
                    a_parts.append(f"变化 {c_ad}")
                if c_pd:
                    a_parts.append(f"对照小区变化 {c_pd}")
                if c_dd:
                    a_parts.append(f"双小区差分 {c_dd}")
                if a_parts:
                    da_lines.append(f"- 数组族 `{m_name}`：{'，'.join(a_parts)}")
            if len(da_lines) > 1:
                sections.append("\n".join(da_lines))

        # 五、领域假设检验与证伪结论（含“可能成因假设”与下一步排查建议）
        clues = coup_data.get("hypothesis_clues") or []
        if causal_eval and (causal_eval.get("evaluated_hypotheses") or []):
            status_map = {
                "CONFIRMED": "已确认 CONFIRMED",
                "PLAUSIBLE": "疑似/辅助 PLAUSIBLE",
                "FALSIFIED": "已证伪 FALSIFIED",
                "INSUFFICIENT_DATA": "数据待补 INSUFFICIENT_DATA",
            }
            h_lines = ["**五、领域假设检验与证伪结论（可能成因假设）**"]
            for h in (causal_eval.get("evaluated_hypotheses") or [])[:6]:
                st_lbl = status_map.get(str(h.get("status") or ""), str(h.get("status") or ""))
                sup = [self._clean_qualitative_evidence(x) for x in (h.get("supporting_evidence") or [])[:2]]
                fal = [self._clean_qualitative_evidence(x) for x in (h.get("falsifying_evidence") or [])[:2]]
                sup = [x for x in sup if x]
                fal = [x for x in fal if x]
                ev_segs: list[str] = []
                if sup:
                    ev_segs.append("支持证据：" + "；".join(sup))
                if fal:
                    ev_segs.append("证伪依据：" + "；".join(fal))
                if not ev_segs and h.get("missing_checks"):
                    ev_segs.append("当前数据缺少核查列：" + "、".join(str(m) for m in (h.get("missing_checks") or [])[:3]))
                ev_str = f" — {'；'.join(ev_segs)}" if ev_segs else ""
                h_lines.append(f"- **`{h.get('id')}` · {h.get('title')}** [{st_lbl}]{ev_str}")
            top_h = causal_eval.get("top_hypothesis") or {}
            next_steps = [self._clean_qualitative_evidence(s) for s in (top_h.get("engineering_next_steps") or [])[:3]]
            if next_steps:
                h_lines.append("- **下一步排查建议**：" + "；".join(next_steps))
            sections.append("\n".join(h_lines))
        elif clues:
            clue_lines = ["**可能成因假设（基于当前可观测数据的物理线索，最终定因需结合基带源码核实）**"]
            clue_lines.extend(f"- {self._clean_qualitative_evidence(cl)}" for cl in clues)
            sections.append("\n".join(clue_lines))

        return "\n\n".join(sections)

    def _try_controlled_llm_causal_synthesis(
        self,
        *,
        ctx: AnalysisContext,
        coup_art: ToolArtifact,
        coup_data: dict[str, Any],
        claims: list[VerifiedClaim],
        claim_index: dict[tuple[str, str], str],
        causal_context: dict[str, Any],
    ) -> tuple[str | None, str | None]:
        """受控 {{claim:id}} LLM 因果综合报告合成器：严格零裸数字，未通过 verifier.py 核验时无缝回退。"""
        if not (self.llm and getattr(self.llm, "is_live", False)):
            return None, "llm_offline"

        coup_claims = [c for c in claims if c.artifact_id == coup_art.artifact_id]
        if not coup_claims:
            return None, "no_coupling_claims"

        def _cid(mp: str) -> str | None:
            return claim_index.get((coup_art.artifact_id, mp))

        claim_table = [
            {
                "claim_id": c.claim_id,
                "label": c.claim_text,
                "metric_path": c.metric_path,
                "value": c.value,
                "unit": c.unit,
            }
            for c in coup_claims[:120]
        ]

        causal_eval = causal_context.get("causal_evaluation") or {}
        hyp_summary = [
            {
                "id": h.get("id"),
                "title": h.get("title"),
                "status": h.get("status"),
                "mechanism": h.get("mechanism"),
                "supporting": [self._clean_qualitative_evidence(x) for x in (h.get("supporting_evidence") or [])[:3]],
                "falsifying": [self._clean_qualitative_evidence(x) for x in (h.get("falsifying_evidence") or [])[:2]],
                "engineering_next_steps": [self._clean_qualitative_evidence(x) for x in (h.get("engineering_next_steps") or [])[:3]],
            }
            for h in (causal_eval.get("evaluated_hypotheses") or [])[:6]
        ]

        structured_input = {
            "question": ctx.question,
            "anchor_metric": coup_data.get("anchor_metric"),
            "target_cell": coup_data.get("target_cell"),
            "peer_cell": coup_data.get("peer_cell"),
            "hypothesis_rounds_desc": "双轮定向假说核查" if int(causal_context.get("hypothesis_rounds") or 1) >= 2 else "单轮因果扫描",
            "did_summary": [
                {
                    "metric": d.get("metric"),
                    "did_pattern": d.get("did_pattern"),
                    "claims": {
                        k: _cid(f"$.coupling.did_comparison[{i}].{k}")
                        for k in ("target_pre", "target_post", "target_delta", "peer_pre", "peer_post", "peer_delta", "did_delta", "pre_gap")
                        if _cid(f"$.coupling.did_comparison[{i}].{k}")
                    },
                }
                for i, d in enumerate((coup_data.get("did_comparison") or [])[:5])
            ],
            "lead_lag_summary": [
                {
                    "metric": l.get("metric"),
                    "temporal_role": l.get("temporal_role"),
                    "claims": {
                        k: _cid(f"$.coupling.lead_lag_analysis[{i}].{k}")
                        for k in ("onset_lead_frames", "best_lag_frames", "peak_corr")
                        if _cid(f"$.coupling.lead_lag_analysis[{i}].{k}")
                    },
                }
                for i, l in enumerate((coup_data.get("lead_lag_analysis") or [])[:5])
            ],
            "threshold_summary": [
                {
                    "metric": t.get("metric"),
                    "direction": t.get("direction"),
                    "target_crossed_before_event": t.get("target_crossed_before_event"),
                    "peer_crossed": t.get("peer_crossed"),
                    "claims": {
                        k: _cid(f"$.coupling.threshold_rules[{i}].{k}")
                        for k in ("threshold", "p_anomaly_triggered", "p_anomaly_not_triggered", "lift", "target_cross_lead_frames", "peer_extreme_value")
                        if _cid(f"$.coupling.threshold_rules[{i}].{k}")
                    },
                }
                for i, t in enumerate((coup_data.get("threshold_rules") or [])[:5])
            ],
            "discrete_summary": [
                {
                    "metric": df.get("metric"),
                    "flipped": bool(df.get("flipped")),
                    "claims": {
                        k: _cid(f"$.coupling.discrete_flips[{i}].{k}")
                        for k in ("pre_top_rate", "post_top_rate", "lead_frames")
                        if _cid(f"$.coupling.discrete_flips[{i}].{k}")
                    },
                }
                for i, df in enumerate((coup_data.get("discrete_flips") or [])[:6])
            ],
            "array_summary": [
                {
                    "metric_name": a.get("metric_name"),
                    "claims": {
                        k: _cid(f"$.coupling.array_metric_changes[{i}].{k}")
                        for k in ("target_pre", "target_post", "target_delta", "peer_delta", "did_delta")
                        if _cid(f"$.coupling.array_metric_changes[{i}].{k}")
                    },
                }
                for i, a in enumerate((coup_data.get("array_metric_changes") or [])[:4])
            ],
            "stable_reference_metrics": [
                {
                    "metric": s.get("metric"),
                    "claims": {
                        k: _cid(f"$.coupling.stable_reference_metrics[{i}].{k}")
                        for k in ("val_before", "val_after")
                        if _cid(f"$.coupling.stable_reference_metrics[{i}].{k}")
                    },
                }
                for i, s in enumerate((coup_data.get("stable_reference_metrics") or [])[:4])
            ],
            "hypothesis_verdicts": hyp_summary,
            "claim_table": claim_table,
        }

        field_contexts: dict[str, Any] = {}
        ctx_candidates = [str(coup_data.get("anchor_metric") or "")]
        for cm in (coup_data.get("co_moving_metrics") or [])[:6]:
            if cm.get("metric"):
                ctx_candidates.append(str(cm["metric"]))
        for fc_name in dict.fromkeys(c for c in ctx_candidates if c):
            fc = self.rt.catalog.get_field_context(fc_name)
            if fc:
                field_contexts[fc_name] = fc

        structured_input["field_contexts"] = field_contexts

        sys_prompt = (
            "你是 5G NR L1 SRS 因果深挖诊断报告撰写专家。请严格基于输入 JSON 中的已核验声明表（claim_table）、字段字典语义（field_contexts）与假设检验结论，"
            '输出 JSON: {"report_markdown": "..."}。\n'
            "绝对红线（违反任意一条将被核验器拒绝）：\n"
            "1) 严禁在 report_markdown 中直接写出任何裸数字、差值、百分比、阈值、帧数、相关系数或评分！\n"
            "2) 所有统计数值必须严格使用 {{claim:cX}} 占位符，且 cX 必须精确来自输入 claim_table 中的 claim_id！\n"
            "3) 章节编号严禁使用阿拉伯数字（如 1. 2.），必须使用中文序号（一、二、三、四、五、）与无序列表 `- `。\n"
            "4) 报告结构必须清晰涵盖：一、双小区 DiD 差分对照；二、Lead-Lag 领先/同步/滞后时序因果链；"
            "三、非线性阈值触发规则与条件概率；四、离散状态/配置与数组级指标变化；五、领域假设检验与证伪结论（含可能成因假设、平稳排除参考与下一步排查建议）。\n"
            "5) 严禁将协议报文长度/TLV/预留字段（如 tlv*_len/rsv）、时钟/时间戳拷贝（如 bfUpdateTime/frmNum）、内部调度计数器或 UE/芯片标识（如 crnti/chipUeId）作为物理层因果解释或根因！"
        )
        try:
            llm_res = self.llm.chat_json(
                system_prompt=sys_prompt,
                user_prompt=json.dumps(structured_input, ensure_ascii=False),
            )
        except Exception as exc:
            return None, f"llm_call_error: {exc}"

        if not isinstance(llm_res, dict):
            return None, "llm_non_dict_response"

        cand = llm_res.get("report_markdown") or llm_res.get("markdown") or llm_res.get("direct_answer_template")
        if not isinstance(cand, str) or len(cand.strip()) < 20:
            return None, "llm_missing_report_markdown"
        cand = cand.strip()

        if not re.search(r"\{\{\s*claim:[A-Za-z0-9_\-]+\s*\}\}", cand):
            return None, "llm_missing_claim_placeholders"

        # 核验 1：所有 {{claim:id}} 标签均合法且无未核验裸数字
        _, errs = render_and_verify_direct_answer(cand, claims)
        if errs:
            return None, f"verifier_rejected: {'; '.join(errs)}"

        # 核验 2：剥离所有合法 {{claim:id}} 标签后，残余自由文本中严禁残留任何非豁免裸数字（防止 LLM 绕过占位符直接写数值）
        stripped = re.sub(r"\{\{\s*claim:[A-Za-z0-9_\-]+\s*\}\}", " ", cand)
        _, bare_errs = render_and_verify_direct_answer(stripped, [])
        if bare_errs:
            return None, f"bare_number_rejected: {'; '.join(bare_errs)}"

        return cand, None

    @staticmethod
    def _extract_user_metric_definitions(question: str) -> str | None:
        """提取用户在问句中显式给出的现场物理定义（例如“ta测量的是首径，srsMaxTmDelay测量的是末径位置”）。"""
        parts = re.split(r"[？?！!\n]+", (question or "").strip())
        defs: list[str] = []
        for p in parts:
            clauses = re.split(r"[，,；;。]+", p.strip())
            for cl in clauses:
                cl = cl.strip()
                if len(cl) >= 4 and re.search(r"(?:测量的是|测的是|指的是|代表的是|代表|定义为|对应的是|表示)", cl):
                    defs.append(cl)
        return "；".join(defs) if defs else None

    @staticmethod
    def _sanitize_prose_numbers(text: str) -> str:
        """清除定性参考文本中可能触发零幻觉核验器误报的孤立裸数字，保留定性语义。"""
        s = re.sub(r"\s*\[[^\]]*\]", "", str(text or "")).strip()
        s = re.sub(r"[（(][^）)]*\d[^）)]*[）)]", "", s)
        s = re.sub(r"(?<![A-Za-z0-9_])[+\-]?\d+(?:\.\d+)?%?(?![A-Za-z0-9_])", "", s)
        s = re.sub(r"\s{2,}", " ", s).strip(" ，,;；。")
        return s

    def _build_deterministic_pairwise_coupling_report(
        self,
        *,
        ctx: AnalysisContext,
        coup_art: ToolArtifact,
        coup_data: dict[str, Any],
        claim_index: dict[tuple[str, str], str],
        knowledge_art: ToolArtifact | None,
        unparsed_warn_prefix: str,
        prefix: str,
    ) -> str:
        """构建 T4 双指标同轴联动与无线物理解读确定性报告（全分小区定量 + 字段语义 + 第一性原理推演，100% 绑定 {{claim:id}}）。"""
        mx = str(coup_data.get("metric_x") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标X"))
        my = str(coup_data.get("metric_y") or (ctx.intent.target_metrics[1] if len(ctx.intent.target_metrics) > 1 else "指标Y"))

        if coup_data.get("mode") == "pairwise_coupling_missing":
            missing = coup_data.get("missing_metrics") or []
            return (
                f"{unparsed_warn_prefix}{prefix}无法完成 `{mx}` 与 `{my}` 的双指标同轴联动分析："
                f"当前数据集缺少或全为空的关键字段：`{'`、`'.join(str(m) for m in missing)}`，请核对原始 CSV 字段导出配置。"
            )

        def _cc(mp: str) -> str | None:
            cid = claim_index.get((coup_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        n_pts = int(coup_data.get("paired_samples") or 0)
        strength_map = {
            "strong": "强相关",
            "moderate": "中等相关",
            "weak": "弱相关",
            "insufficient_samples": "样本不足",
        }
        dir_map = {"positive": "正相关", "negative": "负相关", "flat": "无明显单调方向"}
        pat_map = {
            "co_rising": "同步抬升",
            "co_falling": "同步回落",
            "diverging_y_shift_x_flat": f"{mx} 平稳而 {my} 显著变化",
            "diverging_x_shift_y_flat": f"{mx} 显著变化而 {my} 相对平稳",
            "diverging_opposite": "反向变化（趋势分化）",
            "fluctuating_coupled": "同频协同波动",
            "stable_both": "双指标均保持平稳",
            "weak_or_uncoupled": "弱耦合/非同步波动",
        }

        sections: list[str] = [
            f"{unparsed_warn_prefix}{prefix}`{mx}` 与 `{my}` 双指标同轴联动与无线物理层趋势解读（共配对 {n_pts} 条有效观测）："
        ]

        # 一、字段物理语义与分析前提（优先采信用户现场定义 + 融合 v1.yaml 字典语义）
        sem_lines: list[str] = ["**一、字段物理语义与分析前提**"]
        user_def = self._extract_user_metric_definitions(ctx.question)
        if user_def:
            clean_udef = self._sanitize_prose_numbers(user_def)
            if clean_udef:
                sem_lines.append(f"- **现场物理定义（优先采信）**：{clean_udef}。")
        for mf in (mx, my):
            fc = self.rt.catalog.get_field_context(mf)
            if fc:
                zh = str(fc.get("zh_name") or mf)
                role = str(fc.get("physical_role") or "UNMAPPED")
                unit_s = str(fc.get("unit") or "").strip()
                scale_v = fc.get("scale")
                scale_note = "已配置定点换算系数" if scale_v is not None else "scale 为 null（定量物理换算需结合基带源码核实，当前仅基于原始量纲做趋势与相关性判断）"
                unit_txt = f"，单位 `{unit_s}`" if unit_s else ""
                sem_lines.append(f"- **`{mf}`（{zh}）**：物理角色 `{role}`{unit_txt}；{scale_note}。")
            else:
                sem_lines.append(f"- **`{mf}`**：当前字段字典尚未映射，按现场观测序列与用户定义参与趋势分析。")
        sections.append("\n".join(sem_lines))

        # 二、全局及分小区联动与趋势定量对照
        quant_lines: list[str] = ["**二、全局及分小区联动与趋势定量对照**"]
        c_rho = _cc("$.coupling.spearman_rho")
        c_rp = _cc("$.coupling.pearson_r")
        c_xs = _cc("$.coupling.x_start_med")
        c_xe = _cc("$.coupling.x_end_med")
        c_ys = _cc("$.coupling.y_start_med")
        c_ye = _cc("$.coupling.y_end_med")
        c_dd = _cc("$.coupling.diff_delta")
        c_ll = _cc("$.coupling.lead_lag_frames")
        str_zh = strength_map.get(str(coup_data.get("coupling_strength") or ""), str(coup_data.get("coupling_strength") or ""))
        dir_zh = dir_map.get(str(coup_data.get("direction") or ""), str(coup_data.get("direction") or ""))
        ov_pat = pat_map.get(str(coup_data.get("overall_trend_pattern") or ""), str(coup_data.get("overall_trend_pattern") or ""))

        g_segs: list[str] = []
        if c_rho:
            rp_s = f"、Pearson r={c_rp}" if c_rp else ""
            g_segs.append(f"Spearman 秩相关 ρ={c_rho}{rp_s}（{str_zh} / {dir_zh}）")
        else:
            g_segs.append("有效配对样本不足或序列恒定，无法计算相关系数")
        if c_xs and c_xe:
            g_segs.append(f"`{mx}` 起止段中位数 {c_xs} → {c_xe}")
        if c_ys and c_ye:
            g_segs.append(f"`{my}` 起止段中位数 {c_ys} → {c_ye}")
        if c_dd:
            g_segs.append(f"相对差值（`{my}-{mx}`）变化 {c_dd}")
        if c_ll:
            g_segs.append(f"帧级互相关滞后 {c_ll}")
        if ov_pat:
            g_segs.append(f"整体形态：{ov_pat}")
        quant_lines.append("- **全局汇总**：" + "；".join(g_segs) + "。")

        per_cell = coup_data.get("per_cell") or {}
        if len(per_cell) >= 2:
            for ck in sorted(per_cell.keys())[:10]:
                cc = per_cell[ck]
                cc_rho = _cc(f"$.coupling.per_cell.{ck}.spearman_rho")
                cc_xs = _cc(f"$.coupling.per_cell.{ck}.x_start_med")
                cc_xe = _cc(f"$.coupling.per_cell.{ck}.x_end_med")
                cc_ys = _cc(f"$.coupling.per_cell.{ck}.y_start_med")
                cc_ye = _cc(f"$.coupling.per_cell.{ck}.y_end_med")
                cc_dd = _cc(f"$.coupling.per_cell.{ck}.diff_delta")
                cc_pat = pat_map.get(str(cc.get("trend_pattern") or ""), str(cc.get("trend_pattern") or ""))
                cc_str = strength_map.get(str(cc.get("coupling_strength") or ""), "")
                c_segs: list[str] = []
                if cc_rho:
                    c_segs.append(f"Spearman ρ={cc_rho}（{cc_str}）")
                if cc_xs and cc_xe:
                    c_segs.append(f"`{mx}` {cc_xs} → {cc_xe}")
                if cc_ys and cc_ye:
                    c_segs.append(f"`{my}` {cc_ys} → {cc_ye}")
                if cc_dd:
                    c_segs.append(f"差值变化 {cc_dd}")
                if cc_pat:
                    c_segs.append(f"趋势形态：{cc_pat}")
                quant_lines.append(f"- **小区 {ck}（{int(cc.get('paired_samples') or 0)} 条样本）**：" + "；".join(c_segs) + "。")
        sections.append("\n".join(quant_lines))

        # 三、无线物理层综合解读与第一性原理推演
        phys_lines: list[str] = ["**三、无线物理层综合解读与第一性原理推演**"]
        clues = coup_data.get("first_principle_clues") or []
        for cl in clues:
            clean_cl = self._sanitize_prose_numbers(cl)
            if clean_cl:
                phys_lines.append(f"- {clean_cl}。")
        if knowledge_art is not None:
            for hit in (knowledge_art.summary_dict.get("hits") or [])[:2]:
                snip = self._sanitize_prose_numbers(str(hit.get("snippet") or hit.get("content") or ""))
                if len(snip) >= 12 and hit.get("doc_type") == "first_principle":
                    phys_lines.append(f"- **知识库第一性原理参考**：{snip}。")
        if len(phys_lines) == 1:
            phys_lines.append(
                f"- 当前观测体现了 `{mx}` 与 `{my}` 在同一无线时隙轴上的联合演化特征；建议结合右侧双面板同轴趋势图，对照具体突变时间点与小区级覆盖/干扰状态进一步定因。"
            )
        sections.append("\n".join(phys_lines))

        return "\n\n".join(sections)

    def _try_controlled_llm_pairwise_synthesis(
        self,
        *,
        ctx: AnalysisContext,
        coup_art: ToolArtifact,
        coup_data: dict[str, Any],
        claims: list[VerifiedClaim],
        claim_index: dict[tuple[str, str], str],
        knowledge_art: ToolArtifact | None,
    ) -> tuple[str | None, str | None]:
        """受控 {{claim:id}} LLM 双指标无线物理解读合成器（T4）：引入 5G NR 通信领域知识，严格零裸数字，未通过 verifier 时无缝回退。"""
        if not (self.llm and getattr(self.llm, "is_live", False)):
            return None, "llm_offline"
        if coup_data.get("mode") != "pairwise_coupling":
            return None, "not_pairwise_mode"

        coup_claims = [c for c in claims if c.artifact_id == coup_art.artifact_id]
        if not coup_claims:
            return None, "no_pairwise_claims"

        def _cid(mp: str) -> str | None:
            return claim_index.get((coup_art.artifact_id, mp))

        mx = str(coup_data.get("metric_x") or "")
        my = str(coup_data.get("metric_y") or "")
        field_contexts = {
            mf: self.rt.catalog.get_field_context(mf)
            for mf in (mx, my)
            if mf and self.rt.catalog.get_field_context(mf)
        }
        per_cell_struct: dict[str, Any] = {}
        for ck, cc in (coup_data.get("per_cell") or {}).items():
            per_cell_struct[ck] = {
                "paired_samples": cc.get("paired_samples"),
                "coupling_strength": cc.get("coupling_strength"),
                "direction": cc.get("direction"),
                "trend_pattern": cc.get("trend_pattern"),
                "claims": {
                    k: _cid(f"$.coupling.per_cell.{ck}.{k}")
                    for k in ("spearman_rho", "pearson_r", "x_start_med", "x_end_med", "x_delta", "y_start_med", "y_end_med", "y_delta", "diff_delta", "lead_lag_frames")
                    if _cid(f"$.coupling.per_cell.{ck}.{k}")
                },
            }

        kb_refs: list[str] = []
        if knowledge_art is not None:
            for hit in (knowledge_art.summary_dict.get("hits") or [])[:4]:
                txt = str(hit.get("snippet") or hit.get("content") or "").strip()
                if txt:
                    kb_refs.append(txt[:280])

        structured_input = {
            "question": ctx.question,
            "user_field_definition": self._extract_user_metric_definitions(ctx.question),
            "metric_x": mx,
            "metric_y": my,
            "field_contexts": field_contexts,
            "overall": {
                "paired_samples": coup_data.get("paired_samples"),
                "coupling_strength": coup_data.get("coupling_strength"),
                "direction": coup_data.get("direction"),
                "trend_pattern": coup_data.get("overall_trend_pattern"),
                "claims": {
                    k: _cid(f"$.coupling.{k}")
                    for k in ("spearman_rho", "pearson_r", "x_start_med", "x_end_med", "x_delta", "y_start_med", "y_end_med", "y_delta", "diff_start_med", "diff_end_med", "diff_delta", "lead_lag_frames")
                    if _cid(f"$.coupling.{k}")
                },
            },
            "per_cell": per_cell_struct,
            "first_principle_clues": coup_data.get("first_principle_clues") or [],
            "knowledge_refs": kb_refs,
            "claim_table": [
                {
                    "claim_id": c.claim_id,
                    "label": c.claim_text,
                    "metric_path": c.metric_path,
                    "value": c.value,
                    "unit": c.unit,
                }
                for c in coup_claims[:80]
            ],
        }

        sys_prompt = (
            "你是 5G NR 无线通信物理层与基带维护专家。请结合你的无线通信领域知识（如多径时延扩展 Delay Spread、首径与末径相对跨度、LOS/NLOS 传播切换、上行 TA 闭环定时跟踪、上行功控与链路预算、不同频段绕射与衰落差异等），"
            "严格基于输入 JSON 中的已核验声明表（claim_table）、用户现场字段定义（user_field_definition，优先级最高）与字段字典语义（field_contexts），"
            '输出 JSON: {"report_markdown": "..."}。\n'
            "绝对红线（违反任意一条将被核验器拒绝）：\n"
            "1) 严禁在 report_markdown 中直接写出任何裸数字、差值、百分比、物理换算系数、阈值、帧数或相关系数！\n"
            "2) 所有统计数值必须严格使用 {{claim:cX}} 占位符，且 cX 必须精确来自输入 claim_table 中的 claim_id！\n"
            "3) 章节编号严禁使用阿拉伯数字（如 1. 2.），必须使用中文序号（一、二、三、）与无序列表 `- `。\n"
            "4) 报告结构必须清晰涵盖：一、字段物理语义与分析前提（优先采信 user_field_definition，若 scale 为 null 需诚实声明不臆造换算系数）；"
            "二、全局及分小区定量趋势对照（引用每个小区的相关系数与起止变化声明）；"
            "三、无线物理层综合解读与工程排查建议（深入解释趋势形态在无线传播/信道/算法层面说明了什么问题）。"
        )
        try:
            llm_res = self.llm.chat_json(
                system_prompt=sys_prompt,
                user_prompt=json.dumps(structured_input, ensure_ascii=False),
            )
        except Exception as exc:
            return None, f"llm_call_error: {exc}"

        if not isinstance(llm_res, dict):
            return None, "llm_non_dict_response"

        cand = llm_res.get("report_markdown") or llm_res.get("markdown") or llm_res.get("direct_answer_template")
        if not isinstance(cand, str) or len(cand.strip()) < 20:
            return None, "llm_missing_report_markdown"
        cand = cand.strip()

        if not re.search(r"\{\{\s*claim:[A-Za-z0-9_\-]+\s*\}\}", cand):
            return None, "llm_missing_claim_placeholders"

        _, errs = render_and_verify_direct_answer(cand, claims)
        if errs:
            return None, f"verifier_rejected: {'; '.join(errs)}"

        stripped = re.sub(r"\{\{\s*claim:[A-Za-z0-9_\-]+\s*\}\}", " ", cand)
        _, bare_errs = render_and_verify_direct_answer(stripped, [])
        if bare_errs:
            return None, f"bare_number_rejected: {'; '.join(bare_errs)}"

        return cand, None

    def _synthesize_verified_report(
        self,
        ctx: AnalysisContext,
        artifacts: list[ToolArtifact],
        stop_reason: str,
        causal_context: dict[str, Any] | None = None,
    ) -> FinalReport:
        art_map = {a.artifact_id: a for a in artifacts}
        claims: list[VerifiedClaim] = []
        claim_index: dict[tuple[str, str], str] = {}
        boundaries: list[str] = []
        c_idx = 0

        # 优先收集 joint_l1_l2_analysis / metric_coupling / changepoint_scan / activation_ratio 核心产物断言
        ordered_arts = sorted(
            artifacts,
            key=lambda a: (
                0
                if a.evidence_type
                in (
                    EvidenceType.JOINT_L1_L2_ANALYSIS,
                    EvidenceType.METRIC_COUPLING,
                    EvidenceType.CHANGEPOINT_SCAN,
                    EvidenceType.ACTIVATION_RATIO,
                )
                else 1
            ),
        )
        for a in ordered_arts:
            boundaries.extend(a.limitations)
            for mp, cm in a.claimable_metrics.items():
                if cm.coverage_status in ("partial", "unknown") and cm.is_exact_ratio:
                    boundaries.append(f"{a.artifact_id} 覆盖受限 ({cm.coverage_status})，按规范禁报精确比率 {cm.label}")
                    continue
                if cm.value is None:
                    continue
                c_idx += 1
                cid = f"c{c_idx}"
                claims.append(
                    VerifiedClaim(
                        claim_id=cid,
                        claim_text=cm.label or mp,
                        artifact_id=a.artifact_id,
                        metric_path=mp,
                        value=cm.value,
                        unit=cm.unit,
                        evidence_kind="fact",
                    )
                )
                claim_index[(a.artifact_id, mp)] = cid
                if len(claims) >= 900:
                    break
            if len(claims) >= 900:
                break

        # 提取任意产物携带的数据集实际覆盖时间范围，用于时间过滤 0 命中或未识别时间告警时提供参照
        actual_time_range = None
        for a in artifacts:
            atr_cand = a.summary_dict.get("actual_time_range") or (
                (a.summary_dict.get("changepoint_scan") or {}).get("actual_time_range")
            )
            if atr_cand:
                actual_time_range = atr_cand
                break

        prefix_notes: list[str] = []
        if ctx.intent.inherited_from_context and ctx.intent.target_metrics:
            prefix_notes.append(f"延续会话上下文（目标指标：{', '.join(ctx.intent.target_metrics)}）")
        if ctx.scope.wall_time_range is not None:
            ts0, ts1 = ctx.scope.wall_time_range
            if ts0 and ts1:
                tf_txt = f"时间过滤：{ts0} ~ {ts1}"
            elif ts0:
                tf_txt = f"时间过滤：{ts0} 之后"
            elif ts1:
                tf_txt = f"时间过滤：{ts1} 之前"
            else:
                tf_txt = ""
            if tf_txt:
                if ctx.intent.time_parse_note:
                    tf_txt += f"（{ctx.intent.time_parse_note}）"
                    boundaries.append(f"时间解析说明：{ctx.intent.time_parse_note}")
                prefix_notes.append(tf_txt)
        if ctx.subject_assertion:
            prefix_notes.append(f"已沿用前提「{ctx.subject_assertion}」")
        prefix = f"（{'；'.join(prefix_notes)}）" if prefix_notes else ""

        unparsed_warn_prefix = ""
        if ctx.intent.unparsed_time_warning:
            atr_hint = f"；当前数据集实际覆盖时间范围：{actual_time_range[0]} ~ {actual_time_range[1]}" if actual_time_range else ""
            full_warn = f"{ctx.intent.unparsed_time_warning}{atr_hint}"
            boundaries.append(f"未识别时间过滤提示：{full_warn}")
            unparsed_warn_prefix = f"【时间未识别提示：{full_warn}】"

        # 针对变点/突变诊断构建“何时（墙钟时间+SFN+slot）+ 哪小区 + 怎么变（前值→后值）+ 同帧对照小区 + 跨小区同帧分歧”的结构化回答
        joint_art = next((a for a in artifacts if a.evidence_type == EvidenceType.JOINT_L1_L2_ANALYSIS), None)
        coup_art = next((a for a in artifacts if a.evidence_type == EvidenceType.METRIC_COUPLING), None)
        cp_art = next((a for a in artifacts if a.evidence_type == EvidenceType.CHANGEPOINT_SCAN), None)
        cp_data = (cp_art.summary_dict.get("changepoint_scan") or {}) if cp_art else {}
        cps = cp_data.get("changepoints") or []
        divs = cp_data.get("cross_cell_divergences") or []

        def _build_div_note() -> str:
            if not cp_art or not divs:
                return ""
            div_clauses: list[str] = []
            for j, dv in enumerate(divs[:3]):
                cid_va = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].val_a"))
                cid_vb = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].val_b"))
                cid_ad = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].abs_diff"))
                cid_md = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].median_abs_diff"))
                if cid_va and cid_vb and cid_ad and cid_md:
                    med_suffix = f"（全时段同帧差值中位数 {{{{claim:{cid_md}}}}}）" if j == 0 else ""
                    div_clauses.append(
                        f"{dv['wall_time']} (SFN {dv['sfn']}) 小区 {dv['cell_a']} 为 {{{{claim:{cid_va}}}}}、"
                        f"小区 {dv['cell_b']} 为 {{{{claim:{cid_vb}}}}}，同帧差值 {{{{claim:{cid_ad}}}}}{med_suffix}"
                    )
            if not div_clauses:
                return ""
            if len(div_clauses) == 1:
                return f"\n\n**跨小区同帧分歧**\n- 最大差距出现在 {div_clauses[0]}"
            return "\n\n**跨小区同帧最大差距与代表分歧**\n" + "\n".join(f"- {c}" for c in div_clauses)

        act_art = next((a for a in artifacts if a.evidence_type == EvidenceType.ACTIVATION_RATIO), None)

        if joint_art is not None:
            jd = joint_art.summary_dict or {}
            n_charts = len(jd.get("generated_chart_artifact_ids") or [])
            flag_col_j = str(jd.get("feature_flag_field") or "codeUsrSpfFlag")

            def _jc(mp: str) -> str | None:
                cid = claim_index.get((joint_art.artifact_id, mp))
                return f"{{{{claim:{cid}}}}}" if cid else None

            def _sort_ambr_num(keys_it: Any) -> list[str]:
                def _k(v: Any) -> tuple[int, float, str]:
                    s = str(v).strip()
                    try:
                        return (0, float(s), s)
                    except ValueError:
                        return (1, 0.0, s)

                return sorted((str(x).strip() for x in (keys_it or [])), key=_k)

            def _fmt_ambr_tags(aks: list[str]) -> str:
                return "、".join(f"`AMBR={a}`" for a in aks)

            def _build_unmatched_l1_notes(ds_dict_in: dict[str, Any]) -> list[str]:
                notes: list[str] = []
                for did_u, dobj_u in ds_dict_in.items():
                    d_lbl_u = dobj_u.get("label") or did_u
                    ca_u = dobj_u.get("l1_coverage_audit") or {}
                    no_match_list = ca_u.get("no_srs_match_ambrs") or []
                    all_null_list = ca_u.get("flag_all_null_ambrs") or []
                    c_no_m = _jc(f"$.datasets.{did_u}.l1_coverage_audit.no_srs_match_count")
                    c_all_n = _jc(f"$.datasets.{did_u}.l1_coverage_audit.flag_all_null_count")
                    if no_match_list:
                        cnt_txt = c_no_m or f"{len(no_match_list)} 个AMBR"
                        notes.append(
                            f"- 「{d_lbl_u}」有 {cnt_txt} 在 L1 SRS 跟踪中**无匹配样本**，无法计算 `{flag_col_j}` 生效比例：{_fmt_ambr_tags(no_match_list)}"
                        )
                    if all_null_list:
                        cnt_txt = c_all_n or f"{len(all_null_list)} 个AMBR"
                        notes.append(
                            f"- 「{d_lbl_u}」有 {cnt_txt} 虽匹配到 SRS 行，但 `{flag_col_j}` **非空有效样本为 0（全 NULL 或全 DTX）**，无法计算非空生效比例：{_fmt_ambr_tags(all_null_list)}"
                        )
                return notes

            if not jd.get("available"):
                tpl = f"{unparsed_warn_prefix}{prefix}当前会话缺少 L2 537 跟踪数据，请先挂载 537 CSV 后执行联合分析。"
            elif jd.get("focus_mode") == "feature_activation" or ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT:
                # V-42：按 AMBR 拆解特性生效比例专向报告（主口径=非空有效样本，杜绝 NULL 稀释，全量列出所有 AMBR 并显式声明无 SRS 匹配样本）
                ds_dict = jd.get("datasets") or {}
                sections: list[str] = []

                if jd.get("mode") == "ab_aligned" and jd.get("ab_comparison"):
                    ab = jd["ab_comparison"]
                    common = _sort_ambr_num(ab.get("common_ambrs") or [])
                    la, lb = ab.get("label_a") or "Arm A", ab.get("label_b") or "Arm B"
                    ds_keys_ab = list(ds_dict.keys())
                    did_a = ds_keys_ab[0] if len(ds_keys_ab) >= 1 else ""
                    did_b = ds_keys_ab[1] if len(ds_keys_ab) >= 2 else ""
                    if common:
                        tbl_lines = [
                            f"**共有 AMBR 跨组 `{flag_col_j}` 非空有效生效比例对比（{la} vs {lb}）**",
                            f"| AMBR | {la} 非空生效比例 | {la} ON/非空 (NULL) | {lb} 非空生效比例 | {lb} ON/非空 (NULL) | 跨组变化 Δ |",
                            "| --- | --- | --- | --- | --- | --- |",
                        ]
                        for ak in common:
                            ca_val = _jc(f"$.datasets.{did_a}.l1_summary.{ak}.feature_activation_ratio_pct")
                            cb_val = _jc(f"$.datasets.{did_b}.l1_summary.{ak}.feature_activation_ratio_pct")
                            c_delta = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.delta")
                            sa_obj = ((ds_dict.get(did_a) or {}).get("l1_summary") or {}).get(ak) or {}
                            sb_obj = ((ds_dict.get(did_b) or {}).get("l1_summary") or {}).get(ak) or {}

                            def _fmt_arm_cell(did_x: str, s_obj: dict[str, Any], c_pct: str | None) -> tuple[str, str]:
                                st_x = str(s_obj.get("l1_match_status") or "no_srs_match")
                                if st_x == "no_srs_match":
                                    return "无SRS匹配", "无SRS匹配样本"
                                if st_x == "matched_flag_all_null":
                                    c_n_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_null_cnt")
                                    return "标志位全空", f"NULL={c_n_x}" if c_n_x else "全NULL/全DTX"
                                c_on_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_on_cnt")
                                c_nn_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_non_null_cnt")
                                c_nl_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_null_cnt")
                                c_np_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_null_ratio_pct")
                                cnt_s = f"{c_on_x}/{c_nn_x}" if (c_on_x and c_nn_x) else "—"
                                if int(s_obj.get("feature_null_cnt") or 0) > 0 and c_nl_x:
                                    np_s = f", 占{c_np_x}" if c_np_x else ""
                                    cnt_s += f" (NULL={c_nl_x}{np_s})"
                                return (c_pct or "—"), cnt_s

                            pa_txt, da_txt = _fmt_arm_cell(did_a, sa_obj, ca_val)
                            pb_txt, db_txt = _fmt_arm_cell(did_b, sb_obj, cb_val)
                            tbl_lines.append(f"| AMBR={ak} | {pa_txt} | {da_txt} | {pb_txt} | {db_txt} | {c_delta or '—'} |")
                        sections.append("\n".join(tbl_lines))

                for did, dobj in ds_dict.items():
                    d_lbl = dobj.get("label") or did
                    ca = dobj.get("l1_coverage_audit") or {}
                    c_tot = _jc(f"$.datasets.{did}.l1_coverage_audit.total_ambr_count")
                    c_ok = _jc(f"$.datasets.{did}.l1_coverage_audit.matched_with_flag_count")
                    c_an = _jc(f"$.datasets.{did}.l1_coverage_audit.flag_all_null_count")
                    c_nm = _jc(f"$.datasets.{did}.l1_coverage_audit.no_srs_match_count")

                    all_ambrs = _sort_ambr_num(((dobj.get("ambr_mapping") or {}).get("ambrs") or {}).keys())
                    l1_sum_map = dobj.get("l1_summary") or {}
                    ambr_map_raw = (dobj.get("ambr_mapping") or {}).get("ambrs") or {}

                    ov_parts = []
                    if c_tot:
                        ov_parts.append(f"共识别 {c_tot} AMBR")
                    if c_ok:
                        ov_parts.append(f"具备有效非空标志位 {c_ok}")
                    if c_an and int(ca.get("flag_all_null_count") or 0) > 0:
                        ov_parts.append(f"SRS匹配但标志位全空 {c_an}")
                    if c_nm:
                        ov_parts.append(f"L1 SRS 无匹配样本 {c_nm}")

                    ds_lines = [
                        f"**数据集「{d_lbl}」各 AMBR `{flag_col_j}` 生效比例明细**（{'；'.join(ov_parts)}）",
                        "| AMBR | SRS 匹配行 | 非空有效行 (ON / OFF) | NULL 空行 (占比) | 非空生效比例（主口径） | 含空参考比例 | 匹配状态 |",
                        "| --- | --- | --- | --- | --- | --- | --- |",
                    ]
                    for ak in all_ambrs:
                        sa = l1_sum_map.get(ak) or {}
                        st = str(sa.get("l1_match_status") or "no_srs_match")
                        c_srs_r = _jc(f"$.datasets.{did}.l1_summary.{ak}.matched_srs_rows")
                        c_nn = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_non_null_cnt")
                        c_on = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_on_cnt")
                        c_off = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_off_cnt")
                        c_nl = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_null_cnt")
                        c_np = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_null_ratio_pct")
                        c_act = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_pct")
                        c_incl = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_incl_null_pct")

                        if st == "no_srs_match":
                            ds_lines.append(
                                f"| AMBR={ak} | {c_srs_r or '0 条'} | — | — | **—** | — | 无 SRS 匹配样本 |"
                            )
                        elif st == "matched_flag_all_null":
                            nl_cell = f"{c_nl} ({c_np})" if (c_nl and c_np) else (c_nl or "全空")
                            ds_lines.append(
                                f"| AMBR={ak} | {c_srs_r or '—'} | 0 条 | {nl_cell} | **—** | {c_incl or '—'} | 标志位全空(NULL)/全DTX |"
                            )
                        elif st == "flag_col_missing":
                            ds_lines.append(
                                f"| AMBR={ak} | {c_srs_r or '—'} | — | — | **—** | — | 缺少标志位列 |"
                            )
                        else:
                            nn_cell = f"{c_nn}（ON={c_on} / OFF={c_off}）" if (c_nn and c_on and c_off) else (c_nn or "—")
                            nl_cell = f"{c_nl} ({c_np})" if (c_nl and c_np) else (c_nl or "0 条")
                            st_txt = "正常（已剔除NULL）" if int(sa.get("feature_null_cnt") or 0) > 0 else "正常"
                            ds_lines.append(
                                f"| AMBR={ak} | {c_srs_r or '—'} | {nn_cell} | {nl_cell} | **{c_act or '—'}** | {c_incl or '—'} | {st_txt} |"
                            )
                    sections.append("\n".join(ds_lines))

                    # 显式声明无 SRS 匹配样本的 AMBR 及其关联 CRNTI
                    no_match_aks = ca.get("no_srs_match_ambrs") or []
                    all_null_aks = ca.get("flag_all_null_ambrs") or []
                    decl_lines: list[str] = []
                    if no_match_aks:
                        item_descs: list[str] = []
                        for ak_nm in no_match_aks:
                            crntis_nm = (ambr_map_raw.get(ak_nm) or {}).get("crnti_list") or []
                            c_tags = "、".join(f"CRNTI={c}" for c in crntis_nm[:4])
                            if len(crntis_nm) > 4:
                                c_tags += "等"
                            item_descs.append(f"`AMBR={ak_nm}`（{c_tags or '无CRNTI'}）")
                        decl_lines.append(
                            f"- **L1 SRS 无匹配样本（共 {c_nm or f'{len(no_match_aks)} 个AMBR'}）**："
                            + "；".join(item_descs)
                            + f" —— 上述 AMBR 在 537 跟踪中存在，但其关联 CRNTI 在 L1 SRS 有效跟踪中无任何匹配记录，因此无法计算 `{flag_col_j}` 生效比例。"
                        )
                    if all_null_aks:
                        decl_lines.append(
                            f"- **SRS 匹配但标志位全空/全 DTX（共 {c_an or f'{len(all_null_aks)} 个AMBR'}）**："
                            + _fmt_ambr_tags(all_null_aks)
                            + f" —— 虽匹配到 SRS 行，但 `{flag_col_j}` 非空有效样本为 0，按非空口径不报 0% 以避免 NULL 稀释误导。"
                        )
                    if decl_lines:
                        sections.append(f"**「{d_lbl}」未匹配 / 标志位全空 AMBR 显式声明**\n" + "\n".join(decl_lines))

                tpl = (
                    f"{unparsed_warn_prefix}{prefix}已完成按 AMBR 拆解的 `{flag_col_j}` 特性生效比例审计"
                    f"（主口径 = **非空有效样本生效比例 = ON / 非空有效样本**，已剔除 DTX 与 `NULL` 空值，杜绝 NULL 稀释；"
                    f"同时保留含空全量参考比例供核对，并全量覆盖所有 AMBR 与无 SRS 匹配声明，产出 {n_charts} 张专向对比图）：\n\n"
                    + "\n\n".join(sections)
                )
            elif jd.get("mode") == "ab_aligned" and jd.get("ab_comparison"):
                ab = jd["ab_comparison"]
                common = _sort_ambr_num(ab.get("common_ambrs") or [])
                la, lb = ab.get("label_a") or "Arm A", ab.get("label_b") or "Arm B"
                ds_dict = jd.get("datasets") or {}
                ds_keys_ab = list(ds_dict.keys())
                did_a = ds_keys_ab[0] if len(ds_keys_ab) >= 1 else ""
                did_b = ds_keys_ab[1] if len(ds_keys_ab) >= 2 else ""
                ambr_blocks: list[str] = []
                for ak in common[:10]:
                    c_se_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.a")
                    c_se_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.b")
                    c_se_rel = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.rel_pct")
                    c_srs_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.srs_weight_ratio_pct.a")
                    c_srs_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.srs_weight_ratio_pct.b")
                    c_su_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.su_ratio_pct.a")
                    c_su_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.su_ratio_pct.b")
                    c_rk_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_schRank.a")
                    c_rk_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_schRank.b")
                    c_mcs_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_tb0SchMcs.a")
                    c_mcs_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_tb0SchMcs.b")
                    c_act_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.a")
                    c_act_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.b")
                    c_rsrp_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_usrRsrp.a")
                    c_rsrp_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_usrRsrp.b")
                    c_sinr_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_preSinr.a")
                    c_sinr_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_preSinr.b")
                    c_bf_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_instBfSinrGain_0.a")
                    c_bf_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_instBfSinrGain_0.b")
                    c_rho_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_cheReliaRho_0_norm.a")
                    c_rho_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_cheReliaRho_0_norm.b")

                    l2_segs: list[str] = []
                    if c_se_a and c_se_b:
                        r_txt = f"（相对变化 {c_se_rel}）" if c_se_rel else ""
                        l2_segs.append(f"谱效 {c_se_a} → {c_se_b}{r_txt}")
                    if c_srs_a and c_srs_b:
                        l2_segs.append(f"SRS权占比 {c_srs_a}% → {c_srs_b}%")
                    if c_su_a and c_su_b:
                        l2_segs.append(f"SU占比 {c_su_a}% → {c_su_b}%")
                    if c_rk_a and c_rk_b:
                        l2_segs.append(f"均值 schRank {c_rk_a} → {c_rk_b}")
                    if c_mcs_a and c_mcs_b:
                        l2_segs.append(f"均值 tb0SchMcs {c_mcs_a} → {c_mcs_b}")

                    l1_segs: list[str] = []
                    sa_cur = ((ds_dict.get(did_a) or {}).get("l1_summary") or {}).get(ak) or {}
                    sb_cur = ((ds_dict.get(did_b) or {}).get("l1_summary") or {}).get(ak) or {}
                    if c_act_a and c_act_b:
                        null_hint = ""
                        if int(sa_cur.get("feature_null_cnt") or 0) > 0 or int(sb_cur.get("feature_null_cnt") or 0) > 0:
                            null_hint = "（非空有效口径，已剔除NULL）"
                        l1_segs.append(f"特性生效比例 {c_act_a}% → {c_act_b}%{null_hint}")
                    else:
                        st_a = str(sa_cur.get("l1_match_status") or "no_srs_match")
                        st_b = str(sb_cur.get("l1_match_status") or "no_srs_match")
                        if st_a != "matched_with_flag" or st_b != "matched_with_flag":
                            l1_segs.append(
                                f"特性生效比例（{la}: {c_act_a + '%' if c_act_a else ('无SRS匹配' if st_a == 'no_srs_match' else '标志位全空')} / "
                                f"{lb}: {c_act_b + '%' if c_act_b else ('无SRS匹配' if st_b == 'no_srs_match' else '标志位全空')}）"
                            )
                    if c_rsrp_a and c_rsrp_b:
                        l1_segs.append(f"均值 usrRsrp {c_rsrp_a} → {c_rsrp_b} dBm")
                    if c_sinr_a and c_sinr_b:
                        l1_segs.append(f"均值 preSinr {c_sinr_a} → {c_sinr_b} dB")
                    if c_bf_a and c_bf_b:
                        l1_segs.append(f"均值 instBfSinrGain[0] {c_bf_a} → {c_bf_b} dB")
                    if c_rho_a and c_rho_b:
                        l1_segs.append(f"均值 cheReliaRho[0]/32767 {c_rho_a} → {c_rho_b}")

                    lines_a = [f"**AMBR={ak}（{la} vs {lb}）**"]
                    if l2_segs:
                        lines_a.append("- **L2 537 调度**：" + "；".join(l2_segs))
                    if l1_segs:
                        lines_a.append("- **L1 SRS 测量**：" + "；".join(l1_segs))
                    ambr_blocks.append("\n".join(lines_a))

                unmatched_notes = _build_unmatched_l1_notes(ds_dict)
                if unmatched_notes:
                    ambr_blocks.append("**L1 SRS 匹配覆盖声明**\n" + "\n".join(unmatched_notes))

                if ambr_blocks:
                    tpl = (
                        f"{unparsed_warn_prefix}{prefix}已完成 L2 537 + L1 SRS 5 步联合对照分析"
                        f"（按 `schErrCode=0x0` & `DRB` 筛选，共拉齐 {len(common)} 个AMBR，产出 {n_charts} 张拉齐对比图，含 `bwpId` 切换与 `bwpReConfigFlag=1` 竖虚线）：\n\n"
                        + "\n\n".join(ambr_blocks)
                    )
                else:
                    tpl = f"{unparsed_warn_prefix}{prefix}两组数据间未匹配到相同 AMBR，严禁跨不同用户强行拉齐，请核对两份 537 跟踪的用户 AMBR 配置。"
            else:
                ds_dict = jd.get("datasets") or {}
                ds_blocks_j: list[str] = []
                for did, dobj in ds_dict.items():
                    d_lbl = dobj.get("label") or did
                    ambrs = _sort_ambr_num(((dobj.get("ambr_mapping") or {}).get("ambrs") or {}).keys() or (dobj.get("l2_kpis") or {}).keys())
                    l1_sum_map = dobj.get("l1_summary") or {}
                    for ak in ambrs[:10]:
                        c_se = _jc(f"$.datasets.{did}.l2_kpis.{ak}.spectral_efficiency")
                        c_srs = _jc(f"$.datasets.{did}.l2_kpis.{ak}.srs_weight_ratio_pct")
                        c_pmi = _jc(f"$.datasets.{did}.l2_kpis.{ak}.pmi_weight_ratio_pct")
                        c_ol = _jc(f"$.datasets.{did}.l2_kpis.{ak}.openloop_weight_ratio_pct")
                        c_su = _jc(f"$.datasets.{did}.l2_kpis.{ak}.su_ratio_pct")
                        c_act = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_pct")
                        c_nl = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_null_cnt")
                        c_rsrp = _jc(f"$.datasets.{did}.l1_summary.{ak}.mean_usrRsrp")
                        c_sinr = _jc(f"$.datasets.{did}.l1_summary.{ak}.mean_preSinr")
                        c_ni = _jc(f"$.datasets.{did}.l1_summary.{ak}.mean_srsUeNiDb")
                        crnti_cnt = len(((dobj.get("ambr_mapping") or {}).get("ambrs") or {}).get(ak, {}).get("crnti_list") or [])
                        l2_s = [f"关联 {crnti_cnt} 个 crnti"]
                        if c_se:
                            l2_s.append(f"谱效 {c_se}")
                        if c_srs and c_pmi and c_ol:
                            l2_s.append(f"权值占比 SRS={c_srs} / PMI={c_pmi} / OPENLOOP={c_ol}")
                        if c_su:
                            l2_s.append(f"SU占比 {c_su}")
                        l1_s: list[str] = []
                        sa_cur = l1_sum_map.get(ak) or {}
                        st_cur = str(sa_cur.get("l1_match_status") or "no_srs_match")
                        if c_act:
                            nl_hint = f"（非空口径，已剔除 NULL {c_nl}）" if (int(sa_cur.get("feature_null_cnt") or 0) > 0 and c_nl) else "（非空口径）"
                            l1_s.append(f"特性生效比例 {c_act}{nl_hint}")
                        elif st_cur == "no_srs_match":
                            l1_s.append("特性生效比例：无 L1 SRS 匹配样本")
                        elif st_cur == "matched_flag_all_null":
                            l1_s.append("特性生效比例：标志位全空(NULL)/全DTX 无法计算")
                        if c_rsrp and c_sinr and c_ni:
                            l1_s.append(f"均值 usrRsrp={c_rsrp}、preSinr={c_sinr}、srsUeNiDb={c_ni}")
                        b_lines = [f"**「{d_lbl}」AMBR={ak}**", "- **L2 537 调度**：" + "；".join(l2_s)]
                        if l1_s:
                            b_lines.append("- **L1 SRS 测量**：" + "；".join(l1_s))
                        ds_blocks_j.append("\n".join(b_lines))

                unmatched_notes = _build_unmatched_l1_notes(ds_dict)
                if unmatched_notes:
                    ds_blocks_j.append("**L1 SRS 匹配覆盖声明**\n" + "\n".join(unmatched_notes))

                tpl = (
                    f"{unparsed_warn_prefix}{prefix}已完成 L2 537 + L1 SRS 联合分析"
                    f"（步骤 1~4，筛选 `schErrCode=0x0` & `DRB`，产出 {n_charts} 张标准时序图，含 `bwpId` 切换与 `bwpReConfigFlag=1` 竖虚线）：\n\n"
                    + "\n\n".join(ds_blocks_j)
                )
        elif coup_art is not None and ctx.intent.primary_intent == PrimaryIntent.METRIC_COUPLING:
            coup_data = coup_art.summary_dict.get("coupling") or {}
            c_ctx = causal_context if causal_context is not None else {}

            def _cc(mp: str) -> str | None:
                cid = claim_index.get((coup_art.artifact_id, mp))
                return f"{{{{claim:{cid}}}}}" if cid else None

            if coup_data.get("mode") == "co_moving_scan":
                det_tpl = self._build_deterministic_causal_report(
                    ctx=ctx,
                    coup_art=coup_art,
                    coup_data=coup_data,
                    claim_index=claim_index,
                    causal_context=c_ctx,
                    unparsed_warn_prefix=unparsed_warn_prefix,
                    prefix=prefix,
                )
                llm_tpl, fb_reason = self._try_controlled_llm_causal_synthesis(
                    ctx=ctx,
                    coup_art=coup_art,
                    coup_data=coup_data,
                    claims=claims,
                    claim_index=claim_index,
                    causal_context=c_ctx,
                )
                if llm_tpl is not None:
                    tpl = f"{unparsed_warn_prefix}{prefix}{llm_tpl}" if (unparsed_warn_prefix or prefix) else llm_tpl
                    c_ctx["llm_synthesis_used"] = True
                    c_ctx["llm_synthesis_fallback_reason"] = None
                else:
                    tpl = det_tpl
                    c_ctx["llm_synthesis_used"] = False
                    if fb_reason:
                        c_ctx["llm_synthesis_fallback_reason"] = fb_reason
                        if fb_reason.startswith(("verifier_rejected", "bare_number_rejected")):
                            self.rt.logger.emit(
                                "agent_trace",
                                "llm_causal_synthesis_fallback",
                                {"analysis_id": ctx.analysis_id, "reason": fb_reason},
                            )
            else:
                kb_art = next((a for a in artifacts if a.evidence_type == EvidenceType.KNOWLEDGE_RETRIEVAL), None)
                det_pair_tpl = self._build_deterministic_pairwise_coupling_report(
                    ctx=ctx,
                    coup_art=coup_art,
                    coup_data=coup_data,
                    claim_index=claim_index,
                    knowledge_art=kb_art,
                    unparsed_warn_prefix=unparsed_warn_prefix,
                    prefix=prefix,
                )
                llm_pair_tpl, fb_pair_reason = self._try_controlled_llm_pairwise_synthesis(
                    ctx=ctx,
                    coup_art=coup_art,
                    coup_data=coup_data,
                    claims=claims,
                    claim_index=claim_index,
                    knowledge_art=kb_art,
                )
                if llm_pair_tpl is not None:
                    tpl = f"{unparsed_warn_prefix}{prefix}{llm_pair_tpl}" if (unparsed_warn_prefix or prefix) else llm_pair_tpl
                    c_ctx["llm_synthesis_used"] = True
                    c_ctx["llm_synthesis_fallback_reason"] = None
                else:
                    tpl = det_pair_tpl
                    c_ctx["llm_synthesis_used"] = False
                    if fb_pair_reason:
                        c_ctx["llm_synthesis_fallback_reason"] = fb_pair_reason
                        if fb_pair_reason.startswith(("verifier_rejected", "bare_number_rejected")):
                            self.rt.logger.emit(
                                "agent_trace",
                                "llm_pairwise_synthesis_fallback",
                                {"analysis_id": ctx.analysis_id, "reason": fb_pair_reason},
                            )
        elif cp_art is not None:
            metric_name = cp_data.get("metric") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标")
            div_note = _build_div_note()
            total_det = int(cp_data.get("total_detected_changepoints") or len(cps))
            bucket_map = cp_data.get("time_bucket_summary") or {}

            def _cpc(mp: str) -> str | None:
                cid = claim_index.get((cp_art.artifact_id, mp))
                return f"{{{{claim:{cid}}}}}" if cid else None

            if cps:
                ev_lines: list[str] = []
                for i, ev in enumerate(cps[:12]):
                    cid_b = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_before"))
                    cid_a = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_after"))
                    cid_d = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].step_delta"))
                    if cid_b and cid_a and cid_d:
                        osc_note = "，随后短时快速震荡回落" if ev.get("post_oscillation") else ""
                        ev_lines.append(
                            f"- 小区 {ev['cell_key']} 于 {ev['wall_time']} (SFN {ev['sfn']}, slot={ev['radio_slot']}) "
                            f"发生{ev['pattern']}（{{{{claim:{cid_b}}}}} → {{{{claim:{cid_a}}}}}，跳变 {{{{claim:{cid_d}}}}}{osc_note}）"
                        )
                asym_block = ""
                if cp_data.get("has_same_frame_asymmetric_changepoint"):
                    stable_cells = [c["cell_key"] for c in (cp_data.get("cell_summaries") or []) if c.get("stable")]
                    if stable_cells:
                        asym_block = f"\n\n**跨小区同帧对照**\n- 同帧期其他小区（{', '.join(stable_cells)}）保持平稳无突变，确认存在跨小区同帧不对称突变。"

                # T2 双口径精确计数：去重聚类独立事件数（持续阶跃 + 孤立尖峰）+ 分小区次数 + 原始逐帧跳变总数
                c_ep = _cpc("$.changepoint_scan.event_cluster_count")
                c_sust = _cpc("$.changepoint_scan.sustained_step_episode_count")
                c_spike = _cpc("$.changepoint_scan.isolated_spike_episode_count")
                c_raw = _cpc("$.changepoint_scan.total_detected_changepoints")
                cell_ep_map = cp_data.get("cell_episode_counts") or {}
                cell_ep_parts = [
                    f"小区 {ck} {c_ce}"
                    for ck in sorted(cell_ep_map.keys())[:10]
                    if (c_ce := _cpc(f"$.changepoint_scan.cell_episode_counts.{ck}.total_episodes"))
                ]
                cell_ep_txt = f"；分小区独立事件：{'、'.join(cell_ep_parts)}" if cell_ep_parts else ""
                if c_ep and c_sust and c_spike and c_raw:
                    header_cnt = (
                        f"`{metric_name}` 共识别 {c_ep}独立突变事件（同小区 160 ms 冷却窗口去重聚类："
                        f"持续阶跃/平台转移 {c_sust}、单帧/孤立毛刺 {c_spike}；对应 {c_raw}显著突变{cell_ep_txt}）"
                    )
                else:
                    header_cnt = f"`{metric_name}` 共检出 {total_det} 处显著突变"
                if total_det > len(cps):
                    b_txt = "、".join(f"{k} 段 {v} 次" for k, v in bucket_map.items())
                    header_cnt += f"（按时间分段与平台显著性精选展示 {len(cps)} 处代表事件；分时段原始跳变分布：{b_txt}）"
                tpl = (
                    f"{unparsed_warn_prefix}{prefix}{header_cnt}：\n"
                    + "\n".join(ev_lines)
                    + asym_block
                    + div_note
                )
            elif int(cp_data.get("total_samples") or 0) == 0:
                atr = cp_data.get("actual_time_range") or actual_time_range
                atr_txt = f"，当前数据集实际覆盖时间范围为 {atr[0]} ~ {atr[1]}" if atr else ""
                tpl = f"{unparsed_warn_prefix}{prefix}`{metric_name}` 在指定时间/过滤范围内命中 0 条样本{atr_txt}，请核对时间点后重试。"
            else:
                n_obs = int(cp_data.get("total_samples") or 0)
                otr = cp_data.get("observed_time_range")
                otr_txt = f"（观测时间 {otr[0]} ~ {otr[1]}，共 {n_obs} 条样本）" if otr else f"（共 {n_obs} 条样本）"
                tpl = f"{unparsed_warn_prefix}{prefix}`{metric_name}` 在指定范围内未检出显著阶跃突变{otr_txt}，整体走势平稳。{div_note}"
        elif act_art is not None:
            act_map = act_art.summary_dict.get("activation") or {}
            ds_labels = act_art.summary_dict.get("dataset_labels") or {}
            flag_col = act_art.summary_dict.get("flag_field") or "codeUsrSpfFlag"
            asks_off_reason = bool(re.search(r"(未生效|不生效|OFF|原因|为什么)", ctx.question, re.IGNORECASE))
            ds_blocks: list[str] = []
            for did, ar in act_map.items():
                d_label = ds_labels.get(did) or did

                def _c(mp: str) -> str | None:
                    cid = claim_index.get((act_art.artifact_id, mp))
                    return f"{{{{claim:{cid}}}}}" if cid else None

                fn = ar.get("funnel") or {}
                c_raw = _c(f"$.activation.{did}.funnel.raw_total_rows")
                c_drop = _c(f"$.activation.{did}.funnel.dropped_flow_rows")
                c_valid = _c(f"$.activation.{did}.funnel.valid_flow_rows")
                c_dtx = _c(f"$.activation.{did}.funnel.dtx_excluded_rows")
                c_eval = _c(f"$.activation.{did}.funnel.evaluated_rows")
                c_on = _c(f"$.activation.{did}.funnel.flag_on_cnt")
                c_off = _c(f"$.activation.{did}.funnel.flag_off_cnt")
                c_null = _c(f"$.activation.{did}.funnel.flag_null_cnt")
                c_other = _c(f"$.activation.{did}.funnel.flag_other_cnt")
                c_on_pct = _c(f"$.activation.{did}.funnel.observed_on_pct")
                c_off_pct = _c(f"$.activation.{did}.funnel.observed_off_pct")
                c_null_pct = _c(f"$.activation.{did}.funnel.observed_null_pct")

                seg_bullets: list[str] = []
                if c_raw and c_drop and c_valid:
                    dtx_txt = f"，DTX 剔除 {c_dtx}，实际纳入统计 {c_eval}" if (int(fn.get("dtx_excluded_rows") or 0) > 0 and c_dtx and c_eval) else ""
                    seg_bullets.append(
                        f"- **数据漏斗**：原始总数据 {c_raw}，流控/异常过滤 {c_drop}，流控处理后有效数据 {c_valid}{dtx_txt}"
                    )

                if not ar.get("available"):
                    null_txt = f"（等效标志位为空（NULL）{c_null}，无生效记录）" if c_null else ""
                    seg_bullets.append(f"- **生效标志位（`{flag_col}`）**：在当前数据集中缺失或全为空{null_txt}")
                    sw = ar.get("switch_summary") or {}
                    if sw:
                        c_sw_on = _c(f"$.activation.{did}.switch_summary.switch_on_cnt")
                        c_sw_off = _c(f"$.activation.{did}.switch_summary.switch_off_cnt")
                        c_sw_null = _c(f"$.activation.{did}.switch_summary.switch_null_cnt")
                        if c_sw_on and c_sw_off and c_sw_null:
                            seg_bullets.append(
                                f"- **特性开关（`srsSpfSwitch`）**：开启 {c_sw_on}、关闭 {c_sw_off}、为空 {c_sw_null}"
                            )
                    ds_blocks.append(f"**数据集「{d_label}」SPF（`{flag_col}`）生效情况**\n" + "\n".join(seg_bullets))
                    continue

                c_rnd_on = _c(f"$.activation.{did}.sounding_round.on_cnt")
                c_rnd_tot = _c(f"$.activation.{did}.sounding_round.total")
                c_rnd_off = _c(f"$.activation.{did}.sounding_round.off_cnt")
                c_rnd_unk = _c(f"$.activation.{did}.sounding_round.unknown_cnt")
                c_seg_on = _c(f"$.activation.{did}.segment.on_cnt")
                c_seg_tot = _c(f"$.activation.{did}.segment.total")
                c_rec_ratio = _c(f"$.activation.{did}.record.on_ratio")
                c_rnd_ratio = _c(f"$.activation.{did}.sounding_round.on_ratio")
                if c_on and c_off and c_null:
                    other_txt = f"、其他异常枚举值 {c_other}" if (int(fn.get("flag_other_cnt") or 0) > 0 and c_other) else ""
                    obs_scope = "（已观测有效样本内占比）" if ar.get("coverage_status") == "partial" else ""
                    on_p = f"（占 {c_on_pct}）" if c_on_pct else ""
                    off_p = f"（占 {c_off_pct}）" if c_off_pct else ""
                    null_p = f"（占 {c_null_pct}）" if c_null_pct else ""
                    ratio_txt = f"（条目级生效占比 {c_rec_ratio}）" if c_rec_ratio else ""
                    seg_bullets.append(
                        f"- **生效标志位（`{flag_col}`）分布{obs_scope}**：生效（ON）{c_on}{on_p}、未生效（OFF）{c_off}{off_p}、标志位为空（NULL）{c_null}{null_p}{other_txt}{ratio_txt}"
                    )

                # 固化 SPF 未生效（OFF）5 条件非互斥原因拆解（直接回答“未生效原因都是什么，占比多少”）
                ob = ar.get("off_breakdown") or {}
                off_bullet = ""
                if ob and int(ob.get("off_total") or 0) > 0:
                    r_clauses: list[str] = []
                    for r_idx, r_item in enumerate(ob.get("reasons") or []):
                        if r_item.get("available") and int(r_item.get("cnt") or 0) > 0:
                            cr_cnt = _c(f"$.activation.{did}.off_breakdown.reasons[{r_idx}].cnt")
                            cr_pct = _c(f"$.activation.{did}.off_breakdown.reasons[{r_idx}].pct_of_off")
                            if cr_cnt and cr_pct:
                                r_clauses.append(f"{r_item['label']} 命中 {cr_cnt}（占 OFF 内部 {cr_pct}）")
                    c_res_cnt = _c(f"$.activation.{did}.off_breakdown.residual_off_cnt")
                    c_res_pct = _c(f"$.activation.{did}.off_breakdown.residual_off_pct")
                    c_unk_cnt = _c(f"$.activation.{did}.off_breakdown.unfilled_off_unknown_cnt")
                    c_unk_pct = _c(f"$.activation.{did}.off_breakdown.unfilled_off_unknown_pct")
                    if int(ob.get("residual_off_cnt") or 0) > 0 and c_res_cnt and c_res_pct:
                        r_clauses.append(f"5 条件全满足仍未生效（残余待查）{c_res_cnt}（占 OFF 内部 {c_res_pct}）")
                    if int(ob.get("unfilled_off_unknown_cnt") or 0) > 0 and c_unk_cnt and c_unk_pct:
                        r_clauses.append(f"必要条件列缺失/为空暂未明原因 {c_unk_cnt}（占 OFF 内部 {c_unk_pct}）")

                    l2 = ob.get("layer2_clues") or {}
                    l2_parts: list[str] = []
                    if int(l2.get("terminal_shape_mismatch_cnt") or 0) > 0:
                        cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.terminal_shape_mismatch_cnt")
                        if cl:
                            l2_parts.append(f"非 1T4R/2T4R 终端形态共现 {cl}")
                    if int(l2.get("non_serving_comp_cnt") or 0) > 0:
                        cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.non_serving_comp_cnt")
                        if cl:
                            l2_parts.append(f"非服务协作测量(compFlag!=0)共现 {cl}")
                    if int(l2.get("residual_screening_disabled_cnt") or 0) > 0:
                        cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.residual_screening_disabled_cnt")
                        if cl:
                            l2_parts.append(f"残余未生效中频分筛选关闭(spfFreqEnFlag=0) {cl}")
                    if int(l2.get("residual_cdt_disabled_cnt") or 0) > 0:
                        cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.residual_cdt_disabled_cnt")
                        if cl:
                            l2_parts.append(f"残余未生效中 CDT 筛选关闭(spfFreqCdtEnFlag=0) {cl}")

                    miss_cols = ob.get("missing_condition_columns") or []
                    miss_txt = f"（当前数据缺少条件列：{', '.join(miss_cols)}）" if miss_cols else ""
                    l2_line = f"\n- **Layer-2 辅助共现核查**：{'、'.join(l2_parts)}" if l2_parts else ""
                    if r_clauses:
                        off_bullet = (
                            "- **未生效（OFF）非互斥多因拆解**（占已观测 OFF 切片内部比例，多条件可重叠）：\n"
                            + "\n".join(f"  - {rc}" for rc in r_clauses)
                            + (f"\n  - {miss_txt.strip('（）')}" if miss_txt else "")
                            + l2_line
                        )
                    elif miss_cols:
                        off_bullet = f"- **未生效（OFF）原因**：待补充条件列（当前缺少：{', '.join(miss_cols)}）"

                if off_bullet and asks_off_reason:
                    seg_bullets.insert(0, off_bullet)
                elif off_bullet:
                    seg_bullets.append(off_bullet)

                sw = ar.get("switch_summary") or {}
                if sw:
                    c_sw_on = _c(f"$.activation.{did}.switch_summary.switch_on_cnt")
                    c_sw_off = _c(f"$.activation.{did}.switch_summary.switch_off_cnt")
                    c_sw_null = _c(f"$.activation.{did}.switch_summary.switch_null_cnt")
                    if c_sw_on and c_sw_off and c_sw_null:
                        seg_bullets.append(
                            f"- **特性开关（`srsSpfSwitch`）**：开启 {c_sw_on}、关闭 {c_sw_off}、为空 {c_sw_null}"
                        )

                if c_rnd_on and c_rnd_tot and c_seg_on and c_seg_tot:
                    rnd_detail = f"（未生效 {c_rnd_off}、空/混态 {c_rnd_unk}）" if (c_rnd_off and c_rnd_unk) else ""
                    rnd_r_txt = f"（轮发级生效占比 {c_rnd_ratio}）" if c_rnd_ratio else ""
                    seg_bullets.append(
                        f"- **去重口径**：轮发级（sounding_round）生效 {c_rnd_on} / 共 {c_rnd_tot}{rnd_detail}{rnd_r_txt}；连接段级（segment）全程生效 {c_seg_on} / 共 {c_seg_tot}"
                    )

                if ar.get("coverage_status") == "partial":
                    seg_bullets.append("- **覆盖度提示**：存在流控丢弃（`coverage=partial`），按防误导规范不输出全量精确生效占比，上述占比仅为已观测有效/OFF 切片内部构成。")

                ds_blocks.append(f"**数据集「{d_label}」SPF（`{flag_col}`）生效情况**\n" + "\n".join(seg_bullets))

            tpl = f"{unparsed_warn_prefix}{prefix}" + "\n\n".join(ds_blocks)
        elif (
            (stats_art := next((a for a in artifacts if a.evidence_type == EvidenceType.STATS_SUMMARY), None)) is not None
            and ctx.intent.primary_intent == PrimaryIntent.METRIC_OBSERVE
            and any(int((st or {}).get("valid_cnt") or 0) > 0 for st in (stats_art.summary_dict.get("metrics") or {}).values())
        ):
            # T1 分小区结构化指标观测合成：严格区分各小区 P50/P95/范围/标准差与同小区内抖动率，杜绝跨小区混算失真
            prof_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SERIES_PROFILE), None)
            stats_map = stats_art.summary_dict.get("metrics") or {}
            profs_map = (prof_art.summary_dict.get("profiles") or {}) if prof_art else {}

            def _sc(mp: str) -> str | None:
                cid = claim_index.get((stats_art.artifact_id, mp))
                return f"{{{{claim:{cid}}}}}" if cid else None

            def _pc(mp: str) -> str | None:
                if prof_art is None:
                    return None
                cid = claim_index.get((prof_art.artifact_id, mp))
                return f"{{{{claim:{cid}}}}}" if cid else None

            metric_blocks: list[str] = []
            for m_name, st in stats_map.items():
                if not isinstance(st, dict) or int(st.get("valid_cnt") or 0) == 0:
                    continue
                by_cell = st.get("by_cell") or {}
                m_lines: list[str] = []
                if len(by_cell) >= 2:
                    m_lines.append(f"**`{m_name}` 分小区统计与波形稳定性（共 {len(by_cell)} 个小区）**")
                    for ck in sorted(by_cell.keys())[:10]:
                        cst = by_cell[ck]
                        c_p50 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p50")
                        c_p95 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p95")
                        c_min = _sc(f"$.metrics.{m_name}.by_cell.{ck}.min")
                        c_max = _sc(f"$.metrics.{m_name}.by_cell.{ck}.max")
                        c_std = _sc(f"$.metrics.{m_name}.by_cell.{ck}.std_dev")
                        c_jit = _pc(f"$.profiles.{m_name}.by_cell.{ck}.jitter_mean_abs_diff")
                        c_sent = _sc(f"$.metrics.{m_name}.by_cell.{ck}.sentinel_cnt")
                        parts_c: list[str] = []
                        if c_p50:
                            parts_c.append(f"P50={c_p50}")
                        if c_p95:
                            parts_c.append(f"P95={c_p95}")
                        if c_min and c_max:
                            parts_c.append(f"范围 {c_min} ~ {c_max}")
                        if c_std:
                            parts_c.append(f"标准差={c_std}")
                        if c_jit:
                            parts_c.append(f"同小区一阶抖动率={c_jit}")
                        if int(cst.get("sentinel_cnt") or 0) > 0 and c_sent:
                            parts_c.append(f"已剔除哨兵 {c_sent}")
                        sd_v = float(cst.get("std_dev") or 0.0)
                        rng_v = (
                            float(cst["max"]) - float(cst["min"])
                            if (cst.get("min") is not None and cst.get("max") is not None)
                            else 0.0
                        )
                        stab_lbl = "平稳" if (sd_v <= 1e-6 or rng_v <= 1e-6) else ("波动/跳变明显" if sd_v >= 5.0 else "存在一定波动")
                        n_c = int(cst.get("valid_cnt") or 0)
                        m_lines.append(f"- **小区 {ck}（{n_c} 条有效样本 · {stab_lbl}）**：" + "，".join(parts_c))
                    g_p50 = _sc(f"$.metrics.{m_name}.p50")
                    g_p95 = _sc(f"$.metrics.{m_name}.p95")
                    g_min = _sc(f"$.metrics.{m_name}.min")
                    g_max = _sc(f"$.metrics.{m_name}.max")
                    g_jit = _pc(f"$.profiles.{m_name}.jitter_mean_abs_diff")
                    g_parts = [p for p in (
                        f"P50={g_p50}" if g_p50 else "",
                        f"P95={g_p95}" if g_p95 else "",
                        f"范围 {g_min} ~ {g_max}" if (g_min and g_max) else "",
                        f"小区内加权抖动率={g_jit}" if g_jit else "",
                    ) if p]
                    if g_parts:
                        m_lines.append(f"- **全量汇总参考（{int(st.get('valid_cnt') or 0)} 条有效样本）**：" + "，".join(g_parts))
                else:
                    m_lines.append(f"**`{m_name}` 指标统计与波形特征（{int(st.get('valid_cnt') or 0)} 条有效样本）**")
                    g_p50 = _sc(f"$.metrics.{m_name}.p50")
                    g_p95 = _sc(f"$.metrics.{m_name}.p95")
                    g_min = _sc(f"$.metrics.{m_name}.min")
                    g_max = _sc(f"$.metrics.{m_name}.max")
                    g_std = _sc(f"$.metrics.{m_name}.std_dev")
                    g_jit = _pc(f"$.profiles.{m_name}.jitter_mean_abs_diff")
                    g_parts = [p for p in (
                        f"P50={g_p50}" if g_p50 else "",
                        f"P95={g_p95}" if g_p95 else "",
                        f"范围 {g_min} ~ {g_max}" if (g_min and g_max) else "",
                        f"标准差={g_std}" if g_std else "",
                        f"一阶抖动率={g_jit}" if g_jit else "",
                    ) if p]
                    if g_parts:
                        m_lines.append("- " + "，".join(g_parts))
                metric_blocks.append("\n".join(m_lines))

            tpl = (
                f"{unparsed_warn_prefix}{prefix}基于已冻结证据产物完成分小区指标观测核验：\n\n"
                + "\n\n".join(metric_blocks)
            )
        elif claims:
            bullet_parts = [f"- **{c.claim_text}**：{{{{claim:{c.claim_id}}}}}" for c in claims[:6]]
            tpl = (
                f"{unparsed_warn_prefix}{prefix}基于已冻结证据产物完成 `{ctx.intent.primary_intent.value}` 核验：\n"
                + "\n".join(bullet_parts)
            )
        elif ctx.scope.wall_time_range is not None and all(a.row_count == 0 for a in artifacts):
            atr_txt = f"，当前数据集实际覆盖时间范围为 {actual_time_range[0]} ~ {actual_time_range[1]}" if actual_time_range else ""
            tpl = f"{unparsed_warn_prefix}{prefix}在指定时间过滤范围内命中 0 条有效样本{atr_txt}，请核对时间点后重试。"
        else:
            tpl = f"{unparsed_warn_prefix}{prefix}已完成 `{ctx.intent.primary_intent.value}` 盘点，详见下方证据产物与局限性说明。"

        claim_errs = verify_claims_against_artifacts(claims, art_map)
        rendered_ans, ans_errs = render_and_verify_direct_answer(tpl, claims)
        all_errs = claim_errs + ans_errs

        # 动态检查是否命中 scale=null 待源码补齐边界（若外部 Code Agent 已补齐 v1.yaml 中的 scale，则自动不再触发误报）
        code_handoff = None
        cand_fields: list[str] = []
        for m in ctx.intent.target_metrics:
            if m and m not in cand_fields:
                cand_fields.append(m)
        if coup_art is not None:
            cd = coup_art.summary_dict.get("coupling") or {}
            for k in ("metric_x", "metric_y", "anchor_metric"):
                v = cd.get(k)
                if v and str(v) not in cand_fields:
                    cand_fields.append(str(v))
            for cm_item in (cd.get("co_moving_metrics") or [])[:6]:
                if cm_item.get("metric") and str(cm_item["metric"]) not in cand_fields:
                    cand_fields.append(str(cm_item["metric"]))
        q_low = ctx.question.lower()
        if any(tok in q_low for tok in ("ta", "tavalue")) and "taValue" not in cand_fields:
            cand_fields.append("taValue")
        if any(tok in q_low for tok in ("ds", "srsmaxtmdelay")) and "srsMaxTmDelay" not in cand_fields:
            cand_fields.append("srsMaxTmDelay")

        missing_scale_fields: list[str] = []
        _SCALE_SENSITIVE_ROLES = {
            "PROPAGATION_DELAY",
            "CHANNEL_DISPERSION",
            "SIGNAL_POWER",
            "INTERFERENCE_NOISE",
            "SINR",
            "BF_GAIN",
        }
        for fname in cand_fields:
            fmeta = self.rt.catalog.get_field_meta(fname)
            if (
                fmeta is not None
                and fmeta.get("scale") is None
                and str(fmeta.get("physical_role") or "") in _SCALE_SENSITIVE_ROLES
            ):
                missing_scale_fields.append(fname)

        if ctx.intent.primary_intent == PrimaryIntent.METRIC_COUPLING and missing_scale_fields:
            code_handoff = build_code_handoff_payload(
                analysis_id=ctx.analysis_id,
                reason="MISSING_SCALE_OR_UNIT",
                anomaly_summary=(
                    f"{' / '.join(missing_scale_fields)} 当前字典 scale 为 null，"
                    "如需定量换算物理量纲（如距离 m / 时延 us），需由 Code Agent 结合基带源码补齐。"
                ),
                suspect_field_names=missing_scale_fields,
                artifacts=artifacts,
                catalog=self.rt.catalog,
            )

        output_mode = "FACT_ONLY_NEED_EXPERT" if (all_errs or stop_reason == "GATE_REJECTED") else "CONCLUSIVE"
        if all_errs:
            boundaries.extend([f"核验告警: {e}" for e in all_errs])

        suggested_actions: list[str] = []
        if causal_context and isinstance(causal_context.get("causal_evaluation"), dict):
            top_h = causal_context["causal_evaluation"].get("top_hypothesis") or {}
            for step in (top_h.get("engineering_next_steps") or [])[:4]:
                if step and str(step) not in suggested_actions:
                    suggested_actions.append(str(step))
        suggested_actions.append("可在工作台图上框选异常区间发起定向深挖，或点击数据点毫秒级回查原始 CSV 行号。")

        report = FinalReport(
            analysis_id=ctx.analysis_id,
            output_mode=output_mode,  # type: ignore[arg-type]
            stop_reason=stop_reason,
            direct_answer_template=tpl,
            direct_answer=rendered_ans,
            verified_claims=claims,
            boundary_and_gaps=list(dict.fromkeys(boundaries)),
            code_handoff_payload=code_handoff,
            suggested_expert_actions=suggested_actions,
        )
        art_refs = [ArtifactRef.model_validate(a.model_dump()) for a in artifacts]
        report.rendered_markdown = render_final_report_markdown(report, art_refs)
        return report

    def _persist_completed_turn(
        self,
        ctx: AnalysisContext,
        report: FinalReport,
        artifacts: list[ToolArtifact],
        t0: float,
        gate_rejections: int,
        causal_context: dict[str, Any] | None = None,
    ) -> None:
        latency_ms = (time.perf_counter() - t0) * 1000.0
        status = "COMPLETED" if report.output_mode == "CONCLUSIVE" else "COMPLETED_FACT_ONLY"
        art_refs = [ArtifactRef.model_validate(a.model_dump()).model_dump() for a in artifacts]
        self.rt.db.save_turn(
            analysis_id=ctx.analysis_id,
            session_id=ctx.session_id,
            parent_analysis_id=ctx.parent_analysis_id,
            question=ctx.question,
            parsed_intent=ctx.intent.model_dump(),
            status=status,
            stop_reason=report.stop_reason,
            mount_config_hash=ctx.mount_config_hash,
            report=report.model_dump(),
            artifacts=art_refs,
        )
        self.rt.db.record_turn_metrics(
            analysis_id=ctx.analysis_id,
            session_id=ctx.session_id,
            primary_intent=ctx.intent.primary_intent.value,
            total_steps=len(artifacts),
            latency_ms=latency_ms,
            gate_rejections=gate_rejections,
            cache_hits=0,
            output_mode=report.output_mode,
        )
        trace_payload: dict[str, Any] = {
            "analysis_id": ctx.analysis_id,
            "output_mode": report.output_mode,
            "stop_reason": report.stop_reason,
            "steps": len(artifacts),
            "latency_ms": round(latency_ms, 2),
        }
        if causal_context:
            trace_payload["hypothesis_rounds"] = int(causal_context.get("hypothesis_rounds") or 1)
            if causal_context.get("causal_graph_id"):
                trace_payload["causal_graph_id"] = causal_context["causal_graph_id"]
            if "llm_synthesis_used" in causal_context:
                trace_payload["llm_synthesis_used"] = bool(causal_context["llm_synthesis_used"])
        self.rt.logger.emit(
            "agent_trace",
            "turn_completed",
            trace_payload,
        )
