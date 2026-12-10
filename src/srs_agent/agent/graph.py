"""三节点单向编排引擎（plan_and_scope -> analyze_loop[保结构折叠+Closure Gate] -> synthesize_and_render）。"""

from __future__ import annotations

import re
import time
import uuid
from typing import Any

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
from ..tools.registry import ToolRuntime
from ..tools.render_chart import run_render_chart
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
    ) -> dict[str, Any]:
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
        """从当前会话的历史轮次提取核心主线问题（root_question）、活跃指标、上一轮意图与结论轨迹。"""
        prior_turns = self.rt.db.list_turns(session_id)
        if not prior_turns and not session_assertion:
            return None

        root_q = ""
        active_metrics: list[str] = []
        active_intent: PrimaryIntent | None = None
        parent_id: str | None = None
        conclusions: list[str] = []
        stacked: list[dict[str, Any]] = []
        eff_assertion = session_assertion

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
                    "direct_answer": ans[:200],
                }
            )

        return InheritedSessionContext(
            parent_analysis_id=parent_id,
            root_question=root_q,
            subject_assertion=eff_assertion,
            active_metrics=active_metrics,
            active_intent=active_intent,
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
        detected_changepoints: list[dict[str, Any]] = []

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

        step_no = 0
        for g in goals:
            for ev in g.required_evidence_types:
                step_no += 1
                bind_log_context(node_name="analyze_loop", step_no=step_no)
                art = self._dispatch_evidence_step(
                    ctx, ev, target_ds_ids, metrics, changepoint_markers=detected_changepoints
                )
                if ev == EvidenceType.CHANGEPOINT_SCAN:
                    detected_changepoints = list(
                        (art.summary_dict.get("changepoint_scan") or {}).get("changepoints") or []
                    )
                is_dup, dup_reason = dedup.check_and_record(art.semantic_fingerprint)
                if is_dup:
                    self.rt.logger.emit("agent_trace", "semantic_dedup_blocked", {"reason": dup_reason})
                    continue
                artifacts.append(art)
                g.status = "VERIFIED"
                g.supporting_artifact_ids.append(art.artifact_id)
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
        report = self._synthesize_verified_report(ctx, artifacts, gate_dec.stop_reason)
        self._persist_completed_turn(ctx, report, artifacts, t0, gate_rejections)

        return {
            "status": "COMPLETED" if report.output_mode == "CONCLUSIVE" else "COMPLETED_FACT_ONLY",
            "analysis_id": ctx.analysis_id,
            "intent": ctx.intent.model_dump(),
            "report": report.model_dump(),
            "artifacts": [a.model_dump() for a in art_refs],
        }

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
            pair = metrics[:2] if len(metrics) >= 2 else ["taValue", "srsUeNiDb"]
            return run_analyze_series(
                self.rt, op=AnalyzeSeriesOp.COUPLING, dataset_ids=ds_ids, metrics=pair,
                drill_level=ctx.primary_grain, mounts=ctx.mounts, scope=ctx.scope,
            )
        if ev in (EvidenceType.CDF_CHART, EvidenceType.SCATTER_CHART, EvidenceType.HEATMAP_CHART, EvidenceType.PIE_CHART, EvidenceType.BAR_CHART):
            ct = {
                EvidenceType.CDF_CHART: ChartType.CDF,
                EvidenceType.SCATTER_CHART: ChartType.SCATTER,
                EvidenceType.HEATMAP_CHART: ChartType.HEATMAP,
                EvidenceType.PIE_CHART: ChartType.PIE,
                EvidenceType.BAR_CHART: ChartType.BAR,
            }[ev]
            cat_field: str | None = None
            if ct in (ChartType.PIE, ChartType.BAR) and (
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

    def _synthesize_verified_report(
        self,
        ctx: AnalysisContext,
        artifacts: list[ToolArtifact],
        stop_reason: str,
    ) -> FinalReport:
        art_map = {a.artifact_id: a for a in artifacts}
        claims: list[VerifiedClaim] = []
        claim_index: dict[tuple[str, str], str] = {}
        boundaries: list[str] = []
        c_idx = 0

        # 优先收集 changepoint_scan 与 activation_ratio 核心产物断言，再收集其他产物
        ordered_arts = sorted(
            artifacts,
            key=lambda a: (
                0 if a.evidence_type in (EvidenceType.CHANGEPOINT_SCAN, EvidenceType.ACTIVATION_RATIO) else 1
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
                if len(claims) >= 60:
                    break
            if len(claims) >= 60:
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
                return f"；跨小区同帧最大差距出现在 {div_clauses[0]}"
            return "；跨小区同帧最大差距与代表分歧：" + "；".join(div_clauses)

        act_art = next((a for a in artifacts if a.evidence_type == EvidenceType.ACTIVATION_RATIO), None)

        if cp_art is not None:
            metric_name = cp_data.get("metric") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标")
            div_note = _build_div_note()
            total_det = int(cp_data.get("total_detected_changepoints") or len(cps))
            bucket_map = cp_data.get("time_bucket_summary") or {}
            if cps:
                ev_clauses: list[str] = []
                for i, ev in enumerate(cps[:12]):
                    cid_b = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_before"))
                    cid_a = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_after"))
                    cid_d = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].step_delta"))
                    if cid_b and cid_a and cid_d:
                        osc_note = "，随后短时快速震荡回落" if ev.get("post_oscillation") else ""
                        ev_clauses.append(
                            f"小区 {ev['cell_key']} 于 {ev['wall_time']} (SFN {ev['sfn']}, slot={ev['radio_slot']}) "
                            f"发生{ev['pattern']}（{{{{claim:{cid_b}}}}} → {{{{claim:{cid_a}}}}}，跳变 {{{{claim:{cid_d}}}}}{osc_note}）"
                        )
                asym_note = ""
                if cp_data.get("has_same_frame_asymmetric_changepoint"):
                    stable_cells = [c["cell_key"] for c in (cp_data.get("cell_summaries") or []) if c.get("stable")]
                    if stable_cells:
                        asym_note = f"；同帧期其他小区（{', '.join(stable_cells)}）保持平稳无突变，确认存在跨小区同帧不对称突变"
                header_cnt = f"{metric_name} 共检出 {total_det} 处显著突变"
                if total_det > len(cps):
                    b_txt = "、".join(f"{k} 段 {v} 次" for k, v in bucket_map.items())
                    header_cnt += f"（按时间分段与平台显著性精选展示 {len(cps)} 处代表事件；分时段分布：{b_txt}）"
                tpl = (
                    f"{unparsed_warn_prefix}{prefix}{header_cnt}："
                    + "；".join(ev_clauses)
                    + asym_note
                    + div_note
                    + "。"
                )
            elif int(cp_data.get("total_samples") or 0) == 0:
                atr = cp_data.get("actual_time_range") or actual_time_range
                atr_txt = f"，当前数据集实际覆盖时间范围为 {atr[0]} ~ {atr[1]}" if atr else ""
                tpl = f"{unparsed_warn_prefix}{prefix}{metric_name} 在指定时间/过滤范围内命中 0 条样本{atr_txt}，请核对时间点后重试。"
            else:
                n_obs = int(cp_data.get("total_samples") or 0)
                otr = cp_data.get("observed_time_range")
                otr_txt = f"（观测时间 {otr[0]} ~ {otr[1]}，共 {n_obs} 条样本）" if otr else f"（共 {n_obs} 条样本）"
                tpl = f"{unparsed_warn_prefix}{prefix}{metric_name} 在指定范围内未检出显著阶跃突变{otr_txt}，整体走势平稳{div_note}。"
        elif act_art is not None:
            act_map = act_art.summary_dict.get("activation") or {}
            ds_labels = act_art.summary_dict.get("dataset_labels") or {}
            flag_col = act_art.summary_dict.get("flag_field") or "codeUsrSpfFlag"
            ds_clauses: list[str] = []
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

                seg_parts: list[str] = []
                if c_raw and c_drop and c_valid:
                    dtx_txt = f"，DTX 剔除 {c_dtx}，实际纳入统计 {c_eval}" if (int(fn.get("dtx_excluded_rows") or 0) > 0 and c_dtx and c_eval) else ""
                    seg_parts.append(
                        f"数据漏斗：原始总数据 {c_raw}，流控/异常过滤 {c_drop}，流控处理后有效数据 {c_valid}{dtx_txt}"
                    )

                if not ar.get("available"):
                    null_txt = f"（等效标志位为空（NULL）{c_null}，无生效记录）" if c_null else ""
                    seg_parts.append(f"生效标志位（{flag_col}）在当前数据集中缺失或全为空{null_txt}")
                    sw = ar.get("switch_summary") or {}
                    if sw:
                        c_sw_on = _c(f"$.activation.{did}.switch_summary.switch_on_cnt")
                        c_sw_off = _c(f"$.activation.{did}.switch_summary.switch_off_cnt")
                        c_sw_null = _c(f"$.activation.{did}.switch_summary.switch_null_cnt")
                        if c_sw_on and c_sw_off and c_sw_null:
                            seg_parts.append(
                                f"特性开关（srsSpfSwitch）状态：开启 {c_sw_on}、关闭 {c_sw_off}、为空 {c_sw_null}"
                            )
                    ds_clauses.append(f"数据集「{d_label}」的 SPF（{flag_col}）生效情况——" + "；".join(seg_parts))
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
                    ratio_txt = f"（条目级生效占比 {c_rec_ratio}）" if c_rec_ratio else ""
                    seg_parts.append(
                        f"生效标志位（{flag_col}）分布：生效（ON）{c_on}、未生效（OFF）{c_off}、标志位为空（NULL）{c_null}{other_txt}{ratio_txt}"
                    )

                sw = ar.get("switch_summary") or {}
                if sw:
                    c_sw_on = _c(f"$.activation.{did}.switch_summary.switch_on_cnt")
                    c_sw_off = _c(f"$.activation.{did}.switch_summary.switch_off_cnt")
                    c_sw_null = _c(f"$.activation.{did}.switch_summary.switch_null_cnt")
                    if c_sw_on and c_sw_off and c_sw_null:
                        seg_parts.append(
                            f"特性开关（srsSpfSwitch）状态：开启 {c_sw_on}、关闭 {c_sw_off}、为空 {c_sw_null}"
                        )

                if c_rnd_on and c_rnd_tot and c_seg_on and c_seg_tot:
                    rnd_detail = f"（未生效 {c_rnd_off}、空/混态 {c_rnd_unk}）" if (c_rnd_off and c_rnd_unk) else ""
                    rnd_r_txt = f"（轮发级生效占比 {c_rnd_ratio}）" if c_rnd_ratio else ""
                    seg_parts.append(
                        f"去重口径：轮发级（sounding_round）生效 {c_rnd_on} / 共 {c_rnd_tot}{rnd_detail}{rnd_r_txt}，连接段级（segment）全程生效 {c_seg_on} / 共 {c_seg_tot}"
                    )

                if ar.get("coverage_status") == "partial":
                    seg_parts.append("由于存在流控丢弃（coverage=partial），按防误导规范不输出全量精确生效占比，请以上述完整漏斗计数为准")

                ds_clauses.append(f"数据集「{d_label}」的 SPF（{flag_col}）生效情况——" + "；".join(seg_parts))

            tpl = f"{unparsed_warn_prefix}{prefix}" + "。".join(ds_clauses) + "。"
        elif claims:
            parts = [f"{c.claim_text}为 {{{{claim:{c.claim_id}}}}}" for c in claims[:4]]
            tpl = f"{unparsed_warn_prefix}{prefix}基于已冻结证据产物完成 {ctx.intent.primary_intent.value} 核验：" + "；".join(parts) + "。"
        elif ctx.scope.wall_time_range is not None and all(a.row_count == 0 for a in artifacts):
            atr_txt = f"，当前数据集实际覆盖时间范围为 {actual_time_range[0]} ~ {actual_time_range[1]}" if actual_time_range else ""
            tpl = f"{unparsed_warn_prefix}{prefix}在指定时间过滤范围内命中 0 条有效样本{atr_txt}，请核对时间点后重试。"
        else:
            tpl = f"{unparsed_warn_prefix}{prefix}已完成 {ctx.intent.primary_intent.value} 盘点，详见下方证据产物与局限性说明。"

        claim_errs = verify_claims_against_artifacts(claims, art_map)
        rendered_ans, ans_errs = render_and_verify_direct_answer(tpl, claims)
        all_errs = claim_errs + ans_errs

        # 检查是否命中 scale=null 待源码补齐边界（如 taValue/srsMaxTmDelay 耦合分析）
        code_handoff = None
        if ctx.intent.primary_intent == PrimaryIntent.METRIC_COUPLING and any(
            m in ctx.question.lower() for m in ("ta", "tavalue", "ds", "srsmaxtmdelay")
        ):
            code_handoff = build_code_handoff_payload(
                analysis_id=ctx.analysis_id,
                reason="MISSING_SCALE_OR_UNIT",
                anomaly_summary="taValue / srsMaxTmDelay 当前字典 scale 为 null，如需定量换算物理距离(m)与微秒(us)，需由 Code Agent 结合基带源码补齐。",
                suspect_field_names=["taValue", "srsMaxTmDelay"],
                artifacts=artifacts,
                catalog=self.rt.catalog,
            )

        output_mode = "FACT_ONLY_NEED_EXPERT" if (all_errs or stop_reason == "GATE_REJECTED") else "CONCLUSIVE"
        if all_errs:
            boundaries.extend([f"核验告警: {e}" for e in all_errs])

        report = FinalReport(
            analysis_id=ctx.analysis_id,
            output_mode=output_mode,  # type: ignore[arg-type]
            stop_reason=stop_reason,
            direct_answer_template=tpl,
            direct_answer=rendered_ans,
            verified_claims=claims,
            boundary_and_gaps=list(dict.fromkeys(boundaries)),
            code_handoff_payload=code_handoff,
            suggested_expert_actions=(
                ["可在工作台图上框选异常区间发起定向深挖，或点击数据点毫秒级回查原始 CSV 行号。"]
            ),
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
        self.rt.logger.emit(
            "agent_trace",
            "turn_completed",
            {
                "analysis_id": ctx.analysis_id,
                "output_mode": report.output_mode,
                "stop_reason": report.stop_reason,
                "steps": len(artifacts),
                "latency_ms": round(latency_ms, 2),
            },
        )
