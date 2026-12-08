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

        # Node 1: plan_and_scope（两阶段意图路由 + 控制动作执行 + 前置 HITL 门禁）
        intent = parse_intent_two_stage(
            question,
            datasets=datasets,
            mounts=mounts,
            playbooks=self.playbooks,
            scope=scope,
            llm_client=self.llm,
        )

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
            parent_analysis_id=parent_analysis_id,
            question=question,
            datasets=datasets,
            mounts=mounts,
            mount_config_hash=mount_hash,
            intent=intent,
            scope=scope,
            primary_grain=intent.start_grain,
            execution_mode="PLAYBOOK" if intent.matched_playbook_id else "EXPLORATORY",
        )
        return self._execute_loop_and_synthesize(ctx, t0=t0)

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
        metrics = self._extract_metrics_from_question(ctx.question)

        artifacts: list[ToolArtifact] = []
        messages: list[dict[str, Any]] = []
        dedup = SemanticDedupGuard()
        gate_rejections = 0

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
                art = self._dispatch_evidence_step(ctx, ev, target_ds_ids, metrics)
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

    def _extract_metrics_from_question(self, q: str) -> list[str]:
        found: list[str] = []
        mapping = [
            (r"usrRsrp|RSRP|信号强度", "usrRsrp"),
            (r"srsUeNiDb|\bNI\b|底噪|干扰", "srsUeNiDb"),
            (r"preSinr|SINR|信干噪比", "preSinr"),
            (r"taValue|\bTA\b|时间提前量", "taValue"),
            (r"srsMaxTmDelay|\bDS\b|时延扩展", "srsMaxTmDelay"),
        ]
        for pat, col in mapping:
            if re.search(pat, q, re.IGNORECASE) and col not in found:
                found.append(col)
        return found or ["usrRsrp", "srsUeNiDb", "preSinr"]

    def _dispatch_evidence_step(
        self,
        ctx: AnalysisContext,
        ev: EvidenceType,
        ds_ids: list[str],
        metrics: list[str],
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
            return run_render_chart(
                self.rt, chart_type=ct, dataset_ids=ds_ids, metric=metrics[0],
                drill_level=ctx.primary_grain, mounts=ctx.mounts, scope=ctx.scope,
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
        boundaries: list[str] = []
        c_idx = 0

        for a in artifacts:
            boundaries.extend(a.limitations)
            for mp, cm in a.claimable_metrics.items():
                if cm.coverage_status in ("partial", "unknown") and cm.is_exact_ratio:
                    boundaries.append(f"{a.artifact_id} 覆盖受限 ({cm.coverage_status})，按规范禁报精确比率 {cm.label}")
                    continue
                if cm.value is None:
                    continue
                c_idx += 1
                claims.append(
                    VerifiedClaim(
                        claim_id=f"c{c_idx}",
                        claim_text=cm.label or mp,
                        artifact_id=a.artifact_id,
                        metric_path=mp,
                        value=cm.value,
                        unit=cm.unit,
                        evidence_kind="fact",
                    )
                )
                if len(claims) >= 8:
                    break
            if len(claims) >= 8:
                break

        # 组装 {{claim:id}} 确定性模板并运行 verifier.py 双重防幻觉核验
        if claims:
            parts = [f"{c.claim_text}为 {{{{claim:{c.claim_id}}}}}" for c in claims[:4]]
            tpl = f"基于已冻结证据产物完成 {ctx.intent.primary_intent.value} 核验：" + "；".join(parts) + "。"
        else:
            tpl = f"已完成 {ctx.intent.primary_intent.value} 盘点，详见下方证据产物与局限性说明。"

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
