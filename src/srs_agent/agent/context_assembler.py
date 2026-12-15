"""四段式 Token 预算化上下文装配器（ContextAssembler，v6.2）。

摒弃全量历史拼接或一次性塞入全部 YAML 剧本的粗放模式，将每次 Planner 推理上下文
严格控制在 <= max_tokens（默认 2,200 Tokens）高信噪比区间：
- Block 1：置顶工作记忆常驻头（挂载清单 + M1 BackgroundMemory + M2 ActiveInvestigationPlan + Linked Plans Digests）
- Block 2：轻量可复用产物索引表（ArtifactIndex 指针摘要，含 linked_plan_ids 关联归档产物，零原始 JSON 膨胀）
- Block 3：按需渐进知识披露（仅当前 1 份 Playbook + 条件因果图 + <=8 个活跃字段字典 + 门禁回环补证提示）
- Block 4：保结构折叠工具轨迹（100% 保留 assistant.tool_calls 与 tool.tool_call_id 配对）
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from ..knowledge.catalog import KnowledgeCatalog
from ..knowledge.causal_graph import find_causal_graph_for_metric
from ..knowledge.playbook import PlaybookLibrary
from ..schemas import (
    DatasetAsset,
    InvestigationStage,
    SessionDatasetMount,
    SessionWorkingMemory,
    safe_json_dumps,
)
from .memory import get_linked_plans
from .state import fold_and_append_messages


def estimate_tokens(text: str) -> int:
    """混合中英文与代码标识符的快速保守 Token 估算器。"""
    if not text:
        return 0
    ascii_chars = sum(1 for ch in text if ord(ch) < 128)
    non_ascii = len(text) - ascii_chars
    return max(1, (ascii_chars + 3) // 4 + int(round(non_ascii * 0.75)))


class AssembledPlannerContext(BaseModel):
    """四段式装配输出快照（可供 harness_planner 推理及测试/遥测审计）。"""

    block1_working_memory: str
    block2_artifact_index: str
    block3_knowledge_disclosure: str
    block4_folded_messages: str
    folded_messages: list[dict[str, Any]] = Field(default_factory=list)
    reusable_artifact_ids: list[str] = Field(default_factory=list)
    linked_plan_digests: list[dict[str, Any]] = Field(default_factory=list)
    block_token_counts: dict[str, int] = Field(default_factory=dict)
    estimated_tokens: int = 0
    max_tokens: int = 2200

    def render_prompt(self) -> str:
        sections = [
            s
            for s in (
                self.block1_working_memory,
                self.block2_artifact_index,
                self.block3_knowledge_disclosure,
                self.block4_folded_messages,
            )
            if s
        ]
        return "\n\n".join(sections)

    def to_state_digest(self) -> dict[str, Any]:
        """写入 AgentGraphState 的紧凑元数据摘要（遵守检查点零膨胀铁律）。"""
        return {
            "estimated_tokens": self.estimated_tokens,
            "max_tokens": self.max_tokens,
            "block_token_counts": dict(self.block_token_counts),
            "reusable_artifact_ids": list(self.reusable_artifact_ids),
            "linked_plan_ids": [d["plan_id"] for d in self.linked_plan_digests],
        }


class ContextAssembler:
    """Node 2 harness_planner 专用四段式 Token 预算化上下文装配器。"""

    def __init__(
        self,
        *,
        catalog: KnowledgeCatalog,
        playbooks: PlaybookLibrary,
        knowledge_dir: Path,
        max_tokens: int = 2200,
    ) -> None:
        self.catalog = catalog
        self.playbooks = playbooks
        self.knowledge_dir = knowledge_dir
        self.max_tokens = max(800, int(max_tokens))

    def assemble(
        self,
        *,
        memory: SessionWorkingMemory,
        datasets: list[DatasetAsset],
        mounts: list[SessionDatasetMount],
        cur_scope_hash: str,
        mount_config_hash: str,
        delta_verification_metrics: list[str] | None = None,
        gate_outcome: dict[str, Any] | None = None,
        messages: list[dict[str, Any]] | None = None,
    ) -> AssembledPlannerContext:
        b1, linked_digests = self._build_block1_pinned_memory(
            memory=memory,
            datasets=datasets,
            mounts=mounts,
        )
        b2, reusable_ids = self._build_block2_artifact_index(
            memory=memory,
            cur_scope_hash=cur_scope_hash,
            mount_config_hash=mount_config_hash,
        )
        b3 = self._build_block3_progressive_knowledge(
            memory=memory,
            delta_verification_metrics=delta_verification_metrics or [],
            gate_outcome=gate_outcome,
        )
        folded_msgs = fold_and_append_messages(messages or [], None)
        b4 = self._build_block4_folded_messages(folded_msgs)

        # 按预算上限对低优先级尾部做无损结构裁剪（绝不裁剪 Block 1 置顶记忆与 tool_call_id 配对）
        t1 = estimate_tokens(b1)
        t2 = estimate_tokens(b2)
        t3 = estimate_tokens(b3)
        t4 = estimate_tokens(b4)
        total = t1 + t2 + t3 + t4

        if total > self.max_tokens:
            rem_for_b3 = max(200, self.max_tokens - t1 - min(t2, 420) - min(t4, 420))
            if t3 > rem_for_b3:
                max_chars_b3 = rem_for_b3 * 2
                b3 = b3[:max_chars_b3].rstrip() + "\n  ...(按 Token 预算截断次要字段说明)"
                t3 = estimate_tokens(b3)
            total = t1 + t2 + t3 + t4

        if total > self.max_tokens and t2 > 360:
            b2_lines = b2.splitlines()
            if len(b2_lines) > 8:
                b2 = "\n".join(b2_lines[:8]) + f"\n  ...(其余 {len(b2_lines) - 8} 条历史产物索引已折叠)"
                t2 = estimate_tokens(b2)
            total = t1 + t2 + t3 + t4

        if total > self.max_tokens and t4 > 320:
            # 保结构二次压缩：将所有 tool 消息的展示预览缩短，但 100% 保留每条消息及 tool_call_id！
            b4 = self._build_block4_folded_messages(folded_msgs, compact_all=True)
            t4 = estimate_tokens(b4)
            total = t1 + t2 + t3 + t4

        counts = {
            "block1_working_memory": t1,
            "block2_artifact_index": t2,
            "block3_knowledge_disclosure": t3,
            "block4_folded_messages": t4,
        }
        return AssembledPlannerContext(
            block1_working_memory=b1,
            block2_artifact_index=b2,
            block3_knowledge_disclosure=b3,
            block4_folded_messages=b4,
            folded_messages=folded_msgs,
            reusable_artifact_ids=reusable_ids,
            linked_plan_digests=linked_digests,
            block_token_counts=counts,
            estimated_tokens=total,
            max_tokens=self.max_tokens,
        )

    def _build_block1_pinned_memory(
        self,
        *,
        memory: SessionWorkingMemory,
        datasets: list[DatasetAsset],
        mounts: list[SessionDatasetMount],
    ) -> tuple[str, list[dict[str, Any]]]:
        ds_map = {d.dataset_id: d for d in datasets}
        lines: list[str] = ["### [Block 1] Pinned Working Memory & Active Investigation Plan"]

        ds_items: list[str] = []
        for m in mounts:
            if not m.enabled:
                continue
            ds = ds_map.get(m.dataset_id)
            lbl = m.alias_in_session or (ds.display_name if ds else m.dataset_id)
            stypes = ",".join(ds.source_types) if ds else "l1_srs"
            scs = ds.scs_khz if ds else 30
            ds_items.append(f"{m.dataset_id}({lbl}, arm={m.role_arm}, src={stypes}, scs={scs}kHz)")
        lines.append("- MountedDatasets: " + ("; ".join(ds_items) if ds_items else "NONE"))

        active_facts = memory.background.active_facts()
        if active_facts:
            fact_kv = [f"{f.fact_key}={f.value}{f.unit}" for f in active_facts[:12]]
            lines.append("- M1.ActiveDomainFacts: " + "; ".join(fact_kv))
        if memory.background.entity_profiles:
            lines.append(f"- M1.EntityProfiles: {safe_json_dumps(memory.background.entity_profiles)}")
        active_notes = memory.background.active_metric_notes()
        if active_notes:
            note_strs = [f"{n.metric_name}: {n.content[:60]}" for n in active_notes[:6]]
            lines.append("- M1.MetricNotes: " + "; ".join(note_strs))
        if memory.background.scope_constraints.exclude_values:
            lines.append(
                f"- M1.ExcludeSentinels: {safe_json_dumps(memory.background.scope_constraints.exclude_values)}"
            )

        ap = memory.active_plan
        linked_digests: list[dict[str, Any]] = []
        if ap is not None:
            f = ap.focus
            lines.append(f"- M2.ActivePlan({ap.plan_id}): {ap.problem_statement[:140]}")
            wtr_s = f"{f.wall_time_range[0] or '*'}~{f.wall_time_range[1] or '*'}" if f.wall_time_range else "FULL"
            ev_s = (
                f"SFN {f.event_anchor.sfn}@{f.event_anchor.wall_time}({f.event_anchor.value_before}->{f.event_anchor.value_after})"
                if f.event_anchor
                else "NONE"
            )
            lines.append(
                f"  Focus: stage={f.stage.value}, intent={f.primary_intent.value}, "
                f"metrics={f.target_metrics}, co_metrics={f.co_focus_metrics[:6]}, "
                f"cells={f.target_cells}, time={wtr_s}, anchor={ev_s}"
            )
            if ap.plan_steps:
                done_cnt = sum(1 for s in ap.plan_steps if s.status in ("COMPLETED", "SKIPPED_REUSED"))
                cur_titles = [s.title[:40] for s in ap.plan_steps[-2:]]
                lines.append(f"  Steps({done_cnt}/{len(ap.plan_steps)}): " + " -> ".join(cur_titles))
            if ap.hypothesis_ledger:
                h_tags = [
                    f"{h.hypothesis_id}:{h.status.value}({h.confidence_score:.2f})"
                    for h in ap.hypothesis_ledger[:6]
                ]
                lines.append("  Hypotheses: " + ", ".join(h_tags))

            linked = get_linked_plans(memory)
            if linked:
                lines.append("- M3.LinkedArchivedPlans (Cross-Plan Correlation Active):")
                for lp in linked:
                    digest = lp.conclusion_digest or (lp.key_conclusions[-1] if lp.key_conclusions else lp.title)
                    linked_digests.append(
                        {
                            "plan_id": lp.plan_id,
                            "title": lp.title,
                            "topic_signature": lp.topic_signature,
                            "primary_intent": lp.focus.primary_intent.value,
                            "conclusion_digest": digest[:240],
                        }
                    )
                    lines.append(f"  * {lp.plan_id} [{lp.topic_signature}]: {digest[:160]}")
        else:
            lines.append("- M2.ActivePlan: NONE")

        return "\n".join(lines), linked_digests

    def _build_block2_artifact_index(
        self,
        *,
        memory: SessionWorkingMemory,
        cur_scope_hash: str,
        mount_config_hash: str,
    ) -> tuple[str, list[str]]:
        lines: list[str] = [
            "### [Block 2] Reusable ArtifactIndex Pointers (Zero Raw JSON Bloat)",
            "plan_id | artifact_id | evidence_type | scope_match | covered_metrics | digest",
        ]
        reusable_ids: list[str] = []
        seen_aids: set[str] = set()

        plans_to_scan = []
        if memory.active_plan is not None:
            plans_to_scan.append((memory.active_plan, False))
        for lp in get_linked_plans(memory):
            plans_to_scan.append((lp, True))

        for plan, is_linked in plans_to_scan:
            for entry in plan.artifact_index:
                if not entry.reusable or entry.artifact_id in seen_aids:
                    continue
                if mount_config_hash and entry.mount_config_hash and entry.mount_config_hash != mount_config_hash:
                    continue
                seen_aids.add(entry.artifact_id)
                if is_linked:
                    scope_match = "LINKED_PLAN"
                    reusable_ids.append(entry.artifact_id)
                elif entry.scope_hash == cur_scope_hash:
                    scope_match = "EXACT_FOCUS"
                    reusable_ids.append(entry.artifact_id)
                else:
                    scope_match = "OTHER_SCOPE"

                cov_m = ",".join((entry.covered_metrics or entry.metrics_covered)[:6]) or "-"
                dig_str = safe_json_dumps(entry.key_metrics_digest)[:140] if entry.key_metrics_digest else entry.brief_highlights[:140]
                lines.append(
                    f"{plan.plan_id} | {entry.artifact_id} | {entry.evidence_type.value} | "
                    f"{scope_match} | {cov_m} | {dig_str}"
                )

        if len(lines) == 2:
            lines.append("(empty)")
        return "\n".join(lines), reusable_ids

    def _build_block3_progressive_knowledge(
        self,
        *,
        memory: SessionWorkingMemory,
        delta_verification_metrics: list[str],
        gate_outcome: dict[str, Any] | None,
    ) -> str:
        lines: list[str] = ["### [Block 3] On-Demand Progressive Knowledge Disclosure"]
        ap = memory.active_plan

        if gate_outcome and gate_outcome.get("verdict") == "LOOPBACK_TO_PLANNER":
            miss_ev = gate_outcome.get("missing_evidence") or gate_outcome.get("missing_evidence_types") or []
            hint = gate_outcome.get("remediation_hint") or gate_outcome.get("feedback_prompt") or ""
            lines.append(f"- [GATE_LOOPBACK_REQUIRED] missing_evidence={miss_ev} | hint={str(hint)[:220]}")

        if ap is not None:
            f = ap.focus
            if f.matched_playbook_id:
                goals = self.playbooks.build_goal_ledger(f.matched_playbook_id)
                req_steps = [
                    f"{g.goal_id}({','.join(e.value for e in g.required_evidence_types)})"
                    for g in goals
                ]
                lines.append(f"- MatchedPlaybook({f.matched_playbook_id}): " + " -> ".join(req_steps))

            if f.stage in (
                InvestigationStage.CAUSAL_DEEP_DIVE,
                InvestigationStage.HYPOTHESIS_REFINEMENT,
            ):
                anchor_m = (
                    (f.event_anchor.metric if f.event_anchor else None)
                    or (f.target_metrics[0] if f.target_metrics else None)
                )
                if anchor_m:
                    cg = find_causal_graph_for_metric(anchor_m, knowledge_dir=self.knowledge_dir)
                    if cg is not None:
                        hyps = [
                            f"{h.get('id')}({h.get('title', '')[:24]})"
                            for h in (cg.get("hypotheses") or [])[:6]
                        ]
                        lines.append(f"- CausalGraph({cg.get('id')}): " + ", ".join(hyps))

            cand_metrics: list[str] = []
            for m in [*f.target_metrics, *f.co_focus_metrics, *delta_verification_metrics]:
                ms = str(m or "").strip()
                if ms and ms not in cand_metrics:
                    cand_metrics.append(ms)
                if len(cand_metrics) >= 8:
                    break

            field_lines: list[str] = []
            for m_name in cand_metrics:
                fc = self.catalog.get_field_context(m_name)
                if fc:
                    field_lines.append(
                        f"  * {m_name}({fc.get('zh_name', m_name)}): role={fc.get('physical_role')}, "
                        f"unit={fc.get('unit') or 'raw'}, scale={fc.get('scale')}"
                    )
            if field_lines:
                lines.append("- ActiveFieldContexts:")
                lines.extend(field_lines)

        if len(lines) == 1:
            lines.append("- (no playbook or active field contexts required)")
        return "\n".join(lines)

    @staticmethod
    def _build_block4_folded_messages(
        folded_msgs: list[dict[str, Any]],
        *,
        compact_all: bool = False,
    ) -> str:
        lines: list[str] = ["### [Block 4] Structure-Preserving Tool Trajectory"]
        if not folded_msgs:
            lines.append("(no tool steps executed in current turn yet)")
            return "\n".join(lines)

        for msg in folded_msgs:
            role = msg.get("role", "unknown")
            if role == "assistant" and msg.get("tool_calls"):
                tcs = [f"{tc.get('id')}:{tc.get('name')}" for tc in msg["tool_calls"]]
                lines.append(f"- assistant.tool_calls: [{', '.join(tcs)}]")
            elif role == "tool":
                tc_id = msg.get("tool_call_id", "")
                content = str(msg.get("content") or "")
                if compact_all and len(content) > 90:
                    content = content[:90] + "..."
                lines.append(f"- tool({tc_id}): {content}")
            else:
                content = str(msg.get("content") or "")[:120]
                lines.append(f"- {role}: {content}")
        return "\n".join(lines)
