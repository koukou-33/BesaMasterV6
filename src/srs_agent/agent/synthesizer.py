"""Node 5 全意图受控 {{claim:id}} 双层合成与有界 max_repairs=2 零幻觉自修复引擎（v6.2）。

核心职责：
1. 汇总本轮新产物与跨轮零重算复用产物（含跨计划关联产物），预展开 VerifiedClaim 声明表；
2. 构建确定性双层保底模板（det_report_tpl + det_chat_tpl，覆盖全部十类意图、SUPPLEMENT_FACTS 射频物理精炼与 CROSS_PLAN_CORRELATE 跨计划联合归因）；
3. 当 llm_client.is_live == True 时，注入 claim_table + Layer M1 BackgroundMemory + Layer M2 HypothesisLedger + LinkedPlans + field_contexts 执行受控双层合成；
4. 调用 verifier.diagnose_template_against_claims(..., domain_fact_texts=active_facts) 执行零裸数字与占位符强核验；
5. 若检出违规且 repair_attempts < 2，产出结构化 VerifierDiagnostic 与 repair_hint 驱动 LangGraph Loop 3 自环原地修复；满 2 次自修复后执行报告/摘要独立颗粒度降级保底，确保 100% 零数值幻觉落盘。
"""

from __future__ import annotations

import json
import re
from typing import Any

from ..llm.client import InternalLLMClient
from ..reporting.renderer import render_final_report_markdown
from ..reporting.templates_by_intent import (
    TDD_REMOTE_CLI_CONCEPT_ID,
    TDD_REMOTE_CLI_CONCEPT_NOTE,
    build_deterministic_chat_summary_template,
    build_deterministic_report_template,
    clean_qualitative_evidence,
    extract_user_metric_definitions,
    sanitize_chat_summary_text,
)
from ..schemas import (
    AnalysisContext,
    ArtifactRef,
    EvidenceType,
    FinalReport,
    InvestigationPlan,
    PrimaryIntent,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from ..tools.registry import ToolRuntime
from ..verifier import (
    diagnose_template_against_claims,
    render_and_verify_direct_answer,
    verify_claims_against_artifacts,
)
from .code_handoff import build_code_handoff_payload
from .memory import get_linked_plans

MAX_VERIFIER_REPAIRS = 2
_CLAIM_PLACEHOLDER_RE = re.compile(r"\{\{\s*claim:[A-Za-z0-9_\-]+\s*\}\}")
_BLOCK_MD_START_RE = re.compile(r"^(?:#{1,6}\s+|[-*+]\s+|>\s+|\d+\.\s+|\|)")
_H2_HEADING_LINE_RE = re.compile(r"(?m)^##\s+(?:[一二三四五六七八九十]+[、.．]\s*)?(.+?)\s*$")
_H1_HEADING_LINE_RE = re.compile(r"(?m)^#\s+(?:[一二三四五六七八九十]+[、.．]\s*)?(.+?)\s*$")


def _normalize_direct_answer_headings(text: str) -> str:
    """将正文内部误生成的 H1/H2 标题（如 `## 一、背景与诊断范围`）降级为 `### 背景与诊断范围`，避免与外层报告 `## 一、核心结论` 重号。"""
    s = _H2_HEADING_LINE_RE.sub(r"### \1", str(text or ""))
    s = _H1_HEADING_LINE_RE.sub(r"### \1", s)
    return s


def _join_prefix_and_body(unparsed_warn_prefix: str, prefix: str, body: str) -> str:
    """将告警/上下文前缀与正文安全拼接；若正文以块级 Markdown 构造开头（如 `#`/`-`/`*`/`>`/编号列表/表格），强制插入 `\\n\\n` 防止破坏渲染。"""
    clean_body = _normalize_direct_answer_headings((body or "").strip())
    lead = f"{unparsed_warn_prefix}{prefix}".strip()
    if not lead:
        return clean_body
    if not clean_body:
        return lead
    if _BLOCK_MD_START_RE.match(clean_body):
        return f"{lead}\n\n{clean_body}"
    return f"{lead}{clean_body}"


_SCALE_SENSITIVE_ROLES = {
    "PROPAGATION_DELAY",
    "CHANNEL_DISPERSION",
    "SIGNAL_POWER",
    "INTERFERENCE_NOISE",
    "SINR",
    "BF_GAIN",
}


def extract_claims_and_boundaries(
    artifacts: list[ToolArtifact],
) -> tuple[list[VerifiedClaim], dict[tuple[str, str], str], list[str], Any]:
    """从有序产物列表提取 VerifiedClaim 表（优先核心因果/变点/特性/联合产物）与边界限制。"""
    claims: list[VerifiedClaim] = []
    claim_index: dict[tuple[str, str], str] = {}
    boundaries: list[str] = []
    c_idx = 0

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
                boundaries.append(
                    f"{a.artifact_id} 覆盖受限 ({cm.coverage_status})，按规范禁报精确比率 {cm.label}"
                )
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

    actual_time_range = None
    for a in artifacts:
        atr_cand = a.summary_dict.get("actual_time_range") or (
            (a.summary_dict.get("changepoint_scan") or {}).get("actual_time_range")
        )
        if atr_cand:
            actual_time_range = atr_cand
            break

    return claims, claim_index, boundaries, actual_time_range


def _build_prefix_and_warnings(
    ctx: AnalysisContext,
    actual_time_range: Any,
    boundaries: list[str],
) -> tuple[str, str]:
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
    if ctx.intent.oos_boundary_note and "多数据集作用域说明" in ctx.intent.oos_boundary_note:
        prefix_notes.append("当前仅聚焦分析单组数据集（详见下方范围与边界说明）")
    prefix = f"（{'；'.join(prefix_notes)}）" if prefix_notes else ""

    unparsed_warn_prefix = ""
    if ctx.intent.unparsed_time_warning:
        atr_hint = (
            f"；当前数据集实际覆盖时间范围：{actual_time_range[0]} ~ {actual_time_range[1]}"
            if actual_time_range
            else ""
        )
        full_warn = f"{ctx.intent.unparsed_time_warning}{atr_hint}"
        boundaries.append(f"未识别时间过滤提示：{full_warn}")
        unparsed_warn_prefix = f"【时间未识别提示：{full_warn}】"

    return prefix, unparsed_warn_prefix


def _build_llm_synthesis_input(
    *,
    rt: ToolRuntime,
    ctx: AnalysisContext,
    memory: SessionWorkingMemory,
    plan_action: str,
    linked_plans: list[InvestigationPlan],
    artifacts: list[ToolArtifact],
    claims: list[VerifiedClaim],
    claim_index: dict[tuple[str, str], str],
    causal_context: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    """构建全意图统一（且 100% 兼容既有 METRIC_COUPLING 单测键结构）的受控 LLM 合成输入载荷。"""
    active_facts = memory.background.active_facts()
    active_notes = memory.background.active_metric_notes()
    coup_art = next((a for a in artifacts if a.evidence_type == EvidenceType.METRIC_COUPLING), None)
    kb_art = next((a for a in artifacts if a.evidence_type == EvidenceType.KNOWLEDGE_RETRIEVAL), None)

    claim_table = [
        {
            "claim_id": c.claim_id,
            "label": c.claim_text,
            "artifact_id": c.artifact_id,
            "metric_path": c.metric_path,
            "value": c.value,
            "unit": c.unit,
        }
        for c in claims[:140]
    ]

    domain_facts_payload = [
        {
            "fact_key": f.fact_key,
            "category": f.category.value,
            "entity_type": f.entity_type,
            "entity_id": f.entity_id,
            "attribute": f.attribute,
            "value": f.value,
            "unit": f.unit,
            "display_text": f.display_text,
            "normalized_meta": f.normalized_meta,
            "physical_implication": f.physical_implication,
        }
        for f in active_facts
    ]

    ledger_payload = [
        {
            "hypothesis_id": h.hypothesis_id,
            "title": h.title,
            "status": h.status.value,
            "confidence_score": h.confidence_score,
            "physics_alignment_notes": h.physics_alignment_notes,
            "pending_checks": h.pending_checks,
        }
        for h in (memory.active_plan.hypothesis_ledger if memory.active_plan else [])[:6]
    ]

    linked_plans_payload = [
        {
            "plan_id": lp.plan_id,
            "title": lp.title,
            "topic_signature": lp.topic_signature,
            "primary_intent": lp.focus.primary_intent.value,
            "conclusion_digest": lp.conclusion_digest,
        }
        for lp in linked_plans
    ]

    cand_field_names: list[str] = list(ctx.intent.target_metrics)
    if memory.active_plan:
        for cm_name in memory.active_plan.focus.co_focus_metrics:
            if cm_name not in cand_field_names:
                cand_field_names.append(cm_name)

    structured_input: dict[str, Any] = {
        "question": ctx.question,
        "primary_intent": ctx.intent.primary_intent.value,
        "plan_action": plan_action,
        "user_field_definition": extract_user_metric_definitions(ctx.question)
        or ("; ".join(f"{n.metric_name}: {n.content}" for n in active_notes) if active_notes else None),
        "domain_facts": domain_facts_payload,
        "entity_profiles": memory.background.entity_profiles,
        "hypothesis_ledger": ledger_payload,
        "linked_plans": linked_plans_payload,
        "artifacts_overview": [
            {
                "artifact_id": a.artifact_id,
                "evidence_type": a.evidence_type.value,
                "row_count": a.row_count,
                "highlights": a.brief_highlights[:180],
            }
            for a in artifacts[:8]
        ],
        "claim_table": claim_table,
    }

    if coup_art is not None:
        coup_data = coup_art.summary_dict.get("coupling") or {}

        def _cid(mp: str) -> str | None:
            return claim_index.get((coup_art.artifact_id, mp))

        if coup_data.get("mode") == "co_moving_scan":
            causal_eval = causal_context.get("causal_evaluation") or {}
            for cm in (coup_data.get("co_moving_metrics") or [])[:6]:
                if cm.get("metric") and str(cm["metric"]) not in cand_field_names:
                    cand_field_names.append(str(cm["metric"]))
            if coup_data.get("anchor_metric") and str(coup_data["anchor_metric"]) not in cand_field_names:
                cand_field_names.insert(0, str(coup_data["anchor_metric"]))
            structured_input.update(
                {
                    "anchor_metric": coup_data.get("anchor_metric"),
                    "target_cell": coup_data.get("target_cell"),
                    "peer_cell": coup_data.get("peer_cell"),
                    "hypothesis_rounds_desc": (
                        "双轮定向假说核查"
                        if int(causal_context.get("hypothesis_rounds") or 1) >= 2
                        else "单轮因果扫描"
                    ),
                    "did_summary": [
                        {
                            "metric": d.get("metric"),
                            "did_pattern": d.get("did_pattern"),
                            "claims": {
                                k: _cid(f"$.coupling.did_comparison[{i}].{k}")
                                for k in (
                                    "target_pre",
                                    "target_post",
                                    "target_delta",
                                    "peer_pre",
                                    "peer_post",
                                    "peer_delta",
                                    "did_delta",
                                    "pre_gap",
                                )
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
                                for k in (
                                    "threshold",
                                    "p_anomaly_triggered",
                                    "p_anomaly_not_triggered",
                                    "lift",
                                    "target_cross_lead_frames",
                                    "peer_extreme_value",
                                )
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
                    "driver_attribution": coup_data.get("driver_attribution"),
                    "switch_flip_metrics": coup_data.get("switch_flip_metrics") or [],
                    "rf_measurement_move_metrics": coup_data.get("rf_measurement_move_metrics") or [],
                    "hypothesis_verdicts": [
                        {
                            "id": h.get("id"),
                            "title": h.get("title"),
                            "status": h.get("status"),
                            "mechanism": h.get("mechanism"),
                            "supporting": [
                                clean_qualitative_evidence(x) for x in (h.get("supporting_evidence") or [])[:3]
                            ],
                            "falsifying": [
                                clean_qualitative_evidence(x) for x in (h.get("falsifying_evidence") or [])[:2]
                            ],
                            "engineering_next_steps": [
                                clean_qualitative_evidence(x) for x in (h.get("engineering_next_steps") or [])[:3]
                            ],
                        }
                        for h in (causal_eval.get("evaluated_hypotheses") or [])[:6]
                    ],
                }
            )
        elif coup_data.get("mode") == "pairwise_coupling":
            mx = str(coup_data.get("metric_x") or "")
            my = str(coup_data.get("metric_y") or "")
            for mf in (mx, my):
                if mf and mf not in cand_field_names:
                    cand_field_names.append(mf)
            per_cell_struct: dict[str, Any] = {}
            for ck, cc in (coup_data.get("per_cell") or {}).items():
                per_cell_struct[ck] = {
                    "paired_samples": cc.get("paired_samples"),
                    "coupling_strength": cc.get("coupling_strength"),
                    "direction": cc.get("direction"),
                    "trend_pattern": cc.get("trend_pattern"),
                    "claims": {
                        k: _cid(f"$.coupling.per_cell.{ck}.{k}")
                        for k in (
                            "spearman_rho",
                            "pearson_r",
                            "x_start_med",
                            "x_end_med",
                            "x_delta",
                            "y_start_med",
                            "y_end_med",
                            "y_delta",
                            "diff_delta",
                            "lead_lag_frames",
                        )
                        if _cid(f"$.coupling.per_cell.{ck}.{k}")
                    },
                }
            kb_refs = [
                str(hit.get("snippet") or hit.get("content") or "").strip()[:280]
                for hit in ((kb_art.summary_dict.get("hits") or [])[:4] if kb_art else [])
                if str(hit.get("snippet") or hit.get("content") or "").strip()
            ]
            structured_input.update(
                {
                    "metric_x": mx,
                    "metric_y": my,
                    "overall": {
                        "paired_samples": coup_data.get("paired_samples"),
                        "coupling_strength": coup_data.get("coupling_strength"),
                        "direction": coup_data.get("direction"),
                        "trend_pattern": coup_data.get("overall_trend_pattern"),
                        "claims": {
                            k: _cid(f"$.coupling.{k}")
                            for k in (
                                "spearman_rho",
                                "pearson_r",
                                "x_start_med",
                                "x_end_med",
                                "x_delta",
                                "y_start_med",
                                "y_end_med",
                                "y_delta",
                                "diff_start_med",
                                "diff_end_med",
                                "diff_delta",
                                "lead_lag_frames",
                            )
                            if _cid(f"$.coupling.{k}")
                        },
                    },
                    "per_cell": per_cell_struct,
                    "first_principle_clues": coup_data.get("first_principle_clues") or [],
                    "knowledge_refs": kb_refs,
                }
            )

    sub_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SUBGROUP_RANK), None)
    if sub_art is not None:
        sd_sub = sub_art.summary_dict or {}
        tdd_fp = sd_sub.get("tdd_remote_cli_fingerprint")
        subgroup_payload: dict[str, Any] = {
            "group_col": sd_sub.get("group_col") or sd_sub.get("group_by"),
            "metric": sd_sub.get("metric"),
            "ambr_profiles": sd_sub.get("ambr_profiles"),
            "subgroups": (sd_sub.get("subgroups") or sd_sub.get("ranking") or [])[:8],
            "subgroup_spread": sd_sub.get("subgroup_spread"),
            "per_cell_subgroups": sd_sub.get("per_cell_subgroups"),
            "per_cell_spread": sd_sub.get("per_cell_spread"),
            "top_anomalous_cell": sd_sub.get("top_anomalous_cell"),
            "per_cell_freq_ni": sd_sub.get("per_cell_freq_ni"),
            "slot_sym_breakdown": sd_sub.get("slot_sym_breakdown"),
            "ktc_breakdown": sd_sub.get("ktc_breakdown"),
            "ktc_spread": sd_sub.get("ktc_spread"),
            "tdd_remote_cli_fingerprint": tdd_fp,
            "freq_domain_ni_arrays": sd_sub.get("freq_domain_ni_arrays"),
            "freq_domain_ni_spread": sd_sub.get("freq_domain_ni_spread"),
        }
        structured_input["subgroup_rank"] = subgroup_payload
        structured_input["subgroup_summary"] = subgroup_payload
        if isinstance(tdd_fp, dict) and tdd_fp.get("detected"):
            concept_note = TDD_REMOTE_CLI_CONCEPT_NOTE
            for fp_rule in getattr(rt.catalog, "first_principles", None) or []:
                if isinstance(fp_rule, dict) and fp_rule.get("rule_id") == TDD_REMOTE_CLI_CONCEPT_ID:
                    concept_note = TDD_REMOTE_CLI_CONCEPT_NOTE
                    break
            structured_input.setdefault("domain_concepts", []).append(
                {
                    "rule_id": TDD_REMOTE_CLI_CONCEPT_ID,
                    "expected": "TDD_ATMOSPHERIC_DUCTING_OR_REMOTE_CLI",
                    "note": concept_note,
                    "cell_key": tdd_fp.get("cell_key") or sd_sub.get("top_anomalous_cell"),
                    "early_sym": tdd_fp.get("early_sym"),
                    "late_sym": tdd_fp.get("late_sym"),
                    "decay_claim": claim_index.get(
                        (sub_art.artifact_id, "$.tdd_remote_cli_fingerprint.decay_db")
                    ),
                }
            )

    stats_art = next((a for a in artifacts if a.evidence_type == EvidenceType.STATS_SUMMARY), None)
    if stats_art is not None:
        st_metrics = (stats_art.summary_dict or {}).get("metrics") or {}
        if len(st_metrics) >= 2:
            mm_summary: dict[str, Any] = {}
            for m_k, m_obj in list(st_metrics.items())[:6]:
                if not isinstance(m_obj, dict) or int(m_obj.get("valid_cnt") or 0) <= 0:
                    continue
                by_c = m_obj.get("by_cell") or {}
                cell_claims: dict[str, Any] = {}
                for ck in sorted(by_c.keys())[:6]:
                    c_map = {
                        k: cid
                        for k in ("p50", "p95", "min", "max", "std_dev", "valid_cnt")
                        if (cid := claim_index.get((stats_art.artifact_id, f"$.metrics.{m_k}.by_cell.{ck}.{k}")))
                    }
                    if c_map:
                        cell_claims[ck] = c_map
                mm_summary[m_k] = {
                    "overall_claims": {
                        k: cid
                        for k in ("p50", "p95", "min", "max", "std_dev", "valid_cnt")
                        if (cid := claim_index.get((stats_art.artifact_id, f"$.metrics.{m_k}.{k}")))
                    },
                    "by_cell_claims": cell_claims,
                }
            if mm_summary:
                structured_input["multi_metric_stats"] = mm_summary

    sql_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SQL_EXPLORATION), None)
    if sql_art is not None and (sql_art.summary_dict or {}).get("sql_rows"):
        structured_input["sql_exploration"] = {
            "purpose": sql_art.summary_dict.get("purpose"),
            "sql_rows": (sql_art.summary_dict.get("sql_rows") or [])[:12],
        }

    if ctx.intent.oos_boundary_note:
        structured_input["scope_notice"] = ctx.intent.oos_boundary_note

    field_contexts: dict[str, Any] = {}
    for fname in cand_field_names[:8]:
        fc = rt.catalog.get_field_context(fname) or rt.catalog.get_field_context(fname, source_type="l2_537")
        if fc:
            field_contexts[fname] = fc
    structured_input["field_contexts"] = field_contexts

    sys_prompt = (
        "你是 5G NR L1 SRS 与基带物理层诊断报告撰写专家。请严格基于输入 JSON 中的已核验声明表（claim_table）、"
        "活跃无线背景知识（domain_facts / entity_profiles，如 4.9G vs 2.6G 频段路损、共站拓扑、单用户假设）、"
        "领域物理指纹规则（domain_concepts，如 fp_tdd_remote_cli_symbol_decay）、"
        "持久化因果假设账本（hypothesis_ledger）、跨计划关联摘要（linked_plans）与字段字典语义（field_contexts），"
        '同步生成双层输出 JSON: {"report_markdown": "...", "chat_summary": "..."}。\n'
        "绝对红线（违反任意一条将被零幻觉核验器拦截并触发自修复，务必一次写对实现 0 修复通过）：\n"
        "1) 严禁手写任何不在 claim_table 中的裸数字：包括所有实测值、均值/中位数/P95、差值、百分比、阈值、帧数、相关系数、样本/事件/小区计数（如 3次/5条/2个小区），以及任何未在 claim_table 登记的时长/时延（如 40ms/2s）！\n"
        "   - 特别注意：严禁从 artifacts_overview.highlights、subgroup_summary、sql_exploration 或 field_contexts 中直接抄写未绑定 {{claim:cX}} 的裸数字！凡在工具文本中出现但未在 claim_table 登记的数字，一律改为定性描述（如“显著升高/明显回落/短时快速震荡”），绝不手写原数。\n"
        "2) 所有实测统计数值必须 100% 使用 {{claim:cX}} 占位符锚定，且 cX 必须精确存在于输入 claim_table 中！\n"
        "   - 注意：{{claim:cX}} 渲染时已自动包含单位（如 `1 次`、`88 条`、`-6.2 dB`），占位符后**不要重复书写相同单位**（正确：`共识别 {{claim:c1}}独立事件` 或 `有效样本 {{claim:c2}}`；错误：`{{claim:c1}} 次`、`{{claim:c2}} 条`）。\n"
        "   - 仅无害射频坐标与实体标识允许直接引用：载波频段（4.9G / 2.6G / n79 / n41）、小区/帧/时隙/符号/梳齿标识（101小区 / 101_1 / SFN 151 / Slot 3 / S3·sym10 / symIdx=10 / Ktc=2 / Panel 1~4 / H1~H6）及 domain_facts 原词；凡携带统计单位（dB / dBm / % / pp / Ts / ms / s）的数值 100% 必须使用 {{claim:cX}}。\n"
        "3) 标题与编号规范：report_markdown 内部严禁使用 `# ` 或 `## ` 一二级标题（避免与外层报告 `## 一、核心结论` 重复编号），请统一使用 `### ` 三级标题或 `**一、...**` 加粗小节与无序列表 `- `；严禁使用阿拉伯数字条目编号（如 1. 2. 3.）。\n"
        "4) 若输入包含 domain_concepts（例如 fp_tdd_remote_cli_symbol_decay 大气波导/远端下行交叉时隙干扰物理指纹）或 multi_metric_stats（多指标统计），必须在 report_markdown 与 chat_summary 中完整体现该物理指纹机理及全部目标指标的定量结论。\n"
        "5) chat_summary 为面向中间对话栏的精简结论（3~5 行无序列表，<= 420 字，严禁使用破折号 —— 或 —，必须使用 {{claim:cX}} 锚定核心数值）。\n"
        "6) 严禁迎合用户错误前提与颠倒变化方向：在撰写「由 A 变至 B」或跨版本对比结论前，必须严格核对 claim_table 中两个数值的实际大小与差值正负号（B > A 必须写「升至/上升/提高」，B < A 必须写「降至/下降/回落」）。若用户提问隐含的预设前提（如问「为啥吞吐掉了」）与实测差值方向相反，必须在首句明确纠偏（如「实测核心指标未下降，反而上升」），绝不允许顺从错误前提把数值上升写成「降至」。"
    )
    return sys_prompt, structured_input


def _build_compact_repair_input(
    *,
    ctx: AnalysisContext,
    claims: list[VerifiedClaim],
    active_facts: list[Any],
    repair_attempts: int,
    prev_draft_report: str | None,
    prev_draft_chat: str | None,
    prev_diagnostics: list[dict[str, Any]] | None,
    repair_report: bool = True,
    repair_chat: bool = True,
) -> tuple[str, dict[str, Any]]:
    """构造轻量差量 Verify-Repair 提示词：仅传原草稿 + 精确违例诊断 + 精简 claim_table，剔除冗长原始工具摘要以削减 65%+ 修复轮 Token。"""
    repair_hints = "\n".join(
        f"- [{d.get('target_field')}:{d.get('error_kind')}] {d.get('fix_instruction')}"
        for d in (prev_diagnostics or [])
    )
    # 保持 claim_table 键名与 claim_id 字段兼容（单测与离线桩可能直接读取 claim_table[i]["claim_id"]），但去除冗长 metric_path 与原始摘要块
    compact_claims = [
        {
            "claim_id": c.claim_id,
            "v": f"{c.value}{'' if c.unit in ('%', 'pp', '') else ' '}{c.unit}".strip()
            if c.value is not None
            else "NULL",
            "label": (c.claim_text or "")[:64],
        }
        for c in claims[:120]
    ]
    allowed_facts = [
        str(getattr(f, "display_text", "") or getattr(f, "raw_statement", "") or "").strip()
        for f in active_facts[:12]
        if str(getattr(f, "display_text", "") or getattr(f, "raw_statement", "") or "").strip()
    ]
    fields_needed = (
        '{"report_markdown": "...", "chat_summary": "..."}'
        if (repair_report and repair_chat)
        else ('{"report_markdown": "..."}' if repair_report else '{"chat_summary": "..."}')
    )
    repair_sys_prompt = (
        "你是 5G NR SRS 诊断报告零幻觉最小化差量修复器。请基于 previous_draft 仅针对 verifier_diagnostics 指出的违规项做最小定点修正，"
        f"保留已通过段落与物理推理逻辑，输出严格 JSON: {fields_needed}。\n"
        "修复规则：\n"
        "1) 违规裸数字/裸时长/裸计数（如 40ms / 3次 / 19.88 / 30 dB）：若 claim_table 中有精确对应项，替换为 {{claim:cX}}；若无对应项，直接删除该数字改为定性描述。\n"
        "2) 未定义或无效 {{claim:id}}：替换为 claim_table 中真实存在的 claim_id，或删除后改为定性描述。\n"
        "3) 占位符 {{claim:cX}} 已自带单位，其后严禁重复书写相同单位（如 `次`/`条`/`处`/`dB`/`%`）；严禁阿拉伯数字序号（用 一、二、 与 `- `）；chat_summary <= 420 字且禁破折号 —— / —。"
    )
    prev_draft_payload: dict[str, Any] = {}
    if repair_report:
        prev_draft_payload["report_markdown"] = prev_draft_report or ""
    if repair_chat:
        prev_draft_payload["chat_summary"] = prev_draft_chat or ""
    repair_payload: dict[str, Any] = {
        "question": ctx.question,
        "repair_attempt": repair_attempts,
        "max_repairs": MAX_VERIFIER_REPAIRS,
        "fields_to_repair": (
            (["report_markdown"] if repair_report else [])
            + (["chat_summary"] if repair_chat else [])
        ),
        "previous_draft": prev_draft_payload,
        "verifier_diagnostics": prev_diagnostics or [],
        "repair_hint": repair_hints,
        "allowed_domain_facts": allowed_facts,
        "claim_table": compact_claims,
    }
    return repair_sys_prompt, repair_payload


def diagnose_dual_layer_drafts(
    *,
    draft_report: str | None,
    draft_chat: str | None,
    claims: list[VerifiedClaim],
    active_facts: list[Any],
) -> dict[str, Any]:
    """对 LLM 生成的 report_markdown 与（可选）chat_summary 执行严格零裸数字与占位符核验诊断。"""
    rep_valid = False
    rep_diag: dict[str, Any] = {"is_valid": False, "errors": [], "diagnostics": [], "repair_hint": ""}
    all_diagnostics: list[dict[str, Any]] = []
    repair_hints: list[str] = []

    if isinstance(draft_report, str) and len(draft_report.strip()) >= 20:
        cand_rep = draft_report.strip()
        if claims and not _CLAIM_PLACEHOLDER_RE.search(cand_rep):
            msg = "report_markdown 未使用任何 {{claim:cX}} 占位符引用实测数据，请在结论中引用 claim_table 中的合法占位符。"
            rep_diag = {
                "is_valid": False,
                "errors": ["llm_missing_claim_placeholders"],
                "repair_hint": msg,
                "diagnostics": [
                    {
                        "target_field": "report_markdown",
                        "error_kind": "UNDEFINED_CLAIM_TAG",
                        "offending_token": "(none)",
                        "context_snippet": cand_rep[:48],
                        "candidate_claims": [f"{{{{claim:{c.claim_id}}}}}" for c in claims[:6]],
                        "fix_instruction": msg,
                    }
                ],
            }
        else:
            rep_diag = diagnose_template_against_claims(
                cand_rep,
                claims,
                domain_fact_texts=active_facts,
                strict_placeholder_only=True,
                target_field="report_markdown",
            )
        rep_valid = bool(rep_diag["is_valid"])
        if not rep_valid:
            all_diagnostics.extend(rep_diag.get("diagnostics") or [])
            if rep_diag.get("repair_hint"):
                repair_hints.append(f"[report_markdown] {rep_diag['repair_hint']}")

    cs_provided = isinstance(draft_chat, str) and len(draft_chat.strip()) >= 12
    cs_valid = True
    cleaned_cs: str | None = None
    cs_diag: dict[str, Any] = {"is_valid": True, "errors": [], "diagnostics": [], "repair_hint": ""}

    if cs_provided and draft_chat is not None:
        cleaned_cs = sanitize_chat_summary_text(draft_chat)
        if claims and not _CLAIM_PLACEHOLDER_RE.search(cleaned_cs):
            cs_valid = False
            msg_cs = "chat_summary 未使用任何 {{claim:cX}} 占位符，请使用合法占位符替换或补充核心量化结论。"
            cs_diag = {
                "is_valid": False,
                "errors": ["llm_chat_summary_missing_claim_placeholders"],
                "repair_hint": msg_cs,
                "diagnostics": [
                    {
                        "target_field": "chat_summary",
                        "error_kind": "CHAT_SUMMARY_CONSTRAINT_VIOLATION",
                        "offending_token": "(none)",
                        "context_snippet": cleaned_cs[:48],
                        "candidate_claims": [f"{{{{claim:{c.claim_id}}}}}" for c in claims[:5]],
                        "fix_instruction": msg_cs,
                    }
                ],
            }
        else:
            cs_diag = diagnose_template_against_claims(
                cleaned_cs,
                claims,
                domain_fact_texts=active_facts,
                strict_placeholder_only=True,
                target_field="chat_summary",
            )
            cs_valid = bool(cs_diag["is_valid"])
            if cs_valid and len(str(cs_diag.get("rendered_text") or "")) > 450:
                cs_valid = False
                msg_len = "chat_summary 渲染后超过 450 字上限，请精简为 3~5 条短要点（<= 420 字）。"
                cs_diag["is_valid"] = False
                cs_diag["errors"] = [*cs_diag.get("errors", []), "chat_summary_too_long"]
                cs_diag["repair_hint"] = msg_len
                cs_diag["diagnostics"] = [
                    *cs_diag.get("diagnostics", []),
                    {
                        "target_field": "chat_summary",
                        "error_kind": "CHAT_SUMMARY_CONSTRAINT_VIOLATION",
                        "offending_token": f"len={len(str(cs_diag.get('rendered_text') or ''))}",
                        "context_snippet": cleaned_cs[:48],
                        "candidate_claims": [],
                        "fix_instruction": msg_len,
                    },
                ]
        if not cs_valid:
            all_diagnostics.extend(cs_diag.get("diagnostics") or [])
            if cs_diag.get("repair_hint"):
                repair_hints.append(f"[chat_summary] {cs_diag['repair_hint']}")

    return {
        "report_valid": rep_valid,
        "chat_provided": cs_provided,
        "chat_valid": cs_valid,
        "cleaned_chat_template": cleaned_cs,
        "report_diag": rep_diag,
        "chat_diag": cs_diag,
        "all_diagnostics": all_diagnostics,
        "combined_repair_hint": "\n".join(repair_hints),
    }


def _finalize_chat_summary_safe(
    *,
    primary_tpl: str | None,
    fallback_tpl: str | None,
    claims: list[VerifiedClaim],
    active_facts: list[Any],
    rendered_report_len: int,
    primary_intent: PrimaryIntent,
) -> str:
    """独立核验并收口 chat_summary：主候选违规或过长时优雅降级至确定性摘要。"""
    for idx, cand in enumerate((primary_tpl, fallback_tpl)):
        if not cand or not cand.strip():
            continue
        cleaned = sanitize_chat_summary_text(cand)
        rendered, errs = render_and_verify_direct_answer(
            cleaned,
            claims,
            domain_fact_texts=active_facts,
        )
        if errs:
            continue
        rendered = sanitize_chat_summary_text(rendered)
        if idx == 0 and (len(rendered) > 450 or (rendered_report_len > 80 and len(rendered) >= rendered_report_len)):
            continue
        if rendered:
            return rendered

    if claims:
        safe_bullets: list[str] = []
        for c in claims[:6]:
            line_tpl = f"- {c.claim_text}：{{{{claim:{c.claim_id}}}}}"
            _, l_errs = render_and_verify_direct_answer(
                line_tpl,
                claims,
                domain_fact_texts=active_facts,
            )
            if not l_errs:
                safe_bullets.append(line_tpl)
            if len(safe_bullets) >= 3:
                break
        if safe_bullets:
            min_tpl = f"**`{primary_intent.value}` 核验摘要**：\n" + "\n".join(safe_bullets)
            rendered_min, min_errs = render_and_verify_direct_answer(
                min_tpl,
                claims,
                domain_fact_texts=active_facts,
            )
            if not min_errs and rendered_min:
                return sanitize_chat_summary_text(rendered_min)

    return f"已完成 `{primary_intent.value}` 核验，详细数据与完整证据链见右侧报告。"


def _build_code_handoff_if_needed(
    *,
    rt: ToolRuntime,
    ctx: AnalysisContext,
    artifacts: list[ToolArtifact],
) -> Any:
    if ctx.intent.primary_intent != PrimaryIntent.METRIC_COUPLING:
        return None

    coup_art = next((a for a in artifacts if a.evidence_type == EvidenceType.METRIC_COUPLING), None)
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
    for fname in cand_fields:
        fmeta = rt.catalog.get_field_meta(fname)
        if (
            fmeta is not None
            and fmeta.get("scale") is None
            and str(fmeta.get("physical_role") or "") in _SCALE_SENSITIVE_ROLES
        ):
            missing_scale_fields.append(fname)

    if not missing_scale_fields:
        return None

    return build_code_handoff_payload(
        analysis_id=ctx.analysis_id,
        reason="MISSING_SCALE_OR_UNIT",
        anomaly_summary=(
            f"{' / '.join(missing_scale_fields)} 当前字典 scale 为 null，"
            "如需定量换算物理量纲（如距离 m / 时延 us），需由 Code Agent 结合基带源码补齐。"
        ),
        suspect_field_names=missing_scale_fields,
        artifacts=artifacts,
        catalog=rt.catalog,
    )


def run_synthesis_superstep(
    *,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    ctx: AnalysisContext,
    memory: SessionWorkingMemory,
    plan_action: str,
    artifacts: list[ToolArtifact],
    stop_reason: str,
    is_frozen: bool = False,
    gate_missing_descriptions: list[str] | None = None,
    causal_context: dict[str, Any] | None = None,
    repair_attempts: int = 0,
    prev_draft_report: str | None = None,
    prev_draft_chat: str | None = None,
    prev_diagnostics: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """执行 Node 5 单步合成/核验/自修复裁决：
    - 若需要进入下一轮 LangGraph Loop 3 自修复（`repair_attempts < 2`），返回 `{"needs_repair": True, ...}`；
    - 否则完成最终零幻觉渲染并返回 `{"needs_repair": False, "final_report": FinalReport, "causal_context": ...}`。
    """
    c_ctx = dict(causal_context or {})
    art_map = {a.artifact_id: a for a in artifacts}
    active_facts = memory.background.active_facts()
    linked_plans = get_linked_plans(memory)

    claims, claim_index, boundaries, actual_time_range = extract_claims_and_boundaries(artifacts)
    prefix, unparsed_warn_prefix = _build_prefix_and_warnings(ctx, actual_time_range, boundaries)

    if ctx.intent.oos_boundary_note:
        boundaries.append(ctx.intent.oos_boundary_note)

    if is_frozen and gate_missing_descriptions:
        for desc in gate_missing_descriptions:
            boundaries.append(f"预算/停滞冻结未完缺口：{desc}")

    det_report_tpl = build_deterministic_report_template(
        ctx=ctx,
        catalog=rt.catalog,
        artifacts=artifacts,
        claims=claims,
        claim_index=claim_index,
        causal_context=c_ctx,
        actual_time_range=actual_time_range,
        unparsed_warn_prefix=unparsed_warn_prefix,
        prefix=prefix,
        memory=memory,
        plan_action=plan_action,
        linked_plans=linked_plans,
    )
    det_chat_tpl = build_deterministic_chat_summary_template(
        ctx=ctx,
        artifacts=artifacts,
        claims=claims,
        claim_index=claim_index,
        causal_context=c_ctx,
        actual_time_range=actual_time_range,
        unparsed_warn_prefix=unparsed_warn_prefix,
        memory=memory,
        plan_action=plan_action,
        linked_plans=linked_plans,
    )

    chosen_report_tpl = det_report_tpl
    chosen_chat_tpl: str | None = None
    llm_live = bool(llm_client is not None and getattr(llm_client, "is_live", False))

    if llm_live and claims and llm_client is not None:
        repair_report = True
        repair_chat = True
        if repair_attempts > 0 and prev_diagnostics:
            failing_fields = {str(d.get("target_field") or "") for d in prev_diagnostics}
            if failing_fields and failing_fields <= {"report_markdown", "chat_summary"}:
                repair_report = "report_markdown" in failing_fields or not prev_draft_report
                repair_chat = "chat_summary" in failing_fields

        if repair_attempts > 0:
            sys_prompt, structured_input = _build_compact_repair_input(
                ctx=ctx,
                claims=claims,
                active_facts=active_facts,
                repair_attempts=repair_attempts,
                prev_draft_report=prev_draft_report,
                prev_draft_chat=prev_draft_chat,
                prev_diagnostics=prev_diagnostics,
                repair_report=repair_report,
                repair_chat=repair_chat,
            )
        else:
            sys_prompt, structured_input = _build_llm_synthesis_input(
                rt=rt,
                ctx=ctx,
                memory=memory,
                plan_action=plan_action,
                linked_plans=linked_plans,
                artifacts=artifacts,
                claims=claims,
                claim_index=claim_index,
                causal_context=c_ctx,
            )

        llm_res: dict[str, Any] | None = None
        llm_err_reason: str | None = None
        try:
            raw_out = llm_client.chat_json(
                system_prompt=sys_prompt,
                user_prompt=json.dumps(structured_input, ensure_ascii=False),
            )
            if isinstance(raw_out, dict):
                llm_res = raw_out
            else:
                llm_err_reason = "llm_non_dict_response"
        except Exception as exc:
            llm_err_reason = f"llm_call_error: {exc}"

        if llm_res is not None:
            cand_rep = (
                llm_res.get("report_markdown")
                or llm_res.get("markdown")
                or llm_res.get("direct_answer_template")
            )
            if not cand_rep and repair_attempts > 0 and not repair_report and prev_draft_report:
                cand_rep = prev_draft_report
            cand_cs = llm_res.get("chat_summary")
            if not cand_cs and repair_attempts > 0 and not repair_chat and prev_draft_chat:
                cand_cs = prev_draft_chat

            if not isinstance(cand_rep, str) or len(cand_rep.strip()) < 20:
                # 兼容仅实现意图路由返回的轻量测试桩：不触发无效修复重试，直接回退确定性模板
                c_ctx["llm_synthesis_used"] = False
                c_ctx["llm_synthesis_fallback_reason"] = "llm_missing_report_markdown"
            else:
                diag_res = diagnose_dual_layer_drafts(
                    draft_report=cand_rep,
                    draft_chat=cand_cs if isinstance(cand_cs, str) else None,
                    claims=claims,
                    active_facts=active_facts,
                )
                both_ok = diag_res["report_valid"] and (
                    not diag_res["chat_provided"] or diag_res["chat_valid"]
                )

                if not both_ok and repair_attempts < MAX_VERIFIER_REPAIRS:
                    next_attempt = repair_attempts + 1
                    target_fld = (
                        "report_markdown" if not diag_res["report_valid"] else "chat_summary"
                    )
                    rt.logger.emit(
                        "agent_trace",
                        "verifier_repair_triggered",
                        {
                            "analysis_id": ctx.analysis_id,
                            "attempt": next_attempt,
                            "max_repairs": MAX_VERIFIER_REPAIRS,
                            "target_field": target_fld,
                            "diagnostic_count": len(diag_res["all_diagnostics"]),
                        },
                    )
                    return {
                        "needs_repair": True,
                        "repair_attempts": next_attempt,
                        "target_field": target_fld,
                        "draft_report_template": cand_rep.strip(),
                        "draft_chat_summary_template": diag_res["cleaned_chat_template"],
                        "verifier_diagnostics": diag_res["all_diagnostics"],
                        "repair_hint": diag_res["combined_repair_hint"],
                        "causal_context": c_ctx,
                    }

                # 通过核验，或已满 2 轮自修复进入独立颗粒度降级保底
                if diag_res["report_valid"]:
                    chosen_report_tpl = _join_prefix_and_body(
                        unparsed_warn_prefix, prefix, cand_rep
                    )
                    c_ctx["llm_synthesis_used"] = True
                    c_ctx["llm_synthesis_fallback_reason"] = None
                else:
                    rep_errs = diag_res["report_diag"].get("errors") or ["verifier_rejected"]
                    has_bare = bool(diag_res["report_diag"].get("bare_number_tokens"))
                    fb_tag = "bare_number_rejected" if has_bare else "verifier_rejected"
                    fb_reason = f"{fb_tag}: {'; '.join(str(e) for e in rep_errs)}"
                    c_ctx["llm_synthesis_used"] = False
                    c_ctx["llm_synthesis_fallback_reason"] = fb_reason
                    rt.logger.emit(
                        "agent_trace",
                        "llm_synthesis_fallback",
                        {
                            "analysis_id": ctx.analysis_id,
                            "reason": fb_reason,
                            "repair_attempts": repair_attempts,
                        },
                    )

                if diag_res["chat_provided"] and diag_res["chat_valid"]:
                    chosen_chat_tpl = diag_res["cleaned_chat_template"]
        else:
            if repair_attempts > 0 and not repair_report and prev_draft_report:
                prev_diag = diagnose_dual_layer_drafts(
                    draft_report=prev_draft_report,
                    draft_chat=None,
                    claims=claims,
                    active_facts=active_facts,
                )
                if prev_diag["report_valid"]:
                    chosen_report_tpl = _join_prefix_and_body(
                        unparsed_warn_prefix, prefix, prev_draft_report
                    )
                    c_ctx["llm_synthesis_used"] = True
                    c_ctx["llm_synthesis_fallback_reason"] = None
                else:
                    c_ctx["llm_synthesis_used"] = False
                    c_ctx["llm_synthesis_fallback_reason"] = llm_err_reason or "llm_offline"
            else:
                c_ctx["llm_synthesis_used"] = False
                c_ctx["llm_synthesis_fallback_reason"] = llm_err_reason or "llm_offline"

    # 最终程序级双轨真值核验（100% 过 verify_claims_against_artifacts + render_and_verify_direct_answer）
    claim_errs = verify_claims_against_artifacts(claims, art_map)
    rendered_ans, ans_errs = render_and_verify_direct_answer(
        chosen_report_tpl,
        claims,
        domain_fact_texts=active_facts,
    )
    if ans_errs and chosen_report_tpl != det_report_tpl:
        # 二次安全阀：若拼接前缀后出现意外裸数字，立即退回确定性模板
        chosen_report_tpl = det_report_tpl
        c_ctx["llm_synthesis_used"] = False
        c_ctx["llm_synthesis_fallback_reason"] = f"verifier_rejected: {'; '.join(ans_errs)}"
        rendered_ans, ans_errs = render_and_verify_direct_answer(
            chosen_report_tpl,
            claims,
            domain_fact_texts=active_facts,
        )
    rendered_ans = _normalize_direct_answer_headings(rendered_ans)

    all_errs = claim_errs + ans_errs
    if all_errs:
        boundaries.extend([f"核验告警: {e}" for e in all_errs])

    if is_frozen:
        output_mode = "PARTIAL_BUDGET"
    elif all_errs or stop_reason in ("GATE_REJECTED", "OUT_OF_SCOPE_HONEST_REFUSAL"):
        output_mode = "FACT_ONLY_NEED_EXPERT"
    else:
        output_mode = "CONCLUSIVE"

    rendered_chat_summary = _finalize_chat_summary_safe(
        primary_tpl=chosen_chat_tpl,
        fallback_tpl=det_chat_tpl,
        claims=claims,
        active_facts=active_facts,
        rendered_report_len=len(rendered_ans),
        primary_intent=ctx.intent.primary_intent,
    )

    code_handoff = _build_code_handoff_if_needed(rt=rt, ctx=ctx, artifacts=artifacts)

    suggested_actions: list[str] = []
    if c_ctx and isinstance(c_ctx.get("causal_evaluation"), dict):
        top_h = c_ctx["causal_evaluation"].get("top_hypothesis") or {}
        for step in (top_h.get("engineering_next_steps") or [])[:4]:
            if step and str(step) not in suggested_actions:
                suggested_actions.append(str(step))
    suggested_actions.append(
        "可在工作台图上框选异常区间发起定向深挖，或点击数据点毫秒级回查原始 CSV 行号。"
    )

    report = FinalReport(
        analysis_id=ctx.analysis_id,
        output_mode=output_mode,  # type: ignore[arg-type]
        stop_reason=stop_reason,
        direct_answer_template=chosen_report_tpl,
        direct_answer=rendered_ans,
        chat_summary=rendered_chat_summary,
        verified_claims=claims,
        boundary_and_gaps=list(dict.fromkeys(boundaries)),
        code_handoff_payload=code_handoff,
        suggested_expert_actions=suggested_actions,
    )
    art_refs = [ArtifactRef.model_validate(a.model_dump()) for a in artifacts]
    report.rendered_markdown = render_final_report_markdown(report, art_refs)

    rt.logger.emit(
        "agent_trace",
        "verifier_checked",
        {
            "analysis_id": ctx.analysis_id,
            "output_mode": output_mode,
            "claim_count": len(claims),
            "error_count": len(all_errs),
            "repair_attempts": repair_attempts,
            "llm_synthesis_used": bool(c_ctx.get("llm_synthesis_used", False)),
        },
    )

    return {
        "needs_repair": False,
        "final_report": report,
        "causal_context": c_ctx,
        "repair_attempts": repair_attempts,
        "verifier_diagnostics": [],
    }
