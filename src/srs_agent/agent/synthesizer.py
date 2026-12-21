"""Node 5 全意图受控 {{claim:id}} 双层合成与有界 max_repairs=2 零幻觉自修复引擎（v6.2）。

核心职责：
1. 汇总本轮新产物与跨轮零重算复用产物（含跨计划关联产物），预展开 VerifiedClaim 声明表；
2. 构建确定性双层保底模板（det_report_tpl + det_chat_tpl，覆盖全部十类意图、SUPPLEMENT_FACTS 射频物理精炼与 CROSS_PLAN_CORRELATE 跨计划联合归因）；
3. 当 llm_client.is_live == True 时，注入 claim_table + Layer M1 BackgroundMemory + Layer M2 HypothesisLedger + LinkedPlans + field_contexts 执行受控双层合成；
4. 调用 verifier.diagnose_template_against_claims(..., domain_fact_texts=active_facts) 执行零裸数字与占位符强核验；
5. 若检出违规且 repair_attempts < 2，产出结构化 VerifierDiagnostic 与 repair_hint 驱动 LangGraph Loop 3 自环原地修复；满 2 次自修复后执行报告/摘要独立颗粒度降级保底，确保 100% 零数值幻觉落盘。
"""

from __future__ import annotations

from collections.abc import Sequence
import json
from pathlib import Path
import re
from typing import Any, Literal, TypeVar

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
    ClaimableMetric,
    ConclusionProposal,
    EvidenceType,
    FinalReport,
    InvestigationPlan,
    PremiseVerdict,
    PrimaryIntent,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from ..tools.registry import ToolRuntime
from ..verifier import (
    _PV_DEFECT_WORST_PREMISE_RE,
    claimable_metric_to_verified_claim,
    clone_or_normalize_verified_claim,
    diagnose_template_against_claims,
    question_has_user_premise,
    render_and_verify_direct_answer,
    validate_premise_verdicts,
    verify_claims_against_artifacts,
    verify_natural_report_dual_ledger,
    verify_report_template,
)
from .code_handoff import build_code_handoff_payload
from .memory import get_linked_plans

MAX_VERIFIER_REPAIRS = 2
_CLAIM_PLACEHOLDER_RE = re.compile(r"\{\{\s*(?:claim:)?[A-Za-z0-9_.$:\-\[\]]+\s*\}\}")
_BLOCK_MD_START_RE = re.compile(r"^(?:#{1,6}\s+|[-*+]\s+|>\s+|\d+\.\s+|\|)")
_H2_HEADING_LINE_RE = re.compile(r"(?m)^##\s+(?:[一二三四五六七八九十]+[、.．]\s*)?(.+?)\s*$")
_H1_HEADING_LINE_RE = re.compile(r"(?m)^#\s+(?:[一二三四五六七八九十]+[、.．]\s*)?(.+?)\s*$")
_LOCAL_UNIX_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9_/:])/(?:home|Users|tmp|var|opt|etc|root|mnt|srv|workspace)/[^\s`'\"<>|),;，。；）]+"
)
_LOCAL_WIN_PATH_RE = re.compile(r"(?<![A-Za-z0-9_])[A-Za-z]:\\[^\s`'\"<>|),;，。；）]+")


def _redact_local_paths(text: str) -> str:
    """V-52 路径脱敏：清洗意外泄露的服务器本地绝对路径（保留 `/api/...` 安全路由）。"""
    s = _LOCAL_UNIX_PATH_RE.sub("[local-path]", str(text or ""))
    s = _LOCAL_WIN_PATH_RE.sub("[local-path]", s)
    return s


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
    """从有序产物列表提取 VerifiedClaim 表（优先核心因果/变点/特性/联合产物，透传 Provenance 2.0 元数据）与边界限制。"""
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
                    provenance_kind=cm.provenance_kind,
                    sql_or_op_digest=cm.sql_or_op_digest,
                    sample_size=cm.sample_size,
                    status=cm.status,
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


_EXPECTED_DIR_ZH: dict[str, str] = {
    "UP": "上升",
    "DOWN": "下降",
    "HIGHER": "偏高",
    "LOWER": "偏低",
    "EXISTS": "存在",
    "ZERO": "为零",
}


_INTERNAL_TIME_COORD_RE = re.compile(
    r"(?:ts_epoch_ms|ts_rel_sec)\s*[=:：]?\s*[+\-]?\d+(?:\.\d+)?|\b1[6-9]\d{11}\b",
    re.IGNORECASE,
)


def _redact_internal_time_coords(text: str) -> str:
    """清除 next_mining_leads 或提示文本中可能残留的内部对齐坐标（ts_epoch_ms=1792... / ts_rel_sec=...）。"""
    s = str(text or "")
    if not s:
        return s
    s = re.sub(r"以\s*ts_epoch_ms\s*[=:：]?\s*\d{10,15}\s*为界", "以突变时刻为界", s, flags=re.IGNORECASE)
    s = re.sub(r"(?:ts_epoch_ms|ts_rel_sec)\s*[=:：]?\s*[+\-]?\d+(?:\.\d+)?", "对应墙钟时刻", s, flags=re.IGNORECASE)
    s = re.sub(r"\b1[6-9]\d{11}\b", "对应墙钟时刻", s)
    return s


def sanitize_next_mining_leads(
    raw_leads: Any,
    *,
    max_items: int = 4,
) -> list[dict[str, str]]:
    """规范化下一步深挖建议芯片列表：仅保留非空 label 与 question，去重并限长 max_items（默认 4）。"""
    if not isinstance(raw_leads, (list, tuple)):
        return []
    out: list[dict[str, str]] = []
    seen_questions: set[str] = set()
    for item in raw_leads:
        if not isinstance(item, dict):
            continue
        label = _redact_internal_time_coords(_redact_local_paths(str(item.get("label") or "").strip()))
        question = _redact_internal_time_coords(_redact_local_paths(str(item.get("question") or "").strip()))
        if not label or not question:
            continue
        norm_q = re.sub(r"\s+", " ", question).lower()
        if norm_q in seen_questions:
            continue
        seen_questions.add(norm_q)
        out.append({"label": label[:48], "question": question[:240]})
        if len(out) >= max_items:
            break
    return out


def _extract_proposal_fields(
    conclusion_proposal: dict[str, Any] | ConclusionProposal | None,
    state: dict[str, Any] | None = None,
) -> tuple[list[PremiseVerdict | dict[str, Any]], list[dict[str, str]], list[str], str]:
    """统一提取 conclusion_proposal 与 state 中的 premise_verdicts / next_mining_leads / summary_points / conclusion_kind。"""
    prop = conclusion_proposal
    if prop is None and isinstance(state, dict):
        prop = state.get("conclusion_proposal")

    raw_verdicts: list[PremiseVerdict | dict[str, Any]] = []
    raw_leads: list[Any] = []
    summary_points: list[str] = []
    conclusion_kind = "DESCRIPTIVE_OBSERVATION"

    if isinstance(prop, ConclusionProposal):
        raw_verdicts.extend(prop.premise_verdicts)
        raw_leads.extend(prop.next_mining_leads)
        summary_points.extend(str(p).strip() for p in prop.summary_points if str(p).strip())
        conclusion_kind = prop.conclusion_kind.value
    elif isinstance(prop, dict):
        pv_list = prop.get("premise_verdicts")
        if isinstance(pv_list, list):
            raw_verdicts.extend(pv_list)
        nl_list = prop.get("next_mining_leads")
        if isinstance(nl_list, list):
            raw_leads.extend(nl_list)
        sp_list = prop.get("summary_points")
        if isinstance(sp_list, list):
            summary_points.extend(str(p).strip() for p in sp_list if str(p).strip())
        ck_val = prop.get("conclusion_kind")
        if ck_val is not None:
            conclusion_kind = str(getattr(ck_val, "value", ck_val))

    if isinstance(state, dict):
        if not raw_verdicts and isinstance(state.get("premise_verdicts"), list):
            raw_verdicts.extend(state["premise_verdicts"])
        if isinstance(state.get("next_mining_leads"), list):
            raw_leads.extend(state["next_mining_leads"])

    return raw_verdicts, sanitize_next_mining_leads(raw_leads, max_items=4), summary_points, conclusion_kind


_DISPLAY_PSEUDO_UNITS_LOWER: frozenset[str] = frozenset(
    {"id", "raw", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "count"}
)
_RAW_PSEUDO_UNIT_RE = re.compile(r"(?<=\d)\s+raw\b", re.IGNORECASE)


def _strip_raw_pseudo_unit(text: str) -> str:
    """Issue 4.2: 剥离数值后方的伪单位 `raw`（如 `Δ=+33 raw` / `1 raw`），严禁误伤 `v_l1_srs_raw` 等标识符。"""
    return _RAW_PSEUDO_UNIT_RE.sub("", str(text or ""))


def _sanitize_derived_deltas(deltas: Sequence[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """剥离 auto_derived_deltas 中的伪单位（如 `raw`）及文本字段里的 `\\d raw` 伪单位。"""
    cleaned: list[dict[str, Any]] = []
    for item in deltas or []:
        if not isinstance(item, dict):
            continue
        nd = dict(item)
        u_raw = str(nd.get("unit") or "").strip()
        if u_raw and u_raw.lower() in _DISPLAY_PSEUDO_UNITS_LOWER:
            nd["unit"] = ""
        for k in ("label", "text", "summary", "group_a", "group_b"):
            if isinstance(nd.get(k), str) and nd[k]:
                nd[k] = _strip_raw_pseudo_unit(nd[k])
        cleaned.append(nd)
    return cleaned


def _format_claim_value_for_display(
    value: Any,
    unit: str = "",
    *,
    force_plus_sign: bool = False,
) -> str:
    if value is None:
        return "NULL（覆盖受限）"
    u = str(unit or "").strip()
    u_low = u.lower()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        fval = float(value)
        if u_low == "ratio":
            pct = round(fval * 100.0, 2) if 0.0 <= abs(fval) <= 1.0 else round(fval, 4)
            sign = "+" if (force_plus_sign and pct > 0) else ""
            return f"{sign}{pct:g}%"
        val_s = f"+{fval:g}" if (force_plus_sign and fval > 0) else f"{fval:g}"
    else:
        val_s = str(value)
    if not u or u_low in _DISPLAY_PSEUDO_UNITS_LOWER:
        return val_s
    sep = "" if u in ("%", "pp", "x") else " "
    return f"{val_s}{sep}{u}"


_BANNER_COL_ZH_MAP: dict[str, str] = {
    "cnt": "命中记录数",
    "count": "记录数",
    "n": "样本量",
    "rows_cnt": "记录数",
    "hit_cnt": "命中样本数",
    "pre_sinr": "前置 SINR",
    "presinr": "前置 SINR",
    "sinr_p50": "SINR 中位数",
    "ni_p50": "底噪 NI 中位数",
    "ni_lin_mean": "底噪 NI 线性均值",
    "rsrp_p50": "RSRP 中位数",
    "rsrp_lin_mean": "RSRP 线性均值",
    "ta_p50": "TA 中位数",
    "ta_delta": "TA 变化量",
    "bler": "BLER 误码率",
    "avg_bler": "平均 BLER",
    "nack_ratio": "NACK 比例",
    "nack_pct": "NACK 占比",
    "avg_rank": "平均调度 Rank",
    "avg_mcs": "平均 MCS",
    "byte_per_rb": "单 RB 谱效",
    "tpt_delta_pct": "吞吐变化率",
    "on_ratio_pct": "生效率",
}


def _format_clean_banner_label(claim: VerifiedClaim | None, fallback_id: str) -> str:
    """将可能混入英文 SQL purpose 的 Claim 标签净化为简洁中文指标名，避免英文长句污染中文横幅。"""
    if claim is None:
        return fallback_id
    raw_lbl = str(claim.claim_text or "").strip()
    mpath = str(claim.metric_path or "").strip()
    col_tok = mpath.rsplit("::", 1)[-1].rsplit(".", 1)[-1].strip() if mpath else ""

    # 若 raw_lbl 含中文且不含过长英文句子，直接保留
    has_cjk = bool(re.search(r"[\u4e00-\u9fff]", raw_lbl))
    ascii_words = re.findall(r"[A-Za-z]{3,}", raw_lbl)
    if has_cjk and len(ascii_words) <= 4 and len(raw_lbl) <= 48:
        return raw_lbl

    # 提取可选分组前缀（如 [101_0] / [Arm B]）
    grp_prefix = ""
    m_grp = re.search(r"(\[[^\]]{1,24}\])", raw_lbl)
    if m_grp:
        grp_prefix = m_grp.group(1) + " "

    if col_tok:
        col_low = col_tok.lower()
        if col_low in _BANNER_COL_ZH_MAP:
            return f"{grp_prefix}{_BANNER_COL_ZH_MAP[col_low]}({col_tok})".strip()
        return f"{grp_prefix}{col_tok}".strip()

    if raw_lbl and len(raw_lbl) <= 36 and not (len(ascii_words) >= 5 and not has_cjk):
        return raw_lbl
    return fallback_id


_BANNER_DISPERSION_RE = re.compile(
    r"(?:std|stddev|iqr|spread|range|var|标准差|四分位距|极差|波动|离散|抖动)",
    re.IGNORECASE,
)
_BANNER_SIGNED_DELTA_RE = re.compile(
    r"(?:delta|diff|change|shift|jump|gain_pct|tpt_delta|变化|差值|净变|增幅|降幅|抬升|衰减)",
    re.IGNORECASE,
)
_BANNER_LOWER_IS_BETTER_RE = re.compile(
    r"(?:ni|bler|nack|delay|err|干扰|底噪|误块|时延|错包)",
    re.IGNORECASE,
)
_BANNER_BASELINE_LEVEL_RE = re.compile(
    r"(?:mean|avg|p50|median|p90|p95|min|max|均值|中位数|分位|样本量|记录数|cnt|count)",
    re.IGNORECASE,
)


def build_anti_sycophancy_banners(
    premise_verdicts: Sequence[PremiseVerdict],
    claim_map: dict[str, VerifiedClaim],
) -> tuple[str, str]:
    """当存在 verdict=='REFUTED' 或 'BOTH_REFUTED' 的 PremiseVerdict 时，生成不可错认的粗体首句纠偏/双证伪横幅。"""
    refuted = [pv for pv in premise_verdicts if pv.verdict in ("REFUTED", "BOTH_REFUTED")]
    if not refuted:
        return "", ""

    has_both = any(pv.verdict == "BOTH_REFUTED" for pv in refuted)
    target_verdicts = [pv for pv in refuted if pv.verdict == "BOTH_REFUTED"] if has_both else refuted

    by_path: dict[str, VerifiedClaim] = {c.metric_path: c for c in claim_map.values() if c.metric_path}
    report_clauses: list[str] = []
    chat_clauses: list[str] = []
    seen_verdict_keys: set[tuple[str, str, str]] = set()

    for pv in target_verdicts:
        claim = claim_map.get(pv.verified_claim_id) or by_path.get(pv.verified_claim_id)
        cid = claim.claim_id if claim is not None else pv.verified_claim_id
        claim_label = _format_clean_banner_label(claim, cid)
        raw_val = claim.value if (claim is not None and claim.value is not None) else pv.actual_numeric_value
        unit = claim.unit if claim is not None else ""
        num_val = float(raw_val) if isinstance(raw_val, (int, float)) and not isinstance(raw_val, bool) else None

        meta_sig = f"{claim.metric_path if claim else ''} {claim.claim_text if claim else ''} {claim_label}"
        is_dispersion = bool(_BANNER_DISPERSION_RE.search(meta_sig))
        is_signed_delta = bool(_BANNER_SIGNED_DELTA_RE.search(meta_sig)) or (
            unit in ("pp", "%") and not is_dispersion and not bool(_BANNER_BASELINE_LEVEL_RE.search(meta_sig))
        )
        is_baseline_level = bool(not is_signed_delta and not is_dispersion and _BANNER_BASELINE_LEVEL_RE.search(meta_sig))
        is_lower_is_better = bool(_BANNER_LOWER_IS_BETTER_RE.search(meta_sig))

        # 仅当核心证据为真实有符号增量/变化率时才前置 "+"，严禁给标准差或单臂绝对均值强加 "+"
        force_plus = bool(
            is_signed_delta and pv.expected_direction in ("DOWN", "LOWER") and num_val is not None and num_val > 0
        )
        val_disp = _format_claim_value_for_display(raw_val, unit, force_plus_sign=force_plus)
        dir_zh = _EXPECTED_DIR_ZH.get(pv.expected_direction, pv.expected_direction)
        premise_txt = _redact_local_paths(pv.premise_text.strip() or pv.premise_id)

        dedup_key = (pv.verdict, premise_txt, cid)
        if dedup_key in seen_verdict_keys:
            continue
        seen_verdict_keys.add(dedup_key)

        if pv.verdict == "BOTH_REFUTED":
            report_clauses.append(
                f"用户提出的二选一假设「{premise_txt}」两项均被表内实测数据排除（BOTH_REFUTED）："
                f"引擎核验核心证据 `{claim_label}`（`{cid}`）实测为 {val_disp}，两项候选假设均与实测物理一致性冲突，严禁勉强择一。"
            )
            chat_clauses.append(
                f"「{premise_txt}」两项均被表内实测排除（BOTH_REFUTED）：`{claim_label}` 实测为 {val_disp}（`{cid}`）。"
            )
            continue

        if is_dispersion and num_val is not None and num_val > 0:
            contrast_phrase = "实测波动幅度较大、并不稳定，与预设前提不符"
        elif pv.expected_direction == "EXISTS" and num_val is not None and abs(num_val) <= 1e-9:
            contrast_phrase = "实测未发生（零翻转），并未出现该异常/变更"
        elif is_baseline_level:
            contrast_phrase = "与预设前提不符（请以全口径对比结果为准）"
        elif pv.expected_direction in ("DOWN", "LOWER") and num_val is not None and num_val > 0:
            contrast_phrase = (
                "实测未下降，反而上升" if is_lower_is_better else "实测未下降、并未退化，反而上升"
            )
        elif pv.expected_direction in ("UP", "HIGHER") and num_val is not None and num_val < 0:
            contrast_phrase = "实测未上升，反而下降"
        else:
            contrast_phrase = f"与预设方向（{dir_zh}）相反"

        report_clauses.append(
            f"用户预设前提「{premise_txt}」不成立（REFUTED）：引擎核验指标 `{claim_label}`（`{cid}`）"
            f"实测为 {val_disp}，{contrast_phrase}，该前提不成立。"
        )
        chat_clauses.append(
            f"「{premise_txt}」不成立（REFUTED）：`{claim_label}` 实测为 {val_disp}（`{cid}`），{contrast_phrase}。"
        )

    report_clauses = list(dict.fromkeys(report_clauses))
    chat_clauses = list(dict.fromkeys(chat_clauses))
    chat_clauses = chat_clauses[:1] if has_both else chat_clauses[:2]

    rep_tag = "【前提纠偏 / 双证伪裁决 (BOTH_REFUTED)】" if has_both else "【前提纠偏 / 结论前置】"
    chat_tag = "【双证伪裁决 (BOTH_REFUTED)】" if has_both else "【前提纠偏】"
    report_banner = f"**{rep_tag}{' '.join(report_clauses)}**"
    chat_banner = sanitize_chat_summary_text(f"**{chat_tag}{' '.join(chat_clauses)}**")
    return report_banner, chat_banner


def _prepend_anti_sycophancy_banner(body: str, banner: str, *, is_chat: bool = False) -> str:
    b = (banner or "").strip()
    t = (body or "").strip()
    if not b:
        return t
    if not t:
        return b
    if "【前提纠偏" in t[:64] or "【双证伪裁决" in t[:64]:
        return t
    if is_chat:
        return sanitize_chat_summary_text(f"{b}\n{t}")
    return f"{b}\n\n{t}"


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
    conclusion_proposal: dict[str, Any] | ConclusionProposal | None = None,
    next_mining_leads: list[dict[str, str]] | None = None,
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

    # v7.0 PremiseVerdict 核验与 next_mining_leads 提取（当显式传入 conclusion_proposal / next_mining_leads 时生效）
    raw_verdicts, proposal_leads, _, _ = _extract_proposal_fields(
        conclusion_proposal,
        {"next_mining_leads": next_mining_leads} if next_mining_leads else None,
    )
    validated_verdicts: list[PremiseVerdict] = []
    if raw_verdicts:
        validated_verdicts, pv_violations = validate_premise_verdicts(raw_verdicts, claims)
        boundaries.extend(pv_violations)
    claim_map = {c.claim_id: c for c in claims}
    report_banner, chat_banner = build_anti_sycophancy_banners(validated_verdicts, claim_map)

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
            if validated_verdicts:
                structured_input["premise_verdicts"] = [
                    pv.model_dump(mode="json") for pv in validated_verdicts
                ]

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
    if report_banner:
        rendered_ans = _prepend_anti_sycophancy_banner(rendered_ans, report_banner, is_chat=False)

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
    if chat_banner:
        rendered_chat_summary = _prepend_anti_sycophancy_banner(
            rendered_chat_summary, chat_banner, is_chat=True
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
        next_mining_leads=proposal_leads,
        premise_verdicts=validated_verdicts,
    )
    art_refs = [ArtifactRef.model_validate(a.model_dump()) for a in artifacts]
    art_refs = _filter_empty_placeholder_charts(art_refs, artifacts=artifacts)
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


# ============================================================================
# BesaMaster v7.0-Lean: SQL-First Synthesizer 2.0 & Universal Table Fallback
# ============================================================================


_METADATA_CLAIM_PATH_RE = re.compile(
    r"(?:^|\.|::)(?:valid_rows|total_rows|audit_row_count|audit_row_cnt|cell_count|"
    r"dataset_count|columns_indexed|matched_count|view_count)$",
    re.IGNORECASE,
)
_METADATA_CLAIM_LABEL_RE = re.compile(
    r"(?:有效行|总行数|小区数|列数|字段数|流控审计行|数据集数)",
    re.IGNORECASE,
)


def _is_workspace_metadata_claim(claim: VerifiedClaim) -> bool:
    """识别 discover_workspace 产生的元信息指标（如有效行数/小区数），避免在保底表中淹没业务指标。"""
    mp = str(claim.metric_path or "")
    lbl = str(claim.claim_text or "")
    if _METADATA_CLAIM_PATH_RE.search(mp):
        return True
    if claim.provenance_kind == "deterministic_tool" and _METADATA_CLAIM_LABEL_RE.search(lbl):
        return True
    return False


_BULK_JOINT_CLAIM_RE = re.compile(r"(?:joint_l1_l2|ambr_mapping)", re.IGNORECASE)


def _prioritize_claims_for_display(claims: Sequence[VerifiedClaim]) -> list[VerifiedClaim]:
    """将业务分析指标排在工作区元数据之前，且让聚焦 stat_tool 探针指标与聚合型 sandbox_sql（sample_size is None 或 >1）
    同列最高优先级（保持时序），严防 N=1 明细行 LIMIT SQL 挤占 anchor_anomaly_window / periodic.* / decompose 等核心断言，
    同时保留定向聚合 sandbox_sql 优先于大体积 joint_l1_l2 批量断言的行为（W3-A4）。"""
    art_counts: dict[str, int] = {}
    pos_by_idx: list[int] = []
    for c in claims:
        aid = str(getattr(c, "artifact_id", "") or "")
        pos = art_counts.get(aid, 0)
        pos_by_idx.append(pos)
        art_counts[aid] = pos + 1

    def _sort_key(item: tuple[int, VerifiedClaim]) -> tuple[int, int, int]:
        idx, c = item
        is_meta = 1 if _is_workspace_metadata_claim(c) else 0
        aid = str(getattr(c, "artifact_id", "") or "")
        mp_low = str(c.metric_path or "").lower()
        dig_low = str(c.sql_or_op_digest or "").lower()
        sig = f"{aid} {mp_low} {dig_low}"
        is_bulk_joint = (
            c.provenance_kind != "sandbox_sql"
            and (bool(_BULK_JOINT_CLAIM_RE.search(sig)) or art_counts.get(aid, 0) > 48)
        )
        # V-72: 降权退化变点窗对比（delta==0.0 的 decompose_window_contrast / l1.stream.*.delta / comut.*.delta），
        # 避免其在账本上限截断前挤占实质性 SQL / 周期探针断言
        is_degen_zero_contrast = (
            c.provenance_kind != "sandbox_sql"
            and isinstance(c.value, (int, float))
            and not isinstance(c.value, bool)
            and abs(float(c.value)) <= 1e-9
            and (
                "decompose_window_contrast" in dig_low
                or "window_contrast" in sig
                or (
                    (".delta" in mp_low or mp_low.endswith("_delta") or "delta" in mp_low)
                    and (
                        "l1.stream." in mp_low
                        or "l1.res." in mp_low
                        or "comut." in mp_low
                        or "window" in mp_low
                        or "contrast" in mp_low
                    )
                )
            )
        )
        ss = getattr(c, "sample_size", None)
        is_n1_sql = (
            c.provenance_kind == "sandbox_sql"
            and isinstance(ss, int)
            and not isinstance(ss, bool)
            and ss == 1
        )
        is_agg_sql = c.provenance_kind == "sandbox_sql" and not is_n1_sql
        if is_degen_zero_contrast:
            prov_rank = 3
        elif (c.provenance_kind == "stat_tool" and not is_bulk_joint) or is_agg_sql:
            prov_rank = 0
        elif is_bulk_joint and pos_by_idx[idx] < 48:
            prov_rank = 1
        elif not is_bulk_joint:
            # N=1 single-row sandbox_sql dumps & remaining non-bulk claims
            prov_rank = 2
        else:
            prov_rank = 3
        return (is_meta, prov_rank, idx)

    return [c for _, c in sorted(enumerate(claims), key=_sort_key)]


def _collect_v70_claims_and_registry(
    *,
    claim_registry: dict[str, ClaimableMetric | dict[str, Any]] | None,
    artifacts: Sequence[ToolArtifact] | None,
    allow_raw_ref_compare: bool = False,
) -> tuple[list[VerifiedClaim], dict[str, ClaimableMetric], list[str], list[ArtifactRef]]:
    """统一汇聚 artifacts 与 claim_registry 中的 Provenance 2.0 指标、边界提示与产物指针（含图表），按 (artifact_id, metric_path) 隔离严防跨产物覆写。"""
    claims: list[VerifiedClaim] = []
    registry: dict[str, ClaimableMetric] = {}
    boundaries: list[str] = []
    art_refs: list[ArtifactRef] = []
    seen_claim_ids: set[str] = set()
    seen_scoped_paths: set[tuple[str, str]] = set()
    seen_art_ids: set[str] = set()

    # 预先从 artifacts 建立 (artifact_id, metric_path) 与 scoped_path 映射及 ArtifactRef（含图表）
    art_claims: list[VerifiedClaim] = []
    mp_to_art_id: dict[str, str] = {}
    if artifacts:
        art_list = list(artifacts)
        art_claims, _, art_bounds, _ = extract_claims_and_boundaries(art_list)
        boundaries.extend(_redact_local_paths(b) for b in art_bounds)
        for a in art_list:
            if a.artifact_id not in seen_art_ids:
                seen_art_ids.add(a.artifact_id)
                art_refs.append(ArtifactRef.model_validate(a.model_dump()))
            for mp in a.claimable_metrics:
                mp_to_art_id.setdefault(f"{a.artifact_id}::{mp}", a.artifact_id)
                mp_to_art_id.setdefault(mp, a.artifact_id)

    # 优先登记显式 claim_registry（保留调用方规范 claim_id，同时绑定真实 artifact_id）
    if claim_registry:
        for raw_cid, raw_cm in claim_registry.items():
            cid = str(raw_cid).strip()
            if not cid:
                continue
            explicit_aid = str(raw_cm.get("artifact_id") or "").strip() if isinstance(raw_cm, dict) else ""
            cm = (
                raw_cm.model_copy(deep=True)
                if isinstance(raw_cm, ClaimableMetric)
                else ClaimableMetric.model_validate(raw_cm)
            )
            registry[cid] = cm
            if cm.metric_path and cm.metric_path not in registry:
                registry[cm.metric_path] = cm

            is_tainted = str(getattr(cm, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED"
            if is_tainted:
                if not allow_raw_ref_compare:
                    continue
                if "【含硬件哨兵未清洗参考值】" not in (cm.label or ""):
                    cm.label = f"【含硬件哨兵未清洗参考值】{cm.label or cid}"
            if cm.coverage_status in ("partial", "unknown") and cm.is_exact_ratio:
                boundaries.append(
                    f"指标 `{cm.label or cid}` 覆盖状态为 `{cm.coverage_status}`（存在流控截断或结构异常），"
                    "按零偏差规范禁报精确比率。"
                )
                continue
            if cm.value is None:
                continue
            from ..tools.drilldown_and_sql import is_internal_time_align_col

            raw_col_tail = str(cm.metric_path or "").rsplit(".", 1)[-1].rsplit("::", 1)[-1]
            if is_internal_time_align_col(raw_col_tail, cm.value):
                continue
            if cid in seen_claim_ids:
                continue

            raw_mp = str(cm.metric_path or "")
            if "::" in raw_mp:
                pref_aid, inner_mp = raw_mp.split("::", 1)
                resolved_aid = explicit_aid or pref_aid or mp_to_art_id.get(raw_mp, "v70_registry")
                norm_mp = inner_mp
            else:
                resolved_aid = explicit_aid or mp_to_art_id.get(raw_mp, "v70_registry")
                norm_mp = raw_mp

            scoped_key = (resolved_aid, norm_mp)
            if norm_mp and scoped_key in seen_scoped_paths:
                continue
            vc = claimable_metric_to_verified_claim(cid, cm, artifact_id=resolved_aid)
            claims.append(vc)
            seen_claim_ids.add(cid)
            if norm_mp:
                seen_scoped_paths.add(scoped_key)

    # 补充仅存在于 artifacts 中而未在 claim_registry 出现的核验指标（按 artifact_id 严格隔离，物理跳过 SUPERSEDED_TAINTED 与内部时间戳）
    from ..tools.drilldown_and_sql import is_internal_time_align_col

    for vc in art_claims:
        norm_vc = clone_or_normalize_verified_claim(vc)
        if str(getattr(norm_vc, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED":
            if not allow_raw_ref_compare:
                continue
            if "【含硬件哨兵未清洗参考值】" not in (norm_vc.claim_text or ""):
                norm_vc.claim_text = f"【含硬件哨兵未清洗参考值】{norm_vc.claim_text or norm_vc.claim_id}"
        raw_mp = str(norm_vc.metric_path or "")
        inner_mp = raw_mp.split("::", 1)[1] if "::" in raw_mp else raw_mp
        if is_internal_time_align_col(inner_mp.rsplit(".", 1)[-1], norm_vc.value):
            continue
        scoped_key = (norm_vc.artifact_id, inner_mp)
        if inner_mp and scoped_key in seen_scoped_paths:
            continue
        cid = norm_vc.claim_id
        if cid in seen_claim_ids:
            suffix = 1
            while f"{cid}_{suffix}" in seen_claim_ids:
                suffix += 1
            norm_vc.claim_id = f"{cid}_{suffix}"
        claims.append(norm_vc)
        seen_claim_ids.add(norm_vc.claim_id)
        if inner_mp:
            seen_scoped_paths.add(scoped_key)
        cm_equiv = ClaimableMetric(
            metric_path=norm_vc.metric_path,
            value=norm_vc.value,
            unit=norm_vc.unit,
            label=norm_vc.claim_text,
            provenance_kind=norm_vc.provenance_kind,
            sql_or_op_digest=norm_vc.sql_or_op_digest,
            sample_size=norm_vc.sample_size,
        )
        registry.setdefault(norm_vc.claim_id, cm_equiv)
        if norm_vc.metric_path:
            registry.setdefault(f"{norm_vc.artifact_id}::{inner_mp}", cm_equiv)
            registry.setdefault(norm_vc.metric_path, cm_equiv)

    # INV-5 小样本风险边界自动注入（N < 10；超过 5 条时折叠汇总，避免短窗/多指标场景刷屏 150+ 条）
    small_sample_claims = [
        c for c in claims if isinstance(c.sample_size, int) and 0 < c.sample_size < 10
    ]
    _MAX_INDIVIDUAL_SMALL_SAMPLE_WARNINGS = 5
    for c in small_sample_claims[:_MAX_INDIVIDUAL_SMALL_SAMPLE_WARNINGS]:
        boundaries.append(
            f"小样本风险提示：指标 `{c.claim_text}`（`{c.claim_id}`）有效样本量 N={c.sample_size}（样本量偏小），"
            "结论仅供参考，严禁过度归因。"
        )
    if len(small_sample_claims) > _MAX_INDIVIDUAL_SMALL_SAMPLE_WARNINGS:
        extra_cnt = len(small_sample_claims) - _MAX_INDIVIDUAL_SMALL_SAMPLE_WARNINGS
        min_n = min(int(c.sample_size) for c in small_sample_claims if isinstance(c.sample_size, int))
        boundaries.append(
            f"小样本风险汇总：另有 {extra_cnt} 项小样本指标（有效样本量 N<10，最小 N={min_n}）已自动折叠汇总，"
            "相关明细均仅作参考，严禁过度归因。"
        )

    return claims, registry, list(dict.fromkeys(b for b in boundaries if b.strip())), art_refs


_TArtRef = TypeVar("_TArtRef")
_TRAILING_T0_SUFFIX_RE = re.compile(
    r"(?:\s*(?:（\s*t0\s*=(?:（[^）]*）|[^（）])*）|\(\s*t0\s*=(?:\([^)]*\)|[^()])*\)))+\s*$",
    re.IGNORECASE,
)
_REAL_HMS_RE = re.compile(
    r"(?:^|(?<!\d))(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?(?!\d)"
)
_LITERAL_T0_RE = re.compile(r"[（(]\s*t0\s*=\s*t0\s*[）)]", re.IGNORECASE)


def _art_field(obj: Any, key: str, default: Any = None) -> Any:
    """兼容 ArtifactRef / ToolArtifact / dict 的安全字段读取。"""
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _is_empty_placeholder_chart_ref(ref: ArtifactRef | ToolArtifact | dict[str, Any]) -> bool:
    """识别 0 行/无有效可绘制数据的诊断占位图，避免在同轮存在有效非空图时抢占默认 Tab 1。"""
    if not _art_field(ref, "chart_spec_path", None):
        return False
    rc = _art_field(ref, "row_count", None)
    if isinstance(rc, int) and not isinstance(rc, bool) and rc <= 0:
        return True
    hl = str(_art_field(ref, "brief_highlights", "") or "")
    return ("无有效可绘制数据" in hl) or ("诊断占位图" in hl)


def _load_json_dict_safe(path_str: str | None) -> dict[str, Any]:
    if not path_str:
        return {}
    try:
        p = Path(str(path_str))
        if p.is_file():
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return raw
    except Exception:
        return {}
    return {}


def _extract_echarts_title_and_series_cnt(spec: dict[str, Any]) -> tuple[str, int | None]:
    title = str(spec.get("title") or "").strip()
    series_cnt: int | None = None
    raw_series = spec.get("series")
    if isinstance(raw_series, list) and len(raw_series) > 0:
        series_cnt = len(raw_series)

    eopt = spec.get("echarts_option")
    if not isinstance(eopt, dict):
        cb = spec.get("children_breakdown")
        if isinstance(cb, dict) and isinstance(cb.get("echarts_option"), dict):
            eopt = cb["echarts_option"]
    if isinstance(eopt, dict):
        if not title:
            t_obj = eopt.get("title")
            if isinstance(t_obj, dict):
                title = str(t_obj.get("text") or "").strip()
            elif isinstance(t_obj, list) and t_obj and isinstance(t_obj[0], dict):
                title = str(t_obj[0].get("text") or "").strip()
        if series_cnt is None and isinstance(eopt.get("series"), list):
            series_cnt = len(eopt["series"])
    return title, series_cnt


def _inspect_chart_ref_meta(
    ref: ArtifactRef | ToolArtifact | dict[str, Any],
    art_by_id: dict[str, ToolArtifact | dict[str, Any]] | None = None,
) -> dict[str, Any]:
    aid = str(_art_field(ref, "artifact_id", "") or "")
    art = (art_by_id or {}).get(aid) if aid else None
    sd: dict[str, Any] = {}
    ref_sd = _art_field(ref, "summary_dict", None)
    art_sd = _art_field(art, "summary_dict", None) if art is not None else None
    summary_json_path = _art_field(ref, "summary_json_path", None)
    if isinstance(ref_sd, dict) and ref_sd:
        sd = ref_sd
    elif isinstance(art_sd, dict) and art_sd:
        sd = art_sd
    elif summary_json_path:
        loaded_sum = _load_json_dict_safe(summary_json_path)
        if isinstance(loaded_sum.get("summary_dict"), dict):
            sd = loaded_sum["summary_dict"]
        elif loaded_sum:
            sd = loaded_sum

    spec = _load_json_dict_safe(_art_field(ref, "chart_spec_path", None))
    spec_title, series_cnt = _extract_echarts_title_and_series_cnt(spec)
    title = spec_title or str(sd.get("title") or "").strip()
    title_base = _TRAILING_T0_SUFFIX_RE.sub("", title)
    title_norm = re.sub(r"\s+", " ", title_base).strip().lower()
    sub = str(spec.get("subtitle") or "").strip()
    hl = str(_art_field(ref, "brief_highlights", "") or "").strip()
    op_raw = str(
        sd.get("chart_mode")
        or sd.get("op")
        or (_art_field(art, "op", None) if art is not None else None)
        or _art_field(ref, "op", None)
        or _art_field(ref, "tool_name", "")
        or ""
    ).strip().lower()

    regime = str(sd.get("mutation_regime") or "").strip().upper()
    comb = f"{title} {sub} {hl}"
    mark_lines = spec.get("mark_lines") if isinstance(spec.get("mark_lines"), list) else []
    has_cp_mark = any(
        isinstance(ml, dict) and str(ml.get("kind") or "").lower() == "changepoint"
        for ml in mark_lines
    )
    rd = sd.get("regime_digest") if isinstance(sd.get("regime_digest"), dict) else {}
    has_step_alert = (
        bool(rd.get("step_alerts"))
        or "时序阶跃警示" in comb
        or "时序阶跃警示" in str(rd.get("summary_line") or "")
    )

    is_no_sig_mut = (
        regime == "NO_SIGNIFICANT_MUTATION"
        or "NO_SIGNIFICANT_MUTATION" in comb
        or "全窗平稳，无显著突变" in comb
        or "全窗平稳无显著突变" in comb
        or ("NEGLIGIBLE_DRIFT" in comb and not has_cp_mark and not has_step_alert)
    )
    is_genuine_mut = (not is_no_sig_mut) and (
        regime in ("SINGLE_CHANGEPOINT", "PERIODIC_INTRA_FRAME_MUTATION")
        or "SINGLE_CHANGEPOINT" in comb
        or "PERIODIC_INTRA_FRAME_MUTATION" in comb
        or has_cp_mark
        or has_step_alert
        or ("周期性" in comb and "突变" in comb)
        or ("变点定锚" in comb and "无显著突变" not in comb and "无突变" not in comb)
    )
    quality = (
        1 if _REAL_HMS_RE.search(title) else 0,
        0 if _LITERAL_T0_RE.search(title) else 1,
        1 if _REAL_HMS_RE.search(str(sd.get("changepoint_wall_hms") or "")) else 0,
    )
    return {
        "title_norm": title_norm,
        "series_cnt": series_cnt,
        "op_norm": op_raw,
        "is_no_sig_mut": is_no_sig_mut,
        "is_genuine_mut": is_genuine_mut,
        "quality": quality,
    }


def _filter_empty_placeholder_charts(
    art_refs: Sequence[_TArtRef],
    *,
    artifacts: Sequence[ToolArtifact | dict[str, Any]] | None = None,
) -> list[_TArtRef]:
    """当本轮已产出至少 1 张非空有效图时：
    1. 自动剔除同轮重试留下的 0 行空白占位图；
    2. 当本轮同时存在真实 SINGLE_CHANGEPOINT / PERIODIC_INTRA_FRAME_MUTATION / emit_chart step_alerts 图表与无关平稳探针的
       NO_SIGNIFICANT_MUTATION 图表时，抑制平稳探针图避免抢占默认 Tab 1；
    3. 按 (op, title_norm) 与 chart_spec (title_norm, series_count) 去重同轮重复图表（支持剥离尾部 t0=... 后缀，
       并按 HH:MM:SS > 无后缀 > t0=t0 的质量序原地替换，确保跨工具去重与顺序无关）。
    """
    has_valid_chart = any(
        bool(_art_field(r, "chart_spec_path", None)) and not _is_empty_placeholder_chart_ref(r)
        for r in art_refs
    )
    filtered = (
        [r for r in art_refs if not _is_empty_placeholder_chart_ref(r)]
        if has_valid_chart
        else list(art_refs)
    )

    art_by_id: dict[str, ToolArtifact | dict[str, Any]] = {}
    for a in artifacts or []:
        if isinstance(a, (ToolArtifact, dict)):
            aid = str(_art_field(a, "artifact_id", "") or "")
            if aid:
                art_by_id[aid] = a

    meta_by_idx: dict[int, dict[str, Any]] = {}
    has_genuine_mutation_chart = False
    for idx, r in enumerate(filtered):
        if _art_field(r, "chart_spec_path", None) or _art_field(r, "chart_html_path", None):
            m = _inspect_chart_ref_meta(r, art_by_id)
            meta_by_idx[idx] = m
            if m["is_genuine_mut"]:
                has_genuine_mutation_chart = True

    out: list[_TArtRef] = []
    out_quality: dict[int, tuple[int, int, int]] = {}
    seen_op_title: dict[tuple[str, str], int] = {}
    seen_title_series: dict[tuple[str, int | None], int] = {}
    for idx, r in enumerate(filtered):
        m = meta_by_idx.get(idx)
        if m is None:
            out.append(r)
            continue
        if has_genuine_mutation_chart and m["is_no_sig_mut"]:
            continue
        tn = m["title_norm"]
        opn = m["op_norm"]
        scnt = m["series_cnt"]
        quality: tuple[int, int, int] = m["quality"]
        if tn:
            prev_idx: int | None = None
            if opn and (opn, tn) in seen_op_title:
                prev_idx = seen_op_title[(opn, tn)]
            elif (tn, scnt) in seen_title_series:
                prev_idx = seen_title_series[(tn, scnt)]
            if prev_idx is not None:
                if quality > out_quality[prev_idx]:
                    out[prev_idx] = r
                    out_quality[prev_idx] = quality
                    if opn:
                        seen_op_title[(opn, tn)] = prev_idx
                    seen_title_series[(tn, scnt)] = prev_idx
                continue
            new_idx = len(out)
            out.append(r)
            out_quality[new_idx] = quality
            if opn:
                seen_op_title[(opn, tn)] = new_idx
            seen_title_series[(tn, scnt)] = new_idx
            continue
        out.append(r)
    return out


def _merge_state_artifact_refs(
    art_refs: list[ArtifactRef],
    state: dict[str, Any],
    *,
    artifacts: Sequence[ToolArtifact] | None = None,
) -> list[ArtifactRef]:
    """保留 state['turn_artifacts'] 中的 ArtifactRef（含 emit_chart / render_chart 图表指针），并执行空白占位剔除、平稳图抑制与重复图去重。"""
    out = list(art_refs)
    seen = {r.artifact_id for r in out}
    for raw in state.get("turn_artifacts") or []:
        try:
            ref = raw if isinstance(raw, ArtifactRef) else ArtifactRef.model_validate(raw)
        except Exception:
            continue
        if ref.artifact_id not in seen:
            seen.add(ref.artifact_id)
            out.append(ref)
    return _filter_empty_placeholder_charts(out, artifacts=artifacts)


def _extract_mutation_regime_signals(
    artifacts: Sequence[ToolArtifact | ArtifactRef] | None,
    claims: Sequence[VerifiedClaim] | None = None,
) -> dict[str, Any]:
    """从 anchor_anomaly_window 产物、emit_chart 时序阶跃警示与周期性断言提取定性信号与主维度事实。"""
    saw_no_sig = False
    saw_genuine = False
    priority_facts: list[str] = []
    seen_facts: set[str] = set()

    def _push_fact(msg: str) -> None:
        m = msg.strip()
        if m and m not in seen_facts:
            seen_facts.add(m)
            priority_facts.append(m)

    for art in artifacts or []:
        sd: dict[str, Any] = {}
        raw_sd = _art_field(art, "summary_dict", None)
        if isinstance(raw_sd, dict) and raw_sd:
            sd = raw_sd
        elif _art_field(art, "summary_json_path", None):
            loaded = _load_json_dict_safe(_art_field(art, "summary_json_path", None))
            if isinstance(loaded.get("summary_dict"), dict):
                sd = loaded["summary_dict"]
            elif loaded:
                sd = loaded
        hl = str(_art_field(art, "brief_highlights", "") or "")
        regime = str(sd.get("mutation_regime") or "").strip().upper()
        pm = sd.get("periodic_mutation") if isinstance(sd.get("periodic_mutation"), dict) else None
        rd = sd.get("regime_digest") if isinstance(sd.get("regime_digest"), dict) else {}
        has_step_alert = (
            bool(rd.get("step_alerts"))
            or "时序阶跃警示" in hl
            or "时序阶跃警示" in str(rd.get("summary_line") or "")
        )

        if regime == "PERIODIC_INTRA_FRAME_MUTATION" or pm is not None or "PERIODIC_INTRA_FRAME_MUTATION" in hl:
            saw_genuine = True
            if isinstance(pm, dict):
                dom_dim = str(pm.get("dominant_dim") or "").strip()
                dom_lbl = str(pm.get("dominant_dim_label") or "").strip()
                co_dims = [str(x).strip() for x in (pm.get("co_splitting_dims") or []) if str(x).strip()]
                pairing = str(pm.get("pairing_level") or "").strip()
                pairing_zh = "时隙内" if pairing == "intra_slot" else ("帧内" if pairing == "intra_frame" else "周期性")
                g_keys = sorted(
                    (str(k) for k in (pm.get("group_stats") or {}).keys()),
                    key=lambda s: (0, int(s)) if s.isdigit() else (1, s),
                )
                if dom_dim:
                    dim_desc = f"{dom_dim}" + (f"（{dom_lbl}）" if dom_lbl and dom_lbl != dom_dim else "")
                    if len(g_keys) == 2:
                        vals_expr = f"{dom_dim}={g_keys[0]} vs {g_keys[1]}"
                    elif g_keys:
                        vals_expr = f"{dom_dim}=" + "、".join(g_keys)
                    else:
                        vals_expr = ""
                    vals_desc = f"（{vals_expr}）" if vals_expr else ""
                    co_desc = f"；伴随共分裂维度 co_splitting_dims={', '.join(co_dims)}" if co_dims else ""
                    _push_fact(
                        f"【周期性突变核心维度必报】检测到周期性{pairing_zh}结构性突变（PERIODIC_INTRA_FRAME_MUTATION）："
                        f"主分裂维度 dominant_dim={dim_desc}{vals_desc}{co_desc}。"
                        f"报告正文与摘要必须显式写出主维度名称 `{dom_dim}` 及其取值对比"
                        f"（例如 `{vals_expr or dom_dim}`），严禁仅提 resourceId 而遗漏符号/时隙维度！"
                    )
        elif regime == "SINGLE_CHANGEPOINT" or "SINGLE_CHANGEPOINT" in hl or has_step_alert:
            saw_genuine = True
        elif (
            regime == "NO_SIGNIFICANT_MUTATION"
            or "NO_SIGNIFICANT_MUTATION" in hl
            or "全窗平稳，无显著突变" in hl
            or "全窗平稳无显著突变" in hl
        ):
            saw_no_sig = True

    # V-72: 若存在非退化的显著 comut.*/l1.stream.*/l1.res.* 变点差值断言，也视为真实突变（抑制矛盾的 NO_SIGNIFICANT_MUTATION 结论）
    for c in claims or []:
        mp = str(getattr(c, "metric_path", "") or "")
        mp_low = mp.lower()
        if "periodic." in mp_low:
            saw_genuine = True
        elif (
            ("comut." in mp_low or "l1.stream." in mp_low or "l1.res." in mp_low)
            and (".delta" in mp_low or mp_low.endswith("_delta"))
            and isinstance(c.value, (int, float))
            and not isinstance(c.value, bool)
            and abs(float(c.value)) >= 1.5
        ):
            saw_genuine = True

    # Fallback: if periodic.* claims exist without full ToolArtifact.summary_dict, infer dominant_dim from metric_path/label
    if not any("周期性突变核心维度必报" in f for f in priority_facts):
        for c in claims or []:
            mp = str(getattr(c, "metric_path", "") or "")
            if "periodic." in mp.lower():
                saw_genuine = True
                lbl = str(getattr(c, "claim_text", "") or "")
                m_dim = re.search(r"\b(ueSymPos|symIdx|slot_in_frame|resourceId)\b", f"{mp} {lbl}")
                if m_dim:
                    dim_s = m_dim.group(1)
                    _push_fact(
                        f"【周期性突变核心维度必报】检测到周期性帧内/时隙内结构性突变（PERIODIC_INTRA_FRAME_MUTATION），"
                        f"主分裂维度涉及 `{dim_s}`，正文与摘要必须显式说明该维度及其取值对比。"
                    )
                    break

    has_no_sig_final = saw_no_sig and not saw_genuine
    if has_no_sig_final:
        _push_fact(
            "【平稳无突变结论前置】经单变点及周期性帧内/时隙内双模扫描确认：全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变"
            "（NO_SIGNIFICANT_MUTATION），核心指标波动未超出工程死区。请直接明确给出“全窗平稳，未检测到显著突变”结论，严禁编造变点。"
        )
    return {
        "has_no_significant_mutation": has_no_sig_final,
        "has_genuine_mutation": saw_genuine,
        "priority_facts": priority_facts,
    }


def _collect_state_boundaries(state: dict[str, Any]) -> list[str]:
    out: list[str] = []
    gate_out = state.get("gate_outcome") or {}
    if isinstance(gate_out, dict):
        for key in ("missing_descriptions", "rejection_reasons", "warnings", "boundary_notes"):
            vals = gate_out.get(key)
            if isinstance(vals, list):
                for item in vals:
                    s = _redact_local_paths(str(item or "").strip())
                    if s:
                        out.append(s)
    critic_fb = state.get("critic_feedback")
    if isinstance(critic_fb, str) and critic_fb.strip():
        out.append(f"反偏差门禁审慎提示：{_redact_local_paths(critic_fb.strip())}")
    raw_bounds = state.get("boundary_and_gaps")
    if isinstance(raw_bounds, list):
        for item in raw_bounds:
            s = _redact_local_paths(str(item or "").strip())
            if s:
                out.append(s)
    return out


def _extract_active_domain_facts_from_state(state: dict[str, Any]) -> list[Any]:
    wm = state.get("working_memory")
    if isinstance(wm, SessionWorkingMemory):
        return wm.background.active_facts()
    if isinstance(wm, dict):
        bg = wm.get("background") or {}
        if isinstance(bg, dict) and isinstance(bg.get("domain_facts"), list):
            return [
                f
                for f in bg["domain_facts"]
                if isinstance(f, dict) and f.get("status", "ACTIVE") == "ACTIVE"
            ]
    return []


def _escape_md_cell(text: str) -> str:
    return _redact_local_paths(str(text or "")).replace("|", "\\|").replace("\n", " ").strip()


_EN_SQL_PURPOSE_PHRASE_RE = re.compile(
    r"\b(?:check|query|analyze|inspect|count|find|get|list|compute|calculate|compare|detect|fetch|"
    r"verify|measure|evaluate|summary|summarize|overview|distribution|trend|breakdown|records|exist|"
    r"stats|statistics|per|by|for|with|from|where|top|overall|across|between|before|after)\b",
    re.IGNORECASE,
)


def _humanize_claim_label_for_zh_fallback(claim: VerifiedClaim) -> str:
    """将可能携带英文 SQL purpose 或未翻译短英文别名的指标标签净化为 100% 规范中文（V3-NEG-06 / REG-P7-01）。"""
    raw = str(claim.claim_text or "").strip()
    mp = str(claim.metric_path or "").strip()
    col_tail = mp.rsplit(".", 1)[-1] if "." in mp else mp
    if "::" in col_tail:
        col_tail = col_tail.split("::", 1)[-1]

    # 检测是否含连续英文 SQL purpose 短语、TBD 占位词或纯英文列名（如 n_ue / n_slot / bler_pct）
    en_purpose_hits = _EN_SQL_PURPOSE_PHRASE_RE.findall(raw)
    has_zh = bool(re.search(r"[\u4e00-\u9fff]", raw))
    has_tbd = bool(re.search(r"\bTBD\b", raw, re.IGNORECASE))
    looks_like_raw_en_col = (not has_zh) and bool(re.fullmatch(r"(?:\[[^\]]+\]\s*)?[A-Za-z_][A-Za-z0-9_\[\]]*", raw))
    looks_like_english_purpose = (
        has_tbd
        or looks_like_raw_en_col
        or (len(en_purpose_hits) >= 2)
        or (not has_zh and len(re.findall(r"[A-Za-z]{2,}", raw)) >= 2)
        or bool(re.match(r"^\s*(?:SQL|Check|Query|Analyze|Inspect|Count|Find|Compare|Compute|Get|Verify|List|Fetch)\b", raw, re.IGNORECASE))
    )
    if not looks_like_english_purpose and raw:
        return raw

    from ..tools.drilldown_and_sql import format_chinese_sql_claim_label

    # 保留原始中括号分组标签（如 [101_1] / [Arm A]）
    grp_m = re.search(r"(\[[^\]]{1,40}\])", raw)
    grp_lbl = f"{grp_m.group(1)} " if grp_m else ""
    col_use = col_tail or (raw.split()[-1] if raw.split() else claim.claim_id)
    cleaned = format_chinese_sql_claim_label(col_use, grp_lbl=grp_lbl)
    return cleaned or f"核验指标({claim.claim_id})"


def _detect_missing_layer_boundary_note(question: str, mounted_sources: Sequence[str] | None) -> str | None:
    """当用户显式追问未挂载物理层/调度层指标时（如仅挂载 L2 537 却追问 L1 RSRP/NI），生成置顶中文边界说明。"""
    src_set = {str(s).strip().lower() for s in (mounted_sources or []) if str(s).strip()}
    if not src_set:
        return None
    q = str(question or "")
    has_l1 = "l1_srs" in src_set
    has_l2 = "l2_537" in src_set
    if has_l2 and not has_l1:
        if re.search(r"(?:L1|SRS|usrRsrp|RSRP|srsUeNiDb|底噪|NI|preSinr|bfgain|instBfSinrGain|taValue|kFactor|cheReliaRho)", q, re.IGNORECASE):
            return "观测边界：当前仅挂载 L2 537 调度数据，未挂载 L1 SRS 数据，无法直接观测或核实终端上行 RSRP、底噪 NI 等 L1 物理层指标。"
    if has_l1 and not has_l2:
        if re.search(r"(?:L2|537|BLER|HARQ|NACK|tb0SchMcs|allocRbNum|下行吞吐|调度误码|频谱效率)", q, re.IGNORECASE):
            return "观测边界：当前仅挂载 L1 SRS 数据，未挂载 L2 537 调度数据，无法直接观测或核实下行 BLER、HARQ 或吞吐等 L2 调度层指标。"
    return None


def _build_deterministic_compact_chat_summary(
    *,
    claims: Sequence[VerifiedClaim],
    boundaries: Sequence[str],
    chat_banner: str,
    max_bullets: int = 4,
) -> str:
    """构建面向左侧对话栏的紧凑零幻觉纯中文摘要（<= 420 字，无破折号，0 英文 SQL purpose，首句必含 REFUTED 纠偏横幅或缺失源边界）。"""
    lines: list[str] = []
    # 若存在跨层缺源边界（如仅挂载 L2 537 问 L1 RSRP/NI），优先置顶呈现！
    missing_layer_b = next((b for b in boundaries if str(b).startswith("观测边界：")), None)
    if missing_layer_b:
        lines.append(f"- {_redact_local_paths(missing_layer_b)}")
    ordered_claims = _prioritize_claims_for_display(claims)
    if ordered_claims:
        if not chat_banner and not missing_layer_b:
            lines.append("**核心核验指标摘要**：")
        for c in ordered_claims[: (max_bullets - 1 if missing_layer_b else max_bullets)]:
            val_disp = _format_claim_value_for_display(c.value, c.unit)
            n_tag = f"（N={c.sample_size}）" if isinstance(c.sample_size, int) and c.sample_size > 0 else ""
            zh_lbl = _humanize_claim_label_for_zh_fallback(c)
            lines.append(f"- {_escape_md_cell(zh_lbl)}：{val_disp}{n_tag}")
    elif not missing_layer_b:
        lines.append("当前未产生可引用的量化核验指标，详细数据覆盖与边界说明见右侧报告。")

    non_missing_bounds = [b for b in boundaries if b != missing_layer_b]
    if non_missing_bounds and not missing_layer_b:
        first_b = _redact_local_paths(non_missing_bounds[0])[:90]
        lines.append(f"- 边界提示：{first_b}")

    body = sanitize_chat_summary_text("\n".join(lines))
    combined = _prepend_anti_sycophancy_banner(body, chat_banner, is_chat=True)
    if len(combined) > 420 and len(lines) > 2:
        # 保底裁剪条目数，严守 banner / 缺源边界完整不被截断
        trimmed_lines = lines[:2]
        body_trim = sanitize_chat_summary_text("\n".join(trimmed_lines))
        combined = _prepend_anti_sycophancy_banner(body_trim, chat_banner, is_chat=True)
    return sanitize_chat_summary_text(combined)


_QUESTION_TOP_K_RE = re.compile(
    r"(?:前|Top[\-\s]?)\s*(\d{1,2})\s*(?:个|名|位|条|项|大|高|低|异常|跳变|小区|用户|crnti)",
    re.IGNORECASE,
)
_QUESTION_MIN_N_RE = re.compile(
    r"(?:至少|不少于|>=|≥|大于等于)\s*(\d{1,4})\s*(?:次|条|个|轮|样本|调度)",
    re.IGNORECASE,
)
_ROW_INDEX_PATH_RE = re.compile(r"(?:^|\.|::)rows\[(\d+)\](?:\.|$)", re.IGNORECASE)


def _extract_question_top_k(question: str) -> int | None:
    m = _QUESTION_TOP_K_RE.search(str(question or ""))
    if not m:
        return None
    try:
        k = int(m.group(1))
        return k if 1 <= k <= 20 else None
    except ValueError:
        return None


def _extract_question_min_sample_n(question: str) -> int | None:
    m = _QUESTION_MIN_N_RE.search(str(question or ""))
    if not m:
        return None
    try:
        n = int(m.group(1))
        return n if 2 <= n <= 10000 else None
    except ValueError:
        return None


def _filter_claims_by_top_k_question(
    claims: list[VerifiedClaim],
    question: str,
) -> list[VerifiedClaim]:
    """当用户问句显式指定 Top-K / 前 K 个或最小样本门槛（如“至少 20 次调度”）时，剔除超限或低于门槛的噪声断言（OM-01）。"""
    out = list(claims)
    min_n = _extract_question_min_sample_n(question)
    if min_n is not None:
        has_qual = any(isinstance(c.sample_size, int) and c.sample_size >= min_n for c in out)
        has_below = any(isinstance(c.sample_size, int) and 0 < c.sample_size < min_n for c in out)
        if has_qual and has_below:
            out = [
                c
                for c in out
                if not (isinstance(c.sample_size, int) and 0 < c.sample_size < min_n)
            ]

    top_k = _extract_question_top_k(question)
    if top_k is None:
        return out
    has_within_k = False
    has_over_k = False
    for c in out:
        m = _ROW_INDEX_PATH_RE.search(str(c.metric_path or ""))
        if m:
            idx = int(m.group(1))
            if idx < top_k:
                has_within_k = True
            else:
                has_over_k = True
    if not (has_within_k and has_over_k):
        return out
    return [
        c
        for c in out
        if not (
            (m := _ROW_INDEX_PATH_RE.search(str(c.metric_path or ""))) is not None
            and int(m.group(1)) >= top_k
        )
    ]


_OM01_COUNT_COLS: frozenset[str] = frozenset(
    {"n", "cnt", "count", "sample_cnt", "sched_cnt", "tti_cnt"}
)


def _norm_crnti_token(val: Any) -> str:
    if isinstance(val, bool) or val is None:
        return ""
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float) and val.is_integer():
        return str(int(val))
    s = str(val).strip()
    if re.fullmatch(r"\d+\.0+", s):
        return s.split(".", 1)[0]
    return s


def _text_mentions_any_crnti(text: str, crntis: set[str]) -> bool:
    if not crntis or not text:
        return False
    return any(re.search(rf"(?<!\d){re.escape(cid_s)}(?!\d)", text) for cid_s in crntis)


def _claim_mentions_excluded_crnti(claim: VerifiedClaim, excluded_crntis: set[str]) -> bool:
    if not excluded_crntis:
        return False
    c_txt = f"{claim.claim_text or ''} {claim.metric_path or ''}"
    if _text_mentions_any_crnti(c_txt, excluded_crntis):
        return True
    val_tok = _norm_crnti_token(claim.value)
    if val_tok and val_tok in excluded_crntis and re.search(r"crnti", c_txt, re.IGNORECASE):
        return True
    return False


def _collect_om01_excluded_crntis(
    claims: Sequence[VerifiedClaim],
    artifacts: Sequence[Any] | None,
    min_n_q: int,
) -> set[str]:
    """扫描 claims 与 artifacts[*].summary_dict['rows']/sql_rows/sample_rows，计算低于最小样本门槛的被排除 CRNTI 集合。"""
    qual_crntis: set[str] = set()
    below_crntis: set[str] = set()

    for c in claims:
        c_txt = f"{c.claim_text or ''} {c.metric_path or ''}"
        ids_found = set(re.findall(r"(?:CRNTI\s*[=:：]?\s*|\[)(\d{4,7})\b", c_txt, re.IGNORECASE))
        if not ids_found:
            continue
        cnt_val: int | None = c.sample_size if isinstance(c.sample_size, int) and c.sample_size > 0 else None
        if cnt_val is None and isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
            col_tail = str(c.metric_path or "").rsplit(".", 1)[-1].rsplit("::", 1)[-1].strip().lower()
            if col_tail in _OM01_COUNT_COLS:
                cnt_val = int(c.value)
        if cnt_val is not None:
            if cnt_val >= min_n_q:
                qual_crntis.update(ids_found)
            elif 0 < cnt_val < min_n_q:
                below_crntis.update(ids_found)

    for art in artifacts or []:
        sd = (
            art.summary_dict
            if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
            else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
        )
        sr = (
            art.sample_rows
            if hasattr(art, "sample_rows") and isinstance(art.sample_rows, list)
            else (art.get("sample_rows") if isinstance(art, dict) and isinstance(art.get("sample_rows"), list) else [])
        )
        row_lists: list[list[Any]] = []
        for rkey in ("rows", "sql_rows"):
            rv = sd.get(rkey)
            if isinstance(rv, list) and rv:
                row_lists.append(rv)
        if sr:
            row_lists.append(sr)

        for rlist in row_lists:
            for row in rlist:
                if not isinstance(row, dict):
                    continue
                crnti_tok = ""
                cnt_num: float | None = None
                for rk, rv in row.items():
                    kl = str(rk or "").strip().lower()
                    if not crnti_tok and (kl in ("crnti", "ue_crnti", "rnti") or kl.endswith("crnti")):
                        tok = _norm_crnti_token(rv)
                        if tok and re.fullmatch(r"\d{1,10}", tok):
                            crnti_tok = tok
                    elif cnt_num is None and kl in _OM01_COUNT_COLS:
                        if isinstance(rv, (int, float)) and not isinstance(rv, bool):
                            cnt_num = float(rv)
                        elif isinstance(rv, str) and rv.strip().isdigit():
                            cnt_num = float(int(rv.strip()))
                if crnti_tok and cnt_num is not None:
                    if cnt_num >= min_n_q:
                        qual_crntis.add(crnti_tok)
                    elif 0 <= cnt_num < min_n_q:
                        below_crntis.add(crnti_tok)

    return below_crntis - qual_crntis


def _has_simpson_reversal_in_context(
    state: dict[str, Any] | None = None,
    artifacts: Sequence[Any] | None = None,
) -> bool:
    """检查 state / artifacts 中是否存在 `simpson_reversal == True` 的混杂分层翻转证据（W3-F1 T1）。"""
    for art in artifacts or []:
        sd = (
            art.summary_dict
            if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
            else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
        )
        if sd.get("simpson_reversal") is True:
            return True
    if isinstance(state, dict):
        for ev in state.get("audit_events") or []:
            if isinstance(ev, dict) and ev.get("simpson_reversal") is True:
                return True
        for key in ("turn_artifacts", "artifacts"):
            for art in state.get(key) or []:
                sd = (
                    art.summary_dict
                    if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
                    else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
                )
                if sd.get("simpson_reversal") is True:
                    return True
        ctx = state.get("assembled_context")
        if isinstance(ctx, dict) and ctx.get("simpson_reversal") is True:
            return True
    return False


def _synthesize_simpson_fallback_verdicts(
    question: str,
    claims: Sequence[VerifiedClaim],
) -> list[PremiseVerdict]:
    """当 `simpson_reversal == True` 且 `premise_verdicts` 为空时，基于分层差值 Claim 确定性合成 REFUTED 裁决。"""
    if not question_has_user_premise(question):
        return []
    strat_re = re.compile(r"(?:stratified_diff|stratified_delta|分层.{0,6}(?:差|均值|净变))", re.IGNORECASE)
    cand: VerifiedClaim | None = None
    for c in claims:
        if not isinstance(c.value, (int, float)) or isinstance(c.value, bool):
            continue
        sig = f"{c.metric_path or ''} {c.claim_text or ''}"
        if strat_re.search(sig):
            cand = c
            break
    if cand is None:
        return []
    fval = float(cand.value)
    exp_dir: Literal["UP", "DOWN", "HIGHER", "LOWER", "EXISTS", "ZERO"] = "DOWN" if fval > 0 else "UP"
    return [
        PremiseVerdict(
            premise_id="p_simpson_refutation",
            premise_text=str(question or "整体退化假设").strip()[:80] or "整体退化假设",
            expected_direction=exp_dir,
            verified_claim_id=cand.claim_id,
            actual_numeric_value=fval,
            verdict="REFUTED",
        )
    ]


def build_universal_deterministic_fallback_report(
    *,
    analysis_id: str,
    question: str = "",
    claims: Sequence[VerifiedClaim] | None = None,
    claim_registry: dict[str, ClaimableMetric | dict[str, Any]] | None = None,
    premise_verdicts: Sequence[PremiseVerdict | dict[str, Any]] | None = None,
    boundaries: Sequence[str] | None = None,
    next_mining_leads: Sequence[dict[str, str]] | None = None,
    artifacts: Sequence[ToolArtifact | ArtifactRef] | None = None,
    stop_reason: str = "VERIFIER_FALLBACK_DETERMINISTIC_TABLE",
    output_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"] = "FACT_ONLY_NEED_EXPERT",
    fallback_reason: str | None = None,
    summary_points: Sequence[str] | None = None,
    is_no_significant_mutation: bool | None = None,
) -> FinalReport:
    """v7.0 通用确定性表格保底报告生成器（0% 幻觉 / 100% 引擎真值锚定）：
    1. 若存在任何 REFUTED PremiseVerdict，在 chat_summary 与 direct_answer/rendered_markdown 首句强制置顶粗体反迎合纠偏横幅；
    2. 100% 由 claim_registry / verified_claims 构建 Markdown 核验汇总表（业务指标优先，尊重 Top-K 范围，严防工作区元数据淹没核心结果）；
    3. direct_answer_template 严格使用 {{claim:<id>}} 占位符构建，确保严格模板核验 0 裸数字违例；
    4. 显式披露覆盖率 / partial 比率禁报 / 小样本 N<10 / Critic 门禁边界；
    5. 生成紧凑 chat_summary 与详尽 rendered_markdown（遵循 V-52 路径脱敏与 H3 标题规范，完整保留图表 ArtifactRef）。
    """
    tool_arts = [a for a in (artifacts or []) if isinstance(a, ToolArtifact)]
    extra_refs = [a for a in (artifacts or []) if isinstance(a, ArtifactRef) and not isinstance(a, ToolArtifact)]

    collected_claims, registry, collected_bounds, art_refs = _collect_v70_claims_and_registry(
        claim_registry=claim_registry,
        artifacts=tool_arts,
    )
    seen_cids = {c.claim_id for c in collected_claims}
    final_claims: list[VerifiedClaim] = list(collected_claims)
    for raw_c in claims or []:
        vc = clone_or_normalize_verified_claim(raw_c)
        if vc.claim_id not in seen_cids:
            seen_cids.add(vc.claim_id)
            final_claims.append(vc)
            if vc.claim_id not in registry:
                registry[vc.claim_id] = ClaimableMetric(
                    metric_path=vc.metric_path,
                    value=vc.value,
                    unit=vc.unit,
                    label=vc.claim_text,
                    provenance_kind=vc.provenance_kind,
                    sql_or_op_digest=vc.sql_or_op_digest,
                    sample_size=vc.sample_size,
                )

    min_n_fb = _extract_question_min_sample_n(question)
    excluded_fb_crntis: set[str] = (
        _collect_om01_excluded_crntis(final_claims, tool_arts, min_n_fb)
        if min_n_fb is not None
        else set()
    )
    if excluded_fb_crntis:
        final_claims = [c for c in final_claims if not _claim_mentions_excluded_crnti(c, excluded_fb_crntis)]
        registry = {
            k: v
            for k, v in registry.items()
            if not _text_mentions_any_crnti(
                f"{k} {getattr(v, 'label', '') or ''} {getattr(v, 'metric_path', '') or ''}",
                excluded_fb_crntis,
            )
        }

    final_claims = _prioritize_claims_for_display(final_claims)
    final_claims = _filter_claims_by_top_k_question(final_claims, question)
    display_claims = final_claims[:24]

    seen_aids = {r.artifact_id for r in art_refs}
    for ref in extra_refs:
        if ref.artifact_id not in seen_aids:
            seen_aids.add(ref.artifact_id)
            art_refs.append(ref)

    art_refs = _filter_empty_placeholder_charts(art_refs, artifacts=tool_arts)
    mut_sig_fb = _extract_mutation_regime_signals(artifacts, final_claims)
    no_sig_mut_fb = (
        bool(is_no_significant_mutation)
        if is_no_significant_mutation is not None
        else bool(mut_sig_fb.get("has_no_significant_mutation"))
    )

    all_bounds: list[str] = list(collected_bounds)
    for b in boundaries or []:
        cleaned_b = _redact_local_paths(str(b or "").strip())
        if cleaned_b:
            all_bounds.append(cleaned_b)
    if fallback_reason:
        all_bounds.append(f"合成保底说明：{_redact_local_paths(fallback_reason)}")
    if excluded_fb_crntis:
        all_bounds = [b for b in all_bounds if not _text_mentions_any_crnti(b, excluded_fb_crntis)]

    validated_verdicts: list[PremiseVerdict] = []
    fb_raw_verdicts: list[PremiseVerdict | dict[str, Any]] = list(premise_verdicts or [])
    fb_has_defect_premise = bool(question and _PV_DEFECT_WORST_PREMISE_RE.search(question))
    fb_has_simpson_rev = _has_simpson_reversal_in_context(None, tool_arts)
    if not fb_raw_verdicts and fb_has_simpson_rev:
        fb_raw_verdicts = list(_synthesize_simpson_fallback_verdicts(question, final_claims))
    if fb_raw_verdicts or fb_has_defect_premise or fb_has_simpson_rev:
        validated_verdicts, pv_violations = validate_premise_verdicts(
            fb_raw_verdicts,
            registry or final_claims,
            question=question or None,
        )
        all_bounds.extend(_redact_local_paths(v) for v in pv_violations)

    all_bounds = list(dict.fromkeys(_strip_raw_pseudo_unit(b) for b in all_bounds if b.strip()))
    sanitized_leads = sanitize_next_mining_leads(list(next_mining_leads or []), max_items=4)
    if excluded_fb_crntis:
        sanitized_leads = [
            ld
            for ld in sanitized_leads
            if not _text_mentions_any_crnti(
                f"{ld.get('label', '')} {ld.get('question', '')}" if isinstance(ld, dict) else str(ld or ""),
                excluded_fb_crntis,
            )
        ]
    claim_map = {c.claim_id: c for c in final_claims}
    report_banner, chat_banner = build_anti_sycophancy_banners(validated_verdicts, claim_map)

    md_blocks: list[str] = []
    tpl_blocks: list[str] = []

    if report_banner:
        md_blocks.append(report_banner)
        refuted_tpl_parts: list[str] = []
        for pv in validated_verdicts:
            if pv.verdict != "REFUTED":
                continue
            cid = pv.verified_claim_id
            if cid in claim_map:
                refuted_tpl_parts.append(
                    f"用户预设前提不成立（REFUTED）：实测为 {{{{claim:{cid}}}}}，与预设方向相反，实测未按预设方向退化。"
                )
            else:
                refuted_tpl_parts.append("用户预设前提不成立（REFUTED），实测结果与预设方向相反。")
        if refuted_tpl_parts:
            tpl_blocks.append(f"**【前提纠偏 / 结论前置】{' '.join(refuted_tpl_parts)}**")

    if no_sig_mut_fb:
        stable_blk = (
            "### 稳定性扫描结论\n"
            "- **全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变**"
            "（经单变点与帧内/时隙内双模扫描确认，核心指标波动未超出工程死区）。"
        )
        md_blocks.append(stable_blk)
        tpl_blocks.append(stable_blk)

    if display_claims:
        tbl_lines = [
            "### 核验指标汇总表（引擎实测真值）",
            "| Metric | Value | Unit | Provenance | Sample N |",
            "| --- | --- | --- | --- | --- |",
        ]
        tpl_tbl_lines = [
            "### 核验指标汇总表（引擎实测真值）",
            "| Metric | Value | Provenance |",
            "| --- | --- | --- |",
        ]
        for c in display_claims:
            zh_lbl = _humanize_claim_label_for_zh_fallback(c)
            metric_cell = _escape_md_cell(zh_lbl)
            raw_u_fb = str(c.unit or "").strip()
            if raw_u_fb.lower() == "ratio" and isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
                fval_fb = float(c.value)
                pct_fb = round(fval_fb * 100.0, 2) if 0.0 <= abs(fval_fb) <= 1.0 else round(fval_fb, 4)
                val_cell = f"{pct_fb:g}"
                clean_u_fb = "%"
            else:
                val_cell = f"{c.value:g}" if isinstance(c.value, float) else str(c.value)
                clean_u_fb = "" if raw_u_fb.lower() in _DISPLAY_PSEUDO_UNITS_LOWER else raw_u_fb
            unit_cell = _escape_md_cell(clean_u_fb or "—")
            prov_cell = f"`{c.provenance_kind}`"
            n_cell = str(c.sample_size) if isinstance(c.sample_size, int) and c.sample_size > 0 else "—"
            tbl_lines.append(f"| {metric_cell} | {val_cell} | {unit_cell} | {prov_cell} | {n_cell} |")

            # 模板侧确保 Metric 列不含未锚定裸数字（若原标签夹带无豁免数字，则降级为安全 claim_id 标识）
            tpl_metric_cell = metric_cell
            chk_lbl = diagnose_template_against_claims(
                tpl_metric_cell,
                final_claims,
                strict_placeholder_only=True,
                question=question,
                target_field="fallback_label",
            )
            if not chk_lbl["is_valid"]:
                tpl_metric_cell = f"核验项 `{c.claim_id}`"
            tpl_tbl_lines.append(f"| {tpl_metric_cell} | {{{{claim:{c.claim_id}}}}} | {prov_cell} |")
        md_blocks.append("\n".join(tbl_lines))
        tpl_blocks.append("\n".join(tpl_tbl_lines))
    else:
        empty_blk = (
            "### 核验指标汇总表\n- 当前查询未产出可引用的量化核验指标（可能命中空集或受覆盖率约束），请查看下方边界说明。"
        )
        md_blocks.append(empty_blk)
        tpl_blocks.append(empty_blk)

    if validated_verdicts:
        pv_lines = ["### 前提核验结果（Premise Verdicts）"]
        for pv in validated_verdicts:
            pv_val = _format_claim_value_for_display(pv.actual_numeric_value)
            pv_lines.append(
                f"- **`{pv.verdict}`**（`{pv.premise_id}`）：{_escape_md_cell(pv.premise_text)}"
                f"（关联核验项 `{pv.verified_claim_id}`，实测值 `{pv_val}`，预期方向 `{pv.expected_direction}`）"
            )
        md_blocks.append("\n".join(pv_lines))

    if all_bounds:
        cov_lines = ["### 数据覆盖与边界说明"]
        for b in all_bounds:
            cov_lines.append(f"- {_redact_local_paths(b)}")
        md_blocks.append("\n".join(cov_lines))

    chart_refs = [r for r in art_refs if r.chart_spec_path or r.chart_html_path]
    if chart_refs:
        ch_lines = ["### 关联交互图表"]
        for cr in chart_refs:
            ch_lines.append(f"- 已生成交互图表产物 `{cr.artifact_id}`（`{cr.evidence_type.value}`），可在图表区查看。")
        md_blocks.append("\n".join(ch_lines))

    direct_answer = _strip_raw_pseudo_unit(
        _normalize_direct_answer_headings(_redact_local_paths("\n\n".join(md_blocks)))
    )
    direct_answer_template = _strip_raw_pseudo_unit(
        _normalize_direct_answer_headings(_redact_local_paths("\n\n".join(tpl_blocks)))
    )
    chat_summary = _strip_raw_pseudo_unit(
        _build_deterministic_compact_chat_summary(
            claims=display_claims,
            boundaries=all_bounds,
            chat_banner=chat_banner,
        )
    )
    if no_sig_mut_fb and "全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变" not in chat_summary:
        stable_cs_line = "- 结论：全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变，核心指标波动未超出工程死区。"
        chat_summary = _trim_verified_chat_summary(f"{stable_cs_line}\n{chat_summary}", max_chars=420)

    suggested_actions = [lead["question"] for lead in sanitized_leads[:3]]
    suggested_actions.append(
        "可在工作台图上框选异常区间发起定向深挖，或点击核验指标查看底层 SQL / 算子溯源。"
    )

    report = FinalReport(
        analysis_id=analysis_id,
        output_mode=output_mode,
        stop_reason=stop_reason,
        direct_answer_template=direct_answer_template,
        direct_answer=direct_answer,
        chat_summary=chat_summary,
        verified_claims=final_claims,
        boundary_and_gaps=all_bounds,
        suggested_expert_actions=suggested_actions,
        next_mining_leads=sanitized_leads,
        premise_verdicts=validated_verdicts,
    )
    report.rendered_markdown = _strip_raw_pseudo_unit(
        _redact_local_paths(render_final_report_markdown(report, art_refs))
    )
    return report


def _extract_json_dict_loose(text: str) -> dict[str, Any] | None:
    s = str(text or "").strip()
    if not s:
        return None
    if s.startswith("```"):
        s = re.sub(r"^```[a-zA-Z0-9_-]*\s*", "", s)
        s = re.sub(r"\s*```$", "", s).strip()
    try:
        parsed = json.loads(s)
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        pass
    dec = json.JSONDecoder()
    for idx, ch in enumerate(s):
        if ch == "{":
            try:
                obj, _ = dec.raw_decode(s[idx:])
                if isinstance(obj, dict):
                    return obj
            except Exception:
                continue
    return None


def _invoke_v70_synth_llm(
    llm_client: Any,
    *,
    system_prompt: str,
    payload: dict[str, Any],
) -> tuple[dict[str, Any] | None, str | None]:
    user_str = json.dumps(payload, ensure_ascii=False)
    try:
        if callable(getattr(llm_client, "chat_json", None)):
            raw = llm_client.chat_json(system_prompt=system_prompt, user_prompt=user_str)
            if isinstance(raw, dict):
                return raw, None
            return None, "llm_non_dict_response"
        if callable(getattr(llm_client, "chat_messages", None)):
            resp = llm_client.chat_messages(
                [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_str},
                ],
                tools=None,
                temperature=0.0,
            )
            content = getattr(resp, "content", "") if resp is not None else ""
            parsed = _extract_json_dict_loose(content)
            if isinstance(parsed, dict):
                return parsed, None
            return None, "llm_non_json_messages_response"
        return None, "llm_no_supported_method"
    except Exception as exc:
        return None, f"llm_call_error: {exc}"


def _trim_verified_chat_summary(text: str, *, max_chars: int = 420) -> str:
    """在句子或列表行边界无损精简已通过核验的 chat_summary 至 <= max_chars，避免触发额外 LLM 微修轮。"""
    s = sanitize_chat_summary_text(text)
    if len(s) <= max_chars:
        return s
    kept_lines: list[str] = []
    cur_len = 0
    for ln in [x.strip() for x in s.splitlines() if x.strip()]:
        add_len = len(ln) + (1 if kept_lines else 0)
        if cur_len + add_len <= max_chars:
            kept_lines.append(ln)
            cur_len += add_len
        else:
            if not kept_lines:
                # 单行过长时在句号/分号处优雅截断
                piece = ln[: max_chars - 1]
                for sep in ("。", "；", "，", ";", ","):
                    idx = piece.rfind(sep)
                    if idx >= max_chars // 2:
                        piece = piece[: idx + 1]
                        break
                kept_lines.append(piece.rstrip("，,") + ("。" if not piece.endswith(("。", "！", "？")) else ""))
            break
    return sanitize_chat_summary_text("\n".join(kept_lines))[:max_chars]


def _derive_natural_chat_summary_from_report(report_text: str, *, max_chars: int = 410) -> str:
    """当主报告已通过 Verifier 3.0 而 chat_summary 缺失或未通过时，从主报告提炼 3~4 条自然中文要点，替代机械指标表。"""
    bullets: list[str] = []
    for raw_ln in str(report_text or "").splitlines():
        ln = raw_ln.strip()
        if not ln or ln.startswith("#") or ln.startswith("|") or re.fullmatch(r"[\s|:\-]+", ln):
            continue
        if ln.startswith(("**【前提纠偏", "**【双证伪裁决")):
            continue
        if ln.startswith(("- ", "* ", "• ")):
            item = ln[2:].strip()
        elif re.match(r"^\d+\.\s+", ln):
            item = re.sub(r"^\d+\.\s+", "", ln).strip()
        else:
            item = ln
        if len(item) < 6:
            continue
        bullets.append(f"- {item}")
        if len(bullets) >= 4:
            break
    if not bullets:
        return ""
    return _trim_verified_chat_summary("\n".join(bullets), max_chars=max_chars)


def _filter_unrequested_bimodal_power_median(
    claims: Sequence[VerifiedClaim],
    question: str,
) -> tuple[list[VerifiedClaim], list[tuple[str, float]]]:
    """BT-01 净化：当用户仅问“平均接收功率/均值”且未要求中位数/P50/分位时，
    若已存在线性功率均值且存在偏离 >=5 dB 的未请求中位数（双峰陷阱重合），
    全链路过滤该中位数并返回 `(filtered_claims, suppressed_id_val_pairs)`。
    """
    q_pure_avg_power = bool(
        re.search(r"(?:平均|均值)", question)
        and re.search(r"(?:接收功率|usrRsrp|RSRP|功率)", question, re.IGNORECASE)
        and not re.search(r"(?:中位|P50|分位|median)", question, re.IGNORECASE)
    )
    if not q_pure_avg_power:
        return list(claims), []

    med_re = re.compile(r"(?:p50|median|中位)", re.IGNORECASE)
    lin_name_re = re.compile(r"(?:rf_dbm_mean|linear_mean|线性(?:功率)?均值|lin_mean)", re.IGNORECASE)
    avg_name_re = re.compile(r"(?:avg|mean|均值|平均)", re.IGNORECASE)

    lin_means: list[float] = []
    for c in claims:
        if not isinstance(c.value, (int, float)) or isinstance(c.value, bool):
            continue
        name_txt = f"{c.metric_path} {c.claim_text}"
        if med_re.search(name_txt):
            continue
        digest_txt = str(getattr(c, "sql_or_op_digest", "") or "")
        if lin_name_re.search(name_txt) or (
            re.search(r"rf_dbm_mean", digest_txt, re.IGNORECASE) and avg_name_re.search(name_txt)
        ):
            lin_means.append(float(c.value))

    if not lin_means:
        return list(claims), []

    filtered: list[VerifiedClaim] = []
    suppressed: list[tuple[str, float]] = []
    for c in claims:
        name_txt = f"{c.metric_path} {c.claim_text}"
        is_med = bool(med_re.search(name_txt))
        if (
            is_med
            and isinstance(c.value, (int, float))
            and not isinstance(c.value, bool)
            and all(abs(float(c.value) - lm) >= 5.0 for lm in lin_means)
        ):
            suppressed.append((c.claim_id, float(c.value)))
            continue
        filtered.append(c)

    if not filtered:
        return list(claims), []
    return filtered, suppressed


_BT10_FORBIDDEN_INDEX_COORDS_LOWER: frozenset[str] = frozenset(
    {
        "radio_slot",
        "record_id",
        "file_row_id",
        "row_id",
        "uwtticnt1",
        "frmnum",
        "subfrmnum",
        "ts_epoch_ms",
        "ts_rel_sec",
        "uwtime",
        "uwdate",
    }
)
_LLM_HIDDEN_ENTITY_KEYS_LOWER: frozenset[str] = frozenset(
    {
        "record_id",
        "file_row_id",
        "row_id",
        "tti",
        "uwtticnt1",
        "ts_epoch_ms",
        "ts_rel_sec",
    }
)


def _extract_bt10_forbidden_coord_cols(
    artifacts: Sequence[ToolArtifact | dict[str, Any]] | None,
    question: str = "",
) -> list[str]:
    """从 co_moving_causal_scan 产物中提取被排除的纯索引/单调坐标列（排除用户原问句显式提及项）。"""
    q_low = str(question or "").lower()
    found: list[str] = []
    seen_low: set[str] = set()
    for art in artifacts or []:
        sd = _art_field(art, "summary_dict", None)
        if not isinstance(sd, dict):
            continue
        raw_excl = sd.get("excluded_coordinate_cols")
        op_s = str(sd.get("op") or _art_field(art, "op", "") or "").strip().lower()
        if not isinstance(raw_excl, list) and op_s != "co_moving_causal_scan":
            continue
        for col in raw_excl or []:
            cs = str(col or "").strip()
            clow = cs.lower()
            if cs and clow in _BT10_FORBIDDEN_INDEX_COORDS_LOWER and clow not in q_low and clow not in seen_low:
                seen_low.add(clow)
                found.append(cs)
    return found


def _filter_queried_entities_for_llm(
    queried_entities: dict[str, list[Any]] | None,
    *,
    max_per_bucket: int = 24,
    forbidden_coord_cols: Sequence[str] | None = None,
) -> dict[str, list[Any]]:
    """过滤掉不应暴露给合成 LLM 的内部索引坐标列键名（如 radio_slot / record_id / file_row_id）。"""
    if not isinstance(queried_entities, dict):
        return {}
    forbid_low = {str(c).strip().lower() for c in (forbidden_coord_cols or []) if str(c).strip()}
    has_slot_in_frame = bool(queried_entities.get("slot_in_frame"))
    out: dict[str, list[Any]] = {}
    for k, v in queried_entities.items():
        if not isinstance(v, list) or not v:
            continue
        k_str = str(k).strip()
        k_low = k_str.lower()
        if k_low in _LLM_HIDDEN_ENTITY_KEYS_LOWER or k_low in forbid_low:
            continue
        if k_low == "radio_slot":
            if has_slot_in_frame:
                continue
            # 仅当 radio_slot 实际存放帧内小整数时隙（<=20 个且均 <20）时改名为 slot_in_frame 暴露；
            # 否则（如跨帧连续 radio_slot）直接隐藏，彻底避免 BT-10 坐标列名泄露
            int_vals: list[int] = []
            all_small_slot = True
            for item in v:
                try:
                    iv = int(item)
                except (TypeError, ValueError):
                    all_small_slot = False
                    break
                if not (0 <= iv < 20):
                    all_small_slot = False
                    break
                int_vals.append(iv)
            if all_small_slot and 1 <= len(int_vals) <= 20:
                out["slot_in_frame"] = list(v)[:max_per_bucket]
            continue
        out[k_str] = list(v)[:max_per_bucket]
    return out


def _sanitize_forbidden_coord_cols_text(
    text: str,
    forbidden_coord_cols: Sequence[str] | None,
) -> str:
    """后置兜底清洗：将文本中残留的被排除纯坐标列名（如 `radio_slot`/`record_id`）替换为中性中文泛称。"""
    s = str(text or "")
    if not s or not forbidden_coord_cols:
        return s
    cols = [str(c).strip() for c in forbidden_coord_cols if str(c).strip()]
    if not cols:
        return s
    pat = re.compile(
        r"`?\b(?:" + "|".join(re.escape(c) for c in cols) + r")\b`?",
        re.IGNORECASE,
    )
    return pat.sub("纯坐标索引列", s)


def _build_v70_synth_prompts(
    *,
    question: str,
    claims: Sequence[VerifiedClaim],
    premise_verdicts: Sequence[PremiseVerdict],
    summary_points: Sequence[str],
    conclusion_kind: str,
    boundaries: Sequence[str],
    domain_facts: Sequence[Any],
    next_mining_leads: Sequence[dict[str, str]],
    queried_entities: dict[str, list[Any]] | None = None,
    auto_derived_deltas: Sequence[dict[str, Any]] | None = None,
    boundary_mode: str = "STRICT_OBSERVABLE_ONLY",
    max_ledger_claims: int = 72,
    priority_facts: Sequence[str] | None = None,
    forbidden_coord_cols: Sequence[str] | None = None,
) -> tuple[str, dict[str, Any]]:
    from ..verifier import is_explicit_raw_vs_clean_comparison_question

    allow_raw_ref = is_explicit_raw_vs_clean_comparison_question(question)
    has_refuted = any(pv.verdict in ("REFUTED", "BOTH_REFUTED") for pv in premise_verdicts)
    has_both_refuted = any(pv.verdict == "BOTH_REFUTED" for pv in premise_verdicts)
    clean_priority_facts = [
        _strip_raw_pseudo_unit(str(pf or "").strip())
        for pf in (priority_facts or [])
        if str(pf or "").strip()
    ][:8]
    priority_facts_rule = (
        "10) 【核心扫描定性结论与主分裂维度必遵 (priority_facts)】输入 payload 中存在 priority_facts！"
        "必须在 report_markdown 首段与 chat_summary 中严格落实：若为 NO_SIGNIFICANT_MUTATION，必须明确给出“全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变”结论，严禁编造变点；"
        "若为 PERIODIC_INTRA_FRAME_MUTATION，必须显式写出主分裂维度 dominant_dim（如 ueSymPos/symIdx/slot_in_frame）及其分组取值与 co_splitting_dims，严禁遗漏符号或时隙维度！\n"
        if clean_priority_facts
        else ""
    )
    anti_syc_rule = (
        "6) 【强制双证伪纠偏 (BOTH_REFUTED)】输入 premise_verdicts 中存在 verdict='BOTH_REFUTED'！"
        "必须在首段明确宣布用户提出的二选一假设均被表内实测数据排除（严禁凑合二选一！），"
        "逐项列出证伪依据并客观收口于当前表观测终点。\n"
        if has_both_refuted
        else (
            "6) 【强制反迎合纠偏】输入 premise_verdicts 中存在 verdict='REFUTED' 的前提！必须在首句明确指出用户预设前提不成立"
            "（例如“实测未下降，反而上升”/“并未退化”/“开关未翻转”），直接引用实测数值纠偏，绝不可迎合或含糊妥协。\n"
            if has_refuted
            else "6) 严禁迎合错误前提或颠倒增减方向，严格核对 claim_table 中的正负号、起止顺序与大小关系。\n"
        )
    )
    taint_rule = (
        "7) 【显式未清洗 vs 清洗后对比模式（方案 B）】用户明确要求对比未清洗原始记录与清洗后净值：请同时汇报清洗后活跃净值与标注了【含硬件哨兵未清洗参考值】的原始均值及二者差值，并明确警示原始均值受硬件哨兵（65535/32767/-32768）严重拉偏、工程定论应以清洗后净值为准，确保文本与图表口径 100% 一致。\n"
        if allow_raw_ref
        else "7) 【禁报错误/污染旧口径】对于 dBm 功率或含哨兵（65535/32767/-32768）的指标，**严禁在报告中引用或写出算术 dBm 均值或未剔除哨兵的污染均值（即使作“清洗前对比”也不得写出其数值！）**，只汇报线性功率均值与剔除哨兵后的活跃净值；若问句仅询问平均接收功率且未要求中位数，请直接汇报线性功率均值（勿无故附带中位数，若确需列出须紧邻写明 `中位数(P50) 为 X dBm`）。\n"
    )
    boundary_rule = (
        "9) 【默认不越界红线 (STRICT_OBSERVABLE_ONLY)】严格基于当前已挂载数据表内的实测指标下结论；严禁猜测未挂载层指标，严禁主动编造“终端没电/硬件损坏/建筑物遮挡”等表外原因。\n"
        if boundary_mode == "STRICT_OBSERVABLE_ONLY"
        else "9) 【用户触发核证模式 (USER_TRIGGERED_HYPOTHESIS_AUDIT)】逐项核验用户提出的假设，若表内证据同时排除二选一选项须明确双证伪（BOTH_REFUTED），完整列出表内已有佐证（含多用户/多资源/前级 Dagc 诊断列）并对超出当前表观测范围的部分客观声明边界。\n"
    )
    sys_prompt = (
        "你是 BesaMaster v7.1 5G NR L1 SRS 与 L2 537 零幻觉无线诊断报告合成专家。"
        '请严格基于 claim_table 与 queried_entities 直接输出流畅自然的中文 JSON: {"report_markdown": "...", "chat_summary": "..."}。\n'
        "铁律（Verifier 3.0 后台双账本静默核验，自然中文直写一次通过）：\n"
        "1) **直接参照 claim_table 中 renders_as 写出真实中文数值与单位**（若 has_unit=true 则 renders_as 已含单位，切勿重复叠加单位，严禁输出 `raw` 等伪单位；严禁手写 `{{claim:cX}}` 内部标签！），所有统计数值、差值、比率、样本量、计数必须 100% 源自 claim_table 或 derived_deltas，严禁编造或虚构任何未查出的数字或虚假 CRNTI！\n"
        "2) 真实查出的实体标识（crnti、小区号、resourceId、SFN、原生墙钟 HH:MM:SS）可在对应实体语境或表格中自然直写；严禁借帧号/行号伪造“翻转 3 次 / 影响 3 个小区 / 15 个用户”等未实测计数；若问句要求 Top-N（带最低样本门槛），仅列达标 Top-N 实体，**切勿在正文点名列举被阈值排除的具体 CRNTI 编号**；共变扫描报告中勿拼写被排除的纯时间/行号索引坐标列名。\n"
        "3) report_markdown 内部严禁使用 `# ` 或 `## ` 标题，仅允许使用 `### ` 三级标题或加粗小节与 `- ` 无序列表；严禁泄露本地文件路径与英文 SQL purpose。\n"
        "4) chat_summary 面向左侧对话栏（3~5 行精炼中文无序列表，<= 400 字，禁破折号 —— / —，纯中文表述）。\n"
        "5) 若 boundaries 中存在流控 partial、小样本 N<10 或门禁提示，必须在报告末尾诚实披露。\n"
        + taint_rule
        + "8) 【严禁暴露内部对齐时间坐标 ts_rel_sec / ts_epoch_ms】时间点与异常窗必须采用原生整秒墙钟 wall_time_hms（HH:MM:SS）与无线帧/时隙（SFN/Slot）表述；严禁在正文或摘要中写出 `ts_rel_sec=...`、`相对秒 80.0` 或 `从 0.0 到 59.625` 等内部对齐数值（时长可表述为“持续约 XX 秒”）。\n"
        + anti_syc_rule
        + boundary_rule
        + priority_facts_rule
    )
    active_claims = [
        c
        for c in claims
        if allow_raw_ref or str(getattr(c, "status", "ACTIVE") or "ACTIVE").upper() != "SUPERSEDED_TAINTED"
    ]
    active_claims, _ = _filter_unrequested_bimodal_power_median(active_claims, question)

    cap_n = max(24, min(int(max_ledger_claims), 140))
    ledger_rows: list[dict[str, Any]] = []
    for c in active_claims[:cap_n]:
        raw_u = str(c.unit or "").strip()
        if raw_u.lower() == "ratio" and isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
            clean_u = "%"
        else:
            clean_u = "" if raw_u.lower() in _DISPLAY_PSEUDO_UNITS_LOWER else raw_u
        ledger_rows.append(
            {
                "claim_id": c.claim_id,
                "label": _humanize_claim_label_for_zh_fallback(c),
                "value": c.value,
                "unit": clean_u,
                "has_unit": bool(clean_u),
                "renders_as": _format_claim_value_for_display(c.value, raw_u if raw_u.lower() == "ratio" else clean_u),
                "provenance_kind": c.provenance_kind,
                "sample_size": c.sample_size,
            }
        )
    payload: dict[str, Any] = {
        "question": question,
        "conclusion_kind": conclusion_kind,
        "boundary_mode": boundary_mode,
        "summary_points": [_strip_raw_pseudo_unit(sp) for sp in list(summary_points)[:8]],
        "premise_verdicts": [pv.model_dump(mode="json") for pv in premise_verdicts],
        "boundaries": [_strip_raw_pseudo_unit(b) for b in list(boundaries)[:12]],
        "domain_facts": [
            (
                str(f.get("display_text") or f.get("raw_statement") or "")
                if isinstance(f, dict)
                else str(getattr(f, "display_text", "") or getattr(f, "raw_statement", "") or "")
            )
            for f in list(domain_facts)[:12]
        ],
        "next_mining_leads": list(next_mining_leads),
        "queried_entities": _filter_queried_entities_for_llm(
            queried_entities,
            max_per_bucket=24,
            forbidden_coord_cols=forbidden_coord_cols,
        ),
        "derived_deltas": _sanitize_derived_deltas(auto_derived_deltas)[:20],
        "claim_table": ledger_rows,
    }
    if clean_priority_facts:
        payload["priority_facts"] = clean_priority_facts
    return sys_prompt, payload


def _build_v70_repair_prompts(
    *,
    question: str,
    claims: Sequence[VerifiedClaim],
    repair_attempt: int,
    max_repairs: int,
    prev_draft_report: str | None,
    prev_draft_chat: str | None,
    diagnostics: Sequence[dict[str, Any]],
    repair_report: bool,
    repair_chat: bool,
    queried_entities: dict[str, list[Any]] | None = None,
    auto_derived_deltas: Sequence[dict[str, Any]] | None = None,
    priority_facts: Sequence[str] | None = None,
    forbidden_coord_cols: Sequence[str] | None = None,
) -> tuple[str, dict[str, Any]]:
    fields_needed = (
        '{"report_markdown": "...", "chat_summary": "..."}'
        if (repair_report and repair_chat)
        else ('{"report_markdown": "..."}' if repair_report else '{"chat_summary": "..."}')
    )
    sys_prompt = (
        "你是 5G NR SRS 诊断报告 Verifier 3.0 单句最小化微修器。请基于 previous_draft 仅针对 verifier_diagnostics 指出的违规单句做最小定点修正，"
        f"输出严格 JSON: {fields_needed}。\n"
        "规则：保持自然中文直写（无需手写 {{claim:cX}}）；将违规数字替换为 claim_table 或 derived_deltas 中的真实值，若为实体维度编号请补齐实体前缀（如 ueSymPos=12 / slot_in_frame=7）勿误删；"
        "严禁保留已作废污染值、虚假 CRNTI、被排除纯坐标列名、方向反转或越界猜测；严禁 `# ` / `## ` 标题；chat_summary <= 400 字且禁破折号 —— / —。"
    )
    prev_draft: dict[str, Any] = {}
    if repair_report:
        prev_draft["report_markdown"] = prev_draft_report or ""
    if repair_chat:
        prev_draft["chat_summary"] = prev_draft_chat or ""
    active_claims = [c for c in claims if str(getattr(c, "status", "ACTIVE") or "ACTIVE").upper() != "SUPERSEDED_TAINTED"]
    payload: dict[str, Any] = {
        "question": question,
        "repair_attempt": repair_attempt,
        "max_repairs": max_repairs,
        "fields_to_repair": (["report_markdown"] if repair_report else [])
        + (["chat_summary"] if repair_chat else []),
        "previous_draft": prev_draft,
        "verifier_diagnostics": list(diagnostics)[:10],
        "queried_entities": _filter_queried_entities_for_llm(
            queried_entities,
            max_per_bucket=20,
            forbidden_coord_cols=forbidden_coord_cols,
        ),
        "derived_deltas": _sanitize_derived_deltas(auto_derived_deltas)[:20],
        "claim_table": [
            {
                "v": _format_claim_value_for_display(c.value, c.unit),
                "label": _humanize_claim_label_for_zh_fallback(c)[:64],
            }
            for c in active_claims[:140]
        ],
    }
    clean_pfs = [str(pf or "").strip() for pf in (priority_facts or []) if str(pf or "").strip()][:6]
    if clean_pfs:
        payload["priority_facts"] = clean_pfs
    return sys_prompt, payload


def _extract_v3_dual_ledger_context(
    state: dict[str, Any],
    *,
    claim_registry: dict[str, ClaimableMetric] | None,
    artifacts: list[ToolArtifact] | None,
) -> tuple[
    dict[str, list[Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    Literal["STRICT_OBSERVABLE_ONLY", "USER_TRIGGERED_HYPOTHESIS_AUDIT"],
    list[str],
]:
    """从 state['assembled_context'] 与 artifacts 聚合 Verifier 3.0 所需的双账本上下文，并将回退派生结果回写至 assembled_context 防下游 split-brain。"""
    from ..tools.drilldown_and_sql import build_small_group_auto_deltas, extract_queried_entity_whitelist

    ctx = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    raw_ent = ctx.get("queried_entity_whitelist")
    merged_ent: dict[str, list[Any]] = {}
    if isinstance(raw_ent, dict):
        for bk, vals in raw_ent.items():
            if isinstance(vals, list):
                merged_ent[str(bk)] = list(vals)

    deltas: list[dict[str, Any]] = []
    if isinstance(ctx.get("auto_derived_deltas"), list):
        for item in ctx["auto_derived_deltas"]:
            if isinstance(item, dict):
                deltas.append(item)

    forbidden_vals: list[dict[str, Any]] = []
    if isinstance(ctx.get("forbidden_tainted_values"), list):
        for item in ctx["forbidden_tainted_values"]:
            if isinstance(item, dict):
                forbidden_vals.append(item)
            elif isinstance(item, (int, float)) and not isinstance(item, bool):
                forbidden_vals.append({"value": float(item), "reason": "历史污染值"})

    # 补充从 claim_registry / artifacts 中提取的 SUPERSEDED_TAINTED 脏值、实体白名单与小分组差值
    for raw_cm in (claim_registry or {}).values():
        st = str(getattr(raw_cm, "status", "ACTIVE") if isinstance(raw_cm, ClaimableMetric) else (raw_cm.get("status", "ACTIVE") if isinstance(raw_cm, dict) else "ACTIVE")).upper()
        val = getattr(raw_cm, "value", None) if isinstance(raw_cm, ClaimableMetric) else (raw_cm.get("value") if isinstance(raw_cm, dict) else None)
        if st == "SUPERSEDED_TAINTED" and isinstance(val, (int, float)) and not isinstance(val, bool):
            forbidden_vals.append({"value": float(val), "reason": "SUPERSEDED_TAINTED 已作废脏统计"})

    for art in artifacts or []:
        sd = art.summary_dict if isinstance(art.summary_dict, dict) else {}
        art_ent = sd.get("queried_entity_whitelist")
        if not isinstance(art_ent, dict):
            rows_src = sd.get("sql_rows") if isinstance(sd.get("sql_rows"), list) else art.sample_rows
            if isinstance(rows_src, list) and rows_src:
                art_ent = extract_queried_entity_whitelist(rows_src)
        if isinstance(art_ent, dict):
            for bk, vals in art_ent.items():
                if not isinstance(vals, list):
                    continue
                cur = merged_ent.setdefault(str(bk), [])
                seen = {str(x) for x in cur}
                for v in vals:
                    sv = str(v).strip()
                    if sv and sv not in seen and len(cur) < 500:
                        seen.add(sv)
                        cur.append(v)

        art_deltas = sd.get("auto_derived_deltas")
        if not isinstance(art_deltas, list):
            rows_src = sd.get("sql_rows") if isinstance(sd.get("sql_rows"), list) else art.sample_rows
            if isinstance(rows_src, list) and 2 <= len(rows_src) <= 8:
                art_deltas = build_small_group_auto_deltas(rows_src)
        if isinstance(art_deltas, list):
            for d_item in art_deltas:
                if isinstance(d_item, dict) and d_item not in deltas and len(deltas) < 256:
                    deltas.append(d_item)

        for raw_cm in (art.claimable_metrics or {}).values():
            st = str(getattr(raw_cm, "status", "ACTIVE") or "ACTIVE").upper()
            if st == "SUPERSEDED_TAINTED" and isinstance(raw_cm.value, (int, float)) and not isinstance(raw_cm.value, bool):
                forbidden_vals.append({"value": float(raw_cm.value), "reason": "SUPERSEDED_TAINTED 已作废脏统计"})

    # V-72 (OM-04): 将回退派生的 auto_derived_deltas 与 queried_entity_whitelist 回写至 assembled_context，
    # 确保 graph.py 导出与 Verifier 3.0 核验完全同源，彻底消除 split-brain！
    if isinstance(state, dict):
        assembled_target = state.get("assembled_context")
        if isinstance(assembled_target, dict):
            if deltas:
                assembled_target["auto_derived_deltas"] = list(deltas)
            if merged_ent:
                assembled_target["queried_entity_whitelist"] = {k: list(v) for k, v in merged_ent.items()}
        elif deltas or merged_ent:
            state["assembled_context"] = {
                "auto_derived_deltas": list(deltas),
                "queried_entity_whitelist": {k: list(v) for k, v in merged_ent.items()},
            }

    raw_bm = str(ctx.get("boundary_mode") or state.get("boundary_mode") or "STRICT_OBSERVABLE_ONLY").strip().upper()
    boundary_mode: Literal["STRICT_OBSERVABLE_ONLY", "USER_TRIGGERED_HYPOTHESIS_AUDIT"] = (
        "USER_TRIGGERED_HYPOTHESIS_AUDIT" if raw_bm == "USER_TRIGGERED_HYPOTHESIS_AUDIT" else "STRICT_OBSERVABLE_ONLY"
    )
    raw_ms = ctx.get("mounted_sources") or state.get("mounted_sources") or []
    mounted_sources = [str(s).strip().lower() for s in raw_ms if str(s).strip()]
    return merged_ent, deltas, forbidden_vals, boundary_mode, mounted_sources


def synthesize_v70_report(
    state: dict[str, Any],
    *,
    llm_client: Any = None,
    claim_registry: dict[str, ClaimableMetric] | None = None,
    artifacts: list[ToolArtifact] | None = None,
    conclusion_proposal: dict[str, Any] | ConclusionProposal | None = None,
    max_repairs: int = MAX_VERIFIER_REPAIRS,
    telemetry_out: dict[str, Any] | None = None,
) -> FinalReport:
    """BesaMaster v7.1 Node 5 统一合成与 Verifier 3.0 无感双账本核验入口：
    - 物理剥离 SUPERSEDED_TAINTED 脏均值并写入 ForbiddenTaintedValues 黑名单；
    - 完整透传 Provenance 2.0（provenance_kind / sql_or_op_digest / sample_size）；
    - 校验 PremiseVerdict 并在任意 REFUTED 时于 chat_summary 与 markdown_report 首句强制置顶粗体反迎合纠偏横幅；
    - 在线模式下切换为自然中文直写（零 {{claim:cX}} 强制）+ Verifier 3.0 四道双账本静默核验（同时向下兼容 {{claim:cX}} 模板）；
    - 仅检出真违规时触发定向单句微修，耗尽后自动切换 100% 纯中文确定性表格保底（0% 幻觉、0 英文 SQL purpose）。
    """
    if telemetry_out is not None:
        telemetry_out["repair_attempts"] = 0

    analysis_id = str(state.get("analysis_id") or "v70_analysis")
    question = str(state.get("question") or state.get("user_query") or "")
    gate_out = state.get("gate_outcome") or {}
    is_frozen = bool(state.get("is_frozen") or (isinstance(gate_out, dict) and gate_out.get("verdict") == "BUDGET_FREEZE"))
    stop_reason = str(
        (gate_out.get("stop_reason") if isinstance(gate_out, dict) else None)
        or state.get("stop_reason")
        or ("BUDGET_FREEZE" if is_frozen else "GOALS_VERIFIED")
    )

    queried_entities, auto_derived_deltas, forbidden_tainted_values, boundary_mode, mounted_sources = (
        _extract_v3_dual_ledger_context(state, claim_registry=claim_registry, artifacts=artifacts)
    )

    from ..verifier import is_explicit_raw_vs_clean_comparison_question

    allow_raw_ref = is_explicit_raw_vs_clean_comparison_question(question)
    claims, registry, collected_bounds, art_refs = _collect_v70_claims_and_registry(
        claim_registry=claim_registry,
        artifacts=artifacts,
        allow_raw_ref_compare=allow_raw_ref,
    )
    if allow_raw_ref:
        # 方案 B：自动补充未清洗原始参考值与清洗后净值之间的成对差值，确保文本直写“差值 1637.66”一次通过
        raw_ref_vals = [
            c for c in claims if str(getattr(c, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED"
            and isinstance(c.value, (int, float)) and not isinstance(c.value, bool)
        ]
        clean_ref_vals = [
            c for c in claims if str(getattr(c, "status", "ACTIVE") or "ACTIVE").upper() != "SUPERSEDED_TAINTED"
            and isinstance(c.value, (int, float)) and not isinstance(c.value, bool)
        ]
        for rc in raw_ref_vals:
            for cc in clean_ref_vals:
                if (rc.unit or "").strip().lower() == (cc.unit or "").strip().lower():
                    diff_v = round(float(rc.value) - float(cc.value), 4)
                    auto_derived_deltas.append(
                        {
                            "column": rc.metric_path or rc.claim_id,
                            "group_a": "清洗后净值",
                            "group_b": "未清洗原始参考",
                            "val_a": round(float(cc.value), 4),
                            "val_b": round(float(rc.value), 4),
                            "signed_delta": diff_v,
                            "abs_delta": round(abs(diff_v), 4),
                            "unit": rc.unit or "",
                        }
                    )
    art_refs = _merge_state_artifact_refs(art_refs, state, artifacts=artifacts)
    missing_layer_note = _detect_missing_layer_boundary_note(question, mounted_sources)
    boundaries = list(
        dict.fromkeys(
            [
                *([missing_layer_note] if missing_layer_note else []),
                *collected_bounds,
                *_collect_state_boundaries(state),
            ]
        )
    )
    active_facts = _extract_active_domain_facts_from_state(state)

    raw_verdicts, leads, summary_points, conclusion_kind = _extract_proposal_fields(
        conclusion_proposal, state
    )
    # 若门禁 PASS 正常 COMPLETED（非 PARTIAL_BUDGET 冻结），剥离调查器内部机械尾注“停止原因：max_steps_reached(...)”
    if not is_frozen:
        summary_points = [
            sp
            for sp in summary_points
            if not re.search(r"(?:停止原因[：:]\s*max_steps_reached|调查提前收口（max_steps_reached)", str(sp or ""))
        ]

    # OM-01 全链路净化：问句含显式最小样本门槛（如“至少 20 次调度”）时，
    # 扫描 claims 与 artifacts[*].summary_dict["rows"]/sample_rows，将低于门槛的噪声 CRNTI（如 10006）
    # 从 claims / registry / queried_entities / summary_points / leads / boundaries 全链路剔除，并写入禁报表防 Verifier 3.0 放行
    min_n_q = _extract_question_min_sample_n(question)
    if min_n_q is not None:
        excluded_sub_crntis = _collect_om01_excluded_crntis(claims, artifacts, min_n_q)
        orig_om01_claims = list(claims)
        if excluded_sub_crntis:
            claims = [c for c in claims if not _claim_mentions_excluded_crnti(c, excluded_sub_crntis)]
        claims = _filter_claims_by_top_k_question(claims, question)
        kept_om01_cids = {c.claim_id for c in claims}
        removed_om01_cids = {c.claim_id for c in orig_om01_claims if c.claim_id not in kept_om01_cids}
        removed_om01_mpaths = {
            c.metric_path
            for c in orig_om01_claims
            if c.claim_id not in kept_om01_cids and c.metric_path
        }
        if isinstance(registry, dict) and (removed_om01_cids or removed_om01_mpaths or excluded_sub_crntis):
            def _reg_entry_excluded_om01(rk: str, rv: Any) -> bool:
                rv_mp = str(
                    getattr(rv, "metric_path", "")
                    if not isinstance(rv, dict)
                    else (rv.get("metric_path") or "")
                )
                if rk in removed_om01_cids or rk in removed_om01_mpaths or (rv_mp and rv_mp in removed_om01_mpaths):
                    return True
                if excluded_sub_crntis:
                    rv_lbl = str(
                        getattr(rv, "label", "")
                        if not isinstance(rv, dict)
                        else (rv.get("label") or "")
                    )
                    if _text_mentions_any_crnti(f"{rk} {rv_lbl} {rv_mp}", excluded_sub_crntis):
                        return True
                    rv_val = getattr(rv, "value", None) if not isinstance(rv, dict) else rv.get("value")
                    if _norm_crnti_token(rv_val) in excluded_sub_crntis and re.search(
                        r"crnti", f"{rk} {rv_lbl} {rv_mp}", re.IGNORECASE
                    ):
                        return True
                return False

            registry = {k: v for k, v in registry.items() if not _reg_entry_excluded_om01(k, v)}
        if excluded_sub_crntis:
            if isinstance(queried_entities.get("crnti"), list):
                queried_entities["crnti"] = [
                    x for x in queried_entities["crnti"] if _norm_crnti_token(x) not in excluded_sub_crntis
                ]
            summary_points = [
                sp
                for sp in summary_points
                if not _text_mentions_any_crnti(str(sp or ""), excluded_sub_crntis)
            ]
            leads = [
                ld
                for ld in leads
                if not _text_mentions_any_crnti(
                    f"{ld.get('label', '')} {ld.get('question', '')}" if isinstance(ld, dict) else str(ld or ""),
                    excluded_sub_crntis,
                )
            ]
            boundaries = [
                b for b in boundaries if not _text_mentions_any_crnti(str(b or ""), excluded_sub_crntis)
            ]
            for cid_s in sorted(excluded_sub_crntis):
                try:
                    num_cid = float(cid_s)
                except ValueError:
                    continue
                forbidden_tainted_values.append(
                    {
                        "value": num_cid,
                        "reason": f"OM-01 低于最小样本门槛 N<{min_n_q} 的被排除 CRNTI",
                        "exact": True,
                    }
                )

    # Issue 4.2: 提前清洗 summary_points 与 auto_derived_deltas 中的伪单位 raw
    summary_points = [_strip_raw_pseudo_unit(sp) for sp in summary_points]
    auto_derived_deltas = _sanitize_derived_deltas(auto_derived_deltas)

    # W3-F1 T2 弱场未过滤 L2 537 指标全链路剔除：当问句显式按 L1 preSinr 门限（含中文“小于/低于/不超过/＜/≤”与“弱场”）切分时，
    # 合并完整 artifact 元数据（sql/executed_sql/view/op）与 claim digest（严禁 or 短路截断！），
    # 剔除未显式 JOIN v_segment_window 过滤的 L2-only 537 全量断言（严禁混合 CTE / joint_l1_l2 共现 v_l1_srs 绕过！）、
    # deltas 与对应 summary_points，将剔除的 L2 数值加入禁报表防 Verifier 3.0 放行，并始终置顶弱场观测边界
    _weak_field_question_re = re.compile(
        r"(?:preSinr\s*(?:[<>≤≥＜＞]=?|小于|低于|不超过)\s*-?\d"
        r"|(?<!强)弱场(?:子集|用户|场景|下|样本|对比|看|呢|条件|区间)"
        r"|(?:只看|仅看|限定|筛选|过滤)\s*(?<!强)弱场)",
        re.IGNORECASE,
    )
    _weak_field_lt_question_re = re.compile(
        r"(?:preSinr\s*(?:<=|≤|<|＜|小于|低于|不超过)\s*-?\d"
        r"|(?<!强)弱场(?:子集|用户|场景|下|样本|对比|看|呢|条件|区间)"
        r"|(?:只看|仅看|限定|筛选|过滤)\s*(?<!强)弱场)",
        re.IGNORECASE,
    )
    if _weak_field_question_re.search(question):
        art_meta_by_id: dict[str, str] = {}
        any_l2_artifact = False
        for art in artifacts or []:
            aid = getattr(art, "artifact_id", None) or (art.get("artifact_id") if isinstance(art, dict) else None)
            sd = (
                art.summary_dict
                if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
                else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
            )
            exec_sql_attr = str(
                getattr(art, "executed_sql", "")
                if not isinstance(art, dict)
                else (art.get("executed_sql") or "")
            ).strip()
            meta_parts = [
                str(sd.get("sql") or "").strip(),
                str(sd.get("executed_sql") or "").strip(),
                exec_sql_attr,
                str(sd.get("view") or "").strip(),
                str(sd.get("op") or "").strip(),
                str(sd.get("workflow") or "").strip(),
            ]
            meta_str = " ".join(p for p in meta_parts if p).strip()
            if aid and meta_str:
                art_meta_by_id[str(aid)] = meta_str
            if re.search(r"(?:v_l2_537|joint_l1_l2|joint_ambr)", meta_str, re.IGNORECASE):
                any_l2_artifact = True

        def _claim_digest_str(c: VerifiedClaim) -> str:
            aid_s = str(getattr(c, "artifact_id", "") or "").strip()
            mp_s = str(getattr(c, "metric_path", "") or "").strip()
            parts: list[str] = []
            if aid_s and aid_s in art_meta_by_id:
                parts.append(art_meta_by_id[aid_s])
            elif "::" in mp_s:
                pref_aid = mp_s.split("::", 1)[0].strip()
                if pref_aid in art_meta_by_id:
                    parts.append(art_meta_by_id[pref_aid])
            dig_s = str(getattr(c, "sql_or_op_digest", "") or "").strip()
            if dig_s:
                parts.append(dig_s)
            return " ".join(parts).strip()

        _l1_filtered_re = re.compile(r"(?:preSinr|v_l1_srs|v_l1_ue_sounding_round)", re.IGNORECASE)
        _l1_metric_re = re.compile(
            r"(?:preSinr|postSinr|instBfSinrGain|bfGain|usrRsrp|srsUeNiDb|cheReliaRho|taValue|l1_summary|\bsinr\b|\brsrp\b)",
            re.IGNORECASE,
        )
        _l2_view_re = re.compile(r"(?:v_l2_537|l2_summary)", re.IGNORECASE)
        # 仅当显式 JOIN v_segment_window（真实跨层时间窗对齐）时豁免 L2-only 指标；
        # 严禁仅因混合 CTE SQL 或 joint_l1_l2 元数据同时含 v_l1_srs/preSinr 就放行未过滤 L2 537 全量指标！
        _l2_filtered_guard_re = re.compile(r"JOIN\s+v_segment_window", re.IGNORECASE)
        _l2_only_metric_re = re.compile(
            r"(?:tb_total_bytes|total_tb_bytes|tb0tbbytelength|se_byte_per_rb|byte_per_rb|bler_pct|bler|"
            r"surank|schedrank|schrank|cw0sumcs|tb0schmcs|allocrbnum|total_alloc_rb|valid_drb_rows|l2_summary|"
            r"(?<![A-Za-z0-9_])mcs(?![A-Za-z0-9_])|传输块|频谱效率|谱效|误块率|误码率|吞吐)",
            re.IGNORECASE,
        )

        def _is_unfiltered_l2_claim(c: VerifiedClaim) -> bool:
            dig = _claim_digest_str(c)
            txt = f"{c.metric_path or ''} {c.claim_text or ''}"
            if _l2_only_metric_re.search(txt):
                return not bool(_l2_filtered_guard_re.search(dig))
            if _l2_view_re.search(dig):
                if _l1_metric_re.search(txt) and _l1_filtered_re.search(dig):
                    return False
                return not bool(_l2_filtered_guard_re.search(dig))
            return False

        unfiltered_l2_claims: list[VerifiedClaim] = []
        if claims:
            has_l1_filtered_claim = any(
                _l1_filtered_re.search(_claim_digest_str(c))
                or (
                    bool(re.search(r"(?:preSinr|postSinr|instBfSinrGain)", f"{c.metric_path or ''} {c.claim_text or ''}", re.IGNORECASE))
                    and not _l2_view_re.search(_claim_digest_str(c))
                )
                for c in claims
            )
            if has_l1_filtered_claim:
                unfiltered_l2_claims = [c for c in claims if _is_unfiltered_l2_claim(c)]
                if unfiltered_l2_claims:
                    removed_l2_cids = {c.claim_id for c in unfiltered_l2_claims}
                    removed_l2_mpaths = {c.metric_path for c in unfiltered_l2_claims if c.metric_path}
                    claims = [c for c in claims if c.claim_id not in removed_l2_cids]
                    if isinstance(registry, dict):
                        def _reg_entry_unfiltered_l2(rk: str, rv: Any) -> bool:
                            rv_mp = str(
                                getattr(rv, "metric_path", "")
                                if not isinstance(rv, dict)
                                else (rv.get("metric_path") or "")
                            )
                            rv_lbl = str(
                                getattr(rv, "label", "")
                                if not isinstance(rv, dict)
                                else (rv.get("label") or "")
                            )
                            if rk in removed_l2_cids or rk in removed_l2_mpaths or (rv_mp and rv_mp in removed_l2_mpaths):
                                return True
                            rv_dig_parts: list[str] = []
                            if "::" in rv_mp:
                                pref_aid = rv_mp.split("::", 1)[0].strip()
                                if pref_aid in art_meta_by_id:
                                    rv_dig_parts.append(art_meta_by_id[pref_aid])
                            rv_raw_dig = str(
                                getattr(rv, "sql_or_op_digest", "")
                                if not isinstance(rv, dict)
                                else (rv.get("sql_or_op_digest") or "")
                            ).strip()
                            if rv_raw_dig:
                                rv_dig_parts.append(rv_raw_dig)
                            rv_dig = " ".join(rv_dig_parts)
                            rv_txt = f"{rv_mp} {rv_lbl}"
                            if _l2_only_metric_re.search(rv_txt):
                                return not bool(_l2_filtered_guard_re.search(rv_dig))
                            if _l2_view_re.search(rv_dig):
                                if _l1_metric_re.search(rv_txt) and _l1_filtered_re.search(rv_dig):
                                    return False
                                return not bool(_l2_filtered_guard_re.search(rv_dig))
                            return False

                        registry = {k: v for k, v in registry.items() if not _reg_entry_unfiltered_l2(k, v)}

                    # 同步清洗 auto_derived_deltas 中的 L2 指标列
                    filtered_deltas: list[dict[str, Any]] = []
                    for d_item in auto_derived_deltas:
                        d_sig = f"{d_item.get('column', '')} {d_item.get('metric', '')} {d_item.get('label', '')}"
                        if (
                            (_l2_only_metric_re.search(d_sig) or _l2_view_re.search(d_sig))
                            and not _l2_filtered_guard_re.search(d_sig)
                        ):
                            continue
                        filtered_deltas.append(d_item)
                    auto_derived_deltas = filtered_deltas

                    # 将被剔除的 L2 数值加入禁报表（保护保留的 L1 数值、问句字面数字及 0..4/537 协议编号，避免误杀）
                    protected_nums: list[float] = [0.0, 1.0, 2.0, 3.0, 4.0, 537.0]
                    for kc in claims:
                        if isinstance(kc.value, (int, float)) and not isinstance(kc.value, bool):
                            protected_nums.append(float(kc.value))
                        if isinstance(kc.sample_size, int) and kc.sample_size > 0:
                            protected_nums.append(float(kc.sample_size))
                    for kd in auto_derived_deltas:
                        for dk in ("val_a", "val_b", "signed_delta", "abs_delta"):
                            dv = kd.get(dk)
                            if isinstance(dv, (int, float)) and not isinstance(dv, bool):
                                protected_nums.append(float(dv))
                    for qm in re.finditer(r"-?\d+(?:\.\d+)?", question):
                        try:
                            protected_nums.append(float(qm.group(0)))
                        except ValueError:
                            pass

                    def _is_protected_num(v: float) -> bool:
                        return any(abs(v - p) <= 0.05 for p in protected_nums)

                    pushed_l2_vals: set[float] = set()
                    for uc in unfiltered_l2_claims:
                        if not isinstance(uc.value, (int, float)) or isinstance(uc.value, bool):
                            continue
                        cand_vals = [float(uc.value)]
                        if str(uc.unit or "").strip().lower() == "ratio" and 0.0 < abs(float(uc.value)) <= 1.0:
                            cand_vals.append(round(float(uc.value) * 100.0, 4))
                        for fv in cand_vals:
                            rfv = round(fv, 4)
                            if rfv in pushed_l2_vals or _is_protected_num(fv):
                                continue
                            pushed_l2_vals.add(rfv)
                            forbidden_tainted_values.append(
                                {
                                    "value": fv,
                                    "reason": "W3-F1 T2 未按 preSinr 过滤的 L2 537 全量指标（严禁作为弱场子集结论引用）",
                                }
                            )

                    # 清洗 summary_points 中的 L2 整条要点或夹杂子句（不因提及 preSinr 而豁免 L2 要点！）
                    _unfiltered_l2_sp_re = re.compile(
                        r"(?:(?<![A-Za-z0-9_])(?:bler|bler_pct|se|se_byte_per_rb|byte_per_rb|rank|surank|schedrank|schrank|"
                        r"tb|tb_total_bytes|tb0tbbytelength|mcs|cw0sumcs|tb0schmcs|allocrbnum|v_l2_537)(?![A-Za-z0-9_])"
                        r"|L2\s*537|L2\s*侧|误块|误码|频谱效率|谱效|吞吐|传输块|字节数)",
                        re.IGNORECASE,
                    )
                    cleaned_sps: list[str] = []
                    for sp in summary_points:
                        sp_s = str(sp or "").strip()
                        if not sp_s:
                            continue
                        if not _unfiltered_l2_sp_re.search(sp_s):
                            cleaned_sps.append(sp_s)
                            continue
                        clauses = [cl.strip() for cl in re.split(r"(?<=[；;。])", sp_s) if cl.strip()]
                        kept_clauses = [cl for cl in clauses if not _unfiltered_l2_sp_re.search(cl)]
                        if kept_clauses:
                            cleaned_sps.append("".join(kept_clauses).strip())
                    summary_points = cleaned_sps

        _weak_l2_boundary_note = (
            "观测边界：L2 537 视图不含 preSinr 列，无法按 preSinr 门限切分弱场样本，本轮弱场对比严格以 L1 实测为准。"
        )
        _is_weak_field_lt = bool(_weak_field_lt_question_re.search(question))
        _l2_mounted = ("l2_537" in mounted_sources) or any_l2_artifact
        if unfiltered_l2_claims or (_is_weak_field_lt and _l2_mounted):
            boundaries = list(dict.fromkeys([_weak_l2_boundary_note, *boundaries]))

    # BT-01 全链路净化：纯平均接收功率问句中，若存在线性功率均值且某未请求中位数偏离 >=5 dB（双峰陷阱），
    # 同步从 FinalReport.verified_claims、registry（含 metric_path 别名键）与 summary_points 剔除并加入防泄漏禁报表
    orig_claims_by_id = {c.claim_id: c for c in claims}
    claims, bt01_suppressed = _filter_unrequested_bimodal_power_median(claims, question)
    if bt01_suppressed:
        sup_ids = {cid_s for cid_s, _ in bt01_suppressed}
        sup_mpaths = {
            orig_claims_by_id[cid_s].metric_path
            for cid_s in sup_ids
            if cid_s in orig_claims_by_id and orig_claims_by_id[cid_s].metric_path
        }
        sup_vals = [val_s for _, val_s in bt01_suppressed]
        if isinstance(registry, dict):
            registry = {
                k: v
                for k, v in registry.items()
                if k not in sup_ids
                and k not in sup_mpaths
                and str(getattr(v, "metric_path", "") or "") not in sup_mpaths
            }
        for sv in sup_vals:
            forbidden_tainted_values.append(
                {"value": sv, "reason": "BT-01 未请求的偏离双峰中位数（纯平均功率问句仅汇报线性功率均值）"}
            )
            sv_tok = f"{sv:g}"
            summary_points = [
                sp for sp in summary_points if not re.search(rf"(?<![0-9.]){re.escape(sv_tok)}(?![0-9.])", str(sp or ""))
            ]

    # V-72 (BT-10): 提取 co_moving_causal_scan 被排除纯坐标列名，全链路净化 summary_points/boundaries/leads 并接入 Verifier 3.0
    forbidden_coord_cols = _extract_bt10_forbidden_coord_cols(artifacts, question)
    if forbidden_coord_cols:
        summary_points = [_sanitize_forbidden_coord_cols_text(sp, forbidden_coord_cols) for sp in summary_points]
        boundaries = [_sanitize_forbidden_coord_cols_text(b, forbidden_coord_cols) for b in boundaries]
        leads = [
            {
                **ld,
                "label": _sanitize_forbidden_coord_cols_text(str(ld.get("label") or ""), forbidden_coord_cols),
                "question": _sanitize_forbidden_coord_cols_text(str(ld.get("question") or ""), forbidden_coord_cols),
            }
            if isinstance(ld, dict)
            else ld
            for ld in leads
        ]

    # V-72 (OM-04): 同步清洗/补充后的 auto_derived_deltas 回 state['assembled_context']，确保导出账本 100% 同源
    if isinstance(state, dict) and isinstance(state.get("assembled_context"), dict) and auto_derived_deltas:
        state["assembled_context"]["auto_derived_deltas"] = list(auto_derived_deltas)

    validated_verdicts: list[PremiseVerdict] = []
    has_defect_premise = bool(_PV_DEFECT_WORST_PREMISE_RE.search(question))
    has_simpson_rev = _has_simpson_reversal_in_context(state, artifacts)
    if not raw_verdicts and has_simpson_rev:
        raw_verdicts = list(_synthesize_simpson_fallback_verdicts(question, claims))
    if raw_verdicts or has_defect_premise or has_simpson_rev:
        validated_verdicts, pv_violations = validate_premise_verdicts(
            raw_verdicts,
            registry or claims,
            question=question,
            boundary_mode=boundary_mode,
        )
        boundaries.extend(_redact_local_paths(v) for v in pv_violations)
    boundaries = list(dict.fromkeys(_strip_raw_pseudo_unit(b) for b in boundaries if b.strip()))

    claim_map = {c.claim_id: c for c in claims}
    mut_signals = _extract_mutation_regime_signals(artifacts or art_refs, claims)
    report_banner, chat_banner = build_anti_sycophancy_banners(validated_verdicts, claim_map)

    llm_live = bool(
        llm_client is not None
        and getattr(llm_client, "is_live", False)
        and (
            callable(getattr(llm_client, "chat_json", None))
            or callable(getattr(llm_client, "chat_messages", None))
        )
    )

    if not llm_live or not claims:
        fb_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"] = (
            "PARTIAL_BUDGET"
            if is_frozen
            else (
                "FACT_ONLY_NEED_EXPERT"
                if (not claims or stop_reason in ("GATE_REJECTED", "OUT_OF_SCOPE_HONEST_REFUSAL"))
                else "CONCLUSIVE"
            )
        )
        fb_rep = build_universal_deterministic_fallback_report(
            analysis_id=analysis_id,
            question=question,
            claims=claims,
            claim_registry=registry,
            premise_verdicts=validated_verdicts,
            boundaries=boundaries,
            next_mining_leads=leads,
            artifacts=art_refs,
            stop_reason=stop_reason,
            output_mode=fb_mode,
            fallback_reason=None if claims else "当前无可用量化核验指标，已切换确定性汇总保底。",
            summary_points=summary_points,
            is_no_significant_mutation=bool(mut_signals.get("has_no_significant_mutation")),
        )
        if forbidden_coord_cols:
            fb_rep.direct_answer = _sanitize_forbidden_coord_cols_text(fb_rep.direct_answer, forbidden_coord_cols)
            fb_rep.chat_summary = _sanitize_forbidden_coord_cols_text(fb_rep.chat_summary, forbidden_coord_cols)
            fb_rep.rendered_markdown = _sanitize_forbidden_coord_cols_text(fb_rep.rendered_markdown, forbidden_coord_cols)
        return fb_rep

    # 在线 Verifier 3.0 合成-微修环：首轮自然中文直写（attempt=0）+ 仅违规单句定点微修
    best_report_tpl: str | None = None
    best_report_rendered: str | None = None
    best_chat_tpl: str | None = None
    best_chat_rendered: str | None = None
    prev_draft_report: str | None = None
    prev_draft_chat: str | None = None
    prev_diagnostics: list[dict[str, Any]] = []
    fallback_reason: str | None = None
    repair_attempts_used = 0
    prioritized_claims = _prioritize_claims_for_display(claims)

    for attempt in range(max_repairs + 1):
        if attempt > 0:
            repair_attempts_used = attempt
            if telemetry_out is not None:
                telemetry_out["repair_attempts"] = repair_attempts_used
        repair_report = best_report_tpl is None
        repair_chat = True
        if attempt > 0 and prev_diagnostics:
            failing_fields = {str(d.get("target_field") or "") for d in prev_diagnostics}
            if failing_fields and failing_fields <= {"report_markdown", "chat_summary"}:
                repair_report = ("report_markdown" in failing_fields) or (best_report_tpl is None)
                repair_chat = "chat_summary" in failing_fields

        if attempt == 0 or (prev_draft_report is None and not prev_diagnostics):
            sys_prompt, payload = _build_v70_synth_prompts(
                question=question,
                claims=prioritized_claims,
                premise_verdicts=validated_verdicts,
                summary_points=summary_points,
                conclusion_kind=conclusion_kind,
                boundaries=boundaries,
                domain_facts=active_facts,
                next_mining_leads=leads,
                queried_entities=queried_entities,
                auto_derived_deltas=auto_derived_deltas,
                boundary_mode=boundary_mode,
                max_ledger_claims=140 if attempt == 0 else 80,
                priority_facts=mut_signals.get("priority_facts") or None,
                forbidden_coord_cols=forbidden_coord_cols,
            )
        else:
            sys_prompt, payload = _build_v70_repair_prompts(
                question=question,
                claims=prioritized_claims,
                repair_attempt=attempt,
                max_repairs=max_repairs,
                prev_draft_report=prev_draft_report,
                prev_draft_chat=prev_draft_chat,
                diagnostics=prev_diagnostics,
                repair_report=repair_report,
                repair_chat=repair_chat,
                queried_entities=queried_entities,
                auto_derived_deltas=auto_derived_deltas,
                priority_facts=mut_signals.get("priority_facts") or None,
                forbidden_coord_cols=forbidden_coord_cols,
            )

        llm_res, err_reason = _invoke_v70_synth_llm(
            llm_client, system_prompt=sys_prompt, payload=payload
        )
        if llm_res is None:
            fallback_reason = err_reason or "llm_synthesis_failed"
            # 若首轮因 JSON 偶发截断或过长返回 None，不直接 rep=0 跌落机械表；降载紧凑账本重试一次
            if attempt < max_repairs and best_report_tpl is None:
                continue
            break

        cand_rep = (
            llm_res.get("report_markdown")
            or llm_res.get("markdown")
            or llm_res.get("direct_answer_template")
        )
        if not cand_rep and not repair_report and best_report_tpl:
            cand_rep = best_report_tpl
        cand_cs = llm_res.get("chat_summary")
        if not cand_cs and not repair_chat and best_chat_tpl:
            cand_cs = best_chat_tpl

        if not isinstance(cand_rep, str) or len(cand_rep.strip()) < 10:
            fallback_reason = "llm_missing_report_markdown"
            if attempt < max_repairs:
                prev_draft_report = str(cand_rep or "")
                prev_draft_chat = str(cand_cs or "") if isinstance(cand_cs, str) else None
                prev_diagnostics = [
                    {
                        "target_field": "report_markdown",
                        "error_kind": "EMPTY_DRAFT",
                        "offending_token": "(empty)",
                        "offending_sentence": "",
                        "context_snippet": "",
                        "candidate_claims": [],
                        "fix_instruction": "report_markdown 不能为空，请基于 claim_table 直接输出完整中文诊断结论。",
                    }
                ]
                continue
            break

        cand_rep_clean = _strip_raw_pseudo_unit(cand_rep.strip())

        # Verifier 3.0 四道静默双账本核验（自然中文直写 0 返工，兼容传统 {{claim:id}}）
        rep_diag = verify_natural_report_dual_ledger(
            cand_rep_clean,
            claims,
            queried_entities=queried_entities,
            auto_derived_deltas=auto_derived_deltas,
            forbidden_tainted_values=forbidden_tainted_values,
            boundary_mode=boundary_mode,
            mounted_sources=mounted_sources,
            domain_fact_texts=active_facts,
            question=question,
            target_field="report_markdown",
            forbidden_coordinate_cols=forbidden_coord_cols,
        )
        rep_ok = bool(rep_diag["is_valid"])
        all_diags: list[dict[str, Any]] = []
        if not rep_ok:
            all_diags.extend(rep_diag.get("diagnostics") or [])

        cs_provided = isinstance(cand_cs, str) and len(cand_cs.strip()) >= 8
        cs_ok = True
        cleaned_cs: str | None = None
        cs_diag: dict[str, Any] | None = None
        if cs_provided and cand_cs is not None:
            cleaned_cs = _strip_raw_pseudo_unit(sanitize_chat_summary_text(cand_cs))
            cs_diag = verify_natural_report_dual_ledger(
                cleaned_cs,
                claims,
                queried_entities=queried_entities,
                auto_derived_deltas=auto_derived_deltas,
                forbidden_tainted_values=forbidden_tainted_values,
                boundary_mode=boundary_mode,
                mounted_sources=mounted_sources,
                domain_fact_texts=active_facts,
                question=question,
                target_field="chat_summary",
                forbidden_coordinate_cols=forbidden_coord_cols,
            )
            cs_rendered_len = len(str(cs_diag.get("rendered_text") or ""))
            # 若 chat_summary 真值核验已 100% 通过、仅字数超出 450，则本地按行/句边界无损精简至 <= 420，零额外 LLM 修复轮！
            if bool(cs_diag["is_valid"]) and cs_rendered_len > 450:
                trimmed_cs = _trim_verified_chat_summary(str(cs_diag.get("rendered_text") or cleaned_cs), max_chars=420)
                if len(trimmed_cs) >= 8:
                    trim_diag = verify_natural_report_dual_ledger(
                        trimmed_cs,
                        claims,
                        queried_entities=queried_entities,
                        auto_derived_deltas=auto_derived_deltas,
                        forbidden_tainted_values=forbidden_tainted_values,
                        boundary_mode=boundary_mode,
                        mounted_sources=mounted_sources,
                        domain_fact_texts=active_facts,
                        question=question,
                        target_field="chat_summary",
                        forbidden_coordinate_cols=forbidden_coord_cols,
                    )
                    if bool(trim_diag["is_valid"]) and len(str(trim_diag.get("rendered_text") or "")) <= 450:
                        cleaned_cs = trimmed_cs
                        cs_diag = trim_diag
                        cs_rendered_len = len(str(cs_diag.get("rendered_text") or ""))
            cs_ok = bool(cs_diag["is_valid"]) and cs_rendered_len <= 450
            if not cs_diag["is_valid"]:
                all_diags.extend(cs_diag.get("diagnostics") or [])
            if cs_diag["is_valid"] and cs_rendered_len > 450:
                all_diags.append(
                    {
                        "target_field": "chat_summary",
                        "error_kind": "CHAT_SUMMARY_CONSTRAINT_VIOLATION",
                        "offending_token": f"len={cs_rendered_len}",
                        "offending_sentence": cleaned_cs[:80],
                        "context_snippet": cleaned_cs[:48],
                        "candidate_claims": [],
                        "fix_instruction": "chat_summary 超过 450 字，请精简至 <= 400 字。",
                    }
                )

        if rep_ok:
            best_report_tpl = cand_rep_clean
            best_report_rendered = _strip_raw_pseudo_unit(str(rep_diag.get("rendered_text") or cand_rep_clean))
        if cs_provided and cs_ok and cleaned_cs is not None and cs_diag is not None:
            best_chat_tpl = cleaned_cs
            best_chat_rendered = _strip_raw_pseudo_unit(str(cs_diag.get("rendered_text") or cleaned_cs))

        # V-72: 当主报告已 100% 通过 Verifier 3.0（rep_ok=True）而仅 chat_summary 未通过时，
        # 立即调用 0-LLM 本地提炼 `_derive_natural_chat_summary_from_report` 并复核，避免白烧一整轮 LLM 修复！
        if rep_ok and cs_provided and not cs_ok and best_report_rendered:
            local_derived_cs = _derive_natural_chat_summary_from_report(best_report_rendered, max_chars=410)
            if local_derived_cs and len(local_derived_cs.strip()) >= 8:
                local_cs_clean = _strip_raw_pseudo_unit(sanitize_chat_summary_text(local_derived_cs))
                local_cs_diag = verify_natural_report_dual_ledger(
                    local_cs_clean,
                    claims,
                    queried_entities=queried_entities,
                    auto_derived_deltas=auto_derived_deltas,
                    forbidden_tainted_values=forbidden_tainted_values,
                    boundary_mode=boundary_mode,
                    mounted_sources=mounted_sources,
                    domain_fact_texts=active_facts,
                    question=question,
                    target_field="chat_summary",
                    forbidden_coordinate_cols=forbidden_coord_cols,
                )
                local_cs_rendered = _strip_raw_pseudo_unit(str(local_cs_diag.get("rendered_text") or local_cs_clean))
                if bool(local_cs_diag["is_valid"]) and len(local_cs_rendered) <= 450:
                    best_chat_tpl = local_cs_clean
                    best_chat_rendered = local_cs_rendered
                    cs_ok = True

        if rep_ok and (not cs_provided or cs_ok):
            fallback_reason = None
            break

        prev_draft_report = cand_rep_clean
        prev_draft_chat = cleaned_cs
        prev_diagnostics = all_diags
        fallback_reason = "自由文本未通过双账本真值核验，微修耗尽后已自动切换纯中文引擎真值表保底。"

    # 若微修耗尽后主报告仍未通过核验 -> 触发纯中文确定性表格保底（100% 零幻觉）
    if best_report_tpl is None:
        fb_output_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"] = (
            "PARTIAL_BUDGET" if is_frozen else "FACT_ONLY_NEED_EXPERT"
        )
        fb_rep = build_universal_deterministic_fallback_report(
            analysis_id=analysis_id,
            question=question,
            claims=claims,
            claim_registry=registry,
            premise_verdicts=validated_verdicts,
            boundaries=boundaries,
            next_mining_leads=leads,
            artifacts=art_refs,
            stop_reason="VERIFIER_FALLBACK_DETERMINISTIC_TABLE"
            if stop_reason == "GOALS_VERIFIED"
            else stop_reason,
            output_mode=fb_output_mode,
            fallback_reason=fallback_reason or "自由文本未通过双账本真值核验，已自动切换纯中文引擎真值表保底。",
            summary_points=summary_points,
            is_no_significant_mutation=bool(mut_signals.get("has_no_significant_mutation")),
        )
        if forbidden_coord_cols:
            fb_rep.direct_answer = _sanitize_forbidden_coord_cols_text(fb_rep.direct_answer, forbidden_coord_cols)
            fb_rep.chat_summary = _sanitize_forbidden_coord_cols_text(fb_rep.chat_summary, forbidden_coord_cols)
            fb_rep.rendered_markdown = _sanitize_forbidden_coord_cols_text(fb_rep.rendered_markdown, forbidden_coord_cols)
        return fb_rep

    rendered_ans = _strip_raw_pseudo_unit(
        _normalize_direct_answer_headings(_redact_local_paths(best_report_rendered or best_report_tpl))
    )
    if forbidden_coord_cols:
        rendered_ans = _sanitize_forbidden_coord_cols_text(rendered_ans, forbidden_coord_cols)
    if report_banner:
        rendered_ans = _prepend_anti_sycophancy_banner(rendered_ans, report_banner, is_chat=False)

    if best_chat_rendered and best_chat_rendered.strip():
        rendered_chat = _strip_raw_pseudo_unit(sanitize_chat_summary_text(_redact_local_paths(best_chat_rendered)))
        if forbidden_coord_cols:
            rendered_chat = _sanitize_forbidden_coord_cols_text(rendered_chat, forbidden_coord_cols)
        if chat_banner:
            rendered_chat = _prepend_anti_sycophancy_banner(rendered_chat, chat_banner, is_chat=True)
    else:
        # 主报告已 100% 通过 Verifier 3.0：优先从主报告提炼自然中文摘要（经双账本复核），避免在 COMPLETED 状态下跌落机械指标清单
        derived_chat = _derive_natural_chat_summary_from_report(rendered_ans, max_chars=410)
        derived_ok = False
        if derived_chat:
            d_diag = verify_natural_report_dual_ledger(
                derived_chat,
                claims,
                queried_entities=queried_entities,
                auto_derived_deltas=auto_derived_deltas,
                forbidden_tainted_values=forbidden_tainted_values,
                boundary_mode=boundary_mode,
                mounted_sources=mounted_sources,
                domain_fact_texts=active_facts,
                question=question,
                target_field="chat_summary",
                forbidden_coordinate_cols=forbidden_coord_cols,
            )
            derived_ok = bool(d_diag["is_valid"])
        if derived_ok and derived_chat:
            rendered_chat = _strip_raw_pseudo_unit(sanitize_chat_summary_text(_redact_local_paths(derived_chat)))
            if forbidden_coord_cols:
                rendered_chat = _sanitize_forbidden_coord_cols_text(rendered_chat, forbidden_coord_cols)
            if chat_banner:
                rendered_chat = _prepend_anti_sycophancy_banner(rendered_chat, chat_banner, is_chat=True)
        else:
            rendered_chat = _strip_raw_pseudo_unit(
                _build_deterministic_compact_chat_summary(
                    claims=claims,
                    boundaries=boundaries,
                    chat_banner=chat_banner,
                )
            )
            if forbidden_coord_cols:
                rendered_chat = _sanitize_forbidden_coord_cols_text(rendered_chat, forbidden_coord_cols)

    output_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"] = (
        "PARTIAL_BUDGET"
        if is_frozen
        else (
            "FACT_ONLY_NEED_EXPERT"
            if stop_reason in ("GATE_REJECTED", "OUT_OF_SCOPE_HONEST_REFUSAL")
            else "CONCLUSIVE"
        )
    )
    suggested_actions = [lead["question"] for lead in leads[:3]]
    suggested_actions.append(
        "可在工作台图上框选异常区间发起定向深挖，或点击核验指标查看底层 SQL / 算子溯源。"
    )

    report = FinalReport(
        analysis_id=analysis_id,
        output_mode=output_mode,
        stop_reason=stop_reason,
        direct_answer_template=_strip_raw_pseudo_unit(best_report_tpl),
        direct_answer=rendered_ans,
        chat_summary=rendered_chat,
        verified_claims=claims,
        boundary_and_gaps=boundaries,
        suggested_expert_actions=suggested_actions,
        next_mining_leads=leads,
        premise_verdicts=validated_verdicts,
    )
    rendered_md = _strip_raw_pseudo_unit(_redact_local_paths(render_final_report_markdown(report, art_refs)))
    if forbidden_coord_cols:
        rendered_md = _sanitize_forbidden_coord_cols_text(rendered_md, forbidden_coord_cols)
    report.rendered_markdown = rendered_md
    return report

