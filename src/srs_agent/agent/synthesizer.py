"""双层受控报告合成与 Verifier 3.0 双账本闭环编排引擎（v6.2 旧轨 + v7.0-Lean 主轨）。

核心职责：
1. v6.2 受控 `{{claim:id}}` 双层合成与有界 `max_repairs=2` 自修复超步（`run_synthesis_superstep`）；
2. v7.0-Lean 双账本提示词组装、自然语言报告生成、自修复环与确定性降级编排（`synthesize_v70_report`）。

纯文本格式化/脱敏、声明过滤与优先级排序、空图表去重过滤、突变信号提取及确定性保底表格渲染
已拆分至 `synthesizer_post.py`，并在本模块显式重导出，以保证全量既有调用方与测试 100% 向后兼容。
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from typing import Any, Literal

from ..llm.client import CostBudgetExceededError, InternalLLMClient
from ..reporting.renderer import render_final_report_markdown
from .crnti_topology import resolve_udt_cdt_crosscheck_from_state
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
    diagnose_template_against_claims,
    render_and_verify_direct_answer,
    validate_premise_verdicts,
    verify_claims_against_artifacts,
    verify_natural_report_dual_ledger,
)
from .code_handoff import build_code_handoff_payload
from .memory import get_linked_plans
from .synthesizer_post import (  # noqa: F401
    _ARITH_DBM_AVG_SQL_RE,
    _ARITH_DBM_LABEL_RE,
    _BANNER_BASELINE_LEVEL_RE,
    _BANNER_COL_ZH_MAP,
    _BANNER_DISPERSION_RE,
    _BANNER_LOWER_IS_BETTER_RE,
    _BANNER_SIGNED_DELTA_RE,
    _BLOCK_MD_START_RE,
    _BULK_JOINT_CLAIM_RE,
    _DBM_POWER_FIELD_RE,
    _DISPLAY_PSEUDO_UNITS_LOWER,
    _EN_SQL_PURPOSE_PHRASE_RE,
    _EXPECTED_DIR_ZH,
    _H1_HEADING_LINE_RE,
    _H2_HEADING_LINE_RE,
    _INTERNAL_TIME_COORD_RE,
    _LITERAL_T0_RE,
    _LLM_HIDDEN_ENTITY_KEYS_LOWER,
    _LOCAL_UNIX_PATH_RE,
    _LOCAL_WIN_PATH_RE,
    _METADATA_CLAIM_LABEL_RE,
    _METADATA_CLAIM_PATH_RE,
    _QUESTION_MIN_N_RE,
    _QUESTION_TOP_K_RE,
    _RAW_PSEUDO_UNIT_RE,
    _REAL_HMS_RE,
    _ROW_INDEX_PATH_RE,
    _TRAILING_T0_SUFFIX_RE,
    _art_field,
    _build_aggregated_small_sample_boundaries,
    _build_compact_verified_metrics_appendix,
    _build_deterministic_compact_chat_summary,
    _collect_state_boundaries,
    _collect_v70_claims_and_registry,
    _derive_natural_chat_summary_from_report,
    _detect_missing_layer_boundary_note,
    _escape_md_cell,
    _extract_active_domain_facts_from_state,
    _extract_echarts_title_and_series_cnt,
    _extract_mutation_regime_signals,
    _extract_proposal_causal_draft,
    _extract_proposal_fields,
    _extract_question_min_sample_n,
    _extract_question_top_k,
    _filter_arithmetic_dbm_mean_claims,
    _filter_claims_by_top_k_question,
    _filter_empty_placeholder_charts,
    _filter_queried_entities_for_llm,
    _format_claim_value_for_display,
    _format_clean_banner_label,
    _has_simpson_reversal_in_context,
    _humanize_claim_label_for_zh_fallback,
    _inspect_chart_ref_meta,
    _is_empty_placeholder_chart_ref,
    _is_significant_mutation_delta,
    _is_workspace_metadata_claim,
    _join_prefix_and_body,
    _load_json_dict_safe,
    _merge_state_artifact_refs,
    _normalize_direct_answer_headings,
    _prepend_anti_sycophancy_banner,
    _prioritize_claims_for_display,
    _redact_internal_time_coords,
    _redact_local_paths,
    _sanitize_derived_deltas,
    _sanitize_metric_table_label,
    _strip_raw_pseudo_unit,
    _synthesize_simpson_fallback_verdicts,
    _TArtRef,
    _trim_verified_chat_summary,
    apply_authoritative_cohort_precedence,
    apply_surgical_sentence_degradation,
    build_anti_sycophancy_banners,
    build_universal_deterministic_fallback_report,
    extract_claims_and_boundaries,
    render_structured_causal_proposal_markdown,
    sanitize_next_mining_leads,
)

MAX_VERIFIER_REPAIRS = 2

_CLAIM_PLACEHOLDER_RE = re.compile(r"\{\{\s*(?:claim:)?[A-Za-z0-9_.$:\-\[\]]+\s*\}\}")

_SCALE_SENSITIVE_ROLES = {
    "PROPAGATION_DELAY",
    "CHANNEL_DISPERSION",
    "SIGNAL_POWER",
    "INTERFERENCE_NOISE",
    "SINR",
    "BF_GAIN",
}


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
    report.rendered_markdown = _redact_internal_time_coords(render_final_report_markdown(report, art_refs))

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
    except CostBudgetExceededError:
        raise
    except Exception as exc:
        return None, f"llm_call_error: {exc}"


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
        "必须在 report_markdown 首段与 chat_summary 中严格落实：若存在局部 SQL 突变或 TRANSIENT_BURST 瞬态尖峰，严禁在首行矛盾地声明“全窗平稳”；"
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
        else "7) 【禁报错误/污染旧口径】对于 dBm 功率或含哨兵（65535/32767/-32768）的指标，**严禁在报告中引用或写出算术 dBm 均值或未剔除哨兵的污染均值（即使作“清洗前对比”也不得写出其数值！）**，只汇报线性功率均值（`rf_dbm_mean`）、清晰标注口径的分位数（如 `中位数(P50)`）与剔除哨兵后的活跃净值。\n"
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
        "2) 真实查出的实体标识（crnti、小区号、resourceId、SFN、原生墙钟 HH:MM:SS）可在对应实体语境或表格中自然直写；严禁借帧号/行号伪造“翻转 3 次 / 影响 3 个小区 / 15 个用户”等未实测计数；若问句要求 Top-N（带最低样本门槛），仅列达标 Top-N 实体，**切勿在正文点名列举被阈值排除的具体 CRNTI 编号**；共变扫描报告中勿拼写被排除的内部纯坐标索引列名。\n"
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
    active_claims, _ = _filter_arithmetic_dbm_mean_claims(active_claims, question)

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
    from ..tools.drilldown_and_sql import (
        build_small_group_auto_deltas,
        extract_queried_entity_whitelist,
    )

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

    # 将回退派生的 auto_derived_deltas 与 queried_entity_whitelist 回写至 assembled_context，
    # 确保 graph.py 导出与 Verifier 3.0 核验完全同源，消除 split-brain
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
        telemetry_out["synthesizer_repair_llm_calls"] = 0
        telemetry_out["synthesizer_direct_finalize"] = False
        telemetry_out["surgical_degradation_applied"] = False

    def _sync_synth_telemetry(
        *,
        repair_attempts: int,
        synth_llm_calls: int,
        direct_finalize: bool,
        surgical_applied: bool,
    ) -> None:
        if telemetry_out is not None:
            telemetry_out["repair_attempts"] = repair_attempts
            telemetry_out["synthesizer_repair_llm_calls"] = synth_llm_calls
            telemetry_out["synthesizer_direct_finalize"] = direct_finalize
            telemetry_out["surgical_degradation_applied"] = surgical_applied
        if isinstance(state, dict):
            asm = state.get("assembled_context")
            if isinstance(asm, dict):
                asm["synthesizer_repair_llm_calls"] = synth_llm_calls
                asm["synthesizer_direct_finalize"] = direct_finalize
                asm["surgical_degradation_applied"] = surgical_applied
            else:
                state["assembled_context"] = {
                    "synthesizer_repair_llm_calls": synth_llm_calls,
                    "synthesizer_direct_finalize": direct_finalize,
                    "surgical_degradation_applied": surgical_applied,
                }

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
        include_small_sample_boundaries=False,
    )
    claims, registry, queried_entities, auto_derived_deltas, cohort_excluded_groups = (
        apply_authoritative_cohort_precedence(
            claims=claims,
            registry=registry,
            artifacts=artifacts,
            queried_entities=queried_entities,
            auto_derived_deltas=auto_derived_deltas,
        )
    )
    if isinstance(state, dict) and isinstance(state.get("assembled_context"), dict) and queried_entities:
        state["assembled_context"]["queried_entity_whitelist"] = {k: list(v) for k, v in queried_entities.items()}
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
    proposal_draft = _extract_proposal_causal_draft(conclusion_proposal, state)

    # 若门禁 PASS 正常 COMPLETED（非 PARTIAL_BUDGET 冻结），剥离调查器内部机械尾注“停止原因：max_steps_reached(...)”
    if not is_frozen:
        summary_points = [
            sp
            for sp in summary_points
            if not re.search(r"(?:停止原因[：:]\s*max_steps_reached|调查提前收口（max_steps_reached)", str(sp or ""))
        ]

    # 提前清洗 summary_points 与 auto_derived_deltas 中的伪单位 raw
    summary_points = [_strip_raw_pseudo_unit(sp) for sp in summary_points]
    auto_derived_deltas = _sanitize_derived_deltas(auto_derived_deltas)

    # OPT-02 通用跨层 population_scope 子集一致性守卫（100% 字段无关，替代原 preSinr 单题弱场正则；
    # 严守 Gate A：绝不将合法 FULL_MOUNT 值写入 ForbiddenTaintedValues）
    from .focus_cohort import (
        detect_conditional_subset_query,
        get_layer_exclusive_catalog_columns,
        resolve_metric_population_scope,
    )

    asm_ctx_s = state.get("assembled_context") if isinstance(state, dict) and isinstance(state.get("assembled_context"), dict) else {}
    av_cols_s = asm_ctx_s.get("active_view_columns") if isinstance(asm_ctx_s.get("active_view_columns"), dict) else None
    subset_spec = detect_conditional_subset_query(question, active_view_columns=av_cols_s)
    if subset_spec is not None:
        flt_layer = subset_spec["filter_layer"]
        opp_layer = subset_spec["opposite_layer"]
        l1_only_cols, l2_only_cols = get_layer_exclusive_catalog_columns(active_view_columns=av_cols_s)

        art_info_by_id: dict[str, dict[str, str]] = {}
        any_opp_artifact = False
        for art in artifacts or []:
            aid = getattr(art, "artifact_id", None) or (art.get("artifact_id") if isinstance(art, dict) else None)
            sd = (
                art.summary_dict
                if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
                else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
            )
            sql_s = str(
                sd.get("executed_sql")
                or sd.get("sql")
                or (getattr(art, "executed_sql", "") if not isinstance(art, dict) else (art.get("executed_sql") or ""))
                or ""
            ).strip()
            view_s = str(sd.get("view") or "").strip()
            op_s = str(sd.get("op") or sd.get("workflow") or "").strip()
            if aid:
                art_info_by_id[str(aid)] = {
                    "sql": sql_s,
                    "view": view_s,
                    "op": op_s,
                    "population_scope": str(sd.get("population_scope") or ""),
                    "scope_source_layer": str(sd.get("scope_source_layer") or ""),
                }
            _, art_layer = resolve_metric_population_scope(
                population_scope=str(sd.get("population_scope") or ""),
                scope_source_layer=str(sd.get("scope_source_layer") or ""),
                sql_or_digest=sql_s,
                view_hint=view_s,
                op_hint=op_s,
                l1_only_cols=l1_only_cols,
                l2_only_cols=l2_only_cols,
            )
            if art_layer == opp_layer or (opp_layer == "l2_only" and re.search(r"v_l2_537|joint_l1_l2", f"{sql_s} {view_s} {op_s}", re.IGNORECASE)):
                any_opp_artifact = True

        def _claim_scope(c: VerifiedClaim) -> tuple[str, str, str]:
            aid_s = str(getattr(c, "artifact_id", "") or "").strip()
            mp_s = str(getattr(c, "metric_path", "") or "").strip()
            if not aid_s and "::" in mp_s:
                aid_s = mp_s.split("::", 1)[0].strip()
            ainfo = art_info_by_id.get(aid_s, {})
            dig_s = ainfo.get("sql") or str(getattr(c, "sql_or_op_digest", "") or "").strip()
            pop_c, layer_c = resolve_metric_population_scope(
                population_scope=str(getattr(c, "population_scope", "") or ainfo.get("population_scope", "")),
                scope_source_layer=str(getattr(c, "scope_source_layer", "") or ainfo.get("scope_source_layer", "")),
                sql_or_digest=dig_s,
                metric_text=f"{mp_s} {c.claim_text or ''}",
                view_hint=ainfo.get("view", ""),
                op_hint=ainfo.get("op", ""),
                l1_only_cols=l1_only_cols,
                l2_only_cols=l2_only_cols,
            )
            return pop_c, layer_c, dig_s

        unaligned_opp_claims: list[VerifiedClaim] = []
        inferred_filter_col: str | None = subset_spec.get("column")
        if claims:
            scoped_claims = [(c, *_claim_scope(c)) for c in claims]
            has_flt_subset = any(pop == "SUBSET_FILTERED" and ly == flt_layer for _, pop, ly, _ in scoped_claims)
            if not inferred_filter_col:
                flt_col_map = l1_only_cols if flt_layer == "l1_only" else l2_only_cols
                for _, pop, ly, dig_s in scoped_claims:
                    if pop == "SUBSET_FILTERED" and ly == flt_layer and dig_s:
                        m_w = re.search(r"\bWHERE\b(.+?)(?:\bGROUP\s+BY\b|\bORDER\s+BY\b|\bLIMIT\b|$)", dig_s, re.IGNORECASE | re.DOTALL)
                        w_txt = m_w.group(1) if m_w else dig_s
                        for tok in re.findall(r"[A-Za-z][A-Za-z0-9_]{1,40}", w_txt):
                            if tok.lower() in flt_col_map:
                                inferred_filter_col = flt_col_map[tok.lower()]
                                break
                        if inferred_filter_col:
                            break
            if has_flt_subset:
                unaligned_opp_claims = [
                    c for c, pop, ly, _ in scoped_claims if ly == opp_layer and pop == "FULL_MOUNT"
                ]
                if unaligned_opp_claims:
                    removed_cids = {c.claim_id for c in unaligned_opp_claims}
                    removed_mpaths = {c.metric_path for c in unaligned_opp_claims if c.metric_path}
                    claims = [c for c in claims if c.claim_id not in removed_cids]
                    opp_col_map = l2_only_cols if opp_layer == "l2_only" else l1_only_cols
                    if isinstance(registry, dict):
                        def _reg_unaligned_opp(rk: str, rv: Any) -> bool:
                            rv_mp = str(getattr(rv, "metric_path", "") if not isinstance(rv, dict) else (rv.get("metric_path") or ""))
                            if rk in removed_cids or rk in removed_mpaths or (rv_mp and rv_mp in removed_mpaths):
                                return True
                            rv_aid = rv_mp.split("::", 1)[0].strip() if "::" in rv_mp else ""
                            ainfo = art_info_by_id.get(rv_aid, {})
                            rv_dig = ainfo.get("sql") or str(
                                getattr(rv, "sql_or_op_digest", "") if not isinstance(rv, dict) else (rv.get("sql_or_op_digest") or "")
                            )
                            rv_lbl = str(getattr(rv, "label", "") if not isinstance(rv, dict) else (rv.get("label") or ""))
                            rv_pop = str(getattr(rv, "population_scope", "") if not isinstance(rv, dict) else (rv.get("population_scope") or ""))
                            rv_ly = str(getattr(rv, "scope_source_layer", "") if not isinstance(rv, dict) else (rv.get("scope_source_layer") or ""))
                            p_r, l_r = resolve_metric_population_scope(
                                population_scope=rv_pop or ainfo.get("population_scope", ""),
                                scope_source_layer=rv_ly or ainfo.get("scope_source_layer", ""),
                                sql_or_digest=rv_dig,
                                metric_text=f"{rv_mp} {rv_lbl}",
                                view_hint=ainfo.get("view", ""),
                                op_hint=ainfo.get("op", ""),
                                l1_only_cols=l1_only_cols,
                                l2_only_cols=l2_only_cols,
                            )
                            return l_r == opp_layer and p_r == "FULL_MOUNT"

                        registry = {k: v for k, v in registry.items() if not _reg_unaligned_opp(k, v)}

                    filtered_deltas: list[dict[str, Any]] = []
                    for d_item in auto_derived_deltas:
                        d_sig = f"{d_item.get('column', '')} {d_item.get('metric', '')} {d_item.get('label', '')}"
                        d_toks = {t.lower() for t in re.findall(r"[A-Za-z][A-Za-z0-9_]{1,40}", d_sig)}
                        is_opp_d = bool(d_toks & set(opp_col_map.keys())) or (
                            opp_layer == "l2_only" and bool(re.search(r"v_l2_537|误块|误码|频谱效率|谱效|传输块", d_sig, re.IGNORECASE))
                        )
                        if is_opp_d and not re.search(r"v_segment_window|v_focus_segment_window|v_focus_cohort", d_sig, re.IGNORECASE):
                            continue
                        filtered_deltas.append(d_item)
                    auto_derived_deltas = filtered_deltas

                    opp_sp_re = (
                        re.compile(
                            r"(?:(?<![A-Za-z0-9_])(?:bler|bler_pct|se|se_byte_per_rb|byte_per_rb|rank|surank|schedrank|schrank|"
                            r"tb|tb_total_bytes|tb0tbbytelength|mcs|cw0sumcs|tb0schmcs|allocrbnum|v_l2_537)(?![A-Za-z0-9_])"
                            r"|L2\s*537|L2\s*侧|误块|误码|频谱效率|谱效|吞吐|传输块|字节数)",
                            re.IGNORECASE,
                        )
                        if opp_layer == "l2_only"
                        else re.compile(r"(?:v_l1_srs|v_l1_ue_sounding_round|L1\s*SRS|L1\s*侧)", re.IGNORECASE)
                    )
                    cleaned_sps: list[str] = []
                    for sp in summary_points:
                        sp_s = str(sp or "").strip()
                        if not sp_s:
                            continue
                        if not opp_sp_re.search(sp_s):
                            cleaned_sps.append(sp_s)
                            continue
                        clauses = [cl.strip() for cl in re.split(r"(?<=[；;。])", sp_s) if cl.strip()]
                        kept_clauses = [cl for cl in clauses if not opp_sp_re.search(cl)]
                        if kept_clauses:
                            cleaned_sps.append("".join(kept_clauses).strip())
                    summary_points = cleaned_sps

        col_disp = inferred_filter_col or ("L1 物理条件" if flt_layer == "l1_only" else "L2 调度条件")
        scope_word = subset_spec.get("regime_label") or "子集"
        opp_view_zh = "L2 537 视图" if opp_layer == "l2_only" else "L1 SRS 视图"
        flt_layer_zh = "L1" if flt_layer == "l1_only" else "L2"
        boundary_note = (
            f"观测边界：{opp_view_zh}不含 {col_disp} 列，无法按 {col_disp} 门限切分{scope_word}样本，"
            f"本轮{scope_word}对比严格以 {flt_layer_zh} 实测为准。"
        )
        opp_mounted = ("l2_537" in mounted_sources if opp_layer == "l2_only" else "l1_srs" in mounted_sources) or any_opp_artifact
        has_cross_joined_claim = any(
            _claim_scope(c)[1] == "cross_layer_joined" and _claim_scope(c)[0] == "SUBSET_FILTERED"
            for c in claims
        )
        if unaligned_opp_claims or (opp_mounted and not has_cross_joined_claim):
            boundaries = list(dict.fromkeys([boundary_note, *boundaries]))


    # dBm 物理量纲净化（OPT-01 / Gate A）：ForbiddenTaintedValues 严格仅收录
    # ① 未清洗硬件哨兵污染值（SUPERSEDED_TAINTED）；② 对 dBm 绝对功率违规执行算术 AVG() 的错误值。
    # 绝不将合法 P50 中位数或小样本切片写入 ForbiddenTaintedValues。
    orig_claims_by_id = {c.claim_id: c for c in claims}
    claims, arith_dbm_suppressed = _filter_arithmetic_dbm_mean_claims(claims, question)
    if arith_dbm_suppressed:
        sup_ids = {cid_s for cid_s, _ in arith_dbm_suppressed}
        sup_mpaths = {
            orig_claims_by_id[cid_s].metric_path
            for cid_s in sup_ids
            if cid_s in orig_claims_by_id and orig_claims_by_id[cid_s].metric_path
        }
        sup_vals = [val_s for _, val_s in arith_dbm_suppressed]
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
                {"value": sv, "reason": "禁止输出 dBm 绝对功率的算术平均值（违反线性功率均值物理口径）"}
            )
            sv_tok = f"{sv:g}"
            summary_points = [
                sp for sp in summary_points if not re.search(rf"(?<![0-9.]){re.escape(sv_tok)}(?![0-9.])", str(sp or ""))
            ]

    # 同步清洗/补充后的 auto_derived_deltas 回 state['assembled_context']，确保导出账本 100% 同源
    if isinstance(state, dict) and isinstance(state.get("assembled_context"), dict) and auto_derived_deltas:
        state["assembled_context"]["auto_derived_deltas"] = list(auto_derived_deltas)

    # V-76 Breakpoint 5: 单源聚合且匿名化的小样本边界（绝不泄露被排除实体字面 ID）
    boundaries.extend(
        _build_aggregated_small_sample_boundaries(
            claims,
            excluded_low_sample_groups=cohort_excluded_groups,
        )
    )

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
            udt_cdt_crosscheck=resolve_udt_cdt_crosscheck_from_state(state),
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

    def _verify_text(text_in: str, *, target_field: Literal["report_markdown", "chat_summary"]) -> dict[str, Any]:
        return verify_natural_report_dual_ledger(
            text_in,
            claims,
            queried_entities=queried_entities,
            auto_derived_deltas=auto_derived_deltas,
            forbidden_tainted_values=forbidden_tainted_values,
            boundary_mode=boundary_mode,
            mounted_sources=mounted_sources,
            domain_fact_texts=active_facts,
            question=question,
            target_field=target_field,
        )

    def _try_surgical_degradation(
        draft_md: str,
        initial_diags: list[dict[str, Any]],
        initial_offending: list[str] | None = None,
    ) -> tuple[str | None, str | None, bool]:
        """v7.6：最多 2 遍单句手术刀降级 + 强制 Verifier 3.0 复核；仅在正文过审后再追加洁净核验指标附表。"""
        cur_md = str(draft_md or "").strip()
        cur_diags = list(initial_diags or [])
        cur_off = list(initial_offending or [])
        if not cur_md or not cur_diags:
            return None, None, False
        for _ in range(2):
            surg_md, meta = apply_surgical_sentence_degradation(
                cur_md,
                cur_diags,
                claims,
                offending_sentences=cur_off,
                append_metrics_table=False,
            )
            if not meta.get("applied"):
                return None, None, False
            recheck = _verify_text(surg_md, target_field="report_markdown")
            if bool(recheck["is_valid"]):
                rendered_s = _strip_raw_pseudo_unit(str(recheck.get("rendered_text") or surg_md))
                if claims and "### 核验指标参考表" not in surg_md:
                    appendix = _build_compact_verified_metrics_appendix(claims, max_rows=12)
                    if appendix:
                        with_app = f"{surg_md}\n\n{appendix}"
                        app_chk = _verify_text(with_app, target_field="report_markdown")
                        if bool(app_chk["is_valid"]):
                            return with_app, _strip_raw_pseudo_unit(str(app_chk.get("rendered_text") or with_app)), True
                return surg_md, rendered_s, True
            cur_md = surg_md
            cur_diags = list(recheck.get("diagnostics") or [])
            cur_off = list(recheck.get("offending_sentences") or [])
        return None, None, False

    def _verify_or_trim_chat_summary(raw_cs: str | None) -> tuple[str | None, str | None, bool, list[dict[str, Any]]]:
        if not isinstance(raw_cs, str) or len(raw_cs.strip()) < 8:
            return None, None, False, []
        cleaned_cs = _strip_raw_pseudo_unit(
            sanitize_chat_summary_text(_redact_internal_time_coords(_redact_local_paths(raw_cs)))
        )
        cs_diag = _verify_text(cleaned_cs, target_field="chat_summary")
        cs_rendered_len = len(str(cs_diag.get("rendered_text") or ""))
        if bool(cs_diag["is_valid"]) and cs_rendered_len > 450:
            trimmed_cs = _trim_verified_chat_summary(str(cs_diag.get("rendered_text") or cleaned_cs), max_chars=420)
            if len(trimmed_cs) >= 8:
                trim_diag = _verify_text(trimmed_cs, target_field="chat_summary")
                if bool(trim_diag["is_valid"]) and len(str(trim_diag.get("rendered_text") or "")) <= 450:
                    cleaned_cs = trimmed_cs
                    cs_diag = trim_diag
                    cs_rendered_len = len(str(cs_diag.get("rendered_text") or ""))
        cs_ok = bool(cs_diag["is_valid"]) and cs_rendered_len <= 450
        diags_out: list[dict[str, Any]] = []
        if not cs_diag["is_valid"]:
            diags_out.extend(cs_diag.get("diagnostics") or [])
        elif cs_rendered_len > 450:
            diags_out.append(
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
        if cs_ok:
            return cleaned_cs, _strip_raw_pseudo_unit(str(cs_diag.get("rendered_text") or cleaned_cs)), True, []
        return cleaned_cs, None, False, diags_out

    def _build_verified_fallback_report(fb_reason: str | None, *, keep_stop_reason: bool = False) -> FinalReport:
        fb_output_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"] = (
            "PARTIAL_BUDGET"
            if is_frozen
            else (
                "FACT_ONLY_NEED_EXPERT"
                if (not claims or not keep_stop_reason or stop_reason in ("GATE_REJECTED", "OUT_OF_SCOPE_HONEST_REFUSAL"))
                else "CONCLUSIVE"
            )
        )
        eff_stop = (
            stop_reason
            if keep_stop_reason
            else ("VERIFIER_FALLBACK_DETERMINISTIC_TABLE" if stop_reason == "GOALS_VERIFIED" else stop_reason)
        )
        return build_universal_deterministic_fallback_report(
            analysis_id=analysis_id,
            question=question,
            claims=claims,
            claim_registry=registry,
            premise_verdicts=validated_verdicts,
            boundaries=boundaries,
            next_mining_leads=leads,
            artifacts=art_refs,
            stop_reason=eff_stop,
            output_mode=fb_output_mode,
            fallback_reason=fb_reason,
            summary_points=summary_points,
            is_no_significant_mutation=bool(mut_signals.get("has_no_significant_mutation")),
        )

    best_report_tpl: str | None = None
    best_report_rendered: str | None = None
    best_chat_tpl: str | None = None
    best_chat_rendered: str | None = None
    prev_draft_report: str | None = None
    prev_draft_chat: str | None = None
    prev_diagnostics: list[dict[str, Any]] = []
    prev_offending_sentences: list[str] = []
    fallback_reason: str | None = None
    repair_attempts_used = 0
    synth_llm_calls_used = 0
    direct_finalize_used = False
    surgical_degradation_used = False
    prioritized_claims = _prioritize_claims_for_display(claims)

    # =========================================================================
    # v7.2 OPT-04 / Gate B: 1-Pass Direct Finalize (0-LLM 主路径)
    # 当 Investigator 通过 propose_conclusion 提交了 draft_report_markdown 或四段因果骨架时，
    # 先执行确定性内部时间坐标脱敏再进 Verifier 3.0；系统 boundaries 留待核验后渲染，严禁核验前注入正文！
    # =========================================================================
    has_direct_draft = bool(proposal_draft.get("has_direct_draft"))
    if has_direct_draft and claims:
        raw_direct_md = str(proposal_draft.get("draft_report_markdown") or "").strip()
        if len(raw_direct_md) < 10:
            raw_direct_md = render_structured_causal_proposal_markdown(
                proposal_draft,
                boundaries=None,
                summary_points=summary_points,
            )
        direct_md_clean = _strip_raw_pseudo_unit(
            _normalize_direct_answer_headings(_redact_internal_time_coords(_redact_local_paths(raw_direct_md)))
        )
        direct_diag = _verify_text(direct_md_clean, target_field="report_markdown")
        if bool(direct_diag["is_valid"]):
            best_report_tpl = direct_md_clean
            best_report_rendered = _strip_raw_pseudo_unit(str(direct_diag.get("rendered_text") or direct_md_clean))
            direct_finalize_used = True
            # 0-LLM 处理 draft_chat_summary（或由已过审正文确定性提炼）
            raw_direct_cs = str(proposal_draft.get("draft_chat_summary") or "").strip()
            cs_tpl_d, cs_ren_d, cs_ok_d, _ = _verify_or_trim_chat_summary(raw_direct_cs)
            if cs_ok_d and cs_ren_d:
                best_chat_tpl = cs_tpl_d
                best_chat_rendered = cs_ren_d
        else:
            # 草案未通过 Verifier -> 种子化进入轻量定点微修（若在线）或单句手术刀降级（若离线/微修后仍余 1-2 违规句）
            prev_draft_report = direct_md_clean
            prev_draft_chat = str(proposal_draft.get("draft_chat_summary") or "").strip() or None
            prev_diagnostics = list(direct_diag.get("diagnostics") or [])
            prev_offending_sentences = list(direct_diag.get("offending_sentences") or [])
            fallback_reason = "Investigator 直出草稿未通过双账本真值核验。"

    # 离线 / 无指标硬熔断兜底（仅当无直出草稿或无可用量化指标时直接返回确定性保底表）
    if best_report_tpl is None and (not claims or (not llm_live and not prev_draft_report)):
        _sync_synth_telemetry(
            repair_attempts=repair_attempts_used,
            synth_llm_calls=synth_llm_calls_used,
            direct_finalize=direct_finalize_used,
            surgical_applied=surgical_degradation_used,
        )
        return _build_verified_fallback_report(
            None if claims else "当前无可用量化核验指标，已切换确定性汇总保底。",
            keep_stop_reason=True,
        )

    # 在线合成 / 轻量定点微修环：
    # - 若已有 Investigator 草案但未过审：仅执行 targeted repair（attempt=1..max_repairs，绝不重头全写！）
    # - 若为快捷通道/旧轨 mock（无直出草案）：执行 attempt=0..max_repairs
    if best_report_tpl is None and llm_live:
        start_attempt = 1 if (prev_draft_report is not None and prev_diagnostics) else 0
        for attempt in range(start_attempt, max_repairs + 1):
            if attempt > 0:
                repair_attempts_used = attempt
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
                )

            synth_llm_calls_used += 1
            llm_res, err_reason = _invoke_v70_synth_llm(
                llm_client, system_prompt=sys_prompt, payload=payload
            )
            if llm_res is None:
                fallback_reason = err_reason or "llm_synthesis_failed"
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
                    prev_offending_sentences = []
                    continue
                break

            # 先执行标题规范化、内部时间坐标/本地路径脱敏与伪单位清洗，再送入 Verifier 3.0 核验
            cand_rep_clean = _strip_raw_pseudo_unit(
                _normalize_direct_answer_headings(_redact_internal_time_coords(_redact_local_paths(cand_rep.strip())))
            )

            rep_diag = _verify_text(cand_rep_clean, target_field="report_markdown")
            rep_ok = bool(rep_diag["is_valid"])
            all_diags: list[dict[str, Any]] = []
            if not rep_ok:
                all_diags.extend(rep_diag.get("diagnostics") or [])

            cs_provided = isinstance(cand_cs, str) and len(cand_cs.strip()) >= 8
            cs_ok = True
            cleaned_cs: str | None = None
            if cs_provided and cand_cs is not None:
                cs_tpl_c, cs_ren_c, cs_ok, cs_diags = _verify_or_trim_chat_summary(cand_cs)
                cleaned_cs = cs_tpl_c
                if cs_diags:
                    all_diags.extend(cs_diags)
                if cs_ok and cs_ren_c:
                    best_chat_tpl = cs_tpl_c
                    best_chat_rendered = cs_ren_c

            if rep_ok:
                best_report_tpl = cand_rep_clean
                best_report_rendered = _strip_raw_pseudo_unit(str(rep_diag.get("rendered_text") or cand_rep_clean))

            # 当主报告已 100% 通过 Verifier 3.0 而仅 chat_summary 未通过时，0-LLM 本地提炼并复核
            if rep_ok and cs_provided and not cs_ok and best_report_rendered:
                local_derived_cs = _derive_natural_chat_summary_from_report(best_report_rendered, max_chars=410)
                if local_derived_cs and len(local_derived_cs.strip()) >= 8:
                    l_tpl, l_ren, l_ok, _ = _verify_or_trim_chat_summary(local_derived_cs)
                    if l_ok and l_ren:
                        best_chat_tpl = l_tpl
                        best_chat_rendered = l_ren
                        cs_ok = True

            if rep_ok and (not cs_provided or cs_ok):
                fallback_reason = None
                break

            prev_draft_report = cand_rep_clean
            prev_draft_chat = cleaned_cs
            prev_diagnostics = all_diags
            prev_offending_sentences = list(rep_diag.get("offending_sentences") or [])
            fallback_reason = "自由文本未通过双账本真值核验，微修耗尽后已自动切换纯中文引擎真值表保底。"

    # =========================================================================
    # v7.2 OPT-05: 单句手术刀降级（绝不因 1-2 个违规句将整篇专家因果分析砸成 5 列机械表！）
    # =========================================================================
    if best_report_tpl is None and prev_draft_report and prev_diagnostics:
        surg_tpl, surg_ren, surg_ok = _try_surgical_degradation(
            prev_draft_report,
            prev_diagnostics,
            prev_offending_sentences,
        )
        if surg_ok and surg_tpl and surg_ren:
            best_report_tpl = surg_tpl
            best_report_rendered = surg_ren
            surgical_degradation_used = True
            fallback_reason = None

    _sync_synth_telemetry(
        repair_attempts=repair_attempts_used,
        synth_llm_calls=synth_llm_calls_used,
        direct_finalize=direct_finalize_used,
        surgical_applied=surgical_degradation_used,
    )

    # 仅在 LLM 离线 / 空响应 / 全篇无任何可保留合规正文时触发纯中文 5 列确定性保底表
    if best_report_tpl is None:
        return _build_verified_fallback_report(
            fallback_reason or "自由文本未通过双账本真值核验，已自动切换纯中文引擎真值表保底。"
        )

    rendered_ans = _strip_raw_pseudo_unit(
        _normalize_direct_answer_headings(_redact_local_paths(best_report_rendered or best_report_tpl))
    )
    ans_post_mutated = False
    if report_banner:
        rendered_ans = _prepend_anti_sycophancy_banner(rendered_ans, report_banner, is_chat=False)
        ans_post_mutated = True

    # 后置横幅注入后强制复核，确保最终交付正文 100% 经 Verifier 3.0 校验
    if ans_post_mutated:
        post_ans_diag = _verify_text(rendered_ans, target_field="report_markdown")
        if not bool(post_ans_diag["is_valid"]):
            return _build_verified_fallback_report(
                "后置文本净化复核未通过，已自动切换纯中文引擎真值表保底。"
            )

    if best_chat_rendered and best_chat_rendered.strip():
        rendered_chat = _strip_raw_pseudo_unit(sanitize_chat_summary_text(_redact_local_paths(best_chat_rendered)))
        if chat_banner:
            rendered_chat = _prepend_anti_sycophancy_banner(rendered_chat, chat_banner, is_chat=True)
            post_chat_diag = _verify_text(rendered_chat, target_field="chat_summary")
            if not bool(post_chat_diag["is_valid"]):
                rendered_chat = _strip_raw_pseudo_unit(
                    _build_deterministic_compact_chat_summary(
                        claims=claims,
                        boundaries=boundaries,
                        chat_banner=chat_banner,
                    )
                )
    else:
        # 主报告已 100% 通过 Verifier 3.0：优先从主报告提炼自然中文摘要（0-LLM）
        derived_chat_raw = _derive_natural_chat_summary_from_report(rendered_ans, max_chars=410)
        derived_chat = ""
        derived_ok = False
        if derived_chat_raw:
            derived_chat = _strip_raw_pseudo_unit(sanitize_chat_summary_text(_redact_local_paths(derived_chat_raw)))
            if chat_banner:
                derived_chat = _prepend_anti_sycophancy_banner(derived_chat, chat_banner, is_chat=True)
            d_diag = _verify_text(derived_chat, target_field="chat_summary")
            derived_ok = bool(d_diag["is_valid"])
        if derived_ok and derived_chat:
            rendered_chat = derived_chat
        else:
            rendered_chat = _strip_raw_pseudo_unit(
                _build_deterministic_compact_chat_summary(
                    claims=claims,
                    boundaries=boundaries,
                    chat_banner=chat_banner,
                )
            )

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
    rendered_md = _strip_raw_pseudo_unit(
        _redact_internal_time_coords(_redact_local_paths(render_final_report_markdown(report, art_refs)))
    )
    report.rendered_markdown = rendered_md
    return report
