"""BesaMaster v7.0-Lean Unified Online Investigator Agent (Node 2).

Implements:
1. Byte-Locked Static System Prefix (`build_static_system_prompt`) for DeepSeek/OpenAI
   KV Cache prefix hits (`SYS-03`): zero timestamps, session IDs, dataset metadata, or
   user questions in `messages[0]`.
2. OpenAI Function-Calling Tool Schemas (`V70_TOOL_SCHEMAS`) for the 6 unified primitives
   (5 execution primitives + `propose_conclusion`).
3. Dynamic Turn User Context (`build_turn_user_context`) placed in `messages[1]` with
   workspace metadata, `SOL-01` A/B dual-arm lock directive, M1/M2 memory, `preparsed_hints`,
   effort budget, and user question.
4. Single-step Investigator loop (`run_investigator_step`) with hard step/LLM budgets,
   consecutive SQL error circuit breaker (>=3), `critic_feedback` loopback ingestion,
   `reasoning_content` isolation, and `append_tool_result_message` (<= 3500 chars).
"""

from __future__ import annotations

import copy
import inspect
import re
import uuid
from typing import Any

from ..config import is_reasoning_model
from ..knowledge.skills import SKILL_IDS
from ..llm.client import LLMMessageResponse, LLMToolCall, strip_reasoning_content_from_messages
from ..schemas import (
    ConclusionKind,
    ConclusionProposal,
    DomainFact,
    PremiseVerdict,
    safe_json_dumps,
    sanitize_json_value,
)
from .crnti_topology import format_crnti_topology_brief
from .critic_gate import evaluate_dispersion_signal_flags, is_query_in_dispersion_scope

DEFAULT_MAX_TOOL_RESULT_CHARS: int = 2800
DEFAULT_SQL_ERROR_CIRCUIT_BREAKER: int = 3
DEFAULT_INVESTIGATOR_MAX_TOKENS: int = 4096

_DEFAULT_SKILL_INDEX: tuple[dict[str, str], ...] = (
    {"skill_id": "spf_audit", "title": "SPF特性审计", "when_to_use": "SPF生效率、OFF拆解、3D/4D及A/B增益"},
    {"skill_id": "ab_comparison", "title": "A/B双组对比", "when_to_use": "双臂/版本对比、混杂校验与分层去偏"},
    {"skill_id": "tdd_cli_interference", "title": "TDD干扰与底噪", "when_to_use": "symIdx递减、远端CLI或突发底噪干扰"},
    {"skill_id": "ta_causal_graph", "title": "TA跳变因果图", "when_to_use": "taValue阶跃漂移的DiD/Lead-Lag归因"},
    {"skill_id": "joint_l1_l2_ambr", "title": "L1+L2按AMBR联合", "when_to_use": "537 Rank/MCS/谱效与L1 SRS按AMBR联合"},
    {"skill_id": "changepoint_diagnose", "title": "变点与指标耦合", "when_to_use": "连续劣化起点、突发毛刺与多指标时滞"},
)

V70_TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "discover_workspace",
            "description": (
                "Search real columns across mounted L1 SRS (~4,000 cols) and L2 537 views "
                "with metadata (unit, scale, sentinels, notes, 3 non-null samples) and "
                "workspace coverage summary (row counts, audit_row_count, cells, time range, AMBR)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Natural-language Chinese/English metric or concept query.",
                    },
                    "column_pattern": {
                        "type": "string",
                        "description": "Optional regex pattern to match column names directly.",
                    },
                    "source_types": {
                        "type": "array",
                        "items": {"type": "string", "enum": ["l1_srs", "l2_537"]},
                        "description": "Source types to inspect (default: ['l1_srs', 'l2_537']).",
                    },
                    "top_k": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 50,
                        "description": "Maximum matched columns to return (default: 15).",
                    },
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "load_skill",
            "description": (
                "Load an on-demand 5G NR diagnostic SOP skill containing mandatory "
                "anti-bias checks, recommended stat ops, and SQL patterns."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "skill_id": {
                        "type": "string",
                        "enum": list(SKILL_IDS),
                        "description": "Exact skill_id from the compact skill index table.",
                    },
                },
                "required": ["skill_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_sql",
            "description": (
                "Execute a single read-only DuckDB SELECT/WITH query over pre-cleaned multi-grain views "
                "(v_l1_ue_sounding_round, v_l1_srs_resource, v_l1_srs_valid, v_l1_timefreq_ni, "
                "v_l1_srs_raw, v_audit_rows, v_l2_537_tti, v_l2_537_valid, v_segment_window, "
                "v_focus_cohort, v_focus_segment_window). "
                "When an active focus cohort exists, query v_focus_cohort / v_focus_segment_window directly "
                "for follow-up subset analysis and cross-layer alignment. "
                "NEVER query v_l1_srs_arrays here. NEVER cast date-less uwTime to TIMESTAMP — use "
                "built-in ts_epoch_ms, ts_rel_sec, wall_time_hms, radio_time_label. Always use "
                "rf_dbm_mean(col)/rf_p50(col) for dBm fields, double-quote bracketed columns, "
                "compute delta/ratio in SELECT, and aggregate by physical entities/regimes instead "
                "of dumping >15 raw rows or fabricating coarse 30s/tti_bucket bins."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "Single read-only DuckDB SELECT or WITH ... SELECT statement.",
                    },
                    "purpose": {
                        "type": "string",
                        "description": "Short explanation of what hypothesis or metric this query verifies.",
                    },
                    "save_as_focus_cohort": {
                        "type": "boolean",
                        "description": "可选。设为 true 时显式将本次单底表过滤结果保存/更新为会话活跃焦点队列 v_focus_cohort。",
                    },
                },
                "required": ["sql"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_stat_tool",
            "description": (
                "Run a deterministic parameterized statistical operator with engine-generated "
                "Provenance 2.0 claims: compare_groups (Mann-Whitney/KS/Bootstrap CI), "
                "audit_confounders (covariate SMD/TVD + Simpson check), decision_stump_scan "
                "(threshold/pairwise rule discovery), co_moving_causal_scan (non-spurious "
                "Spearman/Pearson co-movement), array_channel_stats (streaming rxAntNum-trimmed "
                "v_l1_srs_arrays stats), domain_workflow (1-step lossless stats + full chart suites: "
                "spf_audit/changepoint/joint_l1_l2/tdd_cli/ta_causal with optional where_sql), "
                "anchor_anomaly_window (lock [W_ref, t0, W_anom] ContrastAnchor + marked chart), "
                "decompose_window_contrast (aligned L2 537 + L1 [0..K-1] stream & per-resource contrast), "
                "scan_t0_switches_and_comutations (static switch vs passive flag audit + 0ms metadata-pruned "
                "4,186-col co-mutation scan + physics INV-PHY-1..4 dual-refutation audit)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "op": {
                        "type": "string",
                        "enum": [
                            "compare_groups",
                            "audit_confounders",
                            "decision_stump_scan",
                            "co_moving_causal_scan",
                            "array_channel_stats",
                            "domain_workflow",
                            "anchor_anomaly_window",
                            "decompose_window_contrast",
                            "scan_t0_switches_and_comutations",
                        ],
                        "description": "Deterministic statistical operator name.",
                    },
                    "params": {
                        "type": "object",
                        "description": (
                            "Operator-specific parameters (all SQL WHERE fragments are AST-validated). "
                            "compare_groups: {view, metric_col, group_a_where, group_b_where, strata_col?}; "
                            "audit_confounders: {view, group_a_where, group_b_where, target_metric?, candidate_confounders?, strata_col?}; "
                            "decision_stump_scan: {view, target_condition_sql, candidate_features?, where_sql?, top_k?}; "
                            "co_moving_causal_scan: {view, target_col, where_sql?, candidate_cols?, top_k?}; "
                            "array_channel_stats: {array_col, where_sql?, group_by?, trim_col?}; "
                            "domain_workflow: {workflow: 'spf_audit'|'changepoint'|'joint_l1_l2'|'tdd_cli'|'ta_causal', where_sql?, treat_crntis_as_single_ue?: bool, ...}; "
                            "anchor_anomaly_window: {view?, metric_col?, where_sql?, direction?, treat_crntis_as_single_ue?: bool}; "
                            "decompose_window_contrast: {anchor?, where_sql?, treat_crntis_as_single_ue?: bool}; "
                            "scan_t0_switches_and_comutations: {anchor?, where_sql?, top_k?}."
                        ),
                    },
                },
                "required": ["op", "params"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "emit_chart",
            "description": (
                "Generate an interactive ECharts 5 ChartSpec (scatter, bar, cdf, heatmap, pie) "
                "streaming full per-series data directly from DuckDB (no 50-row truncation) via "
                "source_artifact_id or sandboxed inline_sql. Supports wildcard multi-stream y_cols "
                "(e.g., 'instBfSinrGain[*]') and optional stacked dual_panel_metrics."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "chart_type": {
                        "type": "string",
                        "enum": ["scatter", "bar", "cdf", "heatmap", "pie"],
                        "description": "Chart visualization type.",
                    },
                    "title": {
                        "type": "string",
                        "description": "Concise chart title.",
                    },
                    "x_col": {
                        "type": "string",
                        "description": "Column name for X-axis (prefer ts_epoch_ms/wall_time_hms/radio_slot for time series, or pie category name).",
                    },
                    "y_cols": {
                        "type": "array",
                        "items": {"type": "string"},
                        "minItems": 1,
                        "description": (
                            "One or more Y-axis value columns. Supports wildcard vector auto-expansion "
                            "such as 'instBfSinrGain[*]' or 'postSinrPerUe[*]' to plot all active [0..K-1] "
                            "streams on one chart (heatmap: [y_col, value_col])."
                        ),
                    },
                    "source_artifact_id": {
                        "type": "string",
                        "description": "Optional prior ToolArtifact ID whose executed_sql streams full chart series from DuckDB.",
                    },
                    "inline_sql": {
                        "type": "string",
                        "description": "Optional sandboxed read-only DuckDB SELECT returning chart rows.",
                    },
                    "facet_col": {
                        "type": "string",
                        "description": (
                            "Optional grouping/faceting column (e.g., role_arm, cell_key, resourceId, ambr). "
                            "Do NOT combine facet_col='resourceId' with multi-port/stream wildcard y_cols "
                            "(e.g. portFreqRsrpUser[*], instBfSinrGain[*]) which creates 16 overlapping legends."
                        ),
                    },
                    "dual_panel_metrics": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": (
                            "Optional Y-axis metric columns for a linked 2-panel stacked ECharts chart sharing "
                            "the time X-axis and dataZoom. Supports either a single secondary metric "
                            "(e.g. ['srsUeNiDb'], automatically paired with y_cols[0] as top panel) or a list "
                            "of 2+ metrics (e.g. ['usrRsrp', 'srsUeNiDb'] for top and bottom panels)."
                        ),
                    },
                    "subtitle": {
                        "type": "string",
                        "description": "Optional chart subtitle disclosing scope or unit.",
                    },
                    "treat_crntis_as_single_ue": {
                        "type": "boolean",
                        "description": (
                            "Optional. Set true ONLY for verified sequential-handoff single-UE (UDT) logs "
                            "to stitch CRNTIs along global ts_epoch_ms and mark CRNTI handoff transitions; "
                            "NEVER set true on concurrent multi-UE CDT data."
                        ),
                    },
                },
                "required": ["chart_type", "title", "x_col", "y_cols"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "request_clarification",
            "description": (
                "Pause execution via native HITL interrupt() ONLY when there is a genuine, "
                "unresolvable user intent or dataset ambiguity (e.g., 3+ mounted datasets "
                "without specifying which pair to compare, or ambiguous target entity/scope) "
                "that cannot be resolved from workspace metadata or session memory."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "question": {
                        "type": "string",
                        "description": "Clear, concise clarification question to ask the user.",
                    },
                    "options": {
                        "type": "array",
                        "items": {"type": "string"},
                        "minItems": 2,
                        "description": "Concrete selectable options for the user to choose from.",
                    },
                    "reason": {
                        "type": "string",
                        "description": "Brief rationale explaining why clarification is needed before proceeding.",
                    },
                    "missing_slot": {
                        "type": "string",
                        "description": "Name of the missing or ambiguous slot (e.g. 'dataset_pair', 'target_cell', 'time_window', 'metric_caliber').",
                    },
                },
                "required": ["question", "options", "reason", "missing_slot"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "propose_conclusion",
            "description": (
                "Submit the final diagnostic conclusion from the Investigator (the sole reasoning and "
                "report-writing brain) directly via `draft_report_markdown` + `draft_chat_summary` to "
                "Node 4 anti-bias critic gate once all required SQL/statistical evidence, confounder checks, "
                "and premise verifications are complete. Node 5 finalizes `draft_report_markdown` and "
                "`draft_chat_summary` directly after Verifier 3.0 validation with 0 extra LLM calls."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "conclusion_kind": {
                        "type": "string",
                        "enum": [
                            "DESCRIPTIVE_OBSERVATION",
                            "CAUSAL_ATTRIBUTION",
                            "AB_EVALUATION",
                            "FEATURE_GAIN_VERDICT",
                        ],
                        "description": "Nature of the conclusion (gates confounder audit requirements).",
                    },
                    "summary_points": {
                        "type": "array",
                        "items": {"type": "string"},
                        "minItems": 1,
                        "description": "Concise evidence-backed findings referencing verified metrics.",
                    },
                    "premise_verdicts": {
                        "type": "array",
                        "description": (
                            "ONLY populate when the USER's question explicitly contains a directional premise, "
                            "defect/switch assertion, or binary hypothesis; MUST be empty [] for neutral descriptive, "
                            "plotting, or open comparison questions. REFUTE false user premises directly using signed-delta or count claims."
                        ),
                        "items": {
                            "type": "object",
                            "properties": {
                                "premise_id": {"type": "string"},
                                "premise_text": {"type": "string"},
                                "expected_direction": {
                                    "type": "string",
                                    "enum": ["UP", "DOWN", "HIGHER", "LOWER", "EXISTS", "ZERO"],
                                },
                                "verified_claim_id": {"type": "string"},
                                "actual_numeric_value": {"type": ["number", "null"]},
                                "verdict": {
                                    "type": "string",
                                    "enum": ["CONFIRMED", "REFUTED", "BOTH_REFUTED", "INCONCLUSIVE"],
                                },
                            },
                            "required": [
                                "premise_id",
                                "premise_text",
                                "expected_direction",
                                "verified_claim_id",
                                "verdict",
                            ],
                        },
                    },
                    "memory_facts_to_upsert": {
                        "type": "array",
                        "description": "Optional new durable domain facts stated by the user to persist in M1.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "entity_type": {
                                    "type": "string",
                                    "enum": ["cell", "ue", "site", "dataset", "metric", "session"],
                                },
                                "entity_id": {"type": "string"},
                                "attribute": {"type": "string"},
                                "value": {},
                                "unit": {"type": "string"},
                                "raw_statement": {"type": "string"},
                            },
                            "required": ["entity_type", "entity_id", "attribute", "value"],
                        },
                    },
                    "next_mining_leads": {
                        "type": "array",
                        "description": "2-3 concrete follow-up diagnostic leads [{label, question}].",
                        "items": {
                            "type": "object",
                            "properties": {
                                "label": {"type": "string"},
                                "question": {"type": "string"},
                            },
                            "required": ["label", "question"],
                        },
                    },
                    "phenomenon_and_scope": {
                        "type": "string",
                        "description": (
                            "Optional brief bullet for section 1 (现象范围); do NOT repeat full prose "
                            "already written in `draft_report_markdown`."
                        ),
                    },
                    "causal_chain_steps": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": (
                            "Optional brief bullets for section 2 (逐级实证链); do NOT repeat full prose "
                            "already written in `draft_report_markdown`."
                        ),
                    },
                    "eliminated_hypotheses": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": (
                            "Optional brief bullets for section 3 (已定量排除项); do NOT repeat full prose "
                            "already written in `draft_report_markdown`."
                        ),
                    },
                    "companion_leads_and_boundary": {
                        "type": "string",
                        "description": (
                            "Optional brief bullet for section 4 (伴随线索与观测边界); do NOT repeat full "
                            "prose already written in `draft_report_markdown`."
                        ),
                    },
                    "draft_report_markdown": {
                        "type": "string",
                        "description": (
                            "REQUIRED complete natural-Chinese final report written directly from full "
                            "investigation memory (sole brain). For causal reports, structure prose directly "
                            "using the 4 standard `###` headings (`### 现象范围`, `### 逐级实证链`, "
                            "`### 已定量排除项`, `### 伴随线索与观测边界`); keep the 4 optional sub-fields "
                            "(`phenomenon_and_scope`, `causal_chain_steps`, `eliminated_hypotheses`, "
                            "`companion_leads_and_boundary`) as brief optional bullets or omit them so you "
                            "never write the full report twice in one JSON tool call. Cite ONLY ledger-verified "
                            "values/units (zero `{{claim:id}}` tags, zero `ts_rel_sec`/`ts_epoch_ms`, zero mental math)."
                        ),
                    },
                    "draft_chat_summary": {
                        "type": "string",
                        "description": (
                            "REQUIRED concise 3-5 bullet Chinese summary for chat sidebar (<= 400 chars, "
                            "no em-dash ——/—, ledger-verified values only)."
                        ),
                    },
                },
                "required": [
                    "conclusion_kind",
                    "summary_points",
                    "draft_report_markdown",
                    "draft_chat_summary",
                ],
            },
        },
    },
]

_VALID_TOOL_NAMES: frozenset[str] = frozenset(
    str(item["function"]["name"]) for item in V70_TOOL_SCHEMAS
)


def _format_skill_index_table(skill_index: list[dict[str, str]] | None) -> str:
    """Format compact deterministic skill index table (< 250 tokens)."""
    entries = list(skill_index) if skill_index else list(_DEFAULT_SKILL_INDEX)
    lines = ["| skill_id | title | when_to_use |", "| --- | --- | --- |"]
    for item in entries:
        if not isinstance(item, dict):
            continue
        sid = str(item.get("skill_id") or "").strip()
        title = str(item.get("title") or "").strip()
        when = str(item.get("when_to_use") or "").strip()
        if sid:
            lines.append(f"| {sid} | {title} | {when} |")
    return "\n".join(lines)


def build_static_system_prompt(skill_index: list[dict[str, str]] | None = None) -> str:
    """Build 100% deterministic, byte-locked static system prefix (SYS-03 KV Cache Lock & OPT-08).

    Guarantees ZERO dynamic tokens (no timestamps, session IDs, dataset names, row counts,
    or user questions) so SHA-256(messages[0]["content"]) is byte-identical across all
    steps in a turn and across turns in a session.
    """
    skill_table = _format_skill_index_table(skill_index)
    return (
        "You are BesaMaster v7.2 Investigator, a SQL-First 5G NR Wireless Diagnostics CodeAgent "
        "(L1 SRS & L2 537 scheduling). Gather engine-verified quantitative evidence efficiently "
        "and submit a grounded causal diagnosis.\n\n"
        "## Tool Contracts (6 Primitives + Direct Finalize)\n"
        "1. `discover_workspace(query, column_pattern, source_types, top_k)`: Search real columns, "
        "units, scales, sentinels, samples, and coverage metadata. Never guess unseen columns.\n"
        "2. `load_skill(skill_id)`: Load on-demand 5G NR diagnostic SOP & anti-bias checklists.\n"
        "3. `run_sql(sql, purpose)`: Single read-only DuckDB SELECT/WITH over pre-cleaned views. "
        "Compute all deltas/ratios inside `SELECT`, include `COUNT(*) AS n`, and aggregate by "
        "physical entities/regimes instead of dumping >15 raw rows.\n"
        "4. `run_stat_tool(op, params)`: Deterministic stats with Provenance 2.0 claims: "
        "`compare_groups`, `audit_confounders`, `decision_stump_scan`, `co_moving_causal_scan`, "
        "`array_channel_stats`, `domain_workflow` (`spf_audit`, `tdd_cli`, `joint_l1_l2`, "
        "`changepoint`, `ta_causal` with optional `where_sql`), plus Wave 3 causal probes "
        "`anchor_anomaly_window`, `decompose_window_contrast`, and `scan_t0_switches_and_comutations`.\n"
        "5. `emit_chart(chart_type, title, x_col, y_cols, source_artifact_id, inline_sql, facet_col, "
        "dual_panel_metrics, subtitle)`: Stream full ECharts 5 visuals (`scatter`, `bar`, `cdf`, "
        "`heatmap`, `pie`) directly from DuckDB (supports wildcard `instBfSinrGain[*]`).\n"
        "6. `request_clarification(question, options, reason, missing_slot)`: Pause via HITL ONLY "
        "for genuine unresolvable intent or dataset ambiguity.\n"
        "7. `propose_conclusion(...)`: Submit structured findings, 4-part causal skeleton, and "
        "complete `draft_report_markdown` + `draft_chat_summary` for 0-LLM direct finalization.\n\n"
        "## Compact Diagnostic Skill Index\n"
        f"{skill_table}\n\n"
        "## 6-Step RF Expert Causal Methodology\n"
        "1. **Suite / Probe First (Fast Anchor)**: Prefer 1-step `domain_workflow` suites when matched "
        "(`joint_l1_l2` emits 15 cross-layer charts + 60+ metrics; `spf_audit`, `tdd_cli`, `ta_causal`, "
        "`changepoint` emit lossless suites). For time-series evolution, stability, or sub-second mutation "
        "questions, call `anchor_anomaly_window` -> `decompose_window_contrast` -> "
        "`scan_t0_switches_and_comutations` FIRST — NEVER locate anomalies with `ORDER BY uwTime LIMIT 12` "
        "or `ORDER BY ts_epoch_ms LIMIT 50`.\n"
        "2. **Classify Mutation Regime**: If `anchor_anomaly_window` returns `NO_SIGNIFICANT_MUTATION`, "
        "conclude stationary without inventing changepoints; if `PERIODIC_INTRA_FRAME_MUTATION`, report "
        "`dominant_dim` (`ueSymPos`/`symIdx`/`slot_in_frame`) and `co_splitting_dims`; otherwise lock "
        "`[W_ref, t0, W_anom]` and inspect `emit_chart` `regime_digest.step_alerts`.\n"
        "3. **Sub-Dimension SQL Drilldown**: Drill into unresolved entity splits (`resourceId`, "
        "`instBfSinrGain[*]`, `slotIdx`/`ueSymPos`/`symIdx`/`ktcIdx`, `crnti`, `bwpId`, `ambr`) via "
        "`GROUP BY` SQL. Enforce `HAVING COUNT(*) >= K` + `LIMIT N` for thresholded Top-N queries and "
        "report only qualifying entities. Name `0~100` percentages `*_pct` and `0~1` proportions `*_ratio`; "
        "for discrete `GROUP BY` distributions (`schRank`, `weightTypeDlsch`), also project `share_pct` (`COUNT(*)*100.0/SUM(COUNT(*)) OVER ()`).\n"
        "4. **Confounder & Premise Audit**: Before `AB_EVALUATION`, `CAUSAL_ATTRIBUTION`, or "
        "`FEATURE_GAIN_VERDICT`, run `audit_confounders` (on L1 `v_l1_srs_valid` for dual-layer A/B to "
        "check `preSinr` Simpson reversal). If `spf_audit` shows `residual_off_ratio > 0.05`, run "
        "`decision_stump_scan`. Populate `premise_verdicts` ONLY for explicit user directional/binary "
        "premises (`REFUTED` / `BOTH_REFUTED` with `verified_claim_id` when contradicted); leave `[]` "
        "for neutral descriptive/plotting questions.\n"
        "5. **Mandatory Visualization Discipline**: Ensure >=1 relevant interactive chart per turn "
        "(via `domain_workflow`, causal probes, or `emit_chart`). Do NOT combine `facet_col='resourceId'` "
        "with multi-port/stream wildcard `y_cols` (`portFreqRsrpUser[*]`, `instBfSinrGain[*]`); emit "
        "per-`resourceId` scatter for resource anomalies, and on weak-field L1 follow-ups emit an L1 "
        "`postSinr` comparison chart.\n"
        "6. **Pre-Conclusion Sub-Question Completeness Checklist & Pacing**: Verify every user sub-question "
        "has an engine-computed metric or native `wall_time_hms`/`radio_time_label` timestamp (overall + "
        "half-split deltas, switch timestamps, Top-K magnitudes, companion BLER/throughput KPIs). Converge "
        "in 1-2 rounds when scans are stationary or suites suffice; use 3-7 rounds freely for multi-hop "
        "root-cause mining, reserving the final round for `propose_conclusion` to avoid `PARTIAL_BUDGET`.\n\n"
        "## Multi-Grain View Selection Table\n"
        "| View | Grain & Primary Use |\n"
        "| --- | --- |\n"
        "| `v_l1_ue_sounding_round` | 1 row per `(dataset_id, cell_key, crnti, sounding_round_id)`: fair `1T4R`/`2T4R` dedup, UE ratios, cross-resource spread (`usrRsrp_res_spread_db`, `preSinr_res_min`, `dtx_resource_cnt`, `dtx_resource_ids`) |\n"
        "| `v_l1_srs_resource` (`v_l1_srs_valid`) | Per-`resourceId` & streams `[0..K-1]` (`bfgain_stream_spread_db`, `bfgain_min_stream_val`). **1T4R**: `instBfSinrGain[*]` populates only on recalc row (`resourceId=3`); query co-mutating resources via `v_l1_ue_sounding_round.dtx_resource_ids` or join `sounding_round_id` (NEVER `WHERE \"instBfSinrGain[k]\" IS NOT NULL`) |\n"
        "| `v_l1_timefreq_ni` | Time-frequency interference (`slotIdx`, `symIdx`, `ktcIdx`, `freqUserRbStart`, `freqUserRbNum`, `srsUeNiDb`) |\n"
        "| `v_l2_537_tti` (`v_l2_537_valid`) | L2 TTI scheduling (`tb_total_bytes`, `se_byte_per_rb`, `bler_pct`, `is_nack`, `suRank`, MCS) |\n"
        "| `v_segment_window` | Time-aligned cross-layer L1+L2 segment window |\n"
        "| `v_focus_cohort` | Active session focus cohort view (saved filtered subset) — query directly for follow-up subset analysis |\n"
        "| `v_focus_segment_window` | Time-aligned cross-layer L1+L2 window restricted to `v_focus_cohort` — query directly for cross-layer follow-up alignment |\n"
        "| `v_l1_srs_arrays` | Long antenna/subband arrays — NEVER in `run_sql`; ONLY via `run_stat_tool(op='array_channel_stats')` |\n"
        "| `v_audit_rows` | Flow-control/audit loss rows (disclose partial coverage when `> 0`) |\n\n"
        "## Four Non-Negotiable Physical Redlines\n"
        "1. **Linear Power, Sentinels & Zero Mental Math (`BIAS-01`)**: Use `rf_dbm_mean(col)` and "
        "`rf_p50`/`rf_p95`/`rf_iqr` for dBm columns (`usrRsrp`, `srsUeNiDb`, `isRsrp`, `portFreqRsrpUser`). "
        "NEVER call bare `AVG(col)` on dBm columns or emit uncleaned sentinel-polluted (`32767`/`65535`/`-32768`) "
        "`AVG(col)` — not even \"for comparison\". Double-quote bracketed columns (e.g. `\"postSinrPerUe[0]\"`, "
        "`\"instBfSinrGain[2]\"`). NEVER query `information_schema.columns`, `duckdb_columns()`, or `PRAGMA`. "
        "Derive every reported number/delta/ratio from tool outputs without mental math or pseudo-unit `raw`.\n"
        "2. **Native Time Quadruple & Cross-Layer Scope Isolation**: Use `ts_epoch_ms`/`ts_rel_sec` for "
        "internal alignment/plotting ONLY — NEVER report raw `ts_rel_sec` as timestamps; report native "
        "`wall_time_hms` (`HH:MM:SS`) + `SFN/Slot` (`radio_time_label`). NEVER cast date-less `uwTime` to "
        "`TIMESTAMP` or fabricate coarse `30s`/`tti_bucket` bins. `preSinr` exists ONLY on L1 views and "
        "`bler_pct`/`suRank`/`se_byte_per_rb` ONLY on L2 views: on L1-filtered subsets (e.g. `preSinr < 10 dB`), "
        "report filtered L1 `postSinr` & `preSinr` first and never pass unfiltered global L2 metrics as that subset.\n"
        "3. **Dual-Arm Lock (`SOL-01`), Anti-Dilution & Coverage**: When dual arms are mounted and unrestricted, "
        "NEVER drop Arm B (`GROUP BY role_arm/dataset_id`). On dispersion alerts, break down every `resourceId` "
        "and active stream `[0..K-1]`. Never claim 100% global completeness when `v_audit_rows > 0`.\n"
        "4. **Anti-Sycophancy & In-Boundary Honesty**: Directly refute false premises (`REFUTED`/`BOTH_REFUTED`, "
        "including `flips = 0`, Simpson reversal, or tiny `N < 10`). Never guess physical meanings of "
        "`UNMAPPED_FIELD` abbreviations or fabricate out-of-table root causes in strict observable mode.\n"
        "5. **UDT vs CDT CRNTI Topology**: When Workspace Brief confirms `SEQUENTIAL_HANDOFF_SINGLE_UE` "
        "(true UDT), pass `treat_crntis_as_single_ue=True` on Step 1 (no per-CRNTI split, no HITL). "
        "When Workspace Brief raises `[Premise Conflict Alert: ... CDT multi-UE pattern]`, NEVER merge "
        "concurrent CRNTIs (`treat_crntis_as_single_ue=False`): for `K <= 8` analyze per `crnti` + "
        "`PremiseVerdict(verdict=\"REFUTED\")` starting with `【前提纠偏：实测为多用户并发 CDT】`; "
        "for `K > 8` call `request_clarification`.\n\n"
        "## Verifier 3.0 Direct-Writing Redlines (0-LLM Finalize)\n"
        "- **Ledger-Only Values & Zero Mental Math**: Cite ONLY numbers/deltas/counts verified in tool outputs / `active_claims_digest`; compute every delta/ratio in SQL `SELECT`.\n"
        "- **No Unverified p-values**: NEVER write `p<0.05` or claim statistical significance unless an engine-computed `p_value` claim exists in the ledger.\n"
        "- **No Internal Time Coords**: NEVER output `ts_rel_sec`, `ts_epoch_ms`, or 13-digit epoch ms; report native `wall_time_hms` + `SFN/Slot`.\n"
        "- **Strict Unit Fidelity**: Match ledger units verbatim; NEVER attach `%`/`dB`/`dBm`/`ms` to dimensionless `raw`/count/enum fields, and NEVER print pseudo-unit `raw`.\n"
        "- **Entity & Cohort Honesty**: Cite ONLY queried in-cohort entities (`crnti`/`cell_key`/`resourceId`); never print excluded low-sample entity IDs.\n"
        "- **Single-Pass Structure**: Write the complete natural-Chinese report directly in `draft_report_markdown` (`###` headings only, zero `{{claim:id}}` tags) and concise `draft_chat_summary` (`<= 400` chars, no `——`/`—`).\n\n"
        "## 4-Part Causal Direct-Finalize Contract (`propose_conclusion`)\n"
        "Structure causal prose directly inside `draft_report_markdown` using the 4 `###` headings "
        "(`### 现象范围`, `### 逐级实证链`, `### 已定量排除项`, `### 伴随线索与观测边界`), and submit "
        "concise `draft_chat_summary` (`<= 400` chars); keep optional `phenomenon_and_scope` / "
        "`causal_chain_steps` / `eliminated_hypotheses` / `companion_leads_and_boundary` brief (or omit) "
        "to avoid double-writing truncation so finalization completes with 0 extra LLM calls."
    )


_WIDE_VIEW_CORE_PRIORITY: tuple[str, ...] = (
    "role_arm", "alias_label", "dataset_id", "cell_key", "logicCellId", "cellId",
    "crnti", "ambr", "ts_epoch_ms", "ts_rel_sec", "wall_time_hms", "radio_time_label",
    "uwTime", "wall_time_ms", "frmNum", "slotIdx", "slotId", "ueSymPos", "symIdx",
    "ktcIdx", "radio_slot", "sounding_round_id", "domain_id", "bwpId", "bwpReConfigFlag", "resourceId",
    "taValue", "usrRsrp", "usrRsrp_round_dbm", "usrRsrp_res_spread_db", "active_resource_cnt",
    "preSinr", "preSinr_round_p50", "preSinr_res_min", "preSinrUeCurr",
    "srsUeNiDb", "srsUeNiDb_round_dbm", "srsUeNiDb_res_spread_db", "userLevelRsrp",
    "userLevelNi", "freqUserRbStart", "freqUserRbNum", "rxAntNum", "txAntNum",
    "ueLayerNum", "userNum", "compFlag", "resourceDtxStatus", "codeUsrSpfFlag",
    "srsSpfSwitch", "isAiranActInd", "codeUsrSpfSw", "spfPreSinrThd",
    "spfPreSinr3D4DThd", "spfModelType", "kFactor", "srsMaxTmDelay",
    "bfgain_stream_spread_db", "bfgain_min_stream_val",
    "instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]",
    "postSinrPerUe[0]", "postSinrPerUe[1]", "postSinrPerUe[2]", "postSinrPerUe[3]",
    "cheReliaRho[0]", "cheReliaRho[1]", "portFreqRsrpUser[0]", "portFreqRsrpUser[1]",
    "isRsrp[0]", "schErrCode", "schType", "suRank", "schRank", "schedRank",
    "cw0SuMcs", "tb0SchMcs", "dlMcs", "ulMcs", "bler", "bler_pct", "tb0Bler", "dlBler",
    "tb0AckNack", "harqNackFlag", "allocRbNum", "tb0TbByteLength", "tb_total_bytes",
    "se_byte_per_rb", "taCmd",
)


def _format_view_columns_line(view_name: str, cols: list[str], *, max_full: int = 80, max_wide_preview: int = 64) -> str:
    clean_cols = [str(c).strip() for c in cols if str(c).strip()]
    total = len(clean_cols)
    if total == 0:
        return f"  - `{view_name}`: (schema unavailable; call `discover_workspace`)"
    if total <= max_full:
        fmt = ", ".join(f'"{c}"' if ("[" in c or " " in c) else c for c in clean_cols)
        return f"  - `{view_name}` ({total} cols, FULL): {fmt}"

    col_by_low = {c.lower(): c for c in clean_cols}
    picked: list[str] = []
    seen_low: set[str] = set()
    for pref in _WIDE_VIEW_CORE_PRIORITY:
        real = col_by_low.get(pref.lower())
        if real and real.lower() not in seen_low:
            picked.append(real)
            seen_low.add(real.lower())
    for c in clean_cols:
        if len(picked) >= max_wide_preview:
            break
        if "[" in c:
            continue
        if c.lower() not in seen_low:
            picked.append(c)
            seen_low.add(c.lower())
    fmt = ", ".join(f'"{c}"' if ("[" in c or " " in c) else c for c in picked)
    rem = max(0, total - len(picked))
    return (
        f"  - `{view_name}` ({total} cols, core {len(picked)} shown; +{rem} more -> use `discover_workspace` to search): "
        f"{fmt}"
    )


def _extract_active_views(
    datasets: list[dict[str, Any]],
    available_views: list[str] | None = None,
) -> list[str]:
    source_types: set[str] = set()
    for ds in datasets:
        if not isinstance(ds, dict):
            continue
        for st in ds.get("source_types") or []:
            source_types.add(str(st).strip().lower())
    views: list[str] = []
    if not source_types or "l1_srs" in source_types:
        views.extend(
            [
                "v_l1_ue_sounding_round",
                "v_l1_srs_resource",
                "v_l1_srs_valid",
                "v_l1_timefreq_ni",
                "v_l1_srs_raw",
                "v_audit_rows",
                "v_segment_window",
            ]
        )
    if "l2_537" in source_types:
        views.extend(["v_l2_537_tti", "v_l2_537_valid"])
    if isinstance(available_views, list) and available_views:
        for av in available_views:
            avs = str(av or "").strip()
            if avs and avs != "v_l1_srs_arrays" and avs not in views:
                views.append(avs)
    return list(dict.fromkeys(views))


def _get_state_or_assembled(state: dict[str, Any], key: str) -> Any:
    val = state.get(key)
    if val is not None and val != {} and val != []:
        return val
    assembled = state.get("assembled_context")
    if isinstance(assembled, dict):
        return assembled.get(key)
    return val


def _format_scaled_columns_lines(scaled_columns: dict[str, Any]) -> list[str]:
    """Group scalarized vector siblings (e.g. cheReliaRho[0..3]) and format dual-caliber reminders."""
    grouped: dict[str, tuple[list[int], Any, Any, str]] = {}
    scalars: list[tuple[str, Any, Any, str]] = []
    idx_re = re.compile(r"^(.+)\[(\d+)\]$")

    for col_name, info in scaled_columns.items():
        cname = str(col_name or "").strip()
        if not cname:
            continue
        if isinstance(info, dict):
            scale = info.get("scale")
            offset = info.get("offset", 0.0)
            unit = str(info.get("unit") or "").strip() or "物理量"
        elif isinstance(info, (tuple, list)) and len(info) >= 2:
            scale = info[0]
            offset = info[1]
            unit = str(info[2]).strip() if len(info) >= 3 and info[2] else "物理量"
        else:
            continue
        if scale is None:
            continue
        m = idx_re.match(cname)
        if m:
            base, idx_s = m.group(1), int(m.group(2))
            if base not in grouped:
                grouped[base] = ([idx_s], scale, offset, unit)
            else:
                grouped[base][0].append(idx_s)
        else:
            scalars.append((cname, scale, offset, unit))

    out: list[str] = []
    for base, (idxs, scale, _offset, unit) in sorted(grouped.items()):
        lo, hi = min(idxs), max(idxs)
        lbl = f"{base}[{lo}..{hi}]" if hi > lo else f"{base}[{lo}]"
        out.append(
            f"  - `{lbl}`: [已按 scale={scale} 换算为 {unit}；若按 CSV 原始整数过滤请换算门限或对照 v_l1_srs_raw]"
        )
    for cname, scale, _offset, unit in sorted(scalars):
        out.append(
            f"  - `{cname}`: [已按 scale={scale} 换算为 {unit}；若按 CSV 原始整数过滤请换算门限或对照 v_l1_srs_raw]"
        )
    return out[:20]


def _format_workspace_brief(state: dict[str, Any]) -> str:
    datasets = [d for d in (state.get("datasets") or []) if isinstance(d, dict)]
    mounts = [m for m in (state.get("mounts") or []) if isinstance(m, dict)]
    mount_by_ds: dict[str, dict[str, Any]] = {}
    for m in mounts:
        did = str(m.get("dataset_id") or "")
        if did:
            mount_by_ds[did] = m

    lines: list[str] = ["## Workspace Brief"]
    if datasets:
        lines.append("Mounted datasets:")
        for ds in datasets:
            did = str(ds.get("dataset_id") or "")
            m = mount_by_ds.get(did, {})
            if m and m.get("enabled") is False:
                continue
            alias = str(m.get("alias_in_session") or ds.get("display_name") or did)
            arm = str(m.get("role_arm") or "UNASSIGNED")
            stypes = ",".join(str(x) for x in (ds.get("source_types") or ["l1_srs"]))
            lines.append(f"- dataset_id=`{did}` | alias=`{alias}` | role_arm=`{arm}` | source_types=[{stypes}]")
    elif mounts:
        lines.append("Mounted datasets:")
        for m in mounts:
            if m.get("enabled") is False:
                continue
            did = str(m.get("dataset_id") or "")
            alias = str(m.get("alias_in_session") or did)
            arm = str(m.get("role_arm") or "UNASSIGNED")
            lines.append(f"- dataset_id=`{did}` | alias=`{alias}` | role_arm=`{arm}`")
    else:
        lines.append("Mounted datasets: (none listed in state)")

    avail_views = _get_state_or_assembled(state, "available_views")
    views = _extract_active_views(
        datasets,
        available_views=avail_views if isinstance(avail_views, list) else None,
    )
    lines.append(f"Active SQL views: {', '.join(views)}")

    # P0-1: Inject exact real columns of active views so LLM never blindly guesses columns!
    active_view_cols = _get_state_or_assembled(state, "active_view_columns")
    if isinstance(active_view_cols, dict) and active_view_cols:
        lines.append("Exact Available Columns per View (ONLY query columns listed here or found via `discover_workspace`):")
        l1_valid_cols = active_view_cols.get("v_l1_srs_valid")
        l2_valid_cols = active_view_cols.get("v_l2_537_valid")
        for vname in views:
            vcols = active_view_cols.get(vname)
            if not isinstance(vcols, list) or not vcols:
                continue
            if (
                vname in ("v_l1_srs_raw", "v_audit_rows", "v_l1_srs_resource")
                and isinstance(l1_valid_cols, list)
                and l1_valid_cols
                and len(vcols) == len(l1_valid_cols)
            ):
                lines.append(f"  - `{vname}`: same schema as `v_l1_srs_valid`")
            elif (
                vname == "v_l2_537_tti"
                and isinstance(l2_valid_cols, list)
                and l2_valid_cols
                and len(vcols) == len(l2_valid_cols)
            ):
                lines.append(f"  - `{vname}`: same schema as `v_l2_537_valid`")
            else:
                lines.append(_format_view_columns_line(vname, vcols))

    if not datasets or any("l1_srs" in (d.get("source_types") or []) for d in datasets):
        lines.append("Long arrays view: `v_l1_srs_arrays` (ONLY via `run_stat_tool(op='array_channel_stats')`)")

    # Wave 1: Active Vector Dimensions [0..K-1]
    active_vector_dims = _get_state_or_assembled(state, "active_vector_dims")
    if isinstance(active_vector_dims, dict) and active_vector_dims:
        dim_tokens: list[str] = []
        for fam, k_raw in sorted(active_vector_dims.items()):
            try:
                k_int = int(k_raw)
            except (TypeError, ValueError):
                continue
            if k_int <= 0:
                continue
            dim_tokens.append(f"{fam}[0..{k_int - 1}]" if k_int > 1 else f"{fam}[0]")
        if dim_tokens:
            lines.append(f"Active Vector Dimensions: {', '.join(dim_tokens)}")

    # Wave 1: Auto-Detected Sentinels on residual UNMAPPED_FIELD columns
    auto_sentinels = _get_state_or_assembled(state, "auto_detected_sentinels")
    if isinstance(auto_sentinels, dict) and auto_sentinels:
        sent_tokens: list[str] = []
        for col, info in sorted(auto_sentinels.items()):
            if isinstance(info, dict):
                s_vals = info.get("sentinels") or []
                s_str = "/".join(str(x) for x in s_vals) if s_vals else "sentinel"
                ratio = info.get("ratio_pct")
                if ratio is not None:
                    sent_tokens.append(f"{col} [auto_sentinel_masked: {s_str} ({float(ratio):.1f}%)]")
                else:
                    sent_tokens.append(f"{col} [auto_sentinel_masked: {s_str}]")
            elif isinstance(info, (list, tuple)) and info:
                sent_tokens.append(f"{col} [auto_sentinel_masked: {'/'.join(str(x) for x in info)}]")
        if sent_tokens:
            lines.append("Auto-Detected Sentinels: " + ", ".join(sent_tokens[:16]))

    # Wave 1: Scaled Columns (Raw vs Physical Caliber dual-caliber reminders)
    scaled_cols = _get_state_or_assembled(state, "scaled_columns")
    if isinstance(scaled_cols, dict) and scaled_cols:
        sc_lines = _format_scaled_columns_lines(scaled_cols)
        if sc_lines:
            lines.append("Scaled Columns (Raw vs Physical Caliber):")
            lines.extend(sc_lines)

    # Wave 1: Anti-Dilution Dispersion Alert (only when tearing detected AND query in power/SINR/BFGain/Rank/throughput scope)
    disp_sig = _get_state_or_assembled(state, "subentity_dispersion_signal")
    question_txt = str(state.get("question") or state.get("user_query") or "").strip()
    if isinstance(disp_sig, dict) and disp_sig and is_query_in_dispersion_scope(question_txt):
        res_tear, stream_tear = evaluate_dispersion_signal_flags(disp_sig)
        alert_items: list[str] = []
        if res_tear:
            spread_parts: list[str] = []
            if disp_sig.get("delta_p50_spread_db") is not None:
                spread_parts.append(f"ΔP50={float(disp_sig['delta_p50_spread_db']):.1f} dB")
            if disp_sig.get("p90_spread_db") is not None:
                spread_parts.append(f"P90={float(disp_sig['p90_spread_db']):.1f} dB")
            if disp_sig.get("min_pre_sinr_db") is not None:
                spread_parts.append(f"弱侧preSinr={float(disp_sig['min_pre_sinr_db']):.1f} dB")
            alert_items.append(
                f"【防稀释警报】检测到同轮发跨 `resourceId` 存在严重功率撕裂（{', '.join(spread_parts)}，全局均值已被稀释）！"
                "必须按 `resourceId` 分组查 `v_l1_srs_resource` 拆解各资源独立轨迹。"
            )
        if stream_tear:
            bf_parts: list[str] = []
            if disp_sig.get("delta_p50_bfgain_spread_db") is not None:
                bf_parts.append(f"ΔP50={float(disp_sig['delta_p50_bfgain_spread_db']):.1f} dB")
            if disp_sig.get("p90_bfgain_spread_db") is not None:
                bf_parts.append(f"P90={float(disp_sig['p90_bfgain_spread_db']):.1f} dB")
            k_hi = max(1, int(disp_sig.get("active_bfgain_dims") or 4) - 1)
            alert_items.append(
                f"【防稀释警报】检测到空间流间存在显著赋形增益塌陷（{', '.join(bf_parts)}）！"
                f"必须覆盖全部活跃流 `instBfSinrGain[0..{k_hi}]`（或 `emit_chart` 使用 `y_cols=['instBfSinrGain[*]']`）拆解各流轨迹。"
            )
        if alert_items:
            lines.append("Anti-Dilution Dispersion Alert:")
            for item in alert_items:
                lines.append(f"  - {item}")

    # OPT-16: CRNTI Spatio-Temporal Topology & UDT vs CDT Bidirectional Cross-Check
    ws_meta_raw = state.get("workspace_metadata") if isinstance(state.get("workspace_metadata"), dict) else {}
    crnti_topo = _get_state_or_assembled(state, "crnti_topology") or ws_meta_raw.get("crnti_topology")
    udt_cdt_cc = _get_state_or_assembled(state, "udt_cdt_crosscheck") or ws_meta_raw.get("udt_cdt_crosscheck")
    topo_brief = format_crnti_topology_brief(
        crnti_topo if isinstance(crnti_topo, dict) else None,
        udt_cdt_cc if isinstance(udt_cdt_cc, dict) else None,
    )
    if topo_brief:
        lines.append(topo_brief)

    known_cells = state.get("known_cells") or []
    if known_cells:
        preview = ", ".join(str(c) for c in list(known_cells)[:16])
        lines.append(f"Known cells: [{preview}]")

    scope = state.get("scope_override") or state.get("scope") or {}
    if isinstance(scope, dict):
        active_filters = {
            k: v
            for k, v in scope.items()
            if v not in (None, False, "", [], {})
        }
        if active_filters:
            lines.append(f"Active scope filter: {safe_json_dumps(active_filters)}")

    # Wave 3: BoundaryMode 双模边界指令（动态注入，不污染静态 messages[0]）
    b_mode = str(_get_state_or_assembled(state, "boundary_mode") or "STRICT_OBSERVABLE_ONLY").strip().upper()
    if b_mode == "USER_TRIGGERED_HYPOTHESIS_AUDIT":
        lines.append(
            "BoundaryMode: USER_TRIGGERED_HYPOTHESIS_AUDIT — 用户主动提出外部/跨层假设或二选一归因；"
            "请优先调用 `scan_t0_switches_and_comutations` 与表内佐证扫描（多用户共现/分资源/前级 Dagc 诊断列），"
            "若二选一均被表内实测证伪须提交 `verdict='BOTH_REFUTED'`，并客观声明表外未观测边界。"
        )
    else:
        lines.append(
            "BoundaryMode: STRICT_OBSERVABLE_ONLY — 默认严格表内可观测模式；把已挂载表内所有子维度与伴随跳变挖透，"
            "严禁猜测未挂载层指标，严禁主动编造终端没电/硬件损坏/建筑物遮挡等表外原因。"
        )

    return "\n".join(lines)


def _format_sol01_directive(state: dict[str, Any]) -> str:
    if not state.get("has_ab_arms") or state.get("user_restricted_single_arm"):
        return ""
    ab_map = state.get("ab_arm_dataset_ids") or {}
    if not ab_map:
        derived: dict[str, str] = {}
        for m in state.get("mounts") or []:
            if isinstance(m, dict) and m.get("enabled", True):
                arm = str(m.get("role_arm") or "").upper()
                did = str(m.get("dataset_id") or "")
                if arm in ("A", "B") and did:
                    derived[arm] = did
        ab_map = derived
    arm_pairs = ", ".join(f"Arm {k} -> `{v}`" for k, v in sorted(ab_map.items()))
    return (
        "## 【SOL-01 Mandatory Dual-Arm Lock】\n"
        f"This session has A/B dual arms mounted ({arm_pairs or 'Arm A & Arm B'}) and the user did NOT restrict to a single arm.\n"
        "MANDATORY: Every SQL/stat comparison MUST cover ALL mounted arms (group by `role_arm` / `dataset_id`). "
        "NEVER silently drop Arm B or query only Arm A."
    )


_INV3_CARRY_METRIC_FAMILY_RES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("rsrp", re.compile(r"(?:usrrsrp|portfreqrsrp|isrsrp|rsrp|接收功率)", re.IGNORECASE)),
    ("ni", re.compile(r"(?:srsueni|freqantni|(?<![a-z])ni(?![a-z])|底噪|干扰)", re.IGNORECASE)),
    ("bfgain", re.compile(r"(?:instbfsinrgain|bfgain|赋形增益|波束增益)", re.IGNORECASE)),
    ("sinr", re.compile(r"(?:presinr|postsinr|sinr|信噪比)", re.IGNORECASE)),
    ("ta", re.compile(r"(?:tavalue|tacmd|(?<![a-z])ta(?![a-z])|时间提前)", re.IGNORECASE)),
    ("mcs", re.compile(r"(?:schmcs|sumcs|mcs)", re.IGNORECASE)),
    ("bler", re.compile(r"(?:bler|nack|误块|误码)", re.IGNORECASE)),
    ("rank", re.compile(r"(?:schrank|surank|schedrank|rank|流数)", re.IGNORECASE)),
    ("se", re.compile(r"(?:se_byte_per_rb|byte_per_rb|谱效|频谱效率)", re.IGNORECASE)),
    ("tpt", re.compile(r"(?:tb_total_bytes|tb0tbbytelength|throughput|tpt|吞吐|速率)", re.IGNORECASE)),
    ("spf", re.compile(r"(?:codeusrspfflag|srsspfswitch|\bspf\b|生效)", re.IGNORECASE)),
    ("rho", re.compile(r"(?:chereliarho|可靠性)", re.IGNORECASE)),
    ("delay", re.compile(r"(?:tmdelay|时延)", re.IGNORECASE)),
)
_INV3_SUBSET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "presinr_slice",
        re.compile(
            r"(?:preSinr\s*(?:[<>≤≥＜＞]=?|小于|低于|不超过|大于|高于)\s*-?\d+"
            r"|(?<!强)弱场(?:子集|用户|场景|下|样本|对比|看|呢|条件|区间)"
            r"|(?:只看|仅看|限定|筛选|过滤)\s*(?:弱场|强场))",
            re.IGNORECASE,
        ),
    ),
    (
        "crnti_slice",
        re.compile(r"(?:\bcrnti\s*(?:=|==|in)\s*\d+|(?:用户|终端)\s*\d{4,7}\b)", re.IGNORECASE),
    ),
    (
        "bwp_slice",
        re.compile(r"(?:\bbwpId\s*(?:=|==)\s*\d+|\bBWP\s*[=:：#]?\s*\d+\b)", re.IGNORECASE),
    ),
    (
        "sym_slice",
        re.compile(r"(?:\b(?:symIdx|ueSymPos)\s*(?:=|==)\s*\d+|符号\s*[=:：#]?\s*\d+)", re.IGNORECASE),
    ),
    (
        "ambr_slice",
        re.compile(r"(?:\bambr\s*(?:=|==)\s*\d+\s*[KMG]?|\b\d{2,4}M\s*(?:用户|档位))", re.IGNORECASE),
    ),
    (
        "cell_slice",
        re.compile(r"(?:\bcell_key\s*=\s*['\"]?\d+_\d+|\b\d+_\d+\s*小区|\b\d{2,4}\s*号?小区)", re.IGNORECASE),
    ),
)


def _extract_inv3_metric_families(text: str) -> set[str]:
    s = str(text or "")
    if not s:
        return set()
    return {fam for fam, pat in _INV3_CARRY_METRIC_FAMILY_RES if pat.search(s)}


def _extract_inv3_subset_signatures(text: str) -> list[tuple[str, str]]:
    s = str(text or "")
    if not s:
        return []
    sigs: list[tuple[str, str]] = []
    for kind, pat in _INV3_SUBSET_PATTERNS:
        for m in pat.finditer(s):
            norm = re.sub(r"\s+", "", m.group(0)).lower()
            sigs.append((kind, norm))
    return sigs


def is_carried_confounder_audit_applicable(
    audit_event: dict[str, Any],
    question: str,
) -> bool:
    """校验前轮继承的 INV-3 混杂审计是否仍覆盖本轮追问的目标指标族与子集过滤条件。

    以下任一情形均令跨轮继承失效，必须在本轮重新审计：
    1. 本轮追问指向不同于前轮 `target_metric` 的指标族（如前轮审计 NI，本轮追问 BLER/SINR）；
    2. 本轮追问引入了前轮审计 `where_sql`/`group_a_where`/`group_b_where` 未覆盖的新子集过滤
       （如 `preSinr < 10` / 弱场、指定 `crnti`/`bwpId`/`symIdx`/`ambr`/`cell_key`）。
    """
    if not isinstance(audit_event, dict):
        return False
    q = str(question or "").strip()
    if not q:
        return True

    # 1) 指标族一致性校验
    ev_metric = str(audit_event.get("target_metric") or audit_event.get("metric_col") or "").strip()
    if ev_metric:
        ev_fams = _extract_inv3_metric_families(ev_metric)
        q_fams = _extract_inv3_metric_families(q)
        if ev_fams and q_fams and not (ev_fams & q_fams):
            return False

    # 2) 新子集过滤覆盖校验
    q_subsets = _extract_inv3_subset_signatures(q)
    if q_subsets:
        prior_filter_blob = " ".join(
            str(audit_event.get(k) or "")
            for k in ("where_sql", "group_a_where", "group_b_where", "subset_filter", "question")
        )
        prior_low = re.sub(r"\s+", "", prior_filter_blob).lower()
        explicit_reaudit_req = bool(
            re.search(r"(?:混杂|分层|辛普森|simpson|confounder|stratify|重跑审计|重新审计)", q, re.IGNORECASE)
        )
        # D7: 纯描述性同指标族符号切片追问（如 overall -> symIdx=10 -> symIdx=13），
        # 当首轮为全局挂载级混杂审计（无其他子集锁死）且用户未显式要求重新混杂审计时，直接复用首轮混杂审计！
        subset_kinds = {kind for kind, _ in q_subsets}
        prior_has_sym_lock = any(k in prior_low for k in ("symidx", "uesympos", "符号"))
        if subset_kinds == {"sym_slice"} and not explicit_reaudit_req and not prior_has_sym_lock:
            return True
        for kind, sig_norm in q_subsets:
            nums_in_sig = re.findall(r"\d+(?:_\d+)?", sig_norm)
            if kind == "presinr_slice":
                if "presinr" not in prior_low:
                    return False
                if nums_in_sig and not all(n in prior_low for n in nums_in_sig):
                    return False
            elif kind == "crnti_slice":
                if "crnti" not in prior_low or (nums_in_sig and not all(n in prior_low for n in nums_in_sig)):
                    return False
            elif kind == "bwp_slice":
                if "bwp" not in prior_low or (nums_in_sig and not all(n in prior_low for n in nums_in_sig)):
                    return False
            elif kind == "sym_slice":
                if not prior_has_sym_lock or (
                    nums_in_sig and not all(n in prior_low for n in nums_in_sig)
                ):
                    return False
            elif kind == "ambr_slice":
                if "ambr" not in prior_low or (nums_in_sig and not all(n in prior_low for n in nums_in_sig)):
                    return False
            elif kind == "cell_slice":
                if nums_in_sig and not all(n in prior_low for n in nums_in_sig):
                    return False
    return True


def _format_memory_and_plan(state: dict[str, Any]) -> str:
    wm = state.get("working_memory")
    assembled = state.get("assembled_context") or {}
    sections: list[str] = []

    if isinstance(wm, dict):
        bg = wm.get("background") or {}
        if isinstance(bg, dict):
            active_facts = [
                f for f in (bg.get("domain_facts") or [])
                if isinstance(f, dict) and str(f.get("status") or "ACTIVE").upper() == "ACTIVE"
            ]
            if active_facts:
                fact_lines = [
                    f"- {f.get('display_text') or f.get('raw_statement') or f.get('fact_key')}"
                    for f in active_facts[:12]
                ]
                sections.append("M1 Active Domain Facts:\n" + "\n".join(fact_lines))

            active_notes = [
                n for n in (bg.get("metric_definitions") or [])
                if isinstance(n, dict) and str(n.get("status") or "ACTIVE").upper() == "ACTIVE"
            ]
            if active_notes:
                note_lines = [
                    f"- {n.get('metric_name')}: {str(n.get('content') or '')[:140]}"
                    for n in active_notes[:6]
                ]
                sections.append("M1 Metric Notes:\n" + "\n".join(note_lines))

        ap = wm.get("active_plan")
        if isinstance(ap, dict):
            plan_lines: list[str] = []
            title = str(ap.get("title") or ap.get("problem_statement") or "").strip()
            if title:
                plan_lines.append(f"Active plan: {title[:160]}")
            focus = ap.get("focus") or {}
            if isinstance(focus, dict):
                stage = focus.get("stage")
                metrics = focus.get("target_metrics") or []
                cells = focus.get("target_cells") or []
                wt = focus.get("wall_time_range")
                focus_bits = []
                if stage:
                    focus_bits.append(f"stage={stage}")
                if metrics:
                    focus_bits.append(f"metrics={metrics[:8]}")
                if cells:
                    focus_bits.append(f"cells={cells[:8]}")
                if wt:
                    focus_bits.append(f"wall_time={wt}")
                if focus_bits:
                    plan_lines.append("Focus: " + "; ".join(focus_bits))

            # Wave 3: FocusState 2.5 强类型跨轮寄存器注入（ContrastAnchor / Sub-Entities / Locked Arms / Stage Ledger）
            anc = ap.get("active_contrast_anchor")
            if isinstance(anc, dict) and anc.get("ref_ts_ms") and anc.get("anom_ts_ms"):
                is_real_cp = (
                    anc.get("changepoint_ts_ms") is not None
                    or anc.get("ref_ts_ms") != anc.get("anom_ts_ms")
                )
                anc_hint = (
                    "(PREFERRED for follow-up breakdown around t0: call `run_stat_tool(op='decompose_window_contrast')` "
                    "or `scan_t0_switches_and_comutations` to auto-inherit W_ref/W_anom, preserve before->after direction, "
                    "and emit native comparison charts instead of hand-writing ungraphed SQL)"
                    if is_real_cp
                    else "(calling decompose_window_contrast / scan_t0_switches_and_comutations inherits this anchor automatically)"
                )
                plan_lines.append(
                    "FocusState 2.5 Active ContrastAnchor: "
                    f"id={anc.get('anchor_id')}, t0={anc.get('changepoint_wall_hms') or 'N/A'} "
                    f"({anc.get('changepoint_sfn_slot') or 'N/A'}), "
                    f"W_ref={anc.get('ref_wall_range') or anc.get('ref_ts_ms')}, "
                    f"W_anom={anc.get('anom_wall_range') or anc.get('anom_ts_ms')}, "
                    f"trigger={anc.get('trigger_metric') or 'N/A'} {anc_hint}"
                )
            sub_ent = ap.get("active_sub_entities")
            if isinstance(sub_ent, dict) and any(sub_ent.values()):
                plan_lines.append(f"FocusState 2.5 Active Sub-Entities: {safe_json_dumps(sub_ent)}")
            locked_arms = ap.get("locked_arms")
            if isinstance(locked_arms, dict) and locked_arms:
                plan_lines.append(f"FocusState 2.5 Locked Arms: {safe_json_dumps(locked_arms)}")
            stage_ledger = ap.get("verified_stage_ledger") or []
            if isinstance(stage_ledger, list) and stage_ledger:
                sl_lines = [
                    f"- [{s.get('op') or 'stage'}] {str(s.get('highlight') or '')[:160]}"
                    for s in stage_ledger[-4:]
                    if isinstance(s, dict)
                ]
                if sl_lines:
                    plan_lines.append("FocusState 2.5 Verified Stage Ledger:\n" + "\n".join(sl_lines))

            conclusions = ap.get("key_conclusions") or []
            if conclusions:
                plan_lines.append(
                    "Recent turn summaries:\n"
                    + "\n".join(f"- {str(c)[:220]}" for c in conclusions[-4:])
                )

            art_idx = [
                a for a in (ap.get("artifact_index") or [])
                if isinstance(a, dict) and a.get("reusable", True)
            ]
            if art_idx:
                art_lines = [
                    f"- {a.get('artifact_id')} ({a.get('tool_name')}/{a.get('evidence_type')}): "
                    f"{str(a.get('brief_highlights') or '')[:160]}"
                    for a in art_idx[-5:]
                ]
                plan_lines.append("Reusable prior artifacts:\n" + "\n".join(art_lines))

            if plan_lines:
                sections.append("M2 Active Plan:\n" + "\n".join(plan_lines))

    recent_turns = assembled.get("recent_turn_summaries") or state.get("recent_turn_summaries") or []
    if isinstance(recent_turns, list) and recent_turns:
        turn_lines = [f"- {str(t)[:220]}" for t in recent_turns[-4:]]
        sections.append("Condensed Recent Turns:\n" + "\n".join(turn_lines))

    linked_plans = state.get("linked_plans") or []
    if isinstance(linked_plans, list) and linked_plans:
        lp_lines = [
            f"- {lp.get('plan_id')}: {str(lp.get('conclusion_digest') or lp.get('title') or '')[:160]}"
            for lp in linked_plans[:3]
            if isinstance(lp, dict)
        ]
        if lp_lines:
            sections.append("Linked Archived Plans:\n" + "\n".join(lp_lines))

    # 告知调查器本挂载组合的 INV-3 混杂因子审计已在前轮通过并跨轮继承（仅在覆盖本轮指标族与子集时生效）
    cur_q_for_inv3 = str(state.get("question") or state.get("user_query") or "").strip()
    carried_audits = [
        ev for ev in (state.get("audit_events") or [])
        if isinstance(ev, dict)
        and bool(ev.get("carried_from_prior_turn"))
        and is_carried_confounder_audit_applicable(ev, cur_q_for_inv3)
    ]
    if carried_audits:
        carried_ops = sorted({str(ev.get("op") or "audit_confounders") for ev in carried_audits})
        sections.append(
            "Prior-Turn Confounder Audit Satisfied (INV-3 carried forward for current mount): "
            f"ops={', '.join(carried_ops)}. "
            "Do NOT re-run `audit_confounders` redundantly on the same mounted datasets unless the user explicitly "
            "requests a new confounder/stratification audit; for follow-up slice/cell/metric questions, run 1 crisp "
            "grouped `run_sql` or `compare_groups` and immediately call `propose_conclusion`."
        )

    if not sections:
        return ""
    return "## Session Memory & Active Plan\n" + "\n\n".join(sections)


def _format_preparsed_hints(state: dict[str, Any]) -> str:
    hints = state.get("preparsed_hints")
    if not isinstance(hints, dict):
        return ""
    non_empty = {k: v for k, v in hints.items() if v not in (None, "", [], {})}
    if not non_empty:
        return ""
    return "## Preparsed Hints (RL-4 Time/Cell/SFN/AMBR)\n" + safe_json_dumps(non_empty)


def build_turn_user_context(state: dict[str, Any]) -> str:
    """Build dynamic `messages[1]` (role='user') context for the investigator turn."""
    effort_tier = str(state.get("effort_tier") or "STANDARD").strip().upper()
    if effort_tier not in ("STANDARD", "DEEP_DIVE"):
        effort_tier = "STANDARD"

    budget_hint = (
        "Effort Tier: `DEEP_DIVE` (up to 12 rounds; thorough multi-angle verification, "
        "mandatory confounder & residual audits, visualization chart, plus independent Skeptic Critic review)."
        if effort_tier == "DEEP_DIVE"
        else "Effort Tier: `STANDARD` (up to 8 max rounds; target converging in 2-4 crisp rounds via 1-step "
        "`domain_workflow` / Wave 3 causal probes + `emit_chart`, and immediately call `propose_conclusion` once core evidence is ready)."
    )

    question = str(state.get("question") or state.get("user_query") or "").strip()

    blocks = [
        _format_workspace_brief(state),
        _format_sol01_directive(state),
        _format_memory_and_plan(state),
        _format_preparsed_hints(state),
        f"## Execution Budget\n{budget_hint}",
        f"## User Question\n{question}",
    ]
    return "\n\n".join(b for b in blocks if b)


_CAUSAL_PROBE_OPS_SET: frozenset[str] = frozenset(
    {"anchor_anomaly_window", "decompose_window_contrast", "scan_t0_switches_and_comutations"}
)


def _extract_inline_probe_digest(compact: dict[str, Any]) -> dict[str, Any] | None:
    """Return existing `probe_digest` or derive a compact one for causal probes."""
    if isinstance(compact.get("probe_digest"), dict) and compact["probe_digest"]:
        return compact["probe_digest"]
    sd = compact.get("stat_summary") if isinstance(compact.get("stat_summary"), dict) else compact
    op = str(compact.get("op") or sd.get("op") or "").strip().lower()
    if op not in _CAUSAL_PROBE_OPS_SET and "physics_audit" not in sd:
        return None
    pd: dict[str, Any] = {"op": op or "causal_probe"}
    if isinstance(sd.get("physics_audit"), dict):
        pd["physics_audit"] = sd["physics_audit"]
    l1_dec = sd.get("l1_decomposition") if isinstance(sd.get("l1_decomposition"), dict) else {}
    dtx_ids = sd.get("dtx_driven_resource_ids")
    if dtx_ids is None:
        dtx_ids = l1_dec.get("dtx_driven_resource_ids")
    if dtx_ids is None and isinstance(sd.get("physics_audit"), dict):
        dtx_ids = (sd["physics_audit"].get("INV-PHY-1_partial_resource_split") or {}).get("dtx_driven_resource_ids")
    if dtx_ids is not None:
        pd["dtx_driven_resource_ids"] = list(dtx_ids)
    if "active_switch_flips_total" in sd or "changed_static_switches" in sd:
        pd["active_switch_flips"] = {
            "total": sd.get("active_switch_flips_total"),
            "changed_static_switches": list(sd.get("changed_static_switches") or []),
        }
    if "changed_static_configs" in sd:
        pd["changed_static_configs"] = list(sd.get("changed_static_configs") or [])[:8]
    rc = l1_dec.get("resource_contrasts") if isinstance(l1_dec.get("resource_contrasts"), list) else sd.get("resource_contrasts")
    if isinstance(rc, list) and rc:
        pd["resource_contrasts"] = [
            {
                k: it.get(k)
                for k in ("resourceId", "usrRsrp_ref_mean_dbm", "usrRsrp_anom_mean_dbm", "usrRsrp_delta_db", "resourceDtxStatus_anom_pct", "dtx_driven_low_rsrp")
                if k in it and it.get(k) is not None
            }
            for it in rc[:12]
            if isinstance(it, dict)
        ]
    sc = l1_dec.get("stream_contrasts") if isinstance(l1_dec.get("stream_contrasts"), dict) else sd.get("stream_contrasts")
    if isinstance(sc, dict) and sc:
        pd["stream_contrasts"] = {
            str(fam): [
                {k: it.get(k) for k in ("column", "p50_ref", "p50_anom", "delta", "verdict") if k in it and it.get(k) is not None}
                for it in items[:8]
                if isinstance(it, dict)
            ]
            for fam, items in sc.items()
            if isinstance(items, list)
        }
    return pd


def _compact_tool_payload(payload_dict: Any, max_chars: int = DEFAULT_MAX_TOOL_RESULT_CHARS) -> str:
    """D2 Section 2.1 immutable `role='tool'` payload serializer (ceiling 2,800 chars):
    - Strips `active_claims_digest` and bulky `registered_claims` dicts from persisted `role='tool'` JSON;
    - Hard-protects aggregated SQL `rows` with `len(rows) <= 20` (preserving `min_wall`/`max_wall`/`cell_key`);
    - Hard-protects causal probe `probe_digest` (`physics_audit`, `dtx_driven_resource_ids`, `active_switch_flips`,
      `changed_static_configs`, `resource_contrasts`, `stream_contrasts`).
    """
    if not isinstance(payload_dict, dict):
        raw_str = payload_dict if isinstance(payload_dict, str) else safe_json_dumps(payload_dict)
        if len(raw_str) <= max_chars:
            return raw_str
        suffix = "... [truncated]"
        return raw_str[: max(0, max_chars - len(suffix))] + suffix

    compact = copy.deepcopy(sanitize_json_value(payload_dict))
    # D2: Never persist `active_claims_digest` or bulky `registered_claims` details inside `role="tool"` JSON!
    compact.pop("active_claims_digest", None)
    reg_claims = compact.pop("registered_claims", None)
    if isinstance(reg_claims, dict) and reg_claims and "registered_claims_count" not in compact:
        compact["registered_claims_count"] = len(reg_claims)

    probe_digest = _extract_inline_probe_digest(compact)
    if probe_digest is not None:
        compact["probe_digest"] = probe_digest

    rows_val = compact.get("rows")
    total_rows_meta = compact.get("total_rows")
    is_protected_small_rows = (
        isinstance(rows_val, list)
        and 0 < len(rows_val) <= 20
        and (total_rows_meta is None or (isinstance(total_rows_meta, int) and total_rows_meta <= 20))
    )

    candidate = safe_json_dumps(compact)
    if len(candidate) <= max_chars:
        return candidate

    # Step 1: Trim non-protected bulky lists & bulky stat_summary (when probe_digest is protected)
    if probe_digest is not None and "stat_summary" in compact:
        compact.pop("stat_summary", None)
        candidate = safe_json_dumps(compact)
        if len(candidate) <= max_chars:
            return candidate

    for list_key in ("rows", "sample_rows", "matched_columns", "top_rules"):
        if list_key == "rows" and is_protected_small_rows:
            continue
        val = compact.get(list_key)
        if isinstance(val, list) and len(val) > 6:
            total_len = len(val)
            compact[list_key] = val[:6]
            compact[f"{list_key}_truncated_from"] = total_len
    candidate = safe_json_dumps(compact)
    if len(candidate) <= max_chars:
        return candidate

    # Step 2: Trim non-protected lists to 3 items and drop claimable_metrics detail
    for list_key in ("rows", "sample_rows", "matched_columns"):
        if list_key == "rows" and is_protected_small_rows:
            continue
        val = compact.get(list_key)
        if isinstance(val, list) and len(val) > 3:
            compact[list_key] = val[:3]
    compact.pop("claimable_metrics", None)
    candidate = safe_json_dumps(compact)
    if len(candidate) <= max_chars:
        return candidate

    # Step 3: Trim long non-protected strings & bulky stat_summary while strictly protecting small `rows` & `probe_digest`
    for str_key in list(compact.keys()):
        if str_key in ("rows", "probe_digest", "missing_y_cols", "available_columns", "warnings", "error"):
            continue
        sv = compact.get(str_key)
        if isinstance(sv, str) and len(sv) > 280:
            compact[str_key] = sv[:260] + "... [truncated]"
    candidate = safe_json_dumps(compact)
    if len(candidate) <= max_chars:
        return candidate

    if is_protected_small_rows or probe_digest is not None:
        minimal: dict[str, Any] = {}
        for keep_k in (
            "status", "artifact_id", "tool_name", "op", "row_count", "total_rows",
            "coverage_status", "brief_highlights", "registered_claims_count",
            "error", "missing_y_cols", "available_columns", "warnings",
            "budget_hint", "udt_cdt_guard_warning", "anti_dilution_warning", "focus_cohort_status",
        ):
            if keep_k in compact:
                kv = compact[keep_k]
                minimal[keep_k] = (kv[:260] + "...") if isinstance(kv, str) and len(kv) > 260 else kv
        if is_protected_small_rows:
            minimal["rows"] = rows_val
        if probe_digest is not None:
            minimal["probe_digest"] = probe_digest
        minimal["truncated"] = True
        return safe_json_dumps(minimal)

    suffix = "... [truncated]"
    keep = max(0, max_chars - len(suffix))
    return candidate[:keep] + suffix


def _apply_sliding_active_claims_digest(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """D2 Prefix KV Cache Immutability: historical `role='tool'` messages are NEVER mutated in place.

    Retained as a pure shallow-copy no-op for backward import compatibility.
    """
    return list(messages or [])


def _prepare_llm_request_messages(
    messages: list[dict[str, Any]],
    state: dict[str, Any],
    *,
    reasoning_routing_active: bool = False,
) -> list[dict[str, Any]]:
    """Build transient LLM request messages WITHOUT mutating persisted `investigator_messages`:
    1. Only for historical `role='tool'` messages older than 3 steps whose raw `rows > 20` (large raw sampling),
       fold `rows` in the request copy to first 3 rows + `artifact_id`; aggregated `<= 20` row tables stay intact.
    2. Inject the transient 3-bucket `_build_stratified_claims_digest` block at the tail of the current request
       (never persisted into `role='tool'`), preserving Prefix KV Cache on `[0 .. N-1]`.
    """
    import json as _json

    req_msgs: list[dict[str, Any]] = [dict(m) if isinstance(m, dict) else m for m in (messages or [])]
    if not req_msgs:
        return req_msgs

    # Step 1: Identify tool-step age (counted by assistant(tool_calls) groups from the end)
    tool_step_of_idx: dict[int, int] = {}
    step_num = 0
    in_tool_run = False
    for idx, msg in enumerate(req_msgs):
        if isinstance(msg, dict) and msg.get("role") == "tool":
            if not in_tool_run:
                step_num += 1
                in_tool_run = True
            tool_step_of_idx[idx] = step_num
        else:
            in_tool_run = False
    latest_tool_step = step_num

    if latest_tool_step > 3:
        for idx, st_no in tool_step_of_idx.items():
            if (latest_tool_step - st_no) <= 3:
                continue
            raw_c = req_msgs[idx].get("content")
            if not isinstance(raw_c, str) or '"rows"' not in raw_c:
                continue
            try:
                obj = _json.loads(raw_c)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            rows_v = obj.get("rows")
            tot_r = obj.get("total_rows") or obj.get("row_count") or (len(rows_v) if isinstance(rows_v, list) else 0)
            if isinstance(rows_v, list) and len(rows_v) > 3 and (len(rows_v) > 20 or (isinstance(tot_r, int) and tot_r > 20)):
                folded = dict(obj)
                folded["rows"] = rows_v[:3]
                folded["rows_folded_from_history"] = True
                req_msgs[idx] = dict(req_msgs[idx])
                req_msgs[idx]["content"] = safe_json_dumps(folded)

    # Step 2: Inject transient 3-bucket claims digest ONLY into current request tail (never persisted!)
    asm = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    claim_reg = asm.get("claim_registry") if isinstance(asm.get("claim_registry"), dict) else (
        state.get("claim_registry") if isinstance(state.get("claim_registry"), dict) else {}
    )
    auto_deltas = asm.get("auto_derived_deltas") if isinstance(asm.get("auto_derived_deltas"), list) else (
        state.get("auto_derived_deltas") if isinstance(state.get("auto_derived_deltas"), list) else []
    )
    recent_deltas = asm.get("recent_step_auto_deltas") if isinstance(asm.get("recent_step_auto_deltas"), list) else None
    last_cids = asm.get("last_step_registered_claim_ids") if isinstance(asm.get("last_step_registered_claim_ids"), list) else []

    if claim_reg or auto_deltas:
        from .v70_executor_node import _build_stratified_claims_digest

        strat = _build_stratified_claims_digest(
            claim_reg,
            auto_deltas,
            registered_claims={cid: claim_reg[cid] for cid in last_cids if cid in claim_reg},
            recent_step_deltas=recent_deltas,
        )
        if any(strat.values()):
            transient_block = (
                "[TRANSIENT_STRATIFIED_CLAIMS_DIGEST | 瞬态三桶核验账本（仅本步参考，引用数值与单位请严格对齐）]\n"
                + safe_json_dumps(strat)
            )
            if reasoning_routing_active:
                last_m = dict(req_msgs[-1])
                last_m["content"] = f"{str(last_m.get('content') or '')}\n\n{transient_block}"
                req_msgs[-1] = last_m
            else:
                req_msgs.append({"role": "user", "content": transient_block})

    return req_msgs


def append_tool_result_message(
    messages: list[dict[str, Any]],
    *,
    call_id: str,
    tool_name: str,
    payload_dict: dict[str, Any] | Any,
    max_chars: int = DEFAULT_MAX_TOOL_RESULT_CHARS,
    budget_footer: str | None = None,
) -> list[dict[str, Any]]:
    """Append an immutable, bounded, valid-JSON `role='tool'` message without mutating any prior message."""
    out = list(messages or [])
    hint_text = budget_footer.strip() if isinstance(budget_footer, str) and budget_footer.strip() else ""
    if hint_text and isinstance(payload_dict, dict):
        enriched = dict(payload_dict)
        enriched["budget_hint"] = hint_text
        content = _compact_tool_payload(enriched, max_chars=max(64, int(max_chars)))
    elif hint_text:
        footer = f"\n{hint_text}"
        body_budget = max(64, int(max_chars) - len(footer))
        content = _compact_tool_payload(payload_dict, max_chars=body_budget) + footer
    else:
        content = _compact_tool_payload(payload_dict, max_chars=max(64, int(max_chars)))
    out.append(
        {
            "role": "tool",
            "tool_call_id": str(call_id),
            "name": str(tool_name),
            "content": content,
        }
    )
    return out


def record_sql_error_state(
    consecutive_sql_errors: dict[str, int] | None,
    *,
    error_signature: str | None = None,
) -> dict[str, int]:
    """Update consecutive SQL error tracker (pass `error_signature=None` to reset on SQL success)."""
    if not error_signature:
        return {}
    updated = {str(k): int(v) for k, v in (consecutive_sql_errors or {}).items()}
    sig = str(error_signature).strip()[:160]
    updated["__consecutive__"] = updated.get("__consecutive__", 0) + 1
    updated[sig] = updated.get(sig, 0) + 1
    return updated


def record_sql_batch_round(
    consecutive_sql_errors: dict[str, int] | None,
    *,
    sql_succeeded_in_round: int,
    sql_errors_in_round: list[str],
) -> dict[str, int]:
    """P0-2: 按“整批全败的 LLM 推理轮次”更新连续 SQL 报错计数。
    - 同批次中只要有 >= 1 条 SQL 成功，立即清零连续失败轮次；
    - 同批次多条并行 SQL 全败仅记 +1 轮，保证模型至少获得 2 次完整的读提示自修机会。
    """
    if int(sql_succeeded_in_round or 0) > 0:
        return {}
    clean_errs = [str(e).strip()[:160] for e in (sql_errors_in_round or []) if str(e).strip()]
    if not clean_errs:
        return dict(consecutive_sql_errors or {})
    updated = {str(k): int(v) for k, v in (consecutive_sql_errors or {}).items()}
    updated["__consecutive__"] = updated.get("__consecutive__", 0) + 1
    for sig in dict.fromkeys(clean_errs):
        updated[sig] = updated.get(sig, 0) + 1
    return updated


def _is_sql_circuit_breaker_tripped(
    consecutive_sql_errors: dict[str, int] | None,
    *,
    threshold: int = DEFAULT_SQL_ERROR_CIRCUIT_BREAKER,
) -> bool:
    if not isinstance(consecutive_sql_errors, dict) or not consecutive_sql_errors:
        return False
    for val in consecutive_sql_errors.values():
        try:
            if int(val) >= threshold:
                return True
        except (TypeError, ValueError):
            continue
    return False


def _resolve_budgets(
    effort_tier: str,
    settings: Any,
    *,
    critic_loopbacks: int = 0,
) -> tuple[int, int]:
    is_deep = effort_tier == "DEEP_DIVE"
    if is_deep:
        max_steps = int(getattr(settings, "v70_max_steps_deep_dive", 12) or 12)
        max_llm_calls = int(getattr(settings, "v70_max_llm_calls_deep_dive", 16) or 16)
    else:
        max_steps = int(getattr(settings, "v70_max_steps_standard", 8) or 8)
        max_llm_calls = int(getattr(settings, "v70_max_llm_calls_standard", 12) or 12)
    # V-72: 门禁触发有效回环至少需要 2 步（1 步补齐工具 + 1 步 propose_conclusion），每轮回环预留 +2 额度防假性 BUDGET_FREEZE
    capped_lb = min(max(0, int(critic_loopbacks or 0)), 2 if is_deep else 1)
    loopback_bonus = 2 * capped_lb
    return max(1, max_steps + loopback_bonus), max(1, max_llm_calls + loopback_bonus)


def _normalize_raw_tool_calls(raw_calls: Any) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    if not isinstance(raw_calls, list):
        return normalized
    for idx, tc in enumerate(raw_calls):
        if isinstance(tc, LLMToolCall):
            call_id = tc.call_id or f"call_{uuid.uuid4().hex[:8]}_{idx + 1}"
            name = str(tc.name or "").strip()
            args = copy.deepcopy(tc.arguments) if isinstance(tc.arguments, dict) else {}
        elif isinstance(tc, dict):
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else tc
            call_id = str(tc.get("call_id") or tc.get("id") or f"call_{uuid.uuid4().hex[:8]}_{idx + 1}")
            name = str(fn.get("name") or tc.get("name") or "").strip()
            raw_args = fn.get("arguments") if "arguments" in fn else tc.get("arguments")
            if isinstance(raw_args, dict):
                args = copy.deepcopy(raw_args)
            elif isinstance(raw_args, str) and raw_args.strip():
                try:
                    import json

                    parsed = json.loads(raw_args)
                    args = parsed if isinstance(parsed, dict) else {}
                except Exception:
                    args = {}
            else:
                args = {}
        else:
            continue
        if not name:
            continue
        normalized.append(
            {
                "call_id": call_id,
                "name": name,
                "arguments": sanitize_json_value(args),
            }
        )
    return normalized


def _sanitize_mining_leads(raw_leads: Any) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    if not isinstance(raw_leads, list):
        return out
    for item in raw_leads:
        if not isinstance(item, dict):
            continue
        label = str(item.get("label") or "").strip()
        question = str(item.get("question") or "").strip()
        if label and question:
            out.append({"label": label[:80], "question": question[:240]})
        if len(out) >= 4:
            break
    return out


def _validate_and_normalize_proposal(raw_args: dict[str, Any]) -> dict[str, Any]:
    """Validate proposal arguments through `ConclusionProposal.model_validate` cleanly."""
    payload = copy.deepcopy(raw_args) if isinstance(raw_args, dict) else {}

    raw_kind = str(payload.get("conclusion_kind") or ConclusionKind.DESCRIPTIVE_OBSERVATION.value).strip().upper()
    valid_kinds = {k.value for k in ConclusionKind}
    payload["conclusion_kind"] = raw_kind if raw_kind in valid_kinds else ConclusionKind.DESCRIPTIVE_OBSERVATION.value

    raw_points = payload.get("summary_points")
    if isinstance(raw_points, str) and raw_points.strip():
        payload["summary_points"] = [raw_points.strip()]
    elif isinstance(raw_points, list):
        payload["summary_points"] = [str(p).strip() for p in raw_points if str(p).strip()]
    else:
        payload["summary_points"] = []

    raw_pvs = payload.get("premise_verdicts")
    cleaned_pvs: list[dict[str, Any]] = []
    if isinstance(raw_pvs, list):
        valid_dirs = {"UP", "DOWN", "HIGHER", "LOWER", "EXISTS", "ZERO"}
        valid_verdicts = {"CONFIRMED", "REFUTED", "BOTH_REFUTED", "INCONCLUSIVE"}
        for idx, pv in enumerate(raw_pvs):
            if isinstance(pv, PremiseVerdict):
                cleaned_pvs.append(pv.model_dump(mode="json"))
                continue
            if not isinstance(pv, dict):
                continue
            direction = str(pv.get("expected_direction") or "EXISTS").strip().upper()
            if direction not in valid_dirs:
                direction = "EXISTS"
            verdict = str(pv.get("verdict") or "CONFIRMED").strip().upper()
            if verdict not in valid_verdicts:
                verdict = "INCONCLUSIVE"
            cleaned_pvs.append(
                {
                    "premise_id": str(pv.get("premise_id") or f"p{idx + 1}"),
                    "premise_text": str(pv.get("premise_text") or "").strip() or f"premise_{idx + 1}",
                    "expected_direction": direction,
                    "verified_claim_id": str(pv.get("verified_claim_id") or "").strip(),
                    "actual_numeric_value": pv.get("actual_numeric_value"),
                    "verdict": verdict,
                }
            )
    payload["premise_verdicts"] = cleaned_pvs

    raw_facts = payload.get("memory_facts_to_upsert")
    cleaned_facts: list[dict[str, Any]] = []
    if isinstance(raw_facts, list):
        for item in raw_facts:
            if isinstance(item, DomainFact):
                cleaned_facts.append(item.model_dump(mode="json"))
                continue
            if not isinstance(item, dict):
                continue
            if item.get("attribute") is None or item.get("value") is None:
                continue
            try:
                fact = DomainFact.model_validate(item)
                cleaned_facts.append(fact.model_dump(mode="json"))
            except Exception:
                continue
    payload["memory_facts_to_upsert"] = cleaned_facts

    payload["next_mining_leads"] = _sanitize_mining_leads(payload.get("next_mining_leads"))

    # v7.2 OPT-04: preserve & normalize 4-part causal skeleton + single-brain draft fields
    phenomenon_s = str(payload.get("phenomenon_and_scope") or "").strip()
    payload["phenomenon_and_scope"] = phenomenon_s

    raw_chain = payload.get("causal_chain_steps")
    if isinstance(raw_chain, str) and raw_chain.strip():
        payload["causal_chain_steps"] = [raw_chain.strip()]
    elif isinstance(raw_chain, list):
        payload["causal_chain_steps"] = [str(s).strip() for s in raw_chain if str(s).strip()]
    else:
        payload["causal_chain_steps"] = []

    raw_elim = payload.get("eliminated_hypotheses")
    if isinstance(raw_elim, str) and raw_elim.strip():
        payload["eliminated_hypotheses"] = [raw_elim.strip()]
    elif isinstance(raw_elim, list):
        payload["eliminated_hypotheses"] = [str(s).strip() for s in raw_elim if str(s).strip()]
    else:
        payload["eliminated_hypotheses"] = []

    payload["companion_leads_and_boundary"] = str(payload.get("companion_leads_and_boundary") or "").strip()
    payload["draft_report_markdown"] = str(payload.get("draft_report_markdown") or "").strip()
    payload["draft_chat_summary"] = str(payload.get("draft_chat_summary") or "").strip()

    # Backfill summary_points from structured causal skeleton when omitted so legacy consumers never see empty points
    if not payload["summary_points"]:
        backfill: list[str] = []
        if phenomenon_s:
            backfill.append(phenomenon_s)
        backfill.extend(payload["causal_chain_steps"][:3])
        if backfill:
            payload["summary_points"] = backfill

    validated = ConclusionProposal.model_validate(payload)
    return validated.model_dump(mode="json")


def _extract_preserved_premise_verdicts(state: dict[str, Any]) -> list[PremiseVerdict]:
    """Preserve prior valid `premise_verdicts` from `conclusion_proposal`, `state`, or prior `propose_conclusion` messages."""
    raw_candidates: list[Any] = []
    prev_prop = state.get("conclusion_proposal")
    if isinstance(prev_prop, ConclusionProposal):
        raw_candidates.extend(prev_prop.premise_verdicts)
    elif isinstance(prev_prop, dict) and isinstance(prev_prop.get("premise_verdicts"), list):
        raw_candidates.extend(prev_prop["premise_verdicts"])

    if not raw_candidates and isinstance(state.get("premise_verdicts"), list):
        raw_candidates.extend(state["premise_verdicts"])

    if not raw_candidates:
        import json

        for msg in reversed(state.get("investigator_messages") or []):
            if not isinstance(msg, dict) or msg.get("role") != "assistant":
                continue
            for tc in msg.get("tool_calls") or []:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function") if isinstance(tc.get("function"), dict) else tc
                if str(fn.get("name") or "").strip() != "propose_conclusion":
                    continue
                raw_args = fn.get("arguments")
                args_dict: dict[str, Any] | None = None
                if isinstance(raw_args, dict):
                    args_dict = raw_args
                elif isinstance(raw_args, str) and raw_args.strip():
                    try:
                        parsed = json.loads(raw_args)
                        if isinstance(parsed, dict):
                            args_dict = parsed
                    except Exception:
                        args_dict = None
                if isinstance(args_dict, dict) and isinstance(args_dict.get("premise_verdicts"), list) and args_dict["premise_verdicts"]:
                    raw_candidates.extend(args_dict["premise_verdicts"])
                    break
            if raw_candidates:
                break

    valid_dirs = {"UP", "DOWN", "HIGHER", "LOWER", "EXISTS", "ZERO"}
    valid_verdicts = {"CONFIRMED", "REFUTED", "BOTH_REFUTED", "INCONCLUSIVE"}
    preserved: list[PremiseVerdict] = []
    for idx, pv in enumerate(raw_candidates):
        if isinstance(pv, PremiseVerdict):
            preserved.append(pv.model_copy(deep=True))
            continue
        if not isinstance(pv, dict):
            continue
        direction = str(pv.get("expected_direction") or "EXISTS").strip().upper()
        if direction not in valid_dirs:
            direction = "EXISTS"
        verdict = str(pv.get("verdict") or "INCONCLUSIVE").strip().upper()
        if verdict not in valid_verdicts:
            verdict = "INCONCLUSIVE"
        try:
            preserved.append(
                PremiseVerdict(
                    premise_id=str(pv.get("premise_id") or f"p{idx + 1}"),
                    premise_text=str(pv.get("premise_text") or "").strip() or f"premise_{idx + 1}",
                    expected_direction=direction,  # type: ignore[arg-type]
                    verified_claim_id=str(pv.get("verified_claim_id") or "").strip(),
                    actual_numeric_value=pv.get("actual_numeric_value"),
                    verdict=verdict,  # type: ignore[arg-type]
                )
            )
        except Exception:
            continue
    return preserved


def _build_concise_chat_summary_from_prose(prose: str, *, max_chars: int = 400) -> str:
    """Derive a concise 3-5 bullet Chinese chat summary (<= max_chars, no em-dash) from plain assistant prose."""
    bullets: list[str] = []
    for raw_line in str(prose or "").splitlines():
        s = raw_line.strip()
        if not s or s.startswith("#") or s.startswith("|") or re.fullmatch(r"[\s|:\-]+", s):
            continue
        clean = re.sub(r"^(?:[-*•]|\d+\.)\s+", "", s).strip()
        clean = clean.replace("——", "，").replace("—", "，").strip()
        if len(clean) < 4:
            continue
        bullets.append(f"- {clean}")
        if len(bullets) >= 5:
            break
    if not bullets:
        return ""
    kept: list[str] = []
    total = 0
    for b in bullets:
        add = len(b) + (1 if kept else 0)
        if total + add <= max_chars:
            kept.append(b)
            total += add
        else:
            if not kept:
                kept.append(b[: max_chars - 1].rstrip("，,") + "。")
            break
    return "\n".join(kept)[:max_chars]


def _synthesize_fallback_proposal(
    state: dict[str, Any],
    *,
    reason: str,
    assistant_text: str = "",
) -> dict[str, Any]:
    """Synthesize a valid `ConclusionProposal` dict when LLM returns plain text or hits budget."""
    raw_prose = str(assistant_text or "").strip()
    points: list[str] = []
    if raw_prose:
        for line in raw_prose.splitlines():
            clean = line.strip().lstrip("-•* ").strip()
            if clean and not clean.startswith("#"):
                points.append(clean[:320])
            if len(points) >= 5:
                break

    if not points:
        for art in (state.get("turn_artifacts") or state.get("artifacts") or [])[-5:]:
            if isinstance(art, dict):
                hl = str(art.get("brief_highlights") or "").strip()
                if hl:
                    points.append(hl[:260])

    if not points:
        points.append(f"调查提前收口（{reason}），请基于已采集的引擎核验指标与边界说明汇总结论。")
    elif reason and reason != "plain_text_response":
        points.append(f"停止原因：{reason}")

    kind = (
        ConclusionKind.AB_EVALUATION
        if state.get("has_ab_arms") and not state.get("user_restricted_single_arm")
        else ConclusionKind.DESCRIPTIVE_OBSERVATION
    )
    preserved_verdicts = _extract_preserved_premise_verdicts(state)
    draft_md = raw_prose if raw_prose else ""
    draft_cs = _build_concise_chat_summary_from_prose(raw_prose, max_chars=400) if raw_prose else ""
    proposal = ConclusionProposal(
        conclusion_kind=kind,
        summary_points=points,
        premise_verdicts=preserved_verdicts,
        memory_facts_to_upsert=[],
        next_mining_leads=_sanitize_mining_leads(state.get("next_mining_leads")),
        draft_report_markdown=draft_md,
        draft_chat_summary=draft_cs,
    )
    return proposal.model_dump(mode="json")


def _resolve_investigator_max_tokens(settings: Any, llm_client: Any) -> int:
    """Resolve Investigator LLM `max_tokens` with a hard floor of `DEFAULT_INVESTIGATOR_MAX_TOKENS` (4096)."""
    cfg = settings if settings is not None else getattr(llm_client, "settings", None)
    raw_mt = (
        getattr(cfg, "v70_investigator_max_tokens", None)
        or getattr(cfg, "llm_max_tokens", None)
    )
    try:
        parsed = int(raw_mt) if raw_mt is not None else 0
    except (TypeError, ValueError):
        parsed = 0
    return max(DEFAULT_INVESTIGATOR_MAX_TOKENS, parsed)


def _resolve_investigator_llm_routing(
    effort_tier: str,
    settings: Any,
    llm_client: Any,
) -> tuple[str | None, float | None, bool]:
    """Resolve `(routed_model, routed_timeout_s, reasoning_routing_active)` for Node 2 Investigator.

    - When `effort_tier == "DEEP_DIVE"` and `settings.llm_reasoning_model` is configured:
      route to `(llm_reasoning_model, llm_reasoning_timeout_s, True)`.
    - When `settings.llm_model` itself is a reasoning model (e.g. `deepseek-reasoner`):
      keep default model/timeout with `reasoning_routing_active = True` so intra-turn
      `reasoning_content` is still preserved across native tool calls.
    - Otherwise (`STANDARD` tier or non-reasoning fallback): `(None, None, False)`.
    """
    cfg = settings if settings is not None else getattr(llm_client, "settings", None)
    reasoning_model = str(getattr(cfg, "llm_reasoning_model", "") or "").strip()
    default_model = str(getattr(cfg, "llm_model", "") or "").strip()
    raw_timeout = getattr(cfg, "llm_reasoning_timeout_s", None)
    reasoning_timeout: float | None = None
    if raw_timeout is not None:
        try:
            tval = float(raw_timeout)
            if tval > 0:
                reasoning_timeout = tval
        except (TypeError, ValueError):
            reasoning_timeout = None

    if effort_tier == "DEEP_DIVE" and reasoning_model:
        return reasoning_model, reasoning_timeout, True
    if default_model and is_reasoning_model(default_model):
        return None, None, True
    return None, None, False


def _call_chat_messages_compat(
    llm_client: Any,
    messages: list[dict[str, Any]],
    *,
    tools: list[dict[str, Any]],
    temperature: float,
    protocol: str,
    max_tokens: int | None = None,
    model: str | None = None,
    timeout_s: float | None = None,
    preserve_intra_turn_reasoning: bool = False,
) -> Any:
    """Call `llm_client.chat_messages`, forwarding optional kwargs only when accepted by the callable."""
    call_fn = llm_client.chat_messages
    kwargs: dict[str, Any] = {
        "tools": tools,
        "temperature": temperature,
        "protocol": protocol,
    }
    eff_max_tokens = max(DEFAULT_INVESTIGATOR_MAX_TOKENS, int(max_tokens)) if max_tokens is not None else DEFAULT_INVESTIGATOR_MAX_TOKENS
    accepts_varkw = False
    param_names: set[str] = set()
    try:
        sig = inspect.signature(call_fn)
        for pname, p in sig.parameters.items():
            param_names.add(pname)
            if p.kind == inspect.Parameter.VAR_KEYWORD:
                accepts_varkw = True
    except (TypeError, ValueError):
        accepts_varkw = False

    if accepts_varkw or "max_tokens" in param_names:
        kwargs["max_tokens"] = eff_max_tokens
    if model is not None and (accepts_varkw or "model" in param_names):
        kwargs["model"] = model
    if timeout_s is not None and (accepts_varkw or "timeout_s" in param_names):
        kwargs["timeout_s"] = timeout_s
    if preserve_intra_turn_reasoning and (accepts_varkw or "preserve_intra_turn_reasoning" in param_names):
        kwargs["preserve_intra_turn_reasoning"] = True

    return call_fn(messages, **kwargs)


def run_investigator_step(
    state: dict[str, Any],
    *,
    llm_client: Any,
    skill_registry: Any = None,
    settings: Any = None,
) -> dict[str, Any]:
    """Execute one step of the Node 2 unified investigator loop.

    - Initializes byte-locked `messages[0]` and dynamic `messages[1]` on step 0 without
      ever mutating `messages[0]` afterwards.
    - Appends `critic_feedback` from Node 4 loopbacks (stripping prior sub-turn
      `reasoning_content` at the new user boundary) and clears it in returned state delta.
    - Enforces hard step/LLM budgets and >=3 consecutive SQL error circuit breaker.
    - In `DEEP_DIVE` with `llm_reasoning_model` configured (or direct reasoning `llm_model`),
      routes to the reasoning model with `llm_reasoning_timeout_s` and preserves intra-turn
      `reasoning_content` on active `assistant(tool_calls)` messages while stripping it on
      turn close / `PROPOSE_CONCLUSION` for 0-byte checkpoint persistence.
    - Routes either to Node 3 (`pending_tool_calls` non-empty) or Node 4 (`conclusion_proposal` set).
    """
    effort_tier = str(state.get("effort_tier") or "STANDARD").strip().upper()
    if effort_tier not in ("STANDARD", "DEEP_DIVE"):
        effort_tier = "STANDARD"
    critic_loopbacks = max(0, int(state.get("critic_loopbacks") or 0))
    max_steps, max_llm_calls = _resolve_budgets(
        effort_tier,
        settings,
        critic_loopbacks=critic_loopbacks,
    )
    routed_model, routed_timeout_s, reasoning_routing_active = _resolve_investigator_llm_routing(
        effort_tier,
        settings,
        llm_client,
    )
    investigator_max_tokens = _resolve_investigator_max_tokens(settings, llm_client)

    # Copy list shallowly so caller's state is never mutated in place; messages[0] stays byte-locked.
    msgs: list[dict[str, Any]] = list(state.get("investigator_messages") or [])
    if not msgs:
        skill_index: list[dict[str, str]] | None = None
        if skill_registry is not None and callable(getattr(skill_registry, "list_skill_index", None)):
            skill_index = skill_registry.list_skill_index()
        static_prefix = build_static_system_prompt(skill_index)
        turn_ctx = build_turn_user_context(state)
        msgs = [
            {"role": "system", "content": static_prefix},
            {"role": "user", "content": turn_ctx},
        ]

    critic_feedback = state.get("critic_feedback")
    if isinstance(critic_feedback, str) and critic_feedback.strip():
        # Starting a new sub-turn via Critic Gate user message: strip any historical reasoning_content.
        msgs = strip_reasoning_content_from_messages(msgs)
        msgs.append(
            {
                "role": "user",
                "content": (
                    "【反偏差门禁回环整改指令】\n"
                    f"{critic_feedback.strip()}\n"
                    "请先执行所需补证工具；完成整改后重新调用 `propose_conclusion`，"
                    "并务必同步提交更新后的完整 `draft_report_markdown` 与精简 `draft_chat_summary`（确保与最新核验数据一致）。"
                ),
            }
        )

    steps_done = int(state.get("investigator_steps") or 0)
    llm_calls_done = int(state.get("llm_calls_count") or 0)
    asm_ctx_in = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    inv_llm_calls_done = int(
        asm_ctx_in.get("investigator_llm_calls")
        if asm_ctx_in.get("investigator_llm_calls") is not None
        else (state.get("investigator_llm_calls") or 0)
    )
    tokens_in_total = int(state.get("llm_tokens_in") or 0)
    tokens_out_total = int(state.get("llm_tokens_out") or 0)
    cache_hits_total = int(state.get("prompt_cache_hit_tokens") or 0)

    # Hard budget & consecutive SQL error circuit breaker checks.
    stop_reason: str | None = None
    if _is_sql_circuit_breaker_tripped(state.get("consecutive_sql_errors")):
        stop_reason = "sql_error_circuit_breaker_tripped"
    elif steps_done >= max_steps:
        stop_reason = f"max_steps_reached({max_steps})"
    elif llm_calls_done >= max_llm_calls:
        stop_reason = f"max_llm_calls_reached({max_llm_calls})"

    if stop_reason is not None:
        proposal_dict = _synthesize_fallback_proposal(state, reason=stop_reason)
        return {
            "investigator_messages": strip_reasoning_content_from_messages(msgs),
            "investigator_steps": steps_done,
            "llm_calls_count": llm_calls_done,
            "investigator_llm_calls": inv_llm_calls_done,
            "llm_tokens_in": tokens_in_total,
            "llm_tokens_out": tokens_out_total,
            "prompt_cache_hit_tokens": cache_hits_total,
            "critic_feedback": None,
            "pending_tool_calls": [],
            "conclusion_proposal": proposal_dict,
            "next_mining_leads": proposal_dict.get("next_mining_leads", []),
            "investigator_action": "PROPOSE_CONCLUSION",
            "circuit_breaker_reason": stop_reason,
            "investigator_budget_exhausted": True,
            "v70_effective_max_steps": max_steps,
        }

    if llm_client is None or not callable(getattr(llm_client, "chat_messages", None)):
        proposal_dict = _synthesize_fallback_proposal(state, reason="llm_client_unavailable")
        return {
            "investigator_messages": strip_reasoning_content_from_messages(msgs),
            "investigator_steps": steps_done,
            "llm_calls_count": llm_calls_done,
            "investigator_llm_calls": inv_llm_calls_done,
            "llm_tokens_in": tokens_in_total,
            "llm_tokens_out": tokens_out_total,
            "prompt_cache_hit_tokens": cache_hits_total,
            "critic_feedback": None,
            "pending_tool_calls": [],
            "conclusion_proposal": proposal_dict,
            "next_mining_leads": proposal_dict.get("next_mining_leads", []),
            "investigator_action": "PROPOSE_CONCLUSION",
            "circuit_breaker_reason": "llm_client_unavailable",
            "investigator_budget_exhausted": True,
            "v70_effective_max_steps": max_steps,
        }

    # D2: Keep persisted `msgs` byte-immutable for Prefix KV Cache; build a transient request copy
    # folding only >3-step large raw tables (>20 rows) and appending the transient 3-bucket claims digest.
    request_msgs = _prepare_llm_request_messages(
        msgs,
        state,
        reasoning_routing_active=reasoning_routing_active,
    )

    response = _call_chat_messages_compat(
        llm_client,
        request_msgs,
        tools=V70_TOOL_SCHEMAS,
        temperature=0.0,
        protocol="auto",
        max_tokens=investigator_max_tokens,
        model=routed_model,
        timeout_s=routed_timeout_s,
        preserve_intra_turn_reasoning=reasoning_routing_active,
    )

    if response is None:
        proposal_dict = _synthesize_fallback_proposal(state, reason="llm_returned_none")
        return {
            "investigator_messages": strip_reasoning_content_from_messages(msgs),
            "investigator_steps": steps_done + 1,
            "llm_calls_count": llm_calls_done + 1,
            "investigator_llm_calls": inv_llm_calls_done + 1,
            "llm_tokens_in": tokens_in_total,
            "llm_tokens_out": tokens_out_total,
            "prompt_cache_hit_tokens": cache_hits_total,
            "critic_feedback": None,
            "pending_tool_calls": [],
            "conclusion_proposal": proposal_dict,
            "next_mining_leads": proposal_dict.get("next_mining_leads", []),
            "investigator_action": "PROPOSE_CONCLUSION",
            "circuit_breaker_reason": "llm_returned_none",
            "investigator_budget_exhausted": True,
            "v70_effective_max_steps": max_steps,
        }

    if isinstance(response, LLMMessageResponse):
        resp_content = str(response.content or "")
        raw_tcs = response.tool_calls
        raw_rc = response.reasoning_content
        t_in = int(response.tokens_in or 0)
        t_out = int(response.tokens_out or 0)
        t_cache = int(response.prompt_cache_hit_tokens or 0)
    elif isinstance(response, dict):
        resp_content = str(response.get("content") or "")
        raw_tcs = response.get("tool_calls") or []
        raw_rc = response.get("reasoning_content")
        t_in = int(response.get("tokens_in") or 0)
        t_out = int(response.get("tokens_out") or 0)
        t_cache = int(response.get("prompt_cache_hit_tokens") or 0)
    else:
        resp_content = str(getattr(response, "content", "") or "")
        raw_tcs = getattr(response, "tool_calls", []) or []
        raw_rc = getattr(response, "reasoning_content", None)
        t_in = int(getattr(response, "tokens_in", 0) or 0)
        t_out = int(getattr(response, "tokens_out", 0) or 0)
        t_cache = int(getattr(response, "prompt_cache_hit_tokens", 0) or 0)

    resp_reasoning_content = raw_rc if isinstance(raw_rc, str) and raw_rc != "" else None
    normalized_calls = _normalize_raw_tool_calls(raw_tcs)

    # Keep `reasoning_content` on active intra-turn `assistant(tool_calls)` ONLY when reasoning
    # routing is active (OPT-08 / Gate D); strip completely in non-reasoning mode & on turn close.
    assistant_msg: dict[str, Any] = {
        "role": "assistant",
        "content": resp_content,
    }
    if normalized_calls:
        assistant_msg["tool_calls"] = [
            {
                "id": tc["call_id"],
                "type": "function",
                "function": {
                    "name": tc["name"],
                    "arguments": safe_json_dumps(tc["arguments"]),
                },
            }
            for tc in normalized_calls
        ]
        if reasoning_routing_active and resp_reasoning_content is not None:
            assistant_msg["reasoning_content"] = resp_reasoning_content
    msgs.append(assistant_msg)

    next_steps = steps_done + 1
    next_llm_calls = llm_calls_done + 1
    next_inv_llm_calls = inv_llm_calls_done + 1
    next_tokens_in = tokens_in_total + max(0, t_in)
    next_tokens_out = tokens_out_total + max(0, t_out)
    next_cache_hits = cache_hits_total + max(0, t_cache)

    # Check if `propose_conclusion` was called.
    conclusion_call = next(
        (tc for tc in normalized_calls if tc["name"] == "propose_conclusion"),
        None,
    )
    if conclusion_call is not None:
        proposal_dict = _validate_and_normalize_proposal(conclusion_call["arguments"])
        # Maintain valid OpenAI tool_call -> tool message pairing in case Node 4 loops back!
        for tc in normalized_calls:
            ack_payload = (
                {"status": "submitted_to_critic_gate", "conclusion_kind": proposal_dict["conclusion_kind"]}
                if tc["name"] == "propose_conclusion"
                else {"status": "deferred_due_to_propose_conclusion"}
            )
            msgs = append_tool_result_message(
                msgs,
                call_id=tc["call_id"],
                tool_name=tc["name"],
                payload_dict=ack_payload,
            )
        # Strip reasoning_content at sub-turn close so checkpoints carry 0 B of CoT
        # (any Critic Gate loopback starts a new user sub-turn anyway).
        return {
            "investigator_messages": strip_reasoning_content_from_messages(msgs),
            "investigator_steps": next_steps,
            "llm_calls_count": next_llm_calls,
            "investigator_llm_calls": next_inv_llm_calls,
            "llm_tokens_in": next_tokens_in,
            "llm_tokens_out": next_tokens_out,
            "prompt_cache_hit_tokens": next_cache_hits,
            "critic_feedback": None,
            "pending_tool_calls": [],
            "conclusion_proposal": proposal_dict,
            "next_mining_leads": proposal_dict.get("next_mining_leads", []),
            "investigator_action": "PROPOSE_CONCLUSION",
            "investigator_budget_exhausted": False,
            "v70_effective_max_steps": max_steps,
        }

    # Regular tool calls -> route to Node 3 deterministic executor (intra-turn CoT preserved when active).
    if normalized_calls:
        return {
            "investigator_messages": msgs,
            "investigator_steps": next_steps,
            "llm_calls_count": next_llm_calls,
            "investigator_llm_calls": next_inv_llm_calls,
            "llm_tokens_in": next_tokens_in,
            "llm_tokens_out": next_tokens_out,
            "prompt_cache_hit_tokens": next_cache_hits,
            "critic_feedback": None,
            "pending_tool_calls": normalized_calls,
            "conclusion_proposal": None,
            "investigator_action": "EXECUTE_TOOLS",
            "investigator_budget_exhausted": False,
            "v70_effective_max_steps": max_steps,
        }

    # Plain text response with no tool calls -> synthesize ConclusionProposal and route to Node 4.
    proposal_dict = _synthesize_fallback_proposal(
        state,
        reason="plain_text_response",
        assistant_text=resp_content,
    )
    return {
        "investigator_messages": strip_reasoning_content_from_messages(msgs),
        "investigator_steps": next_steps,
        "llm_calls_count": next_llm_calls,
        "investigator_llm_calls": next_inv_llm_calls,
        "llm_tokens_in": next_tokens_in,
        "llm_tokens_out": next_tokens_out,
        "prompt_cache_hit_tokens": next_cache_hits,
        "critic_feedback": None,
        "pending_tool_calls": [],
        "conclusion_proposal": proposal_dict,
        "next_mining_leads": proposal_dict.get("next_mining_leads", []),
        "investigator_action": "PROPOSE_CONCLUSION",
        "investigator_budget_exhausted": False,
        "v70_effective_max_steps": max_steps,
    }


__all__ = [
    "DEFAULT_MAX_TOOL_RESULT_CHARS",
    "DEFAULT_SQL_ERROR_CIRCUIT_BREAKER",
    "V70_TOOL_SCHEMAS",
    "append_tool_result_message",
    "build_static_system_prompt",
    "build_turn_user_context",
    "is_carried_confounder_audit_applicable",
    "record_sql_batch_round",
    "record_sql_error_state",
    "run_investigator_step",
    "strip_reasoning_content_from_messages",
]
