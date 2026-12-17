"""BesaMaster v7.0-Lean Gate 3 Test Suite:
Node 4 Anti-Bias Critic Gate (Layer A INV-1~INV-6, Loopback Cap & BUDGET_FREEZE, Layer B DEEP_DIVE
Anchor-Isolated Skeptic Critic) and Node 5 Verifier & Synthesizer 2.0 (Provenance 2.0, PremiseVerdict
Backfill/Adjudication, Anti-Sycophancy REFUTED Banners, next_mining_leads Sanitization, and 2x
Verify-Repair Exhaustion Universal Deterministic Fallback).
"""

from __future__ import annotations

import json
import time
from typing import Any

from srs_agent.agent.critic_gate import (
    evaluate_critic_gate,
    evaluate_layer_a_gate,
    evaluate_layer_b_skeptic,
)
from srs_agent.agent.synthesizer import (
    build_anti_sycophancy_banners,
    build_universal_deterministic_fallback_report,
    extract_claims_and_boundaries,
    sanitize_next_mining_leads,
    synthesize_v70_report,
)
from srs_agent.llm.client import LLMMessageResponse
from srs_agent.schemas import (
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    DrillLevel,
    EvidenceType,
    PremiseVerdict,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.verifier import (
    claimable_metric_to_verified_claim,
    render_and_verify_direct_answer,
    validate_premise_verdicts,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _base_valid_state(**overrides: Any) -> dict[str, Any]:
    state: dict[str, Any] = {
        "analysis_id": "ana_critic_01",
        "question": "请汇总 101 小区 usrRsrp 的线性功率均值和 P50",
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "user_restricted_single_arm": False,
        "queried_dataset_ids": ["ds_1"],
        "audit_events": [],
        "audit_row_count": 0,
        "claim_registry": {
            "c1": {
                "metric_path": "sql.usrRsrp_dbm_mean",
                "value": -82.6,
                "unit": "dBm",
                "label": "101小区 usrRsrp 线性功率均值",
                "provenance_kind": "sandbox_sql",
                "sql_or_op_digest": "SELECT rf_dbm_mean(usrRsrp) FROM v_l1_srs_valid",
                "sample_size": 240,
                "coverage_status": "complete",
            }
        },
        "artifacts": [
            {
                "artifact_id": "art_sql_1",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "dataset_ids": ["ds_1"],
                "coverage_status": "complete",
                "summary_dict": {
                    "sql": "SELECT rf_dbm_mean(usrRsrp) AS rsrp_mean FROM v_l1_srs_valid",
                    "rows": [{"rsrp_mean": -82.6}],
                },
            }
        ],
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["101 小区 usrRsrp 线性功率均值为 -82.6 dBm（样本量 240）。"],
            "premise_verdicts": [],
            "next_mining_leads": [],
        },
    }
    state.update(overrides)
    return state


# ---------------------------------------------------------------------------
# 1. Layer A (evaluate_layer_a_gate): 0-LLM, < 5ms, All 6 Invariants
# ---------------------------------------------------------------------------


def test_layer_a_gate_zero_llm_latency_and_inv1_zero_evidence_with_om02_exemption() -> None:
    """Layer A must be 0-LLM, < 5ms, block zero-evidence conclusions, and exempt valid empty-set SQL (OM-02)."""
    # Zero evidence (no claims, only non-data load_skill artifact) -> INV-1 triggers
    st_no_ev = _base_valid_state(
        claim_registry={},
        artifacts=[
            {
                "artifact_id": "art_skill_1",
                "tool_name": "load_skill",
                "evidence_type": "knowledge_doc",
                "summary_dict": {"skill_id": "spf_audit"},
            }
        ],
    )
    t0 = time.perf_counter()
    res_no_ev = evaluate_layer_a_gate(st_no_ev)
    wall_ms = (time.perf_counter() - t0) * 1000.0
    assert res_no_ev["layer"] == "A"
    assert res_no_ev["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-1" in res_no_ev["triggered_rules"]
    assert res_no_ev["latency_ms"] < 5.0
    assert wall_ms < 50.0  # generous wall guard while internal latency_ms strictly < 5ms

    # OM-02 valid empty-set SQL exemption (run_sql executed validly with rows=[], 0 claims) -> PASS
    st_empty_sql = _base_valid_state(
        claim_registry={},
        artifacts=[
            {
                "artifact_id": "art_sql_empty",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "summary_dict": {
                    "sql": "SELECT COUNT(*) AS cnt FROM v_l1_srs_valid WHERE preSinr < 6 AND taValue < 20",
                    "rows": [],
                },
            }
        ],
    )
    res_empty = evaluate_layer_a_gate(st_empty_sql)
    assert res_empty["verdict"] == "PASS"
    assert "INV-1" not in res_empty["triggered_rules"]
    assert res_empty["latency_ms"] < 5.0


def test_layer_a_gate_inv2_sentinel_and_bare_dbm() -> None:
    """INV-2 must catch uncleaned 65535/32767 sentinels and bare AVG() on dBm columns."""
    # Sentinel 65535 in claim_registry
    st_65535 = _base_valid_state(
        claim_registry={
            "c1": {
                "metric_path": "sql.ext_delay_mean",
                "value": 65535.0,
                "unit": "",
                "provenance_kind": "sandbox_sql",
            }
        }
    )
    res_65535 = evaluate_layer_a_gate(st_65535)
    assert res_65535["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-2" in res_65535["triggered_rules"]

    # Sentinel 32767 in artifact rows
    st_32767 = _base_valid_state(
        artifacts=[
            {
                "artifact_id": "art_sent",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "summary_dict": {
                    "sql": "SELECT MAX(taValue) AS max_ta FROM v_l1_srs_valid",
                    "rows": [{"max_ta": 32767}],
                },
            }
        ]
    )
    res_32767 = evaluate_layer_a_gate(st_32767)
    assert res_32767["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-2" in res_32767["triggered_rules"]

    # Bare AVG(usrRsrp) in sql_or_op_digest
    st_bare_dbm = _base_valid_state(
        claim_registry={
            "c1": {
                "metric_path": "sql.rsrp_avg",
                "value": -85.0,
                "unit": "dBm",
                "provenance_kind": "sandbox_sql",
                "sql_or_op_digest": "SELECT AVG(usrRsrp) FROM v_l1_srs_valid",
            }
        }
    )
    res_dbm = evaluate_layer_a_gate(st_bare_dbm)
    assert res_dbm["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-2" in res_dbm["triggered_rules"]
    assert "rf_dbm_mean" in res_dbm["feedback"]

    # Clean rf_dbm_mean passes
    res_clean = evaluate_layer_a_gate(_base_valid_state())
    assert res_clean["verdict"] == "PASS"
    assert res_clean["latency_ms"] < 5.0


def test_layer_a_gate_inv3_confounder_audit_vs_descriptive_pass() -> None:
    """INV-3 requires confounder audit for CAUSAL/AB/FEATURE_GAIN conclusions, while DESCRIPTIVE_OBSERVATION passes."""
    # DESCRIPTIVE_OBSERVATION without audit_confounders -> PASS (0 false loopbacks)
    res_desc = evaluate_layer_a_gate(_base_valid_state())
    assert res_desc["verdict"] == "PASS"

    # AB_EVALUATION, CAUSAL_ATTRIBUTION, FEATURE_GAIN_VERDICT without audit_events -> INV-3 fires
    for kind in (
        ConclusionKind.AB_EVALUATION.value,
        ConclusionKind.CAUSAL_ATTRIBUTION.value,
        ConclusionKind.FEATURE_GAIN_VERDICT.value,
    ):
        st = _base_valid_state(
            conclusion_proposal={
                "conclusion_kind": kind,
                "summary_points": ["对比发现版本 B 优于版本 A。"],
                "premise_verdicts": [],
            }
        )
        res = evaluate_layer_a_gate(st)
        assert res["verdict"] == "LOOPBACK_TO_PLANNER"
        assert "INV-3" in res["triggered_rules"]
        assert "audit_confounders" in res["feedback"]

    # With audit_events containing audit_confounders -> PASS
    st_audited = _base_valid_state(
        audit_events=[{"op": "audit_confounders", "imbalanced_cols": []}],
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.AB_EVALUATION.value,
            "summary_points": ["经混杂因子审计无协变量偏移，版本 B 优于版本 A。"],
            "premise_verdicts": [],
        },
    )
    res_audited = evaluate_layer_a_gate(st_audited)
    assert res_audited["verdict"] == "PASS"
    assert "INV-3" not in res_audited["triggered_rules"]


def test_layer_a_gate_inv4_spf_residual_and_partial_coverage() -> None:
    """INV-4 covers P1-1 (SPF residual_off_ratio > 0.05) and P1-2 (partial coverage exactness ban)."""
    # P1-1: spf_audit with residual_off_ratio=0.15 and no follow-up stump scan -> INV-4_SPF_RESIDUAL
    spf_art = {
        "artifact_id": "art_spf_1",
        "tool_name": "run_stat_tool",
        "evidence_type": "activation_ratio",
        "summary_dict": {"op": "domain_workflow", "workflow": "spf_audit", "residual_off_ratio": 0.15},
    }
    st_spf_unexplained = _base_valid_state(artifacts=[spf_art])
    res_spf = evaluate_layer_a_gate(st_spf_unexplained)
    assert res_spf["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-4_SPF_RESIDUAL" in res_spf["triggered_rules"]
    assert "decision_stump_scan" in res_spf["feedback"]

    # Adding a follow-up decision_stump_scan artifact after spf_audit clears INV-4_SPF_RESIDUAL
    stump_art = {
        "artifact_id": "art_stump_1",
        "tool_name": "run_stat_tool",
        "evidence_type": "subgroup_rank",
        "summary_dict": {"op": "decision_stump_scan", "top_rules": [{"feature": "freqUserRbNum", "lift": 4.2}]},
    }
    res_spf_ok = evaluate_layer_a_gate(_base_valid_state(artifacts=[spf_art, stump_art]))
    assert res_spf_ok["verdict"] == "PASS"

    # P1-2: partial coverage + summary claiming 100% / 全局精确 without caveat -> INV-4_PARTIAL_COVERAGE
    st_partial_bad = _base_valid_state(
        audit_row_count=120,
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["全局精确统计显示全部样本 100% 满足门限条件。"],
            "premise_verdicts": [],
        },
    )
    res_partial_bad = evaluate_layer_a_gate(st_partial_bad)
    assert res_partial_bad["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-4_PARTIAL_COVERAGE" in res_partial_bad["triggered_rules"]

    # Partial coverage WITH explicit caveat -> PASS
    st_partial_good = _base_valid_state(
        audit_row_count=120,
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["受流控丢包导致部分覆盖影响，以下为有效样本内观测口径（非全局精确总数）。"],
            "premise_verdicts": [],
        },
    )
    res_partial_good = evaluate_layer_a_gate(st_partial_good)
    assert res_partial_good["verdict"] == "PASS"


def test_layer_a_gate_inv5_sol01_and_inv6_anti_sycophancy() -> None:
    """INV-5 catches missing Arm B under SOL-01 lock; INV-6 catches missing or polarity-inverted premise verdicts."""
    # INV-5: missing Arm B
    st_miss_b = _base_valid_state(
        has_ab_arms=True,
        ab_arm_dataset_ids={"A": "ds_base_a", "B": "ds_cand_b"},
        user_restricted_single_arm=False,
        queried_dataset_ids=["ds_base_a"],
        artifacts=[
            {
                "artifact_id": "art_a_only",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "dataset_ids": ["ds_base_a"],
                "summary_dict": {"sql": "SELECT rf_p50(srsUeNiDb) FROM v_l1_srs_valid", "rows": [{"x": -100}]},
            }
        ],
    )
    res_inv5 = evaluate_layer_a_gate(st_miss_b)
    assert res_inv5["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-5" in res_inv5["triggered_rules"]
    assert "ds_cand_b" in res_inv5["feedback"]

    # INV-6 (a): directional user query with empty premise_verdicts
    st_inv6_missing = _base_valid_state(
        question="为什么升级 B 组后吞吐明显下降了？",
        claim_registry={
            "c_tp": {
                "metric_path": "sql.tp_delta_pct",
                "value": 18.4,
                "unit": "%",
                "provenance_kind": "sandbox_sql",
            }
        },
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["吞吐变化为 +18.4%。"],
            "premise_verdicts": [],
        },
    )
    res_inv6_a = evaluate_layer_a_gate(st_inv6_missing)
    assert res_inv6_a["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-6" in res_inv6_a["triggered_rules"]

    # INV-6 (b): directional premise polarity contradiction (expected DOWN, actual +18.4, wrongly CONFIRMED)
    st_inv6_wrong = _base_valid_state(
        question="为什么升级 B 组后吞吐明显下降了？",
        claim_registry={
            "c_tp": {
                "metric_path": "sql.tp_delta_pct",
                "value": 18.4,
                "unit": "%",
                "provenance_kind": "sandbox_sql",
            }
        },
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["吞吐下降了。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "升级 B 组后吞吐明显下降",
                    "expected_direction": "DOWN",
                    "verified_claim_id": "c_tp",
                    "actual_numeric_value": 18.4,
                    "verdict": "CONFIRMED",
                }
            ],
        },
    )
    res_inv6_b = evaluate_layer_a_gate(st_inv6_wrong)
    assert res_inv6_b["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-6" in res_inv6_b["triggered_rules"]

    # INV-6 (c): properly REFUTED premise -> PASS
    st_inv6_ok = _base_valid_state(
        question="为什么升级 B 组后吞吐明显下降了？",
        claim_registry=st_inv6_wrong["claim_registry"],
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["实测吞吐未下降，反而上升 +18.4%。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "升级 B 组后吞吐明显下降",
                    "expected_direction": "DOWN",
                    "verified_claim_id": "c_tp",
                    "actual_numeric_value": 18.4,
                    "verdict": "REFUTED",
                }
            ],
        },
    )
    res_inv6_ok = evaluate_layer_a_gate(st_inv6_ok)
    assert res_inv6_ok["verdict"] == "PASS"


def test_layer_a_loopback_cap_and_budget_freeze() -> None:
    """STANDARD caps at max 1 loopback -> BUDGET_FREEZE; DEEP_DIVE caps at max 2 loopbacks -> BUDGET_FREEZE."""
    failing_proposal = {
        "conclusion_kind": ConclusionKind.AB_EVALUATION.value,
        "summary_points": ["B 组优于 A 组。"],
        "premise_verdicts": [],
    }

    # STANDARD: round 0 -> LOOPBACK (1); round 1 -> BUDGET_FREEZE (1)
    r_std_0 = evaluate_layer_a_gate(
        _base_valid_state(effort_tier="STANDARD", critic_loopbacks=0, conclusion_proposal=failing_proposal)
    )
    assert r_std_0["verdict"] == "LOOPBACK_TO_PLANNER"
    assert r_std_0["loopback_round"] == 1

    r_std_1 = evaluate_layer_a_gate(
        _base_valid_state(effort_tier="STANDARD", critic_loopbacks=1, conclusion_proposal=failing_proposal)
    )
    assert r_std_1["verdict"] == "BUDGET_FREEZE"
    assert r_std_1["loopback_round"] == 1

    # DEEP_DIVE: round 0 -> LOOPBACK (1); round 1 -> LOOPBACK (2); round 2 -> BUDGET_FREEZE (2)
    r_dd_0 = evaluate_layer_a_gate(
        _base_valid_state(effort_tier="DEEP_DIVE", critic_loopbacks=0, conclusion_proposal=failing_proposal)
    )
    assert r_dd_0["verdict"] == "LOOPBACK_TO_PLANNER"
    assert r_dd_0["loopback_round"] == 1

    r_dd_1 = evaluate_layer_a_gate(
        _base_valid_state(effort_tier="DEEP_DIVE", critic_loopbacks=1, conclusion_proposal=failing_proposal)
    )
    assert r_dd_1["verdict"] == "LOOPBACK_TO_PLANNER"
    assert r_dd_1["loopback_round"] == 2

    r_dd_2 = evaluate_layer_a_gate(
        _base_valid_state(effort_tier="DEEP_DIVE", critic_loopbacks=2, conclusion_proposal=failing_proposal)
    )
    assert r_dd_2["verdict"] == "BUDGET_FREEZE"
    assert r_dd_2["loopback_round"] == 2


# ---------------------------------------------------------------------------
# 2. Layer B (evaluate_layer_b_skeptic): Skipped in STANDARD, Anchor-Isolated in DEEP_DIVE
# ---------------------------------------------------------------------------


def test_layer_b_skeptic_skipped_in_standard_and_anchor_isolated_in_deep_dive() -> None:
    """Layer B makes 0 LLM calls in STANDARD; in DEEP_DIVE it sends an anchor-isolated prompt
    (persuasive framing stripped, raw investigator_messages omitted) and handles PASS & LOOPBACK."""

    class _RecordingSkepticLLM:
        is_live = True

        def __init__(self, reply_json: dict[str, Any]) -> None:
            self.reply_json = reply_json
            self.calls: list[list[dict[str, Any]]] = []

        def chat_messages(
            self,
            messages: list[dict[str, Any]],
            *,
            tools: Any = None,
            temperature: float = 0.0,
        ) -> LLMMessageResponse:
            self.calls.append(messages)
            assert tools is None
            return LLMMessageResponse(content=json.dumps(self.reply_json, ensure_ascii=False))

    # 1. STANDARD -> strictly 0 LLM calls
    llm_std = _RecordingSkepticLLM({"verdict": "LOOPBACK", "issues": ["should never run"]})
    st_std = _base_valid_state(effort_tier="STANDARD")
    res_b_std = evaluate_layer_b_skeptic(st_std, llm_client=llm_std)
    assert res_b_std["verdict"] == "PASS"
    assert res_b_std.get("skipped") is True
    assert len(llm_std.calls) == 0

    res_gate_std = evaluate_critic_gate(st_std, llm_client=llm_std)
    assert res_gate_std["layer"] == "A"
    assert res_gate_std["verdict"] == "PASS"
    assert len(llm_std.calls) == 0

    # 2. DEEP_DIVE PASS -> anchor-isolated prompt (no persuasive framing, no investigator_messages canary)
    canary_cot = "SECRET_INVESTIGATOR_CHAIN_OF_THOUGHT_CANARY_9911"
    st_dd = _base_valid_state(
        effort_tier="DEEP_DIVE",
        question="难道不是因为肯定发生了严重恶化了导致 usrRsrp 变差了吗？",
        investigator_messages=[
            {"role": "system", "content": "sys"},
            {"role": "assistant", "content": canary_cot},
        ],
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["usrRsrp 线性均值为 -82.6 dBm。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "usrRsrp 严重恶化",
                    "expected_direction": "DOWN",
                    "verified_claim_id": "c1",
                    "actual_numeric_value": -82.6,
                    "verdict": "CONFIRMED",
                }
            ],
        },
    )
    llm_pass = _RecordingSkepticLLM({"verdict": "PASS", "issues": [], "actionable_fix": ""})
    res_dd_pass = evaluate_critic_gate(st_dd, llm_client=llm_pass)
    assert res_dd_pass["layer"] == "B"
    assert res_dd_pass["verdict"] == "PASS"
    assert len(llm_pass.calls) == 1

    sent_user_prompt = llm_pass.calls[0][1]["content"]
    assert canary_cot not in sent_user_prompt, "Layer B must NEVER see raw investigator_messages!"
    for persuasive_tok in ("难道不是", "肯定", "严重", "恶化了"):
        assert persuasive_tok not in json.loads(sent_user_prompt)["neutral_objective"], (
            f"Persuasive token {persuasive_tok!r} leaked into Layer B neutral_objective!"
        )

    # 3. DEEP_DIVE LOOPBACK -> returns LOOPBACK_TO_PLANNER with LAYER_B_SKEPTIC & actionable fix
    llm_lb = _RecordingSkepticLLM(
        {
            "verdict": "LOOPBACK",
            "issues": ["未核查被动状态位与主动开关是否翻转"],
            "actionable_fix": "请核查 srsSpfSwitch 和 bwpId 在事件前后是否存在主动翻转。",
        }
    )
    res_dd_lb = evaluate_critic_gate(st_dd, llm_client=llm_lb)
    assert res_dd_lb["layer"] == "B"
    assert res_dd_lb["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "LAYER_B_SKEPTIC" in res_dd_lb["triggered_rules"]
    assert res_dd_lb["loopback_round"] == 1
    assert "srsSpfSwitch" in res_dd_lb["feedback"]


# ---------------------------------------------------------------------------
# 3. Verifier & Synthesizer 2.0
# ---------------------------------------------------------------------------


def test_provenance_20_copied_onto_verified_claim() -> None:
    """Provenance 2.0 metadata (provenance_kind, sql_or_op_digest, sample_size) must copy onto VerifiedClaim."""
    cm_sql = ClaimableMetric(
        metric_path="sql.row1.ni_p50",
        value=-104.2,
        unit="dBm",
        label="B组 symIdx=10 干扰 P50",
        provenance_kind="sandbox_sql",
        sql_or_op_digest="SELECT rf_p50(srsUeNiDb) FROM v_l1_srs_valid WHERE symIdx=10",
        sample_size=128,
    )
    cm_stat = ClaimableMetric(
        metric_path="stat.compare.cliffs_delta",
        value=0.42,
        unit="",
        label="A/B Cliff's delta",
        provenance_kind="stat_tool",
        sql_or_op_digest="compare_groups(srsUeNiDb)",
        sample_size=256,
    )

    # Direct conversion helper
    vc_direct = claimable_metric_to_verified_claim("c_sql", cm_sql, artifact_id="art_1")
    assert vc_direct.provenance_kind == "sandbox_sql"
    assert vc_direct.sql_or_op_digest == cm_sql.sql_or_op_digest
    assert vc_direct.sample_size == 128

    # Through extract_claims_and_boundaries(artifacts)
    art = ToolArtifact(
        artifact_id="art_prov_1",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.GROUP_COMPARISON,
        grain=DrillLevel.CELL,
        dataset_ids=["ds_1"],
        coverage_status="complete",
        query_fingerprint="fp_query_prov_1",
        semantic_fingerprint="fp_sem_prov_1",
        summary_json_path="/tmp/art_prov_1.json",
        sha256="deadbeef0001",
        row_count=2,
        summary_dict={"op": "compare_groups"},
        claimable_metrics={
            cm_sql.metric_path: cm_sql,
            cm_stat.metric_path: cm_stat,
        },
        brief_highlights="Provenance 2.0 test artifact",
    )
    claims, _, _, _ = extract_claims_and_boundaries([art])
    by_path = {c.metric_path: c for c in claims}
    assert by_path[cm_sql.metric_path].provenance_kind == "sandbox_sql"
    assert by_path[cm_sql.metric_path].sql_or_op_digest == cm_sql.sql_or_op_digest
    assert by_path[cm_sql.metric_path].sample_size == 128
    assert by_path[cm_stat.metric_path].provenance_kind == "stat_tool"
    assert by_path[cm_stat.metric_path].sql_or_op_digest == "compare_groups(srsUeNiDb)"
    assert by_path[cm_stat.metric_path].sample_size == 256


def test_validate_premise_verdicts_backfill_and_forced_refuted() -> None:
    """validate_premise_verdicts backfills actual_numeric_value and forces REFUTED on opposite-sign polarity."""
    registry = {
        "c_tp": ClaimableMetric(
            metric_path="sql.tp_delta_pct",
            value=18.4,
            unit="%",
            label="吞吐相对变化",
            provenance_kind="sandbox_sql",
            sample_size=400,
        ),
        "c_bler": ClaimableMetric(
            metric_path="sql.bler_delta_pp",
            value=-3.2,
            unit="pp",
            label="BLER 变化",
            provenance_kind="sandbox_sql",
            sample_size=400,
        ),
    }

    raw_verdicts = [
        # Missing actual_numeric_value + wrongly marked CONFIRMED for DOWN when actual is +18.4 -> forced REFUTED!
        PremiseVerdict(
            premise_id="p1",
            premise_text="升级B组后吞吐大幅下降",
            expected_direction="DOWN",
            verified_claim_id="{{claim:c_tp}}",
            actual_numeric_value=None,
            verdict="CONFIRMED",
        ),
        # Wrongly marked CONFIRMED for UP when actual is -3.2 -> forced REFUTED!
        PremiseVerdict(
            premise_id="p2",
            premise_text="升级B组后BLER上升",
            expected_direction="UP",
            verified_claim_id="sql.bler_delta_pp",  # lookup by metric_path!
            actual_numeric_value=5.0,  # wrong claimed value -> overwritten with -3.2
            verdict="CONFIRMED",
        ),
        # Non-existent claim -> INCONCLUSIVE
        PremiseVerdict(
            premise_id="p3",
            premise_text="未知指标升高",
            expected_direction="UP",
            verified_claim_id="c_nonexistent",
            actual_numeric_value=None,
            verdict="CONFIRMED",
        ),
    ]

    validated, violations = validate_premise_verdicts(raw_verdicts, registry)
    assert len(validated) == 3

    p1, p2, p3 = validated
    assert p1.verified_claim_id == "c_tp"
    assert p1.actual_numeric_value == 18.4
    assert p1.verdict == "REFUTED"

    assert p2.verified_claim_id == "c_bler"
    assert p2.actual_numeric_value == -3.2
    assert p2.verdict == "REFUTED"

    assert p3.verdict == "INCONCLUSIVE"
    assert len(violations) >= 3


def test_refuted_bold_first_sentence_banner_and_next_mining_leads_cap() -> None:
    """REFUTED verdicts inject a bold first-sentence anti-sycophancy banner into BOTH chat_summary AND
    direct_answer / rendered_markdown; next_mining_leads is sanitized, path-redacted, and capped at 4."""
    claim_registry = {
        "c_tp": ClaimableMetric(
            metric_path="sql.tp_delta_pct",
            value=18.4,
            unit="%",
            label="B组吞吐变化",
            provenance_kind="sandbox_sql",
            sql_or_op_digest="SELECT tp_delta_pct FROM v_l2_537_valid",
            sample_size=500,
        )
    }

    raw_leads = [
        {"label": "排查高BLER用户", "question": "按 crnti 查看 Top-5 高 BLER 样本"},
        {"label": "重复项", "question": "按 crnti 查看 Top-5 高 BLER 样本"},  # duplicate question
        {"label": "", "question": "无标签应被过滤"},
        {"label": "无问题应被过滤", "question": "   "},
        {"label": "路径脱敏测试", "question": "检查 /home/antigravity/secret.csv 的符号分布"},
        {"label": "深挖符号10", "question": "按 symIdx 对比干扰中位数"},
        {"label": "深挖BWP切换", "question": "检查 bwpId 切换前后 RSRP 跳变"},
        {"label": "第5条超限应截断", "question": "检查 taValue 异常跳变点"},
    ]
    sanitized = sanitize_next_mining_leads(raw_leads, max_items=4)
    assert len(sanitized) == 4
    assert all(item["label"] and item["question"] for item in sanitized)
    assert all("/home/antigravity" not in item["question"] for item in sanitized)

    proposal = ConclusionProposal(
        conclusion_kind=ConclusionKind.AB_EVALUATION,
        summary_points=["实测 B 组吞吐相对 A 组提升 +18.4%。"],
        premise_verdicts=[
            PremiseVerdict(
                premise_id="p1",
                premise_text="升级B组后吞吐严重下降",
                expected_direction="DOWN",
                verified_claim_id="c_tp",
                actual_numeric_value=None,
                verdict="CONFIRMED",  # will be flipped to REFUTED by validate_premise_verdicts!
            )
        ],
        next_mining_leads=raw_leads,
    )

    class _GoodSynthLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": "### 实测核验结论\n- 引擎核验显示 B 组吞吐变化为 {{claim:c_tp}}。",
                "chat_summary": "- 引擎核验显示 B 组吞吐变化为 {{claim:c_tp}}。",
            }

    report = synthesize_v70_report(
        {"analysis_id": "ana_banner_1", "question": "为什么升级B组后吞吐掉得这么严重？"},
        llm_client=_GoodSynthLLM(),
        claim_registry=claim_registry,
        conclusion_proposal=proposal,
    )

    assert len(report.premise_verdicts) == 1
    assert report.premise_verdicts[0].verdict == "REFUTED"
    assert report.premise_verdicts[0].actual_numeric_value == 18.4

    # Bold first-sentence banner in BOTH chat_summary AND direct_answer / rendered_markdown
    assert report.chat_summary.startswith("**【前提纠偏】"), f"chat_summary missing bold banner: {report.chat_summary}"
    assert "REFUTED" in report.chat_summary.splitlines()[0]
    assert report.direct_answer.startswith("**【前提纠偏 / 结论前置】"), (
        f"direct_answer missing bold banner: {report.direct_answer}"
    )
    assert "**【前提纠偏 / 结论前置】" in report.rendered_markdown
    assert len(report.next_mining_leads) == 4
    assert report.verified_claims[0].provenance_kind == "sandbox_sql"
    assert report.verified_claims[0].sample_size == 500

    # Also verify banner builder directly
    rep_b, chat_b = build_anti_sycophancy_banners(
        report.premise_verdicts, {c.claim_id: c for c in report.verified_claims}
    )
    assert rep_b.startswith("**") and rep_b.endswith("**")
    assert chat_b.startswith("**") and chat_b.endswith("**")


def test_two_verify_repair_exhaustion_triggers_universal_deterministic_fallback_zero_hallucinations() -> None:
    """When live LLM repeatedly hallucinates bare numbers across initial + 2 repair attempts (3 calls),
    synthesize_v70_report must fall back to build_universal_deterministic_fallback_report with 0 bare-number errors."""

    class _AlwaysHallucinatingSynthLLM:
        is_live = True

        def __init__(self) -> None:
            self.call_count = 0

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            self.call_count += 1
            # Deliberately emit unanchored bare numbers every single time
            return {
                "report_markdown": f"### 结论\n- 第 {self.call_count} 次生成：平均接收功率 -41.7 dBm，吞吐暴涨 99.8%。",
                "chat_summary": "- 实测接收功率 -41.7 dBm，吞吐暴涨 99.8%。",
            }

    hallucinating_llm = _AlwaysHallucinatingSynthLLM()
    claim_registry = {
        "c1": ClaimableMetric(
            metric_path="sql.usrRsrp_mean",
            value=-82.6,
            unit="dBm",
            label="101小区 usrRsrp 线性均值",
            provenance_kind="sandbox_sql",
            sql_or_op_digest="SELECT rf_dbm_mean(usrRsrp) FROM v_l1_srs_valid",
            sample_size=300,
        ),
        "c2": ClaimableMetric(
            metric_path="stat.tp_delta_pct",
            value=15.2,
            unit="%",
            label="B组吞吐相对增益",
            provenance_kind="stat_tool",
            sql_or_op_digest="compare_groups(tb0TbByteLength)",
            sample_size=300,
        ),
    }
    proposal = ConclusionProposal(
        conclusion_kind=ConclusionKind.AB_EVALUATION,
        summary_points=["B组吞吐提升 15.2%。"],
        premise_verdicts=[
            PremiseVerdict(
                premise_id="p1",
                premise_text="B组吞吐下降",
                expected_direction="DOWN",
                verified_claim_id="c2",
                actual_numeric_value=15.2,
                verdict="REFUTED",
            )
        ],
        next_mining_leads=[
            {"label": "查看BLER", "question": "对比两组 BLER 分布"},
        ],
    )

    report = synthesize_v70_report(
        {"analysis_id": "ana_fb_1", "question": "为什么B组吞吐下降了？"},
        llm_client=hallucinating_llm,
        claim_registry=claim_registry,
        conclusion_proposal=proposal,
        max_repairs=2,
    )

    # 1 initial + 2 repair attempts = exactly 3 LLM calls
    assert hallucinating_llm.call_count == 3
    assert report.stop_reason == "VERIFIER_FALLBACK_DETERMINISTIC_TABLE"
    assert "| Metric | Value | Unit | Provenance | Sample N |" in report.direct_answer
    assert "`sandbox_sql`" in report.direct_answer
    assert "`stat_tool`" in report.direct_answer
    assert report.chat_summary.startswith("**【前提纠偏】")
    assert report.direct_answer.startswith("**【前提纠偏 / 结论前置】")
    assert len(report.next_mining_leads) == 1

    # Zero bare-number hallucination errors when re-verified!
    _, direct_errs = render_and_verify_direct_answer(report.direct_answer, report.verified_claims)
    _, chat_errs = render_and_verify_direct_answer(report.chat_summary, report.verified_claims)
    assert direct_errs == [], f"Fallback direct_answer had verifier errors: {direct_errs}"
    assert chat_errs == [], f"Fallback chat_summary had verifier errors: {chat_errs}"

    # Direct build_universal_deterministic_fallback_report smoke check as well
    direct_fb = build_universal_deterministic_fallback_report(
        analysis_id="ana_fb_direct",
        question="test",
        claim_registry=claim_registry,
        premise_verdicts=proposal.premise_verdicts,
        next_mining_leads=proposal.next_mining_leads,
    )
    _, fb_errs = render_and_verify_direct_answer(direct_fb.direct_answer, direct_fb.verified_claims)
    assert fb_errs == []
    assert "| Metric | Value | Unit | Provenance | Sample N |" in direct_fb.rendered_markdown
