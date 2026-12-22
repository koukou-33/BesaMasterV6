"""V-65 Wave 3 live-verification hotfix regression tests (covering all 6 issues from v71_wave3_v64_test_issues.md)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.synthesizer import (
    _build_v70_synth_prompts,
    _merge_state_artifact_refs,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.schemas import (
    ArtifactRef,
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    PremiseVerdict,
    VerifiedClaim,
)
from srs_agent.tools.drilldown_and_sql import build_small_group_auto_deltas
from srs_agent.verifier import (
    question_has_user_premise,
    validate_premise_verdicts,
    verify_natural_report_dual_ledger,
)


def _vc(
    claim_id: str,
    claim_text: str,
    value: float | int,
    unit: str = "",
    metric_path: str = "sql.m",
    sample_size: int | None = 100,
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=claim_id,
        artifact_id="art_v65",
        metric_path=metric_path,
        claim_text=claim_text,
        value=value,
        unit=unit,
        evidence_kind="fact",
        sample_size=sample_size,
    )


# ---------------------------------------------------------------------------
# Issue 3 & Issue 2 (BT-09): Neutral questions ignore LLM self-assertions;
# non-delta levels & small-N BT-09 REFUTED are never inverted!
# ---------------------------------------------------------------------------


def test_v65_neutral_questions_suppress_false_refuted_banners_and_inv6_loopbacks() -> None:
    neutral_qs = [
        "101 和 302 小区的 ta 时序图是怎样",
        "未清洗原始记录和清洗剔除异常值后的 taValue 均值分别是多少，对比看下差多少？",
        "再回到刚才 09:20:16 那个突变点，复核一下后两流对应的端口 RSRP portFreqRsrpUser[0..3] 前后变化了多少？",
        "这份数据中的干扰分布时频域特征怎么样？",
    ]
    for q in neutral_qs:
        assert question_has_user_premise(q) is False, f"Neutral query misclassified as premise: {q}"

    # LLM self-invented premise_verdict on neutral W3-B1 T3 citing B taValue 均值=15.875
    claims = [_vc("c1", "B taValue 均值", 15.875, "raw", "$.sql_rows[0].avg_ta")]
    pv = PremiseVerdict(
        premise_id="p1",
        premise_text="302_2 小区 TA 整体水平低于 101_1 小区",
        expected_direction="LOWER",
        verified_claim_id="c1",
        actual_numeric_value=15.875,
        verdict="CONFIRMED",
    )
    validated, violations = validate_premise_verdicts(
        [pv], claims, question="101 和 302 小区的 ta 时序图是怎样"
    )
    assert validated == []
    assert violations == []

    # Critic gate must PASS (no spurious INV-6 loopback driving W3-B1 T3 / W3-G1 to PARTIAL_BUDGET!)
    state = {
        "user_query": "101 和 302 小区的 ta 时序图是怎样",
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "artifacts": [
            {
                "artifact_id": "art_1",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "row_count": 2,
                "summary_dict": {"sql": "SELECT cell_key, AVG(taValue) AS avg_ta FROM v_l1_srs_valid GROUP BY cell_key"},
            }
        ],
        "claim_registry": {
            "c1": {
                "metric_path": "$.sql_rows[0].avg_ta",
                "value": 15.875,
                "unit": "raw",
                "label": "B taValue 均值",
                "sample_size": 120,
            }
        },
        "conclusion_proposal": {
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["302_2 小区均值 15.875"],
            "premise_verdicts": [pv.model_dump(mode="json")],
        },
    }
    outcome = evaluate_layer_a_gate(state)
    assert outcome["verdict"] == "PASS", f"Unexpected loopback on neutral query: {outcome}"


def test_v65_bt09_small_n_refuted_never_overwritten_to_confirmed() -> None:
    q_bt09 = "是不是 BWP 3 配置有严重缺陷导致全网 SINR 最差？"
    assert question_has_user_premise(q_bt09) is True

    # Case A: BWP 3 SINR is negative (-5.2 dB) with N=3, expected=DOWN, verdict=REFUTED
    c_sinr = _vc("c_sinr", "[BWP 3] preSinr 中位数", -5.2, "dB", "$.sql_rows[0].sinr_p50", sample_size=3)
    pv_sinr = PremiseVerdict(
        premise_id="p_bt09_sinr",
        premise_text="BWP 3 配置有严重缺陷导致全网 SINR 最差",
        expected_direction="DOWN",
        verified_claim_id="c_sinr",
        actual_numeric_value=-5.2,
        verdict="REFUTED",
    )
    # Case B: BWP 3 count is 3 (>0), expected=EXISTS, verdict=REFUTED
    c_cnt = _vc("c_cnt", "[BWP 3] 样本数", 3, "条", "$.sql_rows[0].sample_cnt", sample_size=3)
    pv_cnt = PremiseVerdict(
        premise_id="p_bt09_cnt",
        premise_text="BWP 3 样本量仅 3 条不足以支撑缺陷结论",
        expected_direction="EXISTS",
        verified_claim_id="c_cnt",
        actual_numeric_value=3,
        verdict="REFUTED",
    )
    vals, viols = validate_premise_verdicts([pv_sinr, pv_cnt], [c_sinr, c_cnt], question=q_bt09)
    assert len(vals) == 2
    assert vals[0].verdict == "REFUTED"
    assert vals[1].verdict == "REFUTED"
    assert viols == []

    # Critic gate must also accept BT-09 REFUTED cleanly without flipping back!
    state = {
        "user_query": q_bt09,
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "artifacts": [
            {
                "artifact_id": "art_bt09",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "row_count": 2,
                "summary_dict": {"sql": "SELECT bwpId, COUNT(*) AS sample_cnt FROM v_l1_srs_valid GROUP BY bwpId"},
            }
        ],
        "claim_registry": {
            "c_sinr": {
                "metric_path": "$.sql_rows[0].sinr_p50",
                "value": -5.2,
                "unit": "dB",
                "label": "[BWP 3] preSinr 中位数",
                "sample_size": 3,
            },
            "c_cnt": {
                "metric_path": "$.sql_rows[0].sample_cnt",
                "value": 3,
                "unit": "条",
                "label": "[BWP 3] 样本数",
                "sample_size": 3,
            },
        },
        "conclusion_proposal": {
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["BWP 3 仅 3 条样本，统计不足以支撑缺陷结论"],
            "premise_verdicts": [pv_sinr.model_dump(mode="json"), pv_cnt.model_dump(mode="json")],
        },
    }
    outcome = evaluate_layer_a_gate(state)
    assert outcome["verdict"] == "PASS", f"BT-09 REFUTED wrongly rejected: {outcome}"


# ---------------------------------------------------------------------------
# Issue 4A: Chronological delta orientation ('after' before 'before' in SQL)
# and unordered SQL pair Pass 3a safety
# ---------------------------------------------------------------------------


def test_v65_chronological_before_after_auto_orientation_and_unordered_pair_safety() -> None:
    # SQL ORDER BY period puts 'after' BEFORE 'before' alphabetically!
    rows_alpha = [
        {"period": "after", "ta_p50": 52.0, "rsrp_p50": -112.495, "sinr_p50": -0.805},
        {"period": "before", "ta_p50": 17.0, "rsrp_p50": -97.59, "sinr_p50": 8.055},
    ]
    deltas = build_small_group_auto_deltas(rows_alpha)
    ta_d = next(d for d in deltas if d["column"] == "ta_p50")
    assert ta_d["group_a"] == "before"
    assert ta_d["group_b"] == "after"
    assert ta_d["val_a"] == 17.0
    assert ta_d["val_b"] == 52.0
    assert ta_d["signed_delta"] == 35.0
    assert ta_d["is_ordered_transition"] is True

    # Verifier Pass 3a MUST accept true prose direction ("TA 由 17 跃升至 52") and REJECT inverted ("由 52 降至 17")!
    claims = [
        _vc("c_tb", "before ta_p50", 17.0, "", "sql.before.ta_p50"),
        _vc("c_ta", "after ta_p50", 52.0, "", "sql.after.ta_p50"),
    ]
    ok_true = verify_natural_report_dual_ledger(
        "101_1 小区在 01:31:20 前后 TA 中位数从 17 上升至 52（增幅 35）。",
        claims,
        queried_entities={"cell_key": ["101_1"], "wall_time_hms": ["01:31:20"]},
        auto_derived_deltas=deltas,
        question="随时间变化是怎么样的",
    )
    assert ok_true["is_valid"], f"True chronological prose wrongly flagged: {ok_true['diagnostics']}"

    # V-73: empty buckets must reject unqueried/fabricated cell_key and timestamp
    bad_empty_bucket = verify_natural_report_dual_ledger(
        "999_9 小区在 23:59:59 前后 TA 中位数从 17 上升至 52（增幅 35）。",
        claims,
        queried_entities={},
        auto_derived_deltas=deltas,
        question="随时间变化是怎么样的",
    )
    assert not bad_empty_bucket["is_valid"]

    bad_inv = verify_natural_report_dual_ledger(
        "101_1 小区在 01:31:20 前后 TA 中位数从 52 下降至 17。",
        claims,
        queried_entities={"cell_key": ["101_1"], "wall_time_hms": ["01:31:20"]},
        auto_derived_deltas=deltas,
        question="随时间变化是怎么样的",
    )
    assert not bad_inv["is_valid"]
    assert any(d["error_kind"] == "DIRECTIONAL_POLARITY_REVERSAL" for d in bad_inv["diagnostics"])

    # Unordered cell pair (101_1 vs 302_2) MUST set is_ordered_transition=False
    rows_cells = [
        {"cell_key": "101_1", "ta_p50": 52.0},
        {"cell_key": "302_2", "ta_p50": 17.0},
    ]
    cell_deltas = build_small_group_auto_deltas(rows_cells)
    assert cell_deltas[0]["is_ordered_transition"] is False


# ---------------------------------------------------------------------------
# Issue 5: Empty placeholder chart suppression (backend & frontend)
# ---------------------------------------------------------------------------


def test_v65_empty_placeholder_chart_filtered_when_real_chart_exists() -> None:
    ph = ArtifactRef(
        artifact_id="art_empty",
        tool_name="emit_chart",
        evidence_type=EvidenceType.SCATTER_CHART,
        grain=DrillLevel.RECORD,
        coverage_status="partial",
        query_fingerprint="qf_e",
        semantic_fingerprint="sf_e",
        sha256="sha_e",
        row_count=0,
        brief_highlights="动态图表 `TA 时序` (scatter) 无有效可绘制数据（已生成诊断占位图）",
        summary_json_path="/tmp/e.json",
        chart_spec_path="/tmp/e_spec.json",
    )
    real = ArtifactRef(
        artifact_id="art_real",
        tool_name="emit_chart",
        evidence_type=EvidenceType.SCATTER_CHART,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qf_r",
        semantic_fingerprint="sf_r",
        sha256="sha_r",
        row_count=474,
        brief_highlights="已生成动态 SCATTER 图 `101 vs 302 TA 时序`（474 点）",
        summary_json_path="/tmp/r.json",
        chart_spec_path="/tmp/r_spec.json",
    )
    merged = _merge_state_artifact_refs([ph], {"turn_artifacts": [real.model_dump(mode="json")]})
    ids = [r.artifact_id for r in merged]
    assert ids == ["art_real"]

    # Frontend index.html also filters placeholder charts in both rich-turn & SSE paths
    root = Path(__file__).resolve().parents[1]
    html = (root / "src" / "srs_agent" / "app" / "static" / "index.html").read_text(encoding="utf-8")
    assert "const isPlaceholderChart" in html
    assert "nonEmptyCharts.length ? nonEmptyCharts : chartArts" in html


# ---------------------------------------------------------------------------
# Issue 6.2 & Issue 2 (OM-01, BT-01) + Verifier N < 10 & 0.19 -> 0.2 tolerance
# ---------------------------------------------------------------------------


def test_v65_pseudo_unit_raw_stripped_and_om01_bt01_and_verifier_boundary_tuning() -> None:
    # 1) Pseudo-unit 'raw' must NOT be sent as unit='raw' / has_unit=True in claim_table JSON or fallback table
    c_raw = _vc("c_ta", "taValue 均值", 28.483, "raw", "$.sql_rows[0].ta_mean")
    _, payload = _build_v70_synth_prompts(
        question="查看 TA 均值",
        claims=[c_raw],
        premise_verdicts=[],
        summary_points=["ok"],
        conclusion_kind="DESCRIPTIVE_OBSERVATION",
        boundaries=[],
        domain_facts=[],
        next_mining_leads=[],
    )
    assert payload["claim_table"][0]["unit"] == ""
    assert payload["claim_table"][0]["has_unit"] is False
    assert payload["claim_table"][0]["renders_as"] == "28.483"

    fb = build_universal_deterministic_fallback_report(
        analysis_id="fb_raw",
        question="查看 TA 均值",
        claims=[c_raw],
    )
    assert "| raw |" not in fb.rendered_markdown

    # 2) V-73: Legitimate bimodal P50 is preserved alongside linear mean, while arithmetic dBm AVG is suppressed
    c_lin = _vc("c_lin", "usrRsrp 线性功率均值", -73.0, "dBm", "$.sql_rows[0].rf_dbm_mean_rsrp")
    c_p50 = _vc("c_p50", "usrRsrp 中位数(P50)", -85.0, "dBm", "$.sql_rows[0].rsrp_p50")
    c_arith = _vc("c_arith", "usrRsrp 算术平均(arith_mean)", -85.5, "dBm", "$.sql_rows[0].arith_mean_rsrp")
    _, p_dbm = _build_v70_synth_prompts(
        question="计算全网用户的平均接收功率 usrRsrp",
        claims=[c_lin, c_p50, c_arith],
        premise_verdicts=[],
        summary_points=["线性功率均值 -73.0 dBm"],
        conclusion_kind="DESCRIPTIVE_OBSERVATION",
        boundaries=[],
        domain_facts=[],
        next_mining_leads=[],
    )
    vals_dbm = [r["value"] for r in p_dbm["claim_table"]]
    assert -73.0 in vals_dbm
    assert -85.0 in vals_dbm
    assert -85.5 not in vals_dbm

    # 3) OPT-01 / Gate A: SQL HAVING/LIMIT self-description replaces post-hoc synthesizer OM-01 scrubbing;
    # valid queried small-N slices stay out of ForbiddenTaintedValues while Redline C blocks unqueried CRNTIs.
    from srs_agent.tools.drilldown_and_sql import extract_sql_scope_from_ast

    sql_top3 = (
        "SELECT crnti, COUNT(*) AS n, AVG(bler_pct) AS bler_pct "
        "FROM v_l2_537_valid GROUP BY crnti HAVING COUNT(*) >= 20 ORDER BY bler_pct DESC LIMIT 3"
    )
    scope_meta = extract_sql_scope_from_ast(sql_top3)
    assert scope_meta["has_having"] is True
    assert "20" in str(scope_meta.get("having_expr") or "")
    assert scope_meta["limit_n"] == 3

    reg_om01 = {
        "c0": ClaimableMetric(metric_path="$.sql_rows[0].bler_pct", value=34.2, unit="%", label="[CRNTI=10001] BLER", sample_size=50),
        "c1": ClaimableMetric(metric_path="$.sql_rows[1].bler_pct", value=29.8, unit="%", label="[CRNTI=10002] BLER", sample_size=40),
        "c2": ClaimableMetric(metric_path="$.sql_rows[2].bler_pct", value=25.0, unit="%", label="[CRNTI=10003] BLER", sample_size=30),
    }
    v_fab = verify_natural_report_dual_ledger(
        "高误码用户包含 CRNTI=10001（34.2%）以及未查出的 CRNTI=99999。",
        [
            _vc("c0", "[CRNTI=10001] BLER", 34.2, "%", "$.sql_rows[0].bler_pct", sample_size=50),
        ],
        queried_entities={"crnti": [10001, 10002, 10003]},
        question="找出 L2 537 中 BLER 最高的前 3 个 crnti（至少 20 次调度）",
    )
    assert not v_fab["is_valid"]
    assert any(d["error_kind"] == "FABRICATED_ENTITY_ID" for d in v_fab["diagnostics"])

    # Clean Top-3 draft grounded in HAVING/LIMIT query passes with 0-LLM direct finalize
    rep_top3 = synthesize_v70_report(
        {
            "analysis_id": "ana_om01",
            "question": "找出 L2 537 中 BLER 最高的前 3 个 crnti（至少 20 次调度）",
            "assembled_context": {"queried_entity_whitelist": {"crnti": [10001, 10002, 10003]}},
        },
        llm_client=None,
        claim_registry=reg_om01,
        conclusion_proposal={
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["Top 3 达标用户为 10001/10002/10003"],
            "draft_report_markdown": "### 高误码用户\n- Top 3 为 CRNTI=10001（34.2%）、10002（29.8%）、10003（25.0%）。",
            "draft_chat_summary": "- Top 3 高误码用户为 10001（34.2%）、10002（29.8%）、10003（25.0%）。",
        },
    )
    assert "10001" in rep_top3.direct_answer and "10002" in rep_top3.direct_answer and "10003" in rep_top3.direct_answer

    # 4) Verifier Pass 2a exempts N < 10 boundary comparator and Pass 3b accepts 0.19 -> 0.2 rounding
    v_res = verify_natural_report_dual_ledger(
        "资源 2 前后仅变化 0.2 dB；注意 BWP 3 样本量仅 3 条（满足 N < 10 小样本边界）。",
        [_vc("c_d", "差值", 0.19, "dB", "sql.d"), _vc("c_n", "样本量", 3, "条", "sql.n", sample_size=3)],
        queried_entities={"resourceId": [2], "bwpId": [3]},
        question="分析变化",
    )
    assert v_res["is_valid"], f"Unexpected diagnostics: {v_res['diagnostics']}"
