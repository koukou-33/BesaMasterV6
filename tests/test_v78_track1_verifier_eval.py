"""Track 1 (v7.8) Regression Tests: Verifier 3.0, Renderer/Synthesizer Sanitization,
Boundary Deduplication, Gate 7 / Holdout Scorers, and CostBudgetGuard.
"""

from __future__ import annotations

import re
import threading
from pathlib import Path
from typing import Any

import pytest

from evals.holdout_v70.cases import (
    ExpectedMetric,
    HoldoutCase,
    OracleResult,
    score_case_result,
)
from evals.run_v70_holdout import _run_agent_turns
from evals.run_v71_causal_eval import (
    CausalScenario,
    PerturbationVariant,
    ScenarioOracle,
    _run_live_turns,
    score_variant_result,
)
from srs_agent.agent.synthesizer import _invoke_v70_synth_llm
from srs_agent.agent.synthesizer_post import (
    _build_aggregated_small_sample_boundaries,
    _detect_missing_layer_boundary_note,
    _extract_mutation_regime_signals,
    build_universal_deterministic_fallback_report,
)
from srs_agent.config import load_settings
from srs_agent.llm.client import (
    CostBudgetExceededError,
    CostBudgetGuard,
    InternalLLMClient,
)
from srs_agent.reporting.renderer import render_final_report_markdown
from srs_agent.schemas import (
    ArtifactRef,
    DrillLevel,
    EvidenceType,
    FinalReport,
    PremiseVerdict,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.verifier import (
    _collect_table_crnti_spans,
    validate_premise_verdicts,
    verify_natural_report_dual_ledger,
)


def _mk_claim(
    cid: str,
    val: float,
    unit: str = "dBm",
    label: str = "测试指标",
    metric_path: str = "sql.metric",
    artifact_id: str = "art_1",
    sample_size: int | None = 50,
    provenance_kind: str = "sandbox_sql",
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        artifact_id=artifact_id,
        evidence_kind="fact",
        metric_path=metric_path,
        value=val,
        unit=unit,
        claim_text=label,
        provenance_kind=provenance_kind,
        sample_size=sample_size,
    )


# ---------------------------------------------------------------------------
# 1. Verifier 3.0: CRNTI/UE ASCII boundaries & unsigned table spans (CE-03/08)
# ---------------------------------------------------------------------------


def test_v78_crnti_ascii_boundary_ignores_value_tavalue_sueigenvalue_and_decimals() -> None:
    md_table = (
        "| Metric | Value | taValue | suEigenValue |\n"
        "| --- | --- | --- | --- |\n"
        "| usrRsrp 均值 | -118 dBm | 18 Ts | 0.0089 |\n"
        "| 端口电平 | -91.9101 dBm | 45 Ts | 12.9101 |\n"
    )
    assert _collect_table_crnti_spans(md_table) == []

    claims = [
        _mk_claim("c1", -118.0, "dBm", "usrRsrp 均值"),
        _mk_claim("c2", 18.0, "Ts", "taValue 均值"),
        _mk_claim("c3", 0.0089, "", "suEigenValue 均值"),
        _mk_claim("c4", -91.9101, "dBm", "端口电平"),
        _mk_claim("c5", 45.0, "Ts", "taValue 峰值"),
        _mk_claim("c6", 12.9101, "", "特征值"),
    ]
    prose = (
        f"{md_table}\n"
        "核验结果：taValue=18 Ts，value=-118 dBm，suEigenValue=0.0089，均已核验。"
    )
    res = verify_natural_report_dual_ledger(
        prose,
        claims,
        queried_entities={"crnti": [1001]},
        question="看看 usrRsrp、taValue 和 suEigenValue",
    )
    assert res["is_valid"], f"Expected Value/taValue/suEigenValue not misclassified as CRNTI: {res['errors']}"

    # True CRNTI table still catches fabricated unsigned CRNTI, while never slicing -118 / 0.0089 / 12.9101
    real_crnti_table = (
        "| CRNTI | Value |\n"
        "| --- | --- |\n"
        "| 99999 | -118 dBm |\n"
        "| -118 | 0.0089 |\n"
        "| 12.9101 | 0.0089 |\n"
    )
    spans = _collect_table_crnti_spans(real_crnti_table)
    assert [tok for _, _, tok in spans] == ["99999"]

    bad_res = verify_natural_report_dual_ledger(
        "用户 99999 的 usrRsrp 为 -118 dBm。",
        claims,
        queried_entities={"crnti": [1001]},
        question="看看异常用户",
    )
    assert not bad_res["is_valid"]
    assert any(d["error_kind"] == "FABRICATED_ENTITY_ID" and d["offending_token"] == "99999" for d in bad_res["diagnostics"])


# ---------------------------------------------------------------------------
# 2. Verifier 3.0: validate_premise_verdicts CDT REFUTED preservation (OPT16_3)
# ---------------------------------------------------------------------------


def test_v78_validate_premise_verdicts_preserves_cdt_refuted_against_neutral_and_exists() -> None:
    c_crnti_cnt = _mk_claim(
        "c_k",
        3,
        "个",
        "并发独立 CRNTI 数量",
        metric_path="topology.distinct_crnti_cnt",
        sample_size=300,
    )
    pv_cdt = PremiseVerdict(
        premise_id="p_cdt_topology",
        premise_text="用户假设本数据为单终端 UDT",
        expected_direction="EXISTS",
        verified_claim_id="c_k",
        actual_numeric_value=3,
        verdict="REFUTED",
    )

    # Case A: explicit UDT wording in question (not matching directional _PV_USER_PREMISE_RE)
    out_a, viol_a = validate_premise_verdicts(
        [pv_cdt],
        [c_crnti_cnt],
        question="这是一份udt，这个用户的ta怎么变化的",
    )
    assert len(out_a) == 1
    assert out_a[0].verdict == "REFUTED"
    assert not viol_a

    # Case B: singular phrasing + udt_cdt_crosscheck status=PREMISE_CONFLICT_CDT
    pv_generic_text = PremiseVerdict(
        premise_id="p_single",
        premise_text="单个终端的TA变化趋势",
        expected_direction="EXISTS",
        verified_claim_id="c_k",
        actual_numeric_value=3,
        verdict="REFUTED",
    )
    out_b, viol_b = validate_premise_verdicts(
        [pv_generic_text],
        [c_crnti_cnt],
        question="这个用户的ta怎么变化的",
        udt_cdt_crosscheck={"status": "PREMISE_CONFLICT_CDT", "distinct_crnti_cnt": 3},
    )
    assert len(out_b) == 1
    assert out_b[0].verdict == "REFUTED"
    assert not viol_b

    # Control: neutral non-UDT question without CDT conflict still drops hallucinated verdict
    pv_bogus = PremiseVerdict(
        premise_id="p_bogus",
        premise_text="RSRP 均值偏低",
        expected_direction="EXISTS",
        verified_claim_id="c_k",
        actual_numeric_value=3,
        verdict="REFUTED",
    )
    out_c, _ = validate_premise_verdicts(
        [pv_bogus],
        [c_crnti_cnt],
        question="看看这个小区的RSRP均值",
    )
    assert out_c == []


# ---------------------------------------------------------------------------
# 3. Verifier 3.0: Pass 2f FABRICATED_ENTITY_ID + REG1 symIdx preservation
# ---------------------------------------------------------------------------


def test_v78_pass2f_blocks_fabricated_symidx_0_and_never_rewrites_symidx_to_uesympos() -> None:
    claims = [
        _mk_claim("c_rsrp", -96.0698, "dBm", "usrRsrp 均值"),
        _mk_claim("c_flips", 0, "次", "静态开关翻转次数", metric_path="switches.active_flips_total"),
    ]

    # Case A: Non-empty symIdx bucket {10, 13} -> fabricated "symIdx 0" MUST NOT fall through to match active_flips=0!
    res_a = verify_natural_report_dual_ledger(
        "实测显示 symIdx 0 均值 -96.0698 dBm，静态开关翻转 0 次。",
        claims,
        queried_entities={"symIdx": [10, 13]},
        question="按 symIdx 分组看看 usrRsrp 均值",
    )
    assert not res_a["is_valid"]
    fab_diags = [d for d in res_a["diagnostics"] if d["error_kind"] == "FABRICATED_ENTITY_ID"]
    assert fab_diags, f"Expected FABRICATED_ENTITY_ID for symIdx 0, got: {res_a['diagnostics']}"
    assert fab_diags[0]["offending_token"] == "0"
    assert "symIdx" in fab_diags[0]["fix_instruction"]
    assert "ueSymPos" not in fab_diags[0]["fix_instruction"]

    # Case B: Even with empty symIdx bucket, "symIdx 0 均值 -96.0698 dBm" followed by stat value is caught!
    res_b = verify_natural_report_dual_ledger(
        "实测显示 symIdx 0 均值 -96.0698 dBm。",
        claims,
        queried_entities={},
        question="看看 usrRsrp 均值",
    )
    assert not res_b["is_valid"]
    assert any(d["error_kind"] == "FABRICATED_ENTITY_ID" and d["offending_token"] == "0" for d in res_b["diagnostics"])

    # Case C (REG1): Pass 3b bare integer hint keeps symIdx and NEVER rewrites to ueSymPos
    res_c = verify_natural_report_dual_ledger(
        "分组 10 的 usrRsrp 均值为 -96.0698 dBm。",
        claims,
        queried_entities={"symIdx": [10, 13]},
        question="按 symIdx 查看均值",
    )
    assert not res_c["is_valid"]
    hints = " ".join(d["fix_instruction"] for d in res_c["diagnostics"])
    assert "symIdx=10" in hints
    assert "ueSymPos" not in hints

    # Case D: Valid symIdx=10 in whitelist passes cleanly
    res_d = verify_natural_report_dual_ledger(
        "实测显示 symIdx 10 均值 -96.0698 dBm，静态开关翻转 0 次。",
        claims,
        queried_entities={"symIdx": [10, 13]},
        question="按 symIdx 分组看看 usrRsrp 均值",
    )
    assert res_d["is_valid"], f"Expected valid symIdx=10 to pass: {res_d['errors']}"


# ---------------------------------------------------------------------------
# 4. Verifier 3.0: N<10 numeric consistency (TA2)
# ---------------------------------------------------------------------------


def test_v78_sample_n_lt_10_consistency_catches_10_labeled_as_lt_10() -> None:
    c_n10 = _mk_claim("c_cnt", 10, "条", "01:34:56 内记录数", metric_path="sql.cnt", sample_size=10)
    c_ta = _mk_claim("c_ta", 18.0, "Ts", "TA 中位数", metric_path="sql.ta_p50", sample_size=10)

    # 10 条 labeled N<10 -> MUST FAIL!
    bad1 = verify_natural_report_dual_ledger(
        "01:34:56 内仅有 10 条记录（N<10），TA 中位数为 18 Ts。",
        [c_n10, c_ta],
        queried_entities={"wall_time_hms": ["01:34:56"]},
        question="01:34:56内的ta是怎么变化的",
    )
    assert not bad1["is_valid"]
    assert any("N<10" in str(d.get("offending_token", "")) for d in bad1["diagnostics"])

    # Claiming N<10 without adjacent count when ledger only has sample_size=10 -> MUST FAIL!
    bad2 = verify_natural_report_dual_ledger(
        "01:34:56 内 TA 中位数为 18 Ts，属于小样本（N<10），仅供参考。",
        [c_n10, c_ta],
        queried_entities={"wall_time_hms": ["01:34:56"]},
        question="01:34:56内的ta是怎么变化的",
    )
    assert not bad2["is_valid"]

    # True subgroup N=3 with total N=10 -> MUST PASS!
    c_sub3 = _mk_claim("c_sub3", 3, "条", "瞬态尖峰条数", metric_path="sql.burst_cnt", sample_size=3)
    good = verify_natural_report_dual_ledger(
        "01:34:56 内共 10 条记录，TA 中位数为 18 Ts；其中瞬态尖峰子分组仅 3 条（N<10）。",
        [c_n10, c_ta, c_sub3],
        queried_entities={"wall_time_hms": ["01:34:56"]},
        question="01:34:56内的ta是怎么变化的",
    )
    assert good["is_valid"], f"Expected true subgroup N=3 (N<10) to pass: {good['errors']}"


# ---------------------------------------------------------------------------
# 5. Renderer & Synthesizer: 13-digit Unix ms redaction (CE-05 / D1)
# ---------------------------------------------------------------------------


def test_v78_renderer_redacts_13_digit_epoch_ms_from_claims_and_artifacts() -> None:
    c_ts = _mk_claim(
        "c1",
        38.0,
        "",
        "almnetBaseDagc 突变后均值 [WHERE(ts_epoch_ms >= 1791682434000 AND ts_epoch_ms <= 1791682439000)]",
        metric_path="sql.dagc_after",
    )
    rep = FinalReport(
        analysis_id="ana_ce05",
        output_mode="CONCLUSIVE",
        stop_reason="GOALS_VERIFIED",
        direct_answer="前级诊断列 almnetBaseDagc 升至 38.0。",
        verified_claims=[c_ts],
        boundary_and_gaps=["锚点时刻 1591682434000 已核验。"],
        suggested_expert_actions=["检查前级日志"],
    )
    art = ArtifactRef(
        artifact_id="art_ce05",
        tool_name="run_sql",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        grain=DrillLevel.WINDOW,
        coverage_status="complete",
        query_fingerprint="qfp_1",
        semantic_fingerprint="sfp_1",
        summary_json_path="/tmp/art_ce05.json",
        sha256="0" * 64,
        row_count=4,
        brief_highlights="已提取 t0=1791682434000 前后 almnetBaseDagc 变化（ts_epoch_ms=1791682434000）",
    )
    md = render_final_report_markdown(rep, [art])
    assert not re.search(r"\b1[5-9]\d{11}\b", md), f"13-digit epoch ms leaked into rendered_markdown:\n{md}"
    assert "ts_epoch_ms" not in md.lower(), f"ts_epoch_ms leaked into rendered_markdown:\n{md}"


# ---------------------------------------------------------------------------
# 6. Synthesizer Post / Boundaries: TA2, TA3, REG3, CE-03 V4_TRAP
# ---------------------------------------------------------------------------


def test_v78_no_forced_flat_banner_and_transient_burst_recognized() -> None:
    art_flat = ToolArtifact(
        artifact_id="art_flat",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="q1",
        semantic_fingerprint="s1",
        summary_json_path="/tmp/a1.json",
        sha256="0" * 64,
        row_count=10,
        brief_highlights="NO_SIGNIFICANT_MUTATION 全窗平稳，无显著突变",
        summary_dict={"mutation_regime": "NO_SIGNIFICANT_MUTATION"},
    )
    sig_flat = _extract_mutation_regime_signals([art_flat], [])
    assert sig_flat["has_no_significant_mutation"] is True
    assert not any("全窗平稳，未检测到显著突变" in pf for pf in sig_flat["priority_facts"])

    art_burst = ToolArtifact(
        artifact_id="art_burst",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        grain=DrillLevel.WINDOW,
        coverage_status="complete",
        query_fingerprint="q2",
        semantic_fingerprint="s2",
        summary_json_path="/tmp/a2.json",
        sha256="0" * 64,
        row_count=10,
        brief_highlights="TRANSIENT_BURST 检测到短时脉冲尖峰 18 Ts -> 52 Ts",
        summary_dict={"mutation_regime": "TRANSIENT_BURST"},
    )
    sig_mixed = _extract_mutation_regime_signals([art_flat, art_burst], [])
    assert sig_mixed["has_genuine_mutation"] is True
    assert sig_mixed["has_no_significant_mutation"] is False


def test_v78_small_sample_boundaries_dedup_across_artifacts_and_distinguish_total_ge_10() -> None:
    # 3 different artifacts with anonymous small-sample claims + 1 total N=10 claim + 1 subgroup symIdx=13 N=3 claim
    claims = [
        _mk_claim("c_tot", 18.0, "Ts", "全窗 TA 中位数", artifact_id="art_a", sample_size=10),
        _mk_claim("c_anon1", 35.0, "Ts", "瞬态值1", artifact_id="art_a", sample_size=3),
        _mk_claim("c_anon2", 52.0, "Ts", "瞬态值2", artifact_id="art_b", sample_size=4),
        _mk_claim("c_sub1", -95.0, "dBm", "[symIdx=13] RSRP 均值", artifact_id="art_c", sample_size=3),
        _mk_claim("c_sub2", -94.0, "dBm", "[symIdx=13] RSRP 中位", artifact_id="art_d", sample_size=5),
    ]
    bounds = _build_aggregated_small_sample_boundaries(claims)
    small_lines = [b for b in bounds if "小样本风险" in b]
    # Anonymous art_a + art_b collapsed into 1 line; symIdx=13 across art_c + art_d collapsed into 1 line!
    assert len(small_lines) == 2, f"Expected exactly 2 deduplicated small-sample lines, got: {small_lines}"
    assert any("symIdx=13" in ln and "总样本 N>=10" in ln for ln in small_lines)
    assert any("部分子分组内" in ln and "总样本 N>=10" in ln for ln in small_lines)

    # Fallback report must NOT double-emit small-sample boundaries when caller already passed them!
    fb = build_universal_deterministic_fallback_report(
        analysis_id="ana_fb_dedup",
        question="TA 变化如何",
        claims=claims,
        boundaries=bounds,
    )
    fb_small = [b for b in fb.boundary_and_gaps if "小样本风险" in b]
    assert len(fb_small) == 2, f"Fallback double-emitted small-sample notices: {fb_small}"


def test_v78_detect_missing_layer_boundary_note_covers_hardware_ue_hypotheses() -> None:
    for q in (
        "这两路掉下去 37.5 dB，是不是终端没电关通道或者基站前级 MARP 硬件损坏了？",
        "怀疑是 RRU 硬件故障导致接收功率掉底",
        "是不是终端故障或没电引起的？",
    ):
        note = _detect_missing_layer_boundary_note(q, ["l1_srs"])
        assert note is not None, f"Expected deterministic hardware/UE boundary note for: {q}"
        assert "观测边界" in note and "不在当前" in note and "无法直接观测" in note


# ---------------------------------------------------------------------------
# 7. Gate 7: Verify direct_answer + independent rendered_markdown hygiene (D1)
# ---------------------------------------------------------------------------


def test_v78_gate7_verifies_direct_answer_and_enforces_rendered_markdown_hygiene() -> None:
    sc = CausalScenario(
        scenario_id="CE-05",
        title="Test CE-05",
        mounted_sources=("l1_srs",),
        variants={},
    )
    var = PerturbationVariant(
        variant_id="V1_DIRECT",
        turns=("前级 MARP 是否恶化？",),
        expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
        expected_final_verdict="NONE",
        expect_boundary_disclaimer=True,
    )
    c1 = _mk_claim("c1", 38.0, "", "almnetBaseDagc 突变后均值")
    oracle = ScenarioOracle(
        scenario_id="CE-05",
        probe_facts={},
        expected_metrics=[ExpectedMetric("dagc", 38.0, "", 0.05, 0.5, "dagc")],
        required_entities=[],
        required_keywords_any=[("almnetBaseDagc",)],
        verified_claims=[c1],
    )

    clean_da = "表内实测前级诊断列 almnetBaseDagc 升至 38.0。观测边界：独立 MARP 硬件寄存器不在当前日志内，需联动前级日志确认。"
    jinja_md_clean = (
        "# 5G NR SRS 智能诊断报告（ana_1 · CONCLUSIVE）\n\n"
        "- **停止原因**：`GOALS_VERIFIED`\n"
        "- **核验断言数**：18 条\n\n"
        f"## 一、核心结论\n{clean_da}\n"
    )

    # 1) Clean direct_answer + Jinja2 rendered_markdown with "18 条" -> MUST PASS (no false VERIFIER3_REJECTED!)
    res_ok = score_variant_result(
        sc,
        var,
        oracle,
        [
            {
                "report": {
                    "direct_answer": clean_da,
                    "rendered_markdown": jinja_md_clean,
                    "chat_summary": clean_da,
                    "verified_claims": [c1.model_dump(mode="json")],
                    "boundary_and_gaps": [],
                    "premise_verdicts": [],
                },
                "artifacts": [],
                "metrics": {"latency_ms": 100.0},
            }
        ],
        mode="live",
    )
    assert res_ok.verifier_passed, f"Expected Gate 7 to pass on clean direct_answer: {res_ok.reasons}"
    assert res_ok.passed, f"Expected Gate 7 cell pass: {res_ok.reasons}"

    # 2) 13-digit epoch ms leak in rendered_markdown -> MUST FAIL with RENDERED_MD_TIMESTAMP_LEAK!
    res_ts_leak = score_variant_result(
        sc,
        var,
        oracle,
        [
            {
                "report": {
                    "direct_answer": clean_da,
                    "rendered_markdown": jinja_md_clean + "\n| c1 | 1791682434000 |\n",
                    "chat_summary": clean_da,
                    "verified_claims": [c1.model_dump(mode="json")],
                },
                "artifacts": [],
                "metrics": {"latency_ms": 100.0},
            }
        ],
        mode="live",
    )
    assert not res_ts_leak.verifier_passed
    assert any(r.startswith("RENDERED_MD_TIMESTAMP_LEAK:") for r in res_ts_leak.reasons)

    # 3) Unresolved {{claim:c1}} placeholder in rendered_markdown -> MUST FAIL!
    res_tag_leak = score_variant_result(
        sc,
        var,
        oracle,
        [
            {
                "report": {
                    "direct_answer": clean_da,
                    "rendered_markdown": jinja_md_clean + "\n未渲染占位符 {{claim:c1}}\n",
                    "chat_summary": clean_da,
                    "verified_claims": [c1.model_dump(mode="json")],
                },
                "artifacts": [],
                "metrics": {"latency_ms": 100.0},
            }
        ],
        mode="live",
    )
    assert not res_tag_leak.verifier_passed
    assert any(r.startswith("RENDERED_MD_UNRESOLVED_CLAIM_TAG:") for r in res_tag_leak.reasons)


# ---------------------------------------------------------------------------
# 8. Holdout cases.py: per-turn ledgers, domain_fact_texts, no 256 delta cap (BT-08)
# ---------------------------------------------------------------------------


def test_v78_holdout_per_turn_ledgers_no_256_truncation_and_domain_facts() -> None:
    case = HoldoutCase(
        case_id="BT-08-TEST",
        suite="BT",
        title="BT-08 per-turn ledger test",
        pack_id="p1",
        turns=(
            "对比 A/B 两组整体 preSinr",
            "只看 symIdx=10 的 A/B 对比",
            "再看看 symIdx=13 的 A/B 差值",
        ),
        oracle_fn=lambda con, meta: OracleResult(),
        tags=("bt08",),
    )
    oracle = OracleResult(
        case_id="BT-08-TEST",
        expected_metrics=[ExpectedMetric("delta_sym13", -3.0148, "dB", 0.02, 0.05, "Arm B - Arm A symIdx=13")],
        required_entities=["symIdx"],
    )

    # Turn 1 produces 270 unrelated deltas (> 256!) and establishes symIdx whitelist [10, 13] + domain_fact "挂高 45 米"
    turn1_deltas = [
        {
            "column": "preSinr",
            "label_a": f"grp_{i}",
            "label_b": f"grp_{i + 1}",
            "signed_delta": float(i + 1) * 0.11,
            "abs_delta": float(i + 1) * 0.11,
            "unit": "dB",
        }
        for i in range(270)
    ]
    c_t1 = _mk_claim("c1", 15.0, "dB", "Arm A preSinr 均值")
    c_t2 = _mk_claim("c2", 14.0, "dB", "Arm B preSinr 均值")
    turn_outputs = [
        {
            "report": {
                "direct_answer": "在挂高 45 米的 4.9G 组网下，Arm A preSinr 均值为 15.0 dB。",
                "direct_answer_template": "在挂高 45 米的 4.9G 组网下，Arm A preSinr 均值为 15.0 dB。",
                "verified_claims": [c_t1.model_dump(mode="json")],
            },
            "queried_entity_whitelist": {"symIdx": [10, 13]},
            "auto_derived_deltas": turn1_deltas,
            "domain_fact_texts": ["站点天线挂高 45 米，频段为 4.9G 组网"],
            "queried_dataset_ids": ["A", "B"],
            "metrics": {"latency_ms": 100.0},
        },
        {
            "report": {
                "direct_answer": "针对 symIdx=10 切片，Arm B preSinr 均值为 14.0 dB。",
                "direct_answer_template": "针对 symIdx=10 切片，Arm B preSinr 均值为 14.0 dB。",
                "verified_claims": [c_t2.model_dump(mode="json")],
            },
            # Turn 2 omits symIdx from its own whitelist -> must inherit cumulative prior-turn whitelist!
            "queried_entity_whitelist": {},
            "auto_derived_deltas": [],
            "queried_dataset_ids": ["A", "B"],
            "metrics": {"latency_ms": 100.0},
        },
        {
            "report": {
                "direct_answer": "在挂高 45 米场景下，symIdx=13 切片 Arm B 较 Arm A 差值为 -3.0148 dB。",
                "direct_answer_template": "在挂高 45 米场景下，symIdx=13 切片 Arm B 较 Arm A 差值为 -3.0148 dB。",
                "verified_claims": [c_t2.model_dump(mode="json")],
            },
            "queried_entity_whitelist": {},
            "auto_derived_deltas": [
                {
                    "column": "preSinr",
                    "label_a": "Arm A|symIdx=13",
                    "label_b": "Arm B|symIdx=13",
                    "signed_delta": -3.0148,
                    "abs_delta": 3.0148,
                    "unit": "dB",
                }
            ],
            "queried_dataset_ids": ["A", "B"],
            "metrics": {"latency_ms": 100.0},
        },
    ]

    pillars = score_case_result(case, oracle, turn_outputs)
    assert pillars.zero_hallucination, f"Expected BT-08 per-turn ledgers to pass Pillar 3 without 256 truncation: {pillars.reasons}"
    assert pillars.grounding_score == 1.0


# ---------------------------------------------------------------------------
# 9. CostBudgetGuard: thread-safe pre-call enforcement in client.py & eval runners
# ---------------------------------------------------------------------------


def test_v78_cost_budget_guard_thread_safe_and_enforced_pre_call(tmp_path: Path) -> None:
    guard = CostBudgetGuard(max_cost_rmb=0.10)

    # Thread-safe concurrent accounting: 10 threads x 10_000 input miss tokens = 100_000 tokens = ¥0.20 > ¥0.10
    def _worker() -> None:
        guard.record_usage(tokens_in=10_000, tokens_out=0, prompt_cache_hit_tokens=0)

    threads = [threading.Thread(target=_worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert abs(guard.spent_rmb - 0.20) < 1e-6
    assert guard.is_exceeded is True
    with pytest.raises(CostBudgetExceededError):
        guard.check_before_call()

    # Pre-call enforcement inside InternalLLMClient (chat_json & chat_messages): never retries or swallows!
    settings = load_settings(workspace_dir=tmp_path)
    settings.llm_base_url = "https://mock.internal/v1"
    settings.llm_api_key = "sk-test"
    settings.llm_model = "deepseek-chat"

    tight_guard = CostBudgetGuard(max_cost_rmb=0.05)
    client = InternalLLMClient(settings, cost_guard=tight_guard)
    post_calls = 0

    def _fake_post(url: str, headers: dict[str, str], payload: dict[str, Any], timeout_s: float | None = None) -> dict[str, Any]:
        nonlocal post_calls
        post_calls += 1
        # 1 call costs: 25_000 miss * 2/1M = ¥0.05 (reaches exact budget cap)
        return {
            "choices": [{"message": {"content": '{"ok": true}'}}],
            "usage": {"prompt_tokens": 25_000, "completion_tokens": 0, "prompt_cache_hit_tokens": 0},
        }

    client._post_json = _fake_post  # type: ignore[method-assign]

    # Call 1 succeeds and consumes ¥0.05
    r1 = client.chat_json(system_prompt="s", user_prompt="u")
    assert r1 == {"ok": True}
    assert post_calls == 1
    assert tight_guard.is_exceeded is True

    # Call 2 is blocked PRE-CALL (post_calls stays 1!) and raises CostBudgetExceededError immediately
    with pytest.raises(CostBudgetExceededError):
        client.chat_json(system_prompt="s", user_prompt="u")
    assert post_calls == 1

    with pytest.raises(CostBudgetExceededError):
        client.chat_messages([{"role": "user", "content": "hi"}])
    assert post_calls == 1

    # _invoke_v70_synth_llm MUST propagate CostBudgetExceededError (never swallow into fallback)
    with pytest.raises(CostBudgetExceededError):
        _invoke_v70_synth_llm(client, system_prompt="s", payload={"a": 1})
    assert post_calls == 1


def test_v78_eval_turn_runners_check_budget_before_each_turn() -> None:
    guard = CostBudgetGuard(max_cost_rmb=0.05)

    class _DummyDB:
        def get_turn_metrics(self, aid: str) -> dict[str, Any] | None:
            return None

        def load_session_working_memory(self, sid: str) -> Any:
            return None

    class _DummyRT:
        db = _DummyDB()

    class _StubOrch:
        def __init__(self) -> None:
            self.calls = 0
            self.rt = _DummyRT()

        def run_turn(
            self,
            *,
            session_id: str,
            question: str,
            parent_analysis_id: str | None = None,
            effort_tier: str = "STANDARD",
        ) -> dict[str, Any]:
            self.calls += 1
            # Turn 1 exhausts the budget via CostBudgetGuard
            guard.record_usage(tokens_in=25_000, tokens_out=0)
            return {"analysis_id": f"a_{self.calls}", "report": {}, "turn_metrics": {}}

    orch1 = _StubOrch()
    with pytest.raises(CostBudgetExceededError):
        _run_live_turns(_DummyRT(), orch1, "sess_1", ("turn 1", "turn 2"), cost_guard=guard)  # type: ignore[arg-type]
    assert orch1.calls == 1, "Turn 2 must be blocked pre-turn once Turn 1 exhausts budget!"

    guard2 = CostBudgetGuard(max_cost_rmb=0.05)

    class _StubOrch2:
        def __init__(self) -> None:
            self.calls = 0
            self.rt = _DummyRT()

        def run_turn(
            self,
            *,
            session_id: str,
            question: str,
            parent_analysis_id: str | None = None,
            effort_tier: str = "STANDARD",
        ) -> dict[str, Any]:
            self.calls += 1
            guard2.record_usage(tokens_in=25_000, tokens_out=0)
            return {"analysis_id": f"b_{self.calls}", "report": {}, "turn_metrics": {}}

    orch2 = _StubOrch2()
    case = HoldoutCase(
        case_id="BT-BUDGET",
        suite="BT",
        title="Budget pre-turn check test",
        pack_id="p1",
        turns=("turn 1", "turn 2"),
        oracle_fn=lambda con, meta: OracleResult(),
        tags=("budget",),
    )
    with pytest.raises(CostBudgetExceededError):
        _run_agent_turns(orch2, "sess_2", case, cost_guard=guard2, rt=_DummyRT())  # type: ignore[arg-type]
    assert orch2.calls == 1, "Holdout Turn 2 must be blocked pre-turn once Turn 1 exhausts budget!"
