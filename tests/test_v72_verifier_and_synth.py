"""V-72 Verifier 3.0, Synthesizer, Investigator & Critic Gate regression suite.

Covers:
1. 1s periodic positive regression & Verifier 3.0 entity/protocol exemptions
   (parenthesized/copula/ordinal/group-value entities, resourceId & unwrapped radio_slot
   Pass 2f-ii grid cardinality, <=1s wall_time_hms 1s-scope exemption, Pass 3b entity
   formatting hint, CI/p-value/alpha & NR constants, clean periodic priority_facts).
2. OM-04 & BT-10 Holdout regressions + 0-LLM chat_summary repair
   (auto_derived_deltas write-back to assembled_context, Bytes/字节 & pp/百分点 ratio scaling,
   widened loss/table unsigned-magnitude match, BT-10 pink-elephant removal + entity filter +
   FORBIDDEN_COORDINATE_COL Verifier 3.0 check + post-synth sanitization, 0-LLM chat_summary).
3. W3-D1 / W3-C2 contradictory NO_SIGNIFICANT_MUTATION suppression & claim prioritization
   (emit_chart regime_digest.step_alerts & significant comut/stream deltas suppress flat Tab 1
   and 【平稳无突变结论前置】, demote degenerate delta=0.0 window-contrast claims).
4. PARTIAL_BUDGET (loopback_bonus +2), BT-08 multi-turn INV-3 carry-forward hint,
   active ContrastAnchor decompose_window_contrast hint, dual_panel_metrics tool schema,
   static prompt byte-lock, and single-dataset CAUSAL_ATTRIBUTION INV-3 hygiene.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from srs_agent.agent.critic_gate import _check_inv3_confounder_audit, evaluate_layer_a_gate
from srs_agent.agent.investigator import (
    V70_TOOL_SCHEMAS,
    _resolve_budgets,
    build_static_system_prompt,
    build_turn_user_context,
)
from srs_agent.agent.synthesizer import (
    _build_v70_synth_prompts,
    _extract_mutation_regime_signals,
    _extract_v3_dual_ledger_context,
    _filter_empty_placeholder_charts,
    _filter_queried_entities_for_llm,
    _inspect_chart_ref_meta,
    _prioritize_claims_for_display,
    synthesize_v70_report,
)
from srs_agent.schemas import (
    ArtifactRef,
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    DrillLevel,
    EvidenceType,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.verifier import verify_natural_report_dual_ledger


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _mk_claim(
    cid: str,
    val: float,
    unit: str = "dB",
    *,
    label: str = "测试指标",
    metric_path: str | None = None,
    provenance_kind: str = "stat_tool",
    sql_or_op_digest: str = "",
    sample_size: int | None = 100,
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        claim_text=label,
        artifact_id=f"art_{cid}",
        metric_path=metric_path or cid,
        value=val,
        unit=unit,
        evidence_kind="fact",
        provenance_kind=provenance_kind,
        sql_or_op_digest=sql_or_op_digest,
        sample_size=sample_size,
    )


def _mk_artifact(
    artifact_id: str,
    *,
    tool_name: str = "run_stat_tool",
    evidence_type: EvidenceType = EvidenceType.CHANGEPOINT_SCAN,
    level: DrillLevel = DrillLevel.CELL,
    brief_highlights: str = "测试产物",
    summary_dict: dict[str, Any] | None = None,
    sample_rows: list[dict[str, Any]] | None = None,
    claimable_metrics: dict[str, ClaimableMetric] | None = None,
    chart_spec_path: str | None = None,
) -> ToolArtifact:
    return ToolArtifact(
        artifact_id=artifact_id,
        tool_name=tool_name,
        evidence_type=evidence_type,
        level=level,
        grain="cell",
        coverage_status="complete",
        query_fingerprint=f"qf_{artifact_id}",
        semantic_fingerprint=f"sf_{artifact_id}",
        summary_json_path=f"/tmp/{artifact_id}.json",
        sha256="0" * 64,
        row_count=len(sample_rows or []) or 100,
        brief_highlights=brief_highlights,
        summary_dict=summary_dict or {},
        sample_rows=sample_rows or [],
        claimable_metrics=claimable_metrics or {},
        chart_spec_path=chart_spec_path,
    )


def _mk_ref(art: ToolArtifact) -> ArtifactRef:
    return ArtifactRef.model_validate({k: getattr(art, k) for k in ArtifactRef.model_fields})


# ---------------------------------------------------------------------------
# Task 1: 1s Periodic Positive & Verifier 3.0 Entity/Protocol Exemptions
# ---------------------------------------------------------------------------


def test_v72_verifier3_parenthesized_copula_ordinal_and_group_value_entities() -> None:
    claims = [_mk_claim("c1", -7.21, "dB", label="周期落差", metric_path="periodic.bfgain_delta")]
    entities = {
        "symIdx": [12, 13],
        "slot_in_frame": [7, 17],
        "resourceId": [0, 1],
        "wall_time_hms": ["10:11:21"],
    }

    good_text = (
        "主分裂维度为 ueSymPos（12 vs 13），同时存在 ueSymPos（符号位置）=12 vs 13、"
        "ueSymPos 为 12 与 13、ueSymPos 取值 12、13 及 分组取值=12, 13；"
        "帧内时隙为 slot_in_frame（7 vs 17），共分裂维度 resourceId（0 vs 1）；"
        "其中第 12 符号与第 7 时隙及第 0 资源表现异常，主落差 -7.21 dB。"
    )
    res_ok = verify_natural_report_dual_ledger(
        good_text,
        claims,
        queried_entities=entities,
        question="分析主分裂维度和取值对比",
    )
    assert res_ok["is_valid"], f"Unexpected violations: {res_ok['errors']}"

    # Anti-fabrication guard: unqueried ordinal / group value must STILL be rejected!
    bad_ordinal = verify_natural_report_dual_ledger(
        "第 99 符号表现异常，落差 -7.21 dB。",
        claims,
        queried_entities=entities,
        question="分析主分裂维度",
    )
    assert not bad_ordinal["is_valid"]
    assert "99" in bad_ordinal["bare_number_tokens"]

    bad_group_val = verify_natural_report_dual_ledger(
        "分组取值=88, 99，落差 -7.21 dB。",
        claims,
        queried_entities=entities,
        question="分析主分裂维度",
    )
    assert not bad_group_val["is_valid"]
    assert "88" in bad_group_val["bare_number_tokens"]


def test_v72_verifier3_pass2f_ii_resource_and_unwrapped_radio_slot_cardinality() -> None:
    claims = [_mk_claim("c1", -6.5, "dB", label="主差值", metric_path="periodic.delta")]

    # Case A: explicit slot_in_frame + resourceId + symIdx
    res_a = verify_natural_report_dual_ledger(
        "本轮共涉及 2 个资源、2 个时隙和 2 个符号，主差值 -6.5 dB。",
        claims,
        queried_entities={
            "resourceId": [0, 1],
            "slot_in_frame": [7, 17],
            "symIdx": [12, 13],
        },
        question="排查周期异常",
    )
    assert res_a["is_valid"], f"Unexpected violations: {res_a['errors']}"

    # Case B: unwrapped cross-frame radio_slot (>20 values, all mod-20 in {7, 17})
    unwrapped_slots = [2000 + f * 20 + s for f in range(30) for s in (7, 17)]
    res_b = verify_natural_report_dual_ledger(
        "共涉及 2 个时隙与 2 个资源，主差值 -6.5 dB。",
        claims,
        queried_entities={
            "radio_slot": unwrapped_slots,
            "resourceId": [0, 1],
        },
        question="排查周期异常",
    )
    assert res_b["is_valid"], f"Unexpected violations: {res_b['errors']}"

    # Anti-fabrication guard: claiming 4 resources / 4 slots when only 2 exist must FAIL
    res_bad = verify_natural_report_dual_ledger(
        "共涉及 4 个资源与 4 个时隙，主差值 -6.5 dB。",
        claims,
        queried_entities={
            "resourceId": [0, 1],
            "slot_in_frame": [7, 17],
        },
        question="排查周期异常",
    )
    assert not res_bad["is_valid"]
    assert "4" in res_bad["bare_number_tokens"]


def test_v72_verifier3_1sec_scope_from_hms_bucket_and_periodic_claims() -> None:
    claims = [_mk_claim("c1", -5.2, "dB", label="主跌落", metric_path="sql.delta")]

    # Follow-up question has NO literal "1s"/"1秒", but wall_time_hms spans <= 1s
    res_1s = verify_natural_report_dual_ledger(
        "在该 1 秒观测窗（10:11:21）内，1 秒内出现 -5.2 dB 落差。",
        claims,
        queried_entities={"wall_time_hms": ["10:11:21"]},
        question="继续拆解主分裂维度",
    )
    assert res_1s["is_valid"], f"Unexpected violations: {res_1s['errors']}"

    # Multi-second trace (>1s span) without "1s" in question must NOT blindly exempt "1 秒内"
    res_long = verify_natural_report_dual_ledger(
        "1 秒内出现 -5.2 dB 落差。",
        claims,
        queried_entities={"wall_time_hms": ["10:11:21", "10:11:45"]},
        question="继续拆解主分裂维度",
    )
    assert not res_long["is_valid"]
    assert "1" in res_long["bare_number_tokens"]


def test_v72_verifier3_pass3b_entity_bucket_targeted_formatting_hint() -> None:
    claims = [_mk_claim("c1", -7.21, "dB", label="主跌落")]
    res = verify_natural_report_dual_ledger(
        "其中 12 与 7 的落差为 -7.21 dB，另有无据值 43.7。",
        claims,
        queried_entities={"symIdx": [12, 13], "slot_in_frame": [7, 17]},
        question="检查周期突变",
    )
    assert not res["is_valid"]
    diags = {d["offending_token"]: d["fix_instruction"] for d in res["diagnostics"]}
    assert "symIdx=12" in diags["12"]
    assert "ueSymPos" not in diags["12"]
    assert "请删除该无据数值" not in diags["12"]
    assert "slot_in_frame=7" in diags["7"]
    assert "请删除该无据数值" in diags["43.7"]


def test_v72_verifier3_safe_protocol_ci_pvalue_alpha_and_nr_constants() -> None:
    claims_with_p = [
        _mk_claim("c1", 2.45, "dB", label="均值差"),
        _mk_claim("c_p", 0.0002, "", label="Mann-Whitney P 值", metric_path="compare.mw_p"),
    ]
    ok_text = (
        "均值差为 +2.45 dB（95% Bootstrap CI 显著，95% CI 不跨零，MW p < 0.001，p < 0.05，α=0.05）。"
        "按 3GPP 协议每帧 20 个时隙、10 ms 无线帧、0.5 ms 时隙及每时隙 14 个符号与 mod-1024 回绕口径对齐。"
    )
    res_ok = verify_natural_report_dual_ledger(ok_text, claims_with_p, question="对比 A/B 增益")
    assert res_ok["is_valid"], f"Unexpected violations: {res_ok['errors']}"

    # V-73: p < 0.05 MUST FAIL when no p-value claim exists in ledger
    claims_no_p = [_mk_claim("c1", 2.45, "dB", label="均值差")]
    res_no_p = verify_natural_report_dual_ledger(
        "均值差为 +2.45 dB（p < 0.05）。",
        claims_no_p,
        question="对比 A/B 增益",
    )
    assert not res_no_p["is_valid"]

    # V-73: p < 0.05 MUST FAIL when ledger mw_p >= 0.05
    claims_nonsig_p = [
        _mk_claim("c1", 2.45, "dB", label="均值差"),
        _mk_claim("c_p", 0.42, "", label="Mann-Whitney P 值", metric_path="compare.mw_p"),
    ]
    res_nonsig = verify_natural_report_dual_ledger(
        "均值差为 +2.45 dB（MW p < 0.05）。",
        claims_nonsig_p,
        question="对比 A/B 增益",
    )
    assert not res_nonsig["is_valid"]

    # Bare "10 ms" latency without NR frame context must STILL fail when not in ledger
    res_bad_ms = verify_natural_report_dual_ledger(
        "均值差 2.45 dB，时延为 10 ms。",
        claims_with_p,
        question="对比 A/B 增益",
    )
    assert not res_bad_ms["is_valid"]
    assert "10" in res_bad_ms["bare_number_tokens"]


def test_v72_synthesizer_periodic_priority_facts_clean_entity_syntax() -> None:
    art_sym = _mk_artifact(
        "art_p1",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        level=DrillLevel.CELL,
        brief_highlights="PERIODIC_INTRA_FRAME_MUTATION dominant_dim=ueSymPos",
        summary_dict={
            "mutation_regime": "PERIODIC_INTRA_FRAME_MUTATION",
            "periodic_mutation": {
                "dominant_dim": "ueSymPos",
                "dominant_dim_label": "符号位置",
                "co_splitting_dims": ["resourceId"],
                "pairing_level": "intra_slot",
                "group_stats": {"13": {"p50": 1.2}, "12": {"p50": 8.5}},
            },
        },
    )
    sig_sym = _extract_mutation_regime_signals([art_sym])
    assert sig_sym["has_genuine_mutation"] is True
    assert sig_sym["has_no_significant_mutation"] is False
    pf_text = " ".join(sig_sym["priority_facts"])
    assert "ueSymPos=12 vs 13" in pf_text
    assert "分组取值=" not in pf_text

    art_slot = _mk_artifact(
        "art_p2",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        level=DrillLevel.CELL,
        brief_highlights="PERIODIC_INTRA_FRAME_MUTATION dominant_dim=slot_in_frame",
        summary_dict={
            "mutation_regime": "PERIODIC_INTRA_FRAME_MUTATION",
            "periodic_mutation": {
                "dominant_dim": "slot_in_frame",
                "dominant_dim_label": "帧内时隙",
                "co_splitting_dims": [],
                "pairing_level": "intra_frame",
                "group_stats": {"17": {"p50": 1.5}, "7": {"p50": 9.1}},
            },
        },
    )
    sig_slot = _extract_mutation_regime_signals([art_slot])
    assert "slot_in_frame=7 vs 17" in " ".join(sig_slot["priority_facts"])


# ---------------------------------------------------------------------------
# Task 2: OM-04 & BT-10 Holdout Regressions + 0-LLM chat_summary Repair
# ---------------------------------------------------------------------------


def test_v72_om04_auto_derived_deltas_writeback_and_verifier_units_pp_and_loss_magnitude() -> None:
    # 1) Fallback build_small_group_auto_deltas written back into state['assembled_context']
    art_cmp = _mk_artifact(
        "art_om04_cmp",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.GROUP_COMPARISON,
        level=DrillLevel.CELL,
        summary_dict={"op": "compare_groups"},  # intentionally no auto_derived_deltas
        sample_rows=[
            {"role_arm": "A", "tb_total_bytes": 10000.02, "bler": 0.25},
            {"role_arm": "B", "tb_total_bytes": 6360.00, "bler": 0.0903},
        ],
    )
    state: dict[str, Any] = {"assembled_context": {"mounted_sources": ["l2_537"]}}
    _, deltas, _, _, _ = _extract_v3_dual_ledger_context(
        state,
        claim_registry={},
        artifacts=[art_cmp],
    )
    assert deltas, "Expected fallback build_small_group_auto_deltas to derive deltas"
    assert state["assembled_context"]["auto_derived_deltas"] == deltas
    assert any(abs(float(d.get("abs_delta", 0)) - 3640.02) < 0.05 for d in deltas)

    # 2) Verifier 3.0 accepts Bytes/字节, pp/百分点 for ratio claims, and loss/table-cell unsigned magnitudes
    claims = [
        _mk_claim("c_tpt", -3640.02, "bytes", label="吞吐差值", metric_path="sql.tpt_delta"),
        _mk_claim("c_bler", -0.1597, "ratio", label="BLER 差值", metric_path="sql.bler_delta"),
    ]
    report_ok = (
        "### 吞吐与误块率权衡\n"
        "- 版本 B 虽然 BLER 下降 15.97 pp（即 -15.97 个百分点），但以吞吐量净损失 3640.02 Bytes（3640.02 字节）为代价。\n"
        "| 指标项 | 变化幅度 |\n"
        "| --- | --- |\n"
        "| 吞吐损失（Bytes） | 3640.02 |\n"
        "| BLER 净降幅（pp） | 15.97 |\n"
    )
    res_ok = verify_natural_report_dual_ledger(report_ok, claims, question="对比吞吐与 BLER 差异")
    assert res_ok["is_valid"], f"Unexpected OM-04 violations: {res_ok['errors']}"

    # Guard: positive verb before unsigned magnitude of a negative delta MUST STILL FAIL!
    res_bad = verify_natural_report_dual_ledger(
        "版本 B 吞吐量增加了 3640.02 Bytes。",
        claims,
        question="对比吞吐差异",
    )
    assert not res_bad["is_valid"]
    assert "3640.02" in res_bad["bare_number_tokens"]


def test_v72_bt10_no_pink_elephant_filtered_entities_and_forbidden_coord_guard() -> None:
    claims = [_mk_claim("c1", -0.89, "", label="taValue 相关系数", metric_path="comut.taValue.r")]

    # 1) System prompt has ZERO literal "radio_slot" or "record_id" pink-elephant priming
    sys_p, payload = _build_v70_synth_prompts(
        question="哪些物理指标随时间与 usrRsrp 共变？",
        claims=claims,
        premise_verdicts=[],
        summary_points=["taValue 与 usrRsrp 呈强负相关（r=-0.89）。"],
        conclusion_kind="CAUSAL_ATTRIBUTION",
        boundaries=[],
        domain_facts=[],
        next_mining_leads=[],
        queried_entities={
            "radio_slot": [1001, 1002, 1003],
            "record_id": [1, 2, 3],
            "crnti": [41001],
        },
        forbidden_coord_cols=["radio_slot", "record_id", "frmNum"],
    )
    assert "radio_slot" not in sys_p
    assert "record_id" not in sys_p
    assert "radio_slot" not in payload["queried_entities"]
    assert "record_id" not in payload["queried_entities"]
    assert payload["queried_entities"]["crnti"] == [41001]

    # Small intra-frame radio_slot (when not forbidden) is cleanly renamed to slot_in_frame
    filtered_small = _filter_queried_entities_for_llm({"radio_slot": [7, 17], "file_row_id": [1, 2]})
    assert "radio_slot" not in filtered_small
    assert "file_row_id" not in filtered_small
    assert filtered_small["slot_in_frame"] == [7, 17]

    # 2) Verifier 3.0 flags FORBIDDEN_COORDINATE_COL when co_moving report writes radio_slot
    v_leak = verify_natural_report_dual_ledger(
        "已自动剔除 radio_slot 等坐标列，核心物理驱动为 taValue（r=-0.89）。",
        claims,
        question="哪些物理指标与 usrRsrp 共变？",
        forbidden_coordinate_cols=["radio_slot", "record_id", "frmNum"],
    )
    assert not v_leak["is_valid"]
    assert any(d["error_kind"] == "FORBIDDEN_COORDINATE_COL" for d in v_leak["diagnostics"])

    # 3) OPT-01 / Gate A: coordinate exclusion happens cleanly at operator entry via catalog.is_non_physical_field()
    # (no post-synth regex coordinate scrubbing in synthesizer.py!)
    from pathlib import Path
    from srs_agent.knowledge.catalog import KnowledgeCatalog

    cat = KnowledgeCatalog(Path(__file__).resolve().parents[1] / "knowledge_assets")
    for coord_col in ("radio_slot", "record_id", "ts_epoch_ms", "sounding_round_id", "frmNum"):
        assert cat.is_non_physical_field(coord_col), f"Coordinate column {coord_col!r} must be excluded at source"
    for phys_col in ("taValue", "usrRsrp", "preSinr"):
        assert not cat.is_non_physical_field(phys_col), f"Physical column {phys_col!r} must stay eligible"

    cm_art = _mk_artifact(
        "art_bt10",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.METRIC_COUPLING,
        level=DrillLevel.WINDOW,
        summary_dict={
            "op": "co_moving_causal_scan",
            "top_correlated": [{"column": "taValue", "r": -0.89}],
        },
        claimable_metrics={
            "comut.taValue.r": ClaimableMetric(
                metric_path="comut.taValue.r",
                value=-0.89,
                unit="",
                label="taValue 相关系数",
                provenance_kind="stat_tool",
                sample_size=120,
            )
        },
    )

    class _CleanPhysicalOnlyLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            return {
                "report_markdown": "### 共变扫描结论\n- 核心驱动物理指标为 taValue（r=-0.89，样本量 120 条）。",
                "chat_summary": "- 核心物理驱动指标为 taValue（r=-0.89）。",
            }

    llm = _CleanPhysicalOnlyLLM()
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_bt10",
            "question": "哪些物理指标与 usrRsrp 共变？",
            "assembled_context": {"mounted_sources": ["l1_srs"]},
        },
        llm_client=llm,
        claim_registry=cm_art.claimable_metrics,
        artifacts=[cm_art],
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
            summary_points=["taValue 相关性 -0.89。"],
        ),
    )
    assert llm.calls == 1
    assert "radio_slot" not in rep.direct_answer.lower()
    assert "record_id" not in rep.rendered_markdown.lower()
    assert "-0.89" in rep.rendered_markdown


def test_v72_zero_llm_chat_summary_repair_when_report_ok() -> None:
    cm = ClaimableMetric(
        metric_path="sql.preSinr_mean",
        value=18.4,
        unit="dB",
        label="preSinr 均值",
        provenance_kind="sandbox_sql",
        sample_size=200,
    )

    class _GoodReportBadSummaryLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            return {
                "report_markdown": "### 核心指标结论\n- 实测 preSinr 均值为 18.4 dB（样本量 200 条），整体信道质量良好。",
                "chat_summary": "- 实测 preSinr 均值为 18.4 dB，但虚构了一个 999.9 dB。",
            }

    llm = _GoodReportBadSummaryLLM()
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_0llm_cs",
            "question": "查看 preSinr 均值",
            "assembled_context": {"mounted_sources": ["l1_srs"]},
        },
        llm_client=llm,
        claim_registry={"c1": cm},
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["preSinr 均值为 18.4 dB。"],
        ),
        telemetry_out=tel,
    )
    assert llm.calls == 1, "Should NOT burn an LLM repair round when report_markdown passed!"
    assert tel["repair_attempts"] == 0
    assert "18.4" in rep.chat_summary
    assert "999.9" not in rep.chat_summary


# ---------------------------------------------------------------------------
# Task 3: W3-D1 / W3-C2 NO_SIGNIFICANT_MUTATION Suppression & Claim Priority
# ---------------------------------------------------------------------------


def test_v72_w3_d1_step_alerts_suppress_contradictory_no_sig_chart_and_priority_fact() -> None:
    art_no_sig = _mk_artifact(
        "art_tab1_nosig",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        level=DrillLevel.CELL,
        brief_highlights="NO_SIGNIFICANT_MUTATION 全窗平稳，无显著突变（bfgain_stream_spread_db）",
        summary_dict={"mutation_regime": "NO_SIGNIFICANT_MUTATION", "title": "bfgain_stream_spread_db 全窗平稳"},
        chart_spec_path="/tmp/fake_nosig.json",
    )
    art_step_chart = _mk_artifact(
        "art_tab2_step",
        tool_name="emit_chart",
        evidence_type=EvidenceType.SCATTER_CHART,
        level=DrillLevel.WINDOW,
        brief_highlights="已生成动态 SCATTER 图 `四流赋形增益` | ⚠️ 时序阶跃警示(bfGain0@10:05:12(8.59->1.19, delta=-7.4))",
        summary_dict={
            "chart_mode": "emit_chart",
            "title": "四流赋形增益时序",
            "regime_digest": {
                "step_alerts": ["bfGain0@10:05:12(8.59->1.19, delta=-7.4)"],
                "summary_line": "bfGain0 | ⚠️ 时序阶跃警示(bfGain0@10:05:12)",
            },
        },
        chart_spec_path="/tmp/fake_step.json",
    )

    ref_no_sig = _mk_ref(art_no_sig)
    ref_step = _mk_ref(art_step_chart)

    # 1) _inspect_chart_ref_meta classifies step_alerts chart as genuine mutation
    meta_step = _inspect_chart_ref_meta(ref_step, {"art_tab2_step": art_step_chart})
    assert meta_step["is_genuine_mut"] is True
    assert meta_step["is_no_sig_mut"] is False

    # 2) _filter_empty_placeholder_charts suppresses contradictory NO_SIGNIFICANT_MUTATION Tab 1
    kept = _filter_empty_placeholder_charts([ref_no_sig, ref_step], artifacts=[art_no_sig, art_step_chart])
    assert [r.artifact_id for r in kept] == ["art_tab2_step"]

    # 3) _extract_mutation_regime_signals suppresses 【平稳无突变结论前置】
    sig = _extract_mutation_regime_signals([art_no_sig, art_step_chart])
    assert sig["has_genuine_mutation"] is True
    assert sig["has_no_significant_mutation"] is False
    assert not any("平稳无突变结论前置" in pf for pf in sig["priority_facts"])

    # 4) Significant non-degenerate l1.stream.* delta claim ALSO suppresses NO_SIGNIFICANT_MUTATION
    sig_claim = _extract_mutation_regime_signals(
        [art_no_sig],
        claims=[_mk_claim("c_s0", -7.4, "dB", metric_path="l1.stream.instBfSinrGain[0].delta")],
    )
    assert sig_claim["has_genuine_mutation"] is True
    assert sig_claim["has_no_significant_mutation"] is False

    # 5) Control: genuine flat window without step alerts or significant deltas keeps NO_SIGNIFICANT_MUTATION (without forced 全窗平稳 banner)
    sig_flat = _extract_mutation_regime_signals([art_no_sig])
    assert sig_flat["has_no_significant_mutation"] is True
    assert not any("平稳无突变结论前置" in pf for pf in sig_flat["priority_facts"])


def test_v72_prioritize_claims_demotes_degenerate_zero_window_contrast() -> None:
    c_zero_contrast = _mk_claim(
        "c_zero",
        0.0,
        "dB",
        label="流0变点差值",
        metric_path="l1.stream.instBfSinrGain[0].delta",
        provenance_kind="stat_tool",
        sql_or_op_digest="decompose_window_contrast",
    )
    c_real_sql = _mk_claim(
        "c_sql",
        8.59,
        "dB",
        label="SQL 实测流0均值",
        metric_path="sql.bf0_mean",
        provenance_kind="sandbox_sql",
        sample_size=200,
    )
    c_zero_om02_sql = _mk_claim(
        "c_om02",
        0.0,
        "条",
        label="空集计数",
        metric_path="sql.cnt",
        provenance_kind="sandbox_sql",
        sample_size=0,
    )
    ordered = _prioritize_claims_for_display([c_zero_contrast, c_real_sql, c_zero_om02_sql])
    ids = [c.claim_id for c in ordered]
    assert ids.index("c_sql") < ids.index("c_zero")
    assert ids.index("c_om02") < ids.index("c_zero")


# ---------------------------------------------------------------------------
# Task 4: PARTIAL_BUDGET, BT-08 Carry-Forward, dual_panel_metrics & INV-3
# ---------------------------------------------------------------------------


def test_v72_investigator_loopback_bonus_plus2_and_static_prompt_lock() -> None:
    s = SimpleNamespace(
        v70_max_steps_standard=8,
        v70_max_llm_calls_standard=12,
        v70_max_steps_deep_dive=12,
        v70_max_llm_calls_deep_dive=16,
    )
    assert _resolve_budgets("STANDARD", s, critic_loopbacks=0) == (8, 12)
    assert _resolve_budgets("STANDARD", s, critic_loopbacks=1) == (10, 14)
    assert _resolve_budgets("STANDARD", s, critic_loopbacks=3) == (10, 14)  # capped at 1 loopback
    assert _resolve_budgets("DEEP_DIVE", s, critic_loopbacks=0) == (12, 16)
    assert _resolve_budgets("DEEP_DIVE", s, critic_loopbacks=1) == (14, 18)
    assert _resolve_budgets("DEEP_DIVE", s, critic_loopbacks=2) == (16, 20)

    # Static system prompt byte-lock & verbatim SQL ordering rule
    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert "ORDER BY uwTime LIMIT 12" in p1

    # dual_panel_metrics schema clarifies single secondary metric OR 2+ list
    emit_tool = next(t for t in V70_TOOL_SCHEMAS if t["function"]["name"] == "emit_chart")
    dp_desc = emit_tool["function"]["parameters"]["properties"]["dual_panel_metrics"]["description"]
    assert "single secondary metric" in dp_desc
    assert "y_cols[0]" in dp_desc
    assert "2+ metrics" in dp_desc


def test_v72_investigator_turn_context_inv3_carry_forward_and_contrast_anchor_guidance() -> None:
    state: dict[str, Any] = {
        "question": "按 resourceId 拆解突变前后的 RSRP 变化",
        "effort_tier": "STANDARD",
        "audit_events": [
            {
                "op": "audit_confounders",
                "carried_from_prior_turn": True,
                "view": "v_l1_srs_valid",
            }
        ],
        "working_memory": {
            "active_plan": {
                "title": "变点分析",
                "active_contrast_anchor": {
                    "anchor_id": "anc_1",
                    "changepoint_ts_ms": 1700000040000,
                    "changepoint_wall_hms": "10:00:40",
                    "changepoint_sfn_slot": "SFN 198 Slot 0",
                    "ref_ts_ms": [1700000000000, 1700000040000],
                    "anom_ts_ms": [1700000040000, 1700000080000],
                    "trigger_metric": "usrRsrp",
                },
            }
        },
    }
    ctx = build_turn_user_context(state)
    assert "Prior-Turn Confounder Audit Satisfied (INV-3 carried forward" in ctx
    assert "Do NOT re-run `audit_confounders`" in ctx
    assert "decompose_window_contrast" in ctx
    assert "PREFERRED for follow-up breakdown around t0" in ctx


def test_v72_critic_gate_single_dataset_causal_attribution_no_false_inv3() -> None:
    # 1) Single-dataset CAUSAL_ATTRIBUTION with decompose_window_contrast -> PASS (no false INV-3!)
    st_single_probe: dict[str, Any] = {
        "question": "定位 60002 用户吞吐低的原因",
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "audit_events": [],
        "mounted_sources": ["l1_srs", "l2_537"],
        "claim_registry": {
            "c1": {"metric_path": "l1.res.delta", "value": -12.4, "unit": "dB", "label": "RSRP 差值"},
        },
        "artifacts": [
            {
                "artifact_id": "art_decomp",
                "tool_name": "run_stat_tool",
                "evidence_type": "window_contrast",
                "summary_dict": {"op": "decompose_window_contrast"},
            }
        ],
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.CAUSAL_ATTRIBUTION.value,
            "summary_points": ["60002 存在 suRank=4 到 schRank=1 的流数剪刀差导致吞吐受限。"],
            "premise_verdicts": [],
        },
    }
    gate_probe = evaluate_layer_a_gate(st_single_probe)
    assert gate_probe["verdict"] == "PASS", f"Unexpected gate failure: {gate_probe}"
    assert "INV-3" not in gate_probe["triggered_rules"]

    # 2) V-73: Single-dataset CAUSAL_ATTRIBUTION with arbitrary grouped SQL (GROUP BY crnti) MUST fire INV-3
    st_single_sql = {
        **st_single_probe,
        "artifacts": [
            {
                "artifact_id": "art_sql",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "summary_dict": {
                    "sql": "SELECT crnti, AVG(schRank) FROM v_l2_537_valid GROUP BY crnti",
                    "rows": [{"crnti": 60001, "r": 3.0}, {"crnti": 60002, "r": 1.0}],
                },
            }
        ],
    }
    err_sql = _check_inv3_confounder_audit(st_single_sql, st_single_sql["artifacts"], st_single_sql["conclusion_proposal"])
    assert err_sql is not None and "INV-3" in err_sql

    # 3) Dual-arm A/B CAUSAL_ATTRIBUTION without audit_confounders -> MUST STILL FIRE INV-3!
    st_dual_arm = {
        **st_single_probe,
        "has_ab_arms": True,
        "ab_arm_dataset_ids": {"A": "ds_a", "B": "ds_b"},
    }
    err_dual = _check_inv3_confounder_audit(st_dual_arm, st_dual_arm["artifacts"], st_dual_arm["conclusion_proposal"])
    assert err_dual is not None and "INV-3" in err_dual

    # 4) AB_EVALUATION without audit_confounders -> MUST STILL FIRE INV-3!
    st_ab_eval = {
        **st_single_probe,
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.AB_EVALUATION.value,
            "summary_points": ["版本 B 增益显著。"],
            "premise_verdicts": [],
        },
    }
    err_ab = _check_inv3_confounder_audit(st_ab_eval, st_ab_eval["artifacts"], st_ab_eval["conclusion_proposal"])
    assert err_ab is not None and "INV-3" in err_ab
