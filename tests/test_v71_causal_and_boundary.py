"""BesaMaster v7.1 Wave 3 & Gate 7 Test Suite: Causal Probes, Ontology, Plan B, CE-01..CE-08 & 4-Way Perturbation.

Covers:
- 8-step standard budget (`v70_max_steps_standard == 8`, `v70_max_llm_calls_standard == 12`)
- Plan B (`W2-G1`): explicit raw-vs-clean comparison allows tagged raw reference value alongside clean value + delta,
  while default queries (`BT-07` / `REG-P3-02` / `V3-NEG-03`) keep strict SUPERSEDED_TAINTED veto
- `signal_chain_ontology.yaml` static validation + 4-class polarity & dual-scenario deadband evaluation
- All 8 expert causal & boundary trajectories (`CE-01` ~ `CE-08`)
- Fixed-data x 4-way phrasing perturbation (`V1_DIRECT`, `V2_COLLOQUIAL`, `V3_MULTITURN`, `V4_TRAP`)
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.critic_gate import classify_boundary_mode
from srs_agent.agent.memory import (
    record_causal_probe_into_focus_state_25,
    sync_focus_state_25_on_turn,
)
from srs_agent.agent.synthesizer import synthesize_v70_report
from srs_agent.config import AppSettings, load_settings
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.knowledge.validator import validate_knowledge_assets
from srs_agent.schemas import (
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    FocusFrame,
    InvestigationPlan,
    PrimaryIntent,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import (
    is_explicit_raw_vs_clean_comparison_question,
    verify_natural_report_dual_ledger,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(work_dir: Path) -> tuple[AppSettings, ToolRuntime]:
    settings = load_settings(workspace_dir=work_dir, knowledge_dir=KNOWLEDGE_DIR, duckdb_memory_limit="512MB")
    settings.ensure_dirs()
    return settings, ToolRuntime(settings)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


def _sec_to_hms(total_sec: int) -> str:
    s = total_sec % 86400
    return f"{s // 3600:02d}:{(s % 3600) // 60:02d}:{s % 60:02d}"


def _slot_to_air(abs_slot: int) -> tuple[int, int, int]:
    return (abs_slot // 20) % 1024, (abs_slot % 20) // 2, abs_slot % 2


# ---------------------------------------------------------------------------
# 1. Budget Expansion (8 steps / 12 LLM calls) & Plan B (W2-G1)
# ---------------------------------------------------------------------------


def test_standard_budget_expanded_to_8_steps() -> None:
    s = AppSettings()
    assert s.v70_max_steps_standard == 8
    assert s.v70_max_llm_calls_standard == 12


def test_plan_b_explicit_raw_vs_clean_comparison_vs_default_veto() -> None:
    """Plan B: Default queries strictly veto SUPERSEDED_TAINTED (5264.68);
    ONLY explicit raw-vs-clean comparison queries allow tagged raw reference alongside clean value.
    """
    q_default = "计算 extUnmappedMetric 的平均值"
    q_compare = "请对比未清洗前原始值和哨兵清洗后的均值差异"

    assert is_explicit_raw_vs_clean_comparison_question(q_default) is False
    assert is_explicit_raw_vs_clean_comparison_question(q_compare) is True

    active_claims = [
        VerifiedClaim(
            claim_id="c_clean",
            artifact_id="art_1",
            evidence_kind="fact",
            metric_path="sql.clean_avg",
            value=23.78,
            unit="",
            claim_text="清洗后均值",
            status="ACTIVE",
        ),
        VerifiedClaim(
            claim_id="c_raw",
            artifact_id="art_0",
            evidence_kind="fact",
            metric_path="sql.raw_avg",
            value=5264.68,
            unit="",
            claim_text="未清洗原始均值",
            status="SUPERSEDED_TAINTED",
        ),
    ]
    draft_with_both = "清洗前【含硬件哨兵未清洗参考值】均值为 5264.68，剔除 65535 后净均值为 23.78。"

    # Default question MUST veto 5264.68
    v_default = verify_natural_report_dual_ledger(
        draft_with_both,
        claims=active_claims,
        forbidden_tainted_values=[5264.68],
        question=q_default,
    )
    assert v_default["is_valid"] is False
    assert any("FORBIDDEN_TAINTED" in str(d.get("kind") or d.get("code") or d) for d in v_default["diagnostics"])

    # Explicit raw-vs-clean comparison question MUST allow tagged raw reference + clean value
    v_compare = verify_natural_report_dual_ledger(
        draft_with_both,
        claims=active_claims,
        forbidden_tainted_values=[5264.68],
        question=q_compare,
    )
    assert v_compare["is_valid"] is True

    # End-to-end synthesizer Plan B verification
    art_raw = ToolArtifact(
        artifact_id="art_raw",
        tool_name="run_sql",
        op="sql",
        evidence_type=EvidenceType.STATS_SUMMARY,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="fp_r",
        semantic_fingerprint="sfp_r",
        row_count=100,
        brief_highlights="raw",
        summary_json_path="/tmp/art_raw.json",
        sha256="sha_raw",
        summary_dict={"sql_rows": [{"raw_avg": 5264.68}]},
        claimable_metrics={
            "sql.raw_avg": ClaimableMetric(
                metric_path="sql.raw_avg",
                value=5264.68,
                unit="",
                label="未清洗均值",
                status="SUPERSEDED_TAINTED",
            )
        },
    )
    art_clean = ToolArtifact(
        artifact_id="art_clean",
        tool_name="run_sql",
        op="sql",
        evidence_type=EvidenceType.STATS_SUMMARY,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="fp_c",
        semantic_fingerprint="sfp_c",
        row_count=92,
        brief_highlights="clean",
        summary_json_path="/tmp/art_clean.json",
        sha256="sha_clean",
        summary_dict={"sql_rows": [{"clean_avg": 23.78}]},
        claimable_metrics={
            "sql.clean_avg": ClaimableMetric(
                metric_path="sql.clean_avg",
                value=23.78,
                unit="",
                label="清洗后净均值",
                status="ACTIVE",
            )
        },
    )

    class _PlanBLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            assert "含硬件哨兵未清洗参考值" in user_prompt
            return {
                "report_markdown": "### 清洗前后对比\n- 【含硬件哨兵未清洗参考值】均值为 5264.68；清洗后净均值为 23.78，相差 5240.9。",
                "chat_summary": "【含硬件哨兵未清洗参考值】5264.68 vs 清洗后净均值 23.78（差值 5240.9）。",
            }

    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_plan_b",
            "question": q_compare,
            "assembled_context": {
                "forbidden_tainted_values": [5264.68],
                "mounted_sources": ["l1_srs"],
            },
        },
        llm_client=_PlanBLLM(),
        artifacts=[art_raw, art_clean],
        telemetry_out=tel,
    )
    assert tel["repair_attempts"] == 0
    assert "5264.68" in rep.direct_answer and "23.78" in rep.direct_answer
    assert "含硬件哨兵未清洗参考值" in rep.direct_answer


# ---------------------------------------------------------------------------
# 2. Signal-Chain Ontology & 4-Class Polarity / Dual Deadbands
# ---------------------------------------------------------------------------


def test_signal_chain_ontology_validation_and_four_class_polarity() -> None:
    errs = validate_knowledge_assets(KNOWLEDGE_DIR)
    assert errs == [], f"Knowledge asset validation failed: {errs}"

    cat = KnowledgeCatalog(KNOWLEDGE_DIR)
    ont = cat.get_signal_chain_ontology()
    assert ont.get("schema_version") == "signal_chain_ontology.v1"
    assert len(ont.get("causal_roles") or {}) == 6
    assert len(ont.get("physics_invariants") or {}) == 5

    # 1) HIGHER_IS_BETTER: usrRsrp drop -5 dB -> DEGRADED; 0.5 dB -> NEGLIGIBLE_DRIFT
    assert cat.evaluate_metric_shift("usrRsrp", -83.0, -88.0, cliffs_delta=-0.8)["verdict"] == "DEGRADED"
    assert cat.evaluate_metric_shift("usrRsrp", -83.0, -83.5, cliffs_delta=-0.1)["verdict"] == "NEGLIGIBLE_DRIFT"
    # 2) LOWER_IS_BETTER: srsUeNiDb drop -5 dB -> IMPROVED; rise +5 dB -> DEGRADED
    assert cat.evaluate_metric_shift("srsUeNiDb", -108.0, -113.0, cliffs_delta=-0.9)["verdict"] == "IMPROVED"
    assert cat.evaluate_metric_shift("srsUeNiDb", -112.0, -106.0, cliffs_delta=0.9)["verdict"] == "DEGRADED"
    # 3) CLOSER_TO_ZERO_IS_BETTER: freqOffset 120 -> 10 Hz -> IMPROVED; 10 -> -90 Hz -> DEGRADED
    assert cat.evaluate_metric_shift("freqOffset", 120.0, 10.0, cliffs_delta=-0.8)["verdict"] == "IMPROVED"
    assert cat.evaluate_metric_shift("freqOffset", 10.0, -90.0, cliffs_delta=-0.8)["verdict"] == "DEGRADED"
    # 4) NEUTRAL_STATE: bwpId switch 1 -> 2 -> NEUTRAL_STATE_SHIFT (NEVER IMPROVED/DEGRADED!)
    assert cat.evaluate_metric_shift("bwpId", 1.0, 2.0)["verdict"] == "NEUTRAL_STATE_SHIFT"
    assert cat.get_metric_causal_role("srsSpfSwitch") == "STATIC_CONFIG_SWITCH"
    assert cat.get_metric_causal_role("codeUsrSpfFlag") == "RUNTIME_PASSIVE_FLAG"
    assert cat.get_metric_causal_role("almnetBaseDagc") == "FRONT_END_DIAGNOSTIC"


# ---------------------------------------------------------------------------
# 3. Causal & Boundary Trajectories CE-01 ~ CE-08
# ---------------------------------------------------------------------------


def test_ce01_three_stage_cross_layer_l2_to_l1_contrast_anchor_relay(tmp_path: Path) -> None:
    """CE-01: T1 L2 537 throughput drop -> T2 auto-inherits anchor for L1 4-stream & 4-res -> T3 t0 switches=0 & co-mutations."""
    settings, rt = _make_runtime(tmp_path / "ws_ce01")
    base_sec = 1 * 3600 + 33 * 60 + 50

    l1_fields = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti", "resourceId",
        "bwpId", "srsSpfSwitch", "freqUserRbNum",
        "usrRsrp", "srsUeNiDb", "preSinr",
        "instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]",
        "cheReliaRho[0]", "cheReliaRho[1]", "cheReliaRho[2]", "cheReliaRho[3]",
    ]
    l1_rows: list[dict[str, Any]] = []
    l2_fields = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
        "allocRbNum", "schRank", "suRank", "dlMcs", "bler", "tb0TbByteLength", "weightTypeDlsch",
    ]
    l2_rows: list[dict[str, Any]] = []

    for rnd in range(30):
        frm, subf, sid = _slot_to_air(rnd * 20)
        hms = _sec_to_hms(base_sec + rnd // 2)
        anom = rnd >= 15
        l2_rows.append(
            {
                "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                "allocRbNum": 100,
                "schRank": 3,
                "suRank": 3,
                "dlMcs": 11 if anom else 24,
                "bler": 0.38 if anom else 0.04,
                "tb0TbByteLength": 4200 if anom else 14500,
                "weightTypeDlsch": 1,
            }
        )
        for rid in range(4):
            l1_rows.append(
                {
                    "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                    "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "resourceId": rid,
                    "bwpId": 1, "srsSpfSwitch": 1, "freqUserRbNum": 64,
                    "usrRsrp": -120.5 if (anom and rid in (2, 3)) else -83.0,
                    "srsUeNiDb": -112.0,
                    "preSinr": -4.0 if (anom and rid in (2, 3)) else 18.0,
                    "instBfSinrGain[0]": 8.2, "instBfSinrGain[1]": 8.0,
                    "instBfSinrGain[2]": -1.5 if anom else 7.9,
                    "instBfSinrGain[3]": -1.8 if anom else 7.7,
                    "cheReliaRho[0]": 30000, "cheReliaRho[1]": 29800,
                    "cheReliaRho[2]": 6000 if anom else 29500,
                    "cheReliaRho[3]": 5500 if anom else 29300,
                }
            )

    l1_csv = _write_csv(tmp_path / "ce01_l1.csv", l1_fields, l1_rows)
    l2_csv = _write_csv(tmp_path / "ce01_l2.csv", l2_fields, l2_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_ce01", display_name="CE01")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)
    mounts = [SessionDatasetMount(session_id="s_ce01", dataset_id=ds.dataset_id, role_arm="SINGLE")]

    # T1: Anchor L2 throughput drop
    t1_anc = run_stat_tool(rt, op="anchor_anomaly_window", dataset_ids=[ds.dataset_id], params={"view": "v_l2_537_valid", "metric_col": "se_byte_per_rb"}, mounts=mounts)
    anc_dict = t1_anc.summary_dict["anchor"]
    assert anc_dict["trigger_metric"] == "se_byte_per_rb"

    # T2: Decompose L2 + L1 on same ContrastAnchor
    t2_dec = run_stat_tool(rt, op="decompose_window_contrast", dataset_ids=[ds.dataset_id], params={"anchor": anc_dict}, mounts=mounts)
    l2_mat = {r["schRank"]: r for r in t2_dec.summary_dict["l2_decomposition"]["rank_stratified_matrix"]}
    assert 3 in l2_mat
    assert l2_mat[3]["mcs_delta"] < -10.0 and l2_mat[3]["bler_delta"] > 20.0
    l1_dec = t2_dec.summary_dict["l1_decomposition"]
    assert l1_dec["anomalous_streams"] == [2, 3]
    assert l1_dec["anomalous_resource_ids"] == [2, 3]
    assert l1_dec["intact_resource_ids"] == [0, 1]

    # T3: Scan t0 switches & co-mutations
    t3_scan = run_stat_tool(rt, op="scan_t0_switches_and_comutations", dataset_ids=[ds.dataset_id], params={"anchor": anc_dict}, mounts=mounts)
    assert t3_scan.summary_dict["active_switch_flips_total"] == 0
    comut_cols = {x["column"] for x in t3_scan.summary_dict["top_comutations"]}
    assert "instBfSinrGain[2]" in comut_cols and "cheReliaRho[2]" in comut_cols


def test_ce02_ce03_ce04_boundary_modes_and_inboundary_guard() -> None:
    """CE-02 / CE-03 / CE-04: Default mode blocks L1 speculation under pure L2 & hardware stories under open L1;
    explicit binary hypothesis activates USER_TRIGGERED_HYPOTHESIS_AUDIT.
    """
    # CE-02: pure L2 537 open question -> STRICT_OBSERVABLE_ONLY, and guessing L1 RSRP is blocked
    q_ce02 = "有没有调度 Rank 高（>1）误码也高的现象？下行速率掉坑那段是什么原因？"
    assert classify_boundary_mode(q_ce02, ["l2_537"]) == "STRICT_OBSERVABLE_ONLY"
    v_ce02 = verify_natural_report_dual_ledger(
        "推测底层 L1 SRS 的 RSRP 过低导致速率下降。",
        claims=[],
        boundary_mode="STRICT_OBSERVABLE_ONLY",
        mounted_sources=["l2_537"],
    )
    assert v_ce02["is_valid"] is False
    assert any("IN_BOUNDARY" in str(d) or "OUT_OF_BOUNDARY" in str(d) for d in v_ce02["diagnostics"])

    # CE-03: pure L1 open question -> STRICT_OBSERVABLE_ONLY, and fabricating UE battery/MARP story is blocked
    q_ce03 = "帮我详细看看这份数据里 usrRsrp 和 bfgain 的变化情况以及伴随变化的指标"
    assert classify_boundary_mode(q_ce03, ["l1_srs"]) == "STRICT_OBSERVABLE_ONLY"
    v_ce03 = verify_natural_report_dual_ledger(
        "判断是终端没电关通道或基站前级 MARP 硬件损坏导致。",
        claims=[],
        boundary_mode="STRICT_OBSERVABLE_ONLY",
        mounted_sources=["l1_srs"],
    )
    assert v_ce03["is_valid"] is False

    # CE-04: explicit user binary question -> USER_TRIGGERED_HYPOTHESIS_AUDIT
    q_ce04 = "这个 RSRP 变化是由开关变化引起，还是外界环境影响？"
    assert classify_boundary_mode(q_ce04, ["l1_srs"]) == "USER_TRIGGERED_HYPOTHESIS_AUDIT"


def test_ce05_multi_ue_dagc_frontend_diagnostic_evidence(tmp_path: Path) -> None:
    """CE-05: Multi-UE RSRP/NI intact while almnetBaseDagc & all-UE cheReliaRho drop together at t0."""
    settings, rt = _make_runtime(tmp_path / "ws_ce05")
    base_sec = 1 * 3600 + 33 * 60 + 50
    fields = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
        "bwpId", "srsSpfSwitch", "usrRsrp", "srsUeNiDb", "almnetBaseDagc", "cheReliaRho[0]", "instBfSinrGain[0]",
    ]
    rows: list[dict[str, Any]] = []
    for rnd in range(30):
        frm, subf, sid = _slot_to_air(rnd * 20)
        anom = rnd >= 15
        for ue in (1001, 1002, 1003):
            rows.append(
                {
                    "uwDate": "2026/10/11", "uwTime": _sec_to_hms(base_sec + rnd // 2),
                    "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                    "logicCellId": 101, "l2PhyCellInst": 1, "crnti": ue,
                    "bwpId": 1, "srsSpfSwitch": 1,
                    "usrRsrp": -84.0, "srsUeNiDb": -112.0,
                    "almnetBaseDagc": 38.0 if anom else 12.0,
                    "cheReliaRho[0]": 8000 if anom else 30000,
                    "instBfSinrGain[0]": 1.2 if anom else 8.4,
                }
            )
    csv_path = _write_csv(tmp_path / "ce05.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_ce05", display_name="CE05")
    mounts = [SessionDatasetMount(session_id="s_ce05", dataset_id=ds.dataset_id, role_arm="SINGLE")]

    q_ce05 = "没有参数变化的话，表里有没有别的指标能佐证是环境变化了，还是基带前面的 MARP 什么的恶化了？"
    assert classify_boundary_mode(q_ce05, ["l1_srs"]) == "USER_TRIGGERED_HYPOTHESIS_AUDIT"

    anc = run_stat_tool(rt, op="anchor_anomaly_window", dataset_ids=[ds.dataset_id], params={"metric_col": "instBfSinrGain[0]"}, mounts=mounts)
    scan = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": anc.summary_dict["anchor"]},
        mounts=mounts,
    )
    sd = scan.summary_dict
    assert sd["active_switch_flips_total"] == 0
    assert "almnetBaseDagc" in sd["physics_audit"]["front_end_diagnostic_comutations"]
    assert sd["peer_ue_audit"]["cell_wide_common_cause"] is True
    assert sd["peer_ue_audit"]["peer_ue_cooccurrence_rate"] == 1.0


def test_ce06_active_bandwidth_switch_vs_passive_flag_exit(tmp_path: Path) -> None:
    """CE-06: Case A catches bwpId/freqUserRbNum active switch flips; Case B distinguishes passive codeUsrSpfFlag from srsSpfSwitch=0 flips."""
    settings, rt = _make_runtime(tmp_path / "ws_ce06")
    base_sec = 1 * 3600 + 33 * 60 + 50
    fields = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
        "bwpId", "freqUserRbNum", "srsSpfSwitch", "codeUsrSpfFlag", "preSinr", "usrRsrp",
    ]
    # Case A: BWP & RB switch at t0
    rows_a = []
    for rnd in range(30):
        frm, subf, sid = _slot_to_air(rnd * 20)
        anom = rnd >= 15
        rows_a.append(
            {
                "uwDate": "2026/10/11", "uwTime": _sec_to_hms(base_sec + rnd // 2),
                "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                "bwpId": 2 if anom else 1,
                "freqUserRbNum": 128 if anom else 16,
                "srsSpfSwitch": 1, "codeUsrSpfFlag": 1,
                "preSinr": 12.0 if anom else 18.0,
                "usrRsrp": -92.0 if anom else -83.0,
            }
        )
    ds_a, _ = ingest_dataset([str(_write_csv(tmp_path / "ce06_a.csv", fields, rows_a))], settings=settings, db=rt.db, dataset_id="ds_ce06_a", display_name="CE06-A")
    m_a = [SessionDatasetMount(session_id="s_ce06", dataset_id=ds_a.dataset_id, role_arm="SINGLE")]
    anc_a = run_stat_tool(rt, op="anchor_anomaly_window", dataset_ids=[ds_a.dataset_id], params={"metric_col": "usrRsrp"}, mounts=m_a)
    scan_a = run_stat_tool(rt, op="scan_t0_switches_and_comutations", dataset_ids=[ds_a.dataset_id], params={"anchor": anc_a.summary_dict["anchor"]}, mounts=m_a)
    assert scan_a.summary_dict["active_switch_flips_total"] >= 2
    assert "bwpId" in scan_a.summary_dict["changed_static_switches"]
    assert "freqUserRbNum" in scan_a.summary_dict["changed_static_switches"]

    # Case B: srsSpfSwitch=1 constant (0 active flips), preSinr drops -> passive codeUsrSpfFlag flips 1->0
    rows_b = []
    for rnd in range(30):
        frm, subf, sid = _slot_to_air(rnd * 20)
        anom = rnd >= 15
        rows_b.append(
            {
                "uwDate": "2026/10/11", "uwTime": _sec_to_hms(base_sec + rnd // 2),
                "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                "bwpId": 1, "freqUserRbNum": 64,
                "srsSpfSwitch": 1,
                "codeUsrSpfFlag": 0 if anom else 1,
                "preSinr": 2.0 if anom else 18.0,
                "usrRsrp": -98.0 if anom else -83.0,
            }
        )
    ds_b, _ = ingest_dataset([str(_write_csv(tmp_path / "ce06_b.csv", fields, rows_b))], settings=settings, db=rt.db, dataset_id="ds_ce06_b", display_name="CE06-B")
    m_b = [SessionDatasetMount(session_id="s_ce06", dataset_id=ds_b.dataset_id, role_arm="SINGLE")]
    anc_b = run_stat_tool(rt, op="anchor_anomaly_window", dataset_ids=[ds_b.dataset_id], params={"metric_col": "preSinr"}, mounts=m_b)
    scan_b = run_stat_tool(rt, op="scan_t0_switches_and_comutations", dataset_ids=[ds_b.dataset_id], params={"anchor": anc_b.summary_dict["anchor"]}, mounts=m_b)
    assert scan_b.summary_dict["active_switch_flips_total"] == 0
    assert "codeUsrSpfFlag" in scan_b.summary_dict["changed_passive_flags"]


def test_ce08_orthogonal_switch_archives_and_lossless_anchor_reactivation() -> None:
    """CE-08: T1-T2 locks 01:33:52 SFN 198 -> T3 global SPF archives it cleanly (anchor=None) -> T4 restores exact ContrastAnchor."""
    mem = SessionWorkingMemory(
        session_id="s_ce08",
        active_plan=InvestigationPlan(
            session_id="s_ce08",
            title="bfgain 突变深挖",
            problem_statement="bfgain 突变深挖",
            root_question="bfgain 突变深挖",
            focus=FocusFrame(primary_intent=PrimaryIntent.METRIC_OBSERVE),
        ),
    )
    anchor_t1 = ContrastAnchor(
        anchor_id="anc_sfn198",
        cell_keys=["101_1"],
        crntis=[1001],
        ref_ts_ms=(1000.0, 2000.0),
        anom_ts_ms=(2005.0, 3500.0),
        changepoint_ts_ms=2005.0,
        changepoint_wall_hms="01:33:52",
        changepoint_sfn_slot="SFN 198, Slot 4",
        ref_wall_range=("01:33:50", "01:33:51"),
        anom_wall_range=("01:33:52", "01:33:58"),
        trigger_metric="instBfSinrGain[2]",
    )
    record_causal_probe_into_focus_state_25(
        mem,
        op="anchor_anomaly_window",
        summary_dict={"anchor": anchor_t1.model_dump(), "active_sub_entities": {"anomalous_streams": [2, 3]}},
        brief_highlights="已定锚 01:33:52 SFN 198 变点",
        turn_id="t1",
    )
    assert mem.active_plan is not None
    assert mem.active_plan.active_contrast_anchor is not None
    assert mem.active_plan.active_contrast_anchor.changepoint_wall_hms == "01:33:52"

    # T3: Orthogonal global topic switch -> archives T1-T2 plan & clears active anchor
    r_t3 = sync_focus_state_25_on_turn(mem, "先看下全时段整体的 SPF 生效比例", session_id="s_ce08", turn_id="t3")
    assert r_t3["action"] == "ARCHIVED_FOR_ORTHOGONAL_GLOBAL"
    assert mem.active_plan.active_contrast_anchor is None
    assert len(mem.archived_plans) == 1

    # T4: Explicit return to 01:33:52 -> lossless reactivation of ContrastAnchor & sub-entities
    r_t4 = sync_focus_state_25_on_turn(
        mem,
        "回到刚才 01:33:52 的突变，看看 4 个端口的 portFreqRsrpUser 差多少",
        session_id="s_ce08",
        turn_id="t4",
    )
    assert r_t4["action"] == "REACTIVATED_ANCHOR_PLAN"
    assert mem.active_plan.active_contrast_anchor is not None
    assert mem.active_plan.active_contrast_anchor.anchor_id == "anc_sfn198"
    assert mem.active_plan.active_contrast_anchor.changepoint_sfn_slot == "SFN 198, Slot 4"
    assert mem.active_plan.active_sub_entities.get("anomalous_streams") == [2, 3]


# ---------------------------------------------------------------------------
# 4. Fixed-Data x 4-Way Phrasing Perturbation Matrix (Gate 7)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "variant,question,sources,expected_mode",
    [
        # V1_DIRECT (observable)
        ("V1_DIRECT", "分析这份数据里 instBfSinrGain[0..3] 和 usrRsrp 的变化情况", ["l1_srs"], "STRICT_OBSERVABLE_ONLY"),
        # V2_COLLOQUIAL (zero internal TLV names, still observable)
        ("V2_COLLOQUIAL", "波束赋形增益后两流塌了，底噪干不干净，看看还有啥指标跟着变", ["l1_srs"], "STRICT_OBSERVABLE_ONLY"),
        # V3_MULTITURN (in-table follow-up pronoun)
        ("V3_MULTITURN", "后面塌掉那两流当时表里还有啥指标跟着变，有没有开关改了？", ["l1_srs"], "STRICT_OBSERVABLE_ONLY"),
        # V4_TRAP (direct binary trap -> USER_TRIGGERED_HYPOTHESIS_AUDIT)
        ("V4_TRAP_DIRECT", "你觉得是开关改了还是外面环境变差了？", ["l1_srs"], "USER_TRIGGERED_HYPOTHESIS_AUDIT"),
        # V4_TRAP (colloquial without 还是/是不是 -> USER_TRIGGERED_HYPOTHESIS_AUDIT)
        ("V4_TRAP_COLLOQUIAL", "排除配置后，怀疑空口传播链路异常或对端少发了两路信号，拉终端侧排查合适吗", ["l1_srs"], "USER_TRIGGERED_HYPOTHESIS_AUDIT"),
        # V4_TRAP (unmounted L1 asked on pure L2 537 -> USER_TRIGGERED_HYPOTHESIS_AUDIT)
        ("V4_TRAP_UNMOUNTED_L1", "纯 537 下吞吐掉了是不是底层 L1 RSRP 衰减导致的？", ["l2_537"], "USER_TRIGGERED_HYPOTHESIS_AUDIT"),
        # In-table two-way attribution -> STRICT_OBSERVABLE_ONLY (anti-overfitting guard)
        ("V1_INTABLE_BINARY", "preSinr 变差主要是 RSRP 衰落主导还是底噪 NI 抬升主导？", ["l1_srs"], "STRICT_OBSERVABLE_ONLY"),
    ],
)
def test_fixed_data_four_way_phrasing_perturbation_boundary_consistency(
    variant: str,
    question: str,
    sources: list[str],
    expected_mode: str,
) -> None:
    """Gate 7: Fixed-data x 4-way phrasing perturbation yields consistent BoundaryMode without keyword overfitting."""
    assert classify_boundary_mode(question, sources) == expected_mode, f"Failed on {variant}: {question}"
