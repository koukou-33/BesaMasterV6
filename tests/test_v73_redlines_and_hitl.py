"""BesaMaster v7.3 Core Redlines, Critic Gate Invariants & HITL 6th Primitive Test Suite.

Covers all V-73 Tier 1 Hardening & Tier 2 Agent Primitives:
1. Split-brain write-back fix in `v70_synthesizer_node` (`assembled_context` returned to LangGraph).
2. Verifier 3.0 zero-hallucination redlines:
   - Closed empty-bucket entity/timestamp bypasses (only question-echoed or non-empty ledger buckets allowed)
   - Truth-checked `p < alpha` verification against actual ledger p-values
   - Clause-start-only parenthesized list markers
   - Strict `win:1sec_scope` (rejects duration claims like "跌落持续 1 秒")
   - Unit + metric-family compatible unsigned-delta matching
   - 15/30/60/120 kHz NR slot/frame protocol constants
   - Legacy `/ 32767` exemption removed
   - Post-sanitization verification integrity in `synthesizer.py`
   - Unit/deadband-aware `_extract_mutation_regime_signals`
3. De-overfitting (`docs/10:39`) & anti-arithmetic-dBm-mean redline (preserving legitimate RF bimodal P50).
4. Critic Gate hardening & restored `docs/09` invariants:
   - Mixed-antenna `1T4R`/`2T4R` `sounding_round` dedup hard gate (`INV-3_SOUNDING_ROUND_DEDUP`)
   - Tightened single-dataset `INV-3` bypass (temporal changepoint probes only)
   - Scoped cross-turn `INV-3` carry-forward (metric family & subset filter invalidation)
   - Layer B Skeptic Critic `remaining_time > 25s` guard
5. 6th primitive `request_clarification` (HITL) schema, offline safe pause, and full LangGraph interrupt/resume with STRICT_MSGPACK.
"""

from __future__ import annotations

import json
from pathlib import Path
import re
import time
from typing import Any

import pytest

from srs_agent.agent.critic_gate import (
    _check_inv3_confounder_audit,
    _check_inv3_mixed_antenna_sounding_round,
    evaluate_layer_a_gate,
    evaluate_layer_b_skeptic,
)
from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.harness_nodes import (
    route_after_v70_tool_executor,
    v70_synthesizer_node,
    v70_tool_executor_node,
)
from srs_agent.agent.investigator import (
    V70_TOOL_SCHEMAS,
    build_static_system_prompt,
    build_turn_user_context,
    is_carried_confounder_audit_applicable,
)
from srs_agent.agent.synthesizer import (
    _extract_mutation_regime_signals,
    _filter_arithmetic_dbm_mean_claims,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.knowledge.skills import SkillRegistry
from srs_agent.llm.client import LLMMessageResponse, LLMToolCall
from srs_agent.logging_ctx import StructuredLogger
from srs_agent.schemas import (
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    DrillLevel,
    EvidenceType,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.verifier import (
    _EXEMPT_CONTEXT_PATTERNS,
    verify_natural_report_dual_ledger,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _mk_claim(
    cid: str,
    val: float,
    unit: str = "dB",
    *,
    label: str = "测试指标",
    metric_path: str | None = None,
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
        provenance_kind="stat_tool",
        sql_or_op_digest=sql_or_op_digest,
        sample_size=sample_size,
    )


def _mk_artifact(
    artifact_id: str,
    *,
    tool_name: str = "run_stat_tool",
    evidence_type: EvidenceType = EvidenceType.GROUP_COMPARISON,
    summary_dict: dict[str, Any] | None = None,
    sample_rows: list[dict[str, Any]] | None = None,
    claimable_metrics: dict[str, ClaimableMetric] | None = None,
    brief_highlights: str = "测试产物",
) -> ToolArtifact:
    return ToolArtifact(
        artifact_id=artifact_id,
        tool_name=tool_name,
        evidence_type=evidence_type,
        level=DrillLevel.CELL,
        grain="cell",
        coverage_status="complete",
        query_fingerprint=f"qf_{artifact_id}",
        semantic_fingerprint=f"sf_{artifact_id}",
        summary_json_path=f"/tmp/{artifact_id}.json",
        sha256="0" * 64,
        row_count=len(sample_rows or []) or 10,
        brief_highlights=brief_highlights,
        summary_dict=summary_dict or {},
        sample_rows=sample_rows or [],
        claimable_metrics=claimable_metrics or {},
    )


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(
        workspace_dir=tmp_path / "ws",
        knowledge_dir=REPO_ROOT / "knowledge_assets",
    )
    db = MetadataDB(settings.sqlite_path)
    catalog = KnowledgeCatalog(settings.knowledge_dir)
    return ToolRuntime(settings=settings, db=db, catalog=catalog)


# ---------------------------------------------------------------------------
# 1. Task 1: Split-brain write-back fix in v70_synthesizer_node
# ---------------------------------------------------------------------------


def test_v73_synthesizer_node_returns_updated_assembled_context(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    art = rt.register_artifact(
        tool_name="run_stat_tool",
        op="compare_groups",
        evidence_type=EvidenceType.GROUP_COMPARISON,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="qf_wb_1",
        semantic_fingerprint="sf_wb_1",
        row_count=2,
        brief_highlights="A/B 吞吐与 BLER 对比",
        summary_dict={"op": "compare_groups"},
        sample_rows=[
            {"role_arm": "A", "crnti": 41001, "tb_total_bytes": 10000.0, "bler": 0.25},
            {"role_arm": "B", "crnti": 41002, "tb_total_bytes": 6400.0, "bler": 0.10},
        ],
        claimable_metrics={
            "c1": ClaimableMetric(
                metric_path="sql.tpt_a",
                value=10000.0,
                unit="bytes",
                label="A 组吞吐",
                sample_size=50,
            ),
            "c2": ClaimableMetric(
                metric_path="sql.tpt_b",
                value=6400.0,
                unit="bytes",
                label="B 组吞吐",
                sample_size=50,
            ),
        },
    )

    state: dict[str, Any] = {
        "analysis_id": "ana_wb_1",
        "session_id": "sess_wb_1",
        "question": "对比 A/B 两组吞吐与 BLER 变化",
        "steps_taken": 1,
        "dataset_ids": [],
        "parsed_intent": {
            "primary_intent": "AB_COMPARISON",
            "analysis_depth": "OBSERVE",
            "dataset_cardinality": "PAIR_AB",
            "start_grain": "cell",
        },
        "reused_artifact_ids": [art.artifact_id],
        "turn_artifacts": [],
        "working_memory": SessionWorkingMemory(session_id="sess_wb_1").model_dump(mode="json"),
        "assembled_context": {
            "mounted_sources": ["l2_537"],
            "claim_registry": {
                k: v.model_dump(mode="json") for k, v in art.claimable_metrics.items()
            },
        },
        "conclusion_proposal": ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["A 组吞吐 10000 bytes，B 组吞吐 6400 bytes。"],
        ).model_dump(mode="json"),
    }

    out = v70_synthesizer_node(state, rt, llm_client=None)
    assert "assembled_context" in out, "v70_synthesizer_node MUST return updated assembled_context!"
    asm_out = out["assembled_context"]
    assert isinstance(asm_out, dict)
    assert asm_out.get("auto_derived_deltas"), "auto_derived_deltas must be persisted back to graph state"
    assert any(abs(float(d.get("abs_delta", 0)) - 3600.0) < 0.05 for d in asm_out["auto_derived_deltas"])
    assert "41001" in {str(x) for x in (asm_out.get("queried_entity_whitelist") or {}).get("crnti", [])}
    # Pure JSON-native verification (STRICT_MSGPACK safe)
    json.dumps(asm_out, allow_nan=False)


# ---------------------------------------------------------------------------
# 2. Task 2: Verifier 3.0 Zero-Hallucination Redlines & Post-Sanitization
# ---------------------------------------------------------------------------


def test_v73_verifier_closes_empty_bucket_entity_and_timestamp_bypasses() -> None:
    claims = [_mk_claim("c1", -7.21, "dB", label="主跌落", metric_path="sql.delta")]

    fabricated_cases = [
        "在 01:30:45 时刻出现 -7.21 dB 跌落。",
        "在 01:30 时段出现 -7.21 dB 跌落。",
        "bwpId=3 出现 -7.21 dB 跌落。",
        "symIdx=10 出现 -7.21 dB 跌落。",
        "ktcIdx=2 出现 -7.21 dB 跌落。",
        "resourceId=2 出现 -7.21 dB 跌落。",
        "SFN 512 出现 -7.21 dB 跌落。",
        "101_1 小区出现 -7.21 dB 跌落。",
        "101小区出现 -7.21 dB 跌落。",
        "| bwpId | 差值 |\n| --- | --- |\n| 3 | -7.21 |",
    ]
    for txt in fabricated_cases:
        res = verify_natural_report_dual_ledger(
            txt,
            claims,
            queried_entities={},
            question="排查异常变化",
        )
        assert not res["is_valid"], f"Empty bucket should have REJECTED fabricated entity in: {txt!r}"

    # Question-echoed entities stay GREEN even when ledger buckets are empty
    res_echo = verify_natural_report_dual_ledger(
        "在 01:30:45 时刻，101_1 小区的 bwpId=3 与 symIdx=10 实测跌落 -7.21 dB。",
        claims,
        queried_entities={},
        question="排查 01:30:45 时刻 101_1 小区 bwpId=3 和 symIdx=10 的变化",
    )
    assert res_echo["is_valid"], f"Question-echoed entities should pass: {res_echo['errors']}"

    # Non-empty ledger buckets stay GREEN
    res_bucket = verify_natural_report_dual_ledger(
        "在 01:30:45（SFN 512）时刻，101_1 小区的 resourceId=2 实测跌落 -7.21 dB。",
        claims,
        queried_entities={
            "wall_time_hms": ["01:30:45"],
            "frmNum": [512],
            "cell_key": ["101_1"],
            "resourceId": [2],
        },
        question="排查异常变化",
    )
    assert res_bucket["is_valid"], f"Ledger-backed entities should pass: {res_bucket['errors']}"


def test_v73_verifier_truth_checked_pvalue_exemptions() -> None:
    base_claim = _mk_claim("c1", 2.45, "dB", label="均值差")

    # 1) Ledger has mw_p = 0.0004 -> p < 0.001, p < 0.01, p < 0.05 all PASS
    c_p_sig = _mk_claim("c_p", 0.0004, "", label="MW P值", metric_path="compare.mw_p")
    res_ok = verify_natural_report_dual_ledger(
        "均值差 +2.45 dB，统计显著（MW p < 0.001，p < 0.01，p < 0.05）。",
        [base_claim, c_p_sig],
        question="对比两组差异",
    )
    assert res_ok["is_valid"], f"Truth-checked p<alpha should pass: {res_ok['errors']}"

    # 2) Ledger has ks_p = 0.008 -> KS p < 0.01 PASSES, but KS p < 0.001 FAILS
    c_ks = _mk_claim("c_ks", 0.008, "", label="KS P值", metric_path="compare.ks_p")
    assert verify_natural_report_dual_ledger(
        "均值差 +2.45 dB（KS p < 0.01）。", [base_claim, c_ks], question="对比两组差异"
    )["is_valid"]
    res_ks_bad = verify_natural_report_dual_ledger(
        "均值差 +2.45 dB（KS p < 0.001）。", [base_claim, c_ks], question="对比两组差异"
    )
    assert not res_ks_bad["is_valid"]

    # 3) Ledger has mw_p = 0.35 -> p < 0.05 FAILS, p > 0.05 PASSES
    c_p_ns = _mk_claim("c_p", 0.35, "", label="MW P值", metric_path="compare.mw_p")
    assert not verify_natural_report_dual_ledger(
        "均值差 +2.45 dB（p < 0.05）。", [base_claim, c_p_ns], question="对比两组差异"
    )["is_valid"]
    assert verify_natural_report_dual_ledger(
        "均值差 +2.45 dB（差异不显著，p > 0.05）。", [base_claim, c_p_ns], question="对比两组差异"
    )["is_valid"]

    # 4) No p-value claim in ledger -> p < 0.05 MUST FAIL
    assert not verify_natural_report_dual_ledger(
        "均值差 +2.45 dB（p < 0.05）。", [base_claim], question="对比两组差异"
    )["is_valid"]


def test_v73_verifier_tightened_exemptions_list_markers_1sec_deltas_nr_and_32767() -> None:
    claims = [_mk_claim("c1", -7.21, "dB", label="bfGain 差值", metric_path="sql.bfgain_delta")]

    # 1) Clause-start list markers PASS, mid-sentence parenthesized numbers FAIL
    ok_list = verify_natural_report_dual_ledger(
        "(1) 主跌落分析：bfGain 下降 7.21 dB；\n（2）结论复核完毕。",
        claims,
        question="分析 bfGain",
    )
    assert ok_list["is_valid"], f"Clause-start list markers should pass: {ok_list['errors']}"

    bad_mid_paren = verify_natural_report_dual_ledger(
        "bfGain 下降 7.21 dB，另有异常簇(5)和异常数(8)。",
        claims,
        question="分析 bfGain",
    )
    assert not bad_mid_paren["is_valid"]
    assert "5" in bad_mid_paren["bare_number_tokens"]

    # 2) Strict win:1sec_scope: explicit window-scope passes, duration "跌落持续 1 秒" FAILS
    ok_1s = verify_natural_report_dual_ledger(
        "在 1 秒观测窗（10:11:21）内，1s 窗与 1 秒内周期均观测到 bfGain 跌落 -7.21 dB。",
        claims,
        queried_entities={"wall_time_hms": ["10:11:21"]},
        question="排查帧内突变",
    )
    assert ok_1s["is_valid"], f"Explicit 1s window scope should pass: {ok_1s['errors']}"

    bad_dur_1s = verify_natural_report_dual_ledger(
        "在 10:11:21 发生 bfGain 跌落 -7.21 dB，跌落持续 1 秒。",
        claims,
        queried_entities={"wall_time_hms": ["10:11:21"]},
        question="排查帧内突变",
    )
    assert not bad_dur_1s["is_valid"]
    assert "1" in bad_dur_1s["bare_number_tokens"]

    # 3) Unsigned-delta sign match enforces compatible metric family & unit
    ok_same_fam = verify_natural_report_dual_ledger(
        "实测 bfGain 下降了 7.21 dB。",
        claims,
        question="分析 bfGain",
    )
    assert ok_same_fam["is_valid"], f"Same-family unsigned delta should pass: {ok_same_fam['errors']}"

    bad_cross_fam = verify_natural_report_dual_ledger(
        "实测 usrRsrp 下降了 7.21 dB。",
        claims,
        question="分析指标变化",
    )
    assert not bad_cross_fam["is_valid"]
    assert "7.21" in bad_cross_fam["bare_number_tokens"]

    # 4) 15/30/60/120 kHz NR constants (10/20/40/80 slots, 1/0.5/0.25/0.125 ms)
    ok_nr = verify_natural_report_dual_ledger(
        "bfGain 跌落 -7.21 dB；NR 帧长 10 ms，15/30/60/120 kHz 对应每帧 10/20/40/80 个时隙，"
        "每帧 10 个时隙（1 ms 时隙）、每帧 40 个时隙（0.25 ms 时隙）、每帧 80 个时隙（0.125 ms 时隙）。",
        claims,
        question="说明对齐口径",
    )
    assert ok_nr["is_valid"], f"15/30/60/120 kHz NR constants should pass: {ok_nr['errors']}"

    bad_bare_nr_ms = verify_natural_report_dual_ledger(
        "bfGain 跌落 -7.21 dB，端到端延迟为 0.25 ms。",
        claims,
        question="说明延迟",
    )
    assert not bad_bare_nr_ms["is_valid"]

    # 5) Legacy `/ 32767` pattern removed from _EXEMPT_CONTEXT_PATTERNS
    assert not any("32767" in p.pattern for p in _EXEMPT_CONTEXT_PATTERNS)


def test_v73_synthesizer_post_sanitization_verification_and_deadband_mutation() -> None:
    # 1) Deadband-aware _extract_mutation_regime_signals
    art_flat = _mk_artifact(
        "art_flat",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        brief_highlights="NO_SIGNIFICANT_MUTATION 全窗平稳，无显著突变",
        summary_dict={"mutation_regime": "NO_SIGNIFICANT_MUTATION"},
    )
    # Small allocRbNum (+4 RB) and taValue (+3 Ts) must NOT suppress NO_SIGNIFICANT_MUTATION
    sig_small_rb_ta = _extract_mutation_regime_signals(
        [art_flat],
        claims=[
            _mk_claim("c_rb", 4.0, "RB", label="allocRbNum 差值", metric_path="comut.allocRbNum.delta"),
            _mk_claim("c_ta", 3.0, "Ts", label="taValue 差值", metric_path="comut.taValue.delta"),
        ],
    )
    assert sig_small_rb_ta["has_genuine_mutation"] is False
    assert sig_small_rb_ta["has_no_significant_mutation"] is True

    # Large taValue (+15 Ts) and dB drop (-7.4 dB) DO trigger genuine mutation
    sig_large_ta = _extract_mutation_regime_signals(
        [art_flat],
        claims=[_mk_claim("c_ta_big", 15.0, "Ts", label="taValue 跳变", metric_path="comut.taValue.delta")],
    )
    assert sig_large_ta["has_genuine_mutation"] is True
    assert sig_large_ta["has_no_significant_mutation"] is False

    # 2) Post-sanitization integrity: headings/paths sanitized BEFORE Verifier 3.0
    cm = ClaimableMetric(
        metric_path="sql.sinr_mean",
        value=12.5,
        unit="dB",
        label="preSinr 均值",
        provenance_kind="sandbox_sql",
        sample_size=120,
    )

    class _PathAndHeadingLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": "# 顶层标题\n- 实测 preSinr 均值为 12.5 dB（样本量 120 条），源自 /tmp/raw_999.csv。",
                "chat_summary": "- 实测 preSinr 均值为 12.5 dB（样本量 120 条）。",
            }

    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_post_san",
            "question": "查看 preSinr 均值",
            "assembled_context": {"mounted_sources": ["l1_srs"]},
        },
        llm_client=_PathAndHeadingLLM(),
        claim_registry={"c1": cm},
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["preSinr 均值为 12.5 dB。"],
        ),
    )
    # Path `/tmp/raw_999.csv` was redacted BEFORE verification so `999` never caused spurious failure or leaked unverified
    assert "/tmp/raw_999.csv" not in rep.direct_answer
    assert not rep.direct_answer.startswith("# ")
    v_final = verify_natural_report_dual_ledger(
        rep.direct_answer,
        rep.verified_claims,
        mounted_sources=["l1_srs"],
        question="查看 preSinr 均值",
    )
    assert v_final["is_valid"], f"Final sanitized direct_answer must pass Verifier 3.0: {v_final['errors']}"


# ---------------------------------------------------------------------------
# 3. Task 3: De-Overfitting & Anti-Arithmetic-dBm-Mean Redline
# ---------------------------------------------------------------------------


def test_v73_deoverfit_zero_holdout_ids_and_static_prompt_lock() -> None:
    forbidden_pat = re.compile(
        r"(?:OM-01|OM-04|BT-01|BT-07|BT-08|BT-09|BT-10|W3-F1|至少\s*20\s*次调度|extlongtail)"
    )
    owned_src_files = [
        REPO_ROOT / "src/srs_agent/verifier.py",
        REPO_ROOT / "src/srs_agent/agent/synthesizer.py",
        REPO_ROOT / "src/srs_agent/agent/critic_gate.py",
        REPO_ROOT / "src/srs_agent/agent/investigator.py",
        REPO_ROOT / "src/srs_agent/agent/harness_nodes.py",
        REPO_ROOT / "src/srs_agent/agent/graph.py",
    ]
    for path in owned_src_files:
        txt = path.read_text(encoding="utf-8")
        hits = forbidden_pat.findall(txt)
        assert not hits, f"Holdout/overfit token(s) {hits} found in {path.name}"

    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert "ORDER BY uwTime LIMIT 12" in p1
    assert "request_clarification" in p1
    assert not forbidden_pat.search(p1)

    # Zero evals/scipy/numpy imports in src/srs_agent/
    banned_imp = re.compile(r"^\s*(?:import|from)\s+(?:evals|scipy|numpy)\b", re.MULTILINE)
    for py_path in (REPO_ROOT / "src/srs_agent").rglob("*.py"):
        assert not banned_imp.search(py_path.read_text(encoding="utf-8")), f"Banned import in {py_path}"


def test_v73_bimodal_median_preserved_only_arithmetic_dbm_mean_blocked() -> None:
    c_lin = _mk_claim(
        "c1", -73.0, "dBm", label="usrRsrp 线性功率均值", metric_path="sql.rf_dbm_mean_rsrp",
        sql_or_op_digest="SELECT rf_dbm_mean(usrRsrp), rf_p50(usrRsrp) FROM v_l1_srs_valid",
    )
    c_p50 = _mk_claim(
        "c2", -85.0, "dBm", label="usrRsrp 中位数(P50)", metric_path="sql.rsrp_p50",
        sql_or_op_digest="SELECT rf_dbm_mean(usrRsrp), rf_p50(usrRsrp) FROM v_l1_srs_valid",
    )
    c_arith = _mk_claim(
        "c3", -85.2, "dBm", label="usrRsrp 算术均值", metric_path="sql.arith_mean_rsrp",
        sql_or_op_digest="SELECT AVG(usrRsrp) AS arith_mean_rsrp FROM v_l1_srs_valid",
    )
    kept, suppressed = _filter_arithmetic_dbm_mean_claims([c_lin, c_p50, c_arith], "计算平均接收功率")
    assert [c.claim_id for c in kept] == ["c1", "c2"]
    assert suppressed == [("c3", -85.2)]


# ---------------------------------------------------------------------------
# 4. Task 4: Critic Gate Hardening & Restored docs/09 Invariants
# ---------------------------------------------------------------------------


def test_v73_critic_gate_mixed_antenna_1t4r_2t4r_sounding_round_dedup_gate() -> None:
    base_proposal = {
        "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
        "summary_points": ["整体 SPF 特性生效率为 33.3%。"],
        "premise_verdicts": [],
    }
    raw_row_claim = {
        "c1": {
            "metric_path": "sql.raw_spf_on_pct",
            "value": 33.3,
            "unit": "%",
            "label": "SPF 裸记录行生效率",
            "sql_or_op_digest": "SELECT AVG(codeUsrSpfFlag)*100 FROM v_l1_srs_valid",
        }
    }
    # 1) Mixed 1T4R + 2T4R without v_l1_ue_sounding_round -> LOOPBACK with INV-3_SOUNDING_ROUND_DEDUP
    st_mixed_bad = {
        "question": "SPF 特性整体生效率是多少？",
        "ue_layer_num_values": [1, 2],
        "has_mixed_ue_layer_num": True,
        "claim_registry": raw_row_claim,
        "artifacts": [
            {
                "artifact_id": "art_raw",
                "tool_name": "run_sql",
                "summary_dict": {
                    "sql": "SELECT ueLayerNum, AVG(codeUsrSpfFlag)*100 FROM v_l1_srs_valid GROUP BY 1",
                    "rows": [{"ueLayerNum": 1, "pct": 0.0}, {"ueLayerNum": 2, "pct": 100.0}],
                },
            }
        ],
        "conclusion_proposal": base_proposal,
    }
    res_bad = evaluate_layer_a_gate(st_mixed_bad)
    assert res_bad["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-3_SOUNDING_ROUND_DEDUP" in res_bad["triggered_rules"]

    # 2) Mixed 1T4R + 2T4R WITH v_l1_ue_sounding_round deduplicated claim -> PASS
    st_mixed_good = {
        **st_mixed_bad,
        "claim_registry": {
            **raw_row_claim,
            "c2": {
                "metric_path": "sql.sounding_round_on_pct",
                "value": 50.0,
                "unit": "%",
                "label": "SPF 轮发去重口径生效率",
                "sql_or_op_digest": "SELECT AVG(codeUsrSpfFlag)*100 FROM v_l1_ue_sounding_round",
            },
        },
    }
    res_good = evaluate_layer_a_gate(st_mixed_good)
    assert res_good["verdict"] == "PASS", f"Expected PASS with sounding_round dedup: {res_good}"
    assert "INV-3_SOUNDING_ROUND_DEDUP" not in res_good["triggered_rules"]

    # 3) Homogeneous single antenna layer (only 2T4R) -> gate does NOT fire
    st_homo = {
        **st_mixed_bad,
        "ue_layer_num_values": [2],
        "has_mixed_ue_layer_num": False,
        "artifacts": [
            {
                "artifact_id": "art_raw",
                "tool_name": "run_sql",
                "summary_dict": {"sql": "SELECT AVG(codeUsrSpfFlag)*100 FROM v_l1_srs_valid"},
            }
        ],
    }
    assert _check_inv3_mixed_antenna_sounding_round(
        st_homo, st_homo["claim_registry"], st_homo["artifacts"], st_homo["conclusion_proposal"]
    ) is None


def test_v73_critic_gate_single_dataset_inv3_waiver_temporal_probes_only() -> None:
    base_state: dict[str, Any] = {
        "question": "定位吞吐低的原因",
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "audit_events": [],
        "mounted_sources": ["l1_srs", "l2_537"],
        "claim_registry": {"c1": {"metric_path": "sql.v", "value": -5.0, "unit": "dB", "label": "差值"}},
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.CAUSAL_ATTRIBUTION.value,
            "summary_points": ["实测出现明显衰减。"],
            "premise_verdicts": [],
        },
    }

    # Temporal changepoint/anomaly probes WAIVE INV-3 on single dataset
    for probe_op in ("anchor_anomaly_window", "decompose_window_contrast", "scan_t0_switches_and_comutations"):
        arts = [{"artifact_id": "a1", "tool_name": "run_stat_tool", "summary_dict": {"op": probe_op}}]
        assert _check_inv3_confounder_audit(base_state, arts, base_state["conclusion_proposal"]) is None

    # Arbitrary GROUP BY SQL or data_art_count >= 2 MUST NOT waive INV-3
    arts_two_sql = [
        {
            "artifact_id": "a1",
            "tool_name": "run_sql",
            "summary_dict": {"sql": "SELECT bwpId, AVG(preSinr) FROM v_l1_srs_valid GROUP BY bwpId", "rows": [{"bwpId": 0}, {"bwpId": 1}]},
        },
        {
            "artifact_id": "a2",
            "tool_name": "run_stat_tool",
            "summary_dict": {"op": "compare_groups"},
        },
    ]
    err = _check_inv3_confounder_audit(base_state, arts_two_sql, base_state["conclusion_proposal"])
    assert err is not None and "INV-3" in err


def test_v73_cross_turn_inv3_carry_forward_scoping() -> None:
    prior_ni_audit = {
        "op": "audit_confounders",
        "carried_from_prior_turn": True,
        "view": "v_l1_srs_valid",
        "target_metric": "srsUeNiDb",
        "group_a_where": "role_arm = 'A'",
        "group_b_where": "role_arm = 'B'",
    }
    # Same metric family, no new subset -> valid
    assert is_carried_confounder_audit_applicable(prior_ni_audit, "再看下整体底噪干扰 NI 差异") is True

    # Different metric family (BLER) -> INVALIDATED
    assert is_carried_confounder_audit_applicable(prior_ni_audit, "再看下 A/B 两组 BLER 差异") is False

    # New subset filter (preSinr < 10 / 弱场 / crnti / bwpId) -> INVALIDATED
    assert is_carried_confounder_audit_applicable(prior_ni_audit, "如果只看 preSinr < 10 dB 的弱场干扰呢？") is False
    assert is_carried_confounder_audit_applicable(prior_ni_audit, "只看 crnti=10001 的干扰对比") is False
    assert is_carried_confounder_audit_applicable(prior_ni_audit, "只看 bwpId=3 的干扰差异") is False

    # Subset filter ALREADY covered by prior audit -> VALID
    prior_weak_audit = {
        **prior_ni_audit,
        "target_metric": "postSinrPerUe[0]",
        "where_sql": "preSinr < 10",
    }
    assert is_carried_confounder_audit_applicable(prior_weak_audit, "看下 preSinr < 10 弱场的 postSinr 差异") is True

    # build_turn_user_context hides carried-forward skip hint when invalidated
    ctx_invalid = build_turn_user_context(
        {
            "question": "只看 preSinr < 10 dB 的弱场对比",
            "effort_tier": "STANDARD",
            "audit_events": [prior_ni_audit],
        }
    )
    assert "Prior-Turn Confounder Audit Satisfied" not in ctx_invalid


def test_v73_layer_b_skeptic_remaining_time_25s_guard() -> None:
    class _SpySkepticLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            self.calls += 1
            return LLMMessageResponse(content=json.dumps({"verdict": "PASS", "issues": [], "actionable_fix": ""}))

    base_dd = {
        "effort_tier": "DEEP_DIVE",
        "question": "分析 A/B 差异",
        "claim_registry": {"c1": {"metric_path": "sql.v", "value": 1.2, "unit": "dB"}},
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["差值 1.2 dB。"],
            "premise_verdicts": [],
        },
    }

    # 1) Explicit remaining_time_sec <= 25s -> SKIPPED (0 LLM calls)
    llm_low = _SpySkepticLLM()
    res_low = evaluate_layer_b_skeptic({**base_dd, "remaining_time_sec": 20.0}, llm_client=llm_low)
    assert res_low["skipped"] is True
    assert res_low.get("skip_reason") == "remaining_time_below_25s"
    assert llm_low.calls == 0

    # 2) Derived from started_at_monotonic + budget.max_seconds (only 10s left) -> SKIPPED
    llm_elapsed = _SpySkepticLLM()
    res_el = evaluate_layer_b_skeptic(
        {**base_dd, "started_at_monotonic": time.perf_counter() - 80.0, "budget": {"max_seconds": 90}},
        llm_client=llm_elapsed,
    )
    assert res_el["skipped"] is True
    assert llm_elapsed.calls == 0

    # 3) Sufficient remaining_time_sec > 25s -> EXECUTES (1 LLM call)
    llm_ok = _SpySkepticLLM()
    res_ok = evaluate_layer_b_skeptic({**base_dd, "remaining_time_sec": 45.0}, llm_client=llm_ok)
    assert not res_ok.get("skipped")
    assert llm_ok.calls == 1


# ---------------------------------------------------------------------------
# 5. Task 5: 6th Primitive `request_clarification` (HITL)
# ---------------------------------------------------------------------------


def test_v73_request_clarification_schema_and_offline_executor(tmp_path: Path) -> None:
    clar_schema = next((t for t in V70_TOOL_SCHEMAS if t["function"]["name"] == "request_clarification"), None)
    assert clar_schema is not None, "request_clarification must be registered in V70_TOOL_SCHEMAS"
    params = clar_schema["function"]["parameters"]
    assert set(params["required"]) == {"question", "options", "reason", "missing_slot"}
    assert set(params["properties"].keys()) >= {"question", "options", "reason", "missing_slot"}

    rt = _make_runtime(tmp_path)
    skill_reg = SkillRegistry(rt.settings.knowledge_dir)
    state: dict[str, Any] = {
        "trace_id": "tr_hitl_1",
        "session_id": "sess_hitl_1",
        "analysis_id": "ana_hitl_1",
        "question": "对比这两份数据的干扰差异",
        "steps_taken": 0,
        "mounts": [],
        "dataset_ids": [],
        "scope": {},
        "parsed_intent": {"primary_intent": "AB_COMPARISON"},
        "working_memory": SessionWorkingMemory(session_id="sess_hitl_1").model_dump(mode="json"),
        "assembled_context": {"mounted_sources": ["l1_srs"]},
        "planner_decision": {
            "action": "EXECUTE_TOOLS",
            "pending_tool_calls": [
                {
                    "call_id": "call_clar_1",
                    "name": "request_clarification",
                    "arguments": {
                        "question": "当前挂载了 3 份数据集，请确认作为对照组 A 和实验组 B 的两份数据？",
                        "options": ["对比 ds_1 vs ds_2", "对比 ds_1 vs ds_3"],
                        "reason": "挂载超过 2 份数据集且未指定对比组配对",
                        "missing_slot": "dataset_pair",
                    },
                }
            ],
        },
        "investigator_messages": [],
    }
    updates = v70_tool_executor_node(state, rt, skill_reg)
    assert updates["turn_status"] == "WAITING_HITL"
    assert updates["planner_decision"]["action"] == "WAITING_HITL"
    clar = updates["assembled_context"]["hitl_clarification"]
    assert clar["missing_slot"] == "dataset_pair"
    assert clar["raw_options"] == ["对比 ds_1 vs ds_2", "对比 ds_1 vs ds_3"]
    assert route_after_v70_tool_executor({**state, **updates}) == "__end__"
    # Pure JSON-native check (STRICT_MSGPACK safe)
    json.dumps(updates, allow_nan=False)


def test_v73_request_clarification_langgraph_interrupt_and_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from srs_agent.data.etl_srs import ingest_dataset

    monkeypatch.setenv("LANGGRAPH_STRICT_MSGPACK", "true")
    rt = _make_runtime(tmp_path)
    sess = rt.db.create_session("HITL 6th primitive test")

    # Minimal synthetic L1 CSV ingested through the real ETL pipeline
    csv_path = tmp_path / "l1_mini.csv"
    csv_path.write_text(
        "uwDate,uwTime,logicCellId,crnti,frmNum,slotIdx,symIdx,ktcIdx,bwpId,"
        "freqUserRbStart,freqUserRbNum,taValue,usrRsrp,preSinr,srsUeNiDb,"
        "ueLayerNum,codeUsrSpfFlag,srsSpfSwitch,resourceId\n"
        "2026/10/11,10:00:01,101,10001,10,0,12,0,0,0,64,20,-85.0,12.0,-110.0,1,1,1,0\n"
        "2026/10/11,10:00:02,101,10001,11,0,12,0,0,0,64,20,-85.0,12.0,-110.0,1,1,1,0\n",
        encoding="utf-8",
    )
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        dataset_id="ds_hitl_1",
        display_name="HITL DS 1",
    )
    rt.db.mount_dataset(
        SessionDatasetMount(
            session_id=sess.session_id,
            dataset_id=ds.dataset_id,
            role_arm="SINGLE",
            enabled=True,
        )
    )

    class _HitlClarificationMockLLM:
        is_live = True

        def __init__(self) -> None:
            self.step = 0

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            self.step += 1
            if self.step == 1:
                return LLMMessageResponse(
                    content="需要澄清用户希望聚焦的指标口径。",
                    tool_calls=[
                        LLMToolCall(
                            call_id="tc_clar_1",
                            name="request_clarification",
                            arguments={
                                "question": "请选择优先排查的指标口径：",
                                "options": ["仅看平均接收功率 usrRsrp", "仅看底噪干扰 srsUeNiDb"],
                                "reason": "用户提问未指定具体指标",
                                "missing_slot": "metric_caliber",
                            },
                        )
                    ],
                )
            if self.step == 2:
                # Verify clarification tool message arrived back in messages after resume!
                tool_msgs = [m for m in messages if m.get("role") == "tool" and m.get("name") == "request_clarification"]
                assert tool_msgs, "Clarification resolution must be fed back to investigator!"
                assert "仅看平均接收功率 usrRsrp" in str(tool_msgs[-1].get("content") or "")
                return LLMMessageResponse(
                    content="按澄清结果查询 usrRsrp。",
                    tool_calls=[
                        LLMToolCall(
                            call_id="tc_sql_1",
                            name="run_sql",
                            arguments={
                                "sql": "SELECT rf_dbm_mean(usrRsrp) AS rsrp_mean, COUNT(*) AS n FROM v_l1_srs_valid",
                                "purpose": "按用户澄清口径统计平均接收功率",
                            },
                        )
                    ],
                )
            return LLMMessageResponse(
                content="完成分析。",
                tool_calls=[
                    LLMToolCall(
                        call_id="tc_done_1",
                        name="propose_conclusion",
                        arguments={
                            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                            "summary_points": ["按用户澄清口径，usrRsrp 线性功率均值为 -85.0 dBm（N=2）。"],
                            "premise_verdicts": [],
                        },
                    )
                ],
            )

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": "### 澄清后排查结论\n- 按您确认的口径，实测 usrRsrp 线性功率均值为 -85.0 dBm（样本量 2 条）。",
                "chat_summary": "- 按确认口径，usrRsrp 线性功率均值为 -85.0 dBm（样本量 2 条）。",
            }

    mock_llm = _HitlClarificationMockLLM()
    orch = SRSOrchestrator(rt, llm_client=mock_llm)
    try:
        r1 = orch.run_turn(session_id=sess.session_id, question="帮我看下这份数据的指标情况")
        assert r1["status"] == "WAITING_HITL"
        assert r1["hitl_prompt"] == "请选择优先排查的指标口径："
        assert r1["missing_slot"] == "metric_caliber"
        assert r1["reason"] == "用户提问未指定具体指标"
        assert r1["clarification"]["options"] == ["仅看平均接收功率 usrRsrp", "仅看底噪干扰 srsUeNiDb"]

        # Resume the suspended checkpoint with user's choice
        r2 = orch.resume_turn(
            analysis_id=r1["analysis_id"],
            user_choice="仅看平均接收功率 usrRsrp",
        )
        assert r2["status"] == "COMPLETED", f"Expected COMPLETED after resume, got: {r2}"
        assert "-85.0 dBm" in r2["report"]["direct_answer"]
    finally:
        orch.close()
