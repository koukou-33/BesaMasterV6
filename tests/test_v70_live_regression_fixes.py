"""Regression test suite for the 7 v7.0-Lean live-LLM defects (V-56: P0-1~P0-4, P1-1~P1-3)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.harness_nodes import _merge_artifact_claims_into_registry
from srs_agent.agent.investigator import (
    DEFAULT_MAX_TOOL_RESULT_CHARS,
    append_tool_result_message,
    build_static_system_prompt,
    build_turn_user_context,
    record_sql_batch_round,
)
from srs_agent.agent.synthesizer import (
    build_anti_sycophancy_banners,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.config import AppSettings, load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.knowledge.skills import SkillRegistry, run_load_skill
from srs_agent.llm.client import LLMMessageResponse, LLMToolCall
from srs_agent.logging_ctx import StructuredLogger, record_llm_call_usage
from srs_agent.schemas import (
    ClaimableMetric,
    ConclusionKind,
    DrillLevel,
    EvidenceType,
    PremiseVerdict,
    SessionDatasetMount,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.drilldown_and_sql import run_safe_sql_tool
from srs_agent.tools.registry import ToolRuntime


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    repo_root = Path(__file__).resolve().parents[1]
    settings = load_settings(
        workspace_dir=tmp_path / "ws",
        knowledge_dir=repo_root / "knowledge_assets",
    )
    db = MetadataDB(settings.sqlite_path)
    catalog = KnowledgeCatalog(settings.knowledge_dir)
    return ToolRuntime(settings=settings, db=db, catalog=catalog)


def _write_l1_csv(path: Path, *, rows: int = 40, audit_bad_rows: int = 0) -> Path:
    header = (
        "uwTime,logicCellId,crnti,frmNum,slotIdx,symIdx,ktcIdx,bwpId,"
        "freqUserRbStart,freqUserRbNum,taValue,usrRsrp,preSinr,srsUeNiDb,"
        "codeUsrSpfFlag,srsSpfSwitch,resourceDtxStatus\n"
    )
    lines = [header]
    for i in range(rows):
        cell = 101 if i % 2 == 0 else 302
        sym = 10 if i % 2 == 0 else 13
        ta = 12 if cell == 101 else 10
        rsrp = -88.0 if cell == 101 else -84.0
        sinr = 12.0 if cell == 101 else 15.0
        ni = -102.0 if sym == 10 else -112.0
        lines.append(
            f"01:30:{i % 60:02d},{cell},1001,{100 + i},1,{sym},0,0,"
            f"0,48,{ta},{rsrp},{sinr},{ni},1,1,0\n"
        )
    for j in range(audit_bad_rows):
        # Missing/malformed frmNum or negative slot triggers v_audit_rows
        lines.append(
            f"01:31:{j % 60:02d},101,1001,BAD_FRM,-1,10,0,0,"
            f"0,48,12,-88.0,12.0,-102.0,1,1,0\n"
        )
    path.write_text("".join(lines), encoding="utf-8")
    return path


def test_p0_1_workspace_brief_injects_real_columns_and_load_skill_marks_missing(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    try:
        # 1. Workspace Brief injects FULL columns when <= 80 cols and core preview when wide (>80)
        small_cols = ["role_arm", "cell_key", "symIdx", "taValue", "usrRsrp", "srsUeNiDb"]
        ctx_small = build_turn_user_context(
            {
                "question": "查看 TA 变化",
                "datasets": [{"dataset_id": "ds1", "display_name": "D1", "source_types": ["l1_srs"]}],
                "assembled_context": {
                    "active_view_columns": {
                        "v_l1_srs_valid": small_cols,
                        "v_l1_srs_raw": small_cols,
                    }
                },
            }
        )
        assert "Exact Available Columns per View" in ctx_small
        assert "taValue" in ctx_small and "srsUeNiDb" in ctx_small
        assert "`v_l1_srs_raw`: same schema as `v_l1_srs_valid`" in ctx_small

        wide_cols = ["cell_key", "usrRsrp", "srsUeNiDb", "postSinrPerUe[0]"] + [f"extraCol_{i}" for i in range(150)]
        ctx_wide = build_turn_user_context(
            {
                "question": "查看宽表",
                "datasets": [{"dataset_id": "ds1", "display_name": "D1", "source_types": ["l1_srs"]}],
                "assembled_context": {"active_view_columns": {"v_l1_srs_valid": wide_cols}},
            }
        )
        assert "discover_workspace" in ctx_wide
        assert '"postSinrPerUe[0]"' in ctx_wide

        # Static system prompt forbids information_schema / duckdb_columns and states visualization discipline
        sys_prompt = build_static_system_prompt()
        assert "information_schema.columns" in sys_prompt
        assert "Mandatory Visualization Discipline" in sys_prompt
        assert "*_ratio" in sys_prompt

        # 2. load_skill detects absent ueLayerNum against active dataset columns
        reg = SkillRegistry(rt.settings.knowledge_dir)
        art = run_load_skill(
            rt,
            skill_id="spf_audit",
            registry=reg,
            active_columns={"cell_key", "codeUsrSpfFlag", "srsSpfSwitch", "preSinr", "resourceDtxStatus"},
        )
        missing = art.summary_dict.get("missing_columns_in_dataset") or []
        assert "ueLayerNum" in missing
        sop_text = str(art.summary_dict.get("sop_text") or "")
        assert "ueLayerNum" in sop_text and "当前数据集无此列，切勿查询" in sop_text
    finally:
        pass


def test_p0_2_parallel_sql_errors_count_by_round_not_call_and_allow_self_repair(tmp_path: Path) -> None:
    # Direct unit test of round-based SQL batch counter
    err_state = record_sql_batch_round(
        {},
        sql_succeeded_in_round=0,
        sql_errors_in_round=["col_not_found:slotIdx", "col_not_found:ueId", "col_not_found:userNum"],
    )
    assert err_state["__consecutive__"] == 1  # 3 parallel failures in 1 round -> +1 ONLY!

    err_state_2 = record_sql_batch_round(
        err_state,
        sql_succeeded_in_round=1,
        sql_errors_in_round=["col_not_found:userNum"],
    )
    assert err_state_2 == {}  # Any SQL success in batch resets immediately!

    # End-to-end orchestrator test: Step 1 fires 3 parallel bad SQLs -> model survives & self-repairs on Step 2!
    rt = _make_runtime(tmp_path)
    try:
        csv_path = _write_l1_csv(tmp_path / "l1_p02.csv")
        ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="P02_DS")
        sess = rt.db.create_session("p02-test")
        rt.db.mount_dataset(
            SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True)
        )

        class _ParallelFailThenRepairLLM:
            is_live = True

            def __init__(self) -> None:
                self.step = 0
                self.saw_active_cols_in_prompt = False

            def chat_messages(self, messages: list[dict[str, Any]], *, tools=None, **kwargs: Any) -> LLMMessageResponse:
                if self.step == 0:
                    user_ctx = str(messages[1].get("content") or "")
                    self.saw_active_cols_in_prompt = "Exact Available Columns per View" in user_ctx
                self.step += 1
                record_llm_call_usage(400, 80, prompt_cache_hit_tokens=200)
                if self.step == 1:
                    # 3 parallel SQL calls all failing with missing columns!
                    return LLMMessageResponse(
                        content="Trying 3 parallel SQLs.",
                        tool_calls=[
                            LLMToolCall("c_bad_1", "run_sql", {"sql": "SELECT badColA FROM v_l1_srs_valid LIMIT 5", "purpose": "q1"}),
                            LLMToolCall("c_bad_2", "run_sql", {"sql": "SELECT badColB FROM v_l1_srs_valid LIMIT 5", "purpose": "q2"}),
                            LLMToolCall("c_bad_3", "run_sql", {"sql": "SELECT badColC FROM v_l1_srs_valid LIMIT 5", "purpose": "q3"}),
                        ],
                        tokens_in=400,
                        tokens_out=80,
                        prompt_cache_hit_tokens=200,
                    )
                if self.step == 2:
                    # Self-repair after seeing Top-5 column hints
                    return LLMMessageResponse(
                        content="Repaired SQL with real columns.",
                        tool_calls=[
                            LLMToolCall(
                                "c_ok_1",
                                "run_sql",
                                {
                                    "sql": "SELECT cell_key, COUNT(*) AS n, ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50 FROM v_l1_srs_valid GROUP BY cell_key",
                                    "purpose": "各小区底噪中位数",
                                },
                            )
                        ],
                        tokens_in=500,
                        tokens_out=70,
                        prompt_cache_hit_tokens=300,
                    )
                return LLMMessageResponse(
                    content="Done.",
                    tool_calls=[
                        LLMToolCall(
                            "c_prop",
                            "propose_conclusion",
                            {
                                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                                "summary_points": ["自修复后成功查询到各小区底噪中位数。"],
                            },
                        )
                    ],
                    tokens_in=550,
                    tokens_out=60,
                    prompt_cache_hit_tokens=350,
                )

            def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
                payload = json.loads(user_prompt)
                claims = payload.get("claim_table") or []
                cid = claims[0]["claim_id"] if claims else "c1"
                return {
                    "report_markdown": f"### 底噪汇总\n- 核心指标 {{{{claim:{cid}}}}}。",
                    "chat_summary": f"- 底噪核验完成，指标 {{{{claim:{cid}}}}}。",
                }

        llm = _ParallelFailThenRepairLLM()
        orch = SRSOrchestrator(rt, llm_client=llm)  # type: ignore[arg-type]
        try:
            res = orch.run_turn(session_id=sess.session_id, question="查看各小区底噪情况")
            assert llm.saw_active_cols_in_prompt is True
            assert llm.step == 3
            assert res["status"] == "COMPLETED"
            assert len(res["report"]["verified_claims"]) >= 2
        finally:
            orch.close()
    finally:
        pass


def test_p0_3_claim_registry_isolates_multiple_sql_artifacts_without_overwrite(tmp_path: Path) -> None:
    art1 = ToolArtifact(
        artifact_id="art_sql_1",
        tool_name="drilldown_and_sql",
        op="run_safe_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qfp1",
        semantic_fingerprint="sfp1",
        row_count=1,
        brief_highlights="SQL 1",
        summary_json_path="art1.json",
        sha256="sha1",
        summary_dict={"rows": [{"n": 100, "high_rank_ratio": 0.25}]},
        claimable_metrics={
            "$.sql_rows[0].n": ClaimableMetric(
                metric_path="$.sql_rows[0].n",
                value=100,
                unit="条",
                label="SQL1 n",
                provenance_kind="sandbox_sql",
                sample_size=100,
            ),
            "$.sql_rows[0].high_rank_ratio": ClaimableMetric(
                metric_path="$.sql_rows[0].high_rank_ratio",
                value=0.25,
                unit="ratio",
                label="SQL1 high_rank_ratio",
                provenance_kind="sandbox_sql",
                sample_size=100,
            ),
        },
    )
    art2 = ToolArtifact(
        artifact_id="art_sql_2",
        tool_name="drilldown_and_sql",
        op="run_safe_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qfp2",
        semantic_fingerprint="sfp2",
        row_count=1,
        brief_highlights="SQL 2",
        summary_json_path="art2.json",
        sha256="sha2",
        summary_dict={"rows": [{"n": 400, "high_rank_ratio": 0.85}]},
        claimable_metrics={
            "$.sql_rows[0].n": ClaimableMetric(
                metric_path="$.sql_rows[0].n",
                value=400,
                unit="条",
                label="SQL2 n",
                provenance_kind="sandbox_sql",
                sample_size=400,
            ),
            "$.sql_rows[0].high_rank_ratio": ClaimableMetric(
                metric_path="$.sql_rows[0].high_rank_ratio",
                value=0.85,
                unit="ratio",
                label="SQL2 high_rank_ratio",
                provenance_kind="sandbox_sql",
                sample_size=400,
            ),
        },
    )
    registry: dict[str, dict[str, Any]] = {}
    _merge_artifact_claims_into_registry(registry, art1)
    _merge_artifact_claims_into_registry(registry, art2)

    assert len(registry) == 4
    values = [entry["value"] for entry in registry.values()]
    assert 100 in values and 400 in values and 0.25 in values and 0.85 in values
    assert all("::" in entry["metric_path"] for entry in registry.values())

    report = synthesize_v70_report(
        {"analysis_id": "a_p03", "question": "高 rank 占比"},
        llm_client=None,
        claim_registry={k: ClaimableMetric.model_validate(v) for k, v in registry.items()},
        artifacts=[art1, art2],
    )
    rep_vals = [c.value for c in report.verified_claims]
    assert 100 in rep_vals and 400 in rep_vals and 0.25 in rep_vals and 0.85 in rep_vals


def test_p0_4_budget_convergence_and_no_futile_loopback() -> None:
    s = AppSettings()
    assert s.v70_max_steps_standard == 8
    assert s.v70_max_llm_calls_standard == 12
    assert DEFAULT_MAX_TOOL_RESULT_CHARS == 2800

    # Budget hint stays valid JSON inside role='tool' content
    msgs = append_tool_result_message(
        [],
        call_id="c1",
        tool_name="run_sql",
        payload_dict={"rows": [{"n": 10}]},
        budget_footer="[剩余调查轮次: 2 轮；核心证据已齐时请直接调用 propose_conclusion 收口]",
    )
    parsed = json.loads(msgs[0]["content"])
    assert "剩余调查轮次: 2 轮" in parsed["budget_hint"]

    # Critic gate refuses futile LOOPBACK_TO_PLANNER when investigator_budget_exhausted=True
    gate = evaluate_layer_a_gate(
        {
            "effort_tier": "STANDARD",
            "critic_loopbacks": 0,
            "investigator_budget_exhausted": True,
            "conclusion_proposal": {
                "conclusion_kind": "AB_EVALUATION",
                "summary_points": ["B 组更好"],
            },
            "claim_registry": {"c1": {"metric_path": "$.x", "value": 1.0, "unit": "dB"}},
            "audit_events": [],
        }
    )
    assert gate["verdict"] == "BUDGET_FREEZE"
    assert "INV-3" in gate["triggered_rules"]


def test_p1_1_pct_unit_guard_and_aggregated_sample_size_none(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    try:
        csv_path = _write_l1_csv(tmp_path / "l1_p11.csv", rows=40)
        ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="P11_DS")

        # Aggregated SQL returning 0..1 ratio aliased as *_pct WITHOUT COUNT(*)
        art_ratio = run_safe_sql_tool(
            rt,
            dataset_ids=[ds.dataset_id],
            sql=(
                "SELECT AVG(CASE WHEN symIdx = 10 THEN 1.0 ELSE 0.0 END) AS high_bler_pct, "
                "ROUND(100.0 * AVG(CASE WHEN symIdx = 10 THEN 1.0 ELSE 0.0 END), 2) AS scaled_pct "
                "FROM v_l1_srs_valid"
            ),
            purpose="比例单位测试",
        )
        cm_raw_ratio = art_ratio.claimable_metrics["$.sql_rows[0].high_bler_pct"]
        assert cm_raw_ratio.value == pytest.approx(0.5, abs=1e-4)
        assert cm_raw_ratio.unit == "ratio"  # NOT '%' (prevents 0.5 -> 0.5% 100x bug!)
        assert cm_raw_ratio.sample_size is None  # Aggregated without COUNT(*) -> None, NOT 1!

        cm_scaled = art_ratio.claimable_metrics["$.sql_rows[0].scaled_pct"]
        assert cm_scaled.value == pytest.approx(50.0, abs=1e-4)
        assert cm_scaled.unit == "%"
        assert cm_scaled.sample_size is None

        # Verify synthesizer emits ZERO false small-sample N=1 warnings!
        rep = build_universal_deterministic_fallback_report(
            analysis_id="a_p11",
            artifacts=[art_ratio],
        )
        assert not any("小样本" in b for b in rep.boundary_and_gaps)
    finally:
        pass


def test_p1_2_inv2_count_column_not_flagged_as_dbm_and_audit_row_count_unified(tmp_path: Path) -> None:
    # 1. weak_rsrp_101 = 285 must NOT trigger INV-2 dBm sentinel error
    gate_ok = evaluate_layer_a_gate(
        {
            "effort_tier": "STANDARD",
            "user_query": "统计弱覆盖次数",
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["101 小区弱覆盖次数为 285。"],
            },
            "claim_registry": {
                "c1": {
                    "metric_path": "art1::$.sql_rows[0].weak_rsrp_101",
                    "value": 285,
                    "unit": "",
                    "label": "weak_rsrp_101",
                },
                "c2": {
                    "metric_path": "art1::$.sql_rows[0].low_ni_samples",
                    "value": 420,
                    "unit": "",
                    "label": "low_ni_samples",
                },
            },
        }
    )
    assert "INV-2" not in gate_ok["triggered_rules"]
    assert gate_ok["verdict"] == "PASS"

    # Real dBm out-of-range value MUST still trigger INV-2
    gate_bad = evaluate_layer_a_gate(
        {
            "effort_tier": "STANDARD",
            "user_query": "统计 RSRP",
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["usrRsrp 为 250 dBm。"],
            },
            "claim_registry": {
                "c1": {
                    "metric_path": "art1::$.sql_rows[0].usrRsrp",
                    "value": 250.0,
                    "unit": "dBm",
                },
            },
        }
    )
    assert "INV-2" in gate_bad["triggered_rules"]

    # 2. run_safe_sql_tool exposes canonical audit_row_count alongside audit_row_cnt, and INV-4 reads it
    rt = _make_runtime(tmp_path)
    try:
        csv_path = _write_l1_csv(tmp_path / "l1_p12.csv", rows=30, audit_bad_rows=5)
        ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="P12_DS")
        art = run_safe_sql_tool(
            rt,
            dataset_ids=[ds.dataset_id],
            sql="SELECT COUNT(*) AS n FROM v_l1_srs_valid",
            purpose="audit key parity",
        )
        assert art.summary_dict["audit_row_count"] == art.summary_dict["audit_row_cnt"]
        assert art.summary_dict["audit_row_count"] >= 0

        gate_partial = evaluate_layer_a_gate(
            {
                "effort_tier": "STANDARD",
                "conclusion_proposal": {
                    "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                    "summary_points": ["当前已 100% 完整覆盖全部样本。"],
                },
                "artifacts": [
                    {
                        "artifact_id": "a_sql",
                        "tool_name": "drilldown_and_sql",
                        "summary_dict": {"audit_row_cnt": 12, "rows": [{"n": 30}]},
                    }
                ],
                "claim_registry": {"c1": {"metric_path": "$.n", "value": 30}},
            }
        )
        assert "INV-4_PARTIAL_COVERAGE" in gate_partial["triggered_rules"]
    finally:
        pass


def test_p1_3_tier0_supplement_facts_reuse_verifier_repairs_fallback_priority_and_clean_banner(tmp_path: Path) -> None:
    # 1. Anti-sycophancy banner cleans raw English SQL purpose into concise Chinese metric label
    claim = VerifiedClaim(
        claim_id="c1",
        artifact_id="art1",
        metric_path="art1::$.sql_rows[0].cnt",
        claim_text="Check if any records have preSinr > 20 and taValue > 50 cnt",
        value=0,
        unit="条",
        evidence_kind="fact",
        provenance_kind="sandbox_sql",
    )
    pv = PremiseVerdict(
        premise_id="p1",
        premise_text="存在 preSinr > 20 的异常记录",
        expected_direction="EXISTS",
        verified_claim_id="c1",
        actual_numeric_value=0,
        verdict="REFUTED",
    )
    rep_banner, chat_banner = build_anti_sycophancy_banners([pv], {"c1": claim})
    assert "Check if any records" not in rep_banner
    assert "Check if any records" not in chat_banner
    assert "命中记录数(cnt)" in rep_banner

    # 2. Fallback table & chat summary prioritize business claims over discover_workspace metadata
    meta_claim = VerifiedClaim(
        claim_id="c1",
        artifact_id="art_disc",
        metric_path="art_disc::$.datasets[0].valid_rows",
        claim_text="有效行",
        value=2400,
        unit="条",
        evidence_kind="fact",
        provenance_kind="deterministic_tool",
    )
    biz_claim = VerifiedClaim(
        claim_id="c2",
        artifact_id="art_sql",
        metric_path="art_sql::$.sql_rows[0].avg_bler",
        claim_text="高误码 BLER 均值",
        value=0.185,
        unit="ratio",
        evidence_kind="fact",
        provenance_kind="sandbox_sql",
        sample_size=2400,
    )
    fb_report = build_universal_deterministic_fallback_report(
        analysis_id="a_fb",
        claims=[meta_claim, biz_claim],
    )
    assert fb_report.verified_claims[0].claim_id == "c2"
    assert fb_report.direct_answer.index("高误码 BLER 均值") < fb_report.direct_answer.index("有效行")
    assert "高误码 BLER 均值" in fb_report.chat_summary

    # 3. synthesize_v70_report accurately reports repair_attempts == 2 on 2x Verify-Repair exhaustion
    class _AlwaysBareNumberLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": "### 结论\n- 未锚定裸数字 99.99 dB。",
                "chat_summary": "- 裸数字 99.99 dB。",
            }

    tel: dict[str, Any] = {}
    rep_exhaust = synthesize_v70_report(
        {"analysis_id": "a_rep", "question": "查 BLER"},
        llm_client=_AlwaysBareNumberLLM(),
        claim_registry={
            "c2": ClaimableMetric(
                metric_path="$.avg_bler",
                value=0.185,
                unit="ratio",
                label="BLER 均值",
                provenance_kind="sandbox_sql",
            )
        },
        telemetry_out=tel,
    )
    assert rep_exhaust.stop_reason == "VERIFIER_FALLBACK_DETERMINISTIC_TABLE"
    assert tel["repair_attempts"] == 2

    # 4. End-to-end TIER0_SUPPLEMENT_FACTS zero-recompute reuse on Turn 2 ("补充背景：101是4.9G小区，302是2.6G小区")
    rt = _make_runtime(tmp_path)
    try:
        csv_path = _write_l1_csv(tmp_path / "l1_p13.csv", rows=40)
        ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="P13_DS")
        sess = rt.db.create_session("p13-tier0-test")
        rt.db.mount_dataset(
            SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True)
        )

        class _TwoTurnTier0LLM:
            is_live = True

            def __init__(self) -> None:
                self.inv_calls = 0
                self.synth_calls = 0

            def chat_messages(self, messages: list[dict[str, Any]], *, tools=None, **kwargs: Any) -> LLMMessageResponse:
                self.inv_calls += 1
                record_llm_call_usage(400, 80, prompt_cache_hit_tokens=200)
                if self.inv_calls == 1:
                    return LLMMessageResponse(
                        content="Query TA by cell.",
                        tool_calls=[
                            LLMToolCall(
                                "t1_sql",
                                "run_sql",
                                {
                                    "sql": "SELECT cell_key, COUNT(*) AS n, ROUND(rf_p50(taValue), 2) AS ta_p50 FROM v_l1_srs_valid GROUP BY cell_key",
                                    "purpose": "各小区 TA 中位数",
                                },
                            )
                        ],
                        tokens_in=400,
                        tokens_out=80,
                        prompt_cache_hit_tokens=200,
                    )
                return LLMMessageResponse(
                    content="Propose.",
                    tool_calls=[
                        LLMToolCall(
                            "t1_prop",
                            "propose_conclusion",
                            {
                                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                                "summary_points": ["已完成 101 与 302 小区 TA 核验。"],
                            },
                        )
                    ],
                    tokens_in=450,
                    tokens_out=60,
                    prompt_cache_hit_tokens=300,
                )

            def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
                self.synth_calls += 1
                payload = json.loads(user_prompt)
                claims = payload.get("claim_table") or []
                cid = claims[0]["claim_id"] if claims else "c1"
                facts = payload.get("domain_facts") or []
                fact_note = "；已结合频段背景事实更新物理结论" if facts else ""
                return {
                    "report_markdown": f"### TA 核验汇总\n- 实测指标 {{{{claim:{cid}}}}}{fact_note}。",
                    "chat_summary": f"- TA 核验 {{{{claim:{cid}}}}}{fact_note}。",
                }

        llm = _TwoTurnTier0LLM()
        orch = SRSOrchestrator(rt, llm_client=llm)  # type: ignore[arg-type]
        try:
            r1 = orch.run_turn(session_id=sess.session_id, question="对比各小区的 TA 变化情况")
            assert r1["status"] == "COMPLETED"
            inv_calls_after_t1 = llm.inv_calls
            assert inv_calls_after_t1 == 2

            # Turn 2: pure declarative background facts -> TIER0_SUPPLEMENT_FACTS zero recompute!
            r2 = orch.run_turn(session_id=sess.session_id, question="补充背景：101是4.9G小区，302是2.6G小区")
            assert r2["status"] == "COMPLETED"
            assert llm.inv_calls == inv_calls_after_t1  # 0 investigator calls!
            assert len(r2["report"]["verified_claims"]) >= 2  # Reused Turn 1 claims!
            assert "背景事实" in r2["report"]["direct_answer"]
        finally:
            orch.close()
    finally:
        pass
