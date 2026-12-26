"""V-76 Track 1 Test Suite: Direct Finalize Contract, Sliding Digest, Surgical Degradation & Cohort Precedence.

Covers:
1. Breakpoint 1 — `propose_conclusion` required fields, anti double-writing description,
   `max_tokens >= 4096` floor, Verifier 3.0 writing redlines in static system prompt,
   `v_focus_cohort`/`v_focus_segment_window` + optional `save_as_focus_cohort` Contract A,
   single sliding `active_claims_digest` snapshot (no step accumulation & truncation protection),
   `_synthesize_fallback_proposal` prose preservation, Critic loopback update instruction,
   and Direct Finalize pre-redaction + unpoisoned 4-part skeleton.
2. Breakpoint 3 — Surgical sentence degradation: bullet subject-head protection (clean vs offending),
   tightened substring matching, strict 0-row empty markdown table cleanup (standalone + embedded + heading),
   clean SQL-clause-stripped Metric appendix, and post-verification appendix append.
3. Breakpoint 5 — Generic DuckDB AST `sql_scope` Authoritative Cohort Precedence,
   Anti-Friendly-Fire single-entity drilldown guard (Design Topic 3), global summary preservation,
   and single-source aggregated & anonymized small-sample boundaries (zero excluded literal entity IDs).
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

from srs_agent.agent.investigator import (
    DEFAULT_INVESTIGATOR_MAX_TOKENS,
    V70_TOOL_SCHEMAS,
    _apply_sliding_active_claims_digest,
    _compact_tool_payload,
    _synthesize_fallback_proposal,
    append_tool_result_message,
    build_static_system_prompt,
    run_investigator_step,
)
from srs_agent.agent.synthesizer import (
    _build_aggregated_small_sample_boundaries,
    _build_compact_verified_metrics_appendix,
    _collect_v70_claims_and_registry,
    _sanitize_metric_table_label,
    apply_authoritative_cohort_precedence,
    apply_surgical_sentence_degradation,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.llm.client import LLMMessageResponse, LLMToolCall
from srs_agent.schemas import (
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    DrillLevel,
    EvidenceType,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.verifier import verify_natural_report_dual_ledger

REPO_ROOT = Path(__file__).resolve().parents[1]


def _mk_claim(
    cid: str,
    val: float | int,
    unit: str,
    label: str,
    *,
    artifact_id: str = "art_1",
    metric_path: str | None = None,
    sample_size: int | None = 100,
    status: str = "ACTIVE",
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        claim_text=label,
        artifact_id=artifact_id,
        metric_path=metric_path or f"sql.{cid}",
        value=val,
        unit=unit,
        evidence_kind="fact",
        provenance_kind="sandbox_sql",
        sample_size=sample_size,
        status=status,  # type: ignore[arg-type]
    )


def _mk_sql_artifact(
    artifact_id: str,
    sql: str,
    rows: list[dict[str, Any]],
    claims: dict[str, ClaimableMetric],
) -> ToolArtifact:
    return ToolArtifact(
        artifact_id=artifact_id,
        tool_name="run_sql",
        op="sandbox_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint=f"qfp_{artifact_id}",
        semantic_fingerprint=f"sfp_{artifact_id}",
        row_count=len(rows),
        brief_highlights=f"SQL {artifact_id}",
        summary_json_path=f"/tmp/{artifact_id}.json",
        sha256="a" * 64,
        sample_rows=rows,
        summary_dict={"sql": sql, "executed_sql": sql, "sql_rows": rows},
        claimable_metrics=claims,
    )


# ---------------------------------------------------------------------------
# 1. Breakpoint 1 — Schema, Static Prompt, max_tokens, Sliding Digest, Fallback & Direct Finalize
# ---------------------------------------------------------------------------


def test_v76_bp1_propose_conclusion_and_run_sql_schema_and_static_prompt() -> None:
    pc = next(t for t in V70_TOOL_SCHEMAS if t["function"]["name"] == "propose_conclusion")
    pc_params = pc["function"]["parameters"]
    assert pc_params["required"] == [
        "conclusion_kind",
        "summary_points",
        "draft_report_markdown",
        "draft_chat_summary",
    ]
    md_desc = pc_params["properties"]["draft_report_markdown"]["description"]
    for h in ("### 现象范围", "### 逐级实证链", "### 已定量排除项", "### 伴随线索与观测边界"):
        assert h in md_desc
    assert "sole" in pc["function"]["description"].lower()

    rs = next(t for t in V70_TOOL_SCHEMAS if t["function"]["name"] == "run_sql")
    assert "v_focus_cohort" in rs["function"]["description"]
    assert "v_focus_segment_window" in rs["function"]["description"]
    rs_props = rs["function"]["parameters"]["properties"]
    assert rs_props["save_as_focus_cohort"]["type"] == "boolean"
    assert "save_as_focus_cohort" not in rs["function"]["parameters"]["required"]

    prompt = build_static_system_prompt()
    assert prompt == build_static_system_prompt()
    assert len(prompt) < 10_500
    assert "ORDER BY uwTime LIMIT 12" in prompt
    assert "`v_focus_cohort`" in prompt
    assert "`v_focus_segment_window`" in prompt
    assert "Verifier 3.0 Direct-Writing Redlines" in prompt
    assert "p<0.05" in prompt
    assert "ts_rel_sec" in prompt
    for banned in ("OM-01", "W3-A3", "FD_J4"):
        assert banned not in prompt


def test_v76_bp1_investigator_max_tokens_floor_and_compat() -> None:
    captured: list[dict[str, Any]] = []

    class _KwargsLLM:
        is_live = True

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            captured.append(dict(kwargs))
            return LLMMessageResponse(
                content="",
                tool_calls=[
                    LLMToolCall(
                        call_id="c1",
                        name="propose_conclusion",
                        arguments={
                            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                            "summary_points": ["实测完成"],
                            "draft_report_markdown": "### 现象范围\n- 实测完成。",
                            "draft_chat_summary": "- 实测完成。",
                        },
                    )
                ],
            )

    class _LowSettings:
        llm_max_tokens = 1024

    class _HighSettings:
        llm_max_tokens = 8192

    assert DEFAULT_INVESTIGATOR_MAX_TOKENS >= 4096
    run_investigator_step({"question": "测试"}, llm_client=_KwargsLLM(), settings=None)
    run_investigator_step({"question": "测试"}, llm_client=_KwargsLLM(), settings=_LowSettings())
    run_investigator_step({"question": "测试"}, llm_client=_KwargsLLM(), settings=_HighSettings())
    assert captured[0]["max_tokens"] == 4096
    assert captured[1]["max_tokens"] == 4096
    assert captured[2]["max_tokens"] == 8192

    # Strict legacy mock without max_tokens parameter must still succeed without TypeError
    class _LegacyStrictLLM:
        is_live = True

        def chat_messages(
            self,
            messages: list[dict[str, Any]],
            *,
            tools: list[dict[str, Any]],
            temperature: float,
            protocol: str,
        ) -> LLMMessageResponse:
            return LLMMessageResponse(content="仅文本回复", tool_calls=[])

    out = run_investigator_step({"question": "测试"}, llm_client=_LegacyStrictLLM())
    assert out["investigator_action"] == "PROPOSE_CONCLUSION"


def test_v76_bp1_sliding_active_claims_digest_and_truncation_protection() -> None:
    """D2 Section 2.1: persisted `role='tool'` messages NEVER embed `active_claims_digest` and stay
    byte-immutable for Prefix KV Cache; small aggregated `rows` (<=20) are hard-protected against truncation,
    while the 3-bucket digest is injected transiently at the tail of LLM requests only."""
    base_msgs: list[dict[str, Any]] = [
        {"role": "system", "content": "LOCKED_STATIC_PREFIX"},
        {"role": "user", "content": "分析 BLER"},
    ]
    digest_v1 = [{"id": "c1", "v": "-82.0 dBm", "label": "RSRP 均值"}]
    digest_v2 = [{"id": "c1", "v": "-82.0 dBm", "label": "RSRP 均值"}, {"id": "c2", "v": "12.5%", "label": "BLER"}]
    digest_v3 = digest_v2 + [{"id": "c3", "v": "0 次", "label": "开关翻转"}]

    m1 = append_tool_result_message(
        base_msgs,
        call_id="tc1",
        tool_name="run_sql",
        payload_dict={"status": "ok", "rows": [{"x": 1}], "active_claims_digest": digest_v1},
    )
    m1_snap = m1[-1]["content"]
    m2 = append_tool_result_message(
        m1,
        call_id="tc2",
        tool_name="run_sql",
        payload_dict={"status": "ok", "rows": [{"x": 2}], "active_claims_digest": digest_v2},
    )
    # Huge payload with <=20 rows must hard-protect rows and never embed active_claims_digest in role="tool"
    m3 = append_tool_result_message(
        m2,
        call_id="tc3",
        tool_name="run_sql",
        payload_dict={
            "status": "ok",
            "rows": [{"col": "A" * 120, "idx": i} for i in range(6)],
            "brief_highlights": "H" * 600,
            "active_claims_digest": digest_v3,
        },
        max_chars=900,
    )
    assert m3[0]["content"] == "LOCKED_STATIC_PREFIX"
    tool_msgs = [m for m in m3 if m.get("role") == "tool"]
    assert len(tool_msgs) == 3
    assert tool_msgs[0]["content"] == m1_snap  # Prefix KV Cache immutability
    p0 = json.loads(tool_msgs[0]["content"])
    p1 = json.loads(tool_msgs[1]["content"])
    p2 = json.loads(tool_msgs[2]["content"])
    assert "active_claims_digest" not in p0
    assert "active_claims_digest" not in p1
    assert "active_claims_digest" not in p2
    assert len(p2["rows"]) == 6

    # Verify run_investigator_step injects transient 3-bucket digest into LLM request WITHOUT persisting it
    seen_msgs: list[list[dict[str, Any]]] = []

    class _InspectMsgsLLM:
        is_live = True

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            seen_msgs.append(messages)
            return LLMMessageResponse(content="总结正文内容足够长", tool_calls=[])

    out = run_investigator_step(
        {
            "question": "Q",
            "investigator_messages": m3,
            "assembled_context": {
                "claim_registry": {
                    "c3": {"metric_path": "switches.active_flips_total", "label": "开关翻转", "value": 0, "unit": "次", "status": "ACTIVE"},
                }
            },
        },
        llm_client=_InspectMsgsLLM(),
    )
    assert any("TRANSIENT_STRATIFIED_CLAIMS_DIGEST" in str(m.get("content") or "") for m in seen_msgs[0])
    assert not any("TRANSIENT_STRATIFIED_CLAIMS_DIGEST" in str(m.get("content") or "") for m in out["investigator_messages"])
    compacted = _compact_tool_payload(
        {"status": "ok", "rows": [{"v": "Z" * 100} for _ in range(8)], "active_claims_digest": digest_v3},
        max_chars=600,
    )
    parsed_c = json.loads(compacted)
    assert "active_claims_digest" not in parsed_c
    assert len(parsed_c["rows"]) == 8
    assert _apply_sliding_active_claims_digest([]) == []


def test_v76_bp1_fallback_proposal_preserves_prose_and_critic_loopback_instructs_draft_update() -> None:
    prose = (
        "### 现象范围\n"
        "- 全量样本 RSRP 均值为 -82.0 dBm（样本量 120 条）。\n"
        "- 主动开关翻转 0 次——未见配置异常。"
    )
    fb = _synthesize_fallback_proposal({}, reason="plain_text_response", assistant_text=prose)
    assert fb["draft_report_markdown"] == prose
    assert len(fb["draft_chat_summary"]) > 0
    assert len(fb["draft_chat_summary"]) <= 400
    assert "——" not in fb["draft_chat_summary"]
    assert "—" not in fb["draft_chat_summary"]

    seen_msgs: list[list[dict[str, Any]]] = []

    class _LoopbackCheckLLM:
        is_live = True

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            seen_msgs.append(list(messages))
            return LLMMessageResponse(content="整改完成", tool_calls=[])

    run_investigator_step(
        {
            "question": "分析原因",
            "critic_feedback": "请补充 audit_confounders。",
        },
        llm_client=_LoopbackCheckLLM(),
    )
    fb_user_msg = seen_msgs[0][-1]["content"]
    assert "draft_report_markdown" in fb_user_msg
    assert "draft_chat_summary" in fb_user_msg


def test_v76_bp1_direct_finalize_pre_redacts_internal_time_and_keeps_skeleton_unpoisoned() -> None:
    class _ForbidLLM:
        is_live = True

        def chat_json(self, **kwargs: Any) -> dict[str, Any]:
            raise AssertionError("Direct Finalize must succeed with 0 LLM calls!")

    claim_reg = {
        "c1": ClaimableMetric(
            metric_path="sql.rsrp",
            value=-82.0,
            unit="dBm",
            label="usrRsrp 线性功率均值",
            provenance_kind="sandbox_sql",
            sample_size=200,
        ),
    }

    # Case 1: draft_report_markdown with ts_rel_sec & ts_epoch_ms -> pre-redacted before Verifier -> 0-LLM pass!
    prop_ts = ConclusionProposal(
        conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
        summary_points=["usrRsrp 线性功率均值为 -82.0 dBm。"],
        draft_report_markdown=(
            "### 现象范围\n"
            "- 在 ts_rel_sec=12.5（ts_epoch_ms=1792000000123）区间内，usrRsrp 线性功率均值为 -82.0 dBm（样本量 200 条）。"
        ),
        draft_chat_summary="- 在 ts_rel_sec=12.5 处，usrRsrp 线性功率均值为 -82.0 dBm（样本量 200 条）。",
    )
    tel1: dict[str, Any] = {}
    rep1 = synthesize_v70_report(
        {"analysis_id": "ana_ts_redact", "question": "查 usrRsrp"},
        llm_client=_ForbidLLM(),
        claim_registry=claim_reg,
        conclusion_proposal=prop_ts,
        telemetry_out=tel1,
    )
    assert tel1["synthesizer_direct_finalize"] is True
    assert tel1["synthesizer_repair_llm_calls"] == 0
    assert "ts_rel_sec" not in (rep1.direct_answer or "")
    assert "ts_epoch_ms" not in (rep1.direct_answer or "")
    assert "1792000000123" not in (rep1.direct_answer or "")

    # Case 2: 4-part skeleton ONLY + unverified system boundary text with raw number 77.7 dB ->
    # system boundary MUST NOT poison render_structured_causal_proposal_markdown before _verify_text()!
    prop_skel = ConclusionProposal(
        conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
        summary_points=["usrRsrp 线性功率均值为 -82.0 dBm。"],
        phenomenon_and_scope="在 ts_rel_sec=9.4 窗口内 usrRsrp 线性功率均值为 -82.0 dBm（样本量 200 条）。",
        causal_chain_steps=["实测 usrRsrp 线性功率均值为 -82.0 dBm。"],
        eliminated_hypotheses=["未检出其他显著劣化指标。"],
        companion_leads_and_boundary="观测边界止于当前已挂载 L1 SRS 表。",
    )
    tel2: dict[str, Any] = {}
    rep2 = synthesize_v70_report(
        {
            "analysis_id": "ana_skel_clean",
            "question": "分析 usrRsrp",
            "boundary_and_gaps": ["系统外部边界提示：参考基线 77.7 dB 未纳入本轮 SQL 账本。"],
        },
        llm_client=_ForbidLLM(),
        claim_registry=claim_reg,
        conclusion_proposal=prop_skel,
        telemetry_out=tel2,
    )
    assert tel2["synthesizer_direct_finalize"] is True
    assert tel2["synthesizer_repair_llm_calls"] == 0
    assert "ts_rel_sec" not in (rep2.direct_answer or "")
    assert "77.7 dB" not in (rep2.direct_answer or "")
    assert any("77.7 dB" in b for b in rep2.boundary_and_gaps)


# ---------------------------------------------------------------------------
# 2. Breakpoint 3 — Surgical Subject-Head Protection, 0-Row Empty Table, Clean Appendix
# ---------------------------------------------------------------------------


def test_v76_bp3_bullet_subject_head_protection_and_tightened_substring_match() -> None:
    claims = [_mk_claim("c1", 4.2, "dB", "L1 preSinr 均值", sample_size=120)]

    # 1) Clean subject head + first clause offending + second clause valid -> preserve subject head & valid clause!
    draft_clean_head = (
        "### 逐级实证链\n"
        "- **CRNTI 10002（主因）**：前级射频增益漂移 99.8 dB；L1 preSinr 均值为 4.2 dB。\n"
        "- **结论补充**：整体链路已按实测值锁定。"
    )
    diags_clean_head = [
        {
            "error_kind": "UNVERIFIED_STAT_NUMBER",
            "offending_token": "99.8",
            "offending_sentence": "**CRNTI 10002（主因）**：前级射频增益漂移 99.8 dB；L1 preSinr 均值为 4.2 dB。",
        }
    ]
    out1, meta1 = apply_surgical_sentence_degradation(
        draft_clean_head,
        diags_clean_head,
        claims,
        append_metrics_table=False,
    )
    assert meta1["applied"] is True
    assert "99.8" not in out1
    assert "- **CRNTI 10002（主因）**：L1 preSinr 均值为 4.2 dB。" in out1

    # 2) Offending subject head (e.g., fabricated entity ID 99999 in head) -> drop ENTIRE bullet, zero headless fragment!
    draft_bad_head = (
        "### 逐级实证链\n"
        "- **CRNTI=99999（伪造终端）**：L1 preSinr 均值为 4.2 dB。\n"
        "- **合规用户**：L1 preSinr 均值为 4.2 dB（样本量 120 条）。"
    )
    diags_bad_head = [
        {
            "error_kind": "UNQUERIED_ENTITY_ID",
            "offending_token": "99999",
            "offending_sentence": "**CRNTI=99999（伪造终端）**：L1 preSinr 均值为 4.2 dB。",
        }
    ]
    out2, meta2 = apply_surgical_sentence_degradation(
        draft_bad_head,
        diags_bad_head,
        claims,
        append_metrics_table=False,
    )
    assert meta2["applied"] is True
    assert "99999" not in out2
    assert "\n- L1 preSinr 均值为 4.2 dB。" not in out2
    assert "- **合规用户**：L1 preSinr 均值为 4.2 dB（样本量 120 条）。" in out2


def test_v76_bp3_empty_zero_row_table_and_heading_removed_both_standalone_and_embedded() -> None:
    claims = [_mk_claim("c1", -82.0, "dBm", "usrRsrp 线性功率均值", sample_size=120)]
    draft_with_tables = (
        "### 现象范围\n"
        "- 全量实测 usrRsrp 线性功率均值为 -82.0 dBm（样本量 120 条）。\n"
        "**异常明细表**\n"
        "| 指标 | 实测值 |\n"
        "| --- | --- |\n"
        "| 编造指标 | 888.8 dB |\n\n"
        "### 核验指标参考表\n"
        "| Metric | Value |\n"
        "| --- | --- |\n"
        "| 编造参考 | 777.7 dB |"
    )
    diags = [
        {"error_kind": "UNVERIFIED_STAT_NUMBER", "offending_token": "888.8", "offending_sentence": "| 编造指标 | 888.8 dB |"},
        {"error_kind": "UNVERIFIED_STAT_NUMBER", "offending_token": "777.7", "offending_sentence": "| 编造参考 | 777.7 dB |"},
    ]
    cleaned, meta = apply_surgical_sentence_degradation(
        draft_with_tables,
        diags,
        claims,
        append_metrics_table=False,
    )
    assert meta["applied"] is True
    assert "usrRsrp 线性功率均值为 -82.0 dBm" in cleaned
    # Both 0-row tables (embedded & standalone) AND standalone empty table heading must be removed!
    assert "| 指标 | 实测值 |" not in cleaned
    assert "**异常明细表**" not in cleaned
    assert "### 核验指标参考表" not in cleaned
    assert "| Metric | Value |" not in cleaned


def test_v76_bp3_clean_appendix_strips_sql_scope_digits_and_appends_post_verification() -> None:
    claim_scoped = _mk_claim(
        "c1",
        -79.5,
        "dBm",
        "[CRNTI=10002] usrRsrp 线性功率均值 [WHERE(preSinr < 10) | HAVING(COUNT(*) >= 20) | LIMIT(5)]",
        sample_size=60,
    )
    clean_lbl = _sanitize_metric_table_label(claim_scoped)
    assert "WHERE(" not in clean_lbl
    assert "HAVING(" not in clean_lbl
    assert "LIMIT(" not in clean_lbl
    assert "10" not in clean_lbl.replace("10002", "")
    assert "20" not in clean_lbl

    appendix = _build_compact_verified_metrics_appendix([claim_scoped])
    assert "WHERE(" not in appendix
    assert "HAVING(" not in appendix
    assert "-79.5" in appendix

    fb_rep = build_universal_deterministic_fallback_report(
        analysis_id="ana_fb_clean",
        question="查弱场 RSRP",
        claims=[claim_scoped],
    )
    assert "WHERE(" not in (fb_rep.direct_answer or "")
    assert "HAVING(" not in (fb_rep.direct_answer or "")

    # End-to-end surgical degradation in synthesize_v70_report: appendix appended AFTER body passes verification!
    draft_two_bad = (
        "### 现象范围\n"
        "- CRNTI=10002 实测 usrRsrp 线性功率均值为 -79.5 dBm（样本量 60 条）。\n"
        "- 额外编造干扰抬升 99.8 dB。\n\n"
        "### 伴随线索与观测边界\n"
        "- 观测边界止于当前已挂载 L1 SRS 表。"
    )
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_surg_post_app",
            "question": "查弱场 RSRP",
            "assembled_context": {"queried_entity_whitelist": {"crnti": [10002]}, "mounted_sources": ["l1_srs"]},
        },
        llm_client=None,
        claim_registry={
            "c1": ClaimableMetric(
                metric_path="sql.rsrp",
                value=-79.5,
                unit="dBm",
                label=claim_scoped.claim_text,
                provenance_kind="sandbox_sql",
                sample_size=60,
            )
        },
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["CRNTI=10002 usrRsrp -79.5 dBm"],
            draft_report_markdown=draft_two_bad,
        ),
        telemetry_out=tel,
    )
    assert tel["surgical_degradation_applied"] is True
    assert "99.8" not in (rep.direct_answer or "")
    assert "### 核验指标参考表" in (rep.direct_answer or "")
    assert "WHERE(" not in (rep.direct_answer or "")
    assert "HAVING(" not in (rep.direct_answer or "")
    chk = verify_natural_report_dual_ledger(
        rep.direct_answer or "",
        rep.verified_claims,
        queried_entities={"crnti": [10002]},
        mounted_sources=["l1_srs"],
        question="查弱场 RSRP",
    )
    assert chk["is_valid"], f"Post-verify appendix must pass cleanly: {chk['diagnostics']}"


# ---------------------------------------------------------------------------
# 3. Breakpoint 5 — Generic sql_scope Cohort Precedence, Anti-Friendly-Fire & Anonymized Boundaries
# ---------------------------------------------------------------------------


def test_v76_bp5_authoritative_cohort_precedence_and_anonymous_boundaries_in_online_path() -> None:
    # Step 0: non-entity global summary SQL (MUST be preserved!)
    art_global = _mk_sql_artifact(
        "art_global",
        "SELECT COUNT(*) AS n, AVG(bler_pct) AS global_bler FROM v_l2_537_valid",
        [{"n": 143, "global_bler": 11.2}],
        {
            "$.sql_rows[0].global_bler": ClaimableMetric(
                metric_path="$.sql_rows[0].global_bler",
                value=11.2,
                unit="%",
                label="全局平均 BLER",
                provenance_kind="sandbox_sql",
                sample_size=143,
            )
        },
    )
    # Step 1: unfiltered exploratory GROUP BY crnti (includes low-sample 10006 with N=8)
    rows_explore = [
        {"crnti": 10001, "n": 50, "bler_pct": 18.4},
        {"crnti": 10002, "n": 45, "bler_pct": 14.1},
        {"crnti": 10003, "n": 40, "bler_pct": 9.8},
        {"crnti": 10006, "n": 8, "bler_pct": 62.5},
    ]
    art_explore = _mk_sql_artifact(
        "art_explore",
        "SELECT crnti, COUNT(*) AS n, AVG(bler_pct) AS bler_pct FROM v_l2_537_valid GROUP BY crnti",
        rows_explore,
        {
            f"$.sql_rows[{i}].bler_pct": ClaimableMetric(
                metric_path=f"$.sql_rows[{i}].bler_pct",
                value=r["bler_pct"],
                unit="%",
                label=f"[{r['crnti']}] 平均 BLER",
                provenance_kind="sandbox_sql",
                sample_size=r["n"],
            )
            for i, r in enumerate(rows_explore)
        },
    )
    # Step 2: stricter same-dimension ranking threshold (HAVING COUNT(*) >= 20 ORDER BY bler_pct DESC LIMIT 3)
    rows_auth = rows_explore[:3]
    art_auth = _mk_sql_artifact(
        "art_auth",
        "SELECT crnti, COUNT(*) AS n, AVG(bler_pct) AS bler_pct FROM v_l2_537_valid GROUP BY crnti HAVING COUNT(*) >= 20 ORDER BY bler_pct DESC LIMIT 3",
        rows_auth,
        {
            f"$.sql_rows[{i}].bler_pct": ClaimableMetric(
                metric_path=f"$.sql_rows[{i}].bler_pct",
                value=r["bler_pct"],
                unit="%",
                label=f"[{r['crnti']}] 达标平均 BLER",
                provenance_kind="sandbox_sql",
                sample_size=r["n"],
            )
            for i, r in enumerate(rows_auth)
        },
    )

    state: dict[str, Any] = {
        "analysis_id": "ana_cohort_prec",
        "question": "列出调度次数至少 20 次且 BLER 最高的前 3 个终端",
        "assembled_context": {"mounted_sources": ["l2_537"]},
    }
    proposal = ConclusionProposal(
        conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
        summary_points=["全局平均 BLER 为 11.2%，达标高误块终端为 10001/10002/10003。"],
        draft_report_markdown=(
            "### 现象范围\n"
            "- 全局平均 BLER 为 11.2%（样本量 143 条）；按阈值筛选后的达标高误块终端为 CRNTI=10001（18.4%）、"
            "CRNTI=10002（14.1%）、CRNTI=10003（9.8%）。"
        ),
        draft_chat_summary="- 全局 BLER 11.2%，达标高误块终端为 10001（18.4%）、10002（14.1%）、10003（9.8%）。",
    )
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        state,
        llm_client=None,
        artifacts=[art_global, art_explore, art_auth],
        conclusion_proposal=proposal,
        telemetry_out=tel,
    )
    assert tel["synthesizer_direct_finalize"] is True
    # Excluded 10006 demoted from verified_claims and queried_entity_whitelist
    assert all("10006" not in (c.claim_text or "") and c.value != 62.5 for c in rep.verified_claims)
    assert 10006 not in state["assembled_context"]["queried_entity_whitelist"]["crnti"]
    assert set(state["assembled_context"]["queried_entity_whitelist"]["crnti"]) == {10001, 10002, 10003}
    # Global summary claim preserved!
    assert any(c.value == 11.2 for c in rep.verified_claims)
    # Boundaries emit anonymous low-sample group statistics & NEVER leak literal "10006"!
    assert any("另有 1 个低样本分组" in b and "最小 N=8" in b for b in rep.boundary_and_gaps), rep.boundary_and_gaps
    assert all("10006" not in b for b in rep.boundary_and_gaps), rep.boundary_and_gaps


def test_v76_bp5_anti_friendly_fire_guard_single_entity_drilldown_never_evicts_overview_ues() -> None:
    # Step 1: full-table multi-entity overview returning 4 valid UEs (60001..60004)
    rows_overview = [
        {"crnti": 60001, "n": 100, "preSinr": 16.0},
        {"crnti": 60002, "n": 95, "preSinr": 7.5},
        {"crnti": 60003, "n": 110, "preSinr": 18.2},
        {"crnti": 60004, "n": 90, "preSinr": 15.1},
    ]
    art_overview = _mk_sql_artifact(
        "art_ov",
        "SELECT crnti, COUNT(*) AS n, AVG(preSinr) AS preSinr FROM v_l1_srs_valid GROUP BY crnti",
        rows_overview,
        {
            f"$.sql_rows[{i}].preSinr": ClaimableMetric(
                metric_path=f"$.sql_rows[{i}].preSinr",
                value=r["preSinr"],
                unit="dB",
                label=f"[{r['crnti']}] 平均 preSinr",
                provenance_kind="sandbox_sql",
                sample_size=r["n"],
            )
            for i, r in enumerate(rows_overview)
        },
    )
    # Step 2a: single-entity drilldown with WHERE crnti = 60002 + GROUP BY + ORDER BY ... LIMIT 1
    art_drill_grouped = _mk_sql_artifact(
        "art_drill_g",
        "SELECT crnti, COUNT(*) AS n, AVG(preSinr) AS preSinr FROM v_l1_srs_valid WHERE crnti = 60002 GROUP BY crnti ORDER BY preSinr ASC LIMIT 1",
        [{"crnti": 60002, "n": 95, "preSinr": 7.5}],
        {
            "$.sql_rows[0].preSinr": ClaimableMetric(
                metric_path="$.sql_rows[0].preSinr",
                value=7.5,
                unit="dB",
                label="[60002] 下钻 preSinr",
                provenance_kind="sandbox_sql",
                sample_size=95,
            )
        },
    )
    # Step 2b: non-grouped single-entity raw drilldown
    art_drill_raw = _mk_sql_artifact(
        "art_drill_r",
        "SELECT crnti, preSinr FROM v_l1_srs_valid WHERE crnti = 60002 LIMIT 5",
        [{"crnti": 60002, "preSinr": 7.5}],
        {},
    )

    claims, reg, _, _ = _collect_v70_claims_and_registry(
        claim_registry=None,
        artifacts=[art_overview, art_drill_grouped, art_drill_raw],
        include_small_sample_boundaries=False,
    )
    q_ents = {"crnti": [60001, 60002, 60003, 60004]}
    kept_claims, kept_reg, kept_ents, _, ex_meta = apply_authoritative_cohort_precedence(
        claims=claims,
        registry=reg,
        artifacts=[art_overview, art_drill_grouped, art_drill_raw],
        queried_entities=q_ents,
    )
    assert ex_meta == []
    assert set(kept_ents["crnti"]) == {60001, 60002, 60003, 60004}
    kept_vals = {c.value for c in kept_claims}
    assert {16.0, 7.5, 18.2, 15.1}.issubset(kept_vals)
    assert len(kept_reg) == len(reg)


def test_v76_bp5_aggregated_and_anonymized_small_sample_boundaries() -> None:
    # 20 small-sample metrics in the same (artifact_id, window) -> collapse into 1 window-level notice, zero literal IDs!
    claims_20 = [
        _mk_claim(
            f"c{i}",
            float(i),
            "dB",
            f"[CRNTI=10006] 09:00:00~09:00:05 指标_{i}",
            artifact_id="art_win1",
            sample_size=4 + (i % 4),
        )
        for i in range(20)
    ]
    bounds = _build_aggregated_small_sample_boundaries(
        claims_20,
        excluded_low_sample_groups=[{"dim": "crnti", "excluded_count": 2, "min_n": 6}],
    )
    win_notices = [b for b in bounds if "小样本风险" in b]
    assert len(win_notices) == 1
    assert "20 项" in win_notices[0]
    assert "最小 N=4" in win_notices[0]
    assert all("10006" not in b and "CRNTI" not in b for b in bounds)
    assert any("另有 2 个低样本分组（最小 N=6）未纳入阈值统计" in b for b in bounds)


# ---------------------------------------------------------------------------
# 4. Mandatory Redlines Static Audit on Owned Files
# ---------------------------------------------------------------------------


def test_v76_track1_owned_files_redlines() -> None:
    owned = [
        REPO_ROOT / "src/srs_agent/agent/investigator.py",
        REPO_ROOT / "src/srs_agent/agent/synthesizer.py",
        REPO_ROOT / "src/srs_agent/agent/synthesizer_post.py",
        REPO_ROOT / "src/srs_agent/schemas.py",
    ]
    banned_roots = {"evals", "scipy", "numpy"}
    banned_ids = ("OM-01", "W3-A3", "FD_J4")
    for path in owned:
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        assert len(lines) <= 2500, f"{path.name} exceeded 2,500 lines ({len(lines)})"
        for bid in banned_ids:
            assert bid not in text, f"Banned Holdout ID {bid!r} found in {path.name}"
        tree = ast.parse(text, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    assert a.name.split(".")[0] not in banned_roots
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in banned_roots
