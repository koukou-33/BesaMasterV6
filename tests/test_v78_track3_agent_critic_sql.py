"""Track 3 Regression Suite (v7.8):
Covers D2 (immutable role=tool + 3-bucket transient digest), D5 (L2 HARQ consistency guard +
SINGLE_COUPLED_L1_L2 INV-3/INV-5 gating), D6 (strict BOTH_REFUTED + switch claim role check),
D7 (INV-4 drilldown_and_sql recognition + descriptive SPF demotion + BT-08 confounder reuse),
D8 (emit_chart error/warnings passthrough), window_decomposer DTX/INV-PHY-1 prefix,
t0_comutation_scanner dual-arm Pass A partitioning + changed_static_configs claims,
and drilldown_and_sql/sql_ast_helpers WHERE AST whitelist + coaxial deltas + epoch redaction.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.investigator import (
    DEFAULT_MAX_TOOL_RESULT_CHARS,
    _apply_sliding_active_claims_digest,
    _compact_tool_payload,
    _prepare_llm_request_messages,
    append_tool_result_message,
    build_static_system_prompt,
    is_carried_confounder_audit_applicable,
    run_investigator_step,
)
from srs_agent.agent.v70_executor_node import (
    _build_compact_v70_tool_payload,
    _build_stratified_claims_digest,
    build_v72_pacing_footer,
    v70_tool_executor_node,
)
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.llm.client import LLMMessageResponse
from srs_agent.schemas import (
    ConclusionKind,
    DrillLevel,
    EvidenceType,
    FocusFrame,
    InvestigationPlan,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
)
from srs_agent.tools.drilldown_and_sql import (
    build_small_group_auto_deltas,
    extract_queried_entity_whitelist,
    run_safe_sql_tool,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.sql_ast_helpers import (
    extract_where_entity_literals_from_sql,
    redact_epoch_ms_in_text,
)
from srs_agent.tools.t0_comutation_scanner import exec_scan_t0_switches_and_comutations
from srs_agent.tools.window_decomposer import exec_decompose_window_contrast


def _make_runtime(tmp_path: Path) -> tuple[Any, ToolRuntime]:
    repo_root = Path(__file__).resolve().parents[1]
    settings = load_settings(
        workspace_dir=tmp_path / "ws",
        knowledge_dir=repo_root / "knowledge_assets",
    )
    settings.ensure_dirs()
    return settings, ToolRuntime(settings)


def _write_csv(path: Path, headers: list[str], rows: list[dict[str, Any]]) -> None:
    lines = [",".join(headers)]
    for r in rows:
        lines.append(",".join("" if r.get(h) is None else str(r.get(h)) for h in headers))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# 1. D2 Section 2.1: Immutable role="tool", 2800 ceiling, <=20 rows & probe_digest
# ---------------------------------------------------------------------------


def test_v78_d2_immutable_tool_payload_protects_small_rows_and_probe_digest(tmp_path: Path) -> None:
    assert DEFAULT_MAX_TOOL_RESULT_CHARS == 2800

    # 1) 6-cell aggregated SQL result (OPT16_1) must preserve ALL 6 rows incl. 105_1 & min_wall/max_wall
    cell_rows = [
        {"cell_key": f"10{i}_1", "min_wall": f"02:00:0{i}", "max_wall": f"02:00:2{i}", "rsrp_mean": -80.0 - i}
        for i in range(1, 7)
    ]
    art_sql = ToolArtifact(
        artifact_id="art_cells",
        tool_name="drilldown_and_sql",
        op="run_safe_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qfp_c",
        semantic_fingerprint="sfp_c",
        row_count=6,
        brief_highlights="6 cells summary",
        summary_dict={"sql_rows": cell_rows},
        summary_json_path=str(tmp_path / "c.json"),
        sha256="0" * 64,
    )
    payload_sql = _build_compact_v70_tool_payload(
        tool_name="run_sql",
        op_label="sql",
        artifact=art_sql,
        registered_claims={"art_cells::$.sql_rows[0].rsrp_mean": {"value": -81.0}},
        claim_registry={"c1": {"value": -81.0, "unit": "dBm", "status": "ACTIVE"}},
    )
    assert "active_claims_digest" not in payload_sql
    assert "registered_claims" not in payload_sql
    assert payload_sql["registered_claims_count"] == 1
    assert len(payload_sql["rows"]) == 6
    assert any(r["cell_key"] == "105_1" for r in payload_sql["rows"])
    assert payload_sql["rows"][-1]["max_wall"] == "02:00:26"

    # Even under tight compaction budget, <= 20 rows are hard-protected intact
    compacted_sql = json.loads(_compact_tool_payload({**payload_sql, "extra_noise": "X" * 3000}, max_chars=700))
    assert "active_claims_digest" not in compacted_sql
    assert len(compacted_sql["rows"]) == 6
    assert any(r["cell_key"] == "105_1" for r in compacted_sql["rows"])

    # 2) Causal probe payload protects compact probe_digest even when stat_summary is huge
    art_probe = ToolArtifact(
        artifact_id="art_probe",
        tool_name="stat_tool",
        op="scan_t0_switches_and_comutations",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RESOURCE,
        coverage_status="complete",
        query_fingerprint="qfp_p",
        semantic_fingerprint="sfp_p",
        row_count=200,
        brief_highlights="[MANDATORY BOTH_REFUTED] test",
        summary_dict={
            "op": "scan_t0_switches_and_comutations",
            "active_switch_flips_total": 0,
            "changed_static_switches": [],
            "changed_static_configs": [{"column": "bwpId", "transition": "1->2"}],
            "physics_audit": {
                "both_refuted": True,
                "INV-PHY-1_partial_resource_split": {"dtx_driven_resource_ids": [2, 3]},
            },
            "top_comutations": [{"col": f"x_{i}", "blob": "Z" * 200} for i in range(25)],
        },
        summary_json_path=str(tmp_path / "p.json"),
        sha256="1" * 64,
    )
    payload_probe = _build_compact_v70_tool_payload(
        tool_name="run_stat_tool",
        op_label="scan_t0_switches_and_comutations",
        artifact=art_probe,
        registered_claims={},
    )
    assert "probe_digest" in payload_probe
    compacted_probe = json.loads(_compact_tool_payload(payload_probe, max_chars=1200))
    pd = compacted_probe["probe_digest"]
    assert pd["physics_audit"]["both_refuted"] is True
    assert pd["dtx_driven_resource_ids"] == [2, 3]
    assert pd["active_switch_flips"]["total"] == 0
    assert pd["changed_static_configs"][0]["column"] == "bwpId"


def test_v78_d2_prefix_kv_cache_immutability_and_3bucket_transient_digest() -> None:
    # History immutability across 5 steps: prior role="tool" strings are NEVER mutated
    msgs: list[dict[str, Any]] = [
        {"role": "system", "content": "LOCKED_PREFIX"},
        {"role": "user", "content": "Q"},
    ]
    big_rows = [{"idx": i, "val": i * 1.5} for i in range(25)]
    small_rows = [{"cell_key": f"10{i}_1", "val": -80 - i} for i in range(1, 7)]

    # Step 1: large raw table (>20 rows)
    msgs = append_tool_result_message(
        msgs,
        call_id="c1",
        tool_name="run_sql",
        payload_dict={"artifact_id": "a1", "rows": big_rows, "total_rows": 25},
        max_chars=5000,
    )
    step1_content_snapshot = msgs[-1]["content"]
    msgs.append({"role": "assistant", "content": "", "tool_calls": []})

    # Step 2: small aggregated table (<=20 rows)
    msgs = append_tool_result_message(
        msgs,
        call_id="c2",
        tool_name="run_sql",
        payload_dict={"artifact_id": "a2", "rows": small_rows, "total_rows": 6},
    )
    step2_content_snapshot = msgs[-1]["content"]
    msgs.append({"role": "assistant", "content": "", "tool_calls": []})

    # Steps 3, 4, 5: push Step 1 > 3 steps old (latest=5, step1 age=4 > 3; step2 age=3 <= 3)
    for step_i in (3, 4, 5):
        msgs = append_tool_result_message(
            msgs,
            call_id=f"c{step_i}",
            tool_name="run_sql",
            payload_dict={"artifact_id": f"a{step_i}", "rows": [{"k": step_i}], "total_rows": 1},
        )
        if step_i < 5:
            msgs.append({"role": "assistant", "content": "", "tool_calls": []})

    # Persisted messages are 100% byte-immutable!
    assert msgs[2]["content"] == step1_content_snapshot
    assert msgs[4]["content"] == step2_content_snapshot
    assert _apply_sliding_active_claims_digest(msgs) == msgs

    # Build 3-bucket stratified claims digest
    reg: dict[str, dict[str, Any]] = {
        "p1::switches.active_flips_total": {"metric_path": "switches.active_flips_total", "label": "主动配置开关翻转总次数", "value": 0, "unit": "次", "status": "ACTIVE"},
        "p1::switches.config.bwpId.before": {"metric_path": "switches.config.bwpId.before", "label": "静态配置 bwpId 变更前", "value": 1, "unit": "", "status": "ACTIVE"},
        "p1::l1.res2.dtx_cnt": {"metric_path": "l1.res2.dtx_cnt", "label": "resourceId=2 DTX 触发次数", "value": 18, "unit": "条", "status": "ACTIVE"},
    }
    # Add 4 resources in natural order 0..3 + 6 cells in natural order 0..5
    for rid in range(4):
        reg[f"p2::l1.res{rid}.usrRsrp_anom"] = {
            "artifact_id": "p2",
            "metric_path": f"l1.res{rid}.usrRsrp_anom",
            "label": f"resourceId={rid} RSRP",
            "value": -80.0 - rid * 10,
            "unit": "dBm",
            "status": "ACTIVE",
        }
    for ci in range(6):
        reg[f"s1::$.sql_rows[{ci}].rsrp_mean"] = {
            "artifact_id": "s1",
            "metric_path": f"$.sql_rows[{ci}].rsrp_mean",
            "label": f"[10{ci + 1}_1小区] RSRP",
            "value": -81.0 - ci,
            "unit": "dBm",
            "status": "ACTIVE",
        }
    recent_deltas = [
        {"column": "srsUeNiDb", "group_a": "A · 符号10", "group_b": "B · 符号10", "signed_delta": -3.0148, "unit": "dB"}
    ]
    strat = _build_stratified_claims_digest(reg, recent_deltas, recent_step_deltas=recent_deltas)
    a_ids = [x["claim_id"] for x in strat["bucket_a_causal_anchors"]]
    assert "p1::switches.active_flips_total" in a_ids
    assert "p1::switches.config.bwpId.before" in a_ids
    assert "p1::l1.res2.dtx_cnt" in a_ids
    b_ids = [x["claim_id"] for x in strat["bucket_b_group_complete"]]
    # Natural group-key order preserved (0,1,2,3 and 0..5 — never LIFO dropping rid=2 or 105_1!)
    res_order = [cid for cid in b_ids if cid.startswith("p2::l1.res")]
    assert res_order == [f"p2::l1.res{i}.usrRsrp_anom" for i in range(4)]
    cell_order = [cid for cid in b_ids if cid.startswith("s1::$.sql_rows")]
    assert cell_order == [f"s1::$.sql_rows[{i}].rsrp_mean" for i in range(6)]
    assert any(x["value"] == -3.0148 for x in strat["bucket_c_coaxial_deltas"])

    # Verify _prepare_llm_request_messages folds >3-step >20-row table ONLY in request copy & appends transient digest
    req = _prepare_llm_request_messages(
        msgs,
        {"assembled_context": {"claim_registry": reg, "recent_step_auto_deltas": recent_deltas}},
        reasoning_routing_active=False,
    )
    assert len(json.loads(req[2]["content"])["rows"]) == 3
    assert json.loads(req[2]["content"])["rows_folded_from_history"] is True
    # Persisted msgs[2] still untouched!
    assert msgs[2]["content"] == step1_content_snapshot
    # Small table at step 2 untouched!
    assert len(json.loads(req[4]["content"])["rows"]) == 6
    # Trailing transient block injected into request copy only
    assert req[-1]["role"] == "user"
    assert "TRANSIENT_STRATIFIED_CLAIMS_DIGEST" in req[-1]["content"]
    assert "-3.0148" in req[-1]["content"]

    # End-to-end run_investigator_step does NOT persist transient block into returned investigator_messages
    seen_req: list[list[dict[str, Any]]] = []

    class _SpyLLM:
        is_live = True

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            seen_req.append(messages)
            return LLMMessageResponse(content="结论已收敛。", tool_calls=[])

    out = run_investigator_step(
        {
            "question": "分析",
            "investigator_messages": msgs,
            "assembled_context": {"claim_registry": reg, "recent_step_auto_deltas": recent_deltas},
        },
        llm_client=_SpyLLM(),
    )
    assert any("TRANSIENT_STRATIFIED_CLAIMS_DIGEST" in str(m.get("content") or "") for m in seen_req[0])
    assert not any("TRANSIENT_STRATIFIED_CLAIMS_DIGEST" in str(m.get("content") or "") for m in out["investigator_messages"])


# ---------------------------------------------------------------------------
# 2. Efficiency (BT-08, CE-02), Prompt Rules, D8 emit_chart, turn_wall_time_range
# ---------------------------------------------------------------------------


def test_v78_efficiency_prompt_emit_chart_and_turn_wall_time_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # BT-08: carried confounder audit applies to pure descriptive symIdx follow-ups
    prior_ni = {
        "op": "audit_confounders",
        "carried_from_prior_turn": True,
        "target_metric": "srsUeNiDb",
        "group_a_where": "role_arm = 'A'",
        "group_b_where": "role_arm = 'B'",
    }
    assert is_carried_confounder_audit_applicable(prior_ni, "再看下 symIdx=10 的底噪 NI 差异") is True
    assert is_carried_confounder_audit_applicable(prior_ni, "继续看 symIdx=13 符号上的底噪 NI") is True
    # Still invalidated for weak-field / crnti / bwp / explicit reaudit
    assert is_carried_confounder_audit_applicable(prior_ni, "如果只看 preSinr < 10 dB 的弱场干扰呢？") is False
    assert is_carried_confounder_audit_applicable(prior_ni, "只看 crnti=10001 的干扰对比") is False
    assert is_carried_confounder_audit_applicable(prior_ni, "请对 symIdx=10 重新做混杂分层审计") is False

    # Prompt contains 1T4R sounding_round_id / dtx_resource_ids rule & discrete *_pct guidance
    prompt = build_static_system_prompt()
    assert "dtx_resource_ids" in prompt
    assert "sounding_round_id" in prompt
    assert 'WHERE "instBfSinrGain[k]" IS NOT NULL' in prompt
    assert "share_pct" in prompt

    # Pacing nudges fast convergence on straightforward descriptive slice queries
    footer = build_v72_pacing_footer(
        5,
        has_chart_now=True,
        artifacts=[{"tool_name": "drilldown_and_sql", "summary_dict": {"row_count": 2}}],
        assembled_context={"claim_registry": {"c1": {"value": 1}, "c2": {"value": 2}}},
        question="统计 symIdx=10 上 A/B 两组底噪均值",
    )
    assert "快速通道" in footer

    # D8: emit_chart compact payload surfaces missing_y_cols, available_columns, warnings, error
    art_chart_err = ToolArtifact(
        artifact_id="art_ch_err",
        tool_name="emit_chart",
        op="bar",
        evidence_type=EvidenceType.WINDOW_SERIES,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qfp_ch",
        semantic_fingerprint="sfp_ch",
        row_count=0,
        brief_highlights="missing y_cols",
        summary_dict={
            "chart_type": "bar",
            "title": "MCS",
            "empty": True,
            "error": "Missing y_cols: mcs_mean",
            "missing_y_cols": ["mcs_mean"],
            "available_columns": ["schRank", "avg_dlMcs", "bler_pct"],
            "meta": {"warnings": ["col_all_null"]},
        },
        summary_json_path=str(tmp_path / "ch.json"),
        sha256="2" * 64,
    )
    cp_chart = _build_compact_v70_tool_payload(
        tool_name="emit_chart",
        op_label="bar",
        artifact=art_chart_err,
        registered_claims={},
    )
    assert cp_chart["missing_y_cols"] == ["mcs_mean"]
    assert cp_chart["available_columns"] == ["schRank", "avg_dlMcs", "bler_pct"]
    assert cp_chart["warnings"] == ["col_all_null"]
    assert "mcs_mean" in cp_chart["error"]

    # turn_wall_time_range honored in tool call scope & NEVER persisted into memory.active_plan.focus.wall_time_range
    settings, rt = _make_runtime(tmp_path / "exec_wtr")
    captured_scope: list[ScopeFilter] = []

    def _fake_sql(rt_arg: Any, **kwargs: Any) -> ToolArtifact:
        captured_scope.append(kwargs["scope"])
        return ToolArtifact(
            artifact_id="art_wtr_1",
            tool_name="drilldown_and_sql",
            op="run_safe_sql",
            evidence_type=EvidenceType.SQL_EXPLORATION,
            grain=DrillLevel.RECORD,
            coverage_status="complete",
            query_fingerprint="qfp_w",
            semantic_fingerprint="sfp_w",
            row_count=1,
            brief_highlights="ok",
            summary_dict={"sql_rows": [{"ta_p50": 18.0}]},
            summary_json_path=str(tmp_path / "w.json"),
            sha256="3" * 64,
        )

    import srs_agent.agent.v70_executor_node as exec_mod

    monkeypatch.setattr(exec_mod, "run_safe_sql_tool", _fake_sql)
    mem = SessionWorkingMemory(
        session_id="sess_wtr",
        active_plan=InvestigationPlan(
            plan_id="plan_1",
            session_id="sess_wtr",
            title="TA",
            problem_statement="TA 变化分析",
            root_question="TA 变化分析",
            focus=FocusFrame(wall_time_range=None),
        ),
    )
    state_in: dict[str, Any] = {
        "analysis_id": "ana_wtr",
        "session_id": "sess_wtr",
        "question": "01:34:56内的ta是怎么变化的",
        "mounts": [{"session_id": "sess_wtr", "dataset_id": "ds_1", "role_arm": "SINGLE", "enabled": True}],
        "scope": {},
        "turn_wall_time_range": ["01:34:56", "01:34:56"],
        "working_memory": mem.model_dump(mode="json"),
        "assembled_context": {},
        "planner_decision": {
            "action": "EXECUTE_TOOLS",
            "pending_tool_calls": [{"call_id": "tc1", "name": "run_sql", "arguments": {"sql": "SELECT 1"}}],
        },
        "investigator_messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "Q"}],
    }
    res_exec = v70_tool_executor_node(state_in, rt)  # type: ignore[arg-type]
    assert captured_scope and captured_scope[0].wall_time_range == ("01:34:56", "01:34:56")
    assert res_exec["working_memory"]["active_plan"]["focus"]["wall_time_range"] is None


# ---------------------------------------------------------------------------
# 3. critic_gate.py: D7 INV-4, D6 BOTH_REFUTED & switch role, D5 L2 HARQ & topology
# ---------------------------------------------------------------------------


def _critic_base_state(**overrides: Any) -> dict[str, Any]:
    st: dict[str, Any] = {
        "analysis_id": "ana_c",
        "question": "请分析指标",
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "user_restricted_single_arm": False,
        "queried_dataset_ids": ["ds_1"],
        "audit_events": [],
        "audit_row_count": 0,
        "claim_registry": {"c1": {"metric_path": "sql.v", "value": 10.0, "unit": "dB", "sample_size": 50}},
        "artifacts": [
            {
                "artifact_id": "a1",
                "tool_name": "drilldown_and_sql",
                "evidence_type": "sql_exploration",
                "summary_dict": {"sql": "SELECT 1", "rows": [{"v": 10.0}]},
            }
        ],
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["指标为 10.0 dB。"],
            "premise_verdicts": [],
        },
    }
    st.update(overrides)
    return st


def test_v78_critic_inv4_spf_drilldown_name_and_descriptive_demotion() -> None:
    spf_art = {
        "artifact_id": "art_spf",
        "tool_name": "stat_tool",
        "evidence_type": "activation_ratio",
        "summary_dict": {"op": "domain_workflow", "workflow": "spf_audit", "residual_off_ratio": 0.18},
    }
    sql_drill = {
        "artifact_id": "art_sql_res",
        "tool_name": "drilldown_and_sql",
        "evidence_type": "sql_exploration",
        "summary_dict": {"sql": "SELECT bwpId, COUNT(*) FROM v_l1_srs_valid WHERE codeUsrSpfFlag = 0 GROUP BY 1", "purpose": "SPF 残余未生效分组"},
    }
    # 1) drilldown_and_sql after spf_audit clears INV-4_SPF_RESIDUAL (fixes REG2 infinite loop!)
    res_fixed = evaluate_layer_a_gate(_critic_base_state(question="SPF 为什么未生效？", artifacts=[spf_art, sql_drill]))
    assert "INV-4_SPF_RESIDUAL" not in res_fixed["triggered_rules"]

    # 2) Pure descriptive SPF ratio query demotes residual_off_ratio > 5% to non-blocking warning under STANDARD
    res_desc = evaluate_layer_a_gate(_critic_base_state(question="统计一下当前数据集 SPF 生效比例是多少？", artifacts=[spf_art]))
    assert res_desc["verdict"] == "PASS"
    assert "INV-4_SPF_RESIDUAL" not in res_desc["triggered_rules"]
    assert any("INV-4_SPF_RESIDUAL_LEAD" in w for w in res_desc["warnings"])

    # 3) Causal why-off query STILL triggers hard INV-4_SPF_RESIDUAL loopback
    res_why = evaluate_layer_a_gate(_critic_base_state(question="为什么 SPF 未生效比例这么高？请定位原因", artifacts=[spf_art]))
    assert "INV-4_SPF_RESIDUAL" in res_why["triggered_rules"]


def test_v78_critic_d6_strict_both_refuted_cross_turn_and_switch_claim_role() -> None:
    # Historical active_plan artifact carries both_refuted=True for same ContrastAnchor
    base_d6 = _critic_base_state(
        question="这是开关被改了还是外界传播环境恶化导致的？",
        boundary_mode="USER_TRIGGERED_HYPOTHESIS_AUDIT",
        working_memory={
            "active_plan": {
                "active_contrast_anchor": {"anchor_id": "anc_1"},
                "artifact_index": [
                    {
                        "artifact_id": "hist_scan",
                        "anchor_id": "anc_1",
                        "brief_highlights": "[MANDATORY BOTH_REFUTED] 开关零翻转且局部完好",
                    }
                ],
            }
        },
        claim_registry={
            "c_sw": {"metric_path": "switches.active_flips_total", "label": "主动配置开关翻转总次数", "value": 0, "unit": "次"},
            "c_rsrp": {"metric_path": "l1.res0.usrRsrp_ref", "label": "RSRP 均值", "value": -82.0, "unit": "dBm"},
        },
    )

    # 1) Single-side REFUTED is REJECTED (must be BOTH_REFUTED!)
    st_single = dict(
        base_d6,
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.CAUSAL_ATTRIBUTION.value,
            "summary_points": ["开关未翻转。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "开关被修改",
                    "expected_direction": "EXISTS",
                    "verified_claim_id": "c_sw",
                    "verdict": "REFUTED",
                }
            ],
        },
    )
    res_single = evaluate_layer_a_gate(st_single)
    assert "INV-6" in res_single["triggered_rules"]

    # 2) BOTH_REFUTED citing -82 dBm RSRP for switch premise is REJECTED!
    st_wrong_claim = dict(
        base_d6,
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.CAUSAL_ATTRIBUTION.value,
            "summary_points": ["开关变化与外界环境恶化均被证伪。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "主动配置开关变化",
                    "expected_direction": "EXISTS",
                    "verified_claim_id": "c_rsrp",
                    "verdict": "BOTH_REFUTED",
                }
            ],
        },
    )
    res_wrong_claim = evaluate_layer_a_gate(st_wrong_claim)
    assert "INV-6" in res_wrong_claim["triggered_rules"]
    assert "射频电平" in res_wrong_claim["feedback"]

    # 3) BOTH_REFUTED with prose affirming external-env恶化 is REJECTED!
    st_bad_prose = dict(
        base_d6,
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.CAUSAL_ATTRIBUTION.value,
            "summary_points": ["虽然开关零翻转，但综合来看主要由于外界传播环境恶化导致。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "开关变化或外界环境恶化",
                    "expected_direction": "EXISTS",
                    "verified_claim_id": "c_sw",
                    "verdict": "BOTH_REFUTED",
                }
            ],
        },
    )
    res_bad_prose = evaluate_layer_a_gate(st_bad_prose)
    assert "INV-6" in res_bad_prose["triggered_rules"]

    # 4) Proper BOTH_REFUTED citing switches.active_flips_total with clean prose PASSES INV-6!
    st_good = dict(
        base_d6,
        artifacts=[{"artifact_id": "a_p", "tool_name": "stat_tool", "summary_dict": {"op": "scan_t0_switches_and_comutations"}}],
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.CAUSAL_ATTRIBUTION.value,
            "summary_points": ["开关变化与外界传播环境恶化均被实测数据证伪，问题局限于部分资源。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "开关变化或外界环境恶化",
                    "expected_direction": "EXISTS",
                    "verified_claim_id": "c_sw",
                    "verdict": "BOTH_REFUTED",
                }
            ],
        },
    )
    res_good = evaluate_layer_a_gate(st_good)
    assert "INV-6" not in res_good["triggered_rules"]


def test_v78_critic_d5_l2_bler_nack_guard_and_single_coupled_l1_l2_topology() -> None:
    # 1) Inverted BLER=100% vs HARQ NACK=0% with N=50 triggers INV-2_L2_HARQ_POLARITY
    bad_art = {
        "artifact_id": "a_l2",
        "tool_name": "drilldown_and_sql",
        "evidence_type": "sql_exploration",
        "summary_dict": {"sql_rows": [{"n": 50, "bler_pct": 100.0, "harq_nack_pct": 0.0}]},
    }
    res_bad = evaluate_layer_a_gate(_critic_base_state(artifacts=[bad_art]))
    assert "INV-2_L2_HARQ_POLARITY" in res_bad["triggered_rules"]

    # Consistent BLER=12% vs HARQ NACK=13% passes
    good_art = {
        "artifact_id": "a_l2_ok",
        "tool_name": "drilldown_and_sql",
        "evidence_type": "sql_exploration",
        "summary_dict": {"sql_rows": [{"n": 50, "bler_pct": 12.0, "harq_nack_pct": 13.0}]},
    }
    res_ok = evaluate_layer_a_gate(_critic_base_state(artifacts=[good_art]))
    assert "INV-2_L2_HARQ_POLARITY" not in res_ok["triggered_rules"]

    # 2) SINGLE_COUPLED_L1_L2 NEVER triggers INV-3 role_arm='A' vs 'B' or INV-5 dual-arm lock
    st_coupled = _critic_base_state(
        mount_topology="SINGLE_COUPLED_L1_L2",
        has_ab_arms=False,
        mounted_sources=["l1_srs", "l2_537"],
        mounts=[
            {"dataset_id": "ds_l1", "role_arm": "SINGLE", "enabled": True},
            {"dataset_id": "ds_l2", "role_arm": "SINGLE", "enabled": True},
        ],
        artifacts=[
            {
                "artifact_id": "a_joint",
                "tool_name": "joint_ambr_analysis",
                "evidence_type": "joint_l1_l2_analysis",
                "summary_dict": {"op": "joint_l1_l2"},
            }
        ],
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.AB_EVALUATION.value,
            "summary_points": ["L1+L2 跨层关联分析完成。"],
            "premise_verdicts": [],
        },
    )
    res_coupled = evaluate_layer_a_gate(st_coupled)
    assert "INV-3" not in res_coupled["triggered_rules"]
    assert "INV-5" not in res_coupled["triggered_rules"]


# ---------------------------------------------------------------------------
# 4. window_decomposer & t0_comutation_scanner (DTX prefix, BOTH_REFUTED prefix, CE-06)
# ---------------------------------------------------------------------------


def test_v78_window_decomposer_and_t0_scanner_dual_arm_and_prefixes(tmp_path: Path) -> None:
    settings, rt = _make_runtime(tmp_path / "probes")
    headers = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst",
        "crnti", "resourceId", "usrRsrp", "srsUeNiDb", "preSinr", "resourceDtxStatus",
        "bwpId", "freqUserRbNum", "srsSpfSwitch",
    ]
    # Single-arm partial resource DTX split (rid 0,1 intact; rid 2,3 DTX-driven drop -> BOTH_REFUTED!)
    rows_single: list[dict[str, Any]] = []
    for sec in range(20):
        t_s = f"01:00:{sec:02d}"
        is_anom = sec >= 10
        for rid in range(4):
            dtx = 1 if (is_anom and rid in (2, 3)) else 0
            rsrp = -120.0 if dtx else -82.0
            rows_single.append(
                {
                    "uwDate": "2026/05/26", "uwTime": t_s, "frmNum": sec * 10 + rid, "subFrmNum": 0, "slotId": 0,
                    "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "resourceId": rid,
                    "usrRsrp": rsrp, "srsUeNiDb": -115.0, "preSinr": 12.0 if not dtx else -5.0,
                    "resourceDtxStatus": dtx, "bwpId": 1, "freqUserRbNum": 64, "srsSpfSwitch": 1,
                }
            )
    csv_single = tmp_path / "single_dtx.csv"
    _write_csv(csv_single, headers, rows_single)
    ds_single, _ = ingest_dataset([str(csv_single)], settings=settings, db=rt.db, display_name="single_dtx")
    m_single = [SessionDatasetMount(session_id="s1", dataset_id=ds_single.dataset_id, role_arm="SINGLE", enabled=True)]

    # Check window_decomposer prepends DTX & INV-PHY-1 at front of brief_highlights
    anc_params = {"view": "v_l1_srs_valid", "metric_col": "usrRsrp"}
    art_dec = exec_decompose_window_contrast(
        rt,
        dataset_ids=[ds_single.dataset_id],
        params=anc_params,
        mounts=m_single,
        scope=None,
        qfp="qfp_dec",
        digest="dig_dec",
        t0=0.0,
    )
    assert art_dec.brief_highlights.startswith("[DTX先验]")
    assert "[INV-PHY-1]" in art_dec.brief_highlights[:180]
    assert art_dec.summary_dict["dtx_driven_resource_ids"] == [2, 3]
    assert "l1.res2.dtx_cnt" in art_dec.claimable_metrics

    # Check t0_comutation_scanner prepends [MANDATORY BOTH_REFUTED] at very start of brief_highlights
    art_scan = exec_scan_t0_switches_and_comutations(
        rt,
        dataset_ids=[ds_single.dataset_id],
        params={"anchor": art_dec.summary_dict["anchor"]},
        mounts=m_single,
        scope=None,
        qfp="qfp_scan",
        digest="dig_scan",
        t0=0.0,
    )
    assert art_scan.summary_dict["physics_audit"]["both_refuted"] is True
    assert art_scan.brief_highlights.startswith("[MANDATORY BOTH_REFUTED]")

    # CE-06: Dual-arm A/B interleaved timestamps with constant per-arm configs (bwpId 1 vs 2, freqUserRbNum 16 vs 128)
    rows_a: list[dict[str, Any]] = []
    rows_b: list[dict[str, Any]] = []
    for sec in range(20):
        t_s = f"02:00:{sec:02d}"
        rows_a.append(
            {
                "uwDate": "2026/05/26", "uwTime": t_s, "frmNum": sec * 10, "subFrmNum": 0, "slotId": 0,
                "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 2001, "resourceId": 0,
                "usrRsrp": -82.0 if sec < 10 else -95.0, "srsUeNiDb": -115.0, "preSinr": 12.0,
                "resourceDtxStatus": 0, "bwpId": 1, "freqUserRbNum": 16, "srsSpfSwitch": 1,
            }
        )
        rows_b.append(
            {
                "uwDate": "2026/05/26", "uwTime": t_s, "frmNum": sec * 10 + 1, "subFrmNum": 0, "slotId": 0,
                "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 2001, "resourceId": 0,
                "usrRsrp": -82.0 if sec < 10 else -95.0, "srsUeNiDb": -115.0, "preSinr": 12.0,
                "resourceDtxStatus": 0, "bwpId": 2, "freqUserRbNum": 128, "srsSpfSwitch": 1,
            }
        )
    csv_a = tmp_path / "arm_a.csv"
    csv_b = tmp_path / "arm_b.csv"
    _write_csv(csv_a, headers, rows_a)
    _write_csv(csv_b, headers, rows_b)
    ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, display_name="arm_a")
    ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, display_name="arm_b")
    m_ab = [
        SessionDatasetMount(session_id="s_ab", dataset_id=ds_a.dataset_id, role_arm="A", enabled=True),
        SessionDatasetMount(session_id="s_ab", dataset_id=ds_b.dataset_id, role_arm="B", enabled=True),
    ]
    art_ab = exec_scan_t0_switches_and_comutations(
        rt,
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "usrRsrp"},
        mounts=m_ab,
        scope=None,
        qfp="qfp_ab",
        digest="dig_ab",
        t0=0.0,
    )
    # Zero bogus inter-arm flips!
    assert art_ab.summary_dict["active_switch_flips_total"] == 0
    cfgs = {c["column"]: c for c in art_ab.summary_dict["changed_static_configs"]}
    assert cfgs["bwpId"]["transition"] == "1->2"
    assert cfgs["freqUserRbNum"]["transition"] == "16->128"
    assert art_ab.claimable_metrics["switches.config.bwpId.before"].value == 1
    assert art_ab.claimable_metrics["switches.config.bwpId.after"].value == 2
    assert art_ab.claimable_metrics["switches.config.freqUserRbNum.before"].value == 16
    assert art_ab.claimable_metrics["switches.config.freqUserRbNum.after"].value == 128


# ---------------------------------------------------------------------------
# 5. drilldown_and_sql + sql_ast_helpers: WHERE AST whitelist, coaxial deltas, epoch redaction
# ---------------------------------------------------------------------------


def test_v78_sql_ast_where_whitelist_coaxial_deltas_and_epoch_redaction(tmp_path: Path) -> None:
    # 1) AST WHERE entity literal extraction (positive =, IN, BETWEEN; ignores != / NOT IN)
    wl_where = extract_where_entity_literals_from_sql(
        "SELECT AVG(srsUeNiDb) FROM v_l1_srs_valid "
        "WHERE symIdx = 10 AND resourceId IN (2, 3) AND bwpId = 1 AND ktcIdx = 0 "
        "AND crnti BETWEEN 1001 AND 1002 AND cell_key = '101_1' AND symIdx != 7 AND resourceId NOT IN (9)"
    )
    assert 10 in wl_where["symIdx"] and 7 not in wl_where["symIdx"]
    assert wl_where["resourceId"] == [2, 3] and 9 not in wl_where["resourceId"]
    assert 1 in wl_where["bwpId"]
    assert 0 in wl_where["ktcIdx"]
    assert 1001 in wl_where["crnti"] and 1002 in wl_where["crnti"]
    assert "101_1" in wl_where["cell_key"] and "101" in wl_where["cell_key"]

    # 2) Broadened wall-time whitelist detection (min_wall/max_wall/min_time/max_time/t_start/t_end)
    wl_rows = extract_queried_entity_whitelist(
        [{"cell_key": "106_1", "min_wall": "02:00:25", "max_wall": "02:00:29", "t_start": "02:00:25", "t_end": "02:00:29"}]
    )
    assert "02:00:25" in wl_rows["wall_time_hms"] and "02:00:29" in wl_rows["wall_time_hms"]

    # 3) Coaxial single-axis auto-deltas (BT-08): 2 arms x 4 symIdx -> ZERO cross-arm cross-symIdx Cartesian junk!
    rows_bt08 = [
        {"role_arm": "A", "symIdx": 10, "srsUeNiDb": -110.0},
        {"role_arm": "B", "symIdx": 10, "srsUeNiDb": -113.0148},
        {"role_arm": "A", "symIdx": 11, "srsUeNiDb": -111.0},
        {"role_arm": "B", "symIdx": 11, "srsUeNiDb": -112.5},
        {"role_arm": "A", "symIdx": 12, "srsUeNiDb": -112.0},
        {"role_arm": "B", "symIdx": 12, "srsUeNiDb": -113.0},
        {"role_arm": "A", "symIdx": 13, "srsUeNiDb": -113.0},
        {"role_arm": "B", "symIdx": 13, "srsUeNiDb": -114.0},
    ]
    deltas = build_small_group_auto_deltas(rows_bt08)
    # 4 cross-arm same-symIdx + 2 * C(4,2)=12 same-arm cross-symIdx = 16 (NOT C(8,2)=28!)
    assert len(deltas) == 16
    # Cross-arm same-symIdx pairs come FIRST and include exact -3.0148
    cross_arm_deltas = deltas[:4]
    assert any(d["signed_delta"] == -3.0148 and "符号10" in d["group_a"] and "符号10" in d["group_b"] for d in cross_arm_deltas)
    # Verify zero cross-arm cross-symIdx pairs exist
    for d in deltas:
        ga, gb = d["group_a"], d["group_b"]
        arm_diff = ("A" in ga and "B" in gb) or ("B" in ga and "A" in gb)
        sym_a = re.search(r"符号(\d+)", ga)
        sym_b = re.search(r"符号(\d+)", gb)
        if arm_diff and sym_a and sym_b:
            assert sym_a.group(1) == sym_b.group(1), f"Bogus cross-arm cross-symIdx pair: {d}"

    # 4) End-to-end run_safe_sql_tool: WHERE symIdx=10 merged into whitelist + ts_epoch_ms redacted (CE-05)
    assert not re.search(r"\b1[5-9]\d{11}\b", redact_epoch_ms_in_text("WHERE(ts_epoch_ms >= 1791682434000 AND ts_epoch_ms <= 1791682464000)"))
    settings, rt = _make_runtime(tmp_path / "sql_e2e")
    csv_p = tmp_path / "sql_e2e.csv"
    _write_csv(
        csv_p,
        ["uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "logicCellId", "l2PhyCellInst", "crnti", "srsUeNiDb"],
        [
            {"uwDate": "2026/05/26", "uwTime": "01:00:00", "frmNum": 1, "subFrmNum": 0, "slotId": 0, "ueSymPos": 10, "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "srsUeNiDb": -110.0},
            {"uwDate": "2026/05/26", "uwTime": "01:00:01", "frmNum": 2, "subFrmNum": 0, "slotId": 0, "ueSymPos": 10, "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "srsUeNiDb": -112.0},
        ],
    )
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="sql_e2e")
    art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT rf_dbm_mean(srsUeNiDb) AS ni_mean, COUNT(*) AS n FROM v_l1_srs_valid WHERE ueSymPos = 10 AND ts_epoch_ms >= 1700000000000 AND ts_epoch_ms <= 1900000000000",
        purpose="check symIdx=10 in epoch range 1791682434000",
    )
    assert art.row_count == 1
    assert 10 in art.summary_dict["queried_entity_whitelist"].get("symIdx", [])
    assert not re.search(r"\b1[5-9]\d{11}\b", art.brief_highlights)
    assert not re.search(r"\b1[5-9]\d{11}\b", art.summary_dict["sql_scope"]["scope_tag"])
    for cm in art.claimable_metrics.values():
        assert not re.search(r"\b1[5-9]\d{11}\b", cm.label)
        assert not re.search(r"\b1[5-9]\d{11}\b", str(getattr(cm, "notes", "") or ""))
