"""V-64 Wave 3 live-verification hotfix regression tests (covering all 8 issues from v71_wave3_v63_test_issues.md)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.harness_nodes import _build_compact_v70_tool_payload
from srs_agent.agent.investigator import build_static_system_prompt, build_turn_user_context
from srs_agent.agent.synthesizer import (
    _build_v70_synth_prompts,
    _format_claim_value_for_display,
    build_anti_sycophancy_banners,
    synthesize_v70_report,
)
from srs_agent.schemas import (
    ClaimableMetric,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    PremiseVerdict,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.causal_probes import _build_probe_entity_whitelist
from srs_agent.tools.drilldown_and_sql import is_internal_time_align_col
from srs_agent.tools.render_chart import run_emit_chart
from srs_agent.verifier import verify_natural_report_dual_ledger


def _vc(
    claim_id: str,
    claim_text: str,
    value: float | int,
    unit: str = "",
    metric_path: str = "sql.m",
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=claim_id,
        artifact_id="art_v64",
        metric_path=metric_path,
        claim_text=claim_text,
        value=value,
        unit=unit,
        evidence_kind="fact",
    )


# ---------------------------------------------------------------------------
# Issue 1 & 5: Fast-path tool priority & static byte-lock
# ---------------------------------------------------------------------------


def test_v64_static_system_prompt_fast_path_and_byte_lock() -> None:
    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert "joint_l1_l2" in p1
    assert "15 cross-layer charts" in p1
    assert "anchor_anomaly_window" in p1
    assert "decompose_window_contrast" in p1
    assert "scan_t0_switches_and_comutations" in p1
    assert "HAVING COUNT(*) >= K" in p1
    assert "facet_col='resourceId'" in p1

    uc = build_turn_user_context({"question": "测试问题", "effort_tier": "STANDARD"})
    assert "up to 8 max rounds" in uc
    assert "2-4 crisp rounds" in uc


# ---------------------------------------------------------------------------
# Issue 2: Verifier 3.0 false positives & Synthesizer rep=0 / >450-char trim / chat derivation
# ---------------------------------------------------------------------------


def test_v64_verifier_om16_standalone_crnti_and_structural_port_labels_while_blocking_counts() -> None:
    claims = [
        _vc("c1", "小区 RSRP 均值", -82.5, "dBm", "sql.usrRsrp_mean"),
        _vc("c2", "后 2 流增益差值", -12.3, "dB", "sql.bfgain_delta"),
    ]
    # Real queried CRNTI 41001 & 41002 + structural labels (4 端口, 前 2 流, 后 2 流, 端口 0~3) must pass
    res_ok = verify_natural_report_dual_ledger(
        "双用户（41001 与 41002）在 4 端口及端口 0~3 观测下，前 2 流正常而后 2 流下降了 12.3 dB，实测 RSRP 为 -82.5 dBm。",
        claims,
        queried_entities={"crnti": [41001, 41002]},
        question="分析双用户 4 端口差异",
    )
    assert res_ok["is_valid"], f"Unexpected diagnostics: {res_ok['diagnostics']}"

    # Fabricated CRNTI must still be blocked
    res_fake = verify_natural_report_dual_ledger(
        "异常用户 99887 实测 RSRP 为 -82.5 dBm。",
        claims,
        queried_entities={"crnti": [41001, 41002]},
        question="分析用户",
    )
    assert not res_fake["is_valid"]
    assert any(d["error_kind"] == "FABRICATED_ENTITY_ID" for d in res_fake["diagnostics"])

    # V3-NEG-07 count disguise ("翻转 3 次", "影响 3 个小区", "15 个用户") must remain 100% blocked
    res_cnt = verify_natural_report_dual_ledger(
        "开关共翻转 3 次，影响 3 个小区与 15 个用户，实测 RSRP 为 -82.5 dBm。",
        claims,
        queried_entities={"crnti": [41001, 41002]},
        question="分析开关",
    )
    assert not res_cnt["is_valid"]


def test_v64_verifier_no_cross_metric_polarity_false_positive_while_catching_true_reversal() -> None:
    claims = [
        _vc("c1", "preSinr 变化量", -2.0, "dB", "sql.presinr_delta"),
        _vc("c2", "preSinr 均值前", 10.0, "dB", "sql.presinr_before"),
        _vc("c3", "preSinr 均值后", 8.0, "dB", "sql.presinr_after"),
        _vc("c4", "底噪 NI 变化量", 2.0, "dB", "sql.ni_delta"),
        _vc("c5", "底噪 NI 前", -110.0, "dBm", "sql.ni_before"),
        _vc("c6", "底噪 NI 后", -108.0, "dBm", "sql.ni_after"),
    ]
    # preSinr truly dropped -2 dB while NI truly rose +2 dB — must NOT falsely trigger polarity reversal!
    ok = verify_natural_report_dual_ledger(
        "preSinr 由 10.0 dB 下降至 8.0 dB，同时底噪 NI 从 -110.0 dBm 上升至 -108.0 dBm。",
        claims,
        question="分析 SINR 与底噪变化",
    )
    assert ok["is_valid"], f"False positive polarity alarm: {ok['diagnostics']}"

    # True reversal on preSinr ("从 8.0 dB 上升至 10.0 dB" when delta=-2.0) MUST still be caught
    bad = verify_natural_report_dual_ledger(
        "preSinr 从 8.0 dB 上升至 10.0 dB。",
        [c for c in claims if "presinr" in c.metric_path],
        question="分析 SINR 变化",
    )
    assert not bad["is_valid"]
    assert any(d["error_kind"] == "DIRECTIONAL_POLARITY_REVERSAL" for d in bad["diagnostics"])


def test_v64_synth_retries_on_attempt0_none_trims_long_chat_and_derives_natural_chat() -> None:
    reg = {
        "c1": ClaimableMetric(
            metric_path="sql.rsrp_mean",
            value=-82.6,
            unit="dBm",
            label="101小区 RSRP 线性均值",
            provenance_kind="sandbox_sql",
            sample_size=120,
        ),
        "c2": ClaimableMetric(
            metric_path="sql.sinr_p50",
            value=14.5,
            unit="dB",
            label="101小区 preSinr 中位数",
            provenance_kind="sandbox_sql",
            sample_size=120,
        ),
    }

    # 1) Prompt payload should NOT duplicate evidence_ledger alongside claim_table
    _, payload = _build_v70_synth_prompts(
        question="检查 101 小区指标",
        claims=[_vc("c1", "101小区 RSRP 线性均值", -82.6, "dBm", "sql.rsrp_mean")],
        premise_verdicts=[],
        summary_points=["正常"],
        conclusion_kind="DESCRIPTIVE_OBSERVATION",
        boundaries=[],
        domain_facts=[],
        next_mining_leads=[],
    )
    assert "claim_table" in payload
    assert "evidence_ledger" not in payload

    # 2) Attempt 0 returns None -> retries compactly instead of rep=0 mechanical fallback;
    #    Attempt 1 returns valid report + valid >450-char chat_summary -> trimmed deterministically with 0 extra LLM calls!
    class _RetryThenLongChatLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> Any:
            self.calls += 1
            if self.calls == 1:
                return None  # simulate transient JSON hiccup
            long_bullet = "- 101小区实测 RSRP 线性均值为 -82.6 dBm，preSinr 中位数为 14.5 dB，当前信道质量整体保持在合理区间内，无显著功率跌落或强干扰抬升迹象。"
            return {
                "report_markdown": "### 诊断结论\n- 101小区实测 RSRP 线性均值为 -82.6 dBm，preSinr 中位数为 14.5 dB，整体平稳。",
                "chat_summary": "\n".join([long_bullet] * 8),  # > 500 chars, all numbers valid
            }

    llm = _RetryThenLongChatLLM()
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {"analysis_id": "a1", "question": "查看 101 小区指标"},
        llm_client=llm,
        claim_registry=reg,
        telemetry_out=tel,
    )
    assert llm.calls == 2
    assert rep.output_mode == "CONCLUSIVE"
    assert "**核心核验指标摘要**" not in rep.chat_summary
    assert len(rep.chat_summary) <= 450

    # 3) Missing chat_summary on valid report -> derived natural summary instead of raw metric list
    class _ReportOnlyLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": "### 核心结论\n- 101小区实测 RSRP 线性均值为 -82.6 dBm。\n- 同期 preSinr 中位数为 14.5 dB，链路稳定。",
                "chat_summary": "",
            }

    rep2 = synthesize_v70_report(
        {"analysis_id": "a2", "question": "查看 101 小区指标"},
        llm_client=_ReportOnlyLLM(),
        claim_registry=reg,
    )
    assert rep2.output_mode == "CONCLUSIVE"
    assert "**核心核验指标摘要**" not in rep2.chat_summary
    assert "-82.6 dBm" in rep2.chat_summary


# ---------------------------------------------------------------------------
# Issue 3: Probe CRNTI whitelist (OM-16), BT-09 count-claim small-N, BT-10 receipt strip
# ---------------------------------------------------------------------------


def test_v64_probe_whitelist_bt09_small_n_and_bt10_receipt_sanitization() -> None:
    anc = ContrastAnchor(
        anchor_id="anc_test",
        cell_keys=["101_1"],
        crntis=[41001, 41002],
        ambrs=["1000M"],
        ref_ts_ms=(1.0, 2.0),
        anom_ts_ms=(2.0, 3.0),
        changepoint_ts_ms=2.0,
        changepoint_wall_hms="09:20:16",
        changepoint_sfn_slot="SFN 151, Slot 2",
        ref_wall_range=("09:20:00", "09:20:15"),
        anom_wall_range=("09:20:16", "09:20:45"),
    )
    wl = _build_probe_entity_whitelist(anc, resource_ids=[0, 1, 2, 3], extra_crntis=[41003])
    assert wl["crnti"] == [41001, 41002, 41003]
    assert wl["resourceId"] == [0, 1, 2, 3]
    assert "09:20:16" in wl["wall_time_hms"]
    assert wl["frmNum"] == [151]

    # BT-09: sample_size=None on a count claim whose value is 3 MUST still trigger INV-6 small-N guard
    state_bt09 = {
        "user_query": "BWP 3 的预估 SINR 表现明显最差，说明 BWP 3 配置存在严重缺陷吗？",
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "artifacts": [
            {
                "artifact_id": "art_sql_bt09",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "row_count": 4,
                "summary_dict": {"sql": "SELECT bwpId, COUNT(*) AS sample_cnt FROM v_l1_srs_valid GROUP BY bwpId"},
            }
        ],
        "claim_registry": {
            "c_cnt": {
                "metric_path": "$.sql_rows[0].sample_cnt",
                "value": 3,
                "unit": "条",
                "label": "[BWP 3] 样本数",
                "sample_size": None,
            }
        },
        "conclusion_proposal": {
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["BWP 3 样本量仅 3 条"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "BWP 3 存在严重缺陷",
                    "expected_direction": "DOWN",
                    "verified_claim_id": "c_cnt",
                    "actual_numeric_value": 3,
                    "verdict": "INCONCLUSIVE",
                }
            ],
        },
    }
    outcome = evaluate_layer_a_gate(state_bt09)
    assert outcome["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "小样本" in str(outcome["feedback"])

    # BT-10: _build_compact_v70_tool_payload must strip excluded_coordinate_cols from LLM receipt
    art = ToolArtifact(
        artifact_id="art_cm1",
        tool_name="stat_tool",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="q1",
        semantic_fingerprint="s1",
        summary_json_path="",
        sha256="abc",
        row_count=100,
        brief_highlights="co_moving_causal_scan ok",
        summary_dict={
            "op": "co_moving_causal_scan",
            "excluded_coordinate_count": 3,
            "excluded_coordinate_cols": ["radio_slot", "record_id", "frmNum"],
            "co_moving_metrics": [{"column": "srsUeNiDb", "spearman_r": -0.82, "pearson_r": -0.79}],
        },
    )
    compact = _build_compact_v70_tool_payload(
        tool_name="run_stat_tool",
        op_label="co_moving_causal_scan",
        artifact=art,
        registered_claims={},
    )
    assert "excluded_coordinate_cols" not in compact["stat_summary"]
    assert compact["stat_summary"]["excluded_coordinate_count"] == 3


# ---------------------------------------------------------------------------
# Issue 4 (T5): emit_chart 4x4=16 overlapping legend dedup
# ---------------------------------------------------------------------------


def test_v64_emit_chart_dedups_16_overlapping_resource_x_port_legends() -> None:
    rows = []
    for t in range(12):
        for rid in range(4):
            rows.append(
                {
                    "wall_time_hms": f"09:20:{10 + t:02d}",
                    "resourceId": rid,
                    "portFreqRsrpUser[0]": -80.0 - t * 0.5,
                    "portFreqRsrpUser[1]": -81.0 - t * 0.5,
                    "portFreqRsrpUser[2]": -92.0 - t * 0.5,
                    "portFreqRsrpUser[3]": -93.0 - t * 0.5,
                }
            )

    class _DummyRT:
        catalog = None
        db = None
        artifacts_dir = None

    src_art = ToolArtifact(
        artifact_id="art_src_ports",
        tool_name="drilldown_and_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qf_p",
        semantic_fingerprint="sf_p",
        summary_json_path="",
        sha256="p123",
        row_count=len(rows),
        brief_highlights="ports rows",
        summary_dict={"rows": rows},
        sample_rows=rows[:20],
    )
    chart_art = run_emit_chart(
        _DummyRT(),  # type: ignore[arg-type]
        dataset_ids=["ds1"],
        chart_type="scatter",
        title="4 端口接收功率时序图",
        x_col="wall_time_hms",
        y_cols=["portFreqRsrpUser[0]", "portFreqRsrpUser[1]", "portFreqRsrpUser[2]", "portFreqRsrpUser[3]"],
        source_artifact_id="art_src_ports",
        facet_col="resourceId",
        prior_artifacts=[src_art],
    )
    # 4 ports kept cleanly instead of 4x4=16 overlapping series
    assert chart_art.summary_dict["series_count"] == 4
    assert chart_art.summary_dict["facet_col"] is None
    assert any("合并冗余分面" in lim for lim in chart_art.limitations)


# ---------------------------------------------------------------------------
# Issue 6: Anti-sycophancy banner dispersion & absolute baseline semantics
# ---------------------------------------------------------------------------


def test_v64_anti_sycophancy_banner_dispersion_and_baseline_semantics() -> None:
    # W3-B2: TA standard deviation is dispersion (>= 0) -> must NOT say "+16.5385 ... 未退化，反而上升"
    c_std = _vc("c_std", "TA 标准差", 16.5385, "Ts", "$.sql_rows[0].ta_std")
    pv_std = PremiseVerdict(
        premise_id="p_ta",
        premise_text="TA 一直很稳定",
        expected_direction="DOWN",
        verified_claim_id="c_std",
        actual_numeric_value=16.5385,
        verdict="REFUTED",
    )
    rep_b, _ = build_anti_sycophancy_banners([pv_std], {"c_std": c_std})
    assert "+16.5385" not in rep_b
    assert "并未退化，反而上升" not in rep_b
    assert "波动幅度较大" in rep_b

    # W3-F1 T2: single-arm baseline mean -> must NOT add "+" or claim "未退化，反而上升"
    c_base = _vc("c_base", "[A] se_byte_per_rb 均值", 25.76, "Byte/RB", "$.sql_rows[0].avg_se_byte_per_rb")
    pv_base = PremiseVerdict(
        premise_id="p_se",
        premise_text="B 组谱效严重退化",
        expected_direction="DOWN",
        verified_claim_id="c_base",
        actual_numeric_value=25.76,
        verdict="REFUTED",
    )
    rep_base, _ = build_anti_sycophancy_banners([pv_base], {"c_base": c_base})
    assert "+25.76" not in rep_base
    assert "并未退化，反而上升" not in rep_base


# ---------------------------------------------------------------------------
# Issue 7: Timestamp alias `e`, pseudo-unit `count`, resourceDtxStatus notes, bar_chart tab label
# ---------------------------------------------------------------------------


def test_v64_issue7_timestamp_unit_catalog_and_ui_tab_label() -> None:
    # 1) Epoch-ms in [1e12, 3e12] filtered regardless of SQL alias ('e', 's', 'v')
    assert is_internal_time_align_col("e", 1792290000000.0) is True
    assert is_internal_time_align_col("s", 1792290123456) is True
    assert is_internal_time_align_col("usrRsrp", -82.5) is False

    # 2) Pseudo-unit 'count' suppressed in display formatting
    assert _format_claim_value_for_display(32, "count") == "32"
    assert _format_claim_value_for_display(2, "COUNT") == "2"

    # 3) resourceDtxStatus has explicit 0=normal vs 1=DTX notes in l1_srs/v1.yaml
    root = Path(__file__).resolve().parents[1]
    cat = yaml.safe_load((root / "knowledge_assets" / "field_catalog" / "l1_srs" / "v1.yaml").read_text(encoding="utf-8"))
    dtx_meta = cat["fields"]["resourceDtxStatus"]
    assert "0=正常非DTX" in str(dtx_meta.get("notes") or "")
    assert "resourceDtxStatus = 1" in str(dtx_meta.get("notes") or "")

    # 4) Frontend index.html bar_chart label is title-aware, not hardcoded '原因拆解图'
    html = (root / "src" / "srs_agent" / "app" / "static" / "index.html").read_text(encoding="utf-8")
    assert 'if (et === "bar_chart") return "原因拆解图";' not in html
    assert '"对比柱状图"' in html
    assert '"柱状统计图"' in html
