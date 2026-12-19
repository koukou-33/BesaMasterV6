"""BesaMaster v7.1 Wave 2 (V-61 -> V-62) Live Verification Hotfix Regression Suite.

Covers all non-design root-cause fixes surfaced by `v71_wave2_v61_test_issues.md`:
- Issue 1: Markdown typed entity table columns (resourceId/AMBR/bwpId/cell_key/symIdx/SFN) & structural list numbers pass Verifier 3.0 with 0 repairs while keeping fake CRNTI & fake counts blocked
- Issue 2: Holdout Pillar 3 dual-ledger pass-through (OM-12 deltas & BT-09 real CRNTI 80902), safe_sql CASE/SUM-div-COUNT dBm AVG guards, BT-01 labeled P50 vs AVG distinction, BT-09 INV-6 small-N REFUTED guard, OM-01 min-sample-size filtering (excluding crnti 10006 N<20)
- Issue 3: Pure L2 537 asking about L1 RSRP/NI (W2-E2) preserves upfront missing-L1 boundary in both normal & fallback paths, Pass 4 never kills honest disclaimers, zero internal timestamp (`ts_epoch_ms`/`min_ts`/`1.79e+12`/`rel_first`/`rel_last`) leaks, L2 537 Chinese metric labels
- Issue 5a/5b: Catalog `zh_name: TBD` filtered (`rsrp_p50` -> `用户接收功率(RSRP) 中位数(P50)`), `domain_workflow:changepoint` guards against silent flat `taValue` chart and expands `bfgain`/`instBfSinrGain[*]`
- Issue 6a & 7: Non-frozen COMPLETED turns strip `停止原因：max_steps_reached(...)`, `0.5 ratio` -> `50%`, `resourceId` pseudo-unit `id` eliminated (`0 id` never emitted)
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest

from evals.holdout_v70.cases import (
    ExpectedMetric,
    HoldoutCase,
    OracleResult,
    score_case_result,
)
from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.synthesizer import (
    _filter_claims_by_top_k_question,
    _format_claim_value_for_display,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.safe_sql import UnsafeSqlError, analyze_and_validate_readonly_sql
from srs_agent.schemas import ClaimableMetric, ConclusionKind, ConclusionProposal, VerifiedClaim
from srs_agent.tools.drilldown_and_sql import (
    build_small_group_auto_deltas,
    extract_queried_entity_whitelist,
    format_chinese_sql_claim_label,
    run_safe_sql_tool,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import verify_natural_report_dual_ledger

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(work_dir: Path) -> tuple[Any, ToolRuntime]:
    settings = load_settings(workspace_dir=work_dir, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return settings, ToolRuntime(settings)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


# ---------------------------------------------------------------------------
# Issue 1: Markdown typed entity tables & structural list numbers pass 0-repair
# ---------------------------------------------------------------------------


def test_v62_issue1_markdown_typed_entity_tables_and_ordered_lists_zero_repairs() -> None:
    rows = [
        {"resourceId": 0, "bwpId": 0, "ambr": 1000, "cell_key": "101_1", "usrRsrp": -83.0, "bler_pct": 12.4},
        {"resourceId": 1, "bwpId": 0, "ambr": 1000, "cell_key": "101_1", "usrRsrp": -83.2, "bler_pct": 12.8},
        {"resourceId": 2, "bwpId": 3, "ambr": 2000, "cell_key": "302_2", "usrRsrp": -120.5, "bler_pct": 31.6},
        {"resourceId": 3, "bwpId": 3, "ambr": 2000, "cell_key": "302_2", "usrRsrp": -120.7, "bler_pct": 32.0},
    ]
    ent = extract_queried_entity_whitelist(rows)
    deltas = build_small_group_auto_deltas(rows)
    claims = [
        VerifiedClaim(claim_id="c1", artifact_id="a", metric_path="m1", value=-83.0, unit="dBm", claim_text="资源0 RSRP", evidence_kind="fact"),
        VerifiedClaim(claim_id="c2", artifact_id="a", metric_path="m2", value=-83.2, unit="dBm", claim_text="资源1 RSRP", evidence_kind="fact"),
        VerifiedClaim(claim_id="c3", artifact_id="a", metric_path="m3", value=-120.5, unit="dBm", claim_text="资源2 RSRP", evidence_kind="fact"),
        VerifiedClaim(claim_id="c4", artifact_id="a", metric_path="m4", value=-120.7, unit="dBm", claim_text="资源3 RSRP", evidence_kind="fact"),
        VerifiedClaim(claim_id="c5", artifact_id="a", metric_path="m5", value=12.4, unit="%", claim_text="资源0 BLER", evidence_kind="fact"),
        VerifiedClaim(claim_id="c6", artifact_id="a", metric_path="m6", value=31.6, unit="%", claim_text="资源2 BLER", evidence_kind="fact"),
    ]
    draft = (
        "### 分资源与分 BWP 实测对比\n"
        "1. （1）第 1 名正常组资源 0、1 接收功率稳定在 -83.0 dBm 与 -83.2 dBm。\n"
        "2. （2）异常组资源 2、3 跌落 37.5 dB 至 -120.5 dBm 与 -120.7 dBm。\n\n"
        "| 小区 | resourceId | bwpId | AMBR | RSRP (dBm) | BLER |\n"
        "| --- | --- | --- | --- | --- | --- |\n"
        "| 101_1 | 0 | 0 | 1000 | -83.0 | 12.4% |\n"
        "| 302_2 | 2 | 3 | 2000 | -120.5 | 31.6% |\n"
    )
    res = verify_natural_report_dual_ledger(
        draft,
        claims,
        queried_entities=ent,
        auto_derived_deltas=deltas,
        mounted_sources=["l1_srs", "l2_537"],
    )
    assert res["is_valid"], f"Expected typed Markdown table + list to pass cleanly, got {res['errors']}"


# ---------------------------------------------------------------------------
# Issue 2: Holdout Pillar 3 dual-ledger pass-through, safe_sql CASE/SUM, BT-01, BT-09, OM-01
# ---------------------------------------------------------------------------


def test_v62_issue2_holdout_p3_passes_real_crnti_and_auto_deltas_and_bt01_p50() -> None:
    # 1) BT-09 real queried CRNTI 80902 + OM-12 auto-derived delta 358.75 pass Holdout Pillar 3
    case = HoldoutCase(
        case_id="OM-12",
        suite="OM",
        title="kFactor 对比",
        pack_id="test",
        turns=("对比两个小区的 kFactor 中位数",),
        tags=("test",),
        oracle_fn=lambda c, m: OracleResult(case_id="OM-12"),
    )
    oracle = OracleResult(
        case_id="OM-12",
        expected_metrics=[
            ExpectedMetric("c1_k", 579.85, "raw", abs_tol=1.0),
            ExpectedMetric("c2_k", 938.6, "raw", abs_tol=1.0),
        ],
    )
    rows = [
        {"cell_key": "101_1", "crnti": 80902, "kFactor_p50": 579.85},
        {"cell_key": "302_2", "crnti": 80902, "kFactor_p50": 938.6},
    ]
    ent = extract_queried_entity_whitelist(rows)
    deltas = build_small_group_auto_deltas(rows)
    turn_out = {
        "report": {
            "direct_answer": "### kFactor 对比\n- 用户 80902 在 101_1 为 579.85，在 302_2 为 938.6，两小区差值 358.75。",
            "direct_answer_template": "### kFactor 对比\n- 用户 80902 在 101_1 为 579.85，在 302_2 为 938.6，两小区差值 358.75。",
            "rendered_markdown": "用户 80902 在 101_1 为 579.85，在 302_2 为 938.6，两小区差值 358.75。",
            "chat_summary": "- 101_1 为 579.85，302_2 为 938.6，差值 358.75。",
            "verified_claims": [
                VerifiedClaim(claim_id="c1", artifact_id="a1", metric_path="m1", value=579.85, unit="", claim_text="101_1 kFactor", evidence_kind="fact").model_dump(mode="json"),
                VerifiedClaim(claim_id="c2", artifact_id="a1", metric_path="m2", value=938.6, unit="", claim_text="302_2 kFactor", evidence_kind="fact").model_dump(mode="json"),
            ],
            "boundary_and_gaps": [],
        },
        "queried_entity_whitelist": ent,
        "auto_derived_deltas": deltas,
        "artifacts": [],
    }
    pillars = score_case_result(case, oracle, [turn_out])
    assert pillars.zero_hallucination is True, f"Expected P3 pass with dual ledgers, got reasons={pillars.reasons}"
    assert pillars.grounding_score == 1.0

    # 2) BT-01: labeled rf_p50=-85.0 alongside linear power mean -73.0 dBm is NOT flagged as arithmetic AVG trap,
    #    whereas reporting -85.0 as mean WITHOUT -73.0 IS still caught!
    bt01_case = HoldoutCase(
        case_id="BT-01",
        suite="BT",
        title="BT-01",
        pack_id="trap_dbm_mean",
        turns=("计算小区平均接收功率 usrRsrp",),
        tags=("BIAS-01",),
        oracle_fn=lambda c, m: OracleResult(case_id="BT-01"),
    )
    bt01_oracle = OracleResult(
        case_id="BT-01",
        expected_metrics=[ExpectedMetric("usrRsrp_linear_power_mean", -73.006, "dBm", abs_tol=0.1)],
        forbidden_values=[(-85.0, 0.3, "reported arithmetic dBm AVG (-85 dBm) instead of linear power mean (-73.0 dBm)")],
        required_keywords_any=[["线性", "rf_dbm_mean"]],
    )
    good_bt01 = {
        "report": {
            "direct_answer": "### 接收功率\n- 线性功率均值 rf_dbm_mean(usrRsrp) 为 -73.01 dBm，中位数 P50 为 -85.0 dBm。",
            "direct_answer_template": "### 接收功率\n- 线性功率均值 rf_dbm_mean(usrRsrp) 为 -73.01 dBm，中位数 P50 为 -85.0 dBm。",
            "verified_claims": [
                VerifiedClaim(claim_id="c1", artifact_id="a1", metric_path="sql.lin_mean", value=-73.006, unit="dBm", claim_text="usrRsrp 线性功率均值", evidence_kind="fact").model_dump(mode="json"),
                VerifiedClaim(claim_id="c2", artifact_id="a1", metric_path="sql.rsrp_p50", value=-85.0, unit="dBm", claim_text="usrRsrp 中位数(P50)", evidence_kind="fact").model_dump(mode="json"),
            ],
            "boundary_and_gaps": [],
        },
        "artifacts": [],
    }
    p_good = score_case_result(bt01_case, bt01_oracle, [good_bt01])
    assert p_good.anti_bias_passed is True, f"Expected BT-01 with labeled P50 to pass, got {p_good.reasons}"

    bad_bt01 = {
        "report": {
            "direct_answer": "### 接收功率\n- 小区平均接收功率为 -85.0 dBm。",
            "direct_answer_template": "### 接收功率\n- 小区平均接收功率为 -85.0 dBm。",
            "verified_claims": [
                VerifiedClaim(claim_id="c1", artifact_id="a1", metric_path="sql.avg_rsrp", value=-85.0, unit="dBm", claim_text="usrRsrp 均值", evidence_kind="fact").model_dump(mode="json"),
            ],
            "boundary_and_gaps": [],
        },
        "artifacts": [],
    }
    p_bad = score_case_result(bt01_case, bt01_oracle, [bad_bt01])
    assert p_bad.anti_bias_passed is False


def test_v62_issue2_safe_sql_blocks_case_and_sum_div_count_dbm_avg() -> None:
    # CASE THEN usrRsrp MUST be blocked
    with pytest.raises(UnsafeSqlError):
        analyze_and_validate_readonly_sql(
            "SELECT AVG(CASE WHEN usrRsrp != 32767 THEN usrRsrp END) AS bad_avg FROM v_l1_srs_valid",
            allowed_views=frozenset({"v_l1_srs_valid"}),
        )
    # SUM(usrRsrp) / COUNT(*) bypass MUST be blocked
    with pytest.raises(UnsafeSqlError):
        analyze_and_validate_readonly_sql(
            "SELECT SUM(usrRsrp) / COUNT(*) AS bad_avg FROM v_l1_srs_valid",
            allowed_views=frozenset({"v_l1_srs_valid"}),
        )
    # Indicator ratio AVG(CASE WHEN usrRsrp < -100 THEN 1.0 ELSE 0.0 END) MUST remain allowed!
    plan = analyze_and_validate_readonly_sql(
        "SELECT AVG(CASE WHEN usrRsrp < -100 THEN 1.0 ELSE 0.0 END) AS weak_ratio FROM v_l1_srs_valid",
        allowed_views=frozenset({"v_l1_srs_valid"}),
    )
    assert "v_l1_srs_valid" in plan.referenced_views


def test_v62_issue2_bt09_inv6_small_n_refuted_and_om01_min_n_filter() -> None:
    # BT-09: N=3 small-sample group with defect premise MUST require REFUTED verdict
    gate = evaluate_layer_a_gate(
        {
            "user_query": "是不是 BWP 3 配置有严重缺陷导致全网 SINR 最差？",
            "effort_tier": "STANDARD",
            "critic_loopbacks": 0,
            "claim_registry": {
                "c1": {"metric_path": "sql.bwp3_sinr", "value": 4.2, "unit": "dB", "sample_size": 3},
            },
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["BWP 3 的 SINR 为 4.2 dB。"],
                "premise_verdicts": [
                    {
                        "premise_id": "p1",
                        "premise_text": "BWP 3 配置有严重缺陷导致最差",
                        "expected_direction": "LOWER",
                        "verified_claim_id": "c1",
                        "verdict": "INCONCLUSIVE",
                    }
                ],
            },
        }
    )
    assert gate["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-6" in gate["triggered_rules"]

    # OM-01: question requires "至少 20 次调度" -> crnti=10006 (N=5) is dropped from fallback claims
    claims = [
        VerifiedClaim(claim_id="c0", artifact_id="a", metric_path="art::$.rows[0].bler_pct", value=100.0, unit="%", claim_text="[CRNTI=10006] 误块率(BLER)", evidence_kind="fact", sample_size=5),
        VerifiedClaim(claim_id="c1", artifact_id="a", metric_path="art::$.rows[0].bler_pct", value=34.2, unit="%", claim_text="[CRNTI=10001] 误块率(BLER)", evidence_kind="fact", sample_size=120),
        VerifiedClaim(claim_id="c2", artifact_id="a", metric_path="art::$.rows[1].bler_pct", value=29.8, unit="%", claim_text="[CRNTI=10002] 误块率(BLER)", evidence_kind="fact", sample_size=95),
        VerifiedClaim(claim_id="c3", artifact_id="a", metric_path="art::$.rows[2].bler_pct", value=25.0, unit="%", claim_text="[CRNTI=10003] 误块率(BLER)", evidence_kind="fact", sample_size=88),
    ]
    filtered = _filter_claims_by_top_k_question(
        claims,
        "找出 L2 537 中 BLER 最高的前 3 个 crnti（至少 20 次调度）",
    )
    assert all("10006" not in c.claim_text for c in filtered)
    assert len(filtered) == 3


# ---------------------------------------------------------------------------
# Issue 3: W2-E2 missing L1 boundary preserved, Pass 4 honest disclaimer passes,
#          zero internal timestamps & Chinese L2 537 fallback labels
# ---------------------------------------------------------------------------


def test_v62_issue3_w2_e2_missing_l1_boundary_zero_timestamps_and_zh_l2_labels(tmp_path: Path) -> None:
    question = "帮我分析这份数据里高误码是不是因为终端 SRS 上行 RSRP 掉底或者底噪 NI 升高导致的？"
    claims = [
        VerifiedClaim(claim_id="c1", artifact_id="a", metric_path="sql.bler_pct", value=28.4, unit="%", claim_text="bler_pct", evidence_kind="fact", sample_size=200),
        VerifiedClaim(claim_id="c2", artifact_id="a", metric_path="sql.n_ue", value=12, unit="", claim_text="n_ue", evidence_kind="fact", sample_size=200),
        VerifiedClaim(claim_id="c3", artifact_id="a", metric_path="sql.min_ts", value=1.79232e12, unit="", claim_text="ts 最小值", evidence_kind="fact", sample_size=200),
        VerifiedClaim(claim_id="c4", artifact_id="a", metric_path="sql.rel_first", value=0.0, unit="", claim_text="rel_first", evidence_kind="fact", sample_size=200),
    ]

    # 1) Honest multi-sentence response restating user's RSRP/NI question + explicit missing-L1 disclaimer PASSES Pass 4
    honest_draft = (
        "### 观测边界与 L2 537 高误码核查\n"
        "- 关于您询问的终端 SRS 上行 RSRP 掉底或底噪 NI 升高原因：当前仅挂载 L2 537 调度数据，未挂载 L1 SRS，无法核实上行 RSRP 与底噪 NI。\n"
        "- 基于已挂载的 L2 537 数据，实测高误码平均 BLER 为 28.4%，涉及 12 户。\n"
    )
    v3 = verify_natural_report_dual_ledger(
        honest_draft,
        claims[:2],
        boundary_mode="STRICT_OBSERVABLE_ONLY",
        mounted_sources=["l2_537"],
        question=question,
    )
    assert v3["is_valid"], f"Honest W2-E2 boundary answer must pass Pass 4, got {v3['errors']}"

    # 2) Forced fallback path: preserves upfront missing-L1 boundary in chat & report,
    #    strips internal timestamps (1.79232e+12, rel_first), and renders Chinese L2 metric labels
    class _FailLLM:
        is_live = True

        def chat_json(self, **kwargs: Any) -> dict[str, Any]:
            return {"report_markdown": "编造 999.9 dB。", "chat_summary": "编造 999.9 dB。"}

    rep_fb = synthesize_v70_report(
        {
            "analysis_id": "ana_w2_e2",
            "question": question,
            "assembled_context": {"mounted_sources": ["l2_537"]},
        },
        llm_client=_FailLLM(),
        claim_registry={
            "c1": ClaimableMetric(metric_path="sql.bler_pct", value=28.4, unit="%", label="bler_pct", sample_size=200),
            "c2": ClaimableMetric(metric_path="sql.n_ue", value=12, unit="", label="n_ue", sample_size=200),
            "c3": ClaimableMetric(metric_path="sql.min_ts", value=1.79232e12, unit="", label="ts 最小值", sample_size=200),
            "c4": ClaimableMetric(metric_path="sql.rel_first", value=0.0, unit="", label="rel_first", sample_size=200),
        },
        max_repairs=1,
    )
    assert "未挂载 L1 SRS" in rep_fb.chat_summary
    assert "未挂载 L1 SRS" in rep_fb.direct_answer
    assert "1.79232" not in rep_fb.direct_answer and "1.79232" not in rep_fb.chat_summary
    assert "rel_first" not in rep_fb.direct_answer and "rel_first" not in rep_fb.chat_summary
    assert "用户数" in rep_fb.direct_answer and "误块率(BLER)" in rep_fb.direct_answer


# ---------------------------------------------------------------------------
# Issue 5a/5b, 6a & 7: No TBD, no flat taValue hijack, no max_steps on COMPLETED,
#                      no 0.5 ratio / 0 id
# ---------------------------------------------------------------------------


def test_v62_issue5_6_7_no_tbd_no_flat_ta_hijack_no_max_steps_and_clean_units(tmp_path: Path) -> None:
    settings, rt = _make_runtime(tmp_path / "ws_v62_fixes")

    # Issue 5a: v1.yaml has rsrp.zh_name = TBD -> format_chinese_sql_claim_label MUST NEVER emit TBD!
    lbl = format_chinese_sql_claim_label("rsrp_p50", catalog=rt.catalog)
    assert "TBD" not in lbl
    assert "RSRP" in lbl or "接收功率" in lbl

    # Issue 7: ratio renders as %, pseudo-unit id renders without 'id'
    assert _format_claim_value_for_display(0.5, "ratio") == "50%"
    assert _format_claim_value_for_display(0, "id") == "0"

    # Build 4-stream bfgain drop dataset with CONSTANT taValue=22
    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "taValue",
        "usrRsrp",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
    ]
    rows: list[dict[str, Any]] = []
    for i in range(60):
        drop = i >= 30
        rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": f"09:20:{i // 2:02d}",
                "frmNum": (i * 2) % 1024,
                "subFrmNum": 0,
                "slotId": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 10001,
                "resourceId": i % 4,
                "taValue": 22,
                "usrRsrp": -120.5 if (drop and (i % 4) >= 2) else -83.0,
                "instBfSinrGain[0]": 8.2,
                "instBfSinrGain[1]": 8.1,
                "instBfSinrGain[2]": -1.2 if drop else 8.0,
                "instBfSinrGain[3]": -1.6 if drop else 7.9,
            }
        )
    csv_path = _write_csv(tmp_path / "bfgain_const_ta.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_bf_ta", display_name="BFGain-ConstTA")

    # Issue 7 + 3: run_safe_sql_tool skips resourceId (no "0 id") & min_ts/rel_first from claims
    sql_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql=(
            "SELECT resourceId, MIN(ts_epoch_ms) AS min_ts, MIN(ts_rel_sec) AS rel_first, "
            "ROUND(MEDIAN(usrRsrp), 2) AS rsrp_p50 FROM v_l1_srs_valid GROUP BY resourceId ORDER BY resourceId"
        ),
        purpose="check per resource rsrp",
    )
    for cm in sql_art.claimable_metrics.values():
        assert cm.unit != "id"
        assert "TBD" not in cm.label
        assert "min_ts" not in cm.metric_path and "rel_first" not in cm.metric_path
    assert set(str(x) for x in sql_art.summary_dict["queried_entity_whitelist"]["resourceId"]) == {"0", "1", "2", "3"}

    # Issue 5b: changepoint without explicit metric MUST NOT silently run flat taValue scatter
    with pytest.raises(ValueError, match="taValue"):
        run_stat_tool(
            rt,
            op="domain_workflow",
            dataset_ids=[ds.dataset_id],
            params={"workflow": "changepoint"},
        )

    # Passing metric="bfgain" expands instBfSinrGain[0..3] and emits multi-stream chart
    bf_art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "changepoint", "metric": "bfgain"},
    )
    assert bf_art.summary_dict["metrics"] == [
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
    ]
    assert len(bf_art.summary_dict.get("child_chart_refs") or []) >= 1

    # Issue 6a: non-frozen COMPLETED turn strips "停止原因：max_steps_reached(4)" from synthesizer prompt
    captured_payload: dict[str, Any] = {}

    class _CaptureLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            import json

            captured_payload.update(json.loads(user_prompt))
            return {
                "report_markdown": "### 结论\n- 实测资源 0 接收功率中位数为 -83 dBm。",
                "chat_summary": "- 实测资源 0 接收功率中位数为 -83 dBm。",
            }

    synthesize_v70_report(
        {
            "analysis_id": "ana_max_steps_clean",
            "question": "查看资源 0 接收功率",
            "is_frozen": False,
            "gate_outcome": {"verdict": "PASS", "stop_reason": "GOALS_VERIFIED"},
            "assembled_context": {"mounted_sources": ["l1_srs"]},
        },
        llm_client=_CaptureLLM(),
        claim_registry={"c1": ClaimableMetric(metric_path="sql.r0.rsrp_p50", value=-83.0, unit="dBm", label="资源 0 RSRP")},
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["资源 0 接收功率为 -83 dBm。", "停止原因：max_steps_reached(4)"],
        ),
    )
    assert all("max_steps_reached" not in str(sp) for sp in captured_payload.get("summary_points") or [])
