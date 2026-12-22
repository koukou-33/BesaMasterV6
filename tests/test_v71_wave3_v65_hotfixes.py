"""BesaMaster v7.1 V-66 (V-65 live verification hotfixes) regression tests.

Covers all 5 issues reported in `v71_wave3_v65_test_issues.md`:
1. Critic Gate INV-2 Plan B (W3-G1 raw vs clean sentinel comparison without PARTIAL_BUDGET)
2. Holdout BT-01 full-chain bimodal median purification & OM-07 safe protocol cardinals + 2D stump scan
3. W3-F1 T1/T2 default `preSinr` confounder (Simpson reversal) + weak-field unfiltered L2 guard
4. W3-A2 SPF `off_breakdown` full condition labels & W3-C2 `emit_chart` regime step-change alerts
5. W3-E1/W3-E2 BLER `ratio`->`%` normalization, `ts_epoch_ms` leak blocking/redaction, and UI CSS isolation
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.synthesizer import (
    _filter_arithmetic_dbm_mean_claims,
    _format_claim_value_for_display,
    build_universal_deterministic_fallback_report,
    sanitize_next_mining_leads,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import SessionDatasetMount, VerifiedClaim
from srs_agent.tools.drilldown_and_sql import _infer_sql_column_unit
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import _build_regime_digest
from srs_agent.tools.stat_tools import _DEFAULT_CONFOUNDER_CANDIDATES, run_stat_tool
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


def _make_claim(
    cid: str,
    mpath: str,
    val: float,
    unit: str,
    label: str,
    *,
    digest: str = "",
    sample_size: int = 100,
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        artifact_id="art_v66",
        metric_path=mpath,
        value=val,
        unit=unit,
        claim_text=label,
        evidence_kind="fact",
        sql_or_op_digest=digest,
        sample_size=sample_size,
        provenance_kind="sandbox_sql",
    )


def test_v66_w3g1_inv2_honors_plan_b_raw_vs_clean_comparison() -> None:
    """W3-G1: explicit raw-vs-clean sentinel comparison passes INV-2; normal queries & bare dBm AVG stay blocked."""
    art_raw_vs_clean = {
        "artifact_id": "art_ta_cmp",
        "tool_name": "run_sql",
        "summary_dict": {
            "sql": (
                "SELECT AVG(taValue) AS raw_mean, "
                "AVG(taValue) FILTER (WHERE taValue NOT IN (65535, 32767)) AS clean_mean "
                "FROM v_l1_srs_raw"
            ),
            "rows": [{"raw_mean": 1666.15, "clean_mean": 28.49}],
        },
        "claimable_metrics": {
            "$.raw_mean": {"metric_path": "$.raw_mean", "value": 1666.15, "unit": "Ts", "label": "未清洗均值"},
            "$.clean_mean": {"metric_path": "$.clean_mean", "value": 28.49, "unit": "Ts", "label": "清洗后均值"},
        },
    }
    base_proposal = {
        "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
        "summary_points": ["未清洗原始均值 1666.15 Ts 受 65535 哨兵拉偏，清洗后净均值 28.49 Ts。"],
        "premise_verdicts": [],
    }

    res_plan_b = evaluate_layer_a_gate(
        {
            "user_query": "请对比未清洗原始记录和清洗后净均值，看看 TA 均值差多少？",
            "artifacts": [art_raw_vs_clean],
            "conclusion_proposal": base_proposal,
        }
    )
    assert res_plan_b["verdict"] == "PASS", res_plan_b

    res_regular = evaluate_layer_a_gate(
        {
            "user_query": "这份数据的平均 TA 是多少？",
            "artifacts": [art_raw_vs_clean],
            "conclusion_proposal": base_proposal,
        }
    )
    assert res_regular["verdict"] != "PASS"
    assert "INV-2" in res_regular["triggered_rules"]

    art_bad_dbm = {
        "artifact_id": "art_bad_dbm",
        "tool_name": "run_sql",
        "summary_dict": {
            "sql": "SELECT AVG(usrRsrp) AS raw_rsrp FROM v_l1_srs_raw",
            "rows": [{"raw_rsrp": -85.0}],
        },
        "claimable_metrics": {
            "$.raw_rsrp": {"metric_path": "$.raw_rsrp", "value": -85.0, "unit": "dBm", "label": "RSRP均值"},
        },
    }
    res_bad_dbm = evaluate_layer_a_gate(
        {
            "user_query": "对比未清洗和清洗后的 usrRsrp 差多少？",
            "artifacts": [art_bad_dbm],
            "conclusion_proposal": base_proposal,
        }
    )
    assert "INV-2" in res_bad_dbm["triggered_rules"]


def test_v66_bt01_full_chain_strips_unrequested_bimodal_median_from_final_report() -> None:
    """V-73: legitimate bimodal P50 (-85.0) is preserved alongside linear mean (-72.0),
    while arithmetic dBm AVG (-85.5) is stripped from FinalReport.verified_claims and summary_points."""
    sql_digest = "SELECT rf_dbm_mean(usrRsrp) AS avg_rsrp, rf_p50(usrRsrp) AS p50_rsrp FROM v_l1_srs_valid"
    bad_digest = "SELECT AVG(usrRsrp) AS arith_mean_rsrp FROM v_l1_srs_valid"
    c_lin = _make_claim("c1", "$.rows[0].avg_rsrp", -72.0, "dBm", "用户接收功率 线性均值", digest=sql_digest)
    c_med = _make_claim("c2", "$.rows[0].p50_rsrp", -85.0, "dBm", "用户接收功率 中位数", digest=sql_digest)
    c_arith = _make_claim("c3", "$.rows[0].arith_mean_rsrp", -85.5, "dBm", "用户接收功率 算术平均", digest=bad_digest)

    filtered, suppressed = _filter_arithmetic_dbm_mean_claims(
        [c_lin, c_med, c_arith], "这份数据的平均接收功率是多少？"
    )
    assert [c.claim_id for c in filtered] == ["c1", "c2"]
    assert suppressed == [("c3", -85.5)]

    kept_both, sup_empty = _filter_arithmetic_dbm_mean_claims(
        [c_lin, c_med], "这份数据的平均接收功率和中位数分别是多少？"
    )
    assert [c.claim_id for c in kept_both] == ["c1", "c2"]
    assert sup_empty == []

    # Verify valid bimodal P50 (-85.0) is preserved and NOT pushed into forbidden_tainted_values,
    # while bare arithmetic AVG(dBm) (-85.5) is blocked cleanly.
    v_p50_ok = verify_natural_report_dual_ledger(
        "用户线性平均接收功率为 -72 dBm，中位数(P50)为 -85 dBm。",
        [c_lin, c_med],
        question="这份数据的平均接收功率是多少？",
    )
    assert v_p50_ok["is_valid"], v_p50_ok["diagnostics"]

    report = synthesize_v70_report(
        {
            "analysis_id": "ana_dbm_guard",
            "user_query": "这份数据的平均接收功率是多少？",
        },
        claim_registry={
            "c1": c_lin.model_dump(mode="json"),
            "c2": c_med.model_dump(mode="json"),
            "c3": c_arith.model_dump(mode="json"),
        },
        conclusion_proposal={
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": [
                "用户线性平均接收功率为 -72 dBm，中位数为 -85 dBm。",
                "用户接收功率算术平均为 -85.5 dBm。",
            ],
        },
        llm_client=None,
    )
    claim_vals = [c.value for c in report.verified_claims]
    assert -72.0 in claim_vals
    assert -85.0 in claim_vals
    assert -85.5 not in claim_vals
    assert "-85.5" not in report.rendered_markdown


def test_v66_om07_verifier_safe_protocol_cardinals_and_anti_hallucination() -> None:
    """OM-07: '5 条件'/'5 项已知条件'/'4 流'/'4 端口' pass Verifier 3.0 while fabricated stats stay blocked."""
    c1 = _make_claim("c1", "$.off_pct", 15.0, "%", "残余未生效占比")
    ok_text = "SPF 在满足 c1~c5 共 5 项已知条件（5 条件全满足）时，仍有 15% 样本未生效；4 流和 4 端口观测完整。"
    res_ok = verify_natural_report_dual_ledger(ok_text, [c1], question="SPF 为何未生效")
    assert res_ok["is_valid"], res_ok["diagnostics"]

    bad_text = "共影响 5 个小区并翻转 3 次，涉及 15 个用户，功率下降 5 dB。"
    res_bad = verify_natural_report_dual_ledger(bad_text, [c1], question="SPF 为何未生效")
    assert not res_bad["is_valid"]
    assert any(d["error_kind"] == "UNVERIFIED_STAT_NUMBER" for d in res_bad["diagnostics"])


def test_v66_om07_decision_stump_scan_surfaces_freqUserRbNum_and_ktcIdx(tmp_path: Path) -> None:
    """OM-07: decision_stump_scan discovers joint `freqUserRbNum < 32 AND ktcIdx = 2` hidden rule."""
    settings, rt = _make_runtime(tmp_path / "ws_om07")
    rows: list[dict[str, Any]] = []
    for i in range(200):
        rb = 16 if (i % 4 == 0) else 64
        ktc = 2 if (i % 2 == 0) else 0
        is_off = (rb < 32) and (ktc == 2)
        rows.append(
            {
                "uwDate": "2026-10-18",
                "uwTime": f"09:10:{(i // 10):02d}",
                "frmNum": 100 + i,
                "slotIdx": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 20001,
                "resourceId": 0,
                "srsSpfSwitch": 1,
                "isAiranActInd": 1,
                "codeUsrSpfSw": 1,
                "spfFreqEnFlag": 1,
                "spfFreqCdtEnFlag": 1,
                "preSinr": 6.0,
                "spfPreSinrThd": 12.0,
                "codeUsrSpfFlag": 0 if is_off else 1,
                "freqUserRbNum": rb,
                "ktcIdx": ktc,
                "usrRsrp": -88.0 - (i % 5) * 0.1,
            }
        )
    csv_p = _write_csv(tmp_path / "om07_l1.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_om07", display_name="OM07_L1")
    art = run_stat_tool(
        rt,
        op="decision_stump_scan",
        dataset_ids=[ds.dataset_id],
        params={
            "view": "v_l1_srs_valid",
            "target_condition_sql": "codeUsrSpfFlag = 0",
        },
    )
    top_rules = art.summary_dict.get("top_rules") or []
    assert top_rules
    top0_expr = str(top_rules[0].get("joint_rule_expr") or top_rules[0].get("rule_expr") or "")
    assert "freqUserRbNum" in top0_expr, top_rules
    assert "ktcIdx" in top0_expr, top_rules


def test_v66_w3f1_auto_presinr_simpson_reversal_and_weak_field_l2_guard(tmp_path: Path) -> None:
    """W3-F1 T1 & T2: audit_confounders auto-selects preSinr & detects Simpson reversal; INV-3 guards weak-field L2."""
    assert "preSinr" in _DEFAULT_CONFOUNDER_CANDIDATES
    assert "spfPreSinr" in _DEFAULT_CONFOUNDER_CANDIDATES

    settings, rt = _make_runtime(tmp_path / "ws_f1")
    rows_a: list[dict[str, Any]] = []
    rows_b: list[dict[str, Any]] = []
    for i in range(100):
        strong = i < 80
        pre = 18.0 + (i % 5) * 0.2 if strong else 4.0 + (i % 5) * 0.2
        post = pre + 1.0
        rows_a.append(
            {
                "uwDate": "2026-10-18",
                "uwTime": f"09:00:{(i // 10):02d}",
                "frmNum": 100 + i,
                "slotIdx": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 30001,
                "resourceId": 0,
                "preSinr": pre,
                "postSinr": post,
                "usrRsrp": -85.0,
            }
        )
    for i in range(100):
        strong = i < 20
        pre = 18.0 + (i % 5) * 0.2 if strong else 4.0 + (i % 5) * 0.2
        post = pre + 3.8
        rows_b.append(
            {
                "uwDate": "2026-10-18",
                "uwTime": f"09:00:{(i // 10):02d}",
                "frmNum": 100 + i,
                "slotIdx": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 30001,
                "resourceId": 0,
                "preSinr": pre,
                "postSinr": post,
                "usrRsrp": -85.0,
            }
        )
    p_a = _write_csv(tmp_path / "a.csv", list(rows_a[0].keys()), rows_a)
    p_b = _write_csv(tmp_path / "b.csv", list(rows_b[0].keys()), rows_b)
    ds_a, _ = ingest_dataset([str(p_a)], settings=settings, db=rt.db, dataset_id="ds_arm_a", display_name="ArmA")
    ds_b, _ = ingest_dataset([str(p_b)], settings=settings, db=rt.db, dataset_id="ds_arm_b", display_name="ArmB")
    mounts = [
        SessionDatasetMount(session_id="sess_f1", dataset_id=ds_a.dataset_id, alias_label="ArmA", role_arm="A", enabled=True),
        SessionDatasetMount(session_id="sess_f1", dataset_id=ds_b.dataset_id, alias_label="ArmB", role_arm="B", enabled=True),
    ]
    art_cf = run_stat_tool(
        rt,
        op="audit_confounders",
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        mounts=mounts,
        params={"view": "v_l1_srs_valid", "target_metric": "postSinr"},
    )
    assert art_cf.summary_dict["strata_col"] == "preSinr"
    assert art_cf.summary_dict["simpson_reversal"] is True
    assert art_cf.summary_dict["overall_diff_mean"] < 0
    assert art_cf.summary_dict["stratified_diff_mean"] > 0

    l1_cnt_only = {
        "artifact_id": "art_l1_cnt",
        "tool_name": "run_sql",
        "summary_dict": {
            "sql": "SELECT role_arm, COUNT(*) AS n FROM v_l1_srs_valid WHERE preSinr < 10 GROUP BY role_arm",
            "rows": [{"role_arm": "A", "n": 100}, {"role_arm": "B", "n": 400}],
        },
        "claimable_metrics": {
            "$.n_a": {"metric_path": "$.n_a", "value": 100, "unit": "条", "label": "A组弱场样本数"},
        },
    }
    l2_unfiltered = {
        "artifact_id": "art_l2_all",
        "tool_name": "run_sql",
        "summary_dict": {
            "sql": "SELECT role_arm, AVG(bler_pct) AS avg_bler FROM v_l2_537_valid GROUP BY role_arm",
            "rows": [{"role_arm": "A", "avg_bler": 6.2}, {"role_arm": "B", "avg_bler": 7.8}],
        },
        "claimable_metrics": {
            "$.bler_a": {"metric_path": "$.bler_a", "value": 6.2, "unit": "%", "label": "A组BLER"},
        },
    }
    res_block = evaluate_layer_a_gate(
        {
            "user_query": "那只看 preSinr < 10 dB 的弱场样本，A组和B组对比怎么样？",
            "artifacts": [l1_cnt_only, l2_unfiltered],
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["弱场 B 组 BLER 7.8% 高于 A 组 6.2%。"],
            },
        }
    )
    assert "INV-3_SUBSET_FILTER" in res_block["triggered_rules"]

    l1_post_filtered = {
        "artifact_id": "art_l1_post",
        "tool_name": "run_sql",
        "summary_dict": {
            "sql": "SELECT role_arm, AVG(postSinr) AS avg_post FROM v_l1_srs_valid WHERE preSinr < 10 GROUP BY role_arm",
            "rows": [{"role_arm": "A", "avg_post": 5.2}, {"role_arm": "B", "avg_post": 8.0}],
        },
        "claimable_metrics": {
            "$.post_b": {"metric_path": "$.post_b", "value": 8.0, "unit": "dB", "label": "B组弱场postSinr"},
        },
    }
    res_pass = evaluate_layer_a_gate(
        {
            "user_query": "那只看 preSinr < 10 dB 的弱场样本，A组和B组对比怎么样？",
            "artifacts": [l1_post_filtered, l2_unfiltered],
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["弱场 preSinr < 10 dB 下 B 组 postSinr 较 A 组提升 +2.8 dB。"],
            },
        }
    )
    assert "INV-3_SUBSET_FILTER" not in res_pass["triggered_rules"]


def test_v66_w3a2_spf_off_breakdown_claims_include_full_condition_definitions(tmp_path: Path) -> None:
    """W3-A2: SPF off_breakdown claims embed exact c2/c3 Chinese definitions so directions & flags are never reversed."""
    settings, rt = _make_runtime(tmp_path / "ws_a2")
    rows: list[dict[str, Any]] = []
    for i in range(60):
        if i < 20:
            act, pre, flag = 1, 6.0, 1
        elif i < 40:
            act, pre, flag = 0, 6.0, 0
        else:
            act, pre, flag = 1, 18.5, 0
        rows.append(
            {
                "uwDate": "2026-10-18",
                "uwTime": f"09:05:{(i // 10):02d}",
                "frmNum": 100 + i,
                "slotIdx": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 40001,
                "resourceId": 0,
                "srsSpfSwitch": 1,
                "isAiranActInd": act,
                "codeUsrSpfSw": 1,
                "preSinr": pre,
                "preSinrUeCurr": pre,
                "spfPreSinrThd": 12.0,
                "codeUsrSpfFlag": flag,
            }
        )
    p_a2 = _write_csv(tmp_path / "a2.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(p_a2)], settings=settings, db=rt.db, dataset_id="ds_w3a2", display_name="W3A2")
    art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "spf_audit"},
    )
    reason_labels = [
        cm.label for k, cm in art.claimable_metrics.items() if ".off_breakdown.reasons[" in k and k.endswith(".cnt")
    ]
    joined = "\n".join(reason_labels)
    assert "isAiranActInd=0" in joined, reason_labels
    assert "preSinr > spfPreSinrThd" in joined, reason_labels


def test_v66_w3c2_regime_digest_emits_step_alert_for_4stream_bfgain_drop() -> None:
    """W3-C2: 4-stream bfgain time series with mid-window -9.5 dB drop triggers explicit step_alerts."""
    rows = []
    for i in range(40):
        t_hms = f"09:20:{i:02d}"
        after = i >= 16
        rows.append(
            {
                "wall_time_hms": t_hms,
                "frmNum": 100 + i,
                "slotIdx": 0,
                "instBfSinrGain[0]": 9.2,
                "instBfSinrGain[1]": 8.8,
                "instBfSinrGain[2]": -0.3 if after else 9.2,
                "instBfSinrGain[3]": -0.5 if after else 8.9,
            }
        )
    digest = _build_regime_digest(
        rows=rows,
        x_col="wall_time_hms",
        y_cols=[f"instBfSinrGain[{k}]" for k in range(4)],
        facet_col=None,
    )
    assert digest["step_alerts"], digest
    assert "时序阶跃警示" in digest["summary_line"]
    assert "anchor_anomaly_window" in digest["summary_line"]


def test_v66_w3e2_bler_ratio_unit_normalized_to_percent_everywhere(tmp_path: Path) -> None:
    """W3-E1/W3-E2: percentage-scale BLER (>1.0) never emits '2 ratio' in SQL inference, display, or fallback table."""
    _, rt = _make_runtime(tmp_path / "ws_e2")
    assert _infer_sql_column_unit("min_bler", 2.0, catalog=rt.catalog) == "%"
    assert _format_claim_value_for_display(2.0, "ratio") == "2%"
    assert _format_claim_value_for_display(0.02, "ratio") == "2%"

    c_bler = _make_claim("c1", "$.min_bler", 2.0, "ratio", "块误码率 BLER 最小值", sample_size=1500)
    fb = build_universal_deterministic_fallback_report(
        analysis_id="ana_e2",
        question="L2 BLER 最小值是多少",
        claims=[c_bler],
    )
    assert "ratio" not in fb.rendered_markdown.lower()
    assert "ratio" not in fb.chat_summary.lower()
    assert "2%" in fb.chat_summary or "| 2 | % |" in fb.rendered_markdown


def test_v66_w3a2_ts_epoch_ms_blocked_and_sanitized_plus_ui_css() -> None:
    """W3-A2 & Issue 5.4: ts_epoch_ms is redacted in leads, blocked by Verifier 3.0, and UI CSS isolates focus bar."""
    leads = sanitize_next_mining_leads(
        [
            {
                "label": "按 ts_epoch_ms=1792292411880 分段",
                "question": "以 ts_epoch_ms=1792292411880 为界做前后分段对比",
            }
        ]
    )
    assert len(leads) == 1
    assert "ts_epoch_ms" not in leads[0]["label"]
    assert "ts_epoch_ms" not in leads[0]["question"]
    assert "1792292411880" not in leads[0]["question"]

    c1 = _make_claim("c1", "$.on_pct", 65.0, "%", "SPF 生效率")
    bad_ts = verify_natural_report_dual_ledger(
        "SPF 生效率为 65%，建议以 ts_epoch_ms=1792292411880 为界做对比。",
        [c1],
        question="SPF 生效情况如何",
    )
    assert not bad_ts["is_valid"]
    assert any(d["error_kind"] == "INTERNAL_TIME_COORD_LEAK" for d in bad_ts["diagnostics"])

    css_path = Path(__file__).resolve().parents[1] / "src" / "srs_agent" / "app" / "static" / "styles.css"
    css_txt = css_path.read_text(encoding="utf-8")
    assert "max-height: 220px;" in css_txt
    assert "scroll-margin-top: 10px;" in css_txt
    assert "overscroll-behavior: contain;" in css_txt
