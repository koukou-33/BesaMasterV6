"""BesaMaster v7.1 V-67 (V-66 live verification hotfixes) regression tests.

Covers all 4 issues reported in `v71_wave3_v66_test_issues.md`:
1. Verifier 3.0 postfix entity IDs after count/event verbs pass with 0 repairs while fabricated counts stay blocked
2. Holdout BT-09 small-N REFUTED lock across registry + OM-01 full-chain '10006' purge & exact CRNTI blacklist
3. W3-F1 T1 scalarized `postSinr`/`postSinrPerUe` -> `postSinrPerUe[0]` + `preSinr_round_p50` Simpson reversal,
   and W3-F1 T2 weak-field `preSinr < 10` unfiltered L2 537 claim purge + crisp boundary note
4. W3-C1 T1 `_emit_anchor_chart` finite numeric `epoch_ms` X values (and slot fallback),
   W3-C1 T3 single concise `BOTH_REFUTED` banner, repair prompt `derived_deltas`, investigator static prompt, and CSS
"""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Any

from srs_agent.agent.investigator import build_static_system_prompt
from srs_agent.agent.synthesizer import (
    _build_v70_repair_prompts,
    build_anti_sycophancy_banners,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import (
    ChartSpec,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    PremiseVerdict,
    SessionDatasetMount,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.causal_probes import _emit_anchor_chart
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import _DEFAULT_CONFOUNDER_CANDIDATES, _resolve_col_name, run_stat_tool
from srs_agent.verifier import validate_premise_verdicts, verify_natural_report_dual_ledger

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
        artifact_id="art_v67",
        metric_path=mpath,
        value=val,
        unit=unit,
        claim_text=label,
        evidence_kind="fact",
        sql_or_op_digest=digest,
        sample_size=sample_size,
        provenance_kind="sandbox_sql",
    )


def test_v67_verifier_postfix_entity_ids_zero_repairs_and_anti_hallucination() -> None:
    """V-67 Issue 1: Postfix entity IDs after count/event verbs pass Verifier 3.0 with 0 repairs; fabricated counts stay rejected."""
    c_drop = _make_claim("c1", "$.bf_drop", -9.5, "dB", "bfgain 后两流跌幅")
    queried_entities = {
        "ambr": ["1000M", "2000M", "4000M"],
        "resourceId": [0, 1, 2, 3],
        "sfn": [151],
        "symIdx": [10, 13],
        "bwpId": [3],
    }

    ok_text = (
        "本次联合分析涉及 AMBR=1000、2000、4000 三个档位；"
        "在 09:20:16 出现流 2/3 暴跌（幅度 -9.5 dB），同时出现 resourceId=2/3 掉底，"
        "并在该窗口发生 SFN 151 突变、命中 symIdx=10/13 且存在 bwpId=3 观测样本。"
    )
    res_ok = verify_natural_report_dual_ledger(
        ok_text,
        [c_drop],
        queried_entities=queried_entities,
        question="分析流 2/3 暴跌及 resourceId=2/3 突变原因",
    )
    assert res_ok["is_valid"] is True, res_ok["diagnostics"]
    assert len(res_ok["diagnostics"]) == 0

    for bad_phrase in (
        "本次故障共影响 3 个小区，跌幅为 -9.5 dB。",
        "共 3 小区出现异常，跌幅为 -9.5 dB。",
        "切换过程共翻转 3 次，跌幅为 -9.5 dB。",
        "该时刻涉及 15 个用户受影响，跌幅为 -9.5 dB。",
        "在 09:20:16 出现 resourceId=9 掉底，跌幅为 -9.5 dB。",
        "本次联合分析涉及 AMBR=9999，跌幅为 -9.5 dB。",
    ):
        res_bad = verify_natural_report_dual_ledger(
            bad_phrase,
            [c_drop],
            queried_entities=queried_entities,
            question="分析流 2/3 暴跌原因",
        )
        assert res_bad["is_valid"] is False, f"Expected rejection for: {bad_phrase}"
        assert any(d["error_kind"] == "UNVERIFIED_STAT_NUMBER" for d in res_bad["diagnostics"]), res_bad["diagnostics"]


def test_v67_bt09_small_n_refuted_lock_across_registry() -> None:
    """V-67 Issue 2 (BT-09): Small-N REFUTED lock holds even when LLM cites a negative delta claim (N=500) or missing ID."""
    question = "是不是 BWP 3 配置有严重缺陷导致全网 SINR 最差？"
    c_delta = _make_claim("c_delta", "$.sinr_diff", -4.5, "dB", "BWP 3 与均值 SINR 差值", sample_size=500)
    c_bwp3_n = _make_claim("c_bwp3_n", "$.bwp3.sample_cnt", 3.0, "条", "BWP 3 样本量", sample_size=3)
    claims = [c_delta, c_bwp3_n]

    # Case A: LLM cites negative delta claim (sample_size=500) with REFUTED -> must stay REFUTED (never flip to CONFIRMED)
    pv_refuted = PremiseVerdict(
        premise_id="p1",
        premise_text="BWP 3 配置有严重缺陷导致全网 SINR 最差",
        expected_direction="LOWER",
        verified_claim_id="c_delta",
        actual_numeric_value=-4.5,
        verdict="REFUTED",
    )
    out_a, _ = validate_premise_verdicts([pv_refuted], claims, question=question)
    assert out_a[0].verdict == "REFUTED"

    # Case B: LLM cites negative delta claim with CONFIRMED -> auto-anchored to c_bwp3_n and forced to REFUTED
    pv_confirmed = PremiseVerdict(
        premise_id="p2",
        premise_text="BWP 3 配置有严重缺陷导致全网 SINR 最差",
        expected_direction="LOWER",
        verified_claim_id="c_delta",
        actual_numeric_value=-4.5,
        verdict="CONFIRMED",
    )
    out_b, viol_b = validate_premise_verdicts([pv_confirmed], claims, question=question)
    assert out_b[0].verdict == "REFUTED"
    assert out_b[0].verified_claim_id == "c_bwp3_n"
    assert out_b[0].actual_numeric_value == 3.0
    assert viol_b

    # Case C: LLM cites unresolved alias with INCONCLUSIVE -> auto-anchored to c_bwp3_n and enforced as REFUTED
    pv_missing = PremiseVerdict(
        premise_id="p3",
        premise_text="BWP 3 配置有严重缺陷导致全网 SINR 最差",
        expected_direction="LOWER",
        verified_claim_id="missing_claim_alias",
        actual_numeric_value=None,
        verdict="INCONCLUSIVE",
    )
    out_c, viol_c = validate_premise_verdicts([pv_missing], claims, question=question)
    assert out_c[0].verdict == "REFUTED"
    assert out_c[0].verified_claim_id == "c_bwp3_n"
    assert out_c[0].actual_numeric_value == 3.0
    assert viol_c


def test_v67_om01_full_chain_subthreshold_crnti_purge_and_exact_verifier_block() -> None:
    """V-67 Issue 2 (OM-01): Full-chain '10006' purge from claims/registry/entities/summary/leads/fallback & exact Verifier block."""
    question = "找出调度次数至少 20 次的 BLER 最高前 3 个 CRNTI。"

    c1 = _make_claim("c1", "$.rows[0].bler_pct", 34.2, "%", "CRNTI=10001 BLER", sample_size=45)
    c2 = _make_claim("c2", "$.rows[1].bler_pct", 29.8, "%", "CRNTI=10002 BLER", sample_size=38)
    c3 = _make_claim("c3", "$.rows[2].bler_pct", 25.0, "%", "CRNTI=10003 BLER", sample_size=30)
    c_bad = _make_claim("c4", "$.rows[3].bler_pct", 80.0, "%", "CRNTI=10006 BLER", sample_size=5)

    art_sql = ToolArtifact(
        artifact_id="art_om01_sql",
        tool_name="run_sql",
        evidence_type=EvidenceType.SUBGROUP_RANK,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="qfp_om01",
        semantic_fingerprint="sfp_om01",
        summary_json_path="/tmp/om01_sql.json",
        sha256="0" * 64,
        row_count=4,
        brief_highlights="OM01 BLER ranking",
        summary_dict={
            "rows": [
                {"crnti": 10001, "sched_cnt": 45, "bler_pct": 34.2},
                {"crnti": 10002, "sched_cnt": 38, "bler_pct": 29.8},
                {"crnti": 10003, "sched_cnt": 30, "bler_pct": 25.0},
                {"crnti": 10006, "sched_cnt": 5, "bler_pct": 80.0},
            ],
            "queried_entity_whitelist": {"crnti": ["10001", "10002", "10003", "10006"]},
        },
        sample_rows=[{"crnti": 10006, "sched_cnt": 5, "bler_pct": 80.0}],
    )
    registry = {
        "c1": {"metric_path": "$.crnti[10001].bler_pct", "value": 34.2, "unit": "%", "label": "CRNTI=10001 BLER", "sample_size": 45, "provenance_kind": "sandbox_sql"},
        "c2": {"metric_path": "$.crnti[10002].bler_pct", "value": 29.8, "unit": "%", "label": "CRNTI=10002 BLER", "sample_size": 38, "provenance_kind": "sandbox_sql"},
        "c3": {"metric_path": "$.crnti[10003].bler_pct", "value": 25.0, "unit": "%", "label": "CRNTI=10003 BLER", "sample_size": 30, "provenance_kind": "sandbox_sql"},
        "c4": {"metric_path": "$.crnti[10006].bler_pct", "value": 80.0, "unit": "%", "label": "CRNTI=10006 BLER", "sample_size": 5, "provenance_kind": "sandbox_sql"},
        "$.crnti[10006].bler_pct": {"metric_path": "$.crnti[10006].bler_pct", "value": 80.0, "unit": "%", "label": "CRNTI=10006 BLER", "sample_size": 5},
    }
    proposal = {
        "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
        "summary_points": [
            "满足调度次数 >= 20 的 Top 3 高误码用户为 CRNTI=10001 (34.2%)、10002 (29.8%)、10003 (25.0%)。",
            "CRNTI=10006 仅有 5 次调度，BLER 高达 80.0%，已排除。",
        ],
        "next_mining_leads": [
            {"label": "排查 CRNTI=10001 高误码", "question": "检查 CRNTI=10001 的 MCS 与 SINR"},
            {"label": "检查 CRNTI=10006 短时调度", "question": "为什么 CRNTI=10006 只有 5 次调度"},
        ],
    }

    # 1) Offline fallback path via synthesize_v70_report: '10006' must vanish completely everywhere
    fb_report = synthesize_v70_report(
        {
            "analysis_id": "ana_om01_fb",
            "user_query": question,
            "queried_entity_whitelist": {"crnti": ["10001", "10002", "10003", "10006"]},
        },
        claim_registry=registry,
        artifacts=[art_sql],
        conclusion_proposal=proposal,
        llm_client=None,
    )
    assert "10006" not in fb_report.rendered_markdown
    assert "10006" not in fb_report.chat_summary
    assert all("10006" not in f"{c.claim_text} {c.metric_path}" for c in fb_report.verified_claims)
    assert all("10006" not in str(ld) for ld in fb_report.next_mining_leads)
    assert "10001" in fb_report.rendered_markdown and "10002" in fb_report.rendered_markdown and "10003" in fb_report.rendered_markdown

    # 2) Direct build_universal_deterministic_fallback_report guard with raw ToolArtifact
    direct_fb = build_universal_deterministic_fallback_report(
        analysis_id="ana_om01_direct",
        question=question,
        claims=[c1, c2, c3, c_bad],
        artifacts=[art_sql],
        next_mining_leads=proposal["next_mining_leads"],
    )
    assert "10006" not in direct_fb.rendered_markdown
    assert all("10006" not in f"{c.claim_text} {c.metric_path}" for c in direct_fb.verified_claims)
    assert all("10006" not in str(ld) for ld in direct_fb.next_mining_leads)

    # 3) Live Verifier 3.0 exact CRNTI blacklist check: '10006' is blocked while nearby '10001'/'10002'/'10003' pass cleanly
    class _MockOm01Llm:
        is_live = True

        def __init__(self) -> None:
            self.calls: list[str] = []

        def chat_json(self, *, system_prompt: str, user_prompt: str, **_: Any) -> dict[str, Any]:
            self.calls.append(user_prompt)
            if len(self.calls) == 1:
                return {
                    "report_markdown": "达标用户为 CRNTI=10001 (34.2%)、10002 (29.8%)、10003 (25.0%)；噪声用户 CRNTI=10006 被排除。",
                    "chat_summary": "Top 3 为 CRNTI 10001 (34.2%)、10002 (29.8%)、10003 (25.0%)，排除 10006。",
                }
            return {
                "report_markdown": "满足 N >= 20 的 Top 3 高误码用户为 CRNTI=10001 (34.2%)、10002 (29.8%)、10003 (25.0%)。",
                "chat_summary": "达标 Top 3 为 CRNTI 10001 (34.2%)、10002 (29.8%)、10003 (25.0%)。",
            }

    mock_llm = _MockOm01Llm()
    live_report = synthesize_v70_report(
        {
            "analysis_id": "ana_om01_live",
            "user_query": question,
            "queried_entity_whitelist": {"crnti": ["10001", "10002", "10003", "10006"]},
        },
        claim_registry=registry,
        artifacts=[art_sql],
        conclusion_proposal=proposal,
        llm_client=mock_llm,
    )
    assert len(mock_llm.calls) == 2
    assert "10006" not in live_report.rendered_markdown
    assert "10006" not in live_report.chat_summary
    assert "10001" in live_report.rendered_markdown and "10002" in live_report.rendered_markdown and "10003" in live_report.rendered_markdown
    assert "derived_deltas" in mock_llm.calls[1]


def test_v67_w3f1_t1_audit_confounders_scalarized_alias_and_presinr_round_p50(tmp_path: Path) -> None:
    """V-67 Issue 3 (W3-F1 T1): audit_confounders resolves postSinr/postSinrPerUe -> postSinrPerUe[0] and preSinr_round_p50 -> simpson_reversal=True."""
    assert _DEFAULT_CONFOUNDER_CANDIDATES[0] == "freqUserRbNum"
    assert "preSinr_round_p50" in _DEFAULT_CONFOUNDER_CANDIDATES
    assert "usrRsrp_round_dbm" in _DEFAULT_CONFOUNDER_CANDIDATES

    sample_cols = {
        "postSinrPerUe[0]": "DOUBLE",
        "instBfSinrGain[0]": "DOUBLE",
        "preSinr_round_p50": "DOUBLE",
        "usrRsrp_round_dbm": "DOUBLE",
    }
    assert _resolve_col_name("postSinr", sample_cols) == "postSinrPerUe[0]"
    assert _resolve_col_name("postSinrPerUe", sample_cols) == "postSinrPerUe[0]"
    assert _resolve_col_name("bfgain", sample_cols) == "instBfSinrGain[0]"
    assert _resolve_col_name("preSinr", sample_cols) == "preSinr_round_p50"
    assert _resolve_col_name("usrRsrp", sample_cols) == "usrRsrp_round_dbm"

    settings, rt = _make_runtime(tmp_path / "ws_f1_t1")
    rows_a: list[dict[str, Any]] = []
    rows_b: list[dict[str, Any]] = []
    for i in range(100):
        strong = i < 80
        pre = 18.0 + (i % 5) * 0.2 if strong else 4.0 + (i % 5) * 0.2
        post0 = pre + 1.0
        rows_a.append(
            {
                "uwDate": "2026-10-18",
                "uwTime": f"09:00:{(i // 10):02d}",
                "frmNum": 100 + i,
                "slotIdx": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 31001,
                "resourceId": 0,
                "preSinr": pre,
                "postSinrPerUe[0]": post0,
                "instBfSinrGain[0]": post0,
                "usrRsrp": -85.0,
            }
        )
    for i in range(100):
        strong = i < 20
        pre = 18.0 + (i % 5) * 0.2 if strong else 4.0 + (i % 5) * 0.2
        post0 = pre + 3.8
        rows_b.append(
            {
                "uwDate": "2026-10-18",
                "uwTime": f"09:00:{(i // 10):02d}",
                "frmNum": 100 + i,
                "slotIdx": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 31001,
                "resourceId": 0,
                "preSinr": pre,
                "postSinrPerUe[0]": post0,
                "instBfSinrGain[0]": post0,
                "usrRsrp": -85.0,
            }
        )
    p_a = _write_csv(tmp_path / "fd08_a.csv", list(rows_a[0].keys()), rows_a)
    p_b = _write_csv(tmp_path / "fd08_b.csv", list(rows_b[0].keys()), rows_b)
    ds_a, _ = ingest_dataset([str(p_a)], settings=settings, db=rt.db, dataset_id="ds_fd08_a", display_name="FD08_A")
    ds_b, _ = ingest_dataset([str(p_b)], settings=settings, db=rt.db, dataset_id="ds_fd08_b", display_name="FD08_B")
    mounts = [
        SessionDatasetMount(session_id="sess_fd08", dataset_id=ds_a.dataset_id, alias_label="FD08_A", role_arm="A", enabled=True),
        SessionDatasetMount(session_id="sess_fd08", dataset_id=ds_b.dataset_id, alias_label="FD08_B", role_arm="B", enabled=True),
    ]

    # 1) On v_l1_srs_valid: postSinr / postSinrPerUe / omitted target_metric all resolve to postSinrPerUe[0] -> simpson_reversal=True
    for target_arg in ("postSinr", "postSinrPerUe", None):
        params: dict[str, Any] = {"view": "v_l1_srs_valid"}
        if target_arg is not None:
            params["target_metric"] = target_arg
        art = run_stat_tool(
            rt,
            op="audit_confounders",
            dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
            mounts=mounts,
            params=params,
        )
        sd = art.summary_dict
        assert sd["target_metric"] == "postSinrPerUe[0]", f"target_arg={target_arg}: {sd}"
        assert sd["strata_col"] == "preSinr", f"target_arg={target_arg}: {sd}"
        assert sd["simpson_reversal"] is True, f"target_arg={target_arg}: {sd}"
        assert sd["overall_diff_mean"] < 0
        assert sd["stratified_diff_mean"] > 0

    # 2) On v_l1_ue_sounding_round: auto-selects preSinr_round_p50 as strata_col -> simpson_reversal=True
    art_sr = run_stat_tool(
        rt,
        op="audit_confounders",
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        mounts=mounts,
        params={"view": "v_l1_ue_sounding_round", "target_metric": "bfgain_min_stream_val"},
    )
    sd_sr = art_sr.summary_dict
    assert sd_sr["strata_col"] == "preSinr_round_p50", sd_sr
    assert sd_sr["simpson_reversal"] is True, sd_sr
    assert sd_sr["overall_diff_mean"] < 0
    assert sd_sr["stratified_diff_mean"] > 0


def test_v67_w3f1_t2_weak_field_purges_unfiltered_l2_and_adds_boundary_note() -> None:
    """V-67 Issue 3 (W3-F1 T2): preSinr < 10 query purges unfiltered v_l2_537_valid claims and prepends boundary note."""
    question = "只看 preSinr < 10 dB 弱场样本，A 组和 B 组的 postSinr 和 BLER 对比怎么样？"
    l1_sql = 'SELECT role_arm, AVG("postSinrPerUe[0]") AS post_sinr FROM v_l1_ue_sounding_round WHERE preSinr_round_p50 < 10 GROUP BY role_arm'
    l2_sql = "SELECT role_arm, AVG(bler_pct) AS avg_bler FROM v_l2_537_valid GROUP BY role_arm"

    c_l1_a = _make_claim("c_l1_a", "$.l1.a.postSinrPerUe[0]", 5.2, "dB", "A组弱场 postSinrPerUe[0]", digest=l1_sql, sample_size=100)
    c_l1_b = _make_claim("c_l1_b", "$.l1.b.postSinrPerUe[0]", 8.0, "dB", "B组弱场 postSinrPerUe[0]", digest=l1_sql, sample_size=400)
    c_l2_a = _make_claim("c_l2_a", "$.l2.a.bler_pct", 6.2, "%", "A组 BLER", digest=l2_sql, sample_size=1200)
    c_l2_b = _make_claim("c_l2_b", "$.l2.b.bler_pct", 7.8, "%", "B组 BLER", digest=l2_sql, sample_size=1200)

    report = synthesize_v70_report(
        {
            "analysis_id": "ana_f1_t2",
            "user_query": question,
        },
        claim_registry={
            "c_l1_a": c_l1_a.model_dump(mode="json"),
            "c_l1_b": c_l1_b.model_dump(mode="json"),
            "c_l2_a": c_l2_a.model_dump(mode="json"),
            "c_l2_b": c_l2_b.model_dump(mode="json"),
        },
        conclusion_proposal={
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": [
                "弱场 preSinr < 10 dB 下 B 组 postSinrPerUe[0] 为 8.0 dB，显著高于 A 组 5.2 dB。",
                "B 组 BLER 7.8% 高于 A 组 6.2%。",
            ],
        },
        llm_client=None,
    )
    kept_ids = {c.claim_id for c in report.verified_claims}
    assert kept_ids == {"c_l1_a", "c_l1_b"}, kept_ids
    assert "7.8" not in report.rendered_markdown
    assert "6.2" not in report.rendered_markdown
    assert "8" in report.rendered_markdown and "5.2" in report.rendered_markdown
    expected_note = "观测边界：L2 537 视图不含 preSinr 列，无法按 preSinr 门限切分弱场样本，本轮弱场对比严格以 L1 实测为准。"
    assert report.boundary_and_gaps and report.boundary_and_gaps[0] == expected_note


def test_v67_w3c1_t1_emit_anchor_chart_numeric_epoch_ms_and_fallback(tmp_path: Path) -> None:
    """V-67 Issue 4 (W3-C1 T1): _emit_anchor_chart emits finite numeric epoch_ms X values matching x_unit & mark_lines."""
    _, rt = _make_runtime(tmp_path / "ws_c1_t1")
    xs_wall = [f"09:20:{10 + i:02d}" for i in range(12)]
    base_ms = 1760779210000.0
    xs_ts_ms = [base_ms + i * 1000.0 for i in range(12)]
    ys = [9.1, 9.0, 9.2, 8.9, 9.0, 9.1, -0.4, -0.5, -0.3, -0.4, -0.6, -0.5]
    anchor = ContrastAnchor(
        anchor_id="anc_c1t1",
        ref_ts_ms=(xs_ts_ms[0], xs_ts_ms[5]),
        anom_ts_ms=(xs_ts_ms[6], xs_ts_ms[-1]),
        changepoint_ts_ms=xs_ts_ms[6],
        changepoint_wall_hms=xs_wall[6],
        changepoint_sfn_slot="SFN 151, Slot 0",
        ref_wall_range=(xs_wall[0], xs_wall[5]),
        anom_wall_range=(xs_wall[6], xs_wall[-1]),
        trigger_metric="bfgain_stream_spread_db",
    )

    art_ms = _emit_anchor_chart(
        rt,
        dataset_ids=["ds_c1"],
        mounts=None,
        scope=None,
        metric_name="bfgain_stream_spread_db",
        unit="dB",
        xs_wall=xs_wall,
        ys=ys,
        anchor=anchor,
        digest="dig_c1_ms",
        xs_ts_ms=xs_ts_ms,
    )
    assert art_ms is not None and art_ms.chart_spec_path is not None
    spec = ChartSpec.model_validate_json(Path(art_ms.chart_spec_path).read_text(encoding="utf-8"))
    assert spec.x_unit == "epoch_ms"
    assert len(spec.series) == 1
    pts = spec.series[0].data
    assert len(pts) == len(ys)
    xs_out = [pt[0] for pt in pts]
    assert all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(float(x)) for x in xs_out)
    assert spec.mark_lines and spec.mark_lines[0].x_slot == float(anchor.changepoint_ts_ms)
    assert min(xs_out) <= spec.mark_lines[0].x_slot <= max(xs_out)

    # Fallback when xs_ts_ms is omitted -> slot integer index + matching t0_x_slot
    art_slot = _emit_anchor_chart(
        rt,
        dataset_ids=["ds_c1"],
        mounts=None,
        scope=None,
        metric_name="bfgain_stream_spread_db",
        unit="dB",
        xs_wall=xs_wall,
        ys=ys,
        anchor=anchor,
        digest="dig_c1_slot",
        xs_ts_ms=None,
    )
    assert art_slot is not None and art_slot.chart_spec_path is not None
    spec_slot = ChartSpec.model_validate_json(Path(art_slot.chart_spec_path).read_text(encoding="utf-8"))
    assert spec_slot.x_unit == "slot"
    assert [pt[0] for pt in spec_slot.series[0].data] == list(range(len(ys)))
    assert spec_slot.mark_lines and spec_slot.mark_lines[0].x_slot == 6.0


def test_v67_w3c1_t3_both_refuted_single_concise_banner_and_polish() -> None:
    """V-67 Issue 4 (W3-C1 T3) + repair derived_deltas + investigator static prompt + CSS header ergonomics."""
    c_peer = _make_claim("c_peer", "$.peer_ue_co_occurrence", 0.0, "%", "同小区他用户共现率")
    c_res = _make_claim("c_res", "$.res_drop", -12.0, "dB", "resourceId=2/3 功率跌幅")
    claim_map = {"c_peer": c_peer, "c_res": c_res}

    verdicts = [
        PremiseVerdict(
            premise_id="p_opt1",
            premise_text="全小区发射通道故障",
            expected_direction="EXISTS",
            verified_claim_id="c_peer",
            actual_numeric_value=0.0,
            verdict="REFUTED",
        ),
        PremiseVerdict(
            premise_id="p_opt2",
            premise_text="基站静态开关切换导致",
            expected_direction="EXISTS",
            verified_claim_id="c_res",
            actual_numeric_value=-12.0,
            verdict="REFUTED",
        ),
        PremiseVerdict(
            premise_id="p_both_1",
            premise_text="基站故障还是静态开关切换",
            expected_direction="EXISTS",
            verified_claim_id="c_peer",
            actual_numeric_value=0.0,
            verdict="BOTH_REFUTED",
        ),
        PremiseVerdict(
            premise_id="p_both_2",
            premise_text="基站故障还是静态开关切换",
            expected_direction="EXISTS",
            verified_claim_id="c_peer",
            actual_numeric_value=0.0,
            verdict="BOTH_REFUTED",
        ),
    ]
    report_banner, chat_banner = build_anti_sycophancy_banners(verdicts, claim_map)
    assert "BOTH_REFUTED" in report_banner
    assert "BOTH_REFUTED" in chat_banner
    # Single-option REFUTED premises must NOT be stacked alongside BOTH_REFUTED
    assert "全小区发射通道故障" not in report_banner
    assert "基站静态开关切换导致" not in report_banner
    assert "全小区发射通道故障" not in chat_banner
    assert "基站静态开关切换导致" not in chat_banner
    # Duplicate BOTH_REFUTED clauses deduplicated to 1
    assert report_banner.count("基站故障还是静态开关切换") == 1
    assert chat_banner.count("基站故障还是静态开关切换") == 1

    # Repair prompt derived_deltas forwarding
    deltas = [{"label": "A->B", "signed_delta": 2.8, "unit": "dB"}]
    _, repair_payload = _build_v70_repair_prompts(
        question="对比 A/B",
        claims=[c_res],
        repair_attempt=1,
        max_repairs=2,
        prev_draft_report="草稿",
        prev_draft_chat="摘要",
        diagnostics=[{"error_kind": "UNVERIFIED_STAT_NUMBER", "token": "99"}],
        repair_report=True,
        repair_chat=False,
        auto_derived_deltas=deltas,
    )
    assert repair_payload["derived_deltas"] == deltas

    # Investigator static prompt byte-locked checks
    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert "ORDER BY uwTime LIMIT 12" in p1
    assert '"postSinrPerUe[0]"' in p1
    assert "resourceId" in p1

    # UI CSS long-card header click ergonomics
    css_txt = (REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "styles.css").read_text(encoding="utf-8")
    assert "scroll-margin-top: 12px;" in css_txt
    assert "cursor: pointer;" in css_txt
