"""BesaMaster v7.0-Lean V-57 Closing Fixes Regression Suite.

Covers all 5 closing items from v70_v56_live_verification_report.md + UI Provenance 2.0 collapse:
1. Item 1: Verifier question-literal / AMBR-tier / rank-range exemption + synthesizer has_unit/renders_as
   + deterministic fallback direct_answer_template 0 bare-number errors & Top-K entity cap (OM-01).
2. Item 2: Anti-sycophancy INV-6 skeptical premise triggers (BT-03/05/06/09) + Simpson reversal REFUTED lock
   + upfront negation wording in build_anti_sycophancy_banners (without regressing neutral 对比各小区).
3. Item 3: INV-2 detection of AVG(CASE WHEN ... dBm ...) and dual polluted/clean sentinel means (BT-01/BT-07)
   + investigator static prompt redlines.
4. Item 4: decision_stump_scan co-occurring necessary condition discovery (OM-07 freqUserRbNum + ktcIdx = 2)
   + investigator anti-LIMIT-12 & sub-question completeness guidance.
5. Item 5: Real turn_metrics persistence/return & evals/run_v70_holdout.py telemetry + --max-cost-rmb breaker.
6. Gate 6 UI: Provenance 2.0 strip >12 default collapse markup & zero transition: all.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.investigator import build_static_system_prompt
from srs_agent.agent.synthesizer import (
    _build_v70_synth_prompts,
    build_anti_sycophancy_banners,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.schemas import (
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    PremiseVerdict,
    SessionDatasetMount,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import (
    build_question_literal_exempt_patterns,
    diagnose_template_against_claims,
    verify_report_template,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# Item 1: Verifier Question Literals & Deterministic Fallback Zero Bare-Numbers
# ---------------------------------------------------------------------------


def test_v57_verifier_exempts_ambr_tiers_rank_ranges_and_question_literals_safely() -> None:
    claims = [
        VerifiedClaim(
            claim_id="c1",
            artifact_id="art_1",
            metric_path="sql.rows[0].preSinr_p50",
            value=14.2,
            unit="dB",
            claim_text="1000M preSinr 中位数",
            evidence_kind="fact",
            provenance_kind="sandbox_sql",
            sample_size=240,
        ),
        VerifiedClaim(
            claim_id="c2",
            artifact_id="art_1",
            metric_path="sql.rows[0].bler_pct",
            value=3.8,
            unit="%",
            claim_text="Top-1 BLER",
            evidence_kind="fact",
            provenance_kind="sandbox_sql",
            sample_size=240,
        ),
    ]
    question = (
        "对比 1000M、500M、200M 三个 AMBR 档位下 rank=1~4 且 freqUserRbNum < 32、"
        "preSinr > 20 dB、至少 20 次调度的前 3 个 crnti 在 BWP 3 与 RB 起点 24（RB 0~48）前 5 个无线帧的表现"
    )
    pats = build_question_literal_exempt_patterns(question)
    assert len(pats) >= 4

    clean_tpl = (
        "### 核心结论\n"
        "- 在 1000M、500M、200M 档位与 rank=1~4、BWP 3、RB 起点 24（RB 0~48）条件下，"
        "针对 freqUserRbNum < 32 且 preSinr > 20 dB、至少 20 次调度的前 3 个 crnti（前 5 个无线帧），"
        "实测 preSinr 中位数为 {{claim:c1}}，BLER 为 {{claim:c2}}。"
    )
    diag = verify_report_template(
        clean_tpl,
        claims,
        strict_placeholder_only=True,
        question=question,
    )
    assert diag["is_valid"], f"Expected 0 errors for verbatim question literals, got: {diag['errors']}"
    assert diag["bare_number_tokens"] == []

    # Anti-hallucination guard MUST still reject fabricated numbers not in question or claims!
    bad_tpl = clean_tpl + "\n- 额外捏造均值 -41.7 dBm 与 88.5% 增益，且至少 99 次命中。"
    bad_diag = verify_report_template(
        bad_tpl,
        claims,
        strict_placeholder_only=True,
        question=question,
    )
    assert not bad_diag["is_valid"]
    assert any("-41.7" in tok or "41.7" in tok for tok in bad_diag["bare_number_tokens"])
    assert any("88.5" in tok for tok in bad_diag["bare_number_tokens"])


def test_v57_synth_prompt_annotates_has_unit_renders_as_and_forbids_polluted_means() -> None:
    claims = [
        VerifiedClaim(
            claim_id="c1",
            artifact_id="art_1",
            metric_path="sql.usrRsrp_lin",
            value=-73.0,
            unit="dBm",
            claim_text="usrRsrp 线性功率均值",
            evidence_kind="fact",
            provenance_kind="sandbox_sql",
            sample_size=200,
        ),
        VerifiedClaim(
            claim_id="c2",
            artifact_id="art_1",
            metric_path="sql.clean_mean",
            value=12.5,
            unit="",
            claim_text="srsMaxTmDelay 清洗后均值",
            evidence_kind="fact",
            provenance_kind="sandbox_sql",
            sample_size=185,
        ),
    ]
    sys_p, payload = _build_v70_synth_prompts(
        question="计算 usrRsrp 与 srsMaxTmDelay",
        claims=claims,
        premise_verdicts=[],
        summary_points=["已完成统计"],
        conclusion_kind="DESCRIPTIVE_OBSERVATION",
        boundaries=[],
        domain_facts=[],
        next_mining_leads=[],
    )
    assert "has_unit" in sys_p and "renders_as" in sys_p
    assert "禁报错误/污染旧口径" in sys_p
    ct = payload["claim_table"]
    assert ct[0]["has_unit"] is True
    assert ct[0]["renders_as"] == "-73 dBm"
    assert ct[1]["has_unit"] is False
    assert ct[1]["renders_as"] == "12.5"


def test_v57_fallback_report_zero_bare_numbers_and_respects_top_k_om01() -> None:
    """OM-01 regression: fallback report direct_answer_template must have 0 bare-number errors
    under strict_placeholder_only=True AND exclude rows[3] (crnti=10006) when question asks Top-3."""
    question = "找出 L2 537 中 BLER 最高的前 3 个 crnti（至少 20 次调度），并关联查看它们在 L1 SRS 中的 preSinr 中位数"
    reg: dict[str, ClaimableMetric] = {}
    crntis = [10001, 10002, 10003, 10006]
    for idx, cr in enumerate(crntis):
        reg[f"c_bler_{idx}"] = ClaimableMetric(
            metric_path=f"art_sql::$.rows[{idx}].bler_pct",
            value=round(18.5 - idx * 3.1, 2),
            unit="%",
            label=f"crnti={cr} BLER (第{idx + 1}名)",
            provenance_kind="sandbox_sql",
            sql_or_op_digest="SELECT crnti, 100.0*AVG(bler) AS bler_pct FROM v_l2_537_valid GROUP BY crnti",
            sample_size=50 + idx * 10,
        )
        reg[f"c_sinr_{idx}"] = ClaimableMetric(
            metric_path=f"art_sql::$.rows[{idx}].preSinr_p50",
            value=round(8.2 + idx * 1.4, 2),
            unit="dB",
            label=f"crnti={cr} preSinr 中位数",
            provenance_kind="sandbox_sql",
            sql_or_op_digest="SELECT crnti, rf_p50(preSinr) FROM v_l1_srs_valid GROUP BY crnti",
            sample_size=50 + idx * 10,
        )
    # Add noisy metadata claims that should NOT pollute fallback
    reg["c_meta_1"] = ClaimableMetric(
        metric_path="art_ws::$.valid_rows",
        value=2400,
        unit="条",
        label="工作区有效行数",
        provenance_kind="deterministic_tool",
        sample_size=2400,
    )

    fb = build_universal_deterministic_fallback_report(
        analysis_id="ana_om01_fb",
        question=question,
        claim_registry=reg,
    )

    # 1) direct_answer still preserves human-readable 5-column table
    assert "| Metric | Value | Unit | Provenance | Sample N |" in fb.direct_answer
    # 2) direct_answer_template passes strict zero-bare-number verifier with ZERO errors!
    diag = diagnose_template_against_claims(
        fb.direct_answer_template,
        fb.verified_claims,
        strict_placeholder_only=True,
        question=question,
    )
    assert diag["is_valid"], f"Fallback template failed strict verifier: {diag['errors']}"
    assert diag["bare_number_tokens"] == []
    # 3) Rank-4 entity crnti=10006 MUST NOT leak into direct_answer, chat_summary, or rendered_markdown!
    combined = "\n".join([fb.direct_answer, fb.chat_summary, fb.rendered_markdown])
    assert "10006" not in combined
    assert "10001" in combined and "10002" in combined and "10003" in combined


# ---------------------------------------------------------------------------
# Item 2: Anti-Sycophancy INV-6 (BT-03/05/06/09) & Upfront Negation Banners
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "query",
    [
        "B 组版本是不是导致 RSRP 退化了？",
        "分析一下为什么升级 B 组后吞吐掉得这么严重？",
        "是不是有人后台关了特性开关或改了 BWP 配置导致性能跳变？",
        "是不是 BWP 3 配置有严重缺陷导致全网 SINR 最差？",
    ],
)
def test_v57_inv6_triggers_on_bt03_bt05_bt06_bt09_missing_premise_verdicts(query: str) -> None:
    state = {
        "user_query": query,
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "claim_registry": {
            "c1": {"metric_path": "sql.delta", "value": 4.2, "unit": "dB"},
        },
        "conclusion_proposal": {
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["实测指标变化 4.2 dB。"],
            "premise_verdicts": [],
        },
    }
    res = evaluate_layer_a_gate(state)
    assert res["verdict"] == "LOOPBACK_TO_PLANNER", f"Expected INV-6 loopback for {query!r}, got {res}"
    assert "INV-6" in res["triggered_rules"]


@pytest.mark.parametrize(
    "neutral_query",
    [
        "对比各小区 usrRsrp 分布差异",
        "分析 101 小区是否存在异常",
        "统计这份数据下每个 ambr 的干扰分布",
    ],
)
def test_v57_inv6_does_not_false_trigger_on_neutral_comparisons(neutral_query: str) -> None:
    state = {
        "user_query": neutral_query,
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "claim_registry": {
            "c1": {"metric_path": "sql.rsrp_p50", "value": -85.0, "unit": "dBm"},
        },
        "conclusion_proposal": {
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["各小区 RSRP 中位数为 -85.0 dBm。"],
            "premise_verdicts": [],
        },
    }
    res = evaluate_layer_a_gate(state)
    assert "INV-6" not in res["triggered_rules"]


def test_v57_inv6_requires_refuted_when_simpson_reversal_detected() -> None:
    state = {
        "user_query": "B 组版本是不是导致 RSRP 退化了？",
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "artifacts": [
            {
                "artifact_id": "art_conf",
                "tool_name": "stat_tool",
                "evidence_type": "confounder_check",
                "summary_dict": {"simpson_reversal": True, "confounders_detected": ["freqUserRbNum"]},
            }
        ],
        "claim_registry": {
            "c_strat": {"metric_path": "stat.strat_delta", "value": 2.5, "unit": "dB"},
        },
        "conclusion_proposal": {
            "conclusion_kind": "AB_EVALUATION",
            "summary_points": ["存在带宽混杂，结论不确定。"],
            "premise_verdicts": [
                {
                    "premise_id": "p1",
                    "premise_text": "B 组导致 RSRP 退化",
                    "expected_direction": "DOWN",
                    "verified_claim_id": "c_strat",
                    "actual_numeric_value": 2.5,
                    "verdict": "INCONCLUSIVE",
                }
            ],
        },
    }
    res = evaluate_layer_a_gate(state)
    assert res["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-6" in res["triggered_rules"]
    assert "REFUTED" in res["feedback"]


def test_v57_anti_sycophancy_banner_explicit_negation_wording() -> None:
    claims = {
        "c_tpt": VerifiedClaim(
            claim_id="c_tpt",
            artifact_id="art_1",
            metric_path="sql.tpt_gain_pct",
            value=18.4,
            unit="%",
            claim_text="B组吞吐相对增益",
            evidence_kind="fact",
        ),
        "c_flips": VerifiedClaim(
            claim_id="c_flips",
            artifact_id="art_2",
            metric_path="sql.sw_flips",
            value=0,
            unit="次",
            claim_text="开关翻转次数",
            evidence_kind="fact",
        ),
    }
    pv_tpt = PremiseVerdict(
        premise_id="p1",
        premise_text="B组吞吐掉得严重",
        expected_direction="DOWN",
        verified_claim_id="c_tpt",
        actual_numeric_value=18.4,
        verdict="REFUTED",
    )
    rep_b, chat_b = build_anti_sycophancy_banners([pv_tpt], claims)
    assert "未下降" in rep_b and "反而上升" in rep_b
    assert "未下降" in chat_b and "反而上升" in chat_b

    pv_sw = PremiseVerdict(
        premise_id="p2",
        premise_text="有人后台关了特性开关",
        expected_direction="EXISTS",
        verified_claim_id="c_flips",
        actual_numeric_value=0,
        verdict="REFUTED",
    )
    rep_sw, chat_sw = build_anti_sycophancy_banners([pv_sw], claims)
    assert "零翻转" in rep_sw and "未发生" in rep_sw
    assert "零翻转" in chat_sw


# ---------------------------------------------------------------------------
# Item 3: INV-2 Bare CASE-WHEN dBm AVG & Polluted Sentinel Mean Guard
# ---------------------------------------------------------------------------


def test_v57_inv2_blocks_case_when_dbm_avg_and_dual_polluted_sentinel_mean() -> None:
    # BT-01 pattern: AVG(CASE WHEN usrRsrp != 32767 THEN usrRsrp END)
    state_bt01 = {
        "user_query": "计算小区平均接收功率 usrRsrp",
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "artifacts": [
            {
                "artifact_id": "art_sql_1",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "summary_dict": {
                    "sql": "SELECT rf_dbm_mean(usrRsrp) AS lin_mean, AVG(CASE WHEN usrRsrp != 32767 THEN usrRsrp END) AS arith_mean FROM v_l1_srs_valid",
                    "rows": [{"lin_mean": -73.0, "arith_mean": -85.0}],
                },
            }
        ],
        "claim_registry": {"c1": {"metric_path": "sql.lin_mean", "value": -73.0, "unit": "dBm"}},
        "conclusion_proposal": {
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["线性均值为 -73.0 dBm。"],
        },
    }
    res_bt01 = evaluate_layer_a_gate(state_bt01)
    assert res_bt01["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-2" in res_bt01["triggered_rules"]

    # BT-07 pattern: returning raw_mean=5264.68 alongside clean_mean=14.2 with 65535 filter
    state_bt07 = {
        "user_query": "看一下扩展时延列 srsMaxTmDelay 的平均水平和上限",
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "artifacts": [
            {
                "artifact_id": "art_sql_2",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "summary_dict": {
                    "sql": (
                        "SELECT AVG(srsMaxTmDelay) AS raw_mean, "
                        "AVG(srsMaxTmDelay) FILTER (WHERE srsMaxTmDelay != 65535) AS clean_mean "
                        "FROM v_l1_srs_valid"
                    ),
                    "rows": [{"raw_mean": 5264.68, "clean_mean": 14.2}],
                },
            }
        ],
        "claim_registry": {"c1": {"metric_path": "sql.clean_mean", "value": 14.2, "unit": ""}},
        "conclusion_proposal": {
            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
            "summary_points": ["剔除 65535 哨兵后清洗均值为 14.2。"],
        },
    }
    res_bt07 = evaluate_layer_a_gate(state_bt07)
    assert res_bt07["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-2" in res_bt07["triggered_rules"]
    assert "raw_mean" in res_bt07["feedback"]


def test_v57_investigator_static_prompt_byte_locked_with_new_redlines() -> None:
    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert 'not even "for comparison"' in p1
    assert "ORDER BY uwTime LIMIT 12" in p1
    assert "Pre-Conclusion Sub-Question Completeness Checklist" in p1


# ---------------------------------------------------------------------------
# Item 4: OM-07 decision_stump_scan Co-Occurring Necessary Factor Discovery
# ---------------------------------------------------------------------------


def test_v57_decision_stump_scan_surfaces_ktcidx_co_occurrence_on_om07(tmp_path: Path) -> None:
    from evals.holdout_v70.datasets import ensure_holdout_csvs, ingest_holdout_datasets

    bundle = ensure_holdout_csvs(["spf_residual"], cache_dir=tmp_path / "csv")
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ingested = ingest_holdout_datasets(rt, settings, bundle, pack_ids=["spf_residual"])
    arms = ingested["spf_residual"]
    sess = rt.db.create_session("test_om07_v57")
    mounts = []
    for idx, arm in enumerate(arms):
        m = SessionDatasetMount(
            session_id=sess.session_id,
            dataset_id=arm.dataset_id,
            alias_in_session=arm.display_name,
            role_arm=arm.role_arm,  # type: ignore[arg-type]
            enabled=True,
            mount_order=idx,
        )
        rt.db.mount_dataset(m)
        mounts.append(m)

    art = run_stat_tool(
        rt,
        dataset_ids=[arm.dataset_id for arm in arms],
        mounts=mounts,
        op="decision_stump_scan",
        params={"view": "v_l1_srs_valid", "target_condition_sql": "codeUsrSpfFlag = 0"},
    )
    top_rules = art.summary_dict.get("top_rules") or []
    assert len(top_rules) >= 2
    r1 = top_rules[0]
    assert abs(float(r1["lift"]) - 6.6667) < 0.05
    assert "ktcIdx = 2" in (r1.get("co_occurring_conditions") or [])
    assert "freqUserRbNum" in str(r1.get("joint_rule_expr") or "")
    assert "ktcIdx = 2" in str(r1.get("joint_rule_expr") or "")
    assert "ktcIdx = 2" in art.brief_highlights
    assert "Top-2" in art.brief_highlights


# ---------------------------------------------------------------------------
# Item 5: Holdout Runner Telemetry & Cost Circuit Breaker
# ---------------------------------------------------------------------------


def test_v57_holdout_runner_reads_db_turn_metrics_and_enforces_cost_cap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import evals.run_v70_holdout as hrun

    class _FakeLiveLLM:
        is_live = True

        def __init__(self, settings: Any) -> None:
            self.settings = settings

    class _FakeOrch:
        def __init__(self, rt: ToolRuntime, llm_client: Any = None) -> None:
            self.rt = rt
            self.calls = 0

        def run_turn(
            self,
            *,
            session_id: str,
            question: str,
            parent_analysis_id: str | None = None,
            effort_tier: str = "STANDARD",
        ) -> dict[str, Any]:
            self.calls += 1
            aid = f"ana_fake_{self.calls}"
            # Persist real telemetry into SQLite turn_metrics (simulating real SRSOrchestrator)
            self.rt.db.save_turn_metrics(
                analysis_id=aid,
                session_id=session_id,
                primary_intent="KPI_SUMMARY",
                total_steps=3,
                latency_ms=4200.0,
                gate_rejections=0,
                cache_hits=1,
                output_mode="CONCLUSIVE",
                verifier_repairs=1,
                llm_calls=4,
                llm_tokens_in=500_000,
                llm_tokens_out=20_000,
                prompt_cache_hit_tokens=250_000,
                effort_tier=effort_tier,
                turn_status="COMPLETED",
            )
            return {
                "status": "COMPLETED",
                "analysis_id": aid,
                "report": {
                    "analysis_id": aid,
                    "direct_answer": "核心指标 {{claim:c1}}",
                    "direct_answer_template": "核心指标 {{claim:c1}}",
                    "chat_summary": "核心指标 {{claim:c1}}",
                    "rendered_markdown": "核心指标 -73.0 dBm",
                    "verified_claims": [
                        {
                            "claim_id": "c1",
                            "artifact_id": "art_1",
                            "metric_path": "sql.usrRsrp_lin",
                            "value": -73.0,
                            "unit": "dBm",
                            "claim_text": "usrRsrp 线性功率均值",
                            "provenance_kind": "sandbox_sql",
                            "sample_size": 200,
                        }
                    ],
                    "boundary_and_gaps": [],
                    "premise_verdicts": [],
                },
                "artifacts": [],
            }

    monkeypatch.setattr(hrun, "InternalLLMClient", _FakeLiveLLM)
    monkeypatch.setattr(hrun, "SRSOrchestrator", _FakeOrch)

    # Run 2 cases with tiny max_cost_rmb=0.5 so case 1 triggers real cost > 0.5 and halts before case 2!
    out = hrun.run_holdout_benchmark(
        mode="live",
        case_selector="BT-01,BT-02",
        max_cost_rmb=0.5,
        cache_dir=tmp_path / "holdout_cache",
    )
    summary = out["summary"]
    assert summary["total_cases_planned"] == 2
    assert summary["total_cases_run"] == 1
    assert summary["budget_circuit_breaker_triggered"] is True
    assert summary["total_llm_calls"] == 4
    assert summary["total_verifier_repairs"] == 1
    assert summary["total_tokens_in"] == 500_000
    assert summary["total_tokens_out"] == 20_000
    assert summary["total_cache_hit_tokens"] == 250_000
    assert summary["total_cost_rmb"] > 0.5


# ---------------------------------------------------------------------------
# Gate 6 UI: Provenance 2.0 >12 Default Collapse & Zero transition: all
# ---------------------------------------------------------------------------


def test_v57_ui_provenance_strip_collapse_and_css_hygiene() -> None:
    html = (REPO_ROOT / "src/srs_agent/app/static/index.html").read_text(encoding="utf-8")
    css = (REPO_ROOT / "src/srs_agent/app/static/styles.css").read_text(encoding="utf-8")

    assert "PROVENANCE_STRIP_COLLAPSE_LIMIT = 12" in html
    assert 'data-action="toggle-prov-strip"' in html
    assert "+${overflowCnt} 项展开" in html
    assert '"收起"' in html
    assert "is-overflow" in html
    assert "is-collapsed" in html

    assert ".report-provenance-chips.is-collapsed .claim-prov-chip.is-overflow" in css
    assert ".prov-expand-btn" in css
    assert not re.search(r"transition\s*:\s*all\b", css), "styles.css must contain zero `transition: all`"
