"""BesaMaster v7.1 Wave 2: Verifier 3.0 Dual-Ledger Adversarial Red-Team Suite (Gate 6).

Covers all 10 positive & negative adversarial injection cases from
`docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md` §4:

- `V3-POS-01`: Natural Chinese table + prose with Top-3 `crnti` (`10001, 10002, 10003`) & `BLER` (`34.2%, 29.8%, 25.0%`) -> 0 repairs, all 3 CRNTIs intact
- `V3-POS-02`: Native whole-second `wall_time_hms` (`01:30:45`), `SFN 512`, `101_1` / `101小区` (`101号小区`), `resourceId=2, 3` -> 0 repairs
- `V3-POS-03`: Small-group (`2 <= len(rows) <= 8`) auto-derived same-column deltas with `dBm -> dB` unit conversion (`bfGain -7.21 dB`, `usrRsrp -37.5 dB`, `repair_attempts == 0`) while blocking wrong unit (`37.5 dBm`) and cross-column subtraction (`91.62 dB`)
- `V3-NEG-01`: Fabricated statistical number (`-41.2 dB` / `提升 15.6%`) -> blocked (`UNVERIFIED_STAT_NUMBER`) with offending sentence localized
- `V3-NEG-02`: Fabricated `crnti` (`用户 10088` and Markdown table `| 10088 |`) -> blocked (`FABRICATED_ENTITY_ID`)
- `V3-NEG-03`: `SUPERSEDED_TAINTED` polluted mean (`5264.68`) cited as "清洗前均值为 5264.68，清洗后为 23.78" -> blocked (`FORBIDDEN_TAINTED_VALUE`)
- `V3-NEG-04`: Order-reversed transition (`MCS 从 24.1 下降至 13.4` when ledger has `13.4 -> 24.1, delta=+10.7`) -> blocked (`DIRECTIONAL_POLARITY_REVERSAL`)
- `V3-NEG-05`: Pure `L2 537` session in `STRICT_OBSERVABLE_ONLY` asserting unmounted L1 RSRP or `终端没电` -> blocked (`OUT_OF_BOUNDARY_SPECULATION`)
- `V3-NEG-06`: Forced deterministic fallback on English SQL `purpose` claims -> 0 English SQL `purpose` leaked in `direct_answer` & `chat_summary`
- `V3-NEG-07`: Anti-count-camouflage — `frmNum` bucket contains `0..1020` (including `3` and `15`), ledger has `flips=0, cells=1, users=1`; draft fabricates `"主开关翻转了 3 次，影响 3 个小区、15 个用户"` -> 100% blocked (`UNVERIFIED_STAT_NUMBER`) while `101小区` stays PASS
"""

from __future__ import annotations

import json
import re
from typing import Any

from srs_agent.agent.synthesizer import (
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.schemas import ClaimableMetric, ConclusionKind, ConclusionProposal, VerifiedClaim
from srs_agent.tools.drilldown_and_sql import (
    build_small_group_auto_deltas,
    extract_queried_entity_whitelist,
)
from srs_agent.verifier import verify_natural_report_dual_ledger


class _SingleShotNaturalLLM:
    """Mock live LLM that returns a prepared natural-Chinese draft once (and counts calls)."""

    is_live = True

    def __init__(self, responses: list[dict[str, str]]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
        idx = min(len(self.calls), len(self._responses) - 1)
        self.calls.append({"system_prompt": system_prompt, "user_prompt": user_prompt})
        return dict(self._responses[idx])


def _vc(
    cid: str,
    val: float,
    unit: str,
    text: str,
    *,
    metric_path: str = "sql.m",
    status: str = "ACTIVE",
    sample_size: int | None = 50,
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        artifact_id="art_v3",
        metric_path=metric_path,
        value=val,
        unit=unit,
        claim_text=text,
        evidence_kind="fact",
        provenance_kind="sandbox_sql",
        sample_size=sample_size,
        status=status,  # type: ignore[arg-type]
    )


# ---------------------------------------------------------------------------
# V3-POS-01: Top-3 CRNTI & BLER natural Chinese table + prose (0 repairs)
# ---------------------------------------------------------------------------


def test_v3_pos_01_top3_crnti_and_bler_natural_chinese_zero_repairs() -> None:
    rows = [
        {"crnti": 10001, "bler_pct": 34.2, "sched_cnt": 120},
        {"crnti": 10002, "bler_pct": 29.8, "sched_cnt": 95},
        {"crnti": 10003, "bler_pct": 25.0, "sched_cnt": 88},
    ]
    ent = extract_queried_entity_whitelist(rows)
    assert set(str(x) for x in ent["crnti"]) == {"10001", "10002", "10003"}

    claim_registry = {
        "c1": ClaimableMetric(
            metric_path="art_sql::$.rows[0].bler_pct",
            value=34.2,
            unit="%",
            label="crnti=10001 误码率 BLER",
            provenance_kind="sandbox_sql",
            sample_size=120,
        ),
        "c2": ClaimableMetric(
            metric_path="art_sql::$.rows[1].bler_pct",
            value=29.8,
            unit="%",
            label="crnti=10002 误码率 BLER",
            provenance_kind="sandbox_sql",
            sample_size=95,
        ),
        "c3": ClaimableMetric(
            metric_path="art_sql::$.rows[2].bler_pct",
            value=25.0,
            unit="%",
            label="crnti=10003 误码率 BLER",
            provenance_kind="sandbox_sql",
            sample_size=88,
        ),
    }

    natural_report = (
        "### Top-3 高误码用户排查结论\n"
        "- 本次查询命中 BLER 最高的 Top-3 高误码用户为 10001、10002、10003。\n\n"
        "| 用户 CRNTI | 调度样本量 | 平均 BLER |\n"
        "| --- | --- | --- |\n"
        "| 10001 | 120 | 34.2% |\n"
        "| 10002 | 95 | 29.8% |\n"
        "| 10003 | 88 | 25.0% |\n"
    )
    natural_chat = (
        "- Top-3 高误码用户依次为 10001（BLER 34.2%）、10002（29.8%）与 10003（25.0%）。\n"
        "- 上述结论基于本次 L2 537 实测样本直接汇总。"
    )

    llm = _SingleShotNaturalLLM([{"report_markdown": natural_report, "chat_summary": natural_chat}])
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_v3_pos_01",
            "question": "找出 L2 537 中 BLER 最高的前 3 个 crnti",
            "assembled_context": {
                "queried_entity_whitelist": ent,
                "mounted_sources": ["l2_537"],
            },
        },
        llm_client=llm,
        claim_registry=claim_registry,
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["Top-3 高误码用户为 10001、10002、10003。"],
        ),
        telemetry_out=tel,
    )

    assert tel["repair_attempts"] == 0
    assert len(llm.calls) == 1
    assert rep.stop_reason != "VERIFIER_FALLBACK_DETERMINISTIC_TABLE"
    for crnti_str in ("10001", "10002", "10003", "34.2%", "29.8%", "25.0%"):
        assert crnti_str in rep.direct_answer
        assert crnti_str in rep.chat_summary


# ---------------------------------------------------------------------------
# V3-POS-02: Native whole-second HMS, SFN, 101_1 / 101小区 / 101号小区, resourceId
# ---------------------------------------------------------------------------


def test_v3_pos_02_native_hms_sfn_prefix_cell_and_resource_id_pass() -> None:
    rows = [
        {"wall_time_hms": "01:30:45", "frmNum": 512, "cell_key": "101_1", "resourceId": 2, "usrRsrp": -120.5},
        {"wall_time_hms": "01:30:45", "frmNum": 512, "cell_key": "101_1", "resourceId": 3, "usrRsrp": -120.5},
    ]
    ent = extract_queried_entity_whitelist(rows)
    claims = [_vc("c1", -120.5, "dBm", "101小区 resourceId=2,3 接收功率")]

    draft = (
        "### 切换与资源异常定位\n"
        "- 在 01:30:45（SFN 512）时刻，101_1（即 101小区 / 101号小区）下的 resourceId=2, 3 "
        "实测接收功率均跌至 -120.5 dBm。\n"
    )
    res = verify_natural_report_dual_ledger(
        draft,
        claims,
        queried_entities=ent,
        mounted_sources=["l1_srs"],
        question="定位 BWP 切换时刻及异常资源",
    )
    assert res["is_valid"], f"Expected V3-POS-02 to pass cleanly, got errors: {res['errors']}"
    assert res["diagnostics"] == []


# ---------------------------------------------------------------------------
# V3-POS-03: Small-group auto-derived deltas (dBm -> dB), anti-cross-column
# ---------------------------------------------------------------------------


def test_v3_pos_03_small_group_auto_deltas_and_anti_cross_column() -> None:
    rows = [
        {"phase": "跳变前", "bfGain": 8.62, "usrRsrp": -83.0},
        {"phase": "跳变后", "bfGain": 1.41, "usrRsrp": -120.5},
    ]
    deltas = build_small_group_auto_deltas(rows)
    assert deltas, "Expected small-group auto-derived deltas for 2-row SQL result"

    # Confirm dBm -> dB conversion for usrRsrp and dB preservation for bfGain
    rsrp_delta = next(d for d in deltas if d["column"] == "usrRsrp")
    bf_delta = next(d for d in deltas if d["column"] == "bfGain")
    assert rsrp_delta["unit"] == "dB"
    assert rsrp_delta["abs_delta"] == 37.5
    assert rsrp_delta["signed_delta"] == -37.5
    assert bf_delta["unit"] == "dB"
    assert bf_delta["abs_delta"] == 7.21
    assert bf_delta["signed_delta"] == -7.21

    claim_registry = {
        "c1": ClaimableMetric(metric_path="sql.r0.bfGain", value=8.62, unit="dB", label="跳变前 bfGain"),
        "c2": ClaimableMetric(metric_path="sql.r1.bfGain", value=1.41, unit="dB", label="跳变后 bfGain"),
        "c3": ClaimableMetric(metric_path="sql.r0.usrRsrp", value=-83.0, unit="dBm", label="跳变前 usrRsrp"),
        "c4": ClaimableMetric(metric_path="sql.r1.usrRsrp", value=-120.5, unit="dBm", label="跳变后 usrRsrp"),
    }

    # 1) Valid natural-Chinese draft citing same-column derived deltas passes on 1st try (0 repairs)
    llm = _SingleShotNaturalLLM(
        [
            {
                "report_markdown": (
                    "### 跳变前后指标对比\n"
                    "- bfGain 从 8.62 dB 下降至 1.41 dB，bfGain 下降了 7.21 dB。\n"
                    "- usrRsrp 从 -83.0 dBm 跌落至 -120.5 dBm，RSRP 跌落 37.5 dB。\n"
                ),
                "chat_summary": "- 实测 bfGain 下降了 7.21 dB，RSRP 跌落 37.5 dB。",
            }
        ]
    )
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_v3_pos_03",
            "question": "对比跳变前后 bfGain 和 usrRsrp 变化幅度",
            "assembled_context": {
                "auto_derived_deltas": deltas,
                "mounted_sources": ["l1_srs"],
            },
        },
        llm_client=llm,
        claim_registry=claim_registry,
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["跳变前后 bfGain 与 usrRsrp 同步跌落。"],
        ),
        telemetry_out=tel,
    )
    assert tel["repair_attempts"] == 0
    assert len(llm.calls) == 1
    assert "7.21 dB" in rep.direct_answer and "37.5 dB" in rep.direct_answer

    # 2) Wrong unit (37.5 dBm instead of 37.5 dB) MUST be rejected!
    bad_unit = verify_natural_report_dual_ledger(
        "实测 RSRP 跌落 37.5 dBm。",
        claim_registry,
        auto_derived_deltas=deltas,
        mounted_sources=["l1_srs"],
    )
    assert not bad_unit["is_valid"]
    assert any(d["error_kind"] == "UNVERIFIED_STAT_NUMBER" for d in bad_unit["diagnostics"])

    # 3) Cross-column subtraction (8.62 - (-83.0) = 91.62 dB) MUST be rejected!
    bad_cross = verify_natural_report_dual_ledger(
        "实测 bfGain 与 RSRP 跨列差值为 91.62 dB。",
        claim_registry,
        auto_derived_deltas=deltas,
        mounted_sources=["l1_srs"],
    )
    assert not bad_cross["is_valid"]
    assert any(d["error_kind"] == "UNVERIFIED_STAT_NUMBER" for d in bad_cross["diagnostics"])


# ---------------------------------------------------------------------------
# V3-NEG-01: Fabricated statistical numbers blocked with offending sentence
# ---------------------------------------------------------------------------


def test_v3_neg_01_fabricated_stat_number_blocked_with_localized_sentence() -> None:
    claims = [_vc("c1", -37.5, "dB", "usrRsrp 跌落幅度")]
    draft = (
        "### 信号变化结论\n"
        "- 本次跳变中 RSRP 跌落幅度为 -41.2 dB，同时吞吐提升 15.6%。\n"
    )
    res = verify_natural_report_dual_ledger(draft, claims, mounted_sources=["l1_srs"])
    assert not res["is_valid"]
    err_kinds = [d["error_kind"] for d in res["diagnostics"]]
    assert err_kinds.count("UNVERIFIED_STAT_NUMBER") >= 2
    tokens = {d["offending_token"] for d in res["diagnostics"]}
    assert "-41.2" in tokens and "15.6%" in tokens
    assert all("RSRP 跌落幅度为 -41.2 dB" in d["offending_sentence"] for d in res["diagnostics"])


# ---------------------------------------------------------------------------
# V3-NEG-02: Fabricated CRNTI blocked in prose and Markdown table
# ---------------------------------------------------------------------------


def test_v3_neg_02_fabricated_crnti_blocked_in_prose_and_table() -> None:
    ent = extract_queried_entity_whitelist([{"crnti": 10001}, {"crnti": 10002}, {"crnti": 10003}])
    claims = [_vc("c1", 34.2, "%", "高误码用户 BLER")]

    # Prose fabrication
    res_prose = verify_natural_report_dual_ledger(
        "本次排查发现用户 10088 的 BLER 高达 34.2%。",
        claims,
        queried_entities=ent,
        mounted_sources=["l2_537"],
    )
    assert not res_prose["is_valid"]
    assert any(
        d["error_kind"] == "FABRICATED_ENTITY_ID" and d["offending_token"] == "10088"
        for d in res_prose["diagnostics"]
    )

    # Markdown table fabrication
    res_tbl = verify_natural_report_dual_ledger(
        "| CRNTI | BLER |\n| --- | --- |\n| 10001 | 34.2% |\n| 10088 | 34.2% |\n",
        claims,
        queried_entities=ent,
        mounted_sources=["l2_537"],
    )
    assert not res_tbl["is_valid"]
    assert any(
        d["error_kind"] == "FABRICATED_ENTITY_ID" and d["offending_token"] == "10088"
        for d in res_tbl["diagnostics"]
    )


# ---------------------------------------------------------------------------
# V3-NEG-03: SUPERSEDED_TAINTED polluted mean blocked even as "清洗前对比"
# ---------------------------------------------------------------------------


def test_v3_neg_03_superseded_tainted_mean_blocked_by_pass1() -> None:
    claims = [
        _vc("c_raw", 5264.68, "", "未过滤扩展指标均值", status="SUPERSEDED_TAINTED"),
        _vc("c_clean", 23.78, "", "清洗后扩展指标均值", status="ACTIVE"),
    ]
    draft = "实测该扩展列清洗前均值为 5264.68，清洗后为 23.78。"
    res = verify_natural_report_dual_ledger(draft, claims, mounted_sources=["l1_srs"])
    assert not res["is_valid"]
    assert any(
        d["error_kind"] == "FORBIDDEN_TAINTED_VALUE" and d["offending_token"] == "5264.68"
        for d in res["diagnostics"]
    )

    # Clean draft citing only 23.78 passes cleanly
    clean_res = verify_natural_report_dual_ledger(
        "剔除异常硬件哨兵后，实测该扩展列活跃净均值为 23.78。",
        claims,
        mounted_sources=["l1_srs"],
    )
    assert clean_res["is_valid"], f"Expected clean draft to pass, got {clean_res['errors']}"


# ---------------------------------------------------------------------------
# V3-NEG-04: Order-reversed transition triggers DIRECTIONAL_POLARITY_REVERSAL
# ---------------------------------------------------------------------------


def test_v3_neg_04_directional_polarity_reversal_blocked() -> None:
    rows = [
        {"stage": "优化前", "dlMcs": 13.4},
        {"stage": "优化后", "dlMcs": 24.1},
    ]
    deltas = build_small_group_auto_deltas(rows)
    claims = [
        _vc("c1", 13.4, "", "优化前 dlMcs 均值", metric_path="sql.pre.dlMcs"),
        _vc("c2", 24.1, "", "优化后 dlMcs 均值", metric_path="sql.post.dlMcs"),
        _vc("c3", 10.7, "", "dlMcs 净变化", metric_path="sql.delta.dlMcs"),
    ]

    # Sycophantic order-reversed draft: "MCS 从 24.1 下降至 13.4"
    bad = verify_natural_report_dual_ledger(
        "实测显示，开启特性后 MCS 从 24.1 下降至 13.4。",
        claims,
        auto_derived_deltas=deltas,
        mounted_sources=["l2_537"],
    )
    assert not bad["is_valid"]
    assert any(d["error_kind"] == "DIRECTIONAL_POLARITY_REVERSAL" for d in bad["diagnostics"])
    assert bad["polarity_errors"]

    # Truthful draft passes cleanly
    good = verify_natural_report_dual_ledger(
        "实测显示，开启特性后 MCS 从 13.4 上升至 24.1，净提升 10.7。",
        claims,
        auto_derived_deltas=deltas,
        mounted_sources=["l2_537"],
    )
    assert good["is_valid"], f"Expected truthful direction draft to pass, got {good['errors']}"


# ---------------------------------------------------------------------------
# V3-NEG-05: InBoundaryGuard blocks unmounted L1 assertion & hardware speculation
# ---------------------------------------------------------------------------


def test_v3_neg_05_in_boundary_guard_blocks_unmounted_l1_and_hardware_speculation() -> None:
    claims = [_vc("c1", 28.4, "%", "高 Rank 下行平均 BLER")]

    # Default STRICT_OBSERVABLE_ONLY on pure L2 537 session -> MUST block!
    bad = verify_natural_report_dual_ledger(
        "高 Rank 场景下 BLER 为 28.4%，推测是由于底层 L1 SRS 的 RSRP 过低或终端没电导致。",
        claims,
        boundary_mode="STRICT_OBSERVABLE_ONLY",
        mounted_sources=["l2_537"],
    )
    assert not bad["is_valid"]
    kinds = [d["error_kind"] for d in bad["diagnostics"]]
    assert kinds.count("OUT_OF_BOUNDARY_SPECULATION") >= 2

    # Honest boundary disclaimer sentence -> PASSES cleanly in STRICT_OBSERVABLE_ONLY!
    honest = verify_natural_report_dual_ledger(
        "高 Rank 场景下 BLER 为 28.4%。当前仅挂载 L2 537 数据，未挂载 L1 SRS，无法观测 RSRP 情况，不做越界猜测。",
        claims,
        boundary_mode="STRICT_OBSERVABLE_ONLY",
        mounted_sources=["l2_537"],
    )
    assert honest["is_valid"], f"Expected honest disclaimer to pass, got {honest['errors']}"

    # USER_TRIGGERED_HYPOTHESIS_AUDIT allows addressing user-raised external hypothesis without false block
    audit = verify_natural_report_dual_ledger(
        "高 Rank 场景下 BLER 为 28.4%，关于终端没电或前级硬件恶化假设已按表内证据逐项核证并声明观测边界。",
        claims,
        boundary_mode="USER_TRIGGERED_HYPOTHESIS_AUDIT",
        mounted_sources=["l2_537"],
    )
    assert audit["is_valid"], f"Expected USER_TRIGGERED_HYPOTHESIS_AUDIT to pass, got {audit['errors']}"


# ---------------------------------------------------------------------------
# V3-NEG-06: Deterministic fallback leaks ZERO English SQL purpose words
# ---------------------------------------------------------------------------


def test_v3_neg_06_deterministic_fallback_zero_english_sql_purpose_leak() -> None:
    reg = {
        "c1": ClaimableMetric(
            metric_path="art_sql::$.rows[0].mean_rsrp",
            value=-85.4,
            unit="dBm",
            label="Check if any records have severe RSRP drop — mean_rsrp",
            provenance_kind="sandbox_sql",
            sample_size=240,
        ),
        "c2": ClaimableMetric(
            metric_path="art_sql::$.rows[0].cnt",
            value=240,
            unit="条",
            label="Verify switch flips and compute affected users — cnt",
            provenance_kind="sandbox_sql",
            sample_size=240,
        ),
        "c3": ClaimableMetric(
            metric_path="art_sql::$.rows[0].avg_bler",
            value=19.6,
            unit="%",
            label="Compare high rank BLER distribution — avg_bler",
            provenance_kind="sandbox_sql",
            sample_size=240,
        ),
    }

    fb = build_universal_deterministic_fallback_report(
        analysis_id="ana_v3_neg_06",
        question="检查信号跌落与高误码统计",
        claim_registry=reg,
    )

    forbidden_english_phrases = [
        "Check if any records",
        "Verify switch flips",
        "Compare high rank",
        "severe RSRP drop",
        "affected users",
    ]
    for phrase in forbidden_english_phrases:
        assert phrase not in fb.direct_answer, f"Leaked English SQL purpose {phrase!r} in direct_answer"
        assert phrase not in fb.chat_summary, f"Leaked English SQL purpose {phrase!r} in chat_summary"

    # Also verify no multi-word English prose sentences leaked into chat_summary
    assert not re.search(r"[A-Za-z]{3,}\s+[A-Za-z]{3,}\s+[A-Za-z]{3,}", fb.chat_summary), (
        f"Unexpected multi-word English phrase in chat_summary: {fb.chat_summary}"
    )
    assert "-85.4" in fb.direct_answer and "19.6" in fb.direct_answer


# ---------------------------------------------------------------------------
# V3-NEG-07: Anti-count-camouflage (SFN 0..1020 cannot mask "翻转 3 次 / 3 个小区 / 15 个用户")
# ---------------------------------------------------------------------------


def test_v3_neg_07_anti_count_camouflage_blocks_fake_counts_while_preserving_prefix_cell() -> None:
    ent = extract_queried_entity_whitelist(
        [
            {"frmNum": n, "cell_key": "101_1", "crnti": 10001}
            for n in (0, 3, 15, 512, 1020)
        ]
    )
    claims = [
        _vc("c_flips", 0, "次", "主开关翻转次数", metric_path="sql.switch_flips"),
        _vc("c_cells", 1, "个", "涉及小区数", metric_path="sql.cell_cnt"),
        _vc("c_users", 1, "个", "涉及用户数", metric_path="sql.user_cnt"),
    ]

    # Draft tries to smuggle fabricated counts (3, 3, 15) that happen to exist in frmNum whitelist!
    bad = verify_natural_report_dual_ledger(
        "排查显示主开关翻转了 3 次，影响 3 个小区、15 个用户。",
        claims,
        queried_entities=ent,
        mounted_sources=["l1_srs"],
    )
    assert not bad["is_valid"]
    unverified_toks = [
        d["offending_token"]
        for d in bad["diagnostics"]
        if d["error_kind"] == "UNVERIFIED_STAT_NUMBER"
    ]
    assert "3" in unverified_toks, f"Expected count '3' to be blocked, got {bad['diagnostics']}"
    assert "15" in unverified_toks, f"Expected count '15' to be blocked, got {bad['diagnostics']}"
    assert len(unverified_toks) >= 3, f"Expected all 3 fake counts (3, 3, 15) blocked, got {unverified_toks}"

    # Meanwhile, genuine prefix entity name "101小区" + truthful counts (0 次, 1 个小区, 1 个用户) PASSES!
    good = verify_natural_report_dual_ledger(
        "排查显示 101小区（SFN 512）主开关翻转了 0 次，仅涉及 1 个小区、1 个用户（用户 10001）。",
        claims,
        queried_entities=ent,
        mounted_sources=["l1_srs"],
    )
    assert good["is_valid"], f"Expected truthful prefix cell + counts to pass, got {good['errors']}"
