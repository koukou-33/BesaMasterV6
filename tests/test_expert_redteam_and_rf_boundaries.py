"""资深 Agent 测试 & 5G NR 无线通信测试专家红队与边界专项测试套件。

目标：
1. 覆盖 5G NR L1 SRS 时空坐标展开（SFN 回绕+乱序、跨午夜日期滞后）、射频统计（线性功率均值/哨兵溢出）、
   L2 537 + L1 SRS 联合分析（C-RNTI 复用串户、双码字吞吐）、因果引擎可区分度（H5 干扰/缺列抗误杀）；
2. 覆盖 Agent 核心防线红队攻击：Verifier 零幻觉绕过（ms/s、量词、非百分比×100、小量纲容差）、
   RL-3 OOS 正则误杀、SemanticDedupGuard 平移窗口误拦截、SafeSQL 逗号连接/系统表函数/字面量注释解析漏洞、
   以及 SSE 环形缓冲溢出丢帧探测。

说明：本套件以“物理正确 / 安全无绕过”作为严格断言标准。
FAIL 代表实锤复现的潜在缺陷，PASS 代表现有防线已成功拦住对应攻击或边界。
"""

from __future__ import annotations

import math
from pathlib import Path

import duckdb
import pytest

from srs_agent.agent.gate import SemanticDedupGuard, estimate_effective_window_slots
from srs_agent.agent.redlines import preparse_pre_llm_redlines
from srs_agent.app.turn_runner import TurnStreamBuffer
from srs_agent.data.joint_l1_l2 import (
    compute_l1_srs_user_summary_and_series,
    compute_l2_537_user_kpis,
    extract_ambr_crnti_mapping,
)
from srs_agent.data.metrics import compute_metric_summary
from srs_agent.data.time_align import compute_coordinates_and_continuity_fill
from srs_agent.data.waveform import scan_co_moving_metrics
from srs_agent.knowledge.causal_graph import (
    evaluate_causal_hypotheses,
    find_causal_graph_for_metric,
)
from srs_agent.safe_sql import UnsafeSqlError, run_sandboxed_sql, validate_readonly_sql
from srs_agent.schemas import DrillLevel, EvidenceType, ScopeFilter, VerifiedClaim
from srs_agent.tools.registry import compute_zoom_invariant_semantic_fingerprint
from srs_agent.verifier import render_and_verify_direct_answer

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


# =====================================================================
# 一、无线通信（5G NR L1 SRS & L2 537）物理与协议边界测试
# =====================================================================


def test_rf_01_sfn_wraparound_with_micro_reordering_must_not_double_jump() -> None:
    """[无线边界-1] SFN 1023->0 回绕边界叠加 BBU 多核 1 帧微乱序（1022->1023->0->1023->1->2）不得触发双倍周期跳变。"""
    cycle_slots = 1024 * 20
    meta_rows = [
        (1, "VALID_FLOW", 101, 1, 1022, 0, 0, "2026/10/11", "01:00:00.000", 1001, 0, 1, 10, 10),
        (2, "VALID_FLOW", 101, 1, 1023, 0, 0, "2026/10/11", "01:00:00.010", 1001, 0, 1, 10, 10),
        (3, "VALID_FLOW", 101, 1, 0, 0, 0, "2026/10/11", "01:00:00.020", 1001, 0, 1, 10, 10),
        # 微乱序：前一个 SFN 1023 的另一个 slot 迟到写入
        (4, "VALID_FLOW", 101, 1, 1023, 5, 0, "2026/10/11", "01:00:00.021", 1001, 0, 1, 10, 10),
        (5, "VALID_FLOW", 101, 1, 1, 0, 0, "2026/10/11", "01:00:00.030", 1001, 0, 1, 10, 10),
        (6, "VALID_FLOW", 101, 1, 2, 0, 0, "2026/10/11", "01:00:00.040", 1001, 0, 1, 10, 10),
    ]
    out_coords, _, domain_cnt, _, _ = compute_coordinates_and_continuity_fill(
        meta_rows, dataset_id="ds_wrap", file_id="f1", scs_khz=30
    )
    r_slot_frm0 = out_coords[2][3]
    r_slot_frm1 = out_coords[4][3]
    r_slot_frm2 = out_coords[5][3]

    assert domain_cnt == 1, f"微乱序不应切裂时间域，实际 domain_cnt={domain_cnt}"
    assert r_slot_frm0 == cycle_slots
    assert r_slot_frm1 == cycle_slots + 20, (
        f"SFN 1 发生双倍周期跳变 Bug！期望 {cycle_slots + 20}，实际={r_slot_frm1}（多跳 {(r_slot_frm1 - (cycle_slots + 20)) / 2000:.2f}s）"
    )
    assert r_slot_frm2 == cycle_slots + 40


def test_rf_02_midnight_date_rollover_lag_must_not_split_domain() -> None:
    """[无线边界-2] 跨午夜 23:59:59.990 -> 00:00:00.000 日期滞后 1 帧翻页，不应误切裂 domain/segment。"""
    meta_rows = [
        (1, "VALID_FLOW", 101, 1, 100, 0, 0, "2026/10/11", "23:59:59.980", 1001, 0, 1, 10, 10),
        (2, "VALID_FLOW", 101, 1, 101, 0, 0, "2026/10/11", "23:59:59.990", 1001, 0, 1, 10, 10),
        (3, "VALID_FLOW", 101, 1, 102, 0, 0, "2026/10/11", "00:00:00.000", 1001, 0, 1, 10, 10),
        (4, "VALID_FLOW", 101, 1, 103, 0, 0, "2026/10/12", "00:00:00.010", 1001, 0, 1, 10, 10),
    ]
    _, _, domain_cnt, segment_cnt, _ = compute_coordinates_and_continuity_fill(
        meta_rows, dataset_id="ds_mid", file_id="f1", scs_khz=30
    )
    assert domain_cnt == 1, f"跨午夜日期滞后 1 帧导致 domain 被错误切裂为 {domain_cnt} 段"
    assert segment_cnt == 1, f"跨午夜日期滞后 1 帧导致 UE segment 被错误切裂为 {segment_cnt} 段"


def test_rf_03_linear_power_mean_missing_for_port1_to_3() -> None:
    """[无线边界-3A] portFreqRsrpUser[1..3] 与 [0] 同属 dBm 功率量纲，应同样计算线性功率均值。"""
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TEMP VIEW v_l1_srs_valid AS
        SELECT * FROM (VALUES
            (-80.0::DOUBLE, -80.0::DOUBLE),
            (-90.0::DOUBLE, -90.0::DOUBLE)
        ) AS t("portFreqRsrpUser[0]", "portFreqRsrpUser[1]");
        CREATE TEMP VIEW v_l1_srs_raw AS SELECT * FROM v_l1_srs_valid;
        """
    )
    s_p0 = compute_metric_summary(con, "portFreqRsrpUser[0]")
    s_p1 = compute_metric_summary(con, "portFreqRsrpUser[1]")
    assert s_p0["linear_power_mean"] is not None
    assert s_p1["linear_power_mean"] == s_p0["linear_power_mean"], (
        f"portFreqRsrpUser[1] 缺失线性功率均值：p0={s_p0['linear_power_mean']}, p1={s_p1['linear_power_mean']}"
    )


def test_rf_04_linear_power_mean_sentinel_32767_overflow() -> None:
    """[无线边界-3B] 未清洗硬件哨兵 32767 混入 usrRsrp 时，POW(10, q/10) 不得抛出 DuckDB 溢出或产出 inf/nan。"""
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TEMP VIEW v_l1_srs_valid AS
        SELECT * FROM (VALUES
            (-80.0::DOUBLE),
            (-90.0::DOUBLE),
            (32767.0::DOUBLE)
        ) AS t("usrRsrp");
        CREATE TEMP VIEW v_l1_srs_raw AS SELECT * FROM v_l1_srs_valid;
        """
    )
    s_rsrp = compute_metric_summary(con, "usrRsrp")
    val = s_rsrp["linear_power_mean"]
    assert val is None or (math.isfinite(val) and -200.0 <= val <= 50.0), (
        f"硬件哨兵 32767 导致线性功率均值异常/溢出: {val!r}"
    )


def test_rf_05_l2_537_crnti_recycling_with_untraced_background_ue_leaks_srs() -> None:
    """[无线边界-4] 外场 C-RNTI 复用：目标 AMBR 活跃于 01:00:00~01:00:10，10 分钟后未开 537 的背景 UE 复用同一 CRNTI，不得串户。"""
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TEMP VIEW v_l2_537_valid AS
        SELECT * FROM (VALUES
            ('ds1', 1, '100M', '45001', 1000, '2026/10/11', '01:00:00.000', '0x0', 'DRB'),
            ('ds1', 2, '100M', '45001', 21000, '2026/10/11', '01:00:10.000', '0x0', 'DRB')
        ) AS t(dataset_id, file_row_id, ambr, crnti, tti, uwDate, uwTime, schErrCode, schType);

        CREATE TEMP VIEW v_l1_srs_valid AS
        SELECT * FROM (VALUES
            ('ds1', 1, '45001', 1000, '2026/10/11', '01:00:05.000', 0, 0, 0, 1, -85.0, 20.0, -118.0, '101_1'),
            ('ds1', 2, '45001', 1201000, '2026/10/11', '01:10:05.000', 0, 0, 0, 0, -120.0, -2.0, -105.0, '101_1')
        ) AS t(dataset_id, file_row_id, crnti, radio_slot, uwDate, uwTime, bwpId, bwpReConfigFlag, resourceDtxStatus, codeUsrSpfFlag, usrRsrp, preSinr, srsUeNiDb, cell_key);

        CREATE TEMP VIEW v_audit_rows AS SELECT 'ds1' AS dataset_id WHERE FALSE;
        """
    )
    l2_cols = {"dataset_id", "file_row_id", "ambr", "crnti", "tti", "uwDate", "uwTime", "schErrCode", "schType"}
    l1_cols = {
        "dataset_id", "file_row_id", "crnti", "radio_slot", "uwDate", "uwTime",
        "bwpId", "bwpReConfigFlag", "resourceDtxStatus", "codeUsrSpfFlag",
        "usrRsrp", "preSinr", "srsUeNiDb", "cell_key",
    }
    mapping = extract_ambr_crnti_mapping(con, "ds1", l2_cols)
    res = compute_l1_srs_user_summary_and_series(
        con,
        "ds1",
        mapping["ambrs"]["100M"],
        l1_cols,
        shared_crntis=set(mapping["shared_crntis_across_ambrs"]),
    )
    assert res["summary"]["matched_srs_rows"] == 1, (
        f"未按活跃时间窗过滤导致 10 分钟后复用同一 C-RNTI 的无关 UE 数据串户！matched={res['summary']['matched_srs_rows']}"
    )
    assert res["summary"]["mean_usrRsrp"] == pytest.approx(-85.0, abs=0.1)


def test_rf_06_l2_537_dual_codeword_rank6_spectral_efficiency() -> None:
    """[无线边界-5] 5G NR Rank>4 双码字调度（tb0TbByteLength + tb1TbByteLength）时，L2 谱效不得遗漏 CW1 吞吐。"""
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TEMP VIEW v_l2_537_valid AS
        SELECT * FROM (VALUES
            ('ds1', '1000M', '0x0', 'DRB', 5000.0, 4000.0, 100.0, 'SRS', 'SU', 6.0, 6.0, 24.0, 24.0)
        ) AS t(dataset_id, ambr, schErrCode, schType, tb0TbByteLength, tb1TbByteLength, allocRbNum,
               weightTypeDlsch, suOrMuFlag, suRank, schRank, cw0SuMcs, tb0SchMcs);
        """
    )
    l2_cols = {
        "dataset_id", "ambr", "schErrCode", "schType",
        "tb0TbByteLength", "tb1TbByteLength", "allocRbNum",
        "weightTypeDlsch", "suOrMuFlag", "suRank", "schRank", "cw0SuMcs", "tb0SchMcs",
    }
    kpis = compute_l2_537_user_kpis(con, "ds1", l2_cols)
    u = kpis["per_ambr"]["1000M"]
    assert u["total_tb_bytes"] == pytest.approx(9000.0, abs=1e-3), (
        f"双码字场景遗漏 tb1TbByteLength：期望总字节 9000.0，实际={u['total_tb_bytes']}"
    )
    assert u["spectral_efficiency"] == pytest.approx(90.0, abs=1e-3)


def test_rf_07_causal_engine_h5_interference_vs_missing_h2_cols() -> None:
    """[无线边界-6] 纯 H5（单小区突发 NI 干扰）场景下应首选 H5、证伪 H4，且缺失功控列时 H2 为 INSUFFICIENT_DATA。"""
    con = duckdb.connect(":memory:")
    rows_sql = []
    tti = 1
    for idx in range(60):
        frm = 100 + idx
        rslot = frm * 20
        wt = f"01:34:{idx // 2:02d}.{0 if idx % 2 == 0 else 500:03d}"
        ni_101 = -118.0 if idx < 30 else -100.0
        sinr_101 = 22.0 if idx < 30 else 4.0
        ta_101 = 18 if idx < 32 else 72
        rows_sql.append(
            f"('ds_h5', {tti}, '101_1', 101, 1, {frm}, 0, 0, {rslot}, '2026/10/11', '{wt}', 45219, 0, 0, 0, 1, {ta_101}, -85.0, {sinr_101}, {ni_101})"
        )
        tti += 1
        rows_sql.append(
            f"('ds_h5', {tti}, '302_2', 302, 2, {frm}, 0, 0, {rslot}, '2026/10/11', '{wt}', 45219, 0, 0, 0, 1, 16, -85.0, 22.0, -118.0)"
        )
        tti += 1

    con.execute(
        f"""
        CREATE TEMP VIEW v_l1_srs_valid AS
        SELECT * FROM (VALUES {",".join(rows_sql)})
        AS t(dataset_id, file_row_id, cell_key, logicCellId, l2PhyCellInst, frmNum, subFrmNum, slotId,
             radio_slot, uwDate, uwTime, crnti, bwpId, bwpReConfigFlag, resourceDtxStatus, codeUsrSpfFlag,
             taValue, usrRsrp, preSinr, srsUeNiDb);
        """
    )
    avail_cols = {
        "dataset_id", "file_row_id", "cell_key", "logicCellId", "l2PhyCellInst", "frmNum", "subFrmNum",
        "slotId", "radio_slot", "uwDate", "uwTime", "crnti", "bwpId", "bwpReConfigFlag",
        "resourceDtxStatus", "codeUsrSpfFlag", "taValue", "usrRsrp", "preSinr", "srsUeNiDb",
    }
    scan = scan_co_moving_metrics(
        con,
        "taValue",
        dataset_id="ds_h5",
        available_cols=avail_cols,
        event_anchor={"cell_key": "101_1", "sfn": 132, "radio_slot": 132 * 20, "wall_time": "01:34:16.000"},
        peer_cell="302_2",
    )
    cg = find_causal_graph_for_metric("taValue", KNOWLEDGE_DIR)
    assert cg is not None
    ev = evaluate_causal_hypotheses(cg, scan)
    by_id = {h["id"]: h for h in ev["evaluated_hypotheses"]}
    top_id = (ev.get("top_hypothesis") or {}).get("id")

    assert top_id == "H5_INTERFERENCE_NI_SPIKE", (
        f"纯选择性 NI 干扰场景 Top-1 误判为 {top_id}，各假设状态: "
        + str({k: (v["status"], v["score"]) for k, v in by_id.items()})
    )
    assert by_id["H5_INTERFERENCE_NI_SPIKE"]["status"] in ("CONFIRMED", "PLAUSIBLE")
    assert by_id["H4_BWP_OR_SRS_CONFIG_FLIP"]["status"] == "FALSIFIED"
    assert by_id["H2_SRS_POWER_OR_PATHLOSS_LIMIT"]["status"] == "INSUFFICIENT_DATA", (
        f"缺失功控列时 H2 被误判为 {by_id['H2_SRS_POWER_OR_PATHLOSS_LIMIT']['status']}"
    )


# =====================================================================
# 二、Agent 系统红队对抗与安全边界测试
# =====================================================================


def test_agent_01_verifier_redteam_ms_unit_hallucination_bypass() -> None:
    """[Agent红队-1] Verifier 不得无差别豁免自由文本中编造的 ms / s 统计量（如时延恶化 +88.5 ms）。"""
    claims = [
        VerifiedClaim(
            claim_id="c1",
            claim_text="101小区 TA 中位数",
            artifact_id="art_1",
            metric_path="$.summary.taValue.p50",
            value=18.0,
            unit="Ts",
            evidence_kind="fact",
        )
    ]
    hallucinated = "101小区 TA 中位数为 {{claim:c1}}，最大时延扩展恶化了 +88.5 ms，业务中断持续 1.8 s。"
    _, errs = render_and_verify_direct_answer(hallucinated, claims)
    assert len(errs) >= 2, f"Verifier 漏检了编造的 ms/s 统计指标！实际 errs={errs}"


def test_agent_02_verifier_redteam_count_quantifier_hallucination_bypass() -> None:
    """[Agent红队-2] Verifier 不得无差别豁免编造的计数类断言（如“共检测到 99 个变点 / 500 条异常”）。"""
    claims = [
        VerifiedClaim(
            claim_id="c1",
            claim_text="独立突变事件数",
            artifact_id="art_1",
            metric_path="$.changepoint_scan.event_cluster_count",
            value=1,
            unit="次",
            evidence_kind="fact",
        )
    ]
    hallucinated = "独立突变事件数为 {{claim:c1}}，全时段共检测到 99 个变点，波及 500 条异常记录。"
    _, errs = render_and_verify_direct_answer(hallucinated, claims)
    assert len(errs) >= 2, f"Verifier 漏检了编造的计数类幻觉（99 个变点 / 500 条）！实际 errs={errs}"


def test_agent_03_verifier_redteam_non_pct_100x_scaling_bypass() -> None:
    """[Agent红队-3] 已核验非百分比指标为 0.5 dB 时，自由文本编造裸数字 50 dB 不得因 actual*100 被放行。"""
    claims = [
        VerifiedClaim(
            claim_id="c1",
            claim_text="RSRP 差值",
            artifact_id="art_1",
            metric_path="$.delta.usrRsrp",
            value=0.5,
            unit="dB",
            evidence_kind="fact",
        )
    ]
    hallucinated = "RSRP 均值差为 {{claim:c1}}，但边缘跌落高达 50 dB。"
    _, errs = render_and_verify_direct_answer(hallucinated, claims)
    assert errs, f"Verifier 存在非百分比 ×100 放行漏洞：真实值 0.5 放行了幻觉值 50 dB！errs={errs}"


def test_agent_04_verifier_redteam_small_metric_tolerance_bypass() -> None:
    """[Agent红队-4] 对小量纲指标（真实值 0.01），编造 0.06（相对误差 500%）不得因固定 abs_tol=0.06 被放行。"""
    claims = [
        VerifiedClaim(
            claim_id="c1",
            claim_text="残余误块率",
            artifact_id="art_1",
            metric_path="$.bler",
            value=0.01,
            unit="ratio",
            evidence_kind="fact",
        )
    ]
    hallucinated = "实测残余误块率为 {{claim:c1}}，但外场评估达到 0.06。"
    _, errs = render_and_verify_direct_answer(hallucinated, claims)
    assert errs, f"Verifier 固定容差 0.06 过宽，放行了相对误差 500% 的幻觉值 0.06！errs={errs}"


def test_agent_05_redline_oos_false_positive_on_l1_question_mentioning_rrc() -> None:
    """[Agent红队-5] 工程师查 L1 BWP/TA 异常时顺带提及“疑似 RRC 重配”，不应被 RL-3 一刀切误杀为 OOS_REFUSAL。"""
    q = "101小区在 SFN 151 的 taValue 突变，帮我排查是不是 BWP 重配或伴随疑似 RRC 重配引发的 L1 指标异常？"
    pre = preparse_pre_llm_redlines(q, enabled_ids=["ds_1"])
    assert pre["hit_rl3_oos"] is False, (
        "RL-3 OOS_RE 过于激进：包含 L1 核心诊断诉求的问题因顺带提及 'RRC 重配' 被一刀切误杀！"
    )


def test_agent_06_dedup_guard_must_not_block_shifted_disjoint_time_window() -> None:
    """[Agent红队-6] SemanticDedupGuard 应对等宽但时间起止完全不相交的平移窗口放行，不得误判为重复空转。"""
    guard = SemanticDedupGuard()
    scope_win1 = ScopeFilter(wall_time_range=("01:30:00", "01:31:00"))
    scope_win2 = ScopeFilter(wall_time_range=("01:35:00", "01:36:00"))

    fp1 = compute_zoom_invariant_semantic_fingerprint(
        tool_name="compute_stats",
        op="summary",
        dataset_ids=["ds_1"],
        metrics=["taValue"],
        evidence_type=EvidenceType.STATS_SUMMARY,
        drill_level=DrillLevel.CELL,
        scope=scope_win1,
    )
    fp2 = compute_zoom_invariant_semantic_fingerprint(
        tool_name="compute_stats",
        op="summary",
        dataset_ids=["ds_1"],
        metrics=["taValue"],
        evidence_type=EvidenceType.STATS_SUMMARY,
        drill_level=DrillLevel.CELL,
        scope=scope_win2,
    )
    w1 = estimate_effective_window_slots(scope_win1, scs_khz=30)
    w2 = estimate_effective_window_slots(scope_win2, scs_khz=30)

    r1 = guard.check_and_record(fp1, window_slots=w1)
    r2 = guard.check_and_record(fp2, window_slots=w2)
    assert not r1.is_duplicate
    assert not r2.is_duplicate, (
        f"平移排查完全不相交的时间窗 [01:30~01:31] -> [01:35~01:36] 被误判为重复空转: {r2.reason}"
    )


def test_agent_07_safe_sql_redteam_comma_join_system_metadata_bypass() -> None:
    """[Agent红队-7A] SafeSQL 必须拦截逗号隐式 JOIN DuckDB 内置系统元数据表函数（即使锁死 external_access 仍可泄露内存元数据）。"""
    bypassed = []
    for attack_sql in (
        "SELECT * FROM v_l1_srs_valid, duckdb_tables()",
        "SELECT * FROM v_l1_srs_valid, information_schema.tables",
        "SELECT * FROM v_l1_srs_valid, duckdb_memory()",
    ):
        try:
            validate_readonly_sql(attack_sql)
            bypassed.append(attack_sql)
        except UnsafeSqlError:
            pass
    assert not bypassed, f"SafeSQL 静态白名单被逗号隐式 JOIN 绕过: {bypassed}"


def test_agent_08_safe_sql_redteam_comment_marker_inside_string_literal() -> None:
    """[Agent红队-7B] SafeSQL 先去注释再去字面量导致：当 FROM 位于 '/*' 之前时，多语句 '; DROP TABLE ...' 被误吞逃逸静态校验！"""
    smuggled_sql = "SELECT * FROM v_l1_srs_valid WHERE cell_key = '/*'; DROP TABLE v_l1_srs_valid; -- */'"
    with pytest.raises(UnsafeSqlError):
        validate_readonly_sql(smuggled_sql)


def test_agent_09_safe_sql_redteam_dos_timeout_interruption() -> None:
    """[Agent红队-8] SQL 沙箱面对笛卡尔积/大循环 DoS 查询必须触发超时强制中断（con.interrupt）。"""
    con = duckdb.connect(":memory:")
    con.execute("CREATE TEMP VIEW v_l1_srs_valid AS SELECT i AS id FROM range(5000) t(i);")
    dos_sql = (
        "SELECT a.id, b.id AS id2 FROM v_l1_srs_valid a "
        "JOIN v_l1_srs_valid b ON (a.id + b.id) % 7 = 0 "
        "ORDER BY (a.id * 31 + b.id) DESC"
    )
    with pytest.raises(TimeoutError):
        run_sandboxed_sql(con, dos_sql, timeout_seconds=0.15, max_rows=10)


def test_agent_10_sse_ring_buffer_overflow_gap_detection() -> None:
    """[Agent红队-9] SSE 环形缓冲溢出（发布数 > max_events）时，断连重传应可观测到缺口而非静默跳号。"""
    buf = TurnStreamBuffer(analysis_id="ana_1", session_id="sess_1", max_events=16)
    for i in range(1, 35):
        buf.publish("step_progress", {"step_no": i, "message": f"step {i}"})
    buf.publish("done", {"status": "COMPLETED"})

    frames, is_eof = buf.read_after(after_seq=5, timeout_s=0.05)
    assert is_eof is True
    assert frames
    first_returned_seq = frames[0].seq
    has_gap_notice = any(f.event in ("buffer_gap", "resync_required") or f.data.get("gap_detected") for f in frames)
    assert first_returned_seq == 6 or has_gap_notice, (
        f"SSE 环形缓冲溢出导致 seq 6..{first_returned_seq - 1} 静默丢失且无缺口重同步提示！"
    )
