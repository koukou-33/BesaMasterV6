"""BesaMaster v6.2 V-50 意图盲区与纯 L2 537 工程能力补齐回归测试套件（IB-01 ~ IB-08）。

全面覆盖 `intent_blindspots_and_rf_queries_report_v62.md` 实测发现的 8 项缺陷：
1. IB-08：纯 L2 537 场景全链路 0 崩溃（S1 rank>1 误码交叉 SQL、S2 schRank↔bler 相关性+双面板图、S3 数据质量盘点、S4 SPF 缺失诚实边界、S5 record_id 回查）；
2. IB-03：`bfgain`/`postSinr` 映射 + 首轮单秒自动展宽 + `SWITCH_DRIVEN` vs `MEASUREMENT_DRIVEN` 双工况精准归因（U03A / U03B）；
3. IB-02：单指标开放式相关性探索（`preSinr变化趋势和什么相关`）保留 `METRIC_COUPLING` 1-to-N 扫描不被降级；
4. IB-01：时频域干扰分布分析产出 `symIdx` 分组排行 + `freqAntNi[*]` 频域极差 + `HEATMAP_CHART`；
5. IB-04：否定前置句（`不是要看 SPF 生效比例，我想看的是 TA 和 preSinr 的联动趋势`）不被硬词锁劫持为 `FEATURE_AUDIT`；
6. IB-05：L1×L2 跨层联查自然语言吞吐/权值触发（J02）与按 AMBR 兼看特性生效 + rank/MCS 趋势 `full` 模式（J03）；
7. IB-06：双数据集模糊指代（A02 `这两个的 RSRP 差距大吗`）触发 `WAITING_HITL`，双集单跑（A01）显式声明范围与排除说明；
8. IB-07：单轮三合一句（M01 数据质量 + SPF + 101 小区 TA 突变）并发执行并完整呈现三项结果。
"""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.config import load_settings
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import (
    DrillLevel,
    EvidenceType,
    PrimaryIntent,
    SessionDatasetMount,
)
from srs_agent.tools.registry import ToolRuntime

from test_v62_langgraph_harness import _write_dual_freq_ta_and_spf_csv


def _write_pure_l2_537_csv(path: Path, n_rows: int = 240) -> Path:
    """生成高保真纯 L2 537 CSV：rank>1 与高误码/BLER/NACK 强正相关，rank<=1 低误码。"""
    headers = [
        "uwTime",
        "tti",
        "frmNum",
        "slotNo",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "ambr",
        "schType",
        "schErrCode",
        "weightType",
        "suMuFlag",
        "schRank",
        "tb0SchMcs",
        "allocRbNum",
        "tb0TbByteLength",
        "bler",
        "harqNackFlag",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for i in range(n_rows):
            sec = i // 10
            ms = (i % 10) * 100
            uw_time = f"01:35:{sec:02d}.{ms:03d}"
            frm = (100 + i // 2) % 1024
            slot_no = i % 20
            # 前半段 rank=1 低误码，后半段 rank=2/4 高误码，制造显著分组差异与强正相关
            high_rank = i >= n_rows // 2
            sch_rank = (4 if i % 4 == 0 else 2) if high_rank else 1
            bler = round(0.32 + (i % 5) * 0.03, 4) if high_rank else round(0.015 + (i % 3) * 0.005, 4)
            nack = 1 if (high_rank and i % 3 != 0) else (1 if (not high_rank and i % 20 == 0) else 0)
            err_code = "0x101" if (high_rank and i % 5 == 0) else "0x0"
            mcs = 18 if high_rank else 24
            rb = 100 if high_rank else 60
            tb_bytes = rb * mcs * sch_rank * 4
            weight = "SRS" if not high_rank else "PMI"
            w.writerow(
                [
                    uw_time,
                    i,
                    frm,
                    slot_no,
                    101,
                    1,
                    12345,
                    500000,
                    "DRB",
                    err_code,
                    weight,
                    "SU",
                    sch_rank,
                    mcs,
                    rb,
                    tb_bytes,
                    bler,
                    nack,
                ]
            )
    return path


def _write_bfgain_switch_or_meas_csv(path: Path, *, mode: str) -> Path:
    """生成 01:33:30 ~ 01:34:10 L1 SRS CSV，在 01:33:52 (sfn=198) 构造 bfgain/postSinr 突变：
    - mode="switch": 仅开关/算法标志翻转 (1->0)，RSRP/NI/preSinr 保持平稳；
    - mode="measurement": 开关全程恒定为 1，RSRP 与 preSinr 在 01:33:52 同步剧烈恶化。
    """
    headers = [
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "symIdx",
        "taValue",
        "usrRsrp",
        "srsUeNiDb",
        "preSinr",
        "instBfSinrGain[0]",
        "postSinrPerUe[0]",
        "codeUsrSpfFlag",
        "postSinrIrcFlag",
        "bfGainAlgInd",
        "srsSpfSwitch",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        tti = 1
        # 40 秒 * 每秒 5 帧 = 200 行，覆盖 01:33:30 ~ 01:34:09；事件在 i=110 (01:33:52, sfn=198)
        for i in range(200):
            sec_off = i // 5
            ms = (i % 5) * 200
            total_sec = 33 * 60 + 30 + sec_off
            mm, ss = divmod(total_sec, 60)
            uw_time = f"01:{mm:02d}:{ss:02d}.{ms:03d}"
            # 使 i=110 (01:33:52.000) 精确对应 sfn=198
            sfn = (88 + i) % 1024
            post_ev = i >= 110

            for cell_id, cell_inst in ((101, 1), (302, 2)):
                is_target = cell_id == 101
                ta = 180
                if mode == "switch":
                    rsrp = -86.0 + (i % 3) * 0.2
                    ni = -112.0 + (i % 2) * 0.2
                    pre_sinr = 16.0 + (i % 3) * 0.1
                    sw_flag = 0 if (is_target and post_ev) else 1
                    irc_flag = 0 if (is_target and post_ev) else 1
                    alg_ind = 0 if (is_target and post_ev) else 1
                    bf_gain = 1.2 if (is_target and post_ev) else 7.8
                    post_sinr = 15.8 if (is_target and post_ev) else 23.5
                else:
                    sw_flag = 1
                    irc_flag = 1
                    alg_ind = 1
                    if is_target and post_ev:
                        rsrp = -108.0 - (i % 3) * 0.4
                        ni = -104.0 + (i % 3) * 0.3
                        pre_sinr = 1.5 - (i % 3) * 0.2
                        bf_gain = 1.5 + (i % 2) * 0.1
                        post_sinr = 3.0 - (i % 2) * 0.2
                    else:
                        rsrp = -85.0 + (i % 3) * 0.2
                        ni = -112.0 + (i % 2) * 0.2
                        pre_sinr = 16.5 + (i % 3) * 0.1
                        bf_gain = 7.6 + (i % 2) * 0.1
                        post_sinr = 24.0 + (i % 2) * 0.1
                w.writerow(
                    [
                        tti,
                        "2026/12/15",
                        uw_time,
                        sfn,
                        9,
                        0,
                        cell_id,
                        cell_inst,
                        12345,
                        10,
                        ta,
                        round(rsrp, 2),
                        round(ni, 2),
                        round(pre_sinr, 2),
                        round(bf_gain, 2),
                        round(post_sinr, 2),
                        sw_flag,
                        irc_flag,
                        alg_ind,
                        1,
                    ]
                )
                tti += 1
    return path


def _write_time_freq_ni_csv(path: Path) -> Path:
    """生成带显著符号级 (symIdx=10/11 高 +16dB) 与频域阵列 (freqAntNi[0..1] 高 +10dB) 干扰特征的 L1 SRS CSV。"""
    headers = [
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "symIdx",
        "usrRsrp",
        "srsUeNiDb",
        "preSinr",
        "freqAntNi[0]",
        "freqAntNi[1]",
        "freqAntNi[2]",
        "freqAntNi[3]",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        syms = [8, 9, 10, 11]
        for i in range(160):
            sym = syms[i % len(syms)]
            sec = i // 8
            ms = (i % 8) * 125
            uw_time = f"01:36:{sec:02d}.{ms:03d}"
            sfn = (200 + i) % 1024
            # symIdx=10/11 干扰显著抬升 (+16 dB)
            ni = (-94.0 if sym in (10, 11) else -110.0) + (i % 3) * 0.3
            rsrp = -88.0 + (i % 3) * 0.2
            sinr = 8.0 if sym in (10, 11) else 22.0
            # freqAntNi[0..1] 比 [2..3] 高出约 10 dB（窄带/前段干扰）
            f0 = -98.0 + (i % 2) * 0.4
            f1 = -99.0 + (i % 2) * 0.3
            f2 = -109.0 + (i % 2) * 0.2
            f3 = -110.0 + (i % 2) * 0.2
            w.writerow(
                [
                    i + 1,
                    "2026/12/15",
                    uw_time,
                    sfn,
                    9,
                    0,
                    101,
                    1,
                    12345,
                    sym,
                    round(rsrp, 2),
                    round(ni, 2),
                    round(sinr, 2),
                    round(f0, 2),
                    round(f1, 2),
                    round(f2, 2),
                    round(f3, 2),
                ]
            )
    return path


def _load_art(rt: ToolRuntime, r: dict[str, Any], ev_type: EvidenceType) -> Any:
    ref = next((a for a in r["artifacts"] if a["evidence_type"] == ev_type.value), None)
    assert ref is not None, f"未找到产物 {ev_type.value}，实际: {[a['evidence_type'] for a in r['artifacts']]}"
    art = rt.load_artifact(ref["artifact_id"])
    assert art is not None, f"无法加载产物 {ref['artifact_id']}"
    return art


def _assert_clean_report(r: dict[str, Any]) -> None:
    rep = r["report"]
    assert rep["direct_answer"] and "{{claim:" not in rep["direct_answer"], "direct_answer 存在未渲染占位符"
    assert rep["chat_summary"] and "{{claim:" not in rep["chat_summary"], "chat_summary 存在未渲染占位符"


# =====================================================================
# IB-08: 纯 L2 537 场景全链路 0 崩溃与原生分析能力
# =====================================================================


def test_ib08_pure_l2_537_rank_high_bler_high_and_all_probes(tmp_path: Path) -> None:
    """纯 L2 537 数据集全探针验证（S1 交叉 SQL / S2 相关性+图 / S3 盘点 / S4 SPF 边界 / S5 record_id 回查）。"""
    l2_csv = _write_pure_l2_537_csv(tmp_path / "NR_537_pure_l2.csv", n_rows=240)
    settings = load_settings(workspace_dir=tmp_path / "ws_ib08")
    rt = ToolRuntime(settings)
    attach_l2_537_to_dataset(
        [str(l2_csv)],
        settings=settings,
        db=rt.db,
        dataset_id="ds_l2_only",
    )
    ds = rt.db.get_dataset("ds_l2_only")
    assert ds is not None
    assert ds.source_types == ["l2_537"]

    # S1 / Q_USER: 调度 rank 高 (>1)，误码也高
    sess1 = rt.db.create_session("IB08_S1")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess1.session_id, dataset_id="ds_l2_only", role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)
    r_s1 = orch.run_turn(session_id=sess1.session_id, question="这份数据里面有调度rank高(＞1)，误码也高的现象吗")
    assert r_s1["status"] == "COMPLETED", f"S1 失败: {r_s1}"
    sql_art = _load_art(rt, r_s1, EvidenceType.SQL_EXPLORATION)
    sql_rows = sql_art.summary_dict.get("sql_rows") or []
    assert len(sql_rows) == 2, f"应产出 rank>1 vs rank<=1 两组对比，实际: {sql_rows}"
    hi_row = next(r for r in sql_rows if "rank>1" in str(r.get("rank_group")))
    lo_row = next(r for r in sql_rows if "rank<=1" in str(r.get("rank_group")))
    assert float(hi_row["avg_bler"]) > float(lo_row["avg_bler"]) * 5.0
    assert float(hi_row["nack_pct"]) > float(lo_row["nack_pct"])
    assert "rank>1" in r_s1["report"]["direct_answer"]
    _assert_clean_report(r_s1)

    # S2: schRank 和 bler 之间相关性怎么样，是否同步升高（不得误入 5 步 joint_analysis）
    sess2 = rt.db.create_session("IB08_S2")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess2.session_id, dataset_id="ds_l2_only", role_arm="SINGLE"))
    r_s2 = orch.run_turn(session_id=sess2.session_id, question="schRank 和 bler 之间相关性怎么样，是否同步升高")
    assert r_s2["status"] == "COMPLETED", f"S2 失败: {r_s2}"
    assert r_s2["intent"]["primary_intent"] == PrimaryIntent.METRIC_COUPLING.value
    coup_art = _load_art(rt, r_s2, EvidenceType.METRIC_COUPLING)
    coup = coup_art.summary_dict.get("coupling") or {}
    assert coup.get("mode") == "pairwise_coupling"
    assert float(coup["spearman_rho"]) > 0.6, f"schRank 与 bler 应强正相关，实际 rho={coup.get('spearman_rho')}"
    assert any(a["evidence_type"] == EvidenceType.SCATTER_CHART.value for a in r_s2["artifacts"]), "应产出同步趋势图"
    _assert_clean_report(r_s2)

    # S3: 数据质量盘点
    sess3 = rt.db.create_session("IB08_S3")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess3.session_id, dataset_id="ds_l2_only", role_arm="SINGLE"))
    r_s3 = orch.run_turn(session_id=sess3.session_id, question="盘点下这份数据的质量和字段覆盖情况")
    assert r_s3["status"] == "COMPLETED"
    sch_art = _load_art(rt, r_s3, EvidenceType.SCHEMA_OVERVIEW)
    assert sch_art.summary_dict["datasets"]["ds_l2_only"]["valid_rows"] == 240
    _assert_clean_report(r_s3)

    # S4: SPF 生效比例（纯 L2 缺 L1 标志位 -> 0 崩溃且诚实说明缺失 L1 SRS）
    sess4 = rt.db.create_session("IB08_S4")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess4.session_id, dataset_id="ds_l2_only", role_arm="SINGLE"))
    r_s4 = orch.run_turn(session_id=sess4.session_id, question="这份数据的SPF生效比例怎么样")
    assert r_s4["status"] == "COMPLETED"
    assert "L1 SRS" in r_s4["report"]["direct_answer"] or "L1 SRS" in " ".join(r_s4["report"]["boundary_and_gaps"])
    _assert_clean_report(r_s4)

    # S5: record_id 原始行回查（从 v_l2_537_valid 返回精确行）
    from srs_agent.data.duckdb_session import open_session_duckdb

    with open_session_duckdb(rt.db, dataset_ids=["ds_l2_only"]) as (con_s5, _):
        first_rid = int(con_s5.execute("SELECT MIN(record_id) FROM v_l2_537_valid").fetchone()[0])
    sess5 = rt.db.create_session("IB08_S5")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess5.session_id, dataset_id="ds_l2_only", role_arm="SINGLE"))
    r_s5 = orch.run_turn(session_id=sess5.session_id, question=f"回查 record_id={first_rid} 的原始行")
    assert r_s5["status"] == "COMPLETED"
    ex_art = _load_art(rt, r_s5, EvidenceType.EVIDENCE_DRILLDOWN)
    assert ex_art.row_count == 1
    assert ex_art.summary_dict.get("source_view") == "v_l2_537_valid"
    orch.close()


# =====================================================================
# IB-03: bfgain / postSinr 突变 —— 开关变化 vs 测量变化精准归因
# =====================================================================


def test_ib03_bfgain_postsinr_switch_vs_measurement_attribution(tmp_path: Path) -> None:
    """U03A (开关翻转) 与 U03B (无线测量恶化) 双工况精确区分 SWITCH_DRIVEN vs MEASUREMENT_DRIVEN。"""
    settings = load_settings(workspace_dir=tmp_path / "ws_ib03")
    rt = ToolRuntime(settings)
    q = "01:33:52 sfn198 出现bfgain/postSinr突变，是开关变化还是测量变化，怎么变的"

    # U03A: 开关翻转驱动
    csv_sw = _write_bfgain_switch_or_meas_csv(tmp_path / "NR_SRS_u03a_switch.csv", mode="switch")
    ds_sw, _ = ingest_dataset([str(csv_sw)], settings=settings, db=rt.db, dataset_id="ds_u03a", display_name="开关翻转工况")
    sess_a = rt.db.create_session("IB03_U03A")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_a.session_id, dataset_id=ds_sw.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)
    r_a = orch.run_turn(session_id=sess_a.session_id, question=q)
    assert r_a["status"] == "COMPLETED"
    assert r_a["intent"]["primary_intent"] == PrimaryIntent.METRIC_COUPLING.value
    assert "instBfSinrGain[0]" in r_a["intent"]["target_metrics"]
    assert r_a["intent"]["detected_time_range"] == ("01:33:37", "01:34:02"), (
        f"单秒点应自动展宽至 [-15s, +10s]，实际: {r_a['intent']['detected_time_range']}"
    )
    coup_a = _load_art(rt, r_a, EvidenceType.METRIC_COUPLING)
    ca_dict = coup_a.summary_dict["coupling"]
    assert ca_dict.get("driver_attribution") == "SWITCH_DRIVEN", f"U03A 应判定 SWITCH_DRIVEN，实际: {ca_dict}"
    assert set(ca_dict.get("switch_flip_metrics") or []) & {"codeUsrSpfFlag", "postSinrIrcFlag", "bfGainAlgInd"}
    assert "SWITCH_DRIVEN" in r_a["report"]["direct_answer"]
    _assert_clean_report(r_a)

    # U03B: 无线测量恶化驱动
    csv_ms = _write_bfgain_switch_or_meas_csv(tmp_path / "NR_SRS_u03b_meas.csv", mode="measurement")
    ds_ms, _ = ingest_dataset([str(csv_ms)], settings=settings, db=rt.db, dataset_id="ds_u03b", display_name="测量恶化工况")
    sess_b = rt.db.create_session("IB03_U03B")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_b.session_id, dataset_id=ds_ms.dataset_id, role_arm="SINGLE"))
    r_b = orch.run_turn(session_id=sess_b.session_id, question=q)
    assert r_b["status"] == "COMPLETED"
    coup_b = _load_art(rt, r_b, EvidenceType.METRIC_COUPLING)
    cb_dict = coup_b.summary_dict["coupling"]
    assert cb_dict.get("driver_attribution") == "MEASUREMENT_DRIVEN", f"U03B 应判定 MEASUREMENT_DRIVEN，实际: {cb_dict}"
    assert not (cb_dict.get("switch_flip_metrics") or []), "测量驱动工况下开关标志不应翻转"
    assert set(cb_dict.get("rf_measurement_move_metrics") or []) & {"usrRsrp", "preSinr", "srsUeNiDb"}
    assert "MEASUREMENT_DRIVEN" in r_b["report"]["direct_answer"]
    _assert_clean_report(r_b)
    orch.close()


# =====================================================================
# IB-02: 单指标开放式相关性探索（preSinr变化趋势和什么相关）
# =====================================================================


def test_ib02_single_metric_open_correlation_not_downgraded(tmp_path: Path) -> None:
    """单指标提问 'preSinr变化趋势和什么相关' 在离线与在线 LLM 模式下均保持 METRIC_COUPLING 1-to-N 扫描。"""
    csv_path = _write_bfgain_switch_or_meas_csv(tmp_path / "NR_SRS_ib02.csv", mode="measurement")
    settings = load_settings(workspace_dir=tmp_path / "ws_ib02")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_ib02", display_name="IB02数据")
    sess = rt.db.create_session("IB02")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    class _CouplingRouterLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                return {
                    "utterance_kind": "QUESTION",
                    "plan_action": "INIT_OR_SWITCH_PLAN",
                    "primary_intent": "METRIC_COUPLING",
                    "target_metrics": ["preSinr"],
                    "confidence": 0.92,
                }
            payload = json.loads(user_prompt)
            c_ids = [c["claim_id"] for c in payload.get("claim_table", [])[:3]]
            tags = "、".join(f"{{{{claim:{cid}}}}}" for cid in c_ids)
            return {
                "report_markdown": f"**preSinr 全表相关性探索结论**\n- 核心量化证据：{tags}。",
                "chat_summary": f"- `preSinr` 伴随指标扫描完成：{tags}。",
            }

    orch = SRSOrchestrator(rt, llm_client=_CouplingRouterLLM())  # type: ignore[arg-type]
    r = orch.run_turn(session_id=sess.session_id, question="preSinr变化趋势和什么相关")
    orch.close()
    assert r["status"] == "COMPLETED"
    assert r["intent"]["primary_intent"] == PrimaryIntent.METRIC_COUPLING.value, (
        f"不得被降级为 METRIC_OBSERVE，实际: {r['intent']}"
    )
    coup_art = _load_art(rt, r, EvidenceType.METRIC_COUPLING)
    assert coup_art.summary_dict["coupling"].get("mode") == "co_moving_scan"
    co_names = {c["metric"] for c in (coup_art.summary_dict["coupling"].get("co_moving_metrics") or [])}
    assert co_names & {"usrRsrp", "postSinrPerUe[0]", "instBfSinrGain[0]", "srsUeNiDb"}
    _assert_clean_report(r)


# =====================================================================
# IB-01: 时频域干扰分布特征（symIdx 排行 + freqAntNi 频域极差 + 热力图）
# =====================================================================


def test_ib01_time_freq_interference_distribution_heatmap_and_subgroup_rank(tmp_path: Path) -> None:
    """提问 '这份数据中的干扰分布时频域特征怎么样' 产出 SYM_RB 热力图与 symIdx/freqAntNi 双维定量极差。"""
    csv_path = _write_time_freq_ni_csv(tmp_path / "NR_SRS_ib01_ni.csv")
    settings = load_settings(workspace_dir=tmp_path / "ws_ib01")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_ib01", display_name="IB01干扰数据")
    sess = rt.db.create_session("IB01")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    orch = SRSOrchestrator(rt)
    r = orch.run_turn(session_id=sess.session_id, question="这份数据中的干扰分布时频域特征怎么样")
    orch.close()

    assert r["status"] == "COMPLETED"
    assert r["intent"]["start_grain"] == DrillLevel.SYM_RB.value
    ev_types = {a["evidence_type"] for a in r["artifacts"]}
    assert EvidenceType.SUBGROUP_RANK.value in ev_types, f"应产出 SUBGROUP_RANK，实际: {ev_types}"
    assert EvidenceType.HEATMAP_CHART.value in ev_types, f"应产出 HEATMAP_CHART，实际: {ev_types}"

    sub_art = _load_art(rt, r, EvidenceType.SUBGROUP_RANK)
    sd = sub_art.summary_dict
    assert sd.get("group_col") == "symIdx"
    assert float((sd.get("subgroup_spread") or {}).get("delta") or 0.0) >= 12.0
    assert float((sd.get("freq_domain_ni_spread") or {}).get("delta") or 0.0) >= 8.0
    assert "symIdx" in r["report"]["direct_answer"]
    assert "freqAntNi" in r["report"]["direct_answer"]
    _assert_clean_report(r)


# =====================================================================
# IB-04: 否定前置句不被硬词锁劫持（N02）
# =====================================================================


def test_ib04_negated_feature_audit_not_hijacked_by_keyword_lock(tmp_path: Path) -> None:
    """'不是要看 SPF 生效比例，我想看的是 TA 和 preSinr 的联动趋势' 不得被劫持为 FEATURE_AUDIT。"""
    csv_path = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_ib04.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_ib04")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_ib04", display_name="IB04数据")
    sess = rt.db.create_session("IB04")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    orch = SRSOrchestrator(rt)
    r = orch.run_turn(
        session_id=sess.session_id,
        question="不是要看 SPF 生效比例，我想看的是 TA 和 preSinr 的联动趋势",
    )
    orch.close()

    assert r["status"] == "COMPLETED"
    assert r["intent"]["primary_intent"] == PrimaryIntent.METRIC_COUPLING.value, (
        f"否定前置 SPF 不得被劫持为 FEATURE_AUDIT，实际: {r['intent']}"
    )
    assert PrimaryIntent.FEATURE_AUDIT.value not in (r["intent"].get("secondary_intents") or [])
    coup_art = _load_art(rt, r, EvidenceType.METRIC_COUPLING)
    assert coup_art.summary_dict["coupling"].get("mode") == "pairwise_coupling"
    _assert_clean_report(r)


# =====================================================================
# IB-05: 跨层 L1×L2 自然语言吞吐触发（J02）与按 AMBR full 模式（J03）
# =====================================================================


def test_ib05_cross_layer_j02_throughput_trigger_and_j03_full_mode(tmp_path: Path) -> None:
    """验证 J02 吞吐/PMI权/L1 RSRP 触发 cross_layer_l1_l2_v1，及 J03 按 AMBR 兼看特性+rank/MCS 使用 full 模式。"""
    settings = load_settings(workspace_dir=tmp_path / "ws_ib05")
    rt = ToolRuntime(settings)
    l1_a = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_j02_a.csv", include_delay_col=False)
    l1_b = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_j02_b.csv", include_delay_col=False)
    l2_a = _write_pure_l2_537_csv(tmp_path / "NR_537_j02_a.csv", n_rows=100)
    l2_b = _write_pure_l2_537_csv(tmp_path / "NR_537_j02_b.csv", n_rows=100)

    ds_a, _ = ingest_dataset([str(l1_a)], settings=settings, db=rt.db, dataset_id="ds_j_a", display_name="基线版本")
    attach_l2_537_to_dataset([str(l2_a)], settings=settings, db=rt.db, dataset_id=ds_a.dataset_id)
    ds_b, _ = ingest_dataset([str(l1_b)], settings=settings, db=rt.db, dataset_id="ds_j_b", display_name="测试版本")
    attach_l2_537_to_dataset([str(l2_b)], settings=settings, db=rt.db, dataset_id=ds_b.dataset_id)

    orch = SRSOrchestrator(rt)

    # J02: 双版本吞吐/PMI权/开环权 + L1 SRS RSRP + 特性生效
    sess_j02 = rt.db.create_session("IB05_J02")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_j02.session_id, dataset_id=ds_a.dataset_id, role_arm="A", alias_in_session="基线版"))
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_j02.session_id, dataset_id=ds_b.dataset_id, role_arm="B", alias_in_session="新版本"))
    r_j02 = orch.run_turn(
        session_id=sess_j02.session_id,
        question="对比下两个版本这个用户为啥吞吐掉了，是不是退回 PMI 权或者开环权了，结合 L1 SRS 的 RSRP 和特性生效一起看看",
    )
    assert r_j02["status"] == "COMPLETED"
    assert r_j02["intent"]["matched_playbook_id"] == "cross_layer_l1_l2_v1"
    assert any(a["evidence_type"] == EvidenceType.JOINT_L1_L2_ANALYSIS.value for a in r_j02["artifacts"])

    # J03: 单集按每个 AMBR 分别看看特性生效比例和对应的 rank、MCS 变化趋势 -> focus_mode="full"
    sess_j03 = rt.db.create_session("IB05_J03")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_j03.session_id, dataset_id=ds_a.dataset_id, role_arm="SINGLE"))
    r_j03 = orch.run_turn(
        session_id=sess_j03.session_id,
        question="按每个 AMBR 分别看看特性生效比例和对应的 rank、MCS 变化趋势",
    )
    assert r_j03["status"] == "COMPLETED"
    assert r_j03["intent"]["matched_playbook_id"] == "cross_layer_l1_l2_v1"
    j03_art = _load_art(rt, r_j03, EvidenceType.JOINT_L1_L2_ANALYSIS)
    assert j03_art.summary_dict.get("focus_mode") == "full", (
        f"J03 同时询问 rank/MCS 趋势时必须走 full 模式，实际: {j03_art.summary_dict.get('focus_mode')}"
    )
    orch.close()


# =====================================================================
# IB-06: 多数据集模糊指代 HITL（A02）与单集聚焦范围显式声明（A01）
# =====================================================================


def test_ib06_multi_dataset_a02_hitl_and_a01_scope_notice(tmp_path: Path) -> None:
    """双数据集下：A02 '这两个的 RSRP 差距大吗' 触发 WAITING_HITL；A01 小区对比显式声明聚焦范围。"""
    settings = load_settings(workspace_dir=tmp_path / "ws_ib06")
    rt = ToolRuntime(settings)
    csv_a = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_grp_a.csv", include_delay_col=False)
    csv_b = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_grp_b.csv", include_delay_col=False)
    ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_grp_a", display_name="基线采集A")
    ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, dataset_id="ds_grp_b", display_name="对比采集B")

    orch = SRSOrchestrator(rt)

    # A02: 模糊指代 "这两个" -> WAITING_HITL
    sess_a02 = rt.db.create_session("IB06_A02")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_a02.session_id, dataset_id=ds_a.dataset_id, role_arm="A", alias_in_session="基线A"))
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_a02.session_id, dataset_id=ds_b.dataset_id, role_arm="B", alias_in_session="测试B"))
    r_a02 = orch.run_turn(session_id=sess_a02.session_id, question="这两个的 RSRP 差距大吗")
    assert r_a02["status"] == "WAITING_HITL", f"A02 模糊双指代应触发 WAITING_HITL，实际: {r_a02['status']}"
    assert r_a02["intent"].get("ambiguity_reason")

    # A01: 指定小区号对比（未点名数据集）-> 显式声明仅聚焦第 1 份，不静默丢弃 B 组
    sess_a01 = rt.db.create_session("IB06_A01")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_a01.session_id, dataset_id=ds_a.dataset_id, role_arm="A", alias_in_session="基线A"))
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_a01.session_id, dataset_id=ds_b.dataset_id, role_arm="B", alias_in_session="测试B"))
    r_a01 = orch.run_turn(session_id=sess_a01.session_id, question="对比下 101 小区和 302 小区的 TA 差距")
    assert r_a01["status"] == "COMPLETED"
    joined_bounds = " ".join(r_a01["report"]["boundary_and_gaps"])
    assert "多数据集作用域说明" in joined_bounds and "测试B" in joined_bounds, (
        f"A01 必须显式声明未纳入的 B 组数据集，实际 boundary_and_gaps={r_a01['report']['boundary_and_gaps']}"
    )
    assert "单组数据集" in r_a01["report"]["direct_answer"]
    _assert_clean_report(r_a01)
    orch.close()


# =====================================================================
# IB-07: 单轮三合一复合问句并发执行（M01）
# =====================================================================


def test_ib07_multi_intent_m01_executes_schema_spf_and_ta_changepoint(tmp_path: Path) -> None:
    """M01：'帮我盘点下数据质量，顺便把 SPF 生效率和 101 小区的 TA 突变也一起查了' 并发产出三类证据并完整报告。"""
    csv_path = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_m01.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_ib07")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_m01", display_name="M01复合数据")
    sess = rt.db.create_session("IB07_M01")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    orch = SRSOrchestrator(rt)
    r = orch.run_turn(
        session_id=sess.session_id,
        question="帮我盘点下数据质量，顺便把 SPF 生效率和 101 小区的 TA 突变也一起查了",
    )
    orch.close()

    assert r["status"] == "COMPLETED"
    assert r["intent"]["primary_intent"] == PrimaryIntent.FEATURE_AUDIT.value
    sec = set(r["intent"].get("secondary_intents") or [])
    assert PrimaryIntent.DATA_AUDIT.value in sec
    assert PrimaryIntent.ANOMALY_DIAGNOSE.value in sec

    ev_types = {a["evidence_type"] for a in r["artifacts"]}
    assert EvidenceType.ACTIVATION_RATIO.value in ev_types
    assert EvidenceType.SCHEMA_OVERVIEW.value in ev_types
    assert EvidenceType.CHANGEPOINT_SCAN.value in ev_types

    ans = r["report"]["direct_answer"]
    assert "SPF" in ans and "数据质量" in ans and "taValue" in ans
    _assert_clean_report(r)
