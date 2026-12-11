"""Batch 1 + Batch 2 因果深挖端到端回归测试套件（V-35）。

覆盖：
1. 单用户双频同射频拉远导致单小区 TA 突变（18→74）而对照小区平稳（16）的合成数据集；
2. 全列预筛捕获未映射内部列（dbgAgcGain，位于 26+ 填充列之后，验证已解除 [:24] 截断）；
3. 双小区 DiD 差分对照区分 common_drift_threshold_gap（usrRsrp/preSinr）与 cell_exclusive_jump（dbgAgcGain/postTaErr）；
4. Lead-Lag 识别 preSinr/usrRsrp 为 LEADING（先于突变约 10 帧）与 postTaErr 为 LAGGING（滞后 5 帧）；
5. 1D 非线性阈值规则挖掘出强 Lift 门限且目标小区先越阈、对照小区未越阈；
6. 离散标志核查（bwpReConfigFlag 未翻转）与 v_l1_srs_arrays 数组级切片（cheReliaRho 骤降）；
7. 声明式领域因果图确认 H1_LINK_BUDGET_THRESHOLD_COLLAPSE 并证伪 H4/H5/H6，且 Round-2 严格有界 <= 2 轮；
8. 同步多面板 causal_coupling 图表规约与 HTML 渲染；
9. SRSOrchestrator.run_turn 端到端路由、图表挂载、零幻觉核验（0 违规）及受控 {{claim:id}} LLM 合成与越界裸数字自动回退。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.intent_router import parse_intent_two_stage
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.waveform import extract_causal_coupling_series, scan_co_moving_metrics
from srs_agent.knowledge.causal_graph import (
    evaluate_causal_hypotheses,
    find_causal_graph_for_metric,
)
from srs_agent.reporting.chart_html import render_chart_html
from srs_agent.reporting.chart_spec import build_causal_coupling_chart_spec
from srs_agent.schemas import SessionDatasetMount
from srs_agent.tools.registry import ToolRuntime
from srs_agent.verifier import render_and_verify_direct_answer, verify_claims_against_artifacts

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _write_dual_cell_move_away_csv(csv_path: Path) -> Path:
    """生成单用户双频同射频拉远单小区 TA 突变合成 CSV（含 26 个前置填充列、未映射列 dbgAgcGain/postTaErr、离散标志与数组列）。"""
    filler_cols = [f"extraDbgCol{i:02d}" for i in range(1, 27)]
    header_cols = [
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "l2PhyCellInst",
        "domainFlag",
        "frmNum",
        "subFrmNum",
        "slotId",
        "crnti",
        "logicCellId",
        "ueLayerNum",
        "srsAntNum",
        "bwpId",
        "bwpReConfigFlag",
        "codeUsrSpfFlag",
        "resourceDtxStatus",
        "compFlag",
        "freqUserRbNum",
        "resourceId",
        "symIdx",
        "taValue",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        *filler_cols,
        "dbgAgcGain",
        "postTaErr",
        "cheReliaRho[0]",
        "cheReliaRho[1]",
        "cheReliaRho[2]",
        "cheReliaRho[3]",
    ]
    rows = [",".join(header_cols)]
    tti = 1
    base_sec = 1 * 3600 + 34 * 60 + 0  # 01:34:00

    for idx in range(80):
        frm = 100 + idx
        sec_tot = base_sec + (idx // 2)
        hh, rem = divmod(sec_tot, 3600)
        mm, ss = divmod(rem, 60)
        ms = 0 if (idx % 2 == 0) else 500
        wt = f"{hh:02d}:{mm:02d}:{ss:02d}.{ms:03d}"

        if idx < 20:
            # 稳定基线阶段（cell_101 初始比 cell_302 低 6 dB）
            rsrp_101, sinr_101 = -88.0, 16.0
            rsrp_302, sinr_302 = -82.0, 22.0
        elif idx < 38:
            # 拉远衰落阶段：两小区同步以 -0.70 dB/帧衰落，cell_101 在 idx=38（突变前 10 帧）率先跌入低门限区
            step = idx - 20
            rsrp_101 = round(-88.0 - 0.70 * step, 2)
            sinr_101 = round(16.0 - 0.70 * step, 2)
            rsrp_302 = round(-82.0 - 0.70 * step, 2)
            sinr_302 = round(22.0 - 0.70 * step, 2)
        else:
            # 远端边缘平台阶段（含约 10 帧 TA 滤波滞后）：cell_101 持续处于门限以下，cell_302 仍位于门限以上
            rsrp_101, sinr_101 = -101.0, 3.0
            rsrp_302, sinr_302 = -94.5, 9.5

        ta_101 = 18 if idx < 48 else 74
        ta_302 = 16
        # 未映射内部列 dbgAgcGain：仅在 cell_101 突变窗内剧烈跳变（cell_exclusive_jump）
        agc_101 = 40.0 if idx < 48 else 68.0
        agc_302 = 40.0
        # 滞后反应列 postTaErr：在 TA 突变（idx=48）之后 5 帧（idx=53）才阶跃响应（LAGGING）
        err_101 = 0.0 if idx < 53 else 35.0
        err_302 = 0.0
        # 信道估计可靠性数组 cheReliaRho：cell_101 在突变后骤降，cell_302 平稳
        rho_101 = 29500 if idx < 48 else 14000
        rho_302 = 29800

        fillers = [str(10 + (j % 3)) for j in range(26)]

        # Cell 101 (target_cell -> 101_1)
        rows.append(
            ",".join(
                [
                    str(tti),
                    "2026/10/11",
                    wt,
                    "1",
                    "0",
                    str(frm),
                    "6",
                    "0",
                    "1001",
                    "101",
                    "2",
                    "4",
                    "0",
                    "0",
                    "1",
                    "0",
                    "0",
                    "272",
                    "0",
                    "0",
                    str(ta_101),
                    str(rsrp_101),
                    str(sinr_101),
                    "-118.0",
                    *fillers,
                    str(agc_101),
                    str(err_101),
                    str(rho_101),
                    str(rho_101 - 200),
                    str(rho_101 - 100),
                    str(rho_101 - 300),
                ]
            )
        )
        tti += 1

        # Cell 302 (peer_cell -> 302_2)
        rows.append(
            ",".join(
                [
                    str(tti),
                    "2026/10/11",
                    wt,
                    "2",
                    "0",
                    str(frm),
                    "6",
                    "0",
                    "1001",
                    "302",
                    "2",
                    "4",
                    "0",
                    "0",
                    "1",
                    "0",
                    "0",
                    "272",
                    "0",
                    "0",
                    str(ta_302),
                    str(rsrp_302),
                    str(sinr_302),
                    "-118.0",
                    *fillers,
                    str(agc_302),
                    str(err_302),
                    str(rho_302),
                    str(rho_302 - 100),
                    str(rho_302 - 50),
                    str(rho_302 - 150),
                ]
            )
        )
        tti += 1

    csv_path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    return csv_path


def _build_duckdb_with_arrays_view() -> tuple[duckdb.DuckDBPyConnection, set[str]]:
    """构造含 v_l1_srs_valid（40+ 列）与 v_l1_srs_arrays（cheReliaRho LIST 列）的内存 DuckDB，用于直接单元测试因果引擎与画图序列抽取。"""
    con = duckdb.connect(":memory:")
    filler_defs = ", ".join(f"extraDbgCol{i:02d} DOUBLE" for i in range(1, 27))
    con.execute(
        f"""
        CREATE TABLE v_l1_srs_valid (
            record_id BIGINT,
            file_row_id BIGINT,
            dataset_id VARCHAR,
            cell_key VARCHAR,
            wall_time VARCHAR,
            frmNum INTEGER,
            radio_slot BIGINT,
            crnti INTEGER,
            bwpId INTEGER,
            bwpReConfigFlag INTEGER,
            codeUsrSpfFlag INTEGER,
            resourceDtxStatus INTEGER,
            compFlag INTEGER,
            ueLayerNum INTEGER,
            srsAntNum INTEGER,
            freqUserRbNum INTEGER,
            taValue DOUBLE,
            usrRsrp DOUBLE,
            preSinr DOUBLE,
            srsUeNiDb DOUBLE,
            {filler_defs},
            dbgAgcGain DOUBLE,
            postTaErr DOUBLE
        )
        """
    )
    con.execute(
        """
        CREATE TABLE v_l1_srs_arrays (
            record_id BIGINT,
            cheReliaRho DOUBLE[]
        )
        """
    )

    rid = 1
    for idx in range(80):
        frm = 100 + idx
        slot = frm * 20
        sec_tot = 1 * 3600 + 34 * 60 + (idx // 2)
        hh, rem = divmod(sec_tot, 3600)
        mm, ss = divmod(rem, 60)
        ms = 0 if (idx % 2 == 0) else 500
        wt = f"{hh:02d}:{mm:02d}:{ss:02d}.{ms:03d}"

        if idx < 20:
            rsrp_101, sinr_101 = -88.0, 16.0
            rsrp_302, sinr_302 = -82.0, 22.0
        elif idx < 38:
            step = idx - 20
            rsrp_101 = round(-88.0 - 0.70 * step, 2)
            sinr_101 = round(16.0 - 0.70 * step, 2)
            rsrp_302 = round(-82.0 - 0.70 * step, 2)
            sinr_302 = round(22.0 - 0.70 * step, 2)
        else:
            rsrp_101, sinr_101 = -101.0, 3.0
            rsrp_302, sinr_302 = -94.5, 9.5

        ta_101 = 18.0 if idx < 48 else 74.0
        ta_302 = 16.0
        agc_101 = 40.0 if idx < 48 else 68.0
        agc_302 = 40.0
        err_101 = 0.0 if idx < 53 else 35.0
        err_302 = 0.0
        rho_101 = [29500.0, 29300.0, 29400.0, 29200.0] if idx < 48 else [14000.0, 13800.0, 13900.0, 13700.0]
        rho_302 = [29800.0, 29700.0, 29750.0, 29650.0]
        fillers = [float(10 + (j % 3)) for j in range(26)]

        placeholders = ", ".join(["?"] * (20 + 26 + 2))
        con.execute(
            f"INSERT INTO v_l1_srs_valid VALUES ({placeholders})",
            [
                rid, rid, "ds_syn", "101_1", wt, frm, slot, 1001, 0, 0, 1, 0, 0, 2, 4, 272,
                ta_101, rsrp_101, sinr_101, -118.0, *fillers, agc_101, err_101,
            ],
        )
        con.execute("INSERT INTO v_l1_srs_arrays VALUES (?, ?)", [rid, rho_101])
        rid += 1

        con.execute(
            f"INSERT INTO v_l1_srs_valid VALUES ({placeholders})",
            [
                rid, rid, "ds_syn", "302_2", wt, frm, slot, 1001, 0, 0, 1, 0, 0, 2, 4, 272,
                ta_302, rsrp_302, sinr_302, -118.0, *fillers, agc_302, err_302,
            ],
        )
        con.execute("INSERT INTO v_l1_srs_arrays VALUES (?, ?)", [rid, rho_302])
        rid += 1

    avail = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
    return con, avail


def test_causal_engine_dual_cell_move_away_deep_dive() -> None:
    """验证 Batch 1 因果引擎：全列预筛、双小区 DiD、Lead-Lag、1D 阈值规则、离散翻转与 v_l1_srs_arrays 数组切片。"""
    con, avail = _build_duckdb_with_arrays_view()
    try:
        res = scan_co_moving_metrics(
            con,
            "taValue",
            available_cols=avail,
            dataset_id="ds_syn",
            scs_khz=30,
        )
    finally:
        con.close()

    # 1) 自动定位目标突变小区与平稳对照小区
    assert res["mode"] == "co_moving_scan"
    assert res["primary_metric"] == "taValue"
    assert res["target_cell"] == "101_1"
    assert res["peer_cell"] == "302_2"
    assert res["anchor_before"] == pytest.approx(18.0, abs=1.0)
    assert res["anchor_after"] == pytest.approx(74.0, abs=1.0)

    # 2) 全列 DuckDB 预筛（解除 [:24] 截断）：捕获位于 26 个填充列之后的未映射内部列 dbgAgcGain
    assert res["scanned_metric_count"] >= 30
    co_names = {c["metric"] for c in res["co_moving_metrics"]}
    assert "dbgAgcGain" in co_names, f"未映射内部列 dbgAgcGain 未被全列预筛捕获: {co_names}"

    # 3) 双小区 DiD 区分 common_drift_threshold_gap vs cell_exclusive_jump
    did_by_m = {d["metric"]: d for d in res["did_comparison"]}
    assert "preSinr" in did_by_m or "usrRsrp" in did_by_m
    gap_metrics = [
        m for m in ("preSinr", "usrRsrp")
        if m in did_by_m and did_by_m[m]["did_pattern"] == "common_drift_threshold_gap"
    ]
    assert gap_metrics, f"RSRP/SINR 应被判为 common_drift_threshold_gap，实际: {did_by_m}"
    for gm in gap_metrics:
        assert did_by_m[gm]["pre_gap"] < -3.0  # cell_101 初始低 6 dB
    assert "dbgAgcGain" in did_by_m
    assert did_by_m["dbgAgcGain"]["did_pattern"] == "cell_exclusive_jump"

    # 4) Lead-Lag 排序：preSinr / usrRsrp 为 LEADING，postTaErr 为 LAGGING
    ll_by_m = {x["metric"]: x for x in res["lead_lag_analysis"]}
    leading_ok = [
        m for m in ("preSinr", "usrRsrp")
        if m in ll_by_m and ll_by_m[m]["temporal_role"] == "LEADING" and (ll_by_m[m]["onset_lead_frames"] or 0) > 0
    ]
    assert leading_ok, f"preSinr/usrRsrp 应识别为 LEADING，实际: {ll_by_m}"
    assert "postTaErr" in ll_by_m, f"滞后指标 postTaErr 缺失: {ll_by_m}"
    assert ll_by_m["postTaErr"]["temporal_role"] == "LAGGING"
    assert (ll_by_m["postTaErr"]["onset_lead_frames"] or 0) < 0

    # 5) 1D 阈值规则挖掘：强 Lift、目标小区早于事件越阈、对照小区未越阈
    thr_by_m = {t["metric"]: t for t in res["threshold_rules"]}
    link_rules = [thr_by_m[m] for m in ("preSinr", "usrRsrp") if m in thr_by_m]
    assert link_rules, f"未检出 preSinr/usrRsrp 阈值规则: {res['threshold_rules']}"
    best_r = link_rules[0]
    assert best_r["direction"] == "<"
    assert best_r["lift"] >= 1.5
    assert best_r["p_anomaly_triggered"] >= 0.7
    assert best_r["target_crossed_before_event"] is True
    assert best_r["peer_crossed"] is False

    # 6) 离散标志核查：bwpReConfigFlag 在事件窗内未翻转
    disc_by_m = {d["metric"]: d for d in res["discrete_flips"]}
    assert "bwpReConfigFlag" in disc_by_m
    assert disc_by_m["bwpReConfigFlag"]["flipped"] is False

    # 7) v_l1_srs_arrays 数组级切片检出 cheReliaRho 在 cell_101 骤降
    arr_by_m = {a["metric_name"]: a for a in res["array_metric_changes"]}
    assert "cheReliaRho" in arr_by_m, f"v_l1_srs_arrays cheReliaRho 变化未检出: {res['array_metric_changes']}"
    assert arr_by_m["cheReliaRho"]["source"] == "v_l1_srs_arrays"
    assert arr_by_m["cheReliaRho"]["target_delta"] < -5000.0


def test_causal_graph_confirmation_falsification_and_bounded_round2() -> None:
    """验证 Batch 2 领域因果图：确认 H1、证伪 H4/H5/H6，并验证 Round-2 严格有界（<= 2 轮）。"""
    con, avail = _build_duckdb_with_arrays_view()
    try:
        coup = scan_co_moving_metrics(con, "taValue", available_cols=avail, dataset_id="ds_syn", scs_khz=30)
    finally:
        con.close()

    graph = find_causal_graph_for_metric("taValue", knowledge_dir=KNOWLEDGE_DIR)
    assert graph is not None and graph["id"] == "ta_anomaly_causal_graph"

    eval_r1 = evaluate_causal_hypotheses(graph, coup, round2_evidence=None)
    by_id = {h["id"]: h for h in eval_r1["evaluated_hypotheses"]}
    assert by_id["H1_LINK_BUDGET_THRESHOLD_COLLAPSE"]["status"] == "CONFIRMED"
    assert eval_r1["top_hypothesis"]["id"] == "H1_LINK_BUDGET_THRESHOLD_COLLAPSE"
    assert by_id["H4_BWP_OR_SRS_CONFIG_FLIP"]["status"] == "FALSIFIED"
    assert by_id["H5_INTERFERENCE_NI_SPIKE"]["status"] == "FALSIFIED"
    assert by_id["H6_REACCESS_OR_CRNTI_TRANSIENT"]["status"] == "FALSIFIED"

    # 构造不完整 Round-1 证据以触发 should_run_round2=True，再传入 round2_evidence 验证强制终止（<= 2 轮）
    partial_r1 = {
        "primary_metric": "taValue",
        "target_cell": "101_1",
        "peer_cell": "302_2",
        "co_moving_metrics": [],
        "did_comparison": [],
        "lead_lag_analysis": [],
        "threshold_rules": [],
        "discrete_flips": [],
        "array_metric_changes": [],
    }
    eval_ambig = evaluate_causal_hypotheses(graph, partial_r1, round2_evidence=None)
    assert eval_ambig["followup_plan"]["should_run_round2"] is True
    assert eval_ambig["followup_plan"]["focus_metrics"]

    eval_after_r2 = evaluate_causal_hypotheses(graph, partial_r1, round2_evidence=partial_r1)
    assert eval_after_r2["followup_plan"]["should_run_round2"] is False


def test_causal_coupling_chart_spec_and_html_render(tmp_path: Path) -> None:
    """验证 extract_causal_coupling_series -> build_causal_coupling_chart_spec -> render_chart_html 同步多面板图表链路。"""
    con, avail = _build_duckdb_with_arrays_view()
    try:
        coup = scan_co_moving_metrics(con, "taValue", available_cols=avail, dataset_id="ds_syn", scs_khz=30)
        ll_map = {x["metric"]: x for x in coup["lead_lag_analysis"]}
        did_map = {x["metric"]: x for x in coup["did_comparison"]}
        bundle = extract_causal_coupling_series(
            con,
            primary_metric="taValue",
            target_cell=coup["target_cell"],
            event_frame_seq=coup["event_frame_seq"],
            top_metrics=["preSinr", "usrRsrp", "dbgAgcGain"],
            peer_cell=coup["peer_cell"],
            window_frames=100,
            max_points=400,
            threshold_info=coup["threshold_rules"],
            dataset_id="ds_syn",
            scs_khz=30,
            available_cols=avail,
            lead_lag_map=ll_map,
            did_map=did_map,
        )
    finally:
        con.close()

    assert bundle["primary_metric"] == "taValue"
    assert len(bundle["coupled_series"]) == 3
    assert any(m["kind"] == "primary_jump" for m in bundle["markers"])

    spec = build_causal_coupling_chart_spec(
        bundle,
        title="taValue 双小区拉远因果同步堆叠图",
        subtitle="H1 链路预算门限坍塌",
        artifact_id="art_test_cc",
    )
    cb = spec.children_breakdown or {}
    assert cb.get("mode") == "causal_coupling"
    assert len(cb.get("panels") or []) == 4
    assert len(spec.series) >= 6  # 目标小区 + 对照小区
    assert len(spec.mark_lines) >= 4  # 贯穿 4 个子图的竖虚线

    html_out = tmp_path / "causal_coupling.html"
    html_str = render_chart_html(spec, html_out)
    assert html_out.exists()
    assert "axisPointer" in html_str
    assert "dataZoom" in html_str
    assert "taValue 双小区拉远因果同步堆叠图" in html_str


def test_e2e_orchestrator_dual_cell_causal_deep_dive_and_verifier(tmp_path: Path) -> None:
    """端到端测试 SRSOrchestrator.run_turn：路由、同步图表挂载、5 节零幻觉因果报告、0 核验违规与有界轮次。"""
    csv_p = _write_dual_cell_move_away_csv(tmp_path / "NR_SRS_dual_cell_move_away.csv")
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset(
        [str(csv_p)],
        settings=settings,
        db=rt.db,
        dataset_id="ds_move_away",
        display_name="单用户双频拉远TA突变测试集",
    )
    sess = rt.db.create_session("双小区拉远因果深挖会话")
    rt.db.mount_dataset(
        SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE")
    )

    orch = SRSOrchestrator(rt)

    # 验证两类自然语言表述均稳定路由至 METRIC_COUPLING
    q_main = "单用户两小区拉远，一个小区TA突变另一小区不变，还有什么指标关键变化，是什么导致了变化，进一步挖掘关系"
    q_variant = "单用户两个小区拉远，一个小区TA突变另一个小区不变，还有什么指标关键变化，是什么导致了变化，进一步挖掘关系"
    for q_chk in (q_main, q_variant):
        parsed = parse_intent_two_stage(
            q_chk,
            datasets=[ds],
            mounts=rt.db.get_session(sess.session_id).mounted_datasets,
            playbooks=orch.playbooks,
            catalog=rt.catalog,
        )
        assert parsed.primary_intent.value == "METRIC_COUPLING", f"路由错误: {q_chk} -> {parsed.primary_intent}"

    res = orch.run_turn(session_id=sess.session_id, question=q_main)
    assert res["status"] == "COMPLETED", res
    assert res["intent"]["primary_intent"] == "METRIC_COUPLING"
    assert res["report"]["output_mode"] == "CONCLUSIVE", res["report"]["boundary_and_gaps"]

    # 校验元数据与轮次严格有界 <= 2
    meta = res.get("metadata") or {}
    assert meta.get("hypothesis_rounds") in (1, 2)
    assert meta.get("causal_graph_id") == "ta_anomaly_causal_graph"
    assert meta.get("causal_chart_artifact_id") is not None

    # 校验同步多面板 causal_coupling 图表产物已挂载且 HTML/Spec 均落盘
    chart_art_id = meta["causal_chart_artifact_id"]
    chart_ref = next((a for a in res["artifacts"] if a["artifact_id"] == chart_art_id), None)
    assert chart_ref is not None
    assert chart_ref["chart_html_path"] and Path(chart_ref["chart_html_path"]).exists()
    assert chart_ref["chart_spec_path"] and Path(chart_ref["chart_spec_path"]).exists()
    spec_json = json.loads(Path(chart_ref["chart_spec_path"]).read_text(encoding="utf-8"))
    assert (spec_json.get("children_breakdown") or {}).get("mode") == "causal_coupling"

    # 校验结构化报告覆盖全部 5 大因果深挖维度与 H1 确认 / H4-H6 证伪
    ans = res["report"]["direct_answer"]
    assert "双小区 DiD 差分对照" in ans
    assert "Lead-Lag" in ans
    assert "非线性阈值触发规则" in ans
    assert "离散状态/配置与数组级指标变化" in ans
    assert "领域假设检验与证伪结论" in ans
    assert "H1_LINK_BUDGET_THRESHOLD_COLLAPSE" in ans
    assert "CONFIRMED" in ans
    assert "FALSIFIED" in ans
    assert "dbgAgcGain" in ans

    # 二次独立调用 verifier.py 确认 0 违规
    art_objs = {
        a["artifact_id"]: rt.load_artifact(a["artifact_id"])
        for a in res["artifacts"]
    }
    art_map = {k: v for k, v in art_objs.items() if v is not None}
    from srs_agent.schemas import VerifiedClaim

    v_claims = [VerifiedClaim.model_validate(c) for c in res["report"]["verified_claims"]]
    assert verify_claims_against_artifacts(v_claims, art_map) == []
    _, ans_errs = render_and_verify_direct_answer(res["report"]["direct_answer_template"], v_claims)
    assert ans_errs == [], f"核验器检出违规: {ans_errs}"


def test_e2e_orchestrator_round2_strictly_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证当 Round-1 未收敛触发 Round-2 定向复扫时，编排器严格执行且仅执行 2 轮（绝不死循环）。"""
    csv_p = _write_dual_cell_move_away_csv(tmp_path / "NR_SRS_round2_bound.csv")
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_r2", display_name="Round2有界测试")
    sess = rt.db.create_session("Round2有界会话")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    from srs_agent.agent import graph as graph_mod

    orig_eval = graph_mod.evaluate_causal_hypotheses
    eval_calls = 0

    def _force_round2_once(graph: dict[str, Any], coupling_result: dict[str, Any], round2_evidence: dict[str, Any] | None = None) -> dict[str, Any]:
        nonlocal eval_calls
        eval_calls += 1
        out = orig_eval(graph, coupling_result, round2_evidence=round2_evidence)
        if round2_evidence is None:
            # 模拟首轮需要追加定向核查以触发 Round-2
            out["followup_plan"] = {
                "should_run_round2": True,
                "focus_metrics": ["usrRsrp", "preSinr", "srsUeNiDb"],
                "focus_arrays": ["cheReliaRho"],
                "check_discrete": ["bwpReConfigFlag"],
                "reason": "模拟首轮待补定向核查",
            }
        else:
            # Round-2 结束后即使被调用方再看，evaluate_causal_hypotheses 也强制 should_run_round2=False
            assert out["followup_plan"]["should_run_round2"] is False
        return out

    monkeypatch.setattr(graph_mod, "evaluate_causal_hypotheses", _force_round2_once)

    orch = SRSOrchestrator(rt)
    res = orch.run_turn(
        session_id=sess.session_id,
        question="单用户两小区拉远，一个小区TA突变另一小区不变，还有什么指标关键变化，是什么导致了变化，进一步挖掘关系",
    )
    assert res["status"] == "COMPLETED"
    assert res["report"]["output_mode"] == "CONCLUSIVE"
    assert eval_calls == 2
    assert (res.get("metadata") or {}).get("hypothesis_rounds") == 2


def test_controlled_llm_causal_synthesis_fallback_and_accept(tmp_path: Path) -> None:
    """验证受控 {{claim:id}} LLM 因果合成：
    1) 当模拟 LLM 输出未经核验的裸数字（99.9）时，被 verifier 拦截并无缝回退至确定性 Markdown 报告（0 违规 CONCLUSIVE）；
    2) 当模拟 LLM 严格仅使用合法 {{claim:cX}} 占位符时，直接通过核验并采纳（llm_synthesis_used=True）。
    """
    csv_p = _write_dual_cell_move_away_csv(tmp_path / "NR_SRS_llm_synth.csv")
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_llm_s", display_name="受控LLM合成测试")
    sess = rt.db.create_session("受控LLM因果合成会话")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    q = "单用户两小区拉远，一个小区TA突变另一小区不变，还有什么指标关键变化，是什么导致了变化，进一步挖掘关系"

    # Case 1: 模拟 LLM 夹带未核验裸数字（123.45）-> 必须被 verifier 拦截并无缝回退确定性报告
    class _HallucinatingLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt:
                return {"primary_intent": "METRIC_COUPLING", "confidence": 0.95}
            payload = json.loads(user_prompt)
            c0 = payload["claim_table"][0]["claim_id"]
            return {
                "report_markdown": (
                    f"**一、双小区 DiD 差分对照**\n"
                    f"- 锚点 `taValue` 异常跳变（{{{{claim:{c0}}}}}），模型臆测内部增益偏差达到 123.45 dB 触发失锁。"
                )
            }

    orch_bad = SRSOrchestrator(rt, llm_client=_HallucinatingLLM())  # type: ignore[arg-type]
    res_bad = orch_bad.run_turn(session_id=sess.session_id, question=q)
    assert res_bad["status"] == "COMPLETED"
    assert res_bad["report"]["output_mode"] == "CONCLUSIVE"
    meta_bad = res_bad.get("metadata") or {}
    assert meta_bad.get("llm_synthesis_used") is False
    fb_bad = str(meta_bad.get("llm_synthesis_fallback_reason") or "")
    assert "verifier_rejected" in fb_bad or "bare_number_rejected" in fb_bad
    assert "123.45" not in res_bad["report"]["direct_answer"]
    assert "双小区 DiD 差分对照" in res_bad["report"]["direct_answer"]
    assert "H1_LINK_BUDGET_THRESHOLD_COLLAPSE" in res_bad["report"]["direct_answer"]

    # Case 2: 模拟合规 LLM 严格仅用 {{claim:cX}} 占位符 -> 0 违规通过并采纳
    class _CompliantClaimLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt:
                return {"primary_intent": "METRIC_COUPLING", "confidence": 0.96}
            payload = json.loads(user_prompt)
            c0 = payload["claim_table"][0]["claim_id"]
            c1 = payload["claim_table"][1]["claim_id"]
            return {
                "report_markdown": (
                    "**一、双小区 DiD 差分对照**\n"
                    f"- 目标小区锚点 `taValue` 由 {{{{claim:{c0}}}}} 跳变至 {{{{claim:{c1}}}}}，对照小区保持平稳。\n\n"
                    "**五、领域假设检验与证伪结论（可能成因假设）**\n"
                    "- 综合 DiD、Lead-Lag 与阈值规则，确认 `H1_LINK_BUDGET_THRESHOLD_COLLAPSE` 为主因，已排除配置翻转与突发底噪。"
                )
            }

    orch_ok = SRSOrchestrator(rt, llm_client=_CompliantClaimLLM())  # type: ignore[arg-type]
    res_ok = orch_ok.run_turn(session_id=sess.session_id, question=q)
    assert res_ok["status"] == "COMPLETED"
    assert res_ok["report"]["output_mode"] == "CONCLUSIVE"
    meta_ok = res_ok.get("metadata") or {}
    assert meta_ok.get("llm_synthesis_used") is True
    assert "18.0" in res_ok["report"]["direct_answer"]
    assert "74.0" in res_ok["report"]["direct_answer"]
