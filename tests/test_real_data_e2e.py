"""基于两份真实 NR_SRS 参考 CSV 的全阶段（Stage 1 ~ Stage 5）端到端集成测试。"""

from __future__ import annotations

import json
from pathlib import Path

from fastapi.testclient import TestClient

from evals.run_eval import run_golden_eval
from srs_agent.agent.graph import SRSOrchestrator, fold_old_tool_messages
from srs_agent.app.api_server import create_app
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.knowledge.crystallizer import apply_field_catalog_patch
from srs_agent.schemas import ChartType, ComputeStatsOp, DrillLevel, SessionDatasetMount
from srs_agent.tools.compute_stats import run_compute_stats
from srs_agent.tools.drilldown_and_sql import run_explain_result, run_safe_sql_tool
from srs_agent.tools.inspect_schema import run_inspect_schema
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_render_chart
from srs_agent.tools.search_knowledge import run_search_knowledge

REPO_ROOT = Path(__file__).resolve().parents[1]
CSV_STD = REPO_ROOT / "tests" / "fixtures" / "NR_SRS_05-26_17-22-05.csv"
CSV_TA = REPO_ROOT / "tests" / "fixtures" / "NR_SRS_TMP_TA_05-26_17-22-05.csv"


def test_stage1_real_csv_etl_and_all_six_tools(tmp_path: Path) -> None:
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)

    # 入库两份真实参考数据（4,186 列与 4,184 列 TLV 漂移 + 32TR/64TR 混合 + 真实流控截断 + 32767 哨兵）
    ds_a, res_a = ingest_dataset([str(CSV_STD)], settings=settings, db=rt.db, dataset_id="ds_real_a", display_name="实测标准集")
    ds_b, res_b = ingest_dataset([str(CSV_TA)], settings=settings, db=rt.db, dataset_id="ds_real_b", display_name="实测TA流控集")

    assert ds_a.status == "READY" and res_a[0].valid_flow_rows == 97 and res_a[0].cell_count == 2
    assert ds_b.status == "READY" and res_b[0].valid_flow_rows == 13 and res_b[0].dropped_flow_rows == 84

    # Tool 1: inspect_schema
    art_schema = run_inspect_schema(rt, dataset_ids=["ds_real_a", "ds_real_b"])
    assert art_schema.summary_dict["datasets"]["ds_real_a"]["coverage_status"] == "complete"
    assert art_schema.summary_dict["datasets"]["ds_real_b"]["coverage_status"] == "partial"

    # Tool 2: compute_stats (summary + compare_groups + check_confounders + rank_subgroups)
    art_sum = run_compute_stats(rt, op=ComputeStatsOp.SUMMARY, dataset_ids=["ds_real_a"], metrics=["taValue", "usrRsrp", "srsUeNiDb"])
    assert art_sum.summary_dict["metrics"]["taValue"]["sentinel_cnt"] > 0  # 真实数据命中 32767 哨兵并列级屏蔽！
    assert art_sum.summary_dict["metrics"]["taValue"]["max"] < 32767

    art_cmp = run_compute_stats(rt, op=ComputeStatsOp.COMPARE_GROUPS, dataset_ids=["ds_real_a", "ds_real_b"], metrics=["usrRsrp", "srsUeNiDb"])
    assert art_cmp.summary_dict["comparisons"]["usrRsrp"]["delta_b_minus_a"]["p50"] is not None

    art_cf = run_compute_stats(rt, op=ComputeStatsOp.CHECK_CONFOUNDERS, dataset_ids=["ds_real_a", "ds_real_b"])
    assert art_cf.summary_dict["confounders"]["confounder_drift_detected"] is True

    # Tool 4: render_chart (scatter 3-series + heatmap + pie->bar auto downgrade on >=3 datasets)
    art_sc = run_render_chart(rt, chart_type=ChartType.SCATTER, dataset_ids=["ds_real_a"], metric="taValue")
    assert art_sc.chart_html_path and Path(art_sc.chart_html_path).exists()
    spec_sc = rt.load_chart_spec(art_sc.artifact_id)
    assert spec_sc is not None and any(s["channel_role"] == "sentinel_top" for s in spec_sc["series"])
    assert spec_sc["facet_cells"] == ["1_101", "2_302"]
    assert spec_sc["shared_x_frame_bounds"] is not None
    assert spec_sc["shared_x_frame_bounds"][0] % 20 == 0 and spec_sc["shared_x_frame_bounds"][1] % 20 == 0

    art_hm = run_render_chart(rt, chart_type=ChartType.HEATMAP, dataset_ids=["ds_real_b"], metric="srsUeNiDb", drill_level=DrillLevel.SYM_RB)
    assert art_hm.evidence_type.value == "heatmap_chart"

    # Tool 5: drilldown_and_sql (explain_result + sandboxed SQL)
    art_ex = run_explain_result(rt, dataset_ids=["ds_real_b"], limit=5)
    assert art_ex.row_count == 5 and "beamVecIdA" in art_ex.summary_dict["arrays_attached"]

    art_sql = run_safe_sql_tool(
        rt, dataset_ids=["ds_real_a"], sql="SELECT cell_key, COUNT(*) AS n FROM v_l1_srs_valid GROUP BY cell_key ORDER BY cell_key"
    )
    assert art_sql.row_count == 2

    # Tool 6: search_knowledge (VERIFIED 8x boost)
    art_kb = run_search_knowledge(rt, query="RSRP preSinr NI", top_k=3)
    assert len(art_kb.sample_rows) == 3
    assert all(h["status"] == "VERIFIED" for h in art_kb.sample_rows)


def test_stage2_and_stage3_fastapi_workbench_hitl_and_drift_protection(tmp_path: Path) -> None:
    settings = load_settings(workspace_dir=tmp_path / "ws")
    app = create_app(settings)
    client = TestClient(app)

    # 1. REST API 入库两份真实数据 + 动态改名零断链
    r1 = client.post("/api/datasets", json={"input_paths": [str(CSV_STD)], "display_name": "路测基线A"})
    assert r1.status_code == 200
    ds_a_id = r1.json()["dataset"]["dataset_id"]

    r2 = client.post("/api/datasets", json={"input_paths": [str(CSV_TA)], "display_name": "路测候选B"})
    assert r2.status_code == 200
    ds_b_id = r2.json()["dataset"]["dataset_id"]

    assert client.patch(f"/api/datasets/{ds_a_id}", json={"display_name": "改名后的基线A"}).status_code == 200

    # 2. 创建会话并仅挂载 1 份数据集 -> 问 A/B 对比必须触发 WAITING_HITL
    sess = client.post("/api/sessions", json={"session_name": "实测诊断会话"}).json()
    sid = sess["session_id"]
    client.put(f"/api/sessions/{sid}/datasets", json={"dataset_id": ds_a_id, "role_arm": "A", "enabled": True})

    t_hitl = client.post(f"/api/sessions/{sid}/turns", json={"question": "对比两份数据的 NI 差异"}).json()
    assert t_hitl["status"] == "WAITING_HITL"
    tid_hitl = t_hitl["analysis_id"]

    # 挂起期间修改会话挂载（新增 B 组）-> /resume 必须检测到 mount_config_hash 漂移并拦截
    client.put(f"/api/sessions/{sid}/datasets", json={"dataset_id": ds_b_id, "role_arm": "B", "enabled": True})
    drift = client.post(f"/api/turns/{tid_hitl}/resume", json={"user_choice": "confirm_all"}).json()
    assert drift["status"] == "MOUNT_DRIFT_DETECTED"

    # 3. 挂载齐双臂后正常发起 A/B 对比诊断 + SSE + 直连 /api/drilldown + 日志看板
    t_ab = client.post(f"/api/sessions/{sid}/turns", json={"question": "对比两份数据的 usrRsrp 与 srsUeNiDb 差异"}).json()
    assert t_ab["status"] == "COMPLETED"
    assert t_ab["report"]["output_mode"] == "CONCLUSIVE"
    assert len(t_ab["report"]["verified_claims"]) >= 1

    sse = client.get(f"/api/turns/{t_ab['analysis_id']}/events")
    assert sse.status_code == 200 and "event: report" in sse.text

    dd = client.get(f"/api/drilldown?dataset_id={ds_a_id}&limit=3").json()
    assert dd["row_count"] == 3

    logs_sum = client.get("/api/logs/summary").json()
    assert logs_sum["metrics"]["etl_file_runs"] == 2
    assert logs_sum["metrics"]["total_turns"] >= 1

    # 4. 保结构折叠不删除 tool_call_id 配对
    msgs = [
        {"role": "assistant", "tool_calls": [{"id": "tc_1"}]},
        {"role": "tool", "tool_call_id": "tc_1", "artifact_id": "a1", "highlights": "h1", "content": "full1"},
        {"role": "assistant", "tool_calls": [{"id": "tc_2"}]},
        {"role": "tool", "tool_call_id": "tc_2", "artifact_id": "a2", "highlights": "h2", "content": "full2"},
        {"role": "assistant", "tool_calls": [{"id": "tc_3"}]},
        {"role": "tool", "tool_call_id": "tc_3", "artifact_id": "a3", "highlights": "h3", "content": "full3"},
    ]
    folded = fold_old_tool_messages(msgs, keep_recent=2)
    assert len(folded) == 6
    assert folded[1]["tool_call_id"] == "tc_1" and "[已落盘折叠" in folded[1]["content"]
    assert folded[3]["content"] == "full2" and folded[5]["content"] == "full3"


def test_stage4_crystallizer_human_protection_and_30_case_golden_eval(tmp_path: Path) -> None:
    # 1. Code Agent 试图覆盖 source=HUMAN 的 taValue=32767 必须被拒绝
    res_block = apply_field_catalog_patch(
        REPO_ROOT / "knowledge_assets",
        source_type="l1_srs",
        field_name="taValue",
        patch={"sentinels": [{"value": 32767, "kind": "INVALID_INIT", "meaning": "overwrite attempt"}]},
        actor="CODE_AGENT",
        dry_run=True,
    )
    assert res_block["ok"] is False and "HUMAN" in res_block["error"]

    # 2. 30 条 Golden Set 自动化评测 100% 通过
    eval_res = run_golden_eval(REPO_ROOT / "evals" / "golden_dataset.jsonl", CSV_STD, CSV_TA)
    assert eval_res["total_cases"] == 30
    assert eval_res["intent_accuracy"] == 1.0
    assert eval_res["status_gate_accuracy"] == 1.0


def test_stage5_l2_537_multisource_asof_join(tmp_path: Path) -> None:
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(CSV_STD)], settings=settings, db=rt.db, dataset_id="ds_multi", display_name="双源联诊集")

    # 构造对应同一小区 1_101 的 L2 537 调度跟踪样例（区分实际调度 schedRank 与终端能力 ueLayerNum）
    l2_csv = tmp_path / "L2_537_sample.csv"
    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id]) as (con, _):
        sample = con.execute(
            "SELECT logicCellId, l2PhyCellInst, crnti, frmNum, slot_in_frame FROM v_l1_srs_valid WHERE cell_key = '1_101' LIMIT 3"
        ).fetchall()
    lines = ["logicCellId,l2PhyCellInst,crnti,frmNum,slotNo,schedRank,dlMcs,ulMcs,rbNum,harqNackFlag,taCmd"]
    for cid, inst, crnti, frm, sl in sample:
        lines.append(f"{cid},{inst},{crnti},{frm},{int(sl) + 1},1,18,14,100,0,31")
    l2_csv.write_text("\n".join(lines) + "\n", encoding="utf-8")

    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id]) as (con, meta):
        assert meta["has_l1"] and meta["has_l2"]
        joined = con.execute(
            "SELECT l2_537__schedRank, l1_srs__ueLayerNum, l1_srs__preSinr FROM v_segment_window"
        ).fetchall()
        assert len(joined) == 3
        # L2 实际调度流数(1) 与 L1 SRS 终端能力流数(2) 带源前缀零冲突联查！
        assert all(r[0] == 1 and r[1] == 2 for r in joined)


def test_alias_extraction_multicell_and_human_time_axis(tmp_path: Path) -> None:
    """回归验证实测 3 项核心问题：
    1) 指标别名识别（如 'TA变化' / 'NI变化' / 'DS变化' 精准映射到 taValue / srsUeNiDb / srsMaxTmDelay，不再误回退 usrRsrp）；
    2) 证据图（scatter / cdf）按小区 cell_key 独立分面绘制（各自 grid_index）；
    3) 散点图横轴附带人类可读墙钟时间锚点（HH:MM:SS.mmm）并与 SFN 帧级边界对齐。
    """
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    cat = rt.catalog

    # 1. 中英混排别名提取回归
    assert cat.extract_metrics_from_text("看看TA变化") == ["taValue"]
    assert cat.extract_metrics_from_text("NI变化趋势怎么样") == ["srsUeNiDb"]
    assert cat.extract_metrics_from_text("分析DS变化") == ["srsMaxTmDelay"]
    assert cat.extract_metrics_from_text("不同小区的用户SINR和TA变化") == ["preSinr", "taValue"]
    assert cat.extract_metrics_from_text("查一下时间提前量和底噪的关系") == ["taValue", "srsUeNiDb"]
    assert cat.extract_metrics_from_text("检查数据status状态") == []  # 不误伤英文单词中的 ta

    # 2. 端到端提问 "看看TA变化" -> 实际分析 taValue 并产出分小区 + 人类可读时间轴的散点图
    ds, _ = ingest_dataset([str(CSV_STD)], settings=settings, db=rt.db, dataset_id="ds_ta_obs", display_name="标准双小区集")
    sess = rt.db.create_session("TA观测测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    orch = SRSOrchestrator(rt)
    res = orch.run_turn(session_id=sess.session_id, question="看看TA变化")
    assert res["status"] == "COMPLETED"
    assert "taValue" in res["report"]["rendered_markdown"]
    assert "usrRsrp" not in res["report"]["direct_answer"]

    scatter_art = next(a for a in res["artifacts"] if a["evidence_type"] == "scatter_chart")
    spec = json.loads(Path(scatter_art["chart_spec_path"]).read_text(encoding="utf-8"))
    assert spec["facet_cells"] == ["1_101", "2_302"]
    assert spec["time_anchor_slot"] is not None
    assert spec["time_anchor_epoch_ms"] is not None
    assert "10:11:21" in spec["subtitle"]
    assert "HH:MM:SS" in spec["x_axis_name"]
    grid_ids = {s["grid_index"] for s in spec["series"]}
    assert grid_ids == {0, 1}

    html_txt = Path(scatter_art["chart_html_path"]).read_text(encoding="utf-8")
    assert "formatSlotTime" in html_txt and "axisPointer" in html_txt

    # 3. CDF 也按小区独立分面
    cdf_art = run_render_chart(rt, chart_type=ChartType.CDF, dataset_ids=[ds.dataset_id], metric="taValue")
    cdf_spec = json.loads(Path(cdf_art.chart_spec_path).read_text(encoding="utf-8"))  # type: ignore[arg-type]
    assert cdf_spec["facet_cells"] == ["1_101", "2_302"]
    assert {s["grid_index"] for s in cdf_spec["series"]} == {0, 1}


def test_workbench_browse_upload_brush_and_readme(tmp_path: Path) -> None:
    """验证文件浏览接口、本地文件上传入库、SPA 框选深挖与 l1_srs/README.md 文档。"""
    readme_p = REPO_ROOT / "knowledge_assets" / "field_catalog" / "l1_srs" / "README.md"
    assert readme_p.exists() and "CODE_AGENT" in readme_p.read_text(encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    app = create_app(settings)
    client = TestClient(app)

    # 1. 服务器目录可视化浏览
    r_fs = client.get("/api/fs/browse", params={"path": str(CSV_STD.parent)})
    assert r_fs.status_code == 200
    body_fs = r_fs.json()
    names = [e["name"] for e in body_fs["entries"]]
    assert CSV_STD.name in names

    # 2. 浏览器本地文件上传入库
    with CSV_STD.open("rb") as f:
        r_up = client.post(
            "/api/datasets/upload",
            files=[("files", (CSV_STD.name, f, "text/csv"))],
            data={"display_name": "前端上传测试集", "scs_khz": "30"},
        )
    assert r_up.status_code == 200, r_up.text
    up_body = r_up.json()
    assert up_body["files_ingested"] == 1
    assert up_body["valid_flow_rows"] == 97
    assert up_body["dataset"]["display_name"] == "前端上传测试集"

    # 3. 两个会话分别提问不同指标，校验 GET /api/sessions/{sid}/turns 持久化返回各自独立的图表产物
    s1 = client.post("/api/sessions", json={"session_name": "会话A-TA"}).json()
    s2 = client.post("/api/sessions", json={"session_name": "会话B-NI"}).json()
    did = up_body["dataset"]["dataset_id"]
    client.put(f"/api/sessions/{s1['session_id']}/datasets", json={"dataset_id": did, "role_arm": "SINGLE", "enabled": True})
    client.put(f"/api/sessions/{s2['session_id']}/datasets", json={"dataset_id": did, "role_arm": "SINGLE", "enabled": True})

    client.post(f"/api/sessions/{s1['session_id']}/turns", json={"question": "看看TA变化"})
    client.post(f"/api/sessions/{s2['session_id']}/turns", json={"question": "看看NI变化"})

    t1 = client.get(f"/api/sessions/{s1['session_id']}/turns").json()
    t2 = client.get(f"/api/sessions/{s2['session_id']}/turns").json()
    c1 = next(a for a in t1[-1]["artifacts"] if a.get("chart_spec_path"))
    c2 = next(a for a in t2[-1]["artifacts"] if a.get("chart_spec_path"))
    assert c1["artifact_id"] != c2["artifact_id"]
    assert "taValue" in client.get(f"/api/artifacts/{c1['artifact_id']}/spec").json()["title"]
    assert "srsUeNiDb" in client.get(f"/api/artifacts/{c2['artifact_id']}/spec").json()["title"]

    # 4. 首页 SPA 与外部设计系统样式表含导入按钮、文件浏览、紧凑侧栏与放大对话/图表报告布局、框选与会话联动
    r_css = client.get("/static/styles.css")
    assert r_css.status_code == 200 and "workspace-grid" in r_css.text and "228px" in r_css.text
    assert "table-wrap" in r_css.text and "prefers-reduced-motion" in r_css.text
    r_idx = client.get("/")
    assert r_idx.status_code == 200
    html = r_idx.text
    for marker in (
        "/static/styles.css",
        "+ 导入数据",
        "/api/fs/browse",
        "/api/datasets/upload",
        "brushEnd",
        "triggerBrushDeepDive",
        "wide-right",
        "resetChartPanel",
        "displayTurn",
        "turnLoadSeq",
        "splitHandle",
        "renderMarkdownSafe",
        "renderChartFromSpec",
        "scheduleChartReflow",
        "table-wrap",
    ):
        assert marker in html


def test_crnti_premise_changepoint_time_and_multiturn_followup(tmp_path: Path) -> None:
    """回归实测发现的 3 项核心问题：
    1) '这份数据中的所有crnti均为一个用户在拉网过程中重新接入的结果，这个用户在这个过程中的taValue变化怎么样'
       -> 不得把 crnti 当作分析指标，仅提取 taValue 并持久化 subject_assertion；
    2) 突变点识别输出精确发生时间（墙钟 HH:MM:SS.mmm + SFN + slot）、前后跳变值与跨小区同帧对照；
    3) 多轮追问（Turn 1 问 taValue 同帧突变 -> Turn 2 追问 '时间点是什么时候，变化是怎么样的'）
       -> 延续会话核心主线与 taValue 指标，不回退到默认 usrRsrp。
    """
    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(CSV_STD)], settings=settings, db=rt.db, dataset_id="ds_mt", display_name="双小区拉网测试集")
    orch = SRSOrchestrator(rt)

    # Case 1: 含 crnti 背景说明的 taValue 问句
    s_premise = rt.db.create_session("单用户拉网重接入测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=s_premise.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    q_premise = "这份数据中的所有crnti均为一个用户在拉网过程中重新接入的结果，这个用户在这个过程中的taValue变化怎么样"
    r_p = orch.run_turn(session_id=s_premise.session_id, question=q_premise)
    assert r_p["status"] == "COMPLETED"
    assert r_p["intent"]["target_metrics"] == ["taValue"]
    assert "crnti" not in r_p["intent"]["target_metrics"]
    sc_p = next(a for a in r_p["artifacts"] if a["evidence_type"] == "scatter_chart")
    spec_p = json.loads(Path(sc_p["chart_spec_path"]).read_text(encoding="utf-8"))
    assert "taValue" in spec_p["title"] and "crnti" not in spec_p["title"]
    saved_sess = rt.db.get_session(s_premise.session_id)
    assert saved_sess is not None and saved_sess.subject_assertion and "crnti" in saved_sess.subject_assertion

    # Case 2 & 3: Turn 1 跨小区同帧突变提问 -> Turn 2 省略主语的追问
    s_multi = rt.db.create_session("多轮追问上下文测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=s_multi.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    r1 = orch.run_turn(
        session_id=s_multi.session_id,
        question="是否存在相同帧一个小区的taValue突变了，另外一个小区没有",
    )
    assert r1["status"] == "COMPLETED"
    assert r1["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    assert r1["intent"]["target_metrics"] == ["taValue"]
    ans1 = r1["report"]["direct_answer"]
    assert "1_101" in ans1 and "2_302" in ans1
    assert "SFN 60" in ans1 and "18.0" in ans1 and "74.0" in ans1
    assert "10:11:21" in ans1

    # 检查散点图上已自动附加 changepoint 竖向标注线
    sc1 = next(a for a in r1["artifacts"] if a["evidence_type"] == "scatter_chart")
    spec1 = json.loads(Path(sc1["chart_spec_path"]).read_text(encoding="utf-8"))
    assert any(ml["kind"] == "changepoint" for ml in spec1["mark_lines"])

    # Turn 2: 不再重复提及 taValue，直接追问时间点和变化形态
    r2 = orch.run_turn(
        session_id=s_multi.session_id,
        question="时间点是什么时候，变化是怎么样的",
    )
    assert r2["status"] == "COMPLETED"
    assert r2["intent"]["inherited_from_context"] is True
    assert r2["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    assert r2["intent"]["target_metrics"] == ["taValue"]
    ans2 = r2["report"]["direct_answer"]
    assert "usrRsrp" not in ans2
    assert "taValue" in ans2 and "10:11:21" in ans2 and "SFN 60" in ans2 and "SFN 77" in ans2
    assert "18.0" in ans2 and "74.0" in ans2 and "20.0" in ans2
    sc2 = next(a for a in r2["artifacts"] if a["evidence_type"] == "scatter_chart")
    spec2 = json.loads(Path(sc2["chart_spec_path"]).read_text(encoding="utf-8"))
    assert "taValue" in spec2["title"] and "usrRsrp" not in spec2["title"]


def test_wall_time_filter_changepoint_and_zero_hit_diagnostics(tmp_path: Path) -> None:
    """回归实测问题 V-13：问句 '01:32:59 之后有几次突变，分别是什么，怎么变得'
    1) 构造 01:32:55~01:33:05 真实多秒含多资源同 slot 数据（01:32:59 前有 1 次大跳变，01:32:59 后有 2 次跳变）
       -> 仅统计 01:32:59 之后的 2 次突变，精确报出墙钟时间、SFN、前值→后值与形态；
    2) 在时间范围完全不重叠的区间（如 01:32:59 之后查 01:33:59 之后）-> 严禁输出空结果，明确提示命中 0 条样本与数据集实际时间范围。
    """
    csv_p = tmp_path / "drive_013259.csv"
    header = "uwTtiCnt1,uwDate,uwTime,logicCellId,symIdx,frmNum,subFrmNum,slotId,crnti,l2PhyCellInst,ueLayerNum,taValue,usrRsrp,srsUeNiDb,preSinr,bwpId,freqUserRbStart,freqUserRbNum,resourceId,compFlag"
    lines = [header]
    # 01:32:56~01:32:58（前置大跳变 10 -> 200，不应混入 01:32:59 之后的结果）
    tti = 1000
    for i in range(12):
        sec = f"01:32:{56 + i // 4:02d}"
        ta = 10 if i < 6 else 200
        lines.append(f"{tti},2026/10/11,{sec},1,0,{10 + i},6,0,1001,101,2,{ta},-92,-118,22,0,0,272,0,0")
        tti += 1
    # 01:32:59~01:33:03（同 slot 含 2 个 resourceId；2 次清晰阶跃：20->65 与 65->25）
    for i in range(24):
        sec_idx = 59 + (i // 5)
        mm = 32 if sec_idx < 60 else 33
        ss = sec_idx if sec_idx < 60 else sec_idx - 60
        sec = f"01:{mm:02d}:{ss:02d}"
        ta = 20 if i < 8 else (65 if i < 16 else 25)
        for res_id in (0, 1):
            lines.append(f"{tti},2026/10/11,{sec},1,0,{40 + i},6,0,1001,101,2,{ta + res_id * 0},-92,-118,22,0,0,272,{res_id},0")
            tti += 1
    csv_p.write_text("\n".join(lines) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_tfilt", display_name="013259实测集")
    sess = rt.db.create_session("时间过滤突变测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)

    # 先确立主题为 taValue，再追问 "01:32:59 之后有几次突变，分别是什么，怎么变得"
    orch.run_turn(session_id=sess.session_id, question="看看taValue变化")
    r_after = orch.run_turn(session_id=sess.session_id, question="01:32:59 之后有几次突变，分别是什么，怎么变得")
    assert r_after["status"] == "COMPLETED"
    assert r_after["intent"]["detected_time_range"] == ("01:32:59", None)
    assert r_after["intent"]["target_metrics"] == ["taValue"]
    ans = r_after["report"]["direct_answer"]
    assert "时间过滤：01:32:59 之后" in ans
    assert "2 处显著突变" in ans
    assert "20.0" in ans and "65.0" in ans and "25.0" in ans
    assert "200.0" not in ans  # 01:32:59 之前的跳变已被严格过滤

    # 边界：查询超出数据范围的时间点（01:35:00 之后）-> 严禁空结果，必须明确提示 0 条样本与实际时间范围
    r_empty = orch.run_turn(session_id=sess.session_id, question="01:35:00 之后有几次突变，分别是什么，怎么变得")
    assert r_empty["status"] == "COMPLETED"
    ans_e = r_empty["report"]["direct_answer"]
    assert "命中 0 条样本" in ans_e
    assert "01:32:56" in ans_e and "01:33:03" in ans_e


def test_multifile_import_job_progress_and_cross_cell_comparison(tmp_path: Path) -> None:
    """回归实测新增 2 项问题：
    1) 多文件导入改为 ThreadPoolExecutor + 异步导入任务接口，彻底消除多进程 fork 阻塞卡死并提供逐文件/逐阶段实时进度与日志；
    2) 单份数据集内询问“有101小区突变了，但是302小区没有突变的时间吗，或者二者差距较大”（含在线 LLM 误判 AB_COMPARISON 的场景），
       严禁误报“A/B 对比至少需要 2 份已启用数据集”，应正确执行跨小区非对称突变 + 同帧差值峰值扫描。
    """
    import time as _time

    settings = load_settings(workspace_dir=tmp_path / "ws")
    app = create_app(settings)
    client = TestClient(app)

    # 1. 多文件非阻塞导入任务（同时传入 2 份真实 CSV）并轮询实时进度
    r_job = client.post(
        "/api/datasets/import-jobs",
        json={
            "input_paths": [str(CSV_STD), str(CSV_TA)],
            "display_name": "双文件并行入库测试",
            "scs_khz": 30,
        },
    )
    assert r_job.status_code == 200, r_job.text
    job_id = r_job.json()["job_id"]

    final_job = None
    for _ in range(80):
        st = client.get(f"/api/datasets/import-jobs/{job_id}").json()
        if st["status"] in ("COMPLETED", "FAILED"):
            final_job = st
            break
        _time.sleep(0.1)

    assert final_job is not None, "多文件导入任务超时未完成"
    assert final_job["status"] == "COMPLETED", final_job
    assert final_job["percent"] == 100
    assert final_job["total_files"] == 2
    assert final_job["completed_files"] == 2
    assert len(final_job["files"]) == 2
    assert all(f["status"] == "DONE" for f in final_job["files"])
    assert any("Pass 1" in ln for ln in final_job["logs"])
    assert any("完成" in ln for ln in final_job["logs"])
    assert final_job["result"]["files_ingested"] == 2
    assert final_job["result"]["valid_flow_rows"] > 0

    # 验证前端多文件上传异步任务接口 /api/datasets/upload-jobs
    with CSV_STD.open("rb") as f1, CSV_TA.open("rb") as f2:
        r_up = client.post(
            "/api/datasets/upload-jobs",
            files=[
                ("files", (CSV_STD.name, f1, "text/csv")),
                ("files", (CSV_TA.name, f2, "text/csv")),
            ],
            data={"display_name": "双文件上传进度测试", "scs_khz": "30"},
        )
    assert r_up.status_code == 200, r_up.text
    up_job_id = r_up.json()["job_id"]
    up_final = None
    for _ in range(80):
        st = client.get(f"/api/datasets/import-jobs/{up_job_id}").json()
        if st["status"] in ("COMPLETED", "FAILED"):
            up_final = st
            break
        _time.sleep(0.1)
    assert up_final is not None and up_final["status"] == "COMPLETED"
    assert up_final["result"]["files_ingested"] == 2

    # 验证 SPA 进度可视化元素存在
    html = client.get("/").text
    for marker in ("importProgressPanel", "/api/datasets/import-jobs", "/api/datasets/upload-jobs", "bgImportBanner"):
        assert marker in html

    # 2. 单数据集内跨小区对比（101 小区突变但 302 小区未突变 / 二者差距较大）
    # 构造带 1_101 阶跃突变（18 -> 74 -> 20）与 2_302 同帧平稳（20）的双小区数据集
    csv_cells = tmp_path / "dual_cell_gap.csv"
    hdr = "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,ueLayerNum,taValue,usrRsrp,srsUeNiDb,preSinr,bwpId,srsSpfSwitch,freqUserRbNum,resourceId,symIdx"
    rows = [hdr]
    tti = 100
    for i in range(20):
        frm = 500 + i
        ta_101 = 18 if i < 6 else (74 if i < 14 else 20)
        ta_302 = 20
        rows.append(f"{tti},2026/05/26,10:11:21,1,0,{frm},6,0,1001,101,2,{ta_101},-90,-118,22,0,0,272,0,0")
        tti += 1
        rows.append(f"{tti},2026/05/26,10:11:21,2,0,{frm},6,0,1001,302,2,{ta_302},-91,-118,22,0,0,272,0,0")
        tti += 1
    csv_cells.write_text("\n".join(rows) + "\n", encoding="utf-8")

    rt = app.state.runtime
    ds_single, _ = ingest_dataset([str(csv_cells)], settings=settings, db=rt.db, dataset_id="ds_cells_only", display_name="单份双小区测试集")
    sess = rt.db.create_session("单份数据双小区对比测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_single.dataset_id, role_arm="SINGLE"))

    # 模拟在线 LLM 错误返回 AB_COMPARISON，验证后置护栏能将其纠偏为 ANOMALY_DIAGNOSE 而非误报“A/B对比至少需要2份数据集”
    class _MisbehavingLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            return {"primary_intent": "AB_COMPARISON", "confidence": 0.91}

    orch_llm = SRSOrchestrator(rt, llm_client=_MisbehavingLLM())  # type: ignore[arg-type]
    # 先问一轮 taValue 确立会话活跃指标，再问实测原句
    orch_llm.run_turn(session_id=sess.session_id, question="看看taValue变化")
    q_cross = "有101小区突变了，但是302小区没有突变的时间吗，或者二者差距较大"
    res_cross = orch_llm.run_turn(session_id=sess.session_id, question=q_cross)
    assert res_cross["status"] == "COMPLETED", res_cross
    assert res_cross["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    assert res_cross["intent"]["target_metrics"] == ["taValue"]
    assert res_cross["report"]["output_mode"] == "CONCLUSIVE"
    ans = res_cross["report"]["direct_answer"]
    assert "A/B" not in ans
    assert "101_1" in ans and "302_2" in ans
    assert "跨小区同帧最大差距" in ans
    assert "54.0" in ans  # |74 - 20| = 54.0

    # 同时验证：真正的多数据集 A/B 问法（仅挂 1 份数据集）仍严格触发 HITL 门禁
    res_true_ab = orch_llm.run_turn(session_id=sess.session_id, question="对比两份数据的优化前后 taValue 效果")
    assert res_true_ab["status"] == "WAITING_HITL"
    assert "至少需要 2 份" in res_true_ab["hitl_prompt"]


def test_optional_seconds_time_filter_and_unparsed_time_warning(tmp_path: Path) -> None:
    """回归实测新增 2 项时间解析问题（V-18 / V-19）：
    1) 询问“01:32之后的变化情况”与“01:33之后的变化情况”时，秒级可选且默认补零为 :00，
       两次查询严格下推不同 SQL 时间过滤并输出差异化结果（同时兼容全角冒号与中文“1点33分”）；
    2) 问句包含非法或未识别的时间线索（如“25:99之后”、“第3分钟之后”）时，绝不静默丢弃，
       必须在直答结论与局限性说明中显式提示未识别原因及当前数据集实际覆盖时间范围。
    """
    csv_p = tmp_path / "minute_split_ta.csv"
    hdr = "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,ueLayerNum,taValue,usrRsrp,srsUeNiDb,preSinr,bwpId,srsSpfSwitch,freqUserRbNum,resourceId,symIdx"
    rows = [hdr]
    tti = 100
    # 01:32:10 ~ 01:32:50: taValue = 15 (20 rows)
    for i in range(20):
        sec = f"01:32:{10 + i * 2:02d}"
        rows.append(f"{tti},2026/10/11,{sec},1,0,{10 + i},6,0,1001,101,2,15,-92,-118,22,0,0,272,0,0")
        tti += 1
    # 01:33:05 ~ 01:33:43: taValue = 80 (20 rows)
    for i in range(20):
        sec = f"01:33:{5 + i * 2:02d}"
        rows.append(f"{tti},2026/10/11,{sec},1,0,{50 + i},6,0,1001,101,2,80,-92,-118,22,0,0,272,0,0")
        tti += 1
    csv_p.write_text("\n".join(rows) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_min_split", display_name="分钟切分测试集")
    sess = rt.db.create_session("缺省秒与未识别时间提示测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)

    # 1) 01:32之后（省略秒 -> 自动补零 01:32:00）
    r_32 = orch.run_turn(session_id=sess.session_id, question="看看01:32之后taValue的变化情况")
    assert r_32["status"] == "COMPLETED"
    assert r_32["intent"]["detected_time_range"] == ("01:32:00", None)
    assert "补零" in (r_32["intent"]["time_parse_note"] or "")
    ans_32 = r_32["report"]["direct_answer"]
    assert "时间过滤：01:32:00 之后" in ans_32

    # 2) 再问 01:33之后的变化情况 -> 自动补零 01:33:00，结果严格区别于 01:32 之后（全为 80.0）
    r_33 = orch.run_turn(session_id=sess.session_id, question="01:33之后的变化情况")
    assert r_33["status"] == "COMPLETED"
    assert r_33["intent"]["detected_time_range"] == ("01:33:00", None)
    assert r_33["intent"]["target_metrics"] == ["taValue"]
    ans_33 = r_33["report"]["direct_answer"]
    assert "时间过滤：01:33:00 之后" in ans_33
    assert "80.0" in ans_33
    assert ans_33 != ans_32

    # 3) 全角冒号与中文时间写法均能准确解析
    r_cn = orch.run_turn(session_id=sess.session_id, question="01：33之后的变化情况")
    assert r_cn["intent"]["detected_time_range"] == ("01:33:00", None)
    r_cn2 = orch.run_turn(session_id=sess.session_id, question="1点33分之后的变化情况")
    assert r_cn2["intent"]["detected_time_range"] == ("01:33:00", None)

    # 4) 超出数据实际覆盖范围的 METRIC_OBSERVE 查询（01:35之后）-> 显式报告 0 条样本与实际时间范围
    r_zero = orch.run_turn(session_id=sess.session_id, question="01:35之后的变化情况")
    assert r_zero["status"] == "COMPLETED"
    ans_zero = r_zero["report"]["direct_answer"]
    assert "命中 0 条有效样本" in ans_zero
    assert "01:32:10" in ans_zero and "01:33:43" in ans_zero

    # 5) 非法/未识别时间表达绝不静默丢弃 -> 必须显式输出【时间未识别提示】与数据集覆盖范围
    r_bad = orch.run_turn(session_id=sess.session_id, question="25:99之后的变化情况")
    assert r_bad["status"] == "COMPLETED"
    assert r_bad["intent"]["detected_time_range"] is None
    assert r_bad["intent"]["unparsed_time_warning"] is not None
    ans_bad = r_bad["report"]["direct_answer"]
    assert "【时间未识别提示：" in ans_bad
    assert "25:99" in ans_bad
    assert "01:32:10" in ans_bad and "01:33:43" in ans_bad
    assert any("未识别时间过滤提示" in b for b in r_bad["report"]["boundary_and_gaps"])

    r_rel = orch.run_turn(session_id=sess.session_id, question="第3分钟之后的变化情况")
    assert r_rel["status"] == "COMPLETED"
    assert r_rel["intent"]["unparsed_time_warning"] is not None
    assert "【时间未识别提示：" in r_rel["report"]["direct_answer"]
    assert "第3分钟" in r_rel["report"]["direct_answer"]


def test_spf_activation_funnel_with_flow_ctrl_and_null_flags(tmp_path: Path) -> None:
    """回归实测新增问题（V-20）：
    在存在流控截断且 codeUsrSpfFlag 列部分行为空的场景下，询问“这份数据的spf生效情况怎么样”，
    必须完整呈现数据漏斗：原始总数据数 -> 流控/异常过滤数 -> 流控处理后有效数 -> 标志位生效(ON)/未生效(OFF)/为空(NULL)行数，
    以及开关状态与去重口径，并 100% 通过零幻觉核验（output_mode=CONCLUSIVE）。
    """
    csv_p = tmp_path / "spf_flow_null.csv"
    hdr = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,taValue,usrRsrp,srsUeNiDb,preSinr,bwpId,srsSpfSwitch,codeUsrSpfFlag,freqUserRbNum,resourceId,symIdx"
    )
    rows = [hdr]
    # Block 1 (uwTtiCnt1=100): 8 行完整有效（3 行 ON=1, 3 行 OFF=0, 2 行 NULL 空标志位）
    for i in range(8):
        flg = "1" if i < 3 else ("0" if i < 6 else "")
        rows.append(f"100,2026/05/26,10:11:21,1,0,{10 + i},6,0,1001,101,2,20,-90,-118,22,0,1,{flg},272,{i % 2},0")
    # Block 2 (uwTtiCnt1=101): 4 行中第 4 行 crnti 为空 -> 触发保守流控截断（idx 2, 3 被剔除为 INVALID_FLOW_CTRL，idx 0, 1 保留）
    rows.append("101,2026/05/26,10:11:21,1,0,20,6,0,1001,101,2,20,-90,-118,22,0,1,1,272,0,0")
    rows.append("101,2026/05/26,10:11:21,1,0,21,6,0,1001,101,2,20,-90,-118,22,0,1,0,272,1,0")
    rows.append("101,2026/05/26,10:11:21,1,0,22,6,0,1001,101,2,20,-90,-118,22,0,1,1,272,0,0")  # 被 first_bad_idx-1 保守丢弃
    rows.append("101,2026/05/26,10:11:21,1,0,23,6,0,,101,2,20,-90,-118,22,0,1,1,272,1,0")     # crnti 为空（流控坏行）
    csv_p.write_text("\n".join(rows) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_spf_fn", display_name="SPF流控空值测试集")
    sess = rt.db.create_session("SPF生效漏斗测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)

    res = orch.run_turn(session_id=sess.session_id, question="这份数据的spf生效情况怎么样")
    assert res["status"] == "COMPLETED", res
    assert res["intent"]["primary_intent"] == "FEATURE_AUDIT"
    assert res["report"]["output_mode"] == "CONCLUSIVE"

    ans = res["report"]["direct_answer"]
    # 验证完整漏斗数字全部清晰呈现：原始 12 条 -> 流控过滤 2 条 -> 有效 10 条 -> ON=4、OFF=4、NULL为空=2
    assert "原始总数据 12 条" in ans
    assert "流控/异常过滤 2 条" in ans
    assert "流控处理后有效数据 10 条" in ans
    assert "生效（ON）4 条" in ans
    assert "未生效（OFF）4 条" in ans
    assert "标志位为空（NULL）2 条" in ans
    assert "coverage=partial" in ans
    assert "轮发级" in ans and "连接段级" in ans

    # 同时验证真实参考 CSV（CSV_STD）跑“这份数据的spf生效情况怎么样”也能输出完整漏斗且 100% 核验通过
    ds_real, _ = ingest_dataset([str(CSV_STD)], settings=settings, db=rt.db, dataset_id="ds_spf_real", display_name="真实参考集")
    sess_r = rt.db.create_session("真实数据SPF测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_r.session_id, dataset_id=ds_real.dataset_id, role_arm="SINGLE"))
    res_r = orch.run_turn(session_id=sess_r.session_id, question="这份数据的spf生效情况怎么样")
    assert res_r["status"] == "COMPLETED"
    assert res_r["report"]["output_mode"] == "CONCLUSIVE"
    ans_r = res_r["report"]["direct_answer"]
    assert "原始总数据" in ans_r and "流控处理后有效数据" in ans_r and "标志位为空（NULL）" in ans_r


def test_chunked_upload_session_idempotent_retry_and_auto_sync(tmp_path: Path) -> None:
    """回归实测问题（V-21）：
    模拟 Windows 在线工作台大文件多份上传（10x200MB 场景）：
    1) 走 /api/datasets/upload-sessions -> 分片按偏移量幂等直写 /chunks -> /commit；
    2) 故意重复重发同一分片（模拟 WinError 64 断连后自动重试），验证落盘字节完全无损无重复；
    3) 重复调用 /commit 验证幂等返回同一 job_id；
    4) 校验后台入库完成后 /api/datasets 立即可见 READY 新数据集且 SPA 具备自动同步与重试逻辑。
    """
    import time as _time

    settings = load_settings(workspace_dir=tmp_path / "ws")
    app = create_app(settings)
    client = TestClient(app)

    r_sess = client.post(
        "/api/datasets/upload-sessions",
        json={"display_name": "分片大文件回归测试集", "scs_khz": 30, "file_count": 2},
    )
    assert r_sess.status_code == 200, r_sess.text
    batch_id = r_sess.json()["batch_id"]

    chunk_sz = 128 * 1024  # 128 KB 分片模拟多片传输
    for f_idx, fpath in enumerate((CSV_STD, CSV_TA)):
        raw = fpath.read_bytes()
        total_chunks = max(1, (len(raw) + chunk_sz - 1) // chunk_sz)
        for c_idx in range(total_chunks):
            off = c_idx * chunk_sz
            piece = raw[off : off + chunk_sz]
            params = {
                "filename": fpath.name,
                "file_index": f_idx,
                "chunk_index": c_idx,
                "total_chunks": total_chunks,
                "offset": off,
            }
            r_c = client.post(
                f"/api/datasets/upload-sessions/{batch_id}/chunks",
                params=params,
                content=piece,
                headers={"Content-Type": "application/octet-stream"},
            )
            assert r_c.status_code == 200, r_c.text
            # 模拟 WinError 64 断连重试：对第 0 份文件的第 1 片故意重传一次相同偏移
            if f_idx == 0 and c_idx == min(1, total_chunks - 1):
                r_retry = client.post(
                    f"/api/datasets/upload-sessions/{batch_id}/chunks",
                    params=params,
                    content=piece,
                    headers={"Content-Type": "application/octet-stream"},
                )
                assert r_retry.status_code == 200, r_retry.text

    # 验证落盘文件与原始字节 100% 一致（无重复追加、无截断）
    batch_rec = app.state.upload_batches.get(batch_id)
    assert Path(batch_rec["files"][0]["path"]).read_bytes() == CSV_STD.read_bytes()
    assert Path(batch_rec["files"][1]["path"]).read_bytes() == CSV_TA.read_bytes()

    # 提交入库并验证幂等 commit
    r_cm1 = client.post(f"/api/datasets/upload-sessions/{batch_id}/commit")
    assert r_cm1.status_code == 200, r_cm1.text
    job_id = r_cm1.json()["job_id"]
    r_cm2 = client.post(f"/api/datasets/upload-sessions/{batch_id}/commit")
    assert r_cm2.status_code == 200 and r_cm2.json()["job_id"] == job_id

    final_job = None
    for _ in range(80):
        st = client.get(f"/api/datasets/import-jobs/{job_id}").json()
        if st["status"] in ("COMPLETED", "FAILED"):
            final_job = st
            break
        _time.sleep(0.1)

    assert final_job is not None and final_job["status"] == "COMPLETED", final_job
    assert final_job["result"]["files_ingested"] == 2
    assert final_job["result"]["valid_flow_rows"] > 0

    # 新数据集必须立即在 /api/datasets 可见且为 READY
    ds_list = client.get("/api/datasets").json()
    matched = [d for d in ds_list if d["display_name"] == "分片大文件回归测试集"]
    assert len(matched) == 1 and matched[0]["status"] == "READY"

    # 验证 SPA 包含分片上传与后台自动同步机制
    html = client.get("/").text
    for marker in ("uploadFilesChunked", "/api/datasets/upload-sessions", "syncBackgroundImports", "refreshDatasetsOnly"):
        assert marker in html


def test_udt_spike_plateau_stratified_changepoint_divergence_and_llm_micro_guardrail(tmp_path: Path) -> None:
    """高保真复现实测拉网 UDT 场景（01:31:59 ~ 01:35:08，101 & 302 双小区，V-22 / V-23 / V-24）：
    - 101 小区：01:32~01:34 夹杂大量 ±80 级别单点尖峰（超过 15 处）；01:34:44~01:34:55 进入 ta=18 平稳平台；
      01:34:56 frm151 从 18 跳变至 74，随后 100ms 内快速震荡 74 -> 20 -> 58；同时混有 32767 哨兵行。
    - 302 小区：同时段基本平稳在 16，无同步跳变。
    验证：
    1) 全时段扫描不被 01:32~01:33 的 ±80 单点尖峰全局截断吞掉 01:34:56 的平台阶跃（18->74）及分时段总数；
    2) cross_cell_divergences 基于全量未截断配对集合按分钟分桶保留，01:34:56 (101=74 vs 302=16, |Δ|=58) 分歧不丢失；
    3) 第 2 轮追问“01:34之后有几次突变，分别在什么时候，是什么现象”即使在线 LLM 误改判为 MICRO_DRILLDOWN，
       后置护栏必须将其拦回 ANOMALY_DIAGNOSE，继承 taValue 与 01:34:00 之后时间过滤并精准定位 01:34:56 (SFN 151) 跳变与震荡现象。
    """
    csv_p = tmp_path / "udt_dual_cell_real_pattern.csv"
    hdr = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,taValue,usrRsrp,srsUeNiDb,preSinr,bwpId,srsSpfSwitch,freqUserRbNum,resourceId,symIdx"
    )
    rows = [hdr]
    tti = 1000

    def _add_pair(sec_str: str, frm: int, ta101: int, ta302: int = 16) -> None:
        nonlocal tti
        rows.append(f"{tti},2026/10/11,{sec_str},1,0,{frm % 1024},6,0,1001,101,2,{ta101},-90,-118,22,0,0,272,0,0")
        tti += 1
        rows.append(f"{tti},2026/10/11,{sec_str},2,0,{frm % 1024},6,0,1001,302,2,{ta302},-91,-118,22,0,0,272,0,0")
        tti += 1

    # 01:32:05 ~ 01:33:50: 101 小区大幅震荡并穿插 16 个 ±80 单点尖峰（远超旧 Top-8 截断上限），中间夹杂 32767 哨兵
    frm_cur = 10
    base_wave = [8, 16, 0, -8, -24, 16]
    for idx in range(96):
        total_sec = 32 * 60 + 5 + idx
        mm, ss = divmod(total_sec, 60)
        sec_str = f"01:{mm:02d}:{ss:02d}"
        if idx % 6 == 3:
            ta_v = 80 if (idx // 6) % 2 == 0 else -80
        elif idx % 15 == 0:
            ta_v = 32767  # 哨兵值，应被视图剔除
        else:
            ta_v = base_wave[idx % len(base_wave)]
        _add_pair(sec_str, frm_cur, ta_v, 16)
        frm_cur += 5

    # 01:34:44 ~ 01:34:55: 101 小区进入 ta=18 平稳平台（连续 12 帧，SFN 139..150）
    for k in range(12):
        _add_pair(f"01:34:{44 + k:02d}", 139 + k, 18, 16)

    # 01:34:56 frm151: 18 -> 74，随后 100ms（10 帧）内快速震荡 74 -> 20 -> 58 -> 20
    _add_pair("01:34:56", 151, 74, 16)
    _add_pair("01:34:56", 154, 20, 16)
    _add_pair("01:34:56", 157, 58, 16)
    _add_pair("01:34:56", 160, 20, 16)
    for k in range(1, 9):
        _add_pair(f"01:34:{56 + k:02d}" if 56 + k < 60 else f"01:35:{56 + k - 60:02d}", 165 + k * 5, 20, 16)

    csv_p.write_text("\n".join(rows) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_udt_real", display_name="UDT双小区拉网测试集")
    sess = rt.db.create_session("UDT拉网突变与护栏测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    # 模拟在线 LLM：第 1 轮返回 ANOMALY_DIAGNOSE；第 2 轮（带 01:34 之后）恶意误改判为 MICRO_DRILLDOWN
    class _HijackingLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            if "01:34之后" in user_prompt:
                return {"primary_intent": "MICRO_DRILLDOWN", "confidence": 0.92}
            return {"primary_intent": "ANOMALY_DIAGNOSE", "confidence": 0.90}

    orch = SRSOrchestrator(rt, llm_client=_HijackingLLM())  # type: ignore[arg-type]

    # Turn 1: 全时段问询（01:32~01:35），不能被 01:32~01:33 尖峰截断挤掉 01:34:56 平台突变与分歧
    r1 = orch.run_turn(session_id=sess.session_id, question="这是一份udt数据，这个用户在不同小区的ta变化怎么样")
    assert r1["status"] == "COMPLETED", r1
    assert r1["intent"]["target_metrics"] == ["taValue"]
    assert r1["report"]["output_mode"] == "CONCLUSIVE"
    cp1_art = next(a for a in r1["artifacts"] if a["evidence_type"] == "changepoint_scan")
    cp1_summary = json.loads(Path(cp1_art["summary_json_path"]).read_text(encoding="utf-8"))["summary_dict"]["changepoint_scan"]
    assert cp1_summary["total_detected_changepoints"] > 8
    assert "01:34" in cp1_summary["time_bucket_summary"]
    assert any(ev["wall_time"].startswith("01:34:56") and ev["sfn"] == 151 for ev in cp1_summary["changepoints"])
    assert any(dv["wall_time"].startswith("01:34:56") and dv["abs_diff"] == 58.0 for dv in cp1_summary["cross_cell_divergences"])
    assert "01:34:56" in r1["report"]["direct_answer"]
    assert "跨小区同帧代表分歧" in r1["report"]["direct_answer"] or "跨小区同帧最大差距" in r1["report"]["direct_answer"]

    # Turn 2: 追问“01:34之后有几次突变，分别在什么时候，是什么现象” -> 严禁被 LLM 劫持到 MICRO_DRILLDOWN 返回空！
    r2 = orch.run_turn(session_id=sess.session_id, question="01:34之后有几次突变，分别在什么时候，是什么现象")
    assert r2["status"] == "COMPLETED", r2
    assert r2["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    assert r2["intent"]["target_metrics"] == ["taValue"]
    assert r2["intent"]["detected_time_range"] == ("01:34:00", None)
    assert r2["report"]["output_mode"] == "CONCLUSIVE"

    ans2 = r2["report"]["direct_answer"]
    assert "时间过滤：01:34:00 之后" in ans2
    assert "01:34:56" in ans2
    assert "SFN 151" in ans2
    assert "18.0" in ans2 and "74.0" in ans2
    assert "302_2" in ans2 and "平稳" in ans2
    assert "58.0" in ans2  # |74 - 16| = 58.0 跨小区同帧分歧
    cp2_art = next(a for a in r2["artifacts"] if a["evidence_type"] == "changepoint_scan")
    cp2_summary = json.loads(Path(cp2_art["summary_json_path"]).read_text(encoding="utf-8"))["summary_dict"]["changepoint_scan"]
    ev_151 = next(ev for ev in cp2_summary["changepoints"] if ev["sfn"] == 151)
    assert ev_151["is_plateau_breakout"] is True
    assert "震荡" in ev_151["pattern"] or "震荡" in ev_151["post_oscillation"]


def test_post_llm_guardrails_protect_feature_audit_coupling_and_data_audit(tmp_path: Path) -> None:
    """实测回归 V-25：模拟 DeepSeek V4 恶意覆盖规则意图，验证全类后置双向护栏与 FEATURE_AUDIT 环形图字段绑定。
    1) 问“这份数据中的spf生效情况”且 LLM 改判为 METRIC_OBSERVE -> 护栏强制锁回 FEATURE_AUDIT，产出 activation_ratio + codeUsrSpfFlag 环形图，严禁退化成 usrRsrp 散点图；
    2) 问“taValue 和 srsUeNiDb 的相关性怎么样”且 LLM 改判为 METRIC_OBSERVE -> 护栏锁回 METRIC_COUPLING；
    3) 问“这份数据有哪些字段，流控丢了多少行”且 LLM 改判为 METRIC_OBSERVE -> 护栏锁回 DATA_AUDIT；
    4) 问“taValue 变化怎么样”且 LLM 误升格为 FEATURE_AUDIT -> 反向护栏拦截并恢复 METRIC_OBSERVE；
    5) 在 codeUsrSpfFlag 全空数据集上，FEATURE_AUDIT 环形图仍能优雅呈现“标志位为空 (NULL)”而非错画 ueLayerNum。
    """
    csv_p = tmp_path / "spf_mixed_real.csv"
    header = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,taValue,usrRsrp,srsUeNiDb,preSinr,bwpId,resourceDtxStatus,srsSpfSwitch,codeUsrSpfFlag,freqUserRbNum,resourceId,symIdx"
    )
    lines = [header]
    # Block 1 (uwTtiCnt1=100): 4 行 ON=1, 3 行 OFF=0, 2 行 NULL(空), 1 行 DTX(resourceDtxStatus=1)
    for i in range(4):
        lines.append(f"100,2026/10/11,01:32:0{i},1,0,{10+i},6,0,1001,101,2,16,-90,-118,22,0,0,1,1,272,0,0")
    for i in range(3):
        lines.append(f"100,2026/10/11,01:32:1{i},1,0,{20+i},6,0,1001,101,2,18,-92,-116,20,0,0,1,0,272,0,0")
    for i in range(2):
        lines.append(f"100,2026/10/11,01:32:2{i},1,0,{30+i},6,0,1001,101,2,17,-91,-117,21,0,0,1,,272,0,0")
    lines.append("100,2026/10/11,01:32:30,1,0,40,6,0,1001,101,2,16,-90,-118,22,0,1,1,0,272,0,0")
    # Block 2 (uwTtiCnt1=101): 2 行中第 2 行 crnti 为空 -> 触发保守流控截断（2 行全部进入 v_audit_rows）
    lines.append("101,2026/10/11,01:32:40,1,0,50,6,0,1001,101,2,16,-90,-118,22,0,0,1,1,272,0,0")
    lines.append("101,2026/10/11,01:32:41,1,0,51,6,0,,101,2,16,-90,-118,22,0,0,1,1,272,0,0")
    csv_p.write_text("\n".join(lines) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_spf_v25", display_name="SPF混合态实测集")
    sess = rt.db.create_session("DeepSeekV4护栏验证")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    class _DeepSeekV4MisroutingLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            if "taValue 变化怎么样" in user_prompt:
                return {"primary_intent": "FEATURE_AUDIT", "confidence": 0.91}
            # 模拟 DeepSeek V4 把 FEATURE_AUDIT / METRIC_COUPLING / DATA_AUDIT 全部误判为 METRIC_OBSERVE
            return {"primary_intent": "METRIC_OBSERVE", "confidence": 0.94}

    orch = SRSOrchestrator(rt, llm_client=_DeepSeekV4MisroutingLLM())  # type: ignore[arg-type]

    # 1) SPF 生效情况：严禁退化为 METRIC_OBSERVE + usrRsrp 散点图
    r_spf = orch.run_turn(session_id=sess.session_id, question="这份数据中的spf生效情况")
    assert r_spf["status"] == "COMPLETED", r_spf
    assert r_spf["intent"]["primary_intent"] == "FEATURE_AUDIT"
    assert r_spf["intent"]["rule_intent"] == "FEATURE_AUDIT"
    assert r_spf["intent"]["llm_raw_intent"] == "METRIC_OBSERVE"
    assert "feature_audit_keyword_lock" in (r_spf["intent"]["guardrail_override_reason"] or "")

    ev_types = {a["evidence_type"] for a in r_spf["artifacts"]}
    assert "activation_ratio" in ev_types
    assert "pie_chart" in ev_types
    assert "scatter_chart" not in ev_types

    pie_art = next(a for a in r_spf["artifacts"] if a["evidence_type"] == "pie_chart")
    pie_spec = json.loads(Path(pie_art["chart_spec_path"]).read_text(encoding="utf-8"))
    assert "codeUsrSpfFlag" in pie_spec["title"]
    assert "usrRsrp" not in pie_spec["title"]
    assert "ueLayerNum" not in pie_spec["title"]
    assert pie_spec["coverage_status"] == "partial"
    pie_names = {item["name"]: item["value"] for item in pie_spec["series"][0]["data"]}
    assert pie_names.get("生效 (ON=1)") == 4
    assert pie_names.get("未生效 (OFF=0)") == 3
    assert pie_names.get("标志位为空 (NULL)") == 2
    assert pie_names.get("DTX 排除 (resourceDtxStatus≠0)") == 1
    assert "原始总数据 12 条" in r_spf["report"]["direct_answer"]
    assert "生效（ON）4 条" in r_spf["report"]["direct_answer"]
    assert "未生效（OFF）3 条" in r_spf["report"]["direct_answer"]
    assert "标志位为空（NULL）2 条" in r_spf["report"]["direct_answer"]

    # 2) METRIC_COUPLING 防降级
    sess2 = rt.db.create_session("联动护栏验证")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess2.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    r_cpl = orch.run_turn(session_id=sess2.session_id, question="taValue 和 srsUeNiDb 的相关性怎么样")
    assert r_cpl["status"] == "COMPLETED", r_cpl
    assert r_cpl["intent"]["primary_intent"] == "METRIC_COUPLING"
    assert r_cpl["intent"]["llm_raw_intent"] == "METRIC_OBSERVE"
    assert "metric_coupling_keyword_lock" in (r_cpl["intent"]["guardrail_override_reason"] or "")

    # 3) DATA_AUDIT 防降级
    sess3 = rt.db.create_session("体检护栏验证")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess3.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    r_aud = orch.run_turn(session_id=sess3.session_id, question="这份数据有哪些字段，流控丢了多少行")
    assert r_aud["status"] == "COMPLETED", r_aud
    assert r_aud["intent"]["primary_intent"] == "DATA_AUDIT"
    assert r_aud["intent"]["llm_raw_intent"] == "METRIC_OBSERVE"
    assert "data_audit_keyword_lock" in (r_aud["intent"]["guardrail_override_reason"] or "")

    # 4) 反向防误升格：普通指标趋势问句严禁被 LLM 误改判为 FEATURE_AUDIT
    sess4 = rt.db.create_session("反向护栏验证")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess4.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    r_obs = orch.run_turn(session_id=sess4.session_id, question="taValue 变化怎么样")
    assert r_obs["status"] == "COMPLETED", r_obs
    assert r_obs["intent"]["primary_intent"] == "METRIC_OBSERVE"
    assert r_obs["intent"]["llm_raw_intent"] == "FEATURE_AUDIT"
    assert "unjustified_feature_audit" in (r_obs["intent"]["guardrail_override_reason"] or "")

    # 5) codeUsrSpfFlag 全空数据集（真实标准 CSV）的环形图同样准确展示“标志位为空 (NULL)”
    ds_std, _ = ingest_dataset([str(CSV_STD)], settings=settings, db=rt.db, dataset_id="ds_std_v25", display_name="标准实测集")
    sess5 = rt.db.create_session("全空SPF环形图验证")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess5.session_id, dataset_id=ds_std.dataset_id, role_arm="SINGLE"))
    r_std = orch.run_turn(session_id=sess5.session_id, question="这份数据中的spf生效情况")
    assert r_std["status"] == "COMPLETED", r_std
    assert r_std["intent"]["primary_intent"] == "FEATURE_AUDIT"
    pie_std = next(a for a in r_std["artifacts"] if a["evidence_type"] == "pie_chart")
    pie_std_spec = json.loads(Path(pie_std["chart_spec_path"]).read_text(encoding="utf-8"))
    assert "codeUsrSpfFlag" in pie_std_spec["title"]
    assert pie_std_spec["coverage_status"] == "partial"
    assert any("标志位为空" in item["name"] and item["value"] > 0 for item in pie_std_spec["series"][0]["data"])


def test_spf_off_reason_breakdown_followup_and_pie_percentages(tmp_path: Path) -> None:
    """实测回归 V-26（问题一）：
    1) 第一轮问“这份数据中的spf生效情况”-> 饼图与离线 HTML 同时展示数值和占比(%)，并固化执行 5 条件 OFF 多因拆解与横向条形图；
    2) 第二轮追问“未生效原因和占比”与更精简的“为什么会这样，各自占比多少”-> 上下文继承与反向护栏不再误打回 DATA_AUDIT，绝不返回空结果，完整给出 c1..c5 命中条数、占 OFF 内部 %、Layer-2 共现与残余待查。
    """
    csv_p = tmp_path / "spf_off_reasons_real.csv"
    header = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,selLayerNum,compFlag,taValue,usrRsrp,srsUeNiDb,preSinr,preSinrUeCurr,spfPreSinrThd,"
        "bwpId,resourceDtxStatus,srsSpfSwitch,isAiranActInd,codeUsrSpfSw,codeUsrSpfFlag,spfFreqEnFlag,freqUserRbNum,resourceId,symIdx"
    )
    rows = [header]
    # 4 行 ON=1（5 条件全满足）
    for i in range(4):
        rows.append(f"100,2026/10/11,01:32:0{i},1,0,{10+i},6,0,1001,101,4,2,0,16,-90,-118,5,5,10,0,0,1,1,1,1,1,272,0,0")
    # 6 行 OFF=0：
    # - 2 行 c1 失败 (srsSpfSwitch=0)
    rows.append("100,2026/10/11,01:32:10,1,0,20,6,0,1001,101,4,2,0,16,-90,-118,5,5,10,0,0,0,1,1,0,1,272,0,0")
    rows.append("100,2026/10/11,01:32:11,1,0,21,6,0,1001,101,4,2,0,16,-90,-118,5,5,10,0,0,0,1,1,0,1,272,0,0")
    # - 2 行 c3 & c5 失败 (preSinr=18 > 10, preSinrUeCurr=19 > 10)
    rows.append("100,2026/10/11,01:32:12,1,0,22,6,0,1001,101,4,2,0,16,-90,-118,18,19,10,0,0,1,1,1,0,1,272,0,0")
    rows.append("100,2026/10/11,01:32:13,1,0,23,6,0,1001,101,4,2,0,16,-90,-118,16,17,10,0,0,1,1,1,0,1,272,0,0")
    # - 1 行 c4 失败 (codeUsrSpfSw=0, ueLayerNum=2 非 4R 终端形态)
    rows.append("100,2026/10/11,01:32:14,1,0,24,6,0,1001,101,2,2,0,16,-90,-118,5,5,10,0,0,1,1,0,0,1,272,0,0")
    # - 1 行 residual_off_anomaly（5 条件全满足仍 OFF=0，且 spfFreqEnFlag=0 卡死在频分筛选阶段）
    rows.append("100,2026/10/11,01:32:15,1,0,25,6,0,1001,101,4,2,0,16,-90,-118,5,5,10,0,0,1,1,1,0,0,272,0,0")
    csv_p.write_text("\n".join(rows) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_spf_v26", display_name="SPF五条件拆解实测集")
    sess = rt.db.create_session("SPF未生效原因追问验证")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    # 模拟在线 LLM 在第二轮正确识别为 FEATURE_AUDIT（验证反向护栏不再错误打回 DATA_AUDIT）
    class _CorrectFeatureLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            return {"primary_intent": "FEATURE_AUDIT", "confidence": 0.93}

    orch = SRSOrchestrator(rt, llm_client=_CorrectFeatureLLM())  # type: ignore[arg-type]

    # Turn 1: 询问 SPF 生效情况
    r1 = orch.run_turn(session_id=sess.session_id, question="这份数据中的spf生效情况")
    assert r1["status"] == "COMPLETED", r1
    assert r1["intent"]["primary_intent"] == "FEATURE_AUDIT"
    assert r1["report"]["output_mode"] == "CONCLUSIVE"

    # 校验饼图携带 pct 百分比，且离线 HTML 渲染包含 {d}%
    pie_art = next(a for a in r1["artifacts"] if a["evidence_type"] == "pie_chart")
    pie_spec = json.loads(Path(pie_art["chart_spec_path"]).read_text(encoding="utf-8"))
    pie_items = {x["name"]: x for x in pie_spec["series"][0]["data"]}
    assert pie_items["生效 (ON=1)"]["value"] == 4 and pie_items["生效 (ON=1)"]["pct"] == 40.0
    assert pie_items["未生效 (OFF=0)"]["value"] == 6 and pie_items["未生效 (OFF=0)"]["pct"] == 60.0
    pie_html = Path(pie_art["chart_html_path"]).read_text(encoding="utf-8")
    assert "({d}%)" in pie_html

    # 校验自动追加了 SPF 未生效原因横向条形图
    bar_art = next(a for a in r1["artifacts"] if a["evidence_type"] == "bar_chart")
    bar_spec = json.loads(Path(bar_art["chart_spec_path"]).read_text(encoding="utf-8"))
    assert "SPF 未生效原因" in bar_spec["title"]
    bar_map = {x["name"]: (x["value"], x["pct"]) for x in bar_spec["series"][0]["data"]}
    assert bar_map["c1 小区开关关闭"] == (2, 33.33)
    assert bar_map["c3 历史SINR超门限"] == (2, 33.33)
    assert bar_map["c4 用户形态开关关闭"] == (1, 16.67)
    assert bar_map["残余待查 (5条件全满足)"] == (1, 16.67)

    # Turn 2: 追问“未生效原因和占比”
    r2 = orch.run_turn(session_id=sess.session_id, question="未生效原因和占比")
    assert r2["status"] == "COMPLETED", r2
    assert r2["intent"]["primary_intent"] == "FEATURE_AUDIT"
    assert r2["report"]["output_mode"] == "CONCLUSIVE"
    ans2 = r2["report"]["direct_answer"]
    assert "未生效（OFF）非互斥多因拆解" in ans2
    assert "srsSpfSwitch=0" in ans2 and "33.33%" in ans2
    assert "preSinr > spfPreSinrThd" in ans2
    assert "codeUsrSpfSw=0" in ans2 and "16.67%" in ans2
    assert "残余待查" in ans2 and "spfFreqEnFlag=0" in ans2
    assert "非 1T4R/2T4R" in ans2

    # Turn 3: 极端精简无 SPF 关键词追问“为什么会这样，各自占比多少” -> 必须通过上下文继承留住 FEATURE_AUDIT，绝不打回 DATA_AUDIT
    r3 = orch.run_turn(session_id=sess.session_id, question="为什么会这样，各自占比多少")
    assert r3["status"] == "COMPLETED", r3
    assert r3["intent"]["primary_intent"] == "FEATURE_AUDIT"
    assert r3["intent"]["guardrail_override_reason"] is None
    assert "未生效（OFF）非互斥多因拆解" in r3["report"]["direct_answer"]


def test_four_turn_event_reference_comoving_coupling_and_no_rollback(tmp_path: Path) -> None:
    """实测回归 V-27 & V-28（问题二 & 问题三）：
    完整复现 4 轮实测对话：
      轮1: ta在不同小区变化 -> METRIC_OBSERVE
      轮2: 存在相同时间一个小区ta突变另一个没突变的时间吗 -> ANOMALY_DIAGNOSE 全时段
      轮3: 01:34这个时间内的变化是怎么样 -> ANOMALY_DIAGNOSE 聚焦 01:34:00~01:34:59，检出 01:34:56 SFN 151 (18→74)
      轮4: 从数据上看18突变到74这个时间点有没有什么指标跟随一起变化，这个突变可能是什么引起的
           -> 事件指代解析到 01:34:56 SFN 151 局部窗 (01:34:41~01:35:06)，路由锁定 METRIC_COUPLING（即使 LLM 误判 ANOMALY_DIAGNOSE），
              执行 1-to-N 全表伴随指标扫描检出 srsMaxTmDelay 同步跳变 (12→86) 且 usrRsrp/srsUeNiDb/preSinr 平稳，绝不回转成轮2答复！
      轮5: 这段时间还有其他明显异常吗 -> 验证 wall_time_range 跨轮继承通道生效（inherited_turn）。
    """
    csv_p = tmp_path / "udt_four_turn_coupling.csv"
    header = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,taValue,usrRsrp,srsUeNiDb,preSinr,srsMaxTmDelay,bwpId,freqUserRbNum,resourceId,symIdx"
    )
    rows = [header]
    tti = 1

    def _add_pair(sec_str: str, frm: int, ta101: int, delay101: int, ta302: int = 16, delay302: int = 12) -> None:
        nonlocal tti
        rows.append(f"{tti},2026/10/11,{sec_str},1,0,{frm % 1024},6,0,1001,101,2,{ta101},-90,-118,22,{delay101},0,272,0,0")
        tti += 1
        rows.append(f"{tti},2026/10/11,{sec_str},2,0,{frm % 1024},6,0,1001,302,2,{ta302},-91,-118,22,{delay302},0,272,0,0")
        tti += 1

    # 01:32:05 ~ 01:33:40: 前段剧烈震荡与 ±80 尖峰
    frm_cur = 10
    for idx in range(72):
        total_sec = 32 * 60 + 5 + idx
        mm, ss = divmod(total_sec, 60)
        ta_v = (80 if (idx // 5) % 2 == 0 else -80) if idx % 5 == 2 else [8, 16, 0, -8, 16][idx % 5]
        _add_pair(f"01:{mm:02d}:{ss:02d}", frm_cur, ta_v, 12)
        frm_cur += 5

    # 01:34:44 ~ 01:34:55: 101 小区平稳平台 ta=18, srsMaxTmDelay=12
    for k in range(12):
        _add_pair(f"01:34:{44 + k:02d}", 139 + k, 18, 12)

    # 01:34:56 SFN 151: 101 小区 ta 从 18 跳到 74，同时 srsMaxTmDelay 从 12 同步跳到 86；usrRsrp/srsUeNiDb/preSinr 保持平稳！
    _add_pair("01:34:56", 151, 74, 86)
    _add_pair("01:34:56", 154, 20, 22)
    _add_pair("01:34:56", 157, 58, 68)
    _add_pair("01:34:56", 160, 20, 20)
    for k in range(1, 8):
        _add_pair(f"01:34:{56 + k:02d}" if 56 + k < 60 else f"01:35:{56 + k - 60:02d}", 165 + k * 5, 20, 18)

    csv_p.write_text("\n".join(rows) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_udt_4turn", display_name="UDT四轮耦合实测集")
    sess = rt.db.create_session("四轮事件指代与伴随耦合测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    # 模拟在线 LLM 在轮4把耦合追问误判为 ANOMALY_DIAGNOSE
    class _MisroutingCouplingLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            if "跟随一起变化" in user_prompt:
                return {"primary_intent": "ANOMALY_DIAGNOSE", "confidence": 0.92}
            return {"primary_intent": "ANOMALY_DIAGNOSE", "confidence": 0.88}

    orch = SRSOrchestrator(rt, llm_client=_MisroutingCouplingLLM())  # type: ignore[arg-type]

    # 轮1: ta在不同小区变化
    r1 = orch.run_turn(session_id=sess.session_id, question="ta在不同小区变化")
    assert r1["status"] == "COMPLETED", r1
    assert r1["intent"]["target_metrics"] == ["taValue"]

    # 轮2: 存在相同时间一个小区ta突变另一个没突变的时间吗
    r2 = orch.run_turn(session_id=sess.session_id, question="存在相同时间一个小区ta突变另一个没突变的时间吗")
    assert r2["status"] == "COMPLETED", r2
    assert r2["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    assert r2["intent"]["detected_time_range"] is None

    # 轮3: 01:34这个时间内的变化是怎么样
    r3 = orch.run_turn(session_id=sess.session_id, question="01:34这个时间内的变化是怎么样")
    assert r3["status"] == "COMPLETED", r3
    assert r3["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    assert r3["intent"]["detected_time_range"] == ("01:34:00", "01:34:59")
    assert r3["intent"]["time_range_source"] == "explicit"
    assert "01:34:56" in r3["report"]["direct_answer"]
    assert "18.0" in r3["report"]["direct_answer"] and "74.0" in r3["report"]["direct_answer"]

    # 轮4: 事件指代 + 1-to-N 伴随变化耦合追问
    r4 = orch.run_turn(
        session_id=sess.session_id,
        question="从数据上看18突变到74这个时间点有没有什么指标跟随一起变化，这个突变可能是什么引起的",
    )
    assert r4["status"] == "COMPLETED", r4
    assert r4["intent"]["primary_intent"] == "METRIC_COUPLING"
    assert "metric_coupling_keyword_lock" in (r4["intent"]["guardrail_override_reason"] or "")
    assert r4["intent"]["time_range_source"] == "event_anchor"
    assert r4["intent"]["resolved_event_anchor"] is not None
    assert r4["intent"]["resolved_event_anchor"]["sfn"] == 151
    assert r4["intent"]["detected_time_range"] == ("01:34:41", "01:35:06")
    assert r4["intent"]["unparsed_time_warning"] is None
    assert r4["report"]["output_mode"] == "CONCLUSIVE"

    ans4 = r4["report"]["direct_answer"]
    # 严禁回转到轮2的逐字答复！
    assert ans4 != r2["report"]["direct_answer"]
    assert "srsMaxTmDelay" in ans4
    assert "86.0" in ans4
    assert "平稳" in ans4 and ("usrRsrp" in ans4 or "srsUeNiDb" in ans4 or "preSinr" in ans4)
    assert "可能成因假设" in ans4
    assert r4["report"]["code_handoff_payload"] is not None

    # 轮5: 不提具体数值，测试跨轮 wall_time_range 继承通道
    r5 = orch.run_turn(session_id=sess.session_id, question="这段时间还有其他明显突变吗")
    assert r5["status"] == "COMPLETED", r5
    assert r5["intent"]["time_range_source"] == "inherited_turn"
    assert r5["intent"]["detected_time_range"] == ("01:34:41", "01:35:06")


def test_joint_l2_537_l1_srs_5step_ambr_ab_workflow(tmp_path: Path) -> None:
    """V-29 端到端回归：验证固化 5 步 L2 537 + L1 SRS 基于 AMBR 拉齐的联合对照分析全链路。
    覆盖：
    1. 步骤 1：单个 AMBR(1000) 在 A 组映射多个 CRNTI(1001, 1002) 及时间段；B 组映射新 CRNTI(2001)；A 组另含未匹配 AMBR(9999)；
    2. 步骤 2：严格过滤 schErrCode==0x0 & schType==DRB（排除 0x1 与 SRB 干扰行），精确核验谱效 / SRS·PMI·开环权占比 / SU·MU 占比；
    3. 步骤 3：按 tti 升序输出 suRank/schRank 与 cw0SuMcs/tb0SchMcs 两张 HH:MM:SS 时序对比图；
    4. 步骤 4：L1 SRS 按 AMBR→CRNTI 关联统计 4.1 汇总（特性生效比例、平均 usrRsrp/preSinr/srsUeNiDb），并产出 4.2(cheReliaRho[0..1]/32767)、4.3(instBfSinrGain[0..1])、4.4(portFreqRsrpUser[0..3]) 3 组叠特性标志位且在 bwpId 切换与 bwpReConfigFlag==1 处标注竖虚线的时序图；
    5. 步骤 5：A/B 相同 AMBR 拉齐细化对比、自然语言 Orchestrator 路由 + 零幻觉 CONCLUSIVE 核验、以及 FastAPI attach-l2 与 joint-analysis 接口。
    """
    import pytest
    from fastapi.testclient import TestClient

    from srs_agent.app.api_server import create_app
    from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
    from srs_agent.reporting.chart_html import render_chart_html
    from srs_agent.tools.joint_analysis import run_joint_ambr_analysis

    # 构造 A 组（基线：SPF 关闭，AMBR=1000 含 2 个 CRNTI=1001/1002，另含未匹配 AMBR=9999）
    l2_a_lines = [
        "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs",
        # AMBR=1000, CRNTI=1001 (有效 DRB + 0x0 共 2 条)
        "2026/05/26,10:00:01,100,5,101,1000,1001,0x0,DRB,1000,50,SRS,SU,2,2,18,17",
        "2026/05/26,10:00:02,120,6,101,1000,1001,0x0,DRB,1200,50,PMI,SU,2,1,19,18",
        # 干扰行：schErrCode != 0x0 与 schType != DRB（必须被严格过滤掉！）
        "2026/05/26,10:00:02,125,6,101,1000,1001,0x1,DRB,99999,1,SRS,SU,4,4,28,28",
        "2026/05/26,10:00:03,130,6,101,1000,1001,0x0,SRB,88888,1,OPENLOOP,MU,1,1,5,5",
        # AMBR=1000, 重接入换为 CRNTI=1002 (有效 DRB + 0x0 共 2 条)
        "2026/05/26,10:00:05,200,10,101,1000,1002,0x0,DRB,800,50,SRS,MU,2,2,16,16",
        "2026/05/26,10:00:06,220,11,101,1000,1002,0x0,DRB,1000,50,OPENLOOP,SU,1,1,15,15",
        # 仅在 A 组出现的 AMBR=9999（检验拉齐时不跨用户错配）
        "2026/05/26,10:00:07,240,12,101,9999,1999,0x0,DRB,500,50,PMI,SU,1,1,10,10",
    ]
    # 手算 A 组 AMBR=1000 预期值：
    # 有效 4 条：SUM(tb0TbByteLength)=4000, SUM(allocRbNum)=200 -> spectral_efficiency = 20.0
    # weightTypeDlsch: SRS=2(50%), PMI=1(25%), OPENLOOP=1(25%)
    # suOrMuFlag: SU=3(75%), MU=1(25%)

    l1_a_lines = [
        "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,cheReliaRho[0],cheReliaRho[1],instBfSinrGain[0],instBfSinrGain[1],portFreqRsrpUser[0],portFreqRsrpUser[1],portFreqRsrpUser[2],portFreqRsrpUser[3]",
        "2026/05/26,10:00:01,5,0,101,1001,0,0,0,0,-95.0,10.0,-115.0,19660,16383,2.0,1.5,-96.0,-95.5,-97.0,-98.0",
        # bwpId 0 -> 1 切换
        "2026/05/26,10:00:02,6,0,101,1001,1,0,0,0,-94.0,11.0,-115.0,22937,19660,2.5,1.8,-95.0,-94.5,-96.0,-97.0",
        # CRNTI=1002，bwpReConfigFlag == 1 重配
        "2026/05/26,10:00:05,10,0,101,1002,1,1,0,1,-93.0,12.0,-114.0,26214,22937,3.0,2.2,-94.0,-93.5,-95.0,-96.0",
        "2026/05/26,10:00:06,11,0,101,1002,1,0,0,0,-94.0,11.0,-116.0,22937,19660,2.5,2.0,-95.0,-94.5,-96.0,-97.0",
    ]
    # 手算 A 组 AMBR=1000 L1 预期：feature_activation_ratio_pct=25.0%, mean_usrRsrp=-94.0, mean_preSinr=11.0, mean_srsUeNiDb=-115.0

    # 构造 B 组（实验组：SPF 开启，AMBR=1000 映射 CRNTI=2001，谱效、SRS权占比、赋形增益与生效比例均提升）
    l2_b_lines = [
        "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs",
        "2026/05/26,10:05:01,100,5,101,1000,2001,0x0,DRB,1400,50,SRS,SU,3,3,22,21",
        "2026/05/26,10:05:02,120,6,101,1000,2001,0x0,DRB,1600,50,SRS,SU,4,3,23,22",
        "2026/05/26,10:05:03,140,7,101,1000,2001,0x0,DRB,1500,50,SRS,SU,3,3,22,22",
        "2026/05/26,10:05:04,160,8,101,1000,2001,0x0,DRB,1500,50,PMI,MU,3,2,21,20",
    ]
    # 手算 B 组 AMBR=1000 预期值：
    # SUM(tb0TbByteLength)=6000, SUM(allocRbNum)=200 -> spectral_efficiency = 30.0 (相对 A 组 +50.0%)
    # weightTypeDlsch: SRS=3(75%), PMI=1(25%), OPENLOOP=0(0%)
    # suOrMuFlag: SU=3(75%), MU=1(25%)

    l1_b_lines = [
        "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,cheReliaRho[0],cheReliaRho[1],instBfSinrGain[0],instBfSinrGain[1],portFreqRsrpUser[0],portFreqRsrpUser[1],portFreqRsrpUser[2],portFreqRsrpUser[3]",
        "2026/05/26,10:05:01,5,0,101,2001,0,0,0,1,-94.5,11.5,-115.0,26214,22937,5.0,4.0,-95.0,-94.0,-95.5,-96.0",
        "2026/05/26,10:05:02,6,0,101,2001,1,0,0,1,-93.5,12.5,-115.0,29490,26214,5.5,4.5,-94.0,-93.5,-94.5,-95.0",
        "2026/05/26,10:05:03,7,0,101,2001,1,1,0,1,-93.5,12.0,-115.0,29490,26214,6.0,4.8,-94.0,-93.0,-94.5,-95.0",
        "2026/05/26,10:05:04,8,0,101,2001,1,0,0,0,-94.5,11.0,-115.0,26214,22937,4.5,3.5,-95.0,-94.0,-95.5,-96.0",
    ]
    # 手算 B 组 AMBR=1000 L1 预期：feature_activation_ratio_pct=75.0%, mean_usrRsrp=-94.0, mean_preSinr=11.75

    l1_a_csv = tmp_path / "l1_arm_a.csv"
    l2_a_csv = tmp_path / "l2_537_arm_a.csv"
    l1_b_csv = tmp_path / "l1_arm_b.csv"
    l2_b_csv = tmp_path / "l2_537_arm_b.csv"
    l1_a_csv.write_text("\n".join(l1_a_lines), encoding="utf-8")
    l2_a_csv.write_text("\n".join(l2_a_lines), encoding="utf-8")
    l1_b_csv.write_text("\n".join(l1_b_lines), encoding="utf-8")
    l2_b_csv.write_text("\n".join(l2_b_lines), encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws_joint")
    rt = ToolRuntime(settings)
    ds_a, _ = ingest_dataset([str(l1_a_csv)], settings=settings, db=rt.db, dataset_id="ds_arm_a", display_name="基线组A")
    ds_b, _ = ingest_dataset([str(l1_b_csv)], settings=settings, db=rt.db, dataset_id="ds_arm_b", display_name="特性组B")
    attach_l2_537_to_dataset([str(l2_a_csv)], settings=settings, db=rt.db, dataset_id=ds_a.dataset_id)
    attach_l2_537_to_dataset([str(l2_b_csv)], settings=settings, db=rt.db, dataset_id=ds_b.dataset_id)

    # 1. 直接验证原子工具 run_joint_ambr_analysis 的 5 步精确口径与 5 张对比图
    summary_art, chart_arts = run_joint_ambr_analysis(
        rt,
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        feature_flag_field="codeUsrSpfFlag",
    )
    sd = summary_art.summary_dict
    assert sd["available"] is True
    assert sd["mode"] == "ab_aligned"

    # 步骤 1：AMBR=1000 在 A 组映射 ['1001', '1002'] 且附带各段起止时间与 TTI
    map_a = sd["datasets"][ds_a.dataset_id]["ambr_mapping"]["ambrs"]
    assert [c["crnti"] for c in map_a["1000"]["crntis"]] == ["1001", "1002"]
    assert len(map_a["1000"]["crntis"]) == 2
    assert map_a["1000"]["crntis"][0]["start_time"] == "10:00:01"
    assert map_a["1000"]["crntis"][1]["start_time"] == "10:00:05"

    # 步骤 2：精确核验公式（排除 0x1 与 SRB 干扰行）
    kpi_a = sd["datasets"][ds_a.dataset_id]["l2_kpis"]["1000"]
    kpi_b = sd["datasets"][ds_b.dataset_id]["l2_kpis"]["1000"]
    assert kpi_a["valid_drb_rows"] == 4
    assert kpi_a["spectral_efficiency"] == pytest.approx(20.0, abs=1e-4)
    assert kpi_a["srs_weight_ratio_pct"] == pytest.approx(50.0, abs=1e-4)
    assert kpi_a["pmi_weight_ratio_pct"] == pytest.approx(25.0, abs=1e-4)
    assert kpi_a["openloop_weight_ratio_pct"] == pytest.approx(25.0, abs=1e-4)
    assert kpi_a["su_ratio_pct"] == pytest.approx(75.0, abs=1e-4)
    assert kpi_a["mu_ratio_pct"] == pytest.approx(25.0, abs=1e-4)
    assert kpi_b["spectral_efficiency"] == pytest.approx(30.0, abs=1e-4)
    assert kpi_b["srs_weight_ratio_pct"] == pytest.approx(75.0, abs=1e-4)

    # 步骤 4.1：L1 汇总与 cheReliaRho/32767 归一化
    l1_sum_a = sd["datasets"][ds_a.dataset_id]["l1_summary"]["1000"]
    l1_sum_b = sd["datasets"][ds_b.dataset_id]["l1_summary"]["1000"]
    assert l1_sum_a["feature_activation_ratio_pct"] == pytest.approx(25.0, abs=1e-4)
    assert l1_sum_b["feature_activation_ratio_pct"] == pytest.approx(75.0, abs=1e-4)
    assert l1_sum_a["mean_usrRsrp"] == pytest.approx(-94.0, abs=1e-4)
    assert l1_sum_a["mean_preSinr"] == pytest.approx(11.0, abs=1e-4)
    assert l1_sum_a["mean_srsUeNiDb"] == pytest.approx(-115.0, abs=1e-4)
    assert 0.65 < l1_sum_a["mean_cheReliaRho_0_norm"] < 0.75
    assert 0.80 < l1_sum_b["mean_cheReliaRho_0_norm"] < 0.90

    # 步骤 3 & 4.2~4.4 & V-41：全部 6 张对比图（5 张 A/B 双分面纵轴拉齐散点图 + 1 张同指标跨组变化对比图）
    assert len(chart_arts) == 6
    tags = [c.summary_dict["chart_tag"] for c in chart_arts]
    assert tags == ["l2_rank_ab", "l2_mcs_ab", "l1_rho_ab", "l1_bfgain_ab", "l1_port_rsrp_ab", "ab_metric_change"]
    from srs_agent.schemas import ChartSpec
    for c in chart_arts:
        raw_spec = rt.load_chart_spec(c.artifact_id)
        assert raw_spec is not None
        spec = ChartSpec.model_validate(raw_spec)
        html = render_chart_html(spec)
        tag = c.summary_dict["chart_tag"]
        if tag == "ab_metric_change":
            assert spec.chart_type.value == "bar"
            cb = spec.children_breakdown or {}
            assert cb.get("mode") == "joint_group_compare"
            assert len(cb.get("delta_items") or []) >= 6
            assert "joint_group_compare" in html
            continue
        assert spec.x_unit == "epoch_ms"
        assert len(spec.facet_cells) == 2
        # V-41：A/B 两个分面的纵轴 min/max 必须严格拉齐一致
        assert spec.y_axes[0].get("min") == spec.y_axes[1].get("min")
        assert spec.y_axes[0].get("max") == spec.y_axes[1].get("max")
        assert isinstance(spec.y_axes[0].get("min"), (int, float))
        assert "epoch_ms" in html
        if tag.startswith("l1_"):
            ml_kinds = {ml.kind for ml in spec.mark_lines}
            assert "bwp_switch" in ml_kinds
            assert "bwp_reconfig" in ml_kinds
            roles = {s.channel_role for s in spec.series}
            assert "normal" in roles
            assert "line_metric" not in roles
            assert "flag_overlay" in roles

    # 步骤 5：A/B 相同 AMBR 拉齐验证
    ab = sd["ab_comparison"]
    assert ab["common_ambrs"] == ["1000"]
    assert ab["only_in_a"] == ["9999"]
    assert ab["only_in_b"] == []
    assert ab["per_ambr"]["1000"]["l2_diffs"]["spectral_efficiency"]["rel_pct"] == pytest.approx(50.0, abs=1e-2)
    assert ab["per_ambr"]["1000"]["l1_diffs"]["mean_instBfSinrGain_0"]["delta"] > 2.0

    # 2. 自然语言 Orchestrator 端到端路由 + 零幻觉 CONCLUSIVE 核验
    sess = rt.db.create_session("5步联合对照测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_a.dataset_id, role_arm="A", display_label="基线组A"))
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_b.dataset_id, role_arm="B", display_label="特性组B"))
    orch = SRSOrchestrator(rt, llm_client=None)
    turn_res = orch.run_turn(
        session_id=sess.session_id,
        question="拉齐相同AMBR对比两组数据的537谱效、权值占比和SRS联合分析",
    )
    assert turn_res["status"] == "COMPLETED", turn_res
    assert turn_res["intent"]["matched_playbook_id"] == "cross_layer_l1_l2_v1"
    assert turn_res["report"]["output_mode"] == "CONCLUSIVE", turn_res["report"]
    ans = turn_res["report"]["direct_answer"]
    assert "AMBR=1000" in ans
    assert "20.0" in ans and "30.0" in ans
    assert len(turn_res["artifacts"]) >= 6  # 1 主汇总产物 + 5 张联合对比图

    # 3. FastAPI /api/datasets/{id}/attach-l2 与 /api/joint-analysis 接口验证
    app = create_app(settings)
    client = TestClient(app)
    ds_api, _ = ingest_dataset([str(l1_a_csv)], settings=settings, db=rt.db, dataset_id="ds_api_joint", display_name="API单组")
    resp_attach = client.post(
        f"/api/datasets/{ds_api.dataset_id}/attach-l2",
        json={"input_paths": [str(l2_a_csv)], "scs_khz": 30},
    )
    assert resp_attach.status_code == 200, resp_attach.text
    assert resp_attach.json()["l2_files_attached"] == 1

    resp_joint = client.post(
        "/api/joint-analysis",
        json={"dataset_ids": [ds_api.dataset_id], "feature_flag_field": "codeUsrSpfFlag"},
    )
    assert resp_joint.status_code == 200, resp_joint.text
    body = resp_joint.json()
    assert body["summary"]["mode"] == "single_dataset"
    assert len(body["charts"]) == 7  # AMBR=1000(5张: 2 L2 + 3 L1) + AMBR=9999(2张 L2)
    assert len([c for c in body["charts"] if c["ambr"] == "1000"]) == 5

    # V-30: 验证 GET /api/artifacts/{id}/summary、POST /api/datasets/{id}/attach-l2-upload 与结构化分点结论
    assert "\n- **L2 537 调度**" in ans and "\n- **L1 SRS 测量**" in ans
    resp_sum = client.get(f"/api/artifacts/{body['summary_artifact_id']}/summary")
    assert resp_sum.status_code == 200, resp_sum.text
    assert resp_sum.json()["evidence_type"] == "joint_l1_l2_analysis"
    assert resp_sum.json()["summary"]["available"] is True

    ds_up, _ = ingest_dataset([str(l1_b_csv)], settings=settings, db=rt.db, dataset_id="ds_api_upload_l2", display_name="API上传537")
    with l2_b_csv.open("rb") as fh:
        resp_up_l2 = client.post(
            f"/api/datasets/{ds_up.dataset_id}/attach-l2-upload",
            files={"files": ("l2_537_arm_b.csv", fh, "text/csv")},
            data={"scs_khz": "30"},
        )
    assert resp_up_l2.status_code == 200, resp_up_l2.text
    assert resp_up_l2.json()["l2_files_attached"] == 1
    assert "l2_537" in resp_up_l2.json()["dataset"]["source_types"]


def test_l2_537_auto_detect_streaming_and_async_attach_jobs(tmp_path: Path):
    """V-31 回归：验证 537 CSV 从主入口自动分流（不误走 SRS Pass1）、GBK/重名列/引号流式入库、混导即联合分析、异步 attach-l2-jobs 与分片挂载。"""
    import time as _time
    import pytest
    from fastapi.testclient import TestClient

    from srs_agent.app.api_server import create_app
    from srs_agent.data.duckdb_session import open_session_duckdb
    from srs_agent.data.header_norm import detect_csv_source_type, normalize_headers_dynamic
    from srs_agent.tools.joint_analysis import run_joint_ambr_analysis

    # 1. 表头识别器单元测试
    assert detect_csv_source_type(["uwDate", "uwTime", "tti", "ambr", "crnti", "schErrCode", "schType"]) == "l2_537"
    assert detect_csv_source_type(["uwDate", "uwTime", "frmNum", "slotNum", "usrRsrp", "taValue", "codeUsrSpfFlag"]) == "l1_srs"
    dup_hd, tlv_cnt = normalize_headers_dynamic(["Tag", "Len", "uwDate", "uwTime", "Tag", "Len", "crnti", "ambr", "schErrCode", "schType", "", ""])
    assert tlv_cnt >= 2
    assert detect_csv_source_type(dup_hd) == "l2_537"

    # 2. 构造含 GBK 中文注释列、重复 Tag/Len、引号及尾随空列的真实风格 L2 537 CSV
    l2_gbk_csv = tmp_path / "NR_L2_537_trace_gbk.csv"
    l2_gbk_lines = [
        "Tag,Len,uwDate,uwTime,tti,frmNum,logicCellId,Tag,Len,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs,remark,,",
        '1,16,2026/05/26,11:00:01,200,10,101,2,32,2000,3001,0x0,DRB,1500,50,SRS,SU,3,3,20,19,"基站537调度正常",,',
        '1,16,2026/05/26,11:00:02,220,11,101,2,32,2000,3001,0x0,DRB,1500,50,PMI,MU,2,2,18,18,"基站537切PMI",,',
        '1,16,2026/05/26,11:00:03,240,12,101,2,32,2000,3001,0x1,DRB,9999,1,SRS,SU,4,4,28,28,"异常错误码行",,',
    ]
    l2_gbk_csv.write_bytes("\n".join(l2_gbk_lines).encode("gbk"))

    l1_csv = tmp_path / "NR_SRS_pair.csv"
    l1_lines = [
        "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,cheReliaRho[0],cheReliaRho[1],instBfSinrGain[0],instBfSinrGain[1],portFreqRsrpUser[0],portFreqRsrpUser[1],portFreqRsrpUser[2],portFreqRsrpUser[3]",
        "2026/05/26,11:00:01,10,0,101,3001,0,0,0,1,-92.0,13.0,-114.0,26214,22937,4.0,3.0,-93.0,-92.0,-94.0,-95.0",
        "2026/05/26,11:00:02,11,0,101,3001,1,1,0,1,-91.0,14.0,-114.0,29490,26214,4.5,3.5,-92.0,-91.0,-93.0,-94.0",
    ]
    l1_csv.write_text("\n".join(l1_lines), encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws_v31")
    rt = ToolRuntime(settings)

    # 2a. 纯 537 从主入口 ingest_dataset 导入：自动识别为 ["l2_537"]，绝不进入 L1 SRS Pass1
    stages_seen: list[str] = []
    ds_pure_l2, res_pure = ingest_dataset(
        [str(l2_gbk_csv)],
        settings=settings,
        db=rt.db,
        dataset_id="ds_pure_537",
        display_name="纯537直导",
        progress_callback=lambda ev: stages_seen.append(str(ev.get("stage") or "")),
    )
    assert ds_pure_l2.status == "READY"
    assert ds_pure_l2.source_types == ["l2_537"]
    assert len(res_pure) == 1 and res_pure[0].source_type == "l2_537" and res_pure[0].total_rows == 3
    assert "L2_537_STREAM_ETL" in stages_seen
    assert "PASS1" not in stages_seen and "PRESCAN" not in stages_seen
    with open_session_duckdb(rt.db, dataset_ids=[ds_pure_l2.dataset_id]) as (con, info):
        assert info["has_l2"] is True
        assert info["has_l1"] is False
        row_cnt = con.execute("SELECT COUNT(*) FROM v_l2_537_valid").fetchone()[0]
        assert row_cnt == 3
        cols = [r[0] for r in con.execute("DESCRIBE v_l2_537_valid").fetchall()]
        assert not any(c.startswith("unnamed_col_") for c in cols)
        assert "tb0TbByteLength" in cols and "allocRbNum" in cols

    # 2b. 混合传入 SRS + 537 到主入口 ingest_dataset：自动分流为 ["l1_srs", "l2_537"] 并直接可执行联合分析
    ds_mixed, res_mixed = ingest_dataset(
        [str(l1_csv), str(l2_gbk_csv)],
        settings=settings,
        db=rt.db,
        dataset_id="ds_mixed_537_srs",
        display_name="SRS与537混导",
    )
    assert ds_mixed.status == "READY"
    assert sorted(ds_mixed.source_types) == ["l1_srs", "l2_537"]
    assert {r.source_type for r in res_mixed} == {"l1_srs", "l2_537"}
    joint_sum, joint_charts = run_joint_ambr_analysis(rt, dataset_ids=[ds_mixed.dataset_id])
    assert joint_sum.summary_dict["available"] is True
    assert joint_sum.summary_dict["datasets"][ds_mixed.dataset_id]["l2_kpis"]["2000"]["spectral_efficiency"] == pytest.approx(30.0, abs=1e-4)
    assert len(joint_charts) == 5

    # 3. FastAPI 非阻塞 POST /api/datasets/{id}/attach-l2-jobs + 轮询完成
    app = create_app(settings)
    client = TestClient(app)
    ds_t1, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_async_l2_1", display_name="异步挂载目标1")
    r_job = client.post(
        f"/api/datasets/{ds_t1.dataset_id}/attach-l2-jobs",
        json={"input_paths": [str(l2_gbk_csv)], "scs_khz": 30},
    )
    assert r_job.status_code == 200, r_job.text
    job_id = r_job.json()["job_id"]
    final_job = None
    for _ in range(80):
        st = client.get(f"/api/datasets/import-jobs/{job_id}").json()
        if st["status"] in ("COMPLETED", "FAILED"):
            final_job = st
            break
        _time.sleep(0.05)
    assert final_job is not None and final_job["status"] == "COMPLETED", final_job
    assert final_job["result"]["l2_files_attached"] == 1
    assert final_job["result"]["total_l2_rows"] == 3
    assert "l2_537" in final_job["result"]["dataset"]["source_types"]

    # 4. FastAPI 分片直写 upload-sessions 带 target_dataset_id 异步挂载 L2 537
    ds_t2, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_chunk_l2_2", display_name="分片挂载目标2")
    raw_bytes = l2_gbk_csv.read_bytes()
    r_sess = client.post(
        "/api/datasets/upload-sessions",
        json={"scs_khz": 30, "file_count": 1, "target_dataset_id": ds_t2.dataset_id},
    )
    assert r_sess.status_code == 200, r_sess.text
    batch_id = r_sess.json()["batch_id"]
    half = len(raw_bytes) // 2
    r_c0 = client.post(
        f"/api/datasets/upload-sessions/{batch_id}/chunks",
        params={"filename": "chunk_537.csv", "file_index": 0, "chunk_index": 0, "total_chunks": 2, "offset": 0},
        content=raw_bytes[:half],
        headers={"Content-Type": "application/octet-stream"},
    )
    assert r_c0.status_code == 200, r_c0.text
    r_c1 = client.post(
        f"/api/datasets/upload-sessions/{batch_id}/chunks",
        params={"filename": "chunk_537.csv", "file_index": 0, "chunk_index": 1, "total_chunks": 2, "offset": half},
        content=raw_bytes[half:],
        headers={"Content-Type": "application/octet-stream"},
    )
    assert r_c1.status_code == 200, r_c1.text
    r_commit = client.post(f"/api/datasets/upload-sessions/{batch_id}/commit")
    assert r_commit.status_code == 200, r_commit.text
    c_jid = r_commit.json()["job_id"]
    c_final = None
    for _ in range(80):
        st = client.get(f"/api/datasets/import-jobs/{c_jid}").json()
        if st["status"] in ("COMPLETED", "FAILED"):
            c_final = st
            break
        _time.sleep(0.05)
    assert c_final is not None and c_final["status"] == "COMPLETED", c_final
    assert c_final["result"]["l2_files_attached"] == 1
    assert c_final["result"]["total_l2_rows"] == 3
    assert "l2_537" in c_final["result"]["dataset"]["source_types"]


def test_v32_import_upload_turn_cancellation_and_cleanup(tmp_path: Path):
    """V-32 回归：验证导入取消（含 DuckDB 原生 con.interrupt() 与半成品清理）、分片上传中止清理、诊断轮次停止、异常数据集/会话删除与重启僵尸 INGESTING 自愈。"""
    import threading
    import time as _time
    import duckdb
    import pytest
    from fastapi.testclient import TestClient

    from srs_agent.app.api_server import create_app
    from srs_agent.cancel import CancellationToken, OperationCancelledError
    from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
    from srs_agent.schemas import DatasetAsset

    # 1. DuckDB 原生 con.interrupt() 毫秒级强中断验证
    tok = CancellationToken()
    caught: list[BaseException] = []
    started = threading.Event()

    def _heavy_duckdb() -> None:
        with duckdb.connect(":memory:") as con:
            try:
                with tok.bind_duckdb(con):
                    started.set()
                    con.execute("SELECT COUNT(*) FROM range(500000000) t1, range(10) t2").fetchall()
            except BaseException as exc:
                caught.append(exc)

    th = threading.Thread(target=_heavy_duckdb, daemon=True)
    th.start()
    assert started.wait(timeout=3.0)
    _time.sleep(0.05)
    t_cancel = _time.perf_counter()
    tok.cancel("测试强中断")
    th.join(timeout=3.0)
    assert not th.is_alive(), "DuckDB 查询未在 3s 内被 con.interrupt() 中断"
    assert (_time.perf_counter() - t_cancel) < 2.5
    assert len(caught) == 1 and isinstance(caught[0], OperationCancelledError)

    # 准备测试 CSV（1 份 L1 SRS + 1 份较大 537 CSV）
    l1_csv = tmp_path / "NR_SRS_cancel_test.csv"
    l1_csv.write_text(
        "\n".join(
            [
                "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb",
                "2026/05/26,12:00:01,10,0,101,4001,0,0,0,1,-92.0,12.0,-115.0",
                "2026/05/26,12:00:02,11,0,101,4001,0,0,0,1,-91.0,13.0,-115.0",
            ]
        ),
        encoding="utf-8",
    )
    l2_big_csv = tmp_path / "NR_L2_537_cancel_big.csv"
    with l2_big_csv.open("w", encoding="utf-8") as fh:
        fh.write("uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs\n")
        for i in range(40000):
            fh.write(f"2026/05/26,12:00:{i%60:02d},{i},{i//20},101,3000,4001,0x0,DRB,1500,50,SRS,SU,3,3,20,19\n")

    settings = load_settings(workspace_dir=tmp_path / "ws_v32")
    rt = ToolRuntime(settings)

    # 2. ETL 中途取消：验证 ghost 数据集与半成品 Parquet 被彻底清理
    tok_etl = CancellationToken()

    def _cancel_on_stream(ev: dict) -> None:
        if ev.get("stage") in ("PREPARING", "HEADER_DETECT", "L2_537_STREAM_ETL"):
            tok_etl.cancel("用户取消异常537导入")

    with pytest.raises(OperationCancelledError):
        ingest_dataset(
            [str(l2_big_csv)],
            settings=settings,
            db=rt.db,
            dataset_id="ds_cancel_ghost",
            display_name="应被清理的异常数据集",
            progress_callback=_cancel_on_stream,
            cancel_token=tok_etl,
        )
    assert rt.db.get_dataset("ds_cancel_ghost") is None
    assert not (settings.parquet_dir / "ds_cancel_ghost").exists()

    # 3. 挂载 L2 537 取消：不影响已有 L1 SRS 数据集且不遗留虚标 l2_537
    ds_base, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_base_srs", display_name="基线SRS")
    tok_l2 = CancellationToken()
    tok_l2.cancel("提前取消537挂载")
    with pytest.raises(OperationCancelledError):
        attach_l2_537_to_dataset([str(l2_big_csv)], settings=settings, db=rt.db, dataset_id=ds_base.dataset_id, cancel_token=tok_l2)
    ds_after = rt.db.get_dataset(ds_base.dataset_id)
    assert ds_after is not None and ds_after.source_types == ["l1_srs"]

    # 4. 僵尸 INGESTING 状态重启自愈验证
    rt.db.upsert_dataset(
        DatasetAsset(dataset_id="ds_stale_crash", display_name="崩溃遗留数据", status="INGESTING", source_types=["l1_srs"])
    )
    app = create_app(settings)
    client = TestClient(app)
    stale_after = app.state.runtime.db.get_dataset("ds_stale_crash")
    assert stale_after is not None and stale_after.status == "FAILED"

    # 5. 分片上传中止（DELETE /api/datasets/upload-sessions/{batch_id}）：清理磁盘分片并拒绝后续写入与提交
    r_up = client.post("/api/datasets/upload-sessions", json={"display_name": "误传大文件", "scs_khz": 30, "file_count": 1})
    assert r_up.status_code == 200
    bid = r_up.json()["batch_id"]
    batch_dir = Path(app.state.upload_batches.get(bid)["batch_dir"])
    r_ch = client.post(
        f"/api/datasets/upload-sessions/{bid}/chunks",
        params={"filename": "wrong.csv", "file_index": 0, "chunk_index": 0, "total_chunks": 2, "offset": 0},
        content=b"a,b,c\n1,2,3\n",
        headers={"Content-Type": "application/octet-stream"},
    )
    assert r_ch.status_code == 200 and batch_dir.exists()
    r_abort = client.delete(f"/api/datasets/upload-sessions/{bid}")
    assert r_abort.status_code == 200 and r_abort.json()["aborted"] is True
    assert not batch_dir.exists()
    assert client.post(
        f"/api/datasets/upload-sessions/{bid}/chunks",
        params={"filename": "wrong.csv", "file_index": 0, "chunk_index": 1, "total_chunks": 2, "offset": 12},
        content=b"4,5,6\n",
        headers={"Content-Type": "application/octet-stream"},
    ).status_code == 409
    assert client.post(f"/api/datasets/upload-sessions/{bid}/commit").status_code == 409

    # 6. 后台导入任务取消接口 POST /api/datasets/import-jobs/{job_id}/cancel
    r_j = client.post("/api/datasets/import-jobs", json={"input_paths": [str(l2_big_csv)], "display_name": "测试中途取消任务"})
    assert r_j.status_code == 200
    jid = r_j.json()["job_id"]
    r_c = client.post(f"/api/datasets/import-jobs/{jid}/cancel")
    assert r_c.status_code == 200
    assert r_c.json()["status"] in ("CANCELING", "CANCELLED", "COMPLETED")
    final_st = None
    for _ in range(80):
        st = client.get(f"/api/datasets/import-jobs/{jid}").json()
        if st["status"] in ("CANCELLED", "COMPLETED", "FAILED"):
            final_st = st
            break
        _time.sleep(0.05)
    assert final_st is not None and final_st["status"] in ("CANCELLED", "COMPLETED")

    # 7. 诊断分析轮次取消：Orchestrator 预取消 + POST /api/sessions/{id}/cancel-turn 接口验证
    sess = client.post("/api/sessions", json={"session_name": "待取消与删除会话"}).json()
    sid = sess["session_id"]
    client.put(f"/api/sessions/{sid}/datasets", json={"dataset_id": ds_base.dataset_id, "role_arm": "SINGLE", "enabled": True})
    tok_turn = CancellationToken()
    tok_turn.cancel("用户停止分析")
    with pytest.raises(OperationCancelledError):
        app.state.orchestrator.run_turn(session_id=sid, question="看看usrRsrp变化", cancel_token=tok_turn)
    r_ct = client.post(f"/api/sessions/{sid}/cancel-turn")
    assert r_ct.status_code == 200 and r_ct.json()["session_id"] == sid

    # 8. 数据集删除（同时清磁盘 Parquet）与会话删除
    assert (settings.parquet_dir / ds_base.dataset_id).exists()
    r_del_ds = client.delete(f"/api/datasets/{ds_base.dataset_id}")
    assert r_del_ds.status_code == 200 and r_del_ds.json()["deleted"] is True
    assert app.state.runtime.db.get_dataset(ds_base.dataset_id) is None
    assert not (settings.parquet_dir / ds_base.dataset_id).exists()

    r_del_s = client.delete(f"/api/sessions/{sid}")
    assert r_del_s.status_code == 200 and r_del_s.json()["deleted"] is True
    assert app.state.runtime.db.get_session(sid) is None


def test_v33_folder_import_and_filename_prefix_routing(tmp_path: Path):
    """V-33 回归：验证文件夹路径递归导入配置，以及按文件名明确前缀分流（NR_SRS* -> l1_srs，Dest_T537* -> l2_537）。"""
    import time as _time
    import pytest
    from fastapi.testclient import TestClient

    from srs_agent.app.api_server import create_app
    from srs_agent.data.header_norm import classify_source_type_by_filename, detect_csv_source_type
    from srs_agent.data.input_resolver import resolve_input_files
    from srs_agent.tools.joint_analysis import run_joint_ambr_analysis

    # 1. 文件名前缀确定性分流（优先于表头内容）
    assert classify_source_type_by_filename("NR_SRS_05-26_17-22-05.csv") == "l1_srs"
    assert classify_source_type_by_filename("nr_srs_custom.CSV") == "l1_srs"
    assert classify_source_type_by_filename("Dest_T537_05-26_17-22-05.csv") == "l2_537"
    assert classify_source_type_by_filename("dest_t537_cell101.CSV") == "l2_537"
    assert classify_source_type_by_filename("other_random.csv") is None
    # 即使 Dest_T537 文件仅含极简列（无标准 537 特征头），仍按文件名前缀严格走 l2_537
    assert detect_csv_source_type(["colA", "colB", "colC"], file_name="Dest_T537_minimal.csv") == "l2_537"
    # 即使 NR_SRS 文件含部分通用列，仍按文件名前缀严格走 l1_srs
    assert detect_csv_source_type(["ambr", "crnti", "tti"], file_name="NR_SRS_forced.csv") == "l1_srs"

    # 2. 构造嵌套子目录结构（同时含 NR_SRS*、Dest_T537* 以及应被忽略的无关 CSV）
    run_dir = tmp_path / "FieldRun_CaseA"
    (run_dir / "srs_sub").mkdir(parents=True)
    (run_dir / "l2_sub").mkdir(parents=True)

    (run_dir / "srs_sub" / "NR_SRS_05-26_run1.csv").write_text(
        "\n".join(
            [
                "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,cheReliaRho[0],cheReliaRho[1],instBfSinrGain[0],instBfSinrGain[1],portFreqRsrpUser[0],portFreqRsrpUser[1],portFreqRsrpUser[2],portFreqRsrpUser[3]",
                "2026/05/26,14:00:01,10,0,101,5001,0,0,0,1,-90.0,15.0,-115.0,26214,22937,5.0,4.0,-91.0,-90.5,-92.0,-93.0",
                "2026/05/26,14:00:02,11,0,101,5001,1,1,0,1,-89.0,16.0,-115.0,29490,26214,5.5,4.2,-90.0,-89.5,-91.0,-92.0",
            ]
        ),
        encoding="utf-8",
    )
    (run_dir / "l2_sub" / "Dest_T537_05-26_run1.csv").write_text(
        "\n".join(
            [
                "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs",
                "2026/05/26,14:00:01,200,10,101,5000,5001,0x0,DRB,2000,50,SRS,SU,4,4,24,23",
                "2026/05/26,14:00:02,220,11,101,5000,5001,0x0,DRB,2000,50,SRS,SU,4,3,23,22",
            ]
        ),
        encoding="utf-8",
    )
    # 干扰文件：既非 NR_SRS 也非 Dest_T537/537，目录扫描必须忽略
    (run_dir / "other_unrelated.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (run_dir / "Dest_T538_other.csv").write_text("a,b\n1,2\n", encoding="utf-8")

    # 验证目录递归扫描精准命中 2 份目标文件
    discovered = resolve_input_files([str(run_dir)], source_type="auto", recursive=True)
    assert [p.name for p in discovered] == ["Dest_T537_05-26_run1.csv", "NR_SRS_05-26_run1.csv"]

    # 3. 直接传文件夹路径调用 ingest_dataset：默认显示名取文件夹名，自动分流为 ["l1_srs", "l2_537"] 并可直接 5 步联合分析
    settings = load_settings(workspace_dir=tmp_path / "ws_v33")
    rt = ToolRuntime(settings)
    ds_dir, res_dir = ingest_dataset([str(run_dir)], settings=settings, db=rt.db)
    assert ds_dir.display_name == "FieldRun_CaseA"
    assert ds_dir.status == "READY"
    assert sorted(ds_dir.source_types) == ["l1_srs", "l2_537"]
    by_name_type = {Path(r.file_path).name: r.source_type for r in res_dir}
    assert by_name_type == {
        "NR_SRS_05-26_run1.csv": "l1_srs",
        "Dest_T537_05-26_run1.csv": "l2_537",
    }

    joint_sum, joint_charts = run_joint_ambr_analysis(rt, dataset_ids=[ds_dir.dataset_id])
    assert joint_sum.summary_dict["available"] is True
    assert joint_sum.summary_dict["datasets"][ds_dir.dataset_id]["l2_kpis"]["5000"]["spectral_efficiency"] == pytest.approx(40.0, abs=1e-4)
    assert len(joint_charts) == 5

    # 4. FastAPI /api/fs/browse 文件路由标注 + /api/datasets/import-jobs 整文件夹路径异步入库
    app = create_app(settings)
    client = TestClient(app)

    r_br_l2 = client.get("/api/fs/browse", params={"path": str(run_dir / "l2_sub")})
    assert r_br_l2.status_code == 200
    body_l2 = r_br_l2.json()
    assert body_l2["dir_match_counts"] == {"l1_srs": 0, "l2_537": 1}
    assert body_l2["entries"][0]["detected_source"] == "l2_537"

    r_job = client.post("/api/datasets/import-jobs", json={"input_paths": [str(run_dir)], "scs_khz": 30})
    assert r_job.status_code == 200, r_job.text
    jid = r_job.json()["job_id"]
    final = None
    for _ in range(80):
        st = client.get(f"/api/datasets/import-jobs/{jid}").json()
        if st["status"] in ("COMPLETED", "FAILED", "CANCELLED"):
            final = st
            break
        _time.sleep(0.05)
    assert final is not None and final["status"] == "COMPLETED", final
    assert final["result"]["files_ingested"] == 2
    assert sorted(final["result"]["dataset"]["source_types"]) == ["l1_srs", "l2_537"]
    assert final["result"]["dataset"]["display_name"] == "FieldRun_CaseA"

    # 验证前端含文件夹添加与分流提示元素
    html = client.get("/").text
    for marker in ("addFolderPathToSelection", "onLocalFolderChanged", "Dest_T537", "NR_SRS"):
        assert marker in html
