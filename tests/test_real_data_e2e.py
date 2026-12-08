"""基于两份真实 NR_SRS 参考 CSV 的全阶段（Stage 1 ~ Stage 5）端到端集成测试。"""

from __future__ import annotations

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
