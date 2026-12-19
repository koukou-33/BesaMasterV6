"""BesaMaster v7.1 Wave 1 现场实测缺陷（W1-BUG-01 ~ W1-BUG-05）全量回归测试。

覆盖实测报告 `v71_wave1_verification_report.md` 发现的全部 5 个问题：
- W1-BUG-01: 相对 dB 极差列（usrRsrp_res_spread_db / srsUeNiDb_res_spread_db）合法放行 AVG()，
             绝对 dBm 功率列（usrRsrp / usrRsrp_round_dbm / srsUeNiDb_round_dbm）仍严格拦截；
- W1-BUG-02: v_l1_ue_sounding_round 严禁投影无源幽灵 NULL SPF 列，按需投影 kFactor/srsMaxTmDelay，
             且 BinderException 缺列提示严格限定当前视图列并给出跨视图跳转建议；
- W1-BUG-03: 倒数第 2 轮无图预警 + 最后 1 轮 FINAL_STEP_CONVERGE_WARNING + 严禁暴露内部 ts_rel_sec；
- W1-BUG-04: taValue 65535 (0xFFFF) 字典掩码 + 已标注物理测量列漏标 >=16-bit 硬件哨兵自动补漏探测；
- W1-BUG-05: 多流向量恒等 resourceId 分面自动去重（16->4）、ts_epoch_ms 中文轴名与防重叠 grid、
             joint_l1_l2 4 流自适应展示并清除陈旧 /32767 图表标题。
"""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.critic_gate import _has_bare_dbm_avg_in_sql, _is_dbm_metric
from srs_agent.agent.harness_nodes import v70_tool_executor_node
from srs_agent.agent.investigator import build_static_system_prompt
from srs_agent.agent.synthesizer import _build_v70_synth_prompts
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metrics import is_linear_power_field
from srs_agent.reporting.chart_spec import build_custom_chart_spec
from srs_agent.safe_sql import UnsafeSqlError, analyze_and_validate_readonly_sql
from srs_agent.tools.drilldown_and_sql import SqlColumnNotFoundError, run_safe_sql_tool
from srs_agent.tools.joint_analysis import run_joint_ambr_analysis
from srs_agent.tools.registry import ToolRuntime


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    repo_root = Path(__file__).resolve().parents[1]
    settings = load_settings(
        workspace_dir=tmp_path / "work",
        knowledge_dir=repo_root / "knowledge_assets",
        duckdb_threads=2,
        duckdb_memory_limit="512MB",
    )
    return ToolRuntime(settings)


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)
    return path


def _ingest_l1(rt: ToolRuntime, csv_path: Path, name: str) -> str:
    ds, _results = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        dataset_id=name,
        display_name=name,
        workers=1,
    )
    return str(ds.dataset_id)


# ---------------------------------------------------------------------------
# W1-BUG-01: Relative dB spread columns allowed in AVG() while dBm blocked
# ---------------------------------------------------------------------------


def test_w1_bug01_relative_db_spread_allowed_while_dbm_blocked(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)

    # 1. Relative dB spread columns must NOT be classified as absolute dBm
    assert is_linear_power_field("usrRsrp_res_spread_db") is False
    assert is_linear_power_field("srsUeNiDb_res_spread_db") is False
    assert is_linear_power_field("cellRsrp_diff_db") is False
    assert is_linear_power_field("usrRsrp") is True
    assert is_linear_power_field("srsUeNiDb") is True

    # 2. AVG() on relative dB spread columns passes safe_sql AST guard
    sql_ok = (
        "SELECT cell_key, AVG(usrRsrp_res_spread_db) AS avg_rsrp_spread, "
        "AVG(srsUeNiDb_res_spread_db) AS avg_ni_spread, COUNT(*) AS n "
        "FROM v_l1_ue_sounding_round GROUP BY cell_key"
    )
    plan = analyze_and_validate_readonly_sql(sql_ok, catalog=rt.catalog, enforce_dbm_guard=True)
    assert "v_l1_ue_sounding_round" in plan.referenced_views
    assert _is_dbm_metric("usrRsrp_res_spread_db") is False
    assert _is_dbm_metric("srsUeNiDb_res_spread_db") is False
    assert _has_bare_dbm_avg_in_sql(sql_ok) is None

    # 3. Bare AVG() on absolute dBm columns MUST remain strictly blocked
    for bad_sql in (
        "SELECT AVG(usrRsrp) FROM v_l1_srs_valid",
        "SELECT AVG(usrRsrp_round_dbm) FROM v_l1_ue_sounding_round",
        "SELECT AVG(srsUeNiDb_round_dbm) FROM v_l1_ue_sounding_round",
        "SELECT AVG(usrRsrp_res_max_dbm) FROM v_l1_ue_sounding_round",
    ):
        assert _has_bare_dbm_avg_in_sql(bad_sql) is not None
        with pytest.raises(UnsafeSqlError):
            analyze_and_validate_readonly_sql(bad_sql, catalog=rt.catalog, enforce_dbm_guard=True)


# ---------------------------------------------------------------------------
# W1-BUG-02: No phantom SPF columns + view-scoped BinderException & cross-view hints
# ---------------------------------------------------------------------------


def test_w1_bug02_no_phantom_spf_and_cross_view_binder_hints(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    csv_path = _write_csv(
        tmp_path / "l1_no_spf.csv",
        [
            "uwDate",
            "uwTime",
            "logicCellId",
            "crnti",
            "frmNum",
            "slotId",
            "resourceId",
            "bwpId",
            "freqUserRbNum",
            "usrRsrp",
            "preSinr",
            "srsUeNiDb",
            "kFactor",
            "srsMaxTmDelay",
        ],
        [
            ["2026-01-01", "01:30:00", 101, 2001, 10, 8, 0, 1, 272, -90.0, 20.0, -110.0, 12.0, 150.0],
            ["2026-01-01", "01:30:00", 101, 2001, 10, 8, 1, 1, 272, -92.0, 19.0, -110.5, 14.0, 160.0],
            ["2026-01-01", "01:30:01", 101, 2001, 11, 8, 0, 1, 272, -89.0, 21.0, -109.5, 16.0, 155.0],
            ["2026-01-01", "01:30:01", 101, 2001, 11, 8, 1, 1, 272, -91.0, 20.5, -110.0, 18.0, 165.0],
        ],
    )
    ds_id = _ingest_l1(rt, csv_path, "no_spf_ds")

    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog=rt.catalog) as (con, _meta):
        sr_cols = [r[0] for r in con.execute("DESCRIBE v_l1_ue_sounding_round").fetchall()]
        # 1. Phantom SPF columns must NOT exist when absent from source CSV
        for phantom in ("codeUsrSpfFlag", "srsSpfSwitch", "isAiranActInd", "codeUsrSpfSw", "taValue"):
            assert phantom not in sr_cols, f"Phantom column {phantom} leaked into v_l1_ue_sounding_round"
        # 2. High-frequency RF environment columns present in source CSV ARE projected
        assert "kFactor" in sr_cols
        assert "srsMaxTmDelay" in sr_cols
        rows = con.execute(
            "SELECT kFactor, srsMaxTmDelay FROM v_l1_ue_sounding_round ORDER BY frmNum"
        ).fetchall()
        assert len(rows) == 2
        assert abs(float(rows[0][0]) - 13.0) < 1e-6
        assert abs(float(rows[0][1]) - 155.0) < 1e-6

    # 3. Querying truly absent column `codeUsrSpfFlag` on v_l1_srs_valid NEVER recommends `codeUsrSpfFlag` itself
    with pytest.raises(SqlColumnNotFoundError) as ei_spf:
        run_safe_sql_tool(
            rt,
            dataset_ids=[ds_id],
            sql="SELECT codeUsrSpfFlag FROM v_l1_srs_valid LIMIT 5",
            purpose="test missing spf col",
        )
    assert "codeUsrSpfFlag" not in ei_spf.value.candidate_columns
    assert ei_spf.value.other_views_with_col == []

    # 4. Querying `usrRsrp` on v_l1_ue_sounding_round recommends `usrRsrp_round_dbm` and points to v_l1_srs_resource/valid
    with pytest.raises(SqlColumnNotFoundError) as ei_rsrp:
        run_safe_sql_tool(
            rt,
            dataset_ids=[ds_id],
            sql="SELECT rf_dbm_mean(usrRsrp) FROM v_l1_ue_sounding_round",
            purpose="test cross view redirect",
        )
    assert "usrRsrp" not in ei_rsrp.value.candidate_columns
    assert "usrRsrp_round_dbm" in ei_rsrp.value.candidate_columns
    assert "v_l1_srs_resource" in ei_rsrp.value.other_views_with_col
    assert "v_l1_srs_resource" in str(ei_rsrp.value)


# ---------------------------------------------------------------------------
# W1-BUG-03: Final-step convergence & ban on exposing internal ts_rel_sec
# ---------------------------------------------------------------------------


def test_w1_bug03_final_step_convergence_and_no_ts_rel_sec(tmp_path: Path) -> None:
    # 1. Static system prompt remains byte-locked & bans raw ts_rel_sec
    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert "ts_rel_sec" in p1
    assert "NEVER report raw `ts_rel_sec`" in p1
    assert "PARTIAL_BUDGET" in p1

    # 2. Synthesizer system prompt explicitly bans exposing ts_rel_sec
    synth_sys, _ = _build_v70_synth_prompts(
        question="分析时序变化",
        claims=[],
        premise_verdicts=[],
        summary_points=[],
        conclusion_kind="DESCRIPTIVE_OBSERVATION",
        boundaries=[],
        domain_facts=[],
        next_mining_leads=[],
    )
    assert "ts_rel_sec" in synth_sys
    assert "wall_time_hms" in synth_sys

    # 3. Verify v70_tool_executor_node budget_hint warnings at remaining=2 (no chart) and remaining=1
    rt = _make_runtime(tmp_path)
    csv_path = _write_csv(
        tmp_path / "l1_budget.csv",
        ["uwDate", "uwTime", "logicCellId", "crnti", "frmNum", "slotId", "usrRsrp"],
        [["2026-01-01", "01:30:00", 101, 2001, 10, 8, -90.0]],
    )
    ds_id = _ingest_l1(rt, csv_path, "budget_ds")

    base_state: dict[str, Any] = {
        "session_id": "sess_w1_bug03",
        "analysis_id": "turn_w1_bug03",
        "question": "这个用户的 usrRsrp 随时间变化趋势如何",
        "dataset_ids": [ds_id],
        "effort_tier": "STANDARD",  # max_steps = 4
        "planner_decision": {
            "action": "EXECUTE_TOOLS",
            "pending_tool_calls": [
                {
                    "call_id": "call_1",
                    "name": "run_sql",
                    "arguments": {
                        "sql": "SELECT COUNT(*) AS n FROM v_l1_srs_valid",
                        "purpose": "count check",
                    },
                }
            ],
        },
        "investigator_messages": [],
        "turn_artifacts": [],
        "assembled_context": {"claim_registry": {}, "active_view_columns": {}},
        "working_memory": {"session_id": "sess_w1_bug03"},
    }

    max_std = int(rt.settings.v70_max_steps_standard)
    assert max_std == 8

    # Case A: steps_done = max_std - 2 (6) -> remaining = 2, no chart yet -> warn to emit chart NOW & reserve last round
    out_rem2 = v70_tool_executor_node({**base_state, "investigator_steps": max_std - 2}, rt)
    tool_msg_2 = json.loads(out_rem2["investigator_messages"][-1]["content"])
    assert "尚未产出任何交互图表" in tool_msg_2.get("budget_hint", "")
    assert "emit_chart" in tool_msg_2.get("budget_hint", "")

    # Case B: steps_done = max_std - 1 (7) -> remaining = 1 -> FINAL_STEP_CONVERGE_WARNING
    out_rem1 = v70_tool_executor_node({**base_state, "investigator_steps": max_std - 1}, rt)
    tool_msg_1 = json.loads(out_rem1["investigator_messages"][-1]["content"])
    assert "FINAL_STEP_CONVERGE_WARNING" in tool_msg_1.get("budget_hint", "")
    assert "PARTIAL_BUDGET" in tool_msg_1.get("budget_hint", "")


# ---------------------------------------------------------------------------
# W1-BUG-04: taValue 65535 masked + supplementary >=16-bit auto-sentinel on VERIFIED cols
# ---------------------------------------------------------------------------


def test_w1_bug04_ta_65535_masked_and_supplementary_auto_sentinel(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    # taValue has both 32767 (existing) and 65535 (newly added to v1.yaml).
    # kFactor is VERIFIED in v1.yaml with sentinels: [] -> tests supplementary >=16-bit auto-sentinel!
    # usrRsrp includes -1.0 (must NEVER be auto-masked as sentinel!).
    csv_path = _write_csv(
        tmp_path / "l1_ta_65535.csv",
        [
            "uwDate",
            "uwTime",
            "logicCellId",
            "crnti",
            "frmNum",
            "slotId",
            "resourceId",
            "taValue",
            "kFactor",
            "usrRsrp",
        ],
        [
            ["2026-01-01", "01:30:00", 101, 2001, 10, 8, 0, 16, 5.0, -95.0],
            ["2026-01-01", "01:30:01", 101, 2001, 11, 8, 0, 20, 8.0, -92.0],
            ["2026-01-01", "01:30:02", 101, 2001, 12, 8, 0, 48, 10.0, -1.0],
            ["2026-01-01", "01:30:03", 101, 2001, 13, 8, 0, 52, 12.0, -90.0],
            ["2026-01-01", "01:30:04", 101, 2001, 14, 8, 0, 65535, 65535.0, -91.0],
            ["2026-01-01", "01:30:05", 101, 2001, 15, 8, 0, 32767, 9.0, -93.0],
        ],
    )
    ds_id = _ingest_l1(rt, csv_path, "ta_65535_ds")

    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog=rt.catalog) as (con, meta):
        # 1. taValue 65535 & 32767 both masked in v_l1_srs_valid and v_l1_ue_sounding_round
        ta_max, ta_avg, ta_cnt = con.execute(
            "SELECT MAX(taValue), AVG(taValue), COUNT(taValue) FROM v_l1_srs_valid"
        ).fetchone()
        assert ta_cnt == 4
        assert abs(float(ta_max) - 52.0) < 1e-6
        assert abs(float(ta_avg) - 34.0) < 1e-6

        ta_sr_max = con.execute("SELECT MAX(taValue) FROM v_l1_ue_sounding_round").fetchone()[0]
        assert abs(float(ta_sr_max) - 52.0) < 1e-6

        # taValue 65535 is already in v1.yaml -> must NOT be duplicated into auto_detected_sentinels
        auto_s = meta.get("auto_detected_sentinels") or {}
        assert "taValue" not in auto_s

        # 2. kFactor (VERIFIED, empty catalog sentinels) catches 65535 via supplementary >=16-bit auto-sentinel!
        assert "kFactor" in auto_s
        assert 65535 in auto_s["kFactor"]["sentinels"]
        kf_max, kf_cnt = con.execute("SELECT MAX(kFactor), COUNT(kFactor) FROM v_l1_srs_valid").fetchone()
        assert kf_cnt == 5
        assert abs(float(kf_max) - 12.0) < 1e-6

        # 3. Raw view retains 65535 intact
        raw_max_ta = con.execute("SELECT MAX(taValue) FROM v_l1_srs_raw").fetchone()[0]
        assert abs(float(raw_max_ta) - 65535.0) < 1e-6

        # 4. usrRsrp = -1.0 is preserved (never masked)
        rsrp_max = con.execute("SELECT MAX(usrRsrp) FROM v_l1_srs_valid").fetchone()[0]
        assert abs(float(rsrp_max) - (-1.0)) < 1e-6


# ---------------------------------------------------------------------------
# W1-BUG-05: Identical facet dedup + ECharts anti-overlap + 4-stream joint_l1_l2
# ---------------------------------------------------------------------------


def test_w1_bug05_facet_dedup_layout_and_4stream_joint_l1_l2(tmp_path: Path) -> None:
    # (a) Single-panel multi-stream scatter with identical resourceId facets: 16 -> 4 curves + layout polish
    base_ms = 1767225600000
    rows_single: list[dict[str, Any]] = []
    for step in range(60):
        t_ms = base_ms + step * 100
        for res_id in range(4):
            rows_single.append(
                {
                    "ts_epoch_ms": t_ms + res_id,  # tiny +1ms resource offset within same sounding round
                    "resourceId": res_id,
                    "usrRsrp": -85.0 if res_id < 2 else -122.5,  # differs across resourceId
                    "instBfSinrGain[0]": 8.0 + step * 0.01,
                    "instBfSinrGain[1]": 7.0 + step * 0.01,
                    "instBfSinrGain[2]": 2.0 + step * 0.01,
                    "instBfSinrGain[3]": 1.0 + step * 0.01,
                }
            )

    spec_single = build_custom_chart_spec(
        rows_single,
        chart_type="scatter",
        title="4 流赋形增益时序",
        x_col="ts_epoch_ms",
        y_cols=["instBfSinrGain[*]"],
        facet_col="resourceId",
    )
    opt_s = spec_single["echarts_option"]
    assert len(opt_s["series"]) == 4  # deduplicated from 4*4=16 down to 4!
    assert [s["name"] for s in opt_s["series"]] == [f"instBfSinrGain[{i}]" for i in range(4)]
    assert spec_single["meta"]["deduped_identical_facets"]
    assert "已自动去重恒等 resourceId 分面" in spec_single["subtitle"]
    assert opt_s["xAxis"]["name"] == "时间 (HH:MM:SS)"
    assert opt_s["grid"]["top"] >= 96
    assert opt_s["grid"]["bottom"] >= 80  # >200 points -> dataZoom present, plenty of bottom clearance

    # (b) Dual-panel scatter: Panel 1 usrRsrp keeps all 4 resourceId curves; Panel 2 bfgain deduplicates 16 -> 4
    spec_dual = build_custom_chart_spec(
        rows_single,
        chart_type="scatter",
        title="RSRP 分资源与 4 流赋形增益双面板",
        x_col="ts_epoch_ms",
        y_cols=[],
        facet_col="resourceId",
        dual_panel_metrics=[
            {"label": "usrRsrp (dBm)", "y_cols": ["usrRsrp"], "facet_col": "resourceId"},
            {"label": "BFGain (dB)", "y_cols": ["instBfSinrGain[*]"], "facet_col": "resourceId"},
        ],
    )
    opt_d = spec_dual["echarts_option"]
    assert len(opt_d["series"]) == 8  # 4 distinct usrRsrp facets + 4 deduplicated bfgain streams!
    assert opt_d["xAxis"][1]["name"] == "时间 (HH:MM:SS)"
    assert opt_d["grid"][1]["bottom"] >= 80

    # (c) joint_l1_l2 with 4 streams: renders [0..3] with ZERO stale `/32767` in titles/legends/yAxis
    rt = _make_runtime(tmp_path)
    l1_4s_csv = _write_csv(
        tmp_path / "l1_4stream.csv",
        [
            "uwDate",
            "uwTime",
            "logicCellId",
            "crnti",
            "frmNum",
            "slotId",
            "resourceId",
            "bwpId",
            "bwpReConfigFlag",
            "resourceDtxStatus",
            "codeUsrSpfFlag",
            "usrRsrp",
            "preSinr",
            "srsUeNiDb",
            "cheReliaRho[0]",
            "cheReliaRho[1]",
            "cheReliaRho[2]",
            "cheReliaRho[3]",
            "instBfSinrGain[0]",
            "instBfSinrGain[1]",
            "instBfSinrGain[2]",
            "instBfSinrGain[3]",
            "portFreqRsrpUser[0]",
            "portFreqRsrpUser[1]",
            "portFreqRsrpUser[2]",
            "portFreqRsrpUser[3]",
        ],
        [
            [
                "2026-01-01",
                f"01:30:0{i}",
                101,
                3001,
                100 + i,
                8,
                0,
                1,
                0,
                0,
                1,
                -88.0,
                22.0,
                -110.0,
                26214,
                22937,
                16384,
                13107,
                9.5,
                8.5,
                4.0,
                2.5,
                -88.0,
                -89.0,
                -90.0,
                -91.0,
            ]
            for i in range(4)
        ],
    )
    l2_4s_csv = _write_csv(
        tmp_path / "l2_4stream_537.csv",
        [
            "uwDate",
            "uwTime",
            "tti",
            "logicCellId",
            "crnti",
            "ambr",
            "schErrCode",
            "lchId",
            "suRank",
            "schRank",
            "cw0SuMcs",
            "tb0SchMcs",
            "allocRbNum",
            "tb0TbByteLength",
            "tb0AckNack",
            "weightType",
            "muFlag",
        ],
        [
            ["2026-01-01", f"01:30:0{i}", 1000 + i, 101, 3001, "1000", "0x0", 4, 4, 4, 24, 24, 100, 12000, 0, 1, 0]
            for i in range(4)
        ],
    )
    ds_id = _ingest_l1(rt, l1_4s_csv, "joint_4stream_ds")
    attach_l2_537_to_dataset(
        [str(l2_4s_csv)],
        settings=rt.settings,
        db=rt.db,
        dataset_id=ds_id,
        workers=1,
    )
    art, chart_arts = run_joint_ambr_analysis(rt, dataset_ids=[ds_id])
    sd = art.summary_dict

    l1_sum = sd["datasets"][ds_id]["l1_summary"]["1000"]
    assert l1_sum["cheReliaRho_active_streams"] == 4
    assert l1_sum["instBfSinrGain_active_streams"] == 4
    assert 0.75 <= l1_sum["mean_cheReliaRho_0_norm"] <= 0.85
    assert 0.35 <= l1_sum["mean_cheReliaRho_3_norm"] <= 0.45

    assert chart_arts
    rho_charts = [c for c in chart_arts if "cheReliaRho" in str(c.brief_highlights or "")]
    bf_charts = [c for c in chart_arts if "instBfSinrGain" in str(c.brief_highlights or "")]
    assert rho_charts and bf_charts

    for c_loaded in chart_arts:
        hl = str(c_loaded.brief_highlights or "")
        assert "/32767" not in hl
        assert c_loaded.chart_spec_path
        c_spec = json.loads(Path(c_loaded.chart_spec_path).read_text(encoding="utf-8"))
        assert "/32767" not in str(c_spec.get("title") or "")
        for s in c_spec.get("series") or []:
            assert "/32767" not in str(s.get("name") or "")
        if "cheReliaRho" in str(c_spec.get("title") or ""):
            assert "cheReliaRho[0..3]" in str(c_spec.get("title") or "")
            s_names = {str(s.get("name") or "") for s in (c_spec.get("series") or [])}
            assert any("cheReliaRho[3]" in n for n in s_names)
        if "instBfSinrGain" in str(c_spec.get("title") or ""):
            assert "instBfSinrGain[0..3]" in str(c_spec.get("title") or "")
            s_names = {str(s.get("name") or "") for s in (c_spec.get("series") or [])}
            assert any("instBfSinrGain[3]" in n for n in s_names)
