"""V-72 Charts, Render & Workbench UI regression tests.

Covers:
- Task 1: 15 kHz SCS auto-resolution & propagation in chart_spec.py & render_chart.py (incl. 0.5s FREQ_RB bucket).
- Task 2: A/B linear power mean preference (linear_mean_usrRsrp / linear_mean_srsUeNiDb) in joint group compare chart.
- Task 3: J3 1-entry dual_panel_metrics auto-merge, missing_y_cols warnings, and subtitle/Y-axis grid_top clearance.
- Task 4: J5 T1 pre-computed CDF pass-through (no double-CDF) & tied-X ECDF deduplication (no 500-line tooltip).
- Task 5: 6-category X-label rotation + interval=0 visibility protection.
- Decision 4 (Option A): Cross-scale bar flattening protection (dual Y-axis, small-multiples, normalized + raw labels).
- Task 6: W3-C2 multi-facet _build_regime_digest (eff_max_regimes >= 2, full-series step_alerts scan before truncation).
- Task 7: W3-F1 T1 Tab 2 Chinese title in brief_highlights, summary_dict["title"], and JS extractRichChartBaseLabel.
- Decision 3 (Option A): Workbench Joint Dashboard [联合图 (AMBR) | 自定义分析图 (N)] pill switcher in both 联合看板 & 阅读视图.
- Task 8: Fallback table CSS (#reportRich td:first-child wrap + td:nth-child(2) nowrap).
"""

from __future__ import annotations

import json
import re
import subprocess
import tempfile
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.reporting.chart_html import render_chart_html
from srs_agent.reporting.chart_spec import (
    _base_custom_option,
    _normalize_dual_panel_metrics,
    build_cdf_chart_spec,
    build_custom_chart_spec,
    build_heatmap_chart_spec,
    build_joint_ambr_activation_chart_spec,
    build_joint_group_metric_compare_chart_spec,
    build_joint_timeseries_chart_spec,
    build_pie_or_bar_chart_spec,
    build_scatter_chart_spec,
)
from srs_agent.schemas import ChartType, DrillLevel
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import (
    _build_regime_digest,
    run_emit_chart,
    run_render_chart,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
INDEX_HTML = REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "index.html"
STYLES_CSS = REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "styles.css"


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(
        workspace_dir=tmp_path / "work",
        knowledge_dir=REPO_ROOT / "knowledge_assets",
        duckdb_threads=2,
        duckdb_memory_limit="512MB",
    )
    return ToolRuntime(settings)


def _write_csv(path: Path, headers: list[str], rows: list[list[object]]) -> Path:
    lines = [",".join(headers)]
    for row in rows:
        lines.append(",".join(str(x) for x in row))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# Task 1: 15 kHz SCS Fixes
# ---------------------------------------------------------------------------


def test_v72_task1_15khz_auto_query_scatter_and_heatmap_bucket() -> None:
    con = duckdb.connect(":memory:")
    # 15 kHz: 10 slots/frame = 10 ms, 1 slot = 1 ms, 500 slots = 0.5 s
    # Create 10 seconds of data: radio_slot 0..9990 (step 500 slots = 0.5s each -> 20 buckets)
    con.execute(
        """
        CREATE TABLE v_l1_srs_raw (
            record_id BIGINT,
            file_id VARCHAR,
            file_row_id BIGINT,
            dataset_id VARCHAR,
            flow_status VARCHAR,
            cell_key VARCHAR,
            radio_slot BIGINT,
            ueSymPos BIGINT,
            resourceId BIGINT,
            bwpId BIGINT,
            freqUserRbNum BIGINT,
            freqUserRbStart BIGINT,
            uwDate VARCHAR,
            uwTime VARCHAR,
            srsUeNiDb DOUBLE,
            scs_khz INTEGER
        )
        """
    )
    rows = []
    for idx in range(20):
        r_slot = idx * 500  # 0.5s apart at 15 kHz
        sec = idx // 2
        uw_time = f"10:00:{sec:02d}"
        rows.append(
            (idx + 1, "f1", idx + 1, "ds_15k", "VALID_FLOW", "cell_1", r_slot, 12, 0, 1, 64, 16, "2026-01-01", uw_time, -110.0 + idx * 0.2, 15)
        )
    con.executemany(
        "INSERT INTO v_l1_srs_raw VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute("CREATE VIEW v_l1_srs_valid AS SELECT * FROM v_l1_srs_raw")
    avail = {
        "record_id", "file_id", "file_row_id", "dataset_id", "flow_status", "cell_key",
        "radio_slot", "ueSymPos", "resourceId", "bwpId", "freqUserRbNum", "freqUserRbStart",
        "uwDate", "uwTime", "srsUeNiDb", "scs_khz",
    }

    # 1) build_scatter_chart_spec with scs_khz=None auto-detects 15 kHz -> no 2x duration drift
    sc = build_scatter_chart_spec(
        con,
        artifact_id="art_sc_15k",
        metric="srsUeNiDb",
        dataset_labels={"ds_15k": "15kHz Trace"},
        available_cols=avail,
        scs_khz=None,
    )
    assert sc.scs_khz == 15
    assert "15kHz" in sc.subtitle
    # Span is 9500 slots = 9.5s at 15 kHz -> end time must be ~10:00:09.xxx (not 10:00:04.xxx!)
    assert "10:00:09." in sc.subtitle or "10:00:10." in sc.subtitle

    # 2) build_heatmap_chart_spec FREQ_RB with scs_khz=None auto-detects 15 kHz & 500-slot (0.5s) buckets
    hm = build_heatmap_chart_spec(
        con,
        artifact_id="art_hm_15k",
        metric="srsUeNiDb",
        dataset_labels={"ds_15k": "15kHz Trace"},
        available_cols=avail,
        drill_level=DrillLevel.FREQ_RB,
        scs_khz=None,
    )
    assert hm.scs_khz == 15
    assert isinstance(hm.children_breakdown, dict)
    assert hm.children_breakdown["bucket_slots"] == 500
    x_buckets = sorted({pt[0] for pt in hm.series[0].data})
    assert len(x_buckets) == 20  # 20 distinct 0.5s buckets (0..19), NOT collapsed into 10!

    # 3) All other ChartSpec builders preserve scs_khz=15
    cdf = build_cdf_chart_spec(
        con,
        artifact_id="art_cdf_15k",
        metric="srsUeNiDb",
        dataset_labels={"ds_15k": "15kHz Trace"},
        available_cols=avail,
        scs_khz=None,
    )
    assert cdf.scs_khz == 15
    pb = build_pie_or_bar_chart_spec(
        artifact_id="art_pb_15k",
        title="t",
        categories=[{"name": "A", "value": 10}],
        dataset_labels={"ds_15k": "15kHz"},
        scs_khz=15,
    )
    assert pb.scs_khz == 15
    jt = build_joint_timeseries_chart_spec(
        artifact_id="art_jt_15k",
        title="t",
        subtitle="s",
        facets=[],
        dataset_labels={"ds_15k": "15kHz"},
        scs_khz=15,
    )
    assert jt.scs_khz == 15
    ja = build_joint_ambr_activation_chart_spec(
        artifact_id="art_ja_15k",
        title="t",
        subtitle="s",
        feature_flag_field="codeUsrSpfFlag",
        arm_labels=["A"],
        items=[],
        scs_khz=15,
    )
    assert ja.scs_khz == 15


def test_v72_task1_render_chart_propagates_15khz_scs(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    csv_path = _write_csv(
        tmp_path / "l1_15khz.csv",
        [
            "uwDate", "uwTime", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId",
            "ueSymPos", "resourceId", "bwpId", "freqUserRbStart", "freqUserRbNum",
            "codeUsrSpfFlag", "usrRsrp", "preSinr", "srsUeNiDb",
        ],
        [
            ["2026-01-01", f"10:00:{i // 2:02d}", 101, 2001, 50 * i, 0, 0, 12, 0, 1, 16, 64, 1, -88.0, 20.0, -110.0 + i * 0.1]
            for i in range(12)
        ],
    )
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        dataset_id="ds_15k",
        display_name="15kHz_ds",
        scs_khz=15,
    )

    art_sc = run_render_chart(rt, chart_type=ChartType.SCATTER, dataset_ids=[ds.dataset_id], metric="srsUeNiDb")
    spec_sc = json.loads(Path(art_sc.chart_spec_path).read_text(encoding="utf-8"))
    assert spec_sc["scs_khz"] == 15
    assert "15kHz" in spec_sc["subtitle"]

    art_hm = run_render_chart(
        rt,
        chart_type=ChartType.HEATMAP,
        dataset_ids=[ds.dataset_id],
        metric="srsUeNiDb",
        drill_level=DrillLevel.FREQ_RB,
    )
    spec_hm = json.loads(Path(art_hm.chart_spec_path).read_text(encoding="utf-8"))
    assert spec_hm["scs_khz"] == 15
    assert spec_hm["children_breakdown"]["bucket_slots"] == 500

    # Empty fallback ChartSpec also carries scs_khz=15
    art_empty = run_render_chart(rt, chart_type=ChartType.SCATTER, dataset_ids=[ds.dataset_id], metric="nonexistent_col_xyz")
    spec_empty = json.loads(Path(art_empty.chart_spec_path).read_text(encoding="utf-8"))
    assert spec_empty["scs_khz"] == 15

    # causal_coupling also resolves scs_khz=15 from dataset metadata
    art_cc = run_render_chart(
        rt,
        chart_type="causal_coupling",
        dataset_ids=[ds.dataset_id],
        series_bundle={
            "primary_metric": "srsUeNiDb",
            "target_cell": "101_0",
            "primary_series": {"metric": "srsUeNiDb", "target_cell": "101_0", "points": [[0.0, -110.0], [500.0, -108.0]]},
            "coupled_series": [],
            "markers": [],
        },
    )
    spec_cc = json.loads(Path(art_cc.chart_spec_path).read_text(encoding="utf-8"))
    assert spec_cc["scs_khz"] == 15


# ---------------------------------------------------------------------------
# Task 2: A/B Linear Power Mean Preference
# ---------------------------------------------------------------------------


def test_v72_task2_joint_group_compare_prefers_linear_power_mean() -> None:
    spec = build_joint_group_metric_compare_chart_spec(
        artifact_id="art_lin_cmp",
        ambr_key="1000",
        title="A/B Linear Mean Test",
        subtitle="linear power mean preferred",
        label_a="Arm A",
        label_b="Arm B",
        l2_diffs={
            "spectral_efficiency": {"label": "L2 谱效", "a": 20.0, "b": 25.0, "delta": 5.0, "rel_pct": 25.0},
        },
        l1_diffs={
            "mean_usrRsrp": {"label": "算术RSRP", "a": -95.0, "b": -90.0, "delta": 5.0},
            "linear_mean_usrRsrp": {"label": "线性RSRP", "a": -92.0, "b": -91.2, "delta": 0.8},
            "mean_srsUeNiDb": {"label": "算术NI", "a": -115.0, "b": -110.0, "delta": 5.0},
            "linear_mean_srsUeNiDb": {"label": "线性NI", "a": -112.5, "b": -111.9, "delta": 0.6},
            "mean_preSinr": {"label": "preSinr", "a": 12.0, "b": 13.5, "delta": 1.5},
        },
        scs_khz=15,
    )
    assert spec.scs_khz == 15
    items_by_name = {it["name"]: it for it in spec.children_breakdown["delta_items"]}
    assert items_by_name["L1 RSRP"]["key"] == "linear_mean_usrRsrp"
    assert items_by_name["L1 RSRP"]["a"] == -92.0
    assert items_by_name["L1 RSRP"]["bar_label"] == "+0.80dB"
    assert items_by_name["L1 NI底噪"]["key"] == "linear_mean_srsUeNiDb"
    assert items_by_name["L1 NI底噪"]["a"] == -112.5
    assert items_by_name["L1 NI底噪"]["bar_label"] == "+0.60dB"

    # Fallback to mean_* when linear_mean_* absent
    spec_fb = build_joint_group_metric_compare_chart_spec(
        artifact_id="art_fb_cmp",
        ambr_key="1000",
        title="Fallback Test",
        subtitle="fallback",
        label_a="A",
        label_b="B",
        l2_diffs={},
        l1_diffs={"mean_usrRsrp": {"label": "算术RSRP", "a": -95.0, "b": -94.0, "delta": 1.0}},
    )
    fb_by_name = {it["name"]: it for it in spec_fb.children_breakdown["delta_items"]}
    assert fb_by_name["L1 RSRP"]["key"] == "mean_usrRsrp"


# ---------------------------------------------------------------------------
# Task 3: J3 Dual-Panel Auto-Merge, Missing y_cols Warning & Grid Top Clearance
# ---------------------------------------------------------------------------


def test_v72_task3_dual_panel_single_entry_merge_missing_cols_and_grid_top(tmp_path: Path) -> None:
    rows = [
        {"ts_epoch_ms": 1700000000000 + i * 500, "bler_pct": 1.5 + i * 0.2, "preSinr": 18.0 - i * 0.3, "postSinr": 24.0 - i * 0.2}
        for i in range(10)
    ]

    # (a) 1-entry dual_panel_metrics alongside y_cols -> real 2-panel stacked chart!
    norm = _normalize_dual_panel_metrics(["preSinr"], primary_y_cols=["bler_pct"])
    assert norm is not None and len(norm) == 2
    assert norm[0]["y_cols"] == ["bler_pct"]
    assert norm[1]["y_cols"] == ["preSinr"]

    spec_dp = build_custom_chart_spec(
        rows,
        chart_type="scatter",
        title="BLER vs preSinr 双面板",
        x_col="ts_epoch_ms",
        y_cols=["bler_pct"],
        dual_panel_metrics=["preSinr"],
    )
    assert spec_dp["meta"]["dual_panel"] is True
    assert spec_dp["meta"]["panel_count"] == 2
    opt_dp = spec_dp["echarts_option"]
    assert isinstance(opt_dp["grid"], list) and len(opt_dp["grid"]) == 2
    assert isinstance(opt_dp["yAxis"], list) and len(opt_dp["yAxis"]) == 2
    assert {s["yAxisIndex"] for s in opt_dp["series"]} == {0, 1}

    # (b) Secondary-only 2-entry dual_panel_metrics alongside distinct y_cols -> keeps y_cols in Panel 1!
    norm2 = _normalize_dual_panel_metrics(["preSinr", "postSinr"], primary_y_cols=["bler_pct"])
    assert norm2 is not None and norm2[0]["y_cols"] == ["bler_pct"] and norm2[1]["y_cols"] == ["preSinr", "postSinr"]

    # (c) Missing requested y_cols surfaced in spec meta warnings (never polluting subtitle) AND run_emit_chart recoverable error
    spec_miss = build_custom_chart_spec(
        rows,
        chart_type="scatter",
        title="含缺失列散点",
        x_col="ts_epoch_ms",
        y_cols=["preSinr", "srsUeNiDb_missing"],
    )
    assert spec_miss["meta"]["missing_y_cols"] == ["srsUeNiDb_missing"]
    assert spec_miss["meta"]["rendered_y_cols"] == ["preSinr"]
    assert spec_miss["meta"]["warnings"]
    assert "srsUeNiDb_missing" not in spec_miss["subtitle"]

    rt = _make_runtime(tmp_path)
    src_art = SimpleNamespace(
        artifact_id="art_src_rows",
        tool_name="run_safe_sql",
        coverage_status="complete",
        sample_rows=rows,
        summary_dict={"rows": rows},
        claimable_metrics={},
    )
    art_miss = run_emit_chart(
        rt,
        dataset_ids=["ds_mock"],
        chart_type="scatter",
        title="含缺失列散点",
        x_col="ts_epoch_ms",
        y_cols=["preSinr", "srsUeNiDb_missing"],
        source_artifact_id="art_src_rows",
        prior_artifacts=[src_art],
    )
    assert art_miss.chart_spec_path is None
    assert art_miss.summary_dict["missing_y_cols"] == ["srsUeNiDb_missing"]
    assert any("srsUeNiDb_missing" in lim for lim in art_miss.limitations)
    assert "srsUeNiDb_missing" in art_miss.brief_highlights

    # (d) Subtitle clearance when show_legend=False (no Y-axis name collision)
    _, grid_top_no_leg = _base_custom_option(
        title="Single Series",
        subtitle="正常基线窗 10:00:00~10:00:30 · SFN 100~300",
        show_legend=False,
    )
    assert grid_top_no_leg >= 94
    _, grid_top_long_sub = _base_custom_option(
        title="Single Series",
        subtitle="这是一段非常长的副标题文本，用于验证多行折行场景下 grid_top 会自动增高以避免与 Y 轴标题发生任何视觉重叠碰撞问题" * 2,
        show_legend=False,
    )
    assert grid_top_long_sub > grid_top_no_leg


# ---------------------------------------------------------------------------
# Task 4: J5 T1 Pre-computed CDF & Tied-X ECDF Deduplication
# ---------------------------------------------------------------------------


def test_v72_task4_precomputed_cdf_and_tied_x_dedup() -> None:
    # (a) Pre-computed CDF table with cdf in [0, 1] -> pass through without double-CDF
    pre_rows = [
        {"post_sinr": 5.0 + i * 2.5, "cdf": round((i + 1) / 8.0, 4)}
        for i in range(8)
    ]
    spec_pre = build_custom_chart_spec(
        pre_rows,
        chart_type="cdf",
        title="post_sinr CDF",
        x_col="post_sinr",
        y_cols=["cdf"],
    )
    assert spec_pre["meta"]["precomputed_cdf"] is True
    opt_pre = spec_pre["echarts_option"]
    assert opt_pre["xAxis"]["name"] == "post_sinr"
    pts_pre = opt_pre["series"][0]["data"]
    assert pts_pre[0] == [5.0, 12.5]
    assert pts_pre[-1] == [22.5, 100.0]

    # (b) Pre-computed CDF in [0, 100]
    pre_rows_pct = [{"post_sinr": 10.0, "cum_prob": 25.0}, {"post_sinr": 20.0, "cum_prob": 100.0}]
    spec_pre_pct = build_custom_chart_spec(
        pre_rows_pct,
        chart_type="cdf",
        title="post_sinr CDF pct",
        x_col="post_sinr",
        y_cols=["cum_prob"],
    )
    assert spec_pre_pct["meta"]["precomputed_cdf"] is True
    assert spec_pre_pct["echarts_option"]["series"][0]["data"] == [[10.0, 25.0], [20.0, 100.0]]

    # (c) Raw ECDF with 500 tied values at x=1.0 -> deduplicated to 1 point at x=1.0 (no 500-line tooltip!)
    tied_rows = [{"metric": 0.5}] * 100 + [{"metric": 1.0}] * 500
    spec_tied = build_custom_chart_spec(
        tied_rows,
        chart_type="cdf",
        title="Tied X ECDF",
        x_col="idx",
        y_cols=["metric"],
    )
    assert spec_tied["meta"]["precomputed_cdf"] is False
    pts_tied = spec_tied["echarts_option"]["series"][0]["data"]
    xs_tied = [p[0] for p in pts_tied]
    assert len(xs_tied) == len(set(xs_tied)) == 2
    assert pts_tied == [[0.5, 16.67], [1.0, 100.0]]


# ---------------------------------------------------------------------------
# Task 5: 6-Category X-Label Hiding Fix
# ---------------------------------------------------------------------------


def test_v72_task5_six_category_x_labels_all_visible() -> None:
    cats = [
        "tb_total_bytes",
        "su_rank_avg",
        "bler_pct_avg",
        "pre_sinr_db",
        "post_sinr_db",
        "mcs_index_avg",
    ]
    rows = [{"cat": c, "val": 10.0 + i} for i, c in enumerate(cats)]
    spec = build_custom_chart_spec(
        rows,
        chart_type="bar",
        title="6 分类标签可见性",
        x_col="cat",
        y_cols=["val"],
    )
    x_lbl = spec["echarts_option"]["xAxis"]["axisLabel"]
    assert x_lbl["interval"] == 0
    assert x_lbl["hideOverlap"] is False
    assert x_lbl["rotate"] >= 25
    assert spec["echarts_option"]["grid"]["bottom"] >= 70


# ---------------------------------------------------------------------------
# Decision 4 (Option A): Cross-Scale Bar Flattening Protection
# ---------------------------------------------------------------------------


def test_v72_decision4_cross_scale_bar_flattening_protection() -> None:
    # (a) Multi-y_cols with 2 scale clusters -> dual Y-axis (yAxisIndex 0 & 1)
    rows_2cl = [
        {"group": "Arm A", "tb_total_bytes": 1288.0, "su_rank": 2.2, "bler_pct": 3.1},
        {"group": "Arm B", "tb_total_bytes": 1640.0, "su_rank": 3.4, "bler_pct": 1.8},
    ]
    spec_2cl = build_custom_chart_spec(
        rows_2cl,
        chart_type="bar",
        title="多列 2 量纲双 Y 轴",
        x_col="group",
        y_cols=["tb_total_bytes", "su_rank", "bler_pct"],
    )
    assert spec_2cl["meta"]["scale_protection_mode"] == "dual_y_axis"
    assert spec_2cl["meta"]["scale_disparity_ratio"] >= 20.0
    opt_2cl = spec_2cl["echarts_option"]
    assert isinstance(opt_2cl["yAxis"], list) and len(opt_2cl["yAxis"]) == 2
    assert opt_2cl["yAxis"][0]["position"] == "left"
    assert opt_2cl["yAxis"][1]["position"] == "right"
    y_idx_by_name = {s["name"]: s["yAxisIndex"] for s in opt_2cl["series"]}
    assert y_idx_by_name["tb_total_bytes"] != y_idx_by_name["su_rank"]
    assert y_idx_by_name["su_rank"] == y_idx_by_name["bler_pct"]

    # (b) Multi-y_cols with 3 scale clusters -> small-multiple subplots (3 grids)
    rows_3cl = [
        {"group": "Arm A", "bler_ratio": 0.03, "su_rank": 2.2, "tb_total_bytes": 1288.0},
        {"group": "Arm B", "bler_ratio": 0.015, "su_rank": 3.1, "tb_total_bytes": 1590.0},
    ]
    spec_3cl = build_custom_chart_spec(
        rows_3cl,
        chart_type="bar",
        title="多列 3 量纲小多图",
        x_col="group",
        y_cols=["bler_ratio", "su_rank", "tb_total_bytes"],
    )
    assert spec_3cl["meta"]["scale_protection_mode"] == "small_multiples"
    assert spec_3cl["meta"]["panel_count"] == 3
    opt_3cl = spec_3cl["echarts_option"]
    assert len(opt_3cl["grid"]) == 3
    assert len(opt_3cl["yAxis"]) == 3
    assert {s["yAxisIndex"] for s in opt_3cl["series"]} == {0, 1, 2}

    # (c) Melted single-y_col multi-KPI bar (2 clusters) -> small-multiples with raw values + unit labels
    rows_melted_2 = [
        {"kpi": "tb_total_bytes", "val": 1288.0, "unit": "B"},
        {"kpi": "su_rank", "val": 2.2, "unit": "层"},
        {"kpi": "bler_pct", "val": 3.0, "unit": "%"},
        {"kpi": "pre_sinr", "val": 18.5, "unit": "dB"},
    ]
    spec_m2 = build_custom_chart_spec(
        rows_melted_2,
        chart_type="bar",
        title="长表异量纲多 KPI",
        x_col="kpi",
        y_cols=["val"],
    )
    assert spec_m2["meta"]["scale_protection_mode"] == "small_multiples"
    opt_m2 = spec_m2["echarts_option"]
    assert isinstance(opt_m2["grid"], list) and len(opt_m2["grid"]) == 2
    all_labels = [
        d["label"]["formatter"]
        for s in opt_m2["series"]
        for d in s["data"]
        if isinstance(d, dict) and isinstance(d.get("label"), dict)
    ]
    assert any("1288" in lbl and "B" in lbl for lbl in all_labels)
    assert any("2.2" in lbl for lbl in all_labels)

    # (d) Melted single-y_col multi-KPI bar (>=4 scale clusters) -> normalized 0..100% + exact raw labels
    rows_melted_4 = [
        {"kpi": "bler_ratio", "val": 0.005, "unit": ""},
        {"kpi": "su_rank", "val": 2.2, "unit": "层"},
        {"kpi": "mcs_rb_score", "val": 120.0, "unit": "pts"},
        {"kpi": "tb_total_bytes", "val": 50000.0, "unit": "B"},
    ]
    spec_m4 = build_custom_chart_spec(
        rows_melted_4,
        chart_type="bar",
        title="长表 4 量纲归一化防压扁",
        x_col="kpi",
        y_cols=["val"],
    )
    assert spec_m4["meta"]["scale_protection_mode"] == "normalized_with_raw_labels"
    m4_data = spec_m4["echarts_option"]["series"][0]["data"]
    # Smallest bar MUST NOT be flattened to 0px!
    assert all(d["value"] >= 15.0 for d in m4_data)
    assert m4_data[0]["rawValue"] == 0.005
    assert m4_data[0]["label"]["formatter"] == "0.005"
    assert m4_data[-1]["rawValue"] == 50000.0
    assert "50000" in m4_data[-1]["label"]["formatter"] and "B" in m4_data[-1]["label"]["formatter"]

    # (e) Homogeneous entity bar chart should NOT trigger melted KPI protection
    rows_homog = [{"resourceId": "0", "cnt": 1000}, {"resourceId": "1", "cnt": 10}]
    spec_homog = build_custom_chart_spec(
        rows_homog,
        chart_type="bar",
        title="同量纲计数",
        x_col="resourceId",
        y_cols=["cnt"],
    )
    assert spec_homog["meta"]["scale_protection_mode"] is None


# ---------------------------------------------------------------------------
# Task 6: W3-C2 Multi-Facet _build_regime_digest
# ---------------------------------------------------------------------------


def test_v72_task6_multifacet_regime_digest_scans_all_series_step_alerts() -> None:
    # 4 resources × 4 streams = 16 series (>8), step jump ONLY on resource 3, stream 3 (16th series!)
    rows = []
    for res in range(4):
        for t in range(40):
            base_row = {
                "ts_epoch_ms": 1700000000000 + t * 1000,
                "wall_time_hms": f"10:00:{t:02d}",
                "frmNum": 100 + t * 2,
                "resourceId": str(res),
                "instBfSinrGain[0]": 8.0,
                "instBfSinrGain[1]": 8.0,
                "instBfSinrGain[2]": 8.0,
                "instBfSinrGain[3]": 8.5 if (res != 3 or t < 20) else 1.2,
            }
            rows.append(base_row)

    digest = _build_regime_digest(
        rows,
        x_col="ts_epoch_ms",
        y_cols=["instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]"],
        facet_col="resourceId",
        max_series=6,
    )
    assert digest["scanned_series_count"] == 16
    assert len(digest["series"]) == 6
    assert digest["step_alerts"], "step_alerts must detect jump on 16th series (res 3 · stream 3)"
    assert any("3·instBfSinrGain[3]" in al for al in digest["step_alerts"])
    assert "⚠️ 时序阶跃警示" in digest["summary_line"]
    # Alerting series should be prioritized into truncated series_digests
    assert any(s["series"] == "3·instBfSinrGain[3]" and len(s["regimes"]) >= 2 for s in digest["series"])


# ---------------------------------------------------------------------------
# Task 7: W3-F1 T1 Tab 2 Chinese Title (spf_off_reasons)
# ---------------------------------------------------------------------------


def test_v72_task7_spf_off_reasons_localized_title(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    csv_path = _write_csv(
        tmp_path / "spf_off.csv",
        [
            "uwDate", "uwTime", "logicCellId", "crnti", "frmNum", "slotId",
            "resourceId", "bwpId", "resourceDtxStatus", "codeUsrSpfFlag",
            "usrRsrp", "preSinr", "srsUeNiDb",
        ],
        [
            ["2026-01-01", f"10:00:0{i}", 101, 2001, 100 + i, 4, 0, 1, 0, 0 if i < 6 else 1, -95.0, 5.0, -110.0]
            for i in range(8)
        ],
    )
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        dataset_id="ds_spf",
        display_name="spf_ds",
        scs_khz=30,
    )
    art = run_render_chart(
        rt,
        chart_type=ChartType.BAR,
        dataset_ids=[ds.dataset_id],
        category_field="spf_off_reasons",
    )
    assert "spf_off_reasons" not in art.brief_highlights
    assert "`SPF 未生效原因非互斥拆解" in art.brief_highlights
    assert art.summary_dict["title"].startswith("SPF 未生效原因非互斥拆解")


# ---------------------------------------------------------------------------
# Decision 3 (Option A) & Task 7/8: Workbench index.html JS & styles.css
# ---------------------------------------------------------------------------


def test_v72_decision3_workbench_joint_custom_switcher_and_js_syntax() -> None:
    html = INDEX_HTML.read_text(encoding="utf-8")
    scripts = re.findall(r"<script(?![^>]*\bsrc=)[^>]*>(.*?)</script>", html, flags=re.S)
    assert scripts, "inline script missing in index.html"

    # 1) Verify strict JS syntax with node --check
    for idx, src in enumerate(scripts):
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as tf:
            tf.write(src)
            js_path = tf.name
        proc = subprocess.run(["node", "--check", js_path], capture_output=True, text=True)
        Path(js_path).unlink(missing_ok=True)
        assert proc.returncode == 0, f"JS syntax error in script #{idx}:\n{proc.stderr}"

    # 2) Verify HTML markup contains the pill switcher
    assert 'id="chartSourceSwitcher"' in html
    assert 'id="chartSrcJointBtn"' in html
    assert 'id="chartSrcCustomBtn"' in html
    assert "联合图 (AMBR)" in html
    assert "自定义分析图" in html

    # 3) Run behavioral Node test on extracted functions from index.html
    harness = r"""
const fs = require("fs");
const vm = require("vm");
const html = fs.readFileSync(process.argv[1], "utf8");
const m = html.match(/<script(?![^>]*\bsrc=)[^>]*>([\s\S]*?)<\/script>/);
if (!m) throw new Error("No inline script");

function makeEl(id) {
  const classes = new Set();
  return {
    id,
    style: { display: "" },
    innerHTML: "",
    textContent: "",
    value: "",
    classList: {
      toggle(c, force) { if (force) classes.add(c); else classes.delete(c); },
      add(c) { classes.add(c); },
      remove(c) { classes.delete(c); },
      contains(c) { return classes.has(c); }
    },
    getAttribute() { return null; },
    setAttribute() {},
    addEventListener() {},
    removeEventListener() {}
  };
}
const dom = {};
[
  "chartSourceSwitcher", "chartSrcJointBtn", "chartSrcCustomBtn",
  "jointAmbrSelect", "chartTabs", "jointPanel", "reportRich", "reportBox",
  "mdJointBtn", "mdRichBtn", "mdRawBtn", "reportBarTitle", "chartBox",
  "brushBar", "drillBox", "exportHtmlLink"
].forEach(id => { dom[id] = makeEl(id); });

const renderedAids = [];
const ctx = {
  console,
  document: {
    getElementById: (id) => dom[id] || (dom[id] = makeEl(id)),
    querySelectorAll: () => [],
    documentElement: { getAttribute: () => "dark" },
    addEventListener: () => {}
  },
  window: { addEventListener: () => {} },
  localStorage: { getItem: () => null, setItem: () => {} },
  escapeHtml: (s) => String(s ?? ""),
  renderChartArtifact: async (aid) => { renderedAids.push(aid); },
  turnLoadSeq: 1,
  activeReportMode: "joint",
  setTimeout: () => 0,
  clearTimeout: () => {}
};
vm.createContext(ctx);
// Replace only standalone top-level boot call refreshAll(); while keeping declarations valid
const code = m[1].replace(/^refreshAll\(\);$/gm, "");
vm.runInContext(code + "\n" + `
globalThis.__test = {
  extractRichChartBaseLabel,
  extractNonJointCustomCharts,
  updateChartSourceSwitcherUI,
  setChartSource,
  setReportMode,
  setState(s) {
    if ("activeJointSummary" in s) activeJointSummary = s.activeJointSummary;
    if ("activeJointAmbr" in s) activeJointAmbr = s.activeJointAmbr;
    if ("activeJointChartArts" in s) activeJointChartArts = s.activeJointChartArts;
    if ("activeJointCustomCharts" in s) activeJointCustomCharts = s.activeJointCustomCharts;
    if ("activeChartSource" in s) activeChartSource = s.activeChartSource;
  },
  getState() {
    return { activeChartSource, activeJointCustomCharts, activeReportMode };
  },
  overrideRender(fn) { renderChartArtifact = fn; }
};
`, ctx);
ctx.__test.overrideRender(async (aid) => { renderedAids.push(aid); });

(async () => {
  const T = ctx.__test;
  // Verify Task 7 extractRichChartBaseLabel defense-in-depth
  const lbl1 = T.extractRichChartBaseLabel({ brief_highlights: "已生成 `SPF 未生效原因非互斥拆解（OFF 总计 10 条）` 条形图(BAR)（3 类，总样本 10）", evidence_type: "bar_chart" });
  if (!lbl1.startsWith("SPF 未生效原因")) throw new Error("Unexpected lbl1: " + lbl1);
  const lbl2 = T.extractRichChartBaseLabel({ brief_highlights: "已生成 spf_off_reasons 条形图(BAR)（3 类，总样本 10）", evidence_type: "bar_chart" });
  if (lbl2 !== "SPF未生效原因") throw new Error("Unexpected fallback lbl2: " + lbl2);

  // Verify Decision 3 Option A: jointArtRef + non-joint emit_chart charts
  const jointSummary = {
    available: true,
    mode: "single_dataset",
    datasets: { ds1: { ambr_mapping: { ambrs: { "1000": { crntis: [101] } } } } },
    chart_artifacts_by_ambr: {
      "1000": [
        { artifact_id: "art_j1", chart_tag: "l2_rank_1000", title: "L2 Rank", evidence_type: "scatter_chart" },
        { artifact_id: "art_j2", chart_tag: "l2_mcs_1000", title: "L2 MCS", evidence_type: "scatter_chart" }
      ]
    }
  };
  const allCharts = [
    { artifact_id: "art_j1", tool_name: "run_joint_ambr_analysis", chart_tag: "l2_rank_1000", brief_highlights: "L2 Rank", row_count: 100 },
    { artifact_id: "art_j2", tool_name: "run_joint_ambr_analysis", chart_tag: "l2_mcs_1000", brief_highlights: "L2 MCS", row_count: 100 },
    { artifact_id: "art_c1", tool_name: "emit_chart", brief_highlights: "已生成动态 BAR 图 `BLER 对比`（来源=inline_sql）", evidence_type: "bar_chart", row_count: 6 },
    { artifact_id: "art_c2", tool_name: "emit_chart", brief_highlights: "已生成动态 CDF 图 `postSinr CDF`（来源=inline_sql）", evidence_type: "cdf_chart", row_count: 50 }
  ];
  const customCharts = T.extractNonJointCustomCharts(allCharts, jointSummary);
  if (customCharts.length !== 2) throw new Error("Expected 2 custom charts, got " + customCharts.length);

  T.setState({
    activeJointSummary: jointSummary,
    activeJointAmbr: "1000",
    activeJointChartArts: allCharts,
    activeJointCustomCharts: customCharts,
    activeChartSource: "joint"
  });
  T.updateChartSourceSwitcherUI();
  if (dom.chartSourceSwitcher.style.display !== "inline-flex") throw new Error("Switcher not shown");
  if (dom.chartSrcCustomBtn.textContent !== "自定义分析图 (2)") throw new Error("Bad custom btn text: " + dom.chartSrcCustomBtn.textContent);
  if (dom.jointAmbrSelect.style.display !== "inline-block") throw new Error("AMBR select hidden in joint source");

  // Switch to custom charts -> renders custom tabs, hides AMBR select
  await T.setChartSource("custom");
  if (dom.jointAmbrSelect.style.display !== "none") throw new Error("AMBR select should hide in custom source");
  if (!dom.chartTabs.innerHTML.includes("BLER 对比") || !dom.chartTabs.innerHTML.includes("postSinr CDF")) {
    throw new Error("Custom tabs missing: " + dom.chartTabs.innerHTML);
  }
  if (renderedAids[renderedAids.length - 1] !== "art_c1") throw new Error("Did not render first custom chart");

  // setReportMode("rich") MUST keep switcher active & usable!
  T.setReportMode("rich");
  if (dom.chartSourceSwitcher.style.display !== "inline-flex") throw new Error("Switcher disappeared in rich mode");
  if (!dom.chartSrcCustomBtn.classList.contains("active-btn")) throw new Error("Custom btn lost active state in rich mode");

  // Switch back to joint -> restores AMBR joint tabs & AMBR select
  await T.setChartSource("joint");
  if (dom.jointAmbrSelect.style.display !== "inline-block") throw new Error("AMBR select not restored");
  if (!dom.chartTabs.innerHTML.includes("图1 · L2 Rank")) throw new Error("Joint tabs not restored: " + dom.chartTabs.innerHTML);
  if (renderedAids[renderedAids.length - 1] !== "art_j1") throw new Error("Did not restore joint chart");

  console.log("NODE_HARNESS_OK");
})().catch(e => { console.error(e); process.exit(1); });
"""
    proc = subprocess.run(["node", "-e", harness, str(INDEX_HTML)], capture_output=True, text=True)
    assert proc.returncode == 0, f"Node UI harness failed:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
    assert "NODE_HARNESS_OK" in proc.stdout


def test_v72_task8_fallback_table_css_wrapping_rules() -> None:
    css = STYLES_CSS.read_text(encoding="utf-8")

    # #reportRich td:first-child allows clean wrapping (max-width: 280px, overflow-wrap: anywhere, white-space: normal)
    m_first = re.search(r"#reportRich\s+td:first-child\s*\{([^}]*)\}", css, flags=re.S)
    assert m_first, "#reportRich td:first-child rule missing"
    first_body = m_first.group(1)
    assert "white-space: normal" in first_body
    assert "white-space: nowrap" not in first_body
    assert "max-width: 280px" in first_body
    assert "overflow-wrap: anywhere" in first_body

    # #reportRich td:nth-child(2) keeps numeric Value column nowrap (prevents 26.2\n3 mid-number split)
    m_val = re.search(r"#reportRich\s+td:nth-child\(2\)\s*\{([^}]*)\}", css, flags=re.S)
    assert m_val, "#reportRich td:nth-child(2) rule missing"
    assert "white-space: nowrap" in m_val.group(1)

    # .chart-source-switcher pill styles present
    assert ".chart-source-switcher" in css
