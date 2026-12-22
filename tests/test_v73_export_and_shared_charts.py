"""V-73 Regression Tests: Shared ECharts Engine, export-html Parity Fixes,
chart_custom.py Modularization, and render_chart.py SCS Deduplication.
"""

from __future__ import annotations

import ast
import inspect
import json
import re
import subprocess
import tempfile
from pathlib import Path
from typing import Any

import pytest

from srs_agent.reporting import chart_custom, chart_spec
from srs_agent.reporting.chart_html import render_chart_html
from srs_agent.reporting.chart_spec import (
    GLOBAL_MAX_POINTS,
    MAX_POINTS_PER_SERIES,
    _base_custom_option,
    _normalize_dual_panel_metrics,
    build_custom_chart_spec,
    build_joint_group_metric_compare_chart_spec,
    expand_vector_y_cols,
)
from srs_agent.schemas import ChartSeriesSpec, ChartSpec, ChartType, DrillLevel
from srs_agent.tools import render_chart

REPO_ROOT = Path(__file__).resolve().parents[1]
SHARED_JS_PATH = REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "echarts_shared.js"
INDEX_HTML_PATH = REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "index.html"
CHART_HTML_PY_PATH = REPO_ROOT / "src" / "srs_agent" / "reporting" / "chart_html.py"


def _node_check_js(src: str, label: str) -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as tf:
        tf.write(src)
        js_path = tf.name
    try:
        proc = subprocess.run(["node", "--check", js_path], capture_output=True, text=True)
        assert proc.returncode == 0, f"node --check failed for {label}:\n{proc.stderr}"
    finally:
        Path(js_path).unlink(missing_ok=True)


def _extract_inline_scripts(html: str) -> list[str]:
    return re.findall(r"<script(?![^>]*\bsrc=)[^>]*>(.*?)</script>", html, flags=re.S)


def _extract_shared_runtime_from_export_html(html: str) -> str:
    m = re.search(
        r"(function pad2\(n\).*?function buildEChartsOption\(spec, containerEl\) \{.*?\n\}\n)",
        html,
        flags=re.S,
    )
    assert m is not None, "Could not locate inlined echarts_shared.js runtime in exported HTML"
    return m.group(1)


# ---------------------------------------------------------------------------
# 1. Shared JS single-source-of-truth & node --check on all 3 targets
# ---------------------------------------------------------------------------


def test_v73_shared_echarts_js_single_source_and_node_check() -> None:
    assert SHARED_JS_PATH.exists(), "Canonical echarts_shared.js must exist under app/static/"
    shared_js = SHARED_JS_PATH.read_text(encoding="utf-8")
    index_html = INDEX_HTML_PATH.read_text(encoding="utf-8")
    chart_html_py = CHART_HTML_PY_PATH.read_text(encoding="utf-8")

    # 1) index.html loads /static/echarts_shared.js and delegates to buildEChartsOption
    assert '<script src="/static/echarts_shared.js"></script>' in index_html
    assert "buildEChartsOption(spec," in index_html
    assert "computeWorkbenchCanvasHeight(spec," in index_html
    # No duplicate option builders inside index.html or chart_html.py
    assert "function buildCustomEChartsOption(" not in index_html
    assert "function buildCausalCouplingOption(" not in index_html
    assert "function buildCustomEChartsOption(" not in chart_html_py
    assert "function buildCausalCouplingOption(" not in chart_html_py
    assert "echarts_shared.js" in chart_html_py

    # 2) Exported HTML inlines the exact shared engine functions
    dummy_spec = ChartSpec(
        artifact_id="art_v73_check",
        title="V73 Shared Check",
        chart_type=ChartType.SCATTER,
        drill_level=DrillLevel.RECORD,
        series=[],
    )
    exported_html = render_chart_html(dummy_spec)
    assert "function buildEChartsOption(spec, containerEl)" in exported_html
    assert "function buildCustomEChartsOption(" in exported_html
    assert "cb.bucket_slots" in exported_html
    assert "normalized_with_raw_labels" in exported_html

    # 3) Strict node --check on all 3: echarts_shared.js, index.html inline script, exported HTML script
    _node_check_js(shared_js, "echarts_shared.js")

    idx_scripts = _extract_inline_scripts(index_html)
    assert idx_scripts, "index.html must contain an inline script"
    for i, s in enumerate(idx_scripts):
        _node_check_js(s, f"index.html inline script #{i}")

    exp_scripts = _extract_inline_scripts(exported_html)
    assert exp_scripts, "exported HTML must contain an inline script"
    for i, s in enumerate(exp_scripts):
        _node_check_js(s, f"exported HTML inline script #{i}")

    # 4) FastAPI static mount serves /static/echarts_shared.js identically
    from fastapi.testclient import TestClient
    from srs_agent.app.api_server import create_app
    from srs_agent.config import load_settings

    with tempfile.TemporaryDirectory() as td:
        app = create_app(load_settings(workspace_dir=Path(td) / "ws"))
        client = TestClient(app)
        resp = client.get("/static/echarts_shared.js")
        assert resp.status_code == 200
        assert resp.text == shared_js


# ---------------------------------------------------------------------------
# 2. Export-HTML Parity Bug (a): Decision 4A normalized_with_raw_labels tooltip
# ---------------------------------------------------------------------------


def test_v73_export_html_normalized_bar_tooltip_raw_values_node_vm() -> None:
    """Decision 4A: normalized_with_raw_labels bar chart must format raw value + unit
    in tooltip identically in BOTH export-html and Workbench (verified via Node VM)."""
    rows = [
        {"kpi_name": "tb_total_bytes", "metric_val": 425000.0, "unit": "Bytes"},
        {"kpi_name": "rb_alloc_total", "metric_val": 2500.0, "unit": "RB"},
        {"kpi_name": "mean_mcs", "metric_val": 21.4, "unit": ""},
        {"kpi_name": "bler_ratio", "metric_val": 0.042, "unit": "%"},
    ]
    spec_dict = build_custom_chart_spec(
        rows,
        chart_type="bar",
        title="多 KPI 异量纲全景对比",
        x_col="kpi_name",
        y_cols=["metric_val"],
    )
    assert spec_dict["meta"]["scale_protection_mode"] == "normalized_with_raw_labels"

    spec_obj = ChartSpec.model_validate(spec_dict)
    exported_html = render_chart_html(spec_obj)
    js_runtime = _extract_shared_runtime_from_export_html(exported_html)

    probe = f"""
{js_runtime}
const spec = {json.dumps(spec_dict, ensure_ascii=False)};

const optExport = buildEChartsOption(spec, null);
const optWorkbench = buildEChartsOption(spec, null, {{ workbench: true, light: false }});

function evalTooltip(opt, idx) {{
  const s0 = opt.series[0];
  const d = s0.data[idx];
  const cat = opt.xAxis.data[idx];
  return opt.tooltip.formatter([{{
    seriesName: s0.name,
    name: cat,
    axisValueLabel: cat,
    value: d.value,
    data: d,
    marker: "*"
  }}]);
}}

const res = {{
  export_has_fn: typeof optExport.tooltip.formatter === "function",
  wb_has_fn: typeof optWorkbench.tooltip.formatter === "function",
  export_tb: evalTooltip(optExport, 0),
  wb_tb: evalTooltip(optWorkbench, 0),
  export_bler: evalTooltip(optExport, 3),
  wb_bler: evalTooltip(optWorkbench, 3),
  norm_val_bler: optExport.series[0].data[3].value
}};
console.log(JSON.stringify(res));
"""
    proc = subprocess.run(["node", "-e", probe], capture_output=True, text=True, check=True, timeout=15)
    out = json.loads(proc.stdout.strip())

    assert out["export_has_fn"] is True
    assert out["wb_has_fn"] is True
    # Tooltip must show raw value + unit (e.g. 425000 Bytes, 0.042%), NOT normalized bar height (18 / 100)
    assert "425000 Bytes" in out["export_tb"]
    assert "425000 Bytes" in out["wb_tb"]
    assert "0.042%" in out["export_bler"]
    assert "0.042%" in out["wb_bler"]
    assert out["norm_val_bler"] >= 18.0
    assert str(out["norm_val_bler"]) not in out["export_bler"]


# ---------------------------------------------------------------------------
# 3. Export-HTML Parity Bug (b): FREQ_RB heatmap 15 kHz & 60 kHz bucket_slots
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("scs_khz", "explicit_bucket_slots", "expected_x1_time"),
    [
        # Anchor: 10:00:00.000 UTC at slot 0.
        # 15 kHz: 1 slot/ms -> 500 slots = 500 ms -> bucket x=2 => slot 1000 => 10:00:01.000
        (15, 500, "10:00:01.000"),
        # 15 kHz without explicit bucket_slots (fallback 500 * (15/15) = 500 slots -> 500 ms/bucket)
        (15, None, "10:00:01.000"),
        # 60 kHz: 4 slots/ms -> 2000 slots = 500 ms -> bucket x=2 => slot 4000 => 10:00:01.000
        (60, 2000, "10:00:01.000"),
        # 60 kHz without explicit bucket_slots (fallback 500 * (60/15) = 2000 slots -> 500 ms/bucket)
        (60, None, "10:00:01.000"),
        # 60 kHz custom bucket_slots=4000 (1000 ms/bucket) -> bucket x=2 => slot 8000 => 10:00:02.000
        (60, 4000, "10:00:02.000"),
    ],
)
def test_v73_export_html_freq_rb_heatmap_scs_bucket_slots_node_vm(
    scs_khz: int,
    explicit_bucket_slots: int | None,
    expected_x1_time: str,
) -> None:
    """FREQ_RB heatmap X-axis in export-html AND Workbench must use bucket_slots / scs_khz
    instead of hardcoded x * 1000 (fixing 15 kHz & 60 kHz SCS exports)."""
    anchor_ms = 1779789600000  # 2026-05-26 10:00:00.000 UTC
    cb: dict[str, Any] = {"metric": "srsUeNiDb", "metric_unit": "dBm", "agg_func": "p50"}
    if explicit_bucket_slots is not None:
        cb["bucket_slots"] = explicit_bucket_slots

    spec = ChartSpec(
        artifact_id=f"art_hm_{scs_khz}",
        title=f"FREQ_RB Heatmap SCS={scs_khz}kHz",
        chart_type=ChartType.HEATMAP,
        drill_level=DrillLevel.FREQ_RB,
        scs_khz=scs_khz,
        time_anchor_epoch_ms=anchor_ms,
        time_anchor_slot=0,
        facet_cells=["101_1"],
        y_axes=[{"name": "RB (101_1)", "grid_index": 0}],
        visual_map_bounds=(-125.0, -90.0),
        series=[
            ChartSeriesSpec(
                series_id="hm_0",
                name="小区 101_1",
                grid_index=0,
                channel_role="heatmap_grid",
                symbol="rect",
                data=[
                    [0, 0, -115.0, 10],
                    [2, 0, -102.0, 12],
                ],
            )
        ],
        children_breakdown=cb,
    )
    exported_html = render_chart_html(spec)
    js_runtime = _extract_shared_runtime_from_export_html(exported_html)

    probe = f"""
{js_runtime}
const spec = {json.dumps(spec.model_dump(), ensure_ascii=False)};
const optExport = buildEChartsOption(spec, null);
const optWb = buildEChartsOption(spec, null, {{ workbench: true, light: false }});
console.log(JSON.stringify({{
  export_x: optExport.xAxis[0].data,
  wb_x: optWb.xAxis[0].data
}}));
"""
    proc = subprocess.run(["node", "-e", probe], capture_output=True, text=True, check=True, timeout=15)
    out = json.loads(proc.stdout.strip())
    assert out["export_x"] == ["10:00:00.000", expected_x1_time]
    assert out["wb_x"] == out["export_x"]


# ---------------------------------------------------------------------------
# 4. SSE Mid-Stream Switcher Polish (Node VM test on index.html)
# ---------------------------------------------------------------------------


def test_v73_sse_midstream_joint_and_custom_switcher_node_vm() -> None:
    """When joint + custom charts both arrive mid-stream during SSE (before activeJointSummary
    is hydrated), #chartSourceSwitcher becomes visible and switching works cleanly."""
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
  setTimeout: () => 0,
  clearTimeout: () => {}
};
vm.createContext(ctx);
const code = m[1].replace(/^refreshAll\(\);$/gm, "");
vm.runInContext(code + "\n" + `
globalThis.__t = {
  updateChartSourceSwitcherUI,
  setChartSource,
  setStreamed(j, c) {
    activeJointSummary = null;
    activeStreamedJointCharts = j;
    activeJointCustomCharts = c;
    activeChartSource = "custom";
  },
  overrideRender(fn) { renderChartArtifact = fn; }
};
`, ctx);

(async () => {
  ctx.__t.overrideRender(async (aid) => { renderedAids.push(aid); });
  const jArts = [
    { artifact_id: "art_j1", tool_name: "run_joint_ambr_analysis", chart_tag: "l2_rank_1000", title: "L2 Rank" },
    { artifact_id: "art_j2", tool_name: "run_joint_ambr_analysis", chart_tag: "l2_mcs_1000", title: "L2 MCS" }
  ];
  const cArts = [
    { artifact_id: "art_c1", tool_name: "emit_chart", brief_highlights: "已生成动态 BAR 图 `BLER 对比`", evidence_type: "bar_chart", row_count: 5 }
  ];
  ctx.__t.setStreamed(jArts, cArts);
  ctx.__t.updateChartSourceSwitcherUI();
  if (dom.chartSourceSwitcher.style.display !== "inline-flex") throw new Error("Mid-stream switcher not visible");
  if (dom.chartSrcCustomBtn.textContent !== "自定义分析图 (1)") throw new Error("Bad mid-stream custom count");

  await ctx.__t.setChartSource("joint");
  if (!dom.chartTabs.innerHTML.includes("图1 · L2 Rank")) throw new Error("Streamed joint tabs not rendered: " + dom.chartTabs.innerHTML);
  if (renderedAids[renderedAids.length - 1] !== "art_j1") throw new Error("Did not render streamed joint chart");

  await ctx.__t.setChartSource("custom");
  if (renderedAids[renderedAids.length - 1] !== "art_c1") throw new Error("Did not switch back to streamed custom chart");
  console.log("MIDSTREAM_SWITCHER_OK");
})().catch(e => { console.error(e); process.exit(1); });
"""
    proc = subprocess.run(["node", "-e", harness, str(INDEX_HTML_PATH)], capture_output=True, text=True)
    assert proc.returncode == 0, f"Mid-stream switcher Node VM test failed:\n{proc.stdout}\n{proc.stderr}"
    assert "MIDSTREAM_SWITCHER_OK" in proc.stdout


# ---------------------------------------------------------------------------
# 5. chart_spec.py + chart_custom.py modularization & API compatibility
# ---------------------------------------------------------------------------


def test_v73_chart_custom_modularization_api_parity_and_rho_label() -> None:
    # 1) Clean re-exports from chart_spec match chart_custom identically
    assert build_custom_chart_spec is chart_custom.build_custom_chart_spec
    assert expand_vector_y_cols is chart_custom.expand_vector_y_cols
    assert _normalize_dual_panel_metrics is chart_custom._normalize_dual_panel_metrics
    assert _base_custom_option is chart_custom._base_custom_option
    assert MAX_POINTS_PER_SERIES == chart_custom.MAX_POINTS_PER_SERIES
    assert GLOBAL_MAX_POINTS == chart_custom.GLOBAL_MAX_POINTS

    # 2) Verify modular helper functions exist in chart_custom
    for helper_name in (
        "_build_custom_scatter",
        "_build_custom_scatter_dual_panel",
        "_build_custom_bar",
        "_detect_bar_scale_protection",
        "_build_custom_bar_normalized",
        "_build_custom_cdf",
        "_build_custom_heatmap",
        "_build_custom_pie",
    ):
        assert callable(getattr(chart_custom, helper_name, None)), f"Missing modular helper: {helper_name}"

    # 3) All 5 chart types produce identical valid specs through chart_spec.build_custom_chart_spec
    sc = build_custom_chart_spec(
        [{"ts_epoch_ms": 1779789600000 + i * 100, "usrRsrp": -90.0 + i, "preSinr": 12.0 + i} for i in range(5)],
        chart_type="scatter",
        title="Dual Panel Parity",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        dual_panel_metrics=["preSinr"],
    )
    assert sc["meta"]["dual_panel"] is True
    assert len(sc["echarts_option"]["grid"]) == 2

    hm = build_custom_chart_spec(
        [{"symIdx": s, "rb": r, "ni": -110.0 + s + r * 0.1} for s in (10, 11) for r in (0, 16)],
        chart_type="heatmap",
        title="HM Parity",
        x_col="symIdx",
        y_cols=["rb", "ni"],
    )
    assert hm["echarts_option"]["visualMap"]["dimension"] == 2

    cdf = build_custom_chart_spec(
        [{"preSinr": v} for v in (5.0, 10.0, 10.0, 15.0)],
        chart_type="cdf",
        title="CDF Parity",
        x_col="preSinr",
        y_cols=["preSinr"],
    )
    assert len(cdf["echarts_option"]["series"][0]["data"]) == 3  # tied X deduplicated

    pie = build_custom_chart_spec(
        [{"reason": "A", "cnt": 30}, {"reason": "B", "cnt": 70}],
        chart_type="pie",
        title="Pie Parity",
        x_col="reason",
        y_cols=["cnt"],
    )
    assert len(pie["echarts_option"]["series"][0]["data"]) == 2

    # 4) Legacy "ρ[0]/32767" cleaned up to "ρ[0]" in build_joint_group_metric_compare_chart_spec
    g_spec = build_joint_group_metric_compare_chart_spec(
        artifact_id="art_rho_lbl",
        ambr_key="1000",
        title="Group Compare",
        subtitle="Test",
        label_a="A",
        label_b="B",
        l2_diffs={},
        l1_diffs={"mean_cheReliaRho_0_norm": {"label": "cheReliaRho[0]", "a": 0.7, "b": 0.85, "delta": 0.15, "rel_pct": 21.43}},
    )
    delta_names = [it["name"] for it in g_spec.children_breakdown["delta_items"]]
    assert "ρ[0]" in delta_names
    assert "ρ[0]/32767" not in delta_names


# ---------------------------------------------------------------------------
# 6. render_chart.py SCS deduplication & zero forbidden imports
# ---------------------------------------------------------------------------


def test_v73_render_chart_reuses_resolve_scs_khz_and_zero_forbidden_imports() -> None:
    src_emit = inspect.getsource(render_chart.run_emit_chart)
    assert "_resolve_scs_khz(" in src_emit, "run_emit_chart must reuse _resolve_scs_khz"

    # Verify _resolve_scs_khz priority: explicit -> rows -> dataset -> 30
    class _DummyDS:
        def __init__(self, scs_khz: int) -> None:
            self.scs_khz = scs_khz

    class _DummyDB:
        def get_dataset(self, did: str) -> Any:
            return _DummyDS(60) if did == "ds_60" else None

    class _DummyRT:
        db = _DummyDB()

    rt = _DummyRT()
    assert render_chart._resolve_scs_khz(rt, ["ds_60"], rows=[{"scs_khz": 15}], explicit_scs=30) == 30
    assert render_chart._resolve_scs_khz(rt, ["ds_60"], rows=[{"SCS_KHZ": 15}], explicit_scs=None) == 15
    assert render_chart._resolve_scs_khz(rt, ["ds_60"], rows=[{"x": 1}], explicit_scs=None) == 60
    assert render_chart._resolve_scs_khz(rt, ["ds_none"], rows=[{"x": 1}], explicit_scs=None) == 30

    # Zero evals / scipy / numpy imports in our modified Python modules
    forbidden = {"evals", "scipy", "numpy"}
    for mod_path in (
        REPO_ROOT / "src/srs_agent/reporting/chart_custom.py",
        REPO_ROOT / "src/srs_agent/reporting/chart_spec.py",
        REPO_ROOT / "src/srs_agent/reporting/chart_html.py",
        REPO_ROOT / "src/srs_agent/tools/render_chart.py",
    ):
        tree = ast.parse(mod_path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden, f"Forbidden import {alias.name} in {mod_path}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in forbidden, f"Forbidden import {node.module} in {mod_path}"
