"""单文件离线交互 HTML 导出器（工作台与离线分享 100% 消费同一份 ChartSpec JSON 与 echarts_shared.js）。

共享渲染引擎 `src/srs_agent/app/static/echarts_shared.js` 统一提供：
- 时间/空口坐标格式化（UTC 毫秒短窗 `spec._xSpanMs < 5000`、SFN / Subframe / Slot / `Cycle #` 跨周期标注）；
- 变点 markLine 防重叠偏移（`isNearLeft` / `insideMiddleTop` / `insideStartTop`）；
- Decision 4A 归一化柱图 (`normalized_with_raw_labels`) 原始值与单位 tooltip；
- `FREQ_RB` / `slot_sym_ktc_heatmap` 热力图按 `bucket_slots` 与 `scs_khz` 动态换算时间轴。
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from ..schemas import ChartSpec, safe_json_dumps

_ECHARTS_SHARED_JS_PATH = Path(__file__).resolve().parent.parent / "app" / "static" / "echarts_shared.js"


@lru_cache(maxsize=1)
def _load_echarts_shared_js() -> str:
    """加载规范共享 ECharts 渲染引擎 JS（与工作台 `/static/echarts_shared.js` 100% 同源）。"""
    return _ECHARTS_SHARED_JS_PATH.read_text(encoding="utf-8")


_HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>{title}</title>
<script src="https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js"></script>
<style>
  body {{ margin:0; background:#0b1120; color:#e2e8f0; font-family:-apple-system,"Segoe UI","Microsoft YaHei",sans-serif; display:flex; flex-direction:column; {body_height_css} }}
  header {{ padding:10px 16px; background:#111827; border-bottom:1px solid #1f2937; display:flex; justify-content:space-between; align-items:center; }}
  h1 {{ margin:0; font-size:15px; }}
  .meta {{ font-size:12px; color:#94a3b8; margin-top:2px; }}
  #chart {{ {chart_box_css} width:100%; }}
  #hmKtcBar {{ display:none; padding:8px 16px; background:#0f172a; border-bottom:1px solid #1f2937; gap:6px; flex-wrap:wrap; align-items:center; font-size:12px; color:#94a3b8; }}
  #hmKtcBar.visible {{ display:flex; }}
  .hm-ktc-chip {{ border:1px solid #334155; background:#111827; color:#cbd5e1; border-radius:6px; padding:3px 9px; font-size:12px; cursor:pointer; }}
  .hm-ktc-chip:hover {{ border-color:#38bdf8; color:#e2e8f0; }}
  .hm-ktc-chip.active {{ background:rgba(56,189,248,0.16); border-color:#38bdf8; color:#7dd3fc; font-weight:600; }}
  footer {{ padding:8px 16px; background:#111827; border-top:1px solid #1f2937; font-family:Consolas,monospace; font-size:12px; color:#7dd3fc; }}
</style>
</head>
<body>
<header>
  <div>
    <h1>{title}</h1>
    <div class="meta">artifact_id={artifact_id} ｜ chart_type={chart_type} ｜ drill_level={drill_level} ｜ coverage={coverage_status}</div>
  </div>
</header>
<div id="hmKtcBar"></div>
<div id="chart"></div>
<footer id="trace">点击图表数据点查看溯源坐标（支持离线 ECharts 5 缩放与多小区垂直联动）</footer>
<script>
const SPEC = __SPEC_JSON__;
let ACTIVE_HM_KTC = "all";

__ECHARTS_SHARED_JS__

(function render() {{
  const el = document.getElementById("chart");
  const traceEl = document.getElementById("trace");
  const ktcBar = document.getElementById("hmKtcBar");
  if (!window.echarts) {{
    el.innerHTML = '<pre style="padding:16px;color:#94a3b8;overflow:auto;">离线环境未加载 ECharts CDN，以下为原始 ChartSpec JSON 摘要：\\n' + JSON.stringify({{artifact_id: SPEC.artifact_id, chart_type: SPEC.chart_type, facet_cells: SPEC.facet_cells, series_count: SPEC.series.length}}, null, 2) + '</pre>';
    return;
  }}
  const chart = echarts.init(el, "dark");
  function renderHeatmapKtcBar() {{
    const cb = SPEC.children_breakdown || {{}};
    if (!ktcBar || cb.mode !== "slot_sym_ktc_heatmap" || !cb.has_ktc || !Array.isArray(cb.ktc_values) || cb.ktc_values.length <= 1) {{
      if (ktcBar) ktcBar.classList.remove("visible");
      return;
    }}
    ktcBar.classList.add("visible");
    const colLbl = cb.ktc_col || "Ktc";
    const chips = [
      {{ val: "all", label: "全部(RB×Ktc)" }},
      ...cb.ktc_values.map(k => ({{ val: String(k), label: `${{colLbl}}=${{k}}` }}))
    ];
    ktcBar.innerHTML = `<span>梳齿视图筛选：</span>` + chips.map(c =>
      `<button type="button" class="hm-ktc-chip ${{ACTIVE_HM_KTC === c.val ? "active" : ""}}" data-ktc="${{c.val}}">${{c.label}}</button>`
    ).join("");
    ktcBar.querySelectorAll(".hm-ktc-chip").forEach(btn => {{
      btn.addEventListener("click", () => {{
        ACTIVE_HM_KTC = btn.getAttribute("data-ktc") || "all";
        renderHeatmapKtcBar();
        chart.setOption(buildEChartsOption(SPEC, el), true);
        chart.resize();
      }});
    }});
  }}
  renderHeatmapKtcBar();
  const isCustomEcharts = Boolean(
    (SPEC.echarts_option && typeof SPEC.echarts_option === "object") ||
    (SPEC.children_breakdown && SPEC.children_breakdown.mode === "custom_echarts" && SPEC.children_breakdown.echarts_option)
  );
  chart.setOption(buildEChartsOption(SPEC, el), true);
  const hasAnyTrace = Array.isArray(SPEC.series) && SPEC.series.some(s => (Array.isArray(s?.pointers) && s.pointers.length > 0) || (Array.isArray(s?.csv_times) && s.csv_times.length > 0));
  if (isCustomEcharts) {{
    traceEl.textContent = hasAnyTrace
      ? "悬停/点击数据点可查看 CSV 原始时间、帧隙符号与原始行号，支持滚轮缩放"
      : "支持离线 ECharts 5 悬停查看精确时间 / SFN 坐标与滚轮缩放";
  }} else if (SPEC.chart_type === "scatter") {{
    chart.dispatchAction({{ type: "takeGlobalCursor", key: "brush", brushOption: {{ brushType: "lineX", brushMode: "single" }} }});
    chart.on("brushEnd", (params) => {{
      const areas = params.areas || [];
      if (!areas.length || !areas[0].coordRange) return;
      const [a, b] = areas[0].coordRange;
      const s0 = Math.floor(Math.min(a, b)), s1 = Math.ceil(Math.max(a, b));
      traceEl.textContent = `已框选区间：${{formatSlotTime(s0, SPEC, false)}} ~ ${{formatSlotTime(s1, SPEC, false)}} (radio_slot ${{s0}} ~ ${{s1}})`;
    }});
  }}
  if (hasAnyTrace) {{
    chart.on("click", (params) => {{
      const {{ csvTime, ptr }} = getSeriesCsvTimeAndPtr(SPEC, params.seriesIndex, params.dataIndex);
      if (!ptr && !csvTime) return;
      const csvSum = formatCsvTimeSummary(csvTime);
      const parts = [];
      if (ptr) {{
        const fileLbl = SPEC.file_map?.[ptr[1]] ?? ptr[1];
        if (fileLbl !== "" && fileLbl != null) parts.push(`file=${{fileLbl}}`);
        if (ptr[0] >= 0) parts.push(`record_id=${{ptr[0]}}`);
        if (ptr[2] >= 0) parts.push(`原始行=#${{ptr[2]}}`);
      }}
      if (csvSum) {{
        parts.push(`CSV时间=${{csvSum.fullText}}`);
      }} else if (ptr) {{
        parts.push(`时间=${{formatSlotTime(ptr[3], SPEC, true)}}`);
        parts.push(`ueSymPos=${{ptr[4]}}`);
      }}
      traceEl.textContent = `溯源坐标：${{parts.join(" ｜ ")}}`;
    }});
  }}
  window.addEventListener("resize", () => chart.resize());
}})();
</script>
</body>
</html>
"""


def _compute_chart_container_css(spec: ChartSpec) -> tuple[str, str]:
    """为多子图 causal_coupling、slot_sym_ktc_heatmap 与 joint_group_compare 规约分配充足动态高度，
    同时保持现有单/双小区图表布局 100% 不变。"""
    cb = spec.children_breakdown if isinstance(spec.children_breakdown, dict) else {}
    if cb.get("mode") == "custom_echarts":
        meta = cb.get("meta") if isinstance(cb.get("meta"), dict) else {}
        if meta.get("dual_panel"):
            return "min-height:100vh;", "height:580px; min-height:580px;"
    if cb.get("mode") == "causal_coupling":
        panels = cb.get("panels")
        panel_count = max(1, len(panels) if isinstance(panels, list) and panels else len(spec.facet_cells or [1]))
        height_px = max(460, 210 * panel_count + 110)
        return "min-height:100vh;", f"height:{height_px}px; min-height:{height_px}px;"
    if cb.get("mode") == "slot_sym_ktc_heatmap":
        n_cells = max(1, len(spec.facet_cells or [1]))
        n_rb = max(1, len(cb.get("rb_buckets") or [1]))
        n_ktc = max(1, len(cb.get("ktc_values") or [1])) if cb.get("has_ktc") else 1
        rows_per_cell = n_rb * n_ktc
        each_h = max(160, min(380, rows_per_cell * 22 + 44))
        height_px = max(480, 160 + n_cells * each_h + max(0, n_cells - 1) * 48)
        return "min-height:100vh;", f"height:{height_px}px; min-height:{height_px}px;"
    if cb.get("mode") == "joint_group_compare":
        return "min-height:100vh;", "height:620px; min-height:620px;"
    if cb.get("mode") == "joint_ambr_activation":
        return "min-height:100vh;", "height:520px; min-height:520px;"
    n_cells = len(spec.facet_cells or [])
    if n_cells >= 3:
        height_px = max(480, 156 + n_cells * 148 + (n_cells - 1) * 48)
        return "min-height:100vh;", f"height:{height_px}px; min-height:{height_px}px;"
    return "height:100vh;", "flex:1; min-height:420px;"


def render_chart_html(spec: ChartSpec, out_path: Path | None = None) -> str:
    body_height_css, chart_box_css = _compute_chart_container_css(spec)
    shell = _HTML_TEMPLATE.format(
        title=spec.title,
        artifact_id=spec.artifact_id,
        chart_type=spec.chart_type.value,
        drill_level=spec.drill_level.value,
        coverage_status=spec.coverage_status,
        body_height_css=body_height_css,
        chart_box_css=chart_box_css,
    )
    spec_json_safe = safe_json_dumps(spec.model_dump()).replace("</script>", "<\\/script>")
    shared_js = _load_echarts_shared_js().replace("</script>", "<\\/script>")
    html = shell.replace("__SPEC_JSON__", spec_json_safe, 1).replace("__ECHARTS_SHARED_JS__", shared_js, 1)
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(html, encoding="utf-8")
    return html
