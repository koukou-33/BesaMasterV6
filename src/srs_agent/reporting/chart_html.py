"""单文件离线交互 HTML 导出器（工作台与离线分享 100% 消费同一份 ChartSpec JSON）。"""

from __future__ import annotations

from pathlib import Path

from ..schemas import ChartSpec, safe_json_dumps

_HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>{title}</title>
<script src="https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js"></script>
<style>
  body {{ margin:0; background:#0b1120; color:#e2e8f0; font-family:-apple-system,"Segoe UI","Microsoft YaHei",sans-serif; display:flex; flex-direction:column; height:100vh; }}
  header {{ padding:10px 16px; background:#111827; border-bottom:1px solid #1f2937; display:flex; justify-content:space-between; align-items:center; }}
  h1 {{ margin:0; font-size:15px; }}
  .meta {{ font-size:12px; color:#94a3b8; }}
  #chart {{ flex:1; min-height:380px; width:100%; }}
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
<div id="chart"></div>
<footer id="trace">点击图表数据点查看溯源坐标（支持离线 ECharts 5 缩放与框选）</footer>
<script>
const SPEC = {spec_json};
(function render() {{
  const el = document.getElementById("chart");
  if (!window.echarts) {{
    el.innerHTML = '<pre style="padding:16px;color:#94a3b8;overflow:auto;">离线环境未加载 ECharts CDN，以下为原始 ChartSpec JSON 摘要：\\n' + JSON.stringify({{artifact_id: SPEC.artifact_id, chart_type: SPEC.chart_type, series_count: SPEC.series.length}}, null, 2) + '</pre>';
    return;
  }}
  const chart = echarts.init(el, "dark");
  let option = {{ backgroundColor: "#0b1120", tooltip: {{ trigger: "item" }}, legend: {{ top: 6 }} }};
  if (SPEC.chart_type === "cdf") {{
    option.xAxis = {{ type: "value", name: SPEC.x_axis_name }};
    option.yAxis = {{ type: "value", name: "CDF", min: 0, max: 1 }};
    option.series = SPEC.series.map(s => ({{ name: s.name, type: "line", showSymbol: false, data: s.data }}));
  }} else if (SPEC.chart_type === "scatter") {{
    const cells = (SPEC.facet_cells && SPEC.facet_cells.length) ? SPEC.facet_cells : ["default_cell"];
    const nCells = cells.length;
    const spf = 10 * Math.max(1, Math.floor((SPEC.scs_khz || 30) / 15));
    const xBounds = SPEC.shared_x_frame_bounds || null;
    const topPad = 42, botPad = 54, gapPct = 6;
    const availPct = 100 - 20;
    const eachH = Math.floor((availPct - gapPct * (nCells - 1)) / nCells);
    option.axisPointer = {{ link: [{{ xAxisIndex: "all" }}] }};
    option.grid = cells.map((_, i) => ({{
      left: 68, right: 24,
      top: `${{10 + i * (eachH + gapPct)}}%`,
      height: `${{eachH}}%`
    }}));
    option.xAxis = cells.map((_, i) => ({{
      type: "value",
      gridIndex: i,
      min: xBounds ? xBounds[0] : undefined,
      max: xBounds ? xBounds[1] : undefined,
      name: i === nCells - 1 ? SPEC.x_axis_name : "",
      axisLabel: {{ formatter: v => `F:${{Math.floor(v / spf)}}` }}
    }}));
    option.yAxis = cells.map((ck, i) => ({{
      type: "value",
      gridIndex: i,
      name: SPEC.y_axes[i]?.name || ck
    }}));
    const allXIdx = cells.map((_, i) => i);
    option.dataZoom = [{{ type: "inside", xAxisIndex: allXIdx }}, {{ type: "slider", xAxisIndex: allXIdx }}];
    option.series = SPEC.series.map((s) => ({{
      name: s.name,
      type: "scatter",
      xAxisIndex: s.grid_index || 0,
      yAxisIndex: s.grid_index || 0,
      large: s.large,
      symbol: s.symbol === "path_cross" ? "path://M-4,-4 L4,4 M4,-4 L-4,4" : s.symbol,
      symbolSize: s.channel_role === "normal" ? 5 : 9,
      data: s.channel_role === "sentinel_top" ? s.data.map(p => [p[0], 0]) : s.data
    }}));
  }} else if (SPEC.chart_type === "heatmap") {{
    const pts = (SPEC.series[0]?.data || []);
    const xs = [...new Set(pts.map(p => p[0]))].sort((a,b) => a - b);
    const ys = [...new Set(pts.map(p => p[1]))].sort((a,b) => a - b);
    option.xAxis = {{ type: "category", data: xs, name: SPEC.x_axis_name }};
    option.yAxis = {{ type: "category", data: ys, name: "RB" }};
    option.visualMap = {{
      min: SPEC.visual_map_bounds ? SPEC.visual_map_bounds[0] : -125,
      max: SPEC.visual_map_bounds ? SPEC.visual_map_bounds[1] : -90,
      calculable: true, orient: "vertical", right: 10, top: "center"
    }};
    option.series = [{{ type: "heatmap", data: pts.map(p => [xs.indexOf(p[0]), ys.indexOf(p[1]), p[2]]) }}];
  }} else if (SPEC.chart_type === "pie") {{
    const cats = SPEC.series[0]?.data || [];
    option.series = [{{ type: "pie", radius: ["48%", "74%"], data: cats.map(c => ({{ name: c.name || c.key, value: c.value ?? c.count }})) }}];
  }} else {{
    const cats = SPEC.series[0]?.data || [];
    option.xAxis = {{ type: "value" }};
    option.yAxis = {{ type: "category", data: cats.map(c => c.name || c.key) }};
    option.series = [{{ type: "bar", data: cats.map(c => c.value ?? c.count) }}];
  }}
  chart.setOption(option);
  window.addEventListener("resize", () => chart.resize());
}})();
</script>
</body>
</html>
"""


def render_chart_html(spec: ChartSpec, out_path: Path | None = None) -> str:
    html = _HTML_TEMPLATE.format(
        title=spec.title,
        artifact_id=spec.artifact_id,
        chart_type=spec.chart_type.value,
        drill_level=spec.drill_level.value,
        coverage_status=spec.coverage_status,
        spec_json=safe_json_dumps(spec.model_dump()),
    )
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(html, encoding="utf-8")
    return html
