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
const SPEC = {spec_json};
let ACTIVE_HM_KTC = "all";

const INTEGER_AXIS_RE = /\\b(schRank|schedRank|suRank|ueLayerNum|selLayerNum|bwpId|symIdx|ktcIdx|combIdx)\\b/i;
function isIntegerAxisSpec(ys, fallbackName) {{
  if (ys && ys.integer_axis) return true;
  const probe = `${{(ys && ys.metric) || ""}} ${{(ys && ys.name) || ""}} ${{fallbackName || ""}}`;
  return INTEGER_AXIS_RE.test(probe);
}}

function selectVisibleMarkLineIndices(items, xMin, xMax, maxLabels, minSepRatio) {{
  const limit = maxLabels || 3;
  const ratio = minSepRatio || 0.08;
  const chosen = new Set();
  if (!items || !items.length) return chosen;
  let lo = xMin, hi = xMax;
  if (!(typeof lo === "number" && typeof hi === "number" && Number.isFinite(lo) && Number.isFinite(hi) && hi > lo)) {{
    const xs = items.map(it => Number(it.x)).filter(v => Number.isFinite(v));
    if (xs.length) {{
      lo = Math.min(...xs);
      hi = Math.max(...xs);
    }}
  }}
  const span = (typeof lo === "number" && typeof hi === "number" && hi > lo) ? (hi - lo) : 1;
  const minSep = span * ratio;
  const ranked = items.map((it, idx) => ({{
    idx,
    x: Number(it.x),
    prio: it.priority ? 0 : 1
  }})).filter(it => Number.isFinite(it.x));
  ranked.sort((a, b) => (a.prio - b.prio) || (a.idx - b.idx));
  const pickedXs = [];
  for (const r of ranked) {{
    if (chosen.size >= limit) break;
    if (pickedXs.every(px => Math.abs(r.x - px) >= minSep)) {{
      chosen.add(r.idx);
      pickedXs.push(r.x);
    }}
  }}
  return chosen;
}}

function pad2(n) {{ return String(n).padStart(2, "0"); }}
function pad3(n) {{ return String(n).padStart(3, "0"); }}

function formatSlotTime(slotVal, spec, verbose) {{
  if (spec.x_unit === "epoch_ms") {{
    const d = new Date(Math.round(slotVal));
    const hms = `${{pad2(d.getUTCHours())}}:${{pad2(d.getUTCMinutes())}}:${{pad2(d.getUTCSeconds())}}`;
    const shortWin = spec._xSpanMs != null && spec._xSpanMs < 5000;
    return (verbose || shortWin) ? `${{hms}}.${{pad3(d.getUTCMilliseconds())}}` : hms;
  }}
  const sps = Math.max(1, Math.floor((spec.scs_khz || 30) / 15));
  const spf = 10 * sps;
  const slotMs = 1.0 / sps;
  const totalSlot = Math.floor(slotVal);
  const rawSfn = Math.floor(totalSlot / spf);
  const sfnMod = ((rawSfn % 1024) + 1024) % 1024;
  const cycleNo = Math.floor(rawSfn / 1024);
  const slotInFrame = ((totalSlot % spf) + spf) % spf;
  const subFrm = Math.floor(slotInFrame / sps);
  const sfnDetail = `SFN ${{sfnMod}}, Subframe ${{subFrm}} / Slot ${{slotInFrame}}${{cycleNo > 0 ? `, Cycle #${{cycleNo}}` : ""}}`;
  if (spec.time_anchor_epoch_ms != null && spec.time_anchor_slot != null) {{
    const ms = Math.round(spec.time_anchor_epoch_ms + (slotVal - spec.time_anchor_slot) * slotMs);
    const d = new Date(ms);
    const hms = `${{pad2(d.getUTCHours())}}:${{pad2(d.getUTCMinutes())}}:${{pad2(d.getUTCSeconds())}}.${{pad3(d.getUTCMilliseconds())}}`;
    return verbose ? `${{hms}} (${{sfnDetail}})` : hms;
  }}
  const anchor = spec.time_anchor_slot != null ? spec.time_anchor_slot : (spec.shared_x_frame_bounds ? spec.shared_x_frame_bounds[0] : 0);
  const relSec = ((slotVal - anchor) * slotMs) / 1000.0;
  const label = `+${{relSec.toFixed(3)}}s`;
  return verbose ? `${{label}} (${{sfnDetail}})` : label;
}}

function buildCausalCouplingOption(spec, containerEl) {{
  const cb = spec.children_breakdown || {{}};
  const panels = (cb.panels && cb.panels.length)
    ? cb.panels
    : (spec.facet_cells || ["primary"]).map((lbl, i) => ({{
        grid_index: i,
        metric: spec.y_axes?.[i]?.metric || lbl,
        panel_title: spec.y_axes?.[i]?.panel_title || lbl,
        is_primary: i === 0,
        threshold: spec.y_axes?.[i]?.threshold || null
      }}));
  const nPanels = panels.length;
  const allXIdx = panels.map((_, i) => i);
  const xBounds = spec.shared_x_frame_bounds || null;

  const containerH = Math.max(460, (containerEl && containerEl.clientHeight) ? containerEl.clientHeight : (210 * nPanels + 110));
  const headerTop = 94;
  const bottomReserve = 72;
  const panelGap = 48;
  const usableH = Math.max(120 * nPanels, containerH - headerTop - bottomReserve - panelGap * (nPanels - 1));
  const eachH = Math.max(120, Math.floor(usableH / nPanels));

  const gridTops = panels.map((_, i) => headerTop + i * (eachH + panelGap));

  const titles = [{{
    text: spec.title || "",
    subtext: spec.subtitle || "",
    left: 14,
    top: 6,
    textStyle: {{ fontSize: 13.5, fontWeight: 600, color: "#e2e8f0" }},
    subtextStyle: {{ fontSize: 11, color: "#94a3b8" }}
  }}];

  panels.forEach((p, i) => {{
    titles.push({{
      text: p.panel_title || p.metric || `Panel ${{i + 1}}`,
      left: 82,
      top: gridTops[i] - 24,
      textStyle: {{
        fontSize: 11.5,
        fontWeight: 600,
        color: p.is_primary ? "#fda4af" : "#7dd3fc"
      }}
    }});
  }});

  // 统计各子图 Y 范围（确保水平阈值线 T* 不会被 scale:true 裁剪出可视区）
  const panelYMin = {{}};
  const panelYMax = {{}};
  (spec.series || []).forEach(s => {{
    const gi = s.grid_index || 0;
    (s.data || []).forEach(pt => {{
      const y = pt[1];
      if (typeof y === "number" && Number.isFinite(y)) {{
        panelYMin[gi] = panelYMin[gi] == null ? y : Math.min(panelYMin[gi], y);
        panelYMax[gi] = panelYMax[gi] == null ? y : Math.max(panelYMax[gi], y);
      }}
    }});
  }});

  const yAxes = panels.map((p, i) => {{
    const ysSpec = spec.y_axes?.[i] || {{}};
    const th = p.threshold || ysSpec.threshold || null;
    let yMin = undefined;
    let yMax = undefined;
    if (th && typeof th.value === "number" && Number.isFinite(th.value) && panelYMin[i] != null && panelYMax[i] != null) {{
      const lo = Math.min(panelYMin[i], th.value);
      const hi = Math.max(panelYMax[i], th.value);
      const pad = Math.max(0.5, (hi - lo) * 0.12);
      yMin = Number((lo - pad).toFixed(3));
      yMax = Number((hi + pad).toFixed(3));
    }}
    const ya = {{
      type: "value",
      gridIndex: i,
      scale: true,
      min: yMin,
      max: yMax,
      name: ysSpec.name || p.metric || "",
      nameLocation: "middle",
      nameGap: 52,
      nameTextStyle: {{ fontSize: 11, color: "#94a3b8" }},
      axisLine: {{ lineStyle: {{ color: "#334155" }} }},
      splitLine: {{ lineStyle: {{ color: "rgba(148,163,184,0.12)" }} }},
      axisLabel: {{ fontSize: 10, color: "#94a3b8" }}
    }};
    if (isIntegerAxisSpec(ysSpec, p.metric || p.panel_title)) {{
      ya.minInterval = 1;
    }}
    return ya;
  }});

  const vMarkers = (cb.vertical_markers && cb.vertical_markers.length)
    ? cb.vertical_markers
    : (spec.mark_lines || []).filter(ml => (ml.grid_index || 0) === 0).map(ml => ({{
        x_value: ml.x_slot,
        kind: ml.kind === "changepoint" ? "primary_jump" : "leading_onset",
        label: ml.label,
        color: ml.kind === "changepoint" ? "#f43f5e" : "#22d3ee"
      }}));

  let dataXMin = xBounds ? xBounds[0] : null;
  let dataXMax = xBounds ? xBounds[1] : null;
  if (dataXMin == null || dataXMax == null) {{
    (spec.series || []).forEach(s => {{
      (s.data || []).forEach(pt => {{
        const xv = pt[0];
        if (typeof xv === "number" && Number.isFinite(xv)) {{
          dataXMin = dataXMin == null ? xv : Math.min(dataXMin, xv);
          dataXMax = dataXMax == null ? xv : Math.max(dataXMax, xv);
        }}
      }});
    }});
  }}
  if (spec.x_unit === "epoch_ms" && dataXMin != null && dataXMax != null) {{
    spec._xSpanMs = Math.max(0, dataXMax - dataXMin);
  }}

  const seriesMeta = cb.series_meta || {{}};
  const targetPalette = ["#38bdf8", "#a78bfa", "#f59e0b"];
  const mlAttached = {{}};

  const seriesOpts = (spec.series || []).map(s => {{
    const gi = s.grid_index || 0;
    const meta = seriesMeta[s.series_id] || {{}};
    const isPeer = meta.cell_role === "peer";
    const isPrimary = gi === 0;
    const data = s.data || [];
    const lineColor = isPeer
      ? "#94a3b8"
      : (isPrimary ? "#fb7185" : targetPalette[(gi - 1) % targetPalette.length]);

    const sObj = {{
      name: s.name,
      type: "line",
      xAxisIndex: gi,
      yAxisIndex: gi,
      showSymbol: !isPeer && data.length <= 45,
      symbolSize: 4,
      smooth: false,
      connectNulls: true,
      z: isPeer ? 2 : 4,
      lineStyle: {{
        width: isPeer ? 1.6 : (isPrimary ? 2.4 : 2.1),
        type: isPeer ? "dashed" : "solid",
        color: lineColor,
        opacity: isPeer ? 0.85 : 1.0
      }},
      itemStyle: {{ color: lineColor }},
      data: data
    }};
    if (isPrimary && !isPeer) {{
      sObj.areaStyle = {{ color: "rgba(251,113,133,0.10)" }};
    }}

    if (!mlAttached[gi]) {{
      const mlData = [];
      const candItems = vMarkers.map(vm => ({{
        x: vm.x_value,
        priority: vm.kind === "primary_jump" || (vm.metric && panels[gi] && vm.metric === panels[gi].metric)
      }}));
      const visibleIdx = selectVisibleMarkLineIndices(candItems, dataXMin, dataXMax, 3, 0.08);
      const hasDataSpan = typeof dataXMin === "number" && typeof dataXMax === "number" && Number.isFinite(dataXMin) && Number.isFinite(dataXMax) && dataXMax > dataXMin;
      vMarkers.forEach((vm, mIdx) => {{
        const isPrimaryJump = vm.kind === "primary_jump";
        const matchPanel = vm.metric && panels[gi] && vm.metric === panels[gi].metric;
        const wantLbl = (gi === 0) || (!isPrimaryJump && matchPanel);
        const showLbl = wantLbl && visibleIdx.has(mIdx);
        const xNum = (typeof vm.x_value === "number" && Number.isFinite(vm.x_value)) ? vm.x_value : null;
        const isNearLeft = Boolean(hasDataSpan && xNum != null && xNum < dataXMin + 0.25 * (dataXMax - dataXMin));
        const lblPos = isNearLeft
          ? (mIdx % 2 === 0 ? "insideMiddleTop" : "insideStartTop")
          : (mIdx % 2 === 0 ? "insideEndTop" : "insideEndBottom");
        const mlLabel = {{
          show: showLbl,
          rotate: 0,
          position: lblPos,
          distance: isNearLeft ? [10, 12] : [6, 4],
          formatter: vm.label,
          fontSize: 10,
          color: vm.color || (isPrimaryJump ? "#fda4af" : "#67e8f9"),
          backgroundColor: "rgba(15,23,42,0.88)",
          padding: [2, 5],
          borderRadius: 3
        }};
        if (isNearLeft) mlLabel.align = "left";
        mlData.push({{
          xAxis: vm.x_value,
          name: vm.label,
          lineStyle: {{
            type: "dashed",
            color: vm.color || (isPrimaryJump ? "#f43f5e" : "#22d3ee"),
            width: isPrimaryJump ? 1.6 : 1.4
          }},
          label: mlLabel
        }});
      }});

      const th = panels[gi]?.threshold || spec.y_axes?.[gi]?.threshold || null;
      if (th && typeof th.value === "number" && Number.isFinite(th.value)) {{
        mlData.push({{
          yAxis: th.value,
          name: th.label || `T* = ${{th.value}}`,
          lineStyle: {{ type: "dashed", color: "#fbbf24", width: 1.5 }},
          label: {{
            show: true,
            position: "insideEndTop",
            formatter: th.label || `T* = ${{th.value}}`,
            fontSize: 10,
            color: "#fde68a",
            backgroundColor: "rgba(15,23,42,0.90)",
            padding: [2, 6],
            borderRadius: 3
          }}
        }});
      }}

      if (mlData.length) {{
        mlAttached[gi] = true;
        sObj.markLine = {{
          symbol: "none",
          silent: false,
          animation: false,
          tooltip: {{
            trigger: "item",
            formatter: (p) => {{
              const d = p && p.data ? p.data : {{}};
              if (d.xAxis != null) {{
                return `<b>${{d.name || "参考线"}}</b><br/>时间: ${{formatSlotTime(d.xAxis, spec, true)}}`;
              }}
              return `<b>${{d.name || "阈值线"}}</b>`;
            }}
          }},
          data: mlData
        }};
      }}
    }}
    return sObj;
  }});

  return {{
    backgroundColor: "#0b1120",
    title: titles,
    legend: {{
      top: 48,
      left: 14,
      right: 110,
      type: "scroll",
      textStyle: {{ fontSize: 11, color: "#cbd5e1" }}
    }},
    axisPointer: {{
      link: [{{ xAxisIndex: "all" }}],
      lineStyle: {{ color: "#38bdf8", width: 1, type: "dashed" }}
    }},
    tooltip: {{
      trigger: "axis",
      axisPointer: {{ type: "cross" }},
      backgroundColor: "rgba(15,23,42,0.95)",
      borderColor: "#334155",
      textStyle: {{ color: "#e2e8f0", fontSize: 11.5 }},
      formatter: (params) => {{
        const list = Array.isArray(params) ? params : [params];
        if (!list.length) return "";
        const xVal = Array.isArray(list[0].value) ? list[0].value[0] : list[0].axisValue;
        const lines = [`<div style="font-weight:600;margin-bottom:4px;color:#7dd3fc;">${{formatSlotTime(xVal, spec, true)}}</div>`];
        list.forEach(p => {{
          const yVal = Array.isArray(p.value) ? p.value[1] : p.value;
          if (yVal == null) return;
          lines.push(`${{p.marker}} ${{p.seriesName}}: <b>${{yVal}}</b>`);
        }});
        return lines.join("<br/>");
      }}
    }},
    toolbox: {{
      right: 16,
      top: 8,
      feature: {{
        brush: {{ type: ["lineX", "clear"], title: {{ lineX: "横向框选时间区间", clear: "清除框选" }} }},
        restore: {{ title: "重置缩放" }}
      }}
    }},
    brush: {{
      xAxisIndex: allXIdx,
      brushType: "lineX",
      brushMode: "single",
      throttleType: "debounce",
      throttleDelay: 200,
      brushStyle: {{ borderWidth: 1, color: "rgba(56,189,248,0.16)", borderColor: "#38bdf8" }}
    }},
    grid: panels.map((_, i) => ({{
      left: 82,
      right: 34,
      top: gridTops[i],
      height: eachH
    }})),
    xAxis: panels.map((_, i) => ({{
      type: "value",
      gridIndex: i,
      scale: spec.x_unit === "epoch_ms",
      min: xBounds ? xBounds[0] : undefined,
      max: xBounds ? xBounds[1] : undefined,
      name: i === nPanels - 1 ? spec.x_axis_name : "",
      nameLocation: "middle",
      nameGap: 26,
      nameTextStyle: {{ fontSize: 11, color: "#94a3b8" }},
      axisLine: {{ lineStyle: {{ color: "#334155" }} }},
      splitLine: {{ lineStyle: {{ color: "rgba(148,163,184,0.10)" }} }},
      axisLabel: {{
        formatter: v => formatSlotTime(v, spec, false),
        fontSize: 10,
        color: "#94a3b8",
        hideOverlap: true
      }}
    }})),
    yAxis: yAxes,
    dataZoom: [
      {{ type: "inside", xAxisIndex: allXIdx }},
      {{
        type: "slider",
        xAxisIndex: allXIdx,
        bottom: 10,
        height: 20,
        borderColor: "#334155",
        backgroundColor: "#111827",
        fillerColor: "rgba(56,189,248,0.18)",
        textStyle: {{ color: "#94a3b8", fontSize: 10 }},
        labelFormatter: v => formatSlotTime(v, spec, false)
      }}
    ],
    series: seriesOpts
  }};
}}

function formatUtcMs(ms, withMs) {{
  if (typeof ms !== "number" || !Number.isFinite(ms)) return String(ms ?? "");
  const d = new Date(Math.round(ms));
  const hms = `${{pad2(d.getUTCHours())}}:${{pad2(d.getUTCMinutes())}}:${{pad2(d.getUTCSeconds())}}`;
  return withMs ? `${{hms}}.${{pad3(d.getUTCMilliseconds())}}` : hms;
}}

function formatSfnSlotLabel(slotVal, spec, verbose) {{
  if (typeof slotVal !== "number" || !Number.isFinite(slotVal)) return String(slotVal ?? "");
  const sps = Math.max(1, Math.floor(((spec && spec.scs_khz) || 30) / 15));
  const spf = 10 * sps;
  const totalSlot = Math.floor(slotVal);
  const rawSfn = Math.floor(totalSlot / spf);
  const sfnMod = ((rawSfn % 1024) + 1024) % 1024;
  const cycleNo = Math.floor(rawSfn / 1024);
  const slotInFrame = ((totalSlot % spf) + spf) % spf;
  const subFrm = Math.floor(slotInFrame / sps);
  if (!verbose) {{
    return slotInFrame === 0 ? `SFN ${{sfnMod}}` : `SFN ${{sfnMod}}·S${{slotInFrame}}`;
  }}
  return `SFN ${{sfnMod}}, Subframe ${{subFrm}} / Slot ${{slotInFrame}}${{cycleNo > 0 ? `, Cycle #${{cycleNo}}` : ""}}`;
}}

function buildCustomEChartsOption(rawOpt, spec) {{
  const opt = JSON.parse(JSON.stringify(rawOpt));
  opt.backgroundColor = opt.backgroundColor || "#0b1120";
  const cbMeta = (spec.children_breakdown && spec.children_breakdown.meta) || spec.meta || {{}};
  const xColLow = String(cbMeta.x_col || "").trim().toLowerCase();
  const xAxes = Array.isArray(opt.xAxis) ? opt.xAxis : (opt.xAxis ? [opt.xAxis] : []);
  const hasTimeX = xAxes.some(ax => ax && ax.type === "time") || spec.x_unit === "epoch_ms" || xColLow === "ts_epoch_ms";
  const hasRadioSlotX = !hasTimeX && xColLow === "radio_slot" && xAxes.some(ax => ax && ax.type === "value");
  const hasSlotDim = Boolean(cbMeta.has_slot_dim);
  const hasSymDim = Boolean(cbMeta.has_sym_dim);

  if (opt.legend && opt.legend.show !== false && opt.legend.itemGap == null) {{
    opt.legend.itemGap = 16;
  }}

  const grids = Array.isArray(opt.grid) ? opt.grid : (opt.grid ? [opt.grid] : []);
  const hasNumericX = hasTimeX || hasRadioSlotX || xAxes.some(ax => ax && ax.type === "value");
  if (hasNumericX) {{
    grids.forEach(g => {{
      if (g && (g.right == null || (typeof g.right === "number" && g.right < 48))) {{
        g.right = 48;
      }}
    }});
  }}

  if (hasTimeX) {{
    opt.useUTC = true;
    let xSpanMs = (typeof cbMeta.x_span_ms === "number" && Number.isFinite(cbMeta.x_span_ms)) ? cbMeta.x_span_ms : null;
    if (xSpanMs == null) {{
      let lo = null, hi = null;
      (opt.series || []).forEach(s => {{
        (s.data || []).forEach(pt => {{
          const xv = Array.isArray(pt) ? pt[0] : (pt && Array.isArray(pt.value) ? pt.value[0] : null);
          if (typeof xv === "number" && Number.isFinite(xv)) {{
            lo = lo == null ? xv : Math.min(lo, xv);
            hi = hi == null ? xv : Math.max(hi, xv);
          }}
        }});
      }});
      if (lo != null && hi != null) xSpanMs = Math.max(0, hi - lo);
    }}
    const shortWin = xSpanMs != null && xSpanMs < 5000;
    xAxes.forEach(ax => {{
      if (ax && ax.type === "time") {{
        ax.axisLabel = ax.axisLabel || {{}};
        ax.axisLabel.hideOverlap = true;
        if (!ax.axisLabel.formatter) {{
          ax.axisLabel.formatter = shortWin ? "{{HH}}:{{mm}}:{{ss}}.{{SSS}}" : "{{HH}}:{{mm}}:{{ss}}";
        }}
      }}
    }});
    if (Array.isArray(opt.dataZoom)) {{
      opt.dataZoom.forEach(dz => {{
        if (dz && dz.type === "slider") {{
          dz.labelFormatter = (v) => formatUtcMs(v, shortWin);
        }}
      }});
    }}
    opt.tooltip = opt.tooltip || {{ trigger: "item", backgroundColor: "rgba(15,23,42,0.95)", borderColor: "#334155", textStyle: {{ color: "#e2e8f0", fontSize: 12 }} }};
    opt.tooltip.formatter = (params) => {{
      const list = Array.isArray(params) ? params : [params];
      if (!list.length) return "";
      const first = list[0] || {{}};
      const fVal = Array.isArray(first.value) ? first.value : [first.axisValue ?? first.value];
      const xNum = Number(fVal[0]);
      const timeStr = Number.isFinite(xNum) ? formatUtcMs(xNum, true) : String(fVal[0] ?? "");
      let sfnSuffix = "";
      if (hasSlotDim && fVal.length >= 3 && typeof fVal[2] === "number" && Number.isFinite(fVal[2])) {{
        sfnSuffix = ` (${{formatSfnSlotLabel(fVal[2], spec, true)}}`;
        if (hasSymDim && fVal.length >= 4 && typeof fVal[3] === "number" && Number.isFinite(fVal[3])) {{
          sfnSuffix += `, sym ${{Math.round(fVal[3])}}`;
        }}
        sfnSuffix += ")";
      }}
      const header = `<div style="font-weight:600;margin-bottom:4px;color:#7dd3fc;">时间: ${{timeStr}}${{sfnSuffix}}</div>`;
      const lines = list.map(p => {{
        const v = Array.isArray(p.value) ? p.value : [p.axisValue, p.value];
        const yv = v.length >= 2 ? v[1] : p.value;
        if (yv == null) return "";
        let extra = "";
        if (list.length > 1 && hasSlotDim && v.length >= 3 && typeof v[2] === "number" && Number.isFinite(v[2]) && v[2] !== fVal[2]) {{
          extra = ` <span style="opacity:0.75">(${{formatSfnSlotLabel(v[2], spec, false)}})</span>`;
        }}
        return `${{p.marker || ""}}${{p.seriesName || ""}}: <b>${{yv}}</b>${{extra}}`;
      }}).filter(Boolean);
      return header + lines.join("<br/>");
    }};
  }} else if (hasRadioSlotX) {{
    xAxes.forEach(ax => {{
      if (ax && ax.type === "value") {{
        ax.scale = true;
        ax.axisLabel = ax.axisLabel || {{}};
        ax.axisLabel.hideOverlap = true;
        ax.axisLabel.formatter = (v) => formatSfnSlotLabel(v, spec, false);
      }}
    }});
    if (Array.isArray(opt.dataZoom)) {{
      opt.dataZoom.forEach(dz => {{
        if (dz && dz.type === "slider") {{
          dz.labelFormatter = (v) => formatSfnSlotLabel(v, spec, false);
        }}
      }});
    }}
    opt.tooltip = opt.tooltip || {{ trigger: "item", backgroundColor: "rgba(15,23,42,0.95)", borderColor: "#334155", textStyle: {{ color: "#e2e8f0", fontSize: 12 }} }};
    opt.tooltip.formatter = (params) => {{
      const list = Array.isArray(params) ? params : [params];
      if (!list.length) return "";
      const first = list[0] || {{}};
      const fVal = Array.isArray(first.value) ? first.value : [first.axisValue ?? first.value];
      const xNum = Number(fVal[0]);
      const slotStr = Number.isFinite(xNum) ? `${{formatSfnSlotLabel(xNum, spec, true)}} (radio_slot ${{Math.floor(xNum)}})` : String(fVal[0] ?? "");
      const header = `<div style="font-weight:600;margin-bottom:4px;color:#7dd3fc;">空口时刻: ${{slotStr}}</div>`;
      const lines = list.map(p => {{
        const v = Array.isArray(p.value) ? p.value : [p.axisValue, p.value];
        const yv = v.length >= 2 ? v[1] : p.value;
        if (yv == null) return "";
        return `${{p.marker || ""}}${{p.seriesName || ""}}: <b>${{yv}}</b>`;
      }}).filter(Boolean);
      return header + lines.join("<br/>");
    }};
  }}
  return opt;
}}

function buildEChartsOption(spec, containerEl) {{
  const cbTop = spec.children_breakdown || {{}};
  const customOption = (spec.echarts_option && typeof spec.echarts_option === "object")
    ? spec.echarts_option
    : ((cbTop.mode === "custom_echarts" && cbTop.echarts_option && typeof cbTop.echarts_option === "object") ? cbTop.echarts_option : null);
  if (customOption) {{
    return buildCustomEChartsOption(customOption, spec);
  }}
  if (cbTop.mode === "causal_coupling") {{
    return buildCausalCouplingOption(spec, containerEl);
  }}
  const cells = (spec.facet_cells && spec.facet_cells.length) ? spec.facet_cells : ["default_cell"];
  const nCells = cells.length;
  let option = {{
    backgroundColor: "#0b1120",
    title: {{
      text: spec.title || "",
      subtext: spec.subtitle || "",
      left: 14, top: 6,
      textStyle: {{ fontSize: 13, color: "#e2e8f0" }},
      subtextStyle: {{ fontSize: 11, color: "#94a3b8" }}
    }},
    tooltip: {{ trigger: "item" }},
    legend: {{ top: 48, type: "scroll", itemGap: 16, textStyle: {{ fontSize: 11 }} }}
  }};

  const topStartPct = 15, bottomReservePct = 11, gapPct = nCells > 1 ? 7 : 0;
  const availPct = 100 - topStartPct - bottomReservePct;
  const eachH = Math.max(18, Math.floor((availPct - gapPct * (nCells - 1)) / nCells));

  if (spec.chart_type === "scatter") {{
    const xBounds = spec.shared_x_frame_bounds || null;
    const allXIdx = cells.map((_, i) => i);
    const hasFlagOverlay = (spec.series || []).some(s => s.channel_role === "flag_overlay");
    option.axisPointer = {{ link: [{{ xAxisIndex: "all" }}] }};
    option.toolbox = {{
      right: 16, top: 8,
      feature: {{
        brush: {{ type: ["lineX", "clear"], title: {{ lineX: "横向框选时间区间", clear: "清除框选" }} }},
        restore: {{ title: "重置缩放" }}
      }}
    }};
    option.brush = {{
      xAxisIndex: allXIdx,
      brushType: "lineX",
      brushMode: "single",
      throttleType: "debounce",
      throttleDelay: 200,
      brushStyle: {{ borderWidth: 1, color: "rgba(56,189,248,0.18)", borderColor: "#38bdf8" }}
    }};
    option.tooltip = {{
      trigger: "item",
      formatter: (p) => {{
        const val = Array.isArray(p.value) ? p.value : [p.value];
        const tStr = formatSlotTime(val[0], spec, true);
        if (p.seriesName.includes("哨兵")) {{
          const rawSent = val.length >= 3 ? val[2] : val[1];
          return `${{p.seriesName}}<br/>时间: ${{tStr}}<br/>列级哨兵原始值: <b>${{rawSent}}</b>`;
        }}
        return `${{p.seriesName}}<br/>时间: ${{tStr}}<br/>数值: <b>${{val[1]}}</b>`;
      }}
    }};
    option.grid = cells.map((_, i) => ({{
      left: 78, right: hasFlagOverlay ? 64 : 48,
      top: `${{topStartPct + i * (eachH + gapPct)}}%`,
      height: `${{eachH}}%`
    }}));
    option.xAxis = cells.map((_, i) => ({{
      type: "value",
      gridIndex: i,
      scale: spec.x_unit === "epoch_ms",
      min: xBounds ? xBounds[0] : undefined,
      max: xBounds ? xBounds[1] : undefined,
      name: i === nCells - 1 ? spec.x_axis_name : "",
      nameLocation: "middle",
      nameGap: 26,
      axisLabel: {{ formatter: v => formatSlotTime(v, spec, false), fontSize: 10, hideOverlap: true }}
    }}));
    const yAxesOpt = cells.map((ck, i) => {{
      const ys = (spec.y_axes && spec.y_axes[i]) || {{}};
      const hasMin = typeof ys.min === "number" && Number.isFinite(ys.min);
      const hasMax = typeof ys.max === "number" && Number.isFinite(ys.max);
      const obj = {{
        type: "value",
        gridIndex: i,
        scale: !(hasMin && hasMax),
        name: ys.name || `小区 ${{ck}}`,
        nameTextStyle: {{ fontSize: 11, color: "#38bdf8" }}
      }};
      if (hasMin) obj.min = ys.min;
      if (hasMax) obj.max = ys.max;
      if (isIntegerAxisSpec(ys, spec.title || ck)) obj.minInterval = 1;
      return obj;
    }});
    if (hasFlagOverlay) {{
      cells.forEach((_, i) => {{
        yAxesOpt.push({{
          type: "value",
          gridIndex: i,
          position: "right",
          min: 0,
          max: 1.25,
          interval: 1,
          splitLine: {{ show: false }},
          name: "标志位",
          nameTextStyle: {{ fontSize: 10, color: "#a78bfa" }},
          axisLabel: {{ fontSize: 9, color: "#a78bfa", formatter: v => (v === 0 || v === 1 ? String(v) : "") }}
        }});
      }});
    }}
    option.yAxis = yAxesOpt;
    option.dataZoom = [
      {{ type: "inside", xAxisIndex: allXIdx }},
      {{ type: "slider", xAxisIndex: allXIdx, bottom: 8, height: 18, labelFormatter: v => formatSlotTime(v, spec, false) }}
    ];

    // 计算每小区正常值 Y 轴上限，将哨兵点独立置顶显示而不压扁主图量程
    const cellYMax = {{}};
    const cellYMin = {{}};
    let scXMin = xBounds ? xBounds[0] : null;
    let scXMax = xBounds ? xBounds[1] : null;
    spec.series.forEach(s => {{
      if (s.channel_role === "sentinel_top" || s.channel_role === "flag_overlay") return;
      const gi = s.grid_index || 0;
      (s.data || []).forEach(pt => {{
        const x = pt[0], y = pt[1];
        if (typeof x === "number" && Number.isFinite(x)) {{
          if (!xBounds) {{
            scXMin = scXMin == null ? x : Math.min(scXMin, x);
            scXMax = scXMax == null ? x : Math.max(scXMax, x);
          }}
        }}
        if (typeof y === "number" && Number.isFinite(y)) {{
          cellYMax[gi] = cellYMax[gi] == null ? y : Math.max(cellYMax[gi], y);
          cellYMin[gi] = cellYMin[gi] == null ? y : Math.min(cellYMin[gi], y);
        }}
      }});
    }});
    if (spec.x_unit === "epoch_ms" && scXMin != null && scXMax != null) {{
      spec._xSpanMs = Math.max(0, scXMax - scXMin);
    }}

    const mlAttached = {{}};
    option.series = spec.series.map((s) => {{
      const gi = s.grid_index || 0;
      const isSent = s.channel_role === "sentinel_top";
      const isLine = s.channel_role === "line_metric";
      const isFlag = s.channel_role === "flag_overlay";
      let data = s.data || [];
      if (isSent) {{
        const hi = cellYMax[gi] != null ? cellYMax[gi] : 1;
        const lo = cellYMin[gi] != null ? cellYMin[gi] : 0;
        const yTop = hi + Math.max(1, (hi - lo) * 0.15);
        data = data.map(p => [p[0], Number(yTop.toFixed(3)), p[2]]);
      }}
      const sObj = isFlag ? {{
        name: s.name,
        type: "line",
        step: "end",
        connectNulls: false,
        xAxisIndex: gi,
        yAxisIndex: nCells + gi,
        showSymbol: false,
        lineStyle: {{ width: 1.4, type: "dotted", color: "#a78bfa" }},
        itemStyle: {{ color: "#a78bfa" }},
        areaStyle: {{ color: "rgba(167,139,250,0.08)" }},
        data: data
      }} : (isLine ? {{
        name: s.name,
        type: "line",
        connectNulls: false,
        xAxisIndex: gi,
        yAxisIndex: gi,
        showSymbol: data.length <= 60,
        symbolSize: 5,
        lineStyle: {{ width: 1.8 }},
        data: data
      }} : {{
        name: s.name,
        type: "scatter",
        xAxisIndex: gi,
        yAxisIndex: gi,
        large: s.large,
        symbol: s.symbol === "path_cross" ? "path://M-4,-4 L4,4 M4,-4 L-4,4" : s.symbol,
        symbolSize: s.channel_role === "normal" ? (data.length > 800 ? 4 : (data.length <= 500 ? 7 : 6)) : 10,
        itemStyle: isSent ? {{ color: "#f43f5e" }} : (s.channel_role === "extreme" ? {{ color: "#f59e0b" }} : (data.length <= 500 ? {{ opacity: 0.92 }} : undefined)),
        data: data
      }});
      if (!isSent && !isFlag && !mlAttached[gi] && spec.mark_lines && spec.mark_lines.length) {{
        const gridMls = spec.mark_lines.filter(ml => (ml.grid_index || 0) === gi);
        if (gridMls.length) {{
          mlAttached[gi] = true;
          const visibleIdx = selectVisibleMarkLineIndices(
            gridMls.map(ml => ({{ x: ml.x_slot, priority: ml.kind === "changepoint" }})),
            scXMin, scXMax, 3, 0.08
          );
          const hasXSpan = typeof scXMin === "number" && typeof scXMax === "number" && Number.isFinite(scXMin) && Number.isFinite(scXMax) && scXMax > scXMin;
          const midX = hasXSpan ? (scXMin + scXMax) / 2 : null;
          sObj.markLine = {{
            symbol: "none",
            silent: false,
            lineStyle: {{ type: "dashed", color: "#fbbf24", width: 1.2 }},
            tooltip: {{
              trigger: "item",
              formatter: (p) => {{
                const d = p && p.data ? p.data : {{}};
                return `<b>${{d.name || "参考线"}}</b><br/>时间: ${{formatSlotTime(d.xAxis, spec, true)}}`;
              }}
            }},
            data: gridMls.map((ml, mIdx) => {{
              const isCp = ml.kind === "changepoint";
              const xNum = (typeof ml.x_slot === "number" && Number.isFinite(ml.x_slot)) ? ml.x_slot : null;
              const isNearLeft = Boolean(hasXSpan && xNum != null && xNum < scXMin + 0.25 * (scXMax - scXMin));
              const isLeftHalf = (midX != null && xNum != null) ? (xNum < midX) : true;
              const lblPos = isNearLeft
                ? (mIdx % 2 === 0 ? "insideMiddleTop" : "insideStartTop")
                : (mIdx % 2 === 0 ? "insideEndTop" : "insideEndBottom");
              const cpLabel = {{
                show: visibleIdx.has(mIdx),
                rotate: 0,
                position: lblPos,
                distance: isNearLeft ? [10, 12] : (isCp ? [8, 18] : [6, 4]),
                formatter: String(ml.label || "").replace(/^突变\\s*/, ""),
                fontSize: 9.5,
                color: "#fbbf24",
                backgroundColor: "rgba(15,23,42,0.88)",
                padding: [2, 5],
                borderRadius: 3
              }};
              if (isCp || isNearLeft) {{
                cpLabel.align = isNearLeft ? "left" : (isLeftHalf ? "left" : "right");
              }}
              return {{
                xAxis: ml.x_slot,
                name: ml.label,
                label: cpLabel
              }};
            }})
          }};
        }}
      }}
      return sObj;
    }});
  }} else if (spec.chart_type === "cdf") {{
    option.grid = cells.map((_, i) => ({{
      left: 72, right: 24,
      top: `${{topStartPct + i * (eachH + gapPct)}}%`,
      height: `${{eachH}}%`
    }}));
    option.xAxis = cells.map((_, i) => ({{
      type: "value",
      gridIndex: i,
      name: i === nCells - 1 ? spec.x_axis_name : ""
    }}));
    option.yAxis = cells.map((ck, i) => ({{
      type: "value",
      gridIndex: i,
      min: 0, max: 1,
      name: spec.y_axes[i]?.name || `CDF (${{ck}})`
    }}));
    option.series = spec.series.map(s => ({{
      name: s.name,
      type: "line",
      xAxisIndex: s.grid_index || 0,
      yAxisIndex: s.grid_index || 0,
      showSymbol: false,
      data: s.data
    }}));
  }} else if (spec.chart_type === "heatmap") {{
    const cb = spec.children_breakdown || {{}};
    const metricUnit = cb.metric_unit || "";
    const unitSuffix = metricUnit ? ` ${{metricUnit}}` : "";
    const aggFunc = cb.agg_func || "p50";
    const hmContainerH = Math.max(420, (containerEl && containerEl.clientHeight) ? containerEl.clientHeight : 480);
    const hmTop = 84;
    const hmBottom = 72;
    const hmGap = nCells > 1 ? 48 : 0;
    const hmUsable = Math.max(140 * nCells, hmContainerH - hmTop - hmBottom - hmGap * (nCells - 1));
    const hmEachH = Math.max(132, Math.floor(hmUsable / nCells));

    if (cb.mode === "slot_sym_ktc_heatmap") {{
      const xBins = cb.x_bins || [];
      const xLabels = xBins.map(b => b.key);
      const rbBuckets = cb.rb_buckets || [];
      const ktcValues = cb.ktc_values || [];
      const hasKtc = Boolean(cb.has_ktc && ktcValues.length > 0);
      const multiKtcAll = hasKtc && ktcValues.length > 1 && ACTIVE_HM_KTC === "all";
      const ktcCol = cb.ktc_col || "Ktc";
      const yLabels = [];
      const yKeyMap = new Map();
      if (multiKtcAll) {{
        rbBuckets.forEach(rb => {{
          ktcValues.forEach(kt => {{
            const k = `${{rb}}|${{kt}}`;
            yKeyMap.set(k, yLabels.length);
            yLabels.push(`RB ${{rb}}·C${{kt}}`);
          }});
        }});
      }} else {{
        rbBuckets.forEach((rb, idx) => {{
          yKeyMap.set(String(rb), idx);
          yLabels.push(`RB ${{rb}}`);
        }});
      }}

      const cellsData = cb.cells || {{}};
      const cellVals = [];
      const hmSeries = cells.map((ck, ci) => {{
        const rawPts = cellsData[ck] || [];
        const mapped = [];
        rawPts.forEach(pt => {{
          const [xIdx, rbIdx, val, cnt, slot, sym, ktc] = pt;
          if (hasKtc && ACTIVE_HM_KTC !== "all" && String(ktc) !== String(ACTIVE_HM_KTC)) return;
          const rbStart = rbBuckets[rbIdx] != null ? rbBuckets[rbIdx] : rbIdx;
          const yIdx = multiKtcAll ? yKeyMap.get(`${{rbStart}}|${{ktc}}`) : yKeyMap.get(String(rbStart));
          if (yIdx == null) return;
          mapped.push([xIdx, yIdx, val, cnt, slot, sym, ktc, rbStart, ck]);
          if (typeof val === "number" && Number.isFinite(val)) cellVals.push(val);
        }});
        return {{
          name: `小区 ${{ck}} · ${{cb.metric || ""}} (${{aggFunc}})`,
          type: "heatmap",
          xAxisIndex: ci,
          yAxisIndex: ci,
          data: mapped,
          emphasis: {{ itemStyle: {{ borderColor: "#e2e8f0", borderWidth: 1 }} }}
        }};
      }});
      const fLbl = cb.facet_label || "小区";
      const vMin = cellVals.length ? Math.min(...cellVals) : (spec.visual_map_bounds ? spec.visual_map_bounds[0] : -125);
      const vMax = cellVals.length ? Math.max(...cellVals) : (spec.visual_map_bounds ? spec.visual_map_bounds[1] : -90);
      option.legend = {{ show: false }};
      option.tooltip = {{
        trigger: "item",
        backgroundColor: "rgba(15,23,42,0.95)",
        borderColor: "#334155",
        textStyle: {{ color: "#e2e8f0", fontSize: 12 }},
        formatter: (p) => {{
          const d = Array.isArray(p.value) ? p.value : [];
          const [, , val, cnt, slot, sym, ktc, rbStart, ck] = d;
          const lines = [
            `<b>${{fLbl}} ${{ck ?? ""}}</b>`,
            `帧内 Slot: <b>Slot ${{slot ?? "—"}}</b>`
          ];
          if (cb.has_sym) lines.push(`symIdx: <b>sym ${{sym ?? "—"}}</b>`);
          if (hasKtc) lines.push(`梳齿 ${{ktcCol}}: <b>${{ktc ?? "—"}}</b>`);
          lines.push(`RB 段: <b>RB ${{rbStart ?? "—"}}~${{(rbStart ?? 0) + 15}}</b>`);
          lines.push(`聚合值 (${{aggFunc}}): <b>${{val}}${{unitSuffix}}</b>`);
          lines.push(`样本数: <b>${{cnt ?? "—"}} 条</b>`);
          return lines.join("<br/>");
        }}
      }};
      option.grid = cells.map((_, i) => ({{
        left: multiKtcAll ? 96 : 78,
        right: 92,
        top: hmTop + i * (hmEachH + hmGap),
        height: hmEachH
      }}));
      option.xAxis = cells.map((_, i) => ({{
        type: "category",
        gridIndex: i,
        data: xLabels,
        name: i === nCells - 1 ? (spec.x_axis_name || "帧内 Slot · symIdx") : "",
        nameLocation: "middle",
        nameGap: xLabels.length > 10 ? 44 : 28,
        nameTextStyle: {{ fontSize: 11, color: "#94a3b8" }},
        axisLabel: {{ color: "#94a3b8", fontSize: 10, rotate: xLabels.length > 10 ? 32 : 0, hideOverlap: true }}
      }}));
      option.yAxis = cells.map((ck, i) => ({{
        type: "category",
        gridIndex: i,
        data: yLabels,
        name: multiKtcAll
          ? `RB×Ktc (${{fLbl === "AMBR" ? "AMBR " + ck : ck}})`
          : (hasKtc && ACTIVE_HM_KTC !== "all" ? `RB · Ktc=${{ACTIVE_HM_KTC}} (${{fLbl === "AMBR" ? "AMBR " + ck : ck}})` : `RB (${{fLbl === "AMBR" ? "AMBR " + ck : ck}})`),
        nameTextStyle: {{ fontSize: 11, color: "#38bdf8", align: "left" }},
        axisLabel: {{ color: "#94a3b8", fontSize: 10 }}
      }}));
      option.visualMap = {{
        dimension: 2,
        min: vMin,
        max: vMax === vMin ? vMin + 1 : vMax,
        calculable: true,
        orient: "vertical",
        right: 12,
        top: "center",
        itemHeight: Math.min(220, Math.max(110, Math.floor(hmContainerH * 0.45))),
        inRange: {{
          color: ["#1e3a8a", "#0284c7", "#10b981", "#eab308", "#f97316", "#ef4444"]
        }},
        formatter: (v) => `${{Number(v).toFixed(1)}}${{unitSuffix}}`,
        textStyle: {{ color: "#94a3b8", fontSize: 10 }}
      }};
      option.series = hmSeries;
    }} else {{
      const allPts = spec.series.flatMap(s => s.data || []);
      const xs = [...new Set(allPts.map(p => p[0]))].sort((a, b) => a - b);
      const ys = [...new Set(allPts.map(p => p[1]))].sort((a, b) => a - b);
      const isSym = spec.drill_level === "sym_rb";
      const xLabels = xs.map(x => isSym ? `sym ${{x}}` : formatSlotTime(x * 1000, spec, false));
      const yLabels = ys.map(y => `RB ${{y}}`);
      option.legend = {{ show: false }};
      option.tooltip = {{
        trigger: "item",
        backgroundColor: "rgba(15,23,42,0.95)",
        borderColor: "#334155",
        textStyle: {{ color: "#e2e8f0", fontSize: 12 }},
        formatter: (p) => {{
          const d = Array.isArray(p.value) ? p.value : [];
          const xLbl = xLabels[d[0]] ?? d[0];
          const rbStart = ys[d[1]] ?? d[1];
          const cntStr = d[3] != null ? `<br/>样本数: <b>${{d[3]}} 条</b>` : "";
          return `<b>${{p.seriesName}}</b><br/>${{isSym ? "symIdx" : "时间窗"}}: <b>${{xLbl}}</b><br/>RB 段: <b>RB ${{rbStart}}~${{Number(rbStart) + 15}}</b><br/>聚合值 (${{aggFunc}}): <b>${{d[2]}}${{unitSuffix}}</b>${{cntStr}}`;
        }}
      }};
      option.grid = cells.map((_, i) => ({{
        left: 78, right: 92,
        top: hmTop + i * (hmEachH + hmGap),
        height: hmEachH
      }}));
      option.xAxis = cells.map((_, i) => ({{
        type: "category",
        gridIndex: i,
        data: xLabels,
        name: i === nCells - 1 ? spec.x_axis_name : "",
        nameLocation: "middle",
        nameGap: 30,
        axisLabel: {{ color: "#94a3b8", fontSize: 10, hideOverlap: true }}
      }}));
      option.yAxis = cells.map((ck, i) => ({{
        type: "category",
        gridIndex: i,
        data: yLabels,
        name: spec.y_axes[i]?.name || `RB (${{ck}})`,
        nameTextStyle: {{ fontSize: 11, color: "#38bdf8", align: "left" }},
        axisLabel: {{ color: "#94a3b8", fontSize: 10 }}
      }}));
      option.visualMap = {{
        min: spec.visual_map_bounds ? spec.visual_map_bounds[0] : -125,
        max: spec.visual_map_bounds ? spec.visual_map_bounds[1] : -90,
        calculable: true, orient: "vertical", right: 12, top: "center",
        formatter: (v) => `${{Number(v).toFixed(1)}}${{unitSuffix}}`,
        textStyle: {{ color: "#94a3b8", fontSize: 10 }}
      }};
      option.series = spec.series.map(s => ({{
        name: s.name,
        type: "heatmap",
        xAxisIndex: s.grid_index || 0,
        yAxisIndex: s.grid_index || 0,
        data: (s.data || []).map(p => [xs.indexOf(p[0]), ys.indexOf(p[1]), p[2], p[3]])
      }}));
    }}
  }} else if (spec.chart_type === "pie") {{
    const cats = spec.series[0]?.data || [];
    option.tooltip = {{ trigger: "item", formatter: "{{b}}: {{c}} ({{d}}%)" }};
    option.series = [{{
      type: "pie",
      radius: ["40%", "66%"],
      center: ["50%", "55%"],
      label: {{ show: true, formatter: "{{b}}\\n{{c}} ({{d}}%)" }},
      data: cats.map(c => ({{ name: c.name || c.key, value: c.value ?? c.count }}))
    }}];
  }} else if (spec.children_breakdown && spec.children_breakdown.mode === "joint_group_compare") {{
    const cb = spec.children_breakdown;
    const la = cb.label_a || "Arm A";
    const lb = cb.label_b || "Arm B";
    const deltaItems = cb.delta_items || [];
    const ratioItems = cb.ratio_items || [];
    const perfItems = cb.perf_items || [];
    const colA = "#64748b";
    const colB = "#38bdf8";
    option.tooltip = {{
      trigger: "axis",
      axisPointer: {{ type: "shadow" }},
      formatter: (params) => {{
        const arr = Array.isArray(params) ? params : [params];
        if (!arr.length) return "";
        const p0 = arr[0];
        if (p0.seriesIndex === 0) {{
          const it = deltaItems[p0.dataIndex] || {{}};
          const relStr = it.rel_pct != null ? ` (${{it.rel_pct >= 0 ? "+" : ""}}${{it.rel_pct}}%)` : "";
          const u = it.unit ? ` ${{it.unit}}` : "";
          return `<b>${{it.full_label || p0.name}}</b><br/>${{la}}: <b>${{it.a}}${{u}}</b><br/>${{lb}}: <b>${{it.b}}${{u}}</b><br/>变化 Δ: <b>${{it.delta >= 0 ? "+" : ""}}${{it.delta}}${{u}}${{relStr}}</b>`;
        }}
        return `<b>${{p0.name}}</b><br/>` + arr.map(p => `${{p.marker}}${{p.seriesName}}: <b>${{p.value ?? "—"}}</b>`).join("<br/>");
      }}
    }};
    option.legend = {{ top: 44, left: 16, data: [la, lb], textStyle: {{ fontSize: 11, color: "#94a3b8" }} }};
    option.grid = [
      {{ left: 56, right: 24, top: 82, height: "33%" }},
      {{ left: 56, right: "53%", top: "55%", bottom: 38 }},
      {{ left: "54%", right: 24, top: "55%", bottom: 38 }}
    ];
    option.xAxis = [
      {{ type: "category", gridIndex: 0, data: deltaItems.map(x => x.name), axisLabel: {{ fontSize: 10, rotate: deltaItems.length > 7 ? 20 : 0 }} }},
      {{ type: "category", gridIndex: 1, data: ratioItems.map(x => x.name), axisLabel: {{ fontSize: 10, rotate: 18 }} }},
      {{ type: "category", gridIndex: 2, data: perfItems.map(x => x.name), axisLabel: {{ fontSize: 10, rotate: 18 }} }}
    ];
    option.yAxis = [
      {{ type: "value", gridIndex: 0, name: "跨组变化 (% / pp / dB)", nameTextStyle: {{ fontSize: 11, color: "#38bdf8" }} }},
      {{ type: "value", gridIndex: 1, min: 0, max: 100, name: "比例对比 (%)", nameTextStyle: {{ fontSize: 11, color: "#38bdf8" }} }},
      {{ type: "value", gridIndex: 2, name: "调度与增益实测", nameTextStyle: {{ fontSize: 11, color: "#38bdf8" }} }}
    ];
    option.series = [
      {{
        name: `${{la}} → ${{lb}} 变化`,
        type: "bar",
        xAxisIndex: 0,
        yAxisIndex: 0,
        barMaxWidth: 28,
        data: deltaItems.map(x => ({{
          value: x.bar_val,
          bar_label: x.bar_label,
          itemStyle: {{ color: x.bar_val >= 0 ? "#22d3ee" : "#f43f5e", borderRadius: x.bar_val >= 0 ? [3, 3, 0, 0] : [0, 0, 3, 3] }}
        }})),
        label: {{ show: true, position: "top", fontSize: 10, color: "#e2e8f0", formatter: p => (p.data && p.data.bar_label) || String(p.value) }}
      }},
      {{ name: la, type: "bar", xAxisIndex: 1, yAxisIndex: 1, barMaxWidth: 18, itemStyle: {{ color: colA }}, data: ratioItems.map(x => x.a) }},
      {{ name: lb, type: "bar", xAxisIndex: 1, yAxisIndex: 1, barMaxWidth: 18, itemStyle: {{ color: colB }}, data: ratioItems.map(x => x.b) }},
      {{ name: la, type: "bar", xAxisIndex: 2, yAxisIndex: 2, barMaxWidth: 18, itemStyle: {{ color: colA }}, data: perfItems.map(x => x.a) }},
      {{ name: lb, type: "bar", xAxisIndex: 2, yAxisIndex: 2, barMaxWidth: 18, itemStyle: {{ color: colB }}, data: perfItems.map(x => x.b) }}
    ];
  }} else if (spec.children_breakdown && spec.children_breakdown.mode === "joint_ambr_activation") {{
    const cb = spec.children_breakdown;
    const items = cb.items || [];
    const armLabels = cb.arm_labels || ["当前数据集"];
    const flagName = cb.feature_flag_field || "codeUsrSpfFlag";
    const palette = ["#22d3ee", "#a78bfa", "#34d399", "#fbbf24"];
    const statusLabel = (st) => st === "no_srs_match" ? "无SRS匹配" : (st === "matched_flag_all_null" ? "标志位全空" : (st === "ambr_absent" ? "该组无AMBR" : "—"));
    option.tooltip = {{
      trigger: "axis",
      axisPointer: {{ type: "shadow" }},
      formatter: (params) => {{
        const arr = Array.isArray(params) ? params : [params];
        if (!arr.length) return "";
        const idx = arr[0].dataIndex;
        const it = items[idx];
        if (!it) return "";
        const lines = [`<b>AMBR=${{it.ambr}}</b>（${{flagName}} 非空有效口径）`];
        (it.arms || []).forEach((arm, ai) => {{
          const lbl = arm.dataset_label || armLabels[ai] || `组${{ai + 1}}`;
          if (arm.status === "matched_with_flag") {{
            const nlStr = arm.null_cnt > 0 ? `，NULL=${{arm.null_cnt}}条(${{arm.null_pct ?? 0}}%)，含空参考=${{arm.incl_null_pct ?? "—"}}%` : "，NULL=0条";
            lines.push(`${{lbl}}: <b>${{arm.non_null_pct}}%</b>（ON=${{arm.on_cnt}}/非空=${{arm.non_null_cnt}}${{nlStr}}）`);
          }} else {{
            lines.push(`${{lbl}}: <b style="color:#fbbf24;">${{statusLabel(arm.status)}}</b>（${{arm.unmatched_reason || "无有效样本"}}）`);
          }}
        }});
        return lines.join("<br/>");
      }}
    }};
    option.legend = {{ top: 48, left: 16, data: armLabels, textStyle: {{ fontSize: 11, color: "#94a3b8" }} }};
    option.grid = {{ left: 60, right: 24, top: 88, bottom: items.length > 8 ? 64 : 44 }};
    option.xAxis = {{
      type: "category",
      data: items.map(it => `AMBR ${{it.ambr}}`),
      axisLabel: {{ fontSize: 10.5, rotate: items.length > 8 ? 28 : 0 }}
    }};
    option.yAxis = {{
      type: "value",
      min: 0,
      max: 100,
      name: "非空有效生效比例 (%)",
      nameTextStyle: {{ fontSize: 11, color: "#38bdf8" }}
    }};
    option.series = armLabels.map((lbl, ai) => ({{
      name: lbl,
      type: "bar",
      barMaxWidth: armLabels.length > 1 ? 22 : 34,
      data: items.map(it => {{
        const arm = (it.arms || [])[ai] || {{}};
        const valid = arm.status === "matched_with_flag" && arm.non_null_pct != null;
        return {{
          value: valid ? arm.non_null_pct : 0,
          _valid: valid,
          _status: arm.status || "no_srs_match",
          _nullCnt: arm.null_cnt || 0,
          itemStyle: valid
            ? {{ color: palette[ai % palette.length], borderRadius: [3, 3, 0, 0] }}
            : {{ color: "rgba(251,191,36,0.22)", borderColor: "#f59e0b", borderWidth: 1, borderType: "dashed" }}
        }};
      }}),
      label: {{
        show: true,
        position: "top",
        fontSize: 10,
        color: "#e2e8f0",
        formatter: (p) => {{
          const d = p && p.data;
          if (!d) return "";
          if (!d._valid) return statusLabel(d._status);
          return `${{Number(d.value).toFixed(1)}}%`;
        }}
      }}
    }}));
  }} else {{
    const cats = spec.series[0]?.data || [];
    const maxLen = cats.reduce((m, c) => Math.max(m, String(c.name || c.key || "").length), 6);
    const leftPad = Math.min(220, Math.max(108, maxLen * 12));
    option.grid = {{ left: leftPad, right: 86, top: 72, bottom: 32 }};
    option.xAxis = {{ type: "value" }};
    option.yAxis = {{ type: "category", inverse: true, data: cats.map(c => c.name || c.key) }};
    option.series = [{{
      type: "bar",
      barMaxWidth: 26,
      data: cats.map(c => ({{ value: c.value ?? c.count, pct: c.pct }})),
      label: {{
        show: true,
        position: "right",
        formatter: p => (p && p.data && p.data.pct != null) ? `${{p.value}} (${{p.data.pct}}%)` : `${{p.value}}`
      }}
    }}];
  }}
  return option;
}}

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
  if (isCustomEcharts) {{
    traceEl.textContent = "支持离线 ECharts 5 悬停查看精确时间 / SFN 坐标与滚轮缩放";
  }} else if (SPEC.chart_type === "scatter") {{
    chart.dispatchAction({{ type: "takeGlobalCursor", key: "brush", brushOption: {{ brushType: "lineX", brushMode: "single" }} }});
    chart.on("brushEnd", (params) => {{
      const areas = params.areas || [];
      if (!areas.length || !areas[0].coordRange) return;
      const [a, b] = areas[0].coordRange;
      const s0 = Math.floor(Math.min(a, b)), s1 = Math.ceil(Math.max(a, b));
      traceEl.textContent = `已框选区间：${{formatSlotTime(s0, SPEC, false)}} ~ ${{formatSlotTime(s1, SPEC, false)}} (radio_slot ${{s0}} ~ ${{s1}})`;
    }});
    chart.on("click", (params) => {{
      const s = SPEC.series[params.seriesIndex];
      const ptr = s?.pointers?.[params.dataIndex];
      if (!ptr) return;
      traceEl.textContent = `溯源坐标：file=${{SPEC.file_map?.[ptr[1]] || ptr[1]}} ｜ record_id=${{ptr[0]}} ｜ file_row_id=${{ptr[2]}} ｜ 时间=${{formatSlotTime(ptr[3], SPEC, true)}} ｜ symIdx=${{ptr[4]}}`;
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
    html = _HTML_TEMPLATE.format(
        title=spec.title,
        artifact_id=spec.artifact_id,
        chart_type=spec.chart_type.value,
        drill_level=spec.drill_level.value,
        coverage_status=spec.coverage_status,
        body_height_css=body_height_css,
        chart_box_css=chart_box_css,
        spec_json=safe_json_dumps(spec.model_dump()),
    )
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(html, encoding="utf-8")
    return html
