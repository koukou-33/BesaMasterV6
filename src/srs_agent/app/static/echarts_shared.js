/* Shared ECharts 5 rendering engine for BesaMaster Workbench (index.html)
 * and standalone offline HTML export (chart_html.py).
 * Single source of truth: zero duplicate option/tooltip/axis/heatmap/SCS logic.
 */

function pad2(n) { return String(n).padStart(2, "0"); }
function pad3(n) { return String(n).padStart(3, "0"); }

function _sharedEscapeHtml(s) {
  return String(s ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

const INTEGER_AXIS_RE = /\b(schRank|schedRank|suRank|ueLayerNum|selLayerNum|bwpId|symIdx|ktcIdx|combIdx)\b/i;

function isIntegerAxisSpec(ys, fallbackName) {
  if (ys && ys.integer_axis) return true;
  const probe = `${(ys && ys.metric) || ""} ${(ys && ys.name) || ""} ${fallbackName || ""}`;
  return INTEGER_AXIS_RE.test(probe);
}

function selectVisibleMarkLineIndices(items, xMin, xMax, maxLabels, minSepRatio) {
  const limit = maxLabels || 3;
  const ratio = minSepRatio || 0.08;
  const chosen = new Set();
  if (!items || !items.length) return chosen;
  let lo = xMin, hi = xMax;
  if (!(typeof lo === "number" && typeof hi === "number" && Number.isFinite(lo) && Number.isFinite(hi) && hi > lo)) {
    const xs = items.map(it => Number(it.x)).filter(v => Number.isFinite(v));
    if (xs.length) {
      lo = Math.min(...xs);
      hi = Math.max(...xs);
    }
  }
  const span = (typeof lo === "number" && typeof hi === "number" && hi > lo) ? (hi - lo) : 1;
  const minSep = span * ratio;
  const ranked = items.map((it, idx) => ({
    idx,
    x: Number(it.x),
    prio: it.priority ? 0 : 1
  })).filter(it => Number.isFinite(it.x));
  ranked.sort((a, b) => (a.prio - b.prio) || (a.idx - b.idx));
  const pickedXs = [];
  for (const r of ranked) {
    if (chosen.size >= limit) break;
    if (pickedXs.every(px => Math.abs(r.x - px) >= minSep)) {
      chosen.add(r.idx);
      pickedXs.push(r.x);
    }
  }
  return chosen;
}

function formatSlotTime(slotVal, spec, verbose) {
  if (spec && spec.x_unit === "epoch_ms") {
    const d = new Date(Math.round(slotVal));
    const hms = `${pad2(d.getUTCHours())}:${pad2(d.getUTCMinutes())}:${pad2(d.getUTCSeconds())}`;
    const shortWin = spec._xSpanMs != null && spec._xSpanMs < 5000;
    return (verbose || shortWin) ? `${hms}.${pad3(d.getUTCMilliseconds())}` : hms;
  }
  const sps = Math.max(1, Math.floor(((spec && spec.scs_khz) || 30) / 15));
  const spf = 10 * sps;
  const slotMs = 1.0 / sps;
  const totalSlot = Math.floor(slotVal);
  const rawSfn = Math.floor(totalSlot / spf);
  const sfnMod = ((rawSfn % 1024) + 1024) % 1024;
  const cycleNo = Math.floor(rawSfn / 1024);
  const slotInFrame = ((totalSlot % spf) + spf) % spf;
  const subFrm = Math.floor(slotInFrame / sps);
  const sfnDetail = `SFN ${sfnMod}, Subframe ${subFrm} / Slot ${slotInFrame}${cycleNo > 0 ? `, Cycle #${cycleNo}` : ""}`;
  if (spec && spec.time_anchor_epoch_ms != null && spec.time_anchor_slot != null) {
    const ms = Math.round(spec.time_anchor_epoch_ms + (slotVal - spec.time_anchor_slot) * slotMs);
    const d = new Date(ms);
    const hms = `${pad2(d.getUTCHours())}:${pad2(d.getUTCMinutes())}:${pad2(d.getUTCSeconds())}.${pad3(d.getUTCMilliseconds())}`;
    return verbose ? `${hms} (${sfnDetail})` : hms;
  }
  const anchor = (spec && spec.time_anchor_slot != null)
    ? spec.time_anchor_slot
    : ((spec && spec.shared_x_frame_bounds) ? spec.shared_x_frame_bounds[0] : 0);
  const relSec = ((slotVal - anchor) * slotMs) / 1000.0;
  const label = `+${relSec.toFixed(3)}s`;
  return verbose ? `${label} (${sfnDetail})` : label;
}

function formatUtcMs(ms, withMs) {
  if (typeof ms !== "number" || !Number.isFinite(ms)) return String(ms ?? "");
  const d = new Date(Math.round(ms));
  const hms = `${pad2(d.getUTCHours())}:${pad2(d.getUTCMinutes())}:${pad2(d.getUTCSeconds())}`;
  return withMs ? `${hms}.${pad3(d.getUTCMilliseconds())}` : hms;
}

function formatSfnSlotLabel(slotVal, spec, verbose) {
  if (typeof slotVal !== "number" || !Number.isFinite(slotVal)) return String(slotVal ?? "");
  const sps = Math.max(1, Math.floor(((spec && spec.scs_khz) || 30) / 15));
  const spf = 10 * sps;
  const totalSlot = Math.floor(slotVal);
  const rawSfn = Math.floor(totalSlot / spf);
  const sfnMod = ((rawSfn % 1024) + 1024) % 1024;
  const cycleNo = Math.floor(rawSfn / 1024);
  const slotInFrame = ((totalSlot % spf) + spf) % spf;
  const subFrm = Math.floor(slotInFrame / sps);
  if (!verbose) {
    return slotInFrame === 0 ? `SFN ${sfnMod}` : `SFN ${sfnMod}·S${slotInFrame}`;
  }
  return `SFN ${sfnMod}, Subframe ${subFrm} / Slot ${slotInFrame}${cycleNo > 0 ? `, Cycle #${cycleNo}` : ""}`;
}

function getSeriesCsvTimeAndPtr(spec, seriesIndex, dataIndex) {
  const s = (spec && Array.isArray(spec.series) && typeof seriesIndex === "number")
    ? spec.series[seriesIndex]
    : null;
  if (!s || typeof dataIndex !== "number" || dataIndex < 0) {
    return { csvTime: null, ptr: null };
  }
  const csvTime = (Array.isArray(s.csv_times) && s.csv_times[dataIndex]) ? s.csv_times[dataIndex] : null;
  const rawPtr = (Array.isArray(s.pointers) && s.pointers[dataIndex]) ? s.pointers[dataIndex] : null;
  const ptr = (Array.isArray(rawPtr) && rawPtr.length >= 3 && (rawPtr[0] >= 0 || rawPtr[2] >= 0)) ? rawPtr : null;
  return { csvTime, ptr };
}

function formatCsvTimeSummary(csvTime) {
  if (!Array.isArray(csvTime) || !csvTime.length) return null;
  const [uwDate, uwTime, frmNum, subFrmNum, slotVal, slotCol, symVal, symCol] = csvTime;
  const wallParts = [];
  if (uwDate != null && String(uwDate).trim()) wallParts.push(String(uwDate).trim());
  if (uwTime != null && String(uwTime).trim()) wallParts.push(String(uwTime).trim());
  const wallPart = wallParts.join(" ");

  const airParts = [];
  if (frmNum != null) airParts.push(`frmNum=${frmNum}`);
  if (subFrmNum != null) airParts.push(`subFrmNum=${subFrmNum}`);
  if (slotVal != null) airParts.push(`${slotCol || "slotId"}=${slotVal}`);
  if (symVal != null) airParts.push(`${symCol || "ueSymPos"}=${symVal}`);
  const airPart = airParts.join(" · ");

  if (!wallPart && !airPart) return null;
  const fullText = [wallPart, airPart].filter(Boolean).join(" · ");
  return { wallPart, airPart, fullText };
}

function formatCsvTimeHeaderHtml(csvTime, hdrColor, esc) {
  const sum = formatCsvTimeSummary(csvTime);
  if (!sum) return "";
  const lines = [];
  if (sum.wallPart) {
    lines.push(`<div style="font-weight:600;color:${hdrColor};">CSV 时间: ${esc(sum.wallPart)}</div>`);
  }
  if (sum.airPart) {
    lines.push(`<div style="font-weight:600;margin-bottom:4px;color:${hdrColor};">${esc(sum.airPart)}</div>`);
  } else if (lines.length) {
    lines[0] = `<div style="font-weight:600;margin-bottom:4px;color:${hdrColor};">CSV 时间: ${esc(sum.wallPart)}</div>`;
  }
  return lines.join("");
}

function formatCsvTraceFooterHtml(ptr, spec, workbench, esc) {
  if (!Array.isArray(ptr) || ptr.length < 3 || (ptr[0] < 0 && ptr[2] < 0)) return "";
  const fileLabel = (spec && spec.file_map && spec.file_map[ptr[1]] != null) ? String(spec.file_map[ptr[1]]) : "";
  const rowText = ptr[2] >= 0 ? `原始行 #${ptr[2]}` : `record_id=${ptr[0]}`;
  const prefix = fileLabel ? `${fileLabel} · ` : "";
  const clickHint = (workbench && ptr[0] >= 0) ? " · 点击回查原始 CSV 行" : "";
  return `<div style="margin-top:4px;font-size:11px;opacity:0.78;">${esc(prefix + rowText + clickHint)}</div>`;
}

function _resolveTheme(opts) {
  const light = Boolean(opts && opts.light);
  const workbench = Boolean(opts && opts.workbench);
  if (workbench) {
    return {
      light,
      workbench: true,
      bgChart: light ? "#f6f8fa" : "#09101a",
      titleColor: light ? "#142030" : "#e8eff7",
      subColor: light ? "#4a5c72" : "#8fa3ba",
      axisAccent: light ? "#07759f" : "#1ac5e8",
      gridLine: light ? "rgba(20,32,48,0.09)" : "rgba(180,205,230,0.09)",
      sliderBg: light ? "#e8eef4" : "#111c2b",
      sliderBorder: light ? "#cbd5e1" : "#24354c",
      sliderFill: light ? "rgba(7,117,159,0.16)" : "rgba(26,197,232,0.18)",
      tooltipBg: light ? "#ffffff" : "#111c2c",
      tooltipBorder: light ? "#cbd5e1" : "#283c56",
      customTooltipBg: light ? "#ffffff" : "rgba(15,23,42,0.95)",
      customTooltipBorder: light ? "#cbd5e1" : "#334155",
      hdrColor: light ? "#07759f" : "#7dd3fc"
    };
  }
  return {
    light: false,
    workbench: false,
    bgChart: "#0b1120",
    titleColor: "#e2e8f0",
    subColor: "#94a3b8",
    axisAccent: "#38bdf8",
    gridLine: "rgba(148,163,184,0.12)",
    sliderBg: "#111827",
    sliderBorder: "#334155",
    sliderFill: "rgba(56,189,248,0.18)",
    tooltipBg: "rgba(15,23,42,0.95)",
    tooltipBorder: "#334155",
    customTooltipBg: "rgba(15,23,42,0.95)",
    customTooltipBorder: "#334155",
    hdrColor: "#7dd3fc"
  };
}

function buildCausalCouplingOption(spec, containerEl, opts) {
  const esc = (opts && typeof opts.escapeHtml === "function") ? opts.escapeHtml : _sharedEscapeHtml;
  const cb = spec.children_breakdown || {};
  const panels = (cb.panels && cb.panels.length)
    ? cb.panels
    : (spec.facet_cells || ["primary"]).map((lbl, i) => ({
        grid_index: i,
        metric: spec.y_axes?.[i]?.metric || lbl,
        panel_title: spec.y_axes?.[i]?.panel_title || lbl,
        is_primary: i === 0,
        threshold: spec.y_axes?.[i]?.threshold || null
      }));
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

  const titles = [{
    text: spec.title || "",
    subtext: spec.subtitle || "",
    left: 14,
    top: 6,
    textStyle: { fontSize: 13.5, fontWeight: 600, color: "#e2e8f0" },
    subtextStyle: { fontSize: 11, color: "#94a3b8" }
  }];

  panels.forEach((p, i) => {
    titles.push({
      text: p.panel_title || p.metric || `Panel ${i + 1}`,
      left: 82,
      top: gridTops[i] - 24,
      textStyle: {
        fontSize: 11.5,
        fontWeight: 600,
        color: p.is_primary ? "#fda4af" : "#7dd3fc"
      }
    });
  });

  const panelYMin = {};
  const panelYMax = {};
  (spec.series || []).forEach(s => {
    const gi = s.grid_index || 0;
    (s.data || []).forEach(pt => {
      const y = pt[1];
      if (typeof y === "number" && Number.isFinite(y)) {
        panelYMin[gi] = panelYMin[gi] == null ? y : Math.min(panelYMin[gi], y);
        panelYMax[gi] = panelYMax[gi] == null ? y : Math.max(panelYMax[gi], y);
      }
    });
  });

  const yAxes = panels.map((p, i) => {
    const ysSpec = spec.y_axes?.[i] || {};
    const th = p.threshold || ysSpec.threshold || null;
    let yMin = null;
    let yMax = null;
    if (th && typeof th.value === "number" && Number.isFinite(th.value) && panelYMin[i] != null && panelYMax[i] != null) {
      const lo = Math.min(panelYMin[i], th.value);
      const hi = Math.max(panelYMax[i], th.value);
      const pad = Math.max(0.5, (hi - lo) * 0.12);
      yMin = Number((lo - pad).toFixed(3));
      yMax = Number((hi + pad).toFixed(3));
    }
    const ya = {
      type: "value",
      gridIndex: i,
      scale: true,
      name: ysSpec.name || p.metric || "",
      nameLocation: "middle",
      nameGap: 52,
      nameTextStyle: { fontSize: 11, color: "#94a3b8" },
      axisLine: { lineStyle: { color: "#334155" } },
      axisTick: { lineStyle: { color: "#334155" } },
      splitLine: { lineStyle: { color: "rgba(148,163,184,0.12)" } },
      axisLabel: { fontSize: 10, color: "#94a3b8" }
    };
    if (yMin != null) ya.min = yMin;
    if (yMax != null) ya.max = yMax;
    if (isIntegerAxisSpec(ysSpec, p.metric || p.panel_title)) {
      ya.minInterval = 1;
    }
    return ya;
  });

  const vMarkers = (cb.vertical_markers && cb.vertical_markers.length)
    ? cb.vertical_markers
    : (spec.mark_lines || []).filter(ml => (ml.grid_index || 0) === 0).map(ml => ({
        x_value: ml.x_slot,
        kind: ml.kind === "changepoint" ? "primary_jump" : "leading_onset",
        label: ml.label,
        color: ml.kind === "changepoint" ? "#f43f5e" : "#22d3ee"
      }));

  let dataXMin = xBounds ? xBounds[0] : null;
  let dataXMax = xBounds ? xBounds[1] : null;
  if (dataXMin == null || dataXMax == null) {
    (spec.series || []).forEach(s => {
      (s.data || []).forEach(pt => {
        const xv = pt[0];
        if (typeof xv === "number" && Number.isFinite(xv)) {
          dataXMin = dataXMin == null ? xv : Math.min(dataXMin, xv);
          dataXMax = dataXMax == null ? xv : Math.max(dataXMax, xv);
        }
      });
    });
  }
  if (spec.x_unit === "epoch_ms" && dataXMin != null && dataXMax != null) {
    spec._xSpanMs = Math.max(0, dataXMax - dataXMin);
  }

  const seriesMeta = cb.series_meta || {};
  const targetPalette = ["#38bdf8", "#a78bfa", "#f59e0b"];
  const mlAttached = {};

  const seriesOpts = (spec.series || []).map(s => {
    const gi = s.grid_index || 0;
    const meta = seriesMeta[s.series_id] || {};
    const isPeer = meta.cell_role === "peer";
    const isPrimary = gi === 0;
    const data = s.data || [];
    const lineColor = isPeer
      ? "#94a3b8"
      : (isPrimary ? "#fb7185" : targetPalette[(gi - 1) % targetPalette.length]);

    const sObj = {
      name: s.name,
      type: "line",
      xAxisIndex: gi,
      yAxisIndex: gi,
      showSymbol: !isPeer && data.length <= 45,
      symbolSize: 4,
      smooth: false,
      connectNulls: true,
      z: isPeer ? 2 : 4,
      lineStyle: {
        width: isPeer ? 1.6 : (isPrimary ? 2.4 : 2.1),
        type: isPeer ? "dashed" : "solid",
        color: lineColor,
        opacity: isPeer ? 0.85 : 1.0
      },
      itemStyle: { color: lineColor },
      data: data
    };
    if (isPrimary && !isPeer) {
      sObj.areaStyle = { color: "rgba(251,113,133,0.10)" };
    }

    if (!mlAttached[gi]) {
      const mlData = [];
      const candItems = vMarkers.map(vm => ({
        x: vm.x_value,
        priority: vm.kind === "primary_jump" || (vm.metric && panels[gi] && vm.metric === panels[gi].metric)
      }));
      const visibleIdx = selectVisibleMarkLineIndices(candItems, dataXMin, dataXMax, 3, 0.08);
      const hasDataSpan = typeof dataXMin === "number" && typeof dataXMax === "number" && Number.isFinite(dataXMin) && Number.isFinite(dataXMax) && dataXMax > dataXMin;
      vMarkers.forEach((vm, mIdx) => {
        const isPrimaryJump = vm.kind === "primary_jump";
        const matchPanel = vm.metric && panels[gi] && vm.metric === panels[gi].metric;
        const wantLbl = (gi === 0) || (!isPrimaryJump && matchPanel);
        const showLbl = wantLbl && visibleIdx.has(mIdx);
        const xNum = (typeof vm.x_value === "number" && Number.isFinite(vm.x_value)) ? vm.x_value : null;
        const isNearLeft = Boolean(hasDataSpan && xNum != null && xNum < dataXMin + 0.25 * (dataXMax - dataXMin));
        const lblPos = isNearLeft
          ? (mIdx % 2 === 0 ? "insideMiddleTop" : "insideStartTop")
          : (mIdx % 2 === 0 ? "insideEndTop" : "insideEndBottom");
        const mlLabel = {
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
        };
        if (isNearLeft) mlLabel.align = "left";
        mlData.push({
          xAxis: vm.x_value,
          name: vm.label,
          lineStyle: {
            type: "dashed",
            color: vm.color || (isPrimaryJump ? "#f43f5e" : "#22d3ee"),
            width: isPrimaryJump ? 1.6 : 1.4
          },
          label: mlLabel
        });
      });

      const th = panels[gi]?.threshold || spec.y_axes?.[gi]?.threshold || null;
      if (th && typeof th.value === "number" && Number.isFinite(th.value)) {
        mlData.push({
          yAxis: th.value,
          name: th.label || `T* = ${th.value}`,
          lineStyle: { type: "dashed", color: "#fbbf24", width: 1.5 },
          label: {
            show: true,
            position: "insideEndTop",
            formatter: th.label || `T* = ${th.value}`,
            fontSize: 10,
            color: "#fde68a",
            backgroundColor: "rgba(15,23,42,0.90)",
            padding: [2, 6],
            borderRadius: 3
          }
        });
      }

      if (mlData.length) {
        mlAttached[gi] = true;
        sObj.markLine = {
          symbol: "none",
          silent: false,
          animation: false,
          tooltip: {
            trigger: "item",
            formatter: (p) => {
              const d = p && p.data ? p.data : {};
              if (d.xAxis != null) {
                return `<b>${esc(d.name || "参考线")}</b><br/>时间: ${esc(formatSlotTime(d.xAxis, spec, true))}`;
              }
              return `<b>${esc(d.name || "阈值线")}</b>`;
            }
          },
          data: mlData
        };
      }
    }
    return sObj;
  });

  return {
    backgroundColor: "#0b1120",
    title: titles,
    legend: {
      top: 48,
      left: 14,
      right: 110,
      type: "scroll",
      textStyle: { fontSize: 11, color: "#cbd5e1" }
    },
    axisPointer: {
      link: [{ xAxisIndex: "all" }],
      lineStyle: { color: "#38bdf8", width: 1, type: "dashed" }
    },
    tooltip: {
      trigger: "axis",
      axisPointer: { type: "cross" },
      backgroundColor: "rgba(15,23,42,0.95)",
      borderColor: "#334155",
      textStyle: { color: "#e2e8f0", fontSize: 11.5 },
      formatter: (params) => {
        const list = Array.isArray(params) ? params : [params];
        if (!list.length) return "";
        const first = list[0] || {};
        const xVal = Array.isArray(first.value) ? first.value[0] : first.axisValue;
        const { csvTime: firstCt, ptr: firstPtr } = getSeriesCsvTimeAndPtr(spec, first.seriesIndex, first.dataIndex);
        const csvHdr = formatCsvTimeHeaderHtml(firstCt, "#7dd3fc", esc);
        const lines = [
          csvHdr || `<div style="font-weight:600;margin-bottom:4px;color:#7dd3fc;">${esc(formatSlotTime(xVal, spec, true))}</div>`
        ];
        list.forEach(p => {
          const yVal = Array.isArray(p.value) ? p.value[1] : p.value;
          if (yVal == null) return;
          lines.push(`${p.marker} ${esc(p.seriesName)}: <b>${esc(String(yVal))}</b>`);
        });
        const traceFooter = formatCsvTraceFooterHtml(firstPtr, spec, Boolean(opts && opts.workbench), esc);
        return lines.join("<br/>") + traceFooter;
      }
    },
    toolbox: {
      right: 16,
      top: 8,
      feature: {
        brush: { type: ["lineX", "clear"], title: { lineX: "横向框选时间区间", clear: "清除框选" } },
        restore: { title: "重置缩放" }
      }
    },
    brush: {
      xAxisIndex: allXIdx,
      brushType: "lineX",
      brushMode: "single",
      throttleType: "debounce",
      throttleDelay: 200,
      brushStyle: { borderWidth: 1, color: "rgba(56,189,248,0.16)", borderColor: "#38bdf8" }
    },
    grid: panels.map((_, i) => ({
      left: 82,
      right: 34,
      top: gridTops[i],
      height: eachH
    })),
    xAxis: panels.map((_, i) => ({
      type: "value",
      gridIndex: i,
      scale: spec.x_unit === "epoch_ms",
      ...(xBounds ? { min: xBounds[0], max: xBounds[1] } : {}),
      name: i === nPanels - 1 ? spec.x_axis_name : "",
      nameLocation: "middle",
      nameGap: 26,
      nameTextStyle: { fontSize: 11, color: "#94a3b8" },
      axisLine: { lineStyle: { color: "#334155" } },
      axisTick: { lineStyle: { color: "#334155" } },
      splitLine: { lineStyle: { color: "rgba(148,163,184,0.10)" } },
      axisLabel: {
        formatter: v => formatSlotTime(v, spec, false),
        fontSize: 10,
        color: "#94a3b8",
        hideOverlap: true
      }
    })),
    yAxis: yAxes,
    dataZoom: [
      { type: "inside", xAxisIndex: allXIdx },
      {
        type: "slider",
        xAxisIndex: allXIdx,
        bottom: 10,
        height: 20,
        borderColor: "#334155",
        backgroundColor: "#111827",
        fillerColor: "rgba(56,189,248,0.18)",
        textStyle: { color: "#94a3b8", fontSize: 10 },
        labelFormatter: v => formatSlotTime(v, spec, false)
      }
    ],
    series: seriesOpts
  };
}

function buildCustomEChartsOption(rawOpt, spec, opts) {
  const th = _resolveTheme(opts);
  const esc = (opts && typeof opts.escapeHtml === "function") ? opts.escapeHtml : _sharedEscapeHtml;
  const opt = JSON.parse(JSON.stringify(rawOpt));
  opt.backgroundColor = th.workbench ? th.bgChart : (opt.backgroundColor || th.bgChart);
  const cbMeta = (spec && spec.children_breakdown && spec.children_breakdown.meta) || (spec && spec.meta) || {};
  const xColLow = String(cbMeta.x_col || "").trim().toLowerCase();
  const xAxes = Array.isArray(opt.xAxis) ? opt.xAxis : (opt.xAxis ? [opt.xAxis] : []);
  const yAxes = Array.isArray(opt.yAxis) ? opt.yAxis : (opt.yAxis ? [opt.yAxis] : []);
  const hasTimeX = xAxes.some(ax => ax && ax.type === "time") || (spec && spec.x_unit === "epoch_ms") || xColLow === "ts_epoch_ms";
  const hasRadioSlotX = !hasTimeX && xColLow === "radio_slot" && xAxes.some(ax => ax && ax.type === "value");
  const hasSlotDim = Boolean(cbMeta.has_slot_dim);
  const hasSymDim = Boolean(cbMeta.has_sym_dim);

  if (opt.legend && opt.legend.show !== false) {
    if (opt.legend.itemGap == null) opt.legend.itemGap = 16;
    opt.legend.textStyle = opt.legend.textStyle || {};
    if (!opt.legend.textStyle.color) opt.legend.textStyle.color = th.subColor;
    opt.legend.pageTextStyle = opt.legend.pageTextStyle || {};
    if (!opt.legend.pageTextStyle.color) opt.legend.pageTextStyle.color = th.subColor;
  }

  xAxes.concat(yAxes).forEach(ax => {
    if (!ax || typeof ax !== "object") return;
    ax.axisLabel = ax.axisLabel || {};
    if (!ax.axisLabel.color) ax.axisLabel.color = th.subColor;
    ax.axisLine = ax.axisLine || {};
    ax.axisLine.lineStyle = ax.axisLine.lineStyle || {};
    if (!ax.axisLine.lineStyle.color) ax.axisLine.lineStyle.color = th.sliderBorder;
    ax.axisTick = ax.axisTick || {};
    ax.axisTick.lineStyle = ax.axisTick.lineStyle || {};
    if (!ax.axisTick.lineStyle.color) ax.axisTick.lineStyle.color = th.sliderBorder;
    if (ax.name) {
      ax.nameTextStyle = ax.nameTextStyle || {};
      if (!ax.nameTextStyle.color) ax.nameTextStyle.color = th.subColor;
    }
    if (ax.splitLine == null || ax.splitLine.show !== false) {
      ax.splitLine = ax.splitLine || {};
      ax.splitLine.lineStyle = ax.splitLine.lineStyle || {};
      if (!ax.splitLine.lineStyle.color) ax.splitLine.lineStyle.color = th.gridLine;
    }
  });

  const grids = Array.isArray(opt.grid) ? opt.grid : (opt.grid ? [opt.grid] : []);
  const hasNumericX = hasTimeX || hasRadioSlotX || xAxes.some(ax => ax && ax.type === "value");
  if (hasNumericX) {
    grids.forEach(g => {
      if (g && (g.right == null || (typeof g.right === "number" && g.right < 48))) {
        g.right = 48;
      }
    });
  }

  if (hasTimeX) {
    opt.useUTC = true;
    let xSpanMs = (typeof cbMeta.x_span_ms === "number" && Number.isFinite(cbMeta.x_span_ms)) ? cbMeta.x_span_ms : null;
    if (xSpanMs == null) {
      let lo = null, hi = null;
      (opt.series || []).forEach(s => {
        (s.data || []).forEach(pt => {
          const xv = Array.isArray(pt) ? pt[0] : (pt && Array.isArray(pt.value) ? pt.value[0] : null);
          if (typeof xv === "number" && Number.isFinite(xv)) {
            lo = lo == null ? xv : Math.min(lo, xv);
            hi = hi == null ? xv : Math.max(hi, xv);
          }
        });
      });
      if (lo != null && hi != null) xSpanMs = Math.max(0, hi - lo);
    }
    const shortWin = xSpanMs != null && xSpanMs < 5000;
    xAxes.forEach(ax => {
      if (ax && ax.type === "time") {
        ax.axisLabel = ax.axisLabel || {};
        ax.axisLabel.hideOverlap = true;
        if (!ax.axisLabel.formatter) {
          ax.axisLabel.formatter = shortWin ? "{HH}:{mm}:{ss}.{SSS}" : "{HH}:{mm}:{ss}";
        }
      }
    });
    if (Array.isArray(opt.dataZoom)) {
      opt.dataZoom.forEach(dz => {
        if (dz && dz.type === "slider") {
          dz.labelFormatter = (v) => formatUtcMs(v, shortWin);
        }
      });
    }
    opt.tooltip = opt.tooltip || {
      trigger: "item",
      backgroundColor: th.customTooltipBg,
      borderColor: th.customTooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 }
    };
    opt.tooltip.formatter = (params) => {
      const list = Array.isArray(params) ? params : [params];
      if (!list.length) return "";
      const first = list[0] || {};
      const fVal = Array.isArray(first.value) ? first.value : [first.axisValue ?? first.value];
      const { csvTime: firstCt, ptr: firstPtr } = getSeriesCsvTimeAndPtr(spec, first.seriesIndex, first.dataIndex);
      const firstCsvSum = formatCsvTimeSummary(firstCt);
      let header = formatCsvTimeHeaderHtml(firstCt, th.hdrColor, esc);
      if (!header) {
        const xNum = Number(fVal[0]);
        const timeStr = Number.isFinite(xNum) ? formatUtcMs(xNum, true) : String(fVal[0] ?? "");
        let sfnSuffix = "";
        if (hasSlotDim && fVal.length >= 3 && typeof fVal[2] === "number" && Number.isFinite(fVal[2])) {
          sfnSuffix = ` (${formatSfnSlotLabel(fVal[2], spec, true)}`;
          if (hasSymDim && fVal.length >= 4 && typeof fVal[3] === "number" && Number.isFinite(fVal[3])) {
            sfnSuffix += `, sym ${Math.round(fVal[3])}`;
          }
          sfnSuffix += ")";
        }
        header = `<div style="font-weight:600;margin-bottom:4px;color:${th.hdrColor};">时间: ${esc(timeStr + sfnSuffix)}</div>`;
      }
      const lines = list.map(p => {
        const v = Array.isArray(p.value) ? p.value : [p.axisValue, p.value];
        const yv = v.length >= 2 ? v[1] : p.value;
        if (yv == null) return "";
        let extra = "";
        if (list.length > 1) {
          const { csvTime: pCt } = getSeriesCsvTimeAndPtr(spec, p.seriesIndex, p.dataIndex);
          const pSum = formatCsvTimeSummary(pCt);
          if (pSum && firstCsvSum && pSum.airPart && pSum.airPart !== firstCsvSum.airPart) {
            extra = ` <span style="opacity:0.75">(${esc(pSum.airPart)})</span>`;
          } else if (!pSum && hasSlotDim && v.length >= 3 && typeof v[2] === "number" && Number.isFinite(v[2]) && v[2] !== fVal[2]) {
            extra = ` <span style="opacity:0.75">(${esc(formatSfnSlotLabel(v[2], spec, false))})</span>`;
          }
        }
        return `${p.marker || ""}${esc(p.seriesName || "")}: <b>${esc(String(yv))}</b>${extra}`;
      }).filter(Boolean);
      const traceFooter = formatCsvTraceFooterHtml(firstPtr, spec, th.workbench, esc);
      return header + lines.join("<br/>") + traceFooter;
    };
  } else if (hasRadioSlotX) {
    xAxes.forEach(ax => {
      if (ax && ax.type === "value") {
        ax.scale = true;
        ax.axisLabel = ax.axisLabel || {};
        ax.axisLabel.hideOverlap = true;
        ax.axisLabel.formatter = (v) => formatSfnSlotLabel(v, spec, false);
      }
    });
    if (Array.isArray(opt.dataZoom)) {
      opt.dataZoom.forEach(dz => {
        if (dz && dz.type === "slider") {
          dz.labelFormatter = (v) => formatSfnSlotLabel(v, spec, false);
        }
      });
    }
    opt.tooltip = opt.tooltip || {
      trigger: "item",
      backgroundColor: th.customTooltipBg,
      borderColor: th.customTooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 }
    };
    opt.tooltip.formatter = (params) => {
      const list = Array.isArray(params) ? params : [params];
      if (!list.length) return "";
      const first = list[0] || {};
      const fVal = Array.isArray(first.value) ? first.value : [first.axisValue ?? first.value];
      const { csvTime: firstCt, ptr: firstPtr } = getSeriesCsvTimeAndPtr(spec, first.seriesIndex, first.dataIndex);
      let header = formatCsvTimeHeaderHtml(firstCt, th.hdrColor, esc);
      if (!header) {
        const xNum = Number(fVal[0]);
        const slotStr = Number.isFinite(xNum) ? `${formatSfnSlotLabel(xNum, spec, true)} (radio_slot ${Math.floor(xNum)})` : String(fVal[0] ?? "");
        header = `<div style="font-weight:600;margin-bottom:4px;color:${th.hdrColor};">空口时刻: ${esc(slotStr)}</div>`;
      }
      const lines = list.map(p => {
        const v = Array.isArray(p.value) ? p.value : [p.axisValue, p.value];
        const yv = v.length >= 2 ? v[1] : p.value;
        if (yv == null) return "";
        return `${p.marker || ""}${esc(p.seriesName || "")}: <b>${esc(String(yv))}</b>`;
      }).filter(Boolean);
      const traceFooter = formatCsvTraceFooterHtml(firstPtr, spec, th.workbench, esc);
      return header + lines.join("<br/>") + traceFooter;
    };
  } else if (
    cbMeta.scale_protection_mode === "normalized_with_raw_labels" ||
    (opt.series || []).some(s => Array.isArray(s && s.data) && s.data.some(d => d && typeof d === "object" && (d.rawFormatted != null || d.rawValue != null)))
  ) {
    // Decision 4A: Normalized bar chart displays raw value + unit in tooltip (Workbench & export-html parity)
    opt.tooltip = opt.tooltip || {
      trigger: "axis",
      axisPointer: { type: "shadow" },
      backgroundColor: th.customTooltipBg,
      borderColor: th.customTooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 }
    };
    opt.tooltip.formatter = (params) => {
      const list = Array.isArray(params) ? params : [params];
      if (!list.length) return "";
      const catName = String((list[0] && (list[0].axisValueLabel ?? list[0].name)) || "");
      const header = `<div style="font-weight:600;margin-bottom:4px;color:${th.hdrColor};">${esc(catName)}</div>`;
      const lines = list.map(p => {
        const d = p && p.data;
        if (d && typeof d === "object" && (d.rawFormatted != null || d.rawValue != null)) {
          const valStr = d.rawFormatted != null ? String(d.rawFormatted) : `${d.rawValue}${d.rawUnit ? " " + d.rawUnit : ""}`;
          return `${p.marker || ""}${esc(p.seriesName || "")}: <b>${esc(valStr)}</b>`;
        }
        if (p.value == null) return "";
        return `${p.marker || ""}${esc(p.seriesName || "")}: <b>${esc(String(p.value))}</b>`;
      }).filter(Boolean);
      return header + lines.join("<br/>");
    };
  } else if (
    cbMeta.has_csv_time ||
    (spec && Array.isArray(spec.series) && spec.series.some(s => Array.isArray(s && s.csv_times) && s.csv_times.length > 0))
  ) {
    opt.tooltip = opt.tooltip || {
      trigger: "item",
      backgroundColor: th.customTooltipBg,
      borderColor: th.customTooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 }
    };
    opt.tooltip.formatter = (params) => {
      const list = Array.isArray(params) ? params : [params];
      if (!list.length) return "";
      const first = list[0] || {};
      const fVal = Array.isArray(first.value) ? first.value : [first.axisValue ?? first.value];
      const { csvTime: firstCt, ptr: firstPtr } = getSeriesCsvTimeAndPtr(spec, first.seriesIndex, first.dataIndex);
      const header = formatCsvTimeHeaderHtml(firstCt, th.hdrColor, esc)
        || `<div style="font-weight:600;margin-bottom:4px;color:${th.hdrColor};">${esc(cbMeta.x_col || "X")}: ${esc(String(fVal[0] ?? ""))}</div>`;
      const xLbl = cbMeta.x_col ? `${cbMeta.x_col}: <b>${esc(String(fVal[0] ?? ""))}</b>` : "";
      const lines = list.map(p => {
        const v = Array.isArray(p.value) ? p.value : [p.axisValue, p.value];
        const yv = v.length >= 2 ? v[1] : p.value;
        if (yv == null) return "";
        return `${p.marker || ""}${esc(p.seriesName || "")}: <b>${esc(String(yv))}</b>`;
      }).filter(Boolean);
      if (xLbl && formatCsvTimeSummary(firstCt)) lines.unshift(xLbl);
      const traceFooter = formatCsvTraceFooterHtml(firstPtr, spec, th.workbench, esc);
      return header + lines.join("<br/>") + traceFooter;
    };
  }
  return opt;
}

function buildEChartsOption(spec, containerEl) {
  const opts = (arguments.length >= 3 && arguments[2] && typeof arguments[2] === "object") ? arguments[2] : {};
  const th = _resolveTheme(opts);
  const esc = (typeof opts.escapeHtml === "function") ? opts.escapeHtml : _sharedEscapeHtml;
  const activeKtc = opts.activeHmKtc != null
    ? String(opts.activeHmKtc)
    : (typeof ACTIVE_HM_KTC !== "undefined" ? String(ACTIVE_HM_KTC) : "all");

  const cbTop = spec.children_breakdown || {};
  const customOption = (spec.echarts_option && typeof spec.echarts_option === "object")
    ? spec.echarts_option
    : ((cbTop.mode === "custom_echarts" && cbTop.echarts_option && typeof cbTop.echarts_option === "object") ? cbTop.echarts_option : null);
  if (customOption) {
    return buildCustomEChartsOption(customOption, spec, opts);
  }
  if (!th.workbench && cbTop.mode === "causal_coupling") {
    return buildCausalCouplingOption(spec, containerEl, opts);
  }

  const cells = (spec.facet_cells && spec.facet_cells.length) ? spec.facet_cells : ["default_cell"];
  const nCells = cells.length;
  const w = opts.width || (containerEl && containerEl.clientWidth) || 700;
  const h = opts.height || (containerEl && containerEl.clientHeight) || 400;
  const isNarrow = th.workbench && w < 520;
  const isHeatmap = spec.chart_type === "heatmap";

  const topPx = isHeatmap ? (isNarrow ? 64 : 74) : (isNarrow ? 92 : 108);
  const bottomPx = isHeatmap ? 74 : (isNarrow ? 48 : 62);
  const gapPx = nCells > 1 ? (isNarrow ? 38 : 48) : 0;
  const effTopPx = isHeatmap ? (isNarrow ? 44 : 52) : topPx;
  const effBottomPx = isHeatmap ? (isNarrow ? 44 : 52) : bottomPx;
  const usableH = Math.max(120, h - effTopPx - effBottomPx - gapPx * (nCells - 1));
  const eachHPx = Math.max(64, Math.floor(usableH / nCells));
  const leftPx = isNarrow ? 50 : 66;
  const rightPx = isNarrow ? 18 : 42;

  const topStartPct = 15, bottomReservePct = 11, gapPct = nCells > 1 ? 7 : 0;
  const availPct = 100 - topStartPct - bottomReservePct;
  const eachH = Math.max(18, Math.floor((availPct - gapPct * (nCells - 1)) / nCells));

  let option = {
    backgroundColor: th.bgChart,
    title: {
      text: spec.title || "",
      subtext: isNarrow ? "" : (spec.subtitle || ""),
      left: 14,
      top: th.workbench ? 8 : 6,
      textStyle: {
        fontSize: th.workbench ? (isNarrow ? 13 : 14) : 13,
        fontWeight: 600,
        color: th.titleColor
      },
      subtextStyle: { fontSize: th.workbench ? 11.5 : 11, color: th.subColor }
    },
    tooltip: {
      trigger: "item",
      backgroundColor: th.tooltipBg,
      borderColor: th.tooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 }
    },
    legend: {
      top: th.workbench ? (isNarrow ? 34 : 50) : 48,
      left: 14,
      right: th.workbench ? (isNarrow ? 14 : 96) : 110,
      type: "scroll",
      itemGap: 16,
      pageTextStyle: { color: th.subColor },
      textStyle: { fontSize: th.workbench ? 11.5 : 11, color: th.subColor }
    }
  };

  if (spec.chart_type === "scatter") {
    const xBounds = spec.shared_x_frame_bounds || null;
    const allXIdx = cells.map((_, i) => i);
    const hasFlagOverlay = (spec.series || []).some(s => s.channel_role === "flag_overlay");
    option.axisPointer = { link: [{ xAxisIndex: "all" }] };
    option.toolbox = {
      show: !isNarrow,
      right: th.workbench ? 14 : 16,
      top: 8,
      iconStyle: { borderColor: th.subColor },
      emphasis: { iconStyle: { borderColor: th.axisAccent } },
      feature: {
        brush: { type: ["lineX", "clear"], title: { lineX: "横向框选时间区间", clear: "清除框选" } },
        restore: { title: "重置缩放" }
      }
    };
    option.brush = {
      xAxisIndex: allXIdx,
      brushType: "lineX",
      brushMode: "single",
      throttleType: "debounce",
      throttleDelay: 200,
      brushStyle: { borderWidth: 1, color: th.sliderFill, borderColor: th.axisAccent }
    };
    option.tooltip = {
      trigger: "item",
      backgroundColor: th.tooltipBg,
      borderColor: th.tooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 },
      formatter: (p) => {
        const val = Array.isArray(p.value) ? p.value : [p.value];
        const { csvTime, ptr } = getSeriesCsvTimeAndPtr(spec, p.seriesIndex, p.dataIndex);
        const csvHdr = formatCsvTimeHeaderHtml(csvTime, th.hdrColor, esc);
        const tFallback = `<br/>时间: ${esc(formatSlotTime(val[0], spec, true))}`;
        const traceFooter = formatCsvTraceFooterHtml(ptr, spec, th.workbench, esc);
        if (String(p.seriesName || "").includes("哨兵")) {
          const rawSent = val.length >= 3 ? val[2] : val[1];
          const clickHint = (!traceFooter && th.workbench) ? '<br/><span style="opacity:0.75">点击回查原始 CSV 行</span>' : "";
          return `${csvHdr}${esc(p.seriesName)}${csvHdr ? "" : tFallback}<br/>列级哨兵原始值: <b>${esc(String(rawSent))}</b>${traceFooter || clickHint}`;
        }
        return `${csvHdr}${esc(p.seriesName)}${csvHdr ? "" : tFallback}<br/>数值: <b>${esc(String(val[1]))}</b>${traceFooter}`;
      }
    };
    option.grid = th.workbench
      ? cells.map((_, i) => ({
          left: leftPx,
          right: hasFlagOverlay ? Math.max(rightPx, 54) : rightPx,
          top: topPx + i * (eachHPx + gapPx),
          height: eachHPx
        }))
      : cells.map((_, i) => ({
          left: 78,
          right: hasFlagOverlay ? 64 : 48,
          top: `${topStartPct + i * (eachH + gapPct)}%`,
          height: `${eachH}%`
        }));
    option.xAxis = cells.map((_, i) => ({
      type: "value",
      gridIndex: i,
      scale: spec.x_unit === "epoch_ms",
      ...(xBounds ? { min: xBounds[0], max: xBounds[1] } : {}),
      ...(th.workbench ? { splitNumber: isNarrow ? 3 : 5 } : {}),
      axisLine: { lineStyle: { color: th.sliderBorder } },
      axisTick: { lineStyle: { color: th.sliderBorder } },
      splitLine: { lineStyle: { color: th.gridLine } },
      name: (!isNarrow && i === nCells - 1) ? spec.x_axis_name : "",
      nameLocation: "middle",
      nameGap: th.workbench ? 22 : 26,
      nameTextStyle: { fontSize: 11, color: th.subColor },
      axisLabel: {
        formatter: v => formatSlotTime(v, spec, false),
        fontSize: th.workbench ? 10.5 : 10,
        color: th.subColor,
        hideOverlap: true,
        ...(th.workbench ? { showMaxLabel: false } : {})
      }
    }));

    const cellYMax = {};
    const cellYMin = {};
    let scXMin = xBounds ? xBounds[0] : null;
    let scXMax = xBounds ? xBounds[1] : null;
    (spec.series || []).forEach(s => {
      if (s.channel_role === "sentinel_top" || s.channel_role === "flag_overlay") return;
      const gi = s.grid_index || 0;
      (s.data || []).forEach(pt => {
        const x = pt[0], y = pt[1];
        if (typeof x === "number" && Number.isFinite(x) && !xBounds) {
          scXMin = scXMin == null ? x : Math.min(scXMin, x);
          scXMax = scXMax == null ? x : Math.max(scXMax, x);
        }
        if (typeof y === "number" && Number.isFinite(y)) {
          cellYMax[gi] = cellYMax[gi] == null ? y : Math.max(cellYMax[gi], y);
          cellYMin[gi] = cellYMin[gi] == null ? y : Math.min(cellYMin[gi], y);
        }
      });
    });
    if (spec.x_unit === "epoch_ms" && scXMin != null && scXMax != null) {
      spec._xSpanMs = Math.max(0, scXMax - scXMin);
    }

    const isCausalMode = cbTop.mode === "causal_coupling";
    const causalPanels = Array.isArray(cbTop.panels) ? cbTop.panels : [];
    const causalSeriesMeta = cbTop.series_meta || {};

    const yAxesOpt = cells.map((ck, i) => {
      const ys = (spec.y_axes && spec.y_axes[i]) || {};
      const thObj = ys.threshold || (causalPanels[i] && causalPanels[i].threshold) || null;
      let hasMin = typeof ys.min === "number" && Number.isFinite(ys.min);
      let hasMax = typeof ys.max === "number" && Number.isFinite(ys.max);
      let yMinVal = ys.min;
      let yMaxVal = ys.max;
      if (!hasMin && !hasMax && thObj && typeof thObj.value === "number" && Number.isFinite(thObj.value) && cellYMin[i] != null && cellYMax[i] != null) {
        const lo = Math.min(cellYMin[i], thObj.value);
        const hi = Math.max(cellYMax[i], thObj.value);
        const pad = Math.max(0.5, (hi - lo) * 0.12);
        yMinVal = Number((lo - pad).toFixed(3));
        yMaxVal = Number((hi + pad).toFixed(3));
        hasMin = true;
        hasMax = true;
      }
      const obj = {
        type: "value",
        gridIndex: i,
        scale: !(hasMin && hasMax),
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        splitLine: { lineStyle: { color: th.gridLine } },
        name: ys.panel_title || ys.name || `小区 ${ck}`,
        nameGap: 14,
        nameTextStyle: { fontSize: th.workbench ? 11.5 : 11, color: th.axisAccent, fontWeight: 600, align: "left" },
        axisLabel: { fontSize: th.workbench ? 10.5 : 10, color: th.subColor }
      };
      if (hasMin) obj.min = yMinVal;
      if (hasMax) obj.max = yMaxVal;
      if (isIntegerAxisSpec(ys, spec.title || ck)) obj.minInterval = 1;
      return obj;
    });
    if (hasFlagOverlay) {
      const flagColor = th.light ? "#6d28d9" : "#a78bfa";
      cells.forEach((_, i) => {
        yAxesOpt.push({
          type: "value",
          gridIndex: i,
          position: "right",
          min: 0,
          max: 1.25,
          interval: 1,
          axisLine: { lineStyle: { color: th.sliderBorder } },
          axisTick: { lineStyle: { color: th.sliderBorder } },
          splitLine: { show: false },
          name: "标志位",
          nameGap: 8,
          nameTextStyle: { fontSize: 10, color: flagColor },
          axisLabel: { fontSize: th.workbench ? 9.5 : 9, color: flagColor, formatter: v => (v === 0 || v === 1 ? String(v) : "") }
        });
      });
    }
    option.yAxis = yAxesOpt;
    option.dataZoom = [
      { type: "inside", xAxisIndex: allXIdx },
      {
        type: "slider",
        xAxisIndex: allXIdx,
        bottom: th.workbench ? 6 : 8,
        height: th.workbench ? 16 : 18,
        backgroundColor: th.sliderBg,
        borderColor: th.sliderBorder,
        fillerColor: th.sliderFill,
        textStyle: { color: th.subColor, fontSize: 10 },
        labelFormatter: v => formatSlotTime(v, spec, false)
      }
    ];

    const mlAttached = {};
    option.series = (spec.series || []).map((s) => {
      const gi = s.grid_index || 0;
      const isSent = s.channel_role === "sentinel_top";
      const isLine = s.channel_role === "line_metric";
      const isFlag = s.channel_role === "flag_overlay";
      const sMeta = causalSeriesMeta[s.series_id] || {};
      const isPeer = isCausalMode && sMeta.cell_role === "peer";
      let data = s.data || [];
      if (isSent) {
        const hi = cellYMax[gi] != null ? cellYMax[gi] : 1;
        const lo = cellYMin[gi] != null ? cellYMin[gi] : 0;
        const yTop = hi + Math.max(1, (hi - lo) * 0.15);
        data = data.map(p => [p[0], Number(yTop.toFixed(3)), p[2]]);
      }
      const flagColor = th.light ? "#6d28d9" : "#a78bfa";
      const scatterItemStyle = isSent
        ? { color: th.workbench ? "#e54865" : "#f43f5e" }
        : (s.channel_role === "extreme" ? { color: "#f59e0b" } : (data.length <= 500 ? { opacity: 0.92 } : null));
      const sObj = isFlag ? {
        name: s.name,
        type: "line",
        step: "end",
        connectNulls: false,
        xAxisIndex: gi,
        yAxisIndex: nCells + gi,
        showSymbol: false,
        lineStyle: { width: 1.4, type: "dotted", color: flagColor },
        itemStyle: { color: flagColor },
        areaStyle: { color: th.light ? "rgba(109,40,217,0.06)" : "rgba(167,139,250,0.08)" },
        data: data
      } : (isLine ? {
        name: s.name,
        type: "line",
        connectNulls: isCausalMode,
        xAxisIndex: gi,
        yAxisIndex: gi,
        showSymbol: !isPeer && data.length <= 60,
        symbolSize: th.workbench ? 4.5 : 5,
        lineStyle: {
          width: isPeer ? 1.5 : (th.workbench ? 2.0 : 1.8),
          type: isPeer ? "dashed" : "solid",
          opacity: isPeer ? 0.8 : 1.0
        },
        data: data
      } : {
        name: s.name,
        type: "scatter",
        xAxisIndex: gi,
        yAxisIndex: gi,
        ...(s.large != null ? { large: s.large } : {}),
        ...(s.symbol != null ? { symbol: s.symbol === "path_cross" ? "path://M-4,-4 L4,4 M4,-4 L-4,4" : s.symbol } : {}),
        symbolSize: s.channel_role === "normal" ? (data.length > 800 ? 4 : (data.length <= 500 ? 7 : 6)) : 10,
        ...(scatterItemStyle ? { itemStyle: scatterItemStyle } : {}),
        data: data
      });
      if (!isSent && !isFlag && !mlAttached[gi]) {
        const gridMls = (spec.mark_lines || []).filter(ml => (ml.grid_index || 0) === gi);
        const thObj = (spec.y_axes && spec.y_axes[gi] && spec.y_axes[gi].threshold) || (causalPanels[gi] && causalPanels[gi].threshold) || null;
        if (gridMls.length || (thObj && typeof thObj.value === "number" && Number.isFinite(thObj.value))) {
          mlAttached[gi] = true;
          const mlColor = th.workbench ? (th.light ? "#b45309" : "#f59e0b") : "#fbbf24";
          const visibleIdx = selectVisibleMarkLineIndices(
            gridMls.map(ml => ({ x: ml.x_slot, priority: ml.kind === "changepoint" })),
            scXMin, scXMax, 3, 0.08
          );
          const hasXSpan = typeof scXMin === "number" && typeof scXMax === "number" && Number.isFinite(scXMin) && Number.isFinite(scXMax) && scXMax > scXMin;
          const midX = hasXSpan ? (scXMin + scXMax) / 2 : null;
          const mlData = gridMls.map((ml, mIdx) => {
            const isCp = ml.kind === "changepoint";
            const lineCol = isCausalMode ? (isCp ? "#f43f5e" : "#22d3ee") : mlColor;
            const xNum = (typeof ml.x_slot === "number" && Number.isFinite(ml.x_slot)) ? ml.x_slot : null;
            const isNearLeft = Boolean(hasXSpan && xNum != null && xNum < scXMin + 0.25 * (scXMax - scXMin));
            const isLeftHalf = (midX != null && xNum != null) ? (xNum < midX) : true;
            const cpLabel = {
              show: !isNarrow && visibleIdx.has(mIdx),
              rotate: 0,
              position: mIdx % 2 === 0 ? "insideEndTop" : "insideEndBottom",
              distance: isCp ? [8, 18] : [6, 4],
              formatter: String(ml.label || "").replace(/^突变\s*/, ""),
              fontSize: th.workbench ? 10 : 9.5,
              color: lineCol,
              backgroundColor: th.light ? "rgba(246,248,250,0.9)" : "rgba(15,23,42,0.88)",
              padding: [2, 5],
              borderRadius: 3
            };
            if (isCp) {
              cpLabel.align = isLeftHalf ? "left" : "right";
            }
            if (isNearLeft) {
              cpLabel.position = mIdx % 2 === 0 ? "insideMiddleTop" : "insideStartTop";
              cpLabel.distance = [10, 12];
              cpLabel.align = "left";
            }
            return {
              xAxis: ml.x_slot,
              name: ml.label,
              lineStyle: { type: "dashed", color: lineCol, width: isCp ? 1.5 : 1.2 },
              label: cpLabel
            };
          });
          if (thObj && typeof thObj.value === "number" && Number.isFinite(thObj.value)) {
            mlData.push({
              yAxis: thObj.value,
              name: thObj.label || `T* = ${thObj.value}`,
              lineStyle: { type: "dashed", color: "#fbbf24", width: 1.5 },
              label: {
                show: true,
                position: "insideEndTop",
                formatter: thObj.label || `T* = ${thObj.value}`,
                fontSize: 10,
                color: th.light ? "#b45309" : "#fde68a",
                backgroundColor: th.light ? "rgba(246,248,250,0.92)" : "rgba(9,16,26,0.90)",
                padding: [2, 6],
                borderRadius: 3
              }
            });
          }
          sObj.markLine = {
            symbol: "none",
            silent: false,
            animation: false,
            lineStyle: { type: "dashed", color: mlColor, width: 1.2 },
            tooltip: {
              trigger: "item",
              formatter: (p) => {
                const d = p && p.data ? p.data : {};
                if (d.xAxis != null) {
                  return `<b>${esc(d.name || "参考线")}</b><br/>时间: ${esc(formatSlotTime(d.xAxis, spec, true))}`;
                }
                return `<b>${esc(d.name || "阈值参考线")}</b>`;
              }
            },
            data: mlData
          };
        }
      }
      return sObj;
    });
  } else if (spec.chart_type === "cdf") {
    option.grid = th.workbench
      ? cells.map((_, i) => ({
          left: leftPx, right: rightPx,
          top: topPx + i * (eachHPx + gapPx),
          height: eachHPx
        }))
      : cells.map((_, i) => ({
          left: 72, right: 24,
          top: `${topStartPct + i * (eachH + gapPct)}%`,
          height: `${eachH}%`
        }));
    option.xAxis = cells.map((_, i) => ({
      type: "value",
      gridIndex: i,
      axisLine: { lineStyle: { color: th.sliderBorder } },
      axisTick: { lineStyle: { color: th.sliderBorder } },
      splitLine: { lineStyle: { color: th.gridLine } },
      name: (!isNarrow && i === nCells - 1) ? spec.x_axis_name : "",
      nameTextStyle: { fontSize: 11, color: th.subColor },
      axisLabel: { color: th.subColor, hideOverlap: true }
    }));
    option.yAxis = cells.map((ck, i) => ({
      type: "value",
      gridIndex: i,
      min: 0, max: 1,
      axisLine: { lineStyle: { color: th.sliderBorder } },
      axisTick: { lineStyle: { color: th.sliderBorder } },
      splitLine: { lineStyle: { color: th.gridLine } },
      name: (spec.y_axes && spec.y_axes[i]?.name) || `CDF (${ck})`,
      nameTextStyle: { color: th.axisAccent, fontWeight: 600, align: "left" },
      axisLabel: { color: th.subColor }
    }));
    option.series = (spec.series || []).map(s => ({
      name: s.name,
      type: "line",
      xAxisIndex: s.grid_index || 0,
      yAxisIndex: s.grid_index || 0,
      showSymbol: false,
      data: s.data
    }));
  } else if (spec.chart_type === "heatmap") {
    const cb = spec.children_breakdown || {};
    const metricUnit = cb.metric_unit || "";
    const unitSuffix = metricUnit ? ` ${metricUnit}` : "";
    const aggFunc = cb.agg_func || "p50";
    const hmContainerH = th.workbench
      ? h
      : Math.max(420, (containerEl && containerEl.clientHeight) ? containerEl.clientHeight : 480);
    const hmTop = th.workbench ? effTopPx : 84;
    const hmBottom = th.workbench ? effBottomPx : 72;
    const hmGap = th.workbench ? gapPx : (nCells > 1 ? 48 : 0);
    const hmUsable = Math.max(140 * nCells, hmContainerH - hmTop - hmBottom - hmGap * (nCells - 1));
    const hmEachH = th.workbench ? eachHPx : Math.max(132, Math.floor(hmUsable / nCells));
    option.legend = { show: false };

    if (cb.mode === "slot_sym_ktc_heatmap") {
      const xBins = cb.x_bins || [];
      const xLabels = xBins.map(b => b.key);
      const rbBuckets = cb.rb_buckets || [];
      const ktcValues = cb.ktc_values || [];
      const hasKtc = Boolean(cb.has_ktc && ktcValues.length > 0);
      const multiKtcAll = hasKtc && ktcValues.length > 1 && activeKtc === "all";
      const ktcCol = cb.ktc_col || "Ktc";
      const yLabels = [];
      const yKeyMap = new Map();
      if (multiKtcAll) {
        rbBuckets.forEach(rb => {
          ktcValues.forEach(kt => {
            const k = `${rb}|${kt}`;
            yKeyMap.set(k, yLabels.length);
            yLabels.push(`RB ${rb}·C${kt}`);
          });
        });
      } else {
        rbBuckets.forEach((rb, idx) => {
          yKeyMap.set(String(rb), idx);
          yLabels.push(`RB ${rb}`);
        });
      }

      const cellsData = cb.cells || {};
      const cellVals = [];
      const hmSeries = cells.map((ck, ci) => {
        const rawPts = cellsData[ck] || [];
        const mapped = [];
        rawPts.forEach(pt => {
          const [xIdx, rbIdx, val, cnt, slot, sym, ktc] = pt;
          if (hasKtc && activeKtc !== "all" && String(ktc) !== String(activeKtc)) return;
          const rbStart = rbBuckets[rbIdx] != null ? rbBuckets[rbIdx] : rbIdx;
          const yIdx = multiKtcAll ? yKeyMap.get(`${rbStart}|${ktc}`) : yKeyMap.get(String(rbStart));
          if (yIdx == null) return;
          mapped.push([xIdx, yIdx, val, cnt, slot, sym, ktc, rbStart, ck]);
          if (typeof val === "number" && Number.isFinite(val)) cellVals.push(val);
        });
        return {
          name: `小区 ${ck} · ${cb.metric || ""} (${aggFunc})`,
          type: "heatmap",
          xAxisIndex: ci,
          yAxisIndex: ci,
          data: mapped,
          emphasis: { itemStyle: { borderColor: th.titleColor, borderWidth: 1 } }
        };
      });
      const fLbl = cb.facet_label || "小区";
      const vMin = cellVals.length ? Math.min(...cellVals) : (spec.visual_map_bounds ? spec.visual_map_bounds[0] : -125);
      const vMax = cellVals.length ? Math.max(...cellVals) : (spec.visual_map_bounds ? spec.visual_map_bounds[1] : -90);
      option.tooltip = {
        trigger: "item",
        backgroundColor: th.tooltipBg,
        borderColor: th.tooltipBorder,
        textStyle: { color: th.titleColor, fontSize: 12 },
        formatter: (p) => {
          const d = Array.isArray(p.value) ? p.value : [];
          const [, , val, cnt, slot, sym, ktc, rbStart, ck] = d;
          const lines = [
            `<b>${esc(fLbl)} ${esc(ck ?? "")}</b>`,
            `帧内 Slot: <b>Slot ${esc(slot ?? "—")}</b>`
          ];
          if (cb.has_sym) lines.push(`symIdx: <b>sym ${esc(sym ?? "—")}</b>`);
          if (hasKtc) lines.push(`梳齿 ${esc(ktcCol)}: <b>${esc(ktc ?? "—")}</b>`);
          lines.push(`RB 段: <b>RB ${esc(rbStart ?? "—")}~${Number(rbStart ?? 0) + 15}</b>`);
          lines.push(`聚合值 (${esc(aggFunc)}): <b>${val}${esc(unitSuffix)}</b>`);
          lines.push(`样本数: <b>${cnt ?? "—"} 条</b>`);
          return lines.join("<br/>");
        }
      };
      option.grid = cells.map((_, i) => ({
        left: multiKtcAll ? (th.workbench ? Math.max(leftPx, 92) : 96) : (th.workbench ? Math.max(leftPx, 72) : 78),
        right: 92,
        top: hmTop + i * (hmEachH + hmGap),
        height: hmEachH
      }));
      option.xAxis = cells.map((_, i) => ({
        type: "category",
        gridIndex: i,
        data: xLabels,
        name: (!isNarrow && i === nCells - 1) ? (spec.x_axis_name || "帧内 Slot · symIdx") : "",
        nameLocation: "middle",
        nameGap: xLabels.length > 10 ? 44 : (th.workbench ? 26 : 28),
        nameTextStyle: { fontSize: 11, color: th.subColor },
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        axisLabel: { color: th.subColor, fontSize: 10, rotate: xLabels.length > 10 ? 32 : 0, hideOverlap: true }
      }));
      option.yAxis = cells.map((ck, i) => {
        const ckTag = fLbl === "AMBR" ? `AMBR ${ck}` : ck;
        return {
          type: "category",
          gridIndex: i,
          data: yLabels,
          name: multiKtcAll
            ? `RB×Ktc (${ckTag})`
            : (hasKtc && activeKtc !== "all" ? `RB · ${ktcCol}=${activeKtc} (${ckTag})` : `RB (${ckTag})`),
          nameGap: 8,
          nameTextStyle: { fontSize: 11, color: th.axisAccent, fontWeight: 600, align: "left" },
          axisLine: { lineStyle: { color: th.sliderBorder } },
          axisTick: { lineStyle: { color: th.sliderBorder } },
          axisLabel: { color: th.subColor, fontSize: 10 }
        };
      });
      option.visualMap = {
        dimension: 2,
        min: vMin,
        max: vMax === vMin ? vMin + 1 : vMax,
        calculable: true,
        orient: "vertical",
        right: th.workbench ? 10 : 12,
        top: "center",
        itemHeight: th.workbench
          ? Math.min(180, Math.max(96, Math.floor(h * 0.38)))
          : Math.min(220, Math.max(110, Math.floor(hmContainerH * 0.45))),
        inRange: {
          color: th.light
            ? ["#1d4ed8", "#0ea5e9", "#22c55e", "#facc15", "#f97316", "#dc2626"]
            : ["#1e3a8a", "#0284c7", "#10b981", "#eab308", "#f97316", "#ef4444"]
        },
        formatter: (v) => `${Number(v).toFixed(1)}${unitSuffix}`,
        textStyle: { color: th.subColor, fontSize: 10 }
      };
      option.series = hmSeries;
    } else {
      // FREQ_RB / SYM_RB heatmap: honor bucket_slots & scs_khz (fixes 15 kHz / 60 kHz SCS exports!)
      const allPts = (spec.series || []).flatMap(s => s.data || []);
      const xs = [...new Set(allPts.map(p => p[0]))].sort((a, b) => a - b);
      const ys = [...new Set(allPts.map(p => p[1]))].sort((a, b) => a - b);
      const isSym = spec.drill_level === "sym_rb";
      const hmBucketSlots = (cb && typeof cb.bucket_slots === "number" && cb.bucket_slots > 0)
        ? cb.bucket_slots
        : (500 * Math.max(1, Math.floor((spec.scs_khz || 30) / 15)));
      const xLabels = xs.map(x => isSym ? `sym ${x}` : formatSlotTime(x * hmBucketSlots, spec, false));
      const yLabels = ys.map(y => `RB ${y}`);
      option.tooltip = {
        trigger: "item",
        backgroundColor: th.tooltipBg,
        borderColor: th.tooltipBorder,
        textStyle: { color: th.titleColor, fontSize: 12 },
        formatter: (p) => {
          const d = Array.isArray(p.value) ? p.value : [];
          const xLbl = xLabels[d[0]] ?? d[0];
          const rbStart = ys[d[1]] ?? d[1];
          const cntStr = d[3] != null ? `<br/>样本数: <b>${d[3]} 条</b>` : "";
          return `<b>${esc(p.seriesName)}</b><br/>${isSym ? "symIdx" : "时间窗"}: <b>${esc(xLbl)}</b><br/>RB 段: <b>RB ${esc(rbStart)}~${Number(rbStart) + 15}</b><br/>聚合值 (${esc(aggFunc)}): <b>${d[2]}${esc(unitSuffix)}</b>${cntStr}`;
        }
      };
      option.grid = cells.map((_, i) => ({
        left: th.workbench ? Math.max(leftPx, 72) : 78,
        right: 92,
        top: (th.workbench ? topPx : hmTop) + i * (hmEachH + hmGap),
        height: hmEachH
      }));
      option.xAxis = cells.map((_, i) => ({
        type: "category",
        gridIndex: i,
        data: xLabels,
        name: (!isNarrow && i === nCells - 1) ? spec.x_axis_name : "",
        nameLocation: "middle",
        nameGap: 30,
        nameTextStyle: { fontSize: 11, color: th.subColor },
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        axisLabel: { color: th.subColor, fontSize: 10, hideOverlap: true }
      }));
      option.yAxis = cells.map((ck, i) => ({
        type: "category",
        gridIndex: i,
        data: yLabels,
        name: (spec.y_axes && spec.y_axes[i]?.name) || `RB (${ck})`,
        nameGap: 8,
        nameTextStyle: { fontSize: 11, color: th.axisAccent, fontWeight: 600, align: "left" },
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        axisLabel: { color: th.subColor, fontSize: 10 }
      }));
      option.visualMap = {
        dimension: 2,
        min: spec.visual_map_bounds ? spec.visual_map_bounds[0] : -125,
        max: spec.visual_map_bounds ? spec.visual_map_bounds[1] : -90,
        calculable: true,
        orient: "vertical",
        right: th.workbench ? 10 : 12,
        top: "center",
        formatter: (v) => `${Number(v).toFixed(1)}${unitSuffix}`,
        textStyle: { color: th.subColor, fontSize: 10 }
      };
      option.series = (spec.series || []).map(s => ({
        name: s.name,
        type: "heatmap",
        xAxisIndex: s.grid_index || 0,
        yAxisIndex: s.grid_index || 0,
        data: (s.data || []).map(p => [xs.indexOf(p[0]), ys.indexOf(p[1]), p[2], p[3]])
      }));
    }
  } else if (spec.chart_type === "pie") {
    const cats = spec.series[0]?.data || [];
    option.tooltip = {
      trigger: "item",
      backgroundColor: th.tooltipBg,
      borderColor: th.tooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 },
      formatter: "{b}: {c} ({d}%)"
    };
    option.legend = {
      type: "scroll",
      bottom: 8,
      pageTextStyle: { color: th.subColor },
      textStyle: { color: th.subColor, fontSize: 12 }
    };
    option.series = [{
      type: "pie",
      radius: ["40%", "66%"],
      center: ["50%", th.workbench ? "54%" : "55%"],
      label: {
        show: true,
        color: th.titleColor,
        fontSize: 12,
        formatter: "{b}\n{c} ({d}%)"
      },
      labelLine: { show: true, length: 12, length2: 14 },
      data: cats.map(c => ({ name: c.name || c.key, value: c.value ?? c.count }))
    }];
  } else if (spec.children_breakdown && spec.children_breakdown.mode === "joint_group_compare") {
    const cb = spec.children_breakdown;
    const la = cb.label_a || "Arm A";
    const lb = cb.label_b || "Arm B";
    const deltaItems = cb.delta_items || [];
    const ratioItems = cb.ratio_items || [];
    const perfItems = cb.perf_items || [];
    const colA = th.workbench ? (th.light ? "#64748b" : "#94a3b8") : "#64748b";
    const colB = th.axisAccent;
    const posColor = th.workbench ? (th.light ? "#0284c7" : "#22d3ee") : "#22d3ee";
    const negColor = "#f43f5e";
    option.tooltip = {
      trigger: "axis",
      axisPointer: { type: "shadow" },
      backgroundColor: th.tooltipBg,
      borderColor: th.tooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 },
      formatter: (params) => {
        const arr = Array.isArray(params) ? params : [params];
        if (!arr.length) return "";
        const p0 = arr[0];
        if (p0.seriesIndex === 0) {
          const it = deltaItems[p0.dataIndex] || {};
          const relStr = it.rel_pct != null ? ` (${it.rel_pct >= 0 ? "+" : ""}${it.rel_pct}%)` : "";
          const u = it.unit ? ` ${it.unit}` : "";
          return `<b>${esc(it.full_label || p0.name)}</b><br/>${esc(la)}: <b>${it.a}${esc(u)}</b><br/>${esc(lb)}: <b>${it.b}${esc(u)}</b><br/>变化 Δ: <b>${it.delta >= 0 ? "+" : ""}${it.delta}${esc(u)}${esc(relStr)}</b>`;
        }
        return `<b>${esc(p0.name)}</b><br/>` + arr.map(p => `${p.marker}${esc(p.seriesName)}: <b>${p.value ?? "—"}</b>`).join("<br/>");
      }
    };
    option.legend = {
      top: th.workbench ? (isNarrow ? 34 : 50) : 44,
      left: th.workbench ? 14 : 16,
      data: [la, lb],
      pageTextStyle: { color: th.subColor },
      textStyle: { fontSize: th.workbench ? 11.5 : 11, color: th.subColor }
    };
    option.grid = isNarrow
      ? [
          { left: 48, right: 16, top: 76, height: "24%" },
          { left: 48, right: 16, top: "40%", height: "24%" },
          { left: 48, right: 16, top: "71%", bottom: 28 }
        ]
      : [
          { left: 56, right: 24, top: th.workbench ? 88 : 82, height: th.workbench ? "32%" : "33%" },
          { left: 56, right: "53%", top: th.workbench ? "56%" : "55%", bottom: 38 },
          { left: "54%", right: 24, top: th.workbench ? "56%" : "55%", bottom: 38 }
        ];
    option.xAxis = [
      {
        type: "category",
        gridIndex: 0,
        data: deltaItems.map(x => x.name),
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        axisLabel: { color: th.subColor, fontSize: th.workbench ? 10.5 : 10, rotate: deltaItems.length > 7 ? (th.workbench ? 18 : 20) : 0 }
      },
      {
        type: "category",
        gridIndex: 1,
        data: ratioItems.map(x => x.name),
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        axisLabel: { color: th.subColor, fontSize: 10, rotate: 18 }
      },
      {
        type: "category",
        gridIndex: 2,
        data: perfItems.map(x => x.name),
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        axisLabel: { color: th.subColor, fontSize: 10, rotate: 18 }
      }
    ];
    option.yAxis = [
      {
        type: "value", gridIndex: 0, name: "跨组变化 (% / pp / dB)",
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        nameTextStyle: { fontSize: 11, color: th.axisAccent, fontWeight: 600, align: "left" },
        axisLabel: { color: th.subColor, fontSize: 10.5 },
        splitLine: { lineStyle: { color: th.gridLine } }
      },
      {
        type: "value", gridIndex: 1, min: 0, max: 100, name: "比例对比 (%)",
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        nameTextStyle: { fontSize: 11, color: th.axisAccent, fontWeight: 600, align: "left" },
        axisLabel: { color: th.subColor, fontSize: 10.5 },
        splitLine: { lineStyle: { color: th.gridLine } }
      },
      {
        type: "value", gridIndex: 2, name: "调度与增益实测",
        axisLine: { lineStyle: { color: th.sliderBorder } },
        axisTick: { lineStyle: { color: th.sliderBorder } },
        nameTextStyle: { fontSize: 11, color: th.axisAccent, fontWeight: 600, align: "left" },
        axisLabel: { color: th.subColor, fontSize: 10.5 },
        splitLine: { lineStyle: { color: th.gridLine } }
      }
    ];
    option.series = [
      {
        name: `${la} → ${lb} 变化`,
        type: "bar",
        xAxisIndex: 0,
        yAxisIndex: 0,
        barMaxWidth: 28,
        data: deltaItems.map(x => ({
          value: x.bar_val,
          bar_label: x.bar_label,
          itemStyle: {
            color: x.bar_val >= 0 ? posColor : negColor,
            borderRadius: x.bar_val >= 0 ? [3, 3, 0, 0] : [0, 0, 3, 3]
          }
        })),
        label: {
          show: true,
          position: "top",
          fontSize: 10,
          color: th.titleColor,
          formatter: p => (p.data && p.data.bar_label) || String(p.value)
        }
      },
      { name: la, type: "bar", xAxisIndex: 1, yAxisIndex: 1, barMaxWidth: 18, itemStyle: { color: colA, borderRadius: [3, 3, 0, 0] }, data: ratioItems.map(x => x.a) },
      { name: lb, type: "bar", xAxisIndex: 1, yAxisIndex: 1, barMaxWidth: 18, itemStyle: { color: colB, borderRadius: [3, 3, 0, 0] }, data: ratioItems.map(x => x.b) },
      { name: la, type: "bar", xAxisIndex: 2, yAxisIndex: 2, barMaxWidth: 18, itemStyle: { color: colA, borderRadius: [3, 3, 0, 0] }, data: perfItems.map(x => x.a) },
      { name: lb, type: "bar", xAxisIndex: 2, yAxisIndex: 2, barMaxWidth: 18, itemStyle: { color: colB, borderRadius: [3, 3, 0, 0] }, data: perfItems.map(x => x.b) }
    ];
  } else if (spec.children_breakdown && spec.children_breakdown.mode === "joint_ambr_activation") {
    const cb = spec.children_breakdown;
    const items = cb.items || [];
    const armLabels = cb.arm_labels || ["当前数据集"];
    const flagName = cb.feature_flag_field || "codeUsrSpfFlag";
    const palette = th.light ? ["#0284c7", "#7c3aed", "#059669", "#d97706"] : ["#22d3ee", "#a78bfa", "#34d399", "#fbbf24"];
    const statusLabel = (st) => st === "no_srs_match" ? "无SRS匹配" : (st === "matched_flag_all_null" ? "标志位全空" : (st === "ambr_absent" ? "该组无AMBR" : "—"));
    option.tooltip = {
      trigger: "axis",
      axisPointer: { type: "shadow" },
      backgroundColor: th.tooltipBg,
      borderColor: th.tooltipBorder,
      textStyle: { color: th.titleColor, fontSize: 12 },
      formatter: (params) => {
        const arr = Array.isArray(params) ? params : [params];
        if (!arr.length) return "";
        const idx = arr[0].dataIndex;
        const it = items[idx];
        if (!it) return "";
        const lines = [`<b>AMBR=${esc(it.ambr)}</b>（${esc(flagName)} 非空有效口径）`];
        (it.arms || []).forEach((arm, ai) => {
          const lbl = arm.dataset_label || armLabels[ai] || `组${ai + 1}`;
          if (arm.status === "matched_with_flag") {
            const nlStr = arm.null_cnt > 0 ? `，NULL=${arm.null_cnt}条(${arm.null_pct ?? 0}%)，含空参考=${arm.incl_null_pct ?? "—"}%` : "，NULL=0条";
            lines.push(`${esc(lbl)}: <b>${arm.non_null_pct}%</b>（ON=${arm.on_cnt}/非空=${arm.non_null_cnt}${nlStr}）`);
          } else {
            const warnCol = th.workbench ? "#d97706" : "#fbbf24";
            lines.push(`${esc(lbl)}: <b style="color:${warnCol};">${statusLabel(arm.status)}</b>（${esc(arm.unmatched_reason || "无有效样本")}）`);
          }
        });
        return lines.join("<br/>");
      }
    };
    option.legend = {
      top: th.workbench ? (isNarrow ? 34 : 50) : 48,
      left: th.workbench ? 14 : 16,
      data: armLabels,
      pageTextStyle: { color: th.subColor },
      textStyle: { fontSize: th.workbench ? 11.5 : 11, color: th.subColor }
    };
    option.grid = {
      left: th.workbench ? 58 : 60,
      right: th.workbench ? 20 : 24,
      top: th.workbench ? (isNarrow ? 74 : 90) : 88,
      bottom: items.length > 8 ? 64 : 44
    };
    option.xAxis = {
      type: "category",
      data: items.map(it => `AMBR ${it.ambr}`),
      axisLine: { lineStyle: { color: th.sliderBorder } },
      axisTick: { lineStyle: { color: th.sliderBorder } },
      axisLabel: { color: th.subColor, fontSize: 10.5, rotate: items.length > 8 ? 28 : 0 }
    };
    option.yAxis = {
      type: "value",
      min: 0,
      max: 100,
      name: "非空有效生效比例 (%)",
      axisLine: { lineStyle: { color: th.sliderBorder } },
      axisTick: { lineStyle: { color: th.sliderBorder } },
      nameTextStyle: { fontSize: 11, color: th.axisAccent, fontWeight: 600, align: "left" },
      axisLabel: { color: th.subColor, fontSize: 10.5 },
      splitLine: { lineStyle: { color: th.gridLine } }
    };
    option.series = armLabels.map((lbl, ai) => ({
      name: lbl,
      type: "bar",
      barMaxWidth: armLabels.length > 1 ? 22 : 34,
      data: items.map(it => {
        const arm = (it.arms || [])[ai] || {};
        const valid = arm.status === "matched_with_flag" && arm.non_null_pct != null;
        return {
          value: valid ? arm.non_null_pct : 0,
          _valid: valid,
          _status: arm.status || "no_srs_match",
          _nullCnt: arm.null_cnt || 0,
          itemStyle: valid
            ? { color: palette[ai % palette.length], borderRadius: [3, 3, 0, 0] }
            : { color: "rgba(245,158,11,0.20)", borderColor: "#f59e0b", borderWidth: 1, borderType: "dashed" }
        };
      }),
      label: {
        show: true,
        position: "top",
        fontSize: 10,
        color: th.titleColor,
        formatter: (p) => {
          const d = p && p.data;
          if (!d) return "";
          if (!d._valid) return statusLabel(d._status);
          return `${Number(d.value).toFixed(1)}%`;
        }
      }
    }));
  } else {
    const cats = spec.series[0]?.data || [];
    const maxLen = cats.reduce((m, c) => Math.max(m, String(c.name || c.key || "").length), 6);
    const leftPad = Math.min(220, Math.max(108, maxLen * 12));
    if (th.workbench) {
      option.tooltip = {
        trigger: "axis",
        axisPointer: { type: "shadow" },
        backgroundColor: th.tooltipBg,
        borderColor: th.tooltipBorder,
        textStyle: { color: th.titleColor, fontSize: 12 },
        formatter: (params) => {
          const p = Array.isArray(params) ? params[0] : params;
          const raw = cats[p?.dataIndex] || {};
          const pctTxt = raw.pct != null ? ` (${raw.pct}%)` : "";
          return `${esc(p?.name || "")}: ${p?.value ?? 0} 条${pctTxt}`;
        }
      };
      option.grid = { left: 16, right: 86, top: 72, bottom: 28, containLabel: true };
    } else {
      option.grid = { left: leftPad, right: 86, top: 72, bottom: 32 };
    }
    option.xAxis = {
      type: "value",
      axisLine: { lineStyle: { color: th.sliderBorder } },
      axisTick: { lineStyle: { color: th.sliderBorder } },
      splitLine: { lineStyle: { color: th.gridLine } },
      axisLabel: { color: th.subColor }
    };
    option.yAxis = {
      type: "category",
      inverse: true,
      data: cats.map(c => c.name || c.key),
      axisLine: { lineStyle: { color: th.sliderBorder } },
      axisTick: { lineStyle: { color: th.sliderBorder } },
      axisLabel: { color: th.subColor, fontSize: 12 }
    };
    option.series = [{
      type: "bar",
      barMaxWidth: 26,
      data: cats.map(c => ({ value: c.value ?? c.count, pct: c.pct })),
      label: {
        show: true,
        position: "right",
        color: th.titleColor,
        fontSize: 12,
        formatter: p => (p && p.data && p.data.pct != null) ? `${p.value} (${p.data.pct}%)` : `${p.value}`
      }
    }];
  }
  return option;
}

function computeWorkbenchCanvasHeight(spec, opts) {
  const containerH = (opts && opts.containerH) || 400;
  const ktcBarH = (opts && opts.ktcBarH) || 0;
  const isNarrow = Boolean(opts && opts.isNarrow);
  const activeKtc = (opts && opts.activeHmKtc != null) ? String(opts.activeHmKtc) : "all";
  const cells = (spec && spec.facet_cells && spec.facet_cells.length) ? spec.facet_cells : ["default_cell"];
  const nCells = cells.length;
  const cbSpec = (spec && spec.children_breakdown) || {};
  const isHeatmap = Boolean(spec && spec.chart_type === "heatmap");
  const topPx = isHeatmap ? (isNarrow ? 64 : 74) : (isNarrow ? 92 : 108);
  const bottomPx = isHeatmap ? 74 : (isNarrow ? 48 : 62);
  const gapPx = nCells > 1 ? (isNarrow ? 38 : 48) : 0;
  const effTopPx = isHeatmap ? (isNarrow ? 44 : 52) : topPx;
  const effBottomPx = isHeatmap ? (isNarrow ? 44 : 52) : bottomPx;

  let canvasH = Math.max(200, containerH - ktcBarH);
  if (nCells >= 3) {
    const neededH = effTopPx + effBottomPx + nCells * 132 + (nCells - 1) * gapPx;
    canvasH = Math.max(canvasH, neededH);
  }
  if (isHeatmap) {
    let hmRowsPerCell = 6;
    if (cbSpec.mode === "slot_sym_ktc_heatmap") {
      const nRb = Math.max(1, (cbSpec.rb_buckets || []).length);
      const nKtc = (cbSpec.has_ktc && (cbSpec.ktc_values || []).length > 1 && activeKtc === "all")
        ? cbSpec.ktc_values.length
        : 1;
      hmRowsPerCell = nRb * nKtc;
    } else {
      const ysSet = new Set((spec.series || []).flatMap(s => (s.data || []).map(p => p[1])));
      hmRowsPerCell = Math.max(1, ysSet.size);
    }
    if (hmRowsPerCell >= 8 || nCells >= 2) {
      const minHmCellH = Math.max(118, Math.min(280, hmRowsPerCell * 18 + 28));
      const neededHmH = effTopPx + effBottomPx + nCells * minHmCellH + (nCells - 1) * gapPx;
      canvasH = Math.max(canvasH, neededHmH);
    }
  }
  return canvasH;
}

if (typeof window !== "undefined") {
  window.SRSEChartsShared = {
    pad2,
    pad3,
    isIntegerAxisSpec,
    selectVisibleMarkLineIndices,
    formatSlotTime,
    formatUtcMs,
    formatSfnSlotLabel,
    getSeriesCsvTimeAndPtr,
    formatCsvTimeSummary,
    formatCsvTimeHeaderHtml,
    formatCsvTraceFooterHtml,
    buildCausalCouplingOption,
    buildCustomEChartsOption,
    buildEChartsOption,
    computeWorkbenchCanvasHeight
  };
}
