"""原子工具 3：analyze_series（profile / changepoint / coupling 显式 op 路由）。"""

from __future__ import annotations

import time
from typing import Any

from ..data.duckdb_session import open_session_duckdb
from ..data.waveform import (
    analyze_metric_coupling,
    extract_6d_waveform_profile,
    scan_changepoints,
    scan_co_moving_metrics,
)
from ..schemas import (
    ANALYZE_SERIES_OP_TO_EVIDENCE,
    AnalyzeSeriesOp,
    ClaimableMetric,
    DrillLevel,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint


def run_analyze_series(
    rt: ToolRuntime,
    *,
    op: AnalyzeSeriesOp | str,
    dataset_ids: list[str],
    metrics: list[str],
    drill_level: DrillLevel = DrillLevel.RESOURCE,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    event_anchor: dict[str, Any] | None = None,
    scan_all: bool = False,
) -> ToolArtifact:
    t0 = time.perf_counter()
    op_enum = AnalyzeSeriesOp(op)
    ev_type = ANALYZE_SERIES_OP_TO_EVIDENCE[op_enum]
    qfp = compute_query_fingerprint(
        {
            "tool": "analyze_series",
            "op": op_enum.value,
            "ds": sorted(dataset_ids),
            "metrics": sorted(metrics),
            "grain": drill_level.value,
            "scope": scope.model_dump() if scope else {},
            "event_anchor": event_anchor or {},
            "scan_all": bool(scan_all),
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    claims: dict[str, ClaimableMetric] = {}
    summary_dict: dict[str, Any] = {"op": op_enum.value}
    limitations: list[str] = []
    row_count = 0
    highlights = ""

    with open_session_duckdb(
        rt.db,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
        threads=rt.settings.duckdb_threads,
        memory_limit=rt.settings.duckdb_memory_limit,
    ) as (con, meta):
        avail = set(meta["l1_columns"])
        if meta.get("actual_time_range"):
            summary_dict["actual_time_range"] = meta["actual_time_range"]
        ds_target = dataset_ids[0] if dataset_ids else None

        if op_enum == AnalyzeSeriesOp.PROFILE:
            profs: dict[str, Any] = {}
            for m in metrics:
                if m not in avail:
                    limitations.append(f"指标 {m} 不在当前数据集活跃列中")
                    continue
                p = extract_6d_waveform_profile(con, m, dataset_id=ds_target)
                profs[m] = p
                row_count = max(row_count, int(p.get("sample_count", 0)))
                if p.get("jitter_mean_abs_diff") is not None:
                    claims[f"$.profiles.{m}.jitter_mean_abs_diff"] = ClaimableMetric(
                        metric_path=f"$.profiles.{m}.jitter_mean_abs_diff",
                        value=p["jitter_mean_abs_diff"],
                        unit=rt.catalog.get_field_unit(m),
                        label=f"{m} 一阶差分抖动率",
                    )
            summary_dict["profiles"] = profs
            highlights = "; ".join(
                f"{m}: p50={p.get('level_p50')}, jitter={p.get('jitter_mean_abs_diff')}, iqr={p.get('dispersion_iqr')}"
                for m, p in profs.items()
            ) or "无有效波形特征"

        elif op_enum == AnalyzeSeriesOp.CHANGEPOINT:
            m = next((x for x in metrics if x in avail), None)
            if m:
                cp = scan_changepoints(
                    con,
                    m,
                    dataset_id=ds_target,
                    available_cols=avail,
                    actual_time_range=meta.get("actual_time_range"),
                )
                summary_dict["changepoint_scan"] = cp
                cps = cp["changepoints"]
                total_det = int(cp.get("total_detected_changepoints") or len(cps))
                row_count = total_det
                unit = rt.catalog.get_field_unit(m)

                # 先注册跨小区同帧分歧（cross_cell_divergences，最多 4 处分时段代表），避免被大量变点断言挤出配额
                divs = cp.get("cross_cell_divergences") or []
                div_hl: list[str] = []
                for j, dv in enumerate(divs[:4]):
                    claims[f"$.changepoint_scan.cross_cell_divergences[{j}].val_a"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.cross_cell_divergences[{j}].val_a",
                        value=dv["val_a"],
                        unit=unit,
                        label=f"同帧分歧#{j+1}({dv['wall_time']}/SFN {dv['sfn']}) 小区 {dv['cell_a']} 数值",
                    )
                    claims[f"$.changepoint_scan.cross_cell_divergences[{j}].val_b"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.cross_cell_divergences[{j}].val_b",
                        value=dv["val_b"],
                        unit=unit,
                        label=f"同帧分歧#{j+1}({dv['wall_time']}/SFN {dv['sfn']}) 小区 {dv['cell_b']} 数值",
                    )
                    claims[f"$.changepoint_scan.cross_cell_divergences[{j}].abs_diff"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.cross_cell_divergences[{j}].abs_diff",
                        value=dv["abs_diff"],
                        unit=unit,
                        label=f"同帧分歧#{j+1}({dv['cell_a']} vs {dv['cell_b']}) 绝对差值",
                    )
                    claims[f"$.changepoint_scan.cross_cell_divergences[{j}].median_abs_diff"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.cross_cell_divergences[{j}].median_abs_diff",
                        value=dv["median_abs_diff"],
                        unit=unit,
                        label=f"{dv['cell_a']} vs {dv['cell_b']} 全时段同帧差值中位数",
                    )
                    div_hl.append(
                        f"{dv['wall_time']}(SFN {dv['sfn']}): {dv['cell_a']}={dv['val_a']} vs {dv['cell_b']}={dv['val_b']} (|Δ|={dv['abs_diff']}, 中位差={dv['median_abs_diff']})"
                    )

                if cps:
                    parts_hl: list[str] = []
                    for i, ev in enumerate(cps[:12]):
                        claims[f"$.changepoint_scan.changepoints[{i}].value_before"] = ClaimableMetric(
                            metric_path=f"$.changepoint_scan.changepoints[{i}].value_before",
                            value=ev["value_before"],
                            unit=unit,
                            label=f"小区 {ev['cell_key']} 突变#{i+1}({ev['wall_time']}/SFN {ev['sfn']})前值",
                        )
                        claims[f"$.changepoint_scan.changepoints[{i}].value_after"] = ClaimableMetric(
                            metric_path=f"$.changepoint_scan.changepoints[{i}].value_after",
                            value=ev["value_after"],
                            unit=unit,
                            label=f"小区 {ev['cell_key']} 突变#{i+1}({ev['wall_time']}/SFN {ev['sfn']})后值",
                        )
                        claims[f"$.changepoint_scan.changepoints[{i}].step_delta"] = ClaimableMetric(
                            metric_path=f"$.changepoint_scan.changepoints[{i}].step_delta",
                            value=ev["step_delta"],
                            unit=unit,
                            label=f"小区 {ev['cell_key']} 突变#{i+1}({ev['pattern']})瞬时跳变",
                        )
                        peer_txt = ""
                        stable_peers = [p for p in ev.get("peer_cells_same_frame", []) if not p["mutated_near_same_frame"]]
                        if stable_peers:
                            peer_txt = "；同帧期平稳小区: " + ", ".join(
                                f"{p['cell_key']}({p['min_val']})" if p["min_val"] == p["max_val"]
                                else f"{p['cell_key']}({p['min_val']}~{p['max_val']})"
                                for p in stable_peers
                            )
                        osc_txt = f"；{ev['post_oscillation']}" if ev.get("post_oscillation") else ""
                        parts_hl.append(
                            f"小区 {ev['cell_key']} 于 {ev['wall_time']} (SFN {ev['sfn']}, slot={ev['radio_slot']}) "
                            f"发生{ev['pattern']}: {ev['value_before']} → {ev['value_after']} (Δ={ev['step_delta']:+g}){osc_txt}{peer_txt}"
                        )
                    trunc_txt = f"（展示 {len(cps)} 处分时段代表）" if total_det > len(cps) else ""
                    highlights = f"共检出 {total_det} 处 {m} 显著突变{trunc_txt}：" + " ｜ ".join(parts_hl)
                elif cp.get("total_samples", 0) == 0:
                    atr = cp.get("actual_time_range")
                    atr_txt = f"（当前数据集实际覆盖时间范围：{atr[0]} ~ {atr[1]}）" if atr else ""
                    limitations.append(f"指定过滤条件下 {m} 命中 0 条有效样本{atr_txt}")
                    highlights = f"{m} 在当前时间/过滤范围内命中 0 条样本{atr_txt}"
                else:
                    otr = cp.get("observed_time_range")
                    otr_txt = f"（观测时间 {otr[0]} ~ {otr[1]}，共 {cp.get('total_samples', 0)} 条样本）" if otr else ""
                    highlights = f"{m} 未检出显著阶跃突变{otr_txt}（配置切换边界 {len(cp['config_boundaries'])} 处）"

                if div_hl:
                    highlights += "；跨小区同帧代表分歧：" + " ｜ ".join(div_hl)
            else:
                limitations.append(f"变点扫描指标 {metrics} 不可用")
                highlights = "指标不可用"

        elif op_enum == AnalyzeSeriesOp.COUPLING:
            valid = [m for m in metrics if m in avail]
            if (scan_all or len(valid) == 1) and valid:
                anchor = valid[0]
                coup = scan_co_moving_metrics(
                    con,
                    anchor,
                    available_cols=avail,
                    dataset_id=ds_target,
                    event_anchor=event_anchor,
                )
                summary_dict["coupling"] = coup
                row_count = int(coup["paired_samples"])
                if coup.get("anchor_before") is not None:
                    claims["$.coupling.anchor_before"] = ClaimableMetric(
                        metric_path="$.coupling.anchor_before",
                        value=coup["anchor_before"],
                        unit="",
                        label=f"{anchor} 事件前基线值",
                    )
                if coup.get("anchor_after") is not None:
                    claims["$.coupling.anchor_after"] = ClaimableMetric(
                        metric_path="$.coupling.anchor_after",
                        value=coup["anchor_after"],
                        unit="",
                        label=f"{anchor} 事件后瞬态值",
                    )
                co_list = coup.get("co_moving_metrics") or []
                for idx, item in enumerate(co_list[:6]):
                    m_name = item["metric"]
                    if item.get("val_before") is not None:
                        claims[f"$.coupling.co_moving_metrics[{idx}].val_before"] = ClaimableMetric(
                            metric_path=f"$.coupling.co_moving_metrics[{idx}].val_before",
                            value=item["val_before"],
                            unit="",
                            label=f"伴随指标 {m_name} 事件前值",
                        )
                    if item.get("val_after") is not None:
                        claims[f"$.coupling.co_moving_metrics[{idx}].val_after"] = ClaimableMetric(
                            metric_path=f"$.coupling.co_moving_metrics[{idx}].val_after",
                            value=item["val_after"],
                            unit="",
                            label=f"伴随指标 {m_name} 事件后值",
                        )
                    if item.get("delta") is not None:
                        claims[f"$.coupling.co_moving_metrics[{idx}].delta"] = ClaimableMetric(
                            metric_path=f"$.coupling.co_moving_metrics[{idx}].delta",
                            value=item["delta"],
                            unit="",
                            label=f"伴随指标 {m_name} 变化量",
                        )
                    if item.get("spearman_rho") is not None:
                        claims[f"$.coupling.co_moving_metrics[{idx}].spearman_rho"] = ClaimableMetric(
                            metric_path=f"$.coupling.co_moving_metrics[{idx}].spearman_rho",
                            value=item["spearman_rho"],
                            unit="",
                            label=f"{anchor} 与 {m_name} Spearman ρ",
                        )
                st_list = coup.get("stable_reference_metrics") or []
                for idx, item in enumerate(st_list[:4]):
                    m_name = item["metric"]
                    if item.get("val_before") is not None:
                        claims[f"$.coupling.stable_reference_metrics[{idx}].val_before"] = ClaimableMetric(
                            metric_path=f"$.coupling.stable_reference_metrics[{idx}].val_before",
                            value=item["val_before"],
                            unit="",
                            label=f"平稳对照 {m_name} 事件前值",
                        )
                    if item.get("val_after") is not None:
                        claims[f"$.coupling.stable_reference_metrics[{idx}].val_after"] = ClaimableMetric(
                            metric_path=f"$.coupling.stable_reference_metrics[{idx}].val_after",
                            value=item["val_after"],
                            unit="",
                            label=f"平稳对照 {m_name} 事件后值",
                        )
                if co_list:
                    top_desc = "；".join(
                        f"{c['metric']}({c['val_before']}→{c['val_after']}, ρ={c['spearman_rho']})"
                        if c.get("val_before") is not None
                        else f"{c['metric']}(ρ={c['spearman_rho']})"
                        for c in co_list[:4]
                    )
                    highlights = f"以 {anchor} 为锚点全表扫描 {coup['scanned_metric_count']} 个数值指标，发现 {len(co_list)} 个显著伴随变化指标：{top_desc}"
                else:
                    st_names = "、".join(s["metric"] for s in st_list[:4])
                    highlights = f"以 {anchor} 为锚点全表扫描 {coup['scanned_metric_count']} 个数值指标，事件窗内未发现显著跟随跳变指标（平稳对照：{st_names}）"
            elif len(valid) >= 2:
                mx, my = valid[0], valid[1]
                coup = analyze_metric_coupling(con, mx, my, dataset_id=ds_target)
                summary_dict["coupling"] = coup
                row_count = int(coup["paired_samples"])
                if coup["spearman_rho"] is not None:
                    claims["$.coupling.spearman_rho"] = ClaimableMetric(
                        metric_path="$.coupling.spearman_rho",
                        value=coup["spearman_rho"],
                        unit="",
                        label=f"{mx} 与 {my} Spearman 秩相关系数",
                    )
                highlights = f"{mx} ↔ {my} 配对 {row_count} 点，Spearman ρ={coup['spearman_rho']} ({coup['coupling_strength']})"
            else:
                limitations.append("coupling 需要至少 1 个有效锚点指标")
                highlights = "有效锚点指标不足"

    return rt.register_artifact(
        tool_name="analyze_series",
        op=op_enum.value,
        evidence_type=ev_type,
        grain=drill_level,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="analyze_series",
            op=op_enum.value,
            dataset_ids=dataset_ids,
            metrics=metrics,
            evidence_type=ev_type,
            drill_level=drill_level,
            scope=scope,
        ),
        row_count=row_count,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
