"""原子工具 3：analyze_series（profile / changepoint / coupling 显式 op 路由）。"""

from __future__ import annotations

import time
from typing import Any

from ..data.duckdb_session import bind_primary_metric_view, open_session_duckdb, resolve_session_scs_khz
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

_PSEUDO_NON_MEASUREMENT_UNITS_LOWER: frozenset[str] = frozenset(
    {"raw", "id", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "none", "null"}
)


def _sanitize_display_unit(unit: str | None) -> str:
    """剥离伪单位（raw/id/flag/enum 等非物理量纲），防止泄漏至 ClaimableMetric 与摘要。"""
    u = str(unit or "").strip()
    if u.lower() in _PSEUDO_NON_MEASUREMENT_UNITS_LOWER:
        return ""
    return u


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
    peer_cell: str | None = None,
    focus_metrics: list[str] | None = None,
    focus_arrays: list[str] | None = None,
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
            "peer_cell": peer_cell or "",
            "focus_metrics": sorted(focus_metrics or []),
            "focus_arrays": sorted(focus_arrays or []),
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
        active_src, avail = bind_primary_metric_view(con, meta, metrics)
        summary_dict["active_source_type"] = active_src
        if meta.get("actual_time_range"):
            summary_dict["actual_time_range"] = meta["actual_time_range"]
        ds_target = dataset_ids[0] if dataset_ids else None
        session_scs = resolve_session_scs_khz(rt.db, con, [ds_target] if ds_target else dataset_ids, meta)
        summary_dict["scs_khz"] = session_scs

        if active_src == "none":
            limitations.append("当前会话未挂载可读 L1 SRS 或 L2 537 数据，无法执行时序分析")
            highlights = "缺少可读业务数据视图"
        elif op_enum == AnalyzeSeriesOp.PROFILE:
            profs: dict[str, Any] = {}
            for m in metrics:
                if m not in avail:
                    limitations.append(f"指标 {m} 不在当前数据集活跃列中")
                    continue
                p = extract_6d_waveform_profile(con, m, dataset_id=ds_target)
                profs[m] = p
                row_count = max(row_count, int(p.get("sample_count", 0)))
                unit_m = _sanitize_display_unit(rt.catalog.get_field_unit(m, active_src))
                if p.get("jitter_mean_abs_diff") is not None:
                    claims[f"$.profiles.{m}.jitter_mean_abs_diff"] = ClaimableMetric(
                        metric_path=f"$.profiles.{m}.jitter_mean_abs_diff",
                        value=p["jitter_mean_abs_diff"],
                        unit=unit_m,
                        label=f"{m} 一阶差分抖动率",
                    )
                by_cell_p = p.get("by_cell") or {}
                if len(by_cell_p) >= 2:
                    for ck in sorted(by_cell_p.keys())[:10]:
                        cp_c = by_cell_p[ck]
                        if cp_c.get("jitter_mean_abs_diff") is not None:
                            claims[f"$.profiles.{m}.by_cell.{ck}.jitter_mean_abs_diff"] = ClaimableMetric(
                                metric_path=f"$.profiles.{m}.by_cell.{ck}.jitter_mean_abs_diff",
                                value=cp_c["jitter_mean_abs_diff"],
                                unit=unit_m,
                                label=f"小区 {ck} {m} 一阶差分抖动率",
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
                    scs_khz=session_scs,
                    actual_time_range=meta.get("actual_time_range"),
                )
                summary_dict["changepoint_scan"] = cp
                cps = cp["changepoints"]
                total_det = int(cp.get("total_detected_changepoints") or len(cps))
                ep_cnt = int(cp.get("event_cluster_count") or 0)
                sust_cnt = int(cp.get("sustained_step_episode_count") or 0)
                spike_cnt = int(cp.get("isolated_spike_episode_count") or 0)
                row_count = total_det
                unit = _sanitize_display_unit(rt.catalog.get_field_unit(m, active_src))

                # T2 双口径计数声明：独立突变事件簇（持续阶跃 + 孤立尖峰）与原始逐帧跳变总数
                claims["$.changepoint_scan.event_cluster_count"] = ClaimableMetric(
                    metric_path="$.changepoint_scan.event_cluster_count",
                    value=ep_cnt,
                    unit="次",
                    label=f"{m} 独立突变事件数（去重聚类后）",
                )
                claims["$.changepoint_scan.sustained_step_episode_count"] = ClaimableMetric(
                    metric_path="$.changepoint_scan.sustained_step_episode_count",
                    value=sust_cnt,
                    unit="次",
                    label=f"{m} 持续阶跃/平台转移类独立突变次数",
                )
                claims["$.changepoint_scan.isolated_spike_episode_count"] = ClaimableMetric(
                    metric_path="$.changepoint_scan.isolated_spike_episode_count",
                    value=spike_cnt,
                    unit="次",
                    label=f"{m} 单帧/孤立毛刺类独立突变次数",
                )
                claims["$.changepoint_scan.total_detected_changepoints"] = ClaimableMetric(
                    metric_path="$.changepoint_scan.total_detected_changepoints",
                    value=total_det,
                    unit="处",
                    label=f"{m} 原始逐帧跳变点总数",
                )
                claims["$.changepoint_scan.total_samples"] = ClaimableMetric(
                    metric_path="$.changepoint_scan.total_samples",
                    value=int(cp.get("total_samples") or 0),
                    unit="条",
                    label=f"{m} 变点扫描有效样本数",
                )
                cp["displayed_changepoint_count"] = len(cps)
                claims["$.changepoint_scan.displayed_changepoint_count"] = ClaimableMetric(
                    metric_path="$.changepoint_scan.displayed_changepoint_count",
                    value=len(cps),
                    unit="处",
                    label=f"{m} 精选展示代表突变数",
                )
                for tb_k, tb_v in (cp.get("time_bucket_summary") or {}).items():
                    claims[f"$.changepoint_scan.time_bucket_summary.{tb_k}"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.time_bucket_summary.{tb_k}",
                        value=int(tb_v),
                        unit="次",
                        label=f"{m} {tb_k} 时段原始跳变次数",
                    )
                for ck, ce in list((cp.get("cell_episode_counts") or {}).items())[:10]:
                    claims[f"$.changepoint_scan.cell_episode_counts.{ck}.total_episodes"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.cell_episode_counts.{ck}.total_episodes",
                        value=int(ce.get("total_episodes") or 0),
                        unit="次",
                        label=f"小区 {ck} {m} 独立突变事件数",
                    )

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

                # 注册聚类事件代表点数值声明（最多 12 处）
                cevs = cp.get("clustered_events") or []
                for i, ev in enumerate(cevs[:12]):
                    claims[f"$.changepoint_scan.clustered_events[{i}].value_before"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.clustered_events[{i}].value_before",
                        value=ev["value_before"],
                        unit=unit,
                        label=f"小区 {ev['cell_key']} 独立事件#{i+1}({ev['wall_time']}/SFN {ev['sfn']})前值",
                    )
                    claims[f"$.changepoint_scan.clustered_events[{i}].value_after"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.clustered_events[{i}].value_after",
                        value=ev["value_after"],
                        unit=unit,
                        label=f"小区 {ev['cell_key']} 独立事件#{i+1}({ev['wall_time']}/SFN {ev['sfn']})后值",
                    )
                    claims[f"$.changepoint_scan.clustered_events[{i}].step_delta"] = ClaimableMetric(
                        metric_path=f"$.changepoint_scan.clustered_events[{i}].step_delta",
                        value=ev["step_delta"],
                        unit=unit,
                        label=f"小区 {ev['cell_key']} 独立事件#{i+1}({ev['pattern']})瞬时跳变",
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
                    highlights = (
                        f"共识别 {ep_cnt} 次独立突变事件（持续阶跃 {sust_cnt} 次、孤立尖峰 {spike_cnt} 次；对应 {total_det} 处原始逐帧跳变{trunc_txt}）："
                        + " ｜ ".join(parts_hl)
                    )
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
            if not scan_all and len(metrics) >= 2 and len(valid) < 2:
                # T4 缺失指标显式边界：禁止静默退化为单指标全表扫描
                missing = [m for m in metrics if m not in avail]
                summary_dict["coupling"] = {
                    "mode": "pairwise_coupling_missing",
                    "metric_x": metrics[0],
                    "metric_y": metrics[1],
                    "missing_metrics": missing,
                    "paired_samples": 0,
                }
                limitations.append(f"双指标联动所需字段缺失或全为空：{', '.join(missing)}")
                highlights = f"无法计算 {metrics[0]} 与 {metrics[1]} 配对联动（缺失列：{', '.join(missing)}）"
            elif (scan_all or len(valid) == 1) and valid:
                anchor = valid[0]
                coup = scan_co_moving_metrics(
                    con,
                    anchor,
                    available_cols=avail,
                    dataset_id=ds_target,
                    event_anchor=event_anchor,
                    scs_khz=session_scs,
                    peer_cell=peer_cell,
                    focus_metrics=focus_metrics,
                    focus_arrays=focus_arrays,
                    catalog=rt.catalog,
                )
                summary_dict["coupling"] = coup
                row_count = int(coup["paired_samples"])

                def _reg(path: str, val: Any, label: str, unit_s: str = "") -> None:
                    if val is None:
                        return
                    claims[path] = ClaimableMetric(
                        metric_path=path,
                        value=val,
                        unit=_sanitize_display_unit(unit_s),
                        label=label,
                    )

                co_list = coup.get("co_moving_metrics") or []
                coup["co_moving_metric_count"] = len(co_list)
                _reg("$.coupling.anchor_before", coup.get("anchor_before"), f"{anchor} 事件前基线值")
                _reg("$.coupling.anchor_after", coup.get("anchor_after"), f"{anchor} 事件后瞬态值")
                _reg("$.coupling.paired_samples", int(coup.get("paired_samples") or 0), f"{anchor} 局部窗口样本数", "条")
                _reg("$.coupling.scanned_metric_count", int(coup.get("scanned_metric_count") or 0), f"{anchor} 全表扫描数值观测指标数", "个")
                _reg("$.coupling.co_moving_metric_count", len(co_list), f"{anchor} 检出伴随指标数", "个")

                for idx, item in enumerate(co_list[:6]):
                    m_name = item["metric"]
                    _reg(f"$.coupling.co_moving_metrics[{idx}].val_before", item.get("val_before"), f"伴随指标 {m_name} 事件前值")
                    _reg(f"$.coupling.co_moving_metrics[{idx}].val_after", item.get("val_after"), f"伴随指标 {m_name} 事件后值")
                    _reg(f"$.coupling.co_moving_metrics[{idx}].delta", item.get("delta"), f"伴随指标 {m_name} 变化量")
                    _reg(f"$.coupling.co_moving_metrics[{idx}].spearman_rho", item.get("spearman_rho"), f"{anchor} 与 {m_name} Spearman ρ")

                st_list = coup.get("stable_reference_metrics") or []
                for idx, item in enumerate(st_list[:4]):
                    m_name = item["metric"]
                    _reg(f"$.coupling.stable_reference_metrics[{idx}].val_before", item.get("val_before"), f"平稳对照 {m_name} 事件前值")
                    _reg(f"$.coupling.stable_reference_metrics[{idx}].val_after", item.get("val_after"), f"平稳对照 {m_name} 事件后值")

                # 注册双小区 DiD 差分对照声明（Top 5）
                did_list = coup.get("did_comparison") or []
                for idx, item in enumerate(did_list[:5]):
                    m_name = item["metric"]
                    _reg(f"$.coupling.did_comparison[{idx}].target_pre", item.get("target_pre"), f"DiD {m_name} 目标小区事件前值")
                    _reg(f"$.coupling.did_comparison[{idx}].target_post", item.get("target_post"), f"DiD {m_name} 目标小区事件后值")
                    _reg(f"$.coupling.did_comparison[{idx}].target_delta", item.get("target_delta"), f"DiD {m_name} 目标小区变化量")
                    _reg(f"$.coupling.did_comparison[{idx}].peer_pre", item.get("peer_pre"), f"DiD {m_name} 对照小区事件前值")
                    _reg(f"$.coupling.did_comparison[{idx}].peer_post", item.get("peer_post"), f"DiD {m_name} 对照小区事件后值")
                    _reg(f"$.coupling.did_comparison[{idx}].peer_delta", item.get("peer_delta"), f"DiD {m_name} 对照小区变化量")
                    _reg(f"$.coupling.did_comparison[{idx}].did_delta", item.get("did_delta"), f"DiD {m_name} 双小区差分 Δ(Target-Peer)")
                    _reg(f"$.coupling.did_comparison[{idx}].pre_gap", item.get("pre_gap"), f"DiD {m_name} 事件前双小区电平差")
                    _reg(f"$.coupling.did_comparison[{idx}].post_gap", item.get("post_gap"), f"DiD {m_name} 事件后双小区电平差")

                # 注册 Lead-Lag 领先/滞后时序声明（Top 5）
                ll_list = coup.get("lead_lag_analysis") or []
                for idx, item in enumerate(ll_list[:5]):
                    m_name = item["metric"]
                    role = item.get("temporal_role", "")
                    _reg(f"$.coupling.lead_lag_analysis[{idx}].onset_lead_frames", item.get("onset_lead_frames"), f"时序 {m_name}({role}) 起偏先行帧数")
                    _reg(f"$.coupling.lead_lag_analysis[{idx}].best_lag_frames", item.get("best_lag_frames"), f"时序 {m_name}({role}) 互相关峰值滞后帧数")
                    _reg(f"$.coupling.lead_lag_analysis[{idx}].peak_corr", item.get("peak_corr"), f"时序 {m_name}({role}) 峰值相关系数")

                # 注册 1D 阈值规则声明（Top 5）
                thr_list = coup.get("threshold_rules") or []
                for idx, item in enumerate(thr_list[:5]):
                    m_name = item["metric"]
                    _reg(f"$.coupling.threshold_rules[{idx}].threshold", item.get("threshold"), f"阈值规则 {m_name} 最优分割门限 T*")
                    _reg(f"$.coupling.threshold_rules[{idx}].p_anomaly_triggered", item.get("p_anomaly_triggered"), f"阈值规则 {m_name} 触发态异常率")
                    _reg(f"$.coupling.threshold_rules[{idx}].p_anomaly_not_triggered", item.get("p_anomaly_not_triggered"), f"阈值规则 {m_name} 未触发态异常率")
                    _reg(f"$.coupling.threshold_rules[{idx}].lift", item.get("lift"), f"阈值规则 {m_name} 异常提升度 Lift")
                    _reg(f"$.coupling.threshold_rules[{idx}].target_cross_lead_frames", item.get("target_cross_lead_frames"), f"阈值规则 {m_name} 目标小区越阈领先帧数")
                    _reg(f"$.coupling.threshold_rules[{idx}].peer_extreme_value", item.get("peer_extreme_value"), f"阈值规则 {m_name} 对照小区极值")

                # 注册离散/配置状态翻转声明（Top 6）
                disc_list = coup.get("discrete_flips") or []
                for idx, item in enumerate(disc_list[:6]):
                    m_name = item["metric"]
                    _reg(f"$.coupling.discrete_flips[{idx}].pre_top_rate", item.get("pre_top_rate"), f"离散状态 {m_name} 事件前主模态占比")
                    _reg(f"$.coupling.discrete_flips[{idx}].post_top_rate", item.get("post_top_rate"), f"离散状态 {m_name} 事件后主模态占比")
                    _reg(f"$.coupling.discrete_flips[{idx}].lead_frames", item.get("lead_frames"), f"离散状态 {m_name} 翻转领先帧数")

                # 注册数组族事件切片变化声明（Top 4）
                arr_list = coup.get("array_metric_changes") or []
                for idx, item in enumerate(arr_list[:4]):
                    m_name = item["metric_name"]
                    _reg(f"$.coupling.array_metric_changes[{idx}].target_pre", item.get("target_pre"), f"数组族 {m_name} 目标小区事件前均值")
                    _reg(f"$.coupling.array_metric_changes[{idx}].target_post", item.get("target_post"), f"数组族 {m_name} 目标小区事件后均值")
                    _reg(f"$.coupling.array_metric_changes[{idx}].target_delta", item.get("target_delta"), f"数组族 {m_name} 目标小区变化量")
                    _reg(f"$.coupling.array_metric_changes[{idx}].peer_delta", item.get("peer_delta"), f"数组族 {m_name} 对照小区变化量")
                    _reg(f"$.coupling.array_metric_changes[{idx}].did_delta", item.get("did_delta"), f"数组族 {m_name} 双小区差分")

                hl_extra: list[str] = []
                if coup.get("peer_cell"):
                    hl_extra.append(f"对照小区={coup['peer_cell']}")
                if ll_list and ll_list[0].get("temporal_role") == "LEADING":
                    hl_extra.append(f"领先指标={ll_list[0]['metric']}(+{ll_list[0].get('onset_lead_frames')}帧)")
                if thr_list:
                    t0_r = thr_list[0]
                    hl_extra.append(f"阈值规则={t0_r['metric']}{t0_r['direction']}{t0_r['threshold']}(lift={t0_r['lift']})")
                if any(d.get("flipped") for d in disc_list):
                    fl_n = ",".join(d["metric"] for d in disc_list if d.get("flipped"))[:40]
                    hl_extra.append(f"离散翻转={fl_n}")
                if arr_list:
                    hl_extra.append(f"数组族变化={arr_list[0]['metric_name']}(Δ={arr_list[0]['target_delta']})")
                extra_txt = ("；" + "，".join(hl_extra)) if hl_extra else ""

                if co_list:
                    top_desc = "；".join(
                        f"{c['metric']}({c['val_before']}→{c['val_after']}, ρ={c['spearman_rho']})"
                        if c.get("val_before") is not None
                        else f"{c['metric']}(ρ={c['spearman_rho']})"
                        for c in co_list[:4]
                    )
                    highlights = f"以 {anchor} 为锚点全表扫描 {coup['scanned_metric_count']} 个数值指标，发现 {len(co_list)} 个显著伴随变化指标：{top_desc}{extra_txt}"
                else:
                    st_names = "、".join(s["metric"] for s in st_list[:4])
                    highlights = f"以 {anchor} 为锚点全表扫描 {coup['scanned_metric_count']} 个数值指标，事件窗内未发现显著跟随跳变指标（平稳对照：{st_names}）{extra_txt}"
            elif len(valid) >= 2:
                mx, my = valid[0], valid[1]
                coup = analyze_metric_coupling(con, mx, my, dataset_id=ds_target, scs_khz=session_scs)
                summary_dict["coupling"] = coup
                row_count = int(coup["paired_samples"])
                ux = _sanitize_display_unit(rt.catalog.get_field_unit(mx, active_src))
                uy = _sanitize_display_unit(rt.catalog.get_field_unit(my, active_src))

                def _reg_p(path: str, val: Any, label: str, unit_s: str = "") -> None:
                    if val is None:
                        return
                    claims[path] = ClaimableMetric(
                        metric_path=path,
                        value=val,
                        unit=_sanitize_display_unit(unit_s),
                        label=label,
                    )

                _reg_p("$.coupling.spearman_rho", coup.get("spearman_rho"), f"{mx} 与 {my} Spearman 秩相关系数")
                _reg_p("$.coupling.pearson_r", coup.get("pearson_r"), f"{mx} 与 {my} Pearson 相关系数")
                _reg_p("$.coupling.x_start_med", coup.get("x_start_med"), f"{mx} 起始段中位数", ux)
                _reg_p("$.coupling.x_end_med", coup.get("x_end_med"), f"{mx} 结束段中位数", ux)
                _reg_p("$.coupling.x_delta", coup.get("x_delta"), f"{mx} 起止增量", ux)
                _reg_p("$.coupling.y_start_med", coup.get("y_start_med"), f"{my} 起始段中位数", uy)
                _reg_p("$.coupling.y_end_med", coup.get("y_end_med"), f"{my} 结束段中位数", uy)
                _reg_p("$.coupling.y_delta", coup.get("y_delta"), f"{my} 起止增量", uy)
                _reg_p("$.coupling.diff_start_med", coup.get("diff_start_med"), f"{my}-{mx} 起始差值中位数")
                _reg_p("$.coupling.diff_end_med", coup.get("diff_end_med"), f"{my}-{mx} 结束差值中位数")
                _reg_p("$.coupling.diff_delta", coup.get("diff_delta"), f"{my}-{mx} 差值变化量")
                _reg_p("$.coupling.lead_lag_frames", coup.get("lead_lag_frames"), f"{mx} 相对 {my} 互相关领先帧数", "帧")
                _reg_p("$.coupling.paired_samples", int(coup.get("paired_samples") or 0), f"{mx} 与 {my} 配对有效观测数", "条")

                per_cell_c = coup.get("per_cell") or {}
                for ck in sorted(per_cell_c.keys())[:10]:
                    cc = per_cell_c[ck]
                    _reg_p(f"$.coupling.per_cell.{ck}.spearman_rho", cc.get("spearman_rho"), f"小区 {ck} {mx} 与 {my} Spearman ρ")
                    _reg_p(f"$.coupling.per_cell.{ck}.pearson_r", cc.get("pearson_r"), f"小区 {ck} {mx} 与 {my} Pearson r")
                    _reg_p(f"$.coupling.per_cell.{ck}.x_start_med", cc.get("x_start_med"), f"小区 {ck} {mx} 起始段中位数", ux)
                    _reg_p(f"$.coupling.per_cell.{ck}.x_end_med", cc.get("x_end_med"), f"小区 {ck} {mx} 结束段中位数", ux)
                    _reg_p(f"$.coupling.per_cell.{ck}.x_delta", cc.get("x_delta"), f"小区 {ck} {mx} 起止增量", ux)
                    _reg_p(f"$.coupling.per_cell.{ck}.y_start_med", cc.get("y_start_med"), f"小区 {ck} {my} 起始段中位数", uy)
                    _reg_p(f"$.coupling.per_cell.{ck}.y_end_med", cc.get("y_end_med"), f"小区 {ck} {my} 结束段中位数", uy)
                    _reg_p(f"$.coupling.per_cell.{ck}.y_delta", cc.get("y_delta"), f"小区 {ck} {my} 起止增量", uy)
                    _reg_p(f"$.coupling.per_cell.{ck}.diff_delta", cc.get("diff_delta"), f"小区 {ck} {my}-{mx} 差值变化量")
                    _reg_p(f"$.coupling.per_cell.{ck}.lead_lag_frames", cc.get("lead_lag_frames"), f"小区 {ck} 互相关领先帧数", "帧")
                    _reg_p(f"$.coupling.per_cell.{ck}.paired_samples", int(cc.get("paired_samples") or 0), f"小区 {ck} {mx} 与 {my} 配对样本数", "条")

                cell_hl = "；".join(
                    f"小区 {ck}: ρ={cc.get('spearman_rho')}({cc.get('trend_pattern')})"
                    for ck, cc in list(per_cell_c.items())[:4]
                )
                highlights = (
                    f"{mx} ↔ {my} 配对 {row_count} 点，全局 Spearman ρ={coup['spearman_rho']} ({coup['coupling_strength']})"
                    + (f"；分小区：{cell_hl}" if cell_hl else "")
                )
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
