"""原子工具 3：analyze_series（profile / changepoint / coupling 显式 op 路由）。"""

from __future__ import annotations

import time
from typing import Any

from ..data.duckdb_session import open_session_duckdb
from ..data.waveform import analyze_metric_coupling, extract_6d_waveform_profile, scan_changepoints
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
                cp = scan_changepoints(con, m, dataset_id=ds_target, available_cols=avail)
                summary_dict["changepoint_scan"] = cp
                cps = cp["changepoints"]
                row_count = len(cps)
                if cps:
                    top = cps[0]
                    claims["$.changepoint_scan.changepoints[0].delta"] = ClaimableMetric(
                        metric_path="$.changepoint_scan.changepoints[0].delta",
                        value=top["delta"],
                        unit=rt.catalog.get_field_unit(m),
                        label=f"{m} 显著变点前后均值跳变",
                    )
                    highlights = f"检出 {len(cps)} 处变点，最强变点位于 {top['cell_key']} slot={top['radio_slot']} (Δ={top['delta']})"
                else:
                    highlights = f"{m} 未检出显著阶跃变点（配置切换边界 {len(cp['config_boundaries'])} 处）"
            else:
                limitations.append(f"变点扫描指标 {metrics} 不可用")
                highlights = "指标不可用"

        elif op_enum == AnalyzeSeriesOp.COUPLING:
            valid = [m for m in metrics if m in avail]
            if len(valid) >= 2:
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
                limitations.append("coupling 需要至少 2 个有效指标")
                highlights = "有效配对指标不足"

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
