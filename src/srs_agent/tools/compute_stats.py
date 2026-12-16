"""原子工具 2：compute_stats（7 个显式 ComputeStatsOp，与 EvidenceType 严格 1:1 映射）。"""

from __future__ import annotations

import inspect
import time
from typing import Any

from ..data.duckdb_session import bind_primary_metric_view, open_session_duckdb
from ..data.header_norm import sql_ident
from ..data.metrics import (
    check_ab_confounders,
    compute_ab_comparison,
    compute_activation_ratios_three_tier,
    compute_metric_summary,
    rank_subgroups_by_effect,
)
from ..schemas import (
    COMPUTE_STATS_OP_TO_EVIDENCE,
    ClaimableMetric,
    ComputeStatsOp,
    DrillLevel,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint


def _call_with_optional_unit(fn: Any, *args: Any, unit: str | None = None, **kwargs: Any) -> Any:
    """兼容式传递 unit 参数：当底层统计原语支持 unit 关键字时自动传入量纲（如 dBm）。"""
    if unit is not None and "unit" in inspect.signature(fn).parameters:
        kwargs["unit"] = unit
    return fn(*args, **kwargs)


def run_compute_stats(
    rt: ToolRuntime,
    *,
    op: ComputeStatsOp | str,
    dataset_ids: list[str],
    metrics: list[str] | None = None,
    drill_level: DrillLevel = DrillLevel.CELL,
    group_by: str | None = None,
    stratify_by: str = "usrRsrp",
    flag_field: str = "codeUsrSpfFlag",
    window_slots: int = 2000,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
) -> ToolArtifact:
    t0 = time.perf_counter()
    op_enum = ComputeStatsOp(op)
    ev_type = COMPUTE_STATS_OP_TO_EVIDENCE[op_enum]
    target_metrics = metrics or ["usrRsrp", "srsUeNiDb", "preSinr"]

    qfp = compute_query_fingerprint(
        {
            "tool": "compute_stats",
            "op": op_enum.value,
            "ds": sorted(dataset_ids),
            "metrics": sorted(target_metrics),
            "grain": drill_level.value,
            "group_by": group_by,
            "flag_field": flag_field,
            "window_slots": window_slots,
            "scope": scope.model_dump() if scope else {},
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")

    unmapped_queried: list[str] = []
    for m in target_metrics:
        if not rt.catalog.is_mapped_field(m, "l1_srs"):
            unmapped_queried.append(m)

    claims: dict[str, ClaimableMetric] = {}
    suspected_hits: list[dict[str, Any]] = []
    limitations: list[str] = []
    summary_dict: dict[str, Any] = {"op": op_enum.value, "dataset_labels": labels}
    row_count = 0
    cov_status = "complete"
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
        has_l1 = bool(meta.get("has_l1"))
        active_src, avail = bind_primary_metric_view(con, meta, target_metrics)
        summary_dict["active_source_type"] = active_src
        if meta.get("actual_time_range"):
            summary_dict["actual_time_range"] = meta["actual_time_range"]
        valid_metrics = [m for m in target_metrics if m in avail]
        if not valid_metrics and op_enum not in (ComputeStatsOp.CHECK_CONFOUNDERS, ComputeStatsOp.ACTIVATION_RATIO):
            limitations.append(f"所请求指标 {target_metrics} 在当前数据集中均不可用")

        if has_l1:
            aud_total = con.execute("SELECT COUNT(*) FROM v_audit_rows").fetchone()
            if aud_total and int(aud_total[0] or 0) > 0:
                cov_status = "partial"

        if active_src == "none":
            limitations.append("当前会话未挂载可读 L1 SRS 或 L2 537 业务数据")
            highlights = "缺少可读业务数据视图"
            cov_status = "partial"
        elif op_enum == ComputeStatsOp.SUMMARY:
            from ..data.metrics import compute_metric_summary_by_cell

            per_metric: dict[str, Any] = {}
            for m in valid_metrics:
                unit = rt.catalog.get_field_unit(m, active_src)
                st = _call_with_optional_unit(
                    compute_metric_summary, con, m, sentinels=sentinels_map.get(m), unit=unit
                )
                by_cell = (
                    _call_with_optional_unit(
                        compute_metric_summary_by_cell,
                        con,
                        m,
                        sentinels=sentinels_map.get(m),
                        max_cells=10,
                        unit=unit,
                    )
                    if "cell_key" in avail
                    else {}
                )
                if len(by_cell) >= 2:
                    st["by_cell"] = by_cell
                    st["cell_count"] = len(by_cell)
                per_metric[m] = st
                row_count = max(row_count, st["total_rows"])
                if st["p50"] is not None:
                    claims[f"$.metrics.{m}.p50"] = ClaimableMetric(
                        metric_path=f"$.metrics.{m}.p50", value=st["p50"], unit=unit, label=f"{m} P50 中位数"
                    )
                if st["p95"] is not None:
                    claims[f"$.metrics.{m}.p95"] = ClaimableMetric(
                        metric_path=f"$.metrics.{m}.p95", value=st["p95"], unit=unit, label=f"{m} P95"
                    )
                if st["linear_power_mean"] is not None:
                    claims[f"$.metrics.{m}.linear_power_mean"] = ClaimableMetric(
                        metric_path=f"$.metrics.{m}.linear_power_mean",
                        value=st["linear_power_mean"],
                        unit=unit,
                        label=f"{m} 线性功率均值",
                    )
                if st["sentinel_cnt"] > 0:
                    claims[f"$.metrics.{m}.sentinel_cnt"] = ClaimableMetric(
                        metric_path=f"$.metrics.{m}.sentinel_cnt",
                        value=st["sentinel_cnt"],
                        unit="条",
                        label=f"{m} 哨兵屏蔽条数",
                    )
                if st.get("valid_cnt") is not None:
                    claims[f"$.metrics.{m}.valid_cnt"] = ClaimableMetric(
                        metric_path=f"$.metrics.{m}.valid_cnt",
                        value=st["valid_cnt"],
                        unit="条",
                        label=f"{m} 有效样本数",
                    )
                if len(by_cell) >= 2:
                    claims[f"$.metrics.{m}.cell_count"] = ClaimableMetric(
                        metric_path=f"$.metrics.{m}.cell_count",
                        value=len(by_cell),
                        unit="个",
                        label=f"{m} 统计小区数",
                    )
                # V-44 (T1)：多小区时注册分小区 P50/P95/min/max/样本数断言（上限 10 小区，保护断言预算）
                if len(by_cell) >= 2:
                    for ck, cst in list(by_cell.items())[:10]:
                        if cst.get("valid_cnt", 0) <= 0:
                            continue
                        for c_field, c_unit, c_lbl in (
                            ("p50", unit, f"小区 {ck} {m} P50 中位数"),
                            ("p95", unit, f"小区 {ck} {m} P95"),
                            ("min", unit, f"小区 {ck} {m} 最小值"),
                            ("max", unit, f"小区 {ck} {m} 最大值"),
                            ("std_dev", unit, f"小区 {ck} {m} 标准差"),
                            ("valid_cnt", "条", f"小区 {ck} {m} 有效样本数"),
                        ):
                            if cst.get(c_field) is not None:
                                claims[f"$.metrics.{m}.by_cell.{ck}.{c_field}"] = ClaimableMetric(
                                    metric_path=f"$.metrics.{m}.by_cell.{ck}.{c_field}",
                                    value=cst[c_field],
                                    unit=c_unit,
                                    label=c_lbl,
                                )
                        if cst.get("sentinel_cnt", 0) > 0:
                            claims[f"$.metrics.{m}.by_cell.{ck}.sentinel_cnt"] = ClaimableMetric(
                                metric_path=f"$.metrics.{m}.by_cell.{ck}.sentinel_cnt",
                                value=cst["sentinel_cnt"],
                                unit="条",
                                label=f"小区 {ck} {m} 哨兵屏蔽条数",
                            )
                for sv in st.get("suspected_sentinels") or []:
                    suspected_hits.append({"field": m, "value": sv})
                    limitations.append(f"[SUSPECTED_SENTINEL] 未登记字段 {m} 命中疑似硬件边界值 {sv}")
            summary_dict["metrics"] = per_metric
            hl_items: list[str] = []
            for m, v in per_metric.items():
                bc = v.get("by_cell") or {}
                if len(bc) >= 2:
                    bc_str = " | ".join(
                        f"小区{ck}: P50={cv['p50']}, P95={cv['p95']}, range=[{cv['min']}~{cv['max']}]"
                        for ck, cv in list(bc.items())[:6]
                        if cv.get("valid_cnt", 0) > 0
                    )
                    hl_items.append(f"{m} (全局 P50={v['p50']}, P95={v['p95']}; {bc_str})")
                else:
                    hl_items.append(f"{m}: P50={v['p50']}, P95={v['p95']}, valid={v['valid_cnt']}")
            highlights = "; ".join(hl_items) or "无有效统计指标"

        elif op_enum == ComputeStatsOp.COMPARE_GROUPS:
            if len(dataset_ids) < 2:
                limitations.append("compare_groups 至少需要 2 份数据集（A vs B）")
                highlights = "缺少对照组数据集"
            else:
                ds_a, ds_b = dataset_ids[0], dataset_ids[1]
                comps: dict[str, Any] = {}
                for m in valid_metrics:
                    unit = rt.catalog.get_field_unit(m)
                    c_res = _call_with_optional_unit(
                        compute_ab_comparison,
                        con,
                        m,
                        dataset_a=ds_a,
                        dataset_b=ds_b,
                        sentinels=sentinels_map.get(m),
                        unit=unit,
                    )
                    comps[m] = c_res
                    row_count = max(row_count, c_res["arm_a"]["total_rows"] + c_res["arm_b"]["total_rows"])
                    d_p50 = c_res["delta_b_minus_a"]["p50"]
                    d_p95 = c_res["delta_b_minus_a"]["p95"]
                    if d_p50 is not None:
                        claims[f"$.comparisons.{m}.delta_b_minus_a.p50"] = ClaimableMetric(
                            metric_path=f"$.comparisons.{m}.delta_b_minus_a.p50",
                            value=d_p50,
                            unit="dB" if "dB" in unit else unit,
                            label=f"{m} P50 差值 (B-A)",
                        )
                    if d_p95 is not None:
                        claims[f"$.comparisons.{m}.delta_b_minus_a.p95"] = ClaimableMetric(
                            metric_path=f"$.comparisons.{m}.delta_b_minus_a.p95",
                            value=d_p95,
                            unit="dB" if "dB" in unit else unit,
                            label=f"{m} P95 差值 (B-A)",
                        )
                summary_dict["comparisons"] = comps
                highlights = "; ".join(
                    f"{m}: ΔP50={v['delta_b_minus_a']['p50']}, ΔP95={v['delta_b_minus_a']['p95']}"
                    for m, v in comps.items()
                )

        elif op_enum == ComputeStatsOp.CHECK_CONFOUNDERS:
            if len(dataset_ids) >= 2:
                cf = check_ab_confounders(con, dataset_a=dataset_ids[0], dataset_b=dataset_ids[1], available_cols=avail)
                summary_dict["confounders"] = cf
                row_count = cf["arms"]["A"]["valid_rows"] + cf["arms"]["B"]["valid_rows"]
                highlights = (
                    f"混杂漂移={'检测到' if cf['confounder_drift_detected'] else '平稳'} | "
                    + ("; ".join(cf["drift_notes"]) if cf["drift_notes"] else "各项基线一致")
                )
            else:
                limitations.append("check_confounders 需要至少 2 份数据集")
                highlights = "单数据集无需跨臂混杂对比"

        elif op_enum == ComputeStatsOp.STRATIFY_COMPARE:
            if len(dataset_ids) >= 2 and valid_metrics and stratify_by in avail:
                m = valid_metrics[0]
                mq, sq = sql_ident(m), sql_ident(stratify_by)
                da, db_id = dataset_ids[0].replace("'", "''"), dataset_ids[1].replace("'", "''")
                rows = con.execute(
                    f"""
                    WITH binned AS (
                        SELECT dataset_id, FLOOR({sq} / 10.0) * 10 AS bin_val, {mq} AS val
                        FROM v_l1_srs_valid
                        WHERE {sq} IS NOT NULL AND {mq} IS NOT NULL
                    )
                    SELECT
                        a.bin_val,
                        COUNT(a.val) AS na, AVG(a.val) AS ma,
                        COUNT(b.val) AS nb, AVG(b.val) AS mb
                    FROM (SELECT * FROM binned WHERE dataset_id = '{da}') a
                    FULL OUTER JOIN (SELECT * FROM binned WHERE dataset_id = '{db_id}') b
                      ON a.bin_val = b.bin_val
                    GROUP BY a.bin_val
                    ORDER BY a.bin_val
                    """
                ).fetchall()
                buckets = [
                    {
                        "bucket": r[0],
                        "n_a": int(r[1] or 0),
                        "mean_a": round(float(r[2]), 4) if r[2] is not None else None,
                        "n_b": int(r[3] or 0),
                        "mean_b": round(float(r[4]), 4) if r[4] is not None else None,
                        "delta": round(float(r[4]) - float(r[2]), 4) if (r[2] is not None and r[4] is not None) else None,
                    }
                    for r in rows
                    if r[0] is not None
                ]
                summary_dict["stratify_by"] = stratify_by
                summary_dict["metric"] = m
                summary_dict["buckets"] = buckets
                row_count = sum(b["n_a"] + b["n_b"] for b in buckets)
                highlights = f"按 {stratify_by} 分桶对比 {m}，共 {len(buckets)} 个可比区间"
            else:
                limitations.append("分层对比缺少双臂数据集或分桶列")
                highlights = "分层对比条件不足"

        elif op_enum == ComputeStatsOp.RANK_SUBGROUPS:
            m = valid_metrics[0] if valid_metrics else None
            grp_col = group_by or {
                DrillLevel.CELL: "cell_key",
                DrillLevel.SEGMENT: "segment_id",
                DrillLevel.RESOURCE: "resourceId",
                DrillLevel.FREQ_RB: "freqUserRbStart",
                DrillLevel.SYM_RB: "symIdx",
            }.get(drill_level, "cell_key")
            unit_sg = rt.catalog.get_field_unit(m, active_src) if m else ""
            if m and grp_col in avail:
                ranked = rank_subgroups_by_effect(
                    con,
                    m,
                    group_col=grp_col,
                    dataset_a=dataset_ids[0] if len(dataset_ids) >= 2 else None,
                    dataset_b=dataset_ids[1] if len(dataset_ids) >= 2 else None,
                )
                summary_dict["metric"] = m
                summary_dict["group_col"] = grp_col
                summary_dict["subgroups"] = ranked
                row_count = len(ranked)
                if ranked:
                    top = ranked[0]
                    claims["$.subgroups[0].effect_size"] = ClaimableMetric(
                        metric_path="$.subgroups[0].effect_size",
                        value=top["effect_size"],
                        unit="",
                        label=f"Top-1 异常子群 {grp_col}={top['group_value']} 效应量",
                    )
                    # 注册 Top-6 子群的 P50 / 均值 / 样本数，支撑时频域（如 symIdx）零幻觉定量报告（IB-01）
                    for s_idx, sg in enumerate(ranked[:6]):
                        gv = sg.get("group_value")
                        if sg.get("p50") is not None:
                            claims[f"$.subgroups[{s_idx}].p50"] = ClaimableMetric(
                                metric_path=f"$.subgroups[{s_idx}].p50",
                                value=round(float(sg["p50"]), 3),
                                unit=unit_sg,
                                label=f"子群 {grp_col}={gv} {m} P50",
                            )
                        elif sg.get("mean") is not None:
                            claims[f"$.subgroups[{s_idx}].mean"] = ClaimableMetric(
                                metric_path=f"$.subgroups[{s_idx}].mean",
                                value=round(float(sg["mean"]), 3),
                                unit=unit_sg,
                                label=f"子群 {grp_col}={gv} {m} 均值",
                            )
                        if sg.get("n") is not None:
                            claims[f"$.subgroups[{s_idx}].n"] = ClaimableMetric(
                                metric_path=f"$.subgroups[{s_idx}].n",
                                value=int(sg["n"]),
                                unit="条",
                                label=f"子群 {grp_col}={gv} 样本数",
                            )
                    # 计算 Top-1 与最平稳子群（或其余子群中位）的极差，突出 TDD 符号/子带干扰差
                    sg_p50s = [
                        (sg.get("group_value"), float(sg["p50"]))
                        for sg in ranked
                        if sg.get("p50") is not None
                    ]
                    if len(sg_p50s) >= 2:
                        hi_g, hi_v = max(sg_p50s, key=lambda x: x[1])
                        lo_g, lo_v = min(sg_p50s, key=lambda x: x[1])
                        spread = round(hi_v - lo_v, 3)
                        summary_dict["subgroup_spread"] = {
                            "high_group": hi_g,
                            "high_p50": round(hi_v, 3),
                            "low_group": lo_g,
                            "low_p50": round(lo_v, 3),
                            "delta": spread,
                        }
                        claims["$.subgroup_spread.delta"] = ClaimableMetric(
                            metric_path="$.subgroup_spread.delta",
                            value=spread,
                            unit="dB" if "dB" in unit_sg else unit_sg,
                            label=f"{grp_col} 最高({hi_g})与最低({lo_g})子群 {m} P50 极差",
                        )
                    highlights = (
                        f"Top-1 局部差异子群: {grp_col}={top['group_value']} "
                        f"(effect_size={top['effect_size']}, p50={top.get('p50')})"
                    )
                else:
                    highlights = f"按 {grp_col} 未检出显著子群差异"

                # IB-01 频域干扰数组分解：若数据集包含 freqAntNi[*] 或 srsLocCellNiPerSeg[*]，补充各频段/天线 P50 统计
                freq_ni_cols = sorted(
                    [
                        c
                        for c in avail
                        if c.startswith("freqAntNi[") or c.startswith("srsLocCellNiPerSeg[")
                    ],
                    key=lambda x: (x.split("[")[0], int(x.split("[")[1].rstrip("]")) if "[" in x and x.split("[")[1].rstrip("]").isdigit() else 0),
                )
                if freq_ni_cols and (m == "srsUeNiDb" or "ni" in m.lower()):
                    freq_stats: list[dict[str, Any]] = []
                    for fc in freq_ni_cols[:16]:
                        fq = sql_ident(fc)
                        frow = con.execute(
                            f"""
                            SELECT COUNT({fq}), QUANTILE_CONT({fq}, 0.50), AVG({fq})
                            FROM v_l1_srs_valid
                            WHERE {fq} IS NOT NULL AND {fq} NOT IN (32767, -32768, 65535)
                            """
                        ).fetchone()
                        if frow and int(frow[0] or 0) > 0 and frow[1] is not None:
                            item = {
                                "col": fc,
                                "valid_cnt": int(frow[0]),
                                "p50": round(float(frow[1]), 3),
                                "mean": round(float(frow[2]), 3) if frow[2] is not None else None,
                            }
                            freq_stats.append(item)
                    if freq_stats:
                        summary_dict["freq_domain_ni_arrays"] = freq_stats
                        for fi, fs in enumerate(freq_stats[:8]):
                            claims[f"$.freq_domain_ni_arrays[{fi}].p50"] = ClaimableMetric(
                                metric_path=f"$.freq_domain_ni_arrays[{fi}].p50",
                                value=fs["p50"],
                                unit="dBm",
                                label=f"频域干扰数组 {fs['col']} P50",
                            )
                        if len(freq_stats) >= 2:
                            hi_f = max(freq_stats, key=lambda x: x["p50"])
                            lo_f = min(freq_stats, key=lambda x: x["p50"])
                            f_spread = round(hi_f["p50"] - lo_f["p50"], 3)
                            summary_dict["freq_domain_ni_spread"] = {
                                "high_col": hi_f["col"],
                                "high_p50": hi_f["p50"],
                                "low_col": lo_f["col"],
                                "low_p50": lo_f["p50"],
                                "delta": f_spread,
                            }
                            claims["$.freq_domain_ni_spread.delta"] = ClaimableMetric(
                                metric_path="$.freq_domain_ni_spread.delta",
                                value=f_spread,
                                unit="dB",
                                label=f"频域干扰数组最高({hi_f['col']})与最低({lo_f['col']})极差",
                            )
                            highlights += f"；频域数组 {hi_f['col']}(P50={hi_f['p50']}) vs {lo_f['col']}(P50={lo_f['p50']}, Δ={f_spread} dB)"
            else:
                limitations.append(f"子群扫描缺少指标或分组列 {grp_col}")
                highlights = "子群扫描列不可用"

        elif op_enum == ComputeStatsOp.ACTIVATION_RATIO and not has_l1:
            cov_status = "partial"
            limitations.append(
                f"当前仅挂载 L2 537 调度数据，缺少 L1 SRS 原始文件及特性生效标志列（{flag_field}），无法统计特性生效比例与未生效原因"
            )
            summary_dict["activation"] = {}
            summary_dict["flag_field"] = flag_field
            highlights = f"缺少 L1 SRS 数据，无法统计 {flag_field} 特性生效情况"

        elif op_enum == ComputeStatsOp.ACTIVATION_RATIO:
            per_ds: dict[str, Any] = {}
            hl_parts: list[str] = []
            for did in dataset_ids:
                ar = compute_activation_ratios_three_tier(con, flag_field, dataset_id=did, available_cols=avail)
                per_ds[did] = ar
                ds_cov = ar.get("coverage_status") or cov_status
                fn = ar.get("funnel") or {}
                if fn:
                    # 无论 flag 列非空还是全空，都注册完整漏斗计数（原始总行数 -> 流控过滤 -> 流控后有效 -> DTX剔除 -> 纳入统计 -> ON / OFF / NULL为空）
                    funnel_specs = [
                        ("raw_total_rows", "原始总行数"),
                        ("dropped_flow_rows", "流控/异常过滤行数"),
                        ("valid_flow_rows", "流控后有效行数"),
                        ("dtx_excluded_rows", "DTX 剔除行数"),
                        ("evaluated_rows", "纳入统计条目数"),
                        ("flag_on_cnt", f"{flag_field}=1 生效行数"),
                        ("flag_off_cnt", f"{flag_field}=0 未生效行数"),
                        ("flag_null_cnt", f"{flag_field} 为空(NULL)行数"),
                        ("flag_other_cnt", f"{flag_field} 其他异常值行数"),
                    ]
                    for fk, flabel in funnel_specs:
                        if fk in fn and fn[fk] is not None:
                            claims[f"$.activation.{did}.funnel.{fk}"] = ClaimableMetric(
                                metric_path=f"$.activation.{did}.funnel.{fk}",
                                value=fn[fk],
                                unit="条",
                                label=f"{labels[did]} {flabel}",
                                coverage_status=ds_cov,
                            )

                sw = ar.get("switch_summary") or {}
                if sw:
                    for sk, slabel in (
                        ("switch_on_cnt", "srsSpfSwitch=1 开关开启行数"),
                        ("switch_off_cnt", "srsSpfSwitch=0 开关关闭行数"),
                        ("switch_null_cnt", "srsSpfSwitch 为空行数"),
                    ):
                        claims[f"$.activation.{did}.switch_summary.{sk}"] = ClaimableMetric(
                            metric_path=f"$.activation.{did}.switch_summary.{sk}",
                            value=sw[sk],
                            unit="条",
                            label=f"{labels[did]} {slabel}",
                            coverage_status=ds_cov,
                        )

                if ar.get("available"):
                    row_count += int(ar["record"]["total"])
                    tier_units = {"record": "条", "sounding_round": "轮", "segment": "段"}
                    tier_names = {"record": "条目级", "sounding_round": "轮发去重级", "segment": "连接段级"}
                    for tier in ("record", "sounding_round", "segment"):
                        t_info = ar[tier]
                        u = tier_units[tier]
                        tn = tier_names[tier]
                        claims[f"$.activation.{did}.{tier}.total"] = ClaimableMetric(
                            metric_path=f"$.activation.{did}.{tier}.total",
                            value=t_info["total"],
                            unit=u,
                            label=f"{labels[did]} {tn}总数",
                            coverage_status=t_info["coverage_status"],
                        )
                        claims[f"$.activation.{did}.{tier}.on_cnt"] = ClaimableMetric(
                            metric_path=f"$.activation.{did}.{tier}.on_cnt",
                            value=t_info["on_cnt"],
                            unit=u,
                            label=f"{labels[did]} {tn}生效数",
                            coverage_status=t_info["coverage_status"],
                        )
                        claims[f"$.activation.{did}.{tier}.off_cnt"] = ClaimableMetric(
                            metric_path=f"$.activation.{did}.{tier}.off_cnt",
                            value=t_info["off_cnt"],
                            unit=u,
                            label=f"{labels[did]} {tn}未生效数",
                            coverage_status=t_info["coverage_status"],
                        )
                        claims[f"$.activation.{did}.{tier}.unknown_cnt"] = ClaimableMetric(
                            metric_path=f"$.activation.{did}.{tier}.unknown_cnt",
                            value=t_info["unknown_cnt"],
                            unit=u,
                            label=f"{labels[did]} {tn}为空/混态数",
                            coverage_status=t_info["coverage_status"],
                        )
                        claims[f"$.activation.{did}.{tier}.on_ratio"] = ClaimableMetric(
                            metric_path=f"$.activation.{did}.{tier}.on_ratio",
                            value=t_info["on_ratio"],
                            unit="ratio",
                            label=f"{labels[did]} {tn}生效占比",
                            is_exact_ratio=True,
                            coverage_status=t_info["coverage_status"],
                        )

                    # 注册已观测有效样本扇区占比（非全量精确比率，明确标注“已观测口径”）
                    for obs_k, obs_lbl in (
                        ("observed_on_pct", "已观测有效样本中生效(ON)占比"),
                        ("observed_off_pct", "已观测有效样本中未生效(OFF)占比"),
                        ("observed_null_pct", "已观测有效样本中标志位为空(NULL)占比"),
                    ):
                        if obs_k in fn and fn[obs_k] is not None:
                            claims[f"$.activation.{did}.funnel.{obs_k}"] = ClaimableMetric(
                                metric_path=f"$.activation.{did}.funnel.{obs_k}",
                                value=fn[obs_k],
                                unit="%",
                                label=f"{labels[did]} {obs_lbl}",
                                is_exact_ratio=False,
                                coverage_status=ds_cov,
                            )

                    # 注册固化 SPF 未生效（OFF）5 条件多因拆解、残余待查与 Layer-2 共现线索
                    ob = ar.get("off_breakdown") or {}
                    if ob:
                        for ok, olbl, ounit in (
                            ("explained_off_cnt", "可由 5 条件明确解释的未生效数", "条"),
                            ("explained_off_pct", "可由 5 条件明确解释的未生效占比", "%"),
                            ("residual_off_cnt", "5 条件全满足仍未生效(残余待查)数", "条"),
                            ("residual_off_pct", "5 条件全满足仍未生效(残余待查)占比", "%"),
                            ("unfilled_off_unknown_cnt", "因条件列缺失/为空未明原因的未生效数", "条"),
                            ("unfilled_off_unknown_pct", "因条件列缺失/为空未明原因的未生效占比", "%"),
                            ("unexpected_on_cnt", "必要条件明确不满足但仍生效(异常误生效)数", "条"),
                        ):
                            if ok in ob and ob[ok] is not None:
                                claims[f"$.activation.{did}.off_breakdown.{ok}"] = ClaimableMetric(
                                    metric_path=f"$.activation.{did}.off_breakdown.{ok}",
                                    value=ob[ok],
                                    unit=ounit,
                                    label=f"{labels[did]} {olbl}",
                                    is_exact_ratio=False,
                                    coverage_status=ds_cov,
                                )
                        for r_idx, r_item in enumerate(ob.get("reasons") or []):
                            claims[f"$.activation.{did}.off_breakdown.reasons[{r_idx}].cnt"] = ClaimableMetric(
                                metric_path=f"$.activation.{did}.off_breakdown.reasons[{r_idx}].cnt",
                                value=r_item["cnt"],
                                unit="条",
                                label=f"{labels[did]} 未生效原因[{r_item['condition_id']}]命中数",
                                is_exact_ratio=False,
                                coverage_status=ds_cov,
                            )
                            claims[f"$.activation.{did}.off_breakdown.reasons[{r_idx}].pct_of_off"] = ClaimableMetric(
                                metric_path=f"$.activation.{did}.off_breakdown.reasons[{r_idx}].pct_of_off",
                                value=r_item["pct_of_off"],
                                unit="%",
                                label=f"{labels[did]} 未生效原因[{r_item['condition_id']}]占OFF内部比例",
                                is_exact_ratio=False,
                                coverage_status=ds_cov,
                            )
                        l2 = ob.get("layer2_clues") or {}
                        for lk, llbl in (
                            ("terminal_shape_mismatch_cnt", "c4失败且非1T4R/2T4R终端形态共现数"),
                            ("non_serving_comp_cnt", "c4失败且非服务协作测量(compFlag!=0)共现数"),
                            ("residual_screening_disabled_cnt", "残余未生效中频分筛选关闭(spfFreqEnFlag=0)数"),
                            ("residual_cdt_disabled_cnt", "残余未生效中CDT筛选关闭(spfFreqCdtEnFlag=0)数"),
                        ):
                            if lk in l2 and l2[lk] is not None:
                                claims[f"$.activation.{did}.off_breakdown.layer2_clues.{lk}"] = ClaimableMetric(
                                    metric_path=f"$.activation.{did}.off_breakdown.layer2_clues.{lk}",
                                    value=l2[lk],
                                    unit="条",
                                    label=f"{labels[did]} {llbl}",
                                    is_exact_ratio=False,
                                    coverage_status=ds_cov,
                                )

                    ob_hl = ""
                    if ob and int(ob.get("off_total") or 0) > 0:
                        top_r = [
                            f"{r['short_label']}={r['cnt']}条({r['pct_of_off']}%)"
                            for r in (ob.get("reasons") or [])
                            if r.get("cnt", 0) > 0
                        ][:3]
                        if top_r:
                            ob_hl = f", OFF主因=[{'; '.join(top_r)}]"
                        elif ob.get("residual_off_cnt", 0) > 0:
                            ob_hl = f", 残余待查={ob['residual_off_cnt']}条({ob['residual_off_pct']}%)"
                        elif ob.get("unfilled_off_unknown_cnt", 0) > 0:
                            ob_hl = f", 缺列/空值未明={ob['unfilled_off_unknown_cnt']}条({ob['unfilled_off_unknown_pct']}%)"

                    hl_parts.append(
                        f"{labels[did]}({flag_field}): 原始={fn.get('raw_total_rows')}条, 流控过滤={fn.get('dropped_flow_rows')}条, "
                        f"流控后有效={fn.get('valid_flow_rows')}条, 纳入统计={fn.get('evaluated_rows')}条 "
                        f"[ON={fn.get('flag_on_cnt')}({fn.get('observed_on_pct')}%), OFF={fn.get('flag_off_cnt')}({fn.get('observed_off_pct')}%), NULL为空={fn.get('flag_null_cnt')}({fn.get('observed_null_pct')}%)], "
                        f"轮发={ar['sounding_round']['on_cnt']}/{ar['sounding_round']['total']}轮, "
                        f"连接段={ar['segment']['on_cnt']}/{ar['segment']['total']}段{ob_hl} (覆盖={ds_cov})"
                    )
                else:
                    row_count += int(fn.get("evaluated_rows") or 0)
                    limitations.append(str(ar.get("reason") or f"字段 {flag_field} 不可用"))
                    hl_parts.append(
                        f"{labels[did]}({flag_field}全空/缺失): 原始={fn.get('raw_total_rows')}条, 流控过滤={fn.get('dropped_flow_rows')}条, "
                        f"流控后有效={fn.get('valid_flow_rows')}条, 标志位为空={fn.get('flag_null_cnt')}条"
                    )
            summary_dict["activation"] = per_ds
            summary_dict["flag_field"] = flag_field
            highlights = "；".join(hl_parts) if hl_parts else f"字段 {flag_field} 在当前数据集中不可用"

        elif op_enum == ComputeStatsOp.WINDOW_SERIES:
            m = valid_metrics[0] if valid_metrics else None
            if m:
                mq = sql_ident(m)
                w = max(1, int(window_slots))
                rows = con.execute(
                    f"""
                    SELECT CAST(FLOOR(radio_slot / {w}) * {w} AS BIGINT) AS win_start,
                           COUNT({mq}) AS n,
                           QUANTILE_CONT({mq}, 0.50) AS p50,
                           QUANTILE_CONT({mq}, 0.95) AS p95
                    FROM v_l1_srs_valid
                    WHERE radio_slot IS NOT NULL AND {mq} IS NOT NULL
                    GROUP BY win_start
                    ORDER BY win_start
                    """
                ).fetchall()
                series = [
                    {"win_start": int(r[0]), "n": int(r[1]), "p50": round(float(r[2]), 4), "p95": round(float(r[3]), 4)}
                    for r in rows
                ]
                summary_dict["metric"] = m
                summary_dict["window_slots"] = w
                summary_dict["windows"] = series
                row_count = len(series)
                highlights = f"{m} 按 {w} slot 分窗聚合共 {len(series)} 个时间窗"

    return rt.register_artifact(
        tool_name="compute_stats",
        op=op_enum.value,
        evidence_type=ev_type,
        grain=drill_level,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="compute_stats",
            op=op_enum.value,
            dataset_ids=dataset_ids,
            metrics=target_metrics,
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
        unmapped_fields_queried=unmapped_queried,
        suspected_sentinels_hit=suspected_hits,
    )
