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


_PSEUDO_NON_MEASUREMENT_UNITS_LOWER: frozenset[str] = frozenset(
    {"raw", "id", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "none", "null"}
)


def _sanitize_display_unit(unit: str | None) -> str:
    """剥离伪单位（raw/id/flag/enum 等非物理量纲），防止泄漏至 ClaimableMetric 与摘要。"""
    u = str(unit or "").strip()
    if u.lower() in _PSEUDO_NON_MEASUREMENT_UNITS_LOWER:
        return ""
    return u


def _call_with_optional_unit(fn: Any, *args: Any, unit: str | None = None, **kwargs: Any) -> Any:
    """兼容式传递 unit 参数：当底层统计原语支持 unit 关键字时自动传入量纲（如 dBm）。"""
    if unit is not None and "unit" in inspect.signature(fn).parameters:
        kwargs["unit"] = unit
    return fn(*args, **kwargs)


def _detect_tdd_remote_cli_decay(
    sym_p50_rows: list[tuple[int, float, int]],
    *,
    min_decay_db: float = 3.0,
) -> dict[str, Any] | None:
    """检测 TDD 远端交叉时隙干扰 / 大气波导符号衰减指纹（前序 symIdx<=11 显著高于后序 symIdx>=12 且呈清晰回落趋势）。"""
    valid = sorted(
        [(int(sy), float(p50), int(n)) for sy, p50, n in sym_p50_rows if sy is not None and p50 is not None and n >= 1],
        key=lambda x: x[0],
    )
    early = [(sy, p50, n) for sy, p50, n in valid if sy <= 11]
    late = [(sy, p50, n) for sy, p50, n in valid if sy >= 12]
    if not early or not late:
        return None
    early_sym, early_p50, early_n = max(early, key=lambda x: x[1])
    late_sym, late_p50, late_n = min(late, key=lambda x: x[1])
    decay_db = round(early_p50 - late_p50, 3)
    if decay_db < min_decay_db:
        return None
    early_mean = sum(p for _, p, _ in early) / len(early)
    late_mean = sum(p for _, p, _ in late) / len(late)
    if early_mean <= late_mean:
        return None
    # 确保从高干扰前序符号向后序符号总体呈衰减回落（无后序符号显著反超前序峰值）
    if any(p > early_p50 + 0.5 for sy, p, _ in valid if early_sym < sy <= late_sym):
        return None
    return {
        "early_sym": int(early_sym),
        "early_p50": round(float(early_p50), 3),
        "early_n": int(early_n),
        "late_sym": int(late_sym),
        "late_p50": round(float(late_p50), 3),
        "late_n": int(late_n),
        "total_n": sum(n for _, _, n in valid),
        "decay_db": decay_db,
    }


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
        for m in target_metrics:
            if not (
                rt.catalog.is_mapped_field(m, active_src)
                or rt.catalog.is_mapped_field(m, "l1_srs")
                or rt.catalog.is_mapped_field(m, "l2_537")
            ):
                unmapped_queried.append(m)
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
                unit = _sanitize_display_unit(rt.catalog.get_field_unit(m, active_src))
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
                    unit = _sanitize_display_unit(rt.catalog.get_field_unit(m, active_src))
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
            unit_sg = _sanitize_display_unit(rt.catalog.get_field_unit(m, active_src)) if m else ""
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
                total_obs_n = sum(int(sg.get("n") or 0) for sg in ranked)
                row_count = total_obs_n
                if ranked:
                    top = ranked[0]
                    claims["$.subgroups[0].effect_size"] = ClaimableMetric(
                        metric_path="$.subgroups[0].effect_size",
                        value=top["effect_size"],
                        unit="",
                        label=f"Top-1 异常子群 {grp_col}={top['group_value']} 效应量",
                        sample_size=int(top.get("n") or 0) or total_obs_n,
                    )
                    # 注册 Top-6 子群的 P50 / 均值 / 样本数，支撑时频域（如 symIdx）零幻觉定量报告（IB-01）
                    for s_idx, sg in enumerate(ranked[:6]):
                        gv = sg.get("group_value")
                        sg_n = int(sg["n"]) if sg.get("n") is not None else None
                        if sg.get("p50") is not None:
                            claims[f"$.subgroups[{s_idx}].p50"] = ClaimableMetric(
                                metric_path=f"$.subgroups[{s_idx}].p50",
                                value=round(float(sg["p50"]), 3),
                                unit=unit_sg,
                                label=f"子群 {grp_col}={gv} {m} P50",
                                sample_size=sg_n,
                            )
                        elif sg.get("mean") is not None:
                            claims[f"$.subgroups[{s_idx}].mean"] = ClaimableMetric(
                                metric_path=f"$.subgroups[{s_idx}].mean",
                                value=round(float(sg["mean"]), 3),
                                unit=unit_sg,
                                label=f"子群 {grp_col}={gv} {m} 均值",
                                sample_size=sg_n,
                            )
                        if sg_n is not None:
                            claims[f"$.subgroups[{s_idx}].n"] = ClaimableMetric(
                                metric_path=f"$.subgroups[{s_idx}].n",
                                value=sg_n,
                                unit="条",
                                label=f"子群 {grp_col}={gv} 样本数",
                                sample_size=sg_n,
                            )
                    # 计算 Top-1 与最平稳子群（或其余子群中位）的极差，突出 TDD 符号/子带干扰差
                    sg_p50s = [
                        (sg.get("group_value"), float(sg["p50"]), int(sg.get("n") or 0))
                        for sg in ranked
                        if sg.get("p50") is not None
                    ]
                    if len(sg_p50s) >= 2:
                        hi_g, hi_v, hi_n = max(sg_p50s, key=lambda x: x[1])
                        lo_g, lo_v, lo_n = min(sg_p50s, key=lambda x: x[1])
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
                            sample_size=(hi_n + lo_n) or total_obs_n,
                        )
                    highlights = (
                        f"Top-1 局部差异子群: {grp_col}={top['group_value']} "
                        f"(effect_size={top['effect_size']}, p50={top.get('p50')})"
                    )
                else:
                    highlights = f"按 {grp_col} 未检出显著子群差异"

                # V-53: 按 AMBR 分组时补充每个 AMBR 的分布（P10/P50/P95/均值/min~max/std）与前半→后半时序变化趋势
                if grp_col == "ambr":
                    from ..data.joint_l1_l2 import _natural_ambr_sort_key

                    crnti_cnt_sql = "COUNT(DISTINCT crnti)" if "crnti" in avail else "0"
                    has_rslot = "radio_slot" in avail
                    ambr_rows = con.execute(
                        f"""
                        WITH base AS (
                            SELECT
                                TRIM(CAST(ambr AS VARCHAR)) AS ak,
                                CAST({sql_ident(m)} AS DOUBLE) AS val,
                                {('radio_slot' if has_rslot else '0')} AS rslot
                                {(', crnti' if 'crnti' in avail else '')}
                            FROM v_l1_srs_valid
                            WHERE ambr IS NOT NULL AND TRIM(CAST(ambr AS VARCHAR)) != ''
                              AND {sql_ident(m)} IS NOT NULL
                        ),
                        bounds AS (
                            SELECT ak, (MIN(rslot) + MAX(rslot)) / 2.0 AS mid_slot
                            FROM base
                            GROUP BY ak
                        )
                        SELECT
                            b.ak,
                            COUNT(b.val) AS n,
                            {crnti_cnt_sql} AS crnti_cnt,
                            QUANTILE_CONT(b.val, 0.10) AS p10,
                            QUANTILE_CONT(b.val, 0.50) AS p50,
                            QUANTILE_CONT(b.val, 0.95) AS p95,
                            AVG(b.val) AS mean_v,
                            COALESCE(STDDEV_SAMP(b.val), 0.0) AS std_v,
                            MIN(b.val) AS min_v,
                            MAX(b.val) AS max_v,
                            QUANTILE_CONT(b.val, 0.50) FILTER (WHERE b.rslot <= bd.mid_slot) AS first_p50,
                            QUANTILE_CONT(b.val, 0.50) FILTER (WHERE b.rslot > bd.mid_slot) AS second_p50
                        FROM base b
                        JOIN bounds bd ON b.ak = bd.ak
                        GROUP BY b.ak
                        """
                    ).fetchall()
                    ambr_profiles: list[dict[str, Any]] = []
                    for r in sorted(ambr_rows, key=lambda x: _natural_ambr_sort_key(str(x[0]))):
                        ak_s = str(r[0])
                        min_v = round(float(r[8]), 3) if r[8] is not None else None
                        max_v = round(float(r[9]), 3) if r[9] is not None else None
                        fp50 = round(float(r[10]), 3) if r[10] is not None else None
                        sp50 = round(float(r[11]), 3) if r[11] is not None else None
                        tdelta = round(sp50 - fp50, 3) if (fp50 is not None and sp50 is not None) else None
                        span_v = round(max_v - min_v, 3) if (min_v is not None and max_v is not None) else None
                        ambr_profiles.append(
                            {
                                "ambr": ak_s,
                                "n": int(r[1] or 0),
                                "crnti_count": int(r[2] or 0),
                                "p10": round(float(r[3]), 3) if r[3] is not None else None,
                                "p50": round(float(r[4]), 3) if r[4] is not None else None,
                                "p95": round(float(r[5]), 3) if r[5] is not None else None,
                                "mean": round(float(r[6]), 3) if r[6] is not None else None,
                                "std": round(float(r[7]), 3) if r[7] is not None else None,
                                "min_val": min_v,
                                "max_val": max_v,
                                "span": span_v,
                                "first_half_p50": fp50,
                                "second_half_p50": sp50,
                                "trend_delta": tdelta,
                            }
                        )
                    if ambr_profiles:
                        summary_dict["ambr_profiles"] = ambr_profiles
                        summary_dict["ambr_count"] = len(ambr_profiles)
                        ambr_total_n = sum(int(ap.get("n") or 0) for ap in ambr_profiles)
                        claims["$.ambr_count"] = ClaimableMetric(
                            metric_path="$.ambr_count",
                            value=len(ambr_profiles),
                            unit="个",
                            label="已识别 AMBR 总数",
                            sample_size=ambr_total_n or None,
                        )
                        d_unit = "dB" if "dB" in unit_sg else unit_sg
                        for a_idx, ap in enumerate(ambr_profiles[:8]):
                            ak_s = ap["ambr"]
                            ap_n = int(ap["n"])
                            for fld, u_val, lbl_sfx in (
                                ("p50", unit_sg, "P50"),
                                ("p95", unit_sg, "P95"),
                                ("mean", unit_sg, "均值"),
                                ("std", d_unit, "标准差"),
                                ("min_val", unit_sg, "最小值"),
                                ("max_val", unit_sg, "最大值"),
                                ("trend_delta", d_unit, "前后半段P50变化量"),
                            ):
                                if ap.get(fld) is not None:
                                    claims[f"$.ambr_profiles[{a_idx}].{fld}"] = ClaimableMetric(
                                        metric_path=f"$.ambr_profiles[{a_idx}].{fld}",
                                        value=ap[fld],
                                        unit=u_val,
                                        label=f"AMBR={ak_s} {m} {lbl_sfx}",
                                        sample_size=ap_n,
                                    )
                            claims[f"$.ambr_profiles[{a_idx}].n"] = ClaimableMetric(
                                metric_path=f"$.ambr_profiles[{a_idx}].n",
                                value=ap_n,
                                unit="条",
                                label=f"AMBR={ak_s} 有效样本数",
                                sample_size=ap_n,
                            )
                            if ap.get("crnti_count"):
                                claims[f"$.ambr_profiles[{a_idx}].crnti_count"] = ClaimableMetric(
                                    metric_path=f"$.ambr_profiles[{a_idx}].crnti_count",
                                    value=int(ap["crnti_count"]),
                                    unit="个",
                                    label=f"AMBR={ak_s} 关联 C-RNTI 数",
                                    sample_size=ap_n,
                                )
                        highlights = (
                            f"已按 AMBR 拆解 {m} 的变化趋势与分布，共覆盖 {len(ambr_profiles)} 个 AMBR"
                            f"（{', '.join(p['ambr'] for p in ambr_profiles[:5])}）"
                        )

                # V-52 (UAT-02): 多小区隔离防稀释——当按非 cell_key 维度分组且存在 >1 小区时，同步计算分小区子群与极差并置顶最高极差异常小区
                distinct_cells: list[str] = []
                if "cell_key" in avail:
                    c_rows = con.execute(
                        "SELECT DISTINCT CAST(cell_key AS VARCHAR) FROM v_l1_srs_valid WHERE cell_key IS NOT NULL ORDER BY 1 LIMIT 12"
                    ).fetchall()
                    distinct_cells = [str(r[0]) for r in c_rows if r[0] is not None]

                mq_sg = sql_ident(m)
                gq_sg = sql_ident(grp_col)
                delta_unit_sg = "dB" if "dB" in unit_sg else unit_sg

                if grp_col not in ("cell_key", "ambr") and len(distinct_cells) > 1:
                    cell_base_rows = con.execute(
                        f"""
                        SELECT CAST(cell_key AS VARCHAR) AS ck, AVG({mq_sg}), STDDEV_SAMP({mq_sg})
                        FROM v_l1_srs_valid
                        WHERE cell_key IS NOT NULL AND {mq_sg} IS NOT NULL
                        GROUP BY 1
                        """
                    ).fetchall()
                    cell_base: dict[str, tuple[float, float]] = {
                        str(r[0]): (float(r[1]), max(0.5, float(r[2] or 0.5)))
                        for r in cell_base_rows
                        if r[0] is not None and r[1] is not None
                    }
                    cell_sg_rows = con.execute(
                        f"""
                        SELECT CAST(cell_key AS VARCHAR) AS ck, {gq_sg} AS grp,
                               COUNT({mq_sg}) AS n, AVG({mq_sg}) AS mean_v,
                               QUANTILE_CONT({mq_sg}, 0.50) AS p50,
                               QUANTILE_CONT({mq_sg}, 0.95) AS p95
                        FROM v_l1_srs_valid
                        WHERE cell_key IS NOT NULL AND {gq_sg} IS NOT NULL AND {mq_sg} IS NOT NULL
                        GROUP BY 1, 2
                        HAVING COUNT({mq_sg}) >= 1
                        """
                    ).fetchall()
                    raw_by_cell: dict[str, list[dict[str, Any]]] = {ck: [] for ck in distinct_cells}
                    for r in cell_sg_rows:
                        ck = str(r[0])
                        if ck not in raw_by_cell or ck not in cell_base:
                            continue
                        c_mean, c_std = cell_base[ck]
                        m_val = float(r[3])
                        d_cell = m_val - c_mean
                        eff_cell = abs(d_cell) / c_std
                        raw_by_cell[ck].append(
                            {
                                "group_col": grp_col,
                                "group_value": r[1],
                                "n": int(r[2]),
                                "mean": round(m_val, 4),
                                "p50": round(float(r[4]), 4) if r[4] is not None else None,
                                "p95": round(float(r[5]), 4) if r[5] is not None else None,
                                "delta_vs_cell": round(d_cell, 4),
                                "effect_size": round(eff_cell, 4),
                            }
                        )
                    per_cell_subgroups: dict[str, list[dict[str, Any]]] = {}
                    per_cell_spread: dict[str, dict[str, Any]] = {}
                    for ck in distinct_cells:
                        items = sorted(raw_by_cell.get(ck) or [], key=lambda x: x["effect_size"], reverse=True)[:16]
                        if not items:
                            continue
                        per_cell_subgroups[ck] = items
                        c_p50s = [
                            (it.get("group_value"), float(it["p50"]), int(it.get("n") or 0))
                            for it in items
                            if it.get("p50") is not None
                        ]
                        if len(c_p50s) >= 2:
                            c_hi_g, c_hi_v, c_hi_n = max(c_p50s, key=lambda x: x[1])
                            c_lo_g, c_lo_v, c_lo_n = min(c_p50s, key=lambda x: x[1])
                            per_cell_spread[ck] = {
                                "high_group": c_hi_g,
                                "high_p50": round(c_hi_v, 3),
                                "high_n": c_hi_n,
                                "low_group": c_lo_g,
                                "low_p50": round(c_lo_v, 3),
                                "low_n": c_lo_n,
                                "delta": round(c_hi_v - c_lo_v, 3),
                            }
                    if per_cell_subgroups:
                        summary_dict["per_cell_subgroups"] = per_cell_subgroups
                    if per_cell_spread:
                        summary_dict["per_cell_spread"] = per_cell_spread
                        ranked_cells = sorted(
                            per_cell_spread.keys(),
                            key=lambda ck: (per_cell_spread[ck]["delta"], per_cell_spread[ck]["high_p50"]),
                            reverse=True,
                        )
                        top_cell = ranked_cells[0]
                        summary_dict["top_anomalous_cell"] = top_cell
                        for ck in ranked_cells[:6]:
                            sp = per_cell_spread[ck]
                            sp_hi_n = int(sp.get("high_n") or 0)
                            sp_lo_n = int(sp.get("low_n") or 0)
                            claims[f"$.per_cell_spread.{ck}.delta"] = ClaimableMetric(
                                metric_path=f"$.per_cell_spread.{ck}.delta",
                                value=sp["delta"],
                                unit=delta_unit_sg,
                                label=f"小区 {ck} {grp_col} 最高({sp['high_group']})与最低({sp['low_group']})子群 {m} P50 极差",
                                sample_size=(sp_hi_n + sp_lo_n) or total_obs_n,
                            )
                            claims[f"$.per_cell_spread.{ck}.high_p50"] = ClaimableMetric(
                                metric_path=f"$.per_cell_spread.{ck}.high_p50",
                                value=sp["high_p50"],
                                unit=unit_sg,
                                label=f"小区 {ck} 最高子群 {grp_col}={sp['high_group']} {m} P50",
                                sample_size=sp_hi_n or total_obs_n,
                            )
                            claims[f"$.per_cell_spread.{ck}.low_p50"] = ClaimableMetric(
                                metric_path=f"$.per_cell_spread.{ck}.low_p50",
                                value=sp["low_p50"],
                                unit=unit_sg,
                                label=f"小区 {ck} 最低子群 {grp_col}={sp['low_group']} {m} P50",
                                sample_size=sp_lo_n or total_obs_n,
                            )
                        for s_idx, sg in enumerate((per_cell_subgroups.get(top_cell) or [])[:6]):
                            gv = sg.get("group_value")
                            sg_cn = int(sg["n"]) if sg.get("n") is not None else None
                            if sg.get("p50") is not None:
                                claims[f"$.per_cell_subgroups.{top_cell}[{s_idx}].p50"] = ClaimableMetric(
                                    metric_path=f"$.per_cell_subgroups.{top_cell}[{s_idx}].p50",
                                    value=round(float(sg["p50"]), 3),
                                    unit=unit_sg,
                                    label=f"最高异常小区 {top_cell} 子群 {grp_col}={gv} {m} P50",
                                    sample_size=sg_cn,
                                )
                            if sg_cn is not None:
                                claims[f"$.per_cell_subgroups.{top_cell}[{s_idx}].n"] = ClaimableMetric(
                                    metric_path=f"$.per_cell_subgroups.{top_cell}[{s_idx}].n",
                                    value=sg_cn,
                                    unit="条",
                                    label=f"最高异常小区 {top_cell} 子群 {grp_col}={gv} 样本数",
                                    sample_size=sg_cn,
                                )
                        top_sp = per_cell_spread[top_cell]
                        highlights += (
                            f"；单小区最高极差小区={top_cell}({grp_col}={top_sp['high_group']} "
                            f"P50={top_sp['high_p50']} vs {top_sp['low_group']} P50={top_sp['low_p50']}, Δ={top_sp['delta']})"
                        )

                # IB-01 / UAT-02 / UAT-06 干扰专向多维分解（频域数组分小区 + 时隙×符号 + 梳齿 ktc + TDD 远端 CLI 指纹）
                is_ni_metric = m == "srsUeNiDb" or "ni" in m.lower()
                freq_ni_cols = sorted(
                    [
                        c
                        for c in avail
                        if c.startswith("freqAntNi[") or c.startswith("srsLocCellNiPerSeg[")
                    ],
                    key=lambda x: (x.split("[")[0], int(x.split("[")[1].rstrip("]")) if "[" in x and x.split("[")[1].rstrip("]").isdigit() else 0),
                )
                if freq_ni_cols and is_ni_metric:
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
                                sample_size=int(fs["valid_cnt"]),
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
                                sample_size=min(int(hi_f["valid_cnt"]), int(lo_f["valid_cnt"])),
                            )
                            highlights += f"；频域数组 {hi_f['col']}(P50={hi_f['p50']}) vs {lo_f['col']}(P50={lo_f['p50']}, Δ={f_spread} dB)"

                    # 多小区时补充分小区频域干扰数组统计（per_cell_freq_ni）
                    if len(distinct_cells) > 1:
                        target_fcols = freq_ni_cols[:16]
                        agg_parts: list[str] = []
                        for fc in target_fcols:
                            fq = sql_ident(fc)
                            val_expr = f"CASE WHEN {fq} IS NOT NULL AND {fq} NOT IN (32767, -32768, 65535) THEN {fq} END"
                            agg_parts.append(f"COUNT({val_expr})")
                            agg_parts.append(f"QUANTILE_CONT({val_expr}, 0.50)")
                            agg_parts.append(f"AVG({val_expr})")
                        cf_rows = con.execute(
                            f"""
                            SELECT CAST(cell_key AS VARCHAR) AS ck, {", ".join(agg_parts)}
                            FROM v_l1_srs_valid
                            WHERE cell_key IS NOT NULL
                            GROUP BY 1
                            ORDER BY 1
                            LIMIT 12
                            """
                        ).fetchall()
                        per_cell_freq_ni: dict[str, dict[str, Any]] = {}
                        for r in cf_rows:
                            ck = str(r[0])
                            c_arr: list[dict[str, Any]] = []
                            for idx_f, fc in enumerate(target_fcols):
                                base_i = 1 + idx_f * 3
                                cnt_v = int(r[base_i] or 0)
                                p50_v = r[base_i + 1]
                                mean_v = r[base_i + 2]
                                if cnt_v > 0 and p50_v is not None:
                                    c_arr.append(
                                        {
                                            "col": fc,
                                            "valid_cnt": cnt_v,
                                            "p50": round(float(p50_v), 3),
                                            "mean": round(float(mean_v), 3) if mean_v is not None else None,
                                        }
                                    )
                            if c_arr:
                                c_sp = None
                                if len(c_arr) >= 2:
                                    c_hi = max(c_arr, key=lambda x: x["p50"])
                                    c_lo = min(c_arr, key=lambda x: x["p50"])
                                    c_sp = {
                                        "high_col": c_hi["col"],
                                        "high_p50": c_hi["p50"],
                                        "high_n": int(c_hi["valid_cnt"]),
                                        "low_col": c_lo["col"],
                                        "low_p50": c_lo["p50"],
                                        "low_n": int(c_lo["valid_cnt"]),
                                        "delta": round(c_hi["p50"] - c_lo["p50"], 3),
                                    }
                                per_cell_freq_ni[ck] = {"arrays": c_arr, "spread": c_sp}
                        if per_cell_freq_ni:
                            summary_dict["per_cell_freq_ni"] = per_cell_freq_ni
                            spread_cells = sorted(
                                [ck for ck, v in per_cell_freq_ni.items() if v.get("spread")],
                                key=lambda ck: per_cell_freq_ni[ck]["spread"]["delta"],
                                reverse=True,
                            )
                            for ck in spread_cells[:6]:
                                sp = per_cell_freq_ni[ck]["spread"]
                                sp_fn_hi = int(sp.get("high_n") or 0)
                                sp_fn_lo = int(sp.get("low_n") or 0)
                                claims[f"$.per_cell_freq_ni.{ck}.spread.delta"] = ClaimableMetric(
                                    metric_path=f"$.per_cell_freq_ni.{ck}.spread.delta",
                                    value=sp["delta"],
                                    unit="dB",
                                    label=f"小区 {ck} 频域干扰数组({sp['high_col']} vs {sp['low_col']})极差",
                                    sample_size=min(sp_fn_hi, sp_fn_lo) if (sp_fn_hi and sp_fn_lo) else total_obs_n,
                                )
                                claims[f"$.per_cell_freq_ni.{ck}.spread.high_p50"] = ClaimableMetric(
                                    metric_path=f"$.per_cell_freq_ni.{ck}.spread.high_p50",
                                    value=sp["high_p50"],
                                    unit="dBm",
                                    label=f"小区 {ck} 频域干扰数组最高频段 {sp['high_col']} P50",
                                    sample_size=sp_fn_hi or total_obs_n,
                                )
                                claims[f"$.per_cell_freq_ni.{ck}.spread.low_p50"] = ClaimableMetric(
                                    metric_path=f"$.per_cell_freq_ni.{ck}.spread.low_p50",
                                    value=sp["low_p50"],
                                    unit="dBm",
                                    label=f"小区 {ck} 频域干扰数组最低频段 {sp['low_col']} P50",
                                    sample_size=sp_fn_lo or total_obs_n,
                                )

                if is_ni_metric:
                    cell_sel_sql = "CAST(cell_key AS VARCHAR)" if "cell_key" in avail else "'ALL'"
                    cell_not_null_sql = "cell_key IS NOT NULL AND " if "cell_key" in avail else ""

                    # 1) slot_in_frame × symIdx 分小区 P50 拆解
                    has_slot_expr = "slot_in_frame" in avail or ("subFrmNum" in avail and "slotId" in avail)
                    if "symIdx" in avail and has_slot_expr:
                        if "slot_in_frame" in avail and "subFrmNum" in avail and "slotId" in avail:
                            slot_sql = (
                                f"COALESCE(TRY_CAST({sql_ident('slot_in_frame')} AS BIGINT), "
                                f"TRY_CAST({sql_ident('subFrmNum')} AS BIGINT) * 2 + TRY_CAST({sql_ident('slotId')} AS BIGINT))"
                            )
                        elif "slot_in_frame" in avail:
                            slot_sql = f"TRY_CAST({sql_ident('slot_in_frame')} AS BIGINT)"
                        else:
                            slot_sql = (
                                f"(TRY_CAST({sql_ident('subFrmNum')} AS BIGINT) * 2 "
                                f"+ TRY_CAST({sql_ident('slotId')} AS BIGINT))"
                            )
                        ss_rows = con.execute(
                            f"""
                            SELECT {cell_sel_sql} AS ck, {slot_sql} AS sl, TRY_CAST({sql_ident('symIdx')} AS BIGINT) AS sy,
                                   COUNT({mq_sg}) AS n,
                                   QUANTILE_CONT({mq_sg}, 0.50) AS p50,
                                   QUANTILE_CONT({mq_sg}, 0.95) AS p95
                            FROM v_l1_srs_valid
                            WHERE {cell_not_null_sql}{slot_sql} IS NOT NULL
                              AND {sql_ident('symIdx')} IS NOT NULL
                              AND {mq_sg} IS NOT NULL
                            GROUP BY 1, 2, 3
                            ORDER BY 1, 2, 3
                            """
                        ).fetchall()
                        slot_sym_breakdown: dict[str, list[dict[str, Any]]] = {}
                        for r in ss_rows:
                            ck = str(r[0])
                            if r[1] is None or r[2] is None or r[4] is None:
                                continue
                            slot_sym_breakdown.setdefault(ck, []).append(
                                {
                                    "slot_in_frame": int(r[1]),
                                    "symIdx": int(r[2]),
                                    "n": int(r[3]),
                                    "p50": round(float(r[4]), 3),
                                    "p95": round(float(r[5]), 3) if r[5] is not None else None,
                                }
                            )
                        if slot_sym_breakdown:
                            summary_dict["slot_sym_breakdown"] = slot_sym_breakdown

                    # 2) 梳齿维度 (ktcIdx / combIdx / ktcType) 分小区 P50 拆解
                    ktc_cols_avail = [c for c in ("ktcIdx", "combIdx", "ktcType") if c in avail]
                    if ktc_cols_avail:
                        ktc_breakdown: dict[str, dict[str, list[dict[str, Any]]]] = {}
                        ktc_spread: dict[str, dict[str, dict[str, Any]]] = {}
                        for kc in ktc_cols_avail:
                            kq = sql_ident(kc)
                            k_rows = con.execute(
                                f"""
                                SELECT {cell_sel_sql} AS ck, {kq} AS kv,
                                       COUNT({mq_sg}) AS n,
                                       QUANTILE_CONT({mq_sg}, 0.50) AS p50,
                                       QUANTILE_CONT({mq_sg}, 0.95) AS p95
                                FROM v_l1_srs_valid
                                WHERE {cell_not_null_sql}{kq} IS NOT NULL AND {mq_sg} IS NOT NULL
                                GROUP BY 1, 2
                                ORDER BY 1, 2
                                """
                            ).fetchall()
                            kc_map: dict[str, list[dict[str, Any]]] = {}
                            for r in k_rows:
                                if r[1] is None or r[3] is None:
                                    continue
                                ck = str(r[0])
                                kc_map.setdefault(ck, []).append(
                                    {
                                        "value": r[1],
                                        "n": int(r[2]),
                                        "p50": round(float(r[3]), 3),
                                        "p95": round(float(r[4]), 3) if r[4] is not None else None,
                                    }
                                )
                            if kc_map:
                                ktc_breakdown[kc] = kc_map
                                sp_map: dict[str, dict[str, Any]] = {}
                                for ck, items in kc_map.items():
                                    if len(items) >= 2:
                                        hi_k = max(items, key=lambda x: x["p50"])
                                        lo_k = min(items, key=lambda x: x["p50"])
                                        k_delta = round(hi_k["p50"] - lo_k["p50"], 3)
                                        sp_map[ck] = {
                                            "high_value": hi_k["value"],
                                            "high_p50": hi_k["p50"],
                                            "low_value": lo_k["value"],
                                            "low_p50": lo_k["p50"],
                                            "delta": k_delta,
                                        }
                                        if k_delta >= 1.0:
                                            claims[f"$.ktc_spread.{kc}.{ck}.delta"] = ClaimableMetric(
                                                metric_path=f"$.ktc_spread.{kc}.{ck}.delta",
                                                value=k_delta,
                                                unit="dB",
                                                label=f"小区 {ck} 梳齿 {kc}({hi_k['value']} vs {lo_k['value']}) {m} P50 极差",
                                                sample_size=int(hi_k["n"]) + int(lo_k["n"]),
                                            )
                                if sp_map:
                                    ktc_spread[kc] = sp_map
                        if ktc_breakdown:
                            summary_dict["ktc_breakdown"] = ktc_breakdown
                        if ktc_spread:
                            summary_dict["ktc_spread"] = ktc_spread

                    # 3) TDD 远端交叉时隙干扰 / 大气波导符号衰减指纹检测（先分小区后全局，避免平静小区稀释单小区特征）
                    if "symIdx" in avail:
                        cli_candidates: list[tuple[str, dict[str, Any]]] = []
                        if "cell_key" in avail:
                            sym_cell_rows = con.execute(
                                f"""
                                SELECT CAST(cell_key AS VARCHAR) AS ck,
                                       TRY_CAST({sql_ident('symIdx')} AS BIGINT) AS sy,
                                       COUNT({mq_sg}) AS n,
                                       QUANTILE_CONT({mq_sg}, 0.50) AS p50
                                FROM v_l1_srs_valid
                                WHERE cell_key IS NOT NULL AND {sql_ident('symIdx')} IS NOT NULL AND {mq_sg} IS NOT NULL
                                GROUP BY 1, 2
                                ORDER BY 1, 2
                                """
                            ).fetchall()
                            by_cell_sym: dict[str, list[tuple[int, float, int]]] = {}
                            for r in sym_cell_rows:
                                if r[0] is not None and r[1] is not None and r[3] is not None:
                                    by_cell_sym.setdefault(str(r[0]), []).append((int(r[1]), float(r[3]), int(r[2])))
                            for ck, s_list in by_cell_sym.items():
                                det = _detect_tdd_remote_cli_decay(s_list)
                                if det is not None:
                                    cli_candidates.append((ck, det))

                        if not cli_candidates:
                            sym_all_rows = con.execute(
                                f"""
                                SELECT TRY_CAST({sql_ident('symIdx')} AS BIGINT) AS sy,
                                       COUNT({mq_sg}) AS n,
                                       QUANTILE_CONT({mq_sg}, 0.50) AS p50
                                FROM v_l1_srs_valid
                                WHERE {sql_ident('symIdx')} IS NOT NULL AND {mq_sg} IS NOT NULL
                                GROUP BY 1
                                ORDER BY 1
                                """
                            ).fetchall()
                            all_sym_list = [
                                (int(r[0]), float(r[2]), int(r[1]))
                                for r in sym_all_rows
                                if r[0] is not None and r[2] is not None
                            ]
                            det_all = _detect_tdd_remote_cli_decay(all_sym_list)
                            if det_all is not None:
                                cli_candidates.append(("ALL", det_all))

                        if cli_candidates:
                            best_ck, best_det = max(cli_candidates, key=lambda item: item[1]["decay_db"])
                            det_early_n = int(best_det.get("early_n") or 0)
                            det_late_n = int(best_det.get("late_n") or 0)
                            det_pair_n = (det_early_n + det_late_n) or int(best_det.get("total_n") or 0) or total_obs_n
                            summary_dict["tdd_remote_cli_fingerprint"] = {
                                "detected": True,
                                "cell_key": best_ck,
                                "early_sym": best_det["early_sym"],
                                "early_p50": best_det["early_p50"],
                                "late_sym": best_det["late_sym"],
                                "late_p50": best_det["late_p50"],
                                "decay_db": best_det["decay_db"],
                                "concept_id": "fp_tdd_remote_cli_symbol_decay",
                            }
                            claims["$.tdd_remote_cli_fingerprint.decay_db"] = ClaimableMetric(
                                metric_path="$.tdd_remote_cli_fingerprint.decay_db",
                                value=best_det["decay_db"],
                                unit="dB",
                                label=f"TDD远端CLI符号衰减量(小区{best_ck} sym{best_det['early_sym']}→sym{best_det['late_sym']})",
                                sample_size=det_pair_n,
                            )
                            claims["$.tdd_remote_cli_fingerprint.early_p50"] = ClaimableMetric(
                                metric_path="$.tdd_remote_cli_fingerprint.early_p50",
                                value=best_det["early_p50"],
                                unit=unit_sg or "dBm",
                                label=f"小区{best_ck} 前序高干扰符号 symIdx={best_det['early_sym']} {m} P50",
                                sample_size=det_early_n or total_obs_n,
                            )
                            claims["$.tdd_remote_cli_fingerprint.late_p50"] = ClaimableMetric(
                                metric_path="$.tdd_remote_cli_fingerprint.late_p50",
                                value=best_det["late_p50"],
                                unit=unit_sg or "dBm",
                                label=f"小区{best_ck} 后序回落符号 symIdx={best_det['late_sym']} {m} P50",
                                sample_size=det_late_n or total_obs_n,
                            )
                            highlights += (
                                f"；命中TDD远端CLI符号衰减指纹(小区{best_ck}: sym{best_det['early_sym']} "
                                f"P50={best_det['early_p50']} → sym{best_det['late_sym']} P50={best_det['late_p50']}, "
                                f"衰减={best_det['decay_db']} dB)"
                            )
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
                            cid_r = str(r_item.get("condition_id") or "").strip()
                            rlbl_r = str(r_item.get("label") or "").strip()
                            reason_tag = f"{cid_r}: {rlbl_r}" if rlbl_r else cid_r
                            claims[f"$.activation.{did}.off_breakdown.reasons[{r_idx}].cnt"] = ClaimableMetric(
                                metric_path=f"$.activation.{did}.off_breakdown.reasons[{r_idx}].cnt",
                                value=r_item["cnt"],
                                unit="条",
                                label=f"{labels[did]} 未生效原因[{reason_tag}]命中数",
                                is_exact_ratio=False,
                                coverage_status=ds_cov,
                            )
                            claims[f"$.activation.{did}.off_breakdown.reasons[{r_idx}].pct_of_off"] = ClaimableMetric(
                                metric_path=f"$.activation.{did}.off_breakdown.reasons[{r_idx}].pct_of_off",
                                value=r_item["pct_of_off"],
                                unit="%",
                                label=f"{labels[did]} 未生效原因[{reason_tag}]占OFF内部比例",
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
