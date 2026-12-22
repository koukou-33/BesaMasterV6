"""v7.2 组间统计对比、混杂/辛普森反转审计与数组通道统计模块（从 stat_tools.py 解耦，OPT-13）。

导出：
- `_exec_compare_groups` / `compare_groups`: 双组非参检验 + Bootstrap CI + 辛普森前置预警；
- `_audit_single_confounder`: 单列数值/分类混杂平衡性审计（SMD + KS + TVD，dBm 线性功率均值）；
- `_exec_audit_confounders`: 全量混杂因子审计 + 跨层 `v_segment_window` 分层校验与辛普森反转检测；
- `_is_array_sentinel`, `_summarize_channel_buckets`, `_exec_array_channel_stats`: 数组通道分桶统计与跨通道偏斜检测。
"""

from __future__ import annotations

import collections
import math
import time
from typing import Any, Literal

import duckdb

from ..data.header_norm import ARRAY_COL_RE, sql_ident
from ..data.metrics import LINEAR_POWER_MAX_DBM, LINEAR_POWER_MIN_DBM, is_linear_power_field
from ..safe_sql import ALLOWED_VIEWS, UnsafeSqlError
from ..schemas import (
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_semantic_fingerprint
from .stat_tools import (
    MAX_STAT_CLAIMS,
    _ANTENNA_INDEXED_ARRAY_LOWER,
    _CATEGORICAL_CONFOUNDER_LOWER,
    _CORE_FIELD_CONFOUNDERS,
    _DEFAULT_CONFOUNDER_CANDIDATES,
    _check_audit_row_count,
    _describe_view_cols,
    _detect_is_dbm,
    _filter_samples,
    _get_field_unit_safe,
    _get_sentinels_set,
    _is_numeric_duckdb_type,
    _make_claim,
    _open_session_duckdb_compat,
    _resolve_col_name,
    _round_opt,
    _sanitize_display_unit,
    _view_exists,
    bootstrap_diff_ci,
    ks_2samp_test,
    mann_whitney_u_test,
    quantile_linear,
    rf_linear_power_mean,
    validate_where_fragment,
)

# ---------------------------------------------------------------------------
# 2b. Schema-Driven View Auto-Selection Helper (Breakpoint 6)
# ---------------------------------------------------------------------------


def _infer_view_from_schema(
    con: duckdb.DuckDBPyConnection,
    target_col: str | None,
    extra_cols: Sequence[str] = (),
    *,
    default_view: str = "v_l1_srs_valid",
    prefer_segment_window_for_extra: bool = False,
) -> str:
    """根据已挂载 DuckDB 视图的实际列 Schema 自动路由目标视图：
    - 当 `target_col` 不在 `v_l1_srs_valid` 但存在于 `v_l2_537_valid` 时自动路由到 `v_l2_537_valid`
      （在 `compare_groups` 下若附加列如 `strata_col` 仅存在于 `v_segment_window` 则路由至 `v_segment_window`）；
    - 纯 L2 数据集（未挂载 L1）时自动回退至 `v_l2_537_valid`。
    """
    candidates = ("v_l1_srs_valid", "v_l2_537_valid", "v_segment_window", "v_l2_537_tti", "v_l1_ue_sounding_round")
    view_cols: dict[str, dict[str, str]] = {}
    for v in candidates:
        if _view_exists(con, v):
            view_cols[v] = _describe_view_cols(con, v)
    if not view_cols:
        return default_view

    def _has_col(v: str, col: str) -> bool:
        ct = view_cols.get(v)
        return bool(ct and _resolve_col_name(col, ct) is not None)

    req_target = str(target_col or "").strip()
    extras = [str(c).strip() for c in extra_cols if str(c or "").strip()]

    if req_target:
        if _has_col("v_l1_srs_valid", req_target):
            return "v_l1_srs_valid"
        if _has_col("v_l2_537_valid", req_target):
            if (
                prefer_segment_window_for_extra
                and extras
                and "v_segment_window" in view_cols
                and _has_col("v_segment_window", req_target)
                and any(not _has_col("v_l2_537_valid", ec) and _has_col("v_segment_window", ec) for ec in extras)
            ):
                return "v_segment_window"
            return "v_l2_537_valid"
        for v in ("v_segment_window", "v_l2_537_tti", "v_l1_ue_sounding_round"):
            if _has_col(v, req_target):
                return v

    if extras:
        if "v_l1_srs_valid" in view_cols and any(_has_col("v_l1_srs_valid", ec) for ec in extras):
            if not (
                "v_l2_537_valid" in view_cols
                and all(_has_col("v_l2_537_valid", ec) for ec in extras)
                and not all(_has_col("v_l1_srs_valid", ec) for ec in extras)
            ):
                return "v_l1_srs_valid"
        for v in ("v_l2_537_valid", "v_segment_window", "v_l2_537_tti", "v_l1_ue_sounding_round"):
            if v in view_cols and any(_has_col(v, ec) for ec in extras):
                return v

    if default_view in view_cols:
        return default_view
    if "v_l2_537_valid" in view_cols:
        return "v_l2_537_valid"
    return next(iter(view_cols.keys()))


# ---------------------------------------------------------------------------
# 3. Op 1: compare_groups
# ---------------------------------------------------------------------------


def _exec_compare_groups(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    req_view_raw = str(params.get("view") or "").strip().lower()
    view = req_view_raw or "v_l1_srs_valid"
    metric_raw = str(params.get("metric_col") or params.get("metric") or "").strip()
    if not metric_raw:
        raise ValueError("compare_groups 缺少必填参数 metric_col")

    group_a_raw = params.get("group_a_where")
    group_b_raw = params.get("group_b_where")
    if not group_a_raw or not group_b_raw:
        raise ValueError("compare_groups 缺少必填参数 group_a_where / group_b_where")

    where_a = validate_where_fragment(str(group_a_raw), view=view)
    where_b = validate_where_fragment(str(group_b_raw), view=view)

    label_a = str(params.get("label_a") or params.get("group_a_label") or "A")
    label_b = str(params.get("label_b") or params.get("group_b_label") or "B")
    strata_raw = params.get("strata_col")
    min_n_warn = max(1, int(params.get("min_n_warn", 10)))
    n_boot = max(50, int(params.get("n_boot", 1000)))
    seed = int(params.get("seed", 42))
    explicit_dbm = params.get("is_dbm")
    if explicit_dbm is not None:
        explicit_dbm = bool(explicit_dbm)

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        if not req_view_raw:
            inferred = _infer_view_from_schema(
                con,
                metric_raw,
                [str(strata_raw)] if strata_raw else (),
                prefer_segment_window_for_extra=True,
            )
            if inferred != view:
                view = inferred
                where_a = validate_where_fragment(str(group_a_raw), view=view)
                where_b = validate_where_fragment(str(group_b_raw), view=view)
        if not _view_exists(con, view):
            raise ValueError(f"视图 {view} 在当前挂载数据集中不可用")

        col_types = _describe_view_cols(con, view)
        real_metric = _resolve_col_name(metric_raw, col_types)
        if not real_metric:
            raise ValueError(f"指标列 {metric_raw!r} 不存在于视图 {view}")

        real_strata = _resolve_col_name(str(strata_raw), col_types) if strata_raw else None
        if strata_raw and not real_strata:
            limitations.append(f"分层列 {strata_raw!r} 不存在于视图 {view}，跳过分层加权差值检验")

        is_dbm = _detect_is_dbm(rt, real_metric, view, explicit_dbm)
        unit = _get_field_unit_safe(rt, real_metric, view) or ("dBm" if is_dbm else "")
        diff_unit = "dB" if unit.lower() == "dbm" else unit
        sent_set = _get_sentinels_set(rt, real_metric, view)
        mq = sql_ident(real_metric)

        def _fetch_group(where_frag: str) -> tuple[list[float], dict[str, list[float]], int]:
            if real_strata:
                sq = sql_ident(real_strata)
                rows = con.execute(
                    f"SELECT TRY_CAST({mq} AS DOUBLE), CAST({sq} AS VARCHAR) "
                    f"FROM {view} WHERE ({where_frag}) AND {mq} IS NOT NULL"
                ).fetchall()
                vals: list[float] = []
                by_stratum: dict[str, list[float]] = collections.defaultdict(list)
                excl = 0
                for v_raw, s_raw in rows:
                    if v_raw is None:
                        continue
                    fv = float(v_raw)
                    if not math.isfinite(fv) or (sent_set and fv in sent_set) or (
                        is_dbm and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM)
                    ):
                        excl += 1
                        continue
                    vals.append(fv)
                    if s_raw is not None:
                        by_stratum[str(s_raw)].append(fv)
                return vals, dict(by_stratum), excl

            rows = con.execute(
                f"SELECT TRY_CAST({mq} AS DOUBLE) FROM {view} WHERE ({where_frag}) AND {mq} IS NOT NULL"
            ).fetchall()
            vals, excl = _filter_samples([r[0] for r in rows], sentinels=sent_set, is_dbm=is_dbm)
            return vals, {}, excl

        vals_a, strata_a, excl_a = _fetch_group(where_a)
        vals_b, strata_b, excl_b = _fetch_group(where_b)

    n_a = len(vals_a)
    n_b = len(vals_b)
    n_total = n_a + n_b
    small_sample_warning = min(n_a, n_b) < min_n_warn
    if small_sample_warning:
        limitations.append(
            f"[SMALL_SAMPLE] 存在小样本分组（{label_a} N={n_a}, {label_b} N={n_b} < {min_n_warn}），"
            "显著性检验功效受限，禁止下达绝对性能/配置缺陷定论。"
        )
    if excl_a + excl_b > 0:
        limitations.append(f"已自动过滤 {excl_a + excl_b} 条非有限/哨兵/超物理区间样本")

    def _group_stats(vals: list[float]) -> dict[str, float | None]:
        if not vals:
            return {"mean": None, "p50": None, "p95": None, "iqr": None}
        sv = sorted(vals)
        mean_v = rf_linear_power_mean(vals) if is_dbm else (sum(vals) / len(vals))
        p25 = quantile_linear(sv, 0.25)
        p50 = quantile_linear(sv, 0.50)
        p75 = quantile_linear(sv, 0.75)
        p95 = quantile_linear(sv, 0.95)
        return {
            "mean": _round_opt(mean_v, 4),
            "p50": _round_opt(p50, 4),
            "p95": _round_opt(p95, 4),
            "iqr": _round_opt(p75 - p25, 4),
        }

    st_a = _group_stats(vals_a)
    st_b = _group_stats(vals_b)

    # 统一采用 B - A（目标组减基线组）口径
    if n_a > 0 and n_b > 0:
        # 大样本时自动封顶 Bootstrap 迭代次以保障低延迟，小/中样本全量 n_boot
        eff_boot = min(n_boot, 400) if max(n_a, n_b) > 8000 else n_boot
        boot = bootstrap_diff_ci(vals_b, vals_a, is_dbm=is_dbm, n_boot=eff_boot, alpha=0.05, seed=seed)
        mw = mann_whitney_u_test(vals_b, vals_a)
        ks = ks_2samp_test(vals_b, vals_a)
        diff_mean = _round_opt(boot["diff_mean"], 4)
        diff_p50 = _round_opt(boot["diff_median"], 4)
        ci_low = _round_opt(boot["ci_low"], 4)
        ci_high = _round_opt(boot["ci_high"], 4)
        med_ci_low = _round_opt(boot["median_ci_low"], 4)
        med_ci_high = _round_opt(boot["median_ci_high"], 4)
        mw_p = _round_opt(mw["p_value"], 6)
        mw_u = _round_opt(mw["u_stat"], 2)
        mw_z = _round_opt(mw["z_score"], 4)
        cliffs_d = _round_opt(mw["cliffs_delta"], 4)
        ks_d = _round_opt(ks["ks_stat"], 4)
        ks_p = _round_opt(ks["p_value"], 6)
    else:
        diff_mean = diff_p50 = ci_low = ci_high = med_ci_low = med_ci_high = None
        mw_p = mw_u = mw_z = cliffs_d = ks_d = ks_p = None
        limitations.append("至少一组有效样本量为 0，无法计算双组显著性检验与差值置信区间")

    # 可选分层加权差值（Simpson's Paradox 检测）
    strata_summary: list[dict[str, Any]] = []
    weighted_diff_mean: float | None = None
    weighted_diff_p50: float | None = None
    simpson_reversal = False

    if real_strata and strata_a and strata_b:
        common_keys = sorted(set(strata_a.keys()) & set(strata_b.keys()))
        w_sum = 0.0
        dm_acc = 0.0
        dp_acc = 0.0
        rev_w_p50 = 0.0
        rev_c_p50 = 0
        rev_w_mean = 0.0
        rev_c_mean = 0
        for sk in common_keys:
            va_s = strata_a[sk]
            vb_s = strata_b[sk]
            if not va_s or not vb_s:
                continue
            sa_s = _group_stats(va_s)
            sb_s = _group_stats(vb_s)
            if sa_s["mean"] is None or sb_s["mean"] is None or sa_s["p50"] is None or sb_s["p50"] is None:
                continue
            dm_s = round(sb_s["mean"] - sa_s["mean"], 4)
            dp_s = round(sb_s["p50"] - sa_s["p50"], 4)
            w_s = float(len(va_s) + len(vb_s))
            w_sum += w_s
            dm_acc += w_s * dm_s
            dp_acc += w_s * dp_s
            strata_summary.append(
                {
                    "stratum": sk,
                    "n_a": len(va_s),
                    "n_b": len(vb_s),
                    "mean_a": sa_s["mean"],
                    "mean_b": sb_s["mean"],
                    "p50_a": sa_s["p50"],
                    "p50_b": sb_s["p50"],
                    "diff_mean": dm_s,
                    "diff_p50": dp_s,
                }
            )
            if diff_p50 is not None and abs(diff_p50) > 1e-6 and (dp_s * diff_p50 < 0):
                rev_w_p50 += w_s
                rev_c_p50 += 1
            if diff_mean is not None and abs(diff_mean) > 1e-6 and (dm_s * diff_mean < 0):
                rev_w_mean += w_s
                rev_c_mean += 1

        if w_sum > 0:
            weighted_diff_mean = round(dm_acc / w_sum, 4)
            weighted_diff_p50 = round(dp_acc / w_sum, 4)
            n_st = len(strata_summary)
            maj_cnt = max(1, (n_st + 1) // 2)
            p50_rev = (
                n_st >= 1
                and diff_p50 is not None
                and abs(diff_p50) > 1e-6
                and abs(weighted_diff_p50) > 1e-6
                and (weighted_diff_p50 * diff_p50 < 0)
                and rev_w_p50 > 0.5 * w_sum
                and rev_c_p50 >= maj_cnt
            )
            mean_rev = (
                n_st >= 1
                and diff_mean is not None
                and abs(diff_mean) > 1e-6
                and abs(weighted_diff_mean) > 1e-6
                and (weighted_diff_mean * diff_mean < 0)
                and rev_w_mean > 0.5 * w_sum
                and rev_c_mean >= maj_cnt
            )
            if p50_rev or mean_rev:
                simpson_reversal = True
                limitations.append(
                    f"[SIMPSON_PARADOX] 按 {real_strata} 分层后加权差值(P50={weighted_diff_p50}, Mean={weighted_diff_mean}) "
                    f"与总体差值(P50={diff_p50}, Mean={diff_mean}) 方向反转，存在显著混杂偏差！"
                )

    summary_dict: dict[str, Any] = {
        "op": "compare_groups",
        "view": view,
        "metric_col": real_metric,
        "unit": unit,
        "diff_unit": diff_unit,
        "is_dbm": is_dbm,
        "diff_convention": f"{label_b} - {label_a}",
        "label_a": label_a,
        "label_b": label_b,
        "n_a": n_a,
        "n_b": n_b,
        "mean_a": st_a["mean"],
        "mean_b": st_b["mean"],
        "p50_a": st_a["p50"],
        "p50_b": st_b["p50"],
        "p95_a": st_a["p95"],
        "p95_b": st_b["p95"],
        "iqr_a": st_a["iqr"],
        "iqr_b": st_b["iqr"],
        "diff_mean": diff_mean,
        "diff_p50": diff_p50,
        "ci_low": ci_low,
        "ci_high": ci_high,
        "median_ci_low": med_ci_low,
        "median_ci_high": med_ci_high,
        "mann_whitney": {
            "u_stat": mw_u,
            "z_score": mw_z,
            "p_value": mw_p,
            "cliffs_delta": cliffs_d,
        },
        "p_value": mw_p,
        "cliffs_delta": cliffs_d,
        "ks_d": ks_d,
        "ks_p": ks_p,
        "small_sample_warning": small_sample_warning,
        "strata_col": real_strata,
        "strata_summary": strata_summary,
        "weighted_stratified_diff_mean": weighted_diff_mean,
        "weighted_stratified_diff_p50": weighted_diff_p50,
        "simpson_reversal": simpson_reversal,
        "rows": [
            {
                "group": label_a,
                "n": n_a,
                "mean": st_a["mean"],
                "p50": st_a["p50"],
                "p95": st_a["p95"],
                "iqr": st_a["iqr"],
            },
            {
                "group": label_b,
                "n": n_b,
                "mean": st_b["mean"],
                "p50": st_b["p50"],
                "p95": st_b["p95"],
                "iqr": st_b["iqr"],
            },
        ],
    }

    mean_label = "线性功率均值" if is_dbm else "均值"
    claim_specs: list[tuple[str, Any, str, str, int]] = [
        ("$.n_a", n_a, "条", f"{label_a} 有效样本量 ({real_metric})", n_a),
        ("$.n_b", n_b, "条", f"{label_b} 有效样本量 ({real_metric})", n_b),
        ("$.mean_a", st_a["mean"], unit, f"{label_a} {real_metric} {mean_label}", n_a),
        ("$.mean_b", st_b["mean"], unit, f"{label_b} {real_metric} {mean_label}", n_b),
        ("$.p50_a", st_a["p50"], unit, f"{label_a} {real_metric} P50 中位数", n_a),
        ("$.p50_b", st_b["p50"], unit, f"{label_b} {real_metric} P50 中位数", n_b),
        ("$.p95_a", st_a["p95"], unit, f"{label_a} {real_metric} P95", n_a),
        ("$.p95_b", st_b["p95"], unit, f"{label_b} {real_metric} P95", n_b),
        ("$.diff_mean", diff_mean, diff_unit, f"{real_metric} {mean_label}差 ({label_b}-{label_a})", n_total),
        ("$.diff_p50", diff_p50, diff_unit, f"{real_metric} P50 中位数差 ({label_b}-{label_a})", n_total),
        ("$.ci_low", ci_low, diff_unit, f"{real_metric} 差值 95% Bootstrap CI 下界", n_total),
        ("$.ci_high", ci_high, diff_unit, f"{real_metric} 差值 95% Bootstrap CI 上界", n_total),
        ("$.p_value", mw_p, "", f"{real_metric} Mann-Whitney U 检验 P 值", n_total),
        ("$.cliffs_delta", cliffs_d, "", f"{real_metric} Cliff's delta 效应量 ({label_b} vs {label_a})", n_total),
        ("$.ks_d", ks_d, "", f"{real_metric} KS 双样本统计量 D", n_total),
        ("$.ks_p", ks_p, "", f"{real_metric} KS 检验 P 值", n_total),
    ]
    if weighted_diff_mean is not None:
        claim_specs.append(
            (
                "$.weighted_stratified_diff_mean",
                weighted_diff_mean,
                diff_unit,
                f"按 {real_strata} 分层加权{mean_label}差 ({label_b}-{label_a})",
                n_total,
            )
        )
    if weighted_diff_p50 is not None:
        claim_specs.append(
            (
                "$.weighted_stratified_diff_p50",
                weighted_diff_p50,
                diff_unit,
                f"按 {real_strata} 分层加权 P50 差 ({label_b}-{label_a})",
                n_total,
            )
        )

    for cpath, cval, cunit, clbl, cn in claim_specs[:MAX_STAT_CLAIMS]:
        if cval is not None:
            claims[cpath] = _make_claim(
                path=cpath,
                value=cval,
                unit=cunit,
                label=clbl,
                digest=digest,
                sample_size=cn,
                coverage_status=cov_status,
            )

    _du_sfx = f" {diff_unit}" if diff_unit else ""
    highlights = (
        f"compare_groups({real_metric}, {label_b} vs {label_a}): "
        f"N_A={n_a}, N_B={n_b}, P50={st_a['p50']}→{st_b['p50']} (Δ={diff_p50}{_du_sfx}), "
        f"{mean_label}={st_a['mean']}→{st_b['mean']} (Δ={diff_mean}{_du_sfx}, 95% CI [{ci_low}, {ci_high}]), "
        f"MW p={mw_p}, Cliff's δ={cliffs_d}, KS D={ks_d}"
    )
    if simpson_reversal:
        highlights += f"；警告：按 {real_strata} 分层出现辛普森悖论反转(分层ΔP50={weighted_diff_p50})"

    ev_type = EvidenceType.STRATIFIED_COMPARISON if real_strata else EvidenceType.GROUP_COMPARISON
    return rt.register_artifact(
        tool_name="stat_tool",
        op="compare_groups",
        evidence_type=ev_type,
        grain=DrillLevel.CELL,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="compare_groups",
            dataset_ids=dataset_ids,
            metrics=[real_metric],
            evidence_type=ev_type,
            drill_level=DrillLevel.CELL,
            scope=scope,
        ),
        row_count=n_total,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=summary_dict["rows"],
        units={real_metric: unit},
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )



def _audit_single_confounder(
    rt: ToolRuntime,
    con: duckdb.DuckDBPyConnection,
    cur_view: str,
    cur_col_types: dict[str, str],
    cur_where_a: str,
    cur_where_b: str,
    col: str,
    *,
    smd_threshold: float = 0.25,
    tvd_threshold: float = 0.15,
    ks_alpha: float = 0.01,
) -> dict[str, Any] | None:
    cq = sql_ident(col)
    dtype = cur_col_types[col]
    is_num_type = _is_numeric_duckdb_type(dtype)
    is_cat_hint = col.lower() in _CATEGORICAL_CONFOUNDER_LOWER or not is_num_type

    rows_a = [
        r[0]
        for r in con.execute(
            f"SELECT {cq} FROM {cur_view} WHERE ({cur_where_a}) AND {cq} IS NOT NULL"
        ).fetchall()
    ]
    rows_b = [
        r[0]
        for r in con.execute(
            f"SELECT {cq} FROM {cur_view} WHERE ({cur_where_b}) AND {cq} IS NOT NULL"
        ).fetchall()
    ]
    if not rows_a or not rows_b:
        return None

    sent_c = _get_sentinels_set(rt, col, cur_view)
    is_dbm_c = _detect_is_dbm(rt, col, cur_view, None)

    smd_val: float | None = None
    ks_d_val: float | None = None
    ks_p_val: float | None = None
    tvd_val: float | None = None
    max_prop_delta: float | None = None
    mean_a_c: float | None = None
    mean_b_c: float | None = None
    imbalance_score = 0.0
    imbalanced = False

    if is_num_type:
        fa, _ = _filter_samples(rows_a, sentinels=sent_c, is_dbm=is_dbm_c)
        fb, _ = _filter_samples(rows_b, sentinels=sent_c, is_dbm=is_dbm_c)
        if fa and fb:
            ma_arith = sum(fa) / len(fa)
            mb_arith = sum(fb) / len(fb)
            ma_lin = rf_linear_power_mean(fa) if is_dbm_c else None
            mb_lin = rf_linear_power_mean(fb) if is_dbm_c else None
            ma = ma_lin if ma_lin is not None else ma_arith
            mb = mb_lin if mb_lin is not None else mb_arith
            mean_a_c = round(ma, 4)
            mean_b_c = round(mb, 4)
            va = sum((x - ma_arith) ** 2 for x in fa) / max(1, len(fa) - 1) if len(fa) > 1 else 0.0
            vb = sum((x - mb_arith) ** 2 for x in fb) / max(1, len(fb) - 1) if len(fb) > 1 else 0.0
            denom_df = max(1, len(fa) + len(fb) - 2)
            pooled_var = ((max(0, len(fa) - 1) * va) + (max(0, len(fb) - 1) * vb)) / denom_df
            s_pool = math.sqrt(max(0.0, pooled_var))
            if s_pool > 1e-12:
                smd_val = round((mb - ma) / s_pool, 4)
            elif abs(mb - ma) > 1e-9:
                smd_val = 999.0 if mb > ma else -999.0
            else:
                smd_val = 0.0
            ks_res = ks_2samp_test(fb, fa)
            ks_d_val = round(ks_res["ks_stat"], 4)
            ks_p_val = round(ks_res["p_value"], 6)
            imbalance_score = max(imbalance_score, abs(smd_val))
            if abs(smd_val) >= smd_threshold or (ks_res["p_value"] < ks_alpha and ks_res["ks_stat"] >= 0.15):
                imbalanced = True

    # 对分类列或低基数离散数值列同时计算 TVD / 最大占比差
    str_a = [str(v) for v in rows_a]
    str_b = [str(v) for v in rows_b]
    uniq_vals = set(str_a) | set(str_b)
    if is_cat_hint or len(uniq_vals) <= 20:
        ca_cnt = collections.Counter(str_a)
        cb_cnt = collections.Counter(str_b)
        na_c = float(len(str_a))
        nb_c = float(len(str_b))
        l1 = 0.0
        mpd = 0.0
        for uv in uniq_vals:
            pa = ca_cnt[uv] / na_c
            pb = cb_cnt[uv] / nb_c
            d = abs(pb - pa)
            l1 += d
            if d > mpd:
                mpd = d
        tvd_val = round(0.5 * l1, 4)
        max_prop_delta = round(mpd, 4)
        imbalance_score = max(imbalance_score, tvd_val * 2.0)
        if tvd_val >= tvd_threshold or max_prop_delta >= tvd_threshold:
            imbalanced = True

    return {
        "column": col,
        "kind": "categorical" if (is_cat_hint and not is_num_type) else ("discrete_numeric" if len(uniq_vals) <= 20 else "numeric"),
        "n_a": len(rows_a),
        "n_b": len(rows_b),
        "mean_a": mean_a_c,
        "mean_b": mean_b_c,
        "smd": smd_val,
        "ks_d": ks_d_val,
        "ks_p": ks_p_val,
        "tvd": tvd_val,
        "max_prop_delta": max_prop_delta,
        "imbalanced": imbalanced,
        "_score": round(imbalance_score, 4),
    }


# ---------------------------------------------------------------------------
# 4. Op 2: audit_confounders
# ---------------------------------------------------------------------------


def _exec_audit_confounders(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    req_view_raw = str(params.get("view") or "").strip().lower()
    view = req_view_raw or "v_l1_srs_valid"
    if view not in ALLOWED_VIEWS:
        raise UnsafeSqlError(f"非白名单视图: {view!r}")

    group_a_raw = params.get("group_a_where")
    group_b_raw = params.get("group_b_where")
    group_col_raw = params.get("group_col")
    target_metric_raw = params.get("target_metric") or params.get("metric_col") or params.get("target_col")
    cand_raw = params.get("candidate_confounders") or params.get("check_cols")
    strata_raw = params.get("strata_col")
    smd_threshold = float(params.get("smd_threshold", 0.25))
    tvd_threshold = float(params.get("tvd_threshold", 0.15))
    ks_alpha = float(params.get("ks_alpha", 0.01))

    if group_a_raw:
        validate_where_fragment(str(group_a_raw), view=view)
    if group_b_raw:
        validate_where_fragment(str(group_b_raw), view=view)

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        if not req_view_raw:
            extra_hints: list[str] = []
            if strata_raw:
                extra_hints.append(str(strata_raw))
            if group_col_raw:
                extra_hints.append(str(group_col_raw))
            if isinstance(cand_raw, (list, tuple)):
                extra_hints.extend(str(c) for c in cand_raw if c)
            view = _infer_view_from_schema(
                con,
                str(target_metric_raw).strip() if target_metric_raw else None,
                extra_hints,
            )
        if not _view_exists(con, view):
            raise ValueError(f"视图 {view} 在当前挂载数据集中不可用")

        col_types = _describe_view_cols(con, view)

        # 解析双组 WHERE 条件（支持显式 group_a_where/group_b_where、group_col 或双数据集自动推演）
        if group_a_raw and group_b_raw:
            where_a = validate_where_fragment(str(group_a_raw), view=view)
            where_b = validate_where_fragment(str(group_b_raw), view=view)
        else:
            gcol = _resolve_col_name(str(group_col_raw), col_types) if group_col_raw else None
            if gcol is None:
                if "role_arm" in col_types:
                    arms = [
                        str(r[0])
                        for r in con.execute(
                            f"SELECT DISTINCT CAST(role_arm AS VARCHAR) FROM {view} WHERE role_arm IS NOT NULL"
                        ).fetchall()
                    ]
                    if "A" in arms and "B" in arms:
                        gcol = "role_arm"
                if gcol is None and "dataset_id" in col_types and len(dataset_ids) >= 2:
                    gcol = "dataset_id"
            if gcol is None:
                raise ValueError("audit_confounders 需要 group_a_where & group_b_where（或有效的 group_col / 双臂挂载）")
            gq = sql_ident(gcol)
            dvals = [
                str(r[0])
                for r in con.execute(
                    f"SELECT DISTINCT CAST({gq} AS VARCHAR) FROM {view} WHERE {gq} IS NOT NULL ORDER BY 1 LIMIT 8"
                ).fetchall()
            ]
            if "A" in dvals and "B" in dvals:
                va, vb = "A", "B"
            elif len(dvals) >= 2:
                va, vb = dvals[0], dvals[1]
            else:
                raise ValueError(f"分组列 {gcol!r} 有效取值不足 2 个，无法执行混杂对比审计")
            va_esc = va.replace("'", "''")
            vb_esc = vb.replace("'", "''")
            where_a = validate_where_fragment(f"CAST({gq} AS VARCHAR) = '{va_esc}'", view=view)
            where_b = validate_where_fragment(f"CAST({gq} AS VARCHAR) = '{vb_esc}'", view=view)

        real_target = _resolve_col_name(str(target_metric_raw), col_types) if target_metric_raw else None
        real_strata_req = _resolve_col_name(str(strata_raw), col_types) if strata_raw else None

        # 解析候选混杂因子列表
        if isinstance(cand_raw, (list, tuple)) and cand_raw:
            candidates = [
                rc
                for c in cand_raw
                if (rc := _resolve_col_name(str(c), col_types)) is not None
            ]
            # V-68 (W3-F1 T1): 即使显式指定 candidate_confounders（如 ["srsUeNiDb"]），
            # 仍强制并入当前视图存在的核心强弱场/带宽混杂列，防止漏检 preSinr 辛普森反转
            for core_c in _CORE_FIELD_CONFOUNDERS:
                rc = _resolve_col_name(core_c, col_types)
                if rc is not None and (real_target is None or rc.lower() != real_target.lower()):
                    candidates.append(rc)
        else:
            candidates = [
                rc
                for c in _DEFAULT_CONFOUNDER_CANDIDATES
                if (rc := _resolve_col_name(c, col_types)) is not None
                and (real_target is None or rc.lower() != real_target.lower())
            ]
        # 去重保序
        seen_c: set[str] = set()
        candidates = [c for c in candidates if not (c.lower() in seen_c or seen_c.add(c.lower()))]

        n_a_row = con.execute(f"SELECT COUNT(*) FROM {view} WHERE ({where_a})").fetchone()
        n_b_row = con.execute(f"SELECT COUNT(*) FROM {view} WHERE ({where_b})").fetchone()
        n_a_total = int(n_a_row[0] or 0) if n_a_row else 0
        n_b_total = int(n_b_row[0] or 0) if n_b_row else 0
        n_total = n_a_total + n_b_total

        confounder_details: list[dict[str, Any]] = []
        imbalanced_confounders: list[str] = []
        confounders_checked: list[str] = []


        for col in candidates:
            detail = _audit_single_confounder(
                rt, con, view, col_types, where_a, where_b, col,
                smd_threshold=smd_threshold, tvd_threshold=tvd_threshold, ks_alpha=ks_alpha,
            )
            if detail is None:
                continue
            confounders_checked.append(col)
            confounder_details.append(detail)

        def _resolve_aux_group_wheres(
            aux_view: str,
            aux_col_types: dict[str, str],
        ) -> tuple[str | None, str | None]:
            if view == aux_view:
                return where_a, where_b
            aux_wa: str | None = None
            aux_wb: str | None = None
            if group_a_raw and group_b_raw:
                try:
                    _wa = validate_where_fragment(str(group_a_raw), view=aux_view)
                    _wb = validate_where_fragment(str(group_b_raw), view=aux_view)
                    _ca = con.execute(f"SELECT COUNT(*) FROM {aux_view} WHERE ({_wa})").fetchone()
                    _cb = con.execute(f"SELECT COUNT(*) FROM {aux_view} WHERE ({_wb})").fetchone()
                    if _ca and _cb and int(_ca[0] or 0) > 0 and int(_cb[0] or 0) > 0:
                        aux_wa, aux_wb = _wa, _wb
                except Exception:
                    aux_wa, aux_wb = None, None
            if aux_wa is None or aux_wb is None:
                aux_gcol: str | None = _resolve_col_name(str(group_col_raw), aux_col_types) if group_col_raw else None
                if aux_gcol is None and "role_arm" in aux_col_types:
                    try:
                        _arms = [
                            str(r[0])
                            for r in con.execute(
                                f"SELECT DISTINCT CAST(role_arm AS VARCHAR) FROM {aux_view} WHERE role_arm IS NOT NULL"
                            ).fetchall()
                        ]
                        if "A" in _arms and "B" in _arms:
                            aux_gcol = "role_arm"
                    except Exception:
                        pass
                if aux_gcol is None and "dataset_id" in aux_col_types and len(dataset_ids) >= 2:
                    aux_gcol = "dataset_id"
                if aux_gcol:
                    _gq = sql_ident(aux_gcol)
                    try:
                        _dvals = [
                            str(r[0])
                            for r in con.execute(
                                f"SELECT DISTINCT CAST({_gq} AS VARCHAR) FROM {aux_view} WHERE {_gq} IS NOT NULL ORDER BY 1 LIMIT 8"
                            ).fetchall()
                        ]
                        if "A" in _dvals and "B" in _dvals:
                            _va, _vb = "A", "B"
                        elif len(_dvals) >= 2:
                            _va, _vb = _dvals[0], _dvals[1]
                        else:
                            _va, _vb = None, None
                        if _va is not None and _vb is not None:
                            aux_wa = validate_where_fragment(
                                f"CAST({_gq} AS VARCHAR) = '{_va.replace(chr(39), chr(39) * 2)}'", view=aux_view
                            )
                            aux_wb = validate_where_fragment(
                                f"CAST({_gq} AS VARCHAR) = '{_vb.replace(chr(39), chr(39) * 2)}'", view=aux_view
                            )
                    except Exception:
                        aux_wa, aux_wb = None, None
            return aux_wa, aux_wb

        # V-72: 当在 L2 视图 (v_l2_537_valid / v_l2_537_tti) 上执行混杂审计且同库挂载 L1 时，
        # 通过升级后的 v_segment_window (时间对齐 ASOF JOIN) 提前核查核心 L1 无线环境混杂因子 (preSinr/usrRsrp/srsUeNiDb)。
        is_l2_view = view in ("v_l2_537_valid", "v_l2_537_tti")
        seg_view = "v_segment_window"
        seg_col_types: dict[str, str] = {}
        seg_where_a: str | None = None
        seg_where_b: str | None = None
        if is_l2_view and _view_exists(con, "v_l1_srs_valid") and _view_exists(con, seg_view):
            seg_col_types = _describe_view_cols(con, seg_view)
            seg_where_a, seg_where_b = _resolve_aux_group_wheres(seg_view, seg_col_types)
            if seg_where_a and seg_where_b:
                for l1_cf in ("preSinr", "usrRsrp", "srsUeNiDb"):
                    rc_seg = _resolve_col_name(l1_cf, seg_col_types)
                    if rc_seg and not any(c.lower() == rc_seg.lower() for c in confounders_checked):
                        det_seg = _audit_single_confounder(
                            rt,
                            con,
                            seg_view,
                            seg_col_types,
                            seg_where_a,
                            seg_where_b,
                            rc_seg,
                            smd_threshold=smd_threshold,
                            tvd_threshold=tvd_threshold,
                            ks_alpha=ks_alpha,
                        )
                        if det_seg is not None:
                            det_seg["source_view"] = seg_view
                            confounders_checked.append(rc_seg)
                            confounder_details.append(det_seg)

        # 按失衡严重度降序排列（Python Timsort 稳定：精确并列时保留原序，确保 freqUserRbNum 精确并列时胜出）
        confounder_details.sort(key=lambda d: (1 if d["imbalanced"] else 0, round(float(d["_score"]), 4)), reverse=True)
        imbalanced_confounders = [d["column"] for d in confounder_details if d["imbalanced"]]
        for d in confounder_details:
            d.pop("_score", None)

        # 若指定了 target_metric（或回退探测出主 KPI），执行辛普森悖论分层反转审计
        simpson_reversal = False
        primary_simpson_reversal = False
        companion_l1_simpson_reversal = False
        strata_summary: list[dict[str, Any]] = []
        eff_strata_col: str | None = real_strata_req
        overall_diff_p50: float | None = None
        overall_diff_mean: float | None = None
        stratified_diff_p50: float | None = None
        stratified_diff_mean: float | None = None
        target_unit = ""
        strat_sample_size = n_total
        companion_l1_simpson: dict[str, Any] | None = None
        l2_cross_strat_succeeded = False
        strat_source_view = view

        # V-68 (W3-F1 T1): 无论是否传入了不可解析的跨层 target_metric（如在 L1 视图传 L2 指标），
        # 只要 real_target 为空且检出强弱场混杂因子失衡，即自动回退主 KPI 完成辛普森反转审计
        if real_target is None:
            _field_conf_lower = {"presinr", "presinr_round_p50", "spfpresinr"}
            if any(c.lower() in _field_conf_lower for c in imbalanced_confounders):
                for _fallback_kpi in ("postSinrPerUe[0]", "postSinr", "instBfSinrGain[0]", "bfgain_min_stream_val"):
                    _cand_t = _resolve_col_name(_fallback_kpi, col_types)
                    if _cand_t and _is_numeric_duckdb_type(col_types[_cand_t]):
                        real_target = _cand_t
                        break

        def _run_stratified_check(
            cur_view: str,
            cur_col_types: dict[str, str],
            cur_where_a: str,
            cur_where_b: str,
            cur_target: str,
            cur_strata: str,
        ) -> dict[str, Any] | None:
            cur_target_is_dbm = _detect_is_dbm(rt, cur_target, cur_view, None)
            cur_target_unit = _get_field_unit_safe(rt, cur_target, cur_view) or ("dBm" if cur_target_is_dbm else "")
            cur_target_sent = _get_sentinels_set(rt, cur_target, cur_view)
            tq = sql_ident(cur_target)
            sq = sql_ident(cur_strata)
            s_is_num = _is_numeric_duckdb_type(cur_col_types[cur_strata])

            def _fetch_target_strata(where_frag: str) -> list[tuple[float, Any]]:
                qrows = con.execute(
                    f"SELECT TRY_CAST({tq} AS DOUBLE), {sq} FROM {cur_view} "
                    f"WHERE ({where_frag}) AND {tq} IS NOT NULL AND {sq} IS NOT NULL"
                ).fetchall()
                out_pairs: list[tuple[float, Any]] = []
                for tv, sv in qrows:
                    if tv is None:
                        continue
                    fv = float(tv)
                    if not math.isfinite(fv) or (cur_target_sent and fv in cur_target_sent):
                        continue
                    if cur_target_is_dbm and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM):
                        continue
                    out_pairs.append((fv, sv))
                return out_pairs

            pairs_a = _fetch_target_strata(cur_where_a)
            pairs_b = _fetch_target_strata(cur_where_b)
            if not pairs_a or not pairs_b:
                return None

            all_va = [p[0] for p in pairs_a]
            all_vb = [p[0] for p in pairs_b]
            sa_all = sorted(all_va)
            sb_all = sorted(all_vb)
            overall_p50_a = quantile_linear(sa_all, 0.5)
            overall_p50_b = quantile_linear(sb_all, 0.5)
            overall_mean_a = rf_linear_power_mean(all_va) if cur_target_is_dbm else (sum(all_va) / len(all_va))
            overall_mean_b = rf_linear_power_mean(all_vb) if cur_target_is_dbm else (sum(all_vb) / len(all_vb))
            ov_dp = round(overall_p50_b - overall_p50_a, 4)
            ov_dm = round(overall_mean_b - overall_mean_a, 4) if (overall_mean_a is not None and overall_mean_b is not None) else None

            # 连续高基数分层列按四分位分桶，低基数直接按精确值分层
            all_s_raw = [p[1] for p in pairs_a] + [p[1] for p in pairs_b]
            uniq_s = {str(x) for x in all_s_raw}
            bin_edges: list[float] | None = None
            if s_is_num and len(uniq_s) > 8:
                s_nums = sorted(float(x) for x in all_s_raw if math.isfinite(float(x)))
                if len(s_nums) >= 8:
                    bin_edges = [
                        quantile_linear(s_nums, 0.25),
                        quantile_linear(s_nums, 0.50),
                        quantile_linear(s_nums, 0.75),
                    ]

            def _stratum_label(sv: Any) -> str:
                if bin_edges is None:
                    return str(sv)
                fv = float(sv)
                if fv <= bin_edges[0]:
                    return f"Q1(<={bin_edges[0]:.2f})"
                if fv <= bin_edges[1]:
                    return f"Q2({bin_edges[0]:.2f}~{bin_edges[1]:.2f}]"
                if fv <= bin_edges[2]:
                    return f"Q3({bin_edges[1]:.2f}~{bin_edges[2]:.2f}]"
                return f"Q4(>{bin_edges[2]:.2f})"

            ga_map: dict[str, list[float]] = collections.defaultdict(list)
            gb_map: dict[str, list[float]] = collections.defaultdict(list)
            for tv, sv in pairs_a:
                ga_map[_stratum_label(sv)].append(tv)
            for tv, sv in pairs_b:
                gb_map[_stratum_label(sv)].append(tv)

            cur_strata_summary: list[dict[str, Any]] = []
            w_tot = 0.0
            dp_acc = 0.0
            dm_acc = 0.0
            rev_w_p50 = 0.0
            rev_c_p50 = 0
            rev_w_mean = 0.0
            rev_c_mean = 0
            for sk in sorted(set(ga_map.keys()) & set(gb_map.keys())):
                va_s = ga_map[sk]
                vb_s = gb_map[sk]
                if len(va_s) < 2 or len(vb_s) < 2:
                    continue
                p50_a_s = quantile_linear(sorted(va_s), 0.5)
                p50_b_s = quantile_linear(sorted(vb_s), 0.5)
                m_a_s = rf_linear_power_mean(va_s) if cur_target_is_dbm else (sum(va_s) / len(va_s))
                m_b_s = rf_linear_power_mean(vb_s) if cur_target_is_dbm else (sum(vb_s) / len(vb_s))
                dp_s = round(p50_b_s - p50_a_s, 4)
                dm_s = round(m_b_s - m_a_s, 4) if (m_a_s is not None and m_b_s is not None) else dp_s
                w_s = float(len(va_s) + len(vb_s))
                w_tot += w_s
                dp_acc += w_s * dp_s
                dm_acc += w_s * dm_s
                if ov_dp is not None and abs(ov_dp) > 1e-6 and (dp_s * ov_dp < 0):
                    rev_w_p50 += w_s
                    rev_c_p50 += 1
                if ov_dm is not None and abs(ov_dm) > 1e-6 and (dm_s * ov_dm < 0):
                    rev_w_mean += w_s
                    rev_c_mean += 1
                cur_strata_summary.append(
                    {
                        "stratum": sk,
                        "n_a": len(va_s),
                        "n_b": len(vb_s),
                        "p50_a": round(p50_a_s, 4),
                        "p50_b": round(p50_b_s, 4),
                        "mean_a": _round_opt(m_a_s, 4),
                        "mean_b": _round_opt(m_b_s, 4),
                        "diff_p50": dp_s,
                        "diff_mean": dm_s,
                    }
                )

            st_dp: float | None = None
            st_dm: float | None = None
            is_rev = False
            if w_tot > 0:
                st_dp = round(dp_acc / w_tot, 4)
                st_dm = round(dm_acc / w_tot, 4)
                n_st = len(cur_strata_summary)
                maj_cnt = max(1, (n_st + 1) // 2)
                p50_rev = (
                    ov_dp is not None
                    and abs(ov_dp) > 1e-6
                    and abs(st_dp) > 1e-6
                    and (st_dp * ov_dp < 0)
                    and rev_w_p50 > 0.5 * w_tot
                    and rev_c_p50 >= maj_cnt
                )
                mean_rev = (
                    ov_dm is not None
                    and abs(ov_dm) > 1e-6
                    and abs(st_dm) > 1e-6
                    and (st_dm * ov_dm < 0)
                    and rev_w_mean > 0.5 * w_tot
                    and rev_c_mean >= maj_cnt
                )
                is_rev = bool(p50_rev or mean_rev)

            return {
                "strata_col": cur_strata,
                "target_metric": cur_target,
                "target_unit": cur_target_unit,
                "overall_diff_p50": ov_dp,
                "overall_diff_mean": ov_dm,
                "stratified_diff_p50": st_dp,
                "stratified_diff_mean": st_dm,
                "strata_summary": cur_strata_summary,
                "simpson_reversal": is_rev,
                "n_total": len(pairs_a) + len(pairs_b),
            }

        checked_strat_pairs: set[tuple[str, str, str]] = set()
        if real_target:
            target_is_dbm = _detect_is_dbm(rt, real_target, view, None)
            target_unit = _get_field_unit_safe(rt, real_target, view) or ("dBm" if target_is_dbm else "")

            # V-72: 当审计 L2 视图上的 L2 目标列且 L1 已挂载时，优先通过 v_segment_window
            # 按时间对齐的 L1 preSinr（及用户指定的 L1 分层列）直接对请求的 L2 目标列执行分层对比，
            # 保留 L2 目标列作为主 target_metric / strata_summary / stratified_diff_*！
            if is_l2_view and seg_col_types and seg_where_a and seg_where_b:
                seg_target = _resolve_col_name(real_target, seg_col_types)
                if seg_target and _is_numeric_duckdb_type(seg_col_types[seg_target]):
                    seg_strata_cands: list[str] = []
                    seen_seg_s: set[str] = set()
                    seg_req_s = _resolve_col_name(str(strata_raw), seg_col_types) if strata_raw else None
                    for cand_s in (
                        ([seg_req_s] if seg_req_s else [])
                        + [_resolve_col_name(c, seg_col_types) for c in ("preSinr", "usrRsrp", "srsUeNiDb")]
                        + [_resolve_col_name(c, seg_col_types) for c in imbalanced_confounders]
                    ):
                        if (
                            cand_s
                            and cand_s in seg_col_types
                            and cand_s.lower() != seg_target.lower()
                            and cand_s.lower() not in seen_seg_s
                        ):
                            seen_seg_s.add(cand_s.lower())
                            seg_strata_cands.append(cand_s)

                    seg_first: dict[str, Any] | None = None
                    seg_win: dict[str, Any] | None = None
                    for sc in seg_strata_cands:
                        checked_strat_pairs.add((seg_view.lower(), sc.lower(), seg_target.lower()))
                        res_seg = _run_stratified_check(seg_view, seg_col_types, seg_where_a, seg_where_b, seg_target, sc)
                        if res_seg is None or not res_seg.get("strata_summary"):
                            continue
                        if seg_first is None:
                            seg_first = res_seg
                        if res_seg["simpson_reversal"]:
                            seg_win = res_seg
                            break
                    chosen_seg = seg_win or seg_first
                    if chosen_seg is not None:
                        l2_cross_strat_succeeded = True
                        strat_source_view = seg_view
                        eff_strata_col = chosen_seg["strata_col"]
                        target_unit = chosen_seg["target_unit"] or target_unit
                        overall_diff_p50 = chosen_seg["overall_diff_p50"]
                        overall_diff_mean = chosen_seg["overall_diff_mean"]
                        stratified_diff_p50 = chosen_seg["stratified_diff_p50"]
                        stratified_diff_mean = chosen_seg["stratified_diff_mean"]
                        strata_summary = chosen_seg["strata_summary"]
                        strat_sample_size = chosen_seg["n_total"]
                        primary_simpson_reversal = bool(chosen_seg["simpson_reversal"])
                        simpson_reversal = primary_simpson_reversal
                        if primary_simpson_reversal:
                            limitations.append(
                                f"[SIMPSON_PARADOX] 跨层时间对齐({seg_view})检出 L2 目标指标 {real_target} "
                                f"总体差值(P50={overall_diff_p50}, Mean={overall_diff_mean}) "
                                f"与按 L1 {eff_strata_col} 分层加权差值(P50={stratified_diff_p50}, Mean={stratified_diff_mean}) "
                                "发生方向反转！严禁直接依据未分层总体均值下达优劣定论。"
                            )

            # 单视图分层扫描（非跨层 L2 或 v_segment_window 无有效匹配行时）
            if not l2_cross_strat_succeeded:
                # V-68 (W3-F1 T1): 按 [请求 strata_col, *按失衡严重度排序的 imbalanced_confounders] 依次分层扫描；
                # 任一候选触发辛普森反转即锁定该胜出分层列，杜绝单列盲区
                strata_candidates: list[str] = []
                seen_st: set[str] = set()
                for sc in ([real_strata_req] if real_strata_req else []) + list(imbalanced_confounders):
                    if sc and sc in col_types and sc.lower() != real_target.lower() and sc.lower() not in seen_st:
                        seen_st.add(sc.lower())
                        strata_candidates.append(sc)
                if not strata_candidates and confounders_checked:
                    for sc in confounders_checked:
                        if sc in col_types and sc.lower() != real_target.lower():
                            strata_candidates.append(sc)
                            break

                first_res: dict[str, Any] | None = None
                winning_res: dict[str, Any] | None = None
                for sc in strata_candidates:
                    checked_strat_pairs.add((view.lower(), sc.lower(), real_target.lower()))
                    res_sc = _run_stratified_check(view, col_types, where_a, where_b, real_target, sc)
                    if res_sc is None:
                        continue
                    if first_res is None:
                        first_res = res_sc
                    if res_sc["simpson_reversal"]:
                        winning_res = res_sc
                        break

                chosen_res = winning_res or first_res
                if chosen_res is not None:
                    eff_strata_col = chosen_res["strata_col"]
                    target_unit = chosen_res["target_unit"] or target_unit
                    overall_diff_p50 = chosen_res["overall_diff_p50"]
                    overall_diff_mean = chosen_res["overall_diff_mean"]
                    stratified_diff_p50 = chosen_res["stratified_diff_p50"]
                    stratified_diff_mean = chosen_res["stratified_diff_mean"]
                    strata_summary = chosen_res["strata_summary"]
                    strat_sample_size = chosen_res["n_total"]
                    primary_simpson_reversal = bool(chosen_res["simpson_reversal"])
                    simpson_reversal = primary_simpson_reversal
                    if primary_simpson_reversal:
                        limitations.append(
                            f"[SIMPSON_PARADOX] 目标指标 {real_target} 总体差值(P50={overall_diff_p50}, Mean={overall_diff_mean}) "
                            f"与按 {eff_strata_col} 分层加权差值(P50={stratified_diff_p50}, Mean={stratified_diff_mean}) "
                            "发生方向反转！严禁直接依据未分层总体均值下达优劣定论。"
                        )
                elif eff_strata_col is None and strata_candidates:
                    eff_strata_col = strata_candidates[0]

        # V-73: 当主目标尚未检出辛普森反转且同库存在 v_l1_srs_valid 时，执行伴随 L1 preSinr -> postSinrPerUe[0]
        # 辛普森反转检查；结果严格隔离在 companion_l1_simpson 与 companion_l1_simpson_reversal 中，
        # 绝不覆写主 target_metric / strata_col / strata_summary / stratified_diff_*！
        if not primary_simpson_reversal and _view_exists(con, "v_l1_srs_valid"):
            l1_view = "v_l1_srs_valid"
            l1_col_types = col_types if view == l1_view else _describe_view_cols(con, l1_view)
            l1_pre_col: str | None = None
            for _cand_pre in ("preSinr", "preSinr_round_p50", "spfPreSinr"):
                _rc_pre = _resolve_col_name(_cand_pre, l1_col_types)
                if _rc_pre and _is_numeric_duckdb_type(l1_col_types[_rc_pre]):
                    l1_pre_col = _rc_pre
                    break
            l1_target_col: str | None = None
            for _cand_tgt in ("postSinrPerUe[0]", "postSinr", "instBfSinrGain[0]"):
                _rc_tgt = _resolve_col_name(_cand_tgt, l1_col_types)
                if _rc_tgt and _is_numeric_duckdb_type(l1_col_types[_rc_tgt]):
                    l1_target_col = _rc_tgt
                    break

            already_checked_exact = (
                bool(l1_pre_col and l1_target_col)
                and (l1_view.lower(), l1_pre_col.lower(), l1_target_col.lower()) in checked_strat_pairs
            )

            l1_where_a: str | None = None
            l1_where_b: str | None = None
            if not already_checked_exact and l1_pre_col and l1_target_col:
                l1_where_a, l1_where_b = _resolve_aux_group_wheres(l1_view, l1_col_types)

            if not already_checked_exact and l1_pre_col and l1_target_col and l1_where_a and l1_where_b:
                l1_res = _run_stratified_check(l1_view, l1_col_types, l1_where_a, l1_where_b, l1_target_col, l1_pre_col)
                if l1_res and l1_res["simpson_reversal"]:
                    l1_pre_detail = _audit_single_confounder(
                        rt,
                        con,
                        l1_view,
                        l1_col_types,
                        l1_where_a,
                        l1_where_b,
                        l1_pre_col,
                        smd_threshold=smd_threshold,
                        tvd_threshold=tvd_threshold,
                        ks_alpha=ks_alpha,
                    )
                    if l1_pre_detail is not None:
                        l1_pre_detail.pop("_score", None)
                        l1_pre_detail["imbalanced"] = True
                        l1_pre_detail["source_view"] = l1_view
                        if not any(d["column"].lower() == l1_pre_col.lower() for d in confounder_details):
                            confounder_details.insert(0, l1_pre_detail)
                    if not any(c.lower() == l1_pre_col.lower() for c in confounders_checked):
                        confounders_checked.append(l1_pre_col)
                    if not any(c.lower() == l1_pre_col.lower() for c in imbalanced_confounders):
                        imbalanced_confounders.insert(0, l1_pre_col)

                    companion_l1_simpson_reversal = True
                    simpson_reversal = True
                    companion_l1_simpson = {
                        "view": l1_view,
                        "target_metric": l1_target_col,
                        "strata_col": l1_pre_col,
                        "simpson_reversal": True,
                        "overall_diff_p50": l1_res["overall_diff_p50"],
                        "overall_diff_mean": l1_res["overall_diff_mean"],
                        "stratified_diff_p50": l1_res["stratified_diff_p50"],
                        "stratified_diff_mean": l1_res["stratified_diff_mean"],
                        "strata_summary": l1_res["strata_summary"],
                        "n_total": l1_res["n_total"],
                    }
                    limitations.append(
                        f"[SIMPSON_PARADOX] 伴随 L1 ({l1_view}) 审计检出目标指标 {l1_target_col} 总体差值"
                        f"(P50={l1_res['overall_diff_p50']}, Mean={l1_res['overall_diff_mean']}) 与按 {l1_pre_col} 分层加权差值"
                        f"(P50={l1_res['stratified_diff_p50']}, Mean={l1_res['stratified_diff_mean']}) 发生方向反转！"
                        "严禁直接依据未分层总体均值下达优劣定论。"
                    )

    if imbalanced_confounders:
        limitations.append(
            f"检出 {len(imbalanced_confounders)} 个分布失衡混杂因子: {', '.join(imbalanced_confounders)}"
        )

    audit_event = {
        "op": "audit_confounders",
        "view": view,
        "strat_source_view": strat_source_view,
        "confounders_checked": confounders_checked,
        "imbalanced_confounders": imbalanced_confounders,
        "simpson_reversal": simpson_reversal,
        "primary_simpson_reversal": primary_simpson_reversal,
        "companion_l1_simpson_reversal": companion_l1_simpson_reversal,
        "strata_col": eff_strata_col,
        "target_metric": real_target,
        "overall_diff_p50": overall_diff_p50,
        "overall_diff_mean": overall_diff_mean,
        "stratified_diff_p50": stratified_diff_p50,
        "stratified_diff_mean": stratified_diff_mean,
        "strata_summary": strata_summary,
    }

    summary_dict: dict[str, Any] = {
        "op": "audit_confounders",
        "view": view,
        "strat_source_view": strat_source_view,
        "cross_layer_l2_stratified": l2_cross_strat_succeeded,
        "n_a": n_a_total,
        "n_b": n_b_total,
        "target_metric": real_target,
        "strata_col": eff_strata_col,
        "confounders_checked": confounders_checked,
        "imbalanced_confounders": imbalanced_confounders,
        "confounder_details": confounder_details,
        "simpson_reversal": simpson_reversal,
        "primary_simpson_reversal": primary_simpson_reversal,
        "companion_l1_simpson_reversal": companion_l1_simpson_reversal,
        "overall_diff_p50": overall_diff_p50,
        "overall_diff_mean": overall_diff_mean,
        "stratified_diff_p50": stratified_diff_p50,
        "stratified_diff_mean": stratified_diff_mean,
        "strata_summary": strata_summary,
        "audit_event": audit_event,
        "rows": confounder_details,
    }
    if companion_l1_simpson is not None:
        summary_dict["companion_l1_simpson"] = companion_l1_simpson

    diff_u = "dB" if target_unit.lower() == "dbm" else _sanitize_display_unit(target_unit)
    claims["$.confounders_checked_cnt"] = _make_claim(
        path="$.confounders_checked_cnt",
        value=len(confounders_checked),
        unit="个",
        label="已核查混杂协变量数",
        digest=digest,
        sample_size=n_total,
        coverage_status=cov_status,
    )
    claims["$.imbalanced_confounders_cnt"] = _make_claim(
        path="$.imbalanced_confounders_cnt",
        value=len(imbalanced_confounders),
        unit="个",
        label="检出分布失衡混杂因子数",
        digest=digest,
        sample_size=n_total,
        coverage_status=cov_status,
    )
    for item in confounder_details[:5]:
        cname = item["column"]
        if len(claims) >= MAX_STAT_CLAIMS - 8:
            break
        if item["smd"] is not None:
            claims[f"$.confounder.{cname}.smd"] = _make_claim(
                path=f"$.confounder.{cname}.smd",
                value=item["smd"],
                unit="",
                label=f"混杂因子 {cname} 标准化均值差 (SMD)",
                digest=digest,
                sample_size=item["n_a"] + item["n_b"],
                coverage_status=cov_status,
            )
        if item["tvd"] is not None and len(claims) < MAX_STAT_CLAIMS - 7:
            claims[f"$.confounder.{cname}.tvd"] = _make_claim(
                path=f"$.confounder.{cname}.tvd",
                value=item["tvd"],
                unit="",
                label=f"混杂因子 {cname} 分布总变差距离 (TVD)",
                digest=digest,
                sample_size=item["n_a"] + item["n_b"],
                coverage_status=cov_status,
            )

    if real_target:
        for cpath, cval, clbl in (
            ("$.overall_diff_p50", overall_diff_p50, f"{real_target} 未分层总体 P50 差值 (B-A)"),
            ("$.overall_diff_mean", overall_diff_mean, f"{real_target} 未分层总体均值差 (B-A)"),
            ("$.stratified_diff_p50", stratified_diff_p50, f"{real_target} 按 {eff_strata_col} 分层加权 P50 差值 (B-A)"),
            ("$.stratified_diff_mean", stratified_diff_mean, f"{real_target} 按 {eff_strata_col} 分层加权均值差 (B-A)"),
        ):
            if cval is not None and len(claims) < MAX_STAT_CLAIMS:
                claims[cpath] = _make_claim(
                    path=cpath,
                    value=cval,
                    unit=diff_u,
                    label=clbl,
                    digest=digest,
                    sample_size=strat_sample_size,
                    coverage_status=cov_status,
                )
        for st_item in strata_summary[:4]:
            if len(claims) >= MAX_STAT_CLAIMS:
                break
            sk = st_item["stratum"]
            claims[f"$.strata.{sk}.diff_p50"] = _make_claim(
                path=f"$.strata.{sk}.diff_p50",
                value=st_item["diff_p50"],
                unit=diff_u,
                label=f"{eff_strata_col}={sk} 分层内 {real_target} P50 差值 (B-A)",
                digest=digest,
                sample_size=st_item["n_a"] + st_item["n_b"],
                coverage_status=cov_status,
            )
    if companion_l1_simpson is not None and len(claims) < MAX_STAT_CLAIMS:
        _c_tgt = companion_l1_simpson["target_metric"]
        _c_st = companion_l1_simpson["strata_col"]
        if companion_l1_simpson.get("stratified_diff_p50") is not None:
            claims["$.companion_l1_simpson.stratified_diff_p50"] = _make_claim(
                path="$.companion_l1_simpson.stratified_diff_p50",
                value=companion_l1_simpson["stratified_diff_p50"],
                unit="dB",
                label=f"伴随 L1 {_c_tgt} 按 {_c_st} 分层加权 P50 差值 (B-A)",
                digest=digest,
                sample_size=int(companion_l1_simpson.get("n_total") or n_total),
                coverage_status=cov_status,
            )

    highlights = (
        f"audit_confounders({view}): 核查 {len(confounders_checked)} 个协变量，"
        f"失衡={imbalanced_confounders or '无'}"
    )
    if real_target:
        if primary_simpson_reversal:
            highlights += (
                f"；{real_target} 总体ΔP50={overall_diff_p50} vs 分层({eff_strata_col})ΔP50={stratified_diff_p50}，"
                f"主目标辛普森反转=True"
            )
        elif companion_l1_simpson_reversal and companion_l1_simpson is not None:
            highlights += (
                f"；{real_target} 总体ΔP50={overall_diff_p50} vs 分层({eff_strata_col})ΔP50={stratified_diff_p50}，"
                f"主目标未反转（伴随 L1 {companion_l1_simpson['target_metric']} 按 {companion_l1_simpson['strata_col']} 分层检出辛普森反转=True）"
            )
        else:
            highlights += (
                f"；{real_target} 总体ΔP50={overall_diff_p50} vs 分层({eff_strata_col})ΔP50={stratified_diff_p50}，"
                f"辛普森反转=False"
            )
    elif companion_l1_simpson_reversal and companion_l1_simpson is not None:
        highlights += (
            f"；伴随 L1 {companion_l1_simpson['target_metric']} 按 {companion_l1_simpson['strata_col']} 分层检出辛普森反转=True"
        )

    return rt.register_artifact(
        tool_name="stat_tool",
        op="audit_confounders",
        evidence_type=EvidenceType.CONFOUNDER_CHECK,
        grain=DrillLevel.CELL,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="audit_confounders",
            dataset_ids=dataset_ids,
            metrics=[real_target] if real_target else confounders_checked[:4],
            evidence_type=EvidenceType.CONFOUNDER_CHECK,
            drill_level=DrillLevel.CELL,
            scope=scope,
        ),
        row_count=n_total,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=confounder_details[:12],
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )



# ---------------------------------------------------------------------------
# 7. Op 5: array_channel_stats
# ---------------------------------------------------------------------------


def _is_array_sentinel(v: float, *, extra_sentinels: set[float], is_dbm: bool) -> bool:
    if not math.isfinite(v):
        return True
    if v <= -30000.0 or v >= 30000.0 or v == 65535.0:
        return True
    if extra_sentinels and v in extra_sentinels:
        return True
    if is_dbm and not (LINEAR_POWER_MIN_DBM <= v <= LINEAR_POWER_MAX_DBM):
        return True
    return False


def _summarize_channel_buckets(
    buckets: dict[int, list[float]],
    *,
    is_dbm: bool,
    outlier_z_threshold: float,
) -> dict[str, Any]:
    channel_stats: list[dict[str, Any]] = []
    for idx in sorted(buckets.keys()):
        vals = buckets[idx]
        if not vals:
            continue
        sv = sorted(vals)
        p50 = quantile_linear(sv, 0.50)
        mean_v = rf_linear_power_mean(vals) if is_dbm else (sum(vals) / len(vals))
        channel_stats.append(
            {
                "index": idx,
                "count": len(vals),
                "rf_dbm_mean": _round_opt(mean_v, 4) if is_dbm else None,
                "mean": _round_opt(mean_v, 4),
                "p50": round(p50, 4),
                "min": round(sv[0], 4),
                "max": round(sv[-1], 4),
            }
        )

    if not channel_stats:
        return {
            "active_channel_count": 0,
            "global_median": None,
            "global_spread_db": None,
            "min_channel": None,
            "max_channel": None,
            "outlier_indices": [],
            "channel_stats": [],
        }

    p50_list = [c["p50"] for c in channel_stats]
    global_median = quantile_linear(sorted(p50_list), 0.50)
    abs_devs = sorted(abs(x - global_median) for x in p50_list)
    mad = quantile_linear(abs_devs, 0.50)
    robust_sigma = 1.4826 * mad
    mean_p50 = sum(p50_list) / len(p50_list)
    std_p50 = math.sqrt(sum((x - mean_p50) ** 2 for x in p50_list) / len(p50_list))

    # 稳健尺度：正常有波动时用 1.4826*MAD；若多数基线通道完全一致导致 MAD=0，退化到 min(std, 1.0)
    if robust_sigma > 1e-6:
        scale = robust_sigma
    elif std_p50 > 1e-6:
        scale = min(std_p50, 1.0) if is_dbm else std_p50
    else:
        scale = 0.0

    min_dev_floor = 1.5 if is_dbm else 1e-6
    outliers: list[dict[str, Any]] = []
    for c in channel_stats:
        dev = c["p50"] - global_median
        c["deviation_db"] = round(dev, 4)
        z = (dev / scale) if scale > 1e-12 else 0.0
        c["z_score"] = round(z, 4)
        if scale > 1e-12 and abs(z) >= outlier_z_threshold and abs(dev) >= min_dev_floor:
            outliers.append(
                {
                    "index": c["index"],
                    "p50": c["p50"],
                    "rf_dbm_mean": c["rf_dbm_mean"],
                    "mean": c["mean"],
                    "count": c["count"],
                    "deviation_db": c["deviation_db"],
                    "z_score": c["z_score"],
                    "direction": "low" if dev < 0 else "high",
                }
            )

    outliers.sort(key=lambda d: abs(d["deviation_db"]), reverse=True)
    min_ch = min(channel_stats, key=lambda d: d["p50"])
    max_ch = max(channel_stats, key=lambda d: d["p50"])
    spread = round(max_ch["p50"] - min_ch["p50"], 4)

    return {
        "active_channel_count": len(channel_stats),
        "global_median": round(global_median, 4),
        "global_spread_db": spread,
        "min_channel": min_ch,
        "max_channel": max_ch,
        "outlier_indices": outliers,
        "channel_stats": channel_stats,
    }


def _exec_array_channel_stats(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    array_col_raw = str(params.get("array_col") or "").strip()
    if not array_col_raw:
        raise ValueError("array_channel_stats 缺少必填参数 array_col")

    where_raw = params.get("where_sql")
    clean_where = validate_where_fragment(str(where_raw), view="v_l1_srs_valid") if where_raw else "TRUE"
    group_by_raw = params.get("group_by")
    trim_col_explicit = "trim_col" in params and params["trim_col"] is not None
    trim_col_raw = params.get("trim_col", "rxAntNum")
    explicit_dbm = params.get("is_dbm")
    if explicit_dbm is not None:
        is_dbm = bool(explicit_dbm)
    else:
        alow = array_col_raw.lower()
        is_dbm = is_linear_power_field(array_col_raw) or any(
            tok in alow for tok in ("rsrp", "ni", "sinr", "pwr", "power", "rssi")
        )
    outlier_z = float(params.get("outlier_z_threshold", 2.5))

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    extra_sent = _get_sentinels_set(rt, array_col_raw, "v_l1_srs_valid")
    unit = _get_field_unit_safe(rt, array_col_raw, "v_l1_srs_valid") or ("dBm" if is_dbm else "")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    rows_scanned = 0
    max_effective_len = 0
    source_used = "v_l1_srs_arrays"
    real_trim_col: str | None = None
    real_group_col: str | None = None
    all_buckets: dict[int, list[float]] = collections.defaultdict(list)
    grouped_buckets: dict[str, dict[int, list[float]]] = collections.defaultdict(
        lambda: collections.defaultdict(list)
    )

    def _safe_arr_float(raw_el: Any) -> float | None:
        if raw_el is None or isinstance(raw_el, bool):
            return None
        try:
            fv = float(raw_el)
        except (TypeError, ValueError):
            return None
        return fv if math.isfinite(fv) else None

    def _safe_trim_int(raw_tv: Any) -> int | None:
        if raw_tv is None or isinstance(raw_tv, bool):
            return None
        try:
            iv = int(raw_tv)
        except (TypeError, ValueError):
            return None
        return iv if iv > 0 else None

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"

        has_l1 = _view_exists(con, "v_l1_srs_valid")
        has_arr = _view_exists(con, "v_l1_srs_arrays")
        l1_types = _describe_view_cols(con, "v_l1_srs_valid") if has_l1 else {}
        arr_types = _describe_view_cols(con, "v_l1_srs_arrays") if has_arr else {}

        scaled_meta = meta.get("scaled_columns") if isinstance(meta.get("scaled_columns"), dict) else {}
        arr_scaled_meta = meta.get("array_scaled_columns") if isinstance(meta.get("array_scaled_columns"), dict) else {}
        scaled_cols_low = {str(k).lower() for k in scaled_meta.keys()} | {str(k).lower() for k in arr_scaled_meta.keys()}

        real_arr_col = _resolve_col_name(array_col_raw, arr_types) if has_arr else None
        if group_by_raw:
            real_group_col = _resolve_col_name(str(group_by_raw), l1_types) or _resolve_col_name(
                str(group_by_raw), arr_types
            )
            if real_group_col is None and str(group_by_raw).lower() == "cell_id":
                real_group_col = _resolve_col_name("cell_key", l1_types)

        if trim_col_raw:
            t_in_arr = _resolve_col_name(str(trim_col_raw), arr_types) if has_arr else None
            t_in_l1 = _resolve_col_name(str(trim_col_raw), l1_types) if has_l1 else None
            real_trim_col = t_in_arr or t_in_l1
        else:
            t_in_arr = t_in_l1 = None

        if real_arr_col is not None:
            # 流式读取 v_l1_srs_arrays（严禁物化整张宽数组表；兼容 list_transform 已掩码/缩放的 NULL 与 DOUBLE 元素）
            aq = sql_ident(real_arr_col)
            view_already_scaled = real_arr_col.lower() in scaled_cols_low
            eff_extra_sent = set() if view_already_scaled else extra_sent
            if has_l1 and "record_id" in arr_types and "record_id" in l1_types:
                trim_expr = (
                    f"TRY_CAST(a.{sql_ident(t_in_arr)} AS INTEGER)"
                    if t_in_arr
                    else (f"TRY_CAST(m.{sql_ident(t_in_l1)} AS INTEGER)" if t_in_l1 else "NULL")
                )
                grp_expr = "NULL"
                if real_group_col:
                    grp_expr = (
                        f"CAST(m.{sql_ident(real_group_col)} AS VARCHAR)"
                        if real_group_col in l1_types
                        else f"CAST(a.{sql_ident(real_group_col)} AS VARCHAR)"
                    )
                join_cond = "m.record_id = a.record_id"
                if "dataset_id" in arr_types and "dataset_id" in l1_types:
                    join_cond += " AND m.dataset_id = a.dataset_id"
                # 将 where_sql 安全作用在 v_l1_srs_valid 子查询上，避免列别名冲突
                stream_sql = (
                    f"SELECT a.{aq}, {trim_expr}, {grp_expr} "
                    f"FROM (SELECT * FROM v_l1_srs_valid WHERE ({clean_where})) AS m "
                    f"JOIN v_l1_srs_arrays AS a ON {join_cond} "
                    f"WHERE a.{aq} IS NOT NULL"
                )
            else:
                trim_expr = f"TRY_CAST({sql_ident(t_in_arr)} AS INTEGER)" if t_in_arr else "NULL"
                grp_expr = (
                    f"CAST({sql_ident(real_group_col)} AS VARCHAR)"
                    if (real_group_col and real_group_col in arr_types)
                    else "NULL"
                )
                stream_sql = f"SELECT {aq}, {trim_expr}, {grp_expr} FROM v_l1_srs_arrays WHERE {aq} IS NOT NULL"

            is_ant_array = (
                real_arr_col.lower() in _ANTENNA_INDEXED_ARRAY_LOWER
                or "ant" in real_arr_col.lower()
                and not real_arr_col.lower().startswith("freq")
            )
            cur = con.execute(stream_sql)
            while True:
                batch = cur.fetchmany(1024)
                if not batch:
                    break
                for arr_val, trim_val, grp_val in batch:
                    if not isinstance(arr_val, (list, tuple)) or not arr_val:
                        continue
                    rows_scanned += 1
                    arr_len = len(arr_val)
                    eff_len = arr_len
                    tv_int = _safe_trim_int(trim_val)
                    if tv_int is not None and arr_len > tv_int:
                        # 天线数组或显式指定 trim_col 时严格按 rxAntNum 截断；
                        # freq* 子带数组若尾部全为合法非哨兵值且未显式强截断，则保留全部子带（兼顾 OM-08 与 OM-09）
                        if trim_col_explicit or is_ant_array:
                            eff_len = tv_int
                        else:
                            tail_sample = arr_val[tv_int : min(arr_len, tv_int + 16)]
                            has_tail_sentinel = False
                            for x in tail_sample:
                                fx = _safe_arr_float(x)
                                if fx is None or _is_array_sentinel(fx, extra_sentinels=eff_extra_sent, is_dbm=is_dbm):
                                    has_tail_sentinel = True
                                    break
                            if has_tail_sentinel:
                                eff_len = tv_int
                    if eff_len > max_effective_len:
                        max_effective_len = eff_len
                    g_key = str(grp_val) if grp_val is not None else "ALL"
                    for idx in range(eff_len):
                        fv = _safe_arr_float(arr_val[idx])
                        if fv is None:
                            continue
                        if _is_array_sentinel(fv, extra_sentinels=eff_extra_sent, is_dbm=is_dbm):
                            continue
                        all_buckets[idx].append(fv)
                        if real_group_col:
                            grouped_buckets[g_key][idx].append(fv)
        elif has_l1:
            # 兜底：若数组以扁平列 array_col[0..K] 存于 v_l1_srs_valid
            source_used = "v_l1_srs_valid_flat"
            flat_members: list[tuple[int, str]] = []
            target_low = array_col_raw.lower()
            for cname in l1_types:
                m = ARRAY_COL_RE.match(cname)
                if m and m.group(1).lower() == target_low:
                    flat_members.append((int(m.group(2)), cname))
            flat_members.sort(key=lambda kv: kv[0])
            if not flat_members:
                raise ValueError(
                    f"长数组列 {array_col_raw!r} 既不存在于 v_l1_srs_arrays，也无扁平展开列于 v_l1_srs_valid"
                )
            real_arr_col = array_col_raw
            view_already_scaled = target_low in scaled_cols_low or any(
                cn.lower() in scaled_cols_low for _, cn in flat_members
            )
            eff_extra_sent = set() if view_already_scaled else extra_sent
            trim_sel = f"TRY_CAST({sql_ident(t_in_l1)} AS INTEGER)" if t_in_l1 else "NULL"
            grp_sel = f"CAST({sql_ident(real_group_col)} AS VARCHAR)" if real_group_col else "NULL"
            cols_sql = ", ".join(f"TRY_CAST({sql_ident(cn)} AS DOUBLE)" for _, cn in flat_members)
            cur = con.execute(
                f"SELECT {trim_sel}, {grp_sel}, {cols_sql} FROM v_l1_srs_valid WHERE ({clean_where})"
            )
            while True:
                batch = cur.fetchmany(1024)
                if not batch:
                    break
                for row in batch:
                    rows_scanned += 1
                    trim_val, grp_val = row[0], row[1]
                    tv_int = _safe_trim_int(trim_val)
                    g_key = str(grp_val) if grp_val is not None else "ALL"
                    for pos, (arr_idx, _) in enumerate(flat_members):
                        if tv_int is not None and arr_idx >= tv_int and (
                            trim_col_explicit or target_low in _ANTENNA_INDEXED_ARRAY_LOWER
                        ):
                            continue
                        fv = _safe_arr_float(row[pos + 2])
                        if fv is None:
                            continue
                        if _is_array_sentinel(fv, extra_sentinels=eff_extra_sent, is_dbm=is_dbm):
                            continue
                        all_buckets[arr_idx].append(fv)
                        if real_group_col:
                            grouped_buckets[g_key][arr_idx].append(fv)
                        if arr_idx + 1 > max_effective_len:
                            max_effective_len = arr_idx + 1
        else:
            raise ValueError("当前会话未挂载可读 L1 SRS 数组或主表视图")

    global_res = _summarize_channel_buckets(all_buckets, is_dbm=is_dbm, outlier_z_threshold=outlier_z)
    by_group_res: dict[str, Any] = {}
    if real_group_col and grouped_buckets:
        for gk in sorted(grouped_buckets.keys())[:12]:
            by_group_res[gk] = _summarize_channel_buckets(
                grouped_buckets[gk], is_dbm=is_dbm, outlier_z_threshold=outlier_z
            )

    summary_dict: dict[str, Any] = {
        "op": "array_channel_stats",
        "array_col": real_arr_col or array_col_raw,
        "source": source_used,
        "where_sql": clean_where,
        "group_by": real_group_col,
        "trim_col": real_trim_col,
        "is_dbm": is_dbm,
        "unit": unit,
        "rows_scanned": rows_scanned,
        "max_effective_len": max_effective_len,
        "active_channel_count": global_res["active_channel_count"],
        "global_median": global_res["global_median"],
        "global_spread_db": global_res["global_spread_db"],
        "min_channel": global_res["min_channel"],
        "max_channel": global_res["max_channel"],
        "outlier_indices": global_res["outlier_indices"],
        "channel_stats": global_res["channel_stats"],
        "by_group": by_group_res,
        "rows": global_res["channel_stats"],
    }

    diff_u = "dB" if unit.lower() == "dbm" else unit
    claims["$.active_channel_count"] = _make_claim(
        path="$.active_channel_count",
        value=global_res["active_channel_count"],
        unit="个",
        label=f"{summary_dict['array_col']} 有效通道/子带数",
        digest=digest,
        sample_size=rows_scanned,
        coverage_status=cov_status,
    )
    if global_res["global_median"] is not None:
        claims["$.global_median"] = _make_claim(
            path="$.global_median",
            value=global_res["global_median"],
            unit=unit,
            label=f"{summary_dict['array_col']} 全通道中位数基线",
            digest=digest,
            sample_size=rows_scanned,
            coverage_status=cov_status,
        )
    if global_res["global_spread_db"] is not None:
        claims["$.global_spread_db"] = _make_claim(
            path="$.global_spread_db",
            value=global_res["global_spread_db"],
            unit=diff_u,
            label=f"{summary_dict['array_col']} 通道间极差 (Max-Min)",
            digest=digest,
            sample_size=rows_scanned,
            coverage_status=cov_status,
        )
    claims["$.outlier_count"] = _make_claim(
        path="$.outlier_count",
        value=len(global_res["outlier_indices"]),
        unit="个",
        label=f"{summary_dict['array_col']} 离群异常通道数",
        digest=digest,
        sample_size=rows_scanned,
        coverage_status=cov_status,
    )
    if global_res["min_channel"]:
        mc = global_res["min_channel"]
        claims["$.min_channel.p50"] = _make_claim(
            path="$.min_channel.p50",
            value=mc["p50"],
            unit=unit,
            label=f"{summary_dict['array_col']}[{mc['index']}] 最弱通道 P50",
            digest=digest,
            sample_size=mc["count"],
            coverage_status=cov_status,
        )
    if global_res["max_channel"]:
        xc = global_res["max_channel"]
        claims["$.max_channel.p50"] = _make_claim(
            path="$.max_channel.p50",
            value=xc["p50"],
            unit=unit,
            label=f"{summary_dict['array_col']}[{xc['index']}] 最强通道 P50",
            digest=digest,
            sample_size=xc["count"],
            coverage_status=cov_status,
        )

    for oi in global_res["outlier_indices"][:6]:
        if len(claims) + 2 > MAX_STAT_CLAIMS:
            break
        idx_i = oi["index"]
        claims[f"$.outliers[{idx_i}].p50"] = _make_claim(
            path=f"$.outliers[{idx_i}].p50",
            value=oi["p50"],
            unit=unit,
            label=f"离群通道 {summary_dict['array_col']}[{idx_i}] P50",
            digest=digest,
            sample_size=oi["count"],
            coverage_status=cov_status,
        )
        claims[f"$.outliers[{idx_i}].deviation_db"] = _make_claim(
            path=f"$.outliers[{idx_i}].deviation_db",
            value=oi["deviation_db"],
            unit=diff_u,
            label=f"离群通道 {summary_dict['array_col']}[{idx_i}] 相对阵列中位数偏离量",
            digest=digest,
            sample_size=oi["count"],
            coverage_status=cov_status,
        )

    if global_res["outlier_indices"]:
        out_str = ", ".join(
            f"[{o['index']}](P50={o['p50']}, Δ={o['deviation_db']:+.2f}{diff_u})"
            for o in global_res["outlier_indices"][:5]
        )
        highlights = (
            f"array_channel_stats({summary_dict['array_col']}, 有效通道={global_res['active_channel_count']}, "
            f"扫描={rows_scanned}行, 基线={global_res['global_median']}{unit}, 极差={global_res['global_spread_db']}{diff_u}): "
            f"检出离群通道 {out_str}"
        )
    else:
        highlights = (
            f"array_channel_stats({summary_dict['array_col']}, 有效通道={global_res['active_channel_count']}, "
            f"扫描={rows_scanned}行, 基线={global_res['global_median']}{unit}, 极差={global_res['global_spread_db']}{diff_u}): "
            "未检出显著离群异常通道"
        )

    return rt.register_artifact(
        tool_name="stat_tool",
        op="array_channel_stats",
        evidence_type=EvidenceType.STATS_SUMMARY,
        grain=DrillLevel.RECORD,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="array_channel_stats",
            dataset_ids=dataset_ids,
            metrics=[summary_dict["array_col"]],
            evidence_type=EvidenceType.STATS_SUMMARY,
            drill_level=DrillLevel.RECORD,
            scope=scope,
        ),
        row_count=rows_scanned,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=global_res["channel_stats"][:20],
        units={summary_dict["array_col"]: unit},
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )



compare_groups = _exec_compare_groups

__all__ = [
    "compare_groups",
    "_exec_compare_groups",
    "_audit_single_confounder",
    "_exec_audit_confounders",
    "_is_array_sentinel",
    "_summarize_channel_buckets",
    "_exec_array_channel_stats",
]
