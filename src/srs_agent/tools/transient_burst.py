"""D3 / OPT-16 辅助模块：O(N) 鲁棒瞬态脉冲簇检测（`TRANSIENT_BURST`）与宏观驻留切换适配器。

将 `TRANSIENT_BURST` 脉冲扫描、断言注册与宏切换格式适配抽离至独立模块，
保持 `anchor_detector.py` 严格满足 <= 2,500 行单文件红线。
"""

from __future__ import annotations

import datetime as dt
import math
import re
from collections.abc import Sequence
from typing import Any, Literal

import duckdb

from ..agent.crnti_topology import detect_macro_crnti_handoffs
from ..data.header_norm import sql_ident
from ..knowledge.catalog import sql_col_ref
from ..reporting.chart_provenance import downsample_xy_with_provenance, normalize_series_provenance
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ClaimableMetric,
    DrillLevel,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .causal_probes import _clean_display_unit, _resolve_scs_khz_for_probe
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint
from .stat_tools import _make_claim, _resolve_col_name, build_drilldown_candidate, quantile_linear


def _fmt_ms_hms(ts_ms: float) -> str:
    d = dt.datetime.fromtimestamp(float(ts_ms) / 1000.0, tz=dt.timezone.utc)
    ms_part = int(round(float(ts_ms) % 1000.0)) % 1000
    return f"{d.strftime('%H:%M:%S')}.{ms_part:03d}"


def _fmt_sec_hms(ts_ms: float) -> str:
    d = dt.datetime.fromtimestamp(float(ts_ms) / 1000.0, tz=dt.timezone.utc)
    return d.strftime("%H:%M:%S")


def adapt_macro_handoffs_for_anchor(
    ts_l: Sequence[float],
    wall_l: Sequence[str],
    radio_l: Sequence[str],
    crnti_l: Sequence[int | None],
    y_l: Sequence[float],
    *,
    cell_l: Sequence[str] | None = None,
    is_dbm: bool = False,
    overlap_tol_ms: int = 300,
) -> list[dict[str, Any]]:
    """调用 `crnti_topology.detect_macro_crnti_handoffs` 并适配为 `anchor_detector` 兼容事件格式。"""
    n = min(len(ts_l), len(wall_l), len(radio_l), len(crnti_l), len(y_l))
    if n < 2:
        return []

    rows: list[dict[str, Any]] = []
    first_idx_by_crnti: dict[str, int] = {}
    for i in range(n):
        uid = crnti_l[i]
        if uid is None:
            continue
        ck = str(cell_l[i]) if (cell_l is not None and i < len(cell_l) and cell_l[i]) else ""
        rows.append(
            {
                "ts_epoch_ms": float(ts_l[i]),
                "crnti": int(uid),
                "wall_time_hms": str(wall_l[i] or "").strip(),
                "cell_key": ck,
                "metric_val": float(y_l[i]),
            }
        )
        u_key = str(int(uid))
        if u_key not in first_idx_by_crnti:
            first_idx_by_crnti[u_key] = i

    macro = detect_macro_crnti_handoffs(
        rows,
        overlap_tol_ms=overlap_tol_ms,
        ts_key="ts_epoch_ms",
        crnti_key="crnti",
        wall_key="wall_time_hms",
        cell_key="cell_key",
        value_key="metric_val",
        is_dbm=is_dbm,
    )

    events: list[dict[str, Any]] = []
    for ho in macro:
        to_c = ho["to_crnti"]
        ho_ts = float(ho["handoff_ts_ms"])
        ho_idx = first_idx_by_crnti.get(str(to_c))
        if ho_idx is None:
            ho_idx = min(range(n), key=lambda k: abs(float(ts_l[k]) - ho_ts))
        vb = ho.get("val_before")
        va = ho.get("val_after")
        dv = ho.get("delta")
        ho_wall = str(ho.get("handoff_wall") or "").strip() or (
            wall_l[ho_idx] if ho_idx < len(wall_l) and wall_l[ho_idx] else _fmt_sec_hms(ho_ts)
        )
        events.append(
            {
                "idx": int(ho_idx),
                "from_crnti": ho["from_crnti"],
                "to_crnti": to_c,
                "ts_epoch_ms": ho_ts,
                "handoff_ts_ms": ho_ts,
                "wall_time_hms": ho_wall,
                "handoff_wall": ho_wall,
                "sfn_slot": radio_l[ho_idx] if (ho_idx < len(radio_l) and radio_l[ho_idx]) else None,
                "from_cell": ho.get("from_cell"),
                "to_cell": ho.get("to_cell"),
                "val_before": vb,
                "val_after": va,
                "delta": dv,
                "val_before_handoff": round(float(vb), 4) if vb is not None else 0.0,
                "val_after_handoff": round(float(va), 4) if va is not None else 0.0,
                "jump_delta": round(float(dv), 4) if dv is not None else 0.0,
            }
        )
    return events


def detect_transient_burst(
    ts_list: Sequence[float],
    wall_list: Sequence[str],
    y_list: Sequence[float],
    *,
    deadband: float,
    relative_deadband: bool = False,
    ts_is_epoch_ms: bool = True,
) -> dict[str, Any] | None:
    """D3 O(N) 鲁棒瞬态脉冲/毛刺簇扫描。

    以全窗中位数 `P50` 为基线，检测偏离 `|y - P50| >= changepoint_deadband` 的超死区样本点：
    - 存在 `>= 1` 个超死区脉冲点时返回 `TRANSIENT_BURST` 结构化摘要；
    - 超死区脉冲点数严格为 `0` 时返回 `None`（确认真平稳 `NO_SIGNIFICANT_MUTATION`）。
    """
    n = min(len(ts_list), len(y_list))
    if n < 3:
        return None

    clean_ys: list[float] = []
    valid_idxs: list[int] = []
    for i in range(n):
        yv = y_list[i]
        if yv is None or isinstance(yv, bool):
            continue
        fy = float(yv)
        if math.isfinite(fy):
            clean_ys.append(fy)
            valid_idxs.append(i)
    if len(clean_ys) < 3:
        return None

    baseline_p50 = float(quantile_linear(sorted(clean_ys), 0.5))
    if deadband > 0.0:
        eff_thr = float(deadband) * max(abs(baseline_p50), 1e-9) if relative_deadband else float(deadband)
    else:
        eff_thr = 1e-6

    burst_idxs = [
        idx_orig
        for idx_orig, fy in zip(valid_idxs, clean_ys)
        if abs(fy - baseline_p50) >= eff_thr
    ]
    if not burst_idxs:
        return None

    peak_idx = max(burst_idxs, key=lambda i: (abs(float(y_list[i]) - baseline_p50), float(y_list[i])))
    burst_peak = float(y_list[peak_idx])
    burst_peak_delta = burst_peak - baseline_p50

    is_short_win = bool(
        ts_is_epoch_ms and n >= 2 and (max(float(ts_list[i]) for i in valid_idxs) - min(float(ts_list[i]) for i in valid_idxs)) < 5000.0
    )

    burst_wall_times: list[str] = []
    burst_hms_list: list[str] = []
    burst_unique_vals: list[float] = []
    seen_wt: set[str] = set()
    seen_hms: set[str] = set()
    seen_val: set[float] = set()

    for bi in burst_idxs:
        w_raw = str(wall_list[bi] or "").strip() if bi < len(wall_list) else ""
        if ts_is_epoch_ms:
            ts_b = float(ts_list[bi])
            hms_s = w_raw.split(".")[0] if w_raw else _fmt_sec_hms(ts_b)
            wt_disp = _fmt_ms_hms(ts_b) if is_short_win else (w_raw or _fmt_sec_hms(ts_b))
        else:
            hms_s = w_raw
            wt_disp = w_raw or f"#{bi}"

        if wt_disp and wt_disp not in seen_wt:
            seen_wt.add(wt_disp)
            burst_wall_times.append(wt_disp)
        if hms_s and hms_s not in seen_hms:
            seen_hms.add(hms_s)
            burst_hms_list.append(hms_s)

        rv = round(float(y_list[bi]), 4)
        if rv not in seen_val:
            seen_val.add(rv)
            burst_unique_vals.append(rv)

    peak_ts = float(ts_list[peak_idx])
    peak_w_raw = str(wall_list[peak_idx] or "").strip() if peak_idx < len(wall_list) else ""
    peak_wall = (
        _fmt_ms_hms(peak_ts)
        if (ts_is_epoch_ms and is_short_win)
        else (peak_w_raw or (_fmt_sec_hms(peak_ts) if ts_is_epoch_ms else f"#{peak_idx}"))
    )

    return {
        "detected": True,
        "baseline_p50": round(baseline_p50, 4),
        "burst_peak": round(burst_peak, 4),
        "burst_peak_delta": round(burst_peak_delta, 4),
        "burst_peak_ts_ms": peak_ts,
        "burst_peak_wall": peak_wall,
        "burst_count": len(burst_idxs),
        "burst_ratio": round(len(burst_idxs) / max(len(clean_ys), 1), 4),
        "burst_wall_times": burst_wall_times[:8],
        "burst_wall_hms_list": burst_hms_list[:8],
        "burst_unique_values": sorted(burst_unique_vals)[:8],
        "deadband": round(eff_thr, 4),
    }


def build_transient_burst_claims_and_highlight(
    *,
    metric: str,
    zh_name: str,
    unit: str,
    diff_unit: str,
    span_lbl: str,
    n_tot: int,
    digest: str,
    cov_status: Literal["complete", "partial", "assumed_complete", "unknown"],
    burst_res: dict[str, Any],
    single_ue_stitch: bool = False,
    stitched_crnti_cnt: int = 0,
    handoff_cnt: int = 0,
) -> tuple[dict[str, ClaimableMetric], str]:
    """为 `TRANSIENT_BURST` 体制构造正式 `ClaimableMetric`（baseline_p50 / burst_peak / burst_count / burst_wall_times）与高亮摘要。"""
    p50 = float(burst_res["baseline_p50"])
    peak = float(burst_res["burst_peak"])
    peak_delta = float(burst_res["burst_peak_delta"])
    b_cnt = int(burst_res["burst_count"])
    b_walls = list(burst_res.get("burst_wall_times") or [])
    b_walls_str = ", ".join(b_walls[:6]) if b_walls else "N/A"
    thr = float(burst_res.get("deadband") or 0.0)
    peak_wall = str(burst_res.get("burst_peak_wall") or (b_walls[0] if b_walls else "N/A"))

    claims: dict[str, ClaimableMetric] = {
        f"anchor.{metric}.baseline_p50": _make_claim(
            path=f"anchor.{metric}.baseline_p50",
            value=round(p50, 4),
            unit=unit,
            label=f"{zh_name} 瞬态扫描全窗基线中位数 P50 ({span_lbl})",
            digest=digest,
            sample_size=n_tot,
            coverage_status=cov_status,
        ),
        f"anchor.{metric}.burst_peak": _make_claim(
            path=f"anchor.{metric}.burst_peak",
            value=round(peak, 4),
            unit=unit,
            label=f"{zh_name} 瞬态脉冲峰值 ({peak_wall})",
            digest=digest,
            sample_size=b_cnt,
            coverage_status=cov_status,
        ),
        f"anchor.{metric}.burst_delta": _make_claim(
            path=f"anchor.{metric}.burst_delta",
            value=round(peak_delta, 4),
            unit=diff_unit,
            label=f"{zh_name} 瞬态脉冲最大偏离幅度 (峰值 - P50)",
            digest=digest,
            sample_size=b_cnt,
            coverage_status=cov_status,
        ),
        f"anchor.{metric}.burst_count": _make_claim(
            path=f"anchor.{metric}.burst_count",
            value=b_cnt,
            unit="次",
            label=f"{zh_name} 超死区瞬态脉冲样本点数 (|y - P50| >= {thr:.2f}{diff_unit})",
            digest=digest,
            sample_size=n_tot,
            coverage_status=cov_status,
        ),
        f"anchor.{metric}.burst_wall_times": _make_claim(
            path=f"anchor.{metric}.burst_wall_times",
            value=b_walls_str,
            unit="",
            label=f"{zh_name} 瞬态脉冲出现时刻",
            digest=digest,
            sample_size=b_cnt,
            coverage_status=cov_status,
        ),
    }

    uniq_vals = list(burst_res.get("burst_unique_values") or [])
    val_desc = "/".join(f"{v:g}{unit}" for v in uniq_vals[:4]) if uniq_vals else f"{peak:.2f}{unit}"
    hl = (
        f"检测到瞬态脉冲/毛刺簇（TRANSIENT_BURST，非持久阶跃）："
        f"{zh_name}({metric}) 在 {span_lbl} 内基线中位数 P50={p50:.2f}{unit}，"
        f"检出 {b_cnt} 个超死区瞬态脉冲点（观测值 {val_desc}，峰值={peak:.2f}{unit}，"
        f"偏离={peak_delta:+.2f}{diff_unit}，时刻 {b_walls_str}）。"
    )
    if single_ue_stitch:
        hl = f"{hl} 单终端接力模式已串联 {stitched_crnti_cnt} 个 CRNTI（共 {handoff_cnt} 次切换）。"
    return claims, hl


def _emit_periodic_mutation_chart(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    metric_name: str,
    unit: str,
    dominant_dim: str,
    dominant_dim_label: str,
    pairing_level: str,
    series_entries: Sequence[tuple[Any, ...]],
    sfn_range: tuple[int, int] | None,
    ms_range: tuple[str, str] | None,
    paired_count: int,
    total_pairs: int,
    persistence_ratio: float,
    digest: str,
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms",
    scs_khz: int | None = None,
    file_map: dict[int, str] | None = None,
) -> ToolArtifact | None:
    """产出周期性帧内/时隙内结构性突变的多系列散点图（含点级 csv_times/pointers/file_map 溯源，不画伪造单变点 t0 竖线）。"""
    max_pts_per_series = 1000
    series_specs: list[ChartSeriesSpec] = []
    all_xs: list[float] = []
    total_pts = 0

    for entry in series_entries:
        sid = str(entry[0])
        sname = str(entry[1])
        xs_raw = entry[2]
        ys_raw = entry[3]
        ct_raw = entry[4] if len(entry) >= 5 else None
        ptr_raw = entry[5] if len(entry) >= 6 else None
        has_ct_in = ct_raw is not None and len(ct_raw) == len(xs_raw)
        has_ptr_in = ptr_raw is not None and len(ptr_raw) == len(xs_raw)

        xs_clean: list[float] = []
        ys_clean: list[float] = []
        ct_clean: list[Any] = []
        ptr_clean: list[Any] = []
        for idx_pt, (xv, yv) in enumerate(zip(xs_raw, ys_raw)):
            if isinstance(xv, bool) or isinstance(yv, bool):
                continue
            try:
                fx = float(xv)
                fy = float(yv)
            except (TypeError, ValueError):
                continue
            if not (math.isfinite(fx) and math.isfinite(fy)):
                continue
            xs_clean.append(fx)
            ys_clean.append(round(fy, 4))
            if has_ct_in:
                ct_clean.append(ct_raw[idx_pt])
            if has_ptr_in:
                ptr_clean.append(ptr_raw[idx_pt])
        if not xs_clean:
            continue
        xs_ds, ys_ds, ct_ds, ptr_ds = downsample_xy_with_provenance(
            xs_clean,
            ys_clean,
            ct_clean if has_ct_in else None,
            ptr_clean if has_ptr_in else None,
            max_points=max_pts_per_series,
        )
        pts = [[float(x), round(float(y), 4)] for x, y in zip(xs_ds, ys_ds)]
        out_ct, out_ptr = normalize_series_provenance(
            len(pts), ct_ds if has_ct_in else None, ptr_ds if has_ptr_in else None
        )
        all_xs.extend(p[0] for p in pts)
        total_pts += len(pts)
        series_specs.append(
            ChartSeriesSpec(
                series_id=sid,
                name=sname,
                channel_role="normal",
                data=pts,
                csv_times=out_ct,
                pointers=out_ptr,
            )
        )

    if len(series_specs) < 2 or not all_xs:
        return None

    is_short_win = x_unit == "epoch_ms" and (max(all_xs) - min(all_xs)) < 5000.0
    x_axis_name = "时间 (HH:MM:SS.mmm)" if is_short_win else ("时间 (HH:MM:SS)" if x_unit == "epoch_ms" else "空口帧-时隙 (SFN / Slot)")
    zh = rt.catalog.get_semantic_card(metric_name, "l1_srs").get("zh_name") or metric_name
    clean_unit = _clean_display_unit(unit)
    eff_y_name = f"{zh} ({clean_unit})" if clean_unit else zh
    pairing_zh = "时隙内" if pairing_level == "intra_slot" else "帧内"
    sub_parts = [f"周期性{pairing_zh}结构性突变 · 主维度 {dominant_dim_label}"]
    if ms_range:
        sub_parts.append(f"{ms_range[0]}~{ms_range[1]}")
    if sfn_range:
        sub_parts.append(f"SFN {sfn_range[0]}~{sfn_range[1]}")
    sub_parts.append(f"持续性 {paired_count}/{total_pairs} ({persistence_ratio * 100.0:.1f}%)")
    subtitle = " · ".join(sub_parts)

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    eff_scs = _resolve_scs_khz_for_probe(rt, dataset_ids=dataset_ids, explicit_scs=scs_khz)
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=f"{zh} ({metric_name}) 周期性{pairing_zh}突变分层时序图（按 {dominant_dim} 着色）",
        subtitle=subtitle,
        x_axis_name=x_axis_name,
        y_axes=[{"name": eff_y_name}],
        series=series_specs,
        mark_lines=[],
        dataset_labels=labels,
        drill_level=DrillLevel.RESOURCE,
        coverage_status="complete",
        x_unit=x_unit,
        scs_khz=eff_scs,
        file_map=dict(file_map or {}),
    )
    qfp = compute_query_fingerprint(
        {
            "tool": "render_chart",
            "op": "anchor_periodic_mutation_chart",
            "ds": sorted(dataset_ids),
            "metric": metric_name,
            "dim": dominant_dim,
            "digest": digest,
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached
    return rt.register_artifact(
        tool_name="render_chart",
        op="anchor_periodic_mutation",
        evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
        grain=DrillLevel.RESOURCE,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op="anchor_periodic_mutation",
            dataset_ids=dataset_ids,
            metrics=[metric_name],
            evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
            drill_level=DrillLevel.RESOURCE,
            scope=scope,
        ),
        row_count=total_pts,
        brief_highlights=f"已生成 {spec.title}（{len(series_specs)} 条分层曲线，共 {total_pts} 点，持续性 {persistence_ratio * 100.0:.1f}%）",
        summary_dict={
            "chart_mode": "anchor_periodic_mutation",
            "metric": metric_name,
            "dominant_dim": dominant_dim,
            "pairing_level": pairing_level,
            "series_count": len(series_specs),
            "title": spec.title,
        },
        chart_spec=spec,
        latency_ms=1.0,
    )


_ANCHOR_SUBDIM_CANDIDATES: tuple[str, ...] = (
    "bwpId",
    "ktcIdx",
    "ueSymPos",
    "symIdx",
    "freqUserRbStart",
    "resourceId",
)


def _scan_anchor_subdim_skew(
    rt: ToolRuntime,
    con: duckdb.DuckDBPyConnection,
    *,
    view: str,
    col_types: dict[str, str],
    metric_col: str,
    ts_col: str,
    t0_ms: float,
    clean_where: str,
    is_dbm: bool,
    unit: str,
    diff_unit: str,
    source_type: str,
    deadband: float,
    max_items: int = 2,
) -> list[dict[str, Any]]:
    """轻量扫描异常窗内按 bwpId/ktcIdx/ueSymPos/freqUserRbStart/resourceId 的分桶偏斜，生成待 SQL 追查线索。"""
    out: list[dict[str, Any]] = []
    mq = sql_ident(metric_col)
    tsq = sql_ident(ts_col)
    pol = rt.catalog.get_metric_polarity_and_deadband(metric_col, source_type=source_type, mode="changepoint")
    better_dir = str(pol.get("better_direction") or "")
    min_spread = max(float(deadband or 0.0), 3.0 if (is_dbm or unit.lower() in ("db", "dbm")) else 0.0)
    if min_spread <= 0.0:
        min_spread = 1e-6

    agg_expr = (
        f"rf_dbm_mean(TRY_CAST({mq} AS DOUBLE))"
        if is_dbm
        else f"AVG(TRY_CAST({mq} AS DOUBLE))"
    )
    seen_sym = False
    for cand in _ANCHOR_SUBDIM_CANDIDATES:
        if len(out) >= max_items:
            break
        if cand == "symIdx" and seen_sym:
            continue
        real_dim = _resolve_col_name(cand, col_types)
        if not real_dim or real_dim.lower() == metric_col.lower():
            continue
        if cand in ("ueSymPos", "symIdx"):
            seen_sym = True
        dq = sql_ident(real_dim)
        try:
            qrows = con.execute(
                f"""
                SELECT CAST({dq} AS VARCHAR) AS k, COUNT(*) AS n, {agg_expr} AS v
                FROM {view}
                WHERE ({clean_where}) AND TRY_CAST({tsq} AS DOUBLE) >= {float(t0_ms)}
                  AND {dq} IS NOT NULL AND {mq} IS NOT NULL
                GROUP BY 1
                HAVING COUNT(*) >= 3
                ORDER BY 2 DESC
                LIMIT 12
                """
            ).fetchall()
        except Exception:
            continue
        buckets = [
            (str(k).strip(), int(n), float(v))
            for k, n, v in qrows
            if k is not None and v is not None and math.isfinite(float(v))
        ]
        if len(buckets) < 2:
            continue
        vals = [b[2] for b in buckets]
        spread = max(vals) - min(vals)
        if spread < min_spread:
            continue
        if better_dir == "LOWER_IS_BETTER":
            worst = max(buckets, key=lambda b: b[2])
            best = min(buckets, key=lambda b: b[2])
        else:
            worst = min(buckets, key=lambda b: b[2])
            best = max(buckets, key=lambda b: b[2])
        wk_raw = worst[0]
        where_lit = wk_raw if re.fullmatch(r"-?\d+(?:\.\d+)?", wk_raw) else ("'" + wk_raw.replace("'", "''") + "'")
        d_ref = sql_col_ref(real_dim)
        m_ref = sql_col_ref(metric_col)
        out.append(
            build_drilldown_candidate(
                kind="sub_entity_skew",
                view=view,
                dimension=real_dim,
                metric=metric_col,
                suggested_where=f"{d_ref} = {where_lit}",
                reason=(
                    f"异常窗内按 {real_dim} 显著偏斜：{real_dim}={wk_raw} 均值={worst[2]:.2f}{unit} (n={worst[1]}) "
                    f"vs {best[0]}={best[2]:.2f}{unit} (跨度={spread:.2f}{diff_unit})，"
                    f"建议用 run_sql 按 {real_dim} 分组核查局部异常"
                ),
                resource_id=int(wk_raw) if (real_dim.lower() == "resourceid" and re.fullmatch(r"-?\d+", wk_raw)) else None,
                suggested_sql_hint=f"SELECT {d_ref}, COUNT(*), AVG({m_ref}) FROM {view} GROUP BY {d_ref}",
            )
        )
    return out
