"""v7.2 现象定锚与周期性帧内突变检测模块（从 causal_probes.py 解耦，OPT-13）。

导出：
- `exec_anchor_anomaly_window` (`op="anchor_anomaly_window"`): 三模变点定锚（单次阶跃 / 周期性帧内突变 / 全窗平稳）；
- `_scan_periodic_intra_frame_mutation`: 细粒度周期性帧内/时隙内结构性突变扫描器；
- `_emit_anchor_chart`, `_emit_periodic_mutation_chart`, `_metric_periodic_threshold`: 定锚与周期突变图表发射器。
"""

from __future__ import annotations

import datetime as dt
import math
import re
import time
from typing import Any, Literal, Sequence

import duckdb

from ..data.header_norm import sql_ident
from ..data.metrics import LINEAR_POWER_MAX_DBM, LINEAR_POWER_MIN_DBM
from ..knowledge.catalog import fmt_col_zh, sql_col_ref
from ..reporting.chart_provenance import (
    build_provenance_select_exprs,
    downsample_xy_with_provenance,
    extract_provenance_from_tuple,
    normalize_series_provenance,
)
from ..schemas import (
    CHART_TYPE_TO_EVIDENCE,
    ChartMarkLine,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ClaimableMetric,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .causal_probes import (
    _MAX_PROBE_CLAIMS,
    _build_probe_entity_whitelist,
    _clean_display_unit,
    _clean_wall_hms_candidate,
    _detect_optimal_changepoint_idx,
    _emit_multi_series_anchor_chart,
    _extrema_preserving_indices,
    _fast_cliffs_delta,
    _fmt_epoch_ms_hms,
    _format_t0_desc,
    _format_t0_markline_label,
    _pick_default_view_and_metric,
    _query_and_emit_bfgain_streams_chart,
    _query_and_emit_resource_metric_chart,
    _resolve_anchor_wall_hms,
    _resolve_compatible_where_for_view,
    _resolve_probe_file_map,
    _resolve_scs_khz_for_probe,
    _summarize_group,
    _utc_hms_from_epoch_ms,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint
from .stat_tools import (
    _check_audit_row_count,
    _describe_view_cols,
    _detect_is_dbm,
    _get_field_unit_safe,
    _get_sentinels_set,
    _make_claim,
    _open_session_duckdb_compat,
    _pack_child_chart_refs,
    _resolve_col_name,
    _view_exists,
    build_drilldown_candidate,
    build_drilldown_next_mining_leads,
    format_drilldown_highlights,
    quantile_linear,
    validate_where_fragment,
)
from .transient_burst import (
    _emit_periodic_mutation_chart,
    _scan_anchor_subdim_skew,
    adapt_macro_handoffs_for_anchor,
    build_transient_burst_claims_and_highlight,
    detect_transient_burst,
)


def _detect_crnti_handoff_events(
    ts_l: Sequence[float],
    wall_l: Sequence[str],
    radio_l: Sequence[str],
    crnti_l: Sequence[int | None],
    y_l: Sequence[float],
    *,
    cell_l: Sequence[str] | None = None,
    is_dbm: bool = False,
    window: int = 5,
    overlap_tol_ms: int = 300,
) -> list[dict[str, Any]]:
    """OPT-16 宏观驻留段跨 CRNTI 切换检测（委托 `detect_macro_crnti_handoffs` 防抖 300ms 先通后断交替）。"""
    _ = window  # kept for backward signature compatibility
    return adapt_macro_handoffs_for_anchor(
        ts_l, wall_l, radio_l, crnti_l, y_l, cell_l=cell_l, is_dbm=is_dbm, overlap_tol_ms=overlap_tol_ms
    )


def _emit_anchor_chart(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    metric_name: str,
    unit: str,
    xs_wall: list[str],
    ys: list[float],
    anchor: ContrastAnchor,
    digest: str,
    xs_ts_ms: list[float] | None = None,
    no_mutation: bool = False,
    delta_val: float | None = None,
    diff_unit: str = "",
    scs_khz: int | None = None,
    crnti_handoff_events: list[dict[str, Any]] | None = None,
    csv_times: Sequence[Any] | None = None,
    pointers: Sequence[Any] | None = None,
    file_map: dict[int, str] | None = None,
    transient_burst: dict[str, Any] | None = None,
) -> ToolArtifact | None:
    """产出带有 [W_ref | t0 | W_anom] 变点竖线与点级溯源的原生 ECharts 时序图（支持无突变与 TRANSIENT_BURST）。"""
    if (not xs_wall and not xs_ts_ms) or not ys:
        return None
    n = len(ys)
    max_pts = 1500
    idxs = _extrema_preserving_indices(ys, max_pts) if n > max_pts else list(range(n))

    zh = rt.catalog.get_semantic_card(metric_name).get("zh_name") or metric_name

    # ECharts scatter xAxis uses numeric type="value"; passing string wall-clock X causes all points to be dropped.
    use_numeric_ts = False
    parsed_ts: list[float] = []
    if xs_ts_ms is not None and len(xs_ts_ms) == n:
        try:
            for v in xs_ts_ms:
                if isinstance(v, bool):
                    raise TypeError("bool is not a numeric timestamp")
                fv = float(v)
                if not math.isfinite(fv):
                    raise ValueError("non-finite timestamp")
                parsed_ts.append(fv)
            use_numeric_ts = bool(parsed_ts)
        except (TypeError, ValueError):
            parsed_ts = []
            use_numeric_ts = False

    cp_ts = anchor.changepoint_ts_ms
    valid_cp_ts: float | None = (
        float(cp_ts)
        if (cp_ts is not None and not isinstance(cp_ts, bool) and math.isfinite(float(cp_ts)))
        else None
    )
    clean_cp_wall = _clean_wall_hms_candidate(anchor.changepoint_wall_hms)

    x_unit: Literal["slot", "epoch_ms"]
    is_short_win = False
    if use_numeric_ts:
        series_data: list[list[Any]] = [[float(parsed_ts[i]), round(ys[i], 4)] for i in idxs]
        x_unit = "epoch_ms"
        is_short_win = (max(parsed_ts) - min(parsed_ts)) < 5000.0
        t0_x_slot = valid_cp_ts if valid_cp_ts is not None else float(parsed_ts[n // 2])
        x_axis_name = "时间 (HH:MM:SS.mmm)" if is_short_win else "时间 (HH:MM:SS)"
    else:
        series_data = [[i, round(ys[i], 4)] for i in idxs]
        x_unit = "slot"
        t0_x_slot = float(xs_wall.index(clean_cp_wall)) if (clean_cp_wall and xs_wall and clean_cp_wall in xs_wall) else float(n // 2)
        x_axis_name = "样本序号"

    sel_ct = [csv_times[i] for i in idxs] if (csv_times is not None and len(csv_times) == n) else None
    sel_ptr = [pointers[i] for i in idxs] if (pointers is not None and len(pointers) == n) else None
    out_ct, out_ptr = normalize_series_provenance(len(series_data), sel_ct, sel_ptr)

    t0_wall = _resolve_anchor_wall_hms(
        anchor,
        fallback_t0_x=(valid_cp_ts if use_numeric_ts else None),
        x_unit=x_unit,
    )
    if t0_wall is None and xs_wall:
        t0_wall = _clean_wall_hms_candidate(xs_wall[len(xs_wall) // 2])

    clean_unit = _clean_display_unit(unit)
    labels = rt.get_dataset_labels(dataset_ids, mounts)

    if transient_burst:
        mark_lines: list[ChartMarkLine] = []
        if use_numeric_ts and parsed_ts:
            ms_or_wall_range = f"{_fmt_epoch_ms_hms(min(parsed_ts))}~{_fmt_epoch_ms_hms(max(parsed_ts))}"
        elif xs_wall:
            ms_or_wall_range = f"{xs_wall[0]}~{xs_wall[-1]}"
        else:
            ms_or_wall_range = "全窗"
        b_p50 = float(transient_burst.get("baseline_p50") or 0.0)
        b_peak = float(transient_burst.get("burst_peak") or 0.0)
        b_cnt = int(transient_burst.get("burst_count") or 0)
        chart_title = f"{zh} 瞬态脉冲/毛刺簇时序图（基线 P50={b_p50:.2f}{clean_unit}，峰值={b_peak:.2f}{clean_unit}）"
        chart_subtitle = f"TRANSIENT_BURST · {ms_or_wall_range} · 检出 {b_cnt} 次超死区瞬态脉冲（无持续阶跃变点）"
        chart_brief = f"已生成 {zh} 瞬态脉冲扫描图（TRANSIENT_BURST，峰值={b_peak:.2f}{clean_unit}，共 {len(series_data)} 点）"
        chart_summary: dict[str, Any] = {
            "chart_mode": "anchor_transient_burst",
            "mutation_regime": "TRANSIENT_BURST",
            "metric": metric_name,
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": None,
            "changepoint_sfn_slot": None,
            "title": chart_title,
        }
        qfp_op = "anchor_transient_burst_chart"
    elif no_mutation:
        mark_lines = []
        if use_numeric_ts and parsed_ts and (is_short_win or not anchor.ref_wall_range or anchor.ref_wall_range[0] == anchor.ref_wall_range[1]):
            ms_or_wall_range = f"{_fmt_epoch_ms_hms(min(parsed_ts))}~{_fmt_epoch_ms_hms(max(parsed_ts))}"
        elif anchor.ref_wall_range and anchor.ref_wall_range[0] and anchor.ref_wall_range[1]:
            ms_or_wall_range = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}"
        elif xs_wall:
            ms_or_wall_range = f"{xs_wall[0]}~{xs_wall[-1]}"
        else:
            ms_or_wall_range = "全窗"
        d_val = 0.0 if delta_val is None else float(delta_val)
        du = _clean_display_unit(diff_unit)
        chart_title = f"{zh} 时序稳定性扫描（全窗平稳，无显著突变）"
        chart_subtitle = (
            f"全窗平稳 · {ms_or_wall_range} · Δ={d_val:+.2f}{du}（未超工程死区，无单变点或周期性帧内/时隙内突变）"
        )
        chart_brief = f"已生成 {zh} 时序稳定性扫描图（全窗平稳，无显著突变，共 {len(series_data)} 点）"
        chart_summary = {
            "chart_mode": "anchor_stability_scan",
            "mutation_regime": "NO_SIGNIFICANT_MUTATION",
            "metric": metric_name,
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": None,
            "changepoint_sfn_slot": None,
            "title": chart_title,
        }
        qfp_op = "anchor_stability_scan_chart"
    else:
        mark_lines = [
            ChartMarkLine(
                x_slot=t0_x_slot,
                kind="changepoint",
                label=_format_t0_markline_label(t0_wall, anchor.changepoint_sfn_slot),
                grid_index=0,
            )
        ]
        t0_desc = _format_t0_desc(t0_wall, anchor.changepoint_sfn_slot)
        ref_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "W_ref"
        anom_lbl = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "W_anom"
        if (ref_lbl == anom_lbl or is_short_win) and anchor.ref_ts_ms and anchor.anom_ts_ms:
            ref_lbl = f"{_fmt_epoch_ms_hms(anchor.ref_ts_ms[0])}~{_fmt_epoch_ms_hms(anchor.ref_ts_ms[1])}"
            anom_lbl = f"{_fmt_epoch_ms_hms(anchor.anom_ts_ms[0])}~{_fmt_epoch_ms_hms(anchor.anom_ts_ms[1])}"
        chart_title = f"{zh} 变点定锚时序图（t0={t0_wall}）" if t0_wall else f"{zh} 变点定锚时序图"
        chart_subtitle = f"正常基线窗 {ref_lbl} vs 异常劣化窗 {anom_lbl} · {anchor.changepoint_sfn_slot or ''}".strip(" ·")
        chart_brief = (
            f"已生成 {zh} 变点定锚时序图（t0={t0_desc}，共 {len(series_data)} 点）"
            if (t0_desc and t0_desc != "N/A")
            else f"已生成 {zh} 变点定锚时序图（共 {len(series_data)} 点）"
        )
        chart_summary = {
            "chart_mode": "anchor_anomaly_window",
            "metric": metric_name,
            "anchor_id": anchor.anchor_id,
            "changepoint_wall_hms": t0_wall,
            "changepoint_sfn_slot": anchor.changepoint_sfn_slot,
            "title": chart_title,
        }
        qfp_op = "anchor_anomaly_window_chart"

    capped_handoffs = list(crnti_handoff_events or [])[:12]
    for ev in capped_handoffs:
        hx_raw = ev.get("ts_epoch_ms") if use_numeric_ts else ev.get("idx")
        if hx_raw is None or isinstance(hx_raw, bool):
            continue
        try:
            hx = float(hx_raw)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(hx):
            continue
        mark_lines.append(
            ChartMarkLine(
                x_slot=hx,
                kind="feature_toggle",
                label=f"切换 CRNTI {ev['from_crnti']}→{ev['to_crnti']}",
                grid_index=0,
            )
        )
    if capped_handoffs:
        chart_summary["crnti_handoff_markers"] = capped_handoffs

    eff_scs = _resolve_scs_khz_for_probe(rt, dataset_ids=dataset_ids, explicit_scs=scs_khz)
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=chart_title,
        subtitle=chart_subtitle,
        x_axis_name=x_axis_name,
        y_axes=[{"name": f"{zh} ({clean_unit})" if clean_unit else zh}],
        series=[
            ChartSeriesSpec(
                series_id=f"anchor_{metric_name}",
                name=f"{zh} ({metric_name})",
                channel_role="normal",
                data=series_data,
                csv_times=out_ct,
                pointers=out_ptr,
            )
        ],
        mark_lines=mark_lines,
        dataset_labels=labels,
        drill_level=DrillLevel.CELL,
        coverage_status="complete",
        x_unit=x_unit,
        scs_khz=eff_scs,
        file_map=dict(file_map or {}),
    )
    qfp_payload: dict[str, Any] = {
        "tool": "render_chart",
        "op": qfp_op,
        "ds": sorted(dataset_ids),
        "metric": metric_name,
        "anchor_id": anchor.anchor_id,
        "digest": digest,
    }
    if capped_handoffs:
        qfp_payload["crnti_handoff_count"] = len(capped_handoffs)
    qfp = compute_query_fingerprint(qfp_payload)
    return rt.register_artifact(
        tool_name="render_chart",
        op="anchor_anomaly_window",
        evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="render_chart",
            op="anchor_anomaly_window",
            dataset_ids=dataset_ids,
            metrics=[metric_name],
            evidence_type=CHART_TYPE_TO_EVIDENCE[spec.chart_type],
            drill_level=DrillLevel.CELL,
            scope=scope,
        ),
        row_count=len(series_data),
        brief_highlights=chart_brief,
        summary_dict=chart_summary,
        chart_spec=spec,
        latency_ms=1.0,
    )


def _metric_periodic_threshold(rt: ToolRuntime, metric_col: str) -> float:
    pol = rt.catalog.get_metric_polarity_and_deadband(metric_col, source_type="l1_srs", mode="changepoint")
    db = float(pol.get("deadband") or 0.0)
    ml = metric_col.lower()
    if "rho" in ml or "ratio" in ml or "rate" in ml:
        return max(db * 2.0, 0.15)
    if ml == "ta" or ml.startswith("ta_") or "tavalue" in ml or "timingadvance" in ml:
        return max(db * 2.0, 2.0)
    return max(db * 2.0, 3.0)


def _scan_periodic_intra_frame_mutation(
    rt: ToolRuntime,
    con: duckdb.DuckDBPyConnection,
    *,
    where_raw: str,
    requested_metric: str,
    anchor: ContrastAnchor,
    pooled_n_ref: int,
    pooled_n_anom: int,
    pooled_delta: float,
    pooled_cliffs_delta: float,
    source_view: str,
    dataset_ids: Sequence[str] | None = None,
    scs_khz: int | None = None,
    explicit_metric_locked: bool = False,
) -> dict[str, Any] | None:
    """决策3方案A：在细粒度 v_l1_srs_valid 上扫描周期性帧内/时隙内结构性突变。

    核心判别条件（严防误劫持正常单次阶跃变点）：
    1. 同一 radio frame（帧内）或同一 (SFN, slot_in_frame)（时隙内）存在 ≥2 个分组共现（配对数 ≥4）；
    2. 配对高-低组差值中位数 paired_jump >= 指标死区阈值，且逐帧/逐时隙持续性 >= 65%；
    3. 组内时序平稳性验证：各主分组自身前后半程跳变 < 0.55 * paired_jump（排除全组同步跳变的单变点场景）；
    4. 汇总时间轴单变点为边缘伪切分（min(n_ref, n_anom) <= max(10, 0.08*N)）或远弱于周期配对跳变，
       或原视图为已平均稀释的 v_l1_ue_sounding_round。
    """
    if not _view_exists(con, "v_l1_srs_valid"):
        return None
    fine_cols = _describe_view_cols(con, "v_l1_srs_valid")
    if not fine_cols:
        return None

    eff_scs = _resolve_scs_khz_for_probe(
        rt, con, dataset_ids=dataset_ids, view="v_l1_srs_valid", col_types=fine_cols, explicit_scs=scs_khz
    )
    slots_per_subframe = max(1, int(eff_scs) // 15)
    slots_per_frame = 10 * slots_per_subframe

    fine_where = _resolve_compatible_where_for_view(
        con,
        where_raw=where_raw,
        target_view="v_l1_srs_valid",
        target_cols=fine_cols,
        anchor=anchor,
    )

    sym_col = _resolve_col_name("ueSymPos", fine_cols) or _resolve_col_name("symIdx", fine_cols)
    res_col = _resolve_col_name("resourceId", fine_cols)
    ktc_col = _resolve_col_name("ktcIdx", fine_cols)
    frm_col = _resolve_col_name("frmNum", fine_cols)
    unw_sfn_col = _resolve_col_name("unwrapped_sfn", fine_cols)
    subfrm_col = _resolve_col_name("subFrmNum", fine_cols)
    slot_id_col = _resolve_col_name("slotId", fine_cols)
    slot_in_frm_col = _resolve_col_name("slot_in_frame", fine_cols)
    rs_col = _resolve_col_name("radio_slot", fine_cols)
    ts_col = "ts_epoch_ms" if "ts_epoch_ms" in fine_cols else (rs_col or "file_row_id")
    wall_col = "wall_time_hms" if "wall_time_hms" in fine_cols else ("uwTime" if "uwTime" in fine_cols else None)

    if slot_in_frm_col:
        slot_expr = f"TRY_CAST({sql_ident(slot_in_frm_col)} AS BIGINT)"
    elif subfrm_col and slot_id_col:
        slot_expr = (
            f"(TRY_CAST({sql_ident(subfrm_col)} AS BIGINT) * {slots_per_subframe} "
            f"+ TRY_CAST({sql_ident(slot_id_col)} AS BIGINT))"
        )
    elif rs_col:
        slot_expr = f"(TRY_CAST({sql_ident(rs_col)} AS BIGINT) % {slots_per_frame})"
    else:
        slot_expr = "NULL"

    frm_parts: list[str] = []
    if unw_sfn_col:
        frm_parts.append(f"TRY_CAST({sql_ident(unw_sfn_col)} AS BIGINT)")
    if rs_col:
        frm_parts.append(f"CAST(FLOOR(TRY_CAST({sql_ident(rs_col)} AS DOUBLE) / {float(slots_per_frame):.1f}) AS BIGINT)")
    if frm_col:
        frm_parts.append(f"TRY_CAST({sql_ident(frm_col)} AS BIGINT)")
    frm_key_expr = f"COALESCE({', '.join(frm_parts)})" if frm_parts else "NULL"
    frm_mod_expr = f"(TRY_CAST({sql_ident(frm_col)} AS BIGINT) % 1024)" if frm_col else f"({frm_key_expr} % 1024)"
    sym_expr = f"TRY_CAST({sql_ident(sym_col)} AS BIGINT)" if sym_col else "NULL"
    res_expr = f"TRY_CAST({sql_ident(res_col)} AS BIGINT)" if res_col else "NULL"
    ktc_expr = f"TRY_CAST({sql_ident(ktc_col)} AS BIGINT)" if ktc_col else "NULL"
    wall_expr = f"CAST({sql_ident(wall_col)} AS VARCHAR)" if wall_col else "''"

    # 构建候选扫描指标（规范剥离轮发/资源/聚合后缀，保留请求目标指标族，再纳入关键 L1 伴随指标）
    req_clean = re.sub(r"\[\*\]$", "", str(requested_metric or "").strip())
    req_base = re.sub(
        r"_(?:round_dbm|round_p50|res_max_dbm|res_min_dbm|res_spread_db|res_min|stream_spread_db|min_stream_val|mean|min|max|p50|p10|p90|std)$",
        "",
        req_clean,
        flags=re.IGNORECASE,
    )
    req_low = req_clean.lower()
    req_target_raw: list[str] = []
    if re.search(r"\[\d+\]$", req_clean):
        req_target_raw.append(req_clean)
    elif req_low in ("bfgain", "bf_gain", "instbfsinrgain", "bfgain_stream_spread_db", "bfgain_min_stream_val"):
        req_target_raw.extend(["instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]"])
    else:
        if req_base:
            req_target_raw.append(req_base)
            # 若请求未锁流号的数组族基名（如 postSinrPerUe / cheReliaRho），展开该族成员
            if not _resolve_col_name(req_base, fine_cols):
                for idx_i in range(4):
                    req_target_raw.append(f"{req_base}[{idx_i}]")

    req_target_metrics: list[str] = []
    seen_rt: set[str] = set()
    for mc in req_target_raw:
        real_mc = _resolve_col_name(mc, fine_cols)
        if real_mc and real_mc.lower() not in seen_rt:
            seen_rt.add(real_mc.lower())
            req_target_metrics.append(real_mc)
    req_target_lower: set[str] = {m.lower() for m in req_target_metrics}

    # 若调用方显式锁定了标量/单指标（如 taValue），但该指标在细粒度视图中完全不存在，严禁越权改扫无关伴随指标
    if explicit_metric_locked and not req_target_metrics:
        return None

    scan_cands_raw: list[str] = list(req_target_metrics)
    if not explicit_metric_locked or req_target_metrics:
        scan_cands_raw.extend(["srsUeNiDb", "preSinr", "instBfSinrGain[0]", "postSinrPerUe[0]", "usrRsrp", "cheReliaRho[0]", "cheReliaRho"])

    scan_metrics: list[str] = []
    seen_sm: set[str] = set()
    for mc in scan_cands_raw:
        real_mc = _resolve_col_name(mc, fine_cols)
        if real_mc and real_mc.lower() not in seen_sm:
            seen_sm.add(real_mc.lower())
            scan_metrics.append(real_mc)
    if not scan_metrics:
        return None

    m_selects = ", ".join(f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in scan_metrics)
    prov_sel = ", ".join(build_provenance_select_exprs(fine_cols.keys()))
    order_parts = [f"TRY_CAST({sql_ident(ts_col)} AS DOUBLE) ASC"]
    if slot_expr != "NULL":
        order_parts.append(f"{slot_expr} ASC NULLS LAST")
    if sym_expr != "NULL":
        order_parts.append(f"{sym_expr} ASC NULLS LAST")
    order_clause = ", ".join(order_parts)
    rows = con.execute(
        f"""
        SELECT TRY_CAST({sql_ident(ts_col)} AS DOUBLE), {wall_expr}, {frm_key_expr}, {frm_mod_expr},
               {slot_expr}, {sym_expr}, {res_expr}, {ktc_expr}, {m_selects}, {prov_sel}
        FROM v_l1_srs_valid
        WHERE ({fine_where}) AND {sql_ident(ts_col)} IS NOT NULL
        ORDER BY {order_clause}
        LIMIT 20000
        """
    ).fetchall()
    if len(rows) < 8:
        return None

    # 解析行数据
    parsed_rows: list[dict[str, Any]] = []
    sent_by_m = {mc: _get_sentinels_set(rt, mc, "v_l1_srs_valid") for mc in scan_metrics}
    dbm_by_m = {mc: _detect_is_dbm(rt, mc, "v_l1_srs_valid", None) for mc in scan_metrics}
    prov_offset = 8 + len(scan_metrics)
    file_idx_map: dict[str, int] = {}
    for row in rows:
        r_ts = row[0]
        if r_ts is None or isinstance(r_ts, bool) or not math.isfinite(float(r_ts)):
            continue
        m_vals: dict[str, float] = {}
        for j, mc in enumerate(scan_metrics):
            rv = row[8 + j]
            if rv is None or isinstance(rv, bool):
                continue
            fv = float(rv)
            if not math.isfinite(fv):
                continue
            if sent_by_m[mc] and fv in sent_by_m[mc]:
                continue
            if dbm_by_m[mc] and not (LINEAR_POWER_MIN_DBM <= fv <= LINEAR_POWER_MAX_DBM):
                continue
            m_vals[mc] = fv
        if not m_vals:
            continue
        ct_row, ptr_row = extract_provenance_from_tuple(row[prov_offset:], file_idx_map)
        parsed_rows.append(
            {
                "ts": float(r_ts),
                "wall": str(row[1] or "").strip(),
                "frm_key": int(row[2]) if row[2] is not None else None,
                "frm_mod": int(row[3]) % 1024 if row[3] is not None else None,
                "slot_in_frame": int(row[4]) if row[4] is not None else None,
                "sym_pos": int(row[5]) if row[5] is not None else None,
                "resourceId": int(row[6]) if row[6] is not None else None,
                "ktcIdx": int(row[7]) if row[7] is not None else None,
                "metrics": m_vals,
                "csv_time": ct_row,
                "pointer": ptr_row,
            }
        )
    if len(parsed_rows) < 8:
        return None

    # 维度优先级：时域精细度优先（ueSymPos/symIdx > slot_in_frame > resourceId > ktcIdx）
    dim_specs: list[tuple[str, str, str, int]] = []
    if sym_col:
        dim_specs.append((sym_col, "sym_pos", f"时隙内符号 ({sym_col})", 4))
    dim_specs.append(("slot_in_frame", "slot_in_frame", "帧内时隙 (slot_in_frame)", 3))
    if res_col:
        dim_specs.append(("resourceId", "resourceId", "SRS 资源 (resourceId)", 2))
    if ktc_col:
        dim_specs.append(("ktcIdx", "ktcIdx", "梳齿索引 (ktcIdx)", 1))

    def _eval_dim_metric(dim_name: str, row_key: str, mc: str) -> dict[str, Any] | None:
        is_dbm = dbm_by_m[mc]
        thr = _metric_periodic_threshold(rt, mc)
        by_grp: dict[int, list[float]] = {}
        for pr in parsed_rows:
            gv = pr[row_key]
            mv = pr["metrics"].get(mc)
            if gv is None or mv is None:
                continue
            by_grp.setdefault(int(gv), []).append(mv)
        valid_grps = {g: vs for g, vs in by_grp.items() if len(vs) >= 4}
        if len(valid_grps) < 2 or len(valid_grps) > 16:
            return None

        grp_centers: dict[int, tuple[float, float, int]] = {}
        for g, vs in valid_grps.items():
            c_val, p50_val = _summarize_group(vs, is_dbm=is_dbm)
            grp_centers[g] = (c_val, p50_val, len(vs))

        g_hi = max(grp_centers.keys(), key=lambda g: grp_centers[g][0])
        g_lo = min(grp_centers.keys(), key=lambda g: grp_centers[g][0])
        spread = grp_centers[g_hi][0] - grp_centers[g_lo][0]
        if spread < thr:
            return None

        # 配对一致性检查：优先同 (frm_key, slot_in_frame) 时隙内配对（slot_in_frame 自身除外），否则同 frm_key 帧内配对
        pairing_level = "intra_frame"
        pair_buckets: dict[Any, dict[int, list[float]]] = {}
        if row_key != "slot_in_frame":
            slot_buckets: dict[tuple[int, int], dict[int, list[float]]] = {}
            for pr in parsed_rows:
                fk = pr["frm_key"]
                sl = pr["slot_in_frame"]
                gv = pr[row_key]
                mv = pr["metrics"].get(mc)
                if fk is None or sl is None or gv is None or mv is None or gv not in valid_grps:
                    continue
                slot_buckets.setdefault((fk, sl), {}).setdefault(int(gv), []).append(mv)
            co_slot = [b for b in slot_buckets.values() if g_hi in b and g_lo in b]
            if len(co_slot) >= 4:
                pairing_level = "intra_slot"
                pair_buckets = slot_buckets

        if not pair_buckets:
            frm_buckets: dict[int, dict[int, list[float]]] = {}
            for pr in parsed_rows:
                fk = pr["frm_key"]
                gv = pr[row_key]
                mv = pr["metrics"].get(mc)
                if fk is None or gv is None or mv is None or gv not in valid_grps:
                    continue
                frm_buckets.setdefault(fk, {}).setdefault(int(gv), []).append(mv)
            pair_buckets = frm_buckets

        pair_jumps: list[float] = []
        for b in pair_buckets.values():
            if g_hi in b and g_lo in b:
                hi_v = quantile_linear(b[g_hi], 0.5)
                lo_v = quantile_linear(b[g_lo], 0.5)
                pair_jumps.append(hi_v - lo_v)
        total_pairs = len(pair_jumps)
        if total_pairs < 4:
            return None

        paired_jump = quantile_linear(pair_jumps, 0.5)
        hit_pairs = sum(1 for d in pair_jumps if d >= 0.5 * thr)
        persistence = hit_pairs / float(total_pairs)
        if persistence < 0.65 or paired_jump < thr:
            return None

        # 组内时序平稳性防误劫持：若高/低组各自前半 vs 后半存在 >= 0.55 * paired_jump 的时间阶跃，则属全局变点而非周期突变
        for g_chk in (g_hi, g_lo):
            g_series = valid_grps[g_chk]
            half = len(g_series) // 2
            if half >= 4:
                v1, _ = _summarize_group(g_series[:half], is_dbm=is_dbm)
                v2, _ = _summarize_group(g_series[half:], is_dbm=is_dbm)
                if abs(v2 - v1) >= 0.55 * paired_jump:
                    return None

        norm_score = (paired_jump / max(thr, 1e-6)) * persistence
        return {
            "dim_name": dim_name,
            "row_key": row_key,
            "metric": mc,
            "is_dbm": is_dbm,
            "threshold": thr,
            "pairing_level": pairing_level,
            "g_hi": g_hi,
            "g_lo": g_lo,
            "val_hi": grp_centers[g_hi][0],
            "val_lo": grp_centers[g_lo][0],
            "p50_hi": grp_centers[g_hi][1],
            "p50_lo": grp_centers[g_lo][1],
            "n_hi": grp_centers[g_hi][2],
            "n_lo": grp_centers[g_lo][2],
            "group_stats": {
                str(g): {"center": round(v[0], 4), "p50": round(v[1], 4), "sample_size": v[2]}
                for g, v in sorted(grp_centers.items())
            },
            "spread": round(spread, 4),
            "paired_jump": round(paired_jump, 4),
            "hit_pairs": hit_pairs,
            "total_pairs": total_pairs,
            "persistence_ratio": round(persistence, 4),
            "norm_score": norm_score,
        }

    # 评估所有 (维度, 指标) 组合
    dim_hits: dict[str, list[dict[str, Any]]] = {}
    dim_meta = {d[0]: (d[1], d[2], d[3]) for d in dim_specs}
    for dim_name, row_key, _lbl, _prio in dim_specs:
        for mc in scan_metrics:
            res = _eval_dim_metric(dim_name, row_key, mc)
            if res is not None:
                dim_hits.setdefault(dim_name, []).append(res)

    if not dim_hits:
        return None

    # 显式锁定目标指标（如 taValue / usrRsrp）时，仅当目标指标自身存在周期性帧内/时隙内分裂才允许触发
    # PERIODIC_INTRA_FRAME_MUTATION，严禁被无关伴随指标（如 ktcIdx 上的 srsUeNiDb 差异）越权劫持！
    if explicit_metric_locked and req_target_lower:
        eligible_dims = {
            dname: hits
            for dname, hits in dim_hits.items()
            if any(h["metric"].lower() in req_target_lower for h in hits)
        }
        if not eligible_dims:
            return None
    else:
        eligible_dims = dim_hits

    # 选择主突变维度（显式锁指标时按目标指标自身归一化强度主导，兼顾命中数与时域精细度优先级）
    def _dim_rank(dname: str) -> tuple[float, int, int]:
        hits = eligible_dims[dname]
        if explicit_metric_locked and req_target_lower:
            req_hits = [h for h in hits if h["metric"].lower() in req_target_lower]
            best_ns = max(h["norm_score"] for h in req_hits)
        else:
            best_ns = max(h["norm_score"] for h in hits)
        prio = dim_meta[dname][2]
        # 若最佳强度相近（如 S2B 中 ueSymPos 与 resourceId 完全 1-to-1 共变），通过四舍五入分桶让时域优先级胜出
        return (round(best_ns, 2), len(hits), prio)

    dominant_dim = max(eligible_dims.keys(), key=_dim_rank)
    dom_row_key, dom_dim_label, _ = dim_meta[dominant_dim]
    dom_hits = eligible_dims[dominant_dim]
    if explicit_metric_locked and req_target_lower:
        dom_req_hits = [h for h in dom_hits if h["metric"].lower() in req_target_lower]
        dom_best_score = max(h["norm_score"] for h in dom_req_hits)
    else:
        dom_best_score = max(h["norm_score"] for h in dom_hits)

    # 检测共变维度（例如 S2B 中 ueSymPos=12/13 与 resourceId=0/1 100% 同步分裂）
    co_splitting_dims: list[str] = []
    for other_d, ohits in eligible_dims.items():
        if other_d == dominant_dim:
            continue
        if explicit_metric_locked and req_target_lower:
            o_req_hits = [h for h in ohits if h["metric"].lower() in req_target_lower]
            o_best = max(h["norm_score"] for h in o_req_hits)
        else:
            o_best = max(h["norm_score"] for h in ohits)
        if o_best >= 0.85 * dom_best_score:
            co_splitting_dims.append(other_d)

    # 选取主展示指标：优先用请求目标指标族中强度最高者，未锁定时选 norm_score 最大指标
    req_dom_hits = [h for h in dom_hits if h["metric"].lower() in req_target_lower] if req_target_lower else []
    if req_dom_hits:
        primary_hit = max(req_dom_hits, key=lambda h: h["norm_score"])
    else:
        primary_hit = max(dom_hits, key=lambda h: h["norm_score"])

    # 最终防劫持守卫：若原单变点本身在细粒度视图上已非常均衡且强于周期跳变，不覆盖单变点
    n_tot_pooled = pooled_n_ref + pooled_n_anom
    is_edge_split = min(pooled_n_ref, pooled_n_anom) <= max(10, int(0.08 * n_tot_pooled))
    from_diluted_view = (source_view.lower() == "v_l1_ue_sounding_round")
    if (
        not from_diluted_view
        and not is_edge_split
        and (primary_hit["metric"].lower() in req_target_lower or primary_hit["metric"].lower() == req_base.lower())
        and abs(pooled_delta) >= 0.55 * primary_hit["paired_jump"]
        and abs(pooled_cliffs_delta) >= 0.50
    ):
        return None

    # 计算完整 SFN 范围与毫秒墙钟范围
    sfn_mods = [pr["frm_mod"] for pr in parsed_rows if pr["frm_mod"] is not None]
    sfn_range: tuple[int, int] | None = (min(sfn_mods), max(sfn_mods)) if sfn_mods else None
    ts_vals = [pr["ts"] for pr in parsed_rows]
    wall_vals = [pr["wall"] for pr in parsed_rows if pr["wall"]]
    x_unit: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
    ms_range: tuple[str, str] | None = (
        (_fmt_epoch_ms_hms(min(ts_vals)), _fmt_epoch_ms_hms(max(ts_vals)))
        if (x_unit == "epoch_ms" and ts_vals)
        else None
    )
    wall_range: tuple[str, str] | None = (wall_vals[0], wall_vals[-1]) if wall_vals else None

    # 为主展示指标按主维度（及共变维度辅助标签）构造多系列曲线数据
    pm = primary_hit["metric"]
    co_row_key = dim_meta[co_splitting_dims[0]][0] if co_splitting_dims else None
    co_dim_name = co_splitting_dims[0] if co_splitting_dims else None
    by_dom_pts: dict[int, tuple[list[float], list[float], set[int], list[Any], list[Any]]] = {}
    for pr in parsed_rows:
        gv = pr[dom_row_key]
        mv = pr["metrics"].get(pm)
        if gv is None or mv is None:
            continue
        gi = int(gv)
        if gi not in by_dom_pts:
            by_dom_pts[gi] = ([], [], set(), [], [])
        by_dom_pts[gi][0].append(pr["ts"])
        by_dom_pts[gi][1].append(mv)
        if co_row_key and pr[co_row_key] is not None:
            by_dom_pts[gi][2].add(int(pr[co_row_key]))
        by_dom_pts[gi][3].append(pr.get("csv_time"))
        by_dom_pts[gi][4].append(pr.get("pointer"))

    series_entries: list[tuple[str, str, list[float], list[float], list[Any], list[Any]]] = []
    for gi in sorted(by_dom_pts.keys())[:8]:
        xs_g, ys_g, co_vals, ct_g, ptr_g = by_dom_pts[gi]
        if len(xs_g) < 2:
            continue
        lbl_base = f"Slot {gi}" if dominant_dim == "slot_in_frame" else f"{dominant_dim}={gi}"
        if co_dim_name and len(co_vals) == 1:
            co_v = next(iter(co_vals))
            lbl_base = f"{lbl_base} ({co_dim_name}={co_v})"
        series_entries.append((f"periodic_{dominant_dim}_{gi}", lbl_base, xs_g, ys_g, ct_g, ptr_g))

    # 整理全部受影响指标（按归一化跳变排序）
    affected_metrics: list[dict[str, Any]] = []
    for h in sorted(dom_hits, key=lambda x: x["norm_score"], reverse=True):
        mc = h["metric"]
        u_m = _clean_display_unit(_get_field_unit_safe(rt, mc, "v_l1_srs_valid")) or ("dBm" if h["is_dbm"] else "")
        diff_u = "dB" if u_m.lower() == "dbm" else u_m
        zh_m = rt.catalog.get_semantic_card(mc, "l1_srs").get("zh_name") or mc
        affected_metrics.append(
            {
                "metric": mc,
                "zh_name": zh_m,
                "unit": u_m,
                "diff_unit": diff_u,
                "g_hi": h["g_hi"],
                "g_lo": h["g_lo"],
                "val_hi": round(h["val_hi"], 4),
                "val_lo": round(h["val_lo"], 4),
                "n_hi": h["n_hi"],
                "n_lo": h["n_lo"],
                "paired_jump": h["paired_jump"],
                "hit_pairs": h["hit_pairs"],
                "total_pairs": h["total_pairs"],
                "persistence_ratio": h["persistence_ratio"],
                "group_stats": h["group_stats"],
            }
        )

    # 收集实体白名单字段
    distinct_slots = sorted({int(pr["slot_in_frame"]) for pr in parsed_rows if pr["slot_in_frame"] is not None})
    distinct_syms = sorted({int(pr["sym_pos"]) for pr in parsed_rows if pr["sym_pos"] is not None})
    distinct_res = sorted({int(pr["resourceId"]) for pr in parsed_rows if pr["resourceId"] is not None})

    return {
        "dominant_dim": dominant_dim,
        "dominant_dim_label": dom_dim_label,
        "co_splitting_dims": co_splitting_dims,
        "pairing_level": primary_hit["pairing_level"],
        "primary_metric": pm,
        "primary_unit": _clean_display_unit(_get_field_unit_safe(rt, pm, "v_l1_srs_valid")) or ("dBm" if primary_hit["is_dbm"] else ""),
        "primary_hit": primary_hit,
        "affected_metrics": affected_metrics,
        "sfn_range": sfn_range,
        "wall_range": wall_range,
        "ms_range": ms_range,
        "x_unit": x_unit,
        "series_entries": series_entries,
        "file_idx_map": file_idx_map,
        "total_rows": len(parsed_rows),
        "distinct_slots": distinct_slots,
        "distinct_syms": distinct_syms,
        "sym_col_name": sym_col or "symIdx",
        "distinct_res": distinct_res,
        "scs_khz": eff_scs,
    }


# ---------------------------------------------------------------------------
# Probe 1: anchor_anomaly_window
# ---------------------------------------------------------------------------


def exec_anchor_anomaly_window(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
    treat_crntis_as_single_ue: bool | None = None,
) -> ToolArtifact:
    """现象定锚算子（三模检测）：自动识别单次体制阶跃变点 (SINGLE_CHANGEPOINT)、周期性帧内/时隙内结构性突变 (PERIODIC_INTRA_FRAME_MUTATION) 或全窗平稳无显著突变 (NO_SIGNIFICANT_MUTATION)。"""
    req_view = str(params.get("view") or "").strip().lower() or None
    req_metric = str(params.get("metric_col") or params.get("metric") or "").strip() or None
    where_raw = str(params.get("where_sql") or "").strip()
    direction = str(params.get("direction") or "auto").strip().lower()
    min_seg = max(2, int(params.get("min_segment_rows", 5)))
    single_ue_stitch = (
        bool(params.get("treat_crntis_as_single_ue", False))
        if treat_crntis_as_single_ue is None
        else bool(treat_crntis_as_single_ue)
    )

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        view, real_metric, col_types = _pick_default_view_and_metric(con, meta, req_view, req_metric)
        st = "l2_537" if "l2" in view else "l1_srs"
        eff_scs = _resolve_scs_khz_for_probe(
            rt, con, dataset_ids=dataset_ids, view=view, col_types=col_types
        )

        clean_where = validate_where_fragment(where_raw, view=view) if where_raw else "TRUE"

        # Issue 4 (V-70) & W3-D1/W3-C2 (V-72): 构造候选扫描列：
        # 1) 若未指定 req_metric（req_metric is None）：L1 先扫描全部展开的 instBfSinrGain[0..K-1] 空间流，
        #    若全部平稳（NEGLIGIBLE_DRIFT）则自动回退扫描核心 L1 指标（postSinrPerUe[0]/preSinr/srsUeNiDb/usrRsrp/taValue/cheReliaRho[0]）；
        #    避免默认只看单一平稳流（如 [2]）而在平稳段伪定锚。
        # 2) 若传入未锁定流号的向量族基名（如 instBfSinrGain / instBfSinrGain[*] / postSinrPerUe / bfgain），
        #    自动展开扫描全部 [0..K-1] 空间流并锁定真实最强变点。
        # 3) 若传入派生跨流统计列（bfgain_stream_spread_db / bfgain_min_stream_val）或未显式锁定单条索引流的 L1 标量列，
        #    当主列返回 NEGLIGIBLE_DRIFT（如 4 流同步下跌导致 spread≈0 dB）时，自动回退扫描 instBfSinrGain[0..K-1] 与 postSinrPerUe[0..K-1]；
        #    若用户显式锁定单一索引流（如 instBfSinrGain[2]）做平稳性/不变性验证，则严禁越权回退！
        def _sorted_array_family(family_prefix: str) -> list[str]:
            return sorted(
                (c for c in col_types if re.fullmatch(rf"{re.escape(family_prefix)}\[\d+\]", c, re.IGNORECASE)),
                key=lambda x: int(re.search(r"\[(\d+)\]", x).group(1)),  # type: ignore[union-attr]
            )

        primary_candidates: list[str] = [real_metric]
        fallback_candidates: list[str] = []
        secondary_fallback_candidates: list[str] = []
        if req_metric is None:
            if st == "l1_srs":
                bf_cols = _sorted_array_family("instBfSinrGain")
                if bf_cols:
                    primary_candidates = bf_cols
                seen_p = {c.lower() for c in primary_candidates}
                core_l1_fb = (
                    real_metric,
                    "postSinrPerUe[0]",
                    "preSinr",
                    "srsUeNiDb",
                    "usrRsrp",
                    "taValue",
                    "cheReliaRho[0]",
                    "bfgain_min_stream_val",
                )
                for c_raw in core_l1_fb:
                    rc = _resolve_col_name(c_raw, col_types)
                    if rc and rc.lower() not in seen_p:
                        seen_p.add(rc.lower())
                        fallback_candidates.append(rc)
            else:
                seen_p = {c.lower() for c in primary_candidates}
                for c_raw in ("se_byte_per_rb", "tb_total_bytes", "dlMcs", "tb0SchMcs", "bler_pct", "bler", "allocRbNum", "rbNum"):
                    rc = _resolve_col_name(c_raw, col_types)
                    if rc and rc.lower() not in seen_p:
                        seen_p.add(rc.lower())
                        fallback_candidates.append(rc)
        else:
            is_pinned_index = bool(re.search(r"\[\d+\]$", req_metric))
            if not is_pinned_index:
                req_family = re.sub(r"\[\*\]$", "", req_metric).strip()
                req_fam_low = req_family.lower()
                is_bfgain_agg_or_family = req_fam_low in (
                    "bfgain_stream_spread_db",
                    "bfgain_min_stream_val",
                    "bfgain",
                    "bf_gain",
                    "instbfsinrgain",
                )
                if req_fam_low in ("bfgain", "bf_gain"):
                    arr_cols = _sorted_array_family("instBfSinrGain")
                    if len(arr_cols) >= 2:
                        primary_candidates = arr_cols
                elif req_fam_low not in ("bfgain_stream_spread_db", "bfgain_min_stream_val"):
                    arr_cols = _sorted_array_family(req_family)
                    if len(arr_cols) >= 2:
                        primary_candidates = arr_cols

                # 仅当显式请求跨流聚合/BFGain 指标时才回退扫描 instBfSinrGain[0..K-1]（同族优先），
                # 仅当全部 instBfSinrGain 流仍平稳时再兜底 postSinrPerUe[0..K-1]；
                # 严禁劫持任意平稳标量 L1 指标（如 taValue / usrRsrp / srsUeNiDb / kFactor）！
                if st == "l1_srs" and is_bfgain_agg_or_family:
                    seen_fb = {c.lower() for c in primary_candidates}
                    for c_raw in (
                        *_sorted_array_family("instBfSinrGain"),
                        "bfgain_min_stream_val",
                    ):
                        rc = _resolve_col_name(c_raw, col_types)
                        if rc and rc.lower() not in seen_fb:
                            seen_fb.add(rc.lower())
                            fallback_candidates.append(rc)
                    for c_raw in _sorted_array_family("postSinrPerUe"):
                        rc = _resolve_col_name(c_raw, col_types)
                        if rc and rc.lower() not in seen_fb:
                            seen_fb.add(rc.lower())
                            secondary_fallback_candidates.append(rc)

        ts_col = "ts_epoch_ms" if "ts_epoch_ms" in col_types else ("radio_slot" if "radio_slot" in col_types else "file_row_id")
        wall_expr = "CAST(wall_time_hms AS VARCHAR)" if "wall_time_hms" in col_types else (
            "CAST(uwTime AS VARCHAR)" if "uwTime" in col_types else "''"
        )
        radio_expr = "CAST(radio_time_label AS VARCHAR)" if "radio_time_label" in col_types else (
            "CASE WHEN frmNum IS NOT NULL THEN CONCAT('SFN ', CAST(frmNum AS VARCHAR)) ELSE '' END"
            if "frmNum" in col_types
            else "''"
        )
        cell_expr = "CAST(cell_key AS VARCHAR)" if "cell_key" in col_types else "''"
        crnti_expr = "TRY_CAST(crnti AS BIGINT)" if "crnti" in col_types else "NULL"
        ambr_expr = "CAST(ambr AS VARCHAR)" if "ambr" in col_types else "''"

        def _evaluate_candidate_metric(cand_m: str) -> dict[str, Any] | None:
            is_dbm_c = _detect_is_dbm(rt, cand_m, view, None)
            sent_c = _get_sentinels_set(rt, cand_m, view)
            pol_c = rt.catalog.get_metric_polarity_and_deadband(cand_m, source_type=st, mode="changepoint")
            if direction == "drop":
                pref_sign = -1
            elif direction == "spike":
                pref_sign = 1
            elif pol_c["better_direction"] == "HIGHER_IS_BETTER":
                pref_sign = -1
            elif pol_c["better_direction"] == "LOWER_IS_BETTER":
                pref_sign = 1
            else:
                pref_sign = 0

            mq = sql_ident(cand_m)
            tsq = sql_ident(ts_col)
            prov_sel_c = ", ".join(build_provenance_select_exprs(col_types.keys()))
            rows = con.execute(
                f"""
                SELECT TRY_CAST({tsq} AS DOUBLE), {wall_expr}, {radio_expr}, {cell_expr}, {crnti_expr}, {ambr_expr}, TRY_CAST({mq} AS DOUBLE), {prov_sel_c}
                FROM {view}
                WHERE ({clean_where}) AND {mq} IS NOT NULL AND {tsq} IS NOT NULL
                ORDER BY TRY_CAST({tsq} AS DOUBLE) ASC
                """
            ).fetchall()

            ts_l: list[float] = []
            wall_l: list[str] = []
            radio_l: list[str] = []
            cell_l: list[str] = []
            crnti_l: list[int | None] = []
            ct_l: list[Any] = []
            ptr_l: list[Any] = []
            file_idx_map_c: dict[str, int] = {}
            cell_set: set[str] = set()
            crnti_set: set[int] = set()
            ambr_set: set[str] = set()
            y_l: list[float] = []
            for row in rows:
                r_ts, r_wall, r_rad, r_cell, r_crnti, r_ambr, r_y = row[:7]
                if r_ts is None or r_y is None:
                    continue
                fy = float(r_y)
                if not math.isfinite(fy) or (sent_c and fy in sent_c):
                    continue
                if is_dbm_c and not (LINEAR_POWER_MIN_DBM <= fy <= LINEAR_POWER_MAX_DBM):
                    continue
                ts_l.append(float(r_ts))
                wall_l.append(str(r_wall or "").strip())
                radio_l.append(str(r_rad or "").strip())
                ck_s = str(r_cell or "").strip()
                cell_l.append(ck_s)
                if ck_s:
                    cell_set.add(ck_s)
                uid_val: int | None = None
                if r_crnti is not None:
                    try:
                        uid_val = int(r_crnti)
                        crnti_set.add(uid_val)
                    except (TypeError, ValueError):
                        uid_val = None
                crnti_l.append(uid_val)
                if r_ambr and str(r_ambr).strip() and str(r_ambr).upper() != "UNKNOWN":
                    ambr_set.add(str(r_ambr).strip())
                y_l.append(fy)
                ct_r, ptr_r = extract_provenance_from_tuple(row[7:], file_idx_map_c)
                ct_l.append(ct_r)
                ptr_l.append(ptr_r)

            if len(y_l) < 4:
                return None
            cp_i, cp_sc = _detect_optimal_changepoint_idx(y_l, min_seg=min_seg, preferred_sign=pref_sign)
            ref_y = y_l[:cp_i]
            anom_y = y_l[cp_i:]
            if not ref_y or not anom_y:
                return None
            vb_c, p50_b = _summarize_group(ref_y, is_dbm=is_dbm_c)
            va_c, p50_a = _summarize_group(anom_y, is_dbm=is_dbm_c)
            cd_c = _fast_cliffs_delta(ref_y, anom_y)
            ev_c = rt.catalog.evaluate_metric_shift(cand_m, vb_c, va_c, cliffs_delta=cd_c, source_type=st, mode="changepoint")
            ev_v = str(ev_c.get("verdict") or "NEGLIGIBLE_DRIFT")
            v_tier = 2 if ev_v == "DEGRADED" else (1 if ev_v in ("IMPROVED", "NEUTRAL_STATE_SHIFT") else 0)
            ev_db = float(ev_c.get("deadband") or 0.0)
            ev_rel = bool(ev_c.get("relative_deadband"))
            eff_d = (abs(va_c - vb_c) / max(abs(vb_c), 1e-9)) if ev_rel else abs(va_c - vb_c)
            norm_mag = (eff_d / ev_db) if ev_db > 0.0 else abs(va_c - vb_c)
            cand_rank = (v_tier, round(norm_mag, 6), abs(va_c - vb_c), cp_sc)

            # V-72 (J4 多用户单 UE 变点防稀释): 当数据含 2..16 个独立 CRNTI 且未开启单终端接力时，逐 CRNTI 执行变点扫描；
            # OPT-16: 当 treat_crntis_as_single_ue=True 时，跳过按 CRNTI 拆分与 per_crnti_promoted，保留全局 ts_epoch_ms 串联时间轴并追踪跨 CRNTI 切换跳变。
            all_crntis_sorted = sorted(crnti_set)
            per_crnti_anomalies: list[dict[str, Any]] = []
            per_crnti_series: list[tuple[str, str, list[float], list[float], list[Any], list[Any]]] = []
            per_crnti_promoted = False
            all_crntis_stable_override = False
            eff_crntis = all_crntis_sorted[:16] if single_ue_stitch else all_crntis_sorted[:8]
            crnti_handoff_events: list[dict[str, Any]] = []
            t0_coincides_with_crnti_handoff = False
            t0_handoff_transition: dict[str, Any] | None = None

            if single_ue_stitch:
                crnti_handoff_events = _detect_crnti_handoff_events(
                    ts_l, wall_l, radio_l, crnti_l, y_l, cell_l=cell_l, is_dbm=is_dbm_c, overlap_tol_ms=300
                )
                near_ho = [
                    ev
                    for ev in crnti_handoff_events
                    if abs(int(ev["idx"]) - int(cp_i)) <= 2
                    or abs(float(ev["ts_epoch_ms"]) - float(ts_l[cp_i])) <= 350.0
                ]
                if near_ho:
                    near_ho.sort(key=lambda e: (abs(int(e["idx"]) - int(cp_i)), -abs(float(e["jump_delta"]))))
                    t0_handoff_transition = dict(near_ho[0])
                    t0_coincides_with_crnti_handoff = True
            elif 2 <= len(all_crntis_sorted) <= 16:
                by_ue: dict[int, tuple[list[float], list[str], list[str], list[float], list[Any], list[Any]]] = {}
                for _ts, _w, _rad, _uid, _y, _ct, _ptr in zip(ts_l, wall_l, radio_l, crnti_l, y_l, ct_l, ptr_l):
                    if _uid is None:
                        continue
                    b_u = by_ue.setdefault(_uid, ([], [], [], [], [], []))
                    b_u[0].append(_ts)
                    b_u[1].append(_w)
                    b_u[2].append(_rad)
                    b_u[3].append(_y)
                    b_u[4].append(_ct)
                    b_u[5].append(_ptr)

                ue_scan_all: list[dict[str, Any]] = []
                for uid in all_crntis_sorted:
                    if uid not in by_ue:
                        continue
                    u_ts, u_wall, u_rad, u_y, u_ct, u_ptr = by_ue[uid]
                    if len(u_ts) >= 2 and len(per_crnti_series) < 8:
                        per_crnti_series.append((f"crnti_{uid}_{cand_m}", f"CRNTI={uid}", u_ts, u_y, u_ct, u_ptr))
                    if len(u_y) < 4:
                        continue
                    u_cp, u_sc = _detect_optimal_changepoint_idx(u_y, min_seg=min_seg, preferred_sign=pref_sign)
                    u_ref_y = u_y[:u_cp]
                    u_anom_y = u_y[u_cp:]
                    if not u_ref_y or not u_anom_y:
                        continue
                    u_vb, u_p50_b = _summarize_group(u_ref_y, is_dbm=is_dbm_c)
                    u_va, u_p50_a = _summarize_group(u_anom_y, is_dbm=is_dbm_c)
                    u_cd = _fast_cliffs_delta(u_ref_y, u_anom_y)
                    u_ev = rt.catalog.evaluate_metric_shift(
                        cand_m, u_vb, u_va, cliffs_delta=u_cd, source_type=st, mode="changepoint"
                    )
                    u_v = str(u_ev.get("verdict") or "NEGLIGIBLE_DRIFT")
                    u_tier = 2 if u_v == "DEGRADED" else (1 if u_v in ("IMPROVED", "NEUTRAL_STATE_SHIFT") else 0)
                    u_db = float(u_ev.get("deadband") or 0.0)
                    u_rel = bool(u_ev.get("relative_deadband"))
                    u_eff_d = (abs(u_va - u_vb) / max(abs(u_vb), 1e-9)) if u_rel else abs(u_va - u_vb)
                    u_norm = (u_eff_d / u_db) if u_db > 0.0 else abs(u_va - u_vb)
                    u_rank = (u_tier, round(u_norm, 6), abs(u_va - u_vb), u_sc)
                    u_t0_ts = float(u_ts[u_cp])
                    u_t0_wall = (u_wall[u_cp] or None) or _utc_hms_from_epoch_ms(u_t0_ts)
                    u_t0_rad = u_rad[u_cp] or None
                    u_ref_w = (u_wall[0], u_wall[max(0, u_cp - 1)]) if (u_wall[0] and u_wall[max(0, u_cp - 1)]) else None
                    u_anom_w = (u_wall[u_cp], u_wall[-1]) if (u_wall[u_cp] and u_wall[-1]) else None
                    ue_scan_all.append(
                        {
                            "crnti": uid,
                            "metric": cand_m,
                            "verdict": u_v,
                            "norm_mag": u_norm,
                            "rank": u_rank,
                            "t0_ts_ms": u_t0_ts,
                            "t0_wall_hms": u_t0_wall,
                            "t0_sfn_slot": u_t0_rad,
                            "ref_wall_range": list(u_ref_w) if u_ref_w else None,
                            "anom_wall_range": list(u_anom_w) if u_anom_w else None,
                            "val_before": round(u_vb, 4),
                            "val_after": round(u_va, 4),
                            "delta": round(u_va - u_vb, 4),
                            "abs_delta": round(abs(u_va - u_vb), 4),
                            "cliffs_delta": round(u_cd, 4),
                            "n_ref": len(u_ref_y),
                            "n_anom": len(u_anom_y),
                            "_raw": {
                                "ts_list": u_ts,
                                "wall_list": u_wall,
                                "radio_list": u_rad,
                                "y_list": u_y,
                                "csv_times": u_ct,
                                "pointers": u_ptr,
                                "cp_idx": u_cp,
                                "cp_score": u_sc,
                                "ref_y": u_ref_y,
                                "anom_y": u_anom_y,
                                "val_before": u_vb,
                                "val_after": u_va,
                                "p50_before": u_p50_b,
                                "p50_after": u_p50_a,
                                "cliffs_delta": u_cd,
                                "shift_eval": u_ev,
                            },
                        }
                    )

                anom_ues = sorted(
                    [u for u in ue_scan_all if u["verdict"] != "NEGLIGIBLE_DRIFT"],
                    key=lambda x: x["rank"],
                    reverse=True,
                )
                for u in anom_ues:
                    per_crnti_anomalies.append(
                        {k: v for k, v in u.items() if k not in ("_raw", "rank", "norm_mag")}
                    )

                if anom_ues:
                    best_ue = anom_ues[0]
                    pooled_missed = ev_v == "NEGLIGIBLE_DRIFT"
                    has_flat_peer = any(
                        u_item["crnti"] != best_ue["crnti"]
                        and (
                            u_item["verdict"] == "NEGLIGIBLE_DRIFT"
                            or abs(u_item["delta"]) < 0.4 * max(abs(best_ue["delta"]), 1e-9)
                        )
                        for u_item in ue_scan_all
                    )
                    pooled_masked = (
                        best_ue["verdict"] == "DEGRADED"
                        and has_flat_peer
                        and (
                            best_ue["norm_mag"] > norm_mag * 1.20
                            or abs(best_ue["delta"]) > abs(va_c - vb_c) * 1.20
                            or abs(best_ue["cliffs_delta"]) > abs(cd_c) + 0.15
                        )
                    )
                    if pooled_missed or pooled_masked:
                        raw_u = best_ue["_raw"]
                        ts_l = raw_u["ts_list"]
                        wall_l = raw_u["wall_list"]
                        radio_l = raw_u["radio_list"]
                        y_l = raw_u["y_list"]
                        ct_l = raw_u["csv_times"]
                        ptr_l = raw_u["pointers"]
                        cp_i = raw_u["cp_idx"]
                        cp_sc = raw_u["cp_score"]
                        ref_y = raw_u["ref_y"]
                        anom_y = raw_u["anom_y"]
                        vb_c = raw_u["val_before"]
                        va_c = raw_u["val_after"]
                        p50_b = raw_u["p50_before"]
                        p50_a = raw_u["p50_after"]
                        cd_c = raw_u["cliffs_delta"]
                        ev_c = raw_u["shift_eval"]
                        cand_rank = best_ue["rank"]
                        eff_crntis = [int(best_ue["crnti"])]
                        per_crnti_promoted = True
                elif len(ue_scan_all) >= 2:
                    # OPT-16_3: 多用户并发 CDT 模式下逐 CRNTI 全部平稳 (NEGLIGIBLE_DRIFT)，
                    # 强制覆盖混池伪变点为 NEGLIGIBLE_DRIFT / NO_SIGNIFICANT_MUTATION，严禁产出伪拐点图！
                    ev_c = dict(ev_c)
                    ev_c["verdict"] = "NEGLIGIBLE_DRIFT"
                    ev_c["pooled_overridden_by_per_crnti_stability"] = True
                    cand_rank = (0, 0.0, abs(va_c - vb_c), cp_sc)
                    all_crntis_stable_override = True

            return {
                "rank": cand_rank,
                "metric": cand_m,
                "is_dbm": is_dbm_c,
                "ts_list": ts_l,
                "wall_list": wall_l,
                "radio_list": radio_l,
                "csv_times": ct_l,
                "pointers": ptr_l,
                "file_idx_map": file_idx_map_c,
                "cell_keys": sorted(cell_set)[:8],
                "crntis": eff_crntis,
                "all_crntis": all_crntis_sorted[:16],
                "ambrs": sorted(ambr_set)[:8],
                "y_list": y_l,
                "cp_idx": cp_i,
                "cp_score": cp_sc,
                "ref_y": ref_y,
                "anom_y": anom_y,
                "val_before": vb_c,
                "val_after": va_c,
                "p50_before": p50_b,
                "p50_after": p50_a,
                "cliffs_delta": cd_c,
                "shift_eval": ev_c,
                "per_crnti_anomalies": per_crnti_anomalies,
                "per_crnti_series": per_crnti_series,
                "per_crnti_promoted": per_crnti_promoted,
                "all_crntis_stable_override": all_crntis_stable_override,
                "crnti_handoff_events": crnti_handoff_events,
                "t0_coincides_with_crnti_handoff": t0_coincides_with_crnti_handoff,
                "t0_handoff_transition": t0_handoff_transition,
            }

        best_bundle: dict[str, Any] | None = None
        for cand_m in primary_candidates:
            b = _evaluate_candidate_metric(cand_m)
            if b is not None and (best_bundle is None or b["rank"] > best_bundle["rank"]):
                best_bundle = b

        for fb_tier in (fallback_candidates, secondary_fallback_candidates):
            if fb_tier and (best_bundle is None or best_bundle["shift_eval"]["verdict"] == "NEGLIGIBLE_DRIFT"):
                for cand_m in fb_tier:
                    b = _evaluate_candidate_metric(cand_m)
                    if b is None:
                        continue
                    if best_bundle is None:
                        best_bundle = b
                    elif b["shift_eval"]["verdict"] != "NEGLIGIBLE_DRIFT" and b["rank"] > best_bundle["rank"]:
                        best_bundle = b

        if best_bundle is None:
            raise ValueError(f"anchor_anomaly_window 在视图 {view} 中未找到足够有效样本（metric={real_metric}）")

        m_best = best_bundle["metric"]
        ts_list = best_bundle["ts_list"]
        wall_list = best_bundle["wall_list"]
        radio_list = best_bundle["radio_list"]
        cp_idx = best_bundle["cp_idx"]
        t0_ms = ts_list[cp_idx]
        t0_wall = wall_list[cp_idx] or None
        t0_rad = radio_list[cp_idx] or None
        ref_w_start = wall_list[0] or ""
        ref_w_end = wall_list[max(0, cp_idx - 1)] or ""
        anom_w_start = wall_list[cp_idx] or ""
        anom_w_end = wall_list[-1] or ""

        anchor = ContrastAnchor(
            anchor_id=f"anc_{digest[:8]}",
            cell_keys=best_bundle["cell_keys"],
            crntis=best_bundle["crntis"],
            ambrs=best_bundle["ambrs"],
            ref_ts_ms=(float(ts_list[0]), float(ts_list[max(0, cp_idx - 1)])),
            anom_ts_ms=(float(t0_ms), float(ts_list[-1])),
            changepoint_ts_ms=float(t0_ms),
            changepoint_wall_hms=t0_wall,
            changepoint_sfn_slot=t0_rad,
            ref_wall_range=(ref_w_start, ref_w_end) if (ref_w_start and ref_w_end) else None,
            anom_wall_range=(anom_w_start, anom_w_end) if (anom_w_start and anom_w_end) else None,
            trigger_metric=m_best,
        )

        handoff_events: list[dict[str, Any]] = list(best_bundle.get("crnti_handoff_events") or [])
        stitched_crntis: list[int] = list(best_bundle.get("all_crntis") or [])
        t0_coincides_handoff = bool(best_bundle.get("t0_coincides_with_crnti_handoff"))
        t0_handoff_trans: dict[str, Any] | None = best_bundle.get("t0_handoff_transition")

        def _attach_single_ue_meta(
            summary_obj: dict[str, Any],
            claims_obj: dict[str, ClaimableMetric],
            *,
            sample_n: int,
            coincides: bool,
            trans: dict[str, Any] | None,
        ) -> None:
            if not single_ue_stitch:
                return
            claims_obj["$.anchor.crnti_handoff_count"] = _make_claim(
                path="$.anchor.crnti_handoff_count",
                value=len(handoff_events),
                unit="次",
                label="单终端接力跨 CRNTI 切换次数",
                digest=digest,
                sample_size=sample_n,
                coverage_status=cov_status,
            )
            claims_obj["$.anchor.stitched_crnti_count"] = _make_claim(
                path="$.anchor.stitched_crnti_count",
                value=len(stitched_crntis),
                unit="个",
                label="单终端接力串联 CRNTI 数量",
                digest=digest,
                sample_size=sample_n,
                coverage_status=cov_status,
            )
            summary_obj["treat_crntis_as_single_ue"] = True
            summary_obj["stitched_crntis"] = stitched_crntis
            summary_obj["crnti_handoff_events"] = handoff_events
            summary_obj["t0_coincides_with_crnti_handoff"] = bool(coincides)
            summary_obj["t0_handoff_transition"] = trans
            if isinstance(summary_obj.get("anchor"), dict):
                summary_obj["anchor"]["treat_crntis_as_single_ue"] = True
            wl = summary_obj.get("queried_entity_whitelist")
            if isinstance(wl, dict) and handoff_events:
                existing_hms = list(wl.get("wall_time_hms") or [])
                for ev in handoff_events:
                    w_ev = str(ev.get("wall_time_hms") or "").strip()
                    if w_ev and w_ev not in existing_hms:
                        existing_hms.append(w_ev)
                if existing_hms:
                    wl["wall_time_hms"] = existing_hms

        # ── 决策3方案A：细粒度周期性帧内/时隙内结构性突变双模扫描 ────────────
        periodic_res = _scan_periodic_intra_frame_mutation(
            rt,
            con,
            where_raw=where_raw,
            requested_metric=req_metric or m_best,
            anchor=anchor,
            pooled_n_ref=len(best_bundle["ref_y"]),
            pooled_n_anom=len(best_bundle["anom_y"]),
            pooled_delta=(best_bundle["val_after"] - best_bundle["val_before"]),
            pooled_cliffs_delta=best_bundle["cliffs_delta"],
            source_view=view,
            dataset_ids=dataset_ids,
            scs_khz=eff_scs,
            explicit_metric_locked=(req_metric is not None),
        )
        if periodic_res is not None:
            dom_dim = periodic_res["dominant_dim"]
            dom_lbl = periodic_res["dominant_dim_label"]
            co_dims = periodic_res["co_splitting_dims"]
            pairing_lvl = periodic_res["pairing_level"]
            pairing_zh = "时隙内" if pairing_lvl == "intra_slot" else "帧内"
            pm = periodic_res["primary_metric"]
            pm_unit = periodic_res["primary_unit"]
            pm_diff_unit = "dB" if pm_unit.lower() == "dbm" else pm_unit
            ph = periodic_res["primary_hit"]
            sfn_rng = periodic_res["sfn_range"]
            ms_rng = periodic_res["ms_range"]
            wall_rng = periodic_res["wall_range"]

            # 覆盖 anchor 为全窗口元信息（不伪造尾部 N=5 单变点，且 changepoint_wall_hms / changepoint_sfn_slot 必须置 None！）
            sfn_span_txt = f"SFN {sfn_rng[0]}~{sfn_rng[1]}" if sfn_rng else (t0_rad or "")
            periodic_anchor = ContrastAnchor(
                anchor_id=f"anc_{digest[:8]}",
                cell_keys=best_bundle["cell_keys"],
                crntis=best_bundle["crntis"],
                ambrs=best_bundle["ambrs"],
                ref_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                anom_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                changepoint_ts_ms=None,
                changepoint_wall_hms=None,
                changepoint_sfn_slot=None,
                ref_wall_range=wall_rng,
                anom_wall_range=wall_rng,
                trigger_metric=pm,
            )

            p_chart = _emit_periodic_mutation_chart(
                rt,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                metric_name=pm,
                unit=pm_unit,
                dominant_dim=dom_dim,
                dominant_dim_label=dom_lbl,
                pairing_level=pairing_lvl,
                series_entries=periodic_res["series_entries"],
                sfn_range=sfn_rng,
                ms_range=ms_rng,
                paired_count=ph["hit_pairs"],
                total_pairs=ph["total_pairs"],
                persistence_ratio=ph["persistence_ratio"],
                digest=digest,
                x_unit=periodic_res["x_unit"],
                scs_khz=periodic_res.get("scs_khz") or eff_scs,
                file_map=_resolve_probe_file_map(rt, dataset_ids, meta, periodic_res.get("file_idx_map")),
            )
            emitted_p_charts = [p_chart] if p_chart is not None else []
            child_refs, child_ids = _pack_child_chart_refs(emitted_p_charts)

            p_total_rows = int(periodic_res["total_rows"])
            p_claims: dict[str, ClaimableMetric] = {
                "periodic.total_rows": _make_claim(
                    path="periodic.total_rows",
                    value=p_total_rows,
                    unit="条",
                    label=f"周期性{pairing_zh}突变扫描全窗总样本数",
                    digest=digest,
                    sample_size=p_total_rows,
                    coverage_status=cov_status,
                ),
            }
            for am in periodic_res["affected_metrics"]:
                mc = am["metric"]
                zh_m = am["zh_name"]
                u_m = am["unit"]
                du_m = am["diff_unit"]
                p_claims[f"periodic.{mc}.val_hi"] = _make_claim(
                    path=f"periodic.{mc}.val_hi",
                    value=am["val_hi"],
                    unit=u_m,
                    label=f"{zh_m} 高值组 ({dom_dim}={am['g_hi']}) 中心值",
                    digest=digest,
                    sample_size=am["n_hi"],
                    coverage_status=cov_status,
                )
                p_claims[f"periodic.{mc}.val_lo"] = _make_claim(
                    path=f"periodic.{mc}.val_lo",
                    value=am["val_lo"],
                    unit=u_m,
                    label=f"{zh_m} 低值组 ({dom_dim}={am['g_lo']}) 中心值",
                    digest=digest,
                    sample_size=am["n_lo"],
                    coverage_status=cov_status,
                )
                p_claims[f"periodic.{mc}.paired_jump"] = _make_claim(
                    path=f"periodic.{mc}.paired_jump",
                    value=am["paired_jump"],
                    unit=du_m,
                    label=f"{zh_m} {pairing_zh}配对跳变幅度 ({dom_dim}={am['g_hi']} vs {am['g_lo']})",
                    digest=digest,
                    sample_size=am["total_pairs"],
                    coverage_status=cov_status,
                )
                p_claims[f"periodic.{mc}.persistence_pct"] = _make_claim(
                    path=f"periodic.{mc}.persistence_pct",
                    value=round(am["persistence_ratio"] * 100.0, 2),
                    unit="%",
                    label=f"{zh_m} {pairing_zh}突变持续命中率 ({am['hit_pairs']}/{am['total_pairs']})",
                    digest=digest,
                    sample_size=am["total_pairs"],
                    coverage_status=cov_status,
                )

            p_wl = _build_probe_entity_whitelist(
                periodic_anchor,
                resource_ids=periodic_res["distinct_res"],
            )
            if sfn_rng:
                p_wl["frmNum"] = sorted({sfn_rng[0], sfn_rng[1]})
            if periodic_res["distinct_slots"]:
                p_wl["slot_in_frame"] = periodic_res["distinct_slots"]
                p_wl["radio_slot"] = periodic_res["distinct_slots"]
            if periodic_res["distinct_syms"]:
                p_wl[periodic_res["sym_col_name"]] = periodic_res["distinct_syms"]
                p_wl["symIdx"] = periodic_res["distinct_syms"]

            co_txt = f"（与 {', '.join(co_dims)} 同步分裂）" if co_dims else ""
            aff_brief = "；".join(
                f"{am['metric']}: {dom_dim}={am['g_hi']}({am['val_hi']:.2f}{am['unit']}) vs {dom_dim}={am['g_lo']}({am['val_lo']:.2f}{am['unit']}), Δ={am['paired_jump']:.2f}{am['diff_unit']}"
                for am in periodic_res["affected_metrics"][:4]
            )
            dom_ref = sql_col_ref(dom_dim)
            pm_ref = sql_col_ref(pm)
            p_drilldown_candidates: list[dict[str, Any]] = [
                build_drilldown_candidate(
                    kind="periodic_dim_skew",
                    view="v_l1_srs_valid",
                    dimension=dom_dim,
                    metric=pm,
                    suggested_where=f"{dom_ref} = {ph['g_hi']}",
                    reason=(
                        f"周期性{pairing_zh}分裂主维度 {dom_dim}：{dom_dim}={ph['g_hi']}({ph['val_hi']:.2f}{pm_unit}) "
                        f"vs {dom_dim}={ph['g_lo']}({ph['val_lo']:.2f}{pm_unit}), 持续命中率={ph['persistence_ratio'] * 100.0:.1f}%，"
                        f"建议用 run_sql 按 {dom_dim} 分组核查伴随参数与资源配置"
                    ),
                    suggested_sql_hint=f"SELECT {dom_ref}, COUNT(*), AVG({pm_ref}) FROM v_l1_srs_valid GROUP BY 1",
                )
            ]
            for cdim in co_dims[:2]:
                cdim_ref = sql_col_ref(str(cdim))
                p_drilldown_candidates.append(
                    build_drilldown_candidate(
                        kind="periodic_co_dim",
                        view="v_l1_srs_valid",
                        dimension=str(cdim),
                        metric=pm,
                        suggested_where=f"{dom_ref} IN ({ph['g_hi']}, {ph['g_lo']})",
                        reason=(
                            f"周期性分裂伴随耦合维度 {cdim} 与主维度 {dom_dim} 同步分裂，"
                            f"建议用 run_sql 按 ({dom_dim}, {cdim}) 联合交叉分组验证因果归属"
                        ),
                        suggested_sql_hint=f"SELECT {dom_ref}, {cdim_ref}, COUNT(*), AVG({pm_ref}) FROM v_l1_srs_valid GROUP BY 1, 2",
                    )
                )
            p_dd_hl = format_drilldown_highlights(p_drilldown_candidates, max_items=3)
            hl_p = (
                f"检测到周期性{pairing_zh}结构性突变（PERIODIC_INTRA_FRAME_MUTATION，非单次阶跃变点）："
                f"主突变维度 {dom_lbl}{co_txt}，覆盖 {sfn_span_txt or '全窗'}（共 {p_total_rows} 条样本），"
                f"配对持续性 {ph['hit_pairs']}/{ph['total_pairs']} ({ph['persistence_ratio'] * 100.0:.1f}%)。"
                f"关键指标分裂：{aff_brief}。"
                + (f" {p_dd_hl}" if p_dd_hl else "")
            )
            periodic_payload = {
                "dominant_dim": dom_dim,
                "dominant_dim_label": dom_lbl,
                "co_splitting_dims": co_dims,
                "pairing_level": pairing_lvl,
                "primary_metric": pm,
                "primary_unit": pm_unit,
                "sfn_range": list(sfn_rng) if sfn_rng else None,
                "wall_range": list(wall_rng) if wall_rng else None,
                "ms_range": list(ms_rng) if ms_rng else None,
                "g_hi": ph["g_hi"],
                "g_lo": ph["g_lo"],
                "val_hi": round(ph["val_hi"], 4),
                "val_lo": round(ph["val_lo"], 4),
                "paired_jump": ph["paired_jump"],
                "hit_pairs": ph["hit_pairs"],
                "total_pairs": ph["total_pairs"],
                "total_rows": p_total_rows,
                "persistence_ratio": ph["persistence_ratio"],
                "group_stats": ph["group_stats"],
                "affected_metrics": periodic_res["affected_metrics"],
            }
            summary_p = {
                "op": "anchor_anomaly_window",
                "mutation_regime": "PERIODIC_INTRA_FRAME_MUTATION",
                "view": "v_l1_srs_valid",
                "requested_view": view,
                "metric": pm,
                "unit": pm_unit,
                "diff_unit": pm_diff_unit,
                "anchor": periodic_anchor.model_dump(),
                "periodic_mutation": periodic_payload,
                "queried_entity_whitelist": p_wl,
                "n_ref": ph["n_lo"],
                "n_anom": ph["n_hi"],
                "total_rows": p_total_rows,
                "val_before": round(ph["val_lo"], 4),
                "val_after": round(ph["val_hi"], 4),
                "delta": round(ph["paired_jump"], 4),
                "cliffs_delta": round(ph["persistence_ratio"], 4),
                "shift_eval": {
                    "verdict": "PERIODIC_MUTATION",
                    "detail": f"{pairing_zh}周期性结构突变 ({dom_dim}={ph['g_hi']} vs {ph['g_lo']})",
                },
                "drilldown_candidates": p_drilldown_candidates,
                "next_mining_leads": build_drilldown_next_mining_leads(p_drilldown_candidates, max_items=3),
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            }
            _attach_single_ue_meta(summary_p, p_claims, sample_n=p_total_rows, coincides=False, trans=None)
            return rt.register_artifact(
                tool_name="stat_tool",
                op="anchor_anomaly_window",
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                grain=DrillLevel.RESOURCE,
                coverage_status=cov_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="anchor_anomaly_window",
                    dataset_ids=dataset_ids,
                    metrics=[pm],
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    drill_level=DrillLevel.RESOURCE,
                    scope=scope,
                ),
                row_count=p_total_rows,
                brief_highlights=hl_p,
                summary_dict=summary_p,
                claimable_metrics=p_claims,
                limitations=limitations,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        unit = _clean_display_unit(_get_field_unit_safe(rt, m_best, view)) or ("dBm" if best_bundle["is_dbm"] else "")
        diff_unit = "dB" if unit.lower() == "dbm" else unit
        zh = rt.catalog.get_semantic_card(m_best, st).get("zh_name") or m_best
        vb = best_bundle["val_before"]
        va = best_bundle["val_after"]
        delta = va - vb
        n_ref = len(best_bundle["ref_y"])
        n_anom = len(best_bundle["anom_y"])
        n_tot = n_ref + n_anom

        # ── Issue 2 (V-70) + D3 (TRANSIENT_BURST) + OPT16_3 (逐 CRNTI 平稳覆盖) ──
        ev_best = best_bundle["shift_eval"]
        ev_db = float(ev_best.get("deadband") or 0.0)
        ev_rel = bool(ev_best.get("relative_deadband"))
        eff_mag = (abs(delta) / max(abs(vb), 1e-9)) if ev_rel else abs(delta)
        exceeds_deadband = (eff_mag >= ev_db) if ev_db > 0.0 else (abs(delta) > 1e-12)
        below_half_deadband = ev_db > 0.0 and eff_mag < 0.5 * ev_db
        is_edge_split_nm = min(n_ref, n_anom) <= max(10, int(0.08 * n_tot))
        all_crntis_stable = bool(best_bundle.get("all_crntis_stable_override"))
        is_no_significant_mutation = all_crntis_stable or (
            ev_best.get("verdict") == "NEGLIGIBLE_DRIFT"
            and not exceeds_deadband
            and (abs(float(best_bundle["cliffs_delta"])) < 0.45 or below_half_deadband or is_edge_split_nm)
        )
        bundle_file_map = _resolve_probe_file_map(rt, dataset_ids, meta, best_bundle.get("file_idx_map"))
        bundle_ct = best_bundle.get("csv_times")
        bundle_ptr = best_bundle.get("pointers")

        if is_no_significant_mutation:
            full_wall_range = (wall_list[0], wall_list[-1]) if (wall_list and wall_list[0] and wall_list[-1]) else None
            no_mut_anchor = ContrastAnchor(
                anchor_id=f"anc_{digest[:8]}",
                cell_keys=best_bundle["cell_keys"],
                crntis=best_bundle["crntis"],
                ambrs=best_bundle["ambrs"],
                ref_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                anom_ts_ms=(float(ts_list[0]), float(ts_list[-1])),
                changepoint_ts_ms=None,
                changepoint_wall_hms=None,
                changepoint_sfn_slot=None,
                ref_wall_range=full_wall_range,
                anom_wall_range=full_wall_range,
                trigger_metric=m_best,
            )
            is_short_nm = ts_col == "ts_epoch_ms" and bool(ts_list) and (max(ts_list) - min(ts_list)) < 5000.0
            if ts_col == "ts_epoch_ms" and ts_list and (is_short_nm or not full_wall_range or full_wall_range[0] == full_wall_range[1]):
                span_lbl = f"{_fmt_epoch_ms_hms(min(ts_list))}~{_fmt_epoch_ms_hms(max(ts_list))}"
            elif full_wall_range:
                span_lbl = f"{full_wall_range[0]}~{full_wall_range[1]}"
            else:
                span_lbl = "全窗"

            # D3: 落入无持续阶跃时追加 O(N) 鲁棒脉冲扫描（多用户 CDT 全员平稳场景不按混池误判脉冲）
            burst_res = (
                None
                if all_crntis_stable
                else detect_transient_burst(
                    ts_list,
                    wall_list,
                    best_bundle["y_list"],
                    deadband=ev_db,
                    relative_deadband=ev_rel,
                    ts_is_epoch_ms=(ts_col == "ts_epoch_ms"),
                )
            )
            if burst_res is not None:
                burst_chart = _emit_anchor_chart(
                    rt,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    metric_name=m_best,
                    unit=unit,
                    xs_wall=[w or f"#{i}" for i, w in enumerate(wall_list)],
                    ys=best_bundle["y_list"],
                    anchor=no_mut_anchor,
                    digest=digest,
                    xs_ts_ms=ts_list,
                    no_mutation=True,
                    delta_val=burst_res["burst_peak_delta"],
                    diff_unit=diff_unit,
                    scs_khz=eff_scs,
                    crnti_handoff_events=handoff_events if single_ue_stitch else None,
                    csv_times=bundle_ct,
                    pointers=bundle_ptr,
                    file_map=bundle_file_map,
                    transient_burst=burst_res,
                )
                child_refs_b, child_ids_b = _pack_child_chart_refs([burst_chart] if burst_chart is not None else [])
                tb_claims, hl_tb = build_transient_burst_claims_and_highlight(
                    metric=m_best,
                    zh_name=zh,
                    unit=unit,
                    diff_unit=diff_unit,
                    span_lbl=span_lbl,
                    n_tot=n_tot,
                    digest=digest,
                    cov_status=cov_status,
                    burst_res=burst_res,
                    single_ue_stitch=single_ue_stitch,
                    stitched_crnti_cnt=len(stitched_crntis),
                    handoff_cnt=len(handoff_events),
                )
                tb_wl = _build_probe_entity_whitelist(
                    no_mut_anchor,
                    extra_crntis=best_bundle.get("all_crntis"),
                    extra_wall_hms=list(burst_res.get("burst_wall_hms_list") or []) + list(burst_res.get("burst_wall_times") or []),
                )
                summary_tb = {
                    "op": "anchor_anomaly_window",
                    "mutation_regime": "TRANSIENT_BURST",
                    "view": view,
                    "metric": m_best,
                    "unit": unit,
                    "diff_unit": diff_unit,
                    "anchor": no_mut_anchor.model_dump(),
                    "queried_entity_whitelist": tb_wl,
                    "transient_burst": burst_res,
                    "baseline_p50": burst_res["baseline_p50"],
                    "burst_peak": burst_res["burst_peak"],
                    "burst_count": burst_res["burst_count"],
                    "burst_wall_times": burst_res["burst_wall_times"],
                    "n_ref": n_ref,
                    "n_anom": n_anom,
                    "val_before": round(vb, 4),
                    "val_after": round(va, 4),
                    "delta": round(delta, 4),
                    "cliffs_delta": round(best_bundle["cliffs_delta"], 4),
                    "shift_eval": ev_best,
                    "drilldown_candidates": [],
                    "child_chart_refs": child_refs_b,
                    "child_chart_artifact_ids": child_ids_b,
                    "chart_artifact_ids": child_ids_b,
                }
                _attach_single_ue_meta(summary_tb, tb_claims, sample_n=n_tot, coincides=False, trans=None)
                return rt.register_artifact(
                    tool_name="stat_tool",
                    op="anchor_anomaly_window",
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    grain=DrillLevel.CELL,
                    coverage_status=cov_status,
                    query_fingerprint=qfp,
                    semantic_fingerprint=compute_semantic_fingerprint(
                        tool_name="stat_tool",
                        op="anchor_anomaly_window",
                        dataset_ids=dataset_ids,
                        metrics=[m_best],
                        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                        drill_level=DrillLevel.CELL,
                        scope=scope,
                    ),
                    row_count=n_tot,
                    brief_highlights=hl_tb,
                    summary_dict=summary_tb,
                    claimable_metrics=tb_claims,
                    limitations=limitations,
                    latency_ms=(time.perf_counter() - t0) * 1000.0,
                )

            per_crnti_series_nm = list(best_bundle.get("per_crnti_series") or [])
            emitted_nm_charts: list[ToolArtifact] = []
            if all_crntis_stable and len(per_crnti_series_nm) >= 2:
                x_unit_nm: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
                ue_stab_chart = _emit_multi_series_anchor_chart(
                    rt,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    op_tag=f"anchor_{m_best}_by_crnti_stability",
                    title=f"分 CRNTI {zh} ({m_best}) 全窗平稳时序图（逐用户均无显著突变）",
                    y_axis_name=zh,
                    unit=unit,
                    series_entries=per_crnti_series_nm,
                    anchor=no_mut_anchor,
                    digest=digest,
                    metrics=[m_best],
                    x_unit=x_unit_nm,
                    drill_level=DrillLevel.SEGMENT,
                    scs_khz=eff_scs,
                    file_map=bundle_file_map,
                )
                if ue_stab_chart is not None:
                    emitted_nm_charts.append(ue_stab_chart)
            if not emitted_nm_charts:
                chart_art = _emit_anchor_chart(
                    rt,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    metric_name=m_best,
                    unit=unit,
                    xs_wall=[w or f"#{i}" for i, w in enumerate(wall_list)],
                    ys=best_bundle["y_list"],
                    anchor=no_mut_anchor,
                    digest=digest,
                    xs_ts_ms=ts_list,
                    no_mutation=True,
                    delta_val=delta,
                    diff_unit=diff_unit,
                    scs_khz=eff_scs,
                    crnti_handoff_events=handoff_events if single_ue_stitch else None,
                    csv_times=bundle_ct,
                    pointers=bundle_ptr,
                    file_map=bundle_file_map,
                )
                if chart_art is not None:
                    emitted_nm_charts.append(chart_art)
            child_refs, child_ids = _pack_child_chart_refs(emitted_nm_charts)

            overall_val, _ = _summarize_group(best_bundle["y_list"], is_dbm=best_bundle["is_dbm"])
            ref_lbl_nm = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "前段"
            anom_lbl_nm = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "后段"
            nm_claims: dict[str, ClaimableMetric] = {
                f"anchor.{m_best}.overall_val": _make_claim(
                    path=f"anchor.{m_best}.overall_val",
                    value=round(overall_val, 4),
                    unit=unit,
                    label=f"{zh} 全窗平稳中心值 ({span_lbl})",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.ref_val": _make_claim(
                    path=f"anchor.{m_best}.ref_val",
                    value=round(vb, 4),
                    unit=unit,
                    label=f"{zh} 前段基线窗均值/P50 ({ref_lbl_nm})",
                    digest=digest,
                    sample_size=n_ref,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.anom_val": _make_claim(
                    path=f"anchor.{m_best}.anom_val",
                    value=round(va, 4),
                    unit=unit,
                    label=f"{zh} 后段对比窗均值/P50 ({anom_lbl_nm})",
                    digest=digest,
                    sample_size=n_anom,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.delta": _make_claim(
                    path=f"anchor.{m_best}.delta",
                    value=round(delta, 4),
                    unit=diff_unit,
                    label=f"{zh} 全窗最大分段差值 (未超工程死区)",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.abs_delta": _make_claim(
                    path=f"anchor.{m_best}.abs_delta",
                    value=round(abs(delta), 4),
                    unit=diff_unit,
                    label=f"{zh} 全窗最大绝对波动幅度 (未超工程死区)",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
                f"anchor.{m_best}.cliffs_delta": _make_claim(
                    path=f"anchor.{m_best}.cliffs_delta",
                    value=round(best_bundle["cliffs_delta"], 4),
                    unit="",
                    label=f"{zh} Cliff's delta 效应量",
                    digest=digest,
                    sample_size=n_tot,
                    coverage_status=cov_status,
                ),
            }

            nm_wl = _build_probe_entity_whitelist(
                no_mut_anchor, extra_crntis=best_bundle.get("all_crntis")
            )
            sfn_nums_nm: list[int] = []
            for rl in (radio_list[0] if radio_list else "", radio_list[-1] if radio_list else ""):
                m_sfn_nm = re.search(r"SFN\s*(\d+)", str(rl or ""), re.IGNORECASE)
                if m_sfn_nm:
                    sfn_nums_nm.append(int(m_sfn_nm.group(1)))
            if sfn_nums_nm:
                nm_wl["frmNum"] = sorted(set(sfn_nums_nm))

            hl_nm = (
                f"经逐 CRNTI 多用户独立扫描，所有并发用户均平稳无显著突变"
                if all_crntis_stable
                else "经单变点及周期性帧内/时隙内双模扫描，全窗平稳无显著突变"
            ) + (
                f"（NO_SIGNIFICANT_MUTATION / NEGLIGIBLE_DRIFT，{zh}({m_best}) 全窗={overall_val:.2f}{unit}，"
                f"W_ref={vb:.2f}{unit} (n={n_ref}) → W_anom={va:.2f}{unit} (n={n_anom})，"
                f"Δ={delta:+.2f}{diff_unit}，Cliff's δ={best_bundle['cliffs_delta']:+.3f}，未超工程死区）。"
            )
            if single_ue_stitch:
                hl_nm = f"{hl_nm} 单终端接力模式已串联 {len(stitched_crntis)} 个 CRNTI（共 {len(handoff_events)} 次切换）。"
            summary_nm = {
                "op": "anchor_anomaly_window",
                "mutation_regime": "NO_SIGNIFICANT_MUTATION",
                "view": view,
                "metric": m_best,
                "unit": unit,
                "diff_unit": diff_unit,
                "anchor": no_mut_anchor.model_dump(),
                "queried_entity_whitelist": nm_wl,
                "all_crntis_stable_override": all_crntis_stable,
                "n_ref": n_ref,
                "n_anom": n_anom,
                "overall_val": round(overall_val, 4),
                "val_before": round(vb, 4),
                "val_after": round(va, 4),
                "delta": round(delta, 4),
                "cliffs_delta": round(best_bundle["cliffs_delta"], 4),
                "shift_eval": ev_best,
                "drilldown_candidates": [],
                "child_chart_refs": child_refs,
                "child_chart_artifact_ids": child_ids,
                "chart_artifact_ids": child_ids,
            }
            _attach_single_ue_meta(summary_nm, nm_claims, sample_n=n_tot, coincides=False, trans=None)
            return rt.register_artifact(
                tool_name="stat_tool",
                op="anchor_anomaly_window",
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                grain=DrillLevel.CELL,
                coverage_status=cov_status,
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="stat_tool",
                    op="anchor_anomaly_window",
                    dataset_ids=dataset_ids,
                    metrics=[m_best],
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    drill_level=DrillLevel.CELL,
                    scope=scope,
                ),
                row_count=n_tot,
                brief_highlights=hl_nm,
                summary_dict=summary_nm,
                claimable_metrics=nm_claims,
                limitations=limitations,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )

        chart_art = _emit_anchor_chart(
            rt,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            metric_name=m_best,
            unit=unit,
            xs_wall=[w or f"#{i}" for i, w in enumerate(wall_list)],
            ys=best_bundle["y_list"],
            anchor=anchor,
            digest=digest,
            xs_ts_ms=ts_list,
            scs_khz=eff_scs,
            crnti_handoff_events=handoff_events if single_ue_stitch else None,
            csv_times=bundle_ct,
            pointers=bundle_ptr,
            file_map=bundle_file_map,
        )
        emitted_charts: list[ToolArtifact] = [chart_art] if chart_art is not None else []

        # V-72 (J4 多用户): 若检测到逐 CRNTI 异常且存在 ≥2 个 CRNTI 曲线，补发分 CRNTI 多曲线时序对比图
        per_crnti_anoms: list[dict[str, Any]] = list(best_bundle.get("per_crnti_anomalies") or [])
        per_crnti_series: list[tuple[Any, ...]] = list(best_bundle.get("per_crnti_series") or [])
        if per_crnti_anoms and len(per_crnti_series) >= 2:
            x_unit_ue: Literal["slot", "epoch_ms"] = "epoch_ms" if ts_col == "ts_epoch_ms" else "slot"
            t0_sfx_ue = f"（t0={t0_wall}）" if t0_wall else ""
            ue_chart = _emit_multi_series_anchor_chart(
                rt,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                op_tag=f"anchor_{m_best}_by_crnti",
                title=f"分 CRNTI {zh} ({m_best}) 变点对比时序图{t0_sfx_ue}",
                y_axis_name=zh,
                unit=unit,
                series_entries=per_crnti_series,
                anchor=anchor,
                digest=digest,
                metrics=[m_best],
                x_unit=x_unit_ue,
                drill_level=DrillLevel.SEGMENT,
                scs_khz=eff_scs,
                file_map=bundle_file_map,
            )
            if ue_chart is not None:
                emitted_charts.append(ue_chart)

        # V-68: 针对 bfgain*/instBfSinrGain* 自动补发 4-stream 多曲线时序散点图；
        # 针对 usrRsrp/srsUeNiDb/preSinr 自动补发分 resourceId 着色多曲线时序散点图
        m_low = m_best.lower()
        req_m_low = (req_metric or "").lower()
        is_bf_metric = any(tok in m_low or tok in req_m_low for tok in ("bfgain", "instbfsinrgain"))
        res_base_metric: str | None = None
        for cand_base in ("usrRsrp", "srsUeNiDb", "preSinr"):
            cl = cand_base.lower()
            if m_low == cl or m_low.startswith(cl + "_") or req_m_low == cl or req_m_low.startswith(cl + "_"):
                res_base_metric = cand_base
                break

        if is_bf_metric:
            bf_view = view
            bf_cols = col_types
            bf_where = clean_where
            if not any(re.fullmatch(r"instBfSinrGain\[\d+\]", c, re.IGNORECASE) for c in bf_cols):
                if _view_exists(con, "v_l1_srs_valid"):
                    bf_view = "v_l1_srs_valid"
                    bf_cols = _describe_view_cols(con, bf_view)
                    bf_where = _resolve_compatible_where_for_view(
                        con, where_raw=where_raw, target_view=bf_view, target_cols=bf_cols, anchor=anchor
                    )
            bf_multi_art = _query_and_emit_bfgain_streams_chart(
                rt,
                con,
                view=bf_view,
                col_types=bf_cols,
                where_sql=bf_where,
                anchor=anchor,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                digest=digest,
                op_tag="anchor_bfgain_streams",
                scs_khz=eff_scs,
                meta=meta,
            )
            if bf_multi_art is not None:
                emitted_charts.append(bf_multi_art)
        elif res_base_metric is not None:
            res_view = view
            res_cols = col_types
            res_where = clean_where
            if not (_resolve_col_name("resourceId", res_cols) and _resolve_col_name(res_base_metric, res_cols)):
                if _view_exists(con, "v_l1_srs_valid"):
                    res_view = "v_l1_srs_valid"
                    res_cols = _describe_view_cols(con, res_view)
                    res_where = _resolve_compatible_where_for_view(
                        con, where_raw=where_raw, target_view=res_view, target_cols=res_cols, anchor=anchor
                    )
            res_multi_art = _query_and_emit_resource_metric_chart(
                rt,
                con,
                view=res_view,
                col_types=res_cols,
                metric_col=res_base_metric,
                where_sql=res_where,
                anchor=anchor,
                dataset_ids=dataset_ids,
                mounts=mounts,
                scope=scope,
                digest=digest,
                op_tag=f"anchor_{res_base_metric}_by_resource",
                scs_khz=eff_scs,
                meta=meta,
            )
            if res_multi_art is not None:
                emitted_charts.append(res_multi_art)

        child_refs, child_ids = _pack_child_chart_refs(emitted_charts)

        ref_lbl = f"{anchor.ref_wall_range[0]}~{anchor.ref_wall_range[1]}" if anchor.ref_wall_range else "W_ref"
        anom_lbl = f"{anchor.anom_wall_range[0]}~{anchor.anom_wall_range[1]}" if anchor.anom_wall_range else "W_anom"
        claims: dict[str, ClaimableMetric] = {
            f"anchor.{m_best}.ref_val": _make_claim(
                path=f"anchor.{m_best}.ref_val",
                value=round(vb, 4),
                unit=unit,
                label=f"{zh} 正常基线窗均值/P50 ({ref_lbl})",
                digest=digest,
                sample_size=n_ref,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.anom_val": _make_claim(
                path=f"anchor.{m_best}.anom_val",
                value=round(va, 4),
                unit=unit,
                label=f"{zh} 异常劣化窗均值/P50 ({anom_lbl})",
                digest=digest,
                sample_size=n_anom,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.delta": _make_claim(
                path=f"anchor.{m_best}.delta",
                value=round(delta, 4),
                unit=diff_unit,
                label=f"{zh} 变点前后差值 (W_anom - W_ref)",
                digest=digest,
                sample_size=n_tot,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.abs_delta": _make_claim(
                path=f"anchor.{m_best}.abs_delta",
                value=round(abs(delta), 4),
                unit=diff_unit,
                label=f"{zh} 变点前后绝对变化幅度",
                digest=digest,
                sample_size=n_tot,
                coverage_status=cov_status,
            ),
            f"anchor.{m_best}.cliffs_delta": _make_claim(
                path=f"anchor.{m_best}.cliffs_delta",
                value=round(best_bundle["cliffs_delta"], 4),
                unit="",
                label=f"{zh} Cliff's delta 效应量",
                digest=digest,
                sample_size=n_tot,
                coverage_status=cov_status,
            ),
        }

        for u_anom in per_crnti_anoms[:4]:
            uid = int(u_anom["crnti"])
            u_t0 = u_anom.get("t0_wall_hms") or "N/A"
            u_n_ref = int(u_anom["n_ref"])
            u_n_anom = int(u_anom["n_anom"])
            u_n_tot = u_n_ref + u_n_anom
            if len(claims) + 4 <= _MAX_PROBE_CLAIMS:
                claims[f"anchor.crnti_{uid}.{m_best}.ref_val"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.ref_val",
                    value=u_anom["val_before"],
                    unit=unit,
                    label=f"CRNTI={uid} {zh} 正常基线窗均值/P50 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_ref,
                    coverage_status=cov_status,
                )
                claims[f"anchor.crnti_{uid}.{m_best}.anom_val"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.anom_val",
                    value=u_anom["val_after"],
                    unit=unit,
                    label=f"CRNTI={uid} {zh} 异常劣化窗均值/P50 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_anom,
                    coverage_status=cov_status,
                )
                claims[f"anchor.crnti_{uid}.{m_best}.delta"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.delta",
                    value=u_anom["delta"],
                    unit=diff_unit,
                    label=f"CRNTI={uid} {zh} 变点前后差值 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_tot,
                    coverage_status=cov_status,
                )
                claims[f"anchor.crnti_{uid}.{m_best}.abs_delta"] = _make_claim(
                    path=f"anchor.crnti_{uid}.{m_best}.abs_delta",
                    value=u_anom["abs_delta"],
                    unit=diff_unit,
                    label=f"CRNTI={uid} {zh} 变点前后绝对变化幅度 (t0={u_t0})",
                    digest=digest,
                    sample_size=u_n_tot,
                    coverage_status=cov_status,
                )

        # OPT-07: 生成结构化待自由 SQL 追查线索（局部 CRNTI 异常 + 异常窗内子维偏斜）
        drilldown_candidates: list[dict[str, Any]] = []
        for a in per_crnti_anoms[:3]:
            uid = int(a["crnti"])
            u_t0 = a.get("t0_wall_hms") or "N/A"
            drilldown_candidates.append(
                build_drilldown_candidate(
                    kind="per_crnti_outlier",
                    view=view,
                    dimension="crnti",
                    metric=m_best,
                    crnti=uid,
                    suggested_where=f"crnti = {uid}",
                    reason=(
                        f"CRNTI={uid} 在 t0={u_t0} 发生显著偏移 "
                        f"({a['val_before']:.2f}→{a['val_after']:.2f}{unit}, Δ={a['delta']:+.2f}{diff_unit}, δ={a['cliffs_delta']:+.2f})，"
                        f"建议用 run_sql 按 crnti={uid} 切片排查其子维与伴随参数"
                    ),
                    suggested_sql_hint=f"SELECT crnti, COUNT(*), AVG({sql_col_ref(m_best)}) FROM {view} WHERE crnti = {uid} GROUP BY 1",
                )
            )
        if len(drilldown_candidates) < 4:
            subdim_leads = _scan_anchor_subdim_skew(
                rt,
                con,
                view=view,
                col_types=col_types,
                metric_col=m_best,
                ts_col=ts_col,
                t0_ms=t0_ms,
                clean_where=clean_where,
                is_dbm=bool(best_bundle["is_dbm"]),
                unit=unit,
                diff_unit=diff_unit,
                source_type=st,
                deadband=ev_db,
                max_items=max(1, 3 - len(drilldown_candidates)),
            )
            drilldown_candidates.extend(subdim_leads)

        hl = (
            f"定锚 {zh}({m_best}) 变点 t0={_format_t0_desc(t0_wall, t0_rad)}："
            f"W_ref={vb:.2f}{unit} (n={n_ref}) → W_anom={va:.2f}{unit} (n={n_anom})，"
            f"Δ={delta:+.2f}{diff_unit}，Cliff's δ={best_bundle['cliffs_delta']:+.3f}，"
            f"极性裁决={best_bundle['shift_eval']['verdict']}。"
        )
        if single_ue_stitch:
            if t0_handoff_trans:
                hl = (
                    f"{hl} 单终端接力模式已串联 {len(stitched_crntis)} 个 CRNTI（共 {len(handoff_events)} 次切换），"
                    f"变点 t0 命中 CRNTI {t0_handoff_trans['from_crnti']}→{t0_handoff_trans['to_crnti']} 切换边界"
                    f"（局部跳变 {t0_handoff_trans['val_before_handoff']:.2f}→{t0_handoff_trans['val_after_handoff']:.2f}{unit}, "
                    f"Δ={t0_handoff_trans['jump_delta']:+.2f}{diff_unit}）。"
                )
            else:
                hl = f"{hl} 单终端接力模式已串联 {len(stitched_crntis)} 个 CRNTI（共 {len(handoff_events)} 次切换）。"
        elif per_crnti_anoms:
            ue_brief = "；".join(
                f"CRNTI={a['crnti']} @ t0={a.get('t0_wall_hms') or 'N/A'} "
                f"({a['val_before']:.2f}→{a['val_after']:.2f}{unit}, Δ={a['delta']:+.2f}{diff_unit})"
                for a in per_crnti_anoms[:4]
            )
            hl = f"{hl} 多用户逐 CRNTI 扫描命中：{ue_brief}。"
        dd_hl = format_drilldown_highlights(drilldown_candidates, max_items=3)
        if dd_hl:
            hl = f"{hl} {dd_hl}"

        extra_ue_hms = [str(a["t0_wall_hms"]) for a in per_crnti_anoms if a.get("t0_wall_hms")]
        summary: dict[str, Any] = {
            "op": "anchor_anomaly_window",
            "mutation_regime": "SINGLE_CHANGEPOINT",
            "view": view,
            "metric": m_best,
            "unit": unit,
            "diff_unit": diff_unit,
            "anchor": anchor.model_dump(),
            "queried_entity_whitelist": _build_probe_entity_whitelist(
                anchor,
                extra_crntis=best_bundle.get("all_crntis"),
                extra_wall_hms=extra_ue_hms,
            ),
            "n_ref": n_ref,
            "n_anom": n_anom,
            "val_before": round(vb, 4),
            "val_after": round(va, 4),
            "delta": round(delta, 4),
            "cliffs_delta": round(best_bundle["cliffs_delta"], 4),
            "shift_eval": best_bundle["shift_eval"],
            "drilldown_candidates": drilldown_candidates,
            "child_chart_refs": child_refs,
            "child_chart_artifact_ids": child_ids,
            "chart_artifact_ids": child_ids,
        }
        if drilldown_candidates:
            summary["next_mining_leads"] = build_drilldown_next_mining_leads(drilldown_candidates, max_items=3)
        if per_crnti_anoms:
            summary["per_crnti_anomalies"] = per_crnti_anoms
            summary["per_crnti_promoted"] = bool(best_bundle.get("per_crnti_promoted"))
        if req_metric is not None and m_best.lower() != real_metric.lower():
            summary["requested_metric"] = req_metric
            summary["fallback_from_requested_metric"] = True
        _attach_single_ue_meta(
            summary,
            claims,
            sample_n=n_tot,
            coincides=t0_coincides_handoff,
            trans=t0_handoff_trans,
        )
        return rt.register_artifact(
            tool_name="stat_tool",
            op="anchor_anomaly_window",
            evidence_type=EvidenceType.CHANGEPOINT_SCAN,
            grain=DrillLevel.CELL,
            coverage_status=cov_status,
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="anchor_anomaly_window",
                dataset_ids=dataset_ids,
                metrics=[m_best],
                evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                drill_level=DrillLevel.CELL,
                scope=scope,
            ),
            row_count=n_tot,
            brief_highlights=hl,
            summary_dict=summary,
            claimable_metrics=claims,
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )



__all__ = [
    "exec_anchor_anomaly_window",
    "_emit_anchor_chart",
    "_emit_periodic_mutation_chart",
    "_metric_periodic_threshold",
    "_scan_periodic_intra_frame_mutation",
]
