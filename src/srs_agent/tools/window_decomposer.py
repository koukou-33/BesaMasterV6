"""v7.2 同锚点跨层与多子维无稀释拆解模块（从 causal_probes.py 解耦，OPT-13）。

导出：
- `exec_decompose_window_contrast` (`op="decompose_window_contrast"`):
  在严格对齐的 `[W_ref vs W_anom]` 内一次性完成 L2 537（吞吐 5 因子 + `schRank` 分层 `dlMcs & bler_pct` 交叉矩阵 + `weightTypeDlsch`）
  与 L1 SRS（`[0..K-1]` 全流 `bfgain/postSinr/cheReliaRho` + 分 `resourceId` 功率/底噪/SINR/DTX + `ueSymPos × ktcIdx` 底噪）拆解与多曲线图表生成。
"""

from __future__ import annotations

import collections
import math
import re
import time
from typing import Any, Literal

from ..data.header_norm import sql_ident
from ..data.metrics import LINEAR_POWER_MAX_DBM, LINEAR_POWER_MIN_DBM
from ..knowledge.catalog import fmt_col_zh, sql_col_ref
from ..schemas import (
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
    _backfill_anchor_wall_hms,
    _build_probe_entity_whitelist,
    _clean_display_unit,
    _ensure_anchor_for_probe,
    _fast_cliffs_delta,
    _is_degenerate_anchor,
    _query_and_emit_bfgain_streams_chart,
    _query_and_emit_resource_metric_chart,
    _resolve_anchor_window_filters,
    _resolve_compatible_where_for_view,
    _resolve_scs_khz_for_probe,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint
from .stat_tools import (
    _check_audit_row_count,
    _describe_view_cols,
    _detect_is_dbm,
    _filter_samples,
    _get_field_unit_safe,
    _get_sentinels_set,
    _make_claim,
    _open_session_duckdb_compat,
    _pack_child_chart_refs,
    _resolve_col_name,
    _round_opt,
    _view_exists,
    build_drilldown_candidate,
    build_drilldown_next_mining_leads,
    format_drilldown_highlights,
    quantile_linear,
    rf_linear_power_mean,
)

def exec_decompose_window_contrast(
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
    """同锚点跨层与多子维无稀释拆解算子：在严格对齐的 [W_ref vs W_anom] 内同时拆解 L2 537 与 L1 SRS 全流/全资源。"""
    raw_anchor_param = params.get("anchor")
    anchor_carries_single_ue = False
    if isinstance(raw_anchor_param, dict):
        anchor_carries_single_ue = bool(raw_anchor_param.get("treat_crntis_as_single_ue", False))
    elif raw_anchor_param is not None:
        anchor_carries_single_ue = bool(getattr(raw_anchor_param, "treat_crntis_as_single_ue", False))
        extra_meta = getattr(raw_anchor_param, "model_extra", None)
        if isinstance(extra_meta, dict) and extra_meta.get("treat_crntis_as_single_ue"):
            anchor_carries_single_ue = True

    if treat_crntis_as_single_ue is not None:
        single_ue_stitch = bool(treat_crntis_as_single_ue)
    elif "treat_crntis_as_single_ue" in params and params["treat_crntis_as_single_ue"] is not None:
        single_ue_stitch = bool(params["treat_crntis_as_single_ue"])
    else:
        single_ue_stitch = anchor_carries_single_ue

    if single_ue_stitch and raw_anchor_param is None and not (params.get("ref_ts_ms") and params.get("anom_ts_ms")):
        sub_params = {
            k: v
            for k, v in params.items()
            if k in ("view", "metric_col", "metric", "where_sql", "direction", "min_segment_rows")
        }
        sub_params["treat_crntis_as_single_ue"] = True
        sub_qfp = compute_query_fingerprint(
            {"tool": "stat_tool", "op": "anchor_anomaly_window", "ds": sorted(dataset_ids), "params": sub_params}
        )
        from .anchor_detector import exec_anchor_anomaly_window

        anc_art = exec_anchor_anomaly_window(
            rt,
            dataset_ids=dataset_ids,
            params=sub_params,
            mounts=mounts,
            scope=scope,
            qfp=sub_qfp,
            digest=sub_qfp[:10],
            t0=time.perf_counter(),
            treat_crntis_as_single_ue=True,
        )
        anchor = _backfill_anchor_wall_hms(ContrastAnchor.model_validate(anc_art.summary_dict["anchor"]))
    else:
        anchor = _ensure_anchor_for_probe(rt, dataset_ids=dataset_ids, params=params, mounts=mounts, scope=scope)

    where_raw = str(params.get("where_sql") or "").strip()
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}
    anomalous_streams: list[int] = []
    anomalous_resource_ids: list[int] = []
    intact_resource_ids: list[int] = []
    dtx_driven_resource_ids: list[int] = []
    ni_any_degraded: bool = False
    stitched_crnti_set: set[int] = {int(c) for c in (anchor.crntis or []) if not isinstance(c, bool)}

    if _is_degenerate_anchor(anchor):
        dim_hint = "ueSymPos / slot_in_frame / resourceId" if single_ue_stitch else "ueSymPos / slot_in_frame / resourceId / crnti"
        diag_reason = (
            "当前锚点无有效单变点分界（changepoint_ts_ms 为空或 W_ref 与 W_anom 完全重合，"
            "属于周期性帧内/时隙内突变或全窗平稳无突变体制），已跳过退化窗口前后对比拆解以避免伪造 delta=0.0 声明与左轴伪 t0 图表。"
            f"建议改用按 {dim_hint} 分组的 SQL 对比或周期性突变结论。"
        )
        limitations.append(diag_reason)
        active_sub_entities = {
            "cell_keys": list(anchor.cell_keys),
            "crntis": sorted(stitched_crnti_set),
            "anomalous_streams": [],
            "anomalous_resource_ids": [],
            "intact_resource_ids": [],
        }
        deg_summary: dict[str, Any] = {
            "op": "decompose_window_contrast",
            "skipped_degenerate_anchor": True,
            "reason": "NO_CHANGEPOINT_ANCHOR",
            "anchor": anchor.model_dump(),
            "queried_entity_whitelist": _build_probe_entity_whitelist(anchor),
            "l2_decomposition": {},
            "l1_decomposition": {},
            "active_sub_entities": active_sub_entities,
            "drilldown_candidates": [],
            "child_chart_refs": [],
            "child_chart_artifact_ids": [],
            "chart_artifact_ids": [],
        }
        if single_ue_stitch:
            deg_summary["treat_crntis_as_single_ue"] = True
            deg_summary["stitched_crntis"] = sorted(stitched_crnti_set)
            deg_summary["anchor"]["treat_crntis_as_single_ue"] = True
        return rt.register_artifact(
            tool_name="stat_tool",
            op="decompose_window_contrast",
            evidence_type=EvidenceType.METRIC_COUPLING,
            grain=DrillLevel.RESOURCE,
            coverage_status="complete",
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="decompose_window_contrast",
                dataset_ids=dataset_ids,
                metrics=[anchor.trigger_metric or "window_contrast"],
                evidence_type=EvidenceType.METRIC_COUPLING,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=0,
            brief_highlights=diag_reason,
            summary_dict=deg_summary,
            claimable_metrics={},
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    l2_section: dict[str, Any] = {}
    l1_section: dict[str, Any] = {}
    decomp_charts: list[ToolArtifact] = []
    total_rows = 0

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"
        eff_scs = _resolve_scs_khz_for_probe(rt, con, dataset_ids=dataset_ids)

        # ── Part A: L2 537 跨维拆解 ──────────────────────────────────────────
        if meta.get("has_l2") and _view_exists(con, "v_l2_537_valid"):
            l2_cols = _describe_view_cols(con, "v_l2_537_valid")
            w_l2 = _resolve_compatible_where_for_view(
                con,
                where_raw=where_raw,
                target_view="v_l2_537_valid",
                target_cols=l2_cols,
                anchor=anchor,
            )
            w_ref, w_anom = _resolve_anchor_window_filters(con, "v_l2_537_valid", l2_cols, anchor, w_l2)
            if single_ue_stitch and _resolve_col_name("crnti", l2_cols):
                c_col = sql_ident(_resolve_col_name("crnti", l2_cols) or "crnti")
                try:
                    for (cr_v,) in con.execute(
                        f"SELECT DISTINCT TRY_CAST({c_col} AS BIGINT) FROM v_l2_537_valid "
                        f"WHERE ({w_l2}) AND (({w_ref}) OR ({w_anom})) AND {c_col} IS NOT NULL"
                    ).fetchall():
                        if cr_v is not None:
                            stitched_crnti_set.add(int(cr_v))
                except Exception:
                    pass

            l2_metrics_map = {
                "tb_total_bytes": _resolve_col_name("tb_total_bytes", l2_cols),
                "se_byte_per_rb": _resolve_col_name("se_byte_per_rb", l2_cols),
                "allocRbNum": _resolve_col_name("allocRbNum", l2_cols) or _resolve_col_name("rbNum", l2_cols),
                "schRank": _resolve_col_name("schRank", l2_cols) or _resolve_col_name("schedRank", l2_cols),
                "suRank": _resolve_col_name("suRank", l2_cols),
                "dlMcs": _resolve_col_name("dlMcs", l2_cols) or _resolve_col_name("tb0SchMcs", l2_cols),
                "bler_pct": _resolve_col_name("bler_pct", l2_cols) or _resolve_col_name("bler", l2_cols),
            }
            wt_col = _resolve_col_name("weightTypeDlsch", l2_cols)

            l2_contrasts: list[dict[str, Any]] = []
            for canonical, real_c in l2_metrics_map.items():
                if not real_c:
                    continue
                q = sql_ident(real_c)
                ra = [float(r[0]) for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l2_537_valid WHERE ({w_l2}) AND ({w_ref}) AND {q} IS NOT NULL").fetchall() if r[0] is not None and math.isfinite(float(r[0]))]
                rb = [float(r[0]) for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l2_537_valid WHERE ({w_l2}) AND ({w_anom}) AND {q} IS NOT NULL").fetchall() if r[0] is not None and math.isfinite(float(r[0]))]
                if not ra or not rb:
                    continue
                total_rows = max(total_rows, len(ra) + len(rb))
                # 吞吐/BLER/PRB/Rank/MCS 均值更有工程物理可加性
                ma = sum(ra) / len(ra)
                mb = sum(rb) / len(rb)
                p50_a = quantile_linear(sorted(ra), 0.5)
                p50_b = quantile_linear(sorted(rb), 0.5)
                cd = _fast_cliffs_delta(ra, rb)
                ev = rt.catalog.evaluate_metric_shift(canonical, ma, mb, cliffs_delta=cd, source_type="l2_537", mode="changepoint")
                unit_c = _clean_display_unit(ev["unit"]) or _clean_display_unit(_get_field_unit_safe(rt, real_c, "v_l2_537_valid"))
                pct_val = round(((mb - ma) / abs(ma)) * 100.0, 2) if abs(ma) > 1e-9 else None
                l2_contrasts.append(
                    {
                        "metric": canonical,
                        "column": real_c,
                        "n_ref": len(ra),
                        "n_anom": len(rb),
                        "mean_ref": round(ma, 4),
                        "mean_anom": round(mb, 4),
                        "p50_ref": round(p50_a, 4),
                        "p50_anom": round(p50_b, 4),
                        "delta": round(mb - ma, 4),
                        "pct_change": pct_val,
                        "cliffs_delta": round(cd, 4),
                        "verdict": ev["verdict"],
                        "unit": unit_c,
                    }
                )
                zh = rt.catalog.get_semantic_card(canonical, "l2_537").get("zh_name") or canonical
                if len(claims) < _MAX_PROBE_CLAIMS:
                    claims[f"l2.{canonical}.ref"] = _make_claim(
                        path=f"l2.{canonical}.ref",
                        value=round(ma, 4),
                        unit=unit_c,
                        label=f"L2 {zh} 正常窗均值",
                        digest=digest,
                        sample_size=len(ra),
                        coverage_status=cov_status,
                    )
                    claims[f"l2.{canonical}.anom"] = _make_claim(
                        path=f"l2.{canonical}.anom",
                        value=round(mb, 4),
                        unit=unit_c,
                        label=f"L2 {zh} 异常窗均值",
                        digest=digest,
                        sample_size=len(rb),
                        coverage_status=cov_status,
                    )
                    claims[f"l2.{canonical}.delta"] = _make_claim(
                        path=f"l2.{canonical}.delta",
                        value=round(mb - ma, 4),
                        unit=unit_c,
                        label=f"L2 {zh} 前后差值",
                        digest=digest,
                        sample_size=len(ra) + len(rb),
                        coverage_status=cov_status,
                    )
                    if pct_val is not None and len(claims) < _MAX_PROBE_CLAIMS:
                        claims[f"l2.{canonical}.pct_change"] = _make_claim(
                            path=f"l2.{canonical}.pct_change",
                            value=pct_val,
                            unit="%",
                            label=f"L2 {zh} 前后变化百分比",
                            digest=digest,
                            sample_size=len(ra) + len(rb),
                            coverage_status=cov_status,
                        )

            # 按 schRank 分层的 dlMcs & bler_pct 交叉矩阵（抓出 INV-PHY-2 单码字高 Rank 误码暴增）
            rank_matrix: list[dict[str, Any]] = []
            r_col = l2_metrics_map.get("schRank")
            m_col = l2_metrics_map.get("dlMcs")
            b_col = l2_metrics_map.get("bler_pct")
            if r_col and (m_col or b_col):
                rq = sql_ident(r_col)
                mq = sql_ident(m_col) if m_col else "NULL"
                bq = sql_ident(b_col) if b_col else "NULL"
                ref_by_r: dict[int, tuple[int, float | None, float | None]] = {}
                anom_by_r: dict[int, tuple[int, float | None, float | None]] = {}
                for target_map, w_ts in ((ref_by_r, w_ref), (anom_by_r, w_anom)):
                    qrows = con.execute(
                        f"""
                        SELECT CAST(ROUND(TRY_CAST({rq} AS DOUBLE)) AS INTEGER) AS rk,
                               COUNT(*) AS cnt,
                               AVG(TRY_CAST({mq} AS DOUBLE)) AS avg_mcs,
                               AVG(TRY_CAST({bq} AS DOUBLE)) AS avg_bler
                        FROM v_l2_537_valid
                        WHERE ({w_l2}) AND ({w_ts}) AND {rq} IS NOT NULL
                        GROUP BY 1 ORDER BY 1
                        """
                    ).fetchall()
                    for rk, cnt, avg_mcs, avg_bler in qrows:
                        if rk is not None:
                            target_map[int(rk)] = (
                                int(cnt),
                                round(float(avg_mcs), 4) if avg_mcs is not None else None,
                                round(float(avg_bler), 4) if avg_bler is not None else None,
                            )
                for rk in sorted(set(ref_by_r.keys()) | set(anom_by_r.keys())):
                    nr, mr, br = ref_by_r.get(rk, (0, None, None))
                    na, ma_, ba = anom_by_r.get(rk, (0, None, None))
                    mcs_d = round(ma_ - mr, 4) if (mr is not None and ma_ is not None) else None
                    bler_d = round(ba - br, 4) if (br is not None and ba is not None) else None
                    row_entry = {
                        "schRank": rk,
                        "n_ref": nr,
                        "n_anom": na,
                        "mcs_ref": mr,
                        "mcs_anom": ma_,
                        "mcs_delta": mcs_d,
                        "bler_ref": br,
                        "bler_anom": ba,
                        "bler_delta": bler_d,
                    }
                    rank_matrix.append(row_entry)
                    if len(claims) < _MAX_PROBE_CLAIMS:
                        if br is not None:
                            claims[f"l2.rank{rk}.bler_ref"] = _make_claim(
                                path=f"l2.rank{rk}.bler_ref",
                                value=br,
                                unit="%",
                                label=f"L2 schRank={rk} 正常窗平均 BLER",
                                digest=digest,
                                sample_size=nr,
                                coverage_status=cov_status,
                            )
                        if ba is not None:
                            claims[f"l2.rank{rk}.bler_anom"] = _make_claim(
                                path=f"l2.rank{rk}.bler_anom",
                                value=ba,
                                unit="%",
                                label=f"L2 schRank={rk} 异常窗平均 BLER",
                                digest=digest,
                                sample_size=na,
                                coverage_status=cov_status,
                            )
                        if bler_d is not None:
                            claims[f"l2.rank{rk}.bler_delta"] = _make_claim(
                                path=f"l2.rank{rk}.bler_delta",
                                value=bler_d,
                                unit="%",
                                label=f"L2 schRank={rk} 平均 BLER 前后差值",
                                digest=digest,
                                sample_size=nr + na,
                                coverage_status=cov_status,
                            )
                        if mr is not None:
                            claims[f"l2.rank{rk}.mcs_ref"] = _make_claim(
                                path=f"l2.rank{rk}.mcs_ref",
                                value=mr,
                                unit="",
                                label=f"L2 schRank={rk} 正常窗平均 MCS",
                                digest=digest,
                                sample_size=nr,
                                coverage_status=cov_status,
                            )
                        if ma_ is not None:
                            claims[f"l2.rank{rk}.mcs_anom"] = _make_claim(
                                path=f"l2.rank{rk}.mcs_anom",
                                value=ma_,
                                unit="",
                                label=f"L2 schRank={rk} 异常窗平均 MCS",
                                digest=digest,
                                sample_size=na,
                                coverage_status=cov_status,
                            )
                        if mcs_d is not None:
                            claims[f"l2.rank{rk}.mcs_delta"] = _make_claim(
                                path=f"l2.rank{rk}.mcs_delta",
                                value=mcs_d,
                                unit="",
                                label=f"L2 schRank={rk} 平均 MCS 前后差值",
                                digest=digest,
                                sample_size=nr + na,
                                coverage_status=cov_status,
                            )

            # weightTypeDlsch 占比分布对比
            weight_dist: dict[str, dict[str, float]] = {}
            if wt_col:
                wq = sql_ident(wt_col)
                for win_name, w_ts in (("ref", w_ref), ("anom", w_anom)):
                    wrows = con.execute(
                        f"SELECT CAST({wq} AS VARCHAR), COUNT(*) FROM v_l2_537_valid "
                        f"WHERE ({w_l2}) AND ({w_ts}) AND {wq} IS NOT NULL GROUP BY 1"
                    ).fetchall()
                    tot_w = sum(int(c) for _, c in wrows)
                    if tot_w > 0:
                        weight_dist[win_name] = {str(k): round((int(c) / tot_w) * 100.0, 2) for k, c in wrows}

            l2_section = {
                "metric_contrasts": l2_contrasts,
                "rank_stratified_matrix": rank_matrix,
                "weight_type_distribution_pct": weight_dist,
            }

        # ── Part B: L1 SRS 全流 [0..K-1] 与分 resourceId 无稀释拆解 ─────────
        if meta.get("has_l1") and _view_exists(con, "v_l1_srs_valid"):
            l1_cols = _describe_view_cols(con, "v_l1_srs_valid")
            w_l1 = _resolve_compatible_where_for_view(
                con,
                where_raw=where_raw,
                target_view="v_l1_srs_valid",
                target_cols=l1_cols,
                anchor=anchor,
            )
            w_ref, w_anom = _resolve_anchor_window_filters(con, "v_l1_srs_valid", l1_cols, anchor, w_l1)
            if single_ue_stitch and _resolve_col_name("crnti", l1_cols):
                c_col = sql_ident(_resolve_col_name("crnti", l1_cols) or "crnti")
                try:
                    for (cr_v,) in con.execute(
                        f"SELECT DISTINCT TRY_CAST({c_col} AS BIGINT) FROM v_l1_srs_valid "
                        f"WHERE ({w_l1}) AND (({w_ref}) OR ({w_anom})) AND {c_col} IS NOT NULL"
                    ).fetchall():
                        if cr_v is not None:
                            stitched_crnti_set.add(int(cr_v))
                except Exception:
                    pass

            # 1) 空间流 [0..K-1] 全流对比
            stream_families = ("instBfSinrGain", "postSinrPerUe", "cheReliaRho")
            stream_contrasts: dict[str, list[dict[str, Any]]] = {}
            for fam in stream_families:
                fam_cols = sorted(
                    (c for c in l1_cols if re.fullmatch(rf"{re.escape(fam)}\[\d+\]", c, re.IGNORECASE)),
                    key=lambda x: int(re.search(r"\[(\d+)\]", x).group(1)),  # type: ignore[union-attr]
                )
                if not fam_cols:
                    continue
                items: list[dict[str, Any]] = []
                for col in fam_cols:
                    s_idx = int(re.search(r"\[(\d+)\]", col).group(1))  # type: ignore[union-attr]
                    q = sql_ident(col)
                    sent_c = _get_sentinels_set(rt, col, "v_l1_srs_valid")
                    ra_raw = [r[0] for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l1_srs_valid WHERE ({w_l1}) AND ({w_ref}) AND {q} IS NOT NULL").fetchall()]
                    rb_raw = [r[0] for r in con.execute(f"SELECT TRY_CAST({q} AS DOUBLE) FROM v_l1_srs_valid WHERE ({w_l1}) AND ({w_anom}) AND {q} IS NOT NULL").fetchall()]
                    ra, _ = _filter_samples(ra_raw, sentinels=sent_c, is_dbm=False)
                    rb, _ = _filter_samples(rb_raw, sentinels=sent_c, is_dbm=False)
                    if not ra or not rb:
                        continue
                    total_rows = max(total_rows, len(ra) + len(rb))
                    p50_a = quantile_linear(sorted(ra), 0.5)
                    p50_b = quantile_linear(sorted(rb), 0.5)
                    cd = _fast_cliffs_delta(ra, rb)
                    ev = rt.catalog.evaluate_metric_shift(col, p50_a, p50_b, cliffs_delta=cd, source_type="l1_srs", mode="changepoint")
                    unit_c = _clean_display_unit(ev["unit"]) or _clean_display_unit(_get_field_unit_safe(rt, col, "v_l1_srs_valid"))
                    items.append(
                        {
                            "stream_idx": s_idx,
                            "column": col,
                            "n_ref": len(ra),
                            "n_anom": len(rb),
                            "p50_ref": round(p50_a, 4),
                            "p50_anom": round(p50_b, 4),
                            "delta": round(p50_b - p50_a, 4),
                            "cliffs_delta": round(cd, 4),
                            "verdict": ev["verdict"],
                            "unit": unit_c,
                        }
                    )
                    if ev["verdict"] == "DEGRADED" and s_idx not in anomalous_streams:
                        anomalous_streams.append(s_idx)
                    # V-68: 全流注册 instBfSinrGain / postSinrPerUe / cheReliaRho [0..K-1]（含完好流，防 Verifier 3.0 误杀完好流对比数值）
                    if len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.stream.{col}.ref"] = _make_claim(
                            path=f"l1.stream.{col}.ref",
                            value=round(p50_a, 4),
                            unit=unit_c,
                            label=f"L1 {col} 正常窗 P50",
                            digest=digest,
                            sample_size=len(ra),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.stream.{col}.anom"] = _make_claim(
                            path=f"l1.stream.{col}.anom",
                            value=round(p50_b, 4),
                            unit=unit_c,
                            label=f"L1 {col} 异常窗 P50",
                            digest=digest,
                            sample_size=len(rb),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.stream.{col}.delta"] = _make_claim(
                            path=f"l1.stream.{col}.delta",
                            value=round(p50_b - p50_a, 4),
                            unit=unit_c,
                            label=f"L1 {col} 前后差值",
                            digest=digest,
                            sample_size=len(ra) + len(rb),
                            coverage_status=cov_status,
                        )
                if items:
                    stream_contrasts[fam] = items

            # 2) 按 resourceId 逐资源对比 usrRsrp / srsUeNiDb / preSinr / resourceDtxStatus
            resource_contrasts: list[dict[str, Any]] = []
            res_col = _resolve_col_name("resourceId", l1_cols)
            rsrp_col = _resolve_col_name("usrRsrp", l1_cols)
            ni_col = _resolve_col_name("srsUeNiDb", l1_cols)
            sinr_col = _resolve_col_name("preSinr", l1_cols)
            dtx_col = _resolve_col_name("resourceDtxStatus", l1_cols)
            if res_col and (rsrp_col or ni_col or sinr_col):
                res_q = sql_ident(res_col)
                sel_cols = [f"CAST({res_q} AS INTEGER) AS rid"]
                sel_cols.append(f"TRY_CAST({sql_ident(rsrp_col)} AS DOUBLE)" if rsrp_col else "NULL")
                sel_cols.append(f"TRY_CAST({sql_ident(ni_col)} AS DOUBLE)" if ni_col else "NULL")
                sel_cols.append(f"TRY_CAST({sql_ident(sinr_col)} AS DOUBLE)" if sinr_col else "NULL")
                sel_cols.append(f"TRY_CAST({sql_ident(dtx_col)} AS DOUBLE)" if dtx_col else "NULL")

                def _fetch_res_map(w_ts: str) -> dict[int, dict[str, list[float]]]:
                    qrows = con.execute(
                        f"SELECT {', '.join(sel_cols)} FROM v_l1_srs_valid WHERE ({w_l1}) AND ({w_ts}) AND {res_q} IS NOT NULL"
                    ).fetchall()
                    out_m: dict[int, dict[str, list[float]]] = collections.defaultdict(
                        lambda: {"rsrp": [], "rsrp_non_dtx": [], "ni": [], "sinr": [], "dtx": []}
                    )
                    for rid, r_rsrp, r_ni, r_sinr, r_dtx in qrows:
                        if rid is None:
                            continue
                        bucket = out_m[int(rid)]
                        is_dtx_row = r_dtx is not None and math.isfinite(float(r_dtx)) and float(r_dtx) > 0.0
                        if r_rsrp is not None and math.isfinite(float(r_rsrp)) and LINEAR_POWER_MIN_DBM <= float(r_rsrp) <= LINEAR_POWER_MAX_DBM:
                            bucket["rsrp"].append(float(r_rsrp))
                            if not is_dtx_row:
                                bucket["rsrp_non_dtx"].append(float(r_rsrp))
                        if r_ni is not None and math.isfinite(float(r_ni)) and LINEAR_POWER_MIN_DBM <= float(r_ni) <= LINEAR_POWER_MAX_DBM:
                            bucket["ni"].append(float(r_ni))
                        if r_sinr is not None and math.isfinite(float(r_sinr)):
                            bucket["sinr"].append(float(r_sinr))
                        if r_dtx is not None and math.isfinite(float(r_dtx)):
                            bucket["dtx"].append(float(r_dtx))
                    return out_m

                rmap_ref = _fetch_res_map(w_ref)
                rmap_anom = _fetch_res_map(w_anom)
                for rid in sorted(set(rmap_ref.keys()) | set(rmap_anom.keys())):
                    b_ref = rmap_ref.get(rid, {"rsrp": [], "rsrp_non_dtx": [], "ni": [], "sinr": [], "dtx": []})
                    b_anom = rmap_anom.get(rid, {"rsrp": [], "rsrp_non_dtx": [], "ni": [], "sinr": [], "dtx": []})
                    rsrp_ref_lin = rf_linear_power_mean(b_ref["rsrp"]) if b_ref["rsrp"] else None
                    rsrp_anom_lin = rf_linear_power_mean(b_anom["rsrp"]) if b_anom["rsrp"] else None
                    rsrp_anom_non_dtx_lin = rf_linear_power_mean(b_anom["rsrp_non_dtx"]) if b_anom["rsrp_non_dtx"] else None
                    rsrp_ref_p50 = quantile_linear(sorted(b_ref["rsrp"]), 0.5) if b_ref["rsrp"] else None
                    rsrp_anom_p50 = quantile_linear(sorted(b_anom["rsrp"]), 0.5) if b_anom["rsrp"] else None
                    rsrp_delta = round(rsrp_anom_lin - rsrp_ref_lin, 4) if (rsrp_ref_lin is not None and rsrp_anom_lin is not None) else None
                    rsrp_verdict = "NEGLIGIBLE_DRIFT"
                    if rsrp_ref_lin is not None and rsrp_anom_lin is not None:
                        cd_r = _fast_cliffs_delta(b_ref["rsrp"], b_anom["rsrp"])
                        rsrp_verdict = rt.catalog.evaluate_metric_shift(
                            "usrRsrp", rsrp_ref_lin, rsrp_anom_lin, cliffs_delta=cd_r, source_type="l1_srs", mode="changepoint"
                        )["verdict"]
                        if rsrp_verdict == "DEGRADED":
                            anomalous_resource_ids.append(rid)
                        else:
                            intact_resource_ids.append(rid)

                    ni_ref_lin = rf_linear_power_mean(b_ref["ni"]) if b_ref["ni"] else None
                    ni_anom_lin = rf_linear_power_mean(b_anom["ni"]) if b_anom["ni"] else None
                    ni_delta = round(ni_anom_lin - ni_ref_lin, 4) if (ni_ref_lin is not None and ni_anom_lin is not None) else None
                    if ni_delta is not None and ni_delta >= 2.0:
                        ni_any_degraded = True
                    sinr_ref_p50 = quantile_linear(sorted(b_ref["sinr"]), 0.5) if b_ref["sinr"] else None
                    sinr_anom_p50 = quantile_linear(sorted(b_anom["sinr"]), 0.5) if b_anom["sinr"] else None
                    dtx_ref = round((sum(1 for x in b_ref["dtx"] if x > 0) / len(b_ref["dtx"])) * 100.0, 2) if b_ref["dtx"] else None
                    dtx_anom_cnt = sum(1 for x in b_anom["dtx"] if x > 0) if b_anom["dtx"] else 0
                    dtx_anom = round((dtx_anom_cnt / len(b_anom["dtx"])) * 100.0, 2) if b_anom["dtx"] else None
                    dtx_driven_low = bool(
                        dtx_anom is not None
                        and dtx_anom >= 20.0
                        and (
                            rsrp_anom_non_dtx_lin is None
                            or (rsrp_anom_lin is not None and (rsrp_anom_non_dtx_lin - rsrp_anom_lin) >= 3.0)
                        )
                    )
                    if dtx_driven_low and rid not in dtx_driven_resource_ids:
                        dtx_driven_resource_ids.append(rid)

                    resource_contrasts.append(
                        {
                            "resourceId": rid,
                            "n_ref": max(len(b_ref["rsrp"]), len(b_ref["ni"]), len(b_ref["sinr"])),
                            "n_anom": max(len(b_anom["rsrp"]), len(b_anom["ni"]), len(b_anom["sinr"])),
                            "usrRsrp_ref_mean_dbm": _round_opt(rsrp_ref_lin, 4),
                            "usrRsrp_anom_mean_dbm": _round_opt(rsrp_anom_lin, 4),
                            "usrRsrp_anom_non_dtx_mean_dbm": _round_opt(rsrp_anom_non_dtx_lin, 4),
                            "usrRsrp_ref_p50_dbm": _round_opt(rsrp_ref_p50, 4),
                            "usrRsrp_anom_p50_dbm": _round_opt(rsrp_anom_p50, 4),
                            "usrRsrp_delta_db": rsrp_delta,
                            "usrRsrp_verdict": rsrp_verdict,
                            "srsUeNiDb_ref_mean_dbm": _round_opt(ni_ref_lin, 4),
                            "srsUeNiDb_anom_mean_dbm": _round_opt(ni_anom_lin, 4),
                            "srsUeNiDb_delta_db": ni_delta,
                            "preSinr_ref_p50_db": _round_opt(sinr_ref_p50, 4),
                            "preSinr_anom_p50_db": _round_opt(sinr_anom_p50, 4),
                            "resourceDtxStatus_ref_pct": dtx_ref,
                            "resourceDtxStatus_anom_pct": dtx_anom,
                            "dtx_driven_low_rsrp": dtx_driven_low,
                        }
                    )
                    if rsrp_ref_lin is not None and rsrp_anom_lin is not None and len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.usrRsrp_ref"] = _make_claim(
                            path=f"l1.res{rid}.usrRsrp_ref",
                            value=round(rsrp_ref_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 正常窗 RSRP 线性均值",
                            digest=digest,
                            sample_size=len(b_ref["rsrp"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.usrRsrp_anom"] = _make_claim(
                            path=f"l1.res{rid}.usrRsrp_anom",
                            value=round(rsrp_anom_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 异常窗 RSRP 线性均值",
                            digest=digest,
                            sample_size=len(b_anom["rsrp"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.usrRsrp_delta"] = _make_claim(
                            path=f"l1.res{rid}.usrRsrp_delta",
                            value=round(rsrp_anom_lin - rsrp_ref_lin, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} RSRP 前后差值",
                            digest=digest,
                            sample_size=len(b_ref["rsrp"]) + len(b_anom["rsrp"]),
                            coverage_status=cov_status,
                        )
                    if ni_ref_lin is not None and ni_anom_lin is not None and len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.ni_ref"] = _make_claim(
                            path=f"l1.res{rid}.ni_ref",
                            value=round(ni_ref_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 正常窗底噪 NI 线性均值",
                            digest=digest,
                            sample_size=len(b_ref["ni"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.ni_anom"] = _make_claim(
                            path=f"l1.res{rid}.ni_anom",
                            value=round(ni_anom_lin, 4),
                            unit="dBm",
                            label=f"L1 resourceId={rid} 异常窗底噪 NI 线性均值",
                            digest=digest,
                            sample_size=len(b_anom["ni"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.ni_delta"] = _make_claim(
                            path=f"l1.res{rid}.ni_delta",
                            value=round(ni_anom_lin - ni_ref_lin, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} 底噪 NI 前后差值",
                            digest=digest,
                            sample_size=len(b_ref["ni"]) + len(b_anom["ni"]),
                            coverage_status=cov_status,
                        )
                    if sinr_ref_p50 is not None and sinr_anom_p50 is not None and len(claims) + 3 <= _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.sinr_ref"] = _make_claim(
                            path=f"l1.res{rid}.sinr_ref",
                            value=round(sinr_ref_p50, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} 正常窗 preSinr 中位数",
                            digest=digest,
                            sample_size=len(b_ref["sinr"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.sinr_anom"] = _make_claim(
                            path=f"l1.res{rid}.sinr_anom",
                            value=round(sinr_anom_p50, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} 异常窗 preSinr 中位数",
                            digest=digest,
                            sample_size=len(b_anom["sinr"]),
                            coverage_status=cov_status,
                        )
                        claims[f"l1.res{rid}.sinr_delta"] = _make_claim(
                            path=f"l1.res{rid}.sinr_delta",
                            value=round(sinr_anom_p50 - sinr_ref_p50, 4),
                            unit="dB",
                            label=f"L1 resourceId={rid} preSinr 前后差值",
                            digest=digest,
                            sample_size=len(b_ref["sinr"]) + len(b_anom["sinr"]),
                            coverage_status=cov_status,
                        )
                    if dtx_ref is not None and dtx_anom is not None and len(claims) < _MAX_PROBE_CLAIMS:
                        claims[f"l1.res{rid}.dtx_anom_pct"] = _make_claim(
                            path=f"l1.res{rid}.dtx_anom_pct",
                            value=round(dtx_anom, 2),
                            unit="%",
                            label=f"L1 resourceId={rid} 异常窗 DTX 占比",
                            digest=digest,
                            sample_size=len(b_anom["dtx"]),
                            coverage_status=cov_status,
                        )
                        if len(claims) < _MAX_PROBE_CLAIMS:
                            claims[f"l1.res{rid}.dtx_cnt"] = _make_claim(
                                path=f"l1.res{rid}.dtx_cnt",
                                value=int(dtx_anom_cnt),
                                unit="条",
                                label=f"L1 resourceId={rid} 异常窗 DTX 触发次数",
                                digest=digest,
                                sample_size=len(b_anom["dtx"]),
                                coverage_status=cov_status,
                            )

            # 3) 按 ueSymPos (回退 symIdx) x ktcIdx 对比底噪分布（若存在）
            tf_ni_contrast: list[dict[str, Any]] = []
            sym_col = _resolve_col_name("ueSymPos", l1_cols) or _resolve_col_name("symIdx", l1_cols)
            ktc_col = _resolve_col_name("ktcIdx", l1_cols)
            if sym_col and ni_col:
                sym_q = sql_ident(sym_col)
                ni_q = sql_ident(ni_col)
                ktc_sel = f"CAST({sql_ident(ktc_col)} AS INTEGER)" if ktc_col else "0"
                ref_tf: dict[tuple[int, int], float] = {}
                anom_tf: dict[tuple[int, int], float] = {}
                for target_m, w_ts in ((ref_tf, w_ref), (anom_tf, w_anom)):
                    qrows = con.execute(
                        f"""
                        SELECT CAST({sym_q} AS INTEGER), {ktc_sel},
                               rf_dbm_mean(TRY_CAST({ni_q} AS DOUBLE))
                        FROM v_l1_srs_valid
                        WHERE ({w_l1}) AND ({w_ts}) AND {sym_q} IS NOT NULL AND {ni_q} IS NOT NULL
                        GROUP BY 1, 2
                        """
                    ).fetchall()
                    for sy, kt, val in qrows:
                        if sy is not None and val is not None and math.isfinite(float(val)):
                            target_m[(int(sy), int(kt or 0))] = round(float(val), 4)
                sym_out_key = "ueSymPos" if sym_col.lower() == "uesympos" else "symIdx"
                for key in sorted(set(ref_tf.keys()) | set(anom_tf.keys()))[:24]:
                    vr = ref_tf.get(key)
                    va = anom_tf.get(key)
                    tf_ni_contrast.append(
                        {
                            sym_out_key: key[0],
                            "ktcIdx": key[1],
                            "ni_ref_dbm": vr,
                            "ni_anom_dbm": va,
                            "ni_delta_db": round(va - vr, 4) if (vr is not None and va is not None) else None,
                        }
                    )

            # 4) V-68: 自动产出最多 2 张原生多曲线时序图（4-stream instBfSinrGain + 分 resourceId usrRsrp）
            w_l1_win = f"(({w_l1}) AND (({w_ref}) OR ({w_anom})))"
            ts_col_l1 = "ts_epoch_ms" if "ts_epoch_ms" in l1_cols else ("radio_slot" if "radio_slot" in l1_cols else "file_row_id")
            l1_t0_x: float | None = None
            try:
                t0_row = con.execute(
                    f"SELECT MIN(TRY_CAST({sql_ident(ts_col_l1)} AS DOUBLE)) FROM v_l1_srs_valid "
                    f"WHERE ({w_l1}) AND ({w_anom}) AND {sql_ident(ts_col_l1)} IS NOT NULL"
                ).fetchone()
                if t0_row and t0_row[0] is not None and math.isfinite(float(t0_row[0])):
                    l1_t0_x = float(t0_row[0])
            except Exception:
                l1_t0_x = None

            if len(stream_contrasts.get("instBfSinrGain") or []) >= 2:
                bf_chart = _query_and_emit_bfgain_streams_chart(
                    rt,
                    con,
                    view="v_l1_srs_valid",
                    col_types=l1_cols,
                    where_sql=w_l1_win,
                    anchor=anchor,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    digest=digest,
                    op_tag="decompose_bfgain_streams",
                    fallback_t0_x=l1_t0_x,
                    scs_khz=eff_scs,
                )
                if bf_chart is not None:
                    decomp_charts.append(bf_chart)

            if len(resource_contrasts) >= 2 and rsrp_col:
                res_chart = _query_and_emit_resource_metric_chart(
                    rt,
                    con,
                    view="v_l1_srs_valid",
                    col_types=l1_cols,
                    metric_col=rsrp_col,
                    where_sql=w_l1_win,
                    anchor=anchor,
                    dataset_ids=dataset_ids,
                    mounts=mounts,
                    scope=scope,
                    digest=digest,
                    op_tag="decompose_usrRsrp_by_resource",
                    fallback_t0_x=l1_t0_x,
                    scs_khz=eff_scs,
                )
                if res_chart is not None:
                    decomp_charts.append(res_chart)

            # 4b) OPT-07: 轻量扫描异常窗内 bwpId / freqUserRbStart 频域/BWP 偏斜线索
            freq_bwp_skew_leads: list[dict[str, Any]] = []
            probe_m_l1 = ni_col or rsrp_col or sinr_col
            if probe_m_l1:
                probe_is_dbm = _detect_is_dbm(rt, probe_m_l1, "v_l1_srs_valid", None)
                probe_unit = _clean_display_unit(_get_field_unit_safe(rt, probe_m_l1, "v_l1_srs_valid")) or ("dBm" if probe_is_dbm else "dB")
                probe_agg = f"rf_dbm_mean(TRY_CAST({sql_ident(probe_m_l1)} AS DOUBLE))" if probe_is_dbm else f"AVG(TRY_CAST({sql_ident(probe_m_l1)} AS DOUBLE))"
                for fdim_raw in ("bwpId", "freqUserRbStart"):
                    fdim = _resolve_col_name(fdim_raw, l1_cols)
                    if not fdim:
                        continue
                    fdq = sql_ident(fdim)
                    try:
                        frows = con.execute(
                            f"""
                            SELECT CAST({fdq} AS VARCHAR), COUNT(*), {probe_agg}
                            FROM v_l1_srs_valid
                            WHERE ({w_l1}) AND ({w_anom}) AND {fdq} IS NOT NULL AND {sql_ident(probe_m_l1)} IS NOT NULL
                            GROUP BY 1
                            HAVING COUNT(*) >= 3
                            ORDER BY 2 DESC
                            LIMIT 12
                            """
                        ).fetchall()
                    except Exception:
                        continue
                    fbuckets = [
                        (str(k).strip(), int(n), float(v))
                        for k, n, v in frows
                        if k is not None and v is not None and math.isfinite(float(v))
                    ]
                    if len(fbuckets) >= 2:
                        fspread = max(b[2] for b in fbuckets) - min(b[2] for b in fbuckets)
                        if fspread >= 3.0:
                            is_lower_bad = probe_m_l1.lower() != "srsuenidb"
                            worst_b = min(fbuckets, key=lambda b: b[2]) if is_lower_bad else max(fbuckets, key=lambda b: b[2])
                            best_b = max(fbuckets, key=lambda b: b[2]) if is_lower_bad else min(fbuckets, key=lambda b: b[2])
                            wk = worst_b[0]
                            wlit = wk if re.fullmatch(r"-?\d+(?:\.\d+)?", wk) else ("'" + wk.replace("'", "''") + "'")
                            fdim_ref = sql_col_ref(fdim)
                            freq_bwp_skew_leads.append(
                                build_drilldown_candidate(
                                    kind="rb_bwp_skew",
                                    view="v_l1_srs_valid",
                                    dimension=fdim,
                                    metric=probe_m_l1,
                                    suggested_where=f"{fdim_ref} = {wlit}",
                                    reason=(
                                        f"异常窗内按 {fdim} 存在显著偏斜：{fdim}={wk} 均值={worst_b[2]:.2f}{probe_unit} (n={worst_b[1]}) "
                                        f"vs {best_b[0]}={best_b[2]:.2f}{probe_unit} (跨度={fspread:.2f}dB)，建议 run_sql 按 {fdim} 切片核查"
                                    ),
                                    suggested_sql_hint=f"SELECT {fdim_ref}, COUNT(*), {probe_agg} FROM v_l1_srs_valid GROUP BY {fdim_ref}",
                                )
                            )

            l1_section = {
                "stream_contrasts": stream_contrasts,
                "resource_contrasts": resource_contrasts,
                "sym_ktc_ni_contrast": tf_ni_contrast,
                "anomalous_streams": sorted(anomalous_streams),
                "anomalous_resource_ids": sorted(anomalous_resource_ids),
                "intact_resource_ids": sorted(intact_resource_ids),
                "dtx_driven_resource_ids": sorted(dtx_driven_resource_ids),
            }
        else:
            freq_bwp_skew_leads = []

    child_refs, child_ids = _pack_child_chart_refs(decomp_charts[:2])

    # OPT-07: 汇总结构化 drilldown_candidates（局部资源/符号×梳齿/空间流/BWP-RB/L2 Rank 偏斜）
    drilldown_candidates: list[dict[str, Any]] = []
    for rid in sorted(anomalous_resource_ids)[:2]:
        drilldown_candidates.append(
            build_drilldown_candidate(
                kind="resource_skew",
                view="v_l1_srs_valid",
                dimension="resourceId",
                metric="usrRsrp",
                suggested_where=f"resourceId = {rid}",
                resource_id=rid,
                reason=(
                    f"resourceId={rid} 在异常窗发生显著劣化"
                    + (f"（同窗完好资源={sorted(intact_resource_ids)}）" if intact_resource_ids else "")
                    + "，建议用 run_sql 按 resourceId 对比功率/底噪/DTX 与配置参数"
                ),
                suggested_sql_hint=f"SELECT resourceId, COUNT(*), rf_dbm_mean(usrRsrp) FROM v_l1_srs_valid WHERE resourceId = {rid} GROUP BY 1",
            )
        )
    tf_list = list(l1_section.get("sym_ktc_ni_contrast") or [])
    if tf_list:
        sym_k_name = "ueSymPos" if "ueSymPos" in tf_list[0] else "symIdx"
        sym_k_ref = sql_col_ref(sym_k_name)
        tf_with_delta = [x for x in tf_list if x.get("ni_delta_db") is not None]
        tf_with_anom = [x for x in tf_list if x.get("ni_anom_dbm") is not None]
        best_tf: dict[str, Any] | None = None
        tf_reason = ""
        if tf_with_delta:
            cand_tf = max(tf_with_delta, key=lambda x: float(x["ni_delta_db"]))
            if float(cand_tf["ni_delta_db"]) >= 2.0:
                best_tf = cand_tf
                tf_reason = (
                    f"{sym_k_name}={cand_tf[sym_k_name]}, ktcIdx={cand_tf['ktcIdx']} 底噪抬升 "
                    f"Δ={float(cand_tf['ni_delta_db']):+.2f}dB ({cand_tf['ni_ref_dbm']}→{cand_tf['ni_anom_dbm']}dBm)，"
                    f"建议按 {sym_k_name}/ktcIdx 切片排查时频域干扰"
                )
        if best_tf is None and len(tf_with_anom) >= 2:
            hi_tf = max(tf_with_anom, key=lambda x: float(x["ni_anom_dbm"]))
            lo_tf = min(tf_with_anom, key=lambda x: float(x["ni_anom_dbm"]))
            tf_sp = float(hi_tf["ni_anom_dbm"]) - float(lo_tf["ni_anom_dbm"])
            if tf_sp >= 3.0:
                best_tf = hi_tf
                tf_reason = (
                    f"异常窗内 {sym_k_name}={hi_tf[sym_k_name]}, ktcIdx={hi_tf['ktcIdx']} 底噪偏高 "
                    f"({hi_tf['ni_anom_dbm']}dBm vs 最低 {lo_tf['ni_anom_dbm']}dBm, 跨度={tf_sp:.2f}dB)，建议按时频符号/梳齿追查"
                )
        if best_tf is not None:
            drilldown_candidates.append(
                build_drilldown_candidate(
                    kind="sym_ktc_skew",
                    view="v_l1_srs_valid",
                    dimension=f"{sym_k_name}/ktcIdx",
                    metric="srsUeNiDb",
                    suggested_where=f"{sym_k_ref} = {best_tf[sym_k_name]} AND ktcIdx = {best_tf['ktcIdx']}",
                    reason=tf_reason,
                    suggested_sql_hint=f"SELECT {sym_k_ref}, ktcIdx, rf_dbm_mean(srsUeNiDb) FROM v_l1_srs_valid GROUP BY 1, 2",
                )
            )
    if anomalous_streams:
        s0 = sorted(anomalous_streams)[0]
        s0_col = f"instBfSinrGain[{s0}]"
        s0_ref = sql_col_ref(s0_col)
        drilldown_candidates.append(
            build_drilldown_candidate(
                kind="stream_skew",
                view="v_l1_srs_valid",
                dimension="stream",
                metric=s0_col,
                suggested_where=f"{s0_ref} IS NOT NULL",
                reason=(
                    f"L1 异常空间流={sorted(anomalous_streams)} 出现显著劣化，建议用 run_sql 按 resourceId 核查各流增益与通道相关性（单终端串联口径下不按 crnti 拆分并发用户）"
                    if single_ue_stitch
                    else f"L1 异常空间流={sorted(anomalous_streams)} 出现显著劣化，建议用 run_sql 按 crnti/resourceId 联合核查各流增益与通道相关性"
                ),
                suggested_sql_hint=(
                    f"SELECT resourceId, AVG({s0_ref}) FROM v_l1_srs_valid GROUP BY 1"
                    if single_ue_stitch
                    else f"SELECT crnti, resourceId, AVG({s0_ref}) FROM v_l1_srs_valid GROUP BY 1, 2"
                ),
            )
        )
    drilldown_candidates.extend(freq_bwp_skew_leads[:2])
    rank_bd = list(l2_section.get("rank_breakdown") or [])
    if len(rank_bd) >= 2:
        rk_bles = [r for r in rank_bd if r.get("bler_anom_pct") is not None]
        if len(rk_bles) >= 2:
            worst_rk = max(rk_bles, key=lambda r: float(r["bler_anom_pct"]))
            best_rk = min(rk_bles, key=lambda r: float(r["bler_anom_pct"]))
            if float(worst_rk["bler_anom_pct"]) - float(best_rk["bler_anom_pct"]) >= 5.0:
                drilldown_candidates.append(
                    build_drilldown_candidate(
                        kind="l2_rank_skew",
                        view="v_l2_537_valid",
                        dimension="schRank",
                        metric="bler_pct",
                        suggested_where=f"schRank = {worst_rk['schRank']}",
                        reason=(
                            f"L2 schRank={worst_rk['schRank']} 异常窗 BLER={worst_rk['bler_anom_pct']}% 显著高于 "
                            f"schRank={best_rk['schRank']} ({best_rk['bler_anom_pct']}%)，建议按 schRank 切片联合 MCS/权值类型核查"
                        ),
                        suggested_sql_hint=f"SELECT schRank, AVG(bler_pct), AVG(dlMcs) FROM v_l2_537_valid WHERE schRank = {worst_rk['schRank']} GROUP BY 1",
                    )
                )

    stitched_crntis_sorted = sorted(stitched_crnti_set)
    dtx_rids_sorted = sorted(dtx_driven_resource_ids)
    anom_rids_sorted = sorted(anomalous_resource_ids)
    intact_rids_sorted = sorted(intact_resource_ids)
    inv_phy_1_triggered = bool(anom_rids_sorted and intact_rids_sorted and not ni_any_degraded)
    active_sub_entities = {
        "cell_keys": list(anchor.cell_keys),
        "crntis": stitched_crntis_sorted if single_ue_stitch else list(anchor.crntis),
        "anomalous_streams": sorted(anomalous_streams),
        "anomalous_resource_ids": anom_rids_sorted,
        "intact_resource_ids": intact_rids_sorted,
        "dtx_driven_resource_ids": dtx_rids_sorted,
    }

    parts_hl: list[str] = []
    if dtx_rids_sorted:
        parts_hl.append(f"[DTX先验] dtx_driven_resource_ids={dtx_rids_sorted}")
    if inv_phy_1_triggered:
        parts_hl.append(
            f"[INV-PHY-1] 局部资源掉底 resourceId={anom_rids_sorted} 且同频完好={intact_rids_sorted}、底噪平稳（证伪外界环境统一恶化）"
        )
    parts_hl.append(f"同锚点 [{anchor.ref_wall_range or 'W_ref'} vs {anchor.anom_wall_range or 'W_anom'}] 跨层拆解完成：")
    if single_ue_stitch:
        parts_hl.append(
            f"单终端 UDT 串联时间轴口径（已将 {len(stitched_crntis_sorted)} 个接力 CRNTI 视为同一物理终端整体对比 W_ref vs W_anom）"
        )
    if l2_section.get("metric_contrasts"):
        deg_l2 = [f"{x['metric']}({x['delta']:+.2f}{x['unit']})" for x in l2_section["metric_contrasts"] if x["verdict"] == "DEGRADED"]
        parts_hl.append("L2 劣化项=" + (", ".join(deg_l2) if deg_l2 else "无显著劣化"))
    if anomalous_streams:
        parts_hl.append(f"L1 异常空间流={anomalous_streams}")
    if anom_rids_sorted:
        parts_hl.append(f"L1 掉底 resourceId={anom_rids_sorted} (完好={intact_rids_sorted})")
    dd_hl = format_drilldown_highlights(drilldown_candidates, max_items=3)
    if dd_hl:
        parts_hl.append(dd_hl)

    summary_out: dict[str, Any] = {
        "op": "decompose_window_contrast",
        "anchor": anchor.model_dump(),
        "queried_entity_whitelist": _build_probe_entity_whitelist(
            anchor,
            extra_crntis=stitched_crntis_sorted if single_ue_stitch else None,
            resource_ids=[*anom_rids_sorted, *intact_rids_sorted],
        ),
        "dtx_driven_resource_ids": dtx_rids_sorted,
        "inv_phy_1_partial_resource_split": {
            "triggered": inv_phy_1_triggered,
            "degraded_resource_ids": anom_rids_sorted,
            "intact_resource_ids": intact_rids_sorted,
            "dtx_driven_resource_ids": dtx_rids_sorted,
            "ni_degraded": ni_any_degraded,
        },
        "l2_decomposition": l2_section,
        "l1_decomposition": l1_section,
        "active_sub_entities": active_sub_entities,
        "drilldown_candidates": drilldown_candidates,
        "child_chart_refs": child_refs,
        "child_chart_artifact_ids": child_ids,
        "chart_artifact_ids": child_ids,
    }
    if single_ue_stitch:
        summary_out["treat_crntis_as_single_ue"] = True
        summary_out["stitched_crntis"] = stitched_crntis_sorted
        summary_out["anchor"]["treat_crntis_as_single_ue"] = True
    if drilldown_candidates:
        summary_out["next_mining_leads"] = build_drilldown_next_mining_leads(drilldown_candidates, max_items=3)

    return rt.register_artifact(
        tool_name="stat_tool",
        op="decompose_window_contrast",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RESOURCE,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="decompose_window_contrast",
            dataset_ids=dataset_ids,
            metrics=[anchor.trigger_metric or "window_contrast"],
            evidence_type=EvidenceType.METRIC_COUPLING,
            drill_level=DrillLevel.RESOURCE,
            scope=scope,
        ),
        row_count=total_rows,
        brief_highlights="；".join(parts_hl),
        summary_dict=summary_out,
        claimable_metrics=claims,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )



__all__ = [
    "exec_decompose_window_contrast",
]
