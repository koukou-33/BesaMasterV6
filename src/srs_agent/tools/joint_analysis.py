"""原子工具 7：joint_analysis（L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步固化联合对照分析与批量出图）。"""

from __future__ import annotations

import time
from typing import Any

from ..data.duckdb_session import open_session_duckdb
from ..data.joint_l1_l2 import (
    compare_joint_ambr_ab,
    compute_l1_srs_user_summary_and_series,
    compute_l2_537_user_kpis,
    extract_ambr_crnti_mapping,
    extract_l2_537_user_series,
)
from ..reporting.chart_spec import (
    build_joint_group_metric_compare_chart_spec,
    build_joint_timeseries_chart_spec,
)
from ..schemas import (
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint


def _sort_ambr_keys(keys: list[str] | set[str]) -> list[str]:
    """按数值升序排列 AMBR 键（非纯数字时回退字典序），避免 '1000' 排在 '200' 之前。"""
    def _key(val: Any) -> tuple[int, float, str]:
        s = str(val).strip()
        try:
            return (0, float(s), s)
        except ValueError:
            return (1, 0.0, s)

    return sorted((str(k).strip() for k in keys), key=_key)


def run_joint_ambr_analysis(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    feature_flag_field: str = "codeUsrSpfFlag",
    target_ambrs: list[str] | None = None,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    max_ambr_charts: int = 30,
) -> tuple[ToolArtifact, list[ToolArtifact]]:
    """执行固化 5 步 L2 537 + L1 SRS 联合分析：
    - 单数据集：输出步骤 1~4（AMBR↔CRNTI 映射、L2 KPI、L2 双图 + L1 汇总与 3 组带 BWP 竖虚线时序图）；
    - 双数据集（A/B）：额外执行步骤 5，按相同 AMBR 拉齐 A/B 两组 KPI 差值表与 5 组并列分面对比图。
    返回 (主统计产物 ToolArtifact, 图表产物列表 list[ToolArtifact])。
    """
    t0 = time.perf_counter()
    qfp = compute_query_fingerprint(
        {
            "tool": "joint_analysis",
            "op": "joint_ambr_5step",
            "ds": list(dataset_ids),
            "feature_flag": feature_flag_field,
            "target_ambrs": sorted(target_ambrs) if target_ambrs else [],
            "scope": scope.model_dump() if scope else {},
        }
    )

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    claims: dict[str, ClaimableMetric] = {}
    limitations: list[str] = []
    chart_artifacts: list[ToolArtifact] = []
    per_ds_results: dict[str, Any] = {}
    row_count = 0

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
        has_l2 = bool(meta.get("has_l2"))
        l1_cols = set(meta.get("l1_columns") or [])
        l2_cols = set(meta.get("l2_columns") or [])

        if not has_l2:
            limitations.append("当前会话/数据集未挂载 L2 537 跟踪数据，无法执行基于 537 AMBR 的联合分析步骤 1~3。")
            art = rt.register_artifact(
                tool_name="joint_analysis",
                op="joint_ambr_5step",
                evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
                grain=DrillLevel.SEGMENT,
                coverage_status="unknown",
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="joint_analysis",
                    op="joint_ambr_5step",
                    dataset_ids=dataset_ids,
                    metrics=["ambr", "spectral_efficiency"],
                    evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
                    drill_level=DrillLevel.SEGMENT,
                    scope=scope,
                ),
                row_count=0,
                brief_highlights="未检测到 L2 537 跟踪数据，请先通过 attach-l2 挂载 537 CSV",
                summary_dict={"available": False, "has_l1": has_l1, "has_l2": False, "dataset_labels": labels},
                claimable_metrics={},
                limitations=limitations,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )
            return art, []

        if not has_l1:
            limitations.append("当前数据集未挂载 L1 SRS 跟踪数据，将仅输出 L2 537 步骤 1~3 指标与图表，跳过步骤 4 L1 SRS 统计。")

        # 针对每份数据集执行步骤 1 ~ 4
        for did in dataset_ids:
            mapping = extract_ambr_crnti_mapping(con, did, l2_cols)
            kpis = compute_l2_537_user_kpis(con, did, l2_cols)
            ambrs_dict = mapping.get("ambrs") or {}
            shared_set = set(mapping.get("shared_crntis_across_ambrs") or [])

            sel_ambrs = sorted(ambrs_dict.keys())
            if target_ambrs:
                t_set = {str(x).strip() for x in target_ambrs}
                sel_ambrs = [a for a in sel_ambrs if a in t_set]

            l2_series_per_ambr: dict[str, Any] = {}
            l1_per_ambr: dict[str, Any] = {}
            for ak in sel_ambrs:
                l2_series_per_ambr[ak] = extract_l2_537_user_series(con, did, ak, l2_cols)
                row_count += int(l2_series_per_ambr[ak].get("sample_count") or 0)
                if has_l1:
                    l1_per_ambr[ak] = compute_l1_srs_user_summary_and_series(
                        con,
                        did,
                        ambrs_dict[ak],
                        l1_cols,
                        feature_flag_field=feature_flag_field,
                        shared_crntis=shared_set,
                    )
                    row_count += int((l1_per_ambr[ak].get("summary") or {}).get("matched_srs_rows") or 0)

            per_ds_results[did] = {
                "dataset_id": did,
                "label": labels.get(did, did),
                "ambr_mapping": mapping,
                "l2_kpis": kpis,
                "l2_series_per_ambr": l2_series_per_ambr,
                "l1_per_ambr": l1_per_ambr,
            }

            # 注册单数据集内每个 AMBR 的核心 L2 + L1 可核验断言
            d_lbl = labels.get(did, did)
            for ak in sel_ambrs:
                ka = (kpis.get("per_ambr") or {}).get(ak) or {}
                for mk, unit, mlbl in (
                    ("spectral_efficiency", "Byte/RB", "谱效"),
                    ("srs_weight_ratio_pct", "%", "SRS权占比"),
                    ("pmi_weight_ratio_pct", "%", "PMI权占比"),
                    ("openloop_weight_ratio_pct", "%", "开环权占比"),
                    ("su_ratio_pct", "%", "SU占比"),
                    ("mu_ratio_pct", "%", "MU占比"),
                    ("mean_suRank", "", "均值 suRank"),
                    ("mean_schRank", "", "均值 schRank"),
                    ("mean_cw0SuMcs", "", "均值 cw0SuMcs"),
                    ("mean_tb0SchMcs", "", "均值 tb0SchMcs"),
                ):
                    if ka.get(mk) is not None:
                        claims[f"$.datasets.{did}.l2_kpis.{ak}.{mk}"] = ClaimableMetric(
                            metric_path=f"$.datasets.{did}.l2_kpis.{ak}.{mk}",
                            value=ka[mk],
                            unit=unit,
                            label=f"{d_lbl} AMBR={ak} {mlbl}",
                            is_exact_ratio=False,
                        )
                sa = (l1_per_ambr.get(ak) or {}).get("summary") or {}
                for mk, unit, mlbl in (
                    ("feature_activation_ratio_pct", "%", f"{feature_flag_field} 生效比例"),
                    ("mean_usrRsrp", "dBm", "均值 usrRsrp"),
                    ("mean_preSinr", "dB", "均值 preSinr"),
                    ("mean_srsUeNiDb", "dBm", "均值 srsUeNiDb"),
                    ("mean_cheReliaRho_0_norm", "", "均值 cheReliaRho[0]/32767"),
                    ("mean_cheReliaRho_1_norm", "", "均值 cheReliaRho[1]/32767"),
                    ("mean_instBfSinrGain_0", "dB", "均值 instBfSinrGain[0]"),
                    ("mean_instBfSinrGain_1", "dB", "均值 instBfSinrGain[1]"),
                ):
                    if sa.get(mk) is not None:
                        claims[f"$.datasets.{did}.l1_summary.{ak}.{mk}"] = ClaimableMetric(
                            metric_path=f"$.datasets.{did}.l1_summary.{ak}.{mk}",
                            value=sa[mk],
                            unit=unit,
                            label=f"{d_lbl} AMBR={ak} {mlbl}",
                            is_exact_ratio=False,
                            coverage_status=str(sa.get("coverage_status") or "complete"),
                        )

        # 步骤 5：双数据集时按相同 AMBR 拉齐 A/B 两组细化对比
        ab_comparison: dict[str, Any] | None = None
        is_ab_mode = len(dataset_ids) >= 2
        if is_ab_mode:
            did_a, did_b = dataset_ids[0], dataset_ids[1]
            ab_comparison = compare_joint_ambr_ab(
                per_ds_results[did_a],
                per_ds_results[did_b],
                label_a=labels.get(did_a, did_a),
                label_b=labels.get(did_b, did_b),
            )
            if not ab_comparison["common_ambrs"]:
                limitations.append(
                    f"两组数据集未找到相同 AMBR（{labels.get(did_a, did_a)} 独有: {ab_comparison['only_in_a']}；"
                    f"{labels.get(did_b, did_b)} 独有: {ab_comparison['only_in_b']}），严禁跨不同用户强行拉齐。"
                )
            ab_claims: dict[str, ClaimableMetric] = {}
            for ak in ab_comparison["common_ambrs"]:
                cmp_item = ab_comparison["per_ambr"][ak]
                for group_k, src_map in (("l2_diffs", cmp_item["l2_diffs"]), ("l1_diffs", cmp_item["l1_diffs"])):
                    for mk, dv in src_map.items():
                        for sub_k in ("a", "b", "delta", "rel_pct"):
                            if dv.get(sub_k) is not None:
                                unit = "%" if sub_k == "rel_pct" else ""
                                ab_claims[f"$.ab_comparison.per_ambr.{ak}.{group_k}.{mk}.{sub_k}"] = ClaimableMetric(
                                    metric_path=f"$.ab_comparison.per_ambr.{ak}.{group_k}.{mk}.{sub_k}",
                                    value=dv[sub_k],
                                    unit=unit,
                                    label=f"AMBR={ak} {dv['label']} ({sub_k})",
                                    is_exact_ratio=False,
                                )
            claims = {**ab_claims, **claims}

    # ---------- 生成固化 5 组标准时序图表（单组单面板 / A-B 双组上下拉齐分面） ----------
    def _register_joint_chart(
        *,
        chart_tag: str,
        ambr_key: str,
        title: str,
        subtitle: str,
        facets: list[dict[str, Any]],
        coverage_status: str = "complete",
    ) -> ToolArtifact | None:
        if not any(any(s.get("data") for s in (fc.get("series") or [])) for fc in facets):
            return None
        spec = build_joint_timeseries_chart_spec(
            artifact_id="pending",
            title=title,
            subtitle=subtitle,
            facets=facets,
            dataset_labels=labels,
            drill_level=DrillLevel.SEGMENT,
            coverage_status=coverage_status,
        )
        pts_cnt = sum(len(s.data) for s in spec.series)
        c_qfp = compute_query_fingerprint(
            {"tool": "joint_analysis_chart", "tag": chart_tag, "ambr": ambr_key, "ds": list(dataset_ids), "flag": feature_flag_field}
        )
        return rt.register_artifact(
            tool_name="joint_analysis",
            op=f"chart_{chart_tag}",
            evidence_type=EvidenceType.SCATTER_CHART,
            grain=DrillLevel.SEGMENT,
            coverage_status=coverage_status,
            query_fingerprint=c_qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="joint_analysis",
                op=f"chart_{chart_tag}_{ambr_key}",
                dataset_ids=dataset_ids,
                metrics=[chart_tag, ambr_key],
                evidence_type=EvidenceType.SCATTER_CHART,
                drill_level=DrillLevel.SEGMENT,
                scope=scope,
            ),
            row_count=pts_cnt,
            brief_highlights=f"已生成 {title}（{len(spec.series)} 条曲线，{len(spec.mark_lines)} 条 BWP/重配竖虚线）",
            summary_dict={
                "chart_tag": chart_tag,
                "ambr": ambr_key,
                "title": title,
                "mark_line_count": len(spec.mark_lines),
                "series_count": len(spec.series),
                "points": pts_cnt,
            },
            chart_spec=spec,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    def _build_5_charts_for_ambr(ambr_key: str, ds_pair: list[str]) -> None:
        is_pair = len(ds_pair) >= 2
        tag_suffix = "ab" if is_pair else "single"
        arm_desc = " vs ".join(labels.get(d, d) for d in ds_pair[:2])

        # 1) 步骤 3 图1：L2 suRank & schRank
        facets_rank: list[dict[str, Any]] = []
        facets_mcs: list[dict[str, Any]] = []
        facets_rho: list[dict[str, Any]] = []
        facets_bf: list[dict[str, Any]] = []
        facets_port: list[dict[str, Any]] = []

        for d_id in ds_pair[:2]:
            d_lbl = labels.get(d_id, d_id)
            ds_obj = per_ds_results[d_id]
            l2s = (ds_obj.get("l2_series_per_ambr") or {}).get(ambr_key) or {}
            l2_cells = [c for c in (l2s.get("cells") or []) if c]
            l2_rank_by_cell = l2s.get("rank_series_by_cell") or {}
            l2_mcs_by_cell = l2s.get("mcs_series_by_cell") or {}
            if len(l2_cells) > 1:
                for ck in l2_cells[:4]:
                    rs_c = l2_rank_by_cell.get(ck) or {}
                    ms_c = l2_mcs_by_cell.get(ck) or {}
                    f_lbl = f"{d_lbl} · 小区 {ck} · AMBR {ambr_key}"
                    s_sfx = f" ({d_lbl}/小区{ck})" if is_pair else f" (小区{ck})"
                    facets_rank.append(
                        {
                            "facet_label": f_lbl,
                            "y_axis_name": f"Rank (小区{ck})",
                            "series": [
                                {"name": f"suRank{s_sfx}", "data": rs_c.get("suRank") or [], "role": "normal"},
                                {"name": f"schRank{s_sfx}", "data": rs_c.get("schRank") or [], "role": "normal"},
                            ],
                            "mark_lines": [],
                        }
                    )
                    facets_mcs.append(
                        {
                            "facet_label": f_lbl,
                            "y_axis_name": f"MCS (小区{ck})",
                            "series": [
                                {"name": f"cw0SuMcs{s_sfx}", "data": ms_c.get("cw0SuMcs") or [], "role": "normal"},
                                {"name": f"tb0SchMcs{s_sfx}", "data": ms_c.get("tb0SchMcs") or [], "role": "normal"},
                            ],
                            "mark_lines": [],
                        }
                    )
            else:
                rs = l2s.get("rank_series") or {}
                ms = l2s.get("mcs_series") or {}
                c_tag = f" · 小区 {l2_cells[0]}" if (len(l2_cells) == 1 and l2_cells[0] != "default_cell") else ""
                facets_rank.append(
                    {
                        "facet_label": f"{d_lbl}{c_tag} · AMBR {ambr_key}",
                        "y_axis_name": f"Rank ({d_lbl})",
                        "series": [
                            {"name": f"suRank ({d_lbl})" if is_pair else "suRank", "data": rs.get("suRank") or [], "role": "normal"},
                            {"name": f"schRank ({d_lbl})" if is_pair else "schRank", "data": rs.get("schRank") or [], "role": "normal"},
                        ],
                        "mark_lines": [],
                    }
                )
                facets_mcs.append(
                    {
                        "facet_label": f"{d_lbl}{c_tag} · AMBR {ambr_key}",
                        "y_axis_name": f"MCS ({d_lbl})",
                        "series": [
                            {"name": f"cw0SuMcs ({d_lbl})" if is_pair else "cw0SuMcs", "data": ms.get("cw0SuMcs") or [], "role": "normal"},
                            {"name": f"tb0SchMcs ({d_lbl})" if is_pair else "tb0SchMcs", "data": ms.get("tb0SchMcs") or [], "role": "normal"},
                        ],
                        "mark_lines": [],
                    }
                )

            l1_obj = (ds_obj.get("l1_per_ambr") or {}).get(ambr_key) or {}
            l1_cells = [c for c in (l1_obj.get("cells") or []) if c]
            l1_by_cell = l1_obj.get("series_by_cell") or {}
            bwp_by_cell = l1_obj.get("bwp_mark_lines_by_cell") or {}
            flag_name = (l1_obj.get("summary") or {}).get("feature_flag_field") or feature_flag_field

            def _append_l1_facets(f_lbl: str, y_sfx: str, s_sfx: str, l1s_map: dict[str, Any], mls: list[dict[str, Any]]) -> None:
                rho_s = l1s_map.get("cheReliaRho_norm") or {}
                rho_list = [
                    {"name": f"cheReliaRho[0]/32767{s_sfx}", "data": rho_s.get("cheReliaRho[0]/32767") or [], "role": "normal"},
                    {"name": f"cheReliaRho[1]/32767{s_sfx}", "data": rho_s.get("cheReliaRho[1]/32767") or [], "role": "normal"},
                ]
                if rho_s.get("feature_flag"):
                    rho_list.append({"name": f"{flag_name}{s_sfx}", "data": rho_s["feature_flag"], "role": "flag_overlay"})
                facets_rho.append(
                    {
                        "facet_label": f_lbl,
                        "y_axis_name": f"ρ/32767 ({y_sfx})",
                        "series": rho_list,
                        "mark_lines": mls,
                    }
                )

                bf_s = l1s_map.get("instBfSinrGain") or {}
                bf_list = [
                    {"name": f"instBfSinrGain[0]{s_sfx}", "data": bf_s.get("instBfSinrGain[0]") or [], "role": "normal"},
                    {"name": f"instBfSinrGain[1]{s_sfx}", "data": bf_s.get("instBfSinrGain[1]") or [], "role": "normal"},
                ]
                if bf_s.get("feature_flag"):
                    bf_list.append({"name": f"{flag_name}{s_sfx}", "data": bf_s["feature_flag"], "role": "flag_overlay"})
                facets_bf.append(
                    {
                        "facet_label": f_lbl,
                        "y_axis_name": f"BF Gain dB ({y_sfx})",
                        "series": bf_list,
                        "mark_lines": mls,
                    }
                )

                pt_s = l1s_map.get("portFreqRsrpUser") or {}
                pt_list = [
                    {
                        "name": f"portFreqRsrpUser[{i}]{s_sfx}",
                        "data": pt_s.get(f"portFreqRsrpUser[{i}]") or [],
                        "role": "normal",
                    }
                    for i in range(4)
                ]
                if pt_s.get("feature_flag"):
                    pt_list.append({"name": f"{flag_name}{s_sfx}", "data": pt_s["feature_flag"], "role": "flag_overlay"})
                facets_port.append(
                    {
                        "facet_label": f_lbl,
                        "y_axis_name": f"Port RSRP dBm ({y_sfx})",
                        "series": pt_list,
                        "mark_lines": mls,
                    }
                )

            if len(l1_cells) > 1:
                for ck in l1_cells[:4]:
                    c_map = l1_by_cell.get(ck) or {}
                    c_mls = bwp_by_cell.get(ck) or []
                    _append_l1_facets(
                        f"{d_lbl} · 小区 {ck} · AMBR {ambr_key}",
                        f"{d_lbl}/小区{ck}" if is_pair else f"小区{ck}",
                        f" ({d_lbl}/小区{ck})" if is_pair else f" (小区{ck})",
                        c_map,
                        c_mls,
                    )
            else:
                l1s = l1_obj.get("series") or {}
                bwp_mls = l1_obj.get("bwp_mark_lines") or []
                c_tag = f" · 小区 {l1_cells[0]}" if (len(l1_cells) == 1 and l1_cells[0] != "default_cell") else ""
                _append_l1_facets(
                    f"{d_lbl}{c_tag} · AMBR {ambr_key}",
                    d_lbl,
                    f" ({d_lbl})" if is_pair else "",
                    l1s,
                    bwp_mls,
                )

        per_ambr_entries: list[dict[str, Any]] = []
        for tag, ttl, sub, fcs in (
            (f"l2_rank_{tag_suffix}", f"AMBR={ambr_key} L2 调度流数对比 (suRank / schRank)", f"537 跟踪 (schErrCode=0x0 & DRB · tti升序) · {arm_desc}", facets_rank),
            (f"l2_mcs_{tag_suffix}", f"AMBR={ambr_key} L2 调度 MCS 对比 (cw0SuMcs / tb0SchMcs)", f"537 跟踪 (schErrCode=0x0 & DRB · tti升序) · {arm_desc}", facets_mcs),
            (f"l1_rho_{tag_suffix}", f"AMBR={ambr_key} L1 信道可靠性 (cheReliaRho[0..1]/32767)", f"SRS 跟踪 · 竖虚线=bwpId切换/bwpReConfigFlag=1 · {arm_desc}", facets_rho),
            (f"l1_bfgain_{tag_suffix}", f"AMBR={ambr_key} L1 赋形增益 (instBfSinrGain[0..1])", f"SRS 跟踪 · 竖虚线=bwpId切换/bwpReConfigFlag=1 · {arm_desc}", facets_bf),
            (f"l1_port_rsrp_{tag_suffix}", f"AMBR={ambr_key} L1 分端口 RSRP (portFreqRsrpUser[0..3])", f"SRS 跟踪 · 竖虚线=bwpId切换/bwpReConfigFlag=1 · {arm_desc}", facets_port),
        ):
            ca = _register_joint_chart(chart_tag=tag, ambr_key=ambr_key, title=ttl, subtitle=sub, facets=fcs)
            if ca is not None:
                chart_artifacts.append(ca)
                per_ambr_entries.append(
                    {
                        "artifact_id": ca.artifact_id,
                        "ambr": ambr_key,
                        "chart_tag": tag,
                        "title": ttl,
                        "brief_highlights": ca.brief_highlights,
                        "evidence_type": ca.evidence_type.value,
                    }
                )

        # V-41 新增图 6：A/B 多组模式下绘制“相同指标在不同组的变化对比图”
        if is_pair and ab_comparison and ambr_key in (ab_comparison.get("per_ambr") or {}):
            cmp_ambr = ab_comparison["per_ambr"][ambr_key]
            la = str(ab_comparison.get("label_a") or labels.get(ds_pair[0], ds_pair[0]))
            lb = str(ab_comparison.get("label_b") or labels.get(ds_pair[1], ds_pair[1]))
            g_title = f"AMBR={ambr_key} 同指标跨组变化对比 ({la} vs {lb})"
            g_sub = f"相同 AMBR 拉齐跨组对比 · 上栏：全指标变化幅度；下栏：比例类(%)与调度/增益实测并列对比"
            g_spec = build_joint_group_metric_compare_chart_spec(
                artifact_id="pending",
                ambr_key=ambr_key,
                title=g_title,
                subtitle=g_sub,
                label_a=la,
                label_b=lb,
                l2_diffs=cmp_ambr.get("l2_diffs") or {},
                l1_diffs=cmp_ambr.get("l1_diffs") or {},
                dataset_labels=labels,
                drill_level=DrillLevel.SEGMENT,
                coverage_status="complete",
            )
            delta_cnt = len((g_spec.children_breakdown or {}).get("delta_items") or [])
            if delta_cnt > 0:
                g_tag = "ab_metric_change"
                g_qfp = compute_query_fingerprint(
                    {"tool": "joint_analysis_chart", "tag": g_tag, "ambr": ambr_key, "ds": list(dataset_ids), "flag": feature_flag_field}
                )
                g_art = rt.register_artifact(
                    tool_name="joint_analysis",
                    op=f"chart_{g_tag}",
                    evidence_type=EvidenceType.BAR_CHART,
                    grain=DrillLevel.SEGMENT,
                    coverage_status="complete",
                    query_fingerprint=g_qfp,
                    semantic_fingerprint=compute_semantic_fingerprint(
                        tool_name="joint_analysis",
                        op=f"chart_{g_tag}_{ambr_key}",
                        dataset_ids=dataset_ids,
                        metrics=[g_tag, ambr_key],
                        evidence_type=EvidenceType.BAR_CHART,
                        drill_level=DrillLevel.SEGMENT,
                        scope=scope,
                    ),
                    row_count=delta_cnt,
                    brief_highlights=f"已生成 {g_title}（覆盖 {delta_cnt} 项 L1+L2 核心指标跨组变化对比）",
                    summary_dict={
                        "chart_tag": g_tag,
                        "ambr": ambr_key,
                        "title": g_title,
                        "mark_line_count": 0,
                        "series_count": 3,
                        "points": delta_cnt,
                    },
                    chart_spec=g_spec,
                    latency_ms=(time.perf_counter() - t0) * 1000.0,
                )
                chart_artifacts.append(g_art)
                per_ambr_entries.append(
                    {
                        "artifact_id": g_art.artifact_id,
                        "ambr": ambr_key,
                        "chart_tag": g_tag,
                        "title": g_title,
                        "brief_highlights": g_art.brief_highlights,
                        "evidence_type": g_art.evidence_type.value,
                    }
                )

        if per_ambr_entries:
            chart_artifacts_by_ambr[ambr_key] = per_ambr_entries

    chart_artifacts_by_ambr: dict[str, list[dict[str, Any]]] = {}

    if is_ab_mode and ab_comparison:
        ab_comparison["common_ambrs"] = _sort_ambr_keys(ab_comparison.get("common_ambrs") or [])
        ab_comparison["only_in_a"] = _sort_ambr_keys(ab_comparison.get("only_in_a") or [])
        ab_comparison["only_in_b"] = _sort_ambr_keys(ab_comparison.get("only_in_b") or [])
        target_chart_ambrs = ab_comparison["common_ambrs"]
        if target_ambrs:
            t_set = {str(x).strip() for x in target_ambrs}
            target_chart_ambrs = [a for a in target_chart_ambrs if a in t_set]
        for ak in target_chart_ambrs[:max_ambr_charts]:
            _build_5_charts_for_ambr(ak, dataset_ids[:2])
    else:
        did0 = dataset_ids[0]
        ambr_keys = _sort_ambr_keys(((per_ds_results[did0].get("ambr_mapping") or {}).get("ambrs") or {}).keys())
        if target_ambrs:
            t_set = {str(x).strip() for x in target_ambrs}
            ambr_keys = [a for a in ambr_keys if a in t_set]
        for ak in ambr_keys[:max_ambr_charts]:
            _build_5_charts_for_ambr(ak, [did0])

    # 剥离海量点阵后再落盘 summary_dict（点阵已存入各自 ChartSpec JSON），保持主产物轻盈清晰
    compact_datasets: dict[str, Any] = {}
    for did, obj in per_ds_results.items():
        compact_datasets[did] = {
            "dataset_id": did,
            "label": obj["label"],
            "ambr_mapping": obj["ambr_mapping"],
            "l2_kpis": (obj.get("l2_kpis") or {}).get("per_ambr") or {},
            "l1_summary": {ak: (v.get("summary") or {}) for ak, v in (obj.get("l1_per_ambr") or {}).items()},
            "bwp_mark_counts": {ak: len(v.get("bwp_mark_lines") or []) for ak, v in (obj.get("l1_per_ambr") or {}).items()},
        }

    if is_ab_mode and ab_comparison:
        hl = (
            f"已完成 A/B 两组 L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步联合对照分析："
            f"拉齐共有 AMBR {len(ab_comparison['common_ambrs'])} 个（{', '.join(ab_comparison['common_ambrs'][:5])}），"
            f"产出 {len(chart_artifacts)} 张标准时序对比图（含 BWP 切换/重配竖虚线）"
        )
    else:
        did0 = dataset_ids[0]
        n_ambr = int(((per_ds_results[did0].get("ambr_mapping") or {}).get("ambr_count")) or 0)
        hl = (
            f"已完成单数据集 L2 537 + L1 SRS 联合分析（步骤 1~4）："
            f"识别 {n_ambr} 个 AMBR 用户，产出 {len(chart_artifacts)} 张标准时序图（含 BWP 切换/重配竖虚线）"
        )

    summary_art = rt.register_artifact(
        tool_name="joint_analysis",
        op="joint_ambr_5step",
        evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
        grain=DrillLevel.SEGMENT,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="joint_analysis",
            op="joint_ambr_5step",
            dataset_ids=dataset_ids,
            metrics=["ambr", "spectral_efficiency", feature_flag_field],
            evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
            drill_level=DrillLevel.SEGMENT,
            scope=scope,
        ),
        row_count=row_count,
        brief_highlights=hl,
        summary_dict={
            "available": True,
            "mode": "ab_aligned" if is_ab_mode else "single_dataset",
            "premise": "对比测试中用户 AMBR 保持不变；单次测试内一个 AMBR 可能对应多个 CRNTI",
            "l2_filter": "schErrCode==0x0 AND schType==DRB",
            "feature_flag_field": feature_flag_field,
            "dataset_labels": labels,
            "datasets": compact_datasets,
            "ab_comparison": ab_comparison,
            "generated_chart_artifact_ids": [a.artifact_id for a in chart_artifacts],
            "chart_artifacts_by_ambr": chart_artifacts_by_ambr,
            "max_ambr_charts": max_ambr_charts,
        },
        claimable_metrics=claims,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
    return summary_art, chart_artifacts
