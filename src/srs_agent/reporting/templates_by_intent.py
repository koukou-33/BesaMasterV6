"""全意图确定性零幻觉报告与对话摘要模板库（v6.2）。

职责：
1. 完整承接并 100% 保持 v6.1 全部十类意图报告与 `chat_summary` 模板（V-01 ~ V-45 零回归）；
2. `SUPPLEMENT_FACTS`、`CROSS_PLAN_CORRELATE`、因果耦合与 NI 子组渲染模板已拆分至
   `templates_l2_joint.py`，并在本模块显式重导出以保证 100% 向后兼容。
"""

from __future__ import annotations

import re
from typing import Any

from ..knowledge.catalog import KnowledgeCatalog
from ..schemas import (
    AnalysisContext,
    EvidenceType,
    InvestigationPlan,
    PrimaryIntent,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from .templates_l2_joint import (  # noqa: F401
    TDD_REMOTE_CLI_CONCEPT_ID,
    TDD_REMOTE_CLI_CONCEPT_NOTE,
    _BARE_STAT_NUM_IN_NOTE_RE,
    _build_subgroup_ni_sections,
    _format_domain_fact_tag,
    build_cross_plan_chat_summary,
    build_cross_plan_correlation_report,
    build_deterministic_causal_chat_summary,
    build_deterministic_causal_report,
    build_deterministic_pairwise_chat_summary,
    build_deterministic_pairwise_coupling_report,
    build_supplement_facts_chat_summary,
    build_supplement_facts_refinement_report,
    clean_qualitative_evidence,
    extract_user_metric_definitions,
    first_sentence,
    sanitize_chat_summary_text,
    sanitize_prose_numbers,
    sanitize_rf_physics_note,
)


def _build_multi_metric_stats_section(
    artifacts: list[ToolArtifact],
    claim_index: dict[tuple[str, str], str],
    *,
    primary_metric: str = "",
) -> tuple[str, str]:
    """UAT-05：当 ANOMALY_DIAGNOSE 同时采集了多指标 STATS_SUMMARY（如 TA + RSRP），
    补充输出次级指标及全指标的分小区定量统计摘要（100% 绑定 {{claim:id}}）。
    """
    stats_art = next((a for a in artifacts if a.evidence_type == EvidenceType.STATS_SUMMARY), None)
    if stats_art is None:
        return "", ""
    stats_map = (stats_art.summary_dict or {}).get("metrics") or {}
    valid_metrics = [
        (m_name, st)
        for m_name, st in stats_map.items()
        if isinstance(st, dict) and int(st.get("valid_cnt") or 0) > 0
    ]
    secondary_items = [
        (m_name, st)
        for m_name, st in valid_metrics
        if not primary_metric or m_name.lower() != primary_metric.lower()
    ]
    if not secondary_items:
        return "", ""

    def _sc(mp: str) -> str | None:
        cid = claim_index.get((stats_art.artifact_id, mp))
        return f"{{{{claim:{cid}}}}}" if cid else None

    rep_lines = ["**伴随观测指标定量统计（多指标协同核查）**"]
    chat_bits: list[str] = []
    for m_name, st in secondary_items[:4]:
        by_cell = st.get("by_cell") or {}
        if len(by_cell) >= 2:
            cell_parts: list[str] = []
            for ck in sorted(by_cell.keys())[:6]:
                c_p50 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p50")
                c_p95 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p95")
                c_min = _sc(f"$.metrics.{m_name}.by_cell.{ck}.min")
                c_max = _sc(f"$.metrics.{m_name}.by_cell.{ck}.max")
                segs = [
                    s
                    for s in (
                        f"P50={c_p50}" if c_p50 else "",
                        f"P95={c_p95}" if c_p95 else "",
                        f"范围 {c_min}~{c_max}" if (c_min and c_max) else "",
                    )
                    if s
                ]
                if segs:
                    cell_parts.append(f"小区 `{ck}`（{'，'.join(segs)}）")
            if cell_parts:
                rep_lines.append(f"- **`{m_name}` 分小区统计**：{'；'.join(cell_parts)}。")
                c_g50 = _sc(f"$.metrics.{m_name}.p50")
                c_g95 = _sc(f"$.metrics.{m_name}.p95")
                if c_g50:
                    chat_bits.append(f"`{m_name}` P50={c_g50}" + (f"/P95={c_g95}" if c_g95 else ""))
        else:
            c_p50 = _sc(f"$.metrics.{m_name}.p50")
            c_p95 = _sc(f"$.metrics.{m_name}.p95")
            c_min = _sc(f"$.metrics.{m_name}.min")
            c_max = _sc(f"$.metrics.{m_name}.max")
            segs = [
                s
                for s in (
                    f"P50={c_p50}" if c_p50 else "",
                    f"P95={c_p95}" if c_p95 else "",
                    f"范围 {c_min}~{c_max}" if (c_min and c_max) else "",
                )
                if s
            ]
            if segs:
                rep_lines.append(f"- **`{m_name}` 统计**：{'，'.join(segs)}。")
                if c_p50:
                    chat_bits.append(f"`{m_name}` P50={c_p50}" + (f"/P95={c_p95}" if c_p95 else ""))

    if len(rep_lines) <= 1:
        return "", ""
    chat_line = ("- **伴随指标统计**：" + "；".join(chat_bits)) if chat_bits else ""
    return "\n".join(rep_lines), chat_line


def _build_sql_exploration_sections(
    artifacts: list[ToolArtifact],
    claim_index: dict[tuple[str, str], str],
) -> tuple[str, list[str]]:
    """IB-08：将只读聚合 SQL_EXPLORATION 结果（如 L2 537 rank>1 vs rank<=1 误码/BLER/NACK 分组对比）
    渲染为零幻觉 Markdown 表格与对话摘要行（全量 {{claim:id}} 绑定）。
    """
    sql_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SQL_EXPLORATION), None)
    if sql_art is None:
        return "", []
    sd = sql_art.summary_dict or {}
    rows = sd.get("sql_rows") or []
    cols = sd.get("columns") or (list(rows[0].keys()) if rows and isinstance(rows[0], dict) else [])
    if not rows or not cols:
        return "", []

    purpose = str(sd.get("purpose") or "条件分组交叉统计")
    # 筛选具有有效 claim 或标签的列（最多 8 列保持可读）
    show_cols = list(cols)[:8]
    tbl_lines = [
        f"**{purpose}**",
        "| " + " | ".join(f"`{c}`" for c in show_cols) + " |",
        "| " + " | ".join("---" for _ in show_cols) + " |",
    ]
    chat_lines: list[str] = []
    for i, r in enumerate(rows[:12]):
        cells: list[str] = []
        row_bits: list[str] = []
        grp_lbl = ""
        for c in show_cols:
            val = r.get(c)
            cid = claim_index.get((sql_art.artifact_id, f"$.sql_rows[{i}].{c}"))
            if cid:
                tag = f"{{{{claim:{cid}}}}}"
                cells.append(tag)
                if c in ("total_cnt", "avg_bler", "p50_bler", "high_bler_pct", "nack_pct", "err_code_pct"):
                    row_bits.append(f"`{c}`={tag}")
            elif isinstance(val, (int, float)) and not isinstance(val, bool):
                cells.append("—")
            else:
                s_val = str(val if val is not None else "—")
                cells.append(s_val)
                if not grp_lbl:
                    grp_lbl = s_val
        tbl_lines.append("| " + " | ".join(cells) + " |")
        if row_bits and i < 2:
            chat_lines.append(f"- **{grp_lbl or '分组'}**：" + "，".join(row_bits[:4]))

    return "\n".join(tbl_lines), chat_lines


def _build_secondary_intent_sections(
    ctx: AnalysisContext,
    artifacts: list[ToolArtifact],
    claim_index: dict[tuple[str, str], str],
) -> tuple[list[str], list[str]]:
    """IB-07：为复合问句中由 secondary_intents 并发采集的次级证据（数据质量盘点 / 突变扫描 / 特性审计）
    生成零幻觉补充章节与对话摘要行，避免复合问题只回答其中一项。
    """
    rep_secs: list[str] = []
    chat_secs: list[str] = []
    sec_set = set(ctx.intent.secondary_intents or [])

    if PrimaryIntent.DATA_AUDIT in sec_set and ctx.intent.primary_intent != PrimaryIntent.DATA_AUDIT:
        schema_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SCHEMA_OVERVIEW), None)
        if schema_art is not None:
            ds_map = (schema_art.summary_dict or {}).get("datasets") or {}
            s_lines = ["**附：数据质量与覆盖度盘点（复合任务并发核查）**"]
            for did, dobj in list(ds_map.items())[:2]:
                c_vr = claim_index.get((schema_art.artifact_id, f"$.datasets.{did}.valid_rows"))
                c_dr = claim_index.get((schema_art.artifact_id, f"$.datasets.{did}.audit_dropped_rows"))
                c_cc = claim_index.get((schema_art.artifact_id, f"$.datasets.{did}.cell_count"))
                cov = dobj.get("coverage_status") or "unknown"
                parts = [
                    p
                    for p in (
                        f"有效样本 {{{{claim:{c_vr}}}}}" if c_vr else "",
                        f"流控/异常剔除 {{{{claim:{c_dr}}}}}" if c_dr else "",
                        f"覆盖小区 {{{{claim:{c_cc}}}}}" if c_cc else "",
                        f"覆盖状态 `{cov}`",
                    )
                    if p
                ]
                if parts:
                    s_lines.append("- " + "，".join(parts) + "。")
            if len(s_lines) > 1:
                rep_secs.append("\n".join(s_lines))
                chat_secs.append("- **数据质量**：" + s_lines[1].lstrip("- ").rstrip("。"))

    if PrimaryIntent.ANOMALY_DIAGNOSE in sec_set and ctx.intent.primary_intent != PrimaryIntent.ANOMALY_DIAGNOSE:
        cp_art = next((a for a in artifacts if a.evidence_type == EvidenceType.CHANGEPOINT_SCAN), None)
        if cp_art is not None:
            cp_d = (cp_art.summary_dict or {}).get("changepoint_scan") or {}
            cps_s = cp_d.get("changepoints") or []
            m_cp = str(cp_d.get("metric") or "指标")
            c_ep = claim_index.get((cp_art.artifact_id, "$.changepoint_scan.event_cluster_count"))
            c_raw = claim_index.get((cp_art.artifact_id, "$.changepoint_scan.total_detected_changepoints"))
            cp_lines = [f"**附：`{m_cp}` 突变扫描结果（复合任务并发核查）**"]
            if cps_s:
                cnt_s = (
                    f"共识别 {{{{claim:{c_ep}}}}} 独立事件"
                    if c_ep
                    else (f"共检出 {{{{claim:{c_raw}}}}} 突变" if c_raw else "检出显著突变")
                )
                cp_lines.append(f"- 总体：{cnt_s}。")
                for i, ev in enumerate(cps_s[:4]):
                    cb = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_before"))
                    ca = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_after"))
                    cd = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].step_delta"))
                    if cb and ca and cd:
                        cp_lines.append(
                            f"- 小区 {ev['cell_key']} 于 {ev['wall_time']} (SFN {ev['sfn']}) {ev['pattern']}："
                            f"{{{{claim:{cb}}}}} → {{{{claim:{ca}}}}}（跳变 {{{{claim:{cd}}}}}）。"
                        )
                ev0 = cps_s[0]
                cb0 = claim_index.get((cp_art.artifact_id, "$.changepoint_scan.changepoints[0].value_before"))
                ca0 = claim_index.get((cp_art.artifact_id, "$.changepoint_scan.changepoints[0].value_after"))
                if cb0 and ca0:
                    chat_secs.append(
                        f"- **`{m_cp}` 突变**：{cnt_s}（代表事件：小区 {ev0['cell_key']} SFN {ev0['sfn']} {{{{claim:{cb0}}}}}→{{{{claim:{ca0}}}}}）"
                    )
            else:
                c_obs = claim_index.get((cp_art.artifact_id, "$.changepoint_scan.total_samples"))
                obs_s = f"在 {{{{claim:{c_obs}}}}} 有效样本内" if c_obs else "在当前样本内"
                cp_lines.append(f"- `{m_cp}` {obs_s}未检出显著阶跃突变，整体走势平稳。")
                chat_secs.append(f"- **`{m_cp}` 突变**：{obs_s}未检出显著阶跃突变")
            rep_secs.append("\n".join(cp_lines))

    return rep_secs, chat_secs


def build_deterministic_chat_summary_template(
    *,
    ctx: AnalysisContext,
    artifacts: list[ToolArtifact],
    claims: list[VerifiedClaim],
    claim_index: dict[tuple[str, str], str],
    causal_context: dict[str, Any],
    actual_time_range: Any,
    unparsed_warn_prefix: str,
    memory: SessionWorkingMemory | None = None,
    plan_action: str = "",
    linked_plans: list[InvestigationPlan] | None = None,
) -> str:
    """为所有意图及 SUPPLEMENT_FACTS / CROSS_PLAN_CORRELATE 分支生成精简 100% {{claim:id}} 绑定的 chat_summary 模板。"""
    if plan_action == "CROSS_PLAN_CORRELATE" and memory is not None and linked_plans:
        return build_cross_plan_chat_summary(
            memory=memory,
            linked_plans=linked_plans,
            claims=claims,
            unparsed_warn_prefix=unparsed_warn_prefix,
        )

    if plan_action == "SUPPLEMENT_FACTS" and memory is not None and memory.background.active_facts():
        return build_supplement_facts_chat_summary(
            memory=memory,
            artifacts=artifacts,
            claims=claims,
            claim_index=claim_index,
            unparsed_warn_prefix=unparsed_warn_prefix,
        )

    time_tag = ""
    if ctx.scope.wall_time_range is not None:
        ts0, ts1 = ctx.scope.wall_time_range
        if ts0 and ts1:
            time_tag = f"（{ts0} ~ {ts1}）"
        elif ts0:
            time_tag = f"（{ts0} 之后）"
        elif ts1:
            time_tag = f"（{ts1} 之前）"
    warn_pfx = f"{unparsed_warn_prefix}\n" if unparsed_warn_prefix else ""

    joint_art = next((a for a in artifacts if a.evidence_type == EvidenceType.JOINT_L1_L2_ANALYSIS), None)
    coup_art = next((a for a in artifacts if a.evidence_type == EvidenceType.METRIC_COUPLING), None)
    cp_art = next((a for a in artifacts if a.evidence_type == EvidenceType.CHANGEPOINT_SCAN), None)
    act_art = next((a for a in artifacts if a.evidence_type == EvidenceType.ACTIVATION_RATIO), None)
    stats_art = next((a for a in artifacts if a.evidence_type == EvidenceType.STATS_SUMMARY), None)
    schema_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SCHEMA_OVERVIEW), None)

    if joint_art is not None:
        jd = joint_art.summary_dict or {}
        flag_col_j = str(jd.get("feature_flag_field") or "codeUsrSpfFlag")

        def _jc(mp: str) -> str | None:
            cid = claim_index.get((joint_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        def _sort_ambr(keys_it: Any) -> list[str]:
            def _k(v: Any) -> tuple[int, float, str]:
                s = str(v).strip()
                try:
                    return (0, float(s), s)
                except ValueError:
                    return (1, 0.0, s)

            return sorted((str(x).strip() for x in (keys_it or [])), key=_k)

        if not jd.get("available"):
            return (
                f"{warn_pfx}**L2 537 联合分析受阻**：\n"
                "- 当前会话缺少 L2 537 跟踪数据，请挂载 537 CSV 后重试。"
            )

        ds_dict = jd.get("datasets") or {}
        if jd.get("focus_mode") == "feature_activation" or ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT:
            lines: list[str] = []
            if jd.get("mode") == "ab_aligned" and jd.get("ab_comparison"):
                ab = jd["ab_comparison"]
                common = _sort_ambr(ab.get("common_ambrs") or [])
                la, lb = ab.get("label_a") or "Arm A", ab.get("label_b") or "Arm B"
                ds_keys_ab = list(ds_dict.keys())
                did_a = ds_keys_ab[0] if len(ds_keys_ab) >= 1 else ""
                did_b = ds_keys_ab[1] if len(ds_keys_ab) >= 2 else ""
                c_common = _jc("$.ab_comparison.common_ambr_count")
                common_s = f"，共 {c_common}AMBR" if c_common else ""
                lines.append(f"{warn_pfx}**各 AMBR `{flag_col_j}` 非空生效比例对比**（{la} vs {lb}{common_s}）：")
                for ak in common[:3]:
                    ca_v = _jc(f"$.datasets.{did_a}.l1_summary.{ak}.feature_activation_ratio_pct")
                    cb_v = _jc(f"$.datasets.{did_b}.l1_summary.{ak}.feature_activation_ratio_pct")
                    cd_v = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.delta")
                    sa_o = ((ds_dict.get(did_a) or {}).get("l1_summary") or {}).get(ak) or {}
                    sb_o = ((ds_dict.get(did_b) or {}).get("l1_summary") or {}).get(ak) or {}
                    pa = ca_v or ("无SRS匹配" if sa_o.get("l1_match_status") == "no_srs_match" else "标志位全空")
                    pb = cb_v or ("无SRS匹配" if sb_o.get("l1_match_status") == "no_srs_match" else "标志位全空")
                    d_s = f"（变化 {cd_v}）" if cd_v else ""
                    lines.append(f"- AMBR={ak}：{pa} vs {pb}{d_s}")
                if len(common) > 3:
                    lines.append("- 其余 AMBR 及 NULL/未匹配全量明细见右侧报告。")
                return "\n".join(lines[:5])

            lines.append(f"{warn_pfx}**各 AMBR `{flag_col_j}` 非空生效比例审计**{time_tag}（主口径已剔除 NULL/DTX）：")
            for did, dobj in list(ds_dict.items())[:2]:
                ca = dobj.get("l1_coverage_audit") or {}
                c_tot = _jc(f"$.datasets.{did}.l1_coverage_audit.total_ambr_count")
                c_ok = _jc(f"$.datasets.{did}.l1_coverage_audit.matched_with_flag_count")
                c_an = _jc(f"$.datasets.{did}.l1_coverage_audit.flag_all_null_count")
                c_nm = _jc(f"$.datasets.{did}.l1_coverage_audit.no_srs_match_count")
                cov_parts = [
                    p
                    for p in (
                        f"共识别 {c_tot}" if c_tot else "",
                        f"有效非空 {c_ok}" if c_ok else "",
                        f"全空 {c_an}" if (c_an and int(ca.get("flag_all_null_count") or 0) > 0) else "",
                        f"无 SRS 匹配 {c_nm}" if (c_nm and int(ca.get("no_srs_match_count") or 0) > 0) else "",
                    )
                    if p
                ]
                if cov_parts:
                    lines.append("- **覆盖概览**：" + "，".join(cov_parts))
                l1_map = dobj.get("l1_summary") or {}
                all_ambrs = _sort_ambr(((dobj.get("ambr_mapping") or {}).get("ambrs") or {}).keys())
                ok_tags: list[str] = []
                for ak in all_ambrs:
                    sa = l1_map.get(ak) or {}
                    if sa.get("l1_match_status") == "matched_with_flag":
                        c_act = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_pct")
                        if c_act:
                            ok_tags.append(f"AMBR={ak} 为 {c_act}")
                    if len(ok_tags) >= 3:
                        break
                if ok_tags:
                    lines.append("- **有效生效比例**：" + "、".join(ok_tags))
                all_null_aks = ca.get("flag_all_null_ambrs") or []
                no_match_aks = ca.get("no_srs_match_ambrs") or []
                if all_null_aks or no_match_aks:
                    sp_parts: list[str] = []
                    if all_null_aks:
                        sp_parts.append(f"AMBR={all_null_aks[0]} 等标志位全空不按零值统计")
                    if no_match_aks:
                        sp_parts.append("无 SRS 匹配 AMBR 详见右侧明细表")
                    lines.append("- **口径说明**：" + "；".join(sp_parts))
            return "\n".join(lines[:5])

        if jd.get("mode") == "ab_aligned" and jd.get("ab_comparison"):
            ab = jd["ab_comparison"]
            common = _sort_ambr(ab.get("common_ambrs") or [])
            la, lb = ab.get("label_a") or "Arm A", ab.get("label_b") or "Arm B"
            if not common:
                return (
                    f"{warn_pfx}**L2 537 + L1 SRS 联合对照未对齐**：\n"
                    "- 两组数据间未匹配到相同 AMBR，已按规范拒绝跨用户强行拉齐。"
                )
            c_common = _jc("$.ab_comparison.common_ambr_count")
            common_s = f"，拉齐 {c_common}AMBR" if c_common else ""
            lines = [f"{warn_pfx}**L2 537 + L1 SRS 联合对照结论**（{la} vs {lb}{common_s}）："]
            for ak in common[:3]:
                c_se_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.a")
                c_se_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.b")
                c_se_rel = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.rel_pct")
                c_srs_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.srs_weight_ratio_pct.a")
                c_srs_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.srs_weight_ratio_pct.b")
                c_act_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.a")
                c_act_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.b")
                segs: list[str] = []
                if c_se_a and c_se_b:
                    r_s = f"（{c_se_rel}）" if c_se_rel else ""
                    segs.append(f"谱效 {c_se_a}→{c_se_b}{r_s}")
                if c_srs_a and c_srs_b:
                    segs.append(f"SRS权 {c_srs_a}%→{c_srs_b}%")
                if c_act_a and c_act_b:
                    segs.append(f"生效 {c_act_a}%→{c_act_b}%")
                if segs:
                    lines.append(f"- AMBR={ak}：" + "，".join(segs))
            if len(common) > 3:
                lines.append("- 其余 AMBR 与完整 L1/L2 指标拆解见右侧报告。")
            return "\n".join(lines[:5])

        lines = [f"{warn_pfx}**L2 537 + L1 SRS 联合分析摘要**{time_tag}："]
        for did, dobj in list(ds_dict.items())[:2]:
            ambrs = _sort_ambr(((dobj.get("ambr_mapping") or {}).get("ambrs") or {}).keys() or (dobj.get("l2_kpis") or {}).keys())
            for ak in ambrs[:3]:
                c_se = _jc(f"$.datasets.{did}.l2_kpis.{ak}.spectral_efficiency")
                c_srs = _jc(f"$.datasets.{did}.l2_kpis.{ak}.srs_weight_ratio_pct")
                c_act = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_pct")
                segs = [
                    s
                    for s in (
                        f"谱效 {c_se}" if c_se else "",
                        f"SRS权 {c_srs}" if c_srs else "",
                        f"生效 {c_act}" if c_act else "",
                    )
                    if s
                ]
                if segs:
                    lines.append(f"- AMBR={ak}：" + "，".join(segs))
                if len(lines) >= 4:
                    break
        if len(lines) == 1:
            lines.append("- 已完成 L2 537 与 L1 SRS 联合关联，详细分项见右侧报告。")
        return "\n".join(lines[:5])

    if coup_art is not None and ctx.intent.primary_intent == PrimaryIntent.METRIC_COUPLING:
        coup_data = coup_art.summary_dict.get("coupling") or {}
        if coup_data.get("mode") == "co_moving_scan":
            body = build_deterministic_causal_chat_summary(
                ctx=ctx,
                coup_art=coup_art,
                coup_data=coup_data,
                claim_index=claim_index,
                causal_context=causal_context,
            )
            return f"{warn_pfx}{body}"
        body = build_deterministic_pairwise_chat_summary(
            ctx=ctx,
            coup_art=coup_art,
            coup_data=coup_data,
            claim_index=claim_index,
        )
        return f"{warn_pfx}{body}"

    _, sub_chat_line = _build_subgroup_ni_sections(artifacts, claim_index)
    _, sql_chat_lines = _build_sql_exploration_sections(artifacts, claim_index)
    _, sec_chat_lines = _build_secondary_intent_sections(ctx, artifacts, claim_index)

    if cp_art is not None and not (act_art is not None and ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT):
        cp_data = cp_art.summary_dict.get("changepoint_scan") or {}
        cps = cp_data.get("changepoints") or []
        divs = cp_data.get("cross_cell_divergences") or []
        metric_name = cp_data.get("metric") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标")
        _, multi_stats_chat_line = _build_multi_metric_stats_section(
            artifacts, claim_index, primary_metric=metric_name
        )

        def _cpc(mp: str) -> str | None:
            cid = claim_index.get((cp_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        if cps:
            c_ep = _cpc("$.changepoint_scan.event_cluster_count")
            c_sust = _cpc("$.changepoint_scan.sustained_step_episode_count")
            c_spike = _cpc("$.changepoint_scan.isolated_spike_episode_count")
            c_raw = _cpc("$.changepoint_scan.total_detected_changepoints")
            if c_ep and c_sust and c_spike:
                hdr = f"{warn_pfx}**`{metric_name}` 突变扫描结论**{time_tag}（共 {c_ep} 独立事件：持续阶跃 {c_sust}、孤立毛刺 {c_spike}）："
            elif c_raw:
                hdr = f"{warn_pfx}**`{metric_name}` 突变扫描结论**{time_tag}（共检出 {c_raw}显著突变）："
            else:
                hdr = f"{warn_pfx}**`{metric_name}` 突变扫描结论**{time_tag}（已检出显著突变）："
            lines = [hdr]
            for i, ev in enumerate(cps[:2]):
                cid_b = _cpc(f"$.changepoint_scan.changepoints[{i}].value_before")
                cid_a = _cpc(f"$.changepoint_scan.changepoints[{i}].value_after")
                cid_d = _cpc(f"$.changepoint_scan.changepoints[{i}].step_delta")
                if cid_b and cid_a and cid_d:
                    lines.append(
                        f"- 小区 {ev['cell_key']} 于 {ev['wall_time']} (SFN {ev['sfn']}) {ev['pattern']}：{cid_b} → {cid_a}（跳变 {cid_d}）"
                    )
            if sql_chat_lines:
                lines.extend(sql_chat_lines[:2])
            elif sub_chat_line:
                lines.append(sub_chat_line)
            elif cp_data.get("has_same_frame_asymmetric_changepoint"):
                stable_cells = [c["cell_key"] for c in (cp_data.get("cell_summaries") or []) if c.get("stable")]
                if stable_cells:
                    lines.append(f"- 同帧对照：小区 {', '.join(stable_cells[:3])} 保持平稳，确认为跨小区不对称突变")
            elif divs:
                cid_ad = _cpc("$.changepoint_scan.cross_cell_divergences[0].abs_diff")
                if cid_ad:
                    dv0 = divs[0]
                    lines.append(f"- 跨小区最大同帧差值 {cid_ad}（{dv0['wall_time']}，SFN {dv0['sfn']}）")
            if multi_stats_chat_line:
                lines.append(multi_stats_chat_line)
            lines.extend(sec_chat_lines[:2])
            return "\n".join(lines[:6])

        if int(cp_data.get("total_samples") or 0) == 0:
            atr = cp_data.get("actual_time_range") or actual_time_range
            atr_s = f"（数据集覆盖 {atr[0]} ~ {atr[1]}）" if atr else ""
            return (
                f"{warn_pfx}**`{metric_name}` 指定范围命中 0 条样本**：\n"
                f"- 请核对时间窗口或筛选条件{atr_s}后重试。"
            )

        c_obs = _cpc("$.changepoint_scan.total_samples")
        obs_line = f"- 在 {c_obs}有效样本内未检出显著阶跃突变。" if c_obs else "- 在当前观测样本内未检出显著阶跃突变。"
        lines = [
            f"{warn_pfx}**`{metric_name}` 整体走势平稳**{time_tag}：",
            obs_line,
        ]
        if sql_chat_lines:
            lines.extend(sql_chat_lines[:2])
        if sub_chat_line:
            lines.append(sub_chat_line)
        if multi_stats_chat_line:
            lines.append(multi_stats_chat_line)
        if divs and not sql_chat_lines:
            cid_ad = _cpc("$.changepoint_scan.cross_cell_divergences[0].abs_diff")
            if cid_ad:
                dv0 = divs[0]
                lines.append(f"- 跨小区最大同帧差值 {cid_ad}（{dv0['wall_time']}，SFN {dv0['sfn']}）")
        lines.extend(sec_chat_lines[:2])
        return "\n".join(lines[:6])

    if act_art is not None:
        act_map = act_art.summary_dict.get("activation") or {}
        ds_labels = act_art.summary_dict.get("dataset_labels") or {}
        flag_col = act_art.summary_dict.get("flag_field") or "codeUsrSpfFlag"

        def _ac(mp: str) -> str | None:
            cid = claim_index.get((act_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        lines = [f"{warn_pfx}**SPF（`{flag_col}`）特性生效审计摘要**{time_tag}："]
        if not act_map:
            lim_msg = (
                sanitize_prose_numbers(str(act_art.limitations[0]))
                if act_art.limitations
                else "当前数据集未包含 L1 SRS 特性标志位数据，无法统计 SPF 生效比例"
            )
            lines.append(f"- **能力边界**：{lim_msg}")
            lines.extend(sec_chat_lines[:2])
            return "\n".join(lines[:5])
        for did, ar in list(act_map.items())[:2]:
            d_lbl = ds_labels.get(did) or did
            c_valid = _ac(f"$.activation.{did}.funnel.valid_flow_rows")
            c_on = _ac(f"$.activation.{did}.funnel.flag_on_cnt")
            c_off = _ac(f"$.activation.{did}.funnel.flag_off_cnt")
            c_on_pct = _ac(f"$.activation.{did}.funnel.observed_on_pct")
            c_off_pct = _ac(f"$.activation.{did}.funnel.observed_off_pct")
            tag_ds = f"「{d_lbl}」" if len(act_map) > 1 else "样本漏斗"
            if not ar.get("available"):
                v_s = f"（有效样本 {c_valid}）" if c_valid else ""
                lines.append(f"- **{tag_ds}**：`{flag_col}` 缺失或全为空{v_s}")
                continue
            if c_on and c_off:
                v_s = f"有效 {c_valid}，" if c_valid else ""
                on_s = f"（{c_on_pct}）" if c_on_pct else ""
                off_s = f"（{c_off_pct}）" if c_off_pct else ""
                lines.append(f"- **{tag_ds}**：{v_s}生效 ON {c_on}{on_s}、未生效 OFF {c_off}{off_s}")

            ob = ar.get("off_breakdown") or {}
            if ob and int(ob.get("off_total") or 0) > 0:
                ranked_reasons = sorted(
                    [
                        (idx_r, r_it)
                        for idx_r, r_it in enumerate(ob.get("reasons") or [])
                        if r_it.get("available") and int(r_it.get("cnt") or 0) > 0
                    ],
                    key=lambda pair: int(pair[1].get("cnt") or 0),
                    reverse=True,
                )
                if ranked_reasons:
                    r0_idx, r0 = ranked_reasons[0]
                    cr_cnt = _ac(f"$.activation.{did}.off_breakdown.reasons[{r0_idx}].cnt")
                    cr_pct = _ac(f"$.activation.{did}.off_breakdown.reasons[{r0_idx}].pct_of_off")
                    if cr_cnt and cr_pct:
                        r2_s = f"；次因 {ranked_reasons[1][1]['label']}" if len(ranked_reasons) > 1 else ""
                        lines.append(f"- **首要未生效原因**：{r0['label']} 命中 {cr_cnt}（占 OFF {cr_pct}）{r2_s}")
                elif int(ob.get("residual_off_cnt") or 0) > 0:
                    c_res = _ac(f"$.activation.{did}.off_breakdown.residual_off_cnt")
                    if c_res:
                        lines.append(f"- **未生效原因**：5 条件全满足仍未生效（残余待查 {c_res}）")
            if ar.get("coverage_status") == "partial":
                lines.append("- **覆盖提示**：存在流控丢弃（partial），以上为已观测切片构成")
        lines.extend(sec_chat_lines[:2])
        return "\n".join(lines[:6])

    if (
        stats_art is not None
        and ctx.intent.primary_intent == PrimaryIntent.METRIC_OBSERVE
        and any(int((st or {}).get("valid_cnt") or 0) > 0 for st in (stats_art.summary_dict.get("metrics") or {}).values())
    ):
        prof_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SERIES_PROFILE), None)
        stats_map = stats_art.summary_dict.get("metrics") or {}

        def _sc(mp: str) -> str | None:
            cid = claim_index.get((stats_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        def _pc(mp: str) -> str | None:
            if prof_art is None:
                return None
            cid = claim_index.get((prof_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        valid_items = [
            (m_name, st)
            for m_name, st in stats_map.items()
            if isinstance(st, dict) and int(st.get("valid_cnt") or 0) > 0
        ]
        m_hdr = "、".join(f"`{m}`" for m, _ in valid_items[:2])
        lines = [f"{warn_pfx}**{m_hdr} 指标观测摘要**{time_tag}："]
        if len(valid_items) == 1:
            m_name, st = valid_items[0]
            by_cell = st.get("by_cell") or {}
            if len(by_cell) >= 2:
                for ck in sorted(by_cell.keys())[:3]:
                    cst = by_cell[ck]
                    c_p50 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p50")
                    c_p95 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p95")
                    c_jit = _pc(f"$.profiles.{m_name}.by_cell.{ck}.jitter_mean_abs_diff")
                    sd_v = float(cst.get("std_dev") or 0.0)
                    rng_v = (
                        float(cst["max"]) - float(cst["min"])
                        if (cst.get("min") is not None and cst.get("max") is not None)
                        else 0.0
                    )
                    stab = "平稳" if (sd_v <= 1e-6 or rng_v <= 1e-6) else ("波动明显" if sd_v >= 5.0 else "轻微波动")
                    segs = [
                        s
                        for s in (
                            f"P50={c_p50}" if c_p50 else "",
                            f"P95={c_p95}" if c_p95 else "",
                            f"抖动率={c_jit}" if c_jit else "",
                        )
                        if s
                    ]
                    if segs:
                        lines.append(f"- 小区 {ck}（{stab}）：" + "，".join(segs))
                if len(by_cell) > 3:
                    c_ccnt = _sc(f"$.metrics.{m_name}.cell_count")
                    ccnt_s = f"共 {c_ccnt}小区，" if c_ccnt else "多小区场景，"
                    lines.append(f"- {ccnt_s}完整分小区分布与标准差见右侧报告。")
            else:
                g_p50 = _sc(f"$.metrics.{m_name}.p50")
                g_p95 = _sc(f"$.metrics.{m_name}.p95")
                g_min = _sc(f"$.metrics.{m_name}.min")
                g_max = _sc(f"$.metrics.{m_name}.max")
                segs = [
                    s
                    for s in (
                        f"P50={g_p50}" if g_p50 else "",
                        f"P95={g_p95}" if g_p95 else "",
                        f"范围 {g_min} ~ {g_max}" if (g_min and g_max) else "",
                    )
                    if s
                ]
                if segs:
                    lines.append("- " + "，".join(segs))
        else:
            for m_name, st in valid_items[:3]:
                g_p50 = _sc(f"$.metrics.{m_name}.p50")
                g_p95 = _sc(f"$.metrics.{m_name}.p95")
                by_cell = st.get("by_cell") or {}
                c_ccnt = _sc(f"$.metrics.{m_name}.cell_count")
                c_hint = (f"（{c_ccnt}小区）" if c_ccnt else "（多小区）") if len(by_cell) >= 2 else ""
                segs = [
                    s
                    for s in (
                        f"P50={g_p50}" if g_p50 else "",
                        f"P95={g_p95}" if g_p95 else "",
                    )
                    if s
                ]
                if segs:
                    lines.append(f"- `{m_name}`{c_hint}：" + "，".join(segs))
        if sub_chat_line:
            lines.append(sub_chat_line)
        if sql_chat_lines:
            lines.extend(sql_chat_lines[:2])
        lines.extend(sec_chat_lines[:2])
        return "\n".join(lines[:6])

    if schema_art is not None and ctx.intent.primary_intent == PrimaryIntent.DATA_AUDIT:
        sd_s = schema_art.summary_dict or {}
        ds_map = sd_s.get("datasets") or {}
        lines = [f"{warn_pfx}**数据盘点与质量审计摘要**{time_tag}："]
        for did, dobj in list(ds_map.items())[:2]:
            c_vr = claim_index.get((schema_art.artifact_id, f"$.datasets.{did}.valid_rows"))
            c_dr = claim_index.get((schema_art.artifact_id, f"$.datasets.{did}.audit_dropped_rows"))
            c_cc = claim_index.get((schema_art.artifact_id, f"$.datasets.{did}.cell_count"))
            cells = dobj.get("cell_keys") or []
            cov = dobj.get("coverage_status") or "unknown"
            v_s = f"有效 {{{{claim:{c_vr}}}}}" if c_vr else ""
            d_s = f"，流控剔除 {{{{claim:{c_dr}}}}}" if c_dr else ""
            cell_s = f"（{{{{claim:{c_cc}}}}}小区，覆盖 {cov}）" if (cells and c_cc) else f"（覆盖 {cov}）"
            lines.append(f"- {v_s}{d_s}{cell_s}")
        l2_txt = "已挂载" if sd_s.get("has_l2_537") else "未挂载"
        lines.append(f"- L2 537 状态：{l2_txt}，完整字段与覆盖明细见右侧报告。")
        return "\n".join(lines[:4])

    if ctx.scope.wall_time_range is not None and all(a.row_count == 0 for a in artifacts):
        atr_s = f"（数据集覆盖 {actual_time_range[0]} ~ {actual_time_range[1]}）" if actual_time_range else ""
        return f"{warn_pfx}**指定时间范围内命中 0 条有效样本**：\n- 请核对时间点{atr_s}后重试。"
    if claims:
        lines = [f"{warn_pfx}**`{ctx.intent.primary_intent.value}` 核验摘要**{time_tag}："]
        for c in claims[:3]:
            lines.append(f"- {c.claim_text}：{{{{claim:{c.claim_id}}}}}")
        return "\n".join(lines)
    return f"{warn_pfx}已完成 `{ctx.intent.primary_intent.value}` 盘点，详细证据产物与局限性见右侧报告。"


def build_deterministic_report_template(
    *,
    ctx: AnalysisContext,
    catalog: KnowledgeCatalog,
    artifacts: list[ToolArtifact],
    claims: list[VerifiedClaim],
    claim_index: dict[tuple[str, str], str],
    causal_context: dict[str, Any],
    actual_time_range: Any,
    unparsed_warn_prefix: str,
    prefix: str,
    memory: SessionWorkingMemory | None = None,
    plan_action: str = "",
    linked_plans: list[InvestigationPlan] | None = None,
) -> str:
    """构建全意图确定性主报告 Markdown 模板（100% {{claim:id}} 锚定）。"""
    if plan_action == "CROSS_PLAN_CORRELATE" and memory is not None and linked_plans:
        return build_cross_plan_correlation_report(
            memory=memory,
            linked_plans=linked_plans,
            artifacts=artifacts,
            claims=claims,
            claim_index=claim_index,
            unparsed_warn_prefix=unparsed_warn_prefix,
            prefix=prefix,
        )

    if plan_action == "SUPPLEMENT_FACTS" and memory is not None and memory.background.active_facts():
        return build_supplement_facts_refinement_report(
            ctx=ctx,
            memory=memory,
            artifacts=artifacts,
            claims=claims,
            claim_index=claim_index,
            causal_context=causal_context,
            unparsed_warn_prefix=unparsed_warn_prefix,
            prefix=prefix,
        )

    joint_art = next((a for a in artifacts if a.evidence_type == EvidenceType.JOINT_L1_L2_ANALYSIS), None)
    coup_art = next((a for a in artifacts if a.evidence_type == EvidenceType.METRIC_COUPLING), None)
    cp_art = next((a for a in artifacts if a.evidence_type == EvidenceType.CHANGEPOINT_SCAN), None)
    cp_data = (cp_art.summary_dict.get("changepoint_scan") or {}) if cp_art else {}
    cps = cp_data.get("changepoints") or []
    divs = cp_data.get("cross_cell_divergences") or []

    def _build_div_note() -> str:
        if not cp_art or not divs:
            return ""
        div_clauses: list[str] = []
        for j, dv in enumerate(divs[:3]):
            cid_va = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].val_a"))
            cid_vb = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].val_b"))
            cid_ad = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].abs_diff"))
            cid_md = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.cross_cell_divergences[{j}].median_abs_diff"))
            if cid_va and cid_vb and cid_ad and cid_md:
                med_suffix = f"（全时段同帧差值中位数 {{{{claim:{cid_md}}}}}）" if j == 0 else ""
                div_clauses.append(
                    f"{dv['wall_time']} (SFN {dv['sfn']}) 小区 {dv['cell_a']} 为 {{{{claim:{cid_va}}}}}、"
                    f"小区 {dv['cell_b']} 为 {{{{claim:{cid_vb}}}}}，同帧差值 {{{{claim:{cid_ad}}}}}{med_suffix}"
                )
        if not div_clauses:
            return ""
        if len(div_clauses) == 1:
            return f"\n\n**跨小区同帧分歧**\n- 最大差距出现在 {div_clauses[0]}"
        return "\n\n**跨小区同帧最大差距与代表分歧**\n" + "\n".join(f"- {c}" for c in div_clauses)

    act_art = next((a for a in artifacts if a.evidence_type == EvidenceType.ACTIVATION_RATIO), None)

    if joint_art is not None:
        jd = joint_art.summary_dict or {}
        n_charts = len(jd.get("generated_chart_artifact_ids") or [])
        flag_col_j = str(jd.get("feature_flag_field") or "codeUsrSpfFlag")

        def _jc(mp: str) -> str | None:
            cid = claim_index.get((joint_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        def _sort_ambr_num(keys_it: Any) -> list[str]:
            def _k(v: Any) -> tuple[int, float, str]:
                s = str(v).strip()
                try:
                    return (0, float(s), s)
                except ValueError:
                    return (1, 0.0, s)

            return sorted((str(x).strip() for x in (keys_it or [])), key=_k)

        def _fmt_ambr_tags(aks: list[str]) -> str:
            return "、".join(f"`AMBR={a}`" for a in aks)

        def _build_unmatched_l1_notes(ds_dict_in: dict[str, Any]) -> list[str]:
            notes: list[str] = []
            for did_u, dobj_u in ds_dict_in.items():
                d_lbl_u = dobj_u.get("label") or did_u
                ca_u = dobj_u.get("l1_coverage_audit") or {}
                no_match_list = ca_u.get("no_srs_match_ambrs") or []
                all_null_list = ca_u.get("flag_all_null_ambrs") or []
                c_no_m = _jc(f"$.datasets.{did_u}.l1_coverage_audit.no_srs_match_count")
                c_all_n = _jc(f"$.datasets.{did_u}.l1_coverage_audit.flag_all_null_count")
                if no_match_list:
                    cnt_txt = f"{c_no_m}AMBR" if c_no_m else "部分 AMBR"
                    notes.append(
                        f"- 「{d_lbl_u}」有 {cnt_txt} 在 L1 SRS 跟踪中**无匹配样本**，无法计算 `{flag_col_j}` 生效比例：{_fmt_ambr_tags(no_match_list)}"
                    )
                if all_null_list:
                    cnt_txt = f"{c_all_n}AMBR" if c_all_n else "部分 AMBR"
                    notes.append(
                        f"- 「{d_lbl_u}」有 {cnt_txt} 虽匹配到 SRS 行，但 `{flag_col_j}` **非空有效样本为零（全 NULL 或全 DTX）**，无法计算非空生效比例：{_fmt_ambr_tags(all_null_list)}"
                    )
            return notes

        if not jd.get("available"):
            return f"{unparsed_warn_prefix}{prefix}当前会话缺少 L2 537 跟踪数据，请先挂载 537 CSV 后执行联合分析。"
        if jd.get("focus_mode") == "feature_activation" or ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT:
            ds_dict = jd.get("datasets") or {}
            sections: list[str] = []

            if jd.get("mode") == "ab_aligned" and jd.get("ab_comparison"):
                ab = jd["ab_comparison"]
                common = _sort_ambr_num(ab.get("common_ambrs") or [])
                la, lb = ab.get("label_a") or "Arm A", ab.get("label_b") or "Arm B"
                ds_keys_ab = list(ds_dict.keys())
                did_a = ds_keys_ab[0] if len(ds_keys_ab) >= 1 else ""
                did_b = ds_keys_ab[1] if len(ds_keys_ab) >= 2 else ""
                if common:
                    tbl_lines = [
                        f"**共有 AMBR 跨组 `{flag_col_j}` 非空有效生效比例对比（{la} vs {lb}）**",
                        f"| AMBR | {la} 非空生效比例 | {la} ON/非空 (NULL) | {lb} 非空生效比例 | {lb} ON/非空 (NULL) | 跨组变化 Δ |",
                        "| --- | --- | --- | --- | --- | --- |",
                    ]
                    for ak in common:
                        ca_val = _jc(f"$.datasets.{did_a}.l1_summary.{ak}.feature_activation_ratio_pct")
                        cb_val = _jc(f"$.datasets.{did_b}.l1_summary.{ak}.feature_activation_ratio_pct")
                        c_delta = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.delta")
                        sa_obj = ((ds_dict.get(did_a) or {}).get("l1_summary") or {}).get(ak) or {}
                        sb_obj = ((ds_dict.get(did_b) or {}).get("l1_summary") or {}).get(ak) or {}

                        def _fmt_arm_cell(did_x: str, s_obj: dict[str, Any], c_pct: str | None) -> tuple[str, str]:
                            st_x = str(s_obj.get("l1_match_status") or "no_srs_match")
                            if st_x == "no_srs_match":
                                return "无SRS匹配", "无SRS匹配样本"
                            if st_x == "matched_flag_all_null":
                                c_n_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_null_cnt")
                                return "标志位全空", f"NULL={c_n_x}" if c_n_x else "全NULL/全DTX"
                            c_on_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_on_cnt")
                            c_nn_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_non_null_cnt")
                            c_nl_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_null_cnt")
                            c_np_x = _jc(f"$.datasets.{did_x}.l1_summary.{ak}.feature_null_ratio_pct")
                            cnt_s = f"{c_on_x}/{c_nn_x}" if (c_on_x and c_nn_x) else "—"
                            if int(s_obj.get("feature_null_cnt") or 0) > 0 and c_nl_x:
                                np_s = f", 占{c_np_x}" if c_np_x else ""
                                cnt_s += f" (NULL={c_nl_x}{np_s})"
                            return (c_pct or "—"), cnt_s

                        pa_txt, da_txt = _fmt_arm_cell(did_a, sa_obj, ca_val)
                        pb_txt, db_txt = _fmt_arm_cell(did_b, sb_obj, cb_val)
                        tbl_lines.append(f"| AMBR={ak} | {pa_txt} | {da_txt} | {pb_txt} | {db_txt} | {c_delta or '—'} |")
                    sections.append("\n".join(tbl_lines))

            for did, dobj in ds_dict.items():
                d_lbl = dobj.get("label") or did
                ca = dobj.get("l1_coverage_audit") or {}
                c_tot = _jc(f"$.datasets.{did}.l1_coverage_audit.total_ambr_count")
                c_ok = _jc(f"$.datasets.{did}.l1_coverage_audit.matched_with_flag_count")
                c_an = _jc(f"$.datasets.{did}.l1_coverage_audit.flag_all_null_count")
                c_nm = _jc(f"$.datasets.{did}.l1_coverage_audit.no_srs_match_count")

                all_ambrs = _sort_ambr_num(((dobj.get("ambr_mapping") or {}).get("ambrs") or {}).keys())
                l1_sum_map = dobj.get("l1_summary") or {}
                ambr_map_raw = (dobj.get("ambr_mapping") or {}).get("ambrs") or {}

                ov_parts = []
                if c_tot:
                    ov_parts.append(f"共识别 {c_tot} AMBR")
                if c_ok:
                    ov_parts.append(f"具备有效非空标志位 {c_ok}")
                if c_an and int(ca.get("flag_all_null_count") or 0) > 0:
                    ov_parts.append(f"SRS匹配但标志位全空 {c_an}")
                if c_nm:
                    ov_parts.append(f"L1 SRS 无匹配样本 {c_nm}")

                ds_lines = [
                    f"**数据集「{d_lbl}」各 AMBR `{flag_col_j}` 生效比例明细**（{'；'.join(ov_parts)}）",
                    "| AMBR | SRS 匹配行 | 非空有效行 (ON / OFF) | NULL 空行 (占比) | 非空生效比例（主口径） | 含空参考比例 | 匹配状态 |",
                    "| --- | --- | --- | --- | --- | --- | --- |",
                ]
                for ak in all_ambrs:
                    sa = l1_sum_map.get(ak) or {}
                    st = str(sa.get("l1_match_status") or "no_srs_match")
                    c_srs_r = _jc(f"$.datasets.{did}.l1_summary.{ak}.matched_srs_rows")
                    c_nn = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_non_null_cnt")
                    c_on = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_on_cnt")
                    c_off = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_off_cnt")
                    c_nl = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_null_cnt")
                    c_np = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_null_ratio_pct")
                    c_act = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_pct")
                    c_incl = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_incl_null_pct")

                    if st == "no_srs_match":
                        ds_lines.append(
                            f"| AMBR={ak} | {c_srs_r or '无'} | — | — | **—** | — | 无 SRS 匹配样本 |"
                        )
                    elif st == "matched_flag_all_null":
                        nl_cell = f"{c_nl} ({c_np})" if (c_nl and c_np) else (c_nl or "全空")
                        ds_lines.append(
                            f"| AMBR={ak} | {c_srs_r or '—'} | {c_nn or '无'} | {nl_cell} | **—** | {c_incl or '—'} | 标志位全空(NULL)/全DTX |"
                        )
                    elif st == "flag_col_missing":
                        ds_lines.append(
                            f"| AMBR={ak} | {c_srs_r or '—'} | — | — | **—** | — | 缺少标志位列 |"
                        )
                    else:
                        nn_cell = f"{c_nn}（ON={c_on} / OFF={c_off}）" if (c_nn and c_on and c_off) else (c_nn or "—")
                        nl_cell = f"{c_nl} ({c_np})" if (c_nl and c_np) else (c_nl or "无")
                        st_txt = "正常（已剔除NULL）" if int(sa.get("feature_null_cnt") or 0) > 0 else "正常"
                        ds_lines.append(
                            f"| AMBR={ak} | {c_srs_r or '—'} | {nn_cell} | {nl_cell} | **{c_act or '—'}** | {c_incl or '—'} | {st_txt} |"
                        )
                sections.append("\n".join(ds_lines))

                no_match_aks = ca.get("no_srs_match_ambrs") or []
                all_null_aks = ca.get("flag_all_null_ambrs") or []
                decl_lines: list[str] = []
                if no_match_aks:
                    item_descs: list[str] = []
                    for ak_nm in no_match_aks:
                        crntis_nm = (ambr_map_raw.get(ak_nm) or {}).get("crnti_list") or []
                        c_tags = "、".join(f"CRNTI={c}" for c in crntis_nm[:4])
                        if len(crntis_nm) > 4:
                            c_tags += "等"
                        item_descs.append(f"`AMBR={ak_nm}`（{c_tags or '无CRNTI'}）")
                    nm_hdr = f"（共 {c_nm}AMBR）" if c_nm else ""
                    decl_lines.append(
                        f"- **L1 SRS 无匹配样本{nm_hdr}**："
                        + "；".join(item_descs)
                        + f" —— 上述 AMBR 在 537 跟踪中存在，但其关联 CRNTI 在 L1 SRS 有效跟踪中无任何匹配记录，因此无法计算 `{flag_col_j}` 生效比例。"
                    )
                if all_null_aks:
                    an_hdr = f"（共 {c_an}AMBR）" if c_an else ""
                    decl_lines.append(
                        f"- **SRS 匹配但标志位全空/全 DTX{an_hdr}**："
                        + _fmt_ambr_tags(all_null_aks)
                        + f" —— 虽匹配到 SRS 行，但 `{flag_col_j}` 非空有效样本为零，按非空口径不按零值比例统计以避免 NULL 稀释误导。"
                    )
                if decl_lines:
                    sections.append(f"**「{d_lbl}」未匹配 / 标志位全空 AMBR 显式声明**\n" + "\n".join(decl_lines))

            return (
                f"{unparsed_warn_prefix}{prefix}已完成按 AMBR 拆解的 `{flag_col_j}` 特性生效比例审计"
                f"（主口径 = **非空有效样本生效比例 = ON / 非空有效样本**，已剔除 DTX 与 `NULL` 空值，杜绝 NULL 稀释；"
                f"同时保留含空全量参考比例供核对，并全量覆盖所有 AMBR 与无 SRS 匹配声明，产出 {n_charts} 张专向对比图）：\n\n"
                + "\n\n".join(sections)
            )

        if jd.get("mode") == "ab_aligned" and jd.get("ab_comparison"):
            ab = jd["ab_comparison"]
            common = _sort_ambr_num(ab.get("common_ambrs") or [])
            la, lb = ab.get("label_a") or "Arm A", ab.get("label_b") or "Arm B"
            ds_dict = jd.get("datasets") or {}
            ds_keys_ab = list(ds_dict.keys())
            did_a = ds_keys_ab[0] if len(ds_keys_ab) >= 1 else ""
            did_b = ds_keys_ab[1] if len(ds_keys_ab) >= 2 else ""
            ambr_blocks: list[str] = []
            for ak in common[:10]:
                c_se_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.a")
                c_se_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.b")
                c_se_rel = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.rel_pct")
                c_srs_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.srs_weight_ratio_pct.a")
                c_srs_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.srs_weight_ratio_pct.b")
                c_su_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.su_ratio_pct.a")
                c_su_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.su_ratio_pct.b")
                c_rk_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_schRank.a")
                c_rk_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_schRank.b")
                c_mcs_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_tb0SchMcs.a")
                c_mcs_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l2_diffs.mean_tb0SchMcs.b")
                c_act_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.a")
                c_act_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.feature_activation_ratio_pct.b")
                c_rsrp_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_usrRsrp.a")
                c_rsrp_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_usrRsrp.b")
                c_sinr_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_preSinr.a")
                c_sinr_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_preSinr.b")
                c_bf_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_instBfSinrGain_0.a")
                c_bf_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_instBfSinrGain_0.b")
                c_rho_a = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_cheReliaRho_0_norm.a")
                c_rho_b = _jc(f"$.ab_comparison.per_ambr.{ak}.l1_diffs.mean_cheReliaRho_0_norm.b")

                l2_segs: list[str] = []
                if c_se_a and c_se_b:
                    r_txt = f"（相对变化 {c_se_rel}）" if c_se_rel else ""
                    l2_segs.append(f"谱效 {c_se_a} → {c_se_b}{r_txt}")
                if c_srs_a and c_srs_b:
                    l2_segs.append(f"SRS权占比 {c_srs_a}% → {c_srs_b}%")
                if c_su_a and c_su_b:
                    l2_segs.append(f"SU占比 {c_su_a}% → {c_su_b}%")
                if c_rk_a and c_rk_b:
                    l2_segs.append(f"均值 schRank {c_rk_a} → {c_rk_b}")
                if c_mcs_a and c_mcs_b:
                    l2_segs.append(f"均值 tb0SchMcs {c_mcs_a} → {c_mcs_b}")

                l1_segs: list[str] = []
                sa_cur = ((ds_dict.get(did_a) or {}).get("l1_summary") or {}).get(ak) or {}
                sb_cur = ((ds_dict.get(did_b) or {}).get("l1_summary") or {}).get(ak) or {}
                if c_act_a and c_act_b:
                    null_hint = ""
                    if int(sa_cur.get("feature_null_cnt") or 0) > 0 or int(sb_cur.get("feature_null_cnt") or 0) > 0:
                        null_hint = "（非空有效口径，已剔除NULL）"
                    l1_segs.append(f"特性生效比例 {c_act_a}% → {c_act_b}%{null_hint}")
                else:
                    st_a = str(sa_cur.get("l1_match_status") or "no_srs_match")
                    st_b = str(sb_cur.get("l1_match_status") or "no_srs_match")
                    if st_a != "matched_with_flag" or st_b != "matched_with_flag":
                        l1_segs.append(
                            f"特性生效比例（{la}: {c_act_a + '%' if c_act_a else ('无SRS匹配' if st_a == 'no_srs_match' else '标志位全空')} / "
                            f"{lb}: {c_act_b + '%' if c_act_b else ('无SRS匹配' if st_b == 'no_srs_match' else '标志位全空')}）"
                        )
                if c_rsrp_a and c_rsrp_b:
                    l1_segs.append(f"均值 usrRsrp {c_rsrp_a} → {c_rsrp_b} dBm")
                if c_sinr_a and c_sinr_b:
                    l1_segs.append(f"均值 preSinr {c_sinr_a} → {c_sinr_b} dB")
                if c_bf_a and c_bf_b:
                    l1_segs.append(f"均值 instBfSinrGain[0] {c_bf_a} → {c_bf_b} dB")
                if c_rho_a and c_rho_b:
                    l1_segs.append(f"均值 cheReliaRho[0]/32767 {c_rho_a} → {c_rho_b}")

                lines_a = [f"**AMBR={ak}（{la} vs {lb}）**"]
                if l2_segs:
                    lines_a.append("- **L2 537 调度**：" + "；".join(l2_segs))
                if l1_segs:
                    lines_a.append("- **L1 SRS 测量**：" + "；".join(l1_segs))
                ambr_blocks.append("\n".join(lines_a))

            unmatched_notes = _build_unmatched_l1_notes(ds_dict)
            if unmatched_notes:
                ambr_blocks.append("**L1 SRS 匹配覆盖声明**\n" + "\n".join(unmatched_notes))

            if ambr_blocks:
                c_common = _jc("$.ab_comparison.common_ambr_count")
                common_s = f"，共拉齐 {c_common}AMBR" if c_common else ""
                return (
                    f"{unparsed_warn_prefix}{prefix}已完成 L2 537 + L1 SRS 5 步联合对照分析"
                    f"（按 `schErrCode=0x0` & `DRB` 筛选{common_s}，产出 {n_charts} 张拉齐对比图，含 `bwpId` 切换与 `bwpReConfigFlag=1` 竖虚线）：\n\n"
                    + "\n\n".join(ambr_blocks)
                )
            return f"{unparsed_warn_prefix}{prefix}两组数据间未匹配到相同 AMBR，严禁跨不同用户强行拉齐，请核对两份 537 跟踪的用户 AMBR 配置。"

        ds_dict = jd.get("datasets") or {}
        ds_blocks_j: list[str] = []
        for did, dobj in ds_dict.items():
            d_lbl = dobj.get("label") or did
            ambrs = _sort_ambr_num(((dobj.get("ambr_mapping") or {}).get("ambrs") or {}).keys() or (dobj.get("l2_kpis") or {}).keys())
            l1_sum_map = dobj.get("l1_summary") or {}
            for ak in ambrs[:10]:
                c_se = _jc(f"$.datasets.{did}.l2_kpis.{ak}.spectral_efficiency")
                c_srs = _jc(f"$.datasets.{did}.l2_kpis.{ak}.srs_weight_ratio_pct")
                c_pmi = _jc(f"$.datasets.{did}.l2_kpis.{ak}.pmi_weight_ratio_pct")
                c_ol = _jc(f"$.datasets.{did}.l2_kpis.{ak}.openloop_weight_ratio_pct")
                c_su = _jc(f"$.datasets.{did}.l2_kpis.{ak}.su_ratio_pct")
                c_act = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_activation_ratio_pct")
                c_nl = _jc(f"$.datasets.{did}.l1_summary.{ak}.feature_null_cnt")
                c_rsrp = _jc(f"$.datasets.{did}.l1_summary.{ak}.mean_usrRsrp")
                c_sinr = _jc(f"$.datasets.{did}.l1_summary.{ak}.mean_preSinr")
                c_ni = _jc(f"$.datasets.{did}.l1_summary.{ak}.mean_srsUeNiDb")
                c_crnti_cnt = _jc(f"$.datasets.{did}.ambr_mapping.ambrs.{ak}.crnti_count")
                l2_s = [f"关联 {c_crnti_cnt} crnti"] if c_crnti_cnt else []
                if c_se:
                    l2_s.append(f"谱效 {c_se}")
                if c_srs and c_pmi and c_ol:
                    l2_s.append(f"权值占比 SRS={c_srs} / PMI={c_pmi} / OPENLOOP={c_ol}")
                if c_su:
                    l2_s.append(f"SU占比 {c_su}")
                if not l2_s:
                    l2_s.append("已完成 crnti 映射")
                l1_s: list[str] = []
                sa_cur = l1_sum_map.get(ak) or {}
                st_cur = str(sa_cur.get("l1_match_status") or "no_srs_match")
                if c_act:
                    nl_hint = f"（非空口径，已剔除 NULL {c_nl}）" if (int(sa_cur.get("feature_null_cnt") or 0) > 0 and c_nl) else "（非空口径）"
                    l1_s.append(f"特性生效比例 {c_act}{nl_hint}")
                elif st_cur == "no_srs_match":
                    l1_s.append("特性生效比例：无 L1 SRS 匹配样本")
                elif st_cur == "matched_flag_all_null":
                    l1_s.append("特性生效比例：标志位全空(NULL)/全DTX 无法计算")
                if c_rsrp and c_sinr and c_ni:
                    l1_s.append(f"均值 usrRsrp={c_rsrp}、preSinr={c_sinr}、srsUeNiDb={c_ni}")
                b_lines = [f"**「{d_lbl}」AMBR={ak}**", "- **L2 537 调度**：" + "；".join(l2_s)]
                if l1_s:
                    b_lines.append("- **L1 SRS 测量**：" + "；".join(l1_s))
                ds_blocks_j.append("\n".join(b_lines))

        unmatched_notes = _build_unmatched_l1_notes(ds_dict)
        if unmatched_notes:
            ds_blocks_j.append("**L1 SRS 匹配覆盖声明**\n" + "\n".join(unmatched_notes))

        return (
            f"{unparsed_warn_prefix}{prefix}已完成 L2 537 + L1 SRS 联合分析"
            f"（步骤 1~4，筛选 `schErrCode=0x0` & `DRB`，产出 {n_charts} 张标准时序图，含 `bwpId` 切换与 `bwpReConfigFlag=1` 竖虚线）：\n\n"
            + "\n\n".join(ds_blocks_j)
        )

    if coup_art is not None and ctx.intent.primary_intent == PrimaryIntent.METRIC_COUPLING:
        coup_data = coup_art.summary_dict.get("coupling") or {}
        if coup_data.get("mode") == "co_moving_scan":
            return build_deterministic_causal_report(
                ctx=ctx,
                coup_art=coup_art,
                coup_data=coup_data,
                claim_index=claim_index,
                causal_context=causal_context,
                unparsed_warn_prefix=unparsed_warn_prefix,
                prefix=prefix,
            )
        kb_art = next((a for a in artifacts if a.evidence_type == EvidenceType.KNOWLEDGE_RETRIEVAL), None)
        return build_deterministic_pairwise_coupling_report(
            ctx=ctx,
            catalog=catalog,
            coup_art=coup_art,
            coup_data=coup_data,
            claim_index=claim_index,
            knowledge_art=kb_art,
            unparsed_warn_prefix=unparsed_warn_prefix,
            prefix=prefix,
        )

    sub_rep_block, _ = _build_subgroup_ni_sections(artifacts, claim_index)
    sql_rep_block, _ = _build_sql_exploration_sections(artifacts, claim_index)
    sec_rep_blocks, _ = _build_secondary_intent_sections(ctx, artifacts, claim_index)

    def _append_extra_rep(base_text: str) -> str:
        extras = [b for b in (sub_rep_block, sql_rep_block, *sec_rep_blocks) if b]
        return f"{base_text}\n\n" + "\n\n".join(extras) if extras else base_text

    if cp_art is not None and not (act_art is not None and ctx.intent.primary_intent == PrimaryIntent.FEATURE_AUDIT):
        metric_name = cp_data.get("metric") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标")
        multi_stats_rep_block, _ = _build_multi_metric_stats_section(
            artifacts, claim_index, primary_metric=metric_name
        )

        def _append_cp_extras(base_text: str) -> str:
            if multi_stats_rep_block:
                return _append_extra_rep(f"{base_text}\n\n{multi_stats_rep_block}")
            return _append_extra_rep(base_text)

        div_note = _build_div_note()
        total_det = int(cp_data.get("total_detected_changepoints") or len(cps))
        bucket_map = cp_data.get("time_bucket_summary") or {}

        def _cpc(mp: str) -> str | None:
            cid = claim_index.get((cp_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        if cps:
            ev_lines: list[str] = []
            for i, ev in enumerate(cps[:12]):
                cid_b = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_before"))
                cid_a = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].value_after"))
                cid_d = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{i}].step_delta"))
                if cid_b and cid_a and cid_d:
                    osc_note = "，随后短时快速震荡回落" if ev.get("post_oscillation") else ""
                    ev_lines.append(
                        f"- 小区 {ev['cell_key']} 于 {ev['wall_time']} (SFN {ev['sfn']}, slot={ev['radio_slot']}) "
                        f"发生{ev['pattern']}（{{{{claim:{cid_b}}}}} → {{{{claim:{cid_a}}}}}，跳变 {{{{claim:{cid_d}}}}}{osc_note}）"
                    )
            asym_block = ""
            if cp_data.get("has_same_frame_asymmetric_changepoint"):
                stable_cells = [c["cell_key"] for c in (cp_data.get("cell_summaries") or []) if c.get("stable")]
                if stable_cells:
                    asym_block = f"\n\n**跨小区同帧对照**\n- 同帧期其他小区（{', '.join(stable_cells)}）保持平稳无突变，确认存在跨小区同帧不对称突变。"

            c_ep = _cpc("$.changepoint_scan.event_cluster_count")
            c_sust = _cpc("$.changepoint_scan.sustained_step_episode_count")
            c_spike = _cpc("$.changepoint_scan.isolated_spike_episode_count")
            c_raw = _cpc("$.changepoint_scan.total_detected_changepoints")
            cell_ep_map = cp_data.get("cell_episode_counts") or {}
            cell_ep_parts = [
                f"小区 {ck} {c_ce}"
                for ck in sorted(cell_ep_map.keys())[:10]
                if (c_ce := _cpc(f"$.changepoint_scan.cell_episode_counts.{ck}.total_episodes"))
            ]
            cell_ep_txt = f"；分小区独立事件：{'、'.join(cell_ep_parts)}" if cell_ep_parts else ""
            if c_ep and c_sust and c_spike and c_raw:
                header_cnt = (
                    f"`{metric_name}` 共识别 {c_ep}独立突变事件（同小区 160 ms 冷却窗口去重聚类："
                    f"持续阶跃/平台转移 {c_sust}、单帧/孤立毛刺 {c_spike}；对应 {c_raw}显著突变{cell_ep_txt}）"
                )
            elif c_raw:
                header_cnt = f"`{metric_name}` 共检出 {c_raw}显著突变"
            else:
                header_cnt = f"`{metric_name}` 已检出显著突变"
            if total_det > len(cps):
                c_disp = _cpc("$.changepoint_scan.displayed_changepoint_count")
                b_parts = [
                    f"{k} 段 {c_bk}"
                    for k in bucket_map.keys()
                    if (c_bk := _cpc(f"$.changepoint_scan.time_bucket_summary.{k}"))
                ]
                disp_s = f"精选展示 {c_disp}代表事件" if c_disp else "精选展示代表事件"
                b_suffix = f"；分时段原始跳变分布：{'、'.join(b_parts)}" if b_parts else ""
                header_cnt += f"（按时间分段与平台显著性{disp_s}{b_suffix}）"
            return _append_cp_extras(
                f"{unparsed_warn_prefix}{prefix}{header_cnt}：\n"
                + "\n".join(ev_lines)
                + asym_block
                + div_note
            )
        if int(cp_data.get("total_samples") or 0) == 0:
            atr = cp_data.get("actual_time_range") or actual_time_range
            atr_txt = f"，当前数据集实际覆盖时间范围为 {atr[0]} ~ {atr[1]}" if atr else ""
            return f"{unparsed_warn_prefix}{prefix}`{metric_name}` 在指定时间/过滤范围内命中 0 条样本{atr_txt}，请核对时间点后重试。"

        c_obs = _cpc("$.changepoint_scan.total_samples")
        otr = cp_data.get("observed_time_range")
        if otr and c_obs:
            otr_txt = f"（观测时间 {otr[0]} ~ {otr[1]}，共 {c_obs}样本）"
        elif otr:
            otr_txt = f"（观测时间 {otr[0]} ~ {otr[1]}）"
        elif c_obs:
            otr_txt = f"（共 {c_obs}样本）"
        else:
            otr_txt = ""
        return _append_cp_extras(
            f"{unparsed_warn_prefix}{prefix}`{metric_name}` 在指定范围内未检出显著阶跃突变{otr_txt}，整体走势平稳。{div_note}"
        )

    if act_art is not None:
        act_map = act_art.summary_dict.get("activation") or {}
        ds_labels = act_art.summary_dict.get("dataset_labels") or {}
        flag_col = act_art.summary_dict.get("flag_field") or "codeUsrSpfFlag"
        if not act_map:
            lim_msg = (
                sanitize_prose_numbers(str(act_art.limitations[0]))
                if act_art.limitations
                else "当前数据集未包含 L1 SRS 特性标志位数据，无法统计 SPF 特性生效比例"
            )
            return _append_extra_rep(
                f"{unparsed_warn_prefix}{prefix}**SPF（`{flag_col}`）特性生效审计受限**：\n- {lim_msg}。"
            )
        asks_off_reason = bool(re.search(r"(未生效|不生效|OFF|原因|为什么)", ctx.question, re.IGNORECASE))
        ds_blocks: list[str] = []
        for did, ar in act_map.items():
            d_label = ds_labels.get(did) or did

            def _c(mp: str) -> str | None:
                cid = claim_index.get((act_art.artifact_id, mp))
                return f"{{{{claim:{cid}}}}}" if cid else None

            fn = ar.get("funnel") or {}
            c_raw = _c(f"$.activation.{did}.funnel.raw_total_rows")
            c_drop = _c(f"$.activation.{did}.funnel.dropped_flow_rows")
            c_valid = _c(f"$.activation.{did}.funnel.valid_flow_rows")
            c_dtx = _c(f"$.activation.{did}.funnel.dtx_excluded_rows")
            c_eval = _c(f"$.activation.{did}.funnel.evaluated_rows")
            c_on = _c(f"$.activation.{did}.funnel.flag_on_cnt")
            c_off = _c(f"$.activation.{did}.funnel.flag_off_cnt")
            c_null = _c(f"$.activation.{did}.funnel.flag_null_cnt")
            c_other = _c(f"$.activation.{did}.funnel.flag_other_cnt")
            c_on_pct = _c(f"$.activation.{did}.funnel.observed_on_pct")
            c_off_pct = _c(f"$.activation.{did}.funnel.observed_off_pct")
            c_null_pct = _c(f"$.activation.{did}.funnel.observed_null_pct")

            seg_bullets: list[str] = []
            if c_raw and c_drop and c_valid:
                dtx_txt = (
                    f"，DTX 剔除 {c_dtx}，实际纳入统计 {c_eval}"
                    if (int(fn.get("dtx_excluded_rows") or 0) > 0 and c_dtx and c_eval)
                    else ""
                )
                seg_bullets.append(
                    f"- **数据漏斗**：原始总数据 {c_raw}，流控/异常过滤 {c_drop}，流控处理后有效数据 {c_valid}{dtx_txt}"
                )

            if not ar.get("available"):
                null_txt = f"（等效标志位为空（NULL）{c_null}，无生效记录）" if c_null else ""
                seg_bullets.append(f"- **生效标志位（`{flag_col}`）**：在当前数据集中缺失或全为空{null_txt}")
                sw = ar.get("switch_summary") or {}
                if sw:
                    c_sw_on = _c(f"$.activation.{did}.switch_summary.switch_on_cnt")
                    c_sw_off = _c(f"$.activation.{did}.switch_summary.switch_off_cnt")
                    c_sw_null = _c(f"$.activation.{did}.switch_summary.switch_null_cnt")
                    if c_sw_on and c_sw_off and c_sw_null:
                        seg_bullets.append(
                            f"- **特性开关（`srsSpfSwitch`）**：开启 {c_sw_on}、关闭 {c_sw_off}、为空 {c_sw_null}"
                        )
                ds_blocks.append(f"**数据集「{d_label}」SPF（`{flag_col}`）生效情况**\n" + "\n".join(seg_bullets))
                continue

            c_rnd_on = _c(f"$.activation.{did}.sounding_round.on_cnt")
            c_rnd_tot = _c(f"$.activation.{did}.sounding_round.total")
            c_rnd_off = _c(f"$.activation.{did}.sounding_round.off_cnt")
            c_rnd_unk = _c(f"$.activation.{did}.sounding_round.unknown_cnt")
            c_seg_on = _c(f"$.activation.{did}.segment.on_cnt")
            c_seg_tot = _c(f"$.activation.{did}.segment.total")
            c_rec_ratio = _c(f"$.activation.{did}.record.on_ratio")
            c_rnd_ratio = _c(f"$.activation.{did}.sounding_round.on_ratio")
            if c_on and c_off and c_null:
                other_txt = f"、其他异常枚举值 {c_other}" if (int(fn.get("flag_other_cnt") or 0) > 0 and c_other) else ""
                obs_scope = "（已观测有效样本内占比）" if ar.get("coverage_status") == "partial" else ""
                on_p = f"（占 {c_on_pct}）" if c_on_pct else ""
                off_p = f"（占 {c_off_pct}）" if c_off_pct else ""
                null_p = f"（占 {c_null_pct}）" if c_null_pct else ""
                ratio_txt = f"（条目级生效占比 {c_rec_ratio}）" if c_rec_ratio else ""
                seg_bullets.append(
                    f"- **生效标志位（`{flag_col}`）分布{obs_scope}**：生效（ON）{c_on}{on_p}、未生效（OFF）{c_off}{off_p}、标志位为空（NULL）{c_null}{null_p}{other_txt}{ratio_txt}"
                )

            ob = ar.get("off_breakdown") or {}
            off_bullet = ""
            if ob and int(ob.get("off_total") or 0) > 0:
                r_clauses: list[str] = []
                for r_idx, r_item in enumerate(ob.get("reasons") or []):
                    if r_item.get("available") and int(r_item.get("cnt") or 0) > 0:
                        cr_cnt = _c(f"$.activation.{did}.off_breakdown.reasons[{r_idx}].cnt")
                        cr_pct = _c(f"$.activation.{did}.off_breakdown.reasons[{r_idx}].pct_of_off")
                        if cr_cnt and cr_pct:
                            r_clauses.append(f"{r_item['label']} 命中 {cr_cnt}（占 OFF 内部 {cr_pct}）")
                c_res_cnt = _c(f"$.activation.{did}.off_breakdown.residual_off_cnt")
                c_res_pct = _c(f"$.activation.{did}.off_breakdown.residual_off_pct")
                c_unk_cnt = _c(f"$.activation.{did}.off_breakdown.unfilled_off_unknown_cnt")
                c_unk_pct = _c(f"$.activation.{did}.off_breakdown.unfilled_off_unknown_pct")
                if int(ob.get("residual_off_cnt") or 0) > 0 and c_res_cnt and c_res_pct:
                    r_clauses.append(f"5 条件全满足仍未生效（残余待查）{c_res_cnt}（占 OFF 内部 {c_res_pct}）")
                if int(ob.get("unfilled_off_unknown_cnt") or 0) > 0 and c_unk_cnt and c_unk_pct:
                    r_clauses.append(f"必要条件列缺失/为空暂未明原因 {c_unk_cnt}（占 OFF 内部 {c_unk_pct}）")

                l2 = ob.get("layer2_clues") or {}
                l2_parts: list[str] = []
                if int(l2.get("terminal_shape_mismatch_cnt") or 0) > 0:
                    cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.terminal_shape_mismatch_cnt")
                    if cl:
                        l2_parts.append(f"非 1T4R/2T4R 终端形态共现 {cl}")
                if int(l2.get("non_serving_comp_cnt") or 0) > 0:
                    cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.non_serving_comp_cnt")
                    if cl:
                        l2_parts.append(f"非服务协作测量(compFlag!=0)共现 {cl}")
                if int(l2.get("residual_screening_disabled_cnt") or 0) > 0:
                    cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.residual_screening_disabled_cnt")
                    if cl:
                        l2_parts.append(f"残余未生效中频分筛选关闭(spfFreqEnFlag=0) {cl}")
                if int(l2.get("residual_cdt_disabled_cnt") or 0) > 0:
                    cl = _c(f"$.activation.{did}.off_breakdown.layer2_clues.residual_cdt_disabled_cnt")
                    if cl:
                        l2_parts.append(f"残余未生效中 CDT 筛选关闭(spfFreqCdtEnFlag=0) {cl}")

                miss_cols = ob.get("missing_condition_columns") or []
                miss_txt = f"（当前数据缺少条件列：{', '.join(miss_cols)}）" if miss_cols else ""
                l2_line = f"\n- **Layer-2 辅助共现核查**：{'、'.join(l2_parts)}" if l2_parts else ""
                if r_clauses:
                    off_bullet = (
                        "- **未生效（OFF）非互斥多因拆解**（占已观测 OFF 切片内部比例，多条件可重叠）：\n"
                        + "\n".join(f"  - {rc}" for rc in r_clauses)
                        + (f"\n  - {miss_txt.strip('（）')}" if miss_txt else "")
                        + l2_line
                    )
                elif miss_cols:
                    off_bullet = f"- **未生效（OFF）原因**：待补充条件列（当前缺少：{', '.join(miss_cols)}）"

            if off_bullet and asks_off_reason:
                seg_bullets.insert(0, off_bullet)
            elif off_bullet:
                seg_bullets.append(off_bullet)

            sw = ar.get("switch_summary") or {}
            if sw:
                c_sw_on = _c(f"$.activation.{did}.switch_summary.switch_on_cnt")
                c_sw_off = _c(f"$.activation.{did}.switch_summary.switch_off_cnt")
                c_sw_null = _c(f"$.activation.{did}.switch_summary.switch_null_cnt")
                if c_sw_on and c_sw_off and c_sw_null:
                    seg_bullets.append(
                        f"- **特性开关（`srsSpfSwitch`）**：开启 {c_sw_on}、关闭 {c_sw_off}、为空 {c_sw_null}"
                    )

            if c_rnd_on and c_rnd_tot and c_seg_on and c_seg_tot:
                rnd_detail = f"（未生效 {c_rnd_off}、空/混态 {c_rnd_unk}）" if (c_rnd_off and c_rnd_unk) else ""
                rnd_r_txt = f"（轮发级生效占比 {c_rnd_ratio}）" if c_rnd_ratio else ""
                seg_bullets.append(
                    f"- **去重口径**：轮发级（sounding_round）生效 {c_rnd_on} / 共 {c_rnd_tot}{rnd_detail}{rnd_r_txt}；连接段级（segment）全程生效 {c_seg_on} / 共 {c_seg_tot}"
                )

            if ar.get("coverage_status") == "partial":
                seg_bullets.append(
                    "- **覆盖度提示**：存在流控丢弃（`coverage=partial`），按防误导规范不输出全量精确生效占比，上述占比仅为已观测有效/OFF 切片内部构成。"
                )

            ds_blocks.append(f"**数据集「{d_label}」SPF（`{flag_col}`）生效情况**\n" + "\n".join(seg_bullets))

        return _append_extra_rep(f"{unparsed_warn_prefix}{prefix}" + "\n\n".join(ds_blocks))

    stats_art = next((a for a in artifacts if a.evidence_type == EvidenceType.STATS_SUMMARY), None)
    if (
        stats_art is not None
        and ctx.intent.primary_intent == PrimaryIntent.METRIC_OBSERVE
        and any(int((st or {}).get("valid_cnt") or 0) > 0 for st in (stats_art.summary_dict.get("metrics") or {}).values())
    ):
        prof_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SERIES_PROFILE), None)
        stats_map = stats_art.summary_dict.get("metrics") or {}

        def _sc(mp: str) -> str | None:
            cid = claim_index.get((stats_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        def _pc(mp: str) -> str | None:
            if prof_art is None:
                return None
            cid = claim_index.get((prof_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        metric_blocks: list[str] = []
        for m_name, st in stats_map.items():
            if not isinstance(st, dict) or int(st.get("valid_cnt") or 0) == 0:
                continue
            by_cell = st.get("by_cell") or {}
            m_lines: list[str] = []
            if len(by_cell) >= 2:
                c_ccnt = _sc(f"$.metrics.{m_name}.cell_count")
                ccnt_hdr = f"（共 {c_ccnt}小区）" if c_ccnt else ""
                m_lines.append(f"**`{m_name}` 分小区统计与波形稳定性{ccnt_hdr}**")
                for ck in sorted(by_cell.keys())[:10]:
                    cst = by_cell[ck]
                    c_p50 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p50")
                    c_p95 = _sc(f"$.metrics.{m_name}.by_cell.{ck}.p95")
                    c_min = _sc(f"$.metrics.{m_name}.by_cell.{ck}.min")
                    c_max = _sc(f"$.metrics.{m_name}.by_cell.{ck}.max")
                    c_std = _sc(f"$.metrics.{m_name}.by_cell.{ck}.std_dev")
                    c_jit = _pc(f"$.profiles.{m_name}.by_cell.{ck}.jitter_mean_abs_diff")
                    c_sent = _sc(f"$.metrics.{m_name}.by_cell.{ck}.sentinel_cnt")
                    parts_c: list[str] = []
                    if c_p50:
                        parts_c.append(f"P50={c_p50}")
                    if c_p95:
                        parts_c.append(f"P95={c_p95}")
                    if c_min and c_max:
                        parts_c.append(f"范围 {c_min} ~ {c_max}")
                    if c_std:
                        parts_c.append(f"标准差={c_std}")
                    if c_jit:
                        parts_c.append(f"同小区一阶抖动率={c_jit}")
                    if int(cst.get("sentinel_cnt") or 0) > 0 and c_sent:
                        parts_c.append(f"已剔除哨兵 {c_sent}")
                    sd_v = float(cst.get("std_dev") or 0.0)
                    rng_v = (
                        float(cst["max"]) - float(cst["min"])
                        if (cst.get("min") is not None and cst.get("max") is not None)
                        else 0.0
                    )
                    stab_lbl = "平稳" if (sd_v <= 1e-6 or rng_v <= 1e-6) else ("波动/跳变明显" if sd_v >= 5.0 else "存在一定波动")
                    c_nc = _sc(f"$.metrics.{m_name}.by_cell.{ck}.valid_cnt")
                    nc_txt = f"{c_nc}有效样本 · " if c_nc else ""
                    m_lines.append(f"- **小区 {ck}（{nc_txt}{stab_lbl}）**：" + "，".join(parts_c))
                g_p50 = _sc(f"$.metrics.{m_name}.p50")
                g_p95 = _sc(f"$.metrics.{m_name}.p95")
                g_min = _sc(f"$.metrics.{m_name}.min")
                g_max = _sc(f"$.metrics.{m_name}.max")
                g_jit = _pc(f"$.profiles.{m_name}.jitter_mean_abs_diff")
                g_parts = [
                    p
                    for p in (
                        f"P50={g_p50}" if g_p50 else "",
                        f"P95={g_p95}" if g_p95 else "",
                        f"范围 {g_min} ~ {g_max}" if (g_min and g_max) else "",
                        f"小区内加权抖动率={g_jit}" if g_jit else "",
                    )
                    if p
                ]
                if g_parts:
                    c_gcnt = _sc(f"$.metrics.{m_name}.valid_cnt")
                    gcnt_txt = f"（{c_gcnt}有效样本）" if c_gcnt else ""
                    m_lines.append(f"- **全量汇总参考{gcnt_txt}**：" + "，".join(g_parts))
            else:
                c_gcnt = _sc(f"$.metrics.{m_name}.valid_cnt")
                gcnt_txt = f"（{c_gcnt}有效样本）" if c_gcnt else ""
                m_lines.append(f"**`{m_name}` 指标统计与波形特征{gcnt_txt}**")
                g_p50 = _sc(f"$.metrics.{m_name}.p50")
                g_p95 = _sc(f"$.metrics.{m_name}.p95")
                g_min = _sc(f"$.metrics.{m_name}.min")
                g_max = _sc(f"$.metrics.{m_name}.max")
                g_std = _sc(f"$.metrics.{m_name}.std_dev")
                g_jit = _pc(f"$.profiles.{m_name}.jitter_mean_abs_diff")
                g_parts = [
                    p
                    for p in (
                        f"P50={g_p50}" if g_p50 else "",
                        f"P95={g_p95}" if g_p95 else "",
                        f"范围 {g_min} ~ {g_max}" if (g_min and g_max) else "",
                        f"标准差={g_std}" if g_std else "",
                        f"一阶抖动率={g_jit}" if g_jit else "",
                    )
                    if p
                ]
                if g_parts:
                    m_lines.append("- " + "，".join(g_parts))
            metric_blocks.append("\n".join(m_lines))

        return _append_extra_rep(
            f"{unparsed_warn_prefix}{prefix}基于已冻结证据产物完成分小区指标观测核验：\n\n"
            + "\n\n".join(metric_blocks)
        )

    if ctx.scope.wall_time_range is not None and all(a.row_count == 0 for a in artifacts):
        atr_txt = f"，当前数据集实际覆盖时间范围为 {actual_time_range[0]} ~ {actual_time_range[1]}" if actual_time_range else ""
        return f"{unparsed_warn_prefix}{prefix}在指定时间过滤范围内命中 0 条有效样本{atr_txt}，请核对时间点后重试。"

    if claims:
        bullet_parts = [f"- **{c.claim_text}**：{{{{claim:{c.claim_id}}}}}" for c in claims[:6]]
        return _append_extra_rep(
            f"{unparsed_warn_prefix}{prefix}基于已冻结证据产物完成 `{ctx.intent.primary_intent.value}` 核验：\n"
            + "\n".join(bullet_parts)
        )

    return _append_extra_rep(
        f"{unparsed_warn_prefix}{prefix}已完成 `{ctx.intent.primary_intent.value}` 盘点，详见下方证据产物与局限性说明。"
    )
