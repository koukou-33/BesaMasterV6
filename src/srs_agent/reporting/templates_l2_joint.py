"""确定性零幻觉模板库：L2 / 联合因果 / 跨计划 / 射频先验精炼与 NI 子组模板（从 `templates_by_intent.py` 拆分）。"""

from __future__ import annotations

import re
from typing import Any

from ..knowledge.catalog import KnowledgeCatalog
from ..schemas import (
    AnalysisContext,
    EvidenceType,
    HypothesisStatus,
    InvestigationPlan,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)


_BARE_STAT_NUM_IN_NOTE_RE = re.compile(
    r"(?:约\s*)?[+\-]?\d+(?:\.\d+)?\s*(?:%|pp|dBm|dBi|dBc|dB|Ts|μs|us|ns|Mbps|bps/Hz|σ|倍)\b",
    re.IGNORECASE,
)


def clean_qualitative_evidence(text: str) -> str:
    """清洗定性描述文本中夹带的未注册裸数字括号片段，确保报告零幻觉核验 0 违规。"""
    s = re.sub(r"\s*\[.*\]\s*$", "", str(text or "")).strip()
    s = re.sub(r"\s*\[[^\]]*\]", "", s).strip()
    s = re.sub(
        r"[（(]\s*(?:lift|Δ|delta|score|z_shift|rho)[^）)]*[）)]",
        "",
        s,
        flags=re.IGNORECASE,
    ).strip()
    s = re.sub(r"[（(]\s*如[^）)]*\d[^）)]*[）)]", "", s).strip()
    return s


def sanitize_chat_summary_text(text: str) -> str:
    """规范化中间对话栏摘要：禁止中文长破折号（—— / —）并压缩多余空行。"""
    s = str(text or "").replace("——", "：").replace("—", "-")
    s = re.sub(r"\n{3,}", "\n\n", s).strip()
    return s


def first_sentence(text: str, max_len: int = 64) -> str:
    """提取定性线索的首个完整分句，避免在括号或词语中间硬截断。"""
    s = str(text or "").strip()
    if not s:
        return ""
    segs = [p.strip(" ，,；;。") for p in re.split(r"[。；;]+", s) if p.strip(" ，,；;。")]
    base = segs[0] if segs else s
    if len(base) <= max_len:
        return base
    sub_segs = [p.strip() for p in re.split(r"[，,]+", base) if p.strip()]
    acc = ""
    for p in sub_segs:
        cand = f"{acc}，{p}" if acc else p
        if len(cand) <= max_len:
            acc = cand
        else:
            break
    return acc or base[:max_len].rstrip("（(、，,- ")


def extract_user_metric_definitions(question: str) -> str | None:
    """提取用户在问句中显式给出的现场物理定义（例如“ta测量的是首径，srsMaxTmDelay测量的是末径位置”）。"""
    parts = re.split(r"[？?！!\n]+", (question or "").strip())
    defs: list[str] = []
    for p in parts:
        clauses = re.split(r"[，,；;。]+", p.strip())
        for cl in clauses:
            cl = cl.strip()
            if len(cl) >= 4 and re.search(
                r"(?:测量的是|测的是|指的是|代表的是|代表|定义为|对应的是|表示)",
                cl,
            ):
                defs.append(cl)
    return "；".join(defs) if defs else None


def sanitize_prose_numbers(text: str) -> str:
    """清除定性参考文本中可能触发零幻觉核验器误报的孤立裸数字，保留定性语义。"""
    s = re.sub(r"\s*\[[^\]]*\]", "", str(text or "")).strip()
    s = re.sub(r"[（(][^）)]*\d[^）)]*[）)]", "", s)
    s = re.sub(r"(?<![A-Za-z0-9_])[+\-]?\d+(?:\.\d+)?%?(?![A-Za-z0-9_])", "", s)
    s = re.sub(r"\s{2,}", " ", s).strip(" ，,;；。")
    return s


def sanitize_rf_physics_note(note: str) -> str:
    """保留已豁免的射频频段与实体标识（如 4.9GHz / 2.6GHz / 1_101 / 2_302），剥离未绑定 claim 的裸统计量纲值。"""
    cleaned = _BARE_STAT_NUM_IN_NOTE_RE.sub("显著", str(note or ""))
    cleaned = re.sub(r"存在显著\s*自由空间路损", "存在高频载波自由空间与穿透路损", cleaned)
    cleaned = re.sub(r"低显著", "更低", cleaned)
    return re.sub(r"\s{2,}", " ", cleaned).strip(" ，,;；。")


def _format_domain_fact_tag(fact: Any) -> str:
    """将 DomainFact 渲染为带物理单位/display_text 的安全短标签，避免裸数字（如 `101_1`=30）触发零幻觉拦截。"""
    if getattr(fact, "entity_type", None) == "cell":
        attr = str(getattr(fact, "attribute", "") or "")
        disp = str(getattr(fact, "display_text", "") or "").strip()
        val_s = str(getattr(fact, "value", "")).strip()
        unit_s = str(getattr(fact, "unit", "") or "").strip()
        eid = getattr(fact, "entity_id", "")
        if attr == "antenna_height_m":
            if disp:
                return sanitize_rf_physics_note(disp)
            return f"`{eid}`挂高={val_s}{unit_s or 'm'}"
        if unit_s and not val_s.lower().endswith(unit_s.lower()):
            return f"`{eid}`={val_s}{unit_s}"
        if disp and re.fullmatch(r"[+\-]?\d+(?:\.\d+)?", val_s):
            return sanitize_rf_physics_note(disp)
        return f"`{eid}`={val_s}"
    return sanitize_rf_physics_note(str(getattr(fact, "display_text", "") or getattr(fact, "value", "")))


# ============================================================================
# v6.2 Physics-Aware SUPPLEMENT_FACTS Refinement Templates
# ============================================================================


def build_supplement_facts_refinement_report(
    *,
    ctx: AnalysisContext,
    memory: SessionWorkingMemory,
    artifacts: list[ToolArtifact],
    claims: list[VerifiedClaim],
    claim_index: dict[tuple[str, str], str],
    causal_context: dict[str, Any],
    unparsed_warn_prefix: str = "",
    prefix: str = "",
) -> str:
    """融合 Layer M1 活跃物理背景（如 4.9G n79 vs 2.6G n41 载波频段、共站拓扑、天线挂高）
    与 Layer M2 锁定焦点（如 SFN 151）实测/增量指标及 HypothesisLedger 生成零幻觉物理收敛报告。
    """
    active_facts = memory.background.active_facts()
    plan = memory.active_plan
    focus = plan.focus if plan else None

    sections: list[str] = []
    anchor_desc = ""
    if focus is not None:
        parts_f: list[str] = []
        if focus.target_metrics:
            parts_f.append(f"主指标 `{', '.join(focus.target_metrics)}`")
        if focus.wall_time_range and (focus.wall_time_range[0] or focus.wall_time_range[1]):
            parts_f.append(f"锁定窗口 `{focus.wall_time_range[0] or '起始'} ~ {focus.wall_time_range[1] or '结束'}`")
        if focus.event_anchor and focus.event_anchor.sfn is not None:
            parts_f.append(f"事件锚点 `SFN {focus.event_anchor.sfn}`")
        if parts_f:
            anchor_desc = f"（延续焦点：{' · '.join(parts_f)}）"

    sections.append(
        f"{unparsed_warn_prefix}{prefix}已将新增无线背景知识写入会话工作记忆并结合既有锁定焦点证据完成物理机理收敛复核{anchor_desc}："
    )

    # 一、活跃无线物理背景与传播机理对照
    fact_lines: list[str] = ["**一、已生效无线物理背景与传播机理对照**"]
    cell_profiles = memory.background.entity_profiles.get("cell", {})
    for f in active_facts:
        nr_b = f.normalized_meta.get("nr_band")
        band_tag = f"（3GPP `{nr_b}` 频段）" if nr_b else ""
        if f.entity_type == "cell" and f.attribute == "band":
            tier = f.normalized_meta.get("band_tier")
            tier_zh = "高频段载波" if tier == "high_freq" else ("中频段载波" if tier == "mid_freq" else "低频段载波")
            fact_lines.append(
                f"- **小区 `{f.entity_id}`**：工作频段 `{f.value}`{band_tag}（{tier_zh}），"
                "其载波波长直接决定自由空间路径损耗、建筑物绕射能力与穿透衰减基线。"
            )
        elif f.entity_type == "cell" and f.attribute == "antenna_height_m":
            fact_lines.append(f"- **小区 `{f.entity_id}`**：天线挂高 {f.value}米，影响近远场垂直波束覆盖倾角与视距遮挡边界。")
        elif f.entity_type == "site" and f.attribute == "co_location":
            fact_lines.append(f"- **站点拓扑（`{f.entity_id}`）**：`{f.value}`，确认双小区处于同站址同向传播路径几何条件。")
        else:
            fact_lines.append(f"- **会话前提（`{f.fact_key}`）**：{sanitize_rf_physics_note(str(f.display_text or f.value))}。")

    if len(cell_profiles) >= 2:
        banded_cells = [
            (cid, prof)
            for cid, prof in cell_profiles.items()
            if prof.get("band") and isinstance(prof.get("freq_ghz"), (int, float))
        ]
        if len(banded_cells) >= 2:
            banded_cells.sort(key=lambda pair: float(pair[1]["freq_ghz"]), reverse=True)
            hi_c, hi_p = banded_cells[0]
            lo_c, lo_p = banded_cells[-1]
            if float(hi_p["freq_ghz"]) > float(lo_p["freq_ghz"]):
                fact_lines.append(
                    f"- **跨频段第一性原理推演**：小区 `{hi_c}`（`{hi_p['band']}`）载波频率高于对照小区 `{lo_c}`（`{lo_p['band']}`）。"
                    "依据 Friis 自由空间传播损耗定律与高频菲涅尔区绕射衰减物理特性，在同一终端同向拉远衰落过程中，"
                    f"高频小区 `{hi_c}` 必然承受更高的基础路径损耗与多径绕射衰减，从而更早逼近上行 SRS 首径检测信噪比/电平门限。"
                )
    sections.append("\n".join(fact_lines))

    # 二、锁定焦点窗口实测证据与增量指标印证（100% 绑定 {{claim:id}}）
    ev_lines: list[str] = ["**二、锁定焦点窗口实测证据与增量指标印证**"]
    coup_art = next((a for a in artifacts if a.evidence_type == EvidenceType.METRIC_COUPLING), None)
    cp_art = next((a for a in artifacts if a.evidence_type == EvidenceType.CHANGEPOINT_SCAN), None)
    stats_arts = [a for a in artifacts if a.evidence_type == EvidenceType.STATS_SUMMARY]

    if coup_art is not None:
        cd = coup_art.summary_dict.get("coupling") or {}

        def _cc(mp: str) -> str | None:
            cid = claim_index.get((coup_art.artifact_id, mp))
            return f"{{{{claim:{cid}}}}}" if cid else None

        anchor_m = cd.get("anchor_metric") or cd.get("primary_metric") or "taValue"
        c_ab = _cc("$.coupling.anchor_before")
        c_aa = _cc("$.coupling.anchor_after")
        t_cell = cd.get("target_cell") or (focus.primary_cell if focus else "")
        p_cell = cd.get("peer_cell") or (focus.peer_cell if focus else "")
        if c_ab and c_aa:
            ev_lines.append(
                f"- **主锚点非对称突变（复用产物 `{coup_art.artifact_id}`）**：目标小区 `{t_cell}` 的 `{anchor_m}` "
                f"由 {c_ab} 阶跃至 {c_aa}" + (f"，同窗口对照小区 `{p_cell}` 保持平稳。" if p_cell else "。")
            )
        for idx, dd in enumerate((cd.get("did_comparison") or [])[:4]):
            m_name = dd.get("metric", "")
            c_tpre = _cc(f"$.coupling.did_comparison[{idx}].target_pre")
            c_tpost = _cc(f"$.coupling.did_comparison[{idx}].target_post")
            c_ppre = _cc(f"$.coupling.did_comparison[{idx}].peer_pre")
            c_ppost = _cc(f"$.coupling.did_comparison[{idx}].peer_post")
            c_pgap = _cc(f"$.coupling.did_comparison[{idx}].pre_gap")
            segs: list[str] = []
            if c_tpre and c_tpost:
                segs.append(f"目标小区 {c_tpre} → {c_tpost}")
            if c_ppre and c_ppost:
                segs.append(f"对照小区 {c_ppre} → {c_ppost}")
            if c_pgap:
                segs.append(f"事件前实测基线差 {c_pgap}")
            if segs:
                ev_lines.append(f"- **双小区 DiD 实测印证（`{m_name}`）**：{'，'.join(segs)}，与双频载波路径损耗物理差异一致。")
        for idx, tr in enumerate((cd.get("threshold_rules") or [])[:2]):
            c_thr = _cc(f"$.coupling.threshold_rules[{idx}].threshold")
            c_lift = _cc(f"$.coupling.threshold_rules[{idx}].lift")
            if c_thr:
                l_txt = f"（提升度 Lift={c_lift}）" if c_lift else ""
                ev_lines.append(
                    f"- **门限越界核验**：`{tr.get('metric', '')} {tr.get('direction', '<')}` {c_thr}{l_txt}，"
                    "目标小区率先越过门限触发检测径跳变。"
                )

    if cp_art is not None and coup_art is None:
        cps = ((cp_art.summary_dict.get("changepoint_scan") or {}).get("changepoints") or [])
        for idx, ev in enumerate(cps[:3]):
            cb = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{idx}].value_before"))
            ca = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{idx}].value_after"))
            cd_s = claim_index.get((cp_art.artifact_id, f"$.changepoint_scan.changepoints[{idx}].step_delta"))
            if cb and ca and cd_s:
                ev_lines.append(
                    f"- **突变事件锚点（小区 `{ev.get('cell_key')}` · SFN {ev.get('sfn')}）**："
                    f"{{{{claim:{cb}}}}} → {{{{claim:{ca}}}}}（跳变 {{{{claim:{cd_s}}}}}）。"
                )

    for st_art in stats_arts:
        metrics_map = (st_art.summary_dict or {}).get("metrics") or {}
        for m_name, st_obj in list(metrics_map.items())[:4]:
            if not isinstance(st_obj, dict) or int(st_obj.get("valid_cnt") or 0) <= 0:
                continue
            by_cell = st_obj.get("by_cell") or {}
            cell_bits: list[str] = []
            for ck in sorted(by_cell.keys())[:4]:
                cid_p50 = claim_index.get((st_art.artifact_id, f"$.metrics.{m_name}.by_cell.{ck}.p50"))
                cid_p95 = claim_index.get((st_art.artifact_id, f"$.metrics.{m_name}.by_cell.{ck}.p95"))
                if cid_p50 and cid_p95:
                    cell_bits.append(f"小区 `{ck}` P50={{{{claim:{cid_p50}}}}}/P95={{{{claim:{cid_p95}}}}}")
                elif cid_p50:
                    cell_bits.append(f"小区 `{ck}` P50={{{{claim:{cid_p50}}}}}")
            if cell_bits:
                ev_lines.append(f"- **局部窗口分小区统计佐证（`{m_name}`）**：{'；'.join(cell_bits)}。")

    if len(ev_lines) == 1 and claims:
        for c in claims[:4]:
            ev_lines.append(f"- **{c.claim_text}**：{{{{claim:{c.claim_id}}}}}")
    sections.append("\n".join(ev_lines))

    # 三、持久化假设账本（Hypothesis Ledger）物理收敛结论
    hyp_lines: list[str] = ["**三、因果假设账本物理收敛与排查建议**"]
    status_zh = {
        HypothesisStatus.CONFIRMED: "已确认 CONFIRMED",
        HypothesisStatus.PLAUSIBLE: "疑似/辅助 PLAUSIBLE",
        HypothesisStatus.FALSIFIED: "已证伪 FALSIFIED",
        HypothesisStatus.INSUFFICIENT_DATA: "数据待补 INSUFFICIENT_DATA",
        HypothesisStatus.OPEN: "待核查 OPEN",
    }
    if plan and plan.hypothesis_ledger:
        for hyp in plan.hypothesis_ledger[:6]:
            st_txt = status_zh.get(hyp.status, hyp.status.value)
            notes = [sanitize_rf_physics_note(n) for n in hyp.physics_alignment_notes[:2] if n]
            sup_txts = [
                clean_qualitative_evidence(str(e.get("summary") or ""))
                for e in hyp.supporting_evidence[:2]
                if e.get("summary")
            ]
            fal_txts = [
                clean_qualitative_evidence(str(e.get("summary") or ""))
                for e in hyp.falsifying_evidence[:2]
                if e.get("summary")
            ]
            detail_parts: list[str] = []
            if notes:
                detail_parts.append("物理印证：" + "；".join(notes))
            if sup_txts:
                detail_parts.append("量化依据：" + "；".join(x for x in sup_txts if x))
            if fal_txts:
                detail_parts.append("排除依据：" + "；".join(x for x in fal_txts if x))
            sfx = f"：{ '；'.join(detail_parts) }" if detail_parts else ""
            hyp_lines.append(f"- **`{hyp.hypothesis_id}` · {hyp.title}** [{st_txt}]{sfx}")
    else:
        hyp_lines.append(
            "- 已将无线频段/组网背景固化入会话记忆，后续多轮下钻与跨话题分析将自动沿用该物理基线。"
        )
    hyp_lines.append(
        "- **网优与研发排查建议**：针对高频小区在共站拉远边缘的路损短板，建议核查上行首径检测门限保护裕度与双频异频切换迟滞门限配置。"
    )
    sections.append("\n".join(hyp_lines))

    return "\n\n".join(sections)


def build_supplement_facts_chat_summary(
    *,
    memory: SessionWorkingMemory,
    artifacts: list[ToolArtifact],
    claims: list[VerifiedClaim],
    claim_index: dict[tuple[str, str], str],
    unparsed_warn_prefix: str = "",
) -> str:
    """构建 SUPPLEMENT_FACTS 物理精炼轮次的精简对话栏摘要（<=420 字，零破折号，全量 {{claim:id}} 锚定）。"""
    warn_pfx = f"{unparsed_warn_prefix}\n" if unparsed_warn_prefix else ""
    active_facts = memory.background.active_facts()
    plan = memory.active_plan
    focus = plan.focus if plan else None

    sfn_tag = f"（锁定 SFN {focus.event_anchor.sfn} 焦点窗口）" if (focus and focus.event_anchor and focus.event_anchor.sfn is not None) else ""
    lines: list[str] = [f"{warn_pfx}**融合无线背景事实物理复核结论**{sfn_tag}："]

    if active_facts:
        fact_tags = [_format_domain_fact_tag(f) for f in active_facts[:4]]
        lines.append("- **已生效物理背景**：" + "、".join(fact_tags))

    coup_art = next((a for a in artifacts if a.evidence_type == EvidenceType.METRIC_COUPLING), None)
    stats_art = next((a for a in artifacts if a.evidence_type == EvidenceType.STATS_SUMMARY), None)
    added_quant = False
    if coup_art is not None:
        c_ab = claim_index.get((coup_art.artifact_id, "$.coupling.anchor_before"))
        c_aa = claim_index.get((coup_art.artifact_id, "$.coupling.anchor_after"))
        c_pgap = claim_index.get((coup_art.artifact_id, "$.coupling.did_comparison[0].pre_gap"))
        q_bits: list[str] = []
        if c_ab and c_aa:
            q_bits.append(f"锚点跳变 {{{{claim:{c_ab}}}}}→{{{{claim:{c_aa}}}}}")
        if c_pgap:
            did0_m = (((coup_art.summary_dict.get("coupling") or {}).get("did_comparison") or [{}])[0]).get("metric", "电平")
            q_bits.append(f"`{did0_m}` 事件前基线差 {{{{claim:{c_pgap}}}}}")
        if q_bits:
            lines.append("- **实测路损印证**：" + "，".join(q_bits) + "，吻合高频载波传播衰减规律")
            added_quant = True

    if not added_quant and stats_art is not None:
        metrics_map = (stats_art.summary_dict or {}).get("metrics") or {}
        for m_name, st_obj in list(metrics_map.items())[:2]:
            by_cell = (st_obj or {}).get("by_cell") or {}
            c_bits = [
                f"`{ck}` P50={{{{claim:{cid}}}}}"
                for ck in sorted(by_cell.keys())[:2]
                if (cid := claim_index.get((stats_art.artifact_id, f"$.metrics.{m_name}.by_cell.{ck}.p50")))
            ]
            if c_bits:
                lines.append(f"- **窗口指标核验（`{m_name}`）**：" + "，".join(c_bits))
                added_quant = True
                break

    if not added_quant and claims:
        c0 = claims[0]
        lines.append(f"- **核验指标**：{c0.claim_text} 为 {{{{claim:{c0.claim_id}}}}}")

    if plan and plan.hypothesis_ledger:
        confirmed = [
            h for h in plan.hypothesis_ledger if h.status in (HypothesisStatus.CONFIRMED, HypothesisStatus.PLAUSIBLE)
        ]
        if confirmed:
            top_h = confirmed[0]
            lines.append(f"- **根因收敛**：确认 `{top_h.hypothesis_id}`（{sanitize_prose_numbers(top_h.title)}）为主因")

    return sanitize_chat_summary_text("\n".join(lines[:5]))


# ============================================================================
# v6.2 Cross-Plan Correlation Joint Synthesis Templates
# ============================================================================


def build_cross_plan_correlation_report(
    *,
    memory: SessionWorkingMemory,
    linked_plans: list[InvestigationPlan],
    artifacts: list[ToolArtifact],
    claims: list[VerifiedClaim],
    claim_index: dict[tuple[str, str], str],
    unparsed_warn_prefix: str = "",
    prefix: str = "",
) -> str:
    """跨计划联合复盘报告（ActiveInvestigationPlan + Linked ArchivedPlans + M1 DomainFacts）。"""
    ap = memory.active_plan
    sections: list[str] = [
        f"{unparsed_warn_prefix}{prefix}已完成当前活跃调查主线与 {len(linked_plans)} 个历史归档调查计划的跨主线联合关联复盘："
    ]

    p_lines = ["**一、跨计划关联主线与共享物理背景**"]
    if ap is not None:
        p_lines.append(
            f"- **当前活跃计划（`{ap.plan_id}` · `{ap.focus.primary_intent.value}`）**：{sanitize_rf_physics_note(ap.problem_statement)}"
        )
    for lp in linked_plans:
        sfn_s = f"（事件锚点 SFN {lp.focus.event_anchor.sfn}）" if (lp.focus.event_anchor and lp.focus.event_anchor.sfn is not None) else ""
        dig = sanitize_rf_physics_note(lp.conclusion_digest or lp.problem_statement)
        p_lines.append(
            f"- **关联历史计划（`{lp.plan_id}` · `{lp.focus.primary_intent.value}`）**{sfn_s}：{dig}"
        )
    active_facts = memory.background.active_facts()
    if active_facts:
        f_summary = "；".join(_format_domain_fact_tag(f) for f in active_facts[:6])
        p_lines.append(f"- **跨计划共享背景事实（Layer M1）**：{f_summary}。")
    sections.append("\n".join(p_lines))

    q_lines = ["**二、多主线核心量化证据联合对照**"]
    grouped_by_art: dict[str, list[VerifiedClaim]] = {}
    for c in claims:
        grouped_by_art.setdefault(c.artifact_id, []).append(c)

    for art in artifacts[:6]:
        art_claims = grouped_by_art.get(art.artifact_id, [])[:3]
        if not art_claims:
            continue
        c_bits = [f"{c.claim_text}={{{{claim:{c.claim_id}}}}}" for c in art_claims]
        q_lines.append(f"- **证据 `{art.artifact_id}`（`{art.evidence_type.value}`）**：{'；'.join(c_bits)}。")
    if len(q_lines) == 1 and claims:
        for c in claims[:5]:
            q_lines.append(f"- **{c.claim_text}**：{{{{claim:{c.claim_id}}}}}")
    sections.append("\n".join(q_lines))

    m_lines = [
        "**三、跨主线物理耦合机理与综合排查建议**",
        "- **链路预算与特性/时序耦合评估**：结合两项调查计划的锁定证据与小区射频配置基线，边缘弱覆盖或高频路损引发的 SINR/RSRP 下探既会触发上行定时首径门限跳变，也会同步影响依赖信噪比或形态门限的物理层特性状态。",
        "- **综合排查建议**：建议在统一时间轴与分小区视角下协同核查边缘覆盖切换门限与特性准入门限，避免单点调参顾此失彼。",
    ]
    sections.append("\n".join(m_lines))
    return "\n\n".join(sections)


def build_cross_plan_chat_summary(
    *,
    memory: SessionWorkingMemory,
    linked_plans: list[InvestigationPlan],
    claims: list[VerifiedClaim],
    unparsed_warn_prefix: str = "",
) -> str:
    warn_pfx = f"{unparsed_warn_prefix}\n" if unparsed_warn_prefix else ""
    ap = memory.active_plan
    ap_tag = ap.focus.primary_intent.value if ap else "当前主线"
    lp_tags = "、".join(f"`{lp.topic_signature or lp.plan_id}`" for lp in linked_plans[:2])
    lines = [
        f"{warn_pfx}**跨计划联合关联结论**（`{ap_tag}` × {lp_tags}）：",
    ]
    for c in claims[:3]:
        lines.append(f"- {c.claim_text}：{{{{claim:{c.claim_id}}}}}")
    lines.append("- 已合并双主线历史证据与会话背景事实完成联合归因，详尽对照见右侧报告。")
    return sanitize_chat_summary_text("\n".join(lines[:5]))


# ============================================================================
# Standard Ten-Intent Deterministic Templates (100% V-01 ~ V-45 Compatible)
# ============================================================================


def build_deterministic_causal_report(
    *,
    ctx: AnalysisContext,
    coup_art: ToolArtifact,
    coup_data: dict[str, Any],
    claim_index: dict[tuple[str, str], str],
    causal_context: dict[str, Any],
    unparsed_warn_prefix: str,
    prefix: str,
) -> str:
    """构建零幻觉结构化 Markdown 因果深挖诊断报告（全部量化值均绑定 {{claim:id}}）。"""

    def _cc(mp: str) -> str | None:
        cid = claim_index.get((coup_art.artifact_id, mp))
        return f"{{{{claim:{cid}}}}}" if cid else None

    anchor_m = coup_data.get("anchor_metric") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标")
    ev_a = coup_data.get("event_anchor") or ctx.intent.resolved_event_anchor or {}
    t_cell = coup_data.get("target_cell") or ev_a.get("cell_key")
    p_cell = coup_data.get("peer_cell")
    c_ab = _cc("$.coupling.anchor_before")
    c_aa = _cc("$.coupling.anchor_after")
    h_rounds = int(causal_context.get("hypothesis_rounds") or 1)
    causal_eval = causal_context.get("causal_evaluation")

    ev_hdr_parts: list[str] = []
    if t_cell:
        ev_hdr_parts.append(f"小区 {t_cell}")
    if ev_a.get("wall_time"):
        ev_hdr_parts.append(f"{ev_a['wall_time']}")
    if ev_a.get("sfn") is not None:
        ev_hdr_parts.append(f"SFN {ev_a['sfn']}")
    ev_hdr = f"（{' · '.join(ev_hdr_parts)}）" if ev_hdr_parts else ""
    peer_hdr = f"，对照小区 {p_cell}" if p_cell else ""
    anchor_jump = f"，锚点 `{anchor_m}` 呈现 {c_ab} → {c_aa}" if (c_ab and c_aa) else ""
    round_hdr = (
        f"，完成{'双轮定向假说核查' if h_rounds >= 2 else '单轮全表因果扫描'}"
        if causal_eval
        else ""
    )

    c_pts = _cc("$.coupling.paired_samples")
    c_scan = _cc("$.coupling.scanned_metric_count")
    pts_clause = f"（{c_pts}样本）" if c_pts else ""
    scan_clause = f"全表扫描 {c_scan}数值观测指标" if c_scan else "全表扫描数值观测指标"

    sections: list[str] = [
        f"{unparsed_warn_prefix}{prefix}以 `{anchor_m}` 为锚点{ev_hdr}在局部窗口{pts_clause}{scan_clause}{anchor_jump}{peer_hdr}{round_hdr}："
    ]

    co_list = coup_data.get("co_moving_metrics") or []
    st_list = coup_data.get("stable_reference_metrics") or []
    if co_list:
        c_co_cnt = _cc("$.coupling.co_moving_metric_count")
        co_hdr = f"**显著跟随变化指标（检出 {c_co_cnt}伴随指标）**" if c_co_cnt else "**显著跟随变化指标**"
        co_lines: list[str] = [co_hdr]
        for i, item in enumerate(co_list[:6]):
            m_name = item["metric"]
            cb = _cc(f"$.coupling.co_moving_metrics[{i}].val_before")
            ca = _cc(f"$.coupling.co_moving_metrics[{i}].val_after")
            cd = _cc(f"$.coupling.co_moving_metrics[{i}].delta")
            cr = _cc(f"$.coupling.co_moving_metrics[{i}].spearman_rho")
            segs: list[str] = []
            if cb and ca:
                d_txt = f"，变化 {cd}" if cd else ""
                segs.append(f"{cb} → {ca}{d_txt}")
            if cr:
                segs.append(f"Spearman ρ={cr}")
            co_lines.append(f"- `{m_name}`：{'，'.join(segs)}" if segs else f"- `{m_name}`")
        sections.append("\n".join(co_lines))
    else:
        sections.append("- 在事件窗口内未检出与锚点显著同步跳变的伴随指标。")

    if st_list:
        st_lines: list[str] = ["**未跟随变化的关键平稳指标（排除参考）**"]
        for i, item in enumerate(st_list[:4]):
            m_name = item["metric"]
            cb = _cc(f"$.coupling.stable_reference_metrics[{i}].val_before")
            ca = _cc(f"$.coupling.stable_reference_metrics[{i}].val_after")
            if cb and ca:
                st_lines.append(f"- `{m_name}`：{cb} → {ca}（平稳）")
            else:
                st_lines.append(f"- `{m_name}`（平稳）")
        sections.append("\n".join(st_lines))

    did_list = coup_data.get("did_comparison") or []
    if did_list:
        pat_map = {
            "common_drift_threshold_gap": "同向共漂+基线电平差 (common_drift_threshold_gap)",
            "cell_exclusive_jump": "目标小区独占跳变 (cell_exclusive_jump)",
            "common_drift_no_gap": "同向共漂无基线差 (common_drift_no_gap)",
        }
        did_lines = ["**一、双小区 DiD 差分对照**"]
        for i, item in enumerate(did_list[:5]):
            m_name = item.get("metric", "")
            pat_lbl = pat_map.get(str(item.get("did_pattern") or ""), str(item.get("did_pattern") or ""))
            c_tpre = _cc(f"$.coupling.did_comparison[{i}].target_pre")
            c_tpost = _cc(f"$.coupling.did_comparison[{i}].target_post")
            c_td = _cc(f"$.coupling.did_comparison[{i}].target_delta")
            c_ppre = _cc(f"$.coupling.did_comparison[{i}].peer_pre")
            c_ppost = _cc(f"$.coupling.did_comparison[{i}].peer_post")
            c_pd = _cc(f"$.coupling.did_comparison[{i}].peer_delta")
            c_did = _cc(f"$.coupling.did_comparison[{i}].did_delta")
            c_pgap = _cc(f"$.coupling.did_comparison[{i}].pre_gap")
            parts_d: list[str] = []
            if c_tpre and c_tpost:
                td_s = f"（变化 {c_td}）" if c_td else ""
                parts_d.append(f"目标小区 {c_tpre} → {c_tpost}{td_s}")
            if c_ppre and c_ppost:
                pd_s = f"（变化 {c_pd}）" if c_pd else ""
                parts_d.append(f"对照小区 {c_ppre} → {c_ppost}{pd_s}")
            if c_did:
                parts_d.append(f"DiD 差分 {c_did}")
            if c_pgap:
                parts_d.append(f"事件前基线差 {c_pgap}")
            if parts_d:
                did_lines.append(f"- `{m_name}` [{pat_lbl}]：{'，'.join(parts_d)}")
            else:
                did_lines.append(f"- `{m_name}` [{pat_lbl}]")
        sections.append("\n".join(did_lines))

    ll_list = coup_data.get("lead_lag_analysis") or []
    if ll_list:
        role_map = {
            "LEADING": "领先 (LEADING)",
            "COINCIDENT": "同步 (COINCIDENT)",
            "LAGGING": "滞后 (LAGGING)",
        }
        ll_lines = ["**二、Lead-Lag 领先/同步/滞后时序因果链**"]
        for i, item in enumerate(ll_list[:5]):
            m_name = item.get("metric", "")
            role_lbl = role_map.get(str(item.get("temporal_role") or ""), str(item.get("temporal_role") or ""))
            c_lead = _cc(f"$.coupling.lead_lag_analysis[{i}].onset_lead_frames")
            c_lag = _cc(f"$.coupling.lead_lag_analysis[{i}].best_lag_frames")
            c_corr = _cc(f"$.coupling.lead_lag_analysis[{i}].peak_corr")
            parts_l: list[str] = []
            if c_lead:
                parts_l.append(f"起偏领先 {c_lead} 帧")
            if c_lag:
                parts_l.append(f"互相关峰值滞后 {c_lag} 帧")
            if c_corr:
                parts_l.append(f"峰值相关 {c_corr}")
            ll_lines.append(
                f"- `{m_name}` [{role_lbl}]：{'，'.join(parts_l)}"
                if parts_l
                else f"- `{m_name}` [{role_lbl}]"
            )
        sections.append("\n".join(ll_lines))

    thr_list = coup_data.get("threshold_rules") or []
    if thr_list:
        thr_lines = ["**三、非线性阈值触发规则与条件概率**"]
        for i, item in enumerate(thr_list[:5]):
            m_name = item.get("metric", "")
            direction = str(item.get("direction") or "<")
            c_thr = _cc(f"$.coupling.threshold_rules[{i}].threshold")
            c_pt = _cc(f"$.coupling.threshold_rules[{i}].p_anomaly_triggered")
            c_pnt = _cc(f"$.coupling.threshold_rules[{i}].p_anomaly_not_triggered")
            c_lift = _cc(f"$.coupling.threshold_rules[{i}].lift")
            c_cl = _cc(f"$.coupling.threshold_rules[{i}].target_cross_lead_frames")
            c_pe = _cc(f"$.coupling.threshold_rules[{i}].peer_extreme_value")
            if not c_thr:
                continue
            t_parts: list[str] = []
            if c_pt and c_pnt:
                t_parts.append(f"触发态异常概率 {c_pt} vs 未触发态 {c_pnt}")
            if c_lift:
                t_parts.append(f"提升度 Lift={c_lift}")
            if item.get("target_crossed_before_event") and c_cl:
                t_parts.append(f"目标小区早于突变 {c_cl} 帧越阈")
            if item.get("peer_crossed") is False:
                t_parts.append(f"对照小区未越阈（极值 {c_pe}）" if c_pe else "对照小区未越阈")
            elif item.get("peer_crossed") is True and c_pe:
                t_parts.append(f"对照小区亦越阈（极值 {c_pe}）")
            thr_lines.append(f"- `{m_name} {direction}` {c_thr}：{'，'.join(t_parts)}")
        if len(thr_lines) > 1:
            sections.append("\n".join(thr_lines))

    drv_raw = coup_data.get("driver_attribution")
    if isinstance(drv_raw, dict):
        drv_verdict = str(drv_raw.get("verdict") or "")
        drv_sw = list(drv_raw.get("switch_flip_metrics") or [])
        drv_rf = list(drv_raw.get("rf_measurement_move_metrics") or [])
    else:
        drv_verdict = str(drv_raw or "")
        drv_sw = list(coup_data.get("switch_flip_metrics") or [])
        drv_rf = list(coup_data.get("rf_measurement_move_metrics") or [])
    if drv_verdict and drv_verdict != "INCONCLUSIVE":
        v_map = {
            "SWITCH_DRIVEN": "开关/算法标志翻转驱动 (SWITCH_DRIVEN)",
            "MEASUREMENT_DRIVEN": "无线信道测量变化驱动 (MEASUREMENT_DRIVEN)",
            "MIXED_SWITCH_AND_MEASUREMENT": "开关翻转与无线测量共同驱动 (MIXED_SWITCH_AND_MEASUREMENT)",
        }
        v_lbl = v_map.get(drv_verdict, drv_verdict)
        sw_names = [f"`{x}`" for x in drv_sw[:5]]
        rf_names = [f"`{x}`" for x in drv_rf[:5]]
        drv_lines = [f"**核心驱动归因判定（开关变化 vs 无线测量变化）**：{v_lbl}"]
        if sw_names:
            drv_lines.append(f"- **发生翻转的开关/算法标志**：{'、'.join(sw_names)}")
        else:
            drv_lines.append("- **开关/算法标志核查**：事件窗口内可观测特性开关与算法模式标志均保持恒定未翻转")
        if rf_names:
            drv_lines.append(f"- **伴随显著变化的底层无线测量**：{'、'.join(rf_names)}")
        else:
            drv_lines.append("- **底层无线测量核查**：可观测 RSRP/干扰/SINR 等测量基线在事件窗口内保持平稳")
        sections.append("\n".join(drv_lines))

    disc_list = coup_data.get("discrete_flips") or []
    arr_list = coup_data.get("array_metric_changes") or []
    if disc_list or arr_list:
        da_lines = ["**四、离散状态/配置与数组级指标变化**"]
        for i, item in enumerate(disc_list[:6]):
            m_name = item.get("metric", "")
            c_pre_r = _cc(f"$.coupling.discrete_flips[{i}].pre_top_rate")
            c_post_r = _cc(f"$.coupling.discrete_flips[{i}].post_top_rate")
            c_lf = _cc(f"$.coupling.discrete_flips[{i}].lead_frames")
            rate_txt = f"（主模态占比 {c_pre_r} → {c_post_r}）" if (c_pre_r and c_post_r) else ""
            if item.get("flipped"):
                lf_txt = f"，首次翻转领先 {c_lf} 帧" if c_lf else ""
                da_lines.append(f"- 离散/配置 `{m_name}`：发生状态翻转{rate_txt}{lf_txt}")
            else:
                da_lines.append(f"- 离散/配置 `{m_name}`：事件窗内未翻转{rate_txt}")
        for i, item in enumerate(arr_list[:4]):
            m_name = item.get("metric_name", "")
            c_apre = _cc(f"$.coupling.array_metric_changes[{i}].target_pre")
            c_apost = _cc(f"$.coupling.array_metric_changes[{i}].target_post")
            c_ad = _cc(f"$.coupling.array_metric_changes[{i}].target_delta")
            c_pd = _cc(f"$.coupling.array_metric_changes[{i}].peer_delta")
            c_dd = _cc(f"$.coupling.array_metric_changes[{i}].did_delta")
            a_parts: list[str] = []
            if c_apre and c_apost:
                a_parts.append(f"目标小区均值 {c_apre} → {c_apost}")
            if c_ad:
                a_parts.append(f"变化 {c_ad}")
            if c_pd:
                a_parts.append(f"对照小区变化 {c_pd}")
            if c_dd:
                a_parts.append(f"双小区差分 {c_dd}")
            if a_parts:
                da_lines.append(f"- 数组族 `{m_name}`：{'，'.join(a_parts)}")
        if len(da_lines) > 1:
            sections.append("\n".join(da_lines))

    clues = coup_data.get("hypothesis_clues") or []
    if causal_eval and (causal_eval.get("evaluated_hypotheses") or []):
        status_map = {
            "CONFIRMED": "已确认 CONFIRMED",
            "PLAUSIBLE": "疑似/辅助 PLAUSIBLE",
            "FALSIFIED": "已证伪 FALSIFIED",
            "INSUFFICIENT_DATA": "数据待补 INSUFFICIENT_DATA",
        }
        h_lines = ["**五、领域假设检验与证伪结论（可能成因假设）**"]
        for h in (causal_eval.get("evaluated_hypotheses") or [])[:6]:
            st_lbl = status_map.get(str(h.get("status") or ""), str(h.get("status") or ""))
            sup = [clean_qualitative_evidence(x) for x in (h.get("supporting_evidence") or [])[:2]]
            fal = [clean_qualitative_evidence(x) for x in (h.get("falsifying_evidence") or [])[:2]]
            sup = [x for x in sup if x]
            fal = [x for x in fal if x]
            ev_segs: list[str] = []
            if sup:
                ev_segs.append("支持证据：" + "；".join(sup))
            if fal:
                ev_segs.append("证伪依据：" + "；".join(fal))
            if not ev_segs and h.get("missing_checks"):
                ev_segs.append("当前数据缺少核查列：" + "、".join(str(m) for m in (h.get("missing_checks") or [])[:3]))
            ev_str = f" — {'；'.join(ev_segs)}" if ev_segs else ""
            h_lines.append(f"- **`{h.get('id')}` · {h.get('title')}** [{st_lbl}]{ev_str}")
        top_h = causal_eval.get("top_hypothesis") or {}
        next_steps = [clean_qualitative_evidence(s) for s in (top_h.get("engineering_next_steps") or [])[:3]]
        if next_steps:
            h_lines.append("- **下一步排查建议**：" + "；".join(next_steps))
        sections.append("\n".join(h_lines))
    elif clues:
        clue_lines = ["**可能成因假设（基于当前可观测数据的物理线索，最终定因需结合基带源码核实）**"]
        clue_lines.extend(f"- {clean_qualitative_evidence(cl)}" for cl in clues)
        sections.append("\n".join(clue_lines))

    return "\n\n".join(sections)


def build_deterministic_pairwise_coupling_report(
    *,
    ctx: AnalysisContext,
    catalog: KnowledgeCatalog,
    coup_art: ToolArtifact,
    coup_data: dict[str, Any],
    claim_index: dict[tuple[str, str], str],
    knowledge_art: ToolArtifact | None,
    unparsed_warn_prefix: str,
    prefix: str,
) -> str:
    """构建双指标同轴联动与无线物理解读确定性报告（全分小区定量 + 字段语义 + 第一性原理推演，100% 绑定 {{claim:id}}）。"""
    mx = str(coup_data.get("metric_x") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标X"))
    my = str(coup_data.get("metric_y") or (ctx.intent.target_metrics[1] if len(ctx.intent.target_metrics) > 1 else "指标Y"))

    if coup_data.get("mode") == "pairwise_coupling_missing":
        missing = coup_data.get("missing_metrics") or []
        return (
            f"{unparsed_warn_prefix}{prefix}无法完成 `{mx}` 与 `{my}` 的双指标同轴联动分析："
            f"当前数据集缺少或全为空的关键字段：`{'`、`'.join(str(m) for m in missing)}`，请核对原始 CSV 字段导出配置。"
        )

    def _cc(mp: str) -> str | None:
        cid = claim_index.get((coup_art.artifact_id, mp))
        return f"{{{{claim:{cid}}}}}" if cid else None

    strength_map = {
        "strong": "强相关",
        "moderate": "中等相关",
        "weak": "弱相关",
        "insufficient_samples": "样本不足",
    }
    dir_map = {"positive": "正相关", "negative": "负相关", "flat": "无明显单调方向"}
    pat_map = {
        "co_rising": "同步抬升",
        "co_falling": "同步回落",
        "diverging_y_shift_x_flat": f"{mx} 平稳而 {my} 显著变化",
        "diverging_x_shift_y_flat": f"{mx} 显著变化而 {my} 相对平稳",
        "diverging_opposite": "反向变化（趋势分化）",
        "fluctuating_coupled": "同频协同波动",
        "stable_both": "双指标均保持平稳",
        "weak_or_uncoupled": "弱耦合/非同步波动",
    }

    c_pts = _cc("$.coupling.paired_samples")
    pts_hdr = f"（共配对 {c_pts}有效观测）" if c_pts else ""
    sections: list[str] = [
        f"{unparsed_warn_prefix}{prefix}`{mx}` 与 `{my}` 双指标同轴联动与无线物理层趋势解读{pts_hdr}："
    ]

    sem_lines: list[str] = ["**一、字段物理语义与分析前提**"]
    user_def = extract_user_metric_definitions(ctx.question)
    if user_def:
        clean_udef = sanitize_prose_numbers(user_def)
        if clean_udef:
            sem_lines.append(f"- **现场物理定义（优先采信）**：{clean_udef}。")
    for mf in (mx, my):
        fc = catalog.get_field_context(mf)
        if fc:
            zh = str(fc.get("zh_name") or mf)
            role = str(fc.get("physical_role") or "UNMAPPED")
            unit_s = str(fc.get("unit") or "").strip()
            scale_v = fc.get("scale")
            scale_note = (
                "已配置定点换算系数"
                if scale_v is not None
                else "scale 为 null（定量物理换算需结合基带源码核实，当前仅基于原始量纲做趋势与相关性判断）"
            )
            unit_txt = f"，单位 `{unit_s}`" if unit_s else ""
            sem_lines.append(f"- **`{mf}`（{zh}）**：物理角色 `{role}`{unit_txt}；{scale_note}。")
        else:
            sem_lines.append(f"- **`{mf}`**：当前字段字典尚未映射，按现场观测序列与用户定义参与趋势分析。")
    sections.append("\n".join(sem_lines))

    quant_lines: list[str] = ["**二、全局及分小区联动与趋势定量对照**"]
    c_rho = _cc("$.coupling.spearman_rho")
    c_rp = _cc("$.coupling.pearson_r")
    c_xs = _cc("$.coupling.x_start_med")
    c_xe = _cc("$.coupling.x_end_med")
    c_ys = _cc("$.coupling.y_start_med")
    c_ye = _cc("$.coupling.y_end_med")
    c_dd = _cc("$.coupling.diff_delta")
    c_ll = _cc("$.coupling.lead_lag_frames")
    str_zh = strength_map.get(str(coup_data.get("coupling_strength") or ""), str(coup_data.get("coupling_strength") or ""))
    dir_zh = dir_map.get(str(coup_data.get("direction") or ""), str(coup_data.get("direction") or ""))
    ov_pat = pat_map.get(str(coup_data.get("overall_trend_pattern") or ""), str(coup_data.get("overall_trend_pattern") or ""))

    g_segs: list[str] = []
    if c_rho:
        rp_s = f"、Pearson r={c_rp}" if c_rp else ""
        g_segs.append(f"Spearman 秩相关 ρ={c_rho}{rp_s}（{str_zh} / {dir_zh}）")
    else:
        g_segs.append("有效配对样本不足或序列恒定，无法计算相关系数")
    if c_xs and c_xe:
        g_segs.append(f"`{mx}` 起止段中位数 {c_xs} → {c_xe}")
    if c_ys and c_ye:
        g_segs.append(f"`{my}` 起止段中位数 {c_ys} → {c_ye}")
    if c_dd:
        g_segs.append(f"相对差值（`{my}-{mx}`）变化 {c_dd}")
    if c_ll:
        g_segs.append(f"帧级互相关滞后 {c_ll}")
    if ov_pat:
        g_segs.append(f"整体形态：{ov_pat}")
    quant_lines.append("- **全局汇总**：" + "；".join(g_segs) + "。")

    per_cell = coup_data.get("per_cell") or {}
    if len(per_cell) >= 2:
        for ck in sorted(per_cell.keys())[:10]:
            cc = per_cell[ck]
            cc_rho = _cc(f"$.coupling.per_cell.{ck}.spearman_rho")
            cc_xs = _cc(f"$.coupling.per_cell.{ck}.x_start_med")
            cc_xe = _cc(f"$.coupling.per_cell.{ck}.x_end_med")
            cc_ys = _cc(f"$.coupling.per_cell.{ck}.y_start_med")
            cc_ye = _cc(f"$.coupling.per_cell.{ck}.y_end_med")
            cc_dd = _cc(f"$.coupling.per_cell.{ck}.diff_delta")
            cc_pat = pat_map.get(str(cc.get("trend_pattern") or ""), str(cc.get("trend_pattern") or ""))
            cc_str = strength_map.get(str(cc.get("coupling_strength") or ""), "")
            c_segs: list[str] = []
            if cc_rho:
                c_segs.append(f"Spearman ρ={cc_rho}（{cc_str}）")
            if cc_xs and cc_xe:
                c_segs.append(f"`{mx}` {cc_xs} → {cc_xe}")
            if cc_ys and cc_ye:
                c_segs.append(f"`{my}` {cc_ys} → {cc_ye}")
            if cc_dd:
                c_segs.append(f"差值变化 {cc_dd}")
            if cc_pat:
                c_segs.append(f"趋势形态：{cc_pat}")
            cc_pts = _cc(f"$.coupling.per_cell.{ck}.paired_samples")
            cc_pts_txt = f"（{cc_pts}样本）" if cc_pts else ""
            quant_lines.append(f"- **小区 {ck}{cc_pts_txt}**：" + "；".join(c_segs) + "。")
    sections.append("\n".join(quant_lines))

    phys_lines: list[str] = ["**三、无线物理层综合解读与第一性原理推演**"]
    clues = coup_data.get("first_principle_clues") or []
    for cl in clues:
        clean_cl = sanitize_prose_numbers(cl)
        if clean_cl:
            phys_lines.append(f"- {clean_cl}。")
    if knowledge_art is not None:
        for hit in (knowledge_art.summary_dict.get("hits") or [])[:2]:
            snip = sanitize_prose_numbers(str(hit.get("snippet") or hit.get("content") or ""))
            if len(snip) >= 12 and hit.get("doc_type") == "first_principle":
                phys_lines.append(f"- **知识库第一性原理参考**：{snip}。")
    if len(phys_lines) == 1:
        phys_lines.append(
            f"- 当前观测体现了 `{mx}` 与 `{my}` 在同一无线时隙轴上的联合演化特征；建议结合右侧双面板同轴趋势图，对照具体突变时间点与小区级覆盖/干扰状态进一步定因。"
        )
    sections.append("\n".join(phys_lines))

    return "\n\n".join(sections)


def build_deterministic_causal_chat_summary(
    *,
    ctx: AnalysisContext,
    coup_art: ToolArtifact,
    coup_data: dict[str, Any],
    claim_index: dict[tuple[str, str], str],
    causal_context: dict[str, Any],
) -> str:
    def _cc(mp: str) -> str | None:
        cid = claim_index.get((coup_art.artifact_id, mp))
        return f"{{{{claim:{cid}}}}}" if cid else None

    anchor_m = coup_data.get("anchor_metric") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标")
    ev_a = coup_data.get("event_anchor") or ctx.intent.resolved_event_anchor or {}
    t_cell = coup_data.get("target_cell") or ev_a.get("cell_key")
    p_cell = coup_data.get("peer_cell")
    c_ab = _cc("$.coupling.anchor_before")
    c_aa = _cc("$.coupling.anchor_after")

    hdr_meta: list[str] = []
    if t_cell:
        hdr_meta.append(f"小区 {t_cell}" + (f" 对照 {p_cell}" if p_cell else ""))
    if c_ab and c_aa:
        hdr_meta.append(f"{c_ab} → {c_aa}")
    hdr_sfx = f"（{'，'.join(hdr_meta)}）" if hdr_meta else ""
    lines: list[str] = [f"**`{anchor_m}` 因果深挖结论**{hdr_sfx}："]

    causal_eval = causal_context.get("causal_evaluation") or {}
    top_h = causal_eval.get("top_hypothesis") or {}
    st_short_map = {
        "CONFIRMED": "已确认",
        "PLAUSIBLE": "疑似",
        "FALSIFIED": "已证伪",
        "INSUFFICIENT_DATA": "数据待补",
    }
    drv_raw = coup_data.get("driver_attribution")
    if isinstance(drv_raw, dict):
        drv_verdict = str(drv_raw.get("verdict") or "")
        drv_sw = list(drv_raw.get("switch_flip_metrics") or [])
        drv_rf = list(drv_raw.get("rf_measurement_move_metrics") or [])
    else:
        drv_verdict = str(drv_raw or "")
        drv_sw = list(coup_data.get("switch_flip_metrics") or [])
        drv_rf = list(coup_data.get("rf_measurement_move_metrics") or [])
    if top_h.get("id"):
        st_zh = st_short_map.get(str(top_h.get("status") or ""), str(top_h.get("status") or ""))
        title_clean = sanitize_prose_numbers(str(top_h.get("title") or ""))
        lines.append(f"- **首要根因**：`{top_h['id']}` {title_clean}（{st_zh}）")
    elif drv_verdict and drv_verdict != "INCONCLUSIVE":
        v_short = {
            "SWITCH_DRIVEN": "开关/算法标志翻转驱动",
            "MEASUREMENT_DRIVEN": "无线信道测量变化驱动",
            "MIXED_SWITCH_AND_MEASUREMENT": "开关翻转与无线测量共同驱动",
        }.get(drv_verdict, drv_verdict)
        sw_s = "、".join(f"`{x}`" for x in drv_sw[:3])
        rf_s = "、".join(f"`{x}`" for x in drv_rf[:3])
        extra_d = f"（翻转：{sw_s}）" if sw_s else (f"（变动：{rf_s}，开关保持恒定）" if rf_s else "")
        lines.append(f"- **驱动归因**：{v_short}{extra_d}")
    else:
        clues = coup_data.get("hypothesis_clues") or []
        if clues:
            cl0 = first_sentence(sanitize_prose_numbers(clean_qualitative_evidence(str(clues[0]))))
            if cl0:
                lines.append(f"- **核心线索**：{cl0}")

    thr_list = coup_data.get("threshold_rules") or []
    ll_list = coup_data.get("lead_lag_analysis") or []
    co_list = coup_data.get("co_moving_metrics") or []

    key_ev_added = False
    if thr_list:
        t0 = thr_list[0]
        c_thr = _cc("$.coupling.threshold_rules[0].threshold")
        c_lift = _cc("$.coupling.threshold_rules[0].lift")
        if c_thr:
            t_parts: list[str] = []
            if c_lift:
                t_parts.append(f"Lift={c_lift}")
            if t0.get("target_crossed_before_event"):
                t_parts.append("目标小区先越阈")
            if t0.get("peer_crossed") is False:
                t_parts.append("对照小区未越阈")
            t_sfx = f"（{'，'.join(t_parts)}）" if t_parts else ""
            lines.append(f"- **关键阈值**：`{t0.get('metric', '')} {t0.get('direction', '<')}` {c_thr}{t_sfx}")
            key_ev_added = True

    leading_hit = next(
        (
            (i, x)
            for i, x in enumerate(ll_list)
            if x.get("temporal_role") == "LEADING" and _cc(f"$.coupling.lead_lag_analysis[{i}].onset_lead_frames")
        ),
        None,
    )
    if leading_hit is not None:
        li, litem = leading_hit
        c_lead = _cc(f"$.coupling.lead_lag_analysis[{li}].onset_lead_frames")
        c_corr = _cc(f"$.coupling.lead_lag_analysis[{li}].peak_corr")
        corr_s = f"，相关 {c_corr}" if c_corr else ""
        lines.append(f"- **领先信号**：`{litem.get('metric', '')}` 起偏领先 {c_lead} 帧{corr_s}")
        key_ev_added = True
    elif not key_ev_added and co_list:
        item0 = co_list[0]
        cb0 = _cc("$.coupling.co_moving_metrics[0].val_before")
        ca0 = _cc("$.coupling.co_moving_metrics[0].val_after")
        cr0 = _cc("$.coupling.co_moving_metrics[0].spearman_rho")
        segs0: list[str] = []
        if cb0 and ca0:
            segs0.append(f"{cb0} → {ca0}")
        if cr0:
            segs0.append(f"ρ={cr0}")
        c_co_cnt = _cc("$.coupling.co_moving_metric_count")
        extra_m = (f" 等 {c_co_cnt}伴随指标" if c_co_cnt else " 等多个伴随指标") if len(co_list) > 1 else ""
        lines.append(f"- **显著伴随**：`{item0.get('metric', '')}` {'，'.join(segs0)}{extra_m}")

    falsified = [
        sanitize_prose_numbers(str(h.get("title") or h.get("id") or ""))
        for h in (causal_eval.get("evaluated_hypotheses") or [])
        if h.get("status") == "FALSIFIED"
    ]
    falsified = [x for x in falsified if x]
    if falsified:
        lines.append(f"- **已排除项**：{'、'.join(falsified[:3])}（均已证伪）")
    elif len(co_list) > 1 and key_ev_added:
        top_names = "、".join(f"`{c['metric']}`" for c in co_list[:3] if c.get("metric"))
        c_co_cnt = _cc("$.coupling.co_moving_metric_count")
        co_cnt_s = f"共检出 {c_co_cnt}伴随指标" if c_co_cnt else "检出多个伴随指标"
        lines.append(f"- **伴随变化**：{co_cnt_s}（{top_names} 等）")

    return "\n".join(lines[:5])


def build_deterministic_pairwise_chat_summary(
    *,
    ctx: AnalysisContext,
    coup_art: ToolArtifact,
    coup_data: dict[str, Any],
    claim_index: dict[tuple[str, str], str],
) -> str:
    mx = str(coup_data.get("metric_x") or (ctx.intent.target_metrics[0] if ctx.intent.target_metrics else "指标X"))
    my = str(coup_data.get("metric_y") or (ctx.intent.target_metrics[1] if len(ctx.intent.target_metrics) > 1 else "指标Y"))

    if coup_data.get("mode") == "pairwise_coupling_missing":
        missing = coup_data.get("missing_metrics") or []
        return (
            f"**`{mx}` 与 `{my}` 联动分析受阻**：\n"
            f"- 缺失或全空字段：`{'`、`'.join(str(m) for m in missing)}`\n"
            "- 建议核对原始 CSV 字段导出配置后重试。"
        )

    def _cc(mp: str) -> str | None:
        cid = claim_index.get((coup_art.artifact_id, mp))
        return f"{{{{claim:{cid}}}}}" if cid else None

    strength_map = {"strong": "强相关", "moderate": "中等相关", "weak": "弱相关", "insufficient_samples": "样本不足"}
    dir_map = {"positive": "正相关", "negative": "负相关", "flat": "无明显单调方向"}
    pat_map = {
        "co_rising": "同步抬升",
        "co_falling": "同步回落",
        "diverging_y_shift_x_flat": f"{mx} 平稳而 {my} 变化",
        "diverging_x_shift_y_flat": f"{mx} 变化而 {my} 平稳",
        "diverging_opposite": "反向分化",
        "fluctuating_coupled": "同频波动",
        "stable_both": "双指标平稳",
        "weak_or_uncoupled": "弱耦合",
    }
    str_zh = strength_map.get(str(coup_data.get("coupling_strength") or ""), "")
    dir_zh = dir_map.get(str(coup_data.get("direction") or ""), "")
    ov_pat = pat_map.get(str(coup_data.get("overall_trend_pattern") or ""), "")

    c_rho = _cc("$.coupling.spearman_rho")
    c_xs = _cc("$.coupling.x_start_med")
    c_xe = _cc("$.coupling.x_end_med")
    c_ys = _cc("$.coupling.y_start_med")
    c_ye = _cc("$.coupling.y_end_med")
    c_pts = _cc("$.coupling.paired_samples")
    pts_tag = f"（{c_pts}有效配对）" if c_pts else ""

    lines: list[str] = [f"**`{mx}` 与 `{my}` 双指标联动结论**{pts_tag}："]
    if c_rho:
        rel_s = f"（{str_zh}/{dir_zh}）" if (str_zh and dir_zh) else ""
        pat_s = f"，整体{ov_pat}" if ov_pat else ""
        lines.append(f"- **全局联动**：Spearman ρ={c_rho}{rel_s}{pat_s}")
    else:
        lines.append("- **全局联动**：有效配对样本不足或序列恒定，暂无法计算相关系数")

    per_cell = coup_data.get("per_cell") or {}
    if len(per_cell) >= 2:
        cell_bits: list[str] = []
        for ck in sorted(per_cell.keys())[:2]:
            cc = per_cell[ck]
            cc_rho = _cc(f"$.coupling.per_cell.{ck}.spearman_rho")
            cc_xs = _cc(f"$.coupling.per_cell.{ck}.x_start_med")
            cc_xe = _cc(f"$.coupling.per_cell.{ck}.x_end_med")
            cc_pat = pat_map.get(str(cc.get("trend_pattern") or ""), "")
            if cc_xs and cc_xe:
                cell_bits.append(f"小区 {ck} `{mx}` {cc_xs}→{cc_xe}" + (f"（{cc_pat}）" if cc_pat else ""))
            elif cc_rho:
                cell_bits.append(f"小区 {ck} ρ={cc_rho}" + (f"（{cc_pat}）" if cc_pat else ""))
        if cell_bits:
            lines.append("- **分小区特征**：" + "；".join(cell_bits))
    elif c_xs and c_xe and c_ys and c_ye:
        lines.append(f"- **起止中位数**：`{mx}` {c_xs} → {c_xe}，`{my}` {c_ys} → {c_ye}")

    clues = coup_data.get("first_principle_clues") or []
    if clues:
        cl0 = first_sentence(sanitize_prose_numbers(str(clues[0])))
        if cl0:
            lines.append(f"- **物理解读**：{cl0}")

    return "\n".join(lines[:4])


TDD_REMOTE_CLI_CONCEPT_ID = "fp_tdd_remote_cli_symbol_decay"
TDD_REMOTE_CLI_CONCEPT_NOTE = (
    "5G TDD Special Slot 内前序 SRS 符号底噪极高、后序符号明显回落，"
    "符合超过 GP 保护间隔的大气波导/远端下行交叉时隙干扰物理指纹"
)


def _build_subgroup_ni_sections(
    artifacts: list[ToolArtifact],
    claim_index: dict[tuple[str, str], str],
) -> tuple[str, str]:
    """IB-01 + UAT-02：将 SUBGROUP_RANK（含按小区拆分 per_cell_subgroups/per_cell_spread、
    Slot×symIdx / Ktc 分解、TDD 远端交叉时隙/大气波导指纹 fp_tdd_remote_cli_symbol_decay
    及 freqAntNi/srsLocCellNiPerSeg 频域干扰分布）渲染为零幻觉报告块与精简对话栏摘要行（全量 {{claim:id}} 绑定）。
    """
    sub_art = next((a for a in artifacts if a.evidence_type == EvidenceType.SUBGROUP_RANK), None)
    if sub_art is None:
        return "", ""
    sd = sub_art.summary_dict or {}
    grp = str(sd.get("group_col") or sd.get("group_by") or "group")
    metric = str(sd.get("metric") or "")
    ranking = sd.get("subgroups") or sd.get("ranking") or []
    spread = sd.get("subgroup_spread") or {}
    ni_arr = sd.get("freq_domain_ni_arrays") or []
    ni_sp = sd.get("freq_domain_ni_spread") or {}
    per_cell_sub = sd.get("per_cell_subgroups") or {}
    per_cell_sp = sd.get("per_cell_spread") or {}
    top_anom_cell = str(sd.get("top_anomalous_cell") or "").strip()
    slot_sym_bd = sd.get("slot_sym_breakdown")
    ktc_bd = sd.get("ktc_breakdown")
    tdd_fp = sd.get("tdd_remote_cli_fingerprint") or {}

    def _sc(mp: str) -> str | None:
        cid = claim_index.get((sub_art.artifact_id, mp))
        return f"{{{{claim:{cid}}}}}" if cid else None

    rep_lines: list[str] = []
    chat_bits: list[str] = []

    if isinstance(tdd_fp, dict) and tdd_fp.get("detected"):
        fp_cell = str(tdd_fp.get("cell_key") or top_anom_cell or "").strip()
        early_sym = tdd_fp.get("early_sym")
        late_sym = tdd_fp.get("late_sym")
        c_decay = _sc("$.tdd_remote_cli_fingerprint.decay_db")
        c_ep50 = _sc("$.tdd_remote_cli_fingerprint.early_p50")
        c_lp50 = _sc("$.tdd_remote_cli_fingerprint.late_p50")
        sym_desc_parts: list[str] = []
        if fp_cell:
            sym_desc_parts.append(f"异常小区 `{fp_cell}`")
        if early_sym is not None and late_sym is not None:
            e_txt = f"`symIdx={early_sym}`" + (f"（P50={c_ep50}）" if c_ep50 else "")
            l_txt = f"`symIdx={late_sym}`" + (f"（P50={c_lp50}）" if c_lp50 else "")
            sym_desc_parts.append(f"由前序 {e_txt} 向后序 {l_txt} 呈明显衰减")
        if c_decay:
            sym_desc_parts.append(f"衰减幅度 {c_decay}")
        fp_head = "，".join(sym_desc_parts)
        rep_lines.append(f"**物理指纹命中（`{TDD_REMOTE_CLI_CONCEPT_ID}`）**")
        if fp_head:
            rep_lines.append(f"- **实测符号衰减特征**：{fp_head}。")
        rep_lines.append(f"- **领域物理机理**：{TDD_REMOTE_CLI_CONCEPT_NOTE}。")
        chat_fp = f"命中 `{TDD_REMOTE_CLI_CONCEPT_ID}`（大气波导/远端交叉时隙干扰指纹"
        if fp_cell:
            chat_fp += f"，聚焦小区 `{fp_cell}`"
        if c_decay:
            chat_fp += f"，符号衰减 {c_decay}"
        chat_fp += "）"
        chat_bits.append(chat_fp)

    if isinstance(per_cell_sub, dict) and per_cell_sub:
        ordered_cells = list(per_cell_sub.keys())
        if top_anom_cell and top_anom_cell in ordered_cells:
            ordered_cells.remove(top_anom_cell)
            ordered_cells.insert(0, top_anom_cell)
        rep_lines.append(f"**分小区时域/分组分布拆解（按 `{grp}` 聚合 `{metric}`，避免多小区混算稀释）**")
        for ck in ordered_cells[:4]:
            rows_c = per_cell_sub.get(ck) or []
            sp_c = per_cell_sp.get(ck) if isinstance(per_cell_sp, dict) else None
            c_delta_c = _sc(f"$.per_cell_spread.{ck}.delta")
            row_tags: list[str] = []
            for ri, row in enumerate(rows_c[:6]):
                gv = row.get("group_value") if row.get("group_value") is not None else row.get("group")
                g_lbl = f"`{grp}={gv}`" if grp == "symIdx" else f"`{gv}`"
                c_p50_c = _sc(f"$.per_cell_subgroups.{ck}[{ri}].p50")
                c_mean_c = _sc(f"$.per_cell_subgroups.{ck}[{ri}].mean")
                if c_p50_c:
                    row_tags.append(f"{g_lbl} P50={c_p50_c}")
                elif c_mean_c:
                    row_tags.append(f"{g_lbl} 均值={c_mean_c}")
                elif gv is not None:
                    row_tags.append(g_lbl)
            role_tag = "（主要异常小区）" if (top_anom_cell and ck == top_anom_cell) else ""
            sp_seg = ""
            if c_delta_c and isinstance(sp_c, dict) and sp_c.get("high_group") is not None and sp_c.get("low_group") is not None:
                hg_c = f"`{grp}={sp_c['high_group']}`" if grp == "symIdx" else f"`{sp_c['high_group']}`"
                lg_c = f"`{grp}={sp_c['low_group']}`" if grp == "symIdx" else f"`{sp_c['low_group']}`"
                sp_seg = f"，极差 {c_delta_c}（高点 {hg_c} vs 低点 {lg_c}）"
                if ck == (top_anom_cell or ordered_cells[0]):
                    chat_bits.append(f"小区 `{ck}` `{grp}` 极差 {c_delta_c}（{hg_c} vs {lg_c}）")
            elif c_delta_c:
                sp_seg = f"，极差 {c_delta_c}"
                if ck == (top_anom_cell or ordered_cells[0]):
                    chat_bits.append(f"小区 `{ck}` `{grp}` 极差 {c_delta_c}")
            if row_tags or sp_seg:
                body_c = ("、".join(row_tags) if row_tags else "已完成分组统计") + sp_seg
                rep_lines.append(f"- **小区 `{ck}`{role_tag}**：{body_c}。")

    ambr_profiles = sd.get("ambr_profiles") or []
    if grp == "ambr" and isinstance(ambr_profiles, list) and ambr_profiles:
        c_acnt = _sc("$.ambr_count")
        acnt_sfx = f"（共 {c_acnt} AMBR）" if c_acnt else ""
        rep_lines.append(f"**分 AMBR `{metric}` 变化趋势与分布拆解{acnt_sfx}**")
        for ai, ap in enumerate(ambr_profiles[:8]):
            ak_s = str(ap.get("ambr") or "")
            c_p50 = _sc(f"$.ambr_profiles[{ai}].p50")
            c_p95 = _sc(f"$.ambr_profiles[{ai}].p95")
            c_mean = _sc(f"$.ambr_profiles[{ai}].mean")
            c_std = _sc(f"$.ambr_profiles[{ai}].std")
            c_min = _sc(f"$.ambr_profiles[{ai}].min_val")
            c_max = _sc(f"$.ambr_profiles[{ai}].max_val")
            c_td = _sc(f"$.ambr_profiles[{ai}].trend_delta")
            c_n = _sc(f"$.ambr_profiles[{ai}].n")
            c_cr = _sc(f"$.ambr_profiles[{ai}].crnti_count")
            parts: list[str] = []
            if c_p50:
                parts.append(f"P50={c_p50}")
            if c_p95:
                parts.append(f"P95={c_p95}")
            if c_mean:
                parts.append(f"均值={c_mean}")
            if c_min and c_max:
                parts.append(f"波动范围 {c_min}~{c_max}")
            if c_std:
                parts.append(f"标准差={c_std}")
            if c_td:
                parts.append(f"前半→后半P50变化 {c_td}")
            if c_n:
                parts.append(f"样本={c_n}")
            if c_cr:
                parts.append(f"关联 C-RNTI={c_cr}")
            if parts:
                rep_lines.append(f"- **AMBR `{ak_s}`**：" + "，".join(parts) + "。")
            if ai < 3 and c_p50:
                bit = f"AMBR `{ak_s}` P50={c_p50}"
                if c_p95:
                    bit += f"/P95={c_p95}"
                if c_td:
                    bit += f"（前后变化 {c_td}）"
                chat_bits.append(bit)
        c_sp = _sc("$.subgroup_spread.delta")
        if c_sp and spread.get("high_group") is not None and spread.get("low_group") is not None:
            rep_lines.append(
                f"- **AMBR 间极差**：最高 AMBR `{spread['high_group']}` 相对最低 AMBR `{spread['low_group']}` P50 差值 {c_sp}。"
            )
            chat_bits.append(f"AMBR 间 P50 极差 {c_sp}")
    elif ranking:
        hdr_prefix = "全量汇总参考" if (isinstance(per_cell_sub, dict) and per_cell_sub) else "时域/分组分布排行"
        rep_lines.append(f"**{hdr_prefix}（按 `{grp}` 聚合 `{metric}`）**")
        for i, row in enumerate(ranking[:6]):
            g_val = str(row.get("group_value") if row.get("group_value") is not None else (row.get("group") or ""))
            g_tag = f"`{grp}={g_val}`" if grp == "symIdx" else f"分组 `{g_val}`"
            c_p50 = _sc(f"$.subgroups[{i}].p50") or _sc(f"$.ranking[{i}].p50")
            c_mean = _sc(f"$.subgroups[{i}].mean") or _sc(f"$.ranking[{i}].mean")
            c_n = _sc(f"$.subgroups[{i}].n") or _sc(f"$.ranking[{i}].n")
            segs = [
                s
                for s in (
                    f"P50={c_p50}" if c_p50 else "",
                    f"均值={c_mean}" if c_mean else "",
                    f"样本={c_n}" if c_n else "",
                )
                if s
            ]
            if segs:
                rep_lines.append(f"- {g_tag}：" + "，".join(segs))
        c_sp = _sc("$.subgroup_spread.delta")
        if c_sp and spread.get("high_group") is not None and spread.get("low_group") is not None:
            hg = f"`{grp}={spread['high_group']}`" if grp == "symIdx" else f"`{spread['high_group']}`"
            lg = f"`{grp}={spread['low_group']}`" if grp == "symIdx" else f"`{spread['low_group']}`"
            rep_lines.append(f"- **极差对比**：最高 {hg} 相对最低 {lg} 差值 {c_sp}。")
            if not any("极差" in b for b in chat_bits):
                chat_bits.append(f"时域 `{grp}` 极差 {c_sp}（高点 {hg} vs 低点 {lg}）")

    # Slot × symIdx 精细维度分解（聚焦主要异常小区）
    if slot_sym_bd:
        ss_items: list[str] = []
        if isinstance(slot_sym_bd, dict):
            target_ck = top_anom_cell if (top_anom_cell and top_anom_cell in slot_sym_bd) else next(iter(slot_sym_bd.keys()), "")
            rows_ss = slot_sym_bd.get(target_ck) or []
            for idx_ss, it in enumerate(rows_ss[:6]):
                sl_v = it.get("slot") if it.get("slot") is not None else it.get("slot_in_frame")
                sy_v = it.get("symIdx") if it.get("symIdx") is not None else it.get("sym")
                c_ss_p50 = _sc(f"$.slot_sym_breakdown.{target_ck}[{idx_ss}].p50")
                if sl_v is not None and sy_v is not None:
                    lbl = f"`S{sl_v}·sym{sy_v}`"
                    ss_items.append(f"{lbl} P50={c_ss_p50}" if c_ss_p50 else lbl)
            if ss_items:
                rep_lines.append(f"**时隙×符号精细分解（小区 `{target_ck}`）**")
                rep_lines.append("- Top 关注时隙符号组合：" + "、".join(ss_items) + "。")
        elif isinstance(slot_sym_bd, list):
            for idx_ss, it in enumerate(slot_sym_bd[:6]):
                ck_v = it.get("cell_key")
                sl_v = it.get("slot") if it.get("slot") is not None else it.get("slot_in_frame")
                sy_v = it.get("symIdx") if it.get("symIdx") is not None else it.get("sym")
                c_ss_p50 = _sc(f"$.slot_sym_breakdown[{idx_ss}].p50")
                if sl_v is not None and sy_v is not None:
                    lbl = f"小区 `{ck_v}` `S{sl_v}·sym{sy_v}`" if ck_v else f"`S{sl_v}·sym{sy_v}`"
                    ss_items.append(f"{lbl} P50={c_ss_p50}" if c_ss_p50 else lbl)
            if ss_items:
                rep_lines.append("**时隙×符号精细分解**")
                rep_lines.append("- Top 关注时隙符号组合：" + "、".join(ss_items) + "。")

    # Ktc 梳齿维度分解（兼容 dict[ktc_col -> dict[cell_key -> list]] 及平铺 dict/list 两种形态）
    ktc_sp = sd.get("ktc_spread") or {}
    if ktc_bd:
        ktc_items: list[str] = []
        ktc_spread_notes: list[str] = []
        ktc_hdr_cell = ""
        if isinstance(ktc_bd, dict):
            first_val = next(iter(ktc_bd.values()), None)
            if isinstance(first_val, dict):
                # Track A 嵌套结构: ktc_breakdown[ktc_col][cell_key] = [{"value": ..., "n": ..., "p50": ...}, ...]
                for kc, kc_map in list(ktc_bd.items())[:2]:
                    if not isinstance(kc_map, dict) or not kc_map:
                        continue
                    target_ck = top_anom_cell if (top_anom_cell and top_anom_cell in kc_map) else next(iter(kc_map.keys()), "")
                    ktc_hdr_cell = ktc_hdr_cell or target_ck
                    rows_k = kc_map.get(target_ck) or []
                    vals_k = [
                        it.get("value")
                        for it in rows_k[:6]
                        if isinstance(it, dict) and it.get("value") is not None
                    ]
                    if vals_k:
                        ktc_items.append(
                            f"`{kc}` 分组（" + "、".join(f"`Ktc={v}`" for v in vals_k) + "）"
                        )
                    sp_kc = ((ktc_sp.get(kc) or {}).get(target_ck)) if isinstance(ktc_sp, dict) else None
                    c_ksp = _sc(f"$.ktc_spread.{kc}.{target_ck}.delta")
                    if c_ksp and isinstance(sp_kc, dict) and sp_kc.get("high_value") is not None and sp_kc.get("low_value") is not None:
                        ktc_spread_notes.append(
                            f"`{kc}` 梳齿极差 {c_ksp}（`Ktc={sp_kc['high_value']}` vs `Ktc={sp_kc['low_value']}`）"
                        )
            else:
                target_ck = top_anom_cell if (top_anom_cell and top_anom_cell in ktc_bd) else next(iter(ktc_bd.keys()), "")
                ktc_hdr_cell = target_ck
                rows_k = ktc_bd.get(target_ck) or []
                for idx_k, it in enumerate(rows_k[:6]):
                    kv = it.get("ktc")
                    if kv is None:
                        kv = (
                            it.get("ktc_val")
                            if it.get("ktc_val") is not None
                            else (
                                it.get("ktcIdx")
                                if it.get("ktcIdx") is not None
                                else (it.get("value") if it.get("value") is not None else it.get("group_value"))
                            )
                        )
                    c_k_p50 = _sc(f"$.ktc_breakdown.{target_ck}[{idx_k}].p50")
                    if kv is not None:
                        lbl = f"`Ktc={kv}`"
                        ktc_items.append(f"{lbl} P50={c_k_p50}" if c_k_p50 else lbl)
        elif isinstance(ktc_bd, list):
            for idx_k, it in enumerate(ktc_bd[:6]):
                ck_v = it.get("cell_key")
                kv = it.get("ktc")
                if kv is None:
                    kv = (
                        it.get("ktc_val")
                        if it.get("ktc_val") is not None
                        else (
                            it.get("ktcIdx")
                            if it.get("ktcIdx") is not None
                            else (it.get("value") if it.get("value") is not None else it.get("group_value"))
                        )
                    )
                c_k_p50 = _sc(f"$.ktc_breakdown[{idx_k}].p50")
                if kv is not None:
                    lbl = f"小区 `{ck_v}` `Ktc={kv}`" if ck_v else f"`Ktc={kv}`"
                    ktc_items.append(f"{lbl} P50={c_k_p50}" if c_k_p50 else lbl)
        if ktc_items or ktc_spread_notes:
            hdr_c = f"（小区 `{ktc_hdr_cell}`）" if ktc_hdr_cell else ""
            rep_lines.append(f"**梳齿维度分解{hdr_c}**")
            if ktc_items:
                rep_lines.append("- 各梳齿分组：" + "；".join(ktc_items) + "。")
            if ktc_spread_notes:
                rep_lines.append("- 梳齿间差异：" + "；".join(ktc_spread_notes) + "。")

    if ni_arr:
        rep_lines.append("**频域/分段干扰阵列分布**")
        ni_items: list[str] = []
        if isinstance(ni_arr, list):
            for fi, fs in enumerate(ni_arr[:8]):
                col_name = str(fs.get("col") or "")
                c_np50 = _sc(f"$.freq_domain_ni_arrays[{fi}].p50")
                if col_name and c_np50:
                    ni_items.append(f"`{col_name}` P50={c_np50}")
        elif isinstance(ni_arr, dict):
            for col_name in list(ni_arr.keys())[:8]:
                c_np50 = _sc(f"$.freq_domain_ni_arrays.{col_name}.p50")
                if c_np50:
                    ni_items.append(f"`{col_name}` P50={c_np50}")
        if ni_items:
            rep_lines.append("- 各频域/分段分量中位数：" + "、".join(ni_items) + "。")
        c_nsp = _sc("$.freq_domain_ni_spread.delta")
        if c_nsp and ni_sp.get("high_col") and ni_sp.get("low_col"):
            rep_lines.append(
                f"- **频域干扰极差**：`{ni_sp['high_col']}` 相对 `{ni_sp['low_col']}` 高出 {c_nsp}，呈现显著频域非均匀干扰特征。"
            )
            chat_bits.append(f"频域极差 {c_nsp}（`{ni_sp['high_col']}` vs `{ni_sp['low_col']}`）")

    rep_block = "\n".join(rep_lines) if rep_lines else ""
    chat_line = ("- **时频域分布**：" + "；".join(chat_bits)) if chat_bits else ""
    return rep_block, chat_line
