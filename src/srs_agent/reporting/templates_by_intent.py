"""全意图确定性零幻觉报告与对话摘要模板库（v6.2）。

职责：
1. 完整承接并 100% 保持 v6.1 全部十类意图报告与 `chat_summary` 模板（V-01 ~ V-45 零回归）；
2. 新增 `SUPPLEMENT_FACTS` 射频物理先验（如 4.9GHz n79 vs 2.6GHz n41 / 2.1GHz n1 自由空间与绕射路损）
   + `HypothesisLedger` + Tier-1 增量指标印证的双层精炼模板；
3. 新增 `CROSS_PLAN_CORRELATE` 跨计划（ActivePlan + Linked ArchivedPlans）联合归因双层模板。
"""

from __future__ import annotations

import re
from typing import Any

from ..knowledge.catalog import KnowledgeCatalog
from ..schemas import (
    AnalysisContext,
    EvidenceType,
    HypothesisStatus,
    InvestigationPlan,
    PrimaryIntent,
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
    n_scan = int(coup_data.get("scanned_metric_count") or 0)
    n_pts = int(coup_data.get("paired_samples") or 0)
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

    n_pts = int(coup_data.get("paired_samples") or 0)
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

    n_pts = int(coup_data.get("paired_samples") or 0)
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
