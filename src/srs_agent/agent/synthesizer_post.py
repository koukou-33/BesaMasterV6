"""报告后处理、图表去重过滤、声明优先级排序与确定性保底表格渲染工具（从 `synthesizer.py` 拆分）。

包含四大无状态纯辅助簇：
1. 文本格式化、路径/内部时间坐标脱敏、标题层级规整、伪单位剥离与反迎合横幅构造；
2. VerifiedClaim 声明提取、优先级排序、Top-K/最小样本/算术 dBm 均值/禁止索引列过滤与边界汇聚；
3. 空占位图表过滤/去重/抑制与突变/周期切换信号提取；
4. 通用确定性保底报告与紧凑对话摘要渲染（`build_universal_deterministic_fallback_report`）。

本模块不反向依赖 `synthesizer.py`；所有公共及私有辅助符号均在 `synthesizer.py` 中显式重导出。
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal, TypeVar

from ..reporting.renderer import render_final_report_markdown
from ..reporting.templates_by_intent import sanitize_chat_summary_text
from ..schemas import (
    ArtifactRef,
    ClaimableMetric,
    ConclusionProposal,
    EvidenceType,
    FinalReport,
    PremiseVerdict,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from ..verifier import (
    _PV_DEFECT_WORST_PREMISE_RE,
    claimable_metric_to_verified_claim,
    clone_or_normalize_verified_claim,
    diagnose_template_against_claims,
    question_has_user_premise,
    validate_premise_verdicts,
)
from .crnti_topology import format_cdt_refutation_contrast, is_cdt_premise_refutation, resolve_anti_sycophancy_banner_tags

_BLOCK_MD_START_RE = re.compile(r"^(?:#{1,6}\s+|[-*+]\s+|>\s+|\d+\.\s+|\|)")

_H2_HEADING_LINE_RE = re.compile(r"(?m)^##\s+(?:[一二三四五六七八九十]+[、.．]\s*)?(.+?)\s*$")

_H1_HEADING_LINE_RE = re.compile(r"(?m)^#\s+(?:[一二三四五六七八九十]+[、.．]\s*)?(.+?)\s*$")

_LOCAL_UNIX_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9_/:])/(?:home|Users|tmp|var|opt|etc|root|mnt|srv|workspace)/[^\s`'\"<>|),;，。；）]+"
)

_LOCAL_WIN_PATH_RE = re.compile(r"(?<![A-Za-z0-9_])[A-Za-z]:\\[^\s`'\"<>|),;，。；）]+")


def _redact_local_paths(text: str) -> str:
    """V-52 路径脱敏：清洗意外泄露的服务器本地绝对路径（保留 `/api/...` 安全路由）。"""
    s = _LOCAL_UNIX_PATH_RE.sub("[local-path]", str(text or ""))
    s = _LOCAL_WIN_PATH_RE.sub("[local-path]", s)
    return s


def _normalize_direct_answer_headings(text: str) -> str:
    """将正文内部误生成的 H1/H2 标题（如 `## 一、背景与诊断范围`）降级为 `### 背景与诊断范围`，避免与外层报告 `## 一、核心结论` 重号。"""
    s = _H2_HEADING_LINE_RE.sub(r"### \1", str(text or ""))
    s = _H1_HEADING_LINE_RE.sub(r"### \1", s)
    return s


def _join_prefix_and_body(unparsed_warn_prefix: str, prefix: str, body: str) -> str:
    """将告警/上下文前缀与正文安全拼接；若正文以块级 Markdown 构造开头（如 `#`/`-`/`*`/`>`/编号列表/表格），强制插入 `\\n\\n` 防止破坏渲染。"""
    clean_body = _normalize_direct_answer_headings((body or "").strip())
    lead = f"{unparsed_warn_prefix}{prefix}".strip()
    if not lead:
        return clean_body
    if not clean_body:
        return lead
    if _BLOCK_MD_START_RE.match(clean_body):
        return f"{lead}\n\n{clean_body}"
    return f"{lead}{clean_body}"


def extract_claims_and_boundaries(
    artifacts: list[ToolArtifact],
) -> tuple[list[VerifiedClaim], dict[tuple[str, str], str], list[str], Any]:
    """从有序产物列表提取 VerifiedClaim 表（优先核心因果/变点/特性/联合产物，透传 Provenance 2.0 元数据）与边界限制。"""
    claims: list[VerifiedClaim] = []
    claim_index: dict[tuple[str, str], str] = {}
    boundaries: list[str] = []
    c_idx = 0

    ordered_arts = sorted(
        artifacts,
        key=lambda a: (
            0
            if a.evidence_type
            in (
                EvidenceType.JOINT_L1_L2_ANALYSIS,
                EvidenceType.METRIC_COUPLING,
                EvidenceType.CHANGEPOINT_SCAN,
                EvidenceType.ACTIVATION_RATIO,
            )
            else 1
        ),
    )
    for a in ordered_arts:
        boundaries.extend(a.limitations)
        for mp, cm in a.claimable_metrics.items():
            if cm.coverage_status in ("partial", "unknown") and cm.is_exact_ratio:
                boundaries.append(
                    f"{a.artifact_id} 覆盖受限 ({cm.coverage_status})，按规范禁报精确比率 {cm.label}"
                )
                continue
            if cm.value is None:
                continue
            c_idx += 1
            cid = f"c{c_idx}"
            claims.append(
                VerifiedClaim(
                    claim_id=cid,
                    claim_text=cm.label or mp,
                    artifact_id=a.artifact_id,
                    metric_path=mp,
                    value=cm.value,
                    unit=cm.unit,
                    evidence_kind="fact",
                    provenance_kind=cm.provenance_kind,
                    sql_or_op_digest=cm.sql_or_op_digest,
                    sample_size=cm.sample_size,
                    status=cm.status,
                    population_scope=getattr(cm, "population_scope", "FULL_MOUNT") or "FULL_MOUNT",
                    scope_source_layer=getattr(cm, "scope_source_layer", "") or "",
                )
            )
            claim_index[(a.artifact_id, mp)] = cid
            if len(claims) >= 900:
                break
        if len(claims) >= 900:
            break

    actual_time_range = None
    for a in artifacts:
        atr_cand = a.summary_dict.get("actual_time_range") or (
            (a.summary_dict.get("changepoint_scan") or {}).get("actual_time_range")
        )
        if atr_cand:
            actual_time_range = atr_cand
            break

    return claims, claim_index, boundaries, actual_time_range


_EXPECTED_DIR_ZH: dict[str, str] = {
    "UP": "上升",
    "DOWN": "下降",
    "HIGHER": "偏高",
    "LOWER": "偏低",
    "EXISTS": "存在",
    "ZERO": "为零",
}

_INTERNAL_TIME_COORD_RE = re.compile(
    r"(?:ts_epoch_ms|ts_rel_sec)\s*[=:：]?\s*[+\-]?\d+(?:\.\d+)?|\b1[6-9]\d{11}\b",
    re.IGNORECASE,
)


def _redact_internal_time_coords(text: str) -> str:
    """清除 next_mining_leads 或提示文本中可能残留的内部对齐坐标（ts_epoch_ms=1792... / ts_rel_sec=...）。"""
    s = str(text or "")
    if not s:
        return s
    s = re.sub(r"以\s*ts_epoch_ms\s*[=:：]?\s*\d{10,15}\s*为界", "以突变时刻为界", s, flags=re.IGNORECASE)
    s = re.sub(r"(?:ts_epoch_ms|ts_rel_sec)\s*[=:：]?\s*[+\-]?\d+(?:\.\d+)?", "对应墙钟时刻", s, flags=re.IGNORECASE)
    s = re.sub(r"\b1[6-9]\d{11}\b", "对应墙钟时刻", s)
    return s


def sanitize_next_mining_leads(
    raw_leads: Any,
    *,
    max_items: int = 4,
) -> list[dict[str, str]]:
    """规范化下一步深挖建议芯片列表：仅保留非空 label 与 question，去重并限长 max_items（默认 4）。"""
    if not isinstance(raw_leads, (list, tuple)):
        return []
    out: list[dict[str, str]] = []
    seen_questions: set[str] = set()
    for item in raw_leads:
        if not isinstance(item, dict):
            continue
        label = _redact_internal_time_coords(_redact_local_paths(str(item.get("label") or "").strip()))
        question = _redact_internal_time_coords(_redact_local_paths(str(item.get("question") or "").strip()))
        if not label or not question:
            continue
        norm_q = re.sub(r"\s+", " ", question).lower()
        if norm_q in seen_questions:
            continue
        seen_questions.add(norm_q)
        out.append({"label": label[:48], "question": question[:240]})
        if len(out) >= max_items:
            break
    return out


def _extract_proposal_fields(
    conclusion_proposal: dict[str, Any] | ConclusionProposal | None,
    state: dict[str, Any] | None = None,
) -> tuple[list[PremiseVerdict | dict[str, Any]], list[dict[str, str]], list[str], str]:
    """统一提取 conclusion_proposal 与 state 中的 premise_verdicts / next_mining_leads / summary_points / conclusion_kind。"""
    prop = conclusion_proposal
    if prop is None and isinstance(state, dict):
        prop = state.get("conclusion_proposal")

    raw_verdicts: list[PremiseVerdict | dict[str, Any]] = []
    raw_leads: list[Any] = []
    summary_points: list[str] = []
    conclusion_kind = "DESCRIPTIVE_OBSERVATION"

    if isinstance(prop, ConclusionProposal):
        raw_verdicts.extend(prop.premise_verdicts)
        raw_leads.extend(prop.next_mining_leads)
        summary_points.extend(str(p).strip() for p in prop.summary_points if str(p).strip())
        conclusion_kind = prop.conclusion_kind.value
    elif isinstance(prop, dict):
        pv_list = prop.get("premise_verdicts")
        if isinstance(pv_list, list):
            raw_verdicts.extend(pv_list)
        nl_list = prop.get("next_mining_leads")
        if isinstance(nl_list, list):
            raw_leads.extend(nl_list)
        sp_list = prop.get("summary_points")
        if isinstance(sp_list, list):
            summary_points.extend(str(p).strip() for p in sp_list if str(p).strip())
        ck_val = prop.get("conclusion_kind")
        if ck_val is not None:
            conclusion_kind = str(getattr(ck_val, "value", ck_val))

    if isinstance(state, dict):
        if not raw_verdicts and isinstance(state.get("premise_verdicts"), list):
            raw_verdicts.extend(state["premise_verdicts"])
        if isinstance(state.get("next_mining_leads"), list):
            raw_leads.extend(state["next_mining_leads"])

    return raw_verdicts, sanitize_next_mining_leads(raw_leads, max_items=4), summary_points, conclusion_kind


def _extract_proposal_causal_draft(
    conclusion_proposal: dict[str, Any] | ConclusionProposal | None,
    state: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """v7.2 OPT-04: 提取 Investigator 在 `propose_conclusion` 中提交的结构化四段因果骨架与直出草稿。"""
    prop = conclusion_proposal
    if prop is None and isinstance(state, dict):
        prop = state.get("conclusion_proposal")

    phenomenon = ""
    causal_chain: list[str] = []
    eliminated: list[str] = []
    companion_boundary = ""
    draft_md = ""
    draft_chat = ""

    if isinstance(prop, ConclusionProposal):
        phenomenon = str(getattr(prop, "phenomenon_and_scope", "") or "").strip()
        causal_chain = [str(s).strip() for s in (getattr(prop, "causal_chain_steps", None) or []) if str(s).strip()]
        eliminated = [str(s).strip() for s in (getattr(prop, "eliminated_hypotheses", None) or []) if str(s).strip()]
        companion_boundary = str(getattr(prop, "companion_leads_and_boundary", "") or "").strip()
        draft_md = str(getattr(prop, "draft_report_markdown", "") or "").strip()
        draft_chat = str(getattr(prop, "draft_chat_summary", "") or "").strip()
    elif isinstance(prop, dict):
        phenomenon = str(prop.get("phenomenon_and_scope") or "").strip()
        raw_chain = prop.get("causal_chain_steps")
        if isinstance(raw_chain, str) and raw_chain.strip():
            causal_chain = [raw_chain.strip()]
        elif isinstance(raw_chain, list):
            causal_chain = [str(s).strip() for s in raw_chain if str(s).strip()]
        raw_elim = prop.get("eliminated_hypotheses")
        if isinstance(raw_elim, str) and raw_elim.strip():
            eliminated = [raw_elim.strip()]
        elif isinstance(raw_elim, list):
            eliminated = [str(s).strip() for s in raw_elim if str(s).strip()]
        companion_boundary = str(prop.get("companion_leads_and_boundary") or "").strip()
        draft_md = str(prop.get("draft_report_markdown") or "").strip()
        draft_chat = str(prop.get("draft_chat_summary") or "").strip()

    has_causal_skeleton = bool(phenomenon or causal_chain or eliminated or companion_boundary)
    has_direct_draft = bool(len(draft_md) >= 10 or has_causal_skeleton)
    return {
        "phenomenon_and_scope": phenomenon,
        "causal_chain_steps": causal_chain,
        "eliminated_hypotheses": eliminated,
        "companion_leads_and_boundary": companion_boundary,
        "draft_report_markdown": draft_md,
        "draft_chat_summary": draft_chat,
        "has_causal_skeleton": has_causal_skeleton,
        "has_direct_draft": has_direct_draft,
    }


def render_structured_causal_proposal_markdown(
    proposal_draft: dict[str, Any],
    *,
    boundaries: Sequence[str] | None = None,
    summary_points: Sequence[str] | None = None,
) -> str:
    """v7.2 OPT-04 确定性 0-LLM 四段式因果诊断报告渲染器：
    将 `propose_conclusion` 的四段因果骨架确定性渲染为标准中文报告（现象范围 / 逐级实证链 / 已定量排除项 / 伴随线索与观测边界）。
    """
    phenomenon = _strip_raw_pseudo_unit(
        _redact_internal_time_coords(_redact_local_paths(str(proposal_draft.get("phenomenon_and_scope") or "").strip()))
    )
    chain_steps = [
        _strip_raw_pseudo_unit(_redact_internal_time_coords(_redact_local_paths(str(s).strip())))
        for s in (proposal_draft.get("causal_chain_steps") or [])
        if str(s).strip()
    ]
    elim_items = [
        _strip_raw_pseudo_unit(_redact_internal_time_coords(_redact_local_paths(str(s).strip())))
        for s in (proposal_draft.get("eliminated_hypotheses") or [])
        if str(s).strip()
    ]
    companion = _strip_raw_pseudo_unit(
        _redact_internal_time_coords(_redact_local_paths(str(proposal_draft.get("companion_leads_and_boundary") or "").strip()))
    )
    clean_sps = [
        _strip_raw_pseudo_unit(_redact_internal_time_coords(_redact_local_paths(str(sp).strip())))
        for sp in (summary_points or [])
        if str(sp).strip()
    ]
    clean_bounds = [
        _strip_raw_pseudo_unit(_redact_internal_time_coords(_redact_local_paths(str(b).strip())))
        for b in (boundaries or [])
        if str(b).strip()
    ]

    blocks: list[str] = []

    # 1. 现象范围
    phenom_lines = ["### 现象范围"]
    if phenomenon:
        phenom_lines.append(f"- {phenomenon}")
    elif clean_sps:
        phenom_lines.append(f"- {clean_sps[0]}")
    else:
        phenom_lines.append("- 已锁定当前查询范围及核心实测指标表现。")
    blocks.append("\n".join(phenom_lines))

    # 2. 逐级实证链
    chain_lines = ["### 逐级实证链"]
    if chain_steps:
        for step in chain_steps:
            chain_lines.append(f"- {step}")
    elif len(clean_sps) > 1:
        for sp in clean_sps[1:5]:
            chain_lines.append(f"- {sp}")
    else:
        chain_lines.append("- 核心实测指标已按当前挂载视图完成逐级核验。")
    blocks.append("\n".join(chain_lines))

    # 3. 已定量排除项
    elim_lines = ["### 已定量排除项"]
    if elim_items:
        for item in elim_items:
            elim_lines.append(f"- {item}")
    else:
        elim_lines.append("- 本轮表内定量核验未发现需额外排除的冲突假设。")
    blocks.append("\n".join(elim_lines))

    # 4. 伴随线索与观测边界
    comp_lines = ["### 伴随线索与观测边界"]
    if companion:
        comp_lines.append(f"- {companion}")
    for b in clean_bounds:
        if not companion or b not in companion:
            comp_lines.append(f"- {b}")
    if len(comp_lines) == 1:
        comp_lines.append("- 结论严格限定于当前已挂载表内实测数据范围。")
    blocks.append("\n".join(comp_lines))

    return _normalize_direct_answer_headings("\n\n".join(blocks))


_DISPLAY_PSEUDO_UNITS_LOWER: frozenset[str] = frozenset(
    {"id", "raw", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "count"}
)

_RAW_PSEUDO_UNIT_RE = re.compile(r"(?<=\d)\s+raw\b", re.IGNORECASE)


def _strip_raw_pseudo_unit(text: str) -> str:
    """Issue 4.2: 剥离数值后方的伪单位 `raw`（如 `Δ=+33 raw` / `1 raw`），严禁误伤 `v_l1_srs_raw` 等标识符。"""
    return _RAW_PSEUDO_UNIT_RE.sub("", str(text or ""))


def _sanitize_derived_deltas(deltas: Sequence[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """剥离 auto_derived_deltas 中的伪单位（如 `raw`）及文本字段里的 `\\d raw` 伪单位。"""
    cleaned: list[dict[str, Any]] = []
    for item in deltas or []:
        if not isinstance(item, dict):
            continue
        nd = dict(item)
        u_raw = str(nd.get("unit") or "").strip()
        if u_raw and u_raw.lower() in _DISPLAY_PSEUDO_UNITS_LOWER:
            nd["unit"] = ""
        for k in ("label", "text", "summary", "group_a", "group_b"):
            if isinstance(nd.get(k), str) and nd[k]:
                nd[k] = _strip_raw_pseudo_unit(nd[k])
        cleaned.append(nd)
    return cleaned


def _format_claim_value_for_display(
    value: Any,
    unit: str = "",
    *,
    force_plus_sign: bool = False,
) -> str:
    if value is None:
        return "NULL（覆盖受限）"
    u = str(unit or "").strip()
    u_low = u.lower()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        fval = float(value)
        if u_low == "ratio":
            pct = round(fval * 100.0, 2) if 0.0 <= abs(fval) <= 1.0 else round(fval, 4)
            sign = "+" if (force_plus_sign and pct > 0) else ""
            return f"{sign}{pct:g}%"
        val_s = f"+{fval:g}" if (force_plus_sign and fval > 0) else f"{fval:g}"
    else:
        val_s = str(value)
    if not u or u_low in _DISPLAY_PSEUDO_UNITS_LOWER:
        return val_s
    sep = "" if u in ("%", "pp", "x") else " "
    return f"{val_s}{sep}{u}"


_BANNER_COL_ZH_MAP: dict[str, str] = {
    "cnt": "命中记录数",
    "count": "记录数",
    "n": "样本量",
    "rows_cnt": "记录数",
    "hit_cnt": "命中样本数",
    "pre_sinr": "前置 SINR",
    "presinr": "前置 SINR",
    "sinr_p50": "SINR 中位数",
    "ni_p50": "底噪 NI 中位数",
    "ni_lin_mean": "底噪 NI 线性均值",
    "rsrp_p50": "RSRP 中位数",
    "rsrp_lin_mean": "RSRP 线性均值",
    "ta_p50": "TA 中位数",
    "ta_delta": "TA 变化量",
    "bler": "BLER 误码率",
    "avg_bler": "平均 BLER",
    "nack_ratio": "NACK 比例",
    "nack_pct": "NACK 占比",
    "avg_rank": "平均调度 Rank",
    "avg_mcs": "平均 MCS",
    "byte_per_rb": "单 RB 谱效",
    "tpt_delta_pct": "吞吐变化率",
    "on_ratio_pct": "生效率",
}


def _format_clean_banner_label(claim: VerifiedClaim | None, fallback_id: str) -> str:
    """将可能混入英文 SQL purpose 的 Claim 标签净化为简洁中文指标名，避免英文长句污染中文横幅。"""
    if claim is None:
        return fallback_id
    raw_lbl = str(claim.claim_text or "").strip()
    mpath = str(claim.metric_path or "").strip()
    col_tok = mpath.rsplit("::", 1)[-1].rsplit(".", 1)[-1].strip() if mpath else ""

    # 若 raw_lbl 含中文且不含过长英文句子，直接保留
    has_cjk = bool(re.search(r"[\u4e00-\u9fff]", raw_lbl))
    ascii_words = re.findall(r"[A-Za-z]{3,}", raw_lbl)
    if has_cjk and len(ascii_words) <= 4 and len(raw_lbl) <= 48:
        return raw_lbl

    # 提取可选分组前缀（如 [101_0] / [Arm B]）
    grp_prefix = ""
    m_grp = re.search(r"(\[[^\]]{1,24}\])", raw_lbl)
    if m_grp:
        grp_prefix = m_grp.group(1) + " "

    if col_tok:
        col_low = col_tok.lower()
        if col_low in _BANNER_COL_ZH_MAP:
            return f"{grp_prefix}{_BANNER_COL_ZH_MAP[col_low]}({col_tok})".strip()
        return f"{grp_prefix}{col_tok}".strip()

    if raw_lbl and len(raw_lbl) <= 36 and not (len(ascii_words) >= 5 and not has_cjk):
        return raw_lbl
    return fallback_id


_BANNER_DISPERSION_RE = re.compile(
    r"(?:std|stddev|iqr|spread|range|var|标准差|四分位距|极差|波动|离散|抖动)",
    re.IGNORECASE,
)

_BANNER_SIGNED_DELTA_RE = re.compile(
    r"(?:delta|diff|change|shift|jump|gain_pct|tpt_delta|变化|差值|净变|增幅|降幅|抬升|衰减)",
    re.IGNORECASE,
)

_BANNER_LOWER_IS_BETTER_RE = re.compile(
    r"(?:ni|bler|nack|delay|err|干扰|底噪|误块|时延|错包)",
    re.IGNORECASE,
)

_BANNER_BASELINE_LEVEL_RE = re.compile(
    r"(?:mean|avg|p50|median|p90|p95|min|max|均值|中位数|分位|样本量|记录数|cnt|count)",
    re.IGNORECASE,
)


def build_anti_sycophancy_banners(
    premise_verdicts: Sequence[PremiseVerdict],
    claim_map: dict[str, VerifiedClaim],
) -> tuple[str, str]:
    """当存在 verdict=='REFUTED' 或 'BOTH_REFUTED' 的 PremiseVerdict 时，生成不可错认的粗体首句纠偏/双证伪横幅。"""
    refuted = [pv for pv in premise_verdicts if pv.verdict in ("REFUTED", "BOTH_REFUTED")]
    if not refuted:
        return "", ""

    has_both = any(pv.verdict == "BOTH_REFUTED" for pv in refuted)
    target_verdicts = [pv for pv in refuted if pv.verdict == "BOTH_REFUTED"] if has_both else refuted

    by_path: dict[str, VerifiedClaim] = {c.metric_path: c for c in claim_map.values() if c.metric_path}
    report_clauses: list[str] = []
    chat_clauses: list[str] = []
    seen_verdict_keys: set[tuple[str, str, str]] = set()

    for pv in target_verdicts:
        claim = claim_map.get(pv.verified_claim_id) or by_path.get(pv.verified_claim_id)
        cid = claim.claim_id if claim is not None else pv.verified_claim_id
        claim_label = _format_clean_banner_label(claim, cid)
        raw_val = claim.value if (claim is not None and claim.value is not None) else pv.actual_numeric_value
        unit = claim.unit if claim is not None else ""
        num_val = float(raw_val) if isinstance(raw_val, (int, float)) and not isinstance(raw_val, bool) else None

        meta_sig = f"{claim.metric_path if claim else ''} {claim.claim_text if claim else ''} {claim_label}"
        is_dispersion = bool(_BANNER_DISPERSION_RE.search(meta_sig))
        is_signed_delta = bool(_BANNER_SIGNED_DELTA_RE.search(meta_sig)) or (
            unit in ("pp", "%") and not is_dispersion and not bool(_BANNER_BASELINE_LEVEL_RE.search(meta_sig))
        )
        is_baseline_level = bool(not is_signed_delta and not is_dispersion and _BANNER_BASELINE_LEVEL_RE.search(meta_sig))
        is_lower_is_better = bool(_BANNER_LOWER_IS_BETTER_RE.search(meta_sig))

        # 仅当核心证据为真实有符号增量/变化率时才前置 "+"，严禁给标准差或单臂绝对均值强加 "+"
        force_plus = bool(
            is_signed_delta and pv.expected_direction in ("DOWN", "LOWER") and num_val is not None and num_val > 0
        )
        val_disp = _format_claim_value_for_display(raw_val, unit, force_plus_sign=force_plus)
        dir_zh = _EXPECTED_DIR_ZH.get(pv.expected_direction, pv.expected_direction)
        premise_txt = _redact_local_paths(pv.premise_text.strip() or pv.premise_id)

        dedup_key = (pv.verdict, premise_txt, cid)
        if dedup_key in seen_verdict_keys:
            continue
        seen_verdict_keys.add(dedup_key)

        if pv.verdict == "BOTH_REFUTED":
            report_clauses.append(
                f"用户提出的二选一假设「{premise_txt}」两项均被表内实测数据排除（BOTH_REFUTED）："
                f"引擎核验核心证据 `{claim_label}`（`{cid}`）实测为 {val_disp}，两项候选假设均与实测物理一致性冲突，严禁勉强择一。"
            )
            chat_clauses.append(
                f"「{premise_txt}」两项均被表内实测排除（BOTH_REFUTED）：`{claim_label}` 实测为 {val_disp}（`{cid}`）。"
            )
            continue

        cdt_contrast = format_cdt_refutation_contrast(pv)
        if cdt_contrast:
            contrast_phrase = cdt_contrast
        elif is_dispersion and num_val is not None and num_val > 0:
            contrast_phrase = "实测波动幅度较大、并不稳定，与预设前提不符"
        elif pv.expected_direction == "EXISTS" and num_val is not None and abs(num_val) <= 1e-9:
            contrast_phrase = "实测未发生（零翻转），并未出现该异常/变更"
        elif is_baseline_level:
            contrast_phrase = "与预设前提不符（请以全口径对比结果为准）"
        elif pv.expected_direction in ("DOWN", "LOWER") and num_val is not None and num_val > 0:
            contrast_phrase = (
                "实测未下降，反而上升" if is_lower_is_better else "实测未下降、并未退化，反而上升"
            )
        elif pv.expected_direction in ("UP", "HIGHER") and num_val is not None and num_val < 0:
            contrast_phrase = "实测未上升，反而下降"
        else:
            contrast_phrase = f"与预设方向（{dir_zh}）相反"

        report_clauses.append(
            f"用户预设前提「{premise_txt}」不成立（REFUTED）：引擎核验指标 `{claim_label}`（`{cid}`）"
            f"实测为 {val_disp}，{contrast_phrase}，该前提不成立。"
        )
        chat_clauses.append(
            f"「{premise_txt}」不成立（REFUTED）：`{claim_label}` 实测为 {val_disp}（`{cid}`），{contrast_phrase}。"
        )

    report_clauses = list(dict.fromkeys(report_clauses))
    chat_clauses = list(dict.fromkeys(chat_clauses))
    chat_clauses = chat_clauses[:1] if has_both else chat_clauses[:2]

    rep_tag, chat_tag = resolve_anti_sycophancy_banner_tags(target_verdicts, has_both=has_both)
    report_banner = f"**{rep_tag}{' '.join(report_clauses)}**"
    chat_banner = sanitize_chat_summary_text(f"**{chat_tag}{' '.join(chat_clauses)}**")
    return report_banner, chat_banner


def _prepend_anti_sycophancy_banner(body: str, banner: str, *, is_chat: bool = False) -> str:
    b = (banner or "").strip()
    t = (body or "").strip()
    if not b:
        return t
    if not t:
        return b
    if "【前提纠偏" in t[:64] or "【双证伪裁决" in t[:64]:
        return t
    if is_chat:
        return sanitize_chat_summary_text(f"{b}\n{t}")
    return f"{b}\n\n{t}"


_METADATA_CLAIM_PATH_RE = re.compile(
    r"(?:^|\.|::)(?:valid_rows|total_rows|audit_row_count|audit_row_cnt|cell_count|"
    r"dataset_count|columns_indexed|matched_count|view_count)$",
    re.IGNORECASE,
)

_METADATA_CLAIM_LABEL_RE = re.compile(
    r"(?:有效行|总行数|小区数|列数|字段数|流控审计行|数据集数)",
    re.IGNORECASE,
)


def _is_workspace_metadata_claim(claim: VerifiedClaim) -> bool:
    """识别 discover_workspace 产生的元信息指标（如有效行数/小区数），避免在保底表中淹没业务指标。"""
    mp = str(claim.metric_path or "")
    lbl = str(claim.claim_text or "")
    if _METADATA_CLAIM_PATH_RE.search(mp):
        return True
    if claim.provenance_kind == "deterministic_tool" and _METADATA_CLAIM_LABEL_RE.search(lbl):
        return True
    return False


_BULK_JOINT_CLAIM_RE = re.compile(r"(?:joint_l1_l2|ambr_mapping)", re.IGNORECASE)


def _prioritize_claims_for_display(claims: Sequence[VerifiedClaim]) -> list[VerifiedClaim]:
    """将业务分析指标排在工作区元数据之前，且让聚焦 stat_tool 探针指标与聚合型 sandbox_sql（sample_size is None 或 >1）
    同列最高优先级（保持时序），严防 N=1 明细行 LIMIT SQL 挤占 anchor_anomaly_window / periodic.* / decompose 等核心断言，
    同时保留定向聚合 sandbox_sql 优先于大体积 joint_l1_l2 批量断言的行为（W3-A4）。"""
    art_counts: dict[str, int] = {}
    pos_by_idx: list[int] = []
    for c in claims:
        aid = str(getattr(c, "artifact_id", "") or "")
        pos = art_counts.get(aid, 0)
        pos_by_idx.append(pos)
        art_counts[aid] = pos + 1

    def _sort_key(item: tuple[int, VerifiedClaim]) -> tuple[int, int, int]:
        idx, c = item
        is_meta = 1 if _is_workspace_metadata_claim(c) else 0
        aid = str(getattr(c, "artifact_id", "") or "")
        mp_low = str(c.metric_path or "").lower()
        dig_low = str(c.sql_or_op_digest or "").lower()
        sig = f"{aid} {mp_low} {dig_low}"
        is_bulk_joint = (
            c.provenance_kind != "sandbox_sql"
            and (bool(_BULK_JOINT_CLAIM_RE.search(sig)) or art_counts.get(aid, 0) > 48)
        )
        # V-72: 降权退化变点窗对比（delta==0.0 的 decompose_window_contrast / l1.stream.*.delta / comut.*.delta），
        # 避免其在账本上限截断前挤占实质性 SQL / 周期探针断言
        is_degen_zero_contrast = (
            c.provenance_kind != "sandbox_sql"
            and isinstance(c.value, (int, float))
            and not isinstance(c.value, bool)
            and abs(float(c.value)) <= 1e-9
            and (
                "decompose_window_contrast" in dig_low
                or "window_contrast" in sig
                or (
                    (".delta" in mp_low or mp_low.endswith("_delta") or "delta" in mp_low)
                    and (
                        "l1.stream." in mp_low
                        or "l1.res." in mp_low
                        or "comut." in mp_low
                        or "window" in mp_low
                        or "contrast" in mp_low
                    )
                )
            )
        )
        ss = getattr(c, "sample_size", None)
        is_n1_sql = (
            c.provenance_kind == "sandbox_sql"
            and isinstance(ss, int)
            and not isinstance(ss, bool)
            and ss == 1
        )
        is_agg_sql = c.provenance_kind == "sandbox_sql" and not is_n1_sql
        if is_degen_zero_contrast:
            prov_rank = 3
        elif (c.provenance_kind == "stat_tool" and not is_bulk_joint) or is_agg_sql:
            prov_rank = 0
        elif is_bulk_joint and pos_by_idx[idx] < 48:
            prov_rank = 1
        elif not is_bulk_joint:
            # N=1 single-row sandbox_sql dumps & remaining non-bulk claims
            prov_rank = 2
        else:
            prov_rank = 3
        return (is_meta, prov_rank, idx)

    return [c for _, c in sorted(enumerate(claims), key=_sort_key)]


def _collect_v70_claims_and_registry(
    *,
    claim_registry: dict[str, ClaimableMetric | dict[str, Any]] | None,
    artifacts: Sequence[ToolArtifact] | None,
    allow_raw_ref_compare: bool = False,
    include_small_sample_boundaries: bool = True,
) -> tuple[list[VerifiedClaim], dict[str, ClaimableMetric], list[str], list[ArtifactRef]]:
    """统一汇聚 artifacts 与 claim_registry 中的 Provenance 2.0 指标、边界提示与产物指针（含图表），按 (artifact_id, metric_path) 隔离严防跨产物覆写。"""
    claims: list[VerifiedClaim] = []
    registry: dict[str, ClaimableMetric] = {}
    boundaries: list[str] = []
    art_refs: list[ArtifactRef] = []
    seen_claim_ids: set[str] = set()
    seen_scoped_paths: set[tuple[str, str]] = set()
    seen_art_ids: set[str] = set()

    # 预先从 artifacts 建立 (artifact_id, metric_path) 与 scoped_path 映射及 ArtifactRef（含图表）
    art_claims: list[VerifiedClaim] = []
    mp_to_art_id: dict[str, str] = {}
    if artifacts:
        art_list = list(artifacts)
        art_claims, _, art_bounds, _ = extract_claims_and_boundaries(art_list)
        boundaries.extend(_redact_local_paths(b) for b in art_bounds)
        for a in art_list:
            if a.artifact_id not in seen_art_ids:
                seen_art_ids.add(a.artifact_id)
                art_refs.append(ArtifactRef.model_validate(a.model_dump()))
            for mp in a.claimable_metrics:
                mp_to_art_id.setdefault(f"{a.artifact_id}::{mp}", a.artifact_id)
                mp_to_art_id.setdefault(mp, a.artifact_id)

    # 优先登记显式 claim_registry（保留调用方规范 claim_id，同时绑定真实 artifact_id）
    if claim_registry:
        for raw_cid, raw_cm in claim_registry.items():
            cid = str(raw_cid).strip()
            if not cid:
                continue
            explicit_aid = str(raw_cm.get("artifact_id") or "").strip() if isinstance(raw_cm, dict) else ""
            cm = (
                raw_cm.model_copy(deep=True)
                if isinstance(raw_cm, ClaimableMetric)
                else ClaimableMetric.model_validate(raw_cm)
            )
            registry[cid] = cm
            if cm.metric_path and cm.metric_path not in registry:
                registry[cm.metric_path] = cm

            is_tainted = str(getattr(cm, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED"
            if is_tainted:
                if not allow_raw_ref_compare:
                    continue
                if "【含硬件哨兵未清洗参考值】" not in (cm.label or ""):
                    cm.label = f"【含硬件哨兵未清洗参考值】{cm.label or cid}"
            if cm.coverage_status in ("partial", "unknown") and cm.is_exact_ratio:
                boundaries.append(
                    f"指标 `{cm.label or cid}` 覆盖状态为 `{cm.coverage_status}`（存在流控截断或结构异常），"
                    "按零偏差规范禁报精确比率。"
                )
                continue
            if cm.value is None:
                continue
            from ..tools.drilldown_and_sql import is_internal_time_align_col

            raw_col_tail = str(cm.metric_path or "").rsplit(".", 1)[-1].rsplit("::", 1)[-1]
            if is_internal_time_align_col(raw_col_tail, cm.value):
                continue
            if cid in seen_claim_ids:
                continue

            raw_mp = str(cm.metric_path or "")
            if "::" in raw_mp:
                pref_aid, inner_mp = raw_mp.split("::", 1)
                resolved_aid = explicit_aid or pref_aid or mp_to_art_id.get(raw_mp, "v70_registry")
                norm_mp = inner_mp
            else:
                resolved_aid = explicit_aid or mp_to_art_id.get(raw_mp, "v70_registry")
                norm_mp = raw_mp

            scoped_key = (resolved_aid, norm_mp)
            if norm_mp and scoped_key in seen_scoped_paths:
                continue
            vc = claimable_metric_to_verified_claim(cid, cm, artifact_id=resolved_aid)
            vc.population_scope = str(getattr(cm, "population_scope", "FULL_MOUNT") or "FULL_MOUNT")
            vc.scope_source_layer = str(getattr(cm, "scope_source_layer", "") or "")
            claims.append(vc)
            seen_claim_ids.add(cid)
            if norm_mp:
                seen_scoped_paths.add(scoped_key)

    # 补充仅存在于 artifacts 中而未在 claim_registry 出现的核验指标（按 artifact_id 严格隔离，物理跳过 SUPERSEDED_TAINTED 与内部时间戳）
    from ..tools.drilldown_and_sql import is_internal_time_align_col

    for vc in art_claims:
        norm_vc = clone_or_normalize_verified_claim(vc)
        norm_vc.population_scope = str(getattr(vc, "population_scope", "FULL_MOUNT") or "FULL_MOUNT")
        norm_vc.scope_source_layer = str(getattr(vc, "scope_source_layer", "") or "")
        if str(getattr(norm_vc, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED":
            if not allow_raw_ref_compare:
                continue
            if "【含硬件哨兵未清洗参考值】" not in (norm_vc.claim_text or ""):
                norm_vc.claim_text = f"【含硬件哨兵未清洗参考值】{norm_vc.claim_text or norm_vc.claim_id}"
        raw_mp = str(norm_vc.metric_path or "")
        inner_mp = raw_mp.split("::", 1)[1] if "::" in raw_mp else raw_mp
        if is_internal_time_align_col(inner_mp.rsplit(".", 1)[-1], norm_vc.value):
            continue
        scoped_key = (norm_vc.artifact_id, inner_mp)
        if inner_mp and scoped_key in seen_scoped_paths:
            continue
        cid = norm_vc.claim_id
        if cid in seen_claim_ids:
            suffix = 1
            while f"{cid}_{suffix}" in seen_claim_ids:
                suffix += 1
            norm_vc.claim_id = f"{cid}_{suffix}"
        claims.append(norm_vc)
        seen_claim_ids.add(norm_vc.claim_id)
        if inner_mp:
            seen_scoped_paths.add(scoped_key)
        cm_equiv = ClaimableMetric(
            metric_path=norm_vc.metric_path,
            value=norm_vc.value,
            unit=norm_vc.unit,
            label=norm_vc.claim_text,
            provenance_kind=norm_vc.provenance_kind,
            sql_or_op_digest=norm_vc.sql_or_op_digest,
            sample_size=norm_vc.sample_size,
            population_scope=norm_vc.population_scope,
            scope_source_layer=norm_vc.scope_source_layer,
        )
        registry.setdefault(norm_vc.claim_id, cm_equiv)
        if norm_vc.metric_path:
            registry.setdefault(f"{norm_vc.artifact_id}::{inner_mp}", cm_equiv)
            registry.setdefault(norm_vc.metric_path, cm_equiv)

    # INV-5 单源聚合且匿名化的小样本风险边界（按 (artifact_id, window/cohort) 合并，绝不泄露实体字面 ID）
    if include_small_sample_boundaries:
        boundaries.extend(_build_aggregated_small_sample_boundaries(claims))

    return claims, registry, list(dict.fromkeys(b for b in boundaries if b.strip())), art_refs


_WINDOW_TAG_RE = re.compile(
    r"(?:W_ref|W_anom|(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?\s*[~\-至到]\s*(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?)",
    re.IGNORECASE,
)


def _build_aggregated_small_sample_boundaries(
    claims: Sequence[VerifiedClaim],
    *,
    excluded_low_sample_groups: Sequence[dict[str, Any]] | None = None,
    max_group_notices: int = 5,
) -> list[str]:
    """V-76 Breakpoint 5: 单源按 (artifact_id, window/cohort) 聚合小样本边界，被排除低样本分组仅输出匿名统计（禁印字面实体 ID）。"""
    out: list[str] = []
    grouped: dict[str, tuple[str, list[int]]] = {}
    for c in claims:
        if isinstance(c.sample_size, int) and not isinstance(c.sample_size, bool) and 0 < c.sample_size < 10:
            aid = str(getattr(c, "artifact_id", "") or "v70_registry").strip()
            m_win = _WINDOW_TAG_RE.search(f"{c.metric_path or ''} {c.claim_text or ''}")
            if m_win:
                w_lbl = re.sub(r"\s+", "", m_win.group(0))
                gkey, disp = f"{aid}|{w_lbl}", f"窗口 `{w_lbl}` 内"
            else:
                gkey = f"{aid}|{str(getattr(c, 'population_scope', 'FULL_MOUNT') or 'FULL_MOUNT').strip()}"
                disp = "当前统计窗/分组内"
            grouped.setdefault(gkey, (disp, []))[1].append(int(c.sample_size))

    items = list(grouped.items())
    for _, (disp, ns) in items[:max_group_notices]:
        min_n, cnt = min(ns), len(ns)
        out.append(
            f"小样本风险提示：{disp}存在 1 项小样本指标（有效样本量 N={min_n} < 10），结论仅供参考，严禁过度归因。"
            if cnt == 1
            else f"小样本风险汇总：{disp}共有 {cnt} 项指标有效样本量 N<10（最小 N={min_n}），已合并提示，相关明细均仅作参考，严禁过度归因。"
        )
    if len(items) > max_group_notices:
        rem = items[max_group_notices:]
        out.append(
            f"小样本风险汇总：另有 {len(rem)} 个分析窗/分组共 {sum(len(ns) for _, (_, ns) in rem)} 项小样本指标"
            f"（最小 N={min(min(ns) for _, (_, ns) in rem)}）已自动折叠汇总，仅作参考。"
        )
    for grp in excluded_low_sample_groups or []:
        ex_cnt = int(grp.get("excluded_count") or 0) if isinstance(grp, dict) else 0
        if ex_cnt <= 0:
            continue
        min_n_val = grp.get("min_n")
        out.append(
            f"低样本/阈值过滤边界：另有 {ex_cnt} 个低样本分组（最小 N={min_n_val}）未纳入阈值统计。"
            if isinstance(min_n_val, int) and not isinstance(min_n_val, bool) and min_n_val > 0
            else f"低样本/阈值过滤边界：另有 {ex_cnt} 个未满足门槛或排名限制的分组未纳入阈值统计。"
        )
    return list(dict.fromkeys(out))


_TArtRef = TypeVar("_TArtRef")

_TRAILING_T0_SUFFIX_RE = re.compile(
    r"(?:\s*(?:（\s*t0\s*=(?:（[^）]*）|[^（）])*）|\(\s*t0\s*=(?:\([^)]*\)|[^()])*\)))+\s*$",
    re.IGNORECASE,
)

_REAL_HMS_RE = re.compile(
    r"(?:^|(?<!\d))(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?(?!\d)"
)

_LITERAL_T0_RE = re.compile(r"[（(]\s*t0\s*=\s*t0\s*[）)]", re.IGNORECASE)


def _art_field(obj: Any, key: str, default: Any = None) -> Any:
    """兼容 ArtifactRef / ToolArtifact / dict 的安全字段读取。"""
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _is_empty_placeholder_chart_ref(ref: ArtifactRef | ToolArtifact | dict[str, Any]) -> bool:
    """识别 0 行/无有效可绘制数据的诊断占位图，避免在同轮存在有效非空图时抢占默认 Tab 1。"""
    if not _art_field(ref, "chart_spec_path", None):
        return False
    rc = _art_field(ref, "row_count", None)
    if isinstance(rc, int) and not isinstance(rc, bool) and rc <= 0:
        return True
    hl = str(_art_field(ref, "brief_highlights", "") or "")
    return ("无有效可绘制数据" in hl) or ("诊断占位图" in hl)


def _load_json_dict_safe(path_str: str | None) -> dict[str, Any]:
    if not path_str:
        return {}
    try:
        p = Path(str(path_str))
        if p.is_file():
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return raw
    except Exception:
        return {}
    return {}


def _extract_echarts_title_and_series_cnt(spec: dict[str, Any]) -> tuple[str, int | None]:
    title = str(spec.get("title") or "").strip()
    series_cnt: int | None = None
    raw_series = spec.get("series")
    if isinstance(raw_series, list) and len(raw_series) > 0:
        series_cnt = len(raw_series)

    eopt = spec.get("echarts_option")
    if not isinstance(eopt, dict):
        cb = spec.get("children_breakdown")
        if isinstance(cb, dict) and isinstance(cb.get("echarts_option"), dict):
            eopt = cb["echarts_option"]
    if isinstance(eopt, dict):
        if not title:
            t_obj = eopt.get("title")
            if isinstance(t_obj, dict):
                title = str(t_obj.get("text") or "").strip()
            elif isinstance(t_obj, list) and t_obj and isinstance(t_obj[0], dict):
                title = str(t_obj[0].get("text") or "").strip()
        if series_cnt is None and isinstance(eopt.get("series"), list):
            series_cnt = len(eopt["series"])
    return title, series_cnt


def _inspect_chart_ref_meta(
    ref: ArtifactRef | ToolArtifact | dict[str, Any],
    art_by_id: dict[str, ToolArtifact | dict[str, Any]] | None = None,
) -> dict[str, Any]:
    aid = str(_art_field(ref, "artifact_id", "") or "")
    art = (art_by_id or {}).get(aid) if aid else None
    sd: dict[str, Any] = {}
    ref_sd = _art_field(ref, "summary_dict", None)
    art_sd = _art_field(art, "summary_dict", None) if art is not None else None
    summary_json_path = _art_field(ref, "summary_json_path", None)
    if isinstance(ref_sd, dict) and ref_sd:
        sd = ref_sd
    elif isinstance(art_sd, dict) and art_sd:
        sd = art_sd
    elif summary_json_path:
        loaded_sum = _load_json_dict_safe(summary_json_path)
        if isinstance(loaded_sum.get("summary_dict"), dict):
            sd = loaded_sum["summary_dict"]
        elif loaded_sum:
            sd = loaded_sum

    spec = _load_json_dict_safe(_art_field(ref, "chart_spec_path", None))
    spec_title, series_cnt = _extract_echarts_title_and_series_cnt(spec)
    title = spec_title or str(sd.get("title") or "").strip()
    title_base = _TRAILING_T0_SUFFIX_RE.sub("", title)
    title_norm = re.sub(r"\s+", " ", title_base).strip().lower()
    sub = str(spec.get("subtitle") or "").strip()
    hl = str(_art_field(ref, "brief_highlights", "") or "").strip()
    op_raw = str(
        sd.get("chart_mode")
        or sd.get("op")
        or (_art_field(art, "op", None) if art is not None else None)
        or _art_field(ref, "op", None)
        or _art_field(ref, "tool_name", "")
        or ""
    ).strip().lower()

    regime = str(sd.get("mutation_regime") or "").strip().upper()
    comb = f"{title} {sub} {hl}"
    mark_lines = spec.get("mark_lines") if isinstance(spec.get("mark_lines"), list) else []
    has_cp_mark = any(
        isinstance(ml, dict) and str(ml.get("kind") or "").lower() == "changepoint"
        for ml in mark_lines
    )
    rd = sd.get("regime_digest") if isinstance(sd.get("regime_digest"), dict) else {}
    has_step_alert = (
        bool(rd.get("step_alerts"))
        or "时序阶跃警示" in comb
        or "时序阶跃警示" in str(rd.get("summary_line") or "")
    )

    is_no_sig_mut = (
        regime == "NO_SIGNIFICANT_MUTATION"
        or "NO_SIGNIFICANT_MUTATION" in comb
        or "全窗平稳，无显著突变" in comb
        or "全窗平稳无显著突变" in comb
        or ("NEGLIGIBLE_DRIFT" in comb and not has_cp_mark and not has_step_alert)
    )
    is_genuine_mut = (not is_no_sig_mut) and (
        regime in ("SINGLE_CHANGEPOINT", "PERIODIC_INTRA_FRAME_MUTATION")
        or "SINGLE_CHANGEPOINT" in comb
        or "PERIODIC_INTRA_FRAME_MUTATION" in comb
        or has_cp_mark
        or has_step_alert
        or ("周期性" in comb and "突变" in comb)
        or ("变点定锚" in comb and "无显著突变" not in comb and "无突变" not in comb)
    )
    quality = (
        1 if _REAL_HMS_RE.search(title) else 0,
        0 if _LITERAL_T0_RE.search(title) else 1,
        1 if _REAL_HMS_RE.search(str(sd.get("changepoint_wall_hms") or "")) else 0,
    )
    return {
        "title_norm": title_norm,
        "series_cnt": series_cnt,
        "op_norm": op_raw,
        "is_no_sig_mut": is_no_sig_mut,
        "is_genuine_mut": is_genuine_mut,
        "quality": quality,
    }


def _filter_empty_placeholder_charts(
    art_refs: Sequence[_TArtRef],
    *,
    artifacts: Sequence[ToolArtifact | dict[str, Any]] | None = None,
) -> list[_TArtRef]:
    """当本轮已产出至少 1 张非空有效图时：
    1. 自动剔除同轮重试留下的 0 行空白占位图；
    2. 当本轮同时存在真实 SINGLE_CHANGEPOINT / PERIODIC_INTRA_FRAME_MUTATION / emit_chart step_alerts 图表与无关平稳探针的
       NO_SIGNIFICANT_MUTATION 图表时，抑制平稳探针图避免抢占默认 Tab 1；
    3. 按 (op, title_norm) 与 chart_spec (title_norm, series_count) 去重同轮重复图表（支持剥离尾部 t0=... 后缀，
       并按 HH:MM:SS > 无后缀 > t0=t0 的质量序原地替换，确保跨工具去重与顺序无关）。
    """
    has_valid_chart = any(
        bool(_art_field(r, "chart_spec_path", None)) and not _is_empty_placeholder_chart_ref(r)
        for r in art_refs
    )
    filtered = (
        [r for r in art_refs if not _is_empty_placeholder_chart_ref(r)]
        if has_valid_chart
        else list(art_refs)
    )

    art_by_id: dict[str, ToolArtifact | dict[str, Any]] = {}
    for a in artifacts or []:
        if isinstance(a, (ToolArtifact, dict)):
            aid = str(_art_field(a, "artifact_id", "") or "")
            if aid:
                art_by_id[aid] = a

    meta_by_idx: dict[int, dict[str, Any]] = {}
    has_genuine_mutation_chart = False
    for idx, r in enumerate(filtered):
        if _art_field(r, "chart_spec_path", None) or _art_field(r, "chart_html_path", None):
            m = _inspect_chart_ref_meta(r, art_by_id)
            meta_by_idx[idx] = m
            if m["is_genuine_mut"]:
                has_genuine_mutation_chart = True

    out: list[_TArtRef] = []
    out_quality: dict[int, tuple[int, int, int]] = {}
    seen_op_title: dict[tuple[str, str], int] = {}
    seen_title_series: dict[tuple[str, int | None], int] = {}
    for idx, r in enumerate(filtered):
        m = meta_by_idx.get(idx)
        if m is None:
            out.append(r)
            continue
        if has_genuine_mutation_chart and m["is_no_sig_mut"]:
            continue
        tn = m["title_norm"]
        opn = m["op_norm"]
        scnt = m["series_cnt"]
        quality: tuple[int, int, int] = m["quality"]
        if tn:
            prev_idx: int | None = None
            if opn and (opn, tn) in seen_op_title:
                prev_idx = seen_op_title[(opn, tn)]
            elif (tn, scnt) in seen_title_series:
                prev_idx = seen_title_series[(tn, scnt)]
            if prev_idx is not None:
                if quality > out_quality[prev_idx]:
                    out[prev_idx] = r
                    out_quality[prev_idx] = quality
                    if opn:
                        seen_op_title[(opn, tn)] = prev_idx
                    seen_title_series[(tn, scnt)] = prev_idx
                continue
            new_idx = len(out)
            out.append(r)
            out_quality[new_idx] = quality
            if opn:
                seen_op_title[(opn, tn)] = new_idx
            seen_title_series[(tn, scnt)] = new_idx
            continue
        out.append(r)
    return out


def _merge_state_artifact_refs(
    art_refs: list[ArtifactRef],
    state: dict[str, Any],
    *,
    artifacts: Sequence[ToolArtifact] | None = None,
) -> list[ArtifactRef]:
    """保留 state['turn_artifacts'] 中的 ArtifactRef（含 emit_chart / render_chart 图表指针），并执行空白占位剔除、平稳图抑制与重复图去重。"""
    out = list(art_refs)
    seen = {r.artifact_id for r in out}
    for raw in state.get("turn_artifacts") or []:
        try:
            ref = raw if isinstance(raw, ArtifactRef) else ArtifactRef.model_validate(raw)
        except Exception:
            continue
        if ref.artifact_id not in seen:
            seen.add(ref.artifact_id)
            out.append(ref)
    return _filter_empty_placeholder_charts(out, artifacts=artifacts)


def _is_significant_mutation_delta(claim: Any) -> bool:
    """按物理单位与指标族应用工程死区，避免将 allocRbNum/taValue/bytes 等量纲的小幅波动误判为真实突变。"""
    val = getattr(claim, "value", None)
    if not isinstance(val, (int, float)) or isinstance(val, bool):
        return False
    aval = abs(float(val))
    mp_low = str(getattr(claim, "metric_path", "") or "").lower()
    lbl_low = str(getattr(claim, "claim_text", "") or getattr(claim, "label", "") or "").lower()
    unit_low = str(getattr(claim, "unit", "") or "").strip().lower()
    sig = f"{mp_low} {lbl_low}"

    # RB / PRB 分配类指标：小幅 +/-1~15 RB 波动属常规调度起伏，工程死区 >= 16 RB
    if unit_low in ("rb", "prb") or re.search(r"(?:allocrbnum|frequserrbnum|alloc_rb|rb_num|rbnum)", sig):
        return aval >= 16.0
    # TA 时间提前量：工程死区 >= 8 Ts/步
    if unit_low == "ts" or re.search(r"(?:tavalue|ta_value|tacmd|\bta\b)", sig):
        return aval >= 8.0
    # 吞吐字节类：工程死区 >= 500 Bytes
    if unit_low in ("bytes", "byte", "b") or re.search(r"(?:tb_total_bytes|tb0tbbytelength|tb_bytes|bytes\b|throughput)", sig):
        return aval >= 500.0
    # 谱效 Byte/RB：工程死区 >= 5.0
    if unit_low in ("byte/rb", "bytes/rb", "b/rb") or "se_byte_per_rb" in sig:
        return aval >= 5.0
    # MCS 阶数：工程死区 >= 3.0
    if re.search(r"(?:schmcs|sumcs|\bmcs\b)", sig):
        return aval >= 3.0
    # 误块率/百分比：ratio 口径 >= 0.05，% / pp 口径 >= 5.0
    if unit_low == "ratio":
        return aval >= 0.05
    if unit_low in ("%", "pp", "百分点", "个百分点") or re.search(r"(?:bler|nack)", sig):
        return aval >= 5.0
    # 空间流 Rank：工程死区 >= 0.5
    if re.search(r"(?:surank|schrank|schedrank|\brank\b)", sig):
        return aval >= 0.5
    # 信道相关性 rho：工程死区 >= 0.1
    if re.search(r"(?:chereliarho|\brho\b)", sig):
        return aval >= 0.1
    # 时延类指标：ms >= 5.0，ns/us >= 20.0
    if unit_low == "ms":
        return aval >= 5.0
    if unit_low in ("ns", "us", "μs") or re.search(r"(?:tmdelay|delay)", sig):
        return aval >= 20.0
    # 射频 dB / dBm 类指标（RSRP/NI/SINR/BFGain 等）及默认死区 >= 1.5
    return aval >= 1.5


def _extract_mutation_regime_signals(
    artifacts: Sequence[ToolArtifact | ArtifactRef] | None,
    claims: Sequence[VerifiedClaim] | None = None,
) -> dict[str, Any]:
    """从 anchor_anomaly_window 产物、emit_chart 时序阶跃警示与周期性断言提取定性信号与主维度事实。"""
    saw_no_sig = False
    saw_genuine = False
    priority_facts: list[str] = []
    seen_facts: set[str] = set()

    def _push_fact(msg: str) -> None:
        m = msg.strip()
        if m and m not in seen_facts:
            seen_facts.add(m)
            priority_facts.append(m)

    for art in artifacts or []:
        sd: dict[str, Any] = {}
        raw_sd = _art_field(art, "summary_dict", None)
        if isinstance(raw_sd, dict) and raw_sd:
            sd = raw_sd
        elif _art_field(art, "summary_json_path", None):
            loaded = _load_json_dict_safe(_art_field(art, "summary_json_path", None))
            if isinstance(loaded.get("summary_dict"), dict):
                sd = loaded["summary_dict"]
            elif loaded:
                sd = loaded
        hl = str(_art_field(art, "brief_highlights", "") or "")
        regime = str(sd.get("mutation_regime") or "").strip().upper()
        pm = sd.get("periodic_mutation") if isinstance(sd.get("periodic_mutation"), dict) else None
        rd = sd.get("regime_digest") if isinstance(sd.get("regime_digest"), dict) else {}
        has_step_alert = (
            bool(rd.get("step_alerts"))
            or "时序阶跃警示" in hl
            or "时序阶跃警示" in str(rd.get("summary_line") or "")
        )

        if regime == "PERIODIC_INTRA_FRAME_MUTATION" or pm is not None or "PERIODIC_INTRA_FRAME_MUTATION" in hl:
            saw_genuine = True
            if isinstance(pm, dict):
                dom_dim = str(pm.get("dominant_dim") or "").strip()
                dom_lbl = str(pm.get("dominant_dim_label") or "").strip()
                co_dims = [str(x).strip() for x in (pm.get("co_splitting_dims") or []) if str(x).strip()]
                pairing = str(pm.get("pairing_level") or "").strip()
                pairing_zh = "时隙内" if pairing == "intra_slot" else ("帧内" if pairing == "intra_frame" else "周期性")
                g_keys = sorted(
                    (str(k) for k in (pm.get("group_stats") or {}).keys()),
                    key=lambda s: (0, int(s)) if s.isdigit() else (1, s),
                )
                if dom_dim:
                    dim_desc = f"{dom_dim}" + (f"（{dom_lbl}）" if dom_lbl and dom_lbl != dom_dim else "")
                    if len(g_keys) == 2:
                        vals_expr = f"{dom_dim}={g_keys[0]} vs {g_keys[1]}"
                    elif g_keys:
                        vals_expr = f"{dom_dim}=" + "、".join(g_keys)
                    else:
                        vals_expr = ""
                    vals_desc = f"（{vals_expr}）" if vals_expr else ""
                    co_desc = f"；伴随共分裂维度 co_splitting_dims={', '.join(co_dims)}" if co_dims else ""
                    _push_fact(
                        f"【周期性突变核心维度必报】检测到周期性{pairing_zh}结构性突变（PERIODIC_INTRA_FRAME_MUTATION）："
                        f"主分裂维度 dominant_dim={dim_desc}{vals_desc}{co_desc}。"
                        f"报告正文与摘要必须显式写出主维度名称 `{dom_dim}` 及其取值对比"
                        f"（例如 `{vals_expr or dom_dim}`），严禁仅提 resourceId 而遗漏符号/时隙维度！"
                    )
        elif regime == "SINGLE_CHANGEPOINT" or "SINGLE_CHANGEPOINT" in hl or has_step_alert:
            saw_genuine = True
        elif (
            regime == "NO_SIGNIFICANT_MUTATION"
            or "NO_SIGNIFICANT_MUTATION" in hl
            or "全窗平稳，无显著突变" in hl
            or "全窗平稳无显著突变" in hl
        ):
            saw_no_sig = True

    # 若存在非退化且超出对应物理单位工程死区的 comut.*/l1.stream.*/l1.res.* 变点差值断言，也视为真实突变
    for c in claims or []:
        mp = str(getattr(c, "metric_path", "") or "")
        mp_low = mp.lower()
        if "periodic." in mp_low:
            saw_genuine = True
        elif (
            ("comut." in mp_low or "l1.stream." in mp_low or "l1.res." in mp_low)
            and (".delta" in mp_low or mp_low.endswith("_delta"))
            and _is_significant_mutation_delta(c)
        ):
            saw_genuine = True

    # Fallback: if periodic.* claims exist without full ToolArtifact.summary_dict, infer dominant_dim from metric_path/label
    if not any("周期性突变核心维度必报" in f for f in priority_facts):
        for c in claims or []:
            mp = str(getattr(c, "metric_path", "") or "")
            if "periodic." in mp.lower():
                saw_genuine = True
                lbl = str(getattr(c, "claim_text", "") or "")
                m_dim = re.search(r"\b(ueSymPos|symIdx|slot_in_frame|resourceId)\b", f"{mp} {lbl}")
                if m_dim:
                    dim_s = m_dim.group(1)
                    _push_fact(
                        f"【周期性突变核心维度必报】检测到周期性帧内/时隙内结构性突变（PERIODIC_INTRA_FRAME_MUTATION），"
                        f"主分裂维度涉及 `{dim_s}`，正文与摘要必须显式说明该维度及其取值对比。"
                    )
                    break

    has_no_sig_final = saw_no_sig and not saw_genuine
    if has_no_sig_final:
        _push_fact(
            "【平稳无突变结论前置】经单变点及周期性帧内/时隙内双模扫描确认：全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变"
            "（NO_SIGNIFICANT_MUTATION），核心指标波动未超出工程死区。请直接明确给出“全窗平稳，未检测到显著突变”结论，严禁编造变点。"
        )
    return {
        "has_no_significant_mutation": has_no_sig_final,
        "has_genuine_mutation": saw_genuine,
        "priority_facts": priority_facts,
    }


def _collect_state_boundaries(state: dict[str, Any]) -> list[str]:
    out: list[str] = []
    gate_out = state.get("gate_outcome") or {}
    if isinstance(gate_out, dict):
        for key in ("missing_descriptions", "rejection_reasons", "warnings", "boundary_notes"):
            vals = gate_out.get(key)
            if isinstance(vals, list):
                for item in vals:
                    s = _redact_local_paths(str(item or "").strip())
                    if s:
                        out.append(s)
    critic_fb = state.get("critic_feedback")
    if isinstance(critic_fb, str) and critic_fb.strip():
        out.append(f"反偏差门禁审慎提示：{_redact_local_paths(critic_fb.strip())}")
    raw_bounds = state.get("boundary_and_gaps")
    if isinstance(raw_bounds, list):
        for item in raw_bounds:
            s = _redact_local_paths(str(item or "").strip())
            if s:
                out.append(s)
    return out


def _extract_active_domain_facts_from_state(state: dict[str, Any]) -> list[Any]:
    wm = state.get("working_memory")
    if isinstance(wm, SessionWorkingMemory):
        return wm.background.active_facts()
    if isinstance(wm, dict):
        bg = wm.get("background") or {}
        if isinstance(bg, dict) and isinstance(bg.get("domain_facts"), list):
            return [
                f
                for f in bg["domain_facts"]
                if isinstance(f, dict) and f.get("status", "ACTIVE") == "ACTIVE"
            ]
    return []


def _escape_md_cell(text: str) -> str:
    return _redact_local_paths(str(text or "")).replace("|", "\\|").replace("\n", " ").strip()


_EN_SQL_PURPOSE_PHRASE_RE = re.compile(
    r"\b(?:check|query|analyze|inspect|count|find|get|list|compute|calculate|compare|detect|fetch|"
    r"verify|measure|evaluate|summary|summarize|overview|distribution|trend|breakdown|records|exist|"
    r"stats|statistics|per|by|for|with|from|where|top|overall|across|between|before|after)\b",
    re.IGNORECASE,
)


def _humanize_claim_label_for_zh_fallback(claim: VerifiedClaim) -> str:
    """将可能携带英文 SQL purpose 或未翻译短英文别名的指标标签净化为 100% 规范中文（V3-NEG-06 / REG-P7-01）。"""
    raw = str(claim.claim_text or "").strip()
    mp = str(claim.metric_path or "").strip()
    col_tail = mp.rsplit(".", 1)[-1] if "." in mp else mp
    if "::" in col_tail:
        col_tail = col_tail.split("::", 1)[-1]

    # 检测是否含连续英文 SQL purpose 短语、TBD 占位词或纯英文列名（如 n_ue / n_slot / bler_pct）
    en_purpose_hits = _EN_SQL_PURPOSE_PHRASE_RE.findall(raw)
    has_zh = bool(re.search(r"[\u4e00-\u9fff]", raw))
    has_tbd = bool(re.search(r"\bTBD\b", raw, re.IGNORECASE))
    looks_like_raw_en_col = (not has_zh) and bool(re.fullmatch(r"(?:\[[^\]]+\]\s*)?[A-Za-z_][A-Za-z0-9_\[\]]*", raw))
    looks_like_english_purpose = (
        has_tbd
        or looks_like_raw_en_col
        or (len(en_purpose_hits) >= 2)
        or (not has_zh and len(re.findall(r"[A-Za-z]{2,}", raw)) >= 2)
        or bool(re.match(r"^\s*(?:SQL|Check|Query|Analyze|Inspect|Count|Find|Compare|Compute|Get|Verify|List|Fetch)\b", raw, re.IGNORECASE))
    )
    if not looks_like_english_purpose and raw:
        return raw

    from ..tools.drilldown_and_sql import format_chinese_sql_claim_label

    # 保留原始中括号分组标签（如 [101_1] / [Arm A]）
    grp_m = re.search(r"(\[[^\]]{1,40}\])", raw)
    grp_lbl = f"{grp_m.group(1)} " if grp_m else ""
    col_use = col_tail or (raw.split()[-1] if raw.split() else claim.claim_id)
    cleaned = format_chinese_sql_claim_label(col_use, grp_lbl=grp_lbl)
    return cleaned or f"核验指标({claim.claim_id})"


def _detect_missing_layer_boundary_note(question: str, mounted_sources: Sequence[str] | None) -> str | None:
    """当用户显式追问未挂载物理层/调度层指标时（如仅挂载 L2 537 却追问 L1 RSRP/NI），生成置顶中文边界说明。"""
    src_set = {str(s).strip().lower() for s in (mounted_sources or []) if str(s).strip()}
    if not src_set:
        return None
    q = str(question or "")
    has_l1 = "l1_srs" in src_set
    has_l2 = "l2_537" in src_set
    if has_l2 and not has_l1:
        if re.search(r"(?:L1|SRS|usrRsrp|RSRP|srsUeNiDb|底噪|NI|preSinr|bfgain|instBfSinrGain|taValue|kFactor|cheReliaRho)", q, re.IGNORECASE):
            return "观测边界：当前仅挂载 L2 537 调度数据，未挂载 L1 SRS 数据，无法直接观测或核实终端上行 RSRP、底噪 NI 等 L1 物理层指标。"
    if has_l1 and not has_l2:
        if re.search(r"(?:L2|537|BLER|HARQ|NACK|tb0SchMcs|allocRbNum|下行吞吐|调度误码|频谱效率)", q, re.IGNORECASE):
            return "观测边界：当前仅挂载 L1 SRS 数据，未挂载 L2 537 调度数据，无法直接观测或核实下行 BLER、HARQ 或吞吐等 L2 调度层指标。"
    return None


def _build_deterministic_compact_chat_summary(
    *,
    claims: Sequence[VerifiedClaim],
    boundaries: Sequence[str],
    chat_banner: str,
    max_bullets: int = 4,
) -> str:
    """构建面向左侧对话栏的紧凑零幻觉纯中文摘要（<= 420 字，无破折号，0 英文 SQL purpose，首句必含 REFUTED 纠偏横幅或缺失源边界）。"""
    lines: list[str] = []
    # 若存在跨层缺源边界（如仅挂载 L2 537 问 L1 RSRP/NI），优先置顶呈现！
    missing_layer_b = next((b for b in boundaries if str(b).startswith("观测边界：")), None)
    if missing_layer_b:
        lines.append(f"- {_redact_local_paths(missing_layer_b)}")
    ordered_claims = _prioritize_claims_for_display(claims)
    if ordered_claims:
        if not chat_banner and not missing_layer_b:
            lines.append("**核心核验指标摘要**：")
        for c in ordered_claims[: (max_bullets - 1 if missing_layer_b else max_bullets)]:
            val_disp = _format_claim_value_for_display(c.value, c.unit)
            n_tag = f"（N={c.sample_size}）" if isinstance(c.sample_size, int) and c.sample_size > 0 else ""
            zh_lbl = _humanize_claim_label_for_zh_fallback(c)
            lines.append(f"- {_escape_md_cell(zh_lbl)}：{val_disp}{n_tag}")
    elif not missing_layer_b:
        lines.append("当前未产生可引用的量化核验指标，详细数据覆盖与边界说明见右侧报告。")

    non_missing_bounds = [b for b in boundaries if b != missing_layer_b]
    if non_missing_bounds and not missing_layer_b:
        first_b = _redact_local_paths(non_missing_bounds[0])[:90]
        lines.append(f"- 边界提示：{first_b}")

    body = sanitize_chat_summary_text("\n".join(lines))
    combined = _prepend_anti_sycophancy_banner(body, chat_banner, is_chat=True)
    if len(combined) > 420 and len(lines) > 2:
        # 保底裁剪条目数，严守 banner / 缺源边界完整不被截断
        trimmed_lines = lines[:2]
        body_trim = sanitize_chat_summary_text("\n".join(trimmed_lines))
        combined = _prepend_anti_sycophancy_banner(body_trim, chat_banner, is_chat=True)
    return sanitize_chat_summary_text(combined)


_QUESTION_TOP_K_RE = re.compile(
    r"(?:前|Top[\-\s]?)\s*(\d{1,2})\s*(?:个|名|位|条|项|大|高|低|异常|跳变|小区|用户|crnti)",
    re.IGNORECASE,
)

_QUESTION_MIN_N_RE = re.compile(
    r"(?:至少|不少于|>=|≥|大于等于)\s*(\d{1,4})\s*(?:次|条|个|轮|样本|调度)",
    re.IGNORECASE,
)

_ROW_INDEX_PATH_RE = re.compile(r"(?:^|\.|::)rows\[(\d+)\](?:\.|$)", re.IGNORECASE)


def _extract_question_top_k(question: str) -> int | None:
    m = _QUESTION_TOP_K_RE.search(str(question or ""))
    if not m:
        return None
    try:
        k = int(m.group(1))
        return k if 1 <= k <= 20 else None
    except ValueError:
        return None


def _extract_question_min_sample_n(question: str) -> int | None:
    m = _QUESTION_MIN_N_RE.search(str(question or ""))
    if not m:
        return None
    try:
        n = int(m.group(1))
        return n if 2 <= n <= 10000 else None
    except ValueError:
        return None


def _filter_claims_by_top_k_question(
    claims: list[VerifiedClaim],
    question: str,
) -> list[VerifiedClaim]:
    """当用户问句显式指定 Top-K / 前 K 个或最小样本门槛时，剔除超限或低于门槛的噪声断言。"""
    out = list(claims)
    min_n = _extract_question_min_sample_n(question)
    if min_n is not None:
        has_qual = any(isinstance(c.sample_size, int) and c.sample_size >= min_n for c in out)
        has_below = any(isinstance(c.sample_size, int) and 0 < c.sample_size < min_n for c in out)
        if has_qual and has_below:
            out = [
                c
                for c in out
                if not (isinstance(c.sample_size, int) and 0 < c.sample_size < min_n)
            ]

    top_k = _extract_question_top_k(question)
    if top_k is None:
        return out
    has_within_k = False
    has_over_k = False
    for c in out:
        m = _ROW_INDEX_PATH_RE.search(str(c.metric_path or ""))
        if m:
            idx = int(m.group(1))
            if idx < top_k:
                has_within_k = True
            else:
                has_over_k = True
    if not (has_within_k and has_over_k):
        return out
    return [
        c
        for c in out
        if not (
            (m := _ROW_INDEX_PATH_RE.search(str(c.metric_path or ""))) is not None
            and int(m.group(1)) >= top_k
        )
    ]


def _has_simpson_reversal_in_context(
    state: dict[str, Any] | None = None,
    artifacts: Sequence[Any] | None = None,
) -> bool:
    """检查 state / artifacts 中是否存在 `simpson_reversal == True` 的混杂分层翻转证据。"""
    for art in artifacts or []:
        sd = (
            art.summary_dict
            if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
            else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
        )
        if sd.get("simpson_reversal") is True:
            return True
    if isinstance(state, dict):
        for ev in state.get("audit_events") or []:
            if isinstance(ev, dict) and ev.get("simpson_reversal") is True:
                return True
        for key in ("turn_artifacts", "artifacts"):
            for art in state.get(key) or []:
                sd = (
                    art.summary_dict
                    if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
                    else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
                )
                if sd.get("simpson_reversal") is True:
                    return True
        ctx = state.get("assembled_context")
        if isinstance(ctx, dict) and ctx.get("simpson_reversal") is True:
            return True
    return False


def _synthesize_simpson_fallback_verdicts(
    question: str,
    claims: Sequence[VerifiedClaim],
) -> list[PremiseVerdict]:
    """当 `simpson_reversal == True` 且 `premise_verdicts` 为空时，基于分层差值 Claim 确定性合成 REFUTED 裁决。"""
    if not question_has_user_premise(question):
        return []
    strat_re = re.compile(r"(?:stratified_diff|stratified_delta|分层.{0,6}(?:差|均值|净变))", re.IGNORECASE)
    cand: VerifiedClaim | None = None
    for c in claims:
        if not isinstance(c.value, (int, float)) or isinstance(c.value, bool):
            continue
        sig = f"{c.metric_path or ''} {c.claim_text or ''}"
        if strat_re.search(sig):
            cand = c
            break
    if cand is None:
        return []
    fval = float(cand.value)
    exp_dir: Literal["UP", "DOWN", "HIGHER", "LOWER", "EXISTS", "ZERO"] = "DOWN" if fval > 0 else "UP"
    return [
        PremiseVerdict(
            premise_id="p_simpson_refutation",
            premise_text=str(question or "整体退化假设").strip()[:80] or "整体退化假设",
            expected_direction=exp_dir,
            verified_claim_id=cand.claim_id,
            actual_numeric_value=fval,
            verdict="REFUTED",
        )
    ]


def build_universal_deterministic_fallback_report(
    *,
    analysis_id: str,
    question: str = "",
    claims: Sequence[VerifiedClaim] | None = None,
    claim_registry: dict[str, ClaimableMetric | dict[str, Any]] | None = None,
    premise_verdicts: Sequence[PremiseVerdict | dict[str, Any]] | None = None,
    boundaries: Sequence[str] | None = None,
    next_mining_leads: Sequence[dict[str, str]] | None = None,
    artifacts: Sequence[ToolArtifact | ArtifactRef] | None = None,
    stop_reason: str = "VERIFIER_FALLBACK_DETERMINISTIC_TABLE",
    output_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"] = "FACT_ONLY_NEED_EXPERT",
    fallback_reason: str | None = None,
    summary_points: Sequence[str] | None = None,
    is_no_significant_mutation: bool | None = None,
) -> FinalReport:
    """v7.0 通用确定性表格保底报告生成器（0% 幻觉 / 100% 引擎真值锚定）：
    1. 若存在任何 REFUTED PremiseVerdict，在 chat_summary 与 direct_answer/rendered_markdown 首句强制置顶粗体反迎合纠偏横幅；
    2. 100% 由 claim_registry / verified_claims 构建 Markdown 核验汇总表（业务指标优先，尊重 Top-K 范围，严防工作区元数据淹没核心结果）；
    3. direct_answer_template 严格使用 {{claim:<id>}} 占位符构建，确保严格模板核验 0 裸数字违例；
    4. 显式披露覆盖率 / partial 比率禁报 / 小样本 N<10 / Critic 门禁边界；
    5. 生成紧凑 chat_summary 与详尽 rendered_markdown（遵循 V-52 路径脱敏与 H3 标题规范，完整保留图表 ArtifactRef）。
    """
    tool_arts = [a for a in (artifacts or []) if isinstance(a, ToolArtifact)]
    extra_refs = [a for a in (artifacts or []) if isinstance(a, ArtifactRef) and not isinstance(a, ToolArtifact)]

    collected_claims, registry, collected_bounds, art_refs = _collect_v70_claims_and_registry(
        claim_registry=claim_registry,
        artifacts=tool_arts,
    )
    seen_cids = {c.claim_id for c in collected_claims}
    final_claims: list[VerifiedClaim] = list(collected_claims)
    for raw_c in claims or []:
        vc = clone_or_normalize_verified_claim(raw_c)
        if vc.claim_id not in seen_cids:
            seen_cids.add(vc.claim_id)
            final_claims.append(vc)
            if vc.claim_id not in registry:
                registry[vc.claim_id] = ClaimableMetric(
                    metric_path=vc.metric_path,
                    value=vc.value,
                    unit=vc.unit,
                    label=vc.claim_text,
                    provenance_kind=vc.provenance_kind,
                    sql_or_op_digest=vc.sql_or_op_digest,
                    sample_size=vc.sample_size,
                )

    final_claims = _prioritize_claims_for_display(final_claims)
    final_claims = _filter_claims_by_top_k_question(final_claims, question)
    display_claims = final_claims[:24]

    seen_aids = {r.artifact_id for r in art_refs}
    for ref in extra_refs:
        if ref.artifact_id not in seen_aids:
            seen_aids.add(ref.artifact_id)
            art_refs.append(ref)

    art_refs = _filter_empty_placeholder_charts(art_refs, artifacts=tool_arts)
    mut_sig_fb = _extract_mutation_regime_signals(artifacts, final_claims)
    no_sig_mut_fb = (
        bool(is_no_significant_mutation)
        if is_no_significant_mutation is not None
        else bool(mut_sig_fb.get("has_no_significant_mutation"))
    )

    all_bounds: list[str] = list(collected_bounds)
    for b in boundaries or []:
        cleaned_b = _redact_local_paths(str(b or "").strip())
        if cleaned_b:
            all_bounds.append(cleaned_b)
    if fallback_reason:
        all_bounds.append(f"合成保底说明：{_redact_local_paths(fallback_reason)}")

    validated_verdicts: list[PremiseVerdict] = []
    fb_raw_verdicts: list[PremiseVerdict | dict[str, Any]] = list(premise_verdicts or [])
    fb_has_defect_premise = bool(question and _PV_DEFECT_WORST_PREMISE_RE.search(question))
    fb_has_simpson_rev = _has_simpson_reversal_in_context(None, tool_arts)
    if not fb_raw_verdicts and fb_has_simpson_rev:
        fb_raw_verdicts = list(_synthesize_simpson_fallback_verdicts(question, final_claims))
    if fb_raw_verdicts or fb_has_defect_premise or fb_has_simpson_rev:
        validated_verdicts, pv_violations = validate_premise_verdicts(
            fb_raw_verdicts,
            registry or final_claims,
            question=None if is_cdt_premise_refutation(fb_raw_verdicts) else (question or None),
        )
        all_bounds.extend(_redact_local_paths(v) for v in pv_violations)

    all_bounds = list(dict.fromkeys(_strip_raw_pseudo_unit(b) for b in all_bounds if b.strip()))
    sanitized_leads = sanitize_next_mining_leads(list(next_mining_leads or []), max_items=4)
    claim_map = {c.claim_id: c for c in final_claims}
    report_banner, chat_banner = build_anti_sycophancy_banners(validated_verdicts, claim_map)

    md_blocks: list[str] = []
    tpl_blocks: list[str] = []

    if report_banner:
        md_blocks.append(report_banner)
        refuted_tpl_parts: list[str] = []
        for pv in validated_verdicts:
            if pv.verdict != "REFUTED":
                continue
            cid = pv.verified_claim_id
            if cid in claim_map:
                refuted_tpl_parts.append(
                    f"用户预设前提不成立（REFUTED）：实测为 {{{{claim:{cid}}}}}，与预设方向相反，实测未按预设方向退化。"
                )
            else:
                refuted_tpl_parts.append("用户预设前提不成立（REFUTED），实测结果与预设方向相反。")
        if refuted_tpl_parts:
            fb_rep_tag, _ = resolve_anti_sycophancy_banner_tags(validated_verdicts, has_both=False)
            tpl_blocks.append(f"**{fb_rep_tag}{' '.join(refuted_tpl_parts)}**")

    if no_sig_mut_fb:
        stable_blk = (
            "### 稳定性扫描结论\n"
            "- **全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变**"
            "（经单变点与帧内/时隙内双模扫描确认，核心指标波动未超出工程死区）。"
        )
        md_blocks.append(stable_blk)
        tpl_blocks.append(stable_blk)

    if display_claims:
        tbl_lines = [
            "### 核验指标汇总表（引擎实测真值）",
            "| Metric | Value | Unit | Provenance | Sample N |",
            "| --- | --- | --- | --- | --- |",
        ]
        tpl_tbl_lines = [
            "### 核验指标汇总表（引擎实测真值）",
            "| Metric | Value | Provenance |",
            "| --- | --- | --- |",
        ]
        for c in display_claims:
            metric_cell = _sanitize_metric_table_label(c)
            raw_u_fb = str(c.unit or "").strip()
            if raw_u_fb.lower() == "ratio" and isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
                fval_fb = float(c.value)
                pct_fb = round(fval_fb * 100.0, 2) if 0.0 <= abs(fval_fb) <= 1.0 else round(fval_fb, 4)
                val_cell = f"{pct_fb:g}"
                clean_u_fb = "%"
            else:
                val_cell = f"{c.value:g}" if isinstance(c.value, float) else str(c.value)
                clean_u_fb = "" if raw_u_fb.lower() in _DISPLAY_PSEUDO_UNITS_LOWER else raw_u_fb
            unit_cell = _escape_md_cell(clean_u_fb or "—")
            prov_cell = f"`{c.provenance_kind}`"
            n_cell = str(c.sample_size) if isinstance(c.sample_size, int) and c.sample_size > 0 else "—"
            tbl_lines.append(f"| {metric_cell} | {val_cell} | {unit_cell} | {prov_cell} | {n_cell} |")

            # 模板侧确保 Metric 列不含未锚定裸数字（若原标签夹带无豁免数字，则降级为安全 claim_id 标识）
            tpl_metric_cell = metric_cell
            chk_lbl = diagnose_template_against_claims(
                tpl_metric_cell,
                final_claims,
                strict_placeholder_only=True,
                question=question,
                target_field="fallback_label",
            )
            if not chk_lbl["is_valid"]:
                tpl_metric_cell = f"核验项 `{c.claim_id}`"
            tpl_tbl_lines.append(f"| {tpl_metric_cell} | {{{{claim:{c.claim_id}}}}} | {prov_cell} |")
        md_blocks.append("\n".join(tbl_lines))
        tpl_blocks.append("\n".join(tpl_tbl_lines))
    else:
        empty_blk = (
            "### 核验指标汇总表\n- 当前查询未产出可引用的量化核验指标（可能命中空集或受覆盖率约束），请查看下方边界说明。"
        )
        md_blocks.append(empty_blk)
        tpl_blocks.append(empty_blk)

    if validated_verdicts:
        pv_lines = ["### 前提核验结果（Premise Verdicts）"]
        for pv in validated_verdicts:
            pv_val = _format_claim_value_for_display(pv.actual_numeric_value)
            pv_lines.append(
                f"- **`{pv.verdict}`**（`{pv.premise_id}`）：{_escape_md_cell(pv.premise_text)}"
                f"（关联核验项 `{pv.verified_claim_id}`，实测值 `{pv_val}`，预期方向 `{pv.expected_direction}`）"
            )
        md_blocks.append("\n".join(pv_lines))

    if all_bounds:
        cov_lines = ["### 数据覆盖与边界说明"]
        for b in all_bounds:
            cov_lines.append(f"- {_redact_local_paths(b)}")
        md_blocks.append("\n".join(cov_lines))

    chart_refs = [r for r in art_refs if r.chart_spec_path or r.chart_html_path]
    if chart_refs:
        ch_lines = ["### 关联交互图表"]
        for cr in chart_refs:
            ch_lines.append(f"- 已生成交互图表产物 `{cr.artifact_id}`（`{cr.evidence_type.value}`），可在图表区查看。")
        md_blocks.append("\n".join(ch_lines))

    direct_answer = _strip_raw_pseudo_unit(
        _normalize_direct_answer_headings(_redact_local_paths("\n\n".join(md_blocks)))
    )
    direct_answer_template = _strip_raw_pseudo_unit(
        _normalize_direct_answer_headings(_redact_local_paths("\n\n".join(tpl_blocks)))
    )
    chat_summary = _strip_raw_pseudo_unit(
        _build_deterministic_compact_chat_summary(
            claims=display_claims,
            boundaries=all_bounds,
            chat_banner=chat_banner,
        )
    )
    if no_sig_mut_fb and "全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变" not in chat_summary:
        stable_cs_line = "- 结论：全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变，核心指标波动未超出工程死区。"
        chat_summary = _trim_verified_chat_summary(f"{stable_cs_line}\n{chat_summary}", max_chars=420)

    suggested_actions = [lead["question"] for lead in sanitized_leads[:3]]
    suggested_actions.append(
        "可在工作台图上框选异常区间发起定向深挖，或点击核验指标查看底层 SQL / 算子溯源。"
    )

    report = FinalReport(
        analysis_id=analysis_id,
        output_mode=output_mode,
        stop_reason=stop_reason,
        direct_answer_template=direct_answer_template,
        direct_answer=direct_answer,
        chat_summary=chat_summary,
        verified_claims=final_claims,
        boundary_and_gaps=all_bounds,
        suggested_expert_actions=suggested_actions,
        next_mining_leads=sanitized_leads,
        premise_verdicts=validated_verdicts,
    )
    report.rendered_markdown = _strip_raw_pseudo_unit(
        _redact_local_paths(render_final_report_markdown(report, art_refs))
    )
    return report


def _trim_verified_chat_summary(text: str, *, max_chars: int = 420) -> str:
    """在句子或列表行边界无损精简已通过核验的 chat_summary 至 <= max_chars，避免触发额外 LLM 微修轮。"""
    s = sanitize_chat_summary_text(text)
    if len(s) <= max_chars:
        return s
    kept_lines: list[str] = []
    cur_len = 0
    for ln in [x.strip() for x in s.splitlines() if x.strip()]:
        add_len = len(ln) + (1 if kept_lines else 0)
        if cur_len + add_len <= max_chars:
            kept_lines.append(ln)
            cur_len += add_len
        else:
            if not kept_lines:
                # 单行过长时在句号/分号处优雅截断
                piece = ln[: max_chars - 1]
                for sep in ("。", "；", "，", ";", ","):
                    idx = piece.rfind(sep)
                    if idx >= max_chars // 2:
                        piece = piece[: idx + 1]
                        break
                kept_lines.append(piece.rstrip("，,") + ("。" if not piece.endswith(("。", "！", "？")) else ""))
            break
    return sanitize_chat_summary_text("\n".join(kept_lines))[:max_chars]


def _derive_natural_chat_summary_from_report(report_text: str, *, max_chars: int = 410) -> str:
    """当主报告已通过 Verifier 3.0 而 chat_summary 缺失或未通过时，从主报告提炼 3~4 条自然中文要点，替代机械指标表。"""
    bullets: list[str] = []
    for raw_ln in str(report_text or "").splitlines():
        ln = raw_ln.strip()
        if not ln or ln.startswith("#") or ln.startswith("|") or re.fullmatch(r"[\s|:\-]+", ln):
            continue
        if ln.startswith(("**【前提纠偏", "**【双证伪裁决")):
            continue
        if ln.startswith(("- ", "* ", "• ")):
            item = ln[2:].strip()
        elif re.match(r"^\d+\.\s+", ln):
            item = re.sub(r"^\d+\.\s+", "", ln).strip()
        else:
            item = ln
        if len(item) < 6:
            continue
        bullets.append(f"- {item}")
        if len(bullets) >= 4:
            break
    if not bullets:
        return ""
    return _trim_verified_chat_summary("\n".join(bullets), max_chars=max_chars)


_DBM_POWER_FIELD_RE = re.compile(
    r"(?:usrRsrp|srsUeNiDb|isRsrp|portFreqRsrp|freqAntNi|rsrp|rssi|niDb|rxPower|txPower|pwrDbm|接收功率|底噪)",
    re.IGNORECASE,
)

_ARITH_DBM_AVG_SQL_RE = re.compile(
    r"\b(?:avg|mean)\s*\(\s*"
    r"(?:(?:case\s+when\b[^()]{1,120}\bthen\s+)|(?:(?:try_cast|cast|coalesce)\s*\(\s*))*"
    r'"?(?:usrRsrp|srsUeNiDb|isRsrp|portFreqRsrp\w*|freqAntNi\w*|rsrp|rssi|niDb|rxPower|txPower|pwrDbm)(?:\[\d+\])?"?',
    re.IGNORECASE,
)

_ARITH_DBM_LABEL_RE = re.compile(
    r"(?:arith(?:metic)?[\-_ ]?(?:mean|avg)|bare[\-_ ]?avg|算术(?:平均|均值)|直接平均)",
    re.IGNORECASE,
)


def _filter_arithmetic_dbm_mean_claims(
    claims: Sequence[VerifiedClaim],
    question: str = "",
) -> tuple[list[VerifiedClaim], list[tuple[str, float]]]:
    """物理量纲净化：仅过滤 dBm 绝对功率的算术平均值（违反线性域功率均值口径），
    绝不盲目隐藏合法的双峰/偏态中位数（P50 / median）。
    """
    _ = question
    med_re = re.compile(r"(?:p50|p90|p95|p99|p10|p25|p75|median|quantile|iqr|中位|分位)", re.IGNORECASE)
    lin_re = re.compile(r"(?:rf_dbm_mean|linear[\-_ ]?mean|lin[\-_ ]?mean|线性(?:功率)?(?:平均|均值))", re.IGNORECASE)
    delta_re = re.compile(r"(?:delta|diff|gain|gap|spread|std|var|iqr|ratio|pct|差值|变化|增益)", re.IGNORECASE)

    filtered: list[VerifiedClaim] = []
    suppressed: list[tuple[str, float]] = []
    for c in claims:
        if not isinstance(c.value, (int, float)) or isinstance(c.value, bool):
            filtered.append(c)
            continue
        name_txt = f"{c.metric_path} {c.claim_text}"
        unit_low = str(c.unit or "").strip().lower()
        digest_txt = str(getattr(c, "sql_or_op_digest", "") or "")
        is_dbm_abs = (unit_low == "dbm" or bool(_DBM_POWER_FIELD_RE.search(name_txt))) and not bool(
            delta_re.search(name_txt)
        )
        # 始终保留中位数/分位数与线性功率均值
        if not is_dbm_abs or med_re.search(name_txt) or lin_re.search(name_txt):
            filtered.append(c)
            continue
        is_explicit_arith = bool(_ARITH_DBM_LABEL_RE.search(name_txt))
        has_bare_avg_sql = bool(_ARITH_DBM_AVG_SQL_RE.search(digest_txt)) and not bool(
            re.search(r"rf_dbm_mean", digest_txt, re.IGNORECASE)
        )
        if is_explicit_arith or has_bare_avg_sql:
            suppressed.append((c.claim_id, float(c.value)))
            continue
        filtered.append(c)

    if not filtered:
        return list(claims), []
    return filtered, suppressed


_LLM_HIDDEN_ENTITY_KEYS_LOWER: frozenset[str] = frozenset(
    {
        "record_id",
        "file_row_id",
        "row_id",
        "tti",
        "uwtticnt1",
        "ts_epoch_ms",
        "ts_rel_sec",
    }
)


def _filter_queried_entities_for_llm(
    queried_entities: dict[str, list[Any]] | None,
    *,
    max_per_bucket: int = 24,
    forbidden_coord_cols: Sequence[str] | None = None,
) -> dict[str, list[Any]]:
    """过滤掉不应暴露给合成 LLM 的内部索引坐标列键名（如 radio_slot / record_id / file_row_id）。"""
    if not isinstance(queried_entities, dict):
        return {}
    forbid_low = {str(c).strip().lower() for c in (forbidden_coord_cols or []) if str(c).strip()}
    has_slot_in_frame = bool(queried_entities.get("slot_in_frame"))
    out: dict[str, list[Any]] = {}
    for k, v in queried_entities.items():
        if not isinstance(v, list) or not v:
            continue
        k_str = str(k).strip()
        k_low = k_str.lower()
        if k_low in _LLM_HIDDEN_ENTITY_KEYS_LOWER or k_low in forbid_low:
            continue
        if k_low == "radio_slot":
            if has_slot_in_frame:
                continue
            # 仅当 radio_slot 实际存放帧内小整数时隙（<=20 个且均 <20）时改名为 slot_in_frame 暴露；
            # 否则（如跨帧连续 radio_slot）直接隐藏，避免内部纯坐标索引列名泄露
            int_vals: list[int] = []
            all_small_slot = True
            for item in v:
                try:
                    iv = int(item)
                except (TypeError, ValueError):
                    all_small_slot = False
                    break
                if not (0 <= iv < 20):
                    all_small_slot = False
                    break
                int_vals.append(iv)
            if all_small_slot and 1 <= len(int_vals) <= 20:
                out["slot_in_frame"] = list(v)[:max_per_bucket]
            continue
        out[k_str] = list(v)[:max_per_bucket]
    return out


_SENTENCE_SPLIT_RE = re.compile(r"(?<=[。！？；;!\?])\s*")
_BULLET_PREFIX_RE = re.compile(r"^(\s*(?:[-*•]|\d+\.)\s+)(.*)$")
_BULLET_SUBJECT_HEAD_RE = re.compile(r"^(.{2,48}?(?:：|:(?![0-9/]))\s*)(.+)$")
_TABLE_TITLE_LINE_RE = re.compile(r"^\*\*[^*]{2,36}(?:表|一览|汇总|明细)\*\*[：:]?$")
_SQL_SCOPE_BRACKET_RE = re.compile(r"\s*\[(?:(?:WHERE|HAVING|LIMIT)\([^]]*\)(?:\s*\|\s*)?)+\]", re.IGNORECASE)
_SQL_SCOPE_INLINE_RE = re.compile(r"\b(?:WHERE|HAVING|LIMIT)\s*\([^)]*\)", re.IGNORECASE)


def _sanitize_metric_table_label(claim: VerifiedClaim) -> str:
    """共享 Metric 列标签净化：转规范中文并剥离 `[WHERE(...)]` / `[HAVING(...)]` / `[LIMIT(...)]` SQL 子句数字。"""
    zh_lbl = _humanize_claim_label_for_zh_fallback(claim)
    cleaned = _SQL_SCOPE_BRACKET_RE.sub("", zh_lbl)
    cleaned = _SQL_SCOPE_INLINE_RE.sub("", cleaned)
    cleaned = re.sub(r"\[\s*\|\s*\]|\[\s*\]", "", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    return _escape_md_cell(cleaned or f"核验指标({claim.claim_id})")


def _build_compact_verified_metrics_appendix(
    claims: Sequence[VerifiedClaim],
    *,
    max_rows: int = 12,
) -> str:
    """构建紧凑的引擎实测核验指标附表（复用 Metric 标签净化，严禁夹带 `[WHERE(...)]`/`[HAVING(...)]` 子句数字）。"""
    active = [
        c
        for c in _prioritize_claims_for_display(list(claims))
        if str(getattr(c, "status", "ACTIVE") or "ACTIVE").upper() != "SUPERSEDED_TAINTED"
    ][:max_rows]
    if not active:
        return ""
    lines = [
        "### 核验指标参考表（引擎实测真值）",
        "| Metric | Value | Unit | Provenance | Sample N |",
        "| --- | --- | --- | --- | --- |",
    ]
    for c in active:
        metric_cell = _sanitize_metric_table_label(c)
        raw_u = str(c.unit or "").strip()
        if raw_u.lower() == "ratio" and isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
            fval = float(c.value)
            pct = round(fval * 100.0, 2) if 0.0 <= abs(fval) <= 1.0 else round(fval, 4)
            val_cell = f"{pct:g}"
            clean_u = "%"
        else:
            val_cell = f"{c.value:g}" if isinstance(c.value, float) else str(c.value)
            clean_u = "" if raw_u.lower() in _DISPLAY_PSEUDO_UNITS_LOWER else raw_u
        unit_cell = _escape_md_cell(clean_u or "—")
        prov_cell = f"`{c.provenance_kind}`"
        n_cell = str(c.sample_size) if isinstance(c.sample_size, int) and c.sample_size > 0 else "—"
        lines.append(f"| {metric_cell} | {val_cell} | {unit_cell} | {prov_cell} | {n_cell} |")
    return "\n".join(lines)


def _sentence_matches_token(sentence: str, token: str) -> bool:
    tok = str(token or "").strip()
    if not tok or tok in ("(empty)", "—") or len(tok) < 2:
        return False
    if re.fullmatch(r"[+\-]?\d+(?:\.\d+)?", tok):
        return bool(re.search(rf"(?<![0-9.]){re.escape(tok)}(?![0-9.])", sentence))
    return tok in sentence


def _strip_empty_markdown_tables(lines: list[str]) -> tuple[list[str], int, int]:
    """扫描连续 Markdown 表格子块（含混排正文内嵌表），剔除仅余表头/分隔线（0 数据行，`len(non_sep) <= 1`）的空表。"""
    out: list[str] = []
    dropped_h, dropped_c, i, n = 0, 0, 0, len(lines)
    while i < n:
        st = lines[i].strip()
        if st.startswith("|") and st.endswith("|"):
            run: list[str] = []
            while i < n and lines[i].strip().startswith("|") and lines[i].strip().endswith("|"):
                run.append(lines[i])
                i += 1
            non_sep = [bl for bl in run if not re.fullmatch(r"[\s|:\-]+", bl.strip())]
            if len(non_sep) <= 1:
                dropped_h += len(non_sep)
                dropped_c += sum(len(bl.strip()) for bl in non_sep)
                while out and not out[-1].strip():
                    out.pop()
                if out and _TABLE_TITLE_LINE_RE.match(out[-1].strip()):
                    out.pop()
                continue
            out.extend(run)
        else:
            out.append(lines[i])
            i += 1
    return out, dropped_h, dropped_c


def apply_surgical_sentence_degradation(
    report_text: str,
    diagnostics: Sequence[dict[str, Any]],
    claims: Sequence[VerifiedClaim],
    *,
    offending_sentences: Sequence[str] | None = None,
    append_metrics_table: bool = True,
) -> tuple[str, dict[str, Any]]:
    """v7.6 单句手术刀降级器：列表项主语头保护 + 收紧反向子串匹配 + 0 行空表与孤立标题清理。"""
    raw = str(report_text or "").strip()
    if not raw:
        return raw, {"applied": False, "removed_sentences": [], "kept_sentences": 0, "reason": "empty_report"}

    working = raw
    has_ts_leak = any(isinstance(d, dict) and str(d.get("error_kind") or "") == "INTERNAL_TIME_COORD_LEAK" for d in (diagnostics or []))
    if has_ts_leak:
        working = _redact_internal_time_coords(working)

    off_sent_set: list[str] = list(dict.fromkeys(ss for s in (offending_sentences or []) if len(ss := str(s or "").strip()) >= 4))
    seen_off_s = set(off_sent_set)
    all_violation_tokens: list[str] = []
    all_diag_tokens: list[str] = []
    off_tokens_by_sent: dict[str, list[str]] = {}
    for d in diagnostics or []:
        if not isinstance(d, dict) or (str(d.get("error_kind") or "") == "INTERNAL_TIME_COORD_LEAK" and has_ts_leak):
            continue
        tok = str(d.get("offending_token") or "").strip()
        os_txt = str(d.get("offending_sentence") or "").strip()
        if tok and tok not in all_violation_tokens:
            all_violation_tokens.append(tok)
        if len(os_txt) >= 4:
            if os_txt not in seen_off_s:
                seen_off_s.add(os_txt)
                off_sent_set.append(os_txt)
            if tok:
                os_nb = re.sub(r"^(?:[-*•]|\d+\.)\s+", "", os_txt).strip()
                if tok not in off_tokens_by_sent.setdefault(os_nb, []):
                    off_tokens_by_sent[os_nb].append(tok)
        if tok and (len(os_txt) < 4 or os_txt not in working) and tok not in all_diag_tokens:
            all_diag_tokens.append(tok)

    def _subject_head_is_offending(head: str) -> bool:
        h_clean = head.strip()
        if not h_clean:
            return False
        if any(_sentence_matches_token(h_clean, tok) for tok in all_violation_tokens):
            return True
        return any(
            len(off_nb := re.sub(r"^(?:[-*•]|\d+\.)\s+", "", off_s).strip()) >= 6 and (off_nb == h_clean or off_nb in h_clean)
            for off_s in off_sent_set
        )

    def _is_offending_sentence(sent: str) -> bool:
        s_clean = sent.strip()
        if not s_clean:
            return False
        s_nb = re.sub(r"^(?:[-*•]|\d+\.)\s+", "", s_clean).strip()
        for off_s in off_sent_set:
            off_nb = re.sub(r"^(?:[-*•]|\d+\.)\s+", "", off_s).strip()
            if off_s == s_clean or off_nb == s_nb or (len(off_nb) >= 6 and off_nb in s_nb):
                return True
            if len(s_nb) >= 4 and len(off_nb) >= 6 and s_nb in off_nb:
                assoc = off_tokens_by_sent.get(off_nb) or all_violation_tokens
                if assoc:
                    if any(_sentence_matches_token(s_nb, t) for t in assoc):
                        return True
                else:
                    m_oh = _BULLET_SUBJECT_HEAD_RE.match(off_nb)
                    if (m_oh and m_oh.group(2).strip() == s_nb) or len(s_nb) >= int(0.75 * len(off_nb)):
                        return True
        return any(_sentence_matches_token(s_nb, tok) for tok in all_diag_tokens)

    sections: list[tuple[str | None, list[str]]] = []
    cur_heading: str | None = None
    cur_body_lines: list[str] = []
    removed_sentences: list[str] = []
    kept_sentences, kept_chars = 0, 0

    for raw_line in working.splitlines():
        line = raw_line.rstrip()
        stripped = line.strip()
        if not stripped:
            if cur_body_lines and cur_body_lines[-1] != "":
                cur_body_lines.append("")
            continue
        if stripped.startswith("#"):
            if cur_heading is not None or cur_body_lines:
                sections.append((cur_heading, cur_body_lines))
            cur_heading, cur_body_lines = stripped, []
            continue
        if stripped.startswith("|") and stripped.endswith("|"):
            if re.fullmatch(r"[\s|:\-]+", stripped):
                cur_body_lines.append(line)
                continue
            if _is_offending_sentence(stripped):
                removed_sentences.append(stripped)
                continue
            cur_body_lines.append(line)
            kept_sentences += 1
            kept_chars += len(stripped)
            continue

        m_bul = _BULLET_PREFIX_RE.match(line)
        prefix = m_bul.group(1) if m_bul else ""
        body = m_bul.group(2).strip() if m_bul else stripped
        eff_prefix, clause_src = prefix, body
        if m_bul and (m_head := _BULLET_SUBJECT_HEAD_RE.match(body)):
            subj_head, trailing = m_head.group(1), m_head.group(2).strip()
            if _subject_head_is_offending(subj_head):
                removed_sentences.append(body)
                continue
            eff_prefix, clause_src = prefix + subj_head, trailing

        kept_parts: list[str] = []
        for p in (x.strip() for x in _SENTENCE_SPLIT_RE.split(clause_src) if x and x.strip()):
            if _is_offending_sentence(p):
                removed_sentences.append(p)
            else:
                kept_parts.append(p)
        if kept_parts:
            cur_body_lines.append(eff_prefix + "".join(kept_parts))
            kept_sentences += len(kept_parts)
            kept_chars += sum(len(kp) for kp in kept_parts)

    if cur_heading is not None or cur_body_lines:
        sections.append((cur_heading, cur_body_lines))

    rebuilt_blocks: list[str] = []
    for heading, b_lines in sections:
        cleaned_lines, drop_h, drop_c = _strip_empty_markdown_tables(b_lines)
        kept_sentences = max(0, kept_sentences - drop_h)
        kept_chars = max(0, kept_chars - drop_c)
        non_empty = [bl for bl in cleaned_lines if bl.strip()]
        if not non_empty:
            continue
        rebuilt_blocks.append("\n".join(([heading] if heading is not None else []) + non_empty))

    if (not removed_sentences and working == raw) or kept_sentences < 1 or kept_chars < 15 or not rebuilt_blocks:
        return report_text, {"applied": False, "removed_sentences": removed_sentences, "kept_sentences": kept_sentences, "reason": "no_substantive_prose_remaining"}

    cleaned_body = "\n\n".join(rebuilt_blocks).strip()
    if append_metrics_table and claims and "### 核验指标参考表" not in cleaned_body:
        appendix = _build_compact_verified_metrics_appendix(claims, max_rows=12)
        if appendix:
            cleaned_body = f"{cleaned_body}\n\n{appendix}"

    cleaned_body = _strip_raw_pseudo_unit(_normalize_direct_answer_headings(_redact_local_paths(cleaned_body)))
    return cleaned_body, {
        "applied": True,
        "removed_sentences": removed_sentences,
        "kept_sentences": kept_sentences,
        "appended_metrics_table": "### 核验指标参考表" in cleaned_body,
    }


_COHORT_ENTITY_DIM_MAP: dict[str, str] = {
    "crnti": "crnti", "cell_key": "cell_key", "logiccellid": "logicCellId", "cellid": "cellId",
    "resourceid": "resourceId", "bwpid": "bwpId", "ambr": "ambr", "symidx": "symIdx",
    "uesympos": "ueSymPos", "slotidx": "slotIdx", "slot_in_frame": "slot_in_frame", "ktcidx": "ktcIdx",
}
_HAVING_MIN_N_RE = re.compile(r"(?:count\s*\([^)]*\)|\b(?:n|cnt|count|rows_cnt|samples?)\b)\s*(>=|>)\s*(\d{1,6})", re.IGNORECASE)
_SAMPLE_N_KEYS_LOW = frozenset({"n", "cnt", "count", "rows_cnt", "sample_n", "sample_size", "sched_cnt", "tti_cnt"})


def _collect_ast_col_refs(node: Any) -> set[str]:
    cols: set[str] = set()
    stack: list[Any] = [node]
    while stack:
        cur = stack.pop()
        if isinstance(cur, list):
            stack.extend(cur)
        elif isinstance(cur, dict):
            if cur.get("type") == "COLUMN_REF" and cur.get("column_names"):
                cols.add(str(cur["column_names"][-1]).strip().lower())
            stack.extend(v for v in cur.values() if isinstance(v, (dict, list)))
    return cols


def _extract_group_dims_from_select_node(qnode: dict[str, Any]) -> tuple[bool, tuple[str, ...]]:
    gexprs = qnode.get("group_expressions") or []
    if not isinstance(gexprs, list) or not gexprs:
        return False, ()
    slist, dims = qnode.get("select_list") or [], []
    for g in gexprs:
        if not isinstance(g, dict):
            continue
        col_low = ""
        if g.get("type") == "COLUMN_REF" and g.get("column_names"):
            col_low = str(g["column_names"][-1]).strip().lower()
        elif g.get("type") == "VALUE_CONSTANT":
            txt = str((g.get("literal") or {}).get("text") or "").strip()
            if txt.isdigit() and 0 <= int(txt) - 1 < len(slist) and isinstance(slist[int(txt) - 1], dict):
                sn = slist[int(txt) - 1]
                col_low = str(sn["column_names"][-1] if sn.get("column_names") else (sn.get("alias") or "")).strip().lower()
        if (canon := _COHORT_ENTITY_DIM_MAP.get(col_low)) and canon not in dims:
            dims.append(canon)
    return True, tuple(dims)


def _inspect_sql_cohort_ast(sql: str, sql_scope: dict[str, Any] | None = None) -> dict[str, Any]:
    """V-76 Breakpoint 5: 基于 DuckDB AST 提取分组实体维度、HAVING/ORDER-LIMIT 严格度及 WHERE 实体直滤特征。"""
    from ..tools.drilldown_and_sql import _extract_limit_from_ast_node, _get_sql_scope_ast_conn, extract_sql_scope_from_ast

    clean_sql = str(sql or "").strip()
    scope = dict(sql_scope) if isinstance(sql_scope, dict) and sql_scope else (extract_sql_scope_from_ast(clean_sql) if clean_sql else {})
    has_having, having_expr = bool(scope.get("has_having")), str(scope.get("having_expr") or "")
    limit_n = scope.get("limit_n") if isinstance(scope.get("limit_n"), int) else None
    is_grouped, group_dims, has_order_by = False, (), False
    where_filtered_dims: set[str] = set()

    if clean_sql:
        try:
            row = _get_sql_scope_ast_conn().execute("SELECT json_serialize_sql(?)", [clean_sql]).fetchone()
            obj = json.loads(row[0]) if (row and row[0]) else None
        except Exception:
            obj = None
        top = (obj.get("statements") or [{}])[0].get("node") if (isinstance(obj, dict) and obj.get("error") is False and obj.get("statements")) else None
        if isinstance(top, dict) and top.get("type") == "SELECT_NODE":
            has_order_by = any(isinstance(m, dict) and m.get("type") == "ORDER_MODIFIER" for m in (top.get("modifiers") or []))
            if (ast_lim := _extract_limit_from_ast_node(top)) is not None:
                limit_n = ast_lim
            has_having = has_having or (top.get("having") is not None)
            top_wcols = _collect_ast_col_refs(top.get("where_clause"))
            where_filtered_dims.update(_COHORT_ENTITY_DIM_MAP[c] for c in top_wcols if c in _COHORT_ENTITY_DIM_MAP)
            is_grouped, group_dims = _extract_group_dims_from_select_node(top)
            if not is_grouped:
                for ce in ((top.get("cte_map") or {}).get("map") or []):
                    qn = (ce.get("value") or {}).get("query_node") if isinstance(ce, dict) else None
                    if isinstance(qn, dict) and qn.get("type") == "SELECT_NODE":
                        cg, cdims = _extract_group_dims_from_select_node(qn)
                        if cg and cdims:
                            is_grouped, group_dims = True, cdims
                            where_filtered_dims.update(_COHORT_ENTITY_DIM_MAP[c] for c in _collect_ast_col_refs(qn.get("where_clause")) if c in _COHORT_ENTITY_DIM_MAP)
                            has_having = has_having or (qn.get("having") is not None)
                            if top.get("where_clause") is not None and not (top_wcols & set(_COHORT_ENTITY_DIM_MAP)):
                                has_having = True
                                having_expr = having_expr or str(scope.get("where_expr") or "")
                            break

    m_hn = _HAVING_MIN_N_RE.search(having_expr)
    having_min_n = (int(m_hn.group(2)) + (1 if m_hn.group(1) == ">" else 0)) if m_hn else None
    return {
        "is_grouped": is_grouped, "group_dims": group_dims, "has_having": has_having,
        "having_min_n": having_min_n, "has_order_by": has_order_by, "limit_n": limit_n,
        "where_filtered_dims": frozenset(where_filtered_dims),
    }


def apply_authoritative_cohort_precedence(
    *,
    claims: list[VerifiedClaim],
    registry: dict[str, ClaimableMetric] | None,
    artifacts: Sequence[ToolArtifact | dict[str, Any]] | None,
    queried_entities: dict[str, list[Any]] | None,
    auto_derived_deltas: list[dict[str, Any]] | None = None,
) -> tuple[list[VerifiedClaim], dict[str, ClaimableMetric], dict[str, list[Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """V-76 Breakpoint 5: 通用 `sql_scope` 权威队列优先级（零单题硬编码 + Anti-Friendly-Fire 单实体下钻保护）。"""
    reg_out = dict(registry or {})
    ent_out = {str(k): list(v) for k, v in (queried_entities or {}).items() if isinstance(v, list)}
    deltas_out = list(auto_derived_deltas or [])
    if not artifacts:
        return list(claims), reg_out, ent_out, deltas_out, []

    sql_arts: list[dict[str, Any]] = []
    for art in artifacts:
        aid = str(_art_field(art, "artifact_id", "") or "").strip()
        sd = _art_field(art, "summary_dict", None) if isinstance(_art_field(art, "summary_dict", None), dict) else {}
        sql_s = str(sd.get("executed_sql") or sd.get("sql") or _art_field(art, "executed_sql", "") or "").strip()
        if not aid or not sql_s:
            continue
        rows = sd.get("sql_rows") if isinstance(sd.get("sql_rows"), list) else (sd.get("rows") if isinstance(sd.get("rows"), list) else _art_field(art, "sample_rows", None))
        rows_list = [r for r in (rows or []) if isinstance(r, dict)]
        ast_info = _inspect_sql_cohort_ast(sql_s, sd.get("sql_scope"))
        if not ast_info["is_grouped"] or not ast_info["group_dims"] or not rows_list:
            continue
        ent_by_dim: dict[str, set[str]] = {}
        row_dim_vals, row_sample_ns = [], []
        for r in rows_list:
            r_map: dict[str, str] = {}
            r_n: int | None = None
            for rk, rv in r.items():
                rk_low = str(rk).strip().lower()
                if rk_low in _COHORT_ENTITY_DIM_MAP and rv is not None and not isinstance(rv, bool):
                    if sv := str(rv).strip():
                        r_map[_COHORT_ENTITY_DIM_MAP[rk_low]] = sv
                        ent_by_dim.setdefault(_COHORT_ENTITY_DIM_MAP[rk_low], set()).add(sv)
                elif rk_low in _SAMPLE_N_KEYS_LOW and isinstance(rv, int) and not isinstance(rv, bool):
                    r_n = rv
            row_dim_vals.append(r_map)
            row_sample_ns.append(r_n)
        sql_arts.append({"aid": aid, "ast": ast_info, "ent_by_dim": ent_by_dim, "row_dim_vals": row_dim_vals, "row_sample_ns": row_sample_ns})

    if len(sql_arts) < 2:
        return list(claims), reg_out, ent_out, deltas_out, []

    superseded_by_aid: dict[str, dict[str, set[str]]] = {}
    excluded_by_dim: dict[str, set[str]] = {}
    excluded_ns_by_dim: dict[str, list[int]] = {}

    for later_idx in range(1, len(sql_arts)):
        later = sql_arts[later_idx]
        l_ast, l_dims = later["ast"], later["ast"]["group_dims"]
        for dim in l_dims:
            # Anti-Friendly-Fire Guard: WHERE targeting `dim` (e.g. WHERE crnti = 60002) is drilldown, NOT cohort ranking!
            if dim in l_ast["where_filtered_dims"] or not (l_ents := later["ent_by_dim"].get(dim)):
                continue
            for earlier in sql_arts[:later_idx]:
                e_ast = earlier["ast"]
                e_ents = earlier["ent_by_dim"].get(dim)
                if e_ast["group_dims"] != l_dims or dim in e_ast["where_filtered_dims"] or not e_ents or not (e_ents & l_ents):
                    continue
                is_stricter = (
                    (l_ast["has_having"] and not e_ast["has_having"])
                    or (l_ast["has_order_by"] and l_ast["limit_n"] is not None and (e_ast["limit_n"] is None or l_ast["limit_n"] < e_ast["limit_n"]))
                    or (l_ast["has_having"] and e_ast["has_having"] and l_ast["having_min_n"] is not None and (e_ast["having_min_n"] is None or l_ast["having_min_n"] > e_ast["having_min_n"]))
                )
                ex_vals = (e_ents - l_ents) if is_stricter else set()
                if not ex_vals:
                    continue
                superseded_by_aid.setdefault(earlier["aid"], {}).setdefault(dim, set()).update(ex_vals)
                excluded_by_dim.setdefault(dim, set()).update(ex_vals)
                excluded_ns_by_dim.setdefault(dim, []).extend(
                    r_n for r_map, r_n in zip(earlier["row_dim_vals"], earlier["row_sample_ns"])
                    if r_map.get(dim) in ex_vals and isinstance(r_n, int) and r_n > 0
                )

    if not superseded_by_aid:
        return list(claims), reg_out, ent_out, deltas_out, []

    art_rows_lookup = {a["aid"]: a["row_dim_vals"] for a in sql_arts}

    def _claim_is_excluded(aid_s: str, mp_s: str, lbl_s: str) -> bool:
        ex_map = superseded_by_aid.get(aid_s)
        if not ex_map:
            return False
        if (m_row := _ROW_INDEX_PATH_RE.search(mp_s)) and 0 <= int(m_row.group(1)) < len(art_rows_lookup.get(aid_s) or []):
            rmap = art_rows_lookup[aid_s][int(m_row.group(1))]
            return any(rmap.get(d) in ex_vs for d, ex_vs in ex_map.items())
        return any(
            re.search(rf"(?:\[{re.escape(ev)}\]|(?:{re.escape(d)}\s*[=:：]?\s*{re.escape(ev)}\b))", lbl_s, re.IGNORECASE)
            for d, ex_vs in ex_map.items() for ev in ex_vs
        )

    kept_claims: list[VerifiedClaim] = []
    removed_cids, removed_mpaths = set(), set()
    for c in claims:
        mp_s = str(getattr(c, "metric_path", "") or "").strip()
        aid_s = str(getattr(c, "artifact_id", "") or "").strip() or (mp_s.split("::", 1)[0].strip() if "::" in mp_s else "")
        if _claim_is_excluded(aid_s, mp_s, str(c.claim_text or "")):
            removed_cids.add(c.claim_id)
            if mp_s:
                removed_mpaths.add(mp_s)
            if isinstance(c.sample_size, int) and c.sample_size > 0:
                for d in superseded_by_aid.get(aid_s, {}):
                    excluded_ns_by_dim.setdefault(d, []).append(c.sample_size)
            continue
        kept_claims.append(c)

    if removed_cids or removed_mpaths:
        reg_out = {
            rk: rv for rk, rv in reg_out.items()
            if rk not in removed_cids and rk not in removed_mpaths
            and str(getattr(rv, "metric_path", "") or "") not in removed_mpaths
            and not _claim_is_excluded(
                str(getattr(rv, "metric_path", "") or "").split("::", 1)[0].strip() if "::" in str(getattr(rv, "metric_path", "") or "") else "",
                str(getattr(rv, "metric_path", "") or ""),
                str(getattr(rv, "label", "") or ""),
            )
        }
    for dim, ex_vs in excluded_by_dim.items():
        if dim in ent_out:
            ent_out[dim] = [v for v in ent_out[dim] if str(v).strip() not in ex_vs]
    all_ex = {ev for ex_vs in excluded_by_dim.values() for ev in ex_vs}
    if all_ex and deltas_out:
        deltas_out = [d_it for d_it in deltas_out if not any(str(d_it.get(fk) or "").strip() in all_ex for fk in ("group_a", "group_b"))]
    ex_meta = [{"dim": d, "excluded_count": len(evs), "min_n": min(excluded_ns_by_dim[d]) if excluded_ns_by_dim.get(d) else None} for d, evs in excluded_by_dim.items()]
    return kept_claims, reg_out, ent_out, deltas_out, ex_meta



