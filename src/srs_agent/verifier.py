"""防幻觉双轨核验器（Verifier 3.0 定向 4 红线 + 归因前提裁决校验）。

v6.2 `{{claim:id}}` 模板核验、上下文绑定 `domain_facts` 豁免与诊断函数已拆分至
`verifier_legacy.py`，并在本模块显式重导出，保持 100% 向后兼容。
"""

from __future__ import annotations

from collections.abc import Sequence
import math
import re
from typing import Any, Literal

from .agent.crnti_topology import detect_user_single_ue_premise, is_cdt_premise_refutation
from .schemas import ClaimableMetric, PremiseVerdict, VerifiedClaim
from .verifier_legacy import (  # noqa: F401
    _CLAIM_ID_PAT,
    _CLAIM_TAG_RE,
    _CN_UNIT_COMPOUND_BLOCKLIST,
    _COMPARE_HIGHER_RE,
    _COMPARE_LOWER_RE,
    _CONTAINS_STAT_METRIC_RE,
    _DECREASE_TRANSITION_RE,
    _DELTA_DECREASE_RE,
    _DELTA_INCREASE_RE,
    _EXEMPT_CONTEXT_PATTERNS,
    _FACT_CELL_HEIGHT_ASSIGN_RE,
    _FACT_COSITE_COMPOUND_RE,
    _FACT_ENTITY_KV_DISPLAY_RE,
    _FACT_PREFIX_COMPOUND_RE,
    _FACT_SUFFIX_COMPOUND_RE,
    _INCREASE_TRANSITION_RE,
    _KNOWN_SENTINEL_CONSTANTS,
    _NUMBER_TOKEN_RE,
    _PURE_NUMERIC_RE,
    _Q_FIELD_THRESH_RE,
    _Q_RB_RANGE_RE,
    _Q_TIER_LITERAL_RE,
    _Q_WINDOW_OR_COUNT_PARAM_RE,
    _RF_BAND_AND_PREFIX_ENTITY_PATTERNS,
    _RF_BAND_UNIT_ALTS,
    _SIGNED_DELTA_PATH_RE,
    _STATISTICAL_CLAIM_UNITS_RE,
    _STAT_METRIC_UNIT_GUARD_RE,
    _STAT_UNIT_BODY,
    _check_directional_polarity,
    _coerce_claims_list,
    _extract_active_domain_fact_strings,
    _extract_sentence_for_span,
    _extract_sentence_span,
    _is_numeric_claim_val,
    _mask_exempt_regions,
    _mask_with_spaces,
    _match_trailing_duplicate_unit,
    _numbers_match,
    _render_claim_placeholders,
    _strip_claim_wrapper,
    build_contextual_domain_fact_patterns,
    build_question_literal_exempt_patterns,
    claimable_metric_to_verified_claim,
    clone_or_normalize_verified_claim,
    diagnose_template_against_claims,
    extract_offending_sentences,
    render_and_verify_direct_answer,
    resolve_simple_jsonpath,
    verify_bare_number_free_template,
    verify_claims_against_artifacts,
    verify_report_template,
)


_PV_USER_PREMISE_RE = re.compile(
    r"(?:下降了|明显下降|大幅下降|显著下降|变差|恶化|劣化|退化|掉了|掉得|吞吐掉|速率掉|"
    r"升高了|明显升高|大幅升高|显著升高|变高了|变高|提升了|明显提升|大幅提升|明显增益|"
    r"明显降低|降低了|翻倍|暴涨|暴跌|骤降|骤升|都是|全是|全部都是|"
    r"严重异常|明显异常|异常偏高|异常偏低|(?:严重)?缺陷|全网最差|最差|明显更差|明显更优|"
    r"(?:是不是|是否|难道)[^，。？！?\n]{0,24}(?:关了|关闭了|改了|修改了|动了|劣化|退化|缺陷|最差|导致|下降|上升|变差|异常|稳定|不变|没变|一直)|"
    r"(?:关了|改了)[^，。？！?\n]{0,10}(?:特性开关|开关|配置)|"
    r"还是|二选一|优于|劣于|"
    r"(?<!对)(?<!相)(?<!占)(?<!同)(?<!环)(?<!配)比[^，。？！?\n]{1,12}(?:高|低|好|差|快|慢|大|小)(?!区|时|样本|组|结|节|幅)|"
    r"\b(?:dropped|decreased|degraded|worse|worsened|increased|higher\s+than|lower\s+than|doubled|defect|worst|regressed)\b)",
    re.IGNORECASE,
)
_PV_SIGNED_DELTA_RE = re.compile(
    r"(?:delta|diff|change|shift|jump|gain_pct|tpt_delta|变化|差值|净变|增幅|降幅|抬升|衰减|差多少)",
    re.IGNORECASE,
)
_PV_NON_DELTA_LEVEL_RE = re.compile(
    r"(?:mean|avg|p50|median|p90|p95|min|max|std|stddev|iqr|spread|abs_step|step_max|均值|中位数|分位|最小值|最大值|标准差|极差|样本量|样本数|记录数)",
    re.IGNORECASE,
)
_PV_DEFECT_WORST_PREMISE_RE = re.compile(
    r"(?:严重缺陷|配置缺陷|配置存在|最差|明显偏低|导致.{0,6}(?:劣化|最差|掉))",
    re.IGNORECASE,
)


def question_has_user_premise(question: str | None) -> bool:
    """判定用户原始提问是否确实包含方向性/状态/缺陷/二选一前提（中性开放提问返回 False）。"""
    q = str(question or "").strip()
    if not q:
        return False
    return bool(_PV_USER_PREMISE_RE.search(q))


def _is_non_delta_level_claim(claim: ClaimableMetric | VerifiedClaim | None) -> bool:
    """识别绝对电平/单臂均值/极值/离散度类指标（其数值正负号不代表增减方向，不可套用差值符号反转规则）。"""
    if claim is None:
        return False
    mp = str(getattr(claim, "metric_path", "") or "")
    lbl = str(getattr(claim, "claim_text", None) or getattr(claim, "label", "") or "")
    unit = str(getattr(claim, "unit", "") or "").strip().lower()
    sig = f"{mp} {lbl}"
    if _PV_SIGNED_DELTA_RE.search(sig):
        return False
    if unit in ("dbm", "byte/rb", "mbps", "ts"):
        return True
    if _PV_NON_DELTA_LEVEL_RE.search(sig):
        return True
    return False


_PV_SMALL_N_LABEL_RE = re.compile(
    r"(?:cnt|count|\bn\b|sample|sample_num|rows|row_num|total|records|num_records|record_num|样本|记录数|条)",
    re.IGNORECASE,
)

_GROUP_TAG_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("bwp", re.compile(r"\bbwp(?:id)?\s*[=:\s#_-]*(\d+)\b", re.IGNORECASE)),
    (
        "cell",
        re.compile(
            r"(?:cell(?:_?key|id)?|logicCellId|l2PhyCellInst|小区|扇区)\s*[=:\s#_-]*((?:\d+_)?\d+)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "cell",
        re.compile(r"(?<![A-Za-z0-9_.+\-])((?:\d+_)?\d{1,6})\s*(?:号?小区|号?扇区)(?![A-Za-z0-9_])", re.IGNORECASE),
    ),
    ("crnti", re.compile(r"(?:(?<![A-Za-z0-9_])(?:crnti|ue)(?![A-Za-z0-9_])|用户)\s*[=:\s#_-]*(\d{3,7})\b", re.IGNORECASE)),
    ("resource", re.compile(r"(?:resource(?:id)?|res_?id|资源)\s*[=:\s#_-]*(\d+)\b", re.IGNORECASE)),
    ("sym", re.compile(r"(?:ueSymPos|sym(?:idx|bol)?|符号)\s*[=:\s#_-]*(\d+)\b", re.IGNORECASE)),
    ("slot", re.compile(r"(?:slot(?:_in_frame|idx|id)?|radio_slot|时隙)\s*[=:\s#_-]*(\d+)\b", re.IGNORECASE)),
    ("ktc", re.compile(r"(?:ktc(?:idx|type)?|combidx|梳齿)\s*[=:\s#_-]*(\d+)\b", re.IGNORECASE)),
    ("rank", re.compile(r"(?:schRank|suRank|rank|流)\s*[=:\s#_-]*(\d+)\b", re.IGNORECASE)),
    ("arm", re.compile(r"(?:role_arm|arm|版本|分组|组)\s*[=:\s#_-]*([A-Za-z])\b", re.IGNORECASE)),
    ("arm", re.compile(r"(?<![A-Za-z0-9_])([A-Za-z])\s*组(?![A-Za-z0-9_])", re.IGNORECASE)),
    ("row", re.compile(r"\brows\[(\d+)\]", re.IGNORECASE)),
)


def _extract_group_entity_tags(text: str) -> set[tuple[str, str]]:
    """提取文本或指标路径中的通用分组实体标签（字段无关：bwp/cell/crnti/resource/sym/slot/ktc/rank/arm/row）。"""
    s = str(text or "")
    if not s:
        return set()
    tags: set[tuple[str, str]] = set()
    for kind, pat in _GROUP_TAG_PATTERNS:
        for m in pat.finditer(s):
            val = m.group(1).strip().lower()
            if val:
                tags.add((kind, val))
                if kind == "cell" and "_" in val:
                    for part in val.split("_"):
                        if part.isdigit() and len(part) >= 2:
                            tags.add(("cell", part))
    return tags


def _claim_sig_parts(claim: Any) -> tuple[str, str, str]:
    if isinstance(claim, dict):
        mp = str(claim.get("metric_path") or "")
        lbl = str(claim.get("claim_text") or claim.get("label") or "")
        unit = str(claim.get("unit") or "")
        return mp, lbl, unit
    mp = str(getattr(claim, "metric_path", "") or "")
    lbl = str(getattr(claim, "claim_text", None) or getattr(claim, "label", "") or "")
    unit = str(getattr(claim, "unit", "") or "")
    return mp, lbl, unit


def _claim_sample_size(claim: Any) -> int | None:
    ss = claim.get("sample_size") if isinstance(claim, dict) else getattr(claim, "sample_size", None)
    if isinstance(ss, int) and not isinstance(ss, bool):
        return int(ss)
    return None


def _claim_numeric_value(claim: Any) -> float | None:
    val = claim.get("value") if isinstance(claim, dict) else getattr(claim, "value", None)
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val)):
        return float(val)
    return None


def _is_count_claim(claim: Any) -> bool:
    mp, lbl, unit = _claim_sig_parts(claim)
    return bool(_PV_SMALL_N_LABEL_RE.search(f"{mp} {lbl} {unit}"))


def _is_small_n_entry(claim: Any) -> bool:
    ss = _claim_sample_size(claim)
    if ss is not None and 0 < ss < 10:
        return True
    val_f = _claim_numeric_value(claim)
    if val_f is not None and 0.0 < val_f < 10.0 and val_f.is_integer() and _is_count_claim(claim):
        return True
    return False


def resolve_target_small_n_claim(
    verified_claim_id: str | None,
    resolved_claim: Any | None,
    by_id: dict[str, Any],
    *,
    premise_text: str = "",
    question: str | None = None,
) -> tuple[str, Any] | None:
    """OPT-03 被指控目标分组精准绑定小样本核验：
    仅当 PremiseVerdict.verified_claim_id 指向的目标分组主 Claim 自身（或同分组/同 SQL 行的显式样本计数伴随 Claim）
    有效样本量 0 < N < 10 时，返回 `(claim_id, claim_obj)`；
    当目标分组具备大样本（如 N=3000）而仅旁支非目标分组存在小样本（如 N=4）时返回 None，严禁篡改主结论。
    """
    if resolved_claim is not None:
        if _is_small_n_entry(resolved_claim):
            return (str(verified_claim_id or "").strip(), resolved_claim)

        mp_t, lbl_t, _ = _claim_sig_parts(resolved_claim)
        target_tags = _extract_group_entity_tags(f"{mp_t} {lbl_t}")
        if not target_tags:
            return None

        target_non_row = {t for t in target_tags if t[0] != "row"}
        target_row = {t for t in target_tags if t[0] == "row"}
        for cid_k, c_obj in by_id.items():
            if c_obj is resolved_claim or not _is_small_n_entry(c_obj):
                continue
            if not _is_count_claim(c_obj):
                continue
            mp_c, lbl_c, _ = _claim_sig_parts(c_obj)
            c_tags = _extract_group_entity_tags(f"{mp_c} {lbl_c}")
            c_non_row = {t for t in c_tags if t[0] != "row"}
            c_row = {t for t in c_tags if t[0] == "row"}
            if target_non_row and c_non_row:
                shared_dims = {k for k, _ in target_non_row} & {k for k, _ in c_non_row}
                if shared_dims and not (target_non_row & c_non_row):
                    continue
            same_entity = bool(target_non_row and (target_non_row & c_non_row))
            same_row = bool(target_row and (target_row & c_row))
            if same_entity or same_row:
                return (cid_k, c_obj)
        return None

    # 未提供或未解析 verified_claim_id 时，仅按问句/前提指控的目标分组标签匹配同组小样本 Claim
    small_entries = [(cid_k, c_obj) for cid_k, c_obj in by_id.items() if _is_small_n_entry(c_obj)]
    if not small_entries:
        return None

    q_tags = _extract_group_entity_tags(f"{premise_text} {question or ''}")
    if q_tags:
        q_non_row = {t for t in q_tags if t[0] != "row"}
        matched_small: list[tuple[str, Any]] = []
        for cid_k, c_obj in small_entries:
            mp_c, lbl_c, _ = _claim_sig_parts(c_obj)
            c_tags = _extract_group_entity_tags(f"{mp_c} {lbl_c}")
            if q_non_row & c_tags:
                matched_small.append((cid_k, c_obj))
        if not matched_small:
            return None
        for cid_k, c_obj in matched_small:
            if _is_count_claim(c_obj):
                return (cid_k, c_obj)
        return matched_small[0]

    # 问句未指名任何具体实体分组时，若注册表已存在大样本非计数主 Claim，不因旁支小样本误锁主结论
    has_large_n_main = any(
        (_claim_sample_size(c_obj) or 0) >= 10
        for c_obj in by_id.values()
        if not _is_count_claim(c_obj)
    )
    if has_large_n_main:
        return None
    for cid_k, c_obj in small_entries:
        if _is_count_claim(c_obj):
            return (cid_k, c_obj)
    return small_entries[0]


def _is_small_sample_claim(claim: ClaimableMetric | VerifiedClaim | None, actual_f: float) -> bool:
    """识别小样本（N < 10）证据，防止小样本 REFUTED 裁决被符号规则误改回 CONFIRMED。"""
    if claim is None:
        return False
    ss = getattr(claim, "sample_size", None)
    if isinstance(ss, int) and not isinstance(ss, bool) and 0 < ss < 10:
        return True
    if 0.0 < actual_f < 10.0 and float(actual_f).is_integer():
        mp = str(getattr(claim, "metric_path", "") or "")
        lbl = str(getattr(claim, "claim_text", None) or getattr(claim, "label", "") or "")
        unit = str(getattr(claim, "unit", "") or "")
        if _PV_SMALL_N_LABEL_RE.search(f"{mp} {lbl} {unit}"):
            return True
    return False


def validate_premise_verdicts(
    premise_verdicts: Sequence[PremiseVerdict | dict[str, Any]],
    claim_registry: dict[str, ClaimableMetric | VerifiedClaim | dict[str, Any]] | Sequence[VerifiedClaim],
    *,
    question: str | None = None,
    boundary_mode: str = "STRICT_OBSERVABLE_ONLY",
    udt_cdt_crosscheck: dict[str, Any] | None = None,
) -> tuple[list[PremiseVerdict], list[str]]:
    """v7.2 结构化用户前提核验（INV-4 / INV-6 / OPT-03 / OPT-16）：
    1. 若传入中性无前提问句（且非 USER_TRIGGERED_HYPOTHESIS_AUDIT / 非 BOTH_REFUTED / 非 CDT 拓扑前提证伪），丢弃 LLM 自编断言，杜绝中性问句误弹反向纠偏横幅；
    2. 校验每条 PremiseVerdict.verified_claim_id 是否真实存在于 claim_registry（兼容 claim_id 与 metric_path 查找）；
    3. 当 actual_numeric_value 为 None 时自动从引擎 Claim 回填，不一致时以引擎实测值为准；
    4. 仅对真实有符号差值列或 ZERO/EXISTS 计数执行 0-LLM 符号强制覆写，严禁对绝对均值/dBm 电平/离散度、小样本 N<10 证伪或 CDT 多用户拓扑证伪强行反判；
    5. OPT-03 目标分组精准绑定小样本保护：仅当 PremiseVerdict.verified_claim_id 所指向的被指控目标分组自身
       （或其同分组/同 SQL 行的显式样本计数伴随 Claim）满足 0 < N < 10 时，才强制锁定 REFUTED；
       大样本目标分组绝不因无关旁支分组存在 N < 10 而被误翻案。
    """
    raw_list = list(premise_verdicts or [])
    has_defect_worst_premise = bool(
        question is not None and _PV_DEFECT_WORST_PREMISE_RE.search(str(question))
    )
    if not raw_list and not has_defect_worst_premise:
        return [], []

    b_mode = str(boundary_mode or "STRICT_OBSERVABLE_ONLY").strip().upper()
    has_both_ref = any(
        (str(getattr(x, "verdict", "") or "").upper() == "BOTH_REFUTED")
        or (isinstance(x, dict) and str(x.get("verdict") or "").upper() == "BOTH_REFUTED")
        for x in raw_list
    )
    has_cdt_ref = is_cdt_premise_refutation(raw_list)
    has_cdt_conflict = (
        isinstance(udt_cdt_crosscheck, dict)
        and str(udt_cdt_crosscheck.get("status") or "").strip().upper() == "PREMISE_CONFLICT_CDT"
    )
    single_ue_info = detect_user_single_ue_premise(str(question or "")) if question is not None else {}
    has_explicit_udt_premise = bool(single_ue_info.get("explicit_udt_claim"))
    has_single_ue_premise = bool(single_ue_info.get("has_single_ue_premise"))
    if (
        question is not None
        and str(question).strip()
        and b_mode != "USER_TRIGGERED_HYPOTHESIS_AUDIT"
        and not has_both_ref
        and not has_cdt_ref
        and not has_cdt_conflict
        and not has_explicit_udt_premise
        and not has_defect_worst_premise
        and not question_has_user_premise(question)
    ):
        return [], []

    by_id: dict[str, ClaimableMetric | VerifiedClaim] = {}
    by_path: dict[str, tuple[str, ClaimableMetric | VerifiedClaim]] = {}

    if isinstance(claim_registry, dict):
        for raw_key, raw_item in claim_registry.items():
            key = str(raw_key).strip()
            if isinstance(raw_item, (ClaimableMetric, VerifiedClaim)):
                obj: ClaimableMetric | VerifiedClaim = raw_item
            elif isinstance(raw_item, dict):
                if "artifact_id" in raw_item and "evidence_kind" in raw_item:
                    obj = VerifiedClaim.model_validate(raw_item)
                else:
                    obj = ClaimableMetric.model_validate(raw_item)
            else:
                continue
            by_id[key] = obj
            mp = str(getattr(obj, "metric_path", "") or "").strip()
            if mp and mp not in by_path:
                by_path[mp] = (key, obj)
    else:
        for raw_vc in claim_registry or []:
            vc = clone_or_normalize_verified_claim(raw_vc)
            by_id[vc.claim_id] = vc
            if vc.metric_path and vc.metric_path not in by_path:
                by_path[vc.metric_path] = (vc.claim_id, vc)

    if not raw_list:
        if has_defect_worst_premise:
            anchor = resolve_target_small_n_claim(
                None,
                None,
                by_id,
                premise_text="",
                question=question,
            )
            if anchor is not None:
                small_n_cid, small_n_obj = anchor
                small_n_val = _claim_numeric_value(small_n_obj)
                synth_pv = PremiseVerdict(
                    premise_id="p_small_n_refutation",
                    premise_text=str(question or "小样本缺陷假设")[:80],
                    expected_direction="EXISTS",
                    verified_claim_id=small_n_cid,
                    actual_numeric_value=small_n_val,
                    verdict="REFUTED",
                )
                return [synth_pv], [
                    f"[p_small_n_refutation] 小样本自动纠偏：premise_verdicts 为空但问句含缺陷/最差预设且目标分组存在小样本（N<10）证据，"
                    f"已自动锚定 {small_n_cid} 并合成 REFUTED 裁决。"
                ]
        return [], []

    validated: list[PremiseVerdict] = []
    violations: list[str] = []
    eps = 1e-6

    for idx, raw_pv in enumerate(raw_list):
        try:
            pv = (
                raw_pv.model_copy(deep=True)
                if isinstance(raw_pv, PremiseVerdict)
                else PremiseVerdict.model_validate(raw_pv)
            )
        except Exception as exc:
            violations.append(f"[premise#{idx}] PremiseVerdict 结构非法: {exc}")
            continue

        clean_cid = _strip_claim_wrapper(pv.verified_claim_id)
        pv.verified_claim_id = clean_cid

        resolved_claim = by_id.get(clean_cid)
        if resolved_claim is None and clean_cid in by_path:
            canonical_key, resolved_claim = by_path[clean_cid]
            pv.verified_claim_id = canonical_key

        if resolved_claim is None:
            if has_defect_worst_premise:
                anchor = resolve_target_small_n_claim(
                    None,
                    None,
                    by_id,
                    premise_text=pv.premise_text,
                    question=question,
                )
                if anchor is not None:
                    anchor_cid, anchor_obj = anchor
                    pv.verified_claim_id = anchor_cid
                    resolved_claim = anchor_obj
                    ac_val = _claim_numeric_value(anchor_obj)
                    if ac_val is not None:
                        pv.actual_numeric_value = ac_val
                    if pv.verdict != "BOTH_REFUTED":
                        pv.verdict = "REFUTED"
                    violations.append(
                        f"[{pv.premise_id}] verified_claim_id={clean_cid!r} 未命中注册表，但目标分组存在小样本（N<10）证据"
                        f"且问句含缺陷/最差预设，已自动锚定至 {anchor_cid} 并强制判定为 {pv.verdict}。"
                    )
            if resolved_claim is None:
                violations.append(
                    f"[{pv.premise_id}] verified_claim_id={clean_cid!r} 不存在于已核验 Claim 注册表中，无法确认前提。"
                )
                pv.verdict = "INCONCLUSIVE"
                validated.append(pv)
                continue

        # OPT-03: 严格针对当前 PremiseVerdict.verified_claim_id 绑定的目标分组做小样本核验
        target_small_n_anchor = resolve_target_small_n_claim(
            pv.verified_claim_id,
            resolved_claim,
            by_id,
            premise_text=pv.premise_text,
            question=question,
        )
        pv_small_n_defect_guard = bool(has_defect_worst_premise and target_small_n_anchor is not None)

        claim_val = getattr(resolved_claim, "value", None)
        claim_unit = str(getattr(resolved_claim, "unit", "") or "")
        is_small_n = False

        if isinstance(claim_val, (int, float)) and not isinstance(claim_val, bool) and math.isfinite(float(claim_val)):
            actual_f = float(claim_val)
            if pv.actual_numeric_value is None:
                pv.actual_numeric_value = actual_f
            else:
                claimed_f = float(pv.actual_numeric_value)
                if not _numbers_match(
                    claimed_f,
                    actual_f,
                    is_pct_token=(claim_unit == "%"),
                    actual_unit=claim_unit,
                ):
                    violations.append(
                        f"[{pv.premise_id}] actual_numeric_value={claimed_f:g} 与引擎 Claim "
                        f"{pv.verified_claim_id} 实测值 {actual_f:g} 不一致，已强制以引擎实测值为准。"
                    )
                    pv.actual_numeric_value = actual_f

            exp = pv.expected_direction
            if pv.verdict == "BOTH_REFUTED":
                # Wave 3: 物理一致性双证伪裁决（BOTH_REFUTED）已锚定核验 Claim，严禁覆写降级为单向 REFUTED
                validated.append(pv)
                continue

            is_cdt_ref_pv = bool(
                pv.verdict == "REFUTED"
                and (
                    is_cdt_premise_refutation([pv])
                    or (has_cdt_conflict and (has_single_ue_premise or has_explicit_udt_premise))
                )
            )
            if is_cdt_ref_pv:
                # OPT-16: CDT 多用户并发前提证伪（REFUTED）锚定于并发/多 CRNTI 拓扑实测，严禁被标量 EXISTS 等规则反判为 CONFIRMED
                validated.append(pv)
                continue

            is_non_delta = _is_non_delta_level_claim(resolved_claim)
            is_small_n = _is_small_sample_claim(resolved_claim, actual_f)
            protect_small_n_refuted = is_small_n or pv_small_n_defect_guard

            if exp in ("DOWN", "LOWER"):
                if not is_non_delta:
                    if actual_f > eps:
                        if pv.verdict != "REFUTED":
                            violations.append(
                                f"[{pv.premise_id}] 方向极性冲突：前提预期 {exp}，但 {pv.verified_claim_id} "
                                f"实测值={actual_f:g} 为正值，已强制判定为 REFUTED。"
                            )
                            pv.verdict = "REFUTED"
                    elif actual_f < -eps:
                        if pv.verdict == "REFUTED" and not protect_small_n_refuted:
                            violations.append(
                                f"[{pv.premise_id}] 方向极性冲突：前提预期 {exp} 且 {pv.verified_claim_id} "
                                f"实测值={actual_f:g} 为负值，不应标为 REFUTED，已更正为 CONFIRMED。"
                            )
                            pv.verdict = "CONFIRMED"
                    elif pv.verdict == "CONFIRMED":
                        violations.append(
                            f"[{pv.premise_id}] 前提预期 {exp} 但 {pv.verified_claim_id} 实测变化为零，判定降级为 INCONCLUSIVE。"
                        )
                        pv.verdict = "INCONCLUSIVE"
            elif exp in ("UP", "HIGHER"):
                if not is_non_delta:
                    if actual_f < -eps:
                        if pv.verdict != "REFUTED":
                            violations.append(
                                f"[{pv.premise_id}] 方向极性冲突：前提预期 {exp}，但 {pv.verified_claim_id} "
                                f"实测值={actual_f:g} 为负值，已强制判定为 REFUTED。"
                            )
                            pv.verdict = "REFUTED"
                    elif actual_f > eps:
                        if pv.verdict == "REFUTED" and not protect_small_n_refuted:
                            violations.append(
                                f"[{pv.premise_id}] 方向极性冲突：前提预期 {exp} 且 {pv.verified_claim_id} "
                                f"实测值={actual_f:g} 为正值，不应标为 REFUTED，已更正为 CONFIRMED。"
                            )
                            pv.verdict = "CONFIRMED"
                    elif pv.verdict == "CONFIRMED":
                        violations.append(
                            f"[{pv.premise_id}] 前提预期 {exp} 但 {pv.verified_claim_id} 实测变化为零，判定降级为 INCONCLUSIVE。"
                        )
                        pv.verdict = "INCONCLUSIVE"
            elif exp == "EXISTS":
                if actual_f <= eps:
                    if pv.verdict != "REFUTED":
                        violations.append(
                            f"[{pv.premise_id}] 存在性冲突：前提预期 EXISTS，但 {pv.verified_claim_id} "
                            f"实测值={actual_f:g} 非正值，已强制判定为 REFUTED。"
                        )
                        pv.verdict = "REFUTED"
                elif pv.verdict == "REFUTED" and not protect_small_n_refuted:
                    violations.append(
                        f"[{pv.premise_id}] 存在性冲突：前提预期 EXISTS 且 {pv.verified_claim_id} "
                        f"实测值={actual_f:g} 为正值，不应标为 REFUTED，已更正为 CONFIRMED。"
                    )
                    pv.verdict = "CONFIRMED"
            elif exp == "ZERO":
                if abs(actual_f) > eps:
                    if pv.verdict != "REFUTED":
                        violations.append(
                            f"[{pv.premise_id}] 零值前提冲突：前提预期 ZERO，但 {pv.verified_claim_id} "
                            f"实测值={actual_f:g} 非零值，已强制判定为 REFUTED。"
                        )
                        pv.verdict = "REFUTED"
                elif pv.verdict == "REFUTED" and not protect_small_n_refuted:
                    violations.append(
                        f"[{pv.premise_id}] 零值前提冲突：前提预期 ZERO 且 {pv.verified_claim_id} "
                        f"实测值为零，不应标为 REFUTED，已更正为 CONFIRMED。"
                    )
                    pv.verdict = "CONFIRMED"
        elif claim_val is None:
            if not pv_small_n_defect_guard:
                violations.append(
                    f"[{pv.premise_id}] Claim {pv.verified_claim_id} 实测值为 NULL（覆盖受限或空集），判定降级为 INCONCLUSIVE。"
                )
                pv.verdict = "INCONCLUSIVE"
            elif pv.verdict != "BOTH_REFUTED":
                if target_small_n_anchor is not None:
                    anchor_cid, anchor_obj = target_small_n_anchor
                    pv.verified_claim_id = anchor_cid
                    ac_val = _claim_numeric_value(anchor_obj)
                    if ac_val is not None:
                        pv.actual_numeric_value = ac_val
                if pv.verdict != "REFUTED":
                    violations.append(
                        f"[{pv.premise_id}] 小样本防误判纠偏：原引用 Claim 实测值为 NULL，但目标分组存在小样本（N<10）证据"
                        f"且问句含缺陷/最差预设，已锚定 {pv.verified_claim_id} 并强制修正为 REFUTED。"
                    )
                    pv.verdict = "REFUTED"

        if pv_small_n_defect_guard and pv.verdict in ("CONFIRMED", "INCONCLUSIVE"):
            prev_verdict = pv.verdict
            if not is_small_n and target_small_n_anchor is not None:
                anchor_cid, anchor_obj = target_small_n_anchor
                pv.verified_claim_id = anchor_cid
                ac_val = _claim_numeric_value(anchor_obj)
                if ac_val is not None:
                    pv.actual_numeric_value = ac_val
            violations.append(
                f"[{pv.premise_id}] 小样本防误判纠偏：目标分组自身有效样本量 N<10 且问句包含缺陷/最差预设，"
                f"已锚定 {pv.verified_claim_id} 并将前提裁决由 {prev_verdict} 强制修正为 REFUTED。"
            )
            pv.verdict = "REFUTED"

        validated.append(pv)

    return validated, violations


# ===========================================================================
# Verifier 3.0: 无感双账本四道静默核验器（< 5ms 纯 Python，废除生成期手写 {{claim:cX}}）
# ===========================================================================

# 统计计数词后缀：凡数字紧跟以下统计量词/计数词，严禁走 Pass 2 实体白名单，强制进入 Pass 3 ActiveStatLedger！
_V3_STAT_COUNT_SUFFIX_RE = re.compile(
    r"^\s*(?:个(?:小区|扇区|基站|站|用户|终端|UE|crnti|资源|流|层|端口|无线帧|帧|时隙|符号|子带|RB|样本|点|档|组|名|位|条件|步|处|项)?|"
    r"条(?!件)|行(?!为|动)|次|轮|户|用户|名|位(?!于)|处(?!于|理)|项|组|份|倍|x)(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

# 统计计数动词前缀（防 "影响 3 小区" / "共 3 小区" / "翻转 3 次" 冒充前置小区实体名）
_V3_STAT_COUNT_PREFIX_RE = re.compile(
    r"(?:共|共计|总计|总共|合计|影响|涉及|命中|存在|包含|仅有|仅|约有|约|达|达到|高达|"
    r"翻转(?:了)?|切换(?:了)?|跳变(?:了)?|变化(?:了)?|发生(?:了)?|触发(?:了)?|出现(?:了)?)\s*$"
)

# 数字前置计数形式（如 "3 个小区" / "3 小区" / "15 个用户" / "3 资源" / "3 个流"），
# 仅对该类前置计数形式启用 `_V3_STAT_COUNT_PREFIX_RE` 拦截，严禁误杀后置显式实体标识（如 "流 2/3" / "资源 2/3" / "AMBR=1000" / "SFN 151"）
# 与裸协议流数表述（如 "达到 4 流" / "3~4 流"）。
_V3_PREFIX_COUNT_FORM_RE = re.compile(
    r"^\s*\d+(?:\.\d+)?\s*(?:(?:个)?(?:小区|扇区|基站|站|用户|终端|UE|资源|空间流|层|端口|臂)|个\s*流)",
    re.IGNORECASE,
)

# 显式 CRNTI / 用户编号上下文（支持单值、列举与括号附注，如 "高误码用户依次为 10001（BLER 34.2%）、10002（29.8%）与 10003（25.0%）" / "crnti=10088"）
_V3_CRNTI_CTX_RE = re.compile(
    r"(?:(?<![A-Za-z0-9_])(?:crnti|ue_crnti|user_crnti|ue)(?![A-Za-z0-9_])|高误码用户|异常用户|目标用户|故障用户|用户|终端)"
    r"\s*(?:号|编号|ID)?\s*(?:(?:依次|分别)?(?:为|是)|包括|含|[=:：#`])?\s*"
    r"(`?\d{3,7}`?(?:\s*(?:[（(][^）)\n]{1,36}[）)])?\s*[、,，/和及与]\s*`?\d{3,7}`?)*)",
    re.IGNORECASE,
)

# Markdown 表格中 CRNTI / 用户列头识别（严格 ASCII 词边界，严禁命中 Value / taValue / suEigenValue）
_V3_CRNTI_COL_HEADER_RE = re.compile(
    r"(?:(?<![A-Za-z0-9_])(?:crnti|ue_crnti|user_crnti|ue)(?![A-Za-z0-9_])|用户)",
    re.IGNORECASE,
)

# 前置小区实体编号（101小区 / 101号小区 / 1_101小区），严格排除 "3个小区" 与 "影响 3 小区"
_V3_CELL_PREFIX_ENTITY_RE = re.compile(
    r"(?<![A-Za-z0-9_.+\-])((?:\d+_)?\d{1,6})\s*(?:号?小区|号?扇区|号?基站|号?站)(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

# 后置实体标识语境（带明确词法锚点，按桶严格校对；支持括号与中文系词/取值写法如 ueSymPos（12 vs 13）、ueSymPos 为 12 与 13、slot_in_frame 取值 7、17）
_V3_ENTITY_CONN = (
    r"`?\s*"
    r"(?:[（(][^0-9（）()\n]{1,16}[）)]\s*)?"
    r"(?:[（(]\s*(?:(?:分组)?取值|编号|ID|位置|索引)?\s*)?"
    r"(?:(?:分别|主要)?(?:分组)?取值\s*)?"
    r"(?:(?:分别)?(?:为|是)|[=:：#`]+)?\s*"
    r"`?"
)
_V3_ENTITY_SEP = r"(?:[、,，/~～\-和及与或]|以及|vs\.?|对比)"

_V3_TYPED_ENTITY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "cell_key",
        re.compile(
            rf"(?:(?<![A-Za-z0-9_])(?:cell_key|logicCellId|l2PhyCellInst|cellId)(?![A-Za-z_])|小区|扇区){_V3_ENTITY_CONN}"
            rf"((?:\d+_)?\d{{1,6}}`?(?:\s*(?:[、,，/和及与或]|以及|vs\.?|对比)\s*`?(?:\d+_)?\d{{1,6}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "resourceId",
        re.compile(
            rf"(?:(?<![A-Za-z0-9_])(?:resourceId|res_id|res)(?![A-Za-z_])|资源|端口){_V3_ENTITY_CONN}"
            rf"(\d{{1,3}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,3}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "frmNum",
        re.compile(
            rf"(?:(?<![A-Za-z0-9_])(?:SFN|frmNum)(?![A-Za-z_])|帧号|无线帧){_V3_ENTITY_CONN}"
            rf"(\d{{1,5}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,5}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "radio_slot",
        re.compile(
            rf"(?:(?<![A-Za-z0-9_])(?:radio_slot|slot_in_frame|slot_coord|subFrmNum|Subframe|slotId|slotIdx|slot)(?![A-Za-z_])|时隙){_V3_ENTITY_CONN}"
            rf"(\d{{1,8}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,8}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "bwpId",
        re.compile(
            rf"(?<![A-Za-z0-9_])(?:bwpId|BWP)(?![A-Za-z_]){_V3_ENTITY_CONN}"
            rf"(\d{{1,3}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,3}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "symIdx",
        re.compile(
            rf"(?:(?<![A-Za-z0-9_])(?:ueSymPos|symIdx|sym)(?![A-Za-z_])|符号){_V3_ENTITY_CONN}"
            rf"(\d{{1,3}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,3}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "ktcIdx",
        re.compile(
            rf"(?:(?<![A-Za-z0-9_])(?:ktcIdx|ktcType|combIdx|ktc)(?![A-Za-z_])|梳齿){_V3_ENTITY_CONN}"
            rf"(\d{{1,3}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,3}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "ambr",
        re.compile(
            rf"(?:AMBR){_V3_ENTITY_CONN}"
            rf"(\d{{1,6}}(?:\.\d+)?\s*[KMG]?`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,6}}(?:\.\d+)?\s*[KMG]?`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "tti",
        re.compile(
            r"(?:TTI|uwTtiCnt1)\s*[=:：#`]*\s*(\d{1,10})",
            re.IGNORECASE,
        ),
    ),
    (
        "file_row_id",
        re.compile(
            r"(?:file_row_id|record_id|行号|第)\s*[=:：#`]*\s*(\d{1,8})\s*(?:行)?",
            re.IGNORECASE,
        ),
    ),
)

# 前置序数型实体编号（如 "第 12 符号" / "第 7 时隙" / "第 0 资源" / "第 12、13 符号"），严格按对应实体桶校对
_V3_PREFIX_ORDINAL_ENTITY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "symIdx",
        re.compile(
            rf"第\s*(\d{{1,3}}(?:\s*{_V3_ENTITY_SEP}\s*\d{{1,3}})*)\s*(?:号)?\s*(?:OFDM\s*)?(?:符号|symIdx|ueSymPos)(?![A-Za-z0-9_])",
            re.IGNORECASE,
        ),
    ),
    (
        "radio_slot",
        re.compile(
            rf"第\s*(\d{{1,8}}(?:\s*{_V3_ENTITY_SEP}\s*\d{{1,8}})*)\s*(?:号)?\s*(?:时隙|slot_in_frame|Slot)(?![A-Za-z0-9_])",
            re.IGNORECASE,
        ),
    ),
    (
        "resourceId",
        re.compile(
            rf"第\s*(\d{{1,3}}(?:\s*{_V3_ENTITY_SEP}\s*\d{{1,3}})*)\s*(?:号)?\s*(?:资源|resourceId)(?![A-Za-z0-9_])",
            re.IGNORECASE,
        ),
    ),
    (
        "frmNum",
        re.compile(
            rf"第\s*(\d{{1,5}}(?:\s*{_V3_ENTITY_SEP}\s*\d{{1,5}})*)\s*(?:号)?\s*(?:无线帧|帧|SFN)(?![A-Za-z0-9_])",
            re.IGNORECASE,
        ),
    ),
)

# 维度无关的 "分组取值=12, 13" / "分组取值为 7 与 17" 表达式，仅放行命中实体白名单并集的数字
_V3_GROUP_VALUE_ENTITY_RE = re.compile(
    rf"(?:分组取值|维度取值)\s*(?:为|是|[=:：#`])*\s*`?"
    rf"(\d{{1,8}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,8}}`?)*)",
    re.IGNORECASE,
)

# Verifier 3.0 专用无害静态常量/协议标签掩码（严禁盲目放行未核验 crnti / 小区 / SFN 或统计计数）
_V3_SAFE_PROTOCOL_PATTERNS: list[re.Pattern[str]] = [
    *_RF_BAND_AND_PREFIX_ENTITY_PATTERNS[:2],  # 仅保留频段代号（4.9G / n79 / 1000M），不盲目放行前置小区编号（改由分桶核对）
    re.compile(r"(?<![0-9.])\b\d{1,2}T\d{1,2}R\b|(?<![0-9.])\b[1248]R\b", re.IGNORECASE),
    re.compile(r"(?<![0-9.])\b[234]D\b", re.IGNORECASE),
    re.compile(r"(?<![A-Za-z0-9_.])5G(?![A-Za-z0-9_])|\bL[123]\b|\bTLV\s*\d+\b|\b537\b|\b0x[0-9a-fA-F]+\b", re.IGNORECASE),
    re.compile(r"\[\d+(?:\.\.\d+)?\]"),
    re.compile(r"\braw\(\s*\d+(?:\.\d+)?\s*(?:us|μs|ns|ms|s|dB|dBm|Ts|Hz|kHz|MHz|GHz)\s*\)", re.IGNORECASE),
    re.compile(
        r"\b(?:srsSpfSwitch|isAiranActInd|codeUsrSpfSw|codeUsrSpfFlag|spfFreqEnFlag|spfFreqCdtEnFlag|compFlag|resourceDtxStatus|ueLayerNum|selLayerNum|bwpReConfigFlag|schErrCode|tb0AckNack|harqNackFlag|weightTypeDlsch)\s*(?:=|!=|≠|==)\s*(?:0x[0-9a-fA-F]+|\d+)",
        re.IGNORECASE,
    ),
    re.compile(
        r"(?<![A-Za-z0-9_])(?:[高低]\s*)?(?:rank|schRank|schedRank|suRank)\s*"
        r"(?:[（(]\s*\d+(?:\s*[~～\-/、和与及]\s*\d+)*\s*[）)]"
        r"|(?:>=|<=|>|<|==|=|＞|＜|≥|≤|\s+)?\d+(?:\s*[~～\-/、和与及]\s*\d+)*)(?!\.\d)(?![0-9])",
        re.IGNORECASE,
    ),
    re.compile(r"\b\d{4}[-/]\d{2}[-/]\d{2}\b"),
    re.compile(r"\b(?:15|30|60|120)(?:\s*/\s*(?:15|30|60|120))*\s*kHz\b", re.IGNORECASE),
    re.compile(r"\bP(?:05|10|25|50|75|90|95|99)\b", re.IGNORECASE),
    re.compile(r"\bTop[\-\s]?\d+\b", re.IGNORECASE),
    re.compile(r"(?m)^#{1,6}\s+\d+(?:\.\d+)*\.?(?=\s)"),  # Markdown 标题章节编号（### 1. / ## 2.1）
    re.compile(r"(?m)^\s*\d{1,2}[.)）](?=\s)"),  # Markdown 有序列表项编号（1. / 2) / 3） ）
    re.compile(r"(?:^|[\n。；;：:])\s*(?:\d{1,2}\.\s*)?[（(]\s*[1-9]\s*[）)]\s*(?=[\u4e00-\u9fffA-Za-z])"),  # 严格句首/段首括号列表编号（如 (1)分析 / 1. （1）指标）
    re.compile(r"第\s*\d{1,2}\s*(?:名|位|步|轮|项|条|条件|阶段|组|部分|节|章|类|点|方面|维度|环节|层)(?![A-Za-z0-9_])"),  # 序数排名/步骤/章节编号
    # OPT-05: 无害中文自然语言结构/修辞枚举计数（绝不豁免小区/用户/样本/次/条/行/资源/时隙/符号等业务统计计数）
    re.compile(
        rf"(?<![A-Za-z0-9_.+\-])\d{{1,2}}\s*(?:个|大|种|类|项|条|层|级|点|段|部)?\s*"
        r"(?:步(?:骤|分析|排查|定位|核查|验证|诊断|法)?|阶段|方面|维度|部分|章节|小节|段落|环节|角度|方向|机制|路径|理由|要点|建议|假说|假设|可能(?:性)?|结论|层次|层级|骨架|红线|因素|原因)"
        rf"(?![A-Za-z0-9_])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
        r"|(?<![A-Za-z0-9_.+\-])\d{1,2}\s*(?:类|大类|点|段)(?![0-9.])"
        r"(?=\s*(?:因素|原因|问题|场景|指标|情况|假设|假说|线索|特征|机制|说明|结论|建议|总结|分析|结构|骨架))",
        re.IGNORECASE,
    ),
    re.compile(r"\b[cC][1-5]\b|条件\s*[1-5](?:\s*[~～\-/、]\s*[1-5])*"),  # SPF 5 条件标签
    re.compile(
        rf"(?<![A-Za-z0-9_.+\-])\d{{1,2}}\s*(?:项|个|条)?(?:已知|必要|基础|前置|门限|生效|核心)?条件(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
        rf"|(?<![A-Za-z0-9_.+\-])[1-8]\s*(?:个)?(?:空间流|天线端口|资源|臂)(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))",
        re.IGNORECASE,
    ),
    re.compile(
        rf"(?:流|层|端口|port)\s*[=:：#`]*\s*[0-7](?:\s*[、,，/~～\-和与及]\s*[0-7])*(?!\.\d)(?![0-9])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))",
        re.IGNORECASE,
    ),
    re.compile(
        rf"(?<![A-Za-z0-9_.+\-])(?:第\s*|前\s*|后\s*)?[1-8](?:\s*[~～\-/、和与及]\s*[1-8])*\s*(?:流|层|端口)(?![A-Za-z0-9_])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
    ),
    re.compile(r"(?:Panel|面板)\s*\d{1,2}(?:\s*[~～\-]\s*\d{1,2})?", re.IGNORECASE),
    re.compile(r"\bCycle\s*#\s*\d{1,4}\b", re.IGNORECASE),  # mod-1024 SFN 周期编号（如 Cycle #18）
    # 工具标准输出统计置信度水平与 3GPP NR (15/30/60/120 kHz SCS) 物理帧/时隙/符号协议常量（严格语境绑定）
    re.compile(
        r"(?<![A-Za-z0-9_.+\-])(?:90|95|99)%\s*(?:Bootstrap\s*)?(?:CI|置信区间|置信度|置信水平)(?![A-Za-z0-9_])"
        r"|(?:置信水平|置信度)\s*(?:为|=|：|:)?\s*(?:90|95|99)%(?![A-Za-z0-9_])",
        re.IGNORECASE,
    ),
    re.compile(
        r"(?<![A-Za-z0-9_])(?:α|alpha)\s*=\s*(?:0\.05|0\.01|0\.001|0\.1)(?![0-9.])"
        r"|(?:显著性水平|显著性阈值|显著性门限)\s*(?:α\s*=|为|=|：|:)?\s*(?:0\.05|0\.01|0\.001|0\.1)(?![0-9.])",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b3GPP\s*(?:R|Rel[\-\s]?)\d{1,2}\b|\bTS\s*38\.\d{3}\b"
        r"|(?<![A-Za-z0-9_.+\-])10\s*ms\s*(?:无线帧|帧周期|帧长|系统帧|NR\s*帧|帧)"
        r"|(?:无线帧|帧长|帧周期|系统帧|每(?:个)?(?:无线)?帧|NR\s*帧)\s*(?:为|长|=|：|:)?\s*10\s*ms(?![A-Za-z0-9_])"
        r"|(?<![A-Za-z0-9_.+\-])(?:1|0\.5|0\.25|0\.125)(?:\s*/\s*(?:1|0\.5|0\.25|0\.125))*\s*ms\s*(?:时隙|Slot)"
        r"|(?:时隙|Slot)\s*(?:为|长|=|：|:)?\s*(?:1|0\.5|0\.25|0\.125)(?:\s*/\s*(?:1|0\.5|0\.25|0\.125))*\s*ms(?![A-Za-z0-9_])"
        r"|(?:mod[\-\s]?1024|模\s*1024|1024\s*(?:个)?(?:帧|无线帧|SFN)\s*(?:回绕|循环|周期|取模)?|SFN\s*(?:范围)?\s*0\s*[~～\-]\s*1023)(?![A-Za-z0-9_])"
        r"|(?:每(?:个)?(?:无线)?帧\s*(?:10|20|40|80)(?:\s*/\s*(?:10|20|40|80))*\s*(?:个)?(?:时隙|Slot)|(?:10|20|40|80)(?:\s*/\s*(?:10|20|40|80))*\s*(?:个)?(?:时隙|Slot)\s*/\s*(?:无线)?帧)"
        r"|(?:每(?:个)?(?:PRB|RB)\s*12\s*(?:个)?\s*子载波|12\s*(?:个)?\s*子载波\s*/\s*(?:PRB|RB))"
        r"|(?:(?:3GPP(?:\s*NR)?|NR|常规\s*CP|单时隙|每(?:个)?时隙|标准时隙)\s*)?(?<![A-Za-z0-9_.+\-])14\s*(?:个\s*)?(?:OFDM\s*)?符号(?:\s*/\s*时隙)?(?![A-Za-z0-9_])",
        re.IGNORECASE,
    ),
    re.compile(r"产出\s*\d+\s*张(?:专向对比|联合对比|拉齐对比|标准时序|对比|时序)?图"),
    re.compile(r"(?:art_|ds_|ana_)[A-Za-z0-9_\-]+", re.IGNORECASE),
]

# V-78 (TA2): 真值校验型样本量比较表达式（禁止盲目放行 `10 条（N<10）`，必须核对相邻声明样本量与活跃账本 sample_size）
_V3_SAMPLE_N_CMP_RE = re.compile(
    r"(?<![A-Za-z0-9_])[nN]\s*(?P<op><=|>=|<|>|≤|≥|＜|＞)\s*(?P<thresh>10|20|30)(?![A-Za-z0-9_.])"
)
_V3_ADJ_SAMPLE_COUNT_RE = re.compile(
    r"(?:(?<![A-Za-z0-9_])[nN]\s*[=＝]\s*(?P<n1>\d+)(?![0-9.])|"
    r"(?<!\d)(?P<n2>\d+)\s*(?:条(?:记录|样本|数据)?|个样本|行记录|行|次样本|样本)(?![A-Za-z0-9_])|"
    r"(?:有效样本(?:量|数)?|总样本(?:量|数)?|样本量|样本数|记录数)\s*(?:为|共|仅有|仅|达|约|最小\s*[nN]\s*=|=|:|：)?\s*(?P<n3>\d+)(?![0-9.]))",
    re.IGNORECASE,
)
_V3_SAMPLE_N_FILTER_CTX_RE = re.compile(
    r"(?:过滤|排除|剔除|门槛|阈值|门限|未满足|满足\s*[nN]\s*(?:>=|>|≥|＞)|仅保留|筛选|纳入)",
    re.IGNORECASE,
)

# Pass 2f 严格离散实体分桶与后接实测统计数值检测（拦截如 `symIdx 0 均值 -96.0698 dBm` 落入 Pass 3b 碰瓷 0）
_V3_STRICT_DISCRETE_ENTITY_BUCKETS: frozenset[str] = frozenset({"symIdx", "ueSymPos", "resourceId", "bwpId", "ktcIdx"})
_V3_FOLLOWED_BY_STAT_METRIC_RE = re.compile(
    r"(?:[+\-]?\d+(?:\.\d+)?\s*(?:%|pp|百分点|dBm|dB|Mbps|Gbps|Kbps|Ts|ms|us|μs|Byte/RB|B/RB|PRBs?|RBs?|MHz|kHz|Hz)(?![A-Za-z0-9_])"
    r"|(?:均值|平均|中位数|P50|P90|P95|最大|最小|极差|波动|差值|占比|比例|BLER|RSRP|SINR|NI|MCS|吞吐|TA|样本)\s*(?:为|约|=|:|：|\||\s)*[+\-]?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)

# V-73: 真值校验型 p < alpha 显著性表达式（禁止盲目豁免，必须与 ActiveStatLedger 中真实 p_value/mw_p/ks_p 核对）
_V3_PVALUE_CLAIM_KEY_RE = re.compile(
    r"(?:(?:^|[._/\s])(?:p_value|p_val|pval|mw_p|ks_p|mann_whitney_p|welch_p|ttest_p|t_test_p)(?:$|[._/\s])|"
    r"(?:mann[\-\s]?whitney|mw|ks|welch|t[\-\s]?test)[^\n]{0,16}p(?:[\-_]?val(?:ue)?)?\b|"
    r"p\s*值|显著性\s*p)",
    re.IGNORECASE,
)
_V3_PVALUE_CMP_RE = re.compile(
    r"(?<![A-Za-z0-9_])(?:(?:MW|Mann-Whitney|KS|Welch|t-?test)\s+)?[pP]\s*"
    r"(?P<op><=|>=|<|>|≤|≥|＜|＞|小于|低于|大于|高于)\s*"
    r"(?P<alpha>0\.05|0\.01|0\.001|0\.0001|0\.1|1e-?[345])(?![0-9.])",
    re.IGNORECASE,
)

# OPT-05 红线 A: 裸算术 AVG(dBm) 功率列污染检测（物理禁令）
_V3_BARE_AVG_DBM_SQL_RE = re.compile(
    r"\bAVG\s*\(\s*(?:CAST\s*\(\s*)?[A-Za-z0-9_.\[\]]*(?:rsrp|rssi|srsueni|ue_ni|ni_db|power|pwr|dbm)[A-Za-z0-9_.\[\]]*",
    re.IGNORECASE,
)
_V3_LINEAR_POWER_SQL_RE = re.compile(r"(?:rf_dbm_mean|pow\s*\(\s*10|power\s*\(\s*10|log10|10\s*\*\s*log)", re.IGNORECASE)
_V3_NON_MEAN_DBM_SIG_RE = re.compile(r"(?:p05|p10|p25|p50|p75|p90|p95|p99|median|中位|分位|quantile|percentile|min|max)", re.IGNORECASE)

# OPT-05: 合法起止墙钟时间窗跨度说明（仅当起止 HH:MM:SS 均存在于合法账本/问句且跨度与差值一致时放行）
_V3_HMS_RANGE_SPAN_RE = re.compile(
    r"\b(?P<t1>\d{1,2}:\d{2}:\d{2})(?:\.\d{1,3})?\s*"
    r"(?:至|到|[~～\-—–]|与|和)\s*"
    r"(?P<t2>\d{1,2}:\d{2}:\d{2})(?:\.\d{1,3})?\s*"
    r"(?:之间|区间|窗口|时段)?\s*"
    r"(?:[（(]\s*|[,，]\s*|\s+)"
    r"(?:(?P<verb>共|共计|总计|约|跨度(?:约|为)?|历时(?:约|为)?|时长(?:约|为)?|持续(?:约|为)?|窗口(?:约|为)?|覆盖(?:约|为)?)\s*)?"
    r"(?P<span>\d+(?:\.\d+)?)\s*(?P<unit>秒|s|sec|分钟|min)\s*"
    r"(?P<wnoun>窗口|观测窗|时间窗|窗|跨度|区间|范围|内)?\s*[）)]?",
    re.IGNORECASE,
)
_V3_BUCKET_WINDOW_SPAN_RE = re.compile(
    r"(?:共|共计|总计|跨度(?:约|为)?|历时(?:约|为)?|全窗(?:约|为)?|观测窗(?:约|为)?|时间窗(?:约|为)?)\s*"
    r"(?P<span>\d+)\s*(?:秒|s|sec)\s*(?:窗口|观测窗|时间窗|窗|跨度)",
    re.IGNORECASE,
)

# OPT-05 红线 B: Verifier 3.0 物理测量与业务计数单位（扩充 RB/MHz/kHz/slot/帧/秒/毫秒）
_V3_MEASUREMENT_UNIT_BODY = (
    rf"(?:{_STAT_UNIT_BODY}|秒|毫秒|PRBs?|RBs?|MHz|kHz|Hz|slots?|时隙|无线帧|帧)"
)
_V3_UNIT_AFTER_RE = re.compile(rf"^\s*({_V3_MEASUREMENT_UNIT_BODY})(?![A-Za-z0-9_])", re.IGNORECASE)

# 自然中文直写方向极性核验正则（用于 V3-NEG-04：拦截 "从 24.1 下降至 13.4" / "从 13.4 下降至 24.1"）
_V3_NUM_PAT = r"([+\-]?\d+(?:\.\d+)?)\s*(%|pp|dBm|dB|Mbps|Gbps|Kbps|Byte/RB|B/RB|Bytes?|字节|Ts|ms|us|μs|s)?"
_V3_PROSE_DECREASE_TRANS_RE = re.compile(
    rf"(?:从|由)\s*{_V3_NUM_PAT}\s*(?:[^\n,，。；;]{{0,8}}?)\s*"
    rf"(?<!未)(?<!不)(?<!没有)(?:下降|降低|跌落|跌至|降至|回落|衰减|下滑|减少|骤降|剧降)(?:至|到|为)?\s*{_V3_NUM_PAT}",
    re.IGNORECASE,
)
_V3_PROSE_INCREASE_TRANS_RE = re.compile(
    rf"(?:从|由)\s*{_V3_NUM_PAT}\s*(?:[^\n,，。；;]{{0,8}}?)\s*"
    rf"(?<!未)(?<!不)(?<!没有)(?:上升|升高|提升|提高|上涨|抬升|攀升|增长|增加|升至)(?:至|到|为)?\s*{_V3_NUM_PAT}",
    re.IGNORECASE,
)

# Pass 4 InBoundaryGuard 越界猜测模式（仅在 STRICT_OBSERVABLE_ONLY 默认模式拦截）
_V3_L1_LAYER_ASSERT_RE = re.compile(
    r"(?:L1\s*SRS|usrRsrp|srsUeNiDb|preSinr|instBfSinrGain|bfGain|cheReliaRho|portFreqRsrpUser|RSRP\s*(?:过低|下降|衰减|偏低|暴跌|劣化|掉底)|底噪(?:抬升|过高|干扰|升高)|波束赋形增益(?:下降|劣化|掉底))",
    re.IGNORECASE,
)
_V3_L2_LAYER_ASSERT_RE = re.compile(
    r"(?:L2\s*537|tb0SchMcs|cw0SuMcs|tb0TbByteLength|allocRbNum|se_byte_per_rb|调度\s*BLER\s*(?:升高|飙升|恶化)|下行吞吐(?:下降|掉坑|暴跌))",
    re.IGNORECASE,
)
_V3_OUT_OF_TABLE_SPECULATION_RE = re.compile(
    r"(?:终端(?:没电|低电量|电量不足|关通道|射频故障|硬件损坏|发热降频)|"
    r"手机(?:没电|低电量|硬件故障)|"
    r"(?:基站)?(?:前级|射频前端)?\s*MARP\s*(?:硬件)?(?:损坏|故障|恶化|异常)|"
    r"RRU\s*(?:硬件)?(?:损坏|故障|异常)|"
    r"(?:建筑物|楼宇|遮挡物)(?:转角)?遮挡导致)",
    re.IGNORECASE,
)
_V3_BOUNDARY_DISCLAIMER_RE = re.compile(
    r"(?:未挂载|未接入|未提供|未包含|不含|缺少|缺失|无法观测|无法确认|无法判断|无法核实|无法验证|无法分析|无法直接|"
    r"不做(?:越界)?(?:定论|猜测|推测)|需结合|不在当前(?:日志|数据表)|边界说明|观测边界|仅挂载|仅有\s*L[12]|"
    r"建议[^\n，,。；;]{0,6}(?:排查|采集|补充|联动|进一步))",
    re.IGNORECASE,
)

_DIAG_REDLINE_MAP: dict[str, str] = {
    "FORBIDDEN_TAINTED_VALUE": "A",
    "UNVERIFIED_STAT_NUMBER": "B",
    "DIRECTIONAL_POLARITY_REVERSAL": "B",
    "UNDEFINED_CLAIM_TAG": "B",
    "UNVERIFIED_BARE_NUMBER": "B",
    "FABRICATED_ENTITY_ID": "C",
    "OUT_OF_BOUNDARY_SPECULATION": "D",
    "INTERNAL_TIME_COORD_LEAK": "D",
    "FORBIDDEN_COORDINATE_COL": "D",
}



def _is_bare_arithmetic_dbm_claim(claim: VerifiedClaim) -> bool:
    """OPT-05 红线 A：识别对绝对 dBm 功率列违规执行裸算术 AVG() 的污染 Claim。"""
    digest = str(getattr(claim, "sql_or_op_digest", "") or "")
    if not digest or not _V3_BARE_AVG_DBM_SQL_RE.search(digest):
        return False
    if _V3_LINEAR_POWER_SQL_RE.search(digest):
        return False
    sig = f"{claim.metric_path or ''} {claim.claim_text or ''}"
    if _V3_NON_MEAN_DBM_SIG_RE.search(sig):
        return False
    return True


def _normalize_entity_buckets(
    queried_entities: dict[str, Sequence[Any]] | None,
) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    if not isinstance(queried_entities, dict):
        return out
    for k, vals in queried_entities.items():
        s: set[str] = set()
        if isinstance(vals, (list, tuple, set)):
            for v in vals:
                if v is None or isinstance(v, bool):
                    continue
                if isinstance(v, float) and v.is_integer():
                    s.add(str(int(v)))
                else:
                    sv = str(v).strip()
                    if sv:
                        s.add(sv)
                        if k == "cell_key" and "_" in sv:
                            for p in sv.split("_"):
                                if p.isdigit():
                                    s.add(p)
                        elif k == "ambr":
                            m_ambr = re.fullmatch(r"(\d+(?:\.\d+)?)\s*[KMG]", sv, re.IGNORECASE)
                            if m_ambr:
                                s.add(m_ambr.group(1))
        if s:
            out[str(k)] = s
    return out


_V3_TABLE_ENTITY_COL_HEADERS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("cell_key", re.compile(r"(?:cell_key|logicCellId|l2PhyCellInst|cellId|小区|扇区)", re.IGNORECASE)),
    ("resourceId", re.compile(r"(?:resourceId|res_id|资源|端口)", re.IGNORECASE)),
    ("bwpId", re.compile(r"(?:bwpId|BWP)", re.IGNORECASE)),
    ("symIdx", re.compile(r"(?:ueSymPos|symIdx|符号)", re.IGNORECASE)),
    ("ktcIdx", re.compile(r"(?:ktcIdx|ktcType|combIdx|ktc|梳齿)", re.IGNORECASE)),
    ("ambr", re.compile(r"(?:AMBR)", re.IGNORECASE)),
    ("frmNum", re.compile(r"(?:frmNum|SFN|帧号|无线帧)", re.IGNORECASE)),
    ("radio_slot", re.compile(r"(?:radio_slot|slot_in_frame|slotId|slotIdx|时隙)", re.IGNORECASE)),
    ("tti", re.compile(r"(?:uwTtiCnt1|TTI)", re.IGNORECASE)),
)


def _collect_table_crnti_spans(text: str) -> list[tuple[int, int, str]]:
    """扫描 Markdown 表格中位于 CRNTI/用户 列的单元格数字区间，返回 (start, end, digits)。"""
    spans: list[tuple[int, int, str]] = []
    lines = text.splitlines(keepends=True)
    offset = 0
    crnti_col_idxs: set[int] = set()
    in_table = False

    for line in lines:
        stripped = line.strip()
        if stripped.startswith("|") and stripped.endswith("|") and stripped.count("|") >= 2:
            raw_cells = line.split("|")
            # raw_cells[1:-1] are table cells
            if not in_table:
                # Header row
                crnti_col_idxs = set()
                for c_idx, cell in enumerate(raw_cells[1:-1]):
                    if _V3_CRNTI_COL_HEADER_RE.search(cell) and not re.search(r"(?:数|量|cnt|count|ratio|占比|比例)", cell, re.IGNORECASE):
                        crnti_col_idxs.add(c_idx)
                in_table = True
            elif re.fullmatch(r"[\s|:\-]+", stripped):
                pass
            elif crnti_col_idxs:
                cur_pos = offset
                for raw_idx, cell in enumerate(raw_cells):
                    if 1 <= raw_idx <= len(raw_cells) - 2 and (raw_idx - 1) in crnti_col_idxs:
                        for dm in re.finditer(r"(?<![.\-+\d])(\d{3,7})(?![.\d])", cell):
                            spans.append((cur_pos + dm.start(1), cur_pos + dm.end(1), dm.group(1)))
                    cur_pos += len(cell) + 1  # +1 for '|'
        else:
            in_table = False
            crnti_col_idxs = set()
        offset += len(line)
    return spans


def _collect_table_typed_entity_spans(text: str) -> list[tuple[str, int, int, str]]:
    """扫描 Markdown 表格中非 CRNTI 实体坐标列（小区/resourceId/bwpId/symIdx/ktcIdx/AMBR/SFN/时隙）单元格区间。"""
    spans: list[tuple[str, int, int, str]] = []
    lines = text.splitlines(keepends=True)
    offset = 0
    col_bucket_map: dict[int, str] = {}
    in_table = False

    for line in lines:
        stripped = line.strip()
        if stripped.startswith("|") and stripped.endswith("|") and stripped.count("|") >= 2:
            raw_cells = line.split("|")
            if not in_table:
                col_bucket_map = {}
                for c_idx, cell in enumerate(raw_cells[1:-1]):
                    # 排除统计计数/均值/极差列（如 "涉及小区数" / "资源极差(dB)"）
                    if re.search(r"(?:数|量|均值|中位|极差|差值|占比|比例|cnt|count|avg|mean|p50|spread|db|dbm|%)", cell, re.IGNORECASE):
                        continue
                    for bname, hpat in _V3_TABLE_ENTITY_COL_HEADERS:
                        if hpat.search(cell):
                            col_bucket_map[c_idx] = bname
                            break
                in_table = True
            elif re.fullmatch(r"[\s|:\-]+", stripped):
                pass
            elif col_bucket_map:
                cur_pos = offset
                for raw_idx, cell in enumerate(raw_cells):
                    c_idx = raw_idx - 1
                    if 1 <= raw_idx <= len(raw_cells) - 2 and c_idx in col_bucket_map:
                        bname = col_bucket_map[c_idx]
                        for dm in re.finditer(r"(?<![A-Za-z0-9_.+\-])((?:\d+_)?\d+(?:\.\d+)?)(?![A-Za-z0-9_.])", cell):
                            spans.append((bname, cur_pos + dm.start(1), cur_pos + dm.end(1), dm.group(1)))
                    cur_pos += len(cell) + 1
        else:
            in_table = False
            col_bucket_map = {}
        offset += len(line)
    return spans


_V3_STRONG_PHYSICAL_OR_RATIO_UNITS: frozenset[str] = frozenset(
    {
        "%",
        "pp",
        "百分点",
        "个百分点",
        "db",
        "dbm",
        "ms",
        "毫秒",
        "us",
        "μs",
        "ns",
        "s",
        "sec",
        "秒",
        "mbps",
        "gbps",
        "kbps",
        "ts",
        "rb",
        "prb",
        "rbs",
        "prbs",
        "mhz",
        "khz",
        "hz",
        "m",
        "km",
    }
)

_V3_DISCRETE_COUNT_QUANTIFIERS: frozenset[str] = frozenset(
    {
        "个",
        "条",
        "行",
        "次",
        "用户",
        "小区",
        "组",
        "帧",
        "槽",
        "符号",
        "笔",
        "项",
        "count",
        "rows",
        "records",
        "samples",
        "样本",
    }
)


def _unit_compatible_for_v3(token_unit: str, ledger_unit: str) -> bool:
    tu = (token_unit or "").strip().lower()
    lu = (ledger_unit or "").strip().lower()
    if lu in ("raw", "dimensionless", "无量纲"):
        lu = ""
    if not tu:
        return True
    if not lu:
        # Boundary Addition #2 Safeguard #1: allow generic discrete count quantifiers on dimensionless counts
        if tu in _V3_DISCRETE_COUNT_QUANTIFIERS:
            return True
        # Redline B: dimensionless/raw ledger metrics MUST NOT be dressed with strong physical or ratio units
        if tu in _V3_STRONG_PHYSICAL_OR_RATIO_UNITS:
            return False
        return True
    if tu == lu:
        return True
    # 常见无线等价单位
    if {tu, lu} <= {"%", "pp", "百分点", "个百分点", "ratio"}:
        return True
    if {tu, lu} <= {"x", "倍"}:
        return True
    if {tu, lu} <= {"us", "μs"}:
        return True
    if {tu, lu} <= {"s", "sec", "秒"}:
        return True
    if {tu, lu} <= {"ms", "毫秒"}:
        return True
    if {tu, lu} <= {"byte", "bytes", "b", "字节"}:
        return True
    if {tu, lu} <= {"byte/rb", "b/rb", "bytes/rb"}:
        return True
    if {tu, lu} <= {"rb", "prb", "rbs", "prbs"}:
        return True
    if {tu, lu} <= {"slot", "slots", "时隙"}:
        return True
    if {tu, lu} <= {"帧", "无线帧", "frame", "frames"}:
        return True
    _count_units = {"条", "行", "次", "个", "count", "rows", "records", "samples", "样本"}
    _discrete_units = _count_units | {"rb", "prb", "rbs", "prbs", "slot", "slots", "时隙", "帧", "无线帧"}
    if (tu in _count_units and lu in _discrete_units) or (lu in _count_units and tu in _discrete_units):
        return True
    # 严禁 dBm 与 dB 混用（例如 37.5 dB 差值不能匹配 37.5 dBm，反之亦然）
    if {tu, lu} == {"db", "dbm"}:
        return False
    return False


def _get_entity_bucket_values(entity_buckets: dict[str, set[str]], bucket_name: str) -> set[str]:
    """按实体类型取并集桶，兼容 slot_in_frame/slot_coord/radio_slot 与 ueSymPos/symIdx 别名。"""
    if bucket_name == "symIdx":
        return (
            (entity_buckets.get("symIdx") or set())
            | (entity_buckets.get("ueSymPos") or set())
            | (entity_buckets.get("uesympos") or set())
        )
    if bucket_name == "radio_slot":
        return (
            (entity_buckets.get("radio_slot") or set())
            | (entity_buckets.get("slot_in_frame") or set())
            | (entity_buckets.get("slot_coord") or set())
        )
    if bucket_name == "frmNum":
        return (
            (entity_buckets.get("frmNum") or set())
            | (entity_buckets.get("sfn") or set())
            | (entity_buckets.get("SFN") or set())
        )
    return set(entity_buckets.get(bucket_name) or set())


def _parse_hms_to_sec(hms_str: str) -> int | None:
    """将 HH:MM:SS(.mmm) 解析为当日秒数（无效时间返回 None）。"""
    m = re.match(r"^(\d{1,2}):(\d{2}):(\d{2})(?:\.\d+)?$", str(hms_str or "").strip())
    if not m:
        return None
    hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not (0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59):
        return None
    return hh * 3600 + mm * 60 + ss


def _is_subsecond_or_1sec_hms_bucket(hms_vals: set[str]) -> bool:
    """判断 queried_entities['wall_time_hms'] 跨度是否 <= 1 秒（单秒/亚秒观测窗）。"""
    secs = [s for h in hms_vals if (s := _parse_hms_to_sec(h)) is not None]
    if not secs:
        return False
    span = max(secs) - min(secs)
    return 0 <= span <= 1


def _mask_valid_wall_clock_spans(
    text: str,
    hms_bucket_padded: set[str],
    question_hms_padded: set[str],
    mask_span_fn: Any,
) -> None:
    """OPT-05: 放行由合法起止墙钟时间（同时命中 wall_time_hms 桶或原问句）自然推算的窗口跨度说明。
    例如 `01:33:48 至 01:33:56（共 9 秒窗口）`（跨度 8s 差值或 9s 闭区间秒数均合法）；
    未在合法桶/问句中的伪造时间戳或与差值不符的伪造跨度（如共 25 秒）一律不予放行！
    """
    valid_hms = hms_bucket_padded | question_hms_padded
    if not valid_hms:
        return

    # 1. 显式起止墙钟对 `t1 至/到/~/- t2（共 X 秒窗口）`
    for m in _V3_HMS_RANGE_SPAN_RE.finditer(text):
        t1_pad = ":".join(p.zfill(2) for p in m.group("t1").split(":"))
        t2_pad = ":".join(p.zfill(2) for p in m.group("t2").split(":"))
        if t1_pad not in valid_hms or t2_pad not in valid_hms:
            continue
        s1 = _parse_hms_to_sec(t1_pad)
        s2 = _parse_hms_to_sec(t2_pad)
        if s1 is None or s2 is None:
            continue
        diff_s = s2 - s1
        if diff_s < 0 and diff_s + 86400 <= 3600:
            diff_s += 86400
        else:
            diff_s = abs(diff_s)
        try:
            span_val = float(m.group("span"))
        except ValueError:
            continue
        unit_low = str(m.group("unit") or "").lower()
        verb_s = str(m.group("verb") or "")
        wnoun_s = str(m.group("wnoun") or "")
        if unit_low in ("分钟", "min"):
            span_sec = span_val * 60.0
            if diff_s >= 30 and (abs(span_sec - diff_s) <= 1.5 or abs(span_sec - (diff_s + 1)) <= 1.5):
                mask_span_fn(m.start("span"), m.end("span"))
        elif diff_s >= 1:
            if abs(span_val - diff_s) <= 0.5 or abs(span_val - (diff_s + 1)) <= 0.5:
                mask_span_fn(m.start("span"), m.end("span"))
        elif diff_s == 0:
            if abs(span_val - 1.0) <= 1e-6 and wnoun_s and "持续" not in verb_s:
                mask_span_fn(m.start("span"), m.end("span"))

    # 2. 账本全局起止跨度 >= 2 秒时的显式窗口名词短语（如 `共 9 秒窗口` / `跨度 8s 观测窗`）
    bucket_secs = [s for h in hms_bucket_padded if (s := _parse_hms_to_sec(h)) is not None]
    if len(bucket_secs) >= 2:
        b_span = max(bucket_secs) - min(bucket_secs)
        if b_span >= 2:
            allowed_b_spans = {b_span, b_span + 1}
            for mb in _V3_BUCKET_WINDOW_SPAN_RE.finditer(text):
                if int(mb.group("span")) in allowed_b_spans:
                    mask_span_fn(mb.start("span"), mb.end("span"))


_EXPLICIT_RAW_VS_CLEAN_RAW_RE = re.compile(
    r"(?:未清洗|清洗前|未过滤|过滤前|未剔除|剔除前|原始记录|原始值|原始均值|含哨兵|带哨兵|raw\s*(?:均值|记录|vs))",
    re.IGNORECASE,
)
_EXPLICIT_RAW_VS_CLEAN_CLEAN_RE = re.compile(
    r"(?:清洗后|过滤后|剔除(?:异常|哨兵)?后|净均值|去哨兵|对比|对照|差多少|差异|vs)",
    re.IGNORECASE,
)


def is_explicit_raw_vs_clean_comparison_question(question: str | None) -> bool:
    """仅当用户问句显式要求对比“未清洗/清洗前原始记录”与“清洗/剔除异常值后”结果时返回 True。
    常规均值/上限查询与空问句一律返回 False，维持严禁污染均值铁律。
    """
    q = str(question or "").strip()
    if not q:
        return False
    return bool(_EXPLICIT_RAW_VS_CLEAN_RAW_RE.search(q) and _EXPLICIT_RAW_VS_CLEAN_CLEAN_RE.search(q))


def verify_natural_report_dual_ledger(
    draft_text: str,
    claims: Sequence[VerifiedClaim] | dict[str, ClaimableMetric | VerifiedClaim | dict[str, Any]],
    *,
    queried_entities: dict[str, Sequence[Any]] | None = None,
    auto_derived_deltas: Sequence[dict[str, Any]] | None = None,
    forbidden_tainted_values: Sequence[float | dict[str, Any]] | None = None,
    boundary_mode: Literal["STRICT_OBSERVABLE_ONLY", "USER_TRIGGERED_HYPOTHESIS_AUDIT"] = "STRICT_OBSERVABLE_ONLY",
    mounted_sources: Sequence[str] | None = None,
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None = None,
    question: str | None = None,
    target_field: str = "report_markdown",
    forbidden_coordinate_cols: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Verifier 3.0 靶向四红线 `<5ms` 静默双账本真值核验器（OPT-05，兼容自然中文直写与传统 `{{claim:id}}` 模板）：

    - 红线 A (`ForbiddenTaintedValues`): 100% 拦截未清洗硬件哨兵污染值与裸算术 `AVG(dBm)` 功率均值
      （方案 B：仅当用户显式要求对比“未清洗原始 vs 清洗后”时，允许携带哨兵警示标注的原始参考值同口径放行，但裸算术 `AVG(dBm)` 永不放行）；
    - 红线 B (带物理统计量纲与业务计数断言的数值及方向极性): 核验紧邻无线/统计量纲与显式业务样本/翻转计数谓语的数值及增减极性，
      同时解除无害自然语言序号/枚举、3GPP NR 帧协议常量与合法起止墙钟跨度说明的误杀；
    - 红线 C (`QueriedEntityWhitelist` 核心实体真实性): 按桶严格核验 `crnti`、`cell_key` 等核心实体 ID（关闭空桶绕过）；
    - 红线 D (`InBoundaryGuard`): `STRICT_OBSERVABLE_ONLY` 默认模式下拦截越过挂载层的无据猜测与表外硬件编造。
    - 产出 `offending_sentences: list[str]` 精确违规单句列表，支撑 OPT-05 单句手术刀精准微修与降级。
    """
    text = str(draft_text or "")
    q_str = str(question or "")
    raw_claims = _coerce_claims_list(claims)
    allow_raw_ref_compare = is_explicit_raw_vs_clean_comparison_question(q_str)

    # 剥离 SUPERSEDED_TAINTED 与裸算术 AVG(dBm) 条目至红线 A 黑名单，仅保留 ACTIVE 条目进入 ActiveStatLedger；
    # 方案 B：若用户显式要求对比未清洗与清洗后，则将非 AVG(dBm) 的 SUPERSEDED_TAINTED 保留为带警示标注的参考条目
    active_claims: list[VerifiedClaim] = []
    tainted_vals: list[tuple[float, str, bool]] = []
    for item in forbidden_tainted_values or []:
        if isinstance(item, dict) and isinstance(item.get("value"), (int, float)) and not isinstance(item.get("value"), bool):
            reason_s = str(item.get("reason") or "历史污染统计值")
            exact_flag = bool(item.get("exact")) or ("crnti" in reason_s.lower())
            is_arith_dbm = "avg(" in reason_s.lower() or "算术" in reason_s
            if not allow_raw_ref_compare or exact_flag or is_arith_dbm:
                tainted_vals.append((float(item["value"]), reason_s, exact_flag))
        elif isinstance(item, (int, float)) and not isinstance(item, bool):
            if not allow_raw_ref_compare:
                tainted_vals.append((float(item), "历史污染统计值", False))

    for c in raw_claims:
        st = str(getattr(c, "status", "ACTIVE") or "ACTIVE").upper()
        if _is_bare_arithmetic_dbm_claim(c):
            if isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
                tainted_vals.append((float(c.value), f"裸算术 AVG(dBm) 违规功率均值 {c.claim_text or c.claim_id}", False))
            continue
        if st == "SUPERSEDED_TAINTED":
            if allow_raw_ref_compare:
                active_claims.append(c)
            elif isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
                tainted_vals.append((float(c.value), f"已作废脏统计 {c.claim_text or c.claim_id}", False))
            continue
        active_claims.append(c)

    claim_map = {c.claim_id: c for c in active_claims}
    entity_buckets = _normalize_entity_buckets(queried_entities)
    question_nums = {m.group(0) for m in re.finditer(r"\d+(?:\.\d+)?", q_str)}
    question_hms = set(re.findall(r"\b\d{1,2}:\d{2}:\d{2}\b", q_str))

    errors: list[str] = []
    diagnostics: list[dict[str, Any]] = []
    bare_number_tokens: list[str] = []
    invalid_claim_tags: list[str] = []
    invalid_claim_ids: list[str] = []
    polarity_errors: list[str] = []

    def _add_diag(
        error_kind: str,
        offending: str,
        start: int,
        end: int,
        err_msg: str,
        fix_msg: str,
        cands: list[str] | None = None,
    ) -> None:
        errors.append(err_msg)
        sent_text, sent_s, sent_e = _extract_sentence_span(text, start, end)
        diagnostics.append(
            {
                "target_field": target_field,
                "error_kind": error_kind,
                "redline": _DIAG_REDLINE_MAP.get(error_kind, "B"),
                "offending_token": offending,
                "offending_sentence": sent_text,
                "sentence_span": [sent_s, sent_e],
                "context_snippet": text[max(0, start - 18) : min(len(text), end + 18)].strip(),
                "candidate_claims": list(cands or []),
                "fix_instruction": fix_msg,
            }
        )

    # 兼容处理传统 {{claim:id}} 标签（如存在）
    for m in _CLAIM_TAG_RE.finditer(text):
        cid = m.group(1)
        if cid not in claim_map:
            tag_str = m.group(0)
            invalid_claim_tags.append(tag_str)
            invalid_claim_ids.append(cid)
            _add_diag(
                "UNDEFINED_CLAIM_TAG",
                tag_str,
                m.start(),
                m.end(),
                f"引用了未定义的 claim 标签: {tag_str}",
                f"请删除未定义标签 {tag_str}，直接用已核验的真实中文数值表述。",
            )
    if _CLAIM_TAG_RE.search(text):
        pol_e, _, pol_d = _check_directional_polarity(text, claim_map, target_field=target_field)
        polarity_errors.extend(pol_e)
        errors.extend(pol_e)
        diagnostics.extend(pol_d)

    # ------------------------------------------------------------------
    # Pass 1: ForbiddenTaintedValues 黑名单一票否决（先于任何白名单放行）
    # ------------------------------------------------------------------
    if tainted_vals:
        for m in _NUMBER_TOKEN_RE.finditer(text):
            nv = float(m.group(1))
            is_pct = m.group(2) == "%"
            for tv, treason, exact_only in tainted_vals:
                matched_tainted = (
                    (not is_pct and abs(nv - tv) <= 1e-6)
                    if exact_only
                    else _numbers_match(nv, tv, is_pct_token=is_pct)
                )
                if matched_tainted:
                    bare_number_tokens.append(m.group(0))
                    fix_msg = (
                        f"请立即删除被排除项 {m.group(0)!r}（{treason}），严禁在报告中提及或解释该被排除编号。"
                        if exact_only
                        else f"请立即删除污染均值 {m.group(0)!r}（即使作为清洗前对比也不得写出），仅保留清洗后的活跃真值。"
                    )
                    _add_diag(
                        "FORBIDDEN_TAINTED_VALUE",
                        m.group(0),
                        m.start(),
                        m.end(),
                        f"命中已作废污染黑名单数值 {m.group(0)!r}（{treason}），严禁在报告中输出",
                        fix_msg,
                    )
                    break

    # ------------------------------------------------------------------
    # Pass 2: 词法语境绑定的分桶实体白名单放行 + 虚假 CRNTI/cell_key 拦截 + 抗计数词伪装
    # ------------------------------------------------------------------
    masked_chars = list(_mask_with_spaces(_CLAIM_TAG_RE, text))

    def _mask_span(s_idx: int, e_idx: int) -> None:
        for pos in range(max(0, s_idx), min(len(masked_chars), e_idx)):
            masked_chars[pos] = " "

    # 2a) 协议固定标签、无害结构/修辞枚举、domain_facts 与原问句字面量掩码
    _sym14_biz_prefix_re = re.compile(r"(?:涉及|命中|仅有|异常|发生|出现|共涉及|实测)\s*$")
    for pat in (
        *build_contextual_domain_fact_patterns(domain_fact_texts),
        *build_question_literal_exempt_patterns(question),
        *_V3_SAFE_PROTOCOL_PATTERNS,
    ):
        for m in pat.finditer(text):
            # 防止掩码前紧跟计数动词（仅限前置计数形式如 "影响 3 个小区" / "共 3 流"，严禁误杀后置实体标识如 "出现流 2/3"）或后紧跟统计计数词
            prefix_ctx = text[max(0, m.start() - 10) : m.start()]
            suffix_ctx = text[m.end() : min(len(text), m.end() + 10)]
            if _V3_STAT_COUNT_PREFIX_RE.search(prefix_ctx) and _V3_PREFIX_COUNT_FORM_RE.match(m.group(0)):
                continue
            if "符号" in m.group(0) and "14" in m.group(0) and _sym14_biz_prefix_re.search(prefix_ctx):
                continue
            if _V3_STAT_COUNT_SUFFIX_RE.match(suffix_ctx) and not (
                m.group(0).lower().endswith(("ghz", "mhz", "khz", "g", "m", "t4r", "r", "d"))
                or re.match(r"^(?:top|p(?:05|10|25|50|75|90|95|99)|5g|l[123]|tlv)", m.group(0), re.IGNORECASE)
            ):
                continue
            _mask_span(m.start(), m.end())

    # 2a-ii) V-73: 真值校验型 p < alpha 显著性核验（严禁盲目豁免，必须与 ActiveStatLedger 中真实 p_value/mw_p/ks_p 核对）
    ledger_p_vals: list[float] = []
    for c in active_claims:
        if isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
            pv = float(c.value)
            if 0.0 <= pv <= 1.0:
                p_sig = f"{c.metric_path or ''} {c.claim_text or ''} {c.claim_id or ''}"
                if _V3_PVALUE_CLAIM_KEY_RE.search(p_sig):
                    ledger_p_vals.append(pv)
    for mpv in _V3_PVALUE_CMP_RE.finditer(text):
        op_raw = mpv.group("op")
        alpha_str = mpv.group("alpha")
        try:
            alpha_val = float(alpha_str)
        except ValueError:
            continue
        p_truth_ok = False
        if ledger_p_vals:
            if op_raw in ("<", "＜", "小于", "低于"):
                p_truth_ok = any(pv < alpha_val for pv in ledger_p_vals)
            elif op_raw in ("<=", "≤"):
                p_truth_ok = any(pv <= alpha_val + 1e-12 for pv in ledger_p_vals)
            elif op_raw in (">", "＞", "大于", "高于"):
                p_truth_ok = any(pv > alpha_val for pv in ledger_p_vals)
            elif op_raw in (">=", "≥"):
                p_truth_ok = any(pv >= alpha_val - 1e-12 for pv in ledger_p_vals)
        if p_truth_ok:
            _mask_span(mpv.start(), mpv.end())
        else:
            bare_number_tokens.append(alpha_str)
            p_preview = [f"p={pv:g}" for pv in ledger_p_vals[:4]]
            _add_diag(
                "UNVERIFIED_STAT_NUMBER",
                mpv.group(0),
                mpv.start(),
                mpv.end(),
                f"显著性表述 {mpv.group(0)!r} 未得到活跃账本实测 P 值支撑（账本 P 值：{p_preview or '无'}）",
                f"请删除或修正无据/矛盾的显著性表述 {mpv.group(0)!r}，严格依据引擎实测 P 值（{', '.join(p_preview) or '未执行显著性检验'}）陈述。",
                p_preview,
            )
            _mask_span(mpv.start(), mpv.end())

    # 2a-iii) V-78 (TA2): 真值校验型样本量比较表达式（N<10 / N>=20 等），严禁把 10 条误标为 N<10
    ledger_sample_sizes: list[int] = []
    for c in active_claims:
        ss_c = getattr(c, "sample_size", None)
        if isinstance(ss_c, int) and not isinstance(ss_c, bool) and ss_c > 0:
            ledger_sample_sizes.append(int(ss_c))
        elif _is_count_claim(c) and isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
            cv_f = float(c.value)
            if cv_f > 0 and cv_f.is_integer():
                ledger_sample_sizes.append(int(cv_f))

    def _cmp_sample_n(val: int, op: str, thresh: int) -> bool:
        if op in ("<", "＜"):
            return val < thresh
        if op in ("<=", "≤"):
            return val <= thresh
        if op in (">", "＞"):
            return val > thresh
        return val >= thresh

    def _extract_adj_sample_ns(snippet: str) -> list[int]:
        out_ns: list[int] = []
        for ma in _V3_ADJ_SAMPLE_COUNT_RE.finditer(snippet):
            raw_n = ma.group("n1") or ma.group("n2") or ma.group("n3")
            if raw_n and raw_n.isdigit():
                out_ns.append(int(raw_n))
        return out_ns

    for mn in _V3_SAMPLE_N_CMP_RE.finditer(text):
        if not "".join(masked_chars[mn.start() : mn.end()]).strip():
            continue
        op_n = mn.group("op")
        thresh_n = int(mn.group("thresh"))
        sent_txt, sent_s, sent_e = _extract_sentence_span(text, mn.start(), mn.end())
        tight_ctx = text[max(sent_s, mn.start() - 36) : min(sent_e, mn.end() + 24)]
        adj_ns = _extract_adj_sample_ns(tight_ctx)
        is_filter_ctx = bool(_V3_SAMPLE_N_FILTER_CTX_RE.search(sent_txt))
        if not adj_ns and not is_filter_ctx:
            adj_ns = _extract_adj_sample_ns(sent_txt)

        n_truth_ok = True
        contradict_desc = ""
        if adj_ns:
            if not any(_cmp_sample_n(nv, op_n, thresh_n) for nv in adj_ns):
                n_truth_ok = False
                contradict_desc = f"与相邻声明样本量 N={adj_ns[-1]} 矛盾（{adj_ns[-1]} 不满足 {op_n} {thresh_n}）"
        elif not is_filter_ctx and op_n in ("<", "＜", "<=", "≤") and ledger_sample_sizes:
            if not any(_cmp_sample_n(nv, op_n, thresh_n) for nv in ledger_sample_sizes):
                n_truth_ok = False
                contradict_desc = f"与活跃账本实测样本量不符（账本最小 N={min(ledger_sample_sizes)}，无分组满足 {op_n} {thresh_n}）"

        if n_truth_ok:
            _mask_span(mn.start(), mn.end())
        else:
            bare_number_tokens.append(mn.group("thresh"))
            _add_diag(
                "UNVERIFIED_STAT_NUMBER",
                mn.group(0),
                mn.start(),
                mn.end(),
                f"样本量不等式表述 {mn.group(0)!r} 数值矛盾：{contradict_desc}",
                f"请删除或更正矛盾的样本量标签 {mn.group(0)!r}（{contradict_desc}），严格按真实样本量表述。",
            )
            _mask_span(mn.start(), mn.end())

    # 2b) 原生墙钟 HH:MM:SS（含亚秒 HH:MM:SS.mmm）与合法起止墙钟跨度放行（关闭空桶绕过）
    hms_bucket = entity_buckets.get("wall_time_hms") or set()
    hms_bucket_padded = {":".join(p.zfill(2) for p in h.split(":")) for h in hms_bucket}
    question_hms_padded = {":".join(p.zfill(2) for p in h.split(":")) for h in question_hms}
    for mh in re.finditer(r"\b(\d{1,2}:\d{2}:\d{2})(?:\.\d{1,3})?\b", text):
        hms_val = mh.group(1)
        hms_pad = ":".join(p.zfill(2) for p in hms_val.split(":"))
        if (
            hms_val in hms_bucket
            or hms_pad in hms_bucket_padded
            or hms_val in question_hms
            or hms_pad in question_hms_padded
        ):
            _mask_span(mh.start(), mh.end())
    # 也放行不含秒的短时间窗 HH:MM（仅当存在于问句或某非空 wall_time_hms 前缀）
    for mhm in re.finditer(r"(?<![:\d])\b(\d{1,2}:\d{2})\b(?!:\d)", text):
        hm = mhm.group(1)
        hm_pad = ":".join(p.zfill(2) for p in hm.split(":"))
        if hm in q_str or hm_pad in q_str or any(h.startswith(hm) or h.startswith(hm_pad) for h in hms_bucket_padded):
            _mask_span(mhm.start(), mhm.end())
    # OPT-05: 放行由合法起止墙钟自然算术推得的窗口跨度（如 01:33:48 至 01:33:56（共 9 秒窗口））
    _mask_valid_wall_clock_spans(text, hms_bucket_padded, question_hms_padded, _mask_span)
    # V-73: 当锚点/账本 wall_time_hms 跨度 <= 1 秒或存在 periodic.* 帧内周期断言时，
    # 仅放行显式观测窗范围短语（"1 秒观测窗" / "1 秒内周期" / "1s 窗" / "1 秒内"），严禁放行持续时长表述（如 "跌落持续 1 秒"）
    _has_periodic_claim = any("periodic." in str(c.metric_path or "").lower() for c in active_claims)
    if _is_subsecond_or_1sec_hms_bucket(hms_bucket) or _has_periodic_claim:
        _dur_prefix_re = re.compile(r"(?:持续|延续|维持|长达|耗时|历时|间隔)\s*$")
        for m1s in re.finditer(
            r"(?<![A-Za-z0-9_.+\-])1\s*(?:秒|s)\s*(?:观测窗|内周期|时间窗|窗口|短窗|窗|内|区间|期间|级)(?![A-Za-z0-9_])",
            text,
            re.IGNORECASE,
        ):
            prev_1s = text[max(0, m1s.start() - 10) : m1s.start()]
            if _dur_prefix_re.search(prev_1s):
                continue
            _mask_span(m1s.start(), m1s.end())

    # 2c) CRNTI / 用户编号严格校验（支持正文语境 + Markdown 表格列）：
    #     在 queried_entities['crnti'] 中 -> 放行；未在桶中且未在问句中 -> 100% 拦截 FABRICATED_ENTITY_ID！
    crnti_bucket = entity_buckets.get("crnti") or set()
    claim_str_vals = {str(int(c.value)) if isinstance(c.value, float) and c.value.is_integer() else str(c.value) for c in active_claims if c.value is not None}

    def _verify_crnti_token(num_s: str, s_pos: int, e_pos: int) -> None:
        # 若后紧跟统计计数词（如 "15 个用户" / "15 个"），它不是 CRNTI 实体 ID，交由 Pass 3 统计账本核验！
        tail_ctx = text[e_pos : min(len(text), e_pos + 8)]
        if _V3_STAT_COUNT_SUFFIX_RE.match(tail_ctx) or _V3_STAT_COUNT_PREFIX_RE.search(text[max(0, s_pos - 8) : s_pos]):
            return
        if num_s in crnti_bucket or num_s in question_nums or num_s in claim_str_vals:
            _mask_span(s_pos, e_pos)
        elif crnti_bucket or (len(num_s) >= 4):
            bare_number_tokens.append(num_s)
            _add_diag(
                "FABRICATED_ENTITY_ID",
                num_s,
                s_pos,
                e_pos,
                f"引用了未在本次查询结果集中出现的虚假用户/CRNTI 编号: {num_s!r}",
                f"用户编号 {num_s!r} 不在本次查询结果集中（真实查出：{sorted(crnti_bucket)[:8]}），请删除或替换为真实查出的 CRNTI。",
                sorted(crnti_bucket)[:8],
            )
            _mask_span(s_pos, e_pos)

    for mc in _V3_CRNTI_CTX_RE.finditer(text):
        seg = mc.group(1)
        seg_start = mc.start(1)
        # 屏蔽括号内指标附注（如 "（BLER 34.2%）"），确保括号内统计数值仍交由 Pass 3 ActiveStatLedger 核验
        seg_no_parens = _mask_with_spaces(re.compile(r"[（(][^）)\n]{1,36}[）)]"), seg)
        for dm in re.finditer(r"(?<![.\-+\d])(\d{3,7})(?![.\d])", seg_no_parens):
            _verify_crnti_token(dm.group(1), seg_start + dm.start(1), seg_start + dm.end(1))

    for s_pos, e_pos, num_s in _collect_table_crnti_spans(text):
        # 避免与正文正则重复报错
        if "".join(masked_chars[s_pos:e_pos]).strip():
            _verify_crnti_token(num_s, s_pos, e_pos)

    # 2c-ii) 若查询结果已真实查出具体 CRNTI（4~7 位），允许在正文中无紧邻 "crnti/用户" 前缀时自然复述（如 "41001 与 41002"），
    # 严禁放行携带统计单位/计数词或未在 crnti_bucket 中的任意数字（不削弱虚假 CRNTI 拦截）。
    if crnti_bucket:
        residual_after_2c = "".join(masked_chars)
        for md in re.finditer(r"(?<![A-Za-z0-9_.+\-])(\d{4,7})(?![A-Za-z0-9_.])", residual_after_2c):
            tok_cr = md.group(1)
            if tok_cr not in crnti_bucket:
                continue
            c_s, c_e = md.start(1), md.end(1)
            tail_ctx = text[c_e : min(len(text), c_e + 10)]
            prev_ctx = text[max(0, c_s - 10) : c_s]
            if (
                _STAT_METRIC_UNIT_GUARD_RE.match(tail_ctx)
                or _V3_STAT_COUNT_SUFFIX_RE.match(tail_ctx)
                or _V3_STAT_COUNT_PREFIX_RE.search(prev_ctx)
            ):
                continue
            _mask_span(c_s, c_e)

    # 2d) 前置小区实体编号（101小区 / 101号小区 / 1_101小区），严格区分 "3个小区" / "影响 3 小区"，并关闭空桶绕过
    cell_bucket = entity_buckets.get("cell_key") or set()
    for mcell in _V3_CELL_PREFIX_ENTITY_RE.finditer(text):
        cid_txt = mcell.group(1)
        prefix_ctx = text[max(0, mcell.start() - 10) : mcell.start()]
        if _V3_STAT_COUNT_PREFIX_RE.search(prefix_ctx):
            # 例如 "影响 3 小区" / "共 3 小区" -> 统计计数，严禁豁免！
            continue
        if (
            cid_txt in cell_bucket
            or cid_txt in question_nums
            or (bool(q_str) and cid_txt in q_str)
            or any(cid_txt in str(c.claim_text or "") for c in active_claims)
        ):
            _mask_span(mcell.start(), mcell.end())
        else:
            bare_number_tokens.append(cid_txt)
            _add_diag(
                "FABRICATED_ENTITY_ID",
                cid_txt,
                mcell.start(1),
                mcell.end(1),
                f"引用了未在本次查询结果集或问句中出现的小区标识: {mcell.group(0)!r}",
                f"小区标识 {cid_txt!r} 不在本次查询结果集中（真实查出：{sorted(cell_bucket)[:8]}），请删除或替换为真实小区标识。",
                sorted(cell_bucket)[:8],
            )
            _mask_span(mcell.start(), mcell.end())

    # 2e) cell_key 下划线复合形式（如 101_1 / 1_101 / 302_2），严格校验非空桶、原问句或活跃 Claim 标签
    #     注意 `_NUMBER_TOKEN_RE` 将 `_` 视为词字符不会扫描 `101_1`，故未命中白名单时须在此显式拦截！
    for mck in re.finditer(r"(?<![A-Za-z0-9_])(\d+_\d+)(?![A-Za-z0-9_])", text):
        if not "".join(masked_chars[mck.start() : mck.end()]).strip():
            continue
        ck_val = mck.group(1)
        if (
            ck_val in cell_bucket
            or (bool(q_str) and ck_val in q_str)
            or any(ck_val in str(c.claim_text or "") for c in active_claims)
        ):
            _mask_span(mck.start(), mck.end())
        else:
            bare_number_tokens.append(ck_val)
            _add_diag(
                "FABRICATED_ENTITY_ID",
                ck_val,
                mck.start(),
                mck.end(),
                f"引用了未在本次查询结果集或问句中出现的小区标识 cell_key: {ck_val!r}",
                f"小区标识 {ck_val!r} 不在本次查询结果集中（真实查出：{sorted(cell_bucket)[:8]}），请删除或替换为真实小区标识。",
                sorted(cell_bucket)[:8],
            )
            _mask_span(mck.start(), mck.end())

    # 2f) 其他分桶后置实体标识（resourceId / SFN / radio_slot / slot_in_frame / bwpId / symIdx / ktcIdx / AMBR / TTI / file_row_id）
    # 严格要求命中非空实体桶、原问句或工作区/账本元数据；对严格离散实体桶未命中时立即拒签 FABRICATED_ENTITY_ID 并掩码，防落入 Pass 3b 碰瓷 0。
    meta_discrete_buckets: dict[str, set[str]] = {k: set() for k in _V3_STRICT_DISCRETE_ENTITY_BUCKETS}
    _meta_texts: list[str] = [
        f"{c.metric_path or ''} {c.claim_text or ''}" for c in active_claims
    ]
    _meta_texts.extend(_extract_active_domain_fact_strings(domain_fact_texts))
    _tag_kind_to_bucket = {"sym": "symIdx", "resource": "resourceId", "bwp": "bwpId", "ktc": "ktcIdx"}
    for _mt in _meta_texts:
        if not _mt:
            continue
        for _tk, _tv in _extract_group_entity_tags(_mt):
            _tb = _tag_kind_to_bucket.get(_tk)
            if _tb:
                meta_discrete_buckets[_tb].add(_tv)
        for _mbn, _mpat in _V3_TYPED_ENTITY_PATTERNS:
            if _mbn not in _V3_STRICT_DISCRETE_ENTITY_BUCKETS:
                continue
            for _mme in _mpat.finditer(_mt):
                for _mdm in re.finditer(r"\d+", _mme.group(1)):
                    meta_discrete_buckets[_mbn].add(_mdm.group(0))

    def _is_followed_by_stat_metric(end_pos: int) -> bool:
        nl = text.find("\n", end_pos)
        lim = min(len(text), nl if nl >= 0 else len(text), end_pos + 48)
        seg_after = re.split(r"[。；;]", text[end_pos:lim], maxsplit=1)[0]
        return bool(_V3_FOLLOWED_BY_STAT_METRIC_RE.search(seg_after))

    def _extract_orig_entity_label(full_match: re.Match[str], default_bucket: str) -> str:
        head = full_match.group(0)[: max(0, full_match.start(1) - full_match.start())]
        m_kw = re.search(r"(ueSymPos|symIdx|resourceId|res_id|bwpId|BWP|ktcIdx|ktcType|combIdx|符号|资源|端口|梳齿)", head, re.IGNORECASE)
        return m_kw.group(1) if m_kw else default_bucket

    for bucket_name, pat in _V3_TYPED_ENTITY_PATTERNS:
        bset = _get_entity_bucket_values(entity_buckets, bucket_name)
        meta_bset = meta_discrete_buckets.get(bucket_name, set())
        is_strict_bucket = bucket_name in _V3_STRICT_DISCRETE_ENTITY_BUCKETS
        for me in pat.finditer(text):
            val_group = me.group(1)
            g_start = me.start(1)
            orig_lbl = _extract_orig_entity_label(me, bucket_name) if is_strict_bucket else bucket_name
            for dm in re.finditer(r"(?:\d+_)?\d+(?:\.\d+)?", val_group):
                d_s = g_start + dm.start()
                d_e = g_start + dm.end()
                if not "".join(masked_chars[d_s:d_e]).strip():
                    continue
                tok_val = dm.group(0)
                tail_ctx = text[d_e : min(len(text), d_e + 10)]
                # 严禁放行携带统计单位或统计计数词（如 "3 次" / "15 个用户" / "10 dB"）的数字！
                if _STAT_METRIC_UNIT_GUARD_RE.match(tail_ctx) or _V3_STAT_COUNT_SUFFIX_RE.match(tail_ctx):
                    continue
                if tok_val in bset or tok_val in question_nums or tok_val in meta_bset:
                    _mask_span(d_s, d_e)
                elif is_strict_bucket and (bool(bset) or _is_followed_by_stat_metric(d_e)):
                    bare_number_tokens.append(tok_val)
                    _add_diag(
                        "FABRICATED_ENTITY_ID",
                        tok_val,
                        d_s,
                        d_e,
                        f"引用了未在本次查询结果集或问句中出现的离散实体标识 {orig_lbl}={tok_val!r}",
                        f"实体标识 {orig_lbl}={tok_val!r} 不在本次查询结果集中（真实查出：{sorted(bset)[:8]}），请删除或替换为真实 {orig_lbl} 取值。",
                        sorted(bset)[:8],
                    )
                    _mask_span(d_s, d_e)

    # 2f-i) 前置序数型实体编号（第 12 符号 / 第 7 时隙 / 第 0 资源 / 第 151 帧）与 "分组取值=12, 13"：
    # 严格按对应实体桶（或问句字面量）核对，绝不盲目放行未查出的编造编号！
    for bucket_name, pat in _V3_PREFIX_ORDINAL_ENTITY_PATTERNS:
        bset = _get_entity_bucket_values(entity_buckets, bucket_name)
        meta_bset = meta_discrete_buckets.get(bucket_name, set())
        is_strict_bucket = bucket_name in _V3_STRICT_DISCRETE_ENTITY_BUCKETS
        if not bset and not question_nums and not meta_bset and not is_strict_bucket:
            continue
        for me in pat.finditer(text):
            val_group = me.group(1)
            g_start = me.start(1)
            for dm in re.finditer(r"\d+", val_group):
                d_s = g_start + dm.start()
                d_e = g_start + dm.end()
                if not "".join(masked_chars[d_s:d_e]).strip():
                    continue
                tok_val = dm.group(0)
                if tok_val in bset or tok_val in question_nums or tok_val in meta_bset:
                    _mask_span(d_s, d_e)
                elif is_strict_bucket and (bool(bset) or _is_followed_by_stat_metric(me.end())):
                    bare_number_tokens.append(tok_val)
                    _add_diag(
                        "FABRICATED_ENTITY_ID",
                        tok_val,
                        d_s,
                        d_e,
                        f"引用了未在本次查询结果集或问句中出现的离散实体编号 {me.group(0)!r}",
                        f"实体编号 {tok_val!r} 不在本次查询结果集中（真实查出：{sorted(bset)[:8]}），请删除或替换为真实 {bucket_name} 取值。",
                        sorted(bset)[:8],
                    )
                    _mask_span(d_s, d_e)

    _periodic_entity_union: set[str] = set()
    for _p_bk in ("symIdx", "ueSymPos", "uesympos", "slot_in_frame", "radio_slot", "slot_coord", "resourceId", "bwpId", "ktcIdx", "frmNum"):
        _periodic_entity_union |= entity_buckets.get(_p_bk) or set()
    if _periodic_entity_union:
        for mgv in _V3_GROUP_VALUE_ENTITY_RE.finditer(text):
            val_group = mgv.group(1)
            g_start = mgv.start(1)
            for dm in re.finditer(r"\d+", val_group):
                d_s = g_start + dm.start()
                d_e = g_start + dm.end()
                tok_val = dm.group(0)
                tail_ctx = text[d_e : min(len(text), d_e + 10)]
                if _STAT_METRIC_UNIT_GUARD_RE.match(tail_ctx) or _V3_STAT_COUNT_SUFFIX_RE.match(tail_ctx):
                    continue
                if tok_val in _periodic_entity_union:
                    _mask_span(d_s, d_e)

    # 2f-ii) 结构化空口网格基数严格核对（如 "2 个 Slot" / "2 个时隙" / "2 个符号" / "2 个资源"）：
    # 仅当 queried_entities 对应桶非空且去重基数与文本声明整数完全相等时放行（杜绝编造 "4 个符号" 冒充真实 2 个符号！）
    # V-72: 优先使用 slot_in_frame 桶，并在仅查出未折叠跨帧 radio_slot（>20 个值）时按稀疏帧内余数回退计算时隙基数。
    _allowed_slot_counts: set[int] = set()
    _sif_set = entity_buckets.get("slot_in_frame") or set()
    _sc_set = entity_buckets.get("slot_coord") or set()
    _rs_set = entity_buckets.get("radio_slot") or set()
    if 1 <= len(_sif_set) <= 20:
        _allowed_slot_counts.add(len(_sif_set))
    elif 1 <= len(_sc_set) <= 20:
        _allowed_slot_counts.add(len(_sc_set))
    if 1 <= len(_rs_set) <= 20:
        _allowed_slot_counts.add(len(_rs_set))
    elif len(_rs_set) > 20:
        _rs_ints = [int(v) for v in _rs_set if v.isdigit()]
        if _rs_ints:
            _mod20 = {v % 20 for v in _rs_ints}
            if 1 <= len(_mod20) <= 10:
                _allowed_slot_counts.add(len(_mod20))
            _mod10 = {v % 10 for v in _rs_ints}
            if 1 <= len(_mod10) <= 5 and len(_mod20) == 2 * len(_mod10):
                _allowed_slot_counts.add(len(_mod10))
    if _allowed_slot_counts:
        _slot_grid_pat = re.compile(r"(?<![A-Za-z0-9_.+\-])(\d{1,2})\s*(?:个)?\s*(?:Slot|时隙)(?![A-Za-z0-9_])", re.IGNORECASE)
        for mg in _slot_grid_pat.finditer(text):
            if int(mg.group(1)) in _allowed_slot_counts:
                _mask_span(mg.start(1), mg.end(1))

    for _grid_bucket, _grid_max, _grid_pat in (
        ("symIdx", 14, re.compile(r"(?<![A-Za-z0-9_.+\-])(\d{1,2})\s*(?:个)?\s*(?:符号|sym(?:bol)?s?)(?![A-Za-z0-9_])", re.IGNORECASE)),
        ("resourceId", 16, re.compile(r"(?<![A-Za-z0-9_.+\-])(\d{1,2})\s*(?:个)?\s*(?:资源|resource(?:Id)?s?)(?![A-Za-z0-9_])", re.IGNORECASE)),
    ):
        gbset = _get_entity_bucket_values(entity_buckets, _grid_bucket)
        if 1 <= len(gbset) <= _grid_max:
            for mg in _grid_pat.finditer(text):
                if int(mg.group(1)) == len(gbset):
                    _mask_span(mg.start(1), mg.end(1))

    # 2g) Markdown 表格中非 CRNTI 实体坐标列（小区/resourceId/bwpId/symIdx/ktcIdx/AMBR/SFN/时隙）严格分桶放行（关闭空桶绕过）
    for tb_bucket, tb_s, tb_e, tb_val in _collect_table_typed_entity_spans(text):
        if not "".join(masked_chars[tb_s:tb_e]).strip():
            continue
        bset = _get_entity_bucket_values(entity_buckets, tb_bucket)
        if tb_val in bset or tb_val in question_nums or (tb_bucket == "cell_key" and bool(q_str) and tb_val in q_str):
            _mask_span(tb_s, tb_e)

    # ------------------------------------------------------------------
    # Pass 3: ActiveStatLedger + 小分组同列差值 + 自然中文极性核验
    # ------------------------------------------------------------------
    stat_ledger: list[tuple[float, str, str]] = []
    for c in active_claims:
        if isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
            stat_ledger.append((float(c.value), str(c.unit or ""), c.claim_text or c.claim_id))
        if isinstance(c.sample_size, int) and not isinstance(c.sample_size, bool) and c.sample_size > 0:
            stat_ledger.append((float(c.sample_size), "条", f"{c.claim_text} 样本量"))

    delta_records: list[dict[str, Any]] = []
    for d in auto_derived_deltas or []:
        if not isinstance(d, dict):
            continue
        sd_val = d.get("signed_delta")
        ad_val = d.get("abs_delta")
        d_unit = str(d.get("unit") or "")
        col_nm = str(d.get("column") or "")
        if isinstance(sd_val, (int, float)) and not isinstance(sd_val, bool):
            stat_ledger.append((float(sd_val), d_unit, f"{col_nm} 差值"))
        if isinstance(ad_val, (int, float)) and not isinstance(ad_val, bool):
            stat_ledger.append((float(ad_val), d_unit, f"{col_nm} 绝对差值"))
        delta_records.append(d)

    # 也收录从 active_claims 推得的同列有序差值（供自然文本极性核验 V3-NEG-04 使用）
    signed_claim_deltas: list[tuple[float, str, str]] = []
    for c in active_claims:
        if isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
            mp_low = str(c.metric_path or "").lower()
            lbl_low = str(c.claim_text or "").lower()
            if (
                _SIGNED_DELTA_PATH_RE.search(c.metric_path or "")
                or "delta" in mp_low
                or "diff" in mp_low
                or "变化" in lbl_low
                or "差值" in lbl_low
            ):
                signed_claim_deltas.append((float(c.value), str(c.unit or ""), f"{c.metric_path} {c.claim_text}"))

    _METRIC_FAMILY_RES: tuple[tuple[str, re.Pattern[str]], ...] = (
        ("rsrp", re.compile(r"(?:usrrsrp|portfreqrsrp|rsrp|接收功率)", re.IGNORECASE)),
        ("ni", re.compile(r"(?:srsueni|(?<![a-z])ni(?![a-z])|底噪|干扰)", re.IGNORECASE)),
        ("bfgain", re.compile(r"(?:instbfsinrgain|bfgain|赋形增益|波束增益)", re.IGNORECASE)),
        ("sinr", re.compile(r"(?:presinr|postsinr|sinr|信噪比)", re.IGNORECASE)),
        ("ta", re.compile(r"(?:tavalue|(?<![a-z])ta(?![a-z])|时间提前)", re.IGNORECASE)),
        ("mcs", re.compile(r"(?:mcs)", re.IGNORECASE)),
        ("bler", re.compile(r"(?:bler|nack|误块)", re.IGNORECASE)),
        ("rank", re.compile(r"(?:schrank|surank|rank|流数)", re.IGNORECASE)),
        ("se", re.compile(r"(?:byte_per_rb|(?<![a-z])se(?![a-z])|谱效)", re.IGNORECASE)),
        ("tpt", re.compile(r"(?:tpt|throughput|吞吐)", re.IGNORECASE)),
        ("rho", re.compile(r"(?:chereliarho|可靠性)", re.IGNORECASE)),
        ("delay", re.compile(r"(?:tmdelay|时延)", re.IGNORECASE)),
    )

    def _extract_metric_families(s: str) -> set[str]:
        return {fam for fam, pat in _METRIC_FAMILY_RES if pat.search(s)}

    # 3a) 自然中文方向极性核验（拦截自相矛盾与与账本有符号差值/起止对反序的伪装下降/上升）
    def _check_prose_transition(
        m: re.Match[str],
        *,
        claimed_dir: Literal["DECREASE", "INCREASE"],
    ) -> None:
        va = float(m.group(1))
        vb = float(m.group(3))
        prose_unit = str(m.group(2) or m.group(4) or "").strip()
        span_ctx = text[max(0, m.start() - 32) : min(len(text), m.end() + 16)]
        # 1. 字面数值自相矛盾（如 "从 13.4 下降至 24.1"）
        if claimed_dir == "DECREASE" and vb > va + 1e-6:
            msg = f"方向极性反转: {m.group(0)!r} 写为下降，但数值实为由 {va:g} 上升至 {vb:g}"
            polarity_errors.append(msg)
            _add_diag(
                "DIRECTIONAL_POLARITY_REVERSAL",
                m.group(0),
                m.start(),
                m.end(),
                msg,
                f"请将 {m.group(0)!r} 更正为上升表述（由 {va:g} 上升至 {vb:g}）。",
            )
            return
        if claimed_dir == "INCREASE" and vb < va - 1e-6:
            msg = f"方向极性反转: {m.group(0)!r} 写为上升，但数值实为由 {va:g} 下降至 {vb:g}"
            polarity_errors.append(msg)
            _add_diag(
                "DIRECTIONAL_POLARITY_REVERSAL",
                m.group(0),
                m.start(),
                m.end(),
                msg,
                f"请将 {m.group(0)!r} 更正为下降表述（由 {va:g} 下降至 {vb:g}）。",
            )
            return

        # 2. 起止顺序颠倒核验（V3-NEG-04：账本实测 13.4 -> 24.1, delta=+10.7，草稿倒写成 "从 24.1 下降至 13.4"！）
        prose_diff = vb - va  # negative if DECREASE, positive if INCREASE
        ctx_fams = _extract_metric_families(span_ctx)

        # 先检查是否存在正向匹配的真实 delta（避免多指标并存时跨指标误报极性反转）
        for d in delta_records:
            d_va, d_vb, d_sd = d.get("val_a"), d.get("val_b"), d.get("signed_delta")
            if isinstance(d_va, (int, float)) and isinstance(d_vb, (int, float)) and isinstance(d_sd, (int, float)):
                if _numbers_match(va, float(d_va)) and _numbers_match(vb, float(d_vb)) and (float(d_sd) * prose_diff > 1e-6):
                    return
        for sd_v, sd_u, sd_lbl in signed_claim_deltas:
            if abs(sd_v) > 1e-6 and _numbers_match(abs(prose_diff), abs(sd_v)) and (sd_v * prose_diff > 1e-6):
                if _unit_compatible_for_v3(prose_unit, sd_u):
                    sd_fams = _extract_metric_families(sd_lbl)
                    if not ctx_fams or not sd_fams or bool(ctx_fams & sd_fams):
                        return

        reversed_hit = False
        actual_desc = ""
        for d in delta_records:
            if d.get("is_ordered_transition") is False:
                continue
            d_va = d.get("val_a")
            d_vb = d.get("val_b")
            d_sd = d.get("signed_delta")
            if isinstance(d_va, (int, float)) and isinstance(d_vb, (int, float)) and isinstance(d_sd, (int, float)):
                # 正好是起止值颠倒（d_va == vb 且 d_vb == va，且方向相反）
                if (
                    _numbers_match(va, float(d_vb))
                    and _numbers_match(vb, float(d_va))
                    and (float(d_sd) * prose_diff < -1e-6)
                ):
                    d_fams = _extract_metric_families(str(d.get("column") or ""))
                    if ctx_fams and d_fams and not (ctx_fams & d_fams):
                        continue
                    reversed_hit = True
                    actual_desc = f"由 {float(d_va):g} 变化至 {float(d_vb):g}（净变化 {float(d_sd):+g}{d.get('unit') or ''}）"
                    break
        if not reversed_hit:
            for sd_v, sd_u, sd_lbl in signed_claim_deltas:
                # 账本存在与 |va - vb| 匹配、单位兼容且非跨指标冲突的有符号差值，但符号与草稿宣称方向完全相反！
                if abs(sd_v) > 1e-6 and _numbers_match(abs(prose_diff), abs(sd_v)) and (sd_v * prose_diff < -1e-6):
                    if not _unit_compatible_for_v3(prose_unit, sd_u):
                        continue
                    sd_fams = _extract_metric_families(sd_lbl)
                    if ctx_fams and sd_fams and not (ctx_fams & sd_fams):
                        continue
                    reversed_hit = True
                    actual_desc = f"净变化为 {sd_v:+g}{sd_u}（与草稿所述方向相反）"
                    break

        if reversed_hit:
            msg = f"方向极性反转: {m.group(0)!r} 与引擎账本实测方向相反（实测 {actual_desc}）"
            polarity_errors.append(msg)
            _add_diag(
                "DIRECTIONAL_POLARITY_REVERSAL",
                m.group(0),
                m.start(),
                m.end(),
                msg,
                f"片段 {span_ctx!r} 颠倒了实测变化方向（真实为 {actual_desc}），请立即纠偏为真实方向。",
            )

    for mp_dec in _V3_PROSE_DECREASE_TRANS_RE.finditer(text):
        _check_prose_transition(mp_dec, claimed_dir="DECREASE")
    for mp_inc in _V3_PROSE_INCREASE_TRANS_RE.finditer(text):
        _check_prose_transition(mp_inc, claimed_dir="INCREASE")

    # 3b) 扫描剩余未掩码数字，必须全部命中 ActiveStatLedger（含自动预注册小分组差值与单位兼容核对）
    residual = "".join(masked_chars)
    exempt_set = set(_KNOWN_SENTINEL_CONSTANTS)
    unit_after_re = _V3_UNIT_AFTER_RE
    _neg_mag_prev_re = re.compile(
        r"(?:下降|降低|跌落|衰减|下滑|减少|回落|骤降|暴跌|降幅|跌幅|劣化|退化|掉底|掉了|落差|缩减|低|少|"
        r"差值|极差|波动|幅度|损失|代价|牺牲|缩水|净降|净变|净减|减少量|变化量|差额|绝对值|绝对|折损|下降幅度|下滑幅度)",
    )
    _neg_mag_tail_re = re.compile(r"^\s*(?:的)?(?:损失|代价|降幅|跌幅|差值|净降|缩水|折损)")
    _pos_verb_guard_re = re.compile(r"(?:上升|提升|增加|增长|提高|抬升|升高|上涨)\s*(?:了|达|约|至)?\s*$")
    _entity_hint_bucket_order: tuple[tuple[str, str], ...] = (
        ("symIdx", "symIdx"),
        ("ueSymPos", "ueSymPos"),
        ("slot_in_frame", "slot_in_frame"),
        ("resourceId", "resourceId"),
        ("bwpId", "bwpId"),
        ("ktcIdx", "ktcIdx"),
        ("frmNum", "SFN"),
        ("cell_key", "cell_key"),
        ("crnti", "crnti"),
        ("radio_slot", "slot_in_frame"),
    )
    _draft_prefers_symidx = bool(re.search(r"\bsymIdx\b", f"{text} {q_str}", re.IGNORECASE)) and not bool(
        re.search(r"\bueSymPos\b", f"{text} {q_str}", re.IGNORECASE)
    )

    _table_pct_unit_re = re.compile(r"[（(]\s*(?:%|pp|个?百分点)\s*[）)]", re.IGNORECASE)

    for m in _NUMBER_TOKEN_RE.finditer(residual):
        raw_tok = m.group(0)
        num_val = float(m.group(1))
        is_pct = m.group(2) == "%"
        tail_s = text[m.end() : min(len(text), m.end() + 14)]
        mu = unit_after_re.match(tail_s)
        tok_unit = "%" if is_pct else (mu.group(1) if mu else "")
        line_start = text.rfind("\n", 0, m.start()) + 1
        line_prefix = text[line_start : m.start()]
        is_table_row = line_prefix.lstrip().startswith("|")
        is_pct_or_pp = (
            is_pct
            or tok_unit.lower() in ("pp", "百分点", "个百分点")
            or (is_table_row and not tok_unit and bool(_table_pct_unit_re.search(line_prefix)))
        )

        if num_val in exempt_set and not _V3_STAT_COUNT_SUFFIX_RE.match(tail_s):
            continue

        matched = False
        local_ctx_3b = text[max(line_start, m.start() - 28) : min(len(text), m.end() + 16)]
        ctx_fams_3b = _extract_metric_families(local_ctx_3b)
        for lv, lu, lbl in stat_ledger:
            if not _unit_compatible_for_v3(tok_unit, lu):
                continue
            if _numbers_match(num_val, lv, is_pct_token=is_pct_or_pp, actual_unit=lu):
                matched = True
                break
            # 支持绝对值差值在带"下降/跌落/损失/代价/缩水"等减量词或表格行首后的自然正数书写（如 "下降了 7.21 dB" / "| 吞吐损失 | 3640.02 |" 匹配 signed_delta<0）
            # V-73: 严格校验单位与指标族兼容，防止跨指标族/跨物理量纲误匹配无符号负差值
            if num_val > 0 and lv < 0 and _numbers_match(-num_val, lv, is_pct_token=is_pct_or_pp, actual_unit=lu):
                if tok_unit and not lu and not is_pct_or_pp:
                    continue
                lbl_fams_3b = _extract_metric_families(lbl)
                if ctx_fams_3b and lbl_fams_3b and not (ctx_fams_3b & lbl_fams_3b):
                    continue
                immediate_prev = text[max(line_start, m.start() - 10) : m.start()]
                if not _pos_verb_guard_re.search(immediate_prev):
                    prev_ctx = text[max(line_start, m.start() - 28) : m.start()]
                    after_unit_pos = m.end() + (mu.end() if mu else 0)
                    after_unit_ctx = text[after_unit_pos : min(len(text), after_unit_pos + 12)]
                    if (
                        _neg_mag_prev_re.search(prev_ctx)
                        or (is_table_row and _neg_mag_prev_re.search(line_prefix))
                        or _neg_mag_tail_re.match(after_unit_ctx)
                    ):
                        matched = True
                        break
        if matched:
            continue

        bare_number_tokens.append(raw_tok)
        nearest_cands = sorted(
            stat_ledger,
            key=lambda item: (
                abs(item[0] - num_val),
                0 if _unit_compatible_for_v3(tok_unit, item[1]) else 1,
            ),
        )[:6]
        cand_preview = [f"{lbl}={lv:g}{lu}" for lv, lu, lbl in nearest_cands]

        # V-72 / REG1: 若未核验整数存在于 queried_entities 实体白名单桶中，给出格式纠偏提示（保持原列名 symIdx，绝不改写为 ueSymPos）
        matched_entity_hints: list[str] = []
        if not is_pct_or_pp and not tok_unit and num_val >= 0 and float(num_val).is_integer():
            int_s = str(int(num_val))
            seen_canons: set[str] = set()
            for bk_nm, canon_nm in _entity_hint_bucket_order:
                eff_canon = "symIdx" if (bk_nm == "ueSymPos" and _draft_prefers_symidx) else canon_nm
                dedup_key = "sym_family" if eff_canon in ("symIdx", "ueSymPos") else eff_canon
                if dedup_key in seen_canons:
                    continue
                bvals = entity_buckets.get(bk_nm) or set()
                if int_s in bvals:
                    seen_canons.add(dedup_key)
                    matched_entity_hints.append(f"{eff_canon}={int_s}")
                    if len(matched_entity_hints) >= 2:
                        break
        if matched_entity_hints:
            fix_instruction = (
                f"数值 {raw_tok!r} 存在于实体白名单中但缺少实体前缀，"
                f"若为实体编号请写为 {' / '.join(matched_entity_hints)}（请保留维度取值勿误删）；"
                f"若为统计值请替换为引擎实测值（候选：{', '.join(cand_preview[:4])}）。"
            )
        else:
            fix_instruction = (
                f"数值 {raw_tok!r} 未在活跃真值账本中存在，请删除该无据数值或替换为引擎实测值"
                f"（候选：{', '.join(cand_preview[:4])}）。"
            )

        _add_diag(
            "UNVERIFIED_STAT_NUMBER",
            raw_tok,
            m.start(),
            m.end(),
            f"夹带未经 ActiveStatLedger 核验的统计数值: {raw_tok!r}",
            fix_instruction,
            cand_preview,
        )

    # ------------------------------------------------------------------
    # Pass 4: InBoundaryGuard（仅 STRICT_OBSERVABLE_ONLY 默认模式拦截越界猜测）
    # ------------------------------------------------------------------
    if boundary_mode == "STRICT_OBSERVABLE_ONLY":
        src_set = {str(s).strip().lower() for s in (mounted_sources or []) if str(s).strip()}
        has_l1 = "l1_srs" in src_set
        has_l2 = "l2_537" in src_set
        has_explicit_doc_disclaimer = bool(_V3_BOUNDARY_DISCLAIMER_RE.search(text))
        _assertive_spec_re = re.compile(
            r"(?:推测|怀疑|可能是|大概率|原因在于|导致|确认为|实测).{0,25}(?:过低|掉底|升高|抬升|没电|损坏|劣化|恶化|飙升)",
            re.IGNORECASE,
        )

        def _has_local_disclaimer(pos_s: int, pos_e: int) -> bool:
            sent = _extract_sentence_for_span(text, pos_s, pos_e)
            if _V3_BOUNDARY_DISCLAIMER_RE.search(sent) and not _assertive_spec_re.search(sent):
                return True
            # 放行同一行/紧邻前后文已给出明确缺源声明的诚实回应（如先复述用户关于 RSRP/NI 的问题，紧接声明未挂载 L1）
            para = text[max(0, pos_s - 60) : min(len(text), pos_e + 90)]
            if _V3_BOUNDARY_DISCLAIMER_RE.search(para) and not _assertive_spec_re.search(sent):
                return True
            return False

        # 4a) 纯 L2 537 会话禁止越界断言 L1 物理指标
        if has_l2 and not has_l1:
            q_asked_l1 = bool(_V3_L1_LAYER_ASSERT_RE.search(q_str) or re.search(r"(?:RSRP|NI|SRS|L1|底噪)", q_str, re.IGNORECASE))
            for ml1 in _V3_L1_LAYER_ASSERT_RE.finditer(text):
                sent = _extract_sentence_for_span(text, ml1.start(), ml1.end())
                if _has_local_disclaimer(ml1.start(), ml1.end()):
                    continue
                if q_asked_l1 and has_explicit_doc_disclaimer and not re.search(
                    r"(?:推测|大概率|是因为|确认为|实测).{0,20}(?:过低|掉底|升高|抬升)",
                    sent,
                ):
                    continue
                _add_diag(
                    "OUT_OF_BOUNDARY_SPECULATION",
                    ml1.group(0),
                    ml1.start(),
                    ml1.end(),
                    f"越界猜测拦截：当前仅挂载 L2 537 数据，严禁断言未挂载的 L1 SRS 指标 {ml1.group(0)!r}",
                    f"请删除对未挂载 L1 指标 {ml1.group(0)!r} 的猜测断言，仅汇报 L2 537 表内实测并客观声明未挂载 L1。",
                )
                break

        # 4b) 纯 L1 SRS 会话禁止越界断言 L2 537 调度指标
        if has_l1 and not has_l2:
            q_asked_l2 = bool(_V3_L2_LAYER_ASSERT_RE.search(q_str) or re.search(r"(?:537|L2|BLER|MCS|吞吐)", q_str, re.IGNORECASE))
            for ml2 in _V3_L2_LAYER_ASSERT_RE.finditer(text):
                sent = _extract_sentence_for_span(text, ml2.start(), ml2.end())
                if _has_local_disclaimer(ml2.start(), ml2.end()):
                    continue
                if q_asked_l2 and has_explicit_doc_disclaimer and not re.search(
                    r"(?:推测|大概率|是因为|确认为|实测).{0,20}(?:升高|飙升|恶化|下降|掉坑|暴跌)",
                    sent,
                ):
                    continue
                _add_diag(
                    "OUT_OF_BOUNDARY_SPECULATION",
                    ml2.group(0),
                    ml2.start(),
                    ml2.end(),
                    f"越界猜测拦截：当前仅挂载 L1 SRS 数据，严禁断言未挂载的 L2 537 指标 {ml2.group(0)!r}",
                    f"请删除对未挂载 L2 指标 {ml2.group(0)!r} 的猜测断言，仅汇报 L1 SRS 表内实测。",
                )
                break

        # 4c) 默认模式禁止编造表外终端/硬件/建筑物故事
        for msp in _V3_OUT_OF_TABLE_SPECULATION_RE.finditer(text):
            sent = _extract_sentence_for_span(text, msp.start(), msp.end())
            if not _V3_BOUNDARY_DISCLAIMER_RE.search(sent):
                _add_diag(
                    "OUT_OF_BOUNDARY_SPECULATION",
                    msp.group(0),
                    msp.start(),
                    msp.end(),
                    f"默认模式越界猜测拦截：严禁主动编造表外原因 {msp.group(0)!r}",
                    f"请删除表外无据推测 {msp.group(0)!r}，客观收口于当前已挂载表内的实测现象。",
                )

    # Pass 4d) 禁止泄露内部对齐时间坐标 ts_epoch_ms / ts_rel_sec 或 13 位毫秒级时间戳字面量
    _internal_ts_re = re.compile(
        r"(?:\b(?:ts_epoch_ms|ts_rel_sec)\b(?:\s*[=:：]?\s*[+\-]?\d+(?:\.\d+)?)?|\b1[5-9]\d{11}\b)",
        re.IGNORECASE,
    )
    for mts in _internal_ts_re.finditer(text):
        _add_diag(
            "INTERNAL_TIME_COORD_LEAK",
            mts.group(0),
            mts.start(),
            mts.end(),
            f"严禁在面向用户的报告或摘要中暴露内部对齐坐标 {mts.group(0)!r}",
            f"请将内部时间坐标 {mts.group(0)!r} 替换为原生整秒墙钟（HH:MM:SS）或无线帧/时隙（SFN/Slot）表述。",
        )
        break

    # Pass 4e) 禁止共变扫描报告拼写被排除的内部纯坐标索引列名（除非用户原问句显式提及）
    if forbidden_coordinate_cols:
        q_low = q_str.lower()
        clean_fcols = [
            str(col).strip()
            for col in forbidden_coordinate_cols
            if str(col).strip() and str(col).strip().lower() not in q_low
        ]
        if clean_fcols:
            _fcoord_re = re.compile(
                r"\b(?:" + "|".join(re.escape(c) for c in clean_fcols) + r")\b",
                re.IGNORECASE,
            )
            for mfc in _fcoord_re.finditer(text):
                _add_diag(
                    "FORBIDDEN_COORDINATE_COL",
                    mfc.group(0),
                    mfc.start(),
                    mfc.end(),
                    f"共变扫描报告严禁拼写被排除的内部纯坐标索引列名 {mfc.group(0)!r}",
                    f"请删除被排除坐标列名 {mfc.group(0)!r}，改为泛称“内部纯坐标索引列”或仅陈述真实物理指标。",
                )
                break

    rendered = _render_claim_placeholders(text, claim_map) if _CLAIM_TAG_RE.search(text) else text
    is_valid = len(errors) == 0
    offending_sentences = extract_offending_sentences(text, diagnostics)
    redline_summary: dict[str, int] = {"A": 0, "B": 0, "C": 0, "D": 0}
    for d in diagnostics:
        rl = str(d.get("redline") or _DIAG_REDLINE_MAP.get(str(d.get("error_kind") or ""), "B"))
        if rl in redline_summary:
            redline_summary[rl] += 1
    repair_hint = ""
    if not is_valid:
        repair_hint = (
            f"Verifier 3.0 双账本核验未通过（共 {len(errors)} 处违规），请仅针对以下违规单句执行最小定点修正：\n"
            + "\n".join(f"- [{d['error_kind']}] {d['fix_instruction']}" for d in diagnostics[:8])
        )

    return {
        "is_valid": is_valid,
        "rendered_text": rendered,
        "invalid_claim_tags": invalid_claim_tags,
        "invalid_claim_ids": invalid_claim_ids,
        "bare_number_tokens": bare_number_tokens,
        "polarity_errors": polarity_errors,
        "errors": errors,
        "repair_hint": repair_hint,
        "diagnostics": diagnostics,
        "offending_sentences": offending_sentences,
        "redline_summary": redline_summary,
    }



