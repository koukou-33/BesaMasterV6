"""两阶段混合意图路由器（Stage 1 确定性控制动作/框选/基数门禁 + Stage 2 LLM/规则 10 类意图分类）。"""

from __future__ import annotations

import re
from typing import Any

from ..knowledge.catalog import KnowledgeCatalog
from ..knowledge.playbook import PlaybookLibrary
from ..llm.client import InternalLLMClient
from ..schemas import (
    DatasetAsset,
    DrillLevel,
    InheritedSessionContext,
    IntentParseResult,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
)

_OOS_RE = re.compile(r"(L3\s*信令|RRC\s*重配|核心网|硬件告警|风扇温度|电源模块|天馈驻波比|光模块)", re.IGNORECASE)
_RECORD_DRILL_RE = re.compile(r"(record_id\s*=?\s*\d+|原始行|回查|展开\s*isRsrp|框选)", re.IGNORECASE)
_EXCLUDE_SENTINEL_RE = re.compile(r"剔除\s*(\-?\d+)|把\s*(\-?\d+)\s*(?:设为|当成|作为)[^，。,.]{0,12}哨兵", re.IGNORECASE)
_ROLE_ASSIGN_RE = re.compile(r"(?:标成|设为|指派为)\s*([AB])\s*组", re.IGNORECASE)
_FOLLOWUP_ANOMALY_RE = re.compile(
    r"(时间点|什么时候|何时|几点|在哪|怎么变|变化是怎么样的|变化过程|如何变化|具体变化|跳变|幅度|哪个小区|哪几个小区|原因是什么|为什么|差距|没有突变)",
    re.IGNORECASE,
)
_FOLLOWUP_FEATURE_RE = re.compile(
    r"(原因|为什么|占比|比例|多少|未生效|不生效|生效|OFF|ON|开关|门限|3D|4D|筛选|空|为空|漏斗|分布|分别)",
    re.IGNORECASE,
)
_FULL_RANGE_RESET_RE = re.compile(
    r"(全时段|全局|全量|全部时间|整个过程|整份数据|所有时间|回到全局)",
    re.IGNORECASE,
)
_ASSERTION_CLAUSE_RE = re.compile(
    r"([^，。；;\n]*(?:均为|都是|其实是|视为|按同一个|同一(?:个)?用户|同一个终端|假设|前提)[^，。；;\n]*)",
    re.IGNORECASE,
)
_CELL_MENTION_RE = re.compile(r"(?:\d+_)?\d+\s*小区|小区\s*(?:\d+_)?\d+", re.IGNORECASE)
_CROSS_CELL_PHRASE_RE = re.compile(
    r"(两个小区|不同小区|跨小区|各小区|另一个小区|另外一个小区|小区之间|小区间|小区对比|小区差距|小区差异|二者差距|两者差距|同帧[^，。]{0,12}小区|小区[^，。]{0,12}同帧)",
    re.IGNORECASE,
)
_MULTI_DATASET_AB_RE = re.compile(
    r"(A/B|两份|两个数据集|两个版本|版本对比|开关前后|优化前后|升级前后|A\s*组|B\s*组|对照组)",
    re.IGNORECASE,
)
_AB_VERB_RE = re.compile(r"(对比|对照)", re.IGNORECASE)
_MULTI_BENCHMARK_RE = re.compile(r"(批量|排行|多份|10\s*份|横向对比)", re.IGNORECASE)
_FEATURE_AUDIT_RE = re.compile(
    r"(SPF|codeUsrSpfFlag|srsSpfSwitch|3D/4D|生效情况|生效比例|生效占比|生效率|生效次数|生效统计|生效状态|特性生效"
    r"|未生效|不生效|OFF\s*原因|生效原因|为什么\s*OFF|开关.*生效"
    r"|(?:每个|各个|按|不同|各)\s*ambr.{0,8}生效)",
    re.IGNORECASE,
)
_JOINT_L2_KPI_RE = re.compile(
    r"(谱效|权值占比|SRS权占比|PMI权占比|开环权占比|SU占比|MU占比|SU和MU"
    r"|suRank|schRank|cw0SuMcs|tb0SchMcs|cheReliaRho|instBfSinrGain|portFreqRsrpUser|联合分析|5步|五步)",
    re.IGNORECASE,
)
_CAUSAL_DEEP_DIVE_RE = re.compile(
    r"(什么指标.{0,12}变|有哪些指标.{0,12}变|哪些指标.{0,12}变|其他指标.{0,12}变|关联指标"
    r"|跟随.{0,8}变|跟着.{0,8}变|一起变|同时变|共同变|伴随.{0,8}变"
    r"|可能是什么引起|什么引起|什么导致|什么原因导致|进一步挖掘.{0,8}关系|挖掘.{0,8}(?:因果|关系)|根因分析|因果分析)",
    re.IGNORECASE,
)
_COUPLING_RE = re.compile(
    r"(同步|联动|符合预期|相关性|相关系数|耦合|跟.{0,12}有关系"
    r"|跟随|跟着.{0,8}变|一起变|同时变|共同变|伴随|随.{0,8}一起"
    r"|什么指标.{0,12}变|有哪些指标.{0,12}变|哪些指标.{0,12}变|关联指标|其他指标.{0,12}变"
    r"|可能是什么引起|什么引起|什么导致|什么原因导致|进一步挖掘.{0,8}关系|挖掘.{0,8}(?:因果|关系)|根因分析|因果分析)",
    re.IGNORECASE,
)
_PAIRWISE_TREND_INTERPRET_RE = re.compile(
    r"(?:(?:他俩|它俩|二者|两者|这两个指标|两个指标).{0,12}(?:变化|趋势|关系|差异|联动|说明什么|能说明|意味着)"
    r"|(?:变化趋势|走势|趋势).{0,10}(?:能说明什么|说明什么|意味着什么|反映什么)"
    r"|(?:一起看|联合看|结合看|有什么关系|什么关系))",
    re.IGNORECASE,
)
_DATA_AUDIT_RE = re.compile(
    r"(有哪些字段|字段盘点|盘点|流控丢了多少|坏行|体检|数据质量|缺失列)",
    re.IGNORECASE,
)
_ANOMALY_OR_GAP_RE = re.compile(
    r"(什么时候开始|恶化|掉坑|突变|没有突变|为什么.*高|毛刺|大气波导|局部差异|时间点是什么时候|差距较大|差距大|差异较大|差异大|偏大|不同步"
    r"|(?:有|共)?(?:几|多少)次(?:变化|跳变|突变|波动|抬升|回落))",
    re.IGNORECASE,
)


def _is_intra_dataset_cell_comparison(q: str) -> bool:
    """判断问句是否在比较同一份数据集内部的不同小区（例如 101 小区 vs 302 小区），而非跨数据集 A/B 对比。"""
    if _MULTI_DATASET_AB_RE.search(q):
        return False
    return len(_CELL_MENTION_RE.findall(q)) >= 2 or bool(_CROSS_CELL_PHRASE_RE.search(q))


_CLOCK_TOKEN = r"(?<!\d)(?:\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?|\d{1,2}\s*[点时](?:\s*\d{1,2}\s*分(?:\s*\d{1,2}\s*秒)?|\s*半|\s*整)?)(?!\d)"
_TIME_BETWEEN_RE = re.compile(rf"({_CLOCK_TOKEN})\s*(?:~|～|\-|到|至)\s*({_CLOCK_TOKEN})")
_TIME_AFTER_RE = re.compile(rf"(?:从\s*)?({_CLOCK_TOKEN})\s*(?:之后|以后|开始|往后|起|后)")
_TIME_BEFORE_RE = re.compile(rf"(?:到\s*|截至\s*|截止\s*)?({_CLOCK_TOKEN})\s*(?:之前|以前|为止|前)")
_TIME_AT_RE = re.compile(
    rf"(?:在\s*)?({_CLOCK_TOKEN})\s*(?:左右|附近|前后|时|时刻|这段|这个时间(?:内|段)?|该时间(?:内|段)?|这一分钟|分钟内|期间|内)"
)

_RAW_COLON_CLOCK_RE = re.compile(r"(?<!\d)(\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(?!\d)")
_UNPARSED_REL_TIME_RE = re.compile(
    r"(前半段|后半段|前\s*\d+\s*(?:分钟|秒钟?)|后\s*\d+\s*(?:分钟|秒钟?)|第\s*\d+\s*(?:分钟|秒钟?)"
    r"|刚才[^，。；;\n]{0,6}时间|那个时间点?|上一[轮次][^，。；;\n]{0,6}时间"
    r"|\d+\s*(?:分钟|秒钟?)\s*(?:之后|以后|之前|以前|开始|为止)"
    r"|(?<!\d)\d{3,6}\s*(?:之后|以后|之前|以前|为止))",
    re.IGNORECASE,
)
_EVENT_JUMP_REF_RE = re.compile(
    r"(?:从\s*)?([+\-]?\d+(?:\.\d+)?)\s*(?:突变到|跳变到|跳到|变到|飙升到|骤降到|跃升到|→|->)\s*([+\-]?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_EVENT_SFN_REF_RE = re.compile(r"(?:SFN|frm|帧号?)\s*[=:：#]?\s*(\d{1,4})", re.IGNORECASE)
_EVENT_ANAPHORA_RE = re.compile(
    r"(这个时间点|那个时间点|该时间点|这个突变|这次突变|该突变|刚才的突变|上述突变|上述跳变|这次跳变|这个跳变|此时|当时)",
    re.IGNORECASE,
)
_TIME_INHERIT_HINT_RE = re.compile(
    r"(这个时间|该时间|这段时间|该时段|这[一]?分钟|此时|当时|跟随|一起变|同时变|伴随|为什么|什么引起|什么导致|原因|详情|详细|继续)",
    re.IGNORECASE,
)


def _parse_single_clock_token(raw_tok: str) -> tuple[str | None, bool, str | None]:
    """解析单个时间标记，返回 (规范化 HH:MM:SS[.mmm], 是否省略了秒并补零, 失败原因)。"""
    tok = raw_tok.strip().replace("：", ":")
    # 1) 数字冒号格式 HH:MM 或 HH:MM:SS(.mmm)
    if ":" in tok:
        frac = ""
        core = tok
        if "." in core:
            core, frac = core.split(".", 1)
        parts = core.split(":")
        if len(parts) not in (2, 3):
            return None, False, f"时间格式「{raw_tok.strip()}」不规范"
        try:
            hh = int(parts[0])
            mm = int(parts[1])
            ss = int(parts[2]) if len(parts) == 3 else 0
        except ValueError:
            return None, False, f"时间格式「{raw_tok.strip()}」包含非数字字符"
        if not (0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59):
            return None, False, f"时间「{raw_tok.strip()}」超出 24 小时合法范围（时 00~23、分/秒 00~59）"
        sec_padded = len(parts) == 2
        hms = f"{hh:02d}:{mm:02d}:{ss:02d}"
        return (f"{hms}.{frac}" if frac else hms), sec_padded, None

    # 2) 中文时间格式：X点Y分Z秒 / X点Y分 / X点半 / X点(整)
    m_cn = re.fullmatch(r"(\d{1,2})\s*[点时](?:\s*(\d{1,2})\s*分(?:\s*(\d{1,2})\s*秒)?|\s*(半)|\s*整)?", tok)
    if m_cn:
        hh = int(m_cn.group(1))
        if m_cn.group(4) == "半":
            mm, ss, sec_padded = 30, 0, True
        elif m_cn.group(2) is not None:
            mm = int(m_cn.group(2))
            ss = int(m_cn.group(3)) if m_cn.group(3) is not None else 0
            sec_padded = m_cn.group(3) is None
        else:
            mm, ss, sec_padded = 0, 0, True
        if not (0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59):
            return None, False, f"时间「{raw_tok.strip()}」超出 24 小时合法范围（时 00~23、分/秒 00~59）"
        return f"{hh:02d}:{mm:02d}:{ss:02d}", sec_padded, None

    return None, False, f"无法解析时间「{raw_tok.strip()}」"


def _parse_wall_time_expression(q: str) -> tuple[tuple[str | None, str | None] | None, str | None, str | None]:
    """解析自然语言墙钟时间范围：
    - 支持 HH:MM:SS(.mmm)、缺省秒 HH:MM（默认补零 :00）、全角冒号与中文 X点Y分(Z秒)；
    - 若问句明显包含时间限定线索但未能成功解析，绝不静默丢弃，返回明确的 unparsed_time_warning。
    """
    q_norm = q.replace("：", ":")
    invalid_reasons: list[str] = []

    def _try_pair(t1_raw: str, t2_raw: str) -> tuple[tuple[str | None, str | None] | None, str | None]:
        t1, p1, e1 = _parse_single_clock_token(t1_raw)
        t2, p2, e2 = _parse_single_clock_token(t2_raw)
        if e1:
            invalid_reasons.append(e1)
        if e2:
            invalid_reasons.append(e2)
        if t1 and t2:
            padded_raws = ([t1_raw.strip()] if p1 else []) + ([t2_raw.strip()] if p2 else [])
            note = (
                f"输入时间 {'、'.join(padded_raws)} 省略秒，已自动补零为 :00"
                if padded_raws
                else None
            )
            return (t1, t2), note
        return None, None

    m = _TIME_BETWEEN_RE.search(q_norm)
    if m:
        tr, note = _try_pair(m.group(1), m.group(2))
        if tr is not None:
            return tr, note, None

    m = _TIME_AFTER_RE.search(q_norm)
    if m:
        t1, p1, e1 = _parse_single_clock_token(m.group(1))
        if t1:
            note = f"输入时间 {m.group(1).strip()} 省略秒，已自动补零为 {t1}" if p1 else None
            return (t1, None), note, None
        if e1:
            invalid_reasons.append(e1)

    m = _TIME_BEFORE_RE.search(q_norm)
    if m:
        t2, p2, e2 = _parse_single_clock_token(m.group(1))
        if t2:
            note = f"输入时间 {m.group(1).strip()} 省略秒，已自动补零为 {t2}" if p2 else None
            return (None, t2), note, None
        if e2:
            invalid_reasons.append(e2)

    m = _TIME_AT_RE.search(q_norm)
    if m:
        t0, p0, e0 = _parse_single_clock_token(m.group(1))
        if t0:
            if p0:
                end_min = t0[:6] + "59"
                return (t0, end_min), f"输入时间 {m.group(1).strip()} 省略秒，已按整分钟窗口 {t0} ~ {end_min} 过滤", None
            return (t0, t0), None, None
        if e0:
            invalid_reasons.append(e0)

    # 检测问句是否存在明显时间限定线索但未能成功解析（绝不静默丢弃）
    if invalid_reasons:
        warn = (
            f"{'；'.join(dict.fromkeys(invalid_reasons))}，未能应用时间过滤"
            "（支持格式：HH:MM、HH:MM:SS 或 X点X分，如 01:32 之后 / 01:32:59 ~ 01:33:10）"
        )
        return None, None, warn

    # 检查是否存在超界或孤立未绑定方位的时钟数字（如 "25:99" 或 "01:32的变化"）
    m_raw = _RAW_COLON_CLOCK_RE.search(q_norm)
    if m_raw:
        t_solo, p_solo, e_solo = _parse_single_clock_token(m_raw.group(1))
        if e_solo:
            return None, None, f"{e_solo}，未能应用时间过滤（支持 HH:MM 或 HH:MM:SS，如 01:32 / 01:32:59）"
        if t_solo:
            # 问句直接写了合法时钟如 "看看01:32的变化"（无之后/之前词），按对应分钟/秒段自动生效并显式告知
            if p_solo:
                end_min = t_solo[:6] + "59"
                return (
                    (t_solo, end_min),
                    f"检测到单点分钟时间 {m_raw.group(1)}（省略秒），已按整分钟窗口 {t_solo} ~ {end_min} 过滤",
                    None,
                )
            return (t_solo, t_solo), f"检测到单点时间 {t_solo}，已按该秒过滤", None

    m_rel = _UNPARSED_REL_TIME_RE.search(q_norm)
    if m_rel:
        cue = m_rel.group(1).strip()
        warn = (
            f"检测到时间限定线索「{cue}」，但未能解析为标准墙钟时间"
            "（支持格式：HH:MM、HH:MM:SS 或 X点X分，如 01:32 之后 / 01:32:59 ~ 01:33:10），本次仍基于全量数据输出"
        )
        return None, None, warn

    return None, None, None


def _shift_hms(hms_str: str, delta_sec: int) -> str | None:
    """将 HH:MM:SS(.mmm) 按秒偏移并钳位在 00:00:00 ~ 23:59:59，返回 HH:MM:SS。"""
    s = (hms_str or "").strip().split(".")[0]
    parts = s.split(":")
    if len(parts) != 3:
        return None
    try:
        hh, mm, ss = int(parts[0]), int(parts[1]), int(parts[2])
    except ValueError:
        return None
    total = max(0, min(86399, hh * 3600 + mm * 60 + ss + int(delta_sec)))
    nh, rem = divmod(total, 3600)
    nm, ns = divmod(rem, 60)
    return f"{nh:02d}:{nm:02d}:{ns:02d}"


def _resolve_event_reference(
    q: str,
    inherited_context: InheritedSessionContext | None,
) -> tuple[dict[str, Any] | None, tuple[str | None, str | None] | None, str | None]:
    """将事件指代（如“18突变到74这个时间点” / “SFN 151” / “这个突变”）解析为历史事件锚点与局部时间窗口。"""
    if inherited_context is None or not inherited_context.known_events:
        return None, None, None

    events = inherited_context.known_events  # 按最新轮次优先排列
    matched_ev: dict[str, Any] | None = None

    # 1) 优先匹配数值跳变指代（如 "18突变到74" / "从18跳到74" / "18→74"）
    m_jump = _EVENT_JUMP_REF_RE.search(q)
    if m_jump:
        v_from = float(m_jump.group(1))
        v_to = float(m_jump.group(2))
        for ev in events:
            eb = ev.get("value_before")
            ea = ev.get("value_after")
            if eb is not None and ea is not None:
                tol_b = max(1.0, abs(v_from) * 0.05)
                tol_a = max(1.0, abs(v_to) * 0.05)
                if abs(float(eb) - v_from) <= tol_b and abs(float(ea) - v_to) <= tol_a:
                    matched_ev = ev
                    break

    # 2) 其次匹配 SFN / 帧号指代（如 "frm151" / "SFN 151"）
    if matched_ev is None:
        m_sfn = _EVENT_SFN_REF_RE.search(q)
        if m_sfn:
            target_sfn = int(m_sfn.group(1))
            for ev in events:
                if ev.get("sfn") is not None and int(ev["sfn"]) == target_sfn:
                    matched_ev = ev
                    break

    # 3) 再次匹配回指代词（如 "这个时间点" / "这个突变" / "刚才的突变"），取最近一轮最显著事件
    if matched_ev is None and _EVENT_ANAPHORA_RE.search(q):
        matched_ev = events[0]

    if matched_ev is None:
        return None, None, None

    wt = str(matched_ev.get("wall_time") or "")
    t_start = _shift_hms(wt, -15)
    t_end = _shift_hms(wt, 10)
    ev_tr = (t_start, t_end) if (t_start and t_end) else None
    ck = matched_ev.get("cell_key") or "目标小区"
    sfn = matched_ev.get("sfn")
    sfn_txt = f"SFN {sfn}" if sfn is not None else ""
    wt_short = wt.split(".")[0] if wt else ""
    note = (
        f"已解析事件指代为小区 {ck} 于 {wt_short} ({sfn_txt})，聚焦局部窗口 {t_start} ~ {t_end}"
        if ev_tr
        else f"已解析事件指代为小区 {ck} ({sfn_txt})"
    )
    return matched_ev, ev_tr, note


def _extract_subject_assertion(q: str) -> str | None:
    m = _ASSERTION_CLAUSE_RE.search(q)
    if not m:
        return None
    clause = m.group(1).strip()
    return clause if len(clause) >= 6 else None


def _build_stacked_context_prompt(ctx: InheritedSessionContext | None) -> str:
    """将会话初始核心问题（root_question）、用户声明的前提假设、活跃时间窗与历史事件叠加为系统提示词上下文。"""
    if ctx is None:
        return ""
    lines: list[str] = []
    if ctx.root_question:
        lines.append(f"[会话核心主线问题] {ctx.root_question}")
    if ctx.subject_assertion:
        lines.append(f"[用户既定前提假设] {ctx.subject_assertion}")
    if ctx.active_metrics:
        lines.append(f"[当前延续关注的指标] {', '.join(ctx.active_metrics)}")
    if ctx.active_intent:
        lines.append(f"[上一轮诊断意图] {ctx.active_intent.value}")
    if ctx.active_time_range:
        lines.append(f"[上一轮聚焦时间窗] {ctx.active_time_range[0] or '起始'} ~ {ctx.active_time_range[1] or '结束'}")
    if ctx.known_events:
        ev_str = "；".join(
            f"小区{e.get('cell_key')}@{e.get('wall_time')}(SFN {e.get('sfn')}, {e.get('value_before')}→{e.get('value_after')})"
            for e in ctx.known_events[:4]
        )
        lines.append(f"[近期已检出突变事件] {ev_str}")
    if ctx.stacked_history:
        lines.append("[历史对话轨迹]")
        for i, h in enumerate(ctx.stacked_history[-4:], start=1):
            lines.append(
                f"  Turn {i} Q: {h.get('question', '')} -> intent={h.get('intent', '')}, metrics={h.get('metrics', [])}"
            )
    return "\n".join(lines)


def parse_intent_two_stage(
    question: str,
    *,
    datasets: list[DatasetAsset],
    mounts: list[SessionDatasetMount],
    playbooks: PlaybookLibrary,
    scope: ScopeFilter | None = None,
    llm_client: InternalLLMClient | None = None,
    inherited_context: InheritedSessionContext | None = None,
    catalog: KnowledgeCatalog | None = None,
) -> IntentParseResult:
    """正交四维十类意图解析：先执行 Stage 1 确定性规则与门禁，再融合多轮上下文继承、事件指代与 Stage 2 分类。"""
    q = (question or "").strip()
    enabled_mounts = [m for m in mounts if m.enabled]
    enabled_ids = [m.dataset_id for m in enabled_mounts]
    ds_map = {d.dataset_id: d for d in datasets}
    detected_assertion = _extract_subject_assertion(q)
    detected_time_range, time_parse_note, unparsed_time_warning = _parse_wall_time_expression(q)
    time_range_source: str = "explicit" if detected_time_range is not None else "none"
    resolved_event_anchor: dict[str, Any] | None = None

    # 若本轮未直接写出区间墙钟时间（或仅给出单点秒时刻如“01:34:56 SFN 151这次突变”），尝试解析事件指代并扩展事件前后对比窗口
    is_single_sec_point = bool(
        detected_time_range is not None
        and detected_time_range[0]
        and detected_time_range[1]
        and detected_time_range[0] == detected_time_range[1]
    )
    if (detected_time_range is None or is_single_sec_point) and not _FULL_RANGE_RESET_RE.search(q):
        ev_anchor, ev_tr, ev_note = _resolve_event_reference(q, inherited_context)
        if ev_anchor is not None:
            resolved_event_anchor = ev_anchor
            if ev_tr is not None:
                detected_time_range = ev_tr
                time_range_source = "event_anchor"
                time_parse_note = ev_note
                # 已成功将“这个时间点/那个时间点”解析为真实事件，清除误触发的未识别时间告警
                unparsed_time_warning = None

    # ---------- Stage 1: 确定性控制动作提取 ----------
    control_actions: list[dict[str, Any]] = []
    m_excl = _EXCLUDE_SENTINEL_RE.search(q)
    if m_excl:
        val = int(m_excl.group(1) or m_excl.group(2))
        target_col = (
            "taValue"
            if re.search(r"(?<![A-Za-z0-9_])(?:TA|taValue)(?![A-Za-z0-9_])|时间提前量", q, re.IGNORECASE)
            else (
                "srsUeNiDb"
                if re.search(r"(?<![A-Za-z0-9_])(?:NI|srsUeNiDb)(?![A-Za-z0-9_])|底噪|干扰", q, re.IGNORECASE)
                else "usrRsrp"
            )
        )
        control_actions.append({"action": "exclude_value", "field": target_col, "value": val})

    m_role = _ROLE_ASSIGN_RE.search(q)
    if m_role and enabled_ids:
        control_actions.append(
            {"action": "assign_role_arm", "dataset_id": enabled_ids[-1], "role_arm": m_role.group(1).upper()}
        )

    # 识别当前问句中显式提及的目标观测指标（已自动屏蔽 crnti/logicCellId 等标识列）
    explicit_metrics = catalog.extract_metrics_from_text(q, source_type="l1_srs") if catalog else []

    # 检测前端框选透传或显式 record_id 溯源 -> 直达 MICRO_DRILLDOWN
    if (scope and (scope.slot_range is not None or scope.rb_range is not None)) or _RECORD_DRILL_RE.search(q):
        inherited_m = explicit_metrics or (list(inherited_context.active_metrics) if inherited_context else [])
        return IntentParseResult(
            primary_intent=PrimaryIntent.MICRO_DRILLDOWN,
            analysis_depth="OBSERVE",
            dataset_cardinality="SINGLE" if enabled_ids else "META_ONLY",
            start_grain=DrillLevel.RECORD,
            matched_playbook_id="micro_drilldown_v1",
            target_metrics=inherited_m,
            inherited_from_context=bool(not explicit_metrics and inherited_m),
            detected_subject_assertion=detected_assertion,
            control_actions=control_actions,
            dataset_bindings={"SINGLE": enabled_ids[0]} if enabled_ids else {},
            confidence=0.98,
        )

    # 检测明显超域（OOS）问法
    if _OOS_RE.search(q):
        return IntentParseResult(
            primary_intent=PrimaryIntent.EXPLORATORY_OR_OOS,
            analysis_depth="OBSERVE",
            dataset_cardinality="SINGLE" if enabled_ids else "META_ONLY",
            start_grain=DrillLevel.CELL,
            matched_playbook_id=None,
            detected_subject_assertion=detected_assertion,
            control_actions=control_actions,
            confidence=0.95,
            ambiguity_reason=None,
        )

    # ---------- Stage 2: 规则 + 多轮上下文继承 + 可选内网 LLM 结构化分类 + 后置硬护栏 ----------
    rule_primary = _classify_primary_intent_rules(
        q, len(enabled_ids), bool(control_actions), explicit_metric_count=len(explicit_metrics)
    )
    primary = rule_primary
    inherited_flag = False
    target_metrics: list[str] = list(explicit_metrics)
    is_explicit_data_audit = bool(_DATA_AUDIT_RE.search(q))
    is_feature_ctx = bool(inherited_context is not None and inherited_context.active_intent == PrimaryIntent.FEATURE_AUDIT)

    def _apply_context_inheritance(cur_primary: PrimaryIntent) -> tuple[PrimaryIntent, bool]:
        inh = False
        if inherited_context is None or cur_primary in (
            PrimaryIntent.SESSION_CONTROL,
            PrimaryIntent.EXPLORATORY_OR_OOS,
        ):
            return cur_primary, inh

        # 1) 特性审计多轮追问延续（如第1轮问“spf生效情况”，第2轮追问“未生效原因和占比”或“为什么不生效、各占多少”）
        # 注意：若本轮只是未命中其他规则而落入默认 DATA_AUDIT 兜底（非显式字段盘点），必须允许继承 FEATURE_AUDIT！
        if (
            inherited_context.active_intent == PrimaryIntent.FEATURE_AUDIT
            and not explicit_metrics
            and not is_explicit_data_audit
            and cur_primary in (PrimaryIntent.DATA_AUDIT, PrimaryIntent.METRIC_OBSERVE)
            and _FOLLOWUP_FEATURE_RE.search(q)
        ):
            cur_primary = PrimaryIntent.FEATURE_AUDIT
            inh = True

        if cur_primary == PrimaryIntent.DATA_AUDIT and is_explicit_data_audit:
            return cur_primary, inh

        nonlocal target_metrics
        if not target_metrics and inherited_context.active_metrics and cur_primary != PrimaryIntent.FEATURE_AUDIT:
            target_metrics = list(inherited_context.active_metrics)
            inh = True

        # 2) 若上一轮是突变/异常诊断，且本轮追问时间点/变化/现象或带墙钟时间过滤，保持 ANOMALY_DIAGNOSE 不断链
        if (
            inherited_context.active_intent == PrimaryIntent.ANOMALY_DIAGNOSE
            and cur_primary in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.DATA_AUDIT)
            and not is_explicit_data_audit
            and (not explicit_metrics or set(explicit_metrics) == set(inherited_context.active_metrics))
            and (_FOLLOWUP_ANOMALY_RE.search(q) or detected_time_range is not None)
        ):
            cur_primary = PrimaryIntent.ANOMALY_DIAGNOSE
            inh = True
        return cur_primary, inh

    primary, inherited_flag = _apply_context_inheritance(primary)
    rule_with_ctx_primary = primary
    secondary: list[PrimaryIntent] = []
    llm_raw_intent: str | None = None
    override_reasons: list[str] = []

    if llm_client and llm_client.is_live:
        try:
            ctx_block = _build_stacked_context_prompt(inherited_context)
            sys_prompt = (
                "你是 5G NR SRS 意图路由器。请结合会话历史上下文（不得遗忘初始核心问题与当前关注的指标），"
                "从以下 10 类标准意图中选择 primary_intent 并返回 JSON: "
                '{"primary_intent": "...", "confidence": 0.9}。\n'
                "重要规则（严格遵守）：\n"
                "1) FEATURE_AUDIT：凡询问 SPF / codeUsrSpfFlag / srsSpfSwitch / 3D/4D 特性生效情况、生效比例（含按 AMBR 统计每个 AMBR 的生效比例）、未生效原因、生效/未生效占比、开关是否生效或为什么 OFF（包括在 SPF 上下文追问“未生效原因和占比”或“按 AMBR 看”），必须返回 FEATURE_AUDIT，严禁误判为 METRIC_OBSERVE、DATA_AUDIT 或普通 AB_COMPARISON。\n"
                "2) METRIC_COUPLING：凡询问指标之间的联动、同步、相关性、耦合，或在某突变时间点追问“有没有什么指标跟随一起变化、可能是什么引起的”（1-to-N 全指标伴随联动扫描），必须返回 METRIC_COUPLING，严禁退回 ANOMALY_DIAGNOSE 或 METRIC_OBSERVE。\n"
                "3) DATA_AUDIT：凡询问字段盘点（有哪些字段）、流控丢包/过滤行数、坏行或数据质量体检，必须返回 DATA_AUDIT，严禁降级为 METRIC_OBSERVE。\n"
                "4) AB_COMPARISON 仅用于对比 2 份及以上不同数据集（如优化前后、开关前后、A组与B组）；"
                "若用户比较的是同一份数据集内部的不同小区（如 101 小区 vs 302 小区、某小区突变另一小区未突变、两个小区差距较大），"
                "严禁返回 AB_COMPARISON，应返回 ANOMALY_DIAGNOSE（涉及突变/差距大/异常）或 METRIC_OBSERVE（纯分布/趋势观察）。\n"
                "5) MICRO_DRILLDOWN 仅用于明确指定 record_id、原始 CSV 行回查、展开 isRsrp 长数组或前端框选区间；"
                "若用户按墙钟时间追问突变次数/时间/现象（如“01:34之后有几次突变，分别在什么时候，是什么现象”），严禁返回 MICRO_DRILLDOWN，必须返回 ANOMALY_DIAGNOSE。\n"
                "合法值: " + ", ".join(p.value for p in PrimaryIntent)
            )
            if ctx_block:
                sys_prompt += "\n\n" + ctx_block
            llm_res = llm_client.chat_json(
                system_prompt=sys_prompt,
                user_prompt=f"本轮追问/问题: {q}\n已启用数据集数: {len(enabled_ids)}",
            )
            if llm_res and llm_res.get("primary_intent") in {p.value for p in PrimaryIntent}:
                llm_raw_intent = str(llm_res["primary_intent"])
                primary = PrimaryIntent(llm_raw_intent)
        except Exception:
            pass

    def _override_primary(new_intent: PrimaryIntent, reason: str) -> None:
        nonlocal primary
        if primary != new_intent:
            override_reasons.append(f"{primary.value}->{new_intent.value}({reason})")
            primary = new_intent

    has_l2_mounted = any(
        "l2_537" in (ds_map[did].source_types or [])
        for did in enabled_ids
        if did in ds_map
    )

    # ---------- 后置硬护栏（全部在 LLM 返回后强制执行，绝不允许 LLM 绕过！） ----------
    # 1) 严禁 LLM 在无 record_id / 框选 / 原始行回查信号时误改判为 MICRO_DRILLDOWN
    if primary == PrimaryIntent.MICRO_DRILLDOWN:
        _override_primary(rule_with_ctx_primary, "no_record_or_brush_signal")

    # 2) 严禁 LLM 在无控制动作时误改判为 SESSION_CONTROL，或在有数据集且非超域问法时误判为 OOS
    if primary == PrimaryIntent.SESSION_CONTROL and not control_actions:
        _override_primary(rule_with_ctx_primary, "no_control_actions")
    if primary == PrimaryIntent.EXPLORATORY_OR_OOS and enabled_ids and not _OOS_RE.search(q):
        _override_primary(rule_with_ctx_primary, "non_oos_with_enabled_datasets")

    # 3) AB_COMPARISON / MULTI_BENCHMARK 双向防误判与防降级
    is_pairwise_trend_q = len(explicit_metrics) >= 2 and bool(
        _COUPLING_RE.search(q) or _PAIRWISE_TREND_INTERPRET_RE.search(q)
    )
    if primary == PrimaryIntent.AB_COMPARISON and not _MULTI_DATASET_AB_RE.search(q):
        if _is_intra_dataset_cell_comparison(q) or (
            len(enabled_ids) == 1 and ("小区" in q or bool(_ANOMALY_OR_GAP_RE.search(q)))
        ):
            _override_primary(
                PrimaryIntent.METRIC_COUPLING
                if (_CAUSAL_DEEP_DIVE_RE.search(q) or is_pairwise_trend_q)
                else (PrimaryIntent.ANOMALY_DIAGNOSE if _ANOMALY_OR_GAP_RE.search(q) else PrimaryIntent.METRIC_OBSERVE),
                "intra_dataset_cell_comparison",
            )
        elif not _AB_VERB_RE.search(q) and rule_with_ctx_primary != PrimaryIntent.AB_COMPARISON:
            _override_primary(rule_with_ctx_primary, "unjustified_ab_comparison")

    if primary == PrimaryIntent.MULTI_BENCHMARK and not _MULTI_BENCHMARK_RE.search(q) and len(enabled_ids) < 3 and rule_with_ctx_primary != PrimaryIntent.MULTI_BENCHMARK:
        _override_primary(rule_with_ctx_primary, "unjustified_multi_benchmark")
    if _MULTI_BENCHMARK_RE.search(q) and primary in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.DATA_AUDIT):
        _override_primary(PrimaryIntent.MULTI_BENCHMARK, "multi_benchmark_keyword_lock")

    # 4) FEATURE_AUDIT 双向护栏（含 V-42 按 AMBR 专向询问生效比例硬锁，杜绝被默认改判为谱效/权值占比或普通 AB_COMPARISON）
    has_feature_signal = bool(_FEATURE_AUDIT_RE.search(q)) or (
        is_feature_ctx and bool(_FOLLOWUP_FEATURE_RE.search(q) or re.search(r"ambr|537", q, re.IGNORECASE)) and not explicit_metrics
    )
    is_ambr_feature_focus = (
        has_l2_mounted
        and bool(re.search(r"ambr|537", q, re.IGNORECASE))
        and has_feature_signal
        and not bool(_JOINT_L2_KPI_RE.search(q))
    )
    if is_ambr_feature_focus:
        _override_primary(PrimaryIntent.FEATURE_AUDIT, "ambr_feature_audit_lock")
    elif has_feature_signal and primary not in (
        PrimaryIntent.FEATURE_AUDIT,
        PrimaryIntent.AB_COMPARISON,
        PrimaryIntent.MULTI_BENCHMARK,
    ):
        _override_primary(PrimaryIntent.FEATURE_AUDIT, "feature_audit_keyword_lock")
    elif primary == PrimaryIntent.FEATURE_AUDIT and not has_feature_signal and not is_feature_ctx:
        _override_primary(rule_with_ctx_primary, "unjustified_feature_audit")

    # 5) METRIC_COUPLING 双向护栏：有联动/伴随/成因排查或双指标趋势解读信号时，禁止降级为 METRIC_OBSERVE/DATA_AUDIT/ANOMALY_DIAGNOSE
    has_coupling_signal = (
        bool(_CAUSAL_DEEP_DIVE_RE.search(q))
        or is_pairwise_trend_q
        or (bool(_COUPLING_RE.search(q)) and not _is_intra_dataset_cell_comparison(q))
    )
    if has_coupling_signal and primary in (
        PrimaryIntent.METRIC_OBSERVE,
        PrimaryIntent.DATA_AUDIT,
        PrimaryIntent.ANOMALY_DIAGNOSE,
    ):
        _override_primary(PrimaryIntent.METRIC_COUPLING, "metric_coupling_keyword_lock")
    elif (
        primary == PrimaryIntent.METRIC_COUPLING
        and not _COUPLING_RE.search(q)
        and not is_pairwise_trend_q
        and len(explicit_metrics) < 2
        and rule_with_ctx_primary != PrimaryIntent.METRIC_COUPLING
    ):
        _override_primary(rule_with_ctx_primary, "unjustified_metric_coupling")

    # 6) 明确询问突变/掉坑/恶化/现象（且非多指标伴随耦合查询）时，强制锁定 ANOMALY_DIAGNOSE
    if (
        _ANOMALY_OR_GAP_RE.search(q)
        and not has_coupling_signal
        and primary in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.DATA_AUDIT)
    ):
        _override_primary(PrimaryIntent.ANOMALY_DIAGNOSE, "anomaly_keyword_lock")

    # 7) 明确询问字段盘点/流控/坏行/质量体检时，禁止 LLM 降级为 METRIC_OBSERVE
    if is_explicit_data_audit and rule_primary == PrimaryIntent.DATA_AUDIT and primary == PrimaryIntent.METRIC_OBSERVE:
        _override_primary(PrimaryIntent.DATA_AUDIT, "data_audit_keyword_lock")

    # 8) LLM 返回后再次复核多轮上下文继承（确保追问时间范围/特性原因/耦合锚点指标 100% 不断链）
    before_ctx = primary
    primary, inh_after = _apply_context_inheritance(primary)
    if primary != before_ctx:
        override_reasons.append(f"{before_ctx.value}->{primary.value}(context_inheritance)")
    inherited_flag = inherited_flag or inh_after

    # 9) 跨轮 wall_time_range 继承通道：若本轮未指定显式时间或事件锚点、且未要求回全时段，且在同主线聚焦追问中，沿用上一轮时间窗
    if (
        detected_time_range is None
        and inherited_context is not None
        and inherited_context.active_time_range is not None
        and not _FULL_RANGE_RESET_RE.search(q)
        and primary in (PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.METRIC_COUPLING, PrimaryIntent.METRIC_OBSERVE)
        and (
            _TIME_INHERIT_HINT_RE.search(q)
            or _EVENT_ANAPHORA_RE.search(q)
            or primary == PrimaryIntent.METRIC_COUPLING
        )
    ):
        detected_time_range = inherited_context.active_time_range
        time_range_source = "inherited_turn"
        t0_s, t1_s = detected_time_range
        rng_desc = f"{t0_s or '起始'} ~ {t1_s or '结束'}"
        time_parse_note = f"沿用上一轮聚焦时间窗口 {rng_desc}"
        unparsed_time_warning = None
        inherited_flag = True

    # 10) 单点事件时刻（如“01:34:56 这次突变有什么关联指标”）若尚未扩展且进入 METRIC_COUPLING，自动扩展为 [-15s, +10s] 对比窗以确保事件前基线存在
    if (
        primary == PrimaryIntent.METRIC_COUPLING
        and detected_time_range is not None
        and detected_time_range[0]
        and detected_time_range[1]
        and detected_time_range[0] == detected_time_range[1]
    ):
        t_center = detected_time_range[0]
        t_lo = _shift_hms(t_center, -15)
        t_hi = _shift_hms(t_center, 10)
        if t_lo and t_hi:
            detected_time_range = (t_lo, t_hi)
            time_range_source = "event_anchor"
            time_parse_note = f"检测到单点事件时刻 {t_center}，已自动扩展为事件前后对比窗口 {t_lo} ~ {t_hi}"

    guardrail_reason = "; ".join(override_reasons) if override_reasons else None

    # 复合问句检测（如 特性审计 + 联动归因）
    if primary == PrimaryIntent.FEATURE_AUDIT and re.search(r"干扰|NI|RSRP|耦合|关系", q, re.IGNORECASE):
        secondary.append(PrimaryIntent.METRIC_COUPLING)
    if primary == PrimaryIntent.AB_COMPARISON and re.search(r"SPF|生效|占比", q, re.IGNORECASE):
        secondary.append(PrimaryIntent.FEATURE_AUDIT)

    # L2 537 + L1 SRS 基于 AMBR 的联合分析路由（当启用数据集中包含 l2_537 且命中联合分析/537/AMBR/谱效/权值占比信号时）
    is_joint_l1_l2_query = bool(
        re.search(
            r"(537|ambr|联合分析|跨层|谱效|权值占比|SRS权占比|PMI权占比|开环权占比|SU占比|MU占比|SU和MU"
            r"|suRank|schRank|cw0SuMcs|tb0SchMcs|cheReliaRho|portFreqRsrpUser|bwpReConfigFlag|拉齐)",
            q,
            re.IGNORECASE,
        )
    )
    if has_l2_mounted and is_joint_l1_l2_query and primary not in (
        PrimaryIntent.SESSION_CONTROL,
        PrimaryIntent.MICRO_DRILLDOWN,
        PrimaryIntent.EXPLORATORY_OR_OOS,
    ):
        # V-42：若用户专向询问“每个 AMBR 的生效比例/生效情况”，严格保留 primary=FEATURE_AUDIT，严禁默认改判为常规谱效/权值占比联合对比
        if (
            not is_ambr_feature_focus
            and len(enabled_ids) >= 2
            and re.search(r"对比|对照|拉齐|两组|A/B|优化前后|开关前后", q, re.IGNORECASE)
        ):
            primary = PrimaryIntent.AB_COMPARISON
            secondary = []
        spec = playbooks.get_intent_spec(primary)
        depth = spec.get("default_depth", "DIAGNOSE")
        pb_id = "cross_layer_l1_l2_v1"
        card = "PAIR_AB" if (primary == PrimaryIntent.AB_COMPARISON or (is_ambr_feature_focus and len(enabled_ids) >= 2)) else "SINGLE"
    else:
        spec = playbooks.get_intent_spec(primary)
        depth = spec.get("default_depth", "OBSERVE")
        pb_id = spec.get("playbook_id")
        card = spec.get("required_cardinality", "SINGLE")

    # 起点粒度推断
    start_grain = DrillLevel.CELL
    if re.search(r"symIdx|符号|大气波导|CLI", q, re.IGNORECASE):
        start_grain = DrillLevel.SYM_RB
    elif re.search(r"RB|频域|窄带", q, re.IGNORECASE):
        start_grain = DrillLevel.FREQ_RB
    elif re.search(r"resourceId|天线|轮发资源", q, re.IGNORECASE):
        start_grain = DrillLevel.RESOURCE
    elif re.search(r"轮发去重|sounding_round", q, re.IGNORECASE):
        start_grain = DrillLevel.SOUNDING_ROUND
    elif re.search(r"CRNTI|用户|连接段|UDT", q, re.IGNORECASE) and not detected_assertion:
        start_grain = DrillLevel.SEGMENT

    # 数据集绑定与前置门禁（alias_in_session -> display_name -> role_arm）
    bindings: dict[str, str] = {}
    ambiguity: str | None = None

    if primary == PrimaryIntent.SESSION_CONTROL:
        return IntentParseResult(
            primary_intent=PrimaryIntent.SESSION_CONTROL,
            analysis_depth="META_ONLY",
            dataset_cardinality="META_ONLY",
            start_grain=DrillLevel.CELL,
            matched_playbook_id=None,
            target_metrics=target_metrics,
            inherited_from_context=inherited_flag,
            detected_subject_assertion=detected_assertion,
            control_actions=control_actions,
            confidence=0.95,
            rule_intent=rule_primary.value,
            llm_raw_intent=llm_raw_intent,
            guardrail_override_reason=guardrail_reason,
        )

    if not enabled_ids and primary != PrimaryIntent.EXPLORATORY_OR_OOS:
        ambiguity = "当前会话未挂载任何已启用数据集，请先入库或勾选数据集后再进行分析。"
    elif primary == PrimaryIntent.AB_COMPARISON:
        arm_a = next((m.dataset_id for m in enabled_mounts if m.role_arm == "A"), None)
        arm_b = next((m.dataset_id for m in enabled_mounts if m.role_arm == "B"), None)
        if len(enabled_ids) < 2:
            ambiguity = "A/B 对比至少需要 2 份已启用数据集，当前仅挂载 1 份，严禁静默降级为单份分析，请补充对照组数据集。"
        elif arm_a and arm_b:
            bindings = {"A": arm_a, "B": arm_b}
        elif len(enabled_ids) == 2:
            bindings = {"A": enabled_ids[0], "B": enabled_ids[1]}
        else:
            ambiguity = f"当前会话已启用 {len(enabled_ids)} 份数据集且未明确指定 A/B 配对，请勾选要对比的 2 份数据集。"
    elif primary == PrimaryIntent.MULTI_BENCHMARK:
        if len(enabled_ids) < 3:
            ambiguity = f"批量横向基准对比通常针对 >=3 份数据集（当前 {len(enabled_ids)} 份），请确认是否继续或改为 A/B 对比。"
        bindings = {f"D{i+1}": did for i, did in enumerate(enabled_ids)}
    else:
        matched = None
        q_low = q.lower()
        for m in enabled_mounts:
            if m.alias_in_session and m.alias_in_session.lower() in q_low:
                matched = m.dataset_id
                break
        if matched is None:
            for m in enabled_mounts:
                ds = ds_map.get(m.dataset_id)
                if ds and ds.display_name.lower() in q_low:
                    matched = m.dataset_id
                    break
        if matched is not None:
            bindings = {"SINGLE": matched}
        elif is_ambr_feature_focus and len(enabled_ids) >= 2:
            arm_a = next((m.dataset_id for m in enabled_mounts if m.role_arm == "A"), None)
            arm_b = next((m.dataset_id for m in enabled_mounts if m.role_arm == "B"), None)
            if arm_a and arm_b:
                bindings = {"A": arm_a, "B": arm_b}
            elif len(enabled_ids) == 2:
                bindings = {"A": enabled_ids[0], "B": enabled_ids[1]}
            else:
                bindings = {f"D{i+1}": did for i, did in enumerate(enabled_ids)}
        else:
            bindings = {"SINGLE": enabled_ids[0]} if enabled_ids else {}

    return IntentParseResult(
        primary_intent=primary,
        secondary_intents=secondary,
        analysis_depth=depth,
        dataset_cardinality=card,
        start_grain=start_grain,
        matched_playbook_id=pb_id,
        target_metrics=target_metrics,
        inherited_from_context=inherited_flag,
        detected_subject_assertion=detected_assertion,
        detected_time_range=detected_time_range,
        time_range_source=time_range_source,  # type: ignore[arg-type]
        resolved_event_anchor=resolved_event_anchor,
        time_parse_note=time_parse_note,
        unparsed_time_warning=unparsed_time_warning,
        control_actions=control_actions,
        dataset_bindings=bindings,
        confidence=0.92 if ambiguity is None else 0.65,
        ambiguity_reason=ambiguity,
        rule_intent=rule_primary.value,
        llm_raw_intent=llm_raw_intent,
        guardrail_override_reason=guardrail_reason,
    )


def _classify_primary_intent_rules(
    q: str,
    enabled_cnt: int,
    has_ctrl: bool,
    *,
    explicit_metric_count: int = 0,
) -> PrimaryIntent:
    if has_ctrl and not re.search(r"对比|占比|变化|为什么|排查|统计|看看|分析|相关|体检", q):
        return PrimaryIntent.SESSION_CONTROL
    if _MULTI_BENCHMARK_RE.search(q) or (
        enabled_cnt >= 3 and re.search(r"统计.*(?:中位数|P95|占比)", q)
    ):
        return PrimaryIntent.MULTI_BENCHMARK
    is_pairwise_trend = explicit_metric_count >= 2 and bool(
        _COUPLING_RE.search(q) or _PAIRWISE_TREND_INTERPRET_RE.search(q)
    )
    if _is_intra_dataset_cell_comparison(q):
        if _CAUSAL_DEEP_DIVE_RE.search(q) or is_pairwise_trend:
            return PrimaryIntent.METRIC_COUPLING
        return PrimaryIntent.ANOMALY_DIAGNOSE if _ANOMALY_OR_GAP_RE.search(q) else PrimaryIntent.METRIC_OBSERVE
    if _MULTI_DATASET_AB_RE.search(q) or _AB_VERB_RE.search(q):
        return PrimaryIntent.AB_COMPARISON
    if _FEATURE_AUDIT_RE.search(q):
        return PrimaryIntent.FEATURE_AUDIT
    if _COUPLING_RE.search(q) or is_pairwise_trend:
        return PrimaryIntent.METRIC_COUPLING
    if _ANOMALY_OR_GAP_RE.search(q):
        return PrimaryIntent.ANOMALY_DIAGNOSE
    if _DATA_AUDIT_RE.search(q):
        return PrimaryIntent.DATA_AUDIT
    if re.search(r"变化|趋势|分布|怎么样|看看|画出", q, re.IGNORECASE):
        return PrimaryIntent.METRIC_OBSERVE
    return PrimaryIntent.DATA_AUDIT if enabled_cnt > 0 else PrimaryIntent.EXPLORATORY_OR_OOS
