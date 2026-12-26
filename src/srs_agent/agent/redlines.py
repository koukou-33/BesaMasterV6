"""前置与后置确定性安全红线（RL-1 ~ RL-6，在线 LLM 与离线规则模式 100% 强制生效）。

覆盖：
- RL-1：前端框选（slot_range / rb_range）与显式 record_id / 数组回查直通 MICRO_DRILLDOWN；
- RL-2：会话控制指令（剔除哨兵 exclude_value / 指派 A·B 组 assign_role_arm）确定性提取；
- RL-3：超域物理边界（L3 信令 / 核心网 / 硬件告警等）硬拦截 OOS_REFUSAL；
- RL-4：精确墙钟表达式解析与历史突变事件锚点（SFN / 跳变幅值 / 指代词 -> [-15s, +10s]）预计算；
- RL-5：数据集基数门禁与单数据集内双小区对比（101 vs 302）防误判及双向意图硬护栏；
- RL-6：调查计划单调防退化硬锁（不变量 I1 时空焦点非空锁 + 不变量 I2 阶段/深度意图棘轮锁）。
"""

from __future__ import annotations

import re
from typing import Any, Literal

from ..knowledge.playbook import PlaybookLibrary
from ..schemas import (
    STAGE_RANK,
    DatasetAsset,
    DrillLevel,
    EventAnchor,
    FocusFrame,
    InheritedSessionContext,
    InputInterpretationResult,
    IntentParseResult,
    InvestigationStage,
    PlanAction,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
)

OOS_RE = re.compile(
    r"(L3\s*信令|RRC\s*重配|核心网|硬件告警|风扇温度|电源模块|天馈驻波比|光模块)",
    re.IGNORECASE,
)
L1_L2_IN_DOMAIN_ANCHOR_RE = re.compile(
    r"(?:taValue|usrRsrp|preSinr|postSinr|postSinrPerUe|srsUeNiDb|bwpId|bwpReConfigFlag|resourceDtxStatus"
    r"|codeUsrSpfFlag|srsSpfSwitch|symIdx|isRsrp|portFreqRsrpUser|cheReliaRho"
    r"|instBfSinrGain|bfgain|suRank|schRank|schedRank|cw0SuMcs|tb0SchMcs|tb0TbByteLength"
    r"|tb1TbByteLength|allocRbNum|bler|harqNackFlag|tb0AckNack|freqAntNi"
    r"|(?<![A-Za-z0-9_])(?:SFN|CRNTI|C-RNTI|BWP|SRS|SPF|RSRP|SINR|NI|TA|DTX|AMBR|BLER|NACK|MCS|PMI)(?![A-Za-z0-9_])"
    r"|L1\s*指标|L2\s*(?:指标|537)|BWP\s*重配|时间提前量|底噪|频选|谱效|权值|SRS权|PMI权|开环权|吞吐|误码|流控|坏行|哨兵)",
    re.IGNORECASE,
)
RECORD_DRILL_RE = re.compile(
    r"(record_id\s*=?\s*\d+|原始行|回查|展开\s*isRsrp|框选)",
    re.IGNORECASE,
)
EXCLUDE_SENTINEL_RE = re.compile(
    r"剔除\s*(\-?\d+)|把\s*(\-?\d+)\s*(?:设为|当成|作为)[^，。,.]{0,12}哨兵",
    re.IGNORECASE,
)
ROLE_ASSIGN_RE = re.compile(r"(?:标成|设为|指派为)\s*([AB])\s*组", re.IGNORECASE)

FOLLOWUP_ANOMALY_RE = re.compile(
    r"(时间点|什么时候|何时|几点|在哪|怎么变|变化是怎么样的|变化过程|如何变化|具体变化|跳变|幅度|哪个小区|哪几个小区|原因是什么|为什么|差距|没有突变)",
    re.IGNORECASE,
)
FOLLOWUP_FEATURE_RE = re.compile(
    r"(原因|为什么|占比|比例|多少|未生效|不生效|生效|OFF|ON|开关|门限|3D|4D|筛选|空|为空|漏斗|分布|分别)",
    re.IGNORECASE,
)
FULL_RANGE_RESET_RE = re.compile(
    r"(全时段|全局|全量|全部时间|整个过程|整份数据|所有时间|回到全局)",
    re.IGNORECASE,
)
EXPLICIT_SCOPE_RESET_CMD_RE = re.compile(
    r"(回到(?:全时段|全局|全量|全部时间|整个过程)|取消时间(?:过滤|限制|窗口?)|解除时间(?:过滤|限制|窗口?)|放开时间窗)",
    re.IGNORECASE,
)
ASSERTION_CLAUSE_RE = re.compile(
    r"([^，,。；;\n]*(?:均为|都是|其实是|视为|按同一个|同一(?:个)?用户|同一个终端|假设|前提"
    r"|这是一份\s*udt|是\s*udt|(?<![A-Za-z0-9_])udt(?![A-Za-z0-9_])"
    r"|单用户拉网|单终端路测|单用户路测|单终端拉网|单终端|单用户)[^，,。；;\n]*)",
    re.IGNORECASE,
)
CELL_MENTION_RE = re.compile(r"(?:\d+_)?\d+\s*号?小区|小区\s*(?:\d+_)?\d+", re.IGNORECASE)
CROSS_CELL_PHRASE_RE = re.compile(
    r"(两个小区|两小区|不同小区|跨小区|各小区|各个小区|另一个小区|另外一个小区|另一小区|小区之间|小区间|小区对比|小区差距|小区差异|二者差距|两者差距|同帧[^，。]{0,12}小区|小区[^，。]{0,12}同帧)",
    re.IGNORECASE,
)
MULTI_DATASET_AB_RE = re.compile(
    r"(A/B|两份|两个数据集|两个版本|两组数据|版本对比|开关前后|优化前后|升级前后|A\s*组|B\s*组|对照组)",
    re.IGNORECASE,
)
AB_VERB_RE = re.compile(r"(对比|对照)", re.IGNORECASE)
MULTI_BENCHMARK_RE = re.compile(r"(批量|排行|多份|10\s*份|横向对比)", re.IGNORECASE)
FEATURE_AUDIT_RE = re.compile(
    r"(SPF|codeUsrSpfFlag|srsSpfSwitch|3D/4D|生效情况|生效比例|生效占比|生效率|生效次数|生效统计|生效状态|特性生效"
    r"|未生效|不生效|OFF\s*原因|生效原因|为什么\s*OFF|开关.*生效"
    r"|(?:每个|各个|按|不同|各)\s*ambr.{0,8}生效)",
    re.IGNORECASE,
)
JOINT_L2_KPI_RE = re.compile(
    r"(谱效|吞吐|速率|权值|SRS权|PMI权|开环权|SU占比|MU占比|SU和MU"
    r"|suRank|schRank|schedRank|cw0SuMcs|tb0SchMcs|dlMcs|ulMcs|cheReliaRho|instBfSinrGain|portFreqRsrpUser"
    r"|(?<![A-Za-z0-9_])(?:rank|MCS)(?![A-Za-z0-9_])|联合分析|5步|五步)",
    re.IGNORECASE,
)
SWITCH_VS_MEAS_RE = re.compile(
    r"(?:是?开关(?:变化|翻转)?还是(?:测量|信道)|(?:测量|信道)(?:变化)?还是开关|开关驱动还是测量|开关还是测量)",
    re.IGNORECASE,
)
CAUSAL_DEEP_DIVE_RE = re.compile(
    r"(什么指标.{0,12}变|有哪些指标.{0,12}变|哪些指标.{0,12}变|其他指标.{0,12}变|关联指标"
    r"|跟随.{0,8}变|跟着.{0,8}变|一起变|同时变|共同变|伴随.{0,8}变"
    r"|可能是什么引起|什么引起|什么导致|什么原因导致|进一步挖掘.{0,8}关系|挖掘.{0,8}(?:因果|关系)|根因分析|因果分析"
    r"|是?开关(?:变化|翻转)?还是(?:测量|信道)|(?:测量|信道)(?:变化)?还是开关)",
    re.IGNORECASE,
)
COUPLING_RE = re.compile(
    r"(同步|联动|符合预期|相关性|相关系数|耦合|跟.{0,12}有关系"
    r"|(?:和|与|跟)什么(?:相关|有关)|相关(?:因素|指标)"
    r"|跟随|跟着.{0,8}变|一起变|同时变|共同变|伴随|随.{0,8}一起"
    r"|什么指标.{0,12}变|有哪些指标.{0,12}变|哪些指标.{0,12}变|关联指标|其他指标.{0,12}变"
    r"|可能是什么引起|什么引起|什么导致|什么原因导致|进一步挖掘.{0,8}关系|挖掘.{0,8}(?:因果|关系)|根因分析|因果分析"
    r"|是?开关(?:变化|翻转)?还是(?:测量|信道)|(?:测量|信道)(?:变化)?还是开关)",
    re.IGNORECASE,
)
PAIRWISE_TREND_INTERPRET_RE = re.compile(
    r"(?:(?:他俩|它俩|二者|两者|这两个指标|两个指标).{0,12}(?:变化|趋势|关系|差异|联动|说明什么|能说明|意味着)"
    r"|(?:变化趋势|走势|趋势).{0,10}(?:能说明什么|说明什么|意味着什么|反映什么)"
    r"|(?:一起看|联合看|结合看|有什么关系|什么关系))",
    re.IGNORECASE,
)
DATA_AUDIT_RE = re.compile(
    r"(有哪些字段|字段盘点|字段清单|盘点|流控丢了多少|坏行|体检|数据质量|缺失列)",
    re.IGNORECASE,
)
ANOMALY_OR_GAP_RE = re.compile(
    r"(什么时候开始|恶化|掉坑|突变|没有突变|为什么.*高|毛刺|大气波导|局部差异|时间点是什么时候|差距较大|差距大|差异较大|差异大|偏大|不同步"
    r"|(?:有|共)?(?:几|多少)次(?:变化|跳变|突变|波动|抬升|回落)|误码.{0,4}高|BLER.{0,4}高)",
    re.IGNORECASE,
)
_NEGATION_PREFIX_RE = re.compile(
    r"(?:不是|不要|别看|别管|不看|无需|不用|排除|并非|先不看|不必看|不需要|不想看|而非|而不是)[^，,。；;？?!！\n]{0,8}$",
    re.IGNORECASE,
)
_AMBIGUOUS_DUAL_PRONOUN_RE = re.compile(
    r"(?:这两个|这俩|二者|两者|它们俩)(?!\s*(?:小区|指标|字段|列|参数))",
    re.IGNORECASE,
)
_PURE_L2_ANALYTICS_RE = re.compile(
    r"(?:bler|误码|错包|nack|harqNack|tb0AckNack|调度\s*rank\s*高|rank\s*高.{0,8}[>＞]|schRank.{0,12}bler|bler.{0,12}schRank)",
    re.IGNORECASE,
)
_EXPLICIT_JOINT_5STEP_RE = re.compile(
    r"(?:联合分析|跨层|5步|五步|ambr|谱效|权值|SRS权|PMI权|开环权|SU占比|MU占比|SU和MU|拉齐)",
    re.IGNORECASE,
)


def _has_non_negated_match(pattern: re.Pattern[str], text: str) -> bool:
    """判断正则是否存在未被前置否定词（如 '不是要看' / '不要做' / '先别管'）修饰的正向命中（IB-04）。"""
    if not text:
        return False
    for m in pattern.finditer(text):
        prefix = text[max(0, m.start() - 12) : m.start()]
        if _NEGATION_PREFIX_RE.search(prefix):
            continue
        return True
    return False


_CLOCK_TOKEN = (
    r"(?<!\d)(?:\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
    r"|\d{1,2}\s*[点时](?:\s*\d{1,2}\s*分(?:\s*\d{1,2}\s*秒)?|\s*半|\s*整)?)(?!\d)"
)
_TIME_BETWEEN_RE = re.compile(rf"({_CLOCK_TOKEN})\s*(?:~|～|\-|到|至)\s*({_CLOCK_TOKEN})")
_TIME_AFTER_RE = re.compile(rf"(?:从\s*)?({_CLOCK_TOKEN})\s*(?:之后|以后|开始|往后|起|后)")
_TIME_BEFORE_RE = re.compile(rf"(?:到\s*|截至\s*|截止\s*)?({_CLOCK_TOKEN})\s*(?:之前|以前|为止|前)")
_TIME_AT_RE = re.compile(
    rf"(?:在\s*)?({_CLOCK_TOKEN})\s*(?:左右|附近|前后|时|时刻|这段|这个时间(?:内|段)?|该时间(?:内|段)?|这一分钟|分钟内|期间|内)"
)
_ANCHOR_NEIGHBORHOOD_TIME_RE = re.compile(
    rf"(?:{_CLOCK_TOKEN})\s*(?:左右|附近|前后|突变前后|跳变前后|恶化前后|下降前后|上升前后|变化前后|时刻前后|点前后|附近\d+[秒分]?)"
    r"|(?:突变|跳变|恶化|拐点|变点)\s*(?:前后|附近|左右)",
    re.IGNORECASE,
)
_CLOSED_OBSERVATION_TIME_RE = re.compile(
    rf"(?:{_CLOCK_TOKEN})\s*(?:~|～|\-|到|至)\s*(?:{_CLOCK_TOKEN})"
    rf"|(?:{_CLOCK_TOKEN})\s*(?:内|以内|期间|这段(?:时间)?|这个时间(?:内|段)?|该时间(?:内|段)?|这[一1]?秒(?:钟)?(?:内|里)?|这一分钟(?:内|里)?|分钟内|秒内|之后|以后|开始|往后|起|之前|以前|为止)",
    re.IGNORECASE,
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
_EVENT_SFN_REF_RE = re.compile(r"(?:SFN|frm|帧号?|无线帧)\s*[=:：#]?\s*(\d{1,4})", re.IGNORECASE)
_EVENT_ANAPHORA_RE = re.compile(
    r"(这个时间点|那个时间点|该时间点|这个突变|这次突变|该突变|刚才的突变|刚才.*突变|上述突变|上述跳变|这次跳变|这个跳变|此时|当时)",
    re.IGNORECASE,
)
_TIME_INHERIT_HINT_RE = re.compile(
    r"(这个时间|该时间|这段时间|该时段|这[一]?分钟|此时|当时|跟随|一起变|同时变|共同变|伴随|为什么|什么引起|什么导致|原因|详情|详细|继续)",
    re.IGNORECASE,
)

_DEEP_DIAGNOSTIC_INTENTS: frozenset[PrimaryIntent] = frozenset(
    {
        PrimaryIntent.METRIC_COUPLING,
        PrimaryIntent.ANOMALY_DIAGNOSE,
        PrimaryIntent.AB_COMPARISON,
        PrimaryIntent.MICRO_DRILLDOWN,
    }
)
_SHALLOW_REGRESSION_INTENTS: frozenset[PrimaryIntent] = frozenset(
    {
        PrimaryIntent.METRIC_OBSERVE,
        PrimaryIntent.DATA_AUDIT,
        PrimaryIntent.SESSION_CONTROL,
    }
)


def is_intra_dataset_cell_comparison(q: str) -> bool:
    """判断问句是否在比较同一份数据集内部的不同小区（如 101 小区 vs 302 小区），而非跨数据集 A/B 对比。"""
    if _has_non_negated_match(MULTI_DATASET_AB_RE, q):
        return False
    return len(CELL_MENTION_RE.findall(q)) >= 2 or bool(CROSS_CELL_PHRASE_RE.search(q))


_SHORT_UDT_ASSERTION_RE = re.compile(
    r"(?:(?<![A-Za-z0-9_])udt(?![A-Za-z0-9_])|单用户|单终端)",
    re.IGNORECASE,
)


def extract_subject_assertion(q: str) -> str | None:
    for m in ASSERTION_CLAUSE_RE.finditer(q):
        clause = m.group(1).strip()
        is_udt = bool(_SHORT_UDT_ASSERTION_RE.search(clause))
        if is_udt and not _has_non_negated_match(_SHORT_UDT_ASSERTION_RE, clause):
            continue
        min_len = 4 if is_udt else 6
        if len(clause) >= min_len:
            return clause
    return None


def shift_hms(hms_str: str, delta_sec: int) -> str | None:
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


def _parse_single_clock_token(raw_tok: str) -> tuple[str | None, bool, str | None]:
    tok = raw_tok.strip().replace("：", ":")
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

    m_cn = re.fullmatch(
        r"(\d{1,2})\s*[点时](?:\s*(\d{1,2})\s*分(?:\s*(\d{1,2})\s*秒)?|\s*(半)|\s*整)?",
        tok,
    )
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


def parse_wall_time_expression(
    q: str,
) -> tuple[tuple[str | None, str | None] | None, str | None, str | None]:
    """RL-4 精确墙钟表达式解析器（支持 HH:MM 自动补零、中文时钟及非法时间显式告警）。"""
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
            note = f"输入时间 {'、'.join(padded_raws)} 省略秒，已自动补零为 :00" if padded_raws else None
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
                return (
                    (t0, end_min),
                    f"输入时间 {m.group(1).strip()} 省略秒，已按整分钟窗口 {t0} ~ {end_min} 过滤",
                    None,
                )
            return (t0, t0), None, None
        if e0:
            invalid_reasons.append(e0)

    if invalid_reasons:
        warn = (
            f"{'；'.join(dict.fromkeys(invalid_reasons))}，未能应用时间过滤"
            "（支持格式：HH:MM、HH:MM:SS 或 X点X分，如 01:32 之后 / 01:32:59 ~ 01:33:10）"
        )
        return None, None, warn

    m_raw = _RAW_COLON_CLOCK_RE.search(q_norm)
    if m_raw:
        t_solo, p_solo, e_solo = _parse_single_clock_token(m_raw.group(1))
        if e_solo:
            return None, None, f"{e_solo}，未能应用时间过滤（支持 HH:MM 或 HH:MM:SS，如 01:32 / 01:32:59）"
        if t_solo:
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


def collect_known_event_dicts(
    memory: SessionWorkingMemory | None = None,
    inherited_context: InheritedSessionContext | None = None,
) -> list[dict[str, Any]]:
    """按优先级（活跃计划锚点 -> 活跃计划已知事件 -> 归档计划事件 -> 兼容上下文）收集候选突变事件。"""
    events: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()

    def _push(ev_dict: dict[str, Any]) -> None:
        key = (
            ev_dict.get("cell_key"),
            ev_dict.get("wall_time"),
            ev_dict.get("sfn"),
            ev_dict.get("value_before"),
            ev_dict.get("value_after"),
        )
        if key not in seen:
            seen.add(key)
            events.append(ev_dict)

    if memory is not None:
        if memory.active_plan is not None:
            if memory.active_plan.focus.event_anchor is not None:
                _push(memory.active_plan.focus.event_anchor.model_dump(mode="json"))
            for ev in memory.active_plan.focus.known_events:
                _push(ev.model_dump(mode="json"))
        for ap in memory.archived_plans:
            if ap.focus.event_anchor is not None:
                _push(ap.focus.event_anchor.model_dump(mode="json"))
            for ev in ap.focus.known_events:
                _push(ev.model_dump(mode="json"))

    if inherited_context is not None:
        for raw_ev in inherited_context.known_events:
            if isinstance(raw_ev, dict):
                _push(dict(raw_ev))

    return events


def resolve_event_reference(
    q: str,
    inherited_context: InheritedSessionContext | None = None,
    *,
    memory: SessionWorkingMemory | None = None,
) -> tuple[dict[str, Any] | None, tuple[str | None, str | None] | None, str | None]:
    """RL-4 将事件指代（如“18突变到74” / “SFN 151” / “这次突变”）确定性解析为事件锚点与 [-15s, +10s] 窗口。"""
    events = collect_known_event_dicts(memory=memory, inherited_context=inherited_context)
    if not events:
        return None, None, None

    matched_ev: dict[str, Any] | None = None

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

    if matched_ev is None:
        m_sfn = _EVENT_SFN_REF_RE.search(q)
        if m_sfn:
            target_sfn = int(m_sfn.group(1))
            for ev in events:
                if ev.get("sfn") is not None and int(ev["sfn"]) == target_sfn:
                    matched_ev = ev
                    break

    if matched_ev is None and _EVENT_ANAPHORA_RE.search(q):
        matched_ev = events[0]

    if matched_ev is None:
        return None, None, None

    wt = str(matched_ev.get("wall_time") or "")
    exp_saved = matched_ev.get("expanded_wall_time_range")
    if isinstance(exp_saved, (list, tuple)) and len(exp_saved) == 2 and exp_saved[0] and exp_saved[1]:
        ev_tr: tuple[str | None, str | None] | None = (str(exp_saved[0]), str(exp_saved[1]))
    else:
        t_start = shift_hms(wt, -15)
        t_end = shift_hms(wt, 10)
        ev_tr = (t_start, t_end) if (t_start and t_end) else None

    ck = matched_ev.get("cell_key") or "目标小区"
    sfn = matched_ev.get("sfn")
    sfn_txt = f"SFN {sfn}" if sfn is not None else ""
    wt_short = wt.split(".")[0] if wt else ""
    note = (
        f"已解析事件指代为小区 {ck} 于 {wt_short} ({sfn_txt})，聚焦局部窗口 {ev_tr[0]} ~ {ev_tr[1]}"
        if ev_tr
        else f"已解析事件指代为小区 {ck} ({sfn_txt})"
    )
    return matched_ev, ev_tr, note


def event_dict_to_anchor(ev_dict: dict[str, Any] | None, fallback_metric: str = "taValue") -> EventAnchor | None:
    if not ev_dict:
        return None
    wt = str(ev_dict.get("wall_time") or "") or None
    t_lo = shift_hms(wt, -15) if wt else None
    t_hi = shift_hms(wt, 10) if wt else None
    exp_raw = ev_dict.get("expanded_wall_time_range")
    if isinstance(exp_raw, (list, tuple)) and len(exp_raw) == 2 and (exp_raw[0] or exp_raw[1]):
        exp_wtr = (str(exp_raw[0]) if exp_raw[0] else None, str(exp_raw[1]) if exp_raw[1] else None)
    else:
        exp_wtr = (t_lo, t_hi) if (t_lo and t_hi) else None
    payload: dict[str, Any] = {
        "metric": str(ev_dict.get("metric") or fallback_metric),
        "cell_key": str(ev_dict["cell_key"]) if ev_dict.get("cell_key") is not None else None,
        "peer_cell": str(ev_dict["peer_cell"]) if ev_dict.get("peer_cell") else None,
        "wall_time": wt,
        "sfn": int(ev_dict["sfn"]) if ev_dict.get("sfn") is not None else None,
        "radio_slot": int(ev_dict["radio_slot"]) if ev_dict.get("radio_slot") is not None else None,
        "event_frame_seq": int(ev_dict["event_frame_seq"]) if ev_dict.get("event_frame_seq") is not None else None,
        "value_before": ev_dict.get("value_before"),
        "value_after": ev_dict.get("value_after"),
        "step_delta": ev_dict.get("step_delta"),
        "pattern": str(ev_dict["pattern"]) if ev_dict.get("pattern") else None,
        "significance_score": float(ev_dict.get("significance_score") or 0.0),
        "expanded_wall_time_range": exp_wtr,
    }
    if ev_dict.get("event_id"):
        payload["event_id"] = str(ev_dict["event_id"])
    if ev_dict.get("source_turn_id") or ev_dict.get("turn_id"):
        payload["source_turn_id"] = str(ev_dict.get("source_turn_id") or ev_dict.get("turn_id"))
    if ev_dict.get("source_artifact_id"):
        payload["source_artifact_id"] = str(ev_dict["source_artifact_id"])
    return EventAnchor(**payload)


# ---------------- Pre-LLM Redlines (RL-1 ~ RL-4) ----------------


def extract_rl2_control_actions(q: str, enabled_ids: list[str]) -> list[dict[str, Any]]:
    """RL-2：确定性提取哨兵剔除（exclude_value）与 A/B 角色指派（assign_role_arm）。"""
    control_actions: list[dict[str, Any]] = []
    m_excl = EXCLUDE_SENTINEL_RE.search(q)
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

    m_role = ROLE_ASSIGN_RE.search(q)
    if m_role and enabled_ids:
        control_actions.append(
            {
                "action": "assign_role_arm",
                "dataset_id": enabled_ids[-1],
                "role_arm": m_role.group(1).upper(),
            }
        )
    return control_actions


def is_pure_session_control(q: str, control_actions: list[dict[str, Any]]) -> bool:
    return bool(control_actions) and not bool(
        re.search(r"对比|占比|变化|为什么|排查|统计|看看|分析|相关|体检", q)
    )


def preparse_pre_llm_redlines(
    question: str,
    *,
    enabled_ids: list[str],
    scope: ScopeFilter | None = None,
    explicit_metrics: list[str] | None = None,
    memory: SessionWorkingMemory | None = None,
    inherited_context: InheritedSessionContext | None = None,
) -> dict[str, Any]:
    """统一执行 RL-1 ~ RL-4 前置确定性扫描，返回结构化预解析字典供在线/离线解释器消费。"""
    q = (question or "").strip()
    detected_assertion = extract_subject_assertion(q)
    detected_time_range, time_parse_note, unparsed_time_warning = parse_wall_time_expression(q)
    time_range_source: Literal["explicit", "event_anchor", "inherited_turn", "none"] = (
        "explicit" if detected_time_range is not None else "none"
    )
    resolved_event_anchor: dict[str, Any] | None = None

    is_single_sec_point = bool(
        detected_time_range is not None
        and detected_time_range[0]
        and detected_time_range[1]
        and detected_time_range[0] == detected_time_range[1]
    )
    if (detected_time_range is None or is_single_sec_point) and not FULL_RANGE_RESET_RE.search(q):
        ev_anchor, ev_tr, ev_note = resolve_event_reference(
            q, inherited_context=inherited_context, memory=memory
        )
        if ev_anchor is not None:
            resolved_event_anchor = ev_anchor
            if ev_tr is not None:
                detected_time_range = ev_tr
                time_range_source = "event_anchor"
                time_parse_note = ev_note
                unparsed_time_warning = None

    # IB-03：首轮用户显式给出 SFN（如 "01:33:52 sfn198"）但历史 known_events 为空时，构造首轮 event_anchor
    if resolved_event_anchor is None and not FULL_RANGE_RESET_RE.search(q):
        m_sfn_first = _EVENT_SFN_REF_RE.search(q)
        if m_sfn_first:
            sfn_num = int(m_sfn_first.group(1))
            wt_center = (
                detected_time_range[0]
                if (is_single_sec_point and detected_time_range is not None)
                else None
            )
            exp_wtr = None
            if wt_center:
                t_lo = shift_hms(wt_center, -15)
                t_hi = shift_hms(wt_center, 10)
                if t_lo and t_hi:
                    exp_wtr = [t_lo, t_hi]
            resolved_event_anchor = {
                "metric": (explicit_metrics[0] if explicit_metrics else "taValue"),
                "sfn": sfn_num,
                "wall_time": wt_center,
                "expanded_wall_time_range": exp_wtr,
            }

    control_actions = extract_rl2_control_actions(q, enabled_ids)
    has_brush = bool(scope and (scope.slot_range is not None or scope.rb_range is not None))
    hit_rl1_micro = has_brush or bool(RECORD_DRILL_RE.search(q))
    oos_matches = [m.group(0) for m in OOS_RE.finditer(q)]
    has_in_domain = (
        bool(explicit_metrics)
        or has_brush
        or bool(L1_L2_IN_DOMAIN_ANCHOR_RE.search(q))
    )
    hit_rl3_oos = bool(oos_matches) and not has_in_domain
    oos_boundary_note: str | None = None
    if oos_matches and has_in_domain:
        oos_terms = "、".join(dict.fromkeys(oos_matches))
        oos_boundary_note = (
            f"域外边界说明：问题提及「{oos_terms}」，当前仅基于已挂载 L1 SRS / L2 537 数据进行分析，"
            "无法直接解码 L3 信令/核心网/硬件告警，相关域外假设请结合网管与信令跟踪核验。"
        )
    hit_rl2_pure_control = is_pure_session_control(q, control_actions)

    return {
        "question": q,
        "detected_assertion": detected_assertion,
        "detected_time_range": detected_time_range,
        "time_range_source": time_range_source,
        "time_parse_note": time_parse_note,
        "unparsed_time_warning": unparsed_time_warning,
        "resolved_event_anchor": resolved_event_anchor,
        "control_actions": control_actions,
        "explicit_metrics": list(explicit_metrics or []),
        "has_brush": has_brush,
        "hit_rl1_micro": hit_rl1_micro,
        "hit_rl2_pure_control": hit_rl2_pure_control,
        "hit_rl3_oos": hit_rl3_oos,
        "oos_boundary_note": oos_boundary_note,
    }


def classify_primary_intent_rules(
    q: str,
    enabled_cnt: int,
    has_ctrl: bool,
    *,
    explicit_metric_count: int = 0,
) -> PrimaryIntent:
    """确定性十类意图分类基准规则（内置否定前缀保护 IB-04）。"""
    if has_ctrl and not re.search(r"对比|占比|变化|为什么|排查|统计|看看|分析|相关|体检", q):
        return PrimaryIntent.SESSION_CONTROL
    if _has_non_negated_match(MULTI_BENCHMARK_RE, q) or (
        enabled_cnt >= 3 and re.search(r"统计.*(?:中位数|P95|占比)", q)
    ):
        return PrimaryIntent.MULTI_BENCHMARK
    is_pairwise_trend = explicit_metric_count >= 2 and bool(
        COUPLING_RE.search(q) or PAIRWISE_TREND_INTERPRET_RE.search(q)
    )
    if is_intra_dataset_cell_comparison(q):
        if CAUSAL_DEEP_DIVE_RE.search(q) or is_pairwise_trend:
            return PrimaryIntent.METRIC_COUPLING
        return PrimaryIntent.ANOMALY_DIAGNOSE if _has_non_negated_match(ANOMALY_OR_GAP_RE, q) else PrimaryIntent.METRIC_OBSERVE
    if _has_non_negated_match(MULTI_DATASET_AB_RE, q) or _has_non_negated_match(AB_VERB_RE, q):
        return PrimaryIntent.AB_COMPARISON
    if _has_non_negated_match(FEATURE_AUDIT_RE, q):
        return PrimaryIntent.FEATURE_AUDIT
    if COUPLING_RE.search(q) or is_pairwise_trend:
        return PrimaryIntent.METRIC_COUPLING
    if _has_non_negated_match(ANOMALY_OR_GAP_RE, q):
        return PrimaryIntent.ANOMALY_DIAGNOSE
    if _has_non_negated_match(DATA_AUDIT_RE, q):
        return PrimaryIntent.DATA_AUDIT
    if re.search(r"变化|趋势|分布|怎么样|看看|画出", q, re.IGNORECASE):
        return PrimaryIntent.METRIC_OBSERVE
    return PrimaryIntent.DATA_AUDIT if enabled_cnt > 0 else PrimaryIntent.EXPLORATORY_OR_OOS


# ---------------- Post-LLM Redlines (RL-5 & RL-6) ----------------


def enforce_rl5_post_intent_and_cardinality_guardrails(
    question: str,
    *,
    proposed_intent: PrimaryIntent | None,
    llm_raw_intent: str | None = None,
    datasets: list[DatasetAsset],
    mounts: list[SessionDatasetMount],
    playbooks: PlaybookLibrary,
    pre_ctx: dict[str, Any],
    inherited_context: InheritedSessionContext | None = None,
    memory: SessionWorkingMemory | None = None,
    plan_action: PlanAction | None = None,
    reactivated_plan_focus: FocusFrame | None = None,
) -> IntentParseResult:
    """RL-5：后置双向意图硬护栏、单集双小区防误判与跨数据集 A/B 基数门禁。"""
    q = pre_ctx["question"]
    enabled_mounts = [m for m in mounts if m.enabled]
    enabled_ids = [m.dataset_id for m in enabled_mounts]
    ds_map = {d.dataset_id: d for d in datasets}
    control_actions = list(pre_ctx["control_actions"])
    explicit_metrics = list(pre_ctx["explicit_metrics"])
    detected_assertion = pre_ctx["detected_assertion"]
    detected_time_range = pre_ctx["detected_time_range"]
    time_range_source: str = pre_ctx["time_range_source"]
    resolved_event_anchor = pre_ctx["resolved_event_anchor"]
    time_parse_note = pre_ctx["time_parse_note"]
    unparsed_time_warning = pre_ctx["unparsed_time_warning"]
    oos_boundary_note = pre_ctx.get("oos_boundary_note")

    eff_inh = inherited_context or (memory.to_legacy_inherited_context() if memory is not None else None)
    active_focus = reactivated_plan_focus or (
        memory.active_plan.focus if (memory is not None and memory.active_plan is not None) else None
    )

    # RL-1 Pre-lock: MICRO_DRILLDOWN
    if pre_ctx["hit_rl1_micro"]:
        inherited_m = explicit_metrics or (list(eff_inh.active_metrics) if eff_inh else [])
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
            oos_boundary_note=oos_boundary_note,
        )

    # RL-3 Pre-lock: OOS
    if pre_ctx["hit_rl3_oos"]:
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

    rule_primary = classify_primary_intent_rules(
        q,
        len(enabled_ids),
        bool(control_actions),
        explicit_metric_count=len(explicit_metrics),
    )

    is_supplement_or_correlate = plan_action in (
        PlanAction.SUPPLEMENT_FACTS,
        PlanAction.CROSS_PLAN_CORRELATE,
    ) or (reactivated_plan_focus is not None)

    # SUPPLEMENT_FACTS / CROSS_PLAN_CORRELATE / 归档计划重激活：严格锁定原计划焦点意图与时间窗（RL-6 前置协同）
    if is_supplement_or_correlate and active_focus is not None and active_focus.primary_intent != PrimaryIntent.SESSION_CONTROL:
        locked_primary = active_focus.primary_intent
        locked_metrics = list(active_focus.target_metrics) or list(explicit_metrics)
        locked_wtr = detected_time_range if detected_time_range is not None else active_focus.wall_time_range
        locked_trs = (
            time_range_source
            if detected_time_range is not None
            else (
                "event_anchor"
                if active_focus.time_range_source == "event_anchor"
                else ("inherited_turn" if locked_wtr is not None else "none")
            )
        )
        locked_ev = resolved_event_anchor or (
            active_focus.event_anchor.model_dump(mode="json") if active_focus.event_anchor is not None else None
        )
        spec = playbooks.get_intent_spec(locked_primary)
        pb_id = active_focus.matched_playbook_id or spec.get("playbook_id")
        depth = spec.get("default_depth", "DIAGNOSE")
        card = spec.get("required_cardinality", "SINGLE")
        has_prior_ab_focus_supp = bool(
            (active_focus is not None and active_focus.primary_intent == PrimaryIntent.AB_COMPARISON)
            or (
                memory is not None
                and memory.active_plan is not None
                and any(len(e.dataset_ids or []) >= 2 for e in memory.active_plan.artifact_index)
            )
            or (eff_inh is not None and eff_inh.active_intent == PrimaryIntent.AB_COMPARISON)
        )
        bindings = _resolve_dataset_bindings(
            q=q,
            primary=locked_primary,
            enabled_mounts=enabled_mounts,
            enabled_ids=enabled_ids,
            ds_map=ds_map,
            is_ambr_feature_focus=False,
            has_prior_ab_focus=has_prior_ab_focus_supp,
        )[0]
        return IntentParseResult(
            primary_intent=locked_primary,
            secondary_intents=list(active_focus.secondary_intents),
            analysis_depth=depth,
            dataset_cardinality=card,
            start_grain=active_focus.primary_grain,
            matched_playbook_id=pb_id,
            target_metrics=locked_metrics,
            inherited_from_context=True,
            detected_subject_assertion=detected_assertion,
            detected_time_range=locked_wtr,
            time_range_source=locked_trs,  # type: ignore[arg-type]
            resolved_event_anchor=locked_ev,
            time_parse_note=time_parse_note,
            unparsed_time_warning=None,
            control_actions=control_actions,
            dataset_bindings=bindings,
            confidence=0.96 if enabled_ids else 0.65,
            ambiguity_reason=(
                "当前会话未挂载任何已启用数据集，请先入库或勾选数据集后再进行分析。"
                if not enabled_ids
                else None
            ),
            rule_intent=rule_primary.value,
            llm_raw_intent=llm_raw_intent,
            guardrail_override_reason=None,
            oos_boundary_note=oos_boundary_note,
        )

    target_metrics: list[str] = list(explicit_metrics)
    is_explicit_data_audit = bool(DATA_AUDIT_RE.search(q))
    is_feature_ctx = bool(eff_inh is not None and eff_inh.active_intent == PrimaryIntent.FEATURE_AUDIT)

    def _apply_context_inheritance(cur_primary: PrimaryIntent) -> tuple[PrimaryIntent, bool]:
        inh = False
        if eff_inh is None or cur_primary in (
            PrimaryIntent.SESSION_CONTROL,
            PrimaryIntent.EXPLORATORY_OR_OOS,
        ):
            return cur_primary, inh

        if (
            eff_inh.active_intent == PrimaryIntent.FEATURE_AUDIT
            and not explicit_metrics
            and not is_explicit_data_audit
            and cur_primary in (PrimaryIntent.DATA_AUDIT, PrimaryIntent.METRIC_OBSERVE)
            and FOLLOWUP_FEATURE_RE.search(q)
        ):
            cur_primary = PrimaryIntent.FEATURE_AUDIT
            inh = True

        if cur_primary == PrimaryIntent.DATA_AUDIT and is_explicit_data_audit:
            return cur_primary, inh

        nonlocal target_metrics
        if not target_metrics and eff_inh.active_metrics and cur_primary != PrimaryIntent.FEATURE_AUDIT:
            target_metrics = list(eff_inh.active_metrics)
            inh = True

        if (
            eff_inh.active_intent == PrimaryIntent.ANOMALY_DIAGNOSE
            and cur_primary in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.DATA_AUDIT)
            and not is_explicit_data_audit
            and (not explicit_metrics or set(explicit_metrics) == set(eff_inh.active_metrics))
            and (FOLLOWUP_ANOMALY_RE.search(q) or detected_time_range is not None)
        ):
            cur_primary = PrimaryIntent.ANOMALY_DIAGNOSE
            inh = True
        return cur_primary, inh

    rule_with_ctx_primary, inherited_flag = _apply_context_inheritance(rule_primary)
    primary = proposed_intent if proposed_intent is not None else rule_with_ctx_primary
    secondary: list[PrimaryIntent] = []
    override_reasons: list[str] = []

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

    # 1) 严禁无 record_id / 框选 / 原始行回查信号时误改判为 MICRO_DRILLDOWN
    if primary == PrimaryIntent.MICRO_DRILLDOWN:
        _override_primary(rule_with_ctx_primary, "no_record_or_brush_signal")

    # 2) 严禁无控制动作时误改判为 SESSION_CONTROL，或有数据集且非超域问法时误判为 OOS
    if primary == PrimaryIntent.SESSION_CONTROL and not control_actions:
        _override_primary(rule_with_ctx_primary, "no_control_actions")
    if primary == PrimaryIntent.EXPLORATORY_OR_OOS and enabled_ids and not pre_ctx["hit_rl3_oos"]:
        _override_primary(rule_with_ctx_primary, "non_oos_with_enabled_datasets")

    # 3) AB_COMPARISON / MULTI_BENCHMARK 双向防误判（单集内双小区对比 101 vs 302 严禁误触 AB_COMPARISON）
    is_pairwise_trend_q = len(explicit_metrics) >= 2 and bool(
        COUPLING_RE.search(q) or PAIRWISE_TREND_INTERPRET_RE.search(q)
    )
    if primary == PrimaryIntent.AB_COMPARISON and not _has_non_negated_match(MULTI_DATASET_AB_RE, q):
        if is_intra_dataset_cell_comparison(q) or (
            len(enabled_ids) == 1 and ("小区" in q or _has_non_negated_match(ANOMALY_OR_GAP_RE, q))
        ):
            _override_primary(
                PrimaryIntent.METRIC_COUPLING
                if (CAUSAL_DEEP_DIVE_RE.search(q) or is_pairwise_trend_q)
                else (
                    PrimaryIntent.ANOMALY_DIAGNOSE
                    if _has_non_negated_match(ANOMALY_OR_GAP_RE, q)
                    else PrimaryIntent.METRIC_OBSERVE
                ),
                "intra_dataset_cell_comparison",
            )
        elif (
            not _has_non_negated_match(AB_VERB_RE, q)
            and rule_with_ctx_primary != PrimaryIntent.AB_COMPARISON
            and not (len(enabled_ids) == 2 and _AMBIGUOUS_DUAL_PRONOUN_RE.search(q))
        ):
            _override_primary(rule_with_ctx_primary, "unjustified_ab_comparison")

    if (
        primary == PrimaryIntent.MULTI_BENCHMARK
        and not _has_non_negated_match(MULTI_BENCHMARK_RE, q)
        and len(enabled_ids) < 3
        and rule_with_ctx_primary != PrimaryIntent.MULTI_BENCHMARK
    ):
        _override_primary(rule_with_ctx_primary, "unjustified_multi_benchmark")
    if _has_non_negated_match(MULTI_BENCHMARK_RE, q) and (
        primary in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.DATA_AUDIT)
        or (
            primary == PrimaryIntent.AB_COMPARISON
            and len(enabled_ids) >= 3
            and not re.search(r"A/B|A\s*组|B\s*组|两份|对照组", q, re.IGNORECASE)
        )
    ):
        _override_primary(PrimaryIntent.MULTI_BENCHMARK, "multi_benchmark_keyword_lock")

    # 4) FEATURE_AUDIT 双向护栏（含否定前缀保护 IB-04 与 V-42 按 AMBR 专向询问生效比例硬锁）
    has_feature_signal = _has_non_negated_match(FEATURE_AUDIT_RE, q) or (
        is_feature_ctx
        and bool(FOLLOWUP_FEATURE_RE.search(q) or re.search(r"ambr|537", q, re.IGNORECASE))
        and not explicit_metrics
    )
    is_ambr_feature_focus = (
        has_l2_mounted
        and bool(re.search(r"ambr|537", q, re.IGNORECASE))
        and has_feature_signal
        and not bool(JOINT_L2_KPI_RE.search(q))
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

    # 5) METRIC_COUPLING 双向护栏（IB-02 单指标 1-to-N 全局相关性探索 + IB-03 开关 vs 测量归因）
    has_coupling_signal = (
        bool(CAUSAL_DEEP_DIVE_RE.search(q))
        or is_pairwise_trend_q
        or (bool(COUPLING_RE.search(q)) and not is_intra_dataset_cell_comparison(q))
    )
    if has_coupling_signal and primary in (
        PrimaryIntent.METRIC_OBSERVE,
        PrimaryIntent.DATA_AUDIT,
        PrimaryIntent.ANOMALY_DIAGNOSE,
    ):
        _override_primary(PrimaryIntent.METRIC_COUPLING, "metric_coupling_keyword_lock")
    elif (
        primary == PrimaryIntent.METRIC_COUPLING
        and not COUPLING_RE.search(q)
        and not is_pairwise_trend_q
        and len(explicit_metrics) < 2
        and rule_with_ctx_primary != PrimaryIntent.METRIC_COUPLING
    ):
        _override_primary(rule_with_ctx_primary, "unjustified_metric_coupling")

    # 6) ANOMALY_DIAGNOSE 锁定
    if (
        _has_non_negated_match(ANOMALY_OR_GAP_RE, q)
        and not has_coupling_signal
        and primary in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.DATA_AUDIT)
    ):
        _override_primary(PrimaryIntent.ANOMALY_DIAGNOSE, "anomaly_keyword_lock")

    # 7) DATA_AUDIT 双向锁定（显式盘点禁降级；非显式盘点但含明确指标观测/控制后观测问法时禁 LLM 误判为 DATA_AUDIT）
    is_non_negated_data_audit = _has_non_negated_match(DATA_AUDIT_RE, q)
    if is_non_negated_data_audit and rule_primary == PrimaryIntent.DATA_AUDIT and primary == PrimaryIntent.METRIC_OBSERVE:
        _override_primary(PrimaryIntent.DATA_AUDIT, "data_audit_keyword_lock")
    elif (
        primary == PrimaryIntent.DATA_AUDIT
        and not is_non_negated_data_audit
        and rule_primary == PrimaryIntent.METRIC_OBSERVE
        and (bool(explicit_metrics) or bool(control_actions))
        and bool(re.search(r"变化|趋势|分布|怎么样|看看|看下|再看|画出", q, re.IGNORECASE))
    ):
        _override_primary(PrimaryIntent.METRIC_OBSERVE, "metric_observe_keyword_lock")

    # 8) LLM 返回后再次复核多轮上下文继承
    before_ctx = primary
    primary, inh_after = _apply_context_inheritance(primary)
    if primary != before_ctx:
        override_reasons.append(f"{before_ctx.value}->{primary.value}(context_inheritance)")
    inherited_flag = inherited_flag or inh_after

    # 9) 跨轮 wall_time_range 继承通道（当未触发非法时间告警、非重置全时段、非开启全新正交话题时生效）
    if (
        detected_time_range is None
        and unparsed_time_warning is None
        and eff_inh is not None
        and eff_inh.active_time_range is not None
        and not FULL_RANGE_RESET_RE.search(q)
        and plan_action not in (PlanAction.INIT_OR_SWITCH_PLAN, PlanAction.RESET_SCOPE)
        and primary in (PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.METRIC_COUPLING, PrimaryIntent.METRIC_OBSERVE)
        and (
            _TIME_INHERIT_HINT_RE.search(q)
            or _EVENT_ANAPHORA_RE.search(q)
            or primary == PrimaryIntent.METRIC_COUPLING
        )
    ):
        detected_time_range = eff_inh.active_time_range
        time_range_source = "inherited_turn"
        t0_s, t1_s = detected_time_range
        rng_desc = f"{t0_s or '起始'} ~ {t1_s or '结束'}"
        time_parse_note = f"沿用上一轮聚焦时间窗口 {rng_desc}"
        unparsed_time_warning = None
        inherited_flag = True

    # 10) 单点秒时刻进入 METRIC_COUPLING / ANOMALY_DIAGNOSE 时均自动扩展 [-15s, +10s]，防止单秒切光对比基线（IB-03）
    if (
        primary in (PrimaryIntent.METRIC_COUPLING, PrimaryIntent.ANOMALY_DIAGNOSE)
        and detected_time_range is not None
        and detected_time_range[0]
        and detected_time_range[1]
        and detected_time_range[0] == detected_time_range[1]
    ):
        t_center = detected_time_range[0]
        t_lo = shift_hms(t_center, -15)
        t_hi = shift_hms(t_center, 10)
        if t_lo and t_hi:
            detected_time_range = (t_lo, t_hi)
            time_range_source = "event_anchor"
            time_parse_note = f"检测到单点事件时刻 {t_center}，已自动扩展为事件前后对比窗口 {t_lo} ~ {t_hi}"

    guardrail_reason = "; ".join(override_reasons) if override_reasons else None

    # IB-07：填充并发次要意图（去重且经否定前缀过滤），供 Planner 预算允许时追加核心次要原子工具
    def _add_secondary(sec_i: PrimaryIntent) -> None:
        if sec_i != primary and sec_i not in secondary:
            secondary.append(sec_i)

    if primary == PrimaryIntent.FEATURE_AUDIT and re.search(r"干扰|NI|RSRP|耦合|关系", q, re.IGNORECASE):
        _add_secondary(PrimaryIntent.METRIC_COUPLING)
    if primary == PrimaryIntent.AB_COMPARISON and _has_non_negated_match(FEATURE_AUDIT_RE, q):
        _add_secondary(PrimaryIntent.FEATURE_AUDIT)
    if primary != PrimaryIntent.ANOMALY_DIAGNOSE and _has_non_negated_match(ANOMALY_OR_GAP_RE, q) and explicit_metrics:
        _add_secondary(PrimaryIntent.ANOMALY_DIAGNOSE)
    if primary != PrimaryIntent.DATA_AUDIT and is_non_negated_data_audit:
        _add_secondary(PrimaryIntent.DATA_AUDIT)
    if primary != PrimaryIntent.FEATURE_AUDIT and has_feature_signal:
        _add_secondary(PrimaryIntent.FEATURE_AUDIT)

    has_l1_mounted = any(
        "l1_srs" in (ds_map[did].source_types or [])
        for did in enabled_ids
        if did in ds_map
    )
    has_explicit_l2_or_5step_signal = bool(
        re.search(
            r"(537|联合分析|跨层|5步|五步|谱效|吞吐|速率|权值|SRS权|PMI权|开环权|SU占比|MU占比|SU和MU"
            r"|suRank|schRank|schedRank|cw0SuMcs|tb0SchMcs|dlMcs|ulMcs|cheReliaRho|instBfSinrGain|portFreqRsrpUser|bwpReConfigFlag|拉齐"
            r"|(?<![A-Za-z0-9_])(?:rank|MCS)(?![A-Za-z0-9_]))",
            q,
            re.IGNORECASE,
        )
    )
    has_ambr_mention = bool(re.search(r"ambr", q, re.IGNORECASE))
    _l2_only_metric_names = {
        "schRank", "schedRank", "suRank", "bler", "tb0Bler", "tb1Bler", "dlBler", "ulBler", "iBler",
        "tb0SchMcs", "tb1SchMcs", "cw0SuMcs", "cw1SuMcs", "dlMcs", "ulMcs", "harqNackFlag", "tb0AckNack",
        "allocRbNum", "rbNum", "tb0TbByteLength", "tb1TbByteLength", "ambr", "ueAmbr", "dlAmbr",
    }
    has_l1_specific_metric = any(m not in _l2_only_metric_names for m in explicit_metrics)
    # V-53：当问句仅以 AMBR 作为用户分组维度查询具体 L1 物理指标（如“每个ambr干扰的变化情况怎么样，分布如何”）
    # 且未询问 L2 调度 KPI / 5 步联合分析 / 按 AMBR 的 SPF 特性生效审计时，保持原生 L1 观测/诊断链路而非劫持为 5 步联合分析！
    is_per_ambr_l1_metric_query = (
        has_l1_mounted
        and has_l2_mounted
        and has_ambr_mention
        and has_l1_specific_metric
        and not has_explicit_l2_or_5step_signal
        and not is_ambr_feature_focus
    )
    is_joint_l1_l2_query = (has_explicit_l2_or_5step_signal or has_ambr_mention) and not is_per_ambr_l1_metric_query
    # IB-08：纯 L2 537（无 L1 SRS）且询问 BLER/误码/NACK 条件交叉或指标相关性时，走原生 L2 通用统计/耦合/SQL 而非固化 5 步 L1+L2 联合分析
    is_pure_l2_specific_analytics = (
        has_l2_mounted
        and not has_l1_mounted
        and bool(_PURE_L2_ANALYTICS_RE.search(q))
        and not bool(_EXPLICIT_JOINT_5STEP_RE.search(q))
    )
    if has_l2_mounted and is_joint_l1_l2_query and not is_pure_l2_specific_analytics and primary not in (
        PrimaryIntent.SESSION_CONTROL,
        PrimaryIntent.MICRO_DRILLDOWN,
        PrimaryIntent.EXPLORATORY_OR_OOS,
    ):
        if (
            not is_ambr_feature_focus
            and len(enabled_ids) >= 2
            and _has_non_negated_match(
                re.compile(r"对比|对照|拉齐|两组|A/B|优化前后|开关前后|两个版本|两份", re.IGNORECASE),
                q,
            )
        ):
            primary = PrimaryIntent.AB_COMPARISON
            secondary = []
        spec = playbooks.get_intent_spec(primary)
        depth = spec.get("default_depth", "DIAGNOSE")
        pb_id = "cross_layer_l1_l2_v1"
        card = (
            "PAIR_AB"
            if (primary == PrimaryIntent.AB_COMPARISON or (is_ambr_feature_focus and len(enabled_ids) >= 2))
            else "SINGLE"
        )
    else:
        spec = playbooks.get_intent_spec(primary)
        depth = spec.get("default_depth", "OBSERVE")
        pb_id = spec.get("playbook_id")
        card = spec.get("required_cardinality", "SINGLE")

    start_grain = infer_start_grain(q, detected_assertion)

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
            oos_boundary_note=oos_boundary_note,
        )

    has_prior_ab_focus = bool(
        (active_focus is not None and active_focus.primary_intent == PrimaryIntent.AB_COMPARISON)
        or (
            memory is not None
            and memory.active_plan is not None
            and any(len(e.dataset_ids or []) >= 2 for e in memory.active_plan.artifact_index)
        )
        or (eff_inh is not None and eff_inh.active_intent == PrimaryIntent.AB_COMPARISON)
    )
    bindings, ambiguity, multi_ds_scope_note = _resolve_dataset_bindings_with_notice(
        q=q,
        primary=primary,
        enabled_mounts=enabled_mounts,
        enabled_ids=enabled_ids,
        ds_map=ds_map,
        is_ambr_feature_focus=is_ambr_feature_focus,
        has_prior_ab_focus=has_prior_ab_focus,
    )
    if multi_ds_scope_note:
        oos_boundary_note = (
            f"{oos_boundary_note}；{multi_ds_scope_note}" if oos_boundary_note else multi_ds_scope_note
        )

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
        oos_boundary_note=oos_boundary_note,
    )


def infer_start_grain(q: str, detected_assertion: str | None = None) -> DrillLevel:
    if re.search(r"symIdx|符号|时频域|时频|大气波导|CLI", q, re.IGNORECASE):
        return DrillLevel.SYM_RB
    if re.search(r"RB|频域|子带|窄带", q, re.IGNORECASE):
        return DrillLevel.FREQ_RB
    if re.search(r"resourceId|天线|轮发资源", q, re.IGNORECASE):
        return DrillLevel.RESOURCE
    if re.search(r"轮发去重|sounding_round", q, re.IGNORECASE):
        return DrillLevel.SOUNDING_ROUND
    if re.search(r"CRNTI|用户|连接段|UDT", q, re.IGNORECASE) and not detected_assertion:
        return DrillLevel.SEGMENT
    return DrillLevel.CELL


def _resolve_dataset_bindings_with_notice(
    *,
    q: str,
    primary: PrimaryIntent,
    enabled_mounts: list[SessionDatasetMount],
    enabled_ids: list[str],
    ds_map: dict[str, DatasetAsset],
    is_ambr_feature_focus: bool,
    has_prior_ab_focus: bool = False,
) -> tuple[dict[str, str], str | None, str | None]:
    bindings, ambiguity = _resolve_dataset_bindings(
        q=q,
        primary=primary,
        enabled_mounts=enabled_mounts,
        enabled_ids=enabled_ids,
        ds_map=ds_map,
        is_ambr_feature_focus=is_ambr_feature_focus,
        has_prior_ab_focus=has_prior_ab_focus,
    )
    scope_note: str | None = None

    # IB-06 (A02)：挂载 2 份数据集 + 模糊指代（"这两个"/"二者"）且未显式指定数据集或小区号 -> 触发 WAITING_HITL 澄清
    if (
        ambiguity is None
        and not has_prior_ab_focus
        and len(enabled_ids) == 2
        and _AMBIGUOUS_DUAL_PRONOUN_RE.search(q)
        and not CELL_MENTION_RE.search(q)
        and not _has_non_negated_match(MULTI_DATASET_AB_RE, q)
    ):
        ds0 = ds_map.get(enabled_ids[0])
        ds1 = ds_map.get(enabled_ids[1])
        n0 = ds0.display_name if ds0 else enabled_ids[0]
        n1 = ds1.display_name if ds1 else enabled_ids[1]
        ambiguity = (
            f"当前会话同时启用了 2 份数据集（「{n0}」与「{n1}」），问句中的「这两个/二者」指代不明确："
            "请确认您是要对比这两份数据集（A/B 对比），还是仅查看其中某一份数据集内的不同小区对比？"
        )
        return bindings, ambiguity, None

    # IB-06 (A01)：挂载 >=2 份数据集但单集执行且未点名某份数据集 -> 显式声明仅聚焦第 1 份数据集，绝不静默丢弃 B 组
    if (
        ambiguity is None
        and len(enabled_ids) >= 2
        and list(bindings.keys()) == ["SINGLE"]
    ):
        q_low = q.lower()
        explicitly_named = any(
            (m.alias_in_session and m.alias_in_session.lower() in q_low)
            or (
                m.dataset_id in ds_map
                and ds_map[m.dataset_id].display_name.lower() in q_low
            )
            for m in enabled_mounts
        ) or bool(re.search(r"A\s*组|B\s*组|第\s*[12一二]\s*份", q, re.IGNORECASE))
        if not explicitly_named:
            sel_id = bindings["SINGLE"]
            sel_m = next((m for m in enabled_mounts if m.dataset_id == sel_id), None)
            sel_name = (
                sel_m.alias_in_session
                if (sel_m and sel_m.alias_in_session)
                else (ds_map[sel_id].display_name if sel_id in ds_map else sel_id)
            )
            other_names = [
                (
                    m.alias_in_session
                    if m.alias_in_session
                    else (ds_map[m.dataset_id].display_name if m.dataset_id in ds_map else m.dataset_id)
                )
                for m in enabled_mounts
                if m.dataset_id != sel_id
            ]
            scope_note = (
                f"多数据集作用域说明：当前会话共启用 {len(enabled_ids)} 份数据集，"
                f"因未指定具体数据集，本轮仅聚焦分析「{sel_name}」（未纳入「{'、'.join(other_names[:2])}」）；"
                "如需分析其他数据集或跨数据集 A/B 对比请显式说明。"
            )

    return bindings, ambiguity, scope_note


def _resolve_dataset_bindings(
    *,
    q: str,
    primary: PrimaryIntent,
    enabled_mounts: list[SessionDatasetMount],
    enabled_ids: list[str],
    ds_map: dict[str, DatasetAsset],
    is_ambr_feature_focus: bool,
    has_prior_ab_focus: bool = False,
) -> tuple[dict[str, str], str | None]:
    bindings: dict[str, str] = {}
    ambiguity: str | None = None

    if not enabled_ids and primary != PrimaryIntent.EXPLORATORY_OR_OOS:
        ambiguity = "当前会话未挂载任何已启用数据集，请先入库或勾选数据集后再进行分析。"
    elif primary == PrimaryIntent.AB_COMPARISON:
        topo = classify_session_mount_topology(list(ds_map.values()), mounts=enabled_mounts)
        if len(enabled_ids) < 2:
            ambiguity = (
                "A/B 对比至少需要 2 份已启用数据集，当前仅挂载 1 份，"
                "严禁静默降级为单份分析，请补充对照组数据集。"
            )
        elif topo["has_ab_arms"]:
            bindings = dict(topo["ab_arm_dataset_ids"])
        else:
            ambiguity = f"当前会话已启用 {len(enabled_ids)} 份数据集且未明确指定 A/B 配对，请勾选要对比的 2 份数据集。"
    elif primary == PrimaryIntent.MULTI_BENCHMARK:
        if len(enabled_ids) < 3:
            ambiguity = f"批量横向基准对比通常针对 >=3 份数据集（当前 {len(enabled_ids)} 份），请确认是否继续或改为 A/B 对比。"
        bindings = {f"D{i + 1}": did for i, did in enumerate(enabled_ids)}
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
        if matched is None and re.search(r"(?:只看|单看|仅看|看)\s*B\s*组", q, re.IGNORECASE):
            matched = next((m.dataset_id for m in enabled_mounts if m.role_arm == "B"), None)
        elif matched is None and re.search(r"(?:只看|单看|仅看|看)\s*A\s*组", q, re.IGNORECASE):
            matched = next((m.dataset_id for m in enabled_mounts if m.role_arm == "A"), None)
        if matched is not None:
            bindings = {"SINGLE": matched}
        elif (is_ambr_feature_focus or (has_prior_ab_focus and not is_intra_dataset_cell_comparison(q))) and len(enabled_ids) >= 2:
            topo = classify_session_mount_topology(list(ds_map.values()), mounts=enabled_mounts)
            if topo["has_ab_arms"]:
                bindings = dict(topo["ab_arm_dataset_ids"])
            elif topo["topology"] == "SINGLE_COUPLED_L1_L2":
                bindings = {f"D{i + 1}": did for i, did in enumerate(enabled_ids)}
            else:
                bindings = {f"D{i + 1}": did for i, did in enumerate(enabled_ids)}
        else:
            bindings = {"SINGLE": enabled_ids[0]} if enabled_ids else {}

    return bindings, ambiguity


def enforce_rl6_monotonic_focus_lock(
    *,
    pre_focus: FocusFrame | None,
    memory: SessionWorkingMemory,
    interp: InputInterpretationResult,
    intent: IntentParseResult,
) -> tuple[SessionWorkingMemory, IntentParseResult, list[str]]:
    """RL-6：在 apply_interpretation_to_memory 后二次强制校验单调防退化不变量 I1 与 I2，
    并将锁定后的 FocusFrame 反向同步至 IntentParseResult，彻底封死 T4 焦点退化漏洞。
    """
    locks_applied: list[str] = []
    if memory.active_plan is None:
        return memory, intent, locks_applied

    cur_focus = memory.active_plan.focus
    protected_actions = {
        PlanAction.SUPPLEMENT_FACTS,
        PlanAction.DEEPEN_INVESTIGATION,
        PlanAction.CROSS_PLAN_CORRELATE,
    }

    if pre_focus is not None and interp.plan_action in protected_actions:
        # 不变量 I1：局部时空焦点非空锁
        if pre_focus.wall_time_range is not None and cur_focus.wall_time_range is None:
            cur_focus.wall_time_range = pre_focus.wall_time_range
            cur_focus.time_range_source = pre_focus.time_range_source
            locks_applied.append("rl6_i1_wall_time_range_locked")
        if pre_focus.event_anchor is not None and cur_focus.event_anchor is None:
            cur_focus.event_anchor = pre_focus.event_anchor
            locks_applied.append("rl6_i1_event_anchor_locked")
        if pre_focus.slot_range is not None and cur_focus.slot_range is None:
            cur_focus.slot_range = pre_focus.slot_range
            locks_applied.append("rl6_i1_slot_range_locked")
        if pre_focus.rb_range is not None and cur_focus.rb_range is None:
            cur_focus.rb_range = pre_focus.rb_range
            locks_applied.append("rl6_i1_rb_range_locked")
        if pre_focus.target_cells and not cur_focus.target_cells:
            cur_focus.target_cells = list(pre_focus.target_cells)
            locks_applied.append("rl6_i1_target_cells_locked")
        if pre_focus.target_metrics and not cur_focus.target_metrics:
            cur_focus.target_metrics = list(pre_focus.target_metrics)
            locks_applied.append("rl6_i1_target_metrics_locked")

        # 不变量 I2：诊断阶段与深度意图单调棘轮锁
        if STAGE_RANK[cur_focus.stage] < STAGE_RANK[pre_focus.stage]:
            cur_focus.stage = pre_focus.stage
            locks_applied.append("rl6_i2_stage_ratchet_locked")

        in_deep_stage = STAGE_RANK[pre_focus.stage] >= STAGE_RANK[InvestigationStage.CAUSAL_DEEP_DIVE]
        if (in_deep_stage or pre_focus.primary_intent in _DEEP_DIAGNOSTIC_INTENTS) and (
            cur_focus.primary_intent in _SHALLOW_REGRESSION_INTENTS
        ):
            cur_focus.primary_intent = pre_focus.primary_intent
            cur_focus.matched_playbook_id = pre_focus.matched_playbook_id or cur_focus.matched_playbook_id
            locks_applied.append("rl6_i2_deep_intent_ratchet_locked")

    # 同步 IntentParseResult 与 FocusFrame（纯 SESSION_CONTROL / OOS 除外）
    if intent.primary_intent not in (PrimaryIntent.SESSION_CONTROL, PrimaryIntent.EXPLORATORY_OR_OOS):
        upd: dict[str, Any] = {}
        if interp.plan_action in protected_actions:
            if cur_focus.primary_intent != intent.primary_intent and (
                intent.primary_intent in _SHALLOW_REGRESSION_INTENTS
                or interp.plan_action == PlanAction.SUPPLEMENT_FACTS
            ):
                upd["primary_intent"] = cur_focus.primary_intent
                if cur_focus.matched_playbook_id:
                    upd["matched_playbook_id"] = cur_focus.matched_playbook_id
            if not intent.target_metrics and cur_focus.target_metrics:
                upd["target_metrics"] = list(cur_focus.target_metrics)
                upd["inherited_from_context"] = True
            if intent.detected_time_range is None and cur_focus.wall_time_range is not None and not intent.unparsed_time_warning:
                upd["detected_time_range"] = cur_focus.wall_time_range
                upd["time_range_source"] = (
                    "event_anchor" if cur_focus.time_range_source == "event_anchor" else "inherited_turn"
                )
            if intent.resolved_event_anchor is None and cur_focus.event_anchor is not None:
                upd["resolved_event_anchor"] = cur_focus.event_anchor.model_dump(mode="json")
        if upd:
            intent = intent.model_copy(update=upd)

    return memory, intent, locks_applied


# ============================================================================
# BesaMaster v7.0-Lean: 0-LLM Intake Guard, RL-4 Hints & SOL-01 Arm Lock
# ============================================================================

_V70_RESTRICT_ARM_A_RE = re.compile(
    r"(?:(?:只看|仅看|单看|只分析|仅分析|只查|仅查|只保留|仅保留|只统计|仅统计)\s*(?:A\s*组|Arm\s*A|基线(?:组|数据)?|对照组\s*A)"
    r"|(?:不要|不看|别看|排除|剔除|去掉|忽略|无需|不用)\s*(?:B\s*组|Arm\s*B|测试组|实验组|新版本)"
    r"|\bonly\s+(?:arm\s*a|group\s*a|baseline)\b"
    r"|\b(?:arm\s*a|group\s*a)\s+only\b"
    r"|\b(?:exclude|drop|ignore|without|skip)\s+(?:arm\s*b|group\s*b)\b)",
    re.IGNORECASE,
)

_V70_RESTRICT_ARM_B_RE = re.compile(
    r"(?:(?:只看|仅看|单看|只分析|仅分析|只查|仅查|只保留|仅保留|只统计|仅统计)\s*(?:B\s*组|Arm\s*B|实验组|对比组|测试组|新版本)"
    r"|(?:不要|不看|别看|排除|剔除|去掉|忽略|无需|不用)\s*(?:A\s*组|Arm\s*A|基线(?:组|数据)?)"
    r"|\bonly\s+(?:arm\s*b|group\s*b|treatment|test\s*group)\b"
    r"|\b(?:arm\s*b|group\s*b)\s+only\b"
    r"|\b(?:exclude|drop|ignore|without|skip)\s+(?:arm\s*a|group\s*a|baseline)\b)",
    re.IGNORECASE,
)

_V70_CRNTI_RE = re.compile(r"(?:c-?rnti|rnti)\s*[=:：#]?\s*(\d{1,6})", re.IGNORECASE)
_V70_AMBR_EXPLICIT_RE = re.compile(r"(?:ambr|ueAmbr|dlAmbr)\s*[=:：#]?\s*(\d+(?:\.\d+)?)", re.IGNORECASE)
_V70_AMBR_UNIT_RE = re.compile(
    r"(?<!\d)(\d{2,5})\s*(?:M(?:bps)?)\s*(?:用户|UE|终端|套餐|档位|业务|AMBR)",
    re.IGNORECASE,
)
_V70_SLOT_RE = re.compile(
    r"(?:(?:slotId|radio_slot|slot|时隙)\s*[=:：#]?\s*(\d{1,4})|(?<![A-Za-z0-9])S(\d{1,2})\s*[·・.\-_]\s*sym)",
    re.IGNORECASE,
)
_V70_SYM_RE = re.compile(r"(?:symIdx|sym|符号)\s*[=:：#]?\s*(\d{1,2})", re.IGNORECASE)
_V70_CELL_TOKEN_RE = re.compile(
    r"(?:(?<!\d)((?:\d+_)?\d{1,5})\s*号?小区|小区\s*((?:\d+_)?\d{1,5})|cell(?:_key|_id)?\s*[=:：#]?\s*((?:\d+_)?\d{1,5}))",
    re.IGNORECASE,
)
_V70_METRIC_KW_RE = re.compile(
    r"(?:usrRsrp|srsUeNiDb|preSinr|postSinrPerUe|postSinr|taValue|codeUsrSpfFlag|srsSpfSwitch"
    r"|spfModelType|spfPreSinrThd|isRsrp|freqAntNi|portFreqRsrpUser|cheReliaRho|instBfSinrGain"
    r"|bfgain|suRank|schRank|schedRank|cw0SuMcs|tb0SchMcs|tb0TbByteLength|tb1TbByteLength"
    r"|allocRbNum|bler|dlBler|ulBler|harqNackFlag|tb0AckNack|freqUserRbNum|bwpId|bwpReConfigFlag"
    r"|resourceDtxStatus|ktcIdx|kFactor|srsMaxTmDelay|rxAntNum|ueLayerNum|compFlag"
    r"|(?<![A-Za-z0-9_])(?:RSRP|SINR|NI|TA|SPF|BLER|NACK|MCS|PMI|Rank|AMBR|BWP|DTX|CLI|Ktc|K因子)(?![A-Za-z0-9_])"
    r"|底噪|干扰|吞吐|速率|谱效|误码|错包|权值|时间提前量|生效率|生效比例|时延扩展|莱斯)",
    re.IGNORECASE,
)
_V70_EXPLICIT_RECORD_ID_RE = re.compile(r"record_id\s*=\s*(\d+)", re.IGNORECASE)
_V70_TIER0_GREETING_RE = re.compile(
    r"^\s*(?:你好|您好|哈喽|嗨|早上好|下午好|晚上好|hi|hello|hey|help|帮助"
    r"|你是谁|你是什么|你能做什么|你会什么|支持哪些功能|有什么功能|功能介绍|怎么用|如何使用)[！!？?。.~～\s]*$",
    re.IGNORECASE,
)
_V70_ANALYTICAL_VERB_RE = re.compile(
    r"(分析|统计|对比|对照|排查|查询|计算|画出|画图|盘点|扫描|筛选|预估|估算|检验|SQL|SELECT|GROUP\s+BY)",
    re.IGNORECASE,
)


def _v70_attr(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def detect_user_restricted_single_arm(
    question: str,
    ab_arm_dataset_ids: dict[str, str] | None = None,
    *,
    mounts: list[Any] | None = None,
    datasets: list[Any] | None = None,
) -> tuple[bool, str | None]:
    """SOL-01 0-LLM 单臂限定检测：仅当用户明确要求单看 A 组或 B 组（或排除另一组）时返回 (True, 'A'|'B')。

    默认返回 (False, None)，确保 A/B 双臂挂载会话在多轮追问下永不静默丢弃 B 组。
    """
    q = str(question or "").strip()
    if not q:
        return False, None

    hit_a = bool(_V70_RESTRICT_ARM_A_RE.search(q))
    hit_b = bool(_V70_RESTRICT_ARM_B_RE.search(q))

    # 若显式使用“只看/仅看/只分析/only + 数据集别名/ID”精确点名单一臂，也视为显式单臂限定
    ab_map = {str(k).upper(): str(v) for k, v in (ab_arm_dataset_ids or {}).items() if v}
    if not hit_a and not hit_b and ab_map:
        alias_by_arm: dict[str, list[str]] = {"A": [], "B": []}
        ds_name_by_id: dict[str, str] = {}
        for d in datasets or []:
            did = str(_v70_attr(d, "dataset_id", "") or "")
            dname = str(_v70_attr(d, "display_name", "") or "")
            if did and dname:
                ds_name_by_id[did] = dname
        for arm_key in ("A", "B"):
            did = ab_map.get(arm_key)
            if not did:
                continue
            alias_by_arm[arm_key].append(did)
            if did in ds_name_by_id:
                alias_by_arm[arm_key].append(ds_name_by_id[did])
            for m in mounts or []:
                if str(_v70_attr(m, "dataset_id", "") or "") == did:
                    al = str(_v70_attr(m, "alias_in_session", "") or "").strip()
                    if al:
                        alias_by_arm[arm_key].append(al)

        def _matches_only_names(names: list[str]) -> bool:
            for nm in names:
                if len(nm) < 2:
                    continue
                pat = re.compile(
                    rf"(?:(?:只看|仅看|单看|只分析|仅分析|只查|仅查|only)\s*[^，,。；;？?\n]{{0,4}}{re.escape(nm)})",
                    re.IGNORECASE,
                )
                if pat.search(q):
                    return True
            return False

        hit_a = _matches_only_names(alias_by_arm["A"])
        hit_b = _matches_only_names(alias_by_arm["B"])

    if hit_a and not hit_b:
        return True, "A"
    if hit_b and not hit_a:
        return True, "B"
    return False, None


def _extract_entry_source_types(item: Any) -> list[str]:
    out: list[str] = []
    raw_sts = _v70_attr(item, "source_types", None)
    if isinstance(raw_sts, (list, tuple, set)):
        for st in raw_sts:
            s = str(st or "").strip().lower()
            if s and s not in out:
                out.append(s)
    elif isinstance(raw_sts, str) and raw_sts.strip():
        s = raw_sts.strip().lower()
        if s not in out:
            out.append(s)
    single_st = _v70_attr(item, "source_type", None)
    if isinstance(single_st, str) and single_st.strip():
        s = single_st.strip().lower()
        if s not in out:
            out.append(s)
    sources = _v70_attr(item, "sources", None)
    if isinstance(sources, (list, tuple)):
        for src in sources:
            s = str(_v70_attr(src, "source_type", "") or "").strip().lower()
            if s and s not in out:
                out.append(s)
    return out


def classify_session_mount_topology(
    datasets: list[Any],
    *,
    mounts: list[Any] | None = None,
) -> dict[str, Any]:
    """D5 统一数据集挂载拓扑分类器：区分 AB_DUAL_ARM / SINGLE_COUPLED_L1_L2 / SINGLE。

    规则：
    - AB_DUAL_ARM：显式存在 role_arm=='A' 与 'B'；或 >=2 份已启用数据集存在重叠 source_types
      （例如两份 l1_srs 对比包）；或未提供 source_types 且均非 SINGLE 时恰好 2 份挂载。
    - SINGLE_COUPLED_L1_L2：所有启用数据集 role_arm 为 'SINGLE'（或未指定 A/B）且 source_types
      互补无交集（如 l1_srs vs l2_537），强制 has_ab_arms=False、ab_arm_dataset_ids={}。
    - SINGLE：单份数据集或其他非双臂挂载。
    """
    ds_by_id: dict[str, Any] = {}
    for d in datasets or []:
        did = str(_v70_attr(d, "dataset_id", "") or _v70_attr(d, "id", "") or "").strip()
        if did:
            ds_by_id[did] = d

    entries: list[dict[str, Any]] = []
    if mounts is not None:
        for m in mounts:
            if not bool(_v70_attr(m, "enabled", True)):
                continue
            did = str(_v70_attr(m, "dataset_id", "") or _v70_attr(m, "id", "") or "").strip()
            if not did:
                continue
            ds = ds_by_id.get(did)
            arm = str(_v70_attr(m, "role_arm", "") or _v70_attr(ds, "role_arm", "") or "").strip().upper()
            st_list = _extract_entry_source_types(ds) if ds is not None else []
            if not st_list:
                st_list = _extract_entry_source_types(m)
            entries.append({"dataset_id": did, "role_arm": arm, "source_types": st_list})
    else:
        for d in datasets or []:
            if not bool(_v70_attr(d, "enabled", True)):
                continue
            did = str(_v70_attr(d, "dataset_id", "") or _v70_attr(d, "id", "") or "").strip()
            if not did:
                continue
            arm = str(_v70_attr(d, "role_arm", "") or "").strip().upper()
            st_list = _extract_entry_source_types(d)
            entries.append({"dataset_id": did, "role_arm": arm, "source_types": st_list})

    l1_dataset_ids: list[str] = []
    l2_dataset_ids: list[str] = []
    st_to_dids: dict[str, list[str]] = {}
    arm_a: str | None = None
    arm_b: str | None = None

    for e in entries:
        did = e["dataset_id"]
        arm = e["role_arm"]
        if arm == "A" and arm_a is None:
            arm_a = did
        elif arm == "B" and arm_b is None:
            arm_b = did
        for st in e["source_types"]:
            if (st == "l1_srs" or st.startswith("l1")) and did not in l1_dataset_ids:
                l1_dataset_ids.append(did)
            if (st == "l2_537" or st.startswith("l2")) and did not in l2_dataset_ids:
                l2_dataset_ids.append(did)
            bucket = st_to_dids.setdefault(st, [])
            if did not in bucket:
                bucket.append(did)

    if arm_a and arm_b and arm_a != arm_b:
        return {
            "topology": "AB_DUAL_ARM",
            "has_ab_arms": True,
            "ab_arm_dataset_ids": {"A": arm_a, "B": arm_b},
            "l1_dataset_ids": l1_dataset_ids,
            "l2_dataset_ids": l2_dataset_ids,
        }

    overlap_pair: tuple[str, str] | None = None
    if len(entries) == 2:
        for dids in st_to_dids.values():
            if len(dids) == 2:
                overlap_pair = (dids[0], dids[1])
                break

    if overlap_pair is not None:
        return {
            "topology": "AB_DUAL_ARM",
            "has_ab_arms": True,
            "ab_arm_dataset_ids": {"A": overlap_pair[0], "B": overlap_pair[1]},
            "l1_dataset_ids": l1_dataset_ids,
            "l2_dataset_ids": l2_dataset_ids,
        }

    all_non_ab_arm = all(e["role_arm"] in ("", "SINGLE", "UNASSIGNED", "NONE") for e in entries)
    if (
        len(entries) >= 2
        and all_non_ab_arm
        and l1_dataset_ids
        and l2_dataset_ids
        and set(l1_dataset_ids).isdisjoint(set(l2_dataset_ids))
    ):
        return {
            "topology": "SINGLE_COUPLED_L1_L2",
            "has_ab_arms": False,
            "ab_arm_dataset_ids": {},
            "l1_dataset_ids": l1_dataset_ids,
            "l2_dataset_ids": l2_dataset_ids,
        }

    if (
        len(entries) == 2
        and all(not e["source_types"] for e in entries)
        and all(e["role_arm"] != "SINGLE" for e in entries)
    ):
        return {
            "topology": "AB_DUAL_ARM",
            "has_ab_arms": True,
            "ab_arm_dataset_ids": {"A": entries[0]["dataset_id"], "B": entries[1]["dataset_id"]},
            "l1_dataset_ids": l1_dataset_ids,
            "l2_dataset_ids": l2_dataset_ids,
        }

    return {
        "topology": "SINGLE",
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "l1_dataset_ids": l1_dataset_ids,
        "l2_dataset_ids": l2_dataset_ids,
    }


def classify_wall_time_window_mode(
    question: str,
    wall_tr: tuple[str | None, str | None] | list[str | None] | None,
    *,
    resolved_event_anchor: dict[str, Any] | None = None,
) -> Literal["closed_observation_window", "anchor_neighborhood", "none"]:
    """D3 区分闭合观测时间窗（如 `01:34:56内`/`期间`/`A~B`）与锚点邻域问句（如 `01:33:10突变前后`/`附近`）。"""
    q = str(question or "").strip().replace("：", ":")
    if wall_tr is None or (not wall_tr[0] and not wall_tr[1]):
        return "none"
    if FULL_RANGE_RESET_RE.search(q) or EXPLICIT_SCOPE_RESET_CMD_RE.search(q):
        return "none"
    if resolved_event_anchor is not None:
        return "anchor_neighborhood"
    if _ANCHOR_NEIGHBORHOOD_TIME_RE.search(q):
        return "anchor_neighborhood"
    if _CLOSED_OBSERVATION_TIME_RE.search(q):
        return "closed_observation_window"
    # 明确起止区间（含不同起止点或单边开区间）也属于观测窗；裸单点无前后/附近修饰默认按单秒观测窗处理
    return "closed_observation_window"


def extract_preparsed_hints(
    question: str,
    available_cells: list[str] | None = None,
    *,
    memory: SessionWorkingMemory | None = None,
    inherited_context: InheritedSessionContext | None = None,
) -> dict[str, Any]:
    """v7.0 0-LLM RL-4 参考线索提取器（严格仅作 advisory hints 注入主脑上下文，绝不劫持工具路由）。"""
    q = str(question or "").strip()
    wall_tr, time_note, unparsed_warn = parse_wall_time_expression(q)
    resolved_ev: dict[str, Any] | None = None
    explicit_reset = bool(EXPLICIT_SCOPE_RESET_CMD_RE.search(q))

    q_norm_colon = q.replace("：", ":")
    is_explicit_closed_obs = bool(
        wall_tr is not None
        and _CLOSED_OBSERVATION_TIME_RE.search(q_norm_colon)
        and not _ANCHOR_NEIGHBORHOOD_TIME_RE.search(q_norm_colon)
    )
    is_single_sec = bool(
        wall_tr is not None and wall_tr[0] and wall_tr[1] and wall_tr[0] == wall_tr[1]
    )
    if (wall_tr is None or (is_single_sec and not is_explicit_closed_obs)) and not FULL_RANGE_RESET_RE.search(q):
        ev_anchor, ev_tr, ev_note = resolve_event_reference(
            q, inherited_context=inherited_context, memory=memory
        )
        if ev_anchor is not None:
            resolved_ev = dict(ev_anchor)
            if ev_tr is not None:
                wall_tr = ev_tr
                time_note = ev_note
                unparsed_warn = None

    wall_time_window_mode = classify_wall_time_window_mode(
        q, wall_tr, resolved_event_anchor=resolved_ev
    )

    sfns: list[int] = []
    for m in _EVENT_SFN_REF_RE.finditer(q):
        val = int(m.group(1))
        if val not in sfns:
            sfns.append(val)

    known_cells = [str(c) for c in (available_cells or []) if str(c).strip()]
    cell_ids: list[str] = []
    for m in _V70_CELL_TOKEN_RE.finditer(q):
        raw_c = (m.group(1) or m.group(2) or m.group(3) or "").strip()
        if not raw_c:
            continue
        aligned = raw_c
        if known_cells and raw_c not in known_cells:
            suffix_hits = [ck for ck in known_cells if ck.endswith(f"_{raw_c}") or ck.startswith(f"{raw_c}_")]
            if len(suffix_hits) == 1:
                aligned = suffix_hits[0]
        if aligned not in cell_ids:
            cell_ids.append(aligned)

    crntis: list[int] = []
    for m in _V70_CRNTI_RE.finditer(q):
        v = int(m.group(1))
        if v not in crntis:
            crntis.append(v)

    ambrs: list[int | float] = []
    for pat in (_V70_AMBR_EXPLICIT_RE, _V70_AMBR_UNIT_RE):
        for m in pat.finditer(q):
            raw_v = float(m.group(1))
            num_v: int | float = int(raw_v) if raw_v.is_integer() else raw_v
            if num_v not in ambrs:
                ambrs.append(num_v)

    slot_ids: list[int] = []
    for m in _V70_SLOT_RE.finditer(q):
        raw_s = m.group(1) or m.group(2)
        if raw_s is not None:
            sv = int(raw_s)
            if sv not in slot_ids:
                slot_ids.append(sv)

    sym_ids: list[int] = []
    for m in _V70_SYM_RE.finditer(q):
        sv = int(m.group(1))
        if sv not in sym_ids:
            sym_ids.append(sv)

    metric_keywords: list[str] = []
    seen_kw_low: set[str] = set()
    for m in _V70_METRIC_KW_RE.finditer(q):
        tok = m.group(0).strip()
        if tok and tok.lower() not in seen_kw_low:
            seen_kw_low.add(tok.lower())
            metric_keywords.append(tok)

    return {
        "wall_time_range": [wall_tr[0], wall_tr[1]] if wall_tr is not None else None,
        "wall_time_window_mode": wall_time_window_mode,
        "is_closed_observation_window": wall_time_window_mode == "closed_observation_window",
        "time_parse_note": time_note,
        "unparsed_time_warning": unparsed_warn,
        "sfn": sfns,
        "cell_ids": cell_ids,
        "crnti": crntis,
        "ambr": ambrs,
        "slot_ids": slot_ids,
        "sym_ids": sym_ids,
        "metric_keywords": metric_keywords,
        "resolved_event_anchor": resolved_ev,
        "explicit_scope_reset": explicit_reset,
        "detected_assertion": extract_subject_assertion(q),
    }


def check_v70_intake_redlines(
    question: str,
    *,
    datasets: list[Any],
    mounts: list[Any] | None = None,
    explicit_shortcut: str | None = None,
    scope: ScopeFilter | dict[str, Any] | None = None,
    available_cells: list[str] | None = None,
    memory: SessionWorkingMemory | None = None,
    prior_has_ab_arms: bool = False,
    prior_ab_arm_dataset_ids: dict[str, str] | None = None,
) -> dict[str, Any]:
    """BesaMaster v7.0-Lean Node 1 0-LLM 硬入口护栏：
    - 强制执行 RL-1~3（空工作区 / 缺失未映射数据源 / 纯会话控制 / 纯域外拒答 / 框选回查）；
    - 处理 Tier-0 轻量问候与能力咨询；
    - 仅当 explicit_shortcut == 'joint_5step' 时触发 5 步跨层联合快捷流（严禁凭自然语言劫持 G2~G5 等开放挖掘问法）；
    - 计算并持久化 SOL-01 has_ab_arms + ab_arm_dataset_ids + user_restricted_single_arm 与 RL-4 preparsed_hints。
    """
    q = str(question or "").strip()
    norm_shortcut = str(explicit_shortcut or "").strip() or None

    # 1. 解析启用挂载与数据集集合
    enabled_mounts: list[Any] = []
    if mounts is not None:
        enabled_mounts = [m for m in mounts if bool(_v70_attr(m, "enabled", True))]
        enabled_ids = [
            str(_v70_attr(m, "dataset_id", ""))
            for m in enabled_mounts
            if str(_v70_attr(m, "dataset_id", ""))
        ]
    else:
        enabled_ids = [
            str(_v70_attr(d, "dataset_id", ""))
            for d in (datasets or [])
            if str(_v70_attr(d, "dataset_id", ""))
        ]

    ds_by_id: dict[str, Any] = {
        str(_v70_attr(d, "dataset_id", "")): d
        for d in (datasets or [])
        if str(_v70_attr(d, "dataset_id", ""))
    }

    # 2. SOL-01 / D5 统一数据集挂载拓扑分类与双臂跨轮继承
    mount_topo = classify_session_mount_topology(datasets or [], mounts=mounts)
    mount_topology = str(mount_topo["topology"])
    ab_arm_dataset_ids: dict[str, str] = dict(mount_topo["ab_arm_dataset_ids"])

    if (
        not ab_arm_dataset_ids
        and mount_topology != "SINGLE_COUPLED_L1_L2"
        and prior_has_ab_arms
        and isinstance(prior_ab_arm_dataset_ids, dict)
    ):
        pa = str(prior_ab_arm_dataset_ids.get("A") or "")
        pb = str(prior_ab_arm_dataset_ids.get("B") or "")
        if pa and pb and pa in enabled_ids and pb in enabled_ids:
            ab_arm_dataset_ids = {"A": pa, "B": pb}
            mount_topology = "AB_DUAL_ARM"

    has_ab_arms = len(ab_arm_dataset_ids) >= 2
    user_restricted, restricted_arm = (
        detect_user_restricted_single_arm(
            q, ab_arm_dataset_ids, mounts=enabled_mounts, datasets=datasets
        )
        if has_ab_arms
        else (False, None)
    )

    if has_ab_arms and user_restricted and restricted_arm in ab_arm_dataset_ids:
        target_dataset_ids = [ab_arm_dataset_ids[restricted_arm]]
    elif has_ab_arms:
        target_dataset_ids = [ab_arm_dataset_ids["A"], ab_arm_dataset_ids["B"]]
        for did in enabled_ids:
            if did not in target_dataset_ids:
                target_dataset_ids.append(did)
    else:
        target_dataset_ids = list(enabled_ids)

    # 3. 提取 0-LLM RL-4 参考线索（纯参考，绝不劫持路由）
    preparsed_hints = extract_preparsed_hints(
        q, available_cells=available_cells, memory=memory
    )

    # 4. 检查 RL-1 / RL-2 / RL-3 / Tier-0 / 显式快捷按钮
    scope_slot = _v70_attr(scope, "slot_range", None) if scope is not None else None
    scope_rb = _v70_attr(scope, "rb_range", None) if scope is not None else None
    has_brush = bool(scope_slot is not None or scope_rb is not None)

    m_rec = _V70_EXPLICIT_RECORD_ID_RE.search(q)
    rec_id = int(m_rec.group(1)) if m_rec else None

    control_actions = extract_rl2_control_actions(q, enabled_ids)
    hit_rl2_pure_control = is_pure_session_control(q, control_actions)

    oos_matches = [m.group(0) for m in OOS_RE.finditer(q)]
    has_in_domain = (
        has_brush
        or rec_id is not None
        or bool(L1_L2_IN_DOMAIN_ANCHOR_RE.search(q))
        or bool(preparsed_hints["metric_keywords"])
    )
    hit_rl3_oos = bool(oos_matches) and not has_in_domain
    oos_boundary_note: str | None = None
    if oos_matches and has_in_domain:
        oos_terms = "、".join(dict.fromkeys(oos_matches))
        oos_boundary_note = (
            f"域外边界说明：问题提及「{oos_terms}」，当前仅基于已挂载 L1 SRS / L2 537 数据进行分析，"
            "无法直接解码 L3 信令/核心网/硬件告警，相关域外假设请结合网管与信令跟踪核验。"
        )

    is_tier0_greeting = bool(
        norm_shortcut is None
        and not has_brush
        and rec_id is None
        and not hit_rl2_pure_control
        and not hit_rl3_oos
        and not has_in_domain
        and not preparsed_hints["cell_ids"]
        and not preparsed_hints["sfn"]
        and not preparsed_hints["ambr"]
        and not _V70_ANALYTICAL_VERB_RE.search(q)
        and _V70_TIER0_GREETING_RE.match(q)
    )

    route = "INVESTIGATOR"
    fast_terminal_mode = "NONE"
    blocked = False
    block_reason: str | None = None
    tier0_reply: str | None = None

    if hit_rl2_pure_control:
        route = "FAST_TERMINAL"
        fast_terminal_mode = "SESSION_CONTROL"
    elif hit_rl3_oos:
        route = "FAST_TERMINAL"
        fast_terminal_mode = "OOS_REFUSAL"
        blocked = True
        block_reason = "当前问题涉及超出 L1 SRS / L2 537 数据域的信息（如 L3 信令/核心网/硬件告警），无法直接从当前 CSV 定界。"
    elif is_tier0_greeting:
        route = "TIER0_META"
        fast_terminal_mode = "TIER0_GREETING"
        tier0_reply = (
            "您好，我是 BesaMaster v7.0 5G NR L1 SRS 与 L2 537 无线智能诊断助手。"
            "支持自由 DuckDB SQL 探索、参数化统计显著性与混杂审计、A/B 双臂对比、SPF 特性核验、时频干扰定位与 ECharts 5 交互图表。"
            "请直接提出您想分析的指标、小区、时段或对比问题。"
        )
    elif not enabled_ids:
        route = "FAST_TERMINAL"
        fast_terminal_mode = "EMPTY_WORKSPACE"
        blocked = True
        block_reason = "当前工作区未挂载任何已启用数据集，请先入库或勾选 L1 SRS / L2 537 数据集后再发起分析。"
    else:
        # 检查是否全部启用数据集均未映射任何有效源类型（unmapped source）
        enabled_ds_objs = [ds_by_id[did] for did in enabled_ids if did in ds_by_id]
        if enabled_ds_objs and all(
            isinstance(_v70_attr(d, "source_types", None), (list, tuple))
            and len(_v70_attr(d, "source_types", [])) == 0
            for d in enabled_ds_objs
        ):
            route = "FAST_TERMINAL"
            fast_terminal_mode = "UNMAPPED_SOURCE"
            blocked = True
            block_reason = "当前已启用数据集尚未完成 L1 SRS / L2 537 数据源映射，无法执行分析，请重新入库或补充映射源。"
        elif norm_shortcut == "joint_5step":
            # 仅显式按钮参数触发 5 步联合分析，绝不劫持自然语言开放挖掘问法（G2~G5）
            route = "EXPLICIT_SHORTCUT_JOINT_5STEP"
        elif has_brush or (rec_id is not None and not _V70_ANALYTICAL_VERB_RE.search(q)):
            route = "RL1_MICRO_DRILLDOWN"
        else:
            route = "INVESTIGATOR"

    return {
        "route": route,
        "fast_terminal_mode": fast_terminal_mode,
        "blocked": blocked,
        "block_reason": block_reason,
        "explicit_shortcut": norm_shortcut if norm_shortcut == "joint_5step" else None,
        "mount_topology": mount_topology,
        "has_ab_arms": has_ab_arms,
        "ab_arm_dataset_ids": ab_arm_dataset_ids,
        "l1_dataset_ids": list(mount_topo["l1_dataset_ids"]),
        "l2_dataset_ids": list(mount_topo["l2_dataset_ids"]),
        "user_restricted_single_arm": user_restricted,
        "restricted_arm": restricted_arm,
        "target_dataset_ids": target_dataset_ids,
        "preparsed_hints": preparsed_hints,
        "control_actions": control_actions,
        "oos_boundary_note": oos_boundary_note,
        "record_id": rec_id,
        "has_brush": has_brush,
        "tier0_reply": tier0_reply,
    }

