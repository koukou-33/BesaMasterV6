"""防幻觉双轨核验器（v6.2）

升级要点：
1. 支持从 ToolArtifact.claimable_metrics（优先）或 summary_dict 简化 JSONPath 精确核验数值、符号、单位与 partial 覆盖门禁；
2. 主推 `{{claim:c1}}` 结构化占位符确定性回填（0 LLM 重试、100% 零幻觉、0 实体编号误杀）；
3. 对未使用占位符的自由文本提供“无线实体与协议常量豁免 + 百分比/四舍五入容差匹配”白名单扫描器；
4. [v6.2] 新增射频频段/NR 频段号（4.9G / 2.6GHz / 700M / n41 / n79）、前置实体编号（101小区 / 1_101小区 / 101站）与反欺骗上下文绑定 `domain_facts` 豁免，以及面向 `max_repairs=2` 自修复环的结构化诊断 `diagnose_template_against_claims`。
"""

from __future__ import annotations

from collections.abc import Sequence
import math
import re
from typing import Any, Literal

from .schemas import ClaimableMetric, PremiseVerdict, ToolArtifact, VerifiedClaim

_CLAIM_TAG_RE = re.compile(r"\{\{\s*(?:claim:)?([A-Za-z0-9_.$:\-\[\]]+)\s*\}\}")

# [v6.2] 射频频段/3GPP 频段代号与数字前置型中文无线实体标签（严格正负号/词边界防护，绝不盲目豁免 +4.9 或 4.9 dB）
_RF_BAND_UNIT_ALTS = (
    r"\d{1,4}(?:\.\d{1,3})?\s*(?:GHz|MHz)"
    r"|(?:0\.[789]|[1-9](?:\.\d{1,2})?)\s*G"
    r"|(?:50|100|160|200|300|400|500|700|800|850|900|1000|1800|1900|2100|2300|2600|3500|4900)\s*M"
    r"|[nNbB](?:1|2|3|5|7|8|12|20|25|28|34|38|39|40|41|66|71|77|78|79|257|258|260|261)"
)
_RF_BAND_AND_PREFIX_ENTITY_PATTERNS: list[re.Pattern[str]] = [
    # (a0) 实体-射频频段/天线形态绑定表达式（覆盖 DomainFact.display_text 与括号标注如 1=4.9GHz / `1`=4.9GHz / 101=4.9GHz / `101`（`4.9GHz`） / 302(2.6G) / 101是4.9G / 101改成3.5G / 101=n79 / 1_101=64T64R）
    re.compile(
        rf"(?<![A-Za-z0-9_.+\-])`?(?:\d+_)?\d{{1,6}}`?\s*(?:=|是|为|改成|改为|更正为|调整为|换成|换为|设为|变成|[（(]\s*`?)\s*(?:{_RF_BAND_UNIT_ALTS}|\d{{1,2}}T\d{{1,2}}R)(?![A-Za-z0-9_])",
        re.IGNORECASE,
    ),
    # (a) 射频载波频段、常见载波带宽与 3GPP NR/LTE 频段号：
    #     匹配 4.9G / 2.6G / 3.5G / 2.1G / 0.7G / 700M / 2600M / 1000M / 500M / 200M / 4.9 GHz / 2600 MHz / n41 / n78 / n79 / n28 / B3
    #     负向后行断言 (?<![A-Za-z0-9_.+\-]) 严防误吞带正负号的实测变化量（如 '+4.9'、'-2.6'、'+4.9 dBm'）
    re.compile(
        rf"(?<![A-Za-z0-9_.+\-])(?:{_RF_BAND_UNIT_ALTS})(?![A-Za-z0-9_])",
        re.IGNORECASE,
    ),
    # (b) 数字前置型中文无线实体标签（补齐仅支持后置“小区 101”的盲区）：
    #     匹配 101小区 / 302小区 / 1_101小区 / 101号小区 / 101站 / 64TR / 4端口 / 第151帧（不豁免裸“6 帧”以防漏检滞后统计量）
    re.compile(
        r"(?<![A-Za-z0-9_.+\-])(?:\d+_)?\d{1,6}\s*(?:号?小区|号?扇区|号?基站|号?站|号?载波|端口|天线|TR)(?![A-Za-z0-9_])"
        r"|(?<![A-Za-z0-9_.+\-])[1-8]\s*(?:流|层)(?![A-Za-z0-9_])"
        r"|第\s*\d{1,6}\s*(?:帧|子帧|时隙|符号|轮|步)",
        re.IGNORECASE,
    ),
]

# 严禁通过用户 domain_facts 豁免的实测统计量纲黑名单（凡紧随以下统计单位的数字必须 100% 源自 {{claim:id}}）
_STAT_UNIT_BODY = r"(?:%|pp|个?百分点|pct|dBm|dBi|dBc|dB|Ts|μs|us|ns|ms|s|Bytes?/RB|B/RB|Bytes?|字节|bps/Hz|bit/s/Hz|[GMk]?bps|σ|sigma|倍|x)"
_STAT_METRIC_UNIT_GUARD_RE = re.compile(rf"^\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_])", re.IGNORECASE)
_STATISTICAL_CLAIM_UNITS_RE = _STAT_METRIC_UNIT_GUARD_RE
_CONTAINS_STAT_METRIC_RE = re.compile(
    rf"(?<![A-Za-z0-9_])[+\-]?\d+(?:\.\d+)?\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

# 豁免无线协议固定代号、天线形态、时钟时间戳、标识符紧邻编号与已知标准哨兵常量
_EXEMPT_CONTEXT_PATTERNS: list[re.Pattern[str]] = [
    *_RF_BAND_AND_PREFIX_ENTITY_PATTERNS,
    re.compile(r"(?<![0-9.])\b\d{1,2}T\d{1,2}R\b|(?<![0-9.])\b[1248]R\b", re.IGNORECASE),  # 1T4R, 2T4R, 64T64R, 4R
    re.compile(r"(?<![0-9.])\b[234]D\b", re.IGNORECASE),                 # 3D, 4D 模型
    re.compile(r"(?<![A-Za-z0-9_.])5G(?![A-Za-z0-9_])|\bL[123]\b|\bTLV\s*\d+\b|\b537\b|\b0x[0-9a-fA-F]+\b", re.IGNORECASE),  # 5G, L1/L2/L3, TLV1, 537, 0x0
    re.compile(r"\b[cC][1-9]\b|\b5\s*[条件步]|\b1\s*[~～\-]\s*[45]\b"),    # c1..c5 / 5 条件 / 5 步 / 1~4 / 1~5
    re.compile(r"\[\d+(?:\.\.\d+)?\]"),                                  # 数组下标 [0], [1], [0..3]
    re.compile(r"\braw\(\s*\d+(?:\.\d+)?\s*(?:us|μs|ns|ms|s|dB|dBm|Ts|Hz|kHz|MHz|GHz)\s*\)", re.IGNORECASE),  # 字段字典定点单位标签如 raw(0.5208us)
    re.compile(
        r"\b(?:srsSpfSwitch|isAiranActInd|codeUsrSpfSw|codeUsrSpfFlag|spfFreqEnFlag|spfFreqCdtEnFlag|compFlag|resourceDtxStatus|ueLayerNum|selLayerNum|bwpReConfigFlag|schErrCode)\s*(?:=|!=|≠|==)\s*(?:0x[0-9a-fA-F]+|\d+)",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:rank|schRank|schedRank|suRank)\s*(?:>=|<=|>|<|==|=|＞|＜|≥|≤|\s+)?\d+(?:\s*[~～\-/、]\s*\d+)*\b",
        re.IGNORECASE,
    ),
    re.compile(r"\b\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?\b"),              # 01:32 或 10:05:12.500 时间戳
    re.compile(r":00\b"),                                               # 自动补零秒说明 :00
    re.compile(r"\d{1,2}\s*[点时](?:\s*\d{1,2}\s*分(?:\s*\d{1,2}\s*秒)?)?"),  # 中文时钟写法如 1点32分
    re.compile(r"【时间未识别提示：[^】]*】"),                           # 系统显式时间格式告警块（非指标声明）
    re.compile(r"\b\d{4}[-/]\d{2}[-/]\d{2}\b"),                         # 2026-11-26 或 2026/10/11 日期
    re.compile(r"(?:同小区\s*)?160\s*ms\s*(?:物理)?冷却窗(?:口)?|\[\-15s,\s*\+10s\]|±15\s*s\b", re.IGNORECASE),  # 协议/算法固定时间窗常量
    re.compile(r"\b(?:15|30|60|120)\s*kHz\b", re.IGNORECASE),           # 子载波间隔
    re.compile(r"\bP(?:05|10|25|50|75|90|95|99)\b", re.IGNORECASE),     # 分位数名称
    re.compile(r"\bTop[\-\s]?\d+\b", re.IGNORECASE),                    # Top-1 / Top-3 排名标识
    re.compile(r"(?<![A-Za-z0-9_])\d+_\d+(?![A-Za-z0-9_])"),            # cell_key 如 1_101 / 2_302
    # 无害射频时频/梳齿/假说/面板标签：S3·sym10、Ktc=2/4、Panel 1~4、H1~H6（严禁豁免携带任何统计单位的数值）
    re.compile(
        rf"(?<![A-Za-z0-9_.+\-])S\d{{1,3}}\s*[·\-/:]\s*sym\s*\d{{1,2}}(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
        rf"|(?<![A-Za-z0-9_.+\-])(?:Panel|面板)\s*\d{{1,2}}(?:\s*[~～\-]\s*\d{{1,2}})?(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
        rf"|(?<![A-Za-z0-9_.+\-])H[1-9](?:\s*[~～\-/、]\s*H?[1-9])*(?![A-Za-z0-9_.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
        rf"|(?<![A-Za-z0-9_.+\-])(?:假设)\s*[1-9](?:\s*[~～\-/、]\s*[1-9])*(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))",
        re.IGNORECASE,
    ),
    re.compile(
        rf"(?<![A-Za-z0-9_])AMBR\s*[=:：#`]*\s*\d+(?:\.\d+)?\s*[KMG]?(?![A-Za-z0-9_.])`?(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))",
        re.IGNORECASE,
    ),
    re.compile(
        r"(?:小区|logicCellId|l2PhyCellInst|resourceId|res|ueSymPos|symIdx|sym|符号|ktcIdx|ktcType|combIdx|combOffset|ktc|bwpId|BWP|crnti|AMBR|record_id|slot_in_frame|slotId|subFrmNum|frmNum|slot|时隙|SFN|TTI|freqUserRbStart|RB\s*起点|RB\s*起始|RB段|RB|流|层|条件|步|份|art_|ds_|ana_)"
        rf"\s*[=:：#\[~～\-`]*\s*\d+(?:\s*[~～:\-/、]\s*\d+)*(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))`?"
        r"|(?:突变|变点|独立事件|同帧分歧)\s*#\s*\d+(?![0-9.])",
        re.IGNORECASE,
    ),
    # 协议基数短语：如“5 条件”“5 项已知条件”“5 个必要条件”“c1~c5”“4 流”“4 端口”“4 个资源”“2 组/臂”（严禁豁免含统计单位或“次/个小区/用户/条/行/轮”）
    re.compile(
        rf"(?<![A-Za-z0-9_.+\-])\d{{1,2}}\s*(?:项|个|条)?(?:已知|必要|基础|前置|门限|生效|核心)?条件(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
        rf"|(?<![A-Za-z0-9_.+\-])c[1-5](?:\s*[~～\-/、]\s*c?[1-5])*(?![A-Za-z0-9_.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"
        rf"|(?<![A-Za-z0-9_.+\-])[1-8]\s*(?:个)?(?:流|空间流|端口|天线端口|资源|臂)(?![0-9.])(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))",
        re.IGNORECASE,
    ),
    re.compile(r"命中\s*0\s*条(?:有效)?样本|产出\s*\d+\s*张(?:专向对比|拉齐对比|标准时序)?图|\d+\s*个历史归档调查计划"),
]

_KNOWN_SENTINEL_CONSTANTS = {32767.0, -32768.0, 65535.0}
_NUMBER_TOKEN_RE = re.compile(
    rf"(?<![A-Za-z0-9_])([+\-]?\d+(?:\.\d+)?)(%?)(?:(?={_STAT_UNIT_BODY}(?![A-Za-z0-9_]))|(?![A-Za-z0-9_]))",
    re.IGNORECASE,
)

_FACT_SUFFIX_COMPOUND_RE = re.compile(
    r"(?<![A-Za-z0-9_.+\-])(\d+(?:\.\d+)?)\s*"
    r"(km/h|m/s|GHz|MHz|kHz|Hz|G|M|km|公里|千米|cm|厘米|mm|毫米|米|m|kW|千瓦|mW|毫瓦|W|瓦|度|°|TR|端口|天线|振子|通道|号?小区|号?扇区|号?基站|号?站|载波)"
    r"(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_FACT_PREFIX_COMPOUND_RE = re.compile(
    r"(PCI|ARFCN|SSB|TAC|gNB|站号|频点|挂高|站高|方位角|下倾角|站距|站间距|车速|时速)"
    r"\s*[=:：#]?\s*(?<![+\-])(\d+(?:\.\d+)?)(?![A-Za-z0-9_.])",
    re.IGNORECASE,
)
_FACT_CELL_HEIGHT_ASSIGN_RE = re.compile(
    r"(?<![A-Za-z0-9_.+\-])((?:\d+_)?\d{1,6})\s*(?:天线)?挂高\s*[=:：]?\s*(\d+(?:\.\d+)?)\s*(?:米|m)(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_FACT_COSITE_COMPOUND_RE = re.compile(
    r"(?<![A-Za-z0-9_.+\-])((?:\d+_)?\d{1,6})\s*(?:与|和|跟)\s*((?:\d+_)?\d{1,6})\s*(共站[^\s，,。；;、「」()（）]{0,12})",
    re.IGNORECASE,
)
_FACT_ENTITY_KV_DISPLAY_RE = re.compile(
    r"(?<![A-Za-z0-9_.+\-])((?:\d+_)?\d{1,6})\s*=\s*([^\s，,。；;、「」()（）]{1,24})",
    re.IGNORECASE,
)
_PURE_NUMERIC_RE = re.compile(r"^[+\-]?\d+(?:\.\d+)?$")


def _extract_active_domain_fact_strings(
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None,
) -> list[str]:
    """统一兼容 `list[str]`、`list[dict]`（BackgroundMemory.domain_facts）与 `DomainFact` 对象列表，自动过滤 SUPERSEDED/失活事实。"""
    out: list[str] = []
    for item in domain_fact_texts or []:
        if isinstance(item, str):
            if item.strip():
                out.append(item.strip())
        elif isinstance(item, dict):
            if item.get("status", "ACTIVE") != "ACTIVE" or item.get("active") is False:
                continue
            parts = [
                str(item.get("raw_statement") or ""),
                str(item.get("raw_text") or ""),
                str(item.get("display_text") or ""),
            ]
            attr = str(item.get("attribute") or "").strip()
            val = str(item.get("value") or "").strip()
            if attr and val:
                parts.append(f"{attr}={val}")
            joined = " ".join(p for p in parts if p).strip()
            if joined:
                out.append(joined)
        elif item is not None:
            status_val = getattr(item, "status", "ACTIVE")
            status_str = getattr(status_val, "value", status_val)
            if str(status_str) != "ACTIVE" or getattr(item, "active", True) is False:
                continue
            parts = [
                str(getattr(item, "raw_statement", "") or ""),
                str(getattr(item, "raw_text", "") or ""),
                str(getattr(item, "display_text", "") or ""),
            ]
            joined = " ".join(p for p in parts if p).strip()
            if joined:
                out.append(joined)
    return out


def build_contextual_domain_fact_patterns(
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None,
) -> list[re.Pattern[str]]:
    """从用户活跃 `domain_facts` 构建【数值 + 紧邻物理/实体上下文】复合豁免正则（含统计量纲反欺骗黑名单保护）。

    安全不变量：
    1. 绝不向全局豁免集注入裸数字（例如用户陈述“101小区挂高30米”，仅豁免物理语境下的“30米/30 m/挂高30”）；
    2. 凡后接 `_STAT_METRIC_UNIT_GUARD_RE`（`dB` / `dBm` / `%` / `pp` / `Ts` / `Byte/RB` / `Mbps` 等）的统计测量值，
       无论该数字是否在 `domain_facts` 中出现过，一律拒绝豁免，100% 强制拦截伪造统计断言！
    """
    patterns: list[re.Pattern[str]] = []
    seen: set[tuple[str, str, str]] = set()
    stat_guard_lookahead = rf"(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"

    for raw in _extract_active_domain_fact_strings(domain_fact_texts):
        for mh in _FACT_CELL_HEIGHT_ASSIGN_RE.finditer(raw):
            cell_s, h_s = mh.group(1), mh.group(2)
            dedup_key = ("cell_height", cell_s, h_s)
            if dedup_key not in seen:
                seen.add(dedup_key)
                patterns.append(
                    re.compile(
                        rf"(?<![A-Za-z0-9_.+\-]){re.escape(cell_s)}\s*(?:天线)?挂高\s*[=:：]?\s*{re.escape(h_s)}\s*(?:米|m)(?![A-Za-z0-9_]){stat_guard_lookahead}",
                        re.IGNORECASE,
                    )
                )

        for mc in _FACT_COSITE_COMPOUND_RE.finditer(raw):
            c1, c2, rel = mc.group(1), mc.group(2), mc.group(3)
            if _CONTAINS_STAT_METRIC_RE.search(rel):
                continue
            dedup_key = ("cosite", f"{c1}_{c2}", rel)
            if dedup_key not in seen:
                seen.add(dedup_key)
                patterns.append(
                    re.compile(
                        rf"(?<![A-Za-z0-9_.+\-]){re.escape(c1)}\s*(?:与|和|跟)\s*{re.escape(c2)}\s*{re.escape(rel)}{stat_guard_lookahead}",
                        re.IGNORECASE,
                    )
                )

        for mkv in _FACT_ENTITY_KV_DISPLAY_RE.finditer(raw):
            lhs_id, rhs_val = mkv.group(1), mkv.group(2)
            # 严禁豁免纯数字右侧（如 1=30）或携带任何统计量纲的右侧（如 1=30dB / 1=30%）
            if _PURE_NUMERIC_RE.match(rhs_val) or _CONTAINS_STAT_METRIC_RE.search(rhs_val):
                continue
            dedup_key = ("entity_kv", lhs_id, rhs_val.lower())
            if dedup_key not in seen:
                seen.add(dedup_key)
                patterns.append(
                    re.compile(
                        rf"(?<![A-Za-z0-9_.+\-]){re.escape(lhs_id)}\s*=\s*{re.escape(rhs_val)}(?![A-Za-z0-9_]){stat_guard_lookahead}",
                        re.IGNORECASE,
                    )
                )

        for m in _FACT_SUFFIX_COMPOUND_RE.finditer(raw):
            num_s, unit_s = m.group(1), m.group(2)
            tail_after_num = raw[m.end(1) :]
            if _STAT_METRIC_UNIT_GUARD_RE.match(unit_s) or _STAT_METRIC_UNIT_GUARD_RE.match(tail_after_num):
                continue
            unit_low = unit_s.lower()
            if unit_low in ("g", "ghz"):
                norm_key = "ghz"
                unit_pat = r"(?:GHz|G)(?![A-Za-z0-9_])"
            elif unit_low == "mhz" or (unit_s == "M" and float(num_s) >= 50.0):
                norm_key = "mhz"
                unit_pat = r"(?:MHz|M)(?![A-Za-z0-9_])"
            elif unit_low in ("米", "m"):
                norm_key = "meter"
                unit_pat = r"(?:米|m)(?![A-Za-z0-9_])"
            elif unit_low in ("km", "公里", "千米"):
                norm_key = "km"
                unit_pat = r"(?:km|公里|千米)(?![A-Za-z0-9_])"
            elif unit_low in ("w", "瓦"):
                norm_key = "watt"
                unit_pat = r"(?:W|瓦)(?![A-Za-z0-9_])"
            elif unit_low in ("度", "°"):
                norm_key = "deg"
                unit_pat = r"(?:度(?![A-Za-z0-9_])|°)"
            else:
                norm_key = unit_low
                unit_pat = re.escape(unit_s) + r"(?![A-Za-z0-9_])"

            dedup_key = ("suffix", num_s, norm_key)
            if dedup_key in seen:
                continue
            seen.add(dedup_key)
            escaped_num = re.escape(num_s)
            patterns.append(
                re.compile(
                    rf"(?<![A-Za-z0-9_.+\-]){escaped_num}\s*{unit_pat}{stat_guard_lookahead}",
                    re.IGNORECASE,
                )
            )

        for mp in _FACT_PREFIX_COMPOUND_RE.finditer(raw):
            prefix_kw, num_s = mp.group(1), mp.group(2)
            tail_after_num = raw[mp.end(2) :]
            if _STAT_METRIC_UNIT_GUARD_RE.match(tail_after_num):
                continue
            dedup_key = ("prefix", prefix_kw.lower(), num_s)
            if dedup_key in seen:
                continue
            seen.add(dedup_key)
            patterns.append(
                re.compile(
                    rf"{re.escape(prefix_kw)}\s*[=:：#]?\s*(?<![+\-]){re.escape(num_s)}(?![A-Za-z0-9_.]){stat_guard_lookahead}",
                    re.IGNORECASE,
                )
            )

    return patterns


_Q_TIER_LITERAL_RE = re.compile(
    r"(?<![A-Za-z0-9_.+\-])(\d{1,5}(?:\.\d{1,2})?)\s*([KMG])(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_Q_FIELD_THRESH_RE = re.compile(
    r"\b([A-Za-z][A-Za-z0-9_\[\]]{1,32})\s*(>=|<=|!=|≠|==|=|>|<|≥|≤|＞|＜|小于|低于|不超过|大于|高于|不低于)\s*([+\-]?\d+(?:\.\d+)?)(?:\s*(dBm|dB|%|pp|ms|s|Ts|Hz|kHz|MHz|GHz))?(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_Q_WINDOW_OR_COUNT_PARAM_RE = re.compile(
    r"(?:(前|后|近|最近|至少|不少于|超过|大于|小于|不低于|不高于|>=|<=|≥|≤|>|<)\s*(\d{1,4})\s*(个(?:无线)?帧|无线帧|帧|个(?:子帧|时隙|符号|小区|用户|crnti|样本|点)?|次(?:调度|采样|切换|跳变)?|条|秒|s|ms|分钟|min|档|组|名|位))",
    re.IGNORECASE,
)
_Q_RB_RANGE_RE = re.compile(
    r"(?:RB|PRB|freqUserRbStart|freqUserRbNum)\s*(?:起点|起始|索引|范围|段)?\s*[=:：]?\s*(\d{1,3})\s*(?:[~～\-到至]\s*(\d{1,3}))?",
    re.IGNORECASE,
)


def build_question_literal_exempt_patterns(question: str | None) -> list[re.Pattern[str]]:
    """从用户原问句中提取受控上下文绑定的筛选阈值/档位/窗口字面量豁免正则。

    安全红线：
    - 仅豁免用户原问句中显式出现的【前缀/字段/操作符 + 数值 + 上下文】精确短语（如 `1000M`、`freqUserRbNum < 32`、`至少 20 次`、`前 5 个无线帧`、`RB 0~48`）；
    - 绝不注入无上下文裸数字，防止 LLM 编造未在 claim_table 登记的统计结论！
    """
    q = str(question or "").strip()
    if not q:
        return []

    patterns: list[re.Pattern[str]] = []
    seen: set[str] = set()
    stat_guard_lookahead = rf"(?!\s*{_STAT_UNIT_BODY}(?![A-Za-z0-9_]))"

    def _add(key: str, raw_pat: str) -> None:
        if key not in seen:
            seen.add(key)
            patterns.append(re.compile(raw_pat, re.IGNORECASE))

    # 1. 问句中显式出现的带宽/AMBR 档位字面量（如 1000M / 500M / 200M / 1.5G）
    for m in _Q_TIER_LITERAL_RE.finditer(q):
        num_s, suffix = m.group(1), m.group(2)
        _add(
            f"tier:{num_s}{suffix.upper()}",
            rf"(?<![A-Za-z0-9_.+\-]){re.escape(num_s)}\s*{re.escape(suffix)}(?![A-Za-z0-9_]){stat_guard_lookahead}",
        )

    # 2. 问句中显式出现的字段筛选条件（如 preSinr > 20 dB / preSinr 小于 10 dB / freqUserRbNum < 32 / rank >= 2）
    for m in _Q_FIELD_THRESH_RE.finditer(q):
        fld, op, num_s, unit_s = m.group(1), m.group(2), m.group(3), m.group(4) or ""
        op_alt = re.escape(op)
        if op in (">=", "≥", "不低于"):
            op_alt = r"(?:>=|≥|不低于)"
        elif op in ("<=", "≤", "不超过"):
            op_alt = r"(?:<=|≤|不超过)"
        elif op in ("!=", "≠"):
            op_alt = r"(?:!=|≠)"
        elif op in ("==", "="):
            op_alt = r"(?:==|=)"
        elif op in (">", "＞", "大于", "高于"):
            op_alt = r"(?:>|＞|大于|高于)"
        elif op in ("<", "＜", "小于", "低于"):
            op_alt = r"(?:<|＜|小于|低于)"
        unit_pat = rf"(?:\s*{re.escape(unit_s)}(?![A-Za-z0-9_]))?" if unit_s else stat_guard_lookahead
        _add(
            f"thresh:{fld.lower()}:{op}:{num_s}:{unit_s.lower()}",
            rf"\b{re.escape(fld)}\s*{op_alt}\s*{re.escape(num_s)}(?![0-9.]){unit_pat}",
        )

    # 3. 问句中显式出现的查询窗口/数量约束短语（如 至少 20 次 / 前 3 个 / 前 5 个无线帧）
    for m in _Q_WINDOW_OR_COUNT_PARAM_RE.finditer(q):
        prefix, num_s, unit_s = m.group(1), m.group(2), m.group(3)
        if prefix in (">=", "≥", "至少", "不少于"):
            pref_alt = r"(?:至少|不少于|>=|≥)"
        elif prefix in ("<=", "≤", "不超过", "不高于"):
            pref_alt = r"(?:不超过|不高于|<=|≤)"
        else:
            pref_alt = re.escape(prefix)
        _add(
            f"win:{pref_alt}:{num_s}:{unit_s.lower()}",
            rf"(?<![A-Za-z0-9_]){pref_alt}\s*{re.escape(num_s)}\s*{re.escape(unit_s)}(?![A-Za-z0-9_])",
        )

    # 3b. 问句显式指向单秒观测窗（如 "这一秒内有没有突变" / "1秒内" / "1s 内"）时，放行 "1 秒内 / 1s 内 / 1 秒观测窗"
    if re.search(r"(?:这\s*(?:一|1)\s*秒|(?<![0-9.])1\s*(?:秒|s)(?![A-Za-z0-9_]))", q, re.IGNORECASE):
        _add(
            "win:1sec_scope",
            r"(?<![A-Za-z0-9_.+\-])1\s*(?:秒|s)(?:\s*(?:内|观测窗|时间窗|窗口|区间|期间))?(?![A-Za-z0-9_])",
        )

    # 4. 问句中显式出现的 RB 起点/区间字面量（如 RB 0~48 / RB 起点 24）
    for m in _Q_RB_RANGE_RE.finditer(q):
        n1, n2 = m.group(1), m.group(2)
        if n2:
            _add(
                f"rb_range:{n1}:{n2}",
                rf"(?:RB|PRB|freqUserRbStart|freqUserRbNum)\s*(?:起点|起始|索引|范围|段)?\s*[=:：]?\s*{re.escape(n1)}\s*[~～\-到至]\s*{re.escape(n2)}(?![0-9.])",
            )
        else:
            _add(
                f"rb_idx:{n1}",
                rf"(?:RB|PRB|freqUserRbStart|freqUserRbNum)\s*(?:起点|起始|索引|范围|段)?\s*[=:：]?\s*{re.escape(n1)}(?![0-9.]){stat_guard_lookahead}",
            )

    return patterns


def _mask_with_spaces(pattern: re.Pattern[str], text: str) -> str:
    """用等长空白掩码已豁免片段，保持原字符串字符偏移不变且避免跨片段粘连。"""
    return pattern.sub(lambda m: " " * (m.end() - m.start()), text)


def _mask_exempt_regions(
    text: str,
    *,
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None = None,
    extra_context_patterns: Sequence[re.Pattern[str]] | None = None,
    question: str | None = None,
) -> str:
    base = _mask_with_spaces(_CLAIM_TAG_RE, text)
    chars = list(base)
    # 基于原始未掩码字符上下文计算所有豁免正则的区间并集，彻底消除模式顺序互相吞噬
    # （如先掩码 '3.5G' 导致 '101改成3.5G' 或 '1=4.9GHz' 残留左侧小区编号，同时保留最严格的边界/统计量纲防护）
    all_patterns = [
        *build_contextual_domain_fact_patterns(domain_fact_texts),
        *build_question_literal_exempt_patterns(question),
        *_EXEMPT_CONTEXT_PATTERNS,
        *(extra_context_patterns or ()),
    ]
    for pat in all_patterns:
        for m in pat.finditer(base):
            for idx in range(m.start(), m.end()):
                chars[idx] = " "
    return "".join(chars)


def resolve_simple_jsonpath(data: dict[str, Any], path: str) -> Any:
    """解析形如 `$.groups.B.p95` 或 `groups.B.items[0].ratio` 的确定性路径。"""
    p = path.strip()
    if p.startswith("$."):
        p = p[2:]
    elif p.startswith("$"):
        p = p[1:]
    if not p:
        return data

    cur: Any = data
    for part in p.split("."):
        if not part:
            continue
        m = re.fullmatch(r"([A-Za-z0-9_\-]+)(?:\[(\d+)\])?", part)
        if not m:
            raise KeyError(f"不支持的 metric_path 片段: {part!r}")
        key, idx_s = m.group(1), m.group(2)
        if not isinstance(cur, dict) or key not in cur:
            raise KeyError(f"路径不存在: {path!r} (缺失键 {key!r})")
        cur = cur[key]
        if idx_s is not None:
            idx = int(idx_s)
            if not isinstance(cur, list) or idx >= len(cur):
                raise KeyError(f"数组下标越界: {path!r}")
            cur = cur[idx]
    return cur


def _numbers_match(
    claimed: float,
    actual: float,
    is_pct_token: bool = False,
    *,
    actual_unit: str = "",
) -> bool:
    """支持自适应量纲容差与小数比例 ↔ 百分比（0.816 ratio ↔ 81.6%）等价核验。"""
    candidates = [actual]
    unit_low = (actual_unit or "").strip().lower()
    if is_pct_token and unit_low in ("", "%", "ratio") and 0.0 <= abs(actual) <= 1.5:
        candidates.append(actual * 100.0)

    for cand in candidates:
        # 非零数值严禁正负号翻转
        if abs(cand) > 1e-6 and abs(claimed) > 1e-6 and (cand > 0) != (claimed > 0):
            continue
        ac = abs(cand)
        if ac == 0.0:
            tol = 1e-6
        elif ac < 0.1:
            tol = max(1e-4, ac * 0.05)
        elif ac < 1.0:
            tol = max(0.012, ac * 0.025)
        else:
            tol = max(0.06, ac * 0.005)
        if math.isclose(claimed, cand, abs_tol=tol):
            return True
    return False


def claimable_metric_to_verified_claim(
    claim_id: str,
    metric: ClaimableMetric | dict[str, Any],
    *,
    artifact_id: str = "registry",
    evidence_kind: Literal["fact", "principle_inference", "boundary"] = "fact",
) -> VerifiedClaim:
    """将 ClaimableMetric 规范化为 VerifiedClaim，完整保留 Provenance 2.0 元数据。"""
    cm = metric if isinstance(metric, ClaimableMetric) else ClaimableMetric.model_validate(metric)
    return VerifiedClaim(
        claim_id=str(claim_id),
        claim_text=cm.label or cm.metric_path or str(claim_id),
        artifact_id=str(artifact_id),
        metric_path=cm.metric_path or str(claim_id),
        value=cm.value,
        unit=cm.unit,
        evidence_kind=evidence_kind,
        provenance_kind=cm.provenance_kind,
        sql_or_op_digest=cm.sql_or_op_digest,
        sample_size=cm.sample_size,
        status=cm.status,
    )


def clone_or_normalize_verified_claim(
    claim: VerifiedClaim | dict[str, Any],
    *,
    source_metric: ClaimableMetric | None = None,
) -> VerifiedClaim:
    """深拷贝或规范化 VerifiedClaim，确保 Provenance 2.0 字段不丢失并可由源 ClaimableMetric 回填。"""
    vc = claim.model_copy(deep=True) if isinstance(claim, VerifiedClaim) else VerifiedClaim.model_validate(claim)
    if source_metric is not None:
        if vc.provenance_kind == "deterministic_tool" and source_metric.provenance_kind != "deterministic_tool":
            vc.provenance_kind = source_metric.provenance_kind
        if vc.sql_or_op_digest is None and source_metric.sql_or_op_digest is not None:
            vc.sql_or_op_digest = source_metric.sql_or_op_digest
        if vc.sample_size is None and source_metric.sample_size is not None:
            vc.sample_size = source_metric.sample_size
    return vc


def _coerce_claims_list(
    claims: Sequence[VerifiedClaim] | dict[str, ClaimableMetric | VerifiedClaim | dict[str, Any]],
) -> list[VerifiedClaim]:
    """统一支持 list[VerifiedClaim] 与 dict[claim_id, ClaimableMetric|VerifiedClaim] 两种入参形态。"""
    if isinstance(claims, dict):
        out: list[VerifiedClaim] = []
        for cid, item in claims.items():
            if isinstance(item, VerifiedClaim):
                vc = clone_or_normalize_verified_claim(item)
                if not vc.claim_id:
                    vc.claim_id = str(cid)
                out.append(vc)
            elif isinstance(item, ClaimableMetric):
                out.append(claimable_metric_to_verified_claim(str(cid), item))
            elif isinstance(item, dict):
                if "artifact_id" in item and "evidence_kind" in item:
                    out.append(clone_or_normalize_verified_claim(item))
                else:
                    out.append(claimable_metric_to_verified_claim(str(cid), item))
        return out
    return [clone_or_normalize_verified_claim(c) for c in claims]


def verify_claims_against_artifacts(
    claims: list[VerifiedClaim],
    artifacts: dict[str, ToolArtifact],
) -> list[str]:
    """逐条校验 VerifiedClaim 的 artifact 存在性、JSONPath 精确数值、正负号、单位与 partial 覆盖禁令。"""
    errors: list[str] = []
    for c in claims:
        art = artifacts.get(c.artifact_id)
        if art is None:
            errors.append(f"[{c.claim_id}] 引用了不存在的 artifact_id={c.artifact_id!r}")
            continue

        cm: ClaimableMetric | None = art.claimable_metrics.get(c.metric_path)
        if cm is not None:
            actual_val = cm.value
            expected_unit = cm.unit
            cov = cm.coverage_status or art.coverage_status
            is_ratio = cm.is_exact_ratio
        else:
            try:
                actual_val = resolve_simple_jsonpath(art.summary_dict, c.metric_path)
            except KeyError as exc:
                errors.append(f"[{c.claim_id}] JSONPath 未命中 ({c.artifact_id}:{c.metric_path}): {exc}")
                continue
            expected_unit = art.units.get(c.metric_path, "")
            cov = art.coverage_status
            is_ratio = c.unit in ("%", "ratio", "pp") or "ratio" in c.metric_path.lower()

        if cov in ("partial", "unknown") and is_ratio and c.value is not None:
            errors.append(
                f"[{c.claim_id}] {c.artifact_id} 覆盖状态为 {cov}，严禁播报精确比率 {c.value!r}（仅允许 NULL 或已观测样本数）"
            )
            continue

        if expected_unit and c.unit and expected_unit.lower() != c.unit.lower():
            unit_pair = {expected_unit.lower(), c.unit.lower()}
            if not (unit_pair <= {"ratio", "%"} or unit_pair <= {"x", "倍"}):
                errors.append(
                    f"[{c.claim_id}] 单位不匹配: 声明 {c.unit!r} != 产物单位 {expected_unit!r}"
                )
                continue

        if isinstance(c.value, (int, float)) and isinstance(actual_val, (int, float)):
            if not _numbers_match(
                float(c.value),
                float(actual_val),
                is_pct_token=(c.unit == "%"),
                actual_unit=expected_unit,
            ):
                errors.append(
                    f"[{c.claim_id}] 数值或符号失配 ({c.artifact_id}:{c.metric_path}): 声明={c.value}, 真实={actual_val}"
                )
        elif c.value != actual_val:
            errors.append(
                f"[{c.claim_id}] 值不匹配 ({c.artifact_id}:{c.metric_path}): 声明={c.value!r}, 真实={actual_val!r}"
            )

    return errors


_CN_UNIT_COMPOUND_BLOCKLIST: dict[str, tuple[str, ...]] = {
    "条": ("件", "约", "款", "例", "纹", "理"),
    "次": ("方", "序", "日", "要", "优", "级"),
    "处": ("理", "于", "境", "置", "方", "分"),
    "个": ("人", "体", "别", "性", "案"),
    "帧": ("率", "号", "长", "头", "尾", "结"),
    "张": ("冠", "力", "贴"),
}


def _match_trailing_duplicate_unit(after_text: str, unit: str) -> int:
    """若占位符紧随与 c.unit 相同的重复单位（允许中间有水平空白），返回应折叠消费的字符长度；否则返回 0。"""
    u = (unit or "").strip()
    if not u or not after_text:
        return 0
    ws_len = 0
    while ws_len < len(after_text) and after_text[ws_len] in (" ", "\t"):
        ws_len += 1
    rest = after_text[ws_len:]
    if not rest:
        return 0

    is_ascii = all(ord(ch) < 128 for ch in u)
    if is_ascii:
        if len(rest) < len(u) or rest[: len(u)].lower() != u.lower():
            return 0
        # 避免将 `dB` 误吃成 `dBm` 的前缀，或把 `s` 误吃成 `slot`/`sinr` 的首字母
        if u[-1].isalnum() and len(rest) > len(u):
            nxt = rest[len(u)]
            if nxt.isalnum() or nxt in ("_", "/"):
                return 0
        return ws_len + len(u)

    if not rest.startswith(u):
        return 0
    if len(u) == 1 and u in _CN_UNIT_COMPOUND_BLOCKLIST and len(rest) > 1:
        if rest[1] in _CN_UNIT_COMPOUND_BLOCKLIST[u]:
            return 0
    return ws_len + len(u)


def _render_claim_placeholders(template_or_text: str, claim_map: dict[str, VerifiedClaim]) -> str:
    parts: list[str] = []
    pos = 0
    for m in _CLAIM_TAG_RE.finditer(template_or_text):
        parts.append(template_or_text[pos : m.start()])
        cid = m.group(1)
        c = claim_map.get(cid)
        end_pos = m.end()
        if c is None:
            parts.append(m.group(0))
        elif c.value is None:
            parts.append("NULL（覆盖受限）")
        else:
            sep = "" if c.unit in ("%", "pp", "x", "") else " "
            parts.append(f"{c.value}{sep}{c.unit}".strip())
            if c.unit:
                consume = _match_trailing_duplicate_unit(template_or_text[end_pos:], c.unit)
                if consume > 0:
                    end_pos += consume
        pos = end_pos
    parts.append(template_or_text[pos:])
    return "".join(parts)


_CLAIM_ID_PAT = r"\{\{\s*(?:claim:)?([A-Za-z0-9_.$:\-\[\]]+)\s*\}\}"

_DECREASE_TRANSITION_RE = re.compile(
    rf"{_CLAIM_ID_PAT}\s*(?:[^\n,，。；;()（）]{{0,8}}?)\s*"
    r"(?:降至|降到|下降至|下降到|降低至|降低到|跌至|跌到|回落至|回落到|减少至|减少到|"
    r"下滑至|下滑到|衰减至|衰减到|缩减至|缩减到|骤降至|骤降到|剧降至|剧降到|掉至|掉到|下跌至|下跌到|跌落至|跌落到)"
    rf"\s*(?:约|仅|至多|至少)?\s*{_CLAIM_ID_PAT}"
)
_INCREASE_TRANSITION_RE = re.compile(
    rf"{_CLAIM_ID_PAT}\s*(?:[^\n,，。；;()（）]{{0,8}}?)\s*"
    r"(?:升至|升到|上升至|上升到|升高至|升高到|增至|增到|增加至|增加到|提高至|提高到|"
    r"涨至|涨到|上涨至|上涨到|抬升至|抬升到|攀升至|攀升到|跳升至|跳升到|跃升至|跃升到|拉升至|拉升到)"
    rf"\s*(?:约|仅|至多|至少)?\s*{_CLAIM_ID_PAT}"
)
_COMPARE_LOWER_RE = re.compile(
    rf"{_CLAIM_ID_PAT}\s*(?:[^\n,，。；;()（）]{{0,6}}?)\s*(?<!不)(?:低于|小于)\s*(?:[^\n,，。；;()（）]{{0,8}}?)\s*{_CLAIM_ID_PAT}"
)
_COMPARE_HIGHER_RE = re.compile(
    rf"{_CLAIM_ID_PAT}\s*(?:[^\n,，。；;()（）]{{0,6}}?)\s*(?<!不)(?:高于|大于)\s*(?:[^\n,，。；;()（）]{{0,8}}?)\s*{_CLAIM_ID_PAT}"
)
_SIGNED_DELTA_PATH_RE = re.compile(
    r"(?:^|\.)(?:delta|rel_pct|diff_delta|step_delta|target_delta|peer_delta|did_delta|x_delta|y_delta|p50_delta|mean_delta|delta_pct|delta_db|delta_pp)$",
    re.IGNORECASE,
)
_DELTA_DECREASE_RE = re.compile(
    rf"(?<!未)(?<!不)(?<!没有)(?:下降|降低|减少|下跌|回落|衰减|下滑|缩减|骤降|剧降)(?:了|约|达|为)?\s*{_CLAIM_ID_PAT}"
)
_DELTA_INCREASE_RE = re.compile(
    rf"(?<!未)(?<!不)(?<!没有)(?:上升|升高|增加|提高|上涨|抬升|攀升|增长|提升)(?:了|约|达|为)?\s*{_CLAIM_ID_PAT}"
)


def _is_numeric_claim_val(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _check_directional_polarity(
    template_text: str,
    claim_map: dict[str, VerifiedClaim],
    *,
    target_field: str = "report_markdown",
) -> tuple[list[str], list[str], list[dict[str, Any]]]:
    """POL-01 确定性方向极性核验：拦截「从低值降至高值」「从高值升至低值」以及有符号差值与增减动词矛盾。"""
    errors: list[str] = []
    hints: list[str] = []
    diags: list[dict[str, Any]] = []

    def _record(offending: str, start: int, end: int, err_msg: str, fix_msg: str, cands: list[str]) -> None:
        snippet = template_text[max(0, start - 16) : min(len(template_text), end + 16)].strip()
        sent_text, sent_s, sent_e = _extract_sentence_span(template_text, start, end)
        errors.append(err_msg)
        hints.append(f"- [方向极性违规] {fix_msg}")
        diags.append(
            {
                "target_field": target_field,
                "error_kind": "DIRECTIONAL_POLARITY_REVERSAL",
                "redline": "B",
                "offending_token": offending,
                "offending_sentence": sent_text,
                "sentence_span": [sent_s, sent_e],
                "context_snippet": snippet,
                "candidate_claims": cands,
                "fix_instruction": fix_msg,
            }
        )

    for m in _DECREASE_TRANSITION_RE.finditer(template_text):
        ca, cb = claim_map.get(m.group(1)), claim_map.get(m.group(2))
        if ca and cb and _is_numeric_claim_val(ca.value) and _is_numeric_claim_val(cb.value):
            va, vb = float(ca.value), float(cb.value)
            if vb > va + 1e-6:
                _record(
                    m.group(0),
                    m.start(),
                    m.end(),
                    f"方向极性反转: {m.group(0)!r} 写为下降，但实测值由 {va:g} 上升至 {vb:g}",
                    (
                        f"片段 {m.group(0)!r} 方向写反：实测数值由 {{{{claim:{ca.claim_id}}}}}({va:g}) "
                        f"上升至 {{{{claim:{cb.claim_id}}}}}({vb:g})，请将下降措辞更正为「升至/上升至」"
                        "并如实纠偏结论前提（严禁迎合错误前提把上升写成降至）。"
                    ),
                    [f"{{{{claim:{ca.claim_id}}}}}", f"{{{{claim:{cb.claim_id}}}}}"],
                )

    for m in _INCREASE_TRANSITION_RE.finditer(template_text):
        ca, cb = claim_map.get(m.group(1)), claim_map.get(m.group(2))
        if ca and cb and _is_numeric_claim_val(ca.value) and _is_numeric_claim_val(cb.value):
            va, vb = float(ca.value), float(cb.value)
            if vb < va - 1e-6:
                _record(
                    m.group(0),
                    m.start(),
                    m.end(),
                    f"方向极性反转: {m.group(0)!r} 写为上升，但实测值由 {va:g} 下降至 {vb:g}",
                    (
                        f"片段 {m.group(0)!r} 方向写反：实测数值由 {{{{claim:{ca.claim_id}}}}}({va:g}) "
                        f"下降至 {{{{claim:{cb.claim_id}}}}}({vb:g})，请将上升措辞更正为「降至/下降至」"
                        "并如实纠偏结论前提。"
                    ),
                    [f"{{{{claim:{ca.claim_id}}}}}", f"{{{{claim:{cb.claim_id}}}}}"],
                )

    for m in _COMPARE_LOWER_RE.finditer(template_text):
        ca, cb = claim_map.get(m.group(1)), claim_map.get(m.group(2))
        if ca and cb and _is_numeric_claim_val(ca.value) and _is_numeric_claim_val(cb.value):
            va, vb = float(ca.value), float(cb.value)
            if va > vb + 1e-6:
                _record(
                    m.group(0),
                    m.start(),
                    m.end(),
                    f"大小关系反转: {m.group(0)!r} 写为低于/小于，但 {va:g} > {vb:g}",
                    f"片段 {m.group(0)!r} 大小关系写反：{va:g} 实际高于 {vb:g}，请改为「高于/大于」。",
                    [f"{{{{claim:{ca.claim_id}}}}}", f"{{{{claim:{cb.claim_id}}}}}"],
                )

    for m in _COMPARE_HIGHER_RE.finditer(template_text):
        ca, cb = claim_map.get(m.group(1)), claim_map.get(m.group(2))
        if ca and cb and _is_numeric_claim_val(ca.value) and _is_numeric_claim_val(cb.value):
            va, vb = float(ca.value), float(cb.value)
            if va < vb - 1e-6:
                _record(
                    m.group(0),
                    m.start(),
                    m.end(),
                    f"大小关系反转: {m.group(0)!r} 写为高于/大于，但 {va:g} < {vb:g}",
                    f"片段 {m.group(0)!r} 大小关系写反：{va:g} 实际低于 {vb:g}，请改为「低于/小于」。",
                    [f"{{{{claim:{ca.claim_id}}}}}", f"{{{{claim:{cb.claim_id}}}}}"],
                )

    for m in _DELTA_DECREASE_RE.finditer(template_text):
        c = claim_map.get(m.group(1))
        if c and _is_numeric_claim_val(c.value) and _SIGNED_DELTA_PATH_RE.search(c.metric_path or ""):
            if float(c.value) > 1e-6:
                _record(
                    m.group(0),
                    m.start(),
                    m.end(),
                    f"有符号差值方向矛盾: {m.group(0)!r} 写为下降，但有符号增量 {c.metric_path}={c.value} > 0",
                    (
                        f"片段 {m.group(0)!r} 方向矛盾：{{{{claim:{c.claim_id}}}}} 为正增量（+{float(c.value):g}{c.unit}），"
                        "请将下降措辞更正为「上升/提高/增加」。"
                    ),
                    [f"{{{{claim:{c.claim_id}}}}}"],
                )

    for m in _DELTA_INCREASE_RE.finditer(template_text):
        c = claim_map.get(m.group(1))
        if c and _is_numeric_claim_val(c.value) and _SIGNED_DELTA_PATH_RE.search(c.metric_path or ""):
            if float(c.value) < -1e-6:
                _record(
                    m.group(0),
                    m.start(),
                    m.end(),
                    f"有符号差值方向矛盾: {m.group(0)!r} 写为上升，但有符号增量 {c.metric_path}={c.value} < 0",
                    (
                        f"片段 {m.group(0)!r} 方向矛盾：{{{{claim:{c.claim_id}}}}} 为负增量（{float(c.value):g}{c.unit}），"
                        "请将上升措辞更正为「下降/降低/减少」。"
                    ),
                    [f"{{{{claim:{c.claim_id}}}}}"],
                )

    return errors, hints, diags


def render_and_verify_direct_answer(
    template_or_text: str,
    claims: Sequence[VerifiedClaim] | dict[str, ClaimableMetric | VerifiedClaim | dict[str, Any]],
    *,
    extra_exempt_numbers: set[float] | None = None,
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None = None,
    extra_context_patterns: Sequence[re.Pattern[str]] | None = None,
    question: str | None = None,
) -> tuple[str, list[str]]:
    """渲染 `{{claim:id}}` / `{{id}}` 占位符，并扫描剩余自由文本中是否夹带未核验统计数字与方向极性反转。"""
    errors: list[str] = []
    norm_claims = _coerce_claims_list(claims)
    claim_map = {c.claim_id: c for c in norm_claims}

    # 先检查所有 {{claim:id}} / {{id}} 标签是否合法
    for m in _CLAIM_TAG_RE.finditer(template_or_text):
        cid = m.group(1)
        if cid not in claim_map:
            errors.append(f"direct_answer 引用了未定义的 claim 标签: {{{{claim:{cid}}}}}")

    # POL-01 方向极性核验（从低值降至高值 / 从高值升至低值 / 正负差值方向矛盾）
    pol_errors, _, _ = _check_directional_polarity(template_or_text, claim_map)
    errors.extend(pol_errors)

    # 剥离已受控的 {{claim:id}} 标签、无线实体上下文及上下文绑定的 domain_facts 后，扫描裸数字
    residual = _mask_exempt_regions(
        template_or_text,
        domain_fact_texts=domain_fact_texts,
        extra_context_patterns=extra_context_patterns,
        question=question,
    )

    verified_items: list[tuple[float, str]] = [
        (float(c.value), c.unit)
        for c in norm_claims
        if isinstance(c.value, (int, float)) and not isinstance(c.value, bool)
    ]
    for c in norm_claims:
        if isinstance(c.sample_size, int) and not isinstance(c.sample_size, bool) and c.sample_size > 0:
            verified_items.append((float(c.sample_size), "条"))
    exempt_set = set(_KNOWN_SENTINEL_CONSTANTS) | (extra_exempt_numbers or set())

    for m in _NUMBER_TOKEN_RE.finditer(residual):
        num_val = float(m.group(1))
        is_pct = m.group(2) == "%"
        if num_val in exempt_set:
            continue
        if not any(_numbers_match(num_val, vn, is_pct_token=is_pct, actual_unit=vu) for vn, vu in verified_items):
            errors.append(f"direct_answer 夹带未经核验的统计数字: {m.group(0)!r}")

    rendered = _render_claim_placeholders(template_or_text, claim_map)
    return rendered, errors


def verify_bare_number_free_template(
    template_text: str,
    *,
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None = None,
    extra_context_patterns: Sequence[re.Pattern[str]] | None = None,
    extra_exempt_numbers: set[float] | None = None,
    question: str | None = None,
) -> list[str]:
    """严格占位符模板扫描：剥离 `{{claim:id}}` 与合法物理/实体豁免语境后，严禁残留任何裸统计数字。"""
    residual = _mask_exempt_regions(
        template_text,
        domain_fact_texts=domain_fact_texts,
        extra_context_patterns=extra_context_patterns,
        question=question,
    )
    exempt_set = set(_KNOWN_SENTINEL_CONSTANTS) | (extra_exempt_numbers or set())
    errors: list[str] = []
    for m in _NUMBER_TOKEN_RE.finditer(residual):
        num_val = float(m.group(1))
        if num_val in exempt_set:
            continue
        errors.append(f"模板夹带未使用 {{{{claim:id}}}} 锚定的裸数字: {m.group(0)!r}")
    return errors


def diagnose_template_against_claims(
    template_text: str,
    claims: Sequence[VerifiedClaim] | dict[str, ClaimableMetric | VerifiedClaim | dict[str, Any]],
    *,
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None = None,
    strict_placeholder_only: bool = True,
    extra_context_patterns: Sequence[re.Pattern[str]] | None = None,
    extra_exempt_numbers: set[float] | None = None,
    target_field: str = "report_markdown",
    question: str | None = None,
) -> dict[str, Any]:
    """面向 `max_repairs=2` Verify-Repair 自修复环的结构化诊断器。

    返回字典包含：
    - `is_valid`: bool
    - `rendered_text`: str
    - `invalid_claim_tags`: list[str]（未定义占位符标签，如 `["{{claim:c99}}"]`）
    - `invalid_claim_ids`: list[str]（未定义 claim_id，如 `["c99"]`）
    - `bare_number_tokens`: list[str]（违规裸数字原文 token，如 `["19.88", "30%"]`）
    - `polarity_errors`: list[str]（POL-01 方向极性反转违规列表）
    - `errors`: list[str]
    - `repair_hint`: str（可直接回喂给 LLM 做最小原地替换/删除的中文修复指令）
    - `diagnostics`: list[dict[str, Any]]（细粒度 `VerifierDiagnostic` 结构列表）
    """
    norm_claims = _coerce_claims_list(claims)
    claim_map = {c.claim_id: c for c in norm_claims}
    valid_ids_preview = ", ".join(f"{{{{claim:{c.claim_id}}}}}" for c in norm_claims[:16]) or "（当前无可用 claim）"

    invalid_claim_tags: list[str] = []
    invalid_claim_ids: list[str] = []
    bare_number_tokens: list[str] = []
    errors: list[str] = []
    hint_lines: list[str] = []
    diagnostics: list[dict[str, Any]] = []

    for m in _CLAIM_TAG_RE.finditer(template_text):
        cid = m.group(1)
        if cid not in claim_map:
            raw_tag = m.group(0)
            tag_str = f"{{{{claim:{cid}}}}}" if "claim:" in raw_tag else f"{{{{{cid}}}}}"
            if tag_str not in invalid_claim_tags:
                invalid_claim_tags.append(tag_str)
            if cid not in invalid_claim_ids:
                invalid_claim_ids.append(cid)
            snippet = template_text[max(0, m.start() - 18) : min(len(template_text), m.end() + 18)].strip()
            sent_text, sent_s, sent_e = _extract_sentence_span(template_text, m.start(), m.end())
            fix_msg = f"标签 {tag_str} 未定义，请改用已注册的合法占位符（可选：{valid_ids_preview}）或删除该句数值断言。"
            errors.append(f"引用了未定义的 claim 标签: {tag_str}")
            hint_lines.append(f"- [未定义标签] {fix_msg}")
            diagnostics.append(
                {
                    "target_field": target_field,
                    "error_kind": "UNDEFINED_CLAIM_TAG",
                    "redline": "B",
                    "offending_token": tag_str,
                    "offending_sentence": sent_text,
                    "sentence_span": [sent_s, sent_e],
                    "context_snippet": snippet,
                    "candidate_claims": [f"{{{{claim:{c.claim_id}}}}}" for c in norm_claims[:8]],
                    "fix_instruction": fix_msg,
                }
            )

    # POL-01 方向极性核验
    pol_errors, pol_hints, pol_diags = _check_directional_polarity(
        template_text,
        claim_map,
        target_field=target_field,
    )
    errors.extend(pol_errors)
    hint_lines.extend(pol_hints)
    diagnostics.extend(pol_diags)

    residual = _mask_exempt_regions(
        template_text,
        domain_fact_texts=domain_fact_texts,
        extra_context_patterns=extra_context_patterns,
        question=question,
    )
    exempt_set = set(_KNOWN_SENTINEL_CONSTANTS) | (extra_exempt_numbers or set())

    for m in _NUMBER_TOKEN_RE.finditer(residual):
        raw_tok = m.group(0)
        num_val = float(m.group(1))
        is_pct = m.group(2) == "%"
        if num_val in exempt_set:
            continue

        matched_claims = [
            c
            for c in norm_claims
            if isinstance(c.value, (int, float))
            and not isinstance(c.value, bool)
            and _numbers_match(num_val, float(c.value), is_pct_token=is_pct, actual_unit=c.unit)
        ]
        if not strict_placeholder_only and matched_claims:
            continue

        bare_number_tokens.append(raw_tok)
        snippet = template_text[max(0, m.start() - 18) : min(len(template_text), m.end() + 18)].strip()
        sent_text, sent_s, sent_e = _extract_sentence_span(template_text, m.start(), m.end())
        if matched_claims:
            cand_tags = [f"{{{{claim:{c.claim_id}}}}}" for c in matched_claims[:4]]
            cand_desc = " / ".join(
                f"{{{{claim:{c.claim_id}}}}}({c.claim_text}={c.value}{c.unit})" for c in matched_claims[:3]
            )
            fix_msg = f"裸数字 {raw_tok!r}（上下文：{snippet!r}）禁止手写，请原地替换为匹配的占位符 {cand_desc}。"
            err_msg = f"夹带未使用占位符锚定的裸数字: {raw_tok!r}（可替换为 {', '.join(cand_tags)}）"
        else:
            cand_tags = []
            fix_msg = (
                f"裸数字 {raw_tok!r}（上下文：{snippet!r}）未在任何已核验产物中存在，"
                f"严禁编造或心算数值，请删除该未授权数字并仅使用合法占位符（可选：{valid_ids_preview}）。"
            )
            err_msg = f"夹带未经核验的幻觉裸数字: {raw_tok!r}"

        errors.append(err_msg)
        hint_lines.append(f"- [裸数字违规] {fix_msg}")
        diagnostics.append(
            {
                "target_field": target_field,
                "error_kind": "UNVERIFIED_BARE_NUMBER",
                "redline": "B",
                "offending_token": raw_tok,
                "offending_sentence": sent_text,
                "sentence_span": [sent_s, sent_e],
                "context_snippet": snippet,
                "candidate_claims": cand_tags,
                "fix_instruction": fix_msg,
            }
        )

    is_valid = len(errors) == 0
    repair_hint = ""
    if not is_valid:
        repair_hint = (
            f"零幻觉核验未通过（共 {len(errors)} 处违规），请在保持报告结构不变的前提下执行最小原地修复：\n"
            + "\n".join(hint_lines)
        )

    rendered = _render_claim_placeholders(template_text, claim_map)
    offending_sentences = extract_offending_sentences(template_text, diagnostics)
    return {
        "is_valid": is_valid,
        "rendered_text": rendered,
        "invalid_claim_tags": invalid_claim_tags,
        "invalid_claim_ids": invalid_claim_ids,
        "bare_number_tokens": bare_number_tokens,
        "polarity_errors": pol_errors,
        "errors": errors,
        "repair_hint": repair_hint,
        "diagnostics": diagnostics,
        "offending_sentences": offending_sentences,
    }


def verify_report_template(
    template_text: str,
    claims: Sequence[VerifiedClaim] | dict[str, ClaimableMetric | VerifiedClaim | dict[str, Any]],
    *,
    domain_fact_texts: Sequence[str | dict[str, Any] | Any] | None = None,
    strict_placeholder_only: bool = True,
    extra_context_patterns: Sequence[re.Pattern[str]] | None = None,
    extra_exempt_numbers: set[float] | None = None,
    target_field: str = "report_markdown",
    question: str | None = None,
) -> dict[str, Any]:
    """v7.0 统一报告模板核验入口（兼容 `list[VerifiedClaim]` 与 `dict[claim_id, ClaimableMetric]`）。"""
    return diagnose_template_against_claims(
        template_text,
        claims,
        domain_fact_texts=domain_fact_texts,
        strict_placeholder_only=strict_placeholder_only,
        extra_context_patterns=extra_context_patterns,
        extra_exempt_numbers=extra_exempt_numbers,
        target_field=target_field,
        question=question,
    )


def _strip_claim_wrapper(raw_id: str) -> str:
    s = str(raw_id or "").strip()
    m = _CLAIM_TAG_RE.fullmatch(s)
    if m:
        return m.group(1).strip()
    if s.startswith("claim:"):
        return s[len("claim:") :].strip()
    return s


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
    ("crnti", re.compile(r"(?:crnti|用户|ue)\s*[=:\s#_-]*(\d{3,7})\b", re.IGNORECASE)),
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
) -> tuple[list[PremiseVerdict], list[str]]:
    """v7.2 结构化用户前提核验（INV-4 / INV-6 / OPT-03）：
    1. 若传入中性无前提问句（且非 USER_TRIGGERED_HYPOTHESIS_AUDIT / 非 BOTH_REFUTED），丢弃 LLM 自编断言，杜绝中性问句误弹反向纠偏横幅；
    2. 校验每条 PremiseVerdict.verified_claim_id 是否真实存在于 claim_registry（兼容 claim_id 与 metric_path 查找）；
    3. 当 actual_numeric_value 为 None 时自动从引擎 Claim 回填，不一致时以引擎实测值为准；
    4. 仅对真实有符号差值列或 ZERO/EXISTS 计数执行 0-LLM 符号强制覆写，严禁对绝对均值/dBm 电平/离散度或小样本 N<10 证伪强行反判；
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
    if (
        question is not None
        and str(question).strip()
        and b_mode != "USER_TRIGGERED_HYPOTHESIS_AUDIT"
        and not has_both_ref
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
    r"(?:crnti|ue_crnti|user_crnti|高误码用户|异常用户|目标用户|故障用户|用户|UE|终端)"
    r"\s*(?:号|编号|ID)?\s*(?:(?:依次|分别)?(?:为|是)|包括|含|[=:：#`])?\s*"
    r"(`?\d{3,7}`?(?:\s*(?:[（(][^）)\n]{1,36}[）)])?\s*[、,，/和及与]\s*`?\d{3,7}`?)*)",
    re.IGNORECASE,
)

# Markdown 表格中 CRNTI / 用户列头识别
_V3_CRNTI_COL_HEADER_RE = re.compile(r"(?:crnti|用户|ue)", re.IGNORECASE)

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
            rf"(?:cell_key|logicCellId|l2PhyCellInst|cellId|小区|扇区){_V3_ENTITY_CONN}"
            rf"((?:\d+_)?\d{{1,6}}`?(?:\s*(?:[、,，/和及与或]|以及|vs\.?|对比)\s*`?(?:\d+_)?\d{{1,6}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "resourceId",
        re.compile(
            rf"(?:resourceId|res_id|res|资源|端口){_V3_ENTITY_CONN}"
            rf"(\d{{1,3}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,3}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "frmNum",
        re.compile(
            rf"(?:SFN|frmNum|帧号|无线帧){_V3_ENTITY_CONN}"
            rf"(\d{{1,5}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,5}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "radio_slot",
        re.compile(
            rf"(?:radio_slot|slot_in_frame|slot_coord|subFrmNum|Subframe|slotId|slotIdx|slot|时隙){_V3_ENTITY_CONN}"
            rf"(\d{{1,8}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,8}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "bwpId",
        re.compile(
            rf"(?:bwpId|BWP){_V3_ENTITY_CONN}"
            rf"(\d{{1,3}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,3}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "symIdx",
        re.compile(
            rf"(?:ueSymPos|symIdx|sym|符号){_V3_ENTITY_CONN}"
            rf"(\d{{1,3}}`?(?:\s*{_V3_ENTITY_SEP}\s*`?\d{{1,3}}`?)*)",
            re.IGNORECASE,
        ),
    ),
    (
        "ktcIdx",
        re.compile(
            rf"(?:ktcIdx|ktcType|combIdx|ktc|梳齿){_V3_ENTITY_CONN}"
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
    re.compile(r"(?<![A-Za-z0-9_])[nN]\s*(?:<|<=|>|>=|＜|≤|＞|≥)\s*(?:10|20|30)(?![A-Za-z0-9_.])"),
    re.compile(r"产出\s*\d+\s*张(?:专向对比|联合对比|拉齐对比|标准时序|对比|时序)?图"),
    re.compile(r"(?:art_|ds_|ana_)[A-Za-z0-9_\-]+", re.IGNORECASE),
]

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


def _extract_sentence_span(text: str, start: int, end: int) -> tuple[str, int, int]:
    """提取违规 token 所在的完整单句及起止偏移，供 OPT-05 单句手术刀精准微修/降级使用。"""
    s = str(text or "")
    left = max(
        s.rfind("\n", 0, start),
        s.rfind("。", 0, start),
        s.rfind("；", 0, start),
    )
    right_cands = [p for p in (s.find("\n", end), s.find("。", end), s.find("；", end)) if p != -1]
    right = min(right_cands) + 1 if right_cands else len(s)
    sent_start = left + 1
    sent_end = right
    while sent_start < sent_end and s[sent_start].isspace():
        sent_start += 1
    while sent_end > sent_start and s[sent_end - 1].isspace():
        sent_end -= 1
    return s[sent_start:sent_end], sent_start, sent_end


def _extract_sentence_for_span(text: str, start: int, end: int) -> str:
    """提取违规 token 所在的完整单句，用于精准单句微修与手术刀降级。"""
    return _extract_sentence_span(text, start, end)[0]


def extract_offending_sentences(
    text: str,
    verification_result: dict[str, Any] | Sequence[dict[str, Any]] | Sequence[str] | Any | None,
) -> list[str]:
    """从 Verifier 3.0 核验结果或诊断列表中提取去重、保序的精确违规单句列表（供 OPT-05 单句手术刀降级）。"""
    s = str(text or "")
    if verification_result is None:
        return []

    raw_sentences: list[str] = []
    diags: list[Any] = []
    if isinstance(verification_result, dict):
        if isinstance(verification_result.get("offending_sentences"), list):
            for item in verification_result["offending_sentences"]:
                st = str(item or "").strip()
                if st:
                    raw_sentences.append(st)
        if not raw_sentences and isinstance(verification_result.get("diagnostics"), list):
            diags = list(verification_result["diagnostics"])
        if not raw_sentences and not diags:
            raw_errs = verification_result.get("violations") or verification_result.get("errors") or []
            if isinstance(raw_errs, list):
                diags = list(raw_errs)
    elif hasattr(verification_result, "offending_sentences") and getattr(verification_result, "offending_sentences"):
        raw_sentences = [str(x or "").strip() for x in getattr(verification_result, "offending_sentences") if str(x or "").strip()]
    elif hasattr(verification_result, "diagnostics") and getattr(verification_result, "diagnostics"):
        diags = list(getattr(verification_result, "diagnostics"))
    elif hasattr(verification_result, "violations") and getattr(verification_result, "violations"):
        diags = list(getattr(verification_result, "violations"))
    elif isinstance(verification_result, (list, tuple)):
        diags = list(verification_result)

    for d in diags:
        if isinstance(d, dict):
            sent = str(d.get("offending_sentence") or "").strip()
            if sent:
                raw_sentences.append(sent)
                continue
            tok = str(d.get("offending_token") or "").strip()
            if tok and s:
                pos = s.find(tok)
                if pos != -1:
                    raw_sentences.append(_extract_sentence_for_span(s, pos, pos + len(tok)))
        elif isinstance(d, str) and s:
            m_q = re.search(r"['\"]([^'\"]{1,40})['\"]", d)
            if m_q:
                tok = m_q.group(1)
                pos = s.find(tok)
                if pos != -1:
                    raw_sentences.append(_extract_sentence_for_span(s, pos, pos + len(tok)))

    seen: set[str] = set()
    ordered: list[str] = []
    for sent in raw_sentences:
        if sent and sent not in seen:
            seen.add(sent)
            ordered.append(sent)
    if s and len(ordered) > 1:
        ordered.sort(key=lambda seg: s.find(seg) if seg in s else len(s) + 1)
    return ordered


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
                        for dm in re.finditer(r"\b(\d{3,7})\b", cell):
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


def _unit_compatible_for_v3(token_unit: str, ledger_unit: str) -> bool:
    tu = (token_unit or "").strip().lower()
    lu = (ledger_unit or "").strip().lower()
    if not tu or not lu:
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
        for dm in re.finditer(r"\d{3,7}", seg_no_parens):
            _verify_crnti_token(dm.group(0), seg_start + dm.start(), seg_start + dm.end())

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
    # 严格要求命中非空实体桶或原问句显式复述，关闭空桶绕过；严禁放行携带统计单位或统计计数词的数字。
    for bucket_name, pat in _V3_TYPED_ENTITY_PATTERNS:
        bset = _get_entity_bucket_values(entity_buckets, bucket_name)
        for me in pat.finditer(text):
            val_group = me.group(1)
            g_start = me.start(1)
            for dm in re.finditer(r"(?:\d+_)?\d+(?:\.\d+)?", val_group):
                d_s = g_start + dm.start()
                d_e = g_start + dm.end()
                tok_val = dm.group(0)
                tail_ctx = text[d_e : min(len(text), d_e + 10)]
                # 严禁放行携带统计单位或统计计数词（如 "3 次" / "15 个用户" / "10 dB"）的数字！
                if _STAT_METRIC_UNIT_GUARD_RE.match(tail_ctx) or _V3_STAT_COUNT_SUFFIX_RE.match(tail_ctx):
                    continue
                if tok_val in bset or tok_val in question_nums:
                    _mask_span(d_s, d_e)

    # 2f-i) 前置序数型实体编号（第 12 符号 / 第 7 时隙 / 第 0 资源 / 第 151 帧）与 "分组取值=12, 13"：
    # 严格按对应实体桶（或问句字面量）核对，绝不盲目放行未查出的编造编号！
    for bucket_name, pat in _V3_PREFIX_ORDINAL_ENTITY_PATTERNS:
        bset = _get_entity_bucket_values(entity_buckets, bucket_name)
        if not bset and not question_nums:
            continue
        for me in pat.finditer(text):
            val_group = me.group(1)
            g_start = me.start(1)
            for dm in re.finditer(r"\d+", val_group):
                d_s = g_start + dm.start()
                d_e = g_start + dm.end()
                tok_val = dm.group(0)
                if tok_val in bset or tok_val in question_nums:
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
        ("symIdx", "ueSymPos"),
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

        # V-72: 若未核验整数存在于 queried_entities 实体白名单桶中，给出格式纠偏提示（避免误导模型删除真实维度取值）
        matched_entity_hints: list[str] = []
        if not is_pct_or_pp and not tok_unit and num_val >= 0 and float(num_val).is_integer():
            int_s = str(int(num_val))
            seen_canons: set[str] = set()
            for bk_nm, canon_nm in _entity_hint_bucket_order:
                if canon_nm in seen_canons:
                    continue
                bvals = entity_buckets.get(bk_nm) or set()
                if int_s in bvals:
                    seen_canons.add(canon_nm)
                    matched_entity_hints.append(f"{canon_nm}={int_s}")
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
        r"(?:\b(?:ts_epoch_ms|ts_rel_sec)\b(?:\s*[=:：]?\s*[+\-]?\d+(?:\.\d+)?)?|\b1[6-9]\d{11}\b)",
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



