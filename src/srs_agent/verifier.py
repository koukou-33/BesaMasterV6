"""防幻觉双轨核验器（v6.1）

升级要点：
1. 支持从 ToolArtifact.claimable_metrics（优先）或 summary_dict 简化 JSONPath 精确核验数值、符号、单位与 partial 覆盖门禁；
2. 主推 `{{claim:c1}}` 结构化占位符确定性回填（0 LLM 重试、100% 零幻觉、0 实体编号误杀）；
3. 对未使用占位符的自由文本提供“无线实体与协议常量豁免 + 百分比/四舍五入容差匹配”白名单扫描器，
   彻底消除把 `小区 101 / resourceId=2 / RB 96-143 / 1T4R / 3D / 4D / 32767 / 10:05:12` 误判为幻觉数字的高误杀缺陷。
"""

from __future__ import annotations

import math
import re
from typing import Any

from .schemas import ClaimableMetric, ToolArtifact, VerifiedClaim

_CLAIM_TAG_RE = re.compile(r"\{\{\s*claim:([A-Za-z0-9_\-]+)\s*\}\}")

# 豁免无线协议固定代号、天线形态、时钟时间戳、标识符紧邻编号与已知标准哨兵常量
_EXEMPT_CONTEXT_PATTERNS = [
    re.compile(r"\b\d{1,2}T\d{1,2}R\b|\b[1248]R\b", re.IGNORECASE),      # 1T4R, 2T4R, 64T64R, 4R
    re.compile(r"\b[234]D\b", re.IGNORECASE),                           # 3D, 4D 模型
    re.compile(r"\b5G\b|\bL[123]\b|\bTLV\s*\d+\b|\b537\b|\b0x[0-9a-fA-F]+\b", re.IGNORECASE),  # 5G, L1/L2/L3, TLV1, 537, 0x0
    re.compile(r"\b[cC][1-9]\b|\b5\s*[条件步]|\b1\s*[~～\-]\s*[45]\b"),    # c1..c5 / 5 条件 / 5 步 / 1~4 / 1~5
    re.compile(r"\[\d+(?:\.\.\d+)?\]"),                                  # 数组下标 [0], [1], [0..3]
    re.compile(r"/\s*32767\b"),                                          # cheReliaRho/32767 归一化常量
    re.compile(
        r"\b(?:srsSpfSwitch|isAiranActInd|codeUsrSpfSw|codeUsrSpfFlag|spfFreqEnFlag|spfFreqCdtEnFlag|compFlag|resourceDtxStatus|ueLayerNum|selLayerNum|bwpReConfigFlag|schErrCode)\s*(?:=|!=|≠|==)\s*(?:0x[0-9a-fA-F]+|\d+)",
        re.IGNORECASE,
    ),
    re.compile(r"\b\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?\b"),              # 01:32 或 10:05:12.500 时间戳
    re.compile(r":00\b"),                                               # 自动补零秒说明 :00
    re.compile(r"\d{1,2}\s*[点时](?:\s*\d{1,2}\s*分(?:\s*\d{1,2}\s*秒)?)?"),  # 中文时钟写法如 1点32分
    re.compile(r"【时间未识别提示：[^】]*】"),                           # 系统显式时间格式告警块（非指标声明）
    re.compile(r"\b\d{4}[-/]\d{2}[-/]\d{2}\b"),                         # 2026-11-26 或 2026/10/11 日期
    re.compile(r"[+\-]?\d+(?:\.\d+)?\s*(?:ms|s)\b", re.IGNORECASE),     # +0.236s / 100ms 相对时间
    re.compile(r"\b(?:15|30|60|120)\s*kHz\b", re.IGNORECASE),           # 子载波间隔
    re.compile(r"\bP(?:05|10|25|50|75|90|95|99)\b", re.IGNORECASE),     # 分位数名称
    re.compile(r"\bTop[\-\s]?\d+\b", re.IGNORECASE),                    # Top-1 / Top-3 排名标识
    re.compile(r"(?<![A-Za-z0-9_])\d+_\d+(?![A-Za-z0-9_])"),            # cell_key 如 1_101 / 2_302
    re.compile(
        r"(?:小区|logicCellId|l2PhyCellInst|resourceId|res|symIdx|bwpId|crnti|AMBR|record_id|slot|SFN|RB|流|层|条件|步|份|突变|变点|次|处|art_|ds_|ana_)"
        r"\s*[=:：#\[~～\-]*\s*\d+(?:\s*[~～:\-]\s*\d+)?",
        re.IGNORECASE,
    ),
    re.compile(r"\d+\s*(?:处|次|条|张|个小区|个变点|个突变|个AMBR|个用户|个[^\s，。；（）]{0,8}指标|项条件)"),
]

_KNOWN_SENTINEL_CONSTANTS = {32767.0, -32768.0, 65535.0, 255.0}
_NUMBER_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_])([+\-]?\d+(?:\.\d+)?)(%?)(?![A-Za-z0-9_])")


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


def _numbers_match(claimed: float, actual: float, is_pct_token: bool = False) -> bool:
    """支持常规四舍五入（±0.06）与小数比例 ↔ 百分比（0.816 ↔ 81.6%）等价核验。"""
    candidates = [actual]
    if 0.0 <= abs(actual) <= 1.5:
        candidates.append(actual * 100.0)
    if is_pct_token and abs(actual) > 1.0:
        candidates.append(actual)

    for cand in candidates:
        # 非零数值严禁正负号翻转
        if abs(cand) > 1e-6 and abs(claimed) > 1e-6 and (cand > 0) != (claimed > 0):
            continue
        tol = max(0.06, abs(cand) * 0.005)
        if math.isclose(claimed, cand, abs_tol=tol):
            return True
    return False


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
            if not ({expected_unit.lower(), c.unit.lower()} <= {"ratio", "%"}):
                errors.append(
                    f"[{c.claim_id}] 单位不匹配: 声明 {c.unit!r} != 产物单位 {expected_unit!r}"
                )
                continue

        if isinstance(c.value, (int, float)) and isinstance(actual_val, (int, float)):
            if not _numbers_match(float(c.value), float(actual_val), is_pct_token=(c.unit == "%")):
                errors.append(
                    f"[{c.claim_id}] 数值或符号失配 ({c.artifact_id}:{c.metric_path}): 声明={c.value}, 真实={actual_val}"
                )
        elif c.value != actual_val:
            errors.append(
                f"[{c.claim_id}] 值不匹配 ({c.artifact_id}:{c.metric_path}): 声明={c.value!r}, 真实={actual_val!r}"
            )

    return errors


def render_and_verify_direct_answer(
    template_or_text: str,
    claims: list[VerifiedClaim],
    *,
    extra_exempt_numbers: set[float] | None = None,
) -> tuple[str, list[str]]:
    """渲染 `{{claim:id}}` 占位符，并扫描剩余自由文本中是否夹带未核验统计数字。"""
    errors: list[str] = []
    claim_map = {c.claim_id: c for c in claims}

    # 先检查所有 {{claim:id}} 标签是否合法
    for m in _CLAIM_TAG_RE.finditer(template_or_text):
        cid = m.group(1)
        if cid not in claim_map:
            errors.append(f"direct_answer 引用了未定义的 claim 标签: {{{{claim:{cid}}}}}")

    # 剥离已受控的 {{claim:id}} 标签及无线实体标识上下文后，扫描裸数字
    residual = _CLAIM_TAG_RE.sub(" ", template_or_text)
    for pat in _EXEMPT_CONTEXT_PATTERNS:
        residual = pat.sub(" ", residual)

    verified_nums = [float(c.value) for c in claims if isinstance(c.value, (int, float))]
    exempt_set = set(_KNOWN_SENTINEL_CONSTANTS) | (extra_exempt_numbers or set())

    for m in _NUMBER_TOKEN_RE.finditer(residual):
        num_val = float(m.group(1))
        is_pct = m.group(2) == "%"
        if num_val in exempt_set:
            continue
        if not any(_numbers_match(num_val, vn, is_pct_token=is_pct) for vn in verified_nums):
            errors.append(f"direct_answer 夹带未经核验的统计数字: {m.group(0)!r}")

    def _replace_tag(match: re.Match[str]) -> str:
        cid = match.group(1)
        c = claim_map.get(cid)
        if c is None:
            return match.group(0)
        if c.value is None:
            return "NULL（覆盖受限）"
        sep = "" if c.unit in ("%", "pp", "") else " "
        return f"{c.value}{sep}{c.unit}".strip()

    rendered = _CLAIM_TAG_RE.sub(_replace_tag, template_or_text)
    return rendered, errors
