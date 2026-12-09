"""两阶段混合意图路由器（Stage 1 确定性控制动作/框选/基数门禁 + Stage 2 LLM/规则 10 类意图分类）。"""

from __future__ import annotations

import re
from typing import Any

from ..knowledge.playbook import PlaybookLibrary
from ..llm.client import InternalLLMClient
from ..schemas import (
    DatasetAsset,
    DrillLevel,
    IntentParseResult,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
)

_OOS_RE = re.compile(r"(L3\s*信令|RRC\s*重配|核心网|硬件告警|风扇温度|电源模块|天馈驻波比|光模块)", re.IGNORECASE)
_RECORD_DRILL_RE = re.compile(r"(record_id\s*=?\s*\d+|原始行|回查|展开\s*isRsrp|框选)", re.IGNORECASE)
_EXCLUDE_SENTINEL_RE = re.compile(r"剔除\s*(\-?\d+)|把\s*(\-?\d+)\s*(?:设为|当成|作为)[^，。,.]{0,12}哨兵", re.IGNORECASE)
_ROLE_ASSIGN_RE = re.compile(r"(?:标成|设为|指派为)\s*([AB])\s*组", re.IGNORECASE)


def parse_intent_two_stage(
    question: str,
    *,
    datasets: list[DatasetAsset],
    mounts: list[SessionDatasetMount],
    playbooks: PlaybookLibrary,
    scope: ScopeFilter | None = None,
    llm_client: InternalLLMClient | None = None,
) -> IntentParseResult:
    """正交四维十类意图解析：先执行 Stage 1 确定性规则与门禁，再融合 Stage 2 分类。"""
    q = (question or "").strip()
    enabled_mounts = [m for m in mounts if m.enabled]
    enabled_ids = [m.dataset_id for m in enabled_mounts]
    ds_map = {d.dataset_id: d for d in datasets}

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

    # 检测前端框选透传或显式 record_id 溯源 -> 直达 MICRO_DRILLDOWN
    if (scope and (scope.slot_range is not None or scope.rb_range is not None)) or _RECORD_DRILL_RE.search(q):
        return IntentParseResult(
            primary_intent=PrimaryIntent.MICRO_DRILLDOWN,
            analysis_depth="OBSERVE",
            dataset_cardinality="SINGLE" if enabled_ids else "META_ONLY",
            start_grain=DrillLevel.RECORD,
            matched_playbook_id="micro_drilldown_v1",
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
            control_actions=control_actions,
            confidence=0.95,
            ambiguity_reason=None,
        )

    # ---------- Stage 2: 规则 + 可选内网 LLM 结构化分类 ----------
    primary = _classify_primary_intent_rules(q, len(enabled_ids), bool(control_actions))
    secondary: list[PrimaryIntent] = []

    if llm_client and llm_client.is_live:
        try:
            llm_res = llm_client.chat_json(
                system_prompt=(
                    "你是 5G NR SRS 意图路由器。从以下 10 类标准意图中选择 primary_intent 并返回 JSON: "
                    '{"primary_intent": "...", "confidence": 0.9}。合法值: '
                    + ", ".join(p.value for p in PrimaryIntent)
                ),
                user_prompt=f"问题: {q}\n已启用数据集数: {len(enabled_ids)}",
            )
            if llm_res and llm_res.get("primary_intent") in {p.value for p in PrimaryIntent}:
                primary = PrimaryIntent(llm_res["primary_intent"])
        except Exception:
            pass

    # 复合问句检测（如 特性审计 + 联动归因）
    if primary == PrimaryIntent.FEATURE_AUDIT and re.search(r"干扰|NI|RSRP|耦合|关系", q, re.IGNORECASE):
        secondary.append(PrimaryIntent.METRIC_COUPLING)
    if primary == PrimaryIntent.AB_COMPARISON and re.search(r"SPF|生效|占比", q, re.IGNORECASE):
        secondary.append(PrimaryIntent.FEATURE_AUDIT)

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
    elif re.search(r"CRNTI|用户|连接段|UDT", q, re.IGNORECASE):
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
            control_actions=control_actions,
            confidence=0.95,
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
        # 优先按 alias_in_session -> display_name 匹配问句中提及的数据集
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
        bindings = {"SINGLE": matched or enabled_ids[0]} if enabled_ids else {}

    return IntentParseResult(
        primary_intent=primary,
        secondary_intents=secondary,
        analysis_depth=depth,
        dataset_cardinality=card,
        start_grain=start_grain,
        matched_playbook_id=pb_id,
        control_actions=control_actions,
        dataset_bindings=bindings,
        confidence=0.92 if ambiguity is None else 0.65,
        ambiguity_reason=ambiguity,
    )


def _classify_primary_intent_rules(q: str, enabled_cnt: int, has_ctrl: bool) -> PrimaryIntent:
    if has_ctrl and not re.search(r"对比|占比|变化|为什么|排查|统计|看看|分析|相关|体检", q):
        return PrimaryIntent.SESSION_CONTROL
    if re.search(r"批量|排行|多份|10\s*份|横向对比", q, re.IGNORECASE) or (
        enabled_cnt >= 3 and re.search(r"统计.*(?:中位数|P95|占比)", q)
    ):
        return PrimaryIntent.MULTI_BENCHMARK
    if re.search(r"A/B|对比|两份|两个版本|开关前后|对照", q, re.IGNORECASE):
        return PrimaryIntent.AB_COMPARISON
    if re.search(r"SPF|3D/4D|生效比例|生效占比|为什么\s*OFF|开关.*生效", q, re.IGNORECASE):
        return PrimaryIntent.FEATURE_AUDIT
    if re.search(r"同步|联动|符合预期|相关性|跟.*有关系", q, re.IGNORECASE):
        return PrimaryIntent.METRIC_COUPLING
    if re.search(r"什么时候开始|恶化|掉坑|突变|为什么.*高|毛刺|大气波导|局部差异", q, re.IGNORECASE):
        return PrimaryIntent.ANOMALY_DIAGNOSE
    if re.search(r"有哪些字段|盘点|流控丢了多少|坏行|体检|质量", q, re.IGNORECASE):
        return PrimaryIntent.DATA_AUDIT
    if re.search(r"变化|趋势|分布|怎么样|看看|画出", q, re.IGNORECASE):
        return PrimaryIntent.METRIC_OBSERVE
    return PrimaryIntent.DATA_AUDIT if enabled_cnt > 0 else PrimaryIntent.EXPLORATORY_OR_OOS
