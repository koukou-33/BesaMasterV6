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
_ANOMALY_OR_GAP_RE = re.compile(
    r"(什么时候开始|恶化|掉坑|突变|没有突变|为什么.*高|毛刺|大气波导|局部差异|时间点是什么时候|差距较大|差距大|差异较大|差异大|偏大|不同步)",
    re.IGNORECASE,
)


def _is_intra_dataset_cell_comparison(q: str) -> bool:
    """判断问句是否在比较同一份数据集内部的不同小区（例如 101 小区 vs 302 小区），而非跨数据集 A/B 对比。"""
    if _MULTI_DATASET_AB_RE.search(q):
        return False
    return len(_CELL_MENTION_RE.findall(q)) >= 2 or bool(_CROSS_CELL_PHRASE_RE.search(q))


_TIME_TOKEN = r"\d{1,2}:\d{2}:\d{2}(?:\.\d+)?"
_TIME_BETWEEN_RE = re.compile(rf"({_TIME_TOKEN})\s*(?:~|～|\-|到|至)\s*({_TIME_TOKEN})")
_TIME_AFTER_RE = re.compile(rf"(?:从\s*)?({_TIME_TOKEN})\s*(?:之后|以后|开始|往后|起|后)")
_TIME_BEFORE_RE = re.compile(rf"({_TIME_TOKEN})\s*(?:之前|以前|为止|前)")


def _norm_time_str(t: str) -> str:
    t = t.strip()
    if "." in t:
        hms, frac = t.split(".", 1)
    else:
        hms, frac = t, ""
    parts = hms.split(":")
    if len(parts) == 3:
        hms = f"{int(parts[0]):02d}:{int(parts[1]):02d}:{int(parts[2]):02d}"
    return f"{hms}.{frac}" if frac else hms


def _extract_wall_time_range(q: str) -> tuple[str | None, str | None] | None:
    m = _TIME_BETWEEN_RE.search(q)
    if m:
        return (_norm_time_str(m.group(1)), _norm_time_str(m.group(2)))
    m = _TIME_AFTER_RE.search(q)
    if m:
        return (_norm_time_str(m.group(1)), None)
    m = _TIME_BEFORE_RE.search(q)
    if m:
        return (None, _norm_time_str(m.group(1)))
    return None


def _extract_subject_assertion(q: str) -> str | None:
    m = _ASSERTION_CLAUSE_RE.search(q)
    if not m:
        return None
    clause = m.group(1).strip()
    return clause if len(clause) >= 6 else None


def _build_stacked_context_prompt(ctx: InheritedSessionContext | None) -> str:
    """将会话初始核心问题（root_question）、用户声明的前提假设与历史轮次叠加为系统提示词上下文。"""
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
    """正交四维十类意图解析：先执行 Stage 1 确定性规则与门禁，再融合多轮上下文继承与 Stage 2 分类。"""
    q = (question or "").strip()
    enabled_mounts = [m for m in mounts if m.enabled]
    enabled_ids = [m.dataset_id for m in enabled_mounts]
    ds_map = {d.dataset_id: d for d in datasets}
    detected_assertion = _extract_subject_assertion(q)
    detected_time_range = _extract_wall_time_range(q)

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

    # ---------- Stage 2: 规则 + 多轮上下文继承 + 可选内网 LLM 结构化分类 ----------
    primary = _classify_primary_intent_rules(q, len(enabled_ids), bool(control_actions))
    inherited_flag = False
    target_metrics: list[str] = list(explicit_metrics)

    # 多轮追问上下文继承：当追问未显式提及新指标时，沿用本会话活跃指标与异常排查主线
    if inherited_context is not None and primary not in (
        PrimaryIntent.SESSION_CONTROL,
        PrimaryIntent.DATA_AUDIT,
        PrimaryIntent.EXPLORATORY_OR_OOS,
    ):
        if not target_metrics and inherited_context.active_metrics:
            target_metrics = list(inherited_context.active_metrics)
            inherited_flag = True

        # 若上一轮是突变/异常诊断，且本轮追问“时间点是什么时候 / 变化是怎么样的 / 为什么 / 哪个小区”等，保持 ANOMALY_DIAGNOSE 不断链
        if (
            inherited_context.active_intent == PrimaryIntent.ANOMALY_DIAGNOSE
            and primary == PrimaryIntent.METRIC_OBSERVE
            and (not explicit_metrics or set(explicit_metrics) == set(inherited_context.active_metrics))
            and _FOLLOWUP_ANOMALY_RE.search(q)
        ):
            primary = PrimaryIntent.ANOMALY_DIAGNOSE
            inherited_flag = True

    secondary: list[PrimaryIntent] = []

    if llm_client and llm_client.is_live:
        try:
            ctx_block = _build_stacked_context_prompt(inherited_context)
            sys_prompt = (
                "你是 5G NR SRS 意图路由器。请结合会话历史上下文（不得遗忘初始核心问题与当前关注的指标），"
                "从以下 10 类标准意图中选择 primary_intent 并返回 JSON: "
                '{"primary_intent": "...", "confidence": 0.9}。\n'
                "重要规则：AB_COMPARISON 仅用于对比 2 份及以上不同数据集（如优化前后、开关前后、A组与B组）；"
                "若用户比较的是同一份数据集内部的不同小区（如 101 小区 vs 302 小区、某小区突变另一小区未突变、两个小区差距较大），"
                "严禁返回 AB_COMPARISON，应返回 ANOMALY_DIAGNOSE（涉及突变/差距大/异常）或 METRIC_OBSERVE（纯分布/趋势观察）。\n"
                "合法值: " + ", ".join(p.value for p in PrimaryIntent)
            )
            if ctx_block:
                sys_prompt += "\n\n" + ctx_block
            llm_res = llm_client.chat_json(
                system_prompt=sys_prompt,
                user_prompt=f"本轮追问/问题: {q}\n已启用数据集数: {len(enabled_ids)}",
            )
            if llm_res and llm_res.get("primary_intent") in {p.value for p in PrimaryIntent}:
                primary = PrimaryIntent(llm_res["primary_intent"])
        except Exception:
            pass

    # 后置硬护栏：单数据集内跨小区对比（如 101 小区 vs 302 小区、二者差距较大）严禁误归类为跨数据集 AB_COMPARISON
    if primary == PrimaryIntent.AB_COMPARISON and not _MULTI_DATASET_AB_RE.search(q):
        if _is_intra_dataset_cell_comparison(q) or (
            len(enabled_ids) == 1 and ("小区" in q or bool(_ANOMALY_OR_GAP_RE.search(q)))
        ):
            primary = PrimaryIntent.ANOMALY_DIAGNOSE if _ANOMALY_OR_GAP_RE.search(q) else PrimaryIntent.METRIC_OBSERVE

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
        bindings = {"SINGLE": matched or enabled_ids[0]} if enabled_ids else {}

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
    if _is_intra_dataset_cell_comparison(q):
        return PrimaryIntent.ANOMALY_DIAGNOSE if _ANOMALY_OR_GAP_RE.search(q) else PrimaryIntent.METRIC_OBSERVE
    if _MULTI_DATASET_AB_RE.search(q) or re.search(r"对比|对照", q, re.IGNORECASE):
        return PrimaryIntent.AB_COMPARISON
    if re.search(r"SPF|3D/4D|生效比例|生效占比|为什么\s*OFF|开关.*生效", q, re.IGNORECASE):
        return PrimaryIntent.FEATURE_AUDIT
    if re.search(r"同步|联动|符合预期|相关性|跟.*有关系", q, re.IGNORECASE):
        return PrimaryIntent.METRIC_COUPLING
    if _ANOMALY_OR_GAP_RE.search(q):
        return PrimaryIntent.ANOMALY_DIAGNOSE
    if re.search(r"有哪些字段|盘点|流控丢了多少|坏行|体检|质量", q, re.IGNORECASE):
        return PrimaryIntent.DATA_AUDIT
    if re.search(r"变化|趋势|分布|怎么样|看看|画出", q, re.IGNORECASE):
        return PrimaryIntent.METRIC_OBSERVE
    return PrimaryIntent.DATA_AUDIT if enabled_cnt > 0 else PrimaryIntent.EXPLORATORY_OR_OOS
