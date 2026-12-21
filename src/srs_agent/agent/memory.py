"""BesaMaster v6.2 四层工作记忆（M1~M4）与持久化调查计划确定性归约引擎。

职责与核心不变量：
1. Layer M1 (`BackgroundMemory`)：规范化 `fact_key` 实体键控 Upsert、`superseded_by` 链式纠错、
   `entity_profiles` 确定性派生视图，以及与 `sessions.subject_assertion` / `active_scope_json` 的双向同步。
2. Layer M2 (`ActiveInvestigationPlan`)：6 类 `PlanAction`（含 `CROSS_PLAN_CORRELATE`）状态机转移、
   单调 `FocusFrame` 推进、`plan_steps` / `hypothesis_ledger` / `artifact_index`（含 `covered_metrics`
   支撑 Tier-0 `REUSE_ONLY` 与 Tier-1 `REUSE_PLUS_DELTA`）跨轮持久化与 `conclusion_digest` 结晶。
3. Layer M3 (`ArchivedPlans`)：正交话题切换无损冻结、三维检索自动重激活（事件锚点 / 回指词+话题签名 /
   显式 `target_plan_id`），以及跨计划关联（`linked_plan_ids` + `get_linked_plans` + `collect_reusable_artifacts`）。
4. 硬单调性防退化不变量（I1~I5）：
   - I1 (Scope Non-Null Lock): `SUPPLEMENT_FACTS` / `DEEPEN_INVESTIGATION` / `CROSS_PLAN_CORRELATE` 下非空局部焦点严禁清空；
   - I2 (Monotonic Stage & Intent Ratchet): 同计划非 `RESET_SCOPE` 下 `STAGE_RANK` 单调不减，深度意图严禁倒退回 `METRIC_OBSERVE` / `DATA_AUDIT`；
   - I3 (Dual-Mode Declarative Fact Parity): 纯背景事实陈述且存在 `active_plan` 时强制收敛为 `SUPPLEMENT_FACTS`；
   - I4 (Mount-Drift Stale Isolation): 挂载指纹漂移时保留 M1/M2 框架，旧产物与假设强制标 stale；
   - I5 (Valid-Turn Atomic Commit): 仅合法终态（`COMPLETED` / `COMPLETED_FACT_ONLY` / `PARTIAL_BUDGET` / `SESSION_CONTROL`）允许提交工作记忆。
"""

from __future__ import annotations

import datetime as dt
import json
import math
import re
from pathlib import Path
from typing import Any, Literal

from ..schemas import (
    STAGE_RANK,
    ArtifactIndexEntry,
    ArtifactRef,
    ContrastAnchor,
    DomainFact,
    DrillLevel,
    EventAnchor,
    EvidenceType,
    FactCategory,
    FinalReport,
    FocusDelta,
    FocusFrame,
    HypothesisStatus,
    InputInterpretationResult,
    InvestigationPlan,
    InvestigationStage,
    PersistedHypothesis,
    PlanAction,
    PlanStep,
    PrimaryIntent,
    SessionWorkingMemory,
    ToolArtifact,
    compute_scope_hash,
    extract_cell_display_id,
)

VALID_MEMORY_TURN_STATUSES: tuple[str, ...] = (
    "COMPLETED",
    "COMPLETED_FACT_ONLY",
    "PARTIAL_BUDGET",
)

VALID_COMMIT_TURN_STATUSES: frozenset[str] = frozenset(
    {*VALID_MEMORY_TURN_STATUSES, "SESSION_CONTROL"}
)

DEFAULT_PLAYBOOK_BY_INTENT: dict[PrimaryIntent, str | None] = {
    PrimaryIntent.DATA_AUDIT: "data_audit_v1",
    PrimaryIntent.METRIC_OBSERVE: "metric_observe_v1",
    PrimaryIntent.ANOMALY_DIAGNOSE: "changepoint_diagnose_v1",
    PrimaryIntent.AB_COMPARISON: "ab_comparison_v1",
    PrimaryIntent.MULTI_BENCHMARK: "batch_benchmark_v1",
    PrimaryIntent.FEATURE_AUDIT: "feature_audit_v1",
    PrimaryIntent.METRIC_COUPLING: "metric_coupling_v1",
    PrimaryIntent.MICRO_DRILLDOWN: "micro_drilldown_v1",
    PrimaryIntent.SESSION_CONTROL: None,
    PrimaryIntent.EXPLORATORY_OR_OOS: None,
}

DEFAULT_REQUIRED_EVIDENCE_BY_INTENT: dict[PrimaryIntent, list[EvidenceType]] = {
    PrimaryIntent.DATA_AUDIT: [EvidenceType.SCHEMA_OVERVIEW, EvidenceType.STATS_SUMMARY],
    PrimaryIntent.METRIC_OBSERVE: [
        EvidenceType.STATS_SUMMARY,
        EvidenceType.SERIES_PROFILE,
        EvidenceType.SCATTER_CHART,
    ],
    PrimaryIntent.ANOMALY_DIAGNOSE: [
        EvidenceType.CHANGEPOINT_SCAN,
        EvidenceType.SUBGROUP_RANK,
        EvidenceType.SCATTER_CHART,
    ],
    PrimaryIntent.AB_COMPARISON: [
        EvidenceType.SCHEMA_OVERVIEW,
        EvidenceType.GROUP_COMPARISON,
        EvidenceType.CONFOUNDER_CHECK,
        EvidenceType.CDF_CHART,
    ],
    PrimaryIntent.MULTI_BENCHMARK: [
        EvidenceType.STATS_SUMMARY,
        EvidenceType.ACTIVATION_RATIO,
        EvidenceType.BAR_CHART,
    ],
    PrimaryIntent.FEATURE_AUDIT: [EvidenceType.ACTIVATION_RATIO, EvidenceType.PIE_CHART],
    PrimaryIntent.METRIC_COUPLING: [
        EvidenceType.METRIC_COUPLING,
        EvidenceType.STATS_SUMMARY,
        EvidenceType.SCATTER_CHART,
    ],
    PrimaryIntent.MICRO_DRILLDOWN: [EvidenceType.EVIDENCE_DRILLDOWN],
    PrimaryIntent.SESSION_CONTROL: [],
    PrimaryIntent.EXPLORATORY_OR_OOS: [],
}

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

# 确定性无线物理/拓扑背景陈述正则
_CELL_BAND_FACT_RE = re.compile(
    r"(?:小区\s*)?(?P<cell>(?:\d+_)?\d{1,5})\s*(?:号?小区)?\s*(?:=|是|为|属于|工作在|配置为|频段为?|改成|改为|更正为|调整为|换成|换为|设为|变成)\s*"
    r"(?P<band>(?:\d+(?:\.\d+)?\s*(?:GHz|MHz|G|M))|(?:[nNbB]\d{1,3}))(?:\s*小区|\s*频段|\s*载波)?",
    re.IGNORECASE,
)
_CELL_ANTENNA_FACT_RE = re.compile(
    r"(?:小区\s*)?(?P<cell>(?:\d+_)?\d{1,5})\s*(?:号?小区)?\s*(?:=|是|为|配置为|改成|改为|更正为|调整为|换成|换为|设为)?\s*"
    r"(?P<ant>\d{1,3}T\d{1,3}R)(?:\s*小区|\s*天线)?",
    re.IGNORECASE,
)
_CELL_HEIGHT_FACT_RE = re.compile(
    r"(?:小区\s*)?(?P<cell>(?:\d+_)?\d{1,5})\s*(?:号?小区)?\s*(?:天线)?挂高\s*(?:=|是|为|改成|改为|更正为|调整为|调到|调至|设为)?\s*"
    r"(?P<height>\d+(?:\.\d+)?)\s*(?:米|m\b)",
    re.IGNORECASE,
)
_CO_SITE_FACT_RE = re.compile(
    r"(?P<c1>(?:\d+_)?\d{1,5})\s*(?:与|和|跟)\s*(?P<c2>(?:\d+_)?\d{1,5})\s*(?P<rel>共站[^\s，,。；;]*)",
    re.IGNORECASE,
)
_SUBJECT_ASSERTION_RE = re.compile(
    r"(所有\s*crnti[^\s，,。；;]*|同一[个台部测试拉网]*\s*(?:测试)?(?:终端|用户|UE)[^\s，,。；;]*|单终端拉网[^\s，,。；;]*)",
    re.IGNORECASE,
)
_INTERROGATIVE_CUE_RE = re.compile(
    r"(\?|？|吗|呢|怎么|如何|多少|几个|几次|哪些|什么|为什么|为何|是不是|有没有|是否存在|看看|看下|统计|对比|画出|盘点)",
    re.IGNORECASE,
)
_BACKREF_CUE_RE = re.compile(
    r"(回到|刚才|之前|前面|原来|继续看|切回|早先|上一[个轮]|那个)",
    re.IGNORECASE,
)
_CORRELATE_CUE_RE = re.compile(
    r"(关联|结合|联合|一起看|综合|联系|有关吗|有关系吗|影响.*刚才|刚才.*影响)",
    re.IGNORECASE,
)
_SFN_MENTION_RE = re.compile(r"(?:sfn|帧号|无线帧)\s*[=:：#]?\s*(\d{1,4})", re.IGNORECASE)
_JUMP_MENTION_RE = re.compile(
    r"(-?\d+(?:\.\d+)?)\s*(?:->|→|到|至|跳变到|突变到|变为)\s*(-?\d+(?:\.\d+)?)"
)
_HMS_RE = re.compile(r"(?P<h>\d{1,2}):(?P<m>\d{2}):(?P<s>\d{2})(?:\.\d+)?")

_NR_BAND_HINT: dict[str, tuple[float, str, str]] = {
    "4.9GHZ": (4.9, "n79", "high_freq"),
    "3.5GHZ": (3.5, "n78", "mid_freq"),
    "2.6GHZ": (2.6, "n41", "mid_freq"),
    "2.1GHZ": (2.1, "n1", "mid_freq"),
    "1.8GHZ": (1.8, "n3", "mid_freq"),
    "900MHZ": (0.9, "n8", "low_freq"),
    "800MHZ": (0.8, "n20", "low_freq"),
    "700MHZ": (0.7, "n28", "low_freq"),
    "N79": (4.9, "n79", "high_freq"),
    "N78": (3.5, "n78", "mid_freq"),
    "N41": (2.6, "n41", "mid_freq"),
    "N1": (2.1, "n1", "mid_freq"),
    "N3": (1.8, "n3", "mid_freq"),
    "N28": (0.7, "n28", "low_freq"),
}

_TOPIC_KEYWORD_ALIASES: dict[str, tuple[str, ...]] = {
    "tavalue": ("tavalue", "ta突变", "ta跳变", "ta变化", "时延提前", "ta "),
    "spf": ("spf", "codeusrspfflag", "codeusrspfsw", "空域滤波"),
    "usrrsrp": ("usrrsrp", "rsrp", "接收功率", "电平"),
    "presinr": ("presinr", "sinr", "信噪比"),
    "srsuenidb": ("srsuenidb", "ni", "底噪", "干扰"),
}


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def is_valid_memory_commit_status(turn_status: str | None) -> bool:
    """不变量 I5 守卫：判定给定轮次状态是否允许将草稿态工作记忆提交持久化。"""
    if turn_status is None:
        return True
    return str(turn_status).strip().upper() in VALID_COMMIT_TURN_STATUSES


def align_cell_key(raw_cell: str, known_cells: list[str] | tuple[str, ...] = ()) -> str:
    """将口语简称小区号（如 '101'）确定性对齐到数据集标准 cell_key（如 '1_101'）。"""
    rc = str(raw_cell or "").strip()
    if not rc or not known_cells:
        return rc
    if rc in known_cells:
        return rc
    suffix_hits = [
        ck for ck in known_cells if ck.endswith(f"_{rc}") or ck.startswith(f"{rc}_")
    ]
    return suffix_hits[0] if len(suffix_hits) == 1 else rc


def _normalize_band_value(raw_band: str) -> tuple[str, dict[str, Any]]:
    b_clean = raw_band.strip()
    b_up = b_clean.upper().replace(" ", "")
    if b_up.endswith("GHZ"):
        num_str = b_up[:-3]
        norm_val = f"{num_str}GHz"
    elif b_up.endswith("G") and not b_up.startswith(("N", "B")):
        num_str = b_up[:-1]
        norm_val = f"{num_str}GHz"
    elif b_up.endswith("MHZ"):
        num_str = b_up[:-3]
        norm_val = f"{num_str}MHz"
    elif b_up.endswith("M") and not b_up.startswith(("N", "B")):
        num_str = b_up[:-1]
        norm_val = f"{num_str}MHz"
    elif b_up.startswith("N") and b_up[1:].isdigit():
        norm_val = f"n{b_up[1:]}"
    elif b_up.startswith("B") and b_up[1:].isdigit():
        norm_val = f"B{b_up[1:]}"
    else:
        norm_val = b_clean

    meta: dict[str, Any] = {}
    hint = _NR_BAND_HINT.get(norm_val.upper())
    if hint is not None:
        freq_g, nr_b, tier = hint
        meta = {"freq_ghz": freq_g, "nr_band": nr_b, "band_tier": tier}
    else:
        m_ghz = re.match(r"^(\d+(?:\.\d+)?)(GHz|MHz)$", norm_val, re.IGNORECASE)
        if m_ghz:
            val_f = float(m_ghz.group(1))
            freq_g = val_f if m_ghz.group(2).lower() == "ghz" else round(val_f / 1000.0, 4)
            tier = "high_freq" if freq_g >= 4.0 else ("mid_freq" if freq_g >= 1.5 else "low_freq")
            meta = {"freq_ghz": freq_g, "band_tier": tier}
    return norm_val, meta


def parse_fact_from_raw_text(
    raw_text: str,
    known_cells: list[str] | tuple[str, ...] = (),
    *,
    source: Literal["USER_DIALOG", "USER_UI_EDIT", "SESSION_META", "SYSTEM_INFERRED"] = "USER_DIALOG",
    turn_id: str | None = None,
) -> tuple[list[DomainFact], str]:
    """从紧凑表达式（如 '101=4.9G'）或自然语言陈述提取规范化 DomainFact 列表并返回剩余文本。"""
    text = str(raw_text or "").strip()
    if not text:
        return [], ""

    facts: list[DomainFact] = []
    residual = text

    for m in _CELL_BAND_FACT_RE.finditer(text):
        raw_c, raw_b = m.group("cell").strip(), m.group("band").strip()
        aligned_c = align_cell_key(raw_c, known_cells)
        short_c = extract_cell_display_id(aligned_c, raw_c)
        norm_val, meta = _normalize_band_value(raw_b)
        facts.append(
            DomainFact(
                fact_key=f"cell:{aligned_c}:band",
                category=FactCategory.ENTITY_PROFILE,
                entity_type="cell",
                entity_id=aligned_c,
                attribute="band",
                value=norm_val,
                display_text=f"{short_c}={norm_val}",
                normalized_meta=meta,
                raw_statement=m.group(0).strip(),
                physical_implication=f"小区 {aligned_c} 工作频段为 {norm_val}，决定其自由空间与穿透路径损耗基线",
                source=source,
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(m.group(0), " ")

    for m in _CELL_ANTENNA_FACT_RE.finditer(residual):
        raw_c, raw_ant = m.group("cell").strip(), m.group("ant").strip().upper()
        aligned_c = align_cell_key(raw_c, known_cells)
        short_c = extract_cell_display_id(aligned_c, raw_c)
        facts.append(
            DomainFact(
                fact_key=f"cell:{aligned_c}:antenna_config",
                category=FactCategory.ENTITY_PROFILE,
                entity_type="cell",
                entity_id=aligned_c,
                attribute="antenna_config",
                value=raw_ant,
                display_text=f"{short_c}={raw_ant}",
                raw_statement=m.group(0).strip(),
                source=source,
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(m.group(0), " ")

    for m in _CELL_HEIGHT_FACT_RE.finditer(residual):
        raw_c = m.group("cell").strip()
        h_val = float(m.group("height"))
        h_num: int | float = int(h_val) if h_val.is_integer() else h_val
        aligned_c = align_cell_key(raw_c, known_cells)
        short_c = extract_cell_display_id(aligned_c, raw_c)
        facts.append(
            DomainFact(
                fact_key=f"cell:{aligned_c}:antenna_height_m",
                category=FactCategory.ENTITY_PROFILE,
                entity_type="cell",
                entity_id=aligned_c,
                attribute="antenna_height_m",
                value=h_num,
                unit="m",
                display_text=f"{short_c}挂高={h_num}m",
                raw_statement=m.group(0).strip(),
                source=source,
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(m.group(0), " ")

    for m in _CO_SITE_FACT_RE.finditer(residual):
        c1 = align_cell_key(m.group("c1"), known_cells)
        c2 = align_cell_key(m.group("c2"), known_cells)
        pair_id = "_".join(sorted([c1, c2]))
        facts.append(
            DomainFact(
                fact_key=f"site:{pair_id}:co_location",
                category=FactCategory.RADIO_TOPO_ENV,
                entity_type="site",
                entity_id=pair_id,
                attribute="co_location",
                value=m.group("rel").strip(),
                display_text=m.group(0).strip()[:36],
                raw_statement=m.group(0).strip(),
                source=source,
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(m.group(0), " ")

    for m in _SUBJECT_ASSERTION_RE.finditer(residual):
        stmt = m.group(0).strip()
        facts.append(
            DomainFact(
                fact_key="session:global:subject_assertion",
                category=FactCategory.SUBJECT_ASSERTION,
                entity_type="session",
                entity_id="global",
                attribute="subject_assertion",
                value=stmt,
                display_text=stmt[:36],
                raw_statement=stmt,
                source=source,
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(m.group(0), " ")

    cleaned_residual = residual.strip(" ，,。；;、")
    if not facts and source in ("USER_UI_EDIT", "SESSION_META") and cleaned_residual:
        # 保底捕获任意自由文本会话前提/拓扑说明，避免 UI 或存量 subject_assertion 丢失
        kv_match = re.match(r"^(?P<k>[A-Za-z0-9_.\-]+)\s*=\s*(?P<v>.+)$", cleaned_residual)
        if kv_match:
            raw_k, raw_v = kv_match.group("k").strip(), kv_match.group("v").strip()
            aligned_k = align_cell_key(raw_k, known_cells)
            facts.append(
                DomainFact(
                    fact_key=f"cell:{aligned_k}:note" if aligned_k in known_cells else f"session:global:{raw_k}",
                    category=FactCategory.ENTITY_PROFILE if aligned_k in known_cells else FactCategory.RADIO_TOPO_ENV,
                    entity_type="cell" if aligned_k in known_cells else "session",
                    entity_id=aligned_k if aligned_k in known_cells else "global",
                    attribute="note" if aligned_k in known_cells else raw_k,
                    value=raw_v,
                    display_text=cleaned_residual[:36],
                    raw_statement=cleaned_residual,
                    source=source,
                    source_turn_id=turn_id,
                )
            )
        else:
            facts.append(
                DomainFact(
                    fact_key="session:global:subject_assertion",
                    category=FactCategory.SUBJECT_ASSERTION,
                    entity_type="session",
                    entity_id="global",
                    attribute="subject_assertion",
                    value=cleaned_residual,
                    display_text=cleaned_residual[:36],
                    raw_statement=cleaned_residual,
                    source=source,
                    source_turn_id=turn_id,
                )
            )
        cleaned_residual = ""

    return facts, cleaned_residual


def normalize_incoming_fact(
    fact: DomainFact,
    known_cells: list[str] | tuple[str, ...] = (),
    turn_id: str | None = None,
) -> DomainFact:
    """对齐 DomainFact 的简称小区号并补全频段物理元数据与 source_turn_id。"""
    upd: dict[str, Any] = {}
    eff_entity_id = fact.entity_id.strip()
    if fact.entity_type == "cell" and known_cells:
        aligned = align_cell_key(eff_entity_id, known_cells)
        if aligned != eff_entity_id:
            eff_entity_id = aligned
            upd["entity_id"] = aligned
            upd["fact_key"] = f"cell:{aligned}:{fact.attribute.strip()}"

    if fact.entity_type == "cell" and fact.attribute == "band" and isinstance(fact.value, str):
        norm_val, meta = _normalize_band_value(fact.value)
        if norm_val != fact.value:
            upd["value"] = norm_val
        merged_meta = {**meta, **(fact.normalized_meta or {})}
        if merged_meta != fact.normalized_meta:
            upd["normalized_meta"] = merged_meta
        short_c = extract_cell_display_id(eff_entity_id, fact.entity_id)
        legacy_wrong_short = eff_entity_id.split("_")[-1] if "_" in eff_entity_id else eff_entity_id
        if (
            not fact.display_text
            or fact.display_text == f"{fact.entity_id}={fact.value}"
            or (legacy_wrong_short != short_c and fact.display_text in (f"{legacy_wrong_short}={fact.value}", f"{legacy_wrong_short}={norm_val}"))
        ):
            upd["display_text"] = f"{short_c}={norm_val}"

    if turn_id and not fact.source_turn_id:
        upd["source_turn_id"] = turn_id

    if not upd:
        if not fact.fact_key.strip():
            fact.fact_key = f"{fact.entity_type}:{eff_entity_id}:{fact.attribute.strip()}"
        return fact
    if "fact_key" not in upd:
        upd["fact_key"] = f"{fact.entity_type}:{eff_entity_id}:{fact.attribute.strip()}"
    return fact.model_copy(update=upd)


def sync_legacy_subject_assertion_into_memory(
    memory: SessionWorkingMemory,
    subject_assertion: str | None,
    *,
    known_cells: list[str] | tuple[str, ...] = (),
) -> bool:
    """双向同步（Legacy -> M1）：将存量 sessions.subject_assertion 解析合并入 M1 BackgroundMemory。"""
    raw = str(subject_assertion or "").strip()
    if not raw:
        return False

    existing_summary = memory.background.compile_subject_assertion_summary()
    if existing_summary == raw:
        return False

    changed = False
    clauses = [c.strip() for c in re.split(r"[；;\n]+", raw) if c.strip()]
    for idx, clause in enumerate(clauses):
        parsed, leftover = parse_fact_from_raw_text(
            clause,
            known_cells,
            source="SESSION_META",
        )
        for pf in parsed:
            # 若已有多条自由文本断言则按子句区分或复用 subject_assertion 键
            if pf.fact_key == "session:global:subject_assertion" and len(clauses) > 1 and idx > 0:
                pf = pf.model_copy(
                    update={
                        "fact_key": f"session:global:subject_assertion_{idx}",
                        "attribute": f"subject_assertion_{idx}",
                    }
                )
            _, outcome = memory.background.upsert_fact(pf)
            if outcome != "UNCHANGED":
                changed = True
        if leftover and not parsed:
            fallback = DomainFact(
                fact_key="session:global:subject_assertion"
                if idx == 0
                else f"session:global:subject_assertion_{idx}",
                category=FactCategory.SUBJECT_ASSERTION,
                entity_type="session",
                entity_id="global",
                attribute="subject_assertion" if idx == 0 else f"subject_assertion_{idx}",
                value=leftover,
                display_text=leftover[:36],
                raw_statement=leftover,
                source="SESSION_META",
            )
            _, outcome = memory.background.upsert_fact(fallback)
            if outcome != "UNCHANGED":
                changed = True
    return changed


def expand_event_wall_time_window(
    wall_time: str | None,
    *,
    pre_seconds: int = 15,
    post_seconds: int = 10,
) -> tuple[str, str] | None:
    """围绕事件发生时刻（HH:MM:SS[.mmm]）计算确定性前后对比窗口（默认 [-15s, +10s]）。"""
    if not wall_time:
        return None
    m = _HMS_RE.search(str(wall_time))
    if not m:
        return None
    h, mi, s = int(m.group("h")), int(m.group("m")), int(m.group("s"))
    total = h * 3600 + mi * 60 + s
    start_s = max(0, total - int(pre_seconds))
    end_s = min(86399, total + int(post_seconds))

    def _fmt(sec: int) -> str:
        hh = sec // 3600
        mm = (sec % 3600) // 60
        ss = sec % 60
        return f"{hh:02d}:{mm:02d}:{ss:02d}"

    return (_fmt(start_s), _fmt(end_s))


def build_topic_signature(
    primary_intent: PrimaryIntent,
    target_metrics: list[str],
    target_cells: list[str],
    raw_question: str = "",
) -> str:
    """生成用于 M3 ArchivedPlans 重激活与跨计划关联的归一化话题签名。"""
    q_low = raw_question.lower()
    metrics_clean = [m.strip() for m in target_metrics if str(m).strip()]
    cells_clean = sorted({c.strip() for c in target_cells if str(c).strip()})

    if primary_intent == PrimaryIntent.FEATURE_AUDIT or any(
        "spf" in m.lower() for m in metrics_clean
    ) or "spf" in q_low:
        base = "feature:SPF"
    elif metrics_clean:
        base = ",".join(metrics_clean[:3])
    else:
        base = primary_intent.value

    if cells_clean:
        return f"{base}@{','.join(cells_clean)}"
    return base


def _collect_known_cells(
    memory: SessionWorkingMemory,
    explicit_known_cells: list[str] | None = None,
) -> list[str]:
    cells: list[str] = []
    seen: set[str] = set()
    candidates: list[str] = list(explicit_known_cells or [])
    candidates.extend(memory.background.entity_profiles.get("cell", {}).keys())
    if memory.active_plan:
        candidates.extend(memory.active_plan.focus.target_cells)
        for art in memory.active_plan.artifact_index:
            candidates.extend(art.cells_covered)
    for ap in memory.archived_plans:
        candidates.extend(ap.focus.target_cells)
        for art in ap.artifact_index:
            candidates.extend(art.cells_covered)
    for c in candidates:
        cs = str(c or "").strip()
        if cs and cs not in seen:
            seen.add(cs)
            cells.append(cs)
    return cells


def _resolve_event_from_known_events(
    known_events: list[EventAnchor],
    question: str,
) -> EventAnchor | None:
    """在内存 FocusFrame.known_events 中零磁盘 I/O 匹配 SFN / 跳变幅值 / 指代词事件锚点。"""
    if not known_events:
        return None
    q = str(question or "")

    sfn_m = _SFN_MENTION_RE.search(q)
    if sfn_m:
        target_sfn = int(sfn_m.group(1))
        for ev in known_events:
            if ev.sfn == target_sfn:
                return ev

    jump_m = _JUMP_MENTION_RE.search(q)
    if jump_m:
        vb, va = float(jump_m.group(1)), float(jump_m.group(2))
        for ev in known_events:
            if (
                ev.value_before is not None
                and ev.value_after is not None
                and abs(float(ev.value_before) - vb) < 1e-3
                and abs(float(ev.value_after) - va) < 1e-3
            ):
                return ev

    if re.search(r"(这次|该|这个|上述|刚才).*(突变|跳变|异常|跌落|事件)", q):
        ordered = sorted(known_events, key=lambda e: float(e.significance_score or 0.0), reverse=True)
        return ordered[0]
    return None


def _score_plan_reference_match(
    plan: InvestigationPlan,
    question: str,
    focus_updates: FocusDelta | None = None,
) -> int:
    """评估用户问句对某归档 InvestigationPlan 的引用匹配得分（>= 2 视为明确命中）。"""
    q_low = str(question or "").lower()
    score = 0

    # 1. 事件锚点精确命中（最高权重）
    plan_events: list[EventAnchor] = []
    if plan.focus.event_anchor is not None:
        plan_events.append(plan.focus.event_anchor)
    plan_events.extend(plan.focus.known_events)

    if focus_updates and focus_updates.resolved_event_anchor is not None:
        rea = focus_updates.resolved_event_anchor
        for pev in plan_events:
            if (rea.event_id and rea.event_id == pev.event_id) or (
                rea.sfn is not None and rea.sfn == pev.sfn
            ):
                score += 6
                break

    sfn_m = _SFN_MENTION_RE.search(q_low)
    if sfn_m:
        sfn_val = int(sfn_m.group(1))
        if any(pev.sfn == sfn_val for pev in plan_events):
            score += 6

    jump_m = _JUMP_MENTION_RE.search(q_low)
    if jump_m:
        vb, va = float(jump_m.group(1)), float(jump_m.group(2))
        for pev in plan_events:
            if (
                pev.value_before is not None
                and pev.value_after is not None
                and abs(float(pev.value_before) - vb) < 1e-3
                and abs(float(pev.value_after) - va) < 1e-3
            ):
                score += 5
                break

    # 2. 话题签名与目标指标/特性别名命中
    plan_tokens: set[str] = set()
    if plan.topic_signature:
        base_topic = plan.topic_signature.split("@")[0].lower()
        for part in re.split(r"[,:]+", base_topic):
            if part and part not in ("feature",):
                plan_tokens.add(part)
    for m in plan.focus.target_metrics:
        plan_tokens.add(m.lower())
    if plan.focus.primary_intent == PrimaryIntent.FEATURE_AUDIT:
        plan_tokens.add("spf")

    for tok in plan_tokens:
        if tok and tok in q_low:
            score += 3
        else:
            aliases = _TOPIC_KEYWORD_ALIASES.get(tok, ())
            if any(al in q_low for al in aliases):
                score += 3

    # 特殊口语简称 'TA' 对齐 taValue
    if "tavalue" in plan_tokens and re.search(r"(?:^|[^a-z])ta(?:[^a-z]|$)", q_low):
        score += 3

    if _BACKREF_CUE_RE.search(q_low) and score > 0:
        score += 2

    return score


def find_matching_archived_plan(
    memory: SessionWorkingMemory,
    interp: InputInterpretationResult,
) -> InvestigationPlan | None:
    """三维检索 M3 ArchivedPlans：
    ① target_plan_id 显式指向；② 事件锚点精确命中（如 SFN 151 / 18->74）；③ 回指词 + topic_signature 命中。
    """
    if not memory.archived_plans:
        return None

    if interp.target_plan_id:
        for p in memory.archived_plans:
            if p.plan_id == interp.target_plan_id:
                return p

    has_backref = bool(_BACKREF_CUE_RE.search(interp.raw_question))
    has_sfn_or_jump = bool(
        _SFN_MENTION_RE.search(interp.raw_question)
        or _JUMP_MENTION_RE.search(interp.raw_question)
        or interp.focus_updates.resolved_event_anchor is not None
    )
    if not (has_backref or has_sfn_or_jump):
        return None

    scored: list[tuple[int, int, InvestigationPlan]] = []
    for idx, p in enumerate(memory.archived_plans):
        sc = _score_plan_reference_match(p, interp.raw_question, interp.focus_updates)
        # 纯事件锚点精确命中要求 >= 5；带回指词的话题命中要求 >= 4
        threshold = 4 if has_backref else 5
        if sc >= threshold:
            scored.append((sc, -idx, p))

    if not scored:
        return None
    scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return scored[0][2]


def _match_archived_plans_for_correlation(
    memory: SessionWorkingMemory,
    interp: InputInterpretationResult,
    *,
    force_fallback_latest: bool = False,
) -> list[str]:
    """匹配需要在跨计划关联分析中挂载到 active_plan.linked_plan_ids 的归档计划 ID 列表。"""
    if not memory.archived_plans:
        return []
    active_id = memory.active_plan.plan_id if memory.active_plan else ""
    archived_by_id = {p.plan_id: p for p in memory.archived_plans if p.plan_id != active_id}
    if not archived_by_id:
        return []

    matched_ids: list[str] = []
    for pid in interp.linked_plan_ids:
        if pid in archived_by_id and pid not in matched_ids:
            matched_ids.append(pid)

    # 检测问句是否提及了与当前 active_plan 正交的某个归档计划话题/指标/事件锚点
    active_metrics_low = {
        m.lower() for m in (memory.active_plan.focus.target_metrics if memory.active_plan else [])
    }
    active_sfns = {
        ev.sfn
        for ev in (
            ([memory.active_plan.focus.event_anchor] if (memory.active_plan and memory.active_plan.focus.event_anchor) else [])
            + (memory.active_plan.focus.known_events if memory.active_plan else [])
        )
        if ev is not None and ev.sfn is not None
    }

    for p in memory.archived_plans:
        if p.plan_id == active_id or p.plan_id in matched_ids:
            continue
        sc = _score_plan_reference_match(p, interp.raw_question, interp.focus_updates)
        if sc < 3:
            continue
        # 若非显式 CROSS_PLAN_CORRELATE，要求命中特征确实区分于当前 active_plan（或带有回指/关联提示词）
        p_metrics_low = {m.lower() for m in p.focus.target_metrics}
        p_sfns = {
            ev.sfn
            for ev in (([p.focus.event_anchor] if p.focus.event_anchor else []) + p.focus.known_events)
            if ev is not None and ev.sfn is not None
        }
        is_distinct_topic = bool(p_metrics_low - active_metrics_low) or bool(p_sfns - active_sfns) or (
            memory.active_plan is not None and p.focus.primary_intent != memory.active_plan.focus.primary_intent
        )
        has_cue = bool(_CORRELATE_CUE_RE.search(interp.raw_question) or _BACKREF_CUE_RE.search(interp.raw_question))
        if force_fallback_latest or (is_distinct_topic and (has_cue or sc >= 5)):
            matched_ids.append(p.plan_id)

    if not matched_ids and force_fallback_latest:
        first_archived = next(iter(archived_by_id.keys()), None)
        if first_archived:
            matched_ids.append(first_archived)

    return matched_ids


def _merge_unique_strs(base: list[str], additions: list[str]) -> list[str]:
    out = list(base)
    seen = set(out)
    for item in additions:
        s = str(item or "").strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _apply_monotonic_stage_and_intent(
    focus: FocusFrame,
    *,
    min_stage: InvestigationStage,
    proposed_stage: InvestigationStage | None,
    candidate_intent: PrimaryIntent | None,
    secondary_intents: list[PrimaryIntent],
    matched_playbook_id: str | None,
    lock_intent_strictly: bool = False,
) -> None:
    """不变量 I2：单调推进 FocusFrame.stage 并拦截深度意图向浅层观测倒退。"""
    cur_rank = STAGE_RANK[focus.stage]
    target_rank = max(
        cur_rank,
        STAGE_RANK[min_stage],
        STAGE_RANK[proposed_stage] if proposed_stage is not None else 0,
    )
    for stg, rnk in STAGE_RANK.items():
        if rnk == target_rank:
            focus.stage = stg
            break

    if secondary_intents:
        existing_sec = list(focus.secondary_intents)
        for si in secondary_intents:
            if si not in existing_sec and si != focus.primary_intent:
                existing_sec.append(si)
        focus.secondary_intents = existing_sec

    if candidate_intent is not None and not lock_intent_strictly:
        # I2 意图棘轮：处于 CAUSAL_DEEP_DIVE / HYPOTHESIS_REFINEMENT 或已锁定深度诊断意图时，禁止倒退回 METRIC_OBSERVE / DATA_AUDIT
        in_deep_stage = STAGE_RANK[focus.stage] >= STAGE_RANK[InvestigationStage.CAUSAL_DEEP_DIVE]
        has_deep_intent = focus.primary_intent in _DEEP_DIAGNOSTIC_INTENTS
        if (in_deep_stage or has_deep_intent) and candidate_intent in _SHALLOW_REGRESSION_INTENTS:
            pass
        elif candidate_intent != PrimaryIntent.SESSION_CONTROL:
            focus.primary_intent = candidate_intent

    if matched_playbook_id:
        focus.matched_playbook_id = matched_playbook_id
    elif not focus.matched_playbook_id or (
        candidate_intent is not None
        and focus.primary_intent == candidate_intent
        and DEFAULT_PLAYBOOK_BY_INTENT.get(focus.primary_intent)
    ):
        focus.matched_playbook_id = DEFAULT_PLAYBOOK_BY_INTENT.get(focus.primary_intent)


def _enforce_scope_non_null_lock(old_focus: FocusFrame, new_focus: FocusFrame) -> None:
    """不变量 I1：确保 SUPPLEMENT_FACTS / DEEPEN_INVESTIGATION / CROSS_PLAN_CORRELATE 绝不抹除非空时空焦点。"""
    if old_focus.wall_time_range is not None and new_focus.wall_time_range is None:
        new_focus.wall_time_range = old_focus.wall_time_range
        new_focus.time_range_source = old_focus.time_range_source
    if old_focus.event_anchor is not None and new_focus.event_anchor is None:
        new_focus.event_anchor = old_focus.event_anchor
    if old_focus.slot_range is not None and new_focus.slot_range is None:
        new_focus.slot_range = old_focus.slot_range
    if old_focus.rb_range is not None and new_focus.rb_range is None:
        new_focus.rb_range = old_focus.rb_range
    if old_focus.target_cells and not new_focus.target_cells:
        new_focus.target_cells = list(old_focus.target_cells)
    if old_focus.target_metrics and not new_focus.target_metrics:
        new_focus.target_metrics = list(old_focus.target_metrics)
    if old_focus.primary_cell and not new_focus.primary_cell:
        new_focus.primary_cell = old_focus.primary_cell
    if old_focus.peer_cell and not new_focus.peer_cell:
        new_focus.peer_cell = old_focus.peer_cell


def _ensure_stage_plan_step(
    plan: InvestigationPlan,
    stage: InvestigationStage,
    title: str,
    turn_id: str | None = None,
) -> PlanStep:
    """为当前阶段确保存在一条待执行或进行中的 PlanStep。"""
    for st in plan.plan_steps:
        if st.stage == stage and st.status in ("PENDING", "IN_PROGRESS"):
            if turn_id and not st.turn_id:
                st.turn_id = turn_id
            return st

    step_idx = len(plan.plan_steps) + 1
    req_ev = list(DEFAULT_REQUIRED_EVIDENCE_BY_INTENT.get(plan.focus.primary_intent, []))
    new_step = PlanStep(
        step_id=f"s{step_idx}_{stage.value.lower()}",
        stage=stage,
        title=title[:120] if title else f"{stage.value} 诊断步骤",
        required_evidence_types=req_ev,
        status="PENDING",
        turn_id=turn_id,
    )
    plan.plan_steps.append(new_step)
    return new_step


def refresh_hypothesis_physics_alignment(
    memory: SessionWorkingMemory,
    turn_id: str | None = None,
    explicit_notes: dict[str, list[str]] | list[str] | None = None,
) -> None:
    """基于 M1 ACTIVE 领域事实（如双频载波路损差、共站拓扑）刷新活跃计划假设账本的物理印证说明。

    当事实通过 superseded_by 纠偏（如 T6: 302 从 2.6GHz 更正为 2.1GHz）时，仅依据当前 ACTIVE
    事实重新生成频段路损印证条目，彻底清除已失效的旧频段断言残留。
    """
    plan = memory.active_plan
    if plan is None or not plan.hypothesis_ledger:
        return

    cell_profiles = memory.background.entity_profiles.get("cell", {})
    primary_c = plan.focus.primary_cell or (plan.focus.target_cells[0] if plan.focus.target_cells else None)
    peer_c = plan.focus.peer_cell or (plan.focus.target_cells[1] if len(plan.focus.target_cells) >= 2 else None)

    auto_rf_notes: list[str] = []
    if primary_c and peer_c and primary_c in cell_profiles and peer_c in cell_profiles:
        p_prof = cell_profiles[primary_c]
        q_prof = cell_profiles[peer_c]
        p_band = p_prof.get("band")
        q_band = q_prof.get("band")
        p_freq = p_prof.get("freq_ghz")
        q_freq = q_prof.get("freq_ghz")
        if p_band and q_band:
            if isinstance(p_freq, (int, float)) and isinstance(q_freq, (int, float)) and p_freq > 0 and q_freq > 0:
                fspl_diff_db = round(20.0 * math.log10(float(p_freq) / float(q_freq)), 1)
                if fspl_diff_db > 0:
                    auto_rf_notes.append(
                        f"{primary_c} 为 {p_band} 频段，较 {peer_c} 的 {q_band} 频段存在约 {fspl_diff_db} dB 自由空间路损劣势，"
                        f"物理上解释了 {primary_c} 在同向拉远衰落中率先跌破首径检测门限的单边突变机制"
                    )
                elif fspl_diff_db < 0:
                    auto_rf_notes.append(
                        f"{primary_c} 为 {p_band} 频段，较 {peer_c} 的 {q_band} 频段理论自由空间路损低约 {abs(fspl_diff_db)} dB，"
                        f"需结合定向波束指向遮挡或天馈增益差异进一步核查"
                    )
                else:
                    auto_rf_notes.append(f"{primary_c} 与 {peer_c} 同为 {p_band} 同频载波，排除跨频段自由空间路损基线差异")
            else:
                auto_rf_notes.append(f"已融合小区载波配置：{primary_c}={p_band}，{peer_c}={q_band}")

    for site_id, s_prof in memory.background.entity_profiles.get("site", {}).items():
        if s_prof.get("co_location"):
            auto_rf_notes.append(f"站点拓扑确认（{site_id}）：{s_prof['co_location']}")

    for hyp in plan.hypothesis_ledger:
        is_target_hyp = (
            hyp.hypothesis_id.startswith("H1")
            or "LINK_BUDGET" in hyp.hypothesis_id.upper()
            or hyp.status in (HypothesisStatus.CONFIRMED, HypothesisStatus.PLAUSIBLE)
        )
        updated_any = False

        if auto_rf_notes and is_target_hyp and hyp.status != HypothesisStatus.FALSIFIED:
            # 保留非自动频段生成的历史手工备注，替换旧频段自动备注以消除纠偏前数值残留
            kept_manual = [
                n
                for n in hyp.physics_alignment_notes
                if "自由空间路损" not in n and "已融合小区载波配置" not in n and "站点拓扑确认" not in n
            ]
            hyp.physics_alignment_notes = _merge_unique_strs(kept_manual, auto_rf_notes)
            # 核销频段/共站相关 pending_checks
            hyp.pending_checks = [
                chk
                for chk in hyp.pending_checks
                if not any(kw in chk.lower() for kw in ("band", "频段", "载波", "路损", "共站"))
            ]
            if hyp.status == HypothesisStatus.CONFIRMED and hyp.confidence_score < 0.96 and len(auto_rf_notes) >= 1:
                hyp.confidence_score = round(min(0.98, max(hyp.confidence_score, 0.95)), 4)
            updated_any = True

        if explicit_notes:
            extra_for_hyp: list[str] = []
            if isinstance(explicit_notes, dict):
                extra_for_hyp = list(explicit_notes.get(hyp.hypothesis_id, []))
            elif isinstance(explicit_notes, list) and is_target_hyp and hyp.status != HypothesisStatus.FALSIFIED:
                extra_for_hyp = list(explicit_notes)
            if extra_for_hyp:
                hyp.physics_alignment_notes = _merge_unique_strs(hyp.physics_alignment_notes, extra_for_hyp)
                updated_any = True

        if updated_any and turn_id:
            hyp.last_updated_turn_id = turn_id


_CROSS_PLAN_CUE_MEMORY_RE = re.compile(
    r"(关联|联合.{0,10}(?:刚才|之前|前面)|结合(?:刚才|之前|前面).{0,16}(?:一起|当前|现在)|"
    r"(?:跟|与|和)(?:刚才|之前|前面).{0,16}(?:关联|结合|一起|联系|有关|关系)|"
    r"两个(?:问题|主线|现象).{0,8}(?:关联|关系|联系))",
    re.IGNORECASE,
)
_BACKREF_TIME_OR_EVENT_RE = re.compile(
    r"(?:SFN|frm|帧号?)\s*[=:：#]?\s*\d+|这个时间|该时间|这段时间|这次突变|这个突变|刚才|上述",
    re.IGNORECASE,
)


def _intent_domain_family(intent: PrimaryIntent | None) -> str:
    if intent is None:
        return "NONE"
    if intent == PrimaryIntent.FEATURE_AUDIT:
        return "FEATURE_AUDIT"
    if intent == PrimaryIntent.DATA_AUDIT:
        return "DATA_AUDIT"
    if intent in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.METRIC_COUPLING):
        return "METRIC_DIAG"
    if intent in (PrimaryIntent.AB_COMPARISON, PrimaryIntent.MULTI_BENCHMARK):
        return "MULTI_DS"
    return intent.value


def is_orthogonal_topic_switch(
    active_plan: InvestigationPlan | None,
    new_intent: PrimaryIntent | None,
    raw_question: str,
    *,
    explicit_metrics: list[str] | tuple[str, ...] = (),
    linked_plan_ids: list[str] | tuple[str, ...] = (),
) -> bool:
    """判定本轮是否正交切换至全新诊断域（如 TA 异常/因果深挖 → SPF 特性生效审计），防止旧局部时间窗泄漏污染新话题。"""
    if active_plan is None or new_intent is None:
        return False
    if linked_plan_ids or _CROSS_PLAN_CUE_MEMORY_RE.search(raw_question or ""):
        return False
    if new_intent in (
        PrimaryIntent.SESSION_CONTROL,
        PrimaryIntent.MICRO_DRILLDOWN,
        PrimaryIntent.EXPLORATORY_OR_OOS,
    ):
        return False

    old_fam = _intent_domain_family(active_plan.focus.primary_intent)
    new_fam = _intent_domain_family(new_intent)
    if old_fam != new_fam:
        return True

    if (
        new_fam == "METRIC_DIAG"
        and new_intent in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.ANOMALY_DIAGNOSE)
        and explicit_metrics
        and active_plan.focus.target_metrics
        and set(explicit_metrics).isdisjoint(set(active_plan.focus.target_metrics))
        and not _BACKREF_TIME_OR_EVENT_RE.search(raw_question or "")
    ):
        return True
    return False


def should_converge_to_narrow_scope(
    active_plan: InvestigationPlan | None,
    plan_action: PlanAction,
    new_intent: PrimaryIntent | None,
    *,
    has_explicit_time_or_slot: bool,
) -> bool:
    """当上一轮处于全局 OBSERVE 态、本轮首次引入局部时间/时隙窗做变点定位或观测时，规范收敛为 NARROW_SCOPE / LOCALIZE（防跳过 LOCALIZE）。"""
    if active_plan is None or not has_explicit_time_or_slot:
        return False
    if plan_action != PlanAction.DEEPEN_INVESTIGATION:
        return False
    if active_plan.focus.stage != InvestigationStage.OBSERVE:
        return False
    if active_plan.focus.wall_time_range is not None or active_plan.focus.slot_range is not None:
        return False
    return new_intent in (
        PrimaryIntent.ANOMALY_DIAGNOSE,
        PrimaryIntent.METRIC_OBSERVE,
        PrimaryIntent.MICRO_DRILLDOWN,
    )


_EXPLICIT_SWITCH_BACK_RE = re.compile(
    r"(回到(?:刚才|之前|前面|原来|早先|上一)|切回(?:刚才|之前|前面|原来)|返回(?:刚才|之前|前面|原来)|继续看(?:刚才|之前|前面)|再回到)",
    re.IGNORECASE,
)


def should_force_archived_plan_reactivation(
    memory: SessionWorkingMemory,
    plan_action: PlanAction,
    raw_question: str,
    *,
    matched_archived: InvestigationPlan | None,
) -> bool:
    """判定本轮是否应强制重激活归档计划（如 MT02 T6 '回到刚才SFN 151的TA突变，如果101改成3.5G小区呢'），
    防止 LLM 将显式回切误判为 CROSS_PLAN_CORRELATE / DEEPEN_INVESTIGATION 导致沿用当前计划空时间窗。
    """
    if matched_archived is None or memory.active_plan is None:
        return False
    if matched_archived.plan_id == memory.active_plan.plan_id:
        return False
    if plan_action == PlanAction.INIT_OR_SWITCH_PLAN:
        return False

    q = (raw_question or "").strip()
    has_correlate_cue = bool(_CROSS_PLAN_CUE_MEMORY_RE.search(q))
    has_switch_back_cue = bool(_EXPLICIT_SWITCH_BACK_RE.search(q))

    # 1) 显式回切/返回指令（回到刚才 / 切回 / 返回刚才）且无跨计划关联词 -> 必须重激活归档计划
    if has_switch_back_cue and not has_correlate_cue:
        return True

    # 2) LLM 判成 CROSS_PLAN_CORRELATE，但问句既无跨计划关联词，也未提及当前活跃计划主题，仅命中归档计划 -> 纠偏为归档重激活
    if plan_action == PlanAction.CROSS_PLAN_CORRELATE and not has_correlate_cue:
        if _score_plan_reference_match(memory.active_plan, q, None) == 0:
            return True

    return False


def apply_interpretation_to_memory(
    memory: SessionWorkingMemory,
    interp: InputInterpretationResult,
    turn_id: str | None = None,
    *,
    known_cells: list[str] | None = None,
    mount_config_hash: str | None = None,
    matched_playbook_id: str | None = None,
) -> SessionWorkingMemory:
    """Node 1 核心纯 Python 确定性归约器：将结构化 InputInterpretationResult 归约入四层工作记忆。

    严格执行防退化不变量 I1 ~ I4，支持 M1 链式纠偏、M2 单调焦点演进、M3 归档与三维重激活，
    以及跨计划关联（`CROSS_PLAN_CORRELATE` / `linked_plan_ids`）。
    """
    now = _utc_now_iso()

    # 0. 不变量 I4：挂载配置漂移脏标记隔离
    if mount_config_hash:
        memory.mark_mount_drift(mount_config_hash)

    eff_known_cells = _collect_known_cells(memory, known_cells)
    if interp.focus_updates.target_cells:
        eff_known_cells = _merge_unique_strs(eff_known_cells, interp.focus_updates.target_cells)

    # 1. Layer M1：执行会话控制动作、实体键控事实 Upsert（含 superseded_by 纠错链）与指标备忘 Upsert
    for act in interp.control_actions:
        action_type = str(act.get("action") or "")
        if action_type == "exclude_value" and act.get("field") is not None and "value" in act:
            fld = str(act["field"])
            val = act["value"]
            cur_vals = list(memory.background.scope_constraints.exclude_values.get(fld, []))
            if val not in cur_vals:
                cur_vals.append(val)
            memory.background.scope_constraints.exclude_values[fld] = cur_vals
        elif action_type == "retract_fact" and act.get("fact_id"):
            memory.background.retract_fact(str(act["fact_id"]))

    upserted_any_fact = False
    for raw_fact in interp.facts_to_upsert:
        norm_fact = normalize_incoming_fact(raw_fact, eff_known_cells, turn_id=turn_id)
        memory.background.upsert_fact(norm_fact)
        upserted_any_fact = True
        if norm_fact.entity_type == "cell" and norm_fact.entity_id not in eff_known_cells:
            eff_known_cells.append(norm_fact.entity_id)

    for mnote in interp.metric_notes_to_upsert:
        if turn_id and not mnote.source_turn_id:
            mnote = mnote.model_copy(update={"source_turn_id": turn_id})
        memory.background.upsert_metric_note(mnote)

    # 纯控制指令若不涉及调查计划变更且尚无活跃计划，直接返回更新后的 M1
    if interp.utterance_kind == "CONTROL_ONLY" and memory.active_plan is None and not interp.candidate_intent:
        memory.updated_at = now
        return memory

    # 2. 确定性状态机护栏（I3 声明事实保护 + LIVE-01 正交话题强制切换 + LIVE-06 OBSERVE->LOCALIZE 收敛）
    eff_action = interp.plan_action
    fu = interp.focus_updates

    # LIVE-01 纵深兜底：正交诊断域切换（如 TA -> FEATURE_AUDIT）绝不允许误走 DEEPEN_INVESTIGATION 泄漏旧局部时间窗
    if (
        eff_action not in (
            PlanAction.INIT_OR_SWITCH_PLAN,
            PlanAction.CROSS_PLAN_CORRELATE,
            PlanAction.SUPPLEMENT_FACTS,
        )
        and is_orthogonal_topic_switch(
            memory.active_plan,
            interp.candidate_intent,
            interp.raw_question,
            explicit_metrics=list(fu.target_metrics_replace or fu.target_metrics_add),
            linked_plan_ids=interp.linked_plan_ids,
        )
    ):
        eff_action = PlanAction.INIT_OR_SWITCH_PLAN
        if fu.time_range_source != "explicit":
            fu = fu.model_copy(update={"wall_time_range": None, "time_range_source": "none", "resolved_event_anchor": None})

    # LIVE-06 纵深兜底：全局 OBSERVE 首次引入局部时间/时隙窗时收敛为 NARROW_SCOPE / LOCALIZE
    if should_converge_to_narrow_scope(
        memory.active_plan,
        eff_action,
        interp.candidate_intent,
        has_explicit_time_or_slot=bool(
            (fu.wall_time_range is not None and fu.time_range_source == "explicit")
            or fu.slot_range is not None
        ),
    ):
        eff_action = PlanAction.NARROW_SCOPE
        fu = fu.model_copy(update={"proposed_stage": InvestigationStage.LOCALIZE})

    # LIVE-07 纵深兜底：显式回切/重激活归档计划严禁误走 CROSS_PLAN_CORRELATE / DEEPEN_INVESTIGATION 沿用旧活跃计划空窗口
    matching_archived_on_switch: InvestigationPlan | None = None
    forced_archived_reactivation = False
    if eff_action != PlanAction.INIT_OR_SWITCH_PLAN and memory.archived_plans:
        cand_archived = find_matching_archived_plan(memory, interp)
        if should_force_archived_plan_reactivation(
            memory,
            eff_action,
            interp.raw_question,
            matched_archived=cand_archived,
        ):
            eff_action = PlanAction.INIT_OR_SWITCH_PLAN
            matching_archived_on_switch = cand_archived
            forced_archived_reactivation = True

    if eff_action == PlanAction.INIT_OR_SWITCH_PLAN:
        if matching_archived_on_switch is None:
            matching_archived_on_switch = find_matching_archived_plan(memory, interp)
        if (
            matching_archived_on_switch is None
            and memory.active_plan is not None
            and interp.utterance_kind == "DECLARATIVE_FACT"
            and upserted_any_fact
            and not _INTERROGATIVE_CUE_RE.search(interp.raw_question)
        ):
            eff_action = PlanAction.SUPPLEMENT_FACTS

    # 3. Layer M2 & M3 状态机转移
    if eff_action == PlanAction.INIT_OR_SWITCH_PLAN:
        if matching_archived_on_switch is not None:
            # M3 -> M2 自动重激活（如 T6 唤醒 SFN 151 TA 突变计划）
            memory.archived_plans = [
                p for p in memory.archived_plans if p.plan_id != matching_archived_on_switch.plan_id
            ]
            if memory.active_plan is not None and memory.active_plan.plan_id != matching_archived_on_switch.plan_id:
                paused = memory.active_plan
                paused.status = "PAUSED"
                paused.updated_at = now
                memory.archived_plans.insert(0, paused)

            reactivated = matching_archived_on_switch
            reactivated.status = "ACTIVE"
            reactivated.updated_at = now
            reactivated.updated_at_turn_id = turn_id or reactivated.updated_at_turn_id
            if turn_id and turn_id not in reactivated.turn_ids:
                reactivated.turn_ids.append(turn_id)
            if interp.updated_problem_statement:
                reactivated.problem_statement = interp.updated_problem_statement

            old_snap = reactivated.focus.model_copy(deep=True)
            min_stg = (
                InvestigationStage.HYPOTHESIS_REFINEMENT
                if (
                    upserted_any_fact
                    and STAGE_RANK[reactivated.focus.stage] >= STAGE_RANK[InvestigationStage.CAUSAL_DEEP_DIVE]
                )
                else reactivated.focus.stage
            )
            _apply_monotonic_stage_and_intent(
                reactivated.focus,
                min_stage=min_stg,
                proposed_stage=fu.proposed_stage,
                candidate_intent=interp.candidate_intent,
                secondary_intents=interp.secondary_intents,
                matched_playbook_id=matched_playbook_id,
            )
            if fu.target_metrics_add:
                reactivated.focus.co_focus_metrics = _merge_unique_strs(
                    reactivated.focus.co_focus_metrics,
                    [m for m in fu.target_metrics_add if m not in reactivated.focus.target_metrics],
                )
            _enforce_scope_non_null_lock(old_snap, reactivated.focus)
            # 强不变量：已锁定事件锚点绝不允许出现 sfn!=None 但 wall_time_range==None 的矛盾态
            if (
                reactivated.focus.wall_time_range is None
                and reactivated.focus.event_anchor is not None
            ):
                exp_wtr = reactivated.focus.event_anchor.expanded_wall_time_range
                if exp_wtr is None and reactivated.focus.event_anchor.wall_time:
                    exp_wtr = expand_event_wall_time_window(reactivated.focus.event_anchor.wall_time)
                if exp_wtr is not None:
                    reactivated.focus.wall_time_range = exp_wtr
                    reactivated.focus.time_range_source = "event_anchor"
            memory.active_plan = reactivated
            _ensure_stage_plan_step(
                reactivated,
                reactivated.focus.stage,
                interp.updated_problem_statement or interp.raw_question,
                turn_id=turn_id,
            )
        else:
            # 开启首个计划或正交新话题（原 ActivePlan 无损冻结移入 ArchivedPlans，新计划使用干净全局窗口）
            if memory.active_plan is not None:
                paused = memory.active_plan
                paused.status = "PAUSED"
                paused.updated_at = now
                memory.archived_plans.insert(0, paused)

            init_intent = interp.candidate_intent or PrimaryIntent.METRIC_OBSERVE
            init_stage = fu.proposed_stage or InvestigationStage.OBSERVE
            init_metrics = list(fu.target_metrics_replace or fu.target_metrics_add)
            init_cells = [align_cell_key(c, eff_known_cells) for c in (fu.target_cells or [])]
            init_wtr = fu.wall_time_range
            init_trs = fu.time_range_source if init_wtr is not None else "none"
            if init_wtr is not None and init_trs == "none":
                init_trs = "explicit"

            new_focus = FocusFrame(
                stage=init_stage,
                primary_intent=init_intent,
                secondary_intents=list(interp.secondary_intents),
                primary_grain=fu.start_grain or DrillLevel.CELL,
                matched_playbook_id=matched_playbook_id or DEFAULT_PLAYBOOK_BY_INTENT.get(init_intent),
                target_metrics=init_metrics,
                target_cells=init_cells,
                primary_cell=align_cell_key(fu.primary_cell, eff_known_cells) if fu.primary_cell else None,
                peer_cell=align_cell_key(fu.peer_cell, eff_known_cells) if fu.peer_cell else None,
                wall_time_range=init_wtr,
                time_range_source=init_trs,
                slot_range=fu.slot_range,
                rb_range=fu.rb_range,
                event_anchor=fu.resolved_event_anchor,
                known_events=[fu.resolved_event_anchor] if fu.resolved_event_anchor else [],
            )
            new_plan = InvestigationPlan(
                session_id=memory.session_id,
                topic_signature=build_topic_signature(
                    init_intent, init_metrics, init_cells, interp.raw_question
                ),
                problem_statement=interp.updated_problem_statement or interp.raw_question,
                root_question=interp.raw_question,
                status="ACTIVE",
                focus=new_focus,
                turn_ids=[turn_id] if turn_id else [],
                created_at_turn_id=turn_id,
                updated_at_turn_id=turn_id,
                created_at=now,
                updated_at=now,
            )
            _ensure_stage_plan_step(new_plan, new_focus.stage, new_plan.problem_statement, turn_id=turn_id)
            memory.active_plan = new_plan

    elif eff_action == PlanAction.NARROW_SCOPE:
        if memory.active_plan is None:
            memory.active_plan = _create_fallback_plan(memory.session_id, interp, turn_id, now)
        plan = memory.active_plan
        focus = plan.focus

        if fu.target_metrics_replace is not None and len(fu.target_metrics_replace) > 0:
            focus.target_metrics = list(fu.target_metrics_replace)
        elif fu.target_metrics_add:
            focus.target_metrics = _merge_unique_strs(focus.target_metrics, fu.target_metrics_add)

        if fu.target_cells is not None and len(fu.target_cells) > 0:
            focus.target_cells = [align_cell_key(c, eff_known_cells) for c in fu.target_cells]
        if fu.primary_cell is not None:
            focus.primary_cell = align_cell_key(fu.primary_cell, eff_known_cells)
        if fu.peer_cell is not None:
            focus.peer_cell = align_cell_key(fu.peer_cell, eff_known_cells)
        if fu.wall_time_range is not None:
            focus.wall_time_range = fu.wall_time_range
            focus.time_range_source = fu.time_range_source if fu.time_range_source != "none" else "explicit"
        if fu.slot_range is not None:
            focus.slot_range = fu.slot_range
            if fu.time_range_source == "brush":
                focus.time_range_source = "brush"
        if fu.rb_range is not None:
            focus.rb_range = fu.rb_range
        if fu.start_grain is not None:
            focus.primary_grain = fu.start_grain
        if fu.resolved_event_anchor is not None:
            focus.event_anchor = fu.resolved_event_anchor
            _upsert_known_event(focus, fu.resolved_event_anchor)

        _apply_monotonic_stage_and_intent(
            focus,
            min_stage=InvestigationStage.LOCALIZE,
            proposed_stage=fu.proposed_stage,
            candidate_intent=interp.candidate_intent,
            secondary_intents=interp.secondary_intents,
            matched_playbook_id=matched_playbook_id,
        )
        _touch_plan_metadata(plan, interp, turn_id, now)
        _ensure_stage_plan_step(plan, focus.stage, interp.updated_problem_statement or interp.raw_question, turn_id=turn_id)

    elif eff_action == PlanAction.DEEPEN_INVESTIGATION:
        if memory.active_plan is None:
            memory.active_plan = _create_fallback_plan(memory.session_id, interp, turn_id, now)
        plan = memory.active_plan
        focus = plan.focus
        old_snap = focus.model_copy(deep=True)

        # 解析并锁定事件锚点（优先使用 FocusDelta.resolved_event_anchor，否则零 I/O 检索 known_events）
        anchor = fu.resolved_event_anchor or _resolve_event_from_known_events(
            focus.known_events, interp.raw_question
        )
        if anchor is not None:
            if anchor.expanded_wall_time_range is None and anchor.wall_time:
                exp_wtr = expand_event_wall_time_window(anchor.wall_time)
                if exp_wtr is not None:
                    anchor = anchor.model_copy(update={"expanded_wall_time_range": exp_wtr})
            focus.event_anchor = anchor
            _upsert_known_event(focus, anchor)
            if anchor.cell_key and not focus.primary_cell:
                focus.primary_cell = align_cell_key(anchor.cell_key, eff_known_cells)
            if anchor.peer_cell and not focus.peer_cell:
                focus.peer_cell = align_cell_key(anchor.peer_cell, eff_known_cells)
            anchor_cells = [c for c in (focus.primary_cell, focus.peer_cell) if c]
            if anchor_cells:
                focus.target_cells = _merge_unique_strs(focus.target_cells, anchor_cells)
            if fu.wall_time_range is None and anchor.expanded_wall_time_range is not None:
                focus.wall_time_range = anchor.expanded_wall_time_range
                focus.time_range_source = "event_anchor"

        if fu.wall_time_range is not None:
            focus.wall_time_range = fu.wall_time_range
            focus.time_range_source = fu.time_range_source if fu.time_range_source != "none" else "explicit"
        if fu.slot_range is not None:
            focus.slot_range = fu.slot_range
        if fu.rb_range is not None:
            focus.rb_range = fu.rb_range
        if fu.target_cells:
            focus.target_cells = _merge_unique_strs(
                focus.target_cells, [align_cell_key(c, eff_known_cells) for c in fu.target_cells]
            )
        if fu.primary_cell:
            focus.primary_cell = align_cell_key(fu.primary_cell, eff_known_cells)
        if fu.peer_cell:
            focus.peer_cell = align_cell_key(fu.peer_cell, eff_known_cells)
        if fu.start_grain is not None:
            focus.primary_grain = fu.start_grain

        if fu.target_metrics_add:
            if not focus.target_metrics:
                focus.target_metrics = list(fu.target_metrics_add)
            else:
                extra_co = [m for m in fu.target_metrics_add if m not in focus.target_metrics]
                focus.co_focus_metrics = _merge_unique_strs(focus.co_focus_metrics, extra_co)
        if interp.delta_verification_metrics:
            focus.co_focus_metrics = _merge_unique_strs(
                focus.co_focus_metrics,
                [m for m in interp.delta_verification_metrics if m not in focus.target_metrics],
            )

        _apply_monotonic_stage_and_intent(
            focus,
            min_stage=InvestigationStage.CAUSAL_DEEP_DIVE,
            proposed_stage=fu.proposed_stage,
            candidate_intent=interp.candidate_intent,
            secondary_intents=interp.secondary_intents,
            matched_playbook_id=matched_playbook_id,
        )
        _enforce_scope_non_null_lock(old_snap, focus)
        _touch_plan_metadata(plan, interp, turn_id, now)
        _ensure_stage_plan_step(plan, focus.stage, interp.updated_problem_statement or interp.raw_question, turn_id=turn_id)

    elif eff_action == PlanAction.SUPPLEMENT_FACTS:
        if memory.active_plan is not None:
            plan = memory.active_plan
            focus = plan.focus
            old_snap = focus.model_copy(deep=True)

            # 将补充核验指标记入伴随焦点列（支撑 Tier-1 REUSE_PLUS_DELTA），绝不替换主 target_metrics
            extra_metrics = list(fu.target_metrics_add) + list(interp.delta_verification_metrics)
            if extra_metrics:
                focus.co_focus_metrics = _merge_unique_strs(
                    focus.co_focus_metrics,
                    [m for m in extra_metrics if m not in focus.target_metrics],
                )

            # 若已知事实带来了对齐后的双小区而 target_cells 尚未收录，仅作增量补齐不清空
            fact_cells = [
                f.entity_id for f in memory.background.active_facts() if f.entity_type == "cell" and f.entity_id
            ]
            if fact_cells and focus.target_cells:
                focus.target_cells = _merge_unique_strs(focus.target_cells, fact_cells)

            min_stg = (
                InvestigationStage.HYPOTHESIS_REFINEMENT
                if STAGE_RANK[focus.stage] >= STAGE_RANK[InvestigationStage.CAUSAL_DEEP_DIVE]
                else focus.stage
            )
            _apply_monotonic_stage_and_intent(
                focus,
                min_stage=min_stg,
                proposed_stage=fu.proposed_stage,
                candidate_intent=interp.candidate_intent,
                secondary_intents=interp.secondary_intents,
                matched_playbook_id=matched_playbook_id,
                lock_intent_strictly=(focus.primary_intent != PrimaryIntent.SESSION_CONTROL),
            )
            _enforce_scope_non_null_lock(old_snap, focus)
            _touch_plan_metadata(plan, interp, turn_id, now)
            _ensure_stage_plan_step(
                plan,
                focus.stage,
                interp.updated_problem_statement or f"融合新增背景事实复核假设账本 ({interp.raw_question[:48]})",
                turn_id=turn_id,
            )

    elif eff_action == PlanAction.RESET_SCOPE:
        # 显式全局重置：100% 保留 M1 背景事实，仅按 explicit_reset_dims 解除局部时空窗口并重置 stage=OBSERVE
        if memory.active_plan is None:
            memory.active_plan = _create_fallback_plan(memory.session_id, interp, turn_id, now)
        plan = memory.active_plan
        focus = plan.focus
        dims = set(interp.explicit_reset_dims or ["wall_time_range", "slot_range", "rb_range", "event_anchor"])
        reset_all = "all" in dims

        if reset_all or "wall_time_range" in dims:
            focus.wall_time_range = None
            focus.time_range_source = "none"
        if reset_all or "slot_range" in dims:
            focus.slot_range = None
        if reset_all or "rb_range" in dims:
            focus.rb_range = None
        if reset_all or "event_anchor" in dims:
            focus.event_anchor = None
        if reset_all or "target_cells" in dims:
            focus.target_cells = []
            focus.primary_cell = None
            focus.peer_cell = None

        focus.stage = InvestigationStage.OBSERVE
        if fu.target_metrics_replace is not None and len(fu.target_metrics_replace) > 0:
            focus.target_metrics = list(fu.target_metrics_replace)
        elif fu.target_metrics_add:
            focus.target_metrics = list(fu.target_metrics_add)
        if interp.candidate_intent and interp.candidate_intent != PrimaryIntent.SESSION_CONTROL:
            focus.primary_intent = interp.candidate_intent
            focus.matched_playbook_id = matched_playbook_id or DEFAULT_PLAYBOOK_BY_INTENT.get(focus.primary_intent)
        if fu.start_grain is not None:
            focus.primary_grain = fu.start_grain

        _touch_plan_metadata(plan, interp, turn_id, now)
        _ensure_stage_plan_step(plan, focus.stage, interp.updated_problem_statement or interp.raw_question, turn_id=turn_id)

    elif eff_action == PlanAction.CROSS_PLAN_CORRELATE:
        # 跨计划关联：保留当前 active_plan 焦点与 M1 背景，将匹配的归档计划链接入 active_plan.linked_plan_ids
        if memory.active_plan is None:
            if memory.archived_plans:
                reactivated = memory.archived_plans.pop(0)
                reactivated.status = "ACTIVE"
                memory.active_plan = reactivated
            else:
                memory.active_plan = _create_fallback_plan(memory.session_id, interp, turn_id, now)

        plan = memory.active_plan
        focus = plan.focus
        old_snap = focus.model_copy(deep=True)

        if fu.target_metrics_add:
            focus.co_focus_metrics = _merge_unique_strs(
                focus.co_focus_metrics,
                [m for m in fu.target_metrics_add if m not in focus.target_metrics],
            )
        if interp.delta_verification_metrics:
            focus.co_focus_metrics = _merge_unique_strs(
                focus.co_focus_metrics,
                [m for m in interp.delta_verification_metrics if m not in focus.target_metrics],
            )

        _apply_monotonic_stage_and_intent(
            focus,
            min_stage=InvestigationStage.CAUSAL_DEEP_DIVE,
            proposed_stage=fu.proposed_stage,
            candidate_intent=interp.candidate_intent,
            secondary_intents=interp.secondary_intents,
            matched_playbook_id=matched_playbook_id,
        )
        _enforce_scope_non_null_lock(old_snap, focus)

        matched_archived_ids = _match_archived_plans_for_correlation(
            memory,
            interp,
            force_fallback_latest=True,
        )
        plan.linked_plan_ids = _merge_unique_strs(plan.linked_plan_ids, matched_archived_ids)
        _touch_plan_metadata(plan, interp, turn_id, now)
        _ensure_stage_plan_step(
            plan,
            focus.stage,
            interp.updated_problem_statement or f"跨计划关联归因 ({interp.raw_question[:48]})",
            turn_id=turn_id,
        )

    # 4. 非切换动作下的隐式跨计划引用自动挂载（Locked Enhancement #1）：
    # 当 interp.linked_plan_ids 非空，或在当前计划内同时引用了归档计划话题/指标/事件时，无损链接该归档计划
    if memory.active_plan is not None and memory.archived_plans:
        if eff_action != PlanAction.CROSS_PLAN_CORRELATE:
            if eff_action == PlanAction.INIT_OR_SWITCH_PLAN:
                # 显式切换轮仅合并调用方显式传入的 linked_plan_ids（排除自身；纠偏强制重激活时不继承误判的关联指针）
                if not forced_archived_reactivation:
                    valid_archived = {p.plan_id for p in memory.archived_plans}
                    explicit_links = [
                        pid
                        for pid in interp.linked_plan_ids
                        if pid in valid_archived and pid != memory.active_plan.plan_id
                    ]
                    if explicit_links:
                        memory.active_plan.linked_plan_ids = _merge_unique_strs(
                            memory.active_plan.linked_plan_ids, explicit_links
                        )
            else:
                implicit_links = _match_archived_plans_for_correlation(
                    memory,
                    interp,
                    force_fallback_latest=False,
                )
                if implicit_links:
                    memory.active_plan.linked_plan_ids = _merge_unique_strs(
                        memory.active_plan.linked_plan_ids, implicit_links
                    )

    # 5. 若本轮新增或更正了背景事实（或重激活了含假设账本的计划），立即同步假设账本物理印证说明
    if upserted_any_fact or eff_action in (PlanAction.SUPPLEMENT_FACTS, PlanAction.INIT_OR_SWITCH_PLAN):
        refresh_hypothesis_physics_alignment(memory, turn_id=turn_id)

    memory.updated_at = now
    return memory


def _create_fallback_plan(
    session_id: str,
    interp: InputInterpretationResult,
    turn_id: str | None,
    now: str,
) -> InvestigationPlan:
    fu = interp.focus_updates
    intent = interp.candidate_intent or PrimaryIntent.METRIC_OBSERVE
    metrics = list(fu.target_metrics_replace or fu.target_metrics_add)
    cells = list(fu.target_cells or [])
    focus = FocusFrame(
        stage=fu.proposed_stage or InvestigationStage.OBSERVE,
        primary_intent=intent,
        secondary_intents=list(interp.secondary_intents),
        primary_grain=fu.start_grain or DrillLevel.CELL,
        matched_playbook_id=DEFAULT_PLAYBOOK_BY_INTENT.get(intent),
        target_metrics=metrics,
        target_cells=cells,
        primary_cell=fu.primary_cell,
        peer_cell=fu.peer_cell,
        wall_time_range=fu.wall_time_range,
        time_range_source=fu.time_range_source if fu.wall_time_range else "none",
        slot_range=fu.slot_range,
        rb_range=fu.rb_range,
        event_anchor=fu.resolved_event_anchor,
    )
    return InvestigationPlan(
        session_id=session_id,
        topic_signature=build_topic_signature(intent, metrics, cells, interp.raw_question),
        problem_statement=interp.updated_problem_statement or interp.raw_question,
        root_question=interp.raw_question,
        status="ACTIVE",
        focus=focus,
        turn_ids=[turn_id] if turn_id else [],
        created_at_turn_id=turn_id,
        updated_at_turn_id=turn_id,
        created_at=now,
        updated_at=now,
    )


def _touch_plan_metadata(
    plan: InvestigationPlan,
    interp: InputInterpretationResult,
    turn_id: str | None,
    now: str,
) -> None:
    if interp.updated_problem_statement:
        plan.problem_statement = interp.updated_problem_statement
    if not plan.topic_signature or plan.topic_signature == plan.focus.primary_intent.value:
        plan.topic_signature = build_topic_signature(
            plan.focus.primary_intent,
            plan.focus.target_metrics,
            plan.focus.target_cells,
            plan.root_question,
        )
    elif plan.focus.target_cells and "@" not in plan.topic_signature:
        plan.topic_signature = build_topic_signature(
            plan.focus.primary_intent,
            plan.focus.target_metrics,
            plan.focus.target_cells,
            plan.root_question,
        )
    if turn_id and turn_id not in plan.turn_ids:
        plan.turn_ids.append(turn_id)
    if turn_id:
        plan.updated_at_turn_id = turn_id
    plan.updated_at = now


def _upsert_known_event(focus: FocusFrame, anchor: EventAnchor) -> None:
    for idx, ev in enumerate(focus.known_events):
        same_id = bool(anchor.event_id and ev.event_id == anchor.event_id)
        same_sig = (
            anchor.sfn is not None
            and ev.sfn == anchor.sfn
            and anchor.cell_key == ev.cell_key
            and anchor.metric == ev.metric
        )
        if same_id or same_sig:
            focus.known_events[idx] = anchor
            return
    focus.known_events.insert(0, anchor)


def get_linked_plans(memory: SessionWorkingMemory) -> list[InvestigationPlan]:
    """返回当前 active_plan.linked_plan_ids 指向的全部 M3 归档计划对象（保持关联顺序且去重）。"""
    if memory.active_plan is None or not memory.active_plan.linked_plan_ids:
        return []
    archived_map = {p.plan_id: p for p in memory.archived_plans}
    out: list[InvestigationPlan] = []
    seen: set[str] = set()
    for pid in memory.active_plan.linked_plan_ids:
        if pid not in seen and pid in archived_map:
            seen.add(pid)
            out.append(archived_map[pid])
    return out


def collect_reusable_artifacts(
    memory: SessionWorkingMemory,
    include_linked: bool = True,
    *,
    scope_hash: str | None = None,
    mount_config_hash: str | None = None,
    evidence_types: set[EvidenceType] | None = None,
) -> list[ArtifactIndexEntry]:
    """收集当前活跃计划（及可选关联归档计划）中全部未过期（reusable=True 且挂载一致）的产物索引项。"""
    eff_mount = mount_config_hash if mount_config_hash is not None else (memory.mount_config_hash or None)
    candidate_plans: list[InvestigationPlan] = []
    if memory.active_plan is not None:
        candidate_plans.append(memory.active_plan)
    if include_linked:
        candidate_plans.extend(get_linked_plans(memory))

    collected: list[ArtifactIndexEntry] = []
    seen_aids: set[str] = set()
    for idx, plan in enumerate(candidate_plans):
        is_linked_plan = idx > 0
        for entry in plan.artifact_index:
            if not entry.reusable or entry.artifact_id in seen_aids:
                continue
            if eff_mount and entry.mount_config_hash and entry.mount_config_hash != eff_mount:
                continue
            # 对主活跃计划严格按传入 scope_hash 过滤；关联计划本身可能处于不同时间窗，仅在主计划过滤或未指定时放行
            if scope_hash is not None and not is_linked_plan and entry.scope_hash != scope_hash:
                continue
            if evidence_types is not None and entry.evidence_type not in evidence_types:
                continue
            seen_aids.add(entry.artifact_id)
            collected.append(entry)
    return collected


def compute_uncovered_verification_metrics(
    memory: SessionWorkingMemory,
    requested_metrics: list[str],
    *,
    scope_hash: str | None = None,
    mount_config_hash: str | None = None,
) -> list[str]:
    """Tier-1 (`REUSE_PLUS_DELTA`) 辅助计算：对比 active_plan.artifact_index 已覆盖指标，返回尚未覆盖的目标指标列表。"""
    if not requested_metrics:
        return []
    if memory.active_plan is None:
        return list(dict.fromkeys(m.strip() for m in requested_metrics if m.strip()))

    eff_mount = mount_config_hash if mount_config_hash is not None else (memory.mount_config_hash or None)
    covered_lower = {
        m.lower()
        for m in memory.active_plan.covered_metrics_in_scope(
            scope_hash=scope_hash,
            mount_config_hash=eff_mount,
        )
    }
    uncovered: list[str] = []
    for m in requested_metrics:
        ms = str(m or "").strip()
        if ms and ms.lower() not in covered_lower and ms not in uncovered:
            uncovered.append(ms)
    return uncovered


def reset_or_switch_plan_in_memory(
    memory: SessionWorkingMemory,
    action: Literal["reset_focus", "new_plan", "switch_plan"] = "reset_focus",
    target_plan_id: str | None = None,
) -> SessionWorkingMemory:
    """工作台 `POST /api/sessions/{sid}/plan/reset` 对应的确定性内存状态操作（100% 保护 M1 背景事实）。"""
    now = _utc_now_iso()
    act = str(action or "reset_focus").strip().lower()

    if act == "reset_focus":
        if memory.active_plan is not None:
            f = memory.active_plan.focus
            f.wall_time_range = None
            f.time_range_source = "none"
            f.slot_range = None
            f.rb_range = None
            f.event_anchor = None
            f.stage = InvestigationStage.OBSERVE
            memory.active_plan.updated_at = now
    elif act == "new_plan":
        if memory.active_plan is not None:
            paused = memory.active_plan
            paused.status = "PAUSED"
            paused.updated_at = now
            memory.archived_plans.insert(0, paused)
            memory.active_plan = None
    elif act == "switch_plan":
        if not target_plan_id:
            raise ValueError("switch_plan requires target_plan_id")
        if memory.active_plan is not None and memory.active_plan.plan_id == target_plan_id:
            return memory
        matched: InvestigationPlan | None = None
        remaining: list[InvestigationPlan] = []
        for p in memory.archived_plans:
            if p.plan_id == target_plan_id and matched is None:
                matched = p
            else:
                remaining.append(p)
        if matched is None:
            raise ValueError(f"Archived plan not found: {target_plan_id}")
        memory.archived_plans = remaining
        if memory.active_plan is not None:
            paused = memory.active_plan
            paused.status = "PAUSED"
            paused.updated_at = now
            memory.archived_plans.insert(0, paused)
        matched.status = "ACTIVE"
        matched.updated_at = now
        memory.active_plan = matched
    else:
        raise ValueError(f"Unsupported plan action: {action}")

    memory.updated_at = now
    return memory


def _extract_covered_metrics_and_cells_from_payload(
    payload: dict[str, Any],
    fallback_metrics: list[str],
    fallback_cells: list[str],
) -> tuple[list[str], list[str], list[EventAnchor], dict[str, Any] | None]:
    """从 ToolArtifact / summary_dict 中确定性提取 covered_metrics、cells_covered、突变事件锚点与因果评估结果。"""
    metrics: list[str] = []
    cells: list[str] = []
    events: list[EventAnchor] = []
    embedded_causal: dict[str, Any] | None = None

    def _add_m(val: Any) -> None:
        if isinstance(val, str) and val.strip():
            ms = val.strip()
            if ms not in metrics:
                metrics.append(ms)
        elif isinstance(val, (list, tuple, set)):
            for item in val:
                _add_m(item)

    def _add_c(val: Any) -> None:
        if isinstance(val, str) and val.strip():
            cs = val.strip()
            if cs not in cells:
                cells.append(cs)
        elif isinstance(val, (list, tuple, set)):
            for item in val:
                _add_c(item)

    _add_m(payload.get("covered_metrics"))
    _add_m(payload.get("metrics_covered"))
    _add_c(payload.get("cells_covered"))

    units = payload.get("units")
    if isinstance(units, dict):
        _add_m(list(units.keys()))

    summary = payload.get("summary_dict")
    if not isinstance(summary, dict):
        sp_str = payload.get("summary_json_path")
        if sp_str:
            sp = Path(str(sp_str))
            if sp.is_file():
                try:
                    disk_obj = json.loads(sp.read_text(encoding="utf-8"))
                    if isinstance(disk_obj, dict):
                        if isinstance(disk_obj.get("units"), dict):
                            _add_m(list(disk_obj["units"].keys()))
                        if isinstance(disk_obj.get("claimable_metrics"), dict) and not payload.get("claimable_metrics"):
                            payload = {**payload, "claimable_metrics": disk_obj["claimable_metrics"]}
                        summary = disk_obj.get("summary_dict") if isinstance(disk_obj.get("summary_dict"), dict) else disk_obj
                except Exception:
                    summary = None

    if isinstance(summary, dict):
        for mk in ("metric", "metrics", "target_metrics", "primary_metric", "anchor_metric", "feature_field"):
            _add_m(summary.get(mk))
        for ck in ("cell_key", "cells", "cell_keys", "target_cell", "peer_cell"):
            _add_c(summary.get(ck))
        if isinstance(summary.get("by_metric"), dict):
            _add_m(list(summary["by_metric"].keys()))
        if isinstance(summary.get("by_cell"), dict):
            _add_c(list(summary["by_cell"].keys()))

        # changepoint_scan 提取
        cp_block = summary.get("changepoint_scan") if isinstance(summary.get("changepoint_scan"), dict) else summary
        if isinstance(cp_block, dict) and isinstance(cp_block.get("changepoints"), list):
            cp_metric = str(cp_block.get("metric") or (metrics[0] if metrics else (fallback_metrics[0] if fallback_metrics else "metric")))
            _add_m(cp_metric)
            for ev_raw in cp_block["changepoints"]:
                if not isinstance(ev_raw, dict):
                    continue
                ck = ev_raw.get("cell_key")
                _add_c(ck)
                wt = ev_raw.get("wall_time")
                events.append(
                    EventAnchor(
                        source_artifact_id=str(payload.get("artifact_id") or "") or None,
                        metric=str(ev_raw.get("metric") or cp_metric),
                        cell_key=str(ck) if ck is not None else None,
                        peer_cell=str(ev_raw.get("peer_cell")) if ev_raw.get("peer_cell") else None,
                        wall_time=str(wt) if wt is not None else None,
                        sfn=int(ev_raw["sfn"]) if ev_raw.get("sfn") is not None else None,
                        radio_slot=int(ev_raw["radio_slot"]) if ev_raw.get("radio_slot") is not None else None,
                        event_frame_seq=int(ev_raw["event_frame_seq"]) if ev_raw.get("event_frame_seq") is not None else None,
                        value_before=ev_raw.get("value_before"),
                        value_after=ev_raw.get("value_after"),
                        step_delta=ev_raw.get("step_delta"),
                        pattern=str(ev_raw["pattern"]) if ev_raw.get("pattern") else None,
                        significance_score=float(ev_raw.get("significance_score") or 0.0),
                        expanded_wall_time_range=expand_event_wall_time_window(str(wt)) if wt else None,
                    )
                )

        # coupling / co_moving_scan 多指标覆盖提取（支撑 Tier-0 / Tier-1 判定）
        coup_block = summary.get("coupling") if isinstance(summary.get("coupling"), dict) else summary
        if isinstance(coup_block, dict):
            _add_m(coup_block.get("primary_metric"))
            _add_m(coup_block.get("anchor_metric"))
            _add_c(coup_block.get("target_cell"))
            _add_c(coup_block.get("peer_cell"))
            for list_key in (
                "co_moving",
                "co_moving_metrics",
                "stable_reference_metrics",
                "stable_metrics",
                "did_comparison",
                "lead_lag",
                "discrete_flips",
            ):
                raw_items = coup_block.get(list_key)
                if isinstance(raw_items, list):
                    for item in raw_items:
                        if isinstance(item, dict):
                            _add_m(item.get("metric") or item.get("metric_name") or item.get("name"))
                elif isinstance(raw_items, dict):
                    _add_m(list(raw_items.keys()))

        if isinstance(summary.get("causal_evaluation"), dict):
            embedded_causal = summary["causal_evaluation"]
        elif isinstance(summary.get("evaluated_hypotheses"), list):
            embedded_causal = summary

    if not metrics and fallback_metrics:
        metrics = list(fallback_metrics)
    if not cells and fallback_cells:
        cells = list(fallback_cells)

    return metrics, cells, events, embedded_causal


def _extract_key_metrics_digest(payload: dict[str, Any], limit: int = 12) -> dict[str, float | int | str | None]:
    existing = payload.get("key_metrics_digest")
    if isinstance(existing, dict) and existing:
        out: dict[str, float | int | str | None] = {}
        for k, v in list(existing.items())[:limit]:
            if v is None or isinstance(v, (int, float, str, bool)):
                out[str(k)] = v
        return out

    digest: dict[str, float | int | str | None] = {}
    cm_map = payload.get("claimable_metrics")
    if isinstance(cm_map, dict):
        for path, cm in cm_map.items():
            val = cm.get("value") if isinstance(cm, dict) else getattr(cm, "value", None)
            if val is None or isinstance(val, (int, float, str)):
                digest[str(path)] = val
                if len(digest) >= limit:
                    break
    return digest


def artifact_to_index_entry(
    art: ToolArtifact | ArtifactRef | ArtifactIndexEntry | dict[str, Any],
    *,
    turn_id: str,
    scope_hash: str,
    mount_config_hash: str,
    dataset_ids: list[str] | None = None,
    focus: FocusFrame | None = None,
) -> tuple[ArtifactIndexEntry, list[EventAnchor], dict[str, Any] | None]:
    """将任意工具产物对象或字典标准化为轻量 ArtifactIndexEntry（自动填充 covered_metrics 与 key_metrics_digest）。"""
    if isinstance(art, ArtifactIndexEntry):
        upd: dict[str, Any] = {}
        if not art.turn_id and turn_id:
            upd["turn_id"] = turn_id
            upd["created_turn_id"] = turn_id
        if not art.scope_hash and scope_hash:
            upd["scope_hash"] = scope_hash
        if not art.mount_config_hash and mount_config_hash:
            upd["mount_config_hash"] = mount_config_hash
        entry = art.model_copy(update=upd) if upd else art
        return entry, [], None

    payload = art.model_dump() if isinstance(art, (ToolArtifact, ArtifactRef)) else dict(art)
    fb_metrics = list(focus.target_metrics) if focus else []
    fb_cells = list(focus.target_cells) if focus else []
    covered_m, covered_c, events, embedded_causal = _extract_covered_metrics_and_cells_from_payload(
        payload, fb_metrics, fb_cells
    )
    for ev in events:
        if turn_id and not ev.source_turn_id:
            ev.source_turn_id = turn_id

    ev_type_raw = payload.get("evidence_type") or EvidenceType.STATS_SUMMARY
    ev_type = ev_type_raw if isinstance(ev_type_raw, EvidenceType) else EvidenceType(str(ev_type_raw))
    grain_raw = payload.get("grain") or (focus.primary_grain if focus else DrillLevel.CELL)
    grain = grain_raw if isinstance(grain_raw, DrillLevel) else DrillLevel(str(grain_raw))
    eff_turn = str(payload.get("created_turn_id") or payload.get("turn_id") or turn_id or "")

    entry = ArtifactIndexEntry(
        artifact_id=str(payload["artifact_id"]),
        turn_id=eff_turn,
        created_turn_id=eff_turn,
        tool_name=str(payload.get("tool_name") or "unknown_tool"),
        op=str(payload.get("op") or ""),
        evidence_type=ev_type,
        grain=grain,
        coverage_status=payload.get("coverage_status") or "complete",
        dataset_ids=list(payload.get("dataset_ids") or dataset_ids or []),
        mount_config_hash=str(payload.get("mount_config_hash") or mount_config_hash or ""),
        scope_hash=str(payload.get("scope_hash") or scope_hash or ""),
        query_fingerprint=str(payload.get("query_fingerprint") or ""),
        semantic_fingerprint=str(payload.get("semantic_fingerprint") or ""),
        covered_metrics=covered_m,
        metrics_covered=covered_m,
        cells_covered=covered_c,
        wall_time_range=payload.get("wall_time_range") or (focus.wall_time_range if focus else None),
        row_count=int(payload.get("row_count") or 0),
        brief_highlights=str(payload.get("brief_highlights") or ""),
        key_metrics_digest=_extract_key_metrics_digest(payload),
        summary_json_path=str(payload.get("summary_json_path") or ""),
        chart_spec_path=payload.get("chart_spec_path"),
        reusable=bool(payload.get("reusable", True)),
        stale_reason=payload.get("stale_reason"),
    )
    return entry, events, embedded_causal


def _upsert_causal_evaluation_into_ledger(
    plan: InvestigationPlan,
    causal_evaluation: dict[str, Any] | list[PersistedHypothesis | dict[str, Any]],
    *,
    turn_id: str,
    scope_hash: str,
    mount_config_hash: str,
    default_artifact_id: str = "",
) -> None:
    """将 causal_graph.evaluate_causal_hypotheses 输出或 PersistedHypothesis 列表归并入 hypothesis_ledger。"""
    graph_id: str | None = None
    raw_items: list[Any] = []
    if isinstance(causal_evaluation, dict):
        graph_id = str(causal_evaluation.get("graph_id") or "") or None
        raw_items = list(
            causal_evaluation.get("evaluated_hypotheses")
            or causal_evaluation.get("hypotheses")
            or []
        )
    elif isinstance(causal_evaluation, list):
        raw_items = list(causal_evaluation)

    existing_by_id = {h.hypothesis_id: h for h in plan.hypothesis_ledger}

    def _norm_ev_items(ev_list: Any) -> list[dict[str, Any]]:
        out_ev: list[dict[str, Any]] = []
        for item in ev_list or []:
            if isinstance(item, dict):
                d = dict(item)
                if default_artifact_id and not d.get("artifact_id"):
                    d["artifact_id"] = default_artifact_id
                out_ev.append(d)
            else:
                out_ev.append({"artifact_id": default_artifact_id, "summary": str(item)})
        return out_ev

    for item in raw_items:
        if isinstance(item, PersistedHypothesis):
            hid = item.hypothesis_id
            prev = existing_by_id.get(hid)
            merged_notes = _merge_unique_strs(
                prev.physics_alignment_notes if prev else [],
                item.physics_alignment_notes,
            )
            persisted = item.model_copy(
                update={
                    "physics_alignment_notes": merged_notes,
                    "scope_hash": item.scope_hash or scope_hash,
                    "mount_config_hash": item.mount_config_hash or mount_config_hash,
                    "is_stale": False,
                    "last_updated_turn_id": turn_id or item.last_updated_turn_id,
                }
            )
        elif isinstance(item, dict):
            hid = str(item.get("hypothesis_id") or item.get("id") or "").strip()
            if not hid:
                continue
            prev = existing_by_id.get(hid)
            raw_status = str(item.get("status") or "OPEN").upper()
            st = (
                HypothesisStatus(raw_status)
                if raw_status in {s.value for s in HypothesisStatus}
                else HypothesisStatus.OPEN
            )
            raw_score = item.get("confidence_score", item.get("score", 0.0))
            persisted = PersistedHypothesis(
                hypothesis_id=hid,
                causal_graph_id=str(item.get("causal_graph_id") or graph_id or (prev.causal_graph_id if prev else "") or "") or None,
                title=str(item.get("title") or (prev.title if prev else hid)),
                mechanism_brief=str(item.get("mechanism_brief") or item.get("mechanism") or (prev.mechanism_brief if prev else "")),
                status=st,
                confidence_score=max(0.0, min(1.0, float(raw_score or 0.0))),
                supporting_evidence=_norm_ev_items(item.get("supporting_evidence")),
                falsifying_evidence=_norm_ev_items(item.get("falsifying_evidence")),
                physics_alignment_notes=_merge_unique_strs(
                    prev.physics_alignment_notes if prev else [],
                    list(item.get("physics_alignment_notes") or []),
                ),
                pending_checks=list(item.get("pending_checks") or item.get("missing_checks") or []),
                engineering_next_steps=list(item.get("engineering_next_steps") or []),
                scope_hash=str(item.get("scope_hash") or scope_hash),
                mount_config_hash=str(item.get("mount_config_hash") or mount_config_hash),
                is_stale=False,
                last_updated_turn_id=turn_id,
            )
        else:
            continue

        if hid in existing_by_id:
            for idx, cur_h in enumerate(plan.hypothesis_ledger):
                if cur_h.hypothesis_id == hid:
                    plan.hypothesis_ledger[idx] = persisted
                    break
        else:
            plan.hypothesis_ledger.append(persisted)
        existing_by_id[hid] = persisted


def _extract_report_conclusion(report: FinalReport | dict[str, Any] | None) -> str:
    if report is None:
        return ""
    if isinstance(report, FinalReport):
        raw = report.chat_summary or report.direct_answer or report.rendered_markdown
    elif isinstance(report, dict):
        raw = (
            report.get("chat_summary")
            or report.get("direct_answer")
            or report.get("rendered_markdown")
            or ""
        )
    else:
        raw = str(report)
    compact = re.sub(r"\s+", " ", str(raw or "")).strip()
    return compact[:280]


def _compile_plan_conclusion_digest(plan: InvestigationPlan) -> str:
    """编译单计划高信噪比结论摘要 conclusion_digest（供跨计划关联与工作台看板零膨胀读取）。"""
    parts: list[str] = []
    if plan.topic_signature:
        parts.append(f"[{plan.topic_signature}]")
    if plan.focus.event_anchor and plan.focus.event_anchor.sfn is not None:
        ea = plan.focus.event_anchor
        jump_s = (
            f" {ea.value_before}->{ea.value_after}"
            if ea.value_before is not None and ea.value_after is not None
            else ""
        )
        parts.append(f"锚点 SFN {ea.sfn}{jump_s}")
    confirmed = [
        h for h in plan.hypothesis_ledger if h.status in (HypothesisStatus.CONFIRMED, HypothesisStatus.PLAUSIBLE)
    ]
    if confirmed:
        top_h = confirmed[0]
        parts.append(f"{top_h.hypothesis_id}({top_h.status.value}, p={top_h.confidence_score:.2f})")
    if plan.key_conclusions:
        parts.append(plan.key_conclusions[-1])
    return " | ".join(parts)[:360]


def finalize_plan_after_turn(
    memory: SessionWorkingMemory,
    turn_id: str,
    report: FinalReport | dict[str, Any] | None,
    artifacts: list[ToolArtifact | ArtifactRef | ArtifactIndexEntry | dict[str, Any]] | None,
    causal_evaluation: dict[str, Any] | list[PersistedHypothesis | dict[str, Any]] | None = None,
    *,
    dataset_ids: list[str] | None = None,
    scope_hash: str | None = None,
    mount_config_hash: str | None = None,
    reused_artifact_ids: list[str] | None = None,
    turn_status: str = "COMPLETED",
    physics_alignment_notes: dict[str, list[str]] | list[str] | None = None,
) -> SessionWorkingMemory:
    """轮次合法结束后的统一后置定稿器：同步更新 artifact_index、known_events、hypothesis_ledger、
    plan_steps、key_conclusions 与 conclusion_digest，并推进 memory_version。

    严格遵守不变量 I5：若 turn_status 非合法提交态（如 WAITING_HITL / CANCELLED / FAILED），直接跳过不污染记忆。
    """
    if not is_valid_memory_commit_status(turn_status):
        return memory

    now = _utc_now_iso()
    eff_mount_hash = mount_config_hash or memory.mount_config_hash

    plan = memory.active_plan
    if plan is not None:
        eff_scope = plan.focus.to_effective_scope(memory.background.scope_constraints)
        eff_ds = list(dataset_ids or [])
        if not eff_ds and plan.artifact_index:
            eff_ds = list(plan.artifact_index[-1].dataset_ids)
        eff_scope_hash = scope_hash or compute_scope_hash(eff_scope, eff_ds, eff_mount_hash)

        produced_ids: list[str] = []
        inferred_reused_ids: list[str] = list(reused_artifact_ids or [])
        coupling_artifact_id = ""
        discovered_causal = causal_evaluation

        existing_art_map = {a.artifact_id: idx for idx, a in enumerate(plan.artifact_index)}

        for raw_art in artifacts or []:
            entry, new_events, emb_causal = artifact_to_index_entry(
                raw_art,
                turn_id=turn_id,
                scope_hash=eff_scope_hash,
                mount_config_hash=eff_mount_hash,
                dataset_ids=eff_ds,
                focus=plan.focus,
            )
            if entry.evidence_type == EvidenceType.METRIC_COUPLING and not coupling_artifact_id:
                coupling_artifact_id = entry.artifact_id
            if discovered_causal is None and emb_causal is not None:
                discovered_causal = emb_causal

            if entry.artifact_id in existing_art_map:
                prev_entry = plan.artifact_index[existing_art_map[entry.artifact_id]]
                if prev_entry.turn_id and prev_entry.turn_id != turn_id:
                    # 该产物系先前轮次创建并在本轮复用，保留原始 created_turn_id
                    entry = entry.model_copy(
                        update={
                            "turn_id": prev_entry.turn_id,
                            "created_turn_id": prev_entry.created_turn_id or prev_entry.turn_id,
                        }
                    )
                    if entry.artifact_id not in inferred_reused_ids:
                        inferred_reused_ids.append(entry.artifact_id)
                else:
                    produced_ids.append(entry.artifact_id)
                plan.artifact_index[existing_art_map[entry.artifact_id]] = entry
            else:
                plan.artifact_index.append(entry)
                existing_art_map[entry.artifact_id] = len(plan.artifact_index) - 1
                produced_ids.append(entry.artifact_id)

            for ev in new_events:
                _upsert_known_event(plan.focus, ev)
            if entry.cells_covered and not plan.focus.target_cells:
                plan.focus.target_cells = list(entry.cells_covered)

        # Tier-0 REUSE_ONLY 轮次：调用方未重跑工具（artifacts 为空），自动绑定同作用域已复用产物 ID
        if not produced_ids and not inferred_reused_ids and plan.artifact_index:
            same_scope_hits = plan.find_reusable_artifacts(
                scope_hash=eff_scope_hash,
                mount_config_hash=eff_mount_hash or None,
            )
            inferred_reused_ids = [a.artifact_id for a in same_scope_hits]

        if discovered_causal is not None:
            _upsert_causal_evaluation_into_ledger(
                plan,
                discovered_causal,
                turn_id=turn_id,
                scope_hash=eff_scope_hash,
                mount_config_hash=eff_mount_hash,
                default_artifact_id=coupling_artifact_id,
            )

        refresh_hypothesis_physics_alignment(
            memory,
            turn_id=turn_id,
            explicit_notes=physics_alignment_notes,
        )

        # 更新当前阶段 PlanStep 状态
        active_step: PlanStep | None = None
        for st in reversed(plan.plan_steps):
            if st.turn_id == turn_id or st.status in ("PENDING", "IN_PROGRESS"):
                active_step = st
                break
        if active_step is None:
            active_step = _ensure_stage_plan_step(plan, plan.focus.stage, plan.problem_statement, turn_id=turn_id)

        active_step.turn_id = turn_id
        if produced_ids:
            active_step.produced_artifact_ids = _merge_unique_strs(active_step.produced_artifact_ids, produced_ids)
        if inferred_reused_ids:
            active_step.reused_artifact_ids = _merge_unique_strs(active_step.reused_artifact_ids, inferred_reused_ids)

        if produced_ids:
            active_step.status = "COMPLETED"
        elif inferred_reused_ids:
            active_step.status = "SKIPPED_REUSED"
        elif report is not None:
            active_step.status = "COMPLETED"

        # 提取本轮结论摘要并更新 conclusion_digest
        conc_txt = _extract_report_conclusion(report)
        if conc_txt:
            if not plan.key_conclusions or plan.key_conclusions[-1] != conc_txt:
                plan.key_conclusions.append(conc_txt)
                if len(plan.key_conclusions) > 12:
                    plan.key_conclusions = plan.key_conclusions[-12:]
        plan.conclusion_digest = _compile_plan_conclusion_digest(plan)

        if turn_id and turn_id not in plan.turn_ids:
            plan.turn_ids.append(turn_id)
        plan.updated_at_turn_id = turn_id
        plan.updated_at = now

    if turn_id:
        memory.last_valid_turn_id = turn_id
    memory.memory_version += 1
    memory.updated_at = now
    return memory


# ---------------- Wave 3: FocusState 2.5 跨轮强类型锚点/双臂记忆与正交无损回切 ----------------

_FS25_REACTIVATE_RE = re.compile(
    r"(?:回到刚才|回到之前|切回刚才|切回之前|继续刚才|刚才那个|刚才的|之前那个|原突变|原变点)",
    re.IGNORECASE,
)

_FS25_ANCHOR_FOLLOWUP_RE = re.compile(
    r"(?:那一段|那段|突变|变点|下降点|掉坑那段|当时|同一时刻|那个时刻|后两流|那两流|这几个端口|端口)",
    re.IGNORECASE,
)

_FS25_GLOBAL_ORTHOGONAL_RE = re.compile(
    r"(?:全时段|全局|整体(?:的)?|先看下整体|换个问题|另外看下|顺便看下)",
    re.IGNORECASE,
)

_FS25_HMS_RE = re.compile(r"\b(\d{2}:\d{2}:\d{2})\b")
_FS25_SFN_RE = re.compile(r"\bSFN\s*(\d{1,4})\b", re.IGNORECASE)


def sync_focus_state_25_on_turn(
    memory: SessionWorkingMemory,
    question: str,
    *,
    session_id: str,
    turn_id: str,
    locked_arms: dict[str, str] | None = None,
    user_restricted_single_arm: bool = False,
    known_cells: list[str] | None = None,
) -> dict[str, Any]:
    """FocusState 2.5 跨轮接力与正交切换状态机（支持 CE-01 / CE-07 / CE-08 / REG-P8-01）。

    1. 显式回切历史锚点（如“回到刚才 01:33:52 的突变”）：归档当前计划并无损重激活携带匹配 `ContrastAnchor` 的归档计划；
    2. 正交全局新话题（如当前锁定 `01:33:52` 局部变点，本轮问“先看下全时段整体的 SPF 生效比例”）：
       无损归档原计划（保留其 `active_contrast_anchor`），新启干净计划（`active_contrast_anchor=None`）防局部窗口污染；
    3. 同主线追问：保留 `active_contrast_anchor`、`active_sub_entities`、`verified_stage_ledger` 与 `locked_arms`。
    """
    q = str(question or "").strip()
    action = "KEEP_ACTIVE"
    now = dt.datetime.now(dt.timezone.utc).isoformat()

    q_hms = _FS25_HMS_RE.findall(q)
    q_sfns = _FS25_SFN_RE.findall(q)

    # 1) 检查是否需要从 archived_plans 无损重激活历史 ContrastAnchor（CE-08 T4）
    wants_reactivate = bool(_FS25_REACTIVATE_RE.search(q))
    matched_arch_idx: int | None = None
    if memory.archived_plans and (wants_reactivate or q_hms or q_sfns):
        cur_anc = memory.active_plan.active_contrast_anchor if memory.active_plan else None
        cur_matches = False
        if cur_anc is not None:
            if q_hms and cur_anc.changepoint_wall_hms in q_hms:
                cur_matches = True
            if q_sfns and cur_anc.changepoint_sfn_slot and any(f"SFN {s}" in cur_anc.changepoint_sfn_slot for s in q_sfns):
                cur_matches = True
        if not cur_matches:
            for idx in range(len(memory.archived_plans) - 1, -1, -1):
                ap = memory.archived_plans[idx]
                anc = ap.active_contrast_anchor
                if anc is None:
                    continue
                if q_hms and anc.changepoint_wall_hms and anc.changepoint_wall_hms in q_hms:
                    matched_arch_idx = idx
                    break
                if q_sfns and anc.changepoint_sfn_slot and any(f"SFN {s}" in anc.changepoint_sfn_slot for s in q_sfns):
                    matched_arch_idx = idx
                    break
                if wants_reactivate and matched_arch_idx is None:
                    matched_arch_idx = idx

    if matched_arch_idx is not None:
        restored = memory.archived_plans.pop(matched_arch_idx)
        restored.status = "ACTIVE"
        restored.updated_at_turn_id = turn_id
        restored.updated_at = now
        if memory.active_plan is not None:
            old_p = memory.active_plan
            old_p.status = "PAUSED"
            old_p.updated_at = now
            memory.archived_plans.append(old_p)
        memory.active_plan = restored
        action = "REACTIVATED_ANCHOR_PLAN"
    elif memory.active_plan is not None and memory.active_plan.active_contrast_anchor is not None:
        # 2) 检查是否发生正交全局话题切换（CE-08 T3：全时段整体 SPF 等）
        cur_anc = memory.active_plan.active_contrast_anchor
        refs_cur_anchor = bool(
            _FS25_ANCHOR_FOLLOWUP_RE.search(q)
            or (cur_anc.changepoint_wall_hms and cur_anc.changepoint_wall_hms in q)
            or (q_sfns and cur_anc.changepoint_sfn_slot and any(f"SFN {s}" in cur_anc.changepoint_sfn_slot for s in q_sfns))
        )
        is_global_ortho = bool(_FS25_GLOBAL_ORTHOGONAL_RE.search(q)) and not refs_cur_anchor
        if not is_global_ortho and not refs_cur_anchor:
            # 若原锚点为 bfgain/rsrp/ta/se 局部突变，新问句切换至全时段 SPF/CLI 且未引用局部变点，也触发正交归档
            trig_low = str(cur_anc.trigger_metric or "").lower()
            if re.search(r"\bspf\b|生效比例|生效率|时频干扰|波导", q, re.IGNORECASE) and "spf" not in trig_low:
                is_global_ortho = True
        if is_global_ortho:
            old_p = memory.active_plan
            old_p.status = "PAUSED"
            old_p.updated_at = now
            memory.archived_plans.append(old_p)
            memory.active_plan = InvestigationPlan(
                session_id=session_id,
                title=q[:60] or "正交全局调查计划",
                problem_statement=q[:240] or "正交全局调查",
                root_question=q[:500] or "正交全局调查",
                topic_signature="v71_orthogonal_global",
                focus=FocusFrame(
                    primary_intent=PrimaryIntent.METRIC_OBSERVE,
                    stage=InvestigationStage.OBSERVE,
                    target_cells=list(known_cells or []),
                ),
                locked_arms=dict(old_p.locked_arms) if (old_p.locked_arms and not user_restricted_single_arm) else {},
                active_contrast_anchor=None,
                created_at_turn_id=turn_id,
                updated_at_turn_id=turn_id,
            )
            action = "ARCHIVED_FOR_ORTHOGONAL_GLOBAL"

    # 3) 双臂硬锁同步（REG-P8-01 / CE-07：除非当轮显式限定单臂，否则常驻锁定双臂）
    if memory.active_plan is not None:
        if locked_arms and not user_restricted_single_arm:
            memory.active_plan.locked_arms = dict(locked_arms)
        elif user_restricted_single_arm:
            memory.active_plan.locked_arms = {}

    return {
        "action": action,
        "active_plan_id": memory.active_plan.plan_id if memory.active_plan else None,
        "has_active_anchor": bool(memory.active_plan and memory.active_plan.active_contrast_anchor is not None),
        "active_anchor_id": (
            memory.active_plan.active_contrast_anchor.anchor_id
            if (memory.active_plan and memory.active_plan.active_contrast_anchor)
            else None
        ),
        "archived_plan_count": len(memory.archived_plans),
    }


def record_causal_probe_into_focus_state_25(
    memory: SessionWorkingMemory,
    *,
    op: str,
    summary_dict: dict[str, Any],
    brief_highlights: str,
    turn_id: str,
) -> None:
    """将三大因果深挖探针的锚点、子实体分裂与阶段实证摘要持久化进 FocusState 2.5。"""
    if memory.active_plan is None or not isinstance(summary_dict, dict):
        return
    plan = memory.active_plan
    raw_anc = summary_dict.get("anchor")
    if isinstance(raw_anc, dict) and raw_anc.get("ref_ts_ms") and raw_anc.get("anom_ts_ms"):
        try:
            cand_anc = ContrastAnchor.model_validate(raw_anc)
            is_degenerate = (
                cand_anc.changepoint_ts_ms is None
                or tuple(cand_anc.ref_ts_ms) == tuple(cand_anc.anom_ts_ms)
            )
            if not is_degenerate:
                plan.active_contrast_anchor = cand_anc
        except Exception:
            pass
    sub_ent = summary_dict.get("active_sub_entities")
    if isinstance(sub_ent, dict):
        merged_sub = dict(plan.active_sub_entities or {})
        for k, v in sub_ent.items():
            if v:
                merged_sub[k] = v
        plan.active_sub_entities = merged_sub
    if brief_highlights:
        plan.verified_stage_ledger.append(
            {
                "turn_id": turn_id,
                "op": str(op),
                "highlight": str(brief_highlights)[:240],
            }
        )
        if len(plan.verified_stage_ledger) > 12:
            plan.verified_stage_ledger = plan.verified_stage_ledger[-12:]

