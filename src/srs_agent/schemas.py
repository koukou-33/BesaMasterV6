"""5G NR SRS Agent 全局跨层契约（v6.1）

包含：
1. 全局唯一 EvidenceType / PrimaryIntent / ComputeStatsOp / AnalyzeSeriesOp / ChartType 枚举及 1:1 映射表；
2. 统一粒度体系（DrillLevel 分析下钻粒度 vs DataLevel 字段物理层级）；
3. M:N 可配置数据集与会话管理契约（DatasetAsset[含 scs_khz] / SessionRecord / SessionDatasetMount / compute_mount_config_hash）；
4. 正交四维十类意图解析输出（IntentParseResult）；
5. 轻量 ArtifactRef + 含扁平 claimable_metrics 的 ToolArtifact + 模板锚定 VerifiedClaim + FinalReport；
6. ECharts 5 同源声明式图形契约 ChartSpec（显式拆分 normal / extreme / sentinel 独立 series 适配 large:true）；
7. Code Agent 在线疑难交接契约 CodeHandoffPayload；
8. 全链路 JSON 边界清洗器 sanitize_json_value / safe_json_dumps。
"""

from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import json
import math
import uuid
from enum import Enum
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator


def sanitize_json_value(obj: Any) -> Any:
    """递归将 Decimal / NumPy / NaN / Inf / Timestamp / Path / UUID 转为纯 JSON 原生类型。"""
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, decimal.Decimal):
        val = float(obj)
        return None if (math.isnan(val) or math.isinf(val)) else val
    if isinstance(obj, (dt.datetime, dt.date)):
        return obj.isoformat()
    if isinstance(obj, (Path, uuid.UUID)):
        return str(obj)
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, dict):
        return {str(k): sanitize_json_value(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [sanitize_json_value(v) for v in obj]

    # 兼容 NumPy / Pandas 标量与数组而不强依赖导入
    type_mod = type(obj).__module__
    if type_mod.startswith(("numpy", "pandas")):
        if hasattr(obj, "tolist"):
            return sanitize_json_value(obj.tolist())
        if hasattr(obj, "item"):
            return sanitize_json_value(obj.item())
        if str(obj) in ("<NA>", "NaT", "nan", "NaN"):
            return None
    return str(obj)


def safe_json_dumps(obj: Any, **kwargs: Any) -> str:
    """项目统一 JSON 序列化出口，严格禁止 NaN/Inf 泄漏。"""
    cleaned = sanitize_json_value(obj)
    kwargs.setdefault("ensure_ascii", False)
    kwargs["allow_nan"] = False
    return json.dumps(cleaned, **kwargs)


class EvidenceType(str, Enum):
    """全局唯一权威证据类型枚举：Tool 返回值、Playbook YAML 与 Closure Gate 三处强制对齐。"""

    SCHEMA_OVERVIEW = "schema_overview"
    STATS_SUMMARY = "stats_summary"
    GROUP_COMPARISON = "group_comparison"
    CONFOUNDER_CHECK = "confounder_check"
    STRATIFIED_COMPARISON = "stratified_comparison"
    SUBGROUP_RANK = "subgroup_rank"
    ACTIVATION_RATIO = "activation_ratio"
    WINDOW_SERIES = "window_series"
    SERIES_PROFILE = "series_profile"
    CHANGEPOINT_SCAN = "changepoint_scan"
    METRIC_COUPLING = "metric_coupling"
    CDF_CHART = "cdf_chart"
    SCATTER_CHART = "scatter_chart"
    HEATMAP_CHART = "heatmap_chart"
    PIE_CHART = "pie_chart"
    BAR_CHART = "bar_chart"
    EVIDENCE_DRILLDOWN = "evidence_drilldown"
    SQL_EXPLORATION = "sql_exploration"
    KNOWLEDGE_RETRIEVAL = "knowledge_retrieval"
    JOINT_L1_L2_ANALYSIS = "joint_l1_l2_analysis"


class ComputeStatsOp(str, Enum):
    """compute_stats 必填路由枚举，与 EvidenceType 严格 1:1 映射。"""

    SUMMARY = "summary"
    COMPARE_GROUPS = "compare_groups"
    CHECK_CONFOUNDERS = "check_confounders"
    STRATIFY_COMPARE = "stratify_compare"
    RANK_SUBGROUPS = "rank_subgroups"
    ACTIVATION_RATIO = "activation_ratio"
    WINDOW_SERIES = "window_series"


COMPUTE_STATS_OP_TO_EVIDENCE: dict[ComputeStatsOp, EvidenceType] = {
    ComputeStatsOp.SUMMARY: EvidenceType.STATS_SUMMARY,
    ComputeStatsOp.COMPARE_GROUPS: EvidenceType.GROUP_COMPARISON,
    ComputeStatsOp.CHECK_CONFOUNDERS: EvidenceType.CONFOUNDER_CHECK,
    ComputeStatsOp.STRATIFY_COMPARE: EvidenceType.STRATIFIED_COMPARISON,
    ComputeStatsOp.RANK_SUBGROUPS: EvidenceType.SUBGROUP_RANK,
    ComputeStatsOp.ACTIVATION_RATIO: EvidenceType.ACTIVATION_RATIO,
    ComputeStatsOp.WINDOW_SERIES: EvidenceType.WINDOW_SERIES,
}


class AnalyzeSeriesOp(str, Enum):
    """analyze_series 必填路由枚举，与 EvidenceType 严格 1:1 映射。"""

    PROFILE = "profile"
    CHANGEPOINT = "changepoint"
    COUPLING = "coupling"


ANALYZE_SERIES_OP_TO_EVIDENCE: dict[AnalyzeSeriesOp, EvidenceType] = {
    AnalyzeSeriesOp.PROFILE: EvidenceType.SERIES_PROFILE,
    AnalyzeSeriesOp.CHANGEPOINT: EvidenceType.CHANGEPOINT_SCAN,
    AnalyzeSeriesOp.COUPLING: EvidenceType.METRIC_COUPLING,
}


class ChartType(str, Enum):
    """render_chart 必填图表类型枚举（含非互斥/多数据集自动降级后的 bar）。"""

    CDF = "cdf"
    SCATTER = "scatter"
    HEATMAP = "heatmap"
    PIE = "pie"
    BAR = "bar"


CHART_TYPE_TO_EVIDENCE: dict[ChartType, EvidenceType] = {
    ChartType.CDF: EvidenceType.CDF_CHART,
    ChartType.SCATTER: EvidenceType.SCATTER_CHART,
    ChartType.HEATMAP: EvidenceType.HEATMAP_CHART,
    ChartType.PIE: EvidenceType.PIE_CHART,
    ChartType.BAR: EvidenceType.BAR_CHART,
}


class DrillLevel(str, Enum):
    """全局统一分析与图表聚合粒度（收敛原 start_grain / primary_grain / drill_level 分裂）。"""

    CELL = "cell"                      # L1 小区实例级 (logicCellId + l2PhyCellInst)
    SEGMENT = "segment"                # L2 用户连接段级 (segment_id)
    SOUNDING_ROUND = "sounding_round"  # L2.5 SRS 轮发去重级 (消除 1T4R 4行 vs 2T4R 2行权重偏差)
    RESOURCE = "resource"              # L3 轮发资源级 (segment_id + resourceId)
    FREQ_RB = "freq_rb"                # L4 频域 RB / 子带级 (freqUserRbStart, freqUserRbNum)
    SYM_RB = "sym_rb"                  # L4.5 OFDM 符号 × RB 级 (symIdx × RB，抓 TDD 大气波导/CLI 干扰指纹)
    WINDOW = "window"                  # 固定 radio_slot 时间窗聚合级
    RECORD = "record"                  # 原始单条测量记录级 (record_id)


class DataLevel(str, Enum):
    """field_catalog 字段物理归属层级白名单（CI 强校验）。"""

    CELL = "cell"
    UE = "ue"
    RESOURCE = "resource"
    STREAM = "stream"
    ANTENNA = "antenna"
    BEAM = "beam"
    RB = "rb"
    PDP = "pdp"
    RECORD = "record"
    UNKNOWN = "unknown"


class PrimaryIntent(str, Enum):
    """正交四维十类标准意图枚举（与 knowledge_assets/playbooks/intent_matrix.yaml 对齐）。"""

    DATA_AUDIT = "DATA_AUDIT"
    METRIC_OBSERVE = "METRIC_OBSERVE"
    ANOMALY_DIAGNOSE = "ANOMALY_DIAGNOSE"
    AB_COMPARISON = "AB_COMPARISON"
    MULTI_BENCHMARK = "MULTI_BENCHMARK"
    FEATURE_AUDIT = "FEATURE_AUDIT"
    METRIC_COUPLING = "METRIC_COUPLING"
    MICRO_DRILLDOWN = "MICRO_DRILLDOWN"
    SESSION_CONTROL = "SESSION_CONTROL"
    EXPLORATORY_OR_OOS = "EXPLORATORY_OR_OOS"


class DatasetAsset(BaseModel):
    """全局物理数据资产（零拷贝复用，display_name 随时可配，底层永久锚定 dataset_id）。"""

    dataset_id: str
    display_name: str
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    input_paths: list[str] = Field(default_factory=list)
    source_types: list[str] = Field(default_factory=lambda: ["l1_srs"])
    scs_khz: Literal[15, 30, 60, 120] = 30
    status: Literal["INGESTING", "READY", "PARTIAL_READY", "FAILED", "CANCELLED", "DELETED"] = "READY"

    @field_validator("source_types", mode="before")
    @classmethod
    def _normalize_source_types(cls, v: list[str]) -> list[str]:
        return [str(x).strip().lower() for x in (v or ["l1_srs"])]


class SessionDatasetMount(BaseModel):
    """会话-数据集 M:N 挂载关系：单会话支持 0..N 个数据集、会话级别名与独立角色。"""

    session_id: str
    dataset_id: str
    alias_in_session: str = ""
    role_arm: Literal["A", "B", "SINGLE", "BATCH", "UNASSIGNED"] = "UNASSIGNED"
    enabled: bool = True
    mount_order: int = 0


def compute_mount_config_hash(mounts: list[SessionDatasetMount]) -> str:
    """计算当前会话有效参算数据集与角色绑定指纹，用于拦截 HITL /resume 期间的侧边栏配置漂移。"""
    canonical = sorted(
        (m.dataset_id, m.role_arm, m.enabled)
        for m in mounts
        if m.enabled
    )
    return hashlib.sha256(json.dumps(canonical).encode("utf-8")).hexdigest()[:12]


class SessionRecord(BaseModel):
    """可配置的问题/诊断会话元数据。"""

    session_id: str
    session_name: str
    category_tags: list[str] = Field(default_factory=list)
    description: str = ""
    pinned: bool = False
    subject_assertion: str | None = None
    status: Literal["ACTIVE", "ARCHIVED", "DATA_UNAVAILABLE"] = "ACTIVE"
    mounted_datasets: list[SessionDatasetMount] = Field(default_factory=list)


class ScopeFilter(BaseModel):
    cell_keys: list[str] = Field(default_factory=list)
    crntis: list[int] = Field(default_factory=list)
    segment_ids: list[str] = Field(default_factory=list)
    resource_ids: list[int] = Field(default_factory=list)
    sym_indices: list[int] = Field(default_factory=list)
    bwp_ids: list[int] = Field(default_factory=list)
    serving_only: bool = False
    slot_range: tuple[int, int] | None = None
    rb_range: tuple[int, int] | None = None
    wall_time_range: tuple[str | None, str | None] | None = None  # (start_hms, end_hms), 如 ("01:32:59", None)
    exclude_values: dict[str, list[int | float | str]] = Field(default_factory=dict)


class BudgetConfig(BaseModel):
    max_steps: int = 12
    max_seconds: int = 180
    max_model_calls: int = 16


class RefutedHypothesis(BaseModel):
    hypothesis: str
    artifact_id: str
    evidence_brief: str
    scope_hash: str
    is_stale: bool = False


class InheritedSessionContext(BaseModel):
    parent_analysis_id: str | None = None
    root_question: str = ""
    subject_assertion: str | None = None
    active_metrics: list[str] = Field(default_factory=list)
    active_intent: PrimaryIntent | None = None
    active_time_range: tuple[str | None, str | None] | None = None
    known_events: list[dict[str, Any]] = Field(default_factory=list)
    stacked_history: list[dict[str, Any]] = Field(default_factory=list)
    inherited_conclusions: list[str] = Field(default_factory=list)
    refuted_hypotheses: list[RefutedHypothesis] = Field(default_factory=list)
    available_artifact_index: list[dict[str, str]] = Field(default_factory=list)
    supersedes_turn_id: str | None = None


class IntentParseResult(BaseModel):
    """正交四维意图解析输出。"""

    primary_intent: PrimaryIntent
    secondary_intents: list[PrimaryIntent] = Field(default_factory=list)
    analysis_depth: Literal["OBSERVE", "DIAGNOSE", "AUDIT", "META_ONLY"]
    dataset_cardinality: Literal["SINGLE", "PAIR_AB", "MULTI_BATCH", "META_ONLY"]
    start_grain: DrillLevel = DrillLevel.CELL
    matched_playbook_id: str | None = None
    target_metrics: list[str] = Field(default_factory=list)
    inherited_from_context: bool = False
    detected_subject_assertion: str | None = None
    detected_time_range: tuple[str | None, str | None] | None = None
    time_range_source: Literal["explicit", "event_anchor", "inherited_turn", "none"] = "none"
    resolved_event_anchor: dict[str, Any] | None = None
    time_parse_note: str | None = None
    unparsed_time_warning: str | None = None
    control_actions: list[dict[str, Any]] = Field(default_factory=list)
    dataset_bindings: dict[str, str] = Field(default_factory=dict)
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    ambiguity_reason: str | None = None
    rule_intent: str | None = None
    llm_raw_intent: str | None = None
    guardrail_override_reason: str | None = None
    oos_boundary_note: str | None = None


class AnalysisContext(BaseModel):
    """进入 LangGraph 单轮诊断主图后的不可变请求上下文。"""

    trace_id: str
    session_id: str
    analysis_id: str
    parent_analysis_id: str | None = None
    question: str
    datasets: list[DatasetAsset]
    mounts: list[SessionDatasetMount]
    mount_config_hash: str = ""
    intent: IntentParseResult
    inherited_context: InheritedSessionContext | None = None
    scope: ScopeFilter = Field(default_factory=ScopeFilter)
    primary_grain: DrillLevel = DrillLevel.CELL
    execution_mode: Literal["PLAYBOOK", "EXPLORATORY"] = "PLAYBOOK"
    subject_assertion: str | None = None
    budget: BudgetConfig = Field(default_factory=BudgetConfig)

    def model_post_init(self, __context: Any) -> None:
        if not self.mount_config_hash:
            self.mount_config_hash = compute_mount_config_hash(self.mounts)


class EffortTier(str, Enum):
    """v7.0-Lean 用户可选推理与审计档位。"""

    STANDARD = "STANDARD"
    DEEP_DIVE = "DEEP_DIVE"


class ConclusionKind(str, Enum):
    """候选结论性质分类（用于 P1-1 区分纯描述查询与因果/优劣定性，避免 INV-2 误伤）。"""

    DESCRIPTIVE_OBSERVATION = "DESCRIPTIVE_OBSERVATION"
    CAUSAL_ATTRIBUTION = "CAUSAL_ATTRIBUTION"
    AB_EVALUATION = "AB_EVALUATION"
    FEATURE_GAIN_VERDICT = "FEATURE_GAIN_VERDICT"


class PremiseVerdict(BaseModel):
    """P1-2 结构化用户隐含前提核验回执（0-LLM 确定性符号比对，彻底取代中文正则猜方向）。"""

    premise_id: str
    premise_text: str
    expected_direction: Literal["UP", "DOWN", "HIGHER", "LOWER", "EXISTS", "ZERO"]
    verified_claim_id: str
    actual_numeric_value: float | None = None
    verdict: Literal["CONFIRMED", "REFUTED", "BOTH_REFUTED", "INCONCLUSIVE"] = "CONFIRMED"

    @field_validator("actual_numeric_value", mode="before")
    @classmethod
    def _clean_actual_numeric(cls, v: Any) -> Any:
        if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            return None
        return v


class ClaimableMetric(BaseModel):
    """工具产物预展开的可引用原子指标项（消除 LLM 在折叠上下文后盲猜 JSONPath 与心算差值）。"""

    metric_path: str
    value: float | int | str | None
    unit: str = ""
    label: str = ""
    is_exact_ratio: bool = False
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"
    provenance_kind: Literal["deterministic_tool", "sandbox_sql", "stat_tool"] = "deterministic_tool"
    sql_or_op_digest: str | None = None
    sample_size: int | None = None
    status: Literal["ACTIVE", "SUPERSEDED_TAINTED"] = "ACTIVE"
    suspect_sentinel_unfiltered: bool = False
    source_column: str | None = None
    # v7.2 OPT-02: 通用总体/子集作用域与源层标签（"FULL_MOUNT" | "SUBSET_FILTERED"；"l1_only" | "l2_only" | "cross_layer_joined"）
    population_scope: str = "FULL_MOUNT"
    scope_source_layer: str = ""


class ArtifactRef(BaseModel):
    """进入 AgentState 与 SqliteSaver 的轻量产物指针（避免检查点二次方膨胀）。"""

    artifact_id: str
    tool_name: str
    evidence_type: EvidenceType
    grain: DrillLevel
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"]
    query_fingerprint: str
    semantic_fingerprint: str
    parquet_path: str | None = None
    summary_json_path: str
    chart_spec_path: str | None = None
    chart_html_path: str | None = None
    sha256: str
    row_count: int
    brief_highlights: str
    limitations: list[str] = Field(default_factory=list)


class ToolArtifact(ArtifactRef):
    """完整工具产物模型（落盘至 summary_json_path，入口强制清洗非 JSON 原生类型）。"""

    summary_dict: dict[str, Any]
    claimable_metrics: dict[str, ClaimableMetric] = Field(default_factory=dict)
    sample_rows: list[dict[str, Any]] = Field(default_factory=list)
    units: dict[str, str] = Field(default_factory=dict)

    @field_validator("summary_dict", "sample_rows", mode="before")
    @classmethod
    def _sanitize_payload(cls, v: Any) -> Any:
        return sanitize_json_value(v)


class ChartMarkLine(BaseModel):
    """图表参考线（如 bwpId 切换、bwpReConfigFlag=1、freqUserRbNum 带宽跳变、特性开关翻转时刻）。"""

    x_slot: float
    kind: Literal["bwp_switch", "bwp_reconfig", "rb_num_change", "feature_toggle", "changepoint"]
    label: str
    grid_index: int = 0


class ChartSeriesSpec(BaseModel):
    """ECharts 5 单序列规约：适配 large:true 限制，将 normal / extreme / sentinel / line_metric / flag_overlay 拆分为独立 series。"""

    series_id: str
    name: str
    grid_index: int = 0
    channel_role: Literal[
        "normal",
        "extreme",
        "sentinel_top",
        "line_metric",
        "flag_overlay",
        "cdf_curve",
        "heatmap_grid",
        "pie_ring",
        "bar_rank",
    ] = "normal"
    symbol: Literal["circle", "diamond", "path_cross", "none", "rect"] = "circle"
    large: bool = True
    data: list[Any] = Field(default_factory=list)
    pointers: list[list[int]] = Field(default_factory=list)  # [record_id, file_idx, file_row_id, radio_slot, sym_idx]
    csv_times: list[Any] = Field(default_factory=list)  # [uwDate, uwTime, frmNum, subFrmNum, slotVal, slotCol, symVal, symCol]

    @field_validator("data", "csv_times", mode="before")
    @classmethod
    def _sanitize_series_data(cls, v: Any) -> Any:
        return sanitize_json_value(v)


class ChartSpec(BaseModel):
    """工作台 SPA 与离线单文件 HTML 同源消费的 ECharts 5 声明式规约。"""

    schema_version: str = "chart_spec.v1"
    artifact_id: str
    chart_type: ChartType
    title: str
    subtitle: str = ""
    drill_level: DrillLevel
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"
    scs_khz: int = 30
    x_unit: Literal["slot", "epoch_ms"] = "slot"
    use_sub_slot_sym_offset: bool = True
    dataset_labels: dict[str, str] = Field(default_factory=dict)
    file_map: dict[int, str] = Field(default_factory=dict)
    x_axis_name: str = ""
    y_axes: list[dict[str, Any]] = Field(default_factory=list)
    facet_cells: list[str] = Field(default_factory=list)
    shared_x_frame_bounds: tuple[int, int] | None = None
    time_anchor_slot: int | None = None
    time_anchor_epoch_ms: int | None = None
    visual_map_bounds: tuple[float, float] | None = None
    mark_lines: list[ChartMarkLine] = Field(default_factory=list)
    series: list[ChartSeriesSpec] = Field(default_factory=list)
    children_breakdown: dict[str, Any] | None = None
    guardrail_downgraded_from: str | None = None


class GoalItem(BaseModel):
    goal_id: str
    description: str
    required_evidence_types: list[EvidenceType]
    status: Literal["PENDING", "VERIFIED", "BOUNDARY_REACHED", "UNRESOLVED"] = "PENDING"
    supporting_artifact_ids: list[str] = Field(default_factory=list)
    boundary_reason: str | None = None


class VerifiedClaim(BaseModel):
    """结构化核验断言：通过 claim_id ({{claim:c1}} 模板回填) + metric_path 彻底杜绝张冠李戴与正则误杀。"""

    claim_id: str = "c1"
    claim_text: str
    artifact_id: str
    metric_path: str
    value: float | int | str | None
    unit: str
    evidence_kind: Literal["fact", "principle_inference", "boundary"]
    provenance_kind: Literal["deterministic_tool", "sandbox_sql", "stat_tool"] = "deterministic_tool"
    sql_or_op_digest: str | None = None
    sample_size: int | None = None
    status: Literal["ACTIVE", "SUPERSEDED_TAINTED"] = "ACTIVE"
    population_scope: str = "FULL_MOUNT"
    scope_source_layer: str = ""


class SuspectFieldRef(BaseModel):
    field: str
    source_type: str = "l1_srs"
    current_status: Literal["VERIFIED", "CODE_VERIFIED", "UNMAPPED_FIELD"] = "VERIFIED"
    code_ref: str | None = None
    observed_anomaly: str = ""


class CodeHandoffPayload(BaseModel):
    """SRS Agent 触达物理/字段边界时向 Code Agent 交付的标准化源码核查任务包。"""

    handoff_id: str
    analysis_id: str
    reason: Literal[
        "PHYSICAL_PRINCIPLE_VIOLATION",
        "HIGH_RESIDUAL_ANOMALY",
        "MISSING_SCALE_OR_UNIT",
        "SUSPECTED_NEW_SENTINEL",
        "UNMAPPED_HIGH_FREQ_FIELD",
    ]
    frozen_bundle_sha256: str
    anomaly_summary: str
    repro_filter_sql: str = ""
    suspect_fields: list[SuspectFieldRef] = Field(default_factory=list)
    requested_code_checks: list[str] = Field(default_factory=list)


class FinalReport(BaseModel):
    """结构化最终输出（程序核验 + {{claim:id}} 回填 + Jinja2 确定性渲染）。"""

    analysis_id: str
    output_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"]
    stop_reason: str
    direct_answer_template: str | None = None
    direct_answer: str | None = None
    chat_summary: str | None = None
    verified_claims: list[VerifiedClaim] = Field(default_factory=list)
    boundary_and_gaps: list[str] = Field(default_factory=list)
    code_handoff_payload: CodeHandoffPayload | None = None
    suggested_expert_actions: list[str] = Field(default_factory=list)
    rendered_markdown: str = ""
    next_mining_leads: list[dict[str, str]] = Field(default_factory=list)
    premise_verdicts: list[PremiseVerdict] = Field(default_factory=list)


# ============================================================================
# BesaMaster v6.2: 4-Layer Working Memory & Persistent Investigation Plan Schemas
# ============================================================================


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def compute_scope_hash(
    scope: ScopeFilter,
    dataset_ids: list[str],
    mount_config_hash: str,
) -> str:
    """计算锚定数据集集合、挂载角色指纹与有效过滤条件（含时间窗/小区/哨兵剔除）的确定性作用域哈希。"""
    canonical_payload = {
        "datasets": sorted(str(d) for d in dataset_ids),
        "mount_hash": str(mount_config_hash or ""),
        "scope": scope.model_dump(mode="json"),
    }
    return hashlib.sha256(safe_json_dumps(canonical_payload, sort_keys=True).encode("utf-8")).hexdigest()[:16]


class InvestigationStage(str, Enum):
    """单问题调查计划的四阶单调演进阶段枚举。"""

    OBSERVE = "OBSERVE"                              # 阶段 1：全局/基线分布与趋势摸底
    LOCALIZE = "LOCALIZE"                            # 阶段 2：异常时段、突变事件点或问题小区/子群定界
    CAUSAL_DEEP_DIVE = "CAUSAL_DEEP_DIVE"            # 阶段 3：多指标伴随联动、Lead-Lag、DiD 与因果图假设检验
    HYPOTHESIS_REFINEMENT = "HYPOTHESIS_REFINEMENT"  # 阶段 4：融合外部频段/拓扑/配置背景事实做物理机制印证与收敛


STAGE_RANK: dict[InvestigationStage, int] = {
    InvestigationStage.OBSERVE: 1,
    InvestigationStage.LOCALIZE: 2,
    InvestigationStage.CAUSAL_DEEP_DIVE: 3,
    InvestigationStage.HYPOTHESIS_REFINEMENT: 4,
}


class PlanAction(str, Enum):
    """每轮用户输入对调查计划的标准状态机转移操作（含跨计划关联 CROSS_PLAN_CORRELATE）。"""

    INIT_OR_SWITCH_PLAN = "INIT_OR_SWITCH_PLAN"      # 开启首个计划、切换至正交新问题，或重激活归档计划
    NARROW_SCOPE = "NARROW_SCOPE"                    # 在当前主线内收窄时间窗、锁定目标小区/连接段或框选时频区间
    DEEPEN_INVESTIGATION = "DEEPEN_INVESTIGATION"    # 沿当前焦点继续下钻（追问突变关联指标、物理根因、微观回查）
    SUPPLEMENT_FACTS = "SUPPLEMENT_FACTS"            # 补充领域背景事实/物理拓扑陈述（如 T4: "101是4.9G，302是2.6G"）
    RESET_SCOPE = "RESET_SCOPE"                      # 用户显式要求回到全时段/全局视角，解除局部时间窗与事件锚点
    CROSS_PLAN_CORRELATE = "CROSS_PLAN_CORRELATE"    # 关联归档计划与当前活跃计划进行跨主线联合复盘归因


class FactCategory(str, Enum):
    """Layer M1 会话背景知识分类枚举。"""

    ENTITY_PROFILE = "ENTITY_PROFILE"          # 小区/站点/终端物理属性（如频段 4.9G/2.6G、64T64R、功率配置）
    SUBJECT_ASSERTION = "SUBJECT_ASSERTION"    # 测试对象同一性前提（如“所有 crnti 均为同一拉网终端重接入”）
    RADIO_TOPO_ENV = "RADIO_TOPO_ENV"          # 无线拓扑与外场环境（如共站同覆盖、拉远路线、高架遮挡）
    METRIC_SEMANTIC = "METRIC_SEMANTIC"        # 专家对字段口径或经验门限的补充说明
    SCOPE_CONSTRAINT = "SCOPE_CONSTRAINT"      # 会话级分析约束（如指定将某异常常数视为哨兵剔除）


class HypothesisStatus(str, Enum):
    """跨轮持久化因果假设状态枚举（兼容 causal_graph.py 并扩展 OPEN 初始态）。"""

    OPEN = "OPEN"                              # 待检验
    CONFIRMED = "CONFIRMED"                    # 已被量化证据确认
    PLAUSIBLE = "PLAUSIBLE"                    # 部分证据吻合，待物理背景或增量指标进一步收敛
    FALSIFIED = "FALSIFIED"                    # 已被表内证据明确证伪排除
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"    # 当前挂载数据源缺少关键检验列


# ---------------- Layer M1 Models ----------------


class DomainFact(BaseModel):
    """Layer M1 实体键控领域背景事实（支持 superseded_by 纠错审计链，严禁盲目物理覆盖）。"""

    fact_id: str = Field(default_factory=lambda: f"fact_{uuid.uuid4().hex[:8]}")
    fact_key: str = Field(
        default="",
        description="规范化唯一属性键 '{entity_type}:{entity_id}:{attribute}'，如 'cell:1_101:band'",
    )
    category: FactCategory = FactCategory.ENTITY_PROFILE
    entity_type: Literal["cell", "ue", "site", "dataset", "metric", "session"] = "cell"
    entity_id: str = "global"
    attribute: str
    value: str | int | float | bool | dict[str, Any] | list[Any]
    unit: str = ""
    display_text: str = Field(
        default="",
        description="供工作台 Context & Plan Strip 与 SSE 紧凑展示的短标签（如 '101=4.9GHz'）",
    )
    normalized_meta: dict[str, Any] = Field(
        default_factory=dict,
        description="结构化物理元数据（如 {'freq_ghz': 4.9, 'nr_band': 'n79'}）",
    )
    raw_statement: str = ""
    physical_implication: str = ""
    source: Literal["USER_DIALOG", "USER_UI_EDIT", "SESSION_META", "SYSTEM_INFERRED"] = "USER_DIALOG"
    source_turn_id: str | None = None
    confirmed_turn_ids: list[str] = Field(default_factory=list)
    status: Literal["ACTIVE", "SUPERSEDED", "RETRACTED"] = "ACTIVE"
    superseded_by: str | None = None
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)

    @field_validator("value", "normalized_meta", mode="before")
    @classmethod
    def _clean_fact_json(cls, v: Any) -> Any:
        return sanitize_json_value(v)

    @model_validator(mode="after")
    def _ensure_canonical_fields(self) -> DomainFact:
        if not self.fact_key.strip():
            self.fact_key = f"{self.entity_type}:{self.entity_id.strip()}:{self.attribute.strip()}"
        if not self.display_text.strip():
            if self.category == FactCategory.SUBJECT_ASSERTION:
                self.display_text = str(self.raw_statement or self.value)[:36]
            elif self.entity_type == "cell":
                short_cell = extract_cell_display_id(self.entity_id)
                val_s = f"{self.value}{self.unit}" if self.unit and not str(self.value).endswith(self.unit) else str(self.value)
                self.display_text = f"{short_cell}={val_s}"
            else:
                self.display_text = str(self.raw_statement or f"{self.entity_id}.{self.attribute}={self.value}")[:36]
        return self


def extract_cell_display_id(entity_id: str, raw_cell: str | None = None) -> str:
    """提取用于前端/报告展示的逻辑小区短标识（兼容真实 ETL `{logicCellId}_{l2PhyCellInst}` 如 `101_1` 与存量合成测试 `1_101`）。"""
    if raw_cell is not None:
        rc = str(raw_cell).strip()
        if rc and "_" not in rc:
            return rc
    eid = str(entity_id or "").strip()
    if "_" not in eid:
        return eid
    parts = eid.split("_")
    if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
        p0, p1 = parts[0], parts[1]
        # 仅在明显为旧版合成顺序 `{小物理实例号<=16}_{逻辑小区号>=10且位数更长}`（如 1_101, 2_302）时取 p1；
        # 其余全部遵循真实 ETL `time_align.py` 的 `{logicCellId}_{l2PhyCellInst}` 规范（如 101_1 -> 101, 302_2 -> 302）
        if len(p0) < len(p1) and int(p0) <= 16 and int(p1) >= 10:
            return p1
        return p0
    return eid


class MetricDefinitionNote(BaseModel):
    """Layer M1 会话内用户/专家补充的指标语义口径或自定义门限备忘。"""

    note_id: str = Field(default_factory=lambda: f"mnote_{uuid.uuid4().hex[:8]}")
    metric_name: str
    source_type: str = "l1_srs"
    note_kind: Literal["UNIT_OR_SCALE_HINT", "CUSTOM_THRESHOLD", "INTERPRETATION_RULE", "SENTINEL_NOTE"] = (
        "INTERPRETATION_RULE"
    )
    content: str
    structured_params: dict[str, Any] = Field(default_factory=dict)
    source_turn_id: str | None = None
    status: Literal["ACTIVE", "SUPERSEDED", "RETRACTED"] = "ACTIVE"
    superseded_by: str | None = None
    updated_at: str = Field(default_factory=_utc_now_iso)

    @field_validator("structured_params", mode="before")
    @classmethod
    def _clean_params(cls, v: Any) -> Any:
        return sanitize_json_value(v)


class BackgroundMemory(BaseModel):
    """Layer M1 会话级持久化背景知识库（跨 InvestigationPlan 话题切换全程保留）。"""

    domain_facts: list[DomainFact] = Field(default_factory=list)
    metric_definitions: list[MetricDefinitionNote] = Field(default_factory=list)
    entity_profiles: dict[str, dict[str, dict[str, Any]]] = Field(
        default_factory=dict,
        description="由 ACTIVE domain_facts 派生编译的快速视图: {entity_type: {entity_id: {attr: val, ...}}}",
    )
    scope_constraints: ScopeFilter = Field(
        default_factory=ScopeFilter,
        description="会话级全局过滤约束（如 exclude_values 哨兵剔除），与 sessions.active_scope_json 同步",
    )

    @model_validator(mode="after")
    def _sync_profiles_on_init(self) -> BackgroundMemory:
        if self.domain_facts and not self.entity_profiles:
            self.rebuild_entity_profiles()
        return self

    def active_facts(self) -> list[DomainFact]:
        return [f for f in self.domain_facts if f.status == "ACTIVE"]

    def active_metric_notes(self) -> list[MetricDefinitionNote]:
        return [n for n in self.metric_definitions if n.status == "ACTIVE"]

    def upsert_fact(self, incoming: DomainFact) -> tuple[DomainFact, Literal["INSERTED", "UNCHANGED", "SUPERSEDED"]]:
        """按 fact_key 执行幂等合并或链式纠错（绝不物理覆盖旧记录）。"""
        now = _utc_now_iso()
        canonical_key = incoming.fact_key.strip()
        superseded_any = False
        for existing in self.domain_facts:
            if existing.status == "ACTIVE" and existing.fact_key == canonical_key:
                if existing.value == incoming.value and existing.unit == incoming.unit:
                    existing.updated_at = now
                    if incoming.source_turn_id and incoming.source_turn_id not in existing.confirmed_turn_ids:
                        existing.confirmed_turn_ids.append(incoming.source_turn_id)
                    if incoming.normalized_meta:
                        existing.normalized_meta.update(incoming.normalized_meta)
                    self.rebuild_entity_profiles()
                    return existing, "UNCHANGED"
                existing.status = "SUPERSEDED"
                existing.superseded_by = incoming.fact_id
                existing.updated_at = now
                superseded_any = True

        incoming.status = "ACTIVE"
        incoming.updated_at = now
        if incoming.source_turn_id and incoming.source_turn_id not in incoming.confirmed_turn_ids:
            incoming.confirmed_turn_ids.append(incoming.source_turn_id)
        self.domain_facts.append(incoming)
        self.rebuild_entity_profiles()
        return incoming, ("SUPERSEDED" if superseded_any else "INSERTED")

    def upsert_metric_note(
        self, incoming: MetricDefinitionNote
    ) -> tuple[MetricDefinitionNote, Literal["INSERTED", "UNCHANGED", "SUPERSEDED"]]:
        """按 (metric_name, source_type, note_kind) 执行指标口径备忘的幂等合并或链式纠错。"""
        now = _utc_now_iso()
        superseded_any = False
        for existing in self.metric_definitions:
            if (
                existing.status == "ACTIVE"
                and existing.metric_name == incoming.metric_name
                and existing.source_type == incoming.source_type
                and existing.note_kind == incoming.note_kind
            ):
                if existing.content == incoming.content and existing.structured_params == incoming.structured_params:
                    existing.updated_at = now
                    return existing, "UNCHANGED"
                existing.status = "SUPERSEDED"
                existing.superseded_by = incoming.note_id
                existing.updated_at = now
                superseded_any = True
        incoming.status = "ACTIVE"
        incoming.updated_at = now
        self.metric_definitions.append(incoming)
        return incoming, ("SUPERSEDED" if superseded_any else "INSERTED")

    def retract_fact(self, fact_id: str) -> bool:
        for f in self.domain_facts:
            if f.fact_id == fact_id and f.status == "ACTIVE":
                f.status = "RETRACTED"
                f.updated_at = _utc_now_iso()
                self.rebuild_entity_profiles()
                return True
        return False

    def rebuild_entity_profiles(self) -> dict[str, dict[str, dict[str, Any]]]:
        profiles: dict[str, dict[str, dict[str, Any]]] = {}
        for f in self.active_facts():
            ent_bucket = profiles.setdefault(f.entity_type, {}).setdefault(f.entity_id, {})
            val_s = f"{f.value}{f.unit}" if f.unit and not str(f.value).endswith(f.unit) else f.value
            ent_bucket[f.attribute] = val_s
            for mk, mv in f.normalized_meta.items():
                ent_bucket[mk] = mv
        self.entity_profiles = profiles
        return profiles

    def compile_subject_assertion_summary(self) -> str | None:
        """向后兼容投影：将 ACTIVE 领域事实编译为紧凑单行摘要，同步回 sessions.subject_assertion。"""
        active = self.active_facts()
        if not active:
            return None
        return "；".join(f.display_text or str(f.raw_statement or f.value) for f in active)


# ---------------- Layer M2 & M3 Models ----------------


class EventAnchor(BaseModel):
    """持久化突变/异常事件锚点（消除每轮重读磁盘 summary.json 的开销）。"""

    event_id: str = Field(default_factory=lambda: f"ev_{uuid.uuid4().hex[:8]}")
    source_turn_id: str | None = None
    source_artifact_id: str | None = None
    metric: str
    cell_key: str | None = None
    peer_cell: str | None = None
    wall_time: str | None = None
    sfn: int | None = None
    radio_slot: int | None = None
    event_frame_seq: int | None = None
    value_before: float | int | None = None
    value_after: float | int | None = None
    step_delta: float | int | None = None
    pattern: str | None = None
    significance_score: float = 0.0
    expanded_wall_time_range: tuple[str | None, str | None] | None = None


class FocusFrame(BaseModel):
    """Layer M2 当前调查计划的单调焦点帧（受防退化不变量 I1/I2 严格保护）。"""

    stage: InvestigationStage = InvestigationStage.OBSERVE
    primary_intent: PrimaryIntent = PrimaryIntent.METRIC_OBSERVE
    secondary_intents: list[PrimaryIntent] = Field(default_factory=list)
    primary_grain: DrillLevel = DrillLevel.CELL
    matched_playbook_id: str | None = None
    target_metrics: list[str] = Field(default_factory=list)
    co_focus_metrics: list[str] = Field(default_factory=list)
    target_cells: list[str] = Field(default_factory=list)
    primary_cell: str | None = None
    peer_cell: str | None = None
    wall_time_range: tuple[str | None, str | None] | None = None
    time_range_source: Literal["explicit", "event_anchor", "inherited_plan", "brush", "none"] = "none"
    slot_range: tuple[int, int] | None = None
    rb_range: tuple[int, int] | None = None
    event_anchor: EventAnchor | None = None
    known_events: list[EventAnchor] = Field(default_factory=list)

    def to_effective_scope(self, global_constraints: ScopeFilter) -> ScopeFilter:
        """将 M1 会话级全局约束（如哨兵剔除）与 M2 当前焦点帧合并为工具执行态 ScopeFilter。"""
        scope_dict = global_constraints.model_dump()
        if self.target_cells and not scope_dict.get("cell_keys"):
            scope_dict["cell_keys"] = list(self.target_cells)
        if self.wall_time_range is not None:
            scope_dict["wall_time_range"] = self.wall_time_range
        if self.slot_range is not None:
            scope_dict["slot_range"] = self.slot_range
        if self.rb_range is not None:
            scope_dict["rb_range"] = self.rb_range
        return ScopeFilter.model_validate(scope_dict)


class PlanStep(BaseModel):
    """Layer M2 调查计划中的单步诊断任务项（跨轮持久化的 Todo Ledger）。"""

    step_id: str
    stage: InvestigationStage
    title: str
    required_evidence_types: list[EvidenceType] = Field(default_factory=list)
    status: Literal["PENDING", "IN_PROGRESS", "COMPLETED", "SKIPPED_REUSED", "BLOCKED"] = "PENDING"
    produced_artifact_ids: list[str] = Field(default_factory=list)
    reused_artifact_ids: list[str] = Field(default_factory=list)
    turn_id: str | None = None
    notes: str = ""


class PersistedHypothesis(BaseModel):
    """Layer M2 跨轮持久化的因果假设检验条目（衔接 ta_anomaly.yaml 与物理背景印证）。"""

    hypothesis_id: str
    causal_graph_id: str | None = None
    title: str
    mechanism_brief: str = ""
    status: HypothesisStatus = HypothesisStatus.OPEN
    confidence_score: float = Field(default=0.0, ge=0.0, le=1.0)
    supporting_evidence: list[dict[str, Any]] = Field(default_factory=list)
    falsifying_evidence: list[dict[str, Any]] = Field(default_factory=list)
    physics_alignment_notes: list[str] = Field(default_factory=list)
    pending_checks: list[str] = Field(default_factory=list)
    engineering_next_steps: list[str] = Field(default_factory=list)
    scope_hash: str = ""
    mount_config_hash: str = ""
    is_stale: bool = False
    last_updated_turn_id: str | None = None

    @field_validator("supporting_evidence", "falsifying_evidence", mode="before")
    @classmethod
    def _clean_ev_lists(cls, v: Any) -> Any:
        cleaned = sanitize_json_value(v)
        if isinstance(cleaned, list):
            return [item if isinstance(item, dict) else {"summary": str(item)} for item in cleaned]
        return cleaned


class ArtifactIndexEntry(BaseModel):
    """Layer M2 轻量级跨轮产物索引项（携带 scope_hash、covered_metrics 与核心可引用指标摘要，支撑 Tier-0/Tier-1 复用判定）。"""

    artifact_id: str
    turn_id: str = ""
    created_turn_id: str = ""
    tool_name: str
    op: str = ""
    evidence_type: EvidenceType
    grain: DrillLevel = DrillLevel.CELL
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"
    dataset_ids: list[str] = Field(default_factory=list)
    mount_config_hash: str = ""
    scope_hash: str = ""
    query_fingerprint: str = ""
    semantic_fingerprint: str = ""
    covered_metrics: list[str] = Field(default_factory=list)
    metrics_covered: list[str] = Field(default_factory=list)
    cells_covered: list[str] = Field(default_factory=list)
    wall_time_range: tuple[str | None, str | None] | None = None
    row_count: int = 0
    brief_highlights: str = ""
    key_metrics_digest: dict[str, float | int | str | None] = Field(default_factory=dict)
    summary_json_path: str = ""
    chart_spec_path: str | None = None
    reusable: bool = True
    stale_reason: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)

    @field_validator("key_metrics_digest", mode="before")
    @classmethod
    def _clean_digest(cls, v: Any) -> Any:
        return sanitize_json_value(v)

    @model_validator(mode="after")
    def _sync_aliases(self) -> ArtifactIndexEntry:
        if self.created_turn_id and not self.turn_id:
            self.turn_id = self.created_turn_id
        elif self.turn_id and not self.created_turn_id:
            self.created_turn_id = self.turn_id

        merged_metrics: list[str] = []
        seen: set[str] = set()
        for m in list(self.covered_metrics) + list(self.metrics_covered):
            ms = str(m).strip()
            if ms and ms not in seen:
                seen.add(ms)
                merged_metrics.append(ms)
        self.covered_metrics = list(merged_metrics)
        self.metrics_covered = list(merged_metrics)
        return self


class ContrastAnchor(BaseModel):
    """BesaMaster v7.1 标准对比锚点：锁定 [W_ref, W_anom, t0] 供跨层拆解、开关伴随扫描与跨轮无损继承。"""

    anchor_id: str = Field(default_factory=lambda: f"anc_{uuid.uuid4().hex[:8]}")
    cell_keys: list[str] = Field(default_factory=list)
    crntis: list[int] = Field(default_factory=list)
    ambrs: list[str] = Field(default_factory=list)
    ref_ts_ms: tuple[float, float]
    anom_ts_ms: tuple[float, float]
    changepoint_ts_ms: float | None = None
    changepoint_wall_hms: str | None = None
    changepoint_sfn_slot: str | None = None
    ref_wall_range: tuple[str | None, str | None] | None = None
    anom_wall_range: tuple[str | None, str | None] | None = None
    trigger_metric: str | None = None


class CohortRecipe(BaseModel):
    """BesaMaster v7.2 OPT-09 会话级零拷贝动态焦点子集配方（支持跨步/跨轮无漂移继承与正交归档重激活）。"""

    cohort_id: str = Field(default_factory=lambda: f"coh_{uuid.uuid4().hex[:8]}")
    base_view: str = "v_l1_srs_valid"
    where_sql: str = "TRUE"
    anchor_window: tuple[float, float] | None = None
    key_grain: str = "record"
    label: str = ""
    row_count: int | None = None
    parent_cohort_id: str | None = None
    narrowing_history: list[str] = Field(default_factory=list)


class HypothesisLedger(BaseModel):
    """BesaMaster v7.2 OPT-10 跨轮结构化假设演进账本（替代 220 字截断文本摘要，防止重复查证已排除分支）。"""

    confirmed_chain: list[str] = Field(default_factory=list)
    ruled_out_branches: list[str] = Field(default_factory=list)
    open_questions: list[str] = Field(default_factory=list)


class InvestigationPlan(BaseModel):
    """Layer M2 / M3 单个完整诊断问题的工作计划聚合根（支持 FocusState 2.5、动态子集配方与结构化假设账本）。"""

    plan_id: str = Field(default_factory=lambda: f"plan_{uuid.uuid4().hex[:10]}")
    session_id: str
    title: str = ""
    topic_signature: str = Field(
        default="",
        description="归一化话题签名（如 'taValue@1_101,2_302' 或 'feature:SPF'），用于 M3 归档计划自动匹配重激活",
    )
    problem_statement: str
    root_question: str
    status: Literal["ACTIVE", "PAUSED", "COMPLETED", "ABANDONED"] = "ACTIVE"
    focus: FocusFrame = Field(default_factory=FocusFrame)
    # FocusState 2.5 跨轮强类型寄存器（纯 JSON 兼容，满足 strict msgpack 零 stderr）
    locked_arms: dict[str, str] = Field(default_factory=dict)
    active_contrast_anchor: ContrastAnchor | None = None
    active_cohort_recipe: CohortRecipe | None = None
    structured_hypothesis_ledger: HypothesisLedger = Field(default_factory=HypothesisLedger)
    active_sub_entities: dict[str, Any] = Field(default_factory=dict)
    verified_stage_ledger: list[dict[str, Any]] = Field(default_factory=list)
    plan_steps: list[PlanStep] = Field(default_factory=list)
    hypothesis_ledger: list[PersistedHypothesis] = Field(default_factory=list)
    artifact_index: list[ArtifactIndexEntry] = Field(default_factory=list)
    key_conclusions: list[str] = Field(default_factory=list)
    conclusion_digest: str = ""
    linked_plan_ids: list[str] = Field(default_factory=list)
    turn_ids: list[str] = Field(default_factory=list)
    created_at_turn_id: str | None = None
    updated_at_turn_id: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)

    @model_validator(mode="after")
    def _ensure_title(self) -> InvestigationPlan:
        if not self.title.strip():
            self.title = (self.problem_statement or self.root_question)[:72]
        return self

    def find_reusable_artifacts(
        self,
        *,
        scope_hash: str | None = None,
        mount_config_hash: str | None = None,
        evidence_types: set[EvidenceType] | None = None,
        required_metrics: set[str] | None = None,
    ) -> list[ArtifactIndexEntry]:
        """按严格作用域与挂载一致性检索可直接零重算复用的历史产物。"""
        hits: list[ArtifactIndexEntry] = []
        for entry in self.artifact_index:
            if not entry.reusable:
                continue
            if mount_config_hash is not None and entry.mount_config_hash != mount_config_hash:
                continue
            if scope_hash is not None and entry.scope_hash != scope_hash:
                continue
            if evidence_types is not None and entry.evidence_type not in evidence_types:
                continue
            if required_metrics is not None:
                covered = set(entry.covered_metrics or entry.metrics_covered)
                if not required_metrics.issubset(covered):
                    continue
            hits.append(entry)
        return hits

    def covered_metrics_in_scope(
        self,
        *,
        scope_hash: str | None = None,
        mount_config_hash: str | None = None,
    ) -> set[str]:
        """汇总当前有效可复用产物已覆盖的指标集，供 Tier-1 REUSE_PLUS_DELTA 差集计算。"""
        covered: set[str] = set()
        for entry in self.find_reusable_artifacts(scope_hash=scope_hash, mount_config_hash=mount_config_hash):
            covered.update(entry.covered_metrics)
            covered.update(entry.metrics_covered)
        return covered


class SessionWorkingMemory(BaseModel):
    """单会话四层工作记忆总容器（M1 BackgroundMemory + M2 ActiveInvestigationPlan + M3 ArchivedPlans）。"""

    schema_version: str = "working_memory.v6.2"
    session_id: str
    memory_version: int = 0
    mount_config_hash: str = ""
    last_valid_turn_id: str | None = None
    background: BackgroundMemory = Field(default_factory=BackgroundMemory)
    active_plan: InvestigationPlan | None = None
    archived_plans: list[InvestigationPlan] = Field(default_factory=list)
    updated_at: str = Field(default_factory=_utc_now_iso)

    def mark_mount_drift(self, new_mount_hash: str) -> int:
        """当参算数据集增减或 role_arm 变更时，保留 M1 背景事实与计划框架，但将旧挂载产物与假设标为 stale（不变量 I4）。"""
        if not self.mount_config_hash or self.mount_config_hash == new_mount_hash:
            self.mount_config_hash = new_mount_hash
            return 0
        staled = 0
        plans = ([self.active_plan] if self.active_plan else []) + list(self.archived_plans)
        for p in plans:
            for art in p.artifact_index:
                if art.mount_config_hash != new_mount_hash and art.reusable:
                    art.reusable = False
                    art.stale_reason = f"mount_config_changed:{art.mount_config_hash}->{new_mount_hash}"
                    staled += 1
            for hyp in p.hypothesis_ledger:
                if hyp.mount_config_hash and hyp.mount_config_hash != new_mount_hash:
                    hyp.is_stale = True
        self.mount_config_hash = new_mount_hash
        return staled

    def to_legacy_inherited_context(self) -> InheritedSessionContext:
        """生成 100% 兼容 v6.1 AnalysisContext.inherited_context 的桥接视图（同时填满原空置的假设与产物索引）。"""
        ap = self.active_plan
        refuted = [
            RefutedHypothesis(
                hypothesis=f"{h.hypothesis_id}: {h.title}",
                artifact_id=str((h.falsifying_evidence[0].get("artifact_id") if h.falsifying_evidence else "") or ""),
                evidence_brief=str((h.falsifying_evidence[0].get("summary") if h.falsifying_evidence else "") or ""),
                scope_hash=h.scope_hash,
                is_stale=h.is_stale,
            )
            for h in (ap.hypothesis_ledger if ap else [])
            if h.status == HypothesisStatus.FALSIFIED
        ]
        avail_arts = [
            {
                "artifact_id": a.artifact_id,
                "evidence_type": a.evidence_type.value,
                "scope_hash": a.scope_hash,
                "highlights": a.brief_highlights[:180],
            }
            for a in (ap.artifact_index if ap else [])
            if a.reusable
        ]
        known_evs = [e.model_dump() for e in (ap.focus.known_events if ap else [])]
        return InheritedSessionContext(
            parent_analysis_id=self.last_valid_turn_id,
            root_question=ap.root_question if ap else "",
            subject_assertion=self.background.compile_subject_assertion_summary(),
            active_metrics=list(ap.focus.target_metrics) if ap else [],
            active_intent=ap.focus.primary_intent if ap else None,
            active_time_range=ap.focus.wall_time_range if ap else None,
            known_events=known_evs,
            stacked_history=[],
            inherited_conclusions=list(ap.key_conclusions[-4:]) if ap else [],
            refuted_hypotheses=refuted,
            available_artifact_index=avail_arts,
        )


# ---------------- Node 1 Structured Input Interpretation Contract ----------------


class FocusDelta(BaseModel):
    """用户输入解析出的焦点增量（注意：None 代表‘本轮未提及/保持继承’，绝不代表清空！）。"""

    proposed_stage: InvestigationStage | None = None
    target_metrics_add: list[str] = Field(default_factory=list)
    target_metrics_replace: list[str] | None = None
    target_cells: list[str] | None = None
    primary_cell: str | None = None
    peer_cell: str | None = None
    wall_time_range: tuple[str | None, str | None] | None = None
    time_range_source: Literal["explicit", "event_anchor", "inherited_plan", "brush", "none"] = "none"
    slot_range: tuple[int, int] | None = None
    rb_range: tuple[int, int] | None = None
    resolved_event_anchor: EventAnchor | None = None
    start_grain: DrillLevel | None = None


class InputInterpretationResult(BaseModel):
    """Node 1 interpret_and_update_plan（在线 LLM 解释器与离线确定性规划器共用）的标准输出契约。"""

    raw_question: str
    utterance_kind: Literal[
        "QUESTION",                 # 纯分析提问（如 T1, T2, T3）
        "DECLARATIVE_FACT",         # 纯背景事实陈述（如 T4: "101是4.9G小区，302是2.6G小区"）
        "MIXED_FACT_AND_QUESTION",  # 陈述事实同时附带新追问（如 "101是4.9G，那它的路损比302高多少？"）
        "CONTROL_ONLY",             # 纯会话控制指令（如 "把 taValue=32767 当作哨兵剔除"）
        "CLARIFICATION_REPLY",      # HITL 澄清恢复回答
    ] = "QUESTION"
    plan_action: PlanAction
    target_plan_id: str | None = Field(
        default=None,
        description="当 plan_action == INIT_OR_SWITCH_PLAN 且命中 M3 ArchivedPlans 时指向待重激活的 plan_id",
    )
    linked_plan_ids: list[str] = Field(
        default_factory=list,
        description="当 plan_action == CROSS_PLAN_CORRELATE 或引用归档计划联合分析时关联的历史 plan_id 列表",
    )
    updated_problem_statement: str | None = None
    facts_to_upsert: list[DomainFact] = Field(default_factory=list)
    metric_notes_to_upsert: list[MetricDefinitionNote] = Field(default_factory=list)
    control_actions: list[dict[str, Any]] = Field(default_factory=list)
    focus_updates: FocusDelta = Field(default_factory=FocusDelta)
    delta_verification_metrics: list[str] = Field(
        default_factory=list,
        description="SUPPLEMENT_FACTS 时如需额外补查 CSV 列予以佐证的目标指标；若既有 ArtifactIndex 已覆盖则为空",
    )
    explicit_reset_dims: list[
        Literal["wall_time_range", "slot_range", "rb_range", "target_cells", "event_anchor", "all"]
    ] = Field(default_factory=list)
    candidate_intent: PrimaryIntent | None = None
    secondary_intents: list[PrimaryIntent] = Field(default_factory=list)
    dataset_bindings: dict[str, str] = Field(default_factory=dict)
    time_parse_note: str | None = None
    unparsed_time_warning: str | None = None
    needs_clarification: bool = False
    clarification_prompt: str | None = None
    clarification_options: list[dict[str, str]] = Field(default_factory=list)
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    interpreter_source: Literal["llm", "offline_rule", "pre_redline"] = "llm"
    redline_overrides: list[str] = Field(default_factory=list)
    reasoning: str = ""


# ============================================================================
# BesaMaster v7.0-Lean: Unified Investigator Conclusion Proposal Contract
# ============================================================================


class ConclusionProposal(BaseModel):
    """investigator_agent 收口时提交给 Node 4 anti_bias_gate 的结构化提案（v7.2 查-思-写一体单脑契约）。"""

    conclusion_kind: ConclusionKind = ConclusionKind.DESCRIPTIVE_OBSERVATION
    summary_points: list[str] = Field(default_factory=list)
    premise_verdicts: list[PremiseVerdict] = Field(default_factory=list)
    memory_facts_to_upsert: list[DomainFact] = Field(default_factory=list)
    next_mining_leads: list[dict[str, str]] = Field(default_factory=list)
    # v7.2 OPT-04: 结构化四段因果诊断骨架 + 查思写一体草稿（默认空，100% 向下兼容）
    phenomenon_and_scope: str = ""
    causal_chain_steps: list[str] = Field(default_factory=list)
    eliminated_hypotheses: list[str] = Field(default_factory=list)
    companion_leads_and_boundary: str = ""
    draft_report_markdown: str = ""
    draft_chat_summary: str = ""


class TurnMetrics(BaseModel):
    """v7.2 单轮遥测指标契约（拆分 investigator_llm_calls 与 synthesizer_repair_llm_calls）。"""

    total_steps: int = 0
    reused_artifact_cnt: int = 0
    cache_hits: int = 0
    gate_loopbacks: int = 0
    verifier_repairs: int = 0
    llm_calls: int = 0
    investigator_llm_calls: int = 0
    synthesizer_repair_llm_calls: int = 0
    synthesizer_direct_finalize: bool = False
    surgical_degradation_applied: bool = False
    llm_tokens_in: int = 0
    llm_tokens_out: int = 0
    prompt_cache_hit_tokens: int = 0
    effort_tier: str = "STANDARD"
    execution_track: str = "v70_codeagent"
    latency_ms: float = 0.0


