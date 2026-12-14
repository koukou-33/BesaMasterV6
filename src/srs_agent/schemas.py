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

from pydantic import BaseModel, Field, field_validator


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


class ClaimableMetric(BaseModel):
    """工具产物预展开的可引用原子指标项（消除 LLM 在折叠上下文后盲猜 JSONPath 与心算差值）。"""

    metric_path: str
    value: float | int | str | None
    unit: str = ""
    label: str = ""
    is_exact_ratio: bool = False
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"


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

    @field_validator("data", mode="before")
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
    verified_claims: list[VerifiedClaim] = Field(default_factory=list)
    boundary_and_gaps: list[str] = Field(default_factory=list)
    code_handoff_payload: CodeHandoffPayload | None = None
    suggested_expert_actions: list[str] = Field(default_factory=list)
    rendered_markdown: str = ""
