"""LangGraph 五节点有状态环图核心节点与条件边路由实现（v6.2）。

五节点闭环架构：
- Node 1 (`interpret_and_update_plan_node`)：前置红线 RL-1~RL-4 + 在线 LLM 解释器/离线规划器 + 更新 M1/M2/M3 + 后置红线 RL-5/RL-6
- Node 2 (`harness_planner_node`)：四段式 ContextAssembler + Tier-0/1/2 三档产物复用 + 跨计划关联 + 原生 interrupt() HITL 挂起恢复
- Node 3 (`execute_tools_node`)：前置 window_slots 变焦感知判重 + RAM 缓存记账 + DuckDB <50ms 强中断 + 假设账本/变点写回
- Node 4 (`closure_gate_node`)：0-LLM 五维确定性环路验收（PASS / LOOPBACK_TO_PLANNER / BUDGET_FREEZE）
- Node 5 (`synthesize_and_verify_node`)：全意图双层受控 {{claim:id}} 合成 + RF 频段/事实复合豁免 + <=2 轮自修复环
"""

from __future__ import annotations

from collections.abc import Callable
import contextvars
import datetime as dt
import hashlib
from pathlib import Path
import re
import time
from typing import Any, Literal

import duckdb
from langgraph.config import get_stream_writer
from langgraph.types import interrupt

from ..cancel import get_active_cancel_token
from ..data.duckdb_session import _SCHEMA_CACHE, bind_primary_metric_view, open_session_duckdb
from ..data.header_norm import sql_ident
from ..data.waveform import extract_causal_coupling_series
from ..knowledge.causal_graph import find_causal_graph_for_metric
from ..knowledge.playbook import PlaybookLibrary
from ..llm.client import InternalLLMClient
from ..logging_ctx import bind_log_context, get_turn_llm_usage
from ..reporting.renderer import render_final_report_markdown
from ..reporting.templates_by_intent import sanitize_chat_summary_text
from ..schemas import (
    AnalysisContext,
    AnalyzeSeriesOp,
    ArtifactRef,
    BudgetConfig,
    ChartType,
    ComputeStatsOp,
    DatasetAsset,
    DrillLevel,
    EvidenceType,
    FinalReport,
    GoalItem,
    HypothesisStatus,
    InputInterpretationResult,
    IntentParseResult,
    PlanAction,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
    compute_scope_hash,
)
from ..tools.analyze_series import run_analyze_series
from ..tools.compute_stats import run_compute_stats
from ..tools.drilldown_and_sql import run_explain_result, run_safe_sql_tool
from ..tools.inspect_schema import run_inspect_schema
from ..tools.joint_analysis import run_joint_ambr_analysis
from ..tools.registry import ToolRuntime, compute_zoom_invariant_semantic_fingerprint
from ..tools.render_chart import render_causal_coupling_chart, run_render_chart
from ..tools.search_knowledge import run_search_knowledge
from .context_assembler import ContextAssembler
from .gate import (
    SemanticDedupGuard,
    estimate_effective_window_slots,
    evaluate_cyclic_closure_gate,
)
from .input_interpreter import interpret_input_online_or_offline
from .memory import (
    _upsert_causal_evaluation_into_ledger,
    _upsert_known_event,
    apply_interpretation_to_memory,
    artifact_to_index_entry,
    collect_reusable_artifacts,
    compute_uncovered_verification_metrics,
    get_linked_plans,
    refresh_hypothesis_physics_alignment,
    sync_legacy_subject_assertion_into_memory,
)
from .redlines import enforce_rl6_monotonic_focus_lock
from .state import AgentGraphState, PlannedToolCall, PlannerDecision
from .synthesizer import MAX_VERIFIER_REPAIRS, run_synthesis_superstep

EventCallback = Callable[[str, dict[str, Any]], None]

_CTX_TURN_EVENT_CALLBACK: contextvars.ContextVar[EventCallback | None] = contextvars.ContextVar(
    "turn_event_callback",
    default=None,
)

# 进程内轻量数据集物理元数据缓存：fingerprint -> (known_cells, l1_columns, total_slots)
_DATASET_PHYSICAL_META_CACHE: dict[str, tuple[list[str], set[str], int]] = {}


def bind_turn_event_callback(
    cb: EventCallback | None,
) -> contextvars.Token[EventCallback | None]:
    return _CTX_TURN_EVENT_CALLBACK.set(cb)


def reset_turn_event_callback(
    token: contextvars.Token[EventCallback | None],
) -> None:
    _CTX_TURN_EVENT_CALLBACK.reset(token)


def emit_turn_event(
    event_name: str,
    state: AgentGraphState | dict[str, Any],
    *,
    node: str,
    step_no: int = 0,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """同时向 LangGraph custom stream writer 与调用方 event_callback 发射标准实时事件信封。"""
    started = float(state.get("started_at_monotonic") or time.perf_counter())
    envelope: dict[str, Any] = {
        "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
        "analysis_id": str(state.get("analysis_id") or ""),
        "session_id": str(state.get("session_id") or ""),
        "node": node,
        "step_no": int(step_no),
        "elapsed_ms": round(max(0.0, (time.perf_counter() - started) * 1000.0), 2),
        **payload,
    }
    try:
        writer = get_stream_writer()
        writer({"event": event_name, "data": envelope})
    except Exception:
        pass

    cb = _CTX_TURN_EVENT_CALLBACK.get()
    if cb is not None:
        try:
            cb(event_name, envelope)
        except Exception:
            pass
    return envelope


def get_cached_dataset_physical_meta(
    rt: ToolRuntime,
    dataset_ids: list[str],
) -> tuple[list[str], set[str], int]:
    """O(1) 进程内缓存获取挂载数据集的 (known_cells, active_columns, total_slots)；
    优先读取 L1 SRS，纯 L2 537 会话自动回退读取 L2 537 Parquet；在后续轮次直接命中内存字典。
    """
    parquet_paths: list[str] = []
    for did in dataset_ids:
        for sf in rt.db.get_source_files(did, source_type="l1_srs"):
            if sf.get("status") == "READY" and sf.get("main_parquet"):
                mp = str(sf["main_parquet"])
                if Path(mp).is_file():
                    parquet_paths.append(mp)

    if not parquet_paths:
        for did in dataset_ids:
            for sf in rt.db.get_source_files(did, source_type="l2_537"):
                if sf.get("status") == "READY" and sf.get("main_parquet"):
                    mp = str(sf["main_parquet"])
                    if Path(mp).is_file():
                        parquet_paths.append(mp)

    if not parquet_paths:
        return [], set(), 0

    cache_key = hashlib.sha1("|".join(sorted(parquet_paths)).encode("utf-8")).hexdigest()[:16]
    hit = _DATASET_PHYSICAL_META_CACHE.get(cache_key)
    if hit is not None:
        return list(hit[0]), set(hit[1]), int(hit[2])

    escaped = ["'" + p.replace("\\", "/").replace("'", "''") + "'" for p in parquet_paths]
    plist_sql = "[" + ", ".join(escaped) + "]"
    cols: list[str] = []
    cells: list[str] = []
    total_slots = 0
    try:
        with duckdb.connect(":memory:") as con:
            cached_cols = _SCHEMA_CACHE.get(cache_key)
            if cached_cols is not None:
                cols = list(cached_cols)
            else:
                desc_rows = con.execute(
                    f"DESCRIBE SELECT * FROM read_parquet({plist_sql}, union_by_name=true) LIMIT 0"
                ).fetchall()
                cols = [str(r[0]) for r in desc_rows]
                _SCHEMA_CACHE[cache_key] = cols

            col_set = set(cols)
            if "cell_key" in col_set:
                c_rows = con.execute(
                    f"SELECT DISTINCT cell_key FROM read_parquet({plist_sql}, union_by_name=true) "
                    "WHERE cell_key IS NOT NULL ORDER BY cell_key LIMIT 32"
                ).fetchall()
                cells = [str(r[0]) for r in c_rows if r[0]]
            if "radio_slot" in col_set:
                s_row = con.execute(
                    f"SELECT MIN(radio_slot), MAX(radio_slot) FROM read_parquet({plist_sql}, union_by_name=true)"
                ).fetchone()
                if s_row and s_row[0] is not None and s_row[1] is not None:
                    total_slots = max(1, int(s_row[1]) - int(s_row[0]))
    except Exception:
        pass

    res = (cells, set(cols), total_slots)
    _DATASET_PHYSICAL_META_CACHE[cache_key] = res
    return list(cells), set(cols), total_slots


def build_execution_scope(
    *,
    memory: SessionWorkingMemory,
    base_session_scope: ScopeFilter,
    scope_override: ScopeFilter | None,
    intent: IntentParseResult,
) -> ScopeFilter:
    """构建确定性工具执行 ScopeFilter：
    融合会话全局约束（如 exclude_values 哨兵剔除）、M2 FocusFrame 时间/时隙/RB 焦点与本轮显式 scope_override；
    保持跨小区对比时 cell_keys 不被单边截断，确保双小区 DiD 完整可见且 T3->T4->T6 scope_hash 100% 恒定。
    """
    merged = base_session_scope.model_dump()
    for fld, vals in memory.background.scope_constraints.exclude_values.items():
        cur_vals = list(merged.get("exclude_values", {}).get(fld, []))
        for v in vals:
            if v not in cur_vals:
                cur_vals.append(v)
        merged.setdefault("exclude_values", {})[fld] = cur_vals

    if memory.active_plan is not None:
        f = memory.active_plan.focus
        if f.wall_time_range is not None and not intent.unparsed_time_warning:
            merged["wall_time_range"] = f.wall_time_range
        if f.slot_range is not None:
            merged["slot_range"] = f.slot_range
        if f.rb_range is not None:
            merged["rb_range"] = f.rb_range

    if intent.detected_time_range is not None and merged.get("wall_time_range") is None:
        merged["wall_time_range"] = intent.detected_time_range

    if scope_override is not None:
        for k, v in scope_override.model_dump(exclude_defaults=True).items():
            merged[k] = v

    return ScopeFilter.model_validate(merged)


def resolve_target_dataset_ids(
    intent: IntentParseResult,
    mounts: list[SessionDatasetMount],
) -> list[str]:
    b = intent.dataset_bindings
    if "A" in b and "B" in b:
        return [b["A"], b["B"]]
    if b:
        return list(b.values())
    return [m.dataset_id for m in mounts if m.enabled]


def resolve_target_metrics(
    rt: ToolRuntime,
    question: str,
    intent: IntentParseResult,
    memory: SessionWorkingMemory,
    *,
    datasets: list[DatasetAsset] | None = None,
    available_cols: set[str] | None = None,
) -> list[str]:
    if intent.target_metrics:
        if available_cols:
            # 将通用别名列对齐至实际存在列（如 schRank vs schedRank / instBfSinrGain[0]）
            aligned = rt.catalog.extract_metrics_for_datasets(
                question, datasets, available_cols=available_cols
            )
            if aligned and not any(m in available_cols for m in intent.target_metrics):
                intent.target_metrics = list(aligned)
                return aligned
        return list(intent.target_metrics)
    found = rt.catalog.extract_metrics_for_datasets(
        question, datasets, available_cols=available_cols
    )
    if found:
        intent.target_metrics = list(found)
        return found
    if memory.active_plan and memory.active_plan.focus.target_metrics:
        intent.target_metrics = list(memory.active_plan.focus.target_metrics)
        intent.inherited_from_context = True
        return list(memory.active_plan.focus.target_metrics)
    has_l1 = any("l1_srs" in (d.source_types or []) for d in (datasets or []))
    has_l2 = any("l2_537" in (d.source_types or []) for d in (datasets or []))
    if has_l2 and not has_l1:
        l2_cands = [
            c
            for c in ("schRank", "schedRank", "bler", "harqNackFlag", "tb0SchMcs", "dlMcs", "allocRbNum")
            if (available_cols is None or c in available_cols)
        ]
        if l2_cands:
            return l2_cands[:3]
    return ["usrRsrp", "srsUeNiDb", "preSinr"]


def _build_l2_rank_error_cross_sql(
    avail_cols: set[str],
    question: str,
) -> tuple[str, str]:
    """为纯 L2 537 条件交叉查询（如 '调度rank高(>1)，误码也高'）构造安全只读 SQL（IB-08）。"""
    rank_col = next((c for c in ("schRank", "schedRank", "suRank") if c in avail_cols), None)
    bler_col = next((c for c in ("bler", "dlBler", "tb0Bler", "ulBler", "iBler") if c in avail_cols), None)
    nack_col = next((c for c in ("harqNackFlag", "tb0AckNack") if c in avail_cols), None)
    err_col = "schErrCode" if "schErrCode" in avail_cols else None

    m_thr = re.search(r"[>＞]\s*(\d+)", question)
    rank_thr = int(m_thr.group(1)) if m_thr else 1

    if not rank_col:
        return (
            "SELECT cell_key, COUNT(*) AS cnt FROM v_l2_537_valid GROUP BY cell_key LIMIT 20",
            "L2 537 小区样本盘点",
        )

    rq = sql_ident(rank_col)
    agg_exprs = [
        "COUNT(*) AS total_cnt",
        f"ROUND(AVG(TRY_CAST({rq} AS DOUBLE)), 3) AS avg_rank",
    ]
    if bler_col:
        bq = sql_ident(bler_col)
        agg_exprs.extend(
            [
                f"ROUND(AVG(TRY_CAST({bq} AS DOUBLE)), 4) AS avg_bler",
                f"ROUND(QUANTILE_CONT(TRY_CAST({bq} AS DOUBLE), 0.50), 4) AS p50_bler",
                f"ROUND(QUANTILE_CONT(TRY_CAST({bq} AS DOUBLE), 0.95), 4) AS p95_bler",
                f"SUM(CASE WHEN TRY_CAST({bq} AS DOUBLE) > (CASE WHEN (SELECT MAX(TRY_CAST({bq} AS DOUBLE)) FROM v_l2_537_valid) > 1.5 THEN 10.0 ELSE 0.1 END) THEN 1 ELSE 0 END) AS high_bler_cnt",
                f"ROUND(100.0 * AVG(CASE WHEN TRY_CAST({bq} AS DOUBLE) > (CASE WHEN (SELECT MAX(TRY_CAST({bq} AS DOUBLE)) FROM v_l2_537_valid) > 1.5 THEN 10.0 ELSE 0.1 END) THEN 1.0 ELSE 0.0 END), 2) AS high_bler_pct",
            ]
        )
    if nack_col:
        nq = sql_ident(nack_col)
        nack_cond = (
            f"(TRY_CAST({nq} AS DOUBLE) > 0 "
            f"OR UPPER(TRIM(CAST({nq} AS VARCHAR))) IN ('NACK', 'NAK', 'ERR', 'FAIL', 'TRUE'))"
        )
        agg_exprs.extend(
            [
                f"SUM(CASE WHEN {nack_cond} THEN 1 ELSE 0 END) AS nack_cnt",
                f"ROUND(100.0 * AVG(CASE WHEN {nack_cond} THEN 1.0 ELSE 0.0 END), 2) AS nack_pct",
            ]
        )
    if err_col:
        eq = sql_ident(err_col)
        agg_exprs.extend(
            [
                f"SUM(CASE WHEN {eq} IS NOT NULL AND TRIM(CAST({eq} AS VARCHAR)) NOT IN ('0', '0x0', '0X0', '') THEN 1 ELSE 0 END) AS err_code_cnt",
                f"ROUND(100.0 * AVG(CASE WHEN {eq} IS NOT NULL AND TRIM(CAST({eq} AS VARCHAR)) NOT IN ('0', '0x0', '0X0', '') THEN 1.0 ELSE 0.0 END), 2) AS err_code_pct",
            ]
        )

    sql = (
        f"SELECT CASE WHEN TRY_CAST({rq} AS DOUBLE) > {rank_thr} THEN 'rank>{rank_thr}(高Rank)' "
        f"ELSE 'rank<={rank_thr}(低Rank)' END AS rank_group, "
        f"{', '.join(agg_exprs)} "
        f"FROM v_l2_537_valid WHERE {rq} IS NOT NULL GROUP BY rank_group ORDER BY rank_group"
    )
    purpose = f"L2 537 调度 {rank_col}>{rank_thr} 与误码/BLER/NACK 分组交叉对比"
    return sql, purpose


def _format_ui_focus_summary(memory: SessionWorkingMemory) -> str:
    if memory.active_plan is None:
        return "全局范围"
    f = memory.active_plan.focus
    parts: list[str] = []
    if f.target_metrics:
        parts.append("/".join(f.target_metrics[:3]))
    if f.wall_time_range and (f.wall_time_range[0] or f.wall_time_range[1]):
        parts.append(f"{f.wall_time_range[0] or '起点'}~{f.wall_time_range[1] or '终点'}")
    elif f.slot_range:
        parts.append(f"slot {f.slot_range[0]}~{f.slot_range[1]}")
    if f.event_anchor and f.event_anchor.sfn is not None:
        parts.append(f"SFN {f.event_anchor.sfn}")
    stage_zh = {
        "OBSERVE": "全局观测",
        "LOCALIZE": "异常定位",
        "CAUSAL_DEEP_DIVE": "因果深挖",
        "HYPOTHESIS_REFINEMENT": "假设精炼",
    }
    parts.append(stage_zh.get(f.stage.value, f.stage.value))
    return " · ".join(parts)


def _build_plan_updated_payload(memory: SessionWorkingMemory, plan_action: str) -> dict[str, Any]:
    plan = memory.active_plan
    if plan is None:
        return {}
    done_steps = sum(1 for s in plan.plan_steps if s.status in ("COMPLETED", "SKIPPED_REUSED"))
    cur_title = plan.plan_steps[-1].title if plan.plan_steps else plan.problem_statement
    hyp_counts = {st.value: 0 for st in HypothesisStatus}
    for h in plan.hypothesis_ledger:
        hyp_counts[h.status.value] = hyp_counts.get(h.status.value, 0) + 1
    return {
        "plan_id": plan.plan_id,
        "plan_action": plan_action,
        "problem_statement": plan.problem_statement,
        "focus": plan.focus.model_dump(mode="json"),
        "linked_plan_ids": list(plan.linked_plan_ids),
        "steps_progress": {
            "completed": done_steps,
            "total": len(plan.plan_steps),
            "current_title": cur_title,
        },
        "hypothesis_counts": hyp_counts,
        "ui_focus_summary": _format_ui_focus_summary(memory),
    }


def _evidence_to_planned_call(
    *,
    call_id: str,
    ev: EvidenceType,
    question: str,
    intent: IntentParseResult,
    ds_ids: list[str],
    metrics: list[str],
    scope: ScopeFilter,
    changepoint_markers: list[dict[str, Any]] | None = None,
    rationale: str = "",
    avail_cols: set[str] | None = None,
    has_l1: bool = True,
    has_l2: bool = False,
) -> PlannedToolCall:
    grain = intent.start_grain
    if ev == EvidenceType.SCHEMA_OVERVIEW:
        return PlannedToolCall(
            call_id=call_id,
            tool_name="inspect_schema",
            dataset_ids=ds_ids,
            drill_level=DrillLevel.CELL,
            scope_override=scope,
            expected_evidence=ev,
            rationale=rationale or "盘点数据集结构与覆盖度",
        )
    if ev == EvidenceType.JOINT_L1_L2_ANALYSIS:
        # IB-05 (J03)：若问句同时要求按 AMBR 看特性生效与 rank/MCS/谱效/权值趋势，使用 full 模式同步产出 rank/MCS 时序图
        focus_mode = (
            "feature_activation"
            if (
                intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
                and not re.search(r"rank|mcs|谱效|权值|吞吐|速率", question, re.IGNORECASE)
            )
            else "full"
        )
        return PlannedToolCall(
            call_id=call_id,
            tool_name="joint_ambr_analysis",
            op=focus_mode,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=grain,
            scope_override=scope,
            extra_params={"focus_mode": focus_mode},
            expected_evidence=ev,
            rationale=rationale or "执行 L2 537 + L1 SRS AMBR 拉齐联合分析",
        )
    if ev in (
        EvidenceType.STATS_SUMMARY,
        EvidenceType.GROUP_COMPARISON,
        EvidenceType.CONFOUNDER_CHECK,
        EvidenceType.STRATIFIED_COMPARISON,
        EvidenceType.SUBGROUP_RANK,
        EvidenceType.ACTIVATION_RATIO,
    ):
        op_map = {
            EvidenceType.STATS_SUMMARY: ComputeStatsOp.SUMMARY.value,
            EvidenceType.GROUP_COMPARISON: ComputeStatsOp.COMPARE_GROUPS.value,
            EvidenceType.CONFOUNDER_CHECK: ComputeStatsOp.CHECK_CONFOUNDERS.value,
            EvidenceType.STRATIFIED_COMPARISON: ComputeStatsOp.STRATIFY_COMPARE.value,
            EvidenceType.SUBGROUP_RANK: ComputeStatsOp.RANK_SUBGROUPS.value,
            EvidenceType.ACTIVATION_RATIO: ComputeStatsOp.ACTIVATION_RATIO.value,
        }
        is_tf_ni = bool(
            re.search(r"时频域|时频|符号级|symIdx|干扰分布", question, re.IGNORECASE)
        )
        is_per_ambr_l1 = (
            intent.matched_playbook_id != "cross_layer_l1_l2_v1"
            and bool(re.search(r"ambr", question, re.IGNORECASE))
            and (has_l1 and has_l2)
        )
        eff_grain = (
            DrillLevel.SOUNDING_ROUND
            if ev == EvidenceType.ACTIVATION_RATIO
            else (
                DrillLevel.CELL
                if ev in (EvidenceType.CONFOUNDER_CHECK, EvidenceType.STRATIFIED_COMPARISON)
                else (
                    DrillLevel.SYM_RB
                    if (ev == EvidenceType.SUBGROUP_RANK and is_tf_ni and not is_per_ambr_l1)
                    else grain
                )
            )
        )
        extra_p: dict[str, Any] = {}
        if ev == EvidenceType.SUBGROUP_RANK:
            if is_per_ambr_l1:
                extra_p["group_by"] = "ambr"
            elif is_tf_ni:
                extra_p["group_by"] = "symIdx"
        return PlannedToolCall(
            call_id=call_id,
            tool_name="compute_stats",
            op=op_map[ev],
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=eff_grain,
            scope_override=scope,
            extra_params=extra_p,
            expected_evidence=ev,
            rationale=rationale or f"执行统计计算 ({op_map[ev]})",
        )
    if ev in (
        EvidenceType.SERIES_PROFILE,
        EvidenceType.CHANGEPOINT_SCAN,
        EvidenceType.METRIC_COUPLING,
    ):
        op_s = {
            EvidenceType.SERIES_PROFILE: AnalyzeSeriesOp.PROFILE.value,
            EvidenceType.CHANGEPOINT_SCAN: AnalyzeSeriesOp.CHANGEPOINT.value,
            EvidenceType.METRIC_COUPLING: AnalyzeSeriesOp.COUPLING.value,
        }[ev]
        return PlannedToolCall(
            call_id=call_id,
            tool_name="analyze_series",
            op=op_s,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=grain,
            scope_override=scope,
            expected_evidence=ev,
            rationale=rationale or f"执行时序分析 ({op_s})",
        )
    if ev in (
        EvidenceType.CDF_CHART,
        EvidenceType.SCATTER_CHART,
        EvidenceType.HEATMAP_CHART,
        EvidenceType.PIE_CHART,
        EvidenceType.BAR_CHART,
    ):
        ct = {
            EvidenceType.CDF_CHART: ChartType.CDF.value,
            EvidenceType.SCATTER_CHART: ChartType.SCATTER.value,
            EvidenceType.HEATMAP_CHART: ChartType.HEATMAP.value,
            EvidenceType.PIE_CHART: ChartType.PIE.value,
            EvidenceType.BAR_CHART: ChartType.BAR.value,
        }[ev]
        cat_field: str | None = None
        is_feat = (
            intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
            or PrimaryIntent.FEATURE_AUDIT in intent.secondary_intents
        )
        if ct == ChartType.BAR.value and is_feat:
            cat_field = "spf_off_reasons"
        elif ct == ChartType.PIE.value and is_feat:
            cat_field = "codeUsrSpfFlag"
        is_per_ambr_chart = (
            intent.matched_playbook_id != "cross_layer_l1_l2_v1"
            and bool(re.search(r"ambr", question, re.IGNORECASE))
            and (has_l1 and has_l2)
            and ct in (ChartType.SCATTER.value, ChartType.HEATMAP.value, ChartType.CDF.value)
        )
        hm_grain = (
            DrillLevel.SYM_RB
            if (
                ct == ChartType.HEATMAP.value
                and (
                    re.search(r"时频域|时频|符号级|symIdx|干扰分布", question, re.IGNORECASE)
                    or (
                        is_per_ambr_chart
                        and bool(re.search(r"分布", question))
                        and (
                            bool(re.search(r"干扰|底噪|ni\b", question, re.IGNORECASE))
                            or (metrics and "ni" in str(metrics[0]).lower())
                        )
                    )
                )
            )
            else grain
        )
        return PlannedToolCall(
            call_id=call_id,
            tool_name="render_chart",
            op=ct,
            dataset_ids=ds_ids,
            metrics=[metrics[0]] if metrics else ["usrRsrp"],
            drill_level=hm_grain,
            scope_override=scope,
            extra_params={
                "category_field": cat_field,
                "changepoint_markers": changepoint_markers if ct == ChartType.SCATTER.value else None,
                "facet_col": "ambr" if is_per_ambr_chart else None,
            },
            expected_evidence=ev,
            rationale=rationale or f"渲染证据图表 ({ct})",
        )
    if ev == EvidenceType.EVIDENCE_DRILLDOWN:
        m_rec = re.search(r"record_id\s*=?\s*(\d+)", question, re.IGNORECASE)
        rec_id = int(m_rec.group(1)) if m_rec else None
        return PlannedToolCall(
            call_id=call_id,
            tool_name="explain_result",
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=DrillLevel.RECORD,
            scope_override=scope,
            extra_params={"record_id": rec_id},
            expected_evidence=ev,
            rationale=rationale or "单点记录与稀疏长数组微观回查",
        )
    if ev == EvidenceType.KNOWLEDGE_RETRIEVAL:
        kb_sources = ["l2_537"] if (has_l2 and not has_l1) else (["l1_srs", "l2_537"] if has_l2 else ["l1_srs"])
        return PlannedToolCall(
            call_id=call_id,
            tool_name="search_knowledge",
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=DrillLevel.CELL,
            extra_params={"query": question, "source_types": kb_sources, "top_k": 5},
            expected_evidence=ev,
            rationale=rationale or "检索第一性原理与字段规格知识库",
        )
    if has_l2 and not has_l1:
        sql_txt, sql_purpose = _build_l2_rank_error_cross_sql(avail_cols or set(), question)
    else:
        sql_txt = "SELECT cell_key, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY cell_key"
        sql_purpose = "默认小区盘点"
    return PlannedToolCall(
        call_id=call_id,
        tool_name="run_safe_sql",
        dataset_ids=ds_ids,
        drill_level=DrillLevel.CELL,
        scope_override=scope,
        extra_params={
            "sql": sql_txt,
            "purpose": sql_purpose,
        },
        expected_evidence=ev,
        rationale=rationale or f"执行安全只读 SQL ({sql_purpose})",
    )


# ============================================================================
# Node 1: interpret_and_update_plan_node
# ============================================================================


def interpret_and_update_plan_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    playbooks: PlaybookLibrary,
) -> dict[str, Any]:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    session_id = state["session_id"]
    analysis_id = state["analysis_id"]
    question = state["question"]
    bind_log_context(node_name="interpret_and_update_plan", step_no=0)

    sess = rt.db.get_session(session_id)
    if sess is None:
        raise ValueError(f"会话不存在: {session_id}")

    mounts = list(sess.mounted_datasets)
    datasets = [ds for m in mounts if (ds := rt.db.get_dataset(m.dataset_id)) is not None]
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    mount_hash = compute_mount_config_hash(mounts)

    known_cells, avail_cols, _ = get_cached_dataset_physical_meta(rt, enabled_ids)

    memory = rt.db.load_session_working_memory(session_id)
    if sess.subject_assertion:
        sync_legacy_subject_assertion_into_memory(
            memory,
            sess.subject_assertion,
            known_cells=known_cells,
        )

    base_scope_dict = rt.db.get_session_scope(session_id)
    base_scope = ScopeFilter.model_validate(base_scope_dict) if base_scope_dict else ScopeFilter()
    raw_override = state.get("scope_override")
    scope_override = ScopeFilter.model_validate(raw_override) if raw_override else None

    eff_pre_scope = base_scope
    if scope_override is not None:
        merged_pre = base_scope.model_dump()
        for k, v in scope_override.model_dump(exclude_defaults=True).items():
            merged_pre[k] = v
        eff_pre_scope = ScopeFilter.model_validate(merged_pre)

    pre_focus = (
        memory.active_plan.focus.model_copy(deep=True)
        if memory.active_plan is not None
        else None
    )
    pre_active_fact_ids = {f.fact_id for f in memory.background.active_facts()}

    interp, intent = interpret_input_online_or_offline(
        question,
        memory=memory,
        datasets=datasets,
        mounts=mounts,
        playbooks=playbooks,
        scope=eff_pre_scope,
        llm_client=llm_client,
        catalog=rt.catalog,
        known_cells=known_cells,
        turn_id=analysis_id,
    )

    if tok is not None:
        tok.check()

    # 若包含传统 subject_assertion 或会话控制动作，确定性同步回数据库与挂载角色
    if intent.detected_subject_assertion and intent.detected_subject_assertion != sess.subject_assertion:
        rt.db.update_session(session_id, subject_assertion=intent.detected_subject_assertion)

    if intent.control_actions:
        for act in intent.control_actions:
            if act.get("action") == "exclude_value":
                fld = str(act["field"])
                val = act["value"]
                cur = list(base_scope.exclude_values.get(fld, []))
                if val not in cur:
                    cur.append(val)
                base_scope.exclude_values[fld] = cur
                rt.db.update_session(session_id, active_scope=base_scope.model_dump())
            elif act.get("action") == "assign_role_arm":
                for m in mounts:
                    if m.dataset_id == act.get("dataset_id"):
                        m.role_arm = act["role_arm"]
                        rt.db.mount_dataset(m)
        sess = rt.db.get_session(session_id) or sess
        mounts = list(sess.mounted_datasets)
        mount_hash = compute_mount_config_hash(mounts)

    # 确定性归约更新四层工作记忆（草稿态，合法终态时由编排器原子提交）
    memory = apply_interpretation_to_memory(
        memory,
        interp,
        turn_id=analysis_id,
        known_cells=known_cells,
        mount_config_hash=mount_hash,
        matched_playbook_id=intent.matched_playbook_id,
    )
    if known_cells and memory.active_plan is not None and not memory.active_plan.focus.target_cells:
        memory.active_plan.focus.target_cells = list(known_cells)

    # RL-6 后置单调防退化硬锁二次核验
    memory, intent, rl6_locks = enforce_rl6_monotonic_focus_lock(
        pre_focus=pre_focus,
        memory=memory,
        interp=interp,
        intent=intent,
    )
    if rl6_locks:
        interp.redline_overrides.extend(rl6_locks)

    # 补全目标指标（避免后续 Planner 与报告落空）
    resolve_target_metrics(
        rt,
        question,
        intent,
        memory,
        datasets=datasets,
        available_cols=avail_cols,
    )
    if (
        memory.active_plan is not None
        and not memory.active_plan.focus.target_metrics
        and intent.target_metrics
        and intent.primary_intent != PrimaryIntent.SESSION_CONTROL
    ):
        memory.active_plan.focus.target_metrics = list(intent.target_metrics)

    eff_scope = build_execution_scope(
        memory=memory,
        base_session_scope=base_scope,
        scope_override=scope_override,
        intent=intent,
    )

    extra_ev: list[EvidenceType] = []
    if PrimaryIntent.METRIC_COUPLING in intent.secondary_intents:
        extra_ev.append(EvidenceType.METRIC_COUPLING)
    if PrimaryIntent.FEATURE_AUDIT in intent.secondary_intents:
        extra_ev.append(EvidenceType.ACTIVATION_RATIO)
    # IB-07 (M01)：复合问句并发盘点数据质量或突变扫描时，追加对应证据类型
    if PrimaryIntent.ANOMALY_DIAGNOSE in intent.secondary_intents:
        extra_ev.append(EvidenceType.CHANGEPOINT_SCAN)
    if PrimaryIntent.DATA_AUDIT in intent.secondary_intents:
        extra_ev.append(EvidenceType.SCHEMA_OVERVIEW)
    # UAT-05：多指标 ANOMALY_DIAGNOSE（如 "TA 和 RSRP 变化怎么样"）自动追加覆盖全部指标的 STATS_SUMMARY，确保次级指标具备定量统计与 ClaimableMetric
    if (
        intent.primary_intent == PrimaryIntent.ANOMALY_DIAGNOSE
        and len(intent.target_metrics) >= 2
        and EvidenceType.STATS_SUMMARY not in extra_ev
    ):
        extra_ev.append(EvidenceType.STATS_SUMMARY)
    # IB-01 (U01)：时频域 / 干扰分布特征分析追加符号级分组排行 + 时频热力图
    if intent.primary_intent in (
        PrimaryIntent.METRIC_OBSERVE,
        PrimaryIntent.ANOMALY_DIAGNOSE,
    ) and re.search(
        r"时频域|时频|频域|符号级|symIdx|子带|RB\s*分布|干扰分布",
        question,
        re.IGNORECASE,
    ):
        if EvidenceType.SUBGROUP_RANK not in extra_ev:
            extra_ev.append(EvidenceType.SUBGROUP_RANK)
        if EvidenceType.HEATMAP_CHART not in extra_ev:
            extra_ev.append(EvidenceType.HEATMAP_CHART)
    # IB-08 (S1/Q_USER)：纯 L2 537 调度 rank 与误码/BLER/NACK 联合条件查询追加只读交叉 SQL
    enabled_ds_objs = [d for d in datasets if d.dataset_id in set(enabled_ids)]
    has_l1_enabled = any("l1_srs" in (d.source_types or []) for d in enabled_ds_objs)
    has_l2_enabled = any("l2_537" in (d.source_types or []) for d in enabled_ds_objs)
    # V-53：L1+L2 双源下按 AMBR 拆维观测具体 L1 指标（如“每个ambr干扰的变化情况怎么样，分布如何”）
    if (
        has_l1_enabled
        and has_l2_enabled
        and intent.matched_playbook_id != "cross_layer_l1_l2_v1"
        and intent.primary_intent
        in (PrimaryIntent.METRIC_OBSERVE, PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.METRIC_COUPLING)
        and re.search(r"ambr", question, re.IGNORECASE)
    ):
        if EvidenceType.SUBGROUP_RANK not in extra_ev:
            extra_ev.append(EvidenceType.SUBGROUP_RANK)
        is_ni_dist = bool(re.search(r"分布|时频|频域|符号|子带|热力", question, re.IGNORECASE)) and (
            bool(re.search(r"干扰|底噪|ni\b", question, re.IGNORECASE))
            or any("ni" in m.lower() for m in (intent.target_metrics or []))
        )
        if is_ni_dist and EvidenceType.HEATMAP_CHART not in extra_ev:
            extra_ev.append(EvidenceType.HEATMAP_CHART)
    if (
        has_l2_enabled
        and not has_l1_enabled
        and intent.primary_intent not in (
            PrimaryIntent.SESSION_CONTROL,
            PrimaryIntent.EXPLORATORY_OR_OOS,
        )
        and re.search(r"rank|流数", question, re.IGNORECASE)
        and re.search(r"误码|bler|nack|错包|错误码|误块", question, re.IGNORECASE)
    ):
        if EvidenceType.SQL_EXPLORATION not in extra_ev:
            extra_ev.append(EvidenceType.SQL_EXPLORATION)

    goals = playbooks.build_goal_ledger(intent.matched_playbook_id, extra_evidence_types=extra_ev)

    fast_mode: Literal["NONE", "SESSION_CONTROL", "OOS_REFUSAL"] = "NONE"
    if intent.primary_intent == PrimaryIntent.SESSION_CONTROL:
        fast_mode = "SESSION_CONTROL"
    elif intent.primary_intent == PrimaryIntent.EXPLORATORY_OR_OOS and not goals:
        fast_mode = "OOS_REFUSAL"

    post_active_facts = memory.background.active_facts()
    upserted_facts = [
        f.model_dump(mode="json")
        for f in post_active_facts
        if f.fact_id not in pre_active_fact_ids or f.source_turn_id == analysis_id
    ]
    superseded_ids = [
        f.fact_id
        for f in memory.background.domain_facts
        if f.fact_id in pre_active_fact_ids and f.status == "SUPERSEDED"
    ]

    if upserted_facts or superseded_ids or interp.metric_notes_to_upsert:
        digest_tags = [f.display_text or f"{f.fact_key}={f.value}" for f in post_active_facts[:8]]
        emit_turn_event(
            "memory_updated",
            state,
            node="interpret_and_update_plan",
            step_no=1,
            payload={
                "upserted_facts": upserted_facts,
                "superseded_fact_ids": superseded_ids,
                "active_facts_digest": digest_tags,
                "ui_step_label": f"更新背景知识 ({', '.join(digest_tags[:3])})" if digest_tags else "更新背景知识",
            },
        )

    if memory.active_plan is not None and fast_mode == "NONE":
        emit_turn_event(
            "plan_updated",
            state,
            node="interpret_and_update_plan",
            step_no=1,
            payload=_build_plan_updated_payload(memory, interp.plan_action.value),
        )

    linked_plans_objs = get_linked_plans(memory)
    linked_snapshots = [
        {
            "plan_id": lp.plan_id,
            "title": lp.title,
            "topic_signature": lp.topic_signature,
            "primary_intent": lp.focus.primary_intent.value,
            "conclusion_digest": lp.conclusion_digest,
        }
        for lp in linked_plans_objs
    ]

    init_changepoints = [intent.resolved_event_anchor] if intent.resolved_event_anchor else []

    rt.logger.emit("agent_trace", "intent_parsed", intent.model_dump(mode="json"))
    rt.logger.emit(
        "agent_trace",
        "input_interpreted",
        {
            "analysis_id": analysis_id,
            "utterance_kind": interp.utterance_kind,
            "plan_action": interp.plan_action.value,
            "primary_intent": intent.primary_intent.value,
            "interpreter_source": interp.interpreter_source,
            "upserted_fact_count": len(upserted_facts),
            "linked_plan_ids": [lp["plan_id"] for lp in linked_snapshots],
            "redline_overrides": interp.redline_overrides,
        },
    )

    usage = get_turn_llm_usage()
    return {
        "mounts": [m.model_dump(mode="json") for m in mounts],
        "datasets": [d.model_dump(mode="json") for d in datasets],
        "known_cells": known_cells,
        "mount_config_hash": mount_hash,
        "scope": eff_scope.model_dump(mode="json"),
        "working_memory": memory.model_dump(mode="json"),
        "linked_plans": linked_snapshots,
        "plan_action": interp.plan_action.value,
        "interpretation": interp.model_dump(mode="json"),
        "parsed_intent": intent.model_dump(mode="json"),
        "goals": [g.model_dump(mode="json") for g in goals],
        "fast_terminal_mode": fast_mode,
        "upserted_facts_in_turn": upserted_facts,
        "superseded_fact_ids_in_turn": superseded_ids,
        "detected_changepoints": init_changepoints,
        "planner_rounds": 0,
        "steps_taken": 0,
        "stalled_rounds": 0,
        "gate_loopbacks": 0,
        "cache_hits": rt.get_turn_cache_hits(),
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
        "repair_attempts": 0,
        "is_frozen": False,
        "turn_status": "RUNNING",
    }


def route_after_interpret(
    state: AgentGraphState,
) -> Literal["harness_planner", "synthesize_and_verify"]:
    if state.get("fast_terminal_mode") in ("SESSION_CONTROL", "OOS_REFUSAL"):
        return "synthesize_and_verify"
    return "harness_planner"


# ============================================================================
# Node 2: harness_planner_node
# ============================================================================


def harness_planner_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    playbooks: PlaybookLibrary,
    planner_hook: Callable[[dict[str, Any]], PlannerDecision | None] | None = None,
) -> dict[str, Any]:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    planner_rounds = int(state.get("planner_rounds") or 0)
    steps_taken = int(state.get("steps_taken") or 0)
    bind_log_context(node_name="harness_planner", step_no=steps_taken + 1)

    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    interp = InputInterpretationResult.model_validate(state["interpretation"])
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    datasets = [DatasetAsset.model_validate(d) for d in (state.get("datasets") or [])]
    eff_scope = ScopeFilter.model_validate(state.get("scope") or {})
    goals = [GoalItem.model_validate(g) for g in (state.get("goals") or [])]
    mount_hash = str(state.get("mount_config_hash") or compute_mount_config_hash(mounts))
    hitl_resumed = bool(state.get("hitl_resumed"))

    # 1. Native LangGraph HITL interrupt() Suspension & Safe Resume
    if (intent.ambiguity_reason or intent.confidence < 0.70 or interp.needs_clarification) and not hitl_resumed:
        hitl_prompt = (
            intent.ambiguity_reason
            or interp.clarification_prompt
            or "请确认待分析的目标数据集与分析口径。"
        )
        hitl_options = list(interp.clarification_options) or [
            {"id": "confirm_all", "label": "使用当前全部已启用数据集继续"},
            {"id": "cancel", "label": "取消本轮分析"},
        ]
        hitl_payload = {
            "trace_id": state["trace_id"],
            "question": state["question"],
            "scope": eff_scope.model_dump(mode="json"),
            "intent": intent.model_dump(mode="json"),
            "mount_config_hash": mount_hash,
            "hitl_prompt": hitl_prompt,
            "options": hitl_options,
        }
        rt.db.save_turn(
            analysis_id=state["analysis_id"],
            session_id=state["session_id"],
            parent_analysis_id=state.get("parent_analysis_id"),
            question=state["question"],
            parsed_intent=intent.model_dump(mode="json"),
            status="WAITING_HITL",
            stop_reason="HITL_CLARIFICATION_REQUIRED",
            mount_config_hash=mount_hash,
            checkpoint=hitl_payload,
            plan_id=memory.active_plan.plan_id if memory.active_plan else None,
            plan_action=interp.plan_action.value,
        )
        emit_turn_event(
            "planner_decision",
            state,
            node="harness_planner",
            step_no=steps_taken + 1,
            payload={
                "decision_mode": "REQUEST_HITL",
                "reused_artifact_ids": [],
                "planned_calls": [],
                "reasoning_brief": hitl_prompt,
                "ui_step_label": "等待用户澄清分析范围",
            },
        )
        emit_turn_event(
            "hitl_interrupt",
            state,
            node="harness_planner",
            step_no=steps_taken + 1,
            payload={
                "status": "WAITING_HITL",
                "mount_config_hash": mount_hash,
                "ambiguity_kind": "DATASET_OR_SCOPE_AMBIGUITY",
                "hitl_prompt": hitl_prompt,
                "options": hitl_options,
            },
        )

        # 原子冻结 SqliteSaver 检查点；待 Command(resume=...) 唤醒后继续往下执行
        resume_data = interrupt(hitl_payload)
        resume_dict = resume_data if isinstance(resume_data, dict) else {}

        if resume_dict.get("refreshed_mounts"):
            mounts = [SessionDatasetMount.model_validate(m) for m in resume_dict["refreshed_mounts"]]
            datasets = [ds for m in mounts if (ds := rt.db.get_dataset(m.dataset_id)) is not None]
            mount_hash = compute_mount_config_hash(mounts)

        if resume_dict.get("refreshed_working_memory"):
            refreshed_mem = SessionWorkingMemory.model_validate(resume_dict["refreshed_working_memory"])
            # 合入挂起期间通过工作台编辑的活跃事实，同时保留本轮 Node 1 已提取的草稿事实与计划
            for rf in refreshed_mem.background.active_facts():
                memory.background.upsert_fact(rf)

        res_slot = resume_dict.get("slot_range")
        res_rb = resume_dict.get("rb_range")
        user_choice = str(resume_dict.get("user_choice") or "")
        sel_ds = resume_dict.get("selected_dataset_ids")

        if res_slot is not None:
            eff_scope.slot_range = tuple(res_slot)  # type: ignore[assignment]
        if res_rb is not None:
            eff_scope.rb_range = tuple(res_rb)  # type: ignore[assignment]

        intent.ambiguity_reason = None
        intent.confidence = 1.0
        interp.needs_clarification = False
        hitl_resumed = True

        enabled_ids_now = [m.dataset_id for m in mounts if m.enabled]
        if res_slot is not None or res_rb is not None:
            intent.primary_intent = PrimaryIntent.MICRO_DRILLDOWN
            intent.matched_playbook_id = "micro_drilldown_v1"
            goals = playbooks.build_goal_ledger("micro_drilldown_v1")
        elif isinstance(sel_ds, list) and len(sel_ds) >= 2 and intent.primary_intent == PrimaryIntent.AB_COMPARISON:
            intent.dataset_bindings = {"A": str(sel_ds[0]), "B": str(sel_ds[1])}
        elif intent.primary_intent == PrimaryIntent.AB_COMPARISON and len(enabled_ids_now) == 1:
            # 用户在单数据集下显式确认 confirm_all -> 平滑转为单数据集指标观测执行
            intent.primary_intent = PrimaryIntent.METRIC_OBSERVE
            intent.dataset_cardinality = "SINGLE"
            intent.matched_playbook_id = "metric_observe_v1"
            intent.dataset_bindings = {"SINGLE": enabled_ids_now[0]}
            goals = playbooks.build_goal_ledger("metric_observe_v1")
            if memory.active_plan is not None:
                memory.active_plan.focus.primary_intent = PrimaryIntent.METRIC_OBSERVE
                memory.active_plan.focus.matched_playbook_id = "metric_observe_v1"

        rt.logger.emit(
            "feedback",
            "hitl_resumed",
            {
                "analysis_id": state["analysis_id"],
                "user_choice": user_choice,
                "slot_range": res_slot,
                "rb_range": res_rb,
            },
        )
        rt.db.save_turn(
            analysis_id=state["analysis_id"],
            session_id=state["session_id"],
            parent_analysis_id=state.get("parent_analysis_id"),
            question=f"{state['question']} [恢复确认: {user_choice or '框选区间'}]",
            parsed_intent=intent.model_dump(mode="json"),
            status="RUNNING",
            mount_config_hash=mount_hash,
            plan_id=memory.active_plan.plan_id if memory.active_plan else None,
            plan_action=interp.plan_action.value,
        )

    target_ds_ids = resolve_target_dataset_ids(intent, mounts)
    _, avail_cols, _ = get_cached_dataset_physical_meta(rt, target_ds_ids)
    target_ds_objs = [d for d in datasets if d.dataset_id in set(target_ds_ids)] or datasets
    has_l1 = any("l1_srs" in (d.source_types or []) for d in target_ds_objs)
    has_l2 = any("l2_537" in (d.source_types or []) for d in target_ds_objs)
    metrics = resolve_target_metrics(
        rt,
        state["question"],
        intent,
        memory,
        datasets=target_ds_objs,
        available_cols=avail_cols,
    )
    cur_scope_hash = compute_scope_hash(eff_scope, target_ds_ids, mount_hash)

    assembler = ContextAssembler(
        catalog=rt.catalog,
        playbooks=playbooks,
        knowledge_dir=rt.settings.knowledge_dir,
    )
    assembled_ctx = assembler.assemble(
        memory=memory,
        datasets=datasets,
        mounts=mounts,
        cur_scope_hash=cur_scope_hash,
        mount_config_hash=mount_hash,
        delta_verification_metrics=interp.delta_verification_metrics,
        gate_outcome=state.get("gate_outcome"),
        messages=state.get("messages"),
    )

    turn_artifacts: list[ArtifactRef] = [
        a if isinstance(a, ArtifactRef) else ArtifactRef.model_validate(a)
        for a in (state.get("turn_artifacts") or [])
    ]
    reused_ids: list[str] = list(state.get("reused_artifact_ids") or [])
    reused_refs: list[ArtifactRef] = []
    for aid in reused_ids:
        loaded = rt.load_artifact(aid)
        if loaded is not None:
            reused_refs.append(ArtifactRef.model_validate(loaded.model_dump()))

    produced_ev = {a.evidence_type for a in turn_artifacts} | {r.evidence_type for r in reused_refs}
    detected_cps = list(state.get("detected_changepoints") or [])
    need_spf_off_bar = bool(state.get("need_spf_off_bar"))
    causal_chart_id = state.get("causal_chart_artifact_id")
    plan_action_str = str(state.get("plan_action") or interp.plan_action.value)

    # 支持测试故障注入钩子（如 MT03 模拟首轮漏调 check_confounders 以验证 closure_gate 自动回环补证）
    if planner_hook is not None:
        hook_decision = planner_hook(
            {
                "planner_rounds": planner_rounds,
                "gate_loopbacks": int(state.get("gate_loopbacks") or 0),
                "intent": intent,
                "goals": goals,
                "target_ds_ids": target_ds_ids,
                "metrics": metrics,
                "scope": eff_scope,
                "produced_ev": produced_ev,
                "gate_outcome": state.get("gate_outcome"),
            }
        )
        if hook_decision is not None:
            emit_turn_event(
                "planner_decision",
                state,
                node="harness_planner",
                step_no=steps_taken + 1,
                payload={
                    "decision_mode": hook_decision.mode,
                    "reused_artifact_ids": list(hook_decision.reused_artifact_ids),
                    "planned_calls": [c.model_dump(mode="json") for c in hook_decision.tool_calls],
                    "reasoning_brief": hook_decision.reasoning_brief,
                    "ui_step_label": hook_decision.ui_step_label or "执行规划指令",
                },
            )
            ret_hook: dict[str, Any] = {
                "planner_decision": hook_decision.model_dump(mode="json"),
                "planner_rounds": planner_rounds + 1,
                "reused_artifact_ids": list(dict.fromkeys([*reused_ids, *hook_decision.reused_artifact_ids])),
                "assembled_context": assembled_ctx.to_state_digest(),
                "parsed_intent": intent.model_dump(mode="json"),
                "scope": eff_scope.model_dump(mode="json"),
                "working_memory": memory.model_dump(mode="json"),
                "goals": [g.model_dump(mode="json") for g in goals],
                "hitl_resumed": hitl_resumed,
            }
            if (state.get("gate_outcome") or {}).get("verdict") == "LOOPBACK_TO_PLANNER":
                ret_hook["gate_outcome"] = None
            return ret_hook

    decision: PlannerDecision | None = None

    # 2. Gate Loopback Remediation (Loop 2: closure_gate -> harness_planner)
    gate_out = state.get("gate_outcome") or {}
    stalled_rounds = int(state.get("stalled_rounds") or 0)
    consumed_gate_loopback = False
    if gate_out.get("verdict") == "LOOPBACK_TO_PLANNER" and planner_rounds > 0:
        consumed_gate_loopback = True
        missing_evs = list(gate_out.get("missing_evidence") or gate_out.get("missing_evidence_types") or [])
        missing_causal = list(gate_out.get("missing_causal_checks") or [])
        remediation_calls: list[PlannedToolCall] = []
        if stalled_rounds < 2:
            for idx_m, raw_ev_s in enumerate(missing_evs):
                try:
                    ev_enum = EvidenceType(str(raw_ev_s))
                except ValueError:
                    continue
                if ev_enum in produced_ev and not (
                    ev_enum == EvidenceType.METRIC_COUPLING and missing_causal
                ):
                    continue
                call = _evidence_to_planned_call(
                    call_id=f"tc_gate_{planner_rounds}_{idx_m + 1}",
                    ev=ev_enum,
                    question=state["question"],
                    intent=intent,
                    ds_ids=target_ds_ids,
                    metrics=metrics,
                    scope=eff_scope,
                    changepoint_markers=detected_cps,
                    rationale=f"Closure Gate 回环补齐缺失证据 {ev_enum.value}",
                    avail_cols=avail_cols,
                    has_l1=has_l1,
                    has_l2=has_l2,
                )
                if ev_enum == EvidenceType.METRIC_COUPLING and missing_causal:
                    call.extra_params["force_round2_checks"] = missing_causal
                remediation_calls.append(call)

        if remediation_calls:
            decision = PlannerDecision(
                mode="DELTA_QUERY" if reused_ids else "DISPATCH_TOOLS",
                reused_artifact_ids=reused_ids,
                tool_calls=remediation_calls,
                reasoning_brief=f"根据 Closure Gate 验收反馈补齐缺失证据: {missing_evs}",
                ui_step_label=f"补齐门禁缺失证据 ({', '.join(missing_evs[:2])})",
            )
        else:
            decision = PlannerDecision(
                mode="FINISH",
                reused_artifact_ids=reused_ids,
                reasoning_brief="无可执行增量补证工具，进入门禁终裁",
                ui_step_label="完成补证评估",
            )

    # 3. Tier-0 (REUSE_ONLY) & Tier-1 (REUSE_PLUS_DELTA) & Cross-Plan Correlation on Pass 0
    is_reactivated_with_facts = (
        plan_action_str == PlanAction.INIT_OR_SWITCH_PLAN.value
        and bool(interp.target_plan_id)
        and bool(state.get("upserted_facts_in_turn"))
    )
    if decision is None and planner_rounds == 0 and (
        plan_action_str == PlanAction.SUPPLEMENT_FACTS.value or is_reactivated_with_facts
    ):
        reusable_entries = collect_reusable_artifacts(
            memory,
            include_linked=True,
            scope_hash=cur_scope_hash,
            mount_config_hash=mount_hash,
        )
        valid_entries = [
            e for e in reusable_entries if rt.load_artifact(e.artifact_id) is not None
        ]
        if valid_entries:
            valid_aids = [e.artifact_id for e in valid_entries]
            reused_ev_types = list(dict.fromkeys(e.evidence_type for e in valid_entries))

            # 检查是否有尚未覆盖且真实存在于数据集中的增量核验物理指标（Tier-1 DELTA_QUERY vs Tier-0 REUSE_ONLY）
            uncovered_raw = compute_uncovered_verification_metrics(
                memory,
                list(interp.delta_verification_metrics),
                scope_hash=cur_scope_hash,
                mount_config_hash=mount_hash,
            )
            uncovered_existing: list[str] = []
            if uncovered_raw:
                _, avail_cols, _ = get_cached_dataset_physical_meta(rt, target_ds_ids)
                uncovered_existing = [m for m in uncovered_raw if m in avail_cols]

            if not uncovered_existing:
                # Tier 0: 0-DuckDB REUSE_ONLY 直通路径！
                goals = [
                    GoalItem(
                        goal_id="g_reuse_refinement",
                        description="零重算复用锁定焦点证据融合新背景事实复核假设",
                        required_evidence_types=reused_ev_types,
                        status="VERIFIED",
                        supporting_artifact_ids=list(valid_aids),
                    )
                ]
                if memory.active_plan and memory.active_plan.plan_steps:
                    memory.active_plan.plan_steps[-1].required_evidence_types = list(reused_ev_types)
                decision = PlannerDecision(
                    mode="REUSE_ONLY",
                    reused_artifact_ids=valid_aids,
                    tool_calls=[],
                    reasoning_brief="命中同作用域锁定焦点有效产物且核验指标已全覆盖，0-DuckDB 零重算直通物理合成",
                    ui_step_label=f"零重算复用历史焦点产物 ({len(valid_aids)} 项)",
                )
            else:
                # Tier 1: REUSE_PLUS_DELTA（保留 T3 主产物 + 在锁定窗口内仅派发 1 次定向增量统计！）
                delta_call = PlannedToolCall(
                    call_id="tc_tier1_delta_1",
                    tool_name="compute_stats",
                    op=ComputeStatsOp.SUMMARY.value,
                    dataset_ids=target_ds_ids,
                    metrics=uncovered_existing,
                    drill_level=intent.start_grain,
                    scope_override=eff_scope,
                    expected_evidence=EvidenceType.STATS_SUMMARY,
                    rationale=f"Tier-1 锁定窗口增量补查未覆盖物理佐证指标: {uncovered_existing}",
                )
                req_evs = list(dict.fromkeys([*reused_ev_types, EvidenceType.STATS_SUMMARY]))
                goals = [
                    GoalItem(
                        goal_id="g_tier1_reuse_base",
                        description="复用锁定焦点核心产物",
                        required_evidence_types=reused_ev_types,
                        status="VERIFIED",
                        supporting_artifact_ids=list(valid_aids),
                    ),
                    GoalItem(
                        goal_id="g_tier1_delta_verify",
                        description=f"增量核验未覆盖物理指标 {uncovered_existing}",
                        required_evidence_types=[EvidenceType.STATS_SUMMARY],
                        status="PENDING",
                    ),
                ]
                if memory.active_plan and memory.active_plan.plan_steps:
                    memory.active_plan.plan_steps[-1].required_evidence_types = req_evs
                decision = PlannerDecision(
                    mode="DELTA_QUERY",
                    reused_artifact_ids=valid_aids,
                    tool_calls=[delta_call],
                    reasoning_brief=f"复用既有主证据 ({len(valid_aids)} 项) 并在锁定窗口增量补查 {uncovered_existing}",
                    ui_step_label=f"复用主证据并增量核验 {', '.join(uncovered_existing[:2])}",
                )

    # 4. Cross-Plan Correlation (CROSS_PLAN_CORRELATE / active_plan.linked_plan_ids)
    if (
        decision is None
        and planner_rounds == 0
        and (
            plan_action_str == PlanAction.CROSS_PLAN_CORRELATE.value
            or bool(memory.active_plan and memory.active_plan.linked_plan_ids)
        )
    ):
        cross_entries = collect_reusable_artifacts(
            memory,
            include_linked=True,
            scope_hash=cur_scope_hash,
            mount_config_hash=mount_hash,
        )
        valid_cross = [e for e in cross_entries if rt.load_artifact(e.artifact_id) is not None]
        if valid_cross:
            cross_aids = [e.artifact_id for e in valid_cross]
            cross_evs = {e.evidence_type for e in valid_cross}
            reused_ids = list(dict.fromkeys([*reused_ids, *cross_aids]))
            produced_ev |= cross_evs
            for g in goals:
                if all(req in cross_evs for req in g.required_evidence_types):
                    g.status = "VERIFIED"
                    for e in valid_cross:
                        if e.evidence_type in g.required_evidence_types and e.artifact_id not in g.supporting_artifact_ids:
                            g.supporting_artifact_ids.append(e.artifact_id)

            if plan_action_str == PlanAction.CROSS_PLAN_CORRELATE.value:
                uncovered_cross = compute_uncovered_verification_metrics(
                    memory,
                    list(interp.delta_verification_metrics),
                    scope_hash=cur_scope_hash,
                    mount_config_hash=mount_hash,
                )
                _, avail_cols_c, _ = get_cached_dataset_physical_meta(rt, target_ds_ids) if uncovered_cross else ([], set(), 0)
                uncovered_cross_ok = [m for m in uncovered_cross if m in avail_cols_c]

                pending_after_cross = [
                    req
                    for g in goals
                    if g.status != "VERIFIED"
                    for req in g.required_evidence_types
                    if req not in produced_ev
                ]
                if not pending_after_cross and not uncovered_cross_ok:
                    ev_list_c = list(dict.fromkeys(e.evidence_type for e in valid_cross))
                    goals = [
                        GoalItem(
                            goal_id="g_cross_plan_reuse",
                            description="跨计划复用活跃计划与关联归档计划证据联合合成",
                            required_evidence_types=ev_list_c,
                            status="VERIFIED",
                            supporting_artifact_ids=list(reused_ids),
                        )
                    ]
                    if memory.active_plan and memory.active_plan.plan_steps:
                        memory.active_plan.plan_steps[-1].required_evidence_types = ev_list_c
                    decision = PlannerDecision(
                        mode="REUSE_ONLY",
                        reused_artifact_ids=reused_ids,
                        tool_calls=[],
                        reasoning_brief="已汇聚当前计划与关联归档计划可复用产物，直通跨计划联合合成",
                        ui_step_label=f"跨计划复用双主线证据 ({len(reused_ids)} 项)",
                    )
                elif uncovered_cross_ok and not pending_after_cross:
                    delta_c = PlannedToolCall(
                        call_id="tc_cross_delta_1",
                        tool_name="compute_stats",
                        op=ComputeStatsOp.SUMMARY.value,
                        dataset_ids=target_ds_ids,
                        metrics=uncovered_cross_ok,
                        drill_level=intent.start_grain,
                        scope_override=eff_scope,
                        expected_evidence=EvidenceType.STATS_SUMMARY,
                        rationale=f"跨计划关联增量补查指标 {uncovered_cross_ok}",
                    )
                    ev_list_c = list(dict.fromkeys([*(e.evidence_type for e in valid_cross), EvidenceType.STATS_SUMMARY]))
                    goals = [
                        GoalItem(
                            goal_id="g_cross_plan_delta",
                            description="跨计划关联主证据与增量指标补查",
                            required_evidence_types=ev_list_c,
                            status="PENDING",
                            supporting_artifact_ids=list(reused_ids),
                        )
                    ]
                    if memory.active_plan and memory.active_plan.plan_steps:
                        memory.active_plan.plan_steps[-1].required_evidence_types = ev_list_c
                    decision = PlannerDecision(
                        mode="DELTA_QUERY",
                        reused_artifact_ids=reused_ids,
                        tool_calls=[delta_c],
                        reasoning_brief=f"跨计划复用 ({len(reused_ids)} 项) 并增量补查 {uncovered_cross_ok}",
                        ui_step_label="跨计划复用并执行增量对比查询",
                    )

    # 5. Standard Cyclic Multi-Step & Conditional Playbook Scheduling (Loop 1)
    if decision is None:
        # 若因果联动步骤已生成同步多面板散点图，则自动满足 SCATTER_CHART 目标避免冗余重绘
        if causal_chart_id and EvidenceType.SCATTER_CHART not in produced_ev:
            produced_ev.add(EvidenceType.SCATTER_CHART)
            for g in goals:
                if EvidenceType.SCATTER_CHART in g.required_evidence_types:
                    if causal_chart_id not in g.supporting_artifact_ids:
                        g.supporting_artifact_ids.append(causal_chart_id)
                    if all(req in produced_ev for req in g.required_evidence_types):
                        g.status = "VERIFIED"

        pending_evs: list[EvidenceType] = []
        for g in goals:
            for req_ev in g.required_evidence_types:
                if req_ev not in produced_ev and req_ev not in pending_evs:
                    pending_evs.append(req_ev)

        if need_spf_off_bar and EvidenceType.BAR_CHART not in produced_ev and EvidenceType.BAR_CHART not in pending_evs:
            pending_evs.append(EvidenceType.BAR_CHART)

        if (
            intent.primary_intent == PrimaryIntent.ANOMALY_DIAGNOSE
            and len(metrics) >= 2
            and EvidenceType.STATS_SUMMARY not in produced_ev
            and EvidenceType.STATS_SUMMARY not in pending_evs
        ):
            pending_evs.append(EvidenceType.STATS_SUMMARY)

        if not pending_evs or stalled_rounds >= 2:
            decision = PlannerDecision(
                mode="FINISH",
                reused_artifact_ids=reused_ids,
                tool_calls=[],
                reasoning_brief=(
                    "检测到连续停滞轮次，交由 Closure Gate 冻结终裁"
                    if (pending_evs and stalled_rounds >= 2)
                    else "全部 Playbook 目标与条件拆解证据已采集完毕，进入 Closure Gate 验收"
                ),
                ui_step_label="证据采集完成，进入门禁验收",
            )
        else:
            # 保护顺序条件依赖：CHANGEPOINT_SCAN / ACTIVATION_RATIO / METRIC_COUPLING 先在 Phase 1 执行，
            # 以便下一轮 Loop 1 将检出的 changepoint_markers / off_total / causal_chart 注入后续图表工具！
            discovery_barriers = {
                EvidenceType.CHANGEPOINT_SCAN,
                EvidenceType.ACTIVATION_RATIO,
                EvidenceType.METRIC_COUPLING,
            }
            batch_evs: list[EvidenceType] = []
            for ev in pending_evs:
                batch_evs.append(ev)
                if ev in discovery_barriers:
                    break

            planned_calls = [
                _evidence_to_planned_call(
                    call_id=f"tc_{steps_taken + idx + 1}",
                    ev=ev,
                    question=state["question"],
                    intent=intent,
                    ds_ids=target_ds_ids,
                    metrics=metrics,
                    scope=eff_scope,
                    changepoint_markers=detected_cps,
                    avail_cols=avail_cols,
                    has_l1=has_l1,
                    has_l2=has_l2,
                )
                for idx, ev in enumerate(batch_evs)
            ]
            mode_val: Literal["DELTA_QUERY", "DISPATCH_TOOLS"] = (
                "DELTA_QUERY" if reused_ids else "DISPATCH_TOOLS"
            )
            ev_labels = ", ".join(e.value for e in batch_evs[:2])
            decision = PlannerDecision(
                mode=mode_val,
                reused_artifact_ids=reused_ids,
                tool_calls=planned_calls,
                reasoning_brief=f"派发原子证据采集步骤: {[e.value for e in batch_evs]}",
                ui_step_label=f"规划执行 {ev_labels}",
            )

    rt.logger.emit(
        "agent_trace",
        "planner_decided",
        {
            "analysis_id": state["analysis_id"],
            "planner_round": planner_rounds + 1,
            "mode": decision.mode,
            "reused_count": len(decision.reused_artifact_ids),
            "planned_tool_count": len(decision.tool_calls),
            "context_tokens": assembled_ctx.estimated_tokens,
        },
    )
    emit_turn_event(
        "planner_decision",
        state,
        node="harness_planner",
        step_no=steps_taken + 1,
        payload={
            "decision_mode": decision.mode,
            "reused_artifact_ids": list(decision.reused_artifact_ids),
            "planned_calls": [c.model_dump(mode="json") for c in decision.tool_calls],
            "reasoning_brief": decision.reasoning_brief,
            "ui_step_label": decision.ui_step_label,
        },
    )

    planner_updates: dict[str, Any] = {
        "planner_decision": decision.model_dump(mode="json"),
        "planner_rounds": planner_rounds + 1,
        "reused_artifact_ids": list(decision.reused_artifact_ids),
        "assembled_context": assembled_ctx.to_state_digest(),
        "parsed_intent": intent.model_dump(mode="json"),
        "scope": eff_scope.model_dump(mode="json"),
        "working_memory": memory.model_dump(mode="json"),
        "goals": [g.model_dump(mode="json") for g in goals],
        "hitl_resumed": hitl_resumed,
    }
    if consumed_gate_loopback:
        planner_updates["gate_outcome"] = None
    return planner_updates


def route_after_planner(
    state: AgentGraphState,
) -> Literal["execute_tools", "closure_gate"]:
    raw_dec = state.get("planner_decision") or {}
    mode = raw_dec.get("mode")
    calls = raw_dec.get("tool_calls") or []
    if mode in ("DELTA_QUERY", "DISPATCH_TOOLS") and len(calls) > 0:
        return "execute_tools"
    return "closure_gate"


# ============================================================================
# Node 3: execute_tools_node
# ============================================================================


def _execute_metric_coupling_call(
    *,
    rt: ToolRuntime,
    question: str,
    analysis_id: str,
    intent: IntentParseResult,
    mounts: list[SessionDatasetMount],
    scope: ScopeFilter,
    ds_ids: list[str],
    metrics: list[str],
    drill_level: DrillLevel,
    force_round2_checks: list[str] | None = None,
) -> tuple[ToolArtifact, list[ToolArtifact], dict[str, Any]]:
    """执行 METRIC_COUPLING（支持双指标配对 + 1-to-N 因果深挖 Round 1/Round 2 + 同步堆叠图）。
    动态通过 `srs_agent.agent.graph.evaluate_causal_hypotheses` 查找评估函数，100% 兼容外部 monkeypatch 测试！
    """
    from . import graph as _graph_mod

    eval_hyp_fn = _graph_mod.evaluate_causal_hypotheses

    ds_objs = [ds for did in ds_ids if (ds := rt.db.get_dataset(did)) is not None]
    _, avail_cols_hint, _ = get_cached_dataset_physical_meta(rt, ds_ids)
    explicit_in_q = rt.catalog.extract_metrics_for_datasets(
        question,
        ds_objs,
        available_cols=avail_cols_hint or None,
    )
    is_open_co_move = bool(
        re.search(
            r"(有没有什么指标|什么指标|哪些指标|其他指标|关联指标|跟随|一起变|同时变|共同变|伴随"
            r"|(?:和|与|跟)什么(?:相关|有关)|相关(?:因素|指标)"
            r"|是?开关(?:变化|翻转)?还是(?:测量|信道)|(?:测量|信道)(?:变化)?还是开关"
            r"|可能是什么引起|什么引起|什么导致|什么原因导致|进一步挖掘|挖掘.{0,8}(?:因果|关系)|根因|因果)",
            question,
            re.IGNORECASE,
        )
    )
    if len(explicit_in_q) >= 2 and not is_open_co_move and not force_round2_checks:
        art = run_analyze_series(
            rt,
            op=AnalyzeSeriesOp.COUPLING,
            dataset_ids=ds_ids,
            metrics=explicit_in_q[:2],
            drill_level=drill_level,
            mounts=mounts,
            scope=scope,
            event_anchor=intent.resolved_event_anchor,
            scan_all=False,
        )
        extra_pair_arts: list[ToolArtifact] = []
        pair_ctx: dict[str, Any] = {}
        pair_coup = dict(art.summary_dict.get("coupling") or {})
        if pair_coup.get("mode") == "pairwise_coupling" and art.row_count > 0:
            mx = str(pair_coup.get("metric_x") or explicit_in_q[0])
            my = str(pair_coup.get("metric_y") or explicit_in_q[1])
            per_cell_keys = sorted((pair_coup.get("per_cell") or {}).keys())
            t_cell = per_cell_keys[0] if per_cell_keys else None
            p_cell = per_cell_keys[1] if len(per_cell_keys) >= 2 else None
            try:
                sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
                ds_target = ds_ids[0] if ds_ids else None
                ds_obj = rt.db.get_dataset(ds_target) if ds_target else None
                scs_khz = int(getattr(ds_obj, "scs_khz", 30) or 30)
                with open_session_duckdb(
                    rt.db,
                    dataset_ids=ds_ids,
                    mounts=mounts,
                    scope=scope,
                    catalog_sentinels=sentinels_map,
                    threads=rt.settings.duckdb_threads,
                    memory_limit=rt.settings.duckdb_memory_limit,
                ) as (con, meta):
                    _, avail = bind_primary_metric_view(con, meta, [mx, my])
                    if mx in avail and my in avail:
                        series_bundle = extract_causal_coupling_series(
                            con,
                            primary_metric=mx,
                            target_cell=t_cell,
                            event_frame_seq=None,
                            top_metrics=[my],
                            peer_cell=p_cell,
                            window_frames=0,
                            max_points=600,
                            dataset_id=ds_target,
                            scs_khz=scs_khz,
                            available_cols=avail,
                        )
                        rho_s = pair_coup.get("spearman_rho")
                        sub_txt = (
                            f"同轴双指标趋势对照 · 全局 Spearman ρ={rho_s}"
                            if rho_s is not None
                            else "同轴双指标趋势对照"
                        )
                        chart_art = render_causal_coupling_chart(
                            rt,
                            series_bundle=series_bundle,
                            dataset_ids=ds_ids,
                            title=f"{mx} 与 {my} 双指标同轴联动趋势图",
                            subtitle=sub_txt,
                            drill_level=drill_level,
                            mounts=mounts,
                            scope=scope,
                            scs_khz=scs_khz,
                        )
                        extra_pair_arts.append(chart_art)
                        pair_ctx["causal_chart_artifact_id"] = chart_art.artifact_id
            except Exception as exc:
                rt.logger.emit(
                    "agent_trace",
                    "pairwise_coupling_chart_failed",
                    {"analysis_id": analysis_id, "error": str(exc)},
                )
        return art, extra_pair_arts, pair_ctx

    anchor_m = (
        (intent.resolved_event_anchor or {}).get("metric")
        or (metrics[0] if metrics else "taValue")
    )

    r1_art = run_analyze_series(
        rt,
        op=AnalyzeSeriesOp.COUPLING,
        dataset_ids=ds_ids,
        metrics=[str(anchor_m)],
        drill_level=drill_level,
        mounts=mounts,
        scope=scope,
        event_anchor=intent.resolved_event_anchor,
        scan_all=True,
    )
    r1_coup = dict(r1_art.summary_dict.get("coupling") or {})
    active_art = r1_art
    active_coup = r1_coup
    hypothesis_rounds = 1
    causal_eval: dict[str, Any] | None = None
    graph_id: str | None = None

    primary_metric = str(r1_coup.get("primary_metric") or r1_coup.get("anchor_metric") or anchor_m)
    causal_graph = find_causal_graph_for_metric(
        primary_metric,
        knowledge_dir=rt.settings.knowledge_dir,
    )
    if causal_graph is not None and r1_coup.get("mode") == "co_moving_scan":
        graph_id = str(causal_graph.get("id") or "")
        causal_eval = eval_hyp_fn(causal_graph, r1_coup, round2_evidence=None)
        followup = (causal_eval or {}).get("followup_plan") or {}
        if followup.get("should_run_round2") or force_round2_checks:
            tok = get_active_cancel_token()
            if tok is not None:
                tok.check()

            focus_metrics = list(
                dict.fromkeys(
                    [
                        str(m)
                        for m in (
                            list(followup.get("focus_metrics") or [])
                            + list(followup.get("check_discrete") or [])
                            + list(force_round2_checks or [])
                        )
                        if m
                    ]
                )
            )
            focus_arrays = list(
                dict.fromkeys([str(a) for a in (followup.get("focus_arrays") or []) if a])
            )
            r2_art = run_analyze_series(
                rt,
                op=AnalyzeSeriesOp.COUPLING,
                dataset_ids=ds_ids,
                metrics=[str(anchor_m)],
                drill_level=drill_level,
                mounts=mounts,
                scope=scope,
                event_anchor=intent.resolved_event_anchor,
                scan_all=True,
                peer_cell=r1_coup.get("peer_cell"),
                focus_metrics=focus_metrics or None,
                focus_arrays=focus_arrays or None,
            )
            hypothesis_rounds = 2
            r2_coup = dict(r2_art.summary_dict.get("coupling") or {})
            causal_eval = eval_hyp_fn(causal_graph, r1_coup, round2_evidence=r2_coup)
            active_art = r2_art
            active_coup = r2_coup

        top_h = (causal_eval or {}).get("top_hypothesis") or {}
        rt.logger.emit(
            "agent_trace",
            "causal_hypothesis_loop",
            {
                "analysis_id": analysis_id,
                "graph_id": graph_id,
                "primary_metric": primary_metric,
                "hypothesis_rounds": hypothesis_rounds,
                "top_hypothesis_id": top_h.get("id"),
                "top_hypothesis_status": top_h.get("status"),
                "round2_triggered": hypothesis_rounds >= 2,
                "followup_reason": ((causal_eval or {}).get("followup_plan") or {}).get("reason"),
            },
        )

    extra_arts: list[ToolArtifact] = []
    causal_chart_id: str | None = None
    if (
        active_coup.get("mode") == "co_moving_scan"
        and active_coup.get("target_cell")
        and active_coup.get("event_frame_seq") is not None
    ):
        chart_metrics: list[str] = []
        seen_cm: set[str] = {primary_metric}

        def _add_cm(m_cand: Any) -> None:
            ms = str(m_cand or "").strip()
            if ms and ms not in seen_cm and len(chart_metrics) < 3:
                seen_cm.add(ms)
                chart_metrics.append(ms)

        for ll in active_coup.get("lead_lag_analysis") or []:
            if ll.get("temporal_role") == "LEADING":
                _add_cm(ll.get("metric"))
        for tr in active_coup.get("threshold_rules") or []:
            _add_cm(tr.get("metric"))
        for dd in active_coup.get("did_comparison") or []:
            if dd.get("did_pattern") in ("common_drift_threshold_gap", "cell_exclusive_jump"):
                _add_cm(dd.get("metric"))
        for cm_item in active_coup.get("co_moving_metrics") or []:
            _add_cm(cm_item.get("metric"))

        if chart_metrics:
            try:
                sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
                ds_target = ds_ids[0] if ds_ids else None
                ds_obj = rt.db.get_dataset(ds_target) if ds_target else None
                scs_khz = int(getattr(ds_obj, "scs_khz", 30) or 30)
                lead_lag_map = {
                    str(x["metric"]): x
                    for x in (active_coup.get("lead_lag_analysis") or [])
                    if isinstance(x, dict) and x.get("metric")
                }
                did_map = {
                    str(x["metric"]): x
                    for x in (active_coup.get("did_comparison") or [])
                    if isinstance(x, dict) and x.get("metric")
                }
                with open_session_duckdb(
                    rt.db,
                    dataset_ids=ds_ids,
                    mounts=mounts,
                    scope=scope,
                    catalog_sentinels=sentinels_map,
                    threads=rt.settings.duckdb_threads,
                    memory_limit=rt.settings.duckdb_memory_limit,
                ) as (con, meta):
                    _, avail = bind_primary_metric_view(con, meta, [primary_metric, *chart_metrics])
                    valid_chart_metrics = [m for m in chart_metrics if m in avail]
                    if valid_chart_metrics and primary_metric in avail:
                        series_bundle = extract_causal_coupling_series(
                            con,
                            primary_metric=primary_metric,
                            target_cell=str(active_coup["target_cell"]),
                            event_frame_seq=int(active_coup["event_frame_seq"]),
                            top_metrics=valid_chart_metrics,
                            peer_cell=active_coup.get("peer_cell"),
                            window_frames=200,
                            max_points=600,
                            threshold_info=active_coup.get("threshold_rules") or None,
                            dataset_id=ds_target,
                            scs_khz=scs_khz,
                            available_cols=avail,
                            lead_lag_map=lead_lag_map,
                            did_map=did_map,
                        )
                        top_h_title = ((causal_eval or {}).get("top_hypothesis") or {}).get("title")
                        chart_art = render_causal_coupling_chart(
                            rt,
                            series_bundle=series_bundle,
                            dataset_ids=ds_ids,
                            title=f"{primary_metric} 双小区同步因果联动分析",
                            subtitle=str(top_h_title) if top_h_title else None,
                            drill_level=drill_level,
                            mounts=mounts,
                            scope=scope,
                            scs_khz=scs_khz,
                        )
                        extra_arts.append(chart_art)
                        causal_chart_id = chart_art.artifact_id
            except Exception as exc:
                rt.logger.emit(
                    "agent_trace",
                    "causal_coupling_chart_failed",
                    {"analysis_id": analysis_id, "error": str(exc)},
                )

    c_ctx: dict[str, Any] = {
        "hypothesis_rounds": hypothesis_rounds,
        "causal_graph_id": graph_id,
        "causal_evaluation": causal_eval,
        "causal_chart_artifact_id": causal_chart_id,
    }
    return active_art, extra_arts, c_ctx


def _execute_single_planned_call(
    *,
    rt: ToolRuntime,
    call: PlannedToolCall,
    question: str,
    analysis_id: str,
    intent: IntentParseResult,
    mounts: list[SessionDatasetMount],
    default_scope: ScopeFilter,
) -> tuple[ToolArtifact, list[ToolArtifact], dict[str, Any]]:
    eff_scope = call.scope_override or default_scope
    ds_ids = call.dataset_ids
    metrics = call.metrics or ["usrRsrp", "srsUeNiDb", "preSinr"]

    if call.tool_name == "inspect_schema":
        return run_inspect_schema(rt, dataset_ids=ds_ids, mounts=mounts, scope=eff_scope), [], {}

    if call.tool_name == "joint_ambr_analysis":
        focus_mode = str(call.extra_params.get("focus_mode") or call.op or "full")
        art, extras = run_joint_ambr_analysis(
            rt,
            dataset_ids=ds_ids,
            mounts=mounts,
            scope=eff_scope,
            focus_mode=focus_mode,
        )
        return art, extras, {}

    if call.tool_name == "compute_stats":
        op_enum = ComputeStatsOp(call.op or ComputeStatsOp.SUMMARY.value)
        art = run_compute_stats(
            rt,
            op=op_enum,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=call.drill_level,
            group_by=call.extra_params.get("group_by"),
            mounts=mounts,
            scope=eff_scope,
        )
        return art, [], {}

    if call.tool_name == "analyze_series":
        op_s = AnalyzeSeriesOp(call.op or AnalyzeSeriesOp.PROFILE.value)
        if op_s == AnalyzeSeriesOp.COUPLING:
            return _execute_metric_coupling_call(
                rt=rt,
                question=question,
                analysis_id=analysis_id,
                intent=intent,
                mounts=mounts,
                scope=eff_scope,
                ds_ids=ds_ids,
                metrics=metrics,
                drill_level=call.drill_level,
                force_round2_checks=call.extra_params.get("force_round2_checks"),
            )
        art = run_analyze_series(
            rt,
            op=op_s,
            dataset_ids=ds_ids,
            metrics=metrics,
            drill_level=call.drill_level,
            mounts=mounts,
            scope=eff_scope,
        )
        return art, [], {}

    if call.tool_name == "render_chart":
        ct = ChartType(call.op or ChartType.SCATTER.value)
        art = run_render_chart(
            rt,
            chart_type=ct,
            dataset_ids=ds_ids,
            metric=metrics[0],
            drill_level=call.drill_level,
            category_field=call.extra_params.get("category_field"),
            mounts=mounts,
            scope=eff_scope,
            changepoint_markers=call.extra_params.get("changepoint_markers"),
            facet_col=call.extra_params.get("facet_col"),
        )
        return art, [], {}

    if call.tool_name == "explain_result":
        art = run_explain_result(
            rt,
            dataset_ids=ds_ids,
            record_id=call.extra_params.get("record_id"),
            slot_range=eff_scope.slot_range,
            rb_range=eff_scope.rb_range,
            mounts=mounts,
            scope=eff_scope,
        )
        return art, [], {}

    if call.tool_name == "search_knowledge":
        art = run_search_knowledge(
            rt,
            query=str(call.extra_params.get("query") or question),
            source_types=list(call.extra_params.get("source_types") or ["l1_srs"]),
            top_k=int(call.extra_params.get("top_k") or 5),
        )
        return art, [], {}

    art = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        sql=str(
            call.extra_params.get("sql")
            or "SELECT cell_key, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY cell_key"
        ),
        purpose=str(call.extra_params.get("purpose") or "默认小区盘点"),
        mounts=mounts,
        scope=eff_scope,
    )
    return art, [], {}


def execute_tools_node(
    state: AgentGraphState,
    rt: ToolRuntime,
) -> dict[str, Any]:
    decision = PlannerDecision.model_validate(state.get("planner_decision") or {"mode": "FINISH"})
    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    datasets = [DatasetAsset.model_validate(d) for d in (state.get("datasets") or [])]
    default_scope = ScopeFilter.model_validate(state.get("scope") or {})
    goals = [GoalItem.model_validate(g) for g in (state.get("goals") or [])]
    mount_hash = str(state.get("mount_config_hash") or compute_mount_config_hash(mounts))

    dedup = SemanticDedupGuard.from_state(
        state.get("dedup_ledger"),
        state.get("dedup_bounds_ledger"),
    )
    steps_taken = int(state.get("steps_taken") or 0)
    stalled_rounds = int(state.get("stalled_rounds") or 0)
    detected_cps = list(state.get("detected_changepoints") or [])
    need_spf_off_bar = bool(state.get("need_spf_off_bar"))
    causal_context = dict(state.get("causal_context") or {})
    causal_chart_id = state.get("causal_chart_artifact_id")

    ds_map = {d.dataset_id: d for d in datasets}
    target_ds_ids = resolve_target_dataset_ids(intent, mounts)
    scs_khz = int(ds_map[target_ds_ids[0]].scs_khz) if (target_ds_ids and target_ds_ids[0] in ds_map) else 30
    _, _, dataset_total_slots = get_cached_dataset_physical_meta(rt, target_ds_ids)

    new_refs: list[ArtifactRef] = []
    new_messages: list[dict[str, Any]] = []
    produced_in_batch = 0

    for call in decision.tool_calls:
        tok = get_active_cancel_token()
        if tok is not None:
            tok.check()

        eff_scope = call.scope_override or default_scope
        zoom_fp = compute_zoom_invariant_semantic_fingerprint(
            tool_name=call.tool_name,
            op=call.op,
            dataset_ids=call.dataset_ids,
            metrics=call.metrics,
            evidence_type=call.expected_evidence,
            drill_level=call.drill_level,
            scope=eff_scope,
        )
        eff_win_slots = estimate_effective_window_slots(
            eff_scope,
            explicit_window_slots=call.extra_params.get("window_slots"),
            scs_khz=scs_khz,
            dataset_total_slots=dataset_total_slots or None,
        )
        is_dup, dup_reason = dedup.check_and_record(
            zoom_fp,
            window_slots=eff_win_slots,
            scope=eff_scope,
        )
        if is_dup:
            rt.logger.emit(
                "agent_trace",
                "semantic_dedup_evaluated",
                {
                    "analysis_id": state["analysis_id"],
                    "tool_name": call.tool_name,
                    "op": call.op,
                    "blocked": True,
                    "window_slots": eff_win_slots,
                    "reason": dup_reason,
                },
            )
            continue

        rt.logger.emit(
            "agent_trace",
            "semantic_dedup_evaluated",
            {
                "analysis_id": state["analysis_id"],
                "tool_name": call.tool_name,
                "op": call.op,
                "blocked": False,
                "window_slots": eff_win_slots,
            },
        )

        steps_taken += 1
        bind_log_context(node_name="execute_tools", step_no=steps_taken)

        wtr_str = (
            f"{eff_scope.wall_time_range[0] or '*'}~{eff_scope.wall_time_range[1] or '*'}"
            if eff_scope.wall_time_range
            else ("slot_brush" if eff_scope.slot_range else "FULL")
        )
        emit_turn_event(
            "tool_started",
            state,
            node="execute_tools",
            step_no=steps_taken,
            payload={
                "call_id": call.call_id,
                "tool_name": call.tool_name,
                "op": call.op,
                "evidence_type": call.expected_evidence.value,
                "dataset_ids": list(call.dataset_ids),
                "target_metrics": list(call.metrics),
                "scope_window": wtr_str,
                "ui_step_label": f"执行 {call.tool_name}" + (f"({call.op})" if call.op else ""),
            },
        )

        hits_before = rt.get_turn_cache_hits()
        t_call = time.perf_counter()
        art, extra_arts, c_ctx = _execute_single_planned_call(
            rt=rt,
            call=call,
            question=state["question"],
            analysis_id=state["analysis_id"],
            intent=intent,
            mounts=mounts,
            default_scope=default_scope,
        )
        call_latency_ms = round((time.perf_counter() - t_call) * 1000.0, 2)
        was_cache_hit = rt.get_turn_cache_hits() > hits_before

        if c_ctx:
            causal_context.update(c_ctx)
            if c_ctx.get("causal_chart_artifact_id"):
                causal_chart_id = c_ctx["causal_chart_artifact_id"]

        if call.expected_evidence == EvidenceType.CHANGEPOINT_SCAN:
            detected_cps = list(
                (art.summary_dict.get("changepoint_scan") or {}).get("changepoints") or []
            )
        if (
            call.expected_evidence == EvidenceType.ACTIVATION_RATIO
            and intent.primary_intent == PrimaryIntent.FEATURE_AUDIT
        ):
            act_map = art.summary_dict.get("activation") or {}
            if any(
                int(((v or {}).get("off_breakdown") or {}).get("off_total") or 0) > 0
                for v in act_map.values()
            ):
                need_spf_off_bar = True

        all_produced = [art, *extra_arts]
        cur_scope_hash = compute_scope_hash(eff_scope, call.dataset_ids or target_ds_ids, mount_hash)

        for idx_a, prod_art in enumerate(all_produced):
            ref = ArtifactRef.model_validate(prod_art.model_dump())
            new_refs.append(ref)
            produced_in_batch += 1

            emit_turn_event(
                "artifact_ready",
                state,
                node="execute_tools",
                step_no=steps_taken,
                payload={
                    "artifact_id": prod_art.artifact_id,
                    "tool_name": prod_art.tool_name,
                    "evidence_type": prod_art.evidence_type.value,
                    "grain": prod_art.grain.value,
                    "coverage_status": prod_art.coverage_status,
                    "cache_hit": was_cache_hit if idx_a == 0 else False,
                    "row_count": prod_art.row_count,
                    "has_chart_spec": bool(prod_art.chart_spec_path),
                    "brief_highlights": prod_art.brief_highlights,
                    "tool_latency_ms": call_latency_ms if idx_a == 0 else 0.0,
                },
            )

            # 实时同步草稿态 SessionWorkingMemory (known_events / artifact_index / hypothesis_ledger)
            if memory.active_plan is not None:
                entry, ev_anchors, _ = artifact_to_index_entry(
                    prod_art,
                    turn_id=state["analysis_id"],
                    scope_hash=cur_scope_hash,
                    mount_config_hash=mount_hash,
                    dataset_ids=call.dataset_ids or target_ds_ids,
                    focus=memory.active_plan.focus,
                )
                existing_idx = next(
                    (i for i, x in enumerate(memory.active_plan.artifact_index) if x.artifact_id == entry.artifact_id),
                    None,
                )
                if existing_idx is not None:
                    memory.active_plan.artifact_index[existing_idx] = entry
                else:
                    memory.active_plan.artifact_index.append(entry)
                for ev_a in ev_anchors:
                    _upsert_known_event(memory.active_plan.focus, ev_a)

        if c_ctx and c_ctx.get("causal_evaluation") and memory.active_plan is not None:
            _upsert_causal_evaluation_into_ledger(
                memory.active_plan,
                c_ctx["causal_evaluation"],
                turn_id=state["analysis_id"],
                scope_hash=cur_scope_hash,
                mount_config_hash=mount_hash,
                default_artifact_id=art.artifact_id,
            )
            refresh_hypothesis_physics_alignment(memory, turn_id=state["analysis_id"])

        # 更新 GoalItem 状态与真实 artifact_id 绑定
        produced_evs_all = (
            {r.evidence_type for r in (state.get("turn_artifacts") or []) if isinstance(r, ArtifactRef)}
            | {
                EvidenceType(r["evidence_type"])
                for r in (state.get("turn_artifacts") or [])
                if isinstance(r, dict) and r.get("evidence_type")
            }
            | {r.evidence_type for r in new_refs}
        )
        for g in goals:
            for prod_art in all_produced:
                if prod_art.evidence_type in g.required_evidence_types or call.expected_evidence in g.required_evidence_types:
                    if prod_art.artifact_id not in g.supporting_artifact_ids:
                        g.supporting_artifact_ids.append(prod_art.artifact_id)
            if all(req in produced_evs_all for req in g.required_evidence_types) and g.supporting_artifact_ids:
                g.status = "VERIFIED"

        # 保结构配对写入 assistant.tool_calls 与 tool.tool_call_id（由 fold_and_append_messages 原地折叠旧步）
        new_messages.append(
            {
                "role": "assistant",
                "tool_calls": [{"id": call.call_id, "name": art.tool_name}],
            }
        )
        new_messages.append(
            {
                "role": "tool",
                "tool_call_id": call.call_id,
                "artifact_id": art.artifact_id,
                "evidence_type": art.evidence_type.value,
                "highlights": art.brief_highlights,
                "content": art.brief_highlights,
            }
        )

    if len(decision.tool_calls) > 0 and produced_in_batch == 0:
        stalled_rounds += 1
    elif produced_in_batch > 0:
        stalled_rounds = 0

    if memory.active_plan is not None and produced_in_batch > 0:
        emit_turn_event(
            "plan_updated",
            state,
            node="execute_tools",
            step_no=steps_taken,
            payload=_build_plan_updated_payload(memory, str(state.get("plan_action") or "")),
        )

    return {
        "turn_artifacts": [r.model_dump(mode="json") for r in new_refs],
        "messages": new_messages,
        "dedup_ledger": dedup.export_state(),
        "dedup_bounds_ledger": dedup.export_bounds_state(),
        "steps_taken": steps_taken,
        "stalled_rounds": stalled_rounds,
        "cache_hits": rt.get_turn_cache_hits(),
        "detected_changepoints": detected_cps,
        "need_spf_off_bar": need_spf_off_bar,
        "causal_context": causal_context,
        "causal_chart_artifact_id": causal_chart_id,
        "working_memory": memory.model_dump(mode="json"),
        "goals": [g.model_dump(mode="json") for g in goals],
    }


# ============================================================================
# Node 4: closure_gate_node
# ============================================================================


def closure_gate_node(
    state: AgentGraphState,
    rt: ToolRuntime,
) -> dict[str, Any]:
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    goals = [GoalItem.model_validate(g) for g in (state.get("goals") or [])]
    budget = BudgetConfig.model_validate(state.get("budget") or {})
    target_ds_ids = resolve_target_dataset_ids(intent, mounts)

    turn_refs: list[ArtifactRef] = [
        a if isinstance(a, ArtifactRef) else ArtifactRef.model_validate(a)
        for a in (state.get("turn_artifacts") or [])
    ]
    seen_ids = {r.artifact_id for r in turn_refs}
    effective_artifacts: list[ArtifactRef | ToolArtifact] = list(turn_refs)
    for aid in state.get("reused_artifact_ids") or []:
        if aid not in seen_ids:
            loaded = rt.load_artifact(aid)
            if loaded is not None:
                seen_ids.add(aid)
                effective_artifacts.append(loaded)

    started = float(state.get("started_at_monotonic") or time.perf_counter())
    elapsed_s = max(0.0, time.perf_counter() - started)
    steps_taken = int(state.get("steps_taken") or 0)
    stalled_rounds = int(state.get("stalled_rounds") or 0)
    gate_loopbacks = int(state.get("gate_loopbacks") or 0)
    usage = get_turn_llm_usage()
    causal_ctx = state.get("causal_context") or {}

    bind_log_context(node_name="closure_gate", step_no=steps_taken)

    outcome = evaluate_cyclic_closure_gate(
        primary_intent=intent.primary_intent,
        goals=goals,
        artifacts=effective_artifacts,
        required_dataset_ids=target_ds_ids,
        steps_taken=steps_taken,
        elapsed_seconds=elapsed_s,
        budget=budget,
        llm_calls_count=usage["llm_calls"],
        stalled_rounds=stalled_rounds,
        gate_loopbacks=gate_loopbacks,
        need_spf_off_bar=bool(state.get("need_spf_off_bar")),
        causal_evaluation=causal_ctx.get("causal_evaluation"),
        hypothesis_rounds=int(causal_ctx.get("hypothesis_rounds") or 1),
        plan_action=state.get("plan_action"),
    )

    rt.logger.emit(
        "agent_trace",
        "closure_gate_evaluated",
        {
            "analysis_id": state["analysis_id"],
            "verdict": outcome.verdict,
            "stop_reason": outcome.stop_reason,
            "missing_evidence": outcome.missing_evidence,
            "gate_loopbacks": gate_loopbacks,
            "steps_taken": steps_taken,
        },
    )

    updates: dict[str, Any] = {
        "gate_outcome": outcome.model_dump(mode="json"),
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
    }

    if outcome.verdict == "LOOPBACK_TO_PLANNER":
        next_loops = gate_loopbacks + 1
        updates["gate_loopbacks"] = next_loops
        emit_turn_event(
            "gate_loopback",
            state,
            node="closure_gate",
            step_no=steps_taken,
            payload={
                "loop_round": next_loops,
                "max_gate_loops": 2,
                "missing_evidence": list(outcome.missing_evidence),
                "rejection_reasons": list(outcome.rejection_reasons),
                "remediation_hint": outcome.remediation_hint,
                "remaining_step_budget": max(0, budget.max_steps - steps_taken),
                "ui_step_label": f"门禁回环补证 ({next_loops}/2)",
            },
        )
    elif outcome.verdict == "BUDGET_FREEZE":
        updates["is_frozen"] = True
        updates["turn_status"] = "PARTIAL_BUDGET"

    return updates


def route_after_closure_gate(
    state: AgentGraphState,
) -> Literal["harness_planner", "synthesize_and_verify"]:
    verdict = (state.get("gate_outcome") or {}).get("verdict")
    if verdict == "LOOPBACK_TO_PLANNER":
        return "harness_planner"
    return "synthesize_and_verify"


# ============================================================================
# Node 5: synthesize_and_verify_node
# ============================================================================


def synthesize_and_verify_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
) -> dict[str, Any]:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    steps_taken = int(state.get("steps_taken") or 0)
    repair_attempts = int(state.get("repair_attempts") or 0)
    bind_log_context(node_name="synthesize_and_verify", step_no=steps_taken + 1 + repair_attempts)

    analysis_id = state["analysis_id"]
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    fast_mode = state.get("fast_terminal_mode") or "NONE"

    # Fast-Path 1: 纯 SESSION_CONTROL 会话控制指令
    if fast_mode == "SESSION_CONTROL":
        act_briefs: list[str] = []
        for act in intent.control_actions:
            if act.get("action") == "exclude_value":
                act_briefs.append(f"剔除 `{act.get('field')}`={act.get('value')}")
            elif act.get("action") == "assign_role_arm":
                act_briefs.append(f"`{act.get('dataset_id')}` 设为 {act.get('role_arm')}")
            else:
                act_briefs.append(str(act.get("action") or act))
        ctrl_summary = (
            f"已应用会话控制配置：{'；'.join(act_briefs)}，后续查询将自动生效。"
            if act_briefs
            else "已执行会话控制指令，后续查询将自动生效。"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="CONCLUSIVE",
            stop_reason="SESSION_CONTROL_APPLIED",
            direct_answer=f"已执行会话控制指令：{intent.control_actions}，后续查询将自动生效。",
            chat_summary=sanitize_chat_summary_text(ctrl_summary),
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "turn_status": "COMPLETED",
        }

    # Fast-Path 2: 硬超域物理边界 OOS 诚实拒答
    if fast_mode == "OOS_REFUSAL":
        oos_summary = (
            "当前问题超出已挂载 L1 SRS / L2 537 数据域，无法从现有 CSV 直接定界。\n"
            "- 证据缺口：涉及 L3 信令、硬件告警或核心网等域外信息\n"
            "- 排查建议：结合网管告警与 L3 RRC 信令跟踪进一步定位"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="FACT_ONLY_NEED_EXPERT",
            stop_reason="OUT_OF_SCOPE_HONEST_REFUSAL",
            direct_answer=(
                "当前问题涉及超出 L1 SRS（及已挂载 L2 537）数据域的信息（如 L3 信令/硬件告警/核心网事件），"
                "系统无法从当前 CSV 证据直接定界，请结合网管告警或信令跟踪进一步排查。"
            ),
            chat_summary=oos_summary,
            boundary_and_gaps=["问题超出已接入数据源覆盖范围"],
            suggested_expert_actions=["检查对应基站网管告警与 L3 RRC 信令跟踪"],
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "turn_status": "COMPLETED_FACT_ONLY",
        }

    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    datasets = [DatasetAsset.model_validate(d) for d in (state.get("datasets") or [])]
    eff_scope = ScopeFilter.model_validate(state.get("scope") or {})
    budget = BudgetConfig.model_validate(state.get("budget") or {})

    # 按序按 ID 去重加载完整 ToolArtifact（本轮新产物 + 跨轮零重算复用产物，不在 State 中驻留原始 JSON）
    ordered_aids: list[str] = []
    for aid in state.get("reused_artifact_ids") or []:
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)
    for raw_ref in state.get("turn_artifacts") or []:
        aid = raw_ref.artifact_id if isinstance(raw_ref, ArtifactRef) else str(raw_ref.get("artifact_id") or "")
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)

    loaded_artifacts: list[ToolArtifact] = []
    for aid in ordered_aids:
        art = rt.load_artifact(aid)
        if art is not None:
            loaded_artifacts.append(art)

    subj_summary = memory.background.compile_subject_assertion_summary() or intent.detected_subject_assertion
    ctx = AnalysisContext(
        trace_id=state["trace_id"],
        session_id=state["session_id"],
        analysis_id=analysis_id,
        parent_analysis_id=state.get("parent_analysis_id"),
        question=state["question"],
        datasets=datasets,
        mounts=mounts,
        mount_config_hash=str(state.get("mount_config_hash") or ""),
        intent=intent,
        inherited_context=memory.to_legacy_inherited_context(),
        scope=eff_scope,
        primary_grain=intent.start_grain,
        execution_mode="PLAYBOOK" if intent.matched_playbook_id else "EXPLORATORY",
        subject_assertion=subj_summary,
        budget=budget,
    )

    gate_out = state.get("gate_outcome") or {}
    stop_reason = str(gate_out.get("stop_reason") or "GOALS_VERIFIED")
    is_frozen = bool(state.get("is_frozen") or gate_out.get("verdict") == "BUDGET_FREEZE")
    missing_descs = list(gate_out.get("missing_descriptions") or gate_out.get("rejection_reasons") or [])

    step_out = run_synthesis_superstep(
        rt=rt,
        llm_client=llm_client,
        ctx=ctx,
        memory=memory,
        plan_action=str(state.get("plan_action") or ""),
        artifacts=loaded_artifacts,
        stop_reason=stop_reason,
        is_frozen=is_frozen,
        gate_missing_descriptions=missing_descs,
        causal_context=state.get("causal_context"),
        repair_attempts=repair_attempts,
        prev_draft_report=state.get("draft_report_template"),
        prev_draft_chat=state.get("draft_chat_summary_template"),
        prev_diagnostics=state.get("verifier_diagnostics"),
    )

    usage = get_turn_llm_usage()

    if step_out["needs_repair"]:
        next_attempt = int(step_out["repair_attempts"])
        emit_turn_event(
            "verifier_repair",
            state,
            node="synthesize_and_verify",
            step_no=steps_taken + next_attempt,
            payload={
                "attempt": next_attempt,
                "max_repairs": MAX_VERIFIER_REPAIRS,
                "target_field": step_out["target_field"],
                "diagnostics": step_out["verifier_diagnostics"],
                "action": "SELF_REPAIR_RETRY",
                "ui_step_label": f"核验自修复 ({next_attempt}/{MAX_VERIFIER_REPAIRS})",
            },
        )
        return {
            "repair_attempts": next_attempt,
            "draft_report_template": step_out["draft_report_template"],
            "draft_chat_summary_template": step_out["draft_chat_summary_template"],
            "verifier_diagnostics": step_out["verifier_diagnostics"],
            "causal_context": step_out["causal_context"],
            "final_report": None,
            "llm_calls_count": usage["llm_calls"],
            "llm_tokens_in": usage["llm_tokens_in"],
            "llm_tokens_out": usage["llm_tokens_out"],
        }

    final_rep: FinalReport = step_out["final_report"]
    if final_rep.output_mode == "PARTIAL_BUDGET":
        final_status: Literal["COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"] = "PARTIAL_BUDGET"
    elif final_rep.output_mode == "CONCLUSIVE":
        final_status = "COMPLETED"
    else:
        final_status = "COMPLETED_FACT_ONLY"

    return {
        "final_report": final_rep.model_dump(mode="json"),
        "causal_context": step_out["causal_context"],
        "repair_attempts": int(step_out["repair_attempts"]),
        "verifier_diagnostics": [],
        "turn_status": final_status,
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
    }


def route_after_verify(
    state: AgentGraphState,
) -> Literal["repair_loop", "end"]:
    if state.get("final_report") is None:
        return "repair_loop"
    return "end"
