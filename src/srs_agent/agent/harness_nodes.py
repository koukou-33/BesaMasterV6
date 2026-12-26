"""LangGraph 有状态环图核心节点与条件边路由实现（v7.0-Lean CodeAgent 主轨 + v6.2 旧轨兼容重导出）。

主轨架构（BesaMaster v7.0-Lean / v7.1+ 统一单环 CodeAgent）：
- Node 1 (`v70_intake_node`)：0-LLM 前置门禁、物理工作区元数据快照与历史产物索引
- Node 2 (`v70_investigator_node`)：统一调查员 Agent（SQL-First / 统计 / 制图 / 知识技能）
- Node 3 (`v70_tool_executor_node`)：已拆分至 `v70_executor_node.py` 并在底部显式重导出
- Node 4 (`v70_critic_gate_node`)：双层防迎合/防漏查批判门禁
- Node 5 (`v70_synthesizer_node`)：双账本验证合成与会话上下文写回

v6.2 确定性/Playbook 五节点旧轨已拆分至 `v62_legacy_nodes.py`，并在本模块底部显式重导出，
以保证 `graph.py`、`evals/` 及全量测试 100% 向后兼容。
"""

from __future__ import annotations

import contextlib
import contextvars
import datetime as dt
import hashlib
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import duckdb
from langgraph.config import get_stream_writer
from langgraph.types import interrupt  # noqa: F401  (monkeypatch hook for v70_executor_node)

from ..cancel import get_active_cancel_token
from ..data.duckdb_session import _SCHEMA_CACHE
from ..data.header_norm import sql_ident
from ..knowledge.playbook import PlaybookLibrary
from ..knowledge.skills import SkillRegistry, run_load_skill  # noqa: F401
from ..llm.client import InternalLLMClient
from ..logging_ctx import (
    bind_log_context,
    get_turn_llm_usage,
    get_turn_prompt_cache_hit_tokens,
)
from ..reporting.renderer import render_final_report_markdown
from ..reporting.templates_by_intent import sanitize_chat_summary_text
from ..schemas import (
    ArtifactRef,
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    DomainFact,
    DrillLevel,
    FactCategory,
    FinalReport,
    FocusFrame,
    IntentParseResult,
    InvestigationPlan,
    InvestigationStage,
    PlanAction,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
    sanitize_json_value,
)
from ..tools.discover_workspace import run_discover_workspace  # noqa: F401
from ..tools.drilldown_and_sql import (
    _open_session_duckdb_compat,
    run_explain_result,  # noqa: F401
    run_safe_sql_tool,  # noqa: F401
)
from ..tools.joint_analysis import run_joint_ambr_analysis  # noqa: F401
from ..tools.registry import ToolRuntime
from ..tools.render_chart import run_emit_chart  # noqa: F401
from ..tools.stat_tools import run_stat_tool  # noqa: F401
from .crnti_topology import (
    evaluate_udt_cdt_crosscheck,
    profile_crnti_topology,
)
from .critic_gate import (
    classify_boundary_mode,
    evaluate_critic_gate,
    evaluate_dispersion_signal_flags,
)
from .focus_cohort import (
    extract_hypothesis_ledger_update,
    format_focus_cohort_brief,
    format_hypothesis_ledger_brief,
    inject_cohort_and_ledger_into_turn_context,
    merge_hypothesis_ledger,
)
from .investigator import (
    build_static_system_prompt,
    build_turn_user_context,
    is_carried_confounder_audit_applicable,
    run_investigator_step,
    strip_reasoning_content_from_messages,
)
from .memory import (
    normalize_incoming_fact,
    parse_fact_from_raw_text,
    sync_focus_state_25_on_turn,
    sync_legacy_subject_assertion_into_memory,
)
from .redlines import check_v70_intake_redlines, classify_session_mount_topology
from .state import AgentGraphState, default_v70_state_fields
from .synthesizer import synthesize_v70_report

EventCallback = Callable[[str, dict[str, Any]], None]

_CTX_TURN_EVENT_CALLBACK: contextvars.ContextVar[EventCallback | None] = contextvars.ContextVar(
    "turn_event_callback",
    default=None,
)


class ReasoningContentBuffer:
    """Turn-scoped in-memory side-channel for DeepSeek-Reasoner intra-turn `reasoning_content`.

    Keeps `reasoning_content` strictly in RAM (keyed by stable `assistant_msg["tool_calls"][0]["id"]`
    with index fallback) so `AgentGraphState` and SQLite checkpoints stay 0 B `reasoning_content` at all times.
    """

    def __init__(self) -> None:
        self._by_key: dict[str, str] = {}

    @staticmethod
    def message_key(msg: dict[str, Any], idx: int) -> str:
        tcs = msg.get("tool_calls")
        if isinstance(tcs, list) and tcs:
            first = tcs[0]
            if isinstance(first, dict):
                tc_id = str(first.get("id") or "").strip()
                if tc_id:
                    return f"tc:{tc_id}"
        return f"idx:{idx}"

    def clear(self) -> None:
        self._by_key.clear()

    def store_from_messages(self, messages: list[dict[str, Any]]) -> None:
        last_user_idx = -1
        for i, m in enumerate(messages or []):
            if isinstance(m, dict) and str(m.get("role") or "").strip().lower() == "user":
                last_user_idx = i
        for i, m in enumerate(messages or []):
            if i <= last_user_idx or not isinstance(m, dict):
                continue
            if str(m.get("role") or "").strip().lower() != "assistant":
                continue
            rc = m.get("reasoning_content")
            if isinstance(rc, str) and rc:
                self._by_key[self.message_key(m, i)] = rc

    def hydrate_messages(self, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        last_user_idx = -1
        for i, m in enumerate(messages or []):
            if isinstance(m, dict) and str(m.get("role") or "").strip().lower() == "user":
                last_user_idx = i
        out: list[dict[str, Any]] = []
        for i, m in enumerate(messages or []):
            if not isinstance(m, dict):
                out.append(m)
                continue
            cp = dict(m)
            if i > last_user_idx and str(cp.get("role") or "").strip().lower() == "assistant":
                if not cp.get("reasoning_content"):
                    rc = self._by_key.get(self.message_key(cp, i))
                    if rc:
                        cp["reasoning_content"] = rc
            out.append(cp)
        return out


_CTX_REASONING_BUFFER: contextvars.ContextVar[ReasoningContentBuffer | None] = contextvars.ContextVar(
    "turn_reasoning_content_buffer",
    default=None,
)


def get_active_reasoning_buffer() -> ReasoningContentBuffer | None:
    return _CTX_REASONING_BUFFER.get()


@contextlib.contextmanager
def turn_reasoning_buffer_scope() -> Any:
    """Context manager scoping a fresh in-memory `ReasoningContentBuffer` for a single turn/resume."""
    buf = ReasoningContentBuffer()
    token = _CTX_REASONING_BUFFER.set(buf)
    try:
        yield buf
    finally:
        buf.clear()
        _CTX_REASONING_BUFFER.reset(token)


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



# ============================================================================
# BesaMaster v7.0-Lean: Unified Single-Loop CodeAgent Nodes (Nodes 1 ~ 5)
# ============================================================================

def is_v70_codeagent_enabled(llm_client: Any, settings: Any | None = None) -> bool:
    """判定是否启用 BesaMaster v7.0-Lean 统一单环 CodeAgent 主轨。

    100% 保护存量兼容：
    - `settings.playbook_only=True` -> False（强制走 v6.2 确定性 Playbook 轨）
    - 离线模式（`is_live=False`）或仅实现 `chat_json()` 的旧 mock LLM -> False（100% 走 v6.2 旧轨）
    - 在线且具备 `chat_messages` 能力的 LLM 客户端 -> True（走 v7.0 单环 CodeAgent 轨）
    """
    if settings is not None and bool(getattr(settings, "playbook_only", False)):
        return False
    return bool(
        llm_client is not None
        and bool(getattr(llm_client, "is_live", False))
        and callable(getattr(llm_client, "chat_messages", None))
    )


def _compute_subentity_dispersion_signal(
    con: duckdb.DuckDBPyConnection,
    meta: dict[str, Any],
    recipes: dict[str, dict[str, Any]],
    active_vector_dims: dict[str, int],
) -> dict[str, Any]:
    """Pure DuckDB single-shot lightweight dispersion probe (<15ms) over L1 SRS narrow columns.

    Computes:
    - Cross-resource RSRP spread within same `(bwpId, freqUserRbNum)` sounding rounds:
      `delta_p50_spread_db`, `p90_spread_db`, `p50_spread_db`, `min_pre_sinr_db`, `cross_bandwidth_only`
    - Cross-stream BFGain spread across active `instBfSinrGain[0..K-1]`:
      `delta_p50_bfgain_spread_db`, `p90_bfgain_spread_db`, `active_bfgain_dims`
    """
    if not meta.get("has_l1"):
        return {}
    rec = recipes.get("v_l1_srs_valid") or recipes.get("v_l1_srs_resource")
    if not isinstance(rec, dict) or not rec.get("read_src_sql"):
        return {}

    read_src_sql = str(rec["read_src_sql"])
    where_sql = str(rec.get("where_sql") or "TRUE")
    merged_sentinels: dict[str, list[Any]] = rec.get("merged_sentinels") or {}
    l1_cols = [str(c) for c in (meta.get("l1_columns") or rec.get("columns") or [])]
    l1_col_by_low = {c.lower(): c for c in l1_cols}

    sig: dict[str, Any] = {}

    def _clean_num_expr(col_real: str, lo: float, hi: float) -> str:
        q = sql_ident(col_real)
        s_vals = merged_sentinels.get(col_real) or []
        sent_clause = ""
        if s_vals:
            lits = ", ".join(str(v) for v in s_vals if isinstance(v, (int, float)))
            if lits:
                sent_clause = f" AND TRY_CAST(src.{q} AS DOUBLE) NOT IN ({lits})"
        return (
            f"CASE WHEN TRY_CAST(src.{q} AS DOUBLE) BETWEEN {lo} AND {hi}{sent_clause} "
            f"THEN TRY_CAST(src.{q} AS DOUBLE) ELSE NULL END"
        )

    # Part A: Cross-resource RSRP spread within same (bwpId, freqUserRbNum) & sounding round
    res_col = l1_col_by_low.get("resourceid")
    rsrp_col = l1_col_by_low.get("usrrsrp")
    sinr_col = l1_col_by_low.get("presinr")
    if res_col and rsrp_col:
        ds_expr = "src.dataset_id" if "dataset_id" in l1_col_by_low else "'ds'"
        cell_expr = f"src.{sql_ident(l1_col_by_low['cell_key'])}" if "cell_key" in l1_col_by_low else "'c'"
        crnti_expr = f"src.{sql_ident(l1_col_by_low['crnti'])}" if "crnti" in l1_col_by_low else "0"
        if "sounding_round_id" in l1_col_by_low:
            rnd_expr = f"src.{sql_ident(l1_col_by_low['sounding_round_id'])}"
        elif "radio_slot" in l1_col_by_low:
            rnd_expr = f"FLOOR(COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), 0.0) / 80.0)"
        elif "file_row_id" in l1_col_by_low:
            rnd_expr = f"FLOOR(COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0) / 4.0)"
        else:
            rnd_expr = "0"
        bwp_expr = f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['bwpid'])} AS BIGINT), -1)" if "bwpid" in l1_col_by_low else "0"
        rb_expr = f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['frequserrbnum'])} AS BIGINT), -1)" if "frequserrbnum" in l1_col_by_low else "0"
        ord_expr = (
            f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), "
            f"TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0)"
            if ("radio_slot" in l1_col_by_low and "file_row_id" in l1_col_by_low)
            else (
                f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), 0.0)"
                if "radio_slot" in l1_col_by_low
                else (
                    f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0)"
                    if "file_row_id" in l1_col_by_low
                    else "0.0"
                )
            )
        )
        rsrp_clean = _clean_num_expr(rsrp_col, -200.0, 100.0)
        sinr_clean = _clean_num_expr(sinr_col, -50.0, 80.0) if sinr_col else "NULL::DOUBLE"
        res_q = sql_ident(res_col)
        try:
            res_row = con.execute(
                f"""
                WITH rounds AS (
                    SELECT
                        {ds_expr} AS _ds,
                        {cell_expr} AS _cell,
                        {crnti_expr} AS _crnti,
                        {rnd_expr} AS _rnd,
                        {bwp_expr} AS _bwp,
                        {rb_expr} AS _rb,
                        MAX({rsrp_clean}) - MIN({rsrp_clean}) AS spread_db,
                        MIN({sinr_clean}) AS min_sinr,
                        MIN({ord_expr}) AS ord_val
                    FROM {read_src_sql} AS src
                    WHERE ({where_sql}) AND src.{res_q} IS NOT NULL
                    GROUP BY 1, 2, 3, 4, 5, 6
                    HAVING COUNT(DISTINCT src.{res_q}) >= 2
                       AND COUNT({rsrp_clean}) >= 2
                ),
                ranked AS (
                    SELECT
                        spread_db,
                        min_sinr,
                        ROW_NUMBER() OVER (ORDER BY ord_val) AS rn,
                        COUNT(*) OVER () AS tot
                    FROM rounds
                )
                SELECT
                    COUNT(*) AS round_cnt,
                    QUANTILE_CONT(spread_db, 0.50) AS p50_spread,
                    QUANTILE_CONT(spread_db, 0.90) AS p90_spread,
                    MAX(spread_db) AS max_spread,
                    CASE WHEN COUNT(min_sinr) >= 10
                         THEN QUANTILE_CONT(min_sinr, 0.10)
                         ELSE MIN(min_sinr) END AS min_pre_sinr,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn <= tot / 2.0) AS h1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot / 2.0) AS h1_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot / 2.0) AS h2_p50,
                    COUNT(*) FILTER (WHERE rn > tot / 2.0) AS h2_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn <= tot * 0.25) AS q1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot * 0.25) AS q1_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_n,
                    QUANTILE_CONT(spread_db, 0.50) FILTER (WHERE rn > tot * 0.75) AS q4_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.75) AS q4_n
                FROM ranked
                """
            ).fetchone()
            if res_row and int(res_row[0] or 0) > 0:
                round_cnt = int(res_row[0])
                p50_sp = float(res_row[1]) if res_row[1] is not None else 0.0
                p90_sp = float(res_row[2]) if res_row[2] is not None else 0.0
                max_sp = float(res_row[3]) if res_row[3] is not None else 0.0
                min_sinr_v = float(res_row[4]) if res_row[4] is not None else None
                h1_p50, h1_n = res_row[5], int(res_row[6] or 0)
                h2_p50, h2_n = res_row[7], int(res_row[8] or 0)
                delta_half = (
                    abs(float(h2_p50) - float(h1_p50))
                    if (h1_p50 is not None and h2_p50 is not None and h1_n >= 2 and h2_n >= 2)
                    else 0.0
                )
                q_vals: list[float] = []
                for qp_idx, qn_idx in ((9, 10), (11, 12), (13, 14), (15, 16)):
                    if res_row[qp_idx] is not None and int(res_row[qn_idx] or 0) >= 3:
                        q_vals.append(float(res_row[qp_idx]))
                delta_q = (max(q_vals) - min(q_vals)) if len(q_vals) >= 2 else 0.0
                delta_p50 = max(delta_half, delta_q)
                sig["same_bw_multi_res_rounds"] = round_cnt
                sig["p50_spread_db"] = round(p50_sp, 2)
                sig["p90_spread_db"] = round(p90_sp, 2)
                sig["max_spread_db"] = round(max_sp, 2)
                sig["delta_p50_spread_db"] = round(delta_p50, 2)
                if min_sinr_v is not None:
                    sig["min_pre_sinr_db"] = round(min_sinr_v, 2)
                sig["cross_bandwidth_only"] = False
            else:
                sig["same_bw_multi_res_rounds"] = 0
                sig["cross_bandwidth_only"] = True
        except Exception:
            pass

    # Part B: Cross-stream instBfSinrGain[0..K-1] spread (lambda-free list_max / list_min)
    bf_idx_cols: list[tuple[int, str]] = []
    bf_pat = re.compile(r"^instBfSinrGain\[(\d+)\]$", re.IGNORECASE)
    for c in l1_cols:
        m = bf_pat.match(c)
        if m:
            bf_idx_cols.append((int(m.group(1)), c))
    bf_idx_cols.sort(key=lambda x: x[0])
    active_bf_k = int(active_vector_dims.get("instBfSinrGain") or 0)
    if active_bf_k >= 2:
        bf_idx_cols = [pair for pair in bf_idx_cols if pair[0] < active_bf_k]
    else:
        bf_idx_cols = bf_idx_cols[:8]

    if len(bf_idx_cols) >= 2:
        clean_terms = [_clean_num_expr(cname, -100.0, 100.0) for _, cname in bf_idx_cols]
        list_expr = "[" + ", ".join(clean_terms) + "]"
        cnt_expr = " + ".join(f"(CASE WHEN ({t}) IS NOT NULL THEN 1 ELSE 0 END)" for t in clean_terms)
        ord_bf_expr = (
            f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['radio_slot'])} AS DOUBLE), 0.0)"
            if "radio_slot" in l1_col_by_low
            else (
                f"COALESCE(TRY_CAST(src.{sql_ident(l1_col_by_low['file_row_id'])} AS DOUBLE), 0.0)"
                if "file_row_id" in l1_col_by_low
                else "0.0"
            )
        )
        try:
            bf_row = con.execute(
                f"""
                WITH bf_rows AS (
                    SELECT
                        (list_max({list_expr}) - list_min({list_expr})) AS bf_spread,
                        {ord_bf_expr} AS ord_val
                    FROM {read_src_sql} AS src
                    WHERE ({where_sql}) AND ({cnt_expr}) >= 2
                ),
                ranked AS (
                    SELECT
                        bf_spread,
                        ROW_NUMBER() OVER (ORDER BY ord_val) AS rn,
                        COUNT(*) OVER () AS tot
                    FROM bf_rows
                    WHERE bf_spread IS NOT NULL
                )
                SELECT
                    COUNT(*) AS bf_cnt,
                    QUANTILE_CONT(bf_spread, 0.50) AS p50_bf,
                    QUANTILE_CONT(bf_spread, 0.90) AS p90_bf,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn <= tot / 2.0) AS h1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot / 2.0) AS h1_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot / 2.0) AS h2_p50,
                    COUNT(*) FILTER (WHERE rn > tot / 2.0) AS h2_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn <= tot * 0.25) AS q1_p50,
                    COUNT(*) FILTER (WHERE rn <= tot * 0.25) AS q1_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.25 AND rn <= tot * 0.50) AS q2_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.50 AND rn <= tot * 0.75) AS q3_n,
                    QUANTILE_CONT(bf_spread, 0.50) FILTER (WHERE rn > tot * 0.75) AS q4_p50,
                    COUNT(*) FILTER (WHERE rn > tot * 0.75) AS q4_n
                FROM ranked
                """
            ).fetchone()
            if bf_row and int(bf_row[0] or 0) > 0:
                p50_bf = float(bf_row[1]) if bf_row[1] is not None else 0.0
                p90_bf = float(bf_row[2]) if bf_row[2] is not None else 0.0
                h1_p50, h1_n = bf_row[3], int(bf_row[4] or 0)
                h2_p50, h2_n = bf_row[5], int(bf_row[6] or 0)
                delta_half_bf = (
                    abs(float(h2_p50) - float(h1_p50))
                    if (h1_p50 is not None and h2_p50 is not None and h1_n >= 2 and h2_n >= 2)
                    else 0.0
                )
                q_bf: list[float] = []
                for qp_idx, qn_idx in ((7, 8), (9, 10), (11, 12), (13, 14)):
                    if bf_row[qp_idx] is not None and int(bf_row[qn_idx] or 0) >= 3:
                        q_bf.append(float(bf_row[qp_idx]))
                delta_q_bf = (max(q_bf) - min(q_bf)) if len(q_bf) >= 2 else 0.0
                sig["active_bfgain_dims"] = len(bf_idx_cols)
                sig["p50_bfgain_spread_db"] = round(p50_bf, 2)
                sig["p90_bfgain_spread_db"] = round(p90_bf, 2)
                sig["delta_p50_bfgain_spread_db"] = round(max(delta_half_bf, delta_q_bf), 2)
        except Exception:
            pass

    if not sig:
        return {}
    res_tear, stream_tear = evaluate_dispersion_signal_flags(sig)
    sig["resource_tearing_detected"] = bool(res_tear)
    sig["stream_tearing_detected"] = bool(stream_tear)
    return sanitize_json_value(sig)


def _snapshot_workspace_metadata(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount],
    scope: ScopeFilter | None,
    compute_dispersion: bool = True,
    active_cohort_recipe: dict[str, Any] | Any | None = None,
) -> dict[str, Any]:
    """Wave 1 + v7.2 极速只读工作区元数据快照：
    采集全部语义视图列名、活跃向量维数 [0..K-1]、自动检出哨兵、scale 双口径列、轻量防稀释撕裂信号与 OPT-09 焦点子集行数。
    """
    empty: dict[str, Any] = {
        "active_view_columns": {},
        "available_views": [],
        "active_vector_dims": {},
        "auto_detected_sentinels": {},
        "scaled_columns": {},
        "subentity_dispersion_signal": {},
        "crnti_topology": {},
        "focus_cohort_recipe": None,
        "focus_cohort_rows": None,
        "focus_segment_window_rows": None,
        "focus_cohort_warning": None,
    }
    if not dataset_ids:
        return empty
    try:
        sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
        has_cohort = active_cohort_recipe is not None
        with _open_session_duckdb_compat(
            rt.db,
            catalog=rt.catalog,
            dataset_ids=dataset_ids,
            mounts=mounts,
            scope=scope,
            catalog_sentinels=sentinels_map,
            threads=1,
            memory_limit="256MB",
            defer_views=not has_cohort,
            active_cohort_recipe=active_cohort_recipe,
        ) as (con, meta):
            view_cols: dict[str, list[str]] = {}
            recipes: dict[str, dict[str, Any]] = meta.get("_view_recipes") or {}
            ordered_vnames = (
                "v_l1_ue_sounding_round",
                "v_l1_srs_resource",
                "v_l1_srs_valid",
                "v_l1_timefreq_ni",
                "v_l1_srs_raw",
                "v_audit_rows",
                "v_l2_537_tti",
                "v_l2_537_valid",
            )
            for vname in ordered_vnames:
                rec = recipes.get(vname)
                if isinstance(rec, dict) and rec.get("columns"):
                    view_cols[vname] = [str(c) for c in rec["columns"]]
            for vname, rec in recipes.items():
                if vname not in view_cols and isinstance(rec, dict) and rec.get("columns"):
                    view_cols[str(vname)] = [str(c) for c in rec["columns"]]
            if not view_cols.get("v_l1_srs_valid") and meta.get("l1_columns"):
                view_cols["v_l1_srs_valid"] = [str(c) for c in meta["l1_columns"]]
            if not view_cols.get("v_l2_537_valid") and meta.get("l2_columns"):
                view_cols["v_l2_537_valid"] = [str(c) for c in meta["l2_columns"]]
            if meta.get("focus_cohort_columns"):
                view_cols["v_focus_cohort"] = [str(c) for c in meta["focus_cohort_columns"]]
            if meta.get("focus_segment_window_columns"):
                view_cols["v_focus_segment_window"] = [str(c) for c in meta["focus_segment_window_columns"]]

            available_views: list[str] = []
            raw_av = meta.get("available_views")
            if isinstance(raw_av, list) and raw_av:
                available_views = [str(v) for v in raw_av if str(v) and str(v) != "v_l1_srs_arrays"]
            else:
                if meta.get("has_l1"):
                    available_views.extend(
                        [
                            "v_l1_ue_sounding_round",
                            "v_l1_srs_resource",
                            "v_l1_srs_valid",
                            "v_l1_timefreq_ni",
                            "v_l1_srs_raw",
                            "v_audit_rows",
                        ]
                    )
                if meta.get("has_l2"):
                    available_views.extend(["v_l2_537_tti", "v_l2_537_valid"])
                if meta.get("has_l1") and meta.get("has_l2"):
                    available_views.append("v_segment_window")

            # Active Vector Dimensions [0..K-1]
            active_vector_dims: dict[str, int] = {}
            raw_dims = meta.get("active_vector_dims")
            if isinstance(raw_dims, dict) and raw_dims:
                for k_fam, v_dim in raw_dims.items():
                    try:
                        vi = int(v_dim)
                        if vi > 0:
                            active_vector_dims[str(k_fam)] = vi
                    except (TypeError, ValueError):
                        continue
            elif meta.get("has_l1"):
                l1_cols = [str(c) for c in (meta.get("l1_columns") or view_cols.get("v_l1_srs_valid") or [])]
                for fam in ("instBfSinrGain", "postSinrPerUe", "portFreqRsrpUser", "cheReliaRho"):
                    fam_re = re.compile(rf"^{re.escape(fam)}\[(\d+)\]$")
                    idxs = sorted(int(m.group(1)) for c in l1_cols if (m := fam_re.match(c)))
                    if idxs:
                        active_vector_dims[fam] = max(idxs) + 1

            # Auto-Detected Sentinels
            raw_auto_s = meta.get("auto_detected_sentinels")
            auto_detected_sentinels: dict[str, Any] = (
                sanitize_json_value(raw_auto_s) if isinstance(raw_auto_s, dict) else {}
            )

            # Scaled Columns (Raw vs Physical Caliber)
            raw_scaled = meta.get("scaled_columns")
            scaled_columns: dict[str, Any] = (
                sanitize_json_value(raw_scaled) if isinstance(raw_scaled, dict) else {}
            )
            if not scaled_columns and meta.get("has_l1") and callable(
                getattr(rt.catalog, "get_column_scale_offset", None)
            ):
                for c in meta.get("l1_columns") or view_cols.get("v_l1_srs_valid") or []:
                    try:
                        sc_info = rt.catalog.get_column_scale_offset(str(c), source_type="l1_srs")
                    except Exception:
                        sc_info = None
                    if sc_info is not None:
                        s_val, o_val, u_val = sc_info
                        if s_val is not None and (abs(float(s_val) - 1.0) > 1e-12 or abs(float(o_val or 0.0)) > 1e-12):
                            scaled_columns[str(c)] = {
                                "scale": float(s_val),
                                "offset": float(o_val or 0.0),
                                "unit": str(u_val or ""),
                            }

            dispersion_sig: dict[str, Any] = {}
            if compute_dispersion and meta.get("has_l1"):
                dispersion_sig = _compute_subentity_dispersion_signal(
                    con, meta, recipes, active_vector_dims
                )

            ue_layer_num_values: list[int] = []
            if meta.get("has_l1"):
                l1_rec = recipes.get("v_l1_srs_valid") or recipes.get("v_l1_srs_resource")
                l1_cols_all = [str(c) for c in (meta.get("l1_columns") or (l1_rec or {}).get("columns") or [])]
                ue_layer_col = next((c for c in l1_cols_all if c.lower() == "uelayernum"), None)
                if ue_layer_col and isinstance(l1_rec, dict) and l1_rec.get("read_src_sql"):
                    try:
                        ly_rows = con.execute(
                            f"SELECT DISTINCT TRY_CAST(src.{sql_ident(ue_layer_col)} AS INTEGER) AS lv "
                            f"FROM {l1_rec['read_src_sql']} AS src "
                            f"WHERE ({l1_rec.get('where_sql') or 'TRUE'}) "
                            f"AND TRY_CAST(src.{sql_ident(ue_layer_col)} AS INTEGER) > 0 "
                            f"ORDER BY 1 LIMIT 8"
                        ).fetchall()
                        ue_layer_num_values = sorted(
                            {int(r[0]) for r in ly_rows if r and r[0] is not None and int(r[0]) > 0}
                        )
                    except Exception:
                        ue_layer_num_values = []

            crnti_topology: dict[str, Any] = {}
            if compute_dispersion:
                try:
                    crnti_topology = profile_crnti_topology(con, meta, recipes)
                except Exception:
                    crnti_topology = {}

            return sanitize_json_value(
                {
                    "active_view_columns": view_cols,
                    "available_views": available_views,
                    "active_vector_dims": active_vector_dims,
                    "auto_detected_sentinels": auto_detected_sentinels,
                    "scaled_columns": scaled_columns,
                    "subentity_dispersion_signal": dispersion_sig,
                    "crnti_topology": crnti_topology,
                    "ue_layer_num_values": ue_layer_num_values,
                    "has_mixed_ue_layer_num": len(ue_layer_num_values) >= 2,
                    "focus_cohort_recipe": meta.get("focus_cohort_recipe"),
                    "focus_cohort_rows": meta.get("focus_cohort_rows"),
                    "focus_segment_window_rows": meta.get("focus_segment_window_rows"),
                    "focus_cohort_warning": meta.get("focus_cohort_warning"),
                }
            )
    except Exception:
        return empty


def _snapshot_active_view_columns(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount],
    scope: ScopeFilter | None,
) -> dict[str, list[str]]:
    """P0-1: 极速只读元数据快照（defer_views=True，零全表扫描），获取当前会话各活跃视图真实列名清单。"""
    snap = _snapshot_workspace_metadata(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        compute_dispersion=False,
    )
    cols = snap.get("active_view_columns")
    return dict(cols) if isinstance(cols, dict) else {}


_V70_SUPPLEMENT_INTERROGATIVE_RE = re.compile(
    r"(?:为什么|为何|怎么|怎样|如何|是否|有没有|是不是|对比|比较|差异|差距|排名|top|多少|变化|"
    r"分布|趋势|突变|异常|画|图|查一下|看看|分析一下|重算|重新查|验证一下|请查|\?|？)",
    re.IGNORECASE,
)


def _strip_reasoning_content_recursive(obj: Any) -> Any:
    """Gate D: 递归剥离任意层级字典中的 `reasoning_content` 键，确保检查点零字节残留。"""
    if isinstance(obj, dict):
        return {k: _strip_reasoning_content_recursive(v) for k, v in obj.items() if k != "reasoning_content"}
    if isinstance(obj, list):
        return [_strip_reasoning_content_recursive(item) for item in obj]
    return obj


def _trim_v70_checkpoint_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """在终态落盘前压缩过长的历史 tool 消息内容以控制 20 轮检查点体积 < 1MB，
    同时 100% 字节级保留 messages[0]（静态系统前缀）与 messages[1]（动态轮次上下文）正文，
    并 100% 彻底剥离所有消息（含嵌套字段）中的 `reasoning_content`（Gate D）。
    """
    out: list[dict[str, Any]] = []
    for idx, msg in enumerate(messages or []):
        cp = _strip_reasoning_content_recursive(dict(msg)) if isinstance(msg, dict) else msg
        if isinstance(cp, dict) and idx >= 2 and cp.get("role") == "tool":
            content = str(cp.get("content") or "")
            if len(content) > 1000:
                cp["content"] = content[:600] + "... [checkpoint_trimmed]"
        out.append(cp)
    return out


# ---------------- v7.0 Node 1: 0-LLM Intake Guard ----------------


def v70_intake_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None = None,
    playbooks: PlaybookLibrary | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 1：100% 0-LLM 硬入口护栏、SOL-01 双臂常驻锁与 RL-4 参考线索提取。"""
    del llm_client, playbooks  # Node 1 严禁调用任何 LLM（llm_calls == 0）

    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    session_id = state["session_id"]
    analysis_id = state["analysis_id"]
    question = state["question"]
    bind_log_context(node_name="v70_intake", step_no=0)

    sess = rt.db.get_session(session_id)
    if sess is None:
        raise ValueError(f"会话不存在: {session_id}")

    mounts = list(sess.mounted_datasets)
    datasets = [ds for m in mounts if (ds := rt.db.get_dataset(m.dataset_id)) is not None]
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    mount_hash = compute_mount_config_hash(mounts)

    known_cells, _, _ = get_cached_dataset_physical_meta(rt, enabled_ids)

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

    merged_scope = base_scope.model_dump()
    for fld, vals in memory.background.scope_constraints.exclude_values.items():
        cur_vals = list(merged_scope.get("exclude_values", {}).get(fld, []))
        for v in vals:
            if v not in cur_vals:
                cur_vals.append(v)
        merged_scope.setdefault("exclude_values", {})[fld] = cur_vals
    if scope_override is not None:
        for k, v in scope_override.model_dump(exclude_defaults=True).items():
            merged_scope[k] = v
    eff_scope = ScopeFilter.model_validate(merged_scope)

    # D5: 先通过统一挂载拓扑分类器识别 SINGLE_COUPLED_L1_L2，避免双独立 SINGLE (L1+L2) 误继承为 A/B 双臂
    pre_mount_topo = classify_session_mount_topology(datasets, mounts=mounts)
    # 从历史工作记忆/状态继承 SOL-01 / FocusState 2.5 双臂上下文
    prior_ab_map: dict[str, str] = dict(state.get("ab_arm_dataset_ids") or {})
    prior_has_ab = bool(state.get("has_ab_arms"))
    if pre_mount_topo.get("topology") == "SINGLE_COUPLED_L1_L2":
        prior_has_ab = False
        prior_ab_map = {}
    elif not prior_has_ab and memory.active_plan is not None:
        if getattr(memory.active_plan, "locked_arms", None):
            prior_ab_map = dict(memory.active_plan.locked_arms)
            if len(prior_ab_map) >= 2:
                prior_has_ab = True
        if not prior_has_ab and pre_mount_topo.get("has_ab_arms"):
            prior_has_ab = True
            prior_ab_map = dict(pre_mount_topo.get("ab_arm_dataset_ids") or {})

    intake = check_v70_intake_redlines(
        question,
        datasets=datasets,
        mounts=mounts,
        explicit_shortcut=state.get("explicit_shortcut"),
        scope=eff_scope,
        available_cells=known_cells,
        memory=memory,
        prior_has_ab_arms=prior_has_ab,
        prior_ab_arm_dataset_ids=prior_ab_map,
    )

    # 确定性执行 RL-2 会话控制指令（0-LLM）
    control_actions = list(intake.get("control_actions") or [])
    if control_actions:
        for act in control_actions:
            if act.get("action") == "exclude_value":
                fld = str(act["field"])
                val = act["value"]
                cur = list(base_scope.exclude_values.get(fld, []))
                if val not in cur:
                    cur.append(val)
                base_scope.exclude_values[fld] = cur
                eff_scope.exclude_values[fld] = list(cur)
                rt.db.update_session(session_id, active_scope=base_scope.model_dump())
            elif act.get("action") == "assign_role_arm":
                for m in mounts:
                    if m.dataset_id == act.get("dataset_id"):
                        m.role_arm = act["role_arm"]
                        rt.db.mount_dataset(m)
        sess = rt.db.get_session(session_id) or sess
        mounts = list(sess.mounted_datasets)
        mount_hash = compute_mount_config_hash(mounts)
        # 重新评估 SOL-01 双臂映射（防止 role_arm 指派后未同步）
        post_mount_topo = classify_session_mount_topology(datasets, mounts=mounts)
        if post_mount_topo.get("topology") == "SINGLE_COUPLED_L1_L2":
            prior_has_ab = False
            prior_ab_map = {}
        intake = check_v70_intake_redlines(
            question,
            datasets=datasets,
            mounts=mounts,
            explicit_shortcut=state.get("explicit_shortcut"),
            scope=eff_scope,
            available_cells=known_cells,
            memory=memory,
            prior_has_ab_arms=prior_has_ab,
            prior_ab_arm_dataset_ids=prior_ab_map,
        )

    # 0-LLM 背景事实抽取与 M1 记忆更新
    pre_active_ids = {f.fact_id for f in memory.background.active_facts()}
    extracted_facts, fact_residual = parse_fact_from_raw_text(
        question,
        known_cells=known_cells,
        source="USER_DIALOG",
        turn_id=analysis_id,
    )
    for fact in extracted_facts:
        norm_f = normalize_incoming_fact(fact, known_cells=known_cells, turn_id=analysis_id)
        memory.background.upsert_fact(norm_f)

    hints = dict(intake.get("preparsed_hints") or {})
    if hints.get("detected_assertion") and hints["detected_assertion"] != sess.subject_assertion:
        rt.db.update_session(session_id, subject_assertion=str(hints["detected_assertion"]))

    turn_wall_time_range: list[str] | None = None
    if hints.get("explicit_scope_reset"):
        eff_scope.wall_time_range = None
        eff_scope.slot_range = None
        eff_scope.rb_range = None
    elif (
        bool(hints.get("is_closed_observation_window"))
        and isinstance(hints.get("wall_time_range"), (list, tuple))
        and len(hints["wall_time_range"]) == 2
        and (scope_override is None or scope_override.wall_time_range is None)
    ):
        # D3: 闭合时间窗问句（如 `01:34:56内`/`期间`）仅下沉至本轮 eff_scope 与 turn_wall_time_range，
        # 严禁覆写持久 memory.active_plan.focus.wall_time_range 或 session.active_scope！
        w0_raw, w1_raw = hints["wall_time_range"][0], hints["wall_time_range"][1]
        w0 = str(w0_raw).strip() if w0_raw else None
        w1 = str(w1_raw).strip() if w1_raw else None
        if w0 or w1:
            eff_scope.wall_time_range = (w0, w1)
            turn_wall_time_range = [w0 or "", w1 or ""]

    post_active_facts = memory.background.active_facts()
    upserted_facts = [
        f.model_dump(mode="json")
        for f in post_active_facts
        if f.fact_id not in pre_active_ids or f.source_turn_id == analysis_id
    ]
    superseded_ids = [
        f.fact_id
        for f in memory.background.domain_facts
        if f.fact_id in pre_active_ids and f.status == "SUPERSEDED"
    ]
    if upserted_facts or superseded_ids:
        digest_tags = [f.display_text or f"{f.fact_key}={f.value}" for f in post_active_facts[:8]]
        emit_turn_event(
            "memory_updated",
            state,
            node="v70_intake",
            step_no=0,
            payload={
                "upserted_facts": upserted_facts,
                "superseded_fact_ids": superseded_ids,
                "active_facts_digest": digest_tags,
                "ui_step_label": f"更新背景知识 ({', '.join(digest_tags[:3])})" if digest_tags else "更新背景知识",
            },
        )

    mount_topology = str(intake.get("mount_topology") or pre_mount_topo.get("topology") or "SINGLE")
    has_ab_arms = bool(intake["has_ab_arms"])
    ab_arm_dataset_ids = dict(intake["ab_arm_dataset_ids"])
    user_restricted = bool(intake["user_restricted_single_arm"])
    target_ds_ids = list(intake["target_dataset_ids"])
    intake_route = str(intake["route"])
    fast_reason = str(intake["fast_terminal_mode"])

    # P1-3: Tier-0 纯背景事实补充直通复用（如 "补充背景：101是4.9G小区，302是2.6G小区"）
    reused_artifact_ids: list[str] = []
    tier0_reused_claim_registry: dict[str, dict[str, Any]] = {}
    tier0_supplement_proposal: dict[str, Any] | None = None
    is_pure_fact_supplement = bool(
        intake_route == "INVESTIGATOR"
        and extracted_facts
        and memory.active_plan is not None
        and len(memory.active_plan.artifact_index) > 0
        and not hints.get("wall_time_range")
        and not hints.get("metric_keywords")
        and not _V70_SUPPLEMENT_INTERROGATIVE_RE.search(fact_residual or "")
    )
    if is_pure_fact_supplement and memory.active_plan is not None:
        reusable_entries = [
            e
            for e in memory.active_plan.artifact_index
            if getattr(e, "reusable", True)
            and e.tool_name not in ("load_skill", "search_knowledge")
        ]
        # 优先复用最近一轮（或最近 6 个）同计划产物，保留数据与图表
        cand_aids: list[str] = []
        if reusable_entries:
            latest_tid = reusable_entries[-1].turn_id
            latest_turn_entries = [e for e in reusable_entries if e.turn_id == latest_tid]
            pick_entries = latest_turn_entries if latest_turn_entries else reusable_entries[-6:]
            for e in pick_entries[-6:]:
                if e.artifact_id and e.artifact_id not in cand_aids:
                    loaded = rt.load_artifact(e.artifact_id)
                    if loaded is not None:
                        cand_aids.append(e.artifact_id)
                        _merge_artifact_claims_into_registry(tier0_reused_claim_registry, loaded)
        if cand_aids and tier0_reused_claim_registry:
            reused_artifact_ids = cand_aids
            intake_route = "TIER0_SUPPLEMENT_FACTS"
            fact_desc = "、".join(
                str(f.get("display_text") or f.get("raw_statement") or "")
                for f in upserted_facts[:4]
                if f.get("display_text") or f.get("raw_statement")
            ) or question[:80]
            prior_concs = list(memory.active_plan.key_conclusions or [])[-2:]
            summary_pts = [
                f"已录入补充背景事实：{fact_desc}，并直接复用当前调查计划中已核验的引擎数据与图表产物（零重复查询），结合新背景事实复核并更新诊断解释。"
            ]
            for pc in prior_concs:
                if str(pc).strip():
                    summary_pts.append(f"前序已核验结论参考：{str(pc).strip()[:200]}")
            tier0_supplement_proposal = ConclusionProposal(
                conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
                summary_points=summary_pts,
            ).model_dump(mode="json")

    # 更新 M2 active_plan 元数据（0-LLM，持久化 SOL-01 双臂上下文与 FocusState 2.5 动态焦点子集）
    if intake_route not in ("FAST_TERMINAL", "TIER0_META"):
        if memory.active_plan is None:
            focus_intent = (
                PrimaryIntent.AB_COMPARISON
                if (has_ab_arms and not user_restricted)
                else (
                    PrimaryIntent.MICRO_DRILLDOWN
                    if intake_route == "RL1_MICRO_DRILLDOWN"
                    else PrimaryIntent.METRIC_OBSERVE
                )
            )
            memory.active_plan = InvestigationPlan(
                session_id=session_id,
                title=question[:60] or "v7.0 自主调查计划",
                problem_statement=question[:240] or "v7.0 自主调查",
                root_question=question[:500] or "v7.0 自主调查",
                topic_signature="v70_codeagent",
                focus=FocusFrame(
                    primary_intent=focus_intent,
                    stage=InvestigationStage.OBSERVE,
                    target_cells=list(known_cells),
                    matched_playbook_id=(
                        "cross_layer_l1_l2_v1"
                        if intake_route == "EXPLICIT_SHORTCUT_JOINT_5STEP"
                        else None
                    ),
                ),
                created_at_turn_id=analysis_id,
                updated_at_turn_id=analysis_id,
            )
        else:
            if has_ab_arms and not user_restricted:
                if memory.active_plan.focus.primary_intent == PrimaryIntent.METRIC_OBSERVE:
                    memory.active_plan.focus.primary_intent = PrimaryIntent.AB_COMPARISON
            if known_cells and not memory.active_plan.focus.target_cells:
                memory.active_plan.focus.target_cells = list(known_cells)
            if hints.get("explicit_scope_reset"):
                memory.active_plan.focus.wall_time_range = None
                memory.active_plan.focus.slot_range = None
                memory.active_plan.focus.rb_range = None
                memory.active_plan.active_cohort_recipe = None
            memory.active_plan.updated_at_turn_id = analysis_id

        # Wave 3 + v7.2 OPT-09: FocusState 2.5 跨轮正交切换归档、历史锚点/焦点子集无损回切与双臂硬锁同步
        fs25_sync = sync_focus_state_25_on_turn(
            memory,
            question,
            session_id=session_id,
            turn_id=analysis_id,
            locked_arms=ab_arm_dataset_ids if (has_ab_arms and not user_restricted) else None,
            user_restricted_single_arm=user_restricted,
            known_cells=known_cells,
        )
    else:
        fs25_sync = {"action": "SKIPPED_TERMINAL"}

    active_cohort_for_turn = (
        memory.active_plan.active_cohort_recipe
        if (memory.active_plan is not None and memory.active_plan.active_cohort_recipe is not None)
        else None
    )

    # P0-1 & Wave 1 & OPT-09: 仅需走 SQL/调查器时采集各语义视图列名、活跃向量维数、自动哨兵、scale 双口径、防稀释信号与焦点子集行数
    ws_meta: dict[str, Any] = {
        "active_view_columns": {},
        "available_views": [],
        "active_vector_dims": {},
        "auto_detected_sentinels": {},
        "scaled_columns": {},
        "subentity_dispersion_signal": {},
        "crnti_topology": {},
        "focus_cohort_recipe": None,
        "focus_cohort_rows": None,
        "focus_segment_window_rows": None,
        "focus_cohort_warning": None,
    }
    if intake_route == "INVESTIGATOR" and target_ds_ids:
        ws_meta = _snapshot_workspace_metadata(
            rt,
            dataset_ids=target_ds_ids,
            mounts=mounts,
            scope=eff_scope,
            compute_dispersion=True,
            active_cohort_recipe=active_cohort_for_turn,
        )
    active_view_columns: dict[str, list[str]] = dict(ws_meta.get("active_view_columns") or {})
    available_views: list[str] = list(ws_meta.get("available_views") or [])
    active_vector_dims: dict[str, int] = dict(ws_meta.get("active_vector_dims") or {})
    auto_detected_sentinels: dict[str, Any] = dict(ws_meta.get("auto_detected_sentinels") or {})
    scaled_columns: dict[str, Any] = dict(ws_meta.get("scaled_columns") or {})
    subentity_dispersion_signal: dict[str, Any] = dict(ws_meta.get("subentity_dispersion_signal") or {})
    crnti_topology: dict[str, Any] = dict(ws_meta.get("crnti_topology") or {})
    udt_cdt_crosscheck: dict[str, Any] = evaluate_udt_cdt_crosscheck(
        question,
        crnti_topology,
        subject_assertion=hints.get("detected_assertion"),
        active_facts=memory.background.active_facts(),
    )
    cohort_warning = str(ws_meta.get("focus_cohort_warning") or "").strip()
    if cohort_warning and active_cohort_for_turn is not None:
        # Contract B with Track 3: fail-soft mount reported invalid/unmountable cohort -> auto-clear so N=N/A never leaks
        if memory.active_plan is not None:
            memory.active_plan.active_cohort_recipe = None
        active_cohort_for_turn = None
        ws_meta["focus_cohort_recipe"] = None
        ws_meta["focus_cohort_rows"] = None
        ws_meta["focus_segment_window_rows"] = None
        active_view_columns.pop("v_focus_cohort", None)
        active_view_columns.pop("v_focus_segment_window", None)
        available_views = [v for v in available_views if v not in ("v_focus_cohort", "v_focus_segment_window")]
    elif (
        active_cohort_for_turn is not None
        and memory.active_plan is not None
        and memory.active_plan.active_cohort_recipe is not None
        and ws_meta.get("focus_cohort_rows") is not None
    ):
        memory.active_plan.active_cohort_recipe.row_count = int(ws_meta["focus_cohort_rows"])

    mounted_sources_set: set[str] = set()
    for ds_item in datasets:
        for st_item in getattr(ds_item, "source_types", None) or []:
            mounted_sources_set.add(str(st_item).strip().lower())
    boundary_mode = classify_boundary_mode(question, mounted_sources_set, catalog=rt.catalog)

    focus_cohort_brief = format_focus_cohort_brief(
        memory.active_plan.active_cohort_recipe if memory.active_plan else None,
        focus_cohort_rows=ws_meta.get("focus_cohort_rows"),
        focus_segment_window_rows=ws_meta.get("focus_segment_window_rows"),
        has_l1_and_l2=("l1_srs" in mounted_sources_set and "l2_537" in mounted_sources_set),
    )
    hypothesis_ledger_brief = format_hypothesis_ledger_brief(
        memory.active_plan.structured_hypothesis_ledger if memory.active_plan else None
    )

    # 构造向后兼容的 IntentParseResult（供 graph._finalize_and_persist_turn 与 metadata_db 消费）
    if fast_reason == "SESSION_CONTROL":
        p_intent = PrimaryIntent.SESSION_CONTROL
        state_fast_mode: Literal["NONE", "SESSION_CONTROL", "OOS_REFUSAL"] = "SESSION_CONTROL"
    elif fast_reason == "OOS_REFUSAL":
        p_intent = PrimaryIntent.EXPLORATORY_OR_OOS
        state_fast_mode = "OOS_REFUSAL"
    elif intake_route == "RL1_MICRO_DRILLDOWN":
        p_intent = PrimaryIntent.MICRO_DRILLDOWN
        state_fast_mode = "NONE"
    elif has_ab_arms and not user_restricted:
        p_intent = PrimaryIntent.AB_COMPARISON
        state_fast_mode = "NONE"
    else:
        p_intent = PrimaryIntent.METRIC_OBSERVE
        state_fast_mode = "NONE"

    if has_ab_arms and not user_restricted:
        ds_bindings = dict(ab_arm_dataset_ids)
        cardinality: Literal["SINGLE", "PAIR_AB", "MULTI_BATCH", "META_ONLY"] = "PAIR_AB"
    elif target_ds_ids:
        ds_bindings = {"SINGLE": target_ds_ids[0]}
        cardinality = "SINGLE"
    else:
        ds_bindings = {}
        cardinality = "META_ONLY"

    parsed_intent_obj = IntentParseResult(
        primary_intent=p_intent,
        analysis_depth="DIAGNOSE" if intake_route == "INVESTIGATOR" else "OBSERVE",
        dataset_cardinality=cardinality,
        start_grain=DrillLevel.RECORD if intake_route == "RL1_MICRO_DRILLDOWN" else DrillLevel.CELL,
        matched_playbook_id=(
            "cross_layer_l1_l2_v1"
            if intake_route == "EXPLICIT_SHORTCUT_JOINT_5STEP"
            else None
        ),
        target_metrics=list(hints.get("metric_keywords") or [])[:6],
        detected_subject_assertion=hints.get("detected_assertion"),
        control_actions=control_actions,
        dataset_bindings=ds_bindings,
        confidence=0.98,
        oos_boundary_note=intake.get("oos_boundary_note"),
    )

    eff_tier = str(
        state.get("effort_tier")
        or getattr(rt.settings, "default_effort_tier", "STANDARD")
        or "STANDARD"
    ).strip().upper()
    v70_defaults = default_v70_state_fields(
        effort_tier=eff_tier,
        explicit_shortcut=intake.get("explicit_shortcut"),
        execution_track="v70_codeagent",
    )

    # 针对显式快捷按钮或 RL-1 框选回查，直接预填确定性工具调用（0-LLM 路由至 Node 3）
    initial_planner_decision: dict[str, Any] = {"action": "INVESTIGATE", "pending_tool_calls": []}
    if intake_route == "EXPLICIT_SHORTCUT_JOINT_5STEP":
        initial_planner_decision = {
            "action": "SHORTCUT_JOINT_5STEP",
            "pending_tool_calls": [
                {
                    "call_id": "v70_shortcut_joint_5step_1",
                    "name": "joint_ambr_analysis",
                    "arguments": {"focus_mode": "full"},
                }
            ],
        }
    elif intake_route == "RL1_MICRO_DRILLDOWN":
        initial_planner_decision = {
            "action": "SHORTCUT_RL1_MICRO",
            "pending_tool_calls": [
                {
                    "call_id": "v70_shortcut_rl1_1",
                    "name": "explain_result",
                    "arguments": {"record_id": intake.get("record_id")},
                }
            ],
        }

    assembled_ctx: dict[str, Any] = {
        "intake_route": intake_route,
        "fast_terminal_reason": fast_reason,
        "block_reason": intake.get("block_reason"),
        "tier0_reply": intake.get("tier0_reply"),
        "mount_topology": mount_topology,
        "turn_wall_time_range": turn_wall_time_range,
        "target_dataset_ids": target_ds_ids,
        "record_id": intake.get("record_id"),
        "has_brush": bool(intake.get("has_brush")),
        "oos_boundary_note": intake.get("oos_boundary_note"),
        "boundary_mode": boundary_mode,
        "mounted_sources": sorted(mounted_sources_set),
        "focus_state_25_sync": fs25_sync,
        "active_cohort_recipe": (
            memory.active_plan.active_cohort_recipe.model_dump(mode="json")
            if (memory.active_plan and memory.active_plan.active_cohort_recipe)
            else None
        ),
        "focus_cohort_rows": ws_meta.get("focus_cohort_rows"),
        "focus_segment_window_rows": ws_meta.get("focus_segment_window_rows"),
        "focus_cohort_brief": focus_cohort_brief,
        "hypothesis_ledger_brief": hypothesis_ledger_brief,
        "active_view_columns": active_view_columns,
        "available_views": available_views,
        "active_vector_dims": active_vector_dims,
        "auto_detected_sentinels": auto_detected_sentinels,
        "scaled_columns": scaled_columns,
        "subentity_dispersion_signal": subentity_dispersion_signal,
        "crnti_topology": crnti_topology,
        "udt_cdt_crosscheck": udt_cdt_crosscheck,
        "ue_layer_num_values": list(ws_meta.get("ue_layer_num_values") or []),
        "has_mixed_ue_layer_num": bool(ws_meta.get("has_mixed_ue_layer_num")),
        "claim_registry": tier0_reused_claim_registry,
        "audit_row_count": 0,
    }

    # 同会话 mount_config_hash 未变更时，从 working_memory 跨轮继承已通过的 confounder audit_events；
    # V-73 作用域校验：仅当新轮次的目标指标族与子集过滤条件仍被前轮审计覆盖时才继承，否则失效重审
    carried_audit_events: list[dict[str, Any]] = []
    if mount_hash:
        seen_audit_keys: set[str] = set()
        candidate_plans = ([memory.active_plan] if memory.active_plan is not None else []) + list(
            memory.archived_plans or []
        )
        for plan_obj in candidate_plans:
            for a_entry in getattr(plan_obj, "artifact_index", None) or []:
                if not getattr(a_entry, "reusable", True):
                    continue
                if str(getattr(a_entry, "mount_config_hash", "") or "") != mount_hash:
                    continue
                ev_raw = getattr(a_entry, "evidence_type", None)
                e_type = str(ev_raw.value if hasattr(ev_raw, "value") else (ev_raw or "")).strip().lower()
                e_op = str(getattr(a_entry, "op", "") or "").strip().lower()
                e_tool = str(getattr(a_entry, "tool_name", "") or "").strip().lower()
                is_conf_entry = (
                    e_type in ("confounder_check", "stratified_comparison", "joint_l1_l2_analysis")
                    or e_op in ("audit_confounders", "check_confounders", "stratify_compare", "joint_ambr_5step", "joint_l1_l2")
                    or e_tool == "joint_ambr_analysis"
                )
                if not is_conf_entry:
                    continue
                aid_str = str(getattr(a_entry, "artifact_id", "") or "").strip()
                if not aid_str:
                    continue
                loaded_aud = rt.load_artifact(aid_str)
                if loaded_aud is not None:
                    sd_aud = loaded_aud.summary_dict if isinstance(loaded_aud.summary_dict, dict) else {}
                    if isinstance(sd_aud.get("audit_event"), dict):
                        ev_obj = dict(sanitize_json_value(sd_aud["audit_event"]))
                        # 补齐过滤条件与目标指标字段供跨轮作用域核验
                        for fk in ("where_sql", "group_a_where", "group_b_where", "target_metric"):
                            if not ev_obj.get(fk) and sd_aud.get(fk):
                                ev_obj[fk] = sanitize_json_value(sd_aud[fk])
                        # 跨轮继承仅用于满足同挂载 INV-3 门禁，不把前轮的 simpson_reversal 强行带入新切片追问
                        if bool(ev_obj.get("simpson_reversal")):
                            ev_obj["prior_turn_simpson_reversal"] = True
                            ev_obj["simpson_reversal"] = False
                        ev_obj["carried_from_prior_turn"] = True
                        ev_obj.setdefault("carried_from_artifact_id", aid_str)
                        ev_obj.setdefault("mount_config_hash", mount_hash)
                        if not is_carried_confounder_audit_applicable(ev_obj, question):
                            continue
                        dedup_k = f"{ev_obj.get('op')}|{ev_obj.get('view')}|{aid_str}"
                        if dedup_k not in seen_audit_keys:
                            seen_audit_keys.add(dedup_k)
                            carried_audit_events.append(ev_obj)
                    elif e_tool == "joint_ambr_analysis" or e_type == "joint_l1_l2_analysis":
                        ev_obj = {
                            "op": "joint_ambr_5step",
                            "dataset_ids": list(getattr(a_entry, "dataset_ids", None) or []),
                            "carried_from_prior_turn": True,
                            "carried_from_artifact_id": aid_str,
                            "mount_config_hash": mount_hash,
                        }
                        if not is_carried_confounder_audit_applicable(ev_obj, question):
                            continue
                        dedup_k = f"joint_ambr_5step|{aid_str}"
                        if dedup_k not in seen_audit_keys:
                            seen_audit_keys.add(dedup_k)
                            carried_audit_events.append(ev_obj)
                else:
                    ev_obj = {
                        "op": e_op or ("joint_ambr_5step" if e_tool == "joint_ambr_analysis" else "audit_confounders"),
                        "carried_from_prior_turn": True,
                        "carried_from_artifact_id": aid_str,
                        "mount_config_hash": mount_hash,
                    }
                    if not is_carried_confounder_audit_applicable(ev_obj, question):
                        continue
                    dedup_k = f"{e_op or e_type}|{aid_str}"
                    if dedup_k not in seen_audit_keys:
                        seen_audit_keys.add(dedup_k)
                        carried_audit_events.append(ev_obj)

    rt.logger.emit(
        "agent_trace",
        "v70_intake_completed",
        {
            "analysis_id": analysis_id,
            "route": intake_route,
            "fast_terminal_mode": fast_reason,
            "has_ab_arms": has_ab_arms,
            "user_restricted_single_arm": user_restricted,
            "explicit_shortcut": intake.get("explicit_shortcut"),
            "effort_tier": v70_defaults["effort_tier"],
            "active_view_cols_views": sorted(active_view_columns.keys()),
            "active_vector_dims": active_vector_dims,
            "auto_detected_sentinels_cnt": len(auto_detected_sentinels),
            "scaled_columns_cnt": len(scaled_columns),
            "dispersion_resource_tearing": bool(subentity_dispersion_signal.get("resource_tearing_detected")),
            "dispersion_stream_tearing": bool(subentity_dispersion_signal.get("stream_tearing_detected")),
            "tier0_reused_artifacts": len(reused_artifact_ids),
            "carried_audit_events_cnt": len(carried_audit_events),
            "llm_calls_in_intake": 0,
        },
    )

    usage = get_turn_llm_usage()
    return {
        **v70_defaults,
        "audit_events": carried_audit_events,
        "has_ab_arms": has_ab_arms,
        "ab_arm_dataset_ids": ab_arm_dataset_ids,
        "user_restricted_single_arm": user_restricted,
        "preparsed_hints": hints,
        "mounts": [m.model_dump(mode="json") for m in mounts],
        "datasets": [d.model_dump(mode="json") for d in datasets],
        "known_cells": known_cells,
        "mount_config_hash": mount_hash,
        "scope": eff_scope.model_dump(mode="json"),
        "turn_wall_time_range": turn_wall_time_range,
        "working_memory": memory.model_dump(mode="json"),
        "linked_plans": [],
        "plan_action": (
            PlanAction.SUPPLEMENT_FACTS.value
            if intake_route == "TIER0_SUPPLEMENT_FACTS"
            else PlanAction.DEEPEN_INVESTIGATION.value
        ),
        "parsed_intent": parsed_intent_obj.model_dump(mode="json"),
        "goals": [],
        "reused_artifact_ids": reused_artifact_ids,
        "conclusion_proposal": tier0_supplement_proposal,
        "fast_terminal_mode": state_fast_mode,
        "upserted_facts_in_turn": upserted_facts,
        "superseded_fact_ids_in_turn": superseded_ids,
        "assembled_context": assembled_ctx,
        "planner_decision": initial_planner_decision,
        "planner_rounds": 0,
        "steps_taken": 0,
        "stalled_rounds": 0,
        "gate_loopbacks": 0,
        "cache_hits": rt.get_turn_cache_hits(),
        "llm_calls_count": usage["llm_calls"],
        "llm_tokens_in": usage["llm_tokens_in"],
        "llm_tokens_out": usage["llm_tokens_out"],
        "prompt_cache_hit_tokens": get_turn_prompt_cache_hit_tokens(),
        "repair_attempts": 0,
        "is_frozen": False,
        "turn_status": "RUNNING",
    }


def route_after_v70_intake(
    state: AgentGraphState,
) -> Literal["v70_investigator", "v70_tool_executor", "v70_synthesizer"]:
    ctx = state.get("assembled_context") or {}
    route = str(ctx.get("intake_route") or "INVESTIGATOR")
    if route in ("FAST_TERMINAL", "TIER0_META", "TIER0_SUPPLEMENT_FACTS") or state.get("fast_terminal_mode") in (
        "SESSION_CONTROL",
        "OOS_REFUSAL",
    ):
        return "v70_synthesizer"
    if route in ("EXPLICIT_SHORTCUT_JOINT_5STEP", "RL1_MICRO_DRILLDOWN"):
        return "v70_tool_executor"
    return "v70_investigator"


# ---------------- v7.0 Node 2: Unified Investigator Agent ----------------


def v70_investigator_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None,
    skill_registry: SkillRegistry | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 2：统一在线调查主脑（静态 System 前缀锁 KV Cache + 双协议工具调用）。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    inv_steps = int(state.get("investigator_steps") or 0)
    bind_log_context(node_name="v70_investigator", step_no=inv_steps + 1)

    registry = skill_registry or SkillRegistry(rt.settings.knowledge_dir)
    inv_state = dict(state)
    if not inv_state.get("investigator_messages"):
        skill_index = (
            registry.list_skill_index()
            if registry is not None and callable(getattr(registry, "list_skill_index", None))
            else None
        )
        static_prefix = build_static_system_prompt(skill_index)
        turn_ctx = inject_cohort_and_ledger_into_turn_context(
            build_turn_user_context(inv_state),
            inv_state,
        )
        inv_state["investigator_messages"] = [
            {"role": "system", "content": static_prefix},
            {"role": "user", "content": turn_ctx},
        ]

    # Breakpoint 4 (Zero-Disk reasoning_content): hydrate in-memory side-channel onto a local working copy
    rc_buf = get_active_reasoning_buffer()
    if rc_buf is not None:
        if state.get("critic_feedback"):
            rc_buf.clear()
        elif inv_state.get("investigator_messages"):
            inv_state["investigator_messages"] = rc_buf.hydrate_messages(
                list(inv_state["investigator_messages"])
            )

    step_out = run_investigator_step(
        inv_state,
        llm_client=llm_client,
        skill_registry=registry,
        settings=rt.settings,
    )

    usage = get_turn_llm_usage()
    ctx_cache_hits = get_turn_prompt_cache_hit_tokens()
    llm_calls = max(int(usage.get("llm_calls") or 0), int(step_out.get("llm_calls_count") or 0))
    tokens_in = max(int(usage.get("llm_tokens_in") or 0), int(step_out.get("llm_tokens_in") or 0))
    tokens_out = max(int(usage.get("llm_tokens_out") or 0), int(step_out.get("llm_tokens_out") or 0))
    cache_hits = max(int(ctx_cache_hits or 0), int(step_out.get("prompt_cache_hit_tokens") or 0))

    action = str(step_out.get("investigator_action") or "PROPOSE_CONCLUSION")
    raw_inv_msgs = list(step_out.get("investigator_messages") or [])
    if rc_buf is not None:
        if action == "EXECUTE_TOOLS":
            rc_buf.store_from_messages(raw_inv_msgs)
        else:
            rc_buf.clear()
    clean_inv_msgs = [
        _strip_reasoning_content_recursive(m)
        for m in strip_reasoning_content_from_messages(raw_inv_msgs)
    ]
    pending = list(step_out.get("pending_tool_calls") or [])
    cb_reason = step_out.get("circuit_breaker_reason")
    budget_exhausted = bool(step_out.get("investigator_budget_exhausted"))
    eff_max_steps = step_out.get("v70_effective_max_steps")

    emit_turn_event(
        "planner_decision",
        state,
        node="v70_investigator",
        step_no=int(step_out.get("investigator_steps") or inv_steps + 1),
        payload={
            "decision_mode": action,
            "planned_calls": [{"call_id": c.get("call_id"), "tool_name": c.get("name")} for c in pending],
            "circuit_breaker_reason": cb_reason,
            "ui_step_label": (
                f"规划调用 {', '.join(str(c.get('name')) for c in pending[:2])}"
                if pending
                else "提交阶段结论至反偏差门禁"
            ),
        },
    )

    prop_out = step_out.get("conclusion_proposal")
    asm_ctx_out = dict(state.get("assembled_context") or {})
    # Wave 3 / D6 兜底：当 scan_t0_switches_and_comutations（含当前轮与同锚点可复用历史轮）已实证
    # physics_audit.both_refuted == True 且提案缺少严格 BOTH_REFUTED 时，自动补齐经引擎核验的
    # BOTH_REFUTED 裁决（禁止单侧 REFUTED 绕过双证伪门禁！）
    if action != "EXECUTE_TOOLS" and isinstance(prop_out, dict):
        b_mode = str(state.get("boundary_mode") or asm_ctx_out.get("boundary_mode") or "STRICT_OBSERVABLE_ONLY").strip().upper()
        if b_mode == "USER_TRIGGERED_HYPOTHESIS_AUDIT":
            pvs_now = list(prop_out.get("premise_verdicts") or [])
            has_strict_both_refuted = any(
                isinstance(pv, dict) and str(pv.get("verdict") or "").strip().upper() == "BOTH_REFUTED"
                for pv in pvs_now
            )
            if not has_strict_both_refuted:
                matched_both_ref_art: ToolArtifact | None = None
                cur_anchor_ids: set[str] = set()
                cur_anchor_ts: list[float] = []
                cur_anchor_walls: set[str] = set()
                seen_aids: set[str] = set()

                for t_ref in state.get("turn_artifacts") or []:
                    aid = t_ref.artifact_id if isinstance(t_ref, ArtifactRef) else (
                        str(t_ref.get("artifact_id") or "") if isinstance(t_ref, dict) else ""
                    )
                    if not aid or aid in seen_aids:
                        continue
                    seen_aids.add(aid)
                    loaded_a = rt.load_artifact(aid)
                    if loaded_a is None:
                        continue
                    sd_a = loaded_a.summary_dict if isinstance(loaded_a.summary_dict, dict) else {}
                    anc_a = sd_a.get("anchor") if isinstance(sd_a.get("anchor"), dict) else None
                    if anc_a:
                        if anc_a.get("anchor_id"):
                            cur_anchor_ids.add(str(anc_a["anchor_id"]))
                        if anc_a.get("changepoint_ts_ms") is not None:
                            try:
                                cur_anchor_ts.append(float(anc_a["changepoint_ts_ms"]))
                            except (TypeError, ValueError):
                                pass
                        if anc_a.get("changepoint_wall_hms"):
                            cur_anchor_walls.add(str(anc_a["changepoint_wall_hms"]).strip())
                    if bool((sd_a.get("physics_audit") or {}).get("both_refuted")):
                        matched_both_ref_art = loaded_a
                        break

                if matched_both_ref_art is None:
                    raw_mem = state.get("working_memory")
                    mem_obj = None
                    if isinstance(raw_mem, SessionWorkingMemory):
                        mem_obj = raw_mem
                    elif isinstance(raw_mem, dict) and raw_mem:
                        try:
                            mem_obj = SessionWorkingMemory.model_validate(raw_mem)
                        except Exception:
                            mem_obj = None
                    cur_mhash = str(state.get("mount_config_hash") or "").strip()
                    active_plan = getattr(mem_obj, "active_plan", None) if mem_obj is not None else None
                    art_idx = list(getattr(active_plan, "artifact_index", None) or [])
                    has_cur_anchor = bool(cur_anchor_ids or cur_anchor_ts or cur_anchor_walls)
                    for a_entry in reversed(art_idx):
                        if not getattr(a_entry, "reusable", True):
                            continue
                        e_mhash = str(getattr(a_entry, "mount_config_hash", "") or "").strip()
                        if cur_mhash and e_mhash and e_mhash != cur_mhash:
                            continue
                        aid = str(getattr(a_entry, "artifact_id", "") or "").strip()
                        if not aid or aid in seen_aids:
                            continue
                        seen_aids.add(aid)
                        loaded_a = rt.load_artifact(aid)
                        if loaded_a is None:
                            continue
                        sd_a = loaded_a.summary_dict if isinstance(loaded_a.summary_dict, dict) else {}
                        if not bool((sd_a.get("physics_audit") or {}).get("both_refuted")):
                            continue
                        if has_cur_anchor:
                            anc_h = sd_a.get("anchor") if isinstance(sd_a.get("anchor"), dict) else {}
                            h_aid = str(anc_h.get("anchor_id") or "").strip()
                            h_wall = str(anc_h.get("changepoint_wall_hms") or "").strip()
                            h_ts = anc_h.get("changepoint_ts_ms")
                            same_anchor = bool(
                                (h_aid and h_aid in cur_anchor_ids)
                                or (h_wall and h_wall in cur_anchor_walls)
                            )
                            if not same_anchor and h_ts is not None and cur_anchor_ts:
                                try:
                                    hf = float(h_ts)
                                    same_anchor = any(abs(hf - ct) <= 2000.0 for ct in cur_anchor_ts)
                                except (TypeError, ValueError):
                                    same_anchor = False
                            if not same_anchor:
                                continue
                        matched_both_ref_art = loaded_a
                        break

                if matched_both_ref_art is not None:
                    creg = dict(asm_ctx_out.get("claim_registry") or {}) if isinstance(asm_ctx_out.get("claim_registry"), dict) else {}
                    flips_cid = next(
                        (
                            cid
                            for cid, cdict in creg.items()
                            if isinstance(cdict, dict)
                            and "switches.active_flips_total" in str(cdict.get("metric_path") or "")
                        ),
                        None,
                    )
                    if not flips_cid:
                        _merge_artifact_claims_into_registry(creg, matched_both_ref_art)
                        asm_ctx_out["claim_registry"] = creg
                        flips_cid = next(
                            (
                                cid
                                for cid, cdict in creg.items()
                                if isinstance(cdict, dict)
                                and "switches.active_flips_total" in str(cdict.get("metric_path") or "")
                            ),
                            None,
                        )
                    if flips_cid:
                        prop_out = dict(prop_out)
                        pvs_now.append(
                            {
                                "premise_id": "p_physics_dual_refutation",
                                "premise_text": "二选一假设（外界传播环境恶化 vs 主动配置开关变更）",
                                "expected_direction": "EXISTS",
                                "verified_claim_id": flips_cid,
                                "actual_numeric_value": 0,
                                "verdict": "BOTH_REFUTED",
                            }
                        )
                        prop_out["premise_verdicts"] = pvs_now

        # 兜底：若本轮 audit_confounders 已实证 simpson_reversal=True 且提案缺少 REFUTED/BOTH_REFUTED
        # （例如预算耗尽走 _synthesize_fallback_proposal），自动注入锚定分层差值 Claim 的 REFUTED 裁决，避免误落 BUDGET_FREEZE
        pvs_simpson = list(prop_out.get("premise_verdicts") or [])
        has_ref_for_simpson = any(
            isinstance(pv, dict) and str(pv.get("verdict") or "").strip().upper() in ("REFUTED", "BOTH_REFUTED")
            for pv in pvs_simpson
        )
        if not has_ref_for_simpson:
            simpson_ev: dict[str, Any] | None = None
            simpson_aid: str | None = None
            for ev in state.get("audit_events") or []:
                if isinstance(ev, dict) and bool(ev.get("simpson_reversal")) and not bool(ev.get("carried_from_prior_turn")):
                    simpson_ev = ev
                    break
            for t_ref in state.get("turn_artifacts") or []:
                aid = t_ref.artifact_id if isinstance(t_ref, ArtifactRef) else (
                    str(t_ref.get("artifact_id") or "") if isinstance(t_ref, dict) else ""
                )
                if not aid:
                    continue
                loaded_a = rt.load_artifact(aid)
                if loaded_a is None or not isinstance(loaded_a.summary_dict, dict):
                    continue
                sd_a = loaded_a.summary_dict
                nested_a = sd_a.get("audit_event") if isinstance(sd_a.get("audit_event"), dict) else {}
                if bool(sd_a.get("simpson_reversal")) or bool(nested_a.get("simpson_reversal")):
                    simpson_ev = nested_a if nested_a else sd_a
                    simpson_aid = aid
                    break
            if simpson_ev is not None:
                creg = asm_ctx_out.get("claim_registry") if isinstance(asm_ctx_out.get("claim_registry"), dict) else {}
                strat_cands: list[tuple[int, str, float]] = []
                for cid, cdict in creg.items():
                    if not isinstance(cdict, dict):
                        continue
                    mp = str(cdict.get("metric_path") or "")
                    aid_c = str(cdict.get("artifact_id") or "")
                    aid_bonus = 0 if (simpson_aid and aid_c == simpson_aid) else 10
                    val_c = cdict.get("value")
                    if not isinstance(val_c, (int, float)) or isinstance(val_c, bool):
                        continue
                    fval = float(val_c)
                    if not (abs(fval) < float("inf")):
                        continue
                    if "stratified_diff_p50" in mp:
                        strat_cands.append((aid_bonus + 0, str(cid), fval))
                    elif "stratified_diff_mean" in mp:
                        strat_cands.append((aid_bonus + 1, str(cid), fval))
                    elif "$.strata." in mp and ".diff_" in mp:
                        strat_cands.append((aid_bonus + 2, str(cid), fval))
                if strat_cands:
                    strat_cands.sort(key=lambda x: x[0])
                    _, strat_cid, strat_val = strat_cands[0]
                    strata_col = str(simpson_ev.get("strata_col") or "preSinr")
                    prop_out = dict(prop_out)
                    pvs_simpson.append(
                        {
                            "premise_id": "p_simpson_refutation",
                            "premise_text": str(
                                state.get("question")
                                or f"未分层总体趋势存在辛普森反转（按 {strata_col} 分层后方向相反）"
                            )[:80],
                            "expected_direction": "DOWN" if strat_val > 0.0 else "UP",
                            "verified_claim_id": strat_cid,
                            "actual_numeric_value": strat_val,
                            "verdict": "REFUTED",
                        }
                    )
                    prop_out["premise_verdicts"] = pvs_simpson

    inv_llm_calls = int(
        step_out.get("investigator_llm_calls")
        if step_out.get("investigator_llm_calls") is not None
        else (asm_ctx_out.get("investigator_llm_calls") or 0)
    )
    asm_ctx_out["investigator_llm_calls"] = inv_llm_calls

    updates: dict[str, Any] = {
        "investigator_messages": clean_inv_msgs,
        "investigator_steps": int(step_out.get("investigator_steps") or inv_steps),
        "llm_calls_count": llm_calls,
        "llm_tokens_in": tokens_in,
        "llm_tokens_out": tokens_out,
        "prompt_cache_hit_tokens": cache_hits,
        "assembled_context": sanitize_json_value(asm_ctx_out),
        "critic_feedback": None,
        "conclusion_proposal": prop_out,
        "next_mining_leads": list(
            step_out.get("next_mining_leads") or state.get("next_mining_leads") or []
        ),
        "planner_decision": {
            "action": action,
            "pending_tool_calls": pending,
            "circuit_breaker_reason": cb_reason,
            "investigator_budget_exhausted": budget_exhausted,
            "v70_effective_max_steps": eff_max_steps,
        },
        "planner_rounds": int(state.get("planner_rounds") or 0) + 1,
    }
    # P0-4: 仅硬熔断/LLM不可用置 is_frozen=True；常规步数收口交由 Node 4 Critic Gate 依据证据完备性判定 PASS vs BUDGET_FREEZE
    if cb_reason in ("sql_error_circuit_breaker_tripped", "llm_client_unavailable", "llm_returned_none"):
        updates["is_frozen"] = True
    return updates


def route_after_v70_investigator(
    state: AgentGraphState,
) -> Literal["v70_tool_executor", "v70_critic_gate"]:
    dec = state.get("planner_decision") or {}
    if dec.get("action") == "EXECUTE_TOOLS" and len(dec.get("pending_tool_calls") or []) > 0:
        return "v70_tool_executor"
    return "v70_critic_gate"


# ---------------- v7.0 Node 3: Extracted to v70_executor_node.py ----------------


# ---------------- v7.0 Node 4: 2-Layer Anti-Bias Critic Gate ----------------


def v70_critic_gate_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None = None,
) -> dict[str, Any]:
    """v7.0-Lean / v7.1 Node 4：Layer A 0-LLM 科学不变量（INV-1~INV-7）+ Layer B DEEP_DIVE 独立审慎复核。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    steps_taken = int(state.get("steps_taken") or 0)
    bind_log_context(node_name="v70_critic_gate", step_no=steps_taken)

    # 加载完整 ToolArtifact 供 INV-1~INV-7 审计（不写回 checkpoint State）
    ordered_aids: list[str] = []
    for aid in state.get("reused_artifact_ids") or []:
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)
    for raw_ref in state.get("turn_artifacts") or []:
        aid = raw_ref.artifact_id if isinstance(raw_ref, ArtifactRef) else str(raw_ref.get("artifact_id") or "")
        if aid and aid not in ordered_aids:
            ordered_aids.append(aid)

    loaded_arts: list[dict[str, Any]] = []
    for aid in ordered_aids:
        loaded = rt.load_artifact(aid)
        if loaded is not None:
            loaded_arts.append(loaded.model_dump(mode="json"))

    assembled_ctx = state.get("assembled_context") or {}
    planner_dec = state.get("planner_decision") or {}
    cb_reason = str(planner_dec.get("circuit_breaker_reason") or "").strip()
    inv_budget_exhausted = bool(planner_dec.get("investigator_budget_exhausted"))
    eff_max_steps = planner_dec.get("v70_effective_max_steps")

    eval_state = dict(state)
    eval_state["artifacts"] = loaded_arts
    eval_state["claim_registry"] = dict(assembled_ctx.get("claim_registry") or {})
    eval_state["audit_row_count"] = int(assembled_ctx.get("audit_row_count") or 0)
    eval_state["subentity_dispersion_signal"] = dict(assembled_ctx.get("subentity_dispersion_signal") or {})
    eval_state["ue_layer_num_values"] = list(assembled_ctx.get("ue_layer_num_values") or [])
    eval_state["has_mixed_ue_layer_num"] = bool(assembled_ctx.get("has_mixed_ue_layer_num"))
    eval_state["active_vector_dims"] = dict(assembled_ctx.get("active_vector_dims") or {})
    eval_state["boundary_mode"] = str(assembled_ctx.get("boundary_mode") or "STRICT_OBSERVABLE_ONLY")
    eval_state["investigator_budget_exhausted"] = inv_budget_exhausted
    eval_state["v70_effective_max_steps"] = eff_max_steps
    eval_state["circuit_breaker_reason"] = cb_reason

    gate_res = evaluate_critic_gate(eval_state, llm_client=llm_client)
    verdict = str(gate_res.get("verdict") or "PASS")
    layer = str(gate_res.get("layer") or "A")
    triggered_rules = list(gate_res.get("triggered_rules") or [])
    loopback_round = int(gate_res.get("loopback_round") or 0)
    feedback = str(gate_res.get("feedback") or "")

    emit_turn_event(
        "gate_evaluated",
        state,
        node="v70_critic_gate",
        step_no=steps_taken,
        payload={
            "layer": layer,
            "verdict": verdict,
            "triggered_rules": triggered_rules,
            "loopback_round": loopback_round,
            "latency_ms": float(gate_res.get("latency_ms") or 0.0),
            "ui_step_label": f"反偏差门禁 Layer {layer}: {verdict}",
        },
    )

    rt.logger.emit(
        "agent_trace",
        "v70_critic_gate_evaluated",
        {
            "analysis_id": state["analysis_id"],
            "layer": layer,
            "verdict": verdict,
            "triggered_rules": triggered_rules,
            "loopback_round": loopback_round,
            "latency_ms": gate_res.get("latency_ms"),
        },
    )

    usage = get_turn_llm_usage()
    gate_outcome_payload = {
        **gate_res,
        "stop_reason": (
            "BUDGET_FREEZE"
            if verdict == "BUDGET_FREEZE"
            else ("LOOPBACK_TO_PLANNER" if verdict == "LOOPBACK_TO_PLANNER" else "GOALS_VERIFIED")
        ),
    }

    updates: dict[str, Any] = {
        "gate_outcome": gate_outcome_payload,
        "llm_calls_count": max(int(usage.get("llm_calls") or 0), int(state.get("llm_calls_count") or 0)),
        "llm_tokens_in": max(int(usage.get("llm_tokens_in") or 0), int(state.get("llm_tokens_in") or 0)),
        "llm_tokens_out": max(int(usage.get("llm_tokens_out") or 0), int(state.get("llm_tokens_out") or 0)),
        "prompt_cache_hit_tokens": max(
            int(get_turn_prompt_cache_hit_tokens() or 0),
            int(state.get("prompt_cache_hit_tokens") or 0),
        ),
    }

    if verdict == "LOOPBACK_TO_PLANNER":
        updates["critic_loopbacks"] = max(int(state.get("critic_loopbacks") or 0) + 1, loopback_round)
        updates["gate_loopbacks"] = int(state.get("gate_loopbacks") or 0) + 1
        updates["critic_feedback"] = feedback
    elif verdict == "BUDGET_FREEZE":
        updates["is_frozen"] = True
        updates["critic_feedback"] = feedback or None
        updates["turn_status"] = "PARTIAL_BUDGET"
    else:
        # P0-4: 门禁 PASS（全部不变量满足）时，若非 SQL 熔断或 LLM 失败，不误标 PARTIAL_BUDGET
        if cb_reason not in ("sql_error_circuit_breaker_tripped", "llm_client_unavailable", "llm_returned_none"):
            updates["is_frozen"] = False
        updates["critic_feedback"] = None

    return updates


def route_after_v70_critic_gate(
    state: AgentGraphState,
) -> Literal["v70_investigator", "v70_synthesizer"]:
    verdict = str((state.get("gate_outcome") or {}).get("verdict") or "PASS")
    if verdict == "LOOPBACK_TO_PLANNER":
        return "v70_investigator"
    return "v70_synthesizer"


# ---------------- v7.0 Node 5: Verifier & Synthesizer ----------------


def v70_synthesizer_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    llm_client: InternalLLMClient | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 5：Provenance 2.0 报告合成、M1 事实回写、mining_leads_ready SSE 发射与终态收敛。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    steps_taken = int(state.get("steps_taken") or 0)
    bind_log_context(node_name="v70_synthesizer", step_no=steps_taken + 1)

    analysis_id = state["analysis_id"]
    intent = IntentParseResult.model_validate(state["parsed_intent"])
    fast_mode = state.get("fast_terminal_mode") or "NONE"
    assembled_ctx = state.get("assembled_context") or {}
    fast_reason = str(assembled_ctx.get("fast_terminal_reason") or "NONE")

    trimmed_fast_msgs = _trim_v70_checkpoint_messages(list(state.get("investigator_messages") or []))

    # 0-LLM 极速终态 1：SESSION_CONTROL
    if fast_mode == "SESSION_CONTROL" or fast_reason == "SESSION_CONTROL":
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
            "investigator_messages": trimmed_fast_msgs,
            "next_mining_leads": [],
            "turn_status": "COMPLETED",
        }

    # 0-LLM 极速终态 2：OOS_REFUSAL
    if fast_mode == "OOS_REFUSAL" or fast_reason == "OOS_REFUSAL":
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
            "investigator_messages": trimmed_fast_msgs,
            "next_mining_leads": [],
            "turn_status": "COMPLETED_FACT_ONLY",
        }

    # 0-LLM 极速终态 3：EMPTY_WORKSPACE / UNMAPPED_SOURCE
    if fast_reason in ("EMPTY_WORKSPACE", "UNMAPPED_SOURCE"):
        reason_txt = str(
            assembled_ctx.get("block_reason")
            or "当前会话未挂载可用数据源，请先入库或勾选数据集后再进行分析。"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="FACT_ONLY_NEED_EXPERT",
            stop_reason=fast_reason,
            direct_answer=reason_txt,
            chat_summary=sanitize_chat_summary_text(reason_txt),
            boundary_and_gaps=[reason_txt],
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "investigator_messages": trimmed_fast_msgs,
            "next_mining_leads": [],
            "turn_status": "COMPLETED_FACT_ONLY",
        }

    # 0-LLM 极速终态 4：TIER0_GREETING（问候/能力元查询）
    if fast_reason == "TIER0_GREETING":
        reply_txt = str(
            assembled_ctx.get("tier0_reply")
            or "您好，我是 BesaMaster v7.0 5G NR 无线诊断助手，请提出您要分析的数据指标或对比问题。"
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="CONCLUSIVE",
            stop_reason="TIER0_META_RESPONSE",
            direct_answer=reply_txt,
            chat_summary=sanitize_chat_summary_text(reply_txt),
        )
        report.rendered_markdown = render_final_report_markdown(report)
        return {
            "final_report": report.model_dump(mode="json"),
            "investigator_messages": trimmed_fast_msgs,
            "next_mining_leads": [],
            "turn_status": "COMPLETED",
        }

    # 常规 v7.0 合成：加载完整产物 + 回写 proposal 中的 M1 记忆事实
    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    known_cells = list(state.get("known_cells") or [])

    proposal = state.get("conclusion_proposal")
    if isinstance(proposal, dict):
        raw_facts = proposal.get("memory_facts_to_upsert") or []
        new_upserted: list[dict[str, Any]] = []
        for item in raw_facts:
            try:
                if isinstance(item, DomainFact):
                    fact_obj = item
                elif isinstance(item, dict):
                    fd = dict(item)
                    et = str(fd.get("entity_type") or "session")
                    eid = str(fd.get("entity_id") or "global")
                    attr = str(fd.get("attribute") or "note")
                    fd.setdefault("fact_key", f"{et}:{eid}:{attr}")
                    fd.setdefault(
                        "category",
                        FactCategory.ENTITY_PROFILE.value if et == "cell" else FactCategory.RADIO_TOPO_ENV.value,
                    )
                    fact_obj = DomainFact.model_validate(fd)
                else:
                    continue
                norm_f = normalize_incoming_fact(fact_obj, known_cells=known_cells, turn_id=analysis_id)
                stored, action_status = memory.background.upsert_fact(norm_f)
                if action_status in ("INSERTED", "SUPERSEDED"):
                    new_upserted.append(stored.model_dump(mode="json"))
            except Exception:
                continue
        if new_upserted:
            active_now = memory.background.active_facts()
            digest_tags = [f.display_text or f"{f.fact_key}={f.value}" for f in active_now[:8]]
            emit_turn_event(
                "memory_updated",
                state,
                node="v70_synthesizer",
                step_no=steps_taken + 1,
                payload={
                    "upserted_facts": new_upserted,
                    "superseded_fact_ids": [],
                    "active_facts_digest": digest_tags,
                    "ui_step_label": f"沉淀诊断记忆 ({len(new_upserted)} 项)",
                },
            )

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

    claim_registry_models: dict[str, ClaimableMetric] = {}
    for cid, raw_cm in (assembled_ctx.get("claim_registry") or {}).items():
        try:
            claim_registry_models[str(cid)] = (
                raw_cm if isinstance(raw_cm, ClaimableMetric) else ClaimableMetric.model_validate(raw_cm)
            )
        except Exception:
            continue

    synth_state = dict(state)
    synth_state["working_memory"] = memory.model_dump(mode="json")
    synth_ctx = dict(assembled_ctx)
    if not synth_ctx.get("mounted_sources"):
        m_sources: list[str] = []
        for did in state.get("dataset_ids") or []:
            try:
                ds_rec = rt.db.get_dataset(str(did))
                for st_v in (getattr(ds_rec, "source_types", None) or []):
                    s_low = str(st_v).strip().lower()
                    if s_low and s_low not in m_sources:
                        m_sources.append(s_low)
            except Exception:
                continue
        if m_sources:
            synth_ctx["mounted_sources"] = m_sources
    synth_state["assembled_context"] = synth_ctx
    extra_bounds: list[str] = []
    if assembled_ctx.get("oos_boundary_note"):
        extra_bounds.append(str(assembled_ctx["oos_boundary_note"]))
    if extra_bounds:
        synth_state["boundary_and_gaps"] = [
            *list(synth_state.get("boundary_and_gaps") or []),
            *extra_bounds,
        ]

    synth_telemetry: dict[str, Any] = {}
    final_report = synthesize_v70_report(
        synth_state,
        llm_client=llm_client,
        claim_registry=claim_registry_models,
        artifacts=loaded_artifacts,
        conclusion_proposal=proposal,
        telemetry_out=synth_telemetry,
    )
    repair_attempts_used = int(synth_telemetry.get("repair_attempts") or 0)
    synth_repair_llm_calls = int(synth_telemetry.get("synthesizer_repair_llm_calls") or 0)
    synth_ctx["synthesizer_repair_llm_calls"] = synth_repair_llm_calls
    synth_ctx["synthesizer_direct_finalize"] = bool(synth_telemetry.get("synthesizer_direct_finalize"))
    synth_ctx["surgical_degradation_applied"] = bool(synth_telemetry.get("surgical_degradation_applied"))
    if "investigator_llm_calls" not in synth_ctx:
        synth_ctx["investigator_llm_calls"] = int(assembled_ctx.get("investigator_llm_calls") or 0)

    # OPT-10: 提取并跨轮归并结构化 HypothesisLedger（confirmed_chain / ruled_out_branches / open_questions），
    # 彻底替代原 220 字截断文本摘要，同时兼容刷新 key_conclusions 供 TIER0_SUPPLEMENT_FACTS 复用
    if memory.active_plan is not None:
        ledger_upd = extract_hypothesis_ledger_update(proposal, final_report=final_report)
        memory.active_plan.structured_hypothesis_ledger = merge_hypothesis_ledger(
            memory.active_plan.structured_hypothesis_ledger,
            ledger_upd,
        )
        synth_ctx["hypothesis_ledger_brief"] = format_hypothesis_ledger_brief(
            memory.active_plan.structured_hypothesis_ledger
        )
        conc_line = (
            "；".join(ledger_upd.confirmed_chain[:3])
            if ledger_upd.confirmed_chain
            else (final_report.chat_summary or "").replace("\n", " ").strip()
        )
        if conc_line and (not memory.active_plan.key_conclusions or memory.active_plan.key_conclusions[-1] != conc_line):
            memory.active_plan.key_conclusions.append(conc_line)
            if len(memory.active_plan.key_conclusions) > 12:
                memory.active_plan.key_conclusions = memory.active_plan.key_conclusions[-12:]

    leads = list(final_report.next_mining_leads or [])
    if leads:
        emit_turn_event(
            "mining_leads_ready",
            state,
            node="v70_synthesizer",
            step_no=steps_taken + 1,
            payload={
                "leads": leads,
                "ui_step_label": f"生成 {len(leads)} 条下一步深挖建议",
            },
        )

    if final_report.output_mode == "PARTIAL_BUDGET":
        final_status: Literal["COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"] = "PARTIAL_BUDGET"
    elif final_report.output_mode == "CONCLUSIVE":
        final_status = "COMPLETED"
    else:
        final_status = "COMPLETED_FACT_ONLY"

    usage = get_turn_llm_usage()
    trimmed_inv_msgs = _trim_v70_checkpoint_messages(list(state.get("investigator_messages") or []))

    return {
        "final_report": final_report.model_dump(mode="json"),
        "assembled_context": sanitize_json_value(synth_ctx),
        "working_memory": memory.model_dump(mode="json"),
        "next_mining_leads": leads,
        "investigator_messages": trimmed_inv_msgs,
        "repair_attempts": repair_attempts_used,
        "turn_status": final_status,
        "llm_calls_count": max(
            int(usage.get("llm_calls") or 0),
            int(state.get("llm_calls_count") or 0) + synth_repair_llm_calls,
        ),
        "llm_tokens_in": max(int(usage.get("llm_tokens_in") or 0), int(state.get("llm_tokens_in") or 0)),
        "llm_tokens_out": max(int(usage.get("llm_tokens_out") or 0), int(state.get("llm_tokens_out") or 0)),
        "prompt_cache_hit_tokens": max(
            int(get_turn_prompt_cache_hit_tokens() or 0),
            int(state.get("prompt_cache_hit_tokens") or 0),
        ),
    }



# ============================================================================
# Explicit backward-compatible re-exports of v7.0 Node 3 executor & helpers
# ============================================================================
from .v70_executor_node import (  # noqa: E402, F401
    _HARNESS_PSEUDO_DISPLAY_UNITS_LOWER,
    _V70_ROLE_ARM_EQ_RE,
    _V70_ROLE_ARM_IN_RE,
    _build_compact_v70_tool_payload,
    _canonical_metric_token,
    _infer_covered_dataset_ids_for_query,
    _merge_artifact_claims_into_registry,
    build_v72_pacing_footer,
    merge_queried_entity_whitelists,
    route_after_v70_tool_executor,
    supersede_tainted_claims,
    v70_tool_executor_node,
)

# ============================================================================
# Explicit backward-compatible re-exports of v6.2 legacy nodes & helpers
# ============================================================================
from .v62_legacy_nodes import (  # noqa: E402, F401
    _build_l2_rank_error_cross_sql,
    _build_plan_updated_payload,
    _evidence_to_planned_call,
    _execute_metric_coupling_call,
    _execute_single_planned_call,
    _format_ui_focus_summary,
    build_execution_scope,
    closure_gate_node,
    execute_tools_node,
    harness_planner_node,
    interpret_and_update_plan_node,
    resolve_target_dataset_ids,
    resolve_target_metrics,
    route_after_closure_gate,
    route_after_interpret,
    route_after_planner,
    route_after_verify,
    synthesize_and_verify_node,
)
