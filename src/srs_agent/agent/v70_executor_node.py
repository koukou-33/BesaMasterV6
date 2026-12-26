"""BesaMaster v7.0-Lean Node 3 确定性工具执行节点与辅助原语（从 `harness_nodes.py` 拆分）。

本模块承载单环 CodeAgent 的工具执行闭环（Node 3）及相关纯确定性辅助函数：
- `v70_tool_executor_node` 与条件边路由 `route_after_v70_tool_executor`
- `build_v72_pacing_footer`（v7.2 OPT-06 异常驱动双态探索节奏引导）
- 工具结果紧凑化、Claim 注册与去重、SUPERSEDED_TAINTED 污点作废协议、
  分桶实体白名单合并、覆盖数据集推断、以及执行期焦点队列/对比锚点同步原语

所有公共与既有内部符号均在 `srs_agent.agent.harness_nodes` 中显式重导出，
并通过延迟钩子解析保持对 `harness_nodes` 与本模块双向 monkeypatch 的 100% 向后兼容。
"""

from __future__ import annotations

import contextlib
import inspect
import re
import sys
import time
from typing import Any, Literal

from langgraph.types import interrupt

from ..cancel import OperationCancelledError, get_active_cancel_token
from ..knowledge.skills import SKILL_IDS, SkillRegistry, run_load_skill
from ..logging_ctx import bind_log_context
from ..safe_sql import UnsafeSqlError
from ..schemas import (
    ArtifactRef,
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
    compute_scope_hash,
    safe_json_dumps,
    sanitize_json_value,
)
from ..tools.discover_workspace import run_discover_workspace
from ..tools.drilldown_and_sql import (
    _UWTIME_GUARD_GUIDANCE,
    SqlColumnNotFoundError,
    build_small_group_auto_deltas,
    extract_queried_entity_whitelist,
    is_uwtime_guard_error,
    run_explain_result,
    run_safe_sql_tool,
)
from ..tools.joint_analysis import run_joint_ambr_analysis
from ..tools.registry import ToolRuntime
from ..tools.render_chart import run_emit_chart
from ..tools.stat_tools import run_stat_tool
from .crnti_topology import resolve_udt_cdt_crosscheck_from_state
from .critic_gate import (
    evaluate_dispersion_signal_flags,
    is_query_in_dispersion_scope,
)
from .focus_cohort import (
    format_focus_cohort_brief,
    update_plan_cohort_from_sql,
)
from .investigator import (
    _resolve_budgets,
    append_tool_result_message,
    record_sql_batch_round,
)
from .memory import (
    _upsert_known_event,
    artifact_to_index_entry,
    record_causal_probe_into_focus_state_25,
)
from .state import AgentGraphState

_ORIGINAL_HOOKS: dict[str, Any] = {
    "interrupt": interrupt,
    "run_discover_workspace": run_discover_workspace,
    "run_load_skill": run_load_skill,
    "run_safe_sql_tool": run_safe_sql_tool,
    "run_stat_tool": run_stat_tool,
    "run_emit_chart": run_emit_chart,
    "run_joint_ambr_analysis": run_joint_ambr_analysis,
    "run_explain_result": run_explain_result,
    "_resolve_budgets": _resolve_budgets,
    "append_tool_result_message": append_tool_result_message,
    "record_sql_batch_round": record_sql_batch_round,
    "update_plan_cohort_from_sql": update_plan_cohort_from_sql,
    "format_focus_cohort_brief": format_focus_cohort_brief,
    "record_causal_probe_into_focus_state_25": record_causal_probe_into_focus_state_25,
    "extract_queried_entity_whitelist": extract_queried_entity_whitelist,
    "build_small_group_auto_deltas": build_small_group_auto_deltas,
}


def _resolve_hook(name: str, local_default: Any) -> Any:
    """延迟绑定钩子解析：优先感知测试对 `harness_nodes.<name>` 的 monkeypatch，
    否则回退至本模块当前绑定，避免循环导入并同时兼容对两处模块的 patch。
    """
    hn = sys.modules.get("srs_agent.agent.harness_nodes")
    if hn is not None:
        hn_val = getattr(hn, name, None)
        orig = _ORIGINAL_HOOKS.get(name)
        if hn_val is not None and (orig is None or hn_val is not orig):
            return hn_val
    return local_default


def emit_turn_event(
    event_name: str,
    state: AgentGraphState | dict[str, Any],
    *,
    node: str,
    step_no: int = 0,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """延迟绑定至 `harness_nodes.emit_turn_event`，避免循环导入并保留测试 monkeypatch 兼容性。"""
    from .harness_nodes import emit_turn_event as _emit_turn_event

    return _emit_turn_event(
        event_name,
        state,
        node=node,
        step_no=step_no,
        payload=payload,
    )


_V70_ROLE_ARM_EQ_RE = re.compile(r"\brole_arm\s*=\s*['\"]([AB])['\"]", re.IGNORECASE)
_V70_ROLE_ARM_IN_RE = re.compile(
    r"\brole_arm\s+IN\s*\(\s*([^)]+)\)",
    re.IGNORECASE,
)


def _infer_covered_dataset_ids_for_query(
    *,
    call_ds_ids: list[str],
    has_ab_arms: bool,
    ab_arm_dataset_ids: dict[str, str],
    sql_or_where_texts: list[str],
    rows: list[dict[str, Any]] | None = None,
) -> list[str]:
    """推断单次 SQL / stat_tool 执行实际覆盖的 dataset_id 集合（供 SOL-01 INV-5 精确审计）。"""
    base_ids = [str(d) for d in call_ds_ids if d]
    if not has_ab_arms or len(ab_arm_dataset_ids) < 2:
        return base_ids

    arm_a_id = str(ab_arm_dataset_ids.get("A") or "")
    arm_b_id = str(ab_arm_dataset_ids.get("B") or "")
    combined_sql = "\n".join(t for t in sql_or_where_texts if t)

    if combined_sql:
        mentioned_arms: set[str] = set()
        for m in _V70_ROLE_ARM_EQ_RE.finditer(combined_sql):
            mentioned_arms.add(m.group(1).upper())
        for m_in in _V70_ROLE_ARM_IN_RE.finditer(combined_sql):
            inner = m_in.group(1)
            for arm_lit in re.findall(r"['\"]([AB])['\"]", inner, re.IGNORECASE):
                mentioned_arms.add(arm_lit.upper())
        if arm_a_id and arm_a_id in combined_sql:
            mentioned_arms.add("A")
        if arm_b_id and arm_b_id in combined_sql:
            mentioned_arms.add("B")
        if mentioned_arms == {"A"} and arm_a_id:
            return [arm_a_id]
        if mentioned_arms == {"B"} and arm_b_id:
            return [arm_b_id]

    if isinstance(rows, list) and rows:
        row_ds: list[str] = []
        has_arm_or_ds_col = False
        for row in rows:
            if not isinstance(row, dict):
                continue
            if "role_arm" in row or "dataset_id" in row:
                has_arm_or_ds_col = True
            raw_arm = str(row.get("role_arm") or "").strip().upper()
            if raw_arm in ab_arm_dataset_ids:
                did = str(ab_arm_dataset_ids[raw_arm])
                if did and did not in row_ds:
                    row_ds.append(did)
            raw_did = str(row.get("dataset_id") or "").strip()
            if raw_did and raw_did not in row_ds:
                row_ds.append(raw_did)
        if has_arm_or_ds_col and row_ds:
            return row_ds

    return base_ids


def _canonical_metric_token(col_or_mp: str) -> str:
    """提取指标规范特征根用于识别同一指标的新旧净值替换（如 raw_mean_srsMaxTmDelay vs clean_mean_srsMaxTmDelay）。"""
    s = str(col_or_mp or "").strip()
    if "::" in s:
        s = s.split("::", 1)[1]
    if "." in s:
        s = s.rsplit(".", 1)[-1]
    s = re.sub(
        r"^(?:raw|clean|valid|unfiltered|filtered|avg|mean|p50|median|max|min|std|rf_dbm_mean)_+",
        "",
        s,
        flags=re.IGNORECASE,
    )
    s = re.sub(
        r"_+(?:raw|clean|valid|unfiltered|filtered|avg|mean|p50|median|max|min|std|dbm|db|pct|ratio)$",
        "",
        s,
        flags=re.IGNORECASE,
    )
    return s.lower()


def supersede_tainted_claims(
    claim_registry: dict[str, Any],
    forbidden_tainted_values: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Verifier 3.0 证据池 SUPERSEDED_TAINTED 作废协议：
    当同一指标存在先前未过滤/raw 脏统计值（suspect_sentinel_unfiltered=True 或 >=10x 且 >=1000 的污染均值），
    且后续出现基于已清洗视图/过滤后的同源净值时，自动将旧条目状态置为 SUPERSEDED_TAINTED 并写入黑名单。
    同时兼容 dict 条目与 ClaimableMetric 模型实例；若传入 forbidden_tainted_values 列表则同步原位追加。
    """
    blacklist: list[dict[str, Any]] = forbidden_tainted_values if forbidden_tainted_values is not None else []
    seen_vals: set[float] = set()
    for item in blacklist:
        if isinstance(item, dict) and isinstance(item.get("value"), (int, float)):
            seen_vals.add(round(float(item["value"]), 4))
        elif isinstance(item, (int, float)):
            seen_vals.add(round(float(item), 4))

    def _get(obj: Any, attr: str, default: Any = None) -> Any:
        if isinstance(obj, dict):
            return obj.get(attr, default)
        return getattr(obj, attr, default)

    def _set_status(obj: Any, st: str) -> None:
        if isinstance(obj, dict):
            obj["status"] = st
        elif hasattr(obj, "status"):
            setattr(obj, "status", st)

    # 收集所有干净的活跃数值指标（按规范指标根索引）
    clean_by_root: dict[str, list[float]] = {}
    for _cid, entry in claim_registry.items():
        if not isinstance(entry, dict) and not hasattr(entry, "value"):
            continue
        if str(_get(entry, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED":
            val = _get(entry, "value")
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                rv = round(float(val), 4)
                if rv not in seen_vals:
                    seen_vals.add(rv)
                    blacklist.append(
                        {
                            "value": rv,
                            "unit": str(_get(entry, "unit", "") or ""),
                            "metric": str(_get(entry, "source_column") or _get(entry, "metric_path") or ""),
                            "reason": "SUPERSEDED_TAINTED 历史污染均值",
                        }
                    )
            continue
        if bool(_get(entry, "suspect_sentinel_unfiltered", False)):
            continue
        val = _get(entry, "value")
        if not isinstance(val, (int, float)) or isinstance(val, bool):
            continue
        root = _canonical_metric_token(str(_get(entry, "source_column") or _get(entry, "metric_path") or ""))
        if root:
            clean_by_root.setdefault(root, []).append(float(val))

    if not clean_by_root:
        return blacklist

    for _cid, entry in claim_registry.items():
        if not isinstance(entry, dict) and not hasattr(entry, "value"):
            continue
        if str(_get(entry, "status", "ACTIVE") or "ACTIVE").upper() == "SUPERSEDED_TAINTED":
            continue
        val = _get(entry, "value")
        if not isinstance(val, (int, float)) or isinstance(val, bool):
            continue
        fval = float(val)
        root = _canonical_metric_token(str(_get(entry, "source_column") or _get(entry, "metric_path") or ""))
        clean_vals = clean_by_root.get(root) or []
        if not clean_vals:
            # 允许基于同一列关键字子串匹配（如 ext_delay vs avg_ext_delay）
            for c_root, c_vals in clean_by_root.items():
                if root and c_root and len(root) >= 4 and len(c_root) >= 4 and (root in c_root or c_root in root):
                    clean_vals = c_vals
                    break
        if not clean_vals:
            continue

        is_tainted = False
        if bool(_get(entry, "suspect_sentinel_unfiltered", False)):
            # 若存在同源净值且二者显著不同，直接作废旧 raw 脏值
            if any(abs(fval - cv) > max(1.0, 0.2 * abs(cv)) for cv in clean_vals):
                is_tainted = True
        elif abs(fval) >= 1000.0:
            # V-68 (W3-E1): 启发式断崖哨兵作废严格限定于 L1 哨兵易感列（严禁误杀干净 L2 537 指标
            # 如 tb_total_bytes / tb0TbByteLength / allocRbNum / bytes / v_l2_537 或显式 suspect_sentinel_unfiltered=False 产物）
            digest_s = str(_get(entry, "sql_or_op_digest", "") or "").lower()
            sig_s = " ".join(
                str(_get(entry, k, "") or "")
                for k in ("source_column", "metric_path", "label")
            ).lower()
            unit_low = str(_get(entry, "unit", "") or "").strip().lower()
            explicit_clean_flag = (
                ("suspect_sentinel_unfiltered" in entry and entry.get("suspect_sentinel_unfiltered") is False)
                if isinstance(entry, dict)
                else (
                    hasattr(entry, "suspect_sentinel_unfiltered")
                    and getattr(entry, "suspect_sentinel_unfiltered") is False
                )
            )
            is_raw_l1_digest = (
                ("v_l1_srs_raw" in digest_s)
                and ("v_l2_537" not in digest_s)
                and ("v_l1_srs_valid" not in digest_s)
            )
            is_l2_or_non_sentinel = bool(
                "v_l2_537" in digest_s
                or "v_l1_srs_valid" in digest_s
                or "v_l1_srs_resource" in digest_s
                or "v_l1_ue_sounding_round" in digest_s
                or unit_low
                in (
                    "条",
                    "个",
                    "行",
                    "次",
                    "byte",
                    "bytes",
                    "b",
                    "kb",
                    "mb",
                    "rb",
                    "prb",
                    "byte/rb",
                    "b/rb",
                    "mbps",
                    "kbps",
                    "bps",
                )
                or re.search(
                    r"(?:tb_total_bytes|tb0tbbytelength|tb1tbbytelength|tb_bytes|allocRbNum|alloc_rb|"
                    r"se_byte_per_rb|byte_per_rb|bytes?\b|bler|schmcs|sumcs|surank|schedrank|schrank|"
                    r"acknack|harq|ambr|v_l2_537|throughput|tpt|"
                    r"(?:^|_)(?:cnt|count|rows|total|records|num_records|record_num|samples|sample_num|row_num|users|ue_cnt)(?:$|_))",
                    sig_s,
                    re.IGNORECASE,
                )
            )
            is_l1_sentinel_prone = bool(
                is_raw_l1_digest
                or re.search(
                    r"(?:usrrsrp|srsuenidb|presinr|postsinr|instbfsinrgain|bfgain|chereliarho|"
                    r"tavalue|ta_value|portfreqrsrp|freqantni|sinr|rsrp|nidb|delay|phase)",
                    sig_s,
                    re.IGNORECASE,
                )
            )
            if (
                not is_l2_or_non_sentinel
                and is_l1_sentinel_prone
                and (not explicit_clean_flag or is_raw_l1_digest)
            ):
                min_clean = min(abs(cv) for cv in clean_vals)
                if abs(fval) >= max(1000.0, 10.0 * max(min_clean, 1.0)):
                    is_tainted = True

        if is_tainted:
            _set_status(entry, "SUPERSEDED_TAINTED")
            rv = round(fval, 4)
            if rv not in seen_vals:
                seen_vals.add(rv)
                blacklist.append(
                    {
                        "value": rv,
                        "unit": str(_get(entry, "unit", "") or ""),
                        "metric": str(_get(entry, "source_column") or _get(entry, "metric_path") or ""),
                        "reason": "SUPERSEDED_TAINTED 含哨兵未过滤脏统计值（已被同源净值替代）",
                    }
                )
    return blacklist


def merge_queried_entity_whitelists(
    base: dict[str, list[Any]] | None,
    incoming: dict[str, list[Any]] | None,
    *,
    max_per_bucket: int = 500,
) -> dict[str, list[Any]]:
    """按实体类型分桶合并 QueriedEntityWhitelist（严禁压成无类型整数池）。"""
    out: dict[str, list[Any]] = {}
    for src in (base or {}, incoming or {}):
        if not isinstance(src, dict):
            continue
        for bucket, vals in src.items():
            if not isinstance(vals, list):
                continue
            cur = out.setdefault(str(bucket), [])
            seen = {str(x) for x in cur}
            for v in vals:
                sv = str(v).strip()
                if sv and sv not in seen and len(cur) < max_per_bucket:
                    seen.add(sv)
                    cur.append(v)
    return out


_HARNESS_PSEUDO_DISPLAY_UNITS_LOWER: frozenset[str] = frozenset(
    {"raw", "id", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "none", "null"}
)


def _merge_artifact_claims_into_registry(
    claim_registry: dict[str, dict[str, Any]],
    artifact: ToolArtifact,
) -> tuple[dict[str, dict[str, Any]], int]:
    """将工具产物中的 ClaimableMetric 合入纯 JSON claim_registry，强制按 artifact_id 隔离去重键严防跨 SQL 覆写（P0-3）。"""
    mp_to_cid: dict[str, str] = {}
    for cid, entry in claim_registry.items():
        if isinstance(entry, dict) and entry.get("metric_path"):
            raw_existing_mp = str(entry["metric_path"])
            existing_aid = str(entry.get("artifact_id") or "").strip()
            if "::" in raw_existing_mp:
                mp_to_cid[raw_existing_mp] = str(cid)
            elif existing_aid:
                mp_to_cid[f"{existing_aid}::{raw_existing_mp}"] = str(cid)
            else:
                mp_to_cid[raw_existing_mp] = str(cid)

    next_idx = len(claim_registry) + 1
    new_briefs: dict[str, dict[str, Any]] = {}
    added_cnt = 0
    art_id = str(artifact.artifact_id or "art")

    for raw_mp, raw_cm in (artifact.claimable_metrics or {}).items():
        cm = (
            raw_cm
            if isinstance(raw_cm, ClaimableMetric)
            else ClaimableMetric.model_validate(raw_cm)
        )
        base_mp = str(cm.metric_path or raw_mp)
        scoped_mp = base_mp if "::" in base_mp else f"{art_id}::{base_mp}"
        if scoped_mp in mp_to_cid:
            cid = mp_to_cid[scoped_mp]
        else:
            while f"c{next_idx}" in claim_registry:
                next_idx += 1
            cid = f"c{next_idx}"
            next_idx += 1
            mp_to_cid[scoped_mp] = cid
            added_cnt += 1

        raw_unit = str(cm.unit or "").strip()
        clean_unit = "" if raw_unit.lower() in _HARNESS_PSEUDO_DISPLAY_UNITS_LOWER else raw_unit
        dumped = cm.model_dump(mode="json")
        dumped["metric_path"] = scoped_mp
        dumped["artifact_id"] = art_id
        dumped["unit"] = clean_unit
        claim_registry[cid] = dumped
        brief_item: dict[str, Any] = {
            "metric_path": base_mp,
            "label": cm.label,
            "value": cm.value,
            "unit": clean_unit,
            "sample_size": cm.sample_size,
            "coverage_status": cm.coverage_status,
        }
        if str(cm.status or "ACTIVE").upper() != "ACTIVE":
            brief_item["status"] = cm.status
        new_briefs[cid] = brief_item
    return new_briefs, added_cnt


_DIMENSIONLESS_UNIT_ANNOTATION: str = "无量纲原始刻度（严禁添加 %/dB/ms 等单位）"


def _format_digest_unit(raw_unit: Any) -> str:
    u = str(raw_unit or "").strip()
    if not u or u.lower() in ("raw", "dimensionless", "none", "n/a"):
        return _DIMENSIONLESS_UNIT_ANNOTATION
    return u


_BUCKET_A_CAUSAL_RE = re.compile(
    r"(?:switches\.active_flips_total|switches\.config\.|active_switch_flips|changed_static_config|"
    r"dtx_driven_resource_ids|dtx_anom_pct|dtx_cnt|resourcedtxstatus|"
    r"changepoint|baseline_p50|burst_peak|burst_count|anchor\.(?:before|after|delta)|"
    r"主动配置开关|静态配置|变点前后|变点前|变点后|瞬态脉冲|DTX)",
    re.IGNORECASE,
)
_SQL_ROW_PATH_RE = re.compile(r"^\$\.sql_rows\[(\d+)\]\.(.+)$")
_PROBE_RES_PATH_RE = re.compile(r"^l1\.res(\d+)\.(.+)$")
_PROBE_STREAM_PATH_RE = re.compile(r"^l1\.stream\.([A-Za-z0-9_]+)\[(\d+)\]\.(.+)$")
_PROBE_RANK_PATH_RE = re.compile(r"^l2\.rank(\d+)\.(.+)$")


def _extract_claim_group_info(cid: str, c: dict[str, Any]) -> tuple[str, int, str]:
    """Return `(group_key, natural_order_idx, artifact_id)` for Bucket B All-or-Nothing grouping."""
    art_id = str(c.get("artifact_id") or "").strip()
    mp = str(c.get("metric_path") or cid).strip()
    if "::" in cid and not art_id:
        art_id = cid.split("::", 1)[0].strip()
    if "::" in mp:
        mp_tail = mp.split("::", 1)[1].strip()
    else:
        mp_tail = mp

    m_sql = _SQL_ROW_PATH_RE.match(mp_tail)
    if m_sql:
        return f"{art_id}::sql::{m_sql.group(2)}", int(m_sql.group(1)), art_id
    m_res = _PROBE_RES_PATH_RE.match(mp_tail)
    if m_res:
        return f"{art_id}::l1_res::{m_res.group(2)}", int(m_res.group(1)), art_id
    m_st = _PROBE_STREAM_PATH_RE.match(mp_tail)
    if m_st:
        return f"{art_id}::l1_stream::{m_st.group(1)}::{m_st.group(3)}", int(m_st.group(2)), art_id
    m_rk = _PROBE_RANK_PATH_RE.match(mp_tail)
    if m_rk:
        return f"{art_id}::l2_rank::{m_rk.group(2)}", int(m_rk.group(1)), art_id
    return f"{art_id}::single::{cid}", 0, art_id


def _build_stratified_claims_digest(
    claim_registry: dict[str, dict[str, Any]] | None,
    auto_derived_deltas: list[dict[str, Any]] | None = None,
    *,
    registered_claims: dict[str, dict[str, Any]] | None = None,
    recent_step_deltas: list[dict[str, Any]] | None = None,
    bucket_b_limit: int = 36,
    bucket_c_limit: int = 12,
) -> dict[str, list[dict[str, Any]]]:
    """D2 Section 2.1 瞬态三桶配额账本生成器（仅注入当步末尾瞬态提示，严禁落入持久 role='tool'）：
    - Bucket A (Lossless Causal Anchor): 开关翻转（含 0 次）、静态配置变更（bwpId/freqUserRbNum）、DTX 资源/计数、主变点 before/after/delta；
    - Bucket B (Group Completeness, All-or-Nothing): 同一 artifact_id 下 K <= 12 的分组按自然键序成套保留，绝不因 LIFO 截断丢弃 rid=2 或 105_1；
    - Bucket C (Controlled Coaxial Auto-Deltas): 最近两步的同轴 auto_derived_deltas。
    """
    reg = claim_registry if isinstance(claim_registry, dict) else {}
    recent_cids = set((registered_claims or {}).keys())

    bucket_a: list[dict[str, Any]] = []
    bucket_a_cids: set[str] = set()
    # group_key -> list of (natural_idx, order_idx, is_recent, is_count, entry)
    groups: dict[str, list[tuple[int, int, bool, bool, dict[str, Any]]]] = {}

    for order_idx, (cid, c) in enumerate(reg.items()):
        if not isinstance(c, dict):
            continue
        status = str(c.get("status") or "ACTIVE").strip().upper()
        if status != "ACTIVE" or bool(c.get("suspect_sentinel_unfiltered")):
            continue
        val = c.get("value")
        if val is None or isinstance(val, bool):
            continue
        raw_unit = str(c.get("unit") or "").strip()
        metric_lbl = str(c.get("label") or c.get("metric_path") or cid).strip()[:72]
        entry: dict[str, Any] = {
            "claim_id": str(cid),
            "metric": metric_lbl,
            "value": val,
            "unit": _format_digest_unit(raw_unit),
        }
        sig_blob = f"{cid} {c.get('metric_path') or ''} {metric_lbl}"
        if _BUCKET_A_CAUSAL_RE.search(sig_blob):
            bucket_a.append(entry)
            bucket_a_cids.add(str(cid))
            continue

        gkey, nat_idx, _ = _extract_claim_group_info(str(cid), c)
        is_count = raw_unit in ("条", "行", "次", "个")
        groups.setdefault(gkey, []).append((nat_idx, order_idx, str(cid) in recent_cids, is_count, entry))

    # Bucket B: rank groups (recent & non-count first, then latest artifact order), emit K <= 12 atomically in natural key order
    ranked_groups: list[tuple[int, int, int, str, list[dict[str, Any]]]] = []
    for gkey, members in groups.items():
        members.sort(key=lambda t: (t[0], t[1]))
        k_len = len(members)
        has_recent = any(m[2] for m in members)
        all_count = all(m[3] for m in members)
        max_order = max(m[1] for m in members)
        tier = (0 if not all_count else 2) + (0 if has_recent else 1)
        ranked_groups.append((tier, -max_order, k_len, gkey, [m[4] for m in members]))
    ranked_groups.sort(key=lambda t: (t[0], t[1]))

    bucket_b: list[dict[str, Any]] = []
    for _, _, k_len, _, entries in ranked_groups:
        if len(bucket_b) >= bucket_b_limit:
            break
        if 1 <= k_len <= 12:
            # All-or-Nothing: either keep ALL K members together, or skip if it wouldn't fit (unless bucket_b is still empty)
            if len(bucket_b) + k_len <= bucket_b_limit or not bucket_b:
                bucket_b.extend(entries)
        else:
            rem = bucket_b_limit - len(bucket_b)
            if rem > 0:
                bucket_b.extend(entries[:rem])

    # Bucket C: latest 2 steps' coaxial auto_derived_deltas
    src_deltas = recent_step_deltas if recent_step_deltas is not None else (auto_derived_deltas or [])
    bucket_c: list[dict[str, Any]] = []
    seen_deltas: set[tuple[str, str, str, Any]] = set()
    for d in src_deltas:
        if len(bucket_c) >= bucket_c_limit:
            break
        if not isinstance(d, dict):
            continue
        col = str(d.get("column") or "").strip()
        sdelta = d.get("signed_delta")
        if not col or sdelta is None:
            continue
        ga = str(d.get("group_a") or "").strip()
        gb = str(d.get("group_b") or "").strip()
        dk = (col, ga, gb, sdelta)
        if dk in seen_deltas:
            continue
        seen_deltas.add(dk)
        lbl = f"Δ{col} ({ga}→{gb})" if (ga and gb) else f"Δ{col}"
        bucket_c.append(
            {
                "metric": lbl[:72],
                "value": sdelta,
                "unit": _format_digest_unit(d.get("unit")),
                "kind": "auto_delta",
            }
        )

    return {
        "bucket_a_causal_anchors": bucket_a,
        "bucket_b_group_complete": bucket_b,
        "bucket_c_coaxial_deltas": bucket_c,
    }


def _build_active_claims_digest(
    claim_registry: dict[str, dict[str, Any]] | None,
    auto_derived_deltas: list[dict[str, Any]] | None = None,
    *,
    registered_claims: dict[str, dict[str, Any]] | None = None,
    limit: int = 40,
) -> list[dict[str, Any]]:
    """Backward-compatible flattened view over 3-bucket `_build_stratified_claims_digest`."""
    strat = _build_stratified_claims_digest(
        claim_registry,
        auto_derived_deltas,
        registered_claims=registered_claims,
        bucket_b_limit=max(12, limit - 8),
        bucket_c_limit=min(10, max(4, limit // 4)),
    )
    out: list[dict[str, Any]] = []
    out.extend(strat["bucket_a_causal_anchors"])
    out.extend(strat["bucket_b_group_complete"])
    out.extend(strat["bucket_c_coaxial_deltas"])
    return out[: max(limit, len(strat["bucket_a_causal_anchors"]))]


def _build_causal_probe_digest(op_label: str, sd: dict[str, Any]) -> dict[str, Any]:
    """Build compact hard-protected `probe_digest` for causal probes (Section 2.1)."""
    digest: dict[str, Any] = {"op": str(sd.get("op") or op_label)}
    anc = sd.get("anchor")
    if isinstance(anc, dict):
        digest["anchor"] = {
            k: anc.get(k)
            for k in ("anchor_id", "trigger_metric", "changepoint_wall_hms", "ref_wall_range", "anom_wall_range")
            if anc.get(k) is not None
        }
    if sd.get("mutation_regime") is not None:
        digest["mutation_regime"] = sd.get("mutation_regime")
    if isinstance(sd.get("physics_audit"), dict):
        digest["physics_audit"] = sd["physics_audit"]
    elif isinstance(sd.get("inv_phy_1_partial_resource_split"), dict):
        digest["physics_audit"] = {"INV-PHY-1_partial_resource_split": sd["inv_phy_1_partial_resource_split"]}

    l1_dec = sd.get("l1_decomposition") if isinstance(sd.get("l1_decomposition"), dict) else {}
    dtx_rids = sd.get("dtx_driven_resource_ids")
    if dtx_rids is None:
        dtx_rids = l1_dec.get("dtx_driven_resource_ids")
    if dtx_rids is None and isinstance(sd.get("physics_audit"), dict):
        dtx_rids = (sd["physics_audit"].get("INV-PHY-1_partial_resource_split") or {}).get("dtx_driven_resource_ids")
    if dtx_rids is not None:
        digest["dtx_driven_resource_ids"] = list(dtx_rids)

    if "active_switch_flips_total" in sd or "changed_static_switches" in sd:
        digest["active_switch_flips"] = {
            "total": sd.get("active_switch_flips_total"),
            "changed_static_switches": list(sd.get("changed_static_switches") or []),
            "changed_passive_flags": list(sd.get("changed_passive_flags") or []),
        }
    if "changed_static_configs" in sd:
        digest["changed_static_configs"] = list(sd.get("changed_static_configs") or [])[:8]

    res_c = l1_dec.get("resource_contrasts") if isinstance(l1_dec.get("resource_contrasts"), list) else sd.get("resource_contrasts")
    if isinstance(res_c, list) and res_c:
        digest["resource_contrasts"] = [
            {
                k: item.get(k)
                for k in (
                    "resourceId", "usrRsrp_ref_mean_dbm", "usrRsrp_anom_mean_dbm",
                    "usrRsrp_delta_db", "usrRsrp_verdict", "resourceDtxStatus_anom_pct", "dtx_driven_low_rsrp",
                )
                if k in item and item.get(k) is not None
            }
            for item in res_c[:12]
            if isinstance(item, dict)
        ]

    str_c = l1_dec.get("stream_contrasts") if isinstance(l1_dec.get("stream_contrasts"), dict) else sd.get("stream_contrasts")
    if isinstance(str_c, dict) and str_c:
        compact_streams: dict[str, list[dict[str, Any]]] = {}
        for fam, items in str_c.items():
            if isinstance(items, list):
                compact_streams[str(fam)] = [
                    {
                        k: it.get(k)
                        for k in ("column", "p50_ref", "p50_anom", "delta", "verdict")
                        if k in it and it.get(k) is not None
                    }
                    for it in items[:8]
                    if isinstance(it, dict)
                ]
        if compact_streams:
            digest["stream_contrasts"] = compact_streams
    return digest


_CAUSAL_PROBE_OPS: frozenset[str] = frozenset(
    {"anchor_anomaly_window", "decompose_window_contrast", "scan_t0_switches_and_comutations"}
)


def _build_compact_v70_tool_payload(
    *,
    tool_name: str,
    op_label: str,
    artifact: ToolArtifact,
    registered_claims: dict[str, dict[str, Any]],
    child_chart_refs: list[dict[str, Any]] | None = None,
    anti_dilution_warning: str | None = None,
    claim_registry: dict[str, dict[str, Any]] | None = None,
    auto_derived_deltas: list[dict[str, Any]] | None = None,
    cohort_update_notice: str | None = None,
    udt_cdt_guard_warning: str | None = None,
) -> dict[str, Any]:
    """构造写入持久 role='tool' 的不可变单步回执（上限 2,800 chars；不塞 active_claims_digest 与冗余 registered_claims）。"""
    _ = (claim_registry, auto_derived_deltas)  # D2: 三桶账本改由当步末尾瞬态参考块注入，严禁塞入持久 role='tool'
    sd = artifact.summary_dict if isinstance(artifact.summary_dict, dict) else {}
    payload: dict[str, Any] = {
        "artifact_id": artifact.artifact_id,
        "tool_name": tool_name,
        "op": op_label,
        "row_count": artifact.row_count,
        "coverage_status": artifact.coverage_status,
        "brief_highlights": str(artifact.brief_highlights or "")[:360],
    }
    if anti_dilution_warning:
        payload["anti_dilution_warning"] = anti_dilution_warning
    if udt_cdt_guard_warning:
        payload["udt_cdt_guard_warning"] = udt_cdt_guard_warning
    if cohort_update_notice:
        payload["focus_cohort_status"] = cohort_update_notice
    if registered_claims:
        payload["registered_claims_count"] = len(registered_claims)
    if artifact.limitations:
        payload["limitations"] = list(artifact.limitations[:3])

    if tool_name == "discover_workspace":
        for k in (
            "views_available",
            "matched_columns",
            "matched_count",
            "total_columns_indexed",
        ):
            if k in sd:
                payload[k] = sd[k]
    elif tool_name == "load_skill":
        for k in ("skill_id", "title", "missing_columns_in_dataset", "sop_text"):
            if k in sd:
                payload[k] = sd[k]
    elif tool_name == "run_sql":
        rows = sd.get("sql_rows") if "sql_rows" in sd else sd.get("rows")
        if isinstance(rows, list):
            # D2: 聚合小表（<= 20 行）完整无损保留，杜绝截断小区行或 min_wall/max_wall
            payload["rows"] = list(rows) if len(rows) <= 20 else rows[:10]
            payload["total_rows"] = len(rows)
        if sd.get("truncation_hint"):
            payload["truncation_hint"] = sd["truncation_hint"]
        aud_n = sd.get("audit_row_count")
        if aud_n is None:
            aud_n = sd.get("audit_row_cnt")
        if aud_n is not None:
            payload["audit_row_count"] = int(aud_n or 0)
    elif tool_name == "run_stat_tool":
        eff_op = str(sd.get("op") or op_label or "").strip().lower()
        if eff_op in _CAUSAL_PROBE_OPS:
            payload["probe_digest"] = _build_causal_probe_digest(eff_op, sd)
        compact_sd = {
            k: v
            for k, v in sd.items()
            if k not in ("raw_samples", "sample_values", "bootstrap_samples", "child_chart_refs", "excluded_coordinate_cols")
        }
        refs = child_chart_refs if child_chart_refs is not None else (
            sd.get("child_chart_refs") if isinstance(sd.get("child_chart_refs"), list) else []
        )
        if refs:
            compact_sd["child_chart_count"] = len(refs)
            compact_sd["child_chart_titles"] = [
                str(r.get("brief_highlights") or r.get("artifact_id") or "")[:64]
                for r in refs[:15]
                if isinstance(r, dict)
            ]
        payload["stat_summary"] = compact_sd
    elif tool_name == "emit_chart":
        meta_d = sd.get("meta") if isinstance(sd.get("meta"), dict) else {}
        warnings_list = sd.get("warnings") if isinstance(sd.get("warnings"), list) else meta_d.get("warnings")
        chart_info: dict[str, Any] = {
            "chart_type": sd.get("chart_type") or op_label,
            "title": sd.get("title"),
            "row_count": artifact.row_count,
            "empty": bool(sd.get("empty")),
            "downsampled": bool(sd.get("downsampled")),
            "has_chart_spec": bool(artifact.chart_spec_path),
        }
        if sd.get("regime_digest"):
            chart_info["regime_digest"] = sd["regime_digest"]
        # D8: 透传缺失列/可用列/全空列告警/错误，供 Investigator 自主修复列名拼写错误
        if sd.get("missing_y_cols"):
            chart_info["missing_y_cols"] = list(sd["missing_y_cols"])
            payload["missing_y_cols"] = list(sd["missing_y_cols"])
        if sd.get("available_columns"):
            chart_info["available_columns"] = list(sd["available_columns"])
            payload["available_columns"] = list(sd["available_columns"])
        if warnings_list:
            chart_info["warnings"] = list(warnings_list)
            payload["warnings"] = list(warnings_list)
        if sd.get("error"):
            chart_info["error"] = sd["error"]
            payload["error"] = sd["error"]
        payload["chart"] = chart_info
    else:
        if sd:
            payload["summary"] = sd

    return sanitize_json_value(payload)


_CAUSAL_OR_DEEP_QUERY_RE = re.compile(
    r"(?:为什么|为何|原因|根因|定位|排查|突变|劣化|异常|掉坑|跳变|是否.{0,8}(?:开关|环境|导致)|why|cause|reason|anomal|root)",
    re.IGNORECASE,
)


def build_v72_pacing_footer(
    remaining_inv_rounds: int,
    has_chart_now: bool,
    *,
    artifacts: list[Any] | None = None,
    assembled_context: dict[str, Any] | None = None,
    question: str = "",
) -> str:
    """v7.2 OPT-06 + v7.8 异常驱动双态探索节奏引导：
    - 仅当 `remaining_inv_rounds <= 1` 时注入软着陆收口提醒；
    - 深挖通道（3~7 步）：当探针/SQL 暴露子实体分裂、局部异常或伴随跳变列需交叉验证时，注入正向追查引导；
    - 快速通道（1~3 步）：当 `NO_SIGNIFICANT_MUTATION`、标准看家套图已覆答，或纯描述性/切片追问已有充分核验指标时，提前引导收敛收口。
    """
    rem = max(0, int(remaining_inv_rounds))
    if rem <= 1:
        return (
            "[FINAL_STEP_CONVERGE_WARNING | 剩余调查轮次: 最后 1 轮；"
            "严禁继续调用 run_sql 或 discover_workspace，否则将立即耗尽预算触发 PARTIAL_BUDGET！"
            "请立即基于已登记的 ClaimableMetric 调用 propose_conclusion（附四段因果骨架与报告草稿）正常收口。]"
        )
    if rem == 2 and not has_chart_now:
        return (
            "[剩余调查轮次: 2 轮；当前尚未产出任何交互图表！"
            "若问句涉及趋势/对比/分布，请务必在本轮完成最后取数并并行调用 emit_chart（或 domain_workflow）出图，"
            "将最后 1 轮专留给 propose_conclusion 正常收口，避免耗尽预算。]"
        )

    deep_reasons: list[str] = []
    has_no_sig_mutation = False
    has_complete_suite = False
    data_artifact_cnt = 0

    asm = assembled_context if isinstance(assembled_context, dict) else {}
    claim_cnt = len(asm.get("claim_registry") or {}) if isinstance(asm.get("claim_registry"), dict) else 0
    disp_sig = asm.get("subentity_dispersion_signal")
    if isinstance(disp_sig, dict) and disp_sig:
        res_t, stream_t = evaluate_dispersion_signal_flags(disp_sig)
        if res_t or stream_t:
            deep_reasons.append("子实体/高阶流显著分裂")

    for art in artifacts or []:
        sd = (
            art.summary_dict
            if hasattr(art, "summary_dict") and isinstance(art.summary_dict, dict)
            else (art.get("summary_dict") if isinstance(art, dict) and isinstance(art.get("summary_dict"), dict) else {})
        )
        tname_a = str(
            getattr(art, "tool_name", None) if hasattr(art, "tool_name") else (art.get("tool_name") if isinstance(art, dict) else "")
        ).strip().lower()
        if tname_a in ("drilldown_and_sql", "run_sql", "run_safe_sql", "stat_tool", "run_stat_tool", "joint_ambr_analysis"):
            data_artifact_cnt += 1
        if not sd:
            continue
        regime_s = str(sd.get("mutation_regime") or sd.get("regime") or sd.get("status") or "").strip().upper()
        if regime_s == "NO_SIGNIFICANT_MUTATION" or sd.get("is_no_significant_mutation") is True:
            has_no_sig_mutation = True
        if regime_s in ("PERIODIC_INTRA_FRAME_MUTATION", "STEP_CHANGE", "SINGLE_CHANGEPOINT", "MULTI_CHANGEPOINT", "TRANSIENT_BURST"):
            deep_reasons.append("检测到显著突变/帧内周期分裂")
        if sd.get("changepoint_detected") is True or sd.get("co_splitting_dims"):
            deep_reasons.append("存在待交叉验证的突变/分裂维度")
        if sd.get("per_crnti") or sd.get("crnti_splits") or sd.get("per_resource") or sd.get("drilldown_candidates"):
            deep_reasons.append("子实体/局部用户异常切片")
        if sd.get("rb_anomalies") or sd.get("local_anomaly") or sd.get("top_anomalies"):
            deep_reasons.append("局部 RB/用户异常")
        for sp_k in ("usrRsrp_res_spread_db", "bfgain_stream_spread_db", "stream_spread_db", "res_spread_db"):
            sp_v = sd.get(sp_k)
            if isinstance(sp_v, (int, float)) and not isinstance(sp_v, bool) and abs(float(sp_v)) >= 3.0:
                deep_reasons.append("跨资源/流间显著撕裂")
                break
        res_off = sd.get("residual_off_ratio")
        res_off_pct = sd.get("residual_off_pct")
        if (
            (isinstance(res_off, (int, float)) and not isinstance(res_off, bool) and float(res_off) > 0.05)
            or (isinstance(res_off_pct, (int, float)) and not isinstance(res_off_pct, bool) and float(res_off_pct) > 5.0)
        ):
            deep_reasons.append("残余未解释 OFF 比例 > 5%")
        for cm_k in ("verified_comutations", "unmapped_raw_leads", "top_comutations", "comutations"):
            cm_v = sd.get(cm_k)
            if isinstance(cm_v, list) and len(cm_v) > 0:
                deep_reasons.append("伴随跳变列待交叉核验")
                break
        wf_name = str(sd.get("workflow") or "").strip().lower()
        op_name = str(sd.get("op") or "").strip().lower()
        if wf_name in ("joint_l1_l2", "tdd_cli", "ta_causal", "changepoint", "spf_audit") or op_name == "domain_workflow":
            has_complete_suite = True

    unique_deep = list(dict.fromkeys(deep_reasons))
    if unique_deep:
        reason_str = "、".join(unique_deep[:3])
        return (
            f"[深挖通道 | 检测到未尽异常线索（{reason_str}）；"
            f"若当前异常尚有未验证的细分子维（如特定用户/RB段/参数耦合），"
            f"可继续调用 `discover_workspace` / `run_sql` 定向追查（剩余可用轮次: {rem}）；"
            "确认因果闭环后调用 `propose_conclusion` 输出结构化因果骨架与报告草稿。]"
        )

    is_straightforward_desc = (
        data_artifact_cnt >= 1
        and claim_cnt >= 2
        and bool(str(question or "").strip())
        and not bool(_CAUSAL_OR_DEEP_QUERY_RE.search(str(question or "")))
    )
    if has_no_sig_mutation or has_complete_suite or is_straightforward_desc:
        chart_note = "" if has_chart_now else "（若尚未出图可先补 1 张 `emit_chart` 或直接收口）"
        return (
            f"[快速通道 | 剩余可用轮次: {rem}；"
            f"当前查询核心核验指标已就绪{chart_note}，请勿重复拉取相同切片或冗余复跑混杂审计，"
            "直接调用 `propose_conclusion`（附四段因果骨架与报告草稿）快速收口。]"
        )

    return (
        f"[剩余可用轮次: {rem}；"
        "若当前异常尚有未验证的细分子维（如特定用户/RB段/参数耦合），"
        f"可继续调用 `discover_workspace` / `run_sql` 定向追查（剩余可用轮次: {rem}）；"
        "若单维盘点或全部子问已实证闭环，请直接调用 `propose_conclusion`（附结构化因果骨架与报告草稿）收口。]"
    )


# ---------------- Tool Executor Internal Helpers ----------------


def _describe_v70_tool_call(tool_name: str, args: dict[str, Any]) -> tuple[str, str, str]:
    """为单次工具调用生成 `(op_label, preview, ui_label)` 展示元数据。"""
    if tool_name == "run_sql":
        return (
            "sql",
            str(args.get("sql") or "").strip()[:240],
            f"执行只读 SQL ({str(args.get('purpose') or '数据查询')[:24]})",
        )
    if tool_name == "run_stat_tool":
        op_label = str(args.get("op") or "").strip()
        return (
            op_label,
            safe_json_dumps(args.get("params") or {})[:240],
            f"执行统计原语 ({op_label or 'stat'})",
        )
    if tool_name == "discover_workspace":
        return (
            "discover",
            str(args.get("query") or args.get("column_pattern") or "workspace")[:200],
            "侦察工作区列与覆盖度",
        )
    if tool_name == "load_skill":
        op_label = str(args.get("skill_id") or "").strip()
        return op_label, f"skill_id={op_label}", f"加载诊断技能 ({op_label})"
    if tool_name == "emit_chart":
        op_label = str(args.get("chart_type") or "bar").strip()
        return (
            op_label,
            str(args.get("title") or args.get("inline_sql") or "")[:200],
            f"渲染图表 ({op_label})",
        )
    if tool_name == "joint_ambr_analysis":
        return (
            str(args.get("focus_mode") or "full"),
            "explicit_shortcut=joint_5step",
            "执行 5 步跨层联合分析",
        )
    if tool_name == "explain_result":
        return "explain_result", f"record_id={args.get('record_id')}", "执行原始行微观回查"
    if tool_name == "request_clarification":
        return (
            str(args.get("missing_slot") or "clarification").strip(),
            str(args.get("question") or "")[:200],
            "等待用户澄清分析范围",
        )
    return "", safe_json_dumps(args)[:200], f"执行 {tool_name}"


def _sync_sql_cohort_and_coverage(
    *,
    art: ToolArtifact,
    sd: dict[str, Any],
    args: dict[str, Any],
    sql_str: str,
    purpose_str: str,
    call_ds_ids: list[str],
    has_ab_arms: bool,
    ab_arm_dataset_ids: dict[str, str],
    queried_dataset_ids: list[str],
    audit_row_count: int,
    memory: SessionWorkingMemory,
    assembled_ctx: dict[str, Any],
) -> int:
    """同步 SQL 工具成功执行后的数据集覆盖记录、审计行数以及 OPT-09 动态焦点子集配方。"""
    infer_covered = _resolve_hook("_infer_covered_dataset_ids_for_query", _infer_covered_dataset_ids_for_query)
    sql_rows = sd.get("sql_rows") if "sql_rows" in sd else sd.get("rows")
    covered = infer_covered(
        call_ds_ids=call_ds_ids,
        has_ab_arms=has_ab_arms,
        ab_arm_dataset_ids=ab_arm_dataset_ids,
        sql_or_where_texts=[sql_str],
        rows=sql_rows if isinstance(sql_rows, list) else None,
    )
    for did in covered:
        if did not in queried_dataset_ids:
            queried_dataset_ids.append(did)
    aud_val = sd.get("audit_row_count")
    if aud_val is None:
        aud_val = sd.get("audit_row_cnt")
    audit_row_count = max(audit_row_count, int(aud_val or 0))
    # OPT-09 + V-76 Breakpoint 2: Direct base-table EXPLAIN-validated hybrid init/narrow policy
    assembled_ctx.pop("_last_cohort_update_notice", None)
    if memory.active_plan is not None and art.row_count > 0:
        prev_coh = memory.active_plan.active_cohort_recipe
        prev_sig = (prev_coh.base_view, prev_coh.where_sql) if prev_coh is not None else None
        if "cohort_where_candidate" in sd:
            cand_where = sd.get("cohort_where_candidate")
            explain_ok = sd.get("cohort_explain_ok")
            is_direct = sd.get("cohort_is_direct_base_table")
        else:
            from ..safe_sql import extract_direct_cohort_where_from_ast

            cand_where = extract_direct_cohort_where_from_ast(sql_str)
            explain_ok = None
            is_direct = cand_where is not None

        save_flag = bool(
            args.get("save_as_focus_cohort")
            or args.get("set_focus_cohort")
            or args.get("update_cohort")
        )
        eff_row_count = (
            sd.get("cohort_matched_rows")
            if sd.get("cohort_matched_rows") is not None
            else (
                sd.get("focus_cohort_rows")
                if sd.get("focus_cohort_rows") is not None
                else art.row_count
            )
        )
        upd_cohort_fn = _resolve_hook("update_plan_cohort_from_sql", update_plan_cohort_from_sql)
        fmt_cohort_fn = _resolve_hook("format_focus_cohort_brief", format_focus_cohort_brief)
        upd_kwargs: dict[str, Any] = {
            "referenced_views": sd.get("referenced_views") or [],
            "where_expr": cand_where,
            "row_count": eff_row_count,
            "label": purpose_str,
            "force_set": save_flag,
        }
        try:
            upd_sig = inspect.signature(upd_cohort_fn).parameters
            if "save_as_focus_cohort" in upd_sig:
                upd_kwargs["save_as_focus_cohort"] = save_flag
            if "cohort_hit_ratio" in upd_sig:
                upd_kwargs["cohort_hit_ratio"] = sd.get("cohort_hit_ratio")
            if "explain_validated" in upd_sig:
                upd_kwargs["explain_validated"] = explain_ok
            if "is_direct_base_table" in upd_sig:
                upd_kwargs["is_direct_base_table"] = is_direct
        except (TypeError, ValueError):
            pass

        upd_coh = upd_cohort_fn(memory.active_plan, **upd_kwargs)
        if upd_coh is not None:
            new_sig = (upd_coh.base_view, upd_coh.where_sql)
            assembled_ctx["active_cohort_recipe"] = upd_coh.model_dump(mode="json")
            mounted_s = {str(x).lower() for x in (assembled_ctx.get("mounted_sources") or [])}
            eff_n = sd.get("cohort_matched_rows") or sd.get("focus_cohort_rows") or upd_coh.row_count
            assembled_ctx["focus_cohort_brief"] = fmt_cohort_fn(
                upd_coh,
                focus_cohort_rows=eff_n,
                focus_segment_window_rows=sd.get("focus_segment_window_rows"),
                has_l1_and_l2=("l1_srs" in mounted_s and "l2_537" in mounted_s),
            )
            if new_sig != prev_sig:
                verb = "更新" if prev_sig is not None else "创建"
                n_str = str(int(eff_n)) if isinstance(eff_n, int) and not isinstance(eff_n, bool) else "N/A"
                assembled_ctx["_last_cohort_update_notice"] = (
                    f"已{verb}焦点子集视图 v_focus_cohort (N={n_str}, base={upd_coh.base_view}, "
                    f"WHERE {upd_coh.where_sql[:120]})；本轮后续 SQL/统计/出图可直接查询 v_focus_cohort。"
                )
    return audit_row_count


def _sync_stat_anchor_and_coverage(
    *,
    art: ToolArtifact,
    sd: dict[str, Any],
    stat_op: str,
    stat_params: dict[str, Any],
    state: AgentGraphState,
    call_ds_ids: list[str],
    has_ab_arms: bool,
    ab_arm_dataset_ids: dict[str, str],
    queried_dataset_ids: list[str],
    audit_events: list[dict[str, Any]],
    audit_row_count: int,
    memory: SessionWorkingMemory,
    assembled_ctx: dict[str, Any],
) -> int:
    """同步 `run_stat_tool` 产出的 FocusState 2.5 对比锚点、混杂审计事件与覆盖数据集。"""
    if stat_op in ("anchor_anomaly_window", "decompose_window_contrast", "scan_t0_switches_and_comutations"):
        rec_probe = _resolve_hook("record_causal_probe_into_focus_state_25", record_causal_probe_into_focus_state_25)
        rec_probe(
            memory,
            op=stat_op,
            summary_dict=sd,
            brief_highlights=art.brief_highlights,
            turn_id=str(state.get("analysis_id") or ""),
        )
        _raw_anc = sd.get("anchor")
        if isinstance(_raw_anc, dict) and _raw_anc.get("changepoint_ts_ms") is not None:
            _r_ts = _raw_anc.get("ref_ts_ms")
            _a_ts = _raw_anc.get("anom_ts_ms")
            if (
                isinstance(_r_ts, (list, tuple))
                and isinstance(_a_ts, (list, tuple))
                and len(_r_ts) == 2
                and len(_a_ts) == 2
                and tuple(_r_ts) != tuple(_a_ts)
            ):
                assembled_ctx["active_contrast_anchor"] = sanitize_json_value(_raw_anc)
    if stat_op == "audit_confounders" and isinstance(sd.get("audit_event"), dict):
        audit_events.append(sanitize_json_value(sd["audit_event"]))
    where_texts = [
        str(stat_params.get(k) or "")
        for k in ("where_sql", "group_a_where", "group_b_where", "target_condition_sql")
        if stat_params.get(k)
    ]
    infer_covered = _resolve_hook("_infer_covered_dataset_ids_for_query", _infer_covered_dataset_ids_for_query)
    covered = infer_covered(
        call_ds_ids=call_ds_ids,
        has_ab_arms=has_ab_arms,
        ab_arm_dataset_ids=ab_arm_dataset_ids,
        sql_or_where_texts=where_texts,
        rows=None,
    )
    for did in covered:
        if did not in queried_dataset_ids:
            queried_dataset_ids.append(did)
    aud_val = sd.get("audit_row_count")
    if aud_val is None:
        aud_val = sd.get("audit_row_cnt")
    return max(audit_row_count, int(aud_val or 0))


def _format_v70_tool_exception(
    exc: Exception,
    *,
    tool_name: str,
    batch_sql_errs: list[str],
) -> dict[str, Any]:
    """将工具执行异常转换为结构化错误回执，并按规则更新 SQL 批量错误计数。"""
    if isinstance(exc, SqlColumnNotFoundError):
        batch_sql_errs.append(f"col_not_found:{exc.missing_col}")
        return {
            "error": "SqlColumnNotFoundError",
            "missing_col": exc.missing_col,
            "referenced_views": exc.referenced_views,
            "other_views_with_col": exc.other_views_with_col,
            "suggestions": exc.suggestions,
            "candidate_columns": exc.candidate_columns,
            "message": str(exc),
        }
    if isinstance(exc, UnsafeSqlError):
        if is_uwtime_guard_error(exc):
            # Wave 1: uwTime guard NEVER increments SQL circuit breaker
            return {
                "error": "SafeSqlUwTimeError",
                "message": str(exc) or _UWTIME_GUARD_GUIDANCE,
                "fix_guidance": _UWTIME_GUARD_GUIDANCE,
                "counts_toward_sql_breaker": False,
                "uwTime_guard": True,
            }
        batch_sql_errs.append(f"unsafe_sql:{str(exc)[:80]}")
        return {
            "error": "UnsafeSqlError",
            "message": str(exc),
            "fix_guidance": (
                "请遵守只读视图沙箱规范：仅查询预清洗视图、对 dBm 绝对功率列使用 rf_dbm_mean(col)/rf_p50(col)、"
                "禁止查 v_l1_srs_arrays（改用 run_stat_tool(op='array_channel_stats')）。"
            ),
        }
    if isinstance(exc, KeyError):
        return {
            "error": "KeyError",
            "message": str(exc),
            "available_skills": list(SKILL_IDS) if tool_name == "load_skill" else [],
        }
    if is_uwtime_guard_error(exc):
        return {
            "error": "SafeSqlUwTimeError",
            "message": str(exc) or _UWTIME_GUARD_GUIDANCE,
            "fix_guidance": _UWTIME_GUARD_GUIDANCE,
            "counts_toward_sql_breaker": False,
            "uwTime_guard": True,
        }
    if tool_name == "run_sql":
        batch_sql_errs.append(f"{type(exc).__name__}:{str(exc)[:80]}")
    return {
        "error": type(exc).__name__,
        "message": str(exc)[:400],
    }


def _compute_anti_dilution_warning(
    *,
    tool_name: str,
    args: dict[str, Any],
    assembled_ctx: dict[str, Any],
    question: str,
) -> str | None:
    """Wave 1 防稀释警报：若数据集存在子实体功率/流间撕裂且本步 SQL 未覆盖分组维度，生成置顶提醒。"""
    disp_sig = assembled_ctx.get("subentity_dispersion_signal")
    if (
        tool_name != "run_sql"
        or not isinstance(disp_sig, dict)
        or not disp_sig
        or not is_query_in_dispersion_scope(question)
    ):
        return None
    res_t, stream_t = evaluate_dispersion_signal_flags(disp_sig)
    sql_low = str(args.get("sql") or "").lower()
    warn_bits: list[str] = []
    if res_t and "resourceid" not in sql_low:
        sp_v = disp_sig.get("p90_spread_db") or disp_sig.get("delta_p50_spread_db") or 0.0
        warn_bits.append(
            f"【防稀释警报】检测到同轮发跨 resourceId 严重功率撕裂（极差约 {float(sp_v):.1f} dB，全局均值已被稀释），"
            "请按 resourceId 分组查 v_l1_srs_resource 拆解各资源独立轨迹。"
        )
    if stream_t and "instbfsinrgain[2]" not in sql_low and "instbfsinrgain[3]" not in sql_low:
        k_hi = max(1, int(disp_sig.get("active_bfgain_dims") or 4) - 1)
        warn_bits.append(
            f"【防稀释警报】检测到高阶空间流塌陷，请查 v_l1_srs_resource 覆盖全部活跃流 instBfSinrGain[0..{k_hi}]。"
        )
    return " ".join(warn_bits) if warn_bits else None


def _finalize_entity_whitelist_and_taint(
    *,
    rt: ToolRuntime,
    prior_loaded_arts: list[ToolArtifact],
    memory: SessionWorkingMemory,
    claim_registry: dict[str, dict[str, Any]],
    assembled_ctx: dict[str, Any],
) -> tuple[dict[str, list[Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Wave 2 (Verifier 3.0)：合并分桶实体白名单、小分组同列差值并执行 SUPERSEDED_TAINTED 脏均值作废。"""
    merge_wl = _resolve_hook("merge_queried_entity_whitelists", merge_queried_entity_whitelists)
    extract_wl = _resolve_hook("extract_queried_entity_whitelist", extract_queried_entity_whitelist)
    build_deltas = _resolve_hook("build_small_group_auto_deltas", build_small_group_auto_deltas)
    supersede_fn = _resolve_hook("supersede_tainted_claims", supersede_tainted_claims)

    merged_entities = merge_wl(
        assembled_ctx.get("queried_entity_whitelist"),
        None,
    )
    accum_deltas: list[dict[str, Any]] = list(assembled_ctx.get("auto_derived_deltas") or [])
    for loaded_a in prior_loaded_arts:
        a_sd = loaded_a.summary_dict if isinstance(loaded_a.summary_dict, dict) else {}
        rows_src = a_sd.get("sql_rows") if isinstance(a_sd.get("sql_rows"), list) else None
        if not rows_src and isinstance(getattr(loaded_a, "sample_rows", None), list):
            rows_src = loaded_a.sample_rows
        if isinstance(a_sd.get("queried_entity_whitelist"), dict):
            merged_entities = merge_wl(merged_entities, a_sd["queried_entity_whitelist"])
        elif rows_src:
            merged_entities = merge_wl(merged_entities, extract_wl(rows_src))
        raw_deltas = a_sd.get("auto_derived_deltas")
        if not isinstance(raw_deltas, list) and rows_src:
            raw_deltas = build_deltas(rows_src, catalog=getattr(rt, "catalog", None))
        if isinstance(raw_deltas, list):
            for d_item in raw_deltas:
                if isinstance(d_item, dict) and d_item not in accum_deltas and len(accum_deltas) < 256:
                    accum_deltas.append(d_item)
    if memory.active_plan is not None and memory.active_plan.active_contrast_anchor is not None:
        anc_m = memory.active_plan.active_contrast_anchor
        anc_ent: dict[str, list[Any]] = {}
        if anc_m.crntis:
            anc_ent["crnti"] = list(anc_m.crntis)
        if anc_m.cell_keys:
            anc_ent["cell_key"] = list(anc_m.cell_keys)
        if anc_m.ambrs:
            anc_ent["ambr"] = list(anc_m.ambrs)
        if anc_m.changepoint_wall_hms:
            anc_ent["wall_time_hms"] = [anc_m.changepoint_wall_hms]
        if anc_ent:
            merged_entities = merge_wl(merged_entities, anc_ent)

    tainted_blacklist = supersede_fn(
        claim_registry,
        list(assembled_ctx.get("forbidden_tainted_values") or []),
    )
    return merged_entities, accum_deltas, tainted_blacklist


def _index_artifact_into_plan(
    *,
    artifact: ToolArtifact,
    state: AgentGraphState,
    memory: SessionWorkingMemory,
    cur_scope_hash: str,
    mount_hash: str,
    call_ds_ids: list[str],
) -> None:
    """将成功工具产物索引写入当前活跃调查计划的 artifact_index 与焦点事件锚点。"""
    if memory.active_plan is None:
        return
    entry, ev_anchors, _ = artifact_to_index_entry(
        artifact,
        turn_id=state["analysis_id"],
        scope_hash=cur_scope_hash,
        mount_config_hash=mount_hash,
        dataset_ids=call_ds_ids,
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


def _collect_and_index_produced_artifacts(
    *,
    rt: ToolRuntime,
    state: AgentGraphState,
    steps_taken: int,
    call_latency_ms: float,
    produced_arts: list[ToolArtifact],
    eff_scope: ScopeFilter,
    call_ds_ids: list[str],
    mount_hash: str,
    memory: SessionWorkingMemory,
    claim_registry: dict[str, dict[str, Any]],
    new_refs: list[ArtifactRef],
    prior_loaded_arts: list[ToolArtifact],
    seen_prior_aids: set[str],
) -> tuple[dict[str, dict[str, Any]], int, list[dict[str, Any]]]:
    """合并主产物及 domain_workflow 携带的 child_chart_refs：注册 Claim、更新索引并发射 artifact_ready SSE。"""
    merge_claims = _resolve_hook("_merge_artifact_claims_into_registry", _merge_artifact_claims_into_registry)
    total_added_claims = 0
    merged_briefs: dict[str, dict[str, Any]] = {}
    cur_scope_hash = compute_scope_hash(eff_scope, call_ds_ids, mount_hash)
    seen_new_ref_ids: set[str] = {r.artifact_id for r in new_refs}
    collected_child_chart_refs: list[dict[str, Any]] = []

    for idx_a, prod_art in enumerate(produced_arts):
        ref = ArtifactRef.model_validate(prod_art.model_dump())
        if ref.artifact_id not in seen_new_ref_ids:
            seen_new_ref_ids.add(ref.artifact_id)
            new_refs.append(ref)
        if prod_art.artifact_id not in seen_prior_aids:
            seen_prior_aids.add(prod_art.artifact_id)
            prior_loaded_arts.append(prod_art)

        briefs, added = merge_claims(claim_registry, prod_art)
        merged_briefs.update(briefs)
        total_added_claims += added

        emit_turn_event(
            "artifact_ready",
            state,
            node="v70_tool_executor",
            step_no=steps_taken,
            payload={
                "artifact_id": prod_art.artifact_id,
                "tool_name": prod_art.tool_name,
                "evidence_type": prod_art.evidence_type.value,
                "grain": prod_art.grain.value,
                "coverage_status": prod_art.coverage_status,
                "cache_hit": False,
                "row_count": prod_art.row_count,
                "has_chart_spec": bool(prod_art.chart_spec_path),
                "brief_highlights": prod_art.brief_highlights,
                "tool_latency_ms": call_latency_ms if idx_a == 0 else 0.0,
            },
        )

        _index_artifact_into_plan(
            artifact=prod_art,
            state=state,
            memory=memory,
            cur_scope_hash=cur_scope_hash,
            mount_hash=mount_hash,
            call_ds_ids=call_ds_ids,
        )

        # Wave 1: 无损透传 domain_workflow 等产物携带的全部 child_chart_refs / child_chart_artifact_ids
        prod_sd = prod_art.summary_dict if isinstance(prod_art.summary_dict, dict) else {}
        raw_child_refs = prod_sd.get("child_chart_refs")
        child_ref_objs: list[ArtifactRef] = []
        seen_child_local: set[str] = set()
        if isinstance(raw_child_refs, list):
            for raw_cr in raw_child_refs:
                try:
                    cr_obj = (
                        raw_cr if isinstance(raw_cr, ArtifactRef) else ArtifactRef.model_validate(raw_cr)
                    )
                except Exception:
                    continue
                if cr_obj.artifact_id and cr_obj.artifact_id not in seen_child_local:
                    seen_child_local.add(cr_obj.artifact_id)
                    child_ref_objs.append(cr_obj)
        raw_child_ids = prod_sd.get("child_chart_artifact_ids")
        if isinstance(raw_child_ids, list):
            for raw_cid in raw_child_ids:
                cid_s = str(raw_cid or "").strip()
                if not cid_s or cid_s in seen_child_local:
                    continue
                loaded_c = rt.load_artifact(cid_s)
                if loaded_c is not None:
                    seen_child_local.add(cid_s)
                    child_ref_objs.append(ArtifactRef.model_validate(loaded_c.model_dump()))

        for child_ref in child_ref_objs:
            collected_child_chart_refs.append(child_ref.model_dump(mode="json"))
            if child_ref.artifact_id not in seen_new_ref_ids:
                seen_new_ref_ids.add(child_ref.artifact_id)
                new_refs.append(child_ref)
            loaded_child = rt.load_artifact(child_ref.artifact_id)
            if loaded_child is not None:
                if loaded_child.artifact_id not in seen_prior_aids:
                    seen_prior_aids.add(loaded_child.artifact_id)
                    prior_loaded_arts.append(loaded_child)
                c_briefs, c_added = merge_claims(claim_registry, loaded_child)
                merged_briefs.update(c_briefs)
                total_added_claims += c_added
                _index_artifact_into_plan(
                    artifact=loaded_child,
                    state=state,
                    memory=memory,
                    cur_scope_hash=cur_scope_hash,
                    mount_hash=mount_hash,
                    call_ds_ids=call_ds_ids,
                )
            emit_turn_event(
                "artifact_ready",
                state,
                node="v70_tool_executor",
                step_no=steps_taken,
                payload={
                    "artifact_id": child_ref.artifact_id,
                    "tool_name": child_ref.tool_name,
                    "evidence_type": child_ref.evidence_type.value,
                    "grain": child_ref.grain.value,
                    "coverage_status": child_ref.coverage_status,
                    "cache_hit": False,
                    "row_count": child_ref.row_count,
                    "has_chart_spec": bool(child_ref.chart_spec_path),
                    "brief_highlights": child_ref.brief_highlights,
                    "tool_latency_ms": 0.0,
                },
            )

    return merged_briefs, total_added_claims, collected_child_chart_refs


# Register local helpers in _ORIGINAL_HOOKS so monkeypatches on either module are honored.
_ORIGINAL_HOOKS.update(
    {
        "_infer_covered_dataset_ids_for_query": _infer_covered_dataset_ids_for_query,
        "supersede_tainted_claims": supersede_tainted_claims,
        "merge_queried_entity_whitelists": merge_queried_entity_whitelists,
        "_merge_artifact_claims_into_registry": _merge_artifact_claims_into_registry,
        "_build_compact_v70_tool_payload": _build_compact_v70_tool_payload,
        "build_v72_pacing_footer": build_v72_pacing_footer,
    }
)


# ---------------- v7.0 Node 3: Deterministic Tool Executor ----------------


def v70_tool_executor_node(
    state: AgentGraphState,
    rt: ToolRuntime,
    skill_registry: SkillRegistry | None = None,
) -> dict[str, Any]:
    """v7.0-Lean Node 3：执行 5 大确定性安全原语与快捷工作流，统一采集 Provenance 2.0 Claim 与 SSE 事件。"""
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()

    dec = state.get("planner_decision") or {}
    action = str(dec.get("action") or "EXECUTE_TOOLS")
    pending_calls = list(dec.get("pending_tool_calls") or [])

    mounts = [SessionDatasetMount.model_validate(m) for m in (state.get("mounts") or [])]
    eff_scope = ScopeFilter.model_validate(state.get("scope") or {})
    memory = SessionWorkingMemory.model_validate(state["working_memory"])
    orig_plan_wall_time_range = (
        memory.active_plan.focus.wall_time_range
        if memory.active_plan is not None
        else None
    )
    raw_turn_wtr = state.get("turn_wall_time_range") or (
        (state.get("assembled_context") or {}).get("turn_wall_time_range")
        if isinstance(state.get("assembled_context"), dict)
        else None
    )
    has_turn_only_wtr = bool(isinstance(raw_turn_wtr, (list, tuple)) and len(raw_turn_wtr) == 2 and all(str(x or "").strip() for x in raw_turn_wtr))
    if has_turn_only_wtr and eff_scope.wall_time_range is None:
        eff_scope = eff_scope.model_copy(update={"wall_time_range": (str(raw_turn_wtr[0]).strip(), str(raw_turn_wtr[1]).strip())})
    mount_hash = str(state.get("mount_config_hash") or compute_mount_config_hash(mounts))

    assembled_ctx = dict(state.get("assembled_context") or {})
    claim_registry: dict[str, dict[str, Any]] = dict(assembled_ctx.get("claim_registry") or {})
    audit_row_count = int(assembled_ctx.get("audit_row_count") or 0)
    step_new_deltas: list[dict[str, Any]] = []
    step_registered_cids: list[str] = []

    has_ab_arms = bool(state.get("has_ab_arms"))
    ab_arm_dataset_ids: dict[str, str] = {
        str(k): str(v) for k, v in (state.get("ab_arm_dataset_ids") or {}).items() if v
    }
    enabled_ids = [m.dataset_id for m in mounts if m.enabled]
    target_ds_ids = list(assembled_ctx.get("target_dataset_ids") or enabled_ids)

    steps_taken = int(state.get("steps_taken") or 0)
    investigator_messages = list(state.get("investigator_messages") or [])
    consecutive_sql_errors = dict(state.get("consecutive_sql_errors") or {})
    audit_events = list(state.get("audit_events") or [])
    queried_dataset_ids = list(state.get("queried_dataset_ids") or [])
    new_refs: list[ArtifactRef] = []

    registry = skill_registry or SkillRegistry(rt.settings.knowledge_dir)

    # 预收集前序 ToolArtifact 供 emit_chart(source_artifact_id=...) 使用
    prior_loaded_arts: list[ToolArtifact] = []
    seen_prior_aids: set[str] = set()
    for raw_ref in state.get("turn_artifacts") or []:
        aid = raw_ref.artifact_id if isinstance(raw_ref, ArtifactRef) else str(raw_ref.get("artifact_id") or "")
        if aid and aid not in seen_prior_aids:
            loaded = rt.load_artifact(aid)
            if loaded is not None:
                seen_prior_aids.add(aid)
                prior_loaded_arts.append(loaded)

    is_shortcut_run = action in ("SHORTCUT_JOINT_5STEP", "SHORTCUT_RL1_MICRO")

    # P0-1: 汇总当前活跃视图真实列名供 load_skill 标注缺失列
    active_view_cols_map = assembled_ctx.get("active_view_columns")
    flat_active_cols: set[str] = set()
    if isinstance(active_view_cols_map, dict):
        for col_list in active_view_cols_map.values():
            if isinstance(col_list, list):
                flat_active_cols.update(str(c) for c in col_list if str(c).strip())

    # P0-2: 按“整批全败的 LLM 推理轮次”累计 SQL 错误，而非按单批次内并行条数直接掐死
    batch_sql_ok = 0
    batch_sql_errs: list[str] = []

    # OPT-06: 计算剩余调查轮次并按异常驱动双态节奏生成回执尾注
    inv_steps_now = int(state.get("investigator_steps") or 0)
    eff_tier_now = str(state.get("effort_tier") or "STANDARD").strip().upper()
    resolve_budgets_fn = _resolve_hook("_resolve_budgets", _resolve_budgets)
    eff_max_steps_now, _ = resolve_budgets_fn(
        eff_tier_now,
        rt.settings,
        critic_loopbacks=int(state.get("critic_loopbacks") or 0),
    )
    remaining_inv_rounds = max(0, eff_max_steps_now - inv_steps_now)

    def _build_round_budget_footer(has_chart_now: bool) -> str:
        pacing_fn = _resolve_hook("build_v72_pacing_footer", build_v72_pacing_footer)
        return pacing_fn(
            remaining_inv_rounds,
            has_chart_now,
            artifacts=prior_loaded_arts,
            assembled_context=assembled_ctx,
            question=str(state.get("question") or ""),
        )

    append_msg_fn = _resolve_hook("append_tool_result_message", append_tool_result_message)
    compact_payload_fn = _resolve_hook("_build_compact_v70_tool_payload", _build_compact_v70_tool_payload)

    last_tc_idx = len(pending_calls) - 1
    hitl_clarification_user_msg: str | None = None

    for idx_tc, tc in enumerate(pending_calls):
        tok = get_active_cancel_token()
        if tok is not None:
            tok.check()

        call_id = str(tc.get("call_id") or f"v70_call_{steps_taken + idx_tc + 1}")
        tool_name = str(tc.get("name") or "").strip()
        args = tc.get("arguments") if isinstance(tc.get("arguments"), dict) else {}

        steps_taken += 1
        bind_log_context(node_name="v70_tool_executor", step_no=steps_taken)

        op_label, preview, ui_label = _describe_v70_tool_call(tool_name, args)

        emit_turn_event(
            "sql_or_tool_step",
            state,
            node="v70_tool_executor",
            step_no=steps_taken,
            payload={
                "step_no": steps_taken,
                "call_id": call_id,
                "tool_name": tool_name,
                "op": op_label,
                "phase": "started",
                "sql_or_params_preview": preview,
                "ui_step_label": ui_label,
            },
        )
        emit_turn_event(
            "tool_started",
            state,
            node="v70_tool_executor",
            step_no=steps_taken,
            payload={
                "call_id": call_id,
                "tool_name": tool_name,
                "op": op_label,
                "dataset_ids": list(target_ds_ids),
                "ui_step_label": ui_label,
            },
        )

        # 允许工具入参显式覆盖 dataset_ids 子集（受 enabled_ids 限制）
        raw_call_ds = args.get("dataset_ids")
        if isinstance(raw_call_ds, list) and raw_call_ds:
            enabled_set = set(enabled_ids)
            call_ds_ids = [str(d) for d in raw_call_ds if str(d) in enabled_set] or list(target_ds_ids)
        else:
            call_ds_ids = list(target_ds_ids)

        t_call = time.perf_counter()
        produced_arts: list[ToolArtifact] = []
        error_payload: dict[str, Any] | None = None
        tool_udt_cdt_guard_warn: str | None = None
        udt_cdt_cc: dict[str, Any] = (
            assembled_ctx.get("udt_cdt_crosscheck")
            if isinstance(assembled_ctx.get("udt_cdt_crosscheck"), dict)
            else resolve_udt_cdt_crosscheck_from_state(state)
        )

        try:
            if tool_name == "discover_workspace":
                raw_st = args.get("source_types")
                st_arg = tuple(str(x) for x in raw_st) if isinstance(raw_st, (list, tuple)) and raw_st else ("l1_srs", "l2_537")
                discover_fn = _resolve_hook("run_discover_workspace", run_discover_workspace)
                art = discover_fn(
                    rt,
                    dataset_ids=call_ds_ids,
                    query=str(args.get("query") or ""),
                    column_pattern=str(args.get("column_pattern") or ""),
                    source_types=st_arg,
                    top_k=int(args.get("top_k") or 15),
                    mounts=mounts,
                    scope=eff_scope,
                )
                produced_arts = [art]

            elif tool_name == "load_skill":
                load_skill_fn = _resolve_hook("run_load_skill", run_load_skill)
                art = load_skill_fn(
                    rt,
                    skill_id=str(args.get("skill_id") or "").strip(),
                    registry=registry,
                    active_columns=flat_active_cols or None,
                )
                produced_arts = [art]

            elif tool_name == "run_sql":
                sql_str = str(args.get("sql") or "").strip()
                purpose_str = str(args.get("purpose") or "").strip()
                cur_cohort = (
                    memory.active_plan.active_cohort_recipe
                    if (memory.active_plan is not None and memory.active_plan.active_cohort_recipe is not None)
                    else assembled_ctx.get("active_cohort_recipe")
                )
                sql_fn = _resolve_hook("run_safe_sql_tool", run_safe_sql_tool)
                art = sql_fn(
                    rt,
                    dataset_ids=call_ds_ids,
                    sql=sql_str,
                    purpose=purpose_str,
                    mounts=mounts,
                    scope=eff_scope,
                    active_cohort_recipe=cur_cohort,
                )
                sd = art.summary_dict if isinstance(art.summary_dict, dict) else {}
                if sd.get("counts_toward_sql_breaker") is False or sd.get("uwTime_guard"):
                    # Wave 1: uwTime 时间解析护栏不计入 SQL 连续报错熔断次数！
                    error_payload = {
                        "error": str(sd.get("error") or "SafeSqlUwTimeError"),
                        "message": str(sd.get("message") or art.brief_highlights or _UWTIME_GUARD_GUIDANCE),
                        "fix_guidance": str(sd.get("fix_guidance") or _UWTIME_GUARD_GUIDANCE),
                        "counts_toward_sql_breaker": False,
                        "uwTime_guard": True,
                    }
                else:
                    produced_arts = [art]
                    batch_sql_ok += 1
                    audit_row_count = _sync_sql_cohort_and_coverage(
                        art=art,
                        sd=sd,
                        args=args,
                        sql_str=sql_str,
                        purpose_str=purpose_str,
                        call_ds_ids=call_ds_ids,
                        has_ab_arms=has_ab_arms,
                        ab_arm_dataset_ids=ab_arm_dataset_ids,
                        queried_dataset_ids=queried_dataset_ids,
                        audit_row_count=audit_row_count,
                        memory=memory,
                        assembled_ctx=assembled_ctx,
                    )

            elif tool_name == "run_stat_tool":
                stat_op = str(args.get("op") or "").strip()
                raw_params = args.get("params")
                stat_params = dict(raw_params) if isinstance(raw_params, dict) else {}
                if not stat_params:
                    stat_params = {
                        k: v for k, v in args.items() if k not in ("op", "params", "dataset_ids")
                    }
                if "treat_crntis_as_single_ue" not in stat_params and "treat_crntis_as_single_ue" in args:
                    stat_params["treat_crntis_as_single_ue"] = args.get("treat_crntis_as_single_ue")
                explicit_single_ue_flag = "treat_crntis_as_single_ue" in stat_params
                # OPT-16 Hard Anti-Fabrication Guard: block merging concurrent CDT CRNTIs into a single UE
                if udt_cdt_cc.get("forbid_merge") and bool(stat_params.get("treat_crntis_as_single_ue")):
                    stat_params["treat_crntis_as_single_ue"] = False
                    k_cc = int(udt_cdt_cc.get("distinct_crnti_cnt") or 0)
                    hitl_hint = (
                        "请调用 request_clarification 请用户指定目标 crnti 或切换全小区分布"
                        if k_cc > 8
                        else "请按独立 crnti 分组呈现并在 premise_verdicts 中标记 verdict='REFUTED'（首句置顶【前提纠偏：实测为多用户并发 CDT】）"
                    )
                    tool_udt_cdt_guard_warn = (
                        f"已拦截并强制关闭 treat_crntis_as_single_ue=False：实测存在 {k_cc or '多个'} 个同时段并发重叠 CRNTI（多用户 CDT），"
                        f"严禁合并为单用户序列；{hitl_hint}。"
                    )
                elif (
                    not explicit_single_ue_flag
                    and str(udt_cdt_cc.get("status") or "") == "UDT_CONFIRMED"
                    and bool(udt_cdt_cc.get("user_claimed_single_ue"))
                    and bool(udt_cdt_cc.get("recommend_treat_crntis_as_single_ue"))
                    and (
                        stat_op in ("anchor_anomaly_window", "decompose_window_contrast")
                        or (
                            stat_op == "domain_workflow"
                            and str(stat_params.get("workflow") or "").strip().lower() in ("ta_causal", "changepoint")
                        )
                    )
                ):
                    stat_params["treat_crntis_as_single_ue"] = True

                # Wave 3: FocusState 2.5 自动继承 active_contrast_anchor，严禁继承退化锚点
                if (
                    stat_op in ("decompose_window_contrast", "scan_t0_switches_and_comutations")
                    and not stat_params.get("anchor")
                    and not stat_params.get("ref_ts_ms")
                    and memory.active_plan is not None
                    and memory.active_plan.active_contrast_anchor is not None
                ):
                    _anc_cur = memory.active_plan.active_contrast_anchor
                    if _anc_cur.changepoint_ts_ms is not None and tuple(_anc_cur.ref_ts_ms) != tuple(_anc_cur.anom_ts_ms):
                        stat_params["anchor"] = _anc_cur.model_dump(mode="json")

                cur_cohort = (
                    memory.active_plan.active_cohort_recipe
                    if (memory.active_plan is not None and memory.active_plan.active_cohort_recipe is not None)
                    else assembled_ctx.get("active_cohort_recipe")
                )
                stat_view_s = str(stat_params.get("view") or "").strip().lower()
                stat_uses_cohort = (
                    stat_view_s in ("v_focus_cohort", "v_focus_segment_window")
                    or "v_focus_cohort" in safe_json_dumps(stat_params)
                    or "v_focus_segment_window" in safe_json_dumps(stat_params)
                )
                stat_fn = _resolve_hook("run_stat_tool", run_stat_tool)
                stat_kwargs: dict[str, Any] = {
                    "op": stat_op,
                    "dataset_ids": call_ds_ids,
                    "params": stat_params,
                    "mounts": mounts,
                    "scope": eff_scope,
                }
                if cur_cohort is not None and stat_uses_cohort:
                    try:
                        stat_sig = inspect.signature(stat_fn)
                        if "active_cohort_recipe" in stat_sig.parameters or any(
                            p.kind == inspect.Parameter.VAR_KEYWORD for p in stat_sig.parameters.values()
                        ):
                            stat_kwargs["active_cohort_recipe"] = cur_cohort
                        else:
                            stat_params.setdefault(
                                "active_cohort_recipe",
                                cur_cohort.model_dump(mode="json")
                                if hasattr(cur_cohort, "model_dump")
                                else cur_cohort,
                            )
                    except (TypeError, ValueError):
                        pass
                art = stat_fn(rt, **stat_kwargs)
                produced_arts = [art]
                sd = art.summary_dict if isinstance(art.summary_dict, dict) else {}
                audit_row_count = _sync_stat_anchor_and_coverage(
                    art=art,
                    sd=sd,
                    stat_op=stat_op,
                    stat_params=stat_params,
                    state=state,
                    call_ds_ids=call_ds_ids,
                    has_ab_arms=has_ab_arms,
                    ab_arm_dataset_ids=ab_arm_dataset_ids,
                    queried_dataset_ids=queried_dataset_ids,
                    audit_events=audit_events,
                    audit_row_count=audit_row_count,
                    memory=memory,
                    assembled_ctx=assembled_ctx,
                )

            elif tool_name == "emit_chart":
                raw_y = args.get("y_cols")
                y_cols = (
                    [str(c) for c in raw_y if str(c).strip()]
                    if isinstance(raw_y, list)
                    else ([str(raw_y)] if raw_y else [])
                )
                raw_single_ue = args.get("treat_crntis_as_single_ue")
                eff_single_ue: bool | None = bool(raw_single_ue) if raw_single_ue is not None else None
                if udt_cdt_cc.get("forbid_merge") and eff_single_ue is True:
                    eff_single_ue = False
                    k_cc = int(udt_cdt_cc.get("distinct_crnti_cnt") or 0)
                    hitl_hint = (
                        "请调用 request_clarification 请用户指定目标 crnti 或切换全小区分布"
                        if k_cc > 8
                        else "请按独立 crnti 分组呈现并在 premise_verdicts 中标记 verdict='REFUTED'（首句置顶【前提纠偏：实测为多用户并发 CDT】）"
                    )
                    tool_udt_cdt_guard_warn = (
                        f"已拦截 emit_chart 的 treat_crntis_as_single_ue=True 并覆写为 False：实测存在 {k_cc or '多个'} 个同时段并发重叠 CRNTI（多用户 CDT），"
                        f"严禁合并为单用户序列；{hitl_hint}。"
                    )
                cur_cohort = (
                    memory.active_plan.active_cohort_recipe
                    if (memory.active_plan is not None and memory.active_plan.active_cohort_recipe is not None)
                    else assembled_ctx.get("active_cohort_recipe")
                )
                emit_fn = _resolve_hook("run_emit_chart", run_emit_chart)
                emit_kwargs: dict[str, Any] = {
                    "dataset_ids": call_ds_ids,
                    "chart_type": str(args.get("chart_type") or "bar"),
                    "title": str(args.get("title") or "Chart"),
                    "x_col": str(args.get("x_col") or ""),
                    "y_cols": y_cols,
                    "source_artifact_id": args.get("source_artifact_id"),
                    "inline_sql": args.get("inline_sql"),
                    "facet_col": args.get("facet_col"),
                    "subtitle": str(args.get("subtitle") or ""),
                    "mounts": mounts,
                    "scope": eff_scope,
                    "prior_artifacts": prior_loaded_arts,
                }
                try:
                    emit_sig = inspect.signature(emit_fn)
                    has_var_kw = any(
                        p.kind == inspect.Parameter.VAR_KEYWORD for p in emit_sig.parameters.values()
                    )
                    if args.get("dual_panel_metrics") is not None and (
                        "dual_panel_metrics" in emit_sig.parameters or has_var_kw
                    ):
                        emit_kwargs["dual_panel_metrics"] = args.get("dual_panel_metrics")
                    if eff_single_ue is not None and (
                        "treat_crntis_as_single_ue" in emit_sig.parameters or has_var_kw
                    ):
                        emit_kwargs["treat_crntis_as_single_ue"] = eff_single_ue
                    if cur_cohort is not None and (
                        "active_cohort_recipe" in emit_sig.parameters or has_var_kw
                    ):
                        emit_kwargs["active_cohort_recipe"] = cur_cohort
                except (TypeError, ValueError):
                    pass
                art = emit_fn(rt, **emit_kwargs)
                produced_arts = [art]

            elif tool_name == "joint_ambr_analysis":
                focus_mode = str(args.get("focus_mode") or "full")
                joint_fn = _resolve_hook("run_joint_ambr_analysis", run_joint_ambr_analysis)
                art, extras = joint_fn(
                    rt,
                    dataset_ids=call_ds_ids,
                    mounts=mounts,
                    scope=eff_scope,
                    focus_mode=focus_mode,
                )
                produced_arts = [art, *extras]
                for did in call_ds_ids:
                    if did not in queried_dataset_ids:
                        queried_dataset_ids.append(did)
                audit_events.append({"op": "joint_ambr_5step", "dataset_ids": list(call_ds_ids)})

            elif tool_name == "explain_result":
                explain_fn = _resolve_hook("run_explain_result", run_explain_result)
                art = explain_fn(
                    rt,
                    dataset_ids=call_ds_ids,
                    record_id=args.get("record_id"),
                    slot_range=eff_scope.slot_range,
                    rb_range=eff_scope.rb_range,
                    mounts=mounts,
                    scope=eff_scope,
                )
                produced_arts = [art]
                for did in call_ds_ids:
                    if did not in queried_dataset_ids:
                        queried_dataset_ids.append(did)

            elif tool_name == "request_clarification":
                clar_q = str(args.get("question") or "请确认待分析的目标数据集与分析口径。").strip()
                clar_reason = str(args.get("reason") or "存在待确认的分析范围或目标歧义。").strip()
                missing_slot = str(args.get("missing_slot") or "scope").strip()
                raw_opts = args.get("options")
                raw_opt_labels = [
                    str(o).strip()
                    for o in (raw_opts if isinstance(raw_opts, list) else [])
                    if str(o).strip()
                ]
                if not raw_opt_labels:
                    raw_opt_labels = ["使用当前全部已启用数据集继续", "取消本轮分析"]
                hitl_options: list[dict[str, str]] = [
                    {"id": f"opt_{i + 1}", "label": lbl} for i, lbl in enumerate(raw_opt_labels)
                ]
                if not any(o["id"] == "cancel" or "取消" in o["label"] for o in hitl_options):
                    hitl_options.append({"id": "cancel", "label": "取消本轮分析"})

                hitl_payload = sanitize_json_value(
                    {
                        "trace_id": str(state.get("trace_id") or ""),
                        "question": str(state.get("question") or ""),
                        "scope": eff_scope.model_dump(mode="json"),
                        "intent": dict(state.get("parsed_intent") or {}),
                        "mount_config_hash": mount_hash,
                        "hitl_prompt": clar_q,
                        "options": hitl_options,
                        "raw_options": raw_opt_labels,
                        "reason": clar_reason,
                        "missing_slot": missing_slot,
                        "source_tool": "request_clarification",
                        "call_id": call_id,
                    }
                )
                if state.get("analysis_id") and state.get("session_id") and getattr(rt, "db", None) is not None:
                    with contextlib.suppress(Exception):
                        rt.db.save_turn(
                            analysis_id=str(state["analysis_id"]),
                            session_id=str(state["session_id"]),
                            parent_analysis_id=state.get("parent_analysis_id"),
                            question=str(state.get("question") or ""),
                            parsed_intent=dict(state.get("parsed_intent") or {}),
                            status="WAITING_HITL",
                            stop_reason="HITL_CLARIFICATION_REQUIRED",
                            mount_config_hash=mount_hash,
                            checkpoint=hitl_payload,
                            plan_id=memory.active_plan.plan_id if memory.active_plan else None,
                            plan_action=str(state.get("plan_action") or ""),
                        )
                emit_turn_event(
                    "hitl_interrupt",
                    state,
                    node="v70_tool_executor",
                    step_no=steps_taken,
                    payload={
                        "status": "WAITING_HITL",
                        "mount_config_hash": mount_hash,
                        "ambiguity_kind": missing_slot,
                        "hitl_prompt": clar_q,
                        "options": hitl_options,
                        "reason": clar_reason,
                        "missing_slot": missing_slot,
                        "source_tool": "request_clarification",
                    },
                )
                interrupt_fn = _resolve_hook("interrupt", interrupt)
                try:
                    resume_data = interrupt_fn(hitl_payload)
                except RuntimeError as intr_exc:
                    if "runnable context" in str(intr_exc).lower() or "get_config" in str(intr_exc).lower():
                        # 离线/单测直接调用节点（非 LangGraph runnable 上下文）：优雅返回纯 JSON-native WAITING_HITL 状态
                        assembled_ctx["hitl_clarification"] = hitl_payload
                        assembled_ctx["claim_registry"] = claim_registry
                        assembled_ctx["audit_row_count"] = audit_row_count
                        return {
                            "turn_artifacts": [r.model_dump(mode="json") for r in new_refs],
                            "steps_taken": steps_taken,
                            "cache_hits": rt.get_turn_cache_hits(),
                            "investigator_messages": investigator_messages,
                            "consecutive_sql_errors": consecutive_sql_errors,
                            "audit_events": audit_events,
                            "queried_dataset_ids": queried_dataset_ids,
                            "assembled_context": sanitize_json_value(assembled_ctx),
                            "working_memory": memory.model_dump(mode="json"),
                            "turn_status": "WAITING_HITL",
                            "planner_decision": {
                                "action": "WAITING_HITL",
                                "pending_tool_calls": [],
                                "clarification": hitl_payload,
                            },
                        }
                    raise

                # 从 LangGraph Command(resume=...) 恢复：将用户澄清结果写回 tool message，供 Investigator 续跑
                resume_dict = resume_data if isinstance(resume_data, dict) else {"user_choice": str(resume_data or "")}
                if resume_dict.get("refreshed_mounts"):
                    mounts = [SessionDatasetMount.model_validate(m) for m in resume_dict["refreshed_mounts"]]
                    mount_hash = compute_mount_config_hash(mounts)
                if resume_dict.get("refreshed_working_memory"):
                    refreshed_mem = SessionWorkingMemory.model_validate(resume_dict["refreshed_working_memory"])
                    for rf in refreshed_mem.background.active_facts():
                        memory.background.upsert_fact(rf)
                if resume_dict.get("slot_range") is not None:
                    eff_scope.slot_range = tuple(resume_dict["slot_range"])  # type: ignore[assignment]
                if resume_dict.get("rb_range") is not None:
                    eff_scope.rb_range = tuple(resume_dict["rb_range"])  # type: ignore[assignment]
                user_choice_s = str(resume_dict.get("user_choice") or "").strip()
                sel_ds_ids = resume_dict.get("selected_dataset_ids")
                clar_ack = sanitize_json_value(
                    {
                        "status": "clarification_received",
                        "missing_slot": missing_slot,
                        "question": clar_q,
                        "user_choice": user_choice_s,
                        "selected_dataset_ids": sel_ds_ids if isinstance(sel_ds_ids, list) else None,
                        "slot_range": list(eff_scope.slot_range) if eff_scope.slot_range is not None else None,
                        "rb_range": list(eff_scope.rb_range) if eff_scope.rb_range is not None else None,
                    }
                )
                assembled_ctx["hitl_clarification"] = hitl_payload
                assembled_ctx["hitl_resolution"] = clar_ack
                if not is_shortcut_run:
                    investigator_messages = append_msg_fn(
                        investigator_messages,
                        call_id=call_id,
                        tool_name=tool_name,
                        payload_dict=clar_ack,
                    )
                    hitl_clarification_user_msg = (
                        f"【用户澄清确认】{user_choice_s or missing_slot}。"
                        "请基于以上澄清结果继续完成当前诊断。"
                    )
                emit_turn_event(
                    "sql_or_tool_step",
                    state,
                    node="v70_tool_executor",
                    step_no=steps_taken,
                    payload={
                        "step_no": steps_taken,
                        "call_id": call_id,
                        "tool_name": tool_name,
                        "op": op_label,
                        "phase": "completed",
                        "sql_or_params_preview": preview,
                        "latency_ms": round((time.perf_counter() - t_call) * 1000.0, 2),
                        "registered_claims_cnt": 0,
                        "ui_step_label": f"已收到用户澄清 ({user_choice_s[:24] or missing_slot})",
                    },
                )
                continue

            else:
                error_payload = {
                    "error": "UnknownToolError",
                    "tool_name": tool_name,
                    "message": (
                        f"未知工具 '{tool_name}'。可用原语：discover_workspace, load_skill, "
                        "run_sql, run_stat_tool, emit_chart, request_clarification, propose_conclusion。"
                    ),
                }

        except OperationCancelledError:
            raise
        except BaseException as _maybe_intr:
            if type(_maybe_intr).__name__ in ("GraphInterrupt", "NodeInterrupt"):
                raise
            if not isinstance(_maybe_intr, Exception):
                raise
            error_payload = _format_v70_tool_exception(
                _maybe_intr,
                tool_name=tool_name,
                batch_sql_errs=batch_sql_errs,
            )

        call_latency_ms = round((time.perf_counter() - t_call) * 1000.0, 2)

        if error_payload is not None:
            has_chart_so_far = any(bool(getattr(r, "chart_spec_path", None)) for r in new_refs)
            footer_for_msg = _build_round_budget_footer(has_chart_so_far) if idx_tc == last_tc_idx else None
            emit_turn_event(
                "sql_or_tool_step",
                state,
                node="v70_tool_executor",
                step_no=steps_taken,
                payload={
                    "step_no": steps_taken,
                    "call_id": call_id,
                    "tool_name": tool_name,
                    "op": op_label,
                    "phase": "error",
                    "sql_or_params_preview": preview,
                    "latency_ms": call_latency_ms,
                    "registered_claims_cnt": 0,
                    "error_hint": str(error_payload.get("message") or "")[:240],
                    "ui_step_label": f"{tool_name} 执行报错（准备自修）",
                },
            )
            if not is_shortcut_run:
                investigator_messages = append_msg_fn(
                    investigator_messages,
                    call_id=call_id,
                    tool_name=tool_name,
                    payload_dict=error_payload,
                    budget_footer=footer_for_msg,
                )
            continue

        # 成功分支：合并 ClaimableMetric、记录 ArtifactRef（含 domain_workflow child_chart_refs 透传）、更新先验列表、发射 SSE
        primary_art = produced_arts[0]
        merged_briefs, total_added_claims, collected_child_chart_refs = _collect_and_index_produced_artifacts(
            rt=rt,
            state=state,
            steps_taken=steps_taken,
            call_latency_ms=call_latency_ms,
            produced_arts=produced_arts,
            eff_scope=eff_scope,
            call_ds_ids=call_ds_ids,
            mount_hash=mount_hash,
            memory=memory,
            claim_registry=claim_registry,
            new_refs=new_refs,
            prior_loaded_arts=prior_loaded_arts,
            seen_prior_aids=seen_prior_aids,
        )
        if merged_briefs:
            step_registered_cids.extend(str(k) for k in merged_briefs.keys())
        for _pa in produced_arts:
            _pa_sd = _pa.summary_dict if isinstance(_pa.summary_dict, dict) else {}
            if isinstance(_pa_sd.get("auto_derived_deltas"), list):
                step_new_deltas.extend(d for d in _pa_sd["auto_derived_deltas"] if isinstance(d, dict))

        emit_turn_event(
            "sql_or_tool_step",
            state,
            node="v70_tool_executor",
            step_no=steps_taken,
            payload={
                "step_no": steps_taken,
                "call_id": call_id,
                "tool_name": tool_name,
                "op": op_label,
                "phase": "completed",
                "sql_or_params_preview": preview,
                "latency_ms": call_latency_ms,
                "registered_claims_cnt": total_added_claims,
                "ui_step_label": f"完成 {ui_label}",
            },
        )

        # Wave 1: 防稀释提醒
        tool_anti_dilution_warn = _compute_anti_dilution_warning(
            tool_name=tool_name,
            args=args,
            assembled_ctx=assembled_ctx,
            question=str(state.get("question") or ""),
        )

        if not is_shortcut_run:
            has_chart_so_far = any(bool(getattr(r, "chart_spec_path", None)) for r in new_refs)
            footer_for_msg = _build_round_budget_footer(has_chart_so_far) if idx_tc == last_tc_idx else None
            cohort_notice = assembled_ctx.pop("_last_cohort_update_notice", None)
            compact_kwargs: dict[str, Any] = {
                "tool_name": tool_name,
                "op_label": op_label,
                "artifact": primary_art,
                "registered_claims": merged_briefs,
                "child_chart_refs": collected_child_chart_refs or None,
                "anti_dilution_warning": tool_anti_dilution_warn,
            }
            try:
                cp_sig = inspect.signature(compact_payload_fn).parameters
                if cohort_notice and "cohort_update_notice" in cp_sig:
                    compact_kwargs["cohort_update_notice"] = cohort_notice
                if tool_udt_cdt_guard_warn and "udt_cdt_guard_warning" in cp_sig:
                    compact_kwargs["udt_cdt_guard_warning"] = tool_udt_cdt_guard_warn
            except (TypeError, ValueError):
                pass
            compact_payload = compact_payload_fn(**compact_kwargs)
            if tool_udt_cdt_guard_warn and isinstance(compact_payload, dict) and "udt_cdt_guard_warning" not in compact_payload:
                compact_payload["udt_cdt_guard_warning"] = tool_udt_cdt_guard_warn
            investigator_messages = append_msg_fn(
                investigator_messages,
                call_id=call_id,
                tool_name=tool_name,
                payload_dict=compact_payload,
                budget_footer=footer_for_msg,
            )

    if hitl_clarification_user_msg and not is_shortcut_run:
        # Cross-process HITL resume boundary: append a concise role="user" turn so DeepSeek-Reasoner
        # resumes cleanly without needing historical reasoning_content from before the interrupt.
        investigator_messages = [*investigator_messages, {"role": "user", "content": hitl_clarification_user_msg}]

    if batch_sql_ok > 0 or batch_sql_errs:
        rec_sql_round = _resolve_hook("record_sql_batch_round", record_sql_batch_round)
        consecutive_sql_errors = rec_sql_round(
            consecutive_sql_errors,
            sql_succeeded_in_round=batch_sql_ok,
            sql_errors_in_round=batch_sql_errs,
        )

    merged_entities, accum_deltas, tainted_blacklist = _finalize_entity_whitelist_and_taint(
        rt=rt,
        prior_loaded_arts=prior_loaded_arts,
        memory=memory,
        claim_registry=claim_registry,
        assembled_ctx=assembled_ctx,
    )

    # D3: 严禁将单轮观测窗 turn_wall_time_range 写回持久 memory.active_plan.focus.wall_time_range
    if has_turn_only_wtr and memory.active_plan is not None:
        memory.active_plan.focus.wall_time_range = orig_plan_wall_time_range

    # D2 Bucket C: 保留最近 2 步产出的同轴 auto_derived_deltas 供瞬态三桶账本消费
    raw_hist = assembled_ctx.get("recent_step_auto_deltas_history")
    delta_hist: list[list[dict[str, Any]]] = (
        [list(x) for x in raw_hist if isinstance(x, list)] if isinstance(raw_hist, list) else []
    )
    if step_new_deltas:
        delta_hist.append(step_new_deltas[:24])
        delta_hist = delta_hist[-2:]
    recent_2step_deltas: list[dict[str, Any]] = [d for step_ds in reversed(delta_hist) for d in step_ds][:24]

    assembled_ctx["claim_registry"] = claim_registry
    assembled_ctx["audit_row_count"] = audit_row_count
    assembled_ctx["queried_entity_whitelist"] = merged_entities
    assembled_ctx["auto_derived_deltas"] = accum_deltas
    assembled_ctx["recent_step_auto_deltas_history"] = delta_hist
    assembled_ctx["recent_step_auto_deltas"] = recent_2step_deltas
    assembled_ctx["last_step_registered_claim_ids"] = step_registered_cids[-40:]
    assembled_ctx["forbidden_tainted_values"] = tainted_blacklist

    updates: dict[str, Any] = {
        "turn_artifacts": [r.model_dump(mode="json") for r in new_refs],
        "steps_taken": steps_taken,
        "cache_hits": rt.get_turn_cache_hits(),
        "investigator_messages": investigator_messages,
        "consecutive_sql_errors": consecutive_sql_errors,
        "audit_events": audit_events,
        "queried_dataset_ids": queried_dataset_ids,
        "assembled_context": assembled_ctx,
        "working_memory": memory.model_dump(mode="json"),
    }

    if is_shortcut_run:
        # 快捷按钮（explicit_shortcut == "joint_5step" / RL-1）确定性直达合成节点，零额外回环
        proposal = ConclusionProposal(
            conclusion_kind=(
                ConclusionKind.AB_EVALUATION
                if (has_ab_arms and not state.get("user_restricted_single_arm"))
                else ConclusionKind.DESCRIPTIVE_OBSERVATION
            ),
            summary_points=[
                r.brief_highlights for r in new_refs[:4] if r.brief_highlights
            ]
            or ["已完成显式快捷确定性分析，请查看核验指标与图表。"],
        )
        updates["conclusion_proposal"] = proposal.model_dump(mode="json")
        updates["planner_decision"] = {"action": "SHORTCUT_DONE", "pending_tool_calls": []}
    else:
        updates["planner_decision"] = {"action": "TOOLS_COMPLETED", "pending_tool_calls": []}

    return updates


def route_after_v70_tool_executor(
    state: AgentGraphState,
) -> Literal["v70_investigator", "v70_synthesizer", "__end__"]:
    dec = state.get("planner_decision") or {}
    if dec.get("action") == "WAITING_HITL" or str(state.get("turn_status") or "") == "WAITING_HITL":
        return "__end__"
    if dec.get("action") == "SHORTCUT_DONE":
        return "v70_synthesizer"
    return "v70_investigator"
