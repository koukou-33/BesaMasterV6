"""v7.2 t0 开关审计与 0ms Parquet 元数据预裁剪全表伴随跳变扫描模块（从 causal_probes.py 解耦，OPT-13）。

导出：
- `_prune_columns_via_parquet_metadata`: 0ms Parquet RowGroup Metadata 预裁剪（剔除全空/零方差常数列及 4 层非物理列）；
- `exec_scan_t0_switches_and_comutations` (`op="scan_t0_switches_and_comutations"`):
  Pass A 主动配置开关 vs 运行态被动标志严格分层审计 + Pass B 全表伴随跳变双层隔离输出（`verified_comutations` / `unmapped_raw_leads`）
  + Pass C 同小区多用户共现率与物理一致性证伪审计（`INV-PHY-1..4`）。
"""

from __future__ import annotations

import collections
import math
import time
from pathlib import Path
from typing import Any, Literal

import duckdb

from ..data.duckdb_session import _parquet_list_sql
from ..data.header_norm import sql_ident
from ..data.metrics import LINEAR_POWER_MAX_DBM, LINEAR_POWER_MIN_DBM
from ..data.waveform import _is_monotonic_clock_or_counter, _is_non_physical_column
from ..knowledge.catalog import fmt_col_zh, sql_col_ref
from ..schemas import (
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .causal_probes import (
    _DEFAULT_MAX_SCAN_COLS,
    _DEFAULT_TOP_K,
    _build_probe_entity_whitelist,
    _clean_display_unit,
    _ensure_anchor_for_probe,
    _fast_cliffs_delta,
    _is_degenerate_anchor,
    _resolve_anchor_window_filters,
    _resolve_compatible_where_for_view,
    _robust_z_shift,
    _summarize_group,
)
from .registry import ToolRuntime, compute_semantic_fingerprint
from .stat_tools import (
    _check_audit_row_count,
    _describe_view_cols,
    _detect_is_dbm,
    _filter_samples,
    _get_sentinels_set,
    _is_numeric_duckdb_type,
    _make_claim,
    _open_session_duckdb_compat,
    _resolve_col_name,
    _view_exists,
    build_drilldown_candidate,
    build_drilldown_next_mining_leads,
    format_drilldown_highlights,
    rf_linear_power_mean,
)

# ---------------------------------------------------------------------------
# Probe 3: scan_t0_switches_and_comutations (0ms Parquet Metadata Pre-Pruning)
# ---------------------------------------------------------------------------

# OPT-01: 算子入口硬剔除系统坐标与内部身份列（严禁进入伴随跳变、开关审计、摘要与账本）
_SYSTEM_COORD_EXCLUDE_LOWER: frozenset[str] = frozenset(
    {
        "radio_slot",
        "record_id",
        "file_row_id",
        "ts_epoch_ms",
        "ts_rel_sec",
        "sounding_round_id",
        "wall_time_ms",
        "wall_time_hms",
        "radio_time_label",
        "dataset_id",
        "file_id",
        "domain_id",
        "segment_id",
        "flow_status",
        "csv_structure_status",
        "role_arm",
        "alias_label",
        "cell_key",
        "crnti",
        "slot_in_frame",
        "row_id",
        "line_no",
        "seq",
        "index",
    }
)

# OPT-12 / Gate E: 未映射列双层隔离契约声明
_UNMAPPED_COMUTATION_NOTICE: str = (
    "字典未登记物理定义，仅作原始异动线索，严禁根据英文缩写臆测其物理含义"
)


def _prune_columns_via_parquet_metadata(
    con: duckdb.DuckDBPyConnection,
    parquet_paths: list[str],
    all_cols: dict[str, str],
    catalog: Any,
    *,
    exclude_cols_lower: set[str],
    source_type: str = "l1_srs",
) -> tuple[list[str], dict[str, Any]]:
    """0ms Parquet RowGroup Metadata 预裁剪：零数据页 I/O 剪除全空列、零方差常数列及 4 层非物理列。"""
    t_m0 = time.perf_counter()
    total_cols = len(all_cols)
    pruned_empty_or_const = 0
    pruned_non_physical = 0
    pruned_non_numeric = 0

    col_stats: dict[str, list[Any]] = {}  # col -> [total_num_values, min_str_or_num, max_str_or_num, all_null_rg]
    used_parquet_meta = False

    if parquet_paths:
        try:
            plist = _parquet_list_sql(parquet_paths)
            meta_rows = con.execute(
                f"""
                SELECT path_in_schema, num_values, stats_null_count, stats_min_value, stats_max_value
                FROM parquet_metadata({plist})
                """
            ).fetchall()
            used_parquet_meta = True
            for path_name, num_vals, null_cnt, smin, smax in meta_rows:
                cname = str(path_name or "")
                if cname not in all_cols:
                    continue
                nv = int(num_vals or 0)
                nc = int(null_cnt or 0) if null_cnt is not None else 0
                non_null = max(0, nv - nc) if null_cnt is not None else nv
                entry = col_stats.get(cname)
                if entry is None:
                    entry = [0, None, None, False]  # [non_null_sum, min_v, max_v, has_distinct_bounds]
                    col_stats[cname] = entry
                entry[0] += non_null
                if smin is not None and smax is not None:
                    smin_s = str(smin).strip()
                    smax_s = str(smax).strip()
                    try:
                        fmin = float(smin_s)
                        fmax = float(smax_s)
                        if math.isfinite(fmin) and math.isfinite(fmax):
                            entry[1] = fmin if entry[1] is None else min(float(entry[1]), fmin)
                            entry[2] = fmax if entry[2] is None else max(float(entry[2]), fmax)
                            if abs(float(entry[2]) - float(entry[1])) > 1e-12:
                                entry[3] = True
                            continue
                    except (TypeError, ValueError):
                        pass
                    if smin_s != smax_s:
                        entry[3] = True
                    elif entry[1] is not None and str(entry[1]) != smin_s:
                        entry[3] = True
                    else:
                        entry[1] = smin_s
                        entry[2] = smax_s
                elif non_null > 0:
                    # 无 min/max stats 时保守保留
                    entry[3] = True
        except Exception:
            used_parquet_meta = False

    surviving: list[str] = []
    for cname, dtype in all_cols.items():
        clow = cname.lower()
        if clow in exclude_cols_lower or clow in _SYSTEM_COORD_EXCLUDE_LOWER:
            pruned_non_physical += 1
            continue
        if catalog is not None and catalog.is_non_physical_field(cname, source_type):
            pruned_non_physical += 1
            continue
        if not _is_numeric_duckdb_type(dtype):
            pruned_non_numeric += 1
            continue
        if used_parquet_meta and cname in col_stats:
            st_info = col_stats[cname]
            # 全空列 或 零方差常数列直接 0ms 剪除
            if st_info[0] <= 0 or (st_info[1] is not None and st_info[2] is not None and not st_info[3]):
                pruned_empty_or_const += 1
                continue
        if _is_non_physical_column(cname, catalog=catalog):
            pruned_non_physical += 1
            continue
        surviving.append(cname)

    meta_ms = (time.perf_counter() - t_m0) * 1000.0
    stats = {
        "used_parquet_metadata": used_parquet_meta,
        "total_columns": total_cols,
        "pruned_empty_or_constant": pruned_empty_or_const,
        "pruned_non_physical": pruned_non_physical,
        "pruned_non_numeric": pruned_non_numeric,
        "surviving_active_columns": len(surviving),
        "metadata_prune_ms": round(meta_ms, 2),
    }
    return surviving, stats


def exec_scan_t0_switches_and_comutations(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    params: dict[str, Any],
    mounts: list[SessionDatasetMount] | None,
    scope: ScopeFilter | None,
    qfp: str,
    digest: str,
    t0: float,
) -> ToolArtifact:
    """变点 t0 参数开关剥离与 4,186 列元数据预裁剪伴随跳变全提取算子。"""
    anchor = _ensure_anchor_for_probe(rt, dataset_ids=dataset_ids, params=params, mounts=mounts, scope=scope)
    where_raw = str(params.get("where_sql") or "").strip()
    top_k = max(5, min(50, int(params.get("top_k", _DEFAULT_TOP_K))))
    max_scan_cols = max(20, min(320, int(params.get("max_scan_cols", _DEFAULT_MAX_SCAN_COLS))))

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    limitations: list[str] = []
    claims: dict[str, ClaimableMetric] = {}

    if _is_degenerate_anchor(anchor):
        diag_reason = (
            "当前锚点无有效单变点分界（changepoint_ts_ms 为空或 W_ref 与 W_anom 完全重合，"
            "属于周期性帧内/时隙内突变或全窗平稳无突变体制），已跳过 t0 开关翻转与伴随跳变审计，"
            "避免在 W_ref==W_anom 上产出 delta=0.0 与伪 INV-PHY-3 开关零翻转证伪结论。"
        )
        limitations.append(diag_reason)
        return rt.register_artifact(
            tool_name="stat_tool",
            op="scan_t0_switches_and_comutations",
            evidence_type=EvidenceType.METRIC_COUPLING,
            grain=DrillLevel.RESOURCE,
            coverage_status="complete",
            query_fingerprint=qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="stat_tool",
                op="scan_t0_switches_and_comutations",
                dataset_ids=dataset_ids,
                metrics=[anchor.trigger_metric or "t0_comutations"],
                evidence_type=EvidenceType.METRIC_COUPLING,
                drill_level=DrillLevel.RESOURCE,
                scope=scope,
            ),
            row_count=0,
            brief_highlights=diag_reason,
            summary_dict={
                "op": "scan_t0_switches_and_comutations",
                "skipped_degenerate_anchor": True,
                "reason": "NO_CHANGEPOINT_ANCHOR",
                "anchor": anchor.model_dump(),
                "queried_entity_whitelist": _build_probe_entity_whitelist(anchor),
                "static_switches_audit": [],
                "passive_flags_audit": [],
                "active_switch_flips_total": None,
                "changed_static_switches": [],
                "changed_static_configs": [],
                "changed_passive_flags": [],
                "metadata_pruning_stats": {},
                "top_comutations": [],
                "verified_comutations": [],
                "unmapped_raw_leads": [],
                "key_invariants": [],
                "front_end_diagnostic_comutations": [],
                "peer_ue_audit": {},
                "drilldown_candidates": [],
                "physics_audit": {
                    "INV-PHY-1_partial_resource_split": {
                        "triggered": False,
                        "degraded_resource_ids": [],
                        "intact_resource_ids": [],
                        "ni_degraded": False,
                        "refutes_external_environment": False,
                    },
                    "INV-PHY-3_static_switches_zero_flip": {
                        "triggered": False,
                        "active_switch_flips_total": None,
                        "changed_static_switches": [],
                        "changed_static_configs": [],
                        "changed_passive_flags": [],
                        "refutes_switch_change": False,
                    },
                    "INV-PHY-4_peer_ue_cooccurrence": {},
                    "front_end_diagnostic_comutations": [],
                    "both_refuted": False,
                    "recommended_verdict": None,
                },
            },
            claimable_metrics={},
            limitations=limitations,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # 收集底层 Parquet 路径供 0ms 元数据预裁剪使用
    l1_main_paths: list[str] = []
    l2_main_paths: list[str] = []
    for did in dataset_ids:
        for sf in rt.db.get_source_files(did):
            if sf.get("status") != "READY":
                continue
            mp = sf.get("main_parquet") or ""
            if not mp or not Path(mp).exists():
                continue
            if sf.get("source_type") == "l2_537":
                l2_main_paths.append(mp)
            else:
                l1_main_paths.append(mp)

    with _open_session_duckdb_compat(
        rt,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
    ) as (con, meta):
        audit_cnt = _check_audit_row_count(con, meta)
        cov_status: Literal["complete", "partial"] = "partial" if audit_cnt > 0 else "complete"

        req_view_scan = str(params.get("view") or "").strip().lower()
        if req_view_scan and _view_exists(con, req_view_scan):
            view = req_view_scan
        elif req_view_scan in ("l2", "l2_537", "v_l2_537_valid", "v_l2_537_tti") and _view_exists(con, "v_l2_537_valid"):
            view = "v_l2_537_valid"
        elif req_view_scan in ("l1", "l1_srs", "v_l1_srs_valid", "v_l1_srs_resource") and _view_exists(con, "v_l1_srs_valid"):
            view = "v_l1_srs_valid"
        else:
            view = "v_l1_srs_valid" if (meta.get("has_l1") and _view_exists(con, "v_l1_srs_valid")) else "v_l2_537_valid"
        if not _view_exists(con, view):
            raise ValueError(f"scan_t0_switches_and_comutations 无可用视图（available={meta.get('available_views')}）")
        st = "l2_537" if "l2" in view else "l1_srs"
        pq_paths = l2_main_paths if st == "l2_537" else l1_main_paths

        all_cols = _describe_view_cols(con, view)
        clean_where = _resolve_compatible_where_for_view(
            con,
            where_raw=where_raw,
            target_view=view,
            target_cols=all_cols,
            anchor=anchor,
        )
        w_ref, w_anom = _resolve_anchor_window_filters(con, view, all_cols, anchor, clean_where)
        ts_col = "ts_epoch_ms" if "ts_epoch_ms" in all_cols else ("radio_slot" if "radio_slot" in all_cols else "file_row_id")

        # ── Pass A: 控制面主动配置开关 vs 运行态被动标志严格分层审计 ───────
        static_switch_cols: list[str] = []
        passive_flag_cols: list[str] = []
        for cname in all_cols:
            if cname.lower() in _SYSTEM_COORD_EXCLUDE_LOWER or cname.lower() == "resourceid" or rt.catalog.is_non_physical_field(cname, st):
                continue
            crole = rt.catalog.get_metric_causal_role(cname, st)
            if crole == "STATIC_CONFIG_SWITCH":
                static_switch_cols.append(cname)
            elif crole == "RUNTIME_PASSIVE_FLAG":
                passive_flag_cols.append(cname)

        part_cols = [c for c in ("dataset_id", "role_arm", "cell_key") if c in all_cols]
        arm_col_idx = part_cols.index("role_arm") if "role_arm" in part_cols else (
            part_cols.index("dataset_id") if "dataset_id" in part_cols else -1
        )
        n_part = len(part_cols)

        def _norm_mode_str(val: Any) -> str:
            if isinstance(val, float) and val.is_integer():
                return str(int(val))
            return str(val).strip()

        def _parse_num_if_possible(raw_s: str | None) -> int | float | None:
            if raw_s is None:
                return None
            try:
                fv = float(raw_s)
                if not math.isfinite(fv):
                    return None
                return int(fv) if fv.is_integer() else round(fv, 4)
            except (TypeError, ValueError):
                return None

        def _audit_discrete_cols(cols_to_check: list[str], role_label: str) -> list[dict[str, Any]]:
            if not cols_to_check:
                return []
            tsq = sql_ident(ts_col)
            sel_parts = [sql_ident(c) for c in part_cols] + [sql_ident(c) for c in cols_to_check]
            sel = ", ".join(sel_parts)
            ref_rows = con.execute(
                f"SELECT {sel} FROM {view} WHERE ({clean_where}) AND ({w_ref}) ORDER BY {tsq} ASC"
            ).fetchall()
            anom_rows = con.execute(
                f"SELECT {sel} FROM {view} WHERE ({clean_where}) AND ({w_anom}) ORDER BY {tsq} ASC"
            ).fetchall()
            results: list[dict[str, Any]] = []
            for idx_c, col in enumerate(cols_to_check):
                col_pos = n_part + idx_c
                rv: list[str] = []
                av: list[str] = []
                part_ref: dict[tuple[str, ...], list[str]] = collections.defaultdict(list)
                part_anom: dict[tuple[str, ...], list[str]] = collections.defaultdict(list)
                arm_vals: dict[str, list[str]] = collections.defaultdict(list)

                for r in ref_rows:
                    raw_v = r[col_pos]
                    if raw_v is None:
                        continue
                    sv = _norm_mode_str(raw_v)
                    rv.append(sv)
                    pkey = tuple(str(r[pi] or "") for pi in range(n_part)) if n_part > 0 else ("__all__",)
                    part_ref[pkey].append(sv)
                    if arm_col_idx >= 0 and r[arm_col_idx] is not None and str(r[arm_col_idx]).strip():
                        arm_vals[str(r[arm_col_idx]).strip()].append(sv)
                for r in anom_rows:
                    raw_v = r[col_pos]
                    if raw_v is None:
                        continue
                    sv = _norm_mode_str(raw_v)
                    av.append(sv)
                    pkey = tuple(str(r[pi] or "") for pi in range(n_part)) if n_part > 0 else ("__all__",)
                    part_anom[pkey].append(sv)
                    if arm_col_idx >= 0 and r[arm_col_idx] is not None and str(r[arm_col_idx]).strip():
                        arm_vals[str(r[arm_col_idx]).strip()].append(sv)

                if not rv and not av:
                    continue
                ref_cnt = collections.Counter(rv)
                anom_cnt = collections.Counter(av)
                ref_mode = ref_cnt.most_common(1)[0][0] if ref_cnt else None
                anom_mode = anom_cnt.most_common(1)[0][0] if anom_cnt else None

                # 按 (dataset_id, role_arm, cell_key) 分区统计严格同臂同小区时间序列内部翻转次数，杜绝跨臂混排伪翻转
                all_pkeys = sorted(set(part_ref.keys()) | set(part_anom.keys()))
                flips = 0
                changed_within_part = False
                for pkey in all_pkeys:
                    p_rv = part_ref.get(pkey) or []
                    p_av = part_anom.get(pkey) or []
                    p_seq = p_rv + p_av
                    flips += sum(1 for i in range(1, len(p_seq)) if p_seq[i] != p_seq[i - 1])
                    if p_rv and p_av:
                        p_rc = collections.Counter(p_rv)
                        p_ac = collections.Counter(p_av)
                        p_rm = p_rc.most_common(1)[0][0]
                        p_am = p_ac.most_common(1)[0][0]
                        if p_rm != p_am:
                            changed_within_part = True
                        else:
                            all_pk = set(p_rc.keys()) | set(p_ac.keys())
                            tvd_p = 0.5 * sum(abs(p_ac[k] / len(p_av) - p_rc[k] / len(p_rv)) for k in all_pk)
                            if tvd_p >= 0.25:
                                changed_within_part = True

                arm_modes: dict[str, str] = {}
                for arm_k, vals_a in sorted(arm_vals.items()):
                    if vals_a:
                        arm_modes[arm_k] = collections.Counter(vals_a).most_common(1)[0][0]
                is_dual_arm_data = len(arm_modes) >= 2
                inter_arm_diff = bool(is_dual_arm_data and len(set(arm_modes.values())) >= 2)

                if is_dual_arm_data:
                    changed_at_t0 = changed_within_part
                else:
                    changed_at_t0 = changed_within_part or bool(
                        ref_mode is not None and anom_mode is not None and ref_mode != anom_mode
                    )
                    if not changed_at_t0 and rv and av:
                        all_k = set(ref_cnt.keys()) | set(anom_cnt.keys())
                        tvd = 0.5 * sum(abs(anom_cnt[k] / len(av) - ref_cnt[k] / len(rv)) for k in all_k)
                        if tvd >= 0.25:
                            changed_at_t0 = True

                card = rt.catalog.get_semantic_card(col, st)
                results.append(
                    {
                        "column": col,
                        "zh_name": card["zh_name"],
                        "causal_role": role_label,
                        "physical_role": card["physical_role"],
                        "unit": _clean_display_unit(card.get("unit")),
                        "ref_mode": ref_mode,
                        "anom_mode": anom_mode,
                        "arm_modes": arm_modes if is_dual_arm_data else {},
                        "inter_arm_diff": inter_arm_diff,
                        "ref_distinct": sorted(ref_cnt.keys())[:8],
                        "anom_distinct": sorted(anom_cnt.keys())[:8],
                        "flips_count": flips,
                        "changed_at_t0": changed_at_t0,
                        "n_ref": len(rv),
                        "n_anom": len(av),
                    }
                )
            results.sort(
                key=lambda x: (
                    1 if x["changed_at_t0"] else 0,
                    1 if x.get("inter_arm_diff") else 0,
                    x["flips_count"],
                ),
                reverse=True,
            )
            return results

        static_switches_audit = _audit_discrete_cols(static_switch_cols, "STATIC_CONFIG_SWITCH")
        passive_flags_audit = _audit_discrete_cols(passive_flag_cols, "RUNTIME_PASSIVE_FLAG")

        active_switch_flips_total = sum(
            max(1, int(x["flips_count"])) if x["changed_at_t0"] else 0 for x in static_switches_audit
        )
        changed_static_switches = [x["column"] for x in static_switches_audit if x["changed_at_t0"]]
        changed_passive_flags = [x["column"] for x in passive_flags_audit if x["changed_at_t0"]]

        # 正式收集静态配置参数变动（t0 前后变更或双臂 A/B 静态配置差异，如 bwpId: 1->2, freqUserRbNum: 16->128）
        changed_static_configs: list[dict[str, Any]] = []
        for x in static_switches_audit:
            if not (x.get("changed_at_t0") or x.get("inter_arm_diff")):
                continue
            col = str(x["column"])
            zh = str(x.get("zh_name") or col)
            unit_c = str(x.get("unit") or "")
            if x.get("changed_at_t0") and x.get("ref_mode") is not None and x.get("anom_mode") is not None:
                before_s = str(x["ref_mode"])
                after_s = str(x["anom_mode"])
                cfg_scope = "t0_transition"
            else:
                am = x.get("arm_modes") or {}
                if "A" in am and "B" in am:
                    before_s, after_s = str(am["A"]), str(am["B"])
                else:
                    am_items = sorted(am.items())
                    before_s = str(am_items[0][1]) if len(am_items) >= 1 else str(x.get("ref_mode") or "")
                    after_s = str(am_items[-1][1]) if len(am_items) >= 2 else str(x.get("anom_mode") or "")
                cfg_scope = "inter_arm"
            if not before_s or not after_s or before_s == after_s:
                continue
            changed_static_configs.append(
                {
                    "column": col,
                    "zh_name": zh,
                    "before": before_s,
                    "after": after_s,
                    "transition": f"{before_s}->{after_s}",
                    "unit": unit_c,
                    "flips_count": int(x.get("flips_count") or 0),
                    "scope": cfg_scope,
                }
            )
            num_b = _parse_num_if_possible(before_s)
            num_a = _parse_num_if_possible(after_s)
            if len(changed_static_configs) <= 8:
                before_tag = "正常窗/Arm A" if cfg_scope == "inter_arm" else "变点前"
                after_tag = "对比窗/Arm B" if cfg_scope == "inter_arm" else "变点后"
                if num_b is not None:
                    claims[f"switches.config.{col}.before"] = _make_claim(
                        path=f"switches.config.{col}.before",
                        value=num_b,
                        unit=unit_c,
                        label=f"静态配置 {zh}({col}) {before_tag}值",
                        digest=digest,
                        sample_size=int(x.get("n_ref") or 0) or None,
                        coverage_status=cov_status,
                    )
                if num_a is not None:
                    claims[f"switches.config.{col}.after"] = _make_claim(
                        path=f"switches.config.{col}.after",
                        value=num_a,
                        unit=unit_c,
                        label=f"静态配置 {zh}({col}) {after_tag}值",
                        digest=digest,
                        sample_size=int(x.get("n_anom") or 0) or None,
                        coverage_status=cov_status,
                    )
                if num_b is not None and num_a is not None and num_b != num_a:
                    diff_v = num_a - num_b
                    claims[f"switches.config.{col}.delta"] = _make_claim(
                        path=f"switches.config.{col}.delta",
                        value=int(diff_v) if (isinstance(num_a, int) and isinstance(num_b, int)) else round(float(diff_v), 4),
                        unit=unit_c,
                        label=f"静态配置 {zh}({col}) 配置变化量",
                        digest=digest,
                        sample_size=(int(x.get("n_ref") or 0) + int(x.get("n_anom") or 0)) or None,
                        coverage_status=cov_status,
                    )

        claims["switches.active_flips_total"] = _make_claim(
            path="switches.active_flips_total",
            value=active_switch_flips_total,
            unit="次",
            label="变点 t0 处主动配置开关翻转总次数",
            digest=digest,
            sample_size=None,
            coverage_status=cov_status,
        )

        # ── Pass B: 0ms Parquet 元数据预裁剪 + 窄 SQL 伴随跳变全提取 ─────────
        already_audited_lower = {c.lower() for c in static_switch_cols + passive_flag_cols}
        surviving_cols, pruning_stats = _prune_columns_via_parquet_metadata(
            con,
            pq_paths,
            all_cols,
            rt.catalog,
            exclude_cols_lower=already_audited_lower,
            source_type=st,
        )
        # 优先保留关键物理/诊断列，再补入其余活跃列（保证 4,186 列宽表下只投影百余活跃列）
        priority_cols: list[str] = []
        other_cols: list[str] = []
        for c in surviving_cols:
            crole = rt.catalog.get_metric_causal_role(c, st)
            if crole in ("BEAMFORMING_GAIN_SINR", "FRONT_END_DIAGNOSTIC") or rt.catalog.is_mapped_field(c, st):
                priority_cols.append(c)
            else:
                other_cols.append(c)
        scan_cols = (priority_cols + other_cols)[:max_scan_cols]
        pruning_stats["scanned_active_columns"] = len(scan_cols)

        comutations: list[dict[str, Any]] = []
        invariants: list[dict[str, Any]] = []
        front_end_comutations: list[dict[str, Any]] = []
        total_rows = 0

        chunk_size = 64
        for ci in range(0, len(scan_cols), chunk_size):
            chunk = scan_cols[ci : ci + chunk_size]
            sel_exprs = ", ".join(f"TRY_CAST({sql_ident(c)} AS DOUBLE)" for c in chunk)
            ref_rows = con.execute(
                f"SELECT {sel_exprs} FROM {view} WHERE ({clean_where}) AND ({w_ref})"
            ).fetchall()
            anom_rows = con.execute(
                f"SELECT {sel_exprs} FROM {view} WHERE ({clean_where}) AND ({w_anom})"
            ).fetchall()
            total_rows = max(total_rows, len(ref_rows) + len(anom_rows))

            for j, col in enumerate(chunk):
                is_dbm_c = _detect_is_dbm(rt, col, view, None)
                sent_c = _get_sentinels_set(rt, col, view)
                rv_raw = [r[j] for r in ref_rows]
                av_raw = [r[j] for r in anom_rows]
                rv, _ = _filter_samples(rv_raw, sentinels=sent_c, is_dbm=is_dbm_c)
                av, _ = _filter_samples(av_raw, sentinels=sent_c, is_dbm=is_dbm_c)
                if len(rv) < 3 or len(av) < 3:
                    continue
                # 防未命名单调计数器进入伴随列表
                combined = rv + av
                if not rt.catalog.is_mapped_field(col, st) and _is_monotonic_clock_or_counter(combined):
                    continue

                vb, _ = _summarize_group(rv, is_dbm=is_dbm_c)
                va, _ = _summarize_group(av, is_dbm=is_dbm_c)
                cd = _fast_cliffs_delta(rv, av)
                rz = _robust_z_shift(rv, av)
                ev = rt.catalog.evaluate_metric_shift(col, vb, va, cliffs_delta=cd, source_type=st, mode="changepoint")
                card = rt.catalog.get_semantic_card(col, st)
                unit_c = _clean_display_unit(card["unit"]) or _clean_display_unit(ev["unit"]) or ("dBm" if is_dbm_c else "")
                diff_unit_c = "dB" if unit_c.lower() == "dbm" else unit_c

                entry = {
                    "column": col,
                    "zh_name": card["zh_name"],
                    "physical_role": card["physical_role"],
                    "causal_role": card["causal_role"],
                    "data_level": card["data_level"],
                    "status": card["status"],
                    "code_ref": card["code_ref"],
                    "notes": card["notes"],
                    "unit": unit_c,
                    "diff_unit": diff_unit_c,
                    "n_ref": len(rv),
                    "n_anom": len(av),
                    "val_before": round(vb, 4),
                    "val_after": round(va, 4),
                    "delta": round(va - vb, 4),
                    "cliffs_delta": round(cd, 4),
                    "robust_z": round(rz, 3),
                    "better_direction": ev["better_direction"],
                    "deadband": ev["deadband"],
                    "verdict": ev["verdict"],
                }

                if ev["verdict"] == "NEGLIGIBLE_DRIFT":
                    invariants.append(entry)
                else:
                    comutations.append(entry)
                    if card["causal_role"] == "FRONT_END_DIAGNOSTIC":
                        front_end_comutations.append(entry)

        # 按效应量与稳健 Z 降序排列伴随跳变（DEGRADED / NEUTRAL_STATE_SHIFT / IMPROVED 全如实标明极性）
        comutations.sort(
            key=lambda x: (
                1 if x["verdict"] == "DEGRADED" else (0.8 if x["verdict"] == "NEUTRAL_STATE_SHIFT" else 0.7),
                abs(float(x["cliffs_delta"])),
                min(50.0, float(x["robust_z"])),
            ),
            reverse=True,
        )
        top_comutations = comutations[:top_k]

        # OPT-12 & Gate E: 置信度双层隔离输出（严格互斥的 verified_comutations vs unmapped_raw_leads）
        verified_comutations: list[dict[str, Any]] = []
        unmapped_raw_leads: list[dict[str, Any]] = []
        for item in comutations:
            st_u = str(item.get("status") or "").strip().upper()
            eff_sz = round(abs(float(item.get("cliffs_delta") or 0.0)), 4)
            if st_u in {"VERIFIED", "CODE_VERIFIED"}:
                if len(verified_comutations) < top_k:
                    v_item = dict(item)
                    v_item["effect_size"] = eff_sz
                    verified_comutations.append(v_item)
            else:
                if len(unmapped_raw_leads) < top_k:
                    unmapped_raw_leads.append(
                        {
                            "column": item["column"],
                            "val_before": item["val_before"],
                            "val_after": item["val_after"],
                            "before_to_after": f"{item['val_before']} -> {item['val_after']}",
                            "delta": item["delta"],
                            "effect_size": eff_sz,
                            "notice": _UNMAPPED_COMUTATION_NOTICE,
                        }
                    )

        # 关键恒定不变量保留前 12 项（优先核心物理列）
        invariants.sort(key=lambda x: (1 if x["status"] in ("VERIFIED", "CODE_VERIFIED") else 0, x["n_ref"] + x["n_anom"]), reverse=True)
        key_invariants = invariants[:12]

        # ── Pass C: 同小区多 crnti 用户共现率审计 (INV-PHY-4) + 分资源共传播审计 (INV-PHY-1) ──
        peer_ue_audit: dict[str, Any] = {
            "total_ue_count": 0,
            "degraded_ue_count": 0,
            "peer_ue_count": 0,
            "peer_ue_degraded_count": 0,
            "peer_ue_cooccurrence_rate": None,
            "isolated_single_ue": None,
            "cell_wide_common_cause": False,
        }
        scanned_peer_crntis: list[int] = []
        probe_metric_for_peer = anchor.trigger_metric or _resolve_col_name("usrRsrp", all_cols) or _resolve_col_name("cheReliaRho[0]", all_cols)
        if "crnti" in all_cols and probe_metric_for_peer and probe_metric_for_peer in all_cols:
            target_crntis_set = set(anchor.crntis or [])
            pq_m = sql_ident(probe_metric_for_peer)
            is_dbm_p = _detect_is_dbm(rt, probe_metric_for_peer, view, None)
            cell_filter = ""
            if anchor.cell_keys and "cell_key" in all_cols:
                in_cells = ", ".join("'" + str(c).replace("'", "''") + "'" for c in anchor.cell_keys)
                cell_filter = f" AND CAST(cell_key AS VARCHAR) IN ({in_cells})"
            ref_peers = con.execute(
                f"SELECT TRY_CAST(crnti AS BIGINT), TRY_CAST({pq_m} AS DOUBLE) FROM {view} WHERE ({w_ref}) {cell_filter} AND crnti IS NOT NULL AND {pq_m} IS NOT NULL"
            ).fetchall()
            anom_peers = con.execute(
                f"SELECT TRY_CAST(crnti AS BIGINT), TRY_CAST({pq_m} AS DOUBLE) FROM {view} WHERE ({w_anom}) {cell_filter} AND crnti IS NOT NULL AND {pq_m} IS NOT NULL"
            ).fetchall()
            u_ref: dict[int, list[float]] = collections.defaultdict(list)
            u_anom: dict[int, list[float]] = collections.defaultdict(list)
            for u, val in ref_peers:
                if u is not None and val is not None and math.isfinite(float(val)):
                    u_ref[int(u)].append(float(val))
            for u, val in anom_peers:
                if u is not None and val is not None and math.isfinite(float(val)):
                    u_anom[int(u)].append(float(val))
            scanned_peer_crntis = sorted(set(u_ref.keys()) | set(u_anom.keys()))[:32]
            all_common_ues = sorted(set(u_ref.keys()) & set(u_anom.keys()))
            if len(all_common_ues) >= 2:
                ue_degraded: dict[int, bool] = {}
                for u_id in all_common_ues:
                    if len(u_ref[u_id]) < 2 or len(u_anom[u_id]) < 2:
                        continue
                    vb_p, _ = _summarize_group(u_ref[u_id], is_dbm=is_dbm_p)
                    va_p, _ = _summarize_group(u_anom[u_id], is_dbm=is_dbm_p)
                    ev_p = rt.catalog.evaluate_metric_shift(probe_metric_for_peer, vb_p, va_p, source_type=st, mode="changepoint")
                    ue_degraded[u_id] = bool(ev_p["verdict"] == "DEGRADED")
                if ue_degraded:
                    tot_ues = len(ue_degraded)
                    deg_tot = sum(1 for v in ue_degraded.values() if v)
                    # 若 anchor 锁定了单用户子集，则 peer 为其余用户；若 anchor 覆盖全小区，则全小区多用户共现率即 peer 共现率
                    strict_peers = [u for u in ue_degraded if u not in target_crntis_set]
                    eval_cohort = strict_peers if strict_peers else list(ue_degraded.keys())
                    peer_deg = sum(1 for u in eval_cohort if ue_degraded[u])
                    rate = peer_deg / float(len(eval_cohort))
                    peer_ue_audit = {
                        "total_ue_count": tot_ues,
                        "degraded_ue_count": deg_tot,
                        "degraded_crntis": sorted(u for u, is_deg in ue_degraded.items() if is_deg),
                        "peer_ue_count": len(eval_cohort),
                        "peer_ue_degraded_count": peer_deg,
                        "peer_ue_cooccurrence_rate": round(rate, 4),
                        "isolated_single_ue": bool(deg_tot == 1 and tot_ues >= 2),
                        "cell_wide_common_cause": bool(deg_tot >= 2 and rate >= 0.5),
                    }

        # 检查 INV-PHY-1（部分 resourceId 掉底而同刻同频其余 resourceId 完好且 NI 平稳；OPT-17 强制先验 VALIDITY_STATE / DTX）
        partial_res_degraded: list[int] = []
        partial_res_intact: list[int] = []
        dtx_driven_resource_ids: list[int] = []
        dtx_anom_pct_by_resource: dict[str, float] = {}
        ni_degraded = False
        validity_cols = [
            c for c in (rt.catalog.get_validity_state_fields(st) if hasattr(rt.catalog, "get_validity_state_fields") else ["resourceDtxStatus"])
            if c in all_cols
        ]
        dtx_col_name = "resourceDtxStatus" if "resourceDtxStatus" in all_cols else (validity_cols[0] if validity_cols else None)
        if "resourceId" in all_cols and "usrRsrp" in all_cols:
            rq = sql_ident("resourceId")
            pq = sql_ident("usrRsrp")
            dq_sel = f"TRY_CAST({sql_ident(dtx_col_name)} AS DOUBLE)" if dtx_col_name else "NULL"
            r_ref_rows = con.execute(
                f"SELECT CAST({rq} AS INTEGER), TRY_CAST({pq} AS DOUBLE), {dq_sel} FROM {view} WHERE ({clean_where}) AND ({w_ref}) AND {rq} IS NOT NULL AND {pq} IS NOT NULL"
            ).fetchall()
            r_anom_rows = con.execute(
                f"SELECT CAST({rq} AS INTEGER), TRY_CAST({pq} AS DOUBLE), {dq_sel} FROM {view} WHERE ({clean_where}) AND ({w_anom}) AND {rq} IS NOT NULL AND {pq} IS NOT NULL"
            ).fetchall()
            rr_map: dict[int, list[float]] = collections.defaultdict(list)
            ra_map: dict[int, list[float]] = collections.defaultdict(list)
            ra_non_dtx: dict[int, list[float]] = collections.defaultdict(list)
            ra_dtx_flags: dict[int, list[int]] = collections.defaultdict(list)
            for rid, val, dtx_v in r_ref_rows:
                if rid is not None and val is not None and LINEAR_POWER_MIN_DBM <= float(val) <= LINEAR_POWER_MAX_DBM:
                    if dtx_v is None or float(dtx_v) <= 0.0:
                        rr_map[int(rid)].append(float(val))
            for rid, val, dtx_v in r_anom_rows:
                if rid is not None and val is not None and LINEAR_POWER_MIN_DBM <= float(val) <= LINEAR_POWER_MAX_DBM:
                    irid = int(rid)
                    ra_map[irid].append(float(val))
                    is_dtx = 1 if (dtx_v is not None and float(dtx_v) > 0.0) else 0
                    if dtx_v is not None:
                        ra_dtx_flags[irid].append(is_dtx)
                    if is_dtx == 0:
                        ra_non_dtx[irid].append(float(val))
            for rid in sorted(set(rr_map.keys()) & set(ra_map.keys())):
                vb_r = rf_linear_power_mean(rr_map[rid])
                va_r = rf_linear_power_mean(ra_map[rid])
                dtx_fl = ra_dtx_flags.get(rid) or []
                dtx_pct = round((sum(dtx_fl) / len(dtx_fl)) * 100.0, 2) if dtx_fl else 0.0
                if dtx_fl:
                    dtx_anom_pct_by_resource[str(rid)] = dtx_pct
                if vb_r is not None and va_r is not None:
                    ev_r = rt.catalog.evaluate_metric_shift("usrRsrp", vb_r, va_r, source_type=st, mode="changepoint")
                    if ev_r["verdict"] == "DEGRADED":
                        partial_res_degraded.append(rid)
                        va_nd = rf_linear_power_mean(ra_non_dtx[rid]) if ra_non_dtx.get(rid) else None
                        if dtx_pct >= 20.0 and (va_nd is None or (va_nd - va_r) >= 3.0):
                            dtx_driven_resource_ids.append(rid)
                    else:
                        partial_res_intact.append(rid)

        for item in comutations:
            if item["column"].lower() == "srsuenidb" and item["verdict"] == "DEGRADED":
                ni_degraded = True
                break

        refutes_switch = bool(active_switch_flips_total == 0)
        refutes_external_env = bool(partial_res_degraded and partial_res_intact and not ni_degraded)
        both_refuted = bool(refutes_switch and refutes_external_env)

        physics_audit = {
            "INV-PHY-1_partial_resource_split": {
                "triggered": refutes_external_env,
                "degraded_resource_ids": partial_res_degraded,
                "intact_resource_ids": partial_res_intact,
                "dtx_driven_resource_ids": dtx_driven_resource_ids,
                "dtx_anom_pct_by_resource": dtx_anom_pct_by_resource,
                "validity_state_checked": bool(dtx_col_name),
                "ni_degraded": ni_degraded,
                "refutes_external_environment": refutes_external_env,
            },
            "INV-PHY-3_static_switches_zero_flip": {
                "triggered": refutes_switch,
                "active_switch_flips_total": active_switch_flips_total,
                "changed_static_switches": changed_static_switches,
                "changed_static_configs": changed_static_configs,
                "changed_passive_flags": changed_passive_flags,
                "refutes_switch_change": refutes_switch,
            },
            "INV-PHY-4_peer_ue_cooccurrence": peer_ue_audit,
            "front_end_diagnostic_comutations": [x["column"] for x in front_end_comutations[:8]],
            "both_refuted": both_refuted,
            "recommended_verdict": "BOTH_REFUTED" if both_refuted else None,
        }

        # 注册 Top 伴随跳变（含前后实测值与差值）及多用户共现率进真值账本，减少 Verifier 3.0 返工
        for item in top_comutations[:10]:
            col = item["column"]
            is_verified_col = str(item.get("status") or "").upper() in {"VERIFIED", "CODE_VERIFIED"}
            zh = item["zh_name"] if is_verified_col else f"{col}（未入典原始异动线索）"
            n_tot_c = item["n_ref"] + item["n_anom"]
            claims[f"comut.{col}.delta"] = _make_claim(
                path=f"comut.{col}.delta",
                value=item["delta"],
                unit=item["diff_unit"] if is_verified_col else "",
                label=f"{zh} 变点前后差值 ({item['verdict']})" if is_verified_col else f"{zh} 变点前后差值",
                digest=digest,
                sample_size=n_tot_c,
                coverage_status=cov_status,
            )
            if len(claims) < 42:
                claims[f"comut.{col}.val_before"] = _make_claim(
                    path=f"comut.{col}.val_before",
                    value=item["val_before"],
                    unit=item["unit"] if is_verified_col else "",
                    label=f"{zh} 正常窗实测值",
                    digest=digest,
                    sample_size=item["n_ref"],
                    coverage_status=cov_status,
                )
                claims[f"comut.{col}.val_after"] = _make_claim(
                    path=f"comut.{col}.val_after",
                    value=item["val_after"],
                    unit=item["unit"] if is_verified_col else "",
                    label=f"{zh} 异常窗实测值",
                    digest=digest,
                    sample_size=item["n_anom"],
                    coverage_status=cov_status,
                )
        # V-68: 注册 Top-6 关键恒定不变量前后实测值与差值进真值账本（供证伪/稳态对照引用）
        for inv in key_invariants[:6]:
            col = inv["column"]
            zh = inv["zh_name"]
            n_tot_i = inv["n_ref"] + inv["n_anom"]
            claims[f"invariant.{col}.val_before"] = _make_claim(
                path=f"invariant.{col}.val_before",
                value=inv["val_before"],
                unit=inv["unit"],
                label=f"{zh} 正常窗实测值 (恒定不变量)",
                digest=digest,
                sample_size=inv["n_ref"],
                coverage_status=cov_status,
            )
            claims[f"invariant.{col}.val_after"] = _make_claim(
                path=f"invariant.{col}.val_after",
                value=inv["val_after"],
                unit=inv["unit"],
                label=f"{zh} 异常窗实测值 (恒定不变量)",
                digest=digest,
                sample_size=inv["n_anom"],
                coverage_status=cov_status,
            )
            claims[f"invariant.{col}.delta"] = _make_claim(
                path=f"invariant.{col}.delta",
                value=inv["delta"],
                unit=inv["diff_unit"],
                label=f"{zh} 变点前后差值 (恒定不变量)",
                digest=digest,
                sample_size=n_tot_i,
                coverage_status=cov_status,
            )
        if peer_ue_audit.get("total_ue_count", 0) >= 2:
            claims["peer_ue.total_ue_count"] = _make_claim(
                path="peer_ue.total_ue_count",
                value=int(peer_ue_audit["total_ue_count"]),
                unit="户",
                label="同小区参与对比用户总数",
                digest=digest,
                sample_size=None,
                coverage_status=cov_status,
            )
            claims["peer_ue.degraded_ue_count"] = _make_claim(
                path="peer_ue.degraded_ue_count",
                value=int(peer_ue_audit["degraded_ue_count"]),
                unit="户",
                label="同小区同刻劣化用户数",
                digest=digest,
                sample_size=None,
                coverage_status=cov_status,
            )
            if peer_ue_audit.get("peer_ue_cooccurrence_rate") is not None:
                claims["peer_ue.cooccurrence_rate"] = _make_claim(
                    path="peer_ue.cooccurrence_rate",
                    value=float(peer_ue_audit["peer_ue_cooccurrence_rate"]),
                    unit="ratio",
                    label="同小区伴随用户共现率",
                    digest=digest,
                    sample_size=None,
                    coverage_status=cov_status,
                )

    # OPT-07: 生成结构化 drilldown_candidates（高跳变已核实伴随列 / 未映射原始线索 / 孤立劣化用户 / 局部掉底资源）
    drilldown_candidates: list[dict[str, Any]] = []
    deg_crntis = list(peer_ue_audit.get("degraded_crntis") or [])
    if deg_crntis and int(peer_ue_audit.get("total_ue_count") or 0) > len(deg_crntis):
        peer_m = probe_metric_for_peer or "usrRsrp"
        peer_m_ref = sql_col_ref(peer_m)
        for uid in deg_crntis[:2]:
            drilldown_candidates.append(
                build_drilldown_candidate(
                    kind="per_crnti_outlier",
                    view=view,
                    dimension="crnti",
                    metric=probe_metric_for_peer or (anchor.trigger_metric or "metric"),
                    suggested_where=f"crnti = {int(uid)}",
                    crnti=int(uid),
                    reason=(
                        f"CRNTI={uid} 在 t0 局部劣化（同小区 {peer_ue_audit['degraded_ue_count']}/{peer_ue_audit['total_ue_count']} 户劣化），"
                        "建议用 run_sql 按 crnti 对比目标用户与完好用户差异"
                    ),
                    suggested_sql_hint=f"SELECT crnti, COUNT(*), AVG({peer_m_ref}) FROM {view} GROUP BY crnti",
                )
            )
    for vc in verified_comutations[:2]:
        if float(vc.get("effect_size") or 0.0) >= 0.30 or vc.get("verdict") == "DEGRADED":
            vcol = str(vc["column"])
            v_disp = fmt_col_zh(vcol, vc.get("zh_name"))
            v_ref = sql_col_ref(vcol)
            drilldown_candidates.append(
                build_drilldown_candidate(
                    kind="verified_comutation",
                    view=view,
                    dimension=vcol,
                    metric=vcol,
                    column=vcol,
                    status=str(vc.get("status") or "VERIFIED"),
                    suggested_where=f"{v_ref} IS NOT NULL",
                    reason=(
                        f"已核实物理列 {v_disp} 在 t0 高跳变 "
                        f"({vc['val_before']}→{vc['val_after']}{vc.get('unit') or ''}, δ={vc['cliffs_delta']:+.2f}, {vc['verdict']})，"
                        f"建议用 run_sql 按子实体/时间窗验证 {vcol} 与主指标的因果耦合"
                    ),
                    suggested_sql_hint=f"SELECT crnti, AVG({v_ref}) FROM {view} WHERE {v_ref} IS NOT NULL GROUP BY 1",
                )
            )
    for ul in unmapped_raw_leads[:2]:
        ucol = str(ul["column"])
        u_ref = sql_col_ref(ucol)
        drilldown_candidates.append(
            build_drilldown_candidate(
                kind="unmapped_raw_lead",
                view=view,
                dimension=ucol,
                metric=ucol,
                column=ucol,
                status="UNMAPPED_FIELD",
                suggested_where=f"{u_ref} IS NOT NULL",
                reason=(
                    f"未入典原始列 {ucol} 在 t0 同步跳变 ({ul['before_to_after']}, |δ|={ul['effect_size']:.2f})，"
                    "字典暂无定义（勿臆测含义），建议用 run_sql 核对其与各子实体/时间窗的共现分布"
                ),
                suggested_sql_hint=f"SELECT {u_ref}, COUNT(*) FROM {view} WHERE {u_ref} IS NOT NULL GROUP BY 1",
            )
        )

    hl_parts: list[str] = []
    if both_refuted:
        hl_parts.append(
            "[MANDATORY BOTH_REFUTED] 物理一致性已同时证伪两项候选假设（开关零翻转且同频局部资源完好+底噪平稳）；"
            "调用 propose_conclusion 时务必在 premise_verdicts 中填写 verdict='BOTH_REFUTED' 并引用本产物 switches.active_flips_total 对应 claim_id，即可立即收口！"
        )
    cfg_preview = ", ".join(f"{c['column']}: {c['transition']}" for c in changed_static_configs[:5])
    hl_parts.extend(
        [
            f"t0={anchor.changepoint_wall_hms or 'N/A'} 开关与全表伴随审计：",
            f"主动配置开关翻转={active_switch_flips_total}次"
            + (f"（变动={changed_static_switches}）" if changed_static_switches else "（零翻转）")
            + (f"，静态配置差异=[{cfg_preview}]" if cfg_preview else ""),
            f"元数据预裁剪 {pruning_stats['total_columns']}→{pruning_stats['scanned_active_columns']} 活跃列（剪除全空/常数 {pruning_stats['pruned_empty_or_constant']} 列，耗时 {pruning_stats['metadata_prune_ms']}ms）",
            f"检出真实伴随跳变 {len(top_comutations)} 项（已核实物理列 verified_comutations={len(verified_comutations)} 项 / 未入典原始线索 unmapped_raw_leads={len(unmapped_raw_leads)} 项）",
        ]
    )
    if unmapped_raw_leads:
        unmapped_preview = ", ".join(
            f"{x['column']}({x['before_to_after']})" for x in unmapped_raw_leads[:5]
        )
        hl_parts.append(
            f"【未映射列隔离边界】unmapped_raw_leads=[{unmapped_preview}]：{_UNMAPPED_COMUTATION_NOTICE}"
        )
        limitations.append(
            f"检出 {len(unmapped_raw_leads)} 个未入典伴随跳变列（unmapped_raw_leads: "
            f"{', '.join(x['column'] for x in unmapped_raw_leads[:8])}），{_UNMAPPED_COMUTATION_NOTICE}；"
            "物理机理归因请严格限定在 verified_comutations 范围内。"
        )
    dd_hl = format_drilldown_highlights(drilldown_candidates, max_items=3)
    if dd_hl:
        hl_parts.append(dd_hl)

    summary_out: dict[str, Any] = {
        "op": "scan_t0_switches_and_comutations",
        "view": view,
        "anchor": anchor.model_dump(),
        "queried_entity_whitelist": _build_probe_entity_whitelist(
            anchor,
            resource_ids=[*partial_res_degraded, *partial_res_intact],
            extra_crntis=scanned_peer_crntis,
        ),
        "static_switches_audit": static_switches_audit,
        "passive_flags_audit": passive_flags_audit,
        "active_switch_flips_total": active_switch_flips_total,
        "changed_static_switches": changed_static_switches,
        "changed_static_configs": changed_static_configs,
        "changed_passive_flags": changed_passive_flags,
        "metadata_pruning_stats": pruning_stats,
        "top_comutations": top_comutations,
        "verified_comutations": verified_comutations,
        "unmapped_raw_leads": unmapped_raw_leads,
        "key_invariants": key_invariants,
        "front_end_diagnostic_comutations": front_end_comutations[:8],
        "peer_ue_audit": peer_ue_audit,
        "physics_audit": physics_audit,
        "drilldown_candidates": drilldown_candidates,
    }
    if drilldown_candidates:
        summary_out["next_mining_leads"] = build_drilldown_next_mining_leads(drilldown_candidates, max_items=3)

    return rt.register_artifact(
        tool_name="stat_tool",
        op="scan_t0_switches_and_comutations",
        evidence_type=EvidenceType.METRIC_COUPLING,
        grain=DrillLevel.RESOURCE,
        coverage_status=cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="stat_tool",
            op="scan_t0_switches_and_comutations",
            dataset_ids=dataset_ids,
            metrics=[anchor.trigger_metric or "t0_comutations"],
            evidence_type=EvidenceType.METRIC_COUPLING,
            drill_level=DrillLevel.RESOURCE,
            scope=scope,
        ),
        row_count=total_rows,
        brief_highlights="；".join(hl_parts),
        summary_dict=summary_out,
        claimable_metrics=claims,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )



__all__ = [
    "_SYSTEM_COORD_EXCLUDE_LOWER",
    "_UNMAPPED_COMUTATION_NOTICE",
    "_prune_columns_via_parquet_metadata",
    "exec_scan_t0_switches_and_comutations",
]
