"""时序波形 6 维特征提取、去配置边界变点扫描与双指标耦合（时滞 + Spearman 秩相关）。

DuckDB 波形提取、字段物理分类与数组变更扫描等底层原语已拆分至 `waveform_extract.py`，
并在本模块中显式重导出，以保持 100% 向后兼容。
"""

from __future__ import annotations

import math
import statistics
from typing import Any

import duckdb

from .header_norm import sql_ident
from .waveform_extract import (  # noqa: F401
    _DISCRETE_EXPLICIT_COLS,
    _DISCRETE_NAME_RE,
    _FLAT_ARRAY_COL_RE,
    _NON_METRIC_COORD_COLS,
    _NON_PHYSICAL_CNT_RE,
    _NON_PHYSICAL_ID_RE,
    _NON_PHYSICAL_TIME_RE,
    _NON_PHYSICAL_TLV_LEN_RE,
    _NUMERIC_TYPE_TOKENS,
    _PHYSICAL_ALLOWLIST,
    _PRIORITY_ARRAY_FAMILIES,
    _PRIORITY_PHYSICAL_METRICS,
    _aggregate_frame_medians,
    _autodetect_peer_cell,
    _autodetect_target_cell,
    _build_array_change_item,
    _catalog_is_mapped_field,
    _catalog_is_non_physical_field,
    _check_cancel,
    _clean_discrete_val,
    _compute_did_comparison,
    _detect_discrete_flips,
    _fmt_wall_time,
    _is_monotonic_clock_or_counter,
    _is_non_physical_column,
    _is_numeric_duckdb_type,
    _metric_changepoint_floors,
    _parse_wall_utc_ms,
    _pearson,
    _prescreen_numeric_columns,
    _rank_values,
    _row_wall_time,
    _scan_array_metric_changes,
    _sql_str,
    extract_6d_waveform_profile,
    extract_causal_coupling_series,
    spearman_corr,
)


def scan_changepoints(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    dataset_id: str | None = None,
    available_cols: set[str] | None = None,
    scs_khz: int = 30,
    max_points: int = 12,
    actual_time_range: list[str] | None = None,
) -> dict[str, Any]:
    """在同 (cell_key, domain_id) 内按 slot 中位数去重后精确定位突变时刻（真实墙钟时间 + SFN + radio_slot）、
    区分平台阶跃 vs 孤立尖峰、追踪后续 150ms 快速震荡形态，并在全量未截断集合上执行跨小区同帧对照与分歧扫描。"""
    q = sql_ident(metric)
    cols = available_cols or set()
    bwp_expr = "bwpId" if "bwpId" in cols else "NULL"
    rb_expr = "freqUserRbNum" if "freqUserRbNum" in cols else "NULL"
    frm_expr = "frmNum" if "frmNum" in cols else "NULL"
    subf_expr = "subFrmNum" if "subFrmNum" in cols else "NULL"
    sid_expr = "slotId" if "slotId" in cols else "NULL"
    date_expr = "CAST(uwDate AS VARCHAR)" if "uwDate" in cols else "NULL"
    time_expr = "CAST(uwTime AS VARCHAR)" if "uwTime" in cols else "NULL"
    where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"

    rows = con.execute(
        f"""
        SELECT cell_key, domain_id, radio_slot, {q}, {bwp_expr}, {rb_expr},
               {frm_expr}, {subf_expr}, {sid_expr}, {date_expr}, {time_expr}
        FROM v_l1_srs_valid
        WHERE ({where}) AND radio_slot IS NOT NULL AND {q} IS NOT NULL
        ORDER BY radio_slot, file_row_id
        """
    ).fetchall()

    sps = max(1, scs_khz // 15)
    spf = 10 * sps
    slot_ms = 1.0 / sps

    min_slot: int | None = None
    first_wall_ref: tuple[int, int] | None = None
    sec_first_slot: dict[tuple[str, str, str], int] = {}
    observed_times: list[str] = []

    # 按 (cell_key, domain_id, radio_slot) 聚合，消除同 slot 多 resourceId/symIdx 引起的伪抖动
    slot_buckets: dict[tuple[str, str, int], dict[str, Any]] = {}
    for r in rows:
        try:
            fv = float(r[3])
            if not math.isfinite(fv):
                continue
        except (TypeError, ValueError):
            continue
        ck, dom = str(r[0]), str(r[1])
        rs = int(r[2])
        wd = str(r[9]).strip() if r[9] is not None else ""
        wt = str(r[10]).strip() if r[10] is not None else ""
        wt_sec = wt.split(".")[0].zfill(8) if wt else ""
        if wt_sec:
            observed_times.append(wt_sec)
            sk = (dom, wd, wt)
            if sk not in sec_first_slot or rs < sec_first_slot[sk]:
                sec_first_slot[sk] = rs
        min_slot = rs if min_slot is None else min(min_slot, rs)
        if first_wall_ref is None and wt:
            w_ms = _parse_wall_utc_ms(wd, wt)
            if w_ms is not None:
                first_wall_ref = (rs, w_ms)

        bkey = (ck, dom, rs)
        b = slot_buckets.get(bkey)
        if b is None:
            sfn = int(float(r[6])) if r[6] is not None else (rs // spf)
            b = {
                "cell_key": ck,
                "domain_id": dom,
                "radio_slot": rs,
                "vals": [fv],
                "bwp": r[4],
                "rb": r[5],
                "sfn": sfn,
                "subframe": int(float(r[7])) if r[7] is not None else None,
                "slot_id": int(float(r[8])) if r[8] is not None else None,
                "uw_date": wd,
                "uw_time": wt,
                "uw_sec": wt_sec,
            }
            slot_buckets[bkey] = b
        else:
            b["vals"].append(fv)

    anchor_slot = (min_slot // spf) * spf if min_slot is not None else None
    anchor_ms = (
        int(round(first_wall_ref[1] - (first_wall_ref[0] - anchor_slot) * slot_ms))
        if (first_wall_ref is not None and anchor_slot is not None)
        else None
    )

    by_dom: dict[tuple[str, str], list[dict[str, Any]]] = {}
    by_cell: dict[str, list[dict[str, Any]]] = {}
    for b in slot_buckets.values():
        vs = sorted(b["vals"])
        b["val"] = vs[len(vs) // 2]
        by_dom.setdefault((b["cell_key"], b["domain_id"]), []).append(b)
        by_cell.setdefault(b["cell_key"], []).append(b)

    all_events: list[dict[str, Any]] = []
    config_boundaries: list[dict[str, Any]] = []
    cell_cp_counts: dict[str, int] = {ck: 0 for ck in by_cell}

    for (ck, dom), pts in by_dom.items():
        pts.sort(key=lambda x: x["radio_slot"])
        n = len(pts)
        for i in range(1, n):
            if pts[i]["bwp"] != pts[i - 1]["bwp"]:
                config_boundaries.append(
                    {"cell_key": ck, "radio_slot": pts[i]["radio_slot"], "kind": "bwp_switch", "from": pts[i - 1]["bwp"], "to": pts[i]["bwp"]}
                )
            if pts[i]["rb"] != pts[i - 1]["rb"]:
                config_boundaries.append(
                    {"cell_key": ck, "radio_slot": pts[i]["radio_slot"], "kind": "rb_num_change", "from": pts[i - 1]["rb"], "to": pts[i]["rb"]}
                )

        if n < 3:
            continue

        vals = [p["val"] for p in pts]
        mean_all = sum(vals) / n
        global_std = math.sqrt(sum((v - mean_all) ** 2 for v in vals) / n)
        min_abs_step, min_global_std = _metric_changepoint_floors(metric, vals)
        if global_std < max(1e-6, min_global_std):
            continue

        abs_diffs = sorted(abs(vals[i] - vals[i - 1]) for i in range(1, n))
        mad_diff = abs_diffs[len(abs_diffs) // 2] if abs_diffs else 0.0
        q75_diff = abs_diffs[min(len(abs_diffs) - 1, int(0.75 * len(abs_diffs)))] if abs_diffs else 0.0
        # 在高密度震荡/尖峰段避免 3.5*mad 或 2*q75 爆炸掩盖真实跳变，以上限 1.4*global_std 约束，同时受物理最小台阶下限保护
        jump_thr = max(
            min(3.5 * mad_diff, 1.4 * global_std),
            min(2.0 * q75_diff, 1.4 * global_std),
            0.75 * global_std,
            min_abs_step,
            1e-6,
        )

        step_candidates: list[tuple[float, int]] = []
        for i in range(1, n):
            step_d = abs(vals[i] - vals[i - 1])
            pre_w = vals[max(0, i - 6) : i]
            pre_mean = sum(pre_w) / len(pre_w)
            pre_std = math.sqrt(sum((v - pre_mean) ** 2 for v in pre_w) / len(pre_w))
            pre_rng = max(pre_w) - min(pre_w)

            # 局部平稳平台突发跳变检测（防止前半段剧烈震荡抬高全局阈值后掩盖后半段平台突变，如 18->74）
            is_plateau_break = (
                len(pre_w) >= 3
                and pre_rng <= max(3.0, 0.18 * global_std)
                and step_d >= max(4.0 * max(pre_std, 1.0), 0.25 * global_std, 6.0, min_abs_step)
            )
            if step_d >= jump_thr or is_plateau_break:
                loc_w = max(1, min(5, i, n - i))
                m_b = sum(vals[i - loc_w : i]) / loc_w
                m_a = sum(vals[i : i + loc_w]) / loc_w
                sustained_w = 1.6 if (loc_w >= 2 and abs(m_a - m_b) >= 0.45 * step_d) else 0.75
                plateau_w = 2.4 if is_plateau_break else 1.0
                score = (step_d / max(global_std, 0.5)) * sustained_w * plateau_w
                step_candidates.append((score, i))

        selected_idxs: list[int] = []
        for _, idx in sorted(step_candidates, key=lambda x: x[0], reverse=True):
            if all(abs(idx - s_idx) >= 3 for s_idx in selected_idxs):
                selected_idxs.append(idx)

        if not selected_idxs and n >= 6 and global_std >= max(1e-6, min_global_std):
            win = max(3, min(12, n // 4))
            best_idx, best_score, best_abs_diff = -1, 0.0, 0.0
            for i in range(win, n - win + 1):
                mb = sum(vals[i - win : i]) / win
                ma = sum(vals[i : i + win]) / win
                abs_diff = abs(ma - mb)
                if abs_diff < min_abs_step:
                    continue
                sc = abs_diff / max(global_std, 0.5)
                if sc > best_score:
                    best_score, best_idx, best_abs_diff = sc, i, abs_diff
            if best_idx >= 0 and best_score >= 1.2 and best_abs_diff >= min_abs_step:
                selected_idxs.append(best_idx)

        selected_idxs.sort()
        osc_window_slots = int(round(160.0 / slot_ms))
        for idx in selected_idxs:
            loc_w = max(1, min(5, idx, n - idx))
            m_before = sum(vals[idx - loc_w : idx]) / loc_w
            m_after = sum(vals[idx : idx + loc_w]) / loc_w
            val_before = vals[idx - 1]
            val_after = vals[idx]
            step_delta = val_after - val_before
            win_delta = m_after - m_before

            pre_w = vals[max(0, idx - 6) : idx]
            pre_rng = (max(pre_w) - min(pre_w)) if pre_w else 0.0
            is_plateau_break = len(pre_w) >= 3 and pre_rng <= max(3.0, 0.18 * global_std)
            is_sustained = (loc_w >= 2 and abs(win_delta) >= 0.45 * abs(step_delta)) or (idx == n - 1)

            # 追踪跳变后 160ms 内的快速回落/二次震荡轨迹（例如 18->74 后 100ms 内 74->20->58）
            cp_pt = pts[idx]
            prev_pt = pts[idx - 1]
            cp_slot = cp_pt["radio_slot"]
            post_osc_text = ""
            traj_vals: list[float] = [round(val_after, 4)]
            last_dir = 1 if step_delta > 0 else -1
            reversals = 0
            for k in range(idx + 1, min(n, idx + 15)):
                if pts[k]["radio_slot"] - cp_slot > osc_window_slots:
                    break
                dk = vals[k] - traj_vals[-1]
                if abs(dk) >= max(0.35 * abs(step_delta), 8.0):
                    cur_dir = 1 if dk > 0 else -1
                    if cur_dir != last_dir:
                        reversals += 1
                        traj_vals.append(round(vals[k], 4))
                        last_dir = cur_dir
                        if len(traj_vals) >= 4:
                            break
            if reversals >= 2:
                span_ms = round((pts[min(n - 1, idx + 4)]["radio_slot"] - cp_slot) * slot_ms)
                post_osc_text = f"随后约 {max(10, min(160, span_ms))}ms 内快速震荡（{'→'.join(str(v) for v in traj_vals)}）"
            elif reversals == 1 and is_plateau_break:
                post_osc_text = f"随后快速回落至 {traj_vals[-1]}"

            if is_plateau_break and reversals >= 2:
                pattern = "平台跳变后快速震荡"
            elif is_plateau_break and step_delta > 0:
                pattern = "平台阶跃抬升" if is_sustained else "平台正向突跳"
            elif is_plateau_break and step_delta < 0:
                pattern = "平台阶跃回落" if is_sustained else "平台负向突降"
            elif step_delta > 0:
                pattern = "阶跃抬升" if is_sustained else "正向尖峰"
            else:
                pattern = "阶跃回落" if is_sustained else "负向掉坑"

            hms, full_dt = _row_wall_time(
                cp_pt, sec_first_slot=sec_first_slot, global_anchor_slot=anchor_slot, global_anchor_ms=anchor_ms, scs_khz=scs_khz
            )
            prev_hms, _ = _row_wall_time(
                prev_pt, sec_first_slot=sec_first_slot, global_anchor_slot=anchor_slot, global_anchor_ms=anchor_ms, scs_khz=scs_khz
            )
            near_cfg = any(abs(b["radio_slot"] - cp_slot) <= 200 and b["cell_key"] == ck for b in config_boundaries)
            base_z = abs(step_delta if abs(step_delta) > abs(win_delta) else win_delta) / max(global_std, 0.5)
            sig_score = base_z * (2.4 if is_plateau_break else 1.0) * (1.6 if is_sustained else 0.75) * (1.2 if reversals >= 2 else 1.0)
            minute_bucket = hms[:5] if len(hms) >= 5 and ":" in hms else "all"

            all_events.append(
                {
                    "cell_key": ck,
                    "domain_id": dom,
                    "radio_slot": cp_slot,
                    "prev_radio_slot": prev_pt["radio_slot"],
                    "sfn": cp_pt["sfn"],
                    "prev_sfn": prev_pt["sfn"],
                    "subframe": cp_pt["subframe"],
                    "slot_id": cp_pt["slot_id"],
                    "wall_time": hms,
                    "wall_datetime": full_dt,
                    "prev_wall_time": prev_hms,
                    "uw_sec": cp_pt.get("uw_sec", ""),
                    "minute_bucket": minute_bucket,
                    "value_before": round(val_before, 4),
                    "value_after": round(val_after, 4),
                    "step_delta": round(step_delta, 4),
                    "mean_before": round(m_before, 4),
                    "mean_after": round(m_after, 4),
                    "delta": round(win_delta, 4),
                    "pattern": pattern,
                    "is_plateau_breakout": is_plateau_break,
                    "post_oscillation": post_osc_text,
                    "z_score": round(base_z, 4),
                    "significance_score": round(sig_score, 4),
                    "near_config_boundary": near_cfg,
                }
            )
            cell_cp_counts[ck] = cell_cp_counts.get(ck, 0) + 1

    # 按分钟分桶汇总全量未截断突变数（杜绝全局 Top-K 截断导致误以为只有前几个时段有突变）
    time_bucket_summary: dict[str, int] = {}
    by_bucket: dict[str, list[dict[str, Any]]] = {}
    for ev in all_events:
        mb = ev["minute_bucket"]
        time_bucket_summary[mb] = time_bucket_summary.get(mb, 0) + 1
        by_bucket.setdefault(mb, []).append(ev)
    for mb in by_bucket:
        by_bucket[mb].sort(key=lambda e: e["significance_score"], reverse=True)

    # 分时段轮询配额选取展示事件：确保每个活跃分钟段（如 01:32 / 01:33 / 01:34）的高显著突变均不被挤掉
    events: list[dict[str, Any]] = []
    if len(all_events) <= max_points:
        events = list(all_events)
    else:
        ordered_buckets = sorted(by_bucket.keys())
        round_idx = 0
        while len(events) < max_points:
            added = False
            for mb in ordered_buckets:
                b_list = by_bucket[mb]
                if round_idx < len(b_list):
                    events.append(b_list[round_idx])
                    added = True
                    if len(events) >= max_points:
                        break
            if not added:
                break
            round_idx += 1
    events.sort(key=lambda e: (e["wall_time"], e["radio_slot"], e["cell_key"]))

    # 基于全量未截断 all_events 核查同帧对端小区是否同步突变（严禁在截断后的 events 上误判）
    has_asymmetric = False
    for ev in events:
        ck = ev["cell_key"]
        cp_slot = ev["radio_slot"]
        ev_sec = ev.get("uw_sec", "")
        ev_sfn = ev["sfn"]
        peers: list[dict[str, Any]] = []
        for other_ck, other_pts in sorted(by_cell.items()):
            if other_ck == ck:
                continue
            near_vals = [
                p["val"]
                for p in other_pts
                if (
                    (ev_sec and p.get("uw_sec") == ev_sec and abs(p["sfn"] - ev_sfn) <= 2)
                    or abs(p["radio_slot"] - cp_slot) <= 2 * spf
                )
            ]
            if not near_vals:
                continue
            other_has_cp_near = any(
                e2["cell_key"] == other_ck
                and (
                    (ev_sec and e2.get("uw_sec") == ev_sec and abs(e2["sfn"] - ev_sfn) <= 2)
                    or abs(e2["radio_slot"] - cp_slot) <= 2 * spf
                )
                for e2 in all_events
            )
            peer_info = {
                "cell_key": other_ck,
                "same_frame_samples": len(near_vals),
                "min_val": round(min(near_vals), 4),
                "max_val": round(max(near_vals), 4),
                "mutated_near_same_frame": other_has_cp_near,
            }
            peers.append(peer_info)
            if not other_has_cp_near:
                has_asymmetric = True
        ev["peer_cells_same_frame"] = peers

    cell_summaries: list[dict[str, Any]] = []
    for ck, cpts in sorted(by_cell.items()):
        cvals = sorted(p["val"] for p in cpts)
        csfns = [p["sfn"] for p in cpts]
        cell_summaries.append(
            {
                "cell_key": ck,
                "sample_count": len(cpts),
                "sfn_range": [min(csfns), max(csfns)],
                "min_val": round(cvals[0], 4),
                "p50": round(cvals[len(cvals) // 2], 4),
                "max_val": round(cvals[-1], 4),
                "changepoint_count": cell_cp_counts.get(ck, 0),
                "stable": cell_cp_counts.get(ck, 0) == 0,
            }
        )

    # 跨小区同帧差值扫描（严格在全量未截断配对集合上计算，双轨对齐：(uw_sec, sfn) 优先 + radio_slot//spf 兜底，并按分钟桶保留代表分歧）
    cross_cell_divergences: list[dict[str, Any]] = []
    cross_cell_divergence_summary: dict[str, Any] = {}
    cell_keys_sorted = sorted(by_cell.keys())
    if len(cell_keys_sorted) >= 2:
        has_wall_sec = any(bool(p.get("uw_sec")) for pts_c in by_cell.values() for p in pts_c)
        cell_frames: dict[str, dict[Any, dict[str, Any]]] = {}
        for ck in cell_keys_sorted:
            fmap: dict[Any, list[dict[str, Any]]] = {}
            for pt in by_cell[ck]:
                fkey = (pt["uw_sec"], int(pt["sfn"])) if (has_wall_sec and pt.get("uw_sec")) else int(pt["radio_slot"] // spf)
                fmap.setdefault(fkey, []).append(pt)
            rep: dict[Any, dict[str, Any]] = {}
            for fkey, fpts in fmap.items():
                fpts_s = sorted(fpts, key=lambda x: x["val"])
                rep[fkey] = fpts_s[len(fpts_s) // 2]
            cell_frames[ck] = rep

        all_div_candidates: list[dict[str, Any]] = []
        for i_c in range(len(cell_keys_sorted)):
            for j_c in range(i_c + 1, len(cell_keys_sorted)):
                ca, cb = cell_keys_sorted[i_c], cell_keys_sorted[j_c]
                fa_map, fb_map = cell_frames[ca], cell_frames[cb]
                paired: list[dict[str, Any]] = []
                for fkey, pa in fa_map.items():
                    if isinstance(fkey, tuple):
                        sec_k, sfn_k = fkey
                        pb = fb_map.get((sec_k, sfn_k)) or fb_map.get((sec_k, (sfn_k - 1) % 1024)) or fb_map.get((sec_k, (sfn_k + 1) % 1024))
                    else:
                        pb = fb_map.get(fkey) or fb_map.get(fkey - 1) or fb_map.get(fkey + 1)
                    if pb is None:
                        continue
                    diff = pa["val"] - pb["val"]
                    hms_d, full_d = _row_wall_time(
                        pa,
                        sec_first_slot=sec_first_slot,
                        global_anchor_slot=anchor_slot,
                        global_anchor_ms=anchor_ms,
                        scs_khz=scs_khz,
                    )
                    mb_d = hms_d[:5] if len(hms_d) >= 5 and ":" in hms_d else "all"
                    paired.append(
                        {
                            "frame_idx": pa["radio_slot"] // spf,
                            "radio_slot": pa["radio_slot"],
                            "sfn": pa["sfn"],
                            "wall_time": hms_d,
                            "wall_datetime": full_d,
                            "minute_bucket": mb_d,
                            "cell_a": ca,
                            "val_a": round(pa["val"], 4),
                            "cell_b": cb,
                            "val_b": round(pb["val"], 4),
                            "signed_diff": round(diff, 4),
                            "abs_diff": round(abs(diff), 4),
                        }
                    )
                if not paired:
                    continue
                abs_list = sorted(p["abs_diff"] for p in paired)
                med_abs = abs_list[len(abs_list) // 2]
                p90_abs = abs_list[min(len(abs_list) - 1, int(0.9 * len(abs_list)))]
                max_abs = abs_list[-1]
                high_thr = max(15.0, 3.0 * med_abs)
                high_cnt = sum(1 for a in abs_list if a >= high_thr)
                cross_cell_divergence_summary[f"{ca}_vs_{cb}"] = {
                    "paired_frames": len(paired),
                    "median_abs_diff": round(med_abs, 4),
                    "p90_abs_diff": round(p90_abs, 4),
                    "max_abs_diff": round(max_abs, 4),
                    "high_divergence_frames": high_cnt,
                }
                # 按分钟分桶分别挑出显著分歧峰值（避免前半段噪声毛刺把后半段平台分歧挤出 Top-K）
                div_by_bucket: dict[str, list[dict[str, Any]]] = {}
                for cand in paired:
                    if cand["abs_diff"] <= 0:
                        continue
                    div_by_bucket.setdefault(cand["minute_bucket"], []).append(cand)
                for mb, b_cands in sorted(div_by_bucket.items()):
                    b_sel: list[dict[str, Any]] = []
                    for cand in sorted(b_cands, key=lambda x: x["abs_diff"], reverse=True):
                        if all(abs(cand["frame_idx"] - s["frame_idx"]) >= 3 for s in b_sel):
                            item = dict(cand)
                            item["median_abs_diff"] = round(med_abs, 4)
                            item["p90_abs_diff"] = round(p90_abs, 4)
                            item["max_abs_diff"] = round(max_abs, 4)
                            item["paired_frames"] = len(paired)
                            b_sel.append(item)
                        if len(b_sel) >= 2:
                            break
                    all_div_candidates.extend(b_sel)

        # 分桶轮询取最多 6 处跨小区代表分歧，再按时间升序排列
        div_buckets_final: dict[str, list[dict[str, Any]]] = {}
        for d_item in all_div_candidates:
            div_buckets_final.setdefault(d_item["minute_bucket"], []).append(d_item)
        for mb in div_buckets_final:
            div_buckets_final[mb].sort(key=lambda x: x["abs_diff"], reverse=True)
        r_idx = 0
        while len(cross_cell_divergences) < 6:
            added = False
            for mb in sorted(div_buckets_final.keys()):
                bl = div_buckets_final[mb]
                if r_idx < len(bl):
                    cross_cell_divergences.append(bl[r_idx])
                    added = True
                    if len(cross_cell_divergences) >= 6:
                        break
            if not added:
                break
            r_idx += 1
        cross_cell_divergences.sort(key=lambda x: (x["wall_time"], x["radio_slot"]))

    # V-44 (T2)：物理时间冷却窗聚类（同 (cell_key, domain_id) 内 <= 160ms 的连续回跳/毛刺/震荡归并为 1 次独立变化事件簇）：
    # - 兼容 SFN 60 与 SFN 77 (170ms) 不误合并；
    # - 合并 100ms 级快速震荡（如 18->74->20->58）及“起跳+瞬时回落”单点尖峰对，避免重复计次；
    # - 保护稳定持续的独立平台阶跃（如 20->65 保持 >=5 帧后再 65->25，或墙钟间隔 >250ms）不被误合并。
    cooldown_slots = int(round(160.0 / slot_ms))
    plateau_sep_slots = int(round(50.0 / slot_ms))

    def _wall_gap_ms(t_a: str, t_b: str) -> float | None:
        try:
            def _to_ms(s: str) -> float:
                core, *frac = s.strip().split(".")
                hh, mm, ss = (int(x) for x in core.split(":"))
                ms_v = int(frac[0][:3].ljust(3, "0")) if frac else 0
                return (hh * 3600 + mm * 60 + ss) * 1000.0 + ms_v
            return abs(_to_ms(t_b) - _to_ms(t_a))
        except Exception:
            return None

    ev_by_cd: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for ev in all_events:
        ev_by_cd.setdefault((ev["cell_key"], ev["domain_id"]), []).append(ev)

    all_clusters: list[dict[str, Any]] = []
    cell_episode_counts: dict[str, dict[str, int]] = {
        ck: {"total_episodes": 0, "sustained_steps": 0, "isolated_spikes": 0, "raw_jumps": cell_cp_counts.get(ck, 0)}
        for ck in by_cell
    }
    time_bucket_episode_summary: dict[str, int] = {}

    for (ck, dom), cd_evs in ev_by_cd.items():
        cd_evs.sort(key=lambda e: e["radio_slot"])
        groups: list[list[dict[str, Any]]] = []
        for ev in cd_evs:
            if not groups:
                groups.append([ev])
            else:
                prev_ev = groups[-1][-1]
                slot_gap = ev["radio_slot"] - prev_ev["radio_slot"]
                w_gap = _wall_gap_ms(str(prev_ev.get("wall_time") or ""), str(ev.get("wall_time") or ""))
                both_sustained = (
                    "平台阶跃" in str(prev_ev.get("pattern") or "")
                    and "平台阶跃" in str(ev.get("pattern") or "")
                    and slot_gap >= plateau_sep_slots
                )
                wall_far = w_gap is not None and w_gap > 250.0
                if slot_gap <= cooldown_slots and not both_sustained and not wall_far:
                    groups[-1].append(ev)
                else:
                    groups.append([ev])

        for grp in groups:
            # 簇代表点优先选平台突破首跳，否则选首个起跳点（保留 onset 语义，绝不被后续回落覆盖）
            pb_evs = [g for g in grp if g.get("is_plateau_breakout")]
            rep = pb_evs[0] if pb_evs else grp[0]
            pat = str(rep.get("pattern") or "")
            returned_to_base = (
                len(grp) == 2
                and abs(float(grp[-1]["value_after"]) - float(grp[0]["value_before"]))
                <= max(2.0, 0.25 * abs(float(grp[0]["step_delta"])))
            )
            is_spike = (
                any(k in pat for k in ("尖峰", "掉坑", "突跳", "突降"))
                and (len(grp) == 1 or returned_to_base)
            )
            ep_kind = "isolated_spike" if is_spike else "sustained_step"
            ep = dict(rep)
            ep["episode_kind"] = ep_kind
            ep["sub_jump_count"] = len(grp)
            ep["cluster_end_wall_time"] = grp[-1]["wall_time"]
            ep["cluster_span_ms"] = round((grp[-1]["radio_slot"] - grp[0]["radio_slot"]) * slot_ms, 1)
            all_clusters.append(ep)

            cec = cell_episode_counts.setdefault(
                ck, {"total_episodes": 0, "sustained_steps": 0, "isolated_spikes": 0, "raw_jumps": 0}
            )
            cec["total_episodes"] += 1
            if is_spike:
                cec["isolated_spikes"] += 1
            else:
                cec["sustained_steps"] += 1
            mb = ep["minute_bucket"]
            time_bucket_episode_summary[mb] = time_bucket_episode_summary.get(mb, 0) + 1

    # 按分钟分桶轮询选取代表事件簇（上限 max_points），并补充跨小区同帧对照信息
    cl_by_bucket: dict[str, list[dict[str, Any]]] = {}
    for ep in all_clusters:
        cl_by_bucket.setdefault(ep["minute_bucket"], []).append(ep)
    for mb in cl_by_bucket:
        cl_by_bucket[mb].sort(key=lambda e: e["significance_score"], reverse=True)
    clustered_events: list[dict[str, Any]] = []
    if len(all_clusters) <= max_points:
        clustered_events = list(all_clusters)
    else:
        ordered_cl_b = sorted(cl_by_bucket.keys())
        r_cl = 0
        while len(clustered_events) < max_points:
            added_cl = False
            for mb in ordered_cl_b:
                bl = cl_by_bucket[mb]
                if r_cl < len(bl):
                    clustered_events.append(bl[r_cl])
                    added_cl = True
                    if len(clustered_events) >= max_points:
                        break
            if not added_cl:
                break
            r_cl += 1
    clustered_events.sort(key=lambda e: (e["wall_time"], e["radio_slot"], e["cell_key"]))

    sustained_ep_cnt = sum(c["sustained_steps"] for c in cell_episode_counts.values())
    spike_ep_cnt = sum(c["isolated_spikes"] for c in cell_episode_counts.values())

    obs_tr = [min(observed_times), max(observed_times)] if observed_times else None
    return {
        "metric": metric,
        "total_samples": len(rows),
        "slot_samples": len(slot_buckets),
        "observed_time_range": obs_tr,
        "actual_time_range": actual_time_range or obs_tr,
        "total_detected_changepoints": len(all_events),
        "changepoint_count": len(events),
        "event_cluster_count": len(all_clusters),
        "sustained_step_episode_count": sustained_ep_cnt,
        "isolated_spike_episode_count": spike_ep_cnt,
        "cooldown_ms": 160,
        "cell_episode_counts": cell_episode_counts,
        "time_bucket_summary": dict(sorted(time_bucket_summary.items())),
        "time_bucket_episode_summary": dict(sorted(time_bucket_episode_summary.items())),
        "changepoints": events,
        "clustered_events": clustered_events,
        "cell_summaries": cell_summaries,
        "has_same_frame_asymmetric_changepoint": has_asymmetric,
        "cross_cell_divergences": cross_cell_divergences,
        "cross_cell_divergence_summary": cross_cell_divergence_summary,
        "config_boundaries": config_boundaries[:20],
    }


def _compute_pairwise_trend_summary(
    slots: list[int],
    xs: list[float],
    ys: list[float],
    *,
    slots_per_frame: int = 20,
) -> dict[str, Any]:
    """计算单组（全局或单小区）双指标相关性、起止段中位数与增量、差值 (y-x) 趋势、滞后帧数与形态分类。"""
    n = len(xs)
    rho = spearman_corr(xs, ys)
    r_p = _pearson(xs, ys)
    strength = "insufficient_samples"
    if rho is not None:
        a = abs(rho)
        strength = "strong" if a >= 0.6 else ("moderate" if a >= 0.3 else "weak")
    direction = "positive" if (rho is not None and rho > 0) else ("negative" if (rho is not None and rho < 0) else "flat")

    x_p50 = round(float(statistics.median(xs)), 4) if n else None
    y_p50 = round(float(statistics.median(ys)), 4) if n else None
    seg_n = max(1, min(20, n // 4)) if n >= 4 else max(1, n // 2) if n >= 2 else n
    x_start = round(float(statistics.median(xs[:seg_n])), 4) if n >= 2 else x_p50
    x_end = round(float(statistics.median(xs[-seg_n:])), 4) if n >= 2 else x_p50
    y_start = round(float(statistics.median(ys[:seg_n])), 4) if n >= 2 else y_p50
    y_end = round(float(statistics.median(ys[-seg_n:])), 4) if n >= 2 else y_p50
    x_delta = round(x_end - x_start, 4) if (x_start is not None and x_end is not None) else None
    y_delta = round(y_end - y_start, 4) if (y_start is not None and y_end is not None) else None

    diffs = [y - x for x, y in zip(xs, ys)]
    d_start = round(float(statistics.median(diffs[:seg_n])), 4) if n >= 2 else (round(diffs[0], 4) if n == 1 else None)
    d_end = round(float(statistics.median(diffs[-seg_n:])), 4) if n >= 2 else d_start
    d_delta = round(d_end - d_start, 4) if (d_start is not None and d_end is not None) else None

    # 帧级互相关滞后估计（positive 表示 X 领先于 Y）
    lead_lag_frames: int | None = None
    if n >= 6 and slots:
        fx = _aggregate_frame_medians(slots, [float(v) for v in xs], slots_per_frame)
        fy = _aggregate_frame_medians(slots, [float(v) for v in ys], slots_per_frame)
        common_f = sorted(set(fx.keys()) & set(fy.keys()))
        if len(common_f) >= 6:
            f_min, f_max = common_f[0], common_f[-1]
            span = max(1, f_max - f_min)
            step = 1 if span <= 200 else max(1, span // 160)
            grid_f = list(range(f_min, f_max + 1, step))

            def _grid(fmap: dict[int, float]) -> list[float]:
                pts = sorted(fmap.items())
                out: list[float] = []
                pi = 0
                for gf in grid_f:
                    while pi + 1 < len(pts) and pts[pi + 1][0] <= gf:
                        pi += 1
                    out.append(pts[pi][1])
                return out

            gx = _grid(fx)
            gy = _grid(fy)
            if max(gx) > min(gx) and max(gy) > min(gy):
                ng = len(gx)
                max_lag = min(20, max(2, ng // 4))
                best_abs = -1.0
                best_lag: int | None = None
                for lag_s in range(-max_lag, max_lag + 1):
                    if lag_s >= 0:
                        xs_s, ys_s = gx[: ng - lag_s], gy[lag_s:]
                    else:
                        xs_s, ys_s = gx[-lag_s:], gy[: ng + lag_s]
                    if len(xs_s) < 4:
                        continue
                    rv = _pearson(xs_s, ys_s)
                    if rv is None:
                        continue
                    ar = abs(rv)
                    lag_f = int(lag_s * step)
                    if ar > best_abs + 0.01 or (
                        abs(ar - best_abs) <= 0.01 and best_lag is not None and abs(lag_f) < abs(best_lag)
                    ):
                        best_abs = ar
                        best_lag = lag_f
                if best_abs >= 0.25:
                    lead_lag_frames = best_lag

    # 趋势形态分类
    x_std = statistics.pstdev(xs) if n >= 2 else 0.0
    y_std = statistics.pstdev(ys) if n >= 2 else 0.0
    x_thr = max(0.5 * x_std, 1.0 if (n and (max(xs) - min(xs)) > 4.0) else 0.1)
    y_thr = max(0.5 * y_std, 1.0 if (n and (max(ys) - min(ys)) > 4.0) else 0.1)
    x_dir = 1 if (x_delta is not None and x_delta >= x_thr) else (-1 if (x_delta is not None and x_delta <= -x_thr) else 0)
    y_dir = 1 if (y_delta is not None and y_delta >= y_thr) else (-1 if (y_delta is not None and y_delta <= -y_thr) else 0)

    if x_dir == 1 and y_dir == 1:
        trend_pattern = "co_rising"
    elif x_dir == -1 and y_dir == -1:
        trend_pattern = "co_falling"
    elif x_dir == 0 and y_dir != 0:
        trend_pattern = "diverging_y_shift_x_flat"
    elif x_dir != 0 and y_dir == 0:
        trend_pattern = "diverging_x_shift_y_flat"
    elif x_dir != 0 and y_dir != 0 and x_dir != y_dir:
        trend_pattern = "diverging_opposite"
    elif rho is not None and abs(rho) >= 0.4:
        trend_pattern = "fluctuating_coupled"
    elif x_std <= 1e-6 and y_std <= 1e-6:
        trend_pattern = "stable_both"
    else:
        trend_pattern = "weak_or_uncoupled"

    return {
        "paired_samples": n,
        "spearman_rho": rho,
        "pearson_r": r_p,
        "coupling_strength": strength,
        "direction": direction,
        "x_p50": x_p50,
        "y_p50": y_p50,
        "x_start_med": x_start,
        "x_end_med": x_end,
        "x_delta": x_delta,
        "y_start_med": y_start,
        "y_end_med": y_end,
        "y_delta": y_delta,
        "diff_start_med": d_start,
        "diff_end_med": d_end,
        "diff_delta": d_delta,
        "lead_lag_frames": lead_lag_frames,
        "trend_pattern": trend_pattern,
    }


def _infer_pairwise_first_principle_clues(
    metric_x: str,
    metric_y: str,
    overall: dict[str, Any],
    per_cell: dict[str, dict[str, Any]],
) -> list[str]:
    """根据双指标身份与分小区趋势形态归纳第一性原理无线物理解读线索（零裸数字，兼容 verifier）。"""
    clues: list[str] = []
    pair_low = {metric_x.lower(), metric_y.lower()}
    patterns = {ck: str(st.get("trend_pattern") or "") for ck, st in per_cell.items()}
    pat_vals = set(patterns.values())
    overall_pat = str(overall.get("trend_pattern") or "")

    # 1) TA（首径/定时提前）与 srsMaxTmDelay（末径/最大时延）联合诊断
    if "tavalue" in pair_low and ({"srsmaxtmdelay", "srsmaxtmdelaydiff"} & pair_low):
        if "co_rising" in pat_vals or overall_pat == "co_rising":
            clues.append(
                "首径（taValue）与末径/最大时延（srsMaxTmDelay）同步抬升，物理上指向传播距离整体拉远或直达径整体后移；"
                "若二者相对差值（末径-首径）同步拉大，则额外表明多径时延扩展（Delay Spread）展宽、散射/反射径增强（由 LOS 向 NLOS 过渡）"
            )
        elif "co_falling" in pat_vals or overall_pat == "co_falling":
            clues.append(
                "首径（taValue）与末径/最大时延（srsMaxTmDelay）同步回落，指向终端靠近基站或更近主导径切入，信道传播时延整体收敛"
            )
        elif "diverging_y_shift_x_flat" in pat_vals or overall_pat == "diverging_y_shift_x_flat":
            clues.append(
                "首径（taValue）整体平稳而末径/最大时延（srsMaxTmDelay）发生显著抬升或波动，指向直达主径位置未变但远端强反射/散射多径突现，信道时延扩展展宽"
            )
        elif "diverging_x_shift_y_flat" in pat_vals or overall_pat == "diverging_x_shift_y_flat":
            clues.append(
                "首径（taValue）发生显著偏移而末径/最大时延（srsMaxTmDelay）相对平稳，需重点排查首径检测切换、TA 闭环调整（MAC CE TA Command）或弱首径漏检导致的定时跟踪跳变"
            )
        elif "diverging_opposite" in pat_vals or overall_pat == "diverging_opposite":
            clues.append(
                "首径（taValue）与末径/最大时延（srsMaxTmDelay）呈反向变化，说明二者并未随整体距离刚性平移，而是信道多径结构（首径与尾径相对跨度）发生剧烈重组或定时估计参考窗发生相对滑动"
            )
        elif "fluctuating_coupled" in pat_vals or overall_pat == "fluctuating_coupled":
            clues.append(
                "首径（taValue）与末径/最大时延（srsMaxTmDelay）在波动过程中呈显著同频耦合，表明多径能量簇在时间窗内协同起伏，二者共同受传播环境切换或定时跟踪环状态影响"
            )
        else:
            clues.append(
                "首径（taValue）与末径/最大时延（srsMaxTmDelay）相关性较弱或分小区解耦，说明首径定时追踪与末径时延扩展由不同物理/算法机制主导（例如单小区多径散射变化未触发闭环 TA 调整，或存在量纲/窗口参考系差异）"
            )
    # 2) RSRP / NI / SINR 链路预算三角关系
    elif pair_low & {"usrrsrp", "presinr", "presinruecurr", "srsueinidb", "srsuenidb"}:
        if "usrrsrp" in pair_low and ({"presinr", "presinruecurr"} & pair_low):
            if overall.get("direction") == "positive" and overall.get("coupling_strength") in ("strong", "moderate"):
                clues.append("有用信号功率（usrRsrp）与信干噪比（preSinr）呈正相关联动，符合“底噪相对平稳时 SINR 由覆盖信号主导”的第一性原理预期")
            else:
                clues.append("有用信号功率（usrRsrp）与信干噪比（preSinr）未呈明显正相关，需核查底噪干扰（srsUeNiDb）抬升、同频导频碰撞、SRS 带宽切换或高电平饱和限幅")
        elif "srsuenidb" in pair_low and ({"presinr", "presinruecurr"} & pair_low):
            clues.append("底噪干扰（srsUeNiDb）与信干噪比（preSinr）按第一性原理应呈负相关；若相关性偏弱，需核查有用信号同步波动或脉冲干扰占比")
        elif "tavalue" in pair_low and "usrrsrp" in pair_low:
            clues.append("拉远过程中 TA 抬升与 RSRP 的联动受上行功控（OLPC/CLPC）影响：未达满发功率前 RSRP 可保持平稳，进入功率受限边缘区后随 TA 抬升呈负相关缓降")

    # 3) 多小区分化提示
    if len(per_cell) >= 2:
        active_cells = [ck for ck, p in patterns.items() if p not in ("stable_both", "weak_or_uncoupled")]
        flat_cells = [ck for ck, p in patterns.items() if p in ("stable_both", "weak_or_uncoupled")]
        if active_cells and flat_cells:
            clues.append(
                f"多小区呈现明显分化：小区 {'、'.join(active_cells)} 耦合/趋势变化突出，而小区 {'、'.join(flat_cells)} 相对平稳或弱耦合，指向小区级无线传播路径或频段特性差异（如不同频点绕射/衰落差异、波束指向或局部遮挡）"
            )
    return clues


def analyze_metric_coupling(
    con: duckdb.DuckDBPyConnection,
    metric_x: str,
    metric_y: str,
    *,
    dataset_id: str | None = None,
    scs_khz: int = 30,
) -> dict[str, Any]:
    """同轴计算双指标全局及分小区 Spearman 秩相关、Pearson 相关、起止趋势增量、差值 (y-x) 趋势与第一性原理线索。"""
    qx, qy = sql_ident(metric_x), sql_ident(metric_y)
    where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"
    cols_view = {str(r[0]) for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
    cell_expr = "COALESCE(CAST(cell_key AS VARCHAR), 'default_cell')" if "cell_key" in cols_view else "'default_cell'"
    rows = con.execute(
        f"""
        SELECT {cell_expr} AS ck, radio_slot, {qx}, {qy}
        FROM v_l1_srs_valid
        WHERE ({where}) AND {qx} IS NOT NULL AND {qy} IS NOT NULL
        ORDER BY radio_slot, file_row_id
        """
    ).fetchall()

    slots_per_frame = 10 * max(1, scs_khz // 15)
    all_slots: list[int] = []
    all_xs: list[float] = []
    all_ys: list[float] = []
    by_cell_raw: dict[str, tuple[list[int], list[float], list[float]]] = {}

    for r in rows:
        ck = str(r[0]) if r[0] is not None else "default_cell"
        sl = int(r[1]) if r[1] is not None else 0
        fx = float(r[2])
        fy = float(r[3])
        if not (math.isfinite(fx) and math.isfinite(fy)):
            continue
        all_slots.append(sl)
        all_xs.append(fx)
        all_ys.append(fy)
        b_s, b_x, b_y = by_cell_raw.setdefault(ck, ([], [], []))
        b_s.append(sl)
        b_x.append(fx)
        b_y.append(fy)

    overall = _compute_pairwise_trend_summary(all_slots, all_xs, all_ys, slots_per_frame=slots_per_frame)
    per_cell: dict[str, dict[str, Any]] = {}
    for ck in sorted(by_cell_raw.keys()):
        b_s, b_x, b_y = by_cell_raw[ck]
        c_sum = _compute_pairwise_trend_summary(b_s, b_x, b_y, slots_per_frame=slots_per_frame)
        c_sum["cell_key"] = ck
        per_cell[ck] = c_sum

    clues = _infer_pairwise_first_principle_clues(metric_x, metric_y, overall, per_cell)

    return {
        "mode": "pairwise_coupling",
        "metric_x": metric_x,
        "metric_y": metric_y,
        "paired_samples": overall["paired_samples"],
        "spearman_rho": overall["spearman_rho"],
        "pearson_r": overall["pearson_r"],
        "coupling_strength": overall["coupling_strength"],
        "direction": overall["direction"],
        "x_p50": overall["x_p50"],
        "y_p50": overall["y_p50"],
        "x_start_med": overall["x_start_med"],
        "x_end_med": overall["x_end_med"],
        "x_delta": overall["x_delta"],
        "y_start_med": overall["y_start_med"],
        "y_end_med": overall["y_end_med"],
        "y_delta": overall["y_delta"],
        "diff_start_med": overall["diff_start_med"],
        "diff_end_med": overall["diff_end_med"],
        "diff_delta": overall["diff_delta"],
        "lead_lag_frames": overall["lead_lag_frames"],
        "overall_trend_pattern": overall["trend_pattern"],
        "per_cell": per_cell,
        "first_principle_clues": clues,
    }


def _compute_lead_lag_analysis(
    *,
    metrics: list[str],
    anchor_frames: dict[int, float],
    metric_frames: dict[str, dict[int, float]],
    ev_frame_seq: int | None,
) -> list[dict[str, Any]]:
    """计算候选指标相对主事件的起偏先行帧数 (onset_lead_frames) 与滞后互相关峰值 (best_lag_frames, peak_corr)。

    符号约定：positive = 候选指标领先于主事件发生（LEADING）；negative = 滞后于主事件（LAGGING）。
    """
    if ev_frame_seq is None or len(anchor_frames) < 4:
        return []

    win_lo = ev_frame_seq - 150
    win_hi = ev_frame_seq + 150
    a_pts = sorted((f, v) for f, v in anchor_frames.items() if win_lo <= f <= win_hi)
    if len(a_pts) < 4:
        a_pts = sorted(anchor_frames.items())
    if len(a_pts) < 4:
        return []

    a_min_f, a_max_f = a_pts[0][0], a_pts[-1][0]
    span = max(1, a_max_f - a_min_f)
    step = 1 if span <= 240 else max(1, span // 200)
    grid_frames = list(range(a_min_f, a_max_f + 1, step))

    def _to_grid(fmap: dict[int, float]) -> list[float] | None:
        pts = sorted((f, v) for f, v in fmap.items() if a_min_f <= f <= a_max_f)
        if len(pts) < 4:
            return None
        out: list[float] = []
        p_i = 0
        for gf in grid_frames:
            while p_i + 1 < len(pts) and pts[p_i + 1][0] <= gf:
                p_i += 1
            out.append(pts[p_i][1])
        return out

    y_grid = _to_grid(anchor_frames)
    if y_grid is None:
        return []

    results: list[dict[str, Any]] = []
    coincident_tol = 2

    for m in metrics:
        fmap = metric_frames.get(m)
        if not fmap or len(fmap) < 4:
            continue
        pts = sorted((f, v) for f, v in fmap.items() if win_lo <= f <= win_hi)
        if len(pts) < 4:
            pts = sorted(fmap.items())
        if len(pts) < 4:
            continue
        vals_only = [v for _, v in pts]
        if max(vals_only) - min(vals_only) < 1e-9:
            continue

        # 1. 起偏帧检测 (onset_frame_seq)
        pre_pts = [(f, v) for f, v in pts if f < ev_frame_seq]
        post_pts = [(f, v) for f, v in pts if f >= ev_frame_seq]
        onset_frame_seq: int | None = None
        onset_lead_frames: int | None = None

        if len(pre_pts) >= 2 and post_pts:
            n_base = max(2, min(20, max(2, len(pre_pts) // 3)))
            base_vals = [v for _, v in pre_pts[:n_base]]
            base_med = float(statistics.median(base_vals))
            base_std = statistics.pstdev(base_vals) if len(base_vals) >= 2 else 0.0

            near_post = [v for f, v in post_pts if f <= ev_frame_seq + 40] or [v for _, v in post_pts[:8]]
            post_med = float(statistics.median(near_post))
            post_peak = max(near_post, key=lambda x: abs(x - base_med))
            eff_post = post_peak if abs(post_peak - base_med) > 1.35 * abs(post_med - base_med) else post_med
            total_shift = eff_post - base_med

            if abs(total_shift) > 1e-6:
                sgn = 1.0 if total_shift > 0 else -1.0
                dev_thr = max(2.5 * base_std, 0.30 * abs(total_shift), 1e-6)
                scan_pts = [(f, v) for f, v in pts if f >= pre_pts[0][0] and f <= ev_frame_seq + 60]
                # 优先寻找连续 2 帧持续偏离的起始帧（防单帧噪声误报），若为单帧瞬态尖峰则回退至首个超阈帧
                first_single: int | None = None
                first_persist: int | None = None
                for i, (f, v) in enumerate(scan_pts):
                    if sgn * (v - base_med) >= dev_thr:
                        if first_single is None:
                            first_single = f
                        if i + 1 < len(scan_pts) and sgn * (scan_pts[i + 1][1] - base_med) >= 0.65 * dev_thr:
                            first_persist = f
                            break
                onset_frame_seq = first_persist if first_persist is not None else first_single
                if onset_frame_seq is not None:
                    onset_lead_frames = int(ev_frame_seq - onset_frame_seq)

        # 2. 滞后互相关峰值 (best_lag_frames > 0 表示候选领先于主指标)
        best_lag_frames: int | None = None
        peak_corr: float | None = None
        x_grid = _to_grid(fmap)
        if x_grid is not None and len(x_grid) == len(y_grid):
            n_g = len(x_grid)
            max_lag_steps = min(30, max(3, n_g // 3))
            best_abs = -1.0
            for lag_s in range(-max_lag_steps, max_lag_steps + 1):
                if lag_s >= 0:
                    xs_s = x_grid[: n_g - lag_s]
                    ys_s = y_grid[lag_s:]
                else:
                    xs_s = x_grid[-lag_s:]
                    ys_s = y_grid[: n_g + lag_s]
                if len(xs_s) < 4:
                    continue
                r_val = _pearson(xs_s, ys_s)
                if r_val is None:
                    continue
                ar = abs(r_val)
                lag_f = int(lag_s * step)
                if ar > best_abs + 0.005 or (
                    abs(ar - best_abs) <= 0.005
                    and best_lag_frames is not None
                    and abs(lag_f) < abs(best_lag_frames)
                ):
                    best_abs = ar
                    peak_corr = r_val
                    best_lag_frames = lag_f

        # 3. 时序角色判定
        if onset_lead_frames is not None:
            if onset_lead_frames > coincident_tol:
                role = "LEADING"
            elif onset_lead_frames < -coincident_tol:
                role = "LAGGING"
            else:
                role = "COINCIDENT"
        elif best_lag_frames is not None:
            if best_lag_frames > coincident_tol:
                role = "LEADING"
            elif best_lag_frames < -coincident_tol:
                role = "LAGGING"
            else:
                role = "COINCIDENT"
        else:
            role = "COINCIDENT"

        results.append(
            {
                "metric": m,
                "onset_frame_seq": onset_frame_seq,
                "onset_lead_frames": onset_lead_frames,
                "best_lag_frames": best_lag_frames,
                "peak_corr": peak_corr,
                "temporal_role": role,
            }
        )

    role_rank = {"LEADING": 0, "COINCIDENT": 1, "LAGGING": 2}
    results.sort(
        key=lambda x: (
            role_rank.get(x["temporal_role"], 9),
            -(abs(x["peak_corr"]) if x["peak_corr"] is not None else 0.0),
            -(abs(x["onset_lead_frames"]) if x["onset_lead_frames"] is not None else 0),
        )
    )
    return results


def _binary_entropy(p: float) -> float:
    if p <= 0.0 or p >= 1.0:
        return 0.0
    return -(p * math.log2(p) + (1.0 - p) * math.log2(1.0 - p))


def _mine_threshold_rules(
    *,
    metrics: list[str],
    anchor_frames: dict[int, float],
    metric_frames: dict[str, dict[int, float]],
    peer_frame_series: dict[str, dict[int, float]],
    ev_frame_seq: int | None,
    anchor_before: float | None,
    anchor_after: float | None,
) -> list[dict[str, Any]]:
    """1D 决策树桩/分箱阈值挖掘器：寻找最优单维阈值 T* 分离主指标异常样本与正常样本，并核查对端小区越阈情况。"""
    if ev_frame_seq is None or len(anchor_frames) < 6:
        return []

    win_lo = ev_frame_seq - 150
    win_hi = ev_frame_seq + 150
    a_items = sorted((f, v) for f, v in anchor_frames.items() if win_lo <= f <= win_hi)
    if len(a_items) < 6:
        a_items = sorted(anchor_frames.items())
    if len(a_items) < 6:
        return []

    pre_a = [v for f, v in a_items if f < ev_frame_seq]
    post_a = [v for f, v in a_items if f >= ev_frame_seq]
    if not pre_a or not post_a:
        return []

    base_a = anchor_before if anchor_before is not None else float(statistics.median(pre_a))
    after_a = anchor_after if anchor_after is not None else float(statistics.median(post_a))
    jump_delta = after_a - base_a
    pre_std = statistics.pstdev(pre_a) if len(pre_a) >= 2 else 0.0
    all_std = statistics.pstdev([v for _, v in a_items]) if len(a_items) >= 2 else 0.0
    a_thr = max(3.0 * pre_std, 0.40 * abs(jump_delta), 1e-6)

    anomaly_map: dict[int, int] = {}
    for f, v in a_items:
        if jump_delta > 1e-6:
            is_anom = 1 if (v >= base_a + a_thr) else 0
        elif jump_delta < -1e-6:
            is_anom = 1 if (v <= base_a - a_thr) else 0
        else:
            is_anom = 1 if (abs(v - base_a) >= max(2.5 * all_std, 1e-6)) else 0
        anomaly_map[f] = is_anom

    total_anom_all = sum(anomaly_map.values())
    if total_anom_all == 0 or total_anom_all == len(anomaly_map):
        return []

    rules: list[dict[str, Any]] = []
    for m in metrics:
        fmap = metric_frames.get(m)
        if not fmap:
            continue
        paired = sorted((f, fmap[f], anomaly_map[f]) for f in anomaly_map if f in fmap)
        n_tot = len(paired)
        if n_tot < 6:
            continue
        tot_anom = sum(y for _, _, y in paired)
        if tot_anom == 0 or tot_anom == n_tot:
            continue

        xs_sorted = sorted({x for _, x, _ in paired})
        if len(xs_sorted) < 2:
            continue
        # 若为纯二值 0/1 标志列且已有离散检测，仍允许 3+ 值的连续/多级指标；二值列跳过阈值树桩
        if len(xs_sorted) == 2 and set(xs_sorted) <= {0.0, 1.0}:
            continue

        midpoints = [(xs_sorted[i] + xs_sorted[i + 1]) / 2.0 for i in range(len(xs_sorted) - 1)]
        if len(midpoints) > 48:
            step = len(midpoints) / 48.0
            midpoints = [midpoints[min(len(midpoints) - 1, int(i * step))] for i in range(48)]

        base_rate = tot_anom / n_tot
        parent_h = _binary_entropy(base_rate)
        min_leaf = 1 if tot_anom <= 2 else max(2, int(0.05 * n_tot))

        best_rule: dict[str, Any] | None = None
        best_score = -1.0

        for thr in midpoints:
            for direction in ("<", ">="):
                if direction == "<":
                    trig = [y for _, x, y in paired if x < thr]
                else:
                    trig = [y for _, x, y in paired if x >= thr]
                n_trig = len(trig)
                n_not = n_tot - n_trig
                if n_trig < min_leaf or n_not < min_leaf:
                    continue
                anom_trig = sum(trig)
                anom_not = tot_anom - anom_trig
                p_trig = anom_trig / n_trig
                p_not = anom_not / n_not
                if p_trig <= p_not:
                    continue
                lift = p_trig / max(base_rate, 1e-9)
                if lift < 1.3 or (p_trig - p_not) < 0.20:
                    continue

                ig = parent_h - (n_trig / n_tot) * _binary_entropy(p_trig) - (n_not / n_tot) * _binary_entropy(p_not)
                score = ig + 0.15 * (p_trig - p_not)
                if score > best_score:
                    best_score = score
                    best_rule = {
                        "direction": direction,
                        "threshold": round(float(thr), 4),
                        "p_anomaly_triggered": round(p_trig, 4),
                        "p_anomaly_not_triggered": round(p_not, 4),
                        "lift": round(lift, 4),
                        "triggered_samples": n_trig,
                        "total_samples": n_tot,
                        "_ig": ig,
                    }

        if best_rule is None:
            continue

        # 计算目标小区首次越阈帧及提前帧数
        thr_v = best_rule["threshold"]
        dir_s = best_rule["direction"]

        def _is_trig(v: float) -> bool:
            return (v < thr_v) if dir_s == "<" else (v >= thr_v)

        near_frames = [(f, x) for f, x, _ in paired if ev_frame_seq - 100 <= f <= ev_frame_seq + 30]
        first_cross: int | None = None
        # 寻找通向主事件的触发段起点（优先连续触发段，避免远端孤立毛刺）
        trig_indices = [i for i, (_, x) in enumerate(near_frames) if _is_trig(x)]
        if trig_indices:
            # 找覆盖或最靠近 ev_frame_seq 的触发簇起点
            best_idx = trig_indices[0]
            for i in trig_indices:
                f_cur = near_frames[i][0]
                if f_cur >= ev_frame_seq - 60:
                    best_idx = i
                    break
            first_cross = near_frames[best_idx][0]

        cross_lead: int | None = int(ev_frame_seq - first_cross) if first_cross is not None else None
        crossed_before = bool(first_cross is not None and first_cross < ev_frame_seq)

        # 核查对端小区是否越阈及对端极值
        peer_crossed: bool | None = None
        peer_extreme: float | None = None
        p_fmap = peer_frame_series.get(m)
        if p_fmap:
            p_vals = [v for f, v in p_fmap.items() if win_lo <= f <= win_hi] or list(p_fmap.values())
            if p_vals:
                peer_extreme = round(float(min(p_vals) if dir_s == "<" else max(p_vals)), 4)
                peer_crossed = bool(_is_trig(peer_extreme))

        rules.append(
            {
                "metric": m,
                "direction": dir_s,
                "threshold": thr_v,
                "p_anomaly_triggered": best_rule["p_anomaly_triggered"],
                "p_anomaly_not_triggered": best_rule["p_anomaly_not_triggered"],
                "lift": best_rule["lift"],
                "triggered_samples": best_rule["triggered_samples"],
                "total_samples": best_rule["total_samples"],
                "target_crossed_before_event": crossed_before,
                "target_cross_lead_frames": cross_lead,
                "peer_crossed": peer_crossed,
                "peer_extreme_value": peer_extreme,
                "_is_lagging": bool(cross_lead is not None and cross_lead < -2),
                "_rank_score": (best_rule["p_anomaly_triggered"] - best_rule["p_anomaly_not_triggered"])
                * min(best_rule["lift"], 10.0)
                + (0.35 if peer_crossed is False else 0.0)
                + (0.60 if crossed_before else 0.0),
            }
        )

    rules.sort(key=lambda x: (1 if x["_is_lagging"] else 0, -x["_rank_score"]))
    for r in rules:
        r.pop("_rank_score", None)
        r.pop("_is_lagging", None)
    return rules[:8]


def scan_co_moving_metrics(
    con: duckdb.DuckDBPyConnection,
    anchor_metric: str,
    *,
    available_cols: set[str] | None = None,
    dataset_id: str | None = None,
    event_anchor: dict[str, Any] | None = None,
    scs_khz: int = 30,
    top_k: int = 8,
    peer_cell: str | None = None,
    focus_metrics: list[str] | None = None,
    focus_arrays: list[str] | None = None,
    catalog: Any | None = None,
) -> dict[str, Any]:
    """1-to-N 全表伴随变化与确定性因果深挖扫描（100% 向后兼容旧版全部返回键）：
    1) DuckDB 单遍全列预筛（移除 24 列硬截断，过滤非物理元数据列，覆盖未映射基带物理列 + 保留领域核心列）；
    2) 离散/标志位/配置状态翻转检测 (discrete_flips)；
    3) 双小区差分对照 (did_comparison + 自动识别平稳 peer_cell)；
    4) 起偏领先/滞后时序与互相关峰值分析 (lead_lag_analysis)；
    5) 1D 决策树桩/分箱非线性阈值挖掘 (threshold_rules)；
    6) 数组族事件前后切片变化扫描 (array_metric_changes)。
    """
    _check_cancel()
    slots_per_subframe = max(1, scs_khz // 15)
    slots_per_frame = 10 * slots_per_subframe
    slots_per_sec = 100 * slots_per_frame

    desc_rows = con.execute("DESCRIBE v_l1_srs_valid").fetchall()
    all_view_cols = {str(r[0]) for r in desc_rows}
    avail_set = (set(available_cols) & all_view_cols) if available_cols is not None else set(all_view_cols)

    numeric_cols_set: set[str] = set()
    filtered_non_physical_cols: list[str] = []
    for r in desc_rows:
        cname = str(r[0])
        ctype = str(r[1]).upper()
        if cname == anchor_metric:
            continue
        if _is_non_physical_column(cname, catalog=catalog):
            if cname not in _NON_METRIC_COORD_COLS and not cname.endswith("_is_filled"):
                filtered_non_physical_cols.append(cname)
            continue
        if _is_numeric_duckdb_type(ctype) and cname in avail_set:
            numeric_cols_set.add(cname)

    numeric_cols_all = sorted(numeric_cols_set)

    where_parts: list[str] = []
    if dataset_id:
        where_parts.append(f"dataset_id = {_sql_str(dataset_id)}")
    ds_where = " AND ".join(where_parts) if where_parts else "TRUE"

    # 解析或自动识别目标小区与事件锚点
    target_cell: str | None = None
    ev_slot: int | None = None
    if event_anchor:
        ck_raw = event_anchor.get("cell_key") or event_anchor.get("target_cell")
        if ck_raw and "cell_key" in avail_set:
            target_cell = str(ck_raw)
        if event_anchor.get("radio_slot") is not None:
            ev_slot = int(event_anchor["radio_slot"])
        elif event_anchor.get("frame_seq") is not None:
            ev_slot = int(event_anchor["frame_seq"]) * slots_per_frame

    if target_cell is None and "cell_key" in avail_set:
        target_cell = _autodetect_target_cell(con, anchor_metric, ds_where=ds_where)

    def _build_where(with_cell: bool) -> str:
        ps = list(where_parts)
        if with_cell and target_cell:
            ps.append(f"cell_key = {_sql_str(target_cell)}")
        return " AND ".join(ps) if ps else "TRUE"

    q_anchor = sql_ident(anchor_metric)
    base_where = _build_where(with_cell=True)
    n_chk = int(
        con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE ({base_where}) AND {q_anchor} IS NOT NULL").fetchone()[0]
    )
    if n_chk < 4 and target_cell:
        target_cell = None
        base_where = _build_where(with_cell=False)

    # 若首轮显式给定了 sfn / wall_time（尚无 radio_slot），直接从活跃视图解析精确事件中心 ev_slot（IB-03）
    if ev_slot is None and event_anchor:
        if "frmNum" in avail_set and event_anchor.get("sfn") is not None:
            sfn_v = int(event_anchor["sfn"])
            wt_cond = ""
            if event_anchor.get("wall_time") and "uwTime" in avail_set:
                wt_p = str(event_anchor["wall_time"]).split(".")[0].strip()
                wt_cond = f" AND LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0') = {_sql_str(wt_p)}"
            ev_r = con.execute(
                f"SELECT MIN(radio_slot) FROM v_l1_srs_valid WHERE ({base_where}) AND TRY_CAST(frmNum AS BIGINT) = {sfn_v}{wt_cond}"
            ).fetchone()
            if (not ev_r or ev_r[0] is None) and wt_cond:
                ev_r = con.execute(
                    f"SELECT MIN(radio_slot) FROM v_l1_srs_valid WHERE ({base_where}) AND TRY_CAST(frmNum AS BIGINT) = {sfn_v}"
                ).fetchone()
            if ev_r and ev_r[0] is not None:
                ev_slot = int(ev_r[0])
        elif event_anchor.get("wall_time") and "uwTime" in avail_set:
            wt_p = str(event_anchor["wall_time"]).split(".")[0].strip()
            ev_r = con.execute(
                f"SELECT MIN(radio_slot) FROM v_l1_srs_valid WHERE ({base_where}) AND LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0') = {_sql_str(wt_p)}"
            ).fetchone()
            if ev_r and ev_r[0] is not None:
                ev_slot = int(ev_r[0])

    # 先拉取锚点时间序列以确定精确事件中心 ev_slot 与自适应窗口
    anchor_only_rows = con.execute(
        f"""
        SELECT radio_slot, TRY_CAST({q_anchor} AS DOUBLE) AS __anchor
        FROM v_l1_srs_valid
        WHERE ({base_where}) AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
        ORDER BY radio_slot, file_row_id
        LIMIT 8000
        """
    ).fetchall()
    anchor_slots_raw = [int(r[0]) for r in anchor_only_rows if r[1] is not None and math.isfinite(float(r[1]))]
    anchor_vals_raw = [float(r[1]) for r in anchor_only_rows if r[1] is not None and math.isfinite(float(r[1]))]

    if ev_slot is None and len(anchor_vals_raw) >= 4:
        # 优先在按帧中位数上定位最大阶跃跳变帧（兼容单帧与平台突变）
        f_meds: dict[int, tuple[int, list[float]]] = {}
        for sl, av in zip(anchor_slots_raw, anchor_vals_raw):
            f_seq = sl // slots_per_frame
            entry = f_meds.get(f_seq)
            if entry is None:
                f_meds[f_seq] = (sl, [av])
            else:
                entry[1].append(av)
        f_ordered = sorted((f, entry[0], float(statistics.median(entry[1]))) for f, entry in f_meds.items())
        best_d = 0.0
        best_s: int | None = None
        for i in range(1, len(f_ordered)):
            d = abs(f_ordered[i][2] - f_ordered[i - 1][2])
            if d > best_d:
                best_d = d
                best_s = f_ordered[i][1]
        if best_d > 0 and best_s is not None:
            ev_slot = best_s

    ev_frame_seq: int | None = (ev_slot // slots_per_frame) if ev_slot is not None else None
    pre_win_slots = int(12 * slots_per_sec)
    post_win_slots = int(2 * slots_per_sec)
    # 若事件后 2s 样本稀疏（如低频采样日志），自适应扩展后窗至覆盖足够样本（上限 10s）
    if ev_slot is not None and anchor_slots_raw:
        n_post_2s = sum(1 for sl in anchor_slots_raw if ev_slot <= sl <= ev_slot + post_win_slots)
        if n_post_2s < 6:
            after_slots = [sl for sl in anchor_slots_raw if sl >= ev_slot]
            if len(after_slots) >= 6:
                span_need = after_slots[min(len(after_slots) - 1, 15)] - ev_slot
                post_win_slots = max(post_win_slots, min(int(10 * slots_per_sec), int(span_need)))

    pre_lo = (ev_slot - pre_win_slots) if ev_slot is not None else None
    post_hi = (ev_slot + post_win_slots) if ev_slot is not None else None

    # 1. 全列 DuckDB 单遍预筛（无 24 列硬截断）
    prescreen = _prescreen_numeric_columns(
        con,
        numeric_cols_all,
        anchor_metric=anchor_metric,
        base_where=base_where,
        ev_slot=ev_slot,
        pre_lo=pre_lo,
        post_hi=post_hi,
    )

    # 动态挑选深挖候选列：focus_metrics + 领域核心列 + 离散标志列 + 预筛活跃 Top 40（含所有未映射基带列）
    focus_clean = [m for m in (focus_metrics or []) if m in numeric_cols_set]
    focus_arrays_clean = [a for a in (focus_arrays or []) if a]
    candidates: list[str] = []
    cand_set: set[str] = set()

    def _add_cand(c: str) -> None:
        if c in numeric_cols_set and c not in cand_set:
            candidates.append(c)
            cand_set.add(c)

    for c in focus_clean:
        _add_cand(c)
    for c in _PRIORITY_PHYSICAL_METRICS:
        _add_cand(c)
    for c in numeric_cols_all:
        if c in _DISCRETE_EXPLICIT_COLS or _DISCRETE_NAME_RE.search(c):
            _add_cand(c)

    # 预筛活跃非恒定列（含未映射内部列如 dbgAgcGain / postTaErr）
    active_ranked = [
        c
        for c, st in sorted(
            prescreen.items(),
            key=lambda kv: (kv[1]["prescreen_score"], abs(kv[1]["corr_val"]), kv[1]["n_valid"]),
            reverse=True,
        )
        if st["n_valid"] >= 4 and (st["c_min"] is not None and st["c_max"] is not None and st["c_max"] > st["c_min"])
    ]
    for c in active_ranked[:40]:
        _add_cand(c)

    # 额外纳入低基数动态列以支持离散翻转检测
    low_card_extra = [
        c
        for c, st in sorted(prescreen.items(), key=lambda kv: kv[1]["prescreen_score"], reverse=True)
        if 2 <= st["n_distinct"] <= 12 and st["n_valid"] >= 6 and c not in cand_set
    ]
    for c in low_card_extra[:15]:
        _add_cand(c)

    _check_cancel()

    # 拉取锚点与精选候选列行级数据（按 radio_slot 排序，上限 8000 行）
    sel_cols = ["radio_slot", f"TRY_CAST({q_anchor} AS DOUBLE) AS __anchor"] + [
        f"TRY_CAST({sql_ident(c)} AS DOUBLE) AS {sql_ident('__c_' + str(idx))}"
        for idx, c in enumerate(candidates)
    ]
    rows = con.execute(
        f"""
        SELECT {", ".join(sel_cols)}
        FROM v_l1_srs_valid
        WHERE ({base_where}) AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
        ORDER BY radio_slot, file_row_id
        LIMIT 8000
        """
    ).fetchall()

    slots = [int(r[0]) for r in rows]
    anchors = [float(r[1]) for r in rows]

    # 锚点本身事件前后数值（保持与旧版 100% 一致）
    anchor_before: float | None = None
    anchor_after: float | None = None
    if ev_slot is not None and rows:
        pre_a = [anchors[i] for i in range(len(rows)) if ev_slot - pre_win_slots <= slots[i] < ev_slot]
        post_a = [anchors[i] for i in range(len(rows)) if ev_slot <= slots[i] <= ev_slot + post_win_slots]
        if not pre_a:
            pre_a = [anchors[i] for i in range(len(rows)) if slots[i] < ev_slot][-8:]
        if not post_a:
            post_a = [anchors[i] for i in range(len(rows)) if slots[i] >= ev_slot][:8]
        if pre_a:
            anchor_before = round(float(statistics.median(pre_a)), 4)
        if post_a:
            anchor_after = round(float(post_a[0]), 4)

    co_moving: list[dict[str, Any]] = []
    stable_refs: list[dict[str, Any]] = []
    cand_idx_map = {c: idx for idx, c in enumerate(candidates)}

    anchor_frames = _aggregate_frame_medians(slots, anchors, slots_per_frame)
    metric_frames: dict[str, dict[int, float]] = {}

    for idx, cname in enumerate(candidates):
        xs: list[float] = []
        ys: list[float] = []
        pre_y: list[float] = []
        post_y: list[float] = []
        col_vals_raw: list[float | None] = []
        for r_i, r in enumerate(rows):
            yv = r[2 + idx]
            if yv is None or not math.isfinite(float(yv)):
                col_vals_raw.append(None)
                continue
            fy = float(yv)
            col_vals_raw.append(fy)
            xs.append(anchors[r_i])
            ys.append(fy)
            if ev_slot is not None:
                sl = slots[r_i]
                if ev_slot - pre_win_slots <= sl < ev_slot:
                    pre_y.append(fy)
                elif ev_slot <= sl <= ev_slot + post_win_slots:
                    post_y.append(fy)

        if len(ys) < 4:
            continue

        is_known_physical = (
            cname in _PHYSICAL_ALLOWLIST
            or cname in _PRIORITY_PHYSICAL_METRICS
            or cname in focus_clean
            or _catalog_is_mapped_field(catalog, cname)
        )
        if not is_known_physical and _is_monotonic_clock_or_counter(ys):
            filtered_non_physical_cols.append(cname)
            continue

        metric_frames[cname] = _aggregate_frame_medians(slots, col_vals_raw, slots_per_frame)

        y_min, y_max = min(ys), max(ys)
        rho = spearman_corr(xs, ys) if y_max > y_min else 0.0
        r_p = _pearson(xs, ys) if y_max > y_min else 0.0

        val_before: float | None = None
        val_after: float | None = None
        delta_ev: float | None = None
        z_shift: float = 0.0

        if ev_slot is not None:
            if not pre_y:
                pre_y = [float(rows[i][2 + idx]) for i in range(len(rows)) if slots[i] < ev_slot and rows[i][2 + idx] is not None][-8:]
            if not post_y:
                post_y = [float(rows[i][2 + idx]) for i in range(len(rows)) if slots[i] >= ev_slot and rows[i][2 + idx] is not None][:8]
            if pre_y and post_y:
                val_before = round(float(statistics.median(pre_y)), 4)
                post_med = float(statistics.median(post_y))
                near_post = post_y[:4]
                near_peak = max(near_post, key=lambda v: abs(v - val_before))
                eff_after = near_peak if abs(near_peak - val_before) > abs(post_med - val_before) * 1.35 else post_med
                val_after = round(float(eff_after), 4)
                delta_ev = round(val_after - val_before, 4)
                pre_std = statistics.pstdev(pre_y) if len(pre_y) >= 2 else 0.0
                all_std = statistics.pstdev(ys) if len(ys) >= 2 else 0.0
                min_floor = 0.05 if (0.0 < (y_max - y_min) <= 2.0) else 0.5
                denom = max(pre_std, all_std * 0.25, min_floor)
                z_shift = round(abs(delta_ev) / denom, 3)

        abs_rho = abs(rho) if rho is not None else 0.0
        small_scale_move = bool(
            (0.0 < (y_max - y_min) <= 2.0) and z_shift >= 2.5 and delta_ev is not None and abs(delta_ev) >= 0.1
        )
        is_co_moving = bool(
            (y_max > y_min)
            and (
                (z_shift >= 2.0 and delta_ev is not None and abs(delta_ev) >= 1.0)
                or small_scale_move
                or (abs_rho >= 0.40 and (delta_ev is None or abs(delta_ev) > 0.0))
            )
        )
        direction = (
            "positive"
            if (delta_ev is not None and delta_ev > 0) or (delta_ev is None and rho is not None and rho > 0)
            else ("negative" if (delta_ev is not None and delta_ev < 0) or (delta_ev is None and rho is not None and rho < 0) else "flat")
        )
        strength = "strong" if (z_shift >= 3.5 or abs_rho >= 0.65) else ("moderate" if (z_shift >= 2.0 or abs_rho >= 0.40) else "weak")
        score = round(z_shift * 1.2 + abs_rho * 3.0, 4)

        item = {
            "metric": cname,
            "paired_samples": len(ys),
            "spearman_rho": rho,
            "pearson_r": r_p,
            "val_before": val_before,
            "val_after": val_after,
            "delta": delta_ev,
            "z_shift": z_shift,
            "direction": direction,
            "coupling_strength": strength,
            "score": score,
        }
        if is_co_moving:
            co_moving.append(item)
        else:
            stable_refs.append(item)

    co_moving.sort(key=lambda x: x["score"], reverse=True)
    prio_rank = {m: i for i, m in enumerate(_PRIORITY_PHYSICAL_METRICS)}
    stable_refs.sort(key=lambda x: prio_rank.get(x["metric"], 999))

    # 2. 离散/标志位/配置状态翻转检测
    _check_cancel()
    discrete_flips = _detect_discrete_flips(
        con,
        candidates=candidates,
        prescreen=prescreen,
        rows=rows,
        slots=slots,
        slots_per_frame=slots_per_frame,
        ev_slot=ev_slot,
        ev_frame_seq=ev_frame_seq,
        pre_win_slots=pre_win_slots,
        post_win_slots=post_win_slots,
        avail_set=avail_set,
        base_where=base_where,
    )

    # 3. 双小区 DiD 差分对照（自动识别或使用指定 peer_cell）
    _check_cancel()
    resolved_peer_cell = peer_cell
    if resolved_peer_cell is None and target_cell is not None and "cell_key" in avail_set:
        resolved_peer_cell = _autodetect_peer_cell(
            con,
            anchor_metric,
            target_cell=target_cell,
            ds_where=ds_where,
            ev_slot=ev_slot,
            pre_lo=pre_lo,
            post_hi=post_hi,
        )

    deep_metrics: list[str] = []
    for m in focus_clean + [c["metric"] for c in co_moving[:12]] + _PRIORITY_PHYSICAL_METRICS[:14]:
        if m in metric_frames and m not in deep_metrics:
            deep_metrics.append(m)
    deep_metrics = deep_metrics[:18]

    did_comparison: list[dict[str, Any]] = []
    peer_frame_series: dict[str, dict[int, float]] = {}
    if target_cell is not None and resolved_peer_cell is not None and resolved_peer_cell != target_cell:
        did_comparison, peer_frame_series = _compute_did_comparison(
            con,
            did_metrics=deep_metrics,
            target_cell=target_cell,
            peer_cell=resolved_peer_cell,
            ds_where=ds_where,
            target_rows=rows,
            target_slots=slots,
            cand_idx_map=cand_idx_map,
            slots_per_frame=slots_per_frame,
            ev_slot=ev_slot,
            pre_win_slots=pre_win_slots,
            post_win_slots=post_win_slots,
        )

    # 4. Lead-Lag 起偏先行帧 & 滞后互相关峰值
    _check_cancel()
    lead_lag_metrics = [m for m in deep_metrics if m in metric_frames][:14]
    lead_lag_analysis = _compute_lead_lag_analysis(
        metrics=lead_lag_metrics,
        anchor_frames=anchor_frames,
        metric_frames=metric_frames,
        ev_frame_seq=ev_frame_seq,
    )

    # 5. 1D 决策树桩 / 分箱非线性阈值挖掘
    _check_cancel()
    threshold_rules = _mine_threshold_rules(
        metrics=lead_lag_metrics,
        anchor_frames=anchor_frames,
        metric_frames=metric_frames,
        peer_frame_series=peer_frame_series,
        ev_frame_seq=ev_frame_seq,
        anchor_before=anchor_before,
        anchor_after=anchor_after,
    )

    # 6. 数组族事件前后切片检查
    _check_cancel()
    array_metric_changes = _scan_array_metric_changes(
        con,
        target_cell=target_cell,
        peer_cell=resolved_peer_cell,
        ds_where=ds_where,
        ev_slot=ev_slot,
        pre_lo=pre_lo,
        post_hi=post_hi,
        avail_set=avail_set,
        focus_arrays=focus_arrays_clean,
    )

    # 基于多维观测归纳物理线索（保留旧版全部规则并补充深挖维度）
    co_names = {c["metric"] for c in co_moving[:top_k]}
    stable_names = {s["metric"] for s in stable_refs[:8]}
    hypothesis_clues: list[str] = []
    if anchor_metric == "taValue":
        if "srsMaxTmDelay" in co_names or "srsMaxTmDelayDiff" in co_names:
            hypothesis_clues.append("时延扩展类指标（srsMaxTmDelay/Diff）同步跳变，指向多径主径切换或反射强径突现触发的上行定时跟踪偏移")
        if "usrRsrp" in co_names or "preSinr" in co_names or "preSinrUeCurr" in co_names:
            hypothesis_clues.append("RSRP/SINR 同步变化，指向瞬时无线信道衰落/遮挡或拉远链路预算逼近门限导致定时估计波动")
        if "srsUeNiDb" in co_names:
            hypothesis_clues.append("底噪干扰（srsUeNiDb）同步变化，指向突发性上行强干扰劣化 SRS 信道估计并拉偏 TA")
        if "freqUserRbNum" in co_names or "freqUserRbStart" in co_names:
            hypothesis_clues.append("SRS 频域带宽/起始 RB 同步变化，需排查配置切换或窄带调度变化对定时估计的影响")
        gap_did = [d for d in did_comparison if d["did_pattern"] == "common_drift_threshold_gap"]
        if gap_did:
            g_names = "、".join(d["metric"] for d in gap_did[:2])
            hypothesis_clues.append(f"双小区 DiD 检出 {g_names} 呈同向共漂但存在显著基线电平差（common_drift_threshold_gap），符合双频同射频拉远时低电平小区率先跨过解调/定时估计门限的机制")
        excl_did = [d for d in did_comparison if d["did_pattern"] == "cell_exclusive_jump"]
        if excl_did:
            e_names = "、".join(d["metric"] for d in excl_did[:2])
            hypothesis_clues.append(f"双小区 DiD 检出 {e_names} 呈目标小区独占跳变（cell_exclusive_jump），对端小区未同步变化")
        flipped_disc = [f for f in discrete_flips if f["flipped"]]
        if flipped_disc:
            f_names = "、".join(f["metric"] for f in flipped_disc[:2])
            hypothesis_clues.append(f"离散状态/配置列（{f_names}）在事件窗口内发生翻转，需核查配置重配或状态机切换对 TA 估计器复位的影响")
        if array_metric_changes and array_metric_changes[0]["z_shift"] >= 2.0:
            a0 = array_metric_changes[0]
            hypothesis_clues.append(f"数组族 {a0['metric_name']} 在事件前后发生显著变化（Δ={a0['target_delta']:+g}），提示通道级/波束级信道估计可靠性或增益异常")
        if not co_moving and not flipped_disc and not (array_metric_changes and array_metric_changes[0]["z_shift"] >= 2.0):
            checked = [m for m in ("usrRsrp", "srsUeNiDb", "preSinr", "freqUserRbNum") if m in stable_names]
            chk_txt = "、".join(checked) if checked else "其他可观测数值指标"
            hypothesis_clues.append(
                f"在事件窗内 {chk_txt} 均保持平稳未同步跳变，可初步排除突发强干扰或覆盖骤降；更可能为单小区上行多径主径瞬时切换、定时跟踪环(TA 估计)单点毛刺或 UE 上行发包定时抖动，建议结合基带 TA 估计源码与 L1 原始行进一步核实"
            )
    else:
        if co_moving:
            top_ms = "、".join(c["metric"] for c in co_moving[:3])
            hypothesis_clues.append(f"锚点指标 {anchor_metric} 与 {top_ms} 在同一窗口存在显著同步变化，建议按同帧序列联合排查物理层关联链路")
        else:
            hypothesis_clues.append(f"在当前窗口内未发现与 {anchor_metric} 显著同步跳变的伴随指标，偏向该指标自身测量/估计通道局部异常")

    # 通用“开关翻转 vs 无线测量变化”物理归因判别（IB-03 核心能力）
    _rf_meas_set = {
        "usrRsrp",
        "preSinr",
        "preSinrUeCurr",
        "srsUeNiDb",
        "kFactor",
        "srsMaxTmDelay",
        "taValue",
        "dbgAgcGain",
        "userLevelRsrp",
        "userLevelNi",
    }
    def _is_true_switch_or_flag(col_name: str) -> bool:
        if not col_name or col_name in ("crnti",) or col_name in _rf_meas_set:
            return False
        return (col_name in _DISCRETE_EXPLICIT_COLS) or bool(_DISCRETE_NAME_RE.search(col_name))

    switch_flips = [
        f
        for f in discrete_flips
        if f.get("flipped") and _is_true_switch_or_flag(str(f.get("metric") or ""))
    ]
    rf_meas_moves = [
        c
        for c in co_moving
        if str(c.get("metric") or "") in _rf_meas_set
        and str(c.get("metric") or "") != anchor_metric
    ]
    switch_flip_names = [str(f["metric"]) for f in switch_flips[:4]]
    rf_meas_names = [str(c["metric"]) for c in rf_meas_moves[:4]]
    stable_rf_names = [
        str(s["metric"])
        for s in stable_refs
        if str(s.get("metric") or "") in _rf_meas_set
    ][:4]
    stable_switch_names = [
        str(f["metric"])
        for f in discrete_flips
        if not f.get("flipped") and _is_true_switch_or_flag(str(f.get("metric") or ""))
    ][:4]

    driver_attribution = "INCONCLUSIVE"
    if switch_flips and not rf_meas_moves:
        driver_attribution = "SWITCH_DRIVEN"
        st_rf_desc = "、".join(stable_rf_names) if stable_rf_names else "RSRP/preSinr/NI"
        hypothesis_clues.insert(
            0,
            f"【归因判别：开关/算法标志翻转驱动】事件窗内离散开关列（{'、'.join(switch_flip_names)}）发生显著状态翻转，"
            f"而连续无线测量基线（{st_rf_desc}）保持平稳未同步恶化，判定本次 {anchor_metric} 突变由开关/算法状态切换引起而非无线信道测量变化",
        )
    elif rf_meas_moves and not switch_flips:
        driver_attribution = "MEASUREMENT_DRIVEN"
        st_sw_desc = "、".join(stable_switch_names) if stable_switch_names else "可观测开关/配置标志"
        hypothesis_clues.insert(
            0,
            f"【归因判别：无线信道测量变化驱动】事件窗内 {st_sw_desc} 均保持恒定未翻转，"
            f"而连续射频测量指标（{'、'.join(rf_meas_names)}）同步显著变化，判定本次 {anchor_metric} 突变由无线信道/干扰测量变化引起而非开关切换",
        )
    elif switch_flips and rf_meas_moves:
        driver_attribution = "MIXED_SWITCH_AND_MEASUREMENT"
        hypothesis_clues.insert(
            0,
            f"【归因判别：开关翻转与信道测量变化并发】事件窗内离散开关（{'、'.join(switch_flip_names)}）与无线测量指标（{'、'.join(rf_meas_names)}）同时变化，需按领先/滞后帧序区分是测量恶化触发开关回退还是开关切换引发增益跳变",
        )

    co_top = co_moving[:top_k]
    return {
        # 向后兼容全部既有键
        "mode": "co_moving_scan",
        "anchor_metric": anchor_metric,
        "target_cell": target_cell,
        "event_anchor": event_anchor,
        "anchor_before": anchor_before,
        "anchor_after": anchor_after,
        "paired_samples": len(rows),
        "scanned_metric_count": len(numeric_cols_all),
        "co_moving_metrics": co_top,
        "stable_reference_metrics": stable_refs[:6],
        "hypothesis_clues": hypothesis_clues,
        # 新增深挖结构化结果键
        "primary_metric": anchor_metric,
        "peer_cell": resolved_peer_cell,
        "event_frame_seq": ev_frame_seq,
        "event_radio_slot": ev_slot,
        "co_moving": co_top,
        "discrete_flips": discrete_flips,
        "driver_attribution": driver_attribution,
        "switch_flip_metrics": switch_flip_names,
        "rf_measurement_move_metrics": rf_meas_names,
        "did_comparison": did_comparison,
        "lead_lag_analysis": lead_lag_analysis,
        "threshold_rules": threshold_rules,
        "array_metric_changes": array_metric_changes,
        "focus_metrics_applied": focus_clean,
        "focus_arrays_applied": focus_arrays_clean,
        "filtered_non_physical_count": len(filtered_non_physical_cols),
    }
