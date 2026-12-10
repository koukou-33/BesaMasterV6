"""时序波形 6 维特征提取、去配置边界变点扫描与双指标耦合（时滞 + Spearman 秩相关）。"""

from __future__ import annotations

import datetime as dt
import math
import statistics
from typing import Any

import duckdb

from .header_norm import sql_ident


def _parse_wall_utc_ms(date_str: Any, time_str: Any) -> int | None:
    if not time_str:
        return None
    ts = str(time_str).strip()
    if not ts:
        return None
    ds = str(date_str).strip() if date_str else "1970-01-01"
    if not ds or ds.lower() == "none":
        ds = "1970-01-01"
    for fmt in ("%Y/%m/%d %H:%M:%S.%f", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return int(round(dt.datetime.strptime(f"{ds} {ts}", fmt).replace(tzinfo=dt.timezone.utc).timestamp() * 1000))
        except ValueError:
            continue
    return None


def _fmt_wall_time(slot_val: int, anchor_slot: int | None, anchor_ms: int | None, scs_khz: int = 30) -> tuple[str, str]:
    """返回 (HH:MM:SS.mmm, YYYY/MM/DD HH:MM:SS.mmm)；若无墙钟锚点则返回相对时长。"""
    sps = max(1, scs_khz // 15)
    slot_ms = 1.0 / sps
    if anchor_slot is not None and anchor_ms is not None:
        ms = int(round(anchor_ms + (slot_val - anchor_slot) * slot_ms))
        d = dt.datetime.fromtimestamp(ms / 1000.0, tz=dt.timezone.utc)
        hms = d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"
        full = d.strftime("%Y/%m/%d ") + hms
        return hms, full
    rel = ((slot_val - (anchor_slot or 0)) * slot_ms) / 1000.0
    lbl = f"+{rel:.3f}s"
    return lbl, lbl


def _rank_values(vals: list[float]) -> list[float]:
    n = len(vals)
    indexed = sorted(enumerate(vals), key=lambda x: x[1])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and indexed[j + 1][1] == indexed[i][1]:
            j += 1
        avg_rank = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[indexed[k][0]] = avg_rank
        i = j + 1
    return ranks


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 3:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if dx < 1e-12 or dy < 1e-12:
        return None
    return round(num / (dx * dy), 4)


def spearman_corr(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) < 3 or len(xs) != len(ys):
        return None
    return _pearson(_rank_values(xs), _rank_values(ys))


def extract_6d_waveform_profile(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    dataset_id: str | None = None,
) -> dict[str, Any]:
    """提取 6 维正交波形特征：整体水平、尖峰毛刺、漂移斜率、一阶抖动、IQR 离散度、断续/翻转率。"""
    q = sql_ident(metric)
    where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"
    rows = con.execute(
        f"""
        SELECT radio_slot, {q}
        FROM v_l1_srs_valid
        WHERE ({where}) AND radio_slot IS NOT NULL
        ORDER BY radio_slot, file_row_id
        """
    ).fetchall()

    total = len(rows)
    valid = [(float(r[0]), float(r[1])) for r in rows if r[1] is not None]
    n = len(valid)
    if n == 0:
        return {"metric": metric, "sample_count": 0, "missing_ratio": 1.0}

    slots = [p[0] for p in valid]
    vals = [p[1] for p in valid]
    svals = sorted(vals)

    def _pct(p: float) -> float:
        idx = min(n - 1, max(0, int(round(p * (n - 1)))))
        return svals[idx]

    mean_v = sum(vals) / n
    p10, p25, p50, p75, p95 = _pct(0.10), _pct(0.25), _pct(0.50), _pct(0.75), _pct(0.95)
    iqr = p75 - p25

    diffs = [abs(vals[i] - vals[i - 1]) for i in range(1, n)]
    mean_abs_diff = sum(diffs) / len(diffs) if diffs else 0.0

    ms = sum(slots) / n
    denom = sum((s - ms) ** 2 for s in slots)
    slope_per_1k_slot = (
        (sum((s - ms) * (v - mean_v) for s, v in zip(slots, vals)) / denom) * 1000.0
        if denom > 1e-9
        else 0.0
    )

    spike_cnt = sum(1 for v in vals if v > p95 or v < p10)
    return {
        "metric": metric,
        "sample_count": n,
        "missing_ratio": round((total - n) / max(1, total), 4),
        "level_mean": round(mean_v, 4),
        "level_p50": round(p50, 4),
        "spike_p10": round(p10, 4),
        "spike_p95": round(p95, 4),
        "spike_ratio": round(spike_cnt / n, 4),
        "drift_slope_per_1k_slot": round(slope_per_1k_slot, 4),
        "jitter_mean_abs_diff": round(mean_abs_diff, 4),
        "dispersion_iqr": round(iqr, 4),
    }


def _row_wall_time(
    rec: dict[str, Any],
    *,
    sec_first_slot: dict[tuple[str, str, str], int],
    global_anchor_slot: int | None,
    global_anchor_ms: int | None,
    scs_khz: int,
) -> tuple[str, str]:
    """优先锚定当前行真实 uwTime（避免跨 domain_id 缺口漂移），秒内毫秒由同秒首 slot 偏移推算。"""
    sps = max(1, scs_khz // 15)
    slot_ms = 1.0 / sps
    wt = rec.get("uw_time")
    wd = rec.get("uw_date")
    if wt:
        base_ms = _parse_wall_utc_ms(wd, wt)
        if base_ms is not None:
            sec_key = (rec["domain_id"], str(wd or ""), str(wt))
            f_slot = sec_first_slot.get(sec_key, rec["radio_slot"])
            offset_ms = max(0.0, min(999.0, (rec["radio_slot"] - f_slot) * slot_ms))
            # 若全文件只有一个 uwTime 秒，退回与图表对齐的整帧锚点偏移，保持与图表毫秒完全一致
            if len(sec_first_slot) <= 1 and global_anchor_slot is not None and global_anchor_ms is not None:
                return _fmt_wall_time(rec["radio_slot"], global_anchor_slot, global_anchor_ms, scs_khz)
            d = dt.datetime.fromtimestamp((base_ms + offset_ms) / 1000.0, tz=dt.timezone.utc)
            hms = d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"
            full = (f"{wd} " if wd else "") + hms
            return hms, full
    return _fmt_wall_time(rec["radio_slot"], global_anchor_slot, global_anchor_ms, scs_khz)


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
        if global_std < 1e-6:
            continue

        abs_diffs = sorted(abs(vals[i] - vals[i - 1]) for i in range(1, n))
        mad_diff = abs_diffs[len(abs_diffs) // 2] if abs_diffs else 0.0
        q75_diff = abs_diffs[min(len(abs_diffs) - 1, int(0.75 * len(abs_diffs)))] if abs_diffs else 0.0
        # 在高密度震荡/尖峰段避免 3.5*mad 或 2*q75 爆炸掩盖真实跳变，以上限 1.4*global_std 约束
        jump_thr = max(
            min(3.5 * mad_diff, 1.4 * global_std),
            min(2.0 * q75_diff, 1.4 * global_std),
            0.75 * global_std,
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
                and step_d >= max(4.0 * max(pre_std, 1.0), 0.25 * global_std, 6.0)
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

        if not selected_idxs and n >= 6:
            win = max(3, min(12, n // 4))
            best_idx, best_score = -1, 0.0
            for i in range(win, n - win + 1):
                mb = sum(vals[i - win : i]) / win
                ma = sum(vals[i : i + win]) / win
                sc = abs(ma - mb) / max(global_std, 0.5)
                if sc > best_score:
                    best_score, best_idx = sc, i
            if best_idx >= 0 and best_score >= 1.2:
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

    obs_tr = [min(observed_times), max(observed_times)] if observed_times else None
    return {
        "metric": metric,
        "total_samples": len(rows),
        "slot_samples": len(slot_buckets),
        "observed_time_range": obs_tr,
        "actual_time_range": actual_time_range or obs_tr,
        "total_detected_changepoints": len(all_events),
        "changepoint_count": len(events),
        "time_bucket_summary": dict(sorted(time_bucket_summary.items())),
        "changepoints": events,
        "cell_summaries": cell_summaries,
        "has_same_frame_asymmetric_changepoint": has_asymmetric,
        "cross_cell_divergences": cross_cell_divergences,
        "cross_cell_divergence_summary": cross_cell_divergence_summary,
        "config_boundaries": config_boundaries[:20],
    }


def analyze_metric_coupling(
    con: duckdb.DuckDBPyConnection,
    metric_x: str,
    metric_y: str,
    *,
    dataset_id: str | None = None,
) -> dict[str, Any]:
    """同轴计算双指标 Spearman 秩相关、Pearson 相关及方向一致性。"""
    qx, qy = sql_ident(metric_x), sql_ident(metric_y)
    where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"
    rows = con.execute(
        f"""
        SELECT radio_slot, {qx}, {qy}
        FROM v_l1_srs_valid
        WHERE ({where}) AND {qx} IS NOT NULL AND {qy} IS NOT NULL
        ORDER BY radio_slot, file_row_id
        """
    ).fetchall()
    xs = [float(r[1]) for r in rows]
    ys = [float(r[2]) for r in rows]
    n = len(xs)
    rho = spearman_corr(xs, ys)
    r_p = _pearson(xs, ys)

    strength = "insufficient_samples"
    if rho is not None:
        a = abs(rho)
        strength = "strong" if a >= 0.6 else ("moderate" if a >= 0.3 else "weak")

    return {
        "metric_x": metric_x,
        "metric_y": metric_y,
        "paired_samples": n,
        "spearman_rho": rho,
        "pearson_r": r_p,
        "coupling_strength": strength,
        "direction": "positive" if (rho is not None and rho > 0) else ("negative" if (rho is not None and rho < 0) else "flat"),
    }


_NON_METRIC_COORD_COLS = {
    "record_id",
    "file_row_id",
    "file_id",
    "dataset_id",
    "cell_key",
    "segment_id",
    "domain_id",
    "radio_slot",
    "role_arm",
    "alias_label",
    "uwTtiCnt1",
    "uwDate",
    "uwTime",
    "frmNum",
    "subFrmNum",
    "slotId",
    "symIdx",
    "crnti",
    "logicCellId",
    "l2PhyCellInst",
    "domainFlag",
    "resourceId",
    "bwpId",
    "is_filled",
    "srsSpfSwitch_is_filled",
    "spfPreSinrThd_is_filled",
    "spfPreSinr3D4DThd_is_filled",
}

_PRIORITY_PHYSICAL_METRICS = [
    "usrRsrp",
    "srsUeNiDb",
    "preSinr",
    "preSinrUeCurr",
    "taValue",
    "srsMaxTmDelay",
    "srsMaxTmDelayDiff",
    "srsDopplerFreq",
    "freqUserRbNum",
    "freqUserRbStart",
    "ueLayerNum",
    "selLayerNum",
    "compFlag",
    "resourceDtxStatus",
    "userLevelRsrp",
    "userLevelNi",
    "codeUsrSpfFlag",
    "srsSpfSwitch",
    "codeUsrSpfSw",
    "isAiranActInd",
    "spfModelType",
    "rhoHSpf",
]


def scan_co_moving_metrics(
    con: duckdb.DuckDBPyConnection,
    anchor_metric: str,
    *,
    available_cols: set[str],
    dataset_id: str | None = None,
    event_anchor: dict[str, Any] | None = None,
    scs_khz: int = 30,
    top_k: int = 8,
) -> dict[str, Any]:
    """1-to-N 全表伴随变化与联动扫描：
    在目标时间窗（或锚定事件前后短窗）内扫描所有数值观测指标，
    同时计算：
      1) 与锚点指标的同帧 Spearman 秩相关 / Pearson 相关；
      2) 若存在事件锚点（如 01:34:56 SFN 151, 18→74），计算每个指标在事件前平稳基线 vs 事件后瞬态窗的跳变幅度 (delta / z_shift)；
    并输出“显著跟随变化指标”、“保持平稳未跟随变化的关键对照指标”以及基于观测事实的物理成因假设。
    """
    sps = {15: 1000, 30: 2000, 60: 4000, 120: 8000}.get(scs_khz, 2000)

    # 查询列类型，自动筛选纯数值候选列（排除坐标/ID/填充标记/长数组列）
    desc_rows = con.execute("DESCRIBE v_l1_srs_valid").fetchall()
    numeric_cols: set[str] = set()
    for r in desc_rows:
        cname = str(r[0])
        ctype = str(r[1]).upper()
        if cname in _NON_METRIC_COORD_COLS or cname == anchor_metric or cname.endswith("_is_filled"):
            continue
        if any(t in ctype for t in ("INT", "DOUBLE", "FLOAT", "DECIMAL", "REAL", "HUGEINT", "BIGINT", "SMALLINT", "TINYINT")):
            if cname in available_cols:
                numeric_cols.add(cname)

    # 按物理核心优先级排序，最多扫描 24 列
    ordered_cands: list[str] = [c for c in _PRIORITY_PHYSICAL_METRICS if c in numeric_cols]
    ordered_cands.extend(sorted(c for c in numeric_cols if c not in ordered_cands))
    candidates = ordered_cands[:24]

    where_parts: list[str] = []
    if dataset_id:
        where_parts.append(f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'")

    # 若有事件锚点，优先限定到锚点所在小区（回退全小区）
    target_cell: str | None = None
    ev_slot: int | None = None
    if event_anchor:
        if event_anchor.get("cell_key") and "cell_key" in available_cols:
            target_cell = str(event_anchor["cell_key"])
        if event_anchor.get("radio_slot") is not None:
            ev_slot = int(event_anchor["radio_slot"])

    def _build_where(with_cell: bool) -> str:
        ps = list(where_parts)
        if with_cell and target_cell:
            ps.append(f"cell_key = '{target_cell.replace(chr(39), chr(39)*2)}'")
        return " AND ".join(ps) if ps else "TRUE"

    q_anchor = sql_ident(anchor_metric)
    base_where = _build_where(with_cell=True)
    # 若限定小区后样本太少，放宽到全小区
    n_chk = int(
        con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE ({base_where}) AND {q_anchor} IS NOT NULL").fetchone()[0]
    )
    if n_chk < 4 and target_cell:
        target_cell = None
        base_where = _build_where(with_cell=False)

    # 拉取锚点与所有候选列（按 radio_slot 排序，最多 8000 行保证毫秒级响应）
    sel_cols = ["radio_slot", f"TRY_CAST({q_anchor} AS DOUBLE) AS __anchor"] + [
        f"TRY_CAST({sql_ident(c)} AS DOUBLE) AS {sql_ident('__c_' + str(idx))}"
        for idx, c in enumerate(candidates)
    ]
    rows = con.execute(
        f"""
        SELECT {', '.join(sel_cols)}
        FROM v_l1_srs_valid
        WHERE ({base_where}) AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
        ORDER BY radio_slot, file_row_id
        LIMIT 8000
        """
    ).fetchall()

    # 若锚点事件没有明确 radio_slot 或锚点 slot 不在当前行范围内，尝试在行内定位最大跳变点作为局部中心
    slots = [int(r[0]) for r in rows]
    anchors = [float(r[1]) for r in rows]
    if ev_slot is None and len(rows) >= 6:
        best_d = 0.0
        best_s = None
        for i in range(1, len(anchors)):
            d = abs(anchors[i] - anchors[i - 1])
            if d > best_d:
                best_d = d
                best_s = slots[i]
        if best_d > 0:
            ev_slot = best_s

    # 锚点本身事件前后数值（用于 100% 核验直答）
    anchor_before: float | None = None
    anchor_after: float | None = None
    pre_win_slots = int(12 * sps)   # 事件前 12s 平稳基线
    post_win_slots = int(2 * sps)   # 事件后 2s 瞬态窗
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
            # 瞬态峰/首个事件值与后窗均兼顾：若有明确 event_anchor 的 value_after 则与首值对齐
            anchor_after = round(float(post_a[0]), 4)

    co_moving: list[dict[str, Any]] = []
    stable_refs: list[dict[str, Any]] = []

    for idx, cname in enumerate(candidates):
        xs: list[float] = []
        ys: list[float] = []
        pre_y: list[float] = []
        post_y: list[float] = []
        for r_i, r in enumerate(rows):
            yv = r[2 + idx]
            if yv is None:
                continue
            fy = float(yv)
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

        # 常数列检查：完全无变化直接归入平稳对照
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
                # 取后窗中与前基线偏离最显著的瞬态响应值（同时记录后窗中位数）
                post_med = float(statistics.median(post_y))
                post_peak = max(post_y, key=lambda v: abs(v - val_before))
                # 如果首点/峰点比中位数更贴合瞬态联动且与事件对齐，取前 3 点中最显著响应
                near_post = post_y[:4]
                near_peak = max(near_post, key=lambda v: abs(v - val_before))
                eff_after = near_peak if abs(near_peak - val_before) > abs(post_med - val_before) * 1.35 else post_med
                val_after = round(float(eff_after), 4)
                delta_ev = round(val_after - val_before, 4)
                pre_std = statistics.pstdev(pre_y) if len(pre_y) >= 2 else 0.0
                all_std = statistics.pstdev(ys) if len(ys) >= 2 else 0.0
                denom = max(pre_std, all_std * 0.25, 0.5)
                z_shift = round(abs(delta_ev) / denom, 3)

        abs_rho = abs(rho) if rho is not None else 0.0
        is_co_moving = bool(
            (y_max > y_min)
            and (
                (z_shift >= 2.0 and delta_ev is not None and abs(delta_ev) >= 1.0)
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
    # 平稳对照按核心无线指标优先级排序，突出 usrRsrp / srsUeNiDb / preSinr / freqUserRbNum 等关键排除项
    prio_rank = {m: i for i, m in enumerate(_PRIORITY_PHYSICAL_METRICS)}
    stable_refs.sort(key=lambda x: prio_rank.get(x["metric"], 999))

    # 基于观测结果归纳物理可能成因线索（仅陈述观测关联与假设方向，不越界编造确定性根因）
    co_names = {c["metric"] for c in co_moving[:top_k]}
    stable_names = {s["metric"] for s in stable_refs[:8]}
    hypothesis_clues: list[str] = []
    if anchor_metric == "taValue":
        if "srsMaxTmDelay" in co_names or "srsMaxTmDelayDiff" in co_names:
            hypothesis_clues.append("时延扩展类指标（srsMaxTmDelay/Diff）同步跳变，指向多径主径切换或反射强径突现触发的上行定时跟踪偏移")
        if "usrRsrp" in co_names or "preSinr" in co_names or "preSinrUeCurr" in co_names:
            hypothesis_clues.append("RSRP/SINR 同步变化，指向瞬时无线信道衰落/遮挡或小区重选/切换边缘导致定时估计波动")
        if "srsUeNiDb" in co_names:
            hypothesis_clues.append("底噪干扰（srsUeNiDb）同步变化，指向突发性上行强干扰劣化 SRS 信道估计并拉偏 TA")
        if "freqUserRbNum" in co_names or "freqUserRbStart" in co_names:
            hypothesis_clues.append("SRS 频域带宽/起始 RB 同步变化，需排查配置切换或窄带调度变化对定时估计的影响")
        if not co_moving:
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

    return {
        "mode": "co_moving_scan",
        "anchor_metric": anchor_metric,
        "target_cell": target_cell,
        "event_anchor": event_anchor,
        "anchor_before": anchor_before,
        "anchor_after": anchor_after,
        "paired_samples": len(rows),
        "scanned_metric_count": len(candidates),
        "co_moving_metrics": co_moving[:top_k],
        "stable_reference_metrics": stable_refs[:6],
        "hypothesis_clues": hypothesis_clues,
    }
