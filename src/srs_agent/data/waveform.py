"""时序波形 6 维特征提取、去配置边界变点扫描与双指标耦合（时滞 + Spearman 秩相关）。"""

from __future__ import annotations

from collections import Counter
import datetime as dt
import math
import re
import statistics
from typing import Any

import duckdb

from ..cancel import OperationCancelledError, get_active_cancel_token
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
    """提取 6 维正交波形特征（支持按 cell_key 分小区提取，消除多小区交错拼接产生的跨小区伪抖动）。"""
    q = sql_ident(metric)
    where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"
    cols_view = {str(r[0]) for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
    cell_sel = "CAST(cell_key AS VARCHAR)" if "cell_key" in cols_view else "'default_cell'"
    rows = con.execute(
        f"""
        SELECT {cell_sel} AS ck, radio_slot, {q}
        FROM v_l1_srs_valid
        WHERE ({where}) AND radio_slot IS NOT NULL
        ORDER BY radio_slot, file_row_id
        """
    ).fetchall()

    def _profile_pts(pts_raw: list[tuple[float, float]], total_cnt: int) -> dict[str, Any]:
        n_c = len(pts_raw)
        if n_c == 0:
            return {"sample_count": 0, "missing_ratio": 1.0}
        slots_c = [p[0] for p in pts_raw]
        vals_c = [p[1] for p in pts_raw]
        svals_c = sorted(vals_c)

        def _pct_c(p: float) -> float:
            idx = min(n_c - 1, max(0, int(round(p * (n_c - 1)))))
            return svals_c[idx]

        mean_c = sum(vals_c) / n_c
        p10_c, p25_c, p50_c, p75_c, p95_c = _pct_c(0.10), _pct_c(0.25), _pct_c(0.50), _pct_c(0.75), _pct_c(0.95)
        iqr_c = p75_c - p25_c
        diffs_c = [abs(vals_c[i] - vals_c[i - 1]) for i in range(1, n_c)]
        mad_c = sum(diffs_c) / len(diffs_c) if diffs_c else 0.0
        ms_c = sum(slots_c) / n_c
        denom_c = sum((s - ms_c) ** 2 for s in slots_c)
        slope_c = (
            (sum((s - ms_c) * (v - mean_c) for s, v in zip(slots_c, vals_c)) / denom_c) * 1000.0
            if denom_c > 1e-9
            else 0.0
        )
        spike_c = sum(1 for v in vals_c if v > p95_c or v < p10_c)
        return {
            "sample_count": n_c,
            "missing_ratio": round((total_cnt - n_c) / max(1, total_cnt), 4),
            "level_mean": round(mean_c, 4),
            "level_p50": round(p50_c, 4),
            "min": round(svals_c[0], 4),
            "max": round(svals_c[-1], 4),
            "spike_p10": round(p10_c, 4),
            "spike_p95": round(p95_c, 4),
            "spike_ratio": round(spike_c / n_c, 4),
            "drift_slope_per_1k_slot": round(slope_c, 4),
            "jitter_mean_abs_diff": round(mad_c, 4),
            "dispersion_iqr": round(iqr_c, 4),
        }

    total = len(rows)
    valid_all: list[tuple[float, float]] = []
    by_cell_pts: dict[str, list[tuple[float, float]]] = {}
    by_cell_tot: dict[str, int] = {}
    for r in rows:
        ck = str(r[0] or "default_cell")
        by_cell_tot[ck] = by_cell_tot.get(ck, 0) + 1
        if r[2] is not None:
            fv = float(r[2])
            if math.isfinite(fv):
                pt = (float(r[1]), fv)
                valid_all.append(pt)
                by_cell_pts.setdefault(ck, []).append(pt)

    if not valid_all:
        return {"metric": metric, "sample_count": 0, "missing_ratio": 1.0}

    prof_all = _profile_pts(valid_all, total)
    prof_all["metric"] = metric

    if len(by_cell_pts) >= 2:
        by_cell_out: dict[str, dict[str, Any]] = {}
        jitter_num = 0.0
        jitter_den = 0
        for ck in sorted(by_cell_pts.keys())[:10]:
            cp = _profile_pts(by_cell_pts[ck], by_cell_tot.get(ck, len(by_cell_pts[ck])))
            cp["cell_key"] = ck
            by_cell_out[ck] = cp
            if cp.get("sample_count", 0) >= 2 and cp.get("jitter_mean_abs_diff") is not None:
                w = int(cp["sample_count"]) - 1
                jitter_num += float(cp["jitter_mean_abs_diff"]) * w
                jitter_den += w
        if jitter_den > 0:
            # 用同小区内加权一阶差分取代跨小区交错伪抖动
            prof_all["jitter_mean_abs_diff"] = round(jitter_num / jitter_den, 4)
        prof_all["by_cell"] = by_cell_out

    return prof_all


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


def _metric_changepoint_floors(metric: str, vals: list[float]) -> tuple[float, float]:
    """返回 (min_abs_step, min_global_std) 物理最小台阶下限，防止平稳小区小幅高斯底噪触发伪变点。"""
    m_low = (metric or "").strip().lower()
    if m_low in {
        "srsuenidb",
        "usrrsrp",
        "presinr",
        "postsinr",
        "presinruecurr",
        "instbfsinrgain",
        "icaftercombnidb",
        "icbeforecombnidb",
        "userlevelrsrp",
        "userlevelni",
    } or m_low.startswith(
        (
            "portfreqrsrpuser",
            "freqantni",
            "srsloccellniperseg",
            "instbfsinrgain",
            "beamlevelni",
        )
    ):
        return 2.5, 0.6
    if m_low in {"tavalue", "tacmd"}:
        return 5.0, 1.0
    if m_low in {"srsmaxtmdelay"}:
        return 3.0, 0.6
    if m_low in {"schrank", "schedrank", "surank", "uelayernum", "sellayernum"}:
        return 1.0, 0.2
    if m_low.startswith("bler") or m_low in {"dlbler", "ulbler", "tb0bler", "ibler"}:
        max_v = max(vals) if vals else 0.0
        return (5.0 if max_v > 1.5 else 0.05), 0.0
    return 0.0, 0.0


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


def _check_cancel() -> None:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()


def _sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _clean_discrete_val(v: Any) -> int | float | str | None:
    if v is None:
        return None
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, (int, float)):
        if not math.isfinite(float(v)):
            return None
        if abs(float(v) - round(float(v))) < 1e-6:
            return int(round(float(v)))
        return round(float(v), 4)
    return str(v)


_NON_METRIC_COORD_COLS = {
    "record_id",
    "file_row_id",
    "file_id",
    "dataset_id",
    "cell_key",
    "segment_id",
    "domain_id",
    "radio_slot",
    "slot_in_frame",
    "scs_khz",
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
    "ue_id",
    "cell_id",
    "timestamp",
    "sfn",
    "slot",
    "subframe",
    "frame_seq",
    "logicCellId",
    "l2PhyCellInst",
    "domainFlag",
    "resourceId",
    "is_filled",
    "flow_status",
    "csv_structure_status",
    "srsSpfSwitch_is_filled",
    "spfPreSinrThd_is_filled",
    "spfPreSinr3D4DThd_is_filled",
}

# T3 物理量显式白名单：即使列名含 Id/Idx/Time 子串也属于真实无线物理/配置维度，严禁误杀
_PHYSICAL_ALLOWLIST = {
    "pdpMaxStrongPathIdx",
    "bwpId",
    "srsMaxTmDelay",
    "srsMaxTmDelayDiff",
    "ucTimeChnCorrThld",
    "timeFreqMeasSelDl",
    "timeFreqMeasSelUl",
    "srsPpdTimeDomianNiFlag",
    "taValue",
    "usrRsrp",
    "srsUeNiDb",
    "preSinr",
    "preSinrUeCurr",
    "srsDopplerFreq",
    "freqUserRbNum",
    "freqUserRbStart",
}

_NON_PHYSICAL_TLV_LEN_RE = re.compile(
    r"(?:^tlv\d*_.*|_(?:len|lenth|length|tag|slot|rsv\d*)$"
    r"|^(?:uwlenth|totallen|pdplen|rsrplen|noiselen|bestpmilen|rsv\d*)$"
    r"|(?:tlv|pkt|msg|buf|hdr|pdp|rsrp|noise|pmi|total|uw|dup\d+).*(?:len|lenth|length)$"
    r"|(?<![a-z])(?:rsv|reserve|reserved|padding|pad)\d*$)",
    re.IGNORECASE,
)
_NON_PHYSICAL_TIME_RE = re.compile(
    r"(?:updata?time|timestamp|systime|localtime|tick\d*$|subfrm|frmnum|frameid|slotid|tticnt|(?<![a-z])sfn$)",
    re.IGNORECASE,
)
_NON_PHYSICAL_ID_RE = re.compile(
    r"(?:chip.*(?:id|idx)|ueid|cellid|gnbid|usridxinchip|useridxinchip|instid|procid|taskid|coreid|crnti|(?<![a-z])rnti$)",
    re.IGNORECASE,
)
_NON_PHYSICAL_CNT_RE = re.compile(
    r"(?:(?:reset|sche|filter|rpt|report|tx|rx|msg|pkt|err|drop|buf|alloc|free|tti|frm|slot|subfrm|dup|tlv).*cnt\d*$"
    r"|seq\d*$|seqnum$|^(?:reset|filter|sche|rpt)cnt\d*$)",
    re.IGNORECASE,
)


def _catalog_is_mapped_field(catalog: Any | None, cname: str) -> bool:
    if catalog is None or not hasattr(catalog, "is_mapped_field"):
        return False
    try:
        return bool(
            catalog.is_mapped_field(cname, "l1_srs")
            or catalog.is_mapped_field(cname, "l2_537")
        )
    except TypeError:
        return bool(catalog.is_mapped_field(cname))


def _catalog_is_non_physical_field(catalog: Any | None, cname: str) -> bool:
    if catalog is None or not hasattr(catalog, "is_non_physical_field"):
        return False
    try:
        return bool(
            catalog.is_non_physical_field(cname, "l1_srs")
            or catalog.is_non_physical_field(cname, "l2_537")
        )
    except TypeError:
        return bool(catalog.is_non_physical_field(cname))


def _is_non_physical_column(cname: str, catalog: Any | None = None) -> bool:
    """多层非物理列过滤器（T3）：
    Layer 1: 系统坐标与填充标志硬黑名单；
    Layer 2: 显式物理白名单豁免（如 pdpMaxStrongPathIdx / bwpId / srsMaxTmDelay）；
    Layer 3: 动态读取 KnowledgeCatalog（识别 IDENTITY/TIME_COORD 或 [NON_PHYSICAL_METADATA]，支持外部 Code Agent 更新的 v1.yaml）；
    Layer 4: 协议 TLV/len/tag/rsv、时间戳拷贝、芯片/用户 ID 及单调调试计数器正则黑名单（保留 dbgAgcGain/postTaErr 等未映射物理列）。
    """
    if not cname or cname in _NON_METRIC_COORD_COLS or cname.endswith("_is_filled"):
        return True
    if cname in _PHYSICAL_ALLOWLIST:
        return False
    if catalog is not None:
        if _catalog_is_non_physical_field(catalog, cname):
            return True
        if _catalog_is_mapped_field(catalog, cname):
            return False
    if (
        _NON_PHYSICAL_TLV_LEN_RE.search(cname)
        or _NON_PHYSICAL_TIME_RE.search(cname)
        or _NON_PHYSICAL_ID_RE.search(cname)
        or _NON_PHYSICAL_CNT_RE.search(cname)
    ):
        return True
    return False


def _is_monotonic_clock_or_counter(ys: list[float]) -> bool:
    """统计兜底过滤：识别未命名规范的单调递增时钟/帧号/递增计数器列（防进入伴随物理因果链）。"""
    n = len(ys)
    if n < 12:
        return False
    n_dist = len(set(ys))
    if n_dist < max(6, int(0.40 * n)):
        return False
    sample_check = ys[: min(30, n)]
    if not all(abs(v - round(v)) < 1e-6 for v in sample_check):
        return False
    diffs = [ys[i] - ys[i - 1] for i in range(1, n)]
    non_dec = sum(1 for d in diffs if d >= 0.0)
    pos = sum(1 for d in diffs if d > 0.0)
    span = ys[-1] - ys[0]
    return (non_dec / len(diffs) >= 0.96) and (pos / len(diffs) >= 0.30) and (span >= max(10.0, 0.5 * n))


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
    "srsPathLoss",
    "srsPower",
    "ueTxPower",
    "bwpId",
    "bwpReConfigFlag",
    "codeUsrSpfFlag",
    "ueLayerNum",
    "srsAntNum",
    "selLayerNum",
    "compFlag",
    "resourceDtxStatus",
    "userLevelRsrp",
    "userLevelNi",
    "srsSpfSwitch",
    "codeUsrSpfSw",
    "isAiranActInd",
    "spfModelType",
    "rhoHSpf",
]

_DISCRETE_NAME_RE = re.compile(
    r"(flag|mode|cfg|config|state|switch|reconfig|bwpid|layernum|antnum|algind|gaincalc|enflag|sw$)",
    re.IGNORECASE,
)

_DISCRETE_EXPLICIT_COLS = {
    "bwpId",
    "bwpReConfigFlag",
    "codeUsrSpfFlag",
    "ueLayerNum",
    "srsAntNum",
    "selLayerNum",
    "compFlag",
    "resourceDtxStatus",
    "srsSpfSwitch",
    "codeUsrSpfSw",
    "isAiranActInd",
    "spfModelType",
    "postSinrIrcFlag",
    "bfGainAlgInd",
    "isBfGainCalc",
    "spfFreqEnFlag",
    "spfFreqCdtEnFlag",
}

_FLAT_ARRAY_COL_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\[(\d+)\]$")
_PRIORITY_ARRAY_FAMILIES = [
    "cheReliaRho",
    "instBfSinrGain",
    "postSinrPerUe",
    "portFreqRsrpUser",
    "isRsrp",
    "freqAntNi",
]
_NUMERIC_TYPE_TOKENS = (
    "INT",
    "DOUBLE",
    "FLOAT",
    "DECIMAL",
    "REAL",
    "HUGEINT",
    "BIGINT",
    "SMALLINT",
    "TINYINT",
    "BOOL",
)


def _is_numeric_duckdb_type(ctype: str) -> bool:
    u = ctype.upper()
    if "[" in u or "LIST" in u or "ARRAY" in u or "STRUCT" in u or "MAP" in u:
        return False
    return any(tok in u for tok in _NUMERIC_TYPE_TOKENS)


def _aggregate_frame_medians(
    slots: list[int],
    vals: list[float | None],
    slots_per_frame: int,
) -> dict[int, float]:
    buckets: dict[int, list[float]] = {}
    for sl, v in zip(slots, vals):
        if v is None or not math.isfinite(v):
            continue
        f = int(sl) // slots_per_frame
        buckets.setdefault(f, []).append(float(v))
    return {f: float(statistics.median(vs)) for f, vs in buckets.items() if vs}


def _prescreen_numeric_columns(
    con: duckdb.DuckDBPyConnection,
    numeric_cols: list[str],
    *,
    anchor_metric: str,
    base_where: str,
    ev_slot: int | None,
    pre_lo: int | None,
    post_hi: int | None,
    chunk_size: int = 50,
) -> dict[str, dict[str, Any]]:
    """DuckDB 单遍（分块防 SQL 表达式过深）全列预筛：不截断候选列，动态识别活跃连续列与低基数离散列。"""
    q_anchor = sql_ident(anchor_metric)
    stats: dict[str, dict[str, Any]] = {}
    if not numeric_cols:
        return stats

    has_ev = ev_slot is not None and pre_lo is not None and post_hi is not None
    pre_cond = f"radio_slot >= {int(pre_lo)} AND radio_slot < {int(ev_slot)}" if has_ev else "FALSE"
    post_cond = f"radio_slot >= {int(ev_slot)} AND radio_slot <= {int(post_hi)}" if has_ev else "FALSE"

    for start in range(0, len(numeric_cols), chunk_size):
        _check_cancel()
        chunk = numeric_cols[start : start + chunk_size]
        exprs: list[str] = []
        for idx, col in enumerate(chunk):
            qc = f"TRY_CAST({sql_ident(col)} AS DOUBLE)"
            p = f"c{idx}"
            exprs.extend(
                [
                    f"COUNT({qc}) AS {p}_n",
                    f"MIN({qc}) AS {p}_min",
                    f"MAX({qc}) AS {p}_max",
                    f"COUNT(DISTINCT {qc}) AS {p}_nd",
                    f"STDDEV_POP({qc}) AS {p}_std",
                    f"CORR({qc}, TRY_CAST({q_anchor} AS DOUBLE)) AS {p}_corr",
                ]
            )
            if has_ev:
                exprs.extend(
                    [
                        f"AVG({qc}) FILTER (WHERE {pre_cond}) AS {p}_pre_avg",
                        f"STDDEV_POP({qc}) FILTER (WHERE {pre_cond}) AS {p}_pre_std",
                        f"AVG({qc}) FILTER (WHERE {post_cond}) AS {p}_post_avg",
                        f"MIN({qc}) FILTER (WHERE {post_cond}) AS {p}_post_min",
                        f"MAX({qc}) FILTER (WHERE {post_cond}) AS {p}_post_max",
                    ]
                )

        row = con.execute(
            f"""
            SELECT {", ".join(exprs)}
            FROM v_l1_srs_valid
            WHERE ({base_where}) AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
            """
        ).fetchone()
        if row is None:
            continue

        stride = 11 if has_ev else 6
        for idx, col in enumerate(chunk):
            off = idx * stride
            n_valid = int(row[off] or 0)
            c_min = float(row[off + 1]) if row[off + 1] is not None and math.isfinite(float(row[off + 1])) else None
            c_max = float(row[off + 2]) if row[off + 2] is not None and math.isfinite(float(row[off + 2])) else None
            n_dist = int(row[off + 3] or 0)
            all_std = float(row[off + 4]) if row[off + 4] is not None and math.isfinite(float(row[off + 4])) else 0.0
            corr_raw = row[off + 5]
            corr_val = float(corr_raw) if corr_raw is not None and math.isfinite(float(corr_raw)) else 0.0

            pre_avg = pre_std = post_avg = post_min = post_max = None
            z_pre = 0.0
            if has_ev:
                pre_avg = float(row[off + 6]) if row[off + 6] is not None and math.isfinite(float(row[off + 6])) else None
                pre_std = float(row[off + 7]) if row[off + 7] is not None and math.isfinite(float(row[off + 7])) else 0.0
                post_avg = float(row[off + 8]) if row[off + 8] is not None and math.isfinite(float(row[off + 8])) else None
                post_min = float(row[off + 9]) if row[off + 9] is not None and math.isfinite(float(row[off + 9])) else None
                post_max = float(row[off + 10]) if row[off + 10] is not None and math.isfinite(float(row[off + 10])) else None
                if pre_avg is not None and post_avg is not None:
                    span = (c_max - c_min) if (c_min is not None and c_max is not None) else 0.0
                    min_floor = 0.05 if (0.0 < span <= 2.0) else 0.5
                    denom = max(pre_std or 0.0, all_std * 0.25, min_floor)
                    avg_shift = abs(post_avg - pre_avg)
                    peak_shift = 0.0
                    if post_min is not None and post_max is not None:
                        peak_shift = max(abs(post_max - pre_avg), abs(post_min - pre_avg))
                    z_pre = max(avg_shift, 0.7 * peak_shift) / denom

            score = z_pre * 1.2 + abs(corr_val) * 3.0
            stats[col] = {
                "n_valid": n_valid,
                "c_min": c_min,
                "c_max": c_max,
                "n_distinct": n_dist,
                "all_std": all_std,
                "corr_val": corr_val,
                "pre_avg": pre_avg,
                "pre_std": pre_std,
                "post_avg": post_avg,
                "z_pre": round(z_pre, 4),
                "prescreen_score": round(score, 4),
            }
    return stats


def _autodetect_target_cell(
    con: duckdb.DuckDBPyConnection,
    anchor_metric: str,
    *,
    ds_where: str,
) -> str | None:
    """当未显式指定目标小区且存在多小区时，自动选择锚点指标变化幅度最显著的小区作为 target_cell。"""
    q_anchor = sql_ident(anchor_metric)
    rows = con.execute(
        f"""
        SELECT cell_key,
               COUNT(*) AS cnt,
               MIN(TRY_CAST({q_anchor} AS DOUBLE)) AS min_v,
               MAX(TRY_CAST({q_anchor} AS DOUBLE)) AS max_v,
               STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS std_v
        FROM v_l1_srs_valid
        WHERE ({ds_where}) AND cell_key IS NOT NULL AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
        GROUP BY cell_key
        HAVING COUNT(*) >= 4
        ORDER BY cell_key
        """
    ).fetchall()
    if not rows:
        return None
    if len(rows) == 1:
        return str(rows[0][0])

    ranked: list[tuple[float, float, int, str]] = []
    for r in rows:
        ck = str(r[0])
        cnt = int(r[1] or 0)
        mn = float(r[2]) if r[2] is not None else 0.0
        mx = float(r[3]) if r[3] is not None else 0.0
        sd = float(r[4]) if r[4] is not None and math.isfinite(float(r[4])) else 0.0
        ranked.append((mx - mn, sd, cnt, ck))
    ranked.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
    return ranked[0][3]


def _autodetect_peer_cell(
    con: duckdb.DuckDBPyConnection,
    anchor_metric: str,
    *,
    target_cell: str,
    ds_where: str,
    ev_slot: int | None,
    pre_lo: int | None,
    post_hi: int | None,
) -> str | None:
    """在同一时间窗内自动检出与 target_cell 共活跃且主指标相对平稳的对照小区 peer_cell。"""
    q_anchor = sql_ident(anchor_metric)
    has_ev = ev_slot is not None and pre_lo is not None and post_hi is not None
    t_lit = _sql_str(target_cell)

    if has_ev:
        rows = con.execute(
            f"""
            SELECT cell_key,
                   COUNT(*) AS cnt,
                   AVG(TRY_CAST({q_anchor} AS DOUBLE)) FILTER (WHERE radio_slot >= {int(pre_lo)} AND radio_slot < {int(ev_slot)}) AS pre_avg,
                   AVG(TRY_CAST({q_anchor} AS DOUBLE)) FILTER (WHERE radio_slot >= {int(ev_slot)} AND radio_slot <= {int(post_hi)}) AS post_avg,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) FILTER (WHERE radio_slot >= {int(ev_slot)} AND radio_slot <= {int(post_hi)}) AS post_std,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS all_std
            FROM v_l1_srs_valid
            WHERE ({ds_where}) AND cell_key IS NOT NULL AND cell_key != {t_lit}
              AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
            GROUP BY cell_key
            HAVING COUNT(*) >= 4
            """
        ).fetchall()
    else:
        rows = con.execute(
            f"""
            SELECT cell_key,
                   COUNT(*) AS cnt,
                   NULL AS pre_avg,
                   NULL AS post_avg,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS post_std,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS all_std
            FROM v_l1_srs_valid
            WHERE ({ds_where}) AND cell_key IS NOT NULL AND cell_key != {t_lit}
              AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
            GROUP BY cell_key
            HAVING COUNT(*) >= 4
            """
        ).fetchall()

    if not rows:
        return None

    best_cell: str | None = None
    best_key: tuple[float, int, str] | None = None
    for r in rows:
        ck = str(r[0])
        cnt = int(r[1] or 0)
        pre_a = float(r[2]) if r[2] is not None and math.isfinite(float(r[2])) else None
        post_a = float(r[3]) if r[3] is not None and math.isfinite(float(r[3])) else None
        p_std = float(r[4]) if r[4] is not None and math.isfinite(float(r[4])) else None
        a_std = float(r[5]) if r[5] is not None and math.isfinite(float(r[5])) else 0.0
        jump_mag = abs(post_a - pre_a) if (pre_a is not None and post_a is not None) else 0.0
        instability = jump_mag + (p_std if p_std is not None else a_std)
        # 越小越平稳；同平稳度优先样本数更多者
        cand_key = (instability, -cnt, ck)
        if best_key is None or cand_key < best_key:
            best_key = cand_key
            best_cell = ck
    return best_cell


def _detect_discrete_flips(
    con: duckdb.DuckDBPyConnection,
    *,
    candidates: list[str],
    prescreen: dict[str, dict[str, Any]],
    rows: list[tuple[Any, ...]],
    slots: list[int],
    slots_per_frame: int,
    ev_slot: int | None,
    ev_frame_seq: int | None,
    pre_win_slots: int,
    post_win_slots: int,
    avail_set: set[str],
    base_where: str,
) -> list[dict[str, Any]]:
    """扫描低基数/标志位/配置类列（含 crnti 瞬态检查），检测事件前后分布与模态翻转。"""
    if ev_slot is None or ev_frame_seq is None or not rows:
        return []

    cand_idx_map = {c: idx for idx, c in enumerate(candidates)}
    discrete_cols: list[tuple[str, bool]] = []  # (col_name, is_explicit_config_flag)
    seen: set[str] = set()

    for c in candidates:
        is_named_flag = bool(c in _DISCRETE_EXPLICIT_COLS or _DISCRETE_NAME_RE.search(c))
        nd = int((prescreen.get(c) or {}).get("n_distinct") or 0)
        n_val = int((prescreen.get(c) or {}).get("n_valid") or 0)
        if is_named_flag:
            discrete_cols.append((c, True))
            seen.add(c)
        elif 2 <= nd <= 12 and n_val >= 6:
            # 检查是否整数化/低基数状态列，避免误把极短连续小数列归类为离散翻转
            idx = cand_idx_map[c]
            sample_vals = [float(r[2 + idx]) for r in rows[:40] if r[2 + idx] is not None]
            if sample_vals and (
                all(abs(v - round(v)) < 1e-6 for v in sample_vals)
                or (n_val >= 16 and nd <= 8)
            ):
                discrete_cols.append((c, False))
                seen.add(c)

    def _eval_series(col_name: str, sl_vals: list[tuple[int, Any]], keep_if_unflipped: bool) -> dict[str, Any] | None:
        if len(sl_vals) < 4:
            return None
        pre_vals = [v for sl, v in sl_vals if ev_slot - pre_win_slots <= sl < ev_slot]
        post_vals = [v for sl, v in sl_vals if ev_slot <= sl <= ev_slot + post_win_slots]
        if not pre_vals:
            pre_vals = [v for sl, v in sl_vals if sl < ev_slot][-8:]
        if not post_vals:
            post_vals = [v for sl, v in sl_vals if sl >= ev_slot][:8]
        if not pre_vals or not post_vals:
            return None

        pre_cnt = Counter(pre_vals)
        post_cnt = Counter(post_vals)
        pre_mode, pre_mode_n = pre_cnt.most_common(1)[0]
        post_mode, post_mode_n = post_cnt.most_common(1)[0]
        pre_top_rate = round(pre_mode_n / len(pre_vals), 4)
        post_top_rate = round(post_mode_n / len(post_vals), 4)
        post_pre_mode_rate = post_cnt.get(pre_mode, 0) / len(post_vals)

        # 按帧聚合用于精确定位首次翻转帧
        frame_first_non_pre: int | None = None
        frame_near_pulse: int | None = None
        for sl, v in sl_vals:
            f_seq = int(sl) // slots_per_frame
            if v != pre_mode:
                if ev_frame_seq - 40 <= f_seq <= ev_frame_seq + 40 and frame_first_non_pre is None:
                    frame_first_non_pre = f_seq
                if ev_frame_seq - 15 <= f_seq <= ev_frame_seq + 15 and frame_near_pulse is None:
                    frame_near_pulse = f_seq

        mode_changed = pre_mode != post_mode
        rate_dropped = (pre_top_rate - post_pre_mode_rate) >= 0.20
        near_pulse = (pre_top_rate >= 0.90) and (frame_near_pulse is not None)
        flipped = bool(mode_changed or rate_dropped or near_pulse)

        if not flipped and not keep_if_unflipped:
            return None

        first_flip_frame: int | None = None
        lead_frames: int | None = None
        if flipped:
            first_flip_frame = frame_first_non_pre if (mode_changed or rate_dropped) else frame_near_pulse
            if first_flip_frame is None:
                for sl, v in sl_vals:
                    if v != pre_mode:
                        first_flip_frame = int(sl) // slots_per_frame
                        break
            if first_flip_frame is not None:
                lead_frames = int(ev_frame_seq - first_flip_frame)

        return {
            "metric": col_name,
            "pre_mode": pre_mode,
            "post_mode": post_mode,
            "pre_top_rate": pre_top_rate,
            "post_top_rate": post_top_rate,
            "flipped": flipped,
            "first_flip_frame_seq": first_flip_frame,
            "lead_frames": lead_frames,
        }

    flips: list[dict[str, Any]] = []
    for cname, is_explicit in discrete_cols:
        idx = cand_idx_map[cname]
        sl_vals = [
            (slots[i], _clean_discrete_val(rows[i][2 + idx]))
            for i in range(len(rows))
            if rows[i][2 + idx] is not None
        ]
        sl_vals = [(sl, v) for sl, v in sl_vals if v is not None]
        item = _eval_series(cname, sl_vals, keep_if_unflipped=is_explicit)
        if item is not None:
            flips.append(item)

    # 额外检查 crnti 重接入/切换翻转（不纳入连续伴随指标，仅服务于离散/重接入排查）
    if "crnti" in avail_set and "crnti" not in seen:
        try:
            crows = con.execute(
                f"""
                SELECT radio_slot, crnti
                FROM v_l1_srs_valid
                WHERE ({base_where}) AND radio_slot IS NOT NULL AND crnti IS NOT NULL
                ORDER BY radio_slot, file_row_id
                LIMIT 4000
                """
            ).fetchall()
            c_vals = [(int(r[0]), _clean_discrete_val(r[1])) for r in crows if r[1] is not None]
            c_vals = [(sl, v) for sl, v in c_vals if v is not None]
            c_item = _eval_series("crnti", c_vals, keep_if_unflipped=True)
            if c_item is not None:
                # T3 身份脱敏：保留 flipped/pre_top_rate/post_top_rate/lead_frames 供 H6 假说评估，屏蔽原始临时标识防泄露
                c_item["pre_mode"] = "[REDACTED_ID]" if c_item.get("pre_mode") is not None else None
                c_item["post_mode"] = "[REDACTED_ID]" if c_item.get("post_mode") is not None else None
                c_item["identity_redacted"] = True
                flips.append(c_item)
        except OperationCancelledError:
            raise
        except Exception:
            pass

    prio = {m: i for i, m in enumerate(["bwpReConfigFlag", "bwpId", "codeUsrSpfFlag", "ueLayerNum", "srsAntNum", "crnti"])}
    flips.sort(
        key=lambda x: (
            0 if x["flipped"] else 1,
            abs(x["lead_frames"]) if x["lead_frames"] is not None else 9999,
            prio.get(x["metric"], 99),
            x["metric"],
        )
    )
    return flips[:16]


def _compute_did_comparison(
    con: duckdb.DuckDBPyConnection,
    *,
    did_metrics: list[str],
    target_cell: str,
    peer_cell: str,
    ds_where: str,
    target_rows: list[tuple[Any, ...]],
    target_slots: list[int],
    cand_idx_map: dict[str, int],
    slots_per_frame: int,
    ev_slot: int | None,
    pre_win_slots: int,
    post_win_slots: int,
) -> tuple[list[dict[str, Any]], dict[str, dict[int, float]]]:
    """双小区差分对照 (Difference-in-Differences)，区分 cell_exclusive_jump / common_drift_threshold_gap / common_drift_no_gap。"""
    if not did_metrics or ev_slot is None:
        return [], {}

    _check_cancel()
    p_lit = _sql_str(peer_cell)
    sel_cols = ["radio_slot"] + [
        f"TRY_CAST({sql_ident(c)} AS DOUBLE) AS {sql_ident('__p_' + str(i))}"
        for i, c in enumerate(did_metrics)
    ]
    peer_rows = con.execute(
        f"""
        SELECT {", ".join(sel_cols)}
        FROM v_l1_srs_valid
        WHERE ({ds_where}) AND cell_key = {p_lit} AND radio_slot IS NOT NULL
        ORDER BY radio_slot, file_row_id
        LIMIT 8000
        """
    ).fetchall()
    if not peer_rows:
        return [], {}

    peer_slots = [int(r[0]) for r in peer_rows]
    peer_frame_series: dict[str, dict[int, float]] = {}
    did_items: list[dict[str, Any]] = []

    for p_idx, m in enumerate(did_metrics):
        t_idx = cand_idx_map.get(m)
        if t_idx is None:
            continue

        t_pre: list[float] = []
        t_post: list[float] = []
        t_all: list[float] = []
        for i, r in enumerate(target_rows):
            v = r[2 + t_idx]
            if v is None:
                continue
            fv = float(v)
            if not math.isfinite(fv):
                continue
            t_all.append(fv)
            sl = target_slots[i]
            if ev_slot - pre_win_slots <= sl < ev_slot:
                t_pre.append(fv)
            elif ev_slot <= sl <= ev_slot + post_win_slots:
                t_post.append(fv)
        if not t_pre:
            t_pre = [float(target_rows[i][2 + t_idx]) for i in range(len(target_rows)) if target_slots[i] < ev_slot and target_rows[i][2 + t_idx] is not None][-8:]
        if not t_post:
            t_post = [float(target_rows[i][2 + t_idx]) for i in range(len(target_rows)) if target_slots[i] >= ev_slot and target_rows[i][2 + t_idx] is not None][:8]

        p_pre: list[float] = []
        p_post: list[float] = []
        p_all: list[float] = []
        p_vals_raw: list[float | None] = []
        for i, r in enumerate(peer_rows):
            v = r[1 + p_idx]
            if v is None or not math.isfinite(float(v)):
                p_vals_raw.append(None)
                continue
            fv = float(v)
            p_vals_raw.append(fv)
            p_all.append(fv)
            sl = peer_slots[i]
            if ev_slot - pre_win_slots <= sl < ev_slot:
                p_pre.append(fv)
            elif ev_slot <= sl <= ev_slot + post_win_slots:
                p_post.append(fv)
        if not p_pre:
            p_pre = [float(peer_rows[i][1 + p_idx]) for i in range(len(peer_rows)) if peer_slots[i] < ev_slot and peer_rows[i][1 + p_idx] is not None][-8:]
        if not p_post:
            p_post = [float(peer_rows[i][1 + p_idx]) for i in range(len(peer_rows)) if peer_slots[i] >= ev_slot and peer_rows[i][1 + p_idx] is not None][:8]

        peer_frame_series[m] = _aggregate_frame_medians(peer_slots, p_vals_raw, slots_per_frame)

        if not t_pre or not t_post or not p_pre or not p_post:
            continue

        t_pre_v = float(statistics.median(t_pre))
        p_pre_v = float(statistics.median(p_pre))
        t_post_med = float(statistics.median(t_post))
        p_post_med = float(statistics.median(p_post))

        # 兼顾瞬态尖峰与平台阶跃：若目标小区后窗前段存在更显著瞬态响应，双小区同口径取近窗极值
        t_near = t_post[:4]
        t_near_peak = max(t_near, key=lambda x: abs(x - t_pre_v))
        use_near = abs(t_near_peak - t_pre_v) > abs(t_post_med - t_pre_v) * 1.35
        if use_near:
            t_post_v = float(t_near_peak)
            p_near = p_post[:4]
            p_post_v = float(max(p_near, key=lambda x: abs(x - p_pre_v)))
        else:
            t_post_v = t_post_med
            p_post_v = p_post_med

        t_delta = t_post_v - t_pre_v
        p_delta = p_post_v - p_pre_v
        did_delta = t_delta - p_delta
        pre_gap = t_pre_v - p_pre_v
        post_gap = t_post_v - p_post_v

        pooled = t_all + p_all
        pooled_std = statistics.pstdev(pooled) if len(pooled) >= 2 else 0.0
        scale = max(abs(t_pre_v), abs(p_pre_v), 1.0)
        small_scale = (max(pooled) - min(pooled)) <= 2.0 and scale <= 2.0
        min_move = max(0.05 if small_scale else 0.5, 0.25 * pooled_std)
        gap_thr = max(0.10 if small_scale else 1.5, 0.35 * pooled_std)

        same_dir = (t_delta * p_delta) > 0
        if abs(t_delta) >= min_move and (
            (not same_dir)
            or abs(p_delta) <= 0.35 * abs(t_delta)
            or (abs(did_delta) >= 0.65 * abs(t_delta) and abs(t_delta) >= 2.0 * max(abs(p_delta), 1e-6))
        ):
            pattern = "cell_exclusive_jump"
        elif same_dir and abs(t_delta) >= min_move and abs(p_delta) >= 0.35 * abs(t_delta) and (
            abs(pre_gap) >= gap_thr or abs(post_gap) >= gap_thr
        ):
            pattern = "common_drift_threshold_gap"
        elif (abs(pre_gap) >= gap_thr or abs(post_gap) >= gap_thr) and (
            abs(t_delta) >= 0.5 * min_move and abs(p_delta) >= 0.5 * min_move and same_dir
        ):
            pattern = "common_drift_threshold_gap"
        else:
            pattern = "common_drift_no_gap"

        did_items.append(
            {
                "metric": m,
                "target_cell": target_cell,
                "peer_cell": peer_cell,
                "target_pre": round(t_pre_v, 4),
                "target_post": round(t_post_v, 4),
                "target_delta": round(t_delta, 4),
                "peer_pre": round(p_pre_v, 4),
                "peer_post": round(p_post_v, 4),
                "peer_delta": round(p_delta, 4),
                "did_delta": round(did_delta, 4),
                "pre_gap": round(pre_gap, 4),
                "post_gap": round(post_gap, 4),
                "did_pattern": pattern,
            }
        )

    pat_rank = {"cell_exclusive_jump": 0, "common_drift_threshold_gap": 1, "common_drift_no_gap": 2}
    did_items.sort(
        key=lambda x: (
            pat_rank.get(x["did_pattern"], 9),
            -(abs(x["did_delta"]) + max(abs(x["pre_gap"]), abs(x["post_gap"])) + abs(x["target_delta"])),
        )
    )
    return did_items, peer_frame_series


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


def _scan_array_metric_changes(
    con: duckdb.DuckDBPyConnection,
    *,
    target_cell: str | None,
    peer_cell: str | None,
    ds_where: str,
    ev_slot: int | None,
    pre_lo: int | None,
    post_hi: int | None,
    avail_set: set[str],
    focus_arrays: list[str] | None = None,
) -> list[dict[str, Any]]:
    """数组族事件前后切片对比：同时兼容 v_l1_srs_arrays（宽表 LIST 列 / 长表 metric_name）及主表扁平数组列 family[idx]。"""
    if ev_slot is None or pre_lo is None or post_hi is None:
        return []

    _check_cancel()
    focus_set = {f.strip() for f in (focus_arrays or []) if f and f.strip()}
    results: list[dict[str, Any]] = []
    seen_families: set[str] = set()

    cells_filter = [c for c in (target_cell, peer_cell) if c]
    cell_in_sql = ", ".join(_sql_str(c) for c in cells_filter)
    cell_cond = f"m.cell_key IN ({cell_in_sql})" if cells_filter else "TRUE"
    win_cond = f"m.radio_slot >= {int(pre_lo)} AND m.radio_slot <= {int(post_hi)}"

    # 1. 检查 v_l1_srs_arrays 是否存在
    arr_desc: list[tuple[Any, ...]] = []
    try:
        arr_desc = con.execute("DESCRIBE v_l1_srs_arrays").fetchall()
    except OperationCancelledError:
        raise
    except Exception:
        arr_desc = []

    if arr_desc:
        arr_cols = {str(r[0]): str(r[1]).upper() for r in arr_desc}
        # 形态 A：长表 (metric_name, element_idx/idx, val/value)
        if "metric_name" in arr_cols:
            val_col = next((c for c in ("val", "value", "metric_value", "elem_val") if c in arr_cols), None)
            idx_col = next((c for c in ("elem_idx", "element_idx", "idx", "element_index") if c in arr_cols), None)
            if val_col is not None:
                has_cell = "cell_key" in arr_cols
                has_slot = "radio_slot" in arr_cols
                if has_cell and has_slot:
                    from_sql = "v_l1_srs_arrays a"
                    c_expr = "a.cell_key"
                    s_expr = "a.radio_slot"
                    c_where = f"a.cell_key IN ({cell_in_sql})" if cells_filter else "TRUE"
                    w_where = f"a.radio_slot >= {int(pre_lo)} AND a.radio_slot <= {int(post_hi)}"
                elif "record_id" in arr_cols:
                    from_sql = "v_l1_srs_valid m JOIN v_l1_srs_arrays a USING (record_id)"
                    c_expr = "m.cell_key"
                    s_expr = "m.radio_slot"
                    c_where = cell_cond
                    w_where = win_cond
                else:
                    from_sql = ""
                    c_expr = s_expr = c_where = w_where = ""

                if from_sql:
                    idx_expr = f"CAST(a.{sql_ident(idx_col)} AS INTEGER)" if idx_col else "0"
                    q_val = f"TRY_CAST(a.{sql_ident(val_col)} AS DOUBLE)"
                    try:
                        qrows = con.execute(
                            f"""
                            SELECT a.metric_name,
                                   {c_expr} AS ck,
                                   CASE WHEN {s_expr} < {int(ev_slot)} THEN 'pre' ELSE 'post' END AS phase,
                                   {idx_expr} AS e_idx,
                                   AVG({q_val}) AS avg_v,
                                   STDDEV_POP({q_val}) AS std_v,
                                   COUNT({q_val}) AS cnt
                            FROM {from_sql}
                            WHERE ({c_where}) AND ({w_where})
                              AND {q_val} IS NOT NULL
                              AND {q_val} NOT IN (-32768.0, 32767.0, 65535.0)
                            GROUP BY a.metric_name, ck, phase, e_idx
                            """
                        ).fetchall()
                        by_fam: dict[str, list[tuple[Any, ...]]] = {}
                        for qr in qrows:
                            by_fam.setdefault(str(qr[0]), []).append(qr[1:])
                        for fam, frows in by_fam.items():
                            item = _build_array_change_item(
                                fam,
                                frows,
                                source="v_l1_srs_arrays",
                                target_cell=target_cell,
                                peer_cell=peer_cell,
                            )
                            if item is not None:
                                results.append(item)
                                seen_families.add(fam)
                    except OperationCancelledError:
                        raise
                    except Exception:
                        pass
        else:
            # 形态 B：生产 ETL 宽表 (record_id, dataset_id, ..., <family> FLOAT[]/DOUBLE[]/LIST)
            list_cols = [
                cname
                for cname, ctype in arr_cols.items()
                if cname not in ("record_id", "dataset_id", "file_id", "file_row_id")
                and ("[" in ctype or "LIST" in ctype or "ARRAY" in ctype)
            ]
            # 优先扫描 focus_arrays + 高优先级物理数组族，其余按名称扫描（上限 16 族）
            ordered_arr = [c for c in list_cols if c in focus_set]
            ordered_arr.extend(c for c in _PRIORITY_ARRAY_FAMILIES if c in list_cols and c not in ordered_arr)
            ordered_arr.extend(c for c in sorted(list_cols) if c not in ordered_arr)

            for ac in ordered_arr[:16]:
                _check_cancel()
                q_ac = sql_ident(ac)
                try:
                    qrows = con.execute(
                        f"""
                        WITH exploded AS (
                            SELECT m.cell_key AS ck,
                                   CASE WHEN m.radio_slot < {int(ev_slot)} THEN 'pre' ELSE 'post' END AS phase,
                                   UNNEST(a.{q_ac}) AS val,
                                   UNNEST(range(0, len(a.{q_ac}))) AS e_idx
                            FROM v_l1_srs_valid m
                            JOIN v_l1_srs_arrays a USING (record_id)
                            WHERE ({ds_where.replace('dataset_id', 'm.dataset_id')})
                              AND ({cell_cond}) AND ({win_cond})
                              AND a.{q_ac} IS NOT NULL AND len(a.{q_ac}) > 0
                        )
                        SELECT ck, phase, e_idx,
                               AVG(TRY_CAST(val AS DOUBLE)) AS avg_v,
                               STDDEV_POP(TRY_CAST(val AS DOUBLE)) AS std_v,
                               COUNT(val) AS cnt
                        FROM exploded
                        WHERE val IS NOT NULL
                          AND TRY_CAST(val AS DOUBLE) NOT IN (-32768.0, 32767.0, 65535.0)
                        GROUP BY ck, phase, e_idx
                        """
                    ).fetchall()
                    item = _build_array_change_item(
                        ac,
                        qrows,
                        source="v_l1_srs_arrays",
                        target_cell=target_cell,
                        peer_cell=peer_cell,
                    )
                    if item is not None:
                        results.append(item)
                        seen_families.add(ac)
                except OperationCancelledError:
                    raise
                except Exception:
                    continue

    # 2. 补充检查主表扁平短数组列（如 cheReliaRho[0..1], instBfSinrGain[0..1], portFreqRsrpUser[0..3]）
    flat_fams: dict[str, list[tuple[int, str]]] = {}
    for col in avail_set:
        m_flat = _FLAT_ARRAY_COL_RE.match(col)
        if not m_flat:
            continue
        fam, idx_s = m_flat.group(1), int(m_flat.group(2))
        if fam in seen_families:
            continue
        flat_fams.setdefault(fam, []).append((idx_s, col))

    ordered_flat = [f for f in flat_fams if f in focus_set]
    ordered_flat.extend(f for f in _PRIORITY_ARRAY_FAMILIES if f in flat_fams and f not in ordered_flat)
    ordered_flat.extend(f for f in sorted(flat_fams) if f not in ordered_flat)

    for fam in ordered_flat[:10]:
        _check_cancel()
        members = sorted(flat_fams[fam], key=lambda x: x[0])[:16]
        if not members:
            continue
        union_parts = []
        for e_idx, col_name in members:
            qc = f"TRY_CAST(m.{sql_ident(col_name)} AS DOUBLE)"
            union_parts.append(
                f"SELECT m.cell_key AS ck, "
                f"CASE WHEN m.radio_slot < {int(ev_slot)} THEN 'pre' ELSE 'post' END AS phase, "
                f"{int(e_idx)} AS e_idx, {qc} AS val "
                f"FROM v_l1_srs_valid m "
                f"WHERE ({ds_where.replace('dataset_id', 'm.dataset_id')}) AND ({cell_cond}) AND ({win_cond}) "
                f"AND {qc} IS NOT NULL AND {qc} NOT IN (-32768.0, 32767.0, 65535.0)"
            )
        try:
            qrows = con.execute(
                f"""
                WITH u AS ({' UNION ALL '.join(union_parts)})
                SELECT ck, phase, e_idx, AVG(val) AS avg_v, STDDEV_POP(val) AS std_v, COUNT(val) AS cnt
                FROM u
                GROUP BY ck, phase, e_idx
                """
            ).fetchall()
            item = _build_array_change_item(
                fam,
                qrows,
                source="v_l1_srs_valid_flat",
                target_cell=target_cell,
                peer_cell=peer_cell,
            )
            if item is not None:
                results.append(item)
                seen_families.add(fam)
        except OperationCancelledError:
            raise
        except Exception:
            continue

    results.sort(
        key=lambda x: (
            0 if x["metric_name"] in focus_set else 1,
            -x["z_shift"],
            -(abs(x["did_delta"]) if x["did_delta"] is not None else abs(x["target_delta"] or 0.0)),
        )
    )
    return results[:10]


def _build_array_change_item(
    metric_name: str,
    qrows: list[tuple[Any, ...]],
    *,
    source: str,
    target_cell: str | None,
    peer_cell: str | None,
) -> dict[str, Any] | None:
    if not qrows:
        return None
    # qrows: (ck, phase, e_idx, avg_v, std_v, cnt)
    by_cell_elem: dict[tuple[str, int, str], tuple[float, float, int]] = {}
    all_elems: set[int] = set()
    for r in qrows:
        ck = str(r[0]) if r[0] is not None else ""
        phase = str(r[1])
        e_idx = int(r[2])
        if r[3] is None or not math.isfinite(float(r[3])):
            continue
        avg_v = float(r[3])
        std_v = float(r[4]) if r[4] is not None and math.isfinite(float(r[4])) else 0.0
        cnt = int(r[5] or 0)
        by_cell_elem[(ck, e_idx, phase)] = (avg_v, std_v, cnt)
        all_elems.add(e_idx)

    if not all_elems:
        return None

    def _agg_cell(ck_match: str | None) -> tuple[float | None, float | None, float]:
        pre_sum = pre_cnt = post_sum = post_cnt = 0.0
        stds: list[float] = []
        for (ck, _ei, ph), (av, sd, ct) in by_cell_elem.items():
            if ck_match is not None and ck != ck_match:
                continue
            if ph == "pre":
                pre_sum += av * ct
                pre_cnt += ct
                stds.append(sd)
            elif ph == "post":
                post_sum += av * ct
                post_cnt += ct
        pre_v = (pre_sum / pre_cnt) if pre_cnt > 0 else None
        post_v = (post_sum / post_cnt) if post_cnt > 0 else None
        pre_sd = (sum(stds) / len(stds)) if stds else 0.0
        return pre_v, post_v, pre_sd

    t_pre, t_post, t_pre_sd = _agg_cell(target_cell)
    if t_pre is None or t_post is None:
        return None
    t_delta = t_post - t_pre
    t_rel = (t_delta / abs(t_pre)) if abs(t_pre) > 1e-6 else None

    p_pre = p_post = p_delta = did_delta = None
    if peer_cell is not None:
        p_pre, p_post, _ = _agg_cell(peer_cell)
        if p_pre is not None and p_post is not None:
            p_delta = p_post - p_pre
            did_delta = t_delta - p_delta

    top_elements: list[dict[str, Any]] = []
    for ei in sorted(all_elems):
        t_e_pre = by_cell_elem.get((target_cell or "", ei, "pre"))
        t_e_post = by_cell_elem.get((target_cell or "", ei, "post"))
        if target_cell is None:
            # 单小区/未指定小区回退匹配任意 ck
            t_e_pre = next((v for (ck, e, ph), v in by_cell_elem.items() if e == ei and ph == "pre"), None)
            t_e_post = next((v for (ck, e, ph), v in by_cell_elem.items() if e == ei and ph == "post"), None)
        if t_e_pre is None or t_e_post is None:
            continue
        ed = t_e_post[0] - t_e_pre[0]
        p_ed = None
        if peer_cell is not None:
            pe_pre = by_cell_elem.get((peer_cell, ei, "pre"))
            pe_post = by_cell_elem.get((peer_cell, ei, "post"))
            if pe_pre is not None and pe_post is not None:
                p_ed = round(pe_post[0] - pe_pre[0], 4)
        top_elements.append(
            {
                "index": ei,
                "target_pre": round(t_e_pre[0], 4),
                "target_post": round(t_e_post[0], 4),
                "target_delta": round(ed, 4),
                "peer_delta": p_ed,
            }
        )
    top_elements.sort(key=lambda x: abs(x["target_delta"] or 0.0), reverse=True)

    scale_floor = 0.05 if max(abs(t_pre), abs(t_post)) <= 2.0 else max(0.5, abs(t_pre) * 0.03)
    denom = max(t_pre_sd, scale_floor)
    z_shift = round(abs(t_delta) / denom, 3)

    return {
        "metric_name": metric_name,
        "source": source,
        "target_pre": round(t_pre, 4),
        "target_post": round(t_post, 4),
        "target_delta": round(t_delta, 4),
        "target_rel_change": round(t_rel, 4) if t_rel is not None else None,
        "peer_pre": round(p_pre, 4) if p_pre is not None else None,
        "peer_post": round(p_post, 4) if p_post is not None else None,
        "peer_delta": round(p_delta, 4) if p_delta is not None else None,
        "did_delta": round(did_delta, 4) if did_delta is not None else None,
        "z_shift": z_shift,
        "top_elements": top_elements[:4],
    }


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


def extract_causal_coupling_series(
    con: duckdb.DuckDBPyConnection,
    primary_metric: str,
    target_cell: str | None,
    event_frame_seq: int | None,
    top_metrics: list[str],
    peer_cell: str | None = None,
    window_frames: int = 200,
    max_points: int = 600,
    threshold_info: dict[str, Any] | list[dict[str, Any]] | None = None,
    *,
    dataset_id: str | None = None,
    scs_khz: int = 30,
    available_cols: set[str] | None = None,
    lead_lag_map: dict[str, dict[str, Any]] | None = None,
    did_map: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """提取图表就绪的双小区多指标同步帧对齐序列（供 chart_spec / orchestrator 直接渲染，零重复 SQL）。"""
    _check_cancel()
    slots_per_subframe = max(1, scs_khz // 15)
    slots_per_frame = 10 * slots_per_subframe

    desc_rows = con.execute("DESCRIBE v_l1_srs_valid").fetchall()
    all_view_cols = {str(r[0]) for r in desc_rows}
    avail_set = (set(available_cols) & all_view_cols) if available_cols is not None else set(all_view_cols)

    # 规范化 threshold_info（兼容 dict[metric, rule] / 单条 rule dict / list[rule]）
    thr_by_metric: dict[str, dict[str, Any]] = {}
    if isinstance(threshold_info, list):
        for r in threshold_info:
            if isinstance(r, dict) and r.get("metric"):
                thr_by_metric[str(r["metric"])] = dict(r)
    elif isinstance(threshold_info, dict):
        if "metric" in threshold_info and "threshold" in threshold_info:
            thr_by_metric[str(threshold_info["metric"])] = dict(threshold_info)
        else:
            for k, v in threshold_info.items():
                if isinstance(v, dict):
                    item = dict(v)
                    item.setdefault("metric", str(k))
                    thr_by_metric[str(k)] = item

    # 最多取 3 个有效伴随指标
    coupled_names: list[str] = []
    for m in top_metrics:
        if m and m != primary_metric and m in avail_set and m not in coupled_names:
            coupled_names.append(m)
        if len(coupled_names) >= 3:
            break

    all_metrics = [primary_metric] + coupled_names if primary_metric in avail_set else list(coupled_names)

    where_parts: list[str] = ["radio_slot IS NOT NULL"]
    if dataset_id:
        where_parts.append(f"dataset_id = {_sql_str(dataset_id)}")
    cells_list = [c for c in (target_cell, peer_cell) if c]
    if cells_list and "cell_key" in avail_set:
        where_parts.append("cell_key IN (" + ", ".join(_sql_str(c) for c in cells_list) + ")")

    # 校验并归一化 event_frame_seq（若调用方误传 radio_slot 则自动换算为 frame_seq）
    ev_f = int(event_frame_seq) if event_frame_seq is not None else None
    base_w = " AND ".join(where_parts)
    if ev_f is not None:
        mm_row = con.execute(
            f"SELECT MIN(radio_slot), MAX(radio_slot) FROM v_l1_srs_valid WHERE {base_w}"
        ).fetchone()
        if mm_row and mm_row[0] is not None and mm_row[1] is not None:
            min_f = int(mm_row[0]) // slots_per_frame
            max_f = int(mm_row[1]) // slots_per_frame
            if not (min_f <= ev_f <= max_f):
                cand_f = ev_f // slots_per_frame
                if min_f <= cand_f <= max_f:
                    ev_f = cand_f

    win_where = base_w
    if ev_f is not None and window_frames > 0:
        s_lo = max(0, (ev_f - int(window_frames)) * slots_per_frame)
        s_hi = (ev_f + int(window_frames) + 1) * slots_per_frame - 1
        cand_w = f"{base_w} AND radio_slot >= {s_lo} AND radio_slot <= {s_hi}"
        cnt_w = int(con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE {cand_w}").fetchone()[0])
        if cnt_w >= 4:
            win_where = cand_w

    cell_expr = "COALESCE(cell_key, 'default_cell')" if "cell_key" in avail_set else "'default_cell'"
    date_expr = "CAST(uwDate AS VARCHAR)" if "uwDate" in avail_set else "NULL"
    time_expr = "CAST(uwTime AS VARCHAR)" if "uwTime" in avail_set else "NULL"
    m_exprs = [f"TRY_CAST({sql_ident(m)} AS DOUBLE) AS {sql_ident('__m_' + str(i))}" for i, m in enumerate(all_metrics)]

    rows = con.execute(
        f"""
        SELECT {cell_expr} AS ck, radio_slot, {date_expr} AS wd, {time_expr} AS wt
               {(', ' + ', '.join(m_exprs)) if m_exprs else ''}
        FROM v_l1_srs_valid
        WHERE {win_where}
        ORDER BY radio_slot, file_row_id
        LIMIT 20000
        """
    ).fetchall()

    # 提取墙钟锚点 + 按 (cell_key, frame_seq) 聚合中位数
    min_slot: int | None = None
    first_wall_ref: tuple[int, int] | None = None
    sec_first_slot: dict[tuple[str, str], int] = {}
    frame_wall_rec: dict[int, tuple[int, str, str]] = {}
    buckets: dict[tuple[str, int, str], list[float]] = {}
    all_frames_set: set[int] = set()

    for r in rows:
        ck = str(r[0])
        rs = int(r[1])
        wd = str(r[2]).strip() if r[2] is not None else ""
        wt = str(r[3]).strip() if r[3] is not None else ""
        f_seq = rs // slots_per_frame
        all_frames_set.add(f_seq)
        min_slot = rs if min_slot is None else min(min_slot, rs)
        if wt:
            sk = (wd, wt)
            if sk not in sec_first_slot or rs < sec_first_slot[sk]:
                sec_first_slot[sk] = rs
            if first_wall_ref is None:
                wms = _parse_wall_utc_ms(wd, wt)
                if wms is not None:
                    first_wall_ref = (rs, wms)
        if f_seq not in frame_wall_rec or (not frame_wall_rec[f_seq][2] and wt):
            frame_wall_rec[f_seq] = (rs, wd, wt)

        for i, m in enumerate(all_metrics):
            v = r[4 + i]
            if v is None:
                continue
            fv = float(v)
            if math.isfinite(fv):
                buckets.setdefault((ck, f_seq, m), []).append(fv)

    slot_ms = 1.0 / slots_per_subframe
    anchor_slot = (min_slot // slots_per_frame) * slots_per_frame if min_slot is not None else None
    anchor_ms = (
        int(round(first_wall_ref[1] - (first_wall_ref[0] - anchor_slot) * slot_ms))
        if (first_wall_ref is not None and anchor_slot is not None)
        else None
    )

    def _frame_time_label(f_seq: int) -> str:
        rec = frame_wall_rec.get(f_seq)
        if rec is not None and rec[2]:
            rs_f, wd_f, wt_f = rec
            base_ms = _parse_wall_utc_ms(wd_f, wt_f)
            if base_ms is not None:
                if len(sec_first_slot) <= 1 and anchor_slot is not None and anchor_ms is not None:
                    return _fmt_wall_time(rs_f, anchor_slot, anchor_ms, scs_khz)[0]
                f_sl = sec_first_slot.get((wd_f, wt_f), rs_f)
                off_ms = max(0.0, min(999.0, (rs_f - f_sl) * slot_ms))
                d = dt.datetime.fromtimestamp((base_ms + off_ms) / 1000.0, tz=dt.timezone.utc)
                return d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"
        return _fmt_wall_time(f_seq * slots_per_frame, anchor_slot, anchor_ms, scs_khz)[0]

    sorted_frames = sorted(all_frames_set)
    # 若点数超出 max_points，执行保关键帧等步长降采样
    keep_frames: set[int] = set()
    if ev_f is not None and sorted_frames:
        nearest_ev = min(sorted_frames, key=lambda x: abs(x - ev_f))
        keep_frames.add(nearest_ev)

    # 预先收集阈值交叉与领先起偏帧以便降采样必保
    thr_cross_frames: dict[str, int | None] = {}
    for m in coupled_names:
        ti = thr_by_metric.get(m)
        if ti and ev_f is not None and ti.get("target_cross_lead_frames") is not None:
            cf = ev_f - int(ti["target_cross_lead_frames"])
            thr_cross_frames[m] = cf
            if sorted_frames:
                keep_frames.add(min(sorted_frames, key=lambda x: abs(x - cf)))
        elif lead_lag_map and m in lead_lag_map and lead_lag_map[m].get("onset_frame_seq") is not None:
            of = int(lead_lag_map[m]["onset_frame_seq"])
            if sorted_frames:
                keep_frames.add(min(sorted_frames, key=lambda x: abs(x - of)))

    if len(sorted_frames) > max(10, int(max_points)):
        stride = max(2, (len(sorted_frames) + int(max_points) - 1) // int(max_points))
        sampled = {sorted_frames[i] for i in range(0, len(sorted_frames), stride)}
        sampled.add(sorted_frames[-1])
        sampled |= keep_frames
        sorted_frames = sorted(sampled)

    eff_target_cell = target_cell or (str(rows[0][0]) if rows else None)
    eff_peer_cell = peer_cell if (peer_cell and peer_cell != eff_target_cell) else None

    def _med_series(ck: str | None, m: str) -> list[float | None]:
        if ck is None:
            return []
        out: list[float | None] = []
        for f_seq in sorted_frames:
            vs = buckets.get((ck, f_seq, m))
            out.append(round(float(statistics.median(vs)), 4) if vs else None)
        return out

    radio_slots_out = [int(f * slots_per_frame) for f in sorted_frames]
    time_labels_out = [_frame_time_label(f) for f in sorted_frames]

    def _nearest_idx(f_target: int | None) -> int | None:
        if f_target is None or not sorted_frames:
            return None
        return min(range(len(sorted_frames)), key=lambda i: abs(sorted_frames[i] - f_target))

    primary_series = {
        "metric": primary_metric,
        "target_cell": eff_target_cell,
        "peer_cell": eff_peer_cell,
        "target_values": _med_series(eff_target_cell, primary_metric),
        "peer_values": _med_series(eff_peer_cell, primary_metric) if eff_peer_cell else [],
    }

    coupled_series: list[dict[str, Any]] = []
    markers: list[dict[str, Any]] = []

    ev_time_label: str | None = None
    if ev_f is not None:
        ev_idx = _nearest_idx(ev_f)
        ev_time_label = time_labels_out[ev_idx] if ev_idx is not None else _frame_time_label(ev_f)
        markers.append(
            {
                "kind": "primary_jump",
                "label": f"主指标跳变 ({primary_metric})",
                "metric": primary_metric,
                "frame_seq": ev_f,
                "radio_slot": ev_f * slots_per_frame,
                "time_label": ev_time_label,
                "x_index": ev_idx,
            }
        )

    lead_marker_added = False
    for m in coupled_names:
        ll = (lead_lag_map or {}).get(m) or {}
        dd = (did_map or {}).get(m) or {}
        ti = thr_by_metric.get(m)
        thr_payload: dict[str, Any] | None = None

        if ti is not None and ti.get("threshold") is not None:
            cf = thr_cross_frames.get(m)
            cf_idx = _nearest_idx(cf) if cf is not None else None
            cf_lbl = (
                time_labels_out[cf_idx]
                if cf_idx is not None
                else (_frame_time_label(cf) if cf is not None else None)
            )
            thr_payload = {
                "metric": m,
                "direction": str(ti.get("direction", "<")),
                "threshold": float(ti["threshold"]),
                "p_anomaly_triggered": ti.get("p_anomaly_triggered"),
                "p_anomaly_not_triggered": ti.get("p_anomaly_not_triggered"),
                "lift": ti.get("lift"),
                "target_crossed_before_event": bool(ti.get("target_crossed_before_event", False)),
                "target_cross_lead_frames": ti.get("target_cross_lead_frames"),
                "cross_frame_seq": cf,
                "cross_time_label": cf_lbl,
            }
            if (
                not lead_marker_added
                and cf is not None
                and ev_f is not None
                and cf < ev_f
                and cf_lbl is not None
            ):
                lead_f = int(ev_f - cf)
                markers.append(
                    {
                        "kind": "leading_threshold_cross",
                        "label": f"领先阈值触发 ({m} {thr_payload['direction']} {thr_payload['threshold']}, 提前{lead_f}帧)",
                        "metric": m,
                        "frame_seq": cf,
                        "radio_slot": cf * slots_per_frame,
                        "time_label": cf_lbl,
                        "x_index": cf_idx,
                        "lead_frames": lead_f,
                    }
                )
                lead_marker_added = True

        coupled_series.append(
            {
                "metric": m,
                "target_cell": eff_target_cell,
                "peer_cell": eff_peer_cell,
                "target_values": _med_series(eff_target_cell, m),
                "peer_values": _med_series(eff_peer_cell, m) if eff_peer_cell else [],
                "temporal_role": ll.get("temporal_role"),
                "onset_lead_frames": ll.get("onset_lead_frames"),
                "did_pattern": dd.get("did_pattern"),
                "did_delta": dd.get("did_delta"),
                "threshold": thr_payload,
            }
        )

    # 若无阈值提前交叉标线，但有 LEADING 起偏指标，则补充 leading_onset 标线
    if not lead_marker_added and ev_f is not None and lead_lag_map:
        for m in coupled_names:
            ll = lead_lag_map.get(m) or {}
            if ll.get("temporal_role") == "LEADING" and ll.get("onset_frame_seq") is not None:
                of = int(ll["onset_frame_seq"])
                of_idx = _nearest_idx(of)
                of_lbl = time_labels_out[of_idx] if of_idx is not None else _frame_time_label(of)
                lead_f = int(ev_f - of)
                markers.append(
                    {
                        "kind": "leading_onset",
                        "label": f"领先起偏 ({m}, 提前{lead_f}帧)",
                        "metric": m,
                        "frame_seq": of,
                        "radio_slot": of * slots_per_frame,
                        "time_label": of_lbl,
                        "x_index": of_idx,
                        "lead_frames": lead_f,
                    }
                )
                break

    return {
        "primary_metric": primary_metric,
        "target_cell": eff_target_cell,
        "peer_cell": eff_peer_cell,
        "scs_khz": scs_khz,
        "slots_per_frame": slots_per_frame,
        "event_frame_seq": ev_f,
        "event_radio_slot": (ev_f * slots_per_frame) if ev_f is not None else None,
        "event_time_label": ev_time_label,
        "time_anchor_slot": anchor_slot,
        "time_anchor_epoch_ms": anchor_ms,
        "frame_seq": sorted_frames,
        "radio_slot": radio_slots_out,
        "time_labels": time_labels_out,
        "primary_series": primary_series,
        "coupled_series": coupled_series,
        "markers": markers,
    }
