"""时序波形 6 维特征提取、去配置边界变点扫描与双指标耦合（时滞 + Spearman 秩相关）。"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any

import duckdb

from .header_norm import sql_ident


def _parse_wall_utc_ms(date_str: Any, time_str: Any) -> int | None:
    if not date_str or not time_str:
        return None
    ds, ts = str(date_str).strip(), str(time_str).strip()
    if not ds or not ts:
        return None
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

    # 一阶差分抖动
    diffs = [abs(vals[i] - vals[i - 1]) for i in range(1, n)]
    mean_abs_diff = sum(diffs) / len(diffs) if diffs else 0.0

    # 线性回归斜率（单位：每 1000 slot / 0.5s 的变化量）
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


def scan_changepoints(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    dataset_id: str | None = None,
    available_cols: set[str] | None = None,
    scs_khz: int = 30,
    max_points: int = 8,
) -> dict[str, Any]:
    """在同 (cell_key, domain_id) 内精确定位突变发生时刻（墙钟时间 + SFN + radio_slot）、突变形态（前后精确值与均值跳变），
    并执行跨小区同帧对照（识别某小区突变而同帧期其他小区平稳的不对称事件）。"""
    q = sql_ident(metric)
    cols = available_cols or set()
    bwp_expr = "bwpId" if "bwpId" in cols else "NULL"
    rb_expr = "freqUserRbNum" if "freqUserRbNum" in cols else "NULL"
    frm_expr = "frmNum" if "frmNum" in cols else "NULL"
    subf_expr = "subFrmNum" if "subFrmNum" in cols else "NULL"
    sid_expr = "slotId" if "slotId" in cols else "NULL"
    date_expr = "uwDate" if "uwDate" in cols else "NULL"
    time_expr = "uwTime" if "uwTime" in cols else "NULL"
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

    # 与 chart_spec.py 完全同源的墙钟时间锚点（对齐到最小整 SFN 帧边界）
    min_slot: int | None = None
    first_wall_ref: tuple[int, int] | None = None
    for r in rows:
        rs = int(r[2])
        min_slot = rs if min_slot is None else min(min_slot, rs)
        if first_wall_ref is None:
            w_ms = _parse_wall_utc_ms(r[9], r[10])
            if w_ms is not None:
                first_wall_ref = (rs, w_ms)

    anchor_slot = (min_slot // spf) * spf if min_slot is not None else None
    anchor_ms = (
        int(round(first_wall_ref[1] - (first_wall_ref[0] - anchor_slot) * slot_ms))
        if (first_wall_ref is not None and anchor_slot is not None)
        else None
    )

    # 按 (cell_key, domain_id) 分组，同时构建 cell 级全量观测表用于同帧跨小区比对
    by_dom: dict[tuple[str, str], list[dict[str, Any]]] = {}
    by_cell: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        ck, dom = str(r[0]), str(r[1])
        rs = int(r[2])
        sfn = int(r[6]) if r[6] is not None else (rs // spf)
        rec = {
            "radio_slot": rs,
            "val": float(r[3]),
            "bwp": r[4],
            "rb": r[5],
            "sfn": sfn,
            "subframe": int(r[7]) if r[7] is not None else None,
            "slot_id": int(r[8]) if r[8] is not None else None,
        }
        by_dom.setdefault((ck, dom), []).append(rec)
        by_cell.setdefault(ck, []).append(rec)

    events: list[dict[str, Any]] = []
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

        if n < 4:
            continue

        vals = [p["val"] for p in pts]
        mean_all = sum(vals) / n
        global_std = math.sqrt(sum((v - mean_all) ** 2 for v in vals) / n)
        if global_std < 1e-6:
            # 序列完全平稳（如小区 2_302 taValue 恒定 16.0）
            continue

        abs_diffs = sorted(abs(vals[i] - vals[i - 1]) for i in range(1, n))
        mad_diff = abs_diffs[len(abs_diffs) // 2] if abs_diffs else 0.0
        jump_thr = max(3.0 * mad_diff, 0.8 * global_std, 1e-6)

        # 阶段 1：精准定位逐点阶跃/突变边界（直接锁定跳变发生的首个采样点，不被长滑窗抹平）
        step_candidates: list[tuple[float, int]] = []
        for i in range(1, n):
            step_d = abs(vals[i] - vals[i - 1])
            if step_d >= jump_thr:
                step_candidates.append((step_d / max(global_std, 0.5), i))

        selected_idxs: list[int] = []
        for _, idx in sorted(step_candidates, key=lambda x: x[0], reverse=True):
            if all(abs(idx - s_idx) >= 3 for s_idx in selected_idxs):
                selected_idxs.append(idx)

        # 阶段 2：若无明显单点阶跃（如缓慢斜坡漂移），回退至局部滑动窗扫描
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
        for idx in selected_idxs:
            loc_w = max(1, min(5, idx, n - idx))
            m_before = sum(vals[idx - loc_w : idx]) / loc_w
            m_after = sum(vals[idx : idx + loc_w]) / loc_w
            val_before = vals[idx - 1]
            val_after = vals[idx]
            step_delta = val_after - val_before
            win_delta = m_after - m_before

            # 判定突变形态：阶跃抬升 / 阶跃回落 / 正向尖峰 / 负向掉坑
            is_sustained = (loc_w >= 2 and abs(win_delta) >= 0.5 * abs(step_delta)) or (idx == n - 1)
            if step_delta > 0:
                pattern = "阶跃抬升" if is_sustained else "正向尖峰"
            else:
                pattern = "阶跃回落" if is_sustained else "负向掉坑"

            cp_pt = pts[idx]
            prev_pt = pts[idx - 1]
            cp_slot = cp_pt["radio_slot"]
            hms, full_dt = _fmt_wall_time(cp_slot, anchor_slot, anchor_ms, scs_khz)
            prev_hms, _ = _fmt_wall_time(prev_pt["radio_slot"], anchor_slot, anchor_ms, scs_khz)
            near_cfg = any(abs(b["radio_slot"] - cp_slot) <= 200 and b["cell_key"] == ck for b in config_boundaries)
            z_sc = abs(step_delta if abs(step_delta) > abs(win_delta) else win_delta) / max(global_std, 0.5)

            events.append(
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
                    "value_before": round(val_before, 4),
                    "value_after": round(val_after, 4),
                    "step_delta": round(step_delta, 4),
                    "mean_before": round(m_before, 4),
                    "mean_after": round(m_after, 4),
                    "delta": round(win_delta, 4),
                    "pattern": pattern,
                    "z_score": round(z_sc, 4),
                    "near_config_boundary": near_cfg,
                }
            )
            cell_cp_counts[ck] = cell_cp_counts.get(ck, 0) + 1

    # 筛选最显著的 max_points 处变点后，按时间顺序（radio_slot）排列便于阅读变化过程
    events.sort(key=lambda e: e["z_score"], reverse=True)
    events = events[:max_points]
    events.sort(key=lambda e: (e["radio_slot"], e["cell_key"]))

    # 跨小区同帧（±2 帧即 ±2*spf slots）对照检查
    has_asymmetric = False
    for ev in events:
        ck = ev["cell_key"]
        cp_slot = ev["radio_slot"]
        peers: list[dict[str, Any]] = []
        for other_ck, other_pts in sorted(by_cell.items()):
            if other_ck == ck:
                continue
            near_vals = [p["val"] for p in other_pts if abs(p["radio_slot"] - cp_slot) <= 2 * spf]
            if not near_vals:
                continue
            other_has_cp_near = any(
                e2["cell_key"] == other_ck and abs(e2["radio_slot"] - cp_slot) <= 2 * spf
                for e2 in events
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

    return {
        "metric": metric,
        "changepoint_count": len(events),
        "changepoints": events,
        "cell_summaries": cell_summaries,
        "has_same_frame_asymmetric_changepoint": has_asymmetric,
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
