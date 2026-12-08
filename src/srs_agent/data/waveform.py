"""时序波形 6 维特征提取、去配置边界变点扫描与双指标耦合（时滞 + Spearman 秩相关）。"""

from __future__ import annotations

import math
from typing import Any

import duckdb

from .header_norm import sql_ident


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
    max_points: int = 5,
) -> dict[str, Any]:
    """在同 (cell_key, domain_id) 内扫描局部滑动窗均值突变，并自动标注 bwpId / freqUserRbNum 已知配置边界。"""
    q = sql_ident(metric)
    cols = available_cols or set()
    bwp_expr = "bwpId" if "bwpId" in cols else "NULL"
    rb_expr = "freqUserRbNum" if "freqUserRbNum" in cols else "NULL"
    where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"

    rows = con.execute(
        f"""
        SELECT cell_key, domain_id, radio_slot, {q}, {bwp_expr}, {rb_expr}
        FROM v_l1_srs_valid
        WHERE ({where}) AND radio_slot IS NOT NULL AND {q} IS NOT NULL
        ORDER BY cell_key, domain_id, radio_slot, file_row_id
        """
    ).fetchall()

    # 按 (cell_key, domain_id) 分组检测
    by_dom: dict[tuple[str, str], list[tuple[int, float, Any, Any]]] = {}
    for r in rows:
        by_dom.setdefault((str(r[0]), str(r[1])), []).append((int(r[2]), float(r[3]), r[4], r[5]))

    events: list[dict[str, Any]] = []
    config_boundaries: list[dict[str, Any]] = []

    for (ck, dom), pts in by_dom.items():
        n = len(pts)
        for i in range(1, n):
            if pts[i][2] != pts[i - 1][2]:
                config_boundaries.append(
                    {"cell_key": ck, "radio_slot": pts[i][0], "kind": "bwp_switch", "from": pts[i - 1][2], "to": pts[i][2]}
                )
            if pts[i][3] != pts[i - 1][3]:
                config_boundaries.append(
                    {"cell_key": ck, "radio_slot": pts[i][0], "kind": "rb_num_change", "from": pts[i - 1][3], "to": pts[i][3]}
                )

        if n < 6:
            continue
        win = max(3, min(15, n // 4))
        vals = [p[1] for p in pts]
        global_std = max(0.5, math.sqrt(sum((v - sum(vals) / n) ** 2 for v in vals) / n))

        best_idx = -1
        best_score = 0.0
        for i in range(win, n - win + 1):
            m_before = sum(vals[i - win : i]) / win
            m_after = sum(vals[i : i + win]) / win
            score = abs(m_after - m_before) / global_std
            if score > best_score:
                best_score = score
                best_idx = i

        if best_idx >= 0 and best_score >= 1.2:
            m_before = sum(vals[best_idx - win : best_idx]) / win
            m_after = sum(vals[best_idx : best_idx + win]) / win
            cp_slot = pts[best_idx][0]
            near_cfg = any(abs(b["radio_slot"] - cp_slot) <= 200 and b["cell_key"] == ck for b in config_boundaries)
            events.append(
                {
                    "cell_key": ck,
                    "domain_id": dom,
                    "radio_slot": cp_slot,
                    "mean_before": round(m_before, 4),
                    "mean_after": round(m_after, 4),
                    "delta": round(m_after - m_before, 4),
                    "z_score": round(best_score, 4),
                    "near_config_boundary": near_cfg,
                }
            )

    events.sort(key=lambda e: e["z_score"], reverse=True)
    return {
        "metric": metric,
        "changepoints": events[:max_points],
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
