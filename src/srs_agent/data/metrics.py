"""无线核心统计原语：线性功率均值、P50/P95-P50 毛刺度、轮发去重、子群效应量与混杂体检。"""

from __future__ import annotations

import math
from typing import Any

import duckdb

from .header_norm import sql_ident

LINEAR_POWER_FIELDS: frozenset[str] = frozenset(
    {"usrRsrp", "srsUeNiDb", "userLevelRsrp", "userLevelNi", "portFreqRsrpUser[0]"}
)


def compute_metric_summary(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    where_sql: str = "TRUE",
    view_name: str = "v_l1_srs_valid",
    raw_view_name: str = "v_l1_srs_raw",
    sentinels: list[int | float] | None = None,
) -> dict[str, Any]:
    """计算单指标全套稳健统计量（线性功率均值、算术均值、P05/P10/P50/P90/P95/P99、脉冲毛刺度 P95-P50、哨兵单列统计）。"""
    q = sql_ident(metric)
    lin_expr = (
        f"CASE WHEN COUNT({q}) > 0 THEN 10.0 * LOG10(AVG(POW(10.0, {q} / 10.0))) ELSE NULL END"
        if metric in LINEAR_POWER_FIELDS
        else "NULL"
    )
    row = con.execute(
        f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT({q}) AS valid_cnt,
            AVG({q}) AS arith_mean,
            {lin_expr} AS linear_power_mean,
            STDDEV_SAMP({q}) AS std_dev,
            MIN({q}) AS min_val,
            QUANTILE_CONT({q}, 0.05) AS p05,
            QUANTILE_CONT({q}, 0.10) AS p10,
            QUANTILE_CONT({q}, 0.50) AS p50,
            QUANTILE_CONT({q}, 0.90) AS p90,
            QUANTILE_CONT({q}, 0.95) AS p95,
            QUANTILE_CONT({q}, 0.99) AS p99,
            MAX({q}) AS max_val
        FROM {view_name}
        WHERE {where_sql}
        """
    ).fetchone()
    assert row is not None
    p50 = float(row[8]) if row[8] is not None else None
    p95 = float(row[10]) if row[10] is not None else None
    burst_spread = round(p95 - p50, 4) if (p50 is not None and p95 is not None) else None

    sentinel_cnt = 0
    suspected_sentinels: list[float] = []
    if sentinels:
        s_list = ", ".join(str(v) for v in sentinels)
        s_row = con.execute(
            f"SELECT COUNT(*) FROM {raw_view_name} WHERE ({where_sql}) AND {q} IN ({s_list})"
        ).fetchone()
        sentinel_cnt = int(s_row[0] or 0) if s_row else 0
    else:
        # 启发式哨兵预警：检查是否命中典型硬件边界值（仅告警不过滤）
        h_rows = con.execute(
            f"""
            SELECT DISTINCT {q}
            FROM {view_name}
            WHERE ({where_sql}) AND {q} IN (32767, -32768, 65535, 255)
            """
        ).fetchall()
        suspected_sentinels = [float(r[0]) for r in h_rows if r[0] is not None]

    total_rows = int(row[0] or 0)
    return {
        "metric": metric,
        "total_rows": total_rows,
        "valid_cnt": int(row[1] or 0),
        "arith_mean": round(float(row[2]), 4) if row[2] is not None else None,
        "linear_power_mean": round(float(row[3]), 4) if row[3] is not None else None,
        "std_dev": round(float(row[4]), 4) if row[4] is not None else None,
        "min": round(float(row[5]), 4) if row[5] is not None else None,
        "p05": round(float(row[6]), 4) if row[6] is not None else None,
        "p10": round(float(row[7]), 4) if row[7] is not None else None,
        "p50": round(p50, 4) if p50 is not None else None,
        "p90": round(float(row[9]), 4) if row[9] is not None else None,
        "p95": round(p95, 4) if p95 is not None else None,
        "p99": round(float(row[11]), 4) if row[11] is not None else None,
        "max": round(float(row[12]), 4) if row[12] is not None else None,
        "burst_spread_p95_p50": burst_spread,
        "sentinel_cnt": sentinel_cnt,
        "sentinel_ratio": round(sentinel_cnt / total_rows, 6) if total_rows > 0 else None,
        "suspected_sentinels": suspected_sentinels,
    }


def compute_ab_comparison(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    dataset_a: str,
    dataset_b: str,
    extra_where: str = "TRUE",
    sentinels: list[int | float] | None = None,
) -> dict[str, Any]:
    """计算 A vs B 两组完整统计量与预计算差值（delta_mean / delta_p50 / delta_p95 / delta_linear）。"""
    da = dataset_a.replace("'", "''")
    db = dataset_b.replace("'", "''")
    stat_a = compute_metric_summary(
        con, metric, where_sql=f"dataset_id = '{da}' AND ({extra_where})", sentinels=sentinels
    )
    stat_b = compute_metric_summary(
        con, metric, where_sql=f"dataset_id = '{db}' AND ({extra_where})", sentinels=sentinels
    )

    def _diff(k: str) -> float | None:
        va, vb = stat_a.get(k), stat_b.get(k)
        if va is None or vb is None:
            return None
        return round(float(vb) - float(va), 4)

    return {
        "metric": metric,
        "arm_a": stat_a,
        "arm_b": stat_b,
        "delta_b_minus_a": {
            "arith_mean": _diff("arith_mean"),
            "linear_power_mean": _diff("linear_power_mean"),
            "p50": _diff("p50"),
            "p95": _diff("p95"),
            "burst_spread_p95_p50": _diff("burst_spread_p95_p50"),
        },
    }


def check_ab_confounders(
    con: duckdb.DuckDBPyConnection,
    *,
    dataset_a: str,
    dataset_b: str,
    available_cols: set[str],
) -> dict[str, Any]:
    """全维无线混杂体检：样本量、NI 基线、SRS 带宽 freqUserRbNum、bwpId、服务态 compFlag=0、终端能力流数与流控覆盖。"""
    da = dataset_a.replace("'", "''")
    db = dataset_b.replace("'", "''")
    drifts: list[str] = []
    arm_profiles: dict[str, dict[str, Any]] = {}

    for label, did in (("A", da), ("B", db)):
        prof: dict[str, Any] = {"dataset_id": did}
        cnt_row = con.execute(
            f"SELECT COUNT(*), COUNT(DISTINCT cell_key), COUNT(DISTINCT segment_id) FROM v_l1_srs_valid WHERE dataset_id = '{did}'"
        ).fetchone()
        assert cnt_row is not None
        prof["valid_rows"] = int(cnt_row[0] or 0)
        prof["cell_count"] = int(cnt_row[1] or 0)
        prof["segment_count"] = int(cnt_row[2] or 0)

        audit_row = con.execute(
            f"SELECT COUNT(*) FROM v_audit_rows WHERE dataset_id = '{did}'"
        ).fetchone()
        prof["audit_dropped_rows"] = int(audit_row[0] or 0) if audit_row else 0
        prof["coverage_status"] = "partial" if prof["audit_dropped_rows"] > 0 else "complete"

        if "srsUeNiDb" in available_cols:
            ni = con.execute(
                f"SELECT QUANTILE_CONT(srsUeNiDb, 0.50) FROM v_l1_srs_valid WHERE dataset_id = '{did}'"
            ).fetchone()
            prof["ni_p50"] = round(float(ni[0]), 3) if (ni and ni[0] is not None) else None

        if "freqUserRbNum" in available_cols:
            rb = con.execute(
                f"SELECT AVG(freqUserRbNum), MIN(freqUserRbNum), MAX(freqUserRbNum) FROM v_l1_srs_valid WHERE dataset_id = '{did}'"
            ).fetchone()
            prof["freqUserRbNum_mean"] = round(float(rb[0]), 2) if (rb and rb[0] is not None) else None
            prof["freqUserRbNum_range"] = [rb[1], rb[2]] if rb else None

        if "compFlag" in available_cols:
            cf = con.execute(
                f"SELECT AVG(CASE WHEN compFlag = 0 THEN 1.0 ELSE 0.0 END) FROM v_l1_srs_valid WHERE dataset_id = '{did}'"
            ).fetchone()
            prof["serving_ratio"] = round(float(cf[0]), 4) if (cf and cf[0] is not None) else None

        if "bwpId" in available_cols:
            bwps = con.execute(
                f"SELECT DISTINCT bwpId FROM v_l1_srs_valid WHERE dataset_id = '{did}' AND bwpId IS NOT NULL ORDER BY bwpId"
            ).fetchall()
            prof["bwp_ids"] = [r[0] for r in bwps]

        arm_profiles[label] = prof

    pa, pb = arm_profiles["A"], arm_profiles["B"]
    if pa.get("ni_p50") is not None and pb.get("ni_p50") is not None:
        if abs(pb["ni_p50"] - pa["ni_p50"]) >= 2.0:
            drifts.append(f"底噪 NI 中位数漂移 {pb['ni_p50'] - pa['ni_p50']:+.2f} dB")
    if pa.get("freqUserRbNum_mean") and pb.get("freqUserRbNum_mean"):
        ratio = max(pa["freqUserRbNum_mean"], pb["freqUserRbNum_mean"]) / max(
            1e-6, min(pa["freqUserRbNum_mean"], pb["freqUserRbNum_mean"])
        )
        if ratio >= 1.25:
            drifts.append(
                f"SRS 占用带宽 freqUserRbNum 存在显著差异 (A={pa['freqUserRbNum_mean']} vs B={pb['freqUserRbNum_mean']} RB)，需防功率谱密度跳变假象"
            )
    if pa["coverage_status"] == "partial" or pb["coverage_status"] == "partial":
        drifts.append("存在 partial 流控截断窗口，精确比率统计受限")

    return {
        "arms": arm_profiles,
        "confounder_drift_detected": len(drifts) > 0,
        "drift_notes": drifts,
    }


def rank_subgroups_by_effect(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    group_col: str,
    dataset_a: str | None = None,
    dataset_b: str | None = None,
    top_k: int = 10,
) -> list[dict[str, Any]]:
    """按效应量（Cohen's d / 均值差）对子群排序，自动把局部高异常子群置顶。"""
    mq = sql_ident(metric)
    gq = sql_ident(group_col)

    if dataset_a and dataset_b:
        da = dataset_a.replace("'", "''")
        db = dataset_b.replace("'", "''")
        rows = con.execute(
            f"""
            WITH a AS (
                SELECT {gq} AS grp, COUNT({mq}) AS na, AVG({mq}) AS ma, STDDEV_SAMP({mq}) AS sa
                FROM v_l1_srs_valid WHERE dataset_id = '{da}' AND {gq} IS NOT NULL GROUP BY {gq}
            ),
            b AS (
                SELECT {gq} AS grp, COUNT({mq}) AS nb, AVG({mq}) AS mb, STDDEV_SAMP({mq}) AS sb
                FROM v_l1_srs_valid WHERE dataset_id = '{db}' AND {gq} IS NOT NULL GROUP BY {gq}
            )
            SELECT a.grp, a.na, a.ma, b.nb, b.mb,
                   (b.mb - a.ma) AS delta,
                   ABS(b.mb - a.ma) / GREATEST(0.5, SQRT((COALESCE(a.sa*a.sa, 0) + COALESCE(b.sb*b.sb, 0)) / 2.0)) AS effect_size
            FROM a JOIN b ON a.grp = b.grp
            WHERE a.na >= 2 AND b.nb >= 2
            ORDER BY effect_size DESC
            LIMIT {int(top_k)}
            """
        ).fetchall()
        return [
            {
                "group_col": group_col,
                "group_value": r[0],
                "n_a": int(r[1]),
                "mean_a": round(float(r[2]), 4),
                "n_b": int(r[3]),
                "mean_b": round(float(r[4]), 4),
                "delta": round(float(r[5]), 4),
                "effect_size": round(float(r[6]), 4),
            }
            for r in rows
        ]

    # 单数据集模式：计算各子群相对全局中位数的偏移效应量
    g_row = con.execute(
        f"SELECT AVG({mq}), STDDEV_SAMP({mq}) FROM v_l1_srs_valid"
    ).fetchone()
    if not g_row or g_row[0] is None:
        return []
    g_mean = float(g_row[0])
    g_std = max(0.5, float(g_row[1] or 0.5))

    rows = con.execute(
        f"""
        SELECT {gq} AS grp, COUNT({mq}) AS n, AVG({mq}) AS m, QUANTILE_CONT({mq}, 0.50) AS p50,
               QUANTILE_CONT({mq}, 0.95) AS p95
        FROM v_l1_srs_valid
        WHERE {gq} IS NOT NULL
        GROUP BY {gq}
        HAVING COUNT({mq}) >= 2
        """
    ).fetchall()
    ranked = []
    for r in rows:
        delta = float(r[2]) - g_mean
        eff = abs(delta) / g_std
        ranked.append(
            {
                "group_col": group_col,
                "group_value": r[0],
                "n": int(r[1]),
                "mean": round(float(r[2]), 4),
                "p50": round(float(r[3]), 4) if r[3] is not None else None,
                "p95": round(float(r[4]), 4) if r[4] is not None else None,
                "delta_vs_global": round(delta, 4),
                "effect_size": round(eff, 4),
            }
        )
    ranked.sort(key=lambda x: x["effect_size"], reverse=True)
    return ranked[:top_k]


def compute_activation_ratios_three_tier(
    con: duckdb.DuckDBPyConnection,
    flag_field: str,
    *,
    dataset_id: str | None = None,
    available_cols: set[str] | None = None,
) -> dict[str, Any]:
    """并列输出条目级(record)、轮发去重级(sounding_round)与连接段级(segment)三值守恒占比（含完整流控/空值漏斗与 partial 禁报精确比率）。"""
    cols = available_cols or set()
    ds_where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"

    # 统计完整漏斗：原始总行数 -> 流控/坏行过滤数 -> 流控后有效行数 -> DTX 剔除数 -> 纳入统计行数
    raw_row = con.execute(f"SELECT COUNT(*) FROM v_l1_srs_raw WHERE {ds_where}").fetchone()
    raw_total_rows = int(raw_row[0] or 0) if raw_row else 0

    valid_row = con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE {ds_where}").fetchone()
    valid_flow_rows = int(valid_row[0] or 0) if valid_row else 0

    aud = con.execute(f"SELECT COUNT(*) FROM v_audit_rows WHERE {ds_where}").fetchone()
    audit_rows = int(aud[0] or 0) if aud else 0
    dropped_flow_rows = max(0, raw_total_rows - valid_flow_rows)
    is_partial = bool(audit_rows > 0 or dropped_flow_rows > 0)
    cov_status = "partial" if is_partial else "complete"

    dtx_cond = "(resourceDtxStatus = 0 OR resourceDtxStatus IS NULL)" if "resourceDtxStatus" in cols else "TRUE"

    # 若存在 srsSpfSwitch 开关列，补充开关态分布便于排查未生效原因
    switch_summary: dict[str, int] | None = None
    if "srsSpfSwitch" in cols:
        sw_row = con.execute(
            f"""
            SELECT
                SUM(CASE WHEN srsSpfSwitch = 1 THEN 1 ELSE 0 END),
                SUM(CASE WHEN srsSpfSwitch = 0 THEN 1 ELSE 0 END),
                SUM(CASE WHEN srsSpfSwitch IS NULL THEN 1 ELSE 0 END)
            FROM v_l1_srs_valid
            WHERE {ds_where} AND {dtx_cond}
            """
        ).fetchone()
        if sw_row:
            switch_summary = {
                "switch_on_cnt": int(sw_row[0] or 0),
                "switch_off_cnt": int(sw_row[1] or 0),
                "switch_null_cnt": int(sw_row[2] or 0),
            }

    if flag_field not in cols:
        eval_row = con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE {ds_where} AND {dtx_cond}").fetchone()
        evaluated_rows = int(eval_row[0] or 0) if eval_row else 0
        dtx_excluded_rows = max(0, valid_flow_rows - evaluated_rows)
        return {
            "flag_field": flag_field,
            "available": False,
            "coverage_status": cov_status,
            "reason": f"字段 {flag_field} 在当前数据集中缺失或全为空（ETL 已裁剪全空列）",
            "funnel": {
                "raw_total_rows": raw_total_rows,
                "dropped_flow_rows": dropped_flow_rows,
                "audit_rows": audit_rows,
                "valid_flow_rows": valid_flow_rows,
                "dtx_excluded_rows": dtx_excluded_rows,
                "evaluated_rows": evaluated_rows,
                "flag_on_cnt": 0,
                "flag_off_cnt": 0,
                "flag_null_cnt": evaluated_rows,
                "flag_other_cnt": 0,
                "flag_non_null_cnt": 0,
                "on_ratio_among_non_null": None,
            },
            "switch_summary": switch_summary,
        }

    fq = sql_ident(flag_field)

    def _pack(on_c: int, off_c: int, unk_c: int, *, null_c: int | None = None, other_c: int | None = None) -> dict[str, Any]:
        tot = on_c + off_c + unk_c
        out: dict[str, Any] = {
            "on_cnt": on_c,
            "off_cnt": off_c,
            "unknown_cnt": unk_c,
            "total": tot,
            "on_ratio": None if (is_partial or tot == 0) else round(on_c / tot, 6),
            "off_ratio": None if (is_partial or tot == 0) else round(off_c / tot, 6),
            "unknown_ratio": None if (is_partial or tot == 0) else round(unk_c / tot, 6),
            "coverage_status": cov_status,
        }
        if null_c is not None:
            out["null_cnt"] = null_c
        if other_c is not None:
            out["other_cnt"] = other_c
        return out

    # 1. 条目级 (record)：明确拆出 ON(=1)、OFF(=0)、NULL(标志位为空) 与其他异常枚举值
    r_row = con.execute(
        f"""
        SELECT
            SUM(CASE WHEN {fq} = 1 THEN 1 ELSE 0 END),
            SUM(CASE WHEN {fq} = 0 THEN 1 ELSE 0 END),
            SUM(CASE WHEN {fq} IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN {fq} IS NOT NULL AND {fq} NOT IN (0, 1) THEN 1 ELSE 0 END)
        FROM v_l1_srs_valid
        WHERE {ds_where} AND {dtx_cond}
        """
    ).fetchone()
    assert r_row is not None
    r_on = int(r_row[0] or 0)
    r_off = int(r_row[1] or 0)
    r_null = int(r_row[2] or 0)
    r_other = int(r_row[3] or 0)
    rec_stats = _pack(r_on, r_off, r_null + r_other, null_c=r_null, other_c=r_other)

    evaluated_rows = rec_stats["total"]
    dtx_excluded_rows = max(0, valid_flow_rows - evaluated_rows)
    non_null_rows = r_on + r_off + r_other

    funnel = {
        "raw_total_rows": raw_total_rows,
        "dropped_flow_rows": dropped_flow_rows,
        "audit_rows": audit_rows,
        "valid_flow_rows": valid_flow_rows,
        "dtx_excluded_rows": dtx_excluded_rows,
        "evaluated_rows": evaluated_rows,
        "flag_on_cnt": r_on,
        "flag_off_cnt": r_off,
        "flag_null_cnt": r_null,
        "flag_other_cnt": r_other,
        "flag_non_null_cnt": non_null_rows,
        "on_ratio_among_non_null": None if (is_partial or non_null_rows == 0) else round(r_on / non_null_rows, 6),
    }

    # 2. 轮发去重级 (sounding_round): 同 segment_id 内按 resourceId 回卷聚为一轮
    if "resourceId" in cols:
        rnd_row = con.execute(
            f"""
            WITH ordered AS (
                SELECT
                    segment_id,
                    radio_slot,
                    file_row_id,
                    resourceId,
                    {fq} AS flg,
                    CASE
                        WHEN LAG(resourceId) OVER (PARTITION BY segment_id ORDER BY radio_slot, file_row_id) IS NULL
                          OR resourceId <= LAG(resourceId) OVER (PARTITION BY segment_id ORDER BY radio_slot, file_row_id)
                        THEN 1 ELSE 0
                    END AS is_new_round
                FROM v_l1_srs_valid
                WHERE {ds_where} AND {dtx_cond}
            ),
            rounds AS (
                SELECT segment_id, SUM(is_new_round) OVER (PARTITION BY segment_id ORDER BY radio_slot, file_row_id) AS r_id, flg
                FROM ordered
            ),
            per_round AS (
                SELECT
                    segment_id, r_id,
                    MIN(flg) AS min_f,
                    MAX(flg) AS max_f,
                    SUM(CASE WHEN flg IS NULL THEN 1 ELSE 0 END) AS null_cnt
                FROM rounds
                GROUP BY segment_id, r_id
            )
            SELECT
                SUM(CASE WHEN null_cnt = 0 AND min_f = 1 AND max_f = 1 THEN 1 ELSE 0 END),
                SUM(CASE WHEN null_cnt = 0 AND min_f = 0 AND max_f = 0 THEN 1 ELSE 0 END),
                SUM(CASE WHEN null_cnt > 0 OR min_f != max_f THEN 1 ELSE 0 END)
            FROM per_round
            """
        ).fetchone()
        assert rnd_row is not None
        round_stats = _pack(int(rnd_row[0] or 0), int(rnd_row[1] or 0), int(rnd_row[2] or 0))
    else:
        round_stats = rec_stats

    # 3. 连接段级 (segment)
    s_row = con.execute(
        f"""
        WITH per_seg AS (
            SELECT
                segment_id,
                SUM(CASE WHEN {fq} = 1 THEN 1 ELSE 0 END) AS on_n,
                SUM(CASE WHEN {fq} = 0 THEN 1 ELSE 0 END) AS off_n,
                SUM(CASE WHEN {fq} IS NULL OR {fq} NOT IN (0, 1) THEN 1 ELSE 0 END) AS unk_n
            FROM v_l1_srs_valid
            WHERE {ds_where} AND {dtx_cond}
            GROUP BY segment_id
        )
        SELECT
            SUM(CASE WHEN on_n > 0 AND off_n = 0 AND unk_n = 0 THEN 1 ELSE 0 END),
            SUM(CASE WHEN off_n > 0 THEN 1 ELSE 0 END),
            SUM(CASE WHEN off_n = 0 AND unk_n > 0 THEN 1 ELSE 0 END)
        FROM per_seg
        """
    ).fetchone()
    assert s_row is not None
    seg_stats = _pack(int(s_row[0] or 0), int(s_row[1] or 0), int(s_row[2] or 0))

    return {
        "flag_field": flag_field,
        "available": True,
        "coverage_status": cov_status,
        "funnel": funnel,
        "switch_summary": switch_summary,
        "record": rec_stats,
        "sounding_round": round_stats,
        "segment": seg_stats,
    }
