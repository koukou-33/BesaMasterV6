"""无线核心统计原语：线性功率均值、P50/P95-P50 毛刺度、轮发去重、子群效应量与混杂体检。"""

from __future__ import annotations

import math
import re
from typing import Any

import duckdb

from .header_norm import sql_ident

LINEAR_POWER_FIELDS: frozenset[str] = frozenset(
    {"usrRsrp", "srsUeNiDb", "userLevelRsrp", "userLevelNi", "portFreqRsrpUser[0]"}
)

LINEAR_POWER_MIN_DBM: float = -200.0
LINEAR_POWER_MAX_DBM: float = 100.0

_ARRAY_SUFFIX_RE = re.compile(r"\[\d+\]$")
_TLV_DUP_PREFIX_RE = re.compile(r"^tlv\d+_dup\d+_", re.IGNORECASE)

_LINEAR_POWER_BASE_NAMES: frozenset[str] = frozenset(
    {
        "usrrsrp",
        "srsuenidb",
        "srsuenidldb",
        "userlevelrsrp",
        "userlevelni",
        "portfreqrsrpuser",
        "isrsrp",
        "freqantni",
        "beamlevelni",
        "beamlevelrsrp",
        "freqantrsrp",
        "frequsrrsrp",
        "frequsrni",
        "freqportusrrsrp",
        "srsinstrsrp",
        "scanbeamrsrp",
        "visualrsrp",
        "rsrp",
        "pucchrsrpdbm",
        "icaftercombnidb",
        "icbeforecombnidb",
        "ncellrsrppercomb",
        "srsloccellniperseg",
        "srsnipersegbefic",
        "retcfilterrsrpcur",
        "retcfilternicur",
        "retcfilternihist",
        "cellrsrp",
        "cellni",
    }
)

_LINEAR_POWER_PREFIXES: tuple[str, ...] = (
    "cellrsrp",
    "portfreqrsrp",
    "isrsrp",
    "beamlevelrsrp",
    "beamlevelni",
)


_RELATIVE_DB_SUFFIXES: tuple[str, ...] = (
    "_spread_db",
    "_diff_db",
    "_delta_db",
    "_gap_db",
    "_range_db",
    "_iqr_db",
    "_std_db",
)


def is_linear_power_field(metric: str, *, unit: str | None = None) -> bool:
    """判定字段是否为 dBm 绝对功率量纲（需走 10*log10(mean(10^(x/10))) 线性功率均值，严防误匹配 rsrpLen/userRsrpFlag/相对 dB 极差）。"""
    if unit is not None and str(unit).strip().lower() == "dbm":
        return True
    if not metric:
        return False
    if metric in LINEAR_POWER_FIELDS:
        return True
    base = _ARRAY_SUFFIX_RE.sub("", str(metric).strip())
    base = _TLV_DUP_PREFIX_RE.sub("", base).lower()
    if any(base.endswith(sfx) for sfx in _RELATIVE_DB_SUFFIXES):
        return False
    if base in _LINEAR_POWER_BASE_NAMES:
        return True
    return any(base.startswith(prefix) for prefix in _LINEAR_POWER_PREFIXES)


def _safe_linear_power_mean_sql(q: str) -> str:
    qd = f"CAST({q} AS DOUBLE)"
    valid = f"isfinite({qd}) AND {qd} BETWEEN {LINEAR_POWER_MIN_DBM} AND {LINEAR_POWER_MAX_DBM}"
    return (
        f"CASE WHEN COUNT({q}) FILTER (WHERE {valid}) > 0 "
        f"THEN 10.0 * LOG10(AVG(POW(10.0, (CASE WHEN {valid} THEN {qd} ELSE NULL END) / 10.0)) "
        f"FILTER (WHERE {valid})) ELSE NULL END"
    )


def _linear_power_excluded_cnt_sql(q: str) -> str:
    qd = f"CAST({q} AS DOUBLE)"
    valid = f"isfinite({qd}) AND {qd} BETWEEN {LINEAR_POWER_MIN_DBM} AND {LINEAR_POWER_MAX_DBM}"
    return f"COUNT({q}) FILTER (WHERE {q} IS NOT NULL AND NOT ({valid}))"


def _safe_round_finite(val: Any, ndigits: int = 4) -> float | None:
    if val is None:
        return None
    fv = float(val)
    return round(fv, ndigits) if math.isfinite(fv) else None


def compute_metric_summary(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    where_sql: str = "TRUE",
    view_name: str = "v_l1_srs_valid",
    raw_view_name: str = "v_l1_srs_raw",
    sentinels: list[int | float] | None = None,
    unit: str | None = None,
) -> dict[str, Any]:
    """计算单指标全套稳健统计量（线性功率均值、算术均值、P05/P10/P50/P90/P95/P99、脉冲毛刺度 P95-P50、哨兵单列统计）。"""
    q = sql_ident(metric)
    use_lin = is_linear_power_field(metric, unit=unit)
    lin_expr = _safe_linear_power_mean_sql(q) if use_lin else "NULL"
    lin_excl_expr = _linear_power_excluded_cnt_sql(q) if use_lin else "0"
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
            MAX({q}) AS max_val,
            {lin_excl_expr} AS linear_power_excluded_cnt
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
            WHERE ({where_sql}) AND {q} IN (32767, -32768, 65535)
            """
        ).fetchall()
        suspected_sentinels = [float(r[0]) for r in h_rows if r[0] is not None]

    total_rows = int(row[0] or 0)
    return {
        "metric": metric,
        "total_rows": total_rows,
        "valid_cnt": int(row[1] or 0),
        "arith_mean": _safe_round_finite(row[2], 4),
        "linear_power_mean": _safe_round_finite(row[3], 4),
        "linear_power_excluded_cnt": int(row[13] or 0),
        "std_dev": _safe_round_finite(row[4], 4),
        "min": _safe_round_finite(row[5], 4),
        "p05": _safe_round_finite(row[6], 4),
        "p10": _safe_round_finite(row[7], 4),
        "p50": _safe_round_finite(p50, 4),
        "p90": _safe_round_finite(row[9], 4),
        "p95": _safe_round_finite(p95, 4),
        "p99": _safe_round_finite(row[11], 4),
        "max": _safe_round_finite(row[12], 4),
        "burst_spread_p95_p50": burst_spread,
        "sentinel_cnt": sentinel_cnt,
        "sentinel_ratio": round(sentinel_cnt / total_rows, 6) if total_rows > 0 else None,
        "suspected_sentinels": suspected_sentinels,
    }


def compute_metric_summary_by_cell(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    where_sql: str = "TRUE",
    view_name: str = "v_l1_srs_valid",
    raw_view_name: str = "v_l1_srs_raw",
    sentinels: list[int | float] | None = None,
    max_cells: int = 12,
    unit: str | None = None,
) -> dict[str, dict[str, Any]]:
    """V-44 (T1)：单遍 DuckDB GROUP BY cell_key 计算各小区完整稳健统计量（min/p10/p50/p95/max/std/P95-P50/哨兵数）。"""
    q = sql_ident(metric)
    use_lin = is_linear_power_field(metric, unit=unit)
    lin_expr = _safe_linear_power_mean_sql(q) if use_lin else "NULL"
    lin_excl_expr = _linear_power_excluded_cnt_sql(q) if use_lin else "0"
    rows = con.execute(
        f"""
        SELECT
            CAST(cell_key AS VARCHAR) AS ck,
            COUNT(*) AS total_rows,
            COUNT({q}) AS valid_cnt,
            AVG({q}) AS arith_mean,
            {lin_expr} AS linear_power_mean,
            STDDEV_SAMP({q}) AS std_dev,
            MIN({q}) AS min_val,
            QUANTILE_CONT({q}, 0.10) AS p10,
            QUANTILE_CONT({q}, 0.50) AS p50,
            QUANTILE_CONT({q}, 0.95) AS p95,
            MAX({q}) AS max_val,
            {lin_excl_expr} AS linear_power_excluded_cnt
        FROM {view_name}
        WHERE ({where_sql}) AND cell_key IS NOT NULL
        GROUP BY cell_key
        ORDER BY cell_key
        LIMIT {int(max_cells)}
        """
    ).fetchall()
    if not rows:
        return {}

    sent_by_cell: dict[str, int] = {}
    if sentinels:
        s_list = ", ".join(str(v) for v in sentinels)
        s_rows = con.execute(
            f"""
            SELECT CAST(cell_key AS VARCHAR) AS ck, COUNT(*)
            FROM {raw_view_name}
            WHERE ({where_sql}) AND cell_key IS NOT NULL AND {q} IN ({s_list})
            GROUP BY cell_key
            """
        ).fetchall()
        for sr in s_rows:
            if sr[0] is not None:
                sent_by_cell[str(sr[0])] = int(sr[1] or 0)

    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        ck = str(r[0])
        tot = int(r[1] or 0)
        vcnt = int(r[2] or 0)
        p50 = float(r[8]) if r[8] is not None else None
        p95 = float(r[9]) if r[9] is not None else None
        burst = round(p95 - p50, 4) if (p50 is not None and p95 is not None) else None
        out[ck] = {
            "cell_key": ck,
            "total_rows": tot,
            "valid_cnt": vcnt,
            "arith_mean": _safe_round_finite(r[3], 4),
            "linear_power_mean": _safe_round_finite(r[4], 4),
            "linear_power_excluded_cnt": int(r[11] or 0),
            "std_dev": _safe_round_finite(r[5], 4),
            "min": _safe_round_finite(r[6], 4),
            "p10": _safe_round_finite(r[7], 4),
            "p50": _safe_round_finite(p50, 4),
            "p95": _safe_round_finite(p95, 4),
            "max": _safe_round_finite(r[10], 4),
            "burst_spread_p95_p50": burst,
            "sentinel_cnt": sent_by_cell.get(ck, 0),
        }
    return out


def compute_ab_comparison(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    dataset_a: str,
    dataset_b: str,
    extra_where: str = "TRUE",
    sentinels: list[int | float] | None = None,
    unit: str | None = None,
) -> dict[str, Any]:
    """计算 A vs B 两组完整统计量与预计算差值（delta_mean / delta_p50 / delta_p95 / delta_linear）。"""
    da = dataset_a.replace("'", "''")
    db = dataset_b.replace("'", "''")
    stat_a = compute_metric_summary(
        con, metric, where_sql=f"dataset_id = '{da}' AND ({extra_where})", sentinels=sentinels, unit=unit
    )
    stat_b = compute_metric_summary(
        con, metric, where_sql=f"dataset_id = '{db}' AND ({extra_where})", sentinels=sentinels, unit=unit
    )

    def _diff(k: str) -> float | None:
        va, vb = stat_a.get(k), stat_b.get(k)
        if va is None or vb is None:
            return None
        fv = float(vb) - float(va)
        return round(fv, 4) if math.isfinite(fv) else None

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

        try:
            audit_row = con.execute(
                f"SELECT COUNT(*) FROM v_audit_rows WHERE dataset_id = '{did}'"
            ).fetchone()
            prof["audit_dropped_rows"] = int(audit_row[0] or 0) if audit_row else 0
        except Exception:
            prof["audit_dropped_rows"] = 0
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

    # 4. 固化 SPF 5 必要条件（c1..c5）三值未生效多因拆解、Layer-2 共现核查与三值异常象限（对齐 features/spf.md）
    off_breakdown = _compute_spf_off_breakdown(
        con,
        flag_field=flag_field,
        ds_where=ds_where,
        dtx_cond=dtx_cond,
        cols=cols,
        off_total=r_off,
        evaluated_total=evaluated_rows,
    )

    funnel["observed_on_pct"] = round(r_on / evaluated_rows * 100.0, 2) if evaluated_rows > 0 else 0.0
    funnel["observed_off_pct"] = round(r_off / evaluated_rows * 100.0, 2) if evaluated_rows > 0 else 0.0
    funnel["observed_null_pct"] = round(r_null / evaluated_rows * 100.0, 2) if evaluated_rows > 0 else 0.0

    return {
        "flag_field": flag_field,
        "available": True,
        "coverage_status": cov_status,
        "funnel": funnel,
        "switch_summary": switch_summary,
        "record": rec_stats,
        "sounding_round": round_stats,
        "segment": seg_stats,
        "off_breakdown": off_breakdown,
    }


def _compute_spf_off_breakdown(
    con: duckdb.DuckDBPyConnection,
    *,
    flag_field: str,
    ds_where: str,
    dtx_cond: str,
    cols: set[str],
    off_total: int,
    evaluated_total: int,
) -> dict[str, Any]:
    """按 knowledge_assets/features/spf.md 固化 SPF 未生效（OFF）非互斥 5 条件拆解与三值异常象限。"""
    fq = sql_ident(flag_field)

    # 5 项必要条件规格定义（TRUE/FALSE/UNKNOWN 三值严格区分）
    cond_specs: list[dict[str, Any]] = [
        {
            "condition_id": "c1",
            "label": "小区 SPF 总开关关闭 (srsSpfSwitch=0)",
            "short_label": "c1 小区开关关闭",
            "req_cols": ["srsSpfSwitch"],
            "true_sql": "TRY_CAST(srsSpfSwitch AS DOUBLE) = 1",
            "false_sql": "TRY_CAST(srsSpfSwitch AS DOUBLE) = 0",
        },
        {
            "condition_id": "c2",
            "label": "SPF 模型未激活 (isAiranActInd=0)",
            "short_label": "c2 模型未激活",
            "req_cols": ["isAiranActInd"],
            "true_sql": "TRY_CAST(isAiranActInd AS DOUBLE) = 1",
            "false_sql": "TRY_CAST(isAiranActInd AS DOUBLE) = 0",
        },
        {
            "condition_id": "c3",
            "label": "历史频分 preSinr > spfPreSinrThd（信道好于门限）",
            "short_label": "c3 历史SINR超门限",
            "req_cols": ["preSinr", "spfPreSinrThd"],
            "true_sql": "TRY_CAST(preSinr AS DOUBLE) <= TRY_CAST(spfPreSinrThd AS DOUBLE)",
            "false_sql": "TRY_CAST(preSinr AS DOUBLE) > TRY_CAST(spfPreSinrThd AS DOUBLE)",
        },
        {
            "condition_id": "c4",
            "label": "码分用户形态开关未满足 (codeUsrSpfSw=0)",
            "short_label": "c4 用户形态开关关闭",
            "req_cols": ["codeUsrSpfSw"],
            "true_sql": "TRY_CAST(codeUsrSpfSw AS DOUBLE) = 1",
            "false_sql": "TRY_CAST(codeUsrSpfSw AS DOUBLE) = 0",
        },
        {
            "condition_id": "c5",
            "label": "瞬时 preSinrUeCurr > spfPreSinrThd（瞬时信道好于门限）",
            "short_label": "c5 瞬时SINR超门限",
            "req_cols": ["preSinrUeCurr", "spfPreSinrThd"],
            "true_sql": "TRY_CAST(preSinrUeCurr AS DOUBLE) <= TRY_CAST(spfPreSinrThd AS DOUBLE)",
            "false_sql": "TRY_CAST(preSinrUeCurr AS DOUBLE) > TRY_CAST(spfPreSinrThd AS DOUBLE)",
        },
    ]

    reasons: list[dict[str, Any]] = []
    missing_cond_cols: list[str] = []
    cond_state_exprs: list[str] = []

    for spec in cond_specs:
        req = spec["req_cols"]
        missing = [c for c in req if c not in cols]
        if missing:
            missing_cond_cols.extend(missing)
            cond_state_exprs.append("'UNKNOWN'")
            reasons.append(
                {
                    "condition_id": spec["condition_id"],
                    "label": spec["label"],
                    "short_label": spec["short_label"],
                    "available": False,
                    "missing_columns": missing,
                    "cnt": 0,
                    "unknown_cnt": off_total,
                    "pct_of_off": 0.0,
                    "pct_of_evaluated": 0.0,
                }
            )
        else:
            non_null = " AND ".join(f"{sql_ident(c)} IS NOT NULL" for c in req)
            st_expr = (
                f"CASE WHEN {non_null} AND ({spec['true_sql']}) THEN 'TRUE' "
                f"WHEN {non_null} AND ({spec['false_sql']}) THEN 'FALSE' "
                f"ELSE 'UNKNOWN' END"
            )
            cond_state_exprs.append(st_expr)
            if off_total > 0:
                row = con.execute(
                    f"""
                    SELECT
                        SUM(CASE WHEN ({st_expr}) = 'FALSE' THEN 1 ELSE 0 END),
                        SUM(CASE WHEN ({st_expr}) = 'UNKNOWN' THEN 1 ELSE 0 END)
                    FROM v_l1_srs_valid
                    WHERE {ds_where} AND {dtx_cond} AND TRY_CAST({fq} AS DOUBLE) = 0
                    """
                ).fetchone()
                f_cnt = int((row[0] or 0) if row else 0)
                u_cnt = int((row[1] or 0) if row else 0)
            else:
                f_cnt, u_cnt = 0, 0
            reasons.append(
                {
                    "condition_id": spec["condition_id"],
                    "label": spec["label"],
                    "short_label": spec["short_label"],
                    "available": True,
                    "missing_columns": [],
                    "cnt": f_cnt,
                    "unknown_cnt": u_cnt,
                    "pct_of_off": round(f_cnt / off_total * 100.0, 2) if off_total > 0 else 0.0,
                    "pct_of_evaluated": round(f_cnt / evaluated_total * 100.0, 2) if evaluated_total > 0 else 0.0,
                }
            )

    # 三值聚合判定（针对 OFF 与 ON 双象限）
    any_false_sql = " OR ".join(f"({e}) = 'FALSE'" for e in cond_state_exprs)
    all_true_sql = " AND ".join(f"({e}) = 'TRUE'" for e in cond_state_exprs)
    any_unknown_sql = " OR ".join(f"({e}) = 'UNKNOWN'" for e in cond_state_exprs)

    quad_row = con.execute(
        f"""
        SELECT
            SUM(CASE WHEN TRY_CAST({fq} AS DOUBLE) = 0 AND ({all_true_sql}) THEN 1 ELSE 0 END) AS residual_off,
            SUM(CASE WHEN TRY_CAST({fq} AS DOUBLE) = 0 AND NOT ({any_false_sql}) AND ({any_unknown_sql}) THEN 1 ELSE 0 END) AS unknown_off,
            SUM(CASE WHEN TRY_CAST({fq} AS DOUBLE) = 0 AND ({any_false_sql}) THEN 1 ELSE 0 END) AS explained_off,
            SUM(CASE WHEN TRY_CAST({fq} AS DOUBLE) = 1 AND ({any_false_sql}) THEN 1 ELSE 0 END) AS unexpected_on,
            SUM(CASE WHEN TRY_CAST({fq} AS DOUBLE) = 1 AND NOT ({any_false_sql}) AND ({any_unknown_sql}) THEN 1 ELSE 0 END) AS unfilled_on
        FROM v_l1_srs_valid
        WHERE {ds_where} AND {dtx_cond}
        """
    ).fetchone()
    residual_off = int((quad_row[0] or 0) if quad_row else 0)
    unknown_off = int((quad_row[1] or 0) if quad_row else 0)
    explained_off = int((quad_row[2] or 0) if quad_row else 0)
    unexpected_on = int((quad_row[3] or 0) if quad_row else 0)
    unfilled_on = int((quad_row[4] or 0) if quad_row else 0)

    # Layer-2 共现核查（c4 失败切片：非 1T4R/2T4R 终端形态、非服务协作用户；残余异常切片：频分筛选/CDT 筛选标志）
    layer2_clues: dict[str, Any] = {}
    if off_total > 0:
        if "codeUsrSpfSw" in cols:
            if "ueLayerNum" in cols and "selLayerNum" in cols:
                r_shape = con.execute(
                    f"""
                    SELECT COUNT(*) FROM v_l1_srs_valid
                    WHERE {ds_where} AND {dtx_cond}
                      AND TRY_CAST({fq} AS DOUBLE) = 0 AND TRY_CAST(codeUsrSpfSw AS DOUBLE) = 0
                      AND NOT (TRY_CAST(ueLayerNum AS DOUBLE) = 4 AND TRY_CAST(selLayerNum AS DOUBLE) IN (1, 2))
                    """
                ).fetchone()
                layer2_clues["terminal_shape_mismatch_cnt"] = int((r_shape[0] or 0) if r_shape else 0)
            if "compFlag" in cols:
                r_comp = con.execute(
                    f"""
                    SELECT COUNT(*) FROM v_l1_srs_valid
                    WHERE {ds_where} AND {dtx_cond}
                      AND TRY_CAST({fq} AS DOUBLE) = 0 AND TRY_CAST(codeUsrSpfSw AS DOUBLE) = 0
                      AND compFlag IS NOT NULL AND TRY_CAST(compFlag AS DOUBLE) != 0
                    """
                ).fetchone()
                layer2_clues["non_serving_comp_cnt"] = int((r_comp[0] or 0) if r_comp else 0)
        if residual_off > 0:
            if "spfFreqEnFlag" in cols:
                r_scr = con.execute(
                    f"""
                    SELECT COUNT(*) FROM v_l1_srs_valid
                    WHERE {ds_where} AND {dtx_cond}
                      AND TRY_CAST({fq} AS DOUBLE) = 0 AND ({all_true_sql})
                      AND TRY_CAST(spfFreqEnFlag AS DOUBLE) = 0
                    """
                ).fetchone()
                layer2_clues["residual_screening_disabled_cnt"] = int((r_scr[0] or 0) if r_scr else 0)
            if "spfFreqCdtEnFlag" in cols:
                r_cdt = con.execute(
                    f"""
                    SELECT COUNT(*) FROM v_l1_srs_valid
                    WHERE {ds_where} AND {dtx_cond}
                      AND TRY_CAST({fq} AS DOUBLE) = 0 AND ({all_true_sql})
                      AND TRY_CAST(spfFreqCdtEnFlag AS DOUBLE) = 0
                    """
                ).fetchone()
                layer2_clues["residual_cdt_disabled_cnt"] = int((r_cdt[0] or 0) if r_cdt else 0)

    # 按命中条数降序排列已可用条件，方便报告与条形图展示主因
    reasons_sorted = sorted(reasons, key=lambda x: (x["cnt"], 1 if x["available"] else 0), reverse=True)

    return {
        "off_total": off_total,
        "mutually_exclusive": False,
        "explained_off_cnt": explained_off,
        "explained_off_pct": round(explained_off / off_total * 100.0, 2) if off_total > 0 else 0.0,
        "residual_off_cnt": residual_off,
        "residual_off_pct": round(residual_off / off_total * 100.0, 2) if off_total > 0 else 0.0,
        "unfilled_off_unknown_cnt": unknown_off,
        "unfilled_off_unknown_pct": round(unknown_off / off_total * 100.0, 2) if off_total > 0 else 0.0,
        "unexpected_on_cnt": unexpected_on,
        "unfilled_on_unknown_cnt": unfilled_on,
        "missing_condition_columns": sorted(set(missing_cond_cols)),
        "reasons": reasons_sorted,
        "layer2_clues": layer2_clues,
    }
