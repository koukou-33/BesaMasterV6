"""固化 L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步联合对照分析引擎。

前提条件：默认实验室或外场对比测试中，同一用户的 AMBR 保持不变；单次测试内一个 AMBR 可能对应多个 C-RNTI。
标准 5 步工艺：
  1. 根据 537 跟踪确认 ambr <-> 多 crnti 对应关系与活跃时间段；
  2. 筛选 schErrCode==0x0 & schType==DRB 计算每用户谱效、SRS/PMI/OPENLOOP 权值占比与 SU/MU 占比；
  3. 按 tti 升序筛选有效 DRB 提取每 AMBR 的 L2 双图序列（suRank/schRank、cw0SuMcs/tb0SchMcs，横轴 HH:MM:SS）；
  4. 按 AMBR 关联其全部 crnti 的 L1 SRS 数据，统计特性生效比例与均值 usrRsrp/preSinr/srsUeNiDb，并提取 3 组时序序列
     （cheReliaRho[0..1]/32767、instBfSinrGain[0..1]、portFreqRsrpUser[0..3] + 特性标志位），
     并在所有 bwpId 切换点或 bwpReConfigFlag==1 处生成竖虚线标注；
  5. 双数据集对比时按相同 AMBR 拉齐 A/B 两组数据与图表进行细化对比与 L1→L2 收益归因。
"""

from __future__ import annotations

import datetime as dt
import math
import re
from collections.abc import Sequence
from typing import Any

import duckdb

from ..reporting.chart_provenance import (
    PROVENANCE_COLS,
    build_provenance_select_exprs,
    downsample_xy_with_provenance,
    extract_provenance_from_tuple,
)
from .header_norm import sql_ident
from .l2_harq_exprs import build_l2_harq_agg_exprs


def _ds_in_sql(dataset_id: str | Sequence[str]) -> str:
    """将单个或一组 dataset_id 编译为 DuckDB WHERE 等值/IN 谓词（支持 SINGLE_COUPLED_L1_L2 跨数据集单臂关联）。"""
    if isinstance(dataset_id, str):
        lit = dataset_id.replace("'", "''")
        return f"dataset_id = '{lit}'"
    dids = [str(d).strip() for d in dataset_id if str(d or "").strip()]
    if not dids:
        return "FALSE"
    if len(dids) == 1:
        lit = dids[0].replace("'", "''")
        return f"dataset_id = '{lit}'"
    in_lits = ", ".join("'" + d.replace("'", "''") + "'" for d in dids)
    return f"dataset_id IN ({in_lits})"

_EPOCH_BASE_MS = 0  # 1970-01-01T00:00:00Z
_WALL_EPOCH_MIN_MS = 100_000_000_000
_DAY_MS = 86_400_000
_AMBR_UNIT_RE = re.compile(r"^([0-9]+(?:\.[0-9]+)?)\s*([kmgKMG](?:bps|b/s|b)?)?$")
_AMBR_UNIT_MULT = {"k": 1e3, "m": 1e6, "g": 1e9}


def _natural_ambr_sort_key(val: Any) -> tuple[Any, ...]:
    """自然排序 AMBR 键：兼容纯数字（200 < 500 < 1000）与带宽字符串（200M < 500M < 1000M < 1G）。"""
    s = str(val).strip()
    m = _AMBR_UNIT_RE.match(s)
    if m:
        num = float(m.group(1))
        unit = (m.group(2) or "").lower()
        mult = _AMBR_UNIT_MULT.get(unit[0], 1.0) if unit else 1.0
        return (0, num * mult, s)
    parts = re.split(r"(\d+)", s)
    nat = tuple((0, int(p)) if p.isdigit() else (1, p.lower()) for p in parts if p)
    return (1, nat, s)


def _ci_col(cols: set[str], *candidates: str) -> str | None:
    """大小写不敏感匹配列名（优先精确命中，再按忽略大小写匹配）。"""
    for cand in candidates:
        if cand in cols:
            return cand
    ci_map = {c.lower(): c for c in cols}
    for cand in candidates:
        hit = ci_map.get(cand.lower())
        if hit:
            return hit
    return None


def _resolve_array_col(cols: set[str], base: str, idx: int) -> str | None:
    """兼容 flat 数组列命名：base[idx]、base_idx 或忽略大小写。"""
    return _ci_col(cols, f"{base}[{idx}]", f"{base}_{idx}", f"{base}{idx}")


def _parse_time_with_kind(
    date_val: Any, time_val: Any, fallback_tti: Any = None, scs_khz: int = 30
) -> tuple[int, str, str]:
    """将日期/时间字符串解析为 (epoch_ms, HH:MM:SS, scale)，scale ∈ {'wall', 'tod', 'rel'}。"""
    t_str = str(time_val).strip() if time_val is not None else ""
    d_str = str(date_val).strip() if date_val is not None else ""
    if t_str and t_str.lower() not in ("none", "null", "nan"):
        # 若 time_val 本身含日期（如 "2026-10-11 01:32:05.123"）
        if " " in t_str and (not d_str or d_str.lower() in ("none", "null", "nan")):
            parts = t_str.split(None, 1)
            d_str, t_str = parts[0], parts[1]
        has_date = bool(d_str and d_str.lower() not in ("none", "null", "nan"))
        if not has_date:
            d_str = "1970-01-01"
        t_clean = t_str.replace("：", ":")
        for fmt in (
            "%Y/%m/%d %H:%M:%S.%f",
            "%Y/%m/%d %H:%M:%S",
            "%Y-%m-%d %H:%M:%S.%f",
            "%Y-%m-%d %H:%M:%S",
        ):
            try:
                parsed = dt.datetime.strptime(f"{d_str} {t_clean}", fmt).replace(tzinfo=dt.timezone.utc)
                ms = int(round(parsed.timestamp() * 1000))
                scale = "wall" if (has_date and ms >= _WALL_EPOCH_MIN_MS) else "tod"
                return ms, parsed.strftime("%H:%M:%S"), scale
            except ValueError:
                continue
        # 单纯 HH:MM:SS(.mmm) 兜底
        hms_core = t_clean.split(".")[0]
        parts = hms_core.split(":")
        if len(parts) == 3:
            try:
                hh, mm, ss = int(parts[0]), int(parts[1]), int(parts[2])
                frac_ms = 0
                if "." in t_clean:
                    frac_s = t_clean.split(".", 1)[1][:3].ljust(3, "0")
                    frac_ms = int(frac_s) if frac_s.isdigit() else 0
                ms = ((hh * 3600 + mm * 60 + ss) * 1000) + frac_ms
                return ms, f"{hh:02d}:{mm:02d}:{ss:02d}", "tod"
            except ValueError:
                pass

    # 无墙钟列：按 TTI (30kHz=0.5ms/slot) 生成相对 HH:MM:SS
    tti_num = 0
    if fallback_tti is not None:
        try:
            tti_num = int(float(fallback_tti))
        except (ValueError, TypeError):
            tti_num = 0
    slot_ms = 1.0 / max(1, scs_khz // 15)  # 30kHz -> 0.5ms
    rel_ms = int(round(tti_num * slot_ms))
    sec_tot = max(0, rel_ms // 1000)
    hh, rem = divmod(sec_tot % 86400, 3600)
    mm, ss = divmod(rem, 60)
    return rel_ms, f"{hh:02d}:{mm:02d}:{ss:02d}", "rel"


def _parse_time_to_epoch_ms(date_val: Any, time_val: Any, fallback_tti: Any = None, scs_khz: int = 30) -> tuple[int, str]:
    """将日期/时间字符串解析为 UTC epoch ms 与 HH:MM:SS 文本；无墙钟时退化为相对时间。"""
    ms, hms, _ = _parse_time_with_kind(date_val, time_val, fallback_tti=fallback_tti, scs_khz=scs_khz)
    return ms, hms


def _drb_valid_where_sql(l2_cols: set[str]) -> str:
    """步骤 2 & 3 严格筛选条件：schErrCode == 0x0 且 schType == DRB。"""
    conds: list[str] = []
    err_c = _ci_col(l2_cols, "schErrCode")
    if err_c:
        eq = sql_ident(err_c)
        conds.append(f"LOWER(TRIM(CAST({eq} AS VARCHAR))) IN ('0', '0x0', '0x00', '0x0000', '0.0')")
    typ_c = _ci_col(l2_cols, "schType")
    if typ_c:
        tq = sql_ident(typ_c)
        conds.append(f"UPPER(TRIM(CAST({tq} AS VARCHAR))) = 'DRB'")
    return " AND ".join(conds) if conds else "TRUE"


def _drb_all_where_sql(l2_cols: set[str]) -> str:
    """V-72 全量 DRB 筛选条件：仅筛选 schType == DRB（不过滤 schErrCode != 0x0，供 BLER/NACK/全量谱效双口径计算）。"""
    typ_c = _ci_col(l2_cols, "schType")
    if typ_c:
        tq = sql_ident(typ_c)
        return f"UPPER(TRIM(CAST({tq} AS VARCHAR))) = 'DRB'"
    return "TRUE"


def _ms_to_hms(epoch_ms: int) -> str:
    sec_tot = int(epoch_ms // 1000) % 86400
    hh, rem = divmod(sec_tot, 3600)
    mm, ss = divmod(rem, 60)
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


def _wall_ms_sql_expr(date_c: str | None, time_c: str | None) -> tuple[str | None, str]:
    """构造与 _parse_time_with_kind 精确对齐的 DuckDB 墙钟毫秒表达式，返回 (sql_expr, scale)。"""
    if not time_c:
        return None, "rel"
    tq_raw = f"REPLACE(TRIM(CAST({sql_ident(time_c)} AS VARCHAR)), '：', ':')"
    t_part = f"(CASE WHEN CONTAINS({tq_raw}, ' ') THEN SPLIT_PART({tq_raw}, ' ', 2) ELSE {tq_raw} END)"
    t_hms = f"SPLIT_PART({t_part}, '.', 1)"
    tod_ms = (
        f"CASE WHEN NULLIF({t_part}, '') IS NOT NULL "
        f"AND TRY_CAST(SPLIT_PART({t_hms}, ':', 1) AS BIGINT) IS NOT NULL "
        f"THEN (TRY_CAST(SPLIT_PART({t_hms}, ':', 1) AS BIGINT) * 3600000 "
        f"+ COALESCE(TRY_CAST(SPLIT_PART({t_hms}, ':', 2) AS BIGINT), 0) * 60000 "
        f"+ COALESCE(TRY_CAST(SPLIT_PART({t_hms}, ':', 3) AS BIGINT), 0) * 1000 "
        f"+ CASE WHEN CONTAINS({t_part}, '.') AND LENGTH(SPLIT_PART({t_part}, '.', 2)) > 0 "
        f"THEN COALESCE(TRY_CAST(RPAD(SUBSTRING(SPLIT_PART({t_part}, '.', 2), 1, 3), 3, '0') AS BIGINT), 0) ELSE 0 END) "
        f"ELSE NULL END"
    )
    if date_c:
        dq_raw = f"REPLACE(TRIM(CAST({sql_ident(date_c)} AS VARCHAR)), '/', '-')"
        date_ms = (
            f"COALESCE("
            f"CAST(EPOCH(TRY_CAST({dq_raw} AS DATE)) AS BIGINT) * 1000, "
            f"CAST(EPOCH(TRY_STRPTIME({dq_raw}, '%Y-%m-%d')) AS BIGINT) * 1000, "
            f"0)"
        )
        full_ms = f"CASE WHEN ({tod_ms}) IS NOT NULL THEN ({date_ms}) + ({tod_ms}) ELSE NULL END"
        return full_ms, "wall"
    # time_c 自身可能含 "YYYY-MM-DD HH:MM:SS"
    d_inline = f"REPLACE(SPLIT_PART({tq_raw}, ' ', 1), '/', '-')"
    inline_date_ms = (
        f"CASE WHEN CONTAINS({tq_raw}, ' ') THEN COALESCE("
        f"CAST(EPOCH(TRY_CAST({d_inline} AS DATE)) AS BIGINT) * 1000, "
        f"CAST(EPOCH(TRY_STRPTIME({d_inline}, '%Y-%m-%d')) AS BIGINT) * 1000, 0) ELSE 0 END"
    )
    return f"CASE WHEN ({tod_ms}) IS NOT NULL THEN ({inline_date_ms}) + ({tod_ms}) ELSE NULL END", "tod"


def _overlap_sql_where(
    cols: set[str],
    overlap_bounds_ms: tuple[int, int, str] | None,
) -> str:
    """将严格 L1∩L2 交集时间窗 [lo_ms, hi_ms] 编译为 DuckDB WHERE 谓词（无墙钟或未提供交集时返回 'TRUE'）。"""
    if not overlap_bounds_ms:
        return "TRUE"
    lo_ms, hi_ms, ov_scale = overlap_bounds_ms
    if ov_scale not in ("wall", "tod"):
        return "TRUE"
    date_c = _ci_col(cols, "uwDate", "date")
    time_c = _ci_col(cols, "uwTime", "time", "timestamp")
    ms_expr, col_scale = _wall_ms_sql_expr(date_c, time_c)
    if not ms_expr:
        return "TRUE"
    if ov_scale == "wall" and col_scale == "wall" and lo_ms >= _WALL_EPOCH_MIN_MS and hi_ms >= _WALL_EPOCH_MIN_MS:
        return f"({ms_expr}) IS NOT NULL AND ({ms_expr}) >= {int(lo_ms)} AND ({ms_expr}) <= {int(hi_ms)}"
    lo_tod = int(lo_ms % _DAY_MS)
    hi_tod = int(hi_ms % _DAY_MS)
    tod_expr = f"(({ms_expr}) % {_DAY_MS})"
    if lo_tod <= hi_tod:
        return f"({ms_expr}) IS NOT NULL AND {tod_expr} >= {lo_tod} AND {tod_expr} <= {hi_tod}"
    return f"({ms_expr}) IS NOT NULL AND ({tod_expr} >= {lo_tod} OR {tod_expr} <= {hi_tod})"


def compute_l1_l2_overlap_window(
    con: duckdb.DuckDBPyConnection,
    dataset_id: str | Sequence[str],
    l1_cols: set[str],
    l2_cols: set[str],
    *,
    has_l1: bool = True,
    has_l2: bool = True,
    scs_khz: int = 30,
    l1_dataset_ids: str | Sequence[str] | None = None,
    l2_dataset_ids: str | Sequence[str] | None = None,
) -> dict[str, Any]:
    """V-72 Decision 2: 计算单臂（同数据集或跨数据集 SINGLE_COUPLED_L1_L2）L1/L2 各自全量时间范围及严格交集窗。"""
    l1_ds_cond = _ds_in_sql(l1_dataset_ids if l1_dataset_ids is not None else dataset_id)
    l2_ds_cond = _ds_in_sql(l2_dataset_ids if l2_dataset_ids is not None else dataset_id)

    def _query_layer_range(view_name: str, cols: set[str], enabled: bool, ds_cond: str) -> dict[str, Any]:
        if not enabled or not cols:
            return {"available": False, "row_count": 0}
        date_c = _ci_col(cols, "uwDate", "date")
        time_c = _ci_col(cols, "uwTime", "time", "timestamp")
        tti_c = _ci_col(cols, "tti", "uwTtiCnt1", "radio_slot")
        ms_expr, _ = _wall_ms_sql_expr(date_c, time_c)
        date_expr = f"CAST({sql_ident(date_c)} AS VARCHAR)" if date_c else "NULL"
        time_expr = f"CAST({sql_ident(time_c)} AS VARCHAR)" if time_c else "NULL"
        tti_expr = f"TRY_CAST({sql_ident(tti_c)} AS BIGINT)" if tti_c else "file_row_id"
        if ms_expr:
            sql = f"""
                SELECT
                    COUNT(*) AS row_cnt,
                    ARG_MIN({date_expr}, {ms_expr}) AS min_dt,
                    ARG_MIN({time_expr}, {ms_expr}) AS min_tm,
                    ARG_MAX({date_expr}, {ms_expr}) AS max_dt,
                    ARG_MAX({time_expr}, {ms_expr}) AS max_tm,
                    MIN({tti_expr}) AS min_tti,
                    MAX({tti_expr}) AS max_tti
                FROM {view_name}
                WHERE {ds_cond} AND ({ms_expr}) IS NOT NULL
            """
        else:
            sql = f"""
                SELECT
                    COUNT(*) AS row_cnt,
                    NULL AS min_dt,
                    NULL AS min_tm,
                    NULL AS max_dt,
                    NULL AS max_tm,
                    MIN({tti_expr}) AS min_tti,
                    MAX({tti_expr}) AS max_tti
                FROM {view_name}
                WHERE {ds_cond}
            """
        try:
            row = con.execute(sql).fetchone()
        except Exception:
            return {"available": False, "row_count": 0}
        if not row or int(row[0] or 0) == 0:
            return {"available": False, "row_count": 0}
        rcnt = int(row[0] or 0)
        st_ms, st_hms, st_scale = _parse_time_with_kind(row[1], row[2], fallback_tti=row[5], scs_khz=scs_khz)
        ed_ms, ed_hms, ed_scale = _parse_time_with_kind(row[3], row[4], fallback_tti=row[6], scs_khz=scs_khz)
        if st_ms > ed_ms:
            st_ms, ed_ms = ed_ms, st_ms
            st_hms, ed_hms = ed_hms, st_hms
        if st_scale == "wall" and ed_scale == "wall":
            scale = "wall"
        elif st_scale in ("wall", "tod") and ed_scale in ("wall", "tod"):
            scale = "tod"
        else:
            scale = "rel"
        return {
            "available": True,
            "row_count": rcnt,
            "start_hms": st_hms,
            "end_hms": ed_hms,
            "start_epoch_ms": int(st_ms),
            "end_epoch_ms": int(ed_ms),
            "duration_s": round(max(0.0, (ed_ms - st_ms) / 1000.0), 3),
            "time_scale": scale,
        }

    l1_rng = _query_layer_range("v_l1_srs_valid", l1_cols, has_l1, l1_ds_cond)
    l2_rng = _query_layer_range("v_l2_537_valid", l2_cols, has_l2, l2_ds_cond)

    overlap: dict[str, Any] = {
        "available": False,
        "has_overlap": False,
        "is_partial_overlap": False,
        "applied": False,
        "start_hms": None,
        "end_hms": None,
        "start_epoch_ms": None,
        "end_epoch_ms": None,
        "duration_s": 0.0,
        "overlap_ratio": 0.0,
        "time_scale": "none",
    }

    if l1_rng.get("available") and l2_rng.get("available"):
        s1_scale = str(l1_rng.get("time_scale") or "rel")
        s2_scale = str(l2_rng.get("time_scale") or "rel")
        if s1_scale in ("wall", "tod") and s2_scale in ("wall", "tod"):
            if s1_scale == "wall" and s2_scale == "wall":
                l1_s, l1_e = int(l1_rng["start_epoch_ms"]), int(l1_rng["end_epoch_ms"])
                l2_s, l2_e = int(l2_rng["start_epoch_ms"]), int(l2_rng["end_epoch_ms"])
                ov_scale = "wall"
            else:
                l1_s, l1_e = int(l1_rng["start_epoch_ms"]) % _DAY_MS, int(l1_rng["end_epoch_ms"]) % _DAY_MS
                l2_s, l2_e = int(l2_rng["start_epoch_ms"]) % _DAY_MS, int(l2_rng["end_epoch_ms"]) % _DAY_MS
                ov_scale = "tod"
            ov_s = max(l1_s, l2_s)
            ov_e = min(l1_e, l2_e)
            union_span = max(l1_e, l2_e) - min(l1_s, l2_s)
            overlap["available"] = True
            overlap["time_scale"] = ov_scale
            if ov_s <= ov_e:
                ov_span = ov_e - ov_s
                overlap["has_overlap"] = True
                overlap["applied"] = True
                overlap["start_epoch_ms"] = int(ov_s)
                overlap["end_epoch_ms"] = int(ov_e)
                overlap["start_hms"] = _ms_to_hms(ov_s)
                overlap["end_hms"] = _ms_to_hms(ov_e)
                overlap["duration_s"] = round(ov_span / 1000.0, 3)
                overlap["overlap_ratio"] = round(ov_span / union_span, 4) if union_span > 0 else 1.0
                overlap["is_partial_overlap"] = bool(
                    l1_s < ov_s or l1_e > ov_e or l2_s < ov_s or l2_e > ov_e
                )
            else:
                overlap["has_overlap"] = False
                overlap["is_partial_overlap"] = True
                overlap["applied"] = False
                overlap["duration_s"] = 0.0
                overlap["overlap_ratio"] = 0.0

    return {
        "overlap_window": overlap,
        "l1_full_range": l1_rng,
        "l2_full_range": l2_rng,
    }


def _extrema_preserving_downsample(points: list[list[Any]], max_points: int) -> list[list[Any]]:
    """4-tuple (first, min, max, last) extrema-preserving decimation per bucket (docs/11:232-235)."""
    n = len(points)
    if n <= max_points or max_points <= 0:
        return points
    if max_points < 4:
        step = (n - 1) / float(max(1, max_points - 1))
        return [points[int(round(i * step))] for i in range(max_points)]
    num_buckets = max(1, max_points // 4)
    out: list[list[Any]] = []
    for b in range(num_buckets):
        start = int(b * n / num_buckets)
        end = int((b + 1) * n / num_buckets)
        if b == num_buckets - 1:
            end = n
        if start >= end:
            continue
        bucket = points[start:end]
        b_len = len(bucket)
        if b_len <= 4:
            out.extend(bucket)
            continue
        min_idx = 0
        max_idx = 0
        min_v: float | None = None
        max_v: float | None = None
        for idx_i, pt in enumerate(bucket):
            yv = pt[1] if len(pt) > 1 else None
            if yv is None or isinstance(yv, bool):
                continue
            try:
                fy = float(yv)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(fy):
                continue
            if min_v is None or fy < min_v:
                min_v = fy
                min_idx = idx_i
            if max_v is None or fy > max_v:
                max_v = fy
                max_idx = idx_i
        pick_idxs = sorted({0, min_idx, max_idx, b_len - 1})
        for pi in pick_idxs:
            out.append(bucket[pi])
    return out


def _stride_downsample(points: list[list[Any]], max_points: int) -> list[list[Any]]:
    return _extrema_preserving_downsample(points, max_points)


def extract_ambr_crnti_mapping(
    con: duckdb.DuckDBPyConnection,
    dataset_id: str | Sequence[str],
    l2_cols: set[str],
    *,
    scs_khz: int = 30,
) -> dict[str, Any]:
    """步骤 1：根据 537 跟踪确认 ambr 与 crnti 的对应关系和活跃时间段（一个 ambr 可包含多个 crnti）。"""
    ambr_c = _ci_col(l2_cols, "ambr", "ueAmbr", "dlAmbr")
    crnti_c = _ci_col(l2_cols, "crnti")
    if not ambr_c or not crnti_c:
        missing = [k for k, v in (("ambr", ambr_c), ("crnti", crnti_c)) if not v]
        return {"available": False, "reason": f"537 跟踪缺少关键标识列: {', '.join(missing)}", "ambrs": {}}

    tti_c = _ci_col(l2_cols, "tti", "uwTtiCnt1", "radio_slot")
    date_c = _ci_col(l2_cols, "uwDate", "date")
    time_c = _ci_col(l2_cols, "uwTime", "time", "timestamp")
    ds_cond = _ds_in_sql(dataset_id)
    drb_cond = _drb_valid_where_sql(l2_cols)

    aq = sql_ident(ambr_c)
    cq = sql_ident(crnti_c)
    tti_expr = f"TRY_CAST({sql_ident(tti_c)} AS BIGINT)" if tti_c else "file_row_id"
    date_expr = f"CAST({sql_ident(date_c)} AS VARCHAR)" if date_c else "NULL"
    time_expr = f"CAST({sql_ident(time_c)} AS VARCHAR)" if time_c else "NULL"

    rows = con.execute(
        f"""
        SELECT
            TRIM(CAST({aq} AS VARCHAR)) AS ambr_key,
            TRIM(CAST({cq} AS VARCHAR)) AS crnti_key,
            MIN({tti_expr}) AS start_tti,
            MAX({tti_expr}) AS end_tti,
            ARG_MIN({date_expr}, {tti_expr}) AS start_date,
            ARG_MIN({time_expr}, {tti_expr}) AS start_time_raw,
            ARG_MAX({date_expr}, {tti_expr}) AS end_date,
            ARG_MAX({time_expr}, {tti_expr}) AS end_time_raw,
            COUNT(*) AS total_rows,
            SUM(CASE WHEN ({drb_cond}) THEN 1 ELSE 0 END) AS valid_drb_rows
        FROM v_l2_537_valid
        WHERE {ds_cond}
          AND {aq} IS NOT NULL AND TRIM(CAST({aq} AS VARCHAR)) != ''
          AND {cq} IS NOT NULL AND TRIM(CAST({cq} AS VARCHAR)) != ''
        GROUP BY ambr_key, crnti_key
        ORDER BY ambr_key, start_tti, crnti_key
        """
    ).fetchall()

    ambr_map: dict[str, dict[str, Any]] = {}
    crnti_owners: dict[str, set[str]] = {}
    for r in rows:
        ak = str(r[0])
        ck = str(r[1])
        st_tti = int(r[2]) if r[2] is not None else 0
        ed_tti = int(r[3]) if r[3] is not None else 0
        st_ms, st_hms, st_scale = _parse_time_with_kind(r[4], r[5], fallback_tti=st_tti, scs_khz=scs_khz)
        ed_ms, ed_hms, ed_scale = _parse_time_with_kind(r[6], r[7], fallback_tti=ed_tti, scs_khz=scs_khz)
        if st_scale == "wall" and ed_scale == "wall":
            win_scale = "wall"
        elif st_scale in ("wall", "tod") and ed_scale in ("wall", "tod"):
            win_scale = "tod"
        else:
            win_scale = "rel"
        tot_r = int(r[8] or 0)
        val_r = int(r[9] or 0)

        crnti_owners.setdefault(ck, set()).add(ak)
        entry = ambr_map.setdefault(
            ak,
            {
                "ambr": ak,
                "crntis": [],
                "crnti_list": [],
                "total_rows": 0,
                "valid_drb_rows": 0,
                "start_tti": st_tti,
                "end_tti": ed_tti,
                "start_epoch_ms": st_ms,
                "end_epoch_ms": ed_ms,
                "start_time": st_hms,
                "end_time": ed_hms,
            },
        )
        entry["crntis"].append(
            {
                "crnti": ck,
                "start_tti": st_tti,
                "end_tti": ed_tti,
                "start_time": st_hms,
                "end_time": ed_hms,
                "start_epoch_ms": st_ms,
                "end_epoch_ms": ed_ms,
                "time_scale": win_scale,
                "total_rows": tot_r,
                "valid_drb_rows": val_r,
            }
        )
        if ck not in entry["crnti_list"]:
            entry["crnti_list"].append(ck)
        entry["total_rows"] += tot_r
        entry["valid_drb_rows"] += val_r
        if st_tti < entry["start_tti"]:
            entry["start_tti"] = st_tti
        if ed_tti > entry["end_tti"]:
            entry["end_tti"] = ed_tti
        if st_ms < entry["start_epoch_ms"]:
            entry["start_epoch_ms"] = st_ms
            entry["start_time"] = st_hms
        if ed_ms > entry["end_epoch_ms"]:
            entry["end_epoch_ms"] = ed_ms
            entry["end_time"] = ed_hms

    ordered_ambr_map = {k: ambr_map[k] for k in sorted(ambr_map.keys(), key=_natural_ambr_sort_key)}
    shared_crntis = sorted(ck for ck, owners in crnti_owners.items() if len(owners) > 1)
    return {
        "available": True,
        "ambr_count": len(ordered_ambr_map),
        "shared_crntis_across_ambrs": shared_crntis,
        "ambrs": ordered_ambr_map,
    }


def compute_l2_537_user_kpis(
    con: duckdb.DuckDBPyConnection,
    dataset_id: str | Sequence[str],
    l2_cols: set[str],
    *,
    overlap_bounds_ms: tuple[int, int, str] | None = None,
    scs_khz: int = 30,
) -> dict[str, Any]:
    """步骤 2（V-72 双口径）：
    - 兼容口径（valid DRB, schErrCode==0x0 & schType==DRB）：保留 valid_drb_rows、spectral_efficiency、权值占比、SU/MU 占比及均值 Rank/MCS；
    - 全量 DRB 口径（all DRB, schType==DRB 不过滤 schErrCode）：新增 all_drb_rows、bler_pct、harq_nack_ratio_pct、
      harq_dtx_or_invalid_cnt、sch_err_ratio_pct、all_drb_mean_schRank、all_drb_mean_tb0SchMcs、all_drb_spectral_efficiency；
    - 同步计算 per_crnti 细粒度拆分（含 suRank - schRank 剪刀差 mean_rank_gap 与 rank_scissors_flag）。
    """
    _ = scs_khz
    ambr_c = _ci_col(l2_cols, "ambr", "ueAmbr", "dlAmbr")
    if not ambr_c:
        return {"available": False, "reason": "537 跟踪缺少 ambr 列", "per_ambr": {}, "per_crnti": {}}

    crnti_c = _ci_col(l2_cols, "crnti")
    err_c = _ci_col(l2_cols, "schErrCode")
    tb_c = _ci_col(l2_cols, "tb0TbByteLength")
    tb1_c = _ci_col(l2_cols, "tb1TbByteLength")
    rb_c = _ci_col(l2_cols, "allocRbNum", "rbNum")
    wt_c = _ci_col(l2_cols, "weightTypeDlsch")
    sm_c = _ci_col(l2_cols, "suOrMuFlag")
    sur_c = _ci_col(l2_cols, "suRank")
    shr_c = _ci_col(l2_cols, "schRank", "schedRank")
    sum_c = _ci_col(l2_cols, "cw0SuMcs")
    shm_c = _ci_col(l2_cols, "tb0SchMcs", "dlMcs")
    bler_c = _ci_col(l2_cols, "bler", "dlBler", "tb0Bler", "ulBler", "ibler")

    ds_cond = _ds_in_sql(dataset_id)
    drb_valid_cond = _drb_valid_where_sql(l2_cols)
    drb_all_cond = _drb_all_where_sql(l2_cols)
    ov_where = _overlap_sql_where(l2_cols, overlap_bounds_ms)
    aq = sql_ident(ambr_c)

    if tb_c and tb1_c:
        tb0_expr = f"TRY_CAST({sql_ident(tb_c)} AS DOUBLE)"
        tb1_expr = f"TRY_CAST({sql_ident(tb1_c)} AS DOUBLE)"
        tb_row_expr = (
            f"CASE WHEN {tb0_expr} IS NULL AND {tb1_expr} IS NULL THEN NULL "
            f"ELSE GREATEST(0.0, COALESCE({tb0_expr}, 0.0)) + GREATEST(0.0, COALESCE({tb1_expr}, 0.0)) END"
        )
    elif tb_c:
        tb0_expr = f"TRY_CAST({sql_ident(tb_c)} AS DOUBLE)"
        tb_row_expr = f"CASE WHEN {tb0_expr} IS NULL THEN NULL ELSE GREATEST(0.0, {tb0_expr}) END"
    elif tb1_c:
        tb1_expr = f"TRY_CAST({sql_ident(tb1_c)} AS DOUBLE)"
        tb_row_expr = f"CASE WHEN {tb1_expr} IS NULL THEN NULL ELSE GREATEST(0.0, {tb1_expr}) END"
    else:
        tb_row_expr = "NULL"

    rb_row_expr = f"TRY_CAST({sql_ident(rb_c)} AS DOUBLE)" if rb_c else "NULL"

    # Valid-DRB conditional aggregates (100% preserving legacy schErrCode==0x0 AND schType==DRB semantics)
    v_cnt = f"SUM(CASE WHEN ({drb_valid_cond}) THEN 1 ELSE 0 END)"
    tb_sum_v = f"SUM(CASE WHEN ({drb_valid_cond}) THEN ({tb_row_expr}) ELSE NULL END)" if tb_row_expr != "NULL" else "NULL"
    rb_sum_v = f"SUM(CASE WHEN ({drb_valid_cond}) THEN ({rb_row_expr}) ELSE NULL END)" if rb_c else "NULL"

    if wt_c:
        wq = sql_ident(wt_c)
        wt_norm = f"UPPER(TRIM(CAST({wq} AS VARCHAR)))"
        wt_tot = f"SUM(CASE WHEN ({drb_valid_cond}) AND {wq} IS NOT NULL AND TRIM(CAST({wq} AS VARCHAR)) != '' THEN 1 ELSE 0 END)"
        wt_srs = f"SUM(CASE WHEN ({drb_valid_cond}) AND {wt_norm} = 'SRS' THEN 1 ELSE 0 END)"
        wt_pmi = f"SUM(CASE WHEN ({drb_valid_cond}) AND {wt_norm} = 'PMI' THEN 1 ELSE 0 END)"
        wt_ol = f"SUM(CASE WHEN ({drb_valid_cond}) AND {wt_norm} IN ('OPENLOOP', 'OPEN_LOOP', 'OL') THEN 1 ELSE 0 END)"
    else:
        wt_tot = wt_srs = wt_pmi = wt_ol = "0"

    if sm_c:
        sq = sql_ident(sm_c)
        sm_norm = f"UPPER(TRIM(CAST({sq} AS VARCHAR)))"
        sm_tot = f"SUM(CASE WHEN ({drb_valid_cond}) AND {sq} IS NOT NULL AND TRIM(CAST({sq} AS VARCHAR)) != '' THEN 1 ELSE 0 END)"
        sm_su = f"SUM(CASE WHEN ({drb_valid_cond}) AND {sm_norm} = 'SU' THEN 1 ELSE 0 END)"
        sm_mu = f"SUM(CASE WHEN ({drb_valid_cond}) AND {sm_norm} = 'MU' THEN 1 ELSE 0 END)"
    else:
        sm_tot = sm_su = sm_mu = "0"

    sur_row = f"TRY_CAST({sql_ident(sur_c)} AS DOUBLE)" if sur_c else "NULL"
    shr_row = f"TRY_CAST({sql_ident(shr_c)} AS DOUBLE)" if shr_c else "NULL"
    sum_row = f"TRY_CAST({sql_ident(sum_c)} AS DOUBLE)" if sum_c else "NULL"
    shm_row = f"TRY_CAST({sql_ident(shm_c)} AS DOUBLE)" if shm_c else "NULL"

    avg_sur_v = f"AVG(CASE WHEN ({drb_valid_cond}) THEN {sur_row} ELSE NULL END)" if sur_c else "NULL"
    avg_shr_v = f"AVG(CASE WHEN ({drb_valid_cond}) THEN {shr_row} ELSE NULL END)" if shr_c else "NULL"
    avg_sum_v = f"AVG(CASE WHEN ({drb_valid_cond}) THEN {sum_row} ELSE NULL END)" if sum_c else "NULL"
    avg_shm_v = f"AVG(CASE WHEN ({drb_valid_cond}) THEN {shm_row} ELSE NULL END)" if shm_c else "NULL"
    avg_rgap_v = (
        f"AVG(CASE WHEN ({drb_valid_cond}) AND {sur_row} IS NOT NULL AND {shr_row} IS NOT NULL THEN ({sur_row} - {shr_row}) ELSE NULL END)"
        if (sur_c and shr_c)
        else "NULL"
    )

    # Full-DRB aggregates (schType==DRB without schErrCode==0x0 filter)
    tb_sum_all = f"SUM({tb_row_expr})" if tb_row_expr != "NULL" else "NULL"
    rb_sum_all = f"SUM({rb_row_expr})" if rb_c else "NULL"
    avg_sur_all = f"AVG({sur_row})" if sur_c else "NULL"
    avg_shr_all = f"AVG({shr_row})" if shr_c else "NULL"
    avg_sum_all = f"AVG({sum_row})" if sum_c else "NULL"
    avg_shm_all = f"AVG({shm_row})" if shm_c else "NULL"
    avg_rgap_all = (
        f"AVG(CASE WHEN {sur_row} IS NOT NULL AND {shr_row} IS NOT NULL THEN ({sur_row} - {shr_row}) ELSE NULL END)"
        if (sur_c and shr_c)
        else "NULL"
    )

    if bler_c:
        bq = f"TRY_CAST({sql_ident(bler_c)} AS DOUBLE)"
        avg_bler_expr = f"AVG({bq})"
        max_bler_expr = f"MAX({bq})"
    else:
        avg_bler_expr = "NULL"
        max_bler_expr = "NULL"

    harq_nack_expr, harq_eval_expr, harq_dtx_invalid_expr, _harq_c, _harq_family = build_l2_harq_agg_exprs(
        l2_cols, src_alias=None
    )

    agg_select_tail = f"""
            {v_cnt} AS valid_drb_rows,
            {tb_sum_v} AS sum_tb_bytes,
            {rb_sum_v} AS sum_alloc_rb,
            {wt_tot} AS wt_total,
            {wt_srs} AS wt_srs,
            {wt_pmi} AS wt_pmi,
            {wt_ol} AS wt_openloop,
            {sm_tot} AS sm_total,
            {sm_su} AS sm_su,
            {sm_mu} AS sm_mu,
            {avg_sur_v} AS mean_su_rank,
            {avg_shr_v} AS mean_sch_rank,
            {avg_sum_v} AS mean_cw0_su_mcs,
            {avg_shm_v} AS mean_tb0_sch_mcs,
            {avg_rgap_v} AS mean_rank_gap,
            COUNT(*) AS all_drb_rows,
            {tb_sum_all} AS all_sum_tb_bytes,
            {rb_sum_all} AS all_sum_alloc_rb,
            {avg_sur_all} AS all_mean_su_rank,
            {avg_shr_all} AS all_mean_sch_rank,
            {avg_sum_all} AS all_mean_cw0_su_mcs,
            {avg_shm_all} AS all_mean_tb0_sch_mcs,
            {avg_rgap_all} AS all_mean_rank_gap,
            {avg_bler_expr} AS raw_avg_bler,
            {max_bler_expr} AS raw_max_bler,
            {harq_nack_expr} AS harq_nack_cnt,
            {harq_eval_expr} AS harq_eval_cnt,
            {harq_dtx_invalid_expr} AS harq_dtx_or_invalid_cnt
    """

    def _unpack_kpi_row(offset: int, r: tuple[Any, ...]) -> dict[str, Any]:
        v_rows = int(r[offset + 0] or 0)
        tb_b = float(r[offset + 1]) if r[offset + 1] is not None else None
        rb_n = float(r[offset + 2]) if r[offset + 2] is not None else None
        se = round(tb_b / rb_n, 4) if (tb_b is not None and rb_n is not None and rb_n > 0) else None

        wt_t = int(r[offset + 3] or 0)
        wt_s = int(r[offset + 4] or 0)
        wt_p = int(r[offset + 5] or 0)
        wt_o = int(r[offset + 6] or 0)

        sm_t = int(r[offset + 7] or 0)
        sm_s = int(r[offset + 8] or 0)
        sm_m = int(r[offset + 9] or 0)

        m_sur = round(float(r[offset + 10]), 4) if r[offset + 10] is not None else None
        m_shr = round(float(r[offset + 11]), 4) if r[offset + 11] is not None else None
        m_sum = round(float(r[offset + 12]), 4) if r[offset + 12] is not None else None
        m_shm = round(float(r[offset + 13]), 4) if r[offset + 13] is not None else None
        m_rgap = round(float(r[offset + 14]), 4) if r[offset + 14] is not None else None

        all_rows = int(r[offset + 15] or 0)
        all_tb = float(r[offset + 16]) if r[offset + 16] is not None else None
        all_rb = float(r[offset + 17]) if r[offset + 17] is not None else None
        all_se = round(all_tb / all_rb, 4) if (all_tb is not None and all_rb is not None and all_rb > 0) else None
        all_sur = round(float(r[offset + 18]), 4) if r[offset + 18] is not None else None
        all_shr = round(float(r[offset + 19]), 4) if r[offset + 19] is not None else None
        all_sum = round(float(r[offset + 20]), 4) if r[offset + 20] is not None else None
        all_shm = round(float(r[offset + 21]), 4) if r[offset + 21] is not None else None
        all_rgap = round(float(r[offset + 22]), 4) if r[offset + 22] is not None else None

        raw_avg_bler = float(r[offset + 23]) if r[offset + 23] is not None else None
        raw_max_bler = float(r[offset + 24]) if r[offset + 24] is not None else None
        nack_cnt = int(r[offset + 25] or 0)
        eval_cnt = int(r[offset + 26] or 0)
        dtx_invalid_cnt = int(r[offset + 27] or 0)
        harq_nack_pct = round(nack_cnt / eval_cnt * 100.0, 2) if eval_cnt > 0 else None

        if raw_avg_bler is not None:
            bler_pct = round(raw_avg_bler * 100.0, 2) if (raw_max_bler is not None and raw_max_bler <= 1.0) else round(raw_avg_bler, 2)
        else:
            bler_pct = harq_nack_pct

        sch_err_rows = max(0, all_rows - v_rows) if err_c else 0
        sch_err_ratio_pct = round(sch_err_rows / all_rows * 100.0, 2) if (err_c and all_rows > 0) else None
        scissors_flag = bool(
            (m_rgap is not None and m_rgap >= 1.5)
            or (all_rgap is not None and all_rgap >= 1.5)
        )

        return {
            "valid_drb_rows": v_rows,
            "all_drb_rows": all_rows,
            "sch_err_rows": sch_err_rows,
            "sch_err_ratio_pct": sch_err_ratio_pct,
            "bler_pct": bler_pct,
            "harq_nack_ratio_pct": harq_nack_pct,
            "harq_nack_cnt": nack_cnt,
            "harq_eval_cnt": eval_cnt,
            "harq_dtx_or_invalid_cnt": dtx_invalid_cnt,
            "total_tb_bytes": round(tb_b, 2) if tb_b is not None else None,
            "total_alloc_rb": round(rb_n, 2) if rb_n is not None else None,
            "spectral_efficiency": se,
            "all_drb_total_tb_bytes": round(all_tb, 2) if all_tb is not None else None,
            "all_drb_total_alloc_rb": round(all_rb, 2) if all_rb is not None else None,
            "all_drb_spectral_efficiency": all_se,
            "weight_total_cnt": wt_t,
            "srs_weight_cnt": wt_s,
            "pmi_weight_cnt": wt_p,
            "openloop_weight_cnt": wt_o,
            "srs_weight_ratio_pct": round(wt_s / wt_t * 100.0, 2) if wt_t > 0 else None,
            "pmi_weight_ratio_pct": round(wt_p / wt_t * 100.0, 2) if wt_t > 0 else None,
            "openloop_weight_ratio_pct": round(wt_o / wt_t * 100.0, 2) if wt_t > 0 else None,
            "su_mu_total_cnt": sm_t,
            "su_cnt": sm_s,
            "mu_cnt": sm_m,
            "su_ratio_pct": round(sm_s / sm_t * 100.0, 2) if sm_t > 0 else None,
            "mu_ratio_pct": round(sm_m / sm_t * 100.0, 2) if sm_t > 0 else None,
            "mean_suRank": m_sur,
            "mean_schRank": m_shr,
            "mean_rank_gap": m_rgap,
            "mean_cw0SuMcs": m_sum,
            "mean_tb0SchMcs": m_shm,
            "all_drb_mean_suRank": all_sur,
            "all_drb_mean_schRank": all_shr,
            "all_drb_mean_rank_gap": all_rgap,
            "all_drb_mean_cw0SuMcs": all_sum,
            "all_drb_mean_tb0SchMcs": all_shm,
            "rank_scissors_flag": scissors_flag,
        }

    per_ambr: dict[str, dict[str, Any]] = {}
    per_crnti_all: dict[str, dict[str, Any]] = {}
    if crnti_c:
        cq = sql_ident(crnti_c)
        gs_rows = con.execute(
            f"""
            WITH _l2_base AS (
                SELECT
                    *,
                    TRIM(CAST({aq} AS VARCHAR)) AS __joint_ambr_key,
                    NULLIF(TRIM(CAST({cq} AS VARCHAR)), '') AS __joint_crnti_key
                FROM v_l2_537_valid
                WHERE {ds_cond}
                  AND {aq} IS NOT NULL AND TRIM(CAST({aq} AS VARCHAR)) != ''
                  AND ({drb_all_cond})
                  AND ({ov_where})
            )
            SELECT
                __joint_ambr_key AS ambr_key,
                __joint_crnti_key AS crnti_key,
                GROUPING(__joint_crnti_key) AS is_ambr_total,
                {agg_select_tail}
            FROM _l2_base
            GROUP BY GROUPING SETS ((__joint_ambr_key), (__joint_ambr_key, __joint_crnti_key))
            ORDER BY ambr_key, is_ambr_total DESC, crnti_key
            """
        ).fetchall()
        for r in gs_rows:
            ak = str(r[0])
            ck_raw = r[1]
            is_total = int(r[2] or 0) == 1
            if is_total:
                per_ambr[ak] = {"ambr": ak, **_unpack_kpi_row(3, r)}
            elif ck_raw is not None and str(ck_raw) != "":
                ck = str(ck_raw)
                c_kpi = {"ambr": ak, "crnti": ck, **_unpack_kpi_row(3, r)}
                if ak in per_ambr:
                    per_ambr[ak].setdefault("per_crnti", {})[ck] = c_kpi
                per_crnti_all[f"{ak}:{ck}"] = c_kpi
    else:
        rows = con.execute(
            f"""
            SELECT
                TRIM(CAST({aq} AS VARCHAR)) AS ambr_key,
                {agg_select_tail}
            FROM v_l2_537_valid
            WHERE {ds_cond}
              AND {aq} IS NOT NULL AND TRIM(CAST({aq} AS VARCHAR)) != ''
              AND ({drb_all_cond})
              AND ({ov_where})
            GROUP BY ambr_key
            ORDER BY ambr_key
            """
        ).fetchall()
        for r in rows:
            ak = str(r[0])
            per_ambr[ak] = {"ambr": ak, **_unpack_kpi_row(1, r)}

    ordered_per_ambr = {k: per_ambr[k] for k in sorted(per_ambr.keys(), key=_natural_ambr_sort_key)}
    return {
        "available": True,
        "filter": "schErrCode==0x0 AND schType==DRB (valid) + schType==DRB (all_drb dual-caliber)",
        "overlap_cropped": bool(overlap_bounds_ms),
        "per_ambr": ordered_per_ambr,
        "per_crnti": per_crnti_all,
    }


def _filter_epoch_consistency(
    records: list[tuple[int, str, str, int, Any]],
) -> list[tuple[int, str, str, int, Any]]:
    """防止同一序列中混入 2026 墙钟时间戳(>=1e11) 与 1970 相对槽号回退(<1e11) 造成横轴跨越数十年。"""
    wall_cnt = sum(1 for rec in records if rec[0] >= 100_000_000_000)
    if wall_cnt > 0 and wall_cnt < len(records):
        return [rec for rec in records if rec[0] >= 100_000_000_000]
    return records


def _sort_and_downsample(points: list[list[Any]], max_points: int) -> list[list[Any]]:
    if not points:
        return []
    pts_sorted = sorted(points, key=lambda p: p[0])
    return _stride_downsample(pts_sorted, max_points)


def _sort_and_downsample_with_prov(
    points: list[list[Any]],
    csv_times: list[Any],
    pointers: list[Any],
    max_points: int,
) -> tuple[list[list[Any]], dict[str, list[Any]]]:
    if not points:
        return [], {"csv_times": [], "pointers": []}
    n = len(points)
    order = sorted(range(n), key=lambda i: points[i][0])
    xs = [points[i][0] for i in order]
    ys = [float(points[i][1]) for i in order]
    cts = [csv_times[i] for i in order] if len(csv_times) == n else None
    ptrs = [pointers[i] for i in order] if len(pointers) == n else None
    xs_ds, ys_ds, cts_ds, ptrs_ds = downsample_xy_with_provenance(xs, ys, cts, ptrs, max_points=max_points)
    return [[x, y] for x, y in zip(xs_ds, ys_ds)], {"csv_times": cts_ds, "pointers": ptrs_ds}


def _l2_series_select_exprs(l2_cols: set[str]) -> str:
    tti_c = _ci_col(l2_cols, "tti", "uwTtiCnt1", "radio_slot")
    date_c = _ci_col(l2_cols, "uwDate", "date")
    time_c = _ci_col(l2_cols, "uwTime", "time", "timestamp")
    ts_ms_c = _ci_col(l2_cols, "ts_epoch_ms")
    wall_hms_c = _ci_col(l2_cols, "wall_time_hms")
    cell_c = _ci_col(l2_cols, "logicCellId", "cell_key", "cellId")
    sur_c = _ci_col(l2_cols, "suRank")
    shr_c = _ci_col(l2_cols, "schRank", "schedRank")
    sum_c = _ci_col(l2_cols, "cw0SuMcs")
    shm_c = _ci_col(l2_cols, "tb0SchMcs", "dlMcs")

    tti_expr = f"TRY_CAST({sql_ident(tti_c)} AS BIGINT)" if tti_c else "file_row_id"
    date_expr = f"CAST({sql_ident(date_c)} AS VARCHAR)" if date_c else "NULL"
    time_expr = f"CAST({sql_ident(time_c)} AS VARCHAR)" if time_c else "NULL"
    ts_ms_expr = f"TRY_CAST({sql_ident(ts_ms_c)} AS DOUBLE)" if ts_ms_c else "NULL"
    wall_hms_expr = f"CAST({sql_ident(wall_hms_c)} AS VARCHAR)" if wall_hms_c else "NULL"
    cell_expr = f"COALESCE(NULLIF(TRIM(CAST({sql_ident(cell_c)} AS VARCHAR)), ''), 'default_cell')" if cell_c else "'default_cell'"
    sur_expr = f"TRY_CAST({sql_ident(sur_c)} AS DOUBLE)" if sur_c else "NULL"
    shr_expr = f"TRY_CAST({sql_ident(shr_c)} AS DOUBLE)" if shr_c else "NULL"
    sum_expr = f"TRY_CAST({sql_ident(sum_c)} AS DOUBLE)" if sum_c else "NULL"
    shm_expr = f"TRY_CAST({sql_ident(shm_c)} AS DOUBLE)" if shm_c else "NULL"
    prov_exprs = ", ".join(build_provenance_select_exprs(l2_cols))

    return f"""
            {tti_expr} AS tti_ord,
            {date_expr} AS dt_v,
            {time_expr} AS tm_v,
            {sur_expr} AS su_rank,
            {shr_expr} AS sch_rank,
            {sum_expr} AS cw0_su_mcs,
            {shm_expr} AS tb0_sch_mcs,
            {cell_expr} AS cell_k,
            {ts_ms_expr} AS ts_ms,
            {wall_hms_expr} AS wall_hms,
            {prov_exprs}
    """


def _build_l2_series_from_rows(
    rows: list[tuple[Any, ...]],
    *,
    scs_khz: int = 30,
    max_points: int = 4000,
    file_idx_map: dict[str, int] | None = None,
) -> dict[str, Any]:
    fidx_map: dict[str, int] = file_idx_map if file_idx_map is not None else {}
    parsed_rows: list[tuple[int, str, str, int, Any]] = []
    for idx_r, r in enumerate(rows):
        ts_raw = r[8]
        if ts_raw is not None and not isinstance(ts_raw, bool) and math.isfinite(float(ts_raw)):
            x_ms = int(round(float(ts_raw)))
            wh = str(r[9]).strip() if r[9] is not None else ""
            hms = wh if wh else _ms_to_hms(x_ms)
        else:
            x_ms, hms = _parse_time_to_epoch_ms(r[1], r[2], fallback_tti=r[0], scs_khz=scs_khz)
        cell_k = str(r[7] or "default_cell").strip() or "default_cell"
        tti_val = int(r[0]) if r[0] is not None else idx_r
        parsed_rows.append((x_ms, hms, cell_k, tti_val, r))

    parsed_rows = _filter_epoch_consistency(parsed_rows)
    parsed_rows.sort(key=lambda item: (item[0], item[3]))

    def _new_bucket() -> dict[str, tuple[list[list[Any]], list[Any], list[Any]]]:
        return {
            "suRank": ([], [], []),
            "schRank": ([], [], []),
            "cw0SuMcs": ([], [], []),
            "tb0SchMcs": ([], [], []),
        }

    g_bkt = _new_bucket()
    by_cell: dict[str, dict[str, tuple[list[list[Any]], list[Any], list[Any]]]] = {}
    time_bounds: list[str] = []
    prov_end = 10 + len(PROVENANCE_COLS)

    for x_ms, hms, cell_k, _, r in parsed_rows:
        if not time_bounds:
            time_bounds = [hms, hms]
        else:
            time_bounds[1] = hms
        c_bkt = by_cell.setdefault(cell_k, _new_bucket())
        ct, ptr = (
            extract_provenance_from_tuple(r[10:prov_end], fidx_map)
            if len(r) >= prov_end
            else (None, None)
        )
        for col_idx, k_name in ((3, "suRank"), (4, "schRank"), (5, "cw0SuMcs"), (6, "tb0SchMcs")):
            if r[col_idx] is not None:
                pt = [x_ms, round(float(r[col_idx]), 4)]
                for bkt in (g_bkt, c_bkt):
                    pts_l, cts_l, ptrs_l = bkt[k_name]
                    pts_l.append(pt)
                    cts_l.append(ct)
                    ptrs_l.append(ptr)

    cells_sorted = sorted(by_cell.keys())
    g_rank_s: dict[str, list[list[Any]]] = {}
    g_rank_p: dict[str, dict[str, list[Any]]] = {}
    for k_name in ("suRank", "schRank"):
        pts_d, prov_d = _sort_and_downsample_with_prov(*g_bkt[k_name], max_points)
        g_rank_s[k_name] = pts_d
        g_rank_p[k_name] = prov_d
    g_mcs_s: dict[str, list[list[Any]]] = {}
    g_mcs_p: dict[str, dict[str, list[Any]]] = {}
    for k_name in ("cw0SuMcs", "tb0SchMcs"):
        pts_d, prov_d = _sort_and_downsample_with_prov(*g_bkt[k_name], max_points)
        g_mcs_s[k_name] = pts_d
        g_mcs_p[k_name] = prov_d

    rank_by_cell: dict[str, dict[str, list[list[Any]]]] = {}
    rank_by_cell_p: dict[str, dict[str, dict[str, list[Any]]]] = {}
    mcs_by_cell: dict[str, dict[str, list[list[Any]]]] = {}
    mcs_by_cell_p: dict[str, dict[str, dict[str, list[Any]]]] = {}
    for ck in cells_sorted:
        rank_by_cell[ck], rank_by_cell_p[ck] = {}, {}
        for k_name in ("suRank", "schRank"):
            pts_d, prov_d = _sort_and_downsample_with_prov(*by_cell[ck][k_name], max_points)
            rank_by_cell[ck][k_name] = pts_d
            rank_by_cell_p[ck][k_name] = prov_d
        mcs_by_cell[ck], mcs_by_cell_p[ck] = {}, {}
        for k_name in ("cw0SuMcs", "tb0SchMcs"):
            pts_d, prov_d = _sort_and_downsample_with_prov(*by_cell[ck][k_name], max_points)
            mcs_by_cell[ck][k_name] = pts_d
            mcs_by_cell_p[ck][k_name] = prov_d

    return {
        "available": True,
        "sample_count": len(parsed_rows),
        "time_bounds": time_bounds,
        "cells": cells_sorted,
        "rank_series": g_rank_s,
        "mcs_series": g_mcs_s,
        "rank_series_by_cell": rank_by_cell,
        "mcs_series_by_cell": mcs_by_cell,
        "rank_series_prov": g_rank_p,
        "mcs_series_prov": g_mcs_p,
        "rank_series_by_cell_prov": rank_by_cell_p,
        "mcs_series_by_cell_prov": mcs_by_cell_p,
        "file_idx_map": dict(fidx_map),
    }


def extract_l2_537_user_series(
    con: duckdb.DuckDBPyConnection,
    dataset_id: str | Sequence[str],
    ambr: str,
    l2_cols: set[str],
    *,
    scs_khz: int = 30,
    max_points: int = 4000,
    overlap_bounds_ms: tuple[int, int, str] | None = None,
    file_idx_map: dict[str, int] | None = None,
) -> dict[str, Any]:
    """步骤 3：按时间/tti 升序提取指定 AMBR 的有效 DRB 时序数据（图1: suRank/schRank；图2: cw0SuMcs/tb0SchMcs），并支持按小区区分与严格交集裁切。"""
    ambr_c = _ci_col(l2_cols, "ambr", "ueAmbr", "dlAmbr")
    if not ambr_c:
        return {"available": False, "cells": [], "rank_series": {}, "mcs_series": {}, "rank_series_by_cell": {}, "mcs_series_by_cell": {}}

    ds_cond = _ds_in_sql(dataset_id)
    ambr_lit = str(ambr).strip().replace("'", "''")
    drb_cond = _drb_valid_where_sql(l2_cols)
    ov_where = _overlap_sql_where(l2_cols, overlap_bounds_ms)
    aq = sql_ident(ambr_c)

    rows = con.execute(
        f"""
        SELECT
            {_l2_series_select_exprs(l2_cols)}
        FROM v_l2_537_valid
        WHERE {ds_cond}
          AND TRIM(CAST({aq} AS VARCHAR)) = '{ambr_lit}'
          AND ({drb_cond})
          AND ({ov_where})
        ORDER BY tti_ord ASC, file_row_id ASC
        """
    ).fetchall()
    return _build_l2_series_from_rows(rows, scs_khz=scs_khz, max_points=max_points, file_idx_map=file_idx_map)


def extract_l2_537_batch_series(
    con: duckdb.DuckDBPyConnection,
    dataset_id: str | Sequence[str],
    ambr_list: list[str],
    l2_cols: set[str],
    *,
    scs_khz: int = 30,
    max_points: int = 4000,
    overlap_bounds_ms: tuple[int, int, str] | None = None,
    cropped_ambrs: set[str] | None = None,
    file_idx_map: dict[str, int] | None = None,
) -> dict[str, dict[str, Any]]:
    """步骤 3（O(D) 批处理版）：单次 SQL 扫描批量提取指定出图 AMBR 集合的 L2 537 时序数据，
    支持同数据集内混合交集窗裁切（有 L1 匹配的 AMBR 严格裁切，无 L1 匹配的纯 L2 AMBR 保留全量）。"""
    clean_ambrs = [str(a).strip() for a in ambr_list if str(a).strip()]
    if not clean_ambrs:
        return {}
    ambr_c = _ci_col(l2_cols, "ambr", "ueAmbr", "dlAmbr")
    if not ambr_c:
        empty_obj = {
            "available": False,
            "cells": [],
            "rank_series": {},
            "mcs_series": {},
            "rank_series_by_cell": {},
            "mcs_series_by_cell": {},
        }
        return {ak: dict(empty_obj) for ak in clean_ambrs}

    ds_cond = _ds_in_sql(dataset_id)
    drb_cond = _drb_valid_where_sql(l2_cols)
    ov_where = _overlap_sql_where(l2_cols, overlap_bounds_ms)
    aq = sql_ident(ambr_c)
    ambr_in_sql = ", ".join("'" + ak.replace("'", "''") + "'" for ak in clean_ambrs)

    if ov_where == "TRUE":
        ov_clause = "TRUE"
    elif cropped_ambrs is None:
        ov_clause = f"({ov_where})"
    else:
        eff_cropped = [ak for ak in clean_ambrs if ak in cropped_ambrs]
        if not eff_cropped:
            ov_clause = "TRUE"
        elif len(eff_cropped) == len(clean_ambrs):
            ov_clause = f"({ov_where})"
        else:
            crop_in_sql = ", ".join("'" + ak.replace("'", "''") + "'" for ak in eff_cropped)
            ov_clause = f"(TRIM(CAST({aq} AS VARCHAR)) NOT IN ({crop_in_sql}) OR ({ov_where}))"

    rows = con.execute(
        f"""
        SELECT
            {_l2_series_select_exprs(l2_cols)},
            TRIM(CAST({aq} AS VARCHAR)) AS ambr_key
        FROM v_l2_537_valid
        WHERE {ds_cond}
          AND TRIM(CAST({aq} AS VARCHAR)) IN ({ambr_in_sql})
          AND ({drb_cond})
          AND ({ov_clause})
        ORDER BY ambr_key ASC, tti_ord ASC, file_row_id ASC
        """
    ).fetchall()

    rows_by_ambr: dict[str, list[tuple[Any, ...]]] = {ak: [] for ak in clean_ambrs}
    for r in rows:
        ak = str(r[-1])
        bucket = rows_by_ambr.get(ak)
        if bucket is not None:
            bucket.append(r[:-1])

    fidx_map = file_idx_map if file_idx_map is not None else {}
    return {
        ak: _build_l2_series_from_rows(
            rows_by_ambr[ak], scs_khz=scs_khz, max_points=max_points, file_idx_map=fidx_map
        )
        for ak in clean_ambrs
    }


def _in_tod_window(x_tod: int, lo_tod: int, hi_tod: int, tol_ms: int) -> bool:
    if lo_tod <= hi_tod:
        if lo_tod - tol_ms <= x_tod <= hi_tod + tol_ms:
            return True
        if lo_tod - tol_ms < 0 and x_tod >= (lo_tod - tol_ms) % _DAY_MS:
            return True
        if hi_tod + tol_ms >= _DAY_MS and x_tod <= (hi_tod + tol_ms) % _DAY_MS:
            return True
        return False
    return x_tod >= lo_tod - tol_ms or x_tod <= hi_tod + tol_ms


def _matches_crnti_windows(
    x_ms: int,
    x_scale: str,
    windows: list[tuple[int, int, str]],
    *,
    tol_ms: int,
    is_shared: bool,
) -> bool:
    """3 尺度时间窗兼容性判定（BUG-07）：完整日历墙钟直接比对、含 1970 ToD 按日内时间比对、相对 TTI/slot 仅限复用 CRNTI 过滤。"""
    for lo_raw, hi_raw, w_scale in windows:
        both_wall = x_ms >= _WALL_EPOCH_MIN_MS and lo_raw >= _WALL_EPOCH_MIN_MS and hi_raw >= _WALL_EPOCH_MIN_MS
        if both_wall:
            if (lo_raw - tol_ms) <= x_ms <= (hi_raw + tol_ms):
                return True
        elif x_scale in ("wall", "tod") and w_scale in ("wall", "tod"):
            if (hi_raw - lo_raw) >= _DAY_MS:
                return True
            if _in_tod_window(x_ms % _DAY_MS, lo_raw % _DAY_MS, hi_raw % _DAY_MS, tol_ms):
                return True
        else:
            if not is_shared:
                return True
            if (lo_raw - tol_ms) <= x_ms <= (hi_raw + tol_ms):
                return True
    return False


def _empty_l1_user_result(reason: str, unmatched_reason: str, feature_flag_field: str) -> dict[str, Any]:
    return {
        "available": False,
        "reason": reason,
        "cells": [],
        "summary": {
            "matched_srs_rows": 0,
            "raw_crnti_srs_rows": 0,
            "time_window_filtered_rows": 0,
            "feature_flag_field": feature_flag_field,
            "feature_flag_available": False,
            "feature_on_cnt": 0,
            "feature_off_cnt": 0,
            "feature_other_cnt": 0,
            "feature_null_cnt": 0,
            "feature_non_null_cnt": 0,
            "dtx_excluded_cnt": 0,
            "feature_evaluated_rows": 0,
            "feature_activation_ratio_pct": None,
            "feature_activation_ratio_incl_null_pct": None,
            "feature_null_ratio_pct": None,
            "l1_match_status": "no_srs_match",
            "l1_unmatched_reason": unmatched_reason,
            "per_crnti": {},
        },
        "series": {},
        "series_by_cell": {},
        "bwp_mark_lines": [],
        "bwp_mark_lines_by_cell": {},
    }


def _build_l1_srs_select_sql(
    l1_cols: set[str],
    crnti_c: str,
    feature_flag_field: str,
) -> tuple[str, str | None]:
    """构造单次 L1 SRS 扫描的规范 SELECT 投影列表，返回 (select_list_sql, resolved_flag_col)。"""
    cq = sql_ident(crnti_c)
    cell_key_c = _ci_col(l1_cols, "cell_key")
    logic_cell_c = _ci_col(l1_cols, "logicCellId")
    date_c = _ci_col(l1_cols, "uwDate", "date")
    time_c = _ci_col(l1_cols, "uwTime", "time", "timestamp")
    ts_ms_c = _ci_col(l1_cols, "ts_epoch_ms")
    wall_hms_c = _ci_col(l1_cols, "wall_time_hms")
    rsrp_c = _ci_col(l1_cols, "usrRsrp")
    sinr_c = _ci_col(l1_cols, "preSinr")
    ni_c = _ci_col(l1_cols, "srsUeNiDb")
    bwp_c = _ci_col(l1_cols, "bwpId")
    bwp_re_c = _ci_col(l1_cols, "bwpReConfigFlag")
    dtx_c = _ci_col(l1_cols, "resourceDtxStatus")
    flag_c = _ci_col(l1_cols, feature_flag_field) if feature_flag_field else None

    rho_cs = [_resolve_array_col(l1_cols, "cheReliaRho", i) for i in range(4)]
    bf_cs = [_resolve_array_col(l1_cols, "instBfSinrGain", i) for i in range(4)]
    port_cs = [_resolve_array_col(l1_cols, "portFreqRsrpUser", i) for i in range(4)]

    def _num(c: str | None) -> str:
        return f"TRY_CAST({sql_ident(c)} AS DOUBLE)" if c else "NULL"

    def _str(c: str | None) -> str:
        return f"CAST({sql_ident(c)} AS VARCHAR)" if c else "NULL"

    if cell_key_c and logic_cell_c:
        cell_expr = f"COALESCE(NULLIF(TRIM(CAST({sql_ident(cell_key_c)} AS VARCHAR)), ''), NULLIF(TRIM(CAST({sql_ident(logic_cell_c)} AS VARCHAR)), ''), 'default_cell')"
    elif cell_key_c:
        cell_expr = f"COALESCE(NULLIF(TRIM(CAST({sql_ident(cell_key_c)} AS VARCHAR)), ''), 'default_cell')"
    elif logic_cell_c:
        cell_expr = f"COALESCE(NULLIF(TRIM(CAST({sql_ident(logic_cell_c)} AS VARCHAR)), ''), 'default_cell')"
    else:
        cell_expr = "'default_cell'"

    prov_exprs = ", ".join(build_provenance_select_exprs(l1_cols))
    select_sql = f"""
            TRIM(CAST({cq} AS VARCHAR)) AS crnti_v,
            radio_slot,
            {_str(date_c)} AS dt_v,
            {_str(time_c)} AS tm_v,
            {_num(bwp_c)} AS bwp_id,
            {_num(bwp_re_c)} AS bwp_reconfig,
            {_num(dtx_c)} AS dtx_v,
            {_num(flag_c)} AS feat_flag,
            {_num(rsrp_c)} AS usr_rsrp,
            {_num(sinr_c)} AS pre_sinr,
            {_num(ni_c)} AS srs_ni,
            {_num(rho_cs[0])} AS rho0,
            {_num(rho_cs[1])} AS rho1,
            {_num(bf_cs[0])} AS bf0,
            {_num(bf_cs[1])} AS bf1,
            {_num(port_cs[0])} AS port0,
            {_num(port_cs[1])} AS port1,
            {_num(port_cs[2])} AS port2,
            {_num(port_cs[3])} AS port3,
            {cell_expr} AS cell_k,
            file_row_id,
            {_num(rho_cs[2])} AS rho2,
            {_num(rho_cs[3])} AS rho3,
            {_num(bf_cs[2])} AS bf2,
            {_num(bf_cs[3])} AS bf3,
            {_num(ts_ms_c)} AS ts_ms,
            {_str(wall_hms_c)} AS wall_hms,
            {prov_exprs}
    """
    return select_sql, flag_c


def _aggregate_l1_rows_for_ambr(
    rows: list[tuple[Any, ...]],
    ambr_entry: dict[str, Any],
    *,
    flag_c: str | None,
    feature_flag_field: str = "codeUsrSpfFlag",
    shared_crntis: set[str] | None = None,
    time_window_tol_ms: int = 0,
    overlap_bounds_ms: tuple[int, int, str] | None = None,
    scs_khz: int = 30,
    max_points: int = 4000,
    cov_status: str = "complete",
    build_series: bool = True,
    file_idx_map: dict[str, int] | None = None,
) -> dict[str, Any]:
    fidx_map: dict[str, int] = file_idx_map if file_idx_map is not None else {}
    crnti_entries = ambr_entry.get("crntis") or []
    crnti_list = [str(c["crnti"]) for c in crnti_entries]

    # V-72 Decision 2: 墙钟存在时严格执行零 padding (tol_ms=0) 的 L1∩L2 交集过滤，杜绝 ±2s 非重叠泄露；
    # 仅在纯相对 TTI/slot 模式下对复用 CRNTI 保留容差。
    shared_set = shared_crntis or set()
    tol_ms = max(0, int(time_window_tol_ms))
    crnti_windows: dict[str, list[tuple[int, int, str]]] = {}
    for ce in crnti_entries:
        st_ms = int(ce["start_epoch_ms"])
        ed_ms = int(ce["end_epoch_ms"])
        lo_raw, hi_raw = (st_ms, ed_ms) if st_ms <= ed_ms else (ed_ms, st_ms)
        w_scale = str(ce.get("time_scale") or "")
        if not w_scale:
            w_scale = "wall" if (lo_raw >= _WALL_EPOCH_MIN_MS and hi_raw >= _WALL_EPOCH_MIN_MS) else "unknown"
        crnti_windows.setdefault(str(ce["crnti"]), []).append((lo_raw, hi_raw, w_scale))

    ov_win_list = [overlap_bounds_ms] if overlap_bounds_ms is not None else []

    # 先解析墙钟门禁坐标，绘图/排序优先使用高精 ts_epoch_ms 避免同秒叠点
    raw_crnti_srs_rows = len(rows)
    time_window_filtered_rows = 0
    parsed_l1: list[tuple[int, str, str, int, Any]] = []
    for r in rows:
        ck = str(r[0])
        wall_ms, wall_hms_parsed, x_scale = _parse_time_with_kind(r[2], r[3], fallback_tti=r[1], scs_khz=scs_khz)
        # 严格全局 L1∩L2 交集窗裁剪（若存在墙钟交集）
        if ov_win_list and x_scale in ("wall", "tod"):
            if not _matches_crnti_windows(wall_ms, x_scale, ov_win_list, tol_ms=0, is_shared=True):
                time_window_filtered_rows += 1
                continue
        if ck in crnti_windows:
            eff_tol = tol_ms if x_scale in ("wall", "tod") else max(tol_ms, 2000)
            if not _matches_crnti_windows(
                wall_ms, x_scale, crnti_windows[ck], tol_ms=eff_tol, is_shared=(ck in shared_set)
            ):
                time_window_filtered_rows += 1
                continue
        ts_raw = r[25]
        if ts_raw is not None and not isinstance(ts_raw, bool) and math.isfinite(float(ts_raw)):
            x_ms = int(round(float(ts_raw)))
            wh = str(r[26]).strip() if r[26] is not None else ""
            hms = wh if wh else (wall_hms_parsed or _ms_to_hms(x_ms))
        else:
            x_ms, hms = wall_ms, wall_hms_parsed
        cell_k = str(r[19] or "default_cell").strip() or "default_cell"
        rslot_i = int(r[1]) if r[1] is not None else 0
        parsed_l1.append((x_ms, hms, cell_k, rslot_i, r))

    parsed_l1 = _filter_epoch_consistency(parsed_l1)
    parsed_l1.sort(key=lambda item: (item[2], item[0], item[3], int(item[4][20] or 0)))

    # 聚合指标容器（支持 2 流与 4 流自适应 + per_crnti 细粒度拆分）
    rsrp_vals: list[float] = []
    sinr_vals: list[float] = []
    ni_vals: list[float] = []
    rho_vals: list[list[float]] = [[], [], [], []]
    bf_vals: list[list[float]] = [[], [], [], []]
    port_vals: list[list[float]] = [[], [], [], []]
    crnti_stats: dict[str, dict[str, Any]] = {}

    def _crnti_bucket(ck_str: str) -> dict[str, Any]:
        b = crnti_stats.get(ck_str)
        if b is None:
            b = {
                "matched_srs_rows": 0,
                "rsrp": [],
                "sinr": [],
                "ni": [],
                "bf0": [],
                "rho0": [],
                "flag_on": 0,
                "flag_off": 0,
                "flag_other": 0,
                "flag_null": 0,
                "dtx_excl": 0,
            }
            crnti_stats[ck_str] = b
        return b

    flag_on = 0
    flag_off = 0
    flag_other = 0
    flag_null = 0
    dtx_excl = 0

    # 全局与分小区时序点容器（每条序列同步维护 (pts, csv_times, pointers) 三元组）
    def _new_triple() -> tuple[list[list[Any]], list[Any], list[Any]]:
        return ([], [], [])

    rho_pts = [_new_triple() for _ in range(4)]
    bf_pts = [_new_triple() for _ in range(4)]
    port_pts = [_new_triple() for _ in range(4)]
    flag_pts = _new_triple()

    cell_buckets: dict[str, dict[str, Any]] = {}

    def _cell_bucket(cell_k: str) -> dict[str, Any]:
        b = cell_buckets.get(cell_k)
        if b is None:
            b = {
                "rhos": [_new_triple() for _ in range(4)],
                "bfs": [_new_triple() for _ in range(4)],
                "ports": [_new_triple() for _ in range(4)],
                "flag": _new_triple(),
                "bwp_marks": [],
                "seen_marks": set(),
            }
            cell_buckets[cell_k] = b
        return b

    bwp_mark_lines: list[dict[str, Any]] = []
    seen_bwp_marks: set[tuple[str, int, str]] = set()
    prev_bwp_by_cell_crnti: dict[tuple[str, str], int] = {}
    bwp_seen_vals: set[int] = set()
    bwp_switch_cnt = 0
    bwp_reconfig_cnt = 0
    matched_rows = 0
    prov_start = 27
    prov_end = prov_start + len(PROVENANCE_COLS)

    for x_ms, hms, cell_k, _, r in parsed_l1:
        ck = str(r[0])
        cb = _cell_bucket(cell_k)
        ub = _crnti_bucket(ck)
        matched_rows += 1
        ub["matched_srs_rows"] += 1
        ct, ptr = (
            extract_provenance_from_tuple(r[prov_start:prov_end], fidx_map)
            if len(r) >= prov_end
            else (None, None)
        )

        # 1) 按 (cell_k, crnti) 独立检测 bwpId 切换与 bwpReConfigFlag==1 竖虚线，杜绝跨小区误判
        bwp_v = int(round(float(r[4]))) if r[4] is not None else None
        if bwp_v is not None:
            bwp_seen_vals.add(bwp_v)
            bwp_key = (cell_k, ck)
            if bwp_key in prev_bwp_by_cell_crnti and prev_bwp_by_cell_crnti[bwp_key] != bwp_v:
                bwp_switch_cnt += 1
                mk_c = (x_ms, "bwp_switch")
                if mk_c not in cb["seen_marks"]:
                    cb["seen_marks"].add(mk_c)
                    ml_obj = {
                        "x_ms": x_ms,
                        "wall_time": hms,
                        "kind": "bwp_switch",
                        "label": f"BWP {prev_bwp_by_cell_crnti[bwp_key]}→{bwp_v}",
                        "cell_key": cell_k,
                    }
                    cb["bwp_marks"].append(ml_obj)
                    if (cell_k, x_ms, "bwp_switch") not in seen_bwp_marks:
                        seen_bwp_marks.add((cell_k, x_ms, "bwp_switch"))
                        bwp_mark_lines.append(ml_obj)
            prev_bwp_by_cell_crnti[bwp_key] = bwp_v

        if r[5] is not None and int(round(float(r[5]))) == 1:
            bwp_reconfig_cnt += 1
            mk_c = (x_ms, "bwp_reconfig")
            if mk_c not in cb["seen_marks"]:
                cb["seen_marks"].add(mk_c)
                ml_obj = {
                    "x_ms": x_ms,
                    "wall_time": hms,
                    "kind": "bwp_reconfig",
                    "label": "bwpReConfig=1",
                    "cell_key": cell_k,
                }
                cb["bwp_marks"].append(ml_obj)
                if (cell_k, x_ms, "bwp_reconfig") not in seen_bwp_marks:
                    seen_bwp_marks.add((cell_k, x_ms, "bwp_reconfig"))
                    bwp_mark_lines.append(ml_obj)

        # 2) 特性标志位统计（遵循 DTX 排除规范；严格区分 ON/OFF/OTHER/NULL，防止 NULL 稀释生效比例）
        is_dtx = r[6] is not None and float(r[6]) != 0.0
        if is_dtx:
            dtx_excl += 1
            ub["dtx_excl"] += 1
        else:
            if flag_c:
                if r[7] is None:
                    flag_null += 1
                    ub["flag_null"] += 1
                elif float(r[7]) == 1.0:
                    flag_on += 1
                    ub["flag_on"] += 1
                elif float(r[7]) == 0.0:
                    flag_off += 1
                    ub["flag_off"] += 1
                else:
                    flag_other += 1
                    ub["flag_other"] += 1
            else:
                flag_null += 1
                ub["flag_null"] += 1

        if flag_c and r[7] is not None:
            fpt = [x_ms, round(float(r[7]), 3)]
            for tr in (flag_pts, cb["flag"]):
                tr[0].append(fpt)
                tr[1].append(ct)
                tr[2].append(ptr)

        # 3) 4.1 核心均值统计（usrRsrp, preSinr, srsUeNiDb）
        if r[8] is not None:
            fv = float(r[8])
            rsrp_vals.append(fv)
            ub["rsrp"].append(fv)
        if r[9] is not None:
            fv = float(r[9])
            sinr_vals.append(fv)
            ub["sinr"].append(fv)
        if r[10] is not None:
            fv = float(r[10])
            ni_vals.append(fv)
            ub["ni"].append(fv)

        # 4) 4.2 cheReliaRho[0..3]（v_l1_srs_valid 已按 v1.yaml 缩放到 [0,1] 时防二次除法）
        for s_idx, raw_rho in ((0, r[11]), (1, r[12]), (2, r[21]), (3, r[22])):
            if raw_rho is not None:
                raw_v = float(raw_rho)
                v_norm = round(raw_v / 32767.0 if abs(raw_v) > 1.5 else raw_v, 5)
                rho_vals[s_idx].append(v_norm)
                if s_idx == 0:
                    ub["rho0"].append(v_norm)
                pt = [x_ms, v_norm]
                for tr in (rho_pts[s_idx], cb["rhos"][s_idx]):
                    tr[0].append(pt)
                    tr[1].append(ct)
                    tr[2].append(ptr)

        # 5) 4.3 instBfSinrGain[0..3]
        for s_idx, raw_bf in ((0, r[13]), (1, r[14]), (2, r[23]), (3, r[24])):
            if raw_bf is not None:
                g_v = round(float(raw_bf), 4)
                bf_vals[s_idx].append(g_v)
                if s_idx == 0:
                    ub["bf0"].append(g_v)
                pt = [x_ms, g_v]
                for tr in (bf_pts[s_idx], cb["bfs"][s_idx]):
                    tr[0].append(pt)
                    tr[1].append(ct)
                    tr[2].append(ptr)

        # 6) 4.4 portFreqRsrpUser[0..3]
        for p_idx in range(4):
            pv = r[15 + p_idx]
            if pv is not None:
                fp = round(float(pv), 4)
                port_vals[p_idx].append(fp)
                pt = [x_ms, fp]
                for tr in (port_pts[p_idx], cb["ports"][p_idx]):
                    tr[0].append(pt)
                    tr[1].append(ct)
                    tr[2].append(ptr)

    def _mean(arr: list[float]) -> float | None:
        return round(sum(arr) / len(arr), 4) if arr else None

    def _lin_mean_db(arr: list[float]) -> float | None:
        valid = [v for v in arr if math.isfinite(v) and -200.0 <= v <= 100.0]
        if not valid:
            return None
        lin = sum(10.0 ** (v / 10.0) for v in valid) / len(valid)
        if not math.isfinite(lin) or lin <= 0.0:
            return None
        val = 10.0 * math.log10(max(lin, 1e-18))
        return round(val, 4) if math.isfinite(val) else None

    # V-42: 主口径严格按非空有效样本 (ON + OFF + OTHER) 计算生效比例，杜绝 NULL 空行稀释分母；
    # 同时保留含空全量参考比例与 NULL 占比供核对，并明确输出 L1 SRS 匹配状态与未匹配原因。
    non_null_rows = flag_on + flag_off + flag_other
    eval_rows = non_null_rows + flag_null
    act_pct = round(flag_on / non_null_rows * 100.0, 2) if (flag_c and non_null_rows > 0) else None
    act_pct_incl_null = round(flag_on / eval_rows * 100.0, 2) if (flag_c and eval_rows > 0) else None
    null_ratio_pct = round(flag_null / eval_rows * 100.0, 2) if eval_rows > 0 else None

    per_crnti_summary: dict[str, dict[str, Any]] = {}
    for ck_k in sorted(crnti_stats.keys()):
        ub = crnti_stats[ck_k]
        u_nn = ub["flag_on"] + ub["flag_off"] + ub["flag_other"]
        per_crnti_summary[ck_k] = {
            "crnti": ck_k,
            "matched_srs_rows": ub["matched_srs_rows"],
            "mean_usrRsrp": _mean(ub["rsrp"]),
            "linear_mean_usrRsrp": _lin_mean_db(ub["rsrp"]),
            "mean_preSinr": _mean(ub["sinr"]),
            "mean_srsUeNiDb": _mean(ub["ni"]),
            "linear_mean_srsUeNiDb": _lin_mean_db(ub["ni"]),
            "mean_instBfSinrGain_0": _mean(ub["bf0"]),
            "mean_cheReliaRho_0_norm": _mean(ub["rho0"]),
            "feature_activation_ratio_pct": round(ub["flag_on"] / u_nn * 100.0, 2) if (flag_c and u_nn > 0) else None,
        }

    crnti_preview = ", ".join(crnti_list[:5]) + (f" 等共{len(crnti_list)}个" if len(crnti_list) > 5 else "")
    if matched_rows == 0:
        l1_match_status = "no_srs_match"
        if raw_crnti_srs_rows > 0 and time_window_filtered_rows > 0:
            l1_unmatched_reason = (
                f"关联 CRNTI ({crnti_preview}) 在 SRS 中有 {raw_crnti_srs_rows} 行，"
                f"但均不在该 AMBR 537 活跃时间窗内（已防串户过滤 {time_window_filtered_rows} 行）"
            )
        else:
            l1_unmatched_reason = f"关联 CRNTI ({crnti_preview}) 在 L1 SRS 有效跟踪中无任何匹配样本"
    elif not flag_c:
        l1_match_status = "flag_col_missing"
        l1_unmatched_reason = f"L1 SRS 缺少特性标志位列 {feature_flag_field}"
    elif non_null_rows == 0:
        l1_match_status = "matched_flag_all_null"
        if eval_rows == 0:
            l1_unmatched_reason = f"匹配 {matched_rows} 行 SRS，但全部被 DTX 剔除（{dtx_excl} 行），非空有效样本为 0"
        else:
            l1_unmatched_reason = (
                f"匹配 {matched_rows} 行 SRS（去 DTX 后 {eval_rows} 行），但 {flag_c} 全为空(NULL={flag_null})，无法计算非空生效比例"
            )
    else:
        l1_match_status = "matched_with_flag"
        l1_unmatched_reason = None

    cells_sorted = sorted(cell_buckets.keys())
    rho_active_k = 4 if (rho_vals[2] or rho_vals[3]) else 2
    bf_active_k = 4 if (bf_vals[2] or bf_vals[3]) else 2

    summary: dict[str, Any] = {
        "matched_srs_rows": matched_rows,
        "raw_crnti_srs_rows": raw_crnti_srs_rows,
        "time_window_filtered_rows": time_window_filtered_rows,
        "cells": cells_sorted,
        "cell_count": len(cells_sorted),
        "coverage_status": cov_status,
        "feature_flag_field": flag_c or feature_flag_field,
        "feature_flag_available": bool(flag_c),
        "feature_on_cnt": flag_on,
        "feature_off_cnt": flag_off,
        "feature_other_cnt": flag_other,
        "feature_null_cnt": flag_null,
        "feature_non_null_cnt": non_null_rows,
        "dtx_excluded_cnt": dtx_excl,
        "feature_evaluated_rows": eval_rows,
        "feature_activation_ratio_pct": act_pct,
        "feature_activation_ratio_incl_null_pct": act_pct_incl_null,
        "feature_null_ratio_pct": null_ratio_pct,
        "l1_match_status": l1_match_status,
        "l1_unmatched_reason": l1_unmatched_reason,
        "mean_usrRsrp": _mean(rsrp_vals),
        "linear_mean_usrRsrp": _lin_mean_db(rsrp_vals),
        "mean_preSinr": _mean(sinr_vals),
        "mean_srsUeNiDb": _mean(ni_vals),
        "linear_mean_srsUeNiDb": _lin_mean_db(ni_vals),
        "mean_cheReliaRho_0_norm": _mean(rho_vals[0]),
        "mean_cheReliaRho_1_norm": _mean(rho_vals[1]),
        "mean_instBfSinrGain_0": _mean(bf_vals[0]),
        "mean_instBfSinrGain_1": _mean(bf_vals[1]),
        "mean_portFreqRsrpUser_0": _mean(port_vals[0]),
        "mean_portFreqRsrpUser_1": _mean(port_vals[1]),
        "mean_portFreqRsrpUser_2": _mean(port_vals[2]),
        "mean_portFreqRsrpUser_3": _mean(port_vals[3]),
        "linear_mean_portFreqRsrpUser_0": _lin_mean_db(port_vals[0]),
        "linear_mean_portFreqRsrpUser_1": _lin_mean_db(port_vals[1]),
        "linear_mean_portFreqRsrpUser_2": _lin_mean_db(port_vals[2]),
        "linear_mean_portFreqRsrpUser_3": _lin_mean_db(port_vals[3]),
        "cheReliaRho_active_streams": rho_active_k,
        "instBfSinrGain_active_streams": bf_active_k,
        "bwp_switch_count": bwp_switch_cnt,
        "bwp_reconfig_count": bwp_reconfig_cnt,
        "bwp_values": sorted(bwp_seen_vals),
        "per_crnti": per_crnti_summary,
    }
    if rho_active_k > 2:
        summary["mean_cheReliaRho_2_norm"] = _mean(rho_vals[2])
        summary["mean_cheReliaRho_3_norm"] = _mean(rho_vals[3])
    if bf_active_k > 2:
        summary["mean_instBfSinrGain_2"] = _mean(bf_vals[2])
        summary["mean_instBfSinrGain_3"] = _mean(bf_vals[3])

    bwp_marks_by_cell: dict[str, list[dict[str, Any]]] = {
        cell_k: sorted(cell_buckets[cell_k]["bwp_marks"], key=lambda m: m["x_ms"])[:40]
        for cell_k in cells_sorted
    }
    if not build_series:
        return {
            "available": True,
            "cells": cells_sorted,
            "summary": summary,
            "bwp_mark_lines": sorted(bwp_mark_lines, key=lambda m: m["x_ms"])[:40],
            "bwp_mark_lines_by_cell": bwp_marks_by_cell,
            "series": {},
            "series_by_cell": {},
        }

    def _ds_triple(tr: tuple[list[list[Any]], list[Any], list[Any]]) -> tuple[list[list[Any]], dict[str, list[Any]]]:
        return _sort_and_downsample_with_prov(tr[0], tr[1], tr[2], max_points)

    flag_ds, flag_prov = _ds_triple(flag_pts) if flag_pts[0] else ([], {"csv_times": [], "pointers": []})
    series_by_cell: dict[str, Any] = {}
    series_by_cell_prov: dict[str, Any] = {}
    for cell_k in cells_sorted:
        cb = cell_buckets[cell_k]
        c_flag_ds, c_flag_prov = _ds_triple(cb["flag"]) if cb["flag"][0] else ([], {"csv_times": [], "pointers": []})
        c_rho_map: dict[str, Any] = {}
        c_rho_prov: dict[str, Any] = {}
        for i in range(rho_active_k):
            pts_d, prov_d = _ds_triple(cb["rhos"][i])
            c_rho_map[f"cheReliaRho[{i}]"] = pts_d
            c_rho_prov[f"cheReliaRho[{i}]"] = prov_d
        c_rho_map["feature_flag"] = c_flag_ds
        c_rho_prov["feature_flag"] = c_flag_prov

        c_bf_map: dict[str, Any] = {}
        c_bf_prov: dict[str, Any] = {}
        for i in range(bf_active_k):
            pts_d, prov_d = _ds_triple(cb["bfs"][i])
            c_bf_map[f"instBfSinrGain[{i}]"] = pts_d
            c_bf_prov[f"instBfSinrGain[{i}]"] = prov_d
        c_bf_map["feature_flag"] = c_flag_ds
        c_bf_prov["feature_flag"] = c_flag_prov

        c_port_map: dict[str, Any] = {}
        c_port_prov: dict[str, Any] = {}
        for i in range(4):
            pts_d, prov_d = _ds_triple(cb["ports"][i])
            c_port_map[f"portFreqRsrpUser[{i}]"] = pts_d
            c_port_prov[f"portFreqRsrpUser[{i}]"] = prov_d
        c_port_map["feature_flag"] = c_flag_ds
        c_port_prov["feature_flag"] = c_flag_prov

        series_by_cell[cell_k] = {
            "cheReliaRho_norm": c_rho_map,
            "instBfSinrGain": c_bf_map,
            "portFreqRsrpUser": c_port_map,
        }
        series_by_cell_prov[cell_k] = {
            "cheReliaRho_norm": c_rho_prov,
            "instBfSinrGain": c_bf_prov,
            "portFreqRsrpUser": c_port_prov,
        }

    g_rho_map: dict[str, Any] = {}
    g_rho_prov: dict[str, Any] = {}
    for i in range(rho_active_k):
        pts_d, prov_d = _ds_triple(rho_pts[i])
        g_rho_map[f"cheReliaRho[{i}]"] = pts_d
        g_rho_prov[f"cheReliaRho[{i}]"] = prov_d
    g_rho_map["feature_flag"] = flag_ds
    g_rho_prov["feature_flag"] = flag_prov

    g_bf_map: dict[str, Any] = {}
    g_bf_prov: dict[str, Any] = {}
    for i in range(bf_active_k):
        pts_d, prov_d = _ds_triple(bf_pts[i])
        g_bf_map[f"instBfSinrGain[{i}]"] = pts_d
        g_bf_prov[f"instBfSinrGain[{i}]"] = prov_d
    g_bf_map["feature_flag"] = flag_ds
    g_bf_prov["feature_flag"] = flag_prov

    g_port_map: dict[str, Any] = {}
    g_port_prov: dict[str, Any] = {}
    for i in range(4):
        pts_d, prov_d = _ds_triple(port_pts[i])
        g_port_map[f"portFreqRsrpUser[{i}]"] = pts_d
        g_port_prov[f"portFreqRsrpUser[{i}]"] = prov_d
    g_port_map["feature_flag"] = flag_ds
    g_port_prov["feature_flag"] = flag_prov

    return {
        "available": True,
        "cells": cells_sorted,
        "summary": summary,
        "bwp_mark_lines": sorted(bwp_mark_lines, key=lambda m: m["x_ms"])[:40],
        "bwp_mark_lines_by_cell": bwp_marks_by_cell,
        "series": {
            "cheReliaRho_norm": g_rho_map,
            "instBfSinrGain": g_bf_map,
            "portFreqRsrpUser": g_port_map,
        },
        "series_by_cell": series_by_cell,
        "series_prov": {
            "cheReliaRho_norm": g_rho_prov,
            "instBfSinrGain": g_bf_prov,
            "portFreqRsrpUser": g_port_prov,
        },
        "series_by_cell_prov": series_by_cell_prov,
        "file_idx_map": dict(fidx_map),
    }


def compute_l1_srs_user_summary_and_series(
    con: duckdb.DuckDBPyConnection,
    dataset_id: str | Sequence[str],
    ambr_entry: dict[str, Any],
    l1_cols: set[str],
    *,
    feature_flag_field: str = "codeUsrSpfFlag",
    shared_crntis: set[str] | None = None,
    time_window_tol_ms: int = 0,
    overlap_bounds_ms: tuple[int, int, str] | None = None,
    scs_khz: int = 30,
    max_points: int = 4000,
    audit_cnt: int | None = None,
    file_idx_map: dict[str, int] | None = None,
) -> dict[str, Any]:
    """步骤 4：根据 AMBR 对应的全部 CRNTI（及严格交集活跃时间段）统计 L1 SRS 汇总指标（含 per_crnti 拆分）
    与 3 组按小区区分、按墙钟升序对齐的纯散点时序数据，并按 (小区, CRNTI) 独立检测 bwpId 切换点或 bwpReConfigFlag==1。
    """
    crnti_c = _ci_col(l1_cols, "crnti")
    if not crnti_c:
        return _empty_l1_user_result(
            "L1 SRS 缺少 crnti 列",
            "L1 SRS 数据缺少 crnti 列，无法按 CRNTI 关联该 AMBR",
            feature_flag_field,
        )

    crnti_entries = ambr_entry.get("crntis") or []
    crnti_list = [str(c["crnti"]) for c in crnti_entries]
    if not crnti_list:
        return _empty_l1_user_result(
            "AMBR 未关联到任何 crnti",
            "537 跟踪中该 AMBR 未关联到有效 crnti",
            feature_flag_field,
        )

    ds_cond = _ds_in_sql(dataset_id)
    cq = sql_ident(crnti_c)
    crnti_in_sql = ", ".join("'" + c.replace("'", "''") + "'" for c in crnti_list)
    select_sql, flag_c = _build_l1_srs_select_sql(l1_cols, crnti_c, feature_flag_field)

    rows = con.execute(
        f"""
        SELECT
            {select_sql}
        FROM v_l1_srs_valid
        WHERE {ds_cond}
          AND TRIM(CAST({cq} AS VARCHAR)) IN ({crnti_in_sql})
        ORDER BY radio_slot ASC, file_row_id ASC
        """
    ).fetchall()

    if audit_cnt is None:
        try:
            eff_aud_cnt = int(con.execute(f"SELECT COUNT(*) FROM v_audit_rows WHERE {ds_cond}").fetchone()[0])
        except Exception:
            eff_aud_cnt = 0
    else:
        eff_aud_cnt = int(audit_cnt)
    cov_status = "partial" if eff_aud_cnt > 0 else "complete"

    return _aggregate_l1_rows_for_ambr(
        rows,
        ambr_entry,
        flag_c=flag_c,
        feature_flag_field=feature_flag_field,
        shared_crntis=shared_crntis,
        time_window_tol_ms=time_window_tol_ms,
        overlap_bounds_ms=overlap_bounds_ms,
        scs_khz=scs_khz,
        max_points=max_points,
        cov_status=cov_status,
        build_series=True,
        file_idx_map=file_idx_map,
    )


def compute_l1_srs_batch_summary_and_series(
    con: duckdb.DuckDBPyConnection,
    dataset_id: str | Sequence[str],
    ambr_entries: dict[str, dict[str, Any]],
    l1_cols: set[str],
    *,
    feature_flag_field: str = "codeUsrSpfFlag",
    shared_crntis: set[str] | None = None,
    time_window_tol_ms: int = 0,
    overlap_bounds_ms: tuple[int, int, str] | None = None,
    scs_khz: int = 30,
    max_points: int = 4000,
    audit_cnt: int | None = None,
    build_series: bool = True,
    series_ambrs: set[str] | None = None,
    file_idx_map: dict[str, int] | None = None,
) -> dict[str, dict[str, Any]]:
    """步骤 4（O(D) 批处理版）：单次 SQL 扫描整份数据集的 L1 SRS 行，并在内存中按 AMBR 关联全部 CRNTI
    完成精确聚合与时序提取，消除 O(K*D) N+1 SQL 与重复 v_audit_rows 查询，数值口径与单 AMBR 入口 100% 一致。"""
    if not ambr_entries:
        return {}

    crnti_c = _ci_col(l1_cols, "crnti")
    if not crnti_c:
        return {
            ak: _empty_l1_user_result(
                "L1 SRS 缺少 crnti 列",
                "L1 SRS 数据缺少 crnti 列，无法按 CRNTI 关联该 AMBR",
                feature_flag_field,
            )
            for ak in ambr_entries
        }

    all_crntis_set: set[str] = set()
    for entry in ambr_entries.values():
        for ce in (entry.get("crntis") or []):
            ck = str(ce.get("crnti") or "").strip()
            if ck:
                all_crntis_set.add(ck)

    if not all_crntis_set:
        return {
            ak: _empty_l1_user_result(
                "AMBR 未关联到任何 crnti",
                "537 跟踪中该 AMBR 未关联到有效 crnti",
                feature_flag_field,
            )
            for ak in ambr_entries
        }

    ds_cond = _ds_in_sql(dataset_id)
    cq = sql_ident(crnti_c)
    select_sql, flag_c = _build_l1_srs_select_sql(l1_cols, crnti_c, feature_flag_field)

    all_crntis_sorted = sorted(all_crntis_set)
    if len(all_crntis_sorted) <= 1000:
        crnti_in_sql = ", ".join("'" + c.replace("'", "''") + "'" for c in all_crntis_sorted)
        crnti_where = f"AND TRIM(CAST({cq} AS VARCHAR)) IN ({crnti_in_sql})"
    else:
        crnti_where = f"AND {cq} IS NOT NULL"

    rows = con.execute(
        f"""
        SELECT
            {select_sql}
        FROM v_l1_srs_valid
        WHERE {ds_cond}
          {crnti_where}
        ORDER BY radio_slot ASC, file_row_id ASC
        """
    ).fetchall()

    if audit_cnt is None:
        try:
            eff_aud_cnt = int(con.execute(f"SELECT COUNT(*) FROM v_audit_rows WHERE {ds_cond}").fetchone()[0])
        except Exception:
            eff_aud_cnt = 0
    else:
        eff_aud_cnt = int(audit_cnt)
    cov_status = "partial" if eff_aud_cnt > 0 else "complete"

    rows_by_crnti: dict[str, list[tuple[Any, ...]]] = {}
    for r in rows:
        ck = str(r[0])
        if ck in all_crntis_set:
            rows_by_crnti.setdefault(ck, []).append(r)

    fidx_map = file_idx_map if file_idx_map is not None else {}
    results: dict[str, dict[str, Any]] = {}
    for ak, entry in ambr_entries.items():
        crnti_entries = entry.get("crntis") or []
        crnti_list = [str(c["crnti"]) for c in crnti_entries if str(c.get("crnti") or "").strip()]
        if not crnti_list:
            results[ak] = _empty_l1_user_result(
                "AMBR 未关联到任何 crnti",
                "537 跟踪中该 AMBR 未关联到有效 crnti",
                feature_flag_field,
            )
            continue
        if len(crnti_list) == 1:
            ambr_rows = rows_by_crnti.get(crnti_list[0], [])
        else:
            ambr_rows = []
            seen_cks: set[str] = set()
            for ck in crnti_list:
                if ck not in seen_cks:
                    seen_cks.add(ck)
                    ambr_rows.extend(rows_by_crnti.get(ck, []))
        want_series = build_series and (series_ambrs is None or ak in series_ambrs)
        results[ak] = _aggregate_l1_rows_for_ambr(
            ambr_rows,
            entry,
            flag_c=flag_c,
            feature_flag_field=feature_flag_field,
            shared_crntis=shared_crntis,
            time_window_tol_ms=time_window_tol_ms,
            overlap_bounds_ms=overlap_bounds_ms,
            scs_khz=scs_khz,
            max_points=max_points,
            cov_status=cov_status,
            build_series=want_series,
            file_idx_map=fidx_map,
        )
    return results


def compare_joint_ambr_ab(
    ds_a: dict[str, Any],
    ds_b: dict[str, Any],
    *,
    label_a: str = "Arm A",
    label_b: str = "Arm B",
) -> dict[str, Any]:
    """步骤 5：拉齐相同 AMBR 用户在 A/B 两组数据中的 L2 537 + L1 SRS 全维度指标（功率类统一采用线性域均值 dBm）并生成细化对比洞察。"""
    ambrs_a = set((ds_a.get("ambr_mapping") or {}).get("ambrs", {}).keys())
    ambrs_b = set((ds_b.get("ambr_mapping") or {}).get("ambrs", {}).keys())
    common = sorted(ambrs_a & ambrs_b, key=_natural_ambr_sort_key)
    only_a = sorted(ambrs_a - ambrs_b, key=_natural_ambr_sort_key)
    only_b = sorted(ambrs_b - ambrs_a, key=_natural_ambr_sort_key)

    l2_a = (ds_a.get("l2_kpis") or {}).get("per_ambr") or {}
    l2_b = (ds_b.get("l2_kpis") or {}).get("per_ambr") or {}
    l1_a = ds_a.get("l1_per_ambr") or {}
    l1_b = ds_b.get("l1_per_ambr") or {}

    def _diff(va: float | None, vb: float | None) -> dict[str, Any]:
        if va is None or vb is None:
            return {"a": va, "b": vb, "delta": None, "rel_pct": None}
        d = round(vb - va, 4)
        rel = round((vb - va) / abs(va) * 100.0, 2) if abs(va) > 1e-9 else None
        return {"a": va, "b": vb, "delta": d, "rel_pct": rel}

    def _pick_power(s: dict[str, Any], lin_k: str, fallback_k: str) -> float | None:
        v = s.get(lin_k)
        return v if v is not None else s.get(fallback_k)

    l2_metric_keys = [
        ("spectral_efficiency", "谱效 (Byte/RB)"),
        ("all_drb_spectral_efficiency", "全量DRB谱效 (Byte/RB)"),
        ("bler_pct", "BLER (%)"),
        ("harq_nack_ratio_pct", "HARQ NACK占比 (%)"),
        ("sch_err_ratio_pct", "调度错误码占比 (%)"),
        ("srs_weight_ratio_pct", "SRS权占比 (%)"),
        ("pmi_weight_ratio_pct", "PMI权占比 (%)"),
        ("openloop_weight_ratio_pct", "开环权占比 (%)"),
        ("su_ratio_pct", "SU占比 (%)"),
        ("mu_ratio_pct", "MU占比 (%)"),
        ("mean_suRank", "均值 suRank"),
        ("mean_schRank", "均值 schRank"),
        ("mean_rank_gap", "均值 Rank 剪刀差 (suRank-schRank)"),
        ("all_drb_mean_schRank", "全量DRB均值 schRank"),
        ("mean_cw0SuMcs", "均值 cw0SuMcs"),
        ("mean_tb0SchMcs", "均值 tb0SchMcs"),
        ("all_drb_mean_tb0SchMcs", "全量DRB均值 tb0SchMcs"),
    ]
    # V-72: dBm 功率字段使用线性功率均值 (linear_mean_*)，同时保留 mean_* 兼容键供既有图表与模板消费
    l1_metric_specs: list[tuple[str, str, str, str]] = [
        ("feature_activation_ratio_pct", "特性生效比例 (%)", "feature_activation_ratio_pct", "feature_activation_ratio_pct"),
        ("linear_mean_usrRsrp", "线性功率均值 usrRsrp (dBm)", "linear_mean_usrRsrp", "mean_usrRsrp"),
        ("mean_usrRsrp", "线性功率均值 usrRsrp (dBm)", "linear_mean_usrRsrp", "mean_usrRsrp"),
        ("mean_preSinr", "均值 preSinr (dB)", "mean_preSinr", "mean_preSinr"),
        ("linear_mean_srsUeNiDb", "线性功率均值 srsUeNiDb (dBm)", "linear_mean_srsUeNiDb", "mean_srsUeNiDb"),
        ("mean_srsUeNiDb", "线性功率均值 srsUeNiDb (dBm)", "linear_mean_srsUeNiDb", "mean_srsUeNiDb"),
        ("mean_cheReliaRho_0_norm", "均值 cheReliaRho[0] (归一化)", "mean_cheReliaRho_0_norm", "mean_cheReliaRho_0_norm"),
        ("mean_cheReliaRho_1_norm", "均值 cheReliaRho[1] (归一化)", "mean_cheReliaRho_1_norm", "mean_cheReliaRho_1_norm"),
        ("mean_instBfSinrGain_0", "均值 instBfSinrGain[0] (dB)", "mean_instBfSinrGain_0", "mean_instBfSinrGain_0"),
        ("mean_instBfSinrGain_1", "均值 instBfSinrGain[1] (dB)", "mean_instBfSinrGain_1", "mean_instBfSinrGain_1"),
        ("linear_mean_portFreqRsrpUser_0", "线性功率均值 portFreqRsrpUser[0] (dBm)", "linear_mean_portFreqRsrpUser_0", "mean_portFreqRsrpUser_0"),
        ("linear_mean_portFreqRsrpUser_1", "线性功率均值 portFreqRsrpUser[1] (dBm)", "linear_mean_portFreqRsrpUser_1", "mean_portFreqRsrpUser_1"),
        ("linear_mean_portFreqRsrpUser_2", "线性功率均值 portFreqRsrpUser[2] (dBm)", "linear_mean_portFreqRsrpUser_2", "mean_portFreqRsrpUser_2"),
        ("linear_mean_portFreqRsrpUser_3", "线性功率均值 portFreqRsrpUser[3] (dBm)", "linear_mean_portFreqRsrpUser_3", "mean_portFreqRsrpUser_3"),
        ("mean_portFreqRsrpUser_0", "线性功率均值 portFreqRsrpUser[0] (dBm)", "linear_mean_portFreqRsrpUser_0", "mean_portFreqRsrpUser_0"),
        ("mean_portFreqRsrpUser_1", "线性功率均值 portFreqRsrpUser[1] (dBm)", "linear_mean_portFreqRsrpUser_1", "mean_portFreqRsrpUser_1"),
        ("mean_portFreqRsrpUser_2", "线性功率均值 portFreqRsrpUser[2] (dBm)", "linear_mean_portFreqRsrpUser_2", "mean_portFreqRsrpUser_2"),
        ("mean_portFreqRsrpUser_3", "线性功率均值 portFreqRsrpUser[3] (dBm)", "linear_mean_portFreqRsrpUser_3", "mean_portFreqRsrpUser_3"),
    ]

    per_ambr_cmp: dict[str, Any] = {}
    for ambr in common:
        ka = l2_a.get(ambr) or {}
        kb = l2_b.get(ambr) or {}
        sa = (l1_a.get(ambr) or {}).get("summary") or {}
        sb = (l1_b.get(ambr) or {}).get("summary") or {}

        l2_diffs = {k: {"label": lbl, **_diff(ka.get(k), kb.get(k))} for k, lbl in l2_metric_keys}
        l1_diffs = {
            out_k: {"label": lbl, **_diff(_pick_power(sa, pri_k, fb_k), _pick_power(sb, pri_k, fb_k))}
            for out_k, lbl, pri_k, fb_k in l1_metric_specs
        }
        # 4 流及以上数据时补充 [2..3] 流对比项（不破坏 2 流场景原有键集合）
        for opt_k, opt_lbl in (
            ("mean_cheReliaRho_2_norm", "均值 cheReliaRho[2] (归一化)"),
            ("mean_cheReliaRho_3_norm", "均值 cheReliaRho[3] (归一化)"),
            ("mean_instBfSinrGain_2", "均值 instBfSinrGain[2] (dB)"),
            ("mean_instBfSinrGain_3", "均值 instBfSinrGain[3] (dB)"),
        ):
            va_opt = sa.get(opt_k)
            vb_opt = sb.get(opt_k)
            if va_opt is not None or vb_opt is not None:
                l1_diffs[opt_k] = {"label": opt_lbl, **_diff(va_opt, vb_opt)}

        # 环境拉齐核查（基于线性功率均值 linear_mean_usrRsrp / linear_mean_srsUeNiDb 与 preSinr）
        env_warnings: list[str] = []
        d_rsrp = l1_diffs["linear_mean_usrRsrp"]["delta"]
        d_sinr = l1_diffs["mean_preSinr"]["delta"]
        d_ni = l1_diffs["linear_mean_srsUeNiDb"]["delta"]
        if d_rsrp is not None and abs(d_rsrp) >= 2.0:
            env_warnings.append(f"AMBR={ambr} 两组线性功率均值 usrRsrp 存在 {d_rsrp:+.2f} dB 差异，解读增益时需考虑路损/覆盖混杂")
        if d_ni is not None and abs(d_ni) >= 2.0:
            env_warnings.append(f"AMBR={ambr} 两组线性功率均值底噪 srsUeNiDb 存在 {d_ni:+.2f} dB 差异，存在背景干扰漂移")
        if d_sinr is not None and abs(d_sinr) >= 2.0:
            env_warnings.append(f"AMBR={ambr} 两组均值 preSinr 存在 {d_sinr:+.2f} dB 差异，强弱场分布未拉齐")
        env_notes = list(env_warnings)
        if not env_notes:
            env_notes.append("两组无线覆盖/底噪背景基本拉齐（|Δ linear usrRsrp| / |Δ linear srsUeNiDb| / |Δ preSinr| < 2 dB），具备良好可比性")

        gain_notes: list[str] = []
        d_se = l2_diffs["spectral_efficiency"]["delta"]
        r_se = l2_diffs["spectral_efficiency"]["rel_pct"]
        d_bler = l2_diffs["bler_pct"]["delta"]
        d_bf0 = l1_diffs["mean_instBfSinrGain_0"]["delta"]
        d_rho0 = l1_diffs["mean_cheReliaRho_0_norm"]["delta"]
        d_srs_w = l2_diffs["srs_weight_ratio_pct"]["delta"]
        d_mcs = l2_diffs["mean_tb0SchMcs"]["delta"]
        d_rank = l2_diffs["mean_schRank"]["delta"]

        if d_se is not None:
            rel_txt = f" ({r_se:+.2f}%)" if r_se is not None else ""
            gain_notes.append(f"谱效变化 {d_se:+.4f} Byte/RB{rel_txt}")
        if d_bler is not None and abs(d_bler) >= 0.5:
            gain_notes.append(f"BLER 变化 {d_bler:+.2f} pp")
        if d_srs_w is not None and abs(d_srs_w) >= 1.0:
            gain_notes.append(f"SRS 权占比变化 {d_srs_w:+.2f} pp")
        if d_rank is not None and abs(d_rank) >= 0.05:
            gain_notes.append(f"实际调度流数 schRank 变化 {d_rank:+.3f}")
        if d_mcs is not None and abs(d_mcs) >= 0.2:
            gain_notes.append(f"实际调度 MCS tb0SchMcs 变化 {d_mcs:+.2f}")
        if d_bf0 is not None and abs(d_bf0) >= 0.2:
            gain_notes.append(f"L1 第一流赋形增益 instBfSinrGain[0] 变化 {d_bf0:+.2f} dB")
        if d_rho0 is not None and abs(d_rho0) >= 0.01:
            gain_notes.append(f"L1 信道可靠性 cheReliaRho[0] (归一化) 变化 {d_rho0:+.4f}")

        per_ambr_cmp[ambr] = {
            "ambr": ambr,
            "crntis_a": ((ds_a.get("ambr_mapping") or {}).get("ambrs", {}).get(ambr) or {}).get("crnti_list", []),
            "crntis_b": ((ds_b.get("ambr_mapping") or {}).get("ambrs", {}).get(ambr) or {}).get("crnti_list", []),
            "l2_diffs": l2_diffs,
            "l1_diffs": l1_diffs,
            "l1_activation_audit": {
                "a": {
                    "matched_srs_rows": int(sa.get("matched_srs_rows") or 0),
                    "feature_on_cnt": int(sa.get("feature_on_cnt") or 0),
                    "feature_off_cnt": int(sa.get("feature_off_cnt") or 0),
                    "feature_non_null_cnt": int(sa.get("feature_non_null_cnt") or 0),
                    "feature_null_cnt": int(sa.get("feature_null_cnt") or 0),
                    "feature_null_ratio_pct": sa.get("feature_null_ratio_pct"),
                    "feature_activation_ratio_pct": sa.get("feature_activation_ratio_pct"),
                    "feature_activation_ratio_incl_null_pct": sa.get("feature_activation_ratio_incl_null_pct"),
                    "l1_match_status": sa.get("l1_match_status") or "no_srs_match",
                    "l1_unmatched_reason": sa.get("l1_unmatched_reason"),
                },
                "b": {
                    "matched_srs_rows": int(sb.get("matched_srs_rows") or 0),
                    "feature_on_cnt": int(sb.get("feature_on_cnt") or 0),
                    "feature_off_cnt": int(sb.get("feature_off_cnt") or 0),
                    "feature_non_null_cnt": int(sb.get("feature_non_null_cnt") or 0),
                    "feature_null_cnt": int(sb.get("feature_null_cnt") or 0),
                    "feature_null_ratio_pct": sb.get("feature_null_ratio_pct"),
                    "feature_activation_ratio_pct": sb.get("feature_activation_ratio_pct"),
                    "feature_activation_ratio_incl_null_pct": sb.get("feature_activation_ratio_incl_null_pct"),
                    "l1_match_status": sb.get("l1_match_status") or "no_srs_match",
                    "l1_unmatched_reason": sb.get("l1_unmatched_reason"),
                },
            },
            "has_env_imbalance": bool(env_warnings),
            "env_warnings": env_warnings,
            "env_alignment_notes": env_notes,
            "gain_chain_notes": gain_notes,
        }

    return {
        "label_a": label_a,
        "label_b": label_b,
        "common_ambrs": common,
        "only_in_a": only_a,
        "only_in_b": only_b,
        "per_ambr": per_ambr_cmp,
    }
