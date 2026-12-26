"""L2 537 HARQ 物理极性双列族解耦表达式构造与跨层 `v_segment_window` 视图 SQL 生成器。

基带物理口径硬约束（D5 / Baseband Ruling #1）：
1. ACK 极性列族（`tb0AckNack` / `harqAckNack` / `ackNack` / `tb1AckNack`）：
   - `'0' / '0.0' / 'NACK' / 'FALSE'` -> `is_nack = 1`（错包重传）
   - `'1' / '1.0' / 'ACK' / 'TRUE'`  -> `is_nack = 0`（译码正确）
   - 其余取值（如 `'2'` DTX、`NULL`、哨兵值）-> `is_nack = NULL`（剔除有效分母，计入 `harq_dtx_or_invalid_cnt`）
2. NACK 标志列族（`harqNackFlag` / `isNack` / `nackFlag`）：
   - `'1' / '1.0' / 'NACK' / 'TRUE'`  -> `is_nack = 1`
   - `'0' / '0.0' / 'ACK' / 'FALSE'`  -> `is_nack = 0`
   - 其余取值 -> `is_nack = NULL`
3. 严禁按短切片动态猜测或翻转 `0/1` 极性。
"""

from __future__ import annotations

from collections.abc import Sequence

from .header_norm import sql_ident

ACK_POLARITY_COLS: tuple[str, ...] = (
    "tb0AckNack",
    "harqAckNack",
    "ackNack",
    "tb1AckNack",
)

NACK_FLAG_COLS: tuple[str, ...] = (
    "harqNackFlag",
    "isNack",
    "nackFlag",
)

L2_DERIVED_COLS: tuple[str, ...] = (
    "tb_total_bytes",
    "se_byte_per_rb",
    "bler_pct",
    "is_nack",
)


def resolve_l2_harq_columns(l2_cols: Sequence[str] | set[str]) -> tuple[str | None, str | None]:
    """严格按物理列族拆分解析 `(nack_flag_col, ack_polarity_col)`，绝不混用两类极性。"""
    ci = {str(c).lower(): str(c) for c in l2_cols if str(c)}
    nack_flag_col: str | None = None
    for cand in NACK_FLAG_COLS:
        found = ci.get(cand.lower())
        if found:
            nack_flag_col = found
            break
    ack_polarity_col: str | None = None
    for cand in ACK_POLARITY_COLS:
        found = ci.get(cand.lower())
        if found:
            ack_polarity_col = found
            break
    return nack_flag_col, ack_polarity_col


def _single_nack_flag_case_sql(col_name: str, pfx: str) -> str:
    q = f"UPPER(TRIM(CAST({pfx}{sql_ident(col_name)} AS VARCHAR)))"
    return (
        f"CASE WHEN {q} IN ('1', '1.0', 'NACK', 'TRUE') THEN CAST(1 AS INTEGER) "
        f"WHEN {q} IN ('0', '0.0', 'ACK', 'FALSE') THEN CAST(0 AS INTEGER) "
        f"ELSE CAST(NULL AS INTEGER) END"
    )


def _single_ack_polarity_case_sql(col_name: str, pfx: str) -> str:
    q = f"UPPER(TRIM(CAST({pfx}{sql_ident(col_name)} AS VARCHAR)))"
    return (
        f"CASE WHEN {q} IN ('0', '0.0', 'NACK', 'FALSE') THEN CAST(1 AS INTEGER) "
        f"WHEN {q} IN ('1', '1.0', 'ACK', 'TRUE') THEN CAST(0 AS INTEGER) "
        f"ELSE CAST(NULL AS INTEGER) END"
    )


def build_is_nack_sql_expr(
    l2_cols: Sequence[str] | set[str],
    *,
    src_alias: str | None = "src",
) -> tuple[str, str | None, str]:
    """构造规范化 `is_nack`（`0 / 1 / NULL`）SQL 表达式，返回 `(sql_expr, primary_col, polarity_family)`。"""
    nack_col, ack_col = resolve_l2_harq_columns(l2_cols)
    pfx = f"{src_alias}." if (src_alias and str(src_alias).strip()) else ""

    if nack_col and ack_col:
        nack_e = _single_nack_flag_case_sql(nack_col, pfx)
        ack_e = _single_ack_polarity_case_sql(ack_col, pfx)
        return f"COALESCE(({nack_e}), ({ack_e}))", nack_col, "nack_flag+ack_polarity"
    if nack_col:
        return _single_nack_flag_case_sql(nack_col, pfx), nack_col, "nack_flag"
    if ack_col:
        return _single_ack_polarity_case_sql(ack_col, pfx), ack_col, "ack_polarity"

    ci = {str(c).lower(): str(c) for c in l2_cols if str(c)}
    mat_col = ci.get("is_nack")
    if mat_col:
        mq = f"TRY_CAST({pfx}{sql_ident(mat_col)} AS INTEGER)"
        return (
            f"CASE WHEN {mq} IN (0, 1) THEN {mq} ELSE CAST(NULL AS INTEGER) END",
            mat_col,
            "materialized_is_nack",
        )
    return "CAST(NULL AS INTEGER)", None, "none"


def build_l2_harq_agg_exprs(
    l2_cols: Sequence[str] | set[str],
    *,
    src_alias: str | None = None,
) -> tuple[str, str, str, str | None, str]:
    """返回 `(harq_nack_cnt_sql, harq_eval_cnt_sql, harq_dtx_or_invalid_cnt_sql, harq_col, polarity_family)`。"""
    is_nack_sql, harq_col, family = build_is_nack_sql_expr(l2_cols, src_alias=src_alias)
    if family == "none":
        return "0", "0", "0", None, "none"
    nack_expr = f"SUM(CASE WHEN ({is_nack_sql}) = 1 THEN 1 ELSE 0 END)"
    eval_expr = f"SUM(CASE WHEN ({is_nack_sql}) IN (0, 1) THEN 1 ELSE 0 END)"
    dtx_invalid_expr = f"SUM(CASE WHEN ({is_nack_sql}) IS NULL THEN 1 ELSE 0 END)"
    return nack_expr, eval_expr, dtx_invalid_expr, harq_col, family


def build_l2_derived_exprs(l2_cols: Sequence[str] | set[str]) -> dict[str, str]:
    """构造 L2 537 TTI 粒度派生列：`tb_total_bytes`、`se_byte_per_rb`、归一化 `bler_pct (0~100%)` 与规范 `is_nack (0/1/NULL)`。"""
    ci = {str(c).lower(): str(c) for c in l2_cols if str(c)}
    tb0_c = ci.get("tb0tbbytelength")
    tb1_c = ci.get("tb1tbbytelength")
    rb_c = ci.get("allocrbnum") or ci.get("rbnum")
    bler_c = ci.get("bler") or ci.get("dlbler") or ci.get("tb0bler") or ci.get("ulbler") or ci.get("ibler")

    if tb0_c and tb1_c:
        tb_total_expr = (
            f"(COALESCE(TRY_CAST(src.{sql_ident(tb0_c)} AS DOUBLE), 0.0) "
            f"+ COALESCE(TRY_CAST(src.{sql_ident(tb1_c)} AS DOUBLE), 0.0))"
        )
    elif tb0_c:
        tb_total_expr = f"COALESCE(TRY_CAST(src.{sql_ident(tb0_c)} AS DOUBLE), 0.0)"
    elif tb1_c:
        tb_total_expr = f"COALESCE(TRY_CAST(src.{sql_ident(tb1_c)} AS DOUBLE), 0.0)"
    else:
        tb_total_expr = "CAST(NULL AS DOUBLE)"

    if rb_c and (tb0_c or tb1_c):
        se_expr = f"({tb_total_expr} / NULLIF(TRY_CAST(src.{sql_ident(rb_c)} AS DOUBLE), 0.0))"
    else:
        se_expr = "CAST(NULL AS DOUBLE)"

    is_nack_expr, _harq_col, harq_family = build_is_nack_sql_expr(l2_cols, src_alias="src")

    if bler_c:
        bq = f"TRY_CAST(src.{sql_ident(bler_c)} AS DOUBLE)"
        bler_pct_expr = (
            f"CASE WHEN {bq} IS NULL THEN NULL "
            f"WHEN MAX({bq}) OVER () <= 1.0 THEN ({bq} * 100.0) "
            f"ELSE {bq} END"
        )
    elif harq_family != "none":
        bler_pct_expr = (
            f"CASE WHEN ({is_nack_expr}) IS NULL THEN NULL "
            f"ELSE (CAST(({is_nack_expr}) AS DOUBLE) * 100.0) END"
        )
    else:
        bler_pct_expr = "CAST(NULL AS DOUBLE)"

    return {
        "tb_total_bytes": tb_total_expr,
        "se_byte_per_rb": se_expr,
        "bler_pct": bler_pct_expr,
        "is_nack": is_nack_expr,
    }


def build_segment_window_view_sql(
    l1_cols_set: set[str],
    l2_cols_set: set[str],
    *,
    l1_ds_ids: set[str],
    l2_ds_ids: set[str],
) -> str:
    """构造跨层 `v_segment_window` TEMP VIEW 定义 SQL（ASOF LEFT JOIN，物化 `is_nack` 及双层核心列）。"""
    l1_ci_sw = {c.lower(): c for c in l1_cols_set}
    l2_ci_sw = {c.lower(): c for c in l2_cols_set}

    l1_has_wall = any(k in l1_ci_sw for k in ("uwtime", "time", "timestamp"))
    l2_has_wall = any(k in l2_ci_sw for k in ("uwtime", "time", "timestamp"))
    l1_has_date = any(k in l1_ci_sw for k in ("uwdate", "date"))
    l2_has_date = any(k in l2_ci_sw for k in ("uwdate", "date"))
    use_ts_asof = bool(
        l1_has_wall
        and l2_has_wall
        and "ts_epoch_ms" in l1_cols_set
        and "ts_epoch_ms" in l2_cols_set
    )

    if use_ts_asof:
        if l1_has_date == l2_has_date:
            l1_jts_expr = "TRY_CAST(ts_epoch_ms AS DOUBLE)"
            l2_jts_expr = "TRY_CAST(ts_epoch_ms AS DOUBLE)"
        else:
            l1_jts_expr = "(TRY_CAST(ts_epoch_ms AS DOUBLE) % 86400000.0)"
            l2_jts_expr = "(TRY_CAST(ts_epoch_ms AS DOUBLE) % 86400000.0)"
        l1_valid_cond = (
            "(l1.__join_ts IS NOT NULL "
            "AND b.l1_min_ts IS NOT NULL AND b.l1_max_ts IS NOT NULL "
            "AND l2.__join_ts >= b.l1_min_ts AND l2.__join_ts <= b.l1_max_ts "
            "AND (l2.__join_ts - l1.__join_ts) >= 0.0 "
            "AND (l2.__join_ts - l1.__join_ts) <= 5000.0)"
        )
        overlap_expr = (
            "(b.l1_min_ts IS NOT NULL AND b.l1_max_ts IS NOT NULL "
            "AND l2.__join_ts IS NOT NULL "
            "AND l2.__join_ts >= b.l1_min_ts AND l2.__join_ts <= b.l1_max_ts)"
        )
        gap_expr = f"CASE WHEN {l1_valid_cond} THEN (l2.__join_ts - l1.__join_ts) ELSE NULL END"
    else:
        l1_jts_expr = "TRY_CAST(radio_slot AS DOUBLE)"
        l2_jts_expr = "TRY_CAST(radio_slot AS DOUBLE)"
        l1_valid_cond = "(l1.__join_ts IS NOT NULL)"
        overlap_expr = "(l1.__join_ts IS NOT NULL)"
        gap_expr = "CAST(NULL AS DOUBLE)"

    l1_core_cols = (
        "radio_slot",
        "usrRsrp",
        "srsUeNiDb",
        "preSinr",
        "postSinrPerUe[0]",
        "postSinrPerUe[1]",
        "postSinrPerUe[2]",
        "postSinrPerUe[3]",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
        "bfgain_stream_spread_db",
        "codeUsrSpfFlag",
        "taValue",
        "ueLayerNum",
        "freqUserRbNum",
        "bwpId",
    )
    l2_core_cols = (
        "radio_slot",
        "suRank",
        "schRank",
        "schedRank",
        "cw0SuMcs",
        "tb0SchMcs",
        "ulMcs",
        "dlMcs",
        "tb0TbByteLength",
        "tb1TbByteLength",
        "tb_total_bytes",
        "allocRbNum",
        "rbNum",
        "se_byte_per_rb",
        "bler",
        "bler_pct",
        "is_nack",
        "schErrCode",
        "schType",
        "weightTypeDlsch",
        "suOrMuFlag",
        "harqNackFlag",
        "tb0AckNack",
        "tb1AckNack",
        "harqAckNack",
        "taCmd",
    )

    l2_ambr_c = l2_ci_sw.get("ambr") or l2_ci_sw.get("ueambr") or l2_ci_sw.get("dlambr")
    if l2_ambr_c:
        ambr_proj_expr = f"CAST(l2.{sql_ident(l2_ambr_c)} AS VARCHAR) AS ambr"
    elif "ambr" in l1_cols_set:
        ambr_proj_expr = f"CASE WHEN {l1_valid_cond} THEN CAST(l1.ambr AS VARCHAR) ELSE NULL END AS ambr"
    else:
        ambr_proj_expr = "CAST(NULL AS VARCHAR) AS ambr"

    sw_selects: list[str] = [
        "l2.dataset_id",
        "l2.role_arm",
        "l2.alias_label",
        "l2.cell_key",
        "l2.crnti",
        ambr_proj_expr,
        "l2.ts_epoch_ms" if "ts_epoch_ms" in l2_cols_set else "CAST(NULL AS DOUBLE) AS ts_epoch_ms",
        "l2.wall_time_hms" if "wall_time_hms" in l2_cols_set else "CAST(NULL AS VARCHAR) AS wall_time_hms",
        f"CASE WHEN {l1_valid_cond} THEN l1.ts_epoch_ms ELSE NULL END AS l1_ts_epoch_ms"
        if "ts_epoch_ms" in l1_cols_set
        else "CAST(NULL AS DOUBLE) AS l1_ts_epoch_ms",
        f"CASE WHEN {l1_valid_cond} THEN l1.wall_time_hms ELSE NULL END AS l1_wall_time_hms"
        if "wall_time_hms" in l1_cols_set
        else "CAST(NULL AS VARCHAR) AS l1_wall_time_hms",
        f"{gap_expr} AS l2_l1_gap_ms",
        f"{overlap_expr} AS in_l1_l2_overlap",
    ]
    emitted_names: set[str] = {
        "dataset_id",
        "role_arm",
        "alias_label",
        "cell_key",
        "crnti",
        "ambr",
        "ts_epoch_ms",
        "wall_time_hms",
        "l1_ts_epoch_ms",
        "l1_wall_time_hms",
        "l2_l1_gap_ms",
        "in_l1_l2_overlap",
    }

    for c in l2_core_cols:
        real_c = c if c in l2_cols_set else l2_ci_sw.get(c.lower())
        if not real_c:
            continue
        pref_name = f"l2_537__{c}"
        if pref_name.lower() not in emitted_names:
            sw_selects.append(f"l2.{sql_ident(real_c)} AS {sql_ident(pref_name)}")
            emitted_names.add(pref_name.lower())
        if c != "radio_slot" and c.lower() not in emitted_names:
            sw_selects.append(f"l2.{sql_ident(real_c)} AS {sql_ident(c)}")
            emitted_names.add(c.lower())

    for c in l1_core_cols:
        real_c = c if c in l1_cols_set else l1_ci_sw.get(c.lower())
        if not real_c:
            continue
        pref_name = f"l1_srs__{c}"
        l1_val_expr = f"CASE WHEN {l1_valid_cond} THEN l1.{sql_ident(real_c)} ELSE NULL END"
        if pref_name.lower() not in emitted_names:
            sw_selects.append(f"{l1_val_expr} AS {sql_ident(pref_name)}")
            emitted_names.add(pref_name.lower())
        if c != "radio_slot" and c.lower() not in emitted_names:
            sw_selects.append(f"{l1_val_expr} AS {sql_ident(c)}")
            emitted_names.add(c.lower())

    sw_ds_key = "dataset_id" if (l1_ds_ids & l2_ds_ids) else "role_arm"
    return f"""
    CREATE TEMP VIEW v_segment_window AS
    WITH __sw_l2 AS (
        SELECT
            *,
            TRIM(CAST(crnti AS VARCHAR)) AS __crnti_key,
            {l2_jts_expr} AS __join_ts
        FROM v_l2_537_valid
    ),
    __sw_l1 AS (
        SELECT
            *,
            TRIM(CAST(crnti AS VARCHAR)) AS __crnti_key,
            {l1_jts_expr} AS __join_ts
        FROM v_l1_srs_valid
        WHERE ({l1_jts_expr}) IS NOT NULL
    ),
    __sw_l1_bounds AS (
        SELECT
            {sw_ds_key} AS __ds_key,
            MIN(__join_ts) AS l1_min_ts,
            MAX(__join_ts) AS l1_max_ts
        FROM __sw_l1
        GROUP BY 1
    )
    SELECT
        {", ".join(sw_selects)}
    FROM __sw_l2 l2
    LEFT JOIN __sw_l1_bounds b
      ON l2.{sw_ds_key} = b.__ds_key
    ASOF LEFT JOIN __sw_l1 l1
      ON l2.{sw_ds_key} = l1.{sw_ds_key}
     AND l2.cell_key = l1.cell_key
     AND l2.__crnti_key = l1.__crnti_key
     AND l2.__join_ts >= l1.__join_ts;
    """.strip()
