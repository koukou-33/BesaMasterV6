"""每次查询按需初始化的 `:memory:` DuckDB 临时安全视图（Windows 零锁 + 多 Session 零串扰）。"""

from __future__ import annotations

import hashlib
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import duckdb

from ..schemas import ScopeFilter, SessionDatasetMount
from .header_norm import sql_ident
from .metadata_db import MetadataDB

# 进程内轻量 Schema 缓存：(parquet_files_hash) -> list[col_name]
_SCHEMA_CACHE: dict[str, list[str]] = {}


def _parquet_list_sql(paths: list[str]) -> str:
    escaped = ["'" + p.replace("\\", "/").replace("'", "''") + "'" for p in paths]
    return "[" + ", ".join(escaped) + "]"


def _get_unified_columns(con: duckdb.DuckDBPyConnection, parquet_paths: list[str]) -> list[str]:
    key = hashlib.sha1("|".join(sorted(parquet_paths)).encode("utf-8")).hexdigest()[:16]
    cached = _SCHEMA_CACHE.get(key)
    if cached is not None:
        return cached
    plist = _parquet_list_sql(parquet_paths)
    rows = con.execute(
        f"DESCRIBE SELECT * FROM read_parquet({plist}, union_by_name=true) LIMIT 0"
    ).fetchall()
    cols = [str(r[0]) for r in rows]
    _SCHEMA_CACHE[key] = cols
    return cols


def _normalize_hms_8(t_str: str) -> str:
    core = t_str.strip().replace("：", ":").split(".")[0]
    parts = core.split(":")
    if len(parts) == 3:
        return f"{int(parts[0]):02d}:{int(parts[1]):02d}:{int(parts[2]):02d}"
    if len(parts) == 2:
        return f"{int(parts[0]):02d}:{int(parts[1]):02d}:00"
    return core.zfill(8)[:8]


def _build_scope_where(scope: ScopeFilter | None, cols_set: set[str]) -> str:
    if scope is None:
        return "TRUE"
    clauses: list[str] = ["TRUE"]
    if scope.cell_keys and "cell_key" in cols_set:
        vals = ", ".join("'" + c.replace("'", "''") + "'" for c in scope.cell_keys)
        clauses.append(f"cell_key IN ({vals})")
    if scope.crntis and "crnti" in cols_set:
        vals = ", ".join(str(int(c)) for c in scope.crntis)
        clauses.append(f"crnti IN ({vals})")
    if scope.segment_ids and "segment_id" in cols_set:
        vals = ", ".join("'" + s.replace("'", "''") + "'" for s in scope.segment_ids)
        clauses.append(f"segment_id IN ({vals})")
    if scope.resource_ids and "resourceId" in cols_set:
        vals = ", ".join(str(int(r)) for r in scope.resource_ids)
        clauses.append(f"resourceId IN ({vals})")
    if scope.sym_indices and "symIdx" in cols_set:
        vals = ", ".join(str(int(s)) for s in scope.sym_indices)
        clauses.append(f"symIdx IN ({vals})")
    if scope.bwp_ids and "bwpId" in cols_set:
        vals = ", ".join(str(int(b)) for b in scope.bwp_ids)
        clauses.append(f"bwpId IN ({vals})")
    if scope.serving_only and "compFlag" in cols_set:
        clauses.append("(compFlag = 0 OR compFlag IS NULL)")
    if scope.slot_range is not None and "radio_slot" in cols_set:
        s0, s1 = int(scope.slot_range[0]), int(scope.slot_range[1])
        clauses.append(f"(radio_slot >= {s0} AND radio_slot < {s1})")
    if scope.rb_range is not None and "freqUserRbStart" in cols_set:
        r0, r1 = int(scope.rb_range[0]), int(scope.rb_range[1])
        if "freqUserRbNum" in cols_set:
            clauses.append(f"(freqUserRbStart + COALESCE(freqUserRbNum, 1) - 1 >= {r0} AND freqUserRbStart <= {r1})")
        else:
            clauses.append(f"(freqUserRbStart >= {r0} AND freqUserRbStart <= {r1})")
    if scope.wall_time_range is not None and "uwTime" in cols_set:
        t_start, t_end = scope.wall_time_range
        norm_t = "LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0')"
        if t_start:
            s8 = _normalize_hms_8(t_start).replace("'", "''")
            clauses.append(f"({norm_t} >= '{s8}')")
        if t_end:
            e8 = _normalize_hms_8(t_end).replace("'", "''")
            clauses.append(f"({norm_t} <= '{e8}')")
    return " AND ".join(clauses)


RF_MACRO_STATEMENTS: tuple[str, ...] = (
    """
    CREATE OR REPLACE TEMP MACRO rf_dbm_mean(x) AS (
        10.0 * LOG10(NULLIF(AVG(
            CASE WHEN TRY_CAST(x AS DOUBLE) BETWEEN -200.0 AND 100.0
                 THEN POWER(10.0, TRY_CAST(x AS DOUBLE) / 10.0)
                 ELSE NULL END
        ), 0.0))
    );
    """,
    "CREATE OR REPLACE TEMP MACRO rf_p50(x) AS (QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.50));",
    "CREATE OR REPLACE TEMP MACRO rf_p95(x) AS (QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.95));",
    """
    CREATE OR REPLACE TEMP MACRO rf_iqr(x) AS (
        QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.75) - QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.25)
    );
    """,
)


def register_rf_macros(con: duckdb.DuckDBPyConnection) -> None:
    """在当前 DuckDB 连接上注册防溢出 5G 射频统计 TEMP MACRO（rf_dbm_mean / rf_p50 / rf_p95 / rf_iqr）。"""
    for stmt in RF_MACRO_STATEMENTS:
        con.execute(stmt)


@contextmanager
def open_session_duckdb(
    db: MetadataDB,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    catalog_sentinels: dict[str, list[int | float]] | None = None,
    threads: int = 2,
    memory_limit: str = "2GB",
    defer_views: bool = False,
) -> Iterator[tuple[duckdb.DuckDBPyConnection, dict[str, Any]]]:
    """构建独立 `:memory:` DuckDB 实例并动态挂载 v_l1_srs_valid / v_l1_srs_raw / v_audit_rows（及可选 L2 537）。"""
    l1_main_paths: list[str] = []
    l1_arr_paths: list[str] = []
    l2_main_paths: list[str] = []
    file_map: dict[str, str] = {}

    for did in dataset_ids:
        for sf in db.get_source_files(did):
            if sf["status"] != "READY":
                continue
            file_map[sf["file_id"]] = Path(sf["original_uri"]).name
            mp = sf.get("main_parquet") or ""
            ap = sf.get("arrays_parquet") or ""
            if sf["source_type"] == "l2_537":
                if mp and Path(mp).exists():
                    l2_main_paths.append(mp)
            else:
                if mp and Path(mp).exists():
                    l1_main_paths.append(mp)
                if ap and Path(ap).exists():
                    l1_arr_paths.append(ap)

    from ..cancel import get_active_cancel_token

    cancel_token = get_active_cancel_token()
    if cancel_token is not None:
        cancel_token.check()

    con = duckdb.connect(":memory:")
    bind_cm = cancel_token.bind_duckdb(con) if cancel_token is not None else None
    try:
        if bind_cm is not None:
            bind_cm.__enter__()
        con.execute(f"SET threads={int(threads)};")
        con.execute(f"SET memory_limit='{memory_limit}';")
        register_rf_macros(con)

        # 挂载 dataset_id -> role_arm / alias 映射表
        con.execute("CREATE TEMP TABLE __ds_mounts(dataset_id VARCHAR, role_arm VARCHAR, alias_label VARCHAR);")
        mount_by_id = {m.dataset_id: m for m in (mounts or [])}
        mount_rows = []
        for did in dataset_ids:
            m = mount_by_id.get(did)
            ds_obj = db.get_dataset(did)
            alias = (m.alias_in_session if (m and m.alias_in_session) else (ds_obj.display_name if ds_obj else did))
            arm = m.role_arm if m else "SINGLE"
            mount_rows.append((did, arm, alias))
        if mount_rows:
            con.executemany("INSERT INTO __ds_mounts VALUES (?, ?, ?);", mount_rows)

        meta: dict[str, Any] = {
            "l1_columns": [],
            "l2_columns": [],
            "has_l1": bool(l1_main_paths),
            "has_l1_arrays": bool(l1_arr_paths),
            "has_l2": bool(l2_main_paths),
            "file_map": file_map,
            "_view_recipes": {},
        }

        # 若同时挂载 L1 SRS 与 L2 537 且 537 含 ambr + crnti，则预先构建去重 1:1 映射表并投影 ambr 至 L1 视图（V-53）
        has_ambr_join = False
        l2_cols_pre: list[str] = []
        if l2_main_paths:
            l2_cols_pre = _get_unified_columns(con, l2_main_paths)
        if l1_main_paths and l2_main_paths:
            l1_cols_pre = _get_unified_columns(con, l1_main_paths)
            l1_low = {c.lower() for c in l1_cols_pre}
            l2_ci = {c.lower(): c for c in l2_cols_pre}
            ambr_l2_col = l2_ci.get("ambr") or l2_ci.get("ueambr") or l2_ci.get("dlambr")
            if ambr_l2_col and "crnti" in l2_ci and "crnti" in l1_low and "ambr" not in l1_low:
                aq = sql_ident(ambr_l2_col)
                cq_l2 = sql_ident(l2_ci["crnti"])
                l2_plist_pre = _parquet_list_sql(l2_main_paths)
                try:
                    con.execute(
                        f"""
                        CREATE TEMP TABLE __l2_crnti_ambr_map AS
                        SELECT ds_key, crnti_key, ambr_val FROM (
                            SELECT
                                dataset_id AS ds_key,
                                TRY_CAST({cq_l2} AS BIGINT) AS crnti_key,
                                TRIM(CAST({aq} AS VARCHAR)) AS ambr_val,
                                COUNT(*) AS _cnt,
                                ROW_NUMBER() OVER (
                                    PARTITION BY dataset_id, TRY_CAST({cq_l2} AS BIGINT)
                                    ORDER BY COUNT(*) DESC, TRIM(CAST({aq} AS VARCHAR)) ASC
                                ) AS _rn
                            FROM read_parquet({l2_plist_pre}, union_by_name=true)
                            WHERE TRY_CAST({cq_l2} AS BIGINT) IS NOT NULL
                              AND {aq} IS NOT NULL
                              AND TRIM(CAST({aq} AS VARCHAR)) != ''
                            GROUP BY dataset_id, TRY_CAST({cq_l2} AS BIGINT), TRIM(CAST({aq} AS VARCHAR))
                        ) WHERE _rn = 1;
                        """
                    )
                    has_ambr_join = True
                except Exception:
                    has_ambr_join = False

        if l1_main_paths:
            cols = _get_unified_columns(con, l1_main_paths)
            cols_set = set(cols)
            meta["l1_columns"] = list(cols) + (["ambr"] if has_ambr_join else [])
            plist = _parquet_list_sql(l1_main_paths)
            read_src_sql = (
                f"read_parquet({plist})" if len(l1_main_paths) == 1 else f"read_parquet({plist}, union_by_name=true)"
            )
            scope_where = _build_scope_where(scope, cols_set)

            # 合并字典哨兵与会话级 exclude_values（仅对命中列生成 CASE WHEN，避免 400 列全拼）
            merged_sentinels: dict[str, list[Any]] = {}
            for col, vals in (catalog_sentinels or {}).items():
                if col in cols_set and vals:
                    merged_sentinels[col] = list(vals)
            if scope and scope.exclude_values:
                for col, vals in scope.exclude_values.items():
                    if col in cols_set and vals:
                        merged_sentinels[col] = list(set(merged_sentinels.get(col, [])) | set(vals))

            ue_layer_cond = "AND (src.ueLayerNum IN (1, 2, 4, 8) OR src.ueLayerNum IS NULL)" if "ueLayerNum" in cols_set else ""
            l1_crnti_col = next((c for c in cols if c.lower() == "crnti"), "crnti")
            ambr_join_sql = (
                f"LEFT JOIN __l2_crnti_ambr_map am ON src.dataset_id = am.ds_key AND TRY_CAST(src.{sql_ident(l1_crnti_col)} AS BIGINT) = am.crnti_key"
                if has_ambr_join
                else ""
            )

            l1_full_cols = ["role_arm", "alias_label"] + (["ambr"] if has_ambr_join else []) + list(cols)
            meta["_view_recipes"]["v_l1_srs_valid"] = {
                "read_src_sql": read_src_sql,
                "columns": l1_full_cols,
                "has_ambr_join": has_ambr_join,
                "ambr_join_sql": ambr_join_sql,
                "merged_sentinels": merged_sentinels,
                "where_sql": f"src.flow_status = 'VALID_FLOW' {ue_layer_cond} AND ({scope_where})",
            }
            meta["_view_recipes"]["v_l1_srs_raw"] = {
                "read_src_sql": read_src_sql,
                "columns": l1_full_cols,
                "has_ambr_join": has_ambr_join,
                "ambr_join_sql": ambr_join_sql,
                "merged_sentinels": {},
                "where_sql": scope_where,
            }
            meta["_view_recipes"]["v_audit_rows"] = {
                "read_src_sql": read_src_sql,
                "columns": ["role_arm", "alias_label"] + list(cols),
                "has_ambr_join": False,
                "ambr_join_sql": "",
                "merged_sentinels": {},
                "where_sql": "src.flow_status != 'VALID_FLOW' OR src.csv_structure_status != 'COMPLETE'",
            }

            if not defer_views:
                valid_selects = ["m.role_arm", "m.alias_label"]
                if has_ambr_join:
                    valid_selects.append("am.ambr_val AS ambr")
                for c in cols:
                    q = sql_ident(c)
                    if c in merged_sentinels:
                        s_vals = merged_sentinels[c]
                        lit_list = ", ".join(
                            ("'" + str(v).replace("'", "''") + "'") if isinstance(v, str) else str(v)
                            for v in s_vals
                        )
                        valid_selects.append(f"CASE WHEN src.{q} IN ({lit_list}) THEN NULL ELSE src.{q} END AS {q}")
                    else:
                        valid_selects.append(f"src.{q}")

                raw_ambr_sel = "am.ambr_val AS ambr, " if has_ambr_join else ""

                con.execute(
                    f"""
                    CREATE TEMP VIEW v_l1_srs_raw AS
                    SELECT m.role_arm, m.alias_label, {raw_ambr_sel}src.*
                    FROM {read_src_sql} AS src
                    LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id
                    {ambr_join_sql}
                    WHERE {scope_where};
                    """
                )

                con.execute(
                    f"""
                    CREATE TEMP VIEW v_l1_srs_valid AS
                    SELECT {", ".join(valid_selects)}
                    FROM {read_src_sql} AS src
                    LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id
                    {ambr_join_sql}
                    WHERE src.flow_status = 'VALID_FLOW' {ue_layer_cond} AND ({scope_where});
                    """
                )

                con.execute(
                    f"""
                    CREATE TEMP VIEW v_audit_rows AS
                    SELECT m.role_arm, m.alias_label, src.*
                    FROM {read_src_sql} AS src
                    LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id
                    WHERE src.flow_status != 'VALID_FLOW'
                       OR src.csv_structure_status != 'COMPLETE';
                    """
                )

                if "uwTime" in cols_set:
                    try:
                        tr = con.execute(
                            f"""
                            SELECT MIN(LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0')),
                                   MAX(LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0'))
                            FROM {read_src_sql}
                            WHERE flow_status = 'VALID_FLOW' AND uwTime IS NOT NULL
                            """
                        ).fetchone()
                        if tr and tr[0] and tr[1]:
                            meta["actual_time_range"] = [str(tr[0]), str(tr[1])]
                    except Exception:
                        pass

                if l1_arr_paths:
                    aplist = _parquet_list_sql(l1_arr_paths)
                    con.execute(
                        f"""
                        CREATE TEMP VIEW v_l1_srs_arrays AS
                        SELECT * FROM read_parquet({aplist}, union_by_name=true);
                        """
                    )

        if l2_main_paths:
            l2_cols = l2_cols_pre or _get_unified_columns(con, l2_main_paths)
            l2_cols_set = set(l2_cols)
            meta["l2_columns"] = l2_cols
            l2_plist = _parquet_list_sql(l2_main_paths)
            l2_read_src_sql = (
                f"read_parquet({l2_plist})" if len(l2_main_paths) == 1 else f"read_parquet({l2_plist}, union_by_name=true)"
            )
            l2_scope_where = _build_scope_where(scope, l2_cols_set)
            meta["_view_recipes"]["v_l2_537_valid"] = {
                "read_src_sql": l2_read_src_sql,
                "columns": ["role_arm", "alias_label"] + list(l2_cols),
                "has_ambr_join": False,
                "ambr_join_sql": "",
                "merged_sentinels": {},
                "where_sql": l2_scope_where,
            }
            if not defer_views:
                con.execute(
                    f"""
                    CREATE TEMP VIEW v_l2_537_valid AS
                    SELECT m.role_arm, m.alias_label, src.*
                    FROM {l2_read_src_sql} AS src
                    LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id
                    WHERE {l2_scope_where};
                    """
                )
                if not l1_main_paths and "uwTime" in l2_cols_set:
                    try:
                        tr_l2 = con.execute(
                            f"""
                            SELECT MIN(LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0')),
                                   MAX(LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0'))
                            FROM {l2_read_src_sql}
                            WHERE uwTime IS NOT NULL
                            """
                        ).fetchone()
                        if tr_l2 and tr_l2[0] and tr_l2[1]:
                            meta["actual_time_range"] = [str(tr_l2[0]), str(tr_l2[1])]
                    except Exception:
                        pass

        if not defer_views and l1_main_paths and l2_main_paths:
            # 跨源 ASOF JOIN：将每次 L2 537 调度关联至同 (dataset_id, cell_key, crnti) 前序最近一次有效 L1 SRS 测量
            l1_pref = ", ".join(
                f"l1.{sql_ident(c)} AS {sql_ident('l1_srs__' + c)}"
                for c in ("radio_slot", "usrRsrp", "srsUeNiDb", "preSinr", "taValue", "ueLayerNum", "freqUserRbNum")
                if c in set(meta["l1_columns"])
            )
            l2_pref = ", ".join(
                f"l2.{sql_ident(c)} AS {sql_ident('l2_537__' + c)}"
                for c in ("radio_slot", "schedRank", "ulMcs", "dlMcs", "rbNum", "harqNackFlag", "taCmd")
                if c in set(meta["l2_columns"])
            )
            con.execute(
                f"""
                CREATE TEMP VIEW v_segment_window AS
                SELECT
                    l2.dataset_id,
                    l2.cell_key,
                    l2.crnti,
                    {l2_pref}{(', ' + l1_pref) if l1_pref else ''}
                FROM v_l2_537_valid l2
                ASOF LEFT JOIN v_l1_srs_valid l1
                  ON l2.dataset_id = l1.dataset_id
                 AND l2.cell_key = l1.cell_key
                 AND l2.crnti = l1.crnti
                 AND l2.radio_slot >= l1.radio_slot;
                """
            )

        yield con, meta
    except Exception as exc:
        if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
            from ..cancel import OperationCancelledError

            raise OperationCancelledError(cancel_token.reason) from exc
        raise
    finally:
        if bind_cm is not None:
            bind_cm.__exit__(None, None, None)
        con.close()


def bind_primary_metric_view(
    con: duckdb.DuckDBPyConnection,
    meta: dict[str, Any],
    requested_metrics: list[str] | tuple[str, ...] = (),
) -> tuple[str, set[str]]:
    """为通用统计/时序/绘图工具选择主数据视图，并在纯 L2 537 或全 L2 指标场景下无缝绑定 `v_l2_537_valid`。

    返回 `(active_source_type, available_columns_set)`：
    - `active_source_type` 为 `"l1_srs"`、`"l2_537"` 或 `"none"`；
    - 当选择 `"l2_537"` 时，仅在当前工具连接上临时将 `v_l1_srs_valid` 别名指向 `v_l2_537_valid`，
      不伪造 `meta["has_l1"]` 或 `v_audit_rows`，确保既有 L1 指标/波形/图表引擎零重构复用且纯 537 零崩溃。
    """
    has_l1 = bool(meta.get("has_l1"))
    has_l2 = bool(meta.get("has_l2"))
    l1_cols = set(meta.get("l1_columns") or [])
    l2_cols = set(meta.get("l2_columns") or [])
    req = [m for m in requested_metrics if m]

    use_l2 = False
    if has_l2 and not has_l1:
        use_l2 = True
    elif has_l2 and has_l1 and req:
        if not any(m in l1_cols for m in req) and any(m in l2_cols for m in req):
            use_l2 = True

    if use_l2:
        fs_sel = "" if "flow_status" in l2_cols else ", 'VALID_FLOW' AS flow_status"
        con.execute(f"CREATE OR REPLACE TEMP VIEW v_l1_srs_valid AS SELECT *{fs_sel} FROM v_l2_537_valid;")
        con.execute(f"CREATE OR REPLACE TEMP VIEW v_l1_srs_raw AS SELECT *{fs_sel} FROM v_l2_537_valid;")
        return "l2_537", l2_cols | {"flow_status"}
    if has_l1:
        return "l1_srs", l1_cols
    return "none", set()
