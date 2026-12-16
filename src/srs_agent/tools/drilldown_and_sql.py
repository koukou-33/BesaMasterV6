"""原子工具 5：drilldown_and_sql（毫秒级单点/区间回查 + 纵深锁死只读 SQL 沙箱）。"""

from __future__ import annotations

import time
from typing import Any

from ..data.duckdb_session import open_session_duckdb
from ..data.header_norm import build_clean_array_sql_expr
from ..safe_sql import UnsafeSqlError, run_sandboxed_sql
from ..schemas import (
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
    sanitize_json_value,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint


def run_explain_result(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    record_id: int | None = None,
    slot_range: tuple[int, int] | None = None,
    rb_range: tuple[int, int] | None = None,
    limit: int = 20,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
) -> ToolArtifact:
    """毫秒级回查原始宽表行、source_file:file_row_id 及按 rxAntNum 清洗后的有效长数组。"""
    t0 = time.perf_counter()
    eff_scope = scope.model_copy() if scope else ScopeFilter()
    if slot_range is not None:
        eff_scope.slot_range = slot_range
    if rb_range is not None:
        eff_scope.rb_range = rb_range

    qfp = compute_query_fingerprint(
        {
            "tool": "explain_result",
            "ds": sorted(dataset_ids),
            "record_id": record_id,
            "slot_range": slot_range,
            "rb_range": rb_range,
            "limit": limit,
            "scope": eff_scope.model_dump(),
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")

    with open_session_duckdb(
        rt.db,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=eff_scope,
        catalog_sentinels=sentinels_map,
        threads=rt.settings.duckdb_threads,
        memory_limit=rt.settings.duckdb_memory_limit,
    ) as (con, meta):
        where = f"record_id = {int(record_id)}" if record_id is not None else "TRUE"
        raw_rows: list[dict[str, Any]] = []
        arrays_attached: dict[str, Any] = {}
        limitations: list[str] = []
        source_view = "v_l1_srs_raw" if meta["has_l1"] else ("v_l2_537_valid" if meta["has_l2"] else None)

        if source_view is not None:
            cur = con.execute(f"SELECT * FROM {source_view} WHERE {where} LIMIT {int(limit)}")
            cols = [d[0] for d in cur.description]
            raw_rows = [sanitize_json_value(dict(zip(cols, r))) for r in cur.fetchall()]

            # 补充原始文件名定位
            file_map = meta.get("file_map") or {}
            for row in raw_rows:
                fid = str(row.get("file_id", ""))
                row["source_location"] = f"{file_map.get(fid, fid)}:{row.get('file_row_id')}"

            # 若存在 L1 长数组附表且回查单条记录，附加按 rxAntNum 截断去空后的有效长数组
            if meta["has_l1"] and meta["has_l1_arrays"] and raw_rows:
                rec_ids = ", ".join(str(int(r["record_id"])) for r in raw_rows[:5] if r.get("record_id") is not None)
                if rec_ids:
                    arr_cols = [
                        r[0]
                        for r in con.execute("DESCRIBE SELECT * FROM v_l1_srs_arrays LIMIT 0").fetchall()
                        if r[0] not in ("record_id", "dataset_id", "file_id", "file_row_id")
                    ]
                    for ac in arr_cols[:4]:
                        rx_col = "rxAntNum" if (ac in ("isRsrp", "freqAntNi") and "rxAntNum" in set(meta["l1_columns"])) else None
                        clean_expr = build_clean_array_sql_expr(ac, rx_col, sentinels=(-32768, 65535))
                        arows = con.execute(
                            f"""
                            SELECT m.record_id, {clean_expr} AS clean_arr
                            FROM v_l1_srs_raw m
                            JOIN v_l1_srs_arrays a USING (record_id)
                            WHERE m.record_id IN ({rec_ids})
                            """
                        ).fetchall()
                        arrays_attached[ac] = {int(r[0]): sanitize_json_value(r[1]) for r in arows}
        else:
            limitations.append("当前会话未挂载任何可读 L1 SRS 或 L2 537 数据视图，无法回查原始行")

    hl = f"回查命中 {len(raw_rows)} 条原始记录" + (f"（视图={source_view}）" if source_view == "v_l2_537_valid" else "") + (
        f"（含 {len(arrays_attached)} 族有效长数组）" if arrays_attached else ""
    )
    return rt.register_artifact(
        tool_name="drilldown_and_sql",
        op="explain_result",
        evidence_type=EvidenceType.EVIDENCE_DRILLDOWN,
        grain=DrillLevel.RECORD,
        coverage_status="complete" if source_view else "partial",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="drilldown_and_sql",
            op="explain_result",
            dataset_ids=dataset_ids,
            metrics=[],
            evidence_type=EvidenceType.EVIDENCE_DRILLDOWN,
            drill_level=DrillLevel.RECORD,
            scope=eff_scope,
        ),
        row_count=len(raw_rows),
        brief_highlights=hl,
        summary_dict={"matched_count": len(raw_rows), "source_view": source_view, "arrays_attached": arrays_attached},
        sample_rows=raw_rows[:limit],
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


def run_safe_sql_tool(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    sql: str,
    purpose: str = "",
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
) -> ToolArtifact:
    """在 `SET enable_external_access = false;` + 白名单视图沙箱中执行只读 SQL。"""
    from ..schemas import ClaimableMetric

    t0 = time.perf_counter()
    qfp = compute_query_fingerprint(
        {
            "tool": "run_safe_sql",
            "ds": sorted(dataset_ids),
            "sql": sql.strip(),
            "scope": scope.model_dump() if scope else {},
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    with open_session_duckdb(
        rt.db,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
        threads=rt.settings.duckdb_threads,
        memory_limit="512MB",
    ) as (con, meta):
        # 在执行 SET enable_external_access = false 锁死文件系统前，先将活跃视图物化至内存临时表，
        # 既保证 100% 物理切断外部文件读取（如 read_text('.env')），又确保沙箱内查询正常访问业务视图
        for vname, enabled in (
            ("v_l1_srs_valid", meta["has_l1"]),
            ("v_l1_srs_raw", meta["has_l1"]),
            ("v_audit_rows", meta["has_l1"]),
            ("v_l2_537_valid", meta["has_l2"]),
            ("v_segment_window", meta["has_l1"] and meta["has_l2"]),
        ):
            if enabled:
                con.execute(f"CREATE TEMP TABLE __mat_{vname} AS SELECT * FROM {vname};")
                con.execute(f"DROP VIEW {vname};")
                con.execute(f"ALTER TABLE __mat_{vname} RENAME TO {vname};")
        try:
            rows = run_sandboxed_sql(
                con,
                sql,
                timeout_seconds=rt.settings.sql_timeout_s,
                max_rows=500,
                lock_external_access=True,
            )
        except UnsafeSqlError as exc:
            rt.logger.emit("tool_exec", "sql_sandbox_blocked", {"sql": sql, "reason": str(exc)}, level="WARNING")
            raise

    claims: dict[str, ClaimableMetric] = {}
    sql_rows_for_summary = rows[:12]
    if 0 < len(rows) <= 12:
        for i, row in enumerate(sql_rows_for_summary):
            if not isinstance(row, dict):
                continue
            grp_lbl = ""
            for gk in ("rank_group", "group_label", "cell_key", "bucket", "grp"):
                if gk in row and row[gk] is not None:
                    grp_lbl = f"[{row[gk]}] "
                    break
            for col_k, val in row.items():
                if isinstance(val, bool) or not isinstance(val, (int, float)):
                    continue
                if col_k in ("record_id", "file_row_id", "crnti", "ambr", "tti"):
                    continue
                col_low = col_k.lower()
                unit_s = (
                    "%"
                    if col_low.endswith("_pct") or "pct" in col_low
                    else ("条" if col_low.endswith("_cnt") or col_low in ("cnt", "n", "rows", "total_rows") else "")
                )
                rval = round(float(val), 4) if isinstance(val, float) else int(val)
                claims[f"$.sql_rows[{i}].{col_k}"] = ClaimableMetric(
                    metric_path=f"$.sql_rows[{i}].{col_k}",
                    value=rval,
                    unit=unit_s,
                    label=f"{purpose or 'SQL'} {grp_lbl}{col_k}".strip(),
                )

    return rt.register_artifact(
        tool_name="drilldown_and_sql",
        op="run_safe_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="drilldown_and_sql",
            op="run_safe_sql",
            dataset_ids=dataset_ids,
            metrics=[],
            evidence_type=EvidenceType.SQL_EXPLORATION,
            drill_level=DrillLevel.RECORD,
            scope=scope,
        ),
        row_count=len(rows),
        brief_highlights=f"受控只读 SQL 返回 {len(rows)} 行" + (f" ({purpose})" if purpose else ""),
        summary_dict={"purpose": purpose, "row_count": len(rows), "sql": sql, "sql_rows": sql_rows_for_summary},
        claimable_metrics=claims,
        sample_rows=rows[:50],
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
