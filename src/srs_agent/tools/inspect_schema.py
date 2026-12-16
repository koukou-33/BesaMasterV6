"""原子工具 1：inspect_schema（盘点启用数据集、小区实例、流控覆盖、活跃列与稀疏长数组）。"""

from __future__ import annotations

import time
from typing import Any

from ..data.duckdb_session import open_session_duckdb
from ..schemas import (
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint


def run_inspect_schema(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    keyword_filter: str = "",
) -> ToolArtifact:
    t0 = time.perf_counter()
    qfp = compute_query_fingerprint(
        {"tool": "inspect_schema", "ds": sorted(dataset_ids), "kw": keyword_filter, "scope": scope.model_dump() if scope else {}}
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    sentinels = rt.catalog.get_sentinels_map("l1_srs")

    with open_session_duckdb(
        rt.db,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels,
        threads=rt.settings.duckdb_threads,
        memory_limit=rt.settings.duckdb_memory_limit,
    ) as (con, meta):
        ds_summaries: dict[str, Any] = {}
        claims: dict[str, ClaimableMetric] = {}
        total_valid = 0
        any_partial = False

        if meta["has_l1"]:
            for did in dataset_ids:
                dlit = did.replace("'", "''")
                row = con.execute(
                    f"""
                    SELECT
                        COUNT(*) AS valid_rows,
                        COUNT(DISTINCT cell_key) AS cells,
                        COUNT(DISTINCT domain_id) AS domains,
                        COUNT(DISTINCT segment_id) AS segs,
                        MIN(radio_slot) AS min_slot,
                        MAX(radio_slot) AS max_slot
                    FROM v_l1_srs_valid
                    WHERE dataset_id = '{dlit}'
                    """
                ).fetchone()
                aud = con.execute(
                    f"SELECT COUNT(*) FROM v_audit_rows WHERE dataset_id = '{dlit}'"
                ).fetchone()
                v_rows = int(row[0] or 0) if row else 0
                a_rows = int(aud[0] or 0) if aud else 0
                cov = "partial" if a_rows > 0 else "complete"
                if a_rows > 0:
                    any_partial = True
                total_valid += v_rows

                cell_rows = con.execute(
                    f"SELECT DISTINCT cell_key FROM v_l1_srs_valid WHERE dataset_id = '{dlit}' ORDER BY cell_key"
                ).fetchall()
                cell_keys_list = [r[0] for r in cell_rows]
                ds_summaries[did] = {
                    "alias": labels[did],
                    "valid_rows": v_rows,
                    "audit_dropped_rows": a_rows,
                    "coverage_status": cov,
                    "cell_keys": cell_keys_list,
                    "cell_count": len(cell_keys_list),
                    "domain_count": int(row[2] or 0) if row else 0,
                    "segment_count": int(row[3] or 0) if row else 0,
                    "slot_range": [row[4], row[5]] if row else [None, None],
                }
                claims[f"$.datasets.{did}.valid_rows"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.valid_rows",
                    value=v_rows,
                    unit="条",
                    label=f"{labels[did]} 有效业务行数",
                    coverage_status=cov,  # type: ignore[arg-type]
                )
                claims[f"$.datasets.{did}.audit_dropped_rows"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.audit_dropped_rows",
                    value=a_rows,
                    unit="条",
                    label=f"{labels[did]} 流控/损坏剔除行数",
                    coverage_status=cov,  # type: ignore[arg-type]
                )
                claims[f"$.datasets.{did}.cell_count"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.cell_count",
                    value=len(cell_keys_list),
                    unit="个",
                    label=f"{labels[did]} 覆盖小区数",
                    coverage_status=cov,  # type: ignore[arg-type]
                )
        elif meta["has_l2"]:
            for did in dataset_ids:
                dlit = did.replace("'", "''")
                row = con.execute(
                    f"""
                    SELECT
                        COUNT(*) AS valid_rows,
                        COUNT(DISTINCT cell_key) AS cells,
                        COUNT(DISTINCT domain_id) AS domains,
                        COUNT(DISTINCT segment_id) AS segs,
                        MIN(radio_slot) AS min_slot,
                        MAX(radio_slot) AS max_slot
                    FROM v_l2_537_valid
                    WHERE dataset_id = '{dlit}'
                    """
                ).fetchone()
                v_rows = int(row[0] or 0) if row else 0
                total_valid += v_rows
                cell_rows = con.execute(
                    f"SELECT DISTINCT cell_key FROM v_l2_537_valid WHERE dataset_id = '{dlit}' ORDER BY cell_key"
                ).fetchall()
                cell_keys_list = [r[0] for r in cell_rows]
                ds_summaries[did] = {
                    "alias": labels[did],
                    "source_type": "l2_537",
                    "valid_rows": v_rows,
                    "audit_dropped_rows": 0,
                    "coverage_status": "complete",
                    "cell_keys": cell_keys_list,
                    "cell_count": len(cell_keys_list),
                    "domain_count": int(row[2] or 0) if row else 0,
                    "segment_count": int(row[3] or 0) if row else 0,
                    "slot_range": [row[4], row[5]] if row else [None, None],
                }
                claims[f"$.datasets.{did}.valid_rows"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.valid_rows",
                    value=v_rows,
                    unit="条",
                    label=f"{labels[did]} L2 537 调度有效行数",
                    coverage_status="complete",
                )
                claims[f"$.datasets.{did}.cell_count"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.cell_count",
                    value=len(cell_keys_list),
                    unit="个",
                    label=f"{labels[did]} L2 537 覆盖小区数",
                    coverage_status="complete",
                )

        l1_cols = meta["l1_columns"]
        l2_cols = meta["l2_columns"]
        if keyword_filter:
            kw = keyword_filter.lower()
            l1_cols = [c for c in l1_cols if kw in c.lower()]
            l2_cols = [c for c in l2_cols if kw in c.lower()]

        summary_dict = {
            "datasets": ds_summaries,
            "has_l1": meta["has_l1"],
            "has_l1_arrays": meta["has_l1_arrays"],
            "has_l2_537": meta["has_l2"],
            "active_l1_columns_count": len(meta["l1_columns"]),
            "active_l2_columns_count": len(meta["l2_columns"]),
            "matched_l1_columns": l1_cols[:80],
            "l2_columns": l2_cols[:40],
        }

    cov_global = "partial" if any_partial else "complete"
    highlights = (
        f"共盘点 {len(dataset_ids)} 份数据集，合计有效行 {total_valid:,} 条，"
        f"L1 活跃列 {len(meta['l1_columns'])} 列，L2 活跃列 {len(meta['l2_columns'])} 列，覆盖态={cov_global}"
    )
    return rt.register_artifact(
        tool_name="inspect_schema",
        op="inspect_schema",
        evidence_type=EvidenceType.SCHEMA_OVERVIEW,
        grain=DrillLevel.CELL,
        coverage_status=cov_global,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="inspect_schema",
            op="inspect_schema",
            dataset_ids=dataset_ids,
            metrics=[],
            evidence_type=EvidenceType.SCHEMA_OVERVIEW,
            drill_level=DrillLevel.CELL,
            scope=scope,
        ),
        row_count=total_valid,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
