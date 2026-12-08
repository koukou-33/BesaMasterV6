"""Stage 5 多源零重构扩展：L2 537 调度跟踪极速 ETL（复用 8 大系统坐标列与 DuckDB ASOF JOIN）。"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import duckdb

from ..config import AppSettings
from ..schemas import DatasetAsset
from .header_norm import detect_encoding_and_header, normalize_headers_dynamic, sql_ident
from .input_resolver import compute_file_fingerprint, compute_file_id, resolve_input_files
from .metadata_db import MetadataDB


def ingest_l2_537_file(
    csv_path: Path,
    out_dir: Path,
    *,
    dataset_id: str,
    file_seq: int = 1,
    scs_khz: int = 30,
) -> dict[str, Any]:
    """将 L2 537 调度跟踪 CSV 标准化为携带统一 8 大系统坐标列的 Parquet。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    file_id = compute_file_id(str(csv_path))
    out_parquet = out_dir / f"{file_id}_{csv_path.stem}_l2_537.parquet"
    enc, raw_headers = detect_encoding_and_header(csv_path)
    norm_headers, _ = normalize_headers_dynamic(raw_headers)
    cols_set = set(norm_headers)

    slots_per_subframe = max(1, scs_khz // 15)
    slots_per_frame = 10 * slots_per_subframe

    csv_sql = str(csv_path).replace("\\", "/").replace("'", "''")
    pq_sql = str(out_parquet).replace("\\", "/").replace("'", "''")
    ds_lit = dataset_id.replace("'", "''")
    fid_lit = file_id.replace("'", "''")

    slot_calc = (
        f"CAST(frmNum AS BIGINT) * {slots_per_frame} + CAST(slotNo AS BIGINT)"
        if ("frmNum" in cols_set and "slotNo" in cols_set)
        else (
            f"CAST(frmNum AS BIGINT) * {slots_per_frame} + CAST(subFrmNum AS BIGINT) * {slots_per_subframe} + CAST(slotId AS BIGINT)"
            if all(c in cols_set for c in ("frmNum", "subFrmNum", "slotId"))
            else "NULL"
        )
    )
    inst_expr = "COALESCE(CAST(l2PhyCellInst AS VARCHAR), '0')" if "l2PhyCellInst" in cols_set else "'0'"
    cell_key_expr = f"CAST(logicCellId AS VARCHAR) || '_' || {inst_expr}" if "logicCellId" in cols_set else "'0_0'"

    with duckdb.connect(":memory:") as con:
        con.execute(
            f"""
            COPY (
                SELECT
                    (CAST({int(file_seq)} AS BIGINT) * 10000000 + ROW_NUMBER() OVER ()) AS record_id,
                    '{ds_lit}' AS dataset_id,
                    '{fid_lit}' AS file_id,
                    ROW_NUMBER() OVER () AS file_row_id,
                    '{fid_lit}_' || ({cell_key_expr}) || '_d0' AS domain_id,
                    {slot_calc} AS radio_slot,
                    {cell_key_expr} AS cell_key,
                    '{ds_lit}_' || ({cell_key_expr}) || '_u' || COALESCE(CAST(crnti AS VARCHAR), '0') || '_s1' AS segment_id,
                    src.*
                FROM read_csv('{csv_sql}', header=true, delim=',', quote='', auto_detect=true, null_padding=true) AS src
            ) TO '{pq_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
            """
        )
        total_rows = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{pq_sql}')").fetchone()[0])

    return {
        "file_id": file_id,
        "encoding": enc,
        "fingerprint": compute_file_fingerprint(csv_path),
        "file_size_mb": round(csv_path.stat().st_size / (1024 * 1024), 3),
        "total_rows": total_rows,
        "main_parquet": str(out_parquet),
    }


def attach_l2_537_to_dataset(
    inputs: list[str],
    *,
    settings: AppSettings,
    db: MetadataDB,
    dataset_id: str,
    scs_khz: int = 30,
) -> list[dict[str, Any]]:
    """将 L2 537 CSV 文件挂载并入库至既有数据集，零重构启用 L1×L2 ASOF JOIN 视图。"""
    files = resolve_input_files(inputs, source_type="l2_537", recursive=True)
    if not files:
        raise FileNotFoundError(f"未找到 L2 537 CSV 文件: {inputs}")

    ds = db.get_dataset(dataset_id)
    if ds is None:
        ds = DatasetAsset(
            dataset_id=dataset_id,
            display_name=dataset_id,
            source_types=["l2_537"],
            scs_khz=scs_khz,  # type: ignore[arg-type]
        )
    else:
        stypes = sorted(set(ds.source_types) | {"l2_537"})
        ds = ds.model_copy(update={"source_types": stypes})
    db.upsert_dataset(ds)

    out_dir = settings.parquet_dir / dataset_id / "l2_537"
    out: list[dict[str, Any]] = []
    for idx, f in enumerate(files, start=1):
        res = ingest_l2_537_file(f, out_dir, dataset_id=dataset_id, file_seq=1000 + idx, scs_khz=scs_khz)
        db.record_source_file(
            dataset_id=dataset_id,
            file_id=res["file_id"],
            source_type="l2_537",
            original_uri=str(f),
            fingerprint=res["fingerprint"],
            encoding=res["encoding"],
            file_size_mb=res["file_size_mb"],
            total_rows=res["total_rows"],
            valid_flow_rows=res["total_rows"],
            short_rows=0,
            rejected_rows=0,
            cell_count=1,
            domain_count=1,
            segment_count=1,
            main_parquet=res["main_parquet"],
            arrays_parquet="",
            status="READY",
        )
        out.append(res)
    return out
