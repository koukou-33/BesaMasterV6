"""生产级 L1 SRS 极速无损 ETL 引擎（单趟 Pass 1 + Pass 2A/2B 内存解耦 + SQLite 元数据提交）。"""

from __future__ import annotations

import collections
import concurrent.futures
import csv
import operator
import os
import re
import shutil
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Sequence

import duckdb

from ..cancel import CancellationToken, OperationCancelledError
from ..config import AppSettings
from ..logging_ctx import StructuredLogger, bind_log_context
from ..schemas import DatasetAsset
from .header_norm import (
    ARRAY_COL_RE,
    CORE_WHITELIST,
    detect_csv_source_type,
    detect_encoding_and_header,
    fast_prescan_row_structure,
    normalize_headers_dynamic,
    split_active_cols_by_array_policy,
    sql_ident,
    transcode_to_utf8_if_needed,
)
from .input_resolver import (
    compute_file_fingerprint,
    compute_file_id,
    is_unc_path,
    resolve_input_files,
)
from .metadata_db import MetadataDB
from .time_align import compute_coordinates_and_continuity_fill, compute_sounding_round_ids


@dataclass
class EtlFileResult:
    dataset_id: str
    display_name: str
    scs_khz: int
    file_id: str
    file_path: str
    fingerprint: str
    encoding: str
    file_size_mb: float
    total_columns: int
    tlv_count: int
    total_rows: int
    empty_lines_skipped: int
    short_rows: int
    extra_rows: int
    rejected_rows: int
    valid_flow_rows: int
    dropped_flow_rows: int
    cell_count: int
    domain_count: int
    segment_count: int
    continuity_filled_cells: dict[str, int]
    active_main_cols: int
    auto_inferred_numeric_cols: int
    dropped_all_null_cols: int
    long_array_families: list[str]
    t_total_s: float
    main_parquet: str
    arrays_parquet: str
    source_type: str = "l1_srs"
    error_code: str | None = None
    error: str | None = None


def load_catalog_dtypes(catalog_path: Path | None) -> dict[str, str]:
    """从 field_catalog YAML 读取字段与短数组的显式 dtype（杜绝 DECIMAL）。"""
    dtype_map: dict[str, str] = {}
    if catalog_path is None or not catalog_path.exists():
        return dtype_map

    import yaml

    def _map_type(raw_dt: str | None) -> str | None:
        if not raw_dt:
            return None
        dt_low = str(raw_dt).lower()
        if dt_low in ("int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64", "bigint", "integer"):
            return "BIGINT"
        if dt_low in ("float32", "float64", "double", "float"):
            return "DOUBLE"
        if dt_low in ("bool", "boolean"):
            return "BOOLEAN"
        if dt_low in ("string", "varchar"):
            return "VARCHAR"
        return None

    data = yaml.safe_load(catalog_path.read_text(encoding="utf-8")) or {}
    for fname, meta in (data.get("fields") or {}).items():
        mapped = _map_type((meta or {}).get("dtype"))
        if mapped:
            dtype_map[fname] = mapped
    for fam, meta in (data.get("array_families") or {}).items():
        if (meta or {}).get("storage") == "main_flat":
            length = int((meta or {}).get("length", 0))
            mapped = _map_type((meta or {}).get("dtype"))
            if mapped:
                for i in range(length):
                    dtype_map[f"{fam}[{i}]"] = mapped
    return dtype_map


def _bulk_load_temp_table_via_csv(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    schema: Sequence[tuple[str, str]],
    rows: Sequence[Sequence[Any]],
    temp_dir: Path,
    *,
    cancel_token: CancellationToken | None = None,
) -> None:
    """零第三方依赖向量化批量写入 DuckDB 临时表（替代极慢的逐行 executemany）。"""
    col_ddl = ", ".join(f"{sql_ident(name)} {dtype}" for name, dtype in schema)
    if not rows:
        con.execute(f"CREATE OR REPLACE TEMP TABLE {sql_ident(table_name)}({col_ddl});")
        return

    tmp_csv = temp_dir / f"bulk_{table_name}_{os.getpid()}_{uuid.uuid4().hex[:8]}.csv"
    try:
        with tmp_csv.open("w", encoding="utf-8", newline="") as fout:
            writer = csv.writer(fout)
            buf: list[list[Any]] = []
            for idx, r in enumerate(rows, start=1):
                buf.append(
                    [
                        ""
                        if v is None
                        else ("true" if v else "false")
                        if isinstance(v, bool)
                        else v
                        for v in r
                    ]
                )
                if idx % 20000 == 0:
                    writer.writerows(buf)
                    buf.clear()
                    if cancel_token is not None:
                        cancel_token.check()
            if buf:
                writer.writerows(buf)

        if cancel_token is not None:
            cancel_token.check()

        cols_spec = "{" + ", ".join(f"'{name}': '{dtype}'" for name, dtype in schema) + "}"
        csv_sql = str(tmp_csv).replace("\\", "/").replace("'", "''")
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE {sql_ident(table_name)} AS
            SELECT * FROM read_csv(
                '{csv_sql}',
                header=false,
                delim=',',
                quote='"',
                escape='"',
                nullstr='',
                columns={cols_spec},
                auto_detect=false
            );
            """
        )
    finally:
        try:
            tmp_csv.unlink(missing_ok=True)
        except OSError:
            pass


_NON_COMMA_RE = re.compile(rb"[^,]+")
_WIDE_COL_THRESHOLD = 500
_SLIM_FASTPATH_MAX_MB = 32.0
# UAT-06 / UX-07: 确保梳齿与时隙定位核心列不被稀疏裁剪误删
_SRS_PRESERVE_WHITELIST: frozenset[str] = CORE_WHITELIST | frozenset(
    {"ktcIdx", "combIdx", "ktcType", "slotId", "subFrmNum", "resourceId"}
)


def _fast_prescan_and_detect_active(
    csv_path: Path, expected_cols: int, cancel_token: object | None = None
) -> tuple[int, int, list[int], list[int], bytearray]:
    """融合行结构预扫与 C 级正则非空列探测，单遍扫描识别活跃列（与 DuckDB quote='' nullstr='' 1:1 等价）。"""
    expected_commas = expected_cols - 1
    short_row_ids: list[int] = []
    extra_row_ids: list[int] = []
    active_mask = bytearray(expected_cols)
    logical_row_id = 0
    empty_lines_skipped = 0
    finditer = _NON_COMMA_RE.finditer

    with csv_path.open("rb", buffering=8 * 1024 * 1024) as f:
        _ = f.readline()
        for line_no, line in enumerate(f, start=1):
            if cancel_token is not None and (line_no & 0x3FFF) == 0:
                cancel_token.check()  # type: ignore[attr-defined]
            if not line or line.strip() == b"":
                empty_lines_skipped += 1
                continue
            logical_row_id += 1
            line_body = line.rstrip(b"\r\n")
            commas = line_body.count(b",")
            if commas < expected_commas:
                short_row_ids.append(logical_row_id)
            elif commas > expected_commas:
                extra_row_ids.append(logical_row_id)

            col_idx = 0
            prev_end = 0
            for m in finditer(line_body):
                start = m.start()
                col_idx += start - prev_end
                if col_idx >= expected_cols:
                    break
                active_mask[col_idx] = 1
                prev_end = m.end()

    return logical_row_id, empty_lines_skipped, short_row_ids, extra_row_ids, active_mask


def _write_slim_csv(
    src_csv: Path,
    dst_csv: Path,
    needed_indices: list[int],
    cancel_token: object | None = None,
) -> None:
    """流式投影宽表稀疏 CSV 的必要列到无表头瘦身临时 CSV（尊重 cancel_token，1:1 保持非空行序）。"""
    max_idx = needed_indices[-1]
    getter = operator.itemgetter(*needed_indices)
    single_col = len(needed_indices) == 1
    buf: list[bytes] = []
    buf_bytes = 0
    flush_threshold = 2 * 1024 * 1024

    try:
        with src_csv.open("rb", buffering=8 * 1024 * 1024) as fin, dst_csv.open(
            "wb", buffering=8 * 1024 * 1024
        ) as fout:
            _ = fin.readline()
            for line_no, line in enumerate(fin, start=1):
                if cancel_token is not None and (line_no & 0x3FFF) == 0:
                    cancel_token.check()  # type: ignore[attr-defined]
                if not line or line.strip() == b"":
                    continue
                parts = line.rstrip(b"\r\n").split(b",")
                if len(parts) <= max_idx:
                    parts.extend([b""] * (max_idx + 1 - len(parts)))
                out_line = (getter(parts) if single_col else b",".join(getter(parts))) + b"\n"
                buf.append(out_line)
                buf_bytes += len(out_line)
                if buf_bytes >= flush_threshold:
                    fout.write(b"".join(buf))
                    buf.clear()
                    buf_bytes = 0
            if buf:
                fout.write(b"".join(buf))
    except BaseException:
        dst_csv.unlink(missing_ok=True)
        raise


def _build_columns_spec(col_names: Sequence[str]) -> str:
    return "{" + ", ".join(f"'{c.replace(chr(39), chr(39) * 2)}': 'VARCHAR'" for c in col_names) + "}"


def ingest_single_srs_file(
    csv_path: Path,
    out_dir: Path,
    temp_dir: Path,
    *,
    dataset_id: str,
    display_name: str,
    file_seq: int = 1,
    scs_khz: int = 30,
    catalog_dtypes: dict[str, str] | None = None,
    duckdb_threads: int = 2,
    duckdb_memory_limit: str = "4GB",
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_token: CancellationToken | None = None,
) -> EtlFileResult:
    t0 = time.perf_counter()
    effective_threads = max(1, int(duckdb_threads))
    orig_path_str = str(csv_path)
    orig_name = csv_path.name
    unc_flag = is_unc_path(orig_path_str)
    file_id = compute_file_id(orig_path_str)
    out_dir.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    main_parquet = out_dir / f"{file_id}_{csv_path.stem}_main.parquet"
    arrays_parquet = out_dir / f"{file_id}_{csv_path.stem}_arrays.parquet"
    staged_local: Path | None = None
    transcoded_tmp: Path | None = None
    slim_tmp: Path | None = None
    file_size_mb = 0.0
    detected_encoding = "unknown"
    fingerprint = ""
    catalog_dtypes = catalog_dtypes or {}

    def _check_cancel() -> None:
        if cancel_token is not None:
            cancel_token.check()

    def _emit(stage: str, file_progress: float, msg: str, **extra: Any) -> None:
        if progress_callback is None:
            return
        try:
            progress_callback(
                {
                    "file_seq": file_seq,
                    "file_name": orig_name,
                    "stage": stage,
                    "file_progress": round(max(0.0, min(1.0, file_progress)), 3),
                    "message": msg,
                    **extra,
                }
            )
        except Exception:
            pass

    try:
        _check_cancel()
        if unc_flag:
            _emit("STAGING", 0.04, f"正在暂存远程文件 {orig_name} ...")
            stage_dir = temp_dir / "unc_stage"
            stage_dir.mkdir(parents=True, exist_ok=True)
            staged_local = stage_dir / f"{os.getpid()}_{file_id}_{csv_path.name}"
            with csv_path.open("rb") as fin, staged_local.open("wb") as fout:
                while True:
                    _check_cancel()
                    buf = fin.read(4 * 1024 * 1024)
                    if not buf:
                        break
                    fout.write(buf)
            csv_path = staged_local

        _check_cancel()
        file_size_mb = csv_path.stat().st_size / (1024 * 1024)
        _emit("HEADER_DETECT", 0.08, f"探测编码与表头：{orig_name}（{file_size_mb:.2f} MB）", file_size_mb=round(file_size_mb, 3))
        fingerprint = compute_file_fingerprint(csv_path, is_unc=unc_flag)
        _check_cancel()

        detected_encoding, raw_headers = detect_encoding_and_header(csv_path)
        csv_path, transcoded_tmp = transcode_to_utf8_if_needed(
            csv_path, detected_encoding, temp_dir / "utf8_stage", cancel_token=cancel_token
        )
        _check_cancel()
        norm_headers, tlv_count = normalize_headers_dynamic(raw_headers)
        total_cols = len(norm_headers)

        use_wide_py_prescan = total_cols >= _WIDE_COL_THRESHOLD and file_size_mb <= _SLIM_FASTPATH_MAX_MB
        _emit("PRESCAN", 0.18, f"行结构预扫描：{orig_name}（{detected_encoding}, {total_cols} 列）")
        py_active_mask: bytearray | None = None
        if use_wide_py_prescan:
            logical_rows, empty_lines_skipped, short_row_ids, extra_row_ids, py_active_mask = (
                _fast_prescan_and_detect_active(csv_path, total_cols, cancel_token=cancel_token)
            )
        else:
            logical_rows, empty_lines_skipped, short_row_ids, extra_row_ids = fast_prescan_row_structure(
                csv_path, total_cols, cancel_token=cancel_token
            )
        _check_cancel()

        columns_spec = _build_columns_spec(norm_headers)
        csv_sql_path = str(csv_path).replace("\\", "/").replace("'", "''")
        read_csv_expr = (
            f"read_csv('{csv_sql_path}', "
            f"header=true, delim=',', quote='', "
            f"columns={columns_spec}, auto_detect=false, "
            f"nullstr='', null_padding=true, strict_mode=false, "
            f"parallel=true)"
        )

        import contextlib

        with contextlib.ExitStack() as _stack:
            con = _stack.enter_context(duckdb.connect(":memory:"))
            if cancel_token is not None:
                _stack.enter_context(cancel_token.bind_duckdb(con))
            con.execute(f"SET threads={effective_threads};")
            con.execute(f"SET memory_limit='{duckdb_memory_limit}';")
            con.execute("SET preserve_insertion_order=true;")
            short_tmp = str(temp_dir).replace("\\", "/").replace("'", "''")
            con.execute(f"SET temp_directory='{short_tmp}';")

            # Pass 1: 宽表稀疏快路径 / 大宽表双段 Pass 1A+1B / 常规单趟融合
            _emit("PASS1", 0.30, f"Pass 1 列活跃度与数值类型探测：{orig_name}")
            active_cols: list[str] = []
            dropped_null_cols: list[str] = []
            inferred_dtypes: dict[str, str] = {}

            if py_active_mask is not None:
                non_empty_set: set[str] = set()
                for idx_c, col_name in enumerate(norm_headers):
                    is_non_empty = bool(py_active_mask[idx_c])
                    if is_non_empty:
                        non_empty_set.add(col_name)
                    if col_name in _SRS_PRESERVE_WHITELIST or is_non_empty:
                        active_cols.append(col_name)
                    else:
                        dropped_null_cols.append(col_name)

                main_cols, long_array_families = split_active_cols_by_array_policy(active_cols, norm_headers)

                # 若全空裁剪列 >= 50% 且存在有效数据行与 >=2 必要列，流式输出瘦身临时 CSV 供 Pass 1/2A/2B 复用
                needed_set: set[str] = set(main_cols)
                for member_cols in long_array_families.values():
                    needed_set.update(member_cols)
                if (
                    logical_rows > 0
                    and len(dropped_null_cols) >= total_cols * 0.5
                    and len(needed_set) >= 2
                ):
                    col_to_idx = {c: i for i, c in enumerate(norm_headers)}
                    needed_indices = sorted(col_to_idx[c] for c in needed_set)
                    slim_headers = [norm_headers[i] for i in needed_indices]
                    slim_tmp = temp_dir / f"slim_{os.getpid()}_{file_id}_{uuid.uuid4().hex[:8]}.csv"
                    _write_slim_csv(csv_path, slim_tmp, needed_indices, cancel_token=cancel_token)
                    _check_cancel()
                    slim_sql_path = str(slim_tmp).replace("\\", "/").replace("'", "''")
                    slim_columns_spec = _build_columns_spec(slim_headers)
                    read_csv_expr = (
                        f"read_csv('{slim_sql_path}', "
                        f"header=false, delim=',', quote='', "
                        f"columns={slim_columns_spec}, auto_detect=false, "
                        f"nullstr='', null_padding=true, strict_mode=false, "
                        f"parallel=true)"
                    )

                active_unmapped_main = [
                    c for c in main_cols if c not in catalog_dtypes and c in non_empty_set
                ]
                if active_unmapped_main:
                    infer_parts: list[str] = []
                    for c in active_unmapped_main:
                        q = sql_ident(c)
                        infer_parts.append(f"COUNT({q})")
                        infer_parts.append(f"COUNT(TRY_CAST({q} AS DOUBLE))")
                        infer_parts.append(
                            f"COUNT(CASE WHEN NOT CONTAINS(TRIM({q}), '.') AND NOT CONTAINS(LOWER(TRIM({q})), 'e') "
                            f"THEN TRY_CAST({q} AS BIGINT) END)"
                        )
                    infer_row = con.execute(
                        f"SELECT {', '.join(infer_parts)} FROM {read_csv_expr}"
                    ).fetchone()
                    assert infer_row is not None
                    for idx_u, c in enumerate(active_unmapped_main):
                        nn_cnt = int(infer_row[idx_u * 3] or 0)
                        if nn_cnt <= 0:
                            continue
                        dbl_cnt = int(infer_row[idx_u * 3 + 1] or 0)
                        int_cnt = int(infer_row[idx_u * 3 + 2] or 0)
                        if int_cnt == nn_cnt:
                            inferred_dtypes[c] = "BIGINT"
                        elif dbl_cnt == nn_cnt:
                            inferred_dtypes[c] = "DOUBLE"
            elif total_cols >= _WIDE_COL_THRESHOLD:
                # 大宽表回退路径（>32MB）：拆分为 Pass 1A（仅 COUNT(c)）+ Pass 1B（仅对活跃未映射主表列执行 TRY_CAST）
                count_parts = [f"COUNT({sql_ident(c)})" for c in norm_headers]
                counts_part = con.execute(
                    f"SELECT {', '.join(count_parts)} FROM {read_csv_expr}"
                ).fetchone()
                assert counts_part is not None

                non_null_map: dict[str, int] = {}
                for col_name, non_null_cnt in zip(norm_headers, counts_part):
                    cnt = int(non_null_cnt or 0)
                    non_null_map[col_name] = cnt
                    if col_name in _SRS_PRESERVE_WHITELIST or cnt > 0:
                        active_cols.append(col_name)
                    else:
                        dropped_null_cols.append(col_name)

                main_cols, long_array_families = split_active_cols_by_array_policy(active_cols, norm_headers)
                active_unmapped_main = [
                    c for c in main_cols if c not in catalog_dtypes and non_null_map.get(c, 0) > 0
                ]
                if active_unmapped_main:
                    infer_parts = []
                    for c in active_unmapped_main:
                        q = sql_ident(c)
                        infer_parts.append(f"COUNT(TRY_CAST({q} AS DOUBLE))")
                        infer_parts.append(
                            f"COUNT(CASE WHEN NOT CONTAINS(TRIM({q}), '.') AND NOT CONTAINS(LOWER(TRIM({q})), 'e') "
                            f"THEN TRY_CAST({q} AS BIGINT) END)"
                        )
                    infer_row = con.execute(
                        f"SELECT {', '.join(infer_parts)} FROM {read_csv_expr}"
                    ).fetchone()
                    assert infer_row is not None
                    for idx_u, c in enumerate(active_unmapped_main):
                        nn_cnt = non_null_map.get(c, 0)
                        if nn_cnt <= 0:
                            continue
                        dbl_cnt = int(infer_row[idx_u * 2] or 0)
                        int_cnt = int(infer_row[idx_u * 2 + 1] or 0)
                        if int_cnt == nn_cnt:
                            inferred_dtypes[c] = "BIGINT"
                        elif dbl_cnt == nn_cnt:
                            inferred_dtypes[c] = "DOUBLE"
            else:
                full_families: dict[str, int] = collections.Counter()
                for col in norm_headers:
                    m = ARRAY_COL_RE.match(col)
                    if m:
                        full_families[m.group(1)] += 1

                unmapped_candidates = [
                    c
                    for c in norm_headers
                    if c not in catalog_dtypes
                    and (not ARRAY_COL_RE.match(c) or full_families[ARRAY_COL_RE.match(c).group(1)] <= 4)  # type: ignore[union-attr]
                ]

                select_parts = [f"COUNT({sql_ident(c)})" for c in norm_headers]
                for c in unmapped_candidates:
                    q = sql_ident(c)
                    select_parts.append(f"COUNT(TRY_CAST({q} AS DOUBLE))")
                    select_parts.append(
                        f"COUNT(CASE WHEN NOT CONTAINS(TRIM({q}), '.') AND NOT CONTAINS(LOWER(TRIM({q})), 'e') "
                        f"THEN TRY_CAST({q} AS BIGINT) END)"
                    )

                pass1_row = con.execute(f"SELECT {', '.join(select_parts)} FROM {read_csv_expr}").fetchone()
                assert pass1_row is not None

                counts_part = pass1_row[:total_cols]
                infer_part = pass1_row[total_cols:]

                non_null_map = {}
                for col_name, non_null_cnt in zip(norm_headers, counts_part):
                    cnt = int(non_null_cnt or 0)
                    non_null_map[col_name] = cnt
                    if col_name in _SRS_PRESERVE_WHITELIST or cnt > 0:
                        active_cols.append(col_name)
                    else:
                        dropped_null_cols.append(col_name)

                main_cols, long_array_families = split_active_cols_by_array_policy(active_cols, norm_headers)

                for idx_u, c in enumerate(unmapped_candidates):
                    nn_cnt = non_null_map.get(c, 0)
                    if nn_cnt <= 0 or c not in main_cols:
                        continue
                    dbl_cnt = int(infer_part[idx_u * 2] or 0)
                    int_cnt = int(infer_part[idx_u * 2 + 1] or 0)
                    if int_cnt == nn_cnt:
                        inferred_dtypes[c] = "BIGINT"
                    elif dbl_cnt == nn_cnt:
                        inferred_dtypes[c] = "DOUBLE"

            _emit(
                "PASS2_MAIN",
                0.52,
                f"Pass 2A 流控断块、时间坐标对齐与主表转码：{orig_name}（主表 {len(main_cols)} 列 / 长数组 {len(long_array_families)} 族）",
            )

            struct_rows: list[tuple[int, str]] = [
                *((rid, "SHORT_ROW_PADDED") for rid in short_row_ids),
                *((rid, "EXTRA_COLS_TRUNCATED") for rid in extra_row_ids),
            ]
            _bulk_load_temp_table_via_csv(
                con,
                "tmp_row_struct",
                (("file_row_id", "BIGINT"), ("csv_structure_status", "VARCHAR")),
                struct_rows,
                temp_dir,
                cancel_token=cancel_token,
            )

            # Pass 2A 主表：TEMP SEQUENCE 并行转码 + 仅 6 窄列流控断块（避免宽表列穿过 5 级窗口算子）
            proj_exprs: list[str] = []
            for c in main_cols:
                q = sql_ident(c)
                target_type = catalog_dtypes.get(c) or inferred_dtypes.get(c)
                if target_type == "DOUBLE":
                    proj_exprs.append(f"TRY_CAST(NULLIF(TRIM(src.{q}), '') AS DOUBLE) AS {q}")
                elif target_type == "BIGINT":
                    proj_exprs.append(f"TRY_CAST(NULLIF(TRIM(src.{q}), '') AS BIGINT) AS {q}")
                else:
                    proj_exprs.append(f"NULLIF(TRIM(src.{q}), '') AS {q}")

            corrupt_checks: list[str] = []
            for key_col in ("uwTtiCnt1", "logicCellId", "symIdx", "frmNum", "subFrmNum", "slotId", "crnti"):
                if key_col in main_cols:
                    kq = sql_ident(key_col)
                    corrupt_checks.append(
                        f"(src.{kq} IS NOT NULL AND TRIM(src.{kq}) != '' "
                        f"AND UPPER(TRIM(src.{kq})) != 'NULL' "
                        f"AND TRY_CAST(TRIM(src.{kq}) AS BIGINT) IS NULL)"
                    )
            corrupt_expr = f"({' OR '.join(corrupt_checks)})" if corrupt_checks else "FALSE"

            has_flow_cols = all(c in main_cols for c in ("uwTtiCnt1", "logicCellId", "symIdx", "crnti"))
            crnti_expr = (
                '(TRY_CAST(NULLIF(TRIM(src."crnti"), \'\') AS BIGINT) IS NOT NULL) AS __crnti_present'
                if has_flow_cols
                else "TRUE AS __crnti_present"
            )

            stage_select = ", ".join(
                [
                    "ROW_NUMBER() OVER () AS file_row_id",
                    f"{corrupt_expr} AS __is_corrupted",
                    crnti_expr,
                    *proj_exprs,
                ]
            )

            con.execute(f"CREATE TEMP TABLE stage_raw AS SELECT {stage_select} FROM {read_csv_expr} AS src;")
            _check_cancel()

            if has_flow_cols:
                q_tti = sql_ident("uwTtiCnt1")
                q_cell = sql_ident("logicCellId")
                q_sym = sql_ident("symIdx")
                con.execute(
                    f"""
                    CREATE TEMP TABLE stage_flow_meta AS
                    WITH block_marks AS (
                        SELECT
                            m.file_row_id,
                            m.__is_corrupted,
                            m.__crnti_present,
                            m.{q_tti} AS __tti,
                            m.{q_cell} AS __cell,
                            m.{q_sym} AS __sym,
                            CASE
                                WHEN m.__is_corrupted THEN 'CORRUPTED_ROW'
                                ELSE COALESCE(s.csv_structure_status, 'COMPLETE')
                            END AS csv_structure_status,
                            CASE
                                WHEN m.{q_tti} IS NULL OR m.{q_cell} IS NULL OR m.{q_sym} IS NULL
                                  OR COALESCE(LAG(m.__is_corrupted) OVER (ORDER BY m.file_row_id), FALSE)
                                  OR LAG(m.{q_tti}) OVER (ORDER BY m.file_row_id) IS DISTINCT FROM m.{q_tti}
                                  OR LAG(m.{q_cell}) OVER (ORDER BY m.file_row_id) IS DISTINCT FROM m.{q_cell}
                                  OR LAG(m.{q_sym}) OVER (ORDER BY m.file_row_id) IS DISTINCT FROM m.{q_sym}
                                THEN 1 ELSE 0
                            END AS __is_new_block
                        FROM stage_raw m
                        LEFT JOIN tmp_row_struct s ON m.file_row_id = s.file_row_id
                    ),
                    block_ids AS (
                        SELECT *, SUM(__is_new_block) OVER (ORDER BY file_row_id) AS __block_seq
                        FROM block_marks
                    ),
                    block_indexed AS (
                        SELECT *, ROW_NUMBER() OVER (PARTITION BY __block_seq ORDER BY file_row_id) - 1 AS __idx_in_block
                        FROM block_ids
                    ),
                    block_stats AS (
                        SELECT
                            *,
                            MIN(CASE WHEN NOT __crnti_present OR __is_corrupted THEN __idx_in_block END)
                                OVER (PARTITION BY __block_seq) AS __first_bad_idx
                        FROM block_indexed
                    )
                    SELECT
                        file_row_id,
                        csv_structure_status,
                        CASE
                            WHEN __is_corrupted OR __tti IS NULL OR __cell IS NULL OR __sym IS NULL
                                THEN 'INVALID_BLOCK_KEY'
                            WHEN __first_bad_idx IS NULL THEN 'VALID_FLOW'
                            WHEN __crnti_present AND __idx_in_block < __first_bad_idx - 1 THEN 'VALID_FLOW'
                            ELSE 'INVALID_FLOW_CTRL'
                        END AS flow_status
                    FROM block_stats;
                    """
                )
            else:
                con.execute(
                    """
                    CREATE TEMP TABLE stage_flow_meta AS
                    SELECT
                        m.file_row_id,
                        CASE
                            WHEN m.__is_corrupted THEN 'CORRUPTED_ROW'
                            ELSE COALESCE(s.csv_structure_status, 'COMPLETE')
                        END AS csv_structure_status,
                        CASE WHEN m.__is_corrupted THEN 'INVALID_BLOCK_KEY' ELSE 'VALID_FLOW' END AS flow_status
                    FROM stage_raw m
                    LEFT JOIN tmp_row_struct s ON m.file_row_id = s.file_row_id;
                    """
                )
            _check_cancel()

            def _opt_col(cname: str) -> str:
                return f"f.{sql_ident(cname)}" if cname in main_cols else "NULL"

            meta_rows_ext = con.execute(
                f"""
                SELECT
                    f.file_row_id, fl.flow_status,
                    {_opt_col("logicCellId")}, {_opt_col("l2PhyCellInst")},
                    {_opt_col("frmNum")}, {_opt_col("subFrmNum")}, {_opt_col("slotId")},
                    {_opt_col("uwDate")}, {_opt_col("uwTime")}, {_opt_col("crnti")},
                    {_opt_col("compFlag")}, {_opt_col("srsSpfSwitch")},
                    {_opt_col("spfPreSinrThd")}, {_opt_col("spfPreSinr3D4DThd")},
                    {_opt_col("resourceId")}
                FROM stage_raw f
                JOIN stage_flow_meta fl ON f.file_row_id = fl.file_row_id
                ORDER BY f.file_row_id
                """
            ).fetchall()
            _check_cancel()

            meta_rows = [r[:14] for r in meta_rows_ext]
            resource_ids_col = [r[14] for r in meta_rows_ext]

            coords_rows_base, cell_cnt, dom_cnt, seg_cnt, filled_counts = compute_coordinates_and_continuity_fill(
                meta_rows,
                dataset_id=dataset_id,
                file_id=file_id,
                file_seq=file_seq,
                scs_khz=scs_khz,
            )
            _check_cancel()

            slots_per_subframe = max(1, int(scs_khz) // 15)
            srs_period_slots_eff = 40 * slots_per_subframe
            sounding_round_ids = compute_sounding_round_ids(
                row_ids=[c[0] for c in coords_rows_base],
                flow_statuses=[str(r[1]) for r in meta_rows],
                cell_keys=[c[4] for c in coords_rows_base],
                dom_ids=[c[2] for c in coords_rows_base],
                r_slots=[c[3] for c in coords_rows_base],
                crntis=[r[9] for r in meta_rows],
                resource_ids=resource_ids_col,
                srs_period_slots=srs_period_slots_eff,
            )
            coords_rows = [(*c, sr_id) for c, sr_id in zip(coords_rows_base, sounding_round_ids)]
            _check_cancel()

            _bulk_load_temp_table_via_csv(
                con,
                "tmp_coords",
                (
                    ("file_row_id", "BIGINT"),
                    ("record_id", "BIGINT"),
                    ("domain_id", "VARCHAR"),
                    ("radio_slot", "BIGINT"),
                    ("cell_key", "VARCHAR"),
                    ("segment_id", "VARCHAR"),
                    ("__sw_filled_val", "BIGINT"),
                    ("srsSpfSwitch_is_filled", "BOOLEAN"),
                    ("__thd_filled_val", "DOUBLE"),
                    ("spfPreSinrThd_is_filled", "BOOLEAN"),
                    ("__thd34_filled_val", "DOUBLE"),
                    ("spfPreSinr3D4DThd_is_filled", "BOOLEAN"),
                    ("sounding_round_id", "BIGINT"),
                ),
                coords_rows,
                temp_dir,
                cancel_token=cancel_token,
            )
            _check_cancel()

            slot_expr = (
                f"CASE WHEN f.subFrmNum IS NOT NULL AND f.slotId IS NOT NULL "
                f"THEN f.subFrmNum * {slots_per_subframe} + f.slotId ELSE NULL END"
                if ("subFrmNum" in main_cols and "slotId" in main_cols)
                else "NULL"
            )

            fill_override_map = {
                "srsSpfSwitch": ("c.__sw_filled_val", "c.srsSpfSwitch_is_filled"),
                "spfPreSinrThd": ("c.__thd_filled_val", "c.spfPreSinrThd_is_filled"),
                "spfPreSinr3D4DThd": ("c.__thd34_filled_val", "c.spfPreSinr3D4DThd_is_filled"),
            }
            final_col_selects: list[str] = []
            for col in main_cols:
                if col == "sounding_round_id":
                    continue
                q = sql_ident(col)
                if col in fill_override_map:
                    val_expr, flag_expr = fill_override_map[col]
                    final_col_selects.append(f"{val_expr} AS {q}")
                    final_col_selects.append(f"{flag_expr} AS {sql_ident(col + '_is_filled')}")
                else:
                    final_col_selects.append(f"f.{q}")

            main_parquet_sql = str(main_parquet).replace("\\", "/").replace("'", "''")
            ds_lit = dataset_id.replace("'", "''")
            fid_lit = file_id.replace("'", "''")

            con.execute(
                f"""
                COPY (
                    SELECT
                        c.record_id,
                        '{ds_lit}' AS dataset_id,
                        '{fid_lit}' AS file_id,
                        f.file_row_id,
                        c.domain_id,
                        c.radio_slot,
                        c.cell_key,
                        c.segment_id,
                        c.sounding_round_id,
                        {int(scs_khz)} AS scs_khz,
                        fl.csv_structure_status,
                        fl.flow_status,
                        {slot_expr} AS slot_in_frame,
                        {", ".join(final_col_selects)}
                    FROM stage_raw f
                    JOIN stage_flow_meta fl ON f.file_row_id = fl.file_row_id
                    JOIN tmp_coords c ON f.file_row_id = c.file_row_id
                    ORDER BY COALESCE(c.radio_slot, 9223372036854775807), f.file_row_id
                ) TO '{main_parquet_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
                """
            )

            audit_counts = con.execute(
                """
                SELECT
                    COUNT(*),
                    SUM(CASE WHEN flow_status = 'VALID_FLOW' THEN 1 ELSE 0 END),
                    SUM(CASE WHEN csv_structure_status = 'CORRUPTED_ROW' THEN 1 ELSE 0 END)
                FROM stage_flow_meta
                """
            ).fetchone()
            assert audit_counts is not None
            parquet_total = int(audit_counts[0])
            valid_flow_rows = int(audit_counts[1] or 0)
            rejected_rows = int(audit_counts[2] or 0)
            dropped_flow_rows = parquet_total - valid_flow_rows

            con.execute("DROP TABLE stage_raw;")
            con.execute("DROP TABLE stage_flow_meta;")
            con.execute("DROP TABLE tmp_coords;")
            con.execute("DROP TABLE tmp_row_struct;")

            arrays_parquet_str = ""
            if long_array_families:
                _emit(
                    "PASS2_ARRAYS",
                    0.82,
                    f"Pass 2B 长数组 Parquet 压缩：{orig_name}（{len(long_array_families)} 族，有效流控行 {valid_flow_rows}）",
                    total_rows=parquet_total,
                    valid_flow_rows=valid_flow_rows,
                )
                arr_exprs = []
                for family, member_cols in long_array_families.items():
                    cast_items = ", ".join(
                        f"TRY_CAST(NULLIF(TRIM(src.{sql_ident(mc)}), '') AS FLOAT)" for mc in member_cols
                    )
                    arr_exprs.append(f"list_value({cast_items}) AS {sql_ident(family)}")
                arrays_parquet_sql = str(arrays_parquet).replace("\\", "/").replace("'", "''")
                con.execute("CREATE OR REPLACE TEMP SEQUENCE seq_srs_arr_row_id START 1;")
                con.execute(
                    f"""
                    COPY (
                        WITH numbered AS (
                            SELECT
                                nextval('seq_srs_arr_row_id') AS file_row_id,
                                {", ".join(arr_exprs)}
                            FROM {read_csv_expr} AS src
                        )
                        SELECT
                            (CAST({int(file_seq)} AS BIGINT) * 10000000 + file_row_id) AS record_id,
                            '{ds_lit}' AS dataset_id,
                            '{fid_lit}' AS file_id,
                            file_row_id,
                            {", ".join(sql_ident(family) for family in long_array_families.keys())}
                        FROM numbered
                    ) TO '{arrays_parquet_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
                    """
                )
                arrays_parquet_str = str(arrays_parquet)

        elapsed_s = round(time.perf_counter() - t0, 3)
        _emit(
            "FILE_DONE",
            1.0,
            f"完成 {orig_name}：总行数 {parquet_total}，有效流控行 {valid_flow_rows}，小区 {cell_cnt} 个（{elapsed_s:.2f}s）",
            total_rows=parquet_total,
            valid_flow_rows=valid_flow_rows,
            elapsed_s=elapsed_s,
        )
        return EtlFileResult(
            dataset_id=dataset_id,
            display_name=display_name,
            scs_khz=scs_khz,
            file_id=file_id,
            file_path=orig_path_str,
            fingerprint=fingerprint,
            encoding=detected_encoding,
            file_size_mb=round(file_size_mb, 3),
            total_columns=total_cols,
            tlv_count=tlv_count,
            total_rows=parquet_total,
            empty_lines_skipped=empty_lines_skipped,
            short_rows=len(short_row_ids),
            extra_rows=len(extra_row_ids),
            rejected_rows=rejected_rows,
            valid_flow_rows=valid_flow_rows,
            dropped_flow_rows=dropped_flow_rows,
            cell_count=cell_cnt,
            domain_count=dom_cnt,
            segment_count=seg_cnt,
            continuity_filled_cells=filled_counts,
            active_main_cols=len(main_cols),
            auto_inferred_numeric_cols=len(inferred_dtypes),
            dropped_all_null_cols=len(dropped_null_cols),
            long_array_families=sorted(long_array_families.keys()),
            t_total_s=elapsed_s,
            main_parquet=str(main_parquet),
            arrays_parquet=arrays_parquet_str,
        )
    except OperationCancelledError as exc:
        main_parquet.unlink(missing_ok=True)
        arrays_parquet.unlink(missing_ok=True)
        elapsed_s = round(time.perf_counter() - t0, 3)
        _emit(
            "FILE_CANCELLED",
            1.0,
            f"已取消 {orig_name}",
            error=str(exc),
            elapsed_s=elapsed_s,
        )
        raise
    except Exception as exc:
        if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
            main_parquet.unlink(missing_ok=True)
            arrays_parquet.unlink(missing_ok=True)
            raise OperationCancelledError(cancel_token.reason) from exc
        err_low = str(exc).lower()
        is_oom = "out of memory" in err_low or "memory limit" in err_low
        elapsed_s = round(time.perf_counter() - t0, 3)
        _emit(
            "FILE_FAILED",
            1.0,
            f"失败 {orig_name}：{type(exc).__name__}: {exc}",
            error=f"{type(exc).__name__}: {exc}",
            elapsed_s=elapsed_s,
        )
        return EtlFileResult(
            dataset_id=dataset_id,
            display_name=display_name,
            scs_khz=scs_khz,
            file_id=file_id,
            file_path=orig_path_str,
            fingerprint=fingerprint,
            encoding=detected_encoding,
            file_size_mb=round(file_size_mb, 3),
            total_columns=0,
            tlv_count=0,
            total_rows=0,
            empty_lines_skipped=0,
            short_rows=0,
            extra_rows=0,
            rejected_rows=0,
            valid_flow_rows=0,
            dropped_flow_rows=0,
            cell_count=0,
            domain_count=0,
            segment_count=0,
            continuity_filled_cells={},
            active_main_cols=0,
            auto_inferred_numeric_cols=0,
            dropped_all_null_cols=0,
            long_array_families=[],
            t_total_s=elapsed_s,
            main_parquet="",
            arrays_parquet="",
            error_code="OOM_LIMIT" if is_oom else "ETL_ERROR",
            error=f"{type(exc).__name__}: {exc}",
        )
    finally:
        for tmp_f in (staged_local, transcoded_tmp, slim_tmp):
            if tmp_f is not None and tmp_f.exists():
                try:
                    tmp_f.unlink()
                except OSError:
                    pass


def ingest_dataset(
    inputs: list[str],
    *,
    settings: AppSettings,
    db: MetadataDB,
    dataset_id: str | None = None,
    display_name: str | None = None,
    description: str = "",
    tags: list[str] | None = None,
    scs_khz: int = 30,
    workers: int | None = None,
    recursive: bool = True,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_token: CancellationToken | None = None,
) -> tuple[DatasetAsset, list[EtlFileResult]]:
    """端到端数据集入库：解析路径 -> 线程安全并发 ETL（避免 fork 死锁）+ 实时进度上报与即时取消 -> 写入 SQLite 元数据与 logs/etl.jsonl。"""
    settings.ensure_dirs()
    cb_lock = threading.Lock()

    def _check_cancel() -> None:
        if cancel_token is not None:
            cancel_token.check()

    def _emit_job(payload: dict[str, Any]) -> None:
        if progress_callback is None:
            return
        with cb_lock:
            try:
                progress_callback(payload)
            except Exception:
                pass

    _check_cancel()
    _emit_job({"stage": "RESOLVING", "percent": 2, "message": f"正在解析输入路径（{len(inputs)} 项）..."})
    files = resolve_input_files(inputs, source_type="auto", recursive=recursive)
    if not files:
        raise FileNotFoundError(f"未在输入路径中找到匹配的 CSV 文件: {inputs}")

    # 优先按文件名前缀确定性分流（NR_SRS* -> l1_srs，Dest_T537* -> l2_537），未命中明确前缀时再用 <1ms 表头特征兜底
    from .header_norm import classify_source_type_by_filename

    file_source_types: dict[int, str] = {}
    for idx, f in enumerate(files, start=1):
        _check_cancel()
        by_name = classify_source_type_by_filename(f.name)
        if by_name is not None:
            file_source_types[idx] = by_name
            continue
        try:
            _, raw_hd = detect_encoding_and_header(f, sample_scan_bytes=65536)
            norm_hd, _ = normalize_headers_dynamic(raw_hd)
            file_source_types[idx] = detect_csv_source_type(norm_hd, file_name=f.name)
        except Exception:
            file_source_types[idx] = "l2_537" if "537" in f.name.lower() else "l1_srs"

    detected_stypes = sorted(set(file_source_types.values())) or ["l1_srs"]
    l2_cnt = sum(1 for v in file_source_types.values() if v == "l2_537")
    l1_cnt = sum(1 for v in file_source_types.values() if v == "l1_srs")

    ds_id = dataset_id or f"ds_{uuid.uuid4().hex[:8]}"
    default_disp = files[0].stem
    if len(inputs) == 1:
        try:
            in_p = Path(inputs[0]).expanduser()
            if in_p.is_dir() and in_p.name:
                default_disp = in_p.name
        except Exception:
            pass
    disp = display_name or default_disp
    trace_id = uuid.uuid4().hex[:12]
    bind_log_context(trace_id=trace_id, dataset_ids=[ds_id], node_name="etl_srs")

    ds = DatasetAsset(
        dataset_id=ds_id,
        display_name=disp,
        description=description,
        tags=tags or [],
        input_paths=[str(p) for p in inputs],
        source_types=detected_stypes,
        scs_khz=scs_khz,  # type: ignore[arg-type]
        status="INGESTING",
    )
    db.upsert_dataset(ds)

    total_files = len(files)
    file_states: dict[int, dict[str, Any]] = {
        idx: {
            "file_seq": idx,
            "file_name": f.name,
            "source_type": file_source_types[idx],
            "status": "PENDING",
            "stage": "QUEUED",
            "progress": 0.0,
            "total_rows": 0,
            "valid_flow_rows": 0,
            "elapsed_s": 0.0,
            "error": "",
        }
        for idx, f in enumerate(files, start=1)
    }

    def _snapshot(stage: str, message: str, current_idx: int = 0, current_name: str = "") -> dict[str, Any]:
        avg_fp = sum(fs["progress"] for fs in file_states.values()) / max(1, total_files)
        completed_cnt = sum(1 for fs in file_states.values() if fs["status"] in ("DONE", "FAILED"))
        total_valid = sum(int(fs.get("valid_flow_rows") or 0) for fs in file_states.values())
        total_rows = sum(int(fs.get("total_rows") or 0) for fs in file_states.values())
        pct = min(94, max(5, int(round(5 + avg_fp * 89))))
        if stage == "COMMITTING":
            pct = 96
        elif stage == "COMPLETED":
            pct = 100
        return {
            "dataset_id": ds_id,
            "display_name": disp,
            "stage": stage,
            "percent": pct,
            "total_files": total_files,
            "completed_files": completed_cnt,
            "current_file_index": current_idx,
            "current_file_name": current_name,
            "rows_scanned": total_rows,
            "valid_flow_rows": total_valid,
            "message": message,
            "files": [dict(file_states[i]) for i in range(1, total_files + 1)],
        }

    src_summary = (
        f"自动识别 {l2_cnt} 份 L2 537（极速流式通道）+ {l1_cnt} 份 L1 SRS（无损流控通道）"
        if (l2_cnt and l1_cnt)
        else (
            f"自动识别 {l2_cnt} 份 L2 537 调度跟踪文件，切换极速单趟流式 537 通道"
            if l2_cnt
            else f"已解析 {total_files} 份 L1 SRS CSV 文件，准备执行 Pass1/Pass2 无损 ETL"
        )
    )
    _emit_job(_snapshot("PREPARING", src_summary))

    def _on_file_progress(ev: dict[str, Any]) -> None:
        idx = int(ev.get("file_seq") or 1)
        st = str(ev.get("stage") or "PASS1")
        with cb_lock:
            fs = file_states.get(idx)
            if fs is not None:
                fs["stage"] = st
                fs["progress"] = float(ev.get("file_progress") or 0.0)
                if "total_rows" in ev:
                    fs["total_rows"] = int(ev["total_rows"])
                if "valid_flow_rows" in ev:
                    fs["valid_flow_rows"] = int(ev["valid_flow_rows"])
                if "elapsed_s" in ev:
                    fs["elapsed_s"] = float(ev["elapsed_s"])
                if st == "FILE_DONE":
                    fs["status"] = "DONE"
                elif st == "FILE_CANCELLED":
                    fs["status"] = "CANCELLED"
                    fs["error"] = str(ev.get("error") or "已取消")
                elif st == "FILE_FAILED":
                    fs["status"] = "FAILED"
                    fs["error"] = str(ev.get("error") or "")
                else:
                    fs["status"] = "RUNNING"
            snap = _snapshot(st, str(ev.get("message") or ""), current_idx=idx, current_name=str(ev.get("file_name") or ""))
        if progress_callback is not None:
            try:
                progress_callback(snap)
            except Exception:
                pass

    catalog_path = settings.knowledge_dir / "field_catalog" / "l1_srs" / "v1.yaml"
    cat_dtypes = load_catalog_dtypes(catalog_path)
    out_dir_l1 = settings.parquet_dir / ds_id / "l1_srs"
    out_dir_l2 = settings.parquet_dir / ds_id / "l2_537"
    w_cnt = max(1, min(workers if workers is not None else settings.etl_workers, total_files, 4))
    per_worker_threads = max(1, settings.duckdb_threads // w_cnt)

    def _run_one(idx: int, fpath: Path, threads_for_file: int) -> tuple[int, EtlFileResult]:
        _check_cancel()
        st = file_source_types[idx]
        t_dir = settings.tmp_dir / f"t_{ds_id}_{idx}"
        try:
            if st == "l2_537":
                from .etl_l2_537 import ingest_l2_537_file

                try:
                    l2r = ingest_l2_537_file(
                        fpath,
                        out_dir_l2,
                        dataset_id=ds_id,
                        file_seq=1000 + idx,
                        scs_khz=scs_khz,
                        temp_dir=t_dir,
                        duckdb_threads=threads_for_file,
                        duckdb_memory_limit=settings.duckdb_memory_limit,
                        progress_callback=lambda ev: _on_file_progress({**ev, "file_seq": idx}),
                        cancel_token=cancel_token,
                    )
                    return idx, EtlFileResult(
                        dataset_id=ds_id,
                        display_name=disp,
                        scs_khz=scs_khz,
                        file_id=l2r["file_id"],
                        file_path=l2r["file_path"],
                        fingerprint=l2r["fingerprint"],
                        encoding=l2r["encoding"],
                        file_size_mb=l2r["file_size_mb"],
                        total_columns=int(l2r.get("total_columns") or 0),
                        tlv_count=int(l2r.get("tlv_count") or 1),
                        total_rows=int(l2r["total_rows"]),
                        empty_lines_skipped=0,
                        short_rows=0,
                        extra_rows=0,
                        rejected_rows=0,
                        valid_flow_rows=int(l2r["total_rows"]),
                        dropped_flow_rows=0,
                        cell_count=1,
                        domain_count=1,
                        segment_count=1,
                        continuity_filled_cells={},
                        active_main_cols=int(l2r.get("active_main_cols") or 0),
                        auto_inferred_numeric_cols=0,
                        dropped_all_null_cols=0,
                        long_array_families=[],
                        t_total_s=float(l2r.get("t_total_s") or 0.0),
                        main_parquet=l2r["main_parquet"],
                        arrays_parquet="",
                        source_type="l2_537",
                    )
                except OperationCancelledError:
                    raise
                except Exception as exc:
                    return idx, EtlFileResult(
                        dataset_id=ds_id,
                        display_name=disp,
                        scs_khz=scs_khz,
                        file_id=compute_file_id(str(fpath)),
                        file_path=str(fpath),
                        fingerprint="",
                        encoding="unknown",
                        file_size_mb=round(fpath.stat().st_size / (1024 * 1024), 3) if fpath.exists() else 0.0,
                        total_columns=0,
                        tlv_count=0,
                        total_rows=0,
                        empty_lines_skipped=0,
                        short_rows=0,
                        extra_rows=0,
                        rejected_rows=0,
                        valid_flow_rows=0,
                        dropped_flow_rows=0,
                        cell_count=0,
                        domain_count=0,
                        segment_count=0,
                        continuity_filled_cells={},
                        active_main_cols=0,
                        auto_inferred_numeric_cols=0,
                        dropped_all_null_cols=0,
                        long_array_families=[],
                        t_total_s=0.0,
                        main_parquet="",
                        arrays_parquet="",
                        source_type="l2_537",
                        error_code="L2_537_ETL_FAILED",
                        error=str(exc),
                    )
            res = ingest_single_srs_file(
                fpath,
                out_dir_l1,
                t_dir,
                dataset_id=ds_id,
                display_name=disp,
                file_seq=idx,
                scs_khz=scs_khz,
                catalog_dtypes=cat_dtypes,
                duckdb_threads=threads_for_file,
                duckdb_memory_limit=settings.duckdb_memory_limit,
                progress_callback=_on_file_progress,
                cancel_token=cancel_token,
            )
            return idx, res
        finally:
            shutil.rmtree(t_dir, ignore_errors=True)

    results_by_idx: dict[int, EtlFileResult] = {}
    try:
        if w_cnt <= 1 or total_files == 1:
            for idx, f in enumerate(files, start=1):
                _check_cancel()
                _, res = _run_one(idx, f, settings.duckdb_threads)
                results_by_idx[idx] = res
        else:
            # 使用 ThreadPoolExecutor（DuckDB C++ 内核释放 GIL）避免在 FastAPI/uvicorn 中 ProcessPoolExecutor fork 死锁，同时实现零延迟实时进度上报
            with concurrent.futures.ThreadPoolExecutor(max_workers=w_cnt) as pool:
                futs = [pool.submit(_run_one, idx, f, per_worker_threads) for idx, f in enumerate(files, start=1)]
                try:
                    for fut in concurrent.futures.as_completed(futs):
                        idx, res = fut.result()
                        results_by_idx[idx] = res
                except OperationCancelledError:
                    for fut in futs:
                        fut.cancel()
                    raise
        _check_cancel()
    except OperationCancelledError:
        shutil.rmtree(settings.parquet_dir / ds_id, ignore_errors=True)
        db.delete_dataset(ds_id)
        raise

    results = [results_by_idx[i] for i in range(1, total_files + 1)]

    _emit_job(_snapshot("COMMITTING", f"正在写入 SQLite 元数据与审计日志（共 {len(results)} 份文件）..."))
    logger = StructuredLogger(settings.logs_dir)
    ok_cnt = 0
    for r in results:
        file_status = "FAILED" if r.error else "READY"
        if not r.error:
            ok_cnt += 1
        db.record_source_file(
            dataset_id=ds_id,
            file_id=r.file_id,
            source_type=r.source_type,
            original_uri=r.file_path,
            fingerprint=r.fingerprint,
            encoding=r.encoding,
            file_size_mb=r.file_size_mb,
            total_rows=r.total_rows,
            valid_flow_rows=r.valid_flow_rows,
            short_rows=r.short_rows,
            rejected_rows=r.rejected_rows,
            cell_count=r.cell_count,
            domain_count=r.domain_count,
            segment_count=r.segment_count,
            main_parquet=r.main_parquet,
            arrays_parquet=r.arrays_parquet,
            status=file_status,
            error_message=r.error or "",
        )
        payload = asdict(r)
        db.record_etl_audit(trace_id, ds_id, r.file_id, payload)
        logger.emit("etl", "etl_file_finished", payload, level="ERROR" if r.error else "INFO")

    final_status = "READY" if ok_cnt == len(results) else ("PARTIAL_READY" if ok_cnt > 0 else "FAILED")
    ds = db.update_dataset(ds_id, status=final_status) or ds
    _emit_job(
        _snapshot(
            "COMPLETED",
            f"入库完成：{disp}（成功 {ok_cnt}/{len(results)} 份，总有效行 {sum(r.valid_flow_rows for r in results)}）",
        )
    )
    return ds, results


def attach_l1_srs_to_dataset(
    inputs: list[str],
    *,
    settings: AppSettings,
    db: MetadataDB,
    dataset_id: str,
    scs_khz: int = 30,
    workers: int | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_token: CancellationToken | None = None,
) -> list[dict[str, Any]]:
    """UX-07：将 L1 SRS CSV 文件并发无损挂载并入库至既有数据集（如原纯 L2 537 数据集），合并 source_types 与 SQLite 文件元数据。"""
    settings.ensure_dirs()
    cb_lock = threading.Lock()

    def _check_cancel() -> None:
        if cancel_token is not None:
            cancel_token.check()

    def _emit_job(payload: dict[str, Any]) -> None:
        if progress_callback is None:
            return
        with cb_lock:
            try:
                progress_callback(payload)
            except Exception:
                pass

    _check_cancel()
    _emit_job({"stage": "RESOLVING", "percent": 2, "message": f"[L1 SRS] 正在解析输入路径（{len(inputs)} 项）..."})
    files = resolve_input_files(inputs, source_type="l1_srs", recursive=True)
    if not files:
        raise FileNotFoundError(f"未找到 L1 SRS CSV 文件: {inputs}")

    created_new_ds = False
    ds = db.get_dataset(dataset_id)
    if ds is None:
        ds = DatasetAsset(
            dataset_id=dataset_id,
            display_name=dataset_id,
            input_paths=[str(p) for p in inputs],
            source_types=["l1_srs"],
            scs_khz=scs_khz,  # type: ignore[arg-type]
            status="INGESTING",
        )
        db.upsert_dataset(ds)
        created_new_ds = True

    trace_id = uuid.uuid4().hex[:12]
    bind_log_context(trace_id=trace_id, dataset_ids=[dataset_id], node_name="etl_srs_attach")
    existing_files = db.get_source_files(dataset_id)
    file_seq_base = len(existing_files)

    total_files = len(files)
    file_states: dict[int, dict[str, Any]] = {
        idx: {
            "file_seq": idx,
            "file_name": f.name,
            "source_type": "l1_srs",
            "status": "PENDING",
            "stage": "QUEUED",
            "progress": 0.0,
            "total_rows": 0,
            "valid_flow_rows": 0,
            "elapsed_s": 0.0,
            "error": "",
        }
        for idx, f in enumerate(files, start=1)
    }

    def _snapshot(
        stage: str,
        message: str,
        current_idx: int = 0,
        current_name: str = "",
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        avg_fp = sum(fs["progress"] for fs in file_states.values()) / max(1, total_files)
        completed_cnt = sum(1 for fs in file_states.values() if fs["status"] in ("DONE", "FAILED", "CANCELLED"))
        total_rows = sum(int(fs.get("total_rows") or 0) for fs in file_states.values())
        valid_rows = sum(int(fs.get("valid_flow_rows") or 0) for fs in file_states.values())
        pct = min(94, max(5, int(round(5 + avg_fp * 89))))
        if stage == "COMMITTING":
            pct = 96
        elif stage == "COMPLETED":
            pct = 100
        snap = {
            "dataset_id": dataset_id,
            "display_name": ds.display_name,
            "stage": stage,
            "percent": pct,
            "total_files": total_files,
            "completed_files": completed_cnt,
            "current_file_index": current_idx,
            "current_file_name": current_name,
            "rows_scanned": total_rows,
            "valid_flow_rows": valid_rows,
            "message": message,
            "files": [dict(file_states[i]) for i in range(1, total_files + 1)],
        }
        if extra:
            snap.update(extra)
        return snap

    _emit_job(_snapshot("PREPARING", f"[L1 SRS] 已解析 {total_files} 份 L1 SRS CSV，启动无损流控挂载入库"))

    def _on_file_progress(ev: dict[str, Any]) -> None:
        idx = int(ev.get("file_seq") or 1)
        st = str(ev.get("stage") or "PASS1")
        with cb_lock:
            fs = file_states.get(idx)
            if fs is not None:
                fs["stage"] = st
                fs["progress"] = float(ev.get("file_progress") or 0.0)
                if "total_rows" in ev:
                    fs["total_rows"] = int(ev["total_rows"])
                if "valid_flow_rows" in ev:
                    fs["valid_flow_rows"] = int(ev["valid_flow_rows"])
                if "elapsed_s" in ev:
                    fs["elapsed_s"] = float(ev["elapsed_s"])
                if st == "FILE_DONE":
                    fs["status"] = "DONE"
                elif st == "FILE_CANCELLED":
                    fs["status"] = "CANCELLED"
                    fs["error"] = str(ev.get("error") or "已取消")
                elif st == "FILE_FAILED":
                    fs["status"] = "FAILED"
                    fs["error"] = str(ev.get("error") or "")
                else:
                    fs["status"] = "RUNNING"
            snap = _snapshot(st, str(ev.get("message") or ""), current_idx=idx, current_name=str(ev.get("file_name") or ""))
        if progress_callback is not None:
            try:
                progress_callback(snap)
            except Exception:
                pass

    catalog_path = settings.knowledge_dir / "field_catalog" / "l1_srs" / "v1.yaml"
    cat_dtypes = load_catalog_dtypes(catalog_path)
    out_dir = settings.parquet_dir / dataset_id / "l1_srs"
    w_cnt = max(1, min(workers if workers is not None else settings.etl_workers, total_files, 4))
    per_worker_threads = max(1, settings.duckdb_threads // w_cnt)
    results_by_idx: dict[int, EtlFileResult] = {}

    def _run_one(idx: int, fpath: Path, threads_for_file: int) -> tuple[int, EtlFileResult]:
        _check_cancel()
        t_dir = settings.tmp_dir / f"l1_{dataset_id}_{idx}"
        try:
            res = ingest_single_srs_file(
                fpath,
                out_dir,
                t_dir,
                dataset_id=dataset_id,
                display_name=ds.display_name,
                file_seq=file_seq_base + idx,
                scs_khz=scs_khz,
                catalog_dtypes=cat_dtypes,
                duckdb_threads=threads_for_file,
                duckdb_memory_limit=settings.duckdb_memory_limit,
                progress_callback=lambda ev: _on_file_progress({**ev, "file_seq": idx}),
                cancel_token=cancel_token,
            )
            return idx, res
        finally:
            shutil.rmtree(t_dir, ignore_errors=True)

    try:
        if w_cnt <= 1 or total_files == 1:
            for idx, f in enumerate(files, start=1):
                _check_cancel()
                _, res = _run_one(idx, f, settings.duckdb_threads)
                results_by_idx[idx] = res
        else:
            with concurrent.futures.ThreadPoolExecutor(max_workers=w_cnt) as pool:
                futs = [pool.submit(_run_one, idx, f, per_worker_threads) for idx, f in enumerate(files, start=1)]
                try:
                    for fut in concurrent.futures.as_completed(futs):
                        idx, res = fut.result()
                        results_by_idx[idx] = res
                except OperationCancelledError:
                    for fut in futs:
                        fut.cancel()
                    raise

        _check_cancel()
    except OperationCancelledError:
        for res in results_by_idx.values():
            if res.main_parquet:
                Path(res.main_parquet).unlink(missing_ok=True)
            if res.arrays_parquet:
                Path(res.arrays_parquet).unlink(missing_ok=True)
        if created_new_ds:
            db.delete_dataset(dataset_id)
            shutil.rmtree(settings.parquet_dir / dataset_id, ignore_errors=True)
        raise

    results = [results_by_idx[i] for i in range(1, total_files + 1)]
    _emit_job(_snapshot("COMMITTING", f"[L1 SRS] 正在写入 SQLite 元数据（共 {len(results)} 份文件）..."))
    logger = StructuredLogger(settings.logs_dir)
    ok_cnt = 0
    first_err = ""
    for r in results:
        file_status = "FAILED" if r.error else "READY"
        if not r.error:
            ok_cnt += 1
        elif not first_err:
            first_err = r.error
        db.record_source_file(
            dataset_id=dataset_id,
            file_id=r.file_id,
            source_type="l1_srs",
            original_uri=r.file_path,
            fingerprint=r.fingerprint,
            encoding=r.encoding,
            file_size_mb=r.file_size_mb,
            total_rows=r.total_rows,
            valid_flow_rows=r.valid_flow_rows,
            short_rows=r.short_rows,
            rejected_rows=r.rejected_rows,
            cell_count=r.cell_count,
            domain_count=r.domain_count,
            segment_count=r.segment_count,
            main_parquet=r.main_parquet,
            arrays_parquet=r.arrays_parquet,
            status=file_status,
            error_message=r.error or "",
        )
        payload = asdict(r)
        db.record_etl_audit(trace_id, dataset_id, r.file_id, payload)
        logger.emit("etl", "etl_file_finished", payload, level="ERROR" if r.error else "INFO")

    if ok_cnt == 0:
        raise RuntimeError(f"L1 SRS 挂载失败：{first_err or '所有文件均未成功入库'}")

    stypes = sorted(set(ds.source_types) | {"l1_srs"})
    merged_paths = list(dict.fromkeys([*(ds.input_paths or []), *(str(p) for p in inputs)]))
    final_status = "READY" if ok_cnt == len(results) else "PARTIAL_READY"
    ds = ds.model_copy(
        update={
            "source_types": stypes,
            "input_paths": merged_paths,
            "status": final_status,
        }
    )
    db.upsert_dataset(ds)

    all_ds_files = db.get_source_files(dataset_id)
    agg_file_count = len(all_ds_files)
    agg_total_rows = sum(int(f.get("total_rows") or 0) for f in all_ds_files)
    agg_valid_flow_rows = sum(int(f.get("valid_flow_rows") or 0) for f in all_ds_files)
    attached_valid_rows = sum(int(r.valid_flow_rows) for r in results)

    _emit_job(
        _snapshot(
            "COMPLETED",
            f"[L1 SRS] 挂载完成：{ds.display_name}（本次 {ok_cnt}/{len(results)} 份，有效流控行 {attached_valid_rows}）",
            extra={
                "file_count": agg_file_count,
                "total_rows": agg_total_rows,
                "dataset_valid_flow_rows": agg_valid_flow_rows,
            },
        )
    )
    return [asdict(r) for r in results]

