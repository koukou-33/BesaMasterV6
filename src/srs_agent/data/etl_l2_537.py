"""Stage 5 多源零重构扩展：L2 537 调度跟踪极速流式 ETL（零窗口物化、显式列定义、多线程并行写 Parquet + 实时进度上报）。

V-31 核心重构要点：
1. 彻底消除原 `ROW_NUMBER() OVER ()` 全表窗口物化与 `auto_detect=true` 嗅探阻塞，改用 DuckDB 原生流式 `CREATE TEMP SEQUENCE`
   + 显式 `columns={...}` + `auto_detect=false` + `SET preserve_insertion_order=false`，实现多线程平内存单趟直写 ZSTD Parquet；
2. 正确消费 `normalize_headers_dynamic()` 消歧后的表头，兼容重名列、TLV 前缀、空尾列与 GBK 编码；
3. 对 537 核心数值列执行流式 `TRY_CAST`（`BIGINT`/`DOUBLE`），保留 `schErrCode(0x0)`、`schType(DRB)` 等字符串字段原值；
4. 支持 `progress_callback` 实时进度回调与多文件 `ThreadPoolExecutor` 并发入库，杜绝大文件读取卡死与无反馈。
"""

from __future__ import annotations

import concurrent.futures
import csv
import math
import os
import shutil
import threading
import time
from pathlib import Path
from typing import Any, Callable

import duckdb

from ..cancel import CancellationToken, OperationCancelledError
from ..config import AppSettings
from ..schemas import DatasetAsset
from .header_norm import (
    detect_encoding_and_header,
    normalize_headers_dynamic,
    sql_ident,
    transcode_to_utf8_if_needed,
)
from .input_resolver import compute_file_fingerprint, compute_file_id, is_unc_path, resolve_input_files
from .metadata_db import MetadataDB

# L2 537 已知数值列类型映射（流式 TRY_CAST，其余列保留 VARCHAR 由 ZSTD 高压缩存储，无需 Pass1 全表正则扫描）
# 注：ambr/ueambr/dlambr（实网常见 "1000M"/"500M"）与 tb0acknack/tb1acknack（常见 "ACK"/"NACK"）显式保留为 VARCHAR。
_L2_537_BIGINT_COLS: frozenset[str] = frozenset(
    {
        "tti",
        "uwtticnt1",
        "frmnum",
        "slotno",
        "subfrmnum",
        "slotid",
        "logiccellid",
        "l2phycellinst",
        "crnti",
        "tb0tbbytelength",
        "tb1tbbytelength",
        "allocrbnum",
        "rbnum",
        "surank",
        "schrank",
        "schedrank",
        "cw0sumcs",
        "cw1sumcs",
        "tb0schmcs",
        "tb1schmcs",
        "dlmcs",
        "ulmcs",
        "harqnackflag",
        "tacmd",
    }
)

_L2_537_DOUBLE_COLS: frozenset[str] = frozenset(
    {"bler", "tb0bler", "tb1bler", "dlbler", "ulbler", "ibler"}
)

_SYSTEM_COORD_COLS_LOWER: frozenset[str] = frozenset(
    {
        "record_id",
        "dataset_id",
        "file_id",
        "file_row_id",
        "domain_id",
        "radio_slot",
        "cell_key",
        "segment_id",
        "scs_khz",
    }
)


def _detect_csv_quote_char(csv_path: Path) -> str:
    """抽样首 32KB 判断 CSV 是否使用标准双引号包裹字段（无未闭合引号时启用 quote='\"'，否则回退 quote='' 防错列）。"""
    try:
        with csv_path.open("rb") as f:
            sample = f.read(32768)
        lines = [ln for ln in sample.splitlines()[1:25] if ln.strip()]
        has_quoted_field = False
        for ln in lines:
            q_cnt = ln.count(b'"')
            if q_cnt % 2 != 0:
                return ""
            if q_cnt >= 2 and (b',"' in ln or b'",' in ln or ln.startswith(b'"')):
                has_quoted_field = True
        return '"' if has_quoted_field else ""
    except OSError:
        return ""


def _detect_non_numeric_overrides(
    csv_path: Path,
    norm_headers: list[str],
    quote_char: str,
    *,
    sample_rows: int = 200,
    fail_ratio_threshold: float = 0.05,
) -> set[str]:
    """对前 200 行样本执行极速数值预检：若任一预置 BIGINT/DOUBLE 列的非空值中 >5% 无法数值解析，自动降级为 VARCHAR 防静默置 NULL。"""
    candidates: list[tuple[int, str, bool]] = []
    for idx, col in enumerate(norm_headers):
        c_low = col.lower()
        if c_low in _L2_537_BIGINT_COLS:
            candidates.append((idx, c_low, True))
        elif c_low in _L2_537_DOUBLE_COLS:
            candidates.append((idx, c_low, False))
    if not candidates:
        return set()

    non_empty_counts: dict[str, int] = {c_low: 0 for _, c_low, _ in candidates}
    fail_counts: dict[str, int] = {c_low: 0 for _, c_low, _ in candidates}

    try:
        with csv_path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            if quote_char:
                reader = csv.reader(fh, delimiter=",", quotechar=quote_char)
            else:
                reader = csv.reader(fh, delimiter=",", quoting=csv.QUOTE_NONE)
            next(reader, None)  # skip header
            rows_checked = 0
            for row in reader:
                if not row or not any(cell.strip() for cell in row):
                    continue
                rows_checked += 1
                row_len = len(row)
                for idx, c_low, is_bigint in candidates:
                    if idx >= row_len:
                        continue
                    raw = row[idx].strip()
                    if not raw:
                        continue
                    non_empty_counts[c_low] += 1
                    ok = False
                    if is_bigint:
                        try:
                            int(raw)
                            ok = True
                        except ValueError:
                            try:
                                fv = float(raw)
                                ok = math.isfinite(fv) and fv.is_integer()
                            except ValueError:
                                ok = False
                    else:
                        try:
                            fv = float(raw)
                            ok = math.isfinite(fv)
                        except ValueError:
                            ok = False
                    if not ok:
                        fail_counts[c_low] += 1
                if rows_checked >= sample_rows:
                    break
    except OSError:
        return set()

    downgraded: set[str] = set()
    for _, c_low, _ in candidates:
        nn = non_empty_counts[c_low]
        if nn > 0 and (fail_counts[c_low] / nn) > fail_ratio_threshold:
            downgraded.add(c_low)
    return downgraded


def ingest_l2_537_file(
    csv_path: Path,
    out_dir: Path,
    *,
    dataset_id: str,
    file_seq: int = 1,
    scs_khz: int = 30,
    temp_dir: Path | None = None,
    duckdb_threads: int = 2,
    duckdb_memory_limit: str = "4GB",
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_token: CancellationToken | None = None,
) -> dict[str, Any]:
    """将 L2 537 调度跟踪 CSV 单趟流式转为携带统一 8 大系统坐标列的 ZSTD Parquet（零窗口物化、支持即时取消）。"""
    t0 = time.perf_counter()
    orig_path_str = str(csv_path)
    orig_name = csv_path.name
    unc_flag = is_unc_path(orig_path_str)
    file_id = compute_file_id(orig_path_str)
    out_dir.mkdir(parents=True, exist_ok=True)
    work_tmp = temp_dir or (out_dir / f".tmp_{file_id}")
    work_tmp.mkdir(parents=True, exist_ok=True)
    out_parquet = out_dir / f"{file_id}_{csv_path.stem}_l2_537.parquet"

    staged_local: Path | None = None
    transcoded_tmp: Path | None = None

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
            _emit("STAGING", 0.05, f"[L2 537] 正在暂存远程文件 {orig_name} ...")
            stage_dir = work_tmp / "unc_stage"
            stage_dir.mkdir(parents=True, exist_ok=True)
            staged_local = stage_dir / f"{os.getpid()}_{file_id}_{orig_name}"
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
        _emit(
            "HEADER_DETECT",
            0.10,
            f"[L2 537] 探测编码与表头：{orig_name}（{file_size_mb:.2f} MB）",
            file_size_mb=round(file_size_mb, 3),
        )
        fingerprint = compute_file_fingerprint(csv_path, is_unc=unc_flag)
        _check_cancel()

        enc, raw_headers = detect_encoding_and_header(csv_path)
        norm_headers, tlv_count = normalize_headers_dynamic(raw_headers)
        total_cols = len(norm_headers)

        if enc not in ("utf-8", "utf-8-sig"):
            _emit("TRANSCODE", 0.22, f"[L2 537] 流式转码 {enc} -> UTF-8：{orig_name}")
        src_path, transcoded_tmp = transcode_to_utf8_if_needed(
            csv_path, enc, work_tmp / "utf8_stage", cancel_token=cancel_token
        )
        _check_cancel()

        col_ci = {c.lower(): c for c in norm_headers}
        eff_scs_khz = int(scs_khz) if scs_khz and int(scs_khz) >= 15 else 30
        slots_per_subframe = max(1, eff_scs_khz // 15)
        slots_per_frame = 10 * slots_per_subframe
        cycle_slots = 1024 * slots_per_frame
        half_cycle_slots = cycle_slots // 2
        slot_sec = 1.0 / (1000.0 * slots_per_subframe)
        cycle_sec = float(cycle_slots) * slot_sec

        frm_c = col_ci.get("frmnum") or col_ci.get("frm")
        slot_no_c = col_ci.get("slotno")
        subfrm_c = col_ci.get("subfrmnum") or col_ci.get("subfrm")
        slot_id_c = col_ci.get("slotid") or col_ci.get("slot")
        tti_c = col_ci.get("tti") or col_ci.get("uwtticnt1")
        date_c = col_ci.get("uwdate") or col_ci.get("date")
        time_c = col_ci.get("uwtime") or col_ci.get("time") or col_ci.get("timestamp")
        inst_c = col_ci.get("l2phycellinst")
        cell_c = col_ci.get("logiccellid")
        crnti_c = col_ci.get("crnti")

        if frm_c and slot_no_c:
            raw_slot_calc = (
                f"TRY_CAST({sql_ident(frm_c)} AS BIGINT) * {slots_per_frame} "
                f"+ TRY_CAST({sql_ident(slot_no_c)} AS BIGINT)"
            )
            unwrap_cond = "TRUE"
        elif frm_c and subfrm_c and slot_id_c:
            raw_slot_calc = (
                f"TRY_CAST({sql_ident(frm_c)} AS BIGINT) * {slots_per_frame} "
                f"+ TRY_CAST({sql_ident(subfrm_c)} AS BIGINT) * {slots_per_subframe} "
                f"+ TRY_CAST({sql_ident(slot_id_c)} AS BIGINT)"
            )
            unwrap_cond = "TRUE"
        elif frm_c and not tti_c:
            raw_slot_calc = f"TRY_CAST({sql_ident(frm_c)} AS BIGINT) * {slots_per_frame}"
            unwrap_cond = "TRUE"
        elif tti_c:
            raw_slot_calc = f"TRY_CAST({sql_ident(tti_c)} AS BIGINT)"
            unwrap_cond = f"(__max_raw_slot IS NOT NULL AND __max_raw_slot < {cycle_slots} AND __raw_slot >= 0)"
        else:
            raw_slot_calc = "_rid"
            unwrap_cond = "FALSE"

        if time_c:
            tq_raw = f"TRIM(CAST({sql_ident(time_c)} AS VARCHAR))"
            t_part = f"(CASE WHEN CONTAINS({tq_raw}, ' ') THEN SPLIT_PART({tq_raw}, ' ', 2) ELSE {tq_raw} END)"
            t_hms = f"SPLIT_PART({t_part}, '.', 1)"
            tod_sec_expr = (
                f"CASE WHEN NULLIF({t_part}, '') IS NOT NULL "
                f"AND TRY_CAST(SPLIT_PART({t_hms}, ':', 1) AS DOUBLE) IS NOT NULL "
                f"THEN TRY_CAST(SPLIT_PART({t_hms}, ':', 1) AS DOUBLE) * 3600.0 "
                f"+ COALESCE(TRY_CAST(SPLIT_PART({t_hms}, ':', 2) AS DOUBLE), 0.0) * 60.0 "
                f"+ COALESCE(TRY_CAST(SPLIT_PART({t_hms}, ':', 3) AS DOUBLE), 0.0) "
                f"+ CASE WHEN CONTAINS({t_part}, '.') AND LENGTH(SPLIT_PART({t_part}, '.', 2)) > 0 "
                f"THEN COALESCE(TRY_CAST('0.' || SPLIT_PART({t_part}, '.', 2) AS DOUBLE), 0.0) ELSE 0.0 END "
                f"ELSE NULL END"
            )
            if date_c:
                dq_raw = f"REPLACE(TRIM(CAST({sql_ident(date_c)} AS VARCHAR)), '/', '-')"
                date_sec_expr = (
                    f"COALESCE("
                    f"CAST(EPOCH(TRY_CAST({dq_raw} AS DATE)) AS DOUBLE), "
                    f"CAST(EPOCH(TRY_STRPTIME({dq_raw}, '%Y-%m-%d')) AS DOUBLE), "
                    f"0.0)"
                )
                wall_sec_expr = f"CASE WHEN ({tod_sec_expr}) IS NOT NULL THEN ({date_sec_expr}) + ({tod_sec_expr}) ELSE NULL END"
            else:
                wall_sec_expr = tod_sec_expr
        else:
            wall_sec_expr = "CAST(NULL AS DOUBLE)"

        inst_expr = f"COALESCE(TRIM(CAST({sql_ident(inst_c)} AS VARCHAR)), '0')" if inst_c else "'0'"
        cell_key_expr = f"COALESCE(TRIM(CAST({sql_ident(cell_c)} AS VARCHAR)), '0') || '_' || {inst_expr}" if cell_c else "'0_0'"
        crnti_expr = f"COALESCE(TRIM(CAST({sql_ident(crnti_c)} AS VARCHAR)), '0')" if crnti_c else "'0'"

        # 显式构建全部规范化列声明（VARCHAR），禁用 auto_detect 杜绝 200+ 列嗅探卡顿
        columns_spec = (
            "{"
            + ", ".join(f"'{c.replace(chr(39), chr(39) * 2)}': 'VARCHAR'" for c in norm_headers)
            + "}"
        )

        quote_char = _detect_csv_quote_char(src_path)
        downgraded_varchar_cols = _detect_non_numeric_overrides(src_path, norm_headers, quote_char)

        # 跳过尾随空白 unnamed_col_* 与与系统坐标列重名的原列，对其余列按已知数值类型流式 TRY_CAST（预检失败率>5%自动降级 VARCHAR）
        proj_exprs: list[str] = []
        kept_cols = 0
        for col in norm_headers:
            c_low = col.lower()
            if c_low.startswith("unnamed_col_") or c_low in _SYSTEM_COORD_COLS_LOWER:
                continue
            q = sql_ident(col)
            if c_low in _L2_537_BIGINT_COLS and c_low not in downgraded_varchar_cols:
                proj_exprs.append(f"TRY_CAST(TRIM({q}) AS BIGINT) AS {q}")
            elif c_low in _L2_537_DOUBLE_COLS and c_low not in downgraded_varchar_cols:
                proj_exprs.append(f"TRY_CAST(TRIM({q}) AS DOUBLE) AS {q}")
            else:
                proj_exprs.append(f"NULLIF(TRIM({q}), '') AS {q}")
            kept_cols += 1

        proj_sql = (",\n                        " + ",\n                        ".join(proj_exprs)) if proj_exprs else ""

        csv_sql = str(src_path).replace("\\", "/").replace("'", "''")
        pq_sql = str(out_parquet).replace("\\", "/").replace("'", "''")
        ds_lit = dataset_id.replace("'", "''")
        fid_lit = file_id.replace("'", "''")
        short_tmp = str(work_tmp).replace("\\", "/").replace("'", "''")

        _emit(
            "L2_537_STREAM_ETL",
            0.40,
            f"[L2 537] 单趟解析入库（{total_cols} 列 -> 保留 {kept_cols} 列，SFN-1024 连续展开）：{orig_name}",
        )

        def _execute_stream_copy(q_char: str) -> int:
            q_sql = "''" if q_char == "" else "'\"'"
            _check_cancel()
            with duckdb.connect(":memory:") as con:
                bind_cm = cancel_token.bind_duckdb(con) if cancel_token is not None else None
                if bind_cm is not None:
                    bind_cm.__enter__()
                try:
                    con.execute(f"SET threads={max(1, int(duckdb_threads))};")
                    con.execute(f"SET memory_limit='{duckdb_memory_limit}';")
                    # V-72: 保留 CSV 文件行序以支持跨 SFN-1024 周期的连续 radio_slot 解绕
                    con.execute("SET preserve_insertion_order=true;")
                    con.execute(f"SET temp_directory='{short_tmp}';")
                    con.execute("CREATE TEMP SEQUENCE __l2_rid START 1;")
                    con.execute(
                        f"""
                        COPY (
                            WITH base AS (
                                SELECT nextval('__l2_rid') AS _rid, *
                                FROM read_csv(
                                    '{csv_sql}',
                                    header=true,
                                    delim=',',
                                    quote={q_sql},
                                    columns={columns_spec},
                                    auto_detect=false,
                                    nullstr='',
                                    null_padding=true,
                                    strict_mode=false,
                                    ignore_errors=true,
                                    parallel=true
                                )
                            ),
                            prep AS (
                                SELECT
                                    *,
                                    ({cell_key_expr}) AS __cell_key,
                                    ({raw_slot_calc}) AS __raw_slot,
                                    ({wall_sec_expr}) AS __wall_sec
                                FROM base
                            ),
                            lagged AS (
                                SELECT
                                    *,
                                    LAG(__raw_slot IGNORE NULLS) OVER (PARTITION BY __cell_key ORDER BY _rid) AS __prev_raw_slot,
                                    LAG(__wall_sec IGNORE NULLS) OVER (PARTITION BY __cell_key ORDER BY _rid) AS __prev_wall_sec,
                                    MAX(__raw_slot) OVER (PARTITION BY __cell_key) AS __max_raw_slot
                                FROM prep
                            ),
                            cycled AS (
                                SELECT
                                    *,
                                    CASE
                                        WHEN __raw_slot IS NULL OR __prev_raw_slot IS NULL THEN 0
                                        WHEN {unwrap_cond} THEN
                                            CASE
                                                WHEN __wall_sec IS NOT NULL AND __prev_wall_sec IS NOT NULL
                                                     AND (CASE WHEN (__wall_sec - __prev_wall_sec) < -43200.0 THEN (__wall_sec - __prev_wall_sec) + 86400.0 ELSE (__wall_sec - __prev_wall_sec) END) >= 5.0
                                                     AND (CASE WHEN (__wall_sec - __prev_wall_sec) < -43200.0 THEN (__wall_sec - __prev_wall_sec) + 86400.0 ELSE (__wall_sec - __prev_wall_sec) END) <= 3600.0
                                                     AND ABS(
                                                         (((CASE WHEN (__wall_sec - __prev_wall_sec) < -43200.0 THEN (__wall_sec - __prev_wall_sec) + 86400.0 ELSE (__wall_sec - __prev_wall_sec) END) - (__raw_slot - __prev_raw_slot) * {slot_sec}) / {cycle_sec})
                                                         - ROUND(((CASE WHEN (__wall_sec - __prev_wall_sec) < -43200.0 THEN (__wall_sec - __prev_wall_sec) + 86400.0 ELSE (__wall_sec - __prev_wall_sec) END) - (__raw_slot - __prev_raw_slot) * {slot_sec}) / {cycle_sec})
                                                     ) <= 0.25
                                                     AND ROUND(((CASE WHEN (__wall_sec - __prev_wall_sec) < -43200.0 THEN (__wall_sec - __prev_wall_sec) + 86400.0 ELSE (__wall_sec - __prev_wall_sec) END) - (__raw_slot - __prev_raw_slot) * {slot_sec}) / {cycle_sec}) >= 0
                                                THEN CAST(ROUND(((CASE WHEN (__wall_sec - __prev_wall_sec) < -43200.0 THEN (__wall_sec - __prev_wall_sec) + 86400.0 ELSE (__wall_sec - __prev_wall_sec) END) - (__raw_slot - __prev_raw_slot) * {slot_sec}) / {cycle_sec}) AS BIGINT)
                                                WHEN (__raw_slot - __prev_raw_slot) < -{half_cycle_slots} THEN 1
                                                WHEN (__raw_slot - __prev_raw_slot) >= ({cycle_slots} - 500) THEN -1
                                                ELSE 0
                                            END
                                        ELSE 0
                                    END AS __cyc_step
                                FROM lagged
                            ),
                            unwrapped AS (
                                SELECT
                                    *,
                                    CAST(
                                        GREATEST(
                                            0,
                                            SUM(__cyc_step) OVER (
                                                PARTITION BY __cell_key ORDER BY _rid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                                            )
                                        ) AS BIGINT
                                    ) AS __cyc_id
                                FROM cycled
                            )
                            SELECT
                                (CAST({int(file_seq)} AS BIGINT) * 100000000 + _rid) AS record_id,
                                '{ds_lit}' AS dataset_id,
                                '{fid_lit}' AS file_id,
                                _rid AS file_row_id,
                                '{fid_lit}_' || __cell_key || '_d0' AS domain_id,
                                CASE WHEN __raw_slot IS NULL THEN NULL ELSE CAST(__cyc_id * {cycle_slots} + __raw_slot AS BIGINT) END AS radio_slot,
                                __cell_key AS cell_key,
                                '{ds_lit}_' || __cell_key || '_u' || {crnti_expr} || '_s1' AS segment_id,
                                {int(eff_scs_khz)} AS scs_khz{proj_sql}
                            FROM unwrapped
                        ) TO '{pq_sql}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000);
                        """
                    )
                    _check_cancel()
                    return int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{pq_sql}')").fetchone()[0])
                except Exception as exc:
                    if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
                        raise OperationCancelledError(cancel_token.reason) from exc
                    raise
                finally:
                    if bind_cm is not None:
                        bind_cm.__exit__(None, None, None)

        try:
            total_rows = _execute_stream_copy(quote_char)
        except OperationCancelledError:
            raise
        except Exception:
            if quote_char != "":
                total_rows = _execute_stream_copy("")
            else:
                raise

        elapsed_s = round(time.perf_counter() - t0, 3)
        _emit(
            "FILE_DONE",
            1.0,
            f"[L2 537] 入库完成：{orig_name}（{total_rows} 行，{elapsed_s:.2f}s）",
            total_rows=total_rows,
            valid_flow_rows=total_rows,
            elapsed_s=elapsed_s,
        )
        return {
            "file_id": file_id,
            "file_path": orig_path_str,
            "source_type": "l2_537",
            "encoding": enc,
            "fingerprint": fingerprint,
            "file_size_mb": round(file_size_mb, 3),
            "total_columns": total_cols,
            "tlv_count": tlv_count,
            "active_main_cols": kept_cols,
            "total_rows": total_rows,
            "valid_flow_rows": total_rows,
            "t_total_s": elapsed_s,
            "main_parquet": str(out_parquet),
            "error": None,
        }
    except OperationCancelledError as exc:
        out_parquet.unlink(missing_ok=True)
        elapsed_s = round(time.perf_counter() - t0, 3)
        _emit(
            "FILE_CANCELLED",
            1.0,
            f"[L2 537] 已取消：{orig_name}",
            error=str(exc),
            elapsed_s=elapsed_s,
        )
        raise
    except Exception as exc:
        out_parquet.unlink(missing_ok=True)
        elapsed_s = round(time.perf_counter() - t0, 3)
        _emit(
            "FILE_FAILED",
            1.0,
            f"[L2 537] 入库失败：{orig_name}（{exc}）",
            error=str(exc),
            elapsed_s=elapsed_s,
        )
        raise
    finally:
        if transcoded_tmp is not None and transcoded_tmp.exists():
            transcoded_tmp.unlink(missing_ok=True)
        if staged_local is not None and staged_local.exists():
            staged_local.unlink(missing_ok=True)
        if temp_dir is None:
            shutil.rmtree(work_tmp, ignore_errors=True)


def attach_l2_537_to_dataset(
    inputs: list[str],
    *,
    settings: AppSettings,
    db: MetadataDB,
    dataset_id: str,
    scs_khz: int | None = None,
    workers: int | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_token: CancellationToken | None = None,
) -> list[dict[str, Any]]:
    """将 L2 537 CSV 文件并发流式挂载并入库至既有数据集，支持实时进度回调与即时取消，零重构启用 L1×L2 联合分析。"""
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
    _emit_job({"stage": "RESOLVING", "percent": 2, "message": f"[L2 537] 正在解析输入路径（{len(inputs)} 项）..."})
    files = resolve_input_files(inputs, source_type="l2_537", recursive=True)
    if not files:
        raise FileNotFoundError(f"未找到 L2 537 CSV 文件: {inputs}")

    created_new_ds = False
    ds = db.get_dataset(dataset_id)
    eff_scs_khz = int(scs_khz) if scs_khz is not None else (int(getattr(ds, "scs_khz", 30) or 30) if ds is not None else 30)
    if ds is None:
        ds = DatasetAsset(
            dataset_id=dataset_id,
            display_name=dataset_id,
            source_types=["l2_537"],
            scs_khz=eff_scs_khz,  # type: ignore[arg-type]
        )
        db.upsert_dataset(ds)
        created_new_ds = True

    total_files = len(files)
    file_states: dict[int, dict[str, Any]] = {
        idx: {
            "file_seq": idx,
            "file_name": f.name,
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
        completed_cnt = sum(1 for fs in file_states.values() if fs["status"] in ("DONE", "FAILED", "CANCELLED"))
        total_rows = sum(int(fs.get("total_rows") or 0) for fs in file_states.values())
        pct = min(94, max(5, int(round(5 + avg_fp * 89))))
        if stage == "COMMITTING":
            pct = 96
        elif stage == "COMPLETED":
            pct = 100
        return {
            "dataset_id": dataset_id,
            "display_name": ds.display_name,
            "stage": stage,
            "percent": pct,
            "total_files": total_files,
            "completed_files": completed_cnt,
            "current_file_index": current_idx,
            "current_file_name": current_name,
            "rows_scanned": total_rows,
            "valid_flow_rows": total_rows,
            "message": message,
            "files": [dict(file_states[i]) for i in range(1, total_files + 1)],
        }

    _emit_job(_snapshot("PREPARING", f"[L2 537] 已解析 {total_files} 份 537 CSV，启动极速流式入库"))

    def _on_file_progress(ev: dict[str, Any]) -> None:
        idx = int(ev.get("file_seq") or 1)
        st = str(ev.get("stage") or "L2_537_STREAM_ETL")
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

    out_dir = settings.parquet_dir / dataset_id / "l2_537"
    w_cnt = max(1, min(workers if workers is not None else settings.etl_workers, total_files, 4))
    per_worker_threads = max(1, settings.duckdb_threads // w_cnt)
    results_by_idx: dict[int, dict[str, Any]] = {}

    def _run_one(idx: int, fpath: Path) -> tuple[int, dict[str, Any]]:
        _check_cancel()
        t_dir = settings.tmp_dir / f"l2_{dataset_id}_{idx}"
        try:
            res = ingest_l2_537_file(
                fpath,
                out_dir,
                dataset_id=dataset_id,
                file_seq=1000 + idx,
                scs_khz=eff_scs_khz,
                temp_dir=t_dir,
                duckdb_threads=per_worker_threads,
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
                _, res = _run_one(idx, f)
                results_by_idx[idx] = res
        else:
            with concurrent.futures.ThreadPoolExecutor(max_workers=w_cnt) as pool:
                futs = [pool.submit(_run_one, idx, f) for idx, f in enumerate(files, start=1)]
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
            mp = res.get("main_parquet") or ""
            if mp:
                Path(mp).unlink(missing_ok=True)
        if created_new_ds:
            db.delete_dataset(dataset_id)
            shutil.rmtree(settings.parquet_dir / dataset_id, ignore_errors=True)
        raise

    out = [results_by_idx[i] for i in range(1, total_files + 1)]
    _emit_job(_snapshot("COMMITTING", f"[L2 537] 正在写入 SQLite 元数据（共 {len(out)} 份文件）..."))
    for res in out:
        db.record_source_file(
            dataset_id=dataset_id,
            file_id=res["file_id"],
            source_type="l2_537",
            original_uri=res["file_path"],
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
    stypes = sorted(set(ds.source_types) | {"l2_537"})
    ds = ds.model_copy(update={"source_types": stypes})
    db.upsert_dataset(ds)

    _emit_job(
        _snapshot(
            "COMPLETED",
            f"[L2 537] 挂载完成：{ds.display_name}（{len(out)} 份文件，共 {sum(int(r['total_rows']) for r in out)} 行）",
        )
    )
    return out
