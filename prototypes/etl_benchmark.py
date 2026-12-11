"""5G NR SRS 宽表极速 ETL 原型基准脚本（v6.1 生产加固版）

v6.1 核心升级与 Bug 修复：
1. [行号 1:1 严格对齐 & 损坏行断块] `read_csv` 显式设置 `quote=''`（基带数值 CSV 无带引号内部逗号，杜绝未闭合引号吞行），
   不再使用 `ignore_errors` 静默跳行导致 `ROW_NUMBER()` 偏移；损坏单元格经 `TRY_CAST` 审计识别为 `CORRUPTED_ROW`，
   原位保留在 Parquet（供 `v_audit_rows` 回查）并强制打断相邻流控块，配合 `first_bad_idx - 1` 保守去尾规则；
2. [非 ASCII 正文抽样编码探测] 修复“仅读纯英文 ASCII 首行表头导致 GBK 文件 100% 被误判为 UTF-8”的缺陷，
   抽样正文中含高字节（>=0x80）的数据行联合探测 `utf-8-sig / utf-8 / gbk / latin1`；
3. [Pass 1 单趟融合扫描] 将全列非空计数与未映射列数值类型推断合并为单次向量化 `read_csv` 扫描，少扫 1 趟整盘，
   且 Pass 2A 消除冗余双倍驻留表，进一步压降内存峰值；
4. [分小区实例 + 半周期迟滞 `radio_slot` 状态机 & 8 大系统坐标全落地]
   支持 `--scs-khz`（15/30/60/120，默认 30 kHz），按 `(logicCellId, l2PhyCellInst)` 分区独立展开 SFN 回卷，
   根治单文件多小区交错落盘在 1023↔0 边界误跳 10.24s 的问题；长静默缺口遇秒级 `uwTime` 半周期歧义自动切分新 `domain_id`；
   完整产出 `record_id / dataset_id / file_id / file_row_id / domain_id / radio_slot / cell_key / segment_id`；
5. [ETL 预计算 `BRACKET_EQUAL` 小区参数补齐] 带护栏（同小区实例+同时钟域、仅 `compFlag=0` 服务态、间隔 <=60s、
   ABAB 动态翻转自动禁用）预计算 `srsSpfSwitch / spfPreSinrThd / spfPreSinr3D4DThd` 补齐值及 `*_is_filled` 标记列，
   确保统计工具、图表、只读 SQL 与 `/api/drilldown` 分母 100% 一致；
6. [最大规格表头稀疏长数组支持] 适配基带表头固定按最大值展开（如 `isRsrp[0..255]`）、实际仅前 `rxAntNum` 列（如 64T64R 前 64 列）
   有值而后续列为空的导出形态，自动裁剪全空尾列并提供 `build_clean_array_sql_expr` 视图清洗函数。
"""

from __future__ import annotations

import argparse
import bisect
import collections
import concurrent.futures
import csv
import datetime as dt
import hashlib
import json
import multiprocessing
import os
import re
import shutil
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

try:
    import duckdb
except ImportError:  # 允许无 duckdb 环境运行纯 Python 单测
    duckdb = None  # type: ignore[assignment]

# 核心白名单（按规范化列名匹配，永不参与全空裁剪）
CORE_WHITELIST = {
    "uwTtiCnt1",
    "uwDate",
    "uwTime",
    "logicCellId",
    "symIdx",
    "frmNum",
    "subFrmNum",
    "slotId",
    "crnti",
    "l2PhyCellInst",
    "bwpId",
    "freqUserRbStart",
    "freqUserRbNum",
    "ueLayerNum",
    "selLayerNum",
    "compFlag",
    "resourceId",
    "rxAntNum",
}

CELL_CONTINUITY_FILL_COLS = ("srsSpfSwitch", "spfPreSinrThd", "spfPreSinr3D4DThd")

DEFAULT_SRS_FILE_RE = re.compile(r"^NR_SRS(?:\(\d+\))?.*\.csv$", re.IGNORECASE)
ARRAY_COL_RE = re.compile(r"^(.+)\[(\d+)\]$")


@dataclass
class FileBenchmarkResult:
    dataset_id: str
    display_name: str
    scs_khz: int
    file_id: str
    file_path: str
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
    t_header_s: float
    t_prescan_s: float
    t_pass1_nulls_s: float
    t_pass2_main_s: float
    t_pass2_arrays_s: float
    t_total_s: float
    main_parquet: str
    main_parquet_mb: float
    arrays_parquet: str
    arrays_parquet_mb: float
    error_code: str | None = None
    error: str | None = None


def compute_file_id(orig_path: str) -> str:
    """基于规范化路径生成 8 位稳定短哈希，彻底防止多目录同名 CSV 落盘覆盖。"""
    return hashlib.sha1(orig_path.lower().encode("utf-8")).hexdigest()[:8]


def is_unc_path(raw: str) -> bool:
    """判断是否为服务器 UNC/SMB 共享路径（兼容 //100.2.13.4/... 与 \\\\100.2.13.4\\...）。"""
    s = raw.strip()
    return s.startswith("//") or s.startswith("\\\\")


def normalize_input_path(raw: str) -> Path:
    """规范化本地或 UNC 共享路径，严禁折叠开头的双斜杠。"""
    s = raw.strip().strip('"').strip("'")
    if is_unc_path(s):
        body = s.lstrip("/\\").replace("/", "\\") if os.name == "nt" else s.lstrip("/\\").replace("\\", "/")
        prefix = "\\\\" if os.name == "nt" else "//"
        return Path(prefix + body)
    return Path(s).expanduser().resolve()


def _scan_dir_for_srs_csv(root_dir: Path, recursive: bool) -> list[Path]:
    """使用 os.scandir 扫描目录（在 SMB/UNC 共享盘上更稳定且更快）。"""
    found: list[Path] = []
    stack = [root_dir]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    if entry.is_dir(follow_symlinks=False):
                        if recursive:
                            stack.append(Path(entry.path))
                    elif entry.is_file(follow_symlinks=False):
                        name = entry.name
                        low = name.lower()
                        if low.startswith("sys_info") or low.endswith("_temp.csv") or low.endswith(".bak"):
                            continue
                        if DEFAULT_SRS_FILE_RE.match(name):
                            found.append(Path(entry.path))
        except PermissionError as exc:
            raise PermissionError(
                f"无法访问路径（若为共享服务器路径，请先在资源管理器访问或执行 net use 鉴权）: {cur}"
            ) from exc
    return sorted(found)


def resolve_input_files(inputs: list[str], recursive: bool = True) -> list[Path]:
    """同时支持本地单/多文件、文件夹及 UNC/SMB 共享路径混合输入。"""
    resolved: list[Path] = []
    seen: set[str] = set()
    for raw in inputs:
        p = normalize_input_path(raw)
        try:
            exists = os.path.exists(p)
        except OSError as exc:
            raise FileNotFoundError(
                f"无法访问输入路径（若为共享路径如 //100.2.13.4/...，请检查网络连通性与 SMB 权限）: {raw}"
            ) from exc
        if not exists:
            raise FileNotFoundError(f"输入路径不存在或无权限访问: {p}")
        if os.path.isfile(p):
            key = str(p).lower()
            if key not in seen:
                seen.add(key)
                resolved.append(p)
        elif os.path.isdir(p):
            for f in _scan_dir_for_srs_csv(p, recursive=recursive):
                key = str(f).lower()
                if key not in seen:
                    seen.add(key)
                    resolved.append(f)
    return resolved


def load_catalog_dtypes(catalog_path: Path | None) -> dict[str, str]:
    """从 field_catalog YAML 读取字段与短数组的显式 dtype（杜绝 DECIMAL）。"""
    dtype_map: dict[str, str] = {}
    if catalog_path is None or not catalog_path.exists():
        return dtype_map

    def _map_type(raw_dt: str | None) -> str | None:
        if not raw_dt:
            return None
        dt_low = str(raw_dt).lower()
        if dt_low in ("int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64", "bigint", "integer"):
            return "BIGINT"
        if dt_low in ("float32", "float64", "double", "float"):
            return "DOUBLE"
        if dt_low in ("string", "varchar"):
            return "VARCHAR"
        return None

    text = catalog_path.read_text(encoding="utf-8")
    try:
        import yaml  # type: ignore

        data = yaml.safe_load(text) or {}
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
    except ImportError:
        in_fields = False
        cur_field: str | None = None
        for line in text.splitlines():
            if line.startswith("fields:"):
                in_fields = True
                continue
            if in_fields and line and not line.startswith(" "):
                break
            if not in_fields:
                continue
            m_f = re.match(r"^  ([A-Za-z0-9_\[\]]+):\s*$", line)
            if m_f:
                cur_field = m_f.group(1)
                continue
            if cur_field:
                m_d = re.match(r"^    dtype:\s*(\S+)", line)
                if m_d:
                    mapped = _map_type(m_d.group(1))
                    if mapped:
                        dtype_map[cur_field] = mapped
        return dtype_map


def detect_encoding_and_header(csv_path: Path, sample_scan_bytes: int = 4 * 1024 * 1024) -> tuple[str, list[str]]:
    """探测真实文件编码与首行表头：
    [v6.1 修复] L1 SRS 表头通常为纯 ASCII，仅解码第 1 行会把含中文的 GBK 文件误判为 UTF-8；
    此处同步扫描前 4MB（及文件尾部 256KB）收集含非 ASCII 高字节（>=0x80）的完整行联合验证解码。
    """
    high_byte_lines = bytearray()
    with csv_path.open("rb") as f:
        first_line = f.readline()
        scanned = 0
        while scanned < sample_scan_bytes and len(high_byte_lines) < 65536:
            line = f.readline()
            if not line:
                break
            scanned += len(line)
            if any(b >= 0x80 for b in line):
                high_byte_lines.extend(line)

        # 若前部全为 ASCII，再抽检文件末尾 256KB 的完整行
        try:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            if not high_byte_lines and size > sample_scan_bytes + 262144:
                f.seek(max(0, size - 262144))
                _ = f.readline()  # 丢弃可能截在半个多字节字符中间的残行
                for line in f:
                    if any(b >= 0x80 for b in line):
                        high_byte_lines.extend(line)
                        if len(high_byte_lines) >= 32768:
                            break
        except OSError:
            pass

    probe_bytes = first_line + bytes(high_byte_lines)
    for enc in ("utf-8-sig", "utf-8", "gbk", "latin1"):
        try:
            _ = probe_bytes.decode(enc)
            header_text = first_line.decode(enc)
            headers = next(csv.reader([header_text]))
            return enc, [h.strip() for h in headers]
        except Exception:
            continue
    raise ValueError(f"无法解码表头或正文: {csv_path}")


def transcode_to_utf8_if_needed(csv_path: Path, encoding: str, stage_dir: Path) -> tuple[Path, Path | None]:
    """若探测到 GBK/Latin1 等非 UTF-8 编码，流式转 UTF-8 暂存供 DuckDB 安全读取。"""
    if encoding in ("utf-8", "utf-8-sig"):
        return csv_path, None
    stage_dir.mkdir(parents=True, exist_ok=True)
    out_tmp = stage_dir / f"utf8_{os.getpid()}_{csv_path.name}"
    with csv_path.open("r", encoding=encoding, errors="replace", newline="") as fin, out_tmp.open(
        "w", encoding="utf-8", newline=""
    ) as fout:
        shutil.copyfileobj(fin, fout, length=8 * 1024 * 1024)
    return out_tmp, out_tmp


def normalize_headers_dynamic(raw_headers: list[str]) -> tuple[list[str], int]:
    """纯动态表头规范化（零硬编码列号 + DuckDB 大小写不敏感唯一性保证）。"""
    tlv_idx = 0
    seen_lower: dict[str, int] = {}
    used_norm_lower: set[str] = set()
    normalized: list[str] = []

    for idx, raw_name in enumerate(raw_headers):
        name = raw_name if raw_name else f"unnamed_col_{idx}"
        name_lower = name.lower()
        if name_lower == "tag":
            tlv_idx += 1

        occ = seen_lower.get(name_lower, 0)
        seen_lower[name_lower] = occ + 1

        if occ == 0:
            norm = f"tlv{tlv_idx}_slot" if (name_lower == "slot" and tlv_idx >= 2) else name
        else:
            prefix = f"tlv{tlv_idx}_dup{occ}_"
            m = ARRAY_COL_RE.match(name)
            if m:
                norm = f"{prefix}{m.group(1)}[{m.group(2)}]"
            else:
                norm = f"{prefix}{name}"

        if norm.lower() in used_norm_lower:
            m = ARRAY_COL_RE.match(norm)
            if m:
                norm = f"{m.group(1)}_c{idx}[{m.group(2)}]"
            else:
                norm = f"{norm}_c{idx}"

        used_norm_lower.add(norm.lower())
        normalized.append(norm)

    return normalized, tlv_idx + 1


def fast_prescan_row_structure(
    csv_path: Path, expected_cols: int
) -> tuple[int, int, list[int], list[int]]:
    """C 级 bytes.count(b',') 极速预扫：
    仅对非空数据行递增 logical_row_id，配合 DuckDB `quote=''` 确保 `ROW_NUMBER()` 100% 1:1 对齐。
    """
    expected_commas = expected_cols - 1
    short_row_ids: list[int] = []
    extra_row_ids: list[int] = []
    logical_row_id = 0
    empty_lines_skipped = 0

    with csv_path.open("rb", buffering=8 * 1024 * 1024) as f:
        _ = f.readline()  # 跳过表头
        for line in f:
            if not line or line.strip() == b"":
                empty_lines_skipped += 1
                continue
            logical_row_id += 1
            commas = line.count(b",")
            if commas < expected_commas:
                short_row_ids.append(logical_row_id)
            elif commas > expected_commas:
                extra_row_ids.append(logical_row_id)

    return logical_row_id, empty_lines_skipped, short_row_ids, extra_row_ids


def sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def build_clean_array_sql_expr(
    array_col: str,
    rx_ant_col: str | None = "rxAntNum",
    sentinels: Iterable[int | float] = (),
) -> str:
    """生成稀疏长数组安全提取 SQL 表达式：
    兼容“表头按最大值展开（如 256 列），实际 64T64R 仅前 64 列有值、同文件混合 8T8R 尾部为 NULL”形态，
    先按 rxAntNum 截断上限，再过滤尾部 NULL 与元素级哨兵值。
    """
    arr_q = sql_ident(array_col)
    base_expr = (
        f"CASE WHEN {sql_ident(rx_ant_col)} IS NOT NULL AND {sql_ident(rx_ant_col)} > 0 "
        f"THEN list_slice({arr_q}, 1, CAST({sql_ident(rx_ant_col)} AS INTEGER)) ELSE {arr_q} END"
        if rx_ant_col
        else arr_q
    )
    sent_list = list(sentinels)
    if sent_list:
        in_vals = ", ".join(str(v) for v in sent_list)
        return f"list_filter({base_expr}, lambda __x: __x IS NOT NULL AND __x NOT IN ({in_vals}))"
    return f"list_filter({base_expr}, lambda __x: __x IS NOT NULL)"


def split_active_cols_by_array_policy(
    active_cols: list[str],
    all_headers: list[str],
    short_array_max_len: int = 4,
) -> tuple[list[str], dict[str, list[str]]]:
    """拆分活跃列：main_cols（标量+白名单+<=4短数组）与 long_arrays（>4非空长数组族，自动裁掉尾部全空列）。"""
    full_families: dict[str, list[tuple[int, str]]] = collections.defaultdict(list)
    for col in all_headers:
        m = ARRAY_COL_RE.match(col)
        if m:
            full_families[m.group(1)].append((int(m.group(2)), col))

    active_set = set(active_cols)
    main_cols: list[str] = []
    long_arrays: dict[str, list[str]] = {}
    handled_families: set[str] = set()

    for col in active_cols:
        m = ARRAY_COL_RE.match(col)
        if not m:
            main_cols.append(col)
            continue

        family = m.group(1)
        if family in handled_families:
            continue
        handled_families.add(family)

        members = sorted(full_families[family], key=lambda x: x[0])
        if len(members) <= short_array_max_len:
            main_cols.extend(col_name for _, col_name in members)
        else:
            max_active_pos = max(i for i, (_, cn) in enumerate(members) if cn in active_set)
            long_arrays[family] = [cn for _, cn in members[: max_active_pos + 1]]

    return main_cols, long_arrays


def _parse_wall_epoch(date_str: Any, time_str: Any) -> float | None:
    if not date_str or not time_str:
        return None
    ds = str(date_str).strip()
    ts = str(time_str).strip()
    if not ds or not ts:
        return None
    try:
        return dt.datetime.fromisoformat(f"{ds}T{ts}").timestamp()
    except ValueError:
        for fmt in ("%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
            try:
                return dt.datetime.strptime(f"{ds} {ts}", fmt).timestamp()
            except ValueError:
                continue
        return None


def compute_coordinates_and_continuity_fill(
    meta_rows: list[tuple[Any, ...]],
    *,
    dataset_id: str,
    file_id: str,
    file_seq: int = 1,
    scs_khz: int = 30,
    segment_gap_sec: float = 5.0,
    fill_max_gap_sec: float = 60.0,
) -> tuple[
    list[tuple[int, int, str, int | None, str, str, Any, bool, Any, bool, Any, bool]],
    int,
    int,
    int,
    dict[str, int],
]:
    """按 `(logicCellId, l2PhyCellInst)` 分区展开 `radio_slot`、切分 `domain_id / segment_id` 并执行带护栏 `BRACKET_EQUAL` 补齐。

    输入每行元组顺序:
      (file_row_id, flow_status, logicCellId, l2PhyCellInst, frmNum, subFrmNum, slotId,
       uwDate, uwTime, crnti, compFlag, srsSpfSwitch, spfPreSinrThd, spfPreSinr3D4DThd)

    返回:
      (coords_rows, cell_count, domain_count, segment_count, filled_counts)
      其中 coords_rows 每项为:
      (file_row_id, record_id, domain_id, radio_slot, cell_key, segment_id,
       sw_val, sw_filled, thd_val, thd_filled, thd34_val, thd34_filled)
    """
    slots_per_subframe = max(1, scs_khz // 15)
    slots_per_frame = 10 * slots_per_subframe
    cycle_slots = 1024 * slots_per_frame
    slot_sec = 1.0 / (1000.0 * slots_per_subframe)
    cycle_sec = cycle_slots * slot_sec
    half_cycle_slots = cycle_slots // 2
    seg_gap_slots = int(round(segment_gap_sec / slot_sec))
    fill_max_gap_slots = int(round(fill_max_gap_sec / slot_sec))

    # 1. 分小区实例状态机展开 radio_slot 与 domain_id
    cell_states: dict[str, dict[str, Any]] = {}
    seg_last_slot: dict[tuple[str, str, int], tuple[int, int]] = {}  # (cell_key, domain_id, crnti) -> (seg_seq, last_slot)
    seg_counter_by_ue: dict[tuple[str, str, int], int] = collections.defaultdict(int)

    domains_seen: set[str] = set()
    segments_seen: set[str] = set()
    cells_seen: set[str] = set()

    n = len(meta_rows)
    interim: list[dict[str, Any]] = []

    for row in meta_rows:
        (
            file_row_id,
            flow_status,
            logic_cell,
            phy_inst,
            frm,
            subf,
            slot_id,
            uw_date,
            uw_time,
            crnti,
            comp_flag,
            sw_val,
            thd_val,
            thd34_val,
        ) = row

        f_rid = int(file_row_id)
        rec_id = file_seq * 10_000_000 + f_rid

        if logic_cell is None:
            cell_key = "invalid_cell"
        else:
            inst_val = 0 if phy_inst is None else int(phy_inst)
            cell_key = f"{int(logic_cell)}_{inst_val}"
            cells_seen.add(cell_key)

        has_valid_time = (
            logic_cell is not None
            and frm is not None
            and subf is not None
            and slot_id is not None
            and 0 <= int(frm) < 1024
            and 0 <= int(subf) < 10
            and 0 <= int(slot_id) < slots_per_subframe
        )

        if not has_valid_time:
            dom_id = f"{file_id}_{cell_key}_audit"
            interim.append(
                {
                    "file_row_id": f_rid,
                    "record_id": rec_id,
                    "flow_status": flow_status,
                    "cell_key": cell_key,
                    "domain_id": dom_id,
                    "radio_slot": None,
                    "segment_id": f"{dataset_id}_{cell_key}_audit",
                    "comp_flag": comp_flag,
                    "vals": [sw_val, thd_val, thd34_val],
                }
            )
            continue

        slot_in_cycle = int(frm) * slots_per_frame + int(subf) * slots_per_subframe + int(slot_id)
        wall_ts = _parse_wall_epoch(uw_date, uw_time)

        st = cell_states.get(cell_key)
        if st is None:
            st = {
                "domain_seq": 0,
                "cycle_id": 0,
                "prev_slot_in_cycle": slot_in_cycle,
                "prev_wall_ts": wall_ts,
            }
            cell_states[cell_key] = st
        else:
            delta_raw = slot_in_cycle - st["prev_slot_in_cycle"]
            wall_gap = (wall_ts - st["prev_wall_ts"]) if (wall_ts is not None and st["prev_wall_ts"] is not None) else None

            if wall_gap is not None and (wall_gap < -3.0 or wall_gap > 60.0):
                # 墙钟倒退或超过 60s 长静默：切分新时钟域，避免秒级 uwTime 错猜 10.24s 周期数
                st["domain_seq"] += 1
                st["cycle_id"] = 0
            elif wall_gap is not None and wall_gap >= 5.0:
                est_cycles = (wall_gap - delta_raw * slot_sec) / cycle_sec
                nearest = round(est_cycles)
                # 秒级 uwTime 具有 ±1~2s 量化与落盘抖动；若靠近半周期 (±0.5) 歧义带则切分新 domain_id
                if abs(est_cycles - nearest) > 0.25 or nearest < 0:
                    st["domain_seq"] += 1
                    st["cycle_id"] = 0
                else:
                    st["cycle_id"] += int(nearest)
            else:
                if delta_raw < -half_cycle_slots:
                    # 正常 SFN 1023 -> 0 正向回卷
                    st["cycle_id"] += 1
                elif delta_raw < -500:
                    # 非微乱序的大幅负跳（基站时钟重置）：切分新 domain_id
                    st["domain_seq"] += 1
                    st["cycle_id"] = 0
                # 若 -500 <= delta_raw < 0：同小区 TTI 缓冲微乱序，保持 cycle_id 不变（防误跳 +20480）

            st["prev_slot_in_cycle"] = slot_in_cycle
            if wall_ts is not None:
                st["prev_wall_ts"] = wall_ts

        dom_id = f"{file_id}_{cell_key}_d{st['domain_seq']}"
        domains_seen.add(dom_id)
        r_slot = int(st["cycle_id"] * cycle_slots + slot_in_cycle)

        if crnti is not None and flow_status == "VALID_FLOW":
            ue_key = (cell_key, dom_id, int(crnti))
            prev_seg = seg_last_slot.get(ue_key)
            if prev_seg is None or abs(r_slot - prev_seg[1]) > seg_gap_slots:
                seg_counter_by_ue[ue_key] += 1
            seg_seq = seg_counter_by_ue[ue_key]
            seg_last_slot[ue_key] = (seg_seq, r_slot)
            seg_id = f"{dataset_id}_{cell_key}_d{st['domain_seq']}_u{int(crnti)}_s{seg_seq}"
            segments_seen.add(seg_id)
        else:
            seg_id = f"{dataset_id}_{cell_key}_audit"

        interim.append(
            {
                "file_row_id": f_rid,
                "record_id": rec_id,
                "flow_status": flow_status,
                "cell_key": cell_key,
                "domain_id": dom_id,
                "radio_slot": r_slot,
                "segment_id": seg_id,
                "comp_flag": comp_flag,
                "vals": [sw_val, thd_val, thd34_val],
            }
        )

    # 2. 按 (cell_key, domain_id) 与 radio_slot 执行带护栏 BRACKET_EQUAL 补齐
    #    护栏：仅 VALID_FLOW 且 compFlag == 0（或 compFlag 未打点 NULL）参与锚点与补齐；
    #          前后有效锚点同值且间隔 <= fill_max_gap_slots；若该域检测到 ABAB 动态切换则自动禁用该参数补齐
    filled_flags = [[False, False, False] for _ in range(n)]
    filled_counts = {col: 0 for col in CELL_CONTINUITY_FILL_COLS}

    domain_groups: dict[tuple[str, str], list[int]] = collections.defaultdict(list)
    for idx, item in enumerate(interim):
        if item["flow_status"] != "VALID_FLOW" or item["radio_slot"] is None:
            continue
        cf = item["comp_flag"]
        if cf is not None and int(cf) != 0:
            continue
        domain_groups[(item["cell_key"], item["domain_id"])].append(idx)

    for _, idxs in domain_groups.items():
        idxs_sorted = sorted(idxs, key=lambda i: (interim[i]["radio_slot"], interim[i]["file_row_id"]))
        for p_idx, col_name in enumerate(CELL_CONTINUITY_FILL_COLS):
            anchors: list[tuple[int, Any]] = [
                (interim[i]["radio_slot"], interim[i]["vals"][p_idx])
                for i in idxs_sorted
                if interim[i]["vals"][p_idx] is not None
            ]
            if len(anchors) < 2:
                continue

            # 检测 ABAB 动态切换（去重相邻连续同值后若变化次数 >= 2，如 0->1->0，禁用该域此列补齐）
            distinct_transitions: list[Any] = []
            for _, v in anchors:
                if not distinct_transitions or distinct_transitions[-1] != v:
                    distinct_transitions.append(v)
            if len(distinct_transitions) >= 3:
                continue

            anchor_slots = [a[0] for a in anchors]
            for i in idxs_sorted:
                if interim[i]["vals"][p_idx] is not None:
                    continue
                s = interim[i]["radio_slot"]
                pos = bisect.bisect_left(anchor_slots, s)
                # 精确同 slot 有其他行打点，或夹在前后同值且间隔 <= 60s 的两个锚点之间
                if pos < len(anchors) and anchor_slots[pos] == s:
                    # 检查同 slot 锚点值是否唯一
                    same_vals = {
                        anchors[k][1]
                        for k in range(pos, len(anchors))
                        if anchor_slots[k] == s
                    }
                    if len(same_vals) == 1:
                        interim[i]["vals"][p_idx] = next(iter(same_vals))
                        filled_flags[i][p_idx] = True
                        filled_counts[col_name] += 1
                elif 0 < pos < len(anchors):
                    left_slot, left_val = anchors[pos - 1]
                    right_slot, right_val = anchors[pos]
                    if left_val == right_val and (right_slot - left_slot) <= fill_max_gap_slots:
                        interim[i]["vals"][p_idx] = left_val
                        filled_flags[i][p_idx] = True
                        filled_counts[col_name] += 1

    out_coords = [
        (
            it["file_row_id"],
            it["record_id"],
            it["domain_id"],
            it["radio_slot"],
            it["cell_key"],
            it["segment_id"],
            it["vals"][0],
            filled_flags[idx][0],
            it["vals"][1],
            filled_flags[idx][1],
            it["vals"][2],
            filled_flags[idx][2],
        )
        for idx, it in enumerate(interim)
    ]
    return out_coords, len(cells_seen), len(domains_seen), len(segments_seen), filled_counts


def _emit_etl_log(log_jsonl: Path | None, trace_id: str, res: FileBenchmarkResult) -> None:
    if log_jsonl is None:
        return
    log_jsonl.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
        "level": "ERROR" if res.error else "INFO",
        "category": "etl",
        "event": "etl_file_finished",
        "trace_id": trace_id,
        "dataset_id": res.dataset_id,
        "file_id": res.file_id,
        "payload": asdict(res),
    }
    with log_jsonl.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def process_single_file(
    csv_path: Path,
    out_dir: Path,
    temp_dir: Path,
    *,
    dataset_id: str = "ds_bench",
    display_name: str = "benchmark_dataset",
    file_seq: int = 1,
    scs_khz: int = 30,
    catalog_dtypes: dict[str, str] | None = None,
    duckdb_threads: int = 2,
    duckdb_memory_limit: str = "4GB",
) -> FileBenchmarkResult:
    """单文件极速无损 ETL（v6.1：行号 1:1 零偏移 + 分小区迟滞 radio_slot + 8 大坐标 + ETL 预补齐）。"""
    if duckdb is None:
        raise RuntimeError("未安装 duckdb，无法执行 ETL 流水线。")

    t0 = time.perf_counter()
    orig_path_str = str(csv_path)
    file_id = compute_file_id(orig_path_str)
    out_dir.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    main_parquet = out_dir / f"{file_id}_{csv_path.stem}_main.parquet"
    arrays_parquet = out_dir / f"{file_id}_{csv_path.stem}_arrays.parquet"
    staged_local: Path | None = None
    transcoded_tmp: Path | None = None
    file_size_mb = 0.0
    detected_encoding = "unknown"
    catalog_dtypes = catalog_dtypes or {}

    try:
        if is_unc_path(orig_path_str):
            stage_dir = temp_dir / "unc_stage"
            stage_dir.mkdir(parents=True, exist_ok=True)
            staged_local = stage_dir / f"{os.getpid()}_{file_id}_{csv_path.name}"
            shutil.copyfile(csv_path, staged_local)
            csv_path = staged_local

        file_size_mb = csv_path.stat().st_size / (1024 * 1024)

        # Step 1: 读表头 + 含非 ASCII 高字节样本联合探测编码
        t_h0 = time.perf_counter()
        detected_encoding, raw_headers = detect_encoding_and_header(csv_path)
        csv_path, transcoded_tmp = transcode_to_utf8_if_needed(csv_path, detected_encoding, temp_dir / "utf8_stage")
        norm_headers, tlv_count = normalize_headers_dynamic(raw_headers)
        total_cols = len(norm_headers)
        t_header = time.perf_counter() - t_h0

        # Step 2: C 级字节流预扫（与空行解耦对齐）
        t_p0 = time.perf_counter()
        _, empty_lines_skipped, short_row_ids, extra_row_ids = fast_prescan_row_structure(csv_path, total_cols)
        t_prescan = time.perf_counter() - t_p0

        columns_spec = (
            "{"
            + ", ".join(f"'{c.replace(chr(39), chr(39) * 2)}': 'VARCHAR'" for c in norm_headers)
            + "}"
        )
        csv_sql_path = str(csv_path).replace("\\", "/").replace("'", "''")
        # [v6.1 关键修复] quote='' 禁用引号吞行 + 全 VARCHAR 不丢行，确保 ROW_NUMBER() 与 logical_row_id 100% 1:1 对齐
        read_csv_expr = (
            f"read_csv('{csv_sql_path}', "
            f"header=true, delim=',', quote='', "
            f"columns={columns_spec}, auto_detect=false, "
            f"nullstr='', null_padding=true, strict_mode=false, "
            f"parallel=true)"
        )

        with duckdb.connect(":memory:") as con:
            con.execute(f"SET threads={duckdb_threads};")
            con.execute(f"SET memory_limit='{duckdb_memory_limit}';")
            con.execute("SET preserve_insertion_order=true;")
            short_tmp = str(temp_dir).replace("\\", "/").replace("'", "''")
            con.execute(f"SET temp_directory='{short_tmp}';")

            # Step 3 (Pass 1 单趟融合)：全列非空统计 + 未映射主表候选列数值推断一次扫完
            t_p1 = time.perf_counter()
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
                select_parts.append(f"COUNT(TRY_CAST({q} AS BIGINT))")

            pass1_row = con.execute(f"SELECT {', '.join(select_parts)} FROM {read_csv_expr}").fetchone()
            assert pass1_row is not None

            counts_part = pass1_row[:total_cols]
            infer_part = pass1_row[total_cols:]

            active_cols: list[str] = []
            dropped_null_cols: list[str] = []
            non_null_map: dict[str, int] = {}
            for col_name, non_null_cnt in zip(norm_headers, counts_part):
                cnt = int(non_null_cnt or 0)
                non_null_map[col_name] = cnt
                if col_name in CORE_WHITELIST or cnt > 0:
                    active_cols.append(col_name)
                else:
                    dropped_null_cols.append(col_name)

            main_cols, long_array_families = split_active_cols_by_array_policy(active_cols, norm_headers)

            inferred_dtypes: dict[str, str] = {}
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
            t_pass1 = time.perf_counter() - t_p1

            # 注册短行/超列结构临时表
            con.execute("CREATE TEMP TABLE tmp_row_struct(file_row_id BIGINT, csv_structure_status VARCHAR);")
            struct_rows: list[tuple[int, str]] = [
                *((rid, "SHORT_ROW_PADDED") for rid in short_row_ids),
                *((rid, "EXTRA_COLS_TRUNCATED") for rid in extra_row_ids),
            ]
            if struct_rows:
                con.executemany("INSERT INTO tmp_row_struct VALUES (?, ?);", struct_rows)

            # Step 4A (Pass 2A 主表)：类型转换 + 损坏行原地识别断块 + 保守 first_bad_idx - 1 流控
            t_p2m = time.perf_counter()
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

            # 精确识别损坏行：任一核心整型键原本非空但 TRY_CAST 为 NULL（如乱码/未闭合引号脏文本）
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

            if has_flow_cols:
                con.execute(
                    f"""
                    CREATE TEMP TABLE stage_flow AS
                    WITH raw_proj AS (
                        SELECT {stage_select} FROM {read_csv_expr} AS src
                    ),
                    block_marks AS (
                        SELECT
                            m.*,
                            CASE
                                WHEN m.__is_corrupted THEN 'CORRUPTED_ROW'
                                ELSE COALESCE(s.csv_structure_status, 'COMPLETE')
                            END AS csv_structure_status,
                            CASE
                                WHEN m.uwTtiCnt1 IS NULL OR m.logicCellId IS NULL OR m.symIdx IS NULL
                                  OR COALESCE(LAG(m.__is_corrupted) OVER (ORDER BY m.file_row_id), FALSE)
                                  OR LAG(m.uwTtiCnt1) OVER (ORDER BY m.file_row_id) IS DISTINCT FROM m.uwTtiCnt1
                                  OR LAG(m.logicCellId) OVER (ORDER BY m.file_row_id) IS DISTINCT FROM m.logicCellId
                                  OR LAG(m.symIdx) OVER (ORDER BY m.file_row_id) IS DISTINCT FROM m.symIdx
                                THEN 1 ELSE 0
                            END AS __is_new_block
                        FROM raw_proj m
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
                            WHEN __is_corrupted OR uwTtiCnt1 IS NULL OR logicCellId IS NULL OR symIdx IS NULL
                                THEN 'INVALID_BLOCK_KEY'
                            WHEN __first_bad_idx IS NULL THEN 'VALID_FLOW'
                            WHEN __crnti_present AND __idx_in_block < __first_bad_idx - 1 THEN 'VALID_FLOW'
                            ELSE 'INVALID_FLOW_CTRL'
                        END AS flow_status,
                        {", ".join(sql_ident(c) for c in main_cols)}
                    FROM block_stats;
                    """
                )
            else:
                con.execute(
                    f"""
                    CREATE TEMP TABLE stage_flow AS
                    WITH raw_proj AS (
                        SELECT {stage_select} FROM {read_csv_expr} AS src
                    )
                    SELECT
                        m.file_row_id,
                        CASE
                            WHEN m.__is_corrupted THEN 'CORRUPTED_ROW'
                            ELSE COALESCE(s.csv_structure_status, 'COMPLETE')
                        END AS csv_structure_status,
                        CASE WHEN m.__is_corrupted THEN 'INVALID_BLOCK_KEY' ELSE 'VALID_FLOW' END AS flow_status,
                        {", ".join("m." + sql_ident(c) for c in main_cols)}
                    FROM raw_proj m
                    LEFT JOIN tmp_row_struct s ON m.file_row_id = s.file_row_id;
                    """
                )

            # 提取轻量坐标列计算分小区 radio_slot、8 大系统坐标与带护栏 BRACKET_EQUAL 预补齐
            def _opt_col(cname: str) -> str:
                return sql_ident(cname) if cname in main_cols else "NULL"

            meta_query = f"""
                SELECT
                    file_row_id,
                    flow_status,
                    {_opt_col("logicCellId")},
                    {_opt_col("l2PhyCellInst")},
                    {_opt_col("frmNum")},
                    {_opt_col("subFrmNum")},
                    {_opt_col("slotId")},
                    {_opt_col("uwDate")},
                    {_opt_col("uwTime")},
                    {_opt_col("crnti")},
                    {_opt_col("compFlag")},
                    {_opt_col("srsSpfSwitch")},
                    {_opt_col("spfPreSinrThd")},
                    {_opt_col("spfPreSinr3D4DThd")}
                FROM stage_flow
                ORDER BY file_row_id
            """
            meta_rows = con.execute(meta_query).fetchall()
            coords_rows, cell_cnt, dom_cnt, seg_cnt, filled_counts = compute_coordinates_and_continuity_fill(
                meta_rows,
                dataset_id=dataset_id,
                file_id=file_id,
                file_seq=file_seq,
                scs_khz=scs_khz,
            )

            con.execute(
                """
                CREATE TEMP TABLE tmp_coords(
                    file_row_id BIGINT,
                    record_id BIGINT,
                    domain_id VARCHAR,
                    radio_slot BIGINT,
                    cell_key VARCHAR,
                    segment_id VARCHAR,
                    __sw_filled_val BIGINT,
                    srsSpfSwitch_is_filled BOOLEAN,
                    __thd_filled_val DOUBLE,
                    spfPreSinrThd_is_filled BOOLEAN,
                    __thd34_filled_val DOUBLE,
                    spfPreSinr3D4DThd_is_filled BOOLEAN
                );
                """
            )
            if coords_rows:
                con.executemany("INSERT INTO tmp_coords VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);", coords_rows)

            slots_per_subframe = max(1, scs_khz // 15)
            slot_expr = (
                f"CASE WHEN f.subFrmNum IS NOT NULL AND f.slotId IS NOT NULL "
                f"THEN f.subFrmNum * {slots_per_subframe} + f.slotId ELSE NULL END"
                if ("subFrmNum" in main_cols and "slotId" in main_cols)
                else "NULL"
            )

            # 对 CELL_CONTINUITY_FILL_COLS 替换为补齐后值并追加 *_is_filled 审计列
            final_col_selects: list[str] = []
            fill_override_map = {
                "srsSpfSwitch": ("c.__sw_filled_val", "c.srsSpfSwitch_is_filled"),
                "spfPreSinrThd": ("c.__thd_filled_val", "c.spfPreSinrThd_is_filled"),
                "spfPreSinr3D4DThd": ("c.__thd34_filled_val", "c.spfPreSinr3D4DThd_is_filled"),
            }
            for col in main_cols:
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
                        {int(scs_khz)} AS scs_khz,
                        f.csv_structure_status,
                        f.flow_status,
                        {slot_expr} AS slot_in_frame,
                        {", ".join(final_col_selects)}
                    FROM stage_flow f
                    JOIN tmp_coords c ON f.file_row_id = c.file_row_id
                    ORDER BY COALESCE(c.radio_slot, 9223372036854775807), f.file_row_id
                ) TO '{main_parquet_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
                """
            )

            audit_counts = con.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN flow_status = 'VALID_FLOW' THEN 1 ELSE 0 END) AS valid_cnt,
                    SUM(CASE WHEN csv_structure_status = 'CORRUPTED_ROW' THEN 1 ELSE 0 END) AS rej_cnt
                FROM stage_flow
                """
            ).fetchone()
            assert audit_counts is not None
            parquet_total = int(audit_counts[0])
            valid_flow_rows = int(audit_counts[1] or 0)
            rejected_rows = int(audit_counts[2] or 0)
            dropped_flow_rows = parquet_total - valid_flow_rows

            con.execute("DROP TABLE stage_flow;")
            con.execute("DROP TABLE tmp_coords;")
            t_pass2_main = time.perf_counter() - t_p2m

            # Step 4B (Pass 2B 稀疏长数组附表：内存释放后按需流式落盘，严格共享同一 file_row_id)
            t_p2a = time.perf_counter()
            arrays_parquet_str = ""
            arrays_parquet_mb = 0.0
            if long_array_families:
                arr_exprs = []
                for family, member_cols in long_array_families.items():
                    cast_items = ", ".join(
                        f"TRY_CAST(NULLIF(TRIM(src.{sql_ident(mc)}), '') AS FLOAT)" for mc in member_cols
                    )
                    arr_exprs.append(f"list_value({cast_items}) AS {sql_ident(family)}")
                arrays_parquet_sql = str(arrays_parquet).replace("\\", "/").replace("'", "''")
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            ({int(file_seq)} * 10000000 + ROW_NUMBER() OVER ()) AS record_id,
                            '{ds_lit}' AS dataset_id,
                            '{fid_lit}' AS file_id,
                            ROW_NUMBER() OVER () AS file_row_id,
                            {", ".join(arr_exprs)}
                        FROM {read_csv_expr} AS src
                    ) TO '{arrays_parquet_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
                    """
                )
                arrays_parquet_str = str(arrays_parquet)
                arrays_parquet_mb = arrays_parquet.stat().st_size / (1024 * 1024)
            t_pass2_arrays = time.perf_counter() - t_p2a

        main_parquet_mb = main_parquet.stat().st_size / (1024 * 1024)
        t_total = time.perf_counter() - t0

        return FileBenchmarkResult(
            dataset_id=dataset_id,
            display_name=display_name,
            scs_khz=scs_khz,
            file_id=file_id,
            file_path=orig_path_str,
            encoding=detected_encoding,
            file_size_mb=round(file_size_mb, 2),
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
            t_header_s=round(t_header, 3),
            t_prescan_s=round(t_prescan, 3),
            t_pass1_nulls_s=round(t_pass1, 3),
            t_pass2_main_s=round(t_pass2_main, 3),
            t_pass2_arrays_s=round(t_pass2_arrays, 3),
            t_total_s=round(t_total, 3),
            main_parquet=str(main_parquet),
            main_parquet_mb=round(main_parquet_mb, 2),
            arrays_parquet=arrays_parquet_str,
            arrays_parquet_mb=round(arrays_parquet_mb, 2),
        )
    except Exception as exc:
        err_low = str(exc).lower()
        is_oom = "out of memory" in err_low or "memory limit" in err_low or "oom" in type(exc).__name__.lower()
        return FileBenchmarkResult(
            dataset_id=dataset_id,
            display_name=display_name,
            scs_khz=scs_khz,
            file_id=file_id,
            file_path=orig_path_str,
            encoding=detected_encoding,
            file_size_mb=round(file_size_mb, 2),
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
            t_header_s=0.0,
            t_prescan_s=0.0,
            t_pass1_nulls_s=0.0,
            t_pass2_main_s=0.0,
            t_pass2_arrays_s=0.0,
            t_total_s=round(time.perf_counter() - t0, 3),
            main_parquet="",
            main_parquet_mb=0.0,
            arrays_parquet="",
            arrays_parquet_mb=0.0,
            error_code="OOM_LIMIT" if is_oom else "ETL_ERROR",
            error=(
                f"{type(exc).__name__}: {exc} [提示: 请调大 --mem（如 6GB/8GB）或降低 --workers]"
                if is_oom
                else f"{type(exc).__name__}: {exc}"
            ),
        )
    finally:
        for tmp_f in (staged_local, transcoded_tmp):
            if tmp_f is not None and tmp_f.exists():
                try:
                    tmp_f.unlink()
                except OSError:
                    pass


def _worker_entry(args: tuple[str, str, str, str, str, int, int, dict[str, str], int, str]) -> FileBenchmarkResult:
    csv_str, out_str, tmp_str, ds_id, disp_name, f_seq, scs_khz, cat_dtypes, threads, mem = args
    worker_tmp = Path(tmp_str) / f"w_{os.getpid()}"
    return process_single_file(
        Path(csv_str),
        Path(out_str),
        worker_tmp,
        dataset_id=ds_id,
        display_name=disp_name,
        file_seq=f_seq,
        scs_khz=scs_khz,
        catalog_dtypes=cat_dtypes,
        duckdb_threads=threads,
        duckdb_memory_limit=mem,
    )


def main(argv: Iterable[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="5G NR SRS 极速无损 ETL 基准测试原型（v6.1）")
    parser.add_argument("inputs", nargs="+", help="单个/多个 CSV 文件路径、文件夹路径或 UNC 共享路径")
    parser.add_argument("--out", default="./etl_bench_out", help="Parquet 输出目录")
    parser.add_argument("--tmp", default="./.duckdb_tmp", help="DuckDB 短路径临时溢写目录")
    parser.add_argument("--dataset-id", default=f"ds_{uuid.uuid4().hex[:8]}", help="全局数据集 ID")
    parser.add_argument("--display-name", default="未命名数据集", help="可配置数据集展示名称")
    parser.add_argument("--scs-khz", type=int, default=30, choices=[15, 30, 60, 120], help="子载波间隔 kHz（默认 30）")
    parser.add_argument("--catalog", default="", help="field_catalog YAML 路径（用于字典驱动类型转换）")
    parser.add_argument("--log-jsonl", default="./workspace_storage/logs/etl.jsonl", help="结构化 ETL 审计日志路径")
    parser.add_argument("--workers", type=int, default=1, help="并发进程数")
    parser.add_argument("--threads", type=int, default=2, help="每个 DuckDB 实例线程数")
    parser.add_argument("--mem", default="4GB", help="每个 DuckDB 实例内存上限")
    parser.add_argument("--no-recursive", action="store_true", help="文件夹不递归扫描")
    args = parser.parse_args(list(argv) if argv is not None else None)

    trace_id = uuid.uuid4().hex[:12]
    files = resolve_input_files(args.inputs, recursive=not args.no_recursive)
    if not files:
        print("未找到匹配的 CSV 文件。")
        return

    cat_path = Path(args.catalog) if args.catalog else None
    cat_dtypes = load_catalog_dtypes(cat_path)
    log_path = Path(args.log_jsonl) if args.log_jsonl else None

    print(
        f"[{args.dataset_id} / {args.display_name} | SCS={args.scs_khz}kHz] 发现 {len(files)} 个文件 | "
        f"workers={args.workers}, threads={args.threads}, mem={args.mem} | catalog_dtypes={len(cat_dtypes)}"
    )
    t_wall0 = time.perf_counter()
    results: list[FileBenchmarkResult] = []

    if args.workers <= 1 or len(files) == 1:
        for idx, f in enumerate(files, start=1):
            r = process_single_file(
                f,
                Path(args.out),
                Path(args.tmp),
                dataset_id=args.dataset_id,
                display_name=args.display_name,
                file_seq=idx,
                scs_khz=args.scs_khz,
                catalog_dtypes=cat_dtypes,
                duckdb_threads=args.threads,
                duckdb_memory_limit=args.mem,
            )
            results.append(r)
            _emit_etl_log(log_path, trace_id, r)
            _print_file_line(r)
    else:
        tasks = [
            (
                str(f),
                args.out,
                args.tmp,
                args.dataset_id,
                args.display_name,
                idx,
                args.scs_khz,
                cat_dtypes,
                args.threads,
                args.mem,
            )
            for idx, f in enumerate(files, start=1)
        ]
        with concurrent.futures.ProcessPoolExecutor(max_workers=args.workers) as pool:
            for r in pool.map(_worker_entry, tasks):
                results.append(r)
                _emit_etl_log(log_path, trace_id, r)
                _print_file_line(r)

    t_wall = time.perf_counter() - t_wall0
    ok = [r for r in results if not r.error]
    failed = [r for r in results if r.error]
    print(f"\n汇总: 成功 {len(ok)}/{len(results)} | 失败 {len(failed)} | 总墙钟 {t_wall:.2f}s | 日志: {log_path}")

    summary_path = Path(args.out) / "benchmark_summary.json"
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps([asdict(r) for r in results], ensure_ascii=False, indent=2), encoding="utf-8")


def _print_file_line(r: FileBenchmarkResult) -> None:
    name = Path(r.file_path).name
    if r.error:
        print(f"[FAIL:{r.error_code}] {name} ({r.file_size_mb:.1f}MB) -> {r.error}")
        return
    print(
        f"[OK] {r.file_id}_{name} ({r.encoding}, {r.file_size_mb:.1f}MB -> main={r.main_parquet_mb:.1f}MB, arr={r.arrays_parquet_mb:.1f}MB) | "
        f"rows={r.total_rows:,} (short={r.short_rows}, corrupt={r.rejected_rows}, valid={r.valid_flow_rows:,}) | "
        f"cells={r.cell_count}, domains={r.domain_count}, segs={r.segment_count} | "
        f"cols={r.total_columns} -> main={r.active_main_cols} (auto_num={r.auto_inferred_numeric_cols}), "
        f"long_arr={len(r.long_array_families)} | total={r.t_total_s:.2f}s"
    )


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
