"""零硬编码动态表头规范化、非 ASCII 正文联合编码探测、短行预扫与稀疏长数组策略。"""

from __future__ import annotations

import collections
import csv
import os
import re
import shutil
from pathlib import Path
from typing import Iterable

# 核心白名单（按规范化列名匹配，永不参与全空裁剪）
CORE_WHITELIST: frozenset[str] = frozenset(
    {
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
)

ARRAY_COL_RE = re.compile(r"^(.+)\[(\d+)\]$")


def sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def detect_encoding_and_header(
    csv_path: Path, sample_scan_bytes: int = 4 * 1024 * 1024
) -> tuple[str, list[str]]:
    """探测真实文件编码与首行表头（结合正文高字节抽样防止纯 ASCII 表头误判 GBK）。"""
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

        try:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            if not high_byte_lines and size > sample_scan_bytes + 262144:
                f.seek(max(0, size - 262144))
                _ = f.readline()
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


def transcode_to_utf8_if_needed(
    csv_path: Path, encoding: str, stage_dir: Path, cancel_token: object | None = None
) -> tuple[Path, Path | None]:
    """若探测到 GBK/Latin1 等非 UTF-8 编码，流式转 UTF-8 暂存供 DuckDB 读取（支持按块即时取消）。"""
    if encoding in ("utf-8", "utf-8-sig"):
        return csv_path, None
    stage_dir.mkdir(parents=True, exist_ok=True)
    out_tmp = stage_dir / f"utf8_{os.getpid()}_{csv_path.name}"
    try:
        with csv_path.open("r", encoding=encoding, errors="replace", newline="") as fin, out_tmp.open(
            "w", encoding="utf-8", newline=""
        ) as fout:
            while True:
                if cancel_token is not None:
                    cancel_token.check()  # type: ignore[attr-defined]
                chunk = fin.read(4 * 1024 * 1024)
                if not chunk:
                    break
                fout.write(chunk)
    except BaseException:
        out_tmp.unlink(missing_ok=True)
        raise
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


L2_537_SIGNATURE_COLS: frozenset[str] = frozenset(
    {
        "scherrcode",
        "schtype",
        "tb0tbbytelength",
        "allocrbnum",
        "weighttypedlsch",
        "suormuflag",
        "surank",
        "schrank",
        "cw0sumcs",
        "tb0schmcs",
        "ambr",
        "ueambr",
        "dlambr",
        "schedrank",
        "dlmcs",
        "bler",
    }
)

L1_SRS_SIGNATURE_COLS: frozenset[str] = frozenset(
    {
        "usrrsrp",
        "srsuenidb",
        "presinr",
        "codeusrspfflag",
        "tavalue",
        "srsmaxtmdelay",
        "chereliarho",
        "instbfsinrgain",
        "portfreqrsrpuser",
        "srsspfswitch",
        "resourcedtxstatus",
        "symidx",
    }
)


SRS_FILENAME_PREFIX_RE = re.compile(r"^NR_SRS", re.IGNORECASE)
L2_537_FILENAME_PREFIX_RE = re.compile(r"^Dest_T537", re.IGNORECASE)


def classify_source_type_by_filename(file_name: str) -> str | None:
    """按文件名前缀确定性分流：以 NR_SRS 开头走 l1_srs，以 Dest_T537 开头走 l2_537；未命中返回 None 交由表头探测兜底。"""
    base = Path(str(file_name or "")).name.strip()
    if not base:
        return None
    if SRS_FILENAME_PREFIX_RE.match(base):
        return "l1_srs"
    if L2_537_FILENAME_PREFIX_RE.match(base):
        return "l2_537"
    return None


def detect_csv_source_type(norm_headers: Iterable[str], file_name: str = "") -> str:
    """优先按文件名前缀（NR_SRS* -> l1_srs，Dest_T537* -> l2_537）分流；未命中明确前缀时基于首行规范化表头在 <1ms 内兜底判别。"""
    by_name = classify_source_type_by_filename(file_name)
    if by_name is not None:
        return by_name

    base_names: set[str] = set()
    for col in norm_headers:
        c_low = str(col).strip().lower()
        if not c_low:
            continue
        base_names.add(c_low)
        m = ARRAY_COL_RE.match(c_low)
        if m:
            base_names.add(m.group(1))

    l2_hits = len(base_names & L2_537_SIGNATURE_COLS)
    l1_hits = len(base_names & L1_SRS_SIGNATURE_COLS)

    if l2_hits >= 2 and l1_hits == 0:
        return "l2_537"
    if l2_hits >= 3 and l2_hits > l1_hits:
        return "l2_537"
    if "537" in str(file_name).lower() and l1_hits == 0 and (l2_hits >= 1 or "tti" in base_names or "crnti" in base_names):
        return "l2_537"
    return "l1_srs"


def fast_prescan_row_structure(
    csv_path: Path, expected_cols: int, cancel_token: object | None = None
) -> tuple[int, int, list[int], list[int]]:
    """C 级 bytes.count(b',') 预扫：仅非空行递增 logical_row_id，与 DuckDB `quote=''` 严格 1:1 对齐。"""
    expected_commas = expected_cols - 1
    short_row_ids: list[int] = []
    extra_row_ids: list[int] = []
    logical_row_id = 0
    empty_lines_skipped = 0

    with csv_path.open("rb", buffering=8 * 1024 * 1024) as f:
        _ = f.readline()
        for line_no, line in enumerate(f, start=1):
            if cancel_token is not None and (line_no & 0x3FFF) == 0:
                cancel_token.check()  # type: ignore[attr-defined]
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


def split_active_cols_by_array_policy(
    active_cols: list[str],
    all_headers: list[str],
    short_array_max_len: int = 4,
) -> tuple[list[str], dict[str, list[str]]]:
    """拆分活跃列：main_cols（标量+白名单+<=4短数组）与 long_arrays（>4非空长数组族，自动裁掉全空尾列）。"""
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


def build_clean_array_sql_expr(
    array_col: str,
    rx_ant_col: str | None = "rxAntNum",
    sentinels: Iterable[int | float] = (),
) -> str:
    """稀疏长数组安全提取表达式：先按 rxAntNum 截断上限，再过滤尾部 NULL 与元素级哨兵值。"""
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
