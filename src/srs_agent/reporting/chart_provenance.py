"""共享图表点级溯源辅助模块（原始 CSV 时间 8 元组 / 行指针 5 元组 / 保极值对齐降采样 / file_map 解析）。

与 `chart_custom.py`、`schemas.ChartSeriesSpec`、`echarts_shared.js` 保持严格 100% 同构：
- `csv_times[i]`: `[uwDate, uwTime, frmNum, subFrmNum, slotVal, slotCol, symVal, symCol]` 或 `None`
- `pointers[i]`: `[record_id, file_idx, file_row_id, radio_slot, sym_idx]`（缺失占位 `[-1, 0, -1, 0, 0]`）
- `file_map`: `dict[int, str]`（`file_idx -> file_display_name`，与 `ChartSpec.file_map` 严格一致）
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from ..data.header_norm import sql_ident
from .chart_bar_scales import (
    _downsample_xy_minmax_indices,
    _parse_finite_number,
    _resolve_row_col,
)

PROVENANCE_COLS: tuple[str, ...] = (
    "uwDate",
    "uwTime",
    "frmNum",
    "subFrmNum",
    "slotId",
    "slotNo",
    "ueSymPos",
    "symIdx",
    "record_id",
    "file_id",
    "file_row_id",
    "radio_slot",
)

NULL_POINTER: tuple[int, int, int, int, int] = (-1, 0, -1, 0, 0)


def build_provenance_select_exprs(
    available_cols: set[str] | list[str] | tuple[str, ...],
    *,
    table_alias: str | None = None,
) -> list[str]:
    """为视图中存在的原始 CSV 时间与行溯源列生成 SQL SELECT 表达式；缺失列优雅降级为 `NULL AS <col>`。

    返回列顺序严格与 `PROVENANCE_COLS` 一致：
    `(uwDate, uwTime, frmNum, subFrmNum, slotId, slotNo, ueSymPos, symIdx, record_id, file_id, file_row_id, radio_slot)`。
    """
    col_lookup: dict[str, str] = {}
    for raw_c in available_cols or ():
        s = str(raw_c or "").strip()
        if s:
            col_lookup.setdefault(s.lower(), s)

    prefix = f"{table_alias}." if (table_alias and str(table_alias).strip()) else ""
    exprs: list[str] = []
    for canonical in PROVENANCE_COLS:
        actual = col_lookup.get(canonical.lower())
        if actual is not None:
            exprs.append(f"{prefix}{sql_ident(actual)} AS {sql_ident(canonical)}")
        else:
            exprs.append(f"NULL AS {sql_ident(canonical)}")
    return exprs


def extract_provenance_from_row(
    row: dict[str, Any],
    file_idx_map: dict[str, int] | None = None,
    *,
    fallback_slot: float | None = None,
    fallback_sym: int | None = None,
) -> tuple[list[Any] | None, list[int] | None]:
    """从单行字典提取 `(csv_time_8tuple, pointer_5tuple)`，与 `chart_custom.py:342-397` 严格同构。

    - `csv_time_8tuple`: `[uwDate, uwTime, frmNum, subFrmNum, slotVal, slotCol, symVal, symCol]`（全空返回 `None`）
    - `pointer_5tuple`: `[record_id, file_idx, file_row_id, radio_slot, sym_idx]`（`record_id` 与 `file_row_id` 均缺返回 `None`）
    """
    raw_date = _resolve_row_col(row, "uwDate")
    date_s = str(raw_date).strip() if raw_date is not None and str(raw_date).strip() else None
    raw_time = _resolve_row_col(row, "uwTime")
    time_s = str(raw_time).strip() if raw_time is not None and str(raw_time).strip() else None

    frm_f, _ = _parse_finite_number(_resolve_row_col(row, "frmNum"))
    frm_i = int(round(frm_f)) if frm_f is not None else None

    subf_f, _ = _parse_finite_number(_resolve_row_col(row, "subFrmNum"))
    subf_i = int(round(subf_f)) if subf_f is not None else None

    slot_val: int | None = None
    slot_col: str | None = None
    for sc in ("slotId", "slotNo", "slotIdx"):
        sf, _ = _parse_finite_number(_resolve_row_col(row, sc))
        if sf is not None:
            slot_val = int(round(sf))
            slot_col = sc
            break

    sym_val: int | None = None
    sym_col: str | None = None
    for syc in ("ueSymPos", "symIdx"):
        syf, _ = _parse_finite_number(_resolve_row_col(row, syc))
        if syf is not None:
            sym_val = int(round(syf))
            sym_col = syc
            break

    csv_time: list[Any] | None
    if all(v is None for v in (date_s, time_s, frm_i, subf_i, slot_val)):
        csv_time = None
    else:
        csv_time = [date_s, time_s, frm_i, subf_i, slot_val, slot_col, sym_val, sym_col]

    rec_f, _ = _parse_finite_number(_resolve_row_col(row, "record_id"))
    rid_f, _ = _parse_finite_number(_resolve_row_col(row, "file_row_id"))
    if rec_f is None and rid_f is None:
        return csv_time, None

    rec_i = int(round(rec_f)) if rec_f is not None else -1
    rid_i = int(round(rid_f)) if rid_f is not None else -1
    raw_fid = _resolve_row_col(row, "file_id")
    fid_s = str(raw_fid).strip() if raw_fid is not None and str(raw_fid).strip() else ""
    if fid_s and file_idx_map is not None:
        f_idx = file_idx_map.setdefault(fid_s, len(file_idx_map))
    else:
        f_idx = 0

    rs_f, _ = _parse_finite_number(_resolve_row_col(row, "radio_slot"))
    if rs_f is not None:
        r_slot = int(round(rs_f))
    elif fallback_slot is not None:
        r_slot = int(round(fallback_slot))
    else:
        r_slot = 0

    eff_sym = sym_val if sym_val is not None else (fallback_sym if fallback_sym is not None else 0)
    return csv_time, [rec_i, f_idx, rid_i, r_slot, int(eff_sym)]


def extract_provenance_from_tuple(
    values: Sequence[Any],
    file_idx_map: dict[str, int] | None = None,
    *,
    fallback_slot: float | None = None,
    fallback_sym: int | None = None,
) -> tuple[list[Any] | None, list[int] | None]:
    """从按 `PROVENANCE_COLS` 顺序排列的 SQL 结果切片提取 `(csv_time_8tuple, pointer_5tuple)`。"""
    row_dict = {col: values[i] if i < len(values) else None for i, col in enumerate(PROVENANCE_COLS)}
    return extract_provenance_from_row(
        row_dict,
        file_idx_map,
        fallback_slot=fallback_slot,
        fallback_sym=fallback_sym,
    )


def normalize_series_provenance(
    n_pts: int,
    csv_times: Sequence[Any] | None,
    pointers: Sequence[Any] | None,
) -> tuple[list[Any], list[list[int]]]:
    """将平行 `csv_times` / `pointers` 规范化为可直接写入 `ChartSeriesSpec` 的等长列表（无有效溯源时返回空列表）。"""
    out_ct: list[Any] = []
    if csv_times is not None and len(csv_times) == n_pts and n_pts > 0:
        if any(item is not None for item in csv_times):
            out_ct = list(csv_times)

    out_ptr: list[list[int]] = []
    if pointers is not None and len(pointers) == n_pts and n_pts > 0:
        has_valid_ptr = False
        norm_ptrs: list[list[int]] = []
        for p in pointers:
            if isinstance(p, (list, tuple)) and len(p) >= 3:
                rec_i = int(p[0])
                f_idx = int(p[1])
                rid_i = int(p[2])
                r_slot = int(p[3]) if len(p) > 3 else 0
                sym_i = int(p[4]) if len(p) > 4 else 0
                if rec_i >= 0 or rid_i >= 0:
                    has_valid_ptr = True
                norm_ptrs.append([rec_i, f_idx, rid_i, r_slot, sym_i])
            else:
                norm_ptrs.append(list(NULL_POINTER))
        if has_valid_ptr:
            out_ptr = norm_ptrs

    return out_ct, out_ptr


def downsample_xy_with_provenance(
    xs: Sequence[Any],
    ys: Sequence[float],
    csv_times: Sequence[Any] | None = None,
    pointers: Sequence[Any] | None = None,
    max_points: int = 800,
) -> tuple[list[Any], list[float], list[Any], list[Any]]:
    """保极值包络降采样，将同一组选点下标 `idxs` 同步应用到 `(xs, ys, csv_times, pointers)` 确保 100% 1:1 对齐。"""
    n = min(len(xs), len(ys))
    if n == 0:
        return [], [], [], []

    xs_list = list(xs[:n])
    ys_list = [float(v) for v in ys[:n]]
    has_ct = csv_times is not None and len(csv_times) >= n
    has_ptr = pointers is not None and len(pointers) >= n

    cap = max(1, int(max_points))
    if n <= cap:
        idxs = list(range(n))
    else:
        proxy_pts = [[xs_list[i], ys_list[i]] for i in range(n)]
        idxs, _ = _downsample_xy_minmax_indices(proxy_pts, cap, y_idx=1)

    xs_out = [xs_list[i] for i in idxs]
    ys_out = [ys_list[i] for i in idxs]
    ct_out = [csv_times[i] for i in idxs] if (has_ct and csv_times is not None) else []
    ptr_out = [pointers[i] for i in idxs] if (has_ptr and pointers is not None) else []
    return xs_out, ys_out, ct_out, ptr_out


def resolve_chart_file_map(
    meta: dict[str, Any] | None,
    extra_file_map: dict[Any, Any] | None = None,
    *,
    file_idx_map: dict[str, int] | None = None,
) -> dict[int, str]:
    """统一解析 `ChartSpec.file_map: dict[int, str]`（`file_idx -> 可读 CSV 文件名`）。

    兼容以下输入形态：
    - `meta` 为 `open_session_duckdb` 返回的 `meta` 字典（含 `meta["file_map"]: dict[file_id, basename]`）；
    - `extra_file_map` / `file_idx_map` 为 `dict[file_id, int]`（由 `extract_provenance_from_row` 维护的反向索引表）；
    - `extra_file_map` 为 `dict[int | digit_str, str]`（已索引的 `file_map`）或 `dict[file_id, filename]` 补充映射。
    """
    fid_to_label: dict[str, str] = {}
    idx_to_fid: dict[int, str] = {}

    def _ingest_mapping(src: dict[Any, Any] | None) -> None:
        if not isinstance(src, dict):
            return
        for k, v in src.items():
            if v is None:
                continue
            if isinstance(k, int) and not isinstance(k, bool):
                s_val = str(v).strip()
                if s_val:
                    idx_to_fid[k] = s_val
            elif isinstance(k, str) and k.strip().isdigit() and not isinstance(v, int):
                s_val = str(v).strip()
                if s_val:
                    idx_to_fid[int(k.strip())] = s_val
            elif isinstance(v, int) and not isinstance(v, bool):
                s_key = str(k).strip()
                if s_key:
                    idx_to_fid[v] = s_key
            else:
                s_key = str(k).strip()
                s_val = str(v).strip()
                if s_key and s_val:
                    fid_to_label[s_key] = s_val

    if isinstance(meta, dict):
        if isinstance(meta.get("file_map"), dict):
            _ingest_mapping(meta.get("file_map"))
        if isinstance(meta.get("file_idx_map"), dict):
            _ingest_mapping(meta.get("file_idx_map"))
        if not isinstance(meta.get("file_map"), dict) and not isinstance(meta.get("file_idx_map"), dict):
            # 若调用方直接把 file_idx_map 或 file_map 作为第一参数传入
            if all(
                (isinstance(k, int) or isinstance(v, int) or (isinstance(k, str) and k.strip().isdigit()))
                for k, v in meta.items()
            ) and meta:
                _ingest_mapping(meta)

    _ingest_mapping(extra_file_map)
    _ingest_mapping(file_idx_map)

    if idx_to_fid:
        return {
            idx: fid_to_label.get(fid, fid)
            for idx, fid in sorted(idx_to_fid.items(), key=lambda kv: kv[0])
        }

    if fid_to_label:
        return {idx: label for idx, (_, label) in enumerate(fid_to_label.items())}

    return {}


def build_missing_ycols_error_summary(
    *,
    chart_type: str,
    title: str,
    x_col: str,
    y_cols: list[str],
    missing_y_cols: list[str],
    available_columns: list[str],
    source_mode: str,
    source_artifact_id: str | None,
    row_count: int,
) -> tuple[str, dict[str, Any]]:
    """构造 D8 / L1L2_3 `emit_chart` 缺列可自修结构化错误摘要（不落盘残图，供 Investigator 自主修正列名）。"""
    err_msg = (
        f"emit_chart 请求列 {missing_y_cols} 不在查询结果列中（可用列: {available_columns}），"
        "未落盘残图，请改用真实列名重绘。"
    )
    summary: dict[str, Any] = {
        "error": err_msg,
        "recoverable": True,
        "chart_mode": "custom_echarts",
        "chart_type": chart_type,
        "title": title,
        "x_col": x_col,
        "y_cols": y_cols,
        "rendered_y_cols": [],
        "missing_y_cols": list(missing_y_cols),
        "available_columns": list(available_columns),
        "warnings": [err_msg],
        "meta": {
            "warnings": [err_msg],
            "missing_y_cols": list(missing_y_cols),
            "available_columns": list(available_columns),
        },
        "source_mode": source_mode,
        "source_artifact_id": source_artifact_id,
        "row_count": row_count,
        "empty": True,
        "chart_path": None,
        "chart_spec_path": None,
    }
    return err_msg, summary

