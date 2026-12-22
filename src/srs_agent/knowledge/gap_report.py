"""OPT-11a 活跃未映射字段缺口扫描与 YAML 填空骨架生成器（DuckDB 流式扫描，零 scipy/numpy）。

核心职责：
1. 流式读取一个或多个 CSV / Parquet 文件（或目录），复用 header_norm 动态表头消歧与 TLV 分段追踪；
2. 对照 `field_catalog/{l1_srs,l2_537}/v1.yaml`，自动识别 `UNMAPPED_FIELD` 与未入典列；
3. 自动剔除全空列（non_null_count == 0）与恒定包装头/常数列（distinct_count <= 1）；
4. 按非空率、非常数活跃基数与 tlv_segment 排序，输出 `min / max / non_null_rate / distinct_count`
   与 3 个真实非空样本值（JSON / Markdown）；
5. 支持 `--emit-yaml-skeleton` 一键生成 100% 通过 `validator.py` 静态校验的 YAML 字段模板，
   内嵌附录 A.1 避坑注释（例如 `srsPeriod` 必须标 `physical_role: FREQ_RESOURCE`、严禁标 `TIME_COORD`），
   同时服务专家人工补典（`VERIFIED`）与投产前外部基带 CodeAgent 批处理（`CODE_VERIFIED`）。
"""

from __future__ import annotations

import math
import re
import tempfile
from pathlib import Path
from typing import Any, Sequence

import duckdb
import yaml

from ..data.header_norm import (
    ARRAY_COL_RE,
    detect_csv_source_type,
    detect_encoding_and_header,
    normalize_headers_dynamic,
    sql_ident,
    transcode_to_utf8_if_needed,
)
from .catalog import KnowledgeCatalog

# 系统坐标与 ETL/视图派生元数据列（不属于业务字典缺口）
_SYSTEM_META_COLS_LOWER: frozenset[str] = frozenset(
    {
        "record_id",
        "file_row_id",
        "dataset_id",
        "file_id",
        "domain_id",
        "radio_slot",
        "cell_key",
        "segment_id",
        "flow_status",
        "csv_structure_status",
        "ts_epoch_ms",
        "ts_rel_sec",
        "wall_time_ms",
        "wall_time_hms",
        "radio_time_label",
        "sounding_round_id",
        "slot_in_frame",
        "role_arm",
        "alias_label",
        "ambr",
    }
)

# 附录 A.1 典型高频字段角色建议（仅作注释引导，不擅自写入未核实的 VERIFIED 状态）
_APPENDIX_A1_GUIDANCE: dict[str, str] = {
    "srsperiod": "附录 A.1 强提示：轮发周期配置值请填 physical_role: FREQ_RESOURCE, data_level: resource（切勿填 TIME_COORD，否则会被伴随扫描剔除！）",
    "periodicflg": "附录 A.1 强提示：周期/非周期模式开关若为 RRC/OAM 半静态配置请填 physical_role: FEATURE_SWITCH；若为 L1 自适应输出标志填 FEATURE_FLAG",
    "ueantswitch": "附录 A.1 强提示：终端天线轮发开关/能力请填 physical_role: FEATURE_SWITCH 或 TERMINAL_CAPABILITY, data_level: ue",
    "longperiodflag": "附录 A.1 强提示：长周期模式标志若为半静态配置请填 FEATURE_SWITCH，若为 L1 运行态自适应输出请填 FEATURE_FLAG",
    "portdtx0": "OPT-17 强提示：Port/资源级 DTX 或有效/无效门控状态请填 physical_role: VALIDITY_STATE, data_level: resource, cell_continuity_fill: false",
}

_TLV_NUM_RE = re.compile(r"^tlv(\d+)$", re.IGNORECASE)
_SUPPORTED_SUFFIXES: frozenset[str] = frozenset({".csv", ".parquet"})


def _expand_input_files(input_paths: Sequence[str | Path]) -> list[Path]:
    files: list[Path] = []
    seen: set[Path] = set()
    for raw in input_paths:
        p = Path(raw).expanduser().resolve()
        if not p.exists():
            raise FileNotFoundError(f"输入路径不存在: {raw}")
        if p.is_dir():
            for child in sorted(p.rglob("*")):
                if child.is_file() and child.suffix.lower() in _SUPPORTED_SUFFIXES:
                    if child not in seen:
                        seen.add(child)
                        files.append(child)
        else:
            if p.suffix.lower() not in _SUPPORTED_SUFFIXES:
                raise ValueError(f"仅支持 .csv 或 .parquet 文件，收到: {p}")
            if p not in seen:
                seen.add(p)
                files.append(p)
    if not files:
        raise ValueError("未找到任何可扫描的 CSV 或 Parquet 文件")
    return files


def _infer_tlv_segments_from_raw_headers(raw_headers: list[str], norm_headers: list[str]) -> dict[str, str]:
    """与 header_norm.normalize_headers_dynamic 同步追踪每列所在 tlv_segment（遇 tag 递增）。"""
    tlv_idx = 0
    out: dict[str, str] = {}
    for raw_name, norm_name in zip(raw_headers, norm_headers):
        if str(raw_name or "").strip().lower() == "tag":
            tlv_idx += 1
        out[norm_name] = f"tlv{tlv_idx}"
    return out


def _tlv_sort_key(tlv_seg: str | None) -> tuple[int, str]:
    s = str(tlv_seg or "").strip().lower()
    m = _TLV_NUM_RE.match(s)
    if m:
        return (int(m.group(1)), s)
    return (9999, s or "unknown")


def _build_csv_columns_spec(norm_headers: list[str]) -> str:
    pairs = []
    for col in norm_headers:
        escaped = col.replace("'", "''")
        pairs.append(f"'{escaped}': 'VARCHAR'")
    return "{" + ", ".join(pairs) + "}"


def _infer_catalog_dtype(
    *,
    num_cnt: int,
    non_null_cnt: int,
    non_int_cnt: int,
    num_min: float | None,
    num_max: float | None,
    raw_duckdb_type: str | None = None,
) -> str:
    if non_null_cnt <= 0:
        return "unknown"
    if num_cnt == non_null_cnt and num_min is not None and num_max is not None:
        if non_int_cnt == 0 and math.isfinite(num_min) and math.isfinite(num_max):
            if num_min >= 0:
                if num_max <= 255:
                    return "uint8"
                if num_max <= 65535:
                    return "uint16"
                if num_max <= 4294967295:
                    return "uint32"
                return "uint64"
            if -128 <= num_min and num_max <= 127:
                return "int8"
            if -32768 <= num_min and num_max <= 32767:
                return "int16"
            if -2147483648 <= num_min and num_max <= 2147483647:
                return "int32"
            return "int64"
        return "float32"
    dt_up = str(raw_duckdb_type or "").upper()
    if dt_up in ("BOOLEAN", "BOOL"):
        return "bool"
    if non_null_cnt > 0 and num_cnt == 0:
        return "string"
    return "string"


def _coerce_sample_value(raw_val: Any, *, is_numeric: bool, is_integer: bool) -> Any:
    if raw_val is None:
        return None
    s = str(raw_val).strip()
    if is_numeric:
        try:
            fv = float(s)
            if math.isfinite(fv):
                if is_integer and abs(fv - round(fv)) <= 1e-9:
                    return int(round(fv))
                return round(fv, 6)
        except (TypeError, ValueError):
            pass
    return s


def _yaml_scalar_str(val: Any) -> str:
    if val is None:
        return "null"
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, (int, float)):
        return str(val)
    dumped = yaml.safe_dump(str(val), allow_unicode=True, default_flow_style=True).strip()
    if dumped.endswith("\n..."):
        dumped = dumped[:-4].strip()
    return dumped


def render_yaml_skeleton(report: dict[str, Any]) -> str:
    """生成 100% 通过 validator.py 校验的 YAML 字段填空模板（含附录 A.1 避坑指引注释）。"""
    st = str(report.get("source_type") or "l1_srs").lower()
    active_gaps: list[dict[str, Any]] = list(report.get("active_gaps") or [])

    lines: list[str] = [
        "# =============================================================================",
        f"# BesaMaster v7.2 字段字典缺口 YAML 填空骨架（source_type: {st}）",
        "# 生成工具: srs-agent catalog-gap-report --emit-yaml-skeleton",
        "#",
        "# 【使用说明】",
        "# 1. 专家人工补齐核心列（Phase 1 优先）:",
        "#    - 将 status 改为 VERIFIED（允许 code_ref: null），享受 crystallizer.py 字段级防覆盖硬锁；",
        "#    - 必填非 unknown 的 dtype、data_level 与合法 physical_role；",
        "#    - 人工确认的无效哨兵务必标 source: HUMAN，kind 必须属于:",
        "#      INVALID_INIT | UNMEASURABLE | NOT_APPLICABLE",
        "# 2. 外部基带源码 CodeAgent 批量刷典（Phase 3）:",
        "#    - 将 status 改为 CODE_VERIFIED，强制填写非空 code_ref（如 'srs_proc.c:L120'）；",
        "# 3. 合并进 knowledge_assets/field_catalog/{source_type}/v1.yaml 后务必运行:",
        "#    srs-agent validate",
        "#",
        "# 【附录 A.1 / OPT-17 避坑红线（17 类合法 physical_role · 三级×四类）】",
        "# - 轮发周期配置值（如 srsPeriod）-> physical_role: FREQ_RESOURCE, data_level: resource",
        "#   切勿填为 TIME_COORD（TIME_COORD 会被 catalog.is_non_physical_field() 从伴随扫描剔除！）",
        "# - 三态二分：RRC/OAM 半静态控制开关填 FEATURE_SWITCH；L1 特性生效输出填 FEATURE_FLAG；",
        "#   小区有效态与资源/Port 级 DTX 门控状态（如 resourceDtxStatus）填 VALIDITY_STATE；",
        "# - 滤波 vs 瞬时：用户级凑齐端口重算滤波列填 data_level: ue（空间流填 stream），资源级实时瞬时列填 resource；",
        "# - ETL 派生探测轮次键（如 sounding_round_id）-> physical_role: IDENTITY",
        "# - 17 类合法 physical_role: IDENTITY | TIME_COORD | FREQ_RESOURCE | LAYER_COUNT |",
        "#   TERMINAL_CAPABILITY | SERVING_STATE | SIGNAL_POWER | INTERFERENCE_NOISE | SINR |",
        "#   PROPAGATION_DELAY | CHANNEL_DISPERSION | BF_GAIN | FEATURE_SWITCH | FEATURE_FLAG |",
        "#   VALIDITY_STATE | THRESHOLD | DIAGNOSTIC_ARRAY",
        "# - 合法 data_level: cell | ue | resource | stream | antenna | beam | rb | pdp | record",
        "# =============================================================================",
        "schema_version: field_catalog.v3_1",
        f"source_type: {st}",
        "format_version: v1",
    ]

    scalar_gaps: list[dict[str, Any]] = []
    array_fam_map: dict[str, dict[str, Any]] = {}
    for g in active_gaps:
        fam = g.get("array_family")
        if g.get("section") == "array_families" and fam:
            idx_m = ARRAY_COL_RE.match(str(g.get("column") or ""))
            arr_idx = int(idx_m.group(2)) if idx_m else 0
            prev = array_fam_map.get(str(fam))
            if prev is None:
                entry = dict(g)
                entry["max_observed_index"] = arr_idx
                array_fam_map[str(fam)] = entry
            else:
                prev["max_observed_index"] = max(int(prev.get("max_observed_index", 0)), arr_idx)
        else:
            scalar_gaps.append(g)

    if scalar_gaps:
        lines.append("fields:")
        for g in scalar_gaps:
            col = str(g["column"])
            tlv = str(g.get("tlv_segment") or "unknown")
            inferred_dt = str(g.get("inferred_dtype") or "unknown")
            nn_rate = g.get("non_null_rate")
            dc = g.get("distinct_count")
            mn = g.get("min")
            mx = g.get("max")
            samples = g.get("sample_values") or []
            status_tag = str(g.get("catalog_status") or "UNMAPPED_FIELD")

            lines.append(
                f"  # [{status_tag}] non_null_rate={nn_rate}, distinct={dc}, min={mn}, max={mx}, samples={samples}"
            )
            hint = _APPENDIX_A1_GUIDANCE.get(col.lower())
            if hint:
                lines.append(f"  # {hint}")
            key_repr = _yaml_scalar_str(col) if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", col) else col
            lines.append(f"  {key_repr}:")
            lines.append("    status: UNMAPPED_FIELD        # 人工确认改 VERIFIED；CodeAgent 补齐改 CODE_VERIFIED")
            lines.append(f"    tlv_segment: {_yaml_scalar_str(tlv)}")
            lines.append(f"    dtype: {inferred_dt}")
            lines.append("    physical_role: null           # 改为 VERIFIED/CODE_VERIFIED 时必填 16 类角色之一")
            lines.append("    data_level: unknown           # 改为 VERIFIED/CODE_VERIFIED 时必填 cell/ue/resource/...")
            lines.append("    zh_name: TBD")
            lines.append("    unit: raw                     # 真实物理单位（如 dBm / dB / slot / ms / flag / count / enum）")
            lines.append("    scale: null                   # 定点缩放系数（如 0.01），无需缩放保持 null")
            lines.append(
                f"    notes: {_yaml_scalar_str(f'待补全物理定义（样本范围 {mn}..{mx}，示例 {samples}）')}"
            )
            lines.append("    code_ref: null                # VERIFIED 允许 null；CODE_VERIFIED 必填源码位置")
            lines.append("    sentinels: []                 # 示例: [{value: 65535, kind: INVALID_INIT, source: HUMAN, meaning: 未配置占位}]")
    else:
        lines.append("fields: {}")

    if array_fam_map:
        lines.append("array_families:")
        for fam, g in array_fam_map.items():
            tlv = str(g.get("tlv_segment") or "unknown")
            inferred_dt = str(g.get("inferred_dtype") or "unknown")
            nn_rate = g.get("non_null_rate")
            dc = g.get("distinct_count")
            mn = g.get("min")
            mx = g.get("max")
            samples = g.get("sample_values") or []
            length_est = max(1, int(g.get("max_observed_index", 0)) + 1)
            lines.append(
                f"  # [ARRAY_GAP] non_null_rate={nn_rate}, distinct={dc}, min={mn}, max={mx}, samples={samples}"
            )
            lines.append(f"  {fam}:")
            lines.append("    status: UNMAPPED_FIELD")
            lines.append(f"    tlv_segment: {_yaml_scalar_str(tlv)}")
            lines.append(f"    length: {length_est}")
            lines.append(f"    dtype: {inferred_dt}")
            lines.append("    physical_role: null")
            lines.append("    data_level: unknown")
            lines.append("    zh_name: TBD")
            lines.append("    unit: raw")
            lines.append("    scale: null")
            lines.append(
                f"    notes: {_yaml_scalar_str(f'待补全数组族物理定义（样本范围 {mn}..{mx}，示例 {samples}）')}"
            )
            lines.append("    code_ref: null")
            lines.append("    sentinels: []")

    return "\n".join(lines) + "\n"


def render_gap_report_markdown(report: dict[str, Any]) -> str:
    """渲染活跃未映射字段缺口 Markdown 报告。"""
    st = report.get("source_type", "l1_srs")
    lines = [
        f"# 字段字典活跃缺口报告 (`{st}`)",
        "",
        f"- 扫描文件数: {len(report.get('input_files') or [])}",
        f"- 总行数: {report.get('total_rows', 0)}",
        f"- 扫描总列数: {report.get('total_columns_scanned', 0)}（已核实 VERIFIED={report.get('verified_columns_count', 0)}，CODE_VERIFIED={report.get('code_verified_columns_count', 0)}）",
        f"- 自动剔除: 全空列 {report.get('excluded_all_null_count', 0)} 列，恒定/常数包装头 {report.get('excluded_constant_count', 0)} 列",
        f"- 检出活跃缺口列: {report.get('active_gap_total', 0)} 列（展示 Top-{len(report.get('active_gaps') or [])}）",
        "",
        "| Rank | Column | Status | TLV | Non-Null Rate | Distinct | Min | Max | Inferred Dtype | Samples (3) |",
        "| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- |",
    ]
    for g in report.get("active_gaps") or []:
        samples_s = ", ".join(str(x) for x in (g.get("sample_values") or []))
        lines.append(
            f"| {g['rank']} | `{g['column']}` | {g['catalog_status']} | {g['tlv_segment']} "
            f"| {g['non_null_rate']:.4f} | {g['distinct_count']} | {g['min']} | {g['max']} "
            f"| `{g['inferred_dtype']}` | `{samples_s}` |"
        )
    return "\n".join(lines) + "\n"


def generate_catalog_gap_report(
    input_paths: Sequence[str | Path],
    *,
    assets_root: Path | str,
    source_type: str | None = None,
    top_k: int = 50,
    emit_yaml_skeleton: bool = False,
    threads: int = 2,
    memory_limit: str = "512MB",
) -> dict[str, Any]:
    """使用 DuckDB 流式扫描 CSV / Parquet，输出活跃未映射字段缺口报告与可选 YAML 填空骨架。"""
    files = _expand_input_files(input_paths)
    catalog = KnowledgeCatalog(assets_root)
    top_k_eff = max(1, int(top_k))

    with tempfile.TemporaryDirectory(prefix="srs_gap_report_") as tmp_dir_s:
        tmp_dir = Path(tmp_dir_s)
        con = duckdb.connect(":memory:")
        try:
            con.execute(f"SET threads={max(1, int(threads))};")
            con.execute(f"SET memory_limit='{memory_limit}';")
            short_tmp = str(tmp_dir).replace("\\", "/").replace("'", "''")
            con.execute(f"SET temp_directory='{short_tmp}';")

            select_branches: list[str] = []
            all_cols_order: list[str] = []
            seen_cols: set[str] = set()
            inferred_tlv_by_col: dict[str, str] = {}
            raw_type_by_col: dict[str, str] = {}
            detected_source_types: list[str] = []

            for fpath in files:
                suf = fpath.suffix.lower()
                if suf == ".parquet":
                    pq_sql = str(fpath).replace("\\", "/").replace("'", "''")
                    desc_rows = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq_sql}')").fetchall()
                    f_cols = [str(r[0]) for r in desc_rows]
                    for r in desc_rows:
                        cname = str(r[0])
                        raw_type_by_col.setdefault(cname, str(r[1]).upper())
                        if cname not in seen_cols:
                            seen_cols.add(cname)
                            all_cols_order.append(cname)
                    detected_source_types.append(detect_csv_source_type(f_cols, fpath.name))
                    # 统一转换为 VARCHAR 投影，便于多文件 UNION ALL BY NAME 与统一空串裁剪
                    proj = ", ".join(f"CAST({sql_ident(c)} AS VARCHAR) AS {sql_ident(c)}" for c in f_cols)
                    select_branches.append(f"SELECT {proj} FROM read_parquet('{pq_sql}')")
                else:
                    enc, raw_headers = detect_encoding_and_header(fpath)
                    utf8_path, _ = transcode_to_utf8_if_needed(fpath, enc, tmp_dir / "utf8_stage")
                    norm_headers, _ = normalize_headers_dynamic(raw_headers)
                    tlv_map = _infer_tlv_segments_from_raw_headers(raw_headers, norm_headers)
                    for cname in norm_headers:
                        inferred_tlv_by_col.setdefault(cname, tlv_map.get(cname, "unknown"))
                        raw_type_by_col.setdefault(cname, "VARCHAR")
                        if cname not in seen_cols:
                            seen_cols.add(cname)
                            all_cols_order.append(cname)
                    detected_source_types.append(detect_csv_source_type(norm_headers, fpath.name))
                    csv_sql = str(utf8_path).replace("\\", "/").replace("'", "''")
                    col_spec = _build_csv_columns_spec(norm_headers)
                    read_expr = (
                        f"read_csv('{csv_sql}', header=true, delim=',', "
                        f"columns={col_spec}, auto_detect=false, "
                        f"nullstr='', null_padding=true, strict_mode=false, ignore_errors=true)"
                    )
                    select_branches.append(f"SELECT * FROM {read_expr}")

            eff_source_type = (
                str(source_type).strip().lower()
                if source_type
                else ("l2_537" if all(s == "l2_537" for s in detected_source_types) else "l1_srs")
            )

            union_sql = " UNION ALL BY NAME ".join(select_branches)
            con.execute(f"CREATE TEMP VIEW __gap_src AS {union_sql};")
            total_rows_row = con.execute("SELECT COUNT(*) FROM __gap_src").fetchone()
            total_rows = int(total_rows_row[0] or 0) if total_rows_row else 0

            # 对照 field_catalog 分类已核实列 vs 待分析缺口候选列
            fields_map = catalog.fields_by_source.get(eff_source_type) or {}
            arrays_map = catalog.arrays_by_source.get(eff_source_type) or {}

            verified_cnt = 0
            code_verified_cnt = 0
            gap_candidates: list[dict[str, Any]] = []

            for cname in all_cols_order:
                clow = cname.lower()
                if clow in _SYSTEM_META_COLS_LOWER or clow.endswith("_is_filled"):
                    continue

                meta = catalog.get_field_meta(cname, eff_source_type)
                status = str((meta or {}).get("status") or "").strip().upper()
                if status == "VERIFIED":
                    verified_cnt += 1
                    continue
                if status == "CODE_VERIFIED":
                    code_verified_cnt += 1
                    continue

                arr_m = ARRAY_COL_RE.match(cname)
                arr_base = arr_m.group(1) if arr_m else None
                in_arrays = bool(arr_base and arr_base in arrays_map)
                in_fields = cname in fields_map
                if meta is not None and status == "UNMAPPED_FIELD":
                    cat_status = "UNMAPPED_FIELD"
                    section = "array_families" if (in_arrays and not in_fields) else "fields"
                    tlv_seg = str(meta.get("tlv_segment") or inferred_tlv_by_col.get(cname) or "unknown")
                else:
                    cat_status = "UNCATALOGUED"
                    section = "array_families" if (arr_base is not None) else "fields"
                    tlv_seg = str(inferred_tlv_by_col.get(cname) or "unknown")

                gap_candidates.append(
                    {
                        "column": cname,
                        "catalog_status": cat_status,
                        "section": section,
                        "array_family": arr_base if section == "array_families" else None,
                        "tlv_segment": tlv_seg,
                    }
                )

            excluded_all_null = 0
            excluded_constant = 0
            active_gaps: list[dict[str, Any]] = []

            # Pass 1: 分块流式计算每个候选列的非空数、唯一值数、数值 min/max、字符串 min/max 与整数判定
            chunk_size = 40
            for ci in range(0, len(gap_candidates), chunk_size):
                chunk = gap_candidates[ci : ci + chunk_size]
                exprs: list[str] = []
                for idx_c, item in enumerate(chunk):
                    q = sql_ident(item["column"])
                    v_expr = f"NULLIF(TRIM({q}), '')"
                    d_expr = f"TRY_CAST({v_expr} AS DOUBLE)"
                    exprs.extend(
                        [
                            f"COUNT({v_expr}) AS nn_{idx_c}",
                            f"COUNT(DISTINCT {v_expr}) AS dc_{idx_c}",
                            f"COUNT({d_expr}) AS nc_{idx_c}",
                            f"MIN({d_expr}) AS nmin_{idx_c}",
                            f"MAX({d_expr}) AS nmax_{idx_c}",
                            f"MIN({v_expr}) AS smin_{idx_c}",
                            f"MAX({v_expr}) AS smax_{idx_c}",
                            f"COUNT(*) FILTER (WHERE {d_expr} IS NOT NULL AND {d_expr} != FLOOR({d_expr})) AS nonint_{idx_c}",
                        ]
                    )
                row = con.execute(f"SELECT {', '.join(exprs)} FROM __gap_src").fetchone()
                if not row:
                    continue
                for idx_c, item in enumerate(chunk):
                    off = idx_c * 8
                    nn = int(row[off] or 0)
                    dc = int(row[off + 1] or 0)
                    nc = int(row[off + 2] or 0)
                    nmin_raw = row[off + 3]
                    nmax_raw = row[off + 4]
                    smin_raw = row[off + 5]
                    smax_raw = row[off + 6]
                    nonint = int(row[off + 7] or 0)

                    if nn <= 0:
                        excluded_all_null += 1
                        continue
                    if dc <= 1:
                        excluded_constant += 1
                        continue

                    nmin_f = float(nmin_raw) if (nmin_raw is not None and math.isfinite(float(nmin_raw))) else None
                    nmax_f = float(nmax_raw) if (nmax_raw is not None and math.isfinite(float(nmax_raw))) else None
                    is_all_num = bool(nc == nn and nmin_f is not None and nmax_f is not None)
                    is_all_int = bool(is_all_num and nonint == 0)

                    inferred_dt = _infer_catalog_dtype(
                        num_cnt=nc,
                        non_null_cnt=nn,
                        non_int_cnt=nonint,
                        num_min=nmin_f,
                        num_max=nmax_f,
                        raw_duckdb_type=raw_type_by_col.get(item["column"]),
                    )
                    if is_all_int and nmin_f is not None and nmax_f is not None:
                        min_val: Any = int(round(nmin_f))
                        max_val: Any = int(round(nmax_f))
                    elif is_all_num and nmin_f is not None and nmax_f is not None:
                        min_val = round(nmin_f, 6)
                        max_val = round(nmax_f, 6)
                    else:
                        min_val = str(smin_raw) if smin_raw is not None else None
                        max_val = str(smax_raw) if smax_raw is not None else None

                    non_null_rate = round(nn / float(total_rows), 4) if total_rows > 0 else 0.0
                    active_gaps.append(
                        {
                            "column": item["column"],
                            "catalog_status": item["catalog_status"],
                            "section": item["section"],
                            "array_family": item["array_family"],
                            "tlv_segment": item["tlv_segment"],
                            "non_null_count": nn,
                            "non_null_rate": non_null_rate,
                            "distinct_count": dc,
                            "min": min_val,
                            "max": max_val,
                            "inferred_dtype": inferred_dt,
                            "_is_numeric": is_all_num,
                            "_is_integer": is_all_int,
                            "sample_values": [],
                        }
                    )

            # 按非空率降序 -> 活跃基数降序 -> tlv_segment 升序 -> 列名排序
            active_gaps.sort(
                key=lambda x: (
                    -float(x["non_null_rate"]),
                    -int(x["distinct_count"]),
                    _tlv_sort_key(x["tlv_segment"]),
                    str(x["column"]).lower(),
                )
            )
            active_gap_total = len(active_gaps)
            top_gaps = active_gaps[:top_k_eff]

            # Pass 2: 为 Top-K 活跃缺口列抽取 3 个真实非空样本值（O(1) 内存流式 LIMIT 3）
            for rank_i, g in enumerate(top_gaps, start=1):
                q = sql_ident(g["column"])
                v_expr = f"NULLIF(TRIM({q}), '')"
                s_rows = con.execute(
                    f"SELECT DISTINCT {v_expr} AS v FROM __gap_src WHERE {v_expr} IS NOT NULL LIMIT 3"
                ).fetchall()
                g["sample_values"] = [
                    _coerce_sample_value(r[0], is_numeric=bool(g["_is_numeric"]), is_integer=bool(g["_is_integer"]))
                    for r in s_rows
                    if r and r[0] is not None
                ]
                g["rank"] = rank_i
                g.pop("_is_numeric", None)
                g.pop("_is_integer", None)

            report: dict[str, Any] = {
                "source_type": eff_source_type,
                "input_files": [str(p) for p in files],
                "total_rows": total_rows,
                "total_columns_scanned": len(all_cols_order),
                "verified_columns_count": verified_cnt,
                "code_verified_columns_count": code_verified_cnt,
                "excluded_all_null_count": excluded_all_null,
                "excluded_constant_count": excluded_constant,
                "active_gap_total": active_gap_total,
                "top_k": top_k_eff,
                "active_gaps": top_gaps,
            }
            if emit_yaml_skeleton:
                report["yaml_skeleton"] = render_yaml_skeleton(report)
            return report
        finally:
            con.close()


__all__ = [
    "generate_catalog_gap_report",
    "render_gap_report_markdown",
    "render_yaml_skeleton",
]
