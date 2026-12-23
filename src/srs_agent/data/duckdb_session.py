"""每次查询按需初始化的 `:memory:` DuckDB 临时安全视图（Windows 零锁 + 多 Session 零串扰）。

Wave 1 Layer 0 确定性多物理粒度底座：
1. 标准时间坐标四元组：`ts_epoch_ms`、`ts_rel_sec`、`wall_time_hms` (`HH:MM:SS`)、`radio_time_label`；
2. `v1.yaml` 哨兵优先 + 定点 `scale/offset` 自动换算（含 `main_flat` 与 `v_l1_srs_arrays` `list_transform`，防二次缩放）；
3. 残余 `UNMAPPED_FIELD` `>=16-bit` 硬件极值自动哨兵启发式掩码（严格排除 `-1` 与 `255`）；
4. 多物理粒度防稀释视图家族：`v_l1_ue_sounding_round`、`v_l1_srs_resource` / `v_l1_srs_valid`、
   `v_l1_timefreq_ni`、`v_l1_srs_raw`、`v_l1_srs_arrays`、`v_l2_537_tti` / `v_l2_537_valid`、`v_segment_window`。
"""

from __future__ import annotations

import hashlib
import math
import os
import re
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import duckdb

from ..schemas import ScopeFilter, SessionDatasetMount
from .header_norm import sql_ident
from .metadata_db import MetadataDB
from .time_align import build_time_quadruple_cte_sql

# 进程内轻量 Schema / 图像缓存
_SCHEMA_CACHE: dict[str, list[str]] = {}
_SCHEMA_TYPES_CACHE: dict[str, list[tuple[str, str]]] = {}
_AUTO_SENTINEL_CACHE: dict[str, dict[str, dict[str, Any]]] = {}
_ACTIVE_VEC_DIMS_CACHE: dict[str, dict[str, int]] = {}
_DEFAULT_CATALOG: Any | None = None
_DEFAULT_CATALOG_LOADED: bool = False

_ARRAY_IDX_RE = re.compile(r"^(.+)\[(\d+)\]$")
_TLV_LEN_RE = re.compile(r"^tlv\d+_.*len$", re.IGNORECASE)

# 仅兜底 >=16-bit C 定点边界极值，严禁包含 -1 或 255
_AUTO_SENTINEL_CANDIDATES: tuple[int, ...] = (32767, -32768, 65535, 2147483647, 4294967295)

_AUTO_SENTINEL_SKIP_COLS_LOWER: frozenset[str] = frozenset(
    {
        "record_id",
        "dataset_id",
        "file_id",
        "file_row_id",
        "domain_id",
        "radio_slot",
        "cell_key",
        "segment_id",
        "sounding_round_id",
        "scs_khz",
        "slot_in_frame",
        "csv_structure_status",
        "flow_status",
        "crnti",
        "logiccellid",
        "l2phycellinst",
        "frmnum",
        "subfrmnum",
        "slotid",
        "slotno",
        "slotidx",
        "tti",
        "uwtticnt1",
        "uwdate",
        "uwtime",
        "resourceid",
        "symidx",
        "ktcidx",
        "combidx",
        "bwpid",
        "compflag",
        "ambr",
    }
)

_NUMERIC_TYPE_TOKENS: tuple[str, ...] = (
    "INT",
    "DOUBLE",
    "FLOAT",
    "REAL",
    "DECIMAL",
    "NUMERIC",
)

_TRACKED_VECTOR_FAMILIES: tuple[str, ...] = (
    "instBfSinrGain",
    "postSinrPerUe",
    "portFreqRsrpUser",
    "cheReliaRho",
)

_TIME_QUAD_COLS: tuple[str, ...] = (
    "ts_epoch_ms",
    "ts_rel_sec",
    "wall_time_hms",
    "radio_time_label",
)

_TIME_QUAD_COLS_SET: frozenset[str] = frozenset(_TIME_QUAD_COLS)

_L1_STREAM_SPREAD_COLS: tuple[str, ...] = (
    "bfgain_stream_spread_db",
    "bfgain_min_stream_val",
)

_L2_DERIVED_COLS: tuple[str, ...] = (
    "tb_total_bytes",
    "se_byte_per_rb",
    "bler_pct",
)


def _get_default_catalog() -> Any | None:
    """按需懒加载默认 KnowledgeCatalog（供未显式传入 catalog 的调用方自动消费 v1.yaml）。"""
    global _DEFAULT_CATALOG, _DEFAULT_CATALOG_LOADED
    if _DEFAULT_CATALOG_LOADED:
        return _DEFAULT_CATALOG
    _DEFAULT_CATALOG_LOADED = True
    try:
        from ..knowledge.catalog import KnowledgeCatalog

        candidates = [
            Path(__file__).resolve().parents[3] / "knowledge_assets",
            Path.cwd() / "knowledge_assets",
        ]
        for cand in candidates:
            if (cand / "field_catalog").is_dir():
                _DEFAULT_CATALOG = KnowledgeCatalog(cand)
                break
    except Exception:
        _DEFAULT_CATALOG = None
    return _DEFAULT_CATALOG


def _paths_cache_key(paths: list[str]) -> str:
    parts: list[str] = []
    for p in sorted(paths):
        try:
            st = os.stat(p)
            parts.append(f"{p}:{st.st_size}:{st.st_mtime_ns}")
        except OSError:
            parts.append(p)
    return hashlib.sha1("|".join(parts).encode("utf-8")).hexdigest()[:16]


def _parquet_list_sql(paths: list[str]) -> str:
    escaped = ["'" + p.replace("\\", "/").replace("'", "''") + "'" for p in paths]
    return "[" + ", ".join(escaped) + "]"


def _get_unified_schema(con: duckdb.DuckDBPyConnection, parquet_paths: list[str]) -> list[tuple[str, str]]:
    key = _paths_cache_key(parquet_paths)
    cached = _SCHEMA_TYPES_CACHE.get(key)
    if cached is not None:
        return cached
    plist = _parquet_list_sql(parquet_paths)
    rows = con.execute(
        f"DESCRIBE SELECT * FROM read_parquet({plist}, union_by_name=true) LIMIT 0"
    ).fetchall()
    schema = [(str(r[0]), str(r[1])) for r in rows]
    _SCHEMA_TYPES_CACHE[key] = schema
    _SCHEMA_CACHE[key] = [c for c, _ in schema]
    return schema


def _get_unified_columns(con: duckdb.DuckDBPyConnection, parquet_paths: list[str]) -> list[str]:
    key = _paths_cache_key(parquet_paths)
    cached = _SCHEMA_CACHE.get(key)
    if cached is not None:
        return cached
    schema = _get_unified_schema(con, parquet_paths)
    return [c for c, _ in schema]


def _is_numeric_duckdb_type(dtype_str: str) -> bool:
    u = str(dtype_str or "").upper()
    if "[]" in u or "LIST" in u or "STRUCT" in u or "MAP" in u:
        return False
    return any(tok in u for tok in _NUMERIC_TYPE_TOKENS)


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


def _format_sql_literal_list(vals: list[Any]) -> str:
    return ", ".join(
        ("'" + str(v).replace("'", "''") + "'") if isinstance(v, str) else str(v)
        for v in vals
    )


def _build_col_projection_expr(
    col: str,
    *,
    sentinels: list[Any] | None = None,
    scale_offset: tuple[float, float, str] | tuple[float, float] | None = None,
    src_alias: str = "src",
) -> str:
    """生成单列“先哨兵掩码 -> 再定点 scale/offset 物理换算（含防二次缩放幂等护栏）”SQL 表达式（不含 AS 别名）。"""
    ref = f"{src_alias}.{sql_ident(col)}"
    s_vals = list(sentinels or [])
    has_sent = bool(s_vals)
    lit_list = _format_sql_literal_list(s_vals) if has_sent else ""

    scale = 1.0
    offset = 0.0
    need_scale = False
    if scale_offset is not None:
        scale = float(scale_offset[0])
        offset = float(scale_offset[1]) if len(scale_offset) >= 2 else 0.0
        need_scale = abs(scale - 1.0) > 1e-12 or abs(offset) > 1e-12

    if not need_scale:
        if has_sent:
            return f"CASE WHEN {ref} IN ({lit_list}) THEN NULL ELSE {ref} END"
        return ref

    dbl_ref = f"TRY_CAST({ref} AS DOUBLE)"
    scaled_expr = f"({dbl_ref} + {offset!r}) * {scale!r}" if abs(offset) > 1e-12 else f"({dbl_ref} * {scale!r})"
    idempotent_guard = abs(scale) < 1e-3 and abs(offset) <= 1e-12

    clauses: list[str] = []
    if has_sent:
        clauses.append(f"WHEN {ref} IN ({lit_list}) THEN NULL")
    clauses.append(f"WHEN {dbl_ref} IS NULL THEN NULL")
    if idempotent_guard:
        clauses.append(f"WHEN ABS({dbl_ref}) <= 1.0 THEN {dbl_ref}")
    clauses.append(f"ELSE {scaled_expr}")
    return "CASE " + " ".join(clauses) + " END"


def _get_catalog_sentinels_safe(
    cat: Any | None,
    source_type: str,
    *,
    include_array_families: bool = True,
) -> dict[str, list[Any]]:
    if cat is None or not hasattr(cat, "get_sentinels_map"):
        return {}
    try:
        return dict(
            cat.get_sentinels_map(
                source_type,
                trust_code_agent=True,
                include_array_families=include_array_families,
            )
            or {}
        )
    except TypeError:
        try:
            return dict(cat.get_sentinels_map(source_type) or {})
        except Exception:
            return {}
    except Exception:
        return {}


def _get_catalog_col_scale_safe(
    cat: Any | None,
    col_name: str,
    source_type: str,
) -> tuple[float, float, str] | None:
    if cat is None:
        return None
    fn = getattr(cat, "get_column_scale_offset", None)
    if callable(fn):
        try:
            res = fn(col_name, source_type)
            if res is not None:
                return (float(res[0]), float(res[1]), str(res[2] or ""))
            return None
        except Exception:
            return None
    fn_map = getattr(cat, "get_scale_offset_map", None)
    if callable(fn_map):
        try:
            smap = fn_map(source_type, include_array_families=True) or {}
            base = re.sub(r"\[\d+\]$", "", col_name)
            hit = smap.get(col_name) or smap.get(base)
            if hit is not None:
                return (float(hit[0]), float(hit[1]), str(hit[2] or "") if len(hit) > 2 else "")
        except Exception:
            return None
    return None


def _get_catalog_field_status_safe(cat: Any | None, col_name: str, source_type: str = "l1_srs") -> str:
    if cat is None:
        return "UNMAPPED_FIELD"
    fn = getattr(cat, "get_field_status", None)
    if callable(fn):
        try:
            return str(fn(col_name, source_type) or "UNMAPPED_FIELD").upper()
        except Exception:
            pass
    fn_meta = getattr(cat, "get_field_meta", None)
    if callable(fn_meta):
        try:
            meta = fn_meta(col_name, source_type)
            if isinstance(meta, dict):
                return str(meta.get("status") or "UNMAPPED_FIELD").upper()
        except Exception:
            pass
    return "UNMAPPED_FIELD"


def _resolve_sentinels_and_scales(
    cols: list[str],
    *,
    source_type: str,
    catalog: Any | None,
    catalog_sentinels: dict[str, list[int | float]] | None,
    scale_offset_map: dict[str, tuple[float, float] | tuple[float, float, str]] | None,
    scope: ScopeFilter | None,
) -> tuple[dict[str, list[Any]], dict[str, tuple[float, float, str]], dict[str, list[Any]]]:
    """合并字典哨兵（含 CODE_AGENT 与 array_families）、会话排除值与定点 scale/offset 映射。"""
    eff_catalog = catalog if catalog is not None else _get_default_catalog()

    # 1) 哨兵字典：显式传 catalog 时优先从 catalog 读取并叠加 catalog_sentinels；未传 catalog 时尊重显式 catalog_sentinels 并补全 array_families
    raw_sent_map: dict[str, list[Any]] = {}
    if catalog is not None:
        raw_sent_map = _get_catalog_sentinels_safe(catalog, source_type, include_array_families=True)
    elif catalog_sentinels is None and eff_catalog is not None:
        raw_sent_map = _get_catalog_sentinels_safe(eff_catalog, source_type, include_array_families=True)
    elif eff_catalog is not None:
        # 仅补充 array_families 级哨兵，避免丢失调用方未传 include_array_families 的数组族配置
        arr_fams = (getattr(eff_catalog, "arrays_by_source", {}) or {}).get(source_type.lower()) or {}
        if arr_fams:
            all_cat_sent = _get_catalog_sentinels_safe(eff_catalog, source_type, include_array_families=True)
            for fam_name in arr_fams:
                if fam_name in all_cat_sent:
                    raw_sent_map[fam_name] = list(all_cat_sent[fam_name])

    if catalog_sentinels:
        for k, vals in catalog_sentinels.items():
            if not vals:
                continue
            merged = list(raw_sent_map.get(k, []))
            for v in vals:
                if v not in merged:
                    merged.append(v)
            raw_sent_map[k] = merged

    col_sentinels: dict[str, list[Any]] = {}
    for c in cols:
        vals: list[Any] = []
        if c in raw_sent_map:
            vals.extend(raw_sent_map[c])
        m_arr = _ARRAY_IDX_RE.match(c)
        if m_arr:
            fam = m_arr.group(1)
            if fam in raw_sent_map:
                for v in raw_sent_map[fam]:
                    if v not in vals:
                        vals.append(v)
        if vals:
            col_sentinels[c] = vals

    if scope and scope.exclude_values:
        cols_set = set(cols)
        for col, vals in scope.exclude_values.items():
            if col in cols_set and vals:
                merged = list(col_sentinels.get(col, []))
                for v in vals:
                    if v not in merged:
                        merged.append(v)
                col_sentinels[col] = merged

    # 2) Scale / Offset 映射（一次性获取 catalog 缩放字典，避免 4,000 列逐列正则扫描）
    explicit_scale_norm: dict[str, tuple[float, float, str]] = {}
    if scale_offset_map:
        for k, v in scale_offset_map.items():
            if isinstance(v, (tuple, list)) and len(v) >= 2:
                sc = float(v[0])
                off = float(v[1])
                unit = str(v[2] or "") if len(v) >= 3 else ""
                if abs(sc - 1.0) > 1e-12 or abs(off) > 1e-12:
                    explicit_scale_norm[k] = (sc, off, unit)

    cat_scale_map: dict[str, tuple[float, float, str]] = {}
    if eff_catalog is not None:
        fn_map = getattr(eff_catalog, "get_scale_offset_map", None)
        if callable(fn_map):
            try:
                for k, v in (fn_map(source_type, include_array_families=True) or {}).items():
                    if isinstance(v, (tuple, list)) and len(v) >= 2:
                        sc = float(v[0])
                        off = float(v[1])
                        unit = str(v[2] or "") if len(v) >= 3 else ""
                        if abs(sc - 1.0) > 1e-12 or abs(off) > 1e-12:
                            cat_scale_map[k] = (sc, off, unit)
            except Exception:
                cat_scale_map = {}

    col_scales: dict[str, tuple[float, float, str]] = {}
    if explicit_scale_norm or cat_scale_map:
        for c in cols:
            hit = explicit_scale_norm.get(c)
            base: str | None = None
            if hit is None and "[" in c:
                m_arr = _ARRAY_IDX_RE.match(c)
                if m_arr:
                    base = m_arr.group(1)
                    hit = explicit_scale_norm.get(base)
            if hit is None and cat_scale_map:
                hit = cat_scale_map.get(c)
                if hit is None and base is not None:
                    hit = cat_scale_map.get(base)
                if hit is None and c.lower().startswith("tlv"):
                    hit = _get_catalog_col_scale_safe(eff_catalog, c, source_type)
            if hit is not None and (abs(hit[0] - 1.0) > 1e-12 or abs(hit[1]) > 1e-12):
                col_scales[c] = hit

    return col_sentinels, col_scales, raw_sent_map


_AUTO_SENTINEL_SKIP_ROLES: frozenset[str] = frozenset(
    {
        "IDENTITY",
        "TIME_COORD",
        "FEATURE_SWITCH",
        "FEATURE_FLAG",
        "VALIDITY_STATE",
        "FREQ_RESOURCE",
        "LAYER_COUNT",
        "COUNT_ENUM",
        "STATE_FLAG",
    }
)


def _detect_unmapped_auto_sentinels(
    con: duckdb.DuckDBPyConnection,
    l1_main_paths: list[str],
    schema: list[tuple[str, str]],
    *,
    read_src_sql: str,
    existing_sentinels: dict[str, list[Any]],
    catalog: Any | None,
    cancel_token: Any | None = None,
) -> dict[str, dict[str, Any]]:
    """对 UNMAPPED_FIELD 残余列（以及尚未声明哨兵的空 sentinels 物理列）执行 >=16-bit 硬件边界极值补漏探测（绝不触碰 CODE_VERIFIED 或已声明显式哨兵的列，绝不误杀 -1 或 255）。"""
    eff_catalog = catalog if catalog is not None else _get_default_catalog()
    cols_set = {c for c, _ in schema}
    fields_map: dict[str, Any] = {}
    arrays_map: dict[str, Any] = {}
    if eff_catalog is not None:
        fields_map = (getattr(eff_catalog, "fields_by_source", {}) or {}).get("l1_srs") or {}
        arrays_map = (getattr(eff_catalog, "arrays_by_source", {}) or {}).get("l1_srs") or {}

    candidate_cols: list[str] = []
    unchecked_by_col: dict[str, list[int]] = {}
    existing_floats_by_col: dict[str, set[float]] = {}

    for col, dtype in schema:
        if not _is_numeric_duckdb_type(dtype):
            continue
        c_low = col.lower()
        if c_low in _AUTO_SENTINEL_SKIP_COLS_LOWER or c_low.endswith("_is_filled") or _TLV_LEN_RE.match(col):
            continue
        ex_set: set[float] = set()
        for sv in existing_sentinels.get(col) or []:
            if isinstance(sv, (int, float)) and math.isfinite(float(sv)):
                ex_set.add(float(sv))
        if eff_catalog is not None:
            meta_f = fields_map.get(col)
            if meta_f is None and "[" in col:
                m_a = _ARRAY_IDX_RE.match(col)
                if m_a:
                    bname = m_a.group(1)
                    meta_f = fields_map.get(bname) or arrays_map.get(bname)
            if isinstance(meta_f, dict):
                role = str(meta_f.get("physical_role") or "").upper()
                notes = str(meta_f.get("notes") or "").upper()
                if "[NON_PHYSICAL_METADATA" in notes or role in _AUTO_SENTINEL_SKIP_ROLES:
                    continue
                status = str(meta_f.get("status") or "").strip().upper()
                # CODE_VERIFIED 列已由源码核实哨兵边界，严禁启发式覆写；
                # VERIFIED 且已显式声明 sentinels 的列亦跳过，仅保留 UNMAPPED_FIELD 与 sentinels 为空的残余补漏。
                if status == "CODE_VERIFIED":
                    continue
                declared_s = meta_f.get("sentinels") or []
                if status != "UNMAPPED_FIELD" and (bool(declared_s) or bool(ex_set)):
                    continue
        unchecked = [s for s in _AUTO_SENTINEL_CANDIDATES if float(s) not in ex_set]
        if not unchecked:
            continue
        candidate_cols.append(col)
        unchecked_by_col[col] = unchecked
        existing_floats_by_col[col] = ex_set

    if not candidate_cols:
        return {}

    ex_sig = "|".join(
        f"{c}:{sorted(existing_floats_by_col[c])}"
        for c in sorted(candidate_cols)
        if existing_floats_by_col[c]
    )
    cache_key = hashlib.sha1(
        (_paths_cache_key(l1_main_paths) + "|" + ",".join(sorted(candidate_cols)) + "|" + ex_sig).encode("utf-8")
    ).hexdigest()[:20]
    cached = _AUTO_SENTINEL_CACHE.get(cache_key)
    if cached is not None:
        return {k: dict(v) for k, v in cached.items()}

    # Phase 1: 利用 Parquet RowGroup Metadata 零数据页 I/O 预筛（过滤掉绝不可能命中 >=16-bit 极值的列）
    plist = _parquet_list_sql(l1_main_paths)
    suspect_cols: list[str] = list(candidate_cols)
    try:
        meta_rows = con.execute(
            f"""
            SELECT path_in_schema, stats_min_value, stats_max_value
            FROM parquet_metadata({plist})
            """
        ).fetchall()
        col_bounds: dict[str, list[float]] = {}
        for path_name, smin, smax in meta_rows:
            cname = str(path_name or "")
            if cname not in cols_set:
                continue
            try:
                if smin is not None and str(smin).strip() != "":
                    v_min = float(smin)
                    if math.isfinite(v_min):
                        b = col_bounds.get(cname)
                        if b is None:
                            col_bounds[cname] = [v_min, v_min]
                        else:
                            b[0] = min(b[0], v_min)
                if smax is not None and str(smax).strip() != "":
                    v_max = float(smax)
                    if math.isfinite(v_max):
                        b = col_bounds.get(cname)
                        if b is None:
                            col_bounds[cname] = [v_max, v_max]
                        else:
                            b[1] = max(b[1], v_max)
            except (ValueError, TypeError):
                continue

        filtered: list[str] = []
        for col in candidate_cols:
            b = col_bounds.get(col)
            if b is None:
                filtered.append(col)
                continue
            lo, hi = b[0], b[1]
            if lo == hi:
                continue
            if hi >= 32767.0 or lo <= -32768.0:
                filtered.append(col)
        suspect_cols = filtered
    except Exception as exc:
        if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
            raise
        suspect_cols = list(candidate_cols)

    if not suspect_cols:
        _AUTO_SENTINEL_CACHE[cache_key] = {}
        return {}

    # Phase 2: 仅对命中边界候选的极少量列执行精确单趟统计
    where_valid = "WHERE flow_status = 'VALID_FLOW'" if "flow_status" in cols_set else ""
    detected: dict[str, dict[str, Any]] = {}
    chunk_size = 48

    for i in range(0, len(suspect_cols), chunk_size):
        if cancel_token is not None:
            cancel_token.check()
        chunk = suspect_cols[i : i + chunk_size]
        exprs: list[str] = []
        for col in chunk:
            q = sql_ident(col)
            dq = f"TRY_CAST({q} AS DOUBLE)"
            excl_vals = sorted(set(float(v) for v in _AUTO_SENTINEL_CANDIDATES) | existing_floats_by_col.get(col, set()))
            excl_sql = ", ".join(repr(v) for v in excl_vals)
            exprs.append(f"COUNT({dq})")
            for s in _AUTO_SENTINEL_CANDIDATES:
                exprs.append(f"SUM(CASE WHEN {dq} = {float(s)!r} THEN 1 ELSE 0 END)")
            exprs.append(f"COUNT(CASE WHEN {dq} IS NOT NULL AND {dq} NOT IN ({excl_sql}) THEN 1 END)")
            exprs.append(
                f"QUANTILE_CONT(CASE WHEN {dq} IS NOT NULL AND {dq} NOT IN ({excl_sql}) THEN ABS({dq}) END, 0.99)"
            )
            exprs.append(f"MIN(CASE WHEN {dq} IS NOT NULL AND {dq} NOT IN ({excl_sql}) THEN {dq} END)")
            exprs.append(f"MAX(CASE WHEN {dq} IS NOT NULL AND {dq} NOT IN ({excl_sql}) THEN {dq} END)")

        try:
            row = con.execute(f"SELECT {', '.join(exprs)} FROM {read_src_sql} {where_valid}").fetchone()
        except Exception as exc:
            if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
                raise
            continue
        if not row:
            continue

        stride = 1 + len(_AUTO_SENTINEL_CANDIDATES) + 4
        for idx_c, col in enumerate(chunk):
            base = idx_c * stride
            total_nn = int(row[base] or 0)
            if total_nn <= 1:
                continue
            cand_hits = [int(row[base + 1 + j] or 0) for j in range(len(_AUTO_SENTINEL_CANDIDATES))]
            clean_cnt = int(row[base + 1 + len(_AUTO_SENTINEL_CANDIDATES)] or 0)
            p99_clean = row[base + 2 + len(_AUTO_SENTINEL_CANDIDATES)]
            if clean_cnt <= 0 or p99_clean is None:
                continue
            try:
                p99_val = float(p99_clean)
            except (ValueError, TypeError):
                continue
            if not math.isfinite(p99_val):
                continue

            threshold = max(1000.0, 10.0 * abs(p99_val))
            allowed_new = set(unchecked_by_col.get(col) or [])
            hit_sentinels: list[int] = []
            hit_total = 0
            for s_val, h_cnt in zip(_AUTO_SENTINEL_CANDIDATES, cand_hits):
                if s_val in allowed_new and h_cnt > 0 and abs(float(s_val)) >= threshold:
                    hit_sentinels.append(s_val)
                    hit_total += h_cnt

            if hit_sentinels and hit_total < total_nn:
                detected[col] = {
                    "sentinels": hit_sentinels,
                    "ratio_pct": round(hit_total / total_nn * 100.0, 2),
                }

    _AUTO_SENTINEL_CACHE[cache_key] = {k: dict(v) for k, v in detected.items()}
    return detected


def _detect_active_vector_dims(
    con: duckdb.DuckDBPyConnection,
    l1_main_paths: list[str],
    cols: list[str],
    *,
    read_src_sql: str,
    merged_sentinels: dict[str, list[Any]],
    l1_arr_paths: list[str] | None = None,
    cancel_token: Any | None = None,
) -> tuple[dict[str, int], list[str]]:
    """探测 instBfSinrGain / postSinrPerUe / portFreqRsrpUser / cheReliaRho 的真实活跃空间流维数 K。"""
    cols_set = set(cols)
    fam_cols: dict[str, list[tuple[int, str]]] = {f: [] for f in _TRACKED_VECTOR_FAMILIES}
    for c in cols:
        m = _ARRAY_IDX_RE.match(c)
        if m and m.group(1) in fam_cols:
            fam_cols[m.group(1)].append((int(m.group(2)), c))
    for f in fam_cols:
        fam_cols[f].sort(key=lambda x: x[0])

    flat_probe_cols: list[tuple[str, int, str]] = []
    for f in _TRACKED_VECTOR_FAMILIES:
        for idx_v, cname in fam_cols[f]:
            flat_probe_cols.append((f, idx_v, cname))

    sent_sig = "|".join(f"{k}:{merged_sentinels[k]}" for _, _, k in flat_probe_cols if k in merged_sentinels)
    arr_sig = _paths_cache_key(l1_arr_paths) if l1_arr_paths else ""
    cache_key = hashlib.sha1(
        (_paths_cache_key(l1_main_paths) + "|" + arr_sig + "|" + sent_sig).encode("utf-8")
    ).hexdigest()[:20]

    cached = _ACTIVE_VEC_DIMS_CACHE.get(cache_key)
    if cached is not None:
        dims = dict(cached)
    else:
        dims = {}
        if flat_probe_cols:
            where_valid = "WHERE flow_status = 'VALID_FLOW'" if "flow_status" in cols_set else ""
            cnt_exprs: list[str] = []
            for _, _, cname in flat_probe_cols:
                q = sql_ident(cname)
                s_vals = merged_sentinels.get(cname)
                if s_vals:
                    lit = _format_sql_literal_list(s_vals)
                    cnt_exprs.append(f"COUNT(CASE WHEN {q} IN ({lit}) THEN NULL ELSE {q} END)")
                else:
                    cnt_exprs.append(f"COUNT({q})")
            try:
                row = con.execute(f"SELECT {', '.join(cnt_exprs)} FROM {read_src_sql} {where_valid}").fetchone()
            except Exception as exc:
                if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
                    raise
                row = None
            if row:
                for (fam, idx_v, _), cnt in zip(flat_probe_cols, row):
                    if int(cnt or 0) > 0:
                        dims[fam] = max(dims.get(fam, 0), idx_v + 1)

        # 若某族不在主表（例如 postSinrPerUe 存入 arrays_parquet），尝试轻扫 arrays_parquet 活跃长度
        if l1_arr_paths:
            missing_fams = [f for f in _TRACKED_VECTOR_FAMILIES if f not in dims]
            if missing_fams:
                try:
                    arr_schema = _get_unified_schema(con, l1_arr_paths)
                    arr_col_set = {c for c, _ in arr_schema}
                    arr_hits = [f for f in missing_fams if f in arr_col_set]
                    if arr_hits:
                        aplist = _parquet_list_sql(l1_arr_paths)
                        a_exprs = [
                            f"MAX(len(list_filter({sql_ident(f)}, lambda x: x IS NOT NULL)))"
                            for f in arr_hits
                        ]
                        arow = con.execute(
                            f"SELECT {', '.join(a_exprs)} FROM read_parquet({aplist}, union_by_name=true)"
                        ).fetchone()
                        if arow:
                            for f, k_val in zip(arr_hits, arow):
                                if k_val is not None and int(k_val) > 0:
                                    dims[f] = int(k_val)
                except Exception as exc:
                    if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
                        raise

        _ACTIVE_VEC_DIMS_CACHE[cache_key] = dict(dims)

    k_bf = dims.get("instBfSinrGain", 0)
    active_bf_cols = [cname for idx_v, cname in fam_cols["instBfSinrGain"] if idx_v < k_bf]
    if not active_bf_cols and fam_cols["instBfSinrGain"]:
        active_bf_cols = []
    return dims, active_bf_cols


def _build_bfgain_spread_exprs(
    active_bf_cols: list[str],
    *,
    merged_sentinels: dict[str, list[Any]],
    scale_offset_map: dict[str, tuple[float, float, str]],
) -> tuple[str, str]:
    """构造 bfgain_stream_spread_db 与 bfgain_min_stream_val 的清洗+缩放后向量极差 SQL 表达式。"""
    if not active_bf_cols:
        return "CAST(NULL AS DOUBLE)", "CAST(NULL AS DOUBLE)"

    clean_exprs: list[str] = []
    for c in active_bf_cols:
        base_expr = _build_col_projection_expr(
            c,
            sentinels=merged_sentinels.get(c),
            scale_offset=scale_offset_map.get(c),
            src_alias="src",
        )
        clean_exprs.append(f"TRY_CAST({base_expr} AS DOUBLE)")

    if len(clean_exprs) == 1:
        e0 = clean_exprs[0]
        return f"CASE WHEN {e0} IS NOT NULL THEN 0.0 ELSE NULL END", e0

    args_sql = ", ".join(clean_exprs)
    spread_sql = f"(GREATEST({args_sql}) - LEAST({args_sql}))"
    min_sql = f"LEAST({args_sql})"
    return spread_sql, min_sql


def _build_l1_sounding_round_sql(
    *,
    read_src_sql: str,
    cols: list[str],
    where_sql: str,
    has_ambr_join: bool,
    ambr_join_sql: str,
    merged_sentinels: dict[str, list[Any]],
    scale_offset_map: dict[str, tuple[float, float, str]],
    active_bf_cols: list[str],
    default_scs_khz: int = 30,
) -> tuple[str, list[str]]:
    """构造 v_l1_ue_sounding_round 的窄列投影聚合 SQL（每轮发严格 1 行 + 同 (bwpId, freqUserRbNum) 跨 Resource 防稀释极差）。"""
    cols_set = set(cols)
    tq_cte, tq_keys = build_time_quadruple_cte_sql(
        read_src_sql, cols_set, where_sql=where_sql, is_l2=False, cte_name="__sr_tq"
    )
    tq_join_cond = " AND ".join(f"src.{sql_ident(k)} = __sr_tq.{sql_ident(k)}" for k in tq_keys)

    def _clean(cname: str, default_sql: str) -> str:
        if cname not in cols_set:
            return default_sql
        return _build_col_projection_expr(
            cname,
            sentinels=merged_sentinels.get(cname),
            scale_offset=scale_offset_map.get(cname),
            src_alias="src",
        )

    bf_spread_expr, bf_min_expr = _build_bfgain_spread_exprs(
        active_bf_cols,
        merged_sentinels=merged_sentinels,
        scale_offset_map=scale_offset_map,
    )

    has_sr_id = "sounding_round_id" in cols_set
    has_res_id = "resourceId" in cols_set
    has_scs_col = "scs_khz" in cols_set
    eff_default_scs = max(15, int(default_scs_khz or 30))
    default_period_slots = 40 * max(1, eff_default_scs // 15)
    ord_col = "src.file_row_id" if "file_row_id" in cols_set else (
        "src.record_id" if "record_id" in cols_set else "ROW_NUMBER() OVER ()"
    )
    slot_ord = (
        f"COALESCE(TRY_CAST(src.radio_slot AS BIGINT), TRY_CAST({ord_col} AS BIGINT))"
        if "radio_slot" in cols_set
        else f"TRY_CAST({ord_col} AS BIGINT)"
    )

    if has_sr_id:
        sr_fallback_cte = ""
        sr_from = "__sr_base"
        sr_col_expr = "TRY_CAST(src.sounding_round_id AS BIGINT) AS sounding_round_id"
    else:
        # 兼容 Wave 1 上线前未物化 sounding_round_id 的存量 Parquet（零 BinderException），按 scs_khz 动态缩放 srs_period_slots
        scs_sel_part = (
            f", COALESCE(TRY_CAST(src.scs_khz AS INTEGER), {eff_default_scs}) AS __scs_khz"
            if has_scs_col
            else ""
        )
        sr_col_expr = (
            f"CAST(NULL AS BIGINT) AS __sr_placeholder, {slot_ord} AS __slot_ord, "
            f"TRY_CAST({ord_col} AS BIGINT) AS __row_ord{scs_sel_part}"
        )
        period_thresh_sql = (
            "(40 * GREATEST(1, CAST(FLOOR(__scs_khz / 15) AS BIGINT)))"
            if has_scs_col
            else str(default_period_slots)
        )
        excl_cols = (
            "__sr_placeholder, __slot_ord, __row_ord, __scs_khz, __gap_flag"
            if has_scs_col
            else "__sr_placeholder, __slot_ord, __row_ord, __gap_flag"
        )
        excl_cols_no_res = (
            "__sr_placeholder, __slot_ord, __row_ord, __scs_khz"
            if has_scs_col
            else "__sr_placeholder, __slot_ord, __row_ord"
        )
        if has_res_id:
            sr_fallback_cte = f""",
    __sr_step AS (
        SELECT
            *,
            CASE
                WHEN __slot_ord - LAG(__slot_ord) OVER (
                    PARTITION BY dataset_id, cell_key, crnti ORDER BY __slot_ord, __row_ord
                ) > {period_thresh_sql} THEN 1 ELSE 0
            END AS __gap_flag
        FROM __sr_base
    ),
    __sr_ready AS (
        SELECT
            * EXCLUDE ({excl_cols}),
            CAST(
                SUM(__gap_flag) OVER (
                    PARTITION BY dataset_id, cell_key, crnti ORDER BY __slot_ord, __row_ord
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) * 1000000
                + ROW_NUMBER() OVER (
                    PARTITION BY dataset_id, cell_key, crnti, resourceId ORDER BY __slot_ord, __row_ord
                ) AS BIGINT
            ) AS sounding_round_id
        FROM __sr_step
    )"""
        else:
            sr_fallback_cte = f""",
    __sr_ready AS (
        SELECT
            * EXCLUDE ({excl_cols_no_res}),
            CAST(
                DENSE_RANK() OVER (
                    PARTITION BY dataset_id, cell_key, crnti ORDER BY __slot_ord
                ) AS BIGINT
            ) AS sounding_round_id
        FROM __sr_base
    )"""
        sr_from = "__sr_ready"

    always_time_state_specs: list[tuple[str, str]] = [
        ("domain_id", "CAST(NULL AS VARCHAR)"),
        ("radio_slot", "CAST(NULL AS BIGINT)"),
        ("frmNum", "CAST(NULL AS BIGINT)"),
        ("subFrmNum", "CAST(NULL AS BIGINT)"),
        ("slotId", "CAST(NULL AS BIGINT)"),
        ("ueSymPos", "CAST(NULL AS BIGINT)"),
        ("symIdx", "CAST(NULL AS BIGINT)"),
        ("record_id", "CAST(NULL AS BIGINT)"),
        ("file_id", "CAST(NULL AS VARCHAR)"),
        ("file_row_id", "CAST(NULL AS BIGINT)"),
    ]
    cols_ci = {c.lower(): c for c in cols}
    uwdate_src_c = cols_ci.get("uwdate") or cols_ci.get("date")
    uwdate_src_expr = f"CAST(src.{sql_ident(uwdate_src_c)} AS VARCHAR) AS {sql_ident('uwDate')}" if uwdate_src_c else f"CAST(NULL AS VARCHAR) AS {sql_ident('uwDate')}"
    uwtime_src_c = cols_ci.get("uwtime") or cols_ci.get("time") or cols_ci.get("timestamp")
    uwtime_src_expr = f"CAST(src.{sql_ident(uwtime_src_c)} AS VARCHAR) AS {sql_ident('uwTime')}" if uwtime_src_c else f"CAST(NULL AS VARCHAR) AS {sql_ident('uwTime')}"
    optional_state_specs: list[tuple[str, str]] = [
        ("codeUsrSpfFlag", "CAST(NULL AS BIGINT)"),
        ("srsSpfSwitch", "CAST(NULL AS BIGINT)"),
        ("isAiranActInd", "CAST(NULL AS BIGINT)"),
        ("codeUsrSpfSw", "CAST(NULL AS BIGINT)"),
        ("taValue", "CAST(NULL AS DOUBLE)"),
        ("bwpId", "CAST(NULL AS BIGINT)"),
        ("freqUserRbNum", "CAST(NULL AS BIGINT)"),
        ("ueLayerNum", "CAST(NULL AS BIGINT)"),
        ("rxAntNum", "CAST(NULL AS BIGINT)"),
    ]
    present_optional_state_specs = [(c, dt) for c, dt in optional_state_specs if c in cols_set]
    present_optional_state_names = [c for c, _ in present_optional_state_specs]

    optional_env_p50_cols: list[str] = [
        c for c in ("kFactor", "srsMaxTmDelay", "userDopplerLevel") if c in cols_set
    ]

    has_presinr_curr = "preSinrUeCurr" in cols_set
    bf_anchor_col = (
        "instBfSinrGain[0]"
        if "instBfSinrGain[0]" in cols_set
        else (active_bf_cols[0] if active_bf_cols and active_bf_cols[0] in cols_set else None)
    )
    bf_recalc_expr = (
        f"CASE WHEN TRY_CAST({_clean(bf_anchor_col, 'CAST(NULL AS DOUBLE)')} AS DOUBLE) IS NOT NULL THEN 1 ELSE 0 END"
        if bf_anchor_col
        else "0"
    )
    dtx_col = "resourceDtxStatus" if "resourceDtxStatus" in cols_set else None
    is_dtx_expr = (
        f"CASE WHEN COALESCE(TRY_CAST({_clean(dtx_col, 'CAST(NULL AS BIGINT)')} AS BIGINT), 0) = 1 THEN 1 ELSE 0 END"
        if dtx_col
        else "0"
    )

    base_selects: list[str] = [
        "src.dataset_id" if "dataset_id" in cols_set else "'default' AS dataset_id",
        "src.cell_key" if "cell_key" in cols_set else "'0_0' AS cell_key",
        "src.crnti" if "crnti" in cols_set else "CAST(NULL AS BIGINT) AS crnti",
        sr_col_expr,
        "m.role_arm",
        "m.alias_label",
        "am.ambr_val AS ambr" if has_ambr_join else (
            "CAST(src.ambr AS VARCHAR) AS ambr" if "ambr" in cols_set else "CAST(NULL AS VARCHAR) AS ambr"
        ),
        f"{_clean('resourceId', 'CAST(NULL AS BIGINT)')} AS resourceId",
        f"{_clean('bwpId', 'CAST(NULL AS BIGINT)')} AS __grp_bwp_id",
        f"{_clean('freqUserRbNum', 'CAST(NULL AS BIGINT)')} AS __grp_rb_num",
        f"TRY_CAST({_clean('usrRsrp', 'CAST(NULL AS DOUBLE)')} AS DOUBLE) AS usrRsrp",
        f"TRY_CAST({_clean('srsUeNiDb', 'CAST(NULL AS DOUBLE)')} AS DOUBLE) AS srsUeNiDb",
        f"TRY_CAST({_clean('preSinr', 'CAST(NULL AS DOUBLE)')} AS DOUBLE) AS preSinr",
        f"{bf_recalc_expr} AS __bf_recalc_flag",
        f"{is_dtx_expr} AS __is_dtx_row",
        f"{bf_spread_expr} AS bfgain_stream_spread_db",
        f"{bf_min_expr} AS bfgain_min_stream_val",
        "__sr_tq.ts_epoch_ms",
        "__sr_tq.ts_rel_sec",
        "__sr_tq.wall_time_hms",
        "__sr_tq.radio_time_label",
        uwdate_src_expr,
        uwtime_src_expr,
    ]
    if has_presinr_curr:
        base_selects.append(f"TRY_CAST({_clean('preSinrUeCurr', 'CAST(NULL AS DOUBLE)')} AS DOUBLE) AS preSinrUeCurr")
    for col_n, default_t in always_time_state_specs:
        base_selects.append(f"{_clean(col_n, default_t)} AS {sql_ident(col_n)}")
    for col_n, default_t in present_optional_state_specs:
        base_selects.append(f"{_clean(col_n, default_t)} AS {sql_ident(col_n)}")
    for col_e in optional_env_p50_cols:
        base_selects.append(f"TRY_CAST({_clean(col_e, 'CAST(NULL AS DOUBLE)')} AS DOUBLE) AS {sql_ident(col_e)}")

    first_time_cols = (
        "domain_id", "radio_slot", "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId",
        "ueSymPos", "symIdx", "record_id", "file_id", "file_row_id",
        "ts_epoch_ms", "ts_rel_sec", "wall_time_hms", "radio_time_label",
    )
    state_nonnull_cols = ["role_arm", "alias_label", *present_optional_state_names, "ambr"]
    ue_recalc_state_cols = {"codeUsrSpfFlag", "codeUsrSpfSw", "isAiranActInd", "ueLayerNum"}
    recalc_ord_expr = "CASE WHEN __bf_recalc_flag = 1 THEN 1e18 + COALESCE(ts_epoch_ms, 0.0) ELSE COALESCE(ts_epoch_ms, 0.0) END"

    agg_state_selects: list[str] = []
    for c in state_nonnull_cols:
        q = sql_ident(c)
        if c in ue_recalc_state_cols:
            agg_state_selects.append(f"ARG_MAX({q}, {recalc_ord_expr}) FILTER (WHERE {q} IS NOT NULL) AS {q}")
        elif c == "taValue":
            agg_state_selects.append(
                f"COALESCE(ARG_MIN({q}, COALESCE(ts_epoch_ms, 0.0)) FILTER (WHERE __is_dtx_row = 0 AND {q} IS NOT NULL), "
                f"ARG_MIN({q}, COALESCE(ts_epoch_ms, 0.0)) FILTER (WHERE {q} IS NOT NULL)) AS {q}"
            )
        else:
            agg_state_selects.append(
                f"ARG_MIN({q}, CASE WHEN {q} IS NULL THEN 1e30 ELSE COALESCE(ts_epoch_ms, 0.0) END) AS {q}"
            )
    for col_e in optional_env_p50_cols:
        q = sql_ident(col_e)
        agg_state_selects.append(f"rf_p50({q}) AS {q}")
    for c in first_time_cols:
        q = sql_ident(c)
        agg_state_selects.append(f"ARG_MIN({q}, COALESCE(ts_epoch_ms, 0.0)) AS {q}")

    active_res_expr = "COUNT(DISTINCT resourceId)" if has_res_id else "COUNT(*)"
    presinr_min_expr = (
        "COALESCE(MIN(CASE WHEN __is_dtx_row = 0 THEN preSinrUeCurr ELSE NULL END), "
        "MIN(CASE WHEN __is_dtx_row = 0 THEN preSinr ELSE NULL END), MIN(preSinr))"
        if has_presinr_curr
        else "COALESCE(MIN(CASE WHEN __is_dtx_row = 0 THEN preSinr ELSE NULL END), MIN(preSinr))"
    )
    presinr_curr_agg = (
        "COALESCE(rf_p50(CASE WHEN __is_dtx_row = 0 THEN preSinrUeCurr ELSE NULL END), rf_p50(preSinrUeCurr)) AS preSinrUeCurr_round_p50, "
        if has_presinr_curr
        else ""
    )

    final_select_exprs: list[str] = [
        "a.dataset_id",
        "a.role_arm",
        "a.alias_label",
        "a.cell_key",
        "a.crnti",
        "a.sounding_round_id",
        "a.usrRsrp_round_dbm",
        "s.usrRsrp_res_max_dbm",
        "s.usrRsrp_res_min_dbm",
        "s.usrRsrp_res_spread_db",
        "a.active_resource_cnt",
        "a.dtx_resource_cnt",
        "a.dtx_ratio",
        "a.all_dtx_round",
        "a.recalc_row_present",
        "a.srsUeNiDb_round_dbm",
        "s.srsUeNiDb_res_spread_db",
        "a.preSinr_round_p50",
        "a.preSinr_res_min",
        *(["a.preSinrUeCurr_round_p50"] if has_presinr_curr else []),
        "a.bfgain_stream_spread_db",
        "a.bfgain_min_stream_val",
    ]
    for c in present_optional_state_names:
        final_select_exprs.append(f"a.{sql_ident(c)}")
    for col_e in optional_env_p50_cols:
        final_select_exprs.append(f"a.{sql_ident(col_e)}")
    final_select_exprs.extend(["a.ambr", *(f"a.{sql_ident(c)}" for c in first_time_cols)])

    full_sql = f"""
    WITH {tq_cte},
    __sr_base AS (
        SELECT {", ".join(base_selects)}
        FROM {read_src_sql} AS src
        LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id
        {ambr_join_sql}
        LEFT JOIN __sr_tq ON {tq_join_cond}
        WHERE {where_sql}
    ){sr_fallback_cte},
    __bw_spread AS (
        SELECT
            dataset_id, cell_key, crnti, sounding_round_id,
            COALESCE(MAX(CASE WHEN __is_dtx_row = 0 THEN usrRsrp ELSE NULL END), MAX(usrRsrp)) AS __sub_rsrp_max,
            COALESCE(MIN(CASE WHEN __is_dtx_row = 0 THEN usrRsrp ELSE NULL END), MIN(usrRsrp)) AS __sub_rsrp_min,
            COALESCE(
                MAX(CASE WHEN __is_dtx_row = 0 THEN usrRsrp ELSE NULL END) - MIN(CASE WHEN __is_dtx_row = 0 THEN usrRsrp ELSE NULL END),
                MAX(usrRsrp) - MIN(usrRsrp)
            ) AS __sub_rsrp_spread,
            COALESCE(
                MAX(CASE WHEN __is_dtx_row = 0 THEN srsUeNiDb ELSE NULL END) - MIN(CASE WHEN __is_dtx_row = 0 THEN srsUeNiDb ELSE NULL END),
                MAX(srsUeNiDb) - MIN(srsUeNiDb)
            ) AS __sub_ni_spread
        FROM {sr_from}
        GROUP BY dataset_id, cell_key, crnti, sounding_round_id, __grp_bwp_id, __grp_rb_num
    ),
    __round_spread AS (
        SELECT
            dataset_id, cell_key, crnti, sounding_round_id,
            ARG_MAX(__sub_rsrp_max, __sub_rsrp_spread) AS usrRsrp_res_max_dbm,
            ARG_MAX(__sub_rsrp_min, __sub_rsrp_spread) AS usrRsrp_res_min_dbm,
            MAX(__sub_rsrp_spread) AS usrRsrp_res_spread_db,
            MAX(__sub_ni_spread) AS srsUeNiDb_res_spread_db
        FROM __bw_spread
        GROUP BY dataset_id, cell_key, crnti, sounding_round_id
    ),
    __round_agg AS (
        SELECT
            dataset_id, cell_key, crnti, sounding_round_id,
            COALESCE(rf_dbm_mean(CASE WHEN __is_dtx_row = 0 THEN usrRsrp ELSE NULL END), rf_dbm_mean(usrRsrp)) AS usrRsrp_round_dbm,
            {active_res_expr} AS active_resource_cnt,
            CAST(SUM(__is_dtx_row) AS BIGINT) AS dtx_resource_cnt,
            ROUND(AVG(CAST(__is_dtx_row AS DOUBLE)), 4) AS dtx_ratio,
            CASE WHEN COUNT(*) > 0 AND SUM(__is_dtx_row) = COUNT(*) THEN 1 ELSE 0 END AS all_dtx_round,
            CAST(MAX(__bf_recalc_flag) AS BIGINT) AS recalc_row_present,
            COALESCE(rf_dbm_mean(CASE WHEN __is_dtx_row = 0 THEN srsUeNiDb ELSE NULL END), rf_dbm_mean(srsUeNiDb)) AS srsUeNiDb_round_dbm,
            ARG_MAX(preSinr, {recalc_ord_expr}) FILTER (WHERE preSinr IS NOT NULL) AS preSinr_round_p50,
            {presinr_min_expr} AS preSinr_res_min,
            {presinr_curr_agg}ARG_MAX(bfgain_stream_spread_db, {recalc_ord_expr}) FILTER (WHERE bfgain_stream_spread_db IS NOT NULL) AS bfgain_stream_spread_db,
            ARG_MAX(bfgain_min_stream_val, {recalc_ord_expr}) FILTER (WHERE bfgain_min_stream_val IS NOT NULL) AS bfgain_min_stream_val,
            {", ".join(agg_state_selects)}
        FROM {sr_from}
        GROUP BY dataset_id, cell_key, crnti, sounding_round_id
    )
    SELECT
        {", ".join(final_select_exprs)}
    FROM __round_agg a
    LEFT JOIN __round_spread s
      ON a.dataset_id IS NOT DISTINCT FROM s.dataset_id
     AND a.cell_key IS NOT DISTINCT FROM s.cell_key
     AND a.crnti IS NOT DISTINCT FROM s.crnti
     AND a.sounding_round_id IS NOT DISTINCT FROM s.sounding_round_id
    """.strip()

    out_cols = [
        "dataset_id",
        "role_arm",
        "alias_label",
        "cell_key",
        "crnti",
        "sounding_round_id",
        "usrRsrp_round_dbm",
        "usrRsrp_res_max_dbm",
        "usrRsrp_res_min_dbm",
        "usrRsrp_res_spread_db",
        "active_resource_cnt",
        "dtx_resource_cnt",
        "dtx_ratio",
        "all_dtx_round",
        "recalc_row_present",
        "srsUeNiDb_round_dbm",
        "srsUeNiDb_res_spread_db",
        "preSinr_round_p50",
        "preSinr_res_min",
        *(["preSinrUeCurr_round_p50"] if has_presinr_curr else []),
        "bfgain_stream_spread_db",
        "bfgain_min_stream_val",
        *present_optional_state_names,
        *optional_env_p50_cols,
        "ambr",
        *first_time_cols,
    ]
    return full_sql, out_cols


def _build_l1_timefreq_ni_sql(
    *,
    read_src_sql: str,
    cols: list[str],
    where_sql: str,
    merged_sentinels: dict[str, list[Any]],
    scale_offset_map: dict[str, tuple[float, float, str]],
) -> tuple[str, list[str]]:
    """构造 v_l1_timefreq_ni（时频干扰粒度，窄列零 4000 列扫描）。"""
    cols_set = set(cols)
    cols_ci = {c.lower(): c for c in cols}
    uwtime_src_c = cols_ci.get("uwtime") or cols_ci.get("time") or cols_ci.get("timestamp")
    uwtime_expr = (
        f"CAST(src.{sql_ident(uwtime_src_c)} AS VARCHAR) AS {sql_ident('uwTime')}"
        if uwtime_src_c
        else f"CAST(NULL AS VARCHAR) AS {sql_ident('uwTime')}"
    )
    tq_cte, tq_keys = build_time_quadruple_cte_sql(
        read_src_sql, cols_set, where_sql=where_sql, is_l2=False, cte_name="__tf_tq"
    )
    tq_join_cond = " AND ".join(f"src.{sql_ident(k)} = __tf_tq.{sql_ident(k)}" for k in tq_keys)

    def _clean(cname: str, default_sql: str) -> str:
        if cname not in cols_set:
            return default_sql
        return _build_col_projection_expr(
            cname,
            sentinels=merged_sentinels.get(cname),
            scale_offset=scale_offset_map.get(cname),
            src_alias="src",
        )

    if "slotIdx" in cols_set:
        slot_idx_expr = _clean("slotIdx", "CAST(NULL AS BIGINT)")
    elif "slot_in_frame" in cols_set:
        slot_idx_expr = "src.slot_in_frame"
    elif "slotId" in cols_set:
        slot_idx_expr = "src.slotId"
    else:
        slot_idx_expr = "CAST(NULL AS BIGINT)"

    if "ktcIdx" in cols_set:
        ktc_expr = _clean("ktcIdx", "CAST(NULL AS BIGINT)")
    elif "combIdx" in cols_set:
        ktc_expr = _clean("combIdx", "CAST(NULL AS BIGINT)")
    else:
        ktc_expr = "CAST(NULL AS BIGINT)"

    full_sql = f"""
    WITH {tq_cte}
    SELECT
        {"src.dataset_id" if "dataset_id" in cols_set else "'default' AS dataset_id"},
        m.role_arm,
        {"src.cell_key" if "cell_key" in cols_set else "'0_0' AS cell_key"},
        {"src.crnti" if "crnti" in cols_set else "CAST(NULL AS BIGINT) AS crnti"},
        {uwtime_expr},
        __tf_tq.ts_epoch_ms,
        __tf_tq.ts_rel_sec,
        __tf_tq.wall_time_hms,
        __tf_tq.radio_time_label,
        {"src.radio_slot" if "radio_slot" in cols_set else "CAST(NULL AS BIGINT) AS radio_slot"},
        {slot_idx_expr} AS slotIdx,
        {_clean("symIdx", "CAST(NULL AS BIGINT)")} AS symIdx,
        {ktc_expr} AS ktcIdx,
        {_clean("freqUserRbStart", "CAST(NULL AS BIGINT)")} AS freqUserRbStart,
        {_clean("freqUserRbNum", "CAST(NULL AS BIGINT)")} AS freqUserRbNum,
        {_clean("srsUeNiDb", "CAST(NULL AS DOUBLE)")} AS srsUeNiDb
    FROM {read_src_sql} AS src
    LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id
    LEFT JOIN __tf_tq ON {tq_join_cond}
    WHERE {where_sql}
    """.strip()

    out_cols = [
        "dataset_id",
        "role_arm",
        "cell_key",
        "crnti",
        "uwTime",
        "ts_epoch_ms",
        "ts_rel_sec",
        "wall_time_hms",
        "radio_time_label",
        "radio_slot",
        "slotIdx",
        "symIdx",
        "ktcIdx",
        "freqUserRbStart",
        "freqUserRbNum",
        "srsUeNiDb",
    ]
    return full_sql, out_cols


def _build_l2_derived_exprs(l2_cols: list[str]) -> dict[str, str]:
    """构造 L2 537 TTI 粒度派生指标：tb_total_bytes、se_byte_per_rb、归一化 bler_pct (0~100%)。"""
    ci = {c.lower(): c for c in l2_cols}
    tb0_c = ci.get("tb0tbbytelength")
    tb1_c = ci.get("tb1tbbytelength")
    rb_c = ci.get("allocrbnum") or ci.get("rbnum")
    bler_c = ci.get("bler") or ci.get("dlbler") or ci.get("tb0bler") or ci.get("ulbler") or ci.get("ibler")
    harq_c = ci.get("harqnackflag")
    ack_c = ci.get("tb0acknack") or ci.get("acknack") or ci.get("harqacknack")

    if tb0_c and tb1_c:
        tb_total_expr = (
            f"(COALESCE(TRY_CAST(src.{sql_ident(tb0_c)} AS DOUBLE), 0.0) "
            f"+ COALESCE(TRY_CAST(src.{sql_ident(tb1_c)} AS DOUBLE), 0.0))"
        )
    elif tb0_c:
        tb_total_expr = f"COALESCE(TRY_CAST(src.{sql_ident(tb0_c)} AS DOUBLE), 0.0)"
    elif tb1_c:
        tb_total_expr = f"COALESCE(TRY_CAST(src.{sql_ident(tb1_c)} AS DOUBLE), 0.0)"
    else:
        tb_total_expr = "CAST(NULL AS DOUBLE)"

    if rb_c and (tb0_c or tb1_c):
        se_expr = f"({tb_total_expr} / NULLIF(TRY_CAST(src.{sql_ident(rb_c)} AS DOUBLE), 0.0))"
    else:
        se_expr = "CAST(NULL AS DOUBLE)"

    if bler_c:
        bq = f"TRY_CAST(src.{sql_ident(bler_c)} AS DOUBLE)"
        bler_pct_expr = (
            f"CASE WHEN {bq} IS NULL THEN NULL "
            f"WHEN MAX({bq}) OVER () <= 1.0 THEN ({bq} * 100.0) "
            f"ELSE {bq} END"
        )
    elif harq_c:
        hq = f"TRY_CAST(src.{sql_ident(harq_c)} AS DOUBLE)"
        bler_pct_expr = f"CASE WHEN {hq} IS NULL THEN NULL ELSE ({hq} * 100.0) END"
    elif ack_c:
        aq = f"UPPER(TRIM(CAST(src.{sql_ident(ack_c)} AS VARCHAR)))"
        bler_pct_expr = (
            f"CASE WHEN {aq} IN ('1', '1.0', 'NACK', 'TRUE') THEN 100.0 "
            f"WHEN {aq} IN ('0', '0.0', 'ACK', 'FALSE') THEN 0.0 "
            f"ELSE NULL END"
        )
    else:
        bler_pct_expr = "CAST(NULL AS DOUBLE)"

    return {
        "tb_total_bytes": tb_total_expr,
        "se_byte_per_rb": se_expr,
        "bler_pct": bler_pct_expr,
    }


def build_narrow_recipe_select_sql(
    recipe: dict[str, Any],
    needed_cols: list[str] | None,
    *,
    star_limit: int | None = None,
) -> str:
    """根据 open_session_duckdb 的视图配方直接构造极窄列投影 SQL（支持时间四元组、哨兵+缩放、派生列与聚合视图）。"""
    # 预构建聚合/窄语义视图（v_l1_ue_sounding_round / v_l1_timefreq_ni）
    if recipe.get("full_select_sql"):
        base_sql = str(recipe["full_select_sql"])
        lim_clause = f" LIMIT {int(star_limit)}" if star_limit is not None else ""
        if needed_cols is None:
            return f"SELECT * FROM ({base_sql}) AS __sub{lim_clause}"
        proj = ", ".join(sql_ident(c) for c in needed_cols) if needed_cols else "1 AS __dummy"
        return f"SELECT {proj} FROM ({base_sql}) AS __sub{lim_clause}"

    read_src_sql = str(recipe["read_src_sql"])
    where_sql = str(recipe.get("where_sql") or "TRUE")
    has_ambr_join = bool(recipe.get("has_ambr_join"))
    ambr_join_sql = str(recipe.get("ambr_join_sql") or "")
    merged_sentinels: dict[str, list[Any]] = recipe.get("merged_sentinels") or {}
    scale_offset_map: dict[str, tuple[float, float, str]] = recipe.get("scale_offset_map") or {}
    derived_sql_map: dict[str, str] = recipe.get("derived_sql_map") or {}
    time_quad_ctx: dict[str, Any] | None = recipe.get("time_quad_ctx")
    raw_parquet_cols: list[str] = list(recipe.get("raw_columns") or [])
    if not raw_parquet_cols:
        skip_virtual = {"role_arm", "alias_label"} | set(derived_sql_map.keys()) | _TIME_QUAD_COLS_SET
        if has_ambr_join:
            skip_virtual = skip_virtual | {"ambr"}
        raw_parquet_cols = [c for c in (recipe.get("columns") or []) if c not in skip_virtual]

    target_cols = list(recipe.get("columns") or []) if needed_cols is None else list(needed_cols)
    need_mounts = needed_cols is None or any(c in ("role_arm", "alias_label") for c in target_cols)
    need_ambr = has_ambr_join and (needed_cols is None or any(c == "ambr" for c in target_cols))
    need_tq = (time_quad_ctx is not None) and (
        needed_cols is None or any(c in _TIME_QUAD_COLS_SET for c in target_cols)
    )

    with_prefix = ""
    tq_join_sql = ""
    if need_tq and time_quad_ctx is not None:
        tq_cte, tq_keys = build_time_quadruple_cte_sql(
            read_src_sql,
            set(time_quad_ctx["cols_set"]),
            where_sql=where_sql,
            is_l2=bool(time_quad_ctx.get("is_l2")),
            cte_name="__tq",
        )
        with_prefix = f"WITH {tq_cte} "
        tq_join_cond = " AND ".join(f"src.{sql_ident(k)} = __tq.{sql_ident(k)}" for k in tq_keys)
        tq_join_sql = f"LEFT JOIN __tq ON {tq_join_cond}"

    proj_exprs: list[str] = []
    if needed_cols is None and not merged_sentinels and not scale_offset_map:
        # 快速完整列投影（无哨兵无缩放视图，如 v_l1_srs_raw / v_audit_rows / v_l2_537_valid）
        proj_exprs.extend(["m.role_arm", "m.alias_label"])
        if has_ambr_join:
            proj_exprs.append("am.ambr_val AS ambr")
        if need_tq:
            for tc in _TIME_QUAD_COLS:
                if tc not in raw_parquet_cols:
                    proj_exprs.append(f"__tq.{tc}")
        for dc, dexpr in derived_sql_map.items():
            if dc not in raw_parquet_cols:
                proj_exprs.append(f"{dexpr} AS {sql_ident(dc)}")
        proj_exprs.append("src.*")
    else:
        for c in target_cols:
            if c == "role_arm":
                proj_exprs.append("m.role_arm")
            elif c == "alias_label":
                proj_exprs.append("m.alias_label")
            elif c == "ambr" and has_ambr_join:
                proj_exprs.append("am.ambr_val AS ambr")
            elif c in _TIME_QUAD_COLS_SET and need_tq and c not in raw_parquet_cols:
                proj_exprs.append(f"__tq.{c}")
            elif c in derived_sql_map and c not in raw_parquet_cols:
                proj_exprs.append(f"{derived_sql_map[c]} AS {sql_ident(c)}")
            else:
                expr = _build_col_projection_expr(
                    c,
                    sentinels=merged_sentinels.get(c),
                    scale_offset=scale_offset_map.get(c),
                    src_alias="src",
                )
                q = sql_ident(c)
                if expr == f"src.{q}":
                    proj_exprs.append(expr)
                else:
                    proj_exprs.append(f"{expr} AS {q}")

    join_mounts = "LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id" if need_mounts else ""
    join_ambr = ambr_join_sql if need_ambr else ""
    proj_sql = ", ".join(proj_exprs) if proj_exprs else "1 AS __dummy"
    lim_clause = f" LIMIT {int(star_limit)}" if star_limit is not None else ""
    return (
        f"{with_prefix}SELECT {proj_sql} "
        f"FROM {read_src_sql} AS src {join_mounts} {join_ambr} {tq_join_sql} "
        f"WHERE {where_sql}{lim_clause}"
    )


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


def _build_arrays_view_sql(
    con: duckdb.DuckDBPyConnection,
    l1_arr_paths: list[str],
    *,
    catalog: Any | None,
    raw_sent_map: dict[str, list[Any]],
    scale_offset_map: dict[str, tuple[float, float] | tuple[float, float, str]] | None,
) -> tuple[str, dict[str, dict[str, Any]]]:
    """构造 v_l1_srs_arrays 视图 SQL（对配置了 sentinels 或 scale/offset 的长数组族应用 list_transform）。"""
    aplist = _parquet_list_sql(l1_arr_paths)
    arr_schema = _get_unified_schema(con, l1_arr_paths)
    eff_catalog = catalog if catalog is not None else _get_default_catalog()

    explicit_scale_norm: dict[str, tuple[float, float, str]] = {}
    if scale_offset_map:
        for k, v in scale_offset_map.items():
            if isinstance(v, (tuple, list)) and len(v) >= 2:
                sc = float(v[0])
                off = float(v[1])
                unit = str(v[2] or "") if len(v) >= 3 else ""
                if abs(sc - 1.0) > 1e-12 or abs(off) > 1e-12:
                    explicit_scale_norm[k] = (sc, off, unit)

    select_parts: list[str] = []
    scaled_arrays_meta: dict[str, dict[str, Any]] = {}
    sys_cols = {"record_id", "dataset_id", "file_id", "file_row_id"}

    for col, dtype in arr_schema:
        q = sql_ident(col)
        is_list = ("[]" in dtype) or ("LIST" in dtype.upper())
        if col in sys_cols or not is_list:
            select_parts.append(f"src.{q}")
            continue

        s_vals = list(raw_sent_map.get(col) or [])
        sc_hit = explicit_scale_norm.get(col)
        if sc_hit is None and eff_catalog is not None:
            sc_hit = _get_catalog_col_scale_safe(eff_catalog, col, "l1_srs")

        need_scale = sc_hit is not None and (abs(sc_hit[0] - 1.0) > 1e-12 or abs(sc_hit[1]) > 1e-12)
        if not s_vals and not need_scale:
            select_parts.append(f"src.{q}")
            continue

        lit_list = _format_sql_literal_list(s_vals) if s_vals else ""
        if need_scale and sc_hit is not None:
            sc, off, unit = sc_hit
            scaled_arrays_meta[col] = {"scale": float(sc), "offset": float(off), "unit": str(unit)}
            scaled_x = f"(CAST(x AS DOUBLE) + {off!r}) * {sc!r}" if abs(off) > 1e-12 else f"(CAST(x AS DOUBLE) * {sc!r})"
            idempotent_guard = abs(sc) < 1e-3 and abs(off) <= 1e-12
            whens: list[str] = []
            if s_vals:
                whens.append(f"WHEN x IS NULL OR x IN ({lit_list}) THEN NULL")
            else:
                whens.append("WHEN x IS NULL THEN NULL")
            if idempotent_guard:
                whens.append("WHEN ABS(CAST(x AS DOUBLE)) <= 1.0 THEN CAST(x AS DOUBLE)")
            whens.append(f"ELSE {scaled_x}")
            body = "CASE " + " ".join(whens) + " END"
        else:
            body = f"CASE WHEN x IN ({lit_list}) THEN NULL ELSE x END"

        select_parts.append(f"list_transform(src.{q}, lambda x: {body}) AS {q}")

    sql = (
        f"SELECT {', '.join(select_parts)} "
        f"FROM read_parquet({aplist}, union_by_name=true) AS src"
    )
    return sql, scaled_arrays_meta


def _mount_focus_cohort_views(
    con: duckdb.DuckDBPyConnection,
    meta: dict[str, Any],
    *,
    active_cohort_recipe: dict[str, Any] | Any | None,
    has_l1: bool,
    has_l2: bool,
    defer_views: bool,
) -> None:
    """OPT-09: 在 `:memory:` DuckDB 中零拷贝挂载 `v_focus_cohort` 与跨层对齐视图 `v_focus_segment_window`。"""
    if active_cohort_recipe is None:
        return
    if hasattr(active_cohort_recipe, "model_dump"):
        recipe_dict = dict(active_cohort_recipe.model_dump(mode="json"))
    elif isinstance(active_cohort_recipe, dict):
        recipe_dict = dict(active_cohort_recipe)
    else:
        return

    base_view = str(recipe_dict.get("base_view") or "v_l1_srs_valid").strip().lower()
    raw_where = str(recipe_dict.get("where_sql") or "TRUE").strip()
    if not base_view or not raw_where:
        return

    from ..agent.focus_cohort import validate_cohort_where_sql
    from ..safe_sql import analyze_and_validate_readonly_sql

    clean_where = validate_cohort_where_sql(raw_where, base_view=base_view)

    avail_views = list(meta.get("available_views") or [])
    if base_view not in avail_views:
        meta["focus_cohort_warning"] = f"base_view {base_view!r} not mounted in current session"
        return

    recipes = meta.get("_view_recipes") or {}
    base_rec = recipes.get(base_view)
    base_cols: list[str] = list((base_rec or {}).get("columns") or [])
    if not base_cols and not defer_views:
        try:
            base_cols = [str(r[0]) for r in con.execute(f"DESCRIBE {base_view}").fetchall()]
        except Exception:
            base_cols = []
    base_cols_low = {c.lower() for c in base_cols}

    eff_where = f"({clean_where})"
    anchor_win = recipe_dict.get("anchor_window")
    if isinstance(anchor_win, (list, tuple)) and len(anchor_win) == 2 and "ts_epoch_ms" in base_cols_low:
        try:
            t0_w, t1_w = float(anchor_win[0]), float(anchor_win[1])
            lo_w, hi_w = (t0_w, t1_w) if t0_w <= t1_w else (t1_w, t0_w)
            eff_where = (
                f"({eff_where}) AND (TRY_CAST(ts_epoch_ms AS DOUBLE) >= {lo_w!r} "
                f"AND TRY_CAST(ts_epoch_ms AS DOUBLE) <= {hi_w!r})"
            )
        except (TypeError, ValueError):
            pass

    key_grain = str(recipe_dict.get("key_grain") or "record").strip().lower()
    if defer_views:
        # 轻量模式（如 Workspace Brief 快照）：用窄列配方计数并登记可用视图，避免 4,000 列全表绑定
        row_cnt: int | None = None
        if isinstance(base_rec, dict):
            try:
                ref_plan = analyze_and_validate_readonly_sql(
                    f"SELECT 1 FROM {base_view} WHERE {eff_where}",
                    enforce_dbm_guard=False,
                )
                base_ci = {c.lower(): c for c in base_cols}
                needed = [base_ci[c.lower()] for c in sorted(ref_plan.referenced_columns) if c.lower() in base_ci]
                if not needed and base_cols:
                    needed = [base_cols[0]]
                narrow_sql = build_narrow_recipe_select_sql(base_rec, needed)
                cnt_row = con.execute(f"SELECT COUNT(*) FROM ({narrow_sql}) AS __fc WHERE {eff_where}").fetchone()
                row_cnt = int(cnt_row[0] or 0) if cnt_row else 0
            except Exception as exc:
                meta["focus_cohort_warning"] = str(exc)
                return
        if "v_focus_cohort" not in avail_views:
            avail_views.append("v_focus_cohort")
        if has_l1 and has_l2 and "v_focus_segment_window" not in avail_views:
            avail_views.append("v_focus_segment_window")
        meta["available_views"] = avail_views
        meta["focus_cohort_rows"] = row_cnt
        meta["focus_cohort_recipe"] = {
            **recipe_dict,
            "base_view": base_view,
            "where_sql": clean_where,
            "row_count": row_cnt,
        }
        if base_cols:
            meta["focus_cohort_columns"] = list(base_cols)
        return

    # 完整视图模式：挂载零拷贝 TEMP VIEW `v_focus_cohort` 与（双层挂载时）`v_focus_segment_window`（fail-soft）
    try:
        con.execute(f"CREATE OR REPLACE TEMP VIEW v_focus_cohort AS SELECT * FROM {base_view} WHERE {eff_where};")
        fc_cnt_row = con.execute("SELECT COUNT(*) FROM v_focus_cohort").fetchone()
        fc_rows = int(fc_cnt_row[0] or 0) if fc_cnt_row else 0
        fc_cols = [str(r[0]) for r in con.execute("DESCRIBE v_focus_cohort").fetchall()]
        fc_cols_low = {c.lower() for c in fc_cols}

        if "v_focus_cohort" not in avail_views:
            avail_views.append("v_focus_cohort")
        meta["focus_cohort_rows"] = fc_rows
        meta["focus_cohort_columns"] = fc_cols
        meta["focus_cohort_recipe"] = {
            **recipe_dict,
            "base_view": base_view,
            "where_sql": clean_where,
            "row_count": fc_rows,
        }

        if has_l1 and has_l2 and "v_segment_window" in avail_views:
            sw_cols = [str(r[0]) for r in con.execute("DESCRIBE v_segment_window").fetchall()]
            sw_cols_low = {c.lower() for c in sw_cols}
            direct_sw = base_view == "v_segment_window"
            if not direct_sw:
                try:
                    ref_plan = analyze_and_validate_readonly_sql(
                        f"SELECT 1 FROM {base_view} WHERE {eff_where}",
                        enforce_dbm_guard=False,
                    )
                    ref_cols = set(ref_plan.referenced_columns)
                    direct_sw = bool(ref_cols) and all(c.lower() in sw_cols_low for c in ref_cols)
                except Exception:
                    direct_sw = False

            if direct_sw:
                con.execute(
                    f"CREATE OR REPLACE TEMP VIEW v_focus_segment_window AS "
                    f"SELECT * FROM v_segment_window WHERE {eff_where};"
                )
            else:
                join_preds: list[str] = []
                if "dataset_id" in fc_cols_low and "dataset_id" in sw_cols_low:
                    join_preds.append("sw.dataset_id = fc.dataset_id")
                if "cell_key" in fc_cols_low and "cell_key" in sw_cols_low:
                    join_preds.append("sw.cell_key = fc.cell_key")
                if "crnti" in fc_cols_low and "crnti" in sw_cols_low:
                    join_preds.append("TRIM(CAST(sw.crnti AS VARCHAR)) = TRIM(CAST(fc.crnti AS VARCHAR))")
                if key_grain not in ("ue", "crnti"):
                    if base_view.startswith("v_l1") and "ts_epoch_ms" in fc_cols_low and "l1_ts_epoch_ms" in sw_cols_low:
                        join_preds.append("(sw.l1_ts_epoch_ms IS NOT NULL AND sw.l1_ts_epoch_ms = fc.ts_epoch_ms)")
                    elif base_view.startswith("v_l2") and "ts_epoch_ms" in fc_cols_low and "ts_epoch_ms" in sw_cols_low:
                        join_preds.append("(sw.ts_epoch_ms IS NOT NULL AND sw.ts_epoch_ms = fc.ts_epoch_ms)")
                where_join = " AND ".join(join_preds) if join_preds else "TRUE"
                con.execute(
                    f"CREATE OR REPLACE TEMP VIEW v_focus_segment_window AS "
                    f"SELECT sw.* FROM v_segment_window sw "
                    f"WHERE EXISTS (SELECT 1 FROM v_focus_cohort fc WHERE {where_join});"
                )

            sw_cnt_row = con.execute("SELECT COUNT(*) FROM v_focus_segment_window").fetchone()
            meta["focus_segment_window_rows"] = int(sw_cnt_row[0] or 0) if sw_cnt_row else 0
            meta["focus_segment_window_columns"] = sw_cols
            if "v_focus_segment_window" not in avail_views:
                avail_views.append("v_focus_segment_window")

        meta["available_views"] = avail_views
    except Exception as exc:
        meta["focus_cohort_warning"] = str(exc)


@contextmanager
def open_session_duckdb(
    db: MetadataDB,
    *,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    catalog_sentinels: dict[str, list[int | float]] | None = None,
    catalog: Any | None = None,
    scale_offset_map: dict[str, tuple[float, float] | tuple[float, float, str]] | None = None,
    threads: int = 2,
    memory_limit: str = "2GB",
    defer_views: bool = False,
    active_cohort_recipe: dict[str, Any] | Any | None = None,
) -> Iterator[tuple[duckdb.DuckDBPyConnection, dict[str, Any]]]:
    """构建独立 `:memory:` DuckDB 实例并动态挂载多物理粒度安全视图家族（含时间四元组、哨兵+缩放、防稀释视图与 OPT-09 焦点子集视图）。"""
    l1_main_paths: list[str] = []
    l1_arr_paths: list[str] = []
    l2_main_paths: list[str] = []
    l1_ds_ids: set[str] = set()
    l2_ds_ids: set[str] = set()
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
                    l2_ds_ids.add(did)
            else:
                if mp and Path(mp).exists():
                    l1_main_paths.append(mp)
                    l1_ds_ids.add(did)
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
            "auto_detected_sentinels": {},
            "active_vector_dims": {},
            "scaled_columns": {},
            "available_views": [],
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
                except Exception as exc:
                    if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
                        raise
                    has_ambr_join = False

        if l1_main_paths:
            l1_schema = _get_unified_schema(con, l1_main_paths)
            cols = [c for c, _ in l1_schema]
            cols_set = set(cols)
            plist = _parquet_list_sql(l1_main_paths)
            read_src_sql = (
                f"read_parquet({plist})" if len(l1_main_paths) == 1 else f"read_parquet({plist}, union_by_name=true)"
            )
            scope_where = _build_scope_where(scope, cols_set)

            # 1) 合并字典哨兵（含 CODE_AGENT & array_families）、会话排除值与 scale/offset 映射
            merged_sentinels, col_scales, raw_sent_map = _resolve_sentinels_and_scales(
                cols,
                source_type="l1_srs",
                catalog=catalog,
                catalog_sentinels=catalog_sentinels,
                scale_offset_map=scale_offset_map,
                scope=scope,
            )

            # 2) 残余 UNMAPPED_FIELD >=16-bit 硬件边界极值自动哨兵探测（绝不误杀 -1 / 255）
            auto_sentinels = _detect_unmapped_auto_sentinels(
                con,
                l1_main_paths,
                l1_schema,
                read_src_sql=read_src_sql,
                existing_sentinels=merged_sentinels,
                catalog=catalog,
                cancel_token=cancel_token,
            )
            meta["auto_detected_sentinels"] = auto_sentinels
            for col_a, info_a in auto_sentinels.items():
                s_list = list(info_a.get("sentinels") or [])
                if s_list:
                    existing = list(merged_sentinels.get(col_a, []))
                    for sv in s_list:
                        if sv not in existing:
                            existing.append(sv)
                    merged_sentinels[col_a] = existing

            for col_s, (sc, off, unit) in col_scales.items():
                meta["scaled_columns"][col_s] = {"scale": float(sc), "offset": float(off), "unit": str(unit)}

            # 3) 动态活跃空间流维数 [0..K-1] 探测与跨流极差列
            active_vec_dims, active_bf_cols = _detect_active_vector_dims(
                con,
                l1_main_paths,
                cols,
                read_src_sql=read_src_sql,
                merged_sentinels=merged_sentinels,
                l1_arr_paths=l1_arr_paths,
                cancel_token=cancel_token,
            )
            meta["active_vector_dims"] = active_vec_dims
            bf_spread_expr, bf_min_expr = _build_bfgain_spread_exprs(
                active_bf_cols,
                merged_sentinels=merged_sentinels,
                scale_offset_map=col_scales,
            )
            l1_derived_map = {
                "bfgain_stream_spread_db": bf_spread_expr,
                "bfgain_min_stream_val": bf_min_expr,
            }

            ue_layer_cond = "AND (src.ueLayerNum IN (1, 2, 4, 8) OR src.ueLayerNum IS NULL)" if "ueLayerNum" in cols_set else ""
            l1_crnti_col = next((c for c in cols if c.lower() == "crnti"), "crnti")
            ambr_join_sql = (
                f"LEFT JOIN __l2_crnti_ambr_map am ON src.dataset_id = am.ds_key AND TRY_CAST(src.{sql_ident(l1_crnti_col)} AS BIGINT) = am.crnti_key"
                if has_ambr_join
                else ""
            )

            valid_where_sql = f"src.flow_status = 'VALID_FLOW' {ue_layer_cond} AND ({scope_where})"
            tq_extra_l1 = [c for c in _TIME_QUAD_COLS if c not in cols_set]
            spread_extra_l1 = [c for c in _L1_STREAM_SPREAD_COLS if c not in cols_set]

            meta["l1_columns"] = list(cols) + (["ambr"] if has_ambr_join else []) + tq_extra_l1 + spread_extra_l1

            l1_valid_full_cols = (
                ["role_arm", "alias_label"]
                + (["ambr"] if has_ambr_join else [])
                + tq_extra_l1
                + spread_extra_l1
                + list(cols)
            )
            l1_raw_full_cols = (
                ["role_arm", "alias_label"]
                + (["ambr"] if has_ambr_join else [])
                + tq_extra_l1
                + list(cols)
            )

            l1_valid_recipe = {
                "read_src_sql": read_src_sql,
                "columns": l1_valid_full_cols,
                "raw_columns": list(cols),
                "has_ambr_join": has_ambr_join,
                "ambr_join_sql": ambr_join_sql,
                "merged_sentinels": merged_sentinels,
                "scale_offset_map": col_scales,
                "derived_sql_map": l1_derived_map,
                "time_quad_ctx": {"cols_set": list(cols_set), "is_l2": False},
                "where_sql": valid_where_sql,
            }
            meta["_view_recipes"]["v_l1_srs_valid"] = l1_valid_recipe
            meta["_view_recipes"]["v_l1_srs_resource"] = dict(l1_valid_recipe)
            meta["_view_recipes"]["v_l1_srs_raw"] = {
                "read_src_sql": read_src_sql,
                "columns": l1_raw_full_cols,
                "raw_columns": list(cols),
                "has_ambr_join": has_ambr_join,
                "ambr_join_sql": ambr_join_sql,
                "merged_sentinels": {},
                "scale_offset_map": {},
                "derived_sql_map": {},
                "time_quad_ctx": {"cols_set": list(cols_set), "is_l2": False},
                "where_sql": scope_where,
            }
            meta["_view_recipes"]["v_audit_rows"] = {
                "read_src_sql": read_src_sql,
                "columns": ["role_arm", "alias_label"] + list(cols),
                "raw_columns": list(cols),
                "has_ambr_join": False,
                "ambr_join_sql": "",
                "merged_sentinels": {},
                "scale_offset_map": {},
                "derived_sql_map": {},
                "time_quad_ctx": None,
                "where_sql": "src.flow_status != 'VALID_FLOW' OR src.csv_structure_status != 'COMPLETE'",
            }

            sr_default_scs = resolve_session_scs_khz(db, None, dataset_ids, None)
            sr_sql, sr_cols = _build_l1_sounding_round_sql(
                read_src_sql=read_src_sql,
                cols=cols,
                where_sql=valid_where_sql,
                has_ambr_join=has_ambr_join,
                ambr_join_sql=ambr_join_sql,
                merged_sentinels=merged_sentinels,
                scale_offset_map=col_scales,
                active_bf_cols=active_bf_cols,
                default_scs_khz=sr_default_scs,
            )
            meta["_view_recipes"]["v_l1_ue_sounding_round"] = {
                "read_src_sql": read_src_sql,
                "columns": sr_cols,
                "full_select_sql": sr_sql,
                "has_ambr_join": has_ambr_join,
                "ambr_join_sql": ambr_join_sql,
                "merged_sentinels": {},
                "where_sql": valid_where_sql,
            }

            tf_sql, tf_cols = _build_l1_timefreq_ni_sql(
                read_src_sql=read_src_sql,
                cols=cols,
                where_sql=valid_where_sql,
                merged_sentinels=merged_sentinels,
                scale_offset_map=col_scales,
            )
            meta["_view_recipes"]["v_l1_timefreq_ni"] = {
                "read_src_sql": read_src_sql,
                "columns": tf_cols,
                "full_select_sql": tf_sql,
                "has_ambr_join": False,
                "ambr_join_sql": "",
                "merged_sentinels": {},
                "where_sql": valid_where_sql,
            }

            meta["available_views"].extend(
                [
                    "v_l1_srs_valid",
                    "v_l1_srs_resource",
                    "v_l1_srs_raw",
                    "v_l1_ue_sounding_round",
                    "v_l1_timefreq_ni",
                    "v_audit_rows",
                ]
            )
            if l1_arr_paths:
                meta["available_views"].append("v_l1_srs_arrays")

            if not defer_views:
                raw_view_sql = build_narrow_recipe_select_sql(meta["_view_recipes"]["v_l1_srs_raw"], None)
                con.execute(f"CREATE TEMP VIEW v_l1_srs_raw AS {raw_view_sql};")

                valid_view_sql = build_narrow_recipe_select_sql(meta["_view_recipes"]["v_l1_srs_valid"], None)
                con.execute(f"CREATE TEMP VIEW v_l1_srs_valid AS {valid_view_sql};")
                con.execute("CREATE TEMP VIEW v_l1_srs_resource AS SELECT * FROM v_l1_srs_valid;")

                con.execute(f"CREATE TEMP VIEW v_l1_ue_sounding_round AS {sr_sql};")
                con.execute(f"CREATE TEMP VIEW v_l1_timefreq_ni AS {tf_sql};")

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
                    arr_view_sql, scaled_arr_meta = _build_arrays_view_sql(
                        con,
                        l1_arr_paths,
                        catalog=catalog,
                        raw_sent_map=raw_sent_map,
                        scale_offset_map=scale_offset_map,
                    )
                    meta["scaled_columns"].update(scaled_arr_meta)
                    con.execute(f"CREATE TEMP VIEW v_l1_srs_arrays AS {arr_view_sql};")

        if l2_main_paths:
            l2_cols = l2_cols_pre or _get_unified_columns(con, l2_main_paths)
            l2_cols_set = set(l2_cols)
            l2_plist = _parquet_list_sql(l2_main_paths)
            l2_read_src_sql = (
                f"read_parquet({l2_plist})" if len(l2_main_paths) == 1 else f"read_parquet({l2_plist}, union_by_name=true)"
            )
            if l1_main_paths:
                from .etl_l2_537 import build_l2_cycle_offset_sql, detect_l2_cycle_offsets_duckdb

                _l2_off, _l2_cslots = detect_l2_cycle_offsets_duckdb(
                    con, l1_read_src_sql=read_src_sql, l1_cols=cols,
                    l2_read_src_sql=l2_read_src_sql, l2_cols=l2_cols,
                    scs_khz=sr_default_scs, l1_paths=l1_main_paths, l2_paths=l2_main_paths,
                )
                _l2_off_expr = build_l2_cycle_offset_sql(_l2_off, cycle_slots=_l2_cslots, src_alias="__l2_src")
                if _l2_off_expr:
                    l2_read_src_sql = f"(SELECT __l2_src.* REPLACE ({_l2_off_expr} AS radio_slot) FROM {l2_read_src_sql} AS __l2_src)"
                    meta["l2_cycle_offsets"] = {str(k): int(v) for k, v in _l2_off.items()}
            l2_scope_where = _build_scope_where(scope, l2_cols_set)

            l2_sentinels, l2_scales, _ = _resolve_sentinels_and_scales(
                l2_cols,
                source_type="l2_537",
                catalog=catalog,
                catalog_sentinels=None,
                scale_offset_map=None,
                scope=scope,
            )
            for col_s, (sc, off, unit) in l2_scales.items():
                meta["scaled_columns"][col_s] = {"scale": float(sc), "offset": float(off), "unit": str(unit)}

            l2_derived_map = _build_l2_derived_exprs(l2_cols)
            tq_extra_l2 = [c for c in _TIME_QUAD_COLS if c not in l2_cols_set]
            der_extra_l2 = [c for c in _L2_DERIVED_COLS if c not in l2_cols_set]
            meta["l2_columns"] = list(l2_cols) + tq_extra_l2 + der_extra_l2

            l2_full_cols = ["role_arm", "alias_label"] + tq_extra_l2 + der_extra_l2 + list(l2_cols)
            l2_recipe = {
                "read_src_sql": l2_read_src_sql,
                "columns": l2_full_cols,
                "raw_columns": list(l2_cols),
                "has_ambr_join": False,
                "ambr_join_sql": "",
                "merged_sentinels": l2_sentinels,
                "scale_offset_map": l2_scales,
                "derived_sql_map": l2_derived_map,
                "time_quad_ctx": {"cols_set": list(l2_cols_set), "is_l2": True},
                "where_sql": l2_scope_where,
            }
            meta["_view_recipes"]["v_l2_537_valid"] = l2_recipe
            meta["_view_recipes"]["v_l2_537_tti"] = dict(l2_recipe)
            meta["available_views"].extend(["v_l2_537_valid", "v_l2_537_tti"])

            if not defer_views:
                l2_view_sql = build_narrow_recipe_select_sql(l2_recipe, None)
                con.execute(f"CREATE TEMP VIEW v_l2_537_valid AS {l2_view_sql};")
                con.execute("CREATE TEMP VIEW v_l2_537_tti AS SELECT * FROM v_l2_537_valid;")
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

        if l1_main_paths and l2_main_paths:
            meta["available_views"].append("v_segment_window")

        # V-72: 解析并记录当前会话 SCS (15/30 kHz)，供下游统计/时序/绘图工具统一消费
        session_scs = 30
        if not defer_views:
            for _scs_view in ("v_l1_srs_valid", "v_l2_537_valid"):
                if _scs_view in meta["available_views"]:
                    try:
                        _scs_row = con.execute(
                            f"SELECT TRY_CAST(scs_khz AS INTEGER) FROM {_scs_view} WHERE scs_khz IS NOT NULL LIMIT 1"
                        ).fetchone()
                        if _scs_row and _scs_row[0] is not None and int(_scs_row[0]) >= 15:
                            session_scs = int(_scs_row[0])
                            break
                    except Exception:
                        pass
        if session_scs == 30:
            for _did in dataset_ids:
                _ds_obj = db.get_dataset(_did)
                if _ds_obj is not None and getattr(_ds_obj, "scs_khz", None):
                    _cand_scs = int(_ds_obj.scs_khz)
                    if _cand_scs >= 15:
                        session_scs = _cand_scs
                        break
        meta["scs_khz"] = session_scs

        if not defer_views and l1_main_paths and l2_main_paths:
            # V-72: 跨源 ASOF LEFT JOIN 升级 — 当 L1 与 L2 均具备墙钟时间列时按 ts_epoch_ms 严格拉齐
            # （免受 SFN-1024 周期翻转及起始周期偏置如 FD_J4 影响，并在 5000ms 容差与 L1 观测时间窗内防陈旧误配）；
            # 当任一层缺失墙钟列时回退至 radio_slot ASOF JOIN 以保持向后兼容。
            l1_cols_set_sw = set(meta["l1_columns"])
            l2_cols_set_sw = set(meta["l2_columns"])
            l1_ci_sw = {c.lower(): c for c in l1_cols_set_sw}
            l2_ci_sw = {c.lower(): c for c in l2_cols_set_sw}

            l1_has_wall = any(k in l1_ci_sw for k in ("uwtime", "time", "timestamp"))
            l2_has_wall = any(k in l2_ci_sw for k in ("uwtime", "time", "timestamp"))
            l1_has_date = any(k in l1_ci_sw for k in ("uwdate", "date"))
            l2_has_date = any(k in l2_ci_sw for k in ("uwdate", "date"))
            use_ts_asof = bool(
                l1_has_wall
                and l2_has_wall
                and "ts_epoch_ms" in l1_cols_set_sw
                and "ts_epoch_ms" in l2_cols_set_sw
            )

            if use_ts_asof:
                if l1_has_date == l2_has_date:
                    l1_jts_expr = "TRY_CAST(ts_epoch_ms AS DOUBLE)"
                    l2_jts_expr = "TRY_CAST(ts_epoch_ms AS DOUBLE)"
                else:
                    l1_jts_expr = "(TRY_CAST(ts_epoch_ms AS DOUBLE) % 86400000.0)"
                    l2_jts_expr = "(TRY_CAST(ts_epoch_ms AS DOUBLE) % 86400000.0)"
                l1_valid_cond = (
                    "(l1.__join_ts IS NOT NULL "
                    "AND b.l1_min_ts IS NOT NULL AND b.l1_max_ts IS NOT NULL "
                    "AND l2.__join_ts >= b.l1_min_ts AND l2.__join_ts <= b.l1_max_ts "
                    "AND (l2.__join_ts - l1.__join_ts) >= 0.0 "
                    "AND (l2.__join_ts - l1.__join_ts) <= 5000.0)"
                )
                overlap_expr = (
                    "(b.l1_min_ts IS NOT NULL AND b.l1_max_ts IS NOT NULL "
                    "AND l2.__join_ts IS NOT NULL "
                    "AND l2.__join_ts >= b.l1_min_ts AND l2.__join_ts <= b.l1_max_ts)"
                )
                gap_expr = f"CASE WHEN {l1_valid_cond} THEN (l2.__join_ts - l1.__join_ts) ELSE NULL END"
            else:
                l1_jts_expr = "TRY_CAST(radio_slot AS DOUBLE)"
                l2_jts_expr = "TRY_CAST(radio_slot AS DOUBLE)"
                l1_valid_cond = "(l1.__join_ts IS NOT NULL)"
                overlap_expr = "(l1.__join_ts IS NOT NULL)"
                gap_expr = "CAST(NULL AS DOUBLE)"

            l1_core_cols = (
                "radio_slot",
                "usrRsrp",
                "srsUeNiDb",
                "preSinr",
                "postSinrPerUe[0]",
                "postSinrPerUe[1]",
                "postSinrPerUe[2]",
                "postSinrPerUe[3]",
                "instBfSinrGain[0]",
                "instBfSinrGain[1]",
                "instBfSinrGain[2]",
                "instBfSinrGain[3]",
                "bfgain_stream_spread_db",
                "codeUsrSpfFlag",
                "taValue",
                "ueLayerNum",
                "freqUserRbNum",
                "bwpId",
            )
            l2_core_cols = (
                "radio_slot",
                "suRank",
                "schRank",
                "schedRank",
                "cw0SuMcs",
                "tb0SchMcs",
                "ulMcs",
                "dlMcs",
                "tb0TbByteLength",
                "tb1TbByteLength",
                "tb_total_bytes",
                "allocRbNum",
                "rbNum",
                "se_byte_per_rb",
                "bler",
                "bler_pct",
                "schErrCode",
                "schType",
                "weightTypeDlsch",
                "suOrMuFlag",
                "harqNackFlag",
                "tb0AckNack",
                "taCmd",
            )

            l2_ambr_c = l2_ci_sw.get("ambr") or l2_ci_sw.get("ueambr") or l2_ci_sw.get("dlambr")
            if l2_ambr_c:
                ambr_proj_expr = f"CAST(l2.{sql_ident(l2_ambr_c)} AS VARCHAR) AS ambr"
            elif "ambr" in l1_cols_set_sw:
                ambr_proj_expr = f"CASE WHEN {l1_valid_cond} THEN CAST(l1.ambr AS VARCHAR) ELSE NULL END AS ambr"
            else:
                ambr_proj_expr = "CAST(NULL AS VARCHAR) AS ambr"

            sw_selects: list[str] = [
                "l2.dataset_id",
                "l2.role_arm",
                "l2.alias_label",
                "l2.cell_key",
                "l2.crnti",
                ambr_proj_expr,
                "l2.ts_epoch_ms" if "ts_epoch_ms" in l2_cols_set_sw else "CAST(NULL AS DOUBLE) AS ts_epoch_ms",
                "l2.wall_time_hms" if "wall_time_hms" in l2_cols_set_sw else "CAST(NULL AS VARCHAR) AS wall_time_hms",
                f"CASE WHEN {l1_valid_cond} THEN l1.ts_epoch_ms ELSE NULL END AS l1_ts_epoch_ms"
                if "ts_epoch_ms" in l1_cols_set_sw
                else "CAST(NULL AS DOUBLE) AS l1_ts_epoch_ms",
                f"CASE WHEN {l1_valid_cond} THEN l1.wall_time_hms ELSE NULL END AS l1_wall_time_hms"
                if "wall_time_hms" in l1_cols_set_sw
                else "CAST(NULL AS VARCHAR) AS l1_wall_time_hms",
                f"{gap_expr} AS l2_l1_gap_ms",
                f"{overlap_expr} AS in_l1_l2_overlap",
            ]
            emitted_names: set[str] = {
                "dataset_id",
                "role_arm",
                "alias_label",
                "cell_key",
                "crnti",
                "ambr",
                "ts_epoch_ms",
                "wall_time_hms",
                "l1_ts_epoch_ms",
                "l1_wall_time_hms",
                "l2_l1_gap_ms",
                "in_l1_l2_overlap",
            }

            for c in l2_core_cols:
                real_c = c if c in l2_cols_set_sw else l2_ci_sw.get(c.lower())
                if not real_c:
                    continue
                pref_name = f"l2_537__{c}"
                if pref_name.lower() not in emitted_names:
                    sw_selects.append(f"l2.{sql_ident(real_c)} AS {sql_ident(pref_name)}")
                    emitted_names.add(pref_name.lower())
                if c != "radio_slot" and c.lower() not in emitted_names:
                    sw_selects.append(f"l2.{sql_ident(real_c)} AS {sql_ident(c)}")
                    emitted_names.add(c.lower())

            for c in l1_core_cols:
                real_c = c if c in l1_cols_set_sw else l1_ci_sw.get(c.lower())
                if not real_c:
                    continue
                pref_name = f"l1_srs__{c}"
                l1_val_expr = f"CASE WHEN {l1_valid_cond} THEN l1.{sql_ident(real_c)} ELSE NULL END"
                if pref_name.lower() not in emitted_names:
                    sw_selects.append(f"{l1_val_expr} AS {sql_ident(pref_name)}")
                    emitted_names.add(pref_name.lower())
                if c != "radio_slot" and c.lower() not in emitted_names:
                    sw_selects.append(f"{l1_val_expr} AS {sql_ident(c)}")
                    emitted_names.add(c.lower())

            _sw_ds_key = "dataset_id" if (l1_ds_ids & l2_ds_ids) else "role_arm"
            con.execute(
                f"""
                CREATE TEMP VIEW v_segment_window AS
                WITH __sw_l2 AS (
                    SELECT
                        *,
                        TRIM(CAST(crnti AS VARCHAR)) AS __crnti_key,
                        {l2_jts_expr} AS __join_ts
                    FROM v_l2_537_valid
                ),
                __sw_l1 AS (
                    SELECT
                        *,
                        TRIM(CAST(crnti AS VARCHAR)) AS __crnti_key,
                        {l1_jts_expr} AS __join_ts
                    FROM v_l1_srs_valid
                    WHERE ({l1_jts_expr}) IS NOT NULL
                ),
                __sw_l1_bounds AS (
                    SELECT
                        {_sw_ds_key} AS __ds_key,
                        MIN(__join_ts) AS l1_min_ts,
                        MAX(__join_ts) AS l1_max_ts
                    FROM __sw_l1
                    GROUP BY 1
                )
                SELECT
                    {", ".join(sw_selects)}
                FROM __sw_l2 l2
                LEFT JOIN __sw_l1_bounds b
                  ON l2.{_sw_ds_key} = b.__ds_key
                ASOF LEFT JOIN __sw_l1 l1
                  ON l2.{_sw_ds_key} = l1.{_sw_ds_key}
                 AND l2.cell_key = l1.cell_key
                 AND l2.__crnti_key = l1.__crnti_key
                 AND l2.__join_ts >= l1.__join_ts;
                """
            )

        if active_cohort_recipe is not None:
            try:
                _mount_focus_cohort_views(
                    con,
                    meta,
                    active_cohort_recipe=active_cohort_recipe,
                    has_l1=bool(l1_main_paths),
                    has_l2=bool(l2_main_paths),
                    defer_views=defer_views,
                )
            except Exception as exc:
                if cancel_token is not None and cancel_token.is_interrupt_exception(exc):
                    raise
                meta["focus_cohort_warning"] = str(exc)

        if cancel_token is not None:
            cancel_token.check()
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


def resolve_session_scs_khz(
    db: MetadataDB | None,
    con: duckdb.DuckDBPyConnection | None,
    dataset_ids: list[str] | tuple[str, ...] | None = None,
    meta: dict[str, Any] | None = None,
) -> int:
    """统一解析当前会话/数据集的子载波间隔 SCS (kHz)：
    当传入具体 dataset_ids（例如混频 SCS A/B 中的单臂 [did]）时，优先按目标 dataset_id 从 MetadataDB / DuckDB 视图解析，
    再回退全局 meta['scs_khz'] 与未过滤 DuckDB 视图，缺省 30。
    """
    ds_list = [str(d) for d in (dataset_ids or []) if d]
    if ds_list:
        if db is not None:
            for did in ds_list:
                try:
                    ds_obj = db.get_dataset(did)
                    if ds_obj is not None and getattr(ds_obj, "scs_khz", None):
                        v = int(ds_obj.scs_khz)
                        if v >= 15:
                            return v
                except Exception:
                    continue
        if con is not None:
            in_lits = ", ".join("'" + did.replace("'", "''") + "'" for did in ds_list)
            for view_name in ("v_l1_srs_valid", "v_l1_srs_raw", "v_l2_537_valid"):
                try:
                    row = con.execute(
                        f"SELECT TRY_CAST(scs_khz AS INTEGER) FROM {view_name} "
                        f"WHERE dataset_id IN ({in_lits}) AND scs_khz IS NOT NULL LIMIT 1"
                    ).fetchone()
                    if row and row[0] is not None and int(row[0]) >= 15:
                        return int(row[0])
                except Exception:
                    continue
    if meta and meta.get("scs_khz"):
        try:
            v = int(meta["scs_khz"])
            if v >= 15:
                return v
        except (TypeError, ValueError):
            pass
    if con is not None:
        for view_name in ("v_l1_srs_valid", "v_l1_srs_raw", "v_l2_537_valid"):
            try:
                row = con.execute(
                    f"SELECT TRY_CAST(scs_khz AS INTEGER) FROM {view_name} WHERE scs_khz IS NOT NULL LIMIT 1"
                ).fetchone()
                if row and row[0] is not None and int(row[0]) >= 15:
                    return int(row[0])
            except Exception:
                continue
    return 30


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
