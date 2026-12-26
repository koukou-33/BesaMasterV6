"""SQL AST entity-whitelist extraction, timestamp redaction, and coaxial auto-delta helpers.

Extracted from `drilldown_and_sql.py` to keep both modules modular and well under the 2,500-line ceiling.
Uses DuckDB's native C++ `json_serialize_sql(?)` AST parser (zero external dependency, 100% DuckDB dialect).
"""

from __future__ import annotations

import json
import re
import threading
from typing import Any, Callable

import duckdb

_AST_CONN_TLS = threading.local()

_HMS_EXTRACT_RE = re.compile(r"\b(\d{1,2}:\d{2}:\d{2})\b")

# Match ts_epoch_ms comparison clauses (e.g. `ts_epoch_ms >= 1791682434000 AND ts_epoch_ms <= 1791682464000`,
# `ts_epoch_ms BETWEEN 1791682434000 AND 1791682464000`, `ts_epoch_ms = 1791682434000`, etc.)
_TS_EPOCH_BETWEEN_RE = re.compile(
    r"\b(?:[A-Za-z_][A-Za-z0-9_]*\.)?ts_epoch_ms\s+BETWEEN\s+\d{10,16}(?:\.\d+)?\s+AND\s+\d{10,16}(?:\.\d+)?\b",
    re.IGNORECASE,
)
_TS_EPOCH_CMP_RE = re.compile(
    r"\b(?:[A-Za-z_][A-Za-z0-9_]*\.)?ts_epoch_ms\s*(?:>=|<=|!=|<>|=|>|<)\s*\d{10,16}(?:\.\d+)?\b",
    re.IGNORECASE,
)
_TS_EPOCH_IN_RE = re.compile(
    r"\b(?:[A-Za-z_][A-Za-z0-9_]*\.)?ts_epoch_ms\s+IN\s*\([^)]{1,200}\)",
    re.IGNORECASE,
)
_UNIX_MS_13_RE = re.compile(r"(?<!\d)1[5-9]\d{11}(?!\d)")

_WHERE_ENTITY_COL_TO_BUCKET: dict[str, str] = {
    "symidx": "symIdx",
    "sym_idx": "symIdx",
    "uesympos": "symIdx",
    "ue_sym_pos": "symIdx",
    "resourceid": "resourceId",
    "res_id": "resourceId",
    "bwpid": "bwpId",
    "bwp_id": "bwpId",
    "bwp": "bwpId",
    "ktcidx": "ktcIdx",
    "ktc_idx": "ktcIdx",
    "ktctype": "ktcIdx",
    "combidx": "ktcIdx",
    "crnti": "crnti",
    "ue_crnti": "crnti",
    "user_crnti": "crnti",
    "cell_key": "cell_key",
    "logiccellid": "cell_key",
    "cellid": "cell_key",
    "cell_id": "cell_key",
    "l2phycellinst": "cell_key",
    "ambr": "ambr",
    "ueambr": "ambr",
    "dlambr": "ambr",
    "slot_in_frame": "slot_in_frame",
    "slotinframe": "slot_in_frame",
    "wall_time_hms": "wall_time_hms",
    "uwtime": "wall_time_hms",
    "wall_time": "wall_time_hms",
}

_BEFORE_LABEL_RE = re.compile(
    r"(?:^|[\s_\-\[（(·])"
    r"(?:before|pre|w_ref|ref|baseline|arm\s*a|a组|a臂|"
    r"正常窗|正常基线窗|基线窗|正常|基线|"
    r"劣化前|异常前|突变前|变点前|跳变前|t0\s*前|t0\s*之前|前段|前半|前窗|之前|阶段1|第1段)"
    r"(?:$|[\s_\-\]）)·])",
    re.IGNORECASE,
)
_AFTER_LABEL_RE = re.compile(
    r"(?:^|[\s_\-\[（(·])"
    r"(?:after|post|w_anom|anom|anomaly|arm\s*b|b组|b臂|"
    r"异常窗|异常劣化窗|劣化窗|异常|劣化|"
    r"劣化后|异常后|突变后|变点后|跳变后|t0\s*后|t0\s*之后|后段|后半|后窗|之后|阶段2|第2段)"
    r"(?:$|[\s_\-\]）)·])",
    re.IGNORECASE,
)
_ORDER_TIME_COL_HINTS: tuple[str, ...] = (
    "min_ts", "start_ts", "first_ts", "ts_epoch_ms", "min_time", "start_time",
    "first_time", "wall_time_hms", "min_wall_time", "min_wall", "t_start", "min_sfn", "frmnum", "sfn",
)

_DELTA_PAIR_ENTITY_KEYS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("resourceId", ("resourceid", "res_id")),
    ("cell_key", ("cell_key", "logiccellid", "cellid", "cell_id")),
    ("crnti", ("crnti", "ue_crnti", "user_crnti")),
    ("ambr", ("ambr", "ueambr", "dlambr")),
    ("bwpId", ("bwpid", "bwp_id")),
    ("ueSymPos", ("uesympos", "ue_sym_pos", "symidx", "sym_idx")),
    ("slot_in_frame", ("slot_in_frame", "slotinframe")),
    ("ktcIdx", ("ktcidx", "ktc_idx")),
    ("schRank", ("schrank", "schedrank")),
)

_ARM_COL_ALIASES: tuple[str, ...] = ("role_arm", "arm", "group_arm")
_DATASET_AXIS_ALIASES: tuple[str, ...] = ("dataset_id", "alias_label")


def _get_ast_conn() -> duckdb.DuckDBPyConnection:
    con = getattr(_AST_CONN_TLS, "con", None)
    if con is None:
        con = duckdb.connect(":memory:")
        _AST_CONN_TLS.con = con
    return con


def redact_epoch_ms_in_text(text: str) -> str:
    """Redact raw `ts_epoch_ms` predicates and 13-digit Unix ms literals from display text."""
    s = str(text or "")
    if not s:
        return s
    if "ts_epoch_ms" not in s.lower() and not _UNIX_MS_13_RE.search(s):
        return s
    s = _TS_EPOCH_BETWEEN_RE.sub("时间窗过滤", s)
    s = _TS_EPOCH_CMP_RE.sub("时间窗过滤", s)
    s = _TS_EPOCH_IN_RE.sub("时间窗过滤", s)
    # Collapse duplicate `时间窗过滤 AND 时间窗过滤`
    s = re.sub(r"时间窗过滤(?:\s+AND\s+时间窗过滤)+", "时间窗过滤", s, flags=re.IGNORECASE)
    # Catch any remaining standalone 13-digit Unix epoch ms literals
    s = _UNIX_MS_13_RE.sub("[时间窗]", s)
    return s


def _unwrap_column_name(node: Any) -> str | None:
    """Extract canonical bare column name from a DuckDB AST expression (handling CAST / TRY_CAST)."""
    if not isinstance(node, dict):
        return None
    ntype = node.get("type")
    if ntype == "COLUMN_REF":
        names = node.get("column_names") or []
        if isinstance(names, list) and names:
            return str(names[-1]).strip()
        return None
    if ntype in ("OPERATOR_CAST", "OPERATOR_TRY_CAST"):
        return _unwrap_column_name(node.get("child"))
    return None


def _unwrap_constant_literal(node: Any) -> Any | None:
    """Extract scalar Python literal (int | float | str) from a DuckDB AST constant or unary minus."""
    if not isinstance(node, dict):
        return None
    ntype = node.get("type")
    if ntype == "VALUE_CONSTANT":
        lit = node.get("literal")
        if isinstance(lit, dict):
            kind = str(lit.get("kind") or "").upper()
            txt = lit.get("text")
            if txt is None:
                return None
            txt_s = str(txt).strip()
            if kind in ("INTEGER", "BIGINT", "HUGEINT"):
                try:
                    return int(txt_s)
                except ValueError:
                    return txt_s
            if kind in ("NUMERIC", "DOUBLE", "FLOAT", "DECIMAL"):
                try:
                    fv = float(txt_s)
                    return int(fv) if fv.is_integer() else fv
                except ValueError:
                    return txt_s
            if kind == "STRING":
                return txt_s
            return txt_s
        val = node.get("value")
        if isinstance(val, dict) and not val.get("is_null"):
            raw_v = val.get("value")
            if isinstance(raw_v, bool):
                return None
            if isinstance(raw_v, float) and raw_v.is_integer():
                return int(raw_v)
            return raw_v
        return None
    if ntype == "FUNCTION" and str(node.get("function_name") or "").strip() == "-":
        children = node.get("children") or []
        if len(children) == 1:
            inner = _unwrap_constant_literal(children[0])
            if isinstance(inner, (int, float)) and not isinstance(inner, bool):
                return -inner
    if ntype in ("OPERATOR_CAST", "OPERATOR_TRY_CAST"):
        return _unwrap_constant_literal(node.get("child"))
    return None


def _add_bucket_value(
    buckets: dict[str, list[Any]],
    seen: dict[str, set[str]],
    bname: str,
    raw_v: Any,
    *,
    max_per_bucket: int = 200,
) -> None:
    if raw_v is None or isinstance(raw_v, bool):
        return
    cur = buckets.setdefault(bname, [])
    b_seen = seen.setdefault(bname, set())
    if len(cur) >= max_per_bucket:
        return

    if bname == "wall_time_hms":
        s_raw = str(raw_v).strip()
        mh = _HMS_EXTRACT_RE.search(s_raw)
        if not mh:
            return
        val_norm: Any = mh.group(1)
    elif isinstance(raw_v, float) and raw_v.is_integer():
        val_norm = int(raw_v)
    elif isinstance(raw_v, str):
        s_clean = raw_v.strip()
        if not s_clean:
            return
        if bname in ("symIdx", "resourceId", "bwpId", "ktcIdx", "crnti", "slot_in_frame") and re.fullmatch(r"-?\d+", s_clean):
            val_norm = int(s_clean)
        else:
            val_norm = s_clean
    else:
        val_norm = raw_v

    sv = str(val_norm).strip()
    if not sv:
        return
    if sv not in b_seen:
        b_seen.add(sv)
        cur.append(val_norm)
    if bname == "slot_in_frame":
        rs_cur = buckets.setdefault("radio_slot", [])
        rs_seen = seen.setdefault("radio_slot", set())
        if sv not in rs_seen and len(rs_cur) < max_per_bucket:
            rs_seen.add(sv)
            rs_cur.append(val_norm)
    if bname == "cell_key" and "_" in sv:
        for part in sv.split("_"):
            if part.isdigit() and part not in b_seen and len(cur) < max_per_bucket:
                b_seen.add(part)
                cur.append(part)


def extract_where_entity_literals_from_sql(
    sql: str,
    *,
    max_per_bucket: int = 200,
) -> dict[str, list[Any]]:
    """Extract positive WHERE-clause entity literals (`=`, `IN`, `BETWEEN`, range bounds) via DuckDB AST.

    Skips negated predicates (`NOT (...)`, `!=`, `NOT IN`) so excluded entities are never whitelisted.
    """
    clean_sql = str(sql or "").strip()
    buckets: dict[str, list[Any]] = {}
    seen: dict[str, set[str]] = {}
    if not clean_sql:
        return buckets

    try:
        con = _get_ast_conn()
        row = con.execute("SELECT json_serialize_sql(?)", [clean_sql]).fetchone()
        obj = json.loads(row[0]) if (row and row[0]) else None
    except Exception:
        obj = None

    if not isinstance(obj, dict) or obj.get("error") is not False:
        return buckets

    def _walk_where_expr(expr: Any, *, negated: bool = False) -> None:
        if not isinstance(expr, dict):
            return
        etype = expr.get("type")

        if etype == "OPERATOR_NOT":
            for ch in expr.get("children") or []:
                _walk_where_expr(ch, negated=not negated)
            return

        if etype in ("CONJUNCTION_AND", "CONJUNCTION_OR"):
            for ch in expr.get("children") or []:
                _walk_where_expr(ch, negated=negated)
            return

        if negated:
            return

        if etype in (
            "COMPARE_EQUAL",
            "COMPARE_GREATERTHAN",
            "COMPARE_GREATERTHANOREQUALTO",
            "COMPARE_LESSTHAN",
            "COMPARE_LESSTHANOREQUALTO",
        ):
            col_l = _unwrap_column_name(expr.get("left"))
            lit_r = _unwrap_constant_literal(expr.get("right"))
            col_r = _unwrap_column_name(expr.get("right"))
            lit_l = _unwrap_constant_literal(expr.get("left"))
            col_name = col_l if (col_l and lit_r is not None) else (col_r if (col_r and lit_l is not None) else None)
            lit_val = lit_r if (col_l and lit_r is not None) else lit_l
            if col_name and lit_val is not None:
                bname = _WHERE_ENTITY_COL_TO_BUCKET.get(col_name.lower())
                if bname:
                    _add_bucket_value(buckets, seen, bname, lit_val, max_per_bucket=max_per_bucket)
            return

        if etype == "COMPARE_IN":
            children = expr.get("children") or []
            if len(children) >= 2:
                col_name = _unwrap_column_name(children[0])
                bname = _WHERE_ENTITY_COL_TO_BUCKET.get(col_name.lower()) if col_name else None
                if bname:
                    for item in children[1:]:
                        lit_v = _unwrap_constant_literal(item)
                        if lit_v is not None:
                            _add_bucket_value(buckets, seen, bname, lit_v, max_per_bucket=max_per_bucket)
            return

        if etype == "COMPARE_BETWEEN":
            col_name = _unwrap_column_name(expr.get("input"))
            bname = _WHERE_ENTITY_COL_TO_BUCKET.get(col_name.lower()) if col_name else None
            if bname:
                lo = _unwrap_constant_literal(expr.get("lower"))
                hi = _unwrap_constant_literal(expr.get("upper"))
                if lo is not None:
                    _add_bucket_value(buckets, seen, bname, lo, max_per_bucket=max_per_bucket)
                if hi is not None:
                    _add_bucket_value(buckets, seen, bname, hi, max_per_bucket=max_per_bucket)
                if isinstance(lo, int) and isinstance(hi, int) and 0 < (hi - lo) <= 20:
                    for iv in range(lo, hi + 1):
                        _add_bucket_value(buckets, seen, bname, iv, max_per_bucket=max_per_bucket)
            return

        if etype == "SUBQUERY" or expr.get("class") == "SUBQUERY":
            sq = expr.get("subquery")
            if isinstance(sq, dict):
                _walk_query(sq.get("node"))
            return

        # Recurse into generic wrapper nodes (e.g. parenthesized expressions)
        for key in ("child", "left", "right"):
            sub = expr.get(key)
            if isinstance(sub, dict):
                _walk_where_expr(sub, negated=negated)
        for ch in expr.get("children") or []:
            if isinstance(ch, dict):
                _walk_where_expr(ch, negated=negated)

    def _walk_tref(tref: Any) -> None:
        if not isinstance(tref, dict):
            return
        tt = tref.get("type")
        if tt == "JOIN":
            _walk_tref(tref.get("left"))
            _walk_tref(tref.get("right"))
        elif tt == "SUBQUERY":
            sq = tref.get("subquery")
            if isinstance(sq, dict):
                _walk_query(sq.get("node"))

    def _walk_query(qnode: Any) -> None:
        if not isinstance(qnode, dict):
            return
        ntype = qnode.get("type")
        if ntype == "SELECT_NODE":
            wc = qnode.get("where_clause")
            if isinstance(wc, dict):
                _walk_where_expr(wc, negated=False)
            _walk_tref(qnode.get("from_table"))
        elif ntype in ("SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"):
            _walk_query(qnode.get("left"))
            _walk_query(qnode.get("right"))
            for ch in qnode.get("children") or []:
                _walk_query(ch)
        for cte_entry in ((qnode.get("cte_map") or {}).get("map") or []):
            if isinstance(cte_entry, dict):
                val = cte_entry.get("value") or {}
                _walk_query(val.get("query_node"))

    for stmt in obj.get("statements") or []:
        if isinstance(stmt, dict):
            _walk_query(stmt.get("node"))

    return buckets


def merge_entity_whitelist_buckets(
    base: dict[str, list[Any]] | None,
    extra: dict[str, list[Any]] | None,
    *,
    max_per_bucket: int = 500,
) -> dict[str, list[Any]]:
    """Merge two bucketed entity whitelists preserving order and uniqueness."""
    out: dict[str, list[Any]] = {}
    seen: dict[str, set[str]] = {}
    for src in (base or {}, extra or {}):
        if not isinstance(src, dict):
            continue
        for bname, vals in src.items():
            if not isinstance(vals, list):
                continue
            cur = out.setdefault(bname, [])
            b_seen = seen.setdefault(bname, set())
            for v in vals:
                sv = str(v).strip()
                if not sv or sv in b_seen or len(cur) >= max_per_bucket:
                    continue
                b_seen.add(sv)
                cur.append(v)
    return out


# ---------------- Coaxial Auto-Delta Helpers ----------------


def _extract_row_arm_val(row: dict[str, Any]) -> str | None:
    row_ci = {str(rk).lower(): rv for rk, rv in row.items()}
    for al in _ARM_COL_ALIASES:
        rv = row_ci.get(al)
        if rv is not None and str(rv).strip():
            return str(rv).strip()
    return None


def _extract_row_dataset_val(row: dict[str, Any]) -> str | None:
    row_ci = {str(rk).lower(): rv for rk, rv in row.items()}
    for al in _DATASET_AXIS_ALIASES:
        rv = row_ci.get(al)
        if rv is not None and str(rv).strip():
            return str(rv).strip()
    return None


def _extract_row_entity_signature(row: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    """提取行内关键实体键签名 (resourceId / cell_key / crnti / ueSymPos 等)，用于同轴配对。"""
    sig: list[tuple[str, str]] = []
    row_ci = {str(rk).lower(): rv for rk, rv in row.items()}
    for canon, aliases in _DELTA_PAIR_ENTITY_KEYS:
        for al in aliases:
            if al in row_ci and row_ci[al] is not None and str(row_ci[al]).strip():
                v = row_ci[al]
                sv = str(int(v)) if (isinstance(v, float) and v.is_integer()) else str(v).strip()
                sig.append((canon, sv))
                break
    return tuple(sig)


def _entity_sig_diff_count(
    sig_a: tuple[tuple[str, str], ...],
    sig_b: tuple[tuple[str, str], ...],
) -> int:
    map_a = dict(sig_a)
    map_b = dict(sig_b)
    keys = set(map_a.keys()) | set(map_b.keys())
    return sum(1 for k in keys if map_a.get(k) != map_b.get(k))


def _resolve_ordered_pair(
    row_a: dict[str, Any],
    lbl_a: str,
    row_b: dict[str, Any],
    lbl_b: str,
) -> tuple[bool, bool]:
    """返回 (is_ordered, should_swap)：
    - 若两行存在明确时序/对照先后（before->after、Arm A->Arm B、或行内起始时间/SFN 递增），返回 (True, should_swap)；
    - 若两行属于无向平行实体对比（如 101_1 小区 vs 302_2 小区），返回 (False, False)。
    """
    a_is_before = bool(_BEFORE_LABEL_RE.search(lbl_a)) or lbl_a.strip().upper() == "A"
    a_is_after = bool(_AFTER_LABEL_RE.search(lbl_a)) or lbl_a.strip().upper() == "B"
    b_is_before = bool(_BEFORE_LABEL_RE.search(lbl_b)) or lbl_b.strip().upper() == "A"
    b_is_after = bool(_AFTER_LABEL_RE.search(lbl_b)) or lbl_b.strip().upper() == "B"
    if a_is_before and b_is_after and not a_is_after and not b_is_before:
        return True, False
    if a_is_after and b_is_before and not a_is_before and not b_is_after:
        return True, True

    # Explicit role_arm ordering (handles compound tags like "A · 符号10" vs "B · 符号10")
    arm_a = (_extract_row_arm_val(row_a) or "").upper()
    arm_b = (_extract_row_arm_val(row_b) or "").upper()
    if arm_a == "A" and arm_b == "B":
        return True, False
    if arm_a == "B" and arm_b == "A":
        return True, True

    # Fallback: comparable timestamp / SFN columns
    for hint in _ORDER_TIME_COL_HINTS:
        va_t = None
        vb_t = None
        for rk, rv in row_a.items():
            if str(rk).lower() == hint and rv is not None:
                va_t = rv
                break
        for rk, rv in row_b.items():
            if str(rk).lower() == hint and rv is not None:
                vb_t = rv
                break
        if va_t is not None and vb_t is not None and va_t != vb_t:
            try:
                if isinstance(va_t, (int, float)) and isinstance(vb_t, (int, float)):
                    return True, float(va_t) > float(vb_t)
                sa, sb = str(va_t).strip(), str(vb_t).strip()
                if sa and sb and sa != sb:
                    return True, sa > sb
            except Exception:
                pass
    return False, False


def build_coaxial_small_group_auto_deltas(
    rows: list[dict[str, Any]],
    *,
    skip_lower: frozenset[str],
    is_internal_time_fn: Callable[[str, Any], bool],
    infer_unit_fn: Callable[..., str],
    extract_tw_fn: Callable[[dict[str, Any]], str | None],
    extract_group_tag_fn: Callable[[dict[str, Any]], str],
    catalog: Any | None = None,
    max_group_rows: int = 12,
) -> list[dict[str, Any]]:
    """小分组（2..12 行）同轴同列成对差值自动预注册（Verifier 3.0 Pass 3 + 单轴收敛）。

    - 当结果同时包含 `time_window` 与实体切片列时，严格仅在同实体（且同臂）行间计算时间窗差值；
    - 当结果同时包含 `role_arm`/`dataset_id` 与实体切片列（如 `symIdx`/`resourceId`/`cell_key`）且为多行多维网格时，
      仅输出**固定其余维度、仅变化单一维度**的同轴差值（同切片 Arm B − Arm A 优先，其次同臂跨切片），
      彻底禁止跨臂又跨切片的 C(K,2) 笛卡尔乱配差值！
    """
    if not isinstance(rows, list) or not (2 <= len(rows) <= max_group_rows):
        return []
    clean_rows = [r for r in rows if isinstance(r, dict)]
    if len(clean_rows) < 2:
        return []

    def _row_order_label(row: dict[str, Any], idx: int) -> str:
        tw = extract_tw_fn(row)
        if tw:
            return tw
        tag = extract_group_tag_fn(row).strip("[] ")
        if tag:
            return tag
        for rk, rv in row.items():
            if str(rk).lower() == "label" and rv is not None and str(rv).strip():
                return str(rv).strip()
        return f"组{idx + 1}"

    row_labels = [_row_order_label(r, idx) for idx, r in enumerate(clean_rows)]
    row_display_labels = [
        extract_group_tag_fn(r).strip("[] ") or row_labels[idx]
        for idx, r in enumerate(clean_rows)
    ]
    row_tw_vals = [extract_tw_fn(r) for r in clean_rows]
    distinct_tw_vals = {tw.lower() for tw in row_tw_vals if tw}

    raw_arms = [_extract_row_arm_val(r) for r in clean_rows]
    distinct_arms = {a.lower() for a in raw_arms if a}
    if len(distinct_arms) >= 2:
        row_arm_vals = raw_arms
        has_arm_axis = True
        distinct_arm_cnt = len(distinct_arms)
    else:
        raw_ds = [_extract_row_dataset_val(r) for r in clean_rows]
        distinct_ds = {d.lower() for d in raw_ds if d}
        row_arm_vals = raw_ds if len(distinct_ds) >= 2 else [None] * len(clean_rows)
        has_arm_axis = len(distinct_ds) >= 2
        distinct_arm_cnt = len(distinct_ds)

    row_entity_sigs = [_extract_row_entity_signature(r) for r in clean_rows]
    has_entity_slice = any(bool(es) for es in row_entity_sigs)
    enforce_tw_same_entity = len(distinct_tw_vals) >= 2 and has_entity_slice
    enforce_arm_coaxial = (
        (not enforce_tw_same_entity)
        and has_arm_axis
        and has_entity_slice
        and len(clean_rows) > distinct_arm_cnt
    )

    all_cols: list[str] = []
    seen_c: set[str] = set()
    for r in clean_rows:
        for k in r.keys():
            ks = str(k)
            if ks not in seen_c:
                seen_c.add(ks)
                all_cols.append(ks)

    primary_deltas: list[dict[str, Any]] = []
    secondary_deltas: list[dict[str, Any]] = []

    for col_k in all_cols:
        col_low = col_k.lower()
        if col_low in skip_lower or col_low.endswith(("_cnt", "_count", "_id", "_idx")) or is_internal_time_fn(col_k, None):
            continue
        col_vals: list[tuple[int, float]] = []
        sample_raw: Any = None
        for idx, r in enumerate(clean_rows):
            v = r.get(col_k)
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                fv = float(v)
                if fv == fv and abs(fv) < 1e15 and not is_internal_time_fn(col_k, v):
                    col_vals.append((idx, fv))
                    if sample_raw is None:
                        sample_raw = v
        if len(col_vals) < 2:
            continue

        orig_unit = infer_unit_fn(col_k, sample_raw, catalog=catalog)
        if orig_unit.lower() == "dbm":
            delta_unit = "dB"
        elif orig_unit == "%":
            delta_unit = "pp"
        else:
            delta_unit = orig_unit

        for pos_a in range(len(col_vals)):
            idx_a, va = col_vals[pos_a]
            for pos_b in range(pos_a + 1, len(col_vals)):
                idx_b, vb = col_vals[pos_b]
                is_primary_axis = True

                if enforce_tw_same_entity:
                    if row_entity_sigs[idx_a] != row_entity_sigs[idx_b]:
                        continue
                    if has_arm_axis and (row_arm_vals[idx_a] or "").lower() != (row_arm_vals[idx_b] or "").lower():
                        continue
                    if (
                        row_tw_vals[idx_a] is not None
                        and row_tw_vals[idx_b] is not None
                        and row_tw_vals[idx_a].lower() == row_tw_vals[idx_b].lower()
                    ):
                        continue
                elif enforce_arm_coaxial:
                    same_arm = (row_arm_vals[idx_a] or "").lower() == (row_arm_vals[idx_b] or "").lower()
                    sig_diff = _entity_sig_diff_count(row_entity_sigs[idx_a], row_entity_sigs[idx_b])
                    if not same_arm:
                        # Cross-arm comparison: MUST hold ALL slice dimensions strictly constant!
                        if sig_diff != 0:
                            continue
                        is_primary_axis = True
                    else:
                        # Same-arm comparison: MUST vary in exactly 1 slice dimension!
                        if sig_diff != 1:
                            continue
                        is_primary_axis = False

                is_ordered, should_swap = _resolve_ordered_pair(
                    clean_rows[idx_a], row_labels[idx_a], clean_rows[idx_b], row_labels[idx_b]
                )
                if should_swap:
                    idx_a_eff, va_eff, idx_b_eff, vb_eff = idx_b, vb, idx_a, va
                else:
                    idx_a_eff, va_eff, idx_b_eff, vb_eff = idx_a, va, idx_b, vb
                signed = round(vb_eff - va_eff, 4)
                abs_d = round(abs(vb_eff - va_eff), 4)
                entry = {
                    "column": col_k,
                    "group_a": row_display_labels[idx_a_eff],
                    "group_b": row_display_labels[idx_b_eff],
                    "val_a": round(va_eff, 4),
                    "val_b": round(vb_eff, 4),
                    "signed_delta": signed,
                    "abs_delta": abs_d,
                    "unit": delta_unit,
                    "source_unit": orig_unit,
                    "is_ordered_transition": is_ordered,
                }
                if is_primary_axis:
                    primary_deltas.append(entry)
                else:
                    secondary_deltas.append(entry)

    return primary_deltas + secondary_deltas


__all__ = [
    "_AFTER_LABEL_RE",
    "_BEFORE_LABEL_RE",
    "_DELTA_PAIR_ENTITY_KEYS",
    "_ORDER_TIME_COL_HINTS",
    "_extract_row_entity_signature",
    "_resolve_ordered_pair",
    "build_coaxial_small_group_auto_deltas",
    "extract_where_entity_literals_from_sql",
    "merge_entity_whitelist_buckets",
    "redact_epoch_ms_in_text",
]
