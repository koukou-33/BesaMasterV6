"""受控只读 SQL 安全沙箱（v7.0-Lean）

防御纵深（零外部依赖三层防线 + 物理量纲与按需裁剪 AST 分析）：
1. 单遍有限状态词法分析器（strip_sql_comments_and_literals）+ 快速前置检查：
   正确处理单引号字符串（含 '' 与 E'\\'' 转义）、双引号标识符（含 "" 转义）、
   PostgreSQL 美元引号字面量（$tag$...$tag$）、行注释（--...\\n）及嵌套块注释（/* /* */ */），
   拒绝任何未闭合字面量/注释、多语句分号与 DDL/DML 越权关键字；
2. DuckDB 原生 C++ libpg_query AST 白名单校验与计划提取（SELECT json_serialize_sql(?)）：
   在独立线程局部且锁死 `SET enable_external_access = false;` 的 `:memory:` 连接上解析真实 AST，
   与执行引擎 0% 解析差异；递归遍历 CTE（含 RECURSIVE）、JOIN（含逗号隐式 JOIN）、子查询及所有表达式，
   仅允许无 schema/catalog 限定的白名单视图与本查询内可见 CTE，对 TABLE_FUNCTION / SHOW_REF / PIVOT
   及系统/外部文件函数执行 fail-closed 拦截；同时拦截对 `v_l1_srs_arrays` 的直接查询、拦截对 `dBm`
   绝对功率列的裸 `AVG()`/`MEAN()` 调用（BIAS-01），并提取 `referenced_views`、`referenced_columns`、
   `has_star_projection`、`star_views` 与 `top_limit` 供宽表按需列裁剪物化（SYS-01）；
3. 引擎层单语句只读护栏（con.extract_statements）+ `SET enable_external_access = false;` +
   独立守护线程 `con.interrupt()` 超时硬中断（默认 15s），防止笛卡尔积 DoS 拖垮工作台。
"""

from __future__ import annotations

import json
import re
import threading
from dataclasses import dataclass
from typing import Any, Iterable

import duckdb

from .data.metrics import is_linear_power_field
from .schemas import sanitize_json_value

ALLOWED_VIEWS: frozenset[str] = frozenset(
    {
        "v_l1_srs_valid",
        "v_l1_srs_resource",
        "v_l1_ue_sounding_round",
        "v_l1_timefreq_ni",
        "v_l1_srs_raw",
        "v_audit_rows",
        "v_l2_537_valid",
        "v_l2_537_tti",
        "v_segment_window",
    }
)

_FORBIDDEN_SQL_KEYWORDS_RE = re.compile(
    r"\b("
    r"INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|ATTACH|DETACH|COPY|EXPORT|IMPORT|"
    r"INSTALL|LOAD|PRAGMA|SET|RESET|CALL|EXECUTE|PREPARE|VACUUM|TRANSACTION|COMMIT|ROLLBACK"
    r")\b",
    re.IGNORECASE,
)

_DOLLAR_TAG_RE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")

_BLOCKED_FUNCTION_PREFIXES: tuple[str, ...] = (
    "duckdb_",
    "ducklake_",
    "pragma_",
    "read_",
    "parquet_",
    "sqlite_",
    "postgres_",
    "mysql_",
    "iceberg_",
    "delta_",
    "excel_",
    "st_read",
    "copy_",
)

_BLOCKED_FUNCTION_NAMES: frozenset[str] = frozenset(
    {
        "glob",
        "getenv",
        "current_setting",
        "query",
        "query_table",
        "sniff_csv",
        "httpfs",
        "ducklake",
        "which_secret",
        "force_install",
        "current_database",
        "current_catalog",
        "current_schemas",
        "current_user",
        "session_user",
        "version",
    }
)

_ARRAY_SUFFIX_RE = re.compile(r"\[\d+\]$")
_TLV_DUP_PREFIX_RE = re.compile(r"^tlv\d+_dup\d+_", re.IGNORECASE)
_CAMEL_SPLIT_RE = re.compile(r"[A-Z]?[a-z]+|[A-Z]+(?=[A-Z][a-z]|\d|\b)|\d+")

_DBM_HEURISTIC_EXCLUDE_TOKENS: frozenset[str] = frozenset(
    {
        "delta",
        "diff",
        "offset",
        "gain",
        "ratio",
        "spread",
        "range",
        "iqr",
        "std",
        "stddev",
        "var",
        "mad",
        "flag",
        "len",
        "cnt",
        "count",
        "idx",
        "id",
        "thd",
        "thresh",
        "threshold",
        "switch",
        "num",
        "mode",
        "type",
        "status",
        "sinr",
        "snr",
        "rsrq",
        "bler",
        "mcs",
        "rank",
    }
)

_DBM_HEURISTIC_POWER_TOKENS: frozenset[str] = frozenset(
    {
        "rsrp",
        "rssi",
        "pwr",
        "power",
        "noise",
        "interf",
        "interference",
    }
)

_DBM_NI_CONTEXT_TOKENS: frozenset[str] = frozenset(
    {
        "ue",
        "ant",
        "cell",
        "srs",
        "freq",
        "beam",
        "db",
        "dbm",
        "seg",
        "comb",
        "loc",
        "user",
        "level",
    }
)

_NON_DBM_EXPLICIT_UNITS: frozenset[str] = frozenset(
    {
        "db",
        "index",
        "ratio",
        "%",
        "pct",
        "ms",
        "us",
        "s",
        "raw",
        "rb",
        "bytes",
        "bps",
        "mbps",
        "khz",
        "mhz",
        "hz",
        "slot",
        "frame",
        "count",
    }
)

_AST_PARSER_TLS = threading.local()


UWTIME_TIMESTAMP_GUARD_MSG: str = (
    "视图已预置后台连续数值轴 ts_epoch_ms、相对秒 ts_rel_sec 与原生整秒墙钟列 "
    "wall_time_hms ('HH:MM:SS')，请直接使用它们排序或过滤，无需将无日期的 uwTime 转为 TIMESTAMP。"
)


class UnsafeSqlError(ValueError):
    """SQL 安全沙箱拦截异常。"""


SafeSqlError = UnsafeSqlError


class SafeSqlUwTimeError(SafeSqlError):
    """无日期 uwTime 时间戳转换护栏异常（不计入 SQL 连续错误熔断）。"""


@dataclass(frozen=True)
class ValidatedSqlPlan:
    """经 DuckDB C++ AST 校验后的只读 SQL 执行计划与按需裁剪元数据。"""

    clean_sql: str
    referenced_views: frozenset[str]
    referenced_columns: frozenset[str]
    has_star_projection: bool
    top_limit: int | None
    star_views: frozenset[str] = frozenset()


def _get_ast_parser_conn() -> duckdb.DuckDBPyConnection:
    """获取当前线程私有的只读 AST 解析专用 `:memory:` 连接（已锁死 external_access）。"""
    con = getattr(_AST_PARSER_TLS, "con", None)
    if con is None:
        con = duckdb.connect(":memory:")
        con.execute("SET enable_external_access = false;")
        _AST_PARSER_TLS.con = con
    return con


def _lex_strip_sql(sql: str) -> tuple[str, list[int]]:
    """单遍有限状态词法扫描：剥离注释、字符串字面量与双引号标识符，同时记录所有顶层分号原始位置。"""
    n = len(sql)
    i = 0
    out: list[str] = []
    semicolon_positions: list[int] = []

    while i < n:
        ch = sql[i]

        # 1) 行注释 -- ... \n
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            if i < n and sql[i] == "\n":
                out.append("\n")
                i += 1
            else:
                out.append(" ")
            continue

        # 2) 嵌套块注释 /* ... */（DuckDB 支持嵌套块注释）
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth != 0:
                raise UnsafeSqlError("SQL 包含未闭合的块注释 /* ... */")
            out.append(" ")
            continue

        # 3) PostgreSQL/DuckDB 转义字符串 E'...' / e'...'（支持 \' 与 '' 转义）
        if (
            ch in ("E", "e")
            and i + 1 < n
            and sql[i + 1] == "'"
            and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_"))
        ):
            i += 2
            closed = False
            while i < n:
                c = sql[i]
                if c == "\\":
                    if i + 1 >= n:
                        break
                    i += 2
                elif c == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        closed = True
                        break
                else:
                    i += 1
            if not closed:
                raise UnsafeSqlError("SQL 包含未闭合的转义字符串字面量 E'...'")
            out.append("''")
            continue

        # 4) 标准单引号字符串字面量 '...'（支持 '' 转义）
        if ch == "'":
            i += 1
            closed = False
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        closed = True
                        break
                else:
                    i += 1
            if not closed:
                raise UnsafeSqlError("SQL 包含未闭合的单引号字符串字面量")
            out.append("''")
            continue

        # 5) 双引号标识符 "..."（支持 "" 转义）
        if ch == '"':
            i += 1
            closed = False
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                    else:
                        i += 1
                        closed = True
                        break
                else:
                    i += 1
            if not closed:
                raise UnsafeSqlError("SQL 包含未闭合的双引号标识符")
            out.append('""')
            continue

        # 6) PostgreSQL 美元引号字符串字面量 $tag$...$tag$（含 $$...$$）
        if ch == "$":
            m_tag = _DOLLAR_TAG_RE.match(sql, i)
            if m_tag is not None:
                delim = m_tag.group(0)
                end_idx = sql.find(delim, i + len(delim))
                if end_idx == -1:
                    raise UnsafeSqlError(f"SQL 包含未闭合的美元引号字面量 {delim}")
                i = end_idx + len(delim)
                out.append("''")
                continue

        if ch == ";":
            semicolon_positions.append(i)
        out.append(ch)
        i += 1

    return "".join(out), semicolon_positions


def strip_sql_comments_and_literals(sql: str) -> str:
    """单遍有限状态词法剥离注释、单/美元引号字符串字面量及双引号标识符，并拒绝未闭合结构。"""
    cleaned, _ = _lex_strip_sql(sql)
    return cleaned


def _lookup_catalog_field_info(col: str, catalog: Any | None) -> tuple[str, str]:
    """从 KnowledgeCatalog 查询字段的 (unit, physical_role)，兼容数组下标与 tlv 重复前缀。"""
    if catalog is None or not col:
        return "", ""
    base = _ARRAY_SUFFIX_RE.sub("", col.strip())
    base_no_dup = _TLV_DUP_PREFIX_RE.sub("", base)
    candidates = [col.strip()]
    if base and base not in candidates:
        candidates.append(base)
    if base_no_dup and base_no_dup not in candidates:
        candidates.append(base_no_dup)

    unit = ""
    role = ""
    for st in ("l1_srs", "l2_537"):
        if not unit and hasattr(catalog, "get_field_unit"):
            try:
                u = str(catalog.get_field_unit(col, st) or "").strip()
                if u:
                    unit = u
            except Exception:
                pass
        fields_map = getattr(catalog, "fields_by_source", {}).get(st) or {}
        arrays_map = getattr(catalog, "arrays_by_source", {}).get(st) or {}
        for cand in candidates:
            meta = fields_map.get(cand) or arrays_map.get(cand)
            if isinstance(meta, dict):
                if not unit:
                    u = str(meta.get("unit") or "").strip()
                    if u:
                        unit = u
                if not role:
                    r = str(meta.get("physical_role") or "").strip().upper()
                    if r:
                        role = r
                if unit and role:
                    return unit, role
    return unit, role


def _is_dbm_power_column(col: str, catalog: Any | None = None) -> bool:
    """判定列是否为 dBm 绝对功率/干扰字段（BIAS-01：严禁直接算术 AVG/MEAN，且不误伤 dB 相对增益/差值/极差列）。"""
    raw = str(col or "").strip()
    if not raw:
        return False

    raw_low = raw.lower()
    if raw_low.endswith(("_spread_db", "_diff_db", "_delta_db", "_gap_db", "_range_db", "_iqr_db", "_std_db")):
        return False

    unit, role = _lookup_catalog_field_info(raw, catalog)
    unit_low = unit.lower()
    if unit_low == "dbm":
        return True
    if role in ("SIGNAL_POWER", "INTERFERENCE_NOISE"):
        return True
    if unit_low in _NON_DBM_EXPLICIT_UNITS:
        return False

    if is_linear_power_field(raw, unit=unit or None):
        return True

    base = _ARRAY_SUFFIX_RE.sub("", raw)
    base = _TLV_DUP_PREFIX_RE.sub("", base)
    tokens = {t.lower() for t in _CAMEL_SPLIT_RE.findall(base)}
    for part in base.lower().split("_"):
        if part:
            tokens.add(part)

    if tokens & _DBM_HEURISTIC_EXCLUDE_TOKENS:
        return False
    if "dbm" in tokens or base.lower().endswith("dbm"):
        return True
    if tokens & _DBM_HEURISTIC_POWER_TOKENS:
        return True
    if "ni" in tokens and (tokens & _DBM_NI_CONTEXT_TOKENS):
        return True
    return False


def _extract_unwrapped_columns_for_avg(expr: Any) -> list[str]:
    """仅穿透 CAST / TRY_CAST 与 COALESCE 提取底层列；严禁穿透算术运算符（确保 AVG(a - b) 相对差值合法放行）。"""
    if not isinstance(expr, dict):
        return []
    if "expression" in expr and isinstance(expr["expression"], dict) and "class" not in expr:
        return _extract_unwrapped_columns_for_avg(expr["expression"])

    node_cls = expr.get("class")
    node_type = expr.get("type")

    if node_cls == "COLUMN_REF" or node_type == "COLUMN_REF":
        names = expr.get("column_names") or []
        return [str(names[-1])] if names else []

    if node_type == "ARRAY_EXTRACT":
        children = expr.get("children") or []
        if children and isinstance(children[0], dict):
            base_cols = _extract_unwrapped_columns_for_avg(children[0])
            if base_cols:
                out = list(base_cols)
                if len(children) >= 2 and isinstance(children[1], dict):
                    lit = children[1].get("literal") or {}
                    idx_txt = str(lit.get("text") or "").strip()
                    if idx_txt.isdigit():
                        out.append(f"{base_cols[0]}[{idx_txt}]")
                return out
        return []

    if node_cls == "CAST" or node_type == "OPERATOR_CAST":
        return _extract_unwrapped_columns_for_avg(expr.get("child"))

    if node_type == "OPERATOR_COALESCE":
        cols: list[str] = []
        for ch in expr.get("children") or []:
            cols.extend(_extract_unwrapped_columns_for_avg(ch))
        return cols

    if (node_cls == "FUNCTION" or node_type == "FUNCTION") and str(expr.get("function_name") or "").lower() == "coalesce":
        cols = []
        for arg in expr.get("arguments") or expr.get("children") or []:
            cols.extend(_extract_unwrapped_columns_for_avg(arg))
        return cols

    if node_cls == "CASE" or node_type == "CASE_EXPR":
        cols = []
        for chk in expr.get("case_checks") or []:
            if isinstance(chk, dict):
                cols.extend(_extract_unwrapped_columns_for_avg(chk.get("then_expr")))
        cols.extend(_extract_unwrapped_columns_for_avg(expr.get("else_expr")))
        return cols

    return []


def _expr_references_uwtime(expr: Any) -> bool:
    """递归检测表达式子树中是否引用了无日期墙钟列 uwTime（不跨入子查询）。"""
    if isinstance(expr, list):
        return any(_expr_references_uwtime(item) for item in expr)
    if not isinstance(expr, dict):
        return False
    node_cls = expr.get("class")
    node_type = expr.get("type")
    if node_cls == "SUBQUERY" or node_type in ("SUBQUERY", "SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"):
        return False
    if node_cls == "COLUMN_REF" or node_type == "COLUMN_REF":
        names = expr.get("column_names") or []
        if names and str(names[-1]).strip().lower() == "uwtime":
            return True
    for val in expr.values():
        if isinstance(val, (dict, list)) and _expr_references_uwtime(val):
            return True
    return False


def _is_timestamp_cast_type(node: dict[str, Any]) -> bool:
    """判断 CAST/TRY_CAST 节点的转换目标类型是否为 TIMESTAMP / TIMESTAMPTZ / DATETIME。"""
    candidates: list[str] = []
    type_expr = node.get("type_expr")
    if isinstance(type_expr, dict):
        tname = str(type_expr.get("type_name") or "").strip()
        if tname:
            candidates.append(tname)
        qpath = (type_expr.get("qualified_name") or {}).get("path") or []
        for p in qpath:
            ps = str(p or "").strip()
            if ps:
                candidates.append(ps)
    cast_type = node.get("cast_type")
    if isinstance(cast_type, dict):
        for k in ("id", "name", "type_name"):
            v = str(cast_type.get(k) or "").strip()
            if v:
                candidates.append(v)
    for cand in candidates:
        cu = cand.upper()
        if cu.startswith("TIMESTAMP") or cu == "DATETIME":
            return True
    return False


def _expr_contains_fn_call(expr: Any, fn_names: set[str]) -> bool:
    if isinstance(expr, list):
        return any(_expr_contains_fn_call(x, fn_names) for x in expr)
    if not isinstance(expr, dict):
        return False
    if (expr.get("class") == "FUNCTION" or expr.get("type") == "FUNCTION") and str(
        expr.get("function_name") or ""
    ).lower() in fn_names:
        return True
    for v in expr.values():
        if isinstance(v, (dict, list)) and _expr_contains_fn_call(v, fn_names):
            return True
    return False


def _check_function_node(
    node: dict[str, Any],
    *,
    catalog: Any | None = None,
    enforce_dbm_guard: bool = True,
) -> None:
    """校验 AST 中任意 FUNCTION/WINDOW 节点：严禁 schema/catalog 限定、系统/外部文件函数、无日期 uwTime 解析与 dBm 裸 AVG/MEAN/SUM-div-COUNT。"""
    schema = str(node.get("schema") or "").strip()
    catalog_name = str(node.get("catalog") or "").strip()
    qpath = (node.get("qualified_name") or {}).get("path") or []
    fn_raw = str(node.get("function_name") or "").strip()
    fn_low = fn_raw.lower()

    if schema or catalog_name or len(qpath) > 1:
        disp = ".".join(str(p) for p in qpath) if qpath else f"{catalog_name}.{schema}.{fn_raw}".strip(".")
        raise UnsafeSqlError(f"禁止调用带 Schema/Catalog 限定的函数: {disp}()")

    if fn_low in _BLOCKED_FUNCTION_NAMES or any(fn_low.startswith(p) for p in _BLOCKED_FUNCTION_PREFIXES):
        raise UnsafeSqlError(f"拦截外部文件/系统函数调用: {fn_raw}()")

    if fn_low in ("strptime", "try_strptime", "date_trunc", "datetrunc", "to_timestamp"):
        args = node.get("arguments") or node.get("children") or []
        if any(_expr_references_uwtime(arg) for arg in args):
            raise SafeSqlUwTimeError(UWTIME_TIMESTAMP_GUARD_MSG)

    if enforce_dbm_guard and fn_low in ("avg", "mean"):
        args = node.get("arguments") or node.get("children") or []
        for arg in args:
            for col in _extract_unwrapped_columns_for_avg(arg):
                if _is_dbm_power_column(col, catalog=catalog):
                    raise UnsafeSqlError(
                        f"物理量纲护栏拦截：绝对功率字段 '{col}' (dBm) 禁止直接调用算术 {fn_raw.upper()}()，"
                        f"请改用线性域功率均值宏 rf_dbm_mean({col}) 或分位数宏 rf_p50({col})。"
                    )

    if enforce_dbm_guard and fn_low == "/":
        args = node.get("arguments") or node.get("children") or []
        if len(args) == 2 and isinstance(args[0], dict):
            lhs = args[0].get("expression", args[0]) if isinstance(args[0].get("expression"), dict) else args[0]
            rhs = args[1].get("expression", args[1]) if isinstance(args[1], dict) and isinstance(args[1].get("expression"), dict) else args[1]
            if _expr_contains_fn_call(rhs, {"count", "count_star"}):
                if lhs.get("class") == "CAST" or lhs.get("type") == "OPERATOR_CAST":
                    lhs = lhs.get("child") or {}
                if (lhs.get("class") == "FUNCTION" or lhs.get("type") == "FUNCTION") and str(
                    lhs.get("function_name") or ""
                ).lower() == "sum":
                    for s_arg in lhs.get("arguments") or lhs.get("children") or []:
                        s_expr = s_arg.get("expression", s_arg) if isinstance(s_arg, dict) and isinstance(s_arg.get("expression"), dict) else s_arg
                        for col in _extract_unwrapped_columns_for_avg(s_expr):
                            if _is_dbm_power_column(col, catalog=catalog):
                                raise UnsafeSqlError(
                                    f"物理量纲护栏拦截：绝对功率字段 '{col}' (dBm) 禁止通过 SUM()/COUNT() 变相做算术平均，"
                                    f"请改用线性域功率均值宏 rf_dbm_mean({col}) 或分位数宏 rf_p50({col})。"
                                )


def _collect_direct_real_views(
    tref: dict[str, Any] | None,
    *,
    allowed_views_lower: frozenset[str],
    visible_ctes: frozenset[str],
    out: dict[str, str],
) -> None:
    """收集当前 SELECT_NODE 的 FROM/JOIN 中直接引用的真实白名单视图（不跨入子查询），映射 alias/表名 -> 规范视图名。"""
    if not isinstance(tref, dict):
        return
    ttype = tref.get("type")
    if ttype == "BASE_TABLE":
        tname = str(tref.get("table_name") or "").strip()
        tlow = tname.lower()
        if tlow and tlow not in visible_ctes and tlow in allowed_views_lower:
            out[tlow] = tlow
            alias = str(tref.get("alias") or "").strip().lower()
            if alias:
                out[alias] = tlow
        return
    if ttype == "JOIN":
        _collect_direct_real_views(
            tref.get("left"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            out=out,
        )
        _collect_direct_real_views(
            tref.get("right"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            out=out,
        )


def _walk_expr(
    obj: Any,
    *,
    allowed_views_lower: frozenset[str],
    visible_ctes: frozenset[str],
    state: dict[str, Any],
    catalog: Any | None = None,
    enforce_dbm_guard: bool = True,
    direct_real_views: dict[str, str] | None = None,
) -> None:
    """递归校验表达式子树并提取引用列、STAR 投影及 dBm 裸 AVG 违规。"""
    if isinstance(obj, list):
        for item in obj:
            _walk_expr(
                item,
                allowed_views_lower=allowed_views_lower,
                visible_ctes=visible_ctes,
                state=state,
                catalog=catalog,
                enforce_dbm_guard=enforce_dbm_guard,
                direct_real_views=direct_real_views,
            )
        return

    if not isinstance(obj, dict):
        return

    node_cls = obj.get("class")
    node_type = obj.get("type")

    if node_cls == "SUBQUERY" or node_type == "SUBQUERY":
        subq = obj.get("subquery")
        if isinstance(subq, dict) and isinstance(subq.get("node"), dict):
            _walk_query_node(
                subq["node"],
                allowed_views_lower=allowed_views_lower,
                visible_ctes=visible_ctes,
                state=state,
                catalog=catalog,
                enforce_dbm_guard=enforce_dbm_guard,
            )
        elif isinstance(subq, dict):
            raise UnsafeSqlError("检测到无法解析的子查询节点")
        if "child" in obj:
            _walk_expr(
                obj.get("child"),
                allowed_views_lower=allowed_views_lower,
                visible_ctes=visible_ctes,
                state=state,
                catalog=catalog,
                enforce_dbm_guard=enforce_dbm_guard,
                direct_real_views=direct_real_views,
            )
        return

    if node_cls == "STAR" or node_type == "STAR":
        state["has_star_projection"] = True
        if direct_real_views:
            rel_name = str(obj.get("relation_name") or "").strip().lower()
            if not rel_name:
                state["star_views"].update(direct_real_views.values())
            elif rel_name in direct_real_views:
                state["star_views"].add(direct_real_views[rel_name])

    if node_cls == "COLUMN_REF" or node_type == "COLUMN_REF":
        col_names = obj.get("column_names") or []
        if col_names:
            col_id = str(col_names[-1]).strip()
            if col_id:
                state["referenced_columns"].add(col_id)

    if node_type == "ARRAY_EXTRACT":
        children = obj.get("children") or []
        if len(children) >= 2 and isinstance(children[0], dict):
            c0 = children[0]
            if c0.get("class") == "COLUMN_REF" or c0.get("type") == "COLUMN_REF":
                names = c0.get("column_names") or []
                if names:
                    base = str(names[-1]).strip()
                    if base:
                        state["referenced_columns"].add(base)
                        if isinstance(children[1], dict):
                            lit = children[1].get("literal") or {}
                            idx_txt = str(lit.get("text") or "").strip()
                            if idx_txt.isdigit():
                                state["referenced_columns"].add(f"{base}[{idx_txt}]")

    if node_cls == "CAST" or node_type == "OPERATOR_CAST":
        if _is_timestamp_cast_type(obj) and _expr_references_uwtime(obj.get("child")):
            raise SafeSqlUwTimeError(UWTIME_TIMESTAMP_GUARD_MSG)

    if node_cls in ("FUNCTION", "WINDOW") or node_type in ("FUNCTION", "WINDOW", "WINDOW_AGGREGATE"):
        _check_function_node(obj, catalog=catalog, enforce_dbm_guard=enforce_dbm_guard)

    if node_type in ("SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"):
        _walk_query_node(
            obj,
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        return

    for val in obj.values():
        if isinstance(val, (dict, list)):
            _walk_expr(
                val,
                allowed_views_lower=allowed_views_lower,
                visible_ctes=visible_ctes,
                state=state,
                catalog=catalog,
                enforce_dbm_guard=enforce_dbm_guard,
                direct_real_views=direct_real_views,
            )


def _walk_table_ref(
    tref: dict[str, Any] | None,
    *,
    allowed_views_lower: frozenset[str],
    visible_ctes: frozenset[str],
    state: dict[str, Any],
    catalog: Any | None = None,
    enforce_dbm_guard: bool = True,
) -> None:
    """递归校验 FROM / JOIN 表引用（fail-closed：拦截 TABLE_FUNCTION / SHOW_REF / PIVOT / v_l1_srs_arrays / 未知节点）。"""
    if tref is None:
        return
    if not isinstance(tref, dict):
        raise UnsafeSqlError("表引用 AST 结构异常")

    ttype = tref.get("type")
    if ttype == "EMPTY":
        return

    if ttype == "BASE_TABLE":
        catalog_name = str(tref.get("catalog_name") or "").strip()
        schema_name = str(tref.get("schema_name") or "").strip()
        qpath = (tref.get("qualified_name") or {}).get("path") or []
        tname = str(tref.get("table_name") or "").strip()
        if catalog_name or schema_name or len(qpath) > 1:
            disp = ".".join(str(p) for p in qpath) if qpath else f"{catalog_name}.{schema_name}.{tname}".strip(".")
            raise UnsafeSqlError(f"禁止跨库或跨 Schema 访问表 {disp!r}")

        tlow = tname.lower()
        if tlow in visible_ctes:
            pass
        elif tlow in allowed_views_lower:
            state["real_view_refs"] += 1
            state["referenced_views"].add(tlow)
        elif tlow == "v_l1_srs_arrays":
            raise UnsafeSqlError(
                "禁止在 run_sql 中直接查询稀疏长数组视图 'v_l1_srs_arrays'（避免全表数组物化 OOM）；"
                "请改用 run_stat_tool(op=\"array_channel_stats\", params={\"array_col\": ...}) 进行按 rxAntNum 截断的流式通道统计。"
            )
        else:
            raise UnsafeSqlError(
                f"禁止访问未授权表或路径 {tname!r}；允许视图: {sorted(allowed_views_lower)}"
            )

        _walk_expr(
            tref.get("sample"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        _walk_expr(
            tref.get("at_clause"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        return

    if ttype == "JOIN":
        for uc in tref.get("using_columns") or []:
            if isinstance(uc, str) and uc.strip():
                state["referenced_columns"].add(uc.strip())
            elif isinstance(uc, dict):
                names = uc.get("column_names") or []
                if names:
                    state["referenced_columns"].add(str(names[-1]).strip())
                elif uc.get("name"):
                    state["referenced_columns"].add(str(uc["name"]).strip())

        _walk_table_ref(
            tref.get("left"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        _walk_table_ref(
            tref.get("right"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        _walk_expr(
            tref.get("condition"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        _walk_expr(
            tref.get("ranking_expression"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        return

    if ttype == "SUBQUERY":
        subq = tref.get("subquery")
        if not isinstance(subq, dict) or not isinstance(subq.get("node"), dict):
            raise UnsafeSqlError("子查询表引用 AST 结构异常")
        _walk_query_node(
            subq["node"],
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        _walk_expr(
            tref.get("sample"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        return

    if ttype == "EXPRESSION_LIST":
        _walk_expr(
            tref.get("values"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        return

    # fail-closed: 拦截 TABLE_FUNCTION / SHOW_REF / PIVOT 及一切未显式放行的 TableRef 类型
    raise UnsafeSqlError(f"禁止使用未授权表函数或表引用类型: {ttype!r}")


def _walk_query_node(
    node: dict[str, Any],
    *,
    allowed_views_lower: frozenset[str],
    visible_ctes: frozenset[str],
    state: dict[str, Any],
    catalog: Any | None = None,
    enforce_dbm_guard: bool = True,
) -> None:
    """递归校验 QueryNode（SELECT_NODE / SET_OPERATION_NODE / RECURSIVE_CTE_NODE）及其 cte_map。"""
    if not isinstance(node, dict):
        raise UnsafeSqlError("查询 AST 节点结构异常")

    ntype = node.get("type")
    if ntype not in ("SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"):
        raise UnsafeSqlError(f"禁止非只读或未授权查询节点类型: {ntype!r}")

    local_ctes = set(visible_ctes)
    cte_entries = (node.get("cte_map") or {}).get("map") or []
    for entry in cte_entries:
        if not isinstance(entry, dict):
            continue
        cte_key = str(entry.get("key") or "").strip().lower()
        cte_val = entry.get("value") or {}
        qnode = cte_val.get("query_node")
        if not isinstance(qnode, dict):
            raise UnsafeSqlError(f"CTE {cte_key!r} 查询节点结构异常")
        _walk_query_node(
            qnode,
            allowed_views_lower=allowed_views_lower,
            visible_ctes=frozenset(local_ctes),
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        if cte_key:
            local_ctes.add(cte_key)

    scoped_ctes = frozenset(local_ctes)

    if ntype == "SELECT_NODE":
        from_table = node.get("from_table")
        _walk_table_ref(
            from_table,
            allowed_views_lower=allowed_views_lower,
            visible_ctes=scoped_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        direct_views: dict[str, str] = {}
        _collect_direct_real_views(
            from_table,
            allowed_views_lower=allowed_views_lower,
            visible_ctes=scoped_ctes,
            out=direct_views,
        )
        for key, val in node.items():
            if key in ("type", "cte_map", "from_table"):
                continue
            if isinstance(val, (dict, list)):
                _walk_expr(
                    val,
                    allowed_views_lower=allowed_views_lower,
                    visible_ctes=scoped_ctes,
                    state=state,
                    catalog=catalog,
                    enforce_dbm_guard=enforce_dbm_guard,
                    direct_real_views=direct_views,
                )
        return

    if ntype == "SET_OPERATION_NODE":
        for branch_key in ("left", "right"):
            br = node.get(branch_key)
            if isinstance(br, dict):
                _walk_query_node(
                    br,
                    allowed_views_lower=allowed_views_lower,
                    visible_ctes=scoped_ctes,
                    state=state,
                    catalog=catalog,
                    enforce_dbm_guard=enforce_dbm_guard,
                )
        for child in node.get("children") or []:
            if isinstance(child, dict):
                _walk_query_node(
                    child,
                    allowed_views_lower=allowed_views_lower,
                    visible_ctes=scoped_ctes,
                    state=state,
                    catalog=catalog,
                    enforce_dbm_guard=enforce_dbm_guard,
                )
        _walk_expr(
            node.get("modifiers"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=scoped_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
        return

    # RECURSIVE_CTE_NODE
    left_br = node.get("left")
    if isinstance(left_br, dict):
        _walk_query_node(
            left_br,
            allowed_views_lower=allowed_views_lower,
            visible_ctes=scoped_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
    rec_name = str(node.get("cte_name") or "").strip().lower()
    rec_ctes = frozenset(scoped_ctes | ({rec_name} if rec_name else set()))
    right_br = node.get("right")
    if isinstance(right_br, dict):
        _walk_query_node(
            right_br,
            allowed_views_lower=allowed_views_lower,
            visible_ctes=rec_ctes,
            state=state,
            catalog=catalog,
            enforce_dbm_guard=enforce_dbm_guard,
        )
    _walk_expr(
        node.get("modifiers"),
        allowed_views_lower=allowed_views_lower,
        visible_ctes=rec_ctes,
        state=state,
        catalog=catalog,
        enforce_dbm_guard=enforce_dbm_guard,
    )


def _extract_top_limit(top_node: dict[str, Any]) -> int | None:
    """从顶层查询 modifiers 提取 LIMIT 整数值（仅 ROW_COUNT 常量 LIMIT）。"""
    for mod in top_node.get("modifiers") or []:
        if not isinstance(mod, dict) or mod.get("type") != "LIMIT_MODIFIER":
            continue
        limit_type = str(mod.get("limit_type") or "ROW_COUNT").upper()
        if limit_type not in ("ROW_COUNT", ""):
            return None
        lim = mod.get("limit")
        if not isinstance(lim, dict):
            continue
        lit = lim.get("literal")
        if isinstance(lit, dict) and str(lit.get("kind") or "").upper() in ("INTEGER", "NUMERIC", ""):
            txt = str(lit.get("text") or "").strip()
            if txt.isdigit():
                return int(txt)
        val = lim.get("value")
        if isinstance(val, dict) and isinstance(val.get("value"), int):
            return int(val["value"])
    return None


def _validate_sql_ast(
    sql: str,
    allowed_views_lower: frozenset[str],
    *,
    catalog: Any | None = None,
    enforce_dbm_guard: bool = True,
) -> ValidatedSqlPlan:
    """Layer 2：使用 DuckDB 原生 C++ json_serialize_sql 解析、校验真实 AST 并产出 ValidatedSqlPlan。"""
    parser_con = _get_ast_parser_conn()
    try:
        row = parser_con.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()
    except Exception as exc:
        raise UnsafeSqlError(f"DuckDB AST 序列化失败: {exc}") from exc

    if not row or not row[0]:
        raise UnsafeSqlError("DuckDB AST 序列化返回空结果")

    try:
        obj = json.loads(row[0])
    except Exception as exc:
        raise UnsafeSqlError(f"DuckDB AST JSON 解析失败: {exc}") from exc

    if not isinstance(obj, dict) or obj.get("error") is not False:
        err_msg = obj.get("error_message", "unknown syntax error") if isinstance(obj, dict) else "invalid AST"
        raise UnsafeSqlError(f"SQL 语法校验未通过或非只读 SELECT 语句: {err_msg}")

    stmts = obj.get("statements")
    if not isinstance(stmts, list) or len(stmts) != 1:
        raise UnsafeSqlError("禁止执行多语句 SQL（AST 检测到非单条语句）")

    top_node = stmts[0].get("node") if isinstance(stmts[0], dict) else None
    if not isinstance(top_node, dict) or top_node.get("type") not in {"SELECT_NODE", "SET_OPERATION_NODE"}:
        raise UnsafeSqlError("仅允许单条只读 SELECT / WITH / 集合运算查询")

    state: dict[str, Any] = {
        "real_view_refs": 0,
        "referenced_views": set(),
        "referenced_columns": set(),
        "has_star_projection": False,
        "star_views": set(),
    }
    _walk_query_node(
        top_node,
        allowed_views_lower=allowed_views_lower,
        visible_ctes=frozenset(),
        state=state,
        catalog=catalog,
        enforce_dbm_guard=enforce_dbm_guard,
    )
    if state["real_view_refs"] < 1:
        raise UnsafeSqlError("查询必须显式引用至少一个业务安全视图（如 v_l1_srs_valid）")

    return ValidatedSqlPlan(
        clean_sql=sql,
        referenced_views=frozenset(state["referenced_views"]),
        referenced_columns=frozenset(state["referenced_columns"]),
        has_star_projection=bool(state["has_star_projection"]),
        top_limit=_extract_top_limit(top_node),
        star_views=frozenset(state["star_views"]),
    )


def analyze_and_validate_readonly_sql(
    sql: str,
    *,
    allowed_views: frozenset[str] = ALLOWED_VIEWS,
    catalog: Any | None = None,
    enforce_dbm_guard: bool = True,
) -> ValidatedSqlPlan:
    """三层防线前两层静态校验与 AST 执行计划分析（默认开启 BIAS-01 dBm 裸 AVG 拦截）。"""
    raw = (sql or "").strip()
    if not raw:
        raise UnsafeSqlError("SQL 不能为空")

    cleaned_raw, semi_positions = _lex_strip_sql(raw)
    cleaned = cleaned_raw.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
        if ";" in cleaned:
            raise UnsafeSqlError("禁止执行多语句 SQL（检测到分号分隔）")
        if semi_positions:
            raw = raw[: semi_positions[-1]].strip()
    elif ";" in cleaned:
        raise UnsafeSqlError("禁止执行多语句 SQL（检测到分号分隔）")

    if not re.match(r"^(SELECT|WITH)\b", cleaned, re.IGNORECASE):
        raise UnsafeSqlError("仅允许 SELECT 或 WITH ... SELECT 只读查询")

    m_kw = _FORBIDDEN_SQL_KEYWORDS_RE.search(cleaned)
    if m_kw:
        raise UnsafeSqlError(f"拦截非只读或越权关键字: {m_kw.group(1).upper()}")

    allowed_lower = frozenset(v.lower() for v in allowed_views)
    return _validate_sql_ast(
        raw,
        allowed_lower,
        catalog=catalog,
        enforce_dbm_guard=enforce_dbm_guard,
    )


def validate_readonly_sql(
    sql: str,
    allowed_views: frozenset[str] = ALLOWED_VIEWS,
    *,
    catalog: Any | None = None,
    enforce_dbm_guard: bool | None = None,
) -> str:
    """向后兼容的静态 + AST 校验入口（委托 analyze_and_validate_readonly_sql）。"""
    effective_dbm_guard = (catalog is not None) if enforce_dbm_guard is None else bool(enforce_dbm_guard)
    return analyze_and_validate_readonly_sql(
        sql,
        allowed_views=allowed_views,
        catalog=catalog,
        enforce_dbm_guard=effective_dbm_guard,
    ).clean_sql


def run_sandboxed_sql(
    con: Any,
    sql: str,
    *,
    timeout_seconds: float = 15.0,
    max_rows: int = 500,
    lock_external_access: bool = True,
    allowed_views: frozenset[str] = ALLOWED_VIEWS,
    catalog: Any | None = None,
    enforce_dbm_guard: bool = True,
) -> list[dict[str, Any]]:
    """在已挂载好 TEMP VIEW / TEMP TABLE 的 `:memory:` DuckDB 连接上安全执行只读查询。"""
    plan = analyze_and_validate_readonly_sql(
        sql,
        allowed_views=allowed_views,
        catalog=catalog,
        enforce_dbm_guard=enforce_dbm_guard,
    )
    safe_sql = plan.clean_sql

    # 确保独立 DuckDB 连接上也具备 4 个防溢出射频统计宏（可在锁死 external_access 前后安全注册）
    if hasattr(con, "execute"):
        try:
            from .data.duckdb_session import register_rf_macros

            register_rf_macros(con)
        except Exception:
            pass

    if lock_external_access:
        con.execute("SET enable_external_access = false;")

    wrapped = f"SELECT * FROM ({safe_sql}) AS __safe_subq LIMIT {int(max_rows)}"

    # Layer 3：引擎层单语句与 StatementType.SELECT 硬校验
    for stmt_sql in (safe_sql, wrapped):
        stmts = con.extract_statements(stmt_sql)
        if len(stmts) != 1 or stmts[0].type != duckdb.StatementType.SELECT:
            raise UnsafeSqlError("引擎层校验拦截：仅允许执行单条只读 SELECT 语句")

    timed_out = threading.Event()

    def _interrupt_on_timeout() -> None:
        timed_out.set()
        try:
            con.interrupt()
        except Exception:
            pass

    from .cancel import get_active_cancel_token

    active_cancel = get_active_cancel_token()
    if active_cancel is not None:
        active_cancel.check()

    timer = threading.Timer(timeout_seconds, _interrupt_on_timeout)
    timer.daemon = True
    timer.start()
    try:
        cur = con.execute(wrapped)
        cols = [desc[0] for desc in cur.description]
        rows = cur.fetchall()
    except Exception as exc:
        if timed_out.is_set():
            raise TimeoutError(f"SQL 执行超过 {timeout_seconds}s 预算已被强制中断") from exc
        if active_cancel is not None and active_cancel.is_interrupt_exception(exc):
            from .cancel import OperationCancelledError

            raise OperationCancelledError(active_cancel.reason) from exc
        raise
    finally:
        timer.cancel()

    return [sanitize_json_value(dict(zip(cols, r))) for r in rows]


def _slice_ast_node_sql(raw_sql_bytes: bytes, node: Any) -> str | None:
    """Slice raw SQL text covering an AST node's query_location byte span."""
    if not isinstance(node, dict):
        return None
    spans: list[tuple[int, int]] = []

    def _collect(obj: Any) -> None:
        if isinstance(obj, list):
            for it in obj:
                _collect(it)
            return
        if not isinstance(obj, dict):
            return
        loc = obj.get("query_location")
        ln = obj.get("query_location_length")
        if isinstance(loc, int) and isinstance(ln, int) and loc >= 0 and ln > 0 and loc + ln <= len(raw_sql_bytes):
            spans.append((loc, loc + ln))
        for v in obj.values():
            if isinstance(v, (dict, list)):
                _collect(v)

    _collect(node)
    if not spans:
        return None
    start = min(s for s, _ in spans)
    end = max(e for _, e in spans)
    txt = raw_sql_bytes[start:end].decode("utf-8", errors="replace").strip()
    while txt.count("(") > txt.count(")") and end < len(raw_sql_bytes):
        next_ch = raw_sql_bytes[end : end + 1].decode("utf-8", errors="replace")
        if next_ch in (" ", "\t", "\n", "\r", ")"):
            end += 1
            txt = raw_sql_bytes[start:end].decode("utf-8", errors="replace").strip()
        else:
            break
    txt = re.sub(r"\s+", " ", txt)
    return txt or None


def _parse_single_select_ast(sql: str) -> dict[str, Any] | None:
    clean_sql = str(sql or "").strip()
    if not clean_sql:
        return None
    try:
        row = _get_ast_parser_conn().execute("SELECT json_serialize_sql(?)", [clean_sql]).fetchone()
        obj = json.loads(row[0]) if (row and row[0]) else None
    except Exception:
        return None
    if not isinstance(obj, dict) or obj.get("error") is not False:
        return None
    stmts = obj.get("statements") or []
    if not isinstance(stmts, list) or len(stmts) != 1 or not isinstance(stmts[0], dict):
        return None
    top_node = stmts[0].get("node")
    return top_node if isinstance(top_node, dict) else None


def extract_direct_cohort_where_from_ast(
    sql: str,
    base_view: str | None = None,
) -> str | None:
    """Extract ONLY the WHERE predicate from a direct single-BASE_TABLE SELECT targeting `base_view`
    (or `v_focus_cohort` / `v_focus_segment_window`), completely ignoring CTE-local or outer
    CTE-referencing WHERE clauses (immune to `r.rn`, `t0.rn0`, `prev_ta`).
    """
    clean_sql = str(sql or "").strip()
    if not clean_sql:
        return None
    top_node = _parse_single_select_ast(clean_sql)
    if not isinstance(top_node, dict) or top_node.get("type") != "SELECT_NODE":
        return None

    cte_names: set[str] = set()
    for entry in (top_node.get("cte_map") or {}).get("map") or []:
        if isinstance(entry, dict):
            ck = str(entry.get("key") or "").strip().lower()
            if ck:
                cte_names.add(ck)

    from_table = top_node.get("from_table")
    if not isinstance(from_table, dict) or from_table.get("type") != "BASE_TABLE":
        return None

    tbl_name = str(from_table.get("table_name") or "").strip().lower()
    if not tbl_name or tbl_name in cte_names:
        return None

    target_low = str(base_view or "").strip().lower()
    if target_low:
        allowed_targets = {target_low, "v_focus_cohort", "v_focus_segment_window"}
    else:
        allowed_targets = set(ALLOWED_VIEWS) | {"v_focus_cohort", "v_focus_segment_window"}
    if tbl_name not in allowed_targets:
        return None

    where_node = top_node.get("where_clause")
    if not isinstance(where_node, dict):
        return None

    # Reject WHERE predicates that reference any CTE (via subquery) or foreign table qualifiers (e.g. r.rn / alias.col)
    allowed_qualifiers = {tbl_name} | ({target_low} if target_low else set())
    invalid_ref = False

    def _check_where_ast(obj: Any, *, in_subquery: bool = False) -> None:
        nonlocal invalid_ref
        if invalid_ref:
            return
        if isinstance(obj, list):
            for it in obj:
                _check_where_ast(it, in_subquery=in_subquery)
            return
        if not isinstance(obj, dict):
            return
        otype = obj.get("type")
        oclass = obj.get("class")
        if otype == "BASE_TABLE":
            tn = str(obj.get("table_name") or "").strip().lower()
            if tn and tn in cte_names:
                invalid_ref = True
                return
        if otype == "SUBQUERY" or oclass == "SUBQUERY":
            if cte_names:
                _check_where_ast(obj.get("subquery"), in_subquery=True)
            return
        if not in_subquery and (otype == "COLUMN_REF" or oclass == "COLUMN_REF"):
            cnames = obj.get("column_names") or []
            if isinstance(cnames, list) and len(cnames) >= 2:
                if len(cnames) > 2 or str(cnames[0] or "").strip().lower() not in allowed_qualifiers:
                    invalid_ref = True
                    return
        for v in obj.values():
            if isinstance(v, (dict, list)):
                _check_where_ast(v, in_subquery=in_subquery)

    _check_where_ast(where_node)
    if invalid_ref:
        return None

    return _slice_ast_node_sql(clean_sql.encode("utf-8"), where_node)


def validate_where_ast_columns(
    where_sql: str,
    base_view: str,
    *,
    allowed_columns: Iterable[str] | None = None,
) -> list[str]:
    """Inspect DuckDB AST `COLUMN_REF` nodes inside a cohort `WHERE` fragment:
    - Reject foreign table qualifiers (anything other than unqualified or `base_view`).
    - When `allowed_columns` is provided, verify every referenced column exists in `base_view`.
    """
    clean_view = str(base_view or "").strip().lower()
    raw = str(where_sql or "").strip()
    if not raw:
        return []
    top_node = _parse_single_select_ast(f"SELECT 1 FROM {clean_view} WHERE ({raw})")
    if not isinstance(top_node, dict) or top_node.get("type") != "SELECT_NODE":
        raise UnsafeSqlError("WHERE 条件片段 AST 解析失败")
    where_node = top_node.get("where_clause")
    if not isinstance(where_node, dict):
        return []

    allowed_cols_lower: set[str] | None = (
        {str(c).strip().lower() for c in allowed_columns if str(c).strip()}
        if allowed_columns is not None
        else None
    )
    referenced: list[str] = []

    def _walk_refs(obj: Any) -> None:
        if isinstance(obj, list):
            for it in obj:
                _walk_refs(it)
            return
        if not isinstance(obj, dict):
            return
        otype = obj.get("type")
        oclass = obj.get("class")
        # Stop at nested subqueries; their column refs belong to inner FROM tables
        if otype == "SUBQUERY" or oclass == "SUBQUERY":
            return
        if otype == "COLUMN_REF" or oclass == "COLUMN_REF":
            cnames = obj.get("column_names") or []
            if isinstance(cnames, list) and cnames:
                if len(cnames) > 2:
                    raise UnsafeSqlError(
                        f"WHERE 条件片段包含非法多级表限定符: {'.'.join(str(x) for x in cnames)!r}"
                    )
                if len(cnames) == 2:
                    qual = str(cnames[0] or "").strip().lower()
                    if qual != clean_view:
                        raise UnsafeSqlError(
                            f"WHERE 条件片段包含非法外表限定符 {qual!r}（列 {'.'.join(str(x) for x in cnames)!r}，"
                            f"仅允许无限定符或 {clean_view!r}）"
                        )
                col_name = str(cnames[-1] or "").strip()
                if col_name:
                    if allowed_cols_lower is not None and col_name.lower() not in allowed_cols_lower:
                        raise UnsafeSqlError(
                            f"WHERE 条件片段引用了视图 {clean_view!r} 中不存在的列: {col_name!r}"
                        )
                    referenced.append(col_name)
            return
        for v in obj.values():
            if isinstance(v, (dict, list)):
                _walk_refs(v)

    _walk_refs(where_node)
    return referenced


def extract_count_star_aliases_from_ast(sql: str) -> list[str]:
    """Extract output column names/aliases corresponding to unfiltered, non-distinct `COUNT(*)` / `COUNT(1)` projections."""
    top_node = _parse_single_select_ast(sql)
    if not isinstance(top_node, dict) or top_node.get("type") != "SELECT_NODE":
        return []
    aliases: list[str] = []
    for expr in top_node.get("select_list") or []:
        if not isinstance(expr, dict):
            continue
        if expr.get("class") != "FUNCTION" and expr.get("type") != "FUNCTION":
            continue
        fn = str(expr.get("function_name") or "").strip().lower()
        if expr.get("distinct") is True or expr.get("filter") is not None:
            continue
        is_count_star = fn == "count_star"
        if not is_count_star and fn == "count":
            args = expr.get("arguments") or []
            if len(args) == 1 and isinstance(args[0], dict):
                arg_expr = args[0].get("expression") if "expression" in args[0] else args[0]
                if isinstance(arg_expr, dict) and arg_expr.get("class") == "CONSTANT":
                    is_count_star = True
        if not is_count_star:
            continue
        alias = str(expr.get("alias") or "").strip()
        if alias:
            aliases.append(alias)
        else:
            aliases.append("count_star()")
    return aliases


