"""受控只读 SQL 安全沙箱（v6.2）

防御纵深（零外部依赖三层防线）：
1. 单遍有限状态词法分析器（strip_sql_comments_and_literals）+ 快速前置检查：
   正确处理单引号字符串（含 '' 与 E'\\'' 转义）、双引号标识符（含 "" 转义）、
   PostgreSQL 美元引号字面量（$tag$...$tag$）、行注释（--...\\n）及嵌套块注释（/* /* */ */），
   拒绝任何未闭合字面量/注释、多语句分号与 DDL/DML 越权关键字；
2. DuckDB 原生 C++ libpg_query AST 白名单校验（SELECT json_serialize_sql(?)）：
   在独立线程局部且锁死 `SET enable_external_access = false;` 的 `:memory:` 连接上解析真实 AST，
   与执行引擎 0% 解析差异；递归遍历 CTE（含 RECURSIVE）、JOIN（含逗号隐式 JOIN）、子查询及所有表达式，
   仅允许无 schema/catalog 限定的白名单视图与本查询内可见 CTE，对 TABLE_FUNCTION / SHOW_REF / PIVOT
   及系统/外部文件函数执行 fail-closed 拦截；
3. 引擎层单语句只读护栏（con.extract_statements）+ `SET enable_external_access = false;` +
   独立守护线程 `con.interrupt()` 超时硬中断（默认 15s），防止笛卡尔积 DoS 拖垮工作台。
"""

from __future__ import annotations

import json
import re
import threading
from typing import Any

import duckdb

from .schemas import sanitize_json_value

ALLOWED_VIEWS: frozenset[str] = frozenset(
    {
        "v_l1_srs_valid",
        "v_l1_srs_raw",
        "v_audit_rows",
        "v_l2_537_valid",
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
        "current_database",
        "current_catalog",
        "current_schemas",
        "version",
    }
)

_AST_PARSER_TLS = threading.local()


class UnsafeSqlError(ValueError):
    """SQL 安全沙箱拦截异常。"""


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


def _check_function_node(node: dict[str, Any]) -> None:
    """校验 AST 中任意 FUNCTION/WINDOW 节点：严禁 schema/catalog 限定或系统/外部文件函数。"""
    schema = str(node.get("schema") or "").strip()
    catalog = str(node.get("catalog") or "").strip()
    qpath = (node.get("qualified_name") or {}).get("path") or []
    fn_raw = str(node.get("function_name") or "").strip()
    fn_low = fn_raw.lower()

    if schema or catalog or len(qpath) > 1:
        disp = ".".join(str(p) for p in qpath) if qpath else f"{catalog}.{schema}.{fn_raw}".strip(".")
        raise UnsafeSqlError(f"禁止调用带 Schema/Catalog 限定的函数: {disp}()")

    if fn_low in _BLOCKED_FUNCTION_NAMES or any(fn_low.startswith(p) for p in _BLOCKED_FUNCTION_PREFIXES):
        raise UnsafeSqlError(f"拦截外部文件/系统函数调用: {fn_raw}()")


def _walk_expr(
    obj: Any,
    *,
    allowed_views_lower: frozenset[str],
    visible_ctes: frozenset[str],
    state: dict[str, int],
) -> None:
    """递归校验表达式子树（覆盖 SELECT 列表、WHERE、HAVING、JOIN ON、CASE、函数参数、QUALIFY、子查询等）。"""
    if isinstance(obj, list):
        for item in obj:
            _walk_expr(
                item,
                allowed_views_lower=allowed_views_lower,
                visible_ctes=visible_ctes,
                state=state,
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
            )
        elif isinstance(subq, dict):
            raise UnsafeSqlError("检测到无法解析的子查询节点")
        if "child" in obj:
            _walk_expr(
                obj.get("child"),
                allowed_views_lower=allowed_views_lower,
                visible_ctes=visible_ctes,
                state=state,
            )
        return

    if node_cls in ("FUNCTION", "WINDOW") or node_type in ("FUNCTION", "WINDOW"):
        _check_function_node(obj)

    if node_type in ("SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"):
        _walk_query_node(
            obj,
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        return

    for val in obj.values():
        if isinstance(val, (dict, list)):
            _walk_expr(
                val,
                allowed_views_lower=allowed_views_lower,
                visible_ctes=visible_ctes,
                state=state,
            )


def _walk_table_ref(
    tref: dict[str, Any] | None,
    *,
    allowed_views_lower: frozenset[str],
    visible_ctes: frozenset[str],
    state: dict[str, int],
) -> None:
    """递归校验 FROM / JOIN 表引用（fail-closed：拦截 TABLE_FUNCTION / SHOW_REF / PIVOT / 未知节点）。"""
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
        else:
            raise UnsafeSqlError(
                f"禁止访问未授权表或路径 {tname!r}；允许视图: {sorted(allowed_views_lower)}"
            )

        _walk_expr(
            tref.get("sample"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        _walk_expr(
            tref.get("at_clause"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        return

    if ttype == "JOIN":
        _walk_table_ref(
            tref.get("left"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        _walk_table_ref(
            tref.get("right"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        _walk_expr(
            tref.get("condition"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        _walk_expr(
            tref.get("ranking_expression"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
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
        )
        _walk_expr(
            tref.get("sample"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        return

    if ttype == "EXPRESSION_LIST":
        _walk_expr(
            tref.get("values"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=visible_ctes,
            state=state,
        )
        return

    # fail-closed: 拦截 TABLE_FUNCTION / SHOW_REF / PIVOT 及一切未显式放行的 TableRef 类型
    raise UnsafeSqlError(f"禁止使用未授权表函数或表引用类型: {ttype!r}")


def _walk_query_node(
    node: dict[str, Any],
    *,
    allowed_views_lower: frozenset[str],
    visible_ctes: frozenset[str],
    state: dict[str, int],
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
        )
        if cte_key:
            local_ctes.add(cte_key)

    scoped_ctes = frozenset(local_ctes)

    if ntype == "SELECT_NODE":
        _walk_table_ref(
            node.get("from_table"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=scoped_ctes,
            state=state,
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
                )
        for child in node.get("children") or []:
            if isinstance(child, dict):
                _walk_query_node(
                    child,
                    allowed_views_lower=allowed_views_lower,
                    visible_ctes=scoped_ctes,
                    state=state,
                )
        _walk_expr(
            node.get("modifiers"),
            allowed_views_lower=allowed_views_lower,
            visible_ctes=scoped_ctes,
            state=state,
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
        )
    _walk_expr(
        node.get("modifiers"),
        allowed_views_lower=allowed_views_lower,
        visible_ctes=rec_ctes,
        state=state,
    )


def _validate_sql_ast(sql: str, allowed_views_lower: frozenset[str]) -> None:
    """Layer 2：使用 DuckDB 原生 C++ json_serialize_sql 解析并校验真实 AST。"""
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

    state = {"real_view_refs": 0}
    _walk_query_node(
        top_node,
        allowed_views_lower=allowed_views_lower,
        visible_ctes=frozenset(),
        state=state,
    )
    if state["real_view_refs"] < 1:
        raise UnsafeSqlError("查询必须显式引用至少一个业务安全视图（如 v_l1_srs_valid）")


def validate_readonly_sql(sql: str, allowed_views: frozenset[str] = ALLOWED_VIEWS) -> str:
    """三层防线前两层静态校验：单遍词法检查 + DuckDB 原生 AST 递归白名单校验。"""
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
    _validate_sql_ast(raw, allowed_lower)
    return raw


def run_sandboxed_sql(
    con: Any,
    sql: str,
    *,
    timeout_seconds: float = 15.0,
    max_rows: int = 500,
    lock_external_access: bool = True,
    allowed_views: frozenset[str] = ALLOWED_VIEWS,
) -> list[dict[str, Any]]:
    """在已挂载好 TEMP VIEW 的 `:memory:` DuckDB 连接上安全执行只读查询。"""
    safe_sql = validate_readonly_sql(sql, allowed_views=allowed_views)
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
        raise
    finally:
        timer.cancel()

    return [sanitize_json_value(dict(zip(cols, r))) for r in rows]
