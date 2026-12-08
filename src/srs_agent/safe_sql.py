"""受控只读 SQL 安全沙箱（v6.1）

防御纵深：
1. 词法/语法静态白名单校验：仅允许单条只读 SELECT / WITH ... SELECT，
   拦截一切 DDL/DML 关键字及 DuckDB 外部文件/环境变量读取表函数（read_csv / read_text / parquet_scan / glob / getenv 等），
   强制所有 FROM / JOIN 引用的基表属于已注册业务安全视图白名单（CTE 临时别名自动豁免）；
2. DuckDB 引擎级沙箱锁死：在 `:memory:` 实例完成 TEMP VIEW 挂载后，立即执行
   `SET enable_external_access = false;`，物理切断通过 SQL 访问本地磁盘、`.env` 或 SMB 共享盘的任何逃逸通道；
3. 独立守护线程 + `con.interrupt()`：严格落地超时硬中断（默认 15s），防止笛卡尔积拖垮工作台。
"""

from __future__ import annotations

import re
import threading
from typing import Any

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

_FORBIDDEN_FUNCTIONS_RE = re.compile(
    r"\b("
    r"read_csv|read_csv_auto|read_parquet|parquet_scan|parquet_metadata|parquet_schema|"
    r"read_json|read_json_auto|read_ndjson|read_text|read_blob|glob|getenv|"
    r"duckdb_settings|duckdb_Secrets|sqlite_scan|postgres_scan|httpfs"
    r")\s*\(",
    re.IGNORECASE,
)

_STRING_LITERAL_RE = re.compile(r"'(?:''|[^'])*'")
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_CTE_NAME_RE = re.compile(r"(?:\bWITH\b|,)\s*(?:RECURSIVE\s+)?([A-Za-z_][A-Za-z0-9_]*)\s+AS\s*\(", re.IGNORECASE)
_TABLE_REF_RE = re.compile(r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_.]*)", re.IGNORECASE)


class UnsafeSqlError(ValueError):
    """SQL 安全沙箱拦截异常。"""


def strip_sql_comments_and_literals(sql: str) -> str:
    """剥离注释与单引号字符串字面量，防止字符串干扰关键字/表名识别，也杜绝注释藏匿多语句。"""
    no_block = _BLOCK_COMMENT_RE.sub(" ", sql)
    no_line = _LINE_COMMENT_RE.sub(" ", no_block)
    return _STRING_LITERAL_RE.sub("''", no_line)


def validate_readonly_sql(sql: str, allowed_views: frozenset[str] = ALLOWED_VIEWS) -> str:
    """静态校验只读 SQL：单语句、禁外部表函数、仅允许白名单视图与本查询内 CTE。"""
    raw = (sql or "").strip()
    if not raw:
        raise UnsafeSqlError("SQL 不能为空")

    cleaned = strip_sql_comments_and_literals(raw).strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
        raw = raw.rstrip().rstrip(";").strip()
    if ";" in cleaned:
        raise UnsafeSqlError("禁止执行多语句 SQL（检测到分号分隔）")

    if not re.match(r"^(SELECT|WITH)\b", cleaned, re.IGNORECASE):
        raise UnsafeSqlError("仅允许 SELECT 或 WITH ... SELECT 只读查询")

    m_kw = _FORBIDDEN_SQL_KEYWORDS_RE.search(cleaned)
    if m_kw:
        raise UnsafeSqlError(f"拦截非只读或越权关键字: {m_kw.group(1).upper()}")

    m_fn = _FORBIDDEN_FUNCTIONS_RE.search(cleaned)
    if m_fn:
        raise UnsafeSqlError(f"拦截外部文件/系统函数调用: {m_fn.group(1)}()")

    # 识别本查询内定义的 CTE 名称，并校验所有 FROM/JOIN 目标均命中允许视图白名单
    cte_names = {m.group(1).lower() for m in _CTE_NAME_RE.finditer(cleaned)}
    allowed_lower = {v.lower() for v in allowed_views} | cte_names

    # 注意：EXTRACT(EPOCH FROM col) 中的 FROM 前紧跟关键字，排除时间函数内的 FROM
    cleaned_no_extract = re.sub(r"\bEXTRACT\s*\([^)]*\)", "0", cleaned, flags=re.IGNORECASE)
    refs = [m.group(1) for m in _TABLE_REF_RE.finditer(cleaned_no_extract)]
    if not refs:
        raise UnsafeSqlError("查询必须显式引用业务安全视图（如 v_l1_srs_valid）")

    for ref in refs:
        if ref.lower() not in allowed_lower:
            raise UnsafeSqlError(
                f"禁止访问未授权表或路径 {ref!r}；允许视图: {sorted(allowed_views)}"
            )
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
        cur = con.execute(f"SELECT * FROM ({safe_sql}) AS __safe_subq LIMIT {int(max_rows)}")
        cols = [desc[0] for desc in cur.description]
        rows = cur.fetchall()
    except Exception as exc:
        if timed_out.is_set():
            raise TimeoutError(f"SQL 执行超过 {timeout_seconds}s 预算已被强制中断") from exc
        raise
    finally:
        timer.cancel()

    return [sanitize_json_value(dict(zip(cols, r))) for r in rows]
