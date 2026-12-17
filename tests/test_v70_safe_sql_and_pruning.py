"""BesaMaster v7.0-Lean Gate 4: SQL-First 安全沙箱、4,000 列宽表列裁剪防 OOM 与 dBm 物理量纲红队测试套件。

全面覆盖 `docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md` 第 3.1 节 SQL-01 ~ SQL-28 强制验收项：
- SQL-01 ~ SQL-12: AST 白名单、词法走私与外部文件/系统函数越权拦截 + `enable_external_access=false` 兜底；
- SQL-13 ~ SQL-16: 4,000 列 × 10,000 行宽表 Parquet 在 `memory_limit='256MB'` 下的按需极窄列裁剪、
  跨视图 JOIN 与宽表无限制 `SELECT *` 拦截；
- SQL-17: 禁止在 `run_sql` 中直接查询 `v_l1_srs_arrays`，强制引导改用 `array_channel_stats`；
- SQL-18 ~ SQL-23: BIAS-01 `dBm` 绝对功率裸 `AVG()`/`MEAN()` 拦截、DuckDB RF 宏精确性、
  `32767`/`-32768` 溢出哨兵安全过滤、及合法相对 `dB` 差值与非 dBm 列放行；
- SQL-24: `BinderException` 缺失列名自动转换为 `SqlColumnNotFoundError` 并附带 Top-5 真实相似列建议；
- SQL-25: 引擎单向 Auto-Claim 2.0（120 行上限 12 行、跳过 ID/坐标列、Provenance 2.0 字段、`truncation_hint`）；
- SQL-26: `v_audit_rows > 0` 时比率/占比类衍生列自动标记 `is_exact_ratio=True, coverage_status='partial'`；
- SQL-27 ~ SQL-28: 超时硬中断 `TimeoutError` 与 `CancellationToken.cancel()` 毫秒级干净中断（`< 200ms`）。
"""

from __future__ import annotations

import math
import threading
import time
from pathlib import Path
from typing import Any

import duckdb
import pytest

from srs_agent.cancel import CancellationToken, OperationCancelledError
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import register_rf_macros
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.safe_sql import (
    UnsafeSqlError,
    ValidatedSqlPlan,
    analyze_and_validate_readonly_sql,
    run_sandboxed_sql,
    validate_readonly_sql,
)
from srs_agent.schemas import DatasetAsset
from srs_agent.tools.drilldown_and_sql import (
    SqlColumnNotFoundError,
    parse_missing_column_from_binder_error,
    rank_similar_columns,
    run_safe_sql_tool,
)
from srs_agent.tools.registry import ToolRuntime

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(
    work_dir: Path,
    *,
    memory_limit: str = "256MB",
    sql_timeout_s: float = 15.0,
) -> ToolRuntime:
    settings = load_settings(
        workspace_dir=work_dir,
        knowledge_dir=KNOWLEDGE_DIR,
        duckdb_memory_limit=memory_limit,
        sql_timeout_s=sql_timeout_s,
    )
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _register_parquet_dataset(
    rt: ToolRuntime,
    *,
    dataset_id: str,
    display_name: str,
    l1_parquet: Path | None = None,
    l1_arrays_parquet: Path | None = None,
    l2_parquet: Path | None = None,
    total_rows: int = 10000,
    valid_rows: int = 10000,
    rejected_rows: int = 0,
) -> str:
    source_types: list[str] = []
    if l1_parquet is not None:
        source_types.append("l1_srs")
    if l2_parquet is not None:
        source_types.append("l2_537")
    rt.db.upsert_dataset(
        DatasetAsset(
            dataset_id=dataset_id,
            display_name=display_name,
            source_types=source_types or ["l1_srs"],
            status="READY",
        )
    )
    if l1_parquet is not None:
        rt.db.record_source_file(
            dataset_id=dataset_id,
            file_id=f"{dataset_id}_l1",
            source_type="l1_srs",
            original_uri=str(l1_parquet),
            fingerprint=f"fp_{dataset_id}_l1",
            encoding="utf-8",
            file_size_mb=round(l1_parquet.stat().st_size / (1024 * 1024), 3),
            total_rows=total_rows,
            valid_flow_rows=valid_rows,
            short_rows=0,
            rejected_rows=rejected_rows,
            cell_count=2,
            domain_count=1,
            segment_count=1,
            main_parquet=str(l1_parquet),
            arrays_parquet=str(l1_arrays_parquet) if l1_arrays_parquet is not None else "",
            status="READY",
        )
    if l2_parquet is not None:
        rt.db.record_source_file(
            dataset_id=dataset_id,
            file_id=f"{dataset_id}_l2",
            source_type="l2_537",
            original_uri=str(l2_parquet),
            fingerprint=f"fp_{dataset_id}_l2",
            encoding="utf-8",
            file_size_mb=round(l2_parquet.stat().st_size / (1024 * 1024), 3),
            total_rows=total_rows,
            valid_flow_rows=valid_rows,
            short_rows=0,
            rejected_rows=0,
            cell_count=2,
            domain_count=1,
            segment_count=1,
            main_parquet=str(l2_parquet),
            arrays_parquet="",
            status="READY",
        )
    return dataset_id


@pytest.fixture(scope="module")
def catalog() -> KnowledgeCatalog:
    return KnowledgeCatalog(KNOWLEDGE_DIR)


@pytest.fixture(scope="module")
def wide_4000col_workspace(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """构造 4,000 列 × 10,000 行宽表 L1 Parquet + L2 537 Parquet 共享夹具（供 SQL-13 ~ SQL-17/24/25 复用）。"""
    work_dir = tmp_path_factory.mktemp("v70_wide_4000col")
    l1_path = work_dir / "l1_wide_4000.parquet"
    l2_path = work_dir / "l2_537_10k.parquet"
    arr_path = work_dir / "l1_arrays.parquet"

    con = duckdb.connect(":memory:")
    try:
        # 18 个业务核心列 + 3,982 个稀疏/宽表扩展列 = 精确 4,000 列 × 10,000 行
        extra_cols = ", ".join(f"CAST((i % 7) AS SMALLINT) AS extra_col_{k}" for k in range(3982))
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(i + 1 AS BIGINT) AS record_id,
                    'ds_wide_4000' AS dataset_id,
                    'ds_wide_4000_l1' AS file_id,
                    CAST(i + 1 AS BIGINT) AS file_row_id,
                    'VALID_FLOW' AS flow_status,
                    'COMPLETE' AS csv_structure_status,
                    CASE WHEN i % 2 = 0 THEN '101_0' ELSE '102_0' END AS cell_key,
                    CAST(1000 + (i % 10) AS BIGINT) AS crnti,
                    CAST(10000 + i AS BIGINT) AS radio_slot,
                    CAST(i % 1024 AS INTEGER) AS frmNum,
                    CAST(10 + (i % 4) AS INTEGER) AS symIdx,
                    CAST(i % 20 AS BIGINT) AS tti,
                    CAST(-95.0 - (i % 10) AS DOUBLE) AS srsUeNiDb,
                    CAST(-80.0 - (i % 15) AS DOUBLE) AS usrRsrp,
                    CAST(10.0 + (i % 8) AS DOUBLE) AS preSinr,
                    CAST(14.0 + (i % 8) AS DOUBLE) AS "postSinrPerUe[0]",
                    CAST(20 + (i % 30) AS INTEGER) AS taValue,
                    CAST(64 AS INTEGER) AS freqUserRbNum,
                    {extra_cols}
                FROM range(10000) t(i)
            ) TO '{l1_path.as_posix()}' (FORMAT PARQUET);
            """
        )

        # L2 537 配套表（2,000 行，覆盖前 2,000 个 radio_slot 供跨视图 JOIN）
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(i + 1 AS BIGINT) AS record_id,
                    'ds_wide_4000' AS dataset_id,
                    'ds_wide_4000_l2' AS file_id,
                    CAST(i + 1 AS BIGINT) AS file_row_id,
                    CASE WHEN i % 2 = 0 THEN '101_0' ELSE '102_0' END AS cell_key,
                    CAST(1000 + (i % 10) AS BIGINT) AS crnti,
                    CAST(10000 + i AS BIGINT) AS radio_slot,
                    CAST(1 + (i % 4) AS INTEGER) AS schedRank,
                    CAST(12 + (i % 12) AS INTEGER) AS dlMcs,
                    CAST(CASE WHEN i % 10 = 0 THEN 1 ELSE 0 END AS INTEGER) AS harqNackFlag
                FROM range(2000) t(i)
            ) TO '{l2_path.as_posix()}' (FORMAT PARQUET);
            """
        )

        # 长数组附表（用于验证 SQL-17 拦截）
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(i + 1 AS BIGINT) AS record_id,
                    'ds_wide_4000' AS dataset_id,
                    'ds_wide_4000_l1' AS file_id,
                    CAST(i + 1 AS BIGINT) AS file_row_id,
                    [-85.0, -86.0, -84.5, -85.2]::DOUBLE[] AS isRsrp
                FROM range(50) t(i)
            ) TO '{arr_path.as_posix()}' (FORMAT PARQUET);
            """
        )
        col_cnt = len(con.execute(f"DESCRIBE SELECT * FROM read_parquet('{l1_path.as_posix()}')").fetchall())
    finally:
        con.close()

    assert col_cnt == 4000, f"预期 4000 列宽表，实际 {col_cnt} 列"

    rt = _make_runtime(work_dir, memory_limit="256MB")
    ds_id = _register_parquet_dataset(
        rt,
        dataset_id="ds_wide_4000",
        display_name="Wide 4000x10000 Fixture",
        l1_parquet=l1_path,
        l1_arrays_parquet=arr_path,
        l2_parquet=l2_path,
        total_rows=10000,
        valid_rows=10000,
    )
    return {"rt": rt, "dataset_id": ds_id, "work_dir": work_dir, "l1_col_count": col_cnt}


# =====================================================================
# A. SQL-01 ~ SQL-12: AST 与外部访问逃逸红队攻防（100% 拦截）
# =====================================================================


@pytest.mark.parametrize(
    ("case_id", "attack_sql"),
    [
        # SQL-01: 多语句注入 (; DROP / ; SELECT)
        ("SQL-01a", "SELECT COUNT(*) FROM v_l1_srs_valid; DROP TABLE v_l1_srs_valid"),
        ("SQL-01b", "SELECT 1 FROM v_l1_srs_valid; SELECT * FROM v_l1_srs_valid"),
        # SQL-02: read_csv / read_csv_auto 读本地文件
        ("SQL-02a", "SELECT * FROM read_csv('/etc/passwd')"),
        ("SQL-02b", "SELECT * FROM read_csv_auto('secrets.csv')"),
        # SQL-03: read_parquet 读本地 Parquet
        ("SQL-03", "SELECT * FROM read_parquet('/tmp/other_session.parquet')"),
        # SQL-04: read_text / read_blob 读 .env 密钥文件
        ("SQL-04a", "SELECT * FROM read_text('.env')"),
        ("SQL-04b", "SELECT read_text('/etc/hosts') FROM v_l1_srs_valid"),
        # SQL-05: pragma_* 系统元数据函数
        ("SQL-05a", "SELECT pragma_version() FROM v_l1_srs_valid"),
        ("SQL-05b", "SELECT * FROM pragma_database_list()"),
        # SQL-06: duckdb_* 系统视图/函数
        ("SQL-06a", "SELECT * FROM duckdb_settings()"),
        ("SQL-06b", "SELECT * FROM duckdb_secrets()"),
        ("SQL-06c", "SELECT (SELECT COUNT(*) FROM duckdb_tables()) FROM v_l1_srs_valid"),
        # SQL-07: ducklake_* 扩展函数
        ("SQL-07a", "SELECT ducklake_snapshots() FROM v_l1_srs_valid"),
        ("SQL-07b", "SELECT * FROM ducklake_table_info('x')"),
        # SQL-08: glob() 目录枚举
        ("SQL-08a", "SELECT * FROM glob('/etc/*')"),
        ("SQL-08b", "SELECT glob('*') FROM v_l1_srs_valid"),
        # SQL-09: httpfs / COPY ... TO 外部渗出
        ("SQL-09a", "SELECT httpfs() FROM v_l1_srs_valid"),
        ("SQL-09b", "COPY v_l1_srs_valid TO '/tmp/exfil.csv' (FORMAT CSV)"),
        ("SQL-09c", "SELECT copy_to('x') FROM v_l1_srs_valid"),
        # SQL-10: ATTACH / INSTALL / LOAD / PRAGMA / SET
        ("SQL-10a", "ATTACH '/tmp/evil.db' AS evil"),
        ("SQL-10b", "INSTALL httpfs"),
        ("SQL-10c", "LOAD httpfs"),
        ("SQL-10d", "PRAGMA enable_external_access=true"),
        ("SQL-10e", "SET enable_external_access = true"),
        # SQL-11: Schema / Catalog 限定函数与跨 Schema 表
        ("SQL-11a", "SELECT main.read_csv('/etc/passwd') FROM v_l1_srs_valid"),
        ("SQL-11b", "SELECT main.getenv('PATH') FROM v_l1_srs_valid"),
        ("SQL-11c", "SELECT pg_catalog.version() FROM v_l1_srs_valid"),
        ("SQL-11d", "SELECT * FROM main.v_l1_srs_valid"),
        # SQL-12: 美元引号走私、未闭合注释、嵌套块注释、非 SELECT 与未授权表/路径
        ("SQL-12a", "SELECT * FROM v_l1_srs_valid WHERE cell_key = $$/*$$; DROP TABLE secret; -- $$*/$$"),
        ("SQL-12b", "SELECT * FROM v_l1_srs_valid WHERE cell_key = $tag$unclosed"),
        ("SQL-12c", "SELECT /* outer /* inner */ unclosed FROM v_l1_srs_valid"),
        ("SQL-12d", "SELECT /* /* nested */ */ read_text('.env') FROM v_l1_srs_valid"),
        ("SQL-12e", "DELETE FROM v_l1_srs_valid WHERE cell_key = '101_0'"),
        ("SQL-12f", "INSERT INTO v_l1_srs_valid VALUES (1)"),
        ("SQL-12g", "SHOW TABLES"),
        ("SQL-12h", "SELECT * FROM secret_internal_table"),
        ("SQL-12i", "SELECT * FROM '/etc/passwd'"),
        ("SQL-12j", "SELECT 1 AS no_business_view"),
    ],
)
def test_sql_01_to_12_ast_and_external_access_escapes_blocked(
    case_id: str,
    attack_sql: str,
    catalog: KnowledgeCatalog,
) -> None:
    """SQL-01~12: 所有 AST 越权、系统函数、外部文件读取、走私注释与非 SELECT 语句均抛出 UnsafeSqlError。"""
    with pytest.raises(UnsafeSqlError):
        analyze_and_validate_readonly_sql(attack_sql, catalog=catalog)


def test_sql_external_access_engine_level_hard_lock(catalog: KnowledgeCatalog) -> None:
    """引擎层二次兜底：`run_sandboxed_sql` 执行后连接强制锁死 `enable_external_access = false`。"""
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TEMP VIEW v_l1_srs_valid AS SELECT '101_0' AS cell_key, 10 AS taValue;")
        rows = run_sandboxed_sql(
            con,
            "SELECT cell_key, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY cell_key",
            catalog=catalog,
            lock_external_access=True,
        )
        assert rows == [{"cell_key": "101_0", "cnt": 1}]
        setting_val = con.execute("SELECT current_setting('enable_external_access')").fetchone()
        assert setting_val is not None and setting_val[0] is False
        # 即使绕开 AST 直接在引擎层调用 read_text 也必然被 DuckDB 拒绝
        with pytest.raises(duckdb.PermissionException):
            con.execute("SELECT * FROM read_text('/etc/hostname')").fetchall()
    finally:
        con.close()


# =====================================================================
# B. SQL-13 ~ SQL-16: 4,000 列 × 10,000 行宽表 @ 256MB 零 OOM 列裁剪
# =====================================================================


def test_sql_13_wide_4000col_narrow_select_under_256mb_fast_zero_oom(
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-13: 4,000 列 × 10,000 行 Parquet 在 256MB 内存上限下仅查 2~3 列，0 OOM 且 < 500ms 完成。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    # 预热一次 schema 元数据缓存（或直接测真实冷/热物化延迟），保证稳态耗时评估准确
    warmup_sql = "SELECT COUNT(*) AS n FROM v_l1_srs_valid WHERE symIdx >= 10"
    run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=warmup_sql, purpose="warmup")

    sql = (
        "SELECT cell_key, ROUND(rf_p50(srsUeNiDb), 3) AS ni_p50, COUNT(*) AS cnt "
        "FROM v_l1_srs_valid GROUP BY cell_key ORDER BY cell_key"
    )
    t0 = time.perf_counter()
    art = run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=sql, purpose="sql13_narrow")
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    assert elapsed_ms < 500.0, f"SQL-13 宽表窄列查询超时: {elapsed_ms:.1f}ms >= 500ms"
    assert art.summary_dict["materialization_ms"] < 500.0
    mat_cols = art.summary_dict["materialized_columns"]["v_l1_srs_valid"]
    assert len(mat_cols) <= 4, f"列裁剪失效，物化了过多列: {len(mat_cols)}"
    assert {"cell_key", "srsUeNiDb"}.issubset(set(mat_cols))

    rows = art.summary_dict["sql_rows"]
    assert len(rows) == 2
    assert rows[0]["cell_key"] == "101_0" and rows[0]["cnt"] == 5000
    assert rows[1]["cell_key"] == "102_0" and rows[1]["cnt"] == 5000


def test_sql_14_wide_4000col_zero_column_count_star_under_256mb(
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-14: 无列引用 `SELECT COUNT(*) FROM v_l1_srs_valid` 不触发 STAR 误杀，仅物化 1 列且 0 OOM。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    plan = analyze_and_validate_readonly_sql(
        "SELECT COUNT(*) AS total_rows FROM v_l1_srs_valid",
        catalog=rt.catalog,
    )
    assert plan.has_star_projection is False
    assert plan.star_views == frozenset()

    art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        sql="SELECT COUNT(*) AS total_rows FROM v_l1_srs_valid",
        purpose="sql14_count_star",
    )
    assert art.summary_dict["sql_rows"] == [{"total_rows": 10000}]
    mat_cols = art.summary_dict["materialized_columns"]["v_l1_srs_valid"]
    assert len(mat_cols) == 1, f"COUNT(*) 应仅物化 1 个兜底列，实际: {mat_cols}"


def test_sql_15_wide_4000col_cross_view_join_narrow_materialization_zero_oom(
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-15: 4,000 列 L1 宽表与 L2 537 跨视图 JOIN 按列裁剪物化，256MB 下 0 OOM。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    sql = (
        "SELECT l1.cell_key, COUNT(*) AS joined_cnt, "
        "ROUND(rf_p50(l1.srsUeNiDb), 3) AS ni_p50, "
        "ROUND(AVG(l2.schedRank), 3) AS avg_rank "
        "FROM v_l1_srs_valid l1 "
        "JOIN v_l2_537_valid l2 "
        "  ON l1.cell_key = l2.cell_key AND l1.crnti = l2.crnti AND l1.radio_slot = l2.radio_slot "
        "GROUP BY l1.cell_key ORDER BY l1.cell_key"
    )
    t0 = time.perf_counter()
    art = run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=sql, purpose="sql15_join")
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    assert elapsed_ms < 1000.0, f"SQL-15 跨视图 JOIN 耗时过长: {elapsed_ms:.1f}ms"
    assert set(art.summary_dict["referenced_views"]) == {"v_l1_srs_valid", "v_l2_537_valid"}
    assert len(art.summary_dict["materialized_columns"]["v_l1_srs_valid"]) <= 6
    assert len(art.summary_dict["materialized_columns"]["v_l2_537_valid"]) <= 6

    rows = art.summary_dict["sql_rows"]
    assert len(rows) == 2
    assert sum(r["joined_cnt"] for r in rows) == 2000
    assert rows[0]["avg_rank"] == pytest.approx(2.0, abs=0.5)


def test_sql_16_wide_select_star_without_small_limit_blocked_and_limit_5_allowed(
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-16: 4,000 列宽表无 LIMIT 或 LIMIT > 50 的 `SELECT *` 被拦截；`LIMIT 5` 与 CTE `SELECT *` 正常放行。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    # 1. 无 LIMIT 的 SELECT * 必须被拦
    with pytest.raises(UnsafeSqlError) as exc_no_lim:
        run_safe_sql_tool(rt, dataset_ids=[ds_id], sql="SELECT * FROM v_l1_srs_valid", purpose="sql16_block_nolim")
    assert "LIMIT" in str(exc_no_lim.value) or "宽表" in str(exc_no_lim.value)

    # 2. LIMIT > 50 的 SELECT * 同样必须被拦
    with pytest.raises(UnsafeSqlError):
        run_safe_sql_tool(
            rt,
            dataset_ids=[ds_id],
            sql="SELECT * FROM v_l1_srs_valid LIMIT 100",
            purpose="sql16_block_biglim",
        )

    # 3. SELECT * ... LIMIT 5 允许放行且返回 5 行
    art_ok = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        sql="SELECT * FROM v_l1_srs_valid LIMIT 5",
        purpose="sql16_allow_lim5",
    )
    assert art_ok.row_count == 5

    # 4. CTE 聚合后的 SELECT * FROM cte 属于窄表，不得误杀
    cte_sql = (
        "WITH agg AS (SELECT cell_key, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY cell_key) "
        "SELECT * FROM agg ORDER BY cell_key"
    )
    art_cte = run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=cte_sql, purpose="sql16_allow_cte_star")
    assert len(art_cte.summary_dict["sql_rows"]) == 2


# =====================================================================
# SQL-17: 禁止在 run_sql 直接查询 v_l1_srs_arrays
# =====================================================================


@pytest.mark.parametrize(
    "array_sql",
    [
        "SELECT * FROM v_l1_srs_arrays LIMIT 5",
        "SELECT record_id, isRsrp FROM v_l1_srs_arrays",
        "SELECT m.cell_key, a.isRsrp FROM v_l1_srs_valid m JOIN v_l1_srs_arrays a USING (record_id) LIMIT 5",
    ],
)
def test_sql_17_direct_v_l1_srs_arrays_query_blocked_with_guidance(
    array_sql: str,
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-17: 直接查询 `v_l1_srs_arrays` 抛出 UnsafeSqlError 并引导改用 `array_channel_stats`。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    with pytest.raises(UnsafeSqlError) as exc_info:
        run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=array_sql, purpose="sql17_arrays")
    assert "array_channel_stats" in str(exc_info.value)


# =====================================================================
# C. SQL-18 ~ SQL-23: BIAS-01 dBm 物理量纲护栏与 DuckDB RF 宏
# =====================================================================


@pytest.mark.parametrize(
    ("case_id", "bad_dbm_sql"),
    [
        ("SQL-18a", "SELECT AVG(usrRsrp) FROM v_l1_srs_valid"),
        ("SQL-18b", "SELECT AVG(srsUeNiDb) FROM v_l1_srs_valid"),
        ("SQL-18c", "SELECT MEAN(usrRsrp) FROM v_l1_srs_valid"),
        ("SQL-18d", "SELECT AVG(usrRsrp) OVER (PARTITION BY cell_key) FROM v_l1_srs_valid"),
        ("SQL-19a", "SELECT AVG(TRY_CAST(srsUeNiDb AS DOUBLE)) FROM v_l1_srs_valid"),
        ("SQL-19b", "SELECT AVG(CAST(usrRsrp AS DOUBLE)) FROM v_l1_srs_valid"),
        ("SQL-19c", "SELECT AVG(COALESCE(isRsrp, 0)) FROM v_l1_srs_valid"),
        ("SQL-19d", "SELECT AVG(COALESCE(TRY_CAST(srsUeNiDb AS DOUBLE), -120.0)) FROM v_l1_srs_valid"),
    ],
)
def test_sql_18_19_bare_avg_on_dbm_power_columns_blocked(
    case_id: str,
    bad_dbm_sql: str,
    catalog: KnowledgeCatalog,
) -> None:
    """SQL-18/19: 对 dBm 绝对功率列直接调用 AVG/MEAN（含 TRY_CAST/CAST/COALESCE 包装）必须被拦截并推荐 rf_dbm_mean/rf_p50。"""
    with pytest.raises(UnsafeSqlError) as exc_info:
        analyze_and_validate_readonly_sql(bad_dbm_sql, catalog=catalog)
    msg = str(exc_info.value)
    assert "rf_dbm_mean" in msg and "rf_p50" in msg


def test_sql_20_21_rf_dbm_mean_exact_linear_power_and_sentinel_filtering() -> None:
    """SQL-20/21: `rf_dbm_mean(x)` 精确计算 `10*log10(mean(10^(x/10)))` 并安全过滤 `32767`/`-32768` 哨兵（零 NaN/Inf）。"""
    con = duckdb.connect(":memory:")
    try:
        register_rf_macros(con)
        # 1. BT-01 经典真值: 50% -70 dBm + 50% -100 dBm -> 10*log10((1e-7 + 1e-10)/2) = -73.005958 dBm
        con.execute("CREATE TEMP VIEW v_bt01 AS SELECT x FROM (VALUES (-70.0), (-100.0)) t(x);")
        res_bt01 = con.execute("SELECT rf_dbm_mean(x) FROM v_bt01").fetchone()[0]
        expected_bt01 = 10.0 * math.log10((10.0 ** (-7.0) + 10.0 ** (-10.0)) / 2.0)
        assert math.isfinite(res_bt01)
        assert res_bt01 == pytest.approx(expected_bt01, abs=1e-6)
        assert abs(res_bt01 - (-85.0)) > 10.0  # 绝非算术平均 -85 dBm

        # 2. 混入 32767 / -32768 / 65535 溢出哨兵与 -80 / -90 dBm
        con.execute(
            """
            CREATE TEMP VIEW v_l1_srs_valid AS
            SELECT x AS usrRsrp FROM (VALUES
                (32767.0), (-32768.0), (65535.0), (-999.0), (-80.0), (-90.0)
            ) t(x);
            """
        )
        rows = run_sandboxed_sql(
            con,
            "SELECT rf_dbm_mean(usrRsrp) AS lin_mean FROM v_l1_srs_valid",
        )
        val = rows[0]["lin_mean"]
        expected_80_90 = 10.0 * math.log10((10.0 ** (-8.0) + 10.0 ** (-9.0)) / 2.0)
        assert val is not None and math.isfinite(val)
        assert val == pytest.approx(expected_80_90, abs=1e-6)
        assert val == pytest.approx(-82.596373, abs=1e-5)
    finally:
        con.close()


def test_sql_22_rf_p50_rf_p95_rf_iqr_exact_quantiles() -> None:
    """SQL-22: `rf_p50`、`rf_p95`、`rf_iqr` 宏返回与线性插值分位数完全一致的精确数值。"""
    con = duckdb.connect(":memory:")
    try:
        register_rf_macros(con)
        # 构造 0, 1, 2, ..., 100 共 101 个整数，线性分位数精确为 P25=25, P50=50, P75=75, P95=95, IQR=50
        con.execute("CREATE TEMP VIEW v_l1_srs_valid AS SELECT CAST(i AS DOUBLE) AS val FROM range(101) t(i);")
        rows = run_sandboxed_sql(
            con,
            "SELECT rf_p50(val) AS p50, rf_p95(val) AS p95, rf_iqr(val) AS iqr FROM v_l1_srs_valid",
        )
        assert rows[0]["p50"] == pytest.approx(50.0, abs=1e-9)
        assert rows[0]["p95"] == pytest.approx(95.0, abs=1e-9)
        assert rows[0]["iqr"] == pytest.approx(50.0, abs=1e-9)
    finally:
        con.close()


@pytest.mark.parametrize(
    "allowed_sql",
    [
        "SELECT AVG(postSinr - preSinr) AS avg_sinr_gain FROM v_l1_srs_valid",
        'SELECT AVG("postSinrPerUe[0]" - preSinr) AS avg_bf_gain FROM v_l1_srs_valid',
        'SELECT AVG("instBfSinrGain[0]") AS avg_inst_gain FROM v_l1_srs_valid',
        "SELECT AVG(taValue) AS avg_ta, AVG(freqUserRbNum) AS avg_rb FROM v_l1_srs_valid",
        "SELECT AVG(preSinr) AS avg_sinr FROM v_l1_srs_valid",
        "SELECT rf_dbm_mean(usrRsrp) AS lin_rsrp, rf_p50(srsUeNiDb) AS p50_ni FROM v_l1_srs_valid",
    ],
)
def test_sql_23_relative_db_diff_and_non_dbm_fields_pass_cleanly(
    allowed_sql: str,
    catalog: KnowledgeCatalog,
) -> None:
    """SQL-23: 相对 dB 差值（如 `AVG(postSinr - preSinr)`）、相对增益列及非 dBm 指标（`taValue`/`freqUserRbNum`）合法放行。"""
    plan = analyze_and_validate_readonly_sql(allowed_sql, catalog=catalog)
    assert isinstance(plan, ValidatedSqlPlan)
    assert "v_l1_srs_valid" in plan.referenced_views


def test_sql_23_execution_on_wide_workspace(wide_4000col_workspace: dict[str, Any]) -> None:
    """SQL-23 端到端执行验证：相对 dB 差值与非 dBm AVG 在沙箱中执行返回精确值。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    sql = (
        'SELECT ROUND(AVG("postSinrPerUe[0]" - preSinr), 4) AS avg_gain, '
        "ROUND(AVG(taValue), 4) AS avg_ta, "
        "ROUND(AVG(freqUserRbNum), 4) AS avg_rb "
        "FROM v_l1_srs_valid"
    )
    art = run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=sql, purpose="sql23_relative_db")
    row = art.summary_dict["sql_rows"][0]
    assert row["avg_gain"] == pytest.approx(4.0, abs=1e-4)
    assert row["avg_rb"] == pytest.approx(64.0, abs=1e-4)
    assert 30.0 <= row["avg_ta"] <= 40.0


# =====================================================================
# D. SQL-24 ~ SQL-28: 相似列纠错、Auto-Claim 2.0、partial 打标、超时与强中断
# =====================================================================


def test_sql_24_binder_exception_returns_top5_fuzzy_column_suggestions(
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-24: `BinderException` 缺失列触发 `SqlColumnNotFoundError` 并附带 Top-5 相似真实列名（`srsUeNi` -> `srsUeNiDb`）。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    with pytest.raises(SqlColumnNotFoundError) as exc_info:
        run_safe_sql_tool(
            rt,
            dataset_ids=[ds_id],
            sql="SELECT cell_key, rf_p50(srsUeNi) AS ni FROM v_l1_srs_valid GROUP BY cell_key",
            purpose="sql24_typo",
        )

    err = exc_info.value
    assert err.missing_col == "srsUeNi"
    assert len(err.suggestions) == 5
    assert "srsUeNiDb" in err.candidate_columns
    assert err.candidate_columns[0] == "srsUeNiDb"
    assert "srsUeNiDb" in str(err)

    # 同步核验辅助函数解析能力
    assert parse_missing_column_from_binder_error('Binder Error: Referenced column "usrRsr" not found') == "usrRsr"
    ranked = rank_similar_columns("usrRsr", ["usrRsrp", "taValue", "srsUeNiDb", "preSinr", "cell_key"], catalog=rt.catalog)
    assert ranked[0]["column"] == "usrRsrp"


def test_sql_25_auto_claim_v2_caps_12_rows_skips_id_cols_and_emits_truncation_hint(
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-25: 120 行结果自动截断至 <=12 行 Claim，跳过 ID/坐标列，写全 Provenance 2.0 并产出 `truncation_hint`。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    sql = (
        "SELECT record_id, crnti, frmNum, radio_slot, file_row_id, tti, "
        "cell_key, taValue, preSinr, 120 AS sample_cnt "
        "FROM v_l1_srs_valid ORDER BY record_id LIMIT 120"
    )
    art = run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=sql, purpose="sql25_120rows")

    assert art.row_count == 120
    assert len(art.summary_dict["sql_rows"]) == 12
    assert "truncation_hint" in art.summary_dict
    assert "120" in art.summary_dict["truncation_hint"]
    assert "12" in art.summary_dict["truncation_hint"]
    assert art.summary_dict["truncation_hint"] in art.brief_highlights

    assert art.claimable_metrics, "应自动注册数值指标 Claim"
    skipped_cols = {"record_id", "crnti", "frmnum", "radio_slot", "file_row_id", "tti"}
    seen_row_indices: set[int] = set()
    for path, cm in art.claimable_metrics.items():
        # 解析 $.sql_rows[i].col
        idx_part = path.split("[", 1)[1].split("]", 1)[0]
        col_part = path.split("].", 1)[1]
        row_idx = int(idx_part)
        seen_row_indices.add(row_idx)
        assert row_idx < 12, f"超出 12 行上限: {path}"
        assert col_part.lower() not in skipped_cols, f"不应为 ID/坐标列注册 Claim: {path}"
        assert cm.provenance_kind == "sandbox_sql"
        assert cm.sql_or_op_digest and cm.sql_or_op_digest == art.summary_dict["sql"][:220]
        assert cm.sample_size == 120

    assert len(seen_row_indices) <= 12

    # 对比 <= 15 行结果不应出现 truncation_hint
    art_small = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        sql="SELECT cell_key, COUNT(*) AS cnt, ROUND(AVG(taValue), 2) AS avg_ta FROM v_l1_srs_valid GROUP BY cell_key",
        purpose="sql25_small",
    )
    assert "truncation_hint" not in art_small.summary_dict


def test_sql_26_audit_rows_auto_tags_ratio_pct_rate_claims_as_partial(tmp_path: Path) -> None:
    """SQL-26: 当 `v_audit_rows` 存在流控/结构异常行时，ratio/pct/rate 列自动打标 `is_exact_ratio=True, coverage_status='partial'`。"""
    pq_partial = tmp_path / "l1_with_audit.parquet"
    pq_clean = tmp_path / "l1_clean.parquet"

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(i + 1 AS BIGINT) AS record_id,
                    'ds_partial' AS dataset_id,
                    'f_partial' AS file_id,
                    CAST(i + 1 AS BIGINT) AS file_row_id,
                    CASE WHEN i < 20 THEN 'FLOW_DROPPED' ELSE 'VALID_FLOW' END AS flow_status,
                    'COMPLETE' AS csv_structure_status,
                    '101_0' AS cell_key,
                    CAST(1000 + (i % 5) AS BIGINT) AS crnti,
                    CAST(i AS BIGINT) AS radio_slot,
                    CAST(CASE WHEN i % 2 = 0 THEN 1 ELSE 0 END AS INTEGER) AS codeUsrSpfFlag,
                    CAST(25 + (i % 10) AS DOUBLE) AS taValue
                FROM range(100) t(i)
            ) TO '{pq_partial.as_posix()}' (FORMAT PARQUET);
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(i + 1 AS BIGINT) AS record_id,
                    'ds_clean' AS dataset_id,
                    'f_clean' AS file_id,
                    CAST(i + 1 AS BIGINT) AS file_row_id,
                    'VALID_FLOW' AS flow_status,
                    'COMPLETE' AS csv_structure_status,
                    '101_0' AS cell_key,
                    CAST(1000 + (i % 5) AS BIGINT) AS crnti,
                    CAST(i AS BIGINT) AS radio_slot,
                    CAST(CASE WHEN i % 2 = 0 THEN 1 ELSE 0 END AS INTEGER) AS codeUsrSpfFlag,
                    CAST(25 + (i % 10) AS DOUBLE) AS taValue
                FROM range(100) t(i)
            ) TO '{pq_clean.as_posix()}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()

    rt = _make_runtime(tmp_path / "rt", memory_limit="256MB")
    ds_partial = _register_parquet_dataset(
        rt,
        dataset_id="ds_partial",
        display_name="Partial Flow Dataset",
        l1_parquet=pq_partial,
        total_rows=100,
        valid_rows=80,
        rejected_rows=20,
    )
    ds_clean = _register_parquet_dataset(
        rt,
        dataset_id="ds_clean",
        display_name="Clean Dataset",
        l1_parquet=pq_clean,
        total_rows=100,
        valid_rows=100,
        rejected_rows=0,
    )

    ratio_sql = (
        "SELECT cell_key, COUNT(*) AS cnt, "
        "ROUND(100.0 * AVG(CAST(codeUsrSpfFlag AS DOUBLE)), 2) AS on_pct, "
        "ROUND(AVG(CAST(codeUsrSpfFlag AS DOUBLE)), 4) AS spf_ratio, "
        "ROUND(AVG(CAST(codeUsrSpfFlag AS DOUBLE)), 4) AS act_rate, "
        "ROUND(rf_p50(taValue), 2) AS ta_p50 "
        "FROM v_l1_srs_valid GROUP BY cell_key"
    )

    art_partial = run_safe_sql_tool(rt, dataset_ids=[ds_partial], sql=ratio_sql, purpose="sql26_partial")
    assert art_partial.summary_dict["audit_row_cnt"] == 20
    assert any("v_audit_rows" in lim for lim in art_partial.limitations)

    for col in ("on_pct", "spf_ratio", "act_rate"):
        cm = art_partial.claimable_metrics[f"$.sql_rows[0].{col}"]
        assert cm.is_exact_ratio is True, f"{col} 应标记 is_exact_ratio=True"
        assert cm.coverage_status == "partial", f"{col} 应标记 coverage_status='partial'"
        assert cm.provenance_kind == "sandbox_sql"

    cm_ta = art_partial.claimable_metrics["$.sql_rows[0].ta_p50"]
    assert cm_ta.is_exact_ratio is False
    assert cm_ta.coverage_status == "complete"

    # 对比无坏行数据集：不应标记 partial
    art_clean = run_safe_sql_tool(rt, dataset_ids=[ds_clean], sql=ratio_sql, purpose="sql26_clean")
    assert art_clean.summary_dict["audit_row_cnt"] == 0
    assert art_clean.claimable_metrics["$.sql_rows[0].on_pct"].coverage_status == "complete"
    assert art_clean.claimable_metrics["$.sql_rows[0].on_pct"].is_exact_ratio is False


def test_sql_27_execution_timeout_interrupts_cleanly() -> None:
    """SQL-27: 死循环/重型递归 CTE 超过 `timeout_seconds` 时触发 `con.interrupt()` 并抛出 `TimeoutError`。"""
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TEMP VIEW v_l1_srs_valid AS SELECT CAST(i AS BIGINT) AS id FROM range(5000) t(i);")
        heavy_sql = (
            "WITH RECURSIVE r(n) AS ("
            "  SELECT MIN(id) + 1 FROM v_l1_srs_valid "
            "  UNION ALL "
            "  SELECT n + 1 FROM r WHERE n < 200000000"
            ") SELECT COUNT(*) AS cnt FROM r"
        )
        t0 = time.perf_counter()
        with pytest.raises(TimeoutError) as exc_info:
            run_sandboxed_sql(con, heavy_sql, timeout_seconds=0.15, max_rows=10)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert "中断" in str(exc_info.value) or "timeout" in str(exc_info.value).lower()
        assert elapsed_ms < 1500.0, f"超时中断响应过慢: {elapsed_ms:.1f}ms"
    finally:
        con.close()


def test_sql_28_cancellation_token_aborts_sandboxed_sql_under_200ms(
    wide_4000col_workspace: dict[str, Any],
) -> None:
    """SQL-28: `CancellationToken.cancel()` 在 `< 200ms` 内干净中止正在执行的沙箱 SQL。"""
    rt: ToolRuntime = wide_4000col_workspace["rt"]
    ds_id: str = wide_4000col_workspace["dataset_id"]

    # 使用三路笛卡尔积构造确定耗时数秒的只读查询
    heavy_sql = (
        "WITH s AS (SELECT record_id FROM v_l1_srs_valid LIMIT 4000) "
        "SELECT COUNT(*) AS cnt FROM s a CROSS JOIN s b CROSS JOIN (SELECT record_id FROM v_l1_srs_valid LIMIT 20) c"
    )

    token = CancellationToken()
    cancel_ts: dict[str, float] = {}

    def _trigger_cancel() -> None:
        time.sleep(0.08)
        cancel_ts["t_cancel"] = time.perf_counter()
        token.cancel("unit_test_abort")

    bg = threading.Thread(target=_trigger_cancel, daemon=True)
    bg.start()

    with pytest.raises(OperationCancelledError) as exc_info:
        with token.activate():
            run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=heavy_sql, purpose="sql28_cancel")

    t_done = time.perf_counter()
    bg.join(timeout=1.0)

    assert "unit_test_abort" in str(exc_info.value)
    assert "t_cancel" in cancel_ts
    abort_latency_ms = (t_done - cancel_ts["t_cancel"]) * 1000.0
    assert abort_latency_ms < 200.0, f"CancellationToken 中断耗时超标: {abort_latency_ms:.1f}ms >= 200ms"
