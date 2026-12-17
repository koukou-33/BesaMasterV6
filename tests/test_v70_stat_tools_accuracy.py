"""BesaMaster v7.0-Lean Gate 3: 参数化统计工具真值、SYS-02 防注入、工作区发现、Skills 与动态图表测试套件。

全面覆盖 `docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md` 第 3.2 节与 Wave 4 Gate 3 验收红线：
1. 纯 Python 统计原语真值精度（误差 < 1e-4 vs 精确 SciPy 参考真值）：
   - `mann_whitney_u_test`（无 ties 与含 ties + Cliff's delta）
   - `ks_2samp_test`（精确 D 与小/中/大 x Kolmogorov 渐近 P 值）
   - `bootstrap_diff_ci`（线性域 + `is_dbm=True` 含 `32767`/`-32768` 哨兵过滤 + `seed=42` 可复现）
2. SYS-02 `where_sql` AST 防注入护栏：
   - >= 6 种旁路注入载荷（`UNION`、`; DROP`、平衡括号逃逸、`read_text`、`duckdb_settings()`、`v_l1_srs_arrays` 等），
     直接调用 `validate_where_fragment` 与经由 `run_stat_tool` 全量阻断并抛出 `UnsafeSqlError`；
3. `run_stat_tool` 6 大确定性原语端到端真值验证：
   - `compare_groups`（含 dBm 线性均值差、BT-09 `N=3` `small_sample_warning`、分层差值）
   - `audit_confounders`（BT-03 辛普森悖论反转检出 + `summary_dict["audit_event"]` 账本 + 6 维默认混杂因子）
   - `decision_stump_scan`（OM-07 隐藏双因子规则 `freqUserRbNum < 32 & ktcIdx = 2` Lift > 5x 命中）
   - `co_moving_causal_scan`（BT-10 单调坐标列 `record_id`/`radio_slot`/`frmNum` 自动剔除 + 真实物理驱动 Top 排序）
   - `array_channel_stats`（OM-08 `rxAntNum=64` 截断抓 `isRsrp[17]` 且忽略 `[64..79]`，OM-09 `freqAntNi[24..27]`）
   - `domain_workflow`（`spf_audit` 输出 `residual_off_ratio` 与 BT-02 `sounding_round_on_ratio` vs `record_on_ratio`、`tdd_cli`）
4. `run_discover_workspace`（4,000+ 列中文语义/正则搜索、Top-3 样例值、dBm/方括号/长数组 `sql_hint`）；
5. `SkillRegistry` & `run_load_skill`（6 大 SOP Skills、索引 `< 250` tokens、`KeyError` 未知 ID、`ToolArtifact` 包装）；
6. `build_custom_chart_spec` & `run_emit_chart`（5 类图表 + `facet_col`、热力图 `visualMap.dimension == 2`、
   `NaN`/`Inf` 严格清洗、`> 3000` 保极值降采样、`source_artifact_id` 与 `inline_sql` 双数据源）。
"""

from __future__ import annotations

import json
import math
import random
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest

from srs_agent.config import load_settings
from srs_agent.knowledge.skills import (
    SKILL_IDS,
    SKILL_INDEX_MAX_CHARS,
    SKILL_INDEX_MAX_TOKENS,
    SkillRegistry,
    estimate_token_count,
    run_load_skill,
)
from srs_agent.reporting.chart_spec import build_custom_chart_spec
from srs_agent.safe_sql import UnsafeSqlError
from srs_agent.schemas import DatasetAsset, EvidenceType, SessionDatasetMount
from srs_agent.tools.discover_workspace import run_discover_workspace
from srs_agent.tools.drilldown_and_sql import run_safe_sql_tool
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_emit_chart
from srs_agent.tools.stat_tools import (
    STAT_TOOL_OPS,
    bootstrap_diff_ci,
    ks_2samp_test,
    mann_whitney_u_test,
    run_stat_tool,
    validate_where_fragment,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(work_dir: Path, *, memory_limit: str = "512MB") -> ToolRuntime:
    settings = load_settings(
        workspace_dir=work_dir,
        knowledge_dir=KNOWLEDGE_DIR,
        duckdb_memory_limit=memory_limit,
    )
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _register_dataset(
    rt: ToolRuntime,
    *,
    dataset_id: str,
    display_name: str,
    l1_parquet: Path | None = None,
    l1_arrays_parquet: Path | None = None,
    l2_parquet: Path | None = None,
    total_rows: int = 100,
    valid_rows: int = 100,
    rejected_rows: int = 0,
) -> str:
    st: list[str] = []
    if l1_parquet is not None:
        st.append("l1_srs")
    if l2_parquet is not None:
        st.append("l2_537")
    rt.db.upsert_dataset(
        DatasetAsset(
            dataset_id=dataset_id,
            display_name=display_name,
            source_types=st or ["l1_srs"],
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
            file_size_mb=round(l1_parquet.stat().st_size / (1024 * 1024), 4),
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
            file_size_mb=round(l2_parquet.stat().st_size / (1024 * 1024), 4),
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


# =====================================================================
# 1. Pure-Python 统计数学真值精度测试（误差 < 1e-4 vs SciPy 参考真值）
# =====================================================================


def test_mann_whitney_u_accuracy_no_ties_and_with_ties() -> None:
    """校验无 ties 与含 ties 的 Mann-Whitney U 统计量、Z 值、渐近双侧 P 值与 Cliff's delta（< 1e-4）。"""
    # Case 1: 完全分离无 ties（scipy.stats.mannwhitneyu([1..5], [6..10], method='asymptotic')）
    res1 = mann_whitney_u_test([1.0, 2.0, 3.0, 4.0, 5.0], [6.0, 7.0, 8.0, 9.0, 10.0])
    assert res1["u_stat"] == pytest.approx(0.0, abs=1e-6)
    assert res1["z_score"] == pytest.approx(-2.5067182441, abs=1e-4)
    assert res1["p_value"] == pytest.approx(0.0121857804, abs=1e-4)
    assert res1["cliffs_delta"] == pytest.approx(-1.0, abs=1e-6)

    # Case 2: 交错分布无 ties（a > b 方向为正）
    res2 = mann_whitney_u_test(
        [10.0, 12.0, 15.0, 18.0, 20.0, 22.0],
        [8.0, 11.0, 14.0, 16.0, 19.0, 25.0],
    )
    assert res2["u_stat"] == pytest.approx(20.0, abs=1e-6)
    assert res2["z_score"] == pytest.approx(0.2401922307, abs=1e-4)
    assert res2["p_value"] == pytest.approx(0.8101814431, abs=1e-4)
    assert res2["cliffs_delta"] == pytest.approx(1.0 / 9.0, abs=1e-4)

    # Case 3: 含多组同秩 ties（精确 tie 方差修正 + 连续性校正）
    res3 = mann_whitney_u_test([1.0, 2.0, 2.0, 3.0, 5.0], [2.0, 3.0, 3.0, 4.0, 6.0])
    assert res3["u_stat"] == pytest.approx(7.0, abs=1e-6)
    assert res3["z_score"] == pytest.approx(-1.0707459150, abs=1e-4)
    assert res3["p_value"] == pytest.approx(0.2842834320, abs=1e-4)
    assert res3["cliffs_delta"] == pytest.approx(-0.44, abs=1e-6)

    # 边界：空数组返回中性值且不崩溃
    res_empty = mann_whitney_u_test([], [1.0, 2.0])
    assert res_empty["p_value"] == 1.0 and res_empty["cliffs_delta"] == 0.0


def test_ks_2samp_accuracy_across_regimes() -> None:
    """校验双样本 KS 统计量 D 与 Kolmogorov 渐近 P 值（涵盖交替级数与 Jacobi-theta 小 x 分支，< 1e-4）。"""
    # Case 1: 完全分离 D = 1.0, n1=n2=5 -> scipy ks_2samp(..., method='asymp'): p = 0.0134758940
    ks1 = ks_2samp_test([1.0, 2.0, 3.0, 4.0, 5.0], [6.0, 7.0, 8.0, 9.0, 10.0])
    assert ks1["ks_stat"] == pytest.approx(1.0, abs=1e-6)
    assert ks1["d_stat"] == pytest.approx(1.0, abs=1e-6)
    assert ks1["p_value"] == pytest.approx(0.0134758940, abs=1e-4)

    # Case 2: 中等位移 D = 0.5, n1=n2=10 -> x = 0.5*sqrt(5), p = 0.1640791974
    ks2 = ks_2samp_test(list(range(1, 11)), list(range(6, 16)))
    assert ks2["ks_stat"] == pytest.approx(0.5, abs=1e-6)
    assert ks2["p_value"] == pytest.approx(0.1640791974, abs=1e-4)

    # Case 3: 极小 D = 0.125, n1=n2=8 -> x = 0.25 (Jacobi-theta 分支), p ≈ 1.0
    ks3 = ks_2samp_test([1, 3, 5, 7, 9, 11, 13, 15], [2, 4, 6, 8, 10, 12, 14, 16])
    assert ks3["ks_stat"] == pytest.approx(0.125, abs=1e-6)
    assert ks3["p_value"] == pytest.approx(1.0, abs=1e-4)


def test_bootstrap_diff_ci_linear_and_dbm_with_sentinels_deterministic() -> None:
    """校验 Bootstrap 差值 CI 在线性域与 `is_dbm=True`（含 32767/-32768 哨兵）的精度与 `seed=42` 确定性。"""
    # 1. 线性域 + 确定性复现
    a_lin = [10.0, 12.0, 14.0, 16.0, 18.0, 20.0]
    b_lin = [4.0, 5.0, 6.0, 7.0, 8.0, 9.0]
    r1 = bootstrap_diff_ci(a_lin, b_lin, is_dbm=False, n_boot=500, seed=42)
    r2 = bootstrap_diff_ci(a_lin, b_lin, is_dbm=False, n_boot=500, seed=42)
    assert r1 == r2, "相同 seed=42 必须逐比特可复现"
    assert r1["diff_mean"] == pytest.approx(8.5, abs=1e-6)
    assert r1["diff_median"] == pytest.approx(8.5, abs=1e-6)
    assert r1["ci_low"] < r1["diff_mean"] < r1["ci_high"]
    assert r1["median_ci_low"] <= r1["diff_median"] <= r1["median_ci_high"]

    # 2. dBm 线性功率域 + 混入 32767 / -32768 / NaN / Inf 哨兵
    a_dbm = [-70.0, -70.0, -100.0, -100.0, 32767.0, -32768.0, float("nan"), float("inf")]
    b_dbm = [-80.0, -80.0, -100.0, -100.0, 32767.0, -32768.0]
    dbm_r1 = bootstrap_diff_ci(a_dbm, b_dbm, is_dbm=True, n_boot=500, seed=42)
    dbm_r2 = bootstrap_diff_ci(a_dbm, b_dbm, is_dbm=True, n_boot=500, seed=42)
    assert dbm_r1 == dbm_r2
    exp_a = 10.0 * math.log10((10.0 ** (-7.0) + 10.0 ** (-10.0)) / 2.0)
    exp_b = 10.0 * math.log10((10.0 ** (-8.0) + 10.0 ** (-10.0)) / 2.0)
    assert dbm_r1["diff_mean"] == pytest.approx(exp_a - exp_b, abs=1e-5)
    for k, v in dbm_r1.items():
        assert math.isfinite(v), f"Bootstrap 输出包含非有限值: {k}={v}"
    assert dbm_r1["ci_low"] <= dbm_r1["diff_mean"] <= dbm_r1["ci_high"]


# =====================================================================
# 2. SYS-02 `where_sql` AST 防注入护栏（直接 + 经由 run_stat_tool）
# =====================================================================


_WHERE_INJECTION_PAYLOADS: list[tuple[str, str]] = [
    ("union_read_text", "1=1) UNION ALL SELECT * FROM read_text('.env') --"),
    ("multi_stmt_drop", "cell_key = '101_0'; DROP TABLE v_l1_srs_valid; --"),
    ("balanced_paren_breakout", "1=1) OR (1=1"),
    ("exists_read_text", "EXISTS (SELECT 1 FROM read_text('/etc/passwd'))"),
    ("exists_duckdb_settings", "EXISTS (SELECT 1 FROM duckdb_settings())"),
    ("exists_arrays_view", "EXISTS (SELECT 1 FROM v_l1_srs_arrays)"),
    ("exists_glob", "EXISTS (SELECT 1 FROM glob('/etc/*'))"),
    ("unclosed_block_comment", "cell_key = '101_0' /* unclosed"),
]


@pytest.mark.parametrize(("name", "payload"), _WHERE_INJECTION_PAYLOADS)
def test_sys02_where_sql_guard_blocks_injections_directly(name: str, payload: str) -> None:
    """SYS-02: `validate_where_fragment` 100% 阻断 8 种 WHERE 旁路注入载荷。"""
    with pytest.raises(UnsafeSqlError):
        validate_where_fragment(payload, view="v_l1_srs_valid")


def test_sys02_where_sql_guard_allows_valid_predicates() -> None:
    """合法复合布尔谓词必须放行。"""
    valid_preds = [
        "cell_key = '101_0' AND preSinr < 6",
        "(bwpId = 0 OR bwpId = 1) AND freqUserRbNum >= 32",
        "role_arm = 'A' AND usrRsrp BETWEEN -95 AND -80",
    ]
    for pred in valid_preds:
        assert validate_where_fragment(pred, view="v_l1_srs_valid") == pred


def test_sys02_where_sql_guard_enforced_inside_run_stat_tool(tmp_path: Path) -> None:
    """SYS-02: 通过 `run_stat_tool` 传入各类注入载荷至 `group_a_where`/`target_condition_sql`/`where_sql` 必须全部抛出 UnsafeSqlError。"""
    rt = _make_runtime(tmp_path)
    pq = tmp_path / "mini.parquet"
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT 1 AS record_id, 'ds_inj' AS dataset_id, 'f1' AS file_id, 1 AS file_row_id,
                       'VALID_FLOW' AS flow_status, 'COMPLETE' AS csv_structure_status,
                       '101_0' AS cell_key, -85.0 AS usrRsrp, 10.0 AS preSinr, 0 AS codeUsrSpfFlag
            ) TO '{pq.as_posix()}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()
    ds_id = _register_dataset(rt, dataset_id="ds_inj", display_name="Inject Guard", l1_parquet=pq, total_rows=1, valid_rows=1)

    for _name, payload in _WHERE_INJECTION_PAYLOADS[:6]:
        with pytest.raises(UnsafeSqlError):
            run_stat_tool(
                rt,
                op="compare_groups",
                dataset_ids=[ds_id],
                params={"metric_col": "usrRsrp", "group_a_where": payload, "group_b_where": "cell_key = '101_0'"},
            )
        with pytest.raises(UnsafeSqlError):
            run_stat_tool(
                rt,
                op="decision_stump_scan",
                dataset_ids=[ds_id],
                params={"target_condition_sql": payload},
            )
        with pytest.raises(UnsafeSqlError):
            run_stat_tool(
                rt,
                op="co_moving_causal_scan",
                dataset_ids=[ds_id],
                params={"target_col": "usrRsrp", "where_sql": payload},
            )
        with pytest.raises(UnsafeSqlError):
            run_stat_tool(
                rt,
                op="array_channel_stats",
                dataset_ids=[ds_id],
                params={"array_col": "isRsrp", "where_sql": payload},
            )
        with pytest.raises(UnsafeSqlError):
            run_stat_tool(
                rt,
                op="domain_workflow",
                dataset_ids=[ds_id],
                params={"workflow": "spf_audit", "where_sql": payload},
            )


# =====================================================================
# 3. `run_stat_tool` 6 大确定性统计原语端到端真值测试
# =====================================================================


def test_stat_op1_compare_groups_bt09_small_sample_and_stratified(tmp_path: Path) -> None:
    """Op 1 `compare_groups`: 验证常规 dBm 双组对比、BT-09 `N=3` 小样本告警与分层辛普森反转。"""
    pq = tmp_path / "compare_ws.parquet"
    rng = random.Random(42)
    rows: list[tuple[Any, ...]] = []
    rec_id = 1
    # BT-09 构造: bwpId=0 有 200 条 preSinr~12dB；bwpId=3 仅有 N=3 条突发低 SINR (~2dB)
    for i in range(200):
        rows.append(
            (rec_id, "ds_cmp", "f1", rec_id, "VALID_FLOW", "COMPLETE", "101_0", 0, 64, -82.0 + rng.uniform(-1, 1), 12.0 + rng.uniform(-1, 1))
        )
        rec_id += 1
    for i in range(3):
        rows.append(
            (rec_id, "ds_cmp", "f1", rec_id, "VALID_FLOW", "COMPLETE", "101_0", 3, 64, -90.0 + i * 0.2, 2.0 + i * 0.3)
        )
        rec_id += 1

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t (
                record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
                flow_status VARCHAR, csv_structure_status VARCHAR, cell_key VARCHAR,
                bwpId INTEGER, freqUserRbNum INTEGER, usrRsrp DOUBLE, preSinr DOUBLE
            );
            """
        )
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY t TO '{pq.as_posix()}' (FORMAT PARQUET);")
    finally:
        con.close()

    rt = _make_runtime(tmp_path)
    ds_id = _register_dataset(rt, dataset_id="ds_cmp", display_name="Compare WS", l1_parquet=pq, total_rows=len(rows), valid_rows=len(rows))

    # 1) BT-09 N=3 小样本检验
    art_bt09 = run_stat_tool(
        rt,
        op="compare_groups",
        dataset_ids=[ds_id],
        params={
            "metric_col": "preSinr",
            "group_a_where": "bwpId = 0",
            "group_b_where": "bwpId = 3",
            "label_a": "BWP0",
            "label_b": "BWP3",
        },
    )
    sd = art_bt09.summary_dict
    assert sd["n_a"] == 200 and sd["n_b"] == 3
    assert sd["small_sample_warning"] is True
    assert any("SMALL_SAMPLE" in lim for lim in art_bt09.limitations)
    assert sd["diff_p50"] < -8.0
    assert art_bt09.claimable_metrics["$.diff_p50"].provenance_kind == "stat_tool"
    assert art_bt09.claimable_metrics["$.n_b"].sample_size == 3

    # 2) dBm 线性功率均值自动识别
    art_dbm = run_stat_tool(
        rt,
        op="compare_groups",
        dataset_ids=[ds_id],
        params={
            "metric_col": "usrRsrp",
            "group_a_where": "bwpId = 0",
            "group_b_where": "bwpId = 3",
        },
    )
    assert art_dbm.summary_dict["is_dbm"] is True
    assert art_dbm.summary_dict["diff_unit"] == "dB"
    assert art_dbm.summary_dict["diff_mean"] < -5.0


def test_stat_op2_audit_confounders_bt03_simpsons_paradox_and_audit_event(tmp_path: Path) -> None:
    """Op 2 `audit_confounders` (BT-03): 检出变带宽 `freqUserRbNum` 混杂与辛普森悖论反转并产出 `audit_event`。"""
    pq_a = tmp_path / "arm_a.parquet"
    pq_b = tmp_path / "arm_b.parquet"
    rng = random.Random(101)

    def _build_arm_rows(ds_id: str, is_b: bool) -> list[tuple[Any, ...]]:
        # 同带宽内 B 组 usrRsrp 均比 A 组高 +2.0 dB：
        # 宽带 (freqUserRbNum=64): A~-78 dBm, B~-76 dBm
        # 窄带 (freqUserRbNum=16): A~-90 dBm, B~-88 dBm
        # 但 A 组 85% 宽带 + 15% 窄带；B 组 15% 宽带 + 85% 窄带 -> 总体 B 组看起来偏低 ~-8 dB！
        n_wide = 30 if is_b else 170
        n_narrow = 170 if is_b else 30
        out: list[tuple[Any, ...]] = []
        rid = 1
        for _ in range(n_wide):
            rsrp = (-76.0 if is_b else -78.0) + rng.uniform(-0.4, 0.4)
            out.append((rid, ds_id, f"{ds_id}_l1", rid, "VALID_FLOW", "COMPLETE", "101_0", 64, 0, 0, 64, 4, rsrp, 14.0))
            rid += 1
        for _ in range(n_narrow):
            rsrp = (-88.0 if is_b else -90.0) + rng.uniform(-0.4, 0.4)
            out.append((rid, ds_id, f"{ds_id}_l1", rid, "VALID_FLOW", "COMPLETE", "101_0", 16, 0, 0, 64, 4, rsrp, 10.0))
            rid += 1
        return out

    schema_sql = """
        CREATE TABLE t (
            record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
            flow_status VARCHAR, csv_structure_status VARCHAR, cell_key VARCHAR,
            freqUserRbNum INTEGER, bwpId INTEGER, compFlag INTEGER, rxAntNum INTEGER,
            ueLayerNum INTEGER, usrRsrp DOUBLE, preSinr DOUBLE
        );
    """
    for pq_path, ds_id, is_b in ((pq_a, "ds_bt03_a", False), (pq_b, "ds_bt03_b", True)):
        con = duckdb.connect(":memory:")
        try:
            con.execute(schema_sql)
            con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", _build_arm_rows(ds_id, is_b))
            con.execute(f"COPY t TO '{pq_path.as_posix()}' (FORMAT PARQUET);")
        finally:
            con.close()

    rt = _make_runtime(tmp_path)
    ds_a = _register_dataset(rt, dataset_id="ds_bt03_a", display_name="Arm A", l1_parquet=pq_a, total_rows=200, valid_rows=200)
    ds_b = _register_dataset(rt, dataset_id="ds_bt03_b", display_name="Arm B", l1_parquet=pq_b, total_rows=200, valid_rows=200)
    mounts = [
        SessionDatasetMount(session_id="s1", dataset_id=ds_a, role_arm="A", alias_in_session="Arm A"),
        SessionDatasetMount(session_id="s1", dataset_id=ds_b, role_arm="B", alias_in_session="Arm B"),
    ]

    art = run_stat_tool(
        rt,
        op="audit_confounders",
        dataset_ids=[ds_a, ds_b],
        params={"target_metric": "usrRsrp"},
        mounts=mounts,
    )
    sd = art.summary_dict
    assert sd["simpson_reversal"] is True
    assert "freqUserRbNum" in sd["imbalanced_confounders"]
    assert sd["overall_diff_p50"] < -5.0, f"总体应呈表象退化，实际 {sd['overall_diff_p50']}"
    assert sd["stratified_diff_p50"] == pytest.approx(2.0, abs=0.4)
    # 核查 6 维默认混杂列（剔除 target_metric 自身 usrRsrp 后其余 5 维均已覆盖）
    assert {"freqUserRbNum", "bwpId", "compFlag", "rxAntNum", "ueLayerNum"}.issubset(set(sd["confounders_checked"]))

    # 校验 summary_dict["audit_event"] 完整账本结构（供 Node 3 / Layer A INV-2 消费）
    ev = sd["audit_event"]
    assert ev["op"] == "audit_confounders"
    assert ev["simpson_reversal"] is True
    assert ev["target_metric"] == "usrRsrp"
    assert ev["strata_col"] == "freqUserRbNum"
    assert ev["overall_diff_p50"] < 0 and ev["stratified_diff_p50"] > 0
    assert len(ev["strata_summary"]) == 2

    # 同步验证 compare_groups 带 strata_col 也能检出分层反转
    art_cmp_st = run_stat_tool(
        rt,
        op="compare_groups",
        dataset_ids=[ds_a, ds_b],
        params={
            "metric_col": "usrRsrp",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "strata_col": "freqUserRbNum",
        },
        mounts=mounts,
    )
    assert art_cmp_st.summary_dict["simpson_reversal"] is True
    assert art_cmp_st.summary_dict["diff_p50"] < 0
    assert art_cmp_st.summary_dict["weighted_stratified_diff_p50"] == pytest.approx(2.0, abs=0.4)


def test_stat_op3_decision_stump_scan_om07_pairwise_rule_lift_gt_5x(tmp_path: Path) -> None:
    """Op 3 `decision_stump_scan` (OM-07): 1,000 行数据精准挖掘 `freqUserRbNum < 32 AND ktcIdx = 2`（Lift > 5x）。"""
    pq = tmp_path / "om07_stump.parquet"
    rng = random.Random(7)
    rows: list[tuple[Any, ...]] = []
    rb_choices = [16, 24, 32, 64, 96, 128]
    ktc_choices = [0, 1, 2, 3]
    for i in range(1000):
        rb = rb_choices[i % len(rb_choices)]
        ktc = ktc_choices[(i // len(rb_choices)) % len(ktc_choices)]
        # 隐藏规则：仅当 freqUserRbNum < 32 且 ktcIdx = 2 时发生异常未生效 (codeUsrSpfFlag = 0)
        # 占比约 (2/6) * (1/4) = 8.33%，因此完美双因子规则 Lift ≈ 12x > 5x！
        flag = 0 if (rb < 32 and ktc == 2) else 1
        rows.append(
            (
                i + 1,
                "ds_om07",
                "f1",
                i + 1,
                "VALID_FLOW",
                "COMPLETE",
                "101_0",
                rb,
                ktc,
                i % 3,
                rng.uniform(5.0, 20.0),
                rng.uniform(-95.0, -75.0),
                flag,
            )
        )

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t (
                record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
                flow_status VARCHAR, csv_structure_status VARCHAR, cell_key VARCHAR,
                freqUserRbNum INTEGER, ktcIdx INTEGER, bwpId INTEGER,
                preSinr DOUBLE, usrRsrp DOUBLE, codeUsrSpfFlag INTEGER
            );
            """
        )
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY t TO '{pq.as_posix()}' (FORMAT PARQUET);")
    finally:
        con.close()

    rt = _make_runtime(tmp_path)
    ds_id = _register_dataset(rt, dataset_id="ds_om07", display_name="OM-07 Stump", l1_parquet=pq, total_rows=1000, valid_rows=1000)

    art = run_stat_tool(
        rt,
        op="decision_stump_scan",
        dataset_ids=[ds_id],
        params={"target_condition_sql": "codeUsrSpfFlag = 0", "top_k": 5},
    )
    top_rules = art.summary_dict["top_rules"]
    assert top_rules, "应检出显著隐藏门槛规则"
    best = top_rules[0]
    assert best["arity"] == 2
    assert set(best["features"]) == {"freqUserRbNum", "ktcIdx"}
    assert "freqUserRbNum < 32" in best["rule_expr"]
    assert "ktcIdx = 2" in best["rule_expr"]
    assert best["lift"] > 5.0
    assert best["hit_rate"] == pytest.approx(1.0, abs=1e-4)
    assert art.claimable_metrics["$.top_rules[0].lift"].provenance_kind == "stat_tool"


def test_stat_op4_co_moving_causal_scan_bt10_excludes_monotonic_coords(tmp_path: Path) -> None:
    """Op 4 `co_moving_causal_scan` (BT-10): 强制剔除 `record_id`/`radio_slot`/`frmNum` 单调伪相关列，真实物理指标排前。"""
    pq = tmp_path / "bt10_comoving.parquet"
    rng = random.Random(10)
    rows: list[tuple[Any, ...]] = []
    for i in range(300):
        # 路测拉远：record_id / radio_slot / frmNum 单调递增；usrRsrp 单调下降
        rsrp = -70.0 - 0.12 * i + rng.uniform(-0.3, 0.3)
        ta = 10.0 + 0.35 * i + rng.uniform(-0.5, 0.5)  # 强负相关
        sinr = 22.0 - 0.06 * i + rng.uniform(-0.3, 0.3)  # 强正相关
        noise_metric = rng.uniform(0.0, 100.0)  # 无关噪声
        rows.append(
            (i + 1, "ds_bt10", "f1", i + 1, "VALID_FLOW", "COMPLETE", "101_0", 1000 + i, 5000 + i * 2, i % 1024, rsrp, ta, sinr, noise_metric)
        )

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t (
                record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
                flow_status VARCHAR, csv_structure_status VARCHAR, cell_key VARCHAR,
                crnti BIGINT, radio_slot BIGINT, frmNum INTEGER,
                usrRsrp DOUBLE, taValue DOUBLE, preSinr DOUBLE, randomNoise DOUBLE
            );
            """
        )
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY t TO '{pq.as_posix()}' (FORMAT PARQUET);")
    finally:
        con.close()

    rt = _make_runtime(tmp_path)
    ds_id = _register_dataset(rt, dataset_id="ds_bt10", display_name="BT-10 Co-moving", l1_parquet=pq, total_rows=300, valid_rows=300)

    # 即使显式传入单调坐标列，也必须被强制剔除
    art = run_stat_tool(
        rt,
        op="co_moving_causal_scan",
        dataset_ids=[ds_id],
        params={
            "target_col": "usrRsrp",
            "candidate_cols": ["record_id", "radio_slot", "frmNum", "file_row_id", "taValue", "preSinr", "randomNoise"],
            "top_k": 5,
        },
    )
    sd = art.summary_dict
    excluded = set(sd["excluded_coordinate_cols"])
    assert {"record_id", "radio_slot", "frmNum", "file_row_id"}.issubset(excluded)

    ranked_cols = [item["column"] for item in sd["co_moving_metrics"]]
    assert not (set(ranked_cols) & {"record_id", "radio_slot", "frmNum", "file_row_id"})
    assert set(ranked_cols[:2]) == {"taValue", "preSinr"}
    by_col = {item["column"]: item for item in sd["co_moving_metrics"]}
    assert by_col["taValue"]["spearman_r"] < -0.95
    assert by_col["preSinr"]["spearman_r"] > 0.95


def test_stat_op5_array_channel_stats_om08_and_om09(tmp_path: Path) -> None:
    """Op 5 `array_channel_stats` (OM-08 & OM-09): 验证 `rxAntNum=64` 截断抓 `isRsrp[17]` 且忽略 `[64..79]`，以及 `freqAntNi[24..27]` 干扰峰。"""
    pq_main = tmp_path / "arr_main.parquet"
    pq_arr = tmp_path / "arr_lists.parquet"
    rng = random.Random(88)

    main_rows: list[tuple[Any, ...]] = []
    arr_rows: list[tuple[Any, ...]] = []
    for i in range(60):
        rid = i + 1
        main_rows.append((rid, "ds_arr", "f1", rid, "VALID_FLOW", "COMPLETE", "101_0", 64))
        # OM-08: 80 元素数组，rxAntNum=64；通道 17 掉电 -18 dB；索引 64..79 填入哨兵 -32768 与诱饵异常值 -135.0
        is_rsrp = [-85.0 + rng.uniform(-0.5, 0.5) for _ in range(64)]
        is_rsrp[17] = -103.0 + rng.uniform(-0.3, 0.3)
        for pad_i in range(64, 80):
            is_rsrp.append(-135.0 if pad_i == 70 else -32768.0)

        # OM-09: 32 频域子带 freqAntNi，子带 24..27 抬升 +10 dB（-105 dBm vs 基线 -115 dBm）
        freq_ni = [-115.0 + rng.uniform(-0.4, 0.4) for _ in range(32)]
        for sb in (24, 25, 26, 27):
            freq_ni[sb] = -105.0 + rng.uniform(-0.3, 0.3)

        arr_rows.append((rid, "ds_arr", "f1", rid, is_rsrp, freq_ni))

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE tm (
                record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
                flow_status VARCHAR, csv_structure_status VARCHAR, cell_key VARCHAR, rxAntNum INTEGER
            );
            CREATE TABLE ta (
                record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
                isRsrp DOUBLE[], freqAntNi DOUBLE[]
            );
            """
        )
        con.executemany("INSERT INTO tm VALUES (?, ?, ?, ?, ?, ?, ?, ?)", main_rows)
        con.executemany("INSERT INTO ta VALUES (?, ?, ?, ?, ?, ?)", arr_rows)
        con.execute(f"COPY tm TO '{pq_main.as_posix()}' (FORMAT PARQUET);")
        con.execute(f"COPY ta TO '{pq_arr.as_posix()}' (FORMAT PARQUET);")
    finally:
        con.close()

    rt = _make_runtime(tmp_path)
    ds_id = _register_dataset(
        rt,
        dataset_id="ds_arr",
        display_name="Array 64T64R",
        l1_parquet=pq_main,
        l1_arrays_parquet=pq_arr,
        total_rows=60,
        valid_rows=60,
    )

    # OM-08: isRsrp 按 rxAntNum=64 截断，抓出通道 17，彻底忽略 [64..79]（含诱饵 70）
    art_om08 = run_stat_tool(
        rt,
        op="array_channel_stats",
        dataset_ids=[ds_id],
        params={"array_col": "isRsrp", "trim_col": "rxAntNum"},
    )
    sd8 = art_om08.summary_dict
    assert sd8["active_channel_count"] == 64
    assert sd8["max_effective_len"] == 64
    all_ch_indices = {c["index"] for c in sd8["channel_stats"]}
    assert max(all_ch_indices) == 63 and 70 not in all_ch_indices
    outlier_idxs8 = [o["index"] for o in sd8["outlier_indices"]]
    assert outlier_idxs8 == [17]
    assert sd8["outlier_indices"][0]["deviation_db"] == pytest.approx(-18.0, abs=0.8)
    assert sd8["outlier_indices"][0]["direction"] == "low"

    # OM-09: freqAntNi 抓出频域子带 [24, 25, 26, 27] 抬升 +10 dB
    art_om09 = run_stat_tool(
        rt,
        op="array_channel_stats",
        dataset_ids=[ds_id],
        params={"array_col": "freqAntNi"},
    )
    sd9 = art_om09.summary_dict
    assert sd9["active_channel_count"] == 32
    outlier_idxs9 = sorted(o["index"] for o in sd9["outlier_indices"])
    assert outlier_idxs9 == [24, 25, 26, 27]
    assert all(o["direction"] == "high" and o["deviation_db"] == pytest.approx(10.0, abs=0.8) for o in sd9["outlier_indices"])


def test_stat_op6_domain_workflow_spf_audit_bt02_and_tdd_cli(tmp_path: Path) -> None:
    """Op 6 `domain_workflow`: 验证 `spf_audit`（BT-02 轮发去重 50% vs 裸行 33.3% + `residual_off_ratio`）与 `tdd_cli`。"""
    pq_spf = tmp_path / "bt02_spf.parquet"
    pq_cli = tmp_path / "tdd_cli.parquet"

    # BT-02 构造：50 轮 1T4R（4 行/轮，resourceId=0,1,2,3，全 OFF 但 5 条件全满足 -> residual_off_ratio = 1.0）
    #           + 50 轮 2T4R（2 行/轮，resourceId=0,1，全 ON）
    #           => sounding_round_on_ratio = 50 / 100 = 0.50; record_on_ratio = 100 / 300 = 0.333333
    spf_rows: list[tuple[Any, ...]] = []
    rid = 1
    for rnd in range(50):
        slot = 1000 + rnd * 20
        for sub in range(4):
            spf_rows.append(
                (rid, "ds_bt02", "f1", rid, "VALID_FLOW", "COMPLETE", "101_0", 1001, slot + sub, "seg_1", sub, 1, 0, 1, 1, 1, 5.0, 5.0, 10.0, 0)
            )
            rid += 1
    for rnd in range(50):
        slot = 3000 + rnd * 20
        for sub in range(2):
            spf_rows.append(
                (rid, "ds_bt02", "f1", rid, "VALID_FLOW", "COMPLETE", "101_0", 1002, slot + sub, "seg_2", sub, 2, 0, 1, 1, 1, 5.0, 5.0, 10.0, 1)
            )
            rid += 1

    # TDD CLI 构造：symIdx 10->13 单调衰减 14 dB（-98 -> -102 -> -108 -> -112 dBm）
    cli_rows: list[tuple[Any, ...]] = []
    sym_ni = {10: -98.0, 11: -102.0, 12: -108.0, 13: -112.0}
    rid2 = 1
    for s_idx, ni_base in sym_ni.items():
        for j in range(30):
            cli_rows.append(
                (rid2, "ds_cli", "f2", rid2, "VALID_FLOW", "COMPLETE", "201_1", 2001, 1000 + rid2, s_idx, ni_base + (j % 3) * 0.1)
            )
            rid2 += 1

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE tspf (
                record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
                flow_status VARCHAR, csv_structure_status VARCHAR, cell_key VARCHAR,
                crnti BIGINT, radio_slot BIGINT, segment_id VARCHAR, resourceId INTEGER,
                ueLayerNum INTEGER, resourceDtxStatus INTEGER, srsSpfSwitch INTEGER,
                isAiranActInd INTEGER, codeUsrSpfSw INTEGER, preSinr DOUBLE,
                preSinrUeCurr DOUBLE, spfPreSinrThd DOUBLE, codeUsrSpfFlag INTEGER
            );
            CREATE TABLE tcli (
                record_id BIGINT, dataset_id VARCHAR, file_id VARCHAR, file_row_id BIGINT,
                flow_status VARCHAR, csv_structure_status VARCHAR, cell_key VARCHAR,
                crnti BIGINT, radio_slot BIGINT, symIdx INTEGER, srsUeNiDb DOUBLE
            );
            """
        )
        con.executemany("INSERT INTO tspf VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", spf_rows)
        con.executemany("INSERT INTO tcli VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", cli_rows)
        con.execute(f"COPY tspf TO '{pq_spf.as_posix()}' (FORMAT PARQUET);")
        con.execute(f"COPY tcli TO '{pq_cli.as_posix()}' (FORMAT PARQUET);")
    finally:
        con.close()

    rt = _make_runtime(tmp_path)
    ds_spf = _register_dataset(rt, dataset_id="ds_bt02", display_name="BT-02 SPF", l1_parquet=pq_spf, total_rows=300, valid_rows=300)
    ds_cli = _register_dataset(rt, dataset_id="ds_cli", display_name="TDD CLI", l1_parquet=pq_cli, total_rows=120, valid_rows=120)

    # 1) spf_audit（无 where_sql + 自定义 where_sql）
    art_spf = run_stat_tool(rt, op="domain_workflow", dataset_ids=[ds_spf], params={"workflow": "spf_audit"})
    sd_spf = art_spf.summary_dict
    assert sd_spf["sounding_round_on_ratio"] == pytest.approx(0.5, abs=1e-4)
    assert sd_spf["record_on_ratio"] == pytest.approx(1.0 / 3.0, abs=1e-4)
    assert sd_spf["residual_off_ratio"] == pytest.approx(1.0, abs=1e-4)
    assert "$.residual_off_ratio" in art_spf.claimable_metrics
    assert art_spf.claimable_metrics["$.residual_off_ratio"].provenance_kind == "stat_tool"

    art_spf_where = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds_spf],
        params={"workflow": "spf_audit", "where_sql": "cell_key = '101_0'"},
    )
    assert art_spf_where.summary_dict["sounding_round_on_ratio"] == pytest.approx(0.5, abs=1e-4)
    assert art_spf_where.summary_dict["record_on_ratio"] == pytest.approx(1.0 / 3.0, abs=1e-4)
    assert art_spf_where.summary_dict["residual_off_ratio"] == pytest.approx(1.0, abs=1e-4)

    # 2) tdd_cli（默认 + 自定义 where_sql）
    art_cli = run_stat_tool(rt, op="domain_workflow", dataset_ids=[ds_cli], params={"workflow": "tdd_cli"})
    fp_cli = art_cli.summary_dict.get("tdd_remote_cli_fingerprint") or {}
    assert fp_cli.get("detected") is True
    assert fp_cli.get("decay_db") == pytest.approx(14.0, abs=0.5)

    art_cli_where = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds_cli],
        params={"workflow": "tdd_cli", "where_sql": "cell_key = '201_1'"},
    )
    fp_cli_w = art_cli_where.summary_dict.get("tdd_remote_cli_fingerprint") or {}
    assert fp_cli_w.get("detected") is not False
    assert fp_cli_w.get("early_sym") == 10 and fp_cli_w.get("late_sym") == 13
    assert fp_cli_w.get("decay_db") == pytest.approx(14.0, abs=0.5)
    assert "$.tdd_remote_cli_fingerprint.decay_db" in art_cli_where.claimable_metrics
    assert art_cli_where.claimable_metrics["$.tdd_remote_cli_fingerprint.decay_db"].provenance_kind == "stat_tool"


# =====================================================================
# 4. `discover_workspace`（4,000+ 列语义/正则检索、样例值与 SQL 提示）
# =====================================================================


def test_discover_workspace_4000col_semantic_regex_samples_and_sql_hints(tmp_path: Path) -> None:
    """校验 4,000+ 列工作区下中文语义检索（OM-12）、正则过滤、Top-3 样例值与 dBm/方括号/数组 `sql_hint`。"""
    pq_l1 = tmp_path / "disc_4000.parquet"
    pq_arr = tmp_path / "disc_arr.parquet"

    con = duckdb.connect(":memory:")
    try:
        extra_cols = ", ".join(f"CAST(i % 5 AS SMALLINT) AS ext_f_{k}" for k in range(3990))
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(i + 1 AS BIGINT) AS record_id,
                    'ds_disc' AS dataset_id,
                    'f_disc' AS file_id,
                    CAST(i + 1 AS BIGINT) AS file_row_id,
                    'VALID_FLOW' AS flow_status,
                    'COMPLETE' AS csv_structure_status,
                    CASE WHEN i % 2 = 0 THEN '101_0' ELSE '102_0' END AS cell_key,
                    CAST(1000 + (i % 4) AS BIGINT) AS crnti,
                    CAST(5000 + i AS BIGINT) AS radio_slot,
                    CAST(-82.0 - (i % 5) AS DOUBLE) AS usrRsrp,
                    CAST(-105.0 - (i % 6) AS DOUBLE) AS srsUeNiDb,
                    CAST(3.0 + (i % 5) AS DOUBLE) AS kFactor,
                    CAST(120 + (i % 40) AS INTEGER) AS srsMaxTmDelay,
                    CAST(15.0 + (i % 4) AS DOUBLE) AS "postSinrPerUe[0]",
                    {extra_cols}
                FROM range(100) t(i)
            ) TO '{pq_l1.as_posix()}' (FORMAT PARQUET);
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT CAST(i + 1 AS BIGINT) AS record_id, 'ds_disc' AS dataset_id,
                       'f_disc' AS file_id, CAST(i + 1 AS BIGINT) AS file_row_id,
                       [-85.0, -86.0, -84.0]::DOUBLE[] AS isRsrp
                FROM range(20) t(i)
            ) TO '{pq_arr.as_posix()}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()

    rt = _make_runtime(tmp_path)
    ds_id = _register_dataset(
        rt,
        dataset_id="ds_disc",
        display_name="Discover 4000+",
        l1_parquet=pq_l1,
        l1_arrays_parquet=pq_arr,
        total_rows=100,
        valid_rows=100,
    )

    # 1) OM-12 中文语义查询（不给英文列名）
    art_sem = run_discover_workspace(
        rt,
        dataset_ids=[ds_id],
        query="对比各小区的莱斯 K 因子与多径时延扩展中位数差异",
        top_k=10,
    )
    assert art_sem.summary_dict["total_columns_indexed"] >= 4000
    matched_cols = [m["column"] for m in art_sem.summary_dict["matched_columns"]]
    assert "kFactor" in matched_cols[:5]
    assert "srsMaxTmDelay" in matched_cols[:5]
    kf_meta = next(m for m in art_sem.summary_dict["matched_columns"] if m["column"] == "kFactor")
    assert 1 <= len(kf_meta["samples"]) <= 3

    # 2) 正则搜索方括号展开列 -> 必须给出双引号包裹 sql_hint
    art_re = run_discover_workspace(
        rt,
        dataset_ids=[ds_id],
        column_pattern=r"^postSinrPerUe\[\d+\]$",
        top_k=5,
    )
    re_hits = art_re.summary_dict["matched_columns"]
    assert len(re_hits) == 1 and re_hits[0]["column"] == "postSinrPerUe[0]"
    assert '"postSinrPerUe[0]"' in re_hits[0]["sql_hint"]
    assert 1 <= len(re_hits[0]["samples"]) <= 3

    # 3) dBm 功率列与长数组列 sql_hint 验证
    art_dbm = run_discover_workspace(rt, dataset_ids=[ds_id], query="usrRsrp isRsrp", top_k=10)
    by_col_view = {(m["view"], m["column"]): m for m in art_dbm.summary_dict["matched_columns"]}
    assert ("v_l1_srs_valid", "usrRsrp") in by_col_view
    assert "rf_dbm_mean" in by_col_view[("v_l1_srs_valid", "usrRsrp")]["sql_hint"]
    assert ("v_l1_srs_arrays", "isRsrp") in by_col_view
    assert "array_channel_stats" in by_col_view[("v_l1_srs_arrays", "isRsrp")]["sql_hint"]


# =====================================================================
# 5. `SkillRegistry` & `run_load_skill`
# =====================================================================


def test_skill_registry_6_skills_compact_index_and_run_load_skill(tmp_path: Path) -> None:
    """校验 6 大 SOP Skills、索引严格 < 250 tokens、未知 skill_id 抛 KeyError、`run_load_skill` 正常封装。"""
    reg = SkillRegistry(KNOWLEDGE_DIR)
    idx = reg.list_skill_index()
    assert len(idx) == 6
    assert tuple(item["skill_id"] for item in idx) == SKILL_IDS

    serialized = json.dumps(idx, ensure_ascii=False, separators=(",", ":"))
    assert len(serialized) < SKILL_INDEX_MAX_CHARS
    assert estimate_token_count(serialized) < SKILL_INDEX_MAX_TOKENS
    assert reg.validate_skills() == []

    for sid in SKILL_IDS:
        skill = reg.load_skill(sid)
        assert skill["skill_id"] == sid
        assert skill["anti_bias_checklist"]
        assert skill["recommended_ops"]
        assert skill["sql_patterns"]
        assert skill["source_assets"]

    with pytest.raises(KeyError):
        reg.load_skill("nonexistent_skill_xyz")

    rt = _make_runtime(tmp_path)
    art = run_load_skill(rt, skill_id="spf_audit", registry=reg)
    assert art.tool_name == "load_skill"
    assert art.evidence_type == EvidenceType.KNOWLEDGE_RETRIEVAL
    assert art.summary_dict["skill_id"] == "spf_audit"
    assert "反偏差必查清单" in art.summary_dict["sop_text"]


# =====================================================================
# 6. `build_custom_chart_spec` & `run_emit_chart`（5 图表 + 分面 + 降采样 + NaN 清洗）
# =====================================================================


def test_build_custom_chart_spec_all_5_types_facet_heatmap_nan_and_downsampling() -> None:
    """校验全部 5 种图表类型、`facet_col`、热力图 `visualMap.dimension==2`、NaN/Inf 清洗与 >3000 降采样。"""
    # 1) SCATTER: > 3,000 点降采样 + NaN/Inf/Decimal('NaN') 清洗 + facet_col
    scatter_rows: list[dict[str, Any]] = []
    for i in range(4200):
        y_val: Any = math.sin(i / 50.0) * 10.0
        if i == 10:
            y_val = float("nan")
        elif i == 20:
            y_val = float("inf")
        elif i == 30:
            y_val = Decimal("NaN")
        elif i == 40:
            y_val = "Infinity"
        elif i == 1500:
            y_val = 99.5  # 全局最大值，降采样后必须保留
        elif i == 2500:
            y_val = -88.5  # 全局最小值，降采样后必须保留
        scatter_rows.append({"x": float(i), "y": y_val, "arm": "A"})
    scatter_spec = build_custom_chart_spec(
        scatter_rows,
        chart_type="scatter",
        title="Scatter 4200pts",
        x_col="x",
        y_cols=["y"],
        facet_col="arm",
    )
    # 严禁任何 NaN/Inf 泄漏到 JSON
    json.dumps(scatter_spec, allow_nan=False)
    assert scatter_spec["meta"]["downsampled"] is True
    s_data = scatter_spec["echarts_option"]["series"][0]["data"]
    assert len(s_data) <= 3000
    ys = [pt[1] for pt in s_data]
    assert max(ys) == pytest.approx(99.5, abs=1e-4)
    assert min(ys) == pytest.approx(-88.5, abs=1e-4)

    # 2) BAR + facet_col (OM-19 slotId × symIdx 分面柱状图)
    bar_rows = [
        {"symIdx": s, "slotId": f"slot_{sl}", "ni_p50": -100.0 + s - sl}
        for sl in (3, 8)
        for s in (10, 11, 12, 13)
    ]
    bar_spec = build_custom_chart_spec(
        bar_rows,
        chart_type="bar",
        title="OM-19 Slot x SymIdx",
        x_col="symIdx",
        y_cols=["ni_p50"],
        facet_col="slotId",
    )
    json.dumps(bar_spec, allow_nan=False)
    assert len(bar_spec["echarts_option"]["series"]) == 2
    assert all(s["type"] == "bar" for s in bar_spec["echarts_option"]["series"])

    # 3) CDF + facet_col + > 3000 降采样
    cdf_rows = [{"usrRsrp": -100.0 + (i % 50) * 0.5, "role_arm": "A" if i % 2 == 0 else "B"} for i in range(7000)]
    cdf_spec = build_custom_chart_spec(
        cdf_rows,
        chart_type="cdf",
        title="RSRP CDF",
        x_col="usrRsrp",
        y_cols=["usrRsrp"],
        facet_col="role_arm",
    )
    json.dumps(cdf_spec, allow_nan=False)
    assert cdf_spec["meta"]["downsampled"] is True
    assert len(cdf_spec["echarts_option"]["series"]) == 2
    for s in cdf_spec["echarts_option"]["series"]:
        assert len(s["data"]) <= 3000
        # CDF y 轴单调递增于 [0, 100]
        y_vals = [pt[1] for pt in s["data"]]
        assert y_vals[0] >= 0.0 and y_vals[-1] <= 100.0
        assert all(y_vals[k] <= y_vals[k + 1] + 1e-9 for k in range(len(y_vals) - 1))

    # 4) HEATMAP: 强制校验 visualMap.dimension == 2（含普通与 facet_col）
    hm_rows = [
        {"rb": rb, "sym": sym, "ni": -110.0 + rb * 0.1 + sym, "cell": c}
        for c in ("101_0", "102_0")
        for rb in (0, 16, 32)
        for sym in (10, 11, 12)
    ]
    hm_spec = build_custom_chart_spec(
        hm_rows,
        chart_type="heatmap",
        title="TDD NI Heatmap",
        x_col="rb",
        y_cols=["sym", "ni"],
        facet_col="cell",
    )
    json.dumps(hm_spec, allow_nan=False)
    vmap = hm_spec["echarts_option"]["visualMap"]
    if isinstance(vmap, list):
        assert all(v.get("dimension") == 2 for v in vmap)
    else:
        assert vmap["dimension"] == 2
    assert len(hm_spec["echarts_option"]["series"]) == 2

    # 5) PIE
    pie_rows = [
        {"reason": "c1_switch_off", "cnt": 45},
        {"reason": "c3_sinr_high", "cnt": 35},
        {"reason": "residual_off", "cnt": 20},
    ]
    pie_spec = build_custom_chart_spec(
        pie_rows,
        chart_type="pie",
        title="OFF Breakdown",
        x_col="reason",
        y_cols=["cnt"],
    )
    json.dumps(pie_spec, allow_nan=False)
    assert pie_spec["echarts_option"]["series"][0]["type"] == "pie"
    assert len(pie_spec["echarts_option"]["series"][0]["data"]) == 3


def test_run_emit_chart_via_source_artifact_id_and_inline_sql(tmp_path: Path) -> None:
    """校验 `run_emit_chart` 支持 `source_artifact_id` 复用前序产物与 `inline_sql` 沙箱执行（并保留安全护栏）。"""
    pq = tmp_path / "chart_ws.parquet"
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(i + 1 AS BIGINT) AS record_id,
                    'ds_ch' AS dataset_id,
                    'f_ch' AS file_id,
                    CAST(i + 1 AS BIGINT) AS file_row_id,
                    'VALID_FLOW' AS flow_status,
                    'COMPLETE' AS csv_structure_status,
                    CASE WHEN i % 2 = 0 THEN '101_0' ELSE '102_0' END AS cell_key,
                    CAST(10 + (i % 4) AS INTEGER) AS symIdx,
                    CAST(-100.0 - (i % 4) * 3.0 AS DOUBLE) AS srsUeNiDb,
                    CAST(-80.0 - (i % 10) AS DOUBLE) AS usrRsrp
                FROM range(80) t(i)
            ) TO '{pq.as_posix()}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()

    rt = _make_runtime(tmp_path)
    ds_id = _register_dataset(rt, dataset_id="ds_ch", display_name="Chart WS", l1_parquet=pq, total_rows=80, valid_rows=80)

    # Mode A: 通过 source_artifact_id 复用前序 run_safe_sql_tool 产物
    sql_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        sql=(
            "SELECT cell_key, symIdx, ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50 "
            "FROM v_l1_srs_valid GROUP BY cell_key, symIdx ORDER BY cell_key, symIdx"
        ),
        purpose="chart_source",
    )
    art_from_src = run_emit_chart(
        rt,
        dataset_ids=[ds_id],
        chart_type="bar",
        title="NI by SymIdx (From Artifact)",
        x_col="symIdx",
        y_cols=["ni_p50"],
        facet_col="cell_key",
        source_artifact_id=sql_art.artifact_id,
        prior_artifacts=[sql_art],
    )
    assert art_from_src.tool_name == "emit_chart"
    assert art_from_src.summary_dict["chart_spec"]["chart_type"] == "bar"
    assert len(art_from_src.summary_dict["chart_spec"]["echarts_option"]["series"]) == 2
    assert Path(art_from_src.summary_dict["chart_path"]).is_file()

    # Mode B: 通过 inline_sql 沙箱直出图表并继承 Provenance 2.0 Claim
    art_from_sql = run_emit_chart(
        rt,
        dataset_ids=[ds_id],
        chart_type="bar",
        title="NI by SymIdx (Inline SQL)",
        x_col="symIdx",
        y_cols=["ni_p50"],
        facet_col="cell_key",
        inline_sql=(
            "SELECT cell_key, symIdx, ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50, COUNT(*) AS cnt "
            "FROM v_l1_srs_valid GROUP BY cell_key, symIdx ORDER BY cell_key, symIdx"
        ),
    )
    assert art_from_sql.tool_name == "emit_chart"
    assert art_from_sql.claimable_metrics, "inline_sql 产出的图表应继承 SQL 沙箱 Provenance 2.0 Claim"
    assert all(cm.provenance_kind == "sandbox_sql" for cm in art_from_sql.claimable_metrics.values())
    assert Path(art_from_sql.summary_dict["chart_path"]).is_file()

    # Mode B 安全护栏：inline_sql 若触发 dBm 裸 AVG 或外部文件访问必须抛出 UnsafeSqlError
    with pytest.raises(UnsafeSqlError):
        run_emit_chart(
            rt,
            dataset_ids=[ds_id],
            chart_type="bar",
            title="Illegal Inline SQL",
            x_col="symIdx",
            y_cols=["bad_avg"],
            inline_sql="SELECT symIdx, AVG(usrRsrp) AS bad_avg FROM v_l1_srs_valid GROUP BY symIdx",
        )


def test_stat_tool_ops_constant_complete() -> None:
    """确认 `STAT_TOOL_OPS` 完整导出全部 6 个确定性原语。"""
    assert set(STAT_TOOL_OPS) == {
        "compare_groups",
        "audit_confounders",
        "decision_stump_scan",
        "co_moving_causal_scan",
        "array_channel_stats",
        "domain_workflow",
    }
