"""BesaMaster v6.2 V-47 红队审计附加边界与性能回归测试套件。

覆盖审计过程中发现的扩展边界场景：
1. SafeSQL 补充攻击向量（dollar-quoted 注释走私、`main.getenv()`、`FROM '/etc/passwd'`、`SHOW TABLES`）与合法 CTE + GROUP BY 放行；
2. BUG-05 关联溢出点：`chart_spec.py::build_heatmap_chart_spec(agg_func="linear_mean")` 与 `joint_l1_l2.py::_lin_mean_db` 遇到硬件哨兵 `32767.0` 不溢出；
3. BUG-14 双向边界：含裸小区号的纯域外告警仍触发 `hit_rl3_oos=True`，L1+RRC 混合诊断放行且产出非空 `oos_boundary_note`；
4. RISK-16：`LANGGRAPH_STRICT_MSGPACK=true` 下 `SRSOrchestrator` + `SqliteSaver` 多轮执行与状态反序列化零 `msgpack`/`unregistered type`/`Blocked deserialization` 告警；
5. PERF-17：4,000 列 × 500 行超宽稀疏 CSV（120 活跃列 + 3,880 空列）在 `< 2.5s` 内无损入库且精确保留行数与活跃列；
6. BUG-15：SSE 环形缓冲溢出 `resync_required` 载荷契约、防重连死循环及工作台 `index.html` 监听器校验。
"""

from __future__ import annotations

import logging
import math
from pathlib import Path
import time
import warnings

import duckdb
import pytest

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.redlines import preparse_pre_llm_redlines
from srs_agent.app.turn_runner import TurnStreamBuffer
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset, ingest_single_srs_file
from srs_agent.data.joint_l1_l2 import (
    compute_l1_srs_user_summary_and_series,
    extract_ambr_crnti_mapping,
)
from srs_agent.reporting.chart_spec import build_heatmap_chart_spec
from srs_agent.safe_sql import UnsafeSqlError, validate_readonly_sql
from srs_agent.schemas import DrillLevel, SessionDatasetMount
from srs_agent.tools.registry import ToolRuntime

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures"
CSV_STD = FIXTURES_DIR / "NR_SRS_05-26_17-22-05.csv"


# =====================================================================
# 1. SafeSQL 扩展红队向量与合法 CTE 放行
# =====================================================================


@pytest.mark.parametrize(
    "attack_sql",
    [
        "SELECT * FROM v_l1_srs_valid WHERE cell_key = $$/*$$; DROP TABLE secret; -- $$*/$$",
        "SELECT main.getenv('PATH') FROM v_l1_srs_valid",
        "SELECT * FROM '/etc/passwd'",
        "SHOW TABLES",
    ],
)
def test_safe_sql_extra_redteam_vectors_blocked(attack_sql: str) -> None:
    """Dollar-quoted 注释走私、schema 限定危险函数、文件路径替换扫描与 SHOW TABLES 必须全部被拦截。"""
    with pytest.raises(UnsafeSqlError):
        validate_readonly_sql(attack_sql)


def test_safe_sql_allows_legitimate_cte_and_group_by() -> None:
    """合法 CTE + GROUP BY 聚合查询 `v_l1_srs_valid` 必须正常通过静态与 AST 校验。"""
    good_sql = """
    WITH cell_stats AS (
        SELECT cell_key, COUNT(*) AS sample_cnt, AVG(usrRsrp) AS avg_rsrp
        FROM v_l1_srs_valid
        WHERE usrRsrp IS NOT NULL
        GROUP BY cell_key
    )
    SELECT cell_key, sample_cnt, avg_rsrp
    FROM cell_stats
    ORDER BY avg_rsrp DESC
    """
    validated = validate_readonly_sql(good_sql)
    assert "v_l1_srs_valid" in validated


# =====================================================================
# 2. BUG-05 附加溢出点：chart_spec 热力图 & joint_l1_l2 _lin_mean_db
# =====================================================================


def test_bug05_heatmap_linear_mean_sentinel_32767_no_overflow() -> None:
    """`build_heatmap_chart_spec(agg_func="linear_mean")` 混入硬件哨兵 32767.0 时不得溢出为 inf/nan。"""
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TEMP VIEW v_l1_srs_valid AS
        SELECT * FROM (VALUES
            ('101_1', 1000, 0, 0, -80.0::DOUBLE),
            ('101_1', 1001, 0, 0, -90.0::DOUBLE),
            ('101_1', 1002, 0, 0, 32767.0::DOUBLE)
        ) AS t(cell_key, radio_slot, symIdx, freqUserRbStart, usrRsrp);
        """
    )
    spec = build_heatmap_chart_spec(
        con,
        artifact_id="art_hm_sentinel",
        metric="usrRsrp",
        dataset_labels={"ds1": "test"},
        available_cols={"cell_key", "radio_slot", "symIdx", "freqUserRbStart", "usrRsrp"},
        drill_level=DrillLevel.FREQ_RB,
        agg_func="linear_mean",
        scs_khz=30,
    )
    assert spec.series, "热力图应产出非空 series"
    z_vals = [pt[2] for s in spec.series for pt in (s.data or []) if len(pt) >= 3]
    assert z_vals, "热力图应包含有效热力格子"
    for z in z_vals:
        assert math.isfinite(z) and -200.0 <= z <= 50.0, f"热力图 linear_mean 哨兵溢出: {z!r}"
    assert z_vals[0] == pytest.approx(-82.596, abs=0.05)


def test_bug05_joint_l1_l2_lin_mean_db_sentinel_32767_no_overflow() -> None:
    """`joint_l1_l2._lin_mean_db` 混入硬件哨兵 32767.0 时不得触发 OverflowError 或产出 inf/nan。"""
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TEMP VIEW v_l2_537_valid AS
        SELECT * FROM (VALUES
            ('ds1', 1, '100M', '45001', 1000, '2026/10/11', '01:00:00.000', '0x0', 'DRB'),
            ('ds1', 2, '100M', '45001', 3000, '2026/10/11', '01:00:02.000', '0x0', 'DRB')
        ) AS t(dataset_id, file_row_id, ambr, crnti, tti, uwDate, uwTime, schErrCode, schType);

        CREATE TEMP VIEW v_l1_srs_valid AS
        SELECT * FROM (VALUES
            ('ds1', 1, '45001', 1000, '2026/10/11', '01:00:00.500', 0, 0, 0, 1, -80.0::DOUBLE, 20.0, -118.0::DOUBLE, '101_1'),
            ('ds1', 2, '45001', 1020, '2026/10/11', '01:00:01.000', 0, 0, 0, 1, -90.0::DOUBLE, 18.0, -116.0::DOUBLE, '101_1'),
            ('ds1', 3, '45001', 1040, '2026/10/11', '01:00:01.500', 0, 0, 0, 1, 32767.0::DOUBLE, 15.0, 32767.0::DOUBLE, '101_1')
        ) AS t(dataset_id, file_row_id, crnti, radio_slot, uwDate, uwTime, bwpId, bwpReConfigFlag, resourceDtxStatus, codeUsrSpfFlag, usrRsrp, preSinr, srsUeNiDb, cell_key);

        CREATE TEMP VIEW v_audit_rows AS SELECT 'ds1' AS dataset_id WHERE FALSE;
        """
    )
    l2_cols = {"dataset_id", "file_row_id", "ambr", "crnti", "tti", "uwDate", "uwTime", "schErrCode", "schType"}
    l1_cols = {
        "dataset_id", "file_row_id", "crnti", "radio_slot", "uwDate", "uwTime",
        "bwpId", "bwpReConfigFlag", "resourceDtxStatus", "codeUsrSpfFlag",
        "usrRsrp", "preSinr", "srsUeNiDb", "cell_key",
    }
    mapping = extract_ambr_crnti_mapping(con, "ds1", l2_cols)
    res = compute_l1_srs_user_summary_and_series(
        con,
        "ds1",
        mapping["ambrs"]["100M"],
        l1_cols,
        shared_crntis=set(mapping["shared_crntis_across_ambrs"]),
    )
    lin_rsrp = res["summary"]["linear_mean_usrRsrp"]
    lin_ni = res["summary"]["linear_mean_srsUeNiDb"]
    assert lin_rsrp is not None and math.isfinite(lin_rsrp) and -200.0 <= lin_rsrp <= 50.0
    assert lin_ni is not None and math.isfinite(lin_ni) and -200.0 <= lin_ni <= 50.0
    assert lin_rsrp == pytest.approx(-82.5964, abs=0.05)


# =====================================================================
# 3. BUG-14 负向与混合边界：裸小区号不可绕过 OOS，L1+RRC 放行并带边界说明
# =====================================================================


def test_bug14_bare_cell_id_must_not_bypass_rl3_oos_while_mixed_l1_rrc_passes() -> None:
    """纯硬件/光模块告警即使包含裸小区号 `101小区` 仍必须被 RL-3 拒答；L1+RRC 混合提问放行并输出非空 `oos_boundary_note`。"""
    pure_oos = preparse_pre_llm_redlines("101小区光模块和天馈驻波比告警", enabled_ids=["ds_1"])
    assert pure_oos["hit_rl3_oos"] is True, f"裸小区号绕过了 RL-3 域外拒答！pre={pure_oos}"

    mixed_q = "101小区在 SFN 151 的 taValue 突变，帮我排查是不是 BWP 重配或伴随疑似 RRC 重配引发的 L1 指标异常？"
    mixed = preparse_pre_llm_redlines(mixed_q, enabled_ids=["ds_1"])
    assert mixed["hit_rl3_oos"] is False
    note = mixed.get("oos_boundary_note")
    assert isinstance(note, str) and len(note.strip()) > 0
    assert "RRC" in note


# =====================================================================
# 4. RISK-16：LANGGRAPH_STRICT_MSGPACK=true 零告警多轮 SqliteSaver 检查点
# =====================================================================


def test_risk16_strict_msgpack_multiturn_sqlite_checkpoint_zero_warnings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """在 `LANGGRAPH_STRICT_MSGPACK=true` 严格模式下运行多轮 `SRSOrchestrator` + `SqliteSaver`，不得产生 msgpack/未注册类型/阻断告警。"""
    monkeypatch.setenv("LANGGRAPH_STRICT_MSGPACK", "true")

    settings = load_settings(workspace_dir=tmp_path / "ws_strict_msgpack")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(CSV_STD)], settings=settings, db=rt.db, dataset_id="ds_mp", display_name="MsgpackStrict")
    sess = rt.db.create_session("严格Msgpack检查点测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    caplog.set_level(logging.WARNING)
    with warnings.catch_warnings(record=True) as caught_warnings:
        warnings.simplefilter("always")
        orch = SRSOrchestrator(rt)

        r1 = orch.run_turn(session_id=sess.session_id, question="看看这份数据的usrRsrp变化怎么样")
        assert r1["status"] == "COMPLETED"

        r2 = orch.run_turn(session_id=sess.session_id, question="1小区是4.9G，2小区是2.6G")
        assert r2["status"] == "COMPLETED"

        # 显式从 SqliteSaver 读回两轮检查点触发反序列化
        for res in (r1, r2):
            cfg = {"configurable": {"thread_id": f"{sess.session_id}:{res['analysis_id']}"}}
            snap = orch.compiled_graph.get_state(cfg)
            assert snap is not None and isinstance(snap.values, dict)
            assert snap.values.get("final_report") is not None

    captured = capsys.readouterr()
    combined_diag = "\n".join(
        [
            captured.err,
            captured.out,
            *(rec.getMessage() for rec in caplog.records),
            *(str(w.message) for w in caught_warnings),
        ]
    )
    bad_markers = ("msgpack", "unregistered type", "Blocked deserialization", "allowed_msgpack_modules")
    hits = [m for m in bad_markers if m.lower() in combined_diag.lower()]
    assert not hits, f"LANGGRAPH_STRICT_MSGPACK=true 出现序列化告警/拦截 ({hits})：\n{combined_diag}"


# =====================================================================
# 5. PERF-17：4,000 列 × 500 行超宽稀疏 CSV 极速无损入库
# =====================================================================


def test_perf17_wide_4000_col_sparse_csv_fast_ingest(tmp_path: Path) -> None:
    """4,000 列 × 500 行超宽稀疏 CSV（120 活跃列 + 3,880 全空列）应在 < 2.5s 内入库并精确保留行数与活跃列。"""
    n_rows = 500
    n_total_cols = 4000
    core_cols = [
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "l2PhyCellInst",
        "domainFlag",
        "frmNum",
        "subFrmNum",
        "slotId",
        "crnti",
        "logicCellId",
        "ueLayerNum",
        "selLayerNum",
        "srsAntNum",
        "bwpId",
        "bwpReConfigFlag",
        "resourceDtxStatus",
        "codeUsrSpfFlag",
        "taValue",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
    ]
    n_extra_active = 120 - len(core_cols)
    extra_active_cols = [f"actMetric{i:03d}" for i in range(n_extra_active)]
    n_empty_cols = n_total_cols - 120
    empty_cols = [f"emptySpare{i:04d}" for i in range(n_empty_cols)]
    all_headers = core_cols + extra_active_cols + empty_cols
    assert len(all_headers) == n_total_cols

    empty_tail = "," * n_empty_cols
    extra_vals_str = ",".join(str(i % 17) for i in range(n_extra_active))

    csv_path = tmp_path / "NR_SRS_wide_4000col_sparse.csv"
    lines = [",".join(all_headers)]
    for i in range(n_rows):
        frm = 100 + (i // 2)
        slot = (i % 2) * 10
        ss = i // 100
        ms = (i % 100) * 10
        core_vals = [
            str(i + 1),
            "2026/10/11",
            f"01:20:{ss:02d}.{ms:03d}",
            "1",
            "0",
            str(frm),
            str(slot // 2),
            str(slot % 2),
            "45001",
            "101",
            "4",
            "2",
            "4",
            "0",
            "0",
            "0",
            "1",
            str(18 + (i % 3)),
            str(-85.0 - (i % 5) * 0.5),
            str(18.0 + (i % 4) * 0.5),
            "-118.0",
        ]
        lines.append(",".join(core_vals) + "," + extra_vals_str + empty_tail)
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    t0 = time.perf_counter()
    res = ingest_single_srs_file(
        csv_path,
        out_dir=tmp_path / "out",
        temp_dir=tmp_path / "tmp",
        dataset_id="ds_wide_perf",
        display_name="Wide4000Sparse",
        scs_khz=30,
        duckdb_threads=2,
    )
    elapsed_s = time.perf_counter() - t0

    assert res.error is None, f"超宽稀疏入库失败: {res.error}"
    assert res.total_columns == n_total_cols
    assert res.total_rows == n_rows
    assert res.valid_flow_rows == n_rows
    assert res.dropped_all_null_cols >= n_empty_cols
    assert elapsed_s < 2.5, f"4000 列稀疏 CSV 入库耗时 {elapsed_s:.3f}s 超过 2.5s 上限！"

    # 校验 Parquet 真实列与行数完整保留
    con = duckdb.connect(":memory:")
    pq_cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{res.main_parquet}')").fetchone()[0]
    pq_cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{res.main_parquet}')").fetchall()}
    assert pq_cnt == n_rows
    for must_col in ("usrRsrp", "taValue", "actMetric000", f"actMetric{n_extra_active - 1:03d}"):
        assert must_col in pq_cols, f"活跃列 {must_col} 未保留在主表 Parquet 中！"
    assert "emptySpare0000" not in pq_cols


# =====================================================================
# 6. BUG-15 补充契约：resync_required 载荷完整性与防重连死循环
# =====================================================================


def test_bug15_sse_resync_required_payload_and_no_reconnect_loop() -> None:
    """验证环形缓冲溢出合成 `resync_required` 载荷完整、序号严格递增，且按 gap.seq 重连不死循环；前端已注册监听器。"""
    buf = TurnStreamBuffer(analysis_id="ana_gap", session_id="sess_gap", max_events=16)
    for i in range(1, 35):
        buf.publish("step_progress", {"step_no": i, "message": f"step {i}"})
    buf.publish("done", {"status": "COMPLETED"})

    # 35 帧入队，maxlen=16 -> 留存 seq 20..35
    frames, is_eof = buf.read_after(after_seq=5, timeout_s=0.05)
    assert is_eof is True
    assert frames[0].event == "resync_required"
    assert frames[0].seq == 19
    gap = frames[0].data
    assert gap["gap_detected"] is True
    assert gap["after_seq"] == 5
    assert gap["dropped_from"] == 6
    assert gap["dropped_to"] == 19
    assert gap["dropped_count"] == 14
    assert gap["oldest_available_seq"] == 20
    assert gap["latest_seq"] == 35
    assert gap["reason"] == "RING_BUFFER_OVERFLOW"
    assert [f.seq for f in frames] == list(range(19, 36))

    # 客户端携带 Last-Event-ID=19 重连时，应直接从 seq 20 起返回，不得再次触发 resync_required
    frames_reconnect, eof2 = buf.read_after(after_seq=19, timeout_s=0.05)
    assert eof2 is True
    assert [f.seq for f in frames_reconnect] == list(range(20, 36))
    assert all(f.event != "resync_required" for f in frames_reconnect)

    # 校验前端工作台已注册 resync_required 监听
    index_html = (REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "index.html").read_text(encoding="utf-8")
    assert 'addEventListener("resync_required"' in index_html
