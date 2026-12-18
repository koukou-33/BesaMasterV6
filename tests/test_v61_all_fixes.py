"""v6.1 全量架构修复与无线通信口径自动化验收测试套件。"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import duckdb
import pytest

from prototypes.etl_benchmark import (
    build_clean_array_sql_expr,
    detect_encoding_and_header,
    load_catalog_dtypes,
    process_single_file,
)
from srs_agent.knowledge.validator import validate_knowledge_assets
from srs_agent.logging_ctx import StructuredLogger, bind_log_context
from srs_agent.safe_sql import UnsafeSqlError, run_sandboxed_sql, validate_readonly_sql
from srs_agent.schemas import (
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    SessionDatasetMount,
    ToolArtifact,
    VerifiedClaim,
    compute_mount_config_hash,
)
from srs_agent.verifier import render_and_verify_direct_answer, verify_claims_against_artifacts

REPO_ROOT = Path(__file__).resolve().parents[1]
ASSETS_ROOT = REPO_ROOT / "knowledge_assets"
CATALOG_YAML = ASSETS_ROOT / "field_catalog" / "l1_srs" / "v1.yaml"


def test_knowledge_assets_validator_passes_and_catches_c_prefix_typos(tmp_path: Path) -> None:
    # 1. 仓库真实知识资产 100% 通过校验
    assert validate_knowledge_assets(ASSETS_ROOT) == []

    # 2. 构造副本，故意将 spf.md 中的 c 开头字段拼错为 codeUsrSpfFlg，验证 v6.1 不再漏检
    staged = tmp_path / "assets"
    shutil.copytree(ASSETS_ROOT, staged)
    spf_path = staged / "features" / "spf.md"
    spf_path.write_text(
        spf_path.read_text(encoding="utf-8").replace("field: codeUsrSpfSw", "field: codeUsrSpfSw_TYPO", 1),
        encoding="utf-8",
    )
    errs = validate_knowledge_assets(staged)
    assert any("codeUsrSpfSw_TYPO" in e for e in errs), f"未捕获 c 开头拼写错误: {errs}"

    # 3. 验证 uint8 / uint16 / uint32 均属于标量字段与数组族合法 dtype 白名单，且 ETL 正确映射为 BIGINT
    import yaml
    from srs_agent.data.etl_srs import load_catalog_dtypes as prod_load_catalog_dtypes

    staged_u = tmp_path / "assets_uint"
    shutil.copytree(ASSETS_ROOT, staged_u)
    cat_file = staged_u / "field_catalog" / "l1_srs" / "v1.yaml"
    cat_data = yaml.safe_load(cat_file.read_text(encoding="utf-8"))
    cat_data["fields"]["testU8Field"] = {"status": "CODE_VERIFIED", "data_level": "ue", "dtype": "uint8", "physical_role": "FEATURE_FLAG", "code_ref": "test/u8.c:L10"}
    cat_data["fields"]["testU16Field"] = {"status": "CODE_VERIFIED", "data_level": "ue", "dtype": "uint16", "physical_role": "CHANNEL_DISPERSION", "code_ref": "test/u16.c:L20"}
    cat_data["fields"]["testU32Field"] = {"status": "CODE_VERIFIED", "data_level": "ue", "dtype": "uint32", "physical_role": "PROPAGATION_DELAY", "code_ref": "test/u32.c:L30"}
    cat_data["array_families"]["testU8Arr"] = {"status": "CODE_VERIFIED", "data_level": "antenna", "dtype": "uint8", "physical_role": "DIAGNOSTIC_ARRAY", "code_ref": "test/u8_arr.c:L10", "length": 2, "storage": "main_flat"}
    cat_data["array_families"]["testU16Arr"] = {"status": "CODE_VERIFIED", "data_level": "antenna", "dtype": "uint16", "physical_role": "DIAGNOSTIC_ARRAY", "code_ref": "test/u16_arr.c:L20", "length": 2, "storage": "main_flat"}
    cat_data["array_families"]["testU32Arr"] = {"status": "CODE_VERIFIED", "data_level": "antenna", "dtype": "uint32", "physical_role": "DIAGNOSTIC_ARRAY", "code_ref": "test/u32_arr.c:L30", "length": 2, "storage": "main_flat"}
    cat_file.write_text(yaml.safe_dump(cat_data, allow_unicode=True, sort_keys=False), encoding="utf-8")
    assert validate_knowledge_assets(staged_u) == []
    mapped = prod_load_catalog_dtypes(cat_file)
    for k in ("testU8Field", "testU16Field", "testU32Field", "testU8Arr[0]", "testU16Arr[1]", "testU32Arr[0]"):
        assert mapped.get(k) == "BIGINT"

    # 非法 dtype 必须被门禁拦截
    cat_data["fields"]["badTypeField"] = {"status": "CODE_VERIFIED", "data_level": "ue", "dtype": "uint128"}
    cat_file.write_text(yaml.safe_dump(cat_data, allow_unicode=True, sort_keys=False), encoding="utf-8")
    bad_errs = validate_knowledge_assets(staged_u)
    assert any("badTypeField" in e and "uint128" in e for e in bad_errs)


def test_etl_gbk_detection_with_pure_ascii_header(tmp_path: Path) -> None:
    csv_file = tmp_path / "NR_SRS_gbk.csv"
    header = "uwTtiCnt1,uwDate,uwTime,logicCellId,l2PhyCellInst,symIdx,frmNum,subFrmNum,slotId,crnti,ueLayerNum,usrRsrp,remark\n"
    rows = [
        "10,2026-11-26,09:00:00,101,0,12,1,0,0,1001,4,-95.5,正常ASCII备注\n" if i == 1 else
        f"{10+i},2026-11-26,09:00:01,101,0,12,1,0,1,1001,4,-96.0,测试路段高干扰小区备注\n"
        for i in range(5)
    ]
    # 首行是 100% 纯 ASCII，正文包含 GBK 中文字节（非合法 UTF-8）
    raw_bytes = header.encode("ascii") + "".join(rows).encode("gbk")
    csv_file.write_bytes(raw_bytes)

    enc, cols = detect_encoding_and_header(csv_file)
    assert enc == "gbk"
    assert cols[0] == "uwTtiCnt1"

    res = process_single_file(
        csv_file,
        tmp_path / "out",
        tmp_path / "tmp",
        dataset_id="ds_gbk",
        catalog_dtypes=load_catalog_dtypes(CATALOG_YAML),
    )
    assert res.error is None
    assert res.encoding == "gbk"
    assert res.valid_flow_rows == 5


def test_etl_unclosed_quote_zero_row_shift_and_flow_block_break(tmp_path: Path) -> None:
    csv_file = tmp_path / "NR_SRS_corrupt.csv"
    lines = [
        "uwTtiCnt1,uwDate,uwTime,logicCellId,l2PhyCellInst,symIdx,frmNum,subFrmNum,slotId,crnti,ueLayerNum,usrRsrp",
        "",  # 纯空行（不计入 logical_row_id）
        # Block 1 (tti=100): 第 3 条数据行含未闭合引号脏数据 -> 应原位标 CORRUPTED_ROW，连带丢弃前一行(row 2)，且绝不吞并第 4 行！
        "100,2026-11-26,09:00:00,101,0,12,10,0,0,2001,4,-90.0",  # logical row 1 -> VALID_FLOW (idx=0 < first_bad_idx-1=1)
        "100,2026-11-26,09:00:00,101,0,12,10,0,0,2002,4,-91.0",  # logical row 2 -> INVALID_FLOW_CTRL (idx=1, 保守连带去尾)
        '100,2026-11-26,09:00:00,101,0,12,10,0,0,"BAD_UNCLOSED,4,-92.0',  # logical row 3 -> CORRUPTED_ROW & INVALID_BLOCK_KEY
        # 紧接的同 tti=100 行必须因上一行损坏被强制切入新块，正常保留！
        "100,2026-11-26,09:00:00,101,0,12,10,0,0,2004,4,-93.0",  # logical row 4 -> 新块独立 VALID_FLOW
        "",
        # Block 2 (tti=101): 测试 first_bad_idx - 1 标准流控（0,1,2 正常，3 缺 crnti -> 保留 0,1，丢弃 2,3）
        "101,2026-11-26,09:00:01,101,0,12,10,1,0,3001,4,-88.0",  # logical row 5 -> VALID_FLOW
        "101,2026-11-26,09:00:01,101,0,12,10,1,0,3002,4,-88.5",  # logical row 6 -> VALID_FLOW
        "101,2026-11-26,09:00:01,101,0,12,10,1,0,3003,4,-89.0",  # logical row 7 -> INVALID_FLOW_CTRL (first_bad_idx - 1)
        "101,2026-11-26,09:00:01,101,0,12,10,1,0,",              # logical row 8 -> SHORT_ROW_PADDED & INVALID_FLOW_CTRL
    ]
    csv_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    res = process_single_file(
        csv_file,
        tmp_path / "out",
        tmp_path / "tmp",
        dataset_id="ds_flow",
        catalog_dtypes=load_catalog_dtypes(CATALOG_YAML),
    )
    assert res.error is None
    assert res.empty_lines_skipped == 2
    assert res.total_rows == 8
    assert res.rejected_rows == 1
    assert res.short_rows == 1

    with duckdb.connect(":memory:") as con:
        rows = con.execute(
            f"SELECT file_row_id, csv_structure_status, flow_status, crnti FROM read_parquet('{res.main_parquet}') ORDER BY file_row_id"
        ).fetchall()

    assert [r[0] for r in rows] == [1, 2, 3, 4, 5, 6, 7, 8]
    assert rows[0][2] == "VALID_FLOW" and rows[0][3] == 2001
    assert rows[1][2] == "INVALID_FLOW_CTRL"
    assert rows[2][1] == "CORRUPTED_ROW" and rows[2][2] == "INVALID_BLOCK_KEY"
    assert rows[3][2] == "VALID_FLOW" and rows[3][3] == 2004
    assert rows[4][2] == "VALID_FLOW"
    assert rows[5][2] == "VALID_FLOW"
    assert rows[6][2] == "INVALID_FLOW_CTRL"
    assert rows[7][1] == "SHORT_ROW_PADDED" and rows[7][2] == "INVALID_FLOW_CTRL"


def test_etl_multicell_interleaved_sfn_wraparound_and_continuity_fill(tmp_path: Path) -> None:
    csv_file = tmp_path / "NR_SRS_multicell.csv"
    # 双小区 (101_0 与 102_0) 在 SFN 1023 -> 0 边界交错落盘：
    # Cell 101: srsSpfSwitch 恒为 1（中间空值应被 BRACKET_EQUAL 补齐，但 compFlag=1 的非服务行不补齐）
    # Cell 102: srsSpfSwitch 发生 1 -> 0 -> 1 ABAB 动态切换（应自动禁用补齐！）
    lines = [
        "uwTtiCnt1,uwDate,uwTime,logicCellId,l2PhyCellInst,symIdx,frmNum,subFrmNum,slotId,crnti,ueLayerNum,compFlag,srsSpfSwitch,spfPreSinrThd",
        "1,2026-11-26,09:00:00,101,0,12,1023,9,1,1001,4,0,1,15.0",   # Cell 101: slot 20479
        "2,2026-11-26,09:00:00,102,0,12,1023,9,0,2001,4,0,1,12.0",   # Cell 102: slot 20478
        "3,2026-11-26,09:00:00,101,0,12,0,0,0,1001,4,0,,",           # Cell 101: wrap -> slot 20480 (待补齐!)
        "4,2026-11-26,09:00:00,102,0,12,1023,9,1,2001,4,0,0,12.0",   # Cell 102: 仍在 cycle 0 slot 20479 (绝不可因上一行 Cell 101 回卷误跳 +20480!)
        "5,2026-11-26,09:00:00,101,0,12,0,0,1,1002,4,1,,",           # Cell 101: compFlag=1 非服务态，严禁补齐!
        "6,2026-11-26,09:00:00,101,0,12,0,1,0,1001,4,0,1,15.0",      # Cell 101: slot 20482 (右锚点)
        "7,2026-11-26,09:00:00,102,0,12,0,0,0,2001,4,0,,12.0",       # Cell 102: wrap -> slot 20480, srsSpfSwitch 空
        "8,2026-11-26,09:00:00,102,0,12,0,0,1,2001,4,0,1,12.0",      # Cell 102: slot 20481 (形成 1->0->1 ABAB 切换，row 7 禁补 srsSpfSwitch)
    ]
    csv_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    res = process_single_file(
        csv_file,
        tmp_path / "out",
        tmp_path / "tmp",
        dataset_id="ds_mc",
        catalog_dtypes=load_catalog_dtypes(CATALOG_YAML),
    )
    assert res.error is None
    assert res.cell_count == 2

    with duckdb.connect(":memory:") as con:
        rows = con.execute(
            f"""
            SELECT file_row_id, cell_key, radio_slot, srsSpfSwitch, srsSpfSwitch_is_filled, spfPreSinrThd
            FROM read_parquet('{res.main_parquet}')
            ORDER BY file_row_id
            """
        ).fetchall()

    by_rid = {r[0]: r for r in rows}
    assert by_rid[1][2] == 20479
    assert by_rid[3][2] == 20480  # Cell 101 正常跨周期展开
    assert by_rid[4][2] == 20479  # Cell 102 不受 Cell 101 影响，零误跳!
    assert by_rid[7][2] == 20480  # Cell 102 自己独立回卷至 20480

    # 验证 BRACKET_EQUAL 护栏
    assert by_rid[3][3] == 1 and by_rid[3][4] is True and by_rid[3][5] == 15.0
    assert by_rid[5][3] is None and by_rid[5][4] is False  # compFlag=1 排除补齐
    assert by_rid[7][3] is None and by_rid[7][4] is False  # ABAB 动态翻转自动禁用补齐


def test_etl_sparse_max_header_array_64tr_and_8tr_mixed(tmp_path: Path) -> None:
    csv_file = tmp_path / "NR_SRS_arrays.csv"
    base_cols = ["uwTtiCnt1", "uwDate", "uwTime", "logicCellId", "l2PhyCellInst", "symIdx", "frmNum", "subFrmNum", "slotId", "crnti", "ueLayerNum", "rxAntNum"]
    arr_cols = [f"isRsrp[{i}]" for i in range(256)]

    # Row 1: 64T64R -> 前 64 列有值（其中下标 10 含 -32768 哨兵），64..255 全空
    r1_arr = [str(-95.0 - (i % 4)) for i in range(64)] + [""] * 192
    r1_arr[10] = "-32768"
    # Row 2: 8T8R -> 前 8 列有值，8..255 全空
    r2_arr = [str(-92.0 - i * 0.5) for i in range(8)] + [""] * 248

    row1 = ["1", "2026-11-26", "09:00:00", "101", "0", "12", "1", "0", "0", "1001", "4", "64", *r1_arr]
    row2 = ["2", "2026-11-26", "09:00:00", "102", "0", "12", "1", "0", "1", "2001", "4", "8", *r2_arr]

    content = "\n".join([",".join(base_cols + arr_cols), ",".join(row1), ",".join(row2)]) + "\n"
    csv_file.write_text(content, encoding="utf-8")

    res = process_single_file(
        csv_file,
        tmp_path / "out",
        tmp_path / "tmp",
        dataset_id="ds_arr",
        catalog_dtypes=load_catalog_dtypes(CATALOG_YAML),
    )
    assert res.error is None
    assert res.long_array_families == ["isRsrp"]

    clean_expr = build_clean_array_sql_expr("isRsrp", "rxAntNum", sentinels=(-32768, 65535))
    with duckdb.connect(":memory:") as con:
        joined = con.execute(
            f"""
            SELECT
                m.file_row_id,
                m.rxAntNum,
                len(a.isRsrp) AS raw_stored_len,
                len({clean_expr}) AS clean_effective_len
            FROM read_parquet('{res.main_parquet}') m
            JOIN read_parquet('{res.arrays_parquet}') a USING (record_id)
            ORDER BY m.file_row_id
            """
        ).fetchall()

    # Pass 1 自动裁掉 64..255 的 192 个全空列 -> raw_stored_len == 64
    assert joined[0] == (1, 64, 64, 63)  # 64 通道剔除 1 个 -32768 哨兵 -> 63 个有效值
    assert joined[1] == (2, 8, 64, 8)    # 8T8R 小区按 rxAntNum 与非空过滤 -> 精确 8 个有效值


def test_safe_sql_sandbox_blocks_file_escape_and_allows_views(tmp_path: Path) -> None:
    secret_file = tmp_path / "secret.env"
    secret_file.write_text("OPENAI_API_KEY=sk-topsecret123456789", encoding="utf-8")

    with pytest.raises(UnsafeSqlError):
        validate_readonly_sql(f"SELECT * FROM read_text('{secret_file}')")
    with pytest.raises(UnsafeSqlError):
        validate_readonly_sql("SELECT * FROM v_l1_srs_valid; DROP TABLE v_l1_srs_valid")
    with pytest.raises(UnsafeSqlError):
        validate_readonly_sql("SELECT * FROM sqlite_master")

    with duckdb.connect(":memory:") as con:
        con.execute("CREATE TEMP VIEW v_l1_srs_valid AS SELECT 101 AS logicCellId, -112.4 AS srsUeNiDb;")
        rows = run_sandboxed_sql(
            con,
            "WITH c AS (SELECT logicCellId, srsUeNiDb FROM v_l1_srs_valid) SELECT * FROM c",
        )
        assert rows == [{"logicCellId": 101, "srsUeNiDb": -112.4}]

        # 验证执行后 DuckDB 连接已被物理锁死外部文件系统访问
        with pytest.raises(duckdb.Error):
            con.execute(f"SELECT * FROM read_text('{secret_file}')")


def test_verifier_zero_false_positive_on_wireless_entities_and_catches_hallucinations() -> None:
    art = ToolArtifact(
        artifact_id="art_ab_01",
        tool_name="compute_stats",
        evidence_type=EvidenceType.ACTIVATION_RATIO,
        grain=DrillLevel.SOUNDING_ROUND,
        coverage_status="complete",
        query_fingerprint="fp1",
        semantic_fingerprint="sfp1",
        summary_json_path="/tmp/art_ab_01.json",
        sha256="abc",
        row_count=1000,
        brief_highlights="SPF ratio",
        summary_dict={"arm_b": {"on_ratio": 0.816, "ni_p95_delta_db": -2.9}},
        claimable_metrics={
            "$.arm_b.on_ratio": ClaimableMetric(
                metric_path="$.arm_b.on_ratio",
                value=0.816,
                unit="ratio",
                label="轮发去重级生效占比",
                is_exact_ratio=True,
                coverage_status="complete",
            ),
            "$.arm_b.ni_p95_delta_db": ClaimableMetric(
                metric_path="$.arm_b.ni_p95_delta_db",
                value=-2.9,
                unit="dB",
                label="P95 底噪变化",
            ),
        },
    )

    claims = [
        VerifiedClaim(
            claim_id="c1",
            claim_text="轮发去重生效占比 81.6%",
            artifact_id="art_ab_01",
            metric_path="$.arm_b.on_ratio",
            value=81.6,
            unit="%",
            evidence_kind="fact",
        ),
        VerifiedClaim(
            claim_id="c2",
            claim_text="P95 底噪改善 -2.9 dB",
            artifact_id="art_ab_01",
            metric_path="$.arm_b.ni_p95_delta_db",
            value=-2.9,
            unit="dB",
            evidence_kind="fact",
        ),
    ]
    assert verify_claims_against_artifacts(claims, {"art_ab_01": art}) == []

    # 正文包含大量合法无线实体数字：小区 101、1T4R、3D、30 kHz、resourceId=2、RB 96~143、10:05:12、哨兵 32767
    tpl = (
        "在 30 kHz 载波下，小区 101 的 1T4R 用户（剔除 taValue=32767 后）在 10:05:12 切入 3D 模式，"
        "轮发去重级生效占比达 {{claim:c1}}，resourceId=2 在 RB 96~143 的 P95 底噪变化为 {{claim:c2}}。"
    )
    rendered, errs = render_and_verify_direct_answer(tpl, claims)
    assert errs == []
    assert "81.6%" in rendered and "-2.9 dB" in rendered

    # 若夹带未核验统计数字（如编造 +5.4 dB），必须被精准拦截
    _, bad_errs = render_and_verify_direct_answer(tpl + " 同时吞吐率提升 +5.4%。", claims)
    assert any("+5.4%" in e for e in bad_errs)

    # 若 partial 覆盖强报精确百分比，必须被拦截
    art_partial = art.model_copy(
        update={
            "coverage_status": "partial",
            "claimable_metrics": {
                "$.arm_b.on_ratio": art.claimable_metrics["$.arm_b.on_ratio"].model_copy(
                    update={"coverage_status": "partial"}
                )
            },
        }
    )
    p_errs = verify_claims_against_artifacts([claims[0]], {"art_ab_01": art_partial})
    assert any("partial" in e for e in p_errs)


def test_logging_ctx_escaped_quotes_and_truncation_valid_json(tmp_path: Path) -> None:
    bind_log_context(trace_id="tr_01", session_id="sess_01", turn_id="turn_01", dataset_ids=["ds_01"])
    logger = StructuredLogger(tmp_path / "logs")

    logger.emit(
        "tool_exec",
        "sql_debug",
        {
            "api_key": 'sk-1234567890abcdef"escaped_quote',
            "sql": 'SELECT * FROM v_l1_srs_valid WHERE note = "token=secret_abc\\"quoted" AND hdr = "Bearer eyJhbGciOi"',
            "smb_uri": "//admin:MyPass123@100.2.13.4/share/NR_SRS.csv",
            "large_blob": "x" * 6000,
        },
    )

    log_file = tmp_path / "logs" / "tool_exec.jsonl"
    raw_line = log_file.read_text(encoding="utf-8").strip()
    # 必须 100% 是合法 JSON，且绝不包含任何明文密码或 API Key
    parsed = json.loads(raw_line)
    assert parsed["payload"]["truncated"] is True
    assert "1234567890abcdef" not in raw_line
    assert "secret_abc" not in raw_line
    assert "MyPass123" not in raw_line
    assert "eyJhbGciOi" not in raw_line


def test_mount_config_hash_and_chart_spec_separated_series() -> None:
    m1 = [
        SessionDatasetMount(session_id="s1", dataset_id="ds_1", alias_in_session="旧名A", role_arm="A", enabled=True),
        SessionDatasetMount(session_id="s1", dataset_id="ds_2", alias_in_session="旧名B", role_arm="B", enabled=True),
    ]
    m_renamed = [
        SessionDatasetMount(session_id="s1", dataset_id="ds_1", alias_in_session="新名A", role_arm="A", enabled=True),
        SessionDatasetMount(session_id="s1", dataset_id="ds_2", alias_in_session="新名B", role_arm="B", enabled=True),
    ]
    m_drifted = [
        SessionDatasetMount(session_id="s1", dataset_id="ds_1", alias_in_session="新名A", role_arm="A", enabled=True),
        SessionDatasetMount(session_id="s1", dataset_id="ds_2", alias_in_session="新名B", role_arm="B", enabled=False),
    ]
    assert compute_mount_config_hash(m1) == compute_mount_config_hash(m_renamed)
    assert compute_mount_config_hash(m1) != compute_mount_config_hash(m_drifted)

    spec = ChartSpec(
        artifact_id="art_sc_01",
        chart_type=ChartType.SCATTER,
        title="srsUeNiDb 时序纯散点",
        drill_level=DrillLevel.RESOURCE,
        series=[
            ChartSeriesSpec(series_id="s_norm", name="正常散点", channel_role="normal", symbol="circle", large=True),
            ChartSeriesSpec(series_id="s_ext", name="极端值", channel_role="extreme", symbol="diamond", large=False),
            ChartSeriesSpec(series_id="s_sent", name="顶层哨兵", grid_index=1, channel_role="sentinel_top", symbol="path_cross", large=False),
        ],
    )
    assert len(spec.series) == 3


def test_v36_pass2a_bulk_load_narrow_flow_and_time_align_perf(tmp_path: Path, monkeypatch) -> None:
    import os
    import duckdb
    from srs_agent.config import AppSettings
    from srs_agent.data.etl_srs import _bulk_load_temp_table_via_csv, ingest_single_srs_file
    from srs_agent.data.time_align import compute_coordinates_and_continuity_fill

    # 1. Safe duckdb_threads=2 default (avoids 4186-col OOM/scheduler tax at 8 threads) & env override
    monkeypatch.delenv("SRS_DUCKDB_THREADS", raising=False)
    assert AppSettings().duckdb_threads == 2
    monkeypatch.setenv("SRS_DUCKDB_THREADS", "4")
    assert AppSettings().duckdb_threads == 4
    monkeypatch.delenv("SRS_DUCKDB_THREADS", raising=False)

    # 2. _bulk_load_temp_table_via_csv handles empty, NULL, bool, float, commas/quotes, and leaves 0 temp files
    con = duckdb.connect(":memory:")
    schema = (("id", "BIGINT"), ("label", "VARCHAR"), ("flag", "BOOLEAN"), ("val", "DOUBLE"))
    _bulk_load_temp_table_via_csv(con, "t_empty", schema, [], tmp_path)
    assert con.execute("SELECT COUNT(*) FROM t_empty").fetchone()[0] == 0

    rows = [
        (1, "normal_a", True, 1.5),
        (2, None, False, None),
        (3, 'has,comma,"quote"', True, -12.25),
    ]
    _bulk_load_temp_table_via_csv(con, "t_bulk", schema, rows, tmp_path)
    got = con.execute("SELECT id, label, flag, val FROM t_bulk ORDER BY id").fetchall()
    assert got == rows
    assert list(tmp_path.glob("bulk_*.csv")) == []
    con.close()

    # 3. time_align: slash dates + same-slot agreement/conflict + BRACKET_EQUAL continuity fill
    meta_rows = [
        # (file_row_id, flow_status, logicCellId, l2PhyCellInst, frm, subf, slot, uwDate, uwTime, crnti, compFlag, sw, thd, thd34)
        (1, "VALID_FLOW", 101, 0, 10, 0, 0, "2026/10/11", "10:11:21", 1001, 0, 1, -5.0, -3.0),
        (2, "VALID_FLOW", 101, 0, 10, 0, 0, "2026/10/11", "10:11:21", 1002, 0, None, None, None),
        (3, "VALID_FLOW", 101, 0, 10, 1, 0, "2026/10/11", "10:11:21", 1001, 0, None, None, None),
        (4, "VALID_FLOW", 101, 0, 10, 2, 0, "2026/10/11", "10:11:21", 1001, 0, 1, -5.0, -3.0),
    ]
    coords, cell_cnt, dom_cnt, seg_cnt, filled = compute_coordinates_and_continuity_fill(
        meta_rows, dataset_id="ds_t", file_id="f_t", file_seq=1, scs_khz=30
    )
    assert cell_cnt == 1 and dom_cnt == 1 and seg_cnt == 2
    assert filled == {"srsSpfSwitch": 2, "spfPreSinrThd": 2, "spfPreSinr3D4DThd": 2}
    assert coords[1][6] == 1 and coords[1][7] is True  # same-slot filled
    assert coords[2][6] == 1 and coords[2][7] is True  # bracket-equal filled

    # 4. End-to-end Pass 2A narrow-key flow control + Pass 2B TEMP SEQUENCE long arrays
    csv_f = tmp_path / "NR_SRS_v36_perf_test.csv"
    arr_hdrs = [f"portFreqRsrpUser[{i}]" for i in range(6)]
    hdr = ["uwTtiCnt1", "logicCellId", "l2PhyCellInst", "symIdx", "frmNum", "subFrmNum", "slotId", "uwDate", "uwTime", "crnti", "usrRsrp", *arr_hdrs]
    lines = [
        ",".join(hdr),
        # Block 1: 3 valid rows then 1 empty crnti -> conservative first_bad_idx - 1 keeps rows 1..2 VALID_FLOW, row 3..4 INVALID_FLOW_CTRL
        "100,101,0,12,10,0,0,2026/10/11,10:11:21,1001,-90," + ",".join(["-90"] * 6),
        "100,101,0,12,10,0,0,2026/10/11,10:11:21,1002,-91," + ",".join(["-91"] * 6),
        "100,101,0,12,10,0,0,2026/10/11,10:11:21,1003,-92," + ",".join(["-92"] * 6),
        "100,101,0,12,10,0,0,2026/10/11,10:11:21,,-93," + ",".join(["-93"] * 6),
        # Block 2: clean block (all VALID_FLOW)
        "101,101,0,12,10,1,0,2026/10/11,10:11:21,1001,-89," + ",".join(["-89"] * 6),
    ]
    csv_f.write_text("\n".join(lines) + "\n", encoding="utf-8")

    res = ingest_single_srs_file(
        csv_f,
        tmp_path / "out",
        tmp_path / "etl_tmp",
        dataset_id="ds_v36",
        display_name="v36",
        file_seq=1,
        scs_khz=30,
    )
    assert res.error is None
    assert res.total_rows == 5
    assert res.valid_flow_rows == 3  # rows 1, 2, 5
    assert res.dropped_flow_rows == 2  # rows 3, 4
    assert res.long_array_families == ["portFreqRsrpUser"]
    assert res.arrays_parquet and Path(res.arrays_parquet).exists()

    con2 = duckdb.connect(":memory:")
    flow_st = con2.execute(f"SELECT file_row_id, flow_status FROM read_parquet('{res.main_parquet}') ORDER BY file_row_id").fetchall()
    assert flow_st == [
        (1, "VALID_FLOW"),
        (2, "VALID_FLOW"),
        (3, "INVALID_FLOW_CTRL"),
        (4, "INVALID_FLOW_CTRL"),
        (5, "VALID_FLOW"),
    ]
    arr_rows = con2.execute(f"SELECT file_row_id, record_id, len(portFreqRsrpUser) FROM read_parquet('{res.arrays_parquet}') ORDER BY file_row_id").fetchall()
    assert arr_rows == [(i, 10_000_000 + i, 6) for i in range(1, 6)]
    con2.close()


def test_v38_joint_multi_ambr_layout_and_chart_switching(tmp_path: Path) -> None:
    from fastapi.testclient import TestClient

    from srs_agent.app.api_server import create_app
    from srs_agent.config import load_settings
    from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
    from srs_agent.data.etl_srs import ingest_dataset
    from srs_agent.tools.joint_analysis import run_joint_ambr_analysis
    from srs_agent.tools.registry import ToolRuntime

    ambr_list = ["100", "200", "500", "1000", "2000", "5000"]
    l1_lines = [
        "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,cheReliaRho[0],cheReliaRho[1],instBfSinrGain[0],instBfSinrGain[1],portFreqRsrpUser[0],portFreqRsrpUser[1],portFreqRsrpUser[2],portFreqRsrpUser[3]"
    ]
    l2_lines = [
        "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs"
    ]
    for i, ak in enumerate(ambr_list):
        crnti = 1000 + i
        l2_lines.append(f"2026/05/26,10:00:{i+1:02d},{100 + i*20},{5 + i},101,{ak},{crnti},0x0,DRB,{1000 + i*100},50,SRS,SU,2,2,{15 + i},{14 + i}")
        l2_lines.append(f"2026/05/26,10:00:{i+10:02d},{110 + i*20},{6 + i},101,{ak},{crnti},0x0,DRB,{1100 + i*100},50,PMI,SU,2,2,{16 + i},{15 + i}")
        l1_lines.append(f"2026/05/26,10:00:{i+1:02d},{5 + i},0,101,{crnti},0,0,0,1,{-95 + i},{10 + i},-115,20000,18000,{2.0 + i*0.5},1.5,-95,-96,-97,-98")

    l1_csv = tmp_path / "NR_SRS_multi_ambr.csv"
    l2_csv = tmp_path / "Dest_T537_multi_ambr.csv"
    l1_csv.write_text("\n".join(l1_lines) + "\n", encoding="utf-8")
    l2_csv.write_text("\n".join(l2_lines) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws_v38")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_v38", display_name="多AMBR测试")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    # 1. Default max_ambr_charts=30 generates charts for ALL 6 AMBRs (beyond old cap=3), sorted numerically
    summary_art, chart_arts = run_joint_ambr_analysis(rt, dataset_ids=[ds.dataset_id])
    by_ambr = summary_art.summary_dict.get("chart_artifacts_by_ambr") or {}
    assert list(by_ambr.keys()) == ambr_list
    # Every AMBR (including #4=1000, #5=2000, #6=5000) has distinct chart artifacts with matching AMBR title
    first_aids = [by_ambr[ak][0]["artifact_id"] for ak in ambr_list]
    assert len(set(first_aids)) == len(ambr_list)
    spec_5000 = rt.load_chart_spec(by_ambr["5000"][0]["artifact_id"])
    assert spec_5000 is not None and "AMBR=5000" in spec_5000["title"]

    # 2. On-demand API call for a single target AMBR (used when historical session or >30 AMBRs)
    client = TestClient(create_app(settings))
    resp = client.post(
        "/api/joint-analysis",
        json={"dataset_ids": [ds.dataset_id], "target_ambrs": ["5000"], "max_ambr_charts": 1},
    )
    assert resp.status_code == 200, resp.text
    charts = resp.json()["charts"]
    assert len(charts) == 5
    assert all(c["ambr"] == "5000" for c in charts)

    # 3. Verify frontend scalable AMBR layout & race-safe switching assets
    html = (Path(__file__).resolve().parents[1] / "src" / "srs_agent" / "app" / "static" / "index.html").read_text(encoding="utf-8")
    css = (Path(__file__).resolve().parents[1] / "src" / "srs_agent" / "app" / "static" / "styles.css").read_text(encoding="utf-8")
    assert "joint-ambr-bar" in html and ".joint-ambr-bar" in css
    assert "joint-ambr-chips" in html and ".joint-ambr-chips" in css
    assert "chart_artifacts_by_ambr" in html
    assert "ensureJointChartsForAmbr" in html
    assert "chartLoadSeq" in html
    assert "/api/datasets/upload-jobs" in html


def test_v39_local_folder_picker_no_bubbling_hijack() -> None:
    import re

    html = (Path(__file__).resolve().parents[1] / "src" / "srs_agent" / "app" / "static" / "index.html").read_text(encoding="utf-8")
    m = re.search(r'<div class="upload-zone"[^>]*>[\s\S]*?</div>\s*(?=<input)', html)
    assert m is not None, "upload-zone block should precede sibling file/folder inputs"
    zone_html = m.group(0)
    # 关键根因防护：.upload-zone 不得再绑定 localFileInput.click()，且 localDirInput 不得嵌套在 .upload-zone 内
    assert "localFileInput" not in zone_html
    assert "localDirInput" not in zone_html
    assert 'onclick="openLocalFilePicker(event)"' in zone_html
    assert 'onclick="openLocalFolderPicker(event)"' in zone_html
    assert '<input id="localDirInput" type="file" webkitdirectory directory multiple' in html
    assert "function openLocalFolderPicker(" in html


def test_v40_joint_srs_pure_scatter_per_cell_and_sorted_x(tmp_path: Path) -> None:
    from srs_agent.config import load_settings
    from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
    from srs_agent.data.etl_srs import ingest_dataset
    from srs_agent.schemas import ChartSpec
    from srs_agent.tools.joint_analysis import run_joint_ambr_analysis
    from srs_agent.tools.registry import ToolRuntime

    hdr_l1 = (
        "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,"
        "codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,cheReliaRho[0],cheReliaRho[1],"
        "instBfSinrGain[0],instBfSinrGain[1],portFreqRsrpUser[0],portFreqRsrpUser[1],portFreqRsrpUser[2],portFreqRsrpUser[3]"
    )
    # 文件1（10:00:01~10:00:03）与文件2（10:05:01~10:05:03）均从 frmNum=5 开始（radio_slot 独立归零），
    # 且同时包含小区 101（bwpId=0）与小区 302（bwpId=1）交错上报
    f1_lines = [
        hdr_l1,
        "2026/05/26,10:00:01,5,0,101,1001,0,0,0,1,-85,18,-115,28000,26000,5.0,4.5,-85,-86,-87,-88",
        "2026/05/26,10:00:01,5,0,302,1001,1,0,0,0,-105,6,-115,12000,10000,1.2,0.8,-105,-106,-107,-108",
        "2026/05/26,10:00:02,6,0,101,1001,0,0,0,1,-86,17,-115,27500,25500,4.8,4.2,-86,-87,-88,-89",
        "2026/05/26,10:00:02,6,0,302,1001,1,0,0,0,-106,5,-115,11500,9800,1.0,0.7,-106,-107,-108,-109",
    ]
    f2_lines = [
        hdr_l1,
        "2026/05/26,10:05:01,5,0,101,1001,0,0,0,1,-84,19,-115,29000,27000,5.2,4.7,-84,-85,-86,-87",
        "2026/05/26,10:05:01,5,0,302,1001,1,0,0,0,-104,7,-115,12500,10500,1.4,0.9,-104,-105,-106,-107",
        "2026/05/26,10:05:02,6,0,101,1001,0,0,0,1,-83,20,-115,29500,27500,5.5,4.9,-83,-84,-85,-86",
        "2026/05/26,10:05:02,6,0,302,1001,1,0,0,0,-103,8,-115,13000,11000,1.5,1.0,-103,-104,-105,-106",
    ]
    l2_lines = [
        "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs",
        "2026/05/26,10:00:01,100,5,101,1000,1001,0x0,DRB,1200,50,SRS,SU,2,2,20,19",
        "2026/05/26,10:05:02,200,6,101,1000,1001,0x0,DRB,1400,50,SRS,SU,2,2,21,20",
    ]
    l1_f1 = tmp_path / "NR_SRS_part1.csv"
    l1_f2 = tmp_path / "NR_SRS_part2.csv"
    l2_f = tmp_path / "Dest_T537_part1.csv"
    l1_f1.write_text("\n".join(f1_lines) + "\n", encoding="utf-8")
    l1_f2.write_text("\n".join(f2_lines) + "\n", encoding="utf-8")
    l2_f.write_text("\n".join(l2_lines) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws_v40")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(l1_f1), str(l1_f2)], settings=settings, db=rt.db, dataset_id="ds_v40", display_name="双小区多文件")
    attach_l2_537_to_dataset([str(l2_f)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    summary_art, chart_arts = run_joint_ambr_analysis(rt, dataset_ids=[ds.dataset_id])
    assert len(chart_arts) == 5

    # 1. 小区 101 恒为 bwpId=0，小区 302 恒为 bwpId=1 -> 按 (cell_key, crnti) 区分，绝不误报跨小区 BWP 切换！
    l1_sum = summary_art.summary_dict["datasets"][ds.dataset_id]["l1_summary"]["1000"]
    assert l1_sum["cell_count"] == 2
    assert l1_sum["bwp_switch_count"] == 0

    for c in chart_arts:
        spec = ChartSpec.model_validate(rt.load_chart_spec(c.artifact_id))
        tag = c.summary_dict["chart_tag"]
        # 2. 全部 5 组图均使用纯散点（channel_role == "normal"），严禁测量值退化为 line_metric 折线
        meas_roles = {s.channel_role for s in spec.series if s.channel_role != "flag_overlay"}
        assert meas_roles == {"normal"}, f"{tag} should use pure scatter normal, got {meas_roles}"
        # 3. 每条序列横轴 x_ms 严格单调不减（彻底杜绝多文件 radio_slot 复位导致的跨时段飞线）
        for s in spec.series:
            xs = [p[0] for p in s.data if p[1] is not None]
            assert xs == sorted(xs), f"{tag}/{s.name} x_ms not monotonic: {xs}"
        # 4. L1 SRS 3 组图必须按小区拆分独立子图（101_0 与 302_0）
        if tag.startswith("l1_"):
            assert len(spec.facet_cells) == 2
            assert any("101_0" in fc for fc in spec.facet_cells)
            assert any("302_0" in fc for fc in spec.facet_cells)
            # flag_overlay 在 10:00:02 -> 10:05:01 (>30s 断档) 之间应插入 null 断开不拉飞线
            flag_series = [s for s in spec.series if s.channel_role == "flag_overlay"]
            assert flag_series and any(any(p[1] is None for p in fs.data) for fs in flag_series)


def test_v41_joint_shared_y_axis_and_group_metric_compare_chart() -> None:
    from srs_agent.reporting.chart_html import render_chart_html
    from srs_agent.reporting.chart_spec import (
        build_joint_group_metric_compare_chart_spec,
        build_joint_timeseries_chart_spec,
    )

    # 1. Disjoint Y ranges across Arm A (1.0..2.0) and Arm B (5.0..7.0) must align to exact same Y-axis min/max
    spec = build_joint_timeseries_chart_spec(
        artifact_id="art_y_align",
        title="AMBR=1000 L1 赋形增益 (instBfSinrGain[0..1])",
        subtitle="A/B 纵轴拉齐测试",
        dataset_labels={"arm_a": "基线组A", "arm_b": "特性组B"},
        facets=[
            {
                "facet_label": "基线组A · 小区 101_0 · AMBR 1000",
                "y_axis_name": "BF Gain dB (基线组A)",
                "series": [
                    {"name": "instBfSinrGain[0] (基线组A)", "data": [[1000, 1.0], [2000, 2.0]], "role": "normal"},
                    {"name": "codeUsrSpfFlag (基线组A)", "data": [[1000, 0], [2000, 1]], "role": "flag_overlay"},
                ],
                "mark_lines": [],
            },
            {
                "facet_label": "特性组B · 小区 101_0 · AMBR 1000",
                "y_axis_name": "BF Gain dB (特性组B)",
                "series": [
                    {"name": "instBfSinrGain[0] (特性组B)", "data": [[1000, 5.0], [2000, 7.0]], "role": "normal"},
                    {"name": "codeUsrSpfFlag (特性组B)", "data": [[1000, 1], [2000, 1]], "role": "flag_overlay"},
                ],
                "mark_lines": [],
            },
        ],
    )
    assert len(spec.y_axes) == 2
    assert spec.y_axes[0]["min"] == spec.y_axes[1]["min"]
    assert spec.y_axes[0]["max"] == spec.y_axes[1]["max"]
    assert spec.y_axes[0]["min"] <= 1.0 and spec.y_axes[0]["max"] >= 7.0
    assert spec.children_breakdown["shared_y_bounds"] == [spec.y_axes[0]["min"], spec.y_axes[0]["max"]]
    html_ts = render_chart_html(spec)
    assert "ys.min" in html_ts and "ys.max" in html_ts

    # 2. 6th chart: build_joint_group_metric_compare_chart_spec 3-panel cross-group metric change chart
    g_spec = build_joint_group_metric_compare_chart_spec(
        artifact_id="art_ab_cmp",
        ambr_key="1000",
        title="AMBR=1000 同指标跨组变化对比 (基线组A vs 特性组B)",
        subtitle="跨组变化测试",
        label_a="基线组A",
        label_b="特性组B",
        l2_diffs={
            "spectral_efficiency": {"label": "L2 谱效", "a": 20.0, "b": 30.0, "delta": 10.0, "rel_pct": 50.0},
            "srs_weight_ratio_pct": {"label": "SRS权占比", "a": 50.0, "b": 75.0, "delta": 25.0, "rel_pct": 50.0},
            "su_ratio_pct": {"label": "SU占比", "a": 75.0, "b": 80.0, "delta": 5.0, "rel_pct": 6.67},
            "mean_schRank": {"label": "均值schRank", "a": 1.8, "b": 2.9, "delta": 1.1, "rel_pct": 61.1},
            "mean_tb0SchMcs": {"label": "均值tb0SchMcs", "a": 17.0, "b": 21.5, "delta": 4.5, "rel_pct": 26.47},
        },
        l1_diffs={
            "feature_activation_ratio_pct": {"label": "特性生效比例", "a": 25.0, "b": 75.0, "delta": 50.0, "rel_pct": 200.0},
            "mean_usrRsrp": {"label": "均值usrRsrp", "a": -94.0, "b": -93.8, "delta": 0.2, "rel_pct": -0.21},
            "mean_preSinr": {"label": "均值preSinr", "a": 11.0, "b": 12.2, "delta": 1.2, "rel_pct": 10.91},
            "mean_cheReliaRho_0_norm": {"label": "cheReliaRho[0]/32767", "a": 0.70, "b": 0.85, "delta": 0.15, "rel_pct": 21.43},
            "mean_instBfSinrGain_0": {"label": "instBfSinrGain[0]", "a": 2.5, "b": 5.25, "delta": 2.75, "rel_pct": 110.0},
        },
    )
    cb = g_spec.children_breakdown
    assert cb["mode"] == "joint_group_compare"
    assert len(cb["delta_items"]) == 10
    assert len(cb["ratio_items"]) >= 4
    assert len(cb["perf_items"]) >= 5
    # Verify dBm metric uses dB delta label instead of misleading negative-%
    rsrp_item = next(x for x in cb["delta_items"] if x["key"] == "mean_usrRsrp")
    assert rsrp_item["bar_unit"] == "dB" and rsrp_item["bar_label"] == "+0.20dB"
    html_g = render_chart_html(g_spec)
    assert "joint_group_compare" in html_g and "620px" in html_g


def test_v42_per_ambr_feature_activation_no_null_dilution_and_unmatched_declaration(tmp_path: Path) -> None:
    """V-42 回归：复现“每个ambr的生效比例怎么样”三大实测缺陷并验证全链路修复：
    1) 意图硬锁 FEATURE_AUDIT（即使 live LLM 试图改判为 AB_COMPARISON / METRIC_OBSERVE），回答主体聚焦生效比例而非谱效/权值占比；
    2) 生效比例按非空有效样本 ON/(ON+OFF+OTHER) 计算，绝不被 NULL 稀释；全 NULL 返回 None 并标注全空而非 0%；
    3) 7 个在 SRS 中无匹配样本的 AMBR 全量列出且显式声明“无 SRS 匹配样本”，绝不静默丢弃或截断。
    """
    from srs_agent.agent.graph import SRSOrchestrator
    from srs_agent.agent.intent_router import parse_intent_two_stage
    from srs_agent.config import load_settings
    from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
    from srs_agent.data.etl_srs import ingest_dataset
    from srs_agent.reporting.chart_html import render_chart_html
    from srs_agent.schemas import ChartSpec, PrimaryIntent, SessionDatasetMount
    from srs_agent.tools.registry import ToolRuntime

    # 构造 10 个 AMBR：
    # - AMBR=100 (CRNTI 1001): 10 行 SRS -> 2 ON, 2 OFF, 6 NULL -> 非空主口径=50.0%（绝非被NULL稀释的20.0%！）
    # - AMBR=200 (CRNTI 2001): 4 行 SRS -> 全 NULL -> 非空主口径=None（标志位全空，绝非 0%！）
    # - AMBR=300 (CRNTI 3001): 4 行 SRS -> 3 ON, 1 OFF, 0 NULL -> 非空主口径=75.0%
    # - AMBR=401..407 (CRNTI 4010..4070): 7 个 AMBR 在 SRS 中无任何匹配样本
    l2_lines = [
        "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs",
        "2026/05/26,10:00:01,100,5,101,100,1001,0x0,DRB,1000,50,SRS,SU,2,2,18,18",
        "2026/05/26,10:00:02,120,6,101,200,2001,0x0,DRB,1000,50,SRS,SU,2,2,18,18",
        "2026/05/26,10:00:03,140,7,101,300,3001,0x0,DRB,1000,50,SRS,SU,2,2,18,18",
    ]
    for idx, ambr_v in enumerate(range(401, 408), start=1):
        l2_lines.append(
            f"2026/05/26,10:00:{10 + idx:02d},{200 + idx * 20},{10 + idx},101,{ambr_v},{ambr_v * 10},0x0,DRB,1000,50,PMI,SU,2,2,16,16"
        )

    l1_lines = [
        "uwDate,uwTime,frmNum,slotNum,logicCellId,crnti,bwpId,bwpReConfigFlag,resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb",
        # AMBR=100: 2 ON, 2 OFF, 6 NULL
        "2026/05/26,10:00:01,5,0,101,1001,0,0,0,1,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,1,101,1001,0,0,0,1,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,2,101,1001,0,0,0,0,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,3,101,1001,0,0,0,0,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,4,101,1001,0,0,0,,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,5,101,1001,0,0,0,,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,6,101,1001,0,0,0,,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,7,101,1001,0,0,0,,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,8,101,1001,0,0,0,,-95.0,10.0,-115.0",
        "2026/05/26,10:00:01,5,9,101,1001,0,0,0,,-95.0,10.0,-115.0",
        # AMBR=200: 4 NULL (全空)
        "2026/05/26,10:00:02,6,0,101,2001,0,0,0,,-94.0,11.0,-115.0",
        "2026/05/26,10:00:02,6,1,101,2001,0,0,0,,-94.0,11.0,-115.0",
        "2026/05/26,10:00:02,6,2,101,2001,0,0,0,,-94.0,11.0,-115.0",
        "2026/05/26,10:00:02,6,3,101,2001,0,0,0,,-94.0,11.0,-115.0",
        # AMBR=300: 3 ON, 1 OFF, 0 NULL
        "2026/05/26,10:00:03,7,0,101,3001,0,0,0,1,-93.0,12.0,-114.0",
        "2026/05/26,10:00:03,7,1,101,3001,0,0,0,1,-93.0,12.0,-114.0",
        "2026/05/26,10:00:03,7,2,101,3001,0,0,0,1,-93.0,12.0,-114.0",
        "2026/05/26,10:00:03,7,3,101,3001,0,0,0,0,-93.0,12.0,-114.0",
    ]

    l1_csv = tmp_path / "l1_v42.csv"
    l2_csv = tmp_path / "l2_v42.csv"
    l1_csv.write_text("\n".join(l1_lines), encoding="utf-8")
    l2_csv.write_text("\n".join(l2_lines), encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws_v42")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_v42", display_name="V42实测组")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)
    ds_refreshed = rt.db.get_dataset(ds.dataset_id)
    assert ds_refreshed is not None

    sess = rt.db.create_session("V42 AMBR生效比例实测")
    mount = SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE", display_label="V42实测组")
    rt.db.mount_dataset(mount)

    # 1. 即使 live LLM 试图将“每个ambr的生效比例怎么样”错误改判为 METRIC_OBSERVE 或 AB_COMPARISON，硬护栏必须锁定 FEATURE_AUDIT
    class _MisbehavingLLM:
        is_live = True

        def __init__(self, bad_intent: str) -> None:
            self.bad_intent = bad_intent

        def chat_json(self, **kwargs):
            return {"primary_intent": self.bad_intent, "confidence": 0.99}

    orch = SRSOrchestrator(rt, llm_client=None)
    for q_test, bad_i in (
        ("每个ambr的生效比例怎么样", "METRIC_OBSERVE"),
        ("每个ambr的生效比例怎么样", "AB_COMPARISON"),
        ("对比每个ambr的生效比例", "AB_COMPARISON"),
    ):
        parsed = parse_intent_two_stage(
            q_test,
            datasets=[ds_refreshed],
            mounts=[mount],
            playbooks=orch.playbooks,
            llm_client=_MisbehavingLLM(bad_i),  # type: ignore[arg-type]
            catalog=rt.catalog,
        )
        assert parsed.primary_intent == PrimaryIntent.FEATURE_AUDIT
        assert parsed.matched_playbook_id == "cross_layer_l1_l2_v1"
        assert parsed.guardrail_override_reason
        if q_test == "对比每个ambr的生效比例":
            assert "ambr_feature_audit_lock" in parsed.guardrail_override_reason

    # 2. 端到端执行 Orchestrator：验证零幻觉 CONCLUSIVE、非空口径无 NULL 稀释、7 个无匹配 AMBR 显式声明与专向柱状图
    turn = orch.run_turn(session_id=sess.session_id, question="每个ambr的生效比例怎么样")
    assert turn["status"] == "COMPLETED", turn
    assert turn["intent"]["primary_intent"] == "FEATURE_AUDIT"
    assert turn["report"]["output_mode"] == "CONCLUSIVE", turn["report"]

    joint_arts = [a for a in turn["artifacts"] if a["evidence_type"] == "joint_l1_l2_analysis"]
    assert len(joint_arts) == 1
    joint_rec = rt.load_artifact(joint_arts[0]["artifact_id"])
    assert joint_rec is not None
    sd = joint_rec.summary_dict
    assert sd["focus_mode"] == "feature_activation"

    l1_map = sd["datasets"][ds.dataset_id]["l1_summary"]
    # AMBR=100：2 ON / 4 非空 = 50.0%（绝非被 6 条 NULL 稀释后的 20.0%！）
    assert l1_map["100"]["feature_activation_ratio_pct"] == 50.0
    assert l1_map["100"]["feature_activation_ratio_incl_null_pct"] == 20.0
    assert l1_map["100"]["feature_null_cnt"] == 6
    assert l1_map["100"]["feature_null_ratio_pct"] == 60.0
    assert l1_map["100"]["l1_match_status"] == "matched_with_flag"
    # AMBR=200：全 NULL -> None，严禁报 0%
    assert l1_map["200"]["feature_activation_ratio_pct"] is None
    assert l1_map["200"]["l1_match_status"] == "matched_flag_all_null"
    # AMBR=300：75.0%
    assert l1_map["300"]["feature_activation_ratio_pct"] == 75.0
    # 7 个无 SRS 匹配 AMBR (401..407)
    cov = sd["datasets"][ds.dataset_id]["l1_coverage_audit"]
    assert cov["total_ambr_count"] == 10
    assert cov["matched_with_flag_count"] == 2
    assert cov["flag_all_null_count"] == 1
    assert cov["no_srs_match_count"] == 7
    assert cov["no_srs_match_ambrs"] == [str(x) for x in range(401, 408)]

    ans = turn["report"]["direct_answer"]
    assert "非空有效样本生效比例" in ans
    assert "L2 537 调度" not in ans  # 主体聚焦生效比例，未被谱效/权值占比劫持
    assert "50%" in ans or "50.0%" in ans
    assert "75%" in ans or "75.0%" in ans
    assert "标志位全空" in ans
    assert "无 SRS 匹配样本" in ans
    for ak_nm in range(401, 408):
        assert f"AMBR={ak_nm}" in ans

    # 专向柱状图覆盖全部 10 个 AMBR 并可离线渲染
    bar_arts = [a for a in turn["artifacts"] if a["evidence_type"] == "bar_chart"]
    assert len(bar_arts) == 1
    bar_rec = rt.load_artifact(bar_arts[0]["artifact_id"])
    assert bar_rec is not None
    assert bar_rec.summary_dict["chart_tag"] == "ambr_feature_activation"
    raw_spec = rt.load_chart_spec(bar_arts[0]["artifact_id"])
    assert raw_spec is not None
    spec = ChartSpec.model_validate(raw_spec)
    assert spec.children_breakdown["mode"] == "joint_ambr_activation"
    assert len(spec.children_breakdown["items"]) == 10
    html_act = render_chart_html(spec)
    assert "joint_ambr_activation" in html_act and "520px" in html_act


def test_v44_single_dataset_t1_t2_t3_t4_and_catalog_links(tmp_path: Path) -> None:
    """V-44 端到端回归测试：覆盖单份数据问答 T1~T4 修复 + 外部 Code Agent v1.yaml 消费闭环。
    - T1：分小区 P50/P95/标准差/同小区内一阶抖动率（消除跨小区交错伪抖动）；
    - T2：同小区 160ms 物理冷却窗聚类（震荡 18->74->20->58 合并为 1 次持续阶跃事件 + 尖峰回落合并为 1 次孤立毛刺，双口径计次）；
    - T3：多层非物理列过滤（tlv6_dup5_len/bfUpdataTime/chipUeId/resetCnt/单调时钟列绝不入伴随因果链，真实物理列 kFactor/dbgAgcGain 保留，crnti 原始 ID 脱敏）；
    - T4：双指标分小区联动 + 2 面板同步同轴图 + 离线第一性原理 & 受控 LLM 无线物理解读 + 动态 scale/CODE_VERIFIED 识别。
    """
    from srs_agent.agent.graph import SRSOrchestrator
    from srs_agent.config import load_settings
    from srs_agent.data.etl_srs import ingest_dataset
    from srs_agent.knowledge.catalog import KnowledgeCatalog
    from srs_agent.knowledge.store import HybridKnowledgeStore
    from srs_agent.schemas import SessionDatasetMount
    from srs_agent.tools.registry import ToolRuntime

    repo_root = Path(__file__).resolve().parents[1]

    csv_p = tmp_path / "NR_SRS_v44_t1234.csv"
    header = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,taValue,srsMaxTmDelay,usrRsrp,srsUeNiDb,preSinr,bwpId,bwpReConfigFlag,"
        "freqUserRbNum,resourceId,symIdx,kFactor,dbgAgcGain,"
        "tlv6_dup5_len,bfUpdataTime,chipUeId,resetCnt,weirdMonoClock"
    )
    lines = [header]
    tti = 1000
    # 01:34:40 ~ 01:34:59：40 帧（每 2 帧=1 秒，保证时间与帧对齐清晰）
    # 小区 101_1：
    #   - idx=0..9:  平台 ta=18, srsMaxTmDelay=22, kFactor=12, dbgAgcGain=40
    #   - idx=10:    单点孤立尖峰 ta=90 -> idx=11 回落 ta=18（相邻 1 帧=10ms -> 应聚类为 1 次孤立毛刺事件）
    #   - idx=12..25: 平台 ta=18, srsMaxTmDelay=22..30 缓升
    #   - idx=26 (01:34:56, SFN 151): 平台突破 ta=74，随后 10ms~30ms 快速震荡 74->20->58->60（应聚类为 1 次持续阶跃事件），
    #     同时 kFactor 骤降 12->2、dbgAgcGain 跳变 40->68、srsMaxTmDelay 同步抬升至 85
    #   - 非物理噪声列 tlv6_dup5_len / bfUpdataTime / chipUeId / resetCnt / weirdMonoClock 故意在 idx=26 剧烈跳变或单调递增
    # 小区 302_2：全程平稳 ta=16, srsMaxTmDelay=20（用于验证 T1 分小区零抖动 + T4 多小区分化）
    for idx in range(40):
        frm = 125 + idx
        if idx < 26:
            sec = 40 + (idx * 15) // 26
            ms = (idx * 10) % 1000
        else:
            # 01:34:56 起每帧 10ms（SFN 151 起真实 100ms 快速震荡）
            off_ms = (idx - 26) * 10
            sec = 56 + off_ms // 1000
            ms = off_ms % 1000
        wt = f"01:34:{sec:02d}.{ms:03d}"

        if idx == 10:
            ta_101 = 90
        elif idx < 26:
            ta_101 = 18
        elif idx in (26, 27, 28):
            ta_101 = 74
        elif idx in (29, 30, 31):
            ta_101 = 20
        else:
            ta_101 = 58

        ds_101 = 22 + (idx // 3) if idx < 26 else 85
        kf_101 = 12.0 if idx < 26 else 2.0
        agc_101 = 40.0 if idx < 26 else 68.0
        rsrp_101 = -88.0 if idx < 26 else -98.0
        sinr_101 = 18.0 if idx < 26 else 7.0
        # 故意在 idx=26 让非物理列剧烈变化，检验 T3 过滤器能否 100% 拦下！
        tlv_len = 128 if idx < 26 else 512
        bf_tm = 10000 + idx * 50
        chip_id = 301 if idx < 26 else 999
        rst_cnt = 1 if idx < 26 else 99
        mono_clk = 5000 + idx * 17
        crnti_101 = 45219 if idx < 26 else 45219

        lines.append(
            f"{tti},2026/10/11,{wt},1,0,{frm},6,0,{crnti_101},101,2,{ta_101},{ds_101},{rsrp_101},-118.0,{sinr_101},0,0,272,0,0,"
            f"{kf_101},{agc_101},{tlv_len},{bf_tm},{chip_id},{rst_cnt},{mono_clk}"
        )
        tti += 1
        lines.append(
            f"{tti},2026/10/11,{wt},2,0,{frm},6,0,45219,302,2,16,20,-84.0,-118.0,22.0,0,0,272,0,0,"
            f"12.0,40.0,128,{bf_tm},302,1,{mono_clk}"
        )
        tti += 1

    csv_p.write_text("\n".join(lines) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_v44", display_name="V44单份实测")
    sess = rt.db.create_session("V-44单份数据四问回归")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)

    # ---------- T1: 分小区 P50/P95 & 同小区内一阶抖动率 ----------
    r1 = orch.run_turn(session_id=sess.session_id, question="这份数据是udt，他的ta在各个小区的变化是怎样？")
    assert r1["status"] == "COMPLETED"
    assert r1["report"]["output_mode"] == "CONCLUSIVE"
    stats_art = next(a for a in r1["artifacts"] if a["evidence_type"] == "stats_summary")
    stats_sd = rt.load_artifact(stats_art["artifact_id"]).summary_dict
    by_cell_ta = stats_sd["metrics"]["taValue"]["by_cell"]
    assert "101_1" in by_cell_ta and "302_2" in by_cell_ta
    assert by_cell_ta["302_2"]["p50"] == 16.0 and by_cell_ta["302_2"]["p95"] == 16.0
    assert by_cell_ta["101_1"]["p95"] >= 60.0

    prof_art = next(a for a in r1["artifacts"] if a["evidence_type"] == "series_profile")
    prof_sd = rt.load_artifact(prof_art["artifact_id"]).summary_dict
    assert prof_sd["profiles"]["taValue"]["by_cell"]["302_2"]["jitter_mean_abs_diff"] == 0.0
    ans1 = r1["report"]["direct_answer"]
    assert "101_1" in ans1 and "302_2" in ans1 and "P50=" in ans1 and "P95=" in ans1
    assert "usrRsrp" not in ans1

    # ---------- T2: 01:34内物理冷却窗事件聚类与双口径计次 ----------
    r2 = orch.run_turn(session_id=sess.session_id, question="01:34内有几次变化，在什么时候")
    assert r2["status"] == "COMPLETED"
    assert r2["report"]["output_mode"] == "CONCLUSIVE"
    cp_art = next(a for a in r2["artifacts"] if a["evidence_type"] == "changepoint_scan")
    cp_sd = rt.load_artifact(cp_art["artifact_id"]).summary_dict["changepoint_scan"]
    assert cp_sd["total_detected_changepoints"] >= 4  # 尖峰2跳 + 01:34:56震荡多跳
    assert cp_sd["event_cluster_count"] == 2  # 精确聚类为 2 次独立事件（1 次孤立毛刺 + 1 次持续阶跃）
    assert cp_sd["isolated_spike_episode_count"] == 1
    assert cp_sd["sustained_step_episode_count"] == 1
    assert cp_sd["cell_episode_counts"]["101_1"]["total_episodes"] == 2
    assert cp_sd["cell_episode_counts"]["302_2"]["total_episodes"] == 0
    ans2 = r2["report"]["direct_answer"]
    assert "独立突变事件" in ans2 and "2 次" in ans2 and "SFN 151" in ans2

    # ---------- T3: 多层非物理列过滤 + crnti 原始 ID 脱敏 + 物理列保留 ----------
    r3 = orch.run_turn(
        session_id=sess.session_id,
        question="01:34:56 SFN 151这次突变有什么关联指标一起变化了吗，能说明什么问题",
    )
    assert r3["status"] == "COMPLETED"
    assert r3["intent"]["primary_intent"] == "METRIC_COUPLING"
    assert r3["report"]["output_mode"] == "CONCLUSIVE"
    coup3_art = next(a for a in r3["artifacts"] if a["evidence_type"] == "metric_coupling")
    coup3 = rt.load_artifact(coup3_art["artifact_id"]).summary_dict["coupling"]
    co_names3 = {x["metric"] for x in coup3["co_moving_metrics"]}
    all_scan_names3 = co_names3 | {x["metric"] for x in coup3["stable_reference_metrics"]}
    for forbidden in ("tlv6_dup5_len", "bfUpdataTime", "chipUeId", "resetCnt", "weirdMonoClock"):
        assert forbidden not in all_scan_names3, f"{forbidden} 不应进入伴随扫描结果"
        assert forbidden not in r3["report"]["direct_answer"]
    assert "kFactor" in co_names3 or "dbgAgcGain" in co_names3
    # 验证 crnti 原始 ID 已脱敏
    crnti_flips = [d for d in coup3.get("discrete_flips") or [] if d.get("metric") == "crnti"]
    assert crnti_flips and crnti_flips[0]["pre_mode"] == "[REDACTED_ID]"
    assert crnti_flips[0]["identity_redacted"] is True
    assert "45219" not in r3["report"]["direct_answer"]

    # ---------- T4: 双指标分小区联动 + 2 面板同步图 + 无线物理解读（离线 + 受控 LLM） ----------
    q4 = "ta测量的是首径，srsMaxTmDelay测量的是末径位置，他俩的变化趋势能说明什么？"
    r4 = orch.run_turn(session_id=sess.session_id, question=q4)
    assert r4["status"] == "COMPLETED"
    assert r4["intent"]["primary_intent"] == "METRIC_COUPLING"
    assert r4["report"]["output_mode"] == "CONCLUSIVE"
    coup4_art = next(a for a in r4["artifacts"] if a["evidence_type"] == "metric_coupling")
    coup4 = rt.load_artifact(coup4_art["artifact_id"]).summary_dict["coupling"]
    assert coup4["mode"] == "pairwise_coupling"
    assert "101_1" in coup4["per_cell"] and "302_2" in coup4["per_cell"]
    assert coup4["first_principle_clues"], "应产出第一性原理无线物理解读线索"
    # 必须产出 2 面板同步 causal_coupling 图表（同时展示 taValue 与 srsMaxTmDelay）
    chart4_arts = [a for a in r4["artifacts"] if a["evidence_type"] == "scatter_chart"]
    assert len(chart4_arts) == 1
    chart4_rec = rt.load_artifact(chart4_arts[0]["artifact_id"])
    assert chart4_rec.summary_dict.get("chart_mode") == "causal_coupling"
    assert chart4_rec.summary_dict.get("panel_count") == 2
    assert {chart4_rec.summary_dict.get("primary_metric"), *(chart4_rec.summary_dict.get("coupled_metrics") or [])} == {
        "taValue",
        "srsMaxTmDelay",
    }
    # 离线确定性报告应包含现场定义、分小区对照、无线物理解读与默认 scale=null code_handoff
    ans4 = r4["report"]["direct_answer"]
    assert "首径" in ans4 and "末径" in ans4
    assert "101_1" in ans4 and "302_2" in ans4
    assert "多径" in ans4 or "时延" in ans4
    assert r4["report"]["code_handoff_payload"] is not None

    # 验证受控 LLM 无线物理解读（含 {{claim:cX}} 接受路径）
    class _PairwiseLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            if "意图路由器" in system_prompt:
                return {"primary_intent": "METRIC_COUPLING", "confidence": 0.95}
            payload = json.loads(user_prompt)
            c_rho = payload["overall"]["claims"]["spearman_rho"]
            assert payload["user_field_definition"] and "首径" in payload["user_field_definition"]
            return {
                "report_markdown": (
                    "**一、字段物理语义与分析前提**\n"
                    "- 优先采信现场定义：`taValue` 表征首径位置，`srsMaxTmDelay` 表征末径位置；当前字典尚未补齐定点换算系数。\n\n"
                    "**二、全局及分小区定量趋势对照**\n"
                    f"- 全局秩相关为 {{{{claim:{c_rho}}}}}，多小区呈现明显路径分化。\n\n"
                    "**三、无线物理层综合解读**\n"
                    "- 首径与末径协同抬升且相对跨度扩大，符合终端拉远过程中由 LOS 向多径散射 NLOS 演化的物理特征。"
                )
            }

    orch_live = SRSOrchestrator(rt, llm_client=_PairwiseLLM())  # type: ignore[arg-type]
    r4_live = orch_live.run_turn(session_id=sess.session_id, question=q4)
    assert r4_live["report"]["output_mode"] == "CONCLUSIVE"
    assert r4_live.get("metadata", {}).get("llm_synthesis_used") is True
    assert "LOS" in r4_live["report"]["direct_answer"]

    # ---------- 5 处外部 Code Agent v1.yaml 消费闭环（CODE_VERIFIED + scale 动态判定 + BF_GAIN + NON_PHYSICAL_METADATA） ----------
    import shutil
    import yaml

    kb_copy = tmp_path / "kb_custom"
    shutil.copytree(repo_root / "knowledge_assets", kb_copy)
    v1_path = kb_copy / "field_catalog" / "l1_srs" / "v1.yaml"
    v1_doc = yaml.safe_load(v1_path.read_text(encoding="utf-8"))
    for fname in ("taValue", "srsMaxTmDelay"):
        if fname in v1_doc["fields"]:
            v1_doc["fields"][fname]["status"] = "CODE_VERIFIED"
            v1_doc["fields"][fname]["scale"] = "0.5208us"
            v1_doc["fields"][fname]["unit"] = "raw(0.5208us)"
    v1_doc["fields"]["customBfMetric"] = {
        "zh_name": "自定义波束赋形增益",
        "physical_role": "BF_GAIN",
        "dtype": "float32",
        "status": "CODE_VERIFIED",
        "scale": "0.1dB",
        "unit": "dB",
        "aliases": ["自定义BF增益"],
        "notes": "Code Agent 源码核实波束赋形增益。",
    }
    v1_doc["fields"]["customMetaCol"] = {
        "zh_name": "自定义协议头元字段",
        "physical_role": "IDENTITY",
        "dtype": "uint32",
        "status": "CODE_VERIFIED",
        "scale": None,
        "notes": "[NON_PHYSICAL_METADATA] 仅协议打包调试用。",
    }
    v1_path.write_text(yaml.safe_dump(v1_doc, allow_unicode=True, sort_keys=False), encoding="utf-8")

    cat_custom = KnowledgeCatalog(kb_copy)
    assert cat_custom.is_mapped_field("taValue") is True
    assert cat_custom.is_mapped_field("customBfMetric") is True
    assert cat_custom.is_non_physical_field("customMetaCol") is True
    assert "customBfMetric" in cat_custom.extract_metrics_from_text("帮我看下自定义BF增益的变化")
    ks_custom = HybridKnowledgeStore(cat_custom)
    scale_hits = ks_custom.search("0.5208us", source_types=["l1_srs"], top_k=5)
    assert any(h["doc_id"].endswith(":taValue") or h["doc_id"].endswith(":srsMaxTmDelay") for h in scale_hits)

    # 使用已补齐 scale 的自定义知识库重跑 T4 -> code_handoff_payload 自动不再误触发！
    settings_c = load_settings(workspace_dir=tmp_path / "ws_custom", knowledge_dir=kb_copy)
    rt_c = ToolRuntime(settings_c)
    ds_c, _ = ingest_dataset([str(csv_p)], settings=settings_c, db=rt_c.db, dataset_id="ds_v44_c", display_name="V44自定义字典集")
    sess_c = rt_c.db.create_session("V-44自定义字典验证")
    rt_c.db.mount_dataset(SessionDatasetMount(session_id=sess_c.session_id, dataset_id=ds_c.dataset_id, role_arm="SINGLE"))
    orch_c = SRSOrchestrator(rt_c)
    r4_c = orch_c.run_turn(session_id=sess_c.session_id, question=q4)
    assert r4_c["report"]["output_mode"] == "CONCLUSIVE"
    assert r4_c["report"]["code_handoff_payload"] is None
    assert "已配置定点换算系数" in r4_c["report"]["direct_answer"]


def test_v45_dual_layer_chat_summary_concise_and_verified(tmp_path: Path) -> None:
    """V-45 双层结论契约回归测试：验证全意图分支 chat_summary 简洁、零幻觉核验通过、无破折号且不破坏右侧详尽报告。"""
    import re

    from srs_agent.agent.graph import SRSOrchestrator
    from srs_agent.config import load_settings
    from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
    from srs_agent.data.etl_srs import ingest_dataset
    from srs_agent.schemas import SessionDatasetMount, VerifiedClaim
    from srs_agent.tools.registry import ToolRuntime

    def _assert_chat_summary_contract(
        turn_res: dict,
        *,
        expect_conclusive: bool = True,
        expect_shorter_than_direct: bool = True,
        expect_numbers: bool = True,
    ) -> str:
        rep = turn_res["report"]
        if expect_conclusive:
            assert rep["output_mode"] == "CONCLUSIVE", rep
        cs = rep.get("chat_summary")
        assert isinstance(cs, str) and len(cs.strip()) >= 12, f"chat_summary 缺失或过短: {cs!r}"
        assert "{{claim:" not in cs, f"chat_summary 残留未渲染占位符: {cs}"
        assert "——" not in cs and "—" not in cs, f"chat_summary 不得包含破折号: {cs}"
        assert len(cs) < len(rep["rendered_markdown"]), (
            f"chat_summary ({len(cs)}) 应严格短于 rendered_markdown ({len(rep['rendered_markdown'])})"
        )
        if expect_shorter_than_direct:
            assert len(cs) < len(rep["direct_answer"]), (
                f"chat_summary ({len(cs)}) 应严格短于 direct_answer ({len(rep['direct_answer'])})\n"
                f"CS:\n{cs}\nDA:\n{rep['direct_answer']}"
            )
        if expect_numbers:
            assert re.search(r"\d", cs), f"chat_summary 应包含真实核验数值: {cs}"
        # 独立过 verifier 二次核验（0 违规）
        v_claims = [VerifiedClaim.model_validate(c) for c in rep.get("verified_claims") or []]
        _, v_errs = render_and_verify_direct_answer(cs, v_claims)
        assert v_errs == [], f"chat_summary 未通过零幻觉核验: {v_errs}\nCS:\n{cs}"
        return cs

    # 1) 构造含双小区 TA 突变 + SPF 生效/未生效条件列 + 多指标联动的数据集
    csv_l1 = tmp_path / "NR_SRS_v45.csv"
    header = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,selLayerNum,taValue,srsMaxTmDelay,usrRsrp,srsUeNiDb,preSinr,bwpId,bwpReConfigFlag,"
        "freqUserRbNum,resourceId,symIdx,resourceDtxStatus,srsSpfSwitch,isAiranActInd,codeUsrSpfSw,"
        "codeUsrSpfFlag,kFactor,dbgAgcGain"
    )
    rows = [header]
    tti = 100
    for idx in range(40):
        frm = 120 + idx
        sec = 10 + (idx // 2)
        ms = 0 if idx % 2 == 0 else 500
        wt = f"02:10:{sec:02d}.{ms:03d}"
        ta_101 = 18 if idx < 24 else 74
        ds_101 = 22 if idx < 24 else 82
        rsrp_101 = -88.0 if idx < 24 else -101.0
        sinr_101 = 17.0 if idx < 24 else 4.0
        kf_101 = 12.0 if idx < 24 else 2.5
        agc_101 = 40.0 if idx < 24 else 68.0
        # 前 24 条 SPF ON，后 16 条因 codeUsrSpfSw=0 未生效 OFF
        spf_sw = 1 if idx < 24 else 0
        spf_flag = 1 if idx < 24 else 0
        rows.append(
            f"{tti},2026/10/11,{wt},1,0,{frm},6,0,1001,101,2,2,{ta_101},{ds_101},{rsrp_101},-118.0,{sinr_101},"
            f"0,0,272,0,0,0,1,1,{spf_sw},{spf_flag},{kf_101},{agc_101}"
        )
        tti += 1
        rows.append(
            f"{tti},2026/10/11,{wt},2,0,{frm},6,0,1001,302,2,2,16,20,-84.0,-118.0,22.0,"
            f"0,0,272,0,0,0,1,1,1,1,12.0,40.0"
        )
        tti += 1
    csv_l1.write_text("\n".join(rows) + "\n", encoding="utf-8")

    settings = load_settings(workspace_dir=tmp_path / "ws_v45")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_l1)], settings=settings, db=rt.db, dataset_id="ds_v45", display_name="V45主测试集")
    sess = rt.db.create_session("V-45双层结论测试会话")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)

    # A) METRIC_OBSERVE
    r_obs = orch.run_turn(session_id=sess.session_id, question="taValue在各个小区的变化和分布是怎样？")
    assert r_obs["intent"]["primary_intent"] == "METRIC_OBSERVE"
    cs_obs = _assert_chat_summary_contract(r_obs)
    assert "101_1" in cs_obs and "302_2" in cs_obs and "P50=" in cs_obs

    # B) CHANGEPOINT_SCAN (有突变 + 无突变稳定指标)
    r_cp = orch.run_turn(session_id=sess.session_id, question="taValue在什么时候发生了突变，有几次变化？")
    assert r_cp["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    cs_cp = _assert_chat_summary_contract(r_cp)
    assert "101_1" in cs_cp and ("18" in cs_cp or "74" in cs_cp)

    r_cp_stable = orch.run_turn(session_id=sess.session_id, question="srsUeNiDb在什么时候发生了突变？")
    cs_cp_stable = _assert_chat_summary_contract(r_cp_stable, expect_shorter_than_direct=False)
    assert "平稳" in cs_cp_stable

    # C) ACTIVATION_RATIO (SPF 漏斗与未生效原因)
    r_act = orch.run_turn(session_id=sess.session_id, question="SPF特性的生效比例和未生效原因是什么？")
    assert r_act["intent"]["primary_intent"] == "FEATURE_AUDIT"
    cs_act = _assert_chat_summary_contract(r_act)
    assert "ON" in cs_act and "OFF" in cs_act

    # D) METRIC_COUPLING — 因果深挖 & 双指标配对 + LLM chat_summary 独立核验/回退
    r_causal = orch.run_turn(
        session_id=sess.session_id,
        question="单用户两小区拉远，一个小区TA突变另一小区不变，还有什么指标关键变化，是什么导致了变化？",
    )
    assert r_causal["intent"]["primary_intent"] == "METRIC_COUPLING"
    cs_causal = _assert_chat_summary_contract(r_causal)
    assert "taValue" in cs_causal

    q_pair = "taValue和srsMaxTmDelay的变化趋势能说明什么？"
    r_pair = orch.run_turn(session_id=sess.session_id, question=q_pair)
    assert r_pair["intent"]["primary_intent"] == "METRIC_COUPLING"
    cs_pair = _assert_chat_summary_contract(r_pair)
    assert "taValue" in cs_pair and "srsMaxTmDelay" in cs_pair

    # D2) 受控 LLM 返回合规 report_markdown + 含幻觉裸数字的 chat_summary -> 主报告采纳，chat_summary 自动回退至确定性精简摘要！
    class _BadChatSummaryGoodReportLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            if "意图路由器" in system_prompt:
                return {"primary_intent": "METRIC_COUPLING", "confidence": 0.96}
            payload = json.loads(user_prompt)
            c_rho = payload["overall"]["claims"]["spearman_rho"]
            return {
                "report_markdown": (
                    "**一、字段物理语义与分析前提**\n"
                    "- `taValue` 刻画上行定时提前量与首径传播时延位置，`srsMaxTmDelay` 刻画最大多径时延扩展末径位置；当前字段字典尚未补齐定点换算系数，以下仅基于原始量纲做趋势与相关性分析。\n\n"
                    "**二、全局及分小区定量趋势对照**\n"
                    f"- 全局秩相关为 {{{{claim:{c_rho}}}}}，呈现显著正相关；小区 101_1 随拉远过程同步抬升，而小区 302_2 全程保持平稳，多小区趋势分化明显。\n\n"
                    "**三、无线物理层综合解读与工程排查建议**\n"
                    "- 首径与末径同步抬升说明拉远过程中直达径后移且多径散射扩展加剧，建议结合右侧双面板同轴趋势图与覆盖门限进一步定因。"
                ),
                "chat_summary": f"**联动结论**：相关系数 {{{{claim:{c_rho}}}}}，臆造物理距离偏移 888.88 米。",
            }

    orch_bad_cs = SRSOrchestrator(rt, llm_client=_BadChatSummaryGoodReportLLM())  # type: ignore[arg-type]
    r_pair_fb = orch_bad_cs.run_turn(session_id=sess.session_id, question=q_pair)
    assert r_pair_fb.get("metadata", {}).get("llm_synthesis_used") is True
    cs_fb = _assert_chat_summary_contract(r_pair_fb)
    assert "888.88" not in cs_fb

    # D3) 受控 LLM 返回合规 report_markdown + 合规精简 chat_summary -> 两者同步采纳
    class _GoodDualLayerLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict:
            if "意图路由器" in system_prompt:
                return {"primary_intent": "METRIC_COUPLING", "confidence": 0.96}
            payload = json.loads(user_prompt)
            c_rho = payload["overall"]["claims"]["spearman_rho"]
            return {
                "report_markdown": (
                    "**一、字段物理语义与分析前提**\n"
                    "- `taValue` 与 `srsMaxTmDelay` 分别刻画首径定时与最大多径时延。\n\n"
                    "**二、全局及分小区定量趋势对照**\n"
                    f"- 全局秩相关为 {{{{claim:{c_rho}}}}}，小区 101_1 同步拉升而小区 302_2 平稳。\n\n"
                    "**三、无线物理层综合解读**\n"
                    "- 首径与末径同步抬升说明终端拉远过程中由强直视径转向多径散射主导。"
                ),
                "chat_summary": (
                    f"**双指标联动精简结论**：\n"
                    f"- 全局 Spearman ρ={{{{claim:{c_rho}}}}}，呈现显著正相关\n"
                    "- 拉远过程引发多径扩展加剧，分小区明细见右侧报告"
                ),
            }

    orch_good_cs = SRSOrchestrator(rt, llm_client=_GoodDualLayerLLM())  # type: ignore[arg-type]
    r_pair_ok = orch_good_cs.run_turn(session_id=sess.session_id, question=q_pair)
    assert r_pair_ok.get("metadata", {}).get("llm_synthesis_used") is True
    cs_ok = _assert_chat_summary_contract(r_pair_ok)
    assert "双指标联动精简结论" in cs_ok

    # E) DATA_AUDIT & SESSION_CONTROL & EXPLORATORY_OR_OOS
    r_audit = orch.run_turn(session_id=sess.session_id, question="盘点当前数据集的数据量、字段清单和数据质量")
    assert r_audit["intent"]["primary_intent"] == "DATA_AUDIT"
    _assert_chat_summary_contract(r_audit, expect_shorter_than_direct=False)

    r_ctrl = orch.run_turn(session_id=sess.session_id, question="把 -32768 设为 usrRsrp 哨兵")
    assert r_ctrl["intent"]["primary_intent"] == "SESSION_CONTROL"
    cs_ctrl = _assert_chat_summary_contract(r_ctrl, expect_shorter_than_direct=False, expect_numbers=False)
    assert "usrRsrp" in cs_ctrl

    r_oos = orch.run_turn(session_id=sess.session_id, question="请帮我排查核心网 AMF 告警和基站光模块硬件故障")
    assert r_oos["intent"]["primary_intent"] == "EXPLORATORY_OR_OOS"
    cs_oos = _assert_chat_summary_contract(
        r_oos,
        expect_conclusive=False,
        expect_shorter_than_direct=False,
        expect_numbers=False,
    )
    assert r_oos["report"]["output_mode"] == "FACT_ONLY_NEED_EXPERT"
    assert "L1 SRS" in cs_oos

    # F) JOINT_L1_L2_ANALYSIS (feature_activation + full single mode)
    l2_csv = tmp_path / "l2_v45.csv"
    l2_lines = [
        "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs",
        "2026/10/11,02:10:10,100,120,101,100,1001,0x0,DRB,1200,50,SRS,SU,2,2,18,18",
        "2026/10/11,02:10:11,120,122,101,100,1001,0x0,DRB,1400,50,SRS,SU,2,2,19,19",
        "2026/10/11,02:10:12,140,124,101,200,2002,0x0,DRB,1000,50,PMI,SU,2,2,16,16",
        "2026/10/11,02:10:13,160,126,101,300,3003,0x0,DRB,1000,50,PMI,SU,2,2,16,16",
    ]
    l2_csv.write_text("\n".join(l2_lines) + "\n", encoding="utf-8")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    sess_j = rt.db.create_session("V-45联合分析会话")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_j.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    r_j_feat = orch.run_turn(session_id=sess_j.session_id, question="每个ambr的生效比例怎么样")
    assert r_j_feat["intent"]["primary_intent"] == "FEATURE_AUDIT"
    cs_j_feat = _assert_chat_summary_contract(r_j_feat)
    assert "AMBR=100" in cs_j_feat

    r_j_full = orch.run_turn(session_id=sess_j.session_id, question="结合537调度日志和L1 SRS做各AMBR联合分析")
    cs_j_full = _assert_chat_summary_contract(r_j_full)
    assert "AMBR=100" in cs_j_full





