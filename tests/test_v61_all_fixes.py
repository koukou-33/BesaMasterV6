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
    cat_data["fields"]["testU8Field"] = {"status": "CODE_VERIFIED", "data_level": "ue", "dtype": "uint8"}
    cat_data["fields"]["testU16Field"] = {"status": "CODE_VERIFIED", "data_level": "ue", "dtype": "uint16"}
    cat_data["fields"]["testU32Field"] = {"status": "CODE_VERIFIED", "data_level": "ue", "dtype": "uint32"}
    cat_data["array_families"]["testU8Arr"] = {"status": "CODE_VERIFIED", "data_level": "antenna", "dtype": "uint8", "length": 2, "storage": "main_flat"}
    cat_data["array_families"]["testU16Arr"] = {"status": "CODE_VERIFIED", "data_level": "antenna", "dtype": "uint16", "length": 2, "storage": "main_flat"}
    cat_data["array_families"]["testU32Arr"] = {"status": "CODE_VERIFIED", "data_level": "antenna", "dtype": "uint32", "length": 2, "storage": "main_flat"}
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
