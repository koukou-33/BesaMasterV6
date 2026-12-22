"""BesaMaster v7.1 Wave 1: 外部基带 CodeAgent 刷新 v1.yaml 后“零改代码”动态消费专项测试套件（CAT-01 ~ CAT-05）。

严格对应 `docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md` §2.1 强制验收项（全链路真实 ETL + DuckDB + ToolRuntime，零 mock 视图）：
- CAT-01 (`test_cat01_code_agent_sentinels_auto_active_and_human_protected`):
  - `CODE_AGENT` 哨兵（`verified: false` + 非空 `code_ref`）在 `v_l1_srs_valid` 与 `v_l1_ue_sounding_round` 自动掩码为 `NULL`（`v_l1_srs_raw` 保留原值）；
  - `apply_field_catalog_patch` 100% 拒绝覆盖或清空既有 `source: HUMAN` 哨兵（如 `taValue=32767`）。
- CAT-02 (`test_cat02_fixed_point_scale_conversion_and_no_double_scaling`):
  - (a) `uint16` Q6 定点列 `scale: 0.015625, unit: us` + 哨兵 `65535`：先置哨兵为 `NULL` 再物理换算 `[640, 1280, 65535] -> [10.0, 20.0, NULL]`，
    `discover_workspace` 输出双口径提示且无 `/ 32767.0` 过期诱导，`skills.py` 与 `SkillRegistry` 零硬编码 `scale=null` 或 `/ 32767.0`；
  - (b) 存量 `cheReliaRho[0..1]`（`scale: 3.051850947599719e-05`）回归：`v_l1_srs_valid` 与 `joint_l1_l2` 均产出 `[0.0, 1.0]` 物理真值，零二次 `/ 32767.0` 缩水。
- CAT-03 (`test_cat03_physical_role_and_data_level_multi_grain_inheritance`):
  - 注入 `FEATURE_SWITCH / data_level: ue`（列 A）与 `FEATURE_FLAG / data_level: resource`（列 B），校验 `catalog.get_field_meta` / `get_field_context`
    精确透出元数据，且 `v_l1_ue_sounding_round` 按轮发去重、`v_l1_srs_resource` 完整保留逐 `resourceId` 明细。
- CAT-04 (`test_cat04_new_dbm_field_guard_and_chinese_metadata`):
  - 注入无名称启发式特征的新功率列（`unit: dBm, linear_power_mean: true, zh_name: "前级基准功率", notes: "【物理口径】..."`），
    校验 `safe_sql` 与 `critic_gate` 拦截 dBm 裸 `AVG()`，`rf_dbm_mean()` 正常执行，且 `catalog.get_field_context` 与伴随扫描直出完整中文语义卡。
- CAT-05 (`test_cat05_code_verified_validator_and_arrays_list_runtime_consumption`):
  - (a) 非法 `CODE_VERIFIED` 补丁（非法 `physical_role` 或缺失 `code_ref`）经 `apply_field_catalog_patch` 100% 校验失败并回滚原文件；
  - (b) 通过 `apply_field_catalog_patch` 原位更新 `array_families.bfDagc`（`sentinels: [65535]`, `scale: 0.25`）且通过 `validate_knowledge_assets`；
  - (c) 真实 ETL 将 `bfDagc[0..3]=[40, 80, 65535, 120]` 折叠入 `v_l1_srs_arrays`，查询 `v_l1_srs_arrays` 与 `array_channel_stats` 验证 `65535 -> NULL` 且 `[40, 80, 120] -> [10.0, 20.0, 30.0]`。
"""

from __future__ import annotations

import csv
import math
import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.knowledge.crystallizer import apply_field_catalog_patch
from srs_agent.knowledge.skills import SKILL_IDS, SkillRegistry
from srs_agent.knowledge.validator import validate_knowledge_assets
from srs_agent.safe_sql import UnsafeSqlError, analyze_and_validate_readonly_sql
from srs_agent.tools.discover_workspace import run_discover_workspace
from srs_agent.tools.drilldown_and_sql import run_safe_sql_tool
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"
SKILLS_PY_PATH = REPO_ROOT / "src" / "srs_agent" / "knowledge" / "skills.py"


def _stage_knowledge_assets(tmp_path: Path, name: str = "knowledge_assets") -> Path:
    dst = tmp_path / name
    shutil.copytree(KNOWLEDGE_DIR, dst)
    return dst


def _make_runtime(work_dir: Path, knowledge_dir: Path) -> ToolRuntime:
    settings = load_settings(
        workspace_dir=work_dir,
        knowledge_dir=knowledge_dir,
        duckdb_threads=2,
        duckdb_memory_limit="512MB",
    )
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    return path


def _ingest_l1_csv(rt: ToolRuntime, csv_path: Path, dataset_id: str) -> str:
    ds, results = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        dataset_id=dataset_id,
        display_name=dataset_id,
        workers=1,
    )
    assert results and all(r.error is None for r in results), f"L1 ETL failed: {results}"
    assert sum(r.valid_flow_rows for r in results) > 0
    return ds.dataset_id


# ---------------------------------------------------------------------------
# CAT-01: CODE_AGENT sentinels auto-active + source=HUMAN strict protection
# ---------------------------------------------------------------------------


def test_cat01_code_agent_sentinels_auto_active_and_human_protected(tmp_path: Path) -> None:
    """CAT-01: CODE_AGENT 哨兵（verified=False + code_ref）在 valid/sounding_round 视图自动生效，
    v_l1_srs_raw 保留原值，且既有 source=HUMAN 哨兵（taValue=32767）严禁被覆盖或清空。
    """
    staged_assets = _stage_knowledge_assets(tmp_path)
    l1_yaml = staged_assets / "field_catalog" / "l1_srs" / "v1.yaml"

    # 确认仓库中存在 UNMAPPED_FIELD 占位列，且 taValue 已有 source=HUMAN 哨兵 32767
    raw_cat = yaml.safe_load(l1_yaml.read_text(encoding="utf-8"))
    target_col = next(
        k
        for k, v in raw_cat["fields"].items()
        if (v or {}).get("status") == "UNMAPPED_FIELD" and "[" not in k
    )
    assert raw_cat["fields"][target_col]["status"] == "UNMAPPED_FIELD"
    assert any(
        s.get("value") == 32767 and s.get("source") == "HUMAN"
        for s in (raw_cat["fields"]["taValue"].get("sentinels") or [])
    )

    # 1) 将 UNMAPPED_FIELD 数值列升级为 CODE_VERIFIED 并写入 CODE_AGENT 哨兵 65535 (verified=False)
    patch_unmapped = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name=target_col,
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "uint16",
            "physical_role": "PROPAGATION_DELAY",
            "data_level": "resource",
            "zh_name": "测试未映射待补全列",
            "unit": "raw",
            "code_ref": "a.c:10",
            "sentinels": [
                {
                    "value": 65535,
                    "kind": "INVALID_INIT",
                    "meaning": "硬件初始无效填充值",
                    "source": "CODE_AGENT",
                    "verified": False,
                    "code_ref": "a.c:10",
                }
            ],
        },
    )
    assert patch_unmapped["ok"] is True, patch_unmapped

    # 2) 同时为会进入 v_l1_ue_sounding_round 的 `preSinr` 追加 CODE_AGENT 哨兵 65535 (verified=False)
    patch_sr_col = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="preSinr",
        actor="CODE_AGENT",
        patch={
            "sentinels": [
                {
                    "value": 65535,
                    "kind": "INVALID_INIT",
                    "meaning": "前置SINR未就绪哨兵",
                    "source": "CODE_AGENT",
                    "verified": False,
                    "code_ref": "a.c:10",
                }
            ]
        },
    )
    assert patch_sr_col["ok"] is True, patch_sr_col
    assert validate_knowledge_assets(staged_assets) == []

    rt = _make_runtime(tmp_path / "ws_cat01", staged_assets)
    sent_map = rt.catalog.get_sentinels_map("l1_srs", trust_code_agent=True)
    assert 65535 in sent_map.get(target_col, [])
    assert 65535 in sent_map.get("preSinr", [])
    assert 32767 in sent_map.get("taValue", [])

    # 3) 真实 ETL 入库含 [12, 24, 65535] 的 L1 SRS CSV（3 个独立轮发）
    csv_path = _write_csv(
        tmp_path / "NR_SRS_cat01.csv",
        headers=[
            "uwTtiCnt1",
            "uwDate",
            "uwTime",
            "logicCellId",
            "l2PhyCellInst",
            "symIdx",
            "frmNum",
            "subFrmNum",
            "slotId",
            "crnti",
            "resourceId",
            "ueLayerNum",
            "usrRsrp",
            "srsUeNiDb",
            "preSinr",
            "taValue",
            target_col,
        ],
        rows=[
            [100, "2026-10-11", "10:00:01", 101, 0, 12, 10, 0, 0, 1001, 0, 2, -88.0, -112.0, 12, 15, 12],
            [200, "2026-10-11", "10:00:02", 101, 0, 12, 20, 0, 0, 1001, 0, 2, -89.0, -112.0, 24, 16, 24],
            [300, "2026-10-11", "10:00:03", 101, 0, 12, 30, 0, 0, 1001, 0, 2, -90.0, -112.0, 65535, 32767, 65535],
        ],
    )
    ds_id = _ingest_l1_csv(rt, csv_path, "ds_cat01")

    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog=rt.catalog) as (con, meta):
        # 确认 CODE_VERIFIED 列不是靠 UNMAPPED 自动启发式，而是直接消费字典哨兵
        assert target_col not in (meta.get("auto_detected_sentinels") or {})

        raw_pos = [r[0] for r in con.execute(f'SELECT "{target_col}" FROM v_l1_srs_raw ORDER BY frmNum').fetchall()]
        valid_pos = [r[0] for r in con.execute(f'SELECT "{target_col}" FROM v_l1_srs_valid ORDER BY frmNum').fetchall()]
        assert raw_pos == [12, 24, 65535]
        assert valid_pos == [12, 24, None]

        raw_sinr = [r[0] for r in con.execute("SELECT preSinr FROM v_l1_srs_raw ORDER BY frmNum").fetchall()]
        valid_sinr = [r[0] for r in con.execute("SELECT preSinr FROM v_l1_srs_valid ORDER BY frmNum").fetchall()]
        sr_sinr = [
            r[0]
            for r in con.execute(
                "SELECT preSinr_round_p50 FROM v_l1_ue_sounding_round ORDER BY frmNum"
            ).fetchall()
        ]
        sr_ta = [
            r[0]
            for r in con.execute("SELECT taValue FROM v_l1_ue_sounding_round ORDER BY frmNum").fetchall()
        ]
        assert raw_sinr == [12.0, 24.0, 65535.0]
        assert valid_sinr == [12.0, 24.0, None]
        assert sr_sinr == [12.0, 24.0, None]
        assert sr_ta == [15.0, 16.0, None]

    # 4) 验证 apply_field_catalog_patch 100% 拒绝覆盖或清空既有 source=HUMAN 哨兵 (taValue=32767)
    before_text = l1_yaml.read_text(encoding="utf-8")

    reject_overwrite = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="taValue",
        actor="CODE_AGENT",
        patch={
            "sentinels": [
                {
                    "value": 32767,
                    "kind": "INVALID_INIT",
                    "meaning": "试图覆盖人工哨兵",
                    "source": "CODE_AGENT",
                    "verified": False,
                    "code_ref": "ta.c:99",
                }
            ]
        },
    )
    assert reject_overwrite["ok"] is False
    assert "HUMAN" in reject_overwrite.get("error", "")

    reject_clear_empty = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="taValue",
        actor="CODE_AGENT",
        patch={"sentinels": []},
    )
    assert reject_clear_empty["ok"] is False
    assert "HUMAN" in reject_clear_empty.get("error", "")

    reject_clear_none = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="taValue",
        actor="CODE_AGENT",
        patch={"sentinels": None},
    )
    assert reject_clear_none["ok"] is False
    assert "HUMAN" in reject_clear_none.get("error", "")

    # 文件未被篡改，taValue 的 HUMAN 哨兵完好无损
    assert l1_yaml.read_text(encoding="utf-8") == before_text


# ---------------------------------------------------------------------------
# CAT-02: Fixed-point scale conversion + no double scaling on cheReliaRho
# ---------------------------------------------------------------------------


def test_cat02_fixed_point_scale_conversion_and_no_double_scaling(tmp_path: Path) -> None:
    """CAT-02:
    (a) uint16 Q6 定点列 scale=0.015625 + 原始哨兵 65535 先置 NULL 再缩放；
        discover_workspace 输出双口径提示且无 / 32767.0；skills.py 零硬编码 scale=null 或 / 32767.0；
    (b) 存量 cheReliaRho[0..1] (scale=3.05185e-5) 在 v_l1_srs_valid 与 joint_l1_l2 均维持 [0, 1] 真值，零二次缩放。
    """
    staged_assets = _stage_knowledge_assets(tmp_path)

    # (a) 注入 uint16 Q6 定点列 `q6DelayUs`（scale=0.015625 = 1/64, unit="us", raw sentinel=65535）
    patch_res = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="q6DelayUs",
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "uint16",
            "physical_role": "PROPAGATION_DELAY",
            "data_level": "resource",
            "zh_name": "Q6定点路径时延",
            "unit": "us",
            "scale": 0.015625,
            "code_ref": "delay_q6.c:L88",
            "sentinels": [
                {
                    "value": 65535,
                    "kind": "INVALID_INIT",
                    "meaning": "无有效定时径",
                    "source": "CODE_AGENT",
                    "verified": False,
                    "code_ref": "delay_q6.c:L90",
                }
            ],
        },
    )
    assert patch_res["ok"] is True, patch_res
    assert validate_knowledge_assets(staged_assets) == []

    rt = _make_runtime(tmp_path / "ws_cat02", staged_assets)

    # 准备成对 L1 SRS + L2 537 CSV，同时覆盖 (a) q6DelayUs=[640, 1280, 65535] 与 (b) cheReliaRho[0]=16384, [1]=26214
    l1_rows: list[list[Any]] = []
    l2_rows: list[list[Any]] = []
    q6_vals = [640, 1280, 65535]
    for i, q6v in enumerate(q6_vals):
        sec = 10 + i
        l1_rows.append(
            [
                100 + i * 20,
                "2026/05/26",
                f"10:01:{sec:02d}",
                101,
                0,
                12,
                10 + i,
                0,
                0,
                2001,
                0,
                0,
                0,
                0,
                1,
                2,
                -88.0,
                14.0,
                -112.0,
                15,
                q6v,
                16384,  # 16384 / 32767 ≈ 0.500015
                26214,  # 26214 / 32767 ≈ 0.800012
                4.2,
                3.6,
                -88.0,
                -89.0,
                -90.0,
                -91.0,
            ]
        )
        l2_rows.append(
            [
                "2026/05/26",
                f"10:01:{sec:02d}",
                100 + i * 20,
                10 + i,
                101,
                "1000",
                2001,
                "0x0",
                "DRB",
                1600,
                50,
                "SRS",
                "SU",
                2,
                2,
                18,
                18,
            ]
        )

    l1_csv = _write_csv(
        tmp_path / "NR_SRS_cat02.csv",
        headers=[
            "uwTtiCnt1",
            "uwDate",
            "uwTime",
            "logicCellId",
            "l2PhyCellInst",
            "symIdx",
            "frmNum",
            "subFrmNum",
            "slotId",
            "crnti",
            "resourceId",
            "bwpId",
            "bwpReConfigFlag",
            "resourceDtxStatus",
            "codeUsrSpfFlag",
            "ueLayerNum",
            "usrRsrp",
            "preSinr",
            "srsUeNiDb",
            "taValue",
            "q6DelayUs",
            "cheReliaRho[0]",
            "cheReliaRho[1]",
            "instBfSinrGain[0]",
            "instBfSinrGain[1]",
            "portFreqRsrpUser[0]",
            "portFreqRsrpUser[1]",
            "portFreqRsrpUser[2]",
            "portFreqRsrpUser[3]",
        ],
        rows=l1_rows,
    )
    l2_csv = _write_csv(
        tmp_path / "Dest_T537_cat02.csv",
        headers=[
            "uwDate",
            "uwTime",
            "tti",
            "frmNum",
            "logicCellId",
            "ambr",
            "crnti",
            "schErrCode",
            "schType",
            "tb0TbByteLength",
            "allocRbNum",
            "weightTypeDlsch",
            "suOrMuFlag",
            "suRank",
            "schRank",
            "cw0SuMcs",
            "tb0SchMcs",
        ],
        rows=l2_rows,
    )

    ds_id = _ingest_l1_csv(rt, l1_csv, "ds_cat02")
    attach_l2_537_to_dataset([str(l2_csv)], settings=rt.settings, db=rt.db, dataset_id=ds_id, workers=1)

    # 校验 (a) v_l1_srs_valid 先掩码 65535 -> NULL，再缩放 [640, 1280] -> [10.0, 20.0]；raw 保留原整数
    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog=rt.catalog) as (con, _meta):
        raw_q6 = [r[0] for r in con.execute("SELECT q6DelayUs FROM v_l1_srs_raw ORDER BY frmNum").fetchall()]
        valid_q6 = [r[0] for r in con.execute("SELECT q6DelayUs FROM v_l1_srs_valid ORDER BY frmNum").fetchall()]
        assert raw_q6 == [640, 1280, 65535]
        assert valid_q6[2] is None
        assert math.isclose(float(valid_q6[0]), 10.0, rel_tol=1e-6, abs_tol=1e-6)
        assert math.isclose(float(valid_q6[1]), 20.0, rel_tol=1e-6, abs_tol=1e-6)

        # 校验 (b) v_l1_srs_valid 对 cheReliaRho[0..1] 自动缩放到 ~0.5 / ~0.8（严格落在 [0, 1]）
        rho_rows = con.execute(
            'SELECT "cheReliaRho[0]", "cheReliaRho[1]" FROM v_l1_srs_valid ORDER BY frmNum'
        ).fetchall()
        assert len(rho_rows) == 3
        for r0, r1 in rho_rows:
            assert 0.0 <= float(r0) <= 1.0
            assert 0.0 <= float(r1) <= 1.0
            assert math.isclose(float(r0), 16384.0 / 32767.0, abs_tol=1e-3)
            assert math.isclose(float(r1), 26214.0 / 32767.0, abs_tol=1e-3)

    # 校验 discover_workspace 包含双口径原始 vs 物理换算提示，且无任何 '/ 32767.0' 过时诱导
    disc_q6 = run_discover_workspace(rt, dataset_ids=[ds_id], query="q6DelayUs")
    q6_matches = [m for m in disc_q6.summary_dict["matched_columns"] if m["column"] == "q6DelayUs"]
    assert q6_matches, f"q6DelayUs not found in discover_workspace: {disc_q6.summary_dict['matched_columns']}"
    q6_hint_blob = f"{q6_matches[0].get('sql_hint', '')} {q6_matches[0].get('description', '')} {disc_q6.brief_highlights}"
    assert "scale=0.015625" in q6_hint_blob
    assert "v_l1_srs_raw" in q6_hint_blob
    assert "/ 32767.0" not in q6_hint_blob

    disc_rho = run_discover_workspace(rt, dataset_ids=[ds_id], query="cheReliaRho")
    rho_matches = [m for m in disc_rho.summary_dict["matched_columns"] if str(m["column"]).startswith("cheReliaRho")]
    assert rho_matches, "cheReliaRho should be matched in discover_workspace"
    rho_blob = " ".join(
        f"{m.get('sql_hint', '')} {m.get('description', '')}" for m in rho_matches
    ) + " " + disc_rho.brief_highlights
    assert "v_l1_srs_raw" in rho_blob
    assert "/ 32767.0" not in rho_blob

    # 校验 skills.py 源码与全部 6 大 Skill 动态载荷中 ZERO 硬编码 `scale=null` 或 `/ 32767.0`
    skills_src = SKILLS_PY_PATH.read_text(encoding="utf-8")
    assert "scale=null" not in skills_src.lower()
    assert "/ 32767.0" not in skills_src
    assert "/32767.0" not in skills_src

    skill_reg = SkillRegistry(staged_assets)
    for sid in SKILL_IDS:
        skill_payload = skill_reg.load_skill(sid)
        payload_str = str(skill_payload)
        assert "/ 32767.0" not in payload_str, f"skill {sid} contains outdated / 32767.0 hint"
        assert "/32767.0" not in payload_str, f"skill {sid} contains outdated /32767.0 hint"
        anti_bias_str = " ".join(str(x) for x in (skill_payload.get("anti_bias_checklist") or []))
        assert "scale=null" not in anti_bias_str.lower(), f"skill {sid} anti_bias contains hardcoded scale=null"
        if sid in ("ta_causal_graph", "joint_l1_l2_ambr"):
            assert "scale=null" not in payload_str.lower(), f"skill {sid} contains hardcoded scale=null"

    # 校验 (b) joint_l1_l2 工作流对 cheReliaRho[0..1] 严格保持 [0.0, 1.0] 物理真值（零二次 / 32767.0 缩水）
    joint_art = run_stat_tool(
        rt,
        dataset_ids=[ds_id],
        op="domain_workflow",
        params={"workflow": "joint_l1_l2"},
    )
    per_ds = (joint_art.summary_dict.get("datasets") or {}).get(ds_id) or {}
    l1_by_ambr = per_ds.get("l1_summary") or {}
    assert "1000" in l1_by_ambr, f"missing AMBR 1000 in joint_l1_l2 output: {list(l1_by_ambr.keys())}"
    rho0_norm = l1_by_ambr["1000"]["mean_cheReliaRho_0_norm"]
    rho1_norm = l1_by_ambr["1000"]["mean_cheReliaRho_1_norm"]
    assert rho0_norm is not None and rho1_norm is not None
    assert 0.0 <= float(rho0_norm) <= 1.0
    assert 0.0 <= float(rho1_norm) <= 1.0
    # 若发生二次 /32767.0 缩水，值会坍缩到 ~1.5e-5 / ~2.4e-5；这里严格断言接近 0.500 与 0.800
    assert math.isclose(float(rho0_norm), 0.500, abs_tol=0.01), f"double-scaled rho0={rho0_norm}"
    assert math.isclose(float(rho1_norm), 0.800, abs_tol=0.01), f"double-scaled rho1={rho1_norm}"


# ---------------------------------------------------------------------------
# CAT-03: physical_role & data_level multi-grain inheritance
# ---------------------------------------------------------------------------


def test_cat03_physical_role_and_data_level_multi_grain_inheritance(tmp_path: Path) -> None:
    """CAT-03: 注入 Col A (FEATURE_SWITCH, data_level=ue) 与 Col B (FEATURE_FLAG, data_level=resource)，
    校验 catalog.get_field_meta / get_field_context 精确暴露元数据，且 v_l1_ue_sounding_round 按轮发去重、
    v_l1_srs_resource 保留每 resourceId 明细。
    """
    staged_assets = _stage_knowledge_assets(tmp_path)

    res_a = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="cfgDynSwitchA",
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "uint8",
            "physical_role": "FEATURE_SWITCH",
            "data_level": "ue",
            "zh_name": "动态主动配置开关A",
            "unit": "flag",
            "code_ref": "feat_cfg.c:L21",
            "notes": "主动配置参数开关，按 UE 轮发粒度生效。",
        },
    )
    assert res_a["ok"] is True, res_a

    res_b = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="rtPassiveFlagB",
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "uint8",
            "physical_role": "FEATURE_FLAG",
            "data_level": "resource",
            "zh_name": "运行态被动生效标志B",
            "unit": "flag",
            "code_ref": "feat_rt.c:L55",
            "notes": "运行态被动触发标志，逐 resourceId 独立记录。",
        },
    )
    assert res_b["ok"] is True, res_b
    assert validate_knowledge_assets(staged_assets) == []

    rt = _make_runtime(tmp_path / "ws_cat03", staged_assets)

    # 1) 验证 catalog.get_field_meta / get_field_context 精确暴露 physical_role 与 data_level
    meta_a = rt.catalog.get_field_meta("cfgDynSwitchA", "l1_srs")
    meta_b = rt.catalog.get_field_meta("rtPassiveFlagB", "l1_srs")
    assert meta_a is not None and meta_a["physical_role"] == "FEATURE_SWITCH" and meta_a["data_level"] == "ue"
    assert meta_b is not None and meta_b["physical_role"] == "FEATURE_FLAG" and meta_b["data_level"] == "resource"

    ctx_a = rt.catalog.get_field_context("cfgDynSwitchA", "l1_srs")
    ctx_b = rt.catalog.get_field_context("rtPassiveFlagB", "l1_srs")
    assert ctx_a["physical_role"] == "FEATURE_SWITCH"
    assert ctx_a["data_level"] == "ue"
    assert ctx_a["status"] == "CODE_VERIFIED"
    assert ctx_a["zh_name"] == "动态主动配置开关A"

    assert ctx_b["physical_role"] == "FEATURE_FLAG"
    assert ctx_b["data_level"] == "resource"
    assert ctx_b["status"] == "CODE_VERIFIED"
    assert ctx_b["zh_name"] == "运行态被动生效标志B"

    # 2) 真实入库 3 轮发 × 4 resourceId (12 条物理行)：
    #    同轮发内 cfgDynSwitchA 恒定（ue 级），rtPassiveFlagB 与 usrRsrp 随 resourceId=0..3 分裂（resource 级）
    rows: list[list[Any]] = []
    for rnd in range(3):
        frm = 10 + rnd * 10
        sw_val = 1 if rnd < 2 else 0
        for res_id in range(4):
            flag_b = 1 if res_id < 2 else 0
            rsrp = -84.0 if res_id < 2 else -116.0
            rows.append(
                [
                    1000 + rnd * 100 + res_id,
                    "2026-10-11",
                    f"10:02:{10 + rnd:02d}",
                    101,
                    0,
                    12,
                    frm,
                    res_id // 2,
                    res_id % 2,
                    3001,
                    res_id,
                    1,  # 1T4R: 4 resources per sounding round
                    0,
                    64,
                    rsrp,
                    -112.0,
                    12.0 if res_id < 2 else -2.0,
                    18,
                    sw_val,
                    flag_b,
                ]
            )

    csv_path = _write_csv(
        tmp_path / "NR_SRS_cat03.csv",
        headers=[
            "uwTtiCnt1",
            "uwDate",
            "uwTime",
            "logicCellId",
            "l2PhyCellInst",
            "symIdx",
            "frmNum",
            "subFrmNum",
            "slotId",
            "crnti",
            "resourceId",
            "ueLayerNum",
            "bwpId",
            "freqUserRbNum",
            "usrRsrp",
            "srsUeNiDb",
            "preSinr",
            "taValue",
            "cfgDynSwitchA",
            "rtPassiveFlagB",
        ],
        rows=rows,
    )
    ds_id = _ingest_l1_csv(rt, csv_path, "ds_cat03")

    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog=rt.catalog) as (con, _meta):
        # v_l1_ue_sounding_round 严格按轮发去重（3 轮发 = 3 行），并保留跨 resourceId 极差告警
        sr_rows = con.execute(
            """
            SELECT sounding_round_id, active_resource_cnt, usrRsrp_res_spread_db
            FROM v_l1_ue_sounding_round
            ORDER BY sounding_round_id
            """
        ).fetchall()
        assert len(sr_rows) == 3, f"expected 3 deduplicated sounding rounds, got {len(sr_rows)}"
        for _, res_cnt, spread_db in sr_rows:
            assert int(res_cnt) == 4
            assert math.isclose(float(spread_db), 32.0, abs_tol=0.1)

        # v_l1_srs_resource 完整保留 12 行逐 resourceId 明细及 Col A / Col B 原值
        res_rows = con.execute(
            """
            SELECT resourceId, COUNT(*) AS cnt, MIN(rtPassiveFlagB), MAX(rtPassiveFlagB),
                   COUNT(DISTINCT cfgDynSwitchA) AS sw_states
            FROM v_l1_srs_resource
            GROUP BY resourceId
            ORDER BY resourceId
            """
        ).fetchall()
        assert len(res_rows) == 4
        assert sum(int(r[1]) for r in res_rows) == 12
        by_res = {int(r[0]): (int(r[1]), int(r[2]), int(r[3]), int(r[4])) for r in res_rows}
        assert by_res[0][:3] == (3, 1, 1)
        assert by_res[1][:3] == (3, 1, 1)
        assert by_res[2][:3] == (3, 0, 0)
        assert by_res[3][:3] == (3, 0, 0)
        assert all(v[3] == 2 for v in by_res.values())


# ---------------------------------------------------------------------------
# CAT-04: New dBm field guard (safe_sql + critic_gate) & Chinese metadata
# ---------------------------------------------------------------------------


def test_cat04_new_dbm_field_guard_and_chinese_metadata(tmp_path: Path) -> None:
    """CAT-04: 注入新 dBm 功率列（刻意不含 rsrp/ni/pwr/dbm 命名启发词），验证：
    1. safe_sql 依据 v1.yaml unit='dBm' / physical_role='SIGNAL_POWER' 100% 拦截裸 AVG(newCol) 并引导 rf_dbm_mean；
    2. rf_dbm_mean(newCol) 在真实数据上正常执行；
    3. critic_gate 对 dBm 裸 AVG() / 越界功率值触发 INV-2 拦截；
    4. catalog.get_field_context 与 co_moving_causal_scan 精确返回 zh_name、unit 与 notes。
    """
    staged_assets = _stage_knowledge_assets(tmp_path)
    expected_zh = "前级基准功率"
    expected_notes = "【物理口径】前级公共增益基准电平（dBm），严禁对数域直接算术平均。"

    patch_res = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="almnetBaseLvl",
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "float32",
            "physical_role": "SIGNAL_POWER",
            "data_level": "resource",
            "zh_name": expected_zh,
            "unit": "dBm",
            "linear_power_mean": True,
            "code_ref": "rf_fe_base.c:L128",
            "notes": expected_notes,
        },
    )
    assert patch_res["ok"] is True, patch_res
    assert validate_knowledge_assets(staged_assets) == []

    rt = _make_runtime(tmp_path / "ws_cat04", staged_assets)

    # 1) 验证 catalog.get_field_context 精确透出中文标签、单位与物理说明
    ctx = rt.catalog.get_field_context("almnetBaseLvl", "l1_srs")
    assert ctx["zh_name"] == expected_zh
    assert ctx["unit"] == "dBm"
    assert ctx["notes"] == expected_notes
    assert ctx["physical_role"] == "SIGNAL_POWER"
    assert ctx["status"] == "CODE_VERIFIED"

    # 2) 构造真实 L1 SRS CSV，在中段制造 almnetBaseLvl 与 usrRsrp 同步跳变
    rows: list[list[Any]] = []
    for i in range(12):
        sec = 10 + i
        if i < 6:
            rsrp = -85.0 + (i % 2) * 0.2
            base_lvl = -70.0 + (i % 2) * 0.2
        else:
            rsrp = -105.0 - (i % 2) * 0.2
            base_lvl = -90.0 - (i % 2) * 0.2
        rows.append(
            [
                200 + i * 20,
                "2026-10-11",
                f"10:03:{sec:02d}",
                101,
                0,
                12,
                20 + i,
                0,
                0,
                4001,
                0,
                2,
                rsrp,
                -112.0,
                12.0 if i < 6 else -4.0,
                15,
                base_lvl,
            ]
        )

    csv_path = _write_csv(
        tmp_path / "NR_SRS_cat04.csv",
        headers=[
            "uwTtiCnt1",
            "uwDate",
            "uwTime",
            "logicCellId",
            "l2PhyCellInst",
            "symIdx",
            "frmNum",
            "subFrmNum",
            "slotId",
            "crnti",
            "resourceId",
            "ueLayerNum",
            "usrRsrp",
            "srsUeNiDb",
            "preSinr",
            "taValue",
            "almnetBaseLvl",
        ],
        rows=rows,
    )
    ds_id = _ingest_l1_csv(rt, csv_path, "ds_cat04")

    # 3) safe_sql AST 层与 run_safe_sql_tool 层均 100% 拦截对 almnetBaseLvl 的裸 AVG()
    bad_sql = "SELECT AVG(almnetBaseLvl) AS bad_mean FROM v_l1_srs_valid"
    with pytest.raises(UnsafeSqlError, match="rf_dbm_mean"):
        analyze_and_validate_readonly_sql(bad_sql, catalog=rt.catalog)

    with pytest.raises(UnsafeSqlError, match="rf_dbm_mean"):
        run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=bad_sql, purpose="bare_avg_check")

    # 合法线性域功率均值 rf_dbm_mean(almnetBaseLvl) 顺利通过并算出准确 dBm 线性均值
    good_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        sql="SELECT rf_dbm_mean(almnetBaseLvl) AS lin_mean_dbm, rf_p50(almnetBaseLvl) AS p50_dbm FROM v_l1_srs_valid",
        purpose="linear_power_mean_check",
    )
    assert good_art.sample_rows, "expected non-empty result from rf_dbm_mean"
    lin_mean = float(good_art.sample_rows[0]["lin_mean_dbm"])
    # 6 个 ~-70 dBm 与 6 个 ~-90 dBm 的线性功率均值约为 -73.0 dBm（远高于错误算术平均 -80.0 dBm）
    assert -74.0 < lin_mean < -72.0, f"expected linear dBm mean near -73 dBm, got {lin_mean}"

    # 4) 验证 critic_gate 对 dBm 裸 AVG() 与 dBm 越界值触发 INV-2 拦截
    gate_res_bare = evaluate_layer_a_gate(
        {
            "question": "查看前级基准功率均值",
            "effort_tier": "STANDARD",
            "critic_loopback_count": 0,
            "turn_artifacts": [
                {
                    "artifact_id": "art_bad_sql",
                    "tool_name": "run_sql",
                    "evidence_type": "sql_exploration",
                    "summary_dict": {
                        "sql": "SELECT AVG(preStagePwrDbm) AS avg_pwr FROM v_l1_srs_valid",
                        "rows": [{"avg_pwr": -80.0}],
                    },
                    "claimable_metrics": {
                        "$.rows[0].avg_pwr": {
                            "metric_path": "$.rows[0].avg_pwr",
                            "value": -80.0,
                            "unit": "dBm",
                            "sql_or_op_digest": "SELECT AVG(preStagePwrDbm) FROM v_l1_srs_valid",
                        }
                    },
                }
            ],
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_STATS",
                "summary_points": ["前级基准功率算术平均为 -80.0 dBm"],
            },
        }
    )
    assert gate_res_bare["verdict"] != "PASS", gate_res_bare
    assert any("INV-2" in r for r in gate_res_bare["triggered_rules"]), gate_res_bare

    gate_res_oob = evaluate_layer_a_gate(
        {
            "question": "查看前级基准功率均值",
            "effort_tier": "STANDARD",
            "critic_loopback_count": 0,
            "turn_artifacts": [
                {
                    "artifact_id": "art_oob_dbm",
                    "tool_name": "run_sql",
                    "evidence_type": "sql_exploration",
                    "summary_dict": {"rows": [{"almnetBaseLvl": 250.0}]},
                    "claimable_metrics": {
                        "$.rows[0].almnetBaseLvl": {
                            "metric_path": "$.rows[0].almnetBaseLvl",
                            "value": 250.0,
                            "unit": "dBm",
                        }
                    },
                }
            ],
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_STATS",
                "summary_points": ["almnetBaseLvl 为 250.0 dBm"],
            },
        }
    )
    assert gate_res_oob["verdict"] != "PASS", gate_res_oob
    assert any("INV-2" in r for r in gate_res_oob["triggered_rules"]), gate_res_oob

    # 5) 伴随因果扫描回执直接携带新列的中文标签与 dBm 单位
    scan_art = run_stat_tool(
        rt,
        dataset_ids=[ds_id],
        op="co_moving_causal_scan",
        params={"target_col": "usrRsrp", "candidate_cols": ["almnetBaseLvl"]},
    )
    corrs = scan_art.summary_dict.get("correlations") or scan_art.summary_dict.get("rows") or []
    hits = [c for c in corrs if c.get("column") == "almnetBaseLvl"]
    assert hits, f"almnetBaseLvl missing from co_moving_causal_scan results: {corrs}"
    assert hits[0]["zh_name"] == expected_zh
    assert hits[0]["unit"] == "dBm"
    assert hits[0]["physical_role"] == "SIGNAL_POWER"


# ---------------------------------------------------------------------------
# CAT-05: CODE_VERIFIED validator rollback + arrays_list runtime consumption
# ---------------------------------------------------------------------------


def test_cat05_code_verified_validator_and_arrays_list_runtime_consumption(tmp_path: Path) -> None:
    """CAT-05:
    (a) 提交非法 CODE_VERIFIED 补丁（非法 physical_role 或缺失 code_ref）-> 校验失败且自动回滚原文件；
    (b) 通过 apply_field_catalog_patch 更新 array_families.bfDagc (sentinels=[65535], scale=0.25) 且通过 validate_knowledge_assets；
    (c) 真实 ETL 将 bfDagc[0..3]=[40, 80, 65535, 120] 折叠入 v_l1_srs_arrays，校验视图与 array_channel_stats 均将 65535 置 NULL 且其余乘 0.25 得 [10.0, 20.0, 30.0]。
    """
    staged_assets = _stage_knowledge_assets(tmp_path)
    l1_yaml = staged_assets / "field_catalog" / "l1_srs" / "v1.yaml"
    original_yaml = l1_yaml.read_text(encoding="utf-8")

    # (a-1) 非法 physical_role -> 校验拦截并自动回滚
    bad_role = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="badRoleField",
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "uint16",
            "physical_role": "ILLEGAL_NONEXISTENT_ROLE",
            "data_level": "ue",
            "code_ref": "bad.c:L1",
        },
    )
    assert bad_role["ok"] is False
    assert bad_role.get("validator_errors"), bad_role
    assert any("ILLEGAL_NONEXISTENT_ROLE" in e for e in bad_role["validator_errors"])
    assert l1_yaml.read_text(encoding="utf-8") == original_yaml

    # (a-2) 缺失 code_ref -> 校验拦截并自动回滚
    missing_ref = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="missingRefField",
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "uint16",
            "physical_role": "FEATURE_FLAG",
            "data_level": "ue",
            "code_ref": "",
        },
    )
    assert missing_ref["ok"] is False
    assert missing_ref.get("validator_errors"), missing_ref
    assert any("code_ref" in e for e in missing_ref["validator_errors"])
    assert l1_yaml.read_text(encoding="utf-8") == original_yaml

    # (b) 使用 section="auto" 原位更新 array_families.bfDagc：sentinel=65535 + scale=0.25
    patch_arr = apply_field_catalog_patch(
        staged_assets,
        source_type="l1_srs",
        field_name="bfDagc",
        actor="CODE_AGENT",
        section="auto",
        patch={
            "status": "CODE_VERIFIED",
            "dtype": "uint16",
            "physical_role": "DIAGNOSTIC_ARRAY",
            "data_level": "antenna",
            "zh_name": "波束赋形数字AGC",
            "unit": "dB",
            "scale": 0.25,
            "code_ref": "bf_dagc.c:L42",
            "sentinels": [
                {
                    "value": 65535,
                    "kind": "INVALID_INIT",
                    "meaning": "未启用AGC通道",
                    "source": "CODE_AGENT",
                    "verified": False,
                    "code_ref": "bf_dagc.c:L45",
                }
            ],
        },
    )
    assert patch_arr["ok"] is True, patch_arr
    assert patch_arr["section"] == "array_families"
    assert validate_knowledge_assets(staged_assets) == []

    rt = _make_runtime(tmp_path / "ws_cat05", staged_assets)
    arr_meta = rt.catalog.get_array_family_meta("bfDagc", "l1_srs")
    assert arr_meta is not None
    assert arr_meta["scale"] == 0.25
    assert 65535 in rt.catalog.get_sentinels_map("l1_srs", include_array_families=True).get("bfDagc", [])

    # (c) 真实 ETL 入库含 bfDagc[0..7]（长度 8 > 4 触发折叠进 arrays_parquet / v_l1_srs_arrays），
    #     活跃元素 bfDagc[0..3] = [40, 80, 65535, 120]，bfDagc[4..7] 为空被自动裁剪
    l1_rows: list[list[Any]] = []
    for i in range(6):
        l1_rows.append(
            [
                500 + i * 20,
                "2026-10-11",
                f"10:05:{10 + i:02d}",
                101,
                0,
                12,
                50 + i,
                0,
                0,
                5001,
                0,
                2,
                4,  # rxAntNum=4 保留全部 0..3 索引
                -88.0,
                -112.0,
                14.0,
                15,
                40,
                80,
                65535,
                120,
                "",
                "",
                "",
                "",
            ]
        )

    csv_path = _write_csv(
        tmp_path / "NR_SRS_cat05.csv",
        headers=[
            "uwTtiCnt1",
            "uwDate",
            "uwTime",
            "logicCellId",
            "l2PhyCellInst",
            "symIdx",
            "frmNum",
            "subFrmNum",
            "slotId",
            "crnti",
            "resourceId",
            "ueLayerNum",
            "rxAntNum",
            "usrRsrp",
            "srsUeNiDb",
            "preSinr",
            "taValue",
            "bfDagc[0]",
            "bfDagc[1]",
            "bfDagc[2]",
            "bfDagc[3]",
            "bfDagc[4]",
            "bfDagc[5]",
            "bfDagc[6]",
            "bfDagc[7]",
        ],
        rows=l1_rows,
    )
    ds_id = _ingest_l1_csv(rt, csv_path, "ds_cat05")

    # 直接查询 v_l1_srs_arrays：确认 bfDagc 已折叠为 LIST 且 list_transform 已掩码 65535 -> None 并乘 0.25
    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog=rt.catalog) as (con, meta):
        assert meta["has_l1_arrays"] is True
        assert "bfDagc" in (meta.get("scaled_columns") or {})
        arr_rows = con.execute("SELECT bfDagc FROM v_l1_srs_arrays ORDER BY record_id").fetchall()
        assert len(arr_rows) == 6
        for (vec,) in arr_rows:
            assert isinstance(vec, list) and len(vec) == 4, f"unexpected bfDagc vector: {vec}"
            assert vec[2] is None, f"expected sentinel 65535 masked to None, got {vec}"
            assert math.isclose(float(vec[0]), 10.0, abs_tol=1e-6)
            assert math.isclose(float(vec[1]), 20.0, abs_tol=1e-6)
            assert math.isclose(float(vec[3]), 30.0, abs_tol=1e-6)

    # 通过 run_stat_tool(op="array_channel_stats", params={"array_col": "bfDagc"}) 验证端到端运行时消费
    stat_art = run_stat_tool(
        rt,
        dataset_ids=[ds_id],
        op="array_channel_stats",
        params={"array_col": "bfDagc"},
    )
    sdict = stat_art.summary_dict
    assert sdict["source"] == "v_l1_srs_arrays"
    assert sdict["active_channel_count"] == 3
    by_idx = {int(c["index"]): c for c in sdict["channel_stats"]}
    assert set(by_idx.keys()) == {0, 1, 3}, f"expected index 2 (65535) masked out, got {by_idx}"
    assert math.isclose(float(by_idx[0]["mean"]), 10.0, abs_tol=1e-6)
    assert math.isclose(float(by_idx[1]["mean"]), 20.0, abs_tol=1e-6)
    assert math.isclose(float(by_idx[3]["mean"]), 30.0, abs_tol=1e-6)
    assert math.isclose(float(sdict["global_median"]), 20.0, abs_tol=1e-6)
