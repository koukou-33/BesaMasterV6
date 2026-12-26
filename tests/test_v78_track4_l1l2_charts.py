"""V-78 Track 4 regression tests:
1. L2 537 HARQ decoupled polarity (`tb0AckNack`/`harqAckNack` 1=ACK/0=NACK/2=DTX vs `harqNackFlag` 1=NACK/0=ACK)
   + `is_nack` materialized on `v_l2_537_valid`, `v_l2_537_tti`, `v_segment_window` + `harq_dtx_or_invalid_cnt`;
2. OPT-17 Turn 2: `v_l1_ue_sounding_round` exposes `dtx_resource_ids` alongside `dtx_resource_cnt`;
3. `SINGLE_COUPLED_L1_L2` dual-SINGLE mount topology in `joint_analysis` (never misrouted to `ab_aligned`);
4. D8 / L1L2_3: `emit_chart` pre-validates `y_cols ⊆ rows[0].keys()` returning structured recoverable error
   with zero broken chart persisted, and all-NULL columns never pollute user-visible chart subtitles;
5. OPT-16_2: `emit_chart` CRNTI handoff markers delegate to `detect_macro_crnti_handoffs` (300ms debounce);
6. Full point-level provenance (`csv_times`, `pointers`, `file_map`) & Node.js `echarts_shared.js` tooltip
   verification across `waveform_suite`, `extract_causal_coupling_series` -> `build_causal_coupling_chart_spec`,
   and `joint_analysis` -> `build_joint_timeseries_chart_spec`.
"""

from __future__ import annotations

import csv
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.joint_l1_l2 import compute_l2_537_user_kpis
from srs_agent.data.waveform_extract import extract_causal_coupling_series
from srs_agent.reporting.chart_custom import build_custom_chart_spec
from srs_agent.reporting.chart_spec import (
    build_causal_coupling_chart_spec,
    build_joint_timeseries_chart_spec,
)
from srs_agent.schemas import DatasetAsset, SessionDatasetMount
from srs_agent.tools.joint_analysis import run_joint_ambr_analysis
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_emit_chart
from srs_agent.tools.stat_tools import run_stat_tool

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"
ECHARTS_SHARED_JS = REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "echarts_shared.js"


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(workspace_dir=tmp_path, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _ingest_l2_only(rt: ToolRuntime, csv_path: Path, dataset_id: str, display_name: str, scs_khz: int = 30) -> DatasetAsset:
    ds = DatasetAsset(
        dataset_id=dataset_id,
        display_name=display_name,
        source_types=["l2_537"],
        scs_khz=scs_khz,
    )
    rt.db.upsert_dataset(ds)
    attach_l2_537_to_dataset([str(csv_path)], settings=rt.settings, db=rt.db, dataset_id=dataset_id, scs_khz=scs_khz)
    return ds


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return path


def _make_l1_csv(path: Path, rows: list[dict[str, Any]]) -> Path:
    fields = [
        "uwDate",
        "uwTime",
        "logicCellId",
        "l2PhyCellInst",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "crnti",
        "resourceId",
        "bwpId",
        "bwpReConfigFlag",
        "resourceDtxStatus",
        "codeUsrSpfFlag",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        "taValue",
        "cheReliaRho[0]",
        "cheReliaRho[1]",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "portFreqRsrpUser[0]",
        "portFreqRsrpUser[1]",
        "portFreqRsrpUser[2]",
        "portFreqRsrpUser[3]",
    ]
    return _write_csv(path, fields, rows)


def _make_l2_csv(path: Path, rows: list[dict[str, Any]], extra_cols: list[str] | None = None) -> Path:
    base = [
        "uwDate",
        "uwTime",
        "logicCellId",
        "l2PhyCellInst",
        "frmNum",
        "slotNo",
        "tti",
        "crnti",
        "ambr",
        "schErrCode",
        "schType",
        "tb0TbByteLength",
        "allocRbNum",
        "suRank",
        "schRank",
        "cw0SuMcs",
        "tb0SchMcs",
        "weightTypeDlsch",
        "suOrMuFlag",
    ]
    for c in extra_cols or []:
        if c not in base:
            base.append(c)
    return _write_csv(path, base, rows)


def test_l2_harq_decoupled_polarity_and_dtx_exclusion(tmp_path: Path) -> None:
    """L1L2_1: tb0AckNack (1=ACK,0=NACK,2=DTX) 与 harqNackFlag (1=NACK,0=ACK) 严格解耦且物化 is_nack。"""
    rt = _make_runtime(tmp_path / "ws_harq")

    # Case A: tb0AckNack (80 ACK='1', 15 NACK='0', 5 DTX='2') -> NACK ratio = 15/95 = 15.79%
    rows_ack = []
    for i in range(100):
        tok = "1" if i < 80 else ("0" if i < 95 else "2")
        rows_ack.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": f"10:00:{i // 10:02d}",
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "frmNum": i,
                "slotNo": i % 20,
                "tti": 1000 + i,
                "crnti": 2001,
                "ambr": "1000M",
                "schErrCode": "0x0",
                "schType": "DRB",
                "tb0TbByteLength": 4000,
                "allocRbNum": 100,
                "suRank": 4,
                "schRank": 4,
                "cw0SuMcs": 20,
                "tb0SchMcs": 20,
                "weightTypeDlsch": "SRS",
                "suOrMuFlag": "SU",
                "tb0AckNack": tok,
            }
        )
    csv_a = _make_l2_csv(tmp_path / "l2_ack_pol.csv", rows_ack, extra_cols=["tb0AckNack"])
    ds_a = _ingest_l2_only(rt, csv_a, "ds_l2_ack", "l2_ack")

    with open_session_duckdb(rt.db, dataset_ids=[ds_a.dataset_id], catalog=rt.catalog) as (con, meta):
        for vname in ("v_l2_537_valid", "v_l2_537_tti"):
            cols = {r[0] for r in con.execute(f"DESCRIBE {vname}").fetchall()}
            assert "is_nack" in cols
        row_agg = con.execute(
            "SELECT SUM(CASE WHEN is_nack = 1 THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN is_nack = 0 THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN is_nack IS NULL THEN 1 ELSE 0 END), "
            "ROUND(AVG(is_nack) * 100.0, 2), ROUND(AVG(bler_pct), 2) "
            "FROM v_l2_537_valid"
        ).fetchone()
        assert row_agg[0] == 15
        assert row_agg[1] == 80
        assert row_agg[2] == 5
        assert row_agg[3] == pytest.approx(15.79, abs=0.02)
        assert row_agg[4] == pytest.approx(15.79, abs=0.02)

        kpis = compute_l2_537_user_kpis(con, ds_a.dataset_id, set(meta["l2_columns"]))
        ka = kpis["per_ambr"]["1000M"]
        assert ka["harq_nack_cnt"] == 15
        assert ka["harq_eval_cnt"] == 95
        assert ka["harq_dtx_or_invalid_cnt"] == 5
        assert ka["harq_nack_ratio_pct"] == pytest.approx(15.79, abs=0.02)
        assert ka["bler_pct"] == pytest.approx(15.79, abs=0.02)

    # Case B: harqNackFlag (80 ACK=0, 20 NACK=1) -> NACK ratio = 20.0%
    rows_nflag = []
    for i in range(100):
        rows_nflag.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": f"10:01:{i // 10:02d}",
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "frmNum": i,
                "slotNo": i % 20,
                "tti": 2000 + i,
                "crnti": 2002,
                "ambr": "500M",
                "schErrCode": "0x0",
                "schType": "DRB",
                "tb0TbByteLength": 3000,
                "allocRbNum": 100,
                "suRank": 2,
                "schRank": 2,
                "cw0SuMcs": 18,
                "tb0SchMcs": 18,
                "weightTypeDlsch": "SRS",
                "suOrMuFlag": "SU",
                "harqNackFlag": 1 if i < 20 else 0,
            }
        )
    csv_b = _make_l2_csv(tmp_path / "l2_nflag.csv", rows_nflag, extra_cols=["harqNackFlag"])
    ds_b = _ingest_l2_only(rt, csv_b, "ds_l2_nflag", "l2_nflag")

    with open_session_duckdb(rt.db, dataset_ids=[ds_b.dataset_id], catalog=rt.catalog) as (con, meta):
        kpis_b = compute_l2_537_user_kpis(con, ds_b.dataset_id, set(meta["l2_columns"]))
        kb = kpis_b["per_ambr"]["500M"]
        assert kb["harq_nack_cnt"] == 20
        assert kb["harq_eval_cnt"] == 100
        assert kb["harq_dtx_or_invalid_cnt"] == 0
        assert kb["harq_nack_ratio_pct"] == pytest.approx(20.0, abs=0.01)

    # Case C: short all-0 tb0AckNack slice MUST stay 100% NACK (never dynamically flipped)
    rows_all0 = [dict(rows_ack[0], tti=3000 + i, frmNum=i, tb0AckNack="0") for i in range(10)]
    csv_c = _make_l2_csv(tmp_path / "l2_all0.csv", rows_all0, extra_cols=["tb0AckNack"])
    ds_c = _ingest_l2_only(rt, csv_c, "ds_l2_all0", "l2_all0")
    with open_session_duckdb(rt.db, dataset_ids=[ds_c.dataset_id], catalog=rt.catalog) as (con, meta):
        kpis_c = compute_l2_537_user_kpis(con, ds_c.dataset_id, set(meta["l2_columns"]))
        assert kpis_c["per_ambr"]["1000M"]["harq_nack_ratio_pct"] == pytest.approx(100.0, abs=0.01)


def test_opt17_sounding_round_dtx_resource_ids(tmp_path: Path) -> None:
    """OPT-17 T2: v_l1_ue_sounding_round 物化 dtx_resource_ids（如 '2,3'）与 dtx_resource_cnt。"""
    rt = _make_runtime(tmp_path / "ws_opt17")
    l1_rows: list[dict[str, Any]] = []
    # Round 0 (frmNum=10): res 0,1 normal; res 2,3 DTX=1 -> dtx_resource_ids == "2,3"
    for res_id in range(4):
        is_dtx = 1 if res_id in (2, 3) else 0
        l1_rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": "10:10:00",
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "frmNum": 10,
                "subFrmNum": 1,
                "slotId": 0,
                "ueSymPos": 8,
                "symIdx": 8,
                "crnti": 4001,
                "resourceId": res_id,
                "bwpId": 0,
                "bwpReConfigFlag": 0,
                "resourceDtxStatus": is_dtx,
                "codeUsrSpfFlag": 1,
                "usrRsrp": -125.0 if is_dtx else -84.0,
                "preSinr": 18.0,
                "srsUeNiDb": -110.0,
                "taValue": 31,
                "cheReliaRho[0]": 28000,
                "cheReliaRho[1]": 27500,
                "instBfSinrGain[0]": 6.0 if res_id == 3 else None,
                "instBfSinrGain[1]": 5.8 if res_id == 3 else None,
                "portFreqRsrpUser[0]": -84.0,
                "portFreqRsrpUser[1]": -85.0,
                "portFreqRsrpUser[2]": -84.5,
                "portFreqRsrpUser[3]": -85.5,
            }
        )
    # Round 1 (frmNum=20): res 0..3 all normal -> dtx_resource_ids is None
    for res_id in range(4):
        l1_rows.append(
            {
                **l1_rows[0],
                "uwTime": "10:10:01",
                "frmNum": 20,
                "resourceId": res_id,
                "resourceDtxStatus": 0,
                "usrRsrp": -84.0,
            }
        )
    csv_l1 = _make_l1_csv(tmp_path / "l1_dtx.csv", l1_rows)
    ds, _ = ingest_dataset([str(csv_l1)], settings=rt.settings, db=rt.db, display_name="l1_dtx", scs_khz=30)

    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id], catalog=rt.catalog) as (con, _meta):
        sr_rows = con.execute(
            "SELECT frmNum, dtx_resource_cnt, dtx_resource_ids, dtx_ratio "
            "FROM v_l1_ue_sounding_round ORDER BY frmNum"
        ).fetchall()
        assert len(sr_rows) == 2
        assert sr_rows[0][1] == 2
        assert sr_rows[0][2] == "2,3"
        assert sr_rows[0][3] == pytest.approx(0.5, abs=0.01)
        assert sr_rows[1][1] == 0
        assert sr_rows[1][2] is None


def test_single_coupled_l1_l2_mounts_avoid_ab_mode_and_emit_provenance(tmp_path: Path) -> None:
    """L1L2_2 + Provenance: 独立挂载的两份 role_arm='SINGLE' (L1 + L2) 自动归组为单臂耦合，绝不误入 ab_aligned，且图表带齐溯源。"""
    rt = _make_runtime(tmp_path / "ws_coupled")
    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []
    for i in range(20):
        sec = f"10:05:{i:02d}"
        l1_rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": sec,
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "frmNum": 100 + i,
                "subFrmNum": 2,
                "slotId": 1,
                "ueSymPos": 8,
                "symIdx": 8,
                "crnti": 5001,
                "resourceId": 0,
                "bwpId": 0 if i < 10 else 1,
                "bwpReConfigFlag": 1 if i == 10 else 0,
                "resourceDtxStatus": 0,
                "codeUsrSpfFlag": 1,
                "usrRsrp": -85.0 - 0.1 * i,
                "preSinr": 18.0 + 0.1 * i,
                "srsUeNiDb": -112.0,
                "taValue": 31,
                "cheReliaRho[0]": 28000,
                "cheReliaRho[1]": 27000,
                "instBfSinrGain[0]": 6.5,
                "instBfSinrGain[1]": 6.0,
                "portFreqRsrpUser[0]": -85.0,
                "portFreqRsrpUser[1]": -85.5,
                "portFreqRsrpUser[2]": -86.0,
                "portFreqRsrpUser[3]": -86.5,
            }
        )
        l2_rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": sec,
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "frmNum": 100 + i,
                "slotNo": 3,
                "tti": 5000 + i,
                "crnti": 5001,
                "ambr": "1000M",
                "schErrCode": "0x0",
                "schType": "DRB",
                "tb0TbByteLength": 4200,
                "allocRbNum": 100,
                "suRank": 4,
                "schRank": 3,
                "cw0SuMcs": 22,
                "tb0SchMcs": 20,
                "weightTypeDlsch": "SRS",
                "suOrMuFlag": "SU",
                "tb0AckNack": "0" if i in (2, 12) else "1",
            }
        )

    csv_l1 = _make_l1_csv(tmp_path / "coupled_l1.csv", l1_rows)
    csv_l2 = _make_l2_csv(tmp_path / "coupled_l2.csv", l2_rows, extra_cols=["tb0AckNack"])
    ds_l1, _ = ingest_dataset([str(csv_l1)], settings=rt.settings, db=rt.db, display_name="L1_SRS_Single", scs_khz=30)
    ds_l2 = _ingest_l2_only(rt, csv_l2, "ds_l2_single_coupled", "L2_537_Single", scs_khz=30)

    mounts = [
        SessionDatasetMount(session_id="sess_coupled", dataset_id=ds_l1.dataset_id, role_arm="SINGLE", alias_label="L1_Single"),
        SessionDatasetMount(session_id="sess_coupled", dataset_id=ds_l2.dataset_id, role_arm="SINGLE", alias_label="L2_Single"),
    ]

    # v_segment_window also exposes is_nack across coupled L1+L2
    with open_session_duckdb(rt.db, dataset_ids=[ds_l1.dataset_id, ds_l2.dataset_id], mounts=mounts, catalog=rt.catalog) as (con, _meta):
        sw_cols = {r[0] for r in con.execute("DESCRIBE v_segment_window").fetchall()}
        assert "is_nack" in sw_cols
        sw_nack_pct = con.execute("SELECT ROUND(AVG(is_nack) * 100.0, 2) FROM v_segment_window").fetchone()[0]
        assert sw_nack_pct == pytest.approx(10.0, abs=0.01)

    art, chart_arts = run_joint_ambr_analysis(
        rt,
        dataset_ids=[ds_l1.dataset_id, ds_l2.dataset_id],
        mounts=mounts,
    )
    sd = art.summary_dict
    assert sd["mount_topology"] == "SINGLE_COUPLED_L1_L2"
    assert sd["mode"] == "single_dataset"
    assert sd["ab_comparison"] is None
    arm_data = next(iter(sd["datasets"].values()))
    assert arm_data["l1_summary"]["1000M"]["matched_srs_rows"] == 20
    assert arm_data["l2_kpis"]["1000M"]["harq_nack_ratio_pct"] == pytest.approx(10.0, abs=0.01)
    assert len(chart_arts) >= 5

    # Verify point-level provenance on joint_analysis charts (both L2 slotNo and L1 slotId/ueSymPos)
    saw_l2_prov = False
    saw_l1_prov = False
    for ca in chart_arts:
        spec_json = json.loads(Path(ca.chart_spec_path).read_text(encoding="utf-8"))
        assert spec_json["file_map"], f"{ca.summary_dict['chart_tag']} missing file_map"
        for s in spec_json["series"]:
            if not s["data"]:
                continue
            assert len(s["csv_times"]) == len(s["data"]) == len(s["pointers"])
            ct0 = next((c for c in s["csv_times"] if c is not None), None)
            assert ct0 is not None
            if ct0[5] == "slotNo":
                saw_l2_prov = True
            if ct0[5] == "slotId":
                saw_l1_prov = True
    assert saw_l2_prov and saw_l1_prov


def test_emit_chart_missing_y_cols_recoverable_error_and_clean_subtitle(tmp_path: Path) -> None:
    """D8 / L1L2_3: 缺列拦截返回可自修错误且零残图落盘；全空存在列告警仅进 meta.warnings，不污染副标题。"""
    rt = _make_runtime(tmp_path / "ws_emit_d8")
    rows_src = [
        {"schRank": 1, "avg_dlMcs": 18.5, "all_null_col": None},
        {"schRank": 2, "avg_dlMcs": 21.0, "all_null_col": None},
    ]
    src_art = SimpleNamespace(
        artifact_id="art_src_d8",
        tool_name="run_safe_sql",
        coverage_status="complete",
        summary_dict={"rows": rows_src, "sample_rows": rows_src},
        sample_rows=rows_src,
    )

    # 1) Missing y_col absent from rows[0].keys() -> structured recoverable error, NO chart persisted
    err_art = run_emit_chart(
        rt,
        dataset_ids=["ds_mock"],
        chart_type="bar",
        title="MCS 分流对比",
        x_col="schRank",
        y_cols=["avg_dlMcs", "mcs_mean_typo"],
        source_artifact_id="art_src_d8",
        prior_artifacts=[src_art],
    )
    assert err_art.chart_spec_path is None
    assert err_art.chart_html_path is None
    assert err_art.summary_dict["recoverable"] is True
    assert err_art.summary_dict["missing_y_cols"] == ["mcs_mean_typo"]
    assert "avg_dlMcs" in err_art.summary_dict["available_columns"]
    assert "mcs_mean_typo" in err_art.summary_dict["error"]
    assert not list(rt.settings.artifacts_dir.glob("*/chart.html"))

    # 2) Existing but all-NULL y_col -> renders valid series, warning in meta.warnings ONLY, clean subtitle
    spec_null = build_custom_chart_spec(
        rows_src,
        chart_type="bar",
        title="全空列纯净副标题校验",
        subtitle="正常基线副标题",
        x_col="schRank",
        y_cols=["avg_dlMcs", "all_null_col"],
    )
    assert spec_null["meta"]["missing_y_cols"] == ["all_null_col"]
    assert spec_null["meta"]["warnings"]
    assert "⚠️" not in spec_null["subtitle"]
    assert "缺失或全空" not in spec_null["subtitle"]
    assert spec_null["subtitle"] == "正常基线副标题"


def test_emit_chart_crnti_handoff_macro_dwell_debounce(tmp_path: Path) -> None:
    """OPT-16_2: 3 次真实跨 CRNTI 切换含 150ms 先通后断交织抖动，折叠为恰好 3 条切换虚线（绝非 ~30 条）。"""
    rt = _make_runtime(tmp_path / "ws_handoff")
    rows: list[dict[str, Any]] = []
    base_ms = 1791713400000
    # 4 CRNTIs with 3 handoffs; each transition has 150ms of A/B interleaving (10 alternating flips each)
    segments = [(1001, 0, 1000), (1002, 850, 2000), (1003, 1850, 3000), (1004, 2850, 4000)]
    for crnti, t_start, t_end in segments:
        for t in range(t_start, t_end, 30):
            rows.append(
                {
                    "ts_epoch_ms": base_ms + t,
                    "wall_time_hms": f"10:10:{(t // 1000):02d}",
                    "crnti": crnti,
                    "usrRsrp": -85.0 - (crnti - 1001),
                }
            )
    src_art = SimpleNamespace(
        artifact_id="art_src_ho",
        tool_name="run_safe_sql",
        coverage_status="complete",
        summary_dict={"rows": rows, "sample_rows": rows},
        sample_rows=rows,
    )
    art = run_emit_chart(
        rt,
        dataset_ids=["ds_ho"],
        chart_type="scatter",
        title="单终端 4-CRNTI 接力串联",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        source_artifact_id="art_src_ho",
        prior_artifacts=[src_art],
        treat_crntis_as_single_ue=True,
    )
    assert art.summary_dict["crnti_handoff_count"] == 3
    markers = art.summary_dict["crnti_handoff_markers"]
    assert len(markers) == 3
    assert [(m["from_crnti"], m["to_crnti"]) for m in markers] == [
        (1001, 1002),
        (1002, 1003),
        (1003, 1004),
    ]


def test_waveform_suite_causal_coupling_and_joint_provenance_nodejs_tooltips(tmp_path: Path) -> None:
    """端到端校验 waveform_suite、causal_coupling 与 joint_timeseries 的 csv_times/pointers/file_map 及 Node.js tooltip。"""
    rt = _make_runtime(tmp_path / "ws_prov_all")
    l1_rows: list[dict[str, Any]] = []
    for i in range(120):
        # Cell 101_0 (target) every frame; Cell 102_0 (peer) only even frames (sparse None test!)
        l1_rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": f"10:20:{(i // 10):02d}",
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "frmNum": 200 + i,
                "subFrmNum": i % 10,
                "slotId": i % 2,
                "ueSymPos": 8,
                "symIdx": 8,
                "crnti": 6001,
                "resourceId": 0,
                "bwpId": 0,
                "bwpReConfigFlag": 0,
                "resourceDtxStatus": 0,
                "codeUsrSpfFlag": 1,
                "usrRsrp": -85.0 - (0.05 * i),
                "preSinr": 18.0 if i < 60 else 10.0,
                "srsUeNiDb": -110.0,
                "taValue": 31 if i < 65 else 48,
                "cheReliaRho[0]": 28000,
                "cheReliaRho[1]": 27000,
                "instBfSinrGain[0]": 6.0,
                "instBfSinrGain[1]": 5.5,
                "portFreqRsrpUser[0]": -85.0,
                "portFreqRsrpUser[1]": -85.2,
                "portFreqRsrpUser[2]": -85.4,
                "portFreqRsrpUser[3]": -85.6,
            }
        )
        if i % 2 == 0:
            l1_rows.append(
                {
                    **l1_rows[-1],
                    "logicCellId": 102,
                    "preSinr": 19.0,
                    "taValue": 31,
                }
            )
    csv_l1 = _make_l1_csv(tmp_path / "prov_l1.csv", l1_rows)
    ds, _ = ingest_dataset([str(csv_l1)], settings=rt.settings, db=rt.db, display_name="prov_l1", scs_khz=30)

    # 1) waveform_suite with downsampling
    wf_art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "waveform_suite", "metric_cols": ["taValue"], "max_points_per_series": 40},
    )
    child_refs = wf_art.summary_dict.get("child_chart_refs") or []
    assert child_refs
    wf_spec = json.loads(Path(child_refs[0]["chart_spec_path"]).read_text(encoding="utf-8"))
    assert wf_spec["file_map"]
    for s in wf_spec["series"]:
        assert len(s["data"]) <= 40
        assert len(s["csv_times"]) == len(s["data"]) == len(s["pointers"]) > 0
        assert s["csv_times"][0][0] == "2026/10/11"

    # 2) extract_causal_coupling_series -> build_causal_coupling_chart_spec (sparse peer None frames)
    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id], catalog=rt.catalog) as (con, _meta):
        bundle = extract_causal_coupling_series(
            con,
            primary_metric="taValue",
            target_cell="101_0",
            peer_cell="102_0",
            event_frame_seq=265,
            top_metrics=["preSinr"],
            scs_khz=30,
        )
    cc_spec = build_causal_coupling_chart_spec(
        bundle,
        artifact_id="art_cc_prov",
        dataset_labels={ds.dataset_id: "prov_l1"},
    ).model_dump()
    assert cc_spec["file_map"]
    assert len(cc_spec["series"]) >= 2
    for s in cc_spec["series"]:
        assert len(s["csv_times"]) == len(s["data"]) == len(s["pointers"]) > 0

    # 3) build_joint_timeseries_chart_spec with flag_overlay >30s gap insertion
    jt_spec = build_joint_timeseries_chart_spec(
        artifact_id="art_jt_prov",
        title="Joint Gap Provenance",
        subtitle="gap align",
        dataset_labels={ds.dataset_id: "prov_l1"},
        file_map={0: "prov_l1.csv"},
        facets=[
            {
                "facet_label": "Cell 101_0",
                "y_axis_name": "preSinr",
                "series": [
                    {
                        "name": "preSinr",
                        "data": [[1791713400000, 18.0], [1791713460000, 10.0]],
                        "role": "normal",
                        "csv_times": [
                            ["2026/10/11", "10:20:00", 200, 0, 0, "slotId", 8, "ueSymPos"],
                            ["2026/10/11", "10:21:00", 260, 0, 0, "slotId", 8, "ueSymPos"],
                        ],
                        "pointers": [[1001, 0, 1, 4000, 8], [1002, 0, 61, 5200, 8]],
                    },
                    {
                        "name": "codeUsrSpfFlag",
                        "data": [[1791713400000, 1.0], [1791713460000, 0.0]],
                        "role": "flag_overlay",
                        "csv_times": [
                            ["2026/10/11", "10:20:00", 200, 0, 0, "slotId", 8, "ueSymPos"],
                            ["2026/10/11", "10:21:00", 260, 0, 0, "slotId", 8, "ueSymPos"],
                        ],
                        "pointers": [[1001, 0, 1, 4000, 8], [1002, 0, 61, 5200, 8]],
                    },
                ],
            }
        ],
    ).model_dump()
    flag_s = jt_spec["series"][1]
    assert len(flag_s["data"]) == 3  # gap null inserted at index 1
    assert len(flag_s["csv_times"]) == 3 and flag_s["csv_times"][1] is None
    assert len(flag_s["pointers"]) == 3 and flag_s["pointers"][1][0] == -1

    # 4) Execute echarts_shared.js in Node.js across all 3 specs
    payload_path = tmp_path / "track4_specs.json"
    payload_path.write_text(
        json.dumps({"wf": wf_spec, "cc": cc_spec, "jt": jt_spec}, ensure_ascii=False),
        encoding="utf-8",
    )
    js_probe = f"""
const fs = require("fs");
const vm = require("vm");
const ctx = {{ window: {{}}, console }};
vm.createContext(ctx);
vm.runInContext(fs.readFileSync({json.dumps(str(ECHARTS_SHARED_JS))}, "utf8"), ctx);
const S = ctx.window.SRSEChartsShared;
const specs = JSON.parse(fs.readFileSync({json.dumps(str(payload_path))}, "utf8"));
function runTip(spec) {{
  const opt = S.buildEChartsOption(spec, {{ clientHeight: 460 }}, {{ workbench: true, light: false }});
  const s0 = opt.series[0];
  const p = {{ seriesIndex: 0, dataIndex: 0, seriesName: s0.name, value: s0.data[0], marker: "● " }};
  return opt.tooltip.formatter(opt.tooltip.trigger === "axis" ? [p] : p);
}}
console.log(JSON.stringify({{ wf: runTip(specs.wf), cc: runTip(specs.cc), jt: runTip(specs.jt) }}));
"""
    proc = subprocess.run(["node", "-e", js_probe], capture_output=True, text=True, check=True)
    rendered = json.loads(proc.stdout)
    for k in ("wf", "cc", "jt"):
        assert "CSV 时间: 2026/10/11" in rendered[k], f"{k}: {rendered[k]}"
        assert "frmNum=" in rendered[k], f"{k}: {rendered[k]}"
        assert "原始行 #" in rendered[k], f"{k}: {rendered[k]}"
