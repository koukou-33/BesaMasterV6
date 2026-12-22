"""V-77 / OPT-17 Acceptance Suite: 3-Tier x 4-Category Role Taxonomy, VALIDITY_STATE DTX Gate & bfgain Recalc Anchoring.

Verifies per docs/13 OPT-17 & Gate E:
1. 17-role taxonomy (`VALIDITY_STATE` in `_concepts.yaml`, `signal_chain_ontology.yaml` bound to `RUNTIME_PASSIVE_FLAG` + `NEUTRAL_STATE`,
   `validator.py` 100% PASS, `catalog.get_validity_state_fields()`, `extract_metrics_from_text`, `gap_report` 17-role header).
2. `l1_srs/v1.yaml` 4-field alignment:
   - `preSinr`: `data_level == "ue"`, `[FILTERED]`
   - `preSinrUeCurr`: `data_level == "resource"`, `[INSTANTANEOUS]`
   - `resourceDtxStatus`: `physical_role == "VALIDITY_STATE"`, `cell_continuity_fill == False`
   - `postSinrPerUe`: `status == "VERIFIED"`, `data_level == "stream"`, `physical_role == "SINR"`, `dtype == "float32"`
3. `v_l1_ue_sounding_round` `bfgain` non-null recalculation row anchoring (`1T4R` 4 resources/round):
   - Rows 0..2 carry NULL `instBfSinrGain[0]` + stale `preSinr=6.0`, `codeUsrSpfFlag=0`;
   - Row 3 carries valid `instBfSinrGain[0]=7.5` + updated `preSinr=15.0`, `codeUsrSpfFlag=1`;
   - `v_l1_ue_sounding_round` picks **15.0** and `codeUsrSpfFlag=1` (`recalc_row_present=1`), zero stale-row dilution!
   - When `instBfSinrGain` is absent, gracefully falls back to last non-null row (`ARG_MAX(..., ts_epoch_ms)`).
4. `VALIDITY_STATE` (`resourceDtxStatus=1`) pre-gating in `v_l1_ue_sounding_round`:
   - Single DTX resource (`-122 dBm`) alongside 3 normal resources (`-84 dBm`) does NOT pollute `usrRsrp_round_dbm` (`≈ -84 dBm`)
     or `usrRsrp_res_spread_db` (`≈ 0 dB`, zero 38 dB fake deep fade!), while `dtx_resource_cnt == 1`, `dtx_ratio == 0.25`, `all_dtx_round == 0`;
   - All-DTX round (`4/4` DTX) preserves measurement and flags `all_dtx_round == 1`;
   - Real non-DTX RF tearing (`resourceDtxStatus=0`, res 2,3 = `-122 dBm`) STILL surfaces `usrRsrp_res_spread_db ≈ 38 dB` (`dtx_resource_cnt == 0`)!
5. Causal probes (`t0_comutation_scanner` `INV-PHY-1` + `window_decomposer`) inspect `VALIDITY_STATE` (`resourceDtxStatus=1`)
   first, reporting `dtx_driven_resource_ids` and `dtx_driven_low_rsrp=True` without misattributing to static switches.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest

from srs_agent.config import AppSettings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.knowledge.gap_report import render_yaml_skeleton
from srs_agent.knowledge.validator import validate_knowledge_assets
from srs_agent.schemas import SessionDatasetMount
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = AppSettings(workspace_dir=tmp_path / "ws", knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings=settings, db=MetadataDB(settings.sqlite_path), catalog=KnowledgeCatalog(KNOWLEDGE_DIR))


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(headers)
        w.writerows(rows)
    return path


def test_opt17_17_roles_validity_state_and_v1_yaml_four_field_alignment() -> None:
    """Validate 17-role taxonomy, VALIDITY_STATE ontology binding, 4 v1.yaml field corrections, catalog helpers & gap_report."""
    errs = validate_knowledge_assets(KNOWLEDGE_DIR)
    assert errs == [], f"Knowledge asset validation failed: {errs}"

    cat = KnowledgeCatalog(KNOWLEDGE_DIR)
    assert "VALIDITY_STATE" in cat.get_validity_state_fields("l1_srs") or "resourceDtxStatus" in cat.get_validity_state_fields("l1_srs")
    assert "resourceDtxStatus" in cat.get_validity_state_fields("l1_srs")

    # 4 field corrections in l1_srs/v1.yaml
    m_presinr = cat.get_field_meta("preSinr", "l1_srs") or {}
    assert m_presinr.get("data_level") == "ue"
    assert "[FILTERED]" in str(m_presinr.get("notes") or "")

    m_curr = cat.get_field_meta("preSinrUeCurr", "l1_srs") or {}
    assert m_curr.get("data_level") == "resource"
    assert "[INSTANTANEOUS]" in str(m_curr.get("notes") or "")

    m_dtx = cat.get_field_meta("resourceDtxStatus", "l1_srs") or {}
    assert m_dtx.get("physical_role") == "VALIDITY_STATE"
    assert m_dtx.get("data_level") == "resource"
    assert m_dtx.get("cell_continuity_fill") is False

    m_post = cat.get_field_meta("postSinrPerUe", "l1_srs") or {}
    assert m_post.get("status") == "VERIFIED"
    assert m_post.get("physical_role") == "SINR"
    assert m_post.get("data_level") == "stream"
    assert m_post.get("dtype") == "float32"

    # Ontology binding: VALIDITY_STATE -> RUNTIME_PASSIVE_FLAG & NEUTRAL_STATE
    card_dtx = cat.get_semantic_card("resourceDtxStatus", "l1_srs")
    assert card_dtx["physical_role"] == "VALIDITY_STATE"
    assert card_dtx["causal_role"] == "RUNTIME_PASSIVE_FLAG"
    assert card_dtx["is_validity_state"] is True
    pol_dtx = cat.get_metric_polarity_and_deadband("resourceDtxStatus", source_type="l1_srs")
    assert pol_dtx["better_direction"] == "NEUTRAL_STATE"

    # extract_metrics_from_text extracts VALIDITY_STATE column
    extracted = cat.extract_metrics_from_text("查一下 resourceDtxStatus 的变化情况", source_type="l1_srs")
    assert "resourceDtxStatus" in extracted

    # gap_report skeleton lists 17 roles including VALIDITY_STATE
    skel = render_yaml_skeleton({"source_type": "l1_srs", "active_gaps": []})
    assert "VALIDITY_STATE" in skel
    assert "17 类合法 physical_role" in skel


def test_opt17_sounding_round_bfgain_recalc_anchoring_and_dtx_pre_gating(tmp_path: Path) -> None:
    """1T4R sounding round:
    - Round 1: only row 4 has non-null instBfSinrGain[0] (preSinr=15.0, codeUsrSpfFlag=1) while rows 1..3 have NULL bfgain & stale preSinr=6.0/flag=0;
      AND resource 3 has resourceDtxStatus=1 with measured low usrRsrp=-122 dBm (others -84 dBm).
      -> preSinr_round_p50 == 15.0, codeUsrSpfFlag == 1, recalc_row_present == 1;
      -> usrRsrp_round_dbm ≈ -84.0, usrRsrp_res_spread_db ≈ 0.0, dtx_resource_cnt == 1, all_dtx_round == 0!
    - Round 2: all 4 resources DTX (-122 dBm) -> preserves -122 dBm & all_dtx_round == 1.
    - Round 3: real non-DTX RF tearing (res 0,1=-84 dBm, res 2,3=-122 dBm, all DTX=0) -> usrRsrp_res_spread_db ≈ 38.0, dtx_resource_cnt == 0.
    """
    rt = _make_runtime(tmp_path)
    headers = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "symIdx",
        "logicCellId", "crnti", "resourceId", "bwpId", "freqUserRbNum",
        "usrRsrp", "srsUeNiDb", "preSinr", "preSinrUeCurr",
        "instBfSinrGain[0]", "instBfSinrGain[1]",
        "codeUsrSpfFlag", "resourceDtxStatus",
    ]
    rows: list[list[Any]] = []
    # Round 1 (frmNum=10): 1T4R, rows 0..2 stale preSinr=6.0/flag=0 & NULL bfgain, row 3 recalc preSinr=15.0/flag=1 & bfgain=7.5
    # Resource 3 is Port DTX=1 with measured low usrRsrp=-122.0, preSinrUeCurr=-12.0 (res 0..2 are normal -84.0, preSinrUeCurr=14.0)
    for rid in range(4):
        is_recalc = rid == 3
        is_dtx = rid == 3
        rows.append([
            "2026-12-22", f"10:00:00.{rid * 100:03d}", 10, rid, 7, 12, 12,
            101, 50001, rid, 0, 64,
            -122.0 if is_dtx else -84.0,
            -112.0,
            15.0 if is_recalc else 6.0,
            -12.0 if is_dtx else 14.0,
            7.5 if is_recalc else "",
            6.5 if is_recalc else "",
            1 if is_recalc else 0,
            1 if is_dtx else 0,
        ])
    # Round 2 (frmNum=20): all 4 resources DTX=1 (-122 dBm)
    for rid in range(4):
        rows.append([
            "2026-12-22", f"10:00:01.{rid * 100:03d}", 20, rid, 7, 12, 12,
            101, 50001, rid, 0, 64,
            -122.0, -112.0, 5.0, -10.0,
            "" if rid < 3 else 3.0,
            "" if rid < 3 else 2.0,
            0, 1,
        ])
    # Round 3 (frmNum=30): genuine non-DTX RF tearing (res 0,1=-84 dBm, res 2,3=-122 dBm, ALL resourceDtxStatus=0!)
    for rid in range(4):
        rows.append([
            "2026-12-22", f"10:00:02.{rid * 100:03d}", 30, rid, 7, 12, 12,
            101, 50001, rid, 0, 64,
            -84.0 if rid < 2 else -122.0,
            -112.0,
            12.0 if rid == 3 else 18.0,
            14.0 if rid < 2 else -8.0,
            "" if rid < 3 else 5.5,
            "" if rid < 3 else 1.5,
            1 if rid == 3 else 0,
            0,
        ])

    csv_path = _write_csv(tmp_path / "opt17_1t4r.csv", headers, rows)
    ds, res = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="OPT17_1T4R", workers=1)
    assert res and all(r.error is None for r in res), res

    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id], catalog=rt.catalog) as (con, _meta):
        sr_rows = con.execute(
            """
            SELECT frmNum, usrRsrp_round_dbm, usrRsrp_res_spread_db,
                   dtx_resource_cnt, dtx_ratio, all_dtx_round, recalc_row_present,
                   preSinr_round_p50, preSinr_res_min, preSinrUeCurr_round_p50,
                   codeUsrSpfFlag, bfgain_stream_spread_db
            FROM v_l1_ue_sounding_round
            ORDER BY frmNum
            """
        ).fetchall()

    assert len(sr_rows) == 3
    # Round 1: bfgain recalc row anchored (15.0, flag=1) + DTX=-122 dBm isolated from RSRP & spread!
    r1 = sr_rows[0]
    assert r1[1] == pytest.approx(-84.0, abs=0.1)
    assert r1[2] == pytest.approx(0.0, abs=0.1)  # NOT 38 dB!
    assert r1[3] == 1  # dtx_resource_cnt
    assert r1[4] == pytest.approx(0.25, abs=1e-4)
    assert r1[5] == 0  # all_dtx_round
    assert r1[6] == 1  # recalc_row_present
    assert r1[7] == pytest.approx(15.0, abs=1e-4)  # preSinr anchored on row 4, NOT stale 6.0!
    assert r1[8] == pytest.approx(14.0, abs=1e-4)  # preSinr_res_min gated to non-DTX preSinrUeCurr!
    assert r1[9] == pytest.approx(14.0, abs=1e-4)  # preSinrUeCurr_round_p50 gated to non-DTX!
    assert r1[10] == 1  # codeUsrSpfFlag anchored on row 4, NOT stale 0!
    assert r1[11] == pytest.approx(1.0, abs=1e-4)

    # Round 2: all-DTX round preserved with all_dtx_round=1
    r2 = sr_rows[1]
    assert r2[1] == pytest.approx(-122.0, abs=0.2)
    assert r2[3] == 4
    assert r2[5] == 1

    # Round 3: real non-DTX RF tearing -> 38 dB spread still detected!
    r3 = sr_rows[2]
    assert r3[2] == pytest.approx(38.0, abs=0.2)
    assert r3[3] == 0
    assert r3[5] == 0
    assert r3[7] == pytest.approx(12.0, abs=1e-4)  # recalc row 4 updated value!


def test_opt17_sounding_round_fallback_when_no_bfgain_column(tmp_path: Path) -> None:
    """When instBfSinrGain column is absent, v_l1_ue_sounding_round gracefully falls back to ARG_MAX(..., ts_epoch_ms)."""
    rt = _make_runtime(tmp_path)
    headers = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "symIdx",
        "logicCellId", "crnti", "resourceId", "usrRsrp", "srsUeNiDb", "preSinr",
    ]
    rows = [
        ["2026-12-22", "10:00:00.000", 10, 0, 7, 12, 12, 101, 50001, 0, -85.0, -112.0, 6.0],
        ["2026-12-22", "10:00:00.100", 10, 1, 7, 12, 12, 101, 50001, 1, -85.0, -112.0, 6.0],
        ["2026-12-22", "10:00:00.200", 10, 2, 7, 12, 12, 101, 50001, 2, -85.0, -112.0, 6.0],
        ["2026-12-22", "10:00:00.300", 10, 3, 7, 12, 12, 101, 50001, 3, -85.0, -112.0, 17.5],
    ]
    csv_path = _write_csv(tmp_path / "opt17_nobf.csv", headers, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="OPT17_NOBF", workers=1)
    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id], catalog=rt.catalog) as (con, _meta):
        row = con.execute("SELECT preSinr_round_p50, recalc_row_present FROM v_l1_ue_sounding_round").fetchone()
    assert row is not None
    assert row[0] == pytest.approx(17.5, abs=1e-4)  # Last row in round via ARG_MAX
    assert row[1] == 0


def test_opt17_causal_probes_check_validity_state_dtx_first(tmp_path: Path) -> None:
    """`scan_t0_switches_and_comutations` (INV-PHY-1) and `decompose_window_contrast` check VALIDITY_STATE (DTX) first."""
    rt = _make_runtime(tmp_path)
    headers = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "symIdx",
        "logicCellId", "crnti", "resourceId", "usrRsrp", "srsUeNiDb", "preSinr",
        "srsSpfSwitch", "resourceDtxStatus",
    ]
    rows: list[list[Any]] = []
    # W_ref (sec 0..9): all 2 resources normal (-84 dBm, DTX=0)
    # W_anom (sec 10..19): resource 1 enters Port DTX=1 with measured low usrRsrp=-122 dBm; resource 0 stays -84 dBm, DTX=0; switch stays 1
    for sec in range(20):
        is_anom = sec >= 10
        for rid in (0, 1):
            is_dtx = is_anom and rid == 1
            rows.append([
                "2026-12-22", f"10:00:{sec:02d}", (sec * 10) % 1024, rid, 7, 12, 12,
                101, 50001, rid,
                -122.0 if is_dtx else -84.0,
                -112.0,
                2.0 if is_dtx else 16.0,
                1,
                1 if is_dtx else 0,
            ])
    csv_path = _write_csv(tmp_path / "opt17_dtx_probe.csv", headers, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="OPT17_DTX_PROBE", workers=1)
    sess = rt.db.create_session("sess_opt17_probe")
    m = SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, alias_label="OPT17_DTX", enabled=True)
    rt.db.mount_dataset(m)

    anc = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "usrRsrp"},
        mounts=[m],
    )
    anchor_dict = anc.summary_dict["anchor"]

    scan_art = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": anchor_dict},
        mounts=[m],
    )
    phy1 = scan_art.summary_dict["physics_audit"]["INV-PHY-1_partial_resource_split"]
    assert phy1["validity_state_checked"] is True
    assert 1 in phy1["dtx_driven_resource_ids"]
    assert phy1["dtx_anom_pct_by_resource"].get("1", 0.0) >= 80.0
    # resourceDtxStatus MUST NOT be classified as a static switch flip!
    phy3 = scan_art.summary_dict["physics_audit"]["INV-PHY-3_static_switches_zero_flip"]
    assert phy3["active_switch_flips_total"] == 0

    dec_art = run_stat_tool(
        rt,
        op="decompose_window_contrast",
        dataset_ids=[ds.dataset_id],
        params={"anchor": anchor_dict},
        mounts=[m],
    )
    res_list = (dec_art.summary_dict.get("l1_decomposition") or {}).get("resource_contrasts") or []
    r1_entry = next((r for r in res_list if r.get("resourceId") == 1), None)
    assert r1_entry is not None
    assert r1_entry["dtx_driven_low_rsrp"] is True
    assert float(r1_entry["resourceDtxStatus_anom_pct"] or 0.0) >= 80.0
