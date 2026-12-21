"""BesaMaster v7.2 L1+L2 Data, Joint Analysis & 15 kHz SCS regression tests.

Covers all V-72 data-layer and tool-layer upgrades:
1. L2 radio_slot continuous SFN-1024 unwrapping (30 kHz & 15 kHz, micro-reorder safe, scs_khz inheritance).
2. v_segment_window wall-clock ts_epoch_ms ASOF LEFT JOIN (immune to SFN wraps & start-cycle offsets like FD_J4,
   tolerance + strict L1 window gating, full L1/L2 KPI projection) & v_l1_ue_sounding_round uwTime projection.
3. audit_confounders target_col alias & cross-layer L2 target stratification by time-matched L1 preSinr via
   v_segment_window without companion L1 postSinrPerUe[0] clobbering.
4. Decision 1 (Option A dual-caliber valid-DRB + full-DRB BLER/HARQ NACK/schErr), Decision 2 (strict L1∩L2
   intersection cropping for joint comparison + full ranges reported while single-layer views stay 100% untruncated),
   and per_crnti breakdown + multi-UE conflation warning (e.g. FD07 60001 vs 60002 rank scissors).
5. compare_joint_ambr_ab linear power means (linear_mean_usrRsrp / linear_mean_srsUeNiDb) & A/B env confounder
   surfacing in highlights/limitations (preserving legacy 6-chart A/B tags).
6. 15 kHz SCS parameterization across stat_tools.py, analyze_series.py, joint_analysis.py, and duckdb_session.py.
"""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Any

import pytest

from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb, resolve_session_scs_khz
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import ChartSpec, SessionDatasetMount
from srs_agent.tools.analyze_series import run_analyze_series
from srs_agent.tools.joint_analysis import run_joint_ambr_analysis
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(work_dir: Path) -> tuple[Any, ToolRuntime]:
    settings = load_settings(workspace_dir=work_dir, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return settings, ToolRuntime(settings)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


def _hms_from_sec(base_sec: int) -> str:
    hh, rem = divmod(base_sec % 86400, 3600)
    mm, ss = divmod(rem, 60)
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


# ---------------------------------------------------------------------------
# 1. L2 radio_slot continuous SFN-1024 unwrap (30 kHz & 15 kHz)
# ---------------------------------------------------------------------------


def test_v72_l2_radio_slot_unwrap_30khz_and_15khz(tmp_path: Path) -> None:
    """L2 ETL continuously unwraps radio_slot across multiple SFN-1024 cycles for both 30 kHz (20480)
    and 15 kHz (10240), handles micro-reorder at SFN wrap, and inherits scs_khz from existing L1 dataset."""
    settings, rt = _make_runtime(tmp_path / "ws_unwrap")

    # 30 kHz: 3 SFN-1024 cycles (step 256 frames = 5120 slots -> 12 steps = 3 cycles) + wrap micro-reorder
    l2_30_rows: list[dict[str, Any]] = []
    # Build explicit sequence crossing cycle 0 -> 1 -> 2 with a micro-reorder at cycle 0/1 boundary
    seq_30 = [
        (0, 0),
        (500, 0),
        (1020, 10),   # 20410 (cycle 0)
        (0, 5),       # 5 -> cycle 1 = 20485
        (1023, 15),   # 20475 -> micro-reorder back to cycle 0 = 20475
        (1, 5),       # 25 -> cycle 1 = 20505
        (600, 0),     # cycle 1 = 32480
        (1020, 0),    # cycle 1 = 40880
        (10, 0),      # cycle 2 = 41160
    ]
    for i, (frm, sl) in enumerate(seq_30):
        l2_30_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": f"10:00:{i:02d}",
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "crnti": 50001,
                "ambr": "1000M",
                "frmNum": frm,
                "slotNo": sl,
                "schErrCode": "0x0",
                "schType": "DRB",
                "tb0TbByteLength": 1000,
                "allocRbNum": 50,
            }
        )
    l2_30_csv = _write_csv(tmp_path / "l2_30khz.csv", list(l2_30_rows[0].keys()), l2_30_rows)
    attach_l2_537_to_dataset([str(l2_30_csv)], settings=settings, db=rt.db, dataset_id="ds_l2_30", scs_khz=30)

    with open_session_duckdb(rt.db, dataset_ids=["ds_l2_30"]) as (con, meta):
        assert meta["scs_khz"] == 30
        slots = [
            int(r[0])
            for r in con.execute("SELECT radio_slot FROM v_l2_537_valid ORDER BY file_row_id").fetchall()
        ]
        assert slots == [0, 10000, 20410, 20485, 20475, 20505, 32480, 40880, 41160], slots
        assert max(slots) > 40960

    # 15 kHz: ingest L1 at scs_khz=15 first, then attach L2 WITHOUT passing scs_khz -> must inherit 15 kHz!
    l1_15_rows = [
        {
            "uwDate": "2026/05/26",
            "uwTime": "10:00:00",
            "logicCellId": 101,
            "l2PhyCellInst": 0,
            "crnti": 50002,
            "frmNum": 0,
            "subFrmNum": 0,
            "slotId": 0,
            "symIdx": 10,
            "usrRsrp": -90.0,
            "preSinr": 15.0,
            "srsUeNiDb": -115.0,
        }
    ]
    l1_15_csv = _write_csv(tmp_path / "l1_15khz.csv", list(l1_15_rows[0].keys()), l1_15_rows)
    ds15, _ = ingest_dataset([str(l1_15_csv)], settings=settings, db=rt.db, dataset_id="ds_15_inh", scs_khz=15)
    l2_15_rows = [
        {
            "uwDate": "2026/05/26",
            "uwTime": f"10:00:{idx * 3:02d}",
            "logicCellId": 101,
            "l2PhyCellInst": 0,
            "crnti": 50002,
            "ambr": "1000M",
            "frmNum": frm,
            "subFrmNum": subf,
            "slotId": 0,
            "schErrCode": "0x0",
            "schType": "DRB",
            "tb0TbByteLength": 800,
            "allocRbNum": 40,
        }
        for idx, (frm, subf) in enumerate([(0, 0), (500, 0), (1020, 5), (5, 2), (510, 0), (900, 0), (20, 3)])
    ]
    l2_15_csv = _write_csv(tmp_path / "l2_15khz.csv", list(l2_15_rows[0].keys()), l2_15_rows)
    attach_l2_537_to_dataset([str(l2_15_csv)], settings=settings, db=rt.db, dataset_id=ds15.dataset_id)

    with open_session_duckdb(rt.db, dataset_ids=[ds15.dataset_id]) as (con, meta):
        assert meta["scs_khz"] == 15
        assert resolve_session_scs_khz(rt.db, con, [ds15.dataset_id], meta) == 15
        rows_15 = con.execute(
            "SELECT scs_khz, radio_slot FROM v_l2_537_valid ORDER BY file_row_id"
        ).fetchall()
        assert all(int(r[0]) == 15 for r in rows_15), rows_15
        slots_15 = [int(r[1]) for r in rows_15]
        # 15 kHz cycle_slots = 1024 * 10 = 10240
        assert slots_15 == [0, 5000, 10205, 10292, 15340, 19240, 20683], slots_15


# ---------------------------------------------------------------------------
# 2. v_segment_window wall-clock ASOF JOIN + v_l1_ue_sounding_round uwTime
# ---------------------------------------------------------------------------


def test_v72_v_segment_window_ts_asof_and_sounding_round_uwtime(tmp_path: Path) -> None:
    """Partial-overlap FD_J4-style capture (L1 10:00:00..10:01:00, L2 10:00:20..10:01:20 across 6 SFN cycles):
    - v_segment_window matches 100% of overlap rows despite SFN wraps & 20s start-cycle offset;
    - post-overlap L2 tail gets NULL L1 columns and in_l1_l2_overlap=False;
    - v_segment_window exposes all required L1/L2 KPIs + metadata + legacy prefixed columns;
    - v_l1_ue_sounding_round exposes raw uwTime via ARG_MIN;
    - Single-layer views retain 100% of full data."""
    settings, rt = _make_runtime(tmp_path / "ws_sw")
    base_sec = 10 * 3600

    # L1: 10:00:00..10:01:00 (61s, 1 row/s, 100 frames/s -> crosses ~6 SFN-1024 cycles!)
    l1_rows: list[dict[str, Any]] = []
    for s in range(0, 61):
        tot_frm = s * 100
        l1_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": f"{_hms_from_sec(base_sec + s)}.250",
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "crnti": 64001,
                "frmNum": tot_frm % 1024,
                "subFrmNum": 0,
                "slotId": 0,
                "symIdx": 10,
                "resourceId": 0,
                "freqUserRbNum": 48,
                "usrRsrp": -88.0,
                "preSinr": 16.0 if s < 40 else 8.0,
                "srsUeNiDb": -112.0,
                "postSinrPerUe[0]": 19.0 if s < 40 else 10.0,
                "instBfSinrGain[0]": 3.0 if s < 40 else 2.0,
                "codeUsrSpfFlag": 1,
            }
        )

    # L2: 10:00:20..10:01:20 (61s, starts 20s later -> ~2 SFN cycle start offset vs L1!)
    l2_rows: list[dict[str, Any]] = []
    for s in range(20, 81):
        tot_frm = s * 100
        l2_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": f"{_hms_from_sec(base_sec + s)}.500",
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "crnti": 64001,
                "ambr": "1000M",
                "frmNum": tot_frm % 1024,
                "slotNo": 10,
                "schErrCode": "0x0",
                "schType": "DRB",
                "weightTypeDlsch": "SRS",
                "suOrMuFlag": "SU",
                "suRank": 4,
                "schRank": 3,
                "cw0SuMcs": 22,
                "tb0SchMcs": 21,
                "tb0TbByteLength": 2400,
                "allocRbNum": 60,
                "bler": 0.05,
                "harqNackFlag": 0,
            }
        )

    l1_csv = _write_csv(tmp_path / "fd_j4_l1.csv", list(l1_rows[0].keys()), l1_rows)
    l2_csv = _write_csv(tmp_path / "fd_j4_l2.csv", list(l2_rows[0].keys()), l2_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_fd_j4", display_name="FD_J4")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)
    mounts = [SessionDatasetMount(session_id="s_j4", dataset_id=ds.dataset_id, role_arm="A", display_label="Arm A")]

    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id], mounts=mounts) as (con, meta):
        # Single-layer views retain 100% of their full rows (never truncated!)
        assert con.execute("SELECT COUNT(*) FROM v_l1_srs_valid").fetchone()[0] == 61
        assert con.execute("SELECT COUNT(*) FROM v_l2_537_valid").fetchone()[0] == 61

        # v_l1_ue_sounding_round exposes raw uwTime with sub-second precision
        sr_cols = {str(r[0]) for r in con.execute("DESCRIBE v_l1_ue_sounding_round").fetchall()}
        assert "uwTime" in sr_cols, sr_cols
        sr_uwt = [r[0] for r in con.execute("SELECT uwTime FROM v_l1_ue_sounding_round ORDER BY ts_epoch_ms LIMIT 3").fetchall()]
        assert sr_uwt[0] == "10:00:00.250", sr_uwt

        # v_segment_window exposes required metadata + full core L2 & L1 KPIs + legacy prefixed names
        sw_cols = {str(r[0]) for r in con.execute("DESCRIBE v_segment_window").fetchall()}
        expected_cols = {
            "role_arm", "alias_label", "ambr", "ts_epoch_ms", "wall_time_hms", "in_l1_l2_overlap",
            "suRank", "schRank", "cw0SuMcs", "tb0SchMcs", "tb0TbByteLength", "tb_total_bytes",
            "allocRbNum", "se_byte_per_rb", "bler", "bler_pct", "schErrCode", "schType",
            "weightTypeDlsch", "suOrMuFlag", "harqNackFlag",
            "usrRsrp", "preSinr", "srsUeNiDb", "postSinrPerUe[0]", "instBfSinrGain[0]", "codeUsrSpfFlag",
            "l1_srs__preSinr", "l2_537__suRank",
        }
        missing = expected_cols - sw_cols
        assert not missing, f"v_segment_window missing columns: {missing}"

        # Overlap window (10:00:20..10:01:00 = 40 rows at .500 except 10:01:00.500 > l1_max 10:01:00.250)
        matched_in_ov = con.execute(
            "SELECT COUNT(*) FROM v_segment_window WHERE wall_time_hms >= '10:00:20' AND wall_time_hms <= '10:00:59' AND preSinr IS NOT NULL"
        ).fetchone()[0]
        assert matched_in_ov == 40, f"Expected all 40 overlap rows matched across 6 SFN cycles, got {matched_in_ov}"

        # Post-L1 tail (10:01:01..10:01:20) MUST NOT get stale L1 matches!
        stale_tail = con.execute(
            "SELECT COUNT(*) FROM v_segment_window WHERE wall_time_hms >= '10:01:01' AND (preSinr IS NOT NULL OR in_l1_l2_overlap)"
        ).fetchone()[0]
        assert stale_tail == 0, f"Stale L1 rows leaked into post-overlap L2 tail: {stale_tail}"

        # Verify role_arm & preSinr step at 10:00:40 properly reflected in v_segment_window
        early_pre = con.execute(
            "SELECT AVG(preSinr), MIN(role_arm) FROM v_segment_window WHERE wall_time_hms BETWEEN '10:00:20' AND '10:00:39'"
        ).fetchone()
        late_pre = con.execute(
            "SELECT AVG(preSinr) FROM v_segment_window WHERE wall_time_hms BETWEEN '10:00:40' AND '10:00:59'"
        ).fetchone()
        assert early_pre[0] == pytest.approx(16.0, abs=0.01)
        assert early_pre[1] == "A"
        assert late_pre[0] == pytest.approx(8.0, abs=0.01)


# ---------------------------------------------------------------------------
# 3. audit_confounders on L2 target (target_col alias & L1 preSinr stratification)
# ---------------------------------------------------------------------------


def test_v72_audit_confounders_l2_target_col_and_presinr_stratification(tmp_path: Path) -> None:
    """audit_confounders accepts target_col alias, stratifies L2 target by time-matched L1 preSinr
    via v_segment_window, detects L2 Simpson reversal directly, and keeps companion_l1_simpson
    non-clobbering when L2 target does not itself reverse."""
    _, rt = _make_runtime(tmp_path / "ws_conf")

    def _build_ab_pair(prefix: str, tb_a_strong: int, tb_a_weak: int, tb_b_strong: int, tb_b_weak: int) -> tuple[list[str], list[SessionDatasetMount]]:
        ds_ids: list[str] = []
        mounts: list[SessionDatasetMount] = []
        for arm, strong_n, weak_n, post_s, post_w, tbs, tbw in (
            ("A", 40, 10, 22.0, 6.0, tb_a_strong, tb_a_weak),
            ("B", 10, 40, 24.0, 9.0, tb_b_strong, tb_b_weak),
        ):
            l1_rows: list[dict[str, Any]] = []
            l2_rows: list[dict[str, Any]] = []
            idx = 0
            for cnt, pre_v, post_v, rsrp_v, tb_v in (
                (strong_n, 20.0, post_s, -80.0, tbs),
                (weak_n, 4.0, post_w, -104.0, tbw),
            ):
                for _ in range(cnt):
                    ts = f"09:10:{idx % 60:02d}"
                    l1_rows.append(
                        {
                            "time": ts,
                            "logicCellId": 101,
                            "l2PhyCellInst": 1,
                            "crnti": 20001 + (idx % 4),
                            "bwpId": 0,
                            "frm": 100 + idx // 20,
                            "subFrm": (idx % 20) // 2,
                            "slot": idx % 2,
                            "symIdx": 10,
                            "resourceId": idx % 2,
                            "freqUserRbNum": 48,
                            "usrRsrp": rsrp_v,
                            "srsUeNiDb": -105.0,
                            "preSinr": pre_v,
                            "postSinrPerUe[0]": post_v,
                            "instBfSinrGain[0]": post_v - pre_v,
                        }
                    )
                    l2_rows.append(
                        {
                            "time": ts,
                            "logicCellId": 101,
                            "l2PhyCellInst": 1,
                            "crnti": 20001 + (idx % 4),
                            "ambr": "1000M",
                            "tb0TbByteLength": tb_v,
                            "allocRbNum": 50,
                            "suRank": 2,
                            "schRank": 2,
                            "cw0SuMcs": 18,
                            "tb0SchMcs": 18,
                            "tb0AckNack": 0,
                        }
                    )
                    idx += 1
            l1_csv = _write_csv(tmp_path / f"{prefix}_{arm}_l1.csv", list(l1_rows[0].keys()), l1_rows)
            l2_csv = _write_csv(tmp_path / f"{prefix}_{arm}_l2.csv", list(l2_rows[0].keys()), l2_rows)
            ds, _ = ingest_dataset([str(l1_csv)], settings=rt.settings, db=rt.db, display_name=f"{prefix}_{arm}")
            attach_l2_537_to_dataset([str(l2_csv)], settings=rt.settings, db=rt.db, dataset_id=ds.dataset_id)
            ds_ids.append(ds.dataset_id)
            mounts.append(SessionDatasetMount(session_id=f"sess_{prefix}", dataset_id=ds.dataset_id, role_arm=arm, label=f"Arm {arm}"))
        return ds_ids, mounts

    # Case A: L2 tb0TbByteLength ITSELF exhibits Simpson reversal under L1 preSinr
    # Arm A: 80% * 2000 + 20% * 400 -> overall p50=2000, mean=1680
    # Arm B: 20% * 2400 + 80% * 600 -> overall p50=600, mean=960 (overall B - A < 0!)
    # Within strong preSinr=20: B-A = +400 > 0; within weak preSinr=4: B-A = +200 > 0!
    ds_rev, mounts_rev = _build_ab_pair("l2rev", 2000, 400, 2400, 600)
    art_rev = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "view": "v_l2_537_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_col": "tb0TbByteLength",  # test target_col alias!
        },
        dataset_ids=ds_rev,
        mounts=mounts_rev,
    )
    sd_rev = art_rev.summary_dict
    assert sd_rev["target_metric"] == "tb0TbByteLength", sd_rev
    assert str(sd_rev["strata_col"]).lower() == "presinr", sd_rev
    assert sd_rev["cross_layer_l2_stratified"] is True, sd_rev
    assert sd_rev["strat_source_view"] == "v_segment_window", sd_rev
    assert sd_rev["overall_diff_p50"] < 0 and sd_rev["stratified_diff_p50"] > 0, sd_rev
    assert sd_rev["simpson_reversal"] is True, sd_rev
    assert len(sd_rev["strata_summary"]) == 2, sd_rev["strata_summary"]
    assert all(st["diff_p50"] > 0 for st in sd_rev["strata_summary"]), sd_rev["strata_summary"]

    # Case B: L2 tb0TbByteLength is constant per arm (no L2 reversal), while L1 postSinrPerUe[0] reverses
    # -> companion_l1_simpson triggers, BUT primary target_metric/strata_summary/stratified_diff_* MUST stay L2!
    ds_comp, mounts_comp = _build_ab_pair("l2comp", 1288, 1288, 1044, 1044)
    art_comp = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "view": "v_l2_537_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_col": "tb0TbByteLength",
        },
        dataset_ids=ds_comp,
        mounts=mounts_comp,
    )
    sd_comp = art_comp.summary_dict
    assert sd_comp["target_metric"] == "tb0TbByteLength", sd_comp
    assert str(sd_comp["strata_col"]).lower() == "presinr", sd_comp
    assert sd_comp["stratified_diff_p50"] == pytest.approx(-244.0, abs=1e-3), sd_comp
    assert sd_comp["simpson_reversal"] is True, sd_comp
    assert isinstance(sd_comp.get("companion_l1_simpson"), dict), sd_comp
    assert sd_comp["companion_l1_simpson"]["target_metric"] == "postSinrPerUe[0]"
    assert sd_comp["companion_l1_simpson"]["stratified_diff_p50"] > 0


# ---------------------------------------------------------------------------
# 4. Joint L1+L2: Decision 1 (Dual-Caliber), Decision 2 (Strict Overlap),
#    and Per-CRNTI Breakdown + Multi-UE Conflation Warning
# ---------------------------------------------------------------------------


def test_v72_joint_dual_caliber_overlap_and_per_crnti_conflation(tmp_path: Path) -> None:
    """Validates Decision 1 (Option A dual-caliber valid + full DRB), Decision 2 (strict L1∩L2
    overlap cropping + full range reporting with untruncated single-layer views), and per_crnti
    conflation separation (FD07 60001 high-NI/high-BLER vs 60002 clean-NI/rank-scissors)."""
    settings, rt = _make_runtime(tmp_path / "ws_joint_v72")
    base_sec = 10 * 3600

    # L1: 10:00:00..10:01:00 (2 concurrent UEs: 60001 NI=-92dBm, 60002 NI=-113dBm)
    l1_rows: list[dict[str, Any]] = []
    for s in range(0, 61):
        tot_frm = s * 100
        for crnti, ni_v, sinr_v, rsrp_v in ((60001, -92.0, 5.0, -90.0), (60002, -113.0, 22.0, -85.0)):
            l1_rows.append(
                {
                    "uwDate": "2026/05/26",
                    "uwTime": _hms_from_sec(base_sec + s),
                    "frmNum": tot_frm % 1024,
                    "slotNum": 0,
                    "logicCellId": 101,
                    "crnti": crnti,
                    "bwpId": 0,
                    "bwpReConfigFlag": 0,
                    "resourceDtxStatus": 0,
                    "codeUsrSpfFlag": 1,
                    "usrRsrp": rsrp_v,
                    "preSinr": sinr_v,
                    "srsUeNiDb": ni_v,
                    "cheReliaRho[0]": 26214,
                    "cheReliaRho[1]": 22937,
                    "instBfSinrGain[0]": 3.0,
                    "instBfSinrGain[1]": 2.0,
                    "portFreqRsrpUser[0]": rsrp_v,
                    "portFreqRsrpUser[1]": rsrp_v,
                    "portFreqRsrpUser[2]": rsrp_v,
                    "portFreqRsrpUser[3]": rsrp_v,
                }
            )

    # L2: 10:00:20..10:01:20 (same AMBR=1000M for both concurrent CRNTIs!)
    # Overlap is strictly [10:00:20, 10:01:00] = 41 seconds (duration 40.0s, overlap_ratio = 40/80 = 0.5).
    # Inside overlap (s=20..60, 41 rows per UE):
    # - 60001: 1 out of 3 rows has schErrCode=0x1 & harqNackFlag=1 (high BLER ~34.15%), suRank=3, schRank=3
    # - 60002: all schErrCode=0x0 & harqNackFlag=0 (BLER=0%), suRank=4, schRank=1 (rank scissors gap=3.0!)
    # Outside overlap (s=61..80): extreme dummy values tb=50000 to prove they are cropped out of joint KPIs!
    l2_rows: list[dict[str, Any]] = []
    for s in range(20, 81):
        in_ov = s <= 60
        is_err_60001 = ((s - 20) % 3 == 0)
        l2_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": _hms_from_sec(base_sec + s),
                "tti": s * 2000,
                "frmNum": (s * 100) % 1024,
                "logicCellId": 101,
                "ambr": "1000M",
                "crnti": 60001,
                "schErrCode": "0x1" if (in_ov and is_err_60001) else "0x0",
                "schType": "DRB",
                "tb0TbByteLength": (500 if is_err_60001 else 1500) if in_ov else 50000,
                "allocRbNum": 50,
                "weightTypeDlsch": "SRS",
                "suOrMuFlag": "SU",
                "suRank": 3,
                "schRank": 3 if not (in_ov and is_err_60001) else 1,
                "cw0SuMcs": 18,
                "tb0SchMcs": 16 if not (in_ov and is_err_60001) else 8,
                "harqNackFlag": 1 if (in_ov and is_err_60001) else 0,
            }
        )
        l2_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": _hms_from_sec(base_sec + s),
                "tti": s * 2000 + 1,
                "frmNum": (s * 100) % 1024,
                "logicCellId": 101,
                "ambr": "1000M",
                "crnti": 60002,
                "schErrCode": "0x0",
                "schType": "DRB",
                "tb0TbByteLength": 1000 if in_ov else 50000,
                "allocRbNum": 50,
                "weightTypeDlsch": "SRS",
                "suOrMuFlag": "SU",
                "suRank": 4,
                "schRank": 1,
                "cw0SuMcs": 22,
                "tb0SchMcs": 20,
                "harqNackFlag": 0,
            }
        )

    l1_csv = _write_csv(tmp_path / "j_l1.csv", list(l1_rows[0].keys()), l1_rows)
    l2_csv = _write_csv(tmp_path / "j_l2.csv", list(l2_rows[0].keys()), l2_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_fd07_j4", display_name="FD07_J4")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    art, _ = run_joint_ambr_analysis(rt, dataset_ids=[ds.dataset_id])
    sd = art.summary_dict

    # Decision 2: strict overlap window & full ranges reported
    ov = sd["overlap_window"]
    assert ov["has_overlap"] is True and ov["is_partial_overlap"] is True
    assert ov["start_hms"] == "10:00:20" and ov["end_hms"] == "10:01:00"
    assert ov["duration_s"] == pytest.approx(40.0, abs=1e-3)
    assert ov["overlap_ratio"] == pytest.approx(0.5, abs=1e-3)
    assert sd["l1_full_range"]["start_hms"] == "10:00:00" and sd["l1_full_range"]["end_hms"] == "10:01:00"
    assert sd["l2_full_range"]["start_hms"] == "10:00:20" and sd["l2_full_range"]["end_hms"] == "10:01:20"
    assert any("overlap_window.duration_s" in k for k in art.claimable_metrics)

    # Strict L1 cropping (NO ±2000ms leakage from 10:00:18~10:00:19 -> exact 41 rows per UE = 82 rows total!)
    l1_sum = sd["datasets"][ds.dataset_id]["l1_summary"]["1000M"]
    assert l1_sum["matched_srs_rows"] == 82, l1_sum

    # Strict L2 cropping (41 rows per UE = 82 all_drb_rows; 10:01:01..10:01:20 dummy tb=50000 NOT included!)
    kpi = sd["datasets"][ds.dataset_id]["l2_kpis"]["1000M"]
    assert kpi["all_drb_rows"] == 82, kpi
    # For 60001 inside s=20..60 (41 rows): indices 0,3,6,...,39 -> 14 error rows, 27 valid rows.
    # For 60002 inside s=20..60 (41 rows): 0 error rows, 41 valid rows. Total valid = 68.
    assert kpi["valid_drb_rows"] == 68, kpi
    assert kpi["sch_err_rows"] == 14
    assert kpi["sch_err_ratio_pct"] == pytest.approx(14 / 82 * 100.0, abs=0.05)
    assert kpi["bler_pct"] == pytest.approx(14 / 82 * 100.0, abs=0.05)
    assert kpi["harq_nack_ratio_pct"] == pytest.approx(14 / 82 * 100.0, abs=0.05)
    assert kpi["spectral_efficiency"] < 30.0  # proves 50000-byte post-overlap rows were cropped!
    assert kpi["all_drb_spectral_efficiency"] < kpi["spectral_efficiency"]
    assert kpi["all_drb_mean_schRank"] < kpi["mean_schRank"]
    assert kpi["all_drb_mean_tb0SchMcs"] < kpi["mean_tb0SchMcs"]
    assert any("[DUAL_CALIBER]" in lim for lim in art.limitations)

    # Per-CRNTI separation & multi-UE conflation warning
    l2_pc = kpi["per_crnti"]
    l1_pc = l1_sum["per_crnti"]
    assert set(l2_pc.keys()) == {"60001", "60002"}
    assert set(l1_pc.keys()) == {"60001", "60002"}
    assert l2_pc["60001"]["bler_pct"] == pytest.approx(14 / 41 * 100.0, abs=0.05)
    assert l2_pc["60002"]["bler_pct"] == pytest.approx(0.0, abs=0.01)
    assert l2_pc["60002"]["mean_suRank"] == pytest.approx(4.0, abs=0.01)
    assert l2_pc["60002"]["mean_schRank"] == pytest.approx(1.0, abs=0.01)
    assert l2_pc["60002"]["mean_rank_gap"] == pytest.approx(3.0, abs=0.01)
    assert l2_pc["60002"]["rank_scissors_flag"] is True
    assert l2_pc["60001"]["rank_scissors_flag"] is False
    assert l1_pc["60001"]["linear_mean_srsUeNiDb"] == pytest.approx(-92.0, abs=0.05)
    assert l1_pc["60002"]["linear_mean_srsUeNiDb"] == pytest.approx(-113.0, abs=0.05)
    assert any("[MULTI_UE_CONFLATION]" in lim for lim in art.limitations)
    assert len(sd["multi_ue_conflation_warnings"]) == 1
    assert sd["multi_ue_conflation_warnings"][0]["concurrent_overlap"] is True
    assert "60002" in sd["multi_ue_conflation_warnings"][0]["scissors_crntis"]
    assert f"$.datasets.{ds.dataset_id}.l2_kpis.1000M.per_crnti.60002.mean_rank_gap" in art.claimable_metrics
    assert f"$.datasets.{ds.dataset_id}.l1_summary.1000M.per_crnti.60001.linear_mean_srsUeNiDb" in art.claimable_metrics

    # Single-layer views still contain 100% of full data!
    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id]) as (con, _):
        assert con.execute("SELECT COUNT(*) FROM v_l1_srs_valid").fetchone()[0] == 122
        assert con.execute("SELECT COUNT(*) FROM v_l2_537_valid").fetchone()[0] == 122


# ---------------------------------------------------------------------------
# 5. compare_joint_ambr_ab linear power means & A/B env confounder surfacing
# ---------------------------------------------------------------------------


def test_v72_joint_ab_linear_means_and_env_confounder_surfacing(tmp_path: Path) -> None:
    """compare_joint_ambr_ab uses linear_mean_usrRsrp & linear_mean_srsUeNiDb (while keeping mean_*
    compat keys), surfaces A/B env_alignment_notes/confounder warnings in highlights & limitations,
    and preserves the exact 6 legacy A/B chart tags."""
    settings, rt = _make_runtime(tmp_path / "ws_ab_lin")

    def _lin_db(vals: list[float]) -> float:
        return round(10.0 * math.log10(sum(10.0 ** (v / 10.0) for v in vals) / len(vals)), 4)

    # Arm A has bimodal RSRP (-80, -100) -> arith=-90.0 vs linear=-82.9671; NI (-90, -110) -> linear=-92.9671
    # Arm B has uniform RSRP (-90, -90) -> linear=-90.0; NI (-115, -115) -> linear=-115.0
    # Note: arithmetic delta for RSRP would be 0.0 dB (missed!), whereas true linear power delta is -7.03 dB (caught!)
    l1_a = [
        {"uwDate": "2026/05/26", "uwTime": "10:00:01", "frmNum": 5, "slotNum": 0, "logicCellId": 101, "crnti": 1001, "bwpId": 0, "bwpReConfigFlag": 0, "resourceDtxStatus": 0, "codeUsrSpfFlag": 0, "usrRsrp": -80.0, "preSinr": 12.0, "srsUeNiDb": -90.0, "cheReliaRho[0]": 22000, "cheReliaRho[1]": 20000, "instBfSinrGain[0]": 2.0, "instBfSinrGain[1]": 1.5, "portFreqRsrpUser[0]": -80.0, "portFreqRsrpUser[1]": -80.0, "portFreqRsrpUser[2]": -80.0, "portFreqRsrpUser[3]": -80.0},
        {"uwDate": "2026/05/26", "uwTime": "10:00:02", "frmNum": 6, "slotNum": 0, "logicCellId": 101, "crnti": 1001, "bwpId": 0, "bwpReConfigFlag": 0, "resourceDtxStatus": 0, "codeUsrSpfFlag": 0, "usrRsrp": -100.0, "preSinr": 12.0, "srsUeNiDb": -110.0, "cheReliaRho[0]": 22000, "cheReliaRho[1]": 20000, "instBfSinrGain[0]": 2.0, "instBfSinrGain[1]": 1.5, "portFreqRsrpUser[0]": -100.0, "portFreqRsrpUser[1]": -100.0, "portFreqRsrpUser[2]": -100.0, "portFreqRsrpUser[3]": -100.0},
    ]
    l2_a = [
        {"uwDate": "2026/05/26", "uwTime": "10:00:01", "tti": 100, "frmNum": 5, "logicCellId": 101, "ambr": "1000", "crnti": 1001, "schErrCode": "0x0", "schType": "DRB", "tb0TbByteLength": 1000, "allocRbNum": 50, "weightTypeDlsch": "SRS", "suOrMuFlag": "SU", "suRank": 2, "schRank": 2, "cw0SuMcs": 18, "tb0SchMcs": 17},
        {"uwDate": "2026/05/26", "uwTime": "10:00:02", "tti": 120, "frmNum": 6, "logicCellId": 101, "ambr": "1000", "crnti": 1001, "schErrCode": "0x0", "schType": "DRB", "tb0TbByteLength": 1000, "allocRbNum": 50, "weightTypeDlsch": "SRS", "suOrMuFlag": "SU", "suRank": 2, "schRank": 2, "cw0SuMcs": 18, "tb0SchMcs": 17},
    ]
    l1_b = [
        {"uwDate": "2026/05/26", "uwTime": "10:05:01", "frmNum": 5, "slotNum": 0, "logicCellId": 101, "crnti": 2001, "bwpId": 0, "bwpReConfigFlag": 0, "resourceDtxStatus": 0, "codeUsrSpfFlag": 1, "usrRsrp": -90.0, "preSinr": 12.0, "srsUeNiDb": -115.0, "cheReliaRho[0]": 26000, "cheReliaRho[1]": 24000, "instBfSinrGain[0]": 4.5, "instBfSinrGain[1]": 3.5, "portFreqRsrpUser[0]": -90.0, "portFreqRsrpUser[1]": -90.0, "portFreqRsrpUser[2]": -90.0, "portFreqRsrpUser[3]": -90.0},
        {"uwDate": "2026/05/26", "uwTime": "10:05:02", "frmNum": 6, "slotNum": 0, "logicCellId": 101, "crnti": 2001, "bwpId": 0, "bwpReConfigFlag": 0, "resourceDtxStatus": 0, "codeUsrSpfFlag": 1, "usrRsrp": -90.0, "preSinr": 12.0, "srsUeNiDb": -115.0, "cheReliaRho[0]": 26000, "cheReliaRho[1]": 24000, "instBfSinrGain[0]": 4.5, "instBfSinrGain[1]": 3.5, "portFreqRsrpUser[0]": -90.0, "portFreqRsrpUser[1]": -90.0, "portFreqRsrpUser[2]": -90.0, "portFreqRsrpUser[3]": -90.0},
    ]
    l2_b = [
        {"uwDate": "2026/05/26", "uwTime": "10:05:01", "tti": 100, "frmNum": 5, "logicCellId": 101, "ambr": "1000", "crnti": 2001, "schErrCode": "0x0", "schType": "DRB", "tb0TbByteLength": 1500, "allocRbNum": 50, "weightTypeDlsch": "SRS", "suOrMuFlag": "SU", "suRank": 3, "schRank": 3, "cw0SuMcs": 22, "tb0SchMcs": 21},
        {"uwDate": "2026/05/26", "uwTime": "10:05:02", "tti": 120, "frmNum": 6, "logicCellId": 101, "ambr": "1000", "crnti": 2001, "schErrCode": "0x0", "schType": "DRB", "tb0TbByteLength": 1500, "allocRbNum": 50, "weightTypeDlsch": "SRS", "suOrMuFlag": "SU", "suRank": 3, "schRank": 3, "cw0SuMcs": 22, "tb0SchMcs": 21},
    ]

    ds_a, _ = ingest_dataset([str(_write_csv(tmp_path / "ab_l1_a.csv", list(l1_a[0].keys()), l1_a))], settings=settings, db=rt.db, dataset_id="ds_lin_a", display_name="A")
    ds_b, _ = ingest_dataset([str(_write_csv(tmp_path / "ab_l1_b.csv", list(l1_b[0].keys()), l1_b))], settings=settings, db=rt.db, dataset_id="ds_lin_b", display_name="B")
    attach_l2_537_to_dataset([str(_write_csv(tmp_path / "ab_l2_a.csv", list(l2_a[0].keys()), l2_a))], settings=settings, db=rt.db, dataset_id=ds_a.dataset_id)
    attach_l2_537_to_dataset([str(_write_csv(tmp_path / "ab_l2_b.csv", list(l2_b[0].keys()), l2_b))], settings=settings, db=rt.db, dataset_id=ds_b.dataset_id)

    art, chart_arts = run_joint_ambr_analysis(rt, dataset_ids=[ds_a.dataset_id, ds_b.dataset_id])
    sd = art.summary_dict
    ab_item = sd["ab_comparison"]["per_ambr"]["1000"]

    expected_a_rsrp_lin = _lin_db([-80.0, -100.0])
    expected_a_ni_lin = _lin_db([-90.0, -110.0])

    # Summary preserves arithmetic mean_* for legacy compat AND exposes linear_mean_*
    assert sd["datasets"][ds_a.dataset_id]["l1_summary"]["1000"]["mean_usrRsrp"] == pytest.approx(-90.0, abs=1e-4)
    assert sd["datasets"][ds_a.dataset_id]["l1_summary"]["1000"]["linear_mean_usrRsrp"] == pytest.approx(expected_a_rsrp_lin, abs=1e-3)
    assert sd["datasets"][ds_a.dataset_id]["l1_summary"]["1000"]["linear_mean_portFreqRsrpUser_0"] == pytest.approx(expected_a_rsrp_lin, abs=1e-3)

    # compare_joint_ambr_ab uses linear power means & detects the -7.03 dB RSRP shift that arithmetic mean missed!
    assert ab_item["l1_diffs"]["linear_mean_usrRsrp"]["a"] == pytest.approx(expected_a_rsrp_lin, abs=1e-3)
    assert ab_item["l1_diffs"]["linear_mean_usrRsrp"]["delta"] == pytest.approx(-90.0 - expected_a_rsrp_lin, abs=1e-2)
    assert ab_item["l1_diffs"]["mean_usrRsrp"]["a"] == pytest.approx(expected_a_rsrp_lin, abs=1e-3)
    assert ab_item["l1_diffs"]["linear_mean_srsUeNiDb"]["a"] == pytest.approx(expected_a_ni_lin, abs=1e-3)
    assert ab_item["has_env_imbalance"] is True
    assert any("usrRsrp" in w for w in ab_item["env_warnings"])
    assert any("srsUeNiDb" in w for w in ab_item["env_warnings"])

    # Surfaced prominently in limitations & brief_highlights
    assert any("[ENV_CONFOUNDER]" in lim for lim in art.limitations), art.limitations
    assert "环境混杂预警" in art.brief_highlights, art.brief_highlights
    assert len(sd["env_confounder_warnings"]) >= 2

    # Preserves exact 6 legacy A/B chart tags
    tags = [c.summary_dict["chart_tag"] for c in chart_arts]
    assert tags == ["l2_rank_ab", "l2_mcs_ab", "l1_rho_ab", "l1_bfgain_ab", "l1_port_rsrp_ab", "ab_metric_change"]


# ---------------------------------------------------------------------------
# 6. 15 kHz SCS parameterization across stat_tools, analyze_series, joint_analysis
# ---------------------------------------------------------------------------


def test_v72_15khz_scs_parameterization_end_to_end(tmp_path: Path) -> None:
    """Verify scs_khz=15 is resolved and propagated across analyze_series (changepoint & coupling),
    stat_tools (domain_workflow changepoint & tdd_cli charts), and joint_analysis."""
    settings, rt = _make_runtime(tmp_path / "ws_scs15")
    base_sec = 9 * 3600

    # 15 kHz L1 capture: 10 slots/frame, 1 slot/subframe; clear step drop in preSinr at idx=30
    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []
    for idx in range(60):
        frm = (100 + idx * 5) % 1024
        subf = idx % 10
        wt = _hms_from_sec(base_sec + idx)
        sinr_v = 20.0 if idx < 30 else 6.0
        ni_v = -115.0 if idx < 30 else -98.0
        l1_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": wt,
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "crnti": 30001,
                "frmNum": frm,
                "subFrmNum": subf,
                "slotId": 0,
                "symIdx": 10 if idx % 2 == 0 else 12,
                "ktcIdx": 0,
                "freqUserRbStart": 0,
                "freqUserRbNum": 48,
                "bwpId": 0,
                "bwpReConfigFlag": 0,
                "resourceDtxStatus": 0,
                "codeUsrSpfFlag": 1,
                "usrRsrp": -85.0,
                "preSinr": sinr_v,
                "srsUeNiDb": ni_v,
                "cheReliaRho[0]": 26000,
                "cheReliaRho[1]": 24000,
                "instBfSinrGain[0]": 4.0 if idx < 30 else 1.0,
                "instBfSinrGain[1]": 3.0 if idx < 30 else 0.5,
                "portFreqRsrpUser[0]": -85.0,
                "portFreqRsrpUser[1]": -85.0,
                "portFreqRsrpUser[2]": -85.0,
                "portFreqRsrpUser[3]": -85.0,
            }
        )
        l2_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": wt,
                "logicCellId": 101,
                "l2PhyCellInst": 0,
                "crnti": 30001,
                "ambr": "500M",
                "frmNum": frm,
                "subFrmNum": subf,
                "slotId": 0,
                "schErrCode": "0x0",
                "schType": "DRB",
                "weightTypeDlsch": "SRS",
                "suOrMuFlag": "SU",
                "suRank": 2,
                "schRank": 2,
                "cw0SuMcs": 20,
                "tb0SchMcs": 19,
                "tb0TbByteLength": 1200,
                "allocRbNum": 48,
            }
        )

    l1_csv = _write_csv(tmp_path / "scs15_l1.csv", list(l1_rows[0].keys()), l1_rows)
    l2_csv = _write_csv(tmp_path / "scs15_l2.csv", list(l2_rows[0].keys()), l2_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_scs15_e2e", scs_khz=15)
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    # 1) analyze_series changepoint & coupling
    art_cp = run_analyze_series(rt, op="changepoint", dataset_ids=[ds.dataset_id], metrics=["preSinr"])
    assert art_cp.summary_dict["scs_khz"] == 15
    art_coup = run_analyze_series(rt, op="coupling", dataset_ids=[ds.dataset_id], metrics=["preSinr"], scan_all=True)
    assert art_coup.summary_dict["scs_khz"] == 15

    # 2) stat_tools domain_workflow changepoint & tdd_cli with where_sql -> child ChartSpecs must have scs_khz=15!
    art_wf_cp = run_stat_tool(
        rt,
        op="domain_workflow",
        params={"workflow": "changepoint", "metrics": ["preSinr"], "where_sql": "crnti = 30001"},
        dataset_ids=[ds.dataset_id],
    )
    cp_chart_ids = art_wf_cp.summary_dict.get("child_chart_artifact_ids") or []
    assert len(cp_chart_ids) >= 1, art_wf_cp.summary_dict
    for cid in cp_chart_ids:
        spec = ChartSpec.model_validate(rt.load_chart_spec(cid))
        assert spec.scs_khz == 15, f"changepoint chart spec had scs_khz={spec.scs_khz}, expected 15"

    art_wf_cli = run_stat_tool(
        rt,
        op="domain_workflow",
        params={"workflow": "tdd_cli", "metric": "srsUeNiDb", "where_sql": "crnti = 30001"},
        dataset_ids=[ds.dataset_id],
    )
    cli_chart_ids = art_wf_cli.summary_dict.get("child_chart_artifact_ids") or []
    assert len(cli_chart_ids) >= 1, art_wf_cli.summary_dict
    for cid in cli_chart_ids:
        spec = ChartSpec.model_validate(rt.load_chart_spec(cid))
        assert spec.scs_khz == 15, f"tdd_cli chart spec had scs_khz={spec.scs_khz}, expected 15"

    # 3) joint_analysis propagates scs_khz=15 to summary_dict and all chart specs
    art_j, j_charts = run_joint_ambr_analysis(rt, dataset_ids=[ds.dataset_id])
    assert art_j.summary_dict["scs_khz"] == 15
    assert len(j_charts) >= 1
    for ca in j_charts:
        spec = ChartSpec.model_validate(rt.load_chart_spec(ca.artifact_id))
        assert spec.scs_khz == 15, f"joint chart spec had scs_khz={spec.scs_khz}, expected 15"
