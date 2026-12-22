"""V-76 Track 3 regression & unit tests:
1. Fail-soft `_mount_focus_cohort_views` preserving workspace metadata & recording `focus_cohort_warning`.
2. Breakpoint 6 + Boundary Addition #1: `FD_J4`-style partial-overlap multi-cycle L1+L2 `radio_slot`
   cycle anchoring at BOTH `attach_l2_537_to_dataset` ingest AND dual-independent-dataset `open_session_duckdb` mount
   (positive offset, negative offset, midnight wraparound ±86400s, and pre-existing unaligned Parquet).
3. Breakpoint 5: True observation sample size (`N`) in `RANK_SUBGROUPS`, `domain_workflow:tdd_cli`,
   and `t0_comutation_scanner` (zero group-count / switch-count / UE-count stamping).
4. Breakpoint 6: Schema-driven auto view selection in `audit_confounders` and `compare_groups` when `view` is omitted.
5. Breakpoint 6: `_clean_zh_name`, `sql_col_ref`, `fmt_col_zh`, `catalog`/`store` TBD suppression,
   and clean/valid `drilldown_candidates` across `stat_tools`, `anchor_detector`, and `t0_comutation_scanner`.
"""

from __future__ import annotations

import csv
import re
from pathlib import Path
from typing import Any

import duckdb
import pytest

from srs_agent.config import AppSettings, load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.etl_l2_537 import (
    attach_l2_537_to_dataset,
    build_l2_cycle_offset_sql,
    compute_l2_cycle_offset_by_cell,
)
from srs_agent.knowledge.catalog import KnowledgeCatalog, _clean_zh_name, fmt_col_zh, sql_col_ref
from srs_agent.knowledge.store import HybridKnowledgeStore
from srs_agent.schemas import ComputeStatsOp, SessionDatasetMount
from srs_agent.tools.compute_stats import run_compute_stats
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool


def _make_runtime(tmp_path: Path) -> tuple[AppSettings, ToolRuntime]:
    repo_root = Path(__file__).resolve().parents[1]
    settings = load_settings(workspace_dir=tmp_path / "ws", knowledge_dir=repo_root / "knowledge_assets")
    settings.ensure_dirs()
    return settings, ToolRuntime(settings)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return path


def _fmt_hms(total_sec: float) -> str:
    sec_day = total_sec % 86400.0
    h = int(sec_day // 3600)
    m = int((sec_day % 3600) // 60)
    s = sec_day % 60.0
    return f"{h:02d}:{m:02d}:{s:06.3f}"


def _build_l1_cycle_rows(
    *,
    start_sec: float,
    num_cycles: int,
    steps_per_cycle: int = 8,
    cell_id: int = 0,
    phy_inst: int = 0,
    crnti: int = 1001,
    include_date: bool = True,
    date_str: str = "2026-06-01",
    pre_sinr: float = 15.0,
    post_sinr: float = 18.0,
) -> list[dict[str, Any]]:
    """Build realistic multi-cycle L1 SRS rows at 30 kHz SCS (20480 slots / 10.24s per cycle)."""
    rows: list[dict[str, Any]] = []
    cycle_slots = 20480
    slot_sec = 0.0005
    step_slots = cycle_slots // steps_per_cycle
    for cyc in range(num_cycles):
        for st in range(steps_per_cycle):
            abs_slot = cyc * cycle_slots + st * step_slots
            slot_in_cyc = abs_slot % cycle_slots
            frm = slot_in_cyc // 20
            rem = slot_in_cyc % 20
            subf = rem // 2
            slot_id = rem % 2
            t_sec = start_sec + abs_slot * slot_sec
            day_offset = int(t_sec // 86400.0) - int(start_sec // 86400.0)
            row: dict[str, Any] = {
                "uwTime": _fmt_hms(t_sec),
                "logicCellId": cell_id,
                "l2PhyCellInst": phy_inst,
                "frmNum": frm,
                "subFrmNum": subf,
                "slotId": slot_id,
                "crnti": crnti,
                "resourceId": 0,
                "symIdx": 10,
                "ktcIdx": 0,
                "bwpId": 0,
                "ueLayerNum": 2,
                "freqUserRbNum": 48,
                "usrRsrp": -80.0,
                "srsUeNiDb": -110.0,
                "preSinr": pre_sinr,
                "postSinrPerUe[0]": post_sinr,
                "instBfSinrGain[0]": 3.0,
            }
            if include_date:
                if day_offset == 0:
                    row["uwDate"] = date_str
                else:
                    row["uwDate"] = "2026-06-02"
            rows.append(row)
    return rows


def _build_l2_cycle_rows(
    *,
    start_sec: float,
    start_abs_slot_offset: int,
    num_cycles: int,
    steps_per_cycle: int = 8,
    cell_id: int = 0,
    phy_inst: int = 0,
    crnti: int = 1001,
    include_date: bool = True,
    date_str: str = "2026-06-01",
    tb_bytes: int = 2000,
    mcs: int = 20,
) -> list[dict[str, Any]]:
    """Build multi-cycle L2 537 rows whose SFN/slot phase matches L1 shifted by `start_abs_slot_offset` slots."""
    rows: list[dict[str, Any]] = []
    cycle_slots = 20480
    slot_sec = 0.0005
    step_slots = cycle_slots // steps_per_cycle
    for cyc in range(num_cycles):
        for st in range(steps_per_cycle):
            rel_slot = cyc * cycle_slots + st * step_slots
            abs_slot = start_abs_slot_offset + rel_slot
            slot_in_cyc = abs_slot % cycle_slots
            frm = slot_in_cyc // 20
            slot_no = slot_in_cyc % 20
            t_sec = start_sec + abs_slot * slot_sec
            day_offset = int(t_sec // 86400.0) - int(start_sec // 86400.0)
            row: dict[str, Any] = {
                "uwTime": _fmt_hms(t_sec),
                "logicCellId": cell_id,
                "l2PhyCellInst": phy_inst,
                "frmNum": frm,
                "slotNo": slot_no,
                "crnti": crnti,
                "schRank": 2,
                "tb0SchMcs": mcs,
                "tb0TbByteLength": tb_bytes,
                "allocRbNum": 48,
                "bler": 2.0,
            }
            if include_date:
                row["uwDate"] = date_str if day_offset == 0 else "2026-06-02"
            rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# 1. Fail-Soft _mount_focus_cohort_views (Contract B with Track 2)
# ---------------------------------------------------------------------------


def test_fail_soft_mount_focus_cohort_views_preserves_metadata(tmp_path: Path) -> None:
    """Stale/invalid focus_cohort_recipe MUST NOT raise out of open_session_duckdb;
    workspace metadata stays intact and meta['focus_cohort_warning'] is populated."""
    settings, rt = _make_runtime(tmp_path)
    l1_rows = _build_l1_cycle_rows(start_sec=10 * 3600, num_cycles=1)
    l1_csv = _write_csv(tmp_path / "l1_fc.csv", list(l1_rows[0].keys()), l1_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, display_name="fc_ds")

    stale_recipe = {
        "cohort_id": "coh_stale",
        "base_view": "v_l1_srs_valid",
        "where_sql": "nonexistent_stale_col = 42",
        "key_grain": "record",
    }

    # Mode A: full view mode (defer_views=False)
    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        defer_views=False,
        active_cohort_recipe=stale_recipe,
    ) as (con, meta):
        assert meta.get("focus_cohort_warning"), meta
        assert meta["has_l1"] is True
        assert "v_l1_srs_valid" in meta["available_views"]
        assert "v_focus_cohort" not in meta["available_views"]
        assert len(meta["l1_columns"]) > 5
        cnt = con.execute("SELECT COUNT(*) FROM v_l1_srs_valid").fetchone()[0]
        assert cnt == len(l1_rows)

    # Mode B: lightweight defer_views=True mode
    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        defer_views=True,
        active_cohort_recipe=stale_recipe,
    ) as (_con, meta_def):
        assert meta_def.get("focus_cohort_warning"), meta_def
        assert "v_l1_srs_valid" in meta_def["available_views"]
        assert "v_focus_cohort" not in meta_def["available_views"]

    # Mode C: unsafe SQL in stale recipe -> caught at open_session_duckdb boundary
    bad_sql_recipe = {
        "cohort_id": "coh_bad_sql",
        "base_view": "v_l1_srs_valid",
        "where_sql": "1=1; DROP TABLE v_l1_srs_valid",
        "key_grain": "record",
    }
    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        defer_views=False,
        active_cohort_recipe=bad_sql_recipe,
    ) as (con, meta_bad):
        assert meta_bad.get("focus_cohort_warning"), meta_bad
        assert "v_l1_srs_valid" in meta_bad["available_views"]
        assert con.execute("SELECT COUNT(*) FROM v_l1_srs_valid").fetchone()[0] == len(l1_rows)


# ---------------------------------------------------------------------------
# 2. Breakpoint 6 + Boundary Addition #1: L1+L2 radio_slot Cycle Anchoring
# ---------------------------------------------------------------------------


def test_compute_l2_cycle_offset_unit_positive_negative_and_midnight() -> None:
    """Pure-Python compute_l2_cycle_offset_by_cell handles +k, -k, midnight ±86400s wrap, and residual guard."""
    c30 = 20480
    slot_sec = 10.24 / c30

    l1_refs = {
        "0_0": (2000, 36000.0),          # 10:00:00
        "1_0": (2000, 36030.72),         # 10:00:30.72 (L2 starts 3 cycles earlier -> k = -3)
        "2_0": (1000, 86390.0),          # 23:59:50 (midnight forward wrap -> L2 at 00:00:10.48 -> k = +2)
        "3_0": (1000, 10.48),            # 00:00:10.48 (midnight backward wrap -> L2 at 23:59:50 -> k = -2)
        "4_0": (1000, 36000.0),          # incoherent residual (+5.12s = 0.5 cycle) -> rejected
    }
    l2_samples = {
        "0_0": [(2000 + i * 100, 36000.0 + 3 * 10.24 + i * 100 * slot_sec) for i in range(10)],
        "1_0": [(2000 + i * 100, 36000.0 + i * 100 * slot_sec) for i in range(10)],
        "2_0": [(1000 + i * 100, 10.48 + i * 100 * slot_sec) for i in range(10)],
        "3_0": [(1000 + i * 100, 86390.0 + i * 100 * slot_sec) for i in range(10)],
        "4_0": [(1000 + i * 100, 36000.0 + 5.12 + i * 100 * slot_sec) for i in range(10)],
    }

    offsets = compute_l2_cycle_offset_by_cell(l1_refs, l2_samples, cycle_slots=c30, slot_sec=slot_sec)
    assert offsets["0_0"] == 3
    assert offsets["1_0"] == -3
    assert offsets["2_0"] == 2
    assert offsets["3_0"] == -2
    assert "4_0" not in offsets

    sql_expr = build_l2_cycle_offset_sql(offsets, cycle_slots=c30, src_alias="src")
    assert sql_expr is not None
    assert str(3 * c30) in sql_expr
    assert str(-3 * c30) in sql_expr
    assert build_l2_cycle_offset_sql({"0_0": 0}, cycle_slots=c30) is None


def test_l2_cycle_anchoring_ingest_and_dual_independent_datasets(tmp_path: Path) -> None:
    """FD_J4 partial-overlap multi-cycle capture aligns 100% BOTH at attach_l2_537_to_dataset ingest
    AND at dual-independent-dataset open_session_duckdb mount (including negative offset & midnight wrap)."""
    settings, rt = _make_runtime(tmp_path)
    cycle_slots = 20480

    # --- Part A: attach_l2_537_to_dataset ingest-time alignment (L2 starts at L1 cycle +3) ---
    base_sec = 10 * 3600.0
    l1_rows = _build_l1_cycle_rows(start_sec=base_sec, num_cycles=5, steps_per_cycle=8, cell_id=0)
    l2_rows = _build_l2_cycle_rows(
        start_sec=base_sec,
        start_abs_slot_offset=3 * cycle_slots,  # 30.72s after L1 start!
        num_cycles=2,
        steps_per_cycle=8,
        cell_id=0,
    )
    l1_csv = _write_csv(tmp_path / "fdj4_l1.csv", list(l1_rows[0].keys()), l1_rows)
    l2_csv = _write_csv(tmp_path / "fdj4_l2.csv", list(l2_rows[0].keys()), l2_rows)

    ds_attached, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, display_name="fdj4_attached")
    att_res = attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds_attached.dataset_id)
    assert att_res[0].get("l2_cycle_offsets", {}).get("0_0") == 3

    # Verify directly on disk Parquet that L2 radio_slot equals L1 radio_slot!
    with duckdb.connect(":memory:") as dcon:
        l2_pq = att_res[0]["main_parquet"].replace("\\", "/").replace("'", "''")
        l2_slots = [r[0] for r in dcon.execute(f"SELECT radio_slot FROM read_parquet('{l2_pq}') ORDER BY radio_slot").fetchall()]
    assert l2_slots[0] == 3 * cycle_slots
    assert l2_slots[-1] == 5 * cycle_slots - (cycle_slots // 8)

    with open_session_duckdb(rt.db, dataset_ids=[ds_attached.dataset_id]) as (con, _meta):
        exact_matches = con.execute(
            "SELECT COUNT(*) FROM v_l1_srs_valid l1 JOIN v_l2_537_valid l2 "
            "ON l1.cell_key = l2.cell_key AND l1.radio_slot = l2.radio_slot"
        ).fetchone()[0]
        assert exact_matches == len(l2_rows)

    # --- Part B: Boundary Addition #1 — Dual Independent Datasets Mount (+3 cell 0_0, -2 cell 1_0) ---
    # Cell 0_0: L1 starts at 10:00:00 (cycles 0..4), L2 starts at cycle +3 (10:00:30.72)
    # Cell 1_0: L1 starts at 10:00:20.48 (its local cycle 0), L2 starts at 10:00:00 (2 cycles earlier -> k = -2!)
    l1_dual = (
        _build_l1_cycle_rows(start_sec=base_sec, num_cycles=5, steps_per_cycle=8, cell_id=0)
        + _build_l1_cycle_rows(start_sec=base_sec + 2 * 10.24, num_cycles=3, steps_per_cycle=8, cell_id=1)
    )
    l2_dual = (
        _build_l2_cycle_rows(start_sec=base_sec, start_abs_slot_offset=3 * cycle_slots, num_cycles=2, steps_per_cycle=8, cell_id=0)
        + _build_l2_cycle_rows(start_sec=base_sec, start_abs_slot_offset=0, num_cycles=4, steps_per_cycle=8, cell_id=1)
    )
    l1_dual_csv = _write_csv(tmp_path / "dual_l1.csv", list(l1_dual[0].keys()), l1_dual)
    l2_dual_csv = _write_csv(tmp_path / "dual_l2.csv", list(l2_dual[0].keys()), l2_dual)

    ds_l1, _ = ingest_dataset([str(l1_dual_csv)], settings=settings, db=rt.db, display_name="indep_l1")
    attach_l2_537_to_dataset([str(l2_dual_csv)], settings=settings, db=rt.db, dataset_id="indep_l2")

    with open_session_duckdb(rt.db, dataset_ids=[ds_l1.dataset_id, "indep_l2"]) as (con, meta):
        assert meta.get("l2_cycle_offsets"), meta
        c0_matches = con.execute(
            "SELECT COUNT(*) FROM v_l1_srs_valid l1 JOIN v_l2_537_valid l2 "
            "ON l1.cell_key = l2.cell_key AND l1.radio_slot = l2.radio_slot WHERE l1.cell_key = '0_0'"
        ).fetchone()[0]
        c1_matches = con.execute(
            "SELECT COUNT(*) FROM v_l1_srs_valid l1 JOIN v_l2_537_valid l2 "
            "ON l1.cell_key = l2.cell_key AND l1.radio_slot = l2.radio_slot WHERE l1.cell_key = '1_0'"
        ).fetchone()[0]
        assert c0_matches == 16, f"expected 16 matched slots on cell 0_0 (+3 cycles), got {c0_matches}"
        assert c1_matches == 16, f"expected 16 matched slots on cell 1_0 (-2 cycles), got {c1_matches}"
        # Dual-independent-dataset v_segment_window also joins cleanly
        sw_matched = con.execute(
            "SELECT COUNT(*) FROM v_segment_window WHERE preSinr IS NOT NULL"
        ).fetchone()[0]
        assert sw_matched > 0

    # --- Part C: Midnight wraparound (no date column, 23:59:49.76 -> 00:00:10.24, k = +2) ---
    mid_base = 86400.0 - 10.24  # 23:59:49.76
    l1_mid = _build_l1_cycle_rows(start_sec=mid_base, num_cycles=4, steps_per_cycle=8, cell_id=2, include_date=False)
    l2_mid = _build_l2_cycle_rows(
        start_sec=mid_base,
        start_abs_slot_offset=2 * cycle_slots,  # starts at 00:00:10.24
        num_cycles=2,
        steps_per_cycle=8,
        cell_id=2,
        include_date=False,
    )
    l1_mid_csv = _write_csv(tmp_path / "mid_l1.csv", list(l1_mid[0].keys()), l1_mid)
    l2_mid_csv = _write_csv(tmp_path / "mid_l2.csv", list(l2_mid[0].keys()), l2_mid)
    ds_mid_l1, _ = ingest_dataset([str(l1_mid_csv)], settings=settings, db=rt.db, display_name="mid_l1")
    attach_l2_537_to_dataset([str(l2_mid_csv)], settings=settings, db=rt.db, dataset_id="mid_l2")

    with open_session_duckdb(rt.db, dataset_ids=[ds_mid_l1.dataset_id, "mid_l2"]) as (con, meta_m):
        mid_matches = con.execute(
            "SELECT COUNT(*) FROM v_l1_srs_valid l1 JOIN v_l2_537_valid l2 "
            "ON l1.cell_key = l2.cell_key AND l1.radio_slot = l2.radio_slot"
        ).fetchone()[0]
        assert mid_matches == 16, f"midnight wraparound alignment failed: {meta_m.get('l2_cycle_offsets')}"


# ---------------------------------------------------------------------------
# 3. Breakpoint 5: True Observation Sample Size (N) in Stats & Scanners
# ---------------------------------------------------------------------------


def test_rank_subgroups_and_tdd_cli_true_observation_sample_size(tmp_path: Path) -> None:
    """RANK_SUBGROUPS row_count MUST equal sum(sg['n']) (120), NOT len(ranked) (4);
    every subgroup/spread/decay claim carries true observation sample_size."""
    settings, rt = _make_runtime(tmp_path)
    rows: list[dict[str, Any]] = []
    sym_ni = {10: -92.0, 11: -96.0, 12: -108.0, 13: -112.0}
    idx = 0
    for sy, ni_val in sym_ni.items():
        for k in range(30):
            rows.append(
                {
                    "uwDate": "2026-06-01",
                    "uwTime": _fmt_hms(36000.0 + idx * 0.01),
                    "logicCellId": 0,
                    "l2PhyCellInst": 0,
                    "frmNum": (idx // 20) % 1024,
                    "subFrmNum": (idx % 20) // 2,
                    "slotId": idx % 2,
                    "crnti": 1001,
                    "resourceId": 0,
                    "symIdx": sy,
                    "ktcIdx": k % 2,
                    "bwpId": 0,
                    "ueLayerNum": 2,
                    "freqUserRbNum": 48,
                    "usrRsrp": -85.0,
                    "srsUeNiDb": ni_val + (k % 3) * 0.1,
                    "preSinr": 12.0,
                }
            )
            idx += 1

    csv_p = _write_csv(tmp_path / "tdd_cli_n.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="tdd_cli_ds")

    art_sg = run_compute_stats(
        rt,
        op=ComputeStatsOp.RANK_SUBGROUPS,
        dataset_ids=[ds.dataset_id],
        metrics=["srsUeNiDb"],
        group_by="symIdx",
    )
    assert len(art_sg.summary_dict["subgroups"]) == 4
    assert art_sg.row_count == 120, f"expected total observation count 120, got {art_sg.row_count}"
    for path, cm in art_sg.claimable_metrics.items():
        assert cm.sample_size != 4, f"group count 4 leaked into sample_size of {path}: {cm}"
        if path.startswith("$.subgroups[") and path.endswith(".p50"):
            assert cm.sample_size == 30, f"expected subgroup n=30 for {path}, got {cm.sample_size}"
    assert art_sg.claimable_metrics["$.subgroup_spread.delta"].sample_size == 60
    assert art_sg.claimable_metrics["$.tdd_remote_cli_fingerprint.decay_db"].sample_size == 60
    assert art_sg.claimable_metrics["$.tdd_remote_cli_fingerprint.early_p50"].sample_size == 30
    assert art_sg.claimable_metrics["$.tdd_remote_cli_fingerprint.late_p50"].sample_size == 30

    art_wf = run_stat_tool(
        rt,
        op="domain_workflow",
        params={"workflow": "tdd_cli", "metric": "srsUeNiDb", "group_by": "symIdx"},
        dataset_ids=[ds.dataset_id],
    )
    assert art_wf.row_count == 120
    for path, cm in art_wf.claimable_metrics.items():
        assert cm.sample_size != 4, f"group count 4 leaked into workflow claim {path}: {cm}"


def test_t0_comutation_scanner_clean_sample_size_and_quoting(tmp_path: Path) -> None:
    """t0_comutation_scanner MUST NOT write switch count or UE count into sample_size,
    and MUST quote bracketed column names & avoid (TBD) / col(col) in drilldown_candidates."""
    settings, rt = _make_runtime(tmp_path)
    rows: list[dict[str, Any]] = []
    # 3 UEs: CRNTI 1001 & 1002 degrade sharply at row 30, CRNTI 1003 stays intact!
    for i in range(60):
        is_anom = i >= 30
        for uid in (1001, 1002, 1003):
            drop = (is_anom and uid in (1001, 1002))
            rows.append(
                {
                    "uwDate": "2026-06-01",
                    "uwTime": _fmt_hms(36000.0 + i * 0.5),
                    "logicCellId": 0,
                    "l2PhyCellInst": 0,
                    "frmNum": (i * 5) % 1024,
                    "subFrmNum": (i % 10),
                    "slotId": 0,
                    "crnti": uid,
                    "resourceId": 0,
                    "symIdx": 10,
                    "bwpId": 0,
                    "ueLayerNum": 2,
                    "freqUserRbNum": 48,
                    "srsSpfSwitch": 1,
                    "usrRsrp": -102.0 if drop else -78.0,
                    "srsUeNiDb": -110.0,
                    "preSinr": 16.0,
                    "postSinrPerUe[0]": 4.0 if drop else 22.0,
                    "instBfSinrGain[0]": 0.5 if drop else 6.5,
                    "customUnmappedRawCol": 999.0 if drop else 10.0,
                }
            )
    csv_p = _write_csv(tmp_path / "t0_scan.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="t0_scan_ds")

    anchor_art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        params={"view": "v_l1_srs_valid", "metric_col": "postSinrPerUe[0]"},
        dataset_ids=[ds.dataset_id],
    )
    for dd in anchor_art.summary_dict.get("drilldown_candidates") or []:
        hint = dd.get("suggested_sql_hint") or ""
        assert "AVG(postSinrPerUe[0])" not in hint, f"unquoted bracketed col in anchor_detector: {dd}"
        if "postSinrPerUe[0]" in hint:
            assert '"postSinrPerUe[0]"' in hint, dd

    scan_art = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        params={"view": "v_l1_srs_valid", "anchor": anchor_art.summary_dict.get("anchor")},
        dataset_ids=[ds.dataset_id],
    )
    claims = scan_art.claimable_metrics
    assert "switches.active_flips_total" in claims
    assert claims["switches.active_flips_total"].sample_size is None
    if "peer_ue.total_ue_count" in claims:
        assert claims["peer_ue.total_ue_count"].sample_size is None
        assert claims["peer_ue.degraded_ue_count"].sample_size is None
    if "peer_ue.cooccurrence_rate" in claims:
        assert claims["peer_ue.cooccurrence_rate"].sample_size is None

    # Physical comutation claims MUST still carry true observation counts
    comut_claims = [cm for k, cm in claims.items() if k.startswith("comut.") and k.endswith(".delta")]
    assert comut_claims, "expected at least one comutation delta claim"
    assert all((cm.sample_size or 0) >= 6 for cm in comut_claims)

    # Zero (TBD), zero col(col), and proper quoting in drilldown_candidates
    for dd in scan_art.summary_dict.get("drilldown_candidates") or []:
        txt = f"{dd.get('reason', '')} {dd.get('suggested_where', '')} {dd.get('suggested_sql_hint', '')}"
        assert "(TBD)" not in txt and "（TBD）" not in txt, dd
        assert "AVG(postSinrPerUe[0])" not in txt, dd
        assert "AVG(instBfSinrGain[0])" not in txt, dd
        assert not re.search(r"([A-Za-z0-9_\[\]]+)\s*[（(]\1[）)]", txt), f"col(col) duplication in {dd}"


# ---------------------------------------------------------------------------
# 4. Breakpoint 6: Schema-Driven Auto View Selection in audit_confounders & compare_groups
# ---------------------------------------------------------------------------


def test_audit_confounders_and_compare_groups_auto_route_l2_view(tmp_path: Path) -> None:
    """Omitting `view` with an L2 target_col MUST route to v_l2_537_valid and trigger
    cross-layer v_segment_window stratification instead of falling back to L1 postSinrPerUe[0]."""
    settings, rt = _make_runtime(tmp_path)
    base_sec = 10 * 3600.0

    def _make_arm(arm: str, strong_n: int, weak_n: int, tb_s: int, tb_w: int) -> tuple[str, SessionDatasetMount]:
        l1_r: list[dict[str, Any]] = []
        l2_r: list[dict[str, Any]] = []
        idx = 0
        for pre_v, tb_v, cnt in ((20.0, tb_s, strong_n), (4.0, tb_w, weak_n)):
            for _ in range(cnt):
                t_s = base_sec + idx * 0.2
                frm = (idx * 20) % 1024
                l1_r.append(
                    {
                        "uwDate": "2026-06-01",
                        "uwTime": _fmt_hms(t_s),
                        "logicCellId": 0,
                        "l2PhyCellInst": 0,
                        "frmNum": frm,
                        "subFrmNum": 0,
                        "slotId": 0,
                        "crnti": 2001,
                        "resourceId": 0,
                        "symIdx": 10,
                        "bwpId": 0,
                        "ueLayerNum": 2,
                        "freqUserRbNum": 48,
                        "usrRsrp": -75.0 if pre_v > 10 else -95.0,
                        "srsUeNiDb": -110.0,
                        "preSinr": pre_v,
                        "postSinrPerUe[0]": pre_v + (2.0 if arm == "B" else 0.0),
                        "instBfSinrGain[0]": 4.0,
                    }
                )
                l2_r.append(
                    {
                        "uwDate": "2026-06-01",
                        "uwTime": _fmt_hms(t_s + 0.05),
                        "logicCellId": 0,
                        "l2PhyCellInst": 0,
                        "frmNum": frm,
                        "slotNo": 1,
                        "crnti": 2001,
                        "schRank": 2,
                        "tb0SchMcs": 22 if tb_v > 1000 else 8,
                        "tb0TbByteLength": tb_v,
                        "allocRbNum": 48,
                        "bler": 1.0,
                    }
                )
                idx += 1
        p1 = _write_csv(tmp_path / f"auto_{arm}_l1.csv", list(l1_r[0].keys()), l1_r)
        p2 = _write_csv(tmp_path / f"auto_{arm}_l2.csv", list(l2_r[0].keys()), l2_r)
        ds, _ = ingest_dataset([str(p1)], settings=settings, db=rt.db, display_name=f"auto_{arm}")
        attach_l2_537_to_dataset([str(p2)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)
        return ds.dataset_id, SessionDatasetMount(session_id="s_auto", dataset_id=ds.dataset_id, role_arm=arm)

    ds_a, m_a = _make_arm("A", strong_n=40, weak_n=10, tb_s=2000, tb_w=400)
    ds_b, m_b = _make_arm("B", strong_n=10, weak_n=40, tb_s=2400, tb_w=600)

    # 1) audit_confounders WITHOUT `view` -> auto-routes to v_l2_537_valid + v_segment_window
    art_ac = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_col": "tb0TbByteLength",
        },
        dataset_ids=[ds_a, ds_b],
        mounts=[m_a, m_b],
    )
    sd = art_ac.summary_dict
    assert sd["view"] == "v_l2_537_valid", sd
    assert sd["target_metric"] == "tb0TbByteLength", sd
    assert sd["cross_layer_l2_stratified"] is True, sd
    assert sd["strat_source_view"] == "v_segment_window", sd
    assert str(sd["strata_col"]).lower() == "presinr", sd
    assert sd["simpson_reversal"] is True, sd
    assert sd["overall_diff_p50"] < 0 and sd["stratified_diff_p50"] > 0, sd

    # 2) compare_groups WITHOUT `view` on L2 metric -> auto-routes cleanly without raising
    art_cg = run_stat_tool(
        rt,
        op="compare_groups",
        params={
            "metric_col": "tb0TbByteLength",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
        },
        dataset_ids=[ds_a, ds_b],
        mounts=[m_a, m_b],
    )
    assert art_cg.summary_dict["view"] == "v_l2_537_valid"
    assert art_cg.summary_dict["metric_col"] == "tb0TbByteLength"

    # 3) compare_groups WITHOUT `view` on L2 metric + L1 strata_col -> auto-routes to v_segment_window
    art_cg_sw = run_stat_tool(
        rt,
        op="compare_groups",
        params={
            "metric_col": "tb0TbByteLength",
            "strata_col": "preSinr",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
        },
        dataset_ids=[ds_a, ds_b],
        mounts=[m_a, m_b],
    )
    assert art_cg_sw.summary_dict["view"] == "v_segment_window"
    assert art_cg_sw.summary_dict["simpson_reversal"] is True


# ---------------------------------------------------------------------------
# 5. Breakpoint 6: Clean Text, TBD Suppression, and SQL Column Quoting
# ---------------------------------------------------------------------------


def test_clean_zh_name_sql_col_ref_fmt_col_zh_and_store_and_stat_tools(tmp_path: Path) -> None:
    """Verify catalog/store TBD suppression, sql_col_ref quoting, fmt_col_zh deduplication,
    and clean drilldown_candidates in decision_stump_scan & co_moving_causal_scan."""
    for bad in (None, "", "  ", "TBD", "tbd", "Todo", "UNKNOWN", "none", "NULL", "n/a", "-"):
        assert _clean_zh_name(bad) == "", f"expected empty for {bad!r}"
    assert _clean_zh_name("  用户RSRP  ") == "用户RSRP"

    assert sql_col_ref("usrRsrp") == "usrRsrp"
    assert sql_col_ref("postSinrPerUe[0]") == '"postSinrPerUe[0]"'
    assert sql_col_ref('"postSinrPerUe[0]"') == '"postSinrPerUe[0]"'
    assert sql_col_ref("col-with-dash") == '"col-with-dash"'
    assert sql_col_ref("col with space") == '"col with space"'

    assert fmt_col_zh("usrRsrp", "用户RSRP") == "usrRsrp（用户RSRP）"
    assert fmt_col_zh("fooCol", "TBD") == "fooCol"
    assert fmt_col_zh("fooCol", "fooCol") == "fooCol"
    assert fmt_col_zh("fooCol", "FOOCOL") == "fooCol"
    assert fmt_col_zh("fooCol", "-") == "fooCol"
    assert fmt_col_zh("rawX", "TBD", is_unmapped=True) == "rawX（未入典列）"

    settings, rt = _make_runtime(tmp_path)
    # Inject a TBD field & array into catalog and verify get_field_context + HybridKnowledgeStore
    rt.catalog.fields_by_source.setdefault("l1_srs", {})["syntheticTbdField"] = {
        "status": "VERIFIED",
        "zh_name": "TBD",
        "physical_role": "SINR",
        "notes": "synthetic test field",
    }
    rt.catalog.arrays_by_source.setdefault("l1_srs", {})["syntheticTbdArr"] = {
        "status": "VERIFIED",
        "zh_name": " - ",
        "length": 4,
        "notes": "synthetic test array",
    }
    ctx = rt.catalog.get_field_context("syntheticTbdField", "l1_srs")
    assert ctx["zh_name"] == ""

    store = HybridKnowledgeStore(rt.catalog)
    hits_f = store.search("syntheticTbdField", top_k=5)
    assert hits_f
    assert "TBD" not in hits_f[0]["title"] and "()" not in hits_f[0]["title"]
    assert "TBD" not in hits_f[0]["snippet"]
    hits_a = store.search("syntheticTbdArr", top_k=5)
    assert hits_a
    assert "()" not in hits_a[0]["title"] and "(-)" not in hits_a[0]["title"]

    # Build dataset where postSinrPerUe[0] and syntheticTbdField drive both decision_stump_scan and co_moving_causal_scan
    rows: list[dict[str, Any]] = []
    for i in range(50):
        bad_flag = i >= 25
        rows.append(
            {
                "uwDate": "2026-06-01",
                "uwTime": _fmt_hms(36000.0 + i * 0.2),
                "logicCellId": 0,
                "l2PhyCellInst": 0,
                "frmNum": i % 1024,
                "subFrmNum": 0,
                "slotId": 0,
                "crnti": 3001,
                "resourceId": 0,
                "symIdx": 10,
                "bwpId": 0,
                "ueLayerNum": 2,
                "freqUserRbNum": 48,
                "usrRsrp": -95.0 if bad_flag else -75.0,
                "srsUeNiDb": -110.0,
                "preSinr": 5.0 if bad_flag else 20.0,
                "postSinrPerUe[0]": 3.0 if bad_flag else 22.0,
                "instBfSinrGain[0]": 1.0 if bad_flag else 7.0,
                "syntheticTbdField": 100.0 + i * 2.0 if bad_flag else 10.0 + i * 0.5,
            }
        )
    csv_p = _write_csv(tmp_path / "clean_dd.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="clean_dd")

    # decision_stump_scan with bracketed feature column postSinrPerUe[0]
    art_stump = run_stat_tool(
        rt,
        op="decision_stump_scan",
        params={
            "view": "v_l1_srs_valid",
            "target_condition_sql": "usrRsrp < -85",
            "candidate_features": ["postSinrPerUe[0]", "instBfSinrGain[0]"],
        },
        dataset_ids=[ds.dataset_id],
    )
    stump_dds = art_stump.summary_dict.get("drilldown_candidates") or []
    assert stump_dds
    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id]) as (con, _meta):
        for dd in stump_dds:
            sw = dd["suggested_where"]
            hint = dd["suggested_sql_hint"]
            assert '"postSinrPerUe[0]"' in sw or '"instBfSinrGain[0]"' in sw, dd
            assert not re.search(r'(?<!")postSinrPerUe\[0\]', sw), dd
            assert not re.search(r'(?<!")postSinrPerUe\[0\]', hint), dd
            # Execute suggested_sql_hint directly in DuckDB to prove 100% syntactic validity!
            res = con.execute(hint).fetchall()
            assert res

    # co_moving_causal_scan with syntheticTbdField & postSinrPerUe[0]
    art_cm = run_stat_tool(
        rt,
        op="co_moving_causal_scan",
        params={
            "view": "v_l1_srs_valid",
            "target_col": "postSinrPerUe[0]",
            "candidate_cols": ["syntheticTbdField", "instBfSinrGain[0]", "usrRsrp"],
        },
        dataset_ids=[ds.dataset_id],
    )
    cm_dds = art_cm.summary_dict.get("drilldown_candidates") or []
    assert cm_dds
    for dd in cm_dds:
        txt = f"{dd.get('reason', '')} {dd.get('suggested_where', '')} {dd.get('suggested_sql_hint', '')}"
        assert "(TBD)" not in txt and "（TBD）" not in txt, dd
        assert not re.search(r"([A-Za-z0-9_\[\]]+)\s*[（(]\1[）)]", txt), f"col(col) found: {dd}"
        assert '"postSinrPerUe[0]"' in (dd.get("suggested_sql_hint") or ""), dd
