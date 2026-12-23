"""BesaMaster v7.1 V-69 regression & exact-repro tests.

Covers all 4 user-approved Plan A decisions + ueSymPos preference + 3 engineering fixes:
1. Decision 1 Plan A: Domain-wide exact integer-second boundary interval calibration in
   `time_align.py` and `chart_spec.py` (Report A T1 continuous 18-wrap & T2 15s gap -> 100.0%
   zero mismatch between `floor(ts_epoch_ms / 1000)` and `uwTime`, zero out-of-bounds start).
2. ueSymPos preference: `ueSymPos` promoted to VERIFIED (`never_drop=True`), preferred over
   `symIdx` in `time_align.py`, `chart_spec.py`, `causal_probes.py`, `investigator.py`, and
   accepted cleanly by Verifier 3.0.
3. Decision 2 Plan A: Raw CSV searchable `SFN (mod 1024)`, `Subframe`, `Slot`, and optional
   `Cycle #N` in `chart_spec.py`, `chart_html.py`, and `index.html`.
4. Decision 3 Plan A: Dual-mode `anchor_anomaly_window` (`PERIODIC_INTRA_FRAME_MUTATION` vs
   `SINGLE_CHANGEPOINT`) catching Report B S1 (dual-slot), S2A (same-slot same-res dual-sym),
   and S2B (same-slot split-res, even via `v_l1_ue_sounding_round`), without hijacking genuine
   mid-trace single regime steps.
5. Decision 4 Plan A + 3 engineering fixes: `<5s` adaptive `HH:MM:SS.mmm` ticks, `useUTC: True`,
   Chinese physical X-axis names (no raw `ts_rel_sec`/`radio_slot`), crisp short-series scatter
   styling, and collapsing 150+ `N=1` small-sample boundary warnings in `synthesizer.py`.
"""

from __future__ import annotations

import csv
import datetime as dt
import math
from pathlib import Path
from typing import Any

from srs_agent.agent.synthesizer import _collect_v70_claims_and_registry
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.reporting.chart_html import render_chart_html
from srs_agent.reporting.chart_spec import build_custom_chart_spec, build_scatter_chart_spec
from srs_agent.schemas import (
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    SessionDatasetMount,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import verify_natural_report_dual_ledger


def _write_csv(path: Path, header: list[str], rows: list[list[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def _hms_from_ms(epoch_ms: float) -> str:
    d = dt.datetime.fromtimestamp(epoch_ms / 1000.0, tz=dt.timezone.utc)
    return d.strftime("%H:%M:%S")


def _hms_ms_from_ms(epoch_ms: float) -> str:
    d = dt.datetime.fromtimestamp(epoch_ms / 1000.0, tz=dt.timezone.utc)
    return f"{d.strftime('%H:%M:%S')}.{int(round(epoch_ms % 1000)) % 1000:03d}"


REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(workspace_dir=tmp_path, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _ingest_l1(tmp_path: Path, name: str, header: list[str], rows: list[list[Any]]) -> tuple[ToolRuntime, str]:
    rt = _make_runtime(tmp_path)
    csv_path = tmp_path / f"{name}.csv"
    _write_csv(csv_path, header, rows)
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        display_name=name,
    )
    return rt, ds.dataset_id


# ---------------------------------------------------------------------------
# 1. Report A T1 & T2: Exact Integer-Second Calibration + Modulo-1024 SFN
# ---------------------------------------------------------------------------


def test_v69_report_a_t1_continuous_zero_mismatch(tmp_path: Path) -> None:
    """Repro Report A T1: 4,907 rows across 18 SFN wraps starting at .800s -> 0% mismatch."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "taValue",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
    ]
    base_dt = dt.datetime(2026, 3, 25, 1, 31, 59, tzinfo=dt.timezone.utc)
    base_ms = int(base_dt.timestamp() * 1000) + 800  # true start = 01:31:59.800
    start_sfn = 959
    start_slot_in_frame = 8  # subFrm=4, slotId=0

    rows: list[list[Any]] = []
    # 4,907 rows at 40 ms cadence (~196.24s, crossing ~19 SFN wraps)
    mutation_row_idx = None
    for i in range(4907):
        true_ms = base_ms + i * 40
        tot_slots = start_sfn * 20 + start_slot_in_frame + i * 80  # 40ms = 80 slots @ 30kHz
        sfn = (tot_slots // 20) % 1024
        slot_in_frame = tot_slots % 20
        subfrm = slot_in_frame // 2
        slot_id = slot_in_frame % 2
        uw_time = _hms_from_ms(true_ms)
        ta = 12
        if uw_time == "01:34:56" and mutation_row_idx is None:
            mutation_row_idx = i
            ta = 48
        rows.append([
            "2026-03-25",
            uw_time,
            sfn,
            subfrm,
            slot_id,
            12,
            12,
            101,
            12345,
            0,
            ta,
            15.0,
            -115.0,
            -85.0,
        ])

    assert mutation_row_idx is not None
    rt, ds_id = _ingest_l1(tmp_path, "report_a_t1", header, rows)
    sent_map = rt.catalog.get_sentinels_map("l1_srs")

    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds_id],
        catalog_sentinels=sent_map,
    ) as (con, meta):
        # 1) Verify 100.0% integer-second match between ts_epoch_ms and uwTime!
        chk_rows = con.execute(
            "SELECT uwTime, wall_time_hms, ts_epoch_ms, frmNum, subFrmNum, slotId, taValue "
            "FROM v_l1_srs_valid ORDER BY ts_epoch_ms ASC"
        ).fetchall()
        assert len(chk_rows) == 4907
        mismatches = 0
        mutation_ts_hms = None
        for uw_t, wt_hms, ep_ms, frm, sf, sid, ta in chk_rows:
            ep_hms = _hms_from_ms(float(ep_ms))
            if ep_hms != str(uw_t).strip():
                mismatches += 1
            if int(ta) == 48:
                mutation_ts_hms = _hms_ms_from_ms(float(ep_ms))
        assert mismatches == 0, f"Expected 0 integer-second mismatches, got {mismatches}"
        assert mutation_ts_hms is not None and mutation_ts_hms.startswith("01:34:56."), (
            f"Mutation row should be in 01:34:56.xxx, got {mutation_ts_hms}"
        )

        # 2) Verify build_scatter_chart_spec anchor & modulo-1024 SFN subtitle
        avail_cols = set(meta.get("l1_columns", []))
        spec = build_scatter_chart_spec(
            con,
            artifact_id="art_t1",
            metric="taValue",
            dataset_labels={ds_id: "T1"},
            available_cols=avail_cols,
        )
        assert "01:31:58" not in spec.subtitle, f"Out-of-bounds start leaked: {spec.subtitle}"
        assert "01:31:59." in spec.subtitle, f"Expected calibrated start in 01:31:59.xxx: {spec.subtitle}"
        assert "跨" in spec.subtitle and "周期" in spec.subtitle, f"Expected wrapped cycle note: {spec.subtitle}"
        assert "SFN 959 →" in spec.subtitle, f"Expected mod-1024 SFN start 959: {spec.subtitle}"
        assert "20580" not in spec.subtitle


def test_v69_report_a_t2_15s_gap_zero_mismatch(tmp_path: Path) -> None:
    """Repro Report A T2: 15s silent gap -> 2 domains, 100.0% exact match in both."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "logicCellId",
        "crnti",
        "resourceId",
        "taValue",
    ]
    base_dt = dt.datetime(2026, 3, 25, 1, 31, 59, tzinfo=dt.timezone.utc)
    base_ms = int(base_dt.timestamp() * 1000) + 760  # .760 offset
    rows: list[list[Any]] = []

    # Segment 1: 150 rows (6 seconds)
    for i in range(150):
        true_ms = base_ms + i * 40
        tot_slots = 959 * 20 + i * 80
        rows.append([
            "2026-03-25",
            _hms_from_ms(true_ms),
            (tot_slots // 20) % 1024,
            (tot_slots % 20) // 2,
            (tot_slots % 20) % 2,
            12,
            101,
            12345,
            0,
            10,
        ])
    # 15-second silent gap -> Segment 2: 150 rows starting at +21.340s
    seg2_base = base_ms + 21_340
    for i in range(150):
        true_ms = seg2_base + i * 40
        tot_slots = 400 * 20 + i * 80
        rows.append([
            "2026-03-25",
            _hms_from_ms(true_ms),
            (tot_slots // 20) % 1024,
            (tot_slots % 20) // 2,
            (tot_slots % 20) % 2,
            12,
            101,
            12345,
            0,
            15,
        ])

    rt, ds_id = _ingest_l1(tmp_path, "report_a_t2", header, rows)
    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds_id],
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, _meta):
        res = con.execute(
            "SELECT domain_id, uwTime, ts_epoch_ms FROM v_l1_srs_valid ORDER BY ts_epoch_ms ASC"
        ).fetchall()
        assert len(res) == 300
        domains = sorted({r[0] for r in res})
        assert len(domains) == 2
        mismatches = sum(1 for _, uw_t, ep in res if _hms_from_ms(float(ep)) != str(uw_t).strip())
        assert mismatches == 0
        # Gap between first domain end and second domain start must remain ~15s (not collapsed to 40ms)
        d0_max = max(float(ep) for dom, _, ep in res if dom == domains[0])
        d1_min = min(float(ep) for dom, _, ep in res if dom == domains[1])
        assert (d1_min - d0_max) > 14_000.0


def test_v69_ueSymPos_sub_slot_precision_and_catalog(tmp_path: Path) -> None:
    """Verify ueSymPos is VERIFIED (never_drop=True) and yields strictly increasing sub-slot ts_epoch_ms."""
    rt = _make_runtime(tmp_path)
    meta = rt.catalog.get_field_meta("ueSymPos", "l1_srs")
    assert meta is not None
    assert meta.get("status") == "VERIFIED"
    assert meta.get("never_drop") is True

    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "srsUeNiDb",
    ]
    # Same (frmNum=100, subFrmNum=3, slotId=1), symIdx constant=0, ueSymPos=12 vs 13 -> proves ueSymPos priority!
    rows = [
        ["2026-03-25", "10:11:21", 100, 3, 1, 12, 0, 101, 2001, 0, -118.0],
        ["2026-03-25", "10:11:21", 100, 3, 1, 13, 0, 101, 2001, 0, -98.5],
        ["2026-03-25", "10:11:21", 101, 3, 1, 12, 0, 101, 2001, 0, -118.1],
        ["2026-03-25", "10:11:21", 101, 3, 1, 13, 0, 101, 2001, 0, -98.4],
    ]
    rt, ds_id = _ingest_l1(tmp_path, "uesympos_subslot", header, rows)
    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds_id],
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, _m):
        out = con.execute(
            "SELECT frmNum, ueSymPos, ts_epoch_ms FROM v_l1_srs_valid WHERE frmNum = 100 ORDER BY ueSymPos ASC"
        ).fetchall()
        assert len(out) == 2
        assert out[0][1] == 12 and out[1][1] == 13
        assert float(out[1][2]) > float(out[0][2]), f"Expected ueSymPos=13 ts > ueSymPos=12 ts: {out}"


# ---------------------------------------------------------------------------
# 2. Report B S1 / S2A / S2B: Dual-Mode Periodic Intra-Frame/Intra-Slot Detector
# ---------------------------------------------------------------------------


def _build_report_b_rows(mode: str) -> tuple[list[str], list[list[Any]]]:
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "ktcIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "srsUeNiDb",
        "preSinr",
        "instBfSinrGain[0]",
        "postSinrPerUe[0]",
        "usrRsrp",
        "cheReliaRho",
    ]
    rows: list[list[Any]] = []
    for frm in range(100, 200):  # 100 frames = 1.000s, all uwTime = 10:11:21
        jitter = ((frm % 5) - 2) * 0.08
        if mode == "S1":
            # Intra-frame dual-slot: Slot 7 healthy vs Slot 17 degraded
            rows.append([
                "2026-03-25", "10:11:21", frm, 3, 1, 12, 12, 0, 101, 5001, 0,
                round(-118.0 + jitter, 2), round(18.5 + jitter, 2), round(9.2 + jitter, 2),
                round(25.0 + jitter, 2), round(-86.0 + jitter, 2), 0.94,
            ])
            rows.append([
                "2026-03-25", "10:11:21", frm, 8, 1, 12, 12, 0, 101, 5001, 0,
                round(-98.5 + jitter, 2), round(1.5 + jitter, 2), round(2.6 + jitter, 2),
                round(7.8 + jitter, 2), round(-86.1 + jitter, 2), 0.42,
            ])
        elif mode == "S2A":
            # Intra-slot same-resource dual-symbol: ueSymPos=12 healthy vs ueSymPos=13 degraded
            rows.append([
                "2026-03-25", "10:11:21", frm, 3, 1, 12, 12, 0, 101, 5001, 0,
                round(-117.8 + jitter, 2), round(17.9 + jitter, 2), round(8.9 + jitter, 2),
                round(24.5 + jitter, 2), round(-85.5 + jitter, 2), 0.93,
            ])
            rows.append([
                "2026-03-25", "10:11:21", frm, 3, 1, 13, 13, 0, 101, 5001, 0,
                round(-99.2 + jitter, 2), round(1.2 + jitter, 2), round(2.4 + jitter, 2),
                round(7.1 + jitter, 2), round(-85.6 + jitter, 2), 0.44,
            ])
        elif mode == "S2B":
            # Intra-slot split-resource: (res0, ueSymPos=12) healthy vs (res1, ueSymPos=13) degraded
            rows.append([
                "2026-03-25", "10:11:21", frm, 3, 1, 12, 12, 0, 101, 5001, 0,
                round(-118.2 + jitter, 2), round(18.2 + jitter, 2), round(9.1 + jitter, 2),
                round(24.8 + jitter, 2), round(-85.8 + jitter, 2), 0.95,
            ])
            rows.append([
                "2026-03-25", "10:11:21", frm, 3, 1, 13, 13, 0, 101, 5001, 1,
                round(-99.5 + jitter, 2), round(1.4 + jitter, 2), round(2.5 + jitter, 2),
                round(7.3 + jitter, 2), round(-85.9 + jitter, 2), 0.41,
            ])
    return header, rows


def test_v69_report_b_s1_intra_frame_dual_slot_mutation(tmp_path: Path) -> None:
    header, rows = _build_report_b_rows("S1")
    rt, ds_id = _ingest_l1(tmp_path, "report_b_s1", header, rows)
    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_id],
        params={"view": "v_l1_srs_valid", "metric_col": "srsUeNiDb"},
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"
    pm = sd["periodic_mutation"]
    assert pm["dominant_dim"] == "slot_in_frame"
    assert pm["pairing_level"] == "intra_frame"
    assert pm["sfn_range"] == [100, 199]
    assert pm["persistence_ratio"] >= 0.95
    assert abs(pm["paired_jump"] - 19.5) < 0.5
    assert sd["anchor"]["changepoint_ts_ms"] is None  # NO fake trailing N=5 changepoint!
    # Verify companion metrics also captured
    aff_map = {m["metric"]: m for m in pm["affected_metrics"]}
    assert "srsUeNiDb" in aff_map
    assert "preSinr" in aff_map and abs(aff_map["preSinr"]["paired_jump"] - 17.0) < 0.5
    assert "instBfSinrGain[0]" in aff_map and abs(aff_map["instBfSinrGain[0]"]["paired_jump"] - 6.6) < 0.5
    # Verify multi-series chart emitted with NO fake t0 markLine
    assert len(sd["child_chart_artifact_ids"]) == 1
    chart_spec = rt.load_chart_spec(sd["child_chart_artifact_ids"][0])
    assert chart_spec is not None
    assert len(chart_spec["series"]) == 2
    assert chart_spec["mark_lines"] == []
    assert "HH:MM:SS.mmm" in chart_spec["x_axis_name"]


def test_v69_report_b_s2a_intra_slot_same_res_dual_sym_mutation(tmp_path: Path) -> None:
    header, rows = _build_report_b_rows("S2A")
    rt, ds_id = _ingest_l1(tmp_path, "report_b_s2a", header, rows)
    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_id],
        params={"view": "v_l1_srs_valid", "metric_col": "preSinr"},
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"
    pm = sd["periodic_mutation"]
    assert pm["dominant_dim"] == "ueSymPos"
    assert pm["pairing_level"] == "intra_slot"
    assert pm["sfn_range"] == [100, 199]
    assert pm["persistence_ratio"] >= 0.95
    assert abs(pm["paired_jump"] - 16.7) < 0.5
    assert set(pm["group_stats"].keys()) == {"12", "13"}


def test_v69_report_b_s2b_intra_slot_split_res_and_round_view_guard(tmp_path: Path) -> None:
    """Even when caller queries diluted v_l1_ue_sounding_round, S2B periodic split is detected."""
    header, rows = _build_report_b_rows("S2B")
    rt, ds_id = _ingest_l1(tmp_path, "report_b_s2b", header, rows)
    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_id],
        params={"view": "v_l1_ue_sounding_round", "metric_col": "srsUeNiDb_round_dbm"},
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"
    pm = sd["periodic_mutation"]
    assert pm["dominant_dim"] == "ueSymPos"
    assert "resourceId" in pm["co_splitting_dims"]
    assert pm["pairing_level"] == "intra_slot"
    assert pm["persistence_ratio"] >= 0.95
    chart_spec = rt.load_chart_spec(sd["child_chart_artifact_ids"][0])
    assert chart_spec is not None
    series_names = [s["name"] for s in chart_spec["series"]]
    assert any("ueSymPos=12" in n and "resourceId=0" in n for n in series_names)
    assert any("ueSymPos=13" in n and "resourceId=1" in n for n in series_names)


def test_v69_single_changepoint_not_hijacked(tmp_path: Path) -> None:
    """Genuine mid-trace regime step (even with baseline 4 dB res offset) stays SINGLE_CHANGEPOINT."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "logicCellId",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
    ]
    base_dt = dt.datetime(2026, 3, 25, 9, 20, 0, tzinfo=dt.timezone.utc)
    base_ms = int(base_dt.timestamp() * 1000)
    rows: list[list[Any]] = []
    # 60 rounds (20s): first 30 rounds healthy, last 30 rounds drop by 15 dB for BOTH res0 and res1
    for i in range(60):
        t_ms = base_ms + i * 320
        sfn = (100 + i * 32) % 1024
        drop = 15.0 if i >= 30 else 0.0
        for rid, offset in ((0, 0.0), (1, -4.0)):
            rows.append([
                "2026-03-25",
                _hms_from_ms(t_ms),
                sfn,
                3,
                1,
                12 + rid,
                101,
                5001,
                rid,
                round(20.0 + offset - drop, 2),
                round(-115.0 + drop, 2),
            ])
    rt, ds_id = _ingest_l1(tmp_path, "single_cp_guard", header, rows)
    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_id],
        params={"view": "v_l1_srs_valid", "metric_col": "preSinr"},
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "SINGLE_CHANGEPOINT"
    assert sd["anchor"]["changepoint_ts_ms"] is not None
    assert abs(sd["delta"] + 15.0) < 1.5


# ---------------------------------------------------------------------------
# 3. Decision 2 & 4 UI/Chart Checks, N=1 Collapse, Verifier 3.0 ueSymPos
# ---------------------------------------------------------------------------


def test_v69_decision4_custom_chart_axis_names_and_short_ms_ticks(tmp_path: Path) -> None:
    base_ms = 1774433481000.0  # 10:11:21.000 UTC
    rows_short = [
        {"ts_epoch_ms": base_ms + i * 10.0, "preSinr": 18.0 if i % 2 == 0 else 2.0, "slot_in_frame": 7 if i % 2 == 0 else 17}
        for i in range(40)
    ]
    spec_short = build_custom_chart_spec(
        rows_short,
        chart_type="scatter",
        title="Short Window Test",
        x_col="ts_epoch_ms",
        y_cols=["preSinr"],
        facet_col="slot_in_frame",
    )
    opt = spec_short["echarts_option"]
    assert opt.get("useUTC") is True
    assert opt["xAxis"]["name"] == "时间 (HH:MM:SS.mmm)"
    assert opt["xAxis"]["axisLabel"]["formatter"] == "{HH}:{mm}:{ss}.{SSS}"
    assert opt["series"][0]["symbolSize"] == 7
    assert opt["series"][0]["itemStyle"]["opacity"] == 0.92

    # Raw ts_rel_sec & radio_slot must be mapped to Chinese physical axis names
    rows_rel = [{"ts_rel_sec": i * 0.01, "preSinr": 15.0 + i * 0.1} for i in range(10)]
    spec_rel = build_custom_chart_spec(
        rows_rel, chart_type="scatter", title="Rel Time", x_col="ts_rel_sec", y_cols=["preSinr"]
    )
    assert spec_rel["echarts_option"]["xAxis"]["name"] == "相对时间 (秒)"

    rows_slot = [{"radio_slot": str(1000 + i), "preSinr": 15.0} for i in range(10)]
    spec_slot = build_custom_chart_spec(
        rows_slot, chart_type="bar", title="Slot Bar", x_col="radio_slot", y_cols=["preSinr"]
    )
    assert spec_slot["echarts_option"]["xAxis"]["name"] == "空口帧-时隙 (SFN / Slot)"

    # Verify index.html and chart_html.py contain Decision 2 & Decision 4 formatting logic
    repo_root = Path(__file__).resolve().parents[1]
    idx_txt = (repo_root / "src/srs_agent/app/static/index.html").read_text(encoding="utf-8")
    ch_txt = (repo_root / "src/srs_agent/reporting/chart_html.py").read_text(encoding="utf-8")
    for src_txt in (idx_txt, ch_txt):
        assert "Subframe" in src_txt
        assert "Cycle #" in src_txt
        assert "spec._xSpanMs < 5000" in src_txt


def test_v69_n1_small_sample_boundary_flood_collapsed() -> None:
    """150 N=1 claims must be collapsed to <= 6 boundary lines (5 individual + 1 summary)."""
    claims_map = {
        f"row_{i}.preSinr": ClaimableMetric(
            metric_path=f"row_{i}.preSinr",
            value=round(10.0 + i * 0.1, 2),
            unit="dB",
            label=f"SFN {100 + i} preSinr",
            sample_size=1,
        )
        for i in range(150)
    }
    art = ToolArtifact(
        artifact_id="art_n1_flood",
        tool_name="sql_tool",
        op="sandbox_sql",
        evidence_type=EvidenceType.GROUP_COMPARISON,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qfp_n1",
        semantic_fingerprint="sfp_n1",
        row_count=150,
        brief_highlights="150 per-frame rows",
        summary_json_path="/tmp/n1_flood.json",
        sha256="0" * 64,
        summary_dict={"op": "sandbox_sql"},
        claimable_metrics=claims_map,
    )
    claims, _reg, boundaries, _refs = _collect_v70_claims_and_registry(
        claim_registry=None,
        artifacts=[art],
    )
    assert len(claims) == 150
    small_lines = [b for b in boundaries if "小样本风险" in b]
    assert len(small_lines) == 1
    assert any("150 项" in b and "最小 N=1" in b for b in small_lines)


def test_v69_verifier_accepts_ueSymPos_and_slot_in_frame() -> None:
    """Verifier 3.0 must accept ueSymPos=12/13 and slot_in_frame=7/17 with zero repairs."""
    claim = VerifiedClaim(
        claim_id="art_p::periodic.srsUeNiDb.paired_jump",
        artifact_id="art_p",
        metric_path="periodic.srsUeNiDb.paired_jump",
        value=19.5,
        unit="dB",
        claim_text="底噪时隙内配对跳变幅度",
        evidence_kind="fact",
        sample_size=100,
    )
    text = (
        "在 SFN 100~199 区间内，检测到周期性时隙内结构性突变："
        "同一时隙 slot_in_frame=7 内，ueSymPos=12 与 ueSymPos=13 之间底噪配对跳变达到 19.5 dB。"
    )
    res = verify_natural_report_dual_ledger(
        draft_text=text,
        claims=[claim],
        queried_entities={
            "frmNum": [100, 199],
            "symIdx": [12, 13],
            "radio_slot": [7, 17],
        },
    )
    assert res["is_valid"] is True, f"Unexpected verifier diagnostics: {res.get('diagnostics')}"


def test_explicit_taValue_not_hijacked_by_ktcIdx_srsUeNiDb_periodic_split(tmp_path: Path) -> None:
    """数据集存在 ktcIdx 周期性帧内底噪 (srsUeNiDb) 差异时，显式查 taValue 严禁被劫持成 srsUeNiDb 周期散点图。"""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "ktcIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "taValue",
        "srsUeNiDb",
        "preSinr",
        "usrRsrp",
    ]
    base_dt = dt.datetime(2026, 3, 25, 1, 34, 52, tzinfo=dt.timezone.utc)
    base_ms = int(base_dt.timestamp() * 1000)

    def _build_rows(*, ta_jump: bool) -> list[list[Any]]:
        rows: list[list[Any]] = []
        # 80 帧 (~8s: 01:34:52 ~ 01:35:00)，每帧内 ktcIdx=0 与 ktcIdx=2 存在 20 dB srsUeNiDb 周期性帧内差异
        for i in range(80):
            t_ms = base_ms + i * 100
            t_dt = dt.datetime.fromtimestamp(t_ms / 1000.0, tz=dt.timezone.utc)
            sfn = (100 + i * 10) % 1024
            is_after = i >= 40  # ~01:34:56
            ta_val = (36.0 if is_after else 12.0) if ta_jump else 12.0
            for ktc, ni_v, sinr_v in ((0, -94.0, 2.0), (2, -114.0, 20.0)):
                rows.append(
                    [
                        t_dt.strftime("%Y/%m/%d"),
                        t_dt.strftime("%H:%M:%S"),
                        sfn,
                        3 if ktc == 0 else 8,
                        1,
                        12,
                        ktc,
                        101,
                        50001,
                        0,
                        ta_val,
                        ni_v,
                        sinr_v,
                        -85.0,
                    ]
                )
        return rows

    # 场景 A：taValue 在 01:34:56 附近发生真实阶跃突变 -> 必须保持 SINGLE_CHANGEPOINT 且输出 taValue 图
    rt_a, ds_a = _ingest_l1(tmp_path / "case_a", "ta_jump_ktc_ni", header, _build_rows(ta_jump=True))
    art_ta_jump = run_stat_tool(
        rt_a,
        op="anchor_anomaly_window",
        dataset_ids=[ds_a],
        params={"view": "v_l1_srs_valid", "metric_col": "taValue"},
    )
    sd_a = art_ta_jump.summary_dict
    assert sd_a["mutation_regime"] == "SINGLE_CHANGEPOINT"
    assert sd_a["metric"] == "taValue"
    assert sd_a["anchor"]["trigger_metric"] == "taValue"
    assert abs(float(sd_a["delta"]) - 24.0) < 1.0
    assert sd_a["child_chart_artifact_ids"]
    cs_a = rt_a.load_chart_spec(sd_a["child_chart_artifact_ids"][0])
    assert cs_a is not None
    assert "taValue" in cs_a["title"] or any("taValue" in s["name"] for s in cs_a["series"])
    assert "srsUeNiDb" not in cs_a["title"]

    # 场景 B：taValue 全窗平稳，但 srsUeNiDb 仍有 20 dB ktcIdx 周期分裂 -> 必须判 NO_SIGNIFICANT_MUTATION 且输出 taValue 图
    rt_b, ds_b = _ingest_l1(tmp_path / "case_b", "ta_flat_ktc_ni", header, _build_rows(ta_jump=False))
    art_ta_flat = run_stat_tool(
        rt_b,
        op="anchor_anomaly_window",
        dataset_ids=[ds_b],
        params={"view": "v_l1_srs_valid", "metric_col": "taValue"},
    )
    sd_b = art_ta_flat.summary_dict
    assert sd_b["mutation_regime"] == "NO_SIGNIFICANT_MUTATION"
    assert sd_b["metric"] == "taValue"
    assert sd_b["anchor"]["trigger_metric"] == "taValue"
    assert sd_b["child_chart_artifact_ids"]
    cs_b = rt_b.load_chart_spec(sd_b["child_chart_artifact_ids"][0])
    assert cs_b is not None
    assert "srsUeNiDb" not in cs_b["title"]

    # 对照场景 C：显式查 srsUeNiDb 时仍能精准检出 ktcIdx 周期性帧内结构突变
    art_ni = run_stat_tool(
        rt_b,
        op="anchor_anomaly_window",
        dataset_ids=[ds_b],
        params={"view": "v_l1_srs_valid", "metric_col": "srsUeNiDb"},
    )
    sd_c = art_ni.summary_dict
    assert sd_c["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"
    assert sd_c["metric"] == "srsUeNiDb"
    assert sd_c["periodic_mutation"]["dominant_dim"] in ("ktcIdx", "slot_in_frame")

