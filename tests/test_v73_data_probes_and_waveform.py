"""BesaMaster v7.3 Data, Causal Probes, Stat Tools, Joint Analysis & waveform_suite regression tests."""

from __future__ import annotations

import csv
import datetime as dt
import math
import re
from pathlib import Path
from typing import Any

import pytest

from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb, resolve_session_scs_khz
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.joint_l1_l2 import (
    _extrema_preserving_downsample,
    _natural_ambr_sort_key,
    compare_joint_ambr_ab,
)
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.schemas import ChartSpec, ContrastAnchor, SessionDatasetMount
from srs_agent.tools.causal_probes import _extrema_preserving_xy_points
from srs_agent.tools.drilldown_and_sql import (
    _AUTO_CLAIM_SKIP_COLS_LOWER,
    _DELTA_PAIR_ENTITY_KEYS,
    build_small_group_auto_deltas,
    run_safe_sql_tool,
)
from srs_agent.tools.joint_analysis import _sort_ambr_keys, run_joint_ambr_analysis
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import _extrema_preserving_xy_decimate, run_stat_tool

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


def _load_chart_spec(rt: ToolRuntime, art_id: str) -> ChartSpec:
    raw = rt.load_chart_spec(art_id)
    assert raw is not None
    return ChartSpec.model_validate(raw)


# ---------------------------------------------------------------------------
# 1. causal_probes.py: no hijacking of stable scalar L1 metrics
# ---------------------------------------------------------------------------


def test_v73_anchor_does_not_hijack_stable_scalar_l1_metrics(tmp_path: Path) -> None:
    """When instBfSinrGain[0..3] cliff-drops while scalar L1 metrics (taValue, usrRsrp,
    srsUeNiDb, kFactor) stay flat, explicit anchor_anomaly_window on those scalars MUST
    return NO_SIGNIFICANT_MUTATION on the requested metric (never hijacked by BFGain).
    Meanwhile bfgain_stream_spread_db and metric_col=None still expand/fallback properly."""
    settings, rt = _make_runtime(tmp_path / "ws_no_hijack")
    base_sec = 10 * 3600
    rows: list[dict[str, Any]] = []
    for i in range(40):
        dropped = i >= 20
        bf_v = 1.0 if dropped else 9.0
        post_v = 12.0 if dropped else 26.0
        rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": _hms_from_sec(base_sec + i),
                "frmNum": 100 + i,
                "subFrmNum": 0,
                "slotId": 0,
                "ueSymPos": 12,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 41001,
                "resourceId": 0,
                "taValue": 24,
                "usrRsrp": -85.0,
                "srsUeNiDb": -113.0,
                "kFactor": 8.0,
                "preSinr": 18.0,
                "instBfSinrGain[0]": bf_v,
                "instBfSinrGain[1]": bf_v,
                "instBfSinrGain[2]": bf_v,
                "instBfSinrGain[3]": bf_v,
                "postSinrPerUe[0]": post_v,
            }
        )
    csv_p = _write_csv(tmp_path / "no_hijack.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="no_hijack")

    for scalar_m in ("taValue", "usrRsrp", "srsUeNiDb", "kFactor"):
        art = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            dataset_ids=[ds.dataset_id],
            params={"view": "v_l1_srs_valid", "metric_col": scalar_m},
        )
        sd = art.summary_dict
        assert sd["metric"] == scalar_m, f"{scalar_m} was hijacked to {sd['metric']}"
        assert sd["mutation_regime"] == "NO_SIGNIFICANT_MUTATION", sd
        assert not sd.get("fallback_from_requested_metric"), sd

    # Explicit stream-aggregate bfgain_stream_spread_db STILL falls back to instBfSinrGain[0..3]
    art_spread = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "bfgain_stream_spread_db"},
    )
    assert art_spread.summary_dict["mutation_regime"] == "SINGLE_CHANGEPOINT"
    assert art_spread.summary_dict["metric"].startswith("instBfSinrGain[")

    # metric_col=None STILL detects the BFGain changepoint
    art_auto = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid"},
    )
    assert art_auto.summary_dict["mutation_regime"] == "SINGLE_CHANGEPOINT"


# ---------------------------------------------------------------------------
# 2. causal_probes.py: degenerate anchor guard, explicit L2 view, full ni_degraded, quote escaping
# ---------------------------------------------------------------------------


def test_v73_scan_t0_degenerate_anchor_explicit_l2_view_full_ni_and_quote_escape(tmp_path: Path) -> None:
    """Covers:
    (a) Degenerate anchor guard in exec_scan_t0_switches_and_comutations (no false INV-PHY-3 or delta=0);
    (b) Explicit params['view']='v_l2_537_valid' honored even when L1 is mounted;
    (c) ni_degraded computed over FULL comutations (not truncated top_comutations[:top_k]);
    (d) Single-quote escaping in anchor.cell_keys SQL interpolation."""
    settings, rt = _make_runtime(tmp_path / "ws_scan_t0")
    base_sec = 11 * 3600
    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []
    for i in range(40):
        anom = i >= 20
        hms = _hms_from_sec(base_sec + i)
        for res_id in (0, 1):
            # res 0 stays intact (-84 dBm), res 1 drops (-118 dBm), AND srsUeNiDb degrades (-114 -> -102 dBm),
            # while 8 extra columns shift even more strongly so srsUeNiDb falls outside top_k=5!
            rsrp_v = (-118.0 if (anom and res_id == 1) else -84.0)
            ni_v = -102.0 if anom else -114.0
            row_l1: dict[str, Any] = {
                "uwDate": "2026/05/26",
                "uwTime": hms,
                "frmNum": 200 + i,
                "subFrmNum": 0,
                "slotId": res_id,
                "ueSymPos": 10,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 42001,
                "resourceId": res_id,
                "srsSpfSwitch": 1,
                "usrRsrp": rsrp_v,
                "srsUeNiDb": ni_v,
                "preSinr": (2.0 if anom else 20.0) if res_id == 1 else 20.0,
                "instBfSinrGain[0]": 1.0 if anom else 9.0,
                "instBfSinrGain[1]": 1.0 if anom else 9.0,
                "instBfSinrGain[2]": 1.0 if anom else 9.0,
                "instBfSinrGain[3]": 1.0 if anom else 9.0,
                "postSinrPerUe[0]": 4.0 if anom else 26.0,
                "postSinrPerUe[1]": 4.0 if anom else 26.0,
                "postSinrPerUe[2]": 4.0 if anom else 26.0,
                "postSinrPerUe[3]": 4.0 if anom else 26.0,
                "cheReliaRho[0]": 0.15 if anom else 0.95,
                "cheReliaRho[1]": 0.15 if anom else 0.95,
            }
            # Add jitter on srsUeNiDb so its robust_z is smaller than the clean step columns above
            row_l1["srsUeNiDb"] = ni_v + ((i % 5) - 2) * 1.5
            l1_rows.append(row_l1)
        l2_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": hms,
                "frmNum": 200 + i,
                "slotNo": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 42001,
                "ambr": "1000M",
                "schErrCode": "0x0",
                "schType": "DRB",
                "suRank": 2,
                "schRank": 2,
                "dlMcs": 10 if anom else 24,
                "tb0SchMcs": 10 if anom else 24,
                "tb0TbByteLength": 800 if anom else 2600,
                "allocRbNum": 50,
                "bler": 0.25 if anom else 0.02,
            }
        )

    l1_csv = _write_csv(tmp_path / "scan_l1.csv", list(l1_rows[0].keys()), l1_rows)
    l2_csv = _write_csv(tmp_path / "scan_l2.csv", list(l2_rows[0].keys()), l2_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, display_name="scan_t0_ds")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    # (a) Degenerate anchor guard
    degen_anc = ContrastAnchor(
        anchor_id="anc_degen",
        cell_keys=["101_1"],
        crntis=[42001],
        ref_ts_ms=(1000.0, 2000.0),
        anom_ts_ms=(1000.0, 2000.0),
        changepoint_ts_ms=None,
        trigger_metric="srsUeNiDb",
    )
    art_degen = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": degen_anc.model_dump()},
    )
    sd_d = art_degen.summary_dict
    assert sd_d["skipped_degenerate_anchor"] is True
    assert sd_d["reason"] == "NO_CHANGEPOINT_ANCHOR"
    assert art_degen.claimable_metrics == {}
    assert sd_d["physics_audit"]["INV-PHY-3_static_switches_zero_flip"]["triggered"] is False

    # Obtain real changepoint anchor
    anc_art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "instBfSinrGain[0]"},
    )
    real_anc = anc_art.summary_dict["anchor"]
    assert real_anc["changepoint_ts_ms"] is not None

    # (b) Explicit view='v_l2_537_valid' respected when L1 is also mounted
    art_l2 = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": real_anc, "view": "v_l2_537_valid"},
    )
    assert art_l2.summary_dict["view"] == "v_l2_537_valid"

    # (c) ni_degraded computed over FULL comutations even with small top_k=5
    art_ni = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": real_anc, "top_k": 5},
    )
    phy1 = art_ni.summary_dict["physics_audit"]["INV-PHY-1_partial_resource_split"]
    assert phy1["ni_degraded"] is True, art_ni.summary_dict
    assert phy1["refutes_external_environment"] is False

    # (d) Single quotes in anchor.cell_keys escaped cleanly (no SQL syntax error)
    quoted_anc = dict(real_anc)
    quoted_anc["cell_keys"] = ["101'1", "101_1"]
    art_q = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": quoted_anc},
    )
    assert art_q.summary_dict["view"] == "v_l1_srs_valid"


# ---------------------------------------------------------------------------
# 3. causal_probes.py: decompose cross-layer where_sql, ueSymPos key, flat cheReliaRho[0]
# ---------------------------------------------------------------------------


def test_v73_decompose_cross_layer_where_uesympos_key_and_flat_chereliarho(tmp_path: Path) -> None:
    """Covers:
    (a) exec_decompose_window_contrast uses _resolve_compatible_where_for_view so L1-only where_sql
        does not crash on v_l2_537_valid with BinderException;
    (b) tf_ni_contrast outputs 'ueSymPos' key when ueSymPos column was used;
    (c) _scan_periodic_intra_frame_mutation resolves flat cheReliaRho[0]."""
    settings, rt = _make_runtime(tmp_path / "ws_decomp")
    base_sec = 12 * 3600
    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []
    for i in range(40):
        anom = i >= 20
        hms = _hms_from_sec(base_sec + i)
        l1_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": hms,
                "frmNum": 300 + i,
                "subFrmNum": 0,
                "slotId": 0,
                "ueSymPos": 12,
                "ktcIdx": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 43001,
                "resourceId": 0,
                "usrRsrp": -110.0 if anom else -84.0,
                "srsUeNiDb": -113.0,
                "preSinr": 5.0 if anom else 20.0,
                "instBfSinrGain[0]": 2.0 if anom else 8.5,
                "instBfSinrGain[1]": 8.5,
            }
        )
        l2_rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": hms,
                "frmNum": 300 + i,
                "slotNo": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 43001,
                "ambr": "1000M",
                "schErrCode": "0x0",
                "schType": "DRB",
                "suRank": 2,
                "schRank": 2,
                "dlMcs": 12 if anom else 22,
                "tb0SchMcs": 12 if anom else 22,
                "tb0TbByteLength": 1000 if anom else 2200,
                "allocRbNum": 50,
            }
        )
    l1_csv = _write_csv(tmp_path / "dec_l1.csv", list(l1_rows[0].keys()), l1_rows)
    l2_csv = _write_csv(tmp_path / "dec_l2.csv", list(l2_rows[0].keys()), l2_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, display_name="dec_ds")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    anc_art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "instBfSinrGain[0]"},
    )
    real_anc = anc_art.summary_dict["anchor"]

    # L1-only where_sql ('resourceId = 0') MUST NOT raise BinderException on v_l2_537_valid
    dec_art = run_stat_tool(
        rt,
        op="decompose_window_contrast",
        dataset_ids=[ds.dataset_id],
        params={"anchor": real_anc, "where_sql": "resourceId = 0"},
    )
    l1_dec = dec_art.summary_dict["l1_decomposition"]
    l2_dec = dec_art.summary_dict["l2_decomposition"]
    assert l2_dec.get("metric_contrasts"), "L2 decomposition should succeed via compatible where fallback"
    tf_ni = l1_dec.get("sym_ktc_ni_contrast") or []
    assert tf_ni, l1_dec
    assert "ueSymPos" in tf_ni[0] and "symIdx" not in tf_ni[0], tf_ni[0]

    # Periodic intra-frame mutation purely on flat cheReliaRho[0]
    per_rows: list[dict[str, Any]] = []
    for f_idx in range(60):
        sfn = 500 + f_idx
        for slot_in_f, rho_v in ((7, 0.25), (17, 0.92)):
            per_rows.append(
                {
                    "uwDate": "2026/05/26",
                    "uwTime": "12:30:00",
                    "frmNum": sfn,
                    "subFrmNum": slot_in_f // 2,
                    "slotId": slot_in_f % 2,
                    "ueSymPos": 12,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 43009,
                    "resourceId": 0,
                    "usrRsrp": -85.0,
                    "srsUeNiDb": -114.0,
                    "preSinr": 18.0,
                    "cheReliaRho[0]": rho_v,
                }
            )
    per_csv = _write_csv(tmp_path / "per_rho.csv", list(per_rows[0].keys()), per_rows)
    ds_per, _ = ingest_dataset([str(per_csv)], settings=settings, db=rt.db, display_name="per_rho_ds")
    anc_per = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_per.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "cheReliaRho[0]"},
    )
    assert anc_per.summary_dict["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"


# ---------------------------------------------------------------------------
# 4. 4-tuple (first, min, max, last) extrema-preserving decimation
# ---------------------------------------------------------------------------


def test_v73_extrema_preserving_4tuple_decimation() -> None:
    """All 3 decimation helpers preserve exact first, last, global min dip, and global max spike."""
    pts: list[list[float]] = [[float(i * 10), 10.0 + (i % 3) * 0.1] for i in range(4000)]
    pts[0][1] = 1.25
    pts[1237][1] = -88.5  # hidden 1-sample cliff dip
    pts[2719][1] = 99.75  # hidden 1-sample sharp spike
    pts[-1][1] = 2.75

    for fn in (_extrema_preserving_xy_points, _extrema_preserving_downsample, _extrema_preserving_xy_decimate):
        dec = fn(pts, 200)
        assert len(dec) <= 200
        assert dec[0] == pts[0]
        assert dec[-1] == pts[-1]
        ys = [p[1] for p in dec]
        xs = [p[0] for p in dec]
        assert min(ys) == pytest.approx(-88.5)
        assert max(ys) == pytest.approx(99.75)
        assert xs == sorted(xs), "Decimated timestamps must remain monotonically non-decreasing"


# ---------------------------------------------------------------------------
# 5. stat_tools.py: audit_confounders isolation, linear dBm mean, compare_groups Simpson
# ---------------------------------------------------------------------------


def test_v73_audit_confounders_no_clobber_linear_dbm_and_compare_groups_simpson(tmp_path: Path) -> None:
    """Covers:
    (a) _exec_audit_confounders NEVER overwrites L1 target or unmatched L2 target with postSinrPerUe[0];
        companion L1 Simpson stays strictly in companion_l1_simpson with companion_l1_simpson_reversal=True
        and non-contradictory highlights;
    (b) _audit_single_confounder computes linear power mean for dBm confounders (usrRsrp);
    (c) compare_groups requires consistent weighted_diff * overall_diff < 0 on P50/Mean separately."""
    settings, rt = _make_runtime(tmp_path / "ws_stat_v73")
    ds_ids: list[str] = []
    mounts: list[SessionDatasetMount] = []

    for arm, strong_n, weak_n, post_s, post_w, tb_v, rsrp_a, rsrp_b in (
        ("A", 40, 10, 22.0, 6.0, 1400, -70.0, -100.0),
        ("B", 10, 40, 24.0, 9.0, 1100, -70.0, -100.0),
    ):
        l1_rows: list[dict[str, Any]] = []
        l2_rows: list[dict[str, Any]] = []
        idx = 0
        for cnt, pre_v, post_v, rsrp_v in (
            (strong_n, 20.0, post_s, rsrp_a),
            (weak_n, 4.0, post_w, rsrp_b),
        ):
            for _ in range(cnt):
                # L1 at 09:00:xx, L2 at 11:00:xx (disjoint -> unmatched in v_segment_window!)
                l1_rows.append(
                    {
                        "uwDate": "2026/05/26",
                        "uwTime": f"09:00:{idx % 60:02d}",
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": 21001 + (idx % 4),
                        "frmNum": 100 + idx,
                        "subFrmNum": 0,
                        "slotId": 0,
                        "symIdx": 10,
                        "resourceId": 0,
                        "usrRsrp": rsrp_v,
                        "srsUeNiDb": -110.0,
                        "preSinr": pre_v,
                        "postSinrPerUe[0]": post_v,
                        "instBfSinrGain[0]": post_v - pre_v,
                    }
                )
                l2_rows.append(
                    {
                        "uwDate": "2026/05/26",
                        "uwTime": f"11:00:{idx % 60:02d}",
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": 21001 + (idx % 4),
                        "ambr": "1000M",
                        "frmNum": 500 + idx,
                        "slotNo": 0,
                        "tb0TbByteLength": tb_v,
                        "allocRbNum": 50,
                        "suRank": 2,
                        "schRank": 2,
                    }
                )
                idx += 1
        l1_csv = _write_csv(tmp_path / f"v73_conf_{arm}_l1.csv", list(l1_rows[0].keys()), l1_rows)
        l2_csv = _write_csv(tmp_path / f"v73_conf_{arm}_l2.csv", list(l2_rows[0].keys()), l2_rows)
        ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, display_name=f"v73_conf_{arm}")
        attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)
        ds_ids.append(ds.dataset_id)
        mounts.append(SessionDatasetMount(session_id="s_v73_conf", dataset_id=ds.dataset_id, role_arm=arm, label=f"Arm {arm}"))

    # (a1) L1 non-reversing target srsUeNiDb MUST NOT be overwritten by postSinrPerUe[0]
    art_l1 = run_stat_tool(
        rt,
        op="audit_confounders",
        dataset_ids=ds_ids,
        mounts=mounts,
        params={
            "view": "v_l1_srs_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_metric": "srsUeNiDb",
        },
    )
    sd_l1 = art_l1.summary_dict
    assert sd_l1["target_metric"] == "srsUeNiDb", sd_l1
    assert sd_l1["primary_simpson_reversal"] is False
    assert sd_l1["companion_l1_simpson_reversal"] is True
    assert sd_l1["simpson_reversal"] is True
    assert sd_l1["companion_l1_simpson"]["target_metric"] == "postSinrPerUe[0]"
    assert "主目标未反转" in art_l1.brief_highlights

    # (b) usrRsrp confounder detail MUST use linear power mean, NOT arithmetic mean!
    # Arm A has 40x(-70 dBm) + 10x(-100 dBm): arithmetic=-76.0 dBm, linear=10*log10(0.8*1e-7 + 0.2*1e-10) ~= -70.968 dBm
    rsrp_det = next((d for d in sd_l1["confounder_details"] if d["column"] == "usrRsrp"), None)
    assert rsrp_det is not None
    expected_lin_a = 10.0 * math.log10((40 * 10 ** (-7.0) + 10 * 10 ** (-10.0)) / 50.0)
    expected_lin_b = 10.0 * math.log10((10 * 10 ** (-7.0) + 40 * 10 ** (-10.0)) / 50.0)
    assert rsrp_det["mean_a"] == pytest.approx(expected_lin_a, abs=0.02)
    assert rsrp_det["mean_b"] == pytest.approx(expected_lin_b, abs=0.02)

    # (a2) Unmatched L2 target (disjoint L1/L2) MUST NOT be overwritten by postSinrPerUe[0]
    art_l2 = run_stat_tool(
        rt,
        op="audit_confounders",
        dataset_ids=ds_ids,
        mounts=mounts,
        params={
            "view": "v_l2_537_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_metric": "tb0TbByteLength",
        },
    )
    sd_l2 = art_l2.summary_dict
    assert sd_l2["target_metric"] == "tb0TbByteLength", sd_l2
    assert sd_l2["primary_simpson_reversal"] is False
    assert sd_l2["companion_l1_simpson_reversal"] is True
    assert sd_l2["companion_l1_simpson"]["target_metric"] == "postSinrPerUe[0]"
    assert "主目标未反转" in art_l2.brief_highlights

    # (c) compare_groups separate P50 vs Mean Simpson reversal guard (no mixed counter false positive)
    # Stratum 0: A=[10,10,10,10,100] (p50=10, mean=28), B=[9,9,9,9,200] (p50=9, mean=47.2) -> dp=-1, dm=+19.2
    # Stratum 1: A=[20,20,20,20,20] (p50=20, mean=20), B=[25,25,25,25,1] (p50=25, mean=20.2) -> dp=+5, dm=+0.2
    # Overall: A p50=15, mean=24; B p50=17, mean=33.7 -> overall dp=+2 > 0, dm=+9.7 > 0!
    # Wait: make Stratum 1 have dm < 0 while dp > 0 so mixed counter would hit both strata, while separately neither hits >50%!
    cmp_rows: list[dict[str, Any]] = []
    # Stratum 0 (10 rows): A=[10,10,10,10,10], B=[9,9,9,9,90] -> dp=-1 (<0 reverses overall dp>0), dm=+15.2 (>0 same as overall dm>0)
    # Stratum 1 (10 rows): A=[20,20,20,20,20], B=[22,22,22,22,0] -> dp=+2 (>0 same as overall dp>0), dm=-2.4 (<0 reverses overall dm>0)
    # Overall (20 rows): A p50=15, mean=15; B p50=15.5 (dp=+0.5>0), mean=21.4 (dm=+6.4>0)
    # Weighted: w_dp = +0.5 (>0, NOT reversed), w_dm = +6.4 (>0, NOT reversed)!
    # Old buggy mixed counter counted BOTH strata (rev_cnt=2, rev_weight=100%) and falsely fired Simpson!
    def _mk_cmp_ds(arm_tag: str, s0_vals: list[float], s1_vals: list[float]) -> tuple[str, SessionDatasetMount]:
        rows_c: list[dict[str, Any]] = []
        idx_c = 0
        for st_id, vals in ((0, s0_vals), (1, s1_vals)):
            for v in vals:
                rows_c.append(
                    {
                        "uwDate": "2026/05/26",
                        "uwTime": f"13:00:{idx_c:02d}",
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": 30001,
                        "frmNum": idx_c,
                        "subFrmNum": 0,
                        "slotId": 0,
                        "resourceId": st_id,
                        "preSinr": v,
                    }
                )
                idx_c += 1
        cp = _write_csv(tmp_path / f"cmp_{arm_tag}.csv", list(rows_c[0].keys()), rows_c)
        d_obj, _ = ingest_dataset([str(cp)], settings=settings, db=rt.db, display_name=f"cmp_{arm_tag}")
        return d_obj.dataset_id, SessionDatasetMount(
            session_id="s_cmp", dataset_id=d_obj.dataset_id, role_arm=arm_tag, label=f"Arm {arm_tag}"
        )

    da, ma = _mk_cmp_ds("A", [10, 10, 10, 10, 10], [20, 20, 20, 20, 20])
    db_, mb = _mk_cmp_ds("B", [9, 9, 9, 9, 90], [22, 22, 22, 22, 0])
    art_cmp = run_stat_tool(
        rt,
        op="compare_groups",
        dataset_ids=[da, db_],
        mounts=[ma, mb],
        params={
            "view": "v_l1_srs_valid",
            "metric_col": "preSinr",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "strata_col": "resourceId",
        },
    )
    assert art_cmp.summary_dict["simpson_reversal"] is False, art_cmp.summary_dict


# ---------------------------------------------------------------------------
# 6. stat_tools.py: waveform_suite (docs/11:68) + joint_l1_l2 unpushed where_sql warning
# ---------------------------------------------------------------------------


def test_v73_waveform_suite_multicell_multistream_and_joint_unpushed_where(tmp_path: Path) -> None:
    """Tests new domain_workflow='waveform_suite' / 'waveform' with 2 cells x 6 streams @ 15 kHz SCS,
    extrema-preserving decimation, ChartSpec artifacts, and per-cell/per-stream claims, plus
    [WHERE_NOT_PUSHED_DOWN] warning in domain_workflow:joint_l1_l2."""
    settings, rt = _make_runtime(tmp_path / "ws_waveform")
    base_sec = 14 * 3600
    rows: list[dict[str, Any]] = []
    # 2 cells x 120 time steps x 6 streams (instBfSinrGain[0..5]) at 15 kHz SCS
    for cell_id, phy_id, base_g in ((101, 1, 8.0), (202, 2, 5.0)):
        for i in range(120):
            row: dict[str, Any] = {
                "uwDate": "2026/05/26",
                "uwTime": _hms_from_sec(base_sec + (i // 2)),
                "frmNum": 100 + i,
                "subFrmNum": (i % 2) * 5,
                "slotId": 0,
                "logicCellId": cell_id,
                "l2PhyCellInst": phy_id,
                "crnti": 51001,
                "resourceId": 0,
                "usrRsrp": -84.0 if cell_id == 101 else -91.0,
                "preSinr": 18.0,
                "srsUeNiDb": -113.0,
            }
            for s in range(6):
                val = base_g - 0.5 * s
                # Inject 1-sample cliff dip in cell 202 stream 5 at i=63
                if cell_id == 202 and s == 5 and i == 63:
                    val = -15.5
                row[f"instBfSinrGain[{s}]"] = val
            rows.append(row)

    csv_p = _write_csv(tmp_path / "wf_6stream_15khz.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="wf_15k", scs_khz=15)

    # Test waveform_suite with tight per-series cap (32) to trigger 4-tuple extrema decimation
    wf_art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={
            "workflow": "waveform_suite",
            "metrics": ["instBfSinrGain[*]"],
            "max_points_per_series": 32,
        },
    )
    sd = wf_art.summary_dict
    assert sd["op"] == "domain_workflow"
    assert sd["workflow"] == "waveform_suite"
    assert sd["scs_khz"] == 15
    assert sd["x_axis_col"] == "ts_epoch_ms"
    assert sd["x_unit"] == "epoch_ms"
    assert sd["decimation"] == "extrema_4tuple_first_min_max_last"
    assert sd["cells"] == ["101_1", "202_2"]
    assert len(sd["streams"]) == 6
    assert len(sd["child_chart_artifact_ids"]) == 1

    # Verify ChartSpec: 2 cells x 6 streams = 12 series, SCS=15, and hidden -15.5 dip preserved!
    spec = _load_chart_spec(rt, sd["child_chart_artifact_ids"][0])
    assert spec.scs_khz == 15
    assert spec.x_unit == "epoch_ms"
    assert len(spec.series) == 12
    s_202_5 = next(s for s in spec.series if "202_2" in s.name and "instBfSinrGain[5]" in s.name)
    assert len(s_202_5.data) <= 32
    assert min(p[1] for p in s_202_5.data) == pytest.approx(-15.5)

    # Verify per-cell and per-stream summary claims exist
    assert "$.waveform.cells_count" in wf_art.claimable_metrics
    assert "$.waveform.streams_count" in wf_art.claimable_metrics
    assert "$.waveform.stream.instBfSinrGain[5].min" in wf_art.claimable_metrics
    assert wf_art.claimable_metrics["$.waveform.stream.instBfSinrGain[5].min"].value == pytest.approx(-15.5)
    assert "$.waveform.cell.202_2.instBfSinrGain[5].min" in wf_art.claimable_metrics

    # Verify 'waveform' alias also works
    wf_alias = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "waveform"},
    )
    assert wf_alias.summary_dict["workflow"] == "waveform_suite"
    assert len(wf_alias.summary_dict["child_chart_artifact_ids"]) >= 1

    # Verify joint_l1_l2 transparent [WHERE_NOT_PUSHED_DOWN] warning on non-pushable predicate
    l2_rows = [
        {
            "uwDate": "2026/05/26",
            "uwTime": _hms_from_sec(base_sec + i),
            "frmNum": 100 + i,
            "slotNo": 0,
            "logicCellId": 101,
            "l2PhyCellInst": 1,
            "crnti": 51001,
            "ambr": "1000M",
            "schErrCode": "0x0",
            "schType": "DRB",
            "suRank": 2,
            "schRank": 2,
            "tb0SchMcs": 20,
            "tb0TbByteLength": 2000,
            "allocRbNum": 50,
        }
        for i in range(20)
    ]
    l2_csv = _write_csv(tmp_path / "wf_l2.csv", list(l2_rows[0].keys()), l2_rows)
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    j_unpushed = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "joint_l1_l2", "where_sql": "cell_key = '101_1' AND preSinr < 10"},
    )
    assert any("[WHERE_NOT_PUSHED_DOWN]" in lim for lim in j_unpushed.limitations), j_unpushed.limitations
    assert "preSinr < 10" in str(j_unpushed.summary_dict.get("unpushed_where_predicates") or "")

    j_pushed = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "joint_l1_l2", "where_sql": "cell_key = '101_1'"},
    )
    assert not any("[WHERE_NOT_PUSHED_DOWN]" in lim for lim in j_pushed.limitations), j_pushed.limitations


# ---------------------------------------------------------------------------
# 7. duckdb_session.py & etl_srs.py: mixed-SCS resolve, srs_period_slots scaling,
#    auto_sentinels CODE_VERIFIED guard, v_segment_window multi-stream projection
# ---------------------------------------------------------------------------


def test_v73_duckdb_scs_mixed_ab_srs_period_auto_sentinels_and_v_segment_window(tmp_path: Path) -> None:
    """Covers:
    (a) resolve_session_scs_khz prioritizes target dataset_ids over global meta['scs_khz'] in mixed-SCS A/B;
    (b) srs_period_slots scales with scs_khz (40 @ 15kHz vs 80 @ 30kHz);
    (c) _detect_unmapped_auto_sentinels skips CODE_VERIFIED & declared-sentinel VERIFIED cols, while masking UNMAPPED_FIELD;
    (d) v_segment_window projects postSinrPerUe[1..3], instBfSinrGain[1..3], and bfgain_stream_spread_db."""
    settings, rt = _make_runtime(tmp_path / "ws_duckdb_v73")

    def _make_l1_rows(scs: int) -> list[dict[str, Any]]:
        # Two resources separated by 50 slots:
        # At 15 kHz (srs_period_slots=40): gap 50 > 40 -> 2 separate sounding rounds!
        # At 30 kHz (srs_period_slots=80): gap 50 <= 80 -> 1 single sounding round!
        slots_per_subf = max(1, scs // 15)
        slots_per_frm = 10 * slots_per_subf
        out: list[dict[str, Any]] = []
        for idx_r, (r_slot, res_id, unmapped_v) in enumerate([(0, 0, 10), (50, 1, 12), (200, 0, 11), (201, 1, 13), (400, 0, 65535), (401, 1, 9)]):
            frm = r_slot // slots_per_frm
            rem = r_slot % slots_per_frm
            subf = rem // slots_per_subf
            sl = rem % slots_per_subf
            out.append(
                {
                    "uwDate": "2026/05/26",
                    "uwTime": f"15:00:{idx_r:02d}",
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sl,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 61001,
                    "resourceId": res_id,
                    "usrRsrp": -85.0,
                    "preSinr": 18.0,
                    "srsUeNiDb": -113.0,
                    "postSinrPerUe[0]": 24.0,
                    "postSinrPerUe[1]": 23.0,
                    "postSinrPerUe[2]": 21.0,
                    "postSinrPerUe[3]": 20.0,
                    "instBfSinrGain[0]": 8.0,
                    "instBfSinrGain[1]": 7.5,
                    "instBfSinrGain[2]": 6.0,
                    "instBfSinrGain[3]": 5.0,
                    "customUnmappedV73": unmapped_v,
                }
            )
        return out

    csv_30 = _write_csv(tmp_path / "ds30.csv", list(_make_l1_rows(30)[0].keys()), _make_l1_rows(30))
    csv_15 = _write_csv(tmp_path / "ds15.csv", list(_make_l1_rows(15)[0].keys()), _make_l1_rows(15))
    ds30, _ = ingest_dataset([str(csv_30)], settings=settings, db=rt.db, display_name="ds30", scs_khz=30)
    ds15, _ = ingest_dataset([str(csv_15)], settings=settings, db=rt.db, display_name="ds15", scs_khz=15)

    # Attach L2 to ds30 to verify v_segment_window multi-stream projection
    l2_rows = [
        {
            "uwDate": "2026/05/26",
            "uwTime": f"15:00:{i:02d}",
            "frmNum": i * 2,
            "slotNo": 0,
            "logicCellId": 101,
            "l2PhyCellInst": 1,
            "crnti": 61001,
            "ambr": "1000M",
            "schErrCode": "0x0",
            "schType": "DRB",
            "tb0TbByteLength": 2000,
            "allocRbNum": 50,
        }
        for i in range(6)
    ]
    l2_csv = _write_csv(tmp_path / "ds30_l2.csv", list(l2_rows[0].keys()), l2_rows)
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds30.dataset_id, scs_khz=30)

    # (a) Mixed-SCS A/B session: dataset-scoped resolve_session_scs_khz MUST beat global meta['scs_khz'] in both directions!
    with open_session_duckdb(rt.db, dataset_ids=[ds30.dataset_id, ds15.dataset_id], catalog=rt.catalog) as (con, meta):
        assert meta["scs_khz"] in (15, 30)
        assert resolve_session_scs_khz(rt.db, con, [ds15.dataset_id], meta) == 15
        assert resolve_session_scs_khz(rt.db, con, [ds30.dataset_id], meta) == 30
        assert resolve_session_scs_khz(rt.db, con, [ds15.dataset_id], {"scs_khz": 30}) == 15
        assert resolve_session_scs_khz(rt.db, con, [ds30.dataset_id], {"scs_khz": 15}) == 30
        assert resolve_session_scs_khz(None, con, [ds15.dataset_id], {"scs_khz": 30}) == 15
        assert resolve_session_scs_khz(None, con, [ds30.dataset_id], {"scs_khz": 15}) == 30

        # (b) srs_period_slots scaling: 50-slot gap splits into 2 rounds at 15kHz vs 1 round at 30kHz
        sr_30 = con.execute(
            f"SELECT COUNT(DISTINCT sounding_round_id) FROM v_l1_srs_valid WHERE dataset_id = '{ds30.dataset_id}' AND radio_slot <= 50"
        ).fetchone()[0]
        sr_15 = con.execute(
            f"SELECT COUNT(DISTINCT sounding_round_id) FROM v_l1_srs_valid WHERE dataset_id = '{ds15.dataset_id}' AND radio_slot <= 50"
        ).fetchone()[0]
        assert sr_30 == 1, f"30kHz should group 50-slot gap into 1 round (<=80), got {sr_30}"
        assert sr_15 == 2, f"15kHz should split 50-slot gap into 2 rounds (>40), got {sr_15}"

        # (c) auto_detected_sentinels catches UNMAPPED_FIELD customUnmappedV73=65535
        auto_s = meta.get("auto_detected_sentinels") or {}
        assert "customUnmappedV73" in auto_s
        assert 65535 in auto_s["customUnmappedV73"]["sentinels"]

        # (d) v_segment_window projects postSinrPerUe[1..3], instBfSinrGain[1..3], bfgain_stream_spread_db
        sw_cols = {str(r[0]) for r in con.execute("DESCRIBE v_segment_window").fetchall()}
        for col_req in (
            "postSinrPerUe[1]",
            "postSinrPerUe[2]",
            "postSinrPerUe[3]",
            "instBfSinrGain[1]",
            "instBfSinrGain[2]",
            "instBfSinrGain[3]",
            "bfgain_stream_spread_db",
        ):
            assert col_req in sw_cols, f"v_segment_window missing {col_req}"


# ---------------------------------------------------------------------------
# 8. joint_l1_l2.py & joint_analysis.py: ts_epoch_ms, streams [2..3] A/B,
#    Decision 2 L2-only consistency, coverage_status='partial', units, natural AMBR sort
# ---------------------------------------------------------------------------


def test_v73_joint_l1l2_ts_ms_4stream_ab_decision2_coverage_units_and_sort(tmp_path: Path) -> None:
    """Covers all Task 4 joint_l1_l2.py & joint_analysis.py upgrades."""
    settings, rt = _make_runtime(tmp_path / "ws_joint_v73")

    # Natural AMBR sort unification
    assert _sort_ambr_keys(["1G", "1000M", "200M", "500M"]) == ["200M", "500M", "1000M", "1G"]
    assert sorted(["1G", "1000M", "200M", "500M"], key=_natural_ambr_sort_key) == ["200M", "500M", "1000M", "1G"]

    base_sec = 16 * 3600

    def _ingest_joint_arm(tag: str, bf2_v: float, bf3_v: float, add_audit_row: bool = False) -> str:
        # L1: 16:00:10..16:00:29 (20s), CRNTI 70001 only (matched to AMBR='500M'), multiple rows per second!
        l1_rows: list[dict[str, Any]] = []
        for s in range(10, 30):
            for sub in (0, 5):  # 2 rows in the same whole second -> ts_epoch_ms separates them by 5ms!
                l1_rows.append(
                    {
                        "uwDate": "2026/05/26",
                        "uwTime": _hms_from_sec(base_sec + s),
                        "frmNum": (s * 100 + sub) % 1024,
                        "subFrmNum": sub,
                        "slotId": 0,
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": 70001,
                        "resourceId": 0,
                        "codeUsrSpfFlag": 1,
                        "usrRsrp": -85.0,
                        "preSinr": 18.0,
                        "srsUeNiDb": -113.0,
                        "cheReliaRho[0]": 0.90,
                        "cheReliaRho[1]": 0.88,
                        "cheReliaRho[2]": 0.80 if tag == "A" else 0.86,
                        "cheReliaRho[3]": 0.78 if tag == "A" else 0.84,
                        "instBfSinrGain[0]": 8.0,
                        "instBfSinrGain[1]": 7.5,
                        "instBfSinrGain[2]": bf2_v,
                        "instBfSinrGain[3]": bf3_v,
                        "portFreqRsrpUser[0]": -84.0,
                        "portFreqRsrpUser[1]": -85.0,
                        "portFreqRsrpUser[2]": -86.0,
                        "portFreqRsrpUser[3]": -87.0,
                    }
                )
        if add_audit_row:
            # Trigger non-VALID_FLOW / structure audit row via missing/abnormal ueLayerNum or malformed row
            # Actually flow_status='FLOW_CONTROL' is triggered when flow_ctrl or malformed; let's inject a short CSV row below!
            pass

        l1_csv = tmp_path / f"joint_{tag}_l1.csv"
        _write_csv(l1_csv, list(l1_rows[0].keys()), l1_rows)
        if add_audit_row:
            # Append a structurally truncated row to trigger v_audit_rows > 0
            with l1_csv.open("a", encoding="utf-8") as fh:
                fh.write("2026/05/26,16:00:25,999\n")

        # L2: 16:00:00..16:00:39 (40s) -> spans BEFORE and AFTER L1 overlap [16:00:10..16:00:29]!
        # AMBR='500M' (CRNTI 70001 -> HAS L1 match -> cropped to overlap 20s)
        # AMBR='200M' (CRNTI 70002 -> NO L1 match, spans both inside & outside overlap -> Decision 2 full window 40 rows!)
        l2_rows: list[dict[str, Any]] = []
        for s in range(0, 40):
            for ambr_k, crnti_v, tb_v in (("500M", 70001, 2000 if tag == "A" else 2400), ("200M", 70002, 1200)):
                l2_rows.append(
                    {
                        "uwDate": "2026/05/26",
                        "uwTime": _hms_from_sec(base_sec + s),
                        "frmNum": (s * 100) % 1024,
                        "slotNo": 0,
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": crnti_v,
                        "ambr": ambr_k,
                        "schErrCode": "0x0",
                        "schType": "DRB",
                        "weightTypeDlsch": "SRS",
                        "suOrMuFlag": "SU",
                        "suRank": 2,
                        "schRank": 2,
                        "cw0SuMcs": 20,
                        "tb0SchMcs": 20 if tag == "A" else 22,
                        "tb0TbByteLength": tb_v,
                        "allocRbNum": 50,
                        "bler": 0.05,
                    }
                )
        l2_csv = _write_csv(tmp_path / f"joint_{tag}_l2.csv", list(l2_rows[0].keys()), l2_rows)
        ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, display_name=f"joint_{tag}")
        attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)
        return ds.dataset_id

    did_a = _ingest_joint_arm("A", bf2_v=4.0, bf3_v=3.5, add_audit_row=True)
    did_b = _ingest_joint_arm("B", bf2_v=7.0, bf3_v=6.5, add_audit_row=False)
    mounts = [
        SessionDatasetMount(session_id="s_j73", dataset_id=did_a, role_arm="A", label="Arm A"),
        SessionDatasetMount(session_id="s_j73", dataset_id=did_b, role_arm="B", label="Arm B"),
    ]

    summary_art, chart_arts = run_joint_ambr_analysis(rt, dataset_ids=[did_a, did_b], mounts=mounts)
    sd = summary_art.summary_dict

    # 1. Real coverage_status propagated ('partial' because arm A has an audit row!)
    assert summary_art.coverage_status == "partial", summary_art.coverage_status
    assert all(c.coverage_status == "partial" for c in chart_arts)

    # 2. Decision 2 KPI-vs-series consistency for L2-only AMBR ('200M' spans inside & outside overlap):
    # Its KPI valid_drb_rows MUST be 40 (full window, matching its uncropped series), NOT 20!
    kpis_a = sd["datasets"][did_a]["l2_kpis"]
    assert kpis_a["500M"]["valid_drb_rows"] == 20  # matched L1 -> cropped to overlap
    assert kpis_a["200M"]["valid_drb_rows"] == 40  # L2-only -> full uncropped KPIs matching full series!
    assert kpis_a["200M"].get("l2_only_full_window") is True

    # 3. Streams [2..3] included in compare_joint_ambr_ab
    ab_500 = sd["ab_comparison"]["per_ambr"]["500M"]["l1_diffs"]
    assert "mean_instBfSinrGain_2" in ab_500
    assert ab_500["mean_instBfSinrGain_2"]["delta"] == pytest.approx(3.0, abs=1e-3)
    assert "mean_instBfSinrGain_3" in ab_500
    assert ab_500["mean_instBfSinrGain_3"]["delta"] == pytest.approx(3.0, abs=1e-3)
    assert "mean_cheReliaRho_2_norm" in ab_500
    assert "mean_cheReliaRho_3_norm" in ab_500

    # 4. Explicit units on A/B diff claims
    claims = summary_art.claimable_metrics
    assert claims["$.ab_comparison.per_ambr.500M.l2_diffs.spectral_efficiency.delta"].unit == "Byte/RB"
    assert claims["$.ab_comparison.per_ambr.500M.l2_diffs.bler_pct.a"].unit == "%"
    assert claims["$.ab_comparison.per_ambr.500M.l2_diffs.bler_pct.delta"].unit == "pp"
    assert claims["$.ab_comparison.per_ambr.500M.l1_diffs.linear_mean_usrRsrp.a"].unit == "dBm"
    assert claims["$.ab_comparison.per_ambr.500M.l1_diffs.linear_mean_usrRsrp.delta"].unit == "dB"
    assert claims["$.ab_comparison.per_ambr.500M.l1_diffs.mean_instBfSinrGain_2.delta"].unit == "dB"

    # 5. Sub-second ts_epoch_ms preserved on L1 chart points (not collapsed to whole seconds!)
    bf_chart = next(
        (
            c
            for c in chart_arts
            if "bfgain" in str(c.summary_dict.get("chart_tag") or "").lower()
            and "500M" in str(c.summary_dict.get("ambr") or "")
        ),
        None,
    )
    assert bf_chart is not None
    bf_spec = _load_chart_spec(rt, bf_chart.artifact_id)
    xs_bf = [int(p[0]) for p in bf_spec.series[0].data]
    assert any((x % 1000) != 0 for x in xs_bf), f"Expected sub-second ms timestamps, got {xs_bf[:10]}"


# ---------------------------------------------------------------------------
# 9. drilldown_and_sql.py & catalog.py & zero-forbidden-imports check
# ---------------------------------------------------------------------------


def test_v73_drilldown_sql_and_catalog_ni_polarity(tmp_path: Path) -> None:
    """Covers:
    (a) ueSymPos and slot_in_frame in _AUTO_CLAIM_SKIP_COLS_LOWER;
    (b) _DELTA_PAIR_ENTITY_KEYS includes ambr, bwpId, ueSymPos, slot_in_frame;
    (c) run_safe_sql sets coverage_status='partial' on audit rows and recognizes BETWEEN/NULLIF/32-bit sentinel filters;
    (d) catalog.py token-aware NI polarity does not misclassify init*/min*/unit* as LOWER_IS_BETTER;
    (e) zero evals/scipy/numpy imports in src/srs_agent/."""
    # (a) & (b)
    assert "uesympos" in _AUTO_CLAIM_SKIP_COLS_LOWER
    assert "slot_in_frame" in _AUTO_CLAIM_SKIP_COLS_LOWER
    entity_canons = {k for k, _ in _DELTA_PAIR_ENTITY_KEYS}
    for k in ("ambr", "bwpId", "ueSymPos", "slot_in_frame"):
        assert k in entity_canons

    # Verify build_small_group_auto_deltas pairs strictly within same ambr / ueSymPos
    deltas = build_small_group_auto_deltas(
        [
            {"window": "前段", "ambr": "500M", "ueSymPos": 10, "preSinr": 10.0},
            {"window": "后段", "ambr": "500M", "ueSymPos": 10, "preSinr": 15.0},
            {"window": "前段", "ambr": "1000M", "ueSymPos": 12, "preSinr": 20.0},
            {"window": "后段", "ambr": "1000M", "ueSymPos": 12, "preSinr": 18.0},
        ]
    )
    assert len(deltas) == 2
    by_signed = sorted(d["signed_delta"] for d in deltas)
    assert by_signed == [-2.0, 5.0]

    # (c) drilldown_and_sql coverage_status='partial' and broadened sentinel filter recognition
    settings, rt = _make_runtime(tmp_path / "ws_sql_v73")
    csv_p = tmp_path / "sql_audit.csv"
    _write_csv(
        csv_p,
        ["uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "logicCellId", "l2PhyCellInst", "crnti", "preSinr", "taValue"],
        [
            {"uwDate": "2026/05/26", "uwTime": "10:00:00", "frmNum": 1, "subFrmNum": 0, "slotId": 0, "ueSymPos": 12, "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "preSinr": 15.0, "taValue": 20},
            {"uwDate": "2026/05/26", "uwTime": "10:00:01", "frmNum": 2, "subFrmNum": 0, "slotId": 0, "ueSymPos": 12, "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "preSinr": 16.0, "taValue": 65535},
        ],
    )
    with csv_p.open("a", encoding="utf-8") as fh:
        fh.write("2026/05/26,10:00:02,3\n")  # truncated audit row
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="sql_audit_ds")

    art_valid = run_safe_sql_tool(
        rt,
        sql="SELECT ueSymPos, slot_in_frame, AVG(preSinr) AS avg_sinr FROM v_l1_srs_valid GROUP BY 1, 2",
        dataset_ids=[ds.dataset_id],
        purpose="check partial coverage and skip cols",
    )
    assert art_valid.coverage_status == "partial"
    assert not any("uesympos" in p.lower() or "slot_in_frame" in p.lower() for p in art_valid.claimable_metrics)

    # Broadened sentinel filter recognition on v_l1_srs_raw: BETWEEN, NULLIF, 32-bit sentinel
    for raw_sql in (
        "SELECT AVG(taValue) AS avg_ta FROM v_l1_srs_raw WHERE taValue BETWEEN 0 AND 1000",
        "SELECT AVG(NULLIF(taValue, 65535)) AS avg_ta FROM v_l1_srs_raw",
        "SELECT AVG(taValue) AS avg_ta FROM v_l1_srs_raw WHERE taValue != 2147483647",
    ):
        art_raw = run_safe_sql_tool(rt, sql=raw_sql, dataset_ids=[ds.dataset_id], purpose="filtered raw check")
        assert art_raw.summary_dict["is_unfiltered_raw_query"] is False, raw_sql

    art_raw_unfilt = run_safe_sql_tool(
        rt,
        sql="SELECT AVG(taValue) AS avg_ta FROM v_l1_srs_raw",
        dataset_ids=[ds.dataset_id],
        purpose="unfiltered raw check",
    )
    assert art_raw_unfilt.summary_dict["is_unfiltered_raw_query"] is True

    # (d) catalog.py token-aware NI polarity
    cat = KnowledgeCatalog(KNOWLEDGE_DIR)
    for ni_col in ("srsUeNiDb", "ni_db", "cell_ni", "rb_ni_dbm", "noiseFloor", "interferenceDb"):
        pol = cat.get_metric_polarity_and_deadband(ni_col, source_type="l1_srs", mode="changepoint")
        assert pol["better_direction"] == "LOWER_IS_BETTER", f"{ni_col} -> {pol}"

    for non_ni_col, expected_dir in (
        ("initSinr", "HIGHER_IS_BETTER"),
        ("minRsrp", "HIGHER_IS_BETTER"),
        ("unitGain", "HIGHER_IS_BETTER"),
        ("initValue", "NEUTRAL_STATE"),
        ("unitCount", "NEUTRAL_STATE"),
        ("minIndex", "NEUTRAL_STATE"),
    ):
        pol = cat.get_metric_polarity_and_deadband(non_ni_col, source_type="l1_srs", mode="changepoint")
        assert pol["better_direction"] == expected_dir, f"{non_ni_col} wrongly classified: {pol}"

    # (e) Zero evals/scipy/numpy imports in src/srs_agent/
    src_root = REPO_ROOT / "src" / "srs_agent"
    forbidden_re = re.compile(r"^\s*(?:import|from)\s+(?:evals|scipy|numpy)\b", re.MULTILINE)
    offenders: list[str] = []
    for py_f in src_root.rglob("*.py"):
        txt = py_f.read_text(encoding="utf-8")
        if forbidden_re.search(txt):
            offenders.append(str(py_f.relative_to(REPO_ROOT)))
    assert offenders == [], f"Forbidden imports found in src/srs_agent/: {offenders}"
