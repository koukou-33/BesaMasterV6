"""V-72 Probes, SQL Direction & Anchor Hygiene comprehensive regression tests.

Covers:
1. Degenerate anchor & fake t0 elimination (periodic_anchor, no_mut_anchor, periodic.total_rows,
   memory.py persistence guard, exec_decompose_window_contrast guard, _emit_multi_series_anchor_chart no_changepoint).
2. W3-D1 spread blindspot + catalog *_spread*/*_diff* LOWER_IS_BETTER + J4 multi-UE crnti changepoint scan.
3. 15 kHz SCS parameterization across ChartSpec constructors & _scan_periodic_intra_frame_mutation.
4. W3-C1 T2 reversed direction fix & entity bucket mapping (ueSymPos, slot_in_frame, subFrmNum) in drilldown_and_sql.py.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import time
from pathlib import Path
from typing import Any

from srs_agent.agent.memory import record_causal_probe_into_focus_state_25
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.schemas import (
    ChartSpec,
    ContrastAnchor,
    FocusFrame,
    InvestigationPlan,
    PrimaryIntent,
    SessionWorkingMemory,
    VerifiedClaim,
)
from srs_agent.tools.causal_probes import (
    _query_and_emit_bfgain_streams_chart,
    _query_and_emit_resource_metric_chart,
)
from srs_agent.tools.drilldown_and_sql import (
    _AFTER_LABEL_RE,
    _BEFORE_LABEL_RE,
    _extract_chinese_group_tag,
    _extract_row_order_label,
    build_small_group_auto_deltas,
    extract_queried_entity_whitelist,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import verify_natural_report_dual_ledger

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _hms_from_ms(epoch_ms: int) -> str:
    return dt.datetime.fromtimestamp(epoch_ms / 1000.0, tz=dt.timezone.utc).strftime("%H:%M:%S")


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(workspace_dir=tmp_path, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _ingest_l1(
    tmp_path: Path,
    name: str,
    header: list[str],
    rows: list[list[Any]],
    *,
    scs_khz: int = 30,
    rt: ToolRuntime | None = None,
) -> tuple[ToolRuntime, str]:
    if rt is None:
        rt = _make_runtime(tmp_path)
    csv_path = tmp_path / f"{name}.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        display_name=name,
        scs_khz=scs_khz,
    )
    return rt, ds.dataset_id


def _load_chart_spec(rt: ToolRuntime, art_id: str) -> ChartSpec:
    raw = rt.load_chart_spec(art_id)
    assert raw is not None
    return ChartSpec.model_validate(raw)


def _vc(cid: str, label: str, val: float, unit: str, path: str) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        artifact_id="art_sql_test",
        metric_path=path,
        claim_text=label,
        value=val,
        unit=unit,
        evidence_kind="fact",
        sample_size=20,
    )


# ---------------------------------------------------------------------------
# 1. Degenerate anchor & fake t0 elimination
# ---------------------------------------------------------------------------


def test_v72_periodic_anchor_hygiene_total_rows_and_decompose_skip(tmp_path: Path) -> None:
    """S1/S2B 1s periodic dataset: periodic_anchor has changepoint_wall_hms=None &
    changepoint_sfn_slot=None, periodic.total_rows is registered in claims,
    memory.py refuses to persist degenerate anchors, and decompose_window_contrast
    skips fake delta=0.0 claims & left-axis t0 charts."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
    ]
    rows: list[list[Any]] = []
    # 100 frames x 2 slots (slot_in_frame 7 vs 17) = 200 rows within 1 second (10:11:21)
    for f_idx in range(100):
        sfn = 100 + f_idx
        for slot_in_f, ni_v, sinr_v, bf0_v in ((7, -95.0, 2.0, 2.0), (17, -114.5, 19.0, 8.6)):
            rows.append(
                [
                    "2026-03-25",
                    "10:11:21",
                    sfn,
                    slot_in_f // 2,
                    slot_in_f % 2,
                    12,
                    101,
                    1,
                    50001,
                    0 if slot_in_f == 7 else 1,
                    sinr_v,
                    ni_v,
                    -84.0 if slot_in_f == 17 else -84.2,
                    bf0_v,
                    8.5,
                ]
            )
    rt, ds_id = _ingest_l1(tmp_path, "v72_s1_periodic", header, rows, scs_khz=30)

    anc_art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_id],
        params={"view": "v_l1_srs_valid", "metric_col": "srsUeNiDb"},
    )
    sd = anc_art.summary_dict
    assert sd["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"

    # 1a) periodic_anchor MUST have None for all changepoint fields
    p_anc = sd["anchor"]
    assert p_anc["changepoint_ts_ms"] is None
    assert p_anc["changepoint_wall_hms"] is None
    assert p_anc["changepoint_sfn_slot"] is None
    assert p_anc["ref_ts_ms"] == p_anc["anom_ts_ms"]

    # 1b) periodic.total_rows registered in claimable_metrics with sample_size=200
    assert "periodic.total_rows" in anc_art.claimable_metrics
    tot_cm = anc_art.claimable_metrics["periodic.total_rows"]
    assert int(tot_cm.value) == 200
    assert tot_cm.sample_size == 200
    assert tot_cm.unit == "条"

    # 1c) memory.py MUST NOT persist degenerate periodic_anchor into active_contrast_anchor
    mem = SessionWorkingMemory(
        session_id="s_v72_mem",
        active_plan=InvestigationPlan(
            plan_id="p_v72",
            session_id="s_v72_mem",
            problem_statement="1s periodic audit",
            root_question="1s periodic audit",
            focus=FocusFrame(primary_intent=PrimaryIntent.METRIC_OBSERVE),
        ),
    )
    record_causal_probe_into_focus_state_25(
        mem,
        op="anchor_anomaly_window",
        summary_dict=sd,
        brief_highlights=anc_art.brief_highlights,
        turn_id="t1",
    )
    assert mem.active_plan is not None
    assert mem.active_plan.active_contrast_anchor is None

    # Valid SINGLE_CHANGEPOINT anchor IS persisted, and a subsequent degenerate anchor MUST NOT clobber it
    valid_anc = ContrastAnchor(
        anchor_id="anc_valid",
        ref_ts_ms=(1000.0, 2000.0),
        anom_ts_ms=(2005.0, 3000.0),
        changepoint_ts_ms=2005.0,
        changepoint_wall_hms="10:11:25",
        trigger_metric="preSinr",
    )
    record_causal_probe_into_focus_state_25(
        mem,
        op="anchor_anomaly_window",
        summary_dict={"anchor": valid_anc.model_dump()},
        brief_highlights="valid changepoint",
        turn_id="t2",
    )
    assert mem.active_plan.active_contrast_anchor is not None
    assert mem.active_plan.active_contrast_anchor.anchor_id == "anc_valid"

    record_causal_probe_into_focus_state_25(
        mem,
        op="anchor_anomaly_window",
        summary_dict=sd,
        brief_highlights="periodic follow-up",
        turn_id="t3",
    )
    assert mem.active_plan.active_contrast_anchor is not None
    assert mem.active_plan.active_contrast_anchor.anchor_id == "anc_valid"

    # 1d) exec_decompose_window_contrast with degenerate anchor skips fake delta=0.0 claims & fake t0 charts
    dec_art = run_stat_tool(
        rt,
        op="decompose_window_contrast",
        dataset_ids=[ds_id],
        params={"anchor": p_anc},
    )
    dec_sd = dec_art.summary_dict
    assert dec_sd.get("skipped_degenerate_anchor") is True
    assert dec_art.claimable_metrics == {}
    assert dec_sd.get("child_chart_artifact_ids") == []
    assert dec_sd.get("l1_decomposition") == {}
    assert dec_sd.get("l2_decomposition") == {}
    assert "delta=0.0" in dec_art.brief_highlights or "退化" in dec_art.brief_highlights

    # 1e) _emit_multi_series_anchor_chart / bfgain / resource emitters with no_changepoint anchor
    # MUST emit mark_lines=[], never fall back t0_x_slot to min_x, and use full-window title/subtitle
    p_anc_obj = ContrastAnchor.model_validate(p_anc)
    t_min_ms = float(p_anc_obj.ref_ts_ms[0])
    with open_session_duckdb(rt.db, dataset_ids=[ds_id]) as (con, _meta):
        col_types = {r[0]: str(r[1]) for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}

        bf_art = _query_and_emit_bfgain_streams_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=col_types,
            where_sql="TRUE",
            anchor=p_anc_obj,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            digest="v72_nc_bf",
            op_tag="test_nc_bf",
            fallback_t0_x=t_min_ms,
        )
        assert bf_art is not None
        bf_spec = _load_chart_spec(rt, bf_art.artifact_id)
        assert bf_spec.mark_lines == []
        assert "全窗时序" in bf_spec.title
        assert "t0=" not in bf_spec.title.lower()
        assert "正常基线窗" not in bf_spec.subtitle
        assert "全窗时序" in bf_spec.subtitle
        assert bf_art.summary_dict["changepoint_wall_hms"] is None
        assert bf_art.summary_dict["changepoint_sfn_slot"] is None

        res_art = _query_and_emit_resource_metric_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=col_types,
            metric_col="usrRsrp",
            where_sql="TRUE",
            anchor=p_anc_obj,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            digest="v72_nc_res",
            op_tag="test_nc_res",
            fallback_t0_x=t_min_ms,
        )
        assert res_art is not None
        res_spec = _load_chart_spec(rt, res_art.artifact_id)
        assert res_spec.mark_lines == []
        assert "全窗时序" in res_spec.title
        assert "t0=" not in res_spec.title.lower()
        assert "正常基线窗" not in res_spec.subtitle
        assert "全窗时序" in res_spec.subtitle
        assert res_art.summary_dict["changepoint_wall_hms"] is None


# ---------------------------------------------------------------------------
# 2. Catalog spread/diff polarity + W3-D1 spread blindspot + J4 multi-UE scan
# ---------------------------------------------------------------------------


def test_v72_catalog_spread_and_diff_lower_is_better() -> None:
    """bfgain_stream_spread_db / rsrp_res_spread_db / *_diff* must be LOWER_IS_BETTER
    even though they contain 'bfgain'/'rsrp' substrings."""
    cat = KnowledgeCatalog(KNOWLEDGE_DIR)
    for col in ("bfgain_stream_spread_db", "rsrp_res_spread_db", "bfgain_diff_db", "usrRsrp_diff"):
        pol = cat.get_metric_polarity_and_deadband(col, source_type="l1_srs", mode="changepoint")
        assert pol["better_direction"] == "LOWER_IS_BETTER", f"{col} wrongly classified: {pol}"

    for col in ("instBfSinrGain[0]", "usrRsrp", "preSinr"):
        pol = cat.get_metric_polarity_and_deadband(col, source_type="l1_srs", mode="changepoint")
        assert pol["better_direction"] == "HIGHER_IS_BETTER", f"{col} wrongly classified: {pol}"


def test_v72_w3d1_spread_blindspot_fallback_and_pinned_invariance(tmp_path: Path) -> None:
    """W3-D1: When all 4 streams drop together (8.59 -> 1.19), bfgain_stream_spread_db stays ~0 dB.
    Calling anchor_anomaly_window(metric_col='bfgain_stream_spread_db') MUST fall back to
    instBfSinrGain[0..3] and detect SINGLE_CHANGEPOINT!
    Meanwhile explicitly pinning a flat indexed stream (e.g. instBfSinrGain[2] on a partial-drop dataset)
    still returns NO_SIGNIFICANT_MUTATION."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
        "postSinrPerUe[0]",
    ]
    base_ms = int(dt.datetime(2026, 3, 25, 1, 33, 30, tzinfo=dt.timezone.utc).timestamp() * 1000)
    rows_all4: list[list[Any]] = []
    for sec_i in range(40):
        ms = base_ms + sec_i * 1000
        hms = _hms_from_ms(ms)
        sfn = (178 + sec_i) % 1024  # sec_i == 20 -> SFN 198
        dropped = sec_i >= 20
        val = 1.19 if dropped else 8.59
        post0 = 14.0 if dropped else 28.0
        rows_all4.append(
            [
                "2026-03-25",
                hms,
                sfn,
                0,
                0,
                12,
                101,
                1,
                40001,
                0,
                20.0,
                -114.0,
                -85.0,
                val,
                val,
                val,
                val,
                post0,
            ]
        )
    rt, ds_all4 = _ingest_l1(tmp_path, "v72_w3d1_all4", header, rows_all4)
    art_spread = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_all4],
        params={"view": "v_l1_srs_valid", "metric_col": "bfgain_stream_spread_db"},
    )
    sd = art_spread.summary_dict
    assert sd["mutation_regime"] == "SINGLE_CHANGEPOINT", sd
    assert sd["metric"].startswith("instBfSinrGain["), sd
    assert sd.get("fallback_from_requested_metric") is True
    assert abs(float(sd["delta"]) - (-7.4)) < 0.3

    # Also test diverging streams (0 & 1 drop while 2 & 3 stay flat):
    # bfgain_stream_spread_db jumps 0 -> +7.4 dB -> detected directly as DEGRADED!
    rows_div: list[list[Any]] = []
    for sec_i in range(40):
        ms = base_ms + sec_i * 1000
        hms = _hms_from_ms(ms)
        sfn = (178 + sec_i) % 1024
        dropped = sec_i >= 20
        bf01 = 1.19 if dropped else 8.59
        bf23 = 8.59
        rows_div.append(
            [
                "2026-03-25",
                hms,
                sfn,
                0,
                0,
                12,
                101,
                1,
                40001,
                0,
                20.0,
                -114.0,
                -85.0,
                bf01,
                bf01,
                bf23,
                bf23,
                14.0 if dropped else 28.0,
            ]
        )
    _, ds_div = _ingest_l1(tmp_path, "v72_w3d1_div", header, rows_div, rt=rt)
    art_div = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_div],
        params={"view": "v_l1_srs_valid", "metric_col": "bfgain_stream_spread_db"},
    )
    assert art_div.summary_dict["mutation_regime"] == "SINGLE_CHANGEPOINT"
    assert art_div.summary_dict["metric"] == "bfgain_stream_spread_db"
    assert art_div.summary_dict["shift_eval"]["verdict"] == "DEGRADED"
    assert float(art_div.summary_dict["delta"]) > 6.5

    # Explicitly pinned flat stream [2] MUST still return NO_SIGNIFICANT_MUTATION
    art_pin = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_div],
        params={"view": "v_l1_srs_valid", "metric_col": "instBfSinrGain[2]"},
    )
    assert art_pin.summary_dict["mutation_regime"] == "NO_SIGNIFICANT_MUTATION"


def test_v72_j4_multi_ue_per_crnti_changepoint_scan(tmp_path: Path) -> None:
    """J4 multi-UE scenario: UE1 (64001) stays flat (and has slightly more samples so pooled P50
    is masked), while UE2 (64002) cliff-drops at 10:00:40. anchor_anomaly_window MUST detect
    UE2 (64002) @ 10:00:40 via per-crnti changepoint scan and surface per_crnti_anomalies + claims + chart."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
        "instBfSinrGain[0]",
    ]
    base_ms = int(dt.datetime(2026, 3, 25, 10, 0, 0, tzinfo=dt.timezone.utc).timestamp() * 1000)
    rows: list[list[Any]] = []
    for sec_i in range(60):  # 10:00:00 .. 10:00:59
        ms = base_ms + sec_i * 1000
        hms = _hms_from_ms(ms)
        sfn = (100 + sec_i * 10) % 1024
        # UE1 (64001): 2 samples/sec, completely flat at preSinr=18.0 dB
        for sub in (0, 1):
            rows.append(
                [
                    "2026-03-25",
                    hms,
                    sfn,
                    sub,
                    0,
                    12,
                    101,
                    1,
                    64001,
                    0,
                    18.0 + (sub * 0.05),
                    -114.0,
                    -84.0,
                    8.5,
                ]
            )
        # UE2 (64002): 1 sample/sec, drops sharply at 10:00:40 (sec_i >= 40) from 18.0 -> 4.0 dB
        ue2_sinr = 4.0 if sec_i >= 40 else 18.0
        ue2_bf0 = 1.5 if sec_i >= 40 else 8.5
        rows.append(
            [
                "2026-03-25",
                hms,
                sfn,
                2,
                0,
                12,
                101,
                1,
                64002,
                0,
                ue2_sinr,
                -114.0,
                -84.0,
                ue2_bf0,
            ]
        )

    rt, ds_id = _ingest_l1(tmp_path, "v72_j4_multi_ue", header, rows)
    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_id],
        params={"view": "v_l1_srs_valid", "metric_col": "preSinr"},
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "SINGLE_CHANGEPOINT", sd
    assert sd["anchor"]["changepoint_wall_hms"] == "10:00:40", sd["anchor"]
    assert sd["anchor"]["crntis"] == [64002]
    assert sd.get("per_crnti_promoted") is True
    anoms = sd.get("per_crnti_anomalies") or []
    assert len(anoms) == 1
    assert anoms[0]["crnti"] == 64002
    assert anoms[0]["t0_wall_hms"] == "10:00:40"
    assert abs(float(anoms[0]["delta"]) - (-14.0)) < 0.25

    # Per-CRNTI claims registered
    assert "anchor.crnti_64002.preSinr.delta" in art.claimable_metrics
    assert abs(float(art.claimable_metrics["anchor.crnti_64002.preSinr.delta"].value) - (-14.0)) < 0.25
    # Both UEs and 10:00:40 whitelisted
    wl = sd["queried_entity_whitelist"]
    assert 64001 in wl["crnti"] and 64002 in wl["crnti"]
    assert "10:00:40" in wl["wall_time_hms"]
    assert "64002" in art.brief_highlights and "10:00:40" in art.brief_highlights
    # Per-CRNTI multi-series chart emitted
    cids = sd.get("child_chart_artifact_ids") or []
    assert len(cids) >= 2
    assert any(
        (rt.load_artifact(cid) is not None and "by_crnti" in (rt.load_artifact(cid).summary_dict.get("chart_mode") or ""))
        for cid in cids
    )


# ---------------------------------------------------------------------------
# 3. 15 kHz SCS parameterization in causal_probes.py
# ---------------------------------------------------------------------------


def test_v72_15khz_scs_periodic_and_chartspec_propagation(tmp_path: Path) -> None:
    """15 kHz SCS (1 slot/subframe, 10 slots/frame):
    - _scan_periodic_intra_frame_mutation uses slots_per_subframe=1, slots_per_frame=10
      so subFrmNum=3/8 with slotId=0 yields slot_in_frame={3, 8} (NOT {6, 16}!).
    - All ChartSpecs emitted carry scs_khz == 15."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
    ]
    rows_per: list[list[Any]] = []
    for f_idx in range(60):
        sfn = 200 + f_idx
        for subfrm, ni_v, sinr_v in ((3, -94.0, 3.0), (8, -114.0, 19.0)):
            rows_per.append(
                [
                    "2026-03-25",
                    "10:15:00",
                    sfn,
                    subfrm,
                    0,  # 15 kHz has only slotId=0 per subframe
                    12,
                    101,
                    1,
                    70001,
                    0,
                    sinr_v,
                    ni_v,
                    -85.0,
                    8.0,
                    8.0,
                ]
            )
    rt, ds_per = _ingest_l1(tmp_path, "v72_15khz_periodic", header, rows_per, scs_khz=15)
    art_per = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_per],
        params={"view": "v_l1_srs_valid", "metric_col": "srsUeNiDb"},
    )
    sd_per = art_per.summary_dict
    assert sd_per["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"
    pm = sd_per["periodic_mutation"]
    assert pm["dominant_dim"] == "slot_in_frame"
    assert set(pm["group_stats"].keys()) == {"3", "8"}, f"Expected 15kHz slots 3 & 8, got {pm['group_stats']}"
    per_cids = sd_per.get("child_chart_artifact_ids") or []
    assert len(per_cids) == 1
    assert _load_chart_spec(rt, per_cids[0]).scs_khz == 15

    # Also verify SINGLE_CHANGEPOINT & multi-series ChartSpec scs_khz == 15
    base_ms = int(dt.datetime(2026, 3, 25, 10, 20, 0, tzinfo=dt.timezone.utc).timestamp() * 1000)
    rows_cp: list[list[Any]] = []
    for sec_i in range(30):
        hms = _hms_from_ms(base_ms + sec_i * 1000)
        dropped = sec_i >= 15
        rows_cp.append(
            [
                "2026-03-25",
                hms,
                (300 + sec_i) % 1024,
                0,
                0,
                12,
                101,
                1,
                70002,
                0,
                18.0,
                -114.0,
                -85.0,
                1.5 if dropped else 8.8,
                8.7,
            ]
        )
    _, ds_cp = _ingest_l1(tmp_path, "v72_15khz_cp", header, rows_cp, scs_khz=15, rt=rt)
    art_cp = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_cp],
        params={"view": "v_l1_srs_valid", "metric_col": "instBfSinrGain"},
    )
    assert art_cp.summary_dict["mutation_regime"] == "SINGLE_CHANGEPOINT"
    cp_cids = art_cp.summary_dict.get("child_chart_artifact_ids") or []
    assert len(cp_cids) >= 2  # single-series anchor chart + multi-series bfgain chart
    for cid in cp_cids:
        spec = _load_chart_spec(rt, cid)
        assert spec.scs_khz == 15, f"Expected scs_khz=15 on chart {cid}, got {spec.scs_khz}"


# ---------------------------------------------------------------------------
# 4. W3-C1 T2 reversed direction & entity buckets in drilldown_and_sql.py
# ---------------------------------------------------------------------------


def test_v72_entity_whitelist_uesympos_slot_in_frame_and_subfrmnum() -> None:
    """ueSymPos -> symIdx, subFrmNum -> radio_slot, and slot_in_frame stays low-cardinality
    in its own bucket even when raw unwrapped radio_slot has >20 unique values."""
    rows = [
        {"ueSymPos": 12 if i % 2 == 0 else 13, "slot_in_frame": 7 if i % 2 == 0 else 17, "radio_slot": 2000 + i * 10, "subFrmNum": 3 if i % 2 == 0 else 8}
        for i in range(40)
    ]
    wl = extract_queried_entity_whitelist(rows)
    assert sorted(wl["symIdx"]) == [12, 13]
    assert sorted(wl["slot_in_frame"]) == [7, 17]
    # radio_slot contains both unwrapped slots and mirrored slot_in_frame/subFrmNum
    assert len(wl["radio_slot"]) > 20
    assert 7 in wl["radio_slot"] and 17 in wl["radio_slot"]
    assert 3 in wl["radio_slot"] and 8 in wl["radio_slot"]


def test_v72_group_tag_order_label_and_chinese_before_after_regexes() -> None:
    """_extract_chinese_group_tag includes time-window columns & bumps max tags to 3;
    _extract_row_order_label prioritizes time-window over resourceId;
    broadened _BEFORE_LABEL_RE / _AFTER_LABEL_RE handle Chinese window labels accurately."""
    assert _extract_chinese_group_tag({"period": "after", "resourceId": 2}) == "[after · 资源2] "
    assert _extract_chinese_group_tag({"period": "before", "resourceId": 2}) == "[before · 资源2] "
    assert (
        _extract_chinese_group_tag({"window": "异常窗", "cell_key": "101_1", "resourceId": 2})
        == "[异常窗 · 101_1小区 · 资源2] "
    )
    assert _extract_row_order_label({"period": "after", "resourceId": 2}, 0) == "after"
    assert _extract_row_order_label({"time_window": "正常窗", "resourceId": 2}, 1) == "正常窗"

    for b_lbl in ("正常窗", "劣化前", "突变前", "t0前", "before", "normal_ref"):
        if b_lbl != "normal_ref":
            assert _BEFORE_LABEL_RE.search(b_lbl), f"{b_lbl} should match _BEFORE_LABEL_RE"
            assert not _AFTER_LABEL_RE.search(b_lbl), f"{b_lbl} must NOT match _AFTER_LABEL_RE"
    for a_lbl in ("异常窗", "劣化后", "突变后", "t0后", "after"):
        assert _AFTER_LABEL_RE.search(a_lbl), f"{a_lbl} should match _AFTER_LABEL_RE"
        assert not _BEFORE_LABEL_RE.search(a_lbl), f"{a_lbl} must NOT match _BEFORE_LABEL_RE"


def test_v72_w3c1_t2_same_entity_ordered_deltas_and_verifier_reversal_catch() -> None:
    """W3-C1 T2 exact reproduction: SQL grouped by (period, resourceId) puts 'after' BEFORE 'before'.
    build_small_group_auto_deltas MUST pair ONLY same-resourceId rows, swap after->before into
    before->after with is_ordered_transition=True, and enable Verifier 3.0 Pass 3a to catch reversal."""
    rows_w3c1 = [
        {"period": "after", "resourceId": 0, "usrRsrp": -83.1, "g2": 8.40},
        {"period": "after", "resourceId": 1, "usrRsrp": -83.2, "g2": 8.39},
        {"period": "after", "resourceId": 2, "usrRsrp": -120.5, "g2": -1.18},
        {"period": "after", "resourceId": 3, "usrRsrp": -83.0, "g2": 8.41},
        {"period": "before", "resourceId": 0, "usrRsrp": -83.0, "g2": 8.41},
        {"period": "before", "resourceId": 1, "usrRsrp": -83.1, "g2": 8.40},
        {"period": "before", "resourceId": 2, "usrRsrp": -82.93, "g2": 8.375},
        {"period": "before", "resourceId": 3, "usrRsrp": -82.95, "g2": 8.40},
    ]
    deltas = build_small_group_auto_deltas(rows_w3c1)
    rsrp_deltas = [d for d in deltas if d["column"] == "usrRsrp"]
    g2_deltas = [d for d in deltas if d["column"] == "g2"]
    # Strictly 4 same-entity pairs per metric (NO cross-resource pairs!)
    assert len(rsrp_deltas) == 4, rsrp_deltas
    assert len(g2_deltas) == 4, g2_deltas
    assert all(d["is_ordered_transition"] is True for d in deltas)

    r2_rsrp = next(d for d in rsrp_deltas if "资源2" in d["group_a"] and "资源2" in d["group_b"])
    assert r2_rsrp["group_a"] == "before · 资源2"
    assert r2_rsrp["group_b"] == "after · 资源2"
    assert r2_rsrp["val_a"] == -82.93
    assert r2_rsrp["val_b"] == -120.5
    assert r2_rsrp["signed_delta"] == -37.57
    assert r2_rsrp["abs_delta"] == 37.57
    assert r2_rsrp["unit"] == "dB"

    r2_g2 = next(d for d in g2_deltas if "资源2" in d["group_a"] and "资源2" in d["group_b"])
    assert r2_g2["val_a"] == 8.375
    assert r2_g2["val_b"] == -1.18
    assert r2_g2["signed_delta"] == -9.555
    assert r2_g2["is_ordered_transition"] is True

    # Verifier 3.0 Pass 3a MUST reject reversed prose and accept true prose!
    claims = [
        _vc("c_b_rsrp", "[before · 资源2] usrRsrp", -82.93, "dBm", "$.sql_rows[6].usrRsrp"),
        _vc("c_a_rsrp", "[after · 资源2] usrRsrp", -120.5, "dBm", "$.sql_rows[2].usrRsrp"),
        _vc("c_b_g2", "[before · 资源2] g2", 8.375, "dB", "$.sql_rows[6].g2"),
        _vc("c_a_g2", "[after · 资源2] g2", -1.18, "dB", "$.sql_rows[2].g2"),
    ]
    wl = extract_queried_entity_whitelist(rows_w3c1)
    bad = verify_natural_report_dual_ledger(
        "resourceId=2 的 usrRsrp 从 -120.5 dBm 上升至 -82.93 dBm，g2 从 -1.18 dB 升至 8.375 dB。",
        claims,
        queried_entities=wl,
        auto_derived_deltas=deltas,
        question="各资源在变点前后的变化如何",
    )
    assert not bad["is_valid"]
    assert any(d["error_kind"] == "DIRECTIONAL_POLARITY_REVERSAL" for d in bad["diagnostics"])

    good = verify_natural_report_dual_ledger(
        "resourceId=2 的 usrRsrp 从 -82.93 dBm 下降至 -120.5 dBm（降幅 37.57 dB），g2 从 8.375 dB 降至 -1.18 dB。",
        claims,
        queried_entities=wl,
        auto_derived_deltas=deltas,
        question="各资源在变点前后的变化如何",
    )
    assert good["is_valid"], f"True chronological prose wrongly flagged: {good['diagnostics']}"

    # Also verify Chinese window labels (劣化后 before 劣化前) work identically!
    rows_zh = [
        {"window": "劣化后", "crnti": 64002, "preSinr": 4.0},
        {"window": "劣化前", "crnti": 64002, "preSinr": 18.0},
        {"window": "劣化后", "crnti": 64001, "preSinr": 18.0},
        {"window": "劣化前", "crnti": 64001, "preSinr": 18.0},
    ]
    zh_deltas = build_small_group_auto_deltas(rows_zh)
    assert len(zh_deltas) == 2
    u2_d = next(d for d in zh_deltas if "64002" in d["group_a"])
    assert u2_d["val_a"] == 18.0 and u2_d["val_b"] == 4.0
    assert u2_d["signed_delta"] == -14.0
    assert u2_d["is_ordered_transition"] is True
