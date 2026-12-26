"""Track 2 Regression Suite (V7.8):
1. D4 (`l1_srs/v1.yaml` & `catalog.py`): `taValue.unit == "Ts"`, field-level unit precedence over `role_defaults.unit`,
   explicit dimensionless token normalization (`raw/flag/id/enum/... -> ""`), and `NEUTRAL_STATE` `min_cliffs_delta` gate.
2. D5 (`redlines.py` & `harness_nodes.py`): `classify_session_mount_topology` (`AB_DUAL_ARM` vs `SINGLE_COUPLED_L1_L2` vs `SINGLE`)
   and multi-turn `v70_intake_node` isolation so dual `SINGLE` L1+L2 mounts never trigger `has_ab_arms=True`.
3. D3 (`redlines.py` & `harness_nodes.py`): Per-turn closed observation window (`01:34:56内`/`期间`) lowers into
   `eff_scope.wall_time_range` + msgpack-safe `turn_wall_time_range` without polluting persistent `active_plan.focus.wall_time_range`;
   anchor-neighborhood queries (`01:33:10突变前后`) stay unlocked.
4. D6 (`harness_nodes.py`): Strict `verdict == "BOTH_REFUTED"` check across current-turn & reusable active-plan artifacts
   matching the same `ContrastAnchor` (single-side `"REFUTED"` cannot bypass `BOTH_REFUTED` backfill).
5. `CE-03/CE-04` (`causal_probes.py`): `_resolve_compatible_where_for_view` default-filters `anchor.crntis` & `anchor.cell_keys`
   when `where_raw == ""` so abnormal UE `1001` (`-120.5 dBm`) is not diluted by intact peer UE `1002` (`-83.0 dBm`),
   while `apply_anchor_scope=False` keeps peer-audit opt-out working.
6. `OPT16_1` & `OPT16_2` (`crnti_topology.py` & `anchor_detector.py`):
   - `format_crnti_topology_brief` prints BOTH `Sequential Handoff Chain` AND `Active CRNTI Windows` (with `cell_key` & end wall time).
   - Short 20s UDT files with boundary-second overlap classify as `SEQUENTIAL_HANDOFF_SINGLE_UE`.
   - `detect_macro_crnti_handoffs(..., overlap_tol_ms=300)` collapses 37 make-before-break interleaved row transitions into 3 real handoffs
     with non-overlapping `val_before`/`val_after`/`delta`.
7. `OPT16_3` & `TA2` (`anchor_detector.py` & `transient_burst.py`):
   - All-stable multi-UE CDT overrides pooled false changepoint to `NO_SIGNIFICANT_MUTATION` and emits per-CRNTI stability chart (no `t0` markLine).
   - `TRANSIENT_BURST` O(N) pulse scan detects `18 Ts -> 35/52 Ts` bursts, registers `baseline_p50`, `burst_peak`, `burst_count`, `burst_wall_times`
     as formal `ClaimableMetric`s with unit `Ts`.
8. Point-level chart provenance (`chart_provenance.py` wired into `_emit_anchor_chart`, `_emit_periodic_mutation_chart`,
   `_emit_multi_series_anchor_chart`, `_query_and_emit_bfgain_streams_chart`, `_query_and_emit_resource_metric_chart`):
   every point-level chart carries index-aligned `csv_times`, `pointers`, and populated `file_map`.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.crnti_topology import (
    detect_macro_crnti_handoffs,
    format_crnti_topology_brief,
    profile_crnti_topology,
)
from srs_agent.agent.harness_nodes import _snapshot_workspace_metadata, v70_intake_node, v70_investigator_node
from srs_agent.agent.redlines import (
    check_v70_intake_redlines,
    classify_session_mount_topology,
    extract_preparsed_hints,
)
from srs_agent.config import AppSettings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.schemas import (
    ArtifactIndexEntry,
    ClaimableMetric,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    FocusFrame,
    InvestigationPlan,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
)
from srs_agent.tools.anchor_detector import exec_anchor_anomaly_window
from srs_agent.tools.causal_probes import (
    _query_and_emit_bfgain_streams_chart,
    _query_and_emit_resource_metric_chart,
    _resolve_compatible_where_for_view,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import _describe_view_cols, run_stat_tool
from srs_agent.tools.transient_burst import detect_transient_burst

REPO_ROOT = Path(__file__).resolve().parents[1]

_L1_HEADERS = [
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
    "preSinr",
    "usrRsrp",
    "taValue",
    "srsUeNiDb",
    "bwpId",
    "instBfSinrGain[0]",
    "instBfSinrGain[1]",
    "postSinrPerUe[0]",
]


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = AppSettings(
        workspace_dir=tmp_path / "ws",
        knowledge_dir=REPO_ROOT / "knowledge_assets",
    )
    settings.ensure_dirs()
    db = MetadataDB(settings.sqlite_path)
    catalog = KnowledgeCatalog(settings.knowledge_dir)
    return ToolRuntime(settings=settings, db=db, catalog=catalog)


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(headers)
        w.writerows(rows)
    return path


def _assert_chart_has_provenance(rt: ToolRuntime, chart_art: ToolArtifact) -> dict[str, Any]:
    spec = rt.load_chart_spec(chart_art.artifact_id)
    assert spec is not None
    series = spec.get("series") or []
    assert series, "chart_spec must contain at least one series"
    assert spec.get("file_map"), f"chart_spec.file_map must be populated: {spec.get('title')}"
    for s in series:
        n_pts = len(s.get("data") or [])
        assert n_pts > 0
        csv_times = s.get("csv_times") or []
        pointers = s.get("pointers") or []
        assert len(csv_times) == n_pts, f"csv_times length mismatch on {s.get('series_id')}"
        assert any(ct is not None for ct in csv_times), f"csv_times all None on {s.get('series_id')}"
        assert len(pointers) == n_pts, f"pointers length mismatch on {s.get('series_id')}"
        assert any(p[0] >= 0 or p[2] >= 0 for p in pointers), f"pointers all null on {s.get('series_id')}"
    return spec


# ---------------------------------------------------------------------------
# 1. D4: taValue unit == Ts, field-level unit precedence, NEUTRAL_STATE cliffs_delta
# ---------------------------------------------------------------------------


def test_d4_catalog_tavalue_ts_unit_precedence_and_neutral_cliffs_delta() -> None:
    cat = KnowledgeCatalog(REPO_ROOT / "knowledge_assets")

    # 1) taValue in l1_srs/v1.yaml is Ts & VERIFIED
    ta_meta = cat.get_field_meta("taValue", "l1_srs")
    assert ta_meta is not None
    assert ta_meta.get("unit") == "Ts"
    assert ta_meta.get("status") == "VERIFIED"

    ta_pol = cat.get_metric_polarity_and_deadband("taValue", source_type="l1_srs", mode="changepoint")
    assert ta_pol["unit"] == "Ts"

    # 2) Explicit field-level unit overrides role_defaults.unit (even for dimensionless tokens!)
    orig_fields = cat.fields_by_source["l1_srs"]
    try:
        orig_fields["mockDelayRawFlag"] = {
            "status": "VERIFIED",
            "physical_role": "PROPAGATION_DELAY",  # role_defaults.unit == "Ts"
            "unit": "raw",
            "zh_name": "测试原始标志",
        }
        orig_fields["mockDelayStep"] = {
            "status": "VERIFIED",
            "physical_role": "PROPAGATION_DELAY",  # role_defaults.unit == "Ts"
            "unit": "step",
            "zh_name": "测试步进命令",
        }
        orig_fields["mockDelayNoUnit"] = {
            "status": "VERIFIED",
            "physical_role": "PROPAGATION_DELAY",  # role_defaults.unit == "Ts"
            "unit": None,
            "zh_name": "测试继承单位",
        }
        for tok in ("raw", "flag", "id", "enum", "index", "code", "bitmap", "none"):
            orig_fields["mockDelayRawFlag"]["unit"] = tok
            p_dimless = cat.get_metric_polarity_and_deadband("mockDelayRawFlag", source_type="l1_srs")
            assert p_dimless["unit"] == "", f"Dimensionless token {tok!r} must normalize to '', got {p_dimless['unit']!r}"

        p_step = cat.get_metric_polarity_and_deadband("mockDelayStep", source_type="l1_srs")
        assert p_step["unit"] == "step"

        p_inherit = cat.get_metric_polarity_and_deadband("mockDelayNoUnit", source_type="l1_srs")
        assert p_inherit["unit"] == "Ts"
    finally:
        for k in ("mockDelayRawFlag", "mockDelayStep", "mockDelayNoUnit"):
            orig_fields.pop(k, None)

    # 3) NEUTRAL_STATE enforces min_cliffs_delta (OPT16_3 pooled tail cliffs_delta=0.13 blocked)
    ev_weak = cat.evaluate_metric_shift("taValue", 18.0, 38.0, cliffs_delta=0.13, source_type="l1_srs", mode="changepoint")
    assert ev_weak["verdict"] == "NEGLIGIBLE_DRIFT"

    ev_strong = cat.evaluate_metric_shift("taValue", 18.0, 38.0, cliffs_delta=0.82, source_type="l1_srs", mode="changepoint")
    assert ev_strong["verdict"] == "NEUTRAL_STATE_SHIFT"


# ---------------------------------------------------------------------------
# 2. D5: classify_session_mount_topology & L1L2_2 SINGLE_COUPLED_L1_L2
# ---------------------------------------------------------------------------


def test_d5_classify_session_mount_topology_and_intake_l1l2_2(tmp_path: Path) -> None:
    # 1) Pure function unit tests
    coupled = classify_session_mount_topology(
        [
            {"dataset_id": "ds_l1", "role_arm": "SINGLE", "source_types": ["l1_srs"]},
            {"dataset_id": "ds_l2", "role_arm": "SINGLE", "source_types": ["l2_537"]},
        ]
    )
    assert coupled == {
        "topology": "SINGLE_COUPLED_L1_L2",
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "l1_dataset_ids": ["ds_l1"],
        "l2_dataset_ids": ["ds_l2"],
    }

    # Unassigned disjoint L1 + L2 -> also SINGLE_COUPLED_L1_L2
    coupled_unassigned = classify_session_mount_topology(
        [
            {"dataset_id": "ds_l1", "role_arm": "UNASSIGNED", "source_types": ["l1_srs"]},
            {"dataset_id": "ds_l2", "role_arm": "UNASSIGNED", "source_types": ["l2_537"]},
        ]
    )
    assert coupled_unassigned["topology"] == "SINGLE_COUPLED_L1_L2"
    assert coupled_unassigned["has_ab_arms"] is False
    assert coupled_unassigned["ab_arm_dataset_ids"] == {}

    # Overlapping source_types (two l1_srs datasets) -> AB_DUAL_ARM
    ab_overlap = classify_session_mount_topology(
        [
            {"dataset_id": "ds_a", "role_arm": "UNASSIGNED", "source_types": ["l1_srs"]},
            {"dataset_id": "ds_b", "role_arm": "UNASSIGNED", "source_types": ["l1_srs"]},
        ]
    )
    assert ab_overlap["topology"] == "AB_DUAL_ARM"
    assert ab_overlap["has_ab_arms"] is True
    assert ab_overlap["ab_arm_dataset_ids"] == {"A": "ds_a", "B": "ds_b"}

    # Explicit A & B arms -> AB_DUAL_ARM
    ab_explicit = classify_session_mount_topology(
        [
            {"dataset_id": "ds_a", "role_arm": "A", "source_types": ["l1_srs"]},
            {"dataset_id": "ds_b", "role_arm": "B", "source_types": ["l2_537"]},
        ]
    )
    assert ab_explicit["topology"] == "AB_DUAL_ARM"
    assert ab_explicit["has_ab_arms"] is True
    assert ab_explicit["ab_arm_dataset_ids"] == {"A": "ds_a", "B": "ds_b"}

    # 3 BATCH l1_srs datasets without explicit A/B arms must NOT be blindly paired as AB_DUAL_ARM
    batch_3 = classify_session_mount_topology(
        [
            {"dataset_id": "ds_1", "role_arm": "BATCH", "source_types": ["l1_srs"]},
            {"dataset_id": "ds_2", "role_arm": "BATCH", "source_types": ["l1_srs"]},
            {"dataset_id": "ds_3", "role_arm": "BATCH", "source_types": ["l1_srs"]},
        ]
    )
    assert batch_3["has_ab_arms"] is False
    assert batch_3["ab_arm_dataset_ids"] == {}

    # Single dataset -> SINGLE
    single = classify_session_mount_topology(
        [{"dataset_id": "ds_only", "role_arm": "SINGLE", "source_types": ["l1_srs"]}]
    )
    assert single["topology"] == "SINGLE"
    assert single["has_ab_arms"] is False

    # 2) check_v70_intake_redlines never overrides SINGLE_COUPLED_L1_L2 even with prior_has_ab_arms=True
    chk = check_v70_intake_redlines(
        "请联合分析 L1 SRS 和 L2 537 的 BLER 与 RSRP 关系",
        datasets=[
            {"dataset_id": "ds_l1", "source_types": ["l1_srs"]},
            {"dataset_id": "ds_l2", "source_types": ["l2_537"]},
        ],
        mounts=[
            SessionDatasetMount(session_id="s1", dataset_id="ds_l1", role_arm="SINGLE", enabled=True),
            SessionDatasetMount(session_id="s1", dataset_id="ds_l2", role_arm="SINGLE", enabled=True),
        ],
        prior_has_ab_arms=True,
        prior_ab_arm_dataset_ids={"A": "ds_l1", "B": "ds_l2"},
    )
    assert chk["mount_topology"] == "SINGLE_COUPLED_L1_L2"
    assert chk["has_ab_arms"] is False
    assert chk["ab_arm_dataset_ids"] == {}
    assert chk["target_dataset_ids"] == ["ds_l1", "ds_l2"]

    # 3) End-to-end v70_intake_node with real L1 + L2 datasets mounted as two SINGLE arms
    rt = _make_runtime(tmp_path)
    l1_csv = _write_csv(
        tmp_path / "l1.csv",
        _L1_HEADERS,
        [
            ["2026-01-01", f"01:30:{i:02d}.100", 100 + i, 0, 0, 12, 12, 101, 1001, 0, 15.0, -85.0, 18, -110.0, 1, 6.0, 5.5, 18.0]
            for i in range(6)
        ],
    )
    l2_headers = ["uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "crnti", "ambr", "tb0SchMcs", "tb0TbByteLength", "allocRbNum", "tb0AckNack"]
    l2_csv = _write_csv(
        tmp_path / "l2.csv",
        l2_headers,
        [
            ["2026-01-01", f"01:30:{i:02d}.100", 100 + i, 0, 0, 101, 1001, 500, 18, 2400, 50, 1]
            for i in range(6)
        ],
    )
    ds_l1, _ = ingest_dataset([str(l1_csv)], settings=rt.settings, db=rt.db, display_name="L1_only")
    attach_l2_537_to_dataset([str(l2_csv)], settings=rt.settings, db=rt.db, dataset_id="ds_l2_only")
    sess = rt.db.create_session("l1l2_coupled_test")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_l1.dataset_id, role_arm="SINGLE", enabled=True))
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id="ds_l2_only", role_arm="SINGLE", enabled=True))

    out1 = v70_intake_node(
        {"session_id": sess.session_id, "analysis_id": "t1", "question": "分析这个用户的 L1 RSRP 和 L2 BLER"},
        rt=rt,
    )
    assert out1["has_ab_arms"] is False
    assert out1["ab_arm_dataset_ids"] == {}
    assert out1["assembled_context"]["mount_topology"] == "SINGLE_COUPLED_L1_L2"


# ---------------------------------------------------------------------------
# 3. D3: Per-turn turn_wall_time_range isolation (TA2/TA3/TA4 + next-turn global)
# ---------------------------------------------------------------------------


def test_d3_turn_wall_time_range_isolation_and_anchor_neighborhood(tmp_path: Path) -> None:
    # Closed observation window vs anchor-neighborhood classification
    h_closed = extract_preparsed_hints("01:34:56内的ta是怎么变化的")
    assert h_closed["wall_time_range"] == ["01:34:56", "01:34:56"]
    assert h_closed["is_closed_observation_window"] is True
    assert h_closed["wall_time_window_mode"] == "closed_observation_window"

    h_span = extract_preparsed_hints("01:34:50~01:34:55期间的TA走势")
    assert h_span["wall_time_range"] == ["01:34:50", "01:34:55"]
    assert h_span["is_closed_observation_window"] is True

    h_anchor = extract_preparsed_hints("01:33:10突变前后发生了什么")
    assert h_anchor["is_closed_observation_window"] is False
    assert h_anchor["wall_time_window_mode"] == "anchor_neighborhood"

    # End-to-end v70_intake_node Turn 1 (01:34:56内) -> Turn 2 (global follow-up) -> Turn 3 (01:33:10突变前后)
    rt = _make_runtime(tmp_path)
    l1_csv = _write_csv(
        tmp_path / "ta_turns.csv",
        _L1_HEADERS,
        [
            ["2026-01-01", "01:33:10.100", 10, 0, 0, 12, 12, 101, 1001, 0, 15.0, -85.0, 18, -110.0, 1, 6.0, 5.5, 18.0],
            ["2026-01-01", "01:34:56.100", 50, 0, 0, 12, 12, 101, 1001, 0, 15.0, -85.0, 18, -110.0, 1, 6.0, 5.5, 18.0],
            ["2026-01-01", "01:34:56.300", 51, 0, 0, 12, 12, 101, 1001, 0, 15.0, -85.0, 52, -110.0, 1, 6.0, 5.5, 18.0],
        ],
    )
    ds, _ = ingest_dataset([str(l1_csv)], settings=rt.settings, db=rt.db, display_name="TA_single")
    sess = rt.db.create_session("ta_scope_test")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True))

    # Turn 1: closed 1s window
    t1 = v70_intake_node(
        {"session_id": sess.session_id, "analysis_id": "t1", "question": "01:34:56内的ta是怎么变化的"},
        rt=rt,
    )
    assert t1["turn_wall_time_range"] == ["01:34:56", "01:34:56"]
    assert t1["scope"]["wall_time_range"] == ["01:34:56", "01:34:56"]
    # Persistent active_plan focus.wall_time_range MUST stay None!
    wm1 = SessionWorkingMemory.model_validate(t1["working_memory"])
    assert wm1.active_plan is not None
    assert wm1.active_plan.focus.wall_time_range is None
    assert rt.db.get_session_scope(sess.session_id).get("wall_time_range") is None

    # Turn 2: next-turn global follow-up must NOT be locked in 01:34:56
    t2 = v70_intake_node(
        {
            "session_id": sess.session_id,
            "analysis_id": "t2",
            "question": "和前面正常时段比差多少",
            "working_memory": t1["working_memory"],
        },
        rt=rt,
    )
    assert t2["turn_wall_time_range"] is None
    assert t2["scope"]["wall_time_range"] is None

    # Turn 3: anchor-neighborhood query must NOT lock closed 1s scope
    t3 = v70_intake_node(
        {
            "session_id": sess.session_id,
            "analysis_id": "t3",
            "question": "01:33:10突变前后发生了什么",
            "working_memory": t2["working_memory"],
        },
        rt=rt,
    )
    assert t3["turn_wall_time_range"] is None
    assert t3["scope"]["wall_time_range"] is None


# ---------------------------------------------------------------------------
# 4. D6: Strict BOTH_REFUTED cross-turn active-plan scan in harness_nodes.py
# ---------------------------------------------------------------------------


def test_d6_strict_both_refuted_scans_active_plan_and_blocks_single_refuted_bypass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rt = _make_runtime(tmp_path)
    anchor_dict = ContrastAnchor(
        anchor_id="anc_opt17",
        cell_keys=["101_1"],
        crntis=[1001],
        ref_ts_ms=(1000.0, 5000.0),
        anom_ts_ms=(5000.0, 10000.0),
        changepoint_ts_ms=5000.0,
        changepoint_wall_hms="01:33:10",
        trigger_metric="instBfSinrGain[0]",
    ).model_dump()

    # Register historical scan_t0_switches_and_comutations artifact with physics_audit.both_refuted=True
    hist_art = rt.register_artifact(
        tool_name="stat_tool",
        op="scan_t0_switches_and_comutations",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="qfp_hist_both_ref",
        semantic_fingerprint="sfp_hist_both_ref",
        row_count=20,
        brief_highlights="[MANDATORY BOTH_REFUTED] 开关翻转 0 次，且外界环境未恶化",
        summary_dict={
            "op": "scan_t0_switches_and_comutations",
            "anchor": anchor_dict,
            "physics_audit": {"both_refuted": True, "active_flips_total": 0},
        },
        claimable_metrics={
            "switches.active_flips_total": ClaimableMetric(
                metric_path="switches.active_flips_total",
                value=0,
                unit="次",
                label="t0 附近主动配置开关翻转总次数",
            )
        },
        latency_ms=1.0,
    )

    # Put historical artifact into active_plan.artifact_index (NOT in current turn_artifacts!)
    mhash = "mh_same"
    wm = SessionWorkingMemory(
        session_id="s_d6",
        active_plan=InvestigationPlan(
            session_id="s_d6",
            title="OPT17",
            problem_statement="检查开关还是外界环境",
            root_question="检查开关还是外界环境",
            focus=FocusFrame(primary_intent=PrimaryIntent.ANOMALY_DIAGNOSE),
            artifact_index=[
                ArtifactIndexEntry(
                    artifact_id=hist_art.artifact_id,
                    turn_id="turn_1",
                    tool_name="stat_tool",
                    op="scan_t0_switches_and_comutations",
                    evidence_type=EvidenceType.CHANGEPOINT_SCAN,
                    dataset_ids=["ds_1"],
                    mount_config_hash=mhash,
                    reusable=True,
                )
            ],
        ),
    )

    # Mock run_investigator_step returning ONLY single-side REFUTED (attempting to bypass BOTH_REFUTED)
    def _fake_step(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {
            "action": "SUBMIT_CONCLUSION",
            "pending_tool_calls": [],
            "investigator_messages": [],
            "investigator_steps": 1,
            "conclusion_proposal": {
                "conclusion_kind": "CAUSAL_DIAGNOSIS",
                "summary_points": ["仅证伪单侧"],
                "premise_verdicts": [
                    {
                        "premise_id": "p_only_one",
                        "premise_text": "仅单侧反驳",
                        "expected_direction": "DOWN",
                        "verified_claim_id": "c_dummy",
                        "actual_numeric_value": -82.0,
                        "verdict": "REFUTED",
                    }
                ],
            },
        }

    monkeypatch.setattr("srs_agent.agent.harness_nodes.run_investigator_step", _fake_step)

    out = v70_investigator_node(
        {
            "session_id": "s_d6",
            "analysis_id": "turn_3",
            "question": "究竟是外界环境恶化还是开了什么开关？",
            "boundary_mode": "USER_TRIGGERED_HYPOTHESIS_AUDIT",
            "mount_config_hash": mhash,
            "working_memory": wm.model_dump(mode="json"),
            "turn_artifacts": [],
            "assembled_context": {"boundary_mode": "USER_TRIGGERED_HYPOTHESIS_AUDIT", "claim_registry": {}},
        },
        rt=rt,
        llm_client=None,
    )

    pvs = out["conclusion_proposal"]["premise_verdicts"]
    both_pvs = [pv for pv in pvs if pv.get("verdict") == "BOTH_REFUTED"]
    assert len(both_pvs) == 1, f"Single-side REFUTED must NOT bypass BOTH_REFUTED backfill: {pvs}"
    # Claim must have been merged from active_plan artifact into assembled_context.claim_registry
    cid = both_pvs[0]["verified_claim_id"]
    creg = out["assembled_context"]["claim_registry"]
    assert cid in creg
    assert "switches.active_flips_total" in creg[cid]["metric_path"]


# ---------------------------------------------------------------------------
# 5. CE-03/CE-04: _resolve_compatible_where_for_view default anchor entity filter
# ---------------------------------------------------------------------------


def test_ce03_resolve_compatible_where_default_filters_anchor_crnti_prevents_dilution(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    rows: list[list[Any]] = []
    # Two UEs in same cell 101: UE 1001 drops from -83.0 to -120.5 dBm (-37.5 dB); peer UE 1002 stays intact at -83.0 dBm!
    for i in range(40):
        sec = i
        rsrp_1001 = -83.0 if i < 20 else -120.5
        rows.append(["2026-01-01", f"01:30:{sec:02d}.100", 100 + i, 0, 0, 12, 12, 101, 1001, 0, 18.0, rsrp_1001, 18, -110.0, 1, 6.0, 5.5, 18.0])
        rows.append(["2026-01-01", f"01:30:{sec:02d}.200", 100 + i, 0, 1, 12, 12, 101, 1002, 0, 18.0, -83.0, 18, -110.0, 1, 6.0, 5.5, 18.0])

    csv_path = _write_csv(tmp_path / "ce03_two_ues.csv", _L1_HEADERS, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="CE03_multi_ue")
    mounts = [SessionDatasetMount(session_id="s_ce03", dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True)]

    anchor = ContrastAnchor(
        anchor_id="anc_1001",
        cell_keys=["101_0"],
        crntis=[1001],
        ref_ts_ms=(0.0, 1.0),
        anom_ts_ms=(1.0, 2.0),
        changepoint_ts_ms=1.0,
        trigger_metric="usrRsrp",
    )

    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id], mounts=mounts) as (con, meta):
        cols = _describe_view_cols(con, "v_l1_srs_valid")
        cell_actual = con.execute("SELECT DISTINCT cell_key FROM v_l1_srs_valid").fetchone()[0]
        anchor.cell_keys = [str(cell_actual)]

        w_default = _resolve_compatible_where_for_view(
            con, where_raw="", target_view="v_l1_srs_valid", target_cols=cols, anchor=anchor
        )
        assert "1001" in w_default
        assert str(cell_actual) in w_default

        # Compute ref vs anom mean using w_default -> MUST yield -37.5 dB, NOT diluted -3.0 dB!
        vals_after = [
            float(r[0])
            for r in con.execute(
                f"SELECT usrRsrp FROM v_l1_srs_valid WHERE ({w_default}) AND frmNum >= 120"
            ).fetchall()
        ]
        assert len(vals_after) == 20
        assert sum(vals_after) / len(vals_after) == pytest.approx(-120.5, abs=0.1)

        # Peer-audit opt-out returns TRUE
        w_peer = _resolve_compatible_where_for_view(
            con, where_raw="", target_view="v_l1_srs_valid", target_cols=cols, anchor=anchor, apply_anchor_scope=False
        )
        assert w_peer == "TRUE"

        # Explicit user crnti filter is preserved without conflicting with anchor.crntis
        w_explicit = _resolve_compatible_where_for_view(
            con, where_raw="crnti = 1002", target_view="v_l1_srs_valid", target_cols=cols, anchor=anchor
        )
        assert "1002" in w_explicit and "1001" not in w_explicit


# ---------------------------------------------------------------------------
# 6. OPT16_1 & OPT16_2: Topology brief windows, 20s short UDT, 300ms macro handoff
# ---------------------------------------------------------------------------


def test_opt16_1_and_opt16_2_topology_windows_short_udt_and_macro_handoff_debounce(tmp_path: Path) -> None:
    # 1) Direct unit test on detect_macro_crnti_handoffs: 4 CRNTIs with 200ms make-before-break interleaving (30+ raw transitions -> 3 real handoffs)
    interleaved_rows: list[dict[str, Any]] = []
    segs = [
        (101, "101_1", 1000, 6200, 10.0),
        (102, "102_1", 6000, 11200, 25.0),
        (103, "103_1", 11000, 16200, 45.0),
        (104, "106_1", 16000, 21000, 70.0),
    ]
    for idx_s, (uid, ck, s_ms, e_ms, ta_v) in enumerate(segs):
        t = s_ms
        while t <= e_ms:
            sec = t // 1000
            interleaved_rows.append(
                {
                    "ts_epoch_ms": float(t),
                    "crnti": uid,
                    "wall_time_hms": f"02:00:{sec:02d}",
                    "cell_key": ck,
                    "taValue": ta_v,
                }
            )
            if idx_s < len(segs) - 1 and t >= segs[idx_s + 1][2]:
                t += 10
            elif idx_s > 0 and t <= segs[idx_s - 1][3]:
                t += 10
            else:
                t += 500

    sorted_r = sorted(interleaved_rows, key=lambda r: (r["ts_epoch_ms"], r["crnti"]))
    naive_cnt = sum(1 for i in range(1, len(sorted_r)) if sorted_r[i]["crnti"] != sorted_r[i - 1]["crnti"])
    assert naive_cnt >= 37

    macro = detect_macro_crnti_handoffs(sorted_r, overlap_tol_ms=300, value_key="taValue")
    assert len(macro) == 3, f"Expected 3 macro handoffs, got {len(macro)}: {macro}"
    assert [(h["from_crnti"], h["to_crnti"]) for h in macro] == [(101, 102), (102, 103), (103, 104)]
    assert [h["handoff_ts_ms"] for h in macro] == [6000.0, 11000.0, 16000.0]
    assert macro[0]["from_cell"] == "101_1" and macro[0]["to_cell"] == "102_1"
    assert macro[0]["val_before"] == pytest.approx(10.0, abs=0.01)
    assert macro[0]["val_after"] == pytest.approx(25.0, abs=0.01)
    assert macro[0]["delta"] == pytest.approx(15.0, abs=0.01)
    assert macro[2]["to_cell"] == "106_1" and macro[2]["delta"] == pytest.approx(25.0, abs=0.01)

    # 2) Short 20-second UDT CSV with 4 CRNTIs and 200ms boundary overlap (conc_sec_ratio = 3/20 = 0.15 >= 0.10!)
    rt = _make_runtime(tmp_path)
    csv_rows: list[list[Any]] = []
    udt_segs = [
        (101, 101, 10_000, 15_150, 15.0),
        (102, 102, 15_000, 20_150, 16.0),
        (103, 103, 20_000, 25_150, 55.0),
        (104, 106, 25_000, 29_500, 56.0),
    ]
    frm_counter = 10
    for uid, cell_id, s_ms, e_ms, ta_v in udt_segs:
        t = s_ms
        while t <= e_ms:
            sec = t // 1000
            ms = t % 1000
            csv_rows.append(
                [
                    "2026-01-01",
                    f"02:00:{sec:02d}.{ms:03d}",
                    frm_counter % 1024,
                    (t // 10) % 10,
                    0,
                    12,
                    12,
                    cell_id,
                    uid,
                    0,
                    18.0,
                    -84.0,
                    ta_v,
                    -110.0,
                    1,
                    6.0,
                    5.5,
                    18.0,
                ]
            )
            frm_counter += 1
            in_overlap = any(
                (t >= os_ms and t <= oe_ms)
                for (ouid, _, os_ms, oe_ms, _) in udt_segs
                if ouid != uid
            )
            t += 20 if in_overlap else 500

    csv_path = _write_csv(tmp_path / "opt16_20s_udt.csv", _L1_HEADERS, csv_rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="OPT16_20s_UDT")
    mounts = [SessionDatasetMount(session_id="s_opt16", dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True)]

    ws_meta = _snapshot_workspace_metadata(
        rt, dataset_ids=[ds.dataset_id], mounts=mounts, scope=ScopeFilter(), compute_dispersion=True
    )
    topo = ws_meta["crnti_topology"]
    assert topo["topology"] == "SEQUENTIAL_HANDOFF_SINGLE_UE", f"20s UDT misclassified: {topo}"
    assert topo["concurrent_sec_cnt"] <= topo["distinct_crnti_cnt"]

    # OPT16_1: format_crnti_topology_brief prints BOTH Sequential Handoff Chain AND Active CRNTI Windows with final 02:00:29
    brief = format_crnti_topology_brief(topo, {})
    assert "Sequential Handoff Chain:" in brief
    assert "Active CRNTI Windows:" in brief
    assert "02:00:29" in brief

    # OPT16_2: anchor_anomaly_window with treat_crntis_as_single_ue=True collapses interleaved boundary into 3 handoffs & Ts unit
    art = run_stat_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        op="anchor_anomaly_window",
        params={"metric_col": "taValue", "treat_crntis_as_single_ue": True},
        mounts=mounts,
    )
    sd = art.summary_dict
    assert sd["unit"] == "Ts"
    assert len(sd["crnti_handoff_events"]) == 3, f"Expected 3 debounced handoffs, got {len(sd['crnti_handoff_events'])}"
    assert sd["t0_coincides_with_crnti_handoff"] is True
    cids = sd.get("child_chart_artifact_ids") or []
    assert cids
    chart_art = rt.load_artifact(cids[0])
    assert chart_art is not None
    _assert_chart_has_provenance(rt, chart_art)


# ---------------------------------------------------------------------------
# 7. OPT16_3 (All-stable multi-UE CDT) & TA2 (TRANSIENT_BURST) & Provenance
# ---------------------------------------------------------------------------


def test_opt16_3_all_stable_cdt_overrides_pooled_false_changepoint_and_emits_stability_chart(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    rows: list[list[Any]] = []
    for i in range(38):
        sec = i // 2
        ms = 100 if (i % 2 == 0) else 600
        rows.append(["2026-01-01", f"02:00:{sec:02d}.{ms:03d}", 100 + i, 0, 0, 12, 12, 101, 2001, 0, 18.0, -85.0, 18.0 + (i % 2) * 0.2, -110.0, 1, 6.0, 5.5, 18.0])
    for i in range(36):
        sec = 5 + i // 2
        ms = 200 if (i % 2 == 0) else 700
        rows.append(["2026-01-01", f"02:00:{sec:02d}.{ms:03d}", 110 + i, 0, 1, 12, 12, 101, 2002, 0, 18.0, -85.0, 120.0 + (i % 2) * 0.2, -110.0, 1, 6.0, 5.5, 18.0])

    csv_path = _write_csv(tmp_path / "opt16_3_cdt_stable.csv", _L1_HEADERS, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="OPT16_3_CDT")
    mounts = [SessionDatasetMount(session_id="s_cdt", dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True)]

    art = run_stat_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        op="anchor_anomaly_window",
        params={"metric_col": "taValue", "treat_crntis_as_single_ue": False},
        mounts=mounts,
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "NO_SIGNIFICANT_MUTATION", f"Pooled CDT tail must be overridden: {sd}"
    assert sd["all_crntis_stable_override"] is True
    assert sd["shift_eval"]["verdict"] == "NEGLIGIBLE_DRIFT"
    assert sd["anchor"]["changepoint_ts_ms"] is None

    cids = sd.get("child_chart_artifact_ids") or []
    assert cids
    stab_chart = rt.load_artifact(cids[0])
    assert stab_chart is not None
    stab_spec = _assert_chart_has_provenance(rt, stab_chart)
    assert stab_spec.get("mark_lines") == [], "OPT16_3 stability chart must have NO fake t0 markLine"
    assert len(stab_spec.get("series") or []) == 2


def test_ta2_transient_burst_detection_claims_ts_unit_and_chart_provenance(tmp_path: Path) -> None:
    ts = [float(1000 + i * 50) for i in range(20)]
    walls = ["01:34:56"] * 20
    ys = [18.0] * 20
    ys[7] = 35.0
    ys[8] = 52.0
    burst = detect_transient_burst(ts, walls, ys, deadband=5.0, ts_is_epoch_ms=True)
    assert burst is not None
    assert burst["baseline_p50"] == 18.0
    assert burst["burst_peak"] == 52.0
    assert burst["burst_count"] == 2
    assert len(burst["burst_wall_times"]) == 2
    assert detect_transient_burst(ts, walls, [18.0] * 20, deadband=5.0, ts_is_epoch_ms=True) is None

    rt = _make_runtime(tmp_path)
    rows: list[list[Any]] = []
    for i in range(10):
        rows.append(["2026-01-01", f"01:33:10.{i * 80:03d}", 10 + i, 0, 0, 12, 12, 101, 1001, 0, 18.0, -85.0, 99.0 if i >= 5 else 10.0, -110.0, 1, 6.0, 5.5, 18.0])
    for i in range(20):
        ta_val = 35.0 if i == 8 else (52.0 if i == 9 else 18.0)
        rows.append(["2026-01-01", f"01:34:56.{i * 45:03d}", 50 + i, 0, 0, 12, 12, 101, 1001, 0, 18.0, -85.0, ta_val, -110.0, 1, 6.0, 5.5, 18.0])

    csv_path = _write_csv(tmp_path / "ta2_burst.csv", _L1_HEADERS, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name="TA2_burst")
    mounts = [SessionDatasetMount(session_id="s_ta2", dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True)]
    turn_scope = ScopeFilter(wall_time_range=("01:34:56", "01:34:56"))

    art = run_stat_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        op="anchor_anomaly_window",
        params={"metric_col": "taValue"},
        mounts=mounts,
        scope=turn_scope,
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "TRANSIENT_BURST", f"Expected TRANSIENT_BURST, got {sd}"
    assert sd["unit"] == "Ts"
    assert sd["baseline_p50"] == pytest.approx(18.0, abs=0.01)
    assert sd["burst_peak"] == pytest.approx(52.0, abs=0.01)
    assert sd["burst_count"] == 2
    assert all(w.startswith("01:34:56") for w in sd["burst_wall_times"])

    cms = art.claimable_metrics
    assert cms["anchor.taValue.baseline_p50"].value == pytest.approx(18.0, abs=0.01)
    assert cms["anchor.taValue.baseline_p50"].unit == "Ts"
    assert cms["anchor.taValue.burst_peak"].value == pytest.approx(52.0, abs=0.01)
    assert cms["anchor.taValue.burst_peak"].unit == "Ts"
    assert cms["anchor.taValue.burst_count"].value == 2
    assert "01:34:56" in str(cms["anchor.taValue.burst_wall_times"].value)

    cids = sd.get("child_chart_artifact_ids") or []
    assert cids
    burst_chart = rt.load_artifact(cids[0])
    assert burst_chart is not None
    burst_spec = _assert_chart_has_provenance(rt, burst_chart)
    assert burst_spec.get("mark_lines") == []


# ---------------------------------------------------------------------------
# 8. Provenance across periodic, bfgain-streams, and per-resource sub-charts
# ---------------------------------------------------------------------------


def test_chart_provenance_on_periodic_bfgain_streams_and_resource_subcharts(tmp_path: Path) -> None:
    rt = _make_runtime(tmp_path)
    per_rows: list[list[Any]] = []
    for frm in range(10, 26):
        per_rows.append(["2026-01-01", f"01:40:{frm:02d}.100", frm, 0, 0, 12, 12, 101, 1001, 0, 18.0, -80.0, 18.0, -110.0, 1, 8.0, 7.5, 18.0])
        per_rows.append(["2026-01-01", f"01:40:{frm:02d}.101", frm, 0, 0, 13, 13, 101, 1001, 1, 18.0, -96.0, 18.0, -110.0, 1, 8.0, 7.5, 18.0])
    csv_per = _write_csv(tmp_path / "periodic_prov.csv", _L1_HEADERS, per_rows)
    ds_per, _ = ingest_dataset([str(csv_per)], settings=rt.settings, db=rt.db, display_name="Periodic_prov")
    mounts_per = [SessionDatasetMount(session_id="s_prov", dataset_id=ds_per.dataset_id, role_arm="SINGLE", enabled=True)]

    art_per = run_stat_tool(
        rt,
        dataset_ids=[ds_per.dataset_id],
        op="anchor_anomaly_window",
        params={"metric_col": "usrRsrp"},
        mounts=mounts_per,
    )
    assert art_per.summary_dict["mutation_regime"] == "PERIODIC_INTRA_FRAME_MUTATION"
    p_cids = art_per.summary_dict.get("child_chart_artifact_ids") or []
    assert p_cids
    p_chart = rt.load_artifact(p_cids[0])
    assert p_chart is not None
    _assert_chart_has_provenance(rt, p_chart)

    anchor = ContrastAnchor(
        anchor_id="anc_prov",
        cell_keys=[],
        crntis=[1001],
        ref_ts_ms=(0.0, 1.0),
        anom_ts_ms=(1.0, 2.0),
        changepoint_ts_ms=None,
        trigger_metric="instBfSinrGain[0]",
    )
    with open_session_duckdb(rt.db, dataset_ids=[ds_per.dataset_id], mounts=mounts_per) as (con, meta):
        cols = _describe_view_cols(con, "v_l1_srs_valid")
        bf_art = _query_and_emit_bfgain_streams_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=cols,
            where_sql="TRUE",
            anchor=anchor,
            dataset_ids=[ds_per.dataset_id],
            mounts=mounts_per,
            scope=None,
            digest="dig_bf",
            op_tag="test_bf_prov",
            meta=meta,
        )
        assert bf_art is not None
        _assert_chart_has_provenance(rt, bf_art)

        res_art = _query_and_emit_resource_metric_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=cols,
            metric_col="usrRsrp",
            where_sql="TRUE",
            anchor=anchor,
            dataset_ids=[ds_per.dataset_id],
            mounts=mounts_per,
            scope=None,
            digest="dig_res",
            op_tag="test_res_prov",
            meta=None,
        )
        assert res_art is not None
        _assert_chart_has_provenance(rt, res_art)
