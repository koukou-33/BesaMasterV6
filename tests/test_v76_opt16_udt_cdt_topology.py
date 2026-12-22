"""OPT-16 & Gate C Dual Verification: `<2ms` CRNTI Spatio-Temporal Topology Profiler + UDT vs CDT Cross-Check.

Verifies end-to-end (real CSV -> ETL -> DuckDB -> v70_intake -> v70_tool_executor -> Probes/Workflows/Charts -> Critic INV-6 -> Synthesizer):
1. `<2ms` `profile_crnti_topology` classification across all 4 topologies:
   - `SINGLE_CRNTI`
   - `SEQUENTIAL_HANDOFF_SINGLE_UE` (True UDT: 6 sequential handoff CRNTIs, overlap < 0.05)
   - `CONCURRENT_MULTI_UE` (True CDT: 6 & 12 concurrent overlapping CRNTIs in same frames)
   - `DOMINANT_UE_WITH_BACKGROUND` (1 main UE + minor short-lived background CRNTI)
2. `redlines.py`: `extract_subject_assertion` captures `"这是一份udt"` / `"这是udt"` / `"单用户拉网"` / `"单终端路测"`
   while respecting negation (`"这不是udt"`).
3. True UDT (6 sequential handoff CRNTIs `10001..10006` with TA step jump right at `10003->10004` handoff):
   - `v70_intake_node` produces `UDT_CONFIRMED` & injects single-UE guidance into Workspace Brief (zero false HITL).
   - `v70_tool_executor_node` auto-enables `treat_crntis_as_single_ue=True` when omitted on `UDT_CONFIRMED` + user UDT claim.
   - `anchor_anomaly_window`, `decompose_window_contrast`, `domain_workflow(ta_causal | changepoint)`, and `emit_chart`
     stitch the global `ts_epoch_ms` timeline, catch the exact cross-CRNTI handoff step jump in 1 step
     (`t0_coincides_with_crnti_handoff == True`, 5 handoffs, zero redundant per-CRNTI split), and attach ECharts dashed `markLine`s.
4. True CDT mislabeled as UDT (6 concurrent CRNTIs: near TA=15 & far TA=160 in the SAME frames, user says `"这是一份udt，这个用户的ta怎么变化的"`):
   - `v70_intake_node` raises `[Premise Conflict Alert: 6 concurrent time-overlapping CRNTIs detected (CDT multi-UE pattern)]`.
   - `v70_tool_executor_node` **hard-blocks** `treat_crntis_as_single_ue=True` on both `run_stat_tool` and `emit_chart`,
     forcing `False` + injecting `udt_cdt_guard_warning` (0 fake merged sawtooth jumps!).
   - `critic_gate` (`INV-6`) blocks conclusions lacking `PremiseVerdict(verdict="REFUTED")` and passes when `REFUTED` is provided.
   - `synthesizer_post` emits `【前提纠偏：实测为多用户并发 CDT】`.
5. Large-concurrency CDT (12 concurrent CRNTIs mislabeled as UDT):
   - `evaluate_udt_cdt_crosscheck` sets `recommend_hitl=True`, `forbid_merge=True`, instructing `request_clarification`.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.crnti_topology import (
    detect_user_single_ue_premise,
    evaluate_udt_cdt_crosscheck,
    format_crnti_topology_brief,
    profile_crnti_topology,
)
from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.harness_nodes import _snapshot_workspace_metadata, v70_intake_node
from srs_agent.agent.investigator import (
    V70_TOOL_SCHEMAS,
    _format_workspace_brief,
    build_static_system_prompt,
)
from srs_agent.agent.redlines import extract_subject_assertion
from srs_agent.agent.synthesizer_post import build_anti_sycophancy_banners
from srs_agent.agent.v70_executor_node import v70_tool_executor_node
from srs_agent.config import AppSettings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.schemas import PremiseVerdict, SessionDatasetMount, VerifiedClaim
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_emit_chart
from srs_agent.tools.stat_tools import run_stat_tool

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


def _write_l1_csv(path: Path, rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(_L1_HEADERS)
        w.writerows(rows)
    return path


def _fmt_hms(sec_offset: int) -> str:
    base = 10 * 3600 + 0 * 60 + 0 + sec_offset
    h, rem = divmod(base, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def _build_udt_6crnti_rows() -> list[list[Any]]:
    """6 sequential handoff CRNTIs (10001..10006), 10 rows each over 60 seconds.
    TA jumps sharply from ~18 to ~138 right at the 10003 -> 10004 handoff boundary (t=30s)!
    """
    rows: list[list[Any]] = []
    crntis = [10001, 10002, 10003, 10004, 10005, 10006]
    for seg_idx, uid in enumerate(crntis):
        for k in range(10):
            sec = seg_idx * 10 + k
            frm = (sec * 10) % 1024
            # Step jump occurs precisely at handoff 10003 -> 10004 (seg_idx >= 3)
            ta = 18 + (k % 2) if seg_idx < 3 else 138 + (k % 2)
            rsrp = -82.0 if seg_idx < 3 else -96.0
            sinr = 16.0 if seg_idx < 3 else 8.0
            rows.append(
                [
                    "2026-12-22",
                    _fmt_hms(sec),
                    frm,
                    0,
                    7,
                    12,
                    12,
                    101,
                    uid,
                    0,
                    sinr,
                    rsrp,
                    ta,
                    -112.0,
                    0,
                    8.5 if seg_idx < 3 else 4.2,
                    sinr + 1.5,
                ]
            )
    return rows


def _build_cdt_concurrent_rows(num_ues: int = 6) -> list[list[Any]]:
    """K concurrent overlapping CRNTIs in the exact same timestamps/frames.
    Near UEs have TA ~ 15, far UEs have TA ~ 160 simultaneously!
    """
    rows: list[list[Any]] = []
    for sec in range(20):
        frm = (sec * 10) % 1024
        for u_idx in range(num_ues):
            uid = 20001 + u_idx
            is_far = (u_idx % 2) == 1
            ta = 160 if is_far else 15
            rsrp = -102.0 if is_far else -78.0
            sinr = 6.0 if is_far else 19.0
            rows.append(
                [
                    "2026-12-22",
                    _fmt_hms(sec),
                    frm,
                    0,
                    7,
                    12,
                    12,
                    101,
                    uid,
                    0,
                    sinr,
                    rsrp,
                    ta,
                    -111.0,
                    0,
                    5.0 if is_far else 9.0,
                    sinr + 1.0,
                ]
            )
    return rows


def _build_dominant_with_bg_rows() -> list[list[Any]]:
    """1 main UE (30001) across 40 seconds + 1 short local background UE (30099) for 3 seconds."""
    rows: list[list[Any]] = []
    for sec in range(40):
        frm = (sec * 10) % 1024
        rows.append(
            [
                "2026-12-22",
                _fmt_hms(sec),
                frm,
                0,
                7,
                12,
                12,
                101,
                30001,
                0,
                14.0,
                -86.0,
                25,
                -112.0,
                0,
                7.5,
                15.0,
            ]
        )
        if 15 <= sec <= 17:
            rows.append(
                [
                    "2026-12-22",
                    _fmt_hms(sec),
                    frm,
                    1,
                    7,
                    12,
                    12,
                    101,
                    30099,
                    0,
                    10.0,
                    -95.0,
                    90,
                    -112.0,
                    0,
                    6.0,
                    11.0,
                ]
            )
    return rows


def _ingest_and_mount(rt: ToolRuntime, tmp_path: Path, name: str, rows: list[list[Any]]) -> tuple[str, list[SessionDatasetMount], str]:
    csv_path = _write_l1_csv(tmp_path / f"{name}.csv", rows)
    ds, res = ingest_dataset([str(csv_path)], settings=rt.settings, db=rt.db, display_name=name, workers=1)
    assert res and all(r.error is None for r in res), res
    sess = rt.db.create_session(f"sess_{name}")
    m = SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, alias_label=name, enabled=True)
    rt.db.mount_dataset(m)
    return ds.dataset_id, [m], sess.session_id


def test_opt16_redlines_udt_assertion_and_premise_detection() -> None:
    """`extract_subject_assertion` and `detect_user_single_ue_premise` handle UDT shorthand & negation."""
    assert extract_subject_assertion("这是一份udt，看看这个用户的ta怎么变化的") is not None
    assert "udt" in (extract_subject_assertion("这是一份udt，看看这个用户的ta怎么变化的") or "").lower()
    assert extract_subject_assertion("这是udt，看下RSRP") is not None
    assert extract_subject_assertion("这是一份单用户拉网数据，看下TA跳变") is not None

    p_udt = detect_user_single_ue_premise("这是一份udt，这个用户的ta怎么变化的")
    assert p_udt["has_single_ue_premise"] is True
    assert p_udt["explicit_udt_claim"] is True

    p_neg = detect_user_single_ue_premise("这不是udt，对比每个用户的TA分布")
    assert p_neg["has_single_ue_premise"] is False
    assert p_neg["explicit_udt_claim"] is False

    p_multi = detect_user_single_ue_premise("按每个crnti分组看下各用户的TA分布")
    assert p_multi["has_single_ue_premise"] is False


def test_opt16_four_topology_classifications_real_duckdb(tmp_path: Path) -> None:
    """`<2ms` 0-LLM profiler accurately classifies SINGLE_CRNTI, SEQUENTIAL_HANDOFF_SINGLE_UE, CONCURRENT_MULTI_UE, and DOMINANT_UE_WITH_BACKGROUND."""
    rt = _make_runtime(tmp_path)

    # 1. SINGLE_CRNTI
    single_rows = [r for r in _build_udt_6crnti_rows() if r[8] == 10001]
    ds1, m1, _ = _ingest_and_mount(rt, tmp_path, "single", single_rows)
    snap1 = _snapshot_workspace_metadata(rt, dataset_ids=[ds1], mounts=m1, scope=None)
    assert snap1["crnti_topology"]["topology"] == "SINGLE_CRNTI"
    assert snap1["crnti_topology"]["distinct_crnti_cnt"] == 1

    # 2. SEQUENTIAL_HANDOFF_SINGLE_UE (6 sequential CRNTIs)
    ds2, m2, _ = _ingest_and_mount(rt, tmp_path, "udt6", _build_udt_6crnti_rows())
    snap2 = _snapshot_workspace_metadata(rt, dataset_ids=[ds2], mounts=m2, scope=None)
    topo2 = snap2["crnti_topology"]
    assert topo2["topology"] == "SEQUENTIAL_HANDOFF_SINGLE_UE"
    assert topo2["distinct_crnti_cnt"] == 6
    assert float(topo2["crnti_time_overlap_ratio"]) < 0.05
    assert len(topo2["handoff_transitions"]) == 5

    # 3. CONCURRENT_MULTI_UE (6 concurrent CRNTIs)
    ds3, m3, _ = _ingest_and_mount(rt, tmp_path, "cdt6", _build_cdt_concurrent_rows(6))
    snap3 = _snapshot_workspace_metadata(rt, dataset_ids=[ds3], mounts=m3, scope=None)
    topo3 = snap3["crnti_topology"]
    assert topo3["topology"] == "CONCURRENT_MULTI_UE"
    assert topo3["distinct_crnti_cnt"] == 6
    assert float(topo3["crnti_time_overlap_ratio"]) >= 0.25
    assert int(topo3["max_concurrent_crntis_per_sec"]) >= 3

    # 4. DOMINANT_UE_WITH_BACKGROUND
    ds4, m4, _ = _ingest_and_mount(rt, tmp_path, "dom_bg", _build_dominant_with_bg_rows())
    snap4 = _snapshot_workspace_metadata(rt, dataset_ids=[ds4], mounts=m4, scope=None)
    topo4 = snap4["crnti_topology"]
    assert topo4["topology"] == "DOMINANT_UE_WITH_BACKGROUND"
    assert str(topo4["dominant_crnti"]) == "30001"
    assert float(topo4["dominant_row_share"]) >= 0.75


def test_opt16_true_udt_6crnti_intake_probes_workflows_and_chart_stitching(tmp_path: Path) -> None:
    """True UDT (6 sequential CRNTIs): intake confirms UDT, executor auto-stitches, probes/workflows/charts catch cross-CRNTI handoff jump."""
    rt = _make_runtime(tmp_path)
    ds_id, mounts, sess_id = _ingest_and_mount(rt, tmp_path, "true_udt", _build_udt_6crnti_rows())

    # 1. v70_intake_node -> UDT_CONFIRMED + Workspace Brief
    intake_out = v70_intake_node(
        {
            "session_id": sess_id,
            "analysis_id": "ana_udt_1",
            "question": "这是一份udt，看看这个用户的ta怎么变化的",
        },
        rt=rt,
    )
    ctx = intake_out["assembled_context"]
    assert ctx["crnti_topology"]["topology"] == "SEQUENTIAL_HANDOFF_SINGLE_UE"
    cc = ctx["udt_cdt_crosscheck"]
    assert cc["status"] == "UDT_CONFIRMED"
    assert cc["recommend_treat_crntis_as_single_ue"] is True
    assert cc["forbid_merge"] is False
    assert cc["recommend_hitl"] is False

    brief = _format_workspace_brief(ctx)
    assert "SEQUENTIAL_HANDOFF_SINGLE_UE" in brief
    assert "treat_crntis_as_single_ue=True" in brief

    # 2. Executor auto-defaults omitted treat_crntis_as_single_ue -> True on UDT_CONFIRMED + user UDT claim
    exec_state = {
        **intake_out,
        "session_id": sess_id,
        "analysis_id": "ana_udt_1",
        "question": "这是一份udt，看看这个用户的ta怎么变化的",
        "target_dataset_ids": [ds_id],
        "assembled_context": ctx,
        "planner_decision": {
            "action": "CALL_TOOLS",
            "pending_tool_calls": [
                {
                    "call_id": "tc_anchor_udt",
                    "name": "run_stat_tool",
                    "arguments": {
                        "op": "anchor_anomaly_window",
                        "params": {"view": "v_l1_srs_valid", "metric_col": "taValue"},
                    },
                }
            ],
        },
        "investigator_messages": [],
        "artifacts": [],
        "claim_registry": {},
    }
    exec_out = v70_tool_executor_node(exec_state, rt=rt)
    aids = [r["artifact_id"] for r in (exec_out.get("turn_artifacts") or [])]
    assert aids
    anchor_art = rt.load_artifact(aids[0])
    assert anchor_art is not None
    sd = anchor_art.summary_dict
    assert sd.get("treat_crntis_as_single_ue") is True
    assert sd.get("t0_coincides_with_crnti_handoff") is True
    handoffs = sd.get("crnti_handoff_events") or []
    assert len(handoffs) == 5
    t0_h = sd.get("t0_handoff_transition") or {}
    assert t0_h.get("from_crnti") == 10003 and t0_h.get("to_crnti") == 10004
    assert float(t0_h.get("jump_delta") or 0.0) > 100.0
    assert "$.anchor.crnti_handoff_count" in anchor_art.claimable_metrics
    assert float(anchor_art.claimable_metrics["$.anchor.crnti_handoff_count"].value) == 5.0

    # 3. decompose_window_contrast auto-inherits treat_crntis_as_single_ue from anchor
    dec_art = run_stat_tool(
        rt,
        op="decompose_window_contrast",
        dataset_ids=[ds_id],
        params={"anchor": sd["anchor"]},
        mounts=mounts,
    )
    assert dec_art.summary_dict.get("treat_crntis_as_single_ue") is True
    assert len(dec_art.summary_dict.get("stitched_crntis") or []) == 6

    # 4. domain_workflow(ta_causal & changepoint) with treat_crntis_as_single_ue=True
    for wf in ("ta_causal", "changepoint"):
        wf_art = run_stat_tool(
            rt,
            op="domain_workflow",
            dataset_ids=[ds_id],
            params={"workflow": wf, "metric_col": "taValue", "treat_crntis_as_single_ue": True},
            mounts=mounts,
        )
        assert wf_art.summary_dict.get("treat_crntis_as_single_ue") is True
        assert wf_art.summary_dict.get("t0_coincides_with_crnti_handoff") is True

    # 5. emit_chart with treat_crntis_as_single_ue=True clears facet_col='crnti' and adds 5 handoff markLines
    chart_art = run_emit_chart(
        rt,
        dataset_ids=[ds_id],
        chart_type="scatter",
        title="UDT TA 单终端串联演进",
        x_col="ts_epoch_ms",
        y_cols=["taValue"],
        inline_sql="SELECT ts_epoch_ms, wall_time_hms, crnti, taValue FROM v_l1_srs_valid ORDER BY ts_epoch_ms",
        facet_col="crnti",
        treat_crntis_as_single_ue=True,
        mounts=mounts,
    )
    assert chart_art.summary_dict.get("treat_crntis_as_single_ue") is True
    markers = chart_art.summary_dict.get("crnti_handoff_markers") or []
    assert len(markers) == 5
    eopt = (chart_art.summary_dict.get("chart_spec") or {}).get("echarts_option") or {}
    series = eopt.get("series") or []
    assert len(series) == 1  # Stitched into 1 continuous trajectory!
    ml_data = ((series[0].get("markLine") or {}).get("data")) or []
    assert len(ml_data) == 5
    assert any("10003→10004" in str(m.get("name") or "") for m in ml_data)


def test_opt16_true_cdt_mislabeled_as_udt_conflict_guard_critic_and_banner(tmp_path: Path) -> None:
    """True CDT (6 concurrent CRNTIs) mislabeled as UDT: Premise Conflict Alert, hard merge block, INV-6 REFUTED, CDT banner."""
    rt = _make_runtime(tmp_path)
    ds_id, mounts, sess_id = _ingest_and_mount(rt, tmp_path, "true_cdt6", _build_cdt_concurrent_rows(6))

    # 1. Intake detects PREMISE_CONFLICT_CDT (K=6 <= 8 -> per-crnti + REFUTED, no HITL)
    q = "这是一份udt，这个用户的ta怎么变化的"
    intake_out = v70_intake_node(
        {"session_id": sess_id, "analysis_id": "ana_cdt_1", "question": q},
        rt=rt,
    )
    ctx = intake_out["assembled_context"]
    assert ctx["crnti_topology"]["topology"] == "CONCURRENT_MULTI_UE"
    cc = ctx["udt_cdt_crosscheck"]
    assert cc["status"] == "PREMISE_CONFLICT_CDT"
    assert cc["forbid_merge"] is True
    assert cc["require_refuted_verdict"] is True
    assert cc["recommend_hitl"] is False
    assert "Premise Conflict Alert: 6 concurrent time-overlapping CRNTIs detected (CDT multi-UE pattern)" in cc["brief_banner"]

    brief = _format_workspace_brief(ctx)
    assert "Premise Conflict Alert" in brief
    assert "【前提纠偏：实测为多用户并发 CDT】" in brief

    # 2. Executor HARD-BLOCKS treat_crntis_as_single_ue=True on BOTH run_stat_tool and emit_chart!
    exec_out = v70_tool_executor_node(
        {
            **intake_out,
            "session_id": sess_id,
            "analysis_id": "ana_cdt_1",
            "question": q,
            "target_dataset_ids": [ds_id],
            "assembled_context": ctx,
            "planner_decision": {
                "action": "CALL_TOOLS",
                "pending_tool_calls": [
                    {
                        "call_id": "tc_cdt_anchor",
                        "name": "run_stat_tool",
                        "arguments": {
                            "op": "anchor_anomaly_window",
                            "params": {
                                "view": "v_l1_srs_valid",
                                "metric_col": "taValue",
                                "treat_crntis_as_single_ue": True,  # MUST be forced to False!
                            },
                        },
                    },
                    {
                        "call_id": "tc_cdt_chart",
                        "name": "emit_chart",
                        "arguments": {
                            "chart_type": "scatter",
                            "title": "CDT TA",
                            "x_col": "ts_epoch_ms",
                            "y_cols": ["taValue"],
                            "inline_sql": "SELECT ts_epoch_ms, wall_time_hms, crnti, taValue FROM v_l1_srs_valid ORDER BY ts_epoch_ms",
                            "facet_col": "crnti",
                            "treat_crntis_as_single_ue": True,  # MUST be forced to False!
                        },
                    },
                ],
            },
            "investigator_messages": [],
            "artifacts": [],
            "claim_registry": {},
        },
        rt=rt,
    )
    aids = [r["artifact_id"] for r in (exec_out.get("turn_artifacts") or [])]
    loaded_arts = [rt.load_artifact(aid) for aid in aids]
    art_anchor = next((a for a in loaded_arts if a is not None and a.summary_dict.get("op") == "anchor_anomaly_window"), None)
    art_chart = next((a for a in loaded_arts if a is not None and a.summary_dict.get("source_mode") == "inline_sql"), None)
    if art_chart is None:
        art_chart = loaded_arts[-1]
    assert art_anchor is not None and not art_anchor.summary_dict.get("treat_crntis_as_single_ue")
    assert art_chart is not None and not art_chart.summary_dict.get("treat_crntis_as_single_ue")
    # Tool messages carry udt_cdt_guard_warning (even under payload compaction)
    tool_msgs = [m for m in exec_out["investigator_messages"] if m.get("role") == "tool"]
    assert len(tool_msgs) == 2
    for tm in tool_msgs:
        assert "udt_cdt_guard_warning" in str(tm.get("content") or ""), tm.get("content")

    # 3. Critic Gate INV-6 blocks missing REFUTED verdict on PREMISE_CONFLICT_CDT, passes with REFUTED
    base_gate_state = {
        "question": q,
        "assembled_context": ctx,
        "claim_registry": {
            "c_cnt": {
                "claim_id": "c_cnt",
                "metric_path": "$.crnti_cnt",
                "value": 6.0,
                "unit": "个",
                "claim_text": "并发重叠 CRNTI 数量",
                "sample_size": 120,
            }
        },
        "audit_events": [],
    }
    gate_fail = evaluate_layer_a_gate(
        {
            **base_gate_state,
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["TA 在 15 与 160 间剧烈锯齿跳变"],
                "premise_verdicts": [],
            },
        }
    )
    assert "INV-6" in gate_fail["triggered_rules"]

    gate_ok = evaluate_layer_a_gate(
        {
            **base_gate_state,
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["【前提纠偏：实测为多用户并发 CDT】实测 6 个 CRNTI 同帧并发，已分 CRNTI 独立呈现"],
                "premise_verdicts": [
                    {
                        "premise_id": "p_udt_1",
                        "user_premise": "这是一份单用户 UDT 日志",
                        "expected_direction": "ZERO",
                        "verified_claim_id": "c_cnt",
                        "actual_numeric_value": 6.0,
                        "verdict": "REFUTED",
                        "explanation": "实测存在 6 个同时段并发重叠 CRNTI，属多用户 CDT 场景而非单终端 UDT",
                    }
                ],
            },
        }
    )
    assert "INV-6" not in gate_ok["triggered_rules"], gate_ok

    # 4. Synthesizer anti-sycophancy banner emits exact CDT banner
    pv = PremiseVerdict(
        premise_id="p_udt_1",
        premise_text="这是一份单用户 UDT 日志",
        expected_direction="ZERO",
        verified_claim_id="c_cnt",
        actual_numeric_value=6.0,
        verdict="REFUTED",
        explanation="实测 6 个并发重叠 CRNTI，为多用户 CDT",
    )
    claim_obj = VerifiedClaim(
        claim_id="c_cnt",
        artifact_id="art_1",
        metric_path="$.crnti_cnt",
        value=6.0,
        unit="个",
        claim_text="并发重叠 CRNTI 数量",
        evidence_kind="fact",
        sample_size=120,
    )
    chat_banner, report_banner = build_anti_sycophancy_banners([pv], {claim_obj.claim_id: claim_obj})
    assert "【前提纠偏：实测为多用户并发 CDT】" in chat_banner
    assert "【前提纠偏：实测为多用户并发 CDT】" in report_banner


def test_opt16_large_concurrency_cdt_12_crntis_triggers_hitl_recommendation(tmp_path: Path) -> None:
    """Large-concurrency CDT (K=12 > 8) mislabeled as UDT sets recommend_hitl=True and forbid_merge=True."""
    rt = _make_runtime(tmp_path)
    ds_id, mounts, sess_id = _ingest_and_mount(rt, tmp_path, "true_cdt12", _build_cdt_concurrent_rows(12))

    intake_out = v70_intake_node(
        {
            "session_id": sess_id,
            "analysis_id": "ana_cdt12_1",
            "question": "这是一份单用户拉网数据，看下这个用户的TA变化",
        },
        rt=rt,
    )
    ctx = intake_out["assembled_context"]
    assert ctx["crnti_topology"]["topology"] == "CONCURRENT_MULTI_UE"
    assert ctx["crnti_topology"]["distinct_crnti_cnt"] == 12
    cc = ctx["udt_cdt_crosscheck"]
    assert cc["status"] == "PREMISE_CONFLICT_CDT"
    assert cc["forbid_merge"] is True
    assert cc["recommend_hitl"] is True
    assert "request_clarification" in cc["brief_banner"]

    # Static prompt and tool schemas stay compliant
    prompt = build_static_system_prompt()
    assert len(prompt) < 10_500
    assert "ORDER BY uwTime LIMIT 12" in prompt
    emit_schema = next(s for s in V70_TOOL_SCHEMAS if s["function"]["name"] == "emit_chart")
    assert "treat_crntis_as_single_ue" in emit_schema["function"]["parameters"]["properties"]
