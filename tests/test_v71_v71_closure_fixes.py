"""BesaMaster v7.1 V-71 closure fixes comprehensive regression test suite.

Covers every defect & non-blocking suggestion from the V-70 independent verification report
(`v71_v70_verification_report.md`):
- Defect 1 (P1): `_finalize_and_persist_turn` in `graph.py` applies
  `_filter_empty_placeholder_charts` before serializing `art_dicts`, guaranteeing 100% parity
  across `run_turn()["artifacts"]`, SQLite `db.get_turn(...)["artifacts"]`, SSE `report_ready`,
  and filtered report `artifact_refs` — stripping 0-row placeholders, unrelated
  `NO_SIGNIFICANT_MUTATION` flat probes, and duplicate mutation charts (order-independent
  `HH:MM:SS > no-suffix > t0=t0` winner selection, `ArtifactRef`/`ToolArtifact`/`dict`
  shape-safe) while preserving 100% of non-chart SQL & `stat_tool` summary artifacts.
- Defect 2 (P2): `causal_probes.py` never produces literal `t0=t0` / `t0 t0` or double
  `(t0=...)` in `brief_highlights`; safely auto-backfills UTC `HH:MM:SS` from valid epoch ms
  (2000-2100 UTC) in `_parse_anchor_input` & `_ensure_anchor_for_probe`, omits `（t0=...）`
  when wall clock is unavailable (never fabricating a midpoint clock), and preserves
  `changepoint_wall_hms=None` and `mark_lines=[]` for `NO_SIGNIFICANT_MUTATION`.
- Suggestion 2: `scs_khz` parameterization in `build_custom_chart_spec` (15/30/60 kHz
  fallback `slot_num` derivation from `frmNum`/`subFrmNum`/`slotId` without `radio_slot`,
  preserving `"scs_khz"` through `ChartSpec.model_validate`) and `run_emit_chart`
  (`explicit scs_khz > rows[:20] scs_khz > db.get_dataset().scs_khz > 30`).
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import re
import time
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.harness_nodes import (
    bind_turn_event_callback,
    reset_turn_event_callback,
)
from srs_agent.agent.synthesizer import (
    _filter_empty_placeholder_charts,
    _inspect_chart_ref_meta,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.reporting.chart_spec import build_custom_chart_spec
from srs_agent.schemas import (
    ArtifactRef,
    ChartMarkLine,
    ChartSeriesSpec,
    ChartSpec,
    ChartType,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    FinalReport,
    IntentParseResult,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.causal_probes import (
    _backfill_anchor_wall_hms,
    _emit_anchor_chart,
    _emit_multi_series_anchor_chart,
    _ensure_anchor_for_probe,
    _format_t0_markline_label,
    _parse_anchor_input,
    _query_and_emit_bfgain_streams_chart,
    _query_and_emit_resource_metric_chart,
    _resolve_anchor_wall_hms,
    _utc_hms_from_epoch_ms,
    exec_anchor_anomaly_window,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_emit_chart

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _write_csv(path: Path, header: list[str], rows: list[list[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(workspace_dir=tmp_path, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _ingest_l1(
    tmp_path: Path,
    name: str,
    header: list[str],
    rows: list[list[Any]],
    rt: ToolRuntime | None = None,
) -> tuple[ToolRuntime, str]:
    runtime = rt or _make_runtime(tmp_path)
    csv_path = tmp_path / f"{name}.csv"
    _write_csv(csv_path, header, rows)
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=runtime.settings,
        db=runtime.db,
        display_name=name,
    )
    return runtime, ds.dataset_id


def _register_chart_artifact(
    rt: ToolRuntime,
    *,
    op: str,
    title: str,
    series_cnt: int,
    row_count: int,
    brief_highlights: str,
    summary_dict: dict[str, Any],
    qfp_seed: str,
    x_unit: str = "epoch_ms",
) -> ToolArtifact:
    series = [
        ChartSeriesSpec(
            series_id=f"s_{i}",
            name=f"流 {i}",
            channel_role="normal",
            data=[[1774402432000.0 + j * 500.0, 8.0 - i * 0.5] for j in range(max(0, row_count))],
        )
        for i in range(series_cnt)
    ]
    spec = ChartSpec(
        artifact_id="pending",
        chart_type=ChartType.SCATTER,
        title=title,
        subtitle="",
        x_axis_name="时间 (HH:MM:SS)",
        y_axes=[{"name": "dB"}],
        series=series,
        mark_lines=[],
        dataset_labels={},
        drill_level=DrillLevel.CELL,
        coverage_status="partial" if row_count == 0 else "complete",
        x_unit=x_unit,  # type: ignore[arg-type]
    )
    return rt.register_artifact(
        tool_name="render_chart",
        op=op,
        evidence_type=EvidenceType.SCATTER_CHART,
        grain=DrillLevel.CELL,
        coverage_status="partial" if row_count == 0 else "complete",
        query_fingerprint=f"qfp_{qfp_seed}",
        semantic_fingerprint=f"sfp_{qfp_seed}",
        row_count=row_count,
        brief_highlights=brief_highlights,
        summary_dict=summary_dict,
        chart_spec=spec,
        latency_ms=1.0,
    )


def _register_non_chart_artifact(
    rt: ToolRuntime,
    *,
    tool_name: str,
    op: str,
    evidence_type: EvidenceType,
    brief_highlights: str,
    summary_dict: dict[str, Any],
    qfp_seed: str,
) -> ToolArtifact:
    return rt.register_artifact(
        tool_name=tool_name,
        op=op,
        evidence_type=evidence_type,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint=f"qfp_{qfp_seed}",
        semantic_fingerprint=f"sfp_{qfp_seed}",
        row_count=42,
        brief_highlights=brief_highlights,
        summary_dict=summary_dict,
        chart_spec=None,
        latency_ms=1.0,
    )


# ---------------------------------------------------------------------------
# Defect 1 (P1): graph.py + SQLite + SSE + report consistency & order-independent dedup
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "dup_mode",
    [
        "good_then_literal_t0",
        "literal_t0_then_good",
        "nosuffix_then_good",
        "good_then_nosuffix",
    ],
)
def test_v71_defect1_finalize_and_persist_turn_consistency_all_orderings(
    tmp_path: Path, dup_mode: str
) -> None:
    """Defect 1: _finalize_and_persist_turn strips 0-row placeholders, unrelated
    NO_SIGNIFICANT_MUTATION flat probes, and duplicate mutation charts (always keeping the
    `01:33:52` winner regardless of ordering) across run_turn() return payload, SQLite
    db.get_turn()["artifacts"], SSE report_ready, and report artifact_refs, while preserving
    100% of non-chart SQL and stat_tool summary artifacts."""
    rt = _make_runtime(tmp_path)
    orch = SRSOrchestrator(rt)
    try:
        sess = rt.db.create_session(f"v71_d1_{dup_mode}")
        sid = sess.session_id

        # Non-chart SQL & stat_tool summary artifacts (MUST be preserved 100%)
        sql_art = _register_non_chart_artifact(
            rt,
            tool_name="run_safe_sql",
            op="sandbox_sql",
            evidence_type=EvidenceType.SQL_EXPLORATION,
            brief_highlights="SQL 汇总查询完成（42 行）",
            summary_dict={"op": "sandbox_sql", "row_count": 42},
            qfp_seed=f"sql_{dup_mode}",
        )
        stat_art = _register_non_chart_artifact(
            rt,
            tool_name="run_stat_tool",
            op="anchor_anomaly_window",
            evidence_type=EvidenceType.CHANGEPOINT_SCAN,
            brief_highlights="流 0 在 01:33:52 骤降 -7.21 dB",
            summary_dict={
                "op": "anchor_anomaly_window",
                "mutation_regime": "SINGLE_CHANGEPOINT",
                "changepoint_wall_hms": "01:33:52",
            },
            qfp_seed=f"stat_{dup_mode}",
        )

        # 0-row placeholder chart (MUST be stripped)
        placeholder_chart = _register_chart_artifact(
            rt,
            op="emit_chart",
            title="空数据诊断占位图",
            series_cnt=1,
            row_count=0,
            brief_highlights="无有效可绘制数据（已生成诊断占位图）",
            summary_dict={"chart_mode": "emit_chart", "title": "空数据诊断占位图"},
            qfp_seed=f"placeholder_{dup_mode}",
        )

        # Unrelated NO_SIGNIFICANT_MUTATION flat probe chart (MUST be stripped alongside genuine mutation)
        flat_probe_chart = _register_chart_artifact(
            rt,
            op="anchor_anomaly_window",
            title="赋形增益 时序稳定性扫描（全窗平稳，无显著突变）",
            series_cnt=1,
            row_count=20,
            brief_highlights="已生成 赋形增益 时序稳定性扫描图（全窗平稳，无显著突变，共 20 点）",
            summary_dict={
                "chart_mode": "anchor_stability_scan",
                "mutation_regime": "NO_SIGNIFICANT_MUTATION",
                "changepoint_wall_hms": None,
                "title": "赋形增益 时序稳定性扫描（全窗平稳，无显著突变）",
            },
            qfp_seed=f"flat_{dup_mode}",
        )

        # Distinct genuine mutation chart (MUST be preserved)
        spread_chart = _register_chart_artifact(
            rt,
            op="anchor_anomaly_window",
            title="赋形增益流间极差 变点定锚时序图（t0=01:33:52）",
            series_cnt=1,
            row_count=20,
            brief_highlights="已生成 赋形增益流间极差 变点定锚时序图（t0=01:33:52，共 20 点）",
            summary_dict={
                "chart_mode": "anchor_anomaly_window",
                "changepoint_wall_hms": "01:33:52",
                "title": "赋形增益流间极差 变点定锚时序图（t0=01:33:52）",
            },
            qfp_seed=f"spread_{dup_mode}",
        )

        # Duplicate pair: cross-op 4-stream BF gain charts (winner MUST be good_chart)
        base_title = "各空间流赋形增益 instBfSinrGain[0..3] 变点对比时序图"
        good_chart = _register_chart_artifact(
            rt,
            op="anchor_bfgain_streams",
            title=f"{base_title}（t0=01:33:52）",
            series_cnt=4,
            row_count=20,
            brief_highlights=f"已生成 {base_title}（t0=01:33:52）（4 条曲线，共 80 点）",
            summary_dict={
                "chart_mode": "anchor_bfgain_streams",
                "changepoint_wall_hms": "01:33:52",
                "title": f"{base_title}（t0=01:33:52）",
            },
            qfp_seed=f"good_4s_{dup_mode}",
        )
        literal_t0_chart = _register_chart_artifact(
            rt,
            op="decompose_bfgain_streams",
            title=f"{base_title}（t0=t0）",
            series_cnt=4,
            row_count=20,
            brief_highlights=f"已生成 {base_title}（t0=t0）（4 条曲线，共 80 点）",
            summary_dict={
                "chart_mode": "decompose_bfgain_streams",
                "changepoint_wall_hms": "t0",
                "title": f"{base_title}（t0=t0）",
            },
            qfp_seed=f"bad_t0_4s_{dup_mode}",
        )
        nosuffix_chart = _register_chart_artifact(
            rt,
            op="decompose_bfgain_streams",
            title=base_title,
            series_cnt=4,
            row_count=20,
            brief_highlights=f"已生成 {base_title}（4 条曲线，共 80 点）",
            summary_dict={
                "chart_mode": "decompose_bfgain_streams",
                "changepoint_wall_hms": None,
                "title": base_title,
            },
            qfp_seed=f"nosfx_4s_{dup_mode}",
        )

        if dup_mode == "good_then_literal_t0":
            dup_pair = [good_chart, literal_t0_chart]
        elif dup_mode == "literal_t0_then_good":
            dup_pair = [literal_t0_chart, good_chart]
        elif dup_mode == "nosuffix_then_good":
            dup_pair = [nosuffix_chart, good_chart]
        else:
            dup_pair = [good_chart, nosuffix_chart]

        all_full_arts = [
            sql_art,
            placeholder_chart,
            flat_probe_chart,
            spread_chart,
            dup_pair[0],
            stat_art,
            dup_pair[1],
        ]
        all_refs = [ArtifactRef.model_validate(a.model_dump()) for a in all_full_arts]

        # Filtered report refs baseline (what synthesizer uses)
        report_filtered_refs = _filter_empty_placeholder_charts(
            all_refs, artifacts=all_full_arts
        )
        report_filtered_ids = [r.artifact_id for r in report_filtered_refs]

        # Build minimal valid final_state for _finalize_and_persist_turn
        analysis_id = f"ana_v71_d1_{dup_mode}"
        intent = IntentParseResult(
            primary_intent="ANOMALY_DIAGNOSE",
            analysis_depth="DIAGNOSE",
            dataset_cardinality="SINGLE",
            confidence=0.95,
            target_metrics=["instBfSinrGain[0]"],
        )
        report = FinalReport(
            analysis_id=analysis_id,
            output_mode="CONCLUSIVE",
            stop_reason="GOALS_VERIFIED",
            direct_answer="流 0 在 01:33:52 发生显著骤降。",
            chat_summary="流 0 在 01:33:52 发生显著骤降。",
            rendered_markdown="流 0 在 01:33:52 发生显著骤降。",
        )
        memory = SessionWorkingMemory(session_id=sid)
        final_state: dict[str, Any] = {
            "analysis_id": analysis_id,
            "session_id": sid,
            "parent_analysis_id": None,
            "question": "流0赋形增益何时发生骤降？",
            "mount_config_hash": "mh_test_d1",
            "plan_action": "INIT_OR_SWITCH_PLAN",
            "fast_terminal_mode": "NONE",
            "assembled_context": {},
            "effort_tier": "STANDARD",
            "execution_track": "v70_codeagent",
            "parsed_intent": intent.model_dump(mode="json"),
            "final_report": report.model_dump(mode="json"),
            "working_memory": memory.model_dump(mode="json"),
            "mounts": [],
            "scope": ScopeFilter().model_dump(mode="json"),
            "reused_artifact_ids": [],
            "turn_artifacts": [r.model_dump(mode="json") for r in all_refs],
            "causal_context": {},
            "steps_taken": 2,
            "gate_loopbacks": 0,
            "repair_attempts": 0,
            "cache_hits": 0,
            "llm_calls_count": 1,
            "llm_tokens_in": 100,
            "llm_tokens_out": 50,
            "prompt_cache_hit_tokens": 0,
        }

        sse_events: list[tuple[str, dict[str, Any]]] = []
        cb_token = bind_turn_event_callback(lambda ev_name, env: sse_events.append((ev_name, env)))
        try:
            turn_result = orch._finalize_and_persist_turn(
                final_state, t0=time.perf_counter()
            )
        finally:
            reset_turn_event_callback(cb_token)

        # Collect all 4 sinks
        run_turn_ids = [a["artifact_id"] for a in turn_result["artifacts"]]
        db_turn = rt.db.get_turn(analysis_id)
        assert db_turn is not None
        db_turn_ids = [a["artifact_id"] for a in db_turn["artifacts"]]
        report_ready_events = [env for ev_name, env in sse_events if ev_name == "report_ready"]
        assert len(report_ready_events) == 1
        sse_ids = [a["artifact_id"] for a in report_ready_events[0]["artifacts"]]

        expected_ids = [
            sql_art.artifact_id,
            spread_chart.artifact_id,
            good_chart.artifact_id,
            stat_art.artifact_id,
        ]

        # 100% parity across all sinks
        assert run_turn_ids == expected_ids
        assert db_turn_ids == expected_ids
        assert sse_ids == expected_ids
        assert report_filtered_ids == expected_ids

        # Explicitly verify removed charts are gone from every sink
        for forbidden_id in (
            placeholder_chart.artifact_id,
            flat_probe_chart.artifact_id,
            literal_t0_chart.artifact_id,
            nosuffix_chart.artifact_id,
        ):
            assert forbidden_id not in run_turn_ids
            assert forbidden_id not in db_turn_ids
            assert forbidden_id not in sse_ids

        # Explicitly verify non-chart artifacts are 100% preserved
        assert sql_art.artifact_id in run_turn_ids
        assert stat_art.artifact_id in run_turn_ids
    finally:
        orch.close()


def test_v71_defect1_filter_shape_safety_cjk_hms_and_nested_suffixes(
    tmp_path: Path,
) -> None:
    """Defect 1: _filter_empty_placeholder_charts handles ArtifactRef, ToolArtifact, and dict
    shapes (preserving original element type), strips nested/repeated trailing t0 suffixes,
    matches CJK-adjacent HH:MM:SS without \\b failure, and enforces HH:MM:SS > no-suffix > t0=t0."""
    rt = _make_runtime(tmp_path)
    base = "各空间流赋形增益 instBfSinrGain[0..3] 变点对比时序图"

    art_t0_double = _register_chart_artifact(
        rt,
        op="decompose_bfgain_streams",
        title=f"{base}（t0=t0）（t0=t0）",
        series_cnt=4,
        row_count=10,
        brief_highlights="dup t0=t0",
        summary_dict={"chart_mode": "decompose_bfgain_streams", "changepoint_wall_hms": "t0"},
        qfp_seed="shape_t0_double",
    )
    art_nosuffix = _register_chart_artifact(
        rt,
        op="decompose_bfgain_streams",
        title=base,
        series_cnt=4,
        row_count=10,
        brief_highlights="dup nosuffix",
        summary_dict={"chart_mode": "decompose_bfgain_streams", "changepoint_wall_hms": None},
        qfp_seed="shape_nosfx",
    )
    art_nested_hms = _register_chart_artifact(
        rt,
        op="anchor_bfgain_streams",
        title=f"{base}（t0=01:33:52 (SFN 400, Slot 2)）",
        series_cnt=4,
        row_count=10,
        brief_highlights="winner nested hms",
        summary_dict={"chart_mode": "anchor_bfgain_streams", "changepoint_wall_hms": "01:33:52"},
        qfp_seed="shape_nested_hms",
    )
    # CJK-adjacent HH:MM:SS (e.g. "变点01:33:52") must still be scored as real HMS
    art_cjk_hms = _register_chart_artifact(
        rt,
        op="emit_chart",
        title="流0赋形增益变点01:33:52对比图",
        series_cnt=2,
        row_count=10,
        brief_highlights="cjk hms",
        summary_dict={"chart_mode": "emit_chart"},
        qfp_seed="shape_cjk_hms",
    )
    meta_cjk = _inspect_chart_ref_meta(art_cjk_hms)
    assert meta_cjk["quality"][0] == 1

    # 1) Quality tier: t0=t0 < no-suffix < HH:MM:SS (even when worst comes first)
    for shape_name, items in [
        ("ToolArtifact", [art_t0_double, art_nosuffix, art_nested_hms]),
        (
            "ArtifactRef",
            [ArtifactRef.model_validate(a.model_dump()) for a in (art_t0_double, art_nosuffix, art_nested_hms)],
        ),
        ("dict", [a.model_dump(mode="json") for a in (art_t0_double, art_nosuffix, art_nested_hms)]),
    ]:
        res = _filter_empty_placeholder_charts(items, artifacts=[art_t0_double, art_nosuffix, art_nested_hms])
        assert len(res) == 1, f"{shape_name} should collapse all 3 duplicates to 1"
        assert type(res[0]) is type(items[0]), f"{shape_name} must preserve original element type"
        kept_id = res[0]["artifact_id"] if isinstance(res[0], dict) else res[0].artifact_id
        assert kept_id == art_nested_hms.artifact_id

    # 2) Verify no-suffix beats literal t0=t0 regardless of order
    res_ns_vs_t0 = _filter_empty_placeholder_charts(
        [art_t0_double, art_nosuffix], artifacts=[art_t0_double, art_nosuffix]
    )
    assert len(res_ns_vs_t0) == 1
    assert res_ns_vs_t0[0].artifact_id == art_nosuffix.artifact_id


# ---------------------------------------------------------------------------
# Defect 2 (P2): causal_probes.py UTC backfill, no `t0=t0`, no double `(t0=...)`
# ---------------------------------------------------------------------------


def test_v71_defect2_anchor_backfill_guards_and_markline_label() -> None:
    """Defect 2: _utc_hms_from_epoch_ms bounds, _parse_anchor_input & _ensure_anchor_for_probe
    UTC backfill, NO_SIGNIFICANT_MUTATION None retention, and _format_t0_markline_label hygiene."""
    t0_ms = int(dt.datetime(2026, 3, 25, 1, 33, 52, tzinfo=dt.timezone.utc).timestamp() * 1000)

    # 1) _utc_hms_from_epoch_ms strict finite & 2000..2100 UTC bounds
    assert _utc_hms_from_epoch_ms(t0_ms) == "01:33:52"
    assert _utc_hms_from_epoch_ms(None) is None
    assert _utc_hms_from_epoch_ms(True) is None
    assert _utc_hms_from_epoch_ms(False) is None
    assert _utc_hms_from_epoch_ms(float("nan")) is None
    assert _utc_hms_from_epoch_ms(float("inf")) is None
    assert _utc_hms_from_epoch_ms(2007.0) is None  # small radio_slot / row_id must NOT convert
    assert _utc_hms_from_epoch_ms(946_684_799_000.0) is None  # before 2000-01-01
    assert _utc_hms_from_epoch_ms(4_102_444_801_000.0) is None  # after 2100-01-01

    # 2) _parse_anchor_input: (a) valid changepoint_ts_ms with None / literal "t0" -> auto-backfills UTC HH:MM:SS
    anc_backfilled = _parse_anchor_input(
        {
            "anchor_id": "anc_partial",
            "ref_ts_ms": [t0_ms - 10_000, t0_ms],
            "anom_ts_ms": [t0_ms, t0_ms + 10_000],
            "changepoint_ts_ms": t0_ms,
            "changepoint_wall_hms": None,
        }
    )
    assert anc_backfilled is not None
    assert anc_backfilled.changepoint_wall_hms == "01:33:52"

    anc_clean_lit = _parse_anchor_input(
        {
            "anchor_id": "anc_lit_t0",
            "ref_ts_ms": [t0_ms - 10_000, t0_ms],
            "anom_ts_ms": [t0_ms, t0_ms + 10_000],
            "changepoint_ts_ms": t0_ms,
            "changepoint_wall_hms": "t0",
        }
    )
    assert anc_clean_lit is not None
    assert anc_clean_lit.changepoint_wall_hms == "01:33:52"

    # 3) _parse_anchor_input: (b) slot-scale coords with changepoint_ts_ms=None -> stays None
    anc_no_ts = _parse_anchor_input(
        {
            "anchor_id": "anc_slot",
            "ref_ts_ms": [0.0, 50.0],
            "anom_ts_ms": [50.0, 100.0],
            "changepoint_ts_ms": None,
            "changepoint_wall_hms": "t0",
        }
    )
    assert anc_no_ts is not None
    assert anc_no_ts.changepoint_wall_hms is None

    # 4) _parse_anchor_input: (c) NO_SIGNIFICANT_MUTATION (ref_ts_ms == anom_ts_ms, cp_ts=None)
    # MUST keep changepoint_wall_hms=None even though ref/anom hold valid epoch_ms!
    anc_flat = _parse_anchor_input(
        {
            "anchor_id": "anc_flat",
            "ref_ts_ms": [t0_ms - 500, t0_ms + 500],
            "anom_ts_ms": [t0_ms - 500, t0_ms + 500],
            "changepoint_ts_ms": None,
            "changepoint_wall_hms": None,
        }
    )
    assert anc_flat is not None
    assert anc_flat.changepoint_wall_hms is None

    # 5) _ensure_anchor_for_probe flat ref_ts_ms/anom_ts_ms path
    anc_ensured = _ensure_anchor_for_probe(
        None,  # type: ignore[arg-type]
        dataset_ids=["ds_1"],
        params={
            "ref_ts_ms": [t0_ms - 5_000, t0_ms],
            "anom_ts_ms": [t0_ms, t0_ms + 5_000],
            "changepoint_ts_ms": t0_ms,
            "changepoint_wall_hms": None,
        },
        mounts=None,
        scope=None,
    )
    assert anc_ensured.changepoint_wall_hms == "01:33:52"

    anc_ensured_slot = _ensure_anchor_for_probe(
        None,  # type: ignore[arg-type]
        dataset_ids=["ds_1"],
        params={
            "ref_ts_ms": [0, 40],
            "anom_ts_ms": [40, 80],
            "changepoint_wall_hms": "t0",
        },
        mounts=None,
        scope=None,
    )
    assert anc_ensured_slot.changepoint_wall_hms is None

    # 6) _format_t0_markline_label never returns "t0 t0"
    for bad in (None, "", "t0", "T0", "N/A", "none", "null", "#50"):
        lbl = _format_t0_markline_label(bad, None)
        assert lbl == "t0", f"Unexpected markLine label for {bad!r}: {lbl!r}"
        assert "t0 t0" not in lbl.lower()
    assert _format_t0_markline_label("01:33:52", "SFN 400") == "t0 01:33:52 (SFN 400)"

    # 7) _resolve_anchor_wall_hms never leaks invalid tokens
    assert _resolve_anchor_wall_hms(anc_no_ts, fallback_t0_x=None, x_unit="epoch_ms") is None
    assert _resolve_anchor_wall_hms(anc_no_ts, fallback_t0_x=t0_ms, x_unit="epoch_ms") == "01:33:52"
    assert _resolve_anchor_wall_hms(anc_no_ts, fallback_t0_x=t0_ms, x_unit="slot") is None


def test_v71_defect2_all_anchor_chart_emitters_cases_a_b_c(tmp_path: Path) -> None:
    """Defect 2: Test _emit_anchor_chart, _emit_multi_series_anchor_chart,
    _query_and_emit_bfgain_streams_chart, and _query_and_emit_resource_metric_chart across:
    (a) changepoint_wall_hms=None, changepoint_ts_ms=<valid epoch_ms> (backfill UTC HH:MM:SS,
        single (t0=HH:MM:SS) in title, zero double t0= in brief_highlights);
    (b) changepoint_wall_hms=None, changepoint_ts_ms=None (omits (t0=...), zero literal
        t0=t0 or 't0 t0', no midpoint fabrication);
    (c) NO_SIGNIFICANT_MUTATION keeps changepoint_wall_hms=None and mark_lines=[]."""
    header = [
        "uwDate",
        "uwTime",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "resourceId",
        "usrRsrp",
        "preSinr",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
    ]
    # 20 seconds: 01:33:42 .. 01:34:01, changepoint at 01:33:52 (idx >= 10)
    rows: list[list[Any]] = []
    for sec_i in range(20):
        t_dt = dt.datetime(2026, 3, 25, 1, 33, 42, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=sec_i)
        hms = t_dt.strftime("%H:%M:%S")
        sfn = (300 + sec_i * 10) % 1024
        for rid in (0, 1):
            is_anom = sec_i >= 10
            bf0 = 1.41 if is_anom else 8.62
            rsrp = (-98.0 if rid == 1 else -84.0) - (6.0 if is_anom and rid == 0 else 0.0)
            rows.append(
                [
                    "2026-03-25",
                    hms,
                    101,
                    1,
                    10001,
                    sfn,
                    rid,
                    0,
                    12,
                    rid,
                    rsrp,
                    15.0,
                    bf0,
                    8.5,
                    8.4,
                    8.6,
                ]
            )
    rt, ds_id = _ingest_l1(tmp_path, "v71_d2_bfgain_res", header, rows)
    t0_ms = int(dt.datetime(2026, 3, 25, 1, 33, 52, tzinfo=dt.timezone.utc).timestamp() * 1000)
    t_start_ms = int(dt.datetime(2026, 3, 25, 1, 33, 42, tzinfo=dt.timezone.utc).timestamp() * 1000)
    t_end_ms = int(dt.datetime(2026, 3, 25, 1, 34, 1, tzinfo=dt.timezone.utc).timestamp() * 1000)

    def _load_spec(art: ToolArtifact) -> ChartSpec:
        assert art.chart_spec_path is not None
        raw = json.loads(Path(art.chart_spec_path).read_text(encoding="utf-8"))
        return ChartSpec.model_validate(raw)

    def _assert_no_bad_t0(art: ToolArtifact, spec: ChartSpec) -> None:
        for text in (spec.title, art.brief_highlights, spec.subtitle):
            assert "t0=t0" not in text.lower(), f"Literal t0=t0 leaked in {text!r}"
            assert "t0 t0" not in text.lower(), f"Literal 't0 t0' leaked in {text!r}"
        for ml in spec.mark_lines:
            assert "t0=t0" not in ml.label.lower()
            assert "t0 t0" not in ml.label.lower()
        # No double t0= in brief_highlights
        assert len(re.findall(r"t0\s*=", art.brief_highlights, re.IGNORECASE)) <= 1, (
            f"Duplicate t0= in brief_highlights: {art.brief_highlights!r}"
        )

    # Raw ContrastAnchor WITHOUT calling _backfill_anchor_wall_hms to verify emitters handle it too
    anc_case_a = ContrastAnchor(
        anchor_id="anc_case_a",
        ref_ts_ms=(float(t_start_ms), float(t0_ms)),
        anom_ts_ms=(float(t0_ms), float(t_end_ms)),
        changepoint_ts_ms=float(t0_ms),
        changepoint_wall_hms=None,
        changepoint_sfn_slot=None,
        trigger_metric="instBfSinrGain[0]",
    )
    anc_case_b = ContrastAnchor(
        anchor_id="anc_case_b",
        ref_ts_ms=(float(t_start_ms), float(t0_ms)),
        anom_ts_ms=(float(t0_ms), float(t_end_ms)),
        changepoint_ts_ms=None,
        changepoint_wall_hms=None,
        changepoint_sfn_slot=None,
        trigger_metric="instBfSinrGain[0]",
    )

    with open_session_duckdb(rt.db, dataset_ids=[ds_id]) as (con, _meta):
        col_types = {
            r[0]: str(r[1])
            for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()
        }

        # --- Case (a): changepoint_wall_hms=None, changepoint_ts_ms=<valid epoch_ms> ---
        xs_ts = [float(t_start_ms + i * 1000) for i in range(20)]
        ys_val = [8.6 if i < 10 else 1.4 for i in range(20)]
        a_single = _emit_anchor_chart(
            rt,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            metric_name="instBfSinrGain[0]",
            unit="dB",
            xs_wall=[],
            xs_ts_ms=xs_ts,
            ys=ys_val,
            anchor=anc_case_a,
            digest="case_a_single",
        )
        assert a_single is not None
        spec_a_single = _load_spec(a_single)
        _assert_no_bad_t0(a_single, spec_a_single)
        assert "（t0=01:33:52）" in spec_a_single.title
        assert a_single.summary_dict["changepoint_wall_hms"] == "01:33:52"
        assert spec_a_single.mark_lines and "01:33:52" in spec_a_single.mark_lines[0].label

        a_multi = _emit_multi_series_anchor_chart(
            rt,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            op_tag="test_multi_a",
            title="多流对比时序图（t0=01:33:52）",
            y_axis_name="赋形增益",
            unit="dB",
            series_entries=[
                ("s0", "流 0", xs_ts, ys_val),
                ("s1", "流 1", xs_ts, [8.5] * 20),
            ],
            anchor=anc_case_a,
            digest="case_a_multi",
            metrics=["instBfSinrGain[0]", "instBfSinrGain[1]"],
            x_unit="epoch_ms",
        )
        assert a_multi is not None
        spec_a_multi = _load_spec(a_multi)
        _assert_no_bad_t0(a_multi, spec_a_multi)
        assert spec_a_multi.title.count("t0=01:33:52") == 1
        assert a_multi.brief_highlights.count("t0=") == 1
        assert a_multi.summary_dict["changepoint_wall_hms"] == "01:33:52"

        a_bf = _query_and_emit_bfgain_streams_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=col_types,
            where_sql="TRUE",
            anchor=anc_case_a,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            digest="case_a_bf",
            op_tag="decompose_bfgain_streams",
        )
        assert a_bf is not None
        spec_a_bf = _load_spec(a_bf)
        _assert_no_bad_t0(a_bf, spec_a_bf)
        assert "（t0=01:33:52）" in spec_a_bf.title
        assert a_bf.summary_dict["changepoint_wall_hms"] == "01:33:52"

        a_res = _query_and_emit_resource_metric_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=col_types,
            metric_col="usrRsrp",
            where_sql="TRUE",
            anchor=anc_case_a,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            digest="case_a_res",
            op_tag="decompose_resource_metric",
        )
        assert a_res is not None
        spec_a_res = _load_spec(a_res)
        _assert_no_bad_t0(a_res, spec_a_res)
        assert "（t0=01:33:52）" in spec_a_res.title
        assert a_res.summary_dict["changepoint_wall_hms"] == "01:33:52"

        # --- Case (b): changepoint_wall_hms=None, changepoint_ts_ms=None ---
        # Also pass synthetic "#i" xs_wall to _emit_anchor_chart to ensure it is NOT leaked!
        b_single = _emit_anchor_chart(
            rt,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            metric_name="instBfSinrGain[0]",
            unit="dB",
            xs_wall=[f"#{i}" for i in range(20)],
            xs_ts_ms=xs_ts,
            ys=ys_val,
            anchor=anc_case_b,
            digest="case_b_single",
        )
        assert b_single is not None
        spec_b_single = _load_spec(b_single)
        _assert_no_bad_t0(b_single, spec_b_single)
        assert "（t0=" not in spec_b_single.title
        assert "#10" not in spec_b_single.title
        assert b_single.summary_dict["changepoint_wall_hms"] is None
        assert spec_b_single.mark_lines and spec_b_single.mark_lines[0].label == "t0"

        # _emit_multi_series_anchor_chart with x_unit="epoch_ms" and changepoint_ts_ms=None,
        # fallback_t0_x=None MUST NOT fabricate midpoint wall clock!
        b_multi = _emit_multi_series_anchor_chart(
            rt,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            op_tag="test_multi_b",
            title="多流对比时序图",
            y_axis_name="赋形增益",
            unit="dB",
            series_entries=[
                ("s0", "流 0", xs_ts, ys_val),
                ("s1", "流 1", xs_ts, [8.5] * 20),
            ],
            anchor=anc_case_b,
            digest="case_b_multi",
            metrics=["instBfSinrGain[0]", "instBfSinrGain[1]"],
            x_unit="epoch_ms",
            fallback_t0_x=None,
        )
        assert b_multi is not None
        spec_b_multi = _load_spec(b_multi)
        _assert_no_bad_t0(b_multi, spec_b_multi)
        assert "（t0=" not in spec_b_multi.title
        assert "t0=" not in b_multi.brief_highlights
        assert b_multi.summary_dict["changepoint_wall_hms"] is None
        assert spec_b_multi.mark_lines and spec_b_multi.mark_lines[0].label == "t0"

        b_bf = _query_and_emit_bfgain_streams_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=col_types,
            where_sql="TRUE",
            anchor=anc_case_b,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            digest="case_b_bf",
            op_tag="decompose_bfgain_streams",
            fallback_t0_x=None,
        )
        assert b_bf is not None
        spec_b_bf = _load_spec(b_bf)
        _assert_no_bad_t0(b_bf, spec_b_bf)
        assert "（t0=" not in spec_b_bf.title
        assert b_bf.summary_dict["changepoint_wall_hms"] is None
        assert spec_b_bf.mark_lines and spec_b_bf.mark_lines[0].label == "t0"

        b_res = _query_and_emit_resource_metric_chart(
            rt,
            con,
            view="v_l1_srs_valid",
            col_types=col_types,
            metric_col="usrRsrp",
            where_sql="TRUE",
            anchor=anc_case_b,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            digest="case_b_res",
            op_tag="decompose_resource_metric",
            fallback_t0_x=None,
        )
        assert b_res is not None
        spec_b_res = _load_spec(b_res)
        _assert_no_bad_t0(b_res, spec_b_res)
        assert "（t0=" not in spec_b_res.title
        assert b_res.summary_dict["changepoint_wall_hms"] is None
        assert spec_b_res.mark_lines and spec_b_res.mark_lines[0].label == "t0"

        # --- Case (c): NO_SIGNIFICANT_MUTATION keeps changepoint_wall_hms=None & mark_lines=[] ---
        anc_flat = ContrastAnchor(
            anchor_id="anc_flat_c",
            ref_ts_ms=(float(t_start_ms), float(t_end_ms)),
            anom_ts_ms=(float(t_start_ms), float(t_end_ms)),
            changepoint_ts_ms=None,
            changepoint_wall_hms=None,
            changepoint_sfn_slot=None,
            trigger_metric="instBfSinrGain[2]",
        )
        c_flat_direct = _emit_anchor_chart(
            rt,
            dataset_ids=[ds_id],
            mounts=None,
            scope=None,
            metric_name="instBfSinrGain[2]",
            unit="dB",
            xs_wall=[],
            xs_ts_ms=xs_ts,
            ys=[8.4] * 20,
            anchor=anc_flat,
            digest="case_c_flat",
            no_mutation=True,
            delta_val=0.0,
            diff_unit="dB",
        )
        assert c_flat_direct is not None
        spec_c_flat = _load_spec(c_flat_direct)
        assert c_flat_direct.summary_dict["changepoint_wall_hms"] is None
        assert spec_c_flat.mark_lines == []

        # Full exec_anchor_anomaly_window on genuinely flat dataset (S0-Neg style)
        flat_rows = [
            [
                "2026-03-25",
                (dt.datetime(2026, 3, 25, 1, 33, 42, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=sec_i)).strftime("%H:%M:%S"),
                101,
                1,
                10001,
                (300 + sec_i * 10) % 1024,
                rid,
                0,
                12,
                rid,
                -85.0,
                15.0,
                8.4,
                8.4,
                8.4,
                8.4,
            ]
            for sec_i in range(20)
            for rid in (0, 1)
        ]
        _, flat_ds_id = _ingest_l1(tmp_path, "v71_d2_flat_neg", header, flat_rows, rt=rt)
        c_probe = exec_anchor_anomaly_window(
            rt,
            dataset_ids=[flat_ds_id],
            params={"view": "v_l1_srs_valid", "metric_col": "instBfSinrGain[2]"},
            mounts=None,
            scope=None,
            qfp="qfp_case_c_probe",
            digest="case_c_probe",
            t0=time.perf_counter(),
        )
        assert c_probe.summary_dict["mutation_regime"] == "NO_SIGNIFICANT_MUTATION"
        assert c_probe.summary_dict["anchor"]["changepoint_wall_hms"] is None
        assert c_probe.summary_dict["anchor"]["changepoint_ts_ms"] is None
        child_ids = c_probe.summary_dict.get("child_chart_artifact_ids") or []
        assert len(child_ids) == 1
        child_art = rt.load_artifact(child_ids[0])
        assert child_art is not None
        child_spec = _load_spec(child_art)
        assert child_spec.mark_lines == []
        assert child_art.summary_dict["changepoint_wall_hms"] is None


# ---------------------------------------------------------------------------
# Suggestion 2: scs_khz parameterization in build_custom_chart_spec & run_emit_chart
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scs_khz, slots_per_subframe, slots_per_frame",
    [
        (15, 1, 10),
        (30, 2, 20),
        (60, 4, 40),
    ],
)
def test_v71_suggestion2_build_custom_chart_spec_scs_khz_and_roundtrip(
    scs_khz: int, slots_per_subframe: int, slots_per_frame: int
) -> None:
    """Suggestion 2: build_custom_chart_spec computes fallback slot_num using scs_khz
    (sfn*10 + subFrm*1 + slotId for 15kHz; sfn*40 + subFrm*4 + slotId for 60kHz) when
    radio_slot is absent, and preserves scs_khz through ChartSpec.model_validate."""
    base_ms = int(dt.datetime(2026, 3, 25, 10, 11, 21, tzinfo=dt.timezone.utc).timestamp() * 1000)
    samples = [
        # (frmNum, subFrmNum, slotId, ueSymPos, y_val)
        (100, 0, 0, 12, -82.0),
        (100, 3, 0 if scs_khz == 15 else 1, 13, -83.5),
        (105, 7, 0 if scs_khz == 15 else (3 if scs_khz == 60 else 1), 12, -81.0),
        (1024 + 5, 2, 0 if scs_khz == 15 else 2 % slots_per_subframe, 13, -84.0),
    ]
    rows = [
        {
            "ts_epoch_ms": base_ms + idx * 10,
            "frmNum": frm,
            "subFrmNum": sf,
            "slotId": sid,
            "ueSymPos": sym,
            "usrRsrp": y,
        }
        for idx, (frm, sf, sid, sym, y) in enumerate(samples)
    ]

    spec_dict = build_custom_chart_spec(
        rows=rows,
        chart_type="scatter",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        title=f"SCS {scs_khz}kHz Fallback Slot Test",
        scs_khz=scs_khz,
    )

    # Top-level and meta both expose scs_khz
    assert spec_dict["scs_khz"] == scs_khz
    assert spec_dict["children_breakdown"]["meta"]["scs_khz"] == scs_khz

    # Round-trip through ChartSpec.model_validate preserves scs_khz (not silently reset to 30!)
    validated = ChartSpec.model_validate(spec_dict)
    assert validated.scs_khz == scs_khz

    # Exact slot_num verification on every encoded point [ts_ms, y, slot_num, sym]
    pts = spec_dict["echarts_option"]["series"][0]["data"]
    assert len(pts) == len(samples)
    for pt, (frm, sf, sid, sym, _y) in zip(pts, samples):
        expected_slot = float((frm % 1024) * slots_per_frame + sf * slots_per_subframe + sid)
        assert pt[2] == expected_slot, (
            f"scs={scs_khz}: expected slot_num={expected_slot}, got {pt[2]}"
        )
        assert pt[3] == sym


def test_v71_suggestion2_run_emit_chart_scs_khz_priority_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Suggestion 2: run_emit_chart resolves scs_khz with strict priority:
    explicit scs_khz -> rows[:20] scs_khz -> rt.db.get_dataset(ds).scs_khz -> default 30."""
    header = [
        "uwDate",
        "uwTime",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "usrRsrp",
    ]
    rows_csv = [
        ["2026-03-25", "10:11:21", 101, 1, 10001, 100, 3, 1, 12, -82.0],
        ["2026-03-25", "10:11:21", 101, 1, 10001, 100, 4, 0, 13, -83.0],
        ["2026-03-25", "10:11:21", 101, 1, 10001, 101, 2, 1, 12, -81.5],
    ]
    rt, ds_id = _ingest_l1(tmp_path, "v71_s2_emit", header, rows_csv)
    base_ms = int(dt.datetime(2026, 3, 25, 10, 11, 21, tzinfo=dt.timezone.utc).timestamp() * 1000)

    def _make_source_art(seed: str, sample_rows: list[dict[str, Any]]) -> ToolArtifact:
        return rt.register_artifact(
            tool_name="run_safe_sql",
            op="sandbox_sql",
            evidence_type=EvidenceType.SQL_EXPLORATION,
            grain=DrillLevel.RECORD,
            coverage_status="complete",
            query_fingerprint=f"qfp_src_{seed}",
            semantic_fingerprint=f"sfp_src_{seed}",
            row_count=len(sample_rows),
            brief_highlights="source rows",
            summary_dict={"rows": sample_rows},
            chart_spec=None,
            latency_ms=1.0,
        )

    def _load_validated_spec(art: ToolArtifact) -> ChartSpec:
        assert art.chart_spec_path is not None
        return ChartSpec.model_validate(
            json.loads(Path(art.chart_spec_path).read_text(encoding="utf-8"))
        )

    rows_with_15 = [
        {"ts_epoch_ms": base_ms + 0, "frmNum": 100, "subFrmNum": 3, "slotId": 0, "usrRsrp": -82.0, "scs_khz": 15},
        {"ts_epoch_ms": base_ms + 10, "frmNum": 100, "subFrmNum": 4, "slotId": 0, "usrRsrp": -83.0, "scs_khz": 15},
    ]
    rows_no_scs = [
        {"ts_epoch_ms": base_ms + 0, "frmNum": 100, "subFrmNum": 3, "slotId": 1, "usrRsrp": -82.0},
        {"ts_epoch_ms": base_ms + 10, "frmNum": 100, "subFrmNum": 4, "slotId": 2, "usrRsrp": -83.0},
    ]

    src_15 = _make_source_art("with15", rows_with_15)
    src_plain = _make_source_art("plain", rows_no_scs)

    # 1) Explicit scs_khz=60 beats row scs_khz=15 and dataset scs_khz=30
    art_explicit = run_emit_chart(
        rt,
        dataset_ids=[ds_id],
        chart_type="scatter",
        title="Explicit 60kHz",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        source_artifact_id=src_15.artifact_id,
        prior_artifacts=[src_15],
        scs_khz=60,
    )
    spec_explicit = _load_validated_spec(art_explicit)
    assert spec_explicit.scs_khz == 60
    assert spec_explicit.children_breakdown["echarts_option"]["series"][0]["data"][0][2] == float(
        100 * 40 + 3 * 4 + 0
    )

    # 2) Row scs_khz=15 beats dataset scs_khz=30 when explicit scs_khz is None
    art_from_row = run_emit_chart(
        rt,
        dataset_ids=[ds_id],
        chart_type="scatter",
        title="Row 15kHz",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        source_artifact_id=src_15.artifact_id,
        prior_artifacts=[src_15],
    )
    spec_from_row = _load_validated_spec(art_from_row)
    assert spec_from_row.scs_khz == 15
    assert spec_from_row.children_breakdown["echarts_option"]["series"][0]["data"][0][2] == float(
        100 * 10 + 3 * 1 + 0
    )

    # 3) Dataset metadata scs_khz=60 used when neither explicit nor row scs_khz is present
    orig_get_dataset = rt.db.get_dataset

    def _mock_get_dataset_60(did: str) -> Any:
        ds = orig_get_dataset(did)
        if ds is not None:
            return ds.model_copy(update={"scs_khz": 60})
        return ds

    monkeypatch.setattr(rt.db, "get_dataset", _mock_get_dataset_60)
    art_from_ds = run_emit_chart(
        rt,
        dataset_ids=[ds_id],
        chart_type="scatter",
        title="Dataset 60kHz",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        source_artifact_id=src_plain.artifact_id,
        prior_artifacts=[src_plain],
    )
    spec_from_ds = _load_validated_spec(art_from_ds)
    assert spec_from_ds.scs_khz == 60
    assert spec_from_ds.children_breakdown["echarts_option"]["series"][0]["data"][0][2] == float(
        100 * 40 + 3 * 4 + 1
    )

    # 4) Fallback to 30 kHz when dataset lookup fails / has no scs_khz
    monkeypatch.setattr(rt.db, "get_dataset", lambda _did: None)
    art_default = run_emit_chart(
        rt,
        dataset_ids=[ds_id],
        chart_type="scatter",
        title="Default 30kHz",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        source_artifact_id=src_plain.artifact_id,
        prior_artifacts=[src_plain],
    )
    spec_default = _load_validated_spec(art_default)
    assert spec_default.scs_khz == 30
    assert spec_default.children_breakdown["echarts_option"]["series"][0]["data"][0][2] == float(
        100 * 20 + 3 * 2 + 1
    )
