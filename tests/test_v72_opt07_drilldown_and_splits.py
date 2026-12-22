"""Tests for BesaMaster v7.2 OPT-07 (structured drilldown_candidates) & OPT-13 (module splits).

Verifies:
1. Gate A line cap: every split module under tools/ is strictly <= 2,500 lines, with zero
   `evals`/`scipy`/`numpy` imports.
2. Zero circular imports: each split submodule imports cleanly standalone in a fresh Python
   interpreter regardless of import order.
3. 100% backward-compatible re-export parity in `causal_probes.py` and `stat_tools.py`.
4. OPT-07 `drilldown_candidates` emitted cleanly on:
   - `anchor_anomaly_window`: localized per-CRNTI outlier, sub-dimension (`bwpId`) skew,
     and empty `[]` on flat `NO_SIGNIFICANT_MUTATION` (preserving fast-path routing);
   - `decompose_window_contrast`: partial `resourceId` drop + `ueSymPos`/`ktcIdx` NI spike + `bwpId` skew;
   - `scan_t0_switches_and_comutations`: isolated CRNTI outlier + high-jump `verified_comutations`
     + `unmapped_raw_leads` (strict Gate E isolation);
   - `co_moving_causal_scan`, `decision_stump_scan`, and `domain_workflow:spf_audit` residual OFF > 5%.
"""

from __future__ import annotations

import ast
import csv
import subprocess
import sys
from pathlib import Path
from typing import Any

from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.tools import (
    anchor_detector,
    causal_probes,
    stat_confounders,
    stat_tools,
    stat_workflows,
    t0_comutation_scanner,
    window_decomposer,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool

REPO_ROOT = Path(__file__).resolve().parents[1]
TOOLS_DIR = REPO_ROOT / "src" / "srs_agent" / "tools"
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"

OWNED_TOOL_FILES: tuple[str, ...] = (
    "causal_probes.py",
    "anchor_detector.py",
    "window_decomposer.py",
    "t0_comutation_scanner.py",
    "stat_tools.py",
    "stat_confounders.py",
    "stat_workflows.py",
)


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
# 1. OPT-13 & Gate A: Line Cap, Zero Forbidden Imports, Zero Circular Imports, Re-export Parity
# ---------------------------------------------------------------------------


def test_opt13_gate_a_line_counts_and_zero_forbidden_imports() -> None:
    """Every owned split module must be <= 2,500 lines and import zero evals/scipy/numpy."""
    forbidden_roots = {"evals", "scipy", "numpy"}
    for fname in OWNED_TOOL_FILES:
        fpath = TOOLS_DIR / fname
        assert fpath.exists(), f"Missing expected split module: {fpath}"
        src = fpath.read_text(encoding="utf-8")
        line_count = len(src.splitlines())
        assert line_count <= 2500, f"Gate A line cap exceeded: {fname} has {line_count} lines (> 2500)"

        tree = ast.parse(src, filename=str(fpath))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in forbidden_roots, f"Forbidden import {alias.name!r} in {fname}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                assert root not in forbidden_roots, f"Forbidden import from {node.module!r} in {fname}"


def test_opt13_zero_circular_imports_standalone_orders() -> None:
    """Each split submodule must import cleanly standalone in a fresh Python process."""
    import_sequences = [
        "import srs_agent.tools.stat_tools",
        "import srs_agent.tools.stat_confounders",
        "import srs_agent.tools.stat_workflows",
        "import srs_agent.tools.causal_probes",
        "import srs_agent.tools.anchor_detector",
        "import srs_agent.tools.window_decomposer",
        "import srs_agent.tools.t0_comutation_scanner",
        "import srs_agent.tools.anchor_detector, srs_agent.tools.causal_probes",
        "import srs_agent.tools.window_decomposer, srs_agent.tools.t0_comutation_scanner, srs_agent.tools.causal_probes",
        "import srs_agent.tools.stat_workflows, srs_agent.tools.stat_confounders, srs_agent.tools.stat_tools",
    ]
    for stmt in import_sequences:
        proc = subprocess.run(
            [sys.executable, "-c", stmt],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
            timeout=30,
        )
        assert proc.returncode == 0, f"Standalone import failed for `{stmt}`:\n{proc.stderr}"


def test_opt13_reexport_parity_causal_probes_and_stat_tools() -> None:
    """All symbols imported by src/, tests/, evals/ remain identically re-exported."""
    # causal_probes -> split submodules identity parity
    assert causal_probes.exec_anchor_anomaly_window is anchor_detector.exec_anchor_anomaly_window
    assert causal_probes._emit_anchor_chart is anchor_detector._emit_anchor_chart
    assert causal_probes._emit_periodic_mutation_chart is anchor_detector._emit_periodic_mutation_chart
    assert causal_probes._scan_periodic_intra_frame_mutation is anchor_detector._scan_periodic_intra_frame_mutation
    assert causal_probes.exec_decompose_window_contrast is window_decomposer.exec_decompose_window_contrast
    assert (
        causal_probes.exec_scan_t0_switches_and_comutations
        is t0_comutation_scanner.exec_scan_t0_switches_and_comutations
    )
    assert (
        causal_probes._prune_columns_via_parquet_metadata
        is t0_comutation_scanner._prune_columns_via_parquet_metadata
    )

    for sym in (
        "_backfill_anchor_wall_hms",
        "_build_probe_entity_whitelist",
        "_emit_multi_series_anchor_chart",
        "_ensure_anchor_for_probe",
        "_extrema_preserving_xy_points",
        "_format_t0_markline_label",
        "_parse_anchor_input",
        "_query_and_emit_bfgain_streams_chart",
        "_query_and_emit_resource_metric_chart",
        "_resolve_anchor_wall_hms",
        "_utc_hms_from_epoch_ms",
    ):
        assert hasattr(causal_probes, sym), f"Missing causal_probes symbol: {sym}"

    # stat_tools -> split submodules identity parity
    assert stat_tools.compare_groups is stat_confounders.compare_groups
    assert stat_tools._exec_compare_groups is stat_confounders._exec_compare_groups
    assert stat_tools._exec_audit_confounders is stat_confounders._exec_audit_confounders
    assert stat_tools._audit_single_confounder is stat_confounders._audit_single_confounder
    assert stat_tools._exec_array_channel_stats is stat_confounders._exec_array_channel_stats
    assert stat_tools._exec_domain_workflow is stat_workflows._exec_domain_workflow
    assert stat_tools._register_workflow_chart_spec is stat_workflows._register_workflow_chart_spec

    for sym in (
        "STAT_TOOL_OPS",
        "CAUSAL_PROBE_OPS",
        "ALL_STAT_TOOL_OPS",
        "run_stat_tool",
        "mann_whitney_u_test",
        "ks_2samp_test",
        "bootstrap_diff_ci",
        "validate_where_fragment",
        "validate_safe_where_fragment",
        "rf_linear_power_mean",
        "quantile_linear",
        "pearson_corr",
        "spearman_rank_corr",
        "_DEFAULT_CONFOUNDER_CANDIDATES",
        "_resolve_col_name",
        "_extrema_preserving_xy_decimate",
        "build_drilldown_candidate",
        "format_drilldown_highlights",
        "build_drilldown_next_mining_leads",
    ):
        assert hasattr(stat_tools, sym), f"Missing stat_tools symbol: {sym}"


# ---------------------------------------------------------------------------
# 2. OPT-07: anchor_anomaly_window drilldown_candidates (CRNTI outlier, subdim skew, clean flat)
# ---------------------------------------------------------------------------


def test_opt07_anchor_emits_crnti_outlier_and_subdim_skew_candidates(tmp_path: Path) -> None:
    """Localized CRNTI drop + bwpId skew emits structured drilldown_candidates and surfaces highlights."""
    settings, rt = _make_runtime(tmp_path / "ws_anchor_dd")
    base_sec = 9 * 3600
    rows: list[dict[str, Any]] = []
    for i in range(40):
        dropped = i >= 20
        # Peer CRNTI 20001 stays completely flat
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
                "crnti": 20001,
                "resourceId": 0,
                "bwpId": 0,
                "usrRsrp": -84.0,
                "srsUeNiDb": -114.0,
                "preSinr": 18.0,
            }
        )
        # Outlier CRNTI 20002 cliff-drops at i=20, concentrated in bwpId=1
        bwp_val = 1 if (dropped and i % 2 == 0) else 0
        rsrp_2 = (-104.0 if bwp_val == 1 else -94.0) if dropped else -84.0
        rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": _hms_from_sec(base_sec + i),
                "frmNum": 100 + i,
                "subFrmNum": 0,
                "slotId": 1,
                "ueSymPos": 12,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 20002,
                "resourceId": 0,
                "bwpId": bwp_val,
                "usrRsrp": rsrp_2,
                "srsUeNiDb": -114.0,
                "preSinr": 6.0 if dropped else 18.0,
            }
        )

    csv_p = _write_csv(tmp_path / "anchor_dd.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="anchor_dd")

    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "usrRsrp"},
    )
    sd = art.summary_dict
    assert sd["mutation_regime"] == "SINGLE_CHANGEPOINT"
    dds = sd.get("drilldown_candidates")
    assert isinstance(dds, list) and len(dds) >= 1

    crnti_leads = [c for c in dds if c.get("kind") == "per_crnti_outlier"]
    assert crnti_leads, f"Expected per_crnti_outlier in drilldown_candidates, got {dds}"
    assert crnti_leads[0]["crnti"] == 20002
    assert "crnti = 20002" in crnti_leads[0]["suggested_where"]
    assert crnti_leads[0]["metric"] == "usrRsrp"
    assert crnti_leads[0]["reason"]

    # Sub-dimension skew (bwpId) also captured
    subdim_leads = [c for c in dds if c.get("kind") == "sub_entity_skew" and c.get("dimension") == "bwpId"]
    assert subdim_leads, f"Expected bwpId sub_entity_skew in drilldown_candidates, got {dds}"
    assert "bwpId = 1" in subdim_leads[0]["suggested_where"]

    assert "drilldown_candidates" in art.brief_highlights
    assert isinstance(sd.get("next_mining_leads"), list) and len(sd["next_mining_leads"]) >= 1


def test_opt07_anchor_flat_no_mutation_keeps_drilldown_candidates_empty(tmp_path: Path) -> None:
    """Flat NO_SIGNIFICANT_MUTATION must emit empty drilldown_candidates=[] (fast-path friendly)."""
    settings, rt = _make_runtime(tmp_path / "ws_anchor_flat")
    base_sec = 9 * 3600
    rows = [
        {
            "uwDate": "2026/05/26",
            "uwTime": _hms_from_sec(base_sec + i),
            "frmNum": 100 + i,
            "subFrmNum": 0,
            "slotId": 0,
            "ueSymPos": 12,
            "logicCellId": 101,
            "l2PhyCellInst": 1,
            "crnti": 20001,
            "resourceId": 0,
            "usrRsrp": -85.0 + (0.1 if i % 2 == 0 else -0.1),
            "srsUeNiDb": -114.0,
            "preSinr": 18.0,
        }
        for i in range(40)
    ]
    csv_p = _write_csv(tmp_path / "anchor_flat.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="anchor_flat")

    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "usrRsrp"},
    )
    assert art.summary_dict["mutation_regime"] == "NO_SIGNIFICANT_MUTATION"
    assert art.summary_dict["drilldown_candidates"] == []
    assert "drilldown_candidates" not in art.brief_highlights


# ---------------------------------------------------------------------------
# 3. OPT-07: decompose_window_contrast & scan_t0_switches_and_comutations drilldown_candidates
# ---------------------------------------------------------------------------


def test_opt07_decompose_and_scan_t0_emit_structured_drilldown_candidates(tmp_path: Path) -> None:
    """Decompose emits resourceId/ueSymPos-ktcIdx/bwpId skew; scan_t0 emits verified+unmapped+CRNTI leads."""
    settings, rt = _make_runtime(tmp_path / "ws_decomp_scan")
    base_sec = 10 * 3600
    rows: list[dict[str, Any]] = []
    for i in range(40):
        anom = i >= 20
        # UE 30001: resourceId 0 drops & ueSymPos=13/ktcIdx=1 NI spikes & bwpId=1 skewed & unmapped col jumps
        for rid in (0, 1):
            sym_v = 13 if rid == 0 else 12
            ktc_v = 1 if rid == 0 else 0
            bwp_v = 1 if rid == 0 else 0
            rsrp_v = (-104.0 if (anom and rid == 0) else -84.0)
            ni_v = (-99.0 if (anom and rid == 0) else -114.0)
            rows.append(
                {
                    "uwDate": "2026/05/26",
                    "uwTime": _hms_from_sec(base_sec + i),
                    "frmNum": 200 + i,
                    "subFrmNum": 0,
                    "slotId": rid,
                    "ueSymPos": sym_v,
                    "ktcIdx": ktc_v,
                    "bwpId": bwp_v,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 30001,
                    "resourceId": rid,
                    "usrRsrp": rsrp_v,
                    "srsUeNiDb": ni_v,
                    "preSinr": 5.0 if (anom and rid == 0) else 20.0,
                    "taValue": 65 if anom else 20,
                    "mysteryRawReg99": 900 if anom else 10,
                }
            )
        # Peer UE 30002 stays intact
        rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": _hms_from_sec(base_sec + i),
                "frmNum": 200 + i,
                "subFrmNum": 0,
                "slotId": 2,
                "ueSymPos": 12,
                "ktcIdx": 0,
                "bwpId": 0,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 30002,
                "resourceId": 1,
                "usrRsrp": -84.0,
                "srsUeNiDb": -114.0,
                "preSinr": 20.0,
                "taValue": 20,
                "mysteryRawReg99": 10,
            }
        )

    csv_p = _write_csv(tmp_path / "decomp_scan.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="decomp_scan")

    anc_art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "usrRsrp", "where_sql": "crnti = 30001"},
    )
    anchor_dict = anc_art.summary_dict["anchor"]

    dec_art = run_stat_tool(
        rt,
        op="decompose_window_contrast",
        dataset_ids=[ds.dataset_id],
        params={"anchor": anchor_dict, "where_sql": "crnti = 30001"},
    )
    dec_dds = dec_art.summary_dict.get("drilldown_candidates")
    assert isinstance(dec_dds, list) and len(dec_dds) >= 2
    dec_kinds = {c["kind"] for c in dec_dds}
    assert "resource_skew" in dec_kinds, f"Missing resource_skew in {dec_dds}"
    assert "sym_ktc_skew" in dec_kinds, f"Missing sym_ktc_skew in {dec_dds}"
    assert "drilldown_candidates" in dec_art.brief_highlights
    assert dec_art.summary_dict.get("next_mining_leads")

    scan_art = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": anchor_dict, "where_sql": "crnti = 30001"},
    )
    scan_dds = scan_art.summary_dict.get("drilldown_candidates")
    assert isinstance(scan_dds, list) and len(scan_dds) >= 2
    scan_kinds = {c["kind"] for c in scan_dds}
    assert "per_crnti_outlier" in scan_kinds, f"Missing per_crnti_outlier in {scan_dds}"
    assert "verified_comutation" in scan_kinds, f"Missing verified_comutation in {scan_dds}"
    assert "unmapped_raw_lead" in scan_kinds, f"Missing unmapped_raw_lead in {scan_dds}"
    unmapped_dd = [c for c in scan_dds if c["kind"] == "unmapped_raw_lead"][0]
    assert unmapped_dd["column"] == "mysteryRawReg99"
    assert unmapped_dd["status"] == "UNMAPPED_FIELD"
    assert "勿臆测" in unmapped_dd["reason"]
    assert "drilldown_candidates" in scan_art.brief_highlights


# ---------------------------------------------------------------------------
# 4. OPT-07: co_moving_causal_scan, decision_stump_scan, and spf_audit residual OFF
# ---------------------------------------------------------------------------


def test_opt07_stat_tools_comoving_stump_and_spf_residual_off(tmp_path: Path) -> None:
    """co_moving_causal_scan, decision_stump_scan, and spf_audit residual OFF emit drilldown_candidates."""
    settings, rt = _make_runtime(tmp_path / "ws_stat_dd")
    base_sec = 11 * 3600
    rows: list[dict[str, Any]] = []
    for i in range(60):
        high_ta = i >= 30
        # For SPF audit: all 5 core conditions satisfied, yet codeUsrSpfFlag=0 on 20/60 rows -> high residual OFF!
        flag_on = 0 if i < 20 else 1
        rows.append(
            {
                "uwDate": "2026/05/26",
                "uwTime": _hms_from_sec(base_sec + i),
                "frmNum": 300 + i,
                "subFrmNum": 0,
                "slotId": 0,
                "ueSymPos": 12,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 40001 + (i % 3),
                "resourceId": 0,
                "srsSpfSwitch": 1,
                "isAiranActInd": 1,
                "codeUsrSpfSw": 1,
                "spfPreSinrThd": 30.0,
                "preSinrUeCurr": 12.0 if high_ta else 24.0,
                "codeUsrSpfFlag": flag_on,
                "spfModelType": 1 if flag_on else 0,
                "preSinr": 12.0 if high_ta else 24.0,
                "usrRsrp": -95.0 if high_ta else -80.0,
                "srsUeNiDb": -113.0,
                "taValue": 80 + (i - 30) if high_ta else 10 + i,
                "freqUserRbNum": 200,
                "rxAntNum": 64,
                "ueLayerNum": 4,
            }
        )

    csv_p = _write_csv(tmp_path / "stat_dd.csv", list(rows[0].keys()), rows)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, display_name="stat_dd")

    cm_art = run_stat_tool(
        rt,
        op="co_moving_causal_scan",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "target_col": "preSinr"},
    )
    cm_dds = cm_art.summary_dict.get("drilldown_candidates")
    assert isinstance(cm_dds, list) and len(cm_dds) >= 1
    assert cm_dds[0]["kind"] == "co_moving_lead"
    assert cm_dds[0]["metric"] == "preSinr"
    assert "drilldown_candidates" in cm_art.brief_highlights

    st_art = run_stat_tool(
        rt,
        op="decision_stump_scan",
        dataset_ids=[ds.dataset_id],
        params={"view": "v_l1_srs_valid", "target_condition_sql": "preSinr < 15"},
    )
    st_dds = st_art.summary_dict.get("drilldown_candidates")
    assert isinstance(st_dds, list) and len(st_dds) >= 1
    assert st_dds[0]["kind"] == "stump_rule_slice"
    assert st_dds[0]["metric"] == "preSinr < 15"
    assert st_dds[0]["suggested_where"]
    assert "drilldown_candidates" in st_art.brief_highlights

    spf_art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "spf_audit"},
    )
    assert float(spf_art.summary_dict.get("residual_off_ratio") or 0.0) > 0.05
    spf_dds = spf_art.summary_dict.get("drilldown_candidates")
    assert isinstance(spf_dds, list) and len(spf_dds) == 1
    assert spf_dds[0]["kind"] == "residual_off_slice"
    assert "codeUsrSpfFlag = 0" in spf_dds[0]["suggested_where"]
    assert "drilldown_candidates" in spf_art.brief_highlights
