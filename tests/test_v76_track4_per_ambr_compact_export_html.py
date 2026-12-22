"""V-76 Track 4 Regression & Stress Tests:
1. Breakpoint 6: per-AMBR O(D) batched SQL (191 SQL -> ~13 SQL) & Tiered Claim Budget (K > 10, MAX_JOINT_CLAIMS = 1500)
2. Breakpoint 6: Compact summary.json serialization (exclude_defaults=True, lossless ToolArtifact round-trip, < 1.5 MB)
3. Breakpoint 6: export-html dark-theme axis/legend visibility in echarts_shared.js (zero own-key undefined, explicit light text colors)
"""

from __future__ import annotations

import ast
import csv
import json
import subprocess
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.joint_l1_l2 import (
    compute_l1_srs_batch_summary_and_series,
    compute_l1_srs_user_summary_and_series,
    extract_ambr_crnti_mapping,
    extract_l2_537_batch_series,
    extract_l2_537_user_series,
)
from srs_agent.schemas import SessionDatasetMount, ToolArtifact
from srs_agent.tools import joint_analysis
from srs_agent.tools.joint_analysis import (
    JOINT_PRIORITY_AMBR_TOP_N,
    MAX_JOINT_CLAIMS,
    run_joint_ambr_analysis,
)
from srs_agent.tools.registry import ToolRuntime

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"
SHARED_JS_PATH = REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "echarts_shared.js"


def _make_runtime(ws: Path) -> tuple[Any, ToolRuntime]:
    settings = load_settings(workspace_dir=ws, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    rt = ToolRuntime(settings)
    return settings, rt


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


def _hms_from_sec(sec: int) -> str:
    hh, rem = divmod(sec % 86400, 3600)
    mm, ss = divmod(rem, 60)
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


def _build_synthetic_k_ambr_dataset(
    tmp_path: Path,
    *,
    prefix: str,
    num_ambrs: int,
    rows_per_ambr: int,
    arm: str,
    anomaly_ambr_indices: set[int] | None = None,
) -> tuple[Path, Path]:
    """Generate realistic L1 SRS + L2 537 CSVs for K AMBRs with deterministic per-AMBR profiles."""
    anomaly_set = anomaly_ambr_indices or set()
    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []
    base_sec = 10 * 3600 if arm == "A" else 10 * 3600 + 600

    for idx in range(num_ambrs):
        ambr_val = f"{(idx + 1) * 100}M"
        crnti = (10000 if arm == "A" else 20000) + idx + 1
        is_anom = idx in anomaly_set
        for r_i in range(rows_per_ambr):
            sec = base_sec + r_i
            wt = _hms_from_sec(sec)
            frm = (idx * 2 + r_i) % 1024
            slot = (r_i * 2) % 20
            tti = idx * 1000 + r_i * 20

            # High-anomaly AMBRs get distinct BLER / interference / A-B spectral efficiency shift
            if arm == "A":
                ni_db = -95.0 if is_anom else -114.0
                sinr_db = 8.0 if is_anom else 16.0
                rsrp_db = -96.0 if is_anom else -86.0
                bf0 = 1.5 if is_anom else 3.2
                flag_v = 0
                tb_bytes = 600 if is_anom else 1200
                sch_err = "0x1" if (is_anom and r_i % 3 == 0) else "0x0"
                harq_nack = 1 if (is_anom and r_i % 3 == 0) else 0
                sch_rank = 1 if is_anom else 2
                mcs = 12 if is_anom else 18
            else:
                ni_db = -112.0 if is_anom else -114.2
                sinr_db = 18.0 if is_anom else 16.3
                rsrp_db = -87.0 if is_anom else -85.8
                bf0 = 4.8 if is_anom else 3.4
                flag_v = 1
                tb_bytes = 1800 if is_anom else 1240
                sch_err = "0x0"
                harq_nack = 0
                sch_rank = 3 if is_anom else 2
                mcs = 22 if is_anom else 18

            l1_rows.append(
                {
                    "uwDate": "2026/05/26",
                    "uwTime": wt,
                    "frmNum": frm,
                    "slotNum": slot,
                    "logicCellId": 101,
                    "crnti": crnti,
                    "bwpId": 1 if (is_anom and r_i == rows_per_ambr // 2) else 0,
                    "bwpReConfigFlag": 1 if (is_anom and r_i == rows_per_ambr // 2) else 0,
                    "resourceDtxStatus": 0,
                    "codeUsrSpfFlag": flag_v,
                    "usrRsrp": rsrp_db,
                    "preSinr": sinr_db,
                    "srsUeNiDb": ni_db,
                    "cheReliaRho[0]": 24000 if arm == "A" else 26500,
                    "cheReliaRho[1]": 22000 if arm == "A" else 24500,
                    "instBfSinrGain[0]": bf0,
                    "instBfSinrGain[1]": bf0 - 0.5,
                    "portFreqRsrpUser[0]": rsrp_db,
                    "portFreqRsrpUser[1]": rsrp_db - 0.5,
                    "portFreqRsrpUser[2]": rsrp_db - 1.0,
                    "portFreqRsrpUser[3]": rsrp_db - 1.5,
                }
            )
            l2_rows.append(
                {
                    "uwDate": "2026/05/26",
                    "uwTime": wt,
                    "tti": tti,
                    "frmNum": frm,
                    "logicCellId": 101,
                    "ambr": ambr_val,
                    "crnti": crnti,
                    "schErrCode": sch_err,
                    "schType": "DRB",
                    "tb0TbByteLength": tb_bytes,
                    "allocRbNum": 50,
                    "weightTypeDlsch": "SRS",
                    "suOrMuFlag": "SU",
                    "suRank": 3 if is_anom else 2,
                    "schRank": sch_rank,
                    "cw0SuMcs": mcs + 1,
                    "tb0SchMcs": mcs,
                    "harqNackFlag": harq_nack,
                }
            )

    l1_csv = _write_csv(tmp_path / f"{prefix}_l1.csv", list(l1_rows[0].keys()), l1_rows)
    l2_csv = _write_csv(tmp_path / f"{prefix}_l2.csv", list(l2_rows[0].keys()), l2_rows)
    return l1_csv, l2_csv


class _CountingDuckDBProxy:
    """Thin proxy around DuckDB connection to record every SQL query executed inside joint_analysis."""

    def __init__(self, real_con: Any) -> None:
        self._con = real_con
        self.queries: list[str] = []

    def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        self.queries.append(str(query))
        return self._con.execute(query, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._con, name)


# ---------------------------------------------------------------------------
# 1. 30-AMBR A/B Stress Test: O(D) Batched SQL, Tiered Claim Budget, Compact summary.json
# ---------------------------------------------------------------------------


def test_v76_track4_30_ambr_ab_batched_sql_tiered_claims_and_compact_summary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings, rt = _make_runtime(tmp_path / "ws_30ambr_ab")
    anomaly_indices = {2, 7, 14, 21, 28}  # 300M, 800M, 1500M, 2200M, 2900M
    l1_a, l2_a = _build_synthetic_k_ambr_dataset(
        tmp_path, prefix="a30", num_ambrs=30, rows_per_ambr=6, arm="A", anomaly_ambr_indices=anomaly_indices
    )
    l1_b, l2_b = _build_synthetic_k_ambr_dataset(
        tmp_path, prefix="b30", num_ambrs=30, rows_per_ambr=6, arm="B", anomaly_ambr_indices=anomaly_indices
    )

    ds_a, _ = ingest_dataset([str(l1_a)], settings=settings, db=rt.db, dataset_id="ds_30_a", display_name="Baseline_A")
    ds_b, _ = ingest_dataset([str(l1_b)], settings=settings, db=rt.db, dataset_id="ds_30_b", display_name="Feature_B")
    attach_l2_537_to_dataset([str(l2_a)], settings=settings, db=rt.db, dataset_id=ds_a.dataset_id)
    attach_l2_537_to_dataset([str(l2_b)], settings=settings, db=rt.db, dataset_id=ds_b.dataset_id)

    mounts = [
        SessionDatasetMount(session_id="s_30", dataset_id=ds_a.dataset_id, alias_in_session="ArmA", role_arm="A"),
        SessionDatasetMount(session_id="s_30", dataset_id=ds_b.dataset_id, alias_in_session="ArmB", role_arm="B"),
    ]

    executed_queries: list[str] = []
    real_open = open_session_duckdb

    @contextmanager
    def _counting_open(*args: Any, **kwargs: Any):
        with real_open(*args, **kwargs) as (con, meta):
            proxy = _CountingDuckDBProxy(con)
            try:
                yield proxy, meta
            finally:
                executed_queries.extend(proxy.queries)

    monkeypatch.setattr(joint_analysis, "open_session_duckdb", _counting_open)

    # Limit chart rendering to 4 AMBRs to keep test execution fast while still scanning all 30 AMBRs for KPIs/L1
    summary_art, chart_arts = run_joint_ambr_analysis(
        rt,
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        mounts=mounts,
        max_ambr_charts=4,
    )

    # 1) O(D) Batched SQL verification: <= 20 SQL queries (vs 191 SQL previously; ~13 SQL!)
    assert len(executed_queries) <= 20, f"Expected <= 20 SQL queries for 30-AMBR A/B, got {len(executed_queries)}"
    audit_queries = [q for q in executed_queries if "v_audit_rows" in q]
    assert len(audit_queries) == 1, f"Expected 1 global grouped v_audit_rows query, got {len(audit_queries)}"
    assert "GROUP BY dataset_id" in audit_queries[0].upper() or "GROUP BY dataset_id" in audit_queries[0]

    # Verify batched L2 series query only requested the 4 selected chart AMBRs (not all 30!)
    l2_series_queries = [q for q in executed_queries if "tti_ord" in q and "ambr_key" in q]
    assert len(l2_series_queries) == 2, f"Expected 1 batched L2 series query per dataset (2), got {len(l2_series_queries)}"
    for q in l2_series_queries:
        assert "'100M'" in q and "'400M'" in q
        assert "'3000M'" not in q, "Unselected AMBRs should not be scanned in batched L2 series query"

    # 2) Verify numerical parity between batched and single-AMBR L1/L2 functions
    with real_open(rt.db, dataset_ids=[ds_a.dataset_id]) as (con, meta):
        l1_cols = set(meta.get("l1_columns") or [])
        l2_cols = set(meta.get("l2_columns") or [])
        mapping_a = extract_ambr_crnti_mapping(con, ds_a.dataset_id, l2_cols)
        sample_ambrs = ["100M", "300M", "2900M"]
        batched_l1 = compute_l1_srs_batch_summary_and_series(
            con, ds_a.dataset_id, {k: mapping_a["ambrs"][k] for k in sample_ambrs}, l1_cols, audit_cnt=0
        )
        batched_l2 = extract_l2_537_batch_series(con, ds_a.dataset_id, sample_ambrs, l2_cols)
        for ak in sample_ambrs:
            single_l1 = compute_l1_srs_user_summary_and_series(
                con, ds_a.dataset_id, mapping_a["ambrs"][ak], l1_cols, audit_cnt=0
            )
            single_l2 = extract_l2_537_user_series(con, ds_a.dataset_id, ak, l2_cols)
            assert batched_l1[ak]["summary"] == single_l1["summary"], f"L1 summary mismatch on {ak}"
            assert batched_l1[ak]["series"] == single_l1["series"], f"L1 series mismatch on {ak}"
            assert batched_l2[ak] == single_l2, f"L2 series mismatch on {ak}"

    # 3) Tiered Claim Budget verification (K = 30 > 10, hard cap <= 1500)
    sd = summary_art.summary_dict
    assert sd["claim_budget_applied"] is True
    assert sd["ab_comparison"]["common_ambr_count"] == 30
    assert len(sd["datasets"][ds_a.dataset_id]["l2_kpis"]) == 30
    assert len(sd["datasets"][ds_b.dataset_id]["l2_kpis"]) == 30
    assert len(chart_arts) == 4 * 6  # 4 charted AMBRs * 6 A/B charts

    claims = summary_art.claimable_metrics
    assert len(claims) <= MAX_JOINT_CLAIMS, f"Total claims {len(claims)} exceeded MAX_JOINT_CLAIMS={MAX_JOINT_CLAIMS}"
    assert len(claims) > 500  # non-trivial coverage

    # All dataset-level & overlap-window claims preserved
    assert "$.ab_comparison.common_ambr_count" in claims
    for did in (ds_a.dataset_id, ds_b.dataset_id):
        assert f"$.datasets.{did}.overlap_window.duration_s" in claims
        assert f"$.datasets.{did}.overlap_window.overlap_ratio" in claims
        assert f"$.datasets.{did}.l1_full_range.duration_s" in claims
        assert f"$.datasets.{did}.l2_full_range.duration_s" in claims
        assert f"$.datasets.{did}.ambr_mapping.ambr_count" in claims
        assert f"$.datasets.{did}.l1_coverage_audit.total_ambr_count" in claims

    # Top-10 priority AMBRs must include all 5 injected high-anomaly AMBRs
    priority_ambrs = sd["priority_ambrs"]
    assert len(priority_ambrs) == JOINT_PRIORITY_AMBR_TOP_N
    expected_anoms = {f"{(i + 1) * 100}M" for i in anomaly_indices}
    assert expected_anoms.issubset(set(priority_ambrs)), (
        f"Expected anomaly AMBRs {expected_anoms} in top-10 priority {priority_ambrs}"
    )

    # Top-10 priority AMBRs get full per-AMBR metrics
    top0 = priority_ambrs[0]
    assert f"$.datasets.{ds_a.dataset_id}.l2_kpis.{top0}.spectral_efficiency" in claims
    assert f"$.datasets.{ds_a.dataset_id}.l2_kpis.{top0}.srs_weight_ratio_pct" in claims
    assert f"$.datasets.{ds_a.dataset_id}.l1_summary.{top0}.mean_cheReliaRho_0_norm" in claims
    assert f"$.ab_comparison.per_ambr.{top0}.l2_diffs.spectral_efficiency.delta" in claims

    # Remaining 20 AMBRs get compact core KPIs + deduplicated A/B delta/rel_pct, NO redundant .a / .b
    remaining_ambrs = [ak for ak in sd["ab_comparison"]["common_ambrs"] if ak not in set(priority_ambrs)]
    assert len(remaining_ambrs) == 20
    for rem_ak in remaining_ambrs:
        assert f"$.datasets.{ds_a.dataset_id}.l2_kpis.{rem_ak}.spectral_efficiency" in claims
        assert f"$.datasets.{ds_b.dataset_id}.l2_kpis.{rem_ak}.spectral_efficiency" in claims
        assert f"$.ab_comparison.per_ambr.{rem_ak}.l2_diffs.spectral_efficiency.delta" in claims
        assert f"$.ab_comparison.per_ambr.{rem_ak}.l2_diffs.spectral_efficiency.rel_pct" in claims
        # Non-core secondary metric should NOT be expanded for remaining AMBRs
        assert f"$.datasets.{ds_a.dataset_id}.l2_kpis.{rem_ak}.openloop_weight_ratio_pct" not in claims

    # Deduplicated A/B claims under K > 10: zero redundant .a / .b keys in ab_comparison
    redundant_ab_ab = [
        k for k in claims if k.startswith("$.ab_comparison.per_ambr.") and (k.endswith(".a") or k.endswith(".b"))
    ]
    assert redundant_ab_ab == [], f"Found redundant a/b claims under K>10 tiered budget: {redundant_ab_ab[:5]}"

    # 4) Compact summary.json serialization & lossless ToolArtifact round-trip
    summary_path = Path(summary_art.summary_json_path)
    assert summary_path.exists()
    raw_text = summary_path.read_text(encoding="utf-8")
    size_bytes = len(raw_text.encode("utf-8"))
    assert size_bytes < 1_500_000, f"Compact summary.json should be < 1.5 MB, got {size_bytes} bytes"
    assert "\n  " not in raw_text, "summary.json must be compact (no indent=2 pretty-print bloat)"

    # Compare against legacy verbose indent=2 full dump to confirm huge size shrinkage
    verbose_bytes = len(summary_art.model_dump_json(indent=2).encode("utf-8"))
    assert size_bytes < verbose_bytes * 0.55, (
        f"Compact summary.json ({size_bytes}B) should shrink substantially vs verbose indent=2 ({verbose_bytes}B)"
    )

    # Verify default fields were omitted on disk yet restored 100% losslessly by Pydantic
    raw_obj = json.loads(raw_text)
    sample_cm_key = next(iter(raw_obj["claimable_metrics"]))
    sample_cm_disk = raw_obj["claimable_metrics"][sample_cm_key]
    assert "provenance_kind" not in sample_cm_disk
    assert "population_scope" not in sample_cm_disk
    assert "suspect_sentinel_unfiltered" not in sample_cm_disk

    reloaded = ToolArtifact.model_validate_json(raw_text)
    assert reloaded == summary_art
    assert rt.load_artifact(summary_art.artifact_id) == summary_art
    assert reloaded.claimable_metrics[sample_cm_key].provenance_kind == "deterministic_tool"
    assert reloaded.claimable_metrics[sample_cm_key].population_scope == "FULL_MOUNT"
    assert reloaded.claimable_metrics[sample_cm_key].status == "ACTIVE"


# ---------------------------------------------------------------------------
# 2. K <= 10 Unchanged Claim Emission + O(D) Batched SQL
# ---------------------------------------------------------------------------


def test_v76_track4_k_le_10_claims_unchanged_and_batched_sql(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings, rt = _make_runtime(tmp_path / "ws_4ambr_ab")
    l1_a, l2_a = _build_synthetic_k_ambr_dataset(
        tmp_path, prefix="a4", num_ambrs=4, rows_per_ambr=5, arm="A", anomaly_ambr_indices={1}
    )
    l1_b, l2_b = _build_synthetic_k_ambr_dataset(
        tmp_path, prefix="b4", num_ambrs=4, rows_per_ambr=5, arm="B", anomaly_ambr_indices={1}
    )

    ds_a, _ = ingest_dataset([str(l1_a)], settings=settings, db=rt.db, dataset_id="ds_4_a", display_name="A4")
    ds_b, _ = ingest_dataset([str(l1_b)], settings=settings, db=rt.db, dataset_id="ds_4_b", display_name="B4")
    attach_l2_537_to_dataset([str(l2_a)], settings=settings, db=rt.db, dataset_id=ds_a.dataset_id)
    attach_l2_537_to_dataset([str(l2_b)], settings=settings, db=rt.db, dataset_id=ds_b.dataset_id)

    executed_queries: list[str] = []
    real_open = open_session_duckdb

    @contextmanager
    def _counting_open(*args: Any, **kwargs: Any):
        with real_open(*args, **kwargs) as (con, meta):
            proxy = _CountingDuckDBProxy(con)
            try:
                yield proxy, meta
            finally:
                executed_queries.extend(proxy.queries)

    monkeypatch.setattr(joint_analysis, "open_session_duckdb", _counting_open)

    summary_art, chart_arts = run_joint_ambr_analysis(
        rt,
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        max_ambr_charts=4,
    )

    assert len(executed_queries) <= 20
    assert summary_art.summary_dict["claim_budget_applied"] is False
    assert len(chart_arts) == 4 * 6

    # K <= 10 preserves 100% legacy full claims including a/b/delta/rel_pct and all secondary metrics
    claims = summary_art.claimable_metrics
    for ak in ("100M", "200M", "300M", "400M"):
        assert f"$.datasets.{ds_a.dataset_id}.l2_kpis.{ak}.openloop_weight_ratio_pct" in claims
        assert f"$.datasets.{ds_a.dataset_id}.l1_summary.{ak}.mean_cheReliaRho_0_norm" in claims
        assert f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.a" in claims
        assert f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.b" in claims
        assert f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.delta" in claims
        assert f"$.ab_comparison.per_ambr.{ak}.l2_diffs.spectral_efficiency.rel_pct" in claims


# ---------------------------------------------------------------------------
# 3. export-html Dark-Theme Axis Visibility & Zero Own-Key undefined (Node VM)
# ---------------------------------------------------------------------------


def test_v76_track4_export_html_dark_theme_axis_visibility_node_vm() -> None:
    """Execute echarts_shared.js in Node VM across ALL chart builders in export-html mode (workbench: false),
    verifying explicit light axis/legend/title colors and ZERO own-key `undefined` values."""
    chk = subprocess.run(["node", "--check", str(SHARED_JS_PATH)], capture_output=True, text=True)
    assert chk.returncode == 0, f"node --check failed:\n{chk.stderr}"

    shared_js = SHARED_JS_PATH.read_text(encoding="utf-8")
    probe = r"""
const fs = require("fs");
const sharedSrc = fs.readFileSync(process.argv[1], "utf8");
eval(sharedSrc);

const DARK_LIGHT_TEXT_COLORS = new Set([
  "#94a3b8", "#e2e8f0", "#cbd5e1", "#38bdf8", "#a78bfa", "#7dd3fc", "#fda4af", "#fde68a", "#fbbf24"
]);

function findUndefinedOwnKeys(obj, path = "$") {
  const hits = [];
  if (!obj || typeof obj !== "object") return hits;
  if (Array.isArray(obj)) {
    obj.forEach((item, idx) => {
      if (item === undefined) hits.push(`${path}[${idx}]`);
      else hits.push(...findUndefinedOwnKeys(item, `${path}[${idx}]`));
    });
    return hits;
  }
  for (const k of Object.keys(obj)) {
    const v = obj[k];
    if (v === undefined) {
      hits.push(`${path}.${k}`);
    } else if (v && typeof v === "object") {
      hits.push(...findUndefinedOwnKeys(v, `${path}.${k}`));
    }
  }
  return hits;
}

const specs = {
  scatter: {
    title: "Scatter Joint",
    subtitle: "Export dark check",
    chart_type: "scatter",
    x_unit: "epoch_ms",
    x_axis_name: "Time",
    facet_cells: ["101_0"],
    y_axes: [{ name: "preSinr (dB)" }],
    mark_lines: [{ x_slot: 1779789601000, kind: "bwp_switch", label: "BWP 0->1", grid_index: 0 }],
    series: [
      { series_id: "s1", name: "preSinr", grid_index: 0, channel_role: "normal", symbol: "circle", large: false, data: [[1779789600000, 15.2], [1779789602000, 17.5]] },
      { series_id: "sf", name: "codeUsrSpfFlag", grid_index: 0, channel_role: "flag_overlay", data: [[1779789600000, 1], [1779789602000, 0]] },
      { series_id: "ss", name: "哨兵值", grid_index: 0, channel_role: "sentinel_top", symbol: "path_cross", data: [[1779789601000, 0, 65535]] }
    ]
  },
  cdf: {
    title: "CDF Chart",
    subtitle: "Export dark check",
    chart_type: "cdf",
    x_axis_name: "usrRsrp (dBm)",
    facet_cells: ["101_0"],
    y_axes: [{ name: "CDF" }],
    series: [{ name: "Arm A", grid_index: 0, data: [[-100, 0.1], [-90, 0.5], [-80, 0.9]] }]
  },
  heatmap_ktc: {
    title: "Slot Sym Ktc Heatmap",
    subtitle: "Export dark check",
    chart_type: "heatmap",
    facet_cells: ["101_0"],
    x_axis_name: "Slot x Sym",
    children_breakdown: {
      mode: "slot_sym_ktc_heatmap",
      metric: "srsUeNiDb",
      metric_unit: "dBm",
      agg_func: "p50",
      x_bins: [{ key: "S0·sym12" }, { key: "S1·sym12" }],
      rb_buckets: [0, 16],
      ktc_values: [0, 1],
      has_ktc: true,
      has_sym: true,
      cells: { "101_0": [[0, 0, -110, 5, 0, 12, 0], [1, 1, -105, 8, 1, 12, 1]] }
    },
    series: []
  },
  heatmap_freq_rb: {
    title: "Freq RB Heatmap",
    subtitle: "Export dark check",
    chart_type: "heatmap",
    drill_level: "freq_rb",
    scs_khz: 30,
    facet_cells: ["101_0"],
    x_axis_name: "Time Window",
    y_axes: [{ name: "RB (101_0)" }],
    children_breakdown: { metric: "srsUeNiDb", metric_unit: "dBm", bucket_slots: 1000 },
    series: [{ name: "101_0", grid_index: 0, data: [[0, 0, -112, 10], [1, 16, -104, 12]] }]
  },
  pie: {
    title: "Pie Chart",
    subtitle: "Export dark check",
    chart_type: "pie",
    series: [{ data: [{ name: "SRS", value: 80 }, { name: "PMI", value: 20 }] }]
  },
  joint_group_compare: {
    title: "Joint Group Compare",
    subtitle: "Export dark check",
    chart_type: "bar",
    children_breakdown: {
      mode: "joint_group_compare",
      label_a: "ArmA",
      label_b: "ArmB",
      delta_items: [{ name: "SE", full_label: "Spectral Efficiency", a: 20, b: 24, delta: 4, rel_pct: 20, unit: "Byte/RB", bar_val: 20, bar_label: "+20%" }],
      ratio_items: [{ name: "SRS%", a: 80, b: 90 }],
      perf_items: [{ name: "schRank", a: 2.0, b: 2.5 }]
    },
    series: []
  },
  joint_ambr_activation: {
    title: "AMBR Activation",
    subtitle: "Export dark check",
    chart_type: "bar",
    children_breakdown: {
      mode: "joint_ambr_activation",
      feature_flag_field: "codeUsrSpfFlag",
      arm_labels: ["ArmA", "ArmB"],
      items: [{ ambr: "1000M", arms: [{ status: "matched_with_flag", non_null_pct: 20.0, on_cnt: 2, non_null_cnt: 10, null_cnt: 0 }, { status: "matched_with_flag", non_null_pct: 95.0, on_cnt: 19, non_null_cnt: 20, null_cnt: 0 }] }]
    },
    series: []
  },
  bar_default: {
    title: "Default Bar",
    subtitle: "Export dark check",
    chart_type: "bar",
    series: [{ data: [{ name: "Cell 101", value: 120, pct: 60 }, { name: "Cell 102", value: 80, pct: 40 }] }]
  },
  causal_coupling: {
    title: "Causal Coupling",
    subtitle: "Export dark check",
    chart_type: "scatter",
    x_unit: "epoch_ms",
    x_axis_name: "Time",
    children_breakdown: {
      mode: "causal_coupling",
      panels: [
        { grid_index: 0, metric: "preSinr", panel_title: "preSinr", is_primary: true },
        { grid_index: 1, metric: "srsUeNiDb", panel_title: "srsUeNiDb", is_primary: false }
      ],
      vertical_markers: [{ x_value: 1779789601000, kind: "primary_jump", label: "Jump" }]
    },
    y_axes: [{ metric: "preSinr", name: "dB" }, { metric: "srsUeNiDb", name: "dBm" }],
    series: [
      { series_id: "p0", name: "preSinr", grid_index: 0, data: [[1779789600000, 18], [1779789602000, 8]] },
      { series_id: "p1", name: "srsUeNiDb", grid_index: 1, data: [[1779789600000, -115], [1779789602000, -95]] }
    ]
  },
  custom_echarts: {
    title: "Custom ECharts",
    chart_type: "bar",
    echarts_option: {
      legend: { data: ["S1"] },
      xAxis: { type: "category", data: ["A", "B"] },
      yAxis: { type: "value", name: "Val" },
      series: [{ name: "S1", type: "bar", data: [10, 20] }]
    }
  }
};

const report = {};
for (const [name, spec] of Object.entries(specs)) {
  const optExport = buildEChartsOption(spec, null, { workbench: false });
  const optWbDark = buildEChartsOption(spec, null, { workbench: true, light: false });
  const optWbLight = buildEChartsOption(spec, null, { workbench: true, light: true });

  const undefExport = findUndefinedOwnKeys(optExport);
  const undefWbDark = findUndefinedOwnKeys(optWbDark);
  const undefWbLight = findUndefinedOwnKeys(optWbLight);

  const xAxes = Array.isArray(optExport.xAxis) ? optExport.xAxis : (optExport.xAxis ? [optExport.xAxis] : []);
  const yAxes = Array.isArray(optExport.yAxis) ? optExport.yAxis : (optExport.yAxis ? [optExport.yAxis] : []);
  const axesColorsOk = xAxes.concat(yAxes).every(ax =>
    ax && ax.axisLabel && DARK_LIGHT_TEXT_COLORS.has(ax.axisLabel.color) &&
    ax.axisLine && ax.axisLine.lineStyle && typeof ax.axisLine.lineStyle.color === "string"
  );
  const legendOk = !optExport.legend || optExport.legend.show === false || (
    optExport.legend.textStyle && DARK_LIGHT_TEXT_COLORS.has(optExport.legend.textStyle.color)
  );
  const bgOk = optExport.backgroundColor === "#0b1120";

  report[name] = {
    undefExport,
    undefWbDark,
    undefWbLight,
    axesColorsOk,
    legendOk,
    bgOk,
    axisCount: xAxes.length + yAxes.length
  };
}
console.log(JSON.stringify(report));
"""
    proc = subprocess.run(
        ["node", "-e", probe, str(SHARED_JS_PATH)],
        capture_output=True,
        text=True,
        check=True,
        timeout=20,
    )
    report = json.loads(proc.stdout.strip())
    assert len(report) == 10
    for name, res in report.items():
        assert res["undefExport"] == [], f"{name} export-html emitted own-key undefined: {res['undefExport']}"
        assert res["undefWbDark"] == [], f"{name} workbench-dark emitted own-key undefined: {res['undefWbDark']}"
        assert res["undefWbLight"] == [], f"{name} workbench-light emitted own-key undefined: {res['undefWbLight']}"
        assert res["axesColorsOk"] is True, f"{name} export-html axes missing light text/line colors: {res}"
        assert res["legendOk"] is True, f"{name} export-html legend missing light text color: {res}"
        assert res["bgOk"] is True, f"{name} export-html backgroundColor mismatch: {res}"


# ---------------------------------------------------------------------------
# 4. Mandatory Redlines Verification on Owned Files
# ---------------------------------------------------------------------------


def test_v76_track4_owned_files_redlines() -> None:
    owned_py = [
        REPO_ROOT / "src/srs_agent/data/joint_l1_l2.py",
        REPO_ROOT / "src/srs_agent/tools/joint_analysis.py",
        REPO_ROOT / "src/srs_agent/tools/registry.py",
    ]
    forbidden_roots = {"evals", "scipy", "numpy"}
    for p in owned_py:
        src = p.read_text(encoding="utf-8")
        line_cnt = len(src.splitlines())
        assert line_cnt <= 2500, f"{p.name} exceeded 2500 lines: {line_cnt}"
        tree = ast.parse(src, filename=str(p))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden_roots, f"Forbidden import {alias.name} in {p.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in forbidden_roots, f"Forbidden import {node.module} in {p.name}"
