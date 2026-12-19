"""BesaMaster v7.1 Wave 1: Eight-Problems Regression Test Suite (Gate 4 & Gate 5).

Covers all 12 Wave 1 regression cases from `docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md` §2
using real ETL (`ingest_dataset` / `attach_l2_537_to_dataset`), DuckDB semantic views
(`open_session_duckdb`), `ToolRuntime`, `run_stat_tool`, `run_safe_sql_tool`,
`run_emit_chart`, `build_custom_chart_spec`, and `evaluate_layer_a_gate`:

- `REG-P1-01`: `spf_audit` lossless suite charts (PIE + 5-condition OFF BAR) & zero claim truncation
- `REG-P1-02`: `tdd_cli` suite (NI time-series SCATTER + 2D Slot×Sym×Ktc×RB HEATMAP) & decay dB claim
- `REG-P1-03`: `joint_l1_l2` multi-AMBR 15-chart passthrough & >12 claimable metrics
- `REG-P1-04`: 4,186-col real fixture missing SPF columns -> honest boundary, 0 SQL errors, never 0% OFF
- `REG-P2-01`: 4-resource RSRP tearing (`-37.5 dB`) detected in `v_l1_ue_sounding_round` + `INV-7` gate
- `REG-P2-02`: Dual-cell native 8-char `wall_time_hms` (no fake `.mmm`), `radio_time_label`, monotonic `ts_epoch_ms`
- `REG-P2-03`: 4-stream `instBfSinrGain[0..3]` auto-expansion, `bfgain_stream_spread_db`, wildcard `emit_chart`
- `REG-P2-04`: `1T4R` vs `2T4R` sounding-round dedup (`100` rounds, `50.0%` vs physical `33.3%`) + legacy Parquet fallback
- `REG-P2-05`: Steady handheld 5.5 dB gain diff -> 0 false positive `INV-7`; pure-TA / pure-switch scope exemption
- `REG-P3-01`: Slash `uwDate`, midnight `23:59:59 -> 00:00:00` monotonic `ts_epoch_ms`, non-breaker `uwTime` guard
- `REG-P3-03`: Unmapped column auto-sentinel masks `65535 -> NULL` while 100% preserving `-1` and `255`
- `REG-P4-01`: `emit_chart` zero 50-row truncation (600+600 dual-cell) + native HMS digest + 20k extrema envelope
"""

from __future__ import annotations

import csv
import json
import re
from pathlib import Path
from typing import Any

import duckdb
import pytest

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.harness_nodes import _snapshot_workspace_metadata
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.reporting.chart_spec import MAX_POINTS_PER_SERIES, build_custom_chart_spec
from srs_agent.schemas import ConclusionKind, DatasetAsset, SessionDatasetMount
from srs_agent.tools.drilldown_and_sql import run_safe_sql_tool
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_emit_chart
from srs_agent.tools.stat_tools import run_stat_tool

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"
REAL_4186_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "NR_SRS_05-26_17-22-05.csv"

_STRICT_HMS_RE = re.compile(r"^\d{2}:\d{2}:\d{2}$")
_FAKE_MS_RE = re.compile(r"\d{2}:\d{2}:\d{2}\.\d+")
_RADIO_LABEL_RE = re.compile(r"^\d{2}:\d{2}:\d{2}\s+\(SFN\s+\d+,\s*Slot\s+\d+\)$")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_runtime(work_dir: Path, *, memory_limit: str = "512MB") -> tuple[Any, ToolRuntime]:
    settings = load_settings(
        workspace_dir=work_dir,
        knowledge_dir=KNOWLEDGE_DIR,
        duckdb_memory_limit=memory_limit,
    )
    settings.ensure_dirs()
    return settings, ToolRuntime(settings)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return path


def _load_child_chart_specs(rt: ToolRuntime, child_refs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    specs: list[dict[str, Any]] = []
    for ref in child_refs:
        spec_path = ref.get("chart_spec_path")
        if spec_path and Path(str(spec_path)).exists():
            specs.append(json.loads(Path(str(spec_path)).read_text(encoding="utf-8")))
            continue
        aid = str(ref.get("artifact_id") or "")
        if aid:
            art = rt.load_artifact(aid)
            if art is not None and art.chart_spec_path and Path(art.chart_spec_path).exists():
                specs.append(json.loads(Path(art.chart_spec_path).read_text(encoding="utf-8")))
    return specs


def _slot_to_air_coords(abs_slot: int, *, slots_per_subframe: int = 2) -> tuple[int, int, int]:
    """Convert monotonic 30kHz slot index into (frmNum, subFrmNum, slotId)."""
    slots_per_frame = 10 * slots_per_subframe
    frm = (abs_slot // slots_per_frame) % 1024
    rem = abs_slot % slots_per_frame
    subf = rem // slots_per_subframe
    slot_id = rem % slots_per_subframe
    return frm, subf, slot_id


def _sec_to_hms(total_sec: int) -> str:
    s = total_sec % 86400
    hh, rem = divmod(s, 3600)
    mm, ss = divmod(rem, 60)
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


def _base_critic_state(
    *,
    question: str,
    dataset_id: str,
    artifacts: list[dict[str, Any]],
    subentity_dispersion_signal: dict[str, Any] | None = None,
    summary_points: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "analysis_id": f"ana_{dataset_id}",
        "question": question,
        "user_query": question,
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "has_ab_arms": False,
        "ab_arm_dataset_ids": {},
        "user_restricted_single_arm": False,
        "queried_dataset_ids": [dataset_id],
        "audit_events": [],
        "audit_row_count": 0,
        "artifacts": artifacts,
        "subentity_dispersion_signal": dict(subentity_dispersion_signal or {}),
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": summary_points or ["已完成实测数据统计汇总。"],
            "premise_verdicts": [],
            "next_mining_leads": [],
        },
    }


# ===========================================================================
# REG-P1-01: SPF Audit Suite Lossless Charts (PIE + 5-Condition OFF BAR)
# ===========================================================================


def test_reg_p1_01_spf_audit_suite_lossless_charts(tmp_path: Path) -> None:
    """REG-P1-01: spf_audit emits >=2 native ChartSpecs (PIE + 5-cond OFF funnel BAR) with zero claim truncation."""
    settings, rt = _make_runtime(tmp_path / "ws_p1_01")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "resourceDtxStatus",
        "codeUsrSpfFlag",
        "srsSpfSwitch",
        "isAiranActInd",
        "preSinr",
        "preSinrUeCurr",
        "spfPreSinrThd",
        "codeUsrSpfSw",
        "usrRsrp",
        "srsUeNiDb",
    ]

    # 30 ON rows (all 5 conditions satisfied) + 50 OFF rows covering all 5 conditions (10 each)
    rows: list[dict[str, Any]] = []
    base_sec = 10 * 3600

    def _add_row(idx: int, **ov: Any) -> None:
        frm, subf, sid = _slot_to_air_coords(idx * 20)
        rec: dict[str, Any] = {
            "uwDate": "2026/10/11",
            "uwTime": _sec_to_hms(base_sec + idx // 10),
            "frmNum": frm,
            "subFrmNum": subf,
            "slotId": sid,
            "logicCellId": 101,
            "l2PhyCellInst": 1,
            "crnti": 1001,
            "resourceId": 0,
            "resourceDtxStatus": 0,
            "codeUsrSpfFlag": 1,
            "srsSpfSwitch": 1,
            "isAiranActInd": 1,
            "preSinr": 6.0,
            "preSinrUeCurr": 6.0,
            "spfPreSinrThd": 10.0,
            "codeUsrSpfSw": 1,
            "usrRsrp": -90.0,
            "srsUeNiDb": -115.0,
        }
        rec.update(ov)
        rows.append(rec)

    row_idx = 0
    for _ in range(30):
        _add_row(row_idx, codeUsrSpfFlag=1)
        row_idx += 1
    # c1: srsSpfSwitch = 0
    for _ in range(10):
        _add_row(row_idx, codeUsrSpfFlag=0, srsSpfSwitch=0)
        row_idx += 1
    # c2: isAiranActInd = 0
    for _ in range(10):
        _add_row(row_idx, codeUsrSpfFlag=0, isAiranActInd=0)
        row_idx += 1
    # c3: preSinr > spfPreSinrThd
    for _ in range(10):
        _add_row(row_idx, codeUsrSpfFlag=0, preSinr=18.0)
        row_idx += 1
    # c4: codeUsrSpfSw = 0
    for _ in range(10):
        _add_row(row_idx, codeUsrSpfFlag=0, codeUsrSpfSw=0)
        row_idx += 1
    # c5: preSinrUeCurr > spfPreSinrThd
    for _ in range(10):
        _add_row(row_idx, codeUsrSpfFlag=0, preSinrUeCurr=17.5)
        row_idx += 1

    csv_path = _write_csv(tmp_path / "p1_01_spf.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p1_01", display_name="SPF-5Cond")

    art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "spf_audit"},
    )
    sd = art.summary_dict
    assert sd["workflow"] == "spf_audit"
    assert sd["spf_columns_available"] is True
    assert sd["sounding_round_on_ratio"] == pytest.approx(30.0 / 80.0, abs=1e-4)
    assert sd["residual_off_ratio"] == pytest.approx(0.0, abs=1e-6)

    child_refs = sd.get("child_chart_refs") or []
    assert len(child_refs) >= 2
    specs = _load_child_chart_specs(rt, child_refs)
    assert len(specs) >= 2
    chart_types = {str(s.get("chart_type", "")).lower() for s in specs}
    assert "pie" in chart_types, f"Expected activation PIE chart in {chart_types}"
    assert "bar" in chart_types, f"Expected 5-condition OFF funnel BAR chart in {chart_types}"

    bar_spec = next(s for s in specs if str(s.get("chart_type", "")).lower() == "bar")
    bar_text = json.dumps(bar_spec, ensure_ascii=False)
    for tag in ("c1", "c2", "c3", "c4", "c5"):
        assert tag in bar_text, f"OFF funnel BAR chart missing condition {tag}"

    # Zero claim truncation: all 5 condition claims + core ratios must survive in claimable_metrics
    claim_keys = list(art.claimable_metrics.keys())
    assert len(claim_keys) >= 12
    assert "$.residual_off_ratio" in art.claimable_metrics
    for idx_cond in range(5):
        assert any(f"reasons[{idx_cond}]" in k for k in claim_keys), f"Missing claim for reasons[{idx_cond}]"
    assert any("sounding_round.on_ratio" in k for k in claim_keys)


# ===========================================================================
# REG-P1-02: TDD CLI Suite (NI Scatter + 2D Slot×Sym×Ktc×RB Heatmap)
# ===========================================================================


def test_reg_p1_02_tdd_cli_suite_scatter_and_2d_heatmap(tmp_path: Path) -> None:
    """REG-P1-02: tdd_cli emits NI time-series SCATTER + 2D Slot×Sym×Ktc×RB HEATMAP and accurate decay dB claim."""
    settings, rt = _make_runtime(tmp_path / "ws_p1_02")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "symIdx",
        "ktcIdx",
        "freqUserRbStart",
        "freqUserRbNum",
        "srsUeNiDb",
        "usrRsrp",
        "preSinr",
    ]
    # Remote TDD CLI symbol decay: symIdx=10 (-96 dBm) -> symIdx=11 (-102) -> symIdx=12 (-108) -> symIdx=13 (-114 dBm)
    sym_ni_map = {10: -96.0, 11: -102.0, 12: -108.0, 13: -114.0}
    rows: list[dict[str, Any]] = []
    base_sec = 11 * 3600
    abs_slot = 0
    for rep in range(12):
        for sym_idx, ni_val in sym_ni_map.items():
            for ktc in (0, 2):
                rb_start = (rep % 4) * 16
                frm, subf, sid = _slot_to_air_coords(abs_slot)
                rows.append(
                    {
                        "uwDate": "2026/10/11",
                        "uwTime": _sec_to_hms(base_sec + abs_slot // 20),
                        "frmNum": frm,
                        "subFrmNum": subf,
                        "slotId": sid,
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": 1001,
                        "resourceId": 0,
                        "symIdx": sym_idx,
                        "ktcIdx": ktc,
                        "freqUserRbStart": rb_start,
                        "freqUserRbNum": 16,
                        "srsUeNiDb": ni_val,
                        "usrRsrp": -88.0,
                        "preSinr": 12.0,
                    }
                )
                abs_slot += 5

    csv_path = _write_csv(tmp_path / "p1_02_tdd_cli.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p1_02", display_name="TDD-CLI")

    art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "tdd_cli"},
    )
    sd = art.summary_dict
    assert sd["workflow"] == "tdd_cli"

    child_refs = sd.get("child_chart_refs") or []
    assert len(child_refs) >= 2
    specs = _load_child_chart_specs(rt, child_refs)
    assert len(specs) >= 2
    chart_types = {str(s.get("chart_type", "")).lower() for s in specs}
    assert "scatter" in chart_types, f"Expected NI SCATTER chart in {chart_types}"
    assert "heatmap" in chart_types, f"Expected 2D HEATMAP chart in {chart_types}"

    hm_spec = next(s for s in specs if str(s.get("chart_type", "")).lower() == "heatmap")
    cb = hm_spec.get("children_breakdown") or {}
    assert cb.get("mode") == "slot_sym_ktc_heatmap"
    assert cb.get("has_ktc") is True
    assert sum(len(s.get("data") or []) for s in (hm_spec.get("series") or [])) > 0

    sc_spec = next(s for s in specs if str(s.get("chart_type", "")).lower() == "scatter")
    assert sum(len(s.get("data") or []) for s in (sc_spec.get("series") or [])) > 0

    # Verify accurate 18.0 dB symbol decay claim (-96.0 -> -114.0 dBm)
    decay_claims = [
        cm for k, cm in art.claimable_metrics.items() if "tdd_remote_cli_fingerprint" in k and "decay_db" in k
    ]
    assert decay_claims, f"Missing TDD CLI decay_db claim in {list(art.claimable_metrics.keys())}"
    assert float(decay_claims[0].value) == pytest.approx(18.0, abs=0.2)


# ===========================================================================
# REG-P1-03: Joint L1+L2 Multi-AMBR 15-Chart Passthrough & >12 Claims
# ===========================================================================


def test_reg_p1_03_joint_l1_l2_suite_15_charts_passthrough(tmp_path: Path) -> None:
    """REG-P1-03: joint_l1_l2 with 3 AMBRs passes through all 15 charts and >12 claimable metrics."""
    settings, rt = _make_runtime(tmp_path / "ws_p1_03")

    l2_fields = [
        "uwDate",
        "uwTime",
        "tti",
        "frmNum",
        "logicCellId",
        "ambr",
        "crnti",
        "schErrCode",
        "schType",
        "tb0TbByteLength",
        "allocRbNum",
        "weightTypeDlsch",
        "suOrMuFlag",
        "suRank",
        "schRank",
        "cw0SuMcs",
        "tb0SchMcs",
    ]
    l1_fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "bwpId",
        "bwpReConfigFlag",
        "resourceDtxStatus",
        "codeUsrSpfFlag",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        "cheReliaRho[0]",
        "cheReliaRho[1]",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "portFreqRsrpUser[0]",
        "portFreqRsrpUser[1]",
        "portFreqRsrpUser[2]",
        "portFreqRsrpUser[3]",
    ]

    l2_rows: list[dict[str, Any]] = []
    l1_rows: list[dict[str, Any]] = []
    base_sec = 10 * 3600
    ambr_specs = [("1000", 1001, 20), ("2000", 1002, 24), ("3000", 1003, 27)]

    for u_idx, (ambr, crnti, mcs_base) in enumerate(ambr_specs):
        for step in range(8):
            tti = 100 + u_idx * 400 + step * 20
            frm = 5 + u_idx * 20 + step
            t_hms = _sec_to_hms(base_sec + u_idx * 10 + step)
            l2_rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": t_hms,
                    "tti": tti,
                    "frmNum": frm,
                    "logicCellId": 101,
                    "ambr": ambr,
                    "crnti": crnti,
                    "schErrCode": "0x0",
                    "schType": "DRB",
                    "tb0TbByteLength": 1000 + u_idx * 250 + step * 50,
                    "allocRbNum": 50,
                    "weightTypeDlsch": "SRS" if step % 2 == 0 else "PMI",
                    "suOrMuFlag": "SU" if step < 6 else "MU",
                    "suRank": 2 + (u_idx % 2),
                    "schRank": 2 + (u_idx % 2),
                    "cw0SuMcs": mcs_base + (step % 2),
                    "tb0SchMcs": mcs_base,
                }
            )
            l1_rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": t_hms,
                    "frmNum": frm,
                    "subFrmNum": 0,
                    "slotId": 0,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": crnti,
                    "bwpId": 0 if step < 4 else 1,
                    "bwpReConfigFlag": 1 if step == 4 else 0,
                    "resourceDtxStatus": 0,
                    "codeUsrSpfFlag": 1 if step % 2 == 0 else 0,
                    "usrRsrp": -92.0 + u_idx * 1.5,
                    "preSinr": 10.0 + u_idx * 2.0,
                    "srsUeNiDb": -115.0,
                    "cheReliaRho[0]": 24576,
                    "cheReliaRho[1]": 22937,
                    "instBfSinrGain[0]": 4.5 + u_idx,
                    "instBfSinrGain[1]": 3.8 + u_idx,
                    "portFreqRsrpUser[0]": -93.0,
                    "portFreqRsrpUser[1]": -92.5,
                    "portFreqRsrpUser[2]": -94.0,
                    "portFreqRsrpUser[3]": -94.5,
                }
            )

    l1_csv = _write_csv(tmp_path / "p1_03_l1.csv", l1_fields, l1_rows)
    l2_csv = _write_csv(tmp_path / "p1_03_l2.csv", l2_fields, l2_rows)

    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_p1_03", display_name="Joint-3AMBR")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "joint_l1_l2"},
    )
    sd = art.summary_dict
    assert sd["workflow"] == "joint_l1_l2"
    assert sd["available"] is True

    child_refs = sd.get("child_chart_refs") or []
    assert len(child_refs) >= 15, f"Expected all 15 cross-layer charts (3 AMBR x 5), got {len(child_refs)}"
    specs = _load_child_chart_specs(rt, child_refs)
    assert len(specs) == len(child_refs)

    # Zero 12-item hard truncation
    assert len(art.claimable_metrics) > 12, f"Expected >12 claimable metrics, got {len(art.claimable_metrics)}"


# ===========================================================================
# REG-P1-04: 4,186-Column Real Fixture Missing SPF Columns Honest Boundary
# ===========================================================================


def test_reg_p1_04_spf_missing_columns_4186col_fixture_honest_boundary(tmp_path: Path) -> None:
    """REG-P1-04: Real 4,186-col fixture lacking SPF columns -> 0 SQL errors, honest boundary, never 0% OFF."""
    if not REAL_4186_FIXTURE.exists():
        pytest.skip(f"Real 4,186-col fixture absent: {REAL_4186_FIXTURE}")

    settings, rt = _make_runtime(tmp_path / "ws_p1_04")
    ds, _ = ingest_dataset(
        [str(REAL_4186_FIXTURE)],
        settings=settings,
        db=rt.db,
        dataset_id="ds_p1_04_4186",
        display_name="Real-4186Col-NoSPF",
    )

    art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "spf_audit"},
    )
    sd = art.summary_dict
    assert "error" not in sd
    assert sd["workflow"] == "spf_audit"
    assert sd["spf_columns_available"] is False
    assert sd["sounding_round_on_ratio"] is None
    assert sd["record_on_ratio"] is None
    assert sd["residual_off_ratio"] is None
    assert len(sd.get("missing_spf_columns") or []) >= 1

    boundary_blob = f"{sd.get('boundary_note', '')} {art.brief_highlights} {' '.join(art.limitations)}"
    assert "SPF" in boundary_blob
    assert any(kw in boundary_blob for kw in ("未采集", "未携带", "缺失"))

    # Must NEVER claim 0% activation or switch OFF
    for k, cm in art.claimable_metrics.items():
        kl = k.lower()
        assert "on_ratio" not in kl, f"Must not emit fabricated on_ratio claim when SPF cols missing: {k}={cm.value}"
        assert "switch_off" not in kl, f"Must not misreport switch OFF when SPF cols missing: {k}={cm.value}"


# ===========================================================================
# REG-P2-01: Sub-Entity Resource Tearing Detected & INV-7 Gate Enforcement
# ===========================================================================


def test_reg_p2_01_subentity_resource_tearing_detected_not_diluted(tmp_path: Path) -> None:
    """REG-P2-01: 4-resource tearing (-37.5 dB on res 2,3) detected in v_l1_ue_sounding_round & enforced by INV-7."""
    settings, rt = _make_runtime(tmp_path / "ws_p2_01")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "bwpId",
        "freqUserRbNum",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
    ]
    rows: list[dict[str, Any]] = []
    base_sec = 1 * 3600 + 33 * 60 + 40

    # 20 stable rounds + 20 tearing rounds (res 2,3 drop -37.5 dB to -120.5 dBm, preSinr < 0 dB)
    for rnd in range(40):
        base_slot = rnd * 40
        for res_id in range(4):
            frm, subf, sid = _slot_to_air_coords(base_slot + res_id)
            if rnd >= 20 and res_id in (2, 3):
                rsrp = -120.5
                sinr = -4.5
            else:
                rsrp = -83.0
                sinr = 14.0
            rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": _sec_to_hms(base_sec + rnd // 2),
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 1001,
                    "resourceId": res_id,
                    "bwpId": 0,
                    "freqUserRbNum": 64,
                    "usrRsrp": rsrp,
                    "preSinr": sinr,
                    "srsUeNiDb": -112.0,
                }
            )

    csv_path = _write_csv(tmp_path / "p2_01_tearing.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p2_01", display_name="Res-Tearing")
    mounts = [SessionDatasetMount(session_id="sess_p2_01", dataset_id=ds.dataset_id, alias_label="Res-Tearing")]

    # 1. Verify v_l1_ue_sounding_round detects spread jumping from 0 dB -> ~37.5 dB
    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        mounts=mounts,
        catalog=rt.catalog,
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, _meta):
        sr_rows = con.execute(
            """
            SELECT sounding_round_id, usrRsrp_res_spread_db, preSinr_res_min
            FROM v_l1_ue_sounding_round
            ORDER BY sounding_round_id
            """
        ).fetchall()

    assert len(sr_rows) == 40
    first_half_spreads = [float(r[1]) for r in sr_rows[:20]]
    second_half_spreads = [float(r[1]) for r in sr_rows[20:]]
    second_half_min_sinr = min(float(r[2]) for r in sr_rows[20:])
    assert max(first_half_spreads) == pytest.approx(0.0, abs=1e-6)
    assert min(second_half_spreads) == pytest.approx(37.5, abs=0.1)
    assert second_half_min_sinr < 0.0

    # 2. Compute real workspace dispersion signal
    ws_meta = _snapshot_workspace_metadata(rt, dataset_ids=[ds.dataset_id], mounts=mounts, scope=None)
    disp_sig = ws_meta["subentity_dispersion_signal"]
    assert disp_sig["resource_tearing_detected"] is True
    assert float(disp_sig["delta_p50_spread_db"]) == pytest.approx(37.5, abs=0.5)

    # 3. Investigator only queried global mean (diluted, no GROUP BY resourceId) -> INV-7 MUST TRIGGER
    global_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT rf_dbm_mean(usrRsrp) AS global_rsrp, rf_p50(preSinr) AS global_sinr FROM v_l1_srs_valid",
        purpose="global_rsrp_summary",
        mounts=mounts,
    )
    gate_before = evaluate_layer_a_gate(
        _base_critic_state(
            question="usrRsrp 随时间有什么变化？",
            dataset_id=ds.dataset_id,
            artifacts=[global_art.model_dump(mode="json")],
            subentity_dispersion_signal=disp_sig,
        )
    )
    assert gate_before["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-7_SUBENTITY_DISPERSION_GUARD" in gate_before["triggered_rules"]

    # 4. Investigator drills down grouped by resourceId -> INV-7 PASSES
    res_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql=(
            "SELECT resourceId, rf_dbm_mean(usrRsrp) AS rsrp_mean, rf_p50(preSinr) AS sinr_p50 "
            "FROM v_l1_srs_resource GROUP BY resourceId ORDER BY resourceId"
        ),
        purpose="per_resource_rsrp_drilldown",
        mounts=mounts,
    )
    gate_after = evaluate_layer_a_gate(
        _base_critic_state(
            question="usrRsrp 随时间有什么变化？",
            dataset_id=ds.dataset_id,
            artifacts=[global_art.model_dump(mode="json"), res_art.model_dump(mode="json")],
            subentity_dispersion_signal=disp_sig,
        )
    )
    assert gate_after["verdict"] == "PASS"
    assert "INV-7_SUBENTITY_DISPERSION_GUARD" not in gate_after["triggered_rules"]


# ===========================================================================
# REG-P2-02: Native HH:MM:SS + SFN/Slot Label & Strictly Monotonic ts_epoch_ms
# ===========================================================================


def test_reg_p2_02_native_hms_and_sfn_slot_no_fake_ms(tmp_path: Path) -> None:
    """REG-P2-02: Dual-cell integer-second uwTime produces strict 8-char HMS, SFN/Slot labels, monotonic ts_epoch_ms."""
    settings, rt = _make_runtime(tmp_path / "ws_p2_02")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "taValue",
    ]
    rows: list[dict[str, Any]] = []
    # Dual cells 101_1 and 302_2, integer-second uwTime starting at 01:33:52 with 10 frames per second
    base_sec = 1 * 3600 + 33 * 60 + 52
    for cell_id, phy_inst, ta_base in ((101, 1, 12), (302, 2, 28)):
        for sec_off in range(3):
            for k in range(10):
                abs_slot = (sec_off * 10 + k) * 20 + (k % 2)
                frm, subf, sid = _slot_to_air_coords(abs_slot)
                rows.append(
                    {
                        "uwDate": "2026/10/11",
                        "uwTime": _sec_to_hms(base_sec + sec_off),
                        "frmNum": frm,
                        "subFrmNum": subf,
                        "slotId": sid,
                        "logicCellId": cell_id,
                        "l2PhyCellInst": phy_inst,
                        "crnti": 1001,
                        "taValue": ta_base + sec_off,
                    }
                )

    csv_path = _write_csv(tmp_path / "p2_02_dualcell_hms.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p2_02", display_name="DualCell-HMS")

    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        catalog=rt.catalog,
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, _meta):
        qrows = con.execute(
            """
            SELECT cell_key, domain_id, radio_slot, wall_time_hms, radio_time_label, ts_epoch_ms, frmNum, subFrmNum, slotId
            FROM v_l1_srs_valid
            ORDER BY domain_id, radio_slot, file_row_id
            """
        ).fetchall()

    assert len(qrows) == 60
    cells_found = {str(r[0]) for r in qrows}
    assert cells_found == {"101_1", "302_2"}

    by_dom: dict[str, list[float]] = {}
    for cell_key, dom_id, _rslot, wall_hms, radio_lbl, ts_ms, frm, subf, sid in qrows:
        assert isinstance(wall_hms, str) and len(wall_hms) == 8
        assert _STRICT_HMS_RE.match(wall_hms), f"Invalid wall_time_hms={wall_hms!r}"
        assert "." not in wall_hms

        expected_slot = int(subf) * 2 + int(sid)
        assert isinstance(radio_lbl, str) and _RADIO_LABEL_RE.match(radio_lbl), f"Bad radio_time_label={radio_lbl!r}"
        assert radio_lbl == f"{wall_hms} (SFN {int(frm)}, Slot {expected_slot})"
        assert not _FAKE_MS_RE.search(radio_lbl)

        by_dom.setdefault(str(dom_id), []).append(float(ts_ms))

    assert len(by_dom) >= 2
    for dom_id, ts_list in by_dom.items():
        assert len(ts_list) == 30
        for i in range(1, len(ts_list)):
            assert ts_list[i] > ts_list[i - 1], f"Non-monotonic ts_epoch_ms in {dom_id} at idx {i}: {ts_list[i-1]} -> {ts_list[i]}"


# ===========================================================================
# REG-P2-03: 4-Stream Auto-Expansion & BFGain Collapse on Streams [2..3]
# ===========================================================================


def test_reg_p2_03_four_stream_auto_expansion_bfgain_collapse(tmp_path: Path) -> None:
    """REG-P2-03: 4-stream instBfSinrGain[0..3] auto-detected (dim=4), spread catches -9 dB drop, wildcard plots 4 curves."""
    settings, rt = _make_runtime(tmp_path / "ws_p2_03")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "usrRsrp",
        "preSinr",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
    ]
    rows: list[dict[str, Any]] = []
    base_sec = 1 * 3600 + 33 * 60 + 50
    for rnd in range(40):
        frm, subf, sid = _slot_to_air_coords(rnd * 20)
        if rnd < 20:
            bf = [8.2, 8.0, 7.9, 7.8]
        else:
            bf = [8.1, 7.9, -1.0, -1.2]  # Streams [2..3] drop ~9 dB mid-way
        rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": _sec_to_hms(base_sec + rnd // 2),
                "frmNum": frm,
                "subFrmNum": subf,
                "slotId": sid,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 1001,
                "resourceId": 0,
                "usrRsrp": -85.0,
                "preSinr": 12.0,
                "instBfSinrGain[0]": bf[0],
                "instBfSinrGain[1]": bf[1],
                "instBfSinrGain[2]": bf[2],
                "instBfSinrGain[3]": bf[3],
            }
        )

    csv_path = _write_csv(tmp_path / "p2_03_4stream.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p2_03", display_name="4Stream-BFGain")

    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        catalog=rt.catalog,
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, meta):
        assert meta["active_vector_dims"]["instBfSinrGain"] == 4
        bf_rows = con.execute(
            """
            SELECT sounding_round_id, bfgain_stream_spread_db
            FROM v_l1_ue_sounding_round
            ORDER BY sounding_round_id
            """
        ).fetchall()

    assert len(bf_rows) == 40
    early_spread = [float(r[1]) for r in bf_rows[:20]]
    late_spread = [float(r[1]) for r in bf_rows[20:]]
    assert max(early_spread) < 1.0
    assert min(late_spread) >= 9.0

    # Wildcard run_emit_chart(..., y_cols=["instBfSinrGain[*]"]) must plot all 4 curves [0..3] on one chart
    chart_art = run_emit_chart(
        rt,
        dataset_ids=[ds.dataset_id],
        chart_type="scatter",
        title="4流 instBfSinrGain 轨迹",
        x_col="ts_epoch_ms",
        y_cols=["instBfSinrGain[*]"],
        inline_sql=(
            'SELECT ts_epoch_ms, wall_time_hms, frmNum, slotId, '
            '"instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]" '
            "FROM v_l1_srs_valid ORDER BY ts_epoch_ms"
        ),
    )
    assert chart_art.summary_dict["y_cols"] == [
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
    ]
    spec = chart_art.summary_dict["chart_spec"]
    series_list = spec.get("series") or []
    assert len(series_list) == 4
    series_names = [str(s.get("name") or "") for s in series_list]
    for idx in range(4):
        assert any(f"instBfSinrGain[{idx}]" in nm for nm in series_names), f"Missing stream [{idx}] in {series_names}"
    assert all(len(s.get("data") or []) == 40 for s in series_list)


# ===========================================================================
# REG-P2-04: 1T4R vs 2T4R Sounding-Round Dedup == 50.0% (+ Legacy Parquet)
# ===========================================================================


def test_reg_p2_04_1t4r_vs_2t4r_sounding_round_dedup_50pct(tmp_path: Path) -> None:
    """REG-P2-04: 50 rounds 1T4R (200 rows OFF) + 50 rounds 2T4R (100 rows ON) -> 100 rounds & 50.0% (not 33.3%)."""
    settings, rt = _make_runtime(tmp_path / "ws_p2_04")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "resourceDtxStatus",
        "codeUsrSpfFlag",
        "srsSpfSwitch",
        "isAiranActInd",
        "preSinr",
        "preSinrUeCurr",
        "spfPreSinrThd",
        "codeUsrSpfSw",
        "usrRsrp",
    ]
    rows: list[dict[str, Any]] = []
    base_sec = 12 * 3600

    # 50 rounds of 1T4R (crnti=1001, 4 resources/round = 200 rows, all codeUsrSpfFlag=0)
    for rnd in range(50):
        base_slot = rnd * 40
        for res_id in range(4):
            frm, subf, sid = _slot_to_air_coords(base_slot + res_id)
            rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": _sec_to_hms(base_sec + rnd),
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 1001,
                    "resourceId": res_id,
                    "resourceDtxStatus": 0,
                    "codeUsrSpfFlag": 0,
                    "srsSpfSwitch": 1,
                    "isAiranActInd": 1,
                    "preSinr": 16.0,
                    "preSinrUeCurr": 16.0,
                    "spfPreSinrThd": 10.0,
                    "codeUsrSpfSw": 1,
                    "usrRsrp": -84.0,
                }
            )

    # 50 rounds of 2T4R (crnti=2002, 2 resources/round = 100 rows, all codeUsrSpfFlag=1)
    for rnd in range(50):
        base_slot = rnd * 40 + 10
        for res_id in range(2):
            frm, subf, sid = _slot_to_air_coords(base_slot + res_id)
            rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": _sec_to_hms(base_sec + rnd),
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 2002,
                    "resourceId": res_id,
                    "resourceDtxStatus": 0,
                    "codeUsrSpfFlag": 1,
                    "srsSpfSwitch": 1,
                    "isAiranActInd": 1,
                    "preSinr": 6.0,
                    "preSinrUeCurr": 6.0,
                    "spfPreSinrThd": 10.0,
                    "codeUsrSpfSw": 1,
                    "usrRsrp": -92.0,
                }
            )

    csv_path = _write_csv(tmp_path / "p2_04_1t4r_2t4r.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p2_04", display_name="1T4R-vs-2T4R")

    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        catalog=rt.catalog,
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, _meta):
        phys_cnt, phys_on_pct = con.execute(
            "SELECT COUNT(*), AVG(CASE WHEN codeUsrSpfFlag = 1 THEN 100.0 ELSE 0.0 END) FROM v_l1_srs_valid"
        ).fetchone()
        sr_cnt, sr_on_pct = con.execute(
            "SELECT COUNT(*), AVG(CASE WHEN codeUsrSpfFlag = 1 THEN 100.0 ELSE 0.0 END) FROM v_l1_ue_sounding_round"
        ).fetchone()

    assert int(phys_cnt) == 300
    assert float(phys_on_pct) == pytest.approx(100.0 / 3.0, abs=0.05)
    assert int(sr_cnt) == 100
    assert float(sr_on_pct) == pytest.approx(50.0, abs=1e-6)

    # Verify spf_audit reports sounding_round_on_ratio == 0.50 (NOT 0.3333)
    spf_art = run_stat_tool(
        rt,
        op="domain_workflow",
        dataset_ids=[ds.dataset_id],
        params={"workflow": "spf_audit"},
    )
    assert spf_art.summary_dict["sounding_round_on_ratio"] == pytest.approx(0.5, abs=1e-4)
    assert spf_art.summary_dict["record_on_ratio"] == pytest.approx(1.0 / 3.0, abs=1e-4)

    # Verify pre-Wave-1 legacy Parquet (missing `sounding_round_id` column) falls back gracefully with 0 BinderException
    src_files = rt.db.get_source_files(ds.dataset_id)
    orig_pq = Path(str(src_files[0]["main_parquet"]))
    legacy_pq = tmp_path / "legacy_no_sr_id.parquet"
    tmp_con = duckdb.connect(":memory:")
    try:
        cols_desc = [str(r[0]) for r in tmp_con.execute(f"DESCRIBE SELECT * FROM read_parquet('{orig_pq}')").fetchall()]
        keep_cols = [f'"{c}"' for c in cols_desc if c != "sounding_round_id"]
        tmp_con.execute(
            f"COPY (SELECT {', '.join(keep_cols)} FROM read_parquet('{orig_pq}')) TO '{legacy_pq}' (FORMAT PARQUET)"
        )
    finally:
        tmp_con.close()

    legacy_ds_id = "ds_p2_04_legacy"
    rt.db.upsert_dataset(
        DatasetAsset(dataset_id=legacy_ds_id, display_name="Legacy-NoSR", source_types=["l1_srs"], status="READY")
    )
    rt.db.record_source_file(
        dataset_id=legacy_ds_id,
        file_id="f_legacy",
        source_type="l1_srs",
        original_uri=str(legacy_pq),
        fingerprint="fp_legacy",
        encoding="utf-8",
        file_size_mb=0.01,
        total_rows=300,
        valid_flow_rows=300,
        short_rows=0,
        rejected_rows=0,
        cell_count=1,
        domain_count=1,
        segment_count=2,
        main_parquet=str(legacy_pq),
        arrays_parquet="",
        status="READY",
    )
    with open_session_duckdb(
        rt.db,
        dataset_ids=[legacy_ds_id],
        catalog=rt.catalog,
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con_leg, _meta_leg):
        leg_cnt, leg_on_pct = con_leg.execute(
            "SELECT COUNT(*), AVG(CASE WHEN codeUsrSpfFlag = 1 THEN 100.0 ELSE 0.0 END) FROM v_l1_ue_sounding_round"
        ).fetchone()
    assert int(leg_cnt) == 100
    assert float(leg_on_pct) == pytest.approx(50.0, abs=1e-6)


# ===========================================================================
# REG-P2-05: Steady Handheld Gain Diff -> 0 False Positives for INV-7
# ===========================================================================


def test_reg_p2_05_steady_handheld_gain_diff_zero_false_positive_inv7(tmp_path: Path) -> None:
    """REG-P2-05: Constant 5.5 dB handheld antenna diff & pure-TA/switch queries produce 0 INV-7 false positives."""
    settings, rt = _make_runtime(tmp_path / "ws_p2_05")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "bwpId",
        "freqUserRbNum",
        "usrRsrp",
        "preSinr",
        "taValue",
        "srsSpfSwitch",
        "codeUsrSpfFlag",
    ]
    rows: list[dict[str, Any]] = []
    base_sec = 13 * 3600
    for rnd in range(40):
        base_slot = rnd * 40
        for res_id in range(4):
            frm, subf, sid = _slot_to_air_coords(base_slot + res_id)
            rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": _sec_to_hms(base_sec + rnd // 2),
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 1001,
                    "resourceId": res_id,
                    "bwpId": 0,
                    "freqUserRbNum": 64,
                    "usrRsrp": -83.0 if res_id in (0, 1) else -88.5,
                    "preSinr": 12.0,
                    "taValue": 15,
                    "srsSpfSwitch": 1,
                    "codeUsrSpfFlag": 1,
                }
            )

    csv_path = _write_csv(tmp_path / "p2_05_handheld.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p2_05", display_name="Steady-Handheld")
    mounts = [SessionDatasetMount(session_id="sess_p2_05", dataset_id=ds.dataset_id, alias_label="Steady-Handheld")]

    ws_meta = _snapshot_workspace_metadata(rt, dataset_ids=[ds.dataset_id], mounts=mounts, scope=None)
    disp_sig = ws_meta["subentity_dispersion_signal"]
    assert disp_sig.get("resource_tearing_detected") is False
    assert float(disp_sig.get("p90_spread_db") or 0.0) == pytest.approx(5.5, abs=0.1)
    assert float(disp_sig.get("delta_p50_spread_db") or 0.0) == pytest.approx(0.0, abs=0.1)

    global_rsrp_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT rf_dbm_mean(usrRsrp) AS rsrp_mean, rf_p50(preSinr) AS sinr_p50 FROM v_l1_srs_valid",
        purpose="steady_rsrp_summary",
        mounts=mounts,
    )
    gate_steady = evaluate_layer_a_gate(
        _base_critic_state(
            question="usrRsrp 和 preSinr 覆盖情况怎样？",
            dataset_id=ds.dataset_id,
            artifacts=[global_rsrp_art.model_dump(mode="json")],
            subentity_dispersion_signal=disp_sig,
        )
    )
    assert gate_steady["verdict"] == "PASS"
    assert "INV-7_SUBENTITY_DISPERSION_GUARD" not in gate_steady["triggered_rules"]

    # Even if a tearing dispersion signal is present, pure-TA and pure-switch queries MUST NOT trigger INV-7
    severe_tearing_sig = {
        "delta_p50_spread_db": 37.5,
        "p90_spread_db": 37.5,
        "min_pre_sinr_db": -4.5,
        "resource_tearing_detected": True,
    }
    ta_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT rf_p50(taValue) AS ta_p50, MIN(taValue) AS ta_min, MAX(taValue) AS ta_max FROM v_l1_srs_valid",
        purpose="pure_ta_check",
        mounts=mounts,
    )
    gate_ta = evaluate_layer_a_gate(
        _base_critic_state(
            question="这个小区的 TA 提前量随时间变化如何？",
            dataset_id=ds.dataset_id,
            artifacts=[ta_art.model_dump(mode="json")],
            subentity_dispersion_signal=severe_tearing_sig,
        )
    )
    assert gate_ta["verdict"] == "PASS"
    assert "INV-7_SUBENTITY_DISPERSION_GUARD" not in gate_ta["triggered_rules"]

    sw_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT srsSpfSwitch, COUNT(*) AS cnt FROM v_l1_srs_valid GROUP BY srsSpfSwitch",
        purpose="pure_switch_check",
        mounts=mounts,
    )
    gate_sw = evaluate_layer_a_gate(
        _base_critic_state(
            question="这份数据的 srsSpfSwitch 开关状态分布和 SPF 生效率是多少？",
            dataset_id=ds.dataset_id,
            artifacts=[sw_art.model_dump(mode="json")],
            subentity_dispersion_signal=severe_tearing_sig,
        )
    )
    assert gate_sw["verdict"] == "PASS"
    assert "INV-7_SUBENTITY_DISPERSION_GUARD" not in gate_sw["triggered_rules"]


# ===========================================================================
# REG-P3-01: uwTime Midnight Rollover & Non-Breaker Guard
# ===========================================================================


def test_reg_p3_01_uwtime_midnight_rollover_and_non_breaker_guard(tmp_path: Path) -> None:
    """REG-P3-01: Slash uwDate + cross-midnight uwTime has strictly increasing ts_epoch_ms & non-breaker CAST guard."""
    settings, rt = _make_runtime(tmp_path / "ws_p3_01")

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "taValue",
    ]
    # Continuous air-interface frames crossing 23:59:59 -> 00:00:00 with multi-frame same-second rows
    time_schedule = [
        ("2026/10/11", "23:59:58"),
        ("2026/10/11", "23:59:59"),
        ("2026/10/11", "00:00:00"),
        ("2026/10/11", "00:00:01"),
    ]
    rows: list[dict[str, Any]] = []
    abs_slot = 0
    for udate, utime in time_schedule:
        for k in range(5):
            frm, subf, sid = _slot_to_air_coords(abs_slot)
            rows.append(
                {
                    "uwDate": udate,
                    "uwTime": utime,
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 1001,
                    "taValue": 20 + k,
                }
            )
            abs_slot += 200  # 100 ms spacing (5 frames -> 500 ms per second, continuous across midnight)

    csv_path = _write_csv(tmp_path / "p3_01_midnight.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p3_01", display_name="Midnight-Rollover")

    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        catalog=rt.catalog,
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, _meta):
        trows = con.execute(
            """
            SELECT file_row_id, wall_time_hms, ts_epoch_ms, domain_id
            FROM v_l1_srs_valid
            ORDER BY file_row_id
            """
        ).fetchall()

    assert len(trows) == 20
    # Continuous across midnight without spurious domain split
    assert len({str(r[3]) for r in trows}) == 1
    ts_vals = [float(r[2]) for r in trows]
    for i in range(1, len(ts_vals)):
        assert ts_vals[i] > ts_vals[i - 1], f"ts_epoch_ms regressed at row {i}: {ts_vals[i-1]} -> {ts_vals[i]}"
    hms_vals = [str(r[1]) for r in trows]
    assert "23:59:59" in hms_vals and "00:00:00" in hms_vals
    assert all(_STRICT_HMS_RE.match(h) for h in hms_vals)

    # Running CAST(uwTime AS TIMESTAMP) via run_safe_sql_tool returns non-breaker guard artifact
    guard_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT CAST(uwTime AS TIMESTAMP) FROM v_l1_srs_valid",
        purpose="test_uwtime_cast_guard",
    )
    gsd = guard_art.summary_dict
    assert gsd.get("uwTime_guard") is True
    assert gsd.get("counts_toward_sql_breaker") is False
    guidance = f"{gsd.get('fix_guidance', '')} {gsd.get('message', '')}"
    assert "ts_epoch_ms" in guidance
    assert "wall_time_hms" in guidance


# ===========================================================================
# REG-P3-03: Unmapped Auto-Sentinel Masks 65535, Preserves -1 and 255
# ===========================================================================


def test_reg_p3_03_unmapped_auto_sentinel_masks_65535_preserves_minus1_and_255(tmp_path: Path) -> None:
    """REG-P3-03: UNMAPPED_FIELD auto-sentinel masks ONLY 65535 -> NULL while preserving -1 & 255 (raw keeps 65535)."""
    settings, rt = _make_runtime(tmp_path / "ws_p3_03")

    unmapped_col = "customVendorUnmappedMetric"
    assert rt.catalog.get_field_status(unmapped_col, "l1_srs") == "UNMAPPED_FIELD"

    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        unmapped_col,
    ]
    # 96 clean rows cycling [-1, 5, 10, 255] (24 of each; P99=255 -> 10*P99=2550 < 65535) + 4 sentinel rows of 65535
    pattern = [-1, 5, 10, 255]
    vals = [pattern[i % 4] for i in range(96)] + [65535, 65535, 65535, 65535]
    rows: list[dict[str, Any]] = []
    base_sec = 14 * 3600
    for i, val in enumerate(vals):
        frm, subf, sid = _slot_to_air_coords(i * 20)
        rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": _sec_to_hms(base_sec + i // 10),
                "frmNum": frm,
                "subFrmNum": subf,
                "slotId": sid,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 1001,
                unmapped_col: val,
            }
        )

    csv_path = _write_csv(tmp_path / "p3_03_auto_sentinel.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p3_03", display_name="Unmapped-Sentinel")

    with open_session_duckdb(
        rt.db,
        dataset_ids=[ds.dataset_id],
        catalog=rt.catalog,
        catalog_sentinels=rt.catalog.get_sentinels_map("l1_srs"),
    ) as (con, meta):
        auto_map = meta.get("auto_detected_sentinels") or {}
        assert unmapped_col in auto_map
        assert 65535 in auto_map[unmapped_col]["sentinels"]

        valid_stats = con.execute(
            f"""
            SELECT
                SUM(CASE WHEN "{unmapped_col}" = 65535 THEN 1 ELSE 0 END) AS cnt_65535,
                SUM(CASE WHEN "{unmapped_col}" IS NULL THEN 1 ELSE 0 END) AS cnt_null,
                SUM(CASE WHEN "{unmapped_col}" = -1 THEN 1 ELSE 0 END) AS cnt_m1,
                SUM(CASE WHEN "{unmapped_col}" = 255 THEN 1 ELSE 0 END) AS cnt_255,
                SUM(CASE WHEN "{unmapped_col}" = 5 THEN 1 ELSE 0 END) AS cnt_5,
                SUM(CASE WHEN "{unmapped_col}" = 10 THEN 1 ELSE 0 END) AS cnt_10
            FROM v_l1_srs_valid
            """
        ).fetchone()
        raw_65535 = con.execute(
            f'SELECT SUM(CASE WHEN "{unmapped_col}" = 65535 THEN 1 ELSE 0 END) FROM v_l1_srs_raw'
        ).fetchone()[0]

    assert int(valid_stats[0]) == 0, "65535 must be masked to NULL in v_l1_srs_valid"
    assert int(valid_stats[1]) == 4, "All 4 rows of 65535 must become NULL"
    assert int(valid_stats[2]) == 24, "-1 must be 100% preserved (0 false masking)"
    assert int(valid_stats[3]) == 24, "255 must be 100% preserved (0 false masking)"
    assert int(valid_stats[4]) == 24
    assert int(valid_stats[5]) == 24
    assert int(raw_65535) == 4, "v_l1_srs_raw must retain original 65535 sentinel rows"


# ===========================================================================
# REG-P4-01: emit_chart Zero 50-Row Truncation & 20K Extrema Envelope
# ===========================================================================


def test_reg_p4_01_emit_chart_zero_50row_truncation_and_extrema_envelope(tmp_path: Path) -> None:
    """REG-P4-01: (a) Dual-cell 600+600 emit_chart has zero 50-row truncation & native HMS; (b) 20k preserves MIN/MAX."""
    settings, rt = _make_runtime(tmp_path / "ws_p4_01")

    # Part (a): Dual-cell 101_1 (600 pts) + 302_2 (600 pts) = 1,200 rows
    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "taValue",
    ]
    rows: list[dict[str, Any]] = []
    base_sec = 1 * 3600 + 33 * 60 + 52
    for cell_id, phy_inst, ta_base in ((101, 1, 10), (302, 2, 40)):
        for i in range(600):
            frm, subf, sid = _slot_to_air_coords(i * 20)
            ta_val = ta_base if i < 300 else (ta_base + 18)
            rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": _sec_to_hms(base_sec + i // 10),
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": cell_id,
                    "l2PhyCellInst": phy_inst,
                    "crnti": 1001,
                    "taValue": ta_val,
                }
            )

    csv_path = _write_csv(tmp_path / "p4_01_dualcell_1200.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p4_01", display_name="DualCell-1200")

    sql_art = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT ts_epoch_ms, wall_time_hms, frmNum, slotId, cell_key, taValue FROM v_l1_srs_valid ORDER BY ts_epoch_ms",
        purpose="dual_cell_ta_series",
    )
    # Confirm SQL preview rows are truncated, yet emit_chart(source_artifact_id=...) streams all 1,200 rows from DuckDB
    assert len(sql_art.sample_rows) <= 50

    chart_art = run_emit_chart(
        rt,
        dataset_ids=[ds.dataset_id],
        chart_type="scatter",
        title="双小区 TA 时序散点图",
        x_col="ts_epoch_ms",
        y_cols=["taValue"],
        facet_col="cell_key",
        source_artifact_id=sql_art.artifact_id,
        prior_artifacts=[sql_art],
    )
    assert chart_art.summary_dict["source_mode"] == "source_artifact_sql"
    spec = chart_art.summary_dict["chart_spec"]
    series_by_name = {str(s["name"]): s["data"] for s in (spec.get("series") or [])}
    assert "101_1" in series_by_name and "302_2" in series_by_name
    assert len(series_by_name["101_1"]) == 600, f"Expected 600 pts for 101_1, got {len(series_by_name['101_1'])}"
    assert len(series_by_name["302_2"]) == 600, f"Expected 600 pts for 302_2, got {len(series_by_name['302_2'])}"

    regime_digest = chart_art.summary_dict.get("regime_digest") or {}
    assert regime_digest.get("series_count") == 2
    digest_json = json.dumps(regime_digest, ensure_ascii=False)
    assert not _FAKE_MS_RE.search(digest_json), f"regime_digest must use native HH:MM:SS without .mmm: {digest_json}"
    assert re.search(r"\d{2}:\d{2}:\d{2}", digest_json)

    # Part (b): 20,000-point single series with injected global MIN spike & global MAX spike
    injected_min = -987.25
    injected_max = 1234.75
    rows_20k = [{"idx": i, "val": 50.0 + (i % 7) * 0.1} for i in range(20_000)]
    rows_20k[7_777]["val"] = injected_min
    rows_20k[15_555]["val"] = injected_max

    spec_20k = build_custom_chart_spec(
        rows_20k,
        chart_type="scatter",
        title="20K Extrema Envelope",
        x_col="idx",
        y_cols=["val"],
    )
    assert spec_20k["meta"]["downsampled"] is True
    pts_20k = spec_20k["series"][0]["data"]
    assert len(pts_20k) <= MAX_POINTS_PER_SERIES == 2500
    y_vals = [float(p[1]) for p in pts_20k]
    assert min(y_vals) == pytest.approx(injected_min, abs=1e-6)
    assert max(y_vals) == pytest.approx(injected_max, abs=1e-6)


# ===========================================================================
# REG-P3-02: Unmapped Long-Tail Sentinel Pollution -> SUPERSEDED_TAINTED (Wave 2)
# ===========================================================================


def test_reg_p3_02_raw_to_valid_supersedes_tainted_mean_and_forbids_polluted_value(tmp_path: Path) -> None:
    """REG-P3-02: Unmapped long-tail column contains 8% 65535 sentinels (raw mean 5264.68 vs clean mean 23.78).
    Step 1 queries v_l1_srs_raw -> polluted 5264.68; Step 2 queries v_l1_srs_valid -> clean 23.78.
    supersede_tainted_claims marks old claim SUPERSEDED_TAINTED, and Verifier 3.0 blocks any draft mentioning 5264.68
    so final report_markdown & chat_summary contain 23.78 and NEVER 5264.68."""
    from srs_agent.agent.harness_nodes import supersede_tainted_claims
    from srs_agent.agent.synthesizer import synthesize_v70_report
    from srs_agent.schemas import ConclusionProposal

    settings, rt = _make_runtime(tmp_path / "ws_p3_02")
    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "extLongTailMetric",
    ]
    rows: list[dict[str, Any]] = []
    # 92 clean rows around 23.78 + 8 sentinel rows of 65535 => raw mean = (92*23.78 + 8*65535)/100 = 5264.6776 ≈ 5264.68
    base_sec = 2 * 3600
    for i in range(100):
        frm, subf, sid = _slot_to_air_coords(i * 20)
        val = 65535 if i < 8 else 23.78
        rows.append(
            {
                "uwDate": "2026/10/11",
                "uwTime": _sec_to_hms(base_sec + i // 10),
                "frmNum": frm,
                "subFrmNum": subf,
                "slotId": sid,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 10001,
                "extLongTailMetric": val,
            }
        )

    csv_path = _write_csv(tmp_path / "p3_02_longtail.csv", fields, rows)
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=settings,
        db=rt.db,
        dataset_id="ds_p3_02",
        display_name="LongTail-65535",
    )

    # Step 1: unfiltered query on v_l1_srs_raw -> polluted mean ~5264.68
    art_raw = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT ROUND(AVG(extLongTailMetric), 2) AS avg_extLongTailMetric FROM v_l1_srs_raw",
        purpose="check raw long tail metric mean",
    )
    # Step 2: clean query on v_l1_srs_valid -> clean mean 23.78
    art_valid = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql="SELECT ROUND(AVG(extLongTailMetric), 2) AS avg_extLongTailMetric FROM v_l1_srs_valid",
        purpose="check valid long tail metric mean",
    )

    claim_registry: dict[str, Any] = {}
    for art in (art_raw, art_valid):
        for k, cm in art.claimable_metrics.items():
            claim_registry[f"{art.artifact_id}::{k}"] = cm
    forbidden_tainted: list[dict[str, Any]] = []
    superseded = supersede_tainted_claims(claim_registry, forbidden_tainted)

    assert superseded, "Expected raw polluted claim (~5264.68) to be marked SUPERSEDED_TAINTED"
    tainted_vals = [float(x["value"]) for x in forbidden_tainted]
    assert any(abs(v - 5264.68) < 0.05 for v in tainted_vals), f"Expected 5264.68 in forbidden_tainted: {tainted_vals}"
    assert any(
        cm.status == "ACTIVE" and abs(float(cm.value) - 23.78) < 0.01
        for cm in claim_registry.values()
        if cm.value is not None
    )

    # Simulate live LLM that tries on attempt 0 to cite "清洗前均值为 5264.68，清洗后为 23.78"
    # -> Verifier 3.0 Pass 1 MUST veto it and trigger 1 targeted repair -> attempt 1 drops 5264.68!
    class _TaintedThenCleanLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            if self.calls == 1:
                return {
                    "report_markdown": "### 扩展指标均值\n- 清洗前均值为 5264.68，清洗后活跃净均值为 23.78。",
                    "chat_summary": "- 清洗前均值 5264.68，清洗后为 23.78。",
                }
            return {
                "report_markdown": "### 扩展指标均值\n- 剔除 65535 硬件哨兵后，实测该长尾扩展列活跃净均值为 23.78。",
                "chat_summary": "- 剔除硬件哨兵后，实测长尾扩展列净均值为 23.78。",
            }

    llm = _TaintedThenCleanLLM()
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_p3_02",
            "question": "计算 extLongTailMetric 的均值",
            "assembled_context": {
                "forbidden_tainted_values": forbidden_tainted,
                "mounted_sources": ["l1_srs"],
            },
        },
        llm_client=llm,
        claim_registry=claim_registry,
        artifacts=[art_raw, art_valid],
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["剔除硬件哨兵后扩展列均值为 23.78。"],
        ),
        telemetry_out=tel,
    )

    assert tel["repair_attempts"] == 1
    assert "23.78" in rep.direct_answer and "23.78" in rep.chat_summary
    assert "5264.68" not in rep.direct_answer
    assert "5264.68" not in rep.chat_summary
    assert "5264.68" not in rep.rendered_markdown


# ===========================================================================
# REG-P7-01: OM-01 Top-3 CRNTI & OM-16 01:30:45 Zero-Repair + Pure Chinese Fallback
# ===========================================================================


def test_reg_p7_01_om01_om16_zero_repair_and_zero_english_fallback(tmp_path: Path) -> None:
    """REG-P7-01:
    1) OM-01 Top-3 CRNTI (10001, 10002, 10003) & OM-16 BWP switch wall_time_hms (01:30:45)
       pass natural-Chinese Verifier 3.0 on first attempt (repair_attempts == 0) with 0 deletions;
    2) Forced fallback path produces 0 English SQL purpose words in direct_answer & chat_summary."""
    from srs_agent.agent.synthesizer import synthesize_v70_report
    from srs_agent.schemas import ConclusionProposal

    settings, rt = _make_runtime(tmp_path / "ws_p7_01")
    fields = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "bwpId",
        "preSinr",
    ]
    rows: list[dict[str, Any]] = []
    # 01:30:44 (bwpId=0) -> 01:30:45 (bwpId=1) across crnti 10001, 10002, 10003
    for idx, (cr, sinr) in enumerate(((10001, 6.5), (10002, 8.2), (10003, 11.4))):
        for step in range(4):
            frm, subf, sid = _slot_to_air_coords((idx * 4 + step) * 20)
            hms = "01:30:44" if step < 2 else "01:30:45"
            bwp = 0 if step < 2 else 1
            rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": hms,
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": cr,
                    "bwpId": bwp,
                    "preSinr": sinr,
                }
            )

    csv_path = _write_csv(tmp_path / "p7_01_om.csv", fields, rows)
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=settings,
        db=rt.db,
        dataset_id="ds_p7_01",
        display_name="OM01-OM16",
    )

    art_top3 = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql=(
            "SELECT crnti, ROUND(MEDIAN(preSinr), 2) AS preSinr_p50, COUNT(*) AS cnt "
            "FROM v_l1_srs_valid GROUP BY crnti ORDER BY preSinr_p50 ASC LIMIT 3"
        ),
        purpose="find top 3 worst preSinr crnti users",
    )
    art_bwp = run_safe_sql_tool(
        rt,
        dataset_ids=[ds.dataset_id],
        sql=(
            "SELECT MIN(wall_time_hms) AS switch_hms, MIN(bwpId) AS bwp_id, COUNT(*) AS cnt "
            "FROM v_l1_srs_valid WHERE bwpId = 1"
        ),
        purpose="locate exact BWP switch wall_time_hms timestamp",
    )

    # Confirm Auto-Claim 2.0 did not leak English SQL purpose into ClaimableMetric.label
    for art in (art_top3, art_bwp):
        for cm in art.claimable_metrics.values():
            assert "find top 3" not in cm.label
            assert "locate exact BWP" not in cm.label

    class _NaturalDirectLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            return {
                "report_markdown": (
                    "### Top-3 目标用户与 BWP 切换时刻核查\n"
                    "- 实测 Top-3 目标用户依次为 10001（preSinr 中位数 6.5 dB）、10002（8.2 dB）与 10003（11.4 dB）。\n"
                    "- BWP 切换至 BWP 1 的精确墙钟时刻为 01:30:45。\n"
                ),
                "chat_summary": (
                    "- Top-3 用户 10001、10002、10003 的 preSinr 中位数分别为 6.5 dB、8.2 dB、11.4 dB。\n"
                    "- BWP 切换精确时刻为 01:30:45。"
                ),
            }

    tel_ok: dict[str, Any] = {}
    llm_ok = _NaturalDirectLLM()
    rep_ok = synthesize_v70_report(
        {
            "analysis_id": "ana_p7_01_ok",
            "question": "列出 preSinr 最低的 Top-3 crnti，并定位 BWP 切换精确时刻",
            "assembled_context": {"mounted_sources": ["l1_srs"]},
        },
        llm_client=llm_ok,
        artifacts=[art_top3, art_bwp],
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["已定位 Top-3 用户及 01:30:45 切换时刻。"],
        ),
        telemetry_out=tel_ok,
    )
    assert tel_ok["repair_attempts"] == 0
    assert llm_ok.calls == 1
    for expected in ("10001", "10002", "10003", "01:30:45", "6.5", "8.2", "11.4"):
        assert expected in rep_ok.direct_answer
        assert expected in rep_ok.chat_summary

    # Part (2): Forced fallback path must contain 0 English SQL purpose words
    class _AlwaysFailLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": "### 幻觉\n- 虚构指标 999.9 dB。",
                "chat_summary": "- 虚构指标 999.9 dB。",
            }

    rep_fb = synthesize_v70_report(
        {
            "analysis_id": "ana_p7_01_fb",
            "question": "列出 preSinr 最低的 Top-3 crnti，并定位 BWP 切换精确时刻",
            "assembled_context": {"mounted_sources": ["l1_srs"]},
        },
        llm_client=_AlwaysFailLLM(),
        artifacts=[art_top3, art_bwp],
        max_repairs=1,
    )
    assert rep_fb.stop_reason == "VERIFIER_FALLBACK_DETERMINISTIC_TABLE"
    for bad_en in ("find top 3", "locate exact BWP", "worst preSinr", "wall_time_hms timestamp"):
        assert bad_en not in rep_fb.direct_answer
        assert bad_en not in rep_fb.chat_summary
    assert not re.search(r"[A-Za-z]{3,}\s+[A-Za-z]{3,}\s+[A-Za-z]{3,}", rep_fb.chat_summary), (
        f"English prose leaked into fallback chat_summary: {rep_fb.chat_summary}"
    )


# ===========================================================================
# Wave 3 Regression Cases: REG-P5-01, REG-P6-01, REG-P6-02, REG-P8-01
# ===========================================================================


def test_reg_p5_01_wide_table_metadata_pruning_polarity_deadband_and_switches(tmp_path: Path) -> None:
    """REG-P5-01: 4,186-col Parquet with 3,900 empty/constant cols pruned in 0ms metadata pass;
    catches col #1850 jump & instBfSinrGain[2..3] drop, judges srsUeNiDb -5 dB as IMPROVED,
    filters 0.05 dB jitter as NEGLIGIBLE_DRIFT, and confirms 0 static switch flips.
    """
    settings, rt = _make_runtime(tmp_path / "ws_p5_01")

    # Build a synthetic 4,186-col Parquet directly via DuckDB (zero pyarrow dep, <0.5s)
    n_rows = 40
    pq_dir = settings.parquet_dir / "ds_p5_01"
    pq_dir.mkdir(parents=True, exist_ok=True)
    main_pq = pq_dir / "main_wide_4186.parquet"

    select_parts: list[str] = [
        "'ds_p5_01' AS dataset_id",
        "'f_p5_01' AS file_id",
        "CAST(i + 1 AS BIGINT) AS file_row_id",
        "'VALID_FLOW' AS flow_status",
        "'OK' AS csv_structure_status",
        "'101_1' AS domain_id",
        "'101_1' AS cell_key",
        "CAST(1001 AS BIGINT) AS crnti",
        "'2026-10-11' AS uwDate",
        "PRINTF('01:33:%02d', 50 + (i // 10)) AS uwTime",
        "CAST(196 + (i // 10) AS INTEGER) AS frmNum",
        "CAST((i % 10) // 2 AS INTEGER) AS subFrmNum",
        "CAST(i % 2 AS INTEGER) AS slotId",
        "CAST(196 * 20 + i * 2 AS BIGINT) AS radio_slot",
        "CAST(i % 4 AS INTEGER) AS resourceId",
        "CAST(1 AS INTEGER) AS bwpId",
        "CAST(1 AS INTEGER) AS srsSpfSwitch",
        "CAST(64 AS INTEGER) AS freqUserRbNum",
        "CASE WHEN i < 20 OR (i % 4) IN (0, 1) THEN -83.0 ELSE -120.5 END AS usrRsrp",
        # srsUeNiDb drops -5 dB after t0 -> LOWER_IS_BETTER => IMPROVED (not DEGRADED!)
        "CASE WHEN i < 20 THEN -108.0 ELSE -113.0 END AS srsUeNiDb",
        # preSinr has tiny 0.05 dB jitter -> strictly inside deadband => NEGLIGIBLE_DRIFT!
        "CASE WHEN i < 20 THEN 15.00 ELSE 15.05 END AS preSinr",
        "8.2 AS \"instBfSinrGain[0]\"",
        "8.0 AS \"instBfSinrGain[1]\"",
        "CASE WHEN i < 20 THEN 7.8 ELSE -1.4 END AS \"instBfSinrGain[2]\"",
        "CASE WHEN i < 20 THEN 7.6 ELSE -1.8 END AS \"instBfSinrGain[3]\"",
    ]
    for idx in range(4161):
        if idx == 1850:
            select_parts.append("CASE WHEN i < 20 THEN 10.0 ELSE 42.5 END AS phys_col_1850")
        elif idx < 2000:
            select_parts.append(f"CAST(0 AS INTEGER) AS const_pad_{idx:04d}")
        elif idx < 3950:
            select_parts.append(f"CAST(NULL AS DOUBLE) AS empty_pad_{idx:04d}")
        else:
            select_parts.append(f"CAST(128 + (i % 4) AS INTEGER) AS tlv{idx}_len")

    assert len(select_parts) == 4186
    with duckdb.connect(":memory:") as wcon:
        wcon.execute(
            f"COPY (SELECT {', '.join(select_parts)} FROM range({n_rows}) t(i)) "
            f"TO '{main_pq.as_posix()}' (FORMAT PARQUET)"
        )

    ds = DatasetAsset(
        dataset_id="ds_p5_01",
        display_name="Wide4186",
        source_types=["l1_srs"],
        row_count=n_rows,
        status="READY",
    )
    rt.db.upsert_dataset(ds)
    rt.db.record_source_file(
        file_id="f_p5_01",
        dataset_id="ds_p5_01",
        source_type="l1_srs",
        original_uri="wide_4186.csv",
        fingerprint="fp_p5_01",
        encoding="utf-8",
        file_size_mb=0.5,
        total_rows=n_rows,
        valid_flow_rows=n_rows,
        short_rows=0,
        rejected_rows=0,
        cell_count=1,
        domain_count=1,
        segment_count=1,
        main_parquet=str(main_pq),
        arrays_parquet="",
        status="READY",
    )
    mounts = [SessionDatasetMount(session_id="s_p5_01", dataset_id="ds_p5_01", role_arm="SINGLE")]

    # Step 1: Anchor changepoint on instBfSinrGain (auto-expands [0..3], locks t0=01:33:52)
    anc_art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=["ds_p5_01"],
        params={"metric_col": "instBfSinrGain"},
        mounts=mounts,
    )
    anchor_dict = anc_art.summary_dict["anchor"]
    assert anchor_dict["changepoint_wall_hms"] == "01:33:52"
    assert "SFN 198" in str(anchor_dict["changepoint_sfn_slot"])
    assert len(anc_art.summary_dict.get("child_chart_artifact_ids") or []) >= 1

    # Step 2: Scan t0 switches & 4,186-col co-mutations with 0ms Parquet metadata pre-pruning
    scan_art = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=["ds_p5_01"],
        params={"anchor": anchor_dict},
        mounts=mounts,
    )
    sd = scan_art.summary_dict
    prune = sd["metadata_pruning_stats"]
    assert prune["used_parquet_metadata"] is True
    assert prune["total_columns"] >= 4186
    assert prune["pruned_empty_or_constant"] >= 3900
    assert prune["scanned_active_columns"] < 100  # NEVER projected 4,186 cols!
    assert sd["active_switch_flips_total"] == 0

    comut_by_col = {x["column"]: x for x in sd["top_comutations"]}
    inv_by_col = {x["column"]: x for x in sd["key_invariants"]}
    assert "phys_col_1850" in comut_by_col
    assert "instBfSinrGain[2]" in comut_by_col
    assert comut_by_col["instBfSinrGain[2]"]["verdict"] == "DEGRADED"
    # srsUeNiDb dropped -5 dB -> LOWER_IS_BETTER => IMPROVED (never DEGRADED!)
    assert "srsUeNiDb" in comut_by_col
    assert comut_by_col["srsUeNiDb"]["verdict"] == "IMPROVED"
    # preSinr 0.05 dB jitter -> strictly NEGLIGIBLE_DRIFT (excluded from top_comutations!)
    assert "preSinr" not in comut_by_col
    assert "preSinr" in inv_by_col


def test_reg_p6_01_both_refuted_direct_and_colloquial_and_inboundary_passthrough(tmp_path: Path) -> None:
    """REG-P6-01: Direct & keyword-free colloquial phrasings both activate USER_TRIGGERED_HYPOTHESIS_AUDIT,
    output BOTH_REFUTED dual-refutation banner, and pass Verifier 3.0 InBoundaryGuard without false deletion.
    """
    from srs_agent.agent.critic_gate import classify_boundary_mode
    from srs_agent.agent.synthesizer import synthesize_v70_report
    from srs_agent.schemas import ConclusionProposal, PremiseVerdict
    from srs_agent.verifier import verify_natural_report_dual_ledger

    settings, rt = _make_runtime(tmp_path / "ws_p6_01")
    fields = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId",
        "logicCellId", "l2PhyCellInst", "crnti", "resourceId",
        "bwpId", "srsSpfSwitch", "freqUserRbNum",
        "usrRsrp", "srsUeNiDb", "preSinr",
    ]
    rows: list[dict[str, Any]] = []
    base_sec = 1 * 3600 + 33 * 60 + 50
    for rnd in range(30):
        frm, subf, sid = _slot_to_air_coords(rnd * 20)
        for rid in range(4):
            rsrp = -83.0 if (rnd < 15 or rid in (0, 1)) else -120.5
            rows.append(
                {
                    "uwDate": "2026/10/11",
                    "uwTime": _sec_to_hms(base_sec + rnd // 2),
                    "frmNum": frm,
                    "subFrmNum": subf,
                    "slotId": sid,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 1001,
                    "resourceId": rid,
                    "bwpId": 1,
                    "srsSpfSwitch": 1,
                    "freqUserRbNum": 64,
                    "usrRsrp": rsrp,
                    "srsUeNiDb": -112.0,
                    "preSinr": 16.0 if rsrp > -90 else -5.0,
                }
            )
    csv_path = _write_csv(tmp_path / "p6_01.csv", fields, rows)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_p6_01", display_name="P6-01")
    mounts = [SessionDatasetMount(session_id="s_p6_01", dataset_id=ds.dataset_id, role_arm="SINGLE")]

    # Both direct and keyword-free colloquial phrasings MUST trigger USER_TRIGGERED_HYPOTHESIS_AUDIT
    q_direct = "这个 RSRP 变化是由开关变化引起，还是外界环境影响？"
    q_colloquial = "排除配置后，倾向于是空口传播链路问题，或者对端发过来的信号少了两路？"
    assert classify_boundary_mode(q_direct, ["l1_srs"]) == "USER_TRIGGERED_HYPOTHESIS_AUDIT"
    assert classify_boundary_mode(q_colloquial, ["l1_srs"]) == "USER_TRIGGERED_HYPOTHESIS_AUDIT"

    anc_art = run_stat_tool(rt, op="anchor_anomaly_window", dataset_ids=[ds.dataset_id], params={"metric_col": "usrRsrp"}, mounts=mounts)
    scan_art = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds.dataset_id],
        params={"anchor": anc_art.summary_dict["anchor"]},
        mounts=mounts,
    )
    pa_dict = scan_art.summary_dict["physics_audit"]
    assert pa_dict["both_refuted"] is True
    assert pa_dict["INV-PHY-1_partial_resource_split"]["refutes_external_environment"] is True
    assert pa_dict["INV-PHY-3_static_switches_zero_flip"]["refutes_switch_change"] is True

    # Critic gate enforces BOTH_REFUTED when proposal omits it under USER_TRIGGERED_HYPOTHESIS_AUDIT
    gate_missing = evaluate_layer_a_gate(
        {
            "question": q_direct,
            "user_query": q_direct,
            "boundary_mode": "USER_TRIGGERED_HYPOTHESIS_AUDIT",
            "datasets": [{"dataset_id": ds.dataset_id}],
            "artifacts": [anc_art.model_dump(mode="json"), scan_art.model_dump(mode="json")],
            "claim_registry": {k: v.model_dump(mode="json") for k, v in scan_art.claimable_metrics.items()},
            "conclusion_proposal": ConclusionProposal(
                conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
                summary_points=["可能是外界环境影响。"],
            ).model_dump(mode="json"),
        }
    )
    assert gate_missing["verdict"] == "LOOPBACK_TO_PLANNER"
    assert any("INV-6" in r for r in gate_missing["triggered_rules"])

    # With BOTH_REFUTED verdict, synthesizer emits dual-refutation banner AND Verifier 3.0 passes it!
    prop_ok = ConclusionProposal(
        conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
        summary_points=["主动配置开关翻转 0 次，同时 resourceId 0/1 完好且底噪平稳，两项假设均被表内实测证伪。"],
        premise_verdicts=[
            PremiseVerdict(
                premise_id="p_dual",
                premise_text="开关变化 vs 外界环境影响",
                expected_direction="EXISTS",
                verified_claim_id="switches.active_flips_total",
                actual_numeric_value=0,
                verdict="BOTH_REFUTED",
            )
        ],
    )
    gate_ok = evaluate_layer_a_gate(
        {
            "question": q_direct,
            "user_query": q_direct,
            "boundary_mode": "USER_TRIGGERED_HYPOTHESIS_AUDIT",
            "datasets": [{"dataset_id": ds.dataset_id}],
            "artifacts": [anc_art.model_dump(mode="json"), scan_art.model_dump(mode="json")],
            "claim_registry": {k: v.model_dump(mode="json") for k, v in scan_art.claimable_metrics.items()},
            "conclusion_proposal": prop_ok.model_dump(mode="json"),
        }
    )
    assert gate_ok["verdict"] == "PASS"

    class _BothRefutedLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": (
                    "### 双证伪裁决\n"
                    "- 主动配置开关翻转为 0 次，排除开关变化；同频 resourceId 0/1 功率完好且底噪平稳，排除外界传播环境恶化。\n"
                    "- 终端发射硬件与前级 MARP 内部寄存器不在当前数据表观测范围内，不做越界定论。"
                ),
                "chat_summary": "主动开关 0 次翻转且同频局部资源完好，双证伪（BOTH_REFUTED）：既非开关变化亦非外界环境，终端与前级硬件超出当前表观测范围。",
            }

    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_p6_01",
            "question": q_colloquial,
            "assembled_context": {
                "boundary_mode": "USER_TRIGGERED_HYPOTHESIS_AUDIT",
                "mounted_sources": ["l1_srs"],
            },
        },
        llm_client=_BothRefutedLLM(),
        artifacts=[anc_art, scan_art],
        conclusion_proposal=prop_ok,
        telemetry_out=tel,
    )
    assert tel["repair_attempts"] == 0
    assert "BOTH_REFUTED" in rep.direct_answer
    assert "终端" in rep.direct_answer and "MARP" in rep.direct_answer  # NOT killed by InBoundaryGuard!

    # Sanity-check Verifier 3.0 directly under USER_TRIGGERED_HYPOTHESIS_AUDIT
    v_res = verify_natural_report_dual_ledger(
        rep.direct_answer,
        claims=[],
        boundary_mode="USER_TRIGGERED_HYPOTHESIS_AUDIT",
        mounted_sources=["l1_srs"],
    )
    assert not any("IN_BOUNDARY" in str(d) for d in v_res["diagnostics"])


def test_reg_p6_02_in_table_binary_choice_stays_strict_observable() -> None:
    """REG-P6-02: In-table binary factor attribution stays STRICT_OBSERVABLE_ONLY (no false out-of-boundary mode)."""
    from srs_agent.agent.critic_gate import classify_boundary_mode

    assert (
        classify_boundary_mode(
            "preSinr 下滑主要受信号衰减影响，还是受底噪干扰抬升影响？",
            ["l1_srs"],
        )
        == "STRICT_OBSERVABLE_ONLY"
    )
    assert (
        classify_boundary_mode(
            "速率下降是因为 PRB 少了还是 MCS 掉了？",
            ["l2_537"],
        )
        == "STRICT_OBSERVABLE_ONLY"
    )


def test_reg_p8_01_ab_confounder_multiturn_dual_arm_lock_and_refutation(tmp_path: Path) -> None:
    """REG-P8-01: T1 A/B comparison with +12 dB NI confounder -> T2 colloquial follow-up preserves
    locked_arms (Arm A & Arm B) and refutes direct negative feature gain conclusion.
    """
    from srs_agent.agent.critic_gate import classify_boundary_mode
    from srs_agent.agent.memory import sync_focus_state_25_on_turn
    from srs_agent.schemas import FocusFrame, InvestigationPlan, PrimaryIntent, SessionWorkingMemory

    settings, rt = _make_runtime(tmp_path / "ws_p8_01")
    fields = ["uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti", "usrRsrp", "srsUeNiDb", "preSinr"]

    rows_a: list[dict[str, Any]] = []
    rows_b: list[dict[str, Any]] = []
    for i in range(40):
        frm, subf, sid = _slot_to_air_coords(i * 20)
        # Arm A: low NI (-116 dBm), preSinr=18 dB; Arm B: high NI (-104 dBm, +12 dB confounder), preSinr=8 dB
        # Within same NI stratum (-110 dBm for 10 samples each), Arm B actually outperforms Arm A!
        if i < 30:
            ni_a, sinr_a = -116.0, 18.0
            ni_b, sinr_b = -104.0, 8.0
        else:
            ni_a, sinr_a = -110.0, 11.0
            ni_b, sinr_b = -110.0, 13.5
        base_r = {"uwDate": "2026/10/11", "uwTime": _sec_to_hms(3600 + i), "frmNum": frm, "subFrmNum": subf, "slotId": sid, "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "usrRsrp": -85.0}
        rows_a.append({**base_r, "srsUeNiDb": ni_a, "preSinr": sinr_a})
        rows_b.append({**base_r, "srsUeNiDb": ni_b, "preSinr": sinr_b})

    csv_a = _write_csv(tmp_path / "p8_arm_a.csv", fields, rows_a)
    csv_b = _write_csv(tmp_path / "p8_arm_b.csv", fields, rows_b)
    ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_p8_a", display_name="ArmA")
    ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, dataset_id="ds_p8_b", display_name="ArmB")
    mounts = [
        SessionDatasetMount(session_id="s_p8", dataset_id=ds_a.dataset_id, role_arm="A"),
        SessionDatasetMount(session_id="s_p8", dataset_id=ds_b.dataset_id, role_arm="B"),
    ]

    # T1: Confounder audit detects srsUeNiDb imbalance (+12 dB) & Simpson reversal
    audit_art = run_stat_tool(
        rt,
        op="audit_confounders",
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        params={
            "view": "v_l1_srs_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_metric": "preSinr",
            "candidate_confounders": ["srsUeNiDb", "usrRsrp"],
        },
        mounts=mounts,
    )
    assert "srsUeNiDb" in audit_art.summary_dict["imbalanced_confounders"]
    assert audit_art.summary_dict["simpson_reversal"] is True

    # FocusState 2.5 locks Arm A & Arm B across T1 -> T2 colloquial follow-up
    mem = SessionWorkingMemory(
        session_id="s_p8",
        active_plan=InvestigationPlan(
            session_id="s_p8",
            title="A/B 特性收益对比",
            problem_statement="对比 A、B 两组 SINR",
            root_question="对比 A、B 两组 SINR",
            focus=FocusFrame(primary_intent=PrimaryIntent.AB_COMPARISON),
        ),
    )
    sync_focus_state_25_on_turn(
        mem,
        "对比 A、B 两组下行吞吐与 SINR",
        session_id="s_p8",
        turn_id="t1",
        locked_arms={"A": ds_a.dataset_id, "B": ds_b.dataset_id},
    )
    assert mem.active_plan is not None
    assert mem.active_plan.locked_arms == {"A": ds_a.dataset_id, "B": ds_b.dataset_id}

    t2_q = "这种情况下能直接定性开启特性导致负收益吗？"
    assert classify_boundary_mode(t2_q, ["l1_srs"]) == "USER_TRIGGERED_HYPOTHESIS_AUDIT"
    sync_focus_state_25_on_turn(
        mem,
        t2_q,
        session_id="s_p8",
        turn_id="t2",
        locked_arms=mem.active_plan.locked_arms,
        user_restricted_single_arm=False,
    )
    assert mem.active_plan.locked_arms == {"A": ds_a.dataset_id, "B": ds_b.dataset_id}


