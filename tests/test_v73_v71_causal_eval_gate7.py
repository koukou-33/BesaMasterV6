"""Gate 7 Unit & Smoke Tests for BesaMaster v7.1 Causal & Dual-Mode Boundary Eval Runner (`evals/run_v71_causal_eval.py`)
and `srs-agent eval-v71` CLI wiring.

Verifies:
1. Zero imports of `evals` / `scipy` / `numpy` anywhere inside `src/srs_agent/`.
2. `evals/run_v71_causal_eval.py --mode mock` passes 100% across all 8 deterministic scenarios
   (`CE-01 ~ CE-08`) x 4-way phrasing perturbations (`V1_DIRECT`, `V2_COLLOQUIAL`, `V3_MULTITURN`, `V4_TRAP`)
   = 32/32 positive checks AND 32/32 sabotaged negative checks caught.
3. Real ETL, DuckDB views, causal probes (`anchor_anomaly_window`, `decompose_window_contrast`,
   `scan_t0_switches_and_comutations`), `audit_confounders`, `emit_chart`, FocusState 2.5 lifecycle,
   and Verifier 3.0 oracle invariants hold end-to-end.
4. `srs-agent eval-v71` CLI subcommand invokes the runner without importing `evals` in `src/srs_agent/`,
   writes JSON + Markdown reports, supports `--scenarios`/`--variants`, and exits non-zero on failure.
5. `--mode live` enforces credential checks cleanly and live-mode scorer validates numeric truth,
   boundary verdicts, chart completeness, dual-arm lock, and zero English SQL purpose leak.
"""

from __future__ import annotations

import ast
import json
import sys
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from evals import run_v71_causal_eval as v71_eval
from srs_agent.app import cli as srs_cli


def test_zero_forbidden_imports_in_src_srs_agent() -> None:
    """Hard constraint: zero imports of evals / scipy / numpy inside src/srs_agent/."""
    src_root = REPO_ROOT / "src" / "srs_agent"
    forbidden = {"evals", "scipy", "numpy"}
    violations: list[str] = []

    for py_file in sorted(src_root.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    if top in forbidden:
                        violations.append(f"{py_file.relative_to(REPO_ROOT)}:{node.lineno} import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                mod = (node.module or "").split(".", 1)[0]
                if mod in forbidden:
                    violations.append(f"{py_file.relative_to(REPO_ROOT)}:{node.lineno} from {node.module}")

    assert violations == [], f"Forbidden imports detected in src/srs_agent/: {violations}"


def test_v71_causal_eval_mock_100pct_all_32_cells_and_sabotage(tmp_path: Path) -> None:
    """Gate 7: --mode mock exercises real ETL, DuckDB, causal probes, BoundaryMode, Verifier 3.0 & 32/32 sabotage checks."""
    report = v71_eval.run_v71_causal_eval(
        mode="mock",
        cache_dir=tmp_path / "v71_gate7_cache",
    )
    summary = report["summary"]

    assert summary["mode"] == "mock"
    assert summary["gate7_passed"] is True, f"Gate 7 mock failed: {report['results']}"
    assert summary["scenarios_planned"] == 8
    assert summary["cells_planned"] == 32
    assert summary["cells_run"] == 32
    assert summary["overall_pass_count"] == 32
    assert summary["overall_pass_rate"] == 1.0
    assert summary["scenarios_all_green"] == 8
    assert summary["english_leak_count"] == 0

    for sid in v71_eval.SCENARIO_IDS:
        sc_stat = summary["by_scenario"][sid]
        assert sc_stat["passed"] == 4 and sc_stat["total"] == 4
        assert sc_stat["pass_rate"] == 1.0
        assert sc_stat["all_variants_passed"] is True

    for vid in v71_eval.PERTURBATION_VARIANTS:
        v_stat = summary["by_variant"][vid]
        assert v_stat["passed"] == 8 and v_stat["total"] == 8
        assert v_stat["pass_rate"] == 1.0

    msc = summary["mock_self_check"]
    assert msc["perfect_passed"] == 32
    assert msc["perfect_total"] == 32
    assert msc["sabotaged_caught"] == 32
    assert msc["sabotaged_total"] == 32
    assert msc["all_self_checks_passed"] is True

    # Verify real DuckDB + causal probe engine invariants recorded in oracles
    oracles = report["oracles"]
    assert oracles["CE-01"]["probe_facts"]["anomalous_streams"] == [2, 3]
    assert oracles["CE-01"]["probe_facts"]["anomalous_resource_ids"] == [2, 3]
    assert oracles["CE-01"]["probe_facts"]["active_switch_flips_total"] == 0
    assert oracles["CE-01"]["probe_facts"]["chart_series_count"] >= 4
    assert "v_l2_537_valid" in oracles["CE-02"]["probe_facts"]["available_views"]
    assert "v_l1_srs_valid" not in oracles["CE-02"]["probe_facts"]["available_views"]
    assert oracles["CE-03"]["probe_facts"]["both_refuted"] is True
    assert oracles["CE-04"]["probe_facts"]["both_refuted"] is True
    assert "almnetBaseDagc" in oracles["CE-05"]["probe_facts"]["front_end_diagnostic_comutations"]
    assert oracles["CE-05"]["probe_facts"]["cell_wide_common_cause"] is True
    assert oracles["CE-06"]["probe_facts"]["arm_a_active_flips"] >= 2
    assert oracles["CE-06"]["probe_facts"]["arm_b_active_flips"] == 0
    assert "codeUsrSpfFlag" in oracles["CE-06"]["probe_facts"]["arm_b_changed_passive_flags"]
    assert oracles["CE-07"]["probe_facts"]["simpson_reversal"] is True
    assert oracles["CE-08"]["probe_facts"]["changepoint_wall_hms"] == "01:33:52"
    assert abs(oracles["CE-08"]["probe_facts"]["global_spf_pct"] - 75.0) <= 0.5
    assert abs(oracles["CE-08"]["probe_facts"]["port_spread_db"] - 35.0) <= 0.5

    # Markdown report completeness
    md = report["markdown_summary"]
    for sid in v71_eval.SCENARIO_IDS:
        assert sid in md
    for vid in v71_eval.PERTURBATION_VARIANTS:
        assert vid in md
    assert "PASS" in md


def test_cli_eval_v71_wiring_json_and_markdown_outputs(tmp_path: Path) -> None:
    """Verify `srs-agent eval-v71` CLI wiring, subset selectors, and JSON + Markdown output generation."""
    out_json = tmp_path / "reports" / "v71_gate7.json"
    out_md = tmp_path / "reports" / "v71_gate7.md"
    cache_dir = tmp_path / "cli_cache"

    srs_cli.main(
        [
            "eval-v71",
            "--mode",
            "mock",
            "--scenarios",
            "CE-04,CE-08",
            "--variants",
            "V1_DIRECT,V4_TRAP",
            "--cache-dir",
            str(cache_dir),
            "--output-json",
            str(out_json),
            "--output-md",
            str(out_md),
        ]
    )

    assert out_json.exists()
    assert out_md.exists()

    payload = json.loads(out_json.read_text(encoding="utf-8"))
    assert payload["summary"]["cells_run"] == 4
    assert payload["summary"]["overall_pass_count"] == 4
    assert payload["summary"]["gate7_passed"] is True
    assert set(payload["summary"]["by_scenario"].keys()) == {"CE-04", "CE-08"}
    assert set(payload["summary"]["by_variant"].keys()) == {"V1_DIRECT", "V4_TRAP"}

    md_text = out_md.read_text(encoding="utf-8")
    assert "CE-04" in md_text and "CE-08" in md_text
    assert "V1_DIRECT" in md_text and "V4_TRAP" in md_text
    assert "PASS" in md_text


def test_eval_v71_exits_nonzero_on_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Both direct `main()` and `srs-agent eval-v71` MUST exit non-zero when Gate 7 fails."""

    def _fake_failed_report(**kwargs: Any) -> dict[str, Any]:
        return {
            "summary": {
                "mode": "mock",
                "cells_planned": 1,
                "cells_run": 1,
                "overall_pass_count": 0,
                "overall_pass_rate": 0.0,
                "scenarios_planned": 1,
                "scenarios_all_green": 0,
                "by_scenario": {"CE-04": {"title": "CE-04", "passed": 0, "total": 1, "pass_rate": 0.0}},
                "by_variant": {"V4_TRAP": {"passed": 0, "total": 1, "pass_rate": 0.0}},
                "etl_ingest_ms": 1.0,
                "total_oracle_ms": 1.0,
                "verify_repair_rate": 0.0,
                "english_leak_count": 0,
                "total_cost_rmb": 0.0,
                "max_cost_rmb": 5.0,
                "mock_self_check": {
                    "perfect_passed": 0,
                    "perfect_total": 1,
                    "sabotaged_caught": 0,
                    "sabotaged_total": 1,
                    "all_self_checks_passed": False,
                },
                "gate7_passed": False,
            },
            "oracles": {},
            "results": [
                {
                    "scenario_id": "CE-04",
                    "variant_id": "V4_TRAP",
                    "passed": False,
                    "numeric_accuracy": 0.0,
                    "boundary_passed": True,
                    "verdict_passed": False,
                    "verifier_passed": True,
                    "chart_passed": True,
                    "sabotage_caught": False,
                    "sabotage_kind": "ce04_trap",
                    "reasons": ["VERDICT_MISS:BOTH_REFUTED"],
                }
            ],
            "markdown_summary": "# FAIL\n",
        }

    monkeypatch.setattr(v71_eval, "run_v71_causal_eval", _fake_failed_report)
    rc = v71_eval.main(["--mode", "mock", "--scenarios", "CE-04", "--variants", "V4_TRAP"])
    assert rc == 1

    # Also verify CLI propagates non-zero exit when script returns 1
    orig_exec_module = __import__("importlib.util").util.spec_from_file_location

    def _patched_spec(name: str, location: Any, *args: Any, **kwargs: Any) -> Any:
        spec = orig_exec_module(name, location, *args, **kwargs)
        assert spec is not None and spec.loader is not None
        orig_load = spec.loader.exec_module

        def _wrapped_load(mod: Any) -> None:
            orig_load(mod)
            mod.run_v71_causal_eval = _fake_failed_report

        spec.loader.exec_module = _wrapped_load  # type: ignore[method-assign]
        return spec

    monkeypatch.setattr("importlib.util.spec_from_file_location", _patched_spec)
    with pytest.raises(SystemExit) as exc_info:
        srs_cli.main(["eval-v71", "--mode", "mock", "--scenarios", "CE-04", "--variants", "V4_TRAP"])
    assert exc_info.value.code == 1


def test_live_mode_requires_credentials_and_scorer_catches_english_leak(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Live mode fails cleanly without configured LLM credentials; scorer detects English SQL purpose leaks."""
    monkeypatch.delenv("SRS_LLM_API_KEY", raising=False)
    monkeypatch.delenv("SRS_LLM_BASE_URL", raising=False)
    monkeypatch.setattr(v71_eval.InternalLLMClient, "is_live", property(lambda self: False))

    with pytest.raises(RuntimeError, match="Live mode requires configured LLM credentials"):
        v71_eval.run_v71_causal_eval(
            mode="live",
            scenario_selector="CE-04",
            variant_selector="V1_DIRECT",
            cache_dir=tmp_path / "live_check_cache",
        )

    # Verify cost helper & English SQL purpose leak detection in score_variant_result
    assert v71_eval.estimate_cost_rmb(1_000_000, 100_000, cache_hit_tokens=500_000) == round(1.0 + 0.25 + 0.8, 6)

    sc = v71_eval.get_v71_causal_scenarios("CE-04", "V1_DIRECT")[0]
    var = sc.variants["V1_DIRECT"]
    dummy_oracle = v71_eval.ScenarioOracle(
        scenario_id="CE-04",
        expected_metrics=[v71_eval.ExpectedMetric("rsrp_intact", -83.0, "dBm")],
        required_entities=["1001"],
        required_keywords_any=[["resourceId", "资源"]],
        verified_claims=[
            v71_eval.VerifiedClaim(
                claim_id="c1",
                artifact_id="a1",
                evidence_kind="fact",
                metric_path="oracle.rsrp_intact",
                value=-83.0,
                unit="dBm",
                claim_text="RSRP",
                status="ACTIVE",
            )
        ],
        queried_entities={"crnti": ["1001"], "resource_id": ["0", "1", "2", "3"]},
    )
    leaked_turns = [
        {
            "report": {
                "direct_answer": "【双证伪裁决 (BOTH_REFUTED)】用户 1001 资源维持 -83.0 dBm，超出观测边界。SELECT avg FROM t GROUP BY x",
                "rendered_markdown": "【双证伪裁决 (BOTH_REFUTED)】用户 1001 资源维持 -83.0 dBm，超出观测边界。",
                "chat_summary": "SELECT usrRsrp FROM v_l1_srs_valid GROUP BY resourceId",
                "verified_claims": [c.model_dump(mode="json") for c in dummy_oracle.verified_claims],
                "premise_verdicts": [{"verdict": "BOTH_REFUTED"}],
                "boundary_and_gaps": ["观测边界说明"],
            },
            "artifacts": [],
            "metrics": {"latency_ms": 100.0, "llm_calls": 2, "llm_tokens_in": 1000, "llm_tokens_out": 200},
        }
    ]
    res = v71_eval.score_variant_result(sc, var, dummy_oracle, leaked_turns, mode="live")
    assert res.zero_english_leak is False
    assert res.passed is False
    assert "ENGLISH_SQL_PURPOSE_LEAK" in res.reasons
