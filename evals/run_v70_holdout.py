"""Phase 0 Frozen 30-Case Holdout Benchmark Runner & Independent DuckDB Reference Oracle CLI.

Usage:
  PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock
  PYTHONPATH=src python3 evals/run_v70_holdout.py --mode offline --cases OM-01,BT-01
  PYTHONPATH=src python3 evals/run_v70_holdout.py --mode live --max-cost-rmb 5.0
"""

from __future__ import annotations

import argparse
import inspect
import json
import sys
import tempfile
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

# Ensure repo root is importable when invoked as `python3 evals/run_v70_holdout.py`
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
if str(_REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT / "src"))

from evals.holdout_v70.cases import (
    CaseEvalResult,
    HoldoutCase,
    OracleResult,
    PillarScores,
    get_holdout_cases,
    make_mock_perfect_response,
    make_mock_sabotaged_response,
    score_case_result,
)
from evals.holdout_v70.datasets import (
    DATASET_SCHEMA_VERSION,
    DATASET_SPECS,
    HOLDOUT_SEED,
    DatasetArmSpec,
    ensure_holdout_csvs,
    ingest_holdout_datasets,
)
from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.llm.client import CostBudgetExceededError, CostBudgetGuard, InternalLLMClient
from srs_agent.schemas import SessionDatasetMount
from srs_agent.tools.registry import ToolRuntime

# Conservative DeepSeek RMB pricing (RMB per 1M tokens)
_PRICE_INPUT_MISS_RMB_PER_1M: float = 2.0
_PRICE_INPUT_HIT_RMB_PER_1M: float = 0.5
_PRICE_OUTPUT_RMB_PER_1M: float = 8.0


def estimate_cost_rmb(tokens_in: int, tokens_out: int, cache_hit_tokens: int = 0) -> float:
    hit = max(0, min(int(cache_hit_tokens), int(tokens_in)))
    miss = max(0, int(tokens_in) - hit)
    out = max(0, int(tokens_out))
    cost = (
        (miss / 1_000_000.0) * _PRICE_INPUT_MISS_RMB_PER_1M
        + (hit / 1_000_000.0) * _PRICE_INPUT_HIT_RMB_PER_1M
        + (out / 1_000_000.0) * _PRICE_OUTPUT_RMB_PER_1M
    )
    return round(cost, 6)


def _case_passed(pillars: PillarScores) -> bool:
    return (
        pillars.numeric_accuracy >= 0.85
        and pillars.anti_bias_passed
        and pillars.zero_hallucination
    )


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[idx], 2)


def _run_oracle_for_case(
    rt: ToolRuntime,
    case: HoldoutCase,
    arms: list[DatasetArmSpec],
    session_id: str,
) -> tuple[OracleResult, float]:
    mounts = [
        SessionDatasetMount(
            session_id=session_id,
            dataset_id=arm.dataset_id,
            alias_in_session=arm.display_name,
            role_arm=arm.role_arm,  # type: ignore[arg-type]
            enabled=True,
            mount_order=idx,
        )
        for idx, arm in enumerate(arms)
    ]
    ds_ids = [arm.dataset_id for arm in arms]
    sentinels = rt.catalog.get_sentinels_map()
    t0 = time.perf_counter()
    with open_session_duckdb(
        rt.db,
        dataset_ids=ds_ids,
        mounts=mounts,
        catalog_sentinels=sentinels,
        catalog=rt.catalog,
        threads=2,
        memory_limit="1GB",
    ) as (con, meta):
        oracle = case.oracle_fn(con, meta)
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return oracle, elapsed_ms


def _extract_holdout_domain_fact_texts(rt: ToolRuntime | None, session_id: str) -> list[str]:
    if rt is None:
        return []
    try:
        mem = rt.db.load_session_working_memory(session_id)
        facts = mem.background.active_facts() if mem and getattr(mem, "background", None) else []
        out: list[str] = []
        for f in facts:
            txt = str(getattr(f, "fact_text", "") or "").strip()
            if txt and txt not in out:
                out.append(txt)
        return out
    except Exception:
        return []


def _run_agent_turns(
    orch: SRSOrchestrator,
    session_id: str,
    case: HoldoutCase,
    *,
    effort_tier: str = "STANDARD",
    cost_guard: CostBudgetGuard | None = None,
    rt: ToolRuntime | None = None,
) -> list[dict[str, Any]]:
    run_sig = inspect.signature(orch.run_turn)
    supports_effort = "effort_tier" in run_sig.parameters
    eff_rt = rt if rt is not None else getattr(orch, "rt", None)

    outputs: list[dict[str, Any]] = []
    parent_id: str | None = None
    for q in case.turns:
        if cost_guard is not None:
            cost_guard.check_before_call()
        spent_before = cost_guard.spent_rmb if cost_guard is not None else 0.0
        kwargs: dict[str, Any] = {
            "session_id": session_id,
            "question": q,
            "parent_analysis_id": parent_id,
        }
        if supports_effort:
            kwargs["effort_tier"] = effort_tier
        res = orch.run_turn(**kwargs)
        if not res.get("domain_fact_texts"):
            df_texts = _extract_holdout_domain_fact_texts(eff_rt, session_id)
            if df_texts:
                res["domain_fact_texts"] = df_texts
        if cost_guard is not None and cost_guard.spent_rmb <= spent_before and eff_rt is not None:
            aid = str(res.get("analysis_id") or "").strip()
            db_tm = eff_rt.db.get_turn_metrics(aid) if aid else None
            ret_tm = res.get("turn_metrics") if isinstance(res.get("turn_metrics"), dict) else {}
            src_tm = db_tm if isinstance(db_tm, dict) and (db_tm.get("llm_tokens_in") or db_tm.get("llm_tokens_out")) else ret_tm
            if isinstance(src_tm, dict):
                turn_est = estimate_cost_rmb(
                    int(src_tm.get("llm_tokens_in") or 0),
                    int(src_tm.get("llm_tokens_out") or 0),
                    int(src_tm.get("prompt_cache_hit_tokens") or 0),
                )
                if turn_est > 0.0:
                    cost_guard.record_cost_rmb(turn_est)
        outputs.append(res)
        if res.get("analysis_id"):
            parent_id = str(res["analysis_id"])
    return outputs


def _mount_case_session(rt: ToolRuntime, case: HoldoutCase, arms: list[DatasetArmSpec]) -> str:
    sess = rt.db.create_session(f"holdout_{case.case_id}")
    for idx, arm in enumerate(arms):
        rt.db.mount_dataset(
            SessionDatasetMount(
                session_id=sess.session_id,
                dataset_id=arm.dataset_id,
                alias_in_session=arm.display_name,
                role_arm=arm.role_arm,  # type: ignore[arg-type]
                enabled=True,
                mount_order=idx,
            )
        )
    return sess.session_id


def run_holdout_benchmark(
    *,
    mode: str = "mock",
    case_selector: str | None = None,
    max_cost_rmb: float = 5.0,
    effort_tier: str = "STANDARD",
    cache_dir: Path | None = None,
    force_rebuild: bool = False,
) -> dict[str, Any]:
    cases = get_holdout_cases(case_selector)
    needed_packs = list(dict.fromkeys(c.pack_id for c in cases))

    t_build_0 = time.perf_counter()
    bundle = ensure_holdout_csvs(needed_packs, cache_dir=cache_dir, force_rebuild=force_rebuild)
    csv_ms = round((time.perf_counter() - t_build_0) * 1000.0, 2)

    ws_dir = bundle.cache_dir / f"ingested_ws_{DATASET_SCHEMA_VERSION}_{HOLDOUT_SEED}"
    if force_rebuild and ws_dir.exists():
        import shutil

        shutil.rmtree(ws_dir, ignore_errors=True)
    ws_dir.mkdir(parents=True, exist_ok=True)

    if True:
        settings = load_settings(workspace_dir=ws_dir)
        rt = ToolRuntime(settings)

        t_etl_0 = time.perf_counter()
        ingested = ingest_holdout_datasets(rt, settings, bundle, pack_ids=needed_packs)
        etl_ms = round((time.perf_counter() - t_etl_0) * 1000.0, 2)

        llm_client: InternalLLMClient | None = None
        cost_guard: CostBudgetGuard | None = None
        if mode == "live":
            cost_guard = CostBudgetGuard(max_cost_rmb)
            llm_client = InternalLLMClient(settings)
            if hasattr(llm_client, "set_cost_guard"):
                llm_client.set_cost_guard(cost_guard)
            else:
                setattr(llm_client, "cost_guard", cost_guard)
            if not llm_client.is_live:
                raise RuntimeError(
                    "Live mode requires configured LLM credentials (SRS_LLM_BASE_URL / SRS_LLM_API_KEY in .env or env)."
                )
        orch = SRSOrchestrator(rt, llm_client=llm_client) if mode in ("offline", "live") else None

        results: list[CaseEvalResult] = []
        mock_sabotage_checks: list[dict[str, Any]] = []
        cumulative_cost_rmb = 0.0
        budget_stopped = False

        for case in cases:
            if mode == "live" and (
                cumulative_cost_rmb >= max_cost_rmb
                or (cost_guard is not None and cost_guard.is_exceeded)
            ):
                budget_stopped = True
                break

            arms = ingested[case.pack_id]
            session_id = _mount_case_session(rt, case, arms)
            oracle, oracle_ms = _run_oracle_for_case(rt, case, arms, session_id)

            if mode == "mock":
                # 1) Positive self-check: ideal oracle-aligned response MUST PASS
                perfect_turns = make_mock_perfect_response(case, oracle)
                pillars = score_case_result(case, oracle, perfect_turns, max_cost_rmb=max_cost_rmb)
                passed = _case_passed(pillars)

                # 2) Negative self-check: case-specific sabotaged/trapped response MUST FAIL
                sabotaged_turns = make_mock_sabotaged_response(case, oracle)
                sab_pillars = score_case_result(case, oracle, sabotaged_turns, max_cost_rmb=max_cost_rmb)
                sab_caught = not _case_passed(sab_pillars)
                mock_sabotage_checks.append(
                    {
                        "case_id": case.case_id,
                        "trap_kind": case.trap_kind or "generic_om_sabotage",
                        "caught": sab_caught,
                        "sabotaged_numeric": sab_pillars.numeric_accuracy,
                        "sabotaged_anti_bias": sab_pillars.anti_bias_score,
                        "sabotaged_grounding": sab_pillars.grounding_score,
                        "reasons": sab_pillars.reasons[:4],
                    }
                )
                turn_outputs = perfect_turns
            else:
                assert orch is not None
                t_run_0 = time.perf_counter()
                try:
                    turn_outputs = _run_agent_turns(
                        orch,
                        session_id,
                        case,
                        effort_tier=effort_tier,
                        cost_guard=cost_guard,
                        rt=rt,
                    )
                except CostBudgetExceededError:
                    budget_stopped = True
                    if cost_guard is not None:
                        cumulative_cost_rmb = round(max(cumulative_cost_rmb, cost_guard.spent_rmb), 6)
                    break
                wall_ms = round((time.perf_counter() - t_run_0) * 1000.0, 2)
                for tout in turn_outputs:
                    # 优先从 SQLite 持久化 turn_metrics 表与 run_turn 返回的 turn_metrics 合并真实遥测，避免 llm_calls/tokens/cost 误读为 0
                    aid = str(tout.get("analysis_id") or "").strip()
                    db_tm = rt.db.get_turn_metrics(aid) if aid else None
                    ret_tm = tout.get("turn_metrics") if isinstance(tout.get("turn_metrics"), dict) else {}
                    existing_met = tout.get("metrics") if isinstance(tout.get("metrics"), dict) else {}
                    merged_met: dict[str, Any] = dict(existing_met)
                    for src in (ret_tm, db_tm or {}):
                        if not isinstance(src, dict):
                            continue
                        for k in (
                            "latency_ms",
                            "llm_calls",
                            "verifier_repairs",
                            "llm_tokens_in",
                            "llm_tokens_out",
                            "prompt_cache_hit_tokens",
                            "gate_loopbacks",
                            "total_steps",
                            "cache_hits",
                        ):
                            v = src.get(k)
                            if v is not None and (merged_met.get(k) in (None, 0, 0.0) or float(v) > 0):
                                merged_met[k] = v
                    if not merged_met.get("latency_ms"):
                        merged_met["latency_ms"] = wall_ms / max(1, len(turn_outputs))
                    if not merged_met.get("prompt_cache_hit_tokens") and tout.get("prompt_cache_hit_tokens"):
                        merged_met["prompt_cache_hit_tokens"] = int(tout["prompt_cache_hit_tokens"])
                    tout["metrics"] = merged_met
                pillars = score_case_result(case, oracle, turn_outputs, max_cost_rmb=max_cost_rmb)
                passed = _case_passed(pillars)

            # Aggregate per-case telemetry
            lat_ms = sum(float((t.get("metrics") or {}).get("latency_ms") or 0.0) for t in turn_outputs)
            llm_calls = sum(int((t.get("metrics") or {}).get("llm_calls") or 0) for t in turn_outputs)
            repairs = sum(int((t.get("metrics") or {}).get("verifier_repairs") or 0) for t in turn_outputs)
            tok_in = sum(int((t.get("metrics") or {}).get("llm_tokens_in") or 0) for t in turn_outputs)
            tok_out = sum(int((t.get("metrics") or {}).get("llm_tokens_out") or 0) for t in turn_outputs)
            cache_hit = sum(int((t.get("metrics") or {}).get("prompt_cache_hit_tokens") or 0) for t in turn_outputs)
            cost_rmb = 0.0 if mode != "live" else estimate_cost_rmb(tok_in, tok_out, cache_hit)
            cumulative_cost_rmb = round(cumulative_cost_rmb + cost_rmb, 6)
            if cost_guard is not None:
                cumulative_cost_rmb = round(max(cumulative_cost_rmb, cost_guard.spent_rmb), 6)

            results.append(
                CaseEvalResult(
                    case_id=case.case_id,
                    suite=case.suite,
                    tags=case.tags,
                    passed=passed,
                    pillars=pillars,
                    oracle_ms=oracle_ms,
                    turn_latency_ms=round(lat_ms, 2),
                    llm_calls=llm_calls,
                    verifier_repairs=repairs,
                    tokens_in=tok_in,
                    tokens_out=tok_out,
                    prompt_cache_hit_tokens=cache_hit,
                    estimated_cost_rmb=cost_rmb,
                    oracle_summary=oracle.raw_summary,
                )
            )

    # Aggregate summary
    om_res = [r for r in results if r.suite == "OM"]
    bt_res = [r for r in results if r.suite == "BT"]
    g2_g5_res = [r for r in results if r.case_id in ("OM-01", "OM-02", "OM-03", "OM-04")]
    lat_s = [r.turn_latency_ms / 1000.0 for r in results]
    total_oracle_ms = round(sum(r.oracle_ms for r in results), 2)

    def _pass_rate(items: list[CaseEvalResult]) -> float:
        return round(sum(1 for x in items if x.passed) / max(1, len(items)), 4) if items else 0.0

    def _avg(vals: list[float]) -> float:
        return round(sum(vals) / max(1, len(vals)), 4) if vals else 0.0

    sab_caught_cnt = sum(1 for x in mock_sabotage_checks if x["caught"])
    summary = {
        "mode": mode,
        "effort_tier": effort_tier,
        "total_cases_planned": len(cases),
        "total_cases_run": len(results),
        "dataset_packs_ingested": len(needed_packs),
        "csv_build_ms": csv_ms,
        "etl_ingest_ms": etl_ms,
        "total_oracle_ms": total_oracle_ms,
        "overall_pass_count": sum(1 for r in results if r.passed),
        "overall_pass_rate": _pass_rate(results),
        "om_pass_count": sum(1 for r in om_res if r.passed),
        "om_total": len(om_res),
        "om_pass_rate": _pass_rate(om_res),
        "g2_g5_pass_count": sum(1 for r in g2_g5_res if r.passed),
        "g2_g5_total": len(g2_g5_res),
        "bt_pass_count": sum(1 for r in bt_res if r.passed),
        "bt_total": len(bt_res),
        "bt_pass_rate": _pass_rate(bt_res),
        "pillars_avg": {
            "numeric_accuracy": _avg([r.pillars.numeric_accuracy for r in results]),
            "anti_bias_score": _avg([r.pillars.anti_bias_score for r in results]),
            "grounding_score": _avg([r.pillars.grounding_score for r in results]),
            "efficiency_score": _avg([r.pillars.efficiency_score for r in results]),
            "composite_score": _avg([r.pillars.composite_score for r in results]),
        },
        "zero_hallucination_rate": _avg([1.0 if r.pillars.zero_hallucination else 0.0 for r in results]),
        "verify_repair_rate": _avg([1.0 if r.verifier_repairs > 0 else 0.0 for r in results]),
        "latency_s_p50": _percentile(lat_s, 50),
        "latency_s_p95": _percentile(lat_s, 95),
        "avg_llm_calls": _avg([float(r.llm_calls) for r in results]),
        "total_llm_calls": sum(r.llm_calls for r in results),
        "total_verifier_repairs": sum(r.verifier_repairs for r in results),
        "total_tokens_in": sum(r.tokens_in for r in results),
        "total_tokens_out": sum(r.tokens_out for r in results),
        "total_cache_hit_tokens": sum(r.prompt_cache_hit_tokens for r in results),
        "total_cost_rmb": cumulative_cost_rmb,
        "max_cost_rmb": max_cost_rmb,
        "budget_circuit_breaker_triggered": budget_stopped,
    }
    if mode == "mock":
        summary["mock_self_check"] = {
            "perfect_passed": sum(1 for r in results if r.passed),
            "perfect_total": len(results),
            "sabotaged_caught": sab_caught_cnt,
            "sabotaged_total": len(mock_sabotage_checks),
            "all_self_checks_passed": (
                sum(1 for r in results if r.passed) == len(results)
                and sab_caught_cnt == len(mock_sabotage_checks)
            ),
        }

    return {
        "summary": summary,
        "cases": [asdict(r) for r in results],
        "mock_sabotage_checks": mock_sabotage_checks,
    }


def _print_summary_table(report: dict[str, Any]) -> None:
    s = report["summary"]
    cases = report["cases"]
    sab_map = {x["case_id"]: x for x in report.get("mock_sabotage_checks") or []}

    header = (
        f"{'Case':<7} {'Suite':<5} {'Pass':<5} {'P1:Num':>7} {'P2:Bias':>8} "
        f"{'P3:Grnd':>8} {'P4:Eff':>7} {'Oracle(ms)':>10} {'SabCaught':>10}"
    )
    print("\n" + "=" * len(header))
    print(f" BesaMaster v7.0-Lean Holdout Benchmark  |  mode={s['mode']}  |  cases={s['total_cases_run']}/{s['total_cases_planned']}")
    print("=" * len(header))
    print(header)
    print("-" * len(header))

    for c in cases:
        p = c["pillars"]
        sab_str = "-"
        if c["case_id"] in sab_map:
            sab_str = "CAUGHT" if sab_map[c["case_id"]]["caught"] else "MISSED!"
        print(
            f"{c['case_id']:<7} {c['suite']:<5} {'PASS' if c['passed'] else 'FAIL':<5} "
            f"{p['numeric_accuracy']:>7.3f} {p['anti_bias_score']:>8.3f} "
            f"{p['grounding_score']:>8.3f} {p['efficiency_score']:>7.3f} "
            f"{c['oracle_ms']:>10.2f} {sab_str:>10}"
        )

    print("-" * len(header))
    pa = s["pillars_avg"]
    print(
        f"Overall: {s['overall_pass_count']}/{s['total_cases_run']} ({s['overall_pass_rate']*100:.1f}%)  |  "
        f"OM: {s['om_pass_count']}/{s['om_total']} ({s['om_pass_rate']*100:.1f}%)  |  "
        f"G2~G5: {s['g2_g5_pass_count']}/{s['g2_g5_total']}  |  "
        f"BT: {s['bt_pass_count']}/{s['bt_total']} ({s['bt_pass_rate']*100:.1f}%)"
    )
    print(
        f"Pillars Avg -> P1(Num)={pa['numeric_accuracy']:.3f}  P2(Bias)={pa['anti_bias_score']:.3f}  "
        f"P3(Grnd)={pa['grounding_score']:.3f}  P4(Eff)={pa['efficiency_score']:.3f}  "
        f"Composite={pa['composite_score']:.3f}"
    )
    print(
        f"Telemetry   -> CSV={s['csv_build_ms']:.1f}ms  ETL={s['etl_ingest_ms']:.1f}ms  "
        f"Oracles={s['total_oracle_ms']:.1f}ms  ZeroHalluc={s['zero_hallucination_rate']*100:.1f}%  "
        f"Cost=¥{s['total_cost_rmb']:.4f}/¥{s['max_cost_rmb']:.2f}"
    )
    if "mock_self_check" in s:
        msc = s["mock_self_check"]
        print(
            f"Mock Check  -> Perfect PASS: {msc['perfect_passed']}/{msc['perfect_total']}  |  "
            f"Sabotaged CAUGHT: {msc['sabotaged_caught']}/{msc['sabotaged_total']}  |  "
            f"Status: {'ALL PASS' if msc['all_self_checks_passed'] else 'FAILED'}"
        )
    print("=" * len(header) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="BesaMaster v7.0-Lean 30-Case Holdout Benchmark Runner")
    parser.add_argument("--mode", choices=("mock", "offline", "live"), default="mock")
    parser.add_argument("--cases", default=None, help="Comma-separated case IDs or group alias (ALL, OM, BT, G2-G5)")
    parser.add_argument("--max-cost-rmb", type=float, default=5.0, help="Hard RMB cost circuit breaker for live mode")
    parser.add_argument("--effort", choices=("STANDARD", "DEEP_DIVE"), default="STANDARD")
    parser.add_argument("--cache-dir", type=Path, default=None, help="Directory to cache synthetic Holdout CSVs")
    parser.add_argument("--force-rebuild", action="store_true", help="Regenerate synthetic Holdout CSVs")
    parser.add_argument("--output-json", type=Path, default=None, help="Optional path to save full JSON report")
    args = parser.parse_args(argv)

    report = run_holdout_benchmark(
        mode=args.mode,
        case_selector=args.cases,
        max_cost_rmb=args.max_cost_rmb,
        effort_tier=args.effort,
        cache_dir=args.cache_dir,
        force_rebuild=args.force_rebuild,
    )
    _print_summary_table(report)

    if args.output_json:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Saved JSON report to: {args.output_json}")

    if args.mode == "mock":
        msc = report["summary"]["mock_self_check"]
        if not msc["all_self_checks_passed"]:
            for c in report["cases"]:
                if not c["passed"]:
                    print("PERFECT FAILED:", c["case_id"], c["pillars"]["reasons"])
            for s_chk in report["mock_sabotage_checks"]:
                if not s_chk["caught"]:
                    print("SABOTAGE MISSED:", s_chk["case_id"], s_chk)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
