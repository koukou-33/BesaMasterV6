"""BesaMaster v7.2 Phase 1 — Gate A Static Audit, OPT-03 Target-Group Small-Sample Binding & OPT-05 Targeted 4-Redline Verifier 3.0.

Covers:
1. Gate A & OPT-14 Static AST / Source Audit:
   - Zero `evals` / `scipy` / `numpy` imports in `src/srs_agent/` (AST-verified).
   - Zero occurrences of banned single-case patches & early-convergence shackle:
     `_collect_om01_excluded_crntis`, `_filter_unrequested_bimodal_power_median`,
     `_extract_bt10_forbidden_coord_cols`, `inv_steps_now >= 2 and has_chart_now`.
   - Zero Holdout case-IDs / overfitting strings (`OM-01`, `OM-04`, `BT-01`, `BT-07..10`,
     `W3-F1 T2`, `extlongtail`) in `src/srs_agent/` (excluding `cli.py` `--cases` help text).
2. OPT-03 Target-Group Small-Sample Binding (`critic_gate.py` & `verifier.py`):
   - Large-N accused target group (`N=3000`) + unrelated small-N side group (`N=4`) MUST NOT be
     force-locked to `REFUTED`; side group emits a normal risk warning only.
   - Accused target group itself having `0 < N < 10` (`N=4`) IS strictly locked to `REFUTED`.
   - Same-group small-N sibling count claim (`N=3` for accused `BWP 3`) IS strictly locked to `REFUTED`.
3. OPT-05 Targeted 4-Redline Verifier 3.0 (`verifier.py`):
   - Redline A (`ForbiddenTaintedValues`): blocks uncleaned hardware sentinel tainted values & bare
     arithmetic `AVG(dBm)` power means.
   - Redline B (unit-bearing physical measurements, explicit business counts, polarity, truth-checked `p < alpha`):
     catches wrong dB/dBm/BLER/Mbps/Byte-per-RB/Ts/RB/sample-N/flip counts & reversed polarity,
     while cleanly exempting generic `α=0.05` / `95% CI` / `95% Bootstrap CI`.
   - Redline C (`QueriedEntityWhitelist` core entity truthfulness): blocks fabricated `crnti` & `cell_key`
     in prose and tables (including empty-bucket protection).
   - Redline D (`InBoundaryGuard`): blocks ungrounded unmounted-layer / out-of-table causal claims in default mode.
   - Harmless natural-language numbers released with 0 false positives:
     * Unitless prose numbering & structural enumerations (`### 1.`, `分 3 步`, `分 3 个阶段`, `4 步分析`, `2 类因素`, `3 个方面`).
     * 3GPP NR protocol/frame background explanations (`10 ms 无线帧`, `3GPP 14 符号`, `14 个 OFDM 符号`, `1024 帧回绕`, `30 kHz 子载波间隔`).
     * Natural wall-clock span explanations derived arithmetically from valid ledger timestamps
       (`01:33:48 至 01:33:56（共 9 秒窗口）`, `共 8 秒`, `共 9 秒`), while fabricated spans (`共 25 秒`)
       and empty-bucket timestamps remain strictly blocked.
   - Sentence-level surgical metadata: `res["offending_sentences"]` and `extract_offending_sentences(text, res)`
     accurately isolate ONLY offending sentences while excluding valid causal paragraphs.
"""

from __future__ import annotations

import ast
from pathlib import Path
import re
from typing import Any

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.schemas import ClaimableMetric, ConclusionKind, PremiseVerdict, VerifiedClaim
from srs_agent.verifier import (
    extract_offending_sentences,
    validate_premise_verdicts,
    verify_natural_report_dual_ledger,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src" / "srs_agent"


def _mk_claim(
    cid: str,
    val: float,
    unit: str = "dB",
    *,
    label: str = "测试指标",
    metric_path: str | None = None,
    status: str = "ACTIVE",
    sql_or_op_digest: str = "",
    sample_size: int | None = 120,
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        claim_text=label,
        artifact_id=f"art_{cid}",
        metric_path=metric_path or cid,
        value=val,
        unit=unit,
        evidence_kind="fact",
        provenance_kind="sandbox_sql",
        sql_or_op_digest=sql_or_op_digest,
        sample_size=sample_size,
        status=status,  # type: ignore[arg-type]
    )


# ---------------------------------------------------------------------------
# 1. Gate A & OPT-14 Static AST / Source Code Audit
# ---------------------------------------------------------------------------


def test_gate_a_zero_banned_imports_in_src_ast() -> None:
    """Hard constraint: zero `evals`, `scipy`, or `numpy` imports anywhere in `src/srs_agent/`."""
    banned_roots = {"evals", "scipy", "numpy"}
    offenders: list[str] = []

    for py_path in sorted(SRC_ROOT.rglob("*.py")):
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    if root in banned_roots:
                        offenders.append(f"{py_path.relative_to(REPO_ROOT)}:{node.lineno} import {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                if root in banned_roots:
                    offenders.append(f"{py_path.relative_to(REPO_ROOT)}:{node.lineno} from {node.module}")

    assert not offenders, f"Banned imports detected in src/srs_agent/: {offenders}"


def test_gate_a_zero_holdout_case_ids_in_src() -> None:
    """OPT-14: zero Holdout case-IDs or test-overfit strings in `src/srs_agent/` (excluding cli.py --cases help)."""
    forbidden_pat = re.compile(
        r"(?:OM-01|OM-04|BT-01|BT-07|BT-08|BT-09|BT-10|W3-F1\s*T2|extlongtail|至少\s*20\s*次调度)"
    )
    hits: list[str] = []
    cli_path = (SRC_ROOT / "app" / "cli.py").resolve()

    for py_path in sorted(SRC_ROOT.rglob("*.py")):
        for lineno, line in enumerate(py_path.read_text(encoding="utf-8").splitlines(), start=1):
            if py_path.resolve() == cli_path and "--cases" in line and "help=" in line:
                continue
            found = forbidden_pat.findall(line)
            if found:
                hits.append(f"{py_path.relative_to(REPO_ROOT)}:{lineno}: {found}")

    assert not hits, f"Holdout/overfit token(s) found in production code: {hits}"


def test_gate_a_zero_single_case_patch_symbols_and_early_shackle() -> None:
    """Gate A: zero occurrences of banned single-case post-processors, `_WEAK_FIELD_SUBSET_QUERY_RE`,
    and `inv_steps_now >= 2 and has_chart_now`."""
    banned_symbols = (
        "_collect_om01_excluded_crntis",
        "_filter_unrequested_bimodal_power_median",
        "_extract_bt10_forbidden_coord_cols",
        "_WEAK_FIELD_SUBSET_QUERY_RE",
        "inv_steps_now >= 2 and has_chart_now",
    )
    hits: list[str] = []

    for py_path in sorted(SRC_ROOT.rglob("*.py")):
        src_text = py_path.read_text(encoding="utf-8")
        # 1) AST function/attribute/name audit
        tree = ast.parse(src_text, filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in banned_symbols:
                hits.append(f"{py_path.relative_to(REPO_ROOT)}:{node.lineno} def {node.name}")
            elif isinstance(node, ast.Name) and node.id in banned_symbols:
                hits.append(f"{py_path.relative_to(REPO_ROOT)}:{node.lineno} name {node.id}")
            elif isinstance(node, ast.Attribute) and node.attr in banned_symbols:
                hits.append(f"{py_path.relative_to(REPO_ROOT)}:{node.lineno} attr {node.attr}")
        # 2) Raw source scan (also catches string/expression occurrences like `inv_steps_now >= 2 and has_chart_now`)
        for lineno, line in enumerate(src_text.splitlines(), start=1):
            for sym in banned_symbols:
                if sym in line:
                    hits.append(f"{py_path.relative_to(REPO_ROOT)}:{lineno} contains {sym!r}")

    assert not hits, f"Gate A banned symbols/branches still present in src/srs_agent/: {hits}"


def test_v72_gate_a_all_python_modules_under_2500_lines() -> None:
    """Gate A: EVERY `.py` file under `src/srs_agent/` MUST have `<= 2,500` lines."""
    max_lines = 2500
    py_files = sorted(SRC_ROOT.rglob("*.py"))
    assert py_files, f"No Python modules found under {SRC_ROOT}"
    offenders: list[str] = []
    for py_path in py_files:
        line_count = len(py_path.read_text(encoding="utf-8").splitlines())
        if line_count > max_lines:
            offenders.append(f"{py_path.relative_to(REPO_ROOT)}: {line_count} lines (> {max_lines})")

    assert not offenders, f"Gate A module size limit ({max_lines}L) exceeded: {offenders}"


# ---------------------------------------------------------------------------
# 2. OPT-03 Target-Group Small-Sample Binding (critic_gate.py & verifier.py)
# ---------------------------------------------------------------------------


def test_opt03_large_n_target_group_not_flipped_by_unrelated_small_n_side_group() -> None:
    """OPT-03: Large-N accused target group (N=3000) + small-N unrelated side group (N=4)
    MUST NOT be flipped to REFUTED; critic gate passes and emits only a normal risk note for side group."""
    question = "是不是 Cell 101 配置存在严重缺陷导致全网 SINR 最差？"
    c_target = ClaimableMetric(
        metric_path="sql.cell101_sinr_delta",
        value=-6.8,
        unit="dB",
        label="Cell 101 与均值 SINR 差值",
        provenance_kind="sandbox_sql",
        sample_size=3000,
    )
    c_side = ClaimableMetric(
        metric_path="sql.cell202_edge_sinr",
        value=-1.5,
        unit="dB",
        label="Cell 202 边缘旁支组平均 SINR",
        provenance_kind="sandbox_sql",
        sample_size=4,
    )
    c_side_cnt = ClaimableMetric(
        metric_path="sql.cell202_edge_cnt",
        value=4.0,
        unit="条",
        label="Cell 202 边缘旁支组样本数",
        provenance_kind="sandbox_sql",
        sample_size=4,
    )
    registry = {"c_target": c_target, "c_side": c_side, "c_side_cnt": c_side_cnt}

    pv = PremiseVerdict(
        premise_id="p1",
        premise_text="Cell 101 配置存在严重缺陷导致全网 SINR 最差",
        expected_direction="LOWER",
        verified_claim_id="c_target",
        actual_numeric_value=-6.8,
        verdict="CONFIRMED",
    )

    # 1) verifier.validate_premise_verdicts preserves CONFIRMED with 0 violations
    validated, violations = validate_premise_verdicts([pv], registry, question=question)
    assert len(validated) == 1
    assert validated[0].verdict == "CONFIRMED", f"Large-N target should NOT flip to REFUTED: {violations}"
    assert validated[0].verified_claim_id == "c_target"
    assert not violations

    # 2) critic_gate.evaluate_layer_a_gate returns PASS + emits side-group small-sample warning
    state: dict[str, Any] = {
        "analysis_id": "ana_opt03_large",
        "question": question,
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "claim_registry": {k: v.model_dump(mode="json") for k, v in registry.items()},
        "artifacts": [
            {
                "artifact_id": "art_sql_1",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "dataset_ids": ["ds_1"],
                "coverage_status": "complete",
                "summary_dict": {"sql": "SELECT cell_key, AVG(preSinr) FROM v_l1_srs_valid GROUP BY 1", "rows": [{"cell_key": "101"}]},
            }
        ],
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["Cell 101 有效样本 3000 条，SINR 较全网均值低 6.8 dB。"],
            "premise_verdicts": [pv.model_dump(mode="json")],
        },
    }
    gate_res = evaluate_layer_a_gate(state)
    assert gate_res["verdict"] == "PASS", f"Expected PASS for large-N target, got: {gate_res}"
    assert "INV-6" not in gate_res["triggered_rules"]
    assert any("cell202" in w and "N=4" in w for w in gate_res["warnings"]), gate_res["warnings"]

    # 3) Also works when target claim has no explicit entity tag (generic label, N=3000) + side group (N=4)
    c_generic_target = _mk_claim("c_main", -5.2, "dB", label="主故障组 SINR 差值", metric_path="sql.main_delta", sample_size=3000)
    c_generic_side = _mk_claim("c_aux", 4.0, "条", label="边缘样本数", metric_path="sql.aux_cnt", sample_size=4)
    pv_gen = PremiseVerdict(
        premise_id="p_gen",
        premise_text="主故障组存在严重缺陷导致最差",
        expected_direction="LOWER",
        verified_claim_id="c_main",
        actual_numeric_value=-5.2,
        verdict="CONFIRMED",
    )
    val_gen, viol_gen = validate_premise_verdicts([pv_gen], [c_generic_target, c_generic_side], question="主故障组存在严重缺陷导致最差吗？")
    assert val_gen[0].verdict == "CONFIRMED"
    assert not viol_gen


def test_opt03_small_n_accused_target_group_strictly_locked_to_refuted() -> None:
    """OPT-03: When the accused target group itself has 0 < N < 10 (N=4), BOTH verifier.py and critic_gate.py
    strictly enforce REFUTED (preserving small-sample rigor)."""
    question = "是不是 Cell 101 配置存在严重缺陷导致全网 SINR 最差？"
    c_target_small = ClaimableMetric(
        metric_path="sql.cell101_sinr_delta",
        value=-6.8,
        unit="dB",
        label="Cell 101 与均值 SINR 差值",
        provenance_kind="sandbox_sql",
        sample_size=4,
    )
    c_other_large = ClaimableMetric(
        metric_path="sql.cell202_sinr",
        value=12.4,
        unit="dB",
        label="Cell 202 平均 SINR",
        provenance_kind="sandbox_sql",
        sample_size=3000,
    )
    registry = {"c_target_small": c_target_small, "c_other_large": c_other_large}

    pv_wrong_confirmed = PremiseVerdict(
        premise_id="p1",
        premise_text="Cell 101 配置存在严重缺陷导致全网 SINR 最差",
        expected_direction="LOWER",
        verified_claim_id="c_target_small",
        actual_numeric_value=-6.8,
        verdict="CONFIRMED",
    )

    # 1) verifier.validate_premise_verdicts forces REFUTED
    validated, violations = validate_premise_verdicts([pv_wrong_confirmed], registry, question=question)
    assert validated[0].verdict == "REFUTED"
    assert violations

    # 2) critic_gate.evaluate_layer_a_gate blocks CONFIRMED via INV-6
    base_state: dict[str, Any] = {
        "analysis_id": "ana_opt03_small",
        "question": question,
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "claim_registry": {k: v.model_dump(mode="json") for k, v in registry.items()},
        "artifacts": [
            {
                "artifact_id": "art_sql_1",
                "tool_name": "run_sql",
                "evidence_type": "sql_exploration",
                "dataset_ids": ["ds_1"],
                "coverage_status": "complete",
                "summary_dict": {"sql": "SELECT cell_key, AVG(preSinr) FROM v_l1_srs_valid GROUP BY 1", "rows": [{"cell_key": "101"}]},
            }
        ],
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["Cell 101 仅 4 条样本，不能定性配置缺陷。"],
            "premise_verdicts": [pv_wrong_confirmed.model_dump(mode="json")],
        },
    }
    gate_bad = evaluate_layer_a_gate(base_state)
    assert gate_bad["verdict"] == "LOOPBACK_TO_PLANNER"
    assert "INV-6" in gate_bad["triggered_rules"]

    # 3) Properly marking REFUTED passes Critic Gate cleanly
    pv_refuted = pv_wrong_confirmed.model_copy(update={"verdict": "REFUTED"})
    state_ok = {
        **base_state,
        "conclusion_proposal": {
            **base_state["conclusion_proposal"],
            "premise_verdicts": [pv_refuted.model_dump(mode="json")],
        },
    }
    gate_ok = evaluate_layer_a_gate(state_ok)
    assert gate_ok["verdict"] == "PASS", gate_ok

    # 4) Same-group sibling count claim (N=3 for accused BWP 3 while delta claim carries pooled N=500) -> REFUTED
    q_bwp = "是不是 BWP 3 配置有严重缺陷导致全网 SINR 最差？"
    c_bwp3_delta = _mk_claim("c_delta", -4.5, "dB", label="BWP 3 与均值 SINR 差值", metric_path="$.sinr_diff", sample_size=500)
    c_bwp3_cnt = _mk_claim("c_bwp3_n", 3.0, "条", label="BWP 3 样本量", metric_path="$.bwp3.sample_cnt", sample_size=3)
    pv_bwp = PremiseVerdict(
        premise_id="p_bwp",
        premise_text="BWP 3 配置有严重缺陷",
        expected_direction="LOWER",
        verified_claim_id="c_delta",
        actual_numeric_value=-4.5,
        verdict="CONFIRMED",
    )
    val_bwp, viol_bwp = validate_premise_verdicts([pv_bwp], [c_bwp3_delta, c_bwp3_cnt], question=q_bwp)
    assert val_bwp[0].verdict == "REFUTED"
    assert val_bwp[0].verified_claim_id == "c_bwp3_n"
    assert viol_bwp


# ---------------------------------------------------------------------------
# 3. OPT-05 Targeted 4-Redline Verifier 3.0 & Surgical Offending Sentences
# ---------------------------------------------------------------------------


def test_opt05_four_redlines_catch_all_real_violations() -> None:
    """OPT-05: All 4 redlines (A: tainted/AVG dBm, B: stat/count/polarity/p-val, C: entity ID, D: boundary) catch real violations."""
    # Redline A1: Uncleaned hardware sentinel tainted claim
    c_tainted = _mk_claim("c_bad", 5264.68, "", label="未清洗扩展列均值", status="SUPERSEDED_TAINTED")
    c_clean = _mk_claim("c_ok", 23.78, "", label="清洗后扩展列均值", status="ACTIVE")
    res_a1 = verify_natural_report_dual_ledger(
        "实测未清洗均值为 5264.68，清洗后净均值为 23.78。",
        [c_tainted, c_clean],
        mounted_sources=["l1_srs"],
    )
    assert not res_a1["is_valid"]
    assert res_a1["redline_summary"]["A"] >= 1
    assert any(d["error_kind"] == "FORBIDDEN_TAINTED_VALUE" for d in res_a1["diagnostics"])

    # Redline A2: Bare arithmetic AVG(dBm) claim blocked directly in Pass 1
    c_arith_dbm = _mk_claim(
        "c_arith",
        -85.2,
        "dBm",
        label="usrRsrp 算术均值",
        metric_path="sql.arith_rsrp",
        sql_or_op_digest="SELECT AVG(usrRsrp) AS arith_rsrp FROM v_l1_srs_valid",
    )
    c_lin_dbm = _mk_claim(
        "c_lin",
        -73.0,
        "dBm",
        label="usrRsrp 线性功率均值",
        metric_path="sql.rf_dbm_mean_rsrp",
        sql_or_op_digest="SELECT rf_dbm_mean(usrRsrp) FROM v_l1_srs_valid",
    )
    res_a2 = verify_natural_report_dual_ledger(
        "实测 usrRsrp 均值为 -85.2 dBm。",
        [c_arith_dbm, c_lin_dbm],
        mounted_sources=["l1_srs"],
    )
    assert not res_a2["is_valid"]
    assert res_a2["redline_summary"]["A"] >= 1
    assert any(d["error_kind"] == "FORBIDDEN_TAINTED_VALUE" and d["offending_token"] == "-85.2" for d in res_a2["diagnostics"])

    # Redline B: Fabricated dB / BLER / sample N= / flip count & reversed polarity
    c_bf = _mk_claim("c_bf", -7.21, "dB", label="bfGain 差值", metric_path="sql.bfgain_delta", sample_size=120)
    c_bler = _mk_claim("c_bler", 18.5, "%", label="平均 BLER", metric_path="sql.bler_pct", sample_size=120)
    res_b1 = verify_natural_report_dual_ledger(
        "实测 bfGain 跌落 -12.4 dB，BLER 高达 31.2%，样本量 N=999，主开关翻转了 3 次。",
        [c_bf, c_bler],
        mounted_sources=["l1_srs", "l2_537"],
    )
    assert not res_b1["is_valid"]
    assert res_b1["redline_summary"]["B"] >= 4
    toks_b1 = set(res_b1["bare_number_tokens"])
    assert {"-12.4", "31.2%", "999", "3"} <= toks_b1

    # Redline B (polarity reversal)
    c_pre = _mk_claim("c_pre", 13.4, "", label="优化前 dlMcs", metric_path="sql.pre.dlMcs")
    c_post = _mk_claim("c_post", 24.1, "", label="优化后 dlMcs", metric_path="sql.post.dlMcs")
    c_del = _mk_claim("c_del", 10.7, "", label="dlMcs 净变化", metric_path="sql.delta.dlMcs")
    res_b2 = verify_natural_report_dual_ledger(
        "开启特性后 dlMcs 从 24.1 下降至 13.4。",
        [c_pre, c_post, c_del],
        mounted_sources=["l2_537"],
    )
    assert not res_b2["is_valid"]
    assert any(d["error_kind"] == "DIRECTIONAL_POLARITY_REVERSAL" for d in res_b2["diagnostics"])

    # Redline C: Fabricated crnti & cell_key (prose + table + empty bucket)
    res_c1 = verify_natural_report_dual_ledger(
        "排查发现 999_1（999小区）下用户 10088 的 BLER 为 18.5%。",
        [c_bler],
        queried_entities={"crnti": ["10001"], "cell_key": ["101_1"]},
        mounted_sources=["l2_537"],
    )
    assert not res_c1["is_valid"]
    assert res_c1["redline_summary"]["C"] >= 3
    fab_toks = {d["offending_token"] for d in res_c1["diagnostics"] if d["error_kind"] == "FABRICATED_ENTITY_ID"}
    assert {"999_1", "999", "10088"} <= fab_toks

    # Redline D: InBoundaryGuard blocks unmounted L1 assertion & out-of-table hardware speculation
    res_d = verify_natural_report_dual_ledger(
        "高 Rank 场景 BLER 为 18.5%，推测因底层 L1 SRS 的 RSRP 过低且终端没电导致。",
        [c_bler],
        boundary_mode="STRICT_OBSERVABLE_ONLY",
        mounted_sources=["l2_537"],
    )
    assert not res_d["is_valid"]
    assert res_d["redline_summary"]["D"] >= 2
    assert any(d["error_kind"] == "OUT_OF_BOUNDARY_SPECULATION" for d in res_d["diagnostics"])


def test_opt05_releases_harmless_prose_3gpp_and_valid_wall_clock_spans() -> None:
    """OPT-05: Harmless unitless prose enumerations, 3GPP NR protocol constants, generic α/CI,
    and arithmetically valid wall-clock spans pass cleanly with 0 false positives."""
    claims = [
        _mk_claim("c_bf", -7.21, "dB", label="bfGain 差值", metric_path="sql.bfgain_delta", sample_size=240),
        _mk_claim("c_p", 0.0003, "", label="MW P值", metric_path="compare.mw_p", sample_size=240),
    ]
    entities = {
        "wall_time_hms": ["01:33:48", "01:33:52", "01:33:56"],
        "cell_key": ["101_1"],
        "crnti": ["10001"],
    }

    harmless_report = (
        "### 1. 现象范围与排查框架\n"
        "本次排查分 3 步推进（涵盖 3 个阶段、4 步分析与 2 类因素，从 3 个方面交叉核验 3 种可能）：\n"
        "1. 在 01:33:48 至 01:33:56（共 9 秒窗口）内，101_1（101小区）用户 10001 的 bfGain 下降 7.21 dB（N=240）。\n"
        "2. 按 3GPP 14 符号（14 个 OFDM 符号/时隙）、10 ms 无线帧、30 kHz 子载波间隔与 1024 帧回绕口径对齐。\n"
        "## 2.1 统计显著性与口径说明\n"
        "- 第 2 阶段核验表明差异在 α=0.05（95% Bootstrap CI、95% CI）水平下显著（p < 0.001）。\n"
        "- 同一时间段 01:33:48 至 01:33:56（共 8 秒）与 01:33:48 至 01:33:56（共 9 秒）跨度一致。\n"
    )
    res_ok = verify_natural_report_dual_ledger(
        harmless_report,
        claims,
        queried_entities=entities,
        mounted_sources=["l1_srs"],
        question="分析 bfGain 突变原因",
    )
    assert res_ok["is_valid"], f"Expected 0 false positives on harmless prose/3GPP/wall-clock, got: {res_ok['errors']}"
    assert res_ok["offending_sentences"] == []

    # Guard 1: Fabricated wall-clock span (25s instead of 8s/9s) MUST STILL FAIL!
    res_bad_span = verify_natural_report_dual_ledger(
        "在 01:33:48 至 01:33:56（共 25 秒窗口）内 bfGain 下降 7.21 dB。",
        claims,
        queried_entities=entities,
        mounted_sources=["l1_srs"],
        question="分析 bfGain 突变原因",
    )
    assert not res_bad_span["is_valid"]
    assert "25" in res_bad_span["bare_number_tokens"]

    # Guard 2: Empty-bucket wall-clock timestamps MUST STILL FAIL!
    res_empty_hms = verify_natural_report_dual_ledger(
        "在 01:33:48 至 01:33:56（共 9 秒窗口）内 bfGain 下降 7.21 dB。",
        claims,
        queried_entities={},
        mounted_sources=["l1_srs"],
        question="分析 bfGain 突变原因",
    )
    assert not res_empty_hms["is_valid"]

    # Guard 3: Generic α=0.05 & 95% CI pass even without p-value in ledger, while p < 0.05 STILL fails without ledger p-val!
    res_generic_alpha = verify_natural_report_dual_ledger(
        "实测 bfGain 下降 7.21 dB（按常规 α=0.05 与 95% CI 口径评估）。",
        [claims[0]],
        mounted_sources=["l1_srs"],
    )
    assert res_generic_alpha["is_valid"], res_generic_alpha["errors"]

    res_fake_pval = verify_natural_report_dual_ledger(
        "实测 bfGain 下降 7.21 dB（p < 0.05）。",
        [claims[0]],
        mounted_sources=["l1_srs"],
    )
    assert not res_fake_pval["is_valid"]


def test_opt05_offending_sentences_surgical_isolation() -> None:
    """OPT-05: `offending_sentences` & `extract_offending_sentences` accurately isolate ONLY violating sentences
    while preserving all valid causal paragraphs."""
    claims = [
        _mk_claim("c_bf", -7.21, "dB", label="bfGain 差值", metric_path="sql.bfgain_delta", sample_size=240),
        _mk_claim("c_rsrp", -37.5, "dB", label="usrRsrp 跌落", metric_path="sql.rsrp_delta", sample_size=240),
    ]
    draft = (
        "### 1. 现象范围\n"
        "实测在有效窗口内 bfGain 下降 7.21 dB，RSRP 同步跌落 37.5 dB。\n"
        "### 2. 逐级实证链\n"
        "进一步核查发现局部干扰暴涨 42.9 dB。\n"
        "此外，高阶空间流赋形增益塌陷导致链路效率下滑。\n"
        "同时误码率飙升至 88.8%。\n"
    )
    res = verify_natural_report_dual_ledger(
        draft,
        claims,
        mounted_sources=["l1_srs"],
        question="分析信号跌落因果链",
    )
    assert not res["is_valid"]
    offending = res["offending_sentences"]
    assert offending == [
        "进一步核查发现局部干扰暴涨 42.9 dB。",
        "同时误码率飙升至 88.8%。",
    ]
    # Helper produces identical deduplicated, order-preserving result
    assert extract_offending_sentences(draft, res) == offending
    assert extract_offending_sentences(draft, res["diagnostics"]) == offending
    # Valid causal sentences are NOT in offending_sentences
    assert all("bfGain 下降 7.21 dB" not in s for s in offending)
    assert all("高阶空间流赋形增益塌陷" not in s for s in offending)
