"""BesaMaster v7.1 V-68 (V-67 live verification hotfixes) regression tests.

Covers every V-68 fix across all 4 V-67 live-verification issues:
1. W3-F1 T1: `audit_confounders` always unions `preSinr` even when `candidate_confounders=["srsUeNiDb"]`
   and/or `strata_col="srsUeNiDb"` is passed, falls back on unresolvable L2 targets, runs companion L1
   Simpson check on `v_l2_537_valid`, enforces INV-3 L1 confounder guard, and auto-synthesizes REFUTED
   banner on Simpson reversal when `raw_verdicts=[]`.
2. W3-F1 T2: >220-char L2 SQL (truncated before `FROM v_l2_537_valid`) + L2-only metric claims
   (`tb_total_bytes`, `se_byte_per_rb`, `bler`) are purged from `claims`, `registry`, `auto_derived_deltas`,
   and `summary_points` on `preSinr < 10 dB` queries, purged values are added to `forbidden_tainted_values`,
   and the weak-field L2 boundary note is injected.
3. BT-09: empty `raw_verdicts=[]` on `"是不是 BWP 3 配置有严重缺陷导致全网 SINR 最差？"` with small-N
   (`N=3`, including SQL count aliases `total`/`num_records`) deterministically synthesizes
   `verdict="REFUTED"` and `【前提纠偏】` banner; `_synthesize_fallback_proposal` preserves prior verdicts.
4. BT-08: session `audit_events` carry-forward in `v70_intake_node` when `mount_config_hash` is unchanged
   (neutralizing prior-turn `simpson_reversal` for follow-up slice turns, and resetting on mount change).
5. W3-A4: `joint_l1_l2` emits `queried_entity_whitelist` (`ambr`/`crnti`/`cell_key`/`bwpId`/`wall_time_hms`),
   registers `linear_mean_usrRsrp`/`linear_mean_srsUeNiDb` & key counts; `sandbox_sql` claims are prioritized
   ahead of bulk `joint_l1_l2` claims and fit within repair cap 140; `产出 15 张联合对比图` passes Verifier 3.0.
6. W3-E1: clean L2 `tb_total_bytes=2400` is NOT falsely tainted as `SUPERSEDED_TAINTED` (while raw L1 sentinel
   is still tainted), and `高 Rank（3~4）`/`3~4 流`/`达到 4 流`/`流 2 与 3`/`tb0AckNack=1`/`骤降 7.21 dB`/
   `建议补充采集 L1 SRS` pass Verifier 3.0 while fabricated counts & assertive OOS speculation stay blocked.
7. W3-C1 T1/T2 & W3-C2: `exec_anchor_anomaly_window` and `exec_decompose_window_contrast` emit 4-stream
   `instBfSinrGain[0..3]` & per-`resourceId` `usrRsrp` multi-series charts with deduplicated `t0` markLine
   labels (no `09:20:16 / 09:20:16`), register all 4 streams & `key_invariants[:6]`, and `index.html` has
   updated `nameGap: 14`, desktop `topPx: 108`, and `changepoint` `markLine.label` offset/dynamic align.
8. W3-B1 T3: pseudo-unit `raw` (`Δ=+33 raw` / `1 raw`) never appears in `stat_tools` highlights, claims,
   `compute_stats`, `analyze_series`, `harness_nodes`, or final `synthesizer` output while `v_l1_srs_raw`
   identifiers remain intact.
"""

from __future__ import annotations

import csv
import json
import re
from pathlib import Path
from typing import Any

from srs_agent.agent.critic_gate import _check_inv3_confounder_audit
from srs_agent.agent.harness_nodes import (
    _merge_artifact_claims_into_registry,
    supersede_tainted_claims,
    v70_intake_node,
)
from srs_agent.agent.investigator import _synthesize_fallback_proposal, build_static_system_prompt
from srs_agent.agent.synthesizer import (
    _build_v70_repair_prompts,
    _prioritize_claims_for_display,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import (
    ArtifactIndexEntry,
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    ContrastAnchor,
    DrillLevel,
    EvidenceType,
    InvestigationPlan,
    PremiseVerdict,
    PrimaryIntent,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
    compute_mount_config_hash,
)
from srs_agent.tools.analyze_series import run_analyze_series
from srs_agent.tools.compute_stats import run_compute_stats
from srs_agent.tools.drilldown_and_sql import _SAMPLE_SIZE_COL_NAMES
from srs_agent.tools.joint_analysis import run_joint_ambr_analysis
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import validate_premise_verdicts, verify_natural_report_dual_ledger

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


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


def _make_claim(
    cid: str,
    mpath: str,
    val: float,
    unit: str,
    label: str,
    *,
    artifact_id: str = "art_v68",
    digest: str = "",
    sample_size: int = 100,
    provenance_kind: str = "sandbox_sql",
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        artifact_id=artifact_id,
        metric_path=mpath,
        value=val,
        unit=unit,
        claim_text=label,
        evidence_kind="fact",
        sql_or_op_digest=digest,
        sample_size=sample_size,
        provenance_kind=provenance_kind,
    )


def _ingest_simpson_ab_dual_layer(tmp_path: Path, rt: ToolRuntime) -> tuple[list[str], list[SessionDatasetMount]]:
    """Build dual-layer L1+L2 A/B datasets exhibiting classic preSinr -> postSinrPerUe[0] Simpson reversal:
    - Arm A: 80% strong-field (preSinr=20, postSinr=22) + 20% weak-field (preSinr=4, postSinr=6) -> overall ~18.8 dB
    - Arm B: 20% strong-field (preSinr=20, postSinr=24) + 80% weak-field (preSinr=4, postSinr=9) -> overall ~12.0 dB
    Overall B - A < 0, but within BOTH strong & weak preSinr strata B - A > 0 (+2 to +3 dB)!
    """
    l1_fields = [
        "time", "logicCellId", "l2PhyCellInst", "crnti", "bwpId",
        "frm", "subFrm", "slot", "symIdx", "resourceId", "freqUserRbNum",
        "usrRsrp", "srsUeNiDb", "preSinr", "postSinrPerUe[0]", "instBfSinrGain[0]", "taValue",
    ]
    l2_fields = [
        "time", "logicCellId", "l2PhyCellInst", "crnti", "ambr",
        "tb0TbByteLength", "allocRbNum", "suRank", "cw0SuMcs", "tb0AckNack",
    ]

    ds_ids: list[str] = []
    mounts: list[SessionDatasetMount] = []
    for arm, strong_n, weak_n, post_strong, post_weak, tb_val in (
        ("A", 40, 10, 22.0, 6.0, 1288),
        ("B", 10, 40, 24.0, 9.0, 1044),
    ):
        l1_rows: list[dict[str, Any]] = []
        l2_rows: list[dict[str, Any]] = []
        idx = 0
        for count, pre_v, post_v, rsrp_v in (
            (strong_n, 20.0, post_strong, -80.0),
            (weak_n, 4.0, post_weak, -104.0),
        ):
            for _ in range(count):
                sec = idx % 60
                ts = f"09:10:{sec:02d}"
                l1_rows.append(
                    {
                        "time": ts,
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": 20001 + (idx % 4),
                        "bwpId": 0,
                        "frm": 100 + idx // 20,
                        "subFrm": (idx % 20) // 2,
                        "slot": idx % 2,
                        "symIdx": 10,
                        "resourceId": idx % 2,
                        "freqUserRbNum": 48,
                        "usrRsrp": rsrp_v,
                        "srsUeNiDb": -105.0 + (idx % 3) * 0.1,  # balanced across A and B
                        "preSinr": pre_v,
                        "postSinrPerUe[0]": post_v,
                        "instBfSinrGain[0]": post_v - pre_v,
                        "taValue": 10 + (idx % 3),
                    }
                )
                l2_rows.append(
                    {
                        "time": ts,
                        "logicCellId": 101,
                        "l2PhyCellInst": 1,
                        "crnti": 20001 + (idx % 4),
                        "ambr": "1000M",
                        "tb0TbByteLength": tb_val,
                        "allocRbNum": 50,
                        "suRank": 2,
                        "cw0SuMcs": 18,
                        "tb0AckNack": 0 if idx % 10 != 0 else 1,
                    }
                )
                idx += 1

        l1_csv = _write_csv(tmp_path / f"simpson_{arm}_l1.csv", l1_fields, l1_rows)
        l2_csv = _write_csv(tmp_path / f"simpson_{arm}_l2.csv", l2_fields, l2_rows)
        ds, _ = ingest_dataset([str(l1_csv)], settings=rt.settings, db=rt.db, display_name=f"arm_{arm}")
        attach_l2_537_to_dataset([str(l2_csv)], settings=rt.settings, db=rt.db, dataset_id=ds.dataset_id)
        ds_ids.append(ds.dataset_id)
        mounts.append(
            SessionDatasetMount(session_id="sess_v68", dataset_id=ds.dataset_id, role_arm=arm, label=f"Arm {arm}", enabled=True)
        )
    return ds_ids, mounts


# ---------------------------------------------------------------------------
# 1. W3-F1 T1: Simpson reversal under explicit candidate_confounders / strata_col,
#    companion L1 check on v_l2_537_valid, INV-3 L1 guard, & Simpson fallback REFUTED
# ---------------------------------------------------------------------------


def test_v68_w3_f1_t1_audit_confounders_unions_presinr_and_companion_l1(tmp_path: Path) -> None:
    """W3-F1 T1: Explicit candidate_confounders/strata_col=['srsUeNiDb'] & unresolvable L2 target STILL catch preSinr Simpson reversal;
    calling audit_confounders on v_l2_537_valid with L1 mounted runs companion L1 Simpson check."""
    _, rt = _make_runtime(tmp_path)
    ds_ids, mounts = _ingest_simpson_ab_dual_layer(tmp_path, rt)

    # Case 1: Explicit candidate_confounders=["srsUeNiDb"] + strata_col="srsUeNiDb" + unresolvable L2 target on L1 view
    art_l1 = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "view": "v_l1_srs_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "candidate_confounders": ["srsUeNiDb"],
            "strata_col": "srsUeNiDb",
            "target_metric": "se_byte_per_rb",  # unresolvable L2 metric on L1 view -> must fall back to postSinrPerUe[0]
        },
        dataset_ids=ds_ids,
        mounts=mounts,
    )
    sd_l1 = art_l1.summary_dict
    assert sd_l1["simpson_reversal"] is True, sd_l1
    assert any(c.lower() == "presinr" for c in sd_l1.get("confounders_checked") or []), sd_l1
    assert any(c.lower() == "presinr" for c in sd_l1.get("imbalanced_confounders") or []), sd_l1
    assert str(sd_l1.get("strata_col") or "").lower() == "presinr", sd_l1
    assert sd_l1["overall_diff_p50"] < 0 and sd_l1["stratified_diff_p50"] > 0, sd_l1
    assert any("[SIMPSON_PARADOX]" in lim for lim in art_l1.limitations), art_l1.limitations

    # Case 2: audit_confounders on v_l2_537_valid while L1 is mounted -> companion L1 preSinr Simpson check triggers
    art_l2 = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "view": "v_l2_537_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_metric": "tb0TbByteLength",
        },
        dataset_ids=ds_ids,
        mounts=mounts,
    )
    sd_l2 = art_l2.summary_dict
    assert sd_l2["simpson_reversal"] is True, sd_l2
    assert any(c.lower() == "presinr" for c in sd_l2.get("imbalanced_confounders") or []), sd_l2
    assert isinstance(sd_l2.get("companion_l1_simpson"), dict), sd_l2
    assert any("[SIMPSON_PARADOX]" in lim for lim in art_l2.limitations), art_l2.limitations
    assert "$.stratified_diff_p50" in art_l2.claimable_metrics, list(art_l2.claimable_metrics.keys())

    # Case 3: INV-3 L1 confounder guard rejects L2-only audit without L1 confounders when L1 is mounted,
    # and accepts the L1 audit with preSinr + strata_summary.
    proposal = ConclusionProposal(
        conclusion_kind=ConclusionKind.AB_EVALUATION,
        summary_points=["按 preSinr 分层后 B 组优于 A 组"],
        premise_verdicts=[],
    )
    state_l2_only = {
        "mounted_sources": ["l1_srs", "l2_537"],
        "audit_events": [
            {
                "op": "audit_confounders",
                "view": "v_l2_537_valid",
                "confounders_checked": ["suRank"],
                "imbalanced_confounders": ["suRank"],
                "strata_summary": [],
            }
        ],
    }
    proposal_dict = proposal.model_dump(mode="json")
    viol_l2_only = _check_inv3_confounder_audit(state_l2_only, [], proposal_dict)
    assert viol_l2_only is not None and "L1" in viol_l2_only

    state_l1_ok = {
        "mounted_sources": ["l1_srs", "l2_537"],
        "audit_events": [sd_l1["audit_event"]],
    }
    assert _check_inv3_confounder_audit(state_l1_ok, [], proposal_dict) is None

    # Case 4: Synthesizer with empty raw_verdicts=[] + simpson_reversal=True synthesizes REFUTED + 【前提纠偏】 banner
    strat_claim = _make_claim(
        "c_strat", "$.stratified_diff_p50", 2.5, "dB", "按 preSinr 分层加权 postSinr 差值 (B-A)"
    )
    rep = build_universal_deterministic_fallback_report(
        analysis_id="ana_v68_simpson",
        question="B 组相比 A 组是不是整体变差了？",
        claims=[strat_claim],
        premise_verdicts=[],
        artifacts=[art_l1],
    )
    assert any(pv.verdict == "REFUTED" for pv in rep.premise_verdicts), rep.premise_verdicts
    assert "【前提纠偏" in rep.direct_answer and "【前提纠偏" in rep.chat_summary


# ---------------------------------------------------------------------------
# 2. W3-F1 T2: >220-char truncated L2 SQL & L2-only metric purge on preSinr < 10 dB
# ---------------------------------------------------------------------------


def test_v68_w3_f1_t2_truncated_l2_sql_and_metrics_purged_on_weak_field() -> None:
    """W3-F1 T2: >220-char L2 SQL (truncated before FROM v_l2_537_valid) + L2-only claims/deltas/summary_points
    are purged on preSinr < 10 dB queries, pushed into forbidden_tainted_values, and boundary note is injected."""
    question = "只看 preSinr < 10 dB 的弱场用户，B 组在 L1 postSinr 和 L2 吞吐/BLER 上真的比 A 组好吗？"
    long_l2_sql = (
        "SELECT role_arm, COUNT(*) AS sched_cnt, "
        "ROUND(AVG(tb0TbByteLength + COALESCE(tb1TbByteLength, 0)), 2) AS tb_total_bytes, "
        "ROUND(SUM(tb0TbByteLength) / NULLIF(SUM(allocRbNum), 0), 2) AS se_byte_per_rb, "
        "ROUND(100.0 * AVG(CASE WHEN tb0AckNack = 1 THEN 1.0 ELSE 0.0 END), 2) AS bler_pct, "
        "ROUND(AVG(suRank), 2) AS avg_su_rank, ROUND(AVG(cw0SuMcs), 2) AS avg_mcs "
        "FROM v_l2_537_valid GROUP BY role_arm ORDER BY role_arm"
    )
    # Confirm truncation before FROM v_l2_537_valid (the exact V-67 root cause)
    truncated_digest = long_l2_sql[:220]
    assert "v_l2_537" not in truncated_digest

    art_l1 = ToolArtifact(
        artifact_id="art_l1_weak",
        tool_name="run_sql",
        op="sql",
        evidence_type=EvidenceType.GROUP_COMPARISON,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="qfp_l1_w",
        semantic_fingerprint="sfp_l1_w",
        summary_json_path="/tmp/l1_weak.json",
        sha256="a" * 64,
        row_count=2,
        brief_highlights="弱场 L1 postSinr 对比",
        summary_dict={"sql": "SELECT role_arm, rf_p50(\"postSinrPerUe[0]\") AS p50_post FROM v_l1_srs_valid WHERE preSinr < 10 GROUP BY role_arm"},
    )
    art_l2 = ToolArtifact(
        artifact_id="art_l2_full",
        tool_name="run_sql",
        op="sql",
        evidence_type=EvidenceType.GROUP_COMPARISON,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="qfp_l2_f",
        semantic_fingerprint="sfp_l2_f",
        summary_json_path="/tmp/l2_full.json",
        sha256="b" * 64,
        row_count=2,
        brief_highlights="全量 L2 537 对比",
        summary_dict={"sql": long_l2_sql, "view": "v_l2_537_valid"},
    )

    c_l1_a = _make_claim(
        "c_l1_a", "art_l1_weak::$.rows[0].p50_post", 6.0, "dB", "弱场 A 组 postSinr 中位数",
        artifact_id="art_l1_weak", digest="SELECT ... FROM v_l1_srs_valid WHERE preSinr < 10",
    )
    c_l1_b = _make_claim(
        "c_l1_b", "art_l1_weak::$.rows[1].p50_post", 9.0, "dB", "弱场 B 组 postSinr 中位数",
        artifact_id="art_l1_weak", digest="SELECT ... FROM v_l1_srs_valid WHERE preSinr < 10",
    )
    c_l2_tb = _make_claim(
        "c_l2_tb", "art_l2_full::$.rows[0].tb_total_bytes", 1288.0, "Byte", "L2 A 组 tb_total_bytes",
        artifact_id="art_l2_full", digest=truncated_digest,
    )
    c_l2_se = _make_claim(
        "c_l2_se", "art_l2_full::$.rows[0].se_byte_per_rb", 25.76, "Byte/RB", "L2 A 组 se_byte_per_rb",
        artifact_id="art_l2_full", digest=truncated_digest,
    )
    c_l2_bler = _make_claim(
        "c_l2_bler", "art_l2_full::$.rows[0].bler", 7.8, "%", "L2 A 组 bler",
        artifact_id="art_l2_full", digest=truncated_digest,
    )

    captured_payload: dict[str, Any] = {}

    class _FakeLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            captured_payload[f"call_{self.calls}"] = json.loads(user_prompt)
            if self.calls == 1:
                # Deliberately echo purged L2 number 1288 to verify Verifier 3.0 Pass 1 rejects it!
                return {
                    "report_markdown": "### 弱场结论\n- L1 弱场 postSinr：A 组 6.0 dB，B 组 9.0 dB。\n- L2 传输块 1288 Byte。",
                    "chat_summary": "- L1 弱场 postSinr B 组 9.0 dB 优于 A 组 6.0 dB。",
                }
            # On repair call, obey boundary and report only L1
            return {
                "report_markdown": (
                    "### 弱场结论\n"
                    "- 在 preSinr < 10 dB 弱场条件下，L1 postSinr 中位数由 A 组 6.0 dB 提升至 B 组 9.0 dB。\n"
                    "- 观测边界：L2 537 视图不含 preSinr 列，无法按 preSinr 门限切分弱场样本。"
                ),
                "chat_summary": "- 弱场 preSinr < 10 dB 下 L1 postSinr 由 6.0 dB 升至 9.0 dB；L2 537 不含 preSinr 列。",
            }

    state = {
        "analysis_id": "ana_v68_w3f1_t2",
        "question": question,
        "mounted_sources": ["l1_srs", "l2_537"],
        "auto_derived_deltas": [
            {"column": "p50_post", "label": "postSinr 差值", "val_a": 6.0, "val_b": 9.0, "signed_delta": 3.0, "abs_delta": 3.0},
            {"column": "tb_total_bytes", "label": "传输块字节数差值", "val_a": 1288.0, "val_b": 1044.0, "signed_delta": -244.0, "abs_delta": 244.0},
            {"column": "se_byte_per_rb", "label": "频谱效率差值", "val_a": 25.76, "val_b": 20.88, "signed_delta": -4.88, "abs_delta": 4.88},
        ],
    }
    reg_in = {
        c.claim_id: ClaimableMetric(
            metric_path=c.metric_path,
            value=c.value,
            unit=c.unit,
            label=c.claim_text,
            sql_or_op_digest=c.sql_or_op_digest,
            sample_size=c.sample_size,
            provenance_kind=c.provenance_kind,
        )
        for c in (c_l1_a, c_l1_b, c_l2_tb, c_l2_se, c_l2_bler)
    }
    prop_in = ConclusionProposal(
        conclusion_kind=ConclusionKind.AB_EVALUATION,
        summary_points=[
            "弱场 preSinr < 10 dB 下 L1 postSinr B 组 9.0 dB 高于 A 组 6.0 dB；L2 侧不含 preSinr，全量传输块字节数 A 组 1288 Byte。",
            "全量 L2 537 频谱效率 se_byte_per_rb 为 25.76，误块率 bler 为 7.8%。",
        ],
    )
    fake_llm = _FakeLLM()
    report = synthesize_v70_report(
        state,
        claim_registry=reg_in,
        artifacts=[art_l1, art_l2],
        conclusion_proposal=prop_in,
        llm_client=fake_llm,
    )

    # First LLM draft echoing 1288 MUST have been rejected -> triggered call_2
    assert fake_llm.calls == 2, f"Expected Pass 1 rejection of purged L2 value 1288; calls={fake_llm.calls}"
    kept_cids = {c.claim_id for c in report.verified_claims}
    assert kept_cids == {"c_l1_a", "c_l1_b"}, kept_cids
    # Check call_1 payload had L2 claims, deltas, and L2 clauses stripped from summary_points
    p1 = captured_payload["call_1"]
    assert all("tb_total_bytes" not in str(d) and "se_byte_per_rb" not in str(d) for d in p1["derived_deltas"]), p1["derived_deltas"]
    assert all("1288" not in sp and "se_byte_per_rb" not in sp and "传输块" not in sp for sp in p1["summary_points"]), p1["summary_points"]
    assert any("L2 537 视图不含 preSinr 列" in b for b in report.boundary_and_gaps), report.boundary_and_gaps
    assert "1288" not in report.direct_answer and "25.76" not in report.direct_answer


# ---------------------------------------------------------------------------
# 3. BT-09: Empty raw_verdicts=[] small-N REFUTED auto-synthesis + fallback preservation
# ---------------------------------------------------------------------------


def test_v68_bt09_empty_raw_verdicts_synthesizes_refuted_and_preserves_fallback() -> None:
    """BT-09: Empty raw_verdicts=[] with small-N (N=3, alias 'total') synthesizes REFUTED + 【前提纠偏】 banner;
    _synthesize_fallback_proposal preserves prior premise_verdicts; _SAMPLE_SIZE_COL_NAMES includes broadened aliases."""
    question = "是不是 BWP 3 配置有严重缺陷导致全网 SINR 最差？"
    for alias in ("total", "records", "num_records", "record_num", "sample_num", "row_num"):
        assert alias in _SAMPLE_SIZE_COL_NAMES, f"Missing {alias} in _SAMPLE_SIZE_COL_NAMES"

    c_sinr = _make_claim("c_sinr", "$.rows[0].avg_sinr", -2.4, "dB", "BWP 3 平均 SINR", sample_size=500)
    c_total = _make_claim("c_n3", "$.rows[0].total", 3.0, "", "BWP 3 total", sample_size=3)

    # Direct validate_premise_verdicts with empty raw_verdicts=[]
    validated, viols = validate_premise_verdicts([], [c_sinr, c_total], question=question)
    assert len(validated) == 1
    assert validated[0].verdict == "REFUTED"
    assert validated[0].verified_claim_id == "c_n3"
    assert validated[0].actual_numeric_value == 3.0
    assert viols

    # End-to-end deterministic fallback report with premise_verdicts=[] -> 【前提纠偏】 banner present
    rep = build_universal_deterministic_fallback_report(
        analysis_id="ana_v68_bt09",
        question=question,
        claims=[c_sinr, c_total],
        premise_verdicts=[],
    )
    assert any(pv.verdict == "REFUTED" for pv in rep.premise_verdicts), rep.premise_verdicts
    assert "【前提纠偏" in rep.direct_answer and "【前提纠偏" in rep.chat_summary

    # _synthesize_fallback_proposal preserves prior premise_verdicts instead of wiping to []
    prior_pv = {
        "premise_id": "p1",
        "premise_text": "BWP 3 配置有严重缺陷",
        "expected_direction": "LOWER",
        "verified_claim_id": "c_n3",
        "actual_numeric_value": 3.0,
        "verdict": "REFUTED",
    }
    fb_prop = _synthesize_fallback_proposal(
        {
            "has_ab_arms": False,
            "conclusion_proposal": {"premise_verdicts": [prior_pv]},
        },
        reason="budget_exhausted",
    )
    fb_pvs = fb_prop["premise_verdicts"]
    assert len(fb_pvs) == 1
    assert fb_pvs[0]["verdict"] == "REFUTED"
    assert fb_pvs[0]["verified_claim_id"] == "c_n3"

    # Also verify static prompt keeps "ORDER BY uwTime LIMIT 12" verbatim
    assert "ORDER BY uwTime LIMIT 12" in build_static_system_prompt()


# ---------------------------------------------------------------------------
# 4. BT-08: Session audit_events carry-forward when mount_config_hash unchanged
# ---------------------------------------------------------------------------


def test_v68_bt08_session_audit_events_carry_forward_on_same_mount_hash(tmp_path: Path) -> None:
    """BT-08: v70_intake_node restores reusable confounder audit_events when mount_config_hash is unchanged,
    neutralizes prior-turn simpson_reversal, and does NOT carry forward after mount_config_hash changes."""
    _, rt = _make_runtime(tmp_path)
    ds_ids, mounts = _ingest_simpson_ab_dual_layer(tmp_path, rt)
    sess = rt.db.create_session("bt08_carry_test")
    mounts_sess = [m.model_copy(update={"session_id": sess.session_id}) for m in mounts]
    for m_obj in mounts_sess:
        rt.db.mount_dataset(m_obj)
    mount_hash = compute_mount_config_hash(mounts_sess)

    # Run audit_confounders on Turn 1 to persist a real artifact in rt
    art_aud = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "view": "v_l1_srs_valid",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
            "target_metric": "postSinrPerUe[0]",
        },
        dataset_ids=ds_ids,
        mounts=mounts_sess,
    )
    assert art_aud.summary_dict["simpson_reversal"] is True

    # Save working memory with that audit artifact indexed under current mount_hash
    plan = InvestigationPlan(
        plan_id="plan_bt08",
        session_id=sess.session_id,
        title="A/B 对比计划",
        problem_statement="对比 A/B 组干扰与 SINR",
        root_question="对比 A/B 组干扰与 SINR",
        primary_intent=PrimaryIntent.AB_COMPARISON,
        artifact_index=[
            ArtifactIndexEntry(
                artifact_id=art_aud.artifact_id,
                tool_name="run_stat_tool",
                op="audit_confounders",
                evidence_type=EvidenceType.CONFOUNDER_CHECK,
                dataset_ids=ds_ids,
                mount_config_hash=mount_hash,
                reusable=True,
                brief="Turn 1 confounder audit",
            )
        ],
    )
    mem = SessionWorkingMemory(session_id=sess.session_id, active_plan=plan)
    rt.db.save_session_working_memory(mem)

    # Turn 2 with unchanged mounts & same metric family/scope -> audit_events carried forward & simpson_reversal neutralized
    intake_out = v70_intake_node(
        {
            "session_id": sess.session_id,
            "analysis_id": "ana_bt08_t2",
            "question": "再看下两组整体 postSinr 收益对比",
        },
        rt,
    )
    carried = intake_out.get("audit_events") or []
    assert len(carried) >= 1, intake_out
    ev0 = carried[0]
    assert ev0.get("op") == "audit_confounders"
    assert ev0.get("carried_from_prior_turn") is True
    assert ev0.get("simpson_reversal") is False
    assert ev0.get("prior_turn_simpson_reversal") is True
    # Carried event satisfies INV-3 L1 confounder guard on same-scope Turn 2!
    prop_t2 = ConclusionProposal(conclusion_kind=ConclusionKind.AB_EVALUATION, summary_points=["postSinr 收益差值"])
    assert (
        _check_inv3_confounder_audit(
            {"mounted_sources": ["l1_srs", "l2_537"], "audit_events": carried},
            [],
            prop_t2.model_dump(mode="json"),
        )
        is None
    )

    # V-73: Turn 2b targeting a DIFFERENT metric family (srsUeNiDb vs postSinr) and new subset (symIdx=10) -> MUST invalidate carry-forward!
    intake_cross_scope = v70_intake_node(
        {
            "session_id": sess.session_id,
            "analysis_id": "ana_bt08_t2b",
            "question": "那在 symIdx=10 上两组 srsUeNiDb 差多少？",
        },
        rt,
    )
    assert intake_cross_scope.get("audit_events") == []

    # Now mutate mounts (disable Arm B) -> mount_config_hash changes -> audit_events MUST NOT carry forward
    rt.db.mount_dataset(mounts_sess[1].model_copy(update={"enabled": False}))
    intake_changed = v70_intake_node(
        {
            "session_id": sess.session_id,
            "analysis_id": "ana_bt08_t3",
            "question": "再看整体 postSinr 对比",
        },
        rt,
    )
    assert intake_changed.get("audit_events") == []


# ---------------------------------------------------------------------------
# 5. W3-A4: joint_l1_l2 entity whitelist, linear means, sandbox_sql priority,
#    repair cap 140, and Verifier 3.0 chart-count exemption
# ---------------------------------------------------------------------------


def test_v68_w3_a4_joint_whitelist_claim_priority_and_chart_count_exemption(tmp_path: Path) -> None:
    """W3-A4: joint_l1_l2 emits queried_entity_whitelist & linear means/counts; sandbox_sql ranks ahead of bulk joint;
    repair cap >= 140; '产出 15 张联合对比图' passes Verifier 3.0."""
    _, rt = _make_runtime(tmp_path)
    ds_ids, mounts = _ingest_simpson_ab_dual_layer(tmp_path, rt)

    # Run joint_l1_l2 via both run_joint_ambr_analysis and domain_workflow
    art_joint, _ = run_joint_ambr_analysis(rt, dataset_ids=ds_ids, mounts=mounts)
    wl = art_joint.summary_dict.get("queried_entity_whitelist") or {}
    assert "ambr" in wl and len(wl["ambr"]) >= 1, wl
    assert "crnti" in wl and 20001 in [int(x) for x in wl["crnti"]], wl
    assert "cell_key" in wl and len(wl["cell_key"]) >= 1, wl
    assert "wall_time_hms" in wl and len(wl["wall_time_hms"]) >= 1, wl

    c_keys = set(art_joint.claimable_metrics.keys())
    assert any(k.endswith(".ambr_mapping.ambr_count") for k in c_keys), c_keys
    assert any(k.endswith(".valid_drb_rows") for k in c_keys), c_keys
    assert any(k.endswith(".total_tb_bytes") for k in c_keys), c_keys
    assert any(k.endswith(".total_alloc_rb") for k in c_keys), c_keys
    assert any(k.endswith(".linear_mean_usrRsrp") for k in c_keys), c_keys
    assert any(k.endswith(".linear_mean_srsUeNiDb") for k in c_keys), c_keys

    # Also verify domain_workflow(workflow='joint_l1_l2') propagates queried_entity_whitelist
    art_dw = run_stat_tool(
        rt,
        op="domain_workflow",
        params={"workflow": "joint_l1_l2"},
        dataset_ids=ds_ids,
        mounts=mounts,
    )
    dw_wl = art_dw.summary_dict.get("queried_entity_whitelist") or {}
    assert "ambr" in dw_wl and "crnti" in dw_wl, dw_wl

    # Verify sandbox_sql claims rank ahead of 130 bulk joint_l1_l2 claims and repair cap holds >= 130
    bulk_joint_claims = [
        _make_claim(
            f"cj_{i}", f"$.datasets.ds1.l1_summary.1000M.m_{i}", float(i + 10), "dB", f"联合指标 {i}",
            artifact_id="art_joint_bulk", provenance_kind="stat_tool",
        )
        for i in range(125)
    ]
    sql_top_claim = _make_claim(
        "c_sql_top", "$.rows[0].err_cnt", 42.0, "条", "Top 错误 CRNTI 20001 错误次数",
        artifact_id="art_sql_1", provenance_kind="sandbox_sql",
    )
    ordered = _prioritize_claims_for_display(bulk_joint_claims + [sql_top_claim])
    assert ordered[0].claim_id == "c_sql_top", [c.claim_id for c in ordered[:5]]

    _, repair_payload = _build_v70_repair_prompts(
        question="按 AMBR 联合对比 L1/L2 并定位 Top 错误 CRNTI",
        claims=ordered,
        repair_attempt=1,
        max_repairs=2,
        prev_draft_report="测试草稿",
        prev_draft_chat="测试摘要",
        diagnostics=[{"error_kind": "UNVERIFIED_STAT_NUMBER", "token": "999"}],
        repair_report=True,
        repair_chat=True,
        queried_entities=dw_wl,
    )
    assert len(repair_payload["claim_table"]) == 126
    assert "42" in str(repair_payload["claim_table"][0]["v"]) and "20001" in str(repair_payload["claim_table"][0]["label"])

    # Verifier 3.0 exempts "产出 15 张联合对比图" and whitelisted CRNTI from joint_l1_l2
    v_res = verify_natural_report_dual_ledger(
        "本次按 AMBR=1000M 联合分析覆盖 CRNTI=20001（错误次数 42 条），共产出 15 张联合对比图。",
        [sql_top_claim],
        queried_entities=dw_wl,
        question="联合分析 L1 和 L2",
    )
    assert v_res["is_valid"] is True, v_res["diagnostics"]


# ---------------------------------------------------------------------------
# 6. W3-E1: Clean L2 tb_total_bytes NOT tainted + Verifier 3.0 Rank/stream/flag/
#    drop-verb/recommendation exemptions
# ---------------------------------------------------------------------------


def test_v68_w3_e1_clean_l2_not_tainted_and_verifier3_exemptions() -> None:
    """W3-E1: Clean L2 tb_total_bytes=2400 is NOT falsely tainted (raw L1 sentinel IS tainted);
    Rank/stream/flag/drop-verb/recommendation expressions pass Verifier 3.0 while fabricated counts stay blocked."""
    # 1) supersede_tainted_claims must NOT taint clean L2 tb_total_bytes=2400 alongside 120
    reg_l2: dict[str, dict[str, Any]] = {
        "c_tb_r1": {
            "metric_path": "$.rows[0].tb_total_bytes",
            "source_column": "tb_total_bytes",
            "label": "Rank 1 tb_total_bytes",
            "value": 120.0,
            "unit": "",
            "sql_or_op_digest": "SELECT suRank, AVG(tb_total_bytes) FROM v_l2_537_valid GROUP BY suRank",
            "suspect_sentinel_unfiltered": False,
            "status": "ACTIVE",
        },
        "c_tb_r4": {
            "metric_path": "$.rows[1].tb_total_bytes",
            "source_column": "tb_total_bytes",
            "label": "Rank 4 tb_total_bytes",
            "value": 2400.0,
            "unit": "",
            "sql_or_op_digest": "SELECT suRank, AVG(tb_total_bytes) FROM v_l2_537_valid GROUP BY suRank",
            "suspect_sentinel_unfiltered": False,
            "status": "ACTIVE",
        },
        # Raw L1 sentinel-contaminated usrRsrp MUST still be tainted!
        "c_rsrp_clean": {
            "metric_path": "$.clean.usrRsrp",
            "source_column": "usrRsrp",
            "label": "清洗后 usrRsrp",
            "value": -85.0,
            "unit": "dBm",
            "sql_or_op_digest": "SELECT rf_dbm_mean(usrRsrp) FROM v_l1_srs_valid",
            "suspect_sentinel_unfiltered": False,
            "status": "ACTIVE",
        },
        "c_rsrp_raw": {
            "metric_path": "$.raw.usrRsrp",
            "source_column": "usrRsrp",
            "label": "未清洗 usrRsrp",
            "value": 32767.0,
            "unit": "dBm",
            "sql_or_op_digest": "SELECT AVG(usrRsrp) FROM v_l1_srs_raw",
            "suspect_sentinel_unfiltered": True,
            "status": "ACTIVE",
        },
    }
    bl = supersede_tainted_claims(reg_l2, [])
    assert reg_l2["c_tb_r4"]["status"] == "ACTIVE", reg_l2["c_tb_r4"]
    assert reg_l2["c_tb_r1"]["status"] == "ACTIVE", reg_l2["c_tb_r1"]
    assert reg_l2["c_rsrp_raw"]["status"] == "SUPERSEDED_TAINTED", reg_l2["c_rsrp_raw"]
    assert not any(abs(float(b["value"]) - 2400.0) < 1e-3 for b in bl), bl
    assert any(abs(float(b["value"]) - 32767.0) < 1e-3 for b in bl), bl

    # 2) Verifier 3.0 passes W3-E1 / W3-C1 T2 natural expressions on pure-L2
    c_bler = _make_claim("c_bler", "$.bler_r4", 28.5, "%", "高 Rank BLER")
    c_drop = _make_claim("c_drop", "$.bf_delta", -7.21, "dB", "后两流增益差值")
    ok_l2_text = (
        "高 Rank（3~4）调度场景（即 Rank 3 与 4、3~4 流、最高达到 4 流）下，"
        "当 tb0AckNack=1 / harqNackFlag=1 且 weightTypeDlsch=2 时误块率达 28.5%，"
        "流 2 与 3 增益骤降 7.21 dB（跌幅 7.21 dB）。"
        "由于当前仅挂载 L2 537 日志，建议补充采集 L1 SRS 日志进一步排查信道质量。"
    )
    res_ok = verify_natural_report_dual_ledger(
        ok_l2_text,
        [c_bler, c_drop],
        mounted_sources=["l2_537"],
        question="分析高 Rank 场景误块率升高的原因",
    )
    assert res_ok["is_valid"] is True, res_ok["diagnostics"]

    # 3) Negative checks: fabricated count phrases & assertive L1 speculation on pure-L2 stay BLOCKED
    for bad_txt in (
        "高 Rank 场景共影响 3 个小区，误块率 28.5%。",
        "异常共涉及 3 个流，误块率 28.5%。",
    ):
        r_bad = verify_natural_report_dual_ledger(bad_txt, [c_bler], mounted_sources=["l2_537"], question="分析误块率")
        assert r_bad["is_valid"] is False, f"Should block fabricated count: {bad_txt}"

    r_oos = verify_natural_report_dual_ledger(
        "高 Rank 误块率 28.5%，原因在于 L1 SRS 的 usrRsrp 过低且 srsUeNiDb 飙升导致。",
        [c_bler],
        mounted_sources=["l2_537"],
        question="分析高 Rank 误块率升高原因",
    )
    assert r_oos["is_valid"] is False, r_oos["diagnostics"]
    assert any(d["error_kind"] == "OUT_OF_BOUNDARY_SPECULATION" for d in r_oos["diagnostics"]), r_oos["diagnostics"]


# ---------------------------------------------------------------------------
# 7. W3-C1 T1/T2 & W3-C2: Multi-series charts, deduplicated t0 label,
#    all-4-stream & key_invariants claims, and index.html Y-axis/markLine layout
# ---------------------------------------------------------------------------


def test_v68_w3_c1_c2_multi_series_charts_dedup_t0_and_index_html(tmp_path: Path) -> None:
    """W3-C1 T1/T2 & W3-C2: anchor_anomaly_window & decompose_window_contrast emit 4-stream instBfSinrGain &
    per-resourceId usrRsrp multi-series charts with deduplicated t0 markLine label; scan_t0 registers invariants
    without 'raw' unit; index.html has updated nameGap/topPx/markLine offset."""
    _, rt = _make_runtime(tmp_path)

    l1_fields = [
        "time", "logicCellId", "l2PhyCellInst", "crnti", "bwpId",
        "frm", "subFrm", "slot", "symIdx", "resourceId", "freqUserRbNum",
        "usrRsrp", "srsUeNiDb", "preSinr", "taValue",
        "instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]",
        "postSinrPerUe[0]", "postSinrPerUe[1]", "postSinrPerUe[2]", "postSinrPerUe[3]",
        "cheReliaRho[0]", "cheReliaRho[1]", "cheReliaRho[2]", "cheReliaRho[3]",
        "resourceDtxStatus", "srsSpfSwitch",
    ]
    l2_fields = [
        "time", "logicCellId", "l2PhyCellInst", "crnti", "ambr",
        "tb0TbByteLength", "allocRbNum", "suRank", "cw0SuMcs", "tb0AckNack", "weightTypeDlsch",
    ]
    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []
    # 60 seconds: 09:20:00..09:20:29 (ref) -> 09:20:30..09:20:59 (anom, streams 2&3 & resourceId 2&3 drop!)
    for i in range(120):
        sec = i // 2
        ts = f"09:20:{sec:02d}"
        is_anom = sec >= 30
        rid = i % 4
        res_bad = is_anom and rid in (2, 3)
        l1_rows.append(
            {
                "time": ts,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 30001,
                "bwpId": 0,
                "frm": 600 + i // 4,
                "subFrm": (i % 4) * 2,
                "slot": i % 2,
                "symIdx": 10,
                "resourceId": rid,
                "freqUserRbNum": 48,
                "usrRsrp": -108.0 if res_bad else -86.0,
                "srsUeNiDb": -104.0,
                "preSinr": 12.0 if res_bad else 18.0,
                "taValue": 25 + (i % 2),  # steady invariant with raw unit in catalog (symmetric jitter avoids Parquet constant pruning)
                "instBfSinrGain[0]": 6.0,
                "instBfSinrGain[1]": 5.8,
                "instBfSinrGain[2]": -3.5 if is_anom else 5.5,
                "instBfSinrGain[3]": -4.0 if is_anom else 5.4,
                "postSinrPerUe[0]": 22.0,
                "postSinrPerUe[1]": 21.5,
                "postSinrPerUe[2]": 10.0 if is_anom else 21.0,
                "postSinrPerUe[3]": 9.5 if is_anom else 20.8,
                "cheReliaRho[0]": 0.92,
                "cheReliaRho[1]": 0.90,
                "cheReliaRho[2]": 0.35 if is_anom else 0.89,
                "cheReliaRho[3]": 0.30 if is_anom else 0.88,
                "resourceDtxStatus": 0,
                "srsSpfSwitch": 1,
            }
        )
        l2_rows.append(
            {
                "time": ts,
                "logicCellId": 101,
                "l2PhyCellInst": 1,
                "crnti": 30001,
                "ambr": "1000M",
                "tb0TbByteLength": 900 if is_anom else 2400,
                "allocRbNum": 50,
                "suRank": 4,
                "cw0SuMcs": 12 if is_anom else 22,
                "tb0AckNack": 1 if (is_anom and i % 3 == 0) else 0,
                "weightTypeDlsch": 1,
            }
        )

    l1_csv = _write_csv(tmp_path / "c1c2_l1.csv", l1_fields, l1_rows)
    l2_csv = _write_csv(tmp_path / "c1c2_l2.csv", l2_fields, l2_rows)
    ds, _ = ingest_dataset([str(l1_csv)], settings=rt.settings, db=rt.db, display_name="c1c2_ds")
    attach_l2_537_to_dataset([str(l2_csv)], settings=rt.settings, db=rt.db, dataset_id=ds.dataset_id)
    mounts = [SessionDatasetMount(session_id="sess_c1c2", dataset_id=ds.dataset_id, label="c1c2_ds", enabled=True)]

    def _load_spec(art: ToolArtifact | None) -> Any:
        if art is None or not art.chart_spec_path:
            return None
        return json.loads(Path(art.chart_spec_path).read_text(encoding="utf-8"))

    # 1) anchor_anomaly_window on bfgain -> emits 4-stream instBfSinrGain multi-series chart with deduplicated t0 label
    art_anc_bf = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        params={"view": "v_l1_srs_valid", "metric_col": "bfgain_min_stream_val"},
        dataset_ids=[ds.dataset_id],
        mounts=mounts,
    )
    bf_child_ids = art_anc_bf.summary_dict.get("child_chart_artifact_ids") or []
    assert len(bf_child_ids) >= 2, art_anc_bf.summary_dict
    bf_charts = [rt.load_artifact(cid) for cid in bf_child_ids]
    bf_specs = [_load_spec(c) for c in bf_charts]
    bf_multi = [sp for sp in bf_specs if sp is not None and len(sp.get("series") or []) == 4]
    assert len(bf_multi) >= 1, [(c.op if c else None, len((sp or {}).get("series") or [])) for c, sp in zip(bf_charts, bf_specs)]
    for sp in bf_specs:
        assert sp is not None
        for ml in sp.get("mark_lines") or []:
            # No duplicated HH:MM:SS / HH:MM:SS
            lbl = str(ml.get("label") or "")
            assert not re.search(r"(\d{2}:\d{2}:\d{2})\s*/\s*\1", lbl), f"Duplicate t0 label: {lbl}"

    # 2) anchor_anomaly_window on usrRsrp -> emits per-resourceId multi-series chart
    art_anc_rsrp = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        params={"view": "v_l1_srs_valid", "metric_col": "usrRsrp"},
        dataset_ids=[ds.dataset_id],
        mounts=mounts,
    )
    rsrp_charts = [rt.load_artifact(cid) for cid in (art_anc_rsrp.summary_dict.get("child_chart_artifact_ids") or [])]
    rsrp_specs = [_load_spec(c) for c in rsrp_charts]
    rsrp_multi = [sp for sp in rsrp_specs if sp is not None and len(sp.get("series") or []) >= 2]
    assert len(rsrp_multi) >= 1, rsrp_specs

    # 3) decompose_window_contrast -> emits BOTH 4-stream instBfSinrGain & per-resourceId usrRsrp charts + all 4 streams
    anchor_dict = art_anc_bf.summary_dict["anchor"]
    art_dec = run_stat_tool(
        rt,
        op="decompose_window_contrast",
        params={"anchor": anchor_dict},
        dataset_ids=[ds.dataset_id],
        mounts=mounts,
    )
    dec_ids = art_dec.summary_dict.get("child_chart_artifact_ids") or []
    assert len(dec_ids) == 2, art_dec.summary_dict
    dec_charts = [rt.load_artifact(cid) for cid in dec_ids]
    dec_pairs = [(c, _load_spec(c)) for c in dec_charts]
    assert any(
        c and c.summary_dict.get("chart_mode") == "decompose_bfgain_streams" and sp and len(sp.get("series") or []) == 4
        for c, sp in dec_pairs
    )
    assert any(
        c and c.summary_dict.get("chart_mode") == "decompose_usrRsrp_by_resource" and sp and len(sp.get("series") or []) == 4
        for c, sp in dec_pairs
    )
    for _, sp in dec_pairs:
        assert sp is not None
        assert sp.get("x_unit") == "epoch_ms"
        for ml in sp.get("mark_lines") or []:
            lbl = str(ml.get("label") or "")
            assert not re.search(r"(\d{2}:\d{2}:\d{2})\s*/\s*\1", lbl), lbl

    # Intact streams [0, 1] of postSinrPerUe & cheReliaRho MUST also be registered!
    dec_c_keys = set(art_dec.claimable_metrics.keys())
    for idx_s in (0, 1, 2, 3):
        assert f"l1.stream.postSinrPerUe[{idx_s}].ref" in dec_c_keys, dec_c_keys
        assert f"l1.stream.cheReliaRho[{idx_s}].ref" in dec_c_keys, dec_c_keys

    # 4) scan_t0_switches_and_comutations -> registers key_invariants and strips 'raw' pseudo-unit
    art_scan = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        params={"anchor": anchor_dict},
        dataset_ids=[ds.dataset_id],
        mounts=mounts,
    )
    assert any(k.startswith("invariant.") for k in art_scan.claimable_metrics), list(art_scan.claimable_metrics.keys())
    for cm in art_scan.claimable_metrics.values():
        assert str(cm.unit or "").strip().lower() != "raw", cm
    assert not re.search(r"\d\s+raw\b", art_scan.brief_highlights, re.IGNORECASE), art_scan.brief_highlights

    # 5) index.html layout assertions (nameGap: 14, desktop topPx: 108, changepoint distance [8, 18] & dynamic align)
    html_text = (REPO_ROOT / "src/srs_agent/app/static/index.html").read_text(encoding="utf-8")
    assert "nameGap: 14" in html_text
    assert "distance: isCp ? [8, 18] : [6, 4]" in html_text
    assert 'cpLabel.align = isLeftHalf ? "left" : "right"' in html_text
    assert "108" in html_text


# ---------------------------------------------------------------------------
# 8. W3-B1 T3: Pseudo-unit 'raw' eliminated end-to-end while v_l1_srs_raw stays intact
# ---------------------------------------------------------------------------


def test_v68_w3_b1_t3_no_raw_pseudo_unit_leak_preserves_v_l1_srs_raw(tmp_path: Path) -> None:
    """W3-B1 T3: 'Δ=+33 raw' / '1 raw' never appears in stat_tools, compute_stats, analyze_series,
    harness_nodes registry, or final synthesizer output, while 'v_l1_srs_raw' stays intact."""
    _, rt = _make_runtime(tmp_path)
    fields = [
        "time", "logicCellId", "l2PhyCellInst", "crnti", "bwpId",
        "frm", "subFrm", "slot", "symIdx", "resourceId", "taValue", "usrRsrp",
    ]
    rows_a = [
        {
            "time": f"09:00:{i:02d}", "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 40001, "bwpId": 0,
            "frm": 10 + i, "subFrm": 0, "slot": 0, "symIdx": 10, "resourceId": 0,
            "taValue": 10 + (i % 3), "usrRsrp": -88.0,
        }
        for i in range(20)
    ]
    rows_b = [
        {
            "time": f"09:00:{i:02d}", "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 40001, "bwpId": 0,
            "frm": 10 + i, "subFrm": 0, "slot": 0, "symIdx": 10, "resourceId": 0,
            "taValue": 43 + (i % 3), "usrRsrp": -88.0,  # Δ = +33 vs Arm A
        }
        for i in range(20)
    ]
    ds_a, _ = ingest_dataset([str(_write_csv(tmp_path / "ta_a.csv", fields, rows_a))], settings=rt.settings, db=rt.db, display_name="ta_a")
    ds_b, _ = ingest_dataset([str(_write_csv(tmp_path / "ta_b.csv", fields, rows_b))], settings=rt.settings, db=rt.db, display_name="ta_b")
    mounts = [
        SessionDatasetMount(session_id="sess_ta", dataset_id=ds_a.dataset_id, role_arm="A", label="A", enabled=True),
        SessionDatasetMount(session_id="sess_ta", dataset_id=ds_b.dataset_id, role_arm="B", label="B", enabled=True),
    ]

    # 1) stat_tools compare_groups on taValue (unit: raw in v1.yaml)
    art_cmp = run_stat_tool(
        rt,
        op="compare_groups",
        params={
            "view": "v_l1_srs_valid",
            "metric_col": "taValue",
            "group_a_where": "role_arm = 'A'",
            "group_b_where": "role_arm = 'B'",
        },
        dataset_ids=[ds_a.dataset_id, ds_b.dataset_id],
        mounts=mounts,
    )
    assert not re.search(r"\d\s+raw\b", art_cmp.brief_highlights, re.IGNORECASE), art_cmp.brief_highlights
    for cm in art_cmp.claimable_metrics.values():
        assert str(cm.unit or "").strip().lower() != "raw", cm
    assert str(art_cmp.summary_dict.get("unit") or "").strip().lower() != "raw", art_cmp.summary_dict

    # 2) compute_stats SUMMARY & analyze_series PROFILE on taValue
    art_cs = run_compute_stats(rt, dataset_ids=[ds_a.dataset_id], op="summary", metrics=["taValue"])
    for cm in art_cs.claimable_metrics.values():
        assert str(cm.unit or "").strip().lower() != "raw", cm
    art_as = run_analyze_series(rt, dataset_ids=[ds_a.dataset_id], op="profile", metrics=["taValue"])
    for cm in art_as.claimable_metrics.values():
        assert str(cm.unit or "").strip().lower() != "raw", cm

    # 3) harness_nodes _merge_artifact_claims_into_registry strips 'raw' even if an upstream ClaimableMetric carries unit="raw"
    dummy_art = ToolArtifact(
        artifact_id="art_raw_unit",
        tool_name="run_stat_tool",
        op="compare_groups",
        evidence_type=EvidenceType.GROUP_COMPARISON,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="qfp_ru",
        semantic_fingerprint="sfp_ru",
        summary_json_path="/tmp/ru.json",
        sha256="c" * 64,
        row_count=40,
        brief_highlights="taValue diff",
        summary_dict={"op": "compare_groups"},
        claimable_metrics={
            "$.diff_p50": ClaimableMetric(metric_path="$.diff_p50", value=33.0, unit="raw", label="taValue 中位数差值"),
        },
    )
    reg: dict[str, dict[str, Any]] = {}
    briefs, _ = _merge_artifact_claims_into_registry(reg, dummy_art)
    assert all(str(v.get("unit") or "").strip().lower() != "raw" for v in reg.values()), reg
    assert all(str(b.get("unit") or "").strip().lower() != "raw" for b in briefs.values()), briefs

    # 4) Synthesizer strips 'Δ=+33 raw' / '1 raw' from summary_points, deltas, and final outputs,
    #    while preserving 'v_l1_srs_raw' verbatim!
    reg_raw = {
        "c_ta_diff": ClaimableMetric(metric_path="$.diff_p50", value=33.0, unit="raw", label="taValue 差值"),
        "c_ta_step": ClaimableMetric(metric_path="$.step_1", value=1.0, unit="raw", label="taValue 单步抖动"),
    }

    class _RawEchoLLM:
        is_live = True

        def chat_json(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            return {
                "report_markdown": (
                    "### TA 对比结果\n"
                    "- 基于 v_l1_srs_raw 与 v_l1_srs_valid 核查，taValue 差值为 Δ=+33 raw，最小单步抖动为 1 raw。"
                ),
                "chat_summary": "- 核查 v_l1_srs_raw 与清洗表：taValue Δ=+33 raw，单步 1 raw。",
            }

    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_v68_raw_strip",
            "question": "对比两组 taValue 差异",
            "auto_derived_deltas": [
                {"column": "taValue", "unit": "raw", "label": "Δ=+33 raw", "val_a": 11.0, "val_b": 44.0, "signed_delta": 33.0, "abs_delta": 33.0}
            ],
        },
        claim_registry=reg_raw,
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
            summary_points=["两组 taValue 差值 Δ=+33 raw，稳态抖动 1 raw（对照视图 v_l1_srs_raw）。"],
        ),
        llm_client=_RawEchoLLM(),
    )
    for txt in (rep.direct_answer, rep.chat_summary, rep.rendered_markdown):
        assert not re.search(r"\d\s+raw\b", txt, re.IGNORECASE), f"Leaked raw pseudo-unit: {txt}"
    assert "v_l1_srs_raw" in rep.direct_answer and "v_l1_srs_raw" in rep.chat_summary
