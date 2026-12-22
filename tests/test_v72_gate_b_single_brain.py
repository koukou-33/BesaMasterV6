"""BesaMaster v7.2 Phase 1 Gate A (Synthesizer) & Gate B Single-Brain Test Suite.

Covers OPT-01, OPT-04, OPT-05, OPT-06, and Gate A / Gate B acceptance gates:
1. Exact 5-node v7.0 compiled graph topology (0 extra sub-report / merge nodes).
2. Gate A static & runtime hygiene: banned OM-01/BT-01/BT-10 post-processing patches
   and `inv_steps_now >= 2 and has_chart_now` kill-switch 100% deleted;
   `ForbiddenTaintedValues` strictly limited to physical sentinel taint & bare AVG(dBm).
3. OPT-04 / Gate B: Upgraded `propose_conclusion` 4-part causal schema + 0-LLM
   1-Pass Direct Finalize in `v70_synthesizer`, with split `investigator_llm_calls`
   and `synthesizer_repair_llm_calls == 0` telemetry end-to-end through `SRSOrchestrator`.
4. OPT-05: Single-sentence surgical degradation preserves valid causal paragraphs +
   appends compact verified metrics table with 0 hallucinations (while offline/empty
   LLM hard circuit-breaker still cleanly produces 5-col deterministic fallback table).
5. OPT-06: Anomaly-driven dual-mode pacing (fast-track on stable/complete suite vs
   positive deep-mining exploration prompt on unresolved anomaly, soft-landing only
   at `remaining_inv_rounds <= 1`).
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from srs_agent.agent.graph import SRSOrchestrator, build_srs_state_graph
from srs_agent.agent.harness_nodes import build_v72_pacing_footer
from srs_agent.agent.investigator import (
    V70_TOOL_SCHEMAS,
    build_static_system_prompt,
    run_investigator_step,
)
from srs_agent.agent.synthesizer import (
    apply_surgical_sentence_degradation,
    render_structured_causal_proposal_markdown,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.llm.client import LLMMessageResponse, LLMToolCall
from srs_agent.schemas import (
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    DrillLevel,
    EvidenceType,
    PremiseVerdict,
    SessionDatasetMount,
    ToolArtifact,
    TurnMetrics,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.verifier import verify_natural_report_dual_ledger

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _make_runtime(work_dir: Path) -> tuple[Any, ToolRuntime]:
    settings = load_settings(workspace_dir=work_dir, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return settings, ToolRuntime(settings)


def _mk_claim(
    cid: str,
    val: float,
    unit: str,
    label: str,
    *,
    metric_path: str | None = None,
    digest: str = "",
    sample_size: int = 120,
    status: str = "ACTIVE",
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=cid,
        claim_text=label,
        artifact_id=f"art_{cid}",
        metric_path=metric_path or f"sql.{cid}",
        value=val,
        unit=unit,
        evidence_kind="fact",
        provenance_kind="sandbox_sql",
        sql_or_op_digest=digest,
        sample_size=sample_size,
        status=status,
    )


def _write_l1_csv(path: Path, rows: int = 24) -> Path:
    fieldnames = [
        "uwDate",
        "uwTime",
        "frmNum",
        "slotIdx",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        "taValue",
    ]
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for i in range(rows):
            writer.writerow(
                {
                    "uwDate": "2026-10-18",
                    "uwTime": f"09:00:{i % 60:02d}",
                    "frmNum": 100 + i,
                    "slotIdx": i % 4,
                    "logicCellId": 101,
                    "l2PhyCellInst": 1,
                    "crnti": 41001,
                    "resourceId": i % 2,
                    "usrRsrp": -82.0,
                    "preSinr": 16.5,
                    "srsUeNiDb": -112.0,
                    "taValue": 24,
                }
            )
    return path


# ---------------------------------------------------------------------------
# 1. Exact 5-Node Topology & Gate A Static / Runtime Hygiene
# ---------------------------------------------------------------------------


def test_gate_b_exact_5_node_v70_compiled_graph_topology(tmp_path: Path) -> None:
    """Gate B: v7.0 compiled StateGraph keeps the EXACT 5-node ring topology (0 extra nodes)."""
    _, rt = _make_runtime(tmp_path / "ws_topo")
    compiled, conn = build_srs_state_graph(rt, llm_client=None, checkpoint_db_path=tmp_path / "ckpt.sqlite")
    try:
        all_nodes = set(compiled.get_graph().nodes.keys())
        v70_nodes = {n for n in all_nodes if n.startswith("v70_")}
        assert v70_nodes == {
            "v70_intake",
            "v70_investigator",
            "v70_tool_executor",
            "v70_critic_gate",
            "v70_synthesizer",
        }, f"Unexpected v70 node set: {v70_nodes}"
        assert len(v70_nodes) == 5
        # Verify zero sub-report / map-reduce merge nodes exist anywhere in compiled graph
        for node_name in all_nodes:
            low = node_name.lower()
            assert "sub_report" not in low
            assert "subreport" not in low
            assert "merge_report" not in low
            assert "reduce" not in low
    finally:
        if conn is not None:
            conn.close()


def test_gate_a_banned_single_case_helpers_deleted_and_prompt_locked() -> None:
    """OPT-01 & Gate A: banned single-case patches & step>=2 shackle are 100% deleted; static prompt locked."""
    owned_files = [
        REPO_ROOT / "src/srs_agent/agent/synthesizer.py",
        REPO_ROOT / "src/srs_agent/agent/synthesizer_post.py",
        REPO_ROOT / "src/srs_agent/agent/harness_nodes.py",
        REPO_ROOT / "src/srs_agent/agent/investigator.py",
    ]
    banned_symbols = [
        "_collect_om01_excluded_crntis",
        "_filter_unrequested_bimodal_power_median",
        "_extract_bt10_forbidden_coord_cols",
        "_extract_forbidden_coord_cols",
        "_sanitize_forbidden_coord_cols_text",
        "inv_steps_now >= 2 and has_chart_now",
    ]
    for path in owned_files:
        content = path.read_text(encoding="utf-8")
        for sym in banned_symbols:
            assert sym not in content, f"Banned Gate A symbol {sym!r} still present in {path.name}"

    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert "ORDER BY uwTime LIMIT 12" in p1
    assert "draft_report_markdown" in p1


def test_gate_a_forbidden_tainted_values_excludes_valid_p50_and_small_n_slices() -> None:
    """OPT-01: ForbiddenTaintedValues only blocks hardware sentinel taint & bare AVG(dBm), never P50 or small-N."""
    c_lin = _mk_claim(
        "c_lin",
        -73.0,
        "dBm",
        "usrRsrp 线性功率均值",
        digest="SELECT rf_dbm_mean(usrRsrp) FROM v_l1_srs_valid",
        sample_size=200,
    )
    c_p50 = _mk_claim(
        "c_p50",
        -85.0,
        "dBm",
        "usrRsrp 中位数(P50)",
        digest="SELECT rf_p50(usrRsrp) FROM v_l1_srs_valid",
        sample_size=200,
    )
    c_small_n = _mk_claim(
        "c_small",
        18.2,
        "%",
        "CRNTI=10009 边缘用户 BLER",
        digest="SELECT crnti, AVG(bler_pct) FROM v_l2_537_valid GROUP BY crnti",
        sample_size=4,
    )
    c_arith = _mk_claim(
        "c_arith",
        -86.4,
        "dBm",
        "usrRsrp 算术平均",
        digest="SELECT AVG(usrRsrp) AS arith_rsrp FROM v_l1_srs_valid",
        sample_size=200,
    )
    c_sentinel = _mk_claim(
        "c_sent",
        1666.15,
        "Ts",
        "未清洗 TA 脏均值",
        status="SUPERSEDED_TAINTED",
        sample_size=200,
    )

    # Draft citing valid linear mean (-73.0), valid P50 (-85.0), and small-N slice (18.2%) MUST PASS 0-LLM!
    proposal = ConclusionProposal(
        conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION,
        summary_points=["线性均值 -73.0 dBm，P50 -85.0 dBm，边缘用户 10009 BLER 18.2%（N=4）。"],
        draft_report_markdown=(
            "### 现象范围\n"
            "- 实测 usrRsrp 线性功率均值为 -73.0 dBm，中位数(P50)为 -85.0 dBm（样本量 200 条）。\n\n"
            "### 伴随线索与观测边界\n"
            "- 边缘用户 CRNTI=10009 实测 BLER 为 18.2%（样本量 4 条，属小样本切片仅作风险提示）。"
        ),
        draft_chat_summary="- usrRsrp 线性均值 -73.0 dBm，P50 为 -85.0 dBm；边缘用户 10009 BLER 为 18.2%（N=4）。",
    )
    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_taint_strict",
            "question": "找出至少 20 次调度的接收功率与 BLER 情况",
            "assembled_context": {"queried_entity_whitelist": {"crnti": [10009]}},
        },
        llm_client=None,
        claim_registry={
            c.claim_id: ClaimableMetric(
                metric_path=c.metric_path,
                value=c.value,
                unit=c.unit,
                label=c.claim_text,
                provenance_kind=c.provenance_kind,
                sql_or_op_digest=c.sql_or_op_digest,
                sample_size=c.sample_size,
                status=c.status,
            )
            for c in (c_lin, c_p50, c_small_n, c_arith, c_sentinel)
        },
        conclusion_proposal=proposal,
        telemetry_out=tel,
    )
    assert tel["synthesizer_repair_llm_calls"] == 0
    assert tel["synthesizer_direct_finalize"] is True
    assert "-73.0 dBm" in rep.direct_answer
    assert "-85.0 dBm" in rep.direct_answer
    assert "18.2%" in rep.direct_answer
    # Genuine physical errors (-86.4 bare AVG(dBm) and 1666.15 sentinel taint) stay excluded from verified claims
    claim_vals = [c.value for c in rep.verified_claims]
    assert -86.4 not in claim_vals
    assert 1666.15 not in claim_vals


# ---------------------------------------------------------------------------
# 2. OPT-04 & Gate B: Upgraded propose_conclusion + 0-LLM Direct Finalize
# ---------------------------------------------------------------------------


def test_opt04_propose_conclusion_schema_and_investigator_step_preservation() -> None:
    """OPT-04: propose_conclusion schema exposes all 6 causal/draft fields & run_investigator_step preserves them."""
    pc_tool = next(t for t in V70_TOOL_SCHEMAS if t["function"]["name"] == "propose_conclusion")
    props = pc_tool["function"]["parameters"]["properties"]
    required = pc_tool["function"]["parameters"]["required"]

    for field in (
        "phenomenon_and_scope",
        "causal_chain_steps",
        "eliminated_hypotheses",
        "companion_leads_and_boundary",
        "draft_report_markdown",
        "draft_chat_summary",
        "conclusion_kind",
        "summary_points",
        "premise_verdicts",
        "memory_facts_to_upsert",
        "next_mining_leads",
    ):
        assert field in props, f"Missing field {field} in propose_conclusion schema"
    assert required == ["conclusion_kind", "summary_points", "draft_report_markdown", "draft_chat_summary"]

    class _SingleBrainMockLLM:
        is_live = True

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            return LLMMessageResponse(
                content="",
                tool_calls=[
                    LLMToolCall(
                        call_id="tc_pc_1",
                        name="propose_conclusion",
                        arguments={
                            "conclusion_kind": "CAUSAL_ATTRIBUTION",
                            "summary_points": ["资源 2 RSRP 跌落 37.5 dB 导致高阶流 BFGain 塌陷。"],
                            "phenomenon_and_scope": "09:00:00~09:00:10 窗口内资源 2 RSRP 跌落 37.5 dB。",
                            "causal_chain_steps": [
                                "L2 dlMcs 跌落 <- L1 高阶流 [2..3] BFGain 下降 12.4 dB",
                                "高阶流塌陷 <- resourceId=2 RSRP 跌落 37.5 dB",
                            ],
                            "eliminated_hypotheses": ["主动配置开关翻转次数为 0，排除人为改参。"],
                            "companion_leads_and_boundary": "底噪 NI 平稳；观测边界止于当前挂载 L1/L2 表。",
                            "draft_report_markdown": "### 现象范围\n- 资源 2 RSRP 跌落 37.5 dB。",
                            "draft_chat_summary": "- 资源 2 RSRP 跌落 37.5 dB，开关 0 翻转。",
                        },
                    )
                ],
                tokens_in=500,
                tokens_out=180,
            )

    out = run_investigator_step(
        {
            "question": "为什么高阶流增益跌落？",
            "investigator_steps": 1,
            "llm_calls_count": 1,
            "assembled_context": {"investigator_llm_calls": 1},
        },
        llm_client=_SingleBrainMockLLM(),
    )
    assert out["investigator_action"] == "PROPOSE_CONCLUSION"
    assert out["investigator_llm_calls"] == 2
    prop = out["conclusion_proposal"]
    assert prop["phenomenon_and_scope"].startswith("09:00:00")
    assert len(prop["causal_chain_steps"]) == 2
    assert prop["eliminated_hypotheses"] == ["主动配置开关翻转次数为 0，排除人为改参。"]
    assert "观测边界" in prop["companion_leads_and_boundary"]
    assert "37.5 dB" in prop["draft_report_markdown"]
    assert "37.5 dB" in prop["draft_chat_summary"]


def test_gate_b_zero_llm_direct_finalize_with_draft_and_structured_skeleton() -> None:
    """Gate B: Valid Investigator draft OR 4-part structured skeleton finalizes with 0 Synthesizer LLM calls."""

    class _ForbidSynthLLM:
        is_live = True

        def chat_json(self, **kwargs: Any) -> dict[str, Any]:
            raise AssertionError("v70_synthesizer MUST NOT call LLM on valid Investigator draft!")

        def chat_messages(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("v70_synthesizer MUST NOT call LLM on valid Investigator draft!")

    claim_reg = {
        "c1": ClaimableMetric(
            metric_path="sql.rsrp_drop",
            value=-37.5,
            unit="dB",
            label="resourceId=2 RSRP 跌落幅度",
            provenance_kind="sandbox_sql",
            sample_size=240,
        ),
        "c2": ClaimableMetric(
            metric_path="sql.bfgain_drop",
            value=-12.4,
            unit="dB",
            label="高阶流 BFGain 变化",
            provenance_kind="sandbox_sql",
            sample_size=240,
        ),
        "c3": ClaimableMetric(
            metric_path="switches.active_flips_total",
            value=0,
            unit="次",
            label="主动配置开关翻转次数",
            provenance_kind="stat_tool",
            sample_size=240,
        ),
    }

    # Case A: Full draft_report_markdown + draft_chat_summary -> 0 LLM calls
    prop_draft = ConclusionProposal(
        conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
        summary_points=["资源 2 RSRP 变化 -37.5 dB，高阶流 BFGain 变化 -12.4 dB，主动开关翻转 0 次。"],
        phenomenon_and_scope="resourceId=2 上行 RSRP 跌落 37.5 dB（样本量 240 条）。",
        causal_chain_steps=[
            "高阶流 BFGain 下降 12.4 dB <- resourceId=2 RSRP 跌落 37.5 dB。"
        ],
        eliminated_hypotheses=["主动配置开关翻转 0 次，排除人为配置变更。"],
        companion_leads_and_boundary="当前观测止于已挂载 L1/L2 表内实测。",
        draft_report_markdown=(
            "### 现象范围\n"
            "- resourceId=2 上行 RSRP 跌落 37.5 dB（样本量 240 条）。\n\n"
            "### 逐级实证链\n"
            "- 高阶流 BFGain 同步下降 12.4 dB，由 resourceId=2 功率跌落直接触发。\n\n"
            "### 已定量排除项\n"
            "- 主动配置开关翻转次数为 0 次，定量排除人为改参。\n\n"
            "### 伴随线索与观测边界\n"
            "- 当前结论严格限定于已挂载 L1/L2 表内实测范围。"
        ),
        draft_chat_summary=(
            "- resourceId=2 RSRP 跌落 37.5 dB，导致高阶流 BFGain 下降 12.4 dB。\n"
            "- 主动配置开关翻转 0 次，已定量排除人为改参。"
        ),
    )
    tel_a: dict[str, Any] = {}
    state_a: dict[str, Any] = {
        "analysis_id": "ana_direct_a",
        "question": "分析高阶流 BFGain 跌落原因",
        "assembled_context": {"queried_entity_whitelist": {"resourceId": [2]}, "mounted_sources": ["l1_srs"]},
    }
    rep_a = synthesize_v70_report(
        state_a,
        llm_client=_ForbidSynthLLM(),
        claim_registry=claim_reg,
        conclusion_proposal=prop_draft,
        telemetry_out=tel_a,
    )
    assert tel_a["synthesizer_repair_llm_calls"] == 0
    assert tel_a["synthesizer_direct_finalize"] is True
    assert state_a["assembled_context"]["synthesizer_repair_llm_calls"] == 0
    for sec in ("### 现象范围", "### 逐级实证链", "### 已定量排除项", "### 伴随线索与观测边界"):
        assert sec in rep_a.direct_answer

    # Case B: Structured 4-part causal skeleton ONLY (no draft_report_markdown) -> 0-LLM deterministic formatter!
    prop_skel = ConclusionProposal(
        conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
        summary_points=["资源 2 RSRP 跌落 37.5 dB"],
        phenomenon_and_scope="resourceId=2 RSRP 下降 37.5 dB（样本量 240 条）。",
        causal_chain_steps=["高阶流 BFGain 下降 12.4 dB 与 resourceId=2 RSRP 跌落 37.5 dB 同步发生。"],
        eliminated_hypotheses=["主动开关翻转 0 次，已定量排除配置开关变更。"],
        companion_leads_and_boundary="观测边界止于当前已挂载 L1 SRS 表。",
    )
    rendered_skel = render_structured_causal_proposal_markdown(prop_skel.model_dump())
    for sec in ("### 现象范围", "### 逐级实证链", "### 已定量排除项", "### 伴随线索与观测边界"):
        assert sec in rendered_skel

    tel_b: dict[str, Any] = {}
    rep_b = synthesize_v70_report(
        {
            "analysis_id": "ana_direct_b",
            "question": "分析高阶流 BFGain 跌落原因",
            "assembled_context": {"queried_entity_whitelist": {"resourceId": [2]}, "mounted_sources": ["l1_srs"]},
        },
        llm_client=_ForbidSynthLLM(),
        claim_registry=claim_reg,
        conclusion_proposal=prop_skel,
        telemetry_out=tel_b,
    )
    assert tel_b["synthesizer_repair_llm_calls"] == 0
    assert tel_b["synthesizer_direct_finalize"] is True
    for sec in ("### 现象范围", "### 逐级实证链", "### 已定量排除项", "### 伴随线索与观测边界"):
        assert sec in rep_b.direct_answer
    assert "37.5 dB" in rep_b.direct_answer
    assert "12.4 dB" in rep_b.direct_answer

    # Case C: REFUTED PremiseVerdict still prepends anti-sycophancy banner on 0-LLM Direct Finalize!
    prop_ref = ConclusionProposal(
        conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
        summary_points=["主动配置开关翻转次数为 0 次，用户关于开关被改动的假设不成立。"],
        premise_verdicts=[
            PremiseVerdict(
                premise_id="p_sw",
                premise_text="主动配置开关发生了翻转",
                expected_direction="EXISTS",
                verified_claim_id="c3",
                actual_numeric_value=0.0,
                verdict="REFUTED",
            )
        ],
        draft_report_markdown=(
            "### 现象范围\n"
            "- 主动配置开关翻转次数实测为 0 次（样本量 240 条），未发生人为配置变更。\n\n"
            "### 已定量排除项\n"
            "- 排除配置开关改动假设。"
        ),
        draft_chat_summary="- 主动配置开关翻转次数为 0 次，未发生配置开关变更。",
    )
    tel_c: dict[str, Any] = {}
    rep_c = synthesize_v70_report(
        {
            "analysis_id": "ana_direct_c",
            "question": "是不是主动配置开关被改了？",
            "assembled_context": {"mounted_sources": ["l1_srs"]},
        },
        llm_client=_ForbidSynthLLM(),
        claim_registry=claim_reg,
        conclusion_proposal=prop_ref,
        telemetry_out=tel_c,
    )
    assert tel_c["synthesizer_repair_llm_calls"] == 0
    assert tel_c["synthesizer_direct_finalize"] is True
    assert rep_c.direct_answer.startswith("**【前提纠偏")
    assert rep_c.chat_summary.startswith("**【前提纠偏")


def test_gate_b_end_to_end_orchestrator_split_llm_telemetry_and_strict_msgpack(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """Gate B E2E: SRSOrchestrator records investigator_llm_calls >= 2 and synthesizer_repair_llm_calls == 0 under STRICT_MSGPACK."""
    monkeypatch.setenv("LANGGRAPH_STRICT_MSGPACK", "true")
    settings, rt = _make_runtime(tmp_path / "ws_e2e")
    csv_path = _write_l1_csv(tmp_path / "l1_e2e.csv", rows=24)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_e2e", display_name="L1_E2E")
    sess = rt.db.create_session("gate-b-e2e")
    rt.db.mount_dataset(
        SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True)
    )

    class _SingleBrainE2ELLM:
        is_live = True

        def __init__(self) -> None:
            self.inv_calls = 0
            self.synth_json_calls = 0

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            self.inv_calls += 1
            if self.inv_calls == 1:
                return LLMMessageResponse(
                    content="",
                    tool_calls=[
                        LLMToolCall(
                            call_id="tc_sql_1",
                            name="run_sql",
                            arguments={
                                "sql": (
                                    "SELECT COUNT(*) AS n, rf_dbm_mean(usrRsrp) AS avg_rsrp, "
                                    "AVG(preSinr) AS avg_sinr FROM v_l1_srs_valid"
                                ),
                                "purpose": "全局平均接收功率与信噪比核查",
                            },
                        )
                    ],
                    tokens_in=300,
                    tokens_out=80,
                )
            return LLMMessageResponse(
                content="",
                tool_calls=[
                    LLMToolCall(
                        call_id="tc_pc_final",
                        name="propose_conclusion",
                        arguments={
                            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                            "summary_points": ["实测 usrRsrp 线性均值为 -82 dBm，preSinr 均值为 16.5 dB（样本量 24 条）。"],
                            "phenomenon_and_scope": "全量 24 条有效样本中 usrRsrp 线性均值为 -82 dBm，preSinr 均值为 16.5 dB。",
                            "causal_chain_steps": ["当前单维统计确认全量接收功率与信噪比处于正常水平。"],
                            "eliminated_hypotheses": ["未发现异常功率或信噪比劣化。"],
                            "companion_leads_and_boundary": "观测范围覆盖当前已挂载 L1 SRS 数据集。",
                            "draft_report_markdown": (
                                "### 现象范围\n"
                                "- 全量 24 条有效样本中，实测 usrRsrp 线性功率均值为 -82 dBm，preSinr 均值为 16.5 dB。\n\n"
                                "### 逐级实证链\n"
                                "- 单维汇总核查确认终端上行接收功率（-82 dBm）与预估计信噪比（16.5 dB）整体平稳。\n\n"
                                "### 已定量排除项\n"
                                "- 当前全量样本未见显著功率跌落或信噪比异常。\n\n"
                                "### 伴随线索与观测边界\n"
                                "- 结论严格基于当前已挂载 L1 SRS 数据表实测统计。"
                            ),
                            "draft_chat_summary": "- 实测 usrRsrp 线性均值 -82 dBm，preSinr 均值 16.5 dB（N=24），整体平稳。",
                        },
                    )
                ],
                tokens_in=420,
                tokens_out=210,
            )

        def chat_json(self, **kwargs: Any) -> dict[str, Any]:
            self.synth_json_calls += 1
            raise AssertionError("Synthesizer must NOT call chat_json when Investigator draft passes Verifier!")

    llm = _SingleBrainE2ELLM()
    orch = SRSOrchestrator(rt, llm_client=llm)
    res = orch.run_turn(session_id=sess.session_id, question="这份数据的 usrRsrp 和 preSinr 均值是多少？")

    assert res["status"] == "COMPLETED"
    assert llm.inv_calls == 2
    assert llm.synth_json_calls == 0
    tm = res["turn_metrics"]
    assert tm["investigator_llm_calls"] == 2
    assert tm["synthesizer_repair_llm_calls"] == 0
    assert tm["synthesizer_direct_finalize"] is True
    assert tm["surgical_degradation_applied"] is False
    assert res["metadata"]["synthesizer_repair_llm_calls"] == 0
    assert res["metadata"]["investigator_llm_calls"] == 2
    # Validate TurnMetrics Pydantic contract compatibility
    parsed_tm = TurnMetrics.model_validate(tm)
    assert parsed_tm.synthesizer_repair_llm_calls == 0
    assert parsed_tm.investigator_llm_calls == 2

    direct_ans = res["report"]["direct_answer"]
    for sec in ("### 现象范围", "### 逐级实证链", "### 已定量排除项", "### 伴随线索与观测边界"):
        assert sec in direct_ans


# ---------------------------------------------------------------------------
# 3. OPT-05: Single-Sentence Surgical Degradation (No Whole-Report Collapse)
# ---------------------------------------------------------------------------


def test_opt05_surgical_degradation_preserves_valid_causal_paragraphs_and_zero_hallucinations() -> None:
    """OPT-05: When 1 sentence still fails Verifier after repair, surgically remove ONLY that sentence,
    preserve all valid causal paragraphs, append compact verified metrics table, and pass re-verification."""
    claims = [
        _mk_claim("c1", -37.5, "dB", "resourceId=2 RSRP 跌落幅度", sample_size=240),
        _mk_claim("c2", -12.4, "dB", "高阶流 BFGain 变化", sample_size=240),
        _mk_claim("c3", 0, "次", "主动配置开关翻转次数", sample_size=240),
    ]
    claim_reg = {
        c.claim_id: ClaimableMetric(
            metric_path=c.metric_path,
            value=c.value,
            unit=c.unit,
            label=c.claim_text,
            provenance_kind=c.provenance_kind,
            sample_size=c.sample_size,
        )
        for c in claims
    }

    # Draft with 4 rich causal sections where ONLY 1 sentence has a hallucinated metric (99.8 dB)
    draft_with_one_bad_sentence = (
        "### 现象范围\n"
        "- resourceId=2 上行 RSRP 跌落 37.5 dB（样本量 240 条）。\n\n"
        "### 逐级实证链\n"
        "- 高阶流 BFGain 同步下降 12.4 dB，由 resourceId=2 功率跌落直接触发。\n"
        "- 此外疑似前级射频增益额外漂移 99.8 dB。\n\n"
        "### 已定量排除项\n"
        "- 主动配置开关翻转次数为 0 次，已定量排除人为改参。\n\n"
        "### 伴随线索与观测边界\n"
        "- 观测边界止于当前已挂载 L1 SRS 表。"
    )

    class _StubbornOneBadSentenceLLM:
        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            # Repair attempt fails to fix the 1 offending sentence
            return {
                "report_markdown": draft_with_one_bad_sentence,
                "chat_summary": "- resourceId=2 RSRP 跌落 37.5 dB，高阶流 BFGain 下降 12.4 dB，开关翻转 0 次。",
            }

    tel: dict[str, Any] = {}
    llm = _StubbornOneBadSentenceLLM()
    rep = synthesize_v70_report(
        {
            "analysis_id": "ana_surg_1",
            "question": "分析高阶流 BFGain 跌落原因",
            "assembled_context": {"queried_entity_whitelist": {"resourceId": [2]}, "mounted_sources": ["l1_srs"]},
        },
        llm_client=llm,
        claim_registry=claim_reg,
        conclusion_proposal=ConclusionProposal(
            conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
            summary_points=["resourceId=2 RSRP 跌落 37.5 dB"],
            draft_report_markdown=draft_with_one_bad_sentence,
        ),
        max_repairs=1,
        telemetry_out=tel,
    )

    assert llm.calls == 1
    assert tel["synthesizer_repair_llm_calls"] == 1
    assert tel["surgical_degradation_applied"] is True
    assert rep.stop_reason != "VERIFIER_FALLBACK_DETERMINISTIC_TABLE"
    # Offending sentence (99.8 dB) excised
    assert "99.8" not in rep.direct_answer
    # All valid causal analysis paragraphs 100% preserved!
    assert "### 现象范围" in rep.direct_answer
    assert "resourceId=2 上行 RSRP 跌落 37.5 dB" in rep.direct_answer
    assert "高阶流 BFGain 同步下降 12.4 dB" in rep.direct_answer
    assert "主动配置开关翻转次数为 0 次" in rep.direct_answer
    assert "### 伴随线索与观测边界" in rep.direct_answer
    # Compact verified metrics appendix attached
    assert "### 核验指标参考表" in rep.direct_answer

    # Re-verify final output has 0 hallucinations!
    v_final = verify_natural_report_dual_ledger(
        rep.direct_answer,
        claims,
        queried_entities={"resourceId": [2]},
        mounted_sources=["l1_srs"],
        question="分析高阶流 BFGain 跌落原因",
    )
    assert v_final["is_valid"], f"Surgical result must have 0 hallucinations: {v_final['diagnostics']}"


def test_opt05_offline_or_empty_llm_still_falls_back_cleanly() -> None:
    """OPT-05: Offline / empty LLM response without valid prose still falls back cleanly to 5-col table."""
    claim_reg = {
        "c1": ClaimableMetric(
            metric_path="sql.avg_rsrp",
            value=-82.6,
            unit="dBm",
            label="usrRsrp 线性均值",
            provenance_kind="sandbox_sql",
            sample_size=300,
        ),
    }

    class _EmptyLLM:
        is_live = True

        def chat_json(self, **kwargs: Any) -> dict[str, Any] | None:
            return None

    tel: dict[str, Any] = {}
    rep = synthesize_v70_report(
        {"analysis_id": "ana_empty_fb", "question": "查 usrRsrp 均值"},
        llm_client=_EmptyLLM(),
        claim_registry=claim_reg,
        max_repairs=1,
        telemetry_out=tel,
    )
    assert rep.stop_reason == "VERIFIER_FALLBACK_DETERMINISTIC_TABLE"
    assert tel["surgical_degradation_applied"] is False
    assert "| Metric | Value | Unit | Provenance | Sample N |" in rep.direct_answer

    # Direct unit test of apply_surgical_sentence_degradation when 0 valid sentences survive
    out_md, meta = apply_surgical_sentence_degradation(
        "### 结论\n- 唯一一句编造：吞吐暴涨 999.9%。",
        [{"error_kind": "UNVERIFIED_STAT_NUMBER", "offending_token": "999.9", "offending_sentence": "唯一一句编造：吞吐暴涨 999.9%。"}],
        [_mk_claim("c1", -82.6, "dBm", "usrRsrp 线性均值")],
    )
    assert meta["applied"] is False
    assert meta["kept_sentences"] == 0


# ---------------------------------------------------------------------------
# 4. OPT-06: Dual-Mode Anomaly-Driven Pacing (No step>=2 + chart Kill-Switch)
# ---------------------------------------------------------------------------


def test_opt06_dual_mode_pacing_fast_track_vs_deep_mining_vs_soft_landing() -> None:
    """OPT-06: Fast-track on NO_SIGNIFICANT_MUTATION / complete suite; positive deep-mining prompt on unresolved
    anomaly even when has_chart_now=True; soft-landing ONLY when remaining_inv_rounds <= 1."""
    # 1) Fast-track: NO_SIGNIFICANT_MUTATION
    stable_art = ToolArtifact(
        artifact_id="art_stable",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        grain=DrillLevel.WINDOW,
        coverage_status="complete",
        query_fingerprint="q1",
        semantic_fingerprint="s1",
        summary_json_path="/tmp/stable.json",
        sha256="0" * 64,
        row_count=10,
        brief_highlights="平稳无显著突变",
        summary_dict={"mutation_regime": "NO_SIGNIFICANT_MUTATION"},
    )
    fast_footer = build_v72_pacing_footer(
        remaining_inv_rounds=5,
        has_chart_now=True,
        artifacts=[stable_art],
    )
    assert "快速通道" in fast_footer
    assert "propose_conclusion" in fast_footer
    assert "切勿继续发送冗余 SQL" not in fast_footer

    # 2) Deep-mining track: unresolved anomaly (per_crnti / spread / residual OFF / comutations) WITH chart already present!
    anom_art = ToolArtifact(
        artifact_id="art_anom",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        grain=DrillLevel.WINDOW,
        coverage_status="complete",
        query_fingerprint="q2",
        semantic_fingerprint="s2",
        summary_json_path="/tmp/anom.json",
        sha256="1" * 64,
        row_count=20,
        brief_highlights="发现局部用户分裂与残余 OFF",
        summary_dict={
            "per_crnti": [{"crnti": 41001, "delta_db": -14.2}],
            "residual_off_ratio": 0.18,
            "verified_comutations": [{"column": "srsPeriod", "delta": 20}],
        },
    )
    deep_footer = build_v72_pacing_footer(
        remaining_inv_rounds=5,
        has_chart_now=True,
        artifacts=[anom_art],
    )
    assert "深挖通道" in deep_footer
    assert "若当前异常尚有未验证的细分子维（如特定用户/RB段/参数耦合）" in deep_footer
    assert "`discover_workspace` / `run_sql`" in deep_footer
    assert "剩余可用轮次: 5" in deep_footer
    assert "切勿继续发送冗余 SQL" not in deep_footer

    # 3) Soft-landing ONLY when remaining_inv_rounds <= 1
    soft_footer = build_v72_pacing_footer(
        remaining_inv_rounds=1,
        has_chart_now=True,
        artifacts=[anom_art],
    )
    assert "FINAL_STEP_CONVERGE_WARNING" in soft_footer
    assert "propose_conclusion" in soft_footer
