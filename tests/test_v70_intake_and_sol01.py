"""BesaMaster v7.0-Lean Gate 3 Test Suite:
Node 1 0-LLM Intake Guard, G2~G5 Non-Hijack, 3-Turn SOL-01 Dual-Arm Persistence & INV-5 Loopback,
M1 Memory Fact Upsert, Strict Msgpack (0 stderr) + 20-Turn Checkpoint Size (< 1MB), and Capability Gate.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any
import warnings

import pytest

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.harness_nodes import (
    is_v70_codeagent_enabled,
    route_after_v70_intake,
    v70_intake_node,
)
from srs_agent.agent.redlines import (
    check_v70_intake_redlines,
    detect_user_restricted_single_arm,
)
from srs_agent.agent.state import default_v70_state_fields
from srs_agent.config import AppSettings, load_settings
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.llm.client import InternalLLMClient, LLMMessageResponse, LLMToolCall
from srs_agent.logging_ctx import (
    get_turn_llm_usage,
    record_llm_call_usage,
    start_turn_llm_usage_scope,
)
from srs_agent.schemas import (
    BudgetConfig,
    SessionDatasetMount,
)
from srs_agent.tools.registry import ToolRuntime


# ---------------------------------------------------------------------------
# Helpers & Synthetic Fixtures
# ---------------------------------------------------------------------------


def _write_ab_l1_csvs(tmp_path: Path) -> tuple[Path, Path]:
    """Generate compact, realistic L1 SRS CSVs for Arm A (baseline) and Arm B (candidate)."""
    header = (
        "uwDate,uwTime,frmNum,slotId,symIdx,logicCellId,crnti,bwpId,compFlag,"
        "freqUserRbNum,rxAntNum,ueLayerNum,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,taValue"
    )
    rows_a = [header]
    rows_b = [header]
    for i in range(24):
        sym = 10 if i % 2 == 0 else 13
        rb = 64 if i % 3 != 0 else 48
        # Arm A: higher interference on sym 10 (-98 dBm) vs sym 13 (-112 dBm)
        ni_a = -98.0 if sym == 10 else -112.0
        rsrp_a = -88.0 + (i % 4) * 0.5
        sinr_a = 12.0 + (i % 3)
        # Arm B: lower interference on sym 10 (-104 dBm) vs sym 13 (-115 dBm)
        ni_b = -104.0 if sym == 10 else -115.0
        rsrp_b = -86.5 + (i % 4) * 0.5
        sinr_b = 14.5 + (i % 3)
        sec = 10 + i
        rows_a.append(
            f"2026/05/26,10:00:{sec:02d},{100 + i},{i % 20},{sym},101,1001,0,0,{rb},64,2,1,{rsrp_a},{sinr_a},{ni_a},15"
        )
        rows_b.append(
            f"2026/05/26,10:00:{sec:02d},{100 + i},{i % 20},{sym},101,1001,0,0,{rb},64,2,1,{rsrp_b},{sinr_b},{ni_b},14"
        )
    csv_a = tmp_path / "NR_SRS_arm_A.csv"
    csv_b = tmp_path / "NR_SRS_arm_B.csv"
    csv_a.write_text("\n".join(rows_a) + "\n", encoding="utf-8")
    csv_b.write_text("\n".join(rows_b) + "\n", encoding="utf-8")
    return csv_a, csv_b


def _write_l1_l2_csvs(tmp_path: Path) -> tuple[Path, Path]:
    """Generate paired L1 SRS + L2 537 CSVs for explicit_shortcut='joint_5step' & G2~G5 tests."""
    l1_lines = [
        "uwDate,uwTime,frmNum,slotNum,symIdx,logicCellId,crnti,bwpId,bwpReConfigFlag,"
        "resourceDtxStatus,codeUsrSpfFlag,usrRsrp,preSinr,srsUeNiDb,taValue,"
        "cheReliaRho[0],cheReliaRho[1],instBfSinrGain[0],instBfSinrGain[1],"
        "portFreqRsrpUser[0],portFreqRsrpUser[1],portFreqRsrpUser[2],portFreqRsrpUser[3]"
    ]
    l2_lines = [
        "uwDate,uwTime,tti,frmNum,logicCellId,ambr,crnti,schErrCode,schType,"
        "tb0TbByteLength,allocRbNum,weightTypeDlsch,suOrMuFlag,suRank,schRank,cw0SuMcs,tb0SchMcs"
    ]
    for i, ambr in enumerate(["500", "1000", "2000"]):
        crnti = 2000 + i
        for k in range(4):
            sym = 10 if k % 2 == 0 else 13
            sec = i * 5 + k + 1
            l1_lines.append(
                f"2026/05/26,10:01:{sec:02d},{10 + sec},0,{sym},101,{crnti},0,0,0,1,"
                f"{-92 + i},{11 + i},{-110 - i},{15 + k},20000,19000,2.5,1.8,-92,-93,-94,-95"
            )
            l2_lines.append(
                f"2026/05/26,10:01:{sec:02d},{100 + sec * 10},{10 + sec},101,{ambr},{crnti},"
                f"0x0,DRB,{1200 + i * 200},50,{'SRS' if k % 2 == 0 else 'PMI'},SU,2,2,{16 + i},{15 + i}"
            )
    l1_csv = tmp_path / "NR_SRS_joint.csv"
    l2_csv = tmp_path / "Dest_T537_joint.csv"
    l1_csv.write_text("\n".join(l1_lines) + "\n", encoding="utf-8")
    l2_csv.write_text("\n".join(l2_lines) + "\n", encoding="utf-8")
    return l1_csv, l2_csv


class _ExplodingLiveLLM:
    """Live chat_messages stub that fails the test immediately if called (proves 0-LLM paths)."""

    is_live = True

    def __init__(self) -> None:
        self.calls: int = 0

    def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
        self.calls += 1
        raise AssertionError("LLM must NOT be invoked on 0-LLM intake / fast-terminal path!")

    def chat_json(self, **kwargs: Any) -> dict[str, Any]:
        self.calls += 1
        raise AssertionError("chat_json must NOT be invoked on 0-LLM intake / fast-terminal path!")


class _ScriptedLiveLLM:
    """Deterministic scripted live `chat_messages` + `chat_json` client for multi-turn v7.0 tests."""

    is_live = True

    def __init__(self, handler: Any, synth_handler: Any | None = None) -> None:
        self._handler = handler
        self._synth_handler = synth_handler
        self.message_calls: list[dict[str, Any]] = []
        self.json_calls: list[dict[str, Any]] = []

    def chat_messages(
        self,
        messages: list[dict[str, Any]],
        *,
        tools: list[dict[str, Any]] | None = None,
        temperature: float = 0.0,
        max_tokens: int | None = None,
        protocol: str = "auto",
        max_retries: int = 2,
    ) -> LLMMessageResponse:
        idx = len(self.message_calls)
        self.message_calls.append({"idx": idx, "messages": list(messages), "tools": tools})
        resp = self._handler(idx, messages, tools)
        record_llm_call_usage(
            resp.tokens_in,
            resp.tokens_out,
            prompt_cache_hit_tokens=resp.prompt_cache_hit_tokens,
        )
        return resp

    def chat_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        temperature: float = 0.0,
        max_retries: int = 2,
    ) -> dict[str, Any]:
        self.json_calls.append({"system_prompt": system_prompt, "user_prompt": user_prompt})
        record_llm_call_usage(200, 80, prompt_cache_hit_tokens=120)
        if self._synth_handler is not None:
            return self._synth_handler(system_prompt, user_prompt)
        payload = json.loads(user_prompt)
        claims = payload.get("claim_table") or []
        if claims:
            c0 = claims[0]["claim_id"]
            return {
                "report_markdown": f"### 核验结论\n- 已基于引擎实测指标 {{{{claim:{c0}}}}} 完成统计分析。",
                "chat_summary": f"- 已完成统计核验，核心实测指标为 {{{{claim:{c0}}}}}。",
            }
        return {
            "report_markdown": "### 核验结论\n- 本次查询命中空集，无量化指标。",
            "chat_summary": "- 本次查询命中空集。",
        }


def _make_intake_state(
    *,
    session_id: str,
    question: str,
    analysis_id: str = "ana_intake_01",
    explicit_shortcut: str | None = None,
    effort_tier: str = "STANDARD",
) -> dict[str, Any]:
    return {
        "trace_id": "trace_intake",
        "session_id": session_id,
        "analysis_id": analysis_id,
        "parent_analysis_id": None,
        "question": question,
        "started_at_monotonic": 0.0,
        "scope_override": None,
        "budget": BudgetConfig().model_dump(mode="json"),
        "hitl_resumed": False,
        **default_v70_state_fields(
            effort_tier=effort_tier,
            explicit_shortcut=explicit_shortcut,
            execution_track="v70_codeagent",
        ),
    }


# ---------------------------------------------------------------------------
# 1. Capability Gate: is_v70_codeagent_enabled
# ---------------------------------------------------------------------------


def test_capability_gate_is_v70_codeagent_enabled(tmp_path: Path) -> None:
    """Verify is_v70_codeagent_enabled protects playbook_only, offline, and legacy chat_json-only mocks."""

    class _LegacyChatJsonOnlyMock:
        is_live = True

        def chat_json(self, **kwargs: Any) -> dict[str, Any]:
            return {}

    class _OfflineChatMessagesMock:
        is_live = False

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            return LLMMessageResponse(content="ok")

    class _LiveChatMessagesMock:
        is_live = True

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            return LLMMessageResponse(content="ok")

    cfg_default = load_settings(workspace_dir=tmp_path / "ws_gate_default")
    cfg_playbook_only = AppSettings(workspace_dir=tmp_path / "ws_gate_pb", playbook_only=True)

    # None -> False
    assert is_v70_codeagent_enabled(None, cfg_default) is False

    # Offline real InternalLLMClient (no API key) -> False
    offline_real = InternalLLMClient(
        AppSettings(workspace_dir=tmp_path / "ws_off", llm_base_url="", llm_api_key="")
    )
    assert offline_real.is_live is False
    assert is_v70_codeagent_enabled(offline_real, cfg_default) is False
    assert is_v70_codeagent_enabled(_OfflineChatMessagesMock(), cfg_default) is False

    # Legacy chat_json-only mock (even with is_live=True) -> False
    assert is_v70_codeagent_enabled(_LegacyChatJsonOnlyMock(), cfg_default) is False

    # Live chat_messages client + playbook_only=True -> False
    live_real = InternalLLMClient(
        AppSettings(
            workspace_dir=tmp_path / "ws_live",
            llm_base_url="https://api.example.com/v1",
            llm_api_key="sk-test-token",
        )
    )
    assert live_real.is_live is True
    assert is_v70_codeagent_enabled(live_real, cfg_playbook_only) is False
    assert is_v70_codeagent_enabled(_LiveChatMessagesMock(), cfg_playbook_only) is False

    # Live chat_messages client + playbook_only=False -> True
    assert is_v70_codeagent_enabled(live_real, cfg_default) is True
    assert is_v70_codeagent_enabled(_LiveChatMessagesMock(), cfg_default) is True
    assert is_v70_codeagent_enabled(_LiveChatMessagesMock(), None) is True


# ---------------------------------------------------------------------------
# 2. Node 1 v70_intake_node strictly 0-LLM (llm_calls == 0)
# ---------------------------------------------------------------------------


def test_v70_intake_node_strictly_zero_llm_across_routes(tmp_path: Path) -> None:
    """Node 1 v70_intake_node must incur strictly 0 LLM calls on open queries, Tier-0 greetings,
    RL-1 empty workspace, and explicit_shortcut='joint_5step'."""
    settings = load_settings(workspace_dir=tmp_path / "ws_intake_0llm")
    rt = ToolRuntime(settings)
    l1_csv, l2_csv = _write_l1_l2_csvs(tmp_path)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_j1", display_name="JointDS")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)

    sess_mounted = rt.db.create_session("已挂载工作区")
    rt.db.mount_dataset(
        SessionDatasetMount(session_id=sess_mounted.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE")
    )
    sess_empty = rt.db.create_session("空工作区")

    exploding_llm = _ExplodingLiveLLM()

    # Case A: Open mining query -> routes to v70_investigator, 0 LLM calls
    with start_turn_llm_usage_scope():
        st_open = _make_intake_state(
            session_id=sess_mounted.session_id,
            question="统计 101 小区中 preSinr < 6 dB 且 taValue < 20 的样本条数与 usrRsrp 中位数",
        )
        out_open = v70_intake_node(st_open, rt, exploding_llm)  # type: ignore[arg-type]
        assert get_turn_llm_usage()["llm_calls"] == 0
        assert out_open["llm_calls_count"] == 0
        assert exploding_llm.calls == 0
        assert out_open["assembled_context"]["intake_route"] == "INVESTIGATOR"
        assert route_after_v70_intake({**st_open, **out_open}) == "v70_investigator"  # type: ignore[arg-type]

    # Case B: Tier-0 greetings -> route to v70_synthesizer, 0 LLM calls (verified end-to-end too!)
    orch = SRSOrchestrator(rt, llm_client=exploding_llm)  # type: ignore[arg-type]
    try:
        for greet in ("你好", "你能做什么？"):
            res_hi = orch.run_turn(session_id=sess_mounted.session_id, question=greet)
            assert res_hi["status"] == "COMPLETED"
            assert res_hi["report"]["stop_reason"] == "TIER0_META_RESPONSE"
            assert exploding_llm.calls == 0

        # Case C: RL-1 empty workspace -> routes to v70_synthesizer (EMPTY_WORKSPACE), 0 LLM calls end-to-end!
        res_empty = orch.run_turn(session_id=sess_empty.session_id, question="看看 usrRsrp 分布")
        assert res_empty["status"] == "COMPLETED_FACT_ONLY"
        assert res_empty["report"]["stop_reason"] == "EMPTY_WORKSPACE"
        assert exploding_llm.calls == 0

        # Case D: explicit_shortcut="joint_5step" -> intake routes to v70_tool_executor with 0 LLM calls
        with start_turn_llm_usage_scope():
            st_sc = _make_intake_state(
                session_id=sess_mounted.session_id,
                question="执行5步联合分析",
                explicit_shortcut="joint_5step",
            )
            out_sc = v70_intake_node(st_sc, rt, exploding_llm)  # type: ignore[arg-type]
            assert get_turn_llm_usage()["llm_calls"] == 0
            assert out_sc["llm_calls_count"] == 0
            assert exploding_llm.calls == 0
            assert out_sc["assembled_context"]["intake_route"] == "EXPLICIT_SHORTCUT_JOINT_5STEP"
            assert route_after_v70_intake({**st_sc, **out_sc}) == "v70_tool_executor"  # type: ignore[arg-type]
            assert out_sc["planner_decision"]["pending_tool_calls"][0]["name"] == "joint_ambr_analysis"
    finally:
        orch.close()


# ---------------------------------------------------------------------------
# 3. G2~G5 Natural-Language Open Mining Queries Are NOT Hijacked to 5-Step Joint
# ---------------------------------------------------------------------------


def test_g2_to_g5_open_mining_queries_not_hijacked_to_joint_5step(tmp_path: Path) -> None:
    """In v7.0 online mode, natural-language G2~G5 queries (even mentioning L2 537 / AMBR / BLER)
    must route to INVESTIGATOR and NEVER be hijacked to EXPLICIT_SHORTCUT_JOINT_5STEP."""
    settings = load_settings(workspace_dir=tmp_path / "ws_no_hijack")
    rt = ToolRuntime(settings)
    l1_csv, l2_csv = _write_l1_l2_csvs(tmp_path)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=rt.db, dataset_id="ds_g", display_name="G2G5DS")
    attach_l2_537_to_dataset([str(l2_csv)], settings=settings, db=rt.db, dataset_id=ds.dataset_id)
    sess = rt.db.create_session("G2G5防劫持测试")
    mount = SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE")
    rt.db.mount_dataset(mount)

    open_queries = [
        # G2: cross-layer Top-N by crnti
        "找出 L2 537 中 BLER 最高的前 3 个 crnti（至少 20 次调度），并关联查看它们在 L1 SRS 中的 preSinr 中位数与平均分配 RB 数",
        # G3: multi-condition exact threshold slice
        "统计 101 小区中同时满足 preSinr < 6 dB 且 taValue < 20 的样本条数及对应的 usrRsrp 中位数",
        # G4: cross-symbol delta + first/second half secondary delta
        "在 101 小区，计算 symIdx=10、11 相对 symIdx=13 的干扰中位数差值，并对比该差值在测试前半段与后半段的变化量",
        # G5: AMBR=1000M What-If counterfactual estimation
        "针对 AMBR=1000M 用户，如果限制高流调度只保留 schRank <= 2 样本，预估整体平均 BLER 和单 TTI 字节吞吐量相比全量会变化多少？",
        # Bonus L1+L2 AMBR open exploration (historically hijacked in v6.2!)
        "结合 L1 SRS 和 L2 537 数据，按 AMBR 分组对比各档位的 srsUeNiDb 中位数与 IQR",
    ]

    ds_obj = rt.db.get_dataset(ds.dataset_id)
    assert ds_obj is not None
    exploding_llm = _ExplodingLiveLLM()

    for idx, q in enumerate(open_queries, start=1):
        chk = check_v70_intake_redlines(
            q,
            datasets=[ds_obj],
            mounts=[mount],
            explicit_shortcut=None,
            available_cells=["101"],
        )
        assert chk["route"] == "INVESTIGATOR", f"Query #{idx} was hijacked to {chk['route']}: {q}"
        assert chk["explicit_shortcut"] is None

        st = _make_intake_state(session_id=sess.session_id, question=q, analysis_id=f"ana_g_{idx}")
        out = v70_intake_node(st, rt, exploding_llm)  # type: ignore[arg-type]
        assert out["assembled_context"]["intake_route"] == "INVESTIGATOR"
        assert out["parsed_intent"]["matched_playbook_id"] is None
        assert route_after_v70_intake({**st, **out}) == "v70_investigator"  # type: ignore[arg-type]

    # Only explicit_shortcut="joint_5step" triggers the 5-step joint workflow!
    chk_explicit = check_v70_intake_redlines(
        "结合 L1 SRS 和 L2 537 做联合分析",
        datasets=[ds_obj],
        mounts=[mount],
        explicit_shortcut="joint_5step",
        available_cells=["101"],
    )
    assert chk_explicit["route"] == "EXPLICIT_SHORTCUT_JOINT_5STEP"
    assert chk_explicit["explicit_shortcut"] == "joint_5step"


# ---------------------------------------------------------------------------
# 4. 3-Turn SOL-01 A/B Persistence & INV-5 Loopback Test
# ---------------------------------------------------------------------------


def test_sol01_three_turn_ab_persistence_inv5_loopback_and_explicit_single_arm(tmp_path: Path) -> None:
    """End-to-end 3-turn SOL-01 persistence over real DuckDB A/B datasets:
    - Turn 1: Mounts Arm A + Arm B -> has_ab_arms=True locked;
    - Turn 2: Follow-up ('再看看符号10和符号13') preserves has_ab_arms=True; mock LLM first queries ONLY Arm A
      -> Node 4 INV-5 fires LOOPBACK_TO_PLANNER naming missing Arm B dataset_id -> LLM queries Arm B -> PASS;
    - Turn 3: Explicit single-arm restriction ('只看A组基线数据') sets user_restricted_single_arm=True
      -> single-arm Arm A query passes Node 4 directly without INV-5 loopback!
    """
    settings = load_settings(workspace_dir=tmp_path / "ws_sol01_3turn")
    rt = ToolRuntime(settings)
    csv_a, csv_b = _write_ab_l1_csvs(tmp_path)
    ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_arm_a", display_name="基线A组")
    ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, dataset_id="ds_arm_b", display_name="对比B组")

    sess = rt.db.create_session("SOL-01三轮双臂持久化测试")
    rt.db.mount_dataset(
        SessionDatasetMount(
            session_id=sess.session_id,
            dataset_id=ds_a.dataset_id,
            alias_in_session="基线A组",
            role_arm="A",
            enabled=True,
            mount_order=0,
        )
    )
    rt.db.mount_dataset(
        SessionDatasetMount(
            session_id=sess.session_id,
            dataset_id=ds_b.dataset_id,
            alias_in_session="对比B组",
            role_arm="B",
            enabled=True,
            mount_order=1,
        )
    )

    turn_phase = {"turn": 1, "turn2_step": 0, "turn1_step": 0, "turn3_step": 0}
    observed_loopback_feedbacks: list[str] = []

    def _scripted_inv(idx: int, messages: list[dict[str, Any]], tools: Any) -> LLMMessageResponse:
        t = turn_phase["turn"]
        if t == 1:
            s = turn_phase["turn1_step"]
            turn_phase["turn1_step"] += 1
            if s == 0:
                return LLMMessageResponse(
                    content="Query both arms and audit confounders.",
                    tool_calls=[
                        LLMToolCall(
                            call_id="t1_sql",
                            name="run_sql",
                            arguments={
                                "sql": (
                                    "SELECT role_arm, COUNT(*) AS cnt, "
                                    "ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50 "
                                    "FROM v_l1_srs_valid GROUP BY role_arm ORDER BY role_arm"
                                ),
                                "purpose": "A/B双臂干扰中位数对比",
                            },
                        ),
                        LLMToolCall(
                            call_id="t1_conf",
                            name="run_stat_tool",
                            arguments={
                                "op": "audit_confounders",
                                "params": {
                                    "view": "v_l1_srs_valid",
                                    "group_a_where": "role_arm = 'A'",
                                    "group_b_where": "role_arm = 'B'",
                                },
                            },
                        ),
                    ],
                    tokens_in=400,
                    tokens_out=90,
                    prompt_cache_hit_tokens=0,
                )
            return LLMMessageResponse(
                content="Proposing Turn 1 AB conclusion.",
                tool_calls=[
                    LLMToolCall(
                        call_id="t1_done",
                        name="propose_conclusion",
                        arguments={
                            "conclusion_kind": "AB_EVALUATION",
                            "summary_points": ["已完成 A/B 两组 srsUeNiDb 中位数与混杂因子审计对比。"],
                        },
                    )
                ],
                tokens_in=500,
                tokens_out=60,
                prompt_cache_hit_tokens=300,
            )

        if t == 2:
            # Capture any critic loopback directive injected into messages
            for m in messages:
                if m.get("role") == "user" and "反偏差门禁回环整改指令" in str(m.get("content") or ""):
                    observed_loopback_feedbacks.append(str(m["content"]))

            s = turn_phase["turn2_step"]
            turn_phase["turn2_step"] += 1
            if s == 0:
                # Deliberately drop Arm B (query ONLY Arm A) to trigger INV-5!
                return LLMMessageResponse(
                    content="Querying only Arm A sym 10 and 13.",
                    tool_calls=[
                        LLMToolCall(
                            call_id="t2_arm_a_only",
                            name="run_sql",
                            arguments={
                                "sql": (
                                    "SELECT role_arm, symIdx, ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50 "
                                    "FROM v_l1_srs_valid WHERE role_arm = 'A' AND symIdx IN (10, 13) "
                                    "GROUP BY role_arm, symIdx ORDER BY symIdx"
                                ),
                                "purpose": "仅查A组符号10和13（故意漏B组）",
                            },
                        )
                    ],
                    tokens_in=420,
                    tokens_out=80,
                    prompt_cache_hit_tokens=280,
                )
            if s == 1:
                # Propose prematurely before Arm B is queried -> Node 4 INV-5 must reject!
                return LLMMessageResponse(
                    content="Prematurely proposing with Arm A only.",
                    tool_calls=[
                        LLMToolCall(
                            call_id="t2_premature",
                            name="propose_conclusion",
                            arguments={
                                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                                "summary_points": ["仅查了 A 组符号 10 与 13 的干扰中位数。"],
                            },
                        )
                    ],
                    tokens_in=480,
                    tokens_out=55,
                    prompt_cache_hit_tokens=350,
                )
            if s == 2:
                # After INV-5 loopback: now query Arm B (and Arm A) properly!
                return LLMMessageResponse(
                    content="Loopback received: querying Arm B as required.",
                    tool_calls=[
                        LLMToolCall(
                            call_id="t2_arm_b_fix",
                            name="run_sql",
                            arguments={
                                "sql": (
                                    "SELECT role_arm, symIdx, ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50 "
                                    "FROM v_l1_srs_valid WHERE role_arm = 'B' AND symIdx IN (10, 13) "
                                    "GROUP BY role_arm, symIdx ORDER BY symIdx"
                                ),
                                "purpose": "补查B组符号10和13",
                            },
                        )
                    ],
                    tokens_in=600,
                    tokens_out=80,
                    prompt_cache_hit_tokens=450,
                )
            return LLMMessageResponse(
                content="Both arms queried; proposing final Turn 2 conclusion.",
                tool_calls=[
                    LLMToolCall(
                        call_id="t2_final",
                        name="propose_conclusion",
                        arguments={
                            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                            "summary_points": ["已补齐 A 组与 B 组在符号 10 与符号 13 上的干扰中位数对比。"],
                        },
                    )
                ],
                tokens_in=650,
                tokens_out=60,
                prompt_cache_hit_tokens=500,
            )

        # Turn 3: Explicit single-arm restriction ("只看A组基线数据") -> query ONLY Arm A & propose immediately
        s = turn_phase["turn3_step"]
        turn_phase["turn3_step"] += 1
        if s == 0:
            return LLMMessageResponse(
                content="User restricted to Arm A only.",
                tool_calls=[
                    LLMToolCall(
                        call_id="t3_arm_a",
                        name="run_sql",
                        arguments={
                            "sql": (
                                "SELECT role_arm, symIdx, ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50 "
                                "FROM v_l1_srs_valid WHERE role_arm = 'A' GROUP BY role_arm, symIdx ORDER BY symIdx"
                            ),
                            "purpose": "仅查看A组基线数据",
                        },
                    )
                ],
                tokens_in=400,
                tokens_out=75,
                prompt_cache_hit_tokens=300,
            )
        return LLMMessageResponse(
            content="Proposing Arm A only conclusion.",
            tool_calls=[
                LLMToolCall(
                    call_id="t3_final",
                    name="propose_conclusion",
                    arguments={
                        "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                        "summary_points": ["按用户限定仅汇总 A 组基线数据在各符号的干扰中位数。"],
                    },
                )
            ],
            tokens_in=460,
            tokens_out=50,
            prompt_cache_hit_tokens=340,
        )

    llm = _ScriptedLiveLLM(_scripted_inv)
    orch = SRSOrchestrator(rt, llm_client=llm)  # type: ignore[arg-type]
    try:
        # ---- Turn 1: Mounts Arm A + Arm B -> has_ab_arms=True locked ----
        t1_events: list[tuple[str, dict[str, Any]]] = []
        r1 = orch.run_turn(
            session_id=sess.session_id,
            question="对比 A 组和 B 组的干扰 srsUeNiDb 差异",
            event_callback=lambda ev, pl: t1_events.append((ev, pl)),
        )
        assert r1["status"] == "COMPLETED"
        snap1 = orch.compiled_graph.get_state(
            {"configurable": {"thread_id": f"{sess.session_id}:{r1['analysis_id']}"}}
        )
        assert snap1.values["has_ab_arms"] is True
        assert snap1.values["ab_arm_dataset_ids"] == {"A": ds_a.dataset_id, "B": ds_b.dataset_id}
        assert snap1.values["user_restricted_single_arm"] is False

        # ---- Turn 2: Follow-up ("再看看符号10和符号13") -> INV-5 fires loopback naming Arm B -> PASS ----
        turn_phase["turn"] = 2
        t2_events: list[tuple[str, dict[str, Any]]] = []
        r2 = orch.run_turn(
            session_id=sess.session_id,
            question="再看看符号10和符号13",
            event_callback=lambda ev, pl: t2_events.append((ev, pl)),
        )
        assert r2["status"] == "COMPLETED"
        snap2 = orch.compiled_graph.get_state(
            {"configurable": {"thread_id": f"{sess.session_id}:{r2['analysis_id']}"}}
        )
        assert snap2.values["has_ab_arms"] is True
        assert snap2.values["user_restricted_single_arm"] is False
        assert snap2.values["critic_loopbacks"] == 1
        assert ds_a.dataset_id in snap2.values["queried_dataset_ids"]
        assert ds_b.dataset_id in snap2.values["queried_dataset_ids"]

        gate_evs_t2 = [pl for ev, pl in t2_events if ev == "gate_evaluated"]
        assert len(gate_evs_t2) == 2
        assert gate_evs_t2[0]["verdict"] == "LOOPBACK_TO_PLANNER"
        assert "INV-5" in gate_evs_t2[0]["triggered_rules"]
        assert gate_evs_t2[1]["verdict"] == "PASS"

        assert observed_loopback_feedbacks, "Loopback directive must be injected into investigator messages"
        assert ds_b.dataset_id in observed_loopback_feedbacks[0], (
            f"INV-5 feedback must name missing Arm B dataset_id ({ds_b.dataset_id}): {observed_loopback_feedbacks[0]}"
        )

        # ---- Turn 3: Explicit single-arm restriction ("只看A组基线数据") -> NO INV-5 loopback ----
        is_restricted, which_arm = detect_user_restricted_single_arm(
            "只看A组基线数据", {"A": ds_a.dataset_id, "B": ds_b.dataset_id}
        )
        assert is_restricted is True and which_arm == "A"

        turn_phase["turn"] = 3
        t3_events: list[tuple[str, dict[str, Any]]] = []
        r3 = orch.run_turn(
            session_id=sess.session_id,
            question="只看A组基线数据",
            event_callback=lambda ev, pl: t3_events.append((ev, pl)),
        )
        assert r3["status"] == "COMPLETED"
        snap3 = orch.compiled_graph.get_state(
            {"configurable": {"thread_id": f"{sess.session_id}:{r3['analysis_id']}"}}
        )
        assert snap3.values["user_restricted_single_arm"] is True
        assert snap3.values["critic_loopbacks"] == 0
        gate_evs_t3 = [pl for ev, pl in t3_events if ev == "gate_evaluated"]
        assert len(gate_evs_t3) == 1
        assert gate_evs_t3[0]["verdict"] == "PASS"
        assert "INV-5" not in gate_evs_t3[0]["triggered_rules"]
    finally:
        orch.close()


# ---------------------------------------------------------------------------
# 5. Multi-Turn M1 Memory Fact Upsert + Strict Msgpack (0 stderr) + 20-Turn Checkpoint < 1MB
# ---------------------------------------------------------------------------


def test_multiturn_m1_memory_upsert_strict_msgpack_and_20turn_checkpoint_size(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify:
    1. Investigator `memory_facts_to_upsert` persists into M1 working memory and flows into Turn 2's messages[1];
    2. Running 20 consecutive v7.0 turns under `LANGGRAPH_STRICT_MSGPACK=true` produces 0 stderr / msgpack warnings;
    3. `langgraph_checkpoints.sqlite` (+ WAL) stays strictly `< 1MB` after 20 turns.
    """
    monkeypatch.setenv("LANGGRAPH_STRICT_MSGPACK", "true")

    settings = load_settings(workspace_dir=tmp_path / "ws_v70_20turn")
    rt = ToolRuntime(settings)
    csv_a, _ = _write_ab_l1_csvs(tmp_path)
    ds, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_20t", display_name="20TurnDS")
    sess = rt.db.create_session("v7.0二十轮压测与M1记忆测试")
    rt.db.mount_dataset(
        SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE")
    )

    turn_counter = {"n": 0, "step_in_turn": 0}
    turn2_user_ctx: list[str] = []

    def _twenty_turn_handler(idx: int, messages: list[dict[str, Any]], tools: Any) -> LLMMessageResponse:
        n = turn_counter["n"]
        step = turn_counter["step_in_turn"]
        turn_counter["step_in_turn"] += 1

        if n == 2 and step == 0 and len(messages) >= 2:
            turn2_user_ctx.append(str(messages[1].get("content") or ""))

        if step == 0:
            sym_val = 10 if (n % 2 == 1) else 13
            return LLMMessageResponse(
                content=f"Turn {n} SQL query.",
                tool_calls=[
                    LLMToolCall(
                        call_id=f"t{n}_sql",
                        name="run_sql",
                        arguments={
                            "sql": (
                                f"SELECT symIdx, COUNT(*) AS cnt, ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50, "
                                f"ROUND(rf_dbm_mean(usrRsrp), 2) AS rsrp_mean "
                                f"FROM v_l1_srs_valid WHERE symIdx = {sym_val} GROUP BY symIdx"
                            ),
                            "purpose": f"Turn {n} 符号 {sym_val} 指标统计",
                        },
                    )
                ],
                tokens_in=350,
                tokens_out=70,
                prompt_cache_hit_tokens=200 if n > 1 else 0,
            )

        mem_facts: list[dict[str, Any]] = []
        if n == 1:
            mem_facts = [
                {
                    "fact_key": "cell:101:freq_band",
                    "category": "ENTITY_PROFILE",
                    "entity_type": "cell",
                    "entity_id": "101",
                    "attribute": "freq_band",
                    "value": "4.9GHz",
                    "unit": "GHz",
                    "display_text": "101小区频段为4.9GHz",
                    "raw_statement": "101小区为4.9GHz室外宏站",
                }
            ]
        return LLMMessageResponse(
            content=f"Turn {n} proposal.",
            tool_calls=[
                LLMToolCall(
                    call_id=f"t{n}_prop",
                    name="propose_conclusion",
                    arguments={
                        "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                        "summary_points": [f"第 {n} 轮已完成符号干扰与接收功率线性均值核验。"],
                        "memory_facts_to_upsert": mem_facts,
                        "next_mining_leads": [
                            {"label": f"查看轮次{n+1}", "question": f"继续查看符号{13 if n % 2 else 10}的分布"}
                        ],
                    },
                )
            ],
            tokens_in=420,
            tokens_out=80,
            prompt_cache_hit_tokens=320,
        )

    llm = _ScriptedLiveLLM(_twenty_turn_handler)
    caplog.set_level(logging.WARNING)
    with warnings.catch_warnings(record=True) as caught_warnings:
        warnings.simplefilter("always")
        orch = SRSOrchestrator(rt, llm_client=llm)  # type: ignore[arg-type]
        try:
            aids: list[str] = []
            turn1_events: list[tuple[str, dict[str, Any]]] = []
            for t_idx in range(1, 21):
                turn_counter["n"] = t_idx
                turn_counter["step_in_turn"] = 0
                cb = (lambda ev, pl: turn1_events.append((ev, pl))) if t_idx == 1 else None
                res = orch.run_turn(
                    session_id=sess.session_id,
                    question=f"第{t_idx}轮：请查看 101 小区符号 {'10' if t_idx % 2 else '13'} 的 srsUeNiDb 中位数与 usrRsrp",
                    event_callback=cb,
                )
                assert res["status"] == "COMPLETED", f"Turn {t_idx} failed: {res}"
                aids.append(res["analysis_id"])

                if t_idx == 1:
                    # Verify M1 memory fact upserted from conclusion_proposal.memory_facts_to_upsert
                    mem_after_t1 = rt.db.load_session_working_memory(sess.session_id)
                    active_facts = mem_after_t1.background.active_facts()
                    assert any(
                        "4.9" in str(f.value) and str(f.entity_id).startswith("101") for f in active_facts
                    ), f"M1 fact not persisted after Turn 1: {active_facts}"
                    assert any(ev == "memory_updated" for ev, _ in turn1_events)

            # Verify Turn 2 received M1 fact inside messages[1] dynamic user context
            assert turn2_user_ctx and "4.9GHz" in turn2_user_ctx[0], (
                f"Turn 2 dynamic user context did not inherit M1 fact: {turn2_user_ctx}"
            )

            # Explicitly deserialize recent checkpoints from SqliteSaver under strict msgpack
            for aid in aids[-3:]:
                snap = orch.compiled_graph.get_state(
                    {"configurable": {"thread_id": f"{sess.session_id}:{aid}"}}
                )
                assert snap is not None and isinstance(snap.values, dict)
                assert snap.values.get("final_report") is not None

            # Verify checkpoint size strictly < 1MB after 20 turns
            ckpt_path = settings.checkpoint_sqlite_path
            assert ckpt_path.is_file()
            wal_path = ckpt_path.with_name(ckpt_path.name + "-wal")
            total_bytes = ckpt_path.stat().st_size + (wal_path.stat().st_size if wal_path.exists() else 0)
            assert total_bytes < 1_048_576, (
                f"20-turn checkpoint exceeded 1MB: {total_bytes / 1024:.1f} KB"
            )
        finally:
            orch.close()

    captured = capsys.readouterr()
    assert captured.err == "", f"Expected 0 stderr under LANGGRAPH_STRICT_MSGPACK=true, got:\n{captured.err}"
    combined_diag = "\n".join(
        [
            captured.err,
            *(rec.getMessage() for rec in caplog.records),
            *(str(w.message) for w in caught_warnings),
        ]
    )
    for bad in ("msgpack", "unregistered type", "Blocked deserialization", "allowed_msgpack_modules"):
        assert bad.lower() not in combined_diag.lower(), (
            f"Strict msgpack warning detected ({bad}):\n{combined_diag}"
        )
