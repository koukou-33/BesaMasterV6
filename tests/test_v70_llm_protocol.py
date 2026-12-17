"""BesaMaster v7.0-Lean Gate 3 Test Suite:
InternalLLMClient.chat_messages Dual-Protocol (native_tools -> sticky json_codeact auto-downgrade),
DeepSeek Reasoner reasoning_content isolation + temperature omission, KV Cache prompt_cache_hit_tokens
extraction & logging_ctx/metadata_db propagation, Investigator messages[0] SHA-256 byte-constancy,
and End-to-End FastAPI / SSE (live + cold replay) / CLI Integration.
"""

from __future__ import annotations

import copy
import hashlib
import io
import json
from pathlib import Path
from typing import Any
import urllib.error

from fastapi.testclient import TestClient
import pytest

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.investigator import (
    V70_TOOL_SCHEMAS,
    append_tool_result_message,
    run_investigator_step,
)
from srs_agent.app.api_server import create_app
from srs_agent.app.cli import main as cli_main
from srs_agent.config import AppSettings, load_settings
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.llm.client import InternalLLMClient, LLMMessageResponse, LLMToolCall
from srs_agent.logging_ctx import (
    get_turn_llm_usage_summary,
    get_turn_prompt_cache_hit_tokens,
    record_llm_call_usage,
    start_turn_llm_usage_scope,
)
from srs_agent.tools.registry import ToolRuntime


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _parse_sse_frames(raw_sse_text: str) -> list[dict[str, Any]]:
    frames: list[dict[str, Any]] = []
    for block in raw_sse_text.split("\n\n"):
        lines = [ln for ln in block.splitlines() if ln.strip() and not ln.startswith(":")]
        if not lines:
            continue
        frame_id: int | None = None
        ev_name = "message"
        data_lines: list[str] = []
        for ln in lines:
            if ln.startswith("id:"):
                raw_id = ln[3:].strip()
                if raw_id.isdigit():
                    frame_id = int(raw_id)
            elif ln.startswith("event:"):
                ev_name = ln[6:].strip()
            elif ln.startswith("data:"):
                data_lines.append(ln[5:].strip())
        payload_raw = "\n".join(data_lines)
        payload = json.loads(payload_raw) if payload_raw else {}
        frames.append({"id": frame_id, "event": ev_name, "data": payload})
    return frames


def _make_live_client(tmp_path: Path, model: str = "deepseek-chat") -> InternalLLMClient:
    cfg = AppSettings(
        workspace_dir=tmp_path / f"ws_{model.replace('/', '_')}",
        llm_base_url="https://api.deepseek.example/v1",
        llm_api_key="sk-unit-test-key",
        llm_model=model,
    )
    return InternalLLMClient(cfg)


def _write_e2e_l1_l2_csvs(tmp_path: Path) -> tuple[Path, Path]:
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
    for i, ambr in enumerate(["500", "1000"]):
        crnti = 3000 + i
        for k in range(6):
            sym = 10 if k % 2 == 0 else 13
            sec = i * 10 + k + 1
            l1_lines.append(
                f"2026/05/26,11:00:{sec:02d},{20 + sec},0,{sym},101,{crnti},0,0,0,1,"
                f"{-88.0 + i},{13.5 + i},{-108.0 - i},{16 + k},20000,19000,2.2,1.6,-88,-89,-90,-91"
            )
            l2_lines.append(
                f"2026/05/26,11:00:{sec:02d},{200 + sec * 10},{20 + sec},101,{ambr},{crnti},"
                f"0x0,DRB,{1500 + i * 300},50,{'SRS' if k % 2 == 0 else 'PMI'},SU,2,2,{17 + i},{16 + i}"
            )
    l1_csv = tmp_path / "NR_SRS_api_e2e.csv"
    l2_csv = tmp_path / "Dest_T537_api_e2e.csv"
    l1_csv.write_text("\n".join(l1_lines) + "\n", encoding="utf-8")
    l2_csv.write_text("\n".join(l2_lines) + "\n", encoding="utf-8")
    return l1_csv, l2_csv


# ---------------------------------------------------------------------------
# 1. InternalLLMClient.chat_messages: native_tools, sticky json_codeact,
#    DeepSeek Reasoner isolation, and KV Cache prompt_cache_hit_tokens
# ---------------------------------------------------------------------------


def test_chat_messages_native_tools_parsing_str_dict_and_multi_calls(tmp_path: Path) -> None:
    """native_tools parses JSON-string args, dict args, and multiple parallel tool calls."""
    client = _make_live_client(tmp_path, model="deepseek-chat")
    captured_payloads: list[dict[str, Any]] = []

    def _fake_post(url: str, headers: dict[str, str], payload: dict[str, Any]) -> dict[str, Any]:
        captured_payloads.append(copy.deepcopy(payload))
        return {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "Executing parallel queries.",
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {
                                    "name": "run_sql",
                                    "arguments": '{"sql": "SELECT COUNT(*) AS cnt FROM v_l1_srs_valid", "purpose": "count"}',
                                },
                            },
                            {
                                "id": "call_2",
                                "type": "function",
                                "function": {
                                    "name": "run_stat_tool",
                                    "arguments": {
                                        "op": "audit_confounders",
                                        "params": {"view": "v_l1_srs_valid"},
                                    },
                                },
                            },
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 900, "completion_tokens": 110, "prompt_cache_hit_tokens": 640},
        }

    client._post_json = _fake_post  # type: ignore[method-assign]
    resp = client.chat_messages(
        [
            {"role": "system", "content": "STATIC_PREFIX"},
            {"role": "user", "content": "check metrics"},
        ],
        tools=V70_TOOL_SCHEMAS,
        temperature=0.0,
        protocol="auto",
    )
    assert resp is not None
    assert resp.protocol_used == "native_tools"
    assert resp.content == "Executing parallel queries."
    assert len(resp.tool_calls) == 2
    assert resp.tool_calls[0] == LLMToolCall(
        call_id="call_1",
        name="run_sql",
        arguments={"sql": "SELECT COUNT(*) AS cnt FROM v_l1_srs_valid", "purpose": "count"},
    )
    assert resp.tool_calls[1] == LLMToolCall(
        call_id="call_2",
        name="run_stat_tool",
        arguments={"op": "audit_confounders", "params": {"view": "v_l1_srs_valid"}},
    )
    assert resp.tokens_in == 900
    assert resp.tokens_out == 110
    assert resp.prompt_cache_hit_tokens == 640
    assert captured_payloads[0]["tool_choice"] == "auto"
    assert "tools" in captured_payloads[0]


def test_chat_messages_http_400_sticky_auto_downgrade_to_json_codeact(tmp_path: Path) -> None:
    """HTTP 400 / unsupported tools downgrades to json_codeact on the SAME call and stays sticky."""
    client = _make_live_client(tmp_path, model="internal-gateway-v1")
    posted: list[dict[str, Any]] = []

    def _fake_post(url: str, headers: dict[str, str], payload: dict[str, Any]) -> dict[str, Any]:
        posted.append(copy.deepcopy(payload))
        if "tools" in payload:
            raise urllib.error.HTTPError(
                url=url,
                code=400,
                msg="Bad Request",
                hdrs=None,  # type: ignore[arg-type]
                fp=io.BytesIO(b'{"error": {"message": "tools parameter is not supported by this gateway"}}'),
            )
        # json_codeact response
        call_idx = len(posted)
        if call_idx == 2:
            content = json.dumps(
                {
                    "thought": "Using json_codeact to run SQL",
                    "tool_calls": [
                        {"name": "run_sql", "arguments": {"sql": "SELECT 1 AS ok", "purpose": "ping"}}
                    ],
                },
                ensure_ascii=False,
            )
        else:
            content = json.dumps({"final_text": "All done via sticky json_codeact"}, ensure_ascii=False)
        return {
            "choices": [{"message": {"role": "assistant", "content": content}}],
            "usage": {"prompt_tokens": 500, "completion_tokens": 45},
        }

    client._post_json = _fake_post  # type: ignore[method-assign]
    sys_prefix = "IMMUTABLE_STATIC_SYSTEM_PREFIX_V70"
    in_msgs = [
        {"role": "system", "content": sys_prefix},
        {"role": "user", "content": "Run ping SQL"},
    ]

    # Call 1: hits HTTP 400 on native_tools -> seamlessly retries as json_codeact on SAME call
    resp1 = client.chat_messages(in_msgs, tools=V70_TOOL_SCHEMAS, protocol="auto", max_retries=0)
    assert resp1 is not None
    assert resp1.protocol_used == "json_codeact"
    assert len(resp1.tool_calls) == 1
    assert resp1.tool_calls[0].name == "run_sql"
    assert resp1.tool_calls[0].arguments == {"sql": "SELECT 1 AS ok", "purpose": "ping"}
    assert len(posted) == 2
    assert "tools" in posted[0]
    assert "tools" not in posted[1] and "tool_choice" not in posted[1]
    # System prefix messages[0] preserved byte-for-byte in json_codeact fallback!
    assert posted[1]["messages"][0]["content"] == sys_prefix
    assert client._preferred_protocol == "json_codeact"

    # Call 2: sticky downgrade remembered -> goes directly to json_codeact (only 1 POST, zero HTTP 400!)
    resp2 = client.chat_messages(in_msgs, tools=V70_TOOL_SCHEMAS, protocol="auto", max_retries=0)
    assert resp2 is not None
    assert resp2.protocol_used == "json_codeact"
    assert resp2.content == "All done via sticky json_codeact"
    assert resp2.tool_calls == []
    assert len(posted) == 3
    assert "tools" not in posted[2]


def test_chat_messages_deepseek_reasoner_isolation_and_temperature_omission(tmp_path: Path) -> None:
    """deepseek-reasoner extracts reasoning_content, strips it from all outbound messages, and omits temperature."""
    client = _make_live_client(tmp_path, model="deepseek-reasoner")
    posted: list[dict[str, Any]] = []

    def _fake_post(url: str, headers: dict[str, str], payload: dict[str, Any]) -> dict[str, Any]:
        posted.append(copy.deepcopy(payload))
        return {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "结论已核验。",
                        "reasoning_content": "Internal step-by-step chain of thought.",
                    }
                }
            ],
            "usage": {"prompt_tokens": 1000, "completion_tokens": 200, "prompt_cache_hit_tokens": 750},
        }

    client._post_json = _fake_post  # type: ignore[method-assign]
    caller_msgs = [
        {"role": "system", "content": "SYS_PREFIX"},
        {"role": "user", "content": "Step 1"},
        {
            "role": "assistant",
            "content": "Intermediate",
            "reasoning_content": "PRIOR_COT_MUST_BE_STRIPPED",
        },
        {"role": "user", "content": "Step 2"},
    ]
    caller_snapshot = copy.deepcopy(caller_msgs)

    resp = client.chat_messages(caller_msgs, tools=V70_TOOL_SCHEMAS, temperature=0.3, protocol="native_tools")
    assert resp is not None
    assert resp.reasoning_content == "Internal step-by-step chain of thought."
    assert resp.content == "结论已核验。"

    # Caller's input messages must never be mutated
    assert caller_msgs == caller_snapshot

    # Outbound payload must omit temperature and contain ZERO reasoning_content keys
    assert len(posted) == 1
    assert "temperature" not in posted[0]
    for msg in posted[0]["messages"]:
        assert "reasoning_content" not in msg


def test_prompt_cache_hit_tokens_deepseek_and_openai_propagation_to_logging_and_db(tmp_path: Path) -> None:
    """Extract prompt_cache_hit_tokens from DeepSeek & OpenAI formats and propagate into logging_ctx & MetadataDB."""
    client = _make_live_client(tmp_path, model="deepseek-chat")
    responses = [
        # DeepSeek format: usage.prompt_cache_hit_tokens
        {
            "choices": [{"message": {"role": "assistant", "content": "r1"}}],
            "usage": {
                "prompt_tokens": 1200,
                "completion_tokens": 80,
                "prompt_cache_hit_tokens": 960,
            },
        },
        # OpenAI format: usage.prompt_tokens_details.cached_tokens
        {
            "choices": [{"message": {"role": "assistant", "content": "r2"}}],
            "usage": {
                "prompt_tokens": 1400,
                "completion_tokens": 90,
                "prompt_tokens_details": {"cached_tokens": 850},
            },
        },
    ]
    call_i = {"i": 0}

    def _fake_post(url: str, headers: dict[str, str], payload: dict[str, Any]) -> dict[str, Any]:
        body = responses[call_i["i"]]
        call_i["i"] += 1
        return body

    client._post_json = _fake_post  # type: ignore[method-assign]

    with start_turn_llm_usage_scope():
        r1 = client.chat_messages([{"role": "user", "content": "q1"}], tools=None)
        r2 = client.chat_messages([{"role": "user", "content": "q2"}], tools=None)
        assert r1 is not None and r1.prompt_cache_hit_tokens == 960
        assert r2 is not None and r2.prompt_cache_hit_tokens == 850

        total_cache = get_turn_prompt_cache_hit_tokens()
        summary = get_turn_llm_usage_summary()
        assert total_cache == 1810
        assert summary["prompt_cache_hit_tokens"] == 1810
        assert summary["llm_calls"] == 2
        assert summary["llm_tokens_in"] == 2600
        assert summary["llm_tokens_out"] == 170

    # Propagate into MetadataDB and verify round-trip persistence
    db = MetadataDB(tmp_path / "meta_cache.sqlite")
    sess = db.create_session("CacheTelemetrySession")
    db.save_turn(
        analysis_id="ana_cache_1",
        session_id=sess.session_id,
        parent_analysis_id=None,
        question="test cache telemetry",
        parsed_intent={},
        status="COMPLETED",
        effort_tier="DEEP_DIVE",
        prompt_cache_hit_tokens=total_cache,
    )
    db.save_turn_metrics(
        analysis_id="ana_cache_1",
        session_id=sess.session_id,
        primary_intent="METRIC_OBSERVE",
        llm_calls=2,
        llm_tokens_in=2600,
        llm_tokens_out=170,
        prompt_cache_hit_tokens=total_cache,
        effort_tier="DEEP_DIVE",
        turn_status="COMPLETED",
    )

    turn_row = db.get_turn("ana_cache_1")
    assert turn_row is not None
    assert turn_row["prompt_cache_hit_tokens"] == 1810
    assert turn_row["effort_tier"] == "DEEP_DIVE"

    tm_row = db.get_turn_metrics("ana_cache_1")
    assert tm_row is not None
    assert tm_row["prompt_cache_hit_tokens"] == 1810
    assert tm_row["effort_tier"] == "DEEP_DIVE"

    metrics_sum = db.get_metrics_summary()
    assert metrics_sum["total_prompt_cache_hit_tokens"] == 1810


# ---------------------------------------------------------------------------
# 2. Investigator messages[0] SHA-256 Byte-Constancy
# ---------------------------------------------------------------------------


def test_investigator_messages_0_sha256_byte_constancy_across_steps_loopback_and_sessions() -> None:
    """messages[0]['content'] SHA-256 must be 100% byte-identical across multi-step tool loop,
    Node 4 critic_feedback loopback, and completely distinct sessions / questions / effort tiers."""
    seen_hashes: list[str] = []

    class _HashCaptureLLM:
        is_live = True

        def __init__(self, script: list[LLMMessageResponse]) -> None:
            self._script = list(script)
            self._idx = 0

        def chat_messages(self, messages: list[dict[str, Any]], **kwargs: Any) -> LLMMessageResponse:
            assert messages and messages[0]["role"] == "system"
            h = hashlib.sha256(messages[0]["content"].encode("utf-8")).hexdigest()
            seen_hashes.append(h)
            resp = self._script[self._idx]
            self._idx += 1
            return resp

    # Session A: 3 steps including tool execution + Node 4 loopback
    llm_a = _HashCaptureLLM(
        [
            LLMMessageResponse(
                content="step 1",
                tool_calls=[LLMToolCall("c1", "run_sql", {"sql": "SELECT 1"})],
            ),
            LLMMessageResponse(
                content="step 2 propose",
                tool_calls=[
                    LLMToolCall(
                        "c2",
                        "propose_conclusion",
                        {"conclusion_kind": "AB_EVALUATION", "summary_points": ["draft"]},
                    )
                ],
            ),
            LLMMessageResponse(
                content="step 3 after loopback",
                tool_calls=[
                    LLMToolCall(
                        "c3",
                        "propose_conclusion",
                        {"conclusion_kind": "DESCRIPTIVE_OBSERVATION", "summary_points": ["fixed"]},
                    )
                ],
            ),
        ]
    )
    state_a: dict[str, Any] = {
        "session_id": "sess_alpha_001",
        "analysis_id": "ana_alpha_001",
        "question": "Session A: 对比 A/B 干扰",
        "effort_tier": "STANDARD",
        "datasets": [{"dataset_id": "ds_alpha", "display_name": "Alpha", "source_types": ["l1_srs"]}],
        "mounts": [{"dataset_id": "ds_alpha", "role_arm": "A", "enabled": True}],
        "known_cells": ["101", "202"],
    }
    out1 = run_investigator_step(state_a, llm_client=llm_a)
    state_a.update(out1)
    state_a["investigator_messages"] = append_tool_result_message(
        state_a["investigator_messages"],
        call_id="c1",
        tool_name="run_sql",
        payload_dict={"rows": [{"cnt": 10}]},
    )
    out2 = run_investigator_step(state_a, llm_client=llm_a)
    state_a.update(out2)
    # Simulate Node 4 loopback feedback injection
    state_a["critic_feedback"] = "INV-3 缺少混杂因子审计，请补充。"
    out3 = run_investigator_step(state_a, llm_client=llm_a)
    state_a.update(out3)

    # Session B: completely different session, dataset, question, effort_tier=DEEP_DIVE, memory facts
    llm_b = _HashCaptureLLM(
        [
            LLMMessageResponse(
                content="session B step 1",
                tool_calls=[
                    LLMToolCall(
                        "cb1",
                        "propose_conclusion",
                        {"conclusion_kind": "DESCRIPTIVE_OBSERVATION", "summary_points": ["done"]},
                    )
                ],
            )
        ]
    )
    state_b: dict[str, Any] = {
        "session_id": "sess_beta_999",
        "analysis_id": "ana_beta_999",
        "question": "Session B: 排查 64T64R 天线掉电",
        "effort_tier": "DEEP_DIVE",
        "has_ab_arms": True,
        "ab_arm_dataset_ids": {"A": "ds_x", "B": "ds_y"},
        "datasets": [{"dataset_id": "ds_x", "display_name": "BetaX", "source_types": ["l1_srs", "l2_537"]}],
        "known_cells": ["909"],
        "preparsed_hints": {"cell_ids": ["909"], "ambr": [1000]},
    }
    out_b = run_investigator_step(state_b, llm_client=llm_b)

    assert len(seen_hashes) == 4
    assert len(set(seen_hashes)) == 1, f"messages[0] SHA-256 drifted across steps/sessions: {seen_hashes}"

    # Verify zero dynamic leakage inside messages[0]
    sys_content = out_b["investigator_messages"][0]["content"]
    for forbidden in ("sess_beta_999", "ana_beta_999", "ds_x", "BetaX", "64T64R 天线掉电", "DEEP_DIVE"):
        assert forbidden not in sys_content


# ---------------------------------------------------------------------------
# 3. End-to-End API / SSE (Live + Cold Replay) / CLI Integration Test
# ---------------------------------------------------------------------------


def test_api_sse_live_cold_replay_and_cli_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end integration on api_server.py + cli.py:
    - POST /api/sessions/{id}/turns with effort_tier='DEEP_DIVE' (live SSE + cold SSE replay emitting
      sql_or_tool_step, gate_evaluated, mining_leads_ready, turn_completed);
    - GET /api/turns/{id} & /api/turns/{id}/report returning Provenance 2.0 verified_claims,
      next_mining_leads, premise_verdicts, effort_tier, prompt_cache_hit_tokens;
    - POST /api/sessions/{id}/turns with explicit_shortcut='joint_5step';
    - CLI diagnose --effort DEEP_DIVE --shortcut joint_5step.
    """
    settings = load_settings(workspace_dir=tmp_path / "ws_api_v70")
    l1_csv, l2_csv = _write_e2e_l1_l2_csvs(tmp_path)

    app = create_app(settings)
    rt = app.state.runtime

    class _ApiScriptedLiveLLM:
        is_live = True

        def __init__(self) -> None:
            self.inv_step = 0
            self.layer_b_calls = 0

        def chat_messages(
            self,
            messages: list[dict[str, Any]],
            *,
            tools: Any = None,
            temperature: float = 0.0,
            max_tokens: int | None = None,
            protocol: str = "auto",
            max_retries: int = 2,
        ) -> LLMMessageResponse:
            # Layer B Skeptic Critic call (tools=None)
            if tools is None:
                self.layer_b_calls += 1
                record_llm_call_usage(300, 50, prompt_cache_hit_tokens=210)
                return LLMMessageResponse(
                    content=json.dumps({"verdict": "PASS", "issues": [], "actionable_fix": ""}),
                    tokens_in=300,
                    tokens_out=50,
                    prompt_cache_hit_tokens=210,
                )

            step = self.inv_step
            self.inv_step += 1
            if step == 0:
                record_llm_call_usage(700, 90, prompt_cache_hit_tokens=500)
                return LLMMessageResponse(
                    content="Query symIdx interference.",
                    tool_calls=[
                        LLMToolCall(
                            call_id="api_sql_1",
                            name="run_sql",
                            arguments={
                                "sql": (
                                    "SELECT symIdx, COUNT(*) AS cnt, "
                                    "ROUND(rf_p50(srsUeNiDb), 2) AS ni_p50, "
                                    "ROUND(rf_dbm_mean(usrRsrp), 2) AS rsrp_mean "
                                    "FROM v_l1_srs_valid GROUP BY symIdx ORDER BY symIdx"
                                ),
                                "purpose": "按符号统计干扰P50与RSRP线性均值",
                            },
                        )
                    ],
                    tokens_in=700,
                    tokens_out=90,
                    prompt_cache_hit_tokens=500,
                )

            # Extract the actual registered rsrp_mean claim_id from the prior tool output
            rsrp_cid = "c1"
            for m in reversed(messages):
                if m.get("role") == "tool":
                    try:
                        tpayload = json.loads(str(m.get("content") or "{}"))
                        reg = tpayload.get("registered_claims") or {}
                        for cid_k, c_info in reg.items():
                            if "rsrp" in str(c_info.get("metric_path") or "").lower():
                                rsrp_cid = cid_k
                                break
                    except Exception:
                        pass
                    break

            record_llm_call_usage(850, 100, prompt_cache_hit_tokens=680)
            return LLMMessageResponse(
                content="Proposing conclusion with premise verdict & mining leads.",
                tool_calls=[
                    LLMToolCall(
                        call_id="api_prop_1",
                        name="propose_conclusion",
                        arguments={
                            "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                            "summary_points": ["已完成各符号干扰 P50 与 RSRP 线性均值核验，实测 RSRP 为负值未升高。"],
                            "premise_verdicts": [
                                {
                                    "premise_id": "p1",
                                    "premise_text": "101小区接收功率高于0 dBm（明显偏高）",
                                    "expected_direction": "UP",
                                    "verified_claim_id": rsrp_cid,
                                    "actual_numeric_value": None,
                                    "verdict": "REFUTED",
                                }
                            ],
                            "next_mining_leads": [
                                {"label": "按AMBR拆解", "question": "按 AMBR 分组对比 L2 BLER 与 L1 preSinr"},
                                {"label": "查看符号10时序", "question": "展示 symIdx=10 的 srsUeNiDb 时间趋势"},
                            ],
                        },
                    )
                ],
                tokens_in=850,
                tokens_out=100,
                prompt_cache_hit_tokens=680,
            )

        def chat_json(
            self,
            *,
            system_prompt: str,
            user_prompt: str,
            temperature: float = 0.0,
            max_retries: int = 2,
        ) -> dict[str, Any]:
            record_llm_call_usage(400, 120, prompt_cache_hit_tokens=300)
            payload = json.loads(user_prompt)
            claims = payload.get("claim_table") or []
            c_id = claims[0]["claim_id"] if claims else "c1"
            return {
                "report_markdown": f"### 核验汇总\n- 引擎核验指标为 {{{{claim:{c_id}}}}}。",
                "chat_summary": f"- 引擎核验完成，核心指标 {{{{claim:{c_id}}}}}。",
            }

    mock_llm = _ApiScriptedLiveLLM()
    app.state.orchestrator.close()
    app.state.orchestrator = SRSOrchestrator(rt, llm_client=mock_llm)  # type: ignore[arg-type]
    app.state.turn_hub._orch = app.state.orchestrator

    client = TestClient(app)
    try:
        # Ingest L1 + attach L2 and mount to session
        ds_res = client.post("/api/datasets", json={"input_paths": [str(l1_csv)], "display_name": "API_V70_DS"})
        assert ds_res.status_code == 200
        ds_id = ds_res.json()["dataset"]["dataset_id"]
        att_res = client.post(f"/api/datasets/{ds_id}/attach-l2", json={"input_paths": [str(l2_csv)]})
        assert att_res.status_code == 200

        sess_res = client.post("/api/sessions", json={"session_name": "v7.0 API集成测试"})
        assert sess_res.status_code == 200
        sid = sess_res.json()["session_id"]
        mount_res = client.put(
            f"/api/sessions/{sid}/datasets",
            json={"dataset_id": ds_id, "role_arm": "SINGLE", "enabled": True},
        )
        assert mount_res.status_code == 200

        # 1) POST /api/sessions/{id}/turns?mode=async with effort_tier="DEEP_DIVE"
        t_async = client.post(
            f"/api/sessions/{sid}/turns?mode=async",
            json={
                "question": "请分析 101 小区各符号干扰，另外 usrRsrp 是不是升高了？",
                "effort_tier": "DEEP_DIVE",
            },
        )
        assert t_async.status_code == 202
        launch = t_async.json()
        assert launch["effort_tier"] == "DEEP_DIVE"
        aid_dd = launch["analysis_id"]

        # Live SSE stream must emit sql_or_tool_step, gate_evaluated, mining_leads_ready, turn_completed
        live_sse_resp = client.get(f"/api/turns/{aid_dd}/events")
        assert live_sse_resp.status_code == 200
        live_frames = _parse_sse_frames(live_sse_resp.text)
        live_events = [f["event"] for f in live_frames]
        assert "sql_or_tool_step" in live_events
        assert "gate_evaluated" in live_events
        assert "mining_leads_ready" in live_events
        assert "turn_completed" in live_events
        assert live_events[-1] == "done"

        # Verify Layer B ran under DEEP_DIVE
        assert mock_llm.layer_b_calls == 1
        gate_frames = [f["data"] for f in live_frames if f["event"] == "gate_evaluated"]
        assert any(g.get("layer") == "B" and g.get("verdict") == "PASS" for g in gate_frames)

        # Verify Cold SSE replay (evict live ring buffer first to force DB cold replay)
        app.state.turn_hub._buffers.pop(aid_dd, None)
        cold_sse_resp = client.get(f"/api/turns/{aid_dd}/events")
        assert cold_sse_resp.status_code == 200
        cold_frames = _parse_sse_frames(cold_sse_resp.text)
        cold_events = [f["event"] for f in cold_frames]
        assert "mining_leads_ready" in cold_events
        assert "turn_completed" in cold_events
        assert cold_events[-1] == "done"

        # 2) GET /api/turns/{id} & GET /api/turns/{id}/report
        detail_resp = client.get(f"/api/turns/{aid_dd}")
        assert detail_resp.status_code == 200
        detail = detail_resp.json()
        assert detail["effort_tier"] == "DEEP_DIVE"
        assert detail["prompt_cache_hit_tokens"] > 0
        assert len(detail["next_mining_leads"]) == 2
        assert len(detail["premise_verdicts"]) == 1
        assert detail["premise_verdicts"][0]["verdict"] == "REFUTED"

        report_resp = client.get(f"/api/turns/{aid_dd}/report")
        assert report_resp.status_code == 200
        rep_view = report_resp.json()
        assert rep_view["effort_tier"] == "DEEP_DIVE"
        assert rep_view["prompt_cache_hit_tokens"] > 0
        assert len(rep_view["next_mining_leads"]) == 2
        assert len(rep_view["premise_verdicts"]) == 1
        claims = rep_view["verified_claims"]
        assert len(claims) >= 1
        assert len(detail["report"]["verified_claims"]) == len(claims)
        assert any(
            c.get("provenance_kind") == "sandbox_sql"
            and bool(c.get("sql_or_op_digest"))
            and (c.get("sample_size") or 0) > 0
            for c in claims
        ), f"Missing Provenance 2.0 fields on verified_claims: {claims}"

        # 3) POST /api/sessions/{id}/turns with explicit_shortcut="joint_5step" (sync)
        t_sc = client.post(
            f"/api/sessions/{sid}/turns",
            json={
                "question": "执行 5 步跨层联合分析",
                "effort_tier": "STANDARD",
                "explicit_shortcut": "joint_5step",
            },
        )
        assert t_sc.status_code == 200
        sc_body = t_sc.json()
        assert sc_body["status"] == "COMPLETED"
        assert sc_body["effort_tier"] == "STANDARD"
        assert any(
            a.get("tool_name") == "joint_analysis"
            and a.get("evidence_type") == "joint_l1_l2_analysis"
            for a in (sc_body.get("artifacts") or [])
        ), f"explicit_shortcut='joint_5step' did not produce joint_l1_l2_analysis artifact: {sc_body.get('artifacts')}"

        # 4) CLI diagnose with --effort DEEP_DIVE --shortcut joint_5step (offline deterministic)
        cli_ws = tmp_path / "ws_cli_v70"
        monkeypatch.setenv("SRS_WORKSPACE_DIR", str(cli_ws))
        cli_cfg = load_settings(workspace_dir=cli_ws)
        cli_rt = ToolRuntime(cli_cfg)
        cli_ds, _ = ingest_dataset([str(l1_csv)], settings=cli_cfg, db=cli_rt.db, dataset_id="ds_cli", display_name="CliDS")
        attach_l2_537_to_dataset([str(l2_csv)], settings=cli_cfg, db=cli_rt.db, dataset_id=cli_ds.dataset_id)
        cli_main(
            [
                "diagnose",
                "--dataset",
                cli_ds.dataset_id,
                "-q",
                "执行5步联合分析",
                "--effort",
                "DEEP_DIVE",
                "--shortcut",
                "joint_5step",
            ]
        )
        # Confirm CLI persisted effort_tier='DEEP_DIVE' in MetadataDB
        sessions = cli_rt.db.list_sessions()
        assert sessions
        cli_turns = cli_rt.db.list_turns(sessions[0].session_id)
        assert cli_turns and cli_turns[0]["effort_tier"] == "DEEP_DIVE"
    finally:
        app.state.orchestrator.close()
        app.state.turn_hub.shutdown(wait=False)
