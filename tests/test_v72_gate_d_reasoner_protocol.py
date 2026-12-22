"""BesaMaster v7.2 Phase 2 — OPT-08 & Gate D: Dual-Tier Reasoning Model Protocol,
Intra-Turn `reasoning_content` Preservation, Native Tools Guard, and Static Prompt Slimming.

Covers:
1. Dual-tier config (`SRS_LLM_REASONING_MODEL`, `SRS_LLM_REASONING_TIMEOUT_S`, fallback to `llm_model`)
   and `is_reasoning_model()` classification.
2. `_sanitize_messages_native(..., preserve_intra_turn_reasoning=True/False)` boundary logic:
   - Preserves `reasoning_content` verbatim ONLY on `assistant(tool_calls)` AFTER the last `user` message;
   - Strips `reasoning_content` on all messages AT OR BEFORE the last `user` message (historical sub-turns / Critic Gate loopback);
   - Full strip when `preserve_intra_turn_reasoning=False`.
3. Sampling parameter omission (`temperature`, `top_p`, `presence_penalty`, `frequency_penalty`) for reasoning models.
4. `_is_unsupported_tools_http_error` & `_is_unsupported_tools_gateway_body` NEVER misclassify
   HTTP 400 `Missing reasoning_content` as unsupported native tools (0 downgrade to `json_codeact`).
5. Full `run_investigator_step` + `InternalLLMClient` multi-step (3+ tool calls) + Critic Gate loopback
   integration under a strict DeepSeek-Reasoner protocol validator (`protocol_used == "native_tools"`,
   0 HTTP 400, 0 downgrade, `timeout_s == 120.0`, 0 B `reasoning_content` after turn close).
6. `STANDARD` tier stays on `llm_model` (`deepseek-chat`) without reasoning-model routing or CoT leakage.
7. Static system prompt slimming (`< 10,500` chars), SHA-256 byte-lock, preserved markers, and
   `strip_reasoning_content_from_messages` 0-byte residual guarantee.
"""

from __future__ import annotations

import copy
import hashlib
import io
import json
from pathlib import Path
import urllib.error
from typing import Any

import pytest

from srs_agent.agent.investigator import (
    V70_TOOL_SCHEMAS,
    append_tool_result_message,
    build_static_system_prompt,
    run_investigator_step,
    strip_reasoning_content_from_messages,
)
from srs_agent.config import is_reasoning_model, load_settings
from srs_agent.llm.client import (
    InternalLLMClient,
    _is_unsupported_tools_gateway_body,
    _is_unsupported_tools_http_error,
    _sanitize_messages_native,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# 1. Config Loading & `is_reasoning_model` Helper
# ---------------------------------------------------------------------------


def test_opt08_config_reasoning_model_env_loading_and_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SRS_LLM_REASONING_MODEL & SRS_LLM_REASONING_TIMEOUT_S load from env and fall back cleanly when unset."""
    monkeypatch.setenv("SRS_LLM_MODEL", "deepseek-chat")
    monkeypatch.setenv("SRS_LLM_TIMEOUT_S", "45")
    monkeypatch.setenv("SRS_LLM_REASONING_MODEL", "deepseek-reasoner")
    monkeypatch.setenv("SRS_LLM_REASONING_TIMEOUT_S", "120")

    s_dual = load_settings(workspace_dir=tmp_path / "ws_dual")
    assert s_dual.llm_model == "deepseek-chat"
    assert s_dual.llm_timeout_s == 45.0
    assert s_dual.llm_reasoning_model == "deepseek-reasoner"
    assert s_dual.llm_reasoning_timeout_s == 120.0
    assert s_dual.effective_reasoning_model == "deepseek-reasoner"
    assert s_dual.resolve_model_for_effort("DEEP_DIVE") == ("deepseek-reasoner", 120.0, True)
    assert s_dual.resolve_model_for_effort("STANDARD") == ("deepseek-chat", 45.0, False)

    # Unset SRS_LLM_REASONING_MODEL -> falls back to llm_model
    monkeypatch.delenv("SRS_LLM_REASONING_MODEL", raising=False)
    monkeypatch.delenv("SRS_LLM_REASONING_TIMEOUT_S", raising=False)
    s_fallback = load_settings(workspace_dir=tmp_path / "ws_fallback")
    assert s_fallback.llm_reasoning_model == ""
    assert s_fallback.llm_reasoning_timeout_s == 120.0
    assert s_fallback.effective_reasoning_model == "deepseek-chat"
    assert s_fallback.resolve_model_for_effort("DEEP_DIVE") == ("deepseek-chat", 45.0, False)


@pytest.mark.parametrize(
    ("model_name", "expected"),
    [
        ("deepseek-reasoner", True),
        ("deepseek/deepseek-reasoner", True),
        ("deepseek-r1", True),
        ("deepseek-r1-0528", True),
        ("deepseek-r1-distill-qwen-32b", True),
        ("o1", True),
        ("o1-mini", True),
        ("o1-preview", True),
        ("o3", True),
        ("openai/o3-mini", True),
        ("o4-mini", True),
        ("qwq", True),
        ("qwq-32b", True),
        ("qwen/qwq-plus", True),
        ("deepseek-chat", False),
        ("deepseek-v3", False),
        ("gpt-4o", False),
        ("gpt-4o-mini", False),
        ("qwen2.5-72b-instruct", False),
        ("offline-deterministic", False),
        ("claude-3-5-sonnet", False),
        ("", False),
    ],
)
def test_opt08_is_reasoning_model_classifier(model_name: str, expected: bool) -> None:
    assert is_reasoning_model(model_name) is expected


# ---------------------------------------------------------------------------
# 2. `_sanitize_messages_native` Intra-Turn Preservation & Loopback Stripping
# ---------------------------------------------------------------------------


def test_opt08_sanitize_messages_native_preserves_only_after_last_user_with_tool_calls() -> None:
    """After last user message: keep reasoning_content on assistant(tool_calls); before/at last user: strip."""
    raw_messages: list[dict[str, Any]] = [
        {"role": "system", "content": "STATIC_SYS"},
        {"role": "user", "content": "Turn 1 user question"},
        {
            "role": "assistant",
            "content": "Step 1 old sub-turn",
            "reasoning_content": "OLD_SUBTURN_COT_1",
            "tool_calls": [
                {"id": "c1", "type": "function", "function": {"name": "run_sql", "arguments": '{"sql":"SELECT 1"}'}}
            ],
        },
        {"role": "tool", "tool_call_id": "c1", "name": "run_sql", "content": '{"rows":[{"x":1}]}'},
        {
            "role": "assistant",
            "content": "Propose v1",
            "reasoning_content": "OLD_SUBTURN_COT_2",
            "tool_calls": [
                {"id": "c2", "type": "function", "function": {"name": "propose_conclusion", "arguments": "{}"}}
            ],
        },
        {"role": "tool", "tool_call_id": "c2", "name": "propose_conclusion", "content": '{"status":"submitted"}'},
        # Critic Gate loopback injects a new role="user" boundary at index 6
        {"role": "user", "content": "【反偏差门禁回环整改指令】请补充混杂审计。"},
        {
            "role": "assistant",
            "content": "Loopback fix step 1",
            "reasoning_content": "ACTIVE_SUBTURN_COT_1",
            "tool_calls": [
                {"id": "c3", "type": "function", "function": {"name": "run_stat_tool", "arguments": '{"op":"audit_confounders","params":{}}'}}
            ],
        },
        {"role": "tool", "tool_call_id": "c3", "name": "run_stat_tool", "content": '{"status":"ok"}'},
        {
            "role": "assistant",
            "content": "Loopback fix step 2",
            "reasoning_content": "ACTIVE_SUBTURN_COT_2",
            "tool_calls": [
                {"id": "c4", "type": "function", "function": {"name": "emit_chart", "arguments": '{"chart_type":"bar"}'}}
            ],
        },
        {"role": "tool", "tool_call_id": "c4", "name": "emit_chart", "content": '{"chart_id":"ch1"}'},
    ]
    snapshot = copy.deepcopy(raw_messages)

    preserved = _sanitize_messages_native(raw_messages, preserve_intra_turn_reasoning=True)
    # Input must never be mutated
    assert raw_messages == snapshot

    # Indices 0..6 (up to and including last user message): ZERO reasoning_content
    for idx in range(0, 7):
        assert "reasoning_content" not in preserved[idx], f"Historical msg idx={idx} leaked reasoning_content"

    # Indices 7 and 9 (assistant with tool_calls after last user): preserved verbatim!
    assert preserved[7].get("reasoning_content") == "ACTIVE_SUBTURN_COT_1"
    assert preserved[9].get("reasoning_content") == "ACTIVE_SUBTURN_COT_2"
    # Tool messages after last user: no reasoning_content
    assert "reasoning_content" not in preserved[8]
    assert "reasoning_content" not in preserved[10]

    # When preserve_intra_turn_reasoning=False: strip EVERYTHING
    stripped_all = _sanitize_messages_native(raw_messages, preserve_intra_turn_reasoning=False)
    for idx, msg in enumerate(stripped_all):
        assert "reasoning_content" not in msg, f"Full-strip mode leaked reasoning_content at idx={idx}"


# ---------------------------------------------------------------------------
# 3. HTTP 400 `Missing reasoning_content` Never Triggers Native-Tools Downgrade
# ---------------------------------------------------------------------------


def test_gate_d_http_400_missing_reasoning_content_never_downgrades_to_json_codeact(tmp_path: Path) -> None:
    """_is_unsupported_tools_http_error returns False for Missing reasoning_content, preventing json_codeact downgrade."""
    err_body = json.dumps(
        {
            "error": {
                "message": "Missing reasoning_content field in the assistant message at message index 2",
                "type": "invalid_request_error",
                "code": "invalid_request_error",
            }
        }
    )
    http_err = urllib.error.HTTPError(
        url="https://api.deepseek.com/v1/chat/completions",
        code=400,
        msg="Bad Request",
        hdrs=None,  # type: ignore[arg-type]
        fp=io.BytesIO(err_body.encode("utf-8")),
    )
    assert _is_unsupported_tools_http_error(http_err, err_body, has_tools=True) is False

    # Even if error mentions both tool_calls and reasoning_content, still MUST return False
    err_body_with_tc = "HTTP 400: Missing reasoning_content field in assistant message with tool_calls"
    assert _is_unsupported_tools_http_error(http_err, err_body_with_tc, has_tools=True) is False

    # Gateway-wrapped JSON error body also returns False
    gw_body = {"error": {"code": 400, "message": "Missing reasoning_content field in the assistant message"}}
    assert _is_unsupported_tools_gateway_body(gw_body, has_tools=True) is False

    # Contrast: genuine unsupported tools HTTP 400 still returns True
    real_unsupported = "tools parameter is not supported by this model"
    assert _is_unsupported_tools_http_error(http_err, real_unsupported, has_tools=True) is True

    # End-to-end client check: receiving HTTP 400 Missing reasoning_content must NOT flip _preferred_protocol
    settings = load_settings(
        workspace_dir=tmp_path / "ws_no_downgrade",
        llm_base_url="http://127.0.0.1:9999/v1",
        llm_api_key="test-key",
        llm_model="deepseek-chat",
        llm_reasoning_model="deepseek-reasoner",
    )
    client = InternalLLMClient(settings)

    def _always_missing_rc(url: str, headers: dict[str, str], payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        raise urllib.error.HTTPError(
            url=url,
            code=400,
            msg="Bad Request",
            hdrs=None,  # type: ignore[arg-type]
            fp=io.BytesIO(err_body.encode("utf-8")),
        )

    client._post_json = _always_missing_rc  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="native_tools"):
        client.chat_messages(
            [{"role": "user", "content": "hi"}],
            tools=V70_TOOL_SCHEMAS,
            protocol="auto",
            max_retries=0,
            model="deepseek-reasoner",
        )
    assert client._preferred_protocol == "native_tools"


# ---------------------------------------------------------------------------
# 4. Gate D End-to-End Multi-Step (3+ Steps) + Critic Gate Loopback Validation
# ---------------------------------------------------------------------------


def test_gate_d_deepseek_reasoner_multistep_native_tools_and_critic_loopback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Gate D end-to-end: 3+ tool steps -> propose -> Critic Gate loopback -> 2 more steps -> finalize.

    Uses a strict mock DeepSeek-Reasoner endpoint that enforces:
    - ZERO unsupported sampling params (`temperature`, `top_p`, `presence_penalty`, `frequency_penalty`);
    - EVERY `assistant(tool_calls)` after the last `user` message MUST carry non-empty `reasoning_content`
      (else raises HTTP 400 `Missing reasoning_content`);
    - ZERO `reasoning_content` on any message at or before the last `user` message;
    - `timeout_s == 120.0` and `model == "deepseek-reasoner"` on DEEP_DIVE.
    """
    monkeypatch.setenv("SRS_LLM_BASE_URL", "http://127.0.0.1:18080/v1")
    monkeypatch.setenv("SRS_LLM_API_KEY", "test-secret")
    monkeypatch.setenv("SRS_LLM_MODEL", "deepseek-chat")
    monkeypatch.setenv("SRS_LLM_TIMEOUT_S", "40")
    monkeypatch.setenv("SRS_LLM_REASONING_MODEL", "deepseek-reasoner")
    monkeypatch.setenv("SRS_LLM_REASONING_TIMEOUT_S", "120")

    settings = load_settings(workspace_dir=tmp_path / "ws_gate_d")
    client = InternalLLMClient(settings)

    recorded_calls: list[dict[str, Any]] = []
    http_400_count = 0

    scripted_responses: list[dict[str, Any]] = [
        # Step 1: run_sql
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "CoT-1: 先查询各小区 preSinr 与 RSRP 基线。",
                        "tool_calls": [
                            {
                                "id": "call_step1",
                                "type": "function",
                                "function": {
                                    "name": "run_sql",
                                    "arguments": json.dumps({"sql": "SELECT 1 AS n", "purpose": "baseline"}),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 900, "completion_tokens": 110, "prompt_cache_hit_tokens": 600},
        },
        # Step 2: run_stat_tool (anchor_anomaly_window)
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "CoT-2: 基线已获取，接着调用 anchor_anomaly_window 锁定突变点。",
                        "tool_calls": [
                            {
                                "id": "call_step2",
                                "type": "function",
                                "function": {
                                    "name": "run_stat_tool",
                                    "arguments": json.dumps(
                                        {"op": "anchor_anomaly_window", "params": {"metric_col": "usrRsrp"}}
                                    ),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 1100, "completion_tokens": 130, "prompt_cache_hit_tokens": 850},
        },
        # Step 3: emit_chart
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "CoT-3: 变点已锁定，补充输出时序散点图满足可视化红线。",
                        "tool_calls": [
                            {
                                "id": "call_step3",
                                "type": "function",
                                "function": {
                                    "name": "emit_chart",
                                    "arguments": json.dumps(
                                        {
                                            "chart_type": "scatter",
                                            "title": "RSRP 时序图",
                                            "x_col": "ts_epoch_ms",
                                            "y_cols": ["usrRsrp"],
                                        }
                                    ),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 1300, "completion_tokens": 120, "prompt_cache_hit_tokens": 1000},
        },
        # Step 4: propose_conclusion (v1, will be bounced by Critic Gate)
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "CoT-4: 提交首版结论给 Critic Gate 审阅。",
                        "tool_calls": [
                            {
                                "id": "call_step4",
                                "type": "function",
                                "function": {
                                    "name": "propose_conclusion",
                                    "arguments": json.dumps(
                                        {
                                            "conclusion_kind": "CAUSAL_ATTRIBUTION",
                                            "summary_points": ["初步定位到突变窗。"],
                                        }
                                    ),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 1500, "completion_tokens": 140, "prompt_cache_hit_tokens": 1150},
        },
        # Step 5 (AFTER Critic Gate loopback user message): audit_confounders
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "CoT-5-Loopback: Critic Gate 要求补做混杂因子审计。",
                        "tool_calls": [
                            {
                                "id": "call_step5",
                                "type": "function",
                                "function": {
                                    "name": "run_stat_tool",
                                    "arguments": json.dumps({"op": "audit_confounders", "params": {"view": "v_l1_srs_valid"}}),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 1700, "completion_tokens": 125, "prompt_cache_hit_tokens": 1300},
        },
        # Step 6 (AFTER loopback tool): final propose_conclusion
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "CoT-6-Final: 混杂审计完成，输出四段因果终稿。",
                        "tool_calls": [
                            {
                                "id": "call_step6",
                                "type": "function",
                                "function": {
                                    "name": "propose_conclusion",
                                    "arguments": json.dumps(
                                        {
                                            "conclusion_kind": "CAUSAL_ATTRIBUTION",
                                            "summary_points": ["已完成混杂审计并锁定物理根因。"],
                                            "phenomenon_and_scope": "10:00:40 起 RSRP 下降 8.2 dB。",
                                            "causal_chain_steps": ["步骤1: 锁定 t0", "步骤2: 排除混杂因素"],
                                            "eliminated_hypotheses": ["静态开关翻转为 0 次"],
                                            "companion_leads_and_boundary": "表内未见其他静态开关变动。",
                                        }
                                    ),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 1900, "completion_tokens": 180, "prompt_cache_hit_tokens": 1450},
        },
    ]

    def _strict_reasoner_post(
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        *,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        nonlocal http_400_count
        call_idx = len(recorded_calls)
        recorded_calls.append({"payload": copy.deepcopy(payload), "timeout_s": timeout_s})

        # 1) Reasoning model MUST omit unsupported sampling params
        for banned_param in ("temperature", "top_p", "presence_penalty", "frequency_penalty"):
            assert banned_param not in payload, f"Call {call_idx} sent unsupported param {banned_param!r}"

        # 2) Validate DeepSeek-Reasoner reasoning_content boundary protocol strictly!
        msgs = payload["messages"]
        last_user_idx = max(i for i, m in enumerate(msgs) if m.get("role") == "user")
        for idx, m in enumerate(msgs):
            if idx <= last_user_idx:
                assert "reasoning_content" not in m, (
                    f"Call {call_idx}: historical msg idx={idx} (<= last_user_idx={last_user_idx}) "
                    "MUST NOT contain reasoning_content!"
                )
            elif m.get("role") == "assistant" and m.get("tool_calls"):
                if not m.get("reasoning_content"):
                    http_400_count += 1
                    err = b'{"error":{"message":"Missing reasoning_content field in the assistant message"}}'
                    raise urllib.error.HTTPError(
                        url=url,
                        code=400,
                        msg="Bad Request",
                        hdrs=None,  # type: ignore[arg-type]
                        fp=io.BytesIO(err),
                    )

        return scripted_responses[call_idx]

    client._post_json = _strict_reasoner_post  # type: ignore[method-assign]

    state: dict[str, Any] = {
        "session_id": "sess_gate_d",
        "analysis_id": "ana_gate_d",
        "question": "为什么 RSRP 在 10:00:40 之后突然下降？请做深度因果排查。",
        "effort_tier": "DEEP_DIVE",
        "datasets": [{"dataset_id": "ds_d", "display_name": "GateD_DS", "source_types": ["l1_srs"]}],
        "mounts": [{"dataset_id": "ds_d", "role_arm": "SINGLE", "enabled": True}],
    }

    # Steps 1, 2, 3: 3 consecutive tool calls in active sub-turn 1
    for step_no, (cid, tname, payload) in enumerate(
        [
            ("call_step1", "run_sql", {"rows": [{"n": 100}]}),
            ("call_step2", "run_stat_tool", {"t0": "10:00:40"}),
            ("call_step3", "emit_chart", {"chart_id": "ch_rsrp"}),
        ],
        start=1,
    ):
        out = run_investigator_step(state, llm_client=client, settings=settings)
        assert out["investigator_action"] == "EXECUTE_TOOLS"
        # Intra-turn assistant(tool_calls) MUST retain reasoning_content during EXECUTE_TOOLS
        assert out["investigator_messages"][-1].get("reasoning_content") == f"CoT-{step_no}: " + (
            "先查询各小区 preSinr 与 RSRP 基线。"
            if step_no == 1
            else (
                "基线已获取，接着调用 anchor_anomaly_window 锁定突变点。"
                if step_no == 2
                else "变点已锁定，补充输出时序散点图满足可视化红线。"
            )
        )
        state.update(out)
        state["investigator_messages"] = append_tool_result_message(
            state["investigator_messages"],
            call_id=cid,
            tool_name=tname,
            payload_dict=payload,
        )

    # Step 4: propose_conclusion v1
    out4 = run_investigator_step(state, llm_client=client, settings=settings)
    assert out4["investigator_action"] == "PROPOSE_CONCLUSION"
    state.update(out4)

    # Simulate Critic Gate loopback injecting a new user correction message
    state["critic_feedback"] = "INV-3 门禁未通过：CAUSAL_ATTRIBUTION 需先执行 audit_confounders。"
    state["critic_loopbacks"] = 1

    # Step 5: loopback tool call
    out5 = run_investigator_step(state, llm_client=client, settings=settings)
    assert out5["investigator_action"] == "EXECUTE_TOOLS"
    assert out5["investigator_messages"][-1].get("reasoning_content") == (
        "CoT-5-Loopback: Critic Gate 要求补做混杂因子审计。"
    )
    state.update(out5)
    state["investigator_messages"] = append_tool_result_message(
        state["investigator_messages"],
        call_id="call_step5",
        tool_name="run_stat_tool",
        payload_dict={"confounders_audited": True},
    )

    # Step 6: final propose_conclusion after loopback
    out6 = run_investigator_step(state, llm_client=client, settings=settings)
    assert out6["investigator_action"] == "PROPOSE_CONCLUSION"
    state.update(out6)

    # Gate D hard assertions
    assert http_400_count == 0
    assert client._preferred_protocol == "native_tools"
    assert len(recorded_calls) == 6
    for idx, call in enumerate(recorded_calls):
        assert call["payload"]["model"] == "deepseek-reasoner", f"Call {idx} did not route to deepseek-reasoner"
        assert call["timeout_s"] == 120.0, f"Call {idx} did not apply llm_reasoning_timeout_s=120.0"
        assert "tools" in call["payload"], f"Call {idx} lost native tools!"

    # Verify outbound call 3 (index 2) carried CoT-1 and CoT-2 verbatim
    call3_rcs = [m.get("reasoning_content") for m in recorded_calls[2]["payload"]["messages"] if "reasoning_content" in m]
    assert call3_rcs == [
        "CoT-1: 先查询各小区 preSinr 与 RSRP 基线。",
        "CoT-2: 基线已获取，接着调用 anchor_anomaly_window 锁定突变点。",
    ]

    # Verify outbound call 4 (index 3) carried CoT-1, CoT-2, CoT-3 verbatim
    call4_rcs = [m.get("reasoning_content") for m in recorded_calls[3]["payload"]["messages"] if "reasoning_content" in m]
    assert len(call4_rcs) == 3

    # Verify outbound call 5 (index 4, right after Critic Gate loopback user msg) had ZERO prior reasoning_content
    call5_rcs = [m.get("reasoning_content") for m in recorded_calls[4]["payload"]["messages"] if "reasoning_content" in m]
    assert call5_rcs == []

    # Verify outbound call 6 (index 5, after loopback tool) carried ONLY CoT-5-Loopback (none before loopback user msg!)
    call6_rcs = [m.get("reasoning_content") for m in recorded_calls[5]["payload"]["messages"] if "reasoning_content" in m]
    assert call6_rcs == ["CoT-5-Loopback: Critic Gate 要求补做混杂因子审计。"]

    # Verify finished turn investigator_messages has 0 B of reasoning_content for SQLite checkpoint persistence
    final_msgs = state["investigator_messages"]
    residual_bytes = sum(len(str(m.get("reasoning_content") or "").encode("utf-8")) for m in final_msgs)
    assert residual_bytes == 0
    assert all("reasoning_content" not in m for m in final_msgs)


def test_opt08_standard_tier_stays_on_default_chat_model_and_strips_reasoning(tmp_path: Path) -> None:
    """STANDARD tier uses llm_model (deepseek-chat), keeps temperature, and strips reasoning_content."""
    settings = load_settings(
        workspace_dir=tmp_path / "ws_std_tier",
        llm_base_url="http://127.0.0.1:18081/v1",
        llm_api_key="test-secret",
        llm_model="deepseek-chat",
        llm_timeout_s=50.0,
        llm_reasoning_model="deepseek-reasoner",
        llm_reasoning_timeout_s=120.0,
    )
    client = InternalLLMClient(settings)
    seen: list[dict[str, Any]] = []

    def _fake_post(
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        *,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        seen.append({"payload": copy.deepcopy(payload), "timeout_s": timeout_s})
        return {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "SHOULD_NOT_BE_KEPT_IN_STANDARD",
                        "tool_calls": [
                            {
                                "id": "std_c1",
                                "type": "function",
                                "function": {"name": "run_sql", "arguments": '{"sql":"SELECT 1"}'},
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 500, "completion_tokens": 50},
        }

    client._post_json = _fake_post  # type: ignore[method-assign]
    state = {
        "session_id": "sess_std",
        "analysis_id": "ana_std",
        "question": "查看各小区 RSRP 均值",
        "effort_tier": "STANDARD",
        "datasets": [{"dataset_id": "ds1", "display_name": "D1", "source_types": ["l1_srs"]}],
    }
    out = run_investigator_step(state, llm_client=client, settings=settings)
    assert out["investigator_action"] == "EXECUTE_TOOLS"
    assert len(seen) == 1
    assert seen[0]["payload"]["model"] == "deepseek-chat"
    assert seen[0]["payload"]["temperature"] == 0.0
    assert seen[0]["timeout_s"] is None  # uses default llm_timeout_s=50.0
    # Non-reasoning STANDARD mode must not attach reasoning_content to assistant_msg
    assert "reasoning_content" not in out["investigator_messages"][-1]


def test_opt08_reasoning_model_omits_all_unsupported_sampling_params(tmp_path: Path) -> None:
    """Passing temperature/top_p/presence_penalty/frequency_penalty to a reasoning model strips all four."""
    settings = load_settings(
        workspace_dir=tmp_path / "ws_sampling",
        llm_base_url="http://127.0.0.1:18082/v1",
        llm_api_key="test-secret",
        llm_model="deepseek-chat",
        llm_reasoning_model="deepseek-reasoner",
    )
    client = InternalLLMClient(settings)
    captured: list[dict[str, Any]] = []

    def _capture_post(url: str, headers: dict[str, str], payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        captured.append(copy.deepcopy(payload))
        return {"choices": [{"message": {"role": "assistant", "content": "ok"}}]}

    client._post_json = _capture_post  # type: ignore[method-assign]

    # 1) Reasoning model: all 4 sampling params MUST be omitted
    client.chat_messages(
        [{"role": "user", "content": "test"}],
        tools=V70_TOOL_SCHEMAS,
        temperature=0.7,
        top_p=0.9,
        presence_penalty=0.2,
        frequency_penalty=0.3,
        model="o3-mini",
    )
    assert len(captured) == 1
    for p in ("temperature", "top_p", "presence_penalty", "frequency_penalty"):
        assert p not in captured[0]

    # 2) Non-reasoning model: sampling params are forwarded normally
    client.chat_messages(
        [{"role": "user", "content": "test"}],
        tools=V70_TOOL_SCHEMAS,
        temperature=0.2,
        top_p=0.95,
        presence_penalty=0.1,
        frequency_penalty=0.1,
        model="deepseek-chat",
    )
    assert len(captured) == 2
    assert captured[1]["temperature"] == 0.2
    assert captured[1]["top_p"] == 0.95
    assert captured[1]["presence_penalty"] == 0.1
    assert captured[1]["frequency_penalty"] == 0.1


# ---------------------------------------------------------------------------
# 5. Static Prompt Slimming, Byte-Lock & Checkpoint Stripping Helper
# ---------------------------------------------------------------------------


def test_opt08_static_system_prompt_slimming_byte_lock_and_markers() -> None:
    """Static system prompt is < 10,500 chars (~35-40% leaner), deterministic/byte-locked, and keeps all required markers."""
    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert hashlib.sha256(p1.encode("utf-8")).hexdigest() == hashlib.sha256(p2.encode("utf-8")).hexdigest()
    assert len(p1) < 10_500, f"Static prompt too long ({len(p1)} chars), expected < 10,500 chars"
    assert len(p1) >= 5_000, f"Static prompt unexpectedly truncated ({len(p1)} chars)"

    # Verify distilled OPT-08 sections & all legacy-checked verbatim markers
    for marker in (
        "6-Step RF Expert Causal Methodology",
        "Multi-Grain View Selection Table",
        "Four Non-Negotiable Physical Redlines",
        "4-Part Causal Direct-Finalize Contract",
        "ORDER BY uwTime LIMIT 12",
        "Mandatory Visualization Discipline",
        "PARTIAL_BUDGET",
        "Pre-Conclusion Sub-Question Completeness Checklist",
        'not even "for comparison"',
        "NEVER report raw `ts_rel_sec`",
        "information_schema.columns",
        "*_ratio",
        "joint_l1_l2",
        "15 cross-layer charts",
        "anchor_anomaly_window",
        "decompose_window_contrast",
        "scan_t0_switches_and_comutations",
        "NO_SIGNIFICANT_MUTATION",
        "PERIODIC_INTRA_FRAME_MUTATION",
        "dominant_dim",
        "co_splitting_dims",
        '"postSinrPerUe[0]"',
        "HAVING COUNT(*) >= K",
        "facet_col='resourceId'",
        "draft_report_markdown",
        "request_clarification",
    ):
        assert marker in p1, f"Missing required static prompt marker: {marker!r}"

    # Must never leak dynamic effort tier or Holdout case IDs
    for forbidden in ("DEEP_DIVE", "OM-01", "OM-04", "BT-01", "BT-09", "BT-10"):
        assert forbidden not in p1


def test_gate_d_strip_reasoning_content_from_messages_zero_bytes() -> None:
    """strip_reasoning_content_from_messages leaves 0 B of reasoning_content and does not mutate caller input."""
    msgs = [
        {"role": "system", "content": "SYS"},
        {"role": "user", "content": "Q"},
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "Very long chain-of-thought " * 200,
            "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "run_sql", "arguments": "{}"}}],
        },
        {"role": "tool", "tool_call_id": "c1", "name": "run_sql", "content": "{}"},
        {"role": "assistant", "content": "Final", "reasoning_content": "Final CoT"},
    ]
    before = copy.deepcopy(msgs)
    stripped = strip_reasoning_content_from_messages(msgs)

    assert msgs == before
    assert len(stripped) == len(msgs)
    total_rc_bytes = sum(len(str(m.get("reasoning_content") or "").encode("utf-8")) for m in stripped)
    assert total_rc_bytes == 0
    assert all("reasoning_content" not in m for m in stripped)
    # Non-reasoning fields remain intact
    assert stripped[0]["content"] == "SYS"
    assert stripped[2]["tool_calls"] == msgs[2]["tool_calls"]
    assert stripped[4]["content"] == "Final"


def test_opt08_owned_files_line_count_under_2500() -> None:
    """Every OPT-08 owned source file stays <= 2,500 lines."""
    for rel in (
        "src/srs_agent/config.py",
        "src/srs_agent/llm/client.py",
        "src/srs_agent/agent/investigator.py",
    ):
        line_count = len((REPO_ROOT / rel).read_text(encoding="utf-8").splitlines())
        assert line_count <= 2500, f"{rel} exceeded 2,500 lines ({line_count})"
