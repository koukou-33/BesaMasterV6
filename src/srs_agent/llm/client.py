"""内部 OpenAI 兼容 API 客户端：支持结构化 JSON-mode、双协议工具调用、KV Cache 遥测与离线确定性回退。"""

from __future__ import annotations

import copy
import inspect
import json
import re
import ssl
import threading
import time
import urllib.error
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import httpx

from ..cancel import OperationCancelledError, get_active_cancel_token
from ..config import AppSettings, is_reasoning_model
from ..logging_ctx import record_llm_call_usage

# Conservative DeepSeek RMB pricing (RMB per 1M tokens)
DEFAULT_PRICE_INPUT_MISS_RMB_PER_1M: float = 2.0
DEFAULT_PRICE_INPUT_HIT_RMB_PER_1M: float = 0.5
DEFAULT_PRICE_OUTPUT_RMB_PER_1M: float = 8.0


def estimate_llm_cost_rmb(
    tokens_in: int,
    tokens_out: int,
    cache_hit_tokens: int = 0,
    *,
    price_input_miss_rmb_per_1m: float = DEFAULT_PRICE_INPUT_MISS_RMB_PER_1M,
    price_input_hit_rmb_per_1m: float = DEFAULT_PRICE_INPUT_HIT_RMB_PER_1M,
    price_output_rmb_per_1m: float = DEFAULT_PRICE_OUTPUT_RMB_PER_1M,
) -> float:
    """Estimate conservative RMB spend from token counts and prompt cache hits."""
    hit = max(0, min(int(cache_hit_tokens), int(tokens_in)))
    miss = max(0, int(tokens_in) - hit)
    out = max(0, int(tokens_out))
    cost = (
        (miss / 1_000_000.0) * float(price_input_miss_rmb_per_1m)
        + (hit / 1_000_000.0) * float(price_input_hit_rmb_per_1m)
        + (out / 1_000_000.0) * float(price_output_rmb_per_1m)
    )
    return round(cost, 6)


class CostBudgetExceededError(RuntimeError):
    """Raised pre-call when accumulated LLM RMB spend reaches or exceeds max_cost_rmb."""

    def __init__(self, spent_rmb: float, max_cost_rmb: float, message: str | None = None) -> None:
        self.spent_rmb = float(spent_rmb)
        self.max_cost_rmb = float(max_cost_rmb)
        super().__init__(
            message or f"LLM cost budget exceeded: ¥{self.spent_rmb:.6f} >= ¥{self.max_cost_rmb:.6f}"
        )


class CostBudgetGuard:
    """Thread-safe RMB spend tracker and pre-call circuit breaker shared across LLM calls and eval turns."""

    def __init__(
        self,
        max_cost_rmb: float,
        *,
        price_input_miss_rmb_per_1m: float = DEFAULT_PRICE_INPUT_MISS_RMB_PER_1M,
        price_input_hit_rmb_per_1m: float = DEFAULT_PRICE_INPUT_HIT_RMB_PER_1M,
        price_output_rmb_per_1m: float = DEFAULT_PRICE_OUTPUT_RMB_PER_1M,
    ) -> None:
        self.max_cost_rmb = max(0.0, float(max_cost_rmb))
        self._price_in_miss = float(price_input_miss_rmb_per_1m)
        self._price_in_hit = float(price_input_hit_rmb_per_1m)
        self._price_out = float(price_output_rmb_per_1m)
        self._lock = threading.Lock()
        self._spent_rmb: float = 0.0
        self._tokens_in: int = 0
        self._tokens_out: int = 0
        self._cache_hit_tokens: int = 0
        self._calls: int = 0

    @property
    def spent_rmb(self) -> float:
        with self._lock:
            return round(self._spent_rmb, 6)

    @property
    def remaining_rmb(self) -> float:
        with self._lock:
            return round(max(0.0, self.max_cost_rmb - self._spent_rmb), 6)

    @property
    def is_exceeded(self) -> bool:
        with self._lock:
            return self._spent_rmb >= self.max_cost_rmb - 1e-9

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "max_cost_rmb": self.max_cost_rmb,
                "spent_rmb": round(self._spent_rmb, 6),
                "remaining_rmb": round(max(0.0, self.max_cost_rmb - self._spent_rmb), 6),
                "tokens_in": self._tokens_in,
                "tokens_out": self._tokens_out,
                "prompt_cache_hit_tokens": self._cache_hit_tokens,
                "calls": self._calls,
                "exceeded": self._spent_rmb >= self.max_cost_rmb - 1e-9,
            }

    def check_before_call(self, estimated_next_cost_rmb: float = 0.0) -> None:
        """Raise CostBudgetExceededError before issuing a call if budget is already exhausted or would overshoot."""
        est = max(0.0, float(estimated_next_cost_rmb))
        with self._lock:
            if self._spent_rmb >= self.max_cost_rmb - 1e-9:
                raise CostBudgetExceededError(self._spent_rmb, self.max_cost_rmb)
            if est > 0.0 and (self._spent_rmb + est) > self.max_cost_rmb + 1e-9:
                raise CostBudgetExceededError(self._spent_rmb, self.max_cost_rmb)

    def record_usage(
        self,
        tokens_in: int,
        tokens_out: int,
        prompt_cache_hit_tokens: int = 0,
    ) -> float:
        """Record completed call token usage thread-safely and return updated cumulative RMB spend."""
        t_in = _safe_nonneg_int(tokens_in)
        t_out = _safe_nonneg_int(tokens_out)
        t_hit = min(t_in, _safe_nonneg_int(prompt_cache_hit_tokens))
        delta = estimate_llm_cost_rmb(
            t_in,
            t_out,
            t_hit,
            price_input_miss_rmb_per_1m=self._price_in_miss,
            price_input_hit_rmb_per_1m=self._price_in_hit,
            price_output_rmb_per_1m=self._price_out,
        )
        with self._lock:
            self._tokens_in += t_in
            self._tokens_out += t_out
            self._cache_hit_tokens += t_hit
            self._calls += 1
            self._spent_rmb = round(self._spent_rmb + delta, 6)
            return self._spent_rmb

    def record_cost_rmb(self, delta_rmb: float) -> float:
        """Record external/observed RMB delta (e.g. from persisted turn_metrics when stubbed in tests)."""
        d = max(0.0, float(delta_rmb))
        with self._lock:
            self._spent_rmb = round(self._spent_rmb + d, 6)
            return self._spent_rmb


@dataclass(frozen=True)
class LLMToolCall:
    """单次模型工具调用请求（兼容原生 function calling 与 json_codeact 信封）。"""

    call_id: str
    name: str
    arguments: dict[str, Any]


@dataclass(frozen=True)
class LLMMessageResponse:
    """多轮消息接口统一响应对象（隔离 reasoning_content 并透传 KV Cache 命中遥测）。"""

    content: str
    tool_calls: list[LLMToolCall] = field(default_factory=list)
    reasoning_content: str | None = None
    protocol_used: Literal["native_tools", "json_codeact"] = "native_tools"
    tokens_in: int = 0
    tokens_out: int = 0
    prompt_cache_hit_tokens: int = 0


class _UnsupportedToolsProtocolError(RuntimeError):
    """内部控制异常：服务端不支持原生 OpenAI tools/function_calling，需降级为 json_codeact。"""


_UNSUPPORTED_TOOLS_KEYWORDS = (
    "tool_choice",
    "tool_calls",
    "function_call",
    "function calling",
    "function-calling",
    "tools",
    "tool use",
    "does not support",
    "not supported",
    "unsupported",
    "unrecognized request argument",
)

_TEMPERATURE_ONLY_KEYWORDS = (
    "temperature",
)

_REASONING_UNSUPPORTED_SAMPLING_PARAMS: tuple[str, ...] = (
    "temperature",
    "top_p",
    "presence_penalty",
    "frequency_penalty",
)

_REASONING_PROTOCOL_ERROR_KEYWORDS: tuple[str, ...] = (
    "reasoning_content",
    "reasoning content",
    "missing reasoning",
)


def _safe_nonneg_int(val: Any) -> int:
    try:
        return max(0, int(val or 0))
    except (TypeError, ValueError):
        return 0


def _get_field(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    if obj is not None:
        return getattr(obj, key, default)
    return default


def _extract_usage_details(body: Any) -> tuple[int, int, int]:
    """从 OpenAI / DeepSeek 兼容响应体提取 `(prompt_tokens, completion_tokens, prompt_cache_hit_tokens)`。"""
    if not isinstance(body, dict):
        return 0, 0, 0
    usage = body.get("usage")
    if usage is None:
        return 0, 0, 0

    raw_in = _get_field(usage, "prompt_tokens")
    if raw_in is None:
        raw_in = _get_field(usage, "input_tokens", 0)
    raw_out = _get_field(usage, "completion_tokens")
    if raw_out is None:
        raw_out = _get_field(usage, "output_tokens", 0)

    # 兼容 DeepSeek (`usage.prompt_cache_hit_tokens`) 与 OpenAI (`usage.prompt_tokens_details.cached_tokens`)
    raw_cache_hit = _get_field(usage, "prompt_cache_hit_tokens")
    if raw_cache_hit is None:
        prompt_details = _get_field(usage, "prompt_tokens_details")
        if prompt_details is not None:
            raw_cache_hit = _get_field(prompt_details, "cached_tokens")
    if raw_cache_hit is None:
        raw_cache_hit = _get_field(usage, "cache_read_input_tokens")
    if raw_cache_hit is None:
        input_details = _get_field(usage, "input_tokens_details")
        if input_details is not None:
            raw_cache_hit = _get_field(input_details, "cached_tokens")

    return (
        _safe_nonneg_int(raw_in),
        _safe_nonneg_int(raw_out),
        _safe_nonneg_int(raw_cache_hit),
    )


def _extract_usage_tokens(body: Any) -> tuple[int, int]:
    """从 OpenAI 兼容响应体安全提取 `(prompt_tokens, completion_tokens)`，缺失或异常格式时优雅回退 0。"""
    tokens_in, tokens_out, _ = _extract_usage_details(body)
    return tokens_in, tokens_out


def _record_usage_safe(
    tokens_in: int,
    tokens_out: int,
    prompt_cache_hit_tokens: int = 0,
) -> None:
    """安全上报 Token 与 KV Cache 命中统计，兼容旧版 2 参与新版带 `prompt_cache_hit_tokens` 的签名。"""
    accepts_cache = False
    try:
        sig = inspect.signature(record_llm_call_usage)
        params = sig.parameters
        accepts_cache = "prompt_cache_hit_tokens" in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    except (TypeError, ValueError):
        accepts_cache = False

    if accepts_cache:
        record_llm_call_usage(
            tokens_in,
            tokens_out,
            prompt_cache_hit_tokens=prompt_cache_hit_tokens,
        )
    else:
        record_llm_call_usage(tokens_in, tokens_out)


def _check_cancelled() -> None:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()


def _sleep_with_cancel(seconds: float) -> None:
    if seconds <= 0:
        _check_cancelled()
        return
    tok = get_active_cancel_token()
    if tok is None:
        time.sleep(seconds)
        return
    tok.check()
    deadline = time.monotonic() + seconds
    while True:
        tok.check()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(0.05, remaining))
    tok.check()


def _is_reasoner_model(model_name: str) -> bool:
    return is_reasoning_model(model_name)


def _strip_reasoning_unsupported_params(payload: dict[str, Any]) -> None:
    """Remove sampling parameters rejected by reasoning models (temperature, top_p, penalties)."""
    for key in _REASONING_UNSUPPORTED_SAMPLING_PARAMS:
        payload.pop(key, None)


def _build_llm_ssl_context(ca_bundle: str | None) -> ssl.SSLContext:
    """使用 ssl.create_default_context 构建发往企业内网 LLM 的 SSLContext。

    支持：
    - 留空：使用系统默认信任库 `ssl.create_default_context()`；
    - PEM/CRT 文件路径：`ssl.create_default_context(cafile=...)`；
    - 证书目录路径：`ssl.create_default_context(capath=...)`。
    """
    raw = (ca_bundle or "").strip()
    if not raw:
        return ssl.create_default_context()
    ca_path = Path(raw).expanduser()
    if not ca_path.exists():
        raise FileNotFoundError(f"LLM_CA_BUNDLE 指定的企业根证书路径不存在: {ca_path}")
    if ca_path.is_dir():
        return ssl.create_default_context(capath=str(ca_path))
    return ssl.create_default_context(cafile=str(ca_path))


def _http_error_status_code(exc: httpx.HTTPStatusError | urllib.error.HTTPError) -> int:
    if isinstance(exc, httpx.HTTPStatusError):
        return int(exc.response.status_code)
    return int(getattr(exc, "code", 0) or 0)


def _http_error_reason(exc: httpx.HTTPStatusError | urllib.error.HTTPError) -> str:
    if isinstance(exc, httpx.HTTPStatusError):
        return str(getattr(exc.response, "reason_phrase", "") or "")
    return str(getattr(exc, "reason", "") or "")


def _read_http_error_body(exc: httpx.HTTPStatusError | urllib.error.HTTPError) -> str:
    if isinstance(exc, httpx.HTTPStatusError):
        try:
            return str(exc.response.text or "")
        except Exception:
            try:
                return exc.response.content.decode("utf-8", errors="replace")
            except Exception:
                return ""
    try:
        raw = exc.read()
        if isinstance(raw, bytes):
            return raw.decode("utf-8", errors="replace")
        if isinstance(raw, str):
            return raw
    except Exception:
        pass
    return ""


def _is_temperature_only_error(err_text: str) -> bool:
    low = (err_text or "").lower()
    if not any(k in low for k in _TEMPERATURE_ONLY_KEYWORDS):
        return False
    return not any(k in low for k in ("tool", "function_call", "function calling"))


def _is_reasoning_protocol_error(err_text: str) -> bool:
    """Return True if an HTTP 400/422 error is caused by reasoning_content protocol rules rather than unsupported tools."""
    low = (err_text or "").lower()
    return any(k in low for k in _REASONING_PROTOCOL_ERROR_KEYWORDS)


def _is_unsupported_tools_http_error(
    exc: httpx.HTTPStatusError | urllib.error.HTTPError,
    err_body: str,
    *,
    has_tools: bool,
) -> bool:
    if not has_tools:
        return False
    status_code = _http_error_status_code(exc)
    combined = f"{_http_error_reason(exc)} {err_body}".lower()
    # OPT-08 / Gate D: NEVER misclassify reasoning_content protocol errors (e.g. HTTP 400
    # "Missing reasoning_content field in the assistant message") as unsupported native tools!
    if _is_reasoning_protocol_error(combined):
        return False
    if status_code in (400, 422):
        if _is_temperature_only_error(combined):
            return False
        return True
    if status_code == 501:
        return True
    if any(k in combined for k in _UNSUPPORTED_TOOLS_KEYWORDS):
        if any(k in combined for k in ("tool", "function_call", "function calling", "function-calling")):
            return True
    return False


def _is_unsupported_tools_gateway_body(body: Any, *, has_tools: bool) -> bool:
    if not has_tools or not isinstance(body, dict) or "choices" in body:
        return False
    err = body.get("error")
    if err is None:
        return False
    if isinstance(err, dict):
        text = json.dumps(err, ensure_ascii=False).lower()
        if _is_reasoning_protocol_error(text):
            return False
        code = err.get("code")
        if code in (400, 422, 501, "400", "422", "501"):
            msg = str(err.get("message", ""))
            if not _is_temperature_only_error(msg):
                return True
    else:
        text = str(err).lower()
        if _is_reasoning_protocol_error(text):
            return False
    return any(k in text for k in ("tool", "function_call", "function calling", "function-calling")) and any(
        k in text for k in ("unsupported", "not supported", "does not support", "invalid", "unknown", "unrecognized")
    )


def _coerce_arguments_dict(raw_args: Any) -> dict[str, Any]:
    """将工具调用参数安全归一化为 dict（支持 dict、JSON 字符串、双重转义 JSON、带代码块 JSON）。"""
    if isinstance(raw_args, dict):
        return copy.deepcopy(raw_args)
    if raw_args is None:
        return {}
    if isinstance(raw_args, str):
        s = raw_args.strip()
        if not s:
            return {}
        try:
            parsed = json.loads(s)
            if isinstance(parsed, dict):
                return parsed
            if isinstance(parsed, str):
                inner = json.loads(parsed)
                if isinstance(inner, dict):
                    return inner
        except (ValueError, TypeError):
            pass
        try:
            return _extract_json_dict(s)
        except (ValueError, TypeError):
            return {}
    return {}


def _normalize_tool_call_for_outbound(tc: Any, idx: int) -> dict[str, Any]:
    """将历史 assistant 消息中的 tool_calls 归一化为 OpenAI 标准 JSON-string arguments 结构（不修改原对象）。"""
    if isinstance(tc, LLMToolCall):
        return {
            "id": tc.call_id or f"call_syn_{idx + 1}",
            "type": "function",
            "function": {
                "name": tc.name,
                "arguments": json.dumps(tc.arguments, ensure_ascii=False),
            },
        }
    if not isinstance(tc, dict):
        return {}
    out = copy.deepcopy(tc)
    func = out.get("function")
    if isinstance(func, dict):
        args = func.get("arguments")
        if isinstance(args, dict):
            func["arguments"] = json.dumps(args, ensure_ascii=False)
        elif args is None:
            func["arguments"] = "{}"
    if not out.get("id"):
        out["id"] = f"call_syn_{idx + 1}"
    if not out.get("type"):
        out["type"] = "function"
    return out


def strip_reasoning_content_from_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return a copy of `messages` with `reasoning_content` stripped from every message (0 B checkpoint residual)."""
    cleaned: list[dict[str, Any]] = []
    for msg in messages or []:
        if not isinstance(msg, dict):
            continue
        cleaned.append({k: copy.deepcopy(v) for k, v in msg.items() if k != "reasoning_content"})
    return cleaned


def _sanitize_messages_native(
    messages: list[dict[str, Any]],
    *,
    preserve_intra_turn_reasoning: bool = False,
) -> list[dict[str, Any]]:
    """为 native_tools 模式深拷贝并清洗消息，绝不修改调用方输入。

    - `preserve_intra_turn_reasoning=False`：剥离全部 `reasoning_content`（非推理模型保持零额外字段）。
    - `preserve_intra_turn_reasoning=True`（OPT-08 / Gate D）：
      以消息列表中最后一条 `role == "user"` 消息为分界线（含首轮提问或 Critic Gate 回环整改消息）：
      * 分界线之后带有 `tool_calls` 的 `assistant` 消息原样保留非空字符串 `reasoning_content`；
      * 分界线之前（及分界线本身）的所有历史消息剥离 `reasoning_content`。
    """
    last_user_idx = -1
    if preserve_intra_turn_reasoning:
        for idx, msg in enumerate(messages):
            if isinstance(msg, dict) and msg.get("role") == "user":
                last_user_idx = idx

    cleaned: list[dict[str, Any]] = []
    for idx, msg in enumerate(messages):
        if not isinstance(msg, dict):
            continue
        item = {k: copy.deepcopy(v) for k, v in msg.items() if k != "reasoning_content"}
        normalized_tcs: list[dict[str, Any]] = []
        if "tool_calls" in item and isinstance(item["tool_calls"], list):
            normalized_tcs = [
                norm
                for tc_idx, tc in enumerate(item["tool_calls"])
                if (norm := _normalize_tool_call_for_outbound(tc, tc_idx))
            ]
            if normalized_tcs:
                item["tool_calls"] = normalized_tcs
            else:
                item.pop("tool_calls", None)

        if (
            preserve_intra_turn_reasoning
            and idx > last_user_idx
            and msg.get("role") == "assistant"
            and bool(normalized_tcs)
        ):
            raw_rc = msg.get("reasoning_content")
            if isinstance(raw_rc, str) and raw_rc != "":
                item["reasoning_content"] = raw_rc

        cleaned.append(item)
    return cleaned


def _compact_tool_specs(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    specs: list[dict[str, Any]] = []
    for tool in tools:
        if not isinstance(tool, dict):
            continue
        fn = tool.get("function") if isinstance(tool.get("function"), dict) else tool
        name = str(fn.get("name") or "").strip()
        if not name:
            continue
        spec: dict[str, Any] = {"name": name}
        desc = fn.get("description")
        if desc:
            spec["description"] = str(desc)
        params = fn.get("parameters")
        if isinstance(params, dict):
            spec["parameters"] = params
        specs.append(spec)
    return specs


def _build_json_codeact_instruction(tools: list[dict[str, Any]]) -> str:
    compact_tools = json.dumps(_compact_tool_specs(tools), ensure_ascii=False, separators=(",", ":"))
    return (
        "[TOOL_PROTOCOL: JSON_CODEACT]\n"
        "Native tool_calls are disabled. Respond with ONLY a single valid JSON object "
        "(no markdown fences, no extra prose) using ONE of the two envelopes:\n"
        '1) Call tools: {"thought": "...", "tool_calls": [{"name": "...", "arguments": {...}}]}\n'
        '2) Final answer: {"final_text": "..."}\n'
        f"Available tools: {compact_tools}"
    )


def _format_assistant_tool_calls_as_codeact(content: str, raw_tool_calls: list[Any]) -> str:
    calls_payload: list[dict[str, Any]] = []
    for tc in raw_tool_calls:
        if isinstance(tc, LLMToolCall):
            calls_payload.append({"name": tc.name, "arguments": copy.deepcopy(tc.arguments)})
        elif isinstance(tc, dict):
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else tc
            name = str(fn.get("name") or "").strip()
            if not name:
                continue
            args = _coerce_arguments_dict(fn.get("arguments"))
            calls_payload.append({"name": name, "arguments": args})
    envelope: dict[str, Any] = {"thought": content or "", "tool_calls": calls_payload}
    return json.dumps(envelope, ensure_ascii=False)


def _sanitize_messages_json_codeact(
    messages: list[dict[str, Any]],
    *,
    tools: list[dict[str, Any]] | None,
    merge_consecutive_user: bool = False,
) -> list[dict[str, Any]]:
    """为 json_codeact 模式构造出站消息：

    - 绝对保持 `messages[0]` 系统前缀逐字节不变以锁定 KV Cache；
    - 剥离全部 `reasoning_content`；
    - 将历史 `assistant.tool_calls` 与 `role="tool"` 转为纯文本对话消息，避免不兼容网关再次返回 400；
    - 在尾部非前缀槽位追加紧凑 JSON_CODEACT 协议指令。
    """
    cleaned: list[dict[str, Any]] = []
    idx = 0
    total = len(messages)
    while idx < total:
        msg = messages[idx]
        if not isinstance(msg, dict):
            idx += 1
            continue
        role = str(msg.get("role") or "user")
        if idx == 0 and role == "system":
            # 逐字节保留 messages[0] 系统前缀（仅剥离可能误带的 reasoning_content）
            first_msg = {k: copy.deepcopy(v) for k, v in msg.items() if k != "reasoning_content"}
            cleaned.append(first_msg)
            idx += 1
            continue

        if role == "tool":
            # 合并相邻的并行 tool 返回为一个结构化 user 文本块
            tool_blocks: list[str] = []
            while idx < total and isinstance(messages[idx], dict) and messages[idx].get("role") == "tool":
                tmsg = messages[idx]
                tname = str(tmsg.get("name") or "tool")
                tcall_id = str(tmsg.get("tool_call_id") or "")
                tcontent = tmsg.get("content")
                tcontent_str = "" if tcontent is None else (tcontent if isinstance(tcontent, str) else json.dumps(tcontent, ensure_ascii=False))
                header = f"[TOOL_RESULT name={tname}" + (f" call_id={tcall_id}]" if tcall_id else "]")
                tool_blocks.append(f"{header}\n{tcontent_str}")
                idx += 1
            merged_block = "\n\n".join(tool_blocks)
            if merge_consecutive_user and cleaned and cleaned[-1].get("role") == "user":
                prev = str(cleaned[-1].get("content") or "")
                cleaned[-1]["content"] = f"{prev}\n\n{merged_block}" if prev else merged_block
            else:
                cleaned.append({"role": "user", "content": merged_block})
            continue

        if role == "assistant":
            raw_content = msg.get("content")
            content_str = "" if raw_content is None else str(raw_content)
            raw_tcs = msg.get("tool_calls")
            if isinstance(raw_tcs, list) and raw_tcs:
                content_str = _format_assistant_tool_calls_as_codeact(content_str, raw_tcs)
            cleaned.append({"role": "assistant", "content": content_str})
            idx += 1
            continue

        # 其他角色（user / 非首条 system）：剥离 reasoning_content / tool_calls 等非通用键
        item = {
            k: copy.deepcopy(v)
            for k, v in msg.items()
            if k not in ("reasoning_content", "tool_calls", "tool_call_id")
        }
        if merge_consecutive_user and item.get("role") == "user" and cleaned and cleaned[-1].get("role") == "user":
            prev = str(cleaned[-1].get("content") or "")
            cur = str(item.get("content") or "")
            cleaned[-1]["content"] = f"{prev}\n\n{cur}" if prev else cur
        else:
            cleaned.append(item)
        idx += 1

    if tools:
        instruction = _build_json_codeact_instruction(tools)
        if merge_consecutive_user and cleaned and cleaned[-1].get("role") == "user":
            prev = str(cleaned[-1].get("content") or "")
            cleaned[-1]["content"] = f"{prev}\n\n{instruction}" if prev else instruction
        else:
            cleaned.append({"role": "user", "content": instruction})

    return cleaned


def _parse_native_tool_calls(message: dict[str, Any]) -> list[LLMToolCall]:
    raw_calls = message.get("tool_calls")
    parsed: list[LLMToolCall] = []

    if isinstance(raw_calls, list) and raw_calls:
        for idx, tc in enumerate(raw_calls):
            if not isinstance(tc, dict):
                continue
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else tc
            name = str(fn.get("name") or "").strip()
            if not name:
                continue
            raw_id = str(tc.get("id") or tc.get("call_id") or "").strip()
            call_id = raw_id or f"call_syn_{idx + 1}_{uuid.uuid4().hex[:8]}"
            args = _coerce_arguments_dict(fn.get("arguments"))
            parsed.append(LLMToolCall(call_id=call_id, name=name, arguments=args))
        return parsed

    # 兼容旧版 OpenAI function_call 字段
    legacy_fc = message.get("function_call")
    if isinstance(legacy_fc, dict):
        name = str(legacy_fc.get("name") or "").strip()
        if name:
            args = _coerce_arguments_dict(legacy_fc.get("arguments"))
            parsed.append(
                LLMToolCall(
                    call_id=f"call_syn_1_{uuid.uuid4().hex[:8]}",
                    name=name,
                    arguments=args,
                )
            )
    return parsed


def _parse_json_codeact_response(
    raw_content: str,
    message: dict[str, Any],
) -> tuple[str, list[LLMToolCall], bool]:
    """解析 json_codeact 响应，返回 `(content, tool_calls, is_broken_tool_envelope)`。"""
    # 若服务端在 json_codeact 下意外仍返回了原生 tool_calls，优先无损兼容
    native_fallback = _parse_native_tool_calls(message)
    if native_fallback and not (raw_content or "").strip():
        return "", native_fallback, False

    s = (raw_content or "").strip()
    if not s:
        return "", native_fallback, False

    try:
        obj = _extract_json_dict(s)
    except (ValueError, TypeError):
        # 区分「截断/损坏的工具调用 JSON 信封」与「普通纯文本最终答复」
        looks_like_broken_envelope = '"tool_calls"' in s or '"tool_call"' in s
        return s, native_fallback, looks_like_broken_envelope

    tool_calls: list[LLMToolCall] = []
    raw_list = obj.get("tool_calls")
    if not isinstance(raw_list, list) and isinstance(obj.get("tool_call"), dict):
        raw_list = [obj["tool_call"]]

    if isinstance(raw_list, list):
        for idx, tc in enumerate(raw_list):
            if not isinstance(tc, dict):
                continue
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else tc
            name = str(fn.get("name") or fn.get("tool") or "").strip()
            if not name:
                continue
            raw_id = str(tc.get("call_id") or tc.get("id") or "").strip()
            call_id = raw_id or f"codeact_{idx + 1}_{uuid.uuid4().hex[:8]}"
            raw_args = fn.get("arguments")
            if raw_args is None and "args" in fn:
                raw_args = fn.get("args")
            args = _coerce_arguments_dict(raw_args)
            tool_calls.append(LLMToolCall(call_id=call_id, name=name, arguments=args))

    if not tool_calls and native_fallback:
        tool_calls = native_fallback

    if obj.get("final_text") is not None:
        content = str(obj["final_text"])
    elif obj.get("content") is not None:
        content = str(obj["content"])
    elif obj.get("thought") is not None:
        content = str(obj["thought"])
    elif tool_calls:
        content = ""
    else:
        content = s

    return content, tool_calls, False


class InternalLLMClient:
    """零重依赖 OpenAI 兼容 HTTP 客户端；未配置 API Key 时自动工作于离线确定性模式。"""

    def __init__(
        self,
        settings: AppSettings,
        *,
        cost_guard: CostBudgetGuard | None = None,
    ) -> None:
        self.settings = settings
        self._preferred_protocol: Literal["native_tools", "json_codeact"] = "native_tools"
        self.cost_guard: CostBudgetGuard | None = cost_guard

    def set_cost_guard(self, cost_guard: CostBudgetGuard | None) -> None:
        """Attach or detach a thread-safe CostBudgetGuard on this client instance."""
        self.cost_guard = cost_guard

    def _check_cost_budget(self) -> None:
        guard = getattr(self, "cost_guard", None)
        if guard is not None:
            guard.check_before_call()

    def _record_cost_usage(self, tokens_in: int, tokens_out: int, cache_hit: int = 0) -> None:
        guard = getattr(self, "cost_guard", None)
        if guard is not None:
            guard.record_usage(tokens_in, tokens_out, prompt_cache_hit_tokens=cache_hit)

    @property
    def is_live(self) -> bool:
        return bool(self.settings.llm_base_url and self.settings.llm_api_key)

    def _endpoint_and_headers(self) -> tuple[str, dict[str, str]]:
        url = self.settings.llm_base_url.rstrip("/") + "/chat/completions"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.settings.llm_api_key}",
        }
        return url, headers

    def _create_http_client(self, *, timeout_s: float) -> httpx.Client:
        """构建发往内网 LLM 的 httpx.Client：显式绑定 SSLContext 且强制 trust_env=False 禁用系统代理。"""
        ssl_ctx = _build_llm_ssl_context(self.settings.llm_ca_bundle)
        return httpx.Client(
            verify=ssl_ctx,
            trust_env=False,
            timeout=timeout_s,
        )

    def _post_json(
        self,
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        *,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        _check_cancelled()
        self._check_cost_budget()
        eff_timeout = float(timeout_s) if (timeout_s is not None and timeout_s > 0) else float(self.settings.llm_timeout_s)
        body_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        with self._create_http_client(timeout_s=eff_timeout) as client:
            resp = client.post(url, headers=headers, content=body_bytes)
            resp.raise_for_status()
            return resp.json()

    def _invoke_post_json(
        self,
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        *,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        """Invoke `self._post_json`, passing `timeout_s` only if supported (keeps 3-arg test stubs compatible)."""
        self._check_cost_budget()
        if timeout_s is None:
            return self._post_json(url, headers, payload)
        accepts_timeout = False
        try:
            sig = inspect.signature(self._post_json)
            params = sig.parameters
            accepts_timeout = "timeout_s" in params or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
            )
        except (TypeError, ValueError):
            accepts_timeout = False
        if accepts_timeout:
            return self._post_json(url, headers, payload, timeout_s=timeout_s)
        return self._post_json(url, headers, payload)

    def chat_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        temperature: float = 0.0,
        max_retries: int = 2,
        model: str | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any] | None:
        """调用内网 OpenAI 兼容 `/chat/completions` 接口并强制解析 JSON，支持自动重试与降级。"""
        if not self.is_live:
            return None

        url, headers = self._endpoint_and_headers()
        eff_model = (model or "").strip() or self.settings.llm_model
        is_reasoner = is_reasoning_model(eff_model)
        eff_timeout = (
            float(timeout_s)
            if (timeout_s is not None and timeout_s > 0)
            else (float(self.settings.llm_reasoning_timeout_s) if is_reasoner else None)
        )
        payload: dict[str, Any] = {
            "model": eff_model,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        if not is_reasoner:
            payload["temperature"] = temperature
        else:
            _strip_reasoning_unsupported_params(payload)

        last_err: Exception | None = None
        for attempt in range(max_retries + 1):
            _check_cancelled()
            self._check_cost_budget()
            try:
                body = self._invoke_post_json(url, headers, payload, timeout_s=eff_timeout)
                tokens_in, tokens_out, cache_hit = _extract_usage_details(body)
                _record_usage_safe(tokens_in, tokens_out, cache_hit)
                self._record_cost_usage(tokens_in, tokens_out, cache_hit)
                content = body["choices"][0]["message"]["content"]
                return _extract_json_dict(content)
            except (OperationCancelledError, CostBudgetExceededError, FileNotFoundError):
                raise
            except Exception as exc:
                last_err = exc
                # 某些内网兼容接口不支持 response_format，第 1 次失败后移除并回退纯提示 JSON
                if attempt == 0 and "response_format" in payload:
                    payload.pop("response_format", None)
                if attempt < max_retries:
                    _sleep_with_cancel(min(2.0, 0.4 * (attempt + 1)))

        raise RuntimeError(f"内网模型 API 调用失败: {last_err}")

    def chat_messages(
        self,
        messages: list[dict[str, Any]],
        *,
        tools: list[dict[str, Any]] | None = None,
        temperature: float = 0.0,
        top_p: float | None = None,
        presence_penalty: float | None = None,
        frequency_penalty: float | None = None,
        max_tokens: int | None = None,
        protocol: Literal["auto", "native_tools", "json_codeact"] = "auto",
        max_retries: int = 2,
        model: str | None = None,
        timeout_s: float | None = None,
        preserve_intra_turn_reasoning: bool | None = None,
    ) -> LLMMessageResponse | None:
        """多轮消息与双协议工具调用接口：支持 native_tools -> json_codeact 粘性降级、reasoner 轮内 CoT 保活与 KV Cache 遥测。"""
        if not self.is_live:
            return None

        if protocol not in ("auto", "native_tools", "json_codeact"):
            raise ValueError(f"Unsupported protocol: {protocol!r}")

        eff_model = (model or "").strip() or self.settings.llm_model
        is_reasoner = is_reasoning_model(eff_model)
        eff_timeout = (
            float(timeout_s)
            if (timeout_s is not None and timeout_s > 0)
            else (float(self.settings.llm_reasoning_timeout_s) if is_reasoner else None)
        )
        eff_preserve = is_reasoner if preserve_intra_turn_reasoning is None else bool(preserve_intra_turn_reasoning)

        preferred = getattr(self, "_preferred_protocol", "native_tools")
        if protocol == "auto":
            active_protocol: Literal["native_tools", "json_codeact"] = (
                "json_codeact" if preferred == "json_codeact" else "native_tools"
            )
        else:
            active_protocol = protocol

        if active_protocol == "native_tools":
            try:
                return self._call_messages_native(
                    messages,
                    tools=tools,
                    temperature=temperature,
                    top_p=top_p,
                    presence_penalty=presence_penalty,
                    frequency_penalty=frequency_penalty,
                    max_tokens=max_tokens,
                    allow_downgrade=(protocol == "auto"),
                    max_retries=max_retries,
                    model=eff_model,
                    timeout_s=eff_timeout,
                    preserve_intra_turn_reasoning=eff_preserve,
                )
            except _UnsupportedToolsProtocolError:
                self._preferred_protocol = "json_codeact"
                # 同一调用内无缝切换至 json_codeact 重试（不浪费原协议重试退避）
                return self._call_messages_json_codeact(
                    messages,
                    tools=tools,
                    temperature=temperature,
                    top_p=top_p,
                    presence_penalty=presence_penalty,
                    frequency_penalty=frequency_penalty,
                    max_tokens=max_tokens,
                    max_retries=max_retries,
                    model=eff_model,
                    timeout_s=eff_timeout,
                )

        return self._call_messages_json_codeact(
            messages,
            tools=tools,
            temperature=temperature,
            top_p=top_p,
            presence_penalty=presence_penalty,
            frequency_penalty=frequency_penalty,
            max_tokens=max_tokens,
            max_retries=max_retries,
            model=eff_model,
            timeout_s=eff_timeout,
        )

    def _call_messages_native(
        self,
        messages: list[dict[str, Any]],
        *,
        tools: list[dict[str, Any]] | None,
        temperature: float,
        max_tokens: int | None,
        allow_downgrade: bool,
        max_retries: int,
        model: str | None = None,
        timeout_s: float | None = None,
        preserve_intra_turn_reasoning: bool = False,
        top_p: float | None = None,
        presence_penalty: float | None = None,
        frequency_penalty: float | None = None,
    ) -> LLMMessageResponse:
        url, headers = self._endpoint_and_headers()
        has_tools = bool(tools)
        eff_model = (model or "").strip() or self.settings.llm_model
        is_reasoner = is_reasoning_model(eff_model)
        outbound_messages = _sanitize_messages_native(
            messages,
            preserve_intra_turn_reasoning=preserve_intra_turn_reasoning,
        )
        payload: dict[str, Any] = {
            "model": eff_model,
            "messages": outbound_messages,
        }
        if not is_reasoner:
            payload["temperature"] = temperature
            if top_p is not None:
                payload["top_p"] = top_p
            if presence_penalty is not None:
                payload["presence_penalty"] = presence_penalty
            if frequency_penalty is not None:
                payload["frequency_penalty"] = frequency_penalty
        else:
            _strip_reasoning_unsupported_params(payload)
        if max_tokens is not None:
            payload["max_tokens"] = int(max_tokens)
        if has_tools:
            payload["tools"] = copy.deepcopy(tools)
            payload["tool_choice"] = "auto"

        last_err: Exception | None = None
        for attempt in range(max_retries + 1):
            _check_cancelled()
            self._check_cost_budget()
            try:
                body = self._invoke_post_json(url, headers, payload, timeout_s=timeout_s)
                if allow_downgrade and _is_unsupported_tools_gateway_body(body, has_tools=has_tools):
                    raise _UnsupportedToolsProtocolError(f"Gateway returned tools unsupported payload: {body.get('error')}")
                if not isinstance(body, dict) or not body.get("choices"):
                    raise ValueError(f"Invalid LLM response body: missing choices ({body!r})")

                tokens_in, tokens_out, cache_hit = _extract_usage_details(body)
                _record_usage_safe(tokens_in, tokens_out, cache_hit)
                self._record_cost_usage(tokens_in, tokens_out, cache_hit)

                choice0 = body["choices"][0]
                msg = choice0.get("message") if isinstance(choice0, dict) else {}
                if not isinstance(msg, dict):
                    msg = {}

                raw_content = msg.get("content")
                content = "" if raw_content is None else (raw_content if isinstance(raw_content, str) else str(raw_content))
                raw_rc = msg.get("reasoning_content")
                reasoning_content = raw_rc if isinstance(raw_rc, str) and raw_rc != "" else None
                tool_calls = _parse_native_tool_calls(msg)

                return LLMMessageResponse(
                    content=content,
                    tool_calls=tool_calls,
                    reasoning_content=reasoning_content,
                    protocol_used="native_tools",
                    tokens_in=tokens_in,
                    tokens_out=tokens_out,
                    prompt_cache_hit_tokens=cache_hit,
                )
            except (OperationCancelledError, CostBudgetExceededError, _UnsupportedToolsProtocolError, FileNotFoundError):
                raise
            except (httpx.HTTPStatusError, urllib.error.HTTPError) as exc:
                status_code = _http_error_status_code(exc)
                err_body = _read_http_error_body(exc)
                if allow_downgrade and _is_unsupported_tools_http_error(exc, err_body, has_tools=has_tools):
                    raise _UnsupportedToolsProtocolError(f"HTTP {status_code}: {err_body or _http_error_reason(exc)}") from exc
                if status_code in (400, 422) and "temperature" in payload and _is_temperature_only_error(err_body):
                    _strip_reasoning_unsupported_params(payload)
                last_err = exc
                if attempt < max_retries:
                    _sleep_with_cancel(min(2.0, 0.4 * (attempt + 1)))
            except Exception as exc:
                last_err = exc
                if attempt < max_retries:
                    _sleep_with_cancel(min(2.0, 0.4 * (attempt + 1)))

        raise RuntimeError(f"内网模型 API (native_tools) 调用失败: {last_err}")

    def _call_messages_json_codeact(
        self,
        messages: list[dict[str, Any]],
        *,
        tools: list[dict[str, Any]] | None,
        temperature: float,
        max_tokens: int | None,
        max_retries: int,
        model: str | None = None,
        timeout_s: float | None = None,
        top_p: float | None = None,
        presence_penalty: float | None = None,
        frequency_penalty: float | None = None,
    ) -> LLMMessageResponse:
        url, headers = self._endpoint_and_headers()
        eff_model = (model or "").strip() or self.settings.llm_model
        is_reasoner = is_reasoning_model(eff_model)
        outbound_messages = _sanitize_messages_json_codeact(
            messages,
            tools=tools,
            merge_consecutive_user=is_reasoner,
        )
        payload: dict[str, Any] = {
            "model": eff_model,
            "messages": outbound_messages,
        }
        if not is_reasoner:
            payload["temperature"] = temperature
            if top_p is not None:
                payload["top_p"] = top_p
            if presence_penalty is not None:
                payload["presence_penalty"] = presence_penalty
            if frequency_penalty is not None:
                payload["frequency_penalty"] = frequency_penalty
        else:
            _strip_reasoning_unsupported_params(payload)
        if max_tokens is not None:
            payload["max_tokens"] = int(max_tokens)

        last_err: Exception | None = None
        for attempt in range(max_retries + 1):
            _check_cancelled()
            self._check_cost_budget()
            try:
                body = self._invoke_post_json(url, headers, payload, timeout_s=timeout_s)
                if not isinstance(body, dict) or not body.get("choices"):
                    raise ValueError(f"Invalid LLM response body: missing choices ({body!r})")

                tokens_in, tokens_out, cache_hit = _extract_usage_details(body)
                _record_usage_safe(tokens_in, tokens_out, cache_hit)
                self._record_cost_usage(tokens_in, tokens_out, cache_hit)

                choice0 = body["choices"][0]
                msg = choice0.get("message") if isinstance(choice0, dict) else {}
                if not isinstance(msg, dict):
                    msg = {}

                raw_content = msg.get("content")
                raw_content_str = "" if raw_content is None else (raw_content if isinstance(raw_content, str) else str(raw_content))
                raw_rc = msg.get("reasoning_content")
                reasoning_content = raw_rc if isinstance(raw_rc, str) and raw_rc != "" else None

                content, tool_calls, is_broken_envelope = _parse_json_codeact_response(raw_content_str, msg)
                if is_broken_envelope and attempt < max_retries:
                    last_err = ValueError("json_codeact returned malformed tool_calls JSON envelope")
                    _sleep_with_cancel(min(2.0, 0.4 * (attempt + 1)))
                    continue

                return LLMMessageResponse(
                    content=content,
                    tool_calls=tool_calls,
                    reasoning_content=reasoning_content,
                    protocol_used="json_codeact",
                    tokens_in=tokens_in,
                    tokens_out=tokens_out,
                    prompt_cache_hit_tokens=cache_hit,
                )
            except (OperationCancelledError, CostBudgetExceededError, FileNotFoundError):
                raise
            except (httpx.HTTPStatusError, urllib.error.HTTPError) as exc:
                status_code = _http_error_status_code(exc)
                err_body = _read_http_error_body(exc)
                if status_code in (400, 422) and "temperature" in payload and _is_temperature_only_error(err_body):
                    _strip_reasoning_unsupported_params(payload)
                last_err = exc
                if attempt < max_retries:
                    _sleep_with_cancel(min(2.0, 0.4 * (attempt + 1)))
            except Exception as exc:
                last_err = exc
                if attempt < max_retries:
                    _sleep_with_cancel(min(2.0, 0.4 * (attempt + 1)))

        raise RuntimeError(f"内网模型 API (json_codeact) 调用失败: {last_err}")


def _scan_first_json_object(text: str) -> dict[str, Any] | None:
    decoder = json.JSONDecoder()
    pos = 0
    while True:
        idx = text.find("{", pos)
        if idx < 0:
            return None
        try:
            obj, _ = decoder.raw_decode(text, idx)
            if isinstance(obj, dict):
                return obj
        except ValueError:
            pass
        pos = idx + 1


def _extract_json_dict(text: str) -> dict[str, Any]:
    s = (text or "").strip()
    if not s:
        raise json.JSONDecodeError("Empty JSON response", s, 0)

    # 1. 快速路径：整体即为合法 JSON 对象
    try:
        direct = json.loads(s)
        if isinstance(direct, dict):
            return direct
    except ValueError:
        pass

    # 2. Markdown 代码块提取（兼容 ```json ... ``` 与 ``` ... ```）
    for m in re.finditer(r"```(?:json)?\s*(.*?)\s*```", s, flags=re.DOTALL | re.IGNORECASE):
        block = m.group(1).strip()
        if not block:
            continue
        try:
            parsed = json.loads(block)
            if isinstance(parsed, dict):
                return parsed
        except ValueError:
            recovered = _scan_first_json_object(block)
            if recovered is not None:
                return recovered

    # 3. 容错扫描文本中首个平衡 JSON 对象
    recovered = _scan_first_json_object(s)
    if recovered is not None:
        return recovered

    raise json.JSONDecodeError("No valid JSON object found in model output", s, 0)

