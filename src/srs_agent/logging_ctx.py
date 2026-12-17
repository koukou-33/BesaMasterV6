"""全链路关联日志与结构化安全脱敏写入器（v6.1）

修复与增强：
1. 基于 contextvars 的统一关联头（trace_id / session_id / turn_id / dataset_ids / node_name / step_no）；
2. 四类结构化 JSONL 日志分流：etl.jsonl / agent_trace.jsonl / tool_exec.jsonl / feedback.jsonl；
3. [v6.1 Bug 修复] 在 JSON 序列化之前对字典键名与字符串值递归脱敏，彻底避免对序列化后 JSON 文本跑正则破坏转义引号（`\"`）导致非法 JSON 行，并修复 >4KB 截断分支二次脱敏遗漏；
4. [v6.1 并发加固] 引入进程内线程锁（Windows NTFS 多线程/异步协程安全追加），跨进程场景（如 ETL workers）由主进程汇总落盘。
"""

from __future__ import annotations

import contextvars
import datetime as dt
import re
import threading
import uuid
from pathlib import Path
from typing import Any, Literal

from .schemas import safe_json_dumps, sanitize_json_value

LogCategory = Literal["etl", "agent_trace", "tool_exec", "feedback"]

_CTX_TRACE_ID: contextvars.ContextVar[str] = contextvars.ContextVar("trace_id", default="")
_CTX_SESSION_ID: contextvars.ContextVar[str] = contextvars.ContextVar("session_id", default="")
_CTX_TURN_ID: contextvars.ContextVar[str] = contextvars.ContextVar("turn_id", default="")
_CTX_DATASET_IDS: contextvars.ContextVar[tuple[str, ...]] = contextvars.ContextVar("dataset_ids", default=())
_CTX_NODE_NAME: contextvars.ContextVar[str] = contextvars.ContextVar("node_name", default="")
_CTX_STEP_NO: contextvars.ContextVar[int] = contextvars.ContextVar("step_no", default=0)


class _TurnLLMUsageTracker:
    """单轮次线程/协程安全的 LLM 调用与 Token 累加器（可变引用跨越 LangGraph copy_context 子步共享，不同轮次物理隔离）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.llm_calls: int = 0
        self.llm_tokens_in: int = 0
        self.llm_tokens_out: int = 0
        self.prompt_cache_hit_tokens: int = 0

    def record(
        self,
        tokens_in: int = 0,
        tokens_out: int = 0,
        *,
        calls: int = 1,
        prompt_cache_hit_tokens: int = 0,
    ) -> None:
        with self._lock:
            self.llm_calls += max(0, int(calls))
            self.llm_tokens_in += max(0, int(tokens_in))
            self.llm_tokens_out += max(0, int(tokens_out))
            self.prompt_cache_hit_tokens += max(0, int(prompt_cache_hit_tokens))

    def snapshot(self, *, include_cache_hit_tokens: bool = False) -> dict[str, int]:
        with self._lock:
            data: dict[str, int] = {
                "llm_calls": self.llm_calls,
                "llm_tokens_in": self.llm_tokens_in,
                "llm_tokens_out": self.llm_tokens_out,
            }
            if include_cache_hit_tokens or self.prompt_cache_hit_tokens > 0:
                data["prompt_cache_hit_tokens"] = self.prompt_cache_hit_tokens
            return data

    def summary(self) -> dict[str, int]:
        """返回始终包含 prompt_cache_hit_tokens 的完整轮次 Token 汇总字典。"""
        return self.snapshot(include_cache_hit_tokens=True)


_CTX_TURN_LLM_USAGE: contextvars.ContextVar[_TurnLLMUsageTracker | None] = contextvars.ContextVar(
    "turn_llm_usage",
    default=None,
)


class _LLMUsageScope:
    """既支持直接调用 `start_turn_llm_usage_scope()` 开启新轮次作用域，也支持 `with start_turn_llm_usage_scope():` 自动还原外层作用域。"""

    def __init__(
        self,
        tracker: _TurnLLMUsageTracker,
        token: contextvars.Token[_TurnLLMUsageTracker | None],
    ) -> None:
        self._tracker = tracker
        self._token: contextvars.Token[_TurnLLMUsageTracker | None] | None = token

    def get_usage(self, *, include_cache_hit_tokens: bool = False) -> dict[str, int]:
        return self._tracker.snapshot(include_cache_hit_tokens=include_cache_hit_tokens)

    def get_summary(self) -> dict[str, int]:
        return self._tracker.summary()

    def __enter__(self) -> _LLMUsageScope:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._token is not None:
            _CTX_TURN_LLM_USAGE.reset(self._token)
            self._token = None


def start_turn_llm_usage_scope() -> _LLMUsageScope:
    """开启独立的轮次级 LLM 调用与 Token 计量上下文作用域（重置当前上下文计数为 0）。"""
    tracker = _TurnLLMUsageTracker()
    token = _CTX_TURN_LLM_USAGE.set(tracker)
    return _LLMUsageScope(tracker, token)


def reset_turn_llm_usage() -> _LLMUsageScope:
    """`start_turn_llm_usage_scope` 的语义别名。"""
    return start_turn_llm_usage_scope()


def record_llm_call_usage(
    tokens_in: int | None = 0,
    tokens_out: int | None = 0,
    prompt_cache_hit_tokens: int | None = 0,
) -> None:
    """在当前 contextvars 轮次作用域内累加 1 次 LLM 调用及其输入/输出/KV 缓存命中 Token 数。"""
    tracker = _CTX_TURN_LLM_USAGE.get()
    if tracker is None:
        tracker = _TurnLLMUsageTracker()
        _CTX_TURN_LLM_USAGE.set(tracker)
    try:
        t_in = int(tokens_in or 0)
    except (TypeError, ValueError):
        t_in = 0
    try:
        t_out = int(tokens_out or 0)
    except (TypeError, ValueError):
        t_out = 0
    try:
        t_cache = int(prompt_cache_hit_tokens or 0)
    except (TypeError, ValueError):
        t_cache = 0
    tracker.record(t_in, t_out, calls=1, prompt_cache_hit_tokens=t_cache)


# 兼容设计文档 5.1 节简写命名
record_llm_usage = record_llm_call_usage


def get_turn_llm_usage(*, include_cache_hit_tokens: bool = False) -> dict[str, int]:
    """读取当前轮次上下文累计的 `{llm_calls, llm_tokens_in, llm_tokens_out[, prompt_cache_hit_tokens]}`。

    当 `prompt_cache_hit_tokens > 0` 或显式传入 `include_cache_hit_tokens=True` 时包含 `prompt_cache_hit_tokens`，
    以同时满足 v7.0 KV Cache 计量与存量 v6.2 精确字典断言兼容。
    """
    tracker = _CTX_TURN_LLM_USAGE.get()
    if tracker is None:
        base = {"llm_calls": 0, "llm_tokens_in": 0, "llm_tokens_out": 0}
        if include_cache_hit_tokens:
            base["prompt_cache_hit_tokens"] = 0
        return base
    return tracker.snapshot(include_cache_hit_tokens=include_cache_hit_tokens)


def get_turn_llm_usage_summary() -> dict[str, int]:
    """读取始终包含 `prompt_cache_hit_tokens` 的轮次 LLM Token 汇总字典。"""
    return get_turn_llm_usage(include_cache_hit_tokens=True)


def get_turn_prompt_cache_hit_tokens() -> int:
    """读取当前轮次累计的 KV Cache 命中 Token 数。"""
    tracker = _CTX_TURN_LLM_USAGE.get()
    if tracker is None:
        return 0
    return int(tracker.summary()["prompt_cache_hit_tokens"])


_SENSITIVE_KEY_RE = re.compile(
    r"(?:^|_)(?:password|passwd|pwd|api_key|apikey|secret|token|authorization|smb_pass)(?:$|_)",
    re.IGNORECASE,
)

_SECRET_TEXT_PATTERNS = [
    (re.compile(r"(Bearer\s+)[A-Za-z0-9._\-~+/=]+", re.IGNORECASE), r"\1***MASKED***"),
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{8,}\b"), "***MASKED_API_KEY***"),
    (
        re.compile(r"((?:password|passwd|pwd|api_key|apikey|token|secret)\s*[:=]\s*)(['\"]?)[^\s,'\";]+(\2)", re.IGNORECASE),
        r"\1\2***MASKED***\3",
    ),
    (
        re.compile(r"(//[^/\s:@]+:)([^@\s/]+)(@)"),
        r"\1***MASKED***\3",
    ),
]

_WRITE_LOCK = threading.Lock()


def bind_log_context(
    *,
    trace_id: str | None = None,
    session_id: str | None = None,
    turn_id: str | None = None,
    dataset_ids: list[str] | None = None,
    node_name: str | None = None,
    step_no: int | None = None,
) -> None:
    if trace_id is not None:
        _CTX_TRACE_ID.set(trace_id)
    if session_id is not None:
        _CTX_SESSION_ID.set(session_id)
    if turn_id is not None:
        _CTX_TURN_ID.set(turn_id)
    if dataset_ids is not None:
        _CTX_DATASET_IDS.set(tuple(dataset_ids))
    if node_name is not None:
        _CTX_NODE_NAME.set(node_name)
    if step_no is not None:
        _CTX_STEP_NO.set(step_no)


def mask_sensitive_text(text: str) -> str:
    """对纯文本字符串执行凭据掩码（在 json.dumps 之前调用，绝不破坏 JSON 结构）。"""
    out = text
    for pat, repl in _SECRET_TEXT_PATTERNS:
        out = pat.sub(repl, out)
    return out


def mask_sensitive_obj(obj: Any) -> Any:
    """先做 JSON 类型归一化，再递归对敏感键名与字符串值执行结构化脱敏。"""
    cleaned = sanitize_json_value(obj)
    return _mask_cleaned(cleaned)


def _mask_cleaned(val: Any) -> Any:
    if isinstance(val, str):
        return mask_sensitive_text(val)
    if isinstance(val, dict):
        out: dict[str, Any] = {}
        for k, v in val.items():
            ks = str(k)
            if _SENSITIVE_KEY_RE.search(ks) and v is not None and v != "":
                out[ks] = "***MASKED***"
            else:
                out[ks] = _mask_cleaned(v)
        return out
    if isinstance(val, list):
        return [_mask_cleaned(item) for item in val]
    return val


class StructuredLogger:
    """轻量级本地 JSONL 结构化日志写入器（结构化前置脱敏 + <4KB 裁剪 + 线程锁安全落盘）。"""

    def __init__(self, log_dir: Path | str = "workspace_storage/logs") -> None:
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)

    def emit(
        self,
        category: LogCategory,
        event: str,
        payload: dict[str, Any] | None = None,
        *,
        level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO",
    ) -> dict[str, Any]:
        masked_payload = mask_sensitive_obj(payload or {})
        record: dict[str, Any] = {
            "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
            "level": level,
            "category": category,
            "event": mask_sensitive_text(event),
            "trace_id": mask_sensitive_text(_CTX_TRACE_ID.get() or uuid.uuid4().hex[:12]),
            "session_id": mask_sensitive_text(_CTX_SESSION_ID.get()),
            "turn_id": mask_sensitive_text(_CTX_TURN_ID.get()),
            "dataset_ids": [mask_sensitive_text(d) for d in _CTX_DATASET_IDS.get()],
            "node_name": mask_sensitive_text(_CTX_NODE_NAME.get()),
            "step_no": _CTX_STEP_NO.get(),
            "payload": masked_payload,
        }
        line = safe_json_dumps(record)
        if len(line.encode("utf-8")) > 4096:
            preview_str = safe_json_dumps(masked_payload)
            record["payload"] = {
                "truncated": True,
                "original_bytes": len(line.encode("utf-8")),
                "preview": preview_str[:1800],
            }
            line = safe_json_dumps(record)

        target = self.log_dir / f"{category}.jsonl"
        with _WRITE_LOCK:
            with target.open("a", encoding="utf-8") as f:
                f.write(line + "\n")
        return record
