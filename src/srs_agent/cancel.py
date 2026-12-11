"""全局任务取消令牌与 DuckDB 原生中断协调器（覆盖导入 ETL、文件转码与诊断分析全链路）。"""

from __future__ import annotations

import contextvars
import threading
from contextlib import contextmanager
from typing import Any, Iterator


class OperationCancelledError(RuntimeError):
    """用户主动取消导入、挂载或诊断分析时抛出的受控异常。"""

    def __init__(self, reason: str = "用户已取消当前任务") -> None:
        super().__init__(reason)
        self.reason = reason


_ACTIVE_CANCEL_TOKEN: contextvars.ContextVar["CancellationToken | None"] = contextvars.ContextVar(
    "srs_active_cancel_token", default=None
)


def get_active_cancel_token() -> "CancellationToken | None":
    """获取当前线程/协程上下文中绑定的取消令牌（若有）。"""
    return _ACTIVE_CANCEL_TOKEN.get()


class CancellationToken:
    """线程安全的取消令牌：支持轮询检查与 DuckDB `con.interrupt()` 毫秒级强中断。"""

    def __init__(self) -> None:
        self._ev = threading.Event()
        self._lock = threading.Lock()
        self._reason: str = "用户已取消当前任务"
        self._duckdb_conns: set[Any] = set()

    @property
    def reason(self) -> str:
        with self._lock:
            return self._reason

    def is_cancelled(self) -> bool:
        return self._ev.is_set()

    def cancel(self, reason: str = "用户已取消当前任务") -> bool:
        """触发取消并立即中断所有绑定中的 DuckDB 查询连接。返回是否为首次取消。"""
        with self._lock:
            first = not self._ev.is_set()
            if reason:
                self._reason = reason
            self._ev.set()
            conns = list(self._duckdb_conns)
        for con in conns:
            try:
                con.interrupt()
            except Exception:
                pass
        return first

    def check(self) -> None:
        """在长循环或阶段边界调用：若已取消则立即抛出 OperationCancelledError。"""
        if self._ev.is_set():
            raise OperationCancelledError(self.reason)

    def is_interrupt_exception(self, exc: BaseException) -> bool:
        """判断异常是否由当前令牌触发的取消或 DuckDB interrupt 导致。"""
        if isinstance(exc, OperationCancelledError):
            return True
        if not self._ev.is_set():
            return False
        name = type(exc).__name__.lower()
        msg = str(exc).lower()
        return "interrupt" in name or "interrupted" in msg

    @contextmanager
    def bind_duckdb(self, con: Any) -> Iterator[Any]:
        """将 DuckDB 连接绑定至取消令牌，期间调用 cancel() 将立刻触发 con.interrupt()。"""
        self.check()
        with self._lock:
            self._duckdb_conns.add(con)
            already = self._ev.is_set()
        if already:
            try:
                con.interrupt()
            except Exception:
                pass
            with self._lock:
                self._duckdb_conns.discard(con)
            raise OperationCancelledError(self.reason)
        try:
            yield con
        except Exception as exc:
            if self.is_interrupt_exception(exc):
                raise OperationCancelledError(self.reason) from exc
            raise
        finally:
            with self._lock:
                self._duckdb_conns.discard(con)

    @contextmanager
    def activate(self) -> Iterator["CancellationToken"]:
        """将当前令牌设为 contextvars 活跃令牌，使下层所有 DuckDB 会话自动支持即时中断。"""
        tok = _ACTIVE_CANCEL_TOKEN.set(self)
        try:
            yield self
        finally:
            _ACTIVE_CANCEL_TOKEN.reset(tok)
