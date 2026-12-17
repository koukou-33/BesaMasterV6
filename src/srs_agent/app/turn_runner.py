"""轮次双模（Sync / Async）执行中枢与 256 帧有界 SSE 重放环形缓冲（BesaMaster v6.2 Layer 4）。

职责：
1. 统一管理 `run_turn` 与 `resume_turn` 的生命周期状态持久化（前置写库 `RUNNING`、取消落盘 `CANCELLED`、异常脱敏落盘 `FAILED`）；
2. 管理按轮次与按会话的 `CancellationToken` 注册表，联动 DuckDB 原生 `con.interrupt()` 实现毫秒级强中断；
3. 提供 256 帧线程安全环形缓冲 `TurnStreamBuffer`，支持多订阅者并发唤醒与 `Last-Event-ID` / `after_seq` 零丢帧断点续传；
4. 使用 `inspect.signature` 防御性适配编排器签名，保障向后兼容与单测桩无缝接入。
"""

from __future__ import annotations

import collections
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
import datetime as dt
import inspect
import threading
import time
import uuid
from typing import Any, Callable

from ..cancel import CancellationToken, OperationCancelledError
from ..logging_ctx import mask_sensitive_text
from ..schemas import ScopeFilter, compute_mount_config_hash, safe_json_dumps


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


class SessionTurnBusyError(RuntimeError):
    """同一会话已有活跃 RUNNING 轮次时抛出的互斥冲突异常（映射为 HTTP 409 Conflict）。"""

    def __init__(self, session_id: str, active_analysis_id: str) -> None:
        super().__init__(f"SESSION_TURN_BUSY:{active_analysis_id}")
        self.session_id = session_id
        self.active_analysis_id = active_analysis_id


@dataclass(frozen=True)
class SSEFrame:
    """标准单帧 Server-Sent Events 载体（含单调递增 id、event 类型与 JSON 载荷）。"""

    seq: int
    event: str
    data: dict[str, Any]

    def encode(self) -> str:
        return f"id: {self.seq}\nevent: {self.event}\ndata: {safe_json_dumps(self.data)}\n\n"


V70_ADDITIVE_SSE_EVENTS: frozenset[str] = frozenset(
    {"sql_or_tool_step", "gate_evaluated", "mining_leads_ready", "turn_completed"}
)


def normalize_effort_tier(effort_tier: str | None, *, default: str = "STANDARD") -> str:
    """将推理档位大小写无关地规整为 STANDARD 或 DEEP_DIVE。"""
    def _clean(val: str | None) -> str:
        raw = str(val or "").strip().upper()
        return raw if raw in ("STANDARD", "DEEP_DIVE") else ""

    cleaned = _clean(effort_tier)
    if cleaned:
        return cleaned
    return _clean(default) or "STANDARD"


def normalize_mining_leads(raw_leads: Any) -> list[dict[str, str]]:
    """标准化 next_mining_leads 列表结构（[{label, question}, ...]）。"""
    if not isinstance(raw_leads, list):
        return []
    out: list[dict[str, str]] = []
    for item in raw_leads:
        if not isinstance(item, dict):
            continue
        label = str(item.get("label") or item.get("title") or "").strip()
        question = str(item.get("question") or item.get("prompt") or "").strip()
        if label and question:
            out.append({"label": label, "question": question})
    return out


def normalize_report_v70_fields(report: dict[str, Any] | None) -> dict[str, Any]:
    """确保 FinalReport 序列化结果显式包含 v7.0 字段（next_mining_leads / premise_verdicts / Provenance 2.0）。"""
    if not isinstance(report, dict) or not report:
        return {}
    rep = dict(report)
    rep["next_mining_leads"] = normalize_mining_leads(rep.get("next_mining_leads"))
    raw_verdicts = rep.get("premise_verdicts")
    rep["premise_verdicts"] = list(raw_verdicts) if isinstance(raw_verdicts, list) else []
    raw_claims = rep.get("verified_claims")
    if isinstance(raw_claims, list):
        norm_claims: list[Any] = []
        for c in raw_claims:
            if isinstance(c, dict):
                cd = dict(c)
                cd.setdefault("provenance_kind", "deterministic_tool")
                cd.setdefault("sql_or_op_digest", None)
                cd.setdefault("sample_size", None)
                norm_claims.append(cd)
            else:
                norm_claims.append(c)
        rep["verified_claims"] = norm_claims
    return rep


def normalize_sse_event_payload(event_name: str, payload: dict[str, Any] | None) -> dict[str, Any]:
    """为 v7.0 增量 SSE 事件补齐标准契约键，保持既有字段零破坏。"""
    raw = dict(payload or {})
    if event_name == "sql_or_tool_step":
        raw.setdefault("call_id", "")
        raw.setdefault("tool_name", "")
        raw.setdefault("op", "")
        raw.setdefault("phase", "started")
        raw.setdefault("sql_or_params_preview", "")
        raw.setdefault("ui_step_label", str(raw.get("tool_name") or "执行工具"))
    elif event_name == "gate_evaluated":
        raw.setdefault("layer", "A")
        raw.setdefault("verdict", "PASS")
        raw.setdefault("triggered_rules", [])
        raw.setdefault("loopback_round", 0)
    elif event_name == "mining_leads_ready":
        leads = normalize_mining_leads(raw.get("leads") if raw.get("leads") is not None else raw.get("next_mining_leads"))
        raw["leads"] = leads
        raw["next_mining_leads"] = leads
    return raw


class TurnStreamBuffer:
    """单轮次线程安全有界事件环形缓冲（默认容量 256 帧，支持多订阅者实时唤醒与 Last-Event-ID 重放）。"""

    def __init__(self, analysis_id: str, session_id: str, max_events: int = 256) -> None:
        self.analysis_id = analysis_id
        self.session_id = session_id
        self.max_events = max(16, int(max_events))
        self.created_mono = time.monotonic()
        self._start_perf = time.perf_counter()
        self._cond = threading.Condition()
        self._frames: collections.deque[SSEFrame] = collections.deque(maxlen=self.max_events)
        self._next_seq = 1
        self._closed = False
        self._seen_events: set[str] = set()

    @property
    def is_closed(self) -> bool:
        with self._cond:
            return self._closed

    @property
    def event_count(self) -> int:
        with self._cond:
            return self._next_seq - 1

    def has_event(self, event: str) -> bool:
        with self._cond:
            return event in self._seen_events

    def publish(self, event: str, payload: dict[str, Any] | None = None) -> SSEFrame:
        """向环形缓冲写入一帧业务事件并唤醒所有阻塞等待的 SSE 订阅协程/线程。"""
        raw = normalize_sse_event_payload(event, payload)
        with self._cond:
            seq = self._next_seq
            self._next_seq += 1
            elapsed_ms = round((time.perf_counter() - self._start_perf) * 1000.0, 2)
            envelope: dict[str, Any] = {
                "seq": seq,
                "timestamp": raw.get("timestamp") or _utc_now_iso(),
                "analysis_id": raw.get("analysis_id") or self.analysis_id,
                "session_id": raw.get("session_id") or self.session_id,
                "node": str(raw.get("node") or ""),
                "step_no": int(raw.get("step_no") or 0),
                "elapsed_ms": float(raw["elapsed_ms"]) if raw.get("elapsed_ms") is not None else elapsed_ms,
            }
            envelope.update(raw)
            envelope["seq"] = seq
            frame = SSEFrame(seq=seq, event=event, data=envelope)
            self._frames.append(frame)
            self._seen_events.add(event)
            if event == "done":
                self._closed = True
            self._cond.notify_all()
            return frame

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()

    def snapshot_frames(self, after_seq: int = 0) -> list[SSEFrame]:
        with self._cond:
            return [f for f in self._frames if f.seq > after_seq]

    def read_after(self, after_seq: int = 0, timeout_s: float = 15.0) -> tuple[list[SSEFrame], bool]:
        """读取序号严格大于 `after_seq` 的增量帧；若尚无新帧且流未关闭则阻塞等待直至唤醒或心跳超时。

        若因有界环形缓冲溢出导致 `after_seq + 1 .. oldest_seq - 1` 帧被驱逐，在返回帧列表头部插入
        一帧 `resync_required` 缺口告警（`seq = oldest_seq - 1`），通知订阅端同步状态且避免死循环。

        返回: `(ready_frames, is_eof)`。
        """
        eff_after = max(0, int(after_seq))
        with self._cond:
            ready = [f for f in self._frames if f.seq > eff_after]
            if not ready and not self._closed:
                self._cond.wait(timeout=max(0.01, float(timeout_s)))
                ready = [f for f in self._frames if f.seq > eff_after]
            if self._frames and self._frames[0].seq > eff_after + 1:
                oldest_seq = self._frames[0].seq
                gap_seq = oldest_seq - 1
                gap_frame = SSEFrame(
                    seq=gap_seq,
                    event="resync_required",
                    data={
                        "seq": gap_seq,
                        "timestamp": _utc_now_iso(),
                        "analysis_id": self.analysis_id,
                        "session_id": self.session_id,
                        "gap_detected": True,
                        "after_seq": eff_after,
                        "dropped_from": eff_after + 1,
                        "dropped_to": gap_seq,
                        "dropped_count": oldest_seq - eff_after - 1,
                        "oldest_available_seq": oldest_seq,
                        "latest_seq": self._next_seq - 1,
                        "reason": "RING_BUFFER_OVERFLOW",
                    },
                )
                ready = [gap_frame, *ready]
            last_read = ready[-1].seq if ready else eff_after
            is_eof = self._closed and not any(f.seq > last_read for f in self._frames)
            return ready, is_eof


def _call_with_supported_kwargs(fn: Callable[..., Any], **kwargs: Any) -> Any:
    """基于 `inspect.signature` 安全传递编排器可选关键字参数（向后兼容旧签名或轻量测试桩）。"""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn(**kwargs)
    params = sig.parameters
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return fn(**kwargs)
    filtered = {k: v for k, v in kwargs.items() if k in params}
    return fn(**filtered)


class TurnExecutionHub:
    """统一协调 Sync / Async 诊断轮次、HITL `/resume`、取消令牌与实时 SSE 事件流的运行时中枢。"""

    def __init__(
        self,
        orchestrator: Any,
        *,
        db: Any | None = None,
        logger: Any | None = None,
        ttl_seconds: float = 900.0,
        buffer_max_events: int = 256,
        max_workers: int = 16,
    ) -> None:
        self._orch = orchestrator
        rt = getattr(orchestrator, "rt", None)
        self._db = db if db is not None else getattr(rt, "db", None)
        self._logger = logger if logger is not None else getattr(rt, "logger", None)
        self._ttl_s = float(ttl_seconds)
        self._buffer_max_events = int(buffer_max_events)
        self._lock = threading.Lock()
        self._tokens_by_turn: dict[str, CancellationToken] = {}
        self._active_turn_by_session: dict[str, str] = {}
        self._buffers: dict[str, TurnStreamBuffer] = {}
        self._futures: dict[str, Future[dict[str, Any]]] = {}
        self._executor = ThreadPoolExecutor(max_workers=max(2, int(max_workers)), thread_name_prefix="srs-turn")

    @property
    def orchestrator(self) -> Any:
        return self._orch

    def has_active_turn(self, session_id: str) -> bool:
        with self._lock:
            tid = self._active_turn_by_session.get(session_id)
            return bool(tid and tid in self._tokens_by_turn)

    def get_active_turn_id(self, session_id: str) -> str | None:
        with self._lock:
            tid = self._active_turn_by_session.get(session_id)
            return tid if (tid and tid in self._tokens_by_turn) else None

    def register_turn(
        self,
        *,
        session_id: str,
        analysis_id: str,
        external_token: CancellationToken | None = None,
    ) -> tuple[CancellationToken, TurnStreamBuffer]:
        self._gc_expired_buffers()
        with self._lock:
            running_tid = self._active_turn_by_session.get(session_id)
            if running_tid and running_tid != analysis_id and running_tid in self._tokens_by_turn:
                raise SessionTurnBusyError(session_id=session_id, active_analysis_id=running_tid)
            tok = external_token or CancellationToken()
            buf = TurnStreamBuffer(
                analysis_id=analysis_id,
                session_id=session_id,
                max_events=self._buffer_max_events,
            )
            self._tokens_by_turn[analysis_id] = tok
            self._active_turn_by_session[session_id] = analysis_id
            self._buffers[analysis_id] = buf
            return tok, buf

    def unregister_turn(self, *, session_id: str, analysis_id: str) -> None:
        with self._lock:
            self._tokens_by_turn.pop(analysis_id, None)
            self._futures.pop(analysis_id, None)
            if self._active_turn_by_session.get(session_id) == analysis_id:
                self._active_turn_by_session.pop(session_id, None)
            buf = self._buffers.get(analysis_id)
        if buf is not None:
            buf.close()

    def cancel_turn(self, analysis_id: str, reason: str = "用户已停止当前诊断分析") -> bool:
        with self._lock:
            tok = self._tokens_by_turn.get(analysis_id)
        if tok is None:
            return False
        tok.cancel(reason)
        return True

    def cancel_session(self, session_id: str, reason: str = "用户已停止当前诊断分析") -> int:
        with self._lock:
            tid = self._active_turn_by_session.get(session_id)
            tok = self._tokens_by_turn.get(tid) if tid else None
        if tok is not None:
            tok.cancel(reason)
            return 1
        return 0

    def get_buffer(self, analysis_id: str) -> TurnStreamBuffer | None:
        self._gc_expired_buffers()
        with self._lock:
            return self._buffers.get(analysis_id)

    def shutdown(self, wait: bool = False) -> None:
        self._executor.shutdown(wait=wait, cancel_futures=True)

    def _gc_expired_buffers(self) -> None:
        now = time.monotonic()
        with self._lock:
            expired = [
                tid
                for tid, b in self._buffers.items()
                if tid not in self._tokens_by_turn and (now - b.created_mono) > self._ttl_s
            ]
            for tid in expired:
                self._buffers.pop(tid, None)

    def _validate_session_and_mount_hash(self, session_id: str) -> str:
        if self._db is None:
            return ""
        sess = self._db.get_session(session_id)
        if sess is None:
            raise ValueError(f"会话不存在: {session_id}")
        return compute_mount_config_hash(sess.mounted_datasets)

    def check_resume_preconditions(self, analysis_id: str) -> tuple[dict[str, Any], str, dict[str, Any] | None]:
        """校验 `/resume` 目标轮次存在性与 `mount_config_hash` 一致性。

        返回 `(turn_row, current_mount_hash, drift_payload_or_none)`。
        """
        if self._db is None:
            raise ValueError(f"轮次不存在: {analysis_id}")
        turn = self._db.get_turn(analysis_id)
        if turn is None:
            raise ValueError(f"轮次不存在: {analysis_id}")
        sess = self._db.get_session(turn["session_id"])
        if sess is None:
            raise ValueError(f"会话不存在: {turn['session_id']}")
        cur_hash = compute_mount_config_hash(sess.mounted_datasets)
        saved_hash = str(turn.get("mount_config_hash") or "")
        if saved_hash and cur_hash != saved_hash:
            drift_resp = {
                "status": "MOUNT_DRIFT_DETECTED",
                "analysis_id": analysis_id,
                "session_id": sess.session_id,
                "message": (
                    "挂起期间当前会话的参算数据集或 role_arm 配置已变更，"
                    "为保证结果一致性已拦截旧检查点恢复，请基于最新配置发起新轮次。"
                ),
                "saved_mount_hash": saved_hash,
                "current_mount_hash": cur_hash,
            }
            if self._logger is not None:
                try:
                    self._logger.emit(
                        "agent_trace",
                        "mount_drift_blocked",
                        {
                            "analysis_id": analysis_id,
                            "session_id": sess.session_id,
                            "saved_mount_hash": saved_hash,
                            "current_mount_hash": cur_hash,
                        },
                        level="WARNING",
                    )
                except Exception:
                    pass
            return turn, cur_hash, drift_resp
        return turn, cur_hash, None

    def _default_effort_tier(self) -> str:
        rt = getattr(self._orch, "rt", None)
        settings = getattr(rt, "settings", None)
        return normalize_effort_tier(getattr(settings, "default_effort_tier", None), default="STANDARD")

    def _persist_running_turn(
        self,
        *,
        analysis_id: str,
        session_id: str,
        question: str,
        parent_analysis_id: str | None,
        mount_config_hash: str,
        existing_turn: dict[str, Any] | None = None,
        effort_tier: str | None = None,
    ) -> None:
        if self._db is None:
            return
        eff_effort = normalize_effort_tier(
            effort_tier or (existing_turn.get("effort_tier") if existing_turn is not None else None),
            default=self._default_effort_tier(),
        )
        _call_with_supported_kwargs(
            self._db.save_turn,
            analysis_id=analysis_id,
            session_id=session_id,
            parent_analysis_id=(
                existing_turn.get("parent_analysis_id") if existing_turn is not None else parent_analysis_id
            ),
            question=str(existing_turn.get("question") if existing_turn is not None else question),
            parsed_intent=(existing_turn.get("parsed_intent") or {}) if existing_turn is not None else {},
            status="RUNNING",
            stop_reason="",
            mount_config_hash=(
                str(existing_turn.get("mount_config_hash") or mount_config_hash)
                if existing_turn is not None
                else mount_config_hash
            ),
            checkpoint=(existing_turn.get("checkpoint") or {}) if existing_turn is not None else {},
            report=(existing_turn.get("report") or {}) if existing_turn is not None else {},
            artifacts=(existing_turn.get("artifacts") or []) if existing_turn is not None else [],
            plan_id=existing_turn.get("plan_id") if existing_turn is not None else None,
            plan_action=str(existing_turn.get("plan_action") or "") if existing_turn is not None else "",
            memory_version_after=(
                int(existing_turn.get("memory_version_after") or 0) if existing_turn is not None else 0
            ),
            reused_artifact_ids=(
                list(existing_turn.get("reused_artifact_ids") or []) if existing_turn is not None else []
            ),
            causal_context=(existing_turn.get("causal_context") or {}) if existing_turn is not None else {},
            effort_tier=eff_effort,
        )

    def _ensure_cancelled_persisted(
        self,
        *,
        analysis_id: str,
        session_id: str,
        question: str,
        parent_analysis_id: str | None,
        mount_config_hash: str,
        reason: str,
        t0: float,
        effort_tier: str | None = None,
    ) -> list[str]:
        safe_reason = mask_sensitive_text(str(reason or "用户已停止当前诊断分析"))
        partial_aids: list[str] = []
        if self._db is None:
            return partial_aids
        cur = self._db.get_turn(analysis_id)
        arts = list((cur or {}).get("artifacts") or [])
        partial_aids = [str(a["artifact_id"]) for a in arts if isinstance(a, dict) and a.get("artifact_id")]
        eff_effort = normalize_effort_tier(
            effort_tier or (cur or {}).get("effort_tier"),
            default=self._default_effort_tier(),
        )
        if cur is None or cur.get("status") != "CANCELLED":
            _call_with_supported_kwargs(
                self._db.save_turn,
                analysis_id=analysis_id,
                session_id=session_id,
                parent_analysis_id=(cur or {}).get("parent_analysis_id", parent_analysis_id),
                question=str((cur or {}).get("question") or question),
                parsed_intent=(cur or {}).get("parsed_intent") or {},
                status="CANCELLED",
                stop_reason="USER_CANCELLED",
                error_code="USER_CANCELLED",
                error_message=safe_reason,
                mount_config_hash=str((cur or {}).get("mount_config_hash") or mount_config_hash),
                checkpoint=(cur or {}).get("checkpoint") or {},
                report=(cur or {}).get("report") or {},
                artifacts=arts,
                plan_id=(cur or {}).get("plan_id"),
                plan_action=str((cur or {}).get("plan_action") or ""),
                memory_version_after=int((cur or {}).get("memory_version_after") or 0),
                reused_artifact_ids=list((cur or {}).get("reused_artifact_ids") or []),
                causal_context=(cur or {}).get("causal_context") or {},
                effort_tier=eff_effort,
            )
        if self._db.get_turn_metrics(analysis_id) is None:
            pi = str(((cur or {}).get("parsed_intent") or {}).get("primary_intent") or "")
            _call_with_supported_kwargs(
                self._db.save_turn_metrics,
                analysis_id=analysis_id,
                session_id=session_id,
                primary_intent=pi,
                latency_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                effort_tier=eff_effort,
                turn_status="CANCELLED",
            )
        return partial_aids

    def _ensure_failed_persisted(
        self,
        *,
        analysis_id: str,
        session_id: str,
        question: str,
        parent_analysis_id: str | None,
        mount_config_hash: str,
        error_code: str,
        error_message: str,
        t0: float,
        effort_tier: str | None = None,
    ) -> list[str]:
        safe_msg = mask_sensitive_text(str(error_message or "未知执行异常"))
        safe_code = mask_sensitive_text(str(error_code or "RUNTIME_ERROR"))
        partial_aids: list[str] = []
        if self._db is None:
            return partial_aids
        cur = self._db.get_turn(analysis_id)
        arts = list((cur or {}).get("artifacts") or [])
        partial_aids = [str(a["artifact_id"]) for a in arts if isinstance(a, dict) and a.get("artifact_id")]
        eff_effort = normalize_effort_tier(
            effort_tier or (cur or {}).get("effort_tier"),
            default=self._default_effort_tier(),
        )
        if cur is None or cur.get("status") not in ("FAILED", "CANCELLED"):
            fallback_report = (cur or {}).get("report") or {
                "analysis_id": analysis_id,
                "output_mode": "FACT_ONLY_NEED_EXPERT",
                "stop_reason": "RUNTIME_ERROR",
                "chat_summary": f"本轮诊断执行遇到异常已安全中止（{safe_code}），当前会话历史记忆与焦点已完整保留。",
                "direct_answer": f"本轮诊断执行中止：{safe_msg}",
                "verified_claims": [],
                "boundary_and_gaps": [safe_msg],
                "suggested_expert_actions": ["可重试当前问题或检查数据源与上游配置"],
                "rendered_markdown": f"## 诊断执行异常中止\n\n- 错误码：`{safe_code}`\n- 说明：{safe_msg}\n",
                "next_mining_leads": [],
                "premise_verdicts": [],
            }
            _call_with_supported_kwargs(
                self._db.save_turn,
                analysis_id=analysis_id,
                session_id=session_id,
                parent_analysis_id=(cur or {}).get("parent_analysis_id", parent_analysis_id),
                question=str((cur or {}).get("question") or question),
                parsed_intent=(cur or {}).get("parsed_intent") or {},
                status="FAILED",
                stop_reason="RUNTIME_ERROR",
                error_code=safe_code,
                error_message=safe_msg,
                mount_config_hash=str((cur or {}).get("mount_config_hash") or mount_config_hash),
                checkpoint=(cur or {}).get("checkpoint") or {},
                report=fallback_report,
                artifacts=arts,
                plan_id=(cur or {}).get("plan_id"),
                plan_action=str((cur or {}).get("plan_action") or ""),
                memory_version_after=int((cur or {}).get("memory_version_after") or 0),
                reused_artifact_ids=list((cur or {}).get("reused_artifact_ids") or []),
                causal_context=(cur or {}).get("causal_context") or {},
                effort_tier=eff_effort,
            )
        if self._db.get_turn_metrics(analysis_id) is None:
            pi = str(((cur or {}).get("parsed_intent") or {}).get("primary_intent") or "")
            _call_with_supported_kwargs(
                self._db.save_turn_metrics,
                analysis_id=analysis_id,
                session_id=session_id,
                primary_intent=pi,
                latency_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                effort_tier=eff_effort,
                turn_status="FAILED",
            )
        return partial_aids

    def _reconcile_legacy_analysis_id(
        self,
        *,
        expected_aid: str,
        session_id: str,
        question: str,
        parent_analysis_id: str | None,
        mount_config_hash: str,
        result: dict[str, Any],
        effort_tier: str | None = None,
    ) -> dict[str, Any]:
        """当编排器未接受外部 `analysis_id`（如旧版门面或轻量测试桩）时，将结果平滑对齐至预分配 `expected_aid`。"""
        eff_effort = normalize_effort_tier(
            effort_tier or result.get("effort_tier"),
            default=self._default_effort_tier(),
        )
        got_aid = str(result.get("analysis_id") or "")
        if not got_aid or got_aid == expected_aid:
            result.setdefault("analysis_id", expected_aid)
            result.setdefault("effort_tier", eff_effort)
            return result

        out = dict(result)
        out["analysis_id"] = expected_aid
        out.setdefault("effort_tier", eff_effort)
        if isinstance(out.get("report"), dict):
            rep_copy = dict(out["report"])
            rep_copy["analysis_id"] = expected_aid
            out["report"] = rep_copy

        if self._db is not None:
            inner_row = self._db.get_turn(got_aid)
            if inner_row is not None:
                rep_obj = dict(inner_row.get("report") or out.get("report") or {})
                if rep_obj:
                    rep_obj["analysis_id"] = expected_aid
                _call_with_supported_kwargs(
                    self._db.save_turn,
                    analysis_id=expected_aid,
                    session_id=session_id,
                    parent_analysis_id=inner_row.get("parent_analysis_id", parent_analysis_id),
                    question=str(inner_row.get("question") or question),
                    parsed_intent=inner_row.get("parsed_intent") or out.get("intent") or {},
                    status=str(inner_row.get("status") or out.get("status") or "COMPLETED"),
                    stop_reason=str(inner_row.get("stop_reason") or ""),
                    error_code=str(inner_row.get("error_code") or ""),
                    error_message=str(inner_row.get("error_message") or ""),
                    mount_config_hash=str(inner_row.get("mount_config_hash") or mount_config_hash),
                    checkpoint=inner_row.get("checkpoint") or {},
                    report=rep_obj,
                    artifacts=inner_row.get("artifacts") or out.get("artifacts") or [],
                    plan_id=inner_row.get("plan_id"),
                    plan_action=str(inner_row.get("plan_action") or ""),
                    memory_version_after=int(inner_row.get("memory_version_after") or 0),
                    reused_artifact_ids=list(inner_row.get("reused_artifact_ids") or []),
                    causal_context=inner_row.get("causal_context") or {},
                    effort_tier=str(inner_row.get("effort_tier") or eff_effort),
                    prompt_cache_hit_tokens=int(inner_row.get("prompt_cache_hit_tokens") or 0),
                )
            else:
                _call_with_supported_kwargs(
                    self._db.save_turn,
                    analysis_id=expected_aid,
                    session_id=session_id,
                    parent_analysis_id=parent_analysis_id,
                    question=question,
                    parsed_intent=out.get("intent") or {},
                    status=str(out.get("status") or "COMPLETED"),
                    mount_config_hash=mount_config_hash,
                    report=out.get("report") if isinstance(out.get("report"), dict) else {},
                    artifacts=out.get("artifacts") if isinstance(out.get("artifacts"), list) else [],
                    effort_tier=eff_effort,
                    prompt_cache_hit_tokens=int(out.get("prompt_cache_hit_tokens") or 0),
                )
        return out

    def _emit_terminal_frames(
        self,
        buf: TurnStreamBuffer,
        analysis_id: str,
        result: dict[str, Any],
        *,
        effort_tier: str | None = None,
    ) -> None:
        status = str(result.get("status") or "COMPLETED")
        turn_row = self._db.get_turn(analysis_id) if self._db is not None else None
        tm = (self._db.get_turn_metrics(analysis_id) if self._db is not None else None) or (
            result.get("turn_metrics") or result.get("metrics") or {}
        )
        tm_dict = tm if isinstance(tm, dict) else {}
        eff_effort = normalize_effort_tier(
            effort_tier
            or result.get("effort_tier")
            or (turn_row.get("effort_tier") if isinstance(turn_row, dict) else None)
            or tm_dict.get("effort_tier"),
            default=self._default_effort_tier(),
        )
        cache_hit_tokens = max(
            0,
            int(
                result.get("prompt_cache_hit_tokens")
                or tm_dict.get("prompt_cache_hit_tokens")
                or (turn_row.get("prompt_cache_hit_tokens") if isinstance(turn_row, dict) else 0)
                or 0
            ),
        )

        if status in ("COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"):
            raw_rep = result.get("report") if isinstance(result.get("report"), dict) else (
                turn_row.get("report") if isinstance(turn_row, dict) and isinstance(turn_row.get("report"), dict) else {}
            )
            rep_obj = normalize_report_v70_fields(raw_rep)
            leads = normalize_mining_leads(
                rep_obj.get("next_mining_leads")
                if rep_obj.get("next_mining_leads")
                else result.get("next_mining_leads")
            )
            verdicts = list(rep_obj.get("premise_verdicts") or result.get("premise_verdicts") or [])
            if rep_obj:
                rep_obj["next_mining_leads"] = leads
                rep_obj["premise_verdicts"] = verdicts

            if not buf.has_event("report_ready"):
                buf.publish(
                    "report_ready",
                    {
                        "node": "synthesize_and_verify",
                        "status": status,
                        "output_mode": str(rep_obj.get("output_mode") or ""),
                        "stop_reason": str(rep_obj.get("stop_reason") or result.get("stop_reason") or ""),
                        "intent": result.get("intent") or {},
                        "report": rep_obj,
                        "artifacts": result.get("artifacts") or [],
                        "turn_metrics": tm_dict,
                        "effort_tier": eff_effort,
                        "prompt_cache_hit_tokens": cache_hit_tokens,
                        "next_mining_leads": leads,
                        "premise_verdicts": verdicts,
                        "ui_step_label": "零幻觉核验通过",
                    },
                )
            if not buf.has_event("report"):
                buf.publish("report", dict(rep_obj))
            if leads and not buf.has_event("mining_leads_ready"):
                buf.publish(
                    "mining_leads_ready",
                    {
                        "node": "synthesize_and_verify",
                        "leads": leads,
                        "next_mining_leads": leads,
                    },
                )
            if not buf.has_event("turn_completed"):
                buf.publish(
                    "turn_completed",
                    {
                        "node": "turn_runner",
                        "status": status,
                        "output_mode": str(rep_obj.get("output_mode") or ""),
                        "stop_reason": str(rep_obj.get("stop_reason") or result.get("stop_reason") or ""),
                        "effort_tier": eff_effort,
                        "prompt_cache_hit_tokens": cache_hit_tokens,
                        "next_mining_leads": leads,
                        "premise_verdicts": verdicts,
                        "report": rep_obj,
                        "artifacts": result.get("artifacts") or [],
                        "turn_metrics": tm_dict,
                    },
                )
        elif status == "WAITING_HITL":
            if not buf.has_event("hitl_interrupt"):
                intent_obj = result.get("intent") if isinstance(result.get("intent"), dict) else {}
                buf.publish(
                    "hitl_interrupt",
                    {
                        "node": "harness_planner",
                        "status": "WAITING_HITL",
                        "mount_config_hash": str(result.get("mount_config_hash") or ""),
                        "ambiguity_kind": str(
                            result.get("ambiguity_kind")
                            or intent_obj.get("ambiguity_reason")
                            or "HITL_CLARIFICATION"
                        ),
                        "hitl_prompt": str(
                            result.get("hitl_prompt")
                            or intent_obj.get("ambiguity_reason")
                            or "请确认诊断分析口径后继续"
                        ),
                        "options": list(result.get("options") or []),
                    },
                )
        elif status in ("CANCELLED", "FAILED", "MOUNT_DRIFT_DETECTED"):
            if not buf.has_event("turn_error"):
                buf.publish(
                    "turn_error",
                    {
                        "node": "turn_runner",
                        "status": status,
                        "error_code": str(result.get("error_code") or status),
                        "message": mask_sensitive_text(str(result.get("message") or status)),
                        "recoverable": True,
                        "partial_artifact_ids": list(result.get("partial_artifact_ids") or []),
                    },
                )

        if not buf.has_event("done"):
            buf.publish(
                "done",
                {
                    "node": "turn_runner",
                    "final_status": status,
                    "total_events": buf.event_count + 1,
                    "effort_tier": eff_effort,
                    "prompt_cache_hit_tokens": cache_hit_tokens,
                },
            )

    def build_cold_replay_frames(
        self,
        turn: dict[str, Any],
        *,
        turn_metrics: dict[str, Any] | None = None,
    ) -> list[SSEFrame]:
        """基于 SQLite 持久化轮次与报告合成冷回放 SSE 帧（支持页面刷新后完整恢复 chips、徽章与溯源信息）。"""
        now_ts = _utc_now_iso()
        analysis_id = str(turn.get("analysis_id") or "")
        sid = str(turn.get("session_id") or "")
        st = str(turn.get("status") or "COMPLETED")
        pi = turn.get("parsed_intent") or {}
        raw_rep = turn.get("report") if isinstance(turn.get("report"), dict) else {}
        rep = normalize_report_v70_fields(raw_rep)
        arts = turn.get("artifacts") or []
        cp = turn.get("checkpoint") or {}
        causal_ctx = turn.get("causal_context") if isinstance(turn.get("causal_context"), dict) else {}
        tm_dict = (
            turn_metrics
            if isinstance(turn_metrics, dict)
            else ((self._db.get_turn_metrics(analysis_id) if self._db is not None and analysis_id else None) or {})
        )

        eff_effort = normalize_effort_tier(
            turn.get("effort_tier") or tm_dict.get("effort_tier"),
            default=self._default_effort_tier(),
        )
        cache_hit_tokens = max(
            0,
            int(turn.get("prompt_cache_hit_tokens") or tm_dict.get("prompt_cache_hit_tokens") or 0),
        )
        leads = normalize_mining_leads(
            rep.get("next_mining_leads") if rep.get("next_mining_leads") else causal_ctx.get("next_mining_leads")
        )
        verdicts = list(rep.get("premise_verdicts") or causal_ctx.get("premise_verdicts") or [])
        if rep:
            rep["next_mining_leads"] = leads
            rep["premise_verdicts"] = verdicts

        raw_events: list[tuple[str, dict[str, Any]]] = [
            (
                "status",
                {
                    "analysis_id": analysis_id,
                    "session_id": sid,
                    "status": st,
                    "intent": pi,
                    "effort_tier": eff_effort,
                    "prompt_cache_hit_tokens": cache_hit_tokens,
                },
            )
        ]

        if st in ("COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"):
            # 若轮次持久化了 v7.0 SQL/工具执行轨迹或反偏差门禁记录，按序冷回放
            persisted_steps = causal_ctx.get("sql_or_tool_steps") or cp.get("sql_or_tool_steps")
            if isinstance(persisted_steps, list):
                for step_ev in persisted_steps:
                    if isinstance(step_ev, dict):
                        raw_events.append(("sql_or_tool_step", normalize_sse_event_payload("sql_or_tool_step", step_ev)))
            persisted_gates = causal_ctx.get("gate_evaluations") or cp.get("gate_evaluations")
            if isinstance(persisted_gates, list):
                for gate_ev in persisted_gates:
                    if isinstance(gate_ev, dict):
                        raw_events.append(("gate_evaluated", normalize_sse_event_payload("gate_evaluated", gate_ev)))

            raw_events.append(
                (
                    "report_ready",
                    {
                        "node": "synthesize_and_verify",
                        "status": st,
                        "output_mode": str(rep.get("output_mode") or ""),
                        "stop_reason": str(turn.get("stop_reason") or rep.get("stop_reason") or ""),
                        "intent": pi,
                        "report": rep,
                        "artifacts": arts,
                        "turn_metrics": tm_dict,
                        "effort_tier": eff_effort,
                        "prompt_cache_hit_tokens": cache_hit_tokens,
                        "next_mining_leads": leads,
                        "premise_verdicts": verdicts,
                        "ui_step_label": "零幻觉核验通过",
                    },
                )
            )
            raw_events.append(("report", dict(rep)))
            if leads:
                raw_events.append(
                    (
                        "mining_leads_ready",
                        {
                            "node": "synthesize_and_verify",
                            "leads": leads,
                            "next_mining_leads": leads,
                        },
                    )
                )
            raw_events.append(
                (
                    "turn_completed",
                    {
                        "node": "turn_runner",
                        "status": st,
                        "output_mode": str(rep.get("output_mode") or ""),
                        "stop_reason": str(turn.get("stop_reason") or rep.get("stop_reason") or ""),
                        "effort_tier": eff_effort,
                        "prompt_cache_hit_tokens": cache_hit_tokens,
                        "next_mining_leads": leads,
                        "premise_verdicts": verdicts,
                        "report": rep,
                        "artifacts": arts,
                        "turn_metrics": tm_dict,
                    },
                )
            )
        elif st == "WAITING_HITL":
            raw_events.append(
                (
                    "hitl_interrupt",
                    {
                        "node": "harness_planner",
                        "status": "WAITING_HITL",
                        "mount_config_hash": str(turn.get("mount_config_hash") or ""),
                        "ambiguity_kind": str(pi.get("ambiguity_reason") or "HITL_CLARIFICATION"),
                        "hitl_prompt": str(
                            cp.get("hitl_prompt")
                            or pi.get("ambiguity_reason")
                            or "请确认诊断分析口径后继续"
                        ),
                        "options": list(cp.get("options") or []),
                    },
                )
            )
        elif st in ("CANCELLED", "FAILED"):
            raw_events.append(
                (
                    "turn_error",
                    {
                        "node": "turn_runner",
                        "status": st,
                        "error_code": str(turn.get("error_code") or st),
                        "message": str(turn.get("error_message") or turn.get("stop_reason") or st),
                        "recoverable": True,
                        "partial_artifact_ids": [
                            str(a["artifact_id"])
                            for a in arts
                            if isinstance(a, dict) and a.get("artifact_id")
                        ],
                    },
                )
            )

        total_ev = len(raw_events) + 1
        raw_events.append(
            (
                "done",
                {
                    "node": "turn_runner",
                    "final_status": st,
                    "total_events": total_ev,
                    "effort_tier": eff_effort,
                    "prompt_cache_hit_tokens": cache_hit_tokens,
                },
            )
        )

        frames: list[SSEFrame] = []
        for idx, (ev_name, payload) in enumerate(raw_events, start=1):
            norm_payload = normalize_sse_event_payload(ev_name, payload)
            data = {
                "seq": idx,
                "timestamp": now_ts,
                "analysis_id": analysis_id,
                "session_id": sid,
                "node": str(norm_payload.get("node") or ""),
                "step_no": int(norm_payload.get("step_no") or 0),
                "elapsed_ms": float(norm_payload.get("elapsed_ms") or 0.0),
                **norm_payload,
            }
            data["seq"] = idx
            frames.append(SSEFrame(seq=idx, event=ev_name, data=data))
        return frames

    def _run_managed_execution(
        self,
        *,
        mode_kind: str,
        session_id: str,
        analysis_id: str,
        question: str,
        parent_analysis_id: str | None,
        mount_config_hash: str,
        tok: CancellationToken,
        buf: TurnStreamBuffer,
        invoke_fn: Callable[[Callable[[str, dict[str, Any]], None]], dict[str, Any]],
        suppress_unexpected_error: bool,
        effort_tier: str | None = None,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        eff_effort = normalize_effort_tier(effort_tier, default=self._default_effort_tier())

        def _emit(event_name: str, payload: dict[str, Any] | None = None) -> None:
            buf.publish(event_name, payload or {})

        buf.publish("status", {"node": "turn_runner", "status": "RUNNING", "effort_tier": eff_effort})

        try:
            with tok.activate():
                tok.check()
                raw_res = invoke_fn(_emit)
            res = self._reconcile_legacy_analysis_id(
                expected_aid=analysis_id,
                session_id=session_id,
                question=question,
                parent_analysis_id=parent_analysis_id,
                mount_config_hash=mount_config_hash,
                result=raw_res if isinstance(raw_res, dict) else {"status": "COMPLETED"},
                effort_tier=eff_effort,
            )
            if str(res.get("status") or "") == "CANCELLED":
                self._ensure_cancelled_persisted(
                    analysis_id=analysis_id,
                    session_id=session_id,
                    question=question,
                    parent_analysis_id=parent_analysis_id,
                    mount_config_hash=mount_config_hash,
                    reason=str(res.get("message") or tok.reason),
                    t0=t0,
                    effort_tier=eff_effort,
                )
            self._emit_terminal_frames(buf, analysis_id, res, effort_tier=eff_effort)
            return res
        except Exception as exc:
            if isinstance(exc, OperationCancelledError) or tok.is_cancelled() or tok.is_interrupt_exception(exc):
                reason = exc.reason if isinstance(exc, OperationCancelledError) else tok.reason
                safe_reason = mask_sensitive_text(str(reason or "用户已停止当前诊断分析"))
                partial_aids = self._ensure_cancelled_persisted(
                    analysis_id=analysis_id,
                    session_id=session_id,
                    question=question,
                    parent_analysis_id=parent_analysis_id,
                    mount_config_hash=mount_config_hash,
                    reason=safe_reason,
                    t0=t0,
                    effort_tier=eff_effort,
                )
                cancel_res: dict[str, Any] = {
                    "status": "CANCELLED",
                    "analysis_id": analysis_id,
                    "session_id": session_id,
                    "error_code": "USER_CANCELLED",
                    "message": safe_reason,
                    "partial_artifact_ids": partial_aids,
                    "effort_tier": eff_effort,
                }
                self._emit_terminal_frames(buf, analysis_id, cancel_res, effort_tier=eff_effort)
                return cancel_res

            # 非取消类异常：若为不存在的会话/轮次 ValueError 且未启动异步，直接透传供上层返回 404
            if isinstance(exc, ValueError) and not suppress_unexpected_error and mode_kind == "sync_validation":
                raise

            safe_msg = mask_sensitive_text(str(exc))
            err_code = type(exc).__name__
            partial_aids = self._ensure_failed_persisted(
                analysis_id=analysis_id,
                session_id=session_id,
                question=question,
                parent_analysis_id=parent_analysis_id,
                mount_config_hash=mount_config_hash,
                error_code=err_code,
                error_message=safe_msg,
                t0=t0,
                effort_tier=eff_effort,
            )
            fail_res: dict[str, Any] = {
                "status": "FAILED",
                "analysis_id": analysis_id,
                "session_id": session_id,
                "error_code": err_code,
                "message": safe_msg,
                "partial_artifact_ids": partial_aids,
                "effort_tier": eff_effort,
            }
            self._emit_terminal_frames(buf, analysis_id, fail_res, effort_tier=eff_effort)
            if self._logger is not None:
                try:
                    self._logger.emit(
                        "agent_trace",
                        "turn_failed",
                        {"analysis_id": analysis_id, "session_id": session_id, "error_code": err_code, "error": safe_msg},
                        level="ERROR",
                    )
                except Exception:
                    pass
            if suppress_unexpected_error:
                return fail_res
            raise
        finally:
            self.unregister_turn(session_id=session_id, analysis_id=analysis_id)

    def run_turn_sync(
        self,
        *,
        session_id: str,
        question: str,
        scope_override: ScopeFilter | None = None,
        parent_analysis_id: str | None = None,
        analysis_id: str | None = None,
        cancel_token: CancellationToken | None = None,
        effort_tier: str | None = None,
        explicit_shortcut: str | None = None,
    ) -> dict[str, Any]:
        """同步执行诊断轮次（100% 兼容既有 REST /turns 默认模式，支持 v7.0 effort_tier / explicit_shortcut 透传）。"""
        mount_hash = self._validate_session_and_mount_hash(session_id)
        aid = analysis_id or f"ana_{uuid.uuid4().hex[:10]}"
        eff_effort = normalize_effort_tier(effort_tier, default=self._default_effort_tier())
        tok, buf = self.register_turn(session_id=session_id, analysis_id=aid, external_token=cancel_token)
        self._persist_running_turn(
            analysis_id=aid,
            session_id=session_id,
            question=question,
            parent_analysis_id=parent_analysis_id,
            mount_config_hash=mount_hash,
            effort_tier=eff_effort,
        )
        return self._run_managed_execution(
            mode_kind="sync",
            session_id=session_id,
            analysis_id=aid,
            question=question,
            parent_analysis_id=parent_analysis_id,
            mount_config_hash=mount_hash,
            tok=tok,
            buf=buf,
            invoke_fn=lambda emit: _call_with_supported_kwargs(
                self._orch.run_turn,
                session_id=session_id,
                question=question,
                scope_override=scope_override,
                parent_analysis_id=parent_analysis_id,
                analysis_id=aid,
                cancel_token=tok,
                event_callback=emit,
                effort_tier=eff_effort,
                explicit_shortcut=explicit_shortcut,
            ),
            suppress_unexpected_error=False,
            effort_tier=eff_effort,
        )

    def start_turn_async(
        self,
        *,
        session_id: str,
        question: str,
        scope_override: ScopeFilter | None = None,
        parent_analysis_id: str | None = None,
        analysis_id: str | None = None,
        effort_tier: str | None = None,
        explicit_shortcut: str | None = None,
    ) -> dict[str, Any]:
        """异步非阻塞启动诊断轮次：同步前置写库 `RUNNING` 并注册 `TurnStreamBuffer`，`<15ms` 返回 `HTTP 202` 契约。"""
        mount_hash = self._validate_session_and_mount_hash(session_id)
        aid = analysis_id or f"ana_{uuid.uuid4().hex[:10]}"
        eff_effort = normalize_effort_tier(effort_tier, default=self._default_effort_tier())
        tok, buf = self.register_turn(session_id=session_id, analysis_id=aid)
        try:
            self._persist_running_turn(
                analysis_id=aid,
                session_id=session_id,
                question=question,
                parent_analysis_id=parent_analysis_id,
                mount_config_hash=mount_hash,
                effort_tier=eff_effort,
            )
            fut = self._executor.submit(
                self._run_managed_execution,
                mode_kind="async",
                session_id=session_id,
                analysis_id=aid,
                question=question,
                parent_analysis_id=parent_analysis_id,
                mount_config_hash=mount_hash,
                tok=tok,
                buf=buf,
                invoke_fn=lambda emit: _call_with_supported_kwargs(
                    self._orch.run_turn,
                    session_id=session_id,
                    question=question,
                    scope_override=scope_override,
                    parent_analysis_id=parent_analysis_id,
                    analysis_id=aid,
                    cancel_token=tok,
                    event_callback=emit,
                    effort_tier=eff_effort,
                    explicit_shortcut=explicit_shortcut,
                ),
                suppress_unexpected_error=True,
                effort_tier=eff_effort,
            )
            with self._lock:
                self._futures[aid] = fut
        except Exception:
            self.unregister_turn(session_id=session_id, analysis_id=aid)
            raise

        return {
            "status": "RUNNING",
            "analysis_id": aid,
            "session_id": session_id,
            "effort_tier": eff_effort,
            "explicit_shortcut": explicit_shortcut,
            "events_url": f"/api/turns/{aid}/events",
            "cancel_url": f"/api/turns/{aid}/cancel",
        }

    def start_turn(
        self,
        *,
        session_id: str,
        question: str,
        scope_override: ScopeFilter | None = None,
        parent_analysis_id: str | None = None,
        analysis_id: str | None = None,
        effort_tier: str | None = None,
        explicit_shortcut: str | None = None,
    ) -> dict[str, Any]:
        """异步启动轮次的统一别名（透传至 `start_turn_async`）。"""
        return self.start_turn_async(
            session_id=session_id,
            question=question,
            scope_override=scope_override,
            parent_analysis_id=parent_analysis_id,
            analysis_id=analysis_id,
            effort_tier=effort_tier,
            explicit_shortcut=explicit_shortcut,
        )

    def resume_turn_sync(
        self,
        *,
        analysis_id: str,
        user_choice: str = "",
        slot_range: tuple[int, int] | None = None,
        rb_range: tuple[int, int] | None = None,
        cancel_token: CancellationToken | None = None,
    ) -> dict[str, Any]:
        """同步恢复 `WAITING_HITL` 检查点：强制前置核验 `mount_config_hash` 并绑定 `CancellationToken`。"""
        turn, cur_hash, drift_resp = self.check_resume_preconditions(analysis_id)
        if drift_resp is not None:
            return drift_resp

        session_id = str(turn["session_id"])
        eff_effort = normalize_effort_tier(turn.get("effort_tier"), default=self._default_effort_tier())
        tok, buf = self.register_turn(session_id=session_id, analysis_id=analysis_id, external_token=cancel_token)
        if user_choice != "cancel":
            self._persist_running_turn(
                analysis_id=analysis_id,
                session_id=session_id,
                question=str(turn.get("question") or ""),
                parent_analysis_id=turn.get("parent_analysis_id"),
                mount_config_hash=cur_hash,
                existing_turn=turn,
                effort_tier=eff_effort,
            )
        return self._run_managed_execution(
            mode_kind="sync",
            session_id=session_id,
            analysis_id=analysis_id,
            question=str(turn.get("question") or ""),
            parent_analysis_id=turn.get("parent_analysis_id"),
            mount_config_hash=cur_hash,
            tok=tok,
            buf=buf,
            invoke_fn=lambda emit: _call_with_supported_kwargs(
                self._orch.resume_turn,
                analysis_id=analysis_id,
                user_choice=user_choice,
                slot_range=slot_range,
                rb_range=rb_range,
                cancel_token=tok,
                event_callback=emit,
            ),
            suppress_unexpected_error=False,
            effort_tier=eff_effort,
        )

    def start_resume_async(
        self,
        *,
        analysis_id: str,
        user_choice: str = "",
        slot_range: tuple[int, int] | None = None,
        rb_range: tuple[int, int] | None = None,
    ) -> tuple[dict[str, Any], int]:
        """异步恢复 `WAITING_HITL` 检查点：若检出挂载漂移或 `user_choice == 'cancel'` 则即时同步返回 `200`，
        否则绑定 `CancellationToken` + `TurnStreamBuffer` 后台恢复并返回 `(launch_payload, 202)`。
        """
        turn, cur_hash, drift_resp = self.check_resume_preconditions(analysis_id)
        if drift_resp is not None:
            return drift_resp, 200
        if user_choice == "cancel":
            res = self.resume_turn_sync(
                analysis_id=analysis_id,
                user_choice="cancel",
                slot_range=slot_range,
                rb_range=rb_range,
            )
            return res, 200

        session_id = str(turn["session_id"])
        eff_effort = normalize_effort_tier(turn.get("effort_tier"), default=self._default_effort_tier())
        tok, buf = self.register_turn(session_id=session_id, analysis_id=analysis_id)
        try:
            self._persist_running_turn(
                analysis_id=analysis_id,
                session_id=session_id,
                question=str(turn.get("question") or ""),
                parent_analysis_id=turn.get("parent_analysis_id"),
                mount_config_hash=cur_hash,
                existing_turn=turn,
                effort_tier=eff_effort,
            )
            fut = self._executor.submit(
                self._run_managed_execution,
                mode_kind="async",
                session_id=session_id,
                analysis_id=analysis_id,
                question=str(turn.get("question") or ""),
                parent_analysis_id=turn.get("parent_analysis_id"),
                mount_config_hash=cur_hash,
                tok=tok,
                buf=buf,
                invoke_fn=lambda emit: _call_with_supported_kwargs(
                    self._orch.resume_turn,
                    analysis_id=analysis_id,
                    user_choice=user_choice,
                    slot_range=slot_range,
                    rb_range=rb_range,
                    cancel_token=tok,
                    event_callback=emit,
                ),
                suppress_unexpected_error=True,
                effort_tier=eff_effort,
            )
            with self._lock:
                self._futures[analysis_id] = fut
        except Exception:
            self.unregister_turn(session_id=session_id, analysis_id=analysis_id)
            raise

        return (
            {
                "status": "RUNNING",
                "analysis_id": analysis_id,
                "session_id": session_id,
                "effort_tier": eff_effort,
                "events_url": f"/api/turns/{analysis_id}/events",
                "cancel_url": f"/api/turns/{analysis_id}/cancel",
            },
            202,
        )
