"""工具运行时上下文、四联 Artifact 注册中心、缓存指纹与 logs/tool_exec.jsonl 数据探针。"""

from __future__ import annotations

import contextvars
import hashlib
import json
import re
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from ..config import AppSettings
from ..data.metadata_db import MetadataDB
from ..knowledge.catalog import KnowledgeCatalog
from ..knowledge.store import HybridKnowledgeStore
from ..logging_ctx import StructuredLogger
from ..reporting.chart_html import render_chart_html
from ..schemas import (
    ChartSpec,
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
    safe_json_dumps,
)


class _TurnCacheHitTracker:
    """单轮次线程/协程安全的 RAM 查询缓存命中计数器（按 ToolRuntime 实例键隔离，跨 LangGraph copy_context 共享）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._hits_by_rt: dict[int, int] = {}

    def increment(self, rt_key: int | None = None) -> int:
        key = 0 if rt_key is None else rt_key
        with self._lock:
            nxt = self._hits_by_rt.get(key, 0) + 1
            self._hits_by_rt[key] = nxt
            return nxt

    def reset_for(self, rt_key: int | None = None) -> None:
        with self._lock:
            if rt_key is None:
                self._hits_by_rt.clear()
            else:
                self._hits_by_rt[rt_key] = 0

    def get_for(self, rt_key: int | None = None) -> int:
        with self._lock:
            if rt_key is None:
                return sum(self._hits_by_rt.values())
            return self._hits_by_rt.get(rt_key, 0)


_CTX_TURN_CACHE_HITS: contextvars.ContextVar[_TurnCacheHitTracker | None] = contextvars.ContextVar(
    "turn_cache_hits",
    default=None,
)


class _TurnCacheHitScope:
    def __init__(
        self,
        tracker: _TurnCacheHitTracker,
        token: contextvars.Token[_TurnCacheHitTracker | None],
        rt_key: int | None = None,
    ) -> None:
        self._tracker = tracker
        self._token: contextvars.Token[_TurnCacheHitTracker | None] | None = token
        self._rt_key = rt_key

    def get_hits(self) -> int:
        return self._tracker.get_for(self._rt_key)

    def __enter__(self) -> _TurnCacheHitScope:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._token is not None:
            _CTX_TURN_CACHE_HITS.reset(self._token)
            self._token = None


def start_turn_cache_hit_scope() -> _TurnCacheHitScope:
    """开启独立的 contextvars 轮次级 RAM 缓存命中统计作用域。"""
    tracker = _TurnCacheHitTracker()
    token = _CTX_TURN_CACHE_HITS.set(tracker)
    return _TurnCacheHitScope(tracker, token)


def get_turn_cache_hits() -> int:
    """获取当前 contextvars 轮次作用域内累计的 RAM 缓存命中总数。"""
    tracker = _CTX_TURN_CACHE_HITS.get()
    return tracker.get_for(None) if tracker is not None else 0


def compute_query_fingerprint(payload: dict[str, Any]) -> str:
    """锚定不可变 dataset_id 的查询缓存指纹（重命名数据集/别名不失效缓存）。"""
    raw = safe_json_dumps(payload, sort_keys=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def compute_semantic_fingerprint(
    *,
    tool_name: str,
    op: str,
    dataset_ids: list[str],
    metrics: list[str],
    evidence_type: EvidenceType,
    drill_level: DrillLevel,
    scope: ScopeFilter | None = None,
) -> str:
    payload = {
        "tool": tool_name,
        "op": op,
        "ds": sorted(dataset_ids),
        "metrics": sorted(metrics),
        "ev": evidence_type.value,
        "grain": drill_level.value,
        "scope": scope.model_dump() if scope else {},
    }
    return hashlib.sha256(safe_json_dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()[:16]


_WALL_HMS_RE = re.compile(r"^\s*(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?\s*$")


def _parse_wall_hms_to_seconds(hms: str | None) -> float | None:
    if not hms:
        return None
    m = _WALL_HMS_RE.match(str(hms))
    if not m:
        return None
    hh = int(m.group(1))
    mm = int(m.group(2))
    ss = int(m.group(3) or 0)
    frac = float(f"0.{m.group(4)}") if m.group(4) else 0.0
    return hh * 3600.0 + mm * 60.0 + ss + frac


def extract_scope_time_bounds(scope: ScopeFilter | None) -> tuple[str, float, float] | None:
    """提取 ScopeFilter 的规范化时间窗区间坐标 (`('slot', lo, hi)` 或 `('wall', t0_s, t1_s)`，含跨午夜回绕)。"""
    if scope is None:
        return None
    if scope.slot_range is not None:
        s0, s1 = scope.slot_range
        lo = float(min(int(s0), int(s1)))
        hi = float(max(int(s0), int(s1)))
        return ("slot", lo, hi)
    if scope.wall_time_range is not None:
        t0 = _parse_wall_hms_to_seconds(scope.wall_time_range[0])
        t1 = _parse_wall_hms_to_seconds(scope.wall_time_range[1])
        if t0 is not None and t1 is not None:
            if t1 < t0:
                t1 += 86400.0
            return ("wall", float(t0), float(t1))
    return None


class ZoomInvariantFingerprint(str):
    """兼容纯 str 的变焦不变量语义指纹（继承 str.__eq__/__hash__），额外携带 window_bounds 供 SemanticDedupGuard 区分平移窗口。"""

    __slots__ = ("window_bounds",)
    window_bounds: tuple[str, float, float] | None

    def __new__(
        cls,
        value: str,
        window_bounds: tuple[str, float, float] | None = None,
    ) -> ZoomInvariantFingerprint:
        obj = super().__new__(cls, value)
        obj.window_bounds = window_bounds
        return obj


def compute_zoom_invariant_semantic_fingerprint(
    *,
    tool_name: str,
    op: str = "",
    dataset_ids: list[str] | None = None,
    metrics: list[str] | None = None,
    evidence_type: EvidenceType | str = "",
    drill_level: DrillLevel | str = DrillLevel.CELL,
    scope: ScopeFilter | None = None,
) -> ZoomInvariantFingerprint:
    """构造剥离时间缩放维度（slot_range / wall_time_range）的变焦不变量语义指纹，供 SemanticDedupGuard 前置变焦与平移判重。"""
    entity_scope: dict[str, Any] = {}
    if scope is not None:
        dumped = scope.model_dump()
        dumped.pop("slot_range", None)
        dumped.pop("wall_time_range", None)
        entity_scope = dumped
    ev_val = evidence_type.value if isinstance(evidence_type, EvidenceType) else str(evidence_type)
    grain_val = drill_level.value if isinstance(drill_level, DrillLevel) else str(drill_level)
    payload = {
        "tool": tool_name,
        "op": op,
        "ds": sorted(dataset_ids or []),
        "metrics": sorted(metrics or []),
        "ev": ev_val,
        "grain": grain_val,
        "entity_scope": entity_scope,
    }
    digest = hashlib.sha256(safe_json_dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()[:16]
    return ZoomInvariantFingerprint(digest, window_bounds=extract_scope_time_bounds(scope))


class ToolRuntime:
    """汇聚 Layer 1/2 依赖的共享运行时对象，供 CLI、Agent 与 FastAPI 共同调用。"""

    def __init__(
        self,
        settings: AppSettings,
        db: MetadataDB | None = None,
        catalog: KnowledgeCatalog | None = None,
    ) -> None:
        self.settings = settings
        self.settings.ensure_dirs()
        self.db = db or MetadataDB(settings.sqlite_path)
        self.catalog = catalog or KnowledgeCatalog(settings.knowledge_dir)
        self.knowledge_store = HybridKnowledgeStore(self.catalog)
        self.logger = StructuredLogger(settings.logs_dir)
        self._cache: dict[str, ToolArtifact] = {}
        self._cache_lock = threading.Lock()
        self._total_cache_hits: int = 0

    @property
    def total_cache_hits(self) -> int:
        with self._cache_lock:
            return self._total_cache_hits

    def reset_turn_cache_hits(self) -> _TurnCacheHitScope:
        """重置/开启当前执行上下文中针对本 ToolRuntime 的轮次级缓存命中计数。"""
        prev = _CTX_TURN_CACHE_HITS.get()
        tracker = _TurnCacheHitTracker()
        if prev is not None:
            # 拷贝同一上下文中其他 ToolRuntime 实例的计数，仅重置当前实例
            with prev._lock:
                for k, v in prev._hits_by_rt.items():
                    if k != id(self):
                        tracker._hits_by_rt[k] = v
        token = _CTX_TURN_CACHE_HITS.set(tracker)
        return _TurnCacheHitScope(tracker, token, rt_key=id(self))

    def turn_cache_hit_scope(self) -> _TurnCacheHitScope:
        """返回可配合 `with rt.turn_cache_hit_scope():` 使用的轮次缓存统计作用域。"""
        return self.reset_turn_cache_hits()

    def get_turn_cache_hits(self) -> int:
        """返回当前轮次上下文中本 ToolRuntime 的 RAM query_fingerprint 缓存命中次数。"""
        tracker = _CTX_TURN_CACHE_HITS.get()
        if tracker is None:
            return 0
        return tracker.get_for(id(self))

    def _record_cache_hit(self, art: ToolArtifact, query_fp: str, *, emit_log: bool = True) -> None:
        tracker = _CTX_TURN_CACHE_HITS.get()
        if tracker is None:
            tracker = _TurnCacheHitTracker()
            _CTX_TURN_CACHE_HITS.set(tracker)
        tracker.increment(id(self))
        with self._cache_lock:
            self._total_cache_hits += 1
        if emit_log:
            self.logger.emit(
                "tool_exec",
                "tool_executed",
                {
                    "artifact_id": art.artifact_id,
                    "tool_name": art.tool_name,
                    "op": str((art.summary_dict or {}).get("op") or art.tool_name),
                    "evidence_type": art.evidence_type.value,
                    "query_fingerprint": query_fp,
                    "latency_ms": 0.0,
                    "cache_hit": True,
                    "scanned_rows": 0,
                    "sql_rejected": False,
                    "unmapped_fields_queried": [],
                    "suspected_sentinels_hit": [],
                },
            )

    def get_dataset_labels(
        self, dataset_ids: list[str], mounts: list[SessionDatasetMount] | None = None
    ) -> dict[str, str]:
        mount_map = {m.dataset_id: m for m in (mounts or [])}
        labels: dict[str, str] = {}
        for did in dataset_ids:
            m = mount_map.get(did)
            if m and m.alias_in_session:
                labels[did] = m.alias_in_session
            else:
                ds = self.db.get_dataset(did)
                labels[did] = ds.display_name if ds else did
        return labels

    def peek_cached(self, query_fp: str) -> ToolArtifact | None:
        """只读窥探进程内缓存，不递增命中计数。"""
        with self._cache_lock:
            return self._cache.get(query_fp)

    def get_cached(self, query_fp: str, *, record_hit: bool = True) -> ToolArtifact | None:
        with self._cache_lock:
            art = self._cache.get(query_fp)
        if art is not None and record_hit:
            self._record_cache_hit(art, query_fp, emit_log=True)
        return art

    def get_cached_artifact(self, query_fp: str, *, record_hit: bool = True) -> ToolArtifact | None:
        """按 query_fingerprint 检索缓存产物并在命中时自动累加当前轮次 cache_hits。"""
        return self.get_cached(query_fp, record_hit=record_hit)

    def check_or_get_cached(self, query_fp: str) -> tuple[ToolArtifact | None, bool]:
        """检查并获取缓存产物，返回 `(artifact_or_none, is_cache_hit)` 二元组。"""
        art = self.get_cached(query_fp, record_hit=True)
        return art, (art is not None)

    def load_artifact(self, artifact_id: str) -> ToolArtifact | None:
        summary_path = self.settings.artifacts_dir / artifact_id / "summary.json"
        if not summary_path.exists():
            return None
        return ToolArtifact.model_validate_json(summary_path.read_text(encoding="utf-8"))

    def load_chart_spec(self, artifact_id: str) -> dict[str, Any] | None:
        spec_path = self.settings.artifacts_dir / artifact_id / "chart_spec.json"
        if not spec_path.exists():
            return None
        return json.loads(spec_path.read_text(encoding="utf-8"))

    def register_artifact(
        self,
        *,
        tool_name: str,
        op: str,
        evidence_type: EvidenceType,
        grain: DrillLevel,
        coverage_status: str,
        query_fingerprint: str,
        semantic_fingerprint: str,
        row_count: int,
        brief_highlights: str,
        summary_dict: dict[str, Any],
        claimable_metrics: dict[str, ClaimableMetric] | None = None,
        sample_rows: list[dict[str, Any]] | None = None,
        units: dict[str, str] | None = None,
        limitations: list[str] | None = None,
        chart_spec: ChartSpec | None = None,
        latency_ms: float = 0.0,
        cache_hit: bool = False,
        unmapped_fields_queried: list[str] | None = None,
        suspected_sentinels_hit: list[dict[str, Any]] | None = None,
        sql_rejected: bool = False,
    ) -> ToolArtifact:
        art_id = f"art_{uuid.uuid4().hex[:10]}"
        art_dir = self.settings.artifacts_dir / art_id
        art_dir.mkdir(parents=True, exist_ok=True)

        summary_path = art_dir / "summary.json"
        chart_spec_path: Path | None = None
        chart_html_path: Path | None = None

        if chart_spec is not None:
            chart_spec = chart_spec.model_copy(update={"artifact_id": art_id})
            chart_spec_path = art_dir / "chart_spec.json"
            chart_spec_path.write_text(safe_json_dumps(chart_spec.model_dump(), indent=2), encoding="utf-8")
            chart_html_path = art_dir / "chart.html"
            render_chart_html(chart_spec, chart_html_path)

        payload_json = safe_json_dumps(summary_dict)
        sha = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()[:16]

        art = ToolArtifact(
            artifact_id=art_id,
            tool_name=tool_name,
            evidence_type=evidence_type,
            grain=grain,
            coverage_status=coverage_status,  # type: ignore[arg-type]
            query_fingerprint=query_fingerprint,
            semantic_fingerprint=semantic_fingerprint,
            parquet_path=None,
            summary_json_path=str(summary_path),
            chart_spec_path=str(chart_spec_path) if chart_spec_path else None,
            chart_html_path=str(chart_html_path) if chart_html_path else None,
            sha256=sha,
            row_count=row_count,
            brief_highlights=brief_highlights,
            limitations=limitations or [],
            summary_dict=summary_dict,
            claimable_metrics=claimable_metrics or {},
            sample_rows=sample_rows or [],
            units=units or {},
        )
        summary_path.write_text(art.model_dump_json(exclude_defaults=True), encoding="utf-8")
        with self._cache_lock:
            self._cache[query_fingerprint] = art
        if cache_hit:
            self._record_cache_hit(art, query_fingerprint, emit_log=False)

        self.logger.emit(
            "tool_exec",
            "tool_executed",
            {
                "artifact_id": art_id,
                "tool_name": tool_name,
                "op": op,
                "evidence_type": evidence_type.value,
                "latency_ms": round(latency_ms, 2),
                "cache_hit": cache_hit,
                "scanned_rows": row_count,
                "sql_rejected": sql_rejected,
                "unmapped_fields_queried": unmapped_fields_queried or [],
                "suspected_sentinels_hit": suspected_sentinels_hit or [],
            },
        )
        return art
