"""工具运行时上下文、四联 Artifact 注册中心、缓存指纹与 logs/tool_exec.jsonl 数据探针。"""

from __future__ import annotations

import hashlib
import json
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

    def get_cached(self, query_fp: str) -> ToolArtifact | None:
        return self._cache.get(query_fp)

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
        summary_path.write_text(art.model_dump_json(indent=2), encoding="utf-8")
        self._cache[query_fingerprint] = art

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
