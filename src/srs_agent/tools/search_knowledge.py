"""原子工具 6：search_knowledge（分源 VERIFIED 8x 提权 Hybrid RAG 检索）。"""

from __future__ import annotations

import time

from ..schemas import DrillLevel, EvidenceType, ToolArtifact
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint


def run_search_knowledge(
    rt: ToolRuntime,
    *,
    query: str,
    asset_types: list[str] | None = None,
    source_types: list[str] | None = None,
    include_unmapped: bool = False,
    top_k: int = 5,
) -> ToolArtifact:
    t0 = time.perf_counter()
    qfp = compute_query_fingerprint(
        {
            "tool": "search_knowledge",
            "q": query,
            "at": sorted(asset_types or []),
            "st": sorted(source_types or []),
            "unmapped": include_unmapped,
            "k": top_k,
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    hits = rt.knowledge_store.search(
        query,
        asset_types=asset_types,
        source_types=source_types or ["l1_srs"],
        include_unmapped=include_unmapped,
        top_k=top_k,
    )
    hl = f"知识检索命中 {len(hits)} 条（Top-1: {hits[0]['title']}）" if hits else f"知识检索未命中: {query}"
    return rt.register_artifact(
        tool_name="search_knowledge",
        op="search_knowledge",
        evidence_type=EvidenceType.KNOWLEDGE_RETRIEVAL,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="search_knowledge",
            op="search_knowledge",
            dataset_ids=[],
            metrics=[],
            evidence_type=EvidenceType.KNOWLEDGE_RETRIEVAL,
            drill_level=DrillLevel.CELL,
        ),
        row_count=len(hits),
        brief_highlights=hl,
        summary_dict={"query": query, "hits": hits},
        sample_rows=hits,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
