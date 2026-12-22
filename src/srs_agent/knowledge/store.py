"""分源 VERIFIED 优先 Hybrid RAG 检索库（SQLite FTS5 + 字符/词元余弦融合，VERIFIED 8x 提权）。"""

from __future__ import annotations

import collections
import math
import re
import sqlite3
from pathlib import Path
from typing import Any

from .catalog import KnowledgeCatalog, _clean_zh_name

_TOKEN_RE = re.compile(r"[A-Za-z0-9_]+|[\u4e00-\u9fff]")


def _tokenize(text: str) -> list[str]:
    return [t.lower() for t in _TOKEN_RE.findall(text or "")]


def _cosine_sim(q_tokens: list[str], d_tokens: list[str]) -> float:
    if not q_tokens or not d_tokens:
        return 0.0
    cq = collections.Counter(q_tokens)
    cd = collections.Counter(d_tokens)
    dot = sum(v * cd[k] for k, v in cq.items() if k in cd)
    if dot == 0:
        return 0.0
    nq = math.sqrt(sum(v * v for v in cq.values()))
    nd = math.sqrt(sum(v * v for v in cd.values()))
    return dot / max(1e-9, nq * nd)


class HybridKnowledgeStore:
    """基于内存 SQLite FTS5 + 轻量词元向量的混合知识检索器（默认对 VERIFIED 字段施加 8x 权重提权）。"""

    def __init__(self, catalog: KnowledgeCatalog) -> None:
        self.catalog = catalog
        self._docs: list[dict[str, Any]] = []
        self._con = sqlite3.connect(":memory:", check_same_thread=False)
        self.rebuild_index()

    def rebuild_index(self) -> None:
        self._docs.clear()
        self._con.execute("DROP TABLE IF EXISTS kb_fts;")
        self._con.execute(
            "CREATE VIRTUAL TABLE kb_fts USING fts5(doc_id UNINDEXED, title, body, tokenize='unicode61');"
        )

        # 1. 字段字典与数组族
        for st, fields in self.catalog.fields_by_source.items():
            for fname, meta in fields.items():
                meta = meta or {}
                status = str(meta.get("status") or "UNMAPPED_FIELD")
                aliases = " ".join(str(a) for a in (meta.get("aliases") or []))
                zh = _clean_zh_name(meta.get("zh_name"))
                body = (
                    f"{fname} {zh} {aliases} "
                    f"role={meta.get('physical_role', '')} level={meta.get('data_level', '')} "
                    f"unit={meta.get('unit', '')} scale={meta.get('scale', '')} {meta.get('notes', '')}"
                )
                title = f"{fname} ({zh})" if (zh and zh.lower() != fname.lower()) else fname
                self._add_doc(
                    doc_id=f"field:{st}:{fname}",
                    asset_type="field",
                    source_type=st,
                    status=status,
                    title=title,
                    body=body,
                    meta=meta,
                )
        for st, arrays in self.catalog.arrays_by_source.items():
            for fam, meta in arrays.items():
                meta = meta or {}
                status = str(meta.get("status") or "UNMAPPED_FIELD")
                zh = _clean_zh_name(meta.get("zh_name"))
                body = f"{fam} {zh} length={meta.get('length')} {meta.get('notes', '')}"
                arr_lbl = f"{fam}[0..{int(meta.get('length', 1))-1}]"
                title = f"{arr_lbl} ({zh})" if (zh and zh.lower() != fam.lower()) else arr_lbl
                self._add_doc(
                    doc_id=f"array:{st}:{fam}",
                    asset_type="field",
                    source_type=st,
                    status=status,
                    title=title,
                    body=body,
                    meta=meta,
                )

        # 2. 特性文档
        for fid, feat in self.catalog.features.items():
            fm = feat.get("frontmatter") or {}
            st = str(fm.get("source_type", "l1_srs")).lower()
            self._add_doc(
                doc_id=f"feature:{st}:{fid}",
                asset_type="feature",
                source_type=st,
                status="VERIFIED",
                title=f"Feature {fid}: {fm.get('title', '')}",
                body=f"{fid} {fm.get('title', '')} {feat.get('body', '')}",
                meta=fm,
            )

        # 3. 第一性原理因果表
        for fp in (self.catalog.concepts.get("first_principles") or []):
            rid = str(fp.get("rule_id", ""))
            self._add_doc(
                doc_id=f"principle:global:{rid}",
                asset_type="principle",
                source_type="global",
                status="VERIFIED",
                title=f"FirstPrinciple {rid}",
                body=f"{fp.get('condition', '')} -> {fp.get('expected', '')} {fp.get('note', '')}",
                meta=fp,
            )

        self._con.commit()

    def _add_doc(
        self,
        *,
        doc_id: str,
        asset_type: str,
        source_type: str,
        status: str,
        title: str,
        body: str,
        meta: dict[str, Any],
    ) -> None:
        self._docs.append(
            {
                "doc_id": doc_id,
                "asset_type": asset_type,
                "source_type": source_type,
                "status": status,
                "title": title,
                "body": body,
                "tokens": _tokenize(title + " " + body),
                "meta": meta,
            }
        )
        self._con.execute("INSERT INTO kb_fts(doc_id, title, body) VALUES (?, ?, ?)", (doc_id, title, body))

    def search(
        self,
        query: str,
        *,
        asset_types: list[str] | None = None,
        source_types: list[str] | None = None,
        include_unmapped: bool = False,
        top_k: int = 5,
    ) -> list[dict[str, Any]]:
        q_tokens = _tokenize(query)
        if not q_tokens:
            return []

        fts_scores: dict[str, float] = {}
        fts_query = " OR ".join(f'"{t}"' for t in dict.fromkeys(q_tokens[:10]))
        try:
            rows = self._con.execute(
                "SELECT doc_id, bm25(kb_fts) AS rank_score FROM kb_fts WHERE kb_fts MATCH ? LIMIT 50",
                (fts_query,),
            ).fetchall()
            for did, rk in rows:
                # SQLite bm25 越小（越负）越相关，转为正值
                fts_scores[str(did)] = 1.0 / (1.0 + max(0.0, float(rk) + 10.0))
        except sqlite3.OperationalError:
            pass

        allowed_sources = {s.lower() for s in source_types} | {"global"} if source_types else None
        allowed_assets = {a.lower() for a in asset_types} if asset_types else None

        scored: list[tuple[float, dict[str, Any]]] = []
        for doc in self._docs:
            if allowed_assets and doc["asset_type"] not in allowed_assets:
                continue
            if allowed_sources and doc["source_type"] not in allowed_sources:
                continue
            if not include_unmapped and doc["status"] == "UNMAPPED_FIELD":
                continue

            cos = _cosine_sim(q_tokens, doc["tokens"])
            bm = fts_scores.get(doc["doc_id"], 0.0)
            base = 0.65 * cos + 0.35 * bm
            if base <= 0.0:
                continue

            # VERIFIED 8x / CODE_VERIFIED 6x 提权，防止 300+ UNMAPPED_FIELD 挤占 Top-K
            st_u = str(doc["status"] or "").upper()
            boost = 8.0 if st_u == "VERIFIED" else (6.0 if st_u == "CODE_VERIFIED" else 1.0)
            scored.append((round(base * boost, 5), doc))

        scored.sort(key=lambda x: x[0], reverse=True)
        return [
            {
                "doc_id": d["doc_id"],
                "asset_type": d["asset_type"],
                "source_type": d["source_type"],
                "status": d["status"],
                "title": d["title"],
                "score": sc,
                "snippet": d["body"][:260],
                "meta": d["meta"],
            }
            for sc, d in scored[:top_k]
        ]
