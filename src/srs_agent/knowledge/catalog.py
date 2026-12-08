"""权威知识资产加载器：字段字典、哨兵优先级解析、第一性原理本体与特性规格。"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml


class KnowledgeCatalog:
    """加载并缓存 knowledge_assets/ 下的本体、分源字段字典与特性文档。"""

    def __init__(self, assets_root: Path | str) -> None:
        self.assets_root = Path(assets_root)
        self.concepts: dict[str, Any] = {}
        self.fields_by_source: dict[str, dict[str, dict[str, Any]]] = {}
        self.arrays_by_source: dict[str, dict[str, dict[str, Any]]] = {}
        self.features: dict[str, dict[str, Any]] = {}
        self.reload()

    def reload(self) -> None:
        concepts_path = self.assets_root / "field_catalog" / "_concepts.yaml"
        if concepts_path.exists():
            self.concepts = yaml.safe_load(concepts_path.read_text(encoding="utf-8")) or {}

        self.fields_by_source.clear()
        self.arrays_by_source.clear()
        for cat_path in sorted((self.assets_root / "field_catalog").glob("*/*.yaml")):
            data = yaml.safe_load(cat_path.read_text(encoding="utf-8")) or {}
            st = str(data.get("source_type", "")).strip().lower()
            if not st:
                continue
            self.fields_by_source[st] = data.get("fields") or {}
            self.arrays_by_source[st] = data.get("array_families") or {}

        self.features.clear()
        for feat_path in sorted((self.assets_root / "features").glob("*.md")):
            text = feat_path.read_text(encoding="utf-8")
            m = re.match(r"^---\s*\n(.*?)\n---\s*\n(.*)$", text, flags=re.DOTALL)
            if m:
                fm = yaml.safe_load(m.group(1)) or {}
                fid = str(fm.get("feature_id", feat_path.stem)).upper()
                self.features[fid] = {"frontmatter": fm, "body": m.group(2).strip(), "path": str(feat_path)}

    def get_sentinels_map(self, source_type: str = "l1_srs") -> dict[str, list[int | float]]:
        """返回 {field_name: [sentinel_values]}（仅包含已生效的 HUMAN / verified CODE_AGENT 哨兵）。"""
        st = source_type.lower()
        out: dict[str, list[int | float]] = {}
        for fname, meta in (self.fields_by_source.get(st) or {}).items():
            vals = []
            for s in (meta or {}).get("sentinels") or []:
                if s.get("source") == "HUMAN" or s.get("verified") is True:
                    vals.append(s["value"])
            if vals:
                out[fname] = vals
        return out

    def get_field_unit(self, field_name: str, source_type: str = "l1_srs") -> str:
        meta = (self.fields_by_source.get(source_type.lower()) or {}).get(field_name)
        if meta:
            return str(meta.get("unit") or "")
        return ""

    def get_field_meta(self, field_name: str, source_type: str = "l1_srs") -> dict[str, Any] | None:
        return (self.fields_by_source.get(source_type.lower()) or {}).get(field_name)

    def resolve_metric_alias(self, token: str, source_type: str = "l1_srs") -> str | None:
        t = token.strip().lower()
        fields = self.fields_by_source.get(source_type.lower()) or {}
        for fname, meta in fields.items():
            if fname.lower() == t:
                return fname
            for al in (meta or {}).get("aliases") or []:
                if str(al).strip().lower() == t:
                    return fname
        return None
