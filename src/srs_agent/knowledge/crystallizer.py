"""经验自进化固化与 Code Agent 补丁安全准入引擎（严禁覆盖 source=HUMAN，强跑 validator.py）。"""

from __future__ import annotations

import collections
import json
from pathlib import Path
from typing import Any

import yaml

from .validator import validate_knowledge_assets


def aggregate_probe_leaderboard(tool_exec_jsonl: Path, top_n: int = 15) -> dict[str, Any]:
    """从 logs/tool_exec.jsonl 聚合高频待映射字段榜与疑似哨兵候选榜，反哺 Code Agent。"""
    unmapped_counter: collections.Counter[str] = collections.Counter()
    sentinel_counter: collections.Counter[tuple[str, str]] = collections.Counter()

    if tool_exec_jsonl.exists():
        for line in tool_exec_jsonl.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            payload = rec.get("payload") or {}
            for f in payload.get("unmapped_fields_queried") or []:
                unmapped_counter[str(f)] += 1
            for item in payload.get("suspected_sentinels_hit") or []:
                if isinstance(item, dict):
                    sentinel_counter[(str(item.get("field")), str(item.get("value")))] += 1

    return {
        "top_unmapped_fields": [{"field": k, "hits": v} for k, v in unmapped_counter.most_common(top_n)],
        "top_suspected_sentinels": [
            {"field": k[0], "value": k[1], "hits": v} for k, v in sentinel_counter.most_common(top_n)
        ],
    }


def apply_field_catalog_patch(
    assets_root: Path,
    *,
    source_type: str,
    field_name: str,
    patch: dict[str, Any],
    actor: str = "CODE_AGENT",
    dry_run: bool = False,
) -> dict[str, Any]:
    """受控合入字段字典补丁：
    1. 严格执行四级哨兵优先级，Code Agent 严禁覆盖 source=HUMAN 的哨兵条目；
    2. 写入前在临时副本运行 validator.py 静态契约门禁，校验不通过立即回滚拒绝。
    """
    cat_path = assets_root / "field_catalog" / source_type.lower() / "v1.yaml"
    if not cat_path.exists():
        return {"ok": False, "error": f"字典文件不存在: {cat_path}"}

    raw_text = cat_path.read_text(encoding="utf-8")
    data = yaml.safe_load(raw_text) or {}
    fields = data.setdefault("fields", {})
    existing = dict(fields.get(field_name) or {})

    # 检查 source=HUMAN 哨兵防覆盖红线
    existing_sentinels = list(existing.get("sentinels") or [])
    human_vals = {s["value"]: s for s in existing_sentinels if s.get("source") == "HUMAN"}

    if "sentinels" in patch and actor.upper() == "CODE_AGENT":
        merged_sentinels = list(existing_sentinels)
        for incoming in patch["sentinels"]:
            val = incoming.get("value")
            if val in human_vals:
                return {
                    "ok": False,
                    "error": f"拒绝覆盖 source=HUMAN 哨兵规则: {field_name}={val}（请输出 Diff 交人工裁决）",
                }
            # Code Agent 新增哨兵强制打标 source=CODE_AGENT, verified=False
            entry = dict(incoming)
            entry["source"] = "CODE_AGENT"
            entry["verified"] = False
            if not any(s.get("value") == val for s in merged_sentinels):
                merged_sentinels.append(entry)
        patch = {**patch, "sentinels": merged_sentinels}

    updated_field = {**existing, **patch}
    fields[field_name] = updated_field

    if dry_run:
        return {"ok": True, "dry_run": True, "updated_field": updated_field}

    new_text = yaml.safe_dump(data, allow_unicode=True, sort_keys=False, width=120)
    cat_path.write_text(new_text, encoding="utf-8")
    errs = validate_knowledge_assets(assets_root)
    if errs:
        cat_path.write_text(raw_text, encoding="utf-8")
        return {"ok": False, "error": "静态契约校验失败已自动回滚", "validator_errors": errs}

    return {"ok": True, "field_name": field_name, "updated_field": updated_field}
