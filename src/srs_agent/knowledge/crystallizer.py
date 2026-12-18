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
    section: str = "auto",
    dry_run: bool = False,
) -> dict[str, Any]:
    """受控合入字段字典补丁（支持 fields 与 array_families）：
    1. 支持 section="auto" | "fields" | "array_families"：auto 模式下若目标存在于 array_families 且不在 fields 中，自动定位至 array_families；
    2. 严格执行四级哨兵优先级，严禁覆盖或清空/移除现有 source=HUMAN 的哨兵条目；
    3. 写入后立即运行 validator.py 静态契约门禁，校验不通过自动回滚拒绝。
    """
    sec_req = str(section or "auto").strip().lower()
    if sec_req not in {"auto", "fields", "array_families"}:
        return {
            "ok": False,
            "error": f"非法 section={section!r}，仅支持 'auto' / 'fields' / 'array_families'",
        }

    cat_path = assets_root / "field_catalog" / source_type.lower() / "v1.yaml"
    if not cat_path.exists():
        return {"ok": False, "error": f"字典文件不存在: {cat_path}"}

    raw_text = cat_path.read_text(encoding="utf-8")
    data = yaml.safe_load(raw_text) or {}
    fields = data.setdefault("fields", {})
    arrays = data.setdefault("array_families", {})

    if sec_req == "array_families":
        target_section = "array_families"
    elif sec_req == "fields":
        target_section = "fields"
    elif field_name in arrays and field_name not in fields:
        target_section = "array_families"
    else:
        target_section = "fields"

    container = arrays if target_section == "array_families" else fields
    existing = dict(container.get(field_name) or {})

    # 严格保护既有 source=HUMAN 哨兵：禁止覆盖、清空或移除
    existing_sentinels = [dict(s) for s in (existing.get("sentinels") or []) if isinstance(s, dict)]
    human_vals = {
        s["value"]: s
        for s in existing_sentinels
        if str(s.get("source") or "").strip().upper() == "HUMAN" and "value" in s
    }

    actor_u = str(actor or "CODE_AGENT").strip().upper()
    effective_patch = dict(patch)

    if "sentinels" in effective_patch:
        incoming_raw = effective_patch["sentinels"]
        if incoming_raw is None:
            if human_vals:
                return {
                    "ok": False,
                    "error": f"拒绝移除或清空 source=HUMAN 哨兵规则: {field_name}={sorted(human_vals.keys(), key=str)}（请输出 Diff 交人工裁决）",
                }
            effective_patch["sentinels"] = []
        elif not isinstance(incoming_raw, list):
            return {"ok": False, "error": f"非法 sentinels 类型（必须为列表）: {type(incoming_raw).__name__}"}
        else:
            if human_vals and len(incoming_raw) == 0:
                return {
                    "ok": False,
                    "error": f"拒绝移除或清空 source=HUMAN 哨兵规则: {field_name}={sorted(human_vals.keys(), key=str)}（请输出 Diff 交人工裁决）",
                }
            merged_sentinels = list(existing_sentinels)
            fallback_code_ref = effective_patch.get("code_ref") or existing.get("code_ref")
            for incoming in incoming_raw:
                if not isinstance(incoming, dict) or "value" not in incoming:
                    return {"ok": False, "error": f"非法哨兵条目（必须包含 value）: {incoming!r}"}
                val = incoming.get("value")
                if val in human_vals:
                    return {
                        "ok": False,
                        "error": f"拒绝覆盖 source=HUMAN 哨兵规则: {field_name}={val}（请输出 Diff 交人工裁决）",
                    }
                entry = dict(incoming)
                if actor_u == "CODE_AGENT":
                    entry["source"] = "CODE_AGENT"
                    entry["verified"] = False
                    if (
                        "code_ref" not in entry
                        and isinstance(fallback_code_ref, str)
                        and fallback_code_ref.strip()
                    ):
                        entry["code_ref"] = fallback_code_ref
                replaced = False
                for idx, prev in enumerate(merged_sentinels):
                    if prev.get("value") == val:
                        merged_sentinels[idx] = entry
                        replaced = True
                        break
                if not replaced:
                    merged_sentinels.append(entry)
            effective_patch["sentinels"] = merged_sentinels

    updated_field = {**existing, **effective_patch}
    container[field_name] = updated_field

    if dry_run:
        return {
            "ok": True,
            "dry_run": True,
            "section": target_section,
            "field_name": field_name,
            "updated_field": updated_field,
        }

    new_text = yaml.safe_dump(data, allow_unicode=True, sort_keys=False, width=120)
    cat_path.write_text(new_text, encoding="utf-8")
    try:
        errs = validate_knowledge_assets(assets_root)
    except Exception:
        cat_path.write_text(raw_text, encoding="utf-8")
        raise
    if errs:
        cat_path.write_text(raw_text, encoding="utf-8")
        return {
            "ok": False,
            "error": "静态契约校验失败已自动回滚",
            "section": target_section,
            "field_name": field_name,
            "validator_errors": errs,
        }

    return {
        "ok": True,
        "section": target_section,
        "field_name": field_name,
        "updated_field": updated_field,
    }
