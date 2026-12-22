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


# VERIFIED 字段人工权威写保护：严禁 CODE_AGENT 覆盖的核心业务语义属性（含标量 fields 与数组族 array_families）
_VERIFIED_CORE_PROTECTED_ATTRS: tuple[str, ...] = (
    "status",
    "physical_role",
    "data_level",
    "dtype",
    "scale",
    "offset",
    "unit",
    "zh_name",
    "notes",
)


def _make_conflict_item(
    *,
    field_name: str,
    section: str,
    attribute: str,
    existing_value: Any,
    proposed_value: Any,
    reason: str,
) -> dict[str, Any]:
    return {
        "field": field_name,
        "section": section,
        "attribute": attribute,
        "existing_value": existing_value,
        "proposed_value": proposed_value,
        "reason": reason,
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
    2. OPT-11a / Gate E 人工权威 VERIFIED 字段写保护：当 actor="CODE_AGENT" 且既有条目 status=="VERIFIED" 时，
       硬阻断覆盖任何核心业务语义属性（status/physical_role/data_level/dtype/scale/offset/unit/zh_name/非空 notes）及 source=HUMAN 哨兵，
       仅允许在原 code_ref 为空时非破坏性补充 code_ref 以及追加不与 HUMAN 冲突的 CODE_AGENT 哨兵，并将全部冲突项落入 conflict_report；
    3. 保留 actor="HUMAN" 的完整编辑权限；
    4. 写入后立即运行 validator.py 静态契约门禁，校验不通过自动回滚拒绝。
    """
    sec_req = str(section or "auto").strip().lower()
    if sec_req not in {"auto", "fields", "array_families"}:
        return {
            "ok": False,
            "error": f"非法 section={section!r}，仅支持 'auto' / 'fields' / 'array_families'",
            "conflict_report": [],
        }

    cat_path = assets_root / "field_catalog" / source_type.lower() / "v1.yaml"
    if not cat_path.exists():
        return {"ok": False, "error": f"字典文件不存在: {cat_path}", "conflict_report": []}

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
    existing_status = str(existing.get("status") or "").strip().upper()

    # 严格保护既有 source=HUMAN 哨兵：禁止非 HUMAN 角色覆盖、清空或移除
    existing_sentinels = [dict(s) for s in (existing.get("sentinels") or []) if isinstance(s, dict)]
    human_vals = {
        s["value"]: s
        for s in existing_sentinels
        if str(s.get("source") or "").strip().upper() == "HUMAN" and "value" in s
    }

    actor_u = str(actor or "CODE_AGENT").strip().upper()
    is_verified_code_agent_lock = bool(actor_u == "CODE_AGENT" and existing_status == "VERIFIED")
    conflict_report: list[dict[str, Any]] = []
    effective_patch: dict[str, Any] = {}

    if is_verified_code_agent_lock:
        for attr, proposed_val in patch.items():
            if attr == "sentinels":
                effective_patch["sentinels"] = proposed_val
                continue
            existing_val = existing.get(attr)
            if attr == "code_ref":
                existing_ref_str = str(existing_val or "").strip() if existing_val is not None else ""
                proposed_ref_str = str(proposed_val or "").strip() if proposed_val is not None else ""
                if not existing_ref_str:
                    if proposed_ref_str:
                        effective_patch["code_ref"] = proposed_val
                elif proposed_ref_str != existing_ref_str:
                    conflict_report.append(
                        _make_conflict_item(
                            field_name=field_name,
                            section=target_section,
                            attribute="code_ref",
                            existing_value=existing_val,
                            proposed_value=proposed_val,
                            reason="VERIFIED 字段已存在非空 code_ref，禁止 CODE_AGENT 覆盖（仅允许在原 code_ref 为空时补充）",
                        )
                    )
                continue
            if attr == "notes":
                existing_notes_str = str(existing_val or "").strip() if existing_val is not None else ""
                proposed_notes_str = str(proposed_val or "").strip() if proposed_val is not None else ""
                if existing_notes_str:
                    if proposed_notes_str != existing_notes_str:
                        conflict_report.append(
                            _make_conflict_item(
                                field_name=field_name,
                                section=target_section,
                                attribute="notes",
                                existing_value=existing_val,
                                proposed_value=proposed_val,
                                reason="VERIFIED 字段已存在人工 notes 说明，禁止 CODE_AGENT 覆盖",
                            )
                        )
                elif proposed_notes_str:
                    effective_patch["notes"] = proposed_val
                continue
            if attr in _VERIFIED_CORE_PROTECTED_ATTRS:
                if proposed_val != existing_val:
                    conflict_report.append(
                        _make_conflict_item(
                            field_name=field_name,
                            section=target_section,
                            attribute=attr,
                            existing_value=existing_val,
                            proposed_value=proposed_val,
                            reason=f"VERIFIED 字段受人工权威写保护，禁止 CODE_AGENT 覆盖核心业务语义属性 {attr!r}",
                        )
                    )
                continue
            # 其余任何非允许字段在 VERIFIED 条目上同样禁止 CODE_AGENT 篡改
            if proposed_val != existing_val:
                conflict_report.append(
                    _make_conflict_item(
                        field_name=field_name,
                        section=target_section,
                        attribute=attr,
                        existing_value=existing_val,
                        proposed_value=proposed_val,
                        reason=f"VERIFIED 字段受人工权威写保护，禁止 CODE_AGENT 修改属性 {attr!r}",
                    )
                )
    else:
        effective_patch = dict(patch)

    human_sentinel_blocked_error: str | None = None
    if "sentinels" in effective_patch:
        incoming_raw = effective_patch["sentinels"]
        if incoming_raw is None:
            if actor_u != "HUMAN" and human_vals:
                for hval, hitem in human_vals.items():
                    conflict_report.append(
                        _make_conflict_item(
                            field_name=field_name,
                            section=target_section,
                            attribute="sentinels",
                            existing_value=hitem,
                            proposed_value=None,
                            reason=f"拒绝移除或清空 source=HUMAN 哨兵规则: {field_name}={hval}",
                        )
                    )
                human_sentinel_blocked_error = (
                    f"拒绝移除或清空 source=HUMAN 哨兵规则: {field_name}={sorted(human_vals.keys(), key=str)}（请输出 Diff 交人工裁决）"
                )
            else:
                effective_patch["sentinels"] = []
        elif not isinstance(incoming_raw, list):
            return {
                "ok": False,
                "error": f"非法 sentinels 类型（必须为列表）: {type(incoming_raw).__name__}",
                "conflict_report": conflict_report,
            }
        else:
            if actor_u != "HUMAN" and human_vals and len(incoming_raw) == 0:
                for hval, hitem in human_vals.items():
                    conflict_report.append(
                        _make_conflict_item(
                            field_name=field_name,
                            section=target_section,
                            attribute="sentinels",
                            existing_value=hitem,
                            proposed_value=[],
                            reason=f"拒绝移除或清空 source=HUMAN 哨兵规则: {field_name}={hval}",
                        )
                    )
                human_sentinel_blocked_error = (
                    f"拒绝移除或清空 source=HUMAN 哨兵规则: {field_name}={sorted(human_vals.keys(), key=str)}（请输出 Diff 交人工裁决）"
                )
            elif actor_u == "HUMAN" and len(incoming_raw) == 0:
                effective_patch["sentinels"] = []
            else:
                merged_sentinels = list(existing_sentinels)
                fallback_code_ref = effective_patch.get("code_ref") or existing.get("code_ref")
                colliding_vals: list[Any] = []
                for incoming in incoming_raw:
                    if not isinstance(incoming, dict) or "value" not in incoming:
                        return {
                            "ok": False,
                            "error": f"非法哨兵条目（必须包含 value）: {incoming!r}",
                            "conflict_report": conflict_report,
                        }
                    val = incoming.get("value")
                    if actor_u != "HUMAN" and val in human_vals:
                        colliding_vals.append(val)
                        conflict_report.append(
                            _make_conflict_item(
                                field_name=field_name,
                                section=target_section,
                                attribute="sentinels",
                                existing_value=human_vals[val],
                                proposed_value=incoming,
                                reason=f"拒绝覆盖 source=HUMAN 哨兵规则: {field_name}={val}",
                            )
                        )
                        continue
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
                if colliding_vals:
                    first_val = colliding_vals[0]
                    human_sentinel_blocked_error = (
                        f"拒绝覆盖 source=HUMAN 哨兵规则: {field_name}={first_val}（请输出 Diff 交人工裁决）"
                    )
                else:
                    effective_patch["sentinels"] = merged_sentinels

    if human_sentinel_blocked_error is not None:
        return {
            "ok": False,
            "error": human_sentinel_blocked_error,
            "section": target_section,
            "field_name": field_name,
            "conflict_report": conflict_report,
            "updated_field": existing,
        }

    # 若 VERIFIED 字段被 CODE_AGENT 全部拦下且无任何可安全补充项，直接阻断返回 conflict_report（零写入）
    if is_verified_code_agent_lock and conflict_report and not effective_patch:
        blocked_attrs = [c["attribute"] for c in conflict_report]
        return {
            "ok": False,
            "error": (
                f"VERIFIED 字段受人工权威写保护，已拦截 CODE_AGENT 覆盖冲突属性 "
                f"{field_name}({', '.join(blocked_attrs)})（请审阅 conflict_report 交人工裁决）"
            ),
            "section": target_section,
            "field_name": field_name,
            "conflict_report": conflict_report,
            "updated_field": existing,
        }

    updated_field = {**existing, **effective_patch}
    container[field_name] = updated_field

    if dry_run:
        return {
            "ok": True,
            "dry_run": True,
            "partially_applied": bool(conflict_report),
            "applied_attributes": sorted(effective_patch.keys()),
            "conflict_report": conflict_report,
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
            "conflict_report": conflict_report,
        }

    return {
        "ok": True,
        "partially_applied": bool(conflict_report),
        "applied_attributes": sorted(effective_patch.keys()),
        "conflict_report": conflict_report,
        "section": target_section,
        "field_name": field_name,
        "updated_field": updated_field,
    }
