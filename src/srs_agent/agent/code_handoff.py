"""Code Agent 在线疑难交接包构建器（当触发物理违背、高残余未生效或缺失 scale 时产出）。"""

from __future__ import annotations

import hashlib
import uuid
from typing import Any

from ..knowledge.catalog import KnowledgeCatalog
from ..schemas import CodeHandoffPayload, SuspectFieldRef, ToolArtifact, safe_json_dumps


def build_code_handoff_payload(
    *,
    analysis_id: str,
    reason: str,
    anomaly_summary: str,
    suspect_field_names: list[str],
    artifacts: list[ToolArtifact],
    catalog: KnowledgeCatalog,
    repro_filter_sql: str = "",
    requested_checks: list[str] | None = None,
) -> CodeHandoffPayload:
    bundle_hash = hashlib.sha256(
        safe_json_dumps([a.sha256 for a in artifacts]).encode("utf-8")
    ).hexdigest()

    suspect_refs: list[SuspectFieldRef] = []
    for fn in suspect_field_names:
        meta = catalog.get_field_meta(fn, "l1_srs") or {}
        suspect_refs.append(
            SuspectFieldRef(
                field=fn,
                source_type="l1_srs",
                current_status=(
                    "VERIFIED"
                    if meta.get("status") == "VERIFIED"
                    else ("CODE_VERIFIED" if meta.get("status") == "CODE_VERIFIED" else "UNMAPPED_FIELD")
                ),
                code_ref=meta.get("code_ref"),
                observed_anomaly=f"unit={meta.get('unit', 'raw')}, scale={meta.get('scale')}",
            )
        )

    return CodeHandoffPayload(
        handoff_id=f"ch_{uuid.uuid4().hex[:8]}",
        analysis_id=analysis_id,
        reason=reason,  # type: ignore[arg-type]
        frozen_bundle_sha256=bundle_hash,
        anomaly_summary=anomaly_summary,
        repro_filter_sql=repro_filter_sql,
        suspect_fields=suspect_refs,
        requested_code_checks=requested_checks
        or [f"核查基带源码中 {', '.join(suspect_field_names)} 的定点 scale / 哨兵赋值与隐藏门限分支"],
    )
