"""Jinja2 确定性诊断报告渲染器（基于已冻结并通过 verifier.py 核验的 FinalReport）。"""

from __future__ import annotations

import re

from jinja2 import Template

from ..schemas import ArtifactRef, FinalReport

_CN_SECTION_NUMS = ("一", "二", "三", "四", "五", "六", "七", "八", "九", "十")

_REPORT_TEMPLATE = Template(
    """# 5G NR SRS 智能诊断报告（{{ report.analysis_id }} · {{ report.output_mode }}）

- **停止原因**：`{{ report.stop_reason }}`
- **核验断言数**：{{ report.verified_claims | length }} 条
{% for sec in sections %}

## {{ sec.num }}、{{ sec.title }}
{{ sec.body }}
{% endfor %}
"""
)


def _build_report_sections(
    report: FinalReport,
    artifacts: list[ArtifactRef],
) -> list[dict[str, str]]:
    from ..agent.synthesizer_post import (
        _SQL_SCOPE_BRACKET_RE,
        _SQL_SCOPE_INLINE_RE,
        _escape_md_cell,
        _redact_internal_time_coords,
        _sanitize_metric_table_label,
    )

    def _clean_text(raw: str | None) -> str:
        s = _redact_internal_time_coords(str(raw or ""))
        s = _SQL_SCOPE_BRACKET_RE.sub("", s)
        s = _SQL_SCOPE_INLINE_RE.sub("", s)
        s = re.sub(r"\[\s*\|\s*\]|\[\s*\]", "", s)
        s = re.sub(r"\s{2,}", " ", s)
        return s.strip()

    raw_sections: list[tuple[str, str]] = []

    if report.direct_answer:
        raw_sections.append(("核心结论", _redact_internal_time_coords(report.direct_answer.strip())))

    if report.verified_claims:
        claim_lines = [
            "| 编号 | 证据类型 | 来源产物 | 指标路径 | 核验值 | 说明 |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
        _pseudo_units = {"id", "raw", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "count"}
        for c in report.verified_claims:
            u_s = str(c.unit or "").strip()
            u_low = u_s.lower()
            if u_low == "ratio" and isinstance(c.value, (int, float)) and not isinstance(c.value, bool):
                fv = float(c.value)
                pct = round(fv * 100.0, 2) if 0.0 <= abs(fv) <= 1.0 else round(fv, 4)
                val_s = f"{pct:g}%"
            elif not u_s or u_low in _pseudo_units:
                val_s = f"{c.value:g}" if isinstance(c.value, float) else f"{c.value}"
            else:
                sep = "" if u_s in ("%", "pp", "x") else " "
                v_str = f"{c.value:g}" if isinstance(c.value, float) else f"{c.value}"
                val_s = f"{v_str}{sep}{u_s}"
            safe_mp = _redact_internal_time_coords(str(c.metric_path or ""))
            raw_lbl = str(c.claim_text or "").strip()
            if raw_lbl and re.search(r"(?:crnti|cell_key|symIdx|ueSymPos|resourceId|bwpId)\s*=", raw_lbl, re.IGNORECASE):
                safe_lbl = _escape_md_cell(_clean_text(raw_lbl))
            else:
                safe_lbl = _redact_internal_time_coords(_sanitize_metric_table_label(c))
            claim_lines.append(
                f"| `{c.claim_id}` | `{c.evidence_kind}` | `{c.artifact_id}` | `{safe_mp}` | `{val_s}` | {safe_lbl} |"
            )
        claims_body = "\n".join(claim_lines)
    else:
        claims_body = "- 本轮无量化断言，仅展示原始盘点与边界说明。"
    raw_sections.append(("经核验的证据链（Verified Claims）", claims_body))

    if artifacts:
        art_lines: list[str] = []
        for a in artifacts:
            chart_link = (
                f" ｜ [离线交互图](/api/artifacts/{a.artifact_id}/export-html)"
                if a.chart_html_path
                else ""
            )
            safe_hl = _clean_text(a.brief_highlights)
            art_lines.append(
                f"- **`{a.artifact_id}`**（`{a.tool_name}` / `{a.evidence_type.value}` / 粒度 `{a.grain.value}` / 覆盖 `{a.coverage_status}`）：{safe_hl}{chart_link}"
            )
        raw_sections.append(("产物与交互图表清单", "\n".join(art_lines)))

    if report.boundary_and_gaps:
        bg_body = "\n".join(f"- {_redact_internal_time_coords(b)}" for b in report.boundary_and_gaps)
        raw_sections.append(("边界与数据局限性", bg_body))

    if report.code_handoff_payload:
        ch = report.code_handoff_payload
        ch_lines = [
            f"- **触发原因**：`{ch.reason}`",
            f"- **异常摘要**：{_redact_internal_time_coords(ch.anomaly_summary)}",
        ]
        for chk in ch.requested_code_checks:
            ch_lines.append(f"- 待查分支：{_redact_internal_time_coords(chk)}")
        raw_sections.append(
            (f"Code Agent 源码核查交接包（`{ch.handoff_id}`）", "\n".join(ch_lines))
        )

    if report.suggested_expert_actions:
        act_body = "\n".join(f"- {_redact_internal_time_coords(act)}" for act in report.suggested_expert_actions)
        raw_sections.append(("下一步建议", act_body))

    numbered: list[dict[str, str]] = []
    for idx, (title, body) in enumerate(raw_sections):
        cn_num = _CN_SECTION_NUMS[idx] if idx < len(_CN_SECTION_NUMS) else str(idx + 1)
        numbered.append({"num": cn_num, "title": title, "body": body})
    return numbered


def render_final_report_markdown(report: FinalReport, artifacts: list[ArtifactRef] | None = None) -> str:
    sections = _build_report_sections(report, artifacts or [])
    return _REPORT_TEMPLATE.render(report=report, sections=sections).strip() + "\n"
