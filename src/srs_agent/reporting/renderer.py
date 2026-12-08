"""Jinja2 确定性诊断报告渲染器（基于已冻结并通过 verifier.py 核验的 FinalReport）。"""

from __future__ import annotations

from jinja2 import Template

from ..schemas import ArtifactRef, FinalReport

_REPORT_TEMPLATE = Template(
    """# 5G NR SRS 智能诊断报告（{{ report.analysis_id }} · {{ report.output_mode }}）

- **停止原因**：`{{ report.stop_reason }}`
- **核验断言数**：{{ report.verified_claims | length }} 条

{% if report.direct_answer %}
## 一、核心结论
{{ report.direct_answer }}
{% endif %}

## 二、经核验的证据链（Verified Claims）
{% if report.verified_claims %}
| 编号 | 证据类型 | 来源产物 | 指标路径 | 核验值 | 说明 |
| --- | --- | --- | --- | --- | --- |
{% for c in report.verified_claims -%}
| `{{ c.claim_id }}` | `{{ c.evidence_kind }}` | `{{ c.artifact_id }}` | `{{ c.metric_path }}` | `{{ c.value }}{{ (' ' + c.unit) if c.unit else '' }}` | {{ c.claim_text }} |
{% endfor %}
{% else %}
- 本轮无量化断言，仅展示原始盘点与边界说明。
{% endif %}

{% if artifacts %}
## 三、产物与交互图表清单
{% for a in artifacts -%}
- **`{{ a.artifact_id }}`**（`{{ a.tool_name }}` / `{{ a.evidence_type.value }}` / 粒度 `{{ a.grain.value }}` / 覆盖 `{{ a.coverage_status }}`）：{{ a.brief_highlights }}{% if a.chart_html_path %} ｜ 离线图：`{{ a.chart_html_path }}`{% endif %}
{% endfor %}
{% endif %}

{% if report.boundary_and_gaps %}
## 四、边界与数据局限性
{% for b in report.boundary_and_gaps -%}
- {{ b }}
{% endfor %}
{% endif %}

{% if report.code_handoff_payload %}
## 五、Code Agent 源码核查交接包（`{{ report.code_handoff_payload.handoff_id }}`）
- **触发原因**：`{{ report.code_handoff_payload.reason }}`
- **异常摘要**：{{ report.code_handoff_payload.anomaly_summary }}
{% for chk in report.code_handoff_payload.requested_code_checks -%}
- 待查分支：{{ chk }}
{% endfor %}
{% endif %}

{% if report.suggested_expert_actions %}
## 六、下一步建议
{% for act in report.suggested_expert_actions -%}
- {{ act }}
{% endfor %}
{% endif %}
"""
)


def render_final_report_markdown(report: FinalReport, artifacts: list[ArtifactRef] | None = None) -> str:
    return _REPORT_TEMPLATE.render(report=report, artifacts=artifacts or []).strip() + "\n"
