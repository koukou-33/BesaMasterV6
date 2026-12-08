"""纯 Python 确定性 Closure Gate（0 LLM 消耗）与双层语义指纹判重器。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..schemas import ArtifactRef, EvidenceType, GoalItem, PrimaryIntent


@dataclass
class GateDecision:
    passed: bool
    stop_reason: str
    missing_evidence: list[str] = field(default_factory=list)
    rejection_reasons: list[str] = field(default_factory=list)


class SemanticDedupGuard:
    """双层语义指纹判重：拦截同指纹空转，允许跨量级（<0.5x 或 >2.0x）合法变焦。"""

    def __init__(self) -> None:
        self._seen: dict[str, int] = {}

    def check_and_record(self, semantic_fingerprint: str, window_slots: int | None = None) -> tuple[bool, str]:
        if semantic_fingerprint not in self._seen:
            self._seen[semantic_fingerprint] = window_slots or 0
            return False, ""
        prev_win = self._seen[semantic_fingerprint]
        if prev_win > 0 and window_slots and (window_slots < prev_win * 0.5 or window_slots > prev_win * 2.0):
            self._seen[semantic_fingerprint] = window_slots
            return False, ""
        return True, f"REDUNDANT_SEMANTIC_RETRY(fp={semantic_fingerprint})"


def evaluate_closure_gate(
    *,
    primary_intent: PrimaryIntent,
    goals: list[GoalItem],
    artifacts: list[ArtifactRef],
    required_dataset_ids: list[str],
    steps_taken: int,
    max_steps: int,
    elapsed_seconds: float,
    max_seconds: float,
    stalled_rounds: int = 0,
) -> GateDecision:
    """5 项纯 Python 硬门禁：
    1. Goal 全覆盖校验；
    2. VERIFIED Goal 必须绑定真实落盘的 artifact_id；
    3. Playbook 必查 EvidenceType 齐备校验；
    4. AB_COMPARISON 强制跨双数据集硬断言；
    5. 连续 2 轮无新进展或超预算强制放行冻结。
    """
    if elapsed_seconds >= max_seconds or steps_taken >= max_steps:
        return GateDecision(passed=True, stop_reason="BUDGET_EXHAUSTED")
    if stalled_rounds >= 2:
        return GateDecision(passed=True, stop_reason="STALLED_FORCE_FREEZE")

    art_ids = {a.artifact_id for a in artifacts}
    produced_ev = {a.evidence_type for a in artifacts}
    missing: list[str] = []
    reasons: list[str] = []

    for g in goals:
        for req_ev in g.required_evidence_types:
            if req_ev not in produced_ev:
                missing.append(req_ev.value)
        if g.status == "VERIFIED":
            if not g.supporting_artifact_ids or not any(aid in art_ids for aid in g.supporting_artifact_ids):
                reasons.append(f"Goal {g.goal_id} 标为 VERIFIED 但未绑定有效 artifact_id")

    if missing:
        reasons.append(f"缺少 Playbook 必查证据类型: {sorted(set(missing))}")

    if primary_intent == PrimaryIntent.AB_COMPARISON and len(set(required_dataset_ids)) < 2:
        reasons.append("AB_COMPARISON 未覆盖至少 2 个不同 dataset_id，禁止单臂交账")

    if reasons:
        return GateDecision(
            passed=False,
            stop_reason="GATE_REJECTED",
            missing_evidence=sorted(set(missing)),
            rejection_reasons=reasons,
        )

    return GateDecision(passed=True, stop_reason="GOALS_VERIFIED")
