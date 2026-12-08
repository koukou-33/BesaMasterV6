"""意图路由矩阵与声明式诊断 Playbook 加载器。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from ..schemas import EvidenceType, GoalItem, PrimaryIntent


class PlaybookLibrary:
    """加载 intent_matrix.yaml 与全部 playbooks/*.yaml 并构建 Goal Ledger。"""

    def __init__(self, assets_root: Path | str) -> None:
        self.assets_root = Path(assets_root)
        self.intent_matrix: dict[str, Any] = {}
        self.intents_by_name: dict[str, dict[str, Any]] = {}
        self.playbooks: dict[str, dict[str, Any]] = {}
        self.reload()

    def reload(self) -> None:
        pb_dir = self.assets_root / "playbooks"
        im_path = pb_dir / "intent_matrix.yaml"
        if im_path.exists():
            self.intent_matrix = yaml.safe_load(im_path.read_text(encoding="utf-8")) or {}
            self.intents_by_name = {
                str(item["primary_intent"]): item for item in (self.intent_matrix.get("intents") or [])
            }
        self.playbooks.clear()
        for p in sorted(pb_dir.glob("*.yaml")):
            if p.name == "intent_matrix.yaml":
                continue
            data = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
            pid = str(data.get("playbook_id") or p.stem)
            self.playbooks[pid] = data

    def get_intent_spec(self, intent: PrimaryIntent) -> dict[str, Any]:
        return self.intents_by_name.get(intent.value, {})

    def get_playbook(self, playbook_id: str | None) -> dict[str, Any] | None:
        if not playbook_id:
            return None
        return self.playbooks.get(playbook_id)

    def build_goal_ledger(
        self,
        playbook_id: str | None,
        extra_evidence_types: list[EvidenceType] | None = None,
    ) -> list[GoalItem]:
        goals: list[GoalItem] = []
        pb = self.get_playbook(playbook_id)
        if pb:
            for idx, step in enumerate(pb.get("required_steps") or [], start=1):
                ev = EvidenceType(step["evidence_type"])
                goals.append(
                    GoalItem(
                        goal_id=f"g{idx}",
                        description=str(step.get("description") or ev.value),
                        required_evidence_types=[ev],
                    )
                )
        for j, ev in enumerate(extra_evidence_types or [], start=len(goals) + 1):
            if not any(ev in g.required_evidence_types for g in goals):
                goals.append(
                    GoalItem(
                        goal_id=f"g{j}",
                        description=f"复合问句附加核验目标: {ev.value}",
                        required_evidence_types=[ev],
                    )
                )
        return goals
