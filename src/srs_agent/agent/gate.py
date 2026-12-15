"""纯 Python 确定性 Closure Gate（0 LLM 消耗）与双层变焦感知语义指纹判重器（v6.2）。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
import re
from typing import Any, Literal

from pydantic import BaseModel, Field

from ..schemas import (
    ArtifactRef,
    BudgetConfig,
    EvidenceType,
    GoalItem,
    PrimaryIntent,
    ScopeFilter,
    ToolArtifact,
)
from ..tools.registry import (
    compute_zoom_invariant_semantic_fingerprint,
    extract_scope_time_bounds,
)

_EVIDENCE_REMEDIATION_HINTS: dict[str, str] = {
    EvidenceType.CONFOUNDER_CHECK.value: "请补调 compute_stats(op='check_confounders') 完成 A/B 混杂因子齐性体检",
    EvidenceType.GROUP_COMPARISON.value: "请补调 compute_stats(op='compare_groups') 完成双臂统计对比",
    EvidenceType.BAR_CHART.value: "SPF 存在未生效(OFF)样本，请补调 render_chart(chart_type='bar', category_field='spf_off_reasons') 输出多因拆解条形图",
    EvidenceType.METRIC_COUPLING.value: "请补调 analyze_series(op='coupling') 完成指标耦合/第 2 轮定向因果证伪复扫",
    EvidenceType.CHANGEPOINT_SCAN.value: "请补调 analyze_series(op='changepoint') 完成时序突变点检测",
    EvidenceType.STATS_SUMMARY.value: "请补调 compute_stats(op='summary') 完成基础分布统计",
    EvidenceType.SERIES_PROFILE.value: "请补调 analyze_series(op='profile') 完成波形轮廓与抖动率提取",
    EvidenceType.ACTIVATION_RATIO.value: "请补调 compute_stats(op='activation_ratio') 完成三层口径特性生效比例统计",
    EvidenceType.SCATTER_CHART.value: "请补调 render_chart(chart_type='scatter') 生成时序散点图",
    EvidenceType.CDF_CHART.value: "请补调 render_chart(chart_type='cdf') 生成累积分布图",
}


@dataclass
class GateDecision:
    passed: bool
    stop_reason: str
    missing_evidence: list[str] = field(default_factory=list)
    rejection_reasons: list[str] = field(default_factory=list)


class DedupCheckResult(tuple):  # type: ignore[type-arg]
    """同时兼容既有二元组解包 `is_dup, reason = guard.check_and_record(...)` 与布尔上下文 `if guard.check_and_record(...):`。"""

    def __new__(cls, is_duplicate: bool, reason: str = "") -> DedupCheckResult:
        return super().__new__(cls, (bool(is_duplicate), str(reason)))

    @property
    def is_duplicate(self) -> bool:
        return bool(self[0])

    @property
    def reason(self) -> str:
        return str(self[1])

    def __bool__(self) -> bool:
        return bool(self[0])

    def __eq__(self, other: object) -> bool:
        if isinstance(other, bool):
            return bool(self[0]) is other
        return super().__eq__(other)


def _parse_hms_to_seconds(hms: str | None) -> float | None:
    if not hms:
        return None
    m = re.match(r"^\s*(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?\s*$", str(hms))
    if not m:
        return None
    hh = int(m.group(1))
    mm = int(m.group(2))
    ss = int(m.group(3) or 0)
    frac = float(f"0.{m.group(4)}") if m.group(4) else 0.0
    return hh * 3600.0 + mm * 60.0 + ss + frac


def estimate_effective_window_slots(
    scope: ScopeFilter | None = None,
    *,
    explicit_window_slots: int | None = None,
    scs_khz: int = 30,
    dataset_total_slots: int | None = None,
) -> int | None:
    """按 v6.2 第 3.4.3 节四级优先级估算查询覆盖的等效时隙跨度 `eff_window_slots`：
    1. 显式传入的 `explicit_window_slots`；
    2. `scope.slot_range` 非空时取 `max(1, end - start)`；
    3. `scope.wall_time_range` 起止均非空时按 `scs_khz`（30 kHz -> 2000 slots/s）换算；
    4. 回退 `dataset_total_slots`（若已知）。
    """
    if explicit_window_slots is not None and int(explicit_window_slots) > 0:
        return int(explicit_window_slots)
    if scope is not None:
        if scope.slot_range is not None:
            s0, s1 = scope.slot_range
            return max(1, abs(int(s1) - int(s0)))
        if scope.wall_time_range is not None:
            t_start = _parse_hms_to_seconds(scope.wall_time_range[0])
            t_end = _parse_hms_to_seconds(scope.wall_time_range[1])
            if t_start is not None and t_end is not None:
                delta_s = t_end - t_start
                if delta_s < 0:
                    delta_s += 86400.0
                slots_per_sec = max(1, (max(15, int(scs_khz)) // 15) * 1000)
                return max(1, int(round(max(0.001, delta_s) * slots_per_sec)))
    if dataset_total_slots is not None and int(dataset_total_slots) > 0:
        return int(dataset_total_slots)
    return None


class SemanticDedupGuard:
    """双层变焦与区间位置感知语义指纹判重：
    - 拦截同指纹且区间重叠（IoU >= 0.5）与尺度相近（`[0.5x, 2.0x]`）的空转重试；
    - 豁免时间起止不相交/低重叠的平移窗口（`IoU < 0.5`，追加记录以同时拦截 A->B->A 往返空转）；
    - 豁免跨量级（`< 0.5x` 局部下钻或 `> 2.0x` 扩展视野，以及全量 ↔ 子窗切换）合法变焦并刷新窗口基准；
    - 支持 `export_state()` / `export_bounds_state()` / `from_state(state, bounds_state=None)` 无损序列化至 LangGraph 检查点。
    """

    def __init__(
        self,
        initial_state: dict[str, int] | None = None,
        initial_bounds: dict[str, list[Any]] | None = None,
    ) -> None:
        self._seen: dict[str, int] = {
            self._to_key(k): max(0, int(v)) for k, v in (initial_state or {}).items()
        }
        self._bounds: dict[str, list[tuple[str, float, float, int]]] = {}
        for k, raw_entries in (initial_bounds or {}).items():
            key = self._to_key(k)
            parsed: list[tuple[str, float, float, int]] = []
            for item in raw_entries or []:
                if isinstance(item, (list, tuple)) and len(item) >= 4:
                    ax = str(item[0])
                    lo, hi = float(item[1]), float(item[2])
                    if hi < lo:
                        lo, hi = hi, lo
                    win = self._norm_window(int(item[3]))
                    parsed.append((ax, lo, hi, win))
            if parsed:
                self._bounds[key] = parsed

    @staticmethod
    def _to_key(semantic_fingerprint: Any) -> str:
        return (
            str.__str__(semantic_fingerprint)
            if isinstance(semantic_fingerprint, str)
            else str(semantic_fingerprint)
        )

    @staticmethod
    def _norm_window(window_slots: int | None) -> int:
        if window_slots is None or int(window_slots) <= 0:
            return 0
        return int(window_slots)

    @staticmethod
    def _norm_bounds(
        *,
        window_bounds: tuple[str, float, float] | tuple[float, float] | list[Any] | None = None,
        scope: ScopeFilter | None = None,
        semantic_fingerprint: Any = None,
    ) -> tuple[str, float, float] | None:
        raw = window_bounds
        if raw is None and scope is not None:
            raw = extract_scope_time_bounds(scope)
        if raw is None and semantic_fingerprint is not None:
            raw = getattr(semantic_fingerprint, "window_bounds", None)
        if raw is None:
            return None
        if isinstance(raw, (tuple, list)):
            if len(raw) == 3:
                ax = str(raw[0])
                lo, hi = float(raw[1]), float(raw[2])
                if hi < lo:
                    lo, hi = hi, lo
                return (ax, lo, hi)
            if len(raw) == 2:
                lo, hi = float(raw[0]), float(raw[1])
                if hi < lo:
                    lo, hi = hi, lo
                return ("slot", lo, hi)
        return None

    @staticmethod
    def _interval_iou(lo1: float, hi1: float, lo2: float, hi2: float) -> float:
        inter = max(0.0, min(hi1, hi2) - max(lo1, lo2))
        union = max(hi1, hi2) - min(lo1, lo2)
        if union <= 0.0:
            return 1.0 if (lo1 == lo2 and hi1 == hi2) else 0.0
        return inter / union

    @staticmethod
    def _ratio_is_duplicate(prev_win: int, cur_win: int) -> bool:
        if prev_win > 0 and cur_win > 0:
            if cur_win < prev_win * 0.5 or cur_win > prev_win * 2.0:
                return False
            return True
        if (prev_win == 0) != (cur_win == 0):
            # 全时段无界窗口(0) <-> 显式局部时隙窗(>0) 属于合法视野缩放
            return False
        return True

    def is_duplicate(
        self,
        semantic_fingerprint: str,
        window_slots: int | None = None,
        *,
        window_bounds: tuple[str, float, float] | tuple[float, float] | list[Any] | None = None,
        scope: ScopeFilter | None = None,
    ) -> bool:
        """只读判定是否为重复语义查询（不修改内部判重账本）。"""
        fp_key = self._to_key(semantic_fingerprint)
        if fp_key not in self._seen:
            return False
        cur_win = self._norm_window(window_slots)
        cur_bounds = self._norm_bounds(
            window_bounds=window_bounds,
            scope=scope,
            semantic_fingerprint=semantic_fingerprint,
        )
        if cur_bounds is not None:
            cur_ax, cur_lo, cur_hi = cur_bounds
            same_axis_entries = [e for e in self._bounds.get(fp_key, []) if e[0] == cur_ax]
            if same_axis_entries:
                for _, lo, hi, prev_win in same_axis_entries:
                    if self._ratio_is_duplicate(prev_win, cur_win) and (
                        self._interval_iou(cur_lo, cur_hi, lo, hi) >= 0.5
                    ):
                        return True
                return False
        prev_win = self._seen[fp_key]
        return self._ratio_is_duplicate(prev_win, cur_win)

    def record(
        self,
        semantic_fingerprint: str,
        window_slots: int | None = None,
        *,
        window_bounds: tuple[str, float, float] | tuple[float, float] | list[Any] | None = None,
        scope: ScopeFilter | None = None,
    ) -> None:
        """记录或刷新语义指纹对应的等效时隙窗口与时间区间基准。"""
        fp_key = self._to_key(semantic_fingerprint)
        cur_win = self._norm_window(window_slots)
        self._seen[fp_key] = cur_win
        cur_bounds = self._norm_bounds(
            window_bounds=window_bounds,
            scope=scope,
            semantic_fingerprint=semantic_fingerprint,
        )
        if cur_bounds is not None:
            cur_ax, cur_lo, cur_hi = cur_bounds
            new_entry = (cur_ax, cur_lo, cur_hi, cur_win)
            entries = list(self._bounds.get(fp_key) or [])
            updated: list[tuple[str, float, float, int]] = []
            replaced = False
            for ent in entries:
                ax, lo, hi, prev_win = ent
                overlaps = ax == cur_ax and (
                    min(cur_hi, hi) > max(cur_lo, lo) or (cur_lo == cur_hi == lo == hi)
                )
                is_zoom = not self._ratio_is_duplicate(prev_win, cur_win)
                high_overlap = overlaps and self._interval_iou(cur_lo, cur_hi, lo, hi) >= 0.5
                if overlaps and (is_zoom or high_overlap):
                    if not replaced:
                        updated.append(new_entry)
                        replaced = True
                else:
                    updated.append(ent)
            if not replaced:
                updated.append(new_entry)
            self._bounds[fp_key] = updated

    def check_and_record(
        self,
        semantic_fingerprint: str,
        window_slots: int | None = None,
        *,
        window_bounds: tuple[str, float, float] | tuple[float, float] | list[Any] | None = None,
        scope: ScopeFilter | None = None,
    ) -> DedupCheckResult:
        """前置判重并更新账本：
        - 非重复、平移不相交窗口（IoU < 0.5）或命中 `<0.5x / >2.0x` 合法变焦：更新窗口基准，返回 `DedupCheckResult(False, "")`；
        - `[0.5x, 2.0x]` 同尺度且高重叠（IoU >= 0.5）重复：保持原窗口基准不变，返回 `DedupCheckResult(True, "REDUNDANT_...")`。
        """
        if not self.is_duplicate(
            semantic_fingerprint,
            window_slots=window_slots,
            window_bounds=window_bounds,
            scope=scope,
        ):
            self.record(
                semantic_fingerprint,
                window_slots=window_slots,
                window_bounds=window_bounds,
                scope=scope,
            )
            return DedupCheckResult(False, "")
        return DedupCheckResult(True, f"REDUNDANT_SEMANTIC_RETRY(fp={self._to_key(semantic_fingerprint)})")

    def export_state(self) -> dict[str, int]:
        """导出纯 JSON 原生字典供 LangGraph 状态检查点持久化。"""
        return {self._to_key(k): int(v) for k, v in self._seen.items()}

    def export_bounds_state(self) -> dict[str, list[list[Any]]]:
        """导出纯 JSON 原生区间坐标账本供 LangGraph 状态检查点持久化。"""
        return {
            self._to_key(k): [[ax, float(lo), float(hi), int(w)] for (ax, lo, hi, w) in entries]
            for k, entries in self._bounds.items()
        }

    @classmethod
    def from_state(
        cls,
        state: dict[str, int] | None = None,
        bounds_state: dict[str, list[Any]] | None = None,
    ) -> SemanticDedupGuard:
        """从 LangGraph `dedup_ledger` / `dedup_bounds_ledger` 字典恢复判重器实例。"""
        return cls(initial_state=state, initial_bounds=bounds_state)


class CyclicGateOutcome(BaseModel):
    """v6.2 三态环路 Closure Gate 验收输出（同时同步设计文档 GateOutcome 别名字段）。"""

    verdict: Literal["PASS", "LOOPBACK_TO_PLANNER", "BUDGET_FREEZE"]
    stop_reason: str
    missing_evidence_types: list[str] = Field(default_factory=list)
    missing_descriptions: list[str] = Field(default_factory=list)
    feedback_prompt: str = ""
    # 设计文档 3.2 / 3.4.4 节对称镜像字段
    missing_evidence: list[str] = Field(default_factory=list)
    missing_causal_checks: list[str] = Field(default_factory=list)
    rejection_reasons: list[str] = Field(default_factory=list)
    remediation_hint: str = ""

    def model_post_init(self, __context: Any) -> None:
        if self.missing_evidence_types and not self.missing_evidence:
            self.missing_evidence = list(self.missing_evidence_types)
        elif self.missing_evidence and not self.missing_evidence_types:
            self.missing_evidence_types = list(self.missing_evidence)

        if self.missing_descriptions and not self.rejection_reasons:
            self.rejection_reasons = list(self.missing_descriptions)
        elif self.rejection_reasons and not self.missing_descriptions:
            self.missing_descriptions = list(self.rejection_reasons)

        if self.feedback_prompt and not self.remediation_hint:
            self.remediation_hint = self.feedback_prompt
        elif self.remediation_hint and not self.feedback_prompt:
            self.feedback_prompt = self.remediation_hint

    @property
    def passed(self) -> bool:
        return self.verdict == "PASS"


# 兼容设计文档 3.2 / 3.4.4 节类名引用
GateOutcome = CyclicGateOutcome


def _detect_spf_off_from_artifacts(artifacts: Sequence[ArtifactRef | ToolArtifact]) -> bool:
    """若传入的产物中包含完整 ToolArtifact 且检出 SPF `off_total > 0`，自动识别条件拆解条形图需求。"""
    for art in artifacts:
        if art.evidence_type != EvidenceType.ACTIVATION_RATIO:
            continue
        sd = getattr(art, "summary_dict", None)
        if not isinstance(sd, dict):
            continue
        act_map = sd.get("activation") or {}
        if isinstance(act_map, dict):
            for cell_payload in act_map.values():
                if isinstance(cell_payload, dict):
                    off_bd = cell_payload.get("off_breakdown") or {}
                    if isinstance(off_bd, dict) and int(off_bd.get("off_total") or 0) > 0:
                        return True
    return False


def evaluate_cyclic_closure_gate(
    *,
    primary_intent: PrimaryIntent,
    goals: Sequence[GoalItem] = (),
    artifacts: Sequence[ArtifactRef | ToolArtifact] = (),
    required_dataset_ids: Sequence[str] = (),
    steps_taken: int = 0,
    elapsed_seconds: float = 0.0,
    budget: BudgetConfig | None = None,
    max_steps: int | None = None,
    max_seconds: float | None = None,
    max_model_calls: int | None = None,
    llm_calls_count: int = 0,
    stalled_rounds: int = 0,
    max_stalled_rounds: int = 2,
    gate_loopbacks: int = 0,
    max_gate_loopbacks: int = 2,
    need_spf_off_bar: bool = False,
    spf_off_total: int = 0,
    causal_evaluation: dict[str, Any] | None = None,
    hypothesis_rounds: int = 1,
    plan_action: Any = None,
    plan_steps: Sequence[Any] = (),
) -> CyclicGateOutcome:
    """v6.2 五维确定性环路 Closure Gate（0 LLM Token 消耗）：
    1. Playbook `GoalItem` / `PlanStep` 必查证据齐备与真实落盘 `artifact_id` 绑定；
    2. SPF 未生效（`off_total > 0`）条件 `BAR_CHART` 多因拆解证据核查；
    3. `AB_COMPARISON` 跨双数据集覆盖与 `CONFOUNDER_CHECK`（或 `JOINT_L1_L2_ANALYSIS`）混杂体检硬断言；
    4. 领域因果图第 2 轮证伪完备性（`should_run_round2` 且 `hypothesis_rounds < 2` 且非纯 `SUPPLEMENT_FACTS`）；
    5. 预算（`BudgetConfig`: `max_steps` / `max_seconds` / `max_model_calls`）与防死锁（`stalled_rounds < 2`, `gate_loopbacks < 2`）三态裁决：
       - 零缺口 -> `PASS` (`GOALS_VERIFIED`)
       - 有缺口且预算/进展正常 -> `LOOPBACK_TO_PLANNER` (`GATE_LOOPBACK`)
       - 有缺口但触达预算或停滞上限 -> `BUDGET_FREEZE` (`BUDGET_EXHAUSTED` | `STALLED_FORCE_FREEZE`)
    """
    art_ids = {a.artifact_id for a in artifacts}
    produced_ev = {a.evidence_type for a in artifacts}

    missing_ev: list[str] = []
    missing_causal_checks: list[str] = []
    missing_descriptions: list[str] = []

    def _add_missing_ev(ev_val: str) -> None:
        if ev_val and ev_val not in missing_ev:
            missing_ev.append(ev_val)

    # Check 1: Playbook GoalItem 与 PlanStep 必查证据类型 & VERIFIED 真实 artifact_id 绑定
    goal_missing_ev: list[str] = []
    for g in goals:
        if g.status == "BOUNDARY_REACHED":
            continue
        for req_ev in g.required_evidence_types:
            if req_ev not in produced_ev:
                _add_missing_ev(req_ev.value)
                if req_ev.value not in goal_missing_ev:
                    goal_missing_ev.append(req_ev.value)
        if g.status == "VERIFIED":
            if not g.supporting_artifact_ids or not any(aid in art_ids for aid in g.supporting_artifact_ids):
                missing_descriptions.append(f"Goal {g.goal_id} 标为 VERIFIED 但未绑定有效落盘 artifact_id")

    for ps in plan_steps:
        ps_status = str(ps.get("status") if isinstance(ps, dict) else getattr(ps, "status", ""))
        if ps_status in ("SKIPPED", "BOUNDARY_REACHED"):
            continue
        req_evs = (
            ps.get("required_evidence_types")
            if isinstance(ps, dict)
            else getattr(ps, "required_evidence_types", None)
        ) or []
        for raw_ev in req_evs:
            ev_str = raw_ev.value if isinstance(raw_ev, EvidenceType) else str(raw_ev)
            if ev_str and not any(pe.value == ev_str for pe in produced_ev):
                _add_missing_ev(ev_str)
                if ev_str not in goal_missing_ev:
                    goal_missing_ev.append(ev_str)
        if ps_status in ("VERIFIED", "COMPLETED"):
            step_aid = ps.get("artifact_id") if isinstance(ps, dict) else getattr(ps, "artifact_id", None)
            step_aids = ps.get("artifact_ids") if isinstance(ps, dict) else getattr(ps, "artifact_ids", None)
            bound_ids = [str(x) for x in (step_aids or []) if x] + ([str(step_aid)] if step_aid else [])
            if bound_ids and not any(aid in art_ids for aid in bound_ids):
                sid = ps.get("step_id") if isinstance(ps, dict) else getattr(ps, "step_id", "unknown")
                missing_descriptions.append(f"PlanStep {sid} 绑定的 artifact_id 不存在于有效产物集中")

    if goal_missing_ev:
        missing_descriptions.append(f"缺少 Playbook/Plan 必查证据类型: {goal_missing_ev}")

    # Check 2: SPF 未生效(off_total > 0) 条件多因拆解横向条形图
    spf_off_active = (
        bool(need_spf_off_bar)
        or int(spf_off_total or 0) > 0
        or (
            primary_intent == PrimaryIntent.FEATURE_AUDIT
            and _detect_spf_off_from_artifacts(artifacts)
        )
    )
    if spf_off_active and EvidenceType.BAR_CHART not in produced_ev:
        _add_missing_ev(EvidenceType.BAR_CHART.value)
        missing_descriptions.append(
            "SPF 特性检出未生效(off_total > 0)样本，缺少非互斥原因拆解横向条形图(bar_chart)"
        )

    # Check 3: AB_COMPARISON 双数据集覆盖与混杂因子体检硬断言
    if primary_intent == PrimaryIntent.AB_COMPARISON:
        distinct_ds = {str(d) for d in required_dataset_ids if d}
        if len(distinct_ds) < 2:
            missing_descriptions.append("AB_COMPARISON 未覆盖至少 2 个不同 dataset_id，严禁单臂交账")
        if (
            EvidenceType.CONFOUNDER_CHECK not in produced_ev
            and EvidenceType.JOINT_L1_L2_ANALYSIS not in produced_ev
        ):
            _add_missing_ev(EvidenceType.CONFOUNDER_CHECK.value)
            missing_descriptions.append(
                "AB_COMPARISON 缺少混杂因子齐性核查证据(confounder_check 或 joint_l1_l2_analysis)"
            )

    # Check 4: 领域因果图第 2 轮证伪完备性
    plan_act_str = str(getattr(plan_action, "value", plan_action) or "")
    followup = (causal_evaluation or {}).get("followup_plan") if isinstance(causal_evaluation, dict) else None
    if (
        isinstance(followup, dict)
        and bool(followup.get("should_run_round2"))
        and int(hypothesis_rounds) < 2
        and plan_act_str != "SUPPLEMENT_FACTS"
    ):
        for col in (
            list(followup.get("focus_metrics") or [])
            + list(followup.get("check_discrete") or [])
            + list(followup.get("focus_arrays") or [])
        ):
            col_s = str(col).strip()
            if col_s and col_s not in missing_causal_checks:
                missing_causal_checks.append(col_s)
        if not missing_causal_checks:
            missing_causal_checks.append("round2_targeted_coupling_scan")
        _add_missing_ev(EvidenceType.METRIC_COUPLING.value)
        r2_reason = str(followup.get("reason") or "第 1 轮假设未收敛")
        missing_descriptions.append(
            f"领域因果图要求补跑第 2 轮定向证伪复扫({r2_reason})，待核查指标: {missing_causal_checks}"
        )

    # 五维零缺失 -> 直接 PASS
    if not missing_descriptions:
        return CyclicGateOutcome(
            verdict="PASS",
            stop_reason="GOALS_VERIFIED",
        )

    # Check 5: 存在缺口时按预算与防死锁边界裁决 LOOPBACK_TO_PLANNER vs BUDGET_FREEZE
    eff_budget = budget or BudgetConfig()
    eff_max_steps = int(max_steps if max_steps is not None else eff_budget.max_steps)
    eff_max_seconds = float(max_seconds if max_seconds is not None else eff_budget.max_seconds)
    eff_max_model_calls = int(
        max_model_calls if max_model_calls is not None else eff_budget.max_model_calls
    )

    action_tips = [
        _EVIDENCE_REMEDIATION_HINTS[ev]
        for ev in missing_ev
        if ev in _EVIDENCE_REMEDIATION_HINTS
    ]
    if missing_causal_checks:
        action_tips.append(
            f"第 2 轮因果核查请传入 focus_metrics/focus_arrays={missing_causal_checks}"
        )

    budget_hit = (
        steps_taken >= eff_max_steps
        or elapsed_seconds >= eff_max_seconds
        or (eff_max_model_calls > 0 and llm_calls_count >= eff_max_model_calls)
    )
    stalled_hit = stalled_rounds >= max_stalled_rounds or gate_loopbacks >= max_gate_loopbacks

    if budget_hit or stalled_hit:
        freeze_reason = "BUDGET_EXHAUSTED" if budget_hit else "STALLED_FORCE_FREEZE"
        freeze_prompt = (
            f"门禁冻结({freeze_reason})：已触达预算或无进展回环上限，以下证据缺口需在 PARTIAL_BUDGET 报告边界中诚实披露："
            + "；".join(missing_descriptions)
        )
        return CyclicGateOutcome(
            verdict="BUDGET_FREEZE",
            stop_reason=freeze_reason,
            missing_evidence_types=missing_ev,
            missing_descriptions=missing_descriptions,
            missing_causal_checks=missing_causal_checks,
            feedback_prompt=freeze_prompt,
        )

    loopback_prompt = (
        "Closure Gate 验收未通过，请仅针对以下缺失证据派发增量补证工具（严禁重复已通过步骤）：\n"
        + "\n".join(f"- 缺口：{desc}" for desc in missing_descriptions)
        + ("\n" + "\n".join(f"- 补证建议：{tip}" for tip in action_tips) if action_tips else "")
    )
    return CyclicGateOutcome(
        verdict="LOOPBACK_TO_PLANNER",
        stop_reason="GATE_LOOPBACK",
        missing_evidence_types=missing_ev,
        missing_descriptions=missing_descriptions,
        missing_causal_checks=missing_causal_checks,
        feedback_prompt=loopback_prompt,
    )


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
    """5 项纯 Python 硬门禁（保留 v6.1 100% 向后兼容签名与语义）：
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

