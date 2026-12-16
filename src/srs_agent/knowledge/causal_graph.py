"""声明式 5G NR L1 SRS 领域因果排查图加载器与确定性假设检验评估器。

将 `scan_co_moving_metrics` 的深度因果证据（伴随变化、离散状态翻转、双小区 DiD 差分、
Lead-Lag 领先滞后、1D 非线性阈值规则、数组级变化）映射为确定性的
`CONFIRMED` / `PLAUSIBLE` / `FALSIFIED` / `INSUFFICIENT_DATA` 假设排序结论，
并生成严格有界（最多 2 轮）的 Round-2 定向跟进计划。
"""

from __future__ import annotations

import math
import os
import re
from pathlib import Path
from typing import Any

import yaml

from ..config import _default_repo_root

VALID_HYPOTHESIS_STATUSES = frozenset(
    {"CONFIRMED", "PLAUSIBLE", "FALSIFIED", "INSUFFICIENT_DATA"}
)
VALID_DID_PATTERNS = frozenset(
    {"cell_exclusive_jump", "common_drift_threshold_gap", "common_drift_no_gap"}
)
VALID_DID_EXPECTATIONS = VALID_DID_PATTERNS | frozenset({"any"})
VALID_TEMPORAL_ROLES = frozenset({"LEADING", "COINCIDENT", "LAGGING"})
VALID_TEMPORAL_EXPECTATIONS = VALID_TEMPORAL_ROLES | frozenset(
    {"LEADING_OR_COINCIDENT", "ANY"}
)
VALID_CRITERION_TYPES = frozenset(
    {
        "did_pattern",
        "temporal_role",
        "threshold_rule",
        "co_moving",
        "metric_stable",
        "discrete_flip",
        "discrete_no_flip",
        "array_change",
        "array_stable",
        "did_pattern_mismatch",
        "no_threshold_rule",
    }
)

_STATUS_RANK = {
    "CONFIRMED": 3,
    "PLAUSIBLE": 2,
    "INSUFFICIENT_DATA": 1,
    "FALSIFIED": 0,
}

_ARRAY_BASE_RE = re.compile(r"^([A-Za-z0-9_]+)\[\d+\]$")


def _resolve_causal_graphs_dir(knowledge_dir: Path | str | None = None) -> Path:
    if knowledge_dir is not None:
        base = Path(knowledge_dir)
    else:
        env_dir = os.getenv("SRS_KNOWLEDGE_DIR")
        base = Path(env_dir) if env_dir else (_default_repo_root() / "knowledge_assets")

    candidates = [
        base / "playbooks" / "causal_graphs",
        base / "causal_graphs",
        base,
    ]
    for cand in candidates:
        if cand.is_dir() and (cand.name == "causal_graphs" or any(cand.glob("*.yaml"))):
            if cand != base or base.name == "causal_graphs":
                return cand
    return base / "playbooks" / "causal_graphs"


def load_causal_graphs(knowledge_dir: Path | str | None = None) -> list[dict[str, Any]]:
    """加载 `knowledge_assets/playbooks/causal_graphs/*.yaml` 中全部领域因果图定义。"""
    cg_dir = _resolve_causal_graphs_dir(knowledge_dir)
    if not cg_dir.is_dir():
        return []
    graphs: list[dict[str, Any]] = []
    for path in sorted(cg_dir.glob("*.yaml")):
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict) and raw.get("id"):
            graphs.append(raw)
    return graphs


def find_causal_graph_for_metric(
    metric: str,
    knowledge_dir: Path | str | None = None,
) -> dict[str, Any] | None:
    """按目标指标名查找匹配的领域因果图（精确匹配优先，回退忽略大小写匹配）。"""
    if not metric:
        return None
    target = str(metric).strip()
    target_lower = target.lower()
    graphs = load_causal_graphs(knowledge_dir)

    for g in graphs:
        t_metrics = [str(m) for m in (g.get("target_metrics") or [])]
        if target in t_metrics:
            return g
    for g in graphs:
        t_metrics = [str(m).lower() for m in (g.get("target_metrics") or [])]
        if target_lower in t_metrics:
            return g
    return None


def _safe_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def _fmt_num(val: Any, digits: int = 3) -> str:
    fv = _safe_float(val)
    if fv is None:
        return "N/A"
    if abs(fv - round(fv)) < 1e-6 and abs(fv) < 1e9:
        return str(int(round(fv)))
    return f"{fv:.{digits}f}".rstrip("0").rstrip(".")


def _normalize_entry_list(
    raw: Any,
    *,
    name_keys: tuple[str, ...] = ("metric", "metric_name", "name", "array_name", "family"),
) -> list[dict[str, Any]]:
    """兼容 list[dict]、dict[metric -> dict] 或包装字典（如 {metrics: [...]}）。"""
    if raw is None:
        return []
    if isinstance(raw, list):
        return [dict(item) for item in raw if isinstance(item, dict)]
    if isinstance(raw, dict):
        for wrapper_key in ("metrics", "items", "comparisons", "rules", "changes", "flips"):
            inner = raw.get(wrapper_key)
            if isinstance(inner, list):
                return [dict(item) for item in inner if isinstance(item, dict)]
        out: list[dict[str, Any]] = []
        for k, v in raw.items():
            if isinstance(v, dict):
                item = dict(v)
                if not any(item.get(nk) for nk in name_keys):
                    item[name_keys[0]] = str(k)
                out.append(item)
        return out
    return []


def _extract_name(
    item: dict[str, Any],
    name_keys: tuple[str, ...] = ("metric", "metric_name", "name", "array_name", "family"),
) -> str | None:
    for k in name_keys:
        v = item.get(k)
        if v is not None and str(v).strip():
            return str(v).strip()
    return None


def _base_array_name(name: str) -> str:
    m = _ARRAY_BASE_RE.match(name)
    return m.group(1) if m else name


class _EvidenceIndex:
    """将 Round-1（及可选 Round-2）`scan_co_moving_metrics` 结果归一化为确定性查询索引。"""

    def __init__(
        self,
        coupling_result: dict[str, Any] | None,
        round2_evidence: dict[str, Any] | None = None,
    ) -> None:
        r1 = coupling_result if isinstance(coupling_result, dict) else {}
        r2 = round2_evidence if isinstance(round2_evidence, dict) else None

        self.primary_metric: str = str(
            r1.get("primary_metric")
            or r1.get("anchor_metric")
            or (r2.get("primary_metric") if r2 else "")
            or (r2.get("anchor_metric") if r2 else "")
            or ""
        )
        self.target_cell: str | None = r1.get("target_cell") or (
            r2.get("target_cell") if r2 else None
        )
        self.peer_cell: str | None = r1.get("peer_cell") or (
            r2.get("peer_cell") if r2 else None
        )

        self.co_moving: dict[str, dict[str, Any]] = {}
        self.stable: dict[str, dict[str, Any]] = {}
        self.did: dict[str, dict[str, Any]] = {}
        self.lead_lag: dict[str, dict[str, Any]] = {}
        self.thresholds: dict[str, list[dict[str, Any]]] = {}
        self.discrete: dict[str, dict[str, Any]] = {}
        self.arrays: dict[str, list[dict[str, Any]]] = {}

        self._ingest_round(r1)
        if r2 is not None:
            self._ingest_round(r2)

        # co_moving takes precedence over stable if Round-2 discovered movement
        for m in list(self.co_moving.keys()):
            self.stable.pop(m, None)

        self.observed_scalars: set[str] = (
            set(self.co_moving.keys())
            | set(self.stable.keys())
            | set(self.did.keys())
            | set(self.lead_lag.keys())
            | set(self.thresholds.keys())
            | set(self.discrete.keys())
        )
        self.observed_arrays: set[str] = set(self.arrays.keys())

        # Lowercase lookup indices for resilient fallback matching
        self._scalar_lower: dict[str, str] = {m.lower(): m for m in self.observed_scalars}
        self._array_lower: dict[str, str] = {m.lower(): m for m in self.observed_arrays}

        self.has_did: bool = bool(self.did)
        self.has_lead_lag: bool = bool(self.lead_lag)
        self.has_thresholds: bool = bool(self.thresholds)
        self.has_discrete: bool = bool(self.discrete)
        self.has_arrays: bool = bool(self.arrays)

    def _ingest_round(self, payload: dict[str, Any]) -> None:
        for key in ("co_moving", "co_moving_metrics"):
            for item in _normalize_entry_list(payload.get(key)):
                name = _extract_name(item)
                if name:
                    self.co_moving[name] = item

        for key in ("stable_reference_metrics", "stable_refs", "stable_metrics"):
            for item in _normalize_entry_list(payload.get(key)):
                name = _extract_name(item)
                if name and name not in self.co_moving:
                    self.stable[name] = item

        for item in _normalize_entry_list(payload.get("did_comparison")):
            name = _extract_name(item)
            if name:
                self.did[name] = item

        for item in _normalize_entry_list(payload.get("lead_lag_analysis")):
            name = _extract_name(item)
            if name:
                self.lead_lag[name] = item

        for item in _normalize_entry_list(payload.get("threshold_rules")):
            name = _extract_name(item)
            if name:
                rules = self.thresholds.setdefault(name, [])
                if item not in rules:
                    rules.append(item)

        for item in _normalize_entry_list(payload.get("discrete_flips")):
            name = _extract_name(item)
            if not name:
                continue
            prev = self.discrete.get(name)
            # Keep flipped=True if either round detected a flip
            if prev is None or item.get("flipped") is True or prev.get("flipped") is not True:
                self.discrete[name] = item

        for item in _normalize_entry_list(
            payload.get("array_metric_changes"),
            name_keys=("metric_name", "metric", "array_name", "family", "name"),
        ):
            name = _extract_name(
                item,
                name_keys=("metric_name", "metric", "array_name", "family", "name"),
            )
            if not name:
                continue
            for idx_key in {name, _base_array_name(name)}:
                arr_list = self.arrays.setdefault(idx_key, [])
                if item not in arr_list:
                    arr_list.append(item)

    def resolve_scalar(self, metric: str) -> str | None:
        if metric in self.observed_scalars:
            return metric
        return self._scalar_lower.get(metric.lower())

    def resolve_array(self, metric: str) -> str | None:
        if metric in self.observed_arrays:
            return metric
        return self._array_lower.get(metric.lower())

    def has_strong_threshold(self, metric: str, min_lift: float = 1.5) -> bool:
        key = self.resolve_scalar(metric)
        if not key:
            return False
        for tr in self.thresholds.get(key, []):
            lift = _safe_float(tr.get("lift"))
            if lift is not None and lift >= min_lift:
                return True
        return False

    def is_scalar_stable(self, metric: str, max_z_shift: float = 1.5) -> bool:
        """判定已观测标量指标在事件窗内是否保持平稳（未发生显著跳变或独占漂移）。"""
        key = self.resolve_scalar(metric)
        if not key:
            return False

        # 1. Explicit discrete flip is never stable
        df = self.discrete.get(key)
        if df is not None and df.get("flipped") is True:
            return False

        # 2. Check co_moving entry
        cm = self.co_moving.get(key)
        if cm is not None:
            z = abs(_safe_float(cm.get("z_shift")) or 0.0)
            rho = abs(_safe_float(cm.get("spearman_rho")) or 0.0)
            delta = _safe_float(cm.get("delta"))
            if z >= max_z_shift or (rho >= 0.45 and (delta is None or abs(delta) > 1e-6)):
                return False

        # 3. Check DiD entry
        d = self.did.get(key)
        if d is not None:
            pat = str(d.get("did_pattern") or "")
            td = _safe_float(d.get("target_delta"))
            dd = _safe_float(d.get("did_delta"))
            if pat == "cell_exclusive_jump" and (
                (td is not None and abs(td) > 1e-6) or (dd is not None and abs(dd) > 1e-6)
            ):
                return False
            if pat == "common_drift_threshold_gap" and self.has_strong_threshold(key, 1.5):
                return False
            if pat == "common_drift_threshold_gap" and td is not None and abs(td) >= 2.0:
                return False

        # 4. Strong threshold rule crossed before event indicates non-stable driving factor
        for tr in self.thresholds.get(key, []):
            lift = _safe_float(tr.get("lift"))
            if lift is not None and lift >= 1.8 and tr.get("target_crossed_before_event") is True:
                return False

        return True

    @staticmethod
    def is_array_item_shifted(
        item: dict[str, Any],
        *,
        min_z_shift: float = 1.5,
        min_abs_delta: float = 0.0,
    ) -> bool:
        if item.get("shifted") is True or item.get("significant") is True:
            return True
        z = _safe_float(item.get("z_shift"))
        if z is not None:
            if abs(z) >= min_z_shift:
                return True
            if abs(z) < min_z_shift * 0.5 and item.get("shifted") is False:
                return False

        td = _safe_float(item.get("target_delta"))
        if td is None:
            td = _safe_float(item.get("delta"))
        dd = _safe_float(item.get("did_delta"))
        pre = _safe_float(item.get("target_pre"))
        if pre is None:
            pre = _safe_float(item.get("val_before"))

        if td is not None and abs(td) > max(min_abs_delta, 1e-6):
            if pre is not None and abs(pre) > 1e-6:
                rel = abs(td) / abs(pre)
                if rel >= 0.08:
                    return True
            if pre is not None and abs(pre) <= 1.5 and abs(td) >= 0.08:
                return True
            if abs(td) >= max(1.0, min_abs_delta):
                return True

        if dd is not None and abs(dd) >= max(0.08, min_abs_delta):
            if pre is None or abs(pre) <= 1.5 or abs(dd) >= 1.0:
                return True

        return False


def _eval_criterion(
    crit: dict[str, Any],
    hyp: dict[str, Any],
    ev: _EvidenceIndex,
) -> tuple[str, str | None, list[str]]:
    """评估单条 confirm/falsify 准则，返回 (state, evidence_text, missing_items)。

    state ∈ {"MATCHED", "NOT_MATCHED", "MISSING"}。
    """
    ctype = str(crit.get("type") or "")
    desc = str(crit.get("description") or ctype)

    if ctype == "did_pattern":
        metrics = list(crit.get("metrics") or hyp.get("check_metrics") or [])
        patterns = set(crit.get("patterns") or [])
        direction = str(crit.get("direction") or "any").lower()
        min_abs_did = _safe_float(crit.get("min_abs_did_delta"))
        min_abs_gap = _safe_float(crit.get("min_abs_pre_gap"))

        found_keys = [k for m in metrics if (k := ev.resolve_scalar(m)) and k in ev.did]
        if not found_keys:
            return "MISSING", None, [f"did:{m}" for m in metrics[:3]]

        for k in found_keys:
            d = ev.did[k]
            pat = str(d.get("did_pattern") or "")
            if patterns and pat not in patterns:
                continue
            td = _safe_float(d.get("target_delta"))
            dd = _safe_float(d.get("did_delta"))
            pg = _safe_float(d.get("pre_gap"))
            eff_delta = td if td is not None else dd
            if direction == "negative" and (eff_delta is None or eff_delta >= 0):
                continue
            if direction == "positive" and (eff_delta is None or eff_delta <= 0):
                continue
            if min_abs_did is not None and (dd is None or abs(dd) < min_abs_did):
                continue
            if min_abs_gap is not None and (pg is None or abs(pg) < min_abs_gap):
                continue
            detail = (
                f"DiD({k}): pattern={pat}, target_delta={_fmt_num(td)}, "
                f"peer_delta={_fmt_num(d.get('peer_delta'))}, pre_gap={_fmt_num(pg)}"
            )
            return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    if ctype == "temporal_role":
        metrics = list(crit.get("metrics") or hyp.get("check_metrics") or [])
        roles = {str(r).upper() for r in (crit.get("roles") or [])}
        min_lead = _safe_float(crit.get("min_lead_frames"))

        found_keys = [k for m in metrics if (k := ev.resolve_scalar(m)) and k in ev.lead_lag]
        if not found_keys:
            return "MISSING", None, [f"lead_lag:{m}" for m in metrics[:3]]

        for k in found_keys:
            ll = ev.lead_lag[k]
            role = str(ll.get("temporal_role") or "").upper()
            lead = _safe_float(ll.get("onset_lead_frames"))
            if lead is None:
                lead = _safe_float(ll.get("lead_frames"))
            if roles and role not in roles:
                continue
            if min_lead is not None and lead is not None and lead < min_lead:
                continue
            detail = (
                f"Lead-Lag({k}): role={role}, onset_lead_frames={_fmt_num(lead)}, "
                f"peak_corr={_fmt_num(ll.get('peak_corr'))}"
            )
            return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    if ctype == "threshold_rule":
        metrics = list(crit.get("metrics") or hyp.get("check_metrics") or [])
        direction = crit.get("direction")
        min_lift = _safe_float(crit.get("min_lift")) or 1.5
        min_p = _safe_float(crit.get("min_p_triggered")) or 0.0
        req_target_before = bool(crit.get("require_target_crossed_before_event", False))
        req_peer_not = bool(crit.get("require_peer_not_crossed", False))

        found_keys = [k for m in metrics if (k := ev.resolve_scalar(m)) and k in ev.thresholds]
        if not found_keys:
            observed_any = any(ev.resolve_scalar(m) is not None for m in metrics)
            if not observed_any or not ev.has_thresholds:
                return "MISSING", None, [f"threshold:{m}" for m in metrics[:3]]
            return "NOT_MATCHED", None, []

        for k in found_keys:
            for tr in ev.thresholds.get(k, []):
                tr_dir = str(tr.get("direction") or "")
                if direction and tr_dir and tr_dir != str(direction):
                    continue
                lift = _safe_float(tr.get("lift"))
                p_trig = _safe_float(tr.get("p_anomaly_triggered"))
                if lift is None or lift < min_lift:
                    continue
                if p_trig is not None and p_trig < min_p:
                    continue
                if req_target_before:
                    crossed_before = tr.get("target_crossed_before_event")
                    cross_lead = _safe_float(tr.get("target_cross_lead_frames"))
                    if crossed_before is False:
                        if not (
                            cross_lead is not None
                            and cross_lead >= -1
                            and tr.get("peer_crossed") is False
                        ):
                            continue
                    if crossed_before is None and cross_lead is not None and cross_lead < -1:
                        continue
                if req_peer_not and tr.get("peer_crossed") is True:
                    continue
                detail = (
                    f"Threshold({k} {tr_dir} {_fmt_num(tr.get('threshold'))}): "
                    f"lift={_fmt_num(lift)}, p_trig={_fmt_num(p_trig)}, "
                    f"target_before={tr.get('target_crossed_before_event')}, "
                    f"peer_crossed={tr.get('peer_crossed')}"
                )
                return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    if ctype == "co_moving":
        metrics = list(crit.get("metrics") or hyp.get("check_metrics") or [])
        direction = str(crit.get("direction") or "any").lower()
        min_z = _safe_float(crit.get("min_z_shift")) or 1.5
        min_abs_delta = _safe_float(crit.get("min_abs_delta"))
        min_abs_rho = _safe_float(crit.get("min_abs_rho"))

        observed = [k for m in metrics if (k := ev.resolve_scalar(m)) is not None]
        if not observed:
            return "MISSING", None, [f"metric:{m}" for m in metrics[:3]]

        for k in observed:
            cm = ev.co_moving.get(k)
            if cm is None:
                continue
            delta = _safe_float(cm.get("delta"))
            z = abs(_safe_float(cm.get("z_shift")) or 0.0)
            rho = _safe_float(cm.get("spearman_rho"))
            abs_rho = abs(rho) if rho is not None else 0.0
            cm_dir = str(cm.get("direction") or "").lower()

            if direction == "positive" and not (
                (delta is not None and delta > 0) or (delta is None and cm_dir == "positive")
            ):
                continue
            if direction == "negative" and not (
                (delta is not None and delta < 0) or (delta is None and cm_dir == "negative")
            ):
                continue
            if min_abs_delta is not None and (delta is None or abs(delta) < min_abs_delta):
                continue

            strong_enough = (
                z >= min_z
                or (min_abs_rho is not None and abs_rho >= min_abs_rho)
                or (abs_rho >= 0.40 and (z >= 1.0 or (delta is not None and abs(delta) > 0)))
            )
            if not strong_enough:
                continue
            detail = (
                f"CoMoving({k}): delta={_fmt_num(delta)}, "
                f"z_shift={_fmt_num(z, 2)}, rho={_fmt_num(rho, 3)}"
            )
            return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    if ctype == "metric_stable":
        metrics = list(crit.get("metrics") or hyp.get("check_metrics") or [])
        require_all = bool(crit.get("require_all", False))
        max_z = _safe_float(crit.get("max_z_shift")) or 1.5

        observed = [k for m in metrics if (k := ev.resolve_scalar(m)) is not None]
        if not observed:
            return "MISSING", None, [f"metric:{m}" for m in metrics[:3]]
        if require_all and len(observed) < len(metrics):
            missing = [f"metric:{m}" for m in metrics if ev.resolve_scalar(m) is None]
            return "MISSING", None, missing

        if all(ev.is_scalar_stable(k, max_z_shift=max_z) for k in observed):
            detail = f"Stable({', '.join(observed)})"
            return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    if ctype == "discrete_flip":
        metrics = list(crit.get("metrics") or hyp.get("discrete_flags") or [])
        max_abs_lead = _safe_float(crit.get("max_abs_lead_frames"))
        no_sw_flip = list(crit.get("require_no_switch_flip") or [])
        if no_sw_flip:
            for sw in no_sw_flip:
                sw_k = ev.resolve_scalar(str(sw))
                if sw_k and sw_k in ev.discrete and ev.discrete[sw_k].get("flipped") is True:
                    return "NOT_MATCHED", None, []

        found_keys = [k for m in metrics if (k := ev.resolve_scalar(m)) and k in ev.discrete]
        if not found_keys:
            return "MISSING", None, [f"discrete:{m}" for m in metrics[:3]]

        for k in found_keys:
            df = ev.discrete[k]
            if df.get("flipped") is not True:
                continue
            lead = _safe_float(df.get("lead_frames"))
            if max_abs_lead is not None and lead is not None and abs(lead) > max_abs_lead:
                continue
            detail = (
                f"DiscreteFlip({k}): {df.get('pre_mode')}->{df.get('post_mode')}, "
                f"lead_frames={_fmt_num(lead)}"
            )
            return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    if ctype == "discrete_no_flip":
        metrics = list(crit.get("metrics") or hyp.get("discrete_flags") or [])
        checked: list[str] = []
        for m in metrics:
            k = ev.resolve_scalar(m)
            if k is None:
                continue
            if k in ev.discrete or k in ev.stable or k in ev.co_moving:
                checked.append(k)
        if not checked:
            return "MISSING", None, [f"discrete:{m}" for m in metrics[:3]]

        for k in checked:
            df = ev.discrete.get(k)
            if df is not None and df.get("flipped") is True:
                return "NOT_MATCHED", None, []
            cm = ev.co_moving.get(k)
            if cm is not None and abs(_safe_float(cm.get("z_shift")) or 0.0) >= 2.0:
                return "NOT_MATCHED", None, []

        detail = f"NoDiscreteFlip({', '.join(checked)})"
        return "MATCHED", f"{desc} [{detail}]", []

    if ctype == "array_change":
        metrics = list(crit.get("metrics") or hyp.get("array_metrics") or [])
        min_z = _safe_float(crit.get("min_z_shift")) or 1.5
        min_abs_delta = _safe_float(crit.get("min_abs_delta")) or 0.0

        found_keys = [k for m in metrics if (k := ev.resolve_array(m)) is not None]
        if not found_keys:
            return "MISSING", None, [f"array:{m}" for m in metrics[:3]]

        for k in found_keys:
            for item in ev.arrays.get(k, []):
                if ev.is_array_item_shifted(item, min_z_shift=min_z, min_abs_delta=min_abs_delta):
                    td = item.get("target_delta", item.get("delta"))
                    dd = item.get("did_delta")
                    zs = item.get("z_shift")
                    detail = (
                        f"ArrayChange({k}): target_delta={_fmt_num(td)}, "
                        f"did_delta={_fmt_num(dd)}, z_shift={_fmt_num(zs, 2)}"
                    )
                    return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    if ctype == "array_stable":
        metrics = list(crit.get("metrics") or hyp.get("array_metrics") or [])
        require_all = bool(crit.get("require_all", False))
        max_z = _safe_float(crit.get("max_z_shift")) or 1.5

        found_keys = [k for m in metrics if (k := ev.resolve_array(m)) is not None]
        if not found_keys:
            return "MISSING", None, [f"array:{m}" for m in metrics[:3]]
        if require_all and len(found_keys) < len(metrics):
            missing = [f"array:{m}" for m in metrics if ev.resolve_array(m) is None]
            return "MISSING", None, missing

        for k in found_keys:
            for item in ev.arrays.get(k, []):
                if ev.is_array_item_shifted(item, min_z_shift=max_z):
                    return "NOT_MATCHED", None, []

        detail = f"ArrayStable({', '.join(found_keys)})"
        return "MATCHED", f"{desc} [{detail}]", []

    if ctype == "did_pattern_mismatch":
        metrics = list(crit.get("metrics") or hyp.get("check_metrics") or [])
        forbidden = set(crit.get("forbidden_patterns") or [])
        req_no_thresh = bool(crit.get("require_no_threshold", False))

        found_keys = [k for m in metrics if (k := ev.resolve_scalar(m)) and k in ev.did]
        if not found_keys:
            return "MISSING", None, [f"did:{m}" for m in metrics[:3]]

        all_forbidden = all(str(ev.did[k].get("did_pattern") or "") in forbidden for k in found_keys)
        if not all_forbidden:
            return "NOT_MATCHED", None, []
        if req_no_thresh and any(ev.has_strong_threshold(k, 1.5) for k in found_keys):
            return "NOT_MATCHED", None, []
        detail = f"DiDMismatch({', '.join(found_keys)}): pattern in {sorted(forbidden)}"
        return "MATCHED", f"{desc} [{detail}]", []

    if ctype == "no_threshold_rule":
        metrics = list(crit.get("metrics") or hyp.get("check_metrics") or [])
        max_lift = _safe_float(crit.get("max_lift")) or 1.3
        observed = [k for m in metrics if (k := ev.resolve_scalar(m)) is not None]
        if not observed or not ev.has_thresholds:
            return "MISSING", None, [f"threshold:{m}" for m in metrics[:3]]
        if not any(ev.has_strong_threshold(k, max_lift) for k in observed):
            detail = f"NoThreshold({', '.join(observed)})"
            return "MATCHED", f"{desc} [{detail}]", []
        return "NOT_MATCHED", None, []

    return "MISSING", None, [f"unknown_criterion:{ctype}"]


def _dedup_preserve(items: list[str], limit: int) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        s = str(item).strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
            if len(out) >= limit:
                break
    return out


def _build_followup_plan(
    evaluated: list[dict[str, Any]],
    hyp_by_id: dict[str, dict[str, Any]],
    ev: _EvidenceIndex,
    *,
    is_round2_done: bool,
) -> dict[str, Any]:
    if is_round2_done:
        return {
            "should_run_round2": False,
            "focus_metrics": [],
            "focus_arrays": [],
            "check_discrete": [],
            "reason": "已完成第 2 轮定向假设验证，严格限制最多 2 轮闭环分析。",
        }

    confirmed = [h for h in evaluated if h["status"] == "CONFIRMED"]
    plausible = [h for h in evaluated if h["status"] == "PLAUSIBLE"]
    insufficient = [h for h in evaluated if h["status"] == "INSUFFICIENT_DATA"]

    focus_metrics: list[str] = []
    focus_arrays: list[str] = []
    check_discrete: list[str] = []

    def _collect_unchecked(hyp_id: str) -> None:
        raw = hyp_by_id.get(hyp_id) or {}
        for m in raw.get("followup_focus_metrics") or []:
            if ev.resolve_scalar(str(m)) is None:
                focus_metrics.append(str(m))
        for a in raw.get("followup_focus_arrays") or []:
            if ev.resolve_array(str(a)) is None:
                focus_arrays.append(str(a))
        for d in raw.get("discrete_flags") or []:
            k = ev.resolve_scalar(str(d))
            if k is None or k not in ev.discrete:
                check_discrete.append(str(d))

    # 1. Gather missing checks from confirmed & plausible hypotheses first
    for h in confirmed:
        if h["missing_checks"]:
            _collect_unchecked(h["id"])
    for h in plausible:
        _collect_unchecked(h["id"])

    # 2. If no hypothesis confirmed yet, also inspect insufficient-data candidates
    if not confirmed:
        for h in insufficient[:3]:
            _collect_unchecked(h["id"])

    # 3. If whole array or discrete modality was absent in Round 1, include key checks
    if not ev.has_arrays:
        for h in (confirmed + plausible + insufficient)[:3]:
            raw = hyp_by_id.get(h["id"]) or {}
            for a in raw.get("followup_focus_arrays") or []:
                focus_arrays.append(str(a))
    if not ev.has_discrete:
        for h in (confirmed + plausible + insufficient)[:4]:
            raw = hyp_by_id.get(h["id"]) or {}
            for d in raw.get("discrete_flags") or []:
                check_discrete.append(str(d))

    focus_metrics = _dedup_preserve(focus_metrics, limit=8)
    focus_arrays = _dedup_preserve(focus_arrays, limit=6)
    check_discrete = _dedup_preserve(check_discrete, limit=6)

    has_targets = bool(focus_metrics or focus_arrays or check_discrete)
    if not has_targets:
        return {
            "should_run_round2": False,
            "focus_metrics": [],
            "focus_arrays": [],
            "check_discrete": [],
            "reason": "当前假设所需的关键标量、数组与离散状态指标已在第 1 轮完成核查，无需第 2 轮复扫。",
        }

    if not confirmed:
        top_names = ", ".join(h["id"] for h in (plausible or insufficient)[:2]) or "候选假设"
        return {
            "should_run_round2": True,
            "focus_metrics": focus_metrics,
            "focus_arrays": focus_arrays,
            "check_discrete": check_discrete,
            "reason": f"第 1 轮尚无 CONFIRMED 假设，启动第 2 轮定向扫描以核验/证伪 {top_names}。",
        }

    top_c = confirmed[0]
    if top_c["missing_checks"] or plausible or not ev.has_arrays or not ev.has_discrete:
        reasons: list[str] = []
        if top_c["missing_checks"]:
            reasons.append(f"补齐主导假设 {top_c['id']} 剩余核查项")
        if plausible:
            reasons.append(
                f"核验/区分并发候选假设 {', '.join(h['id'] for h in plausible[:2])}"
            )
        if not ev.has_arrays:
            reasons.append("补充数组级信道/波束指标切片")
        if not ev.has_discrete:
            reasons.append("补充离散配置/标志翻转核查")
        return {
            "should_run_round2": True,
            "focus_metrics": focus_metrics,
            "focus_arrays": focus_arrays,
            "check_discrete": check_discrete,
            "reason": "；".join(reasons) + "。",
        }

    return {
        "should_run_round2": False,
        "focus_metrics": [],
        "focus_arrays": [],
        "check_discrete": [],
        "reason": f"第 1 轮已高置信确认主导假设 {top_c['id']} 且无未决竞争假设，无需第 2 轮复扫。",
    }


def evaluate_causal_hypotheses(
    graph: dict[str, Any],
    coupling_result: dict[str, Any],
    round2_evidence: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """根据声明式领域因果图与 `scan_co_moving_metrics` 证据评估、排序所有物理假设。

    Parameters
    ----------
    graph:
        由 `load_causal_graphs` / `find_causal_graph_for_metric` 加载的领域因果图字典。
    coupling_result:
        Round-1 `scan_co_moving_metrics` 输出字典（容忍任意可选键缺失）。
    round2_evidence:
        可选的 Round-2 定向 `scan_co_moving_metrics` 输出字典；一旦非 None，
        返回中的 `followup_plan["should_run_round2"]` 强制为 `False`，确保最多 2 轮。
    """
    graph_dict = graph if isinstance(graph, dict) else {}
    graph_id = str(graph_dict.get("id") or "unknown_causal_graph")
    hypotheses = [h for h in (graph_dict.get("hypotheses") or []) if isinstance(h, dict)]

    ev = _EvidenceIndex(coupling_result, round2_evidence)
    evaluated: list[dict[str, Any]] = []
    hyp_by_id: dict[str, dict[str, Any]] = {}

    for hyp in hypotheses:
        hid = str(hyp.get("id") or "")
        hyp_by_id[hid] = hyp

        confirm_criteria = [
            c for c in (hyp.get("confirm_criteria") or []) if isinstance(c, dict)
        ]
        falsify_criteria = [
            c for c in (hyp.get("falsify_criteria") or []) if isinstance(c, dict)
        ]

        total_weight = 0.0
        observed_weight = 0.0
        matched_weight = 0.0
        matched_count = 0
        primary_observed_weight = 0.0
        primary_matched_count = 0
        context_matched_weight = 0.0
        context_supporting: list[str] = []
        bonus_matched_weight = 0.0
        bonus_supporting: list[str] = []
        required_unsatisfied = False

        supporting: list[str] = []
        falsifying: list[str] = []
        missing_checks: list[str] = []

        for crit in confirm_criteria:
            w = _safe_float(crit.get("weight"))
            weight = w if (w is not None and w > 0) else 1.0
            is_ctx = bool(crit.get("is_context_only", False))
            is_bonus = bool(crit.get("is_bonus", False))
            state, ev_txt, miss = _eval_criterion(crit, hyp, ev)
            if is_bonus:
                if state == "MATCHED":
                    bonus_matched_weight += weight
                    if ev_txt:
                        bonus_supporting.append(ev_txt)
                continue
            total_weight += weight
            if state == "MATCHED":
                observed_weight += weight
                if is_ctx:
                    context_matched_weight += weight
                    if ev_txt:
                        context_supporting.append(ev_txt)
                else:
                    primary_observed_weight += weight
                    matched_weight += weight
                    matched_count += 1
                    primary_matched_count += 1
                    if ev_txt:
                        supporting.append(ev_txt)
            elif state == "NOT_MATCHED":
                observed_weight += weight
                if not is_ctx:
                    primary_observed_weight += weight
                if crit.get("required"):
                    required_unsatisfied = True
            else:
                if crit.get("required"):
                    required_unsatisfied = True
                missing_checks.extend(miss)

        if primary_matched_count > 0 and context_matched_weight > 0.0:
            matched_weight += context_matched_weight
            supporting.extend(context_supporting)
        if primary_matched_count > 0 and bonus_matched_weight > 0.0:
            matched_weight = min(total_weight, matched_weight + bonus_matched_weight)
            supporting.extend(bonus_supporting)

        for crit in falsify_criteria:
            state, ev_txt, _ = _eval_criterion(crit, hyp, ev)
            if state == "MATCHED" and ev_txt:
                falsifying.append(ev_txt)

        is_falsified = len(falsifying) > 0
        raw_score = (matched_weight / total_weight) if total_weight > 0 else 0.0
        obs_score = min(1.0, (matched_weight / observed_weight)) if observed_weight > 0 else 0.0

        if is_falsified and raw_score < 0.5:
            status = "FALSIFIED"
            score = round(min(0.25, raw_score * 0.3), 4) if matched_count > 0 else 0.0
        elif primary_observed_weight <= 0.0 or (
            matched_count == 0 and primary_observed_weight < total_weight * 0.45
        ):
            status = "INSUFFICIENT_DATA"
            score = 0.0
        else:
            score = round(min(1.0, 0.70 * raw_score + 0.30 * obs_score), 4)
            if (
                score >= 0.70
                and not required_unsatisfied
                and matched_count >= 1
                and not is_falsified
            ):
                status = "CONFIRMED"
            elif score >= 0.25 and matched_count >= 1:
                status = "PLAUSIBLE"
            elif primary_observed_weight >= total_weight * 0.45 and matched_count == 0:
                status = "FALSIFIED"
                score = 0.0
                if not falsifying:
                    falsifying.append("核心确认条件均已观测但未命中预期物理特征")
            else:
                status = "INSUFFICIENT_DATA"
                score = 0.0

        evaluated.append(
            {
                "id": hid,
                "title": str(hyp.get("title") or hid),
                "mechanism": str(hyp.get("mechanism") or "").strip(),
                "status": status,
                "score": float(score),
                "supporting_evidence": supporting,
                "falsifying_evidence": falsifying,
                "missing_checks": _dedup_preserve(missing_checks, limit=12),
                "engineering_next_steps": [
                    str(s) for s in (hyp.get("engineering_next_steps") or [])
                ],
            }
        )

    evaluated.sort(
        key=lambda h: (
            -_STATUS_RANK.get(h["status"], -1),
            -h["score"],
            -len(h["supporting_evidence"]),
            h["id"],
        )
    )

    top_hypothesis = next(
        (h for h in evaluated if h["status"] != "FALSIFIED"),
        None,
    )

    followup_plan = _build_followup_plan(
        evaluated,
        hyp_by_id,
        ev,
        is_round2_done=(round2_evidence is not None),
    )

    return {
        "graph_id": graph_id,
        "evaluated_hypotheses": evaluated,
        "top_hypothesis": top_hypothesis,
        "followup_plan": followup_plan,
    }
