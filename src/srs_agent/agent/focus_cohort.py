"""BesaMaster v7.2 FocusState 2.5, Dynamic Focus Cohort (OPT-09), HypothesisLedger (OPT-10) & Artifact Index Helpers.

Provides:
- `CohortRecipe` construction, `safe_sql` WHERE-fragment validation, progressive narrowing,
  SQL-driven cohort updates, and Workspace Brief formatting for `v_focus_cohort` / `v_focus_segment_window`.
- `HypothesisLedger` extraction from `ConclusionProposal` / `FinalReport`, deduplicated cross-turn merging,
  and dynamic-context injection instructing the investigator not to re-query already ruled-out branches.
- FocusState 2.5 (`sync_focus_state_25_on_turn`, `record_causal_probe_into_focus_state_25`) with lossless
  archiving and reactivation of BOTH `ContrastAnchor` and `CohortRecipe` across orthogonal topic switches.
- Artifact index extraction helpers re-exported by `memory.py` to keep `memory.py <= 2,200` lines.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
import re
from typing import Any, Iterable

from ..safe_sql import (
    ALLOWED_VIEWS,
    UnsafeSqlError,
    _lex_strip_sql,
    validate_readonly_sql,
    validate_where_ast_columns,
)
from ..schemas import (
    ArtifactIndexEntry,
    ArtifactRef,
    CohortRecipe,
    ConclusionProposal,
    ContrastAnchor,
    DrillLevel,
    EventAnchor,
    EvidenceType,
    FinalReport,
    FocusFrame,
    HypothesisLedger,
    InvestigationPlan,
    InvestigationStage,
    PrimaryIntent,
    SessionWorkingMemory,
    ToolArtifact,
)

# ---------------- Safe Cohort Base Views & WHERE Validation ----------------

ALLOWED_COHORT_BASE_VIEWS: frozenset[str] = frozenset(
    {
        "v_l1_srs_valid",
        "v_l1_srs_resource",
        "v_l1_ue_sounding_round",
        "v_l1_timefreq_ni",
        "v_l2_537_valid",
        "v_l2_537_tti",
        "v_segment_window",
    }
)

_HMS_RE = re.compile(r"\b(?P<h>\d{2}):(?P<m>\d{2}):(?P<s>\d{2})(?:\.\d+)?\b")

_TRIVIAL_WHERE_CLAUSE_RE = re.compile(
    r"^\s*(?:TRUE|1\s*=\s*1|flow_status\s*=\s*'VALID_FLOW'|"
    r"[A-Za-z_\"][A-Za-z0-9_\[\]\".]*\s+IS\s+NOT\s+NULL)\s*$",
    re.IGNORECASE,
)

_BASELINE_WHERE_ATOM_RE = re.compile(
    r"^\s*(?:TRUE|1\s*=\s*1|flow_status\s*=\s*'VALID_FLOW'|"
    r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?\"?(?:dataset_id|role_arm)\"?\s*(?:=|==|!=|<>|IN\s*\([^)]*\)|=\s*'[^']*'|=\s*\"[^\"]*\")\s*[^()]*|"
    r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?\"?schErrCode\"?\s*(?:=|==)\s*0(?:\.0+)?|"
    r"[A-Za-z_\"][A-Za-z0-9_\[\]\".]*\s+IS\s+NOT\s+NULL)\s*$",
    re.IGNORECASE,
)


def _strip_outer_parens(expr: str) -> str:
    raw = str(expr or "").strip()
    while raw.startswith("(") and raw.endswith(")"):
        inner = raw[1:-1].strip()
        if not inner:
            return ""
        depth = 0
        balanced = True
        in_sq = False
        for ch in inner:
            if ch == "'":
                in_sq = not in_sq
            elif not in_sq:
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth < 0:
                        balanced = False
                        break
        if balanced and depth == 0:
            raw = inner
        else:
            break
    return raw


def _split_top_level_and(expr: str) -> list[str]:
    """Split a SQL WHERE expression on top-level `AND` keywords outside quotes/parentheses."""
    s = _strip_outer_parens(expr)
    if not s:
        return []
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_sq = False
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        if ch == "'":
            in_sq = not in_sq
            buf.append(ch)
            i += 1
            continue
        if not in_sq:
            if ch == "(":
                depth += 1
                buf.append(ch)
                i += 1
                continue
            if ch == ")":
                depth = max(0, depth - 1)
                buf.append(ch)
                i += 1
                continue
            if (
                depth == 0
                and s[i : i + 3].upper() == "AND"
                and (i == 0 or not (s[i - 1].isalnum() or s[i - 1] == "_"))
                and (i + 3 == n or not (s[i + 3].isalnum() or s[i + 3] == "_"))
            ):
                chunk = "".join(buf).strip()
                if chunk:
                    parts.append(_strip_outer_parens(chunk))
                buf = []
                i += 3
                continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        parts.append(_strip_outer_parens(tail))
    return parts


def _validate_where_fragment_fallback(where_sql: str, view: str = "v_l1_srs_valid") -> str:
    """Direct safe_sql AST guard for WHERE fragments (matches stat_tools.validate_where_fragment)."""
    clean_view = str(view or "v_l1_srs_valid").strip().lower()
    if clean_view not in ALLOWED_VIEWS:
        raise UnsafeSqlError(
            f"禁止在非白名单视图 {view!r} 上执行条件过滤（允许视图: {sorted(ALLOWED_VIEWS)}）"
        )
    raw = str(where_sql or "").strip()
    if not raw:
        return "TRUE"

    stripped, semi_positions = _lex_strip_sql(raw)
    if semi_positions or ";" in stripped:
        raise UnsafeSqlError("WHERE 条件片段禁止包含分号或多语句")
    depth = 0
    for ch in stripped:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                raise UnsafeSqlError("WHERE 条件片段检测到非法提前闭合括号（疑似子句逃逸）")
    if depth != 0:
        raise UnsafeSqlError("WHERE 条件片段存在未闭合括号")

    validate_readonly_sql(
        f"SELECT 1 FROM {clean_view} WHERE ({raw})",
        allowed_views=ALLOWED_VIEWS,
        enforce_dbm_guard=False,
    )
    validate_readonly_sql(
        f"SELECT 1 FROM {clean_view} WHERE (\n{raw}\n) AND (1 = 1)",
        allowed_views=ALLOWED_VIEWS,
        enforce_dbm_guard=False,
    )
    return raw


def validate_cohort_where_sql(
    where_sql: str,
    base_view: str = "v_l1_srs_valid",
    *,
    allowed_columns: Iterable[str] | None = None,
) -> str:
    """Validate cohort `base_view` and `where_sql` via `validate_where_fragment` + AST `COLUMN_REF` guard
    (rejecting foreign table qualifiers and nonexistent base-view columns when `allowed_columns` is provided).
    """
    clean_view = str(base_view or "v_l1_srs_valid").strip().lower()
    if clean_view not in ALLOWED_COHORT_BASE_VIEWS:
        raise UnsafeSqlError(
            f"非法焦点子集基准视图 {base_view!r}；仅允许: {sorted(ALLOWED_COHORT_BASE_VIEWS)}"
        )
    raw = str(where_sql or "").strip()
    if not raw:
        return "TRUE"
    try:
        from ..tools.stat_tools import validate_where_fragment

        clean = validate_where_fragment(raw, view=clean_view)
    except ImportError:
        clean = _validate_where_fragment_fallback(raw, view=clean_view)

    validate_where_ast_columns(clean, clean_view, allowed_columns=allowed_columns)
    return clean


def is_meaningful_cohort_where(where_sql: str | None) -> bool:
    """Return True if `where_sql` contains at least one non-trivial filter predicate."""
    raw = _strip_outer_parens(str(where_sql or ""))
    if not raw:
        return False
    if _TRIVIAL_WHERE_CLAUSE_RE.match(raw):
        return False
    parts = _split_top_level_and(raw)
    return any(p and not _TRIVIAL_WHERE_CLAUSE_RE.match(p) for p in parts)


def is_baseline_only_cohort_where(where_sql: str | None) -> bool:
    """Return True if `where_sql` is empty or contains ONLY baseline/routing predicates
    (`TRUE`, `1=1`, `IS NOT NULL`, `dataset_id`, `role_arm`, `schErrCode = 0` / `== 0`).
    """
    raw = _strip_outer_parens(str(where_sql or ""))
    if not raw:
        return True
    parts = _split_top_level_and(raw)
    if not parts:
        return True
    return all(bool(_BASELINE_WHERE_ATOM_RE.match(p)) and not re.search(r"\bOR\b", p, re.IGNORECASE) for p in parts)


def is_substantive_cohort_where(where_sql: str | None) -> bool:
    """Return True if `where_sql` contains at least one substantive business subset predicate
    (beyond pure `dataset_id` / `role_arm` / `schErrCode = 0` / `IS NOT NULL` baseline filters).
    """
    return is_meaningful_cohort_where(where_sql) and not is_baseline_only_cohort_where(where_sql)


def _normalize_where_clause(where_sql: str) -> str:
    return re.sub(r"\s+", " ", str(where_sql or "").strip())


def build_cohort_recipe(
    *,
    base_view: str = "v_l1_srs_valid",
    where_sql: str = "TRUE",
    anchor_window: tuple[float, float] | list[float] | None = None,
    key_grain: str = "record",
    label: str = "",
    row_count: int | None = None,
    parent_cohort_id: str | None = None,
    narrowing_history: list[str] | None = None,
    allowed_columns: Iterable[str] | None = None,
) -> CohortRecipe:
    """Validate and construct a `CohortRecipe` ready for persistence and DuckDB mounting."""
    clean_view = str(base_view or "v_l1_srs_valid").strip().lower()
    clean_where = validate_cohort_where_sql(
        where_sql,
        base_view=clean_view,
        allowed_columns=allowed_columns,
    )
    norm_win: tuple[float, float] | None = None
    if isinstance(anchor_window, (tuple, list)) and len(anchor_window) == 2:
        try:
            t0, t1 = float(anchor_window[0]), float(anchor_window[1])
            norm_win = (min(t0, t1), max(t0, t1))
        except (TypeError, ValueError):
            norm_win = None
    hist = [str(h).strip() for h in (narrowing_history or []) if str(h).strip()]
    if not hist and clean_where.upper() != "TRUE":
        hist = [clean_where]
    return CohortRecipe(
        base_view=clean_view,
        where_sql=clean_where,
        anchor_window=norm_win,
        key_grain=str(key_grain or "record").strip() or "record",
        label=str(label or "").strip()[:160],
        row_count=int(row_count) if isinstance(row_count, int) and not isinstance(row_count, bool) else None,
        parent_cohort_id=parent_cohort_id,
        narrowing_history=hist[-8:],
    )


def narrow_cohort_recipe(
    existing: CohortRecipe | dict[str, Any] | None,
    *,
    additional_where_sql: str,
    base_view: str | None = None,
    anchor_window: tuple[float, float] | list[float] | None = None,
    key_grain: str | None = None,
    label: str = "",
    row_count: int | None = None,
    allowed_columns: Iterable[str] | None = None,
) -> CohortRecipe:
    """Progressively narrow an existing `CohortRecipe` (or initialize a new one) with AST-validated WHERE SQL."""
    prev: CohortRecipe | None = None
    if isinstance(existing, CohortRecipe):
        prev = existing
    elif isinstance(existing, dict) and existing.get("base_view"):
        prev = CohortRecipe.model_validate(existing)

    eff_view = str(base_view or (prev.base_view if prev else "v_l1_srs_valid")).strip().lower()
    if eff_view in ("v_focus_cohort", "v_focus_segment_window"):
        eff_view = (
            "v_segment_window"
            if eff_view == "v_focus_segment_window"
            else (prev.base_view if prev else "v_l1_srs_valid")
        )

    add_clean = validate_cohort_where_sql(
        additional_where_sql,
        base_view=eff_view,
        allowed_columns=allowed_columns,
    )
    if prev is None:
        return build_cohort_recipe(
            base_view=eff_view,
            where_sql=add_clean,
            anchor_window=anchor_window,
            key_grain=key_grain or "record",
            label=label or f"焦点子集 ({add_clean[:80]})",
            row_count=row_count,
            narrowing_history=[add_clean] if add_clean.upper() != "TRUE" else [],
            allowed_columns=allowed_columns,
        )

    prev_where = validate_cohort_where_sql(prev.where_sql, base_view=eff_view)
    norm_prev = _normalize_where_clause(prev_where)
    norm_add = _normalize_where_clause(add_clean)
    if norm_add.upper() == "TRUE" or norm_add.lower() == norm_prev.lower():
        combined_where = prev_where
    elif norm_prev.upper() == "TRUE":
        combined_where = add_clean
    elif norm_add.lower() in norm_prev.lower():
        combined_where = prev_where
    else:
        combined_where = f"({prev_where}) AND ({add_clean})"

    combined_where = validate_cohort_where_sql(combined_where, base_view=eff_view)
    hist = list(prev.narrowing_history or [])
    if add_clean.upper() != "TRUE" and (not hist or _normalize_where_clause(hist[-1]).lower() != norm_add.lower()):
        hist.append(add_clean)
    eff_label = str(label or "").strip()
    if not eff_label:
        if prev.label and add_clean.upper() != "TRUE" and add_clean not in prev.label:
            eff_label = f"{prev.label} -> {add_clean[:60]}"
        else:
            eff_label = prev.label or f"焦点子集 ({combined_where[:80]})"

    return build_cohort_recipe(
        base_view=eff_view,
        where_sql=combined_where,
        anchor_window=anchor_window if anchor_window is not None else prev.anchor_window,
        key_grain=key_grain or prev.key_grain,
        label=eff_label,
        row_count=row_count,
        parent_cohort_id=prev.cohort_id,
        narrowing_history=hist,
    )


def _infer_key_grain_from_view(base_view: str) -> str:
    v = str(base_view or "").strip().lower()
    if v == "v_l1_ue_sounding_round":
        return "sounding_round"
    if v == "v_l1_srs_resource":
        return "resource"
    if v in ("v_l2_537_tti", "v_l2_537_valid"):
        return "tti"
    if v in ("v_segment_window", "v_focus_segment_window"):
        return "segment_window"
    return "record"


def update_plan_cohort_from_sql(
    plan: InvestigationPlan | None,
    *,
    referenced_views: Iterable[str],
    where_expr: str | None,
    row_count: int | None = None,
    label: str = "",
    force_set: bool = False,
    save_as_focus_cohort: bool = False,
    cohort_hit_ratio: float | None = None,
    explain_validated: bool | None = None,
    is_direct_base_table: bool | None = None,
    allowed_columns: Iterable[str] | None = None,
) -> CohortRecipe | None:
    """Update or progressively narrow `plan.active_cohort_recipe` under Design Topic 2 Hybrid Policy:

    1. Explicit save (`save_as_focus_cohort=True` or `force_set=True`): highest priority; creates/replaces
       `active_cohort_recipe` (or narrows when querying `v_focus_cohort`/`v_focus_segment_window`) once AST + EXPLAIN pass.
    2. Controlled auto-init (when NO active cohort exists yet): ONLY auto-init on a direct single-base-table
       query passing `<1ms EXPLAIN`, with a substantive business subset filter (NOT pure `dataset_id`/`role_arm`/
       `schErrCode=0` baseline filters) AND `cohort_hit_ratio < 0.80` (when ratio is available).
    3. Strict narrowing (when an active cohort ALREADY exists): ONLY narrow when the SQL explicitly queries
       `v_focus_cohort` or `v_focus_segment_window` (or `save_as_focus_cohort=True`). Exploratory queries
       against raw base tables NEVER blindly `AND`-stack onto the existing cohort!
    """
    if plan is None:
        return None
    if row_count is not None and int(row_count) <= 0:
        return plan.active_cohort_recipe
    if explain_validated is False or is_direct_base_table is False:
        return plan.active_cohort_recipe
    if not is_meaningful_cohort_where(where_expr):
        return plan.active_cohort_recipe

    views = [str(v).strip().lower() for v in (referenced_views or []) if str(v).strip()]
    if not views:
        return plan.active_cohort_recipe

    clean_where = str(where_expr or "").strip()
    explicit_save = bool(force_set or save_as_focus_cohort)
    uses_focus_view = any(v in ("v_focus_cohort", "v_focus_segment_window") for v in views)
    try:
        # 1) Narrowing an existing active cohort via v_focus_cohort / v_focus_segment_window
        if uses_focus_view and plan.active_cohort_recipe is not None:
            if not explicit_save and not is_substantive_cohort_where(clean_where):
                return plan.active_cohort_recipe
            target_view = (
                "v_segment_window"
                if "v_focus_segment_window" in views
                else plan.active_cohort_recipe.base_view
            )
            updated = narrow_cohort_recipe(
                plan.active_cohort_recipe,
                additional_where_sql=clean_where,
                base_view=target_view,
                key_grain=_infer_key_grain_from_view(target_view),
                label=label,
                row_count=row_count,
                allowed_columns=allowed_columns,
            )
            plan.active_cohort_recipe = updated
            return updated

        base_candidates = [v for v in views if v in ALLOWED_COHORT_BASE_VIEWS]
        if len(base_candidates) == 1:
            base_v = base_candidates[0]
            # 2) Explicit save (`save_as_focus_cohort=True` / `force_set=True`): create or replace
            if explicit_save:
                created = build_cohort_recipe(
                    base_view=base_v,
                    where_sql=clean_where,
                    key_grain=_infer_key_grain_from_view(base_v),
                    label=label or f"{base_v} 子集",
                    row_count=row_count,
                    allowed_columns=allowed_columns,
                )
                plan.active_cohort_recipe = created
                return created

            # 3) Controlled auto-init: ONLY when no active cohort exists yet + substantive filter + hit_ratio < 0.80
            if plan.active_cohort_recipe is None:
                if not is_substantive_cohort_where(clean_where):
                    return None
                if cohort_hit_ratio is not None and float(cohort_hit_ratio) >= 0.80:
                    return None
                created = build_cohort_recipe(
                    base_view=base_v,
                    where_sql=clean_where,
                    key_grain=_infer_key_grain_from_view(base_v),
                    label=label or f"{base_v} 子集",
                    row_count=row_count,
                    allowed_columns=allowed_columns,
                )
                plan.active_cohort_recipe = created
                return created

            # 4) Strict narrowing: exploratory queries on raw base tables MUST NOT blindly AND-stack!
            return plan.active_cohort_recipe
    except UnsafeSqlError:
        return plan.active_cohort_recipe
    except Exception:
        return plan.active_cohort_recipe
    return plan.active_cohort_recipe


def format_focus_cohort_brief(
    recipe: CohortRecipe | dict[str, Any] | None,
    *,
    focus_cohort_rows: int | None = None,
    focus_segment_window_rows: int | None = None,
    has_l1_and_l2: bool = False,
) -> str:
    """Format active `v_focus_cohort` / `v_focus_segment_window` metadata for `Workspace Brief` injection."""
    if recipe is None:
        return ""
    rec = recipe.model_dump(mode="json") if isinstance(recipe, CohortRecipe) else dict(recipe)
    base_view = str(rec.get("base_view") or "").strip()
    where_sql = str(rec.get("where_sql") or "").strip()
    if not base_view or not where_sql:
        return ""

    eff_rows = focus_cohort_rows if focus_cohort_rows is not None else rec.get("row_count")
    row_str = f"{int(eff_rows)}" if isinstance(eff_rows, int) and not isinstance(eff_rows, bool) else "N/A"
    label = str(rec.get("label") or "").strip()
    grain = str(rec.get("key_grain") or "record").strip()
    anchor_win = rec.get("anchor_window")

    lines = [
        "## Active Focus Cohort View (`v_focus_cohort`)",
        f"- View: `v_focus_cohort` = `SELECT * FROM {base_view} WHERE {where_sql}` (same schema as `{base_view}`)",
        f"- Exact Cohort Row Count: `N={row_str}` | key_grain=`{grain}`" + (f" | label=`{label}`" if label else ""),
    ]
    if isinstance(anchor_win, (list, tuple)) and len(anchor_win) == 2:
        lines.append(f"- Anchor Window (ts_epoch_ms): `[{anchor_win[0]}, {anchor_win[1]}]`")
    if has_l1_and_l2 or focus_segment_window_rows is not None:
        sw_rows_str = (
            f"{int(focus_segment_window_rows)}"
            if isinstance(focus_segment_window_rows, int) and not isinstance(focus_segment_window_rows, bool)
            else "available"
        )
        lines.append(
            f"- Cross-Layer Aligned Cohort View: `v_focus_segment_window` (rows=`{sw_rows_str}`) — "
            "ALWAYS query `v_focus_segment_window` (or `v_focus_cohort`) directly to keep 100% identical cohort scope across turns and layers."
        )
    else:
        lines.append(
            "- Guidance: Query `v_focus_cohort` directly (optionally adding new `WHERE` predicates to progressively narrow the cohort) "
            "to guarantee 0% sample drift across turns."
        )
    return "\n".join(lines)


# ---------------- OPT-10: Structured HypothesisLedger ----------------


def _dedup_clean_items(items: Iterable[str], *, limit: int = 12) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in items:
        s = re.sub(r"\s+", " ", str(raw or "").strip())
        if not s:
            continue
        key = s.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(s)
    if len(out) > limit:
        out = out[-limit:]
    return out


def extract_hypothesis_ledger_update(
    proposal: dict[str, Any] | ConclusionProposal | None,
    *,
    final_report: FinalReport | dict[str, Any] | None = None,
) -> HypothesisLedger:
    """Extract structured `HypothesisLedger` (confirmed_chain / ruled_out_branches / open_questions)
    from `ConclusionProposal` (OPT-04) with graceful fallback for legacy proposals.
    """
    prop: dict[str, Any] = {}
    if isinstance(proposal, ConclusionProposal):
        prop = proposal.model_dump(mode="json")
    elif isinstance(proposal, dict):
        prop = dict(proposal)

    confirmed: list[str] = []
    ruled_out: list[str] = []
    open_qs: list[str] = []

    # 1. Primary OPT-04 structured causal fields
    phen = str(prop.get("phenomenon_and_scope") or "").strip()
    if phen:
        confirmed.append(phen)
    for step in prop.get("causal_chain_steps") or []:
        s = str(step or "").strip()
        if s:
            confirmed.append(s)

    for elim in prop.get("eliminated_hypotheses") or []:
        s = str(elim or "").strip()
        if s:
            ruled_out.append(s)

    # Also capture REFUTED / BOTH_REFUTED premise verdicts into ruled_out_branches
    for pv in prop.get("premise_verdicts") or []:
        if not isinstance(pv, dict):
            continue
        verdict = str(pv.get("verdict") or "").strip().upper()
        ptext = str(pv.get("premise_text") or "").strip()
        if ptext and verdict in ("REFUTED", "BOTH_REFUTED"):
            ruled_out.append(f"[{verdict}] {ptext}")

    comp_bound = str(prop.get("companion_leads_and_boundary") or "").strip()
    if comp_bound:
        open_qs.append(comp_bound)

    for lead in prop.get("next_mining_leads") or []:
        if isinstance(lead, dict):
            title = str(lead.get("title") or lead.get("question") or lead.get("suggested_query") or "").strip()
            reason = str(lead.get("reason") or lead.get("rationale") or "").strip()
            if title and reason and reason != title:
                open_qs.append(f"{title}（{reason}）")
            elif title:
                open_qs.append(title)
            elif reason:
                open_qs.append(reason)
        elif str(lead or "").strip():
            open_qs.append(str(lead).strip())

    # 2. Clean legacy fallback if proposal lacked structured OPT-04 fields
    if not confirmed:
        for sp in prop.get("summary_points") or []:
            s = str(sp or "").strip()
            if s:
                confirmed.append(s)
    if not confirmed and final_report is not None:
        raw_cs = (
            final_report.chat_summary
            if isinstance(final_report, FinalReport)
            else (final_report.get("chat_summary") if isinstance(final_report, dict) else "")
        )
        if raw_cs and str(raw_cs).strip():
            for line in str(raw_cs).splitlines():
                ln = line.strip().lstrip("-•* ").strip()
                if ln:
                    confirmed.append(ln)

    if not open_qs and final_report is not None:
        rep_leads = (
            final_report.next_mining_leads
            if isinstance(final_report, FinalReport)
            else (final_report.get("next_mining_leads") if isinstance(final_report, dict) else [])
        )
        for lead in rep_leads or []:
            if isinstance(lead, dict):
                t = str(lead.get("title") or lead.get("question") or lead.get("suggested_query") or "").strip()
                if t:
                    open_qs.append(t)
            elif str(lead or "").strip():
                open_qs.append(str(lead).strip())

    return HypothesisLedger(
        confirmed_chain=_dedup_clean_items(confirmed, limit=12),
        ruled_out_branches=_dedup_clean_items(ruled_out, limit=12),
        open_questions=_dedup_clean_items(open_qs, limit=10),
    )


def merge_hypothesis_ledger(
    existing: HypothesisLedger | dict[str, Any] | None,
    update: HypothesisLedger | dict[str, Any] | None,
    *,
    max_per_bucket: int = 12,
) -> HypothesisLedger:
    """Merge an incoming turn's `HypothesisLedger` into the plan's accumulated ledger without duplicates."""
    base = (
        existing
        if isinstance(existing, HypothesisLedger)
        else (HypothesisLedger.model_validate(existing) if isinstance(existing, dict) else HypothesisLedger())
    )
    inc = (
        update
        if isinstance(update, HypothesisLedger)
        else (HypothesisLedger.model_validate(update) if isinstance(update, dict) else HypothesisLedger())
    )
    return HypothesisLedger(
        confirmed_chain=_dedup_clean_items(
            [*base.confirmed_chain, *inc.confirmed_chain], limit=max_per_bucket
        ),
        ruled_out_branches=_dedup_clean_items(
            [*base.ruled_out_branches, *inc.ruled_out_branches], limit=max_per_bucket
        ),
        open_questions=_dedup_clean_items(
            [*base.open_questions, *inc.open_questions], limit=max_per_bucket
        ),
    )


def format_hypothesis_ledger_brief(ledger: HypothesisLedger | dict[str, Any] | None) -> str:
    """Format `HypothesisLedger` for next-turn dynamic context injection with anti-re-query directive."""
    if ledger is None:
        return ""
    obj = (
        ledger
        if isinstance(ledger, HypothesisLedger)
        else (HypothesisLedger.model_validate(ledger) if isinstance(ledger, dict) else None)
    )
    if obj is None:
        return ""
    if not (obj.confirmed_chain or obj.ruled_out_branches or obj.open_questions):
        return ""

    lines = ["## HypothesisLedger (Cross-Turn Whiteboard)"]
    if obj.confirmed_chain:
        lines.append("Confirmed Chain (already verified in prior turns):")
        for item in obj.confirmed_chain[-6:]:
            lines.append(f"- {item}")
    if obj.ruled_out_branches:
        lines.append(
            "Ruled-Out Branches (ALREADY FALSIFIED — DO NOT redundantly re-query these branches unless new datasets/mounts are added):"
        )
        for item in obj.ruled_out_branches[-6:]:
            lines.append(f"- [RULED OUT] {item}")
    if obj.open_questions:
        lines.append("Open Questions / Pending Drilldown Leads:")
        for item in obj.open_questions[-5:]:
            lines.append(f"- {item}")
    return "\n".join(lines)


def inject_cohort_and_ledger_into_turn_context(
    turn_ctx: str,
    state: dict[str, Any],
) -> str:
    """Append `Active Focus Cohort View` & `HypothesisLedger` sections into dynamic `messages[1]` context,
    and collapse redundant `v_focus_cohort` / `v_focus_segment_window` column listings into `same schema as {base_view}`.
    """
    asm = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    wm = state.get("working_memory") if isinstance(state.get("working_memory"), dict) else {}
    ap = wm.get("active_plan") if isinstance(wm.get("active_plan"), dict) else {}
    rec = asm.get("active_cohort_recipe") or ap.get("active_cohort_recipe")
    rec_base_view = (
        str(rec.get("base_view") or "").strip()
        if isinstance(rec, dict)
        else (str(getattr(rec, "base_view", "") or "").strip() if rec is not None else "")
    )
    if rec_base_view and "`v_focus_cohort`" in turn_ctx:
        turn_ctx = re.sub(
            r"^(  - `v_focus_cohort`)\s+\([^)]+\):.*$",
            rf"\1: same schema as `{rec_base_view}`",
            turn_ctx,
            flags=re.MULTILINE,
        )
    if "`v_focus_segment_window`" in turn_ctx:
        turn_ctx = re.sub(
            r"^(  - `v_focus_segment_window`)\s+\([^)]+\):.*$",
            r"\1: same schema as `v_segment_window`",
            turn_ctx,
            flags=re.MULTILINE,
        )

    cohort_brief = str(asm.get("focus_cohort_brief") or "").strip()
    if not cohort_brief:
        if isinstance(rec, dict) and rec.get("base_view"):
            mounted_src = {str(s).lower() for s in (asm.get("mounted_sources") or [])}
            cohort_brief = format_focus_cohort_brief(
                rec,
                focus_cohort_rows=asm.get("focus_cohort_rows"),
                focus_segment_window_rows=asm.get("focus_segment_window_rows"),
                has_l1_and_l2=("l1_srs" in mounted_src and "l2_537" in mounted_src),
            )

    ledger_brief = str(asm.get("hypothesis_ledger_brief") or "").strip()
    if not ledger_brief:
        raw_ledger = ap.get("structured_hypothesis_ledger")
        if isinstance(raw_ledger, dict):
            ledger_brief = format_hypothesis_ledger_brief(raw_ledger)

    additions: list[str] = []
    if cohort_brief and "## Active Focus Cohort View" not in turn_ctx:
        additions.append(cohort_brief)
    if ledger_brief and "## HypothesisLedger" not in turn_ctx:
        additions.append(ledger_brief)

    if not additions:
        return turn_ctx
    marker = "\n\n## User Question\n"
    extra_block = "\n\n".join(additions)
    if marker in turn_ctx:
        head, tail = turn_ctx.split(marker, 1)
        return f"{head}\n\n{extra_block}{marker}{tail}"
    return f"{turn_ctx}\n\n{extra_block}"


# ---------------- Wave 3 + v7.2: FocusState 2.5 (Anchor + Cohort Archive & Reactivation) ----------------

_FS25_REACTIVATE_RE = re.compile(
    r"(?:回到刚才|回到之前|切回刚才|切回之前|继续刚才|刚才那个|刚才的|之前那个|原突变|原变点|刚才那批|原样本|原焦点子集)",
    re.IGNORECASE,
)

_FS25_ANCHOR_FOLLOWUP_RE = re.compile(
    r"(?:那一段|那段|突变|变点|下降点|掉坑那段|当时|同一时刻|那个时刻|后两流|那两流|这几个端口|端口|"
    r"这批(?:异常)?样本|这批用户|这几个用户|当前子集|继续(?:在这个子集|剔除|排除|下钻)|v_focus_cohort|v_focus_segment_window)",
    re.IGNORECASE,
)

_FS25_GLOBAL_ORTHOGONAL_RE = re.compile(
    r"(?:全时段|全局|整体(?:的)?|先看下整体|换个问题|另外看下|顺便看下)",
    re.IGNORECASE,
)

_FS25_HMS_RE = re.compile(r"\b(\d{2}:\d{2}:\d{2})\b")
_FS25_SFN_RE = re.compile(r"\bSFN\s*(\d{1,4})\b", re.IGNORECASE)


def _cohort_matches_question(recipe: CohortRecipe | None, q: str) -> bool:
    if recipe is None or not q:
        return False
    q_low = q.lower()
    if recipe.cohort_id and recipe.cohort_id.lower() in q_low:
        return True
    if recipe.label and len(recipe.label.strip()) >= 3 and recipe.label.strip().lower() in q_low:
        return True
    # Match distinctive numeric IDs (e.g., CRNTIs) from where_sql
    ids_in_where = set(re.findall(r"\b\d{4,}\b", recipe.where_sql or ""))
    if ids_in_where and any(tok in q for tok in ids_in_where):
        return True
    return False


def sync_focus_state_25_on_turn(
    memory: SessionWorkingMemory,
    question: str,
    *,
    session_id: str,
    turn_id: str,
    locked_arms: dict[str, str] | None = None,
    user_restricted_single_arm: bool = False,
    known_cells: list[str] | None = None,
) -> dict[str, Any]:
    """FocusState 2.5 跨轮接力与正交切换状态机（同时无损归档/重激活 `ContrastAnchor` 与 `CohortRecipe`）。"""
    q = str(question or "").strip()
    action = "KEEP_ACTIVE"
    now = dt.datetime.now(dt.timezone.utc).isoformat()

    q_hms = _FS25_HMS_RE.findall(q)
    q_sfns = _FS25_SFN_RE.findall(q)

    # 1) 检查是否需要从 archived_plans 无损重激活历史 ContrastAnchor 或 CohortRecipe
    wants_reactivate = bool(_FS25_REACTIVATE_RE.search(q))
    matched_arch_idx: int | None = None
    matched_kind = "anchor"
    if memory.archived_plans and (wants_reactivate or q_hms or q_sfns):
        cur_anc = memory.active_plan.active_contrast_anchor if memory.active_plan else None
        cur_coh = memory.active_plan.active_cohort_recipe if memory.active_plan else None
        cur_matches = False
        if cur_anc is not None:
            if q_hms and cur_anc.changepoint_wall_hms in q_hms:
                cur_matches = True
            if q_sfns and cur_anc.changepoint_sfn_slot and any(f"SFN {s}" in cur_anc.changepoint_sfn_slot for s in q_sfns):
                cur_matches = True
        if cur_coh is not None and _cohort_matches_question(cur_coh, q):
            cur_matches = True

        if not cur_matches:
            for idx in range(len(memory.archived_plans) - 1, -1, -1):
                ap = memory.archived_plans[idx]
                anc = ap.active_contrast_anchor
                coh = ap.active_cohort_recipe
                if anc is None and coh is None:
                    continue
                if anc is not None:
                    if q_hms and anc.changepoint_wall_hms and anc.changepoint_wall_hms in q_hms:
                        matched_arch_idx = idx
                        matched_kind = "anchor"
                        break
                    if q_sfns and anc.changepoint_sfn_slot and any(f"SFN {s}" in anc.changepoint_sfn_slot for s in q_sfns):
                        matched_arch_idx = idx
                        matched_kind = "anchor"
                        break
                if coh is not None and _cohort_matches_question(coh, q):
                    matched_arch_idx = idx
                    matched_kind = "cohort"
                    break
                if wants_reactivate and matched_arch_idx is None:
                    matched_arch_idx = idx
                    matched_kind = "anchor" if anc is not None else "cohort"

    if matched_arch_idx is not None:
        restored = memory.archived_plans.pop(matched_arch_idx)
        restored.status = "ACTIVE"
        restored.updated_at_turn_id = turn_id
        restored.updated_at = now
        if memory.active_plan is not None:
            old_p = memory.active_plan
            old_p.status = "PAUSED"
            old_p.updated_at = now
            memory.archived_plans.append(old_p)
        memory.active_plan = restored
        action = "REACTIVATED_ANCHOR_PLAN" if matched_kind == "anchor" else "REACTIVATED_COHORT_PLAN"
    elif memory.active_plan is not None and (
        memory.active_plan.active_contrast_anchor is not None
        or memory.active_plan.active_cohort_recipe is not None
    ):
        # 2) 检查是否发生正交全局话题切换：无损归档原计划（同时保存 ContrastAnchor + CohortRecipe + HypothesisLedger）
        cur_anc = memory.active_plan.active_contrast_anchor
        cur_coh = memory.active_plan.active_cohort_recipe
        refs_cur_focus = bool(
            _FS25_ANCHOR_FOLLOWUP_RE.search(q)
            or (cur_anc is not None and cur_anc.changepoint_wall_hms and cur_anc.changepoint_wall_hms in q)
            or (
                cur_anc is not None
                and q_sfns
                and cur_anc.changepoint_sfn_slot
                and any(f"SFN {s}" in cur_anc.changepoint_sfn_slot for s in q_sfns)
            )
            or _cohort_matches_question(cur_coh, q)
        )
        is_global_ortho = bool(_FS25_GLOBAL_ORTHOGONAL_RE.search(q)) and not refs_cur_focus
        if not is_global_ortho and not refs_cur_focus and cur_anc is not None:
            trig_low = str(cur_anc.trigger_metric or "").lower()
            if re.search(r"\bspf\b|生效比例|生效率|时频干扰|波导", q, re.IGNORECASE) and "spf" not in trig_low:
                is_global_ortho = True
        if is_global_ortho:
            old_p = memory.active_plan
            old_p.status = "PAUSED"
            old_p.updated_at = now
            memory.archived_plans.append(old_p)
            memory.active_plan = InvestigationPlan(
                session_id=session_id,
                title=q[:60] or "正交全局调查计划",
                problem_statement=q[:240] or "正交全局调查",
                root_question=q[:500] or "正交全局调查",
                topic_signature="v71_orthogonal_global",
                focus=FocusFrame(
                    primary_intent=PrimaryIntent.METRIC_OBSERVE,
                    stage=InvestigationStage.OBSERVE,
                    target_cells=list(known_cells or []),
                ),
                locked_arms=dict(old_p.locked_arms) if (old_p.locked_arms and not user_restricted_single_arm) else {},
                active_contrast_anchor=None,
                active_cohort_recipe=None,
                created_at_turn_id=turn_id,
                updated_at_turn_id=turn_id,
            )
            action = "ARCHIVED_FOR_ORTHOGONAL_GLOBAL"

    # 3) 双臂硬锁同步
    if memory.active_plan is not None:
        if locked_arms and not user_restricted_single_arm:
            memory.active_plan.locked_arms = dict(locked_arms)
        elif user_restricted_single_arm:
            memory.active_plan.locked_arms = {}

    return {
        "action": action,
        "active_plan_id": memory.active_plan.plan_id if memory.active_plan else None,
        "has_active_anchor": bool(memory.active_plan and memory.active_plan.active_contrast_anchor is not None),
        "active_anchor_id": (
            memory.active_plan.active_contrast_anchor.anchor_id
            if (memory.active_plan and memory.active_plan.active_contrast_anchor)
            else None
        ),
        "has_active_cohort": bool(memory.active_plan and memory.active_plan.active_cohort_recipe is not None),
        "active_cohort_id": (
            memory.active_plan.active_cohort_recipe.cohort_id
            if (memory.active_plan and memory.active_plan.active_cohort_recipe)
            else None
        ),
        "archived_plan_count": len(memory.archived_plans),
    }


def record_causal_probe_into_focus_state_25(
    memory: SessionWorkingMemory,
    *,
    op: str,
    summary_dict: dict[str, Any],
    brief_highlights: str,
    turn_id: str,
) -> None:
    """将三大因果深挖探针的锚点、子实体分裂与阶段实证摘要持久化进 FocusState 2.5。"""
    if memory.active_plan is None or not isinstance(summary_dict, dict):
        return
    plan = memory.active_plan
    raw_anc = summary_dict.get("anchor")
    if isinstance(raw_anc, dict) and raw_anc.get("ref_ts_ms") and raw_anc.get("anom_ts_ms"):
        try:
            cand_anc = ContrastAnchor.model_validate(raw_anc)
            is_degenerate = (
                cand_anc.changepoint_ts_ms is None
                or tuple(cand_anc.ref_ts_ms) == tuple(cand_anc.anom_ts_ms)
            )
            if not is_degenerate:
                plan.active_contrast_anchor = cand_anc
        except Exception:
            pass
    sub_ent = summary_dict.get("active_sub_entities")
    if isinstance(sub_ent, dict):
        merged_sub = dict(plan.active_sub_entities or {})
        for k, v in sub_ent.items():
            if v:
                merged_sub[k] = v
        plan.active_sub_entities = merged_sub
    if brief_highlights:
        plan.verified_stage_ledger.append(
            {
                "turn_id": turn_id,
                "op": str(op),
                "highlight": str(brief_highlights)[:240],
            }
        )
        if len(plan.verified_stage_ledger) > 12:
            plan.verified_stage_ledger = plan.verified_stage_ledger[-12:]


# ---------------- Artifact Index Extraction Helpers (re-exported by memory.py) ----------------


def expand_event_wall_time_window(
    wall_time: str | None,
    *,
    pre_seconds: int = 15,
    post_seconds: int = 10,
) -> tuple[str, str] | None:
    """围绕事件发生时刻（HH:MM:SS[.mmm]）计算确定性前后对比窗口（默认 [-15s, +10s]）。"""
    if not wall_time:
        return None
    m = _HMS_RE.search(str(wall_time))
    if not m:
        return None
    h, mi, s = int(m.group("h")), int(m.group("m")), int(m.group("s"))
    total = h * 3600 + mi * 60 + s
    start_s = max(0, total - int(pre_seconds))
    end_s = min(86399, total + int(post_seconds))

    def _fmt(sec: int) -> str:
        hh = sec // 3600
        mm = (sec % 3600) // 60
        ss = sec % 60
        return f"{hh:02d}:{mm:02d}:{ss:02d}"

    return (_fmt(start_s), _fmt(end_s))


def _extract_covered_metrics_and_cells_from_payload(
    payload: dict[str, Any],
    fallback_metrics: list[str],
    fallback_cells: list[str],
) -> tuple[list[str], list[str], list[EventAnchor], dict[str, Any] | None]:
    """从 ToolArtifact / summary_dict 中确定性提取 covered_metrics、cells_covered、突变事件锚点与因果评估结果。"""
    metrics: list[str] = []
    cells: list[str] = []
    events: list[EventAnchor] = []
    embedded_causal: dict[str, Any] | None = None

    def _add_m(val: Any) -> None:
        if isinstance(val, str) and val.strip():
            ms = val.strip()
            if ms not in metrics:
                metrics.append(ms)
        elif isinstance(val, (list, tuple, set)):
            for item in val:
                _add_m(item)

    def _add_c(val: Any) -> None:
        if isinstance(val, str) and val.strip():
            cs = val.strip()
            if cs not in cells:
                cells.append(cs)
        elif isinstance(val, (list, tuple, set)):
            for item in val:
                _add_c(item)

    _add_m(payload.get("covered_metrics"))
    _add_m(payload.get("metrics_covered"))
    _add_c(payload.get("cells_covered"))

    units = payload.get("units")
    if isinstance(units, dict):
        _add_m(list(units.keys()))

    summary = payload.get("summary_dict")
    if not isinstance(summary, dict):
        sp_str = payload.get("summary_json_path")
        if sp_str:
            sp = Path(str(sp_str))
            if sp.is_file():
                try:
                    disk_obj = json.loads(sp.read_text(encoding="utf-8"))
                    if isinstance(disk_obj, dict):
                        if isinstance(disk_obj.get("units"), dict):
                            _add_m(list(disk_obj["units"].keys()))
                        if isinstance(disk_obj.get("claimable_metrics"), dict) and not payload.get("claimable_metrics"):
                            payload = {**payload, "claimable_metrics": disk_obj["claimable_metrics"]}
                        summary = disk_obj.get("summary_dict") if isinstance(disk_obj.get("summary_dict"), dict) else disk_obj
                except Exception:
                    summary = None

    if isinstance(summary, dict):
        for mk in ("metric", "metrics", "target_metrics", "primary_metric", "anchor_metric", "feature_field"):
            _add_m(summary.get(mk))
        for ck in ("cell_key", "cells", "cell_keys", "target_cell", "peer_cell"):
            _add_c(summary.get(ck))
        if isinstance(summary.get("by_metric"), dict):
            _add_m(list(summary["by_metric"].keys()))
        if isinstance(summary.get("by_cell"), dict):
            _add_c(list(summary["by_cell"].keys()))

        cp_block = summary.get("changepoint_scan") if isinstance(summary.get("changepoint_scan"), dict) else summary
        if isinstance(cp_block, dict) and isinstance(cp_block.get("changepoints"), list):
            cp_metric = str(
                cp_block.get("metric")
                or (metrics[0] if metrics else (fallback_metrics[0] if fallback_metrics else "metric"))
            )
            _add_m(cp_metric)
            for ev_raw in cp_block["changepoints"]:
                if not isinstance(ev_raw, dict):
                    continue
                ck = ev_raw.get("cell_key")
                _add_c(ck)
                wt = ev_raw.get("wall_time")
                events.append(
                    EventAnchor(
                        source_artifact_id=str(payload.get("artifact_id") or "") or None,
                        metric=str(ev_raw.get("metric") or cp_metric),
                        cell_key=str(ck) if ck is not None else None,
                        peer_cell=str(ev_raw.get("peer_cell")) if ev_raw.get("peer_cell") else None,
                        wall_time=str(wt) if wt is not None else None,
                        sfn=int(ev_raw["sfn"]) if ev_raw.get("sfn") is not None else None,
                        radio_slot=int(ev_raw["radio_slot"]) if ev_raw.get("radio_slot") is not None else None,
                        event_frame_seq=int(ev_raw["event_frame_seq"]) if ev_raw.get("event_frame_seq") is not None else None,
                        value_before=ev_raw.get("value_before"),
                        value_after=ev_raw.get("value_after"),
                        step_delta=ev_raw.get("step_delta"),
                        pattern=str(ev_raw["pattern"]) if ev_raw.get("pattern") else None,
                        significance_score=float(ev_raw.get("significance_score") or 0.0),
                        expanded_wall_time_range=expand_event_wall_time_window(str(wt)) if wt else None,
                    )
                )

        coup_block = summary.get("coupling") if isinstance(summary.get("coupling"), dict) else summary
        if isinstance(coup_block, dict):
            _add_m(coup_block.get("primary_metric"))
            _add_m(coup_block.get("anchor_metric"))
            _add_c(coup_block.get("target_cell"))
            _add_c(coup_block.get("peer_cell"))
            for list_key in (
                "co_moving",
                "co_moving_metrics",
                "stable_reference_metrics",
                "stable_metrics",
                "did_comparison",
                "lead_lag",
                "discrete_flips",
            ):
                raw_items = coup_block.get(list_key)
                if isinstance(raw_items, list):
                    for item in raw_items:
                        if isinstance(item, dict):
                            _add_m(item.get("metric") or item.get("metric_name") or item.get("name"))
                elif isinstance(raw_items, dict):
                    _add_m(list(raw_items.keys()))

        if isinstance(summary.get("causal_evaluation"), dict):
            embedded_causal = summary["causal_evaluation"]
        elif isinstance(summary.get("evaluated_hypotheses"), list):
            embedded_causal = summary

    if not metrics and fallback_metrics:
        metrics = list(fallback_metrics)
    if not cells and fallback_cells:
        cells = list(fallback_cells)

    return metrics, cells, events, embedded_causal


def _extract_key_metrics_digest(payload: dict[str, Any], limit: int = 12) -> dict[str, float | int | str | None]:
    existing = payload.get("key_metrics_digest")
    if isinstance(existing, dict) and existing:
        out: dict[str, float | int | str | None] = {}
        for k, v in list(existing.items())[:limit]:
            if v is None or isinstance(v, (int, float, str, bool)):
                out[str(k)] = v
        return out

    digest: dict[str, float | int | str | None] = {}
    cm_map = payload.get("claimable_metrics")
    if isinstance(cm_map, dict):
        for path, cm in cm_map.items():
            val = cm.get("value") if isinstance(cm, dict) else getattr(cm, "value", None)
            if val is None or isinstance(val, (int, float, str)):
                digest[str(path)] = val
                if len(digest) >= limit:
                    break
    return digest


def artifact_to_index_entry(
    art: ToolArtifact | ArtifactRef | ArtifactIndexEntry | dict[str, Any],
    *,
    turn_id: str,
    scope_hash: str,
    mount_config_hash: str,
    dataset_ids: list[str] | None = None,
    focus: FocusFrame | None = None,
) -> tuple[ArtifactIndexEntry, list[EventAnchor], dict[str, Any] | None]:
    """将任意工具产物对象或字典标准化为轻量 ArtifactIndexEntry（自动填充 covered_metrics 与 key_metrics_digest）。"""
    if isinstance(art, ArtifactIndexEntry):
        upd: dict[str, Any] = {}
        if not art.turn_id and turn_id:
            upd["turn_id"] = turn_id
            upd["created_turn_id"] = turn_id
        if not art.scope_hash and scope_hash:
            upd["scope_hash"] = scope_hash
        if not art.mount_config_hash and mount_config_hash:
            upd["mount_config_hash"] = mount_config_hash
        entry = art.model_copy(update=upd) if upd else art
        return entry, [], None

    payload = art.model_dump() if isinstance(art, (ToolArtifact, ArtifactRef)) else dict(art)
    fb_metrics = list(focus.target_metrics) if focus else []
    fb_cells = list(focus.target_cells) if focus else []
    covered_m, covered_c, events, embedded_causal = _extract_covered_metrics_and_cells_from_payload(
        payload, fb_metrics, fb_cells
    )
    for ev in events:
        if turn_id and not ev.source_turn_id:
            ev.source_turn_id = turn_id

    ev_type_raw = payload.get("evidence_type") or EvidenceType.STATS_SUMMARY
    ev_type = ev_type_raw if isinstance(ev_type_raw, EvidenceType) else EvidenceType(str(ev_type_raw))
    grain_raw = payload.get("grain") or (focus.primary_grain if focus else DrillLevel.CELL)
    grain = grain_raw if isinstance(grain_raw, DrillLevel) else DrillLevel(str(grain_raw))
    eff_turn = str(payload.get("created_turn_id") or payload.get("turn_id") or turn_id or "")

    entry = ArtifactIndexEntry(
        artifact_id=str(payload["artifact_id"]),
        turn_id=eff_turn,
        created_turn_id=eff_turn,
        tool_name=str(payload.get("tool_name") or "unknown_tool"),
        op=str(payload.get("op") or ""),
        evidence_type=ev_type,
        grain=grain,
        coverage_status=payload.get("coverage_status") or "complete",
        dataset_ids=list(payload.get("dataset_ids") or dataset_ids or []),
        mount_config_hash=str(payload.get("mount_config_hash") or mount_config_hash or ""),
        scope_hash=str(payload.get("scope_hash") or scope_hash or ""),
        query_fingerprint=str(payload.get("query_fingerprint") or ""),
        semantic_fingerprint=str(payload.get("semantic_fingerprint") or ""),
        covered_metrics=covered_m,
        metrics_covered=covered_m,
        cells_covered=covered_c,
        wall_time_range=payload.get("wall_time_range") or (focus.wall_time_range if focus else None),
        row_count=int(payload.get("row_count") or 0),
        brief_highlights=str(payload.get("brief_highlights") or ""),
        key_metrics_digest=_extract_key_metrics_digest(payload),
        summary_json_path=str(payload.get("summary_json_path") or ""),
        chart_spec_path=payload.get("chart_spec_path"),
        reusable=bool(payload.get("reusable", True)),
        stale_reason=payload.get("stale_reason"),
    )
    return entry, events, embedded_causal


# ---------------- OPT-02: Shared Field-Agnostic Cross-Layer Scope Helpers ----------------

_LAYER_CATALOG_CACHE: tuple[dict[str, str], dict[str, str]] | None = None

_SHARED_CROSS_LAYER_COLS_LOWER: frozenset[str] = frozenset(
    {
        "dataset_id",
        "role_arm",
        "alias_label",
        "cell_key",
        "logiccellid",
        "l2phycellinst",
        "crnti",
        "ambr",
        "uwtime",
        "uwdate",
        "ts_epoch_ms",
        "ts_rel_sec",
        "wall_time_hms",
        "radio_time_label",
        "frmnum",
        "subfrmnum",
        "slotid",
        "slotidx",
        "radio_slot",
        "scs_khz",
        "record_id",
        "file_id",
        "file_row_id",
        "flow_status",
    }
)

_L1_DERIVED_EXTRA_COLS: tuple[str, ...] = (
    "bfgain_stream_spread_db",
    "bfgain_min_stream_val",
    "usrrsrp_round_dbm",
    "usrrsrp_res_max_dbm",
    "usrrsrp_res_min_dbm",
    "usrrsrp_res_spread_db",
    "active_resource_cnt",
    "srsuenidb_round_dbm",
    "srsuenidb_res_spread_db",
    "presinr_round_p50",
    "presinr_res_min",
    "postSinr",
)

_L2_DERIVED_EXTRA_COLS: tuple[str, ...] = (
    "tb_total_bytes",
    "total_tb_bytes",
    "se_byte_per_rb",
    "byte_per_rb",
    "bler_pct",
    "bler",
    "total_alloc_rb",
    "valid_drb_rows",
    "schedRank",
    "schRank",
    "dlMcs",
    "ulMcs",
)

_COL_COMPARISON_PRED_RE = re.compile(
    r"(?<![A-Za-z0-9_])([A-Za-z][A-Za-z0-9_]{1,40}(?:\[\d+\])?)\s*"
    r"(?:(<=|>=|!=|<>|==|[<>≤≥＜＞=])|(小于|低于|不超过|大于|高于|超过|不低于|等于|为|BETWEEN|在))\s*"
    r"([+-]?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)

_L1_RF_REGIME_SUBSET_RE = re.compile(
    r"(?:(?P<regime>(?<!强)弱场|弱覆盖|边缘用户|远点|近点|高干扰|强干扰|低信噪比|高底噪)"
    r"\s*(?:子集|用户|场景|下|样本|对比|看|呢|条件|区间|时)"
    r"|(?:只看|仅看|限定|筛选|过滤)\s*(?P<regime2>(?<!强)弱场|弱覆盖|边缘用户|远点|近点|高干扰|强干扰|低信噪比|高底噪))",
    re.IGNORECASE,
)


def get_layer_exclusive_catalog_columns(
    catalog: Any | None = None,
    *,
    active_view_columns: dict[str, list[str]] | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Return `(l1_only_map, l2_only_map)` mapping lowercase physical column name -> canonical name from catalog."""
    global _LAYER_CATALOG_CACHE

    def _collect_from_cat(cat_obj: Any) -> tuple[dict[str, str], dict[str, str]]:
        l1_r: dict[str, str] = {}
        l2_r: dict[str, str] = {}
        for col in (getattr(cat_obj, "fields_by_source", {}).get("l1_srs") or {}).keys():
            l1_r[str(col).lower()] = str(col)
        for col in (getattr(cat_obj, "arrays_by_source", {}).get("l1_srs") or {}).keys():
            l1_r[str(col).lower()] = str(col)
        for col in (getattr(cat_obj, "fields_by_source", {}).get("l2_537") or {}).keys():
            l2_r[str(col).lower()] = str(col)
        for col in (getattr(cat_obj, "arrays_by_source", {}).get("l2_537") or {}).keys():
            l2_r[str(col).lower()] = str(col)
        for c in _L1_DERIVED_EXTRA_COLS:
            l1_r.setdefault(c.lower(), c)
        for c in _L2_DERIVED_EXTRA_COLS:
            l2_r.setdefault(c.lower(), c)
        ov = (set(l1_r.keys()) & set(l2_r.keys())) | _SHARED_CROSS_LAYER_COLS_LOWER
        return (
            {k: v for k, v in l1_r.items() if k not in ov},
            {k: v for k, v in l2_r.items() if k not in ov},
        )

    if catalog is None and _LAYER_CATALOG_CACHE is None:
        cat_inst = None
        try:
            from ..knowledge.catalog import KnowledgeCatalog

            root_cand = Path(__file__).resolve().parents[3] / "knowledge_assets"
            if not root_cand.is_dir():
                root_cand = Path("knowledge_assets")
            if root_cand.is_dir():
                cat_inst = KnowledgeCatalog(root_cand)
        except Exception:
            cat_inst = None
        _LAYER_CATALOG_CACHE = _collect_from_cat(cat_inst) if cat_inst is not None else _collect_from_cat(object())

    l1_map, l2_map = (
        _collect_from_cat(catalog)
        if catalog is not None
        else (dict(_LAYER_CATALOG_CACHE[0]), dict(_LAYER_CATALOG_CACHE[1]))
    )

    if isinstance(active_view_columns, dict) and active_view_columns:
        v_l1 = {str(c).lower(): str(c) for c in (active_view_columns.get("v_l1_srs_valid") or [])}
        v_l2 = {str(c).lower(): str(c) for c in (active_view_columns.get("v_l2_537_valid") or [])}
        v_ov = (set(v_l1.keys()) & set(v_l2.keys())) | _SHARED_CROSS_LAYER_COLS_LOWER
        for k, v in v_l1.items():
            if k not in v_ov and k not in l2_map:
                l1_map.setdefault(k, v)
        for k, v in v_l2.items():
            if k not in v_ov and k not in l1_map:
                l2_map.setdefault(k, v)

    return l1_map, l2_map


def detect_conditional_subset_query(
    user_query: str,
    *,
    catalog: Any | None = None,
    active_view_columns: dict[str, list[str]] | None = None,
) -> dict[str, Any] | None:
    """OPT-02 Field-agnostic detector: detect conditional subset filtering on ANY L1-only or L2-only physical column."""
    q = str(user_query or "").strip()
    if not q:
        return None

    m_reg = _L1_RF_REGIME_SUBSET_RE.search(q)
    regime_lbl = (m_reg.group("regime") or m_reg.group("regime2") or "") if m_reg else ""
    pred_matches = list(_COL_COMPARISON_PRED_RE.finditer(q))
    if not pred_matches and not regime_lbl:
        return None
    if not pred_matches:
        return {
            "filter_layer": "l1_only",
            "opposite_layer": "l2_only",
            "column": None,
            "operator": "regime",
            "threshold": "",
            "regime_label": regime_lbl,
        }

    l1_only, l2_only = get_layer_exclusive_catalog_columns(
        catalog=catalog,
        active_view_columns=active_view_columns,
    )

    for m in pred_matches:
        raw_col = str(m.group(1) or "").strip()
        col_low = raw_col.lower()
        base_low = re.sub(r"\[\d+\]$", "", col_low)
        op_txt = str(m.group(2) or m.group(3) or "").strip()
        val_txt = str(m.group(4) or "").strip()

        canon_l1 = l1_only.get(col_low) or l1_only.get(base_low)
        if canon_l1:
            return {
                "filter_layer": "l1_only",
                "opposite_layer": "l2_only",
                "column": raw_col if "[" in raw_col else canon_l1,
                "operator": op_txt,
                "threshold": val_txt,
                "regime_label": regime_lbl,
            }
        canon_l2 = l2_only.get(col_low) or l2_only.get(base_low)
        if canon_l2:
            return {
                "filter_layer": "l2_only",
                "opposite_layer": "l1_only",
                "column": raw_col if "[" in raw_col else canon_l2,
                "operator": op_txt,
                "threshold": val_txt,
                "regime_label": regime_lbl,
            }

    if regime_lbl:
        return {
            "filter_layer": "l1_only",
            "opposite_layer": "l2_only",
            "column": None,
            "operator": "regime",
            "threshold": "",
            "regime_label": regime_lbl,
        }
    return None


def resolve_metric_population_scope(
    *,
    population_scope: str = "",
    scope_source_layer: str = "",
    sql_or_digest: str = "",
    metric_text: str = "",
    view_hint: str = "",
    op_hint: str = "",
    l1_only_cols: dict[str, str] | None = None,
    l2_only_cols: dict[str, str] | None = None,
) -> tuple[str, str]:
    """Resolve `(population_scope, scope_source_layer)` using explicit metadata first, falling back to AST inspection."""
    exp_pop = str(population_scope or "").strip().upper()
    exp_layer = str(scope_source_layer or "").strip().lower()
    if exp_pop in ("FULL_MOUNT", "SUBSET_FILTERED") and exp_layer in ("l1_only", "l2_only", "cross_layer_joined"):
        return exp_pop, exp_layer

    op_low = str(op_hint or "").strip().lower()
    view_low = str(view_hint or "").strip().lower()
    dig = str(sql_or_digest or "").strip()
    mtxt = str(metric_text or "").strip()

    has_cross_view = bool(re.search(r"\b(v_segment_window|v_focus_segment_window)\b", f"{dig} {view_low}", re.IGNORECASE))
    has_focus_view = bool(re.search(r"\bv_focus_cohort\b", f"{dig} {view_low}", re.IGNORECASE))

    is_joint_op = op_low in ("joint_l1_l2", "joint_ambr_5step") or bool(
        re.search(r"\b(?:joint_l1_l2|joint_ambr_5step)\b", f"{dig} {mtxt}", re.IGNORECASE)
    )
    if is_joint_op and not has_cross_view:
        l1_map, l2_map = (
            (l1_only_cols, l2_only_cols)
            if (l1_only_cols is not None and l2_only_cols is not None)
            else get_layer_exclusive_catalog_columns()
        )
        toks = {t.lower() for t in re.findall(r"[A-Za-z][A-Za-z0-9_]{1,40}", mtxt)}
        if "l2_summary" in mtxt.lower() or (toks & set(l2_map.keys())):
            return "FULL_MOUNT", "l2_only"
        if "l1_summary" in mtxt.lower() or (toks & set(l1_map.keys())):
            return "FULL_MOUNT", "l1_only"

    inferred_pop = ""
    inferred_layer = ""
    if dig:
        try:
            from ..tools.drilldown_and_sql import classify_sql_population_scope

            inferred_pop, inferred_layer = classify_sql_population_scope(dig)
        except Exception:
            inferred_pop, inferred_layer = "", ""

    if not inferred_layer and view_low:
        if any(v in view_low for v in ("v_segment_window", "v_focus_segment_window")):
            inferred_layer = "cross_layer_joined"
        elif "v_l2_537" in view_low and "v_l1_srs" not in view_low:
            inferred_layer = "l2_only"
        elif "v_l1_srs" in view_low or "v_l1_ue_sounding_round" in view_low:
            inferred_layer = "l1_only"

    if not inferred_layer and mtxt:
        l1_map, l2_map = (
            (l1_only_cols, l2_only_cols)
            if (l1_only_cols is not None and l2_only_cols is not None)
            else get_layer_exclusive_catalog_columns()
        )
        toks = {t.lower() for t in re.findall(r"[A-Za-z][A-Za-z0-9_]{1,40}", mtxt)}
        is_l2_tok = bool(toks & set(l2_map.keys())) or bool(re.search(r"(?:l2_summary|误块|误码|频谱效率|谱效|传输块)", mtxt, re.IGNORECASE))
        is_l1_tok = bool(toks & set(l1_map.keys())) or bool(re.search(r"(?:l1_summary|\bsinr\b|\brsrp\b)", mtxt, re.IGNORECASE))
        if has_cross_view:
            inferred_layer = "cross_layer_joined"
        elif is_l2_tok and not is_l1_tok:
            inferred_layer = "l2_only"
        elif is_l1_tok and not is_l2_tok:
            inferred_layer = "l1_only"

    if has_cross_view:
        inferred_layer = "cross_layer_joined"
    if has_focus_view or re.search(r"\bv_focus_segment_window\b", f"{dig} {view_low}", re.IGNORECASE):
        inferred_pop = "SUBSET_FILTERED"

    if exp_pop == "SUBSET_FILTERED":
        final_pop = "SUBSET_FILTERED"
    elif exp_layer in ("l1_only", "l2_only", "cross_layer_joined") and exp_pop in ("FULL_MOUNT", "SUBSET_FILTERED"):
        final_pop = exp_pop
    else:
        final_pop = inferred_pop or exp_pop or "FULL_MOUNT"
    final_layer = exp_layer if exp_layer in ("l1_only", "l2_only", "cross_layer_joined") else inferred_layer
    return final_pop, final_layer


__all__ = [
    "ALLOWED_COHORT_BASE_VIEWS",
    "CohortRecipe",
    "ContrastAnchor",
    "HypothesisLedger",
    "_extract_covered_metrics_and_cells_from_payload",
    "_extract_key_metrics_digest",
    "artifact_to_index_entry",
    "build_cohort_recipe",
    "detect_conditional_subset_query",
    "expand_event_wall_time_window",
    "extract_hypothesis_ledger_update",
    "format_focus_cohort_brief",
    "format_hypothesis_ledger_brief",
    "get_layer_exclusive_catalog_columns",
    "inject_cohort_and_ledger_into_turn_context",
    "is_baseline_only_cohort_where",
    "is_meaningful_cohort_where",
    "is_substantive_cohort_where",
    "merge_hypothesis_ledger",
    "narrow_cohort_recipe",
    "record_causal_probe_into_focus_state_25",
    "resolve_metric_population_scope",
    "sync_focus_state_25_on_turn",
    "update_plan_cohort_from_sql",
    "validate_cohort_where_sql",
]

