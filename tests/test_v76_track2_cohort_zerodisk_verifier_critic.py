"""BesaMaster v7.6 Track 2 Comprehensive Tests:
- Breakpoint 2: Direct Base-Table Cohort AST, <1ms EXPLAIN Bind Check, Hybrid Init/Narrow Policy, Executor Discovery & Contract B
- Breakpoint 4: Zero-Disk `reasoning_content` (ContextVar Side-Channel, Serializer Strip, Aborted Thread Drop, HITL User Boundary)
- Breakpoint 5: Redline B `lu == ""` Seal, Boundary Addition #2 Safeguards #1/#2, SQL `sample_size` Semantics
- Breakpoint 6: Critic Gate `claim_registry=None` with `artifacts` Regression Fix & Duplicate Small-Sample Warning Removal
"""

from __future__ import annotations

import csv
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.critic_gate import (
    _check_inv3_cross_layer_subset_consistency,
    _collect_small_sample_warnings,
    evaluate_layer_a_gate,
)
from srs_agent.agent.focus_cohort import (
    build_cohort_recipe,
    format_focus_cohort_brief,
    inject_cohort_and_ledger_into_turn_context,
    is_baseline_only_cohort_where,
    is_substantive_cohort_where,
    update_plan_cohort_from_sql,
    validate_cohort_where_sql,
)
from srs_agent.agent.graph import (
    ReasoningContentBuffer,
    SRSOrchestrator,
    _ZeroReasoningJsonPlusSerializer,
    _create_checkpointer,
    prune_session_checkpoints,
    turn_reasoning_buffer_scope,
)
from srs_agent.agent.harness_nodes import (
    get_active_reasoning_buffer,
    v70_intake_node,
    v70_investigator_node,
)
from srs_agent.agent.v70_executor_node import (
    _build_compact_v70_tool_payload,
    _sync_sql_cohort_and_coverage,
    v70_tool_executor_node,
)
from srs_agent.config import AppSettings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.safe_sql import (
    UnsafeSqlError,
    extract_count_star_aliases_from_ast,
    extract_direct_cohort_where_from_ast,
    validate_where_ast_columns,
)
from srs_agent.schemas import (
    ConclusionKind,
    DrillLevel,
    EvidenceType,
    InvestigationPlan,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
)
from srs_agent.tools.drilldown_and_sql import (
    _extract_row_sample_size,
    _infer_sql_column_unit,
    run_safe_sql_tool,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.verifier import _unit_compatible_for_v3

REPO_ROOT = Path(__file__).resolve().parents[1]


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(headers)
        w.writerows(rows)
    return path


def _make_l1_runtime(tmp_path: Path) -> tuple[ToolRuntime, str, list[SessionDatasetMount]]:
    settings = AppSettings(
        workspace_dir=tmp_path / "ws",
        knowledge_dir=REPO_ROOT / "knowledge_assets",
    )
    settings.ensure_dirs()
    db = MetadataDB(settings.sqlite_path)
    catalog = KnowledgeCatalog(settings.knowledge_dir)
    rt = ToolRuntime(settings=settings, db=db, catalog=catalog)

    headers = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "schErrCode",
        "preSinr",
        "usrRsrp",
        "taValue",
        "srsUeNiDb",
        "instBfSinrGain[0]",
        "postSinrPerUe[0]",
    ]
    rows: list[list[Any]] = []
    crntis = [40001, 40002, 40003, 40004]
    for i in range(40):
        crnti = crntis[i % 4]
        sec = i // 4
        pre_sinr = 4.0 if crnti in (40001, 40002) else 16.0
        rows.append([
            "2026-04-01",
            f"10:00:{sec:02d}",
            100 + sec,
            0,
            0,
            12,
            12,
            101,
            crnti,
            i % 2,
            0,
            pre_sinr,
            -95.0 if crnti in (40001, 40002) else -75.0,
            55 if crnti == 40001 else 20,
            -110.0,
            6.5,
            pre_sinr + 6.5,
        ])
    p_l1 = _write_csv(tmp_path / "l1_t2.csv", headers, rows)
    ds, _ = ingest_dataset(
        [str(p_l1)],
        settings=settings,
        db=db,
        dataset_id="ds_t2",
        display_name="L1_T2",
    )
    sess = db.create_session("track2_test")
    mounts = [
        SessionDatasetMount(
            session_id=sess.session_id,
            dataset_id=ds.dataset_id,
            role_arm="SINGLE",
            source_type="l1_srs",
        )
    ]
    db.mount_dataset(mounts[0])
    return rt, ds.dataset_id, mounts


# ===========================================================================
# 1. Breakpoint 2 — Direct Base-Table Cohort AST, <1ms EXPLAIN & Hybrid Policy
# ===========================================================================


def test_bp2_direct_cohort_where_ast_immune_to_cte_and_foreign_qualifiers() -> None:
    """`extract_direct_cohort_where_from_ast` extracts ONLY direct single BASE_TABLE WHERE and ignores CTEs."""
    # Direct base-table query -> extracted cleanly
    direct_sql = (
        "SELECT crnti, COUNT(*) AS n_rows FROM v_l1_srs_valid "
        "WHERE crnti IN (40001, 40002) AND preSinr < 8 GROUP BY crnti"
    )
    assert extract_direct_cohort_where_from_ast(direct_sql, "v_l1_srs_valid") == "crnti IN (40001, 40002) AND preSinr < 8"

    # Focus cohort query -> extracted cleanly
    focus_sql = "SELECT AVG(preSinr) FROM v_focus_cohort WHERE taValue > 50"
    assert extract_direct_cohort_where_from_ast(focus_sql, "v_l1_srs_valid") == "taValue > 50"

    # CTE queries with r.rn / t0.rn0 / prev_ta -> MUST return None (immune!)
    cte_rn = (
        "WITH r AS (SELECT *, ROW_NUMBER() OVER (ORDER BY uwTime) AS rn FROM v_l1_srs_valid WHERE preSinr < 8) "
        "SELECT * FROM r WHERE r.rn <= 5"
    )
    assert extract_direct_cohort_where_from_ast(cte_rn, "v_l1_srs_valid") is None

    cte_t0 = (
        "WITH t0 AS (SELECT crnti, LAG(taValue) OVER (ORDER BY ts_epoch_ms) AS prev_ta, "
        "ROW_NUMBER() OVER (ORDER BY ts_epoch_ms) AS rn0 FROM v_l1_srs_valid) "
        "SELECT * FROM t0 WHERE t0.rn0 > 1 AND prev_ta IS NOT NULL"
    )
    assert extract_direct_cohort_where_from_ast(cte_t0, "v_l1_srs_valid") is None

    # Outer query against base_view referencing CTE in WHERE subquery -> MUST return None
    cte_subq = (
        "WITH bad_ue AS (SELECT crnti FROM v_l1_srs_valid WHERE preSinr < 5) "
        "SELECT * FROM v_l1_srs_valid WHERE crnti IN (SELECT crnti FROM bad_ue)"
    )
    assert extract_direct_cohort_where_from_ast(cte_subq, "v_l1_srs_valid") is None

    # Aliased table qualifier in WHERE (t.crnti) -> rejected (unbindable without alias)
    aliased_sql = "SELECT * FROM v_l1_srs_valid AS t WHERE t.crnti = 40001"
    assert extract_direct_cohort_where_from_ast(aliased_sql, "v_l1_srs_valid") is None

    # JOIN query -> MUST return None
    join_sql = (
        "SELECT a.crnti FROM v_l1_srs_valid a JOIN v_l1_srs_resource b ON a.crnti = b.crnti "
        "WHERE a.preSinr < 5"
    )
    assert extract_direct_cohort_where_from_ast(join_sql, "v_l1_srs_valid") is None


def test_bp2_validate_cohort_where_rejects_foreign_qualifiers_and_unknown_columns() -> None:
    """`validate_cohort_where_sql` inspects AST COLUMN_REF nodes to reject foreign qualifiers & missing cols."""
    real_cols = ["crnti", "preSinr", "taValue", "usrRsrp", "instBfSinrGain[0]"]

    # Valid unqualified & base_view-qualified
    assert validate_cohort_where_sql("crnti = 40001 AND preSinr < 8", "v_l1_srs_valid", allowed_columns=real_cols)
    assert validate_cohort_where_sql("v_l1_srs_valid.crnti = 40001", "v_l1_srs_valid", allowed_columns=real_cols)
    assert validate_cohort_where_sql('"instBfSinrGain[0]" < 5.0', "v_l1_srs_valid", allowed_columns=real_cols)

    # Foreign table qualifiers rejected even without allowed_columns
    for bad_qual in ("r.rn <= 5", "t0.rn0 = 1", "other_view.crnti = 40001"):
        with pytest.raises(UnsafeSqlError):
            validate_cohort_where_sql(bad_qual, "v_l1_srs_valid")

    # Nonexistent columns rejected when allowed_columns is provided
    for bad_col in ("prev_ta IS NOT NULL", "rn <= 5", "nonexistent_metric > 10"):
        with pytest.raises(UnsafeSqlError):
            validate_cohort_where_sql(bad_col, "v_l1_srs_valid", allowed_columns=real_cols)

    assert validate_where_ast_columns("preSinr < 5", "v_l1_srs_valid", allowed_columns=real_cols) == ["preSinr"]


def test_bp2_explain_bind_check_hit_ratio_and_hybrid_policy(tmp_path: Path) -> None:
    """Real DuckDB EXPLAIN check + hit_ratio + baseline exclusion + Design Topic 2 hybrid init/narrow policy."""
    rt, ds_id, mounts = _make_l1_runtime(tmp_path)

    # 1) Direct substantive subset (<80% hit ratio): crnti IN (40001, 40002) -> 20/40 = 0.50
    art_sub = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        mounts=mounts,
        sql="SELECT crnti, COUNT(*) AS n_rows, AVG(preSinr) AS avg_pre FROM v_l1_srs_valid WHERE crnti IN (40001, 40002) GROUP BY crnti",
        purpose="弱场用户子集",
    )
    sd_sub = art_sub.summary_dict
    assert sd_sub["cohort_explain_ok"] is True
    assert sd_sub["cohort_is_direct_base_table"] is True
    assert sd_sub["cohort_where_candidate"] == "crnti IN (40001, 40002)"
    assert sd_sub["cohort_matched_rows"] == 20
    assert sd_sub["cohort_base_total_rows"] == 40
    assert sd_sub["cohort_hit_ratio"] == pytest.approx(0.5)
    assert sd_sub["cohort_is_baseline_only"] is False
    assert sd_sub["cohort_is_substantive"] is True

    # 2) CTE query with r.rn -> cohort_where_candidate MUST be None (0% unbindable recipes!)
    art_cte = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        mounts=mounts,
        sql=(
            "WITH r AS (SELECT crnti, preSinr, ROW_NUMBER() OVER (ORDER BY ts_epoch_ms) AS rn "
            "FROM v_l1_srs_valid WHERE preSinr < 10) "
            "SELECT crnti, preSinr FROM r WHERE r.rn <= 5"
        ),
        purpose="CTE窗口排序测试",
    )
    assert art_cte.summary_dict["cohort_where_candidate"] is None
    assert art_cte.summary_dict["cohort_explain_ok"] is False

    # 3) Baseline-only filter (dataset_id + role_arm + schErrCode = 0) -> NOT substantive, must NOT auto-init
    art_base = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        mounts=mounts,
        sql=f"SELECT COUNT(*) AS n_rows FROM v_l1_srs_valid WHERE dataset_id = '{ds_id}' AND role_arm = 'SINGLE' AND schErrCode = 0",
        purpose="基线全量统计",
    )
    sd_base = art_base.summary_dict
    assert sd_base["cohort_is_baseline_only"] is True
    assert sd_base["cohort_is_substantive"] is False
    assert is_baseline_only_cohort_where("dataset_id = 'ds_t2' AND role_arm = 'SINGLE' AND schErrCode == 0") is True
    assert is_substantive_cohort_where("dataset_id = 'ds_t2' AND schErrCode != 0") is True

    plan = InvestigationPlan(session_id="s1", problem_statement="p", root_question="q")
    res_base = update_plan_cohort_from_sql(
        plan,
        referenced_views=sd_base["referenced_views"],
        where_expr=sd_base["cohort_where_candidate"],
        row_count=sd_base["cohort_matched_rows"],
        cohort_hit_ratio=sd_base["cohort_hit_ratio"],
        explain_validated=sd_base["cohort_explain_ok"],
        is_direct_base_table=sd_base["cohort_is_direct_base_table"],
    )
    assert res_base is None
    assert plan.active_cohort_recipe is None

    # 4) High hit ratio (>= 0.80) -> MUST NOT auto-init
    art_hi = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        mounts=mounts,
        sql="SELECT COUNT(*) AS n_rows FROM v_l1_srs_valid WHERE preSinr > 0",
        purpose="全量正SINR",
    )
    assert art_hi.summary_dict["cohort_hit_ratio"] == pytest.approx(1.0)
    res_hi = update_plan_cohort_from_sql(
        plan,
        referenced_views=art_hi.summary_dict["referenced_views"],
        where_expr=art_hi.summary_dict["cohort_where_candidate"],
        row_count=art_hi.summary_dict["cohort_matched_rows"],
        cohort_hit_ratio=art_hi.summary_dict["cohort_hit_ratio"],
        explain_validated=art_hi.summary_dict["cohort_explain_ok"],
        is_direct_base_table=art_hi.summary_dict["cohort_is_direct_base_table"],
    )
    assert res_hi is None
    assert plan.active_cohort_recipe is None

    # 5) Controlled auto-init succeeds for substantive subset with hit_ratio < 0.80
    coh1 = update_plan_cohort_from_sql(
        plan,
        referenced_views=sd_sub["referenced_views"],
        where_expr=sd_sub["cohort_where_candidate"],
        row_count=sd_sub["cohort_matched_rows"],
        cohort_hit_ratio=sd_sub["cohort_hit_ratio"],
        explain_validated=sd_sub["cohort_explain_ok"],
        is_direct_base_table=sd_sub["cohort_is_direct_base_table"],
        label="弱场用户子集",
    )
    assert coh1 is not None
    assert coh1.where_sql == "crnti IN (40001, 40002)"
    assert coh1.row_count == 20

    # 6) Strict narrowing: exploratory query on raw base view MUST NOT blindly AND-stack!
    coh_after_explore = update_plan_cohort_from_sql(
        plan,
        referenced_views=["v_l1_srs_valid"],
        where_expr="crnti = 40003",
        row_count=10,
        cohort_hit_ratio=0.25,
        explain_validated=True,
        is_direct_base_table=True,
    )
    assert coh_after_explore is not None
    assert coh_after_explore.where_sql == "crnti IN (40001, 40002)"  # unchanged!

    # 7) Explicit query against `v_focus_cohort` narrows cleanly
    coh_narrowed = update_plan_cohort_from_sql(
        plan,
        referenced_views=["v_focus_cohort"],
        where_expr="taValue > 50",
        row_count=10,
        explain_validated=True,
        is_direct_base_table=True,
    )
    assert coh_narrowed is not None
    assert "(crnti IN (40001, 40002)) AND (taValue > 50)" == coh_narrowed.where_sql

    # 8) Explicit `save_as_focus_cohort=True` overrides/replaces cohort even if hit_ratio >= 0.80
    coh_explicit = update_plan_cohort_from_sql(
        plan,
        referenced_views=["v_l1_srs_valid"],
        where_expr="preSinr > 0",
        row_count=40,
        cohort_hit_ratio=1.0,
        explain_validated=True,
        is_direct_base_table=True,
        save_as_focus_cohort=True,
    )
    assert coh_explicit is not None
    assert coh_explicit.where_sql == "preSinr > 0"


def test_bp2_executor_digest_cohort_notice_forwarding_and_contract_b(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Executor emits `active_claims_digest` with dimensionless annotation, reports mid-turn cohort notice,
    forwards `active_cohort_recipe` to stat/chart tools, collapses v_focus_cohort schema, and clears invalid cohort on Contract B."""
    # A) active_claims_digest + dimensionless annotation + cohort notice
    dummy_art = ToolArtifact(
        artifact_id="art_1",
        tool_name="drilldown_and_sql",
        op="run_safe_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint="qfp1",
        semantic_fingerprint="sfp1",
        row_count=2,
        brief_highlights="SQL ok",
        summary_dict={"sql_rows": [{"crnti": 40001, "avg_rho": 128.0}]},
        summary_json_path=str(tmp_path / "dummy.json"),
        sha256="0" * 64,
    )
    reg = {
        "c_raw": {"label": "cheReliaRho 均值", "value": 128.0, "unit": "", "status": "ACTIVE"},
        "c_raw2": {"label": "raw_idx", "value": 42, "unit": "raw", "status": "ACTIVE"},
        "c_db": {"label": "preSinr 均值", "value": 4.2, "unit": "dB", "status": "ACTIVE"},
        "c_tainted": {"label": "tainted_col", "value": 65535, "unit": "dB", "status": "SUPERSEDED"},
    }
    deltas = [{"column": "preSinr", "signed_delta": -3.5, "unit": "dB"}]
    payload = _build_compact_v70_tool_payload(
        tool_name="run_sql",
        op_label="sql",
        artifact=dummy_art,
        registered_claims={"c_raw": {"value": 128.0, "unit": ""}},
        claim_registry=reg,
        auto_derived_deltas=deltas,
        cohort_update_notice="已创建焦点子集视图 v_focus_cohort (N=20)",
    )
    assert "focus_cohort_status" in payload and "N=20" in payload["focus_cohort_status"]
    assert "active_claims_digest" not in payload
    from srs_agent.agent.v70_executor_node import _build_active_claims_digest

    digest = _build_active_claims_digest(reg, deltas, registered_claims={"c_raw": {"value": 128.0, "unit": ""}})
    assert len(digest) == 4  # 3 active claims + 1 delta (tainted excluded)
    raw_items = [d for d in digest if d.get("claim_id") in ("c_raw", "c_raw2")]
    assert len(raw_items) == 2
    assert all("无量纲原始刻度（严禁添加 %/dB/ms 等单位）" in d["unit"] for d in raw_items)
    assert any(d.get("kind") == "auto_delta" and d.get("value") == -3.5 for d in digest)

    # B) Collapse redundant v_focus_cohort column listing in Workspace Brief
    coh = build_cohort_recipe(base_view="v_l1_srs_valid", where_sql="crnti = 40001", row_count=10)
    raw_ctx = (
        "## Workspace Brief\n"
        "Exact Available Columns per View:\n"
        "  - `v_l1_srs_valid` (17 cols, core 17 shown; +0 more): crnti, preSinr\n"
        "  - `v_focus_cohort` (17 cols, core 17 shown; +0 more): crnti, preSinr\n"
        "\n## User Question\n查 40001"
    )
    injected = inject_cohort_and_ledger_into_turn_context(
        raw_ctx,
        {"assembled_context": {"active_cohort_recipe": coh.model_dump(mode="json"), "focus_cohort_rows": 10}},
    )
    assert "  - `v_focus_cohort`: same schema as `v_l1_srs_valid`" in injected
    assert "(17 cols, core 17 shown; +0 more): crnti, preSinr\n\n## Active Focus Cohort" not in injected
    assert "(same schema as `v_l1_srs_valid`)" in format_focus_cohort_brief(coh, focus_cohort_rows=10)

    # C) Forward active_cohort_recipe into run_stat_tool & emit_chart
    rt, ds_id, mounts = _make_l1_runtime(tmp_path)
    sess_id = mounts[0].session_id
    captured: dict[str, Any] = {}

    def _fake_stat(rt_arg: Any, **kwargs: Any) -> ToolArtifact:
        captured["stat"] = kwargs
        return dummy_art

    def _fake_chart(rt_arg: Any, **kwargs: Any) -> ToolArtifact:
        captured["chart"] = kwargs
        return dummy_art

    import srs_agent.agent.harness_nodes as hn_mod

    monkeypatch.setattr(hn_mod, "run_stat_tool", _fake_stat)
    monkeypatch.setattr(hn_mod, "run_emit_chart", _fake_chart)

    mem = SessionWorkingMemory(
        session_id=sess_id,
        active_plan=InvestigationPlan(
            session_id=sess_id,
            problem_statement="p",
            root_question="q",
            active_cohort_recipe=coh,
        ),
    )
    exec_state: dict[str, Any] = {
        "session_id": sess_id,
        "analysis_id": "ana_fwd",
        "question": "统计焦点子集并画图",
        "mounts": [m.model_dump(mode="json") for m in mounts],
        "scope": ScopeFilter().model_dump(mode="json"),
        "working_memory": mem.model_dump(mode="json"),
        "assembled_context": {"target_dataset_ids": [ds_id], "active_cohort_recipe": coh.model_dump(mode="json")},
        "planner_decision": {
            "action": "EXECUTE_TOOLS",
            "pending_tool_calls": [
                {"call_id": "tc_stat", "name": "run_stat_tool", "arguments": {"op": "compare_groups", "params": {"view": "v_focus_cohort"}}},
                {"call_id": "tc_chart", "name": "emit_chart", "arguments": {"chart_type": "bar", "title": "T", "x_col": "crnti", "y_cols": ["preSinr"], "inline_sql": "SELECT crnti, AVG(preSinr) FROM v_focus_cohort GROUP BY crnti"}},
            ],
        },
        "investigator_messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "q"},
        ],
    }
    v70_tool_executor_node(exec_state, rt)
    assert captured["stat"]["active_cohort_recipe"] is not None
    assert captured["chart"]["active_cohort_recipe"] is not None

    # D) Contract B: v70_intake_node auto-clears invalid cohort when focus_cohort_warning is present
    rt.db.save_session_working_memory(mem)
    monkeypatch.setattr(
        hn_mod,
        "_snapshot_workspace_metadata",
        lambda *a, **kw: {
            "active_view_columns": {"v_l1_srs_valid": ["crnti", "preSinr"], "v_focus_cohort": ["crnti"]},
            "available_views": ["v_l1_srs_valid", "v_focus_cohort"],
            "active_vector_dims": {},
            "auto_detected_sentinels": {},
            "scaled_columns": {},
            "subentity_dispersion_signal": {},
            "focus_cohort_recipe": None,
            "focus_cohort_rows": None,
            "focus_segment_window_rows": None,
            "focus_cohort_warning": "base_view 'v_l2_537_valid' not mounted in current session",
        },
    )
    intake_out = v70_intake_node(
        {
            "session_id": sess_id,
            "analysis_id": "ana_cb",
            "question": "继续分析这批用户 preSinr",
        },
        rt,
    )
    assert intake_out["assembled_context"]["active_cohort_recipe"] is None
    assert intake_out["assembled_context"]["focus_cohort_brief"] == ""
    assert "N=N/A" not in intake_out["assembled_context"]["focus_cohort_brief"]
    assert "v_focus_cohort" not in intake_out["assembled_context"]["available_views"]


# ===========================================================================
# 2. Breakpoint 4 — Zero-Disk `reasoning_content` & Aborted Thread Drop
# ===========================================================================


def test_bp4_reasoning_buffer_side_channel_and_v70_investigator_node(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`v70_investigator_node` hydrates `reasoning_content` via ContextVar RAM buffer and strips 100% before state."""
    rt, ds_id, mounts = _make_l1_runtime(tmp_path)
    seen_inputs: list[list[dict[str, Any]]] = []
    call_idx = {"n": 0}

    def _fake_step(state_in: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        call_idx["n"] += 1
        msgs = [dict(m) for m in (state_in.get("investigator_messages") or [])]
        seen_inputs.append(msgs)
        if call_idx["n"] == 1:
            msgs.append(
                {
                    "role": "assistant",
                    "content": "step1",
                    "reasoning_content": "SECRET_COT_STEP_1",
                    "tool_calls": [{"id": "call_r1", "type": "function", "function": {"name": "run_sql", "arguments": "{}"}}],
                }
            )
            return {
                "investigator_messages": msgs,
                "investigator_steps": 1,
                "investigator_action": "EXECUTE_TOOLS",
                "pending_tool_calls": [{"call_id": "call_r1", "name": "run_sql", "arguments": {}}],
            }
        msgs.append(
            {
                "role": "assistant",
                "content": "final",
                "reasoning_content": "SECRET_COT_STEP_2",
            }
        )
        return {
            "investigator_messages": msgs,
            "investigator_steps": 2,
            "investigator_action": "PROPOSE_CONCLUSION",
            "pending_tool_calls": [],
            "conclusion_proposal": {"conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value, "summary_points": ["ok"]},
        }

    import srs_agent.agent.harness_nodes as hn_mod

    monkeypatch.setattr(hn_mod, "run_investigator_step", _fake_step)

    with turn_reasoning_buffer_scope() as buf:
        assert get_active_reasoning_buffer() is buf
        out1 = v70_investigator_node(
            {
                "question": "test",
                "investigator_messages": [
                    {"role": "system", "content": "sys"},
                    {"role": "user", "content": "q"},
                ],
                "investigator_steps": 0,
                "assembled_context": {},
            },
            rt,
            llm_client=None,
        )
        # Returned state MUST have ZERO reasoning_content!
        assert "SECRET_COT_STEP_1" not in json.dumps(out1["investigator_messages"], ensure_ascii=False)
        # Next investigator step receives hydrated reasoning_content from RAM buffer
        msgs_after_tool = [
            *out1["investigator_messages"],
            {"role": "tool", "tool_call_id": "call_r1", "name": "run_sql", "content": '{"rows":[]}'},
        ]
        out2 = v70_investigator_node(
            {
                "question": "test",
                "investigator_messages": msgs_after_tool,
                "investigator_steps": 1,
                "assembled_context": {},
            },
            rt,
            llm_client=None,
        )
        assert seen_inputs[1][2].get("reasoning_content") == "SECRET_COT_STEP_1"
        assert "SECRET_COT_STEP_2" not in json.dumps(out2["investigator_messages"], ensure_ascii=False)
    # After scope exit, ContextVar is reset
    assert get_active_reasoning_buffer() is None


def test_bp4_serializer_strip_strict_msgpack_and_simulated_402_abort_zero_disk(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Defense-in-depth serializer strips reasoning_content with 0 B strict-msgpack stderr,
    and simulated HTTP 402 abort drops entire thread checkpoints leaving 0 B reasoning_content on disk."""
    # 1) Strict msgpack subprocess verification (0 B stderr)
    script = (
        "from srs_agent.agent.graph import _ZeroReasoningJsonPlusSerializer, _ALLOWED_MSGPACK_MODULES\n"
        "s = _ZeroReasoningJsonPlusSerializer(allowed_msgpack_modules=_ALLOWED_MSGPACK_MODULES)\n"
        "payload = {'msgs': [{'role': 'assistant', 'content': 'ok', 'reasoning_content': 'TOP_SECRET_COT'}], "
        "'nested': ({'reasoning_content': 'NESTED_SECRET', 'k': 1},)}\n"
        "typ, raw = s.dumps_typed(payload)\n"
        "assert b'TOP_SECRET_COT' not in raw and b'NESTED_SECRET' not in raw\n"
        "dec = s.loads_typed((typ, raw))\n"
        "assert dec['msgs'][0]['content'] == 'ok' and 'reasoning_content' not in dec['msgs'][0]\n"
        "assert dec['nested'][0] == {'k': 1}\n"
    )
    env = dict(os.environ)
    env["LANGGRAPH_STRICT_MSGPACK"] = "true"
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stderr == "", f"Unexpected strict msgpack stderr: {proc.stderr!r}"

    # 2) Simulated mid-turn HTTP 402 abort -> drop_entire_thread=True + 0 B reasoning_content on disk
    rt, ds_id, mounts = _make_l1_runtime(tmp_path)
    sess_id = mounts[0].session_id
    step_cnt = {"n": 0}

    def _boom_on_step2(state_in: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        step_cnt["n"] += 1
        msgs = [dict(m) for m in (state_in.get("investigator_messages") or [])]
        if step_cnt["n"] == 1:
            msgs.append(
                {
                    "role": "assistant",
                    "content": "step1",
                    "reasoning_content": "LEAK_TEST_COT_402_CANARY",
                    "tool_calls": [
                        {
                            "id": "call_402_1",
                            "type": "function",
                            "function": {"name": "discover_workspace", "arguments": "{}"},
                        }
                    ],
                }
            )
            return {
                "investigator_messages": msgs,
                "investigator_steps": 1,
                "investigator_action": "EXECUTE_TOOLS",
                "pending_tool_calls": [{"call_id": "call_402_1", "name": "discover_workspace", "arguments": {}}],
            }
        raise RuntimeError("HTTP 402 Payment Required: insufficient balance")

    import srs_agent.agent.harness_nodes as hn_mod

    monkeypatch.setattr(hn_mod, "run_investigator_step", _boom_on_step2)
    monkeypatch.setattr(hn_mod, "is_v70_codeagent_enabled", lambda *a, **kw: True)
    import srs_agent.agent.graph as graph_mod

    monkeypatch.setattr(graph_mod, "is_v70_codeagent_enabled", lambda *a, **kw: True)

    orch = SRSOrchestrator(rt)
    try:
        with pytest.raises(RuntimeError, match="402"):
            orch.run_turn(session_id=sess_id, question="排查 preSinr 异常", analysis_id="ana_402")
        tid = f"{sess_id}:ana_402"
        assert orch._ckpt_conn is not None
        ck_cnt = orch._ckpt_conn.execute("SELECT COUNT(*) FROM checkpoints WHERE thread_id = ?", (tid,)).fetchone()[0]
        wr_cnt = orch._ckpt_conn.execute("SELECT COUNT(*) FROM writes WHERE thread_id = ?", (tid,)).fetchone()[0]
        assert ck_cnt == 0 and wr_cnt == 0
    finally:
        orch.close()

    # Check raw SQLite file + WAL bytes for 0 B reasoning_content
    ckpt_path = rt.settings.checkpoint_sqlite_path
    for p in (ckpt_path, Path(f"{ckpt_path}-wal"), Path(f"{ckpt_path}-shm")):
        if p.exists():
            raw_bytes = p.read_bytes()
            assert b"LEAK_TEST_COT_402_CANARY" not in raw_bytes
            assert b"reasoning_content" not in raw_bytes


def test_bp4_hitl_resume_appends_user_clarification_boundary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When `request_clarification` resumes via Command(resume=...), executor appends a concise `role='user'` boundary."""
    rt, ds_id, mounts = _make_l1_runtime(tmp_path)
    sess_id = mounts[0].session_id
    import srs_agent.agent.harness_nodes as hn_mod

    monkeypatch.setattr(hn_mod, "interrupt", lambda payload: {"user_choice": "仅看 Arm A", "hitl_user_boundary": True})
    mem = SessionWorkingMemory(session_id=sess_id)
    state: dict[str, Any] = {
        "session_id": sess_id,
        "analysis_id": "ana_hitl",
        "question": "帮我看看性能",
        "mounts": [m.model_dump(mode="json") for m in mounts],
        "scope": ScopeFilter().model_dump(mode="json"),
        "working_memory": mem.model_dump(mode="json"),
        "assembled_context": {"target_dataset_ids": [ds_id]},
        "planner_decision": {
            "action": "EXECUTE_TOOLS",
            "pending_tool_calls": [
                {
                    "call_id": "tc_clar",
                    "name": "request_clarification",
                    "arguments": {"question": "确认 Arm?", "missing_slot": "arm", "options": ["仅看 Arm A"]},
                }
            ],
        },
        "investigator_messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "q"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [{"id": "tc_clar", "type": "function", "function": {"name": "request_clarification", "arguments": "{}"}}],
            },
        ],
    }
    out = v70_tool_executor_node(state, rt)
    msgs = out["investigator_messages"]
    assert msgs[-2]["role"] == "tool" and msgs[-2]["tool_call_id"] == "tc_clar"
    assert msgs[-1]["role"] == "user" and "仅看 Arm A" in msgs[-1]["content"]


# ===========================================================================
# 3. Breakpoint 5 — Redline B `lu == ""` Seal, Safeguards #1/#2 & SQL sample_size
# ===========================================================================


def test_bp5_redline_b_dimensionless_unit_seal_and_discrete_quantifier_safeguard() -> None:
    """When `lu == ''` (or 'raw'), reject strong physical/ratio units while allowing discrete count quantifiers."""
    for bad_unit in (
        "%", "pp", "百分点", "dB", "dBm", "ms", "us", "μs", "ns", "s",
        "Mbps", "Gbps", "kbps", "Ts", "RB", "PRB", "MHz", "kHz", "Hz", "m", "km",
    ):
        assert _unit_compatible_for_v3(bad_unit, "") is False, f"Failed to block {bad_unit} on lu=''"
        assert _unit_compatible_for_v3(bad_unit, "raw") is False, f"Failed to block {bad_unit} on lu='raw'"

    # Boundary Addition #2 Safeguard #1: generic discrete count quantifiers still allowed
    for ok_quant in ("个", "条", "行", "次", "用户", "小区", "组", "帧", "槽", "符号", "笔", "项"):
        assert _unit_compatible_for_v3(ok_quant, "") is True, f"Incorrectly blocked discrete quantifier {ok_quant}"

    # Bare number (tu == "") always allowed
    assert _unit_compatible_for_v3("", "") is True
    assert _unit_compatible_for_v3("", "dB") is True


def test_bp5_sql_derived_ratio_percent_auto_unit_safeguard() -> None:
    """Boundary Addition #2 Safeguard #2: SQL derived pct/percent/rate/ratio/share aliases auto-populate unit."""
    assert _infer_sql_column_unit("off_pct", 12.5) == "%"
    assert _infer_sql_column_unit("weak_percent", 0.45) == "ratio"
    assert _infer_sql_column_unit("weak_percent", 45.0) == "%"
    assert _infer_sql_column_unit("off_rate", 0.32) == "ratio"
    assert _infer_sql_column_unit("off_rate", 32.0) == "%"
    assert _infer_sql_column_unit("anomaly_ratio", 0.15) == "ratio"
    assert _infer_sql_column_unit("traffic_share", 0.60) == "ratio"
    assert _infer_sql_column_unit("traffic_share", 60.0) == "%"
    # Compatible with '%' in verifier!
    for alias, val in [("off_pct", 12.5), ("weak_percent", 45.0), ("off_rate", 0.32), ("traffic_share", 0.60)]:
        u = _infer_sql_column_unit(alias, val)
        assert _unit_compatible_for_v3("%", u) is True


def test_bp5_sql_sample_size_non_agg_none_and_physical_cardinality_blacklist(tmp_path: Path) -> None:
    """Non-aggregated SQL sets `sample_size = None`; aggregated SQL prefers AST COUNT(*) and blacklists physical counts."""
    # Non-aggregated point query -> ALWAYS None (never len(rows) = 1!)
    assert _extract_row_sample_size({"crnti": 40001, "preSinr": 4.0}, 1, is_aggregated=False) is None
    assert _extract_row_sample_size({"cnt": 5, "preSinr": 4.0}, 1, is_aggregated=False) is None

    # Physical cardinality columns MUST NEVER hijack sample_size
    bad_card_row = {
        "active_resource_cnt": 2,
        "n_ue": 4,
        "n_cells": 1,
        "switch_cnt": 3,
        "rb_cnt": 8,
        "prb_cnt": 8,
        "ue_cnt": 2,
        "cell_cnt": 1,
        "avg_pre": 12.5,
    }
    assert _extract_row_sample_size(bad_card_row, 1, is_aggregated=True) is None

    # AST COUNT(*) extraction ignores COUNT(DISTINCT ...) and COUNT(*) FILTER (...)
    sql_agg = (
        "SELECT logicCellId, COUNT(DISTINCT crnti) AS n_ue, COUNT(DISTINCT resourceId) AS active_resource_cnt, "
        "COUNT(*) FILTER (WHERE preSinr < 5) AS weak_cnt, COUNT(*) AS sample_total, AVG(preSinr) AS avg_pre "
        "FROM v_l1_srs_valid GROUP BY logicCellId"
    )
    assert extract_count_star_aliases_from_ast(sql_agg) == ["sample_total"]
    assert _extract_row_sample_size(
        {"n_ue": 4, "active_resource_cnt": 2, "weak_cnt": 3, "sample_total": 40, "avg_pre": 10.0},
        1,
        is_aggregated=True,
        count_star_aliases=["sample_total"],
    ) == 40

    # End-to-end via run_safe_sql_tool
    rt, ds_id, mounts = _make_l1_runtime(tmp_path)
    art_point = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        mounts=mounts,
        sql="SELECT crnti, preSinr FROM v_l1_srs_valid WHERE crnti = 40001 ORDER BY uwTime LIMIT 1",
        purpose="单点查询",
    )
    assert all(cm.sample_size is None for cm in art_point.claimable_metrics.values())

    art_agg = run_safe_sql_tool(
        rt,
        dataset_ids=[ds_id],
        mounts=mounts,
        sql=sql_agg,
        purpose="聚合样本量校验",
    )
    assert all(cm.sample_size == 40 for cm in art_agg.claimable_metrics.values())


# ===========================================================================
# 4. Breakpoint 6 — Critic Gate Regression Fix & No Duplicate Small-Sample Warnings
# ===========================================================================


def test_bp6_critic_gate_runs_with_artifacts_when_claim_registry_none_and_no_dup_small_sample() -> None:
    """Restores INV-3 cross-layer check when claim_registry is None/empty but artifacts exist;
    fast-skips when both are empty; stops duplicating small-sample warnings into critic_gate boundaries."""
    # Fast-skip when BOTH claim_registry and artifacts are empty
    assert _check_inv3_cross_layer_subset_consistency({"user_query": "如果只看弱场呢"}, [], {}, None) is None

    # Active when claim_registry is None/empty but artifacts exist!
    err = _check_inv3_cross_layer_subset_consistency(
        {"user_query": "如果只看弱场呢"},
        [
            {
                "tool_name": "run_sandbox_sql",
                "summary_dict": {
                    "sql": "WITH l1 AS (SELECT * FROM v_l1_srs_valid WHERE preSinr < 10) "
                    "SELECT AVG(se_byte_per_rb) FROM v_l2_537_valid"
                },
            }
        ],
        {"summary_points": ["频谱效率 25.76 vs 20.88"]},
        claim_registry=None,
    )
    assert err is not None

    # No duplicate "小样本提示" leaked into gate_outcome["warnings"] -> boundaries
    from srs_agent.agent.critic_gate import evaluate_critic_gate

    small_reg = {"c1": {"metric_path": "$.sql_rows[0].avg_pre", "value": 4.2, "sample_size": 3, "unit": "dB"}}
    gate_res = evaluate_critic_gate(
        {
            "question": "查看均值",
            "claim_registry": small_reg,
            "assembled_context": {"claim_registry": small_reg},
            "turn_artifacts": [],
            "conclusion_proposal": {
                "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
                "summary_points": ["ok"],
            },
        }
    )
    assert not any("小样本提示" in w for w in (gate_res.get("warnings") or []))
