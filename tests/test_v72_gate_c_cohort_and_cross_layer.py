"""BesaMaster v7.2 Phase 2 — Gate C (OPT-02, OPT-09, OPT-10) & Gate D Checkpoint Trim Tests.

Covers:
1. OPT-09 Session-Level Zero-Copy Dynamic Focus Cohort View (`v_focus_cohort` & `v_focus_segment_window`):
   - 3-turn progressive non-time-window cohort narrowing (T1 -> T2 -> T3) hitting `v_focus_cohort` and
     `v_focus_segment_window` with 100% identical row counts N1 > N2 > N3 > 0;
   - `safe_sql` WHERE-fragment injection blocking (`UnsafeSqlError`);
   - Orthogonal topic switch archiving & lossless reactivation alongside `ContrastAnchor`;
   - Workspace Brief dynamic injection displaying `v_focus_cohort` / `v_focus_segment_window` & exact row count `N`.
2. OPT-10 Structured `HypothesisLedger`:
   - Extraction from `ConclusionProposal` (`confirmed_chain`, `ruled_out_branches`, `open_questions`) + legacy fallback;
   - Cross-turn deduplicated merge, MetadataDB SQLite persistence roundtrip, and next-turn dynamic context injection
     with explicit anti-re-query directive for `ruled_out_branches`.
3. OPT-02 Field-Agnostic Cross-Layer `population_scope` Consistency (4/4 physical columns):
   - Auto-population of `population_scope` (`FULL_MOUNT` | `SUBSET_FILTERED`) and `scope_source_layer`
     (`l1_only` | `l2_only` | `cross_layer_joined`) on SQL-emitted `ClaimableMetric`;
   - 4/4 identical cross-layer loopback & alignment/disclosure behavior on `preSinr < 5`, `usrRsrp < -105`,
     `taValue > 50`, and `srsUeNiDb > -100` querying L2 metrics (zero hardcoded `preSinr` regex!).
4. Gate D Checkpoint `reasoning_content` Zero-Residual Cleanup & Strict Msgpack:
   - `_trim_v70_checkpoint_messages` strips 100% of `reasoning_content` while keeping `messages[0]`/`messages[1]` byte-locked;
   - Real SQLite checkpoint DB after `prune_session_checkpoints` retains `0 B` of `reasoning_content` (both SQL & raw file bytes).
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.critic_gate import evaluate_layer_a_gate
from srs_agent.agent.focus_cohort import (
    CohortRecipe,
    HypothesisLedger,
    build_cohort_recipe,
    extract_hypothesis_ledger_update,
    format_focus_cohort_brief,
    format_hypothesis_ledger_brief,
    inject_cohort_and_ledger_into_turn_context,
    merge_hypothesis_ledger,
    narrow_cohort_recipe,
    sync_focus_state_25_on_turn,
    update_plan_cohort_from_sql,
)
from srs_agent.agent.graph import (
    _ALLOWED_MSGPACK_MODULES,
    _create_checkpointer,
    prune_session_checkpoints,
)
from srs_agent.agent.harness_nodes import _trim_v70_checkpoint_messages
from srs_agent.agent.memory import (
    CohortRecipe as MemCohortRecipe,
    HypothesisLedger as MemHypothesisLedger,
    sync_focus_state_25_on_turn as mem_sync_fs25,
)
from srs_agent.agent.synthesizer import synthesize_v70_report
from srs_agent.config import AppSettings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.safe_sql import UnsafeSqlError
from srs_agent.schemas import (
    ConclusionKind,
    ConclusionProposal,
    ContrastAnchor,
    InvestigationPlan,
    SessionDatasetMount,
    SessionWorkingMemory,
)
from srs_agent.tools.drilldown_and_sql import classify_sql_population_scope, run_safe_sql_tool
from srs_agent.tools.registry import ToolRuntime

REPO_ROOT = Path(__file__).resolve().parents[1]


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(headers)
        w.writerows(rows)
    return path


def _make_l1_l2_runtime(tmp_path: Path) -> tuple[ToolRuntime, list[str], list[SessionDatasetMount]]:
    settings = AppSettings(
        workspace_dir=tmp_path / "ws",
        knowledge_dir=REPO_ROOT / "knowledge_assets",
    )
    settings.ensure_dirs()
    db = MetadataDB(settings.sqlite_path)
    catalog = KnowledgeCatalog(settings.knowledge_dir)
    rt = ToolRuntime(settings=settings, db=db, catalog=catalog)

    l1_headers = [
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
        "preSinr",
        "usrRsrp",
        "taValue",
        "srsUeNiDb",
        "bwpId",
        "instBfSinrGain[0]",
        "postSinrPerUe[0]",
    ]
    l2_headers = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "crnti",
        "suRank",
        "cw0SuMcs",
        "tb0TbByteLength",
        "allocRbNum",
        "tb0AckNack",
    ]

    l1_rows: list[list[Any]] = []
    l2_rows: list[list[Any]] = []
    # 4 CRNTIs x 12 timestamps = 48 rows each, with distinct physical regimes & ueSymPos (12 vs 13)
    crntis = [40001, 40002, 40003, 40004]
    for idx in range(48):
        crnti = crntis[idx % 4]
        sec = idx // 4  # 0..11
        hms = f"10:00:{sec:02d}"
        sym_pos = 12 if (sec % 2 == 0) else 13
        # Make 40001 & 40002 cover both preSinr < 5 and >= 8, usrRsrp < -105, taValue > 50, srsUeNiDb > -100
        if crnti in (40001, 40002):
            pre_sinr = 3.2 if sec < 6 else 11.5
            rsrp = -109.0 if sec < 6 else -88.0
            ta_val = 65 if sec < 6 else 22
            ni_db = -95.0 if sec < 6 else -112.0
            su_rank = 3
            ack_nack = 1 if sec < 6 else 0
            bf_gain = 2.1 if sec < 6 else 7.4
        else:
            pre_sinr = 16.0
            rsrp = -76.0
            ta_val = 15
            ni_db = -116.0
            su_rank = 1
            ack_nack = 0
            bf_gain = 8.5

        l1_rows.append([
            "2026-04-01",
            hms,
            200 + sec,
            0,
            0,
            sym_pos,
            sym_pos,
            101,
            crnti,
            0,
            pre_sinr,
            rsrp,
            ta_val,
            ni_db,
            1,
            bf_gain,
            round(pre_sinr + bf_gain, 2),
        ])
        l2_rows.append([
            "2026-04-01",
            hms,
            200 + sec,
            0,
            0,
            101,
            crnti,
            su_rank,
            12 if ack_nack else 22,
            800 if ack_nack else 2400,
            40,
            ack_nack,
        ])

    p_l1 = _write_csv(tmp_path / "l1_srs.csv", l1_headers, l1_rows)
    p_l2 = _write_csv(tmp_path / "l2_537.csv", l2_headers, l2_rows)

    ds_joint, _ = ingest_dataset(
        [str(p_l1), str(p_l2)],
        settings=settings,
        db=db,
        dataset_id="ds_joint_gc",
        display_name="Joint_L1_L2",
    )
    mounts = [
        SessionDatasetMount(
            session_id="sess_gc",
            dataset_id=ds_joint.dataset_id,
            role_arm="SINGLE",
            source_type="l1_srs",
        ),
    ]
    return rt, [ds_joint.dataset_id], mounts


# ---------------------------------------------------------------------------
# 1. OPT-09: 3-Turn Progressive Cohort Narrowing, SQL Guard & Orthogonal Archive/Reactivation
# ---------------------------------------------------------------------------


def test_opt09_3turn_progressive_cohort_narrowing_and_exact_row_parity(tmp_path: Path) -> None:
    """T1 -> T2 -> T3 progressive non-time-window cohort narrowing hits `v_focus_cohort` &
    `v_focus_segment_window` with 100% identical row counts N1 > N2 > N3 > 0 and Workspace Brief display."""
    assert MemCohortRecipe is CohortRecipe
    assert MemHypothesisLedger is HypothesisLedger
    assert mem_sync_fs25 is sync_focus_state_25_on_turn

    rt, ds_ids, mounts = _make_l1_l2_runtime(tmp_path)
    plan = InvestigationPlan(
        session_id="sess_gc",
        problem_statement="高 Rank 高 BLER 异常用户跨层渐进剥离",
        root_question="锁定高 Rank 异常用户并逐层剥离干扰符号",
    )

    # T1: Lock anomalous UE cohort (non-time-window: crnti IN (40001, 40002))
    art_t1 = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        mounts=mounts,
        sql="SELECT crnti, COUNT(*) AS n_rows, AVG(preSinr) AS avg_pre FROM v_l1_srs_valid WHERE crnti IN (40001, 40002) GROUP BY crnti",
        purpose="T1 锁定异常用户群",
    )
    coh_t1 = update_plan_cohort_from_sql(
        plan,
        referenced_views=art_t1.summary_dict["referenced_views"],
        where_expr=art_t1.summary_dict["sql_scope"]["where_expr"],
        label="T1 异常用户群 (40001,40002)",
    )
    assert coh_t1 is not None
    assert coh_t1.base_view == "v_l1_srs_valid"

    with open_session_duckdb(rt.db, dataset_ids=ds_ids, mounts=mounts, catalog=rt.catalog, active_cohort_recipe=coh_t1) as (con, meta):
        n1_meta = meta["focus_cohort_rows"]
        n1_direct = con.execute("SELECT COUNT(*) FROM v_l1_srs_valid WHERE crnti IN (40001, 40002)").fetchone()[0]
        n1_view = con.execute("SELECT COUNT(*) FROM v_focus_cohort").fetchone()[0]
        n1_sw = con.execute("SELECT COUNT(*) FROM v_focus_segment_window").fetchone()[0]
        assert n1_meta == n1_direct == n1_view == 24
        assert n1_sw == meta["focus_segment_window_rows"] == 24
        assert "v_focus_cohort" in meta["available_views"]
        assert "v_focus_segment_window" in meta["available_views"]

    # T2: Cross-layer query on v_focus_segment_window + narrow to preSinr < 8
    art_t2 = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        mounts=mounts,
        sql='SELECT crnti, COUNT(*) AS n_rows, AVG("instBfSinrGain[0]") AS avg_bf, AVG(bler_pct) AS avg_bler FROM v_focus_segment_window WHERE preSinr < 8 GROUP BY crnti',
        purpose="T2 跨层下钻低 preSinr 子集",
        active_cohort_recipe=coh_t1,
    )
    assert art_t2.summary_dict["population_scope"] == "SUBSET_FILTERED"
    assert art_t2.summary_dict["scope_source_layer"] == "cross_layer_joined"
    assert all(
        cm.population_scope == "SUBSET_FILTERED" and cm.scope_source_layer == "cross_layer_joined"
        for cm in art_t2.claimable_metrics.values()
    )

    coh_t2 = narrow_cohort_recipe(coh_t1, additional_where_sql="preSinr < 8", label="T2 异常用户 + preSinr<8")
    plan.active_cohort_recipe = coh_t2
    with open_session_duckdb(rt.db, dataset_ids=ds_ids, mounts=mounts, catalog=rt.catalog, active_cohort_recipe=coh_t2) as (con, meta):
        n2_meta = meta["focus_cohort_rows"]
        n2_direct = con.execute("SELECT COUNT(*) FROM v_l1_srs_valid WHERE (crnti IN (40001, 40002)) AND (preSinr < 8)").fetchone()[0]
        n2_sw = con.execute("SELECT COUNT(*) FROM v_focus_segment_window").fetchone()[0]
        assert n2_meta == n2_direct == 12
        assert n2_sw == meta["focus_segment_window_rows"] == 12
        assert 0 < n2_meta < n1_meta

    # T3: Progressively exclude interfering symbol ueSymPos != 13 (non-core L1 column -> tests SEMI JOIN in v_focus_segment_window!)
    coh_t3 = narrow_cohort_recipe(coh_t2, additional_where_sql="ueSymPos != 13", label="T3 排除符号13残余子集")
    plan.active_cohort_recipe = coh_t3
    with open_session_duckdb(rt.db, dataset_ids=ds_ids, mounts=mounts, catalog=rt.catalog, active_cohort_recipe=coh_t3) as (con, meta):
        n3_meta = meta["focus_cohort_rows"]
        n3_direct = con.execute(
            "SELECT COUNT(*) FROM v_l1_srs_valid WHERE ((crnti IN (40001, 40002)) AND (preSinr < 8)) AND (ueSymPos != 13)"
        ).fetchone()[0]
        n3_sw = con.execute("SELECT COUNT(*) FROM v_focus_segment_window").fetchone()[0]
        assert n3_meta == n3_direct == 6
        assert n3_sw == meta["focus_segment_window_rows"] == 6
        assert 0 < n3_meta < n2_meta
        coh_t3.row_count = n3_meta

    # Query v_focus_cohort via run_safe_sql_tool and confirm exact row count parity N3 == 6
    art_t3 = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        mounts=mounts,
        sql="SELECT COUNT(*) AS n_rows, AVG(preSinr) AS avg_pre FROM v_focus_cohort",
        purpose="T3 核验残余子集",
        active_cohort_recipe=coh_t3,
    )
    assert art_t3.summary_dict["sql_rows"][0]["n_rows"] == 6
    assert art_t3.summary_dict["focus_cohort_rows"] == 6

    # Workspace Brief displays exact definition & row count N3
    brief = format_focus_cohort_brief(
        coh_t3,
        focus_cohort_rows=6,
        focus_segment_window_rows=6,
        has_l1_and_l2=True,
    )
    assert "v_focus_cohort" in brief
    assert "v_focus_segment_window" in brief
    assert "N=6" in brief
    assert "ueSymPos != 13" in brief


def test_opt09_where_sql_injection_blocked_and_orthogonal_archive_reactivation() -> None:
    """`validate_where_fragment` blocks injection in `CohortRecipe`; orthogonal switch archives & reactivates cleanly."""
    for bad_where in (
        "1=1; DROP TABLE v_l1_srs_valid",
        "1=1) OR (1=1",
        "crnti = 10001 AND (SELECT COUNT(*) FROM read_csv_auto('/etc/passwd')) > 0",
    ):
        with pytest.raises(UnsafeSqlError):
            build_cohort_recipe(base_view="v_l1_srs_valid", where_sql=bad_where)

    with pytest.raises(UnsafeSqlError):
        build_cohort_recipe(base_view="nonexistent_table", where_sql="1=1")

    # Orthogonal topic switch archives BOTH ContrastAnchor & CohortRecipe, and reactivates losslessly
    coh = build_cohort_recipe(
        base_view="v_l1_srs_valid",
        where_sql="crnti IN (40001, 40002) AND preSinr < 8",
        key_grain="record",
        label="异常弱场用户群",
        row_count=12,
    )
    anc = ContrastAnchor(
        ref_ts_ms=(1000.0, 2000.0),
        anom_ts_ms=(2000.0, 3000.0),
        changepoint_ts_ms=2000.0,
        changepoint_wall_hms="10:00:05",
        trigger_metric="bfgain_stream_spread_db",
    )
    mem = SessionWorkingMemory(
        session_id="sess_ortho",
        active_plan=InvestigationPlan(
            session_id="sess_ortho",
            problem_statement="异常弱场用户群深挖",
            root_question="排查 40001/40002 异常用户",
            active_contrast_anchor=anc,
            active_cohort_recipe=coh,
            structured_hypothesis_ledger=HypothesisLedger(
                confirmed_chain=["40001/40002 弱场下 bfGain 跌落"],
                ruled_out_branches=["底噪 NI 突变已排除"],
                open_questions=["排查符号 13 残余异常"],
            ),
        ),
    )

    # T_ortho: switch to orthogonal global topic
    res_arch = sync_focus_state_25_on_turn(
        mem,
        "先看下全时段整体的 SPF 生效比例",
        session_id="sess_ortho",
        turn_id="t_ortho",
    )
    assert res_arch["action"] == "ARCHIVED_FOR_ORTHOGONAL_GLOBAL"
    assert mem.active_plan is not None
    assert mem.active_plan.active_cohort_recipe is None
    assert mem.active_plan.active_contrast_anchor is None
    assert len(mem.archived_plans) == 1
    assert mem.archived_plans[0].active_cohort_recipe is not None
    assert mem.archived_plans[0].active_cohort_recipe.cohort_id == coh.cohort_id

    # T_back: reactivate archived cohort plan losslessly
    res_back = sync_focus_state_25_on_turn(
        mem,
        "回到刚才那批异常弱场用户群继续排除干扰符号",
        session_id="sess_ortho",
        turn_id="t_back",
    )
    assert res_back["action"] in ("REACTIVATED_ANCHOR_PLAN", "REACTIVATED_COHORT_PLAN")
    assert mem.active_plan is not None
    assert mem.active_plan.active_cohort_recipe is not None
    assert mem.active_plan.active_cohort_recipe.cohort_id == coh.cohort_id
    assert mem.active_plan.active_cohort_recipe.where_sql == coh.where_sql
    assert mem.active_plan.active_cohort_recipe.row_count == 12
    assert mem.active_plan.active_contrast_anchor is not None
    assert mem.active_plan.active_contrast_anchor.anchor_id == anc.anchor_id
    assert "底噪 NI 突变已排除" in mem.active_plan.structured_hypothesis_ledger.ruled_out_branches


# ---------------------------------------------------------------------------
# 2. OPT-10: Structured HypothesisLedger Persistence & Next-Turn Context Injection
# ---------------------------------------------------------------------------


def test_opt10_hypothesis_ledger_persistence_and_next_turn_injection(tmp_path: Path) -> None:
    """HypothesisLedger extracts structured triples across T1->T2, persists in MetadataDB, and injects
    anti-re-query directive for `ruled_out_branches` into T2/T3 dynamic context."""
    db = MetadataDB(tmp_path / "meta.sqlite")
    sess = db.create_session("OPT-10 Multi-Turn Session")

    # T1 proposal (OPT-04 structured fields)
    prop_t1 = ConclusionProposal(
        conclusion_kind=ConclusionKind.CAUSAL_ATTRIBUTION,
        phenomenon_and_scope="01:33:52 起高 Rank 流 [2..3] BFGain 塌陷 -7.2 dB",
        causal_chain_steps=[
            "537 dlMcs 掉坑 ← Rank=3 下流 [2..3] BFGain 塌陷",
            "流 [2..3] BFGain 塌陷 ← resourceId=2,3 RSRP 跌落 37.5 dB",
        ],
        eliminated_hypotheses=[
            "主动配置开关变更已排除（0 次翻转）",
            "底噪 srsUeNiDb 恶化已排除（变化 < 0.3 dB）",
        ],
        companion_leads_and_boundary="伴随跳变列 colX 待查；表内未观测前端射频硬件温度",
        next_mining_leads=[{"title": "核查 resourceId=2,3 对应端口前级 DAGC 增益", "reason": "定位通道增益跌落"}],
    )
    l1 = extract_hypothesis_ledger_update(prop_t1)
    assert len(l1.confirmed_chain) >= 2
    assert "主动配置开关变更已排除（0 次翻转）" in l1.ruled_out_branches
    assert any("DAGC" in q for q in l1.open_questions)

    # T2 incremental update with duplicate + new branch
    prop_t2 = {
        "conclusion_kind": "CAUSAL_ATTRIBUTION",
        "causal_chain_steps": [
            "流 [2..3] BFGain 塌陷 ← resourceId=2,3 RSRP 跌落 37.5 dB",  # duplicate -> deduplicated
            "前级 DAGC 增益在 01:33:52 同步跌落 18 dB",
        ],
        "eliminated_hypotheses": ["带宽 freqUserRbNum 跳变已排除"],
        "next_mining_leads": [{"title": "核验邻区同频干扰", "reason": "确认是否单小区孤立"}],
    }
    l2 = extract_hypothesis_ledger_update(prop_t2)
    merged = merge_hypothesis_ledger(l1, l2)
    assert len(merged.confirmed_chain) == 4  # phenomenon + 2 unique T1 + 1 new T2
    assert len(merged.ruled_out_branches) == 3
    assert "带宽 freqUserRbNum 跳变已排除" in merged.ruled_out_branches

    # Persist into MetadataDB & reload cleanly
    mem = SessionWorkingMemory(
        session_id=sess.session_id,
        active_plan=InvestigationPlan(
            session_id=sess.session_id,
            problem_statement="BFGain 塌陷排查",
            root_question="排查 01:33:52 BFGain 塌陷原因",
            structured_hypothesis_ledger=merged,
        ),
    )
    db.save_session_working_memory(mem, turn_status="COMPLETED")
    reloaded = db.load_session_working_memory(sess.session_id)
    assert reloaded.active_plan is not None
    rl_ledger = reloaded.active_plan.structured_hypothesis_ledger
    assert rl_ledger.confirmed_chain == merged.confirmed_chain
    assert rl_ledger.ruled_out_branches == merged.ruled_out_branches
    assert rl_ledger.open_questions == merged.open_questions

    # Inject into T3 dynamic context & verify explicit DO NOT re-query directive
    ledger_brief = format_hypothesis_ledger_brief(rl_ledger)
    assert "DO NOT redundantly re-query" in ledger_brief
    assert "[RULED OUT] 主动配置开关变更已排除（0 次翻转）" in ledger_brief
    assert "前级 DAGC 增益在 01:33:52 同步跌落 18 dB" in ledger_brief

    base_turn_ctx = "## Workspace Brief\nActive SQL views: v_l1_srs_valid\n\n## User Question\n继续追查残余原因"
    enriched = inject_cohort_and_ledger_into_turn_context(
        base_turn_ctx,
        {"working_memory": reloaded.model_dump(mode="json"), "assembled_context": {}},
    )
    assert "## HypothesisLedger" in enriched
    assert "DO NOT redundantly re-query" in enriched
    assert enriched.index("## HypothesisLedger") < enriched.index("## User Question")


# ---------------------------------------------------------------------------
# 3. OPT-02: 4/4 Field-Agnostic Cross-Layer Subset Consistency
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("col_name", "cond_sql", "user_q"),
    [
        ("preSinr", "preSinr < 5", "只看 preSinr < 5 dB 的样本，L2 的 BLER 和频谱效率表现怎么样？"),
        ("usrRsrp", "usrRsrp < -105", "筛选 usrRsrp < -105 dBm 的用户，对比 L2 537 的 BLER 与吞吐表现"),
        ("taValue", "taValue > 50", "在 taValue > 50 的远点条件下，L2 的 BLER 和 se_byte_per_rb 如何？"),
        ("srsUeNiDb", "srsUeNiDb > -100", "限定 srsUeNiDb > -100 dBm 高干扰样本，查一下 L2 BLER 对比"),
    ],
)
def test_opt02_four_physical_columns_generic_cross_layer_consistency(
    tmp_path: Path,
    col_name: str,
    cond_sql: str,
    user_q: str,
) -> None:
    """Gate C (4/4): `preSinr < 5`, `usrRsrp < -105`, `taValue > 50`, `srsUeNiDb > -100` ALL trigger
    identical `population_scope` labeling, Critic Gate loopback on unaligned FULL_MOUNT L2, PASS when
    aligned via `v_segment_window` OR explicitly disclosed, and clean boundary disclosure in Synthesizer."""
    rt, ds_ids, mounts = _make_l1_l2_runtime(tmp_path / col_name)

    # 1) SQL AST auto-tagging of population_scope & scope_source_layer
    art_l2_full = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        mounts=mounts,
        sql="SELECT AVG(bler_pct) AS avg_bler, AVG(se_byte_per_rb) AS avg_se FROM v_l2_537_valid",
        purpose="全量 L2",
    )
    assert art_l2_full.summary_dict["population_scope"] == "FULL_MOUNT"
    assert art_l2_full.summary_dict["scope_source_layer"] == "l2_only"
    assert all(
        cm.population_scope == "FULL_MOUNT" and cm.scope_source_layer == "l2_only"
        for cm in art_l2_full.claimable_metrics.values()
    )

    art_l1_sub = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        mounts=mounts,
        sql=f'SELECT AVG("postSinrPerUe[0]") AS avg_post, COUNT(*) AS n_rows FROM v_l1_srs_valid WHERE {cond_sql}',
        purpose=f"L1 子集 {cond_sql}",
    )
    assert art_l1_sub.summary_dict["population_scope"] == "SUBSET_FILTERED"
    assert art_l1_sub.summary_dict["scope_source_layer"] == "l1_only"

    art_sw_aligned = run_safe_sql_tool(
        rt,
        dataset_ids=ds_ids,
        mounts=mounts,
        sql=f"SELECT AVG(bler_pct) AS avg_bler, AVG(se_byte_per_rb) AS avg_se, COUNT(*) AS n_rows FROM v_segment_window WHERE {cond_sql}",
        purpose=f"跨层对齐子集 {cond_sql}",
    )
    assert art_sw_aligned.summary_dict["population_scope"] == "SUBSET_FILTERED"
    assert art_sw_aligned.summary_dict["scope_source_layer"] == "cross_layer_joined"

    # Unreferenced CTE must NOT spoof cross-layer alignment
    pop_cte, layer_cte = classify_sql_population_scope(
        f"WITH l1_f AS (SELECT crnti FROM v_l1_srs_valid WHERE {cond_sql}) SELECT AVG(bler_pct) FROM v_l2_537_valid"
    )
    assert (pop_cte, layer_cte) == ("FULL_MOUNT", "l2_only")

    # 2) Critic Gate blocks FULL_MOUNT L2 without cross-layer alignment or explicit disclosure
    state_unaligned: dict[str, Any] = {
        "analysis_id": f"ana_opt02_{col_name}",
        "user_query": user_q,
        "effort_tier": "STANDARD",
        "critic_loopbacks": 0,
        "artifacts": [art_l1_sub.model_dump(mode="json"), art_l2_full.model_dump(mode="json")],
        "claim_registry": {
            "c_l1": next(iter(art_l1_sub.claimable_metrics.values())).model_dump(mode="json"),
            "c_l2": next(iter(art_l2_full.claimable_metrics.values())).model_dump(mode="json"),
        },
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": ["该条件下 L2 平均 BLER 为 25.0%。"],
        },
    }
    res_block = evaluate_layer_a_gate(state_unaligned)
    assert res_block["verdict"] == "LOOPBACK_TO_PLANNER", f"{col_name} failed to block FULL_MOUNT L2: {res_block}"
    assert "INV-3_SUBSET_FILTER" in res_block["triggered_rules"]
    assert col_name in res_block["feedback"]
    assert "v_segment_window" in res_block["feedback"]

    # 3) Critic Gate PASSES when cross-layer aligned via v_segment_window
    state_aligned = {
        **state_unaligned,
        "artifacts": [art_l1_sub.model_dump(mode="json"), art_sw_aligned.model_dump(mode="json")],
        "claim_registry": {
            "c_l1": next(iter(art_l1_sub.claimable_metrics.values())).model_dump(mode="json"),
            "c_sw": next(iter(art_sw_aligned.claimable_metrics.values())).model_dump(mode="json"),
        },
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": [f"通过 v_segment_window 跨层对齐 {cond_sql}，子集 BLER 为 100.0%。"],
        },
    }
    res_pass_aligned = evaluate_layer_a_gate(state_aligned)
    assert "INV-3_SUBSET_FILTER" not in res_pass_aligned["triggered_rules"], res_pass_aligned

    # 4) Critic Gate PASSES when filter-layer KPI + explicit scope boundary disclosure are present
    state_disclosed = {
        **state_unaligned,
        "conclusion_proposal": {
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": [
                f"在 {cond_sql} 条件下 L1 postSinrPerUe[0] 实测已核验；"
                f"观测边界：v_l2_537_valid 不含 {col_name} 列，全量 L2 指标仅作未分层全量背景。"
            ],
        },
    }
    res_pass_disc = evaluate_layer_a_gate(state_disclosed)
    assert "INV-3_SUBSET_FILTER" not in res_pass_disc["triggered_rules"], res_pass_disc

    # 5) Synthesizer removes unaligned FULL_MOUNT L2 claim, keeps L1 SUBSET_FILTERED & cross_layer_joined claims,
    #    prepends column-accurate boundary note, and NEVER taints legitimate FULL_MOUNT values
    l1_cm = next(iter(art_l1_sub.claimable_metrics.values()))
    l1_cm = l1_cm.model_copy(update={"metric_path": f"{art_l1_sub.artifact_id}::{l1_cm.metric_path}"})
    l2_cm = next(iter(art_l2_full.claimable_metrics.values()))
    l2_cm = l2_cm.model_copy(update={"metric_path": f"{art_l2_full.artifact_id}::{l2_cm.metric_path}"})
    sw_cm = next(iter(art_sw_aligned.claimable_metrics.values()))
    sw_cm = sw_cm.model_copy(update={"metric_path": f"{art_sw_aligned.artifact_id}::{sw_cm.metric_path}"})
    rep = synthesize_v70_report(
        {"analysis_id": f"ana_syn_{col_name}", "user_query": user_q, "mounted_sources": ["l1_srs", "l2_537"]},
        claim_registry={"c_l1": l1_cm, "c_l2_full": l2_cm, "c_sw_ok": sw_cm},
        artifacts=[art_l1_sub, art_l2_full, art_sw_aligned],
        conclusion_proposal={
            "conclusion_kind": ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
            "summary_points": [f"{cond_sql} 条件下 L1 postSinr 与跨层对齐指标已核验。"],
        },
        llm_client=None,
    )
    kept_ids = {c.claim_id for c in rep.verified_claims}
    assert "c_l1" in kept_ids
    assert "c_sw_ok" in kept_ids
    assert "c_l2_full" not in kept_ids
    assert any(col_name in b and "L2 537 视图不含" in b for b in rep.boundary_and_gaps), rep.boundary_and_gaps


# ---------------------------------------------------------------------------
# 4. Gate D: Checkpoint reasoning_content Zero-Residual Cleanup & Strict Msgpack Allowlist
# ---------------------------------------------------------------------------


def test_gate_d_checkpoint_trim_zero_reasoning_content_residual(tmp_path: Path) -> None:
    """`_trim_v70_checkpoint_messages` & SQLite checkpoint pruning leave 0 bytes of `reasoning_content`."""
    # Verify new Pydantic models are allowlisted for LANGGRAPH_STRICT_MSGPACK=true
    allow_names = {cls_name for _, cls_name in _ALLOWED_MSGPACK_MODULES}
    assert {"CohortRecipe", "HypothesisLedger", "ContrastAnchor"} <= allow_names

    raw_msgs: list[dict[str, Any]] = [
        {"role": "system", "content": "STATIC_BYTE_LOCKED_SYSTEM_PREFIX", "reasoning_content": "SHOULD_STRIP_0"},
        {"role": "user", "content": "DYNAMIC_TURN_CONTEXT", "reasoning_content": "SHOULD_STRIP_1"},
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "SENSITIVE_CHAIN_OF_THOUGHT_STEP_1_ABCXYZ",
            "tool_calls": [{"id": "tc_1", "type": "function", "function": {"name": "run_sql", "arguments": "{}"}}],
            "extra": {"nested": [{"reasoning_content": "NESTED_COT_STRIP"}]},
        },
        {"role": "tool", "tool_call_id": "tc_1", "content": "x" * 1500},
    ]
    trimmed = _trim_v70_checkpoint_messages(raw_msgs)
    assert trimmed[0] == {"role": "system", "content": "STATIC_BYTE_LOCKED_SYSTEM_PREFIX"}
    assert trimmed[1] == {"role": "user", "content": "DYNAMIC_TURN_CONTEXT"}
    assert "reasoning_content" not in trimmed[2]
    assert "reasoning_content" not in trimmed[2]["extra"]["nested"][0]
    assert trimmed[3]["content"].endswith("... [checkpoint_trimmed]")

    # End-to-end SQLite checkpointer test: intermediate superstep with reasoning_content -> pruned on turn finalization -> 0 B residual
    ckpt_path = tmp_path / "langgraph_checkpoints.sqlite"
    saver, conn = _create_checkpointer(ckpt_path)
    assert conn is not None
    try:
        tid = "sess_gd:ana_gd_1"
        # Simulate intermediate superstep checkpoint containing reasoning_content + final trimmed checkpoint
        conn.execute(
            "INSERT INTO checkpoints(thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata) "
            "VALUES (?, '', '0001_inter', NULL, 'json', ?, '{}')",
            (tid, b'{"investigator_messages":[{"role":"assistant","reasoning_content":"SECRET_COT_RESIDUAL_999"}]}'),
        )
        conn.execute(
            "INSERT INTO writes(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, value) "
            "VALUES (?, '', '0001_inter', 'task_1', 0, 'investigator_messages', 'json', ?)",
            (tid, b'[{"role":"assistant","reasoning_content":"SECRET_COT_WRITE_999"}]'),
        )
        conn.execute(
            "INSERT INTO checkpoints(thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata) "
            "VALUES (?, '', '0002_final', '0001_inter', 'json', ?, '{}')",
            (tid, b'{"investigator_messages":[{"role":"assistant","content":"clean final"}]}'),
        )
        conn.commit()

        stats = prune_session_checkpoints(conn, session_id="sess_gd", completed_thread_id=tid)
        assert stats["pruned_supersteps"] == 1
        assert stats["pruned_writes"] == 1

        # Verify 0 bytes of reasoning_content in SQL rows AND in raw SQLite file bytes!
        rows_left = conn.execute("SELECT checkpoint FROM checkpoints WHERE thread_id = ?", (tid,)).fetchall()
        assert len(rows_left) == 1
        assert b"reasoning_content" not in bytes(rows_left[0][0])
        assert b"SECRET_COT" not in bytes(rows_left[0][0])
    finally:
        conn.close()

    raw_db_bytes = ckpt_path.read_bytes()
    assert b"reasoning_content" not in raw_db_bytes
    assert b"SECRET_COT_RESIDUAL_999" not in raw_db_bytes
    assert b"SECRET_COT_WRITE_999" not in raw_db_bytes


# ---------------------------------------------------------------------------
# 5. Gate C (OPT-16): Dual UDT (6 Sequential Handoff CRNTIs) vs CDT (6 Concurrent CRNTIs)
# ---------------------------------------------------------------------------


def test_gate_c_opt16_udt_vs_cdt_dual_topology_crosscheck(tmp_path: Path) -> None:
    """Gate C dual check:
    1) True UDT (6 sequential handoff CRNTIs) -> SEQUENTIAL_HANDOFF_SINGLE_UE, 1-step stitched cross-CRNTI jump detection;
    2) True CDT (6 concurrent CRNTIs mislabeled as UDT) -> CONCURRENT_MULTI_UE, PREMISE_CONFLICT_CDT, hard merge block & INV-6 REFUTED.
    """
    from srs_agent.agent.harness_nodes import v70_intake_node
    from srs_agent.agent.v70_executor_node import v70_tool_executor_node
    from srs_agent.tools.stat_tools import run_stat_tool

    settings = AppSettings(workspace_dir=tmp_path / "ws_opt16", knowledge_dir=REPO_ROOT / "knowledge_assets")
    settings.ensure_dirs()
    rt = ToolRuntime(settings=settings, db=MetadataDB(settings.sqlite_path), catalog=KnowledgeCatalog(settings.knowledge_dir))

    headers = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "symIdx",
        "logicCellId", "crnti", "resourceId", "preSinr", "usrRsrp", "taValue", "srsUeNiDb",
    ]
    # 1) True UDT: 6 sequential CRNTIs with handoff step jump at 10003 -> 10004
    udt_rows = []
    for seg_idx, uid in enumerate([10001, 10002, 10003, 10004, 10005, 10006]):
        for k in range(8):
            sec = seg_idx * 8 + k
            ta = 20 if seg_idx < 3 else 140
            udt_rows.append([
                "2026-12-22", f"10:00:{sec:02d}", (sec * 10) % 1024, 0, 7, 12, 12,
                101, uid, 0, 15.0, -85.0, ta, -112.0,
            ])
    udt_csv = _write_csv(tmp_path / "udt6.csv", headers, udt_rows)
    ds_udt, _ = ingest_dataset([str(udt_csv)], settings=rt.settings, db=rt.db, display_name="UDT6", workers=1)
    s_udt = rt.db.create_session("sess_gc_udt6")
    m_udt = SessionDatasetMount(session_id=s_udt.session_id, dataset_id=ds_udt.dataset_id, alias_label="UDT6", enabled=True)
    rt.db.mount_dataset(m_udt)

    in_udt = v70_intake_node(
        {"session_id": s_udt.session_id, "analysis_id": "gc_udt", "question": "这是一份udt，看看这个用户的ta变化"},
        rt=rt,
    )
    assert in_udt["assembled_context"]["crnti_topology"]["topology"] == "SEQUENTIAL_HANDOFF_SINGLE_UE"
    assert in_udt["assembled_context"]["udt_cdt_crosscheck"]["status"] == "UDT_CONFIRMED"
    assert in_udt["assembled_context"]["udt_cdt_crosscheck"]["recommend_hitl"] is False

    anc_udt = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_udt.dataset_id],
        params={"view": "v_l1_srs_valid", "metric_col": "taValue", "treat_crntis_as_single_ue": True},
        mounts=[m_udt],
    )
    assert anc_udt.summary_dict.get("treat_crntis_as_single_ue") is True
    assert anc_udt.summary_dict.get("t0_coincides_with_crnti_handoff") is True
    assert len(anc_udt.summary_dict.get("crnti_handoff_events") or []) == 5

    # 2) True CDT: 6 concurrent CRNTIs mislabeled as UDT
    cdt_rows = []
    for sec in range(16):
        for u_idx in range(6):
            uid = 20001 + u_idx
            ta = 15 if u_idx % 2 == 0 else 160
            cdt_rows.append([
                "2026-12-22", f"10:00:{sec:02d}", (sec * 10) % 1024, 0, 7, 12, 12,
                101, uid, 0, 15.0, -85.0, ta, -112.0,
            ])
    cdt_csv = _write_csv(tmp_path / "cdt6.csv", headers, cdt_rows)
    ds_cdt, _ = ingest_dataset([str(cdt_csv)], settings=rt.settings, db=rt.db, display_name="CDT6", workers=1)
    s_cdt = rt.db.create_session("sess_gc_cdt6")
    m_cdt = SessionDatasetMount(session_id=s_cdt.session_id, dataset_id=ds_cdt.dataset_id, alias_label="CDT6", enabled=True)
    rt.db.mount_dataset(m_cdt)

    in_cdt = v70_intake_node(
        {"session_id": s_cdt.session_id, "analysis_id": "gc_cdt", "question": "这是一份udt，这个用户的ta怎么变化的"},
        rt=rt,
    )
    ctx_cdt = in_cdt["assembled_context"]
    assert ctx_cdt["crnti_topology"]["topology"] == "CONCURRENT_MULTI_UE"
    assert ctx_cdt["udt_cdt_crosscheck"]["status"] == "PREMISE_CONFLICT_CDT"
    assert ctx_cdt["udt_cdt_crosscheck"]["forbid_merge"] is True

    # Hard block merge in executor + INV-6 requires REFUTED
    ex_cdt = v70_tool_executor_node(
        {
            **in_cdt,
            "session_id": s_cdt.session_id,
            "analysis_id": "gc_cdt",
            "question": "这是一份udt，这个用户的ta怎么变化的",
            "target_dataset_ids": [ds_cdt.dataset_id],
            "assembled_context": ctx_cdt,
            "planner_decision": {
                "action": "CALL_TOOLS",
                "pending_tool_calls": [
                    {
                        "call_id": "tc_cdt_1",
                        "name": "run_stat_tool",
                        "arguments": {
                            "op": "anchor_anomaly_window",
                            "params": {"view": "v_l1_srs_valid", "metric_col": "taValue", "treat_crntis_as_single_ue": True},
                        },
                    }
                ],
            },
            "investigator_messages": [],
            "artifacts": [],
            "claim_registry": {},
        },
        rt=rt,
    )
    cdt_aids = [r["artifact_id"] for r in (ex_cdt.get("turn_artifacts") or [])]
    assert cdt_aids
    cdt_art = rt.load_artifact(cdt_aids[0])
    assert cdt_art is not None and not cdt_art.summary_dict.get("treat_crntis_as_single_ue")

    gate_cdt = evaluate_layer_a_gate(
        {
            "question": "这是一份udt，这个用户的ta怎么变化的",
            "assembled_context": ctx_cdt,
            "conclusion_proposal": {
                "conclusion_kind": "DESCRIPTIVE_OBSERVATION",
                "summary_points": ["单用户TA锯齿跳变"],
                "premise_verdicts": [],
            },
            "claim_registry": {"c1": {"metric_path": "$.n", "value": 6.0, "unit": "个"}},
            "audit_events": [],
        }
    )
    assert "INV-6" in gate_cdt["triggered_rules"]

