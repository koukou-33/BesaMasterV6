"""BesaMaster v6.2 四层工作记忆（M1~M4）、持久化调查计划、跨计划关联与 SQLite 迁移验收单测。"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from srs_agent.agent.memory import (
    apply_interpretation_to_memory,
    collect_reusable_artifacts,
    compute_uncovered_verification_metrics,
    finalize_plan_after_turn,
    get_linked_plans,
    parse_fact_from_raw_text,
)
from srs_agent.config import load_settings
from srs_agent.data.metadata_db import MetadataDB, _migrate_v62_columns
from srs_agent.knowledge.validator import validate_knowledge_assets
from srs_agent.schemas import (
    ArtifactIndexEntry,
    ClaimableMetric,
    DatasetAsset,
    DomainFact,
    DrillLevel,
    EventAnchor,
    EvidenceType,
    FactCategory,
    FinalReport,
    FocusDelta,
    HypothesisStatus,
    InputInterpretationResult,
    InvestigationStage,
    MetricDefinitionNote,
    PlanAction,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    compute_mount_config_hash,
    compute_scope_hash,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
ASSETS_ROOT = REPO_ROOT / "knowledge_assets"


def test_config_checkpoint_sqlite_path_and_langgraph_imports(tmp_path: Path) -> None:
    """验证双 SQLite 路径物理隔离（srs_agent.sqlite vs langgraph_checkpoints.sqlite）及 LangGraph 核心包可导入。"""
    import langgraph.graph
    from langgraph.checkpoint.sqlite import SqliteSaver

    assert hasattr(langgraph.graph, "StateGraph")
    assert SqliteSaver is not None

    settings = load_settings(workspace_dir=tmp_path / "ws")
    assert settings.sqlite_path == tmp_path / "ws" / "srs_agent.sqlite"
    assert settings.checkpoint_sqlite_path == tmp_path / "ws" / "langgraph_checkpoints.sqlite"
    assert settings.sqlite_path != settings.checkpoint_sqlite_path


def test_m1_background_memory_upsert_superseded_by_retract_and_two_way_sync(tmp_path: Path) -> None:
    """验证 Layer M1 规范化实体键控 Upsert、幂等重申、superseded_by 纠错审计链、撤回与 subject_assertion 双向同步。"""
    db = MetadataDB(tmp_path / "srs_agent.sqlite")
    sess = db.create_session(
        "M1 事实链测试会话",
        session_id="sess_m1_test",
        subject_assertion="所有crnti均为同一拉网终端重接入",
    )
    assert sess.subject_assertion == "所有crnti均为同一拉网终端重接入"

    # 1. 初次加载自动从存量 subject_assertion 反向注水为 M1 ACTIVE DomainFact
    mem = db.load_session_working_memory("sess_m1_test")
    assert len(mem.background.active_facts()) == 1
    assert mem.background.active_facts()[0].fact_key == "session:global:subject_assertion"

    # 2. 正交新增双小区频段事实（自动对齐简称 '101' -> '1_101', '302' -> '2_302'）
    known_cells = ["1_101", "2_302"]
    parsed_facts, residual = parse_fact_from_raw_text(
        "101是4.9G小区，302是2.6G小区",
        known_cells,
        turn_id="ana_t4",
    )
    assert residual == ""
    assert len(parsed_facts) == 2

    f101, status101 = mem.background.upsert_fact(parsed_facts[0])
    f302, status302 = mem.background.upsert_fact(parsed_facts[1])
    assert status101 == "INSERTED"
    assert status302 == "INSERTED"
    assert f101.fact_key == "cell:1_101:band"
    assert f302.fact_key == "cell:2_302:band"
    assert mem.background.entity_profiles["cell"]["1_101"]["band"] == "4.9GHz"
    assert mem.background.entity_profiles["cell"]["1_101"]["nr_band"] == "n79"
    assert mem.background.entity_profiles["cell"]["2_302"]["band"] == "2.6GHz"
    assert mem.background.entity_profiles["cell"]["2_302"]["nr_band"] == "n41"

    # 3. 幂等重申（同值再次写入不产生重复条目，仅追加 confirmed_turn_ids）
    dup_101 = DomainFact(
        fact_key="cell:1_101:band",
        entity_type="cell",
        entity_id="1_101",
        attribute="band",
        value="4.9GHz",
        source_turn_id="ana_t4_reconfirm",
    )
    same_f, status_dup = mem.background.upsert_fact(dup_101)
    assert status_dup == "UNCHANGED"
    assert same_f.fact_id == f101.fact_id
    assert "ana_t4" in same_f.confirmed_turn_ids
    assert "ana_t4_reconfirm" in same_f.confirmed_turn_ids

    db.save_session_working_memory(mem)

    # 4. 冲突纠偏（302 从 2.6GHz 改为 2.1GHz）：严禁物理删除旧记录，旧条目置 SUPERSEDED + superseded_by 指向新条目
    mem_after_edit = db.patch_session_fact(
        "sess_m1_test",
        "edit",
        fact_id=f302.fact_id,
        raw_text="302=2.1G",
        known_cells=known_cells,
        source_turn_id="ana_t6",
    )
    assert mem_after_edit.background.entity_profiles["cell"]["2_302"]["band"] == "2.1GHz"
    assert mem_after_edit.background.entity_profiles["cell"]["2_302"]["nr_band"] == "n1"

    all_302 = [f for f in mem_after_edit.background.domain_facts if f.fact_key == "cell:2_302:band"]
    assert len(all_302) == 2
    old_rec = next(f for f in all_302 if f.fact_id == f302.fact_id)
    new_rec = next(f for f in all_302 if f.status == "ACTIVE")
    assert old_rec.status == "SUPERSEDED"
    assert old_rec.superseded_by == new_rec.fact_id
    assert new_rec.value == "2.1GHz"

    # 验证 sessions.subject_assertion 已同步更新且不含旧 2.6GHz 残留，同时 SQLite session_facts 表完整保留审计链
    sess_reloaded = db.get_session("sess_m1_test")
    assert sess_reloaded is not None
    assert sess_reloaded.subject_assertion is not None
    assert "302=2.1GHz" in sess_reloaded.subject_assertion
    assert "2.6GHz" not in sess_reloaded.subject_assertion

    fact_rows = db.list_session_facts("sess_m1_test")
    assert any(r["fact_id"] == old_rec.fact_id and r["status"] == "SUPERSEDED" and r["superseded_by"] == new_rec.fact_id for r in fact_rows)
    assert any(r["fact_id"] == new_rec.fact_id and r["status"] == "ACTIVE" and r["value"] == "2.1GHz" for r in fact_rows)

    # 5. 显式撤回（RETRACTED）：entity_profiles 即刻剔除该属性，历史记录保留为 RETRACTED
    mem_retracted = db.patch_session_fact(
        "sess_m1_test",
        "retract",
        fact_id=new_rec.fact_id,
    )
    assert "2_302" not in mem_retracted.background.entity_profiles.get("cell", {})
    assert mem_retracted.background.entity_profiles["cell"]["1_101"]["band"] == "4.9GHz"
    retracted_rows = db.list_session_facts("sess_m1_test", status="RETRACTED")
    assert len(retracted_rows) == 1
    assert retracted_rows[0]["fact_id"] == new_rec.fact_id


def test_t1_to_t4_monotonic_focus_locks_i1_i2_i3_and_tier0_tier1_covered_metrics(tmp_path: Path) -> None:
    """端到端验证 T1->T4 焦点演进、I1/I2/I3 单调防退化硬锁，以及 ArtifactIndexEntry.covered_metrics 对 Tier-0/Tier-1 的支撑。"""
    db = MetadataDB(tmp_path / "srs_agent.sqlite")
    db.upsert_dataset(DatasetAsset(dataset_id="ds_drive_01", display_name="外场拉网SRS", scs_khz=30))
    db.create_session("TA单边突变排查", session_id="sess_ta_demo01")
    mount = db.mount_dataset(
        SessionDatasetMount(session_id="sess_ta_demo01", dataset_id="ds_drive_01", role_arm="SINGLE", enabled=True)
    )
    mount_hash = compute_mount_config_hash([mount])
    known_cells = ["1_101", "2_302"]

    mem = db.load_session_working_memory("sess_ta_demo01")
    assert mem.memory_version == 0

    # ---------------- Turn 1: 全局摸底 (OBSERVE) ----------------
    interp_t1 = InputInterpretationResult(
        raw_question="这个用户的ta变化怎么样",
        utterance_kind="QUESTION",
        plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
        candidate_intent=PrimaryIntent.METRIC_OBSERVE,
        focus_updates=FocusDelta(
            proposed_stage=InvestigationStage.OBSERVE,
            target_metrics_replace=["taValue"],
        ),
    )
    apply_interpretation_to_memory(mem, interp_t1, "ana_t1", known_cells=known_cells, mount_config_hash=mount_hash)
    assert mem.active_plan is not None
    plan_ta_id = mem.active_plan.plan_id
    assert mem.active_plan.focus.stage == InvestigationStage.OBSERVE
    assert mem.active_plan.focus.wall_time_range is None

    art_t1 = ToolArtifact(
        artifact_id="art_t1_stats",
        tool_name="compute_stats",
        evidence_type=EvidenceType.STATS_SUMMARY,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint="qfp_t1",
        semantic_fingerprint="sfp_t1",
        summary_json_path=str(tmp_path / "art_t1_stats.json"),
        sha256="sha_t1",
        row_count=12000,
        brief_highlights="全时段 1_101 与 2_302 taValue 分布摘要",
        summary_dict={"metrics": ["taValue"], "cells": ["1_101", "2_302"]},
        claimable_metrics={"$.stats.1_101.max": ClaimableMetric(metric_path="$.stats.1_101.max", value=74, unit="Ts")},
    )
    finalize_plan_after_turn(
        mem,
        "ana_t1",
        FinalReport(analysis_id="ana_t1", output_mode="CONCLUSIVE", stop_reason="GOALS_VERIFIED", chat_summary="全时段 1_101 存在高值跳变，2_302 稳定。"),
        [art_t1],
        dataset_ids=["ds_drive_01"],
    )
    db.save_session_working_memory(mem)
    assert mem.memory_version == 1
    assert mem.active_plan.artifact_index[0].covered_metrics == ["taValue"]
    assert mem.active_plan.artifact_index[0].created_turn_id == "ana_t1"

    # ---------------- Turn 2: 局部时间窗定界与突变检出 (LOCALIZE) ----------------
    interp_t2 = InputInterpretationResult(
        raw_question="01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的",
        utterance_kind="QUESTION",
        plan_action=PlanAction.NARROW_SCOPE,
        candidate_intent=PrimaryIntent.ANOMALY_DIAGNOSE,
        focus_updates=FocusDelta(
            proposed_stage=InvestigationStage.LOCALIZE,
            wall_time_range=("01:34:54", "01:34:56"),
            time_range_source="explicit",
            target_cells=["1_101", "2_302"],
        ),
    )
    apply_interpretation_to_memory(mem, interp_t2, "ana_t2", known_cells=known_cells)
    assert mem.active_plan.plan_id == plan_ta_id
    assert mem.active_plan.focus.stage == InvestigationStage.LOCALIZE
    assert mem.active_plan.focus.primary_intent == PrimaryIntent.ANOMALY_DIAGNOSE
    assert mem.active_plan.focus.wall_time_range == ("01:34:54", "01:34:56")

    art_t2_cp = {
        "artifact_id": "art_t2_cp",
        "tool_name": "analyze_series",
        "op": "changepoint",
        "evidence_type": EvidenceType.CHANGEPOINT_SCAN,
        "grain": DrillLevel.RESOURCE,
        "summary_dict": {
            "changepoint_scan": {
                "metric": "taValue",
                "changepoints": [
                    {
                        "cell_key": "1_101",
                        "peer_cell": "2_302",
                        "wall_time": "01:34:56.000",
                        "sfn": 151,
                        "radio_slot": 3024,
                        "event_frame_seq": 412,
                        "value_before": 18,
                        "value_after": 74,
                        "step_delta": 56,
                        "pattern": "step_jump",
                        "significance_score": 9.8,
                    }
                ],
            }
        },
        "brief_highlights": "检出 1_101 于 SFN 151 (01:34:56.000) 发生 taValue 18->74 阶跃跳变",
    }
    finalize_plan_after_turn(
        mem,
        "ana_t2",
        {"chat_summary": "1_101 在 01:34:56 (SFN 151) 发生 taValue 18->74 单边跳变，2_302 稳定在 18。"},
        [art_t2_cp],
        dataset_ids=["ds_drive_01"],
    )
    db.save_session_working_memory(mem)
    assert mem.memory_version == 2
    assert len(mem.active_plan.focus.known_events) == 1
    assert mem.active_plan.focus.known_events[0].sfn == 151
    assert mem.active_plan.focus.known_events[0].expanded_wall_time_range == ("01:34:41", "01:35:06")

    # ---------------- Turn 3: 锚定 SFN 151 因果深挖 (CAUSAL_DEEP_DIVE) ----------------
    interp_t3 = InputInterpretationResult(
        raw_question="Sfn 151这次突变有什么关联指标一起变化了吗能说明什么问题",
        utterance_kind="QUESTION",
        plan_action=PlanAction.DEEPEN_INVESTIGATION,
        candidate_intent=PrimaryIntent.METRIC_COUPLING,
        focus_updates=FocusDelta(start_grain=DrillLevel.RESOURCE),
    )
    apply_interpretation_to_memory(mem, interp_t3, "ana_t3", known_cells=known_cells)
    assert mem.active_plan.focus.stage == InvestigationStage.CAUSAL_DEEP_DIVE
    assert mem.active_plan.focus.primary_intent == PrimaryIntent.METRIC_COUPLING
    assert mem.active_plan.focus.event_anchor is not None
    assert mem.active_plan.focus.event_anchor.sfn == 151
    assert mem.active_plan.focus.wall_time_range == ("01:34:41", "01:35:06")
    assert mem.active_plan.focus.time_range_source == "event_anchor"
    assert mem.active_plan.focus.primary_cell == "1_101"
    assert mem.active_plan.focus.peer_cell == "2_302"

    t3_scope = mem.active_plan.focus.to_effective_scope(mem.background.scope_constraints)
    t3_scope_hash = compute_scope_hash(t3_scope, ["ds_drive_01"], mount_hash)

    art_t3_coup = {
        "artifact_id": "art_t3_coup",
        "tool_name": "analyze_series",
        "op": "coupling",
        "evidence_type": EvidenceType.METRIC_COUPLING,
        "grain": DrillLevel.RESOURCE,
        "summary_dict": {
            "coupling": {
                "primary_metric": "taValue",
                "target_cell": "1_101",
                "peer_cell": "2_302",
                "co_moving": [
                    {"metric": "usrRsrp"},
                    {"metric": "preSinr"},
                    {"metric": "cheReliaRho"},
                ],
                "stable_reference_metrics": [{"metric": "srsUeNiDb"}],
                "did_comparison": [{"metric": "usrRsrp", "pre_gap": -6.2}],
            }
        },
        "key_metrics_digest": {
            "$.coupling.anchor_before": 18,
            "$.coupling.anchor_after": 74,
            "$.coupling.did_comparison[0].pre_gap": -6.2,
        },
        "brief_highlights": "1_101 usrRsrp 事件前较 2_302 低 6.2 dB，提前 6 帧跌破 -114.5 dBm 首径门限",
    }
    art_t3_chart = ArtifactIndexEntry(
        artifact_id="art_t3_chart",
        created_turn_id="ana_t3",
        tool_name="render_causal_coupling_chart",
        evidence_type=EvidenceType.SCATTER_CHART,
        grain=DrillLevel.RESOURCE,
        dataset_ids=["ds_drive_01"],
        mount_config_hash=mount_hash,
        scope_hash=t3_scope_hash,
        covered_metrics=["taValue", "usrRsrp", "preSinr"],
        cells_covered=["1_101", "2_302"],
        brief_highlights="SFN 151 双小区多面板因果联动散点图",
    )
    causal_eval_t3 = {
        "graph_id": "ta_anomaly_causal_graph",
        "evaluated_hypotheses": [
            {
                "id": "H1_LINK_BUDGET_THRESHOLD_COLLAPSE",
                "title": "双频/同射频拉远链路预算门限触发坍塌",
                "status": "CONFIRMED",
                "score": 0.88,
                "supporting_evidence": ["usrRsrp pre_gap=-6.2 dB 且提前 6 帧跌破 -114.5 dBm"],
                "missing_checks": ["核查 1_101 与 2_302 载波频段路损差异"],
            },
            {
                "id": "H3_MULTIPATH_FIRST_PATH_JUMP",
                "title": "NLOS 多径遮挡首径丢失",
                "status": "PLAUSIBLE",
                "score": 0.45,
                "supporting_evidence": ["cheReliaRho 同步下滑"],
            },
            {
                "id": "H4_UL_INTERFERENCE_BURST",
                "title": "上行突发干扰淹没首径",
                "status": "FALSIFIED",
                "score": 0.0,
                "falsifying_evidence": ["srsUeNiDb 全程平稳无抬升"],
            },
        ],
    }
    finalize_plan_after_turn(
        mem,
        "ana_t3",
        {"chat_summary": "SFN 151 处 1_101 usrRsrp 基线低 6.2 dB 率先跌破首径门限，确认 H1 链路预算坍塌，排除干扰 H4。"},
        [art_t3_coup, art_t3_chart],
        causal_evaluation=causal_eval_t3,
        dataset_ids=["ds_drive_01"],
    )
    db.save_session_working_memory(mem)
    assert mem.memory_version == 3

    coup_entry = next(a for a in mem.active_plan.artifact_index if a.artifact_id == "art_t3_coup")
    assert {"taValue", "usrRsrp", "preSinr", "cheReliaRho", "srsUeNiDb"}.issubset(set(coup_entry.covered_metrics))

    # Tier-0 vs Tier-1 覆盖差集判定验证
    assert compute_uncovered_verification_metrics(mem, ["usrRsrp", "preSinr"], scope_hash=t3_scope_hash) == []
    assert compute_uncovered_verification_metrics(
        mem, ["usrRsrp", "srsVertBeamIdx"], scope_hash=t3_scope_hash
    ) == ["srsVertBeamIdx"]

    # ---------------- Turn 4: 补充双小区频段背景 + 对抗测试 I1/I2/I3 硬防退化不变量 ----------------
    t4_facts, _ = parse_fact_from_raw_text("101是4.9G小区，302是2.6G小区", known_cells, turn_id="ana_t4")
    # 故意模拟恶劣 LLM 输出：漏填时间窗/锚点(None)、试图降级 stage=OBSERVE & candidate_intent=METRIC_OBSERVE、甚至误填 INIT_OR_SWITCH_PLAN
    adversarial_interp_t4 = InputInterpretationResult(
        raw_question="101是4.9G小区，302是2.6G小区",
        utterance_kind="DECLARATIVE_FACT",
        plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
        updated_problem_statement="结合 1_101 (4.9GHz) 与 2_302 (2.6GHz) 双频路损特性复核 SFN 151 单边突变根因",
        facts_to_upsert=t4_facts,
        candidate_intent=PrimaryIntent.METRIC_OBSERVE,
        focus_updates=FocusDelta(
            proposed_stage=InvestigationStage.OBSERVE,
            wall_time_range=None,
            resolved_event_anchor=None,
        ),
    )
    apply_interpretation_to_memory(mem, adversarial_interp_t4, "ana_t4", known_cells=known_cells)

    # I3 + I1 + I2 硬断言：计划未重置、25s 事件窗与 SFN 151 锚点 100% 锁定、阶段推进至 HYPOTHESIS_REFINEMENT、意图保持 METRIC_COUPLING！
    assert mem.active_plan is not None
    assert mem.active_plan.plan_id == plan_ta_id
    assert len(mem.archived_plans) == 0
    assert mem.active_plan.focus.wall_time_range == ("01:34:41", "01:35:06")
    assert mem.active_plan.focus.event_anchor is not None
    assert mem.active_plan.focus.event_anchor.sfn == 151
    assert mem.active_plan.focus.target_metrics == ["taValue"]
    assert set(mem.active_plan.focus.target_cells) == {"1_101", "2_302"}
    assert mem.active_plan.focus.stage == InvestigationStage.HYPOTHESIS_REFINEMENT
    assert mem.active_plan.focus.primary_intent == PrimaryIntent.METRIC_COUPLING

    # Tier-0 REUSE_ONLY 零新工具调用定稿
    t4_scope = mem.active_plan.focus.to_effective_scope(mem.background.scope_constraints)
    t4_scope_hash = compute_scope_hash(t4_scope, ["ds_drive_01"], mount_hash)
    assert t4_scope_hash == t3_scope_hash
    reusable_hits = mem.active_plan.find_reusable_artifacts(scope_hash=t4_scope_hash, mount_config_hash=mount_hash)
    assert {a.artifact_id for a in reusable_hits} == {"art_t3_coup", "art_t3_chart"}

    finalize_plan_after_turn(
        mem,
        "ana_t4",
        {"chat_summary": "1_101 (4.9GHz) 较 2_302 (2.6GHz) 存在约 5.5 dB 自由空间路损劣势，与实测 -6.2 dB 缺口高度吻合。"},
        artifacts=[],
        dataset_ids=["ds_drive_01"],
    )
    db.save_session_working_memory(mem)
    assert mem.memory_version == 4

    # 验证步骤标为 SKIPPED_REUSED、假设 H1 自动补充 5.5 dB 路损物理印证并核销频段 pending_checks
    last_step = mem.active_plan.plan_steps[-1]
    assert last_step.stage == InvestigationStage.HYPOTHESIS_REFINEMENT
    assert last_step.status == "SKIPPED_REUSED"
    assert set(last_step.reused_artifact_ids) == {"art_t3_coup", "art_t3_chart"}

    h1 = next(h for h in mem.active_plan.hypothesis_ledger if h.hypothesis_id == "H1_LINK_BUDGET_THRESHOLD_COLLAPSE")
    assert h1.confidence_score >= 0.95
    assert h1.pending_checks == []
    assert any("4.9GHz" in note and "2.6GHz" in note and "5.5 dB" in note for note in h1.physics_alignment_notes)
    assert "H1_LINK_BUDGET_THRESHOLD_COLLAPSE" in mem.active_plan.conclusion_digest

    # 验证 v6.1 向后兼容桥接视图 to_legacy_inherited_context()
    legacy_ctx = mem.to_legacy_inherited_context()
    assert legacy_ctx.parent_analysis_id == "ana_t4"
    assert legacy_ctx.active_time_range == ("01:34:41", "01:35:06")
    assert legacy_ctx.subject_assertion == "101=4.9GHz；302=2.6GHz"
    assert len(legacy_ctx.refuted_hypotheses) == 1
    assert "H4_UL_INTERFERENCE_BURST" in legacy_ctx.refuted_hypotheses[0].hypothesis
    assert len(legacy_ctx.available_artifact_index) >= 3


def test_t5_orthogonal_switch_t6_reactivation_cross_plan_correlate_and_reset_scope(tmp_path: Path) -> None:
    """验证 T5 正交切换归档、CROSS_PLAN_CORRELATE 跨计划联合分析、T6 三维重激活+纠偏，以及 RESET_SCOPE 解耦。"""
    db = MetadataDB(tmp_path / "srs_agent.sqlite")
    db.create_session("多计划切换与跨计划关联会话", session_id="sess_multi_plan")
    known_cells = ["1_101", "2_302"]
    mount_hash = "mhash_demo_01"

    mem = db.load_session_working_memory("sess_multi_plan")
    mem.mount_config_hash = mount_hash

    # 先构建已完成因果深挖 + 4.9G/2.6G 背景的 Plan 1 (TA 突变 @ SFN 151)
    t4_facts, _ = parse_fact_from_raw_text("101是4.9G小区，302是2.6G小区", known_cells, turn_id="ana_t4")
    ev_151 = EventAnchor(
        event_id="ev_sfn151_101",
        source_turn_id="ana_t2",
        metric="taValue",
        cell_key="1_101",
        peer_cell="2_302",
        wall_time="01:34:56.000",
        sfn=151,
        value_before=18,
        value_after=74,
        expanded_wall_time_range=("01:34:41", "01:35:06"),
    )
    apply_interpretation_to_memory(
        mem,
        InputInterpretationResult(
            raw_question="分析SFN 151处taValue突变根因",
            plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
            candidate_intent=PrimaryIntent.METRIC_COUPLING,
            facts_to_upsert=t4_facts,
            focus_updates=FocusDelta(
                proposed_stage=InvestigationStage.HYPOTHESIS_REFINEMENT,
                target_metrics_replace=["taValue"],
                target_cells=["1_101", "2_302"],
                primary_cell="1_101",
                peer_cell="2_302",
                wall_time_range=("01:34:41", "01:35:06"),
                time_range_source="event_anchor",
                resolved_event_anchor=ev_151,
            ),
        ),
        "ana_t4",
        known_cells=known_cells,
        mount_config_hash=mount_hash,
    )
    assert mem.active_plan is not None
    plan_ta_id = mem.active_plan.plan_id

    finalize_plan_after_turn(
        mem,
        "ana_t4",
        {"chat_summary": "SFN 151 处 1_101 (4.9GHz) 因高频路损跌破门限发生 taValue 18->74 跳变。"},
        artifacts=[
            ArtifactIndexEntry(
                artifact_id="art_ta_coup",
                created_turn_id="ana_t3",
                tool_name="analyze_series",
                evidence_type=EvidenceType.METRIC_COUPLING,
                grain=DrillLevel.RESOURCE,
                mount_config_hash=mount_hash,
                scope_hash="sc_ev151",
                covered_metrics=["taValue", "usrRsrp"],
                cells_covered=["1_101", "2_302"],
            )
        ],
        causal_evaluation={
            "graph_id": "ta_anomaly_causal_graph",
            "evaluated_hypotheses": [
                {
                    "id": "H1_LINK_BUDGET_THRESHOLD_COLLAPSE",
                    "title": "链路预算门限坍塌",
                    "status": "CONFIRMED",
                    "score": 0.96,
                    "supporting_evidence": ["pre_gap=-6.2 dB"],
                }
            ],
        },
    )
    db.save_session_working_memory(mem)

    # ---------------- Turn 5: 切换正交新问题（全时段 SPF 生效审计） ----------------
    interp_t5 = InputInterpretationResult(
        raw_question="先看下整份数据的SPF特性生效比例和未生效原因",
        utterance_kind="QUESTION",
        plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
        candidate_intent=PrimaryIntent.FEATURE_AUDIT,
        focus_updates=FocusDelta(
            proposed_stage=InvestigationStage.OBSERVE,
            target_metrics_replace=["codeUsrSpfFlag"],
        ),
    )
    apply_interpretation_to_memory(mem, interp_t5, "ana_t5", known_cells=known_cells)
    assert mem.active_plan is not None
    plan_spf_id = mem.active_plan.plan_id
    assert plan_spf_id != plan_ta_id
    # 新计划必须拥有干净全局窗口（绝不被 25s 局部窗污染），旧计划无损封存于 archived_plans
    assert mem.active_plan.focus.wall_time_range is None
    assert mem.active_plan.focus.stage == InvestigationStage.OBSERVE
    assert mem.active_plan.focus.primary_intent == PrimaryIntent.FEATURE_AUDIT
    assert len(mem.archived_plans) == 1
    assert mem.archived_plans[0].plan_id == plan_ta_id
    assert mem.archived_plans[0].status == "PAUSED"
    assert mem.archived_plans[0].focus.wall_time_range == ("01:34:41", "01:35:06")
    # M1 双频背景事实跨计划 100% 保留
    assert mem.background.entity_profiles["cell"]["1_101"]["band"] == "4.9GHz"
    assert mem.background.entity_profiles["cell"]["2_302"]["band"] == "2.6GHz"

    finalize_plan_after_turn(
        mem,
        "ana_t5",
        {"chat_summary": "全时段 SPF 生效占比 68.5%，1_101 未生效占比显著高于 2_302。"},
        artifacts=[
            ArtifactIndexEntry(
                artifact_id="art_spf_ratio",
                created_turn_id="ana_t5",
                tool_name="compute_stats",
                evidence_type=EvidenceType.ACTIVATION_RATIO,
                grain=DrillLevel.CELL,
                mount_config_hash=mount_hash,
                scope_hash="sc_global_spf",
                covered_metrics=["codeUsrSpfFlag"],
                cells_covered=["1_101", "2_302"],
            )
        ],
    )
    db.save_session_working_memory(mem)

    # ---------------- Turn 5b: CROSS_PLAN_CORRELATE 跨计划联合归因 ----------------
    interp_corr = InputInterpretationResult(
        raw_question="结合刚才SFN 151那个TA突变的结论，分析101小区SPF未生效是否与高频边缘弱覆盖关联",
        utterance_kind="QUESTION",
        plan_action=PlanAction.CROSS_PLAN_CORRELATE,
    )
    apply_interpretation_to_memory(mem, interp_corr, "ana_t5_corr", known_cells=known_cells)
    # active_plan 仍为 SPF 主线且其焦点与 M1 背景不丢失，同时 plan_ta_id 被挂载入 linked_plan_ids
    assert mem.active_plan.plan_id == plan_spf_id
    assert mem.active_plan.focus.target_metrics == ["codeUsrSpfFlag"]
    assert mem.active_plan.focus.primary_intent == PrimaryIntent.FEATURE_AUDIT
    assert plan_ta_id in mem.active_plan.linked_plan_ids

    linked = get_linked_plans(mem)
    assert len(linked) == 1
    assert linked[0].plan_id == plan_ta_id
    assert "SFN 151" in linked[0].conclusion_digest

    arts_with_linked = collect_reusable_artifacts(mem, include_linked=True)
    arts_only_active = collect_reusable_artifacts(mem, include_linked=False)
    assert {a.artifact_id for a in arts_with_linked} == {"art_spf_ratio", "art_ta_coup"}
    assert {a.artifact_id for a in arts_only_active} == {"art_spf_ratio"}
    db.save_session_working_memory(mem)

    # 验证 SQLite investigation_plans 表已持久化 linked_plan_ids 与 conclusion_digest
    saved_plans = db.list_investigation_plans("sess_multi_plan")
    spf_row = next(r for r in saved_plans if r["plan_id"] == plan_spf_id)
    assert spf_row["linked_plan_ids"] == [plan_ta_id]

    # ---------------- Turn 6: 三维重激活归档计划 + 302=2.1G 链式纠偏 ----------------
    t6_facts, _ = parse_fact_from_raw_text("更正一下302是2.1G小区", known_cells, turn_id="ana_t6")
    interp_t6 = InputInterpretationResult(
        raw_question="回到刚才SFN 151那个TA突变，更正一下302是2.1G小区，重新评估下结论",
        utterance_kind="MIXED_FACT_AND_QUESTION",
        plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
        facts_to_upsert=t6_facts,
    )
    apply_interpretation_to_memory(mem, interp_t6, "ana_t6", known_cells=known_cells)
    assert mem.active_plan.plan_id == plan_ta_id
    assert mem.active_plan.status == "ACTIVE"
    assert mem.active_plan.focus.wall_time_range == ("01:34:41", "01:35:06")
    assert mem.active_plan.focus.event_anchor is not None and mem.active_plan.focus.event_anchor.sfn == 151
    assert any(p.plan_id == plan_spf_id and p.status == "PAUSED" for p in mem.archived_plans)

    # 验证 2.6GHz 已被 SUPERSEDED 为 2.1GHz，且 H1 物理印证说明刷新为 7.4 dB（无 2.6GHz 残留）
    assert mem.background.entity_profiles["cell"]["2_302"]["band"] == "2.1GHz"
    h1_t6 = mem.active_plan.hypothesis_ledger[0]
    assert any("2.1GHz" in n and "7.4 dB" in n for n in h1_t6.physics_alignment_notes)
    assert all("2.6GHz" not in n for n in h1_t6.physics_alignment_notes)
    db.save_session_working_memory(mem)

    # ---------------- RESET_SCOPE & 工作台 reset_or_switch_session_plan 验证 ----------------
    mem_reset = db.reset_or_switch_session_plan("sess_multi_plan", action="reset_focus")
    assert mem_reset.active_plan is not None
    assert mem_reset.active_plan.plan_id == plan_ta_id
    assert mem_reset.active_plan.focus.wall_time_range is None
    assert mem_reset.active_plan.focus.event_anchor is None
    assert mem_reset.active_plan.focus.stage == InvestigationStage.OBSERVE
    # M1 背景事实 100% 保持活跃
    assert mem_reset.background.entity_profiles["cell"]["1_101"]["band"] == "4.9GHz"
    assert mem_reset.background.entity_profiles["cell"]["2_302"]["band"] == "2.1GHz"

    mem_switched = db.reset_or_switch_session_plan(
        "sess_multi_plan",
        action="switch_plan",
        target_plan_id=plan_spf_id,
    )
    assert mem_switched.active_plan is not None
    assert mem_switched.active_plan.plan_id == plan_spf_id
    assert any(p.plan_id == plan_ta_id for p in mem_switched.archived_plans)


def test_i4_mark_mount_drift_and_i5_valid_turn_atomic_commit(tmp_path: Path) -> None:
    """验证不变量 I4（挂载漂移脏标记隔离）与不变量 I5（非合法终态严禁污染已提交工作记忆）。"""
    db = MetadataDB(tmp_path / "srs_agent.sqlite")
    db.upsert_dataset(DatasetAsset(dataset_id="ds_a", display_name="Dataset A"))
    db.upsert_dataset(DatasetAsset(dataset_id="ds_b", display_name="Dataset B"))
    db.create_session("I4 & I5 不变量测试", session_id="sess_i4_i5")
    m_a = db.mount_dataset(
        SessionDatasetMount(session_id="sess_i4_i5", dataset_id="ds_a", role_arm="A", enabled=True)
    )
    hash_v1 = compute_mount_config_hash([m_a])

    mem = db.load_session_working_memory("sess_i4_i5")
    f_cpe, _ = parse_fact_from_raw_text("测试终端为同一车载拉网终端", source="USER_UI_EDIT")
    apply_interpretation_to_memory(
        mem,
        InputInterpretationResult(
            raw_question="观察 A 组 usrRsrp 分布",
            plan_action=PlanAction.INIT_OR_SWITCH_PLAN,
            candidate_intent=PrimaryIntent.METRIC_OBSERVE,
            facts_to_upsert=f_cpe,
            focus_updates=FocusDelta(target_metrics_replace=["usrRsrp"]),
        ),
        "ana_ok_1",
        mount_config_hash=hash_v1,
    )
    finalize_plan_after_turn(
        mem,
        "ana_ok_1",
        {"chat_summary": "A 组 usrRsrp 均值 -98.2 dBm。"},
        artifacts=[
            ArtifactIndexEntry(
                artifact_id="art_a_only",
                created_turn_id="ana_ok_1",
                tool_name="compute_stats",
                evidence_type=EvidenceType.STATS_SUMMARY,
                mount_config_hash=hash_v1,
                scope_hash="sc_a",
                covered_metrics=["usrRsrp"],
            )
        ],
        causal_evaluation=[
            {
                "id": "H_A",
                "title": "A 组基线假设",
                "status": "PLAUSIBLE",
                "score": 0.6,
            }
        ],
    )
    db.save_session_working_memory(mem, turn_status="COMPLETED")
    committed_ver = mem.memory_version
    assert committed_ver == 1

    # ---------- 不变量 I5：WAITING_HITL / CANCELLED / FAILED / RUNNING 严禁写入污染数据库 ----------
    for dirty_status in ("WAITING_HITL", "CANCELLED", "FAILED", "RUNNING"):
        draft = db.load_session_working_memory("sess_i4_i5")
        bad_fact = DomainFact(
            fact_key=f"session:global:dirty_{dirty_status}",
            category=FactCategory.RADIO_TOPO_ENV,
            entity_type="session",
            entity_id="global",
            attribute=f"dirty_{dirty_status}",
            value="SHOULD_NEVER_COMMIT",
        )
        draft.background.upsert_fact(bad_fact)
        finalize_plan_after_turn(draft, f"ana_{dirty_status}", {"chat_summary": "脏轮次"}, [], turn_status=dirty_status)
        returned = db.save_session_working_memory(draft, turn_status=dirty_status)
        assert returned.memory_version == committed_ver
        assert all(f.value != "SHOULD_NEVER_COMMIT" for f in returned.background.domain_facts)

    # PARTIAL_BUDGET 与 COMPLETED_FACT_ONLY 属于合法终态，允许正常原子提交
    valid_partial = db.load_session_working_memory("sess_i4_i5")
    finalize_plan_after_turn(
        valid_partial,
        "ana_partial_ok",
        {"chat_summary": "预算冻结部分核验结论"},
        [],
        turn_status="PARTIAL_BUDGET",
    )
    saved_partial = db.save_session_working_memory(valid_partial, turn_status="PARTIAL_BUDGET")
    assert saved_partial.memory_version == committed_ver + 1
    assert saved_partial.last_valid_turn_id == "ana_partial_ok"

    # ---------- 不变量 I4：新增挂载数据集 B 触发 mount_config_hash 变更，旧产物与假设自动标 stale ----------
    m_b = db.mount_dataset(
        SessionDatasetMount(session_id="sess_i4_i5", dataset_id="ds_b", role_arm="B", enabled=True)
    )
    hash_v2 = compute_mount_config_hash([m_a, m_b])
    assert hash_v2 != hash_v1

    drifted_mem = db.load_session_working_memory("sess_i4_i5")
    assert drifted_mem.mount_config_hash == hash_v2
    # M1 背景事实与 M2 问题焦点框架完好保留
    assert len(drifted_mem.background.active_facts()) == 1
    assert drifted_mem.active_plan is not None
    assert drifted_mem.active_plan.focus.target_metrics == ["usrRsrp"]
    # 旧挂载下的产物与假设均被隔离标为不可复用 / stale
    old_art = drifted_mem.active_plan.artifact_index[0]
    assert old_art.reusable is False
    assert old_art.stale_reason is not None and "mount_config_changed" in old_art.stale_reason
    assert drifted_mem.active_plan.hypothesis_ledger[0].is_stale is True
    assert collect_reusable_artifacts(drifted_mem) == []


def test_sqlite_idempotent_v62_migration_lazy_backfill_valid_turns_and_stale_recovery(tmp_path: Path) -> None:
    """构造真实存量 v6.0/v6.1 SQLite 表结构，验证：
    1. _migrate_v62_columns 多次执行 100% 幂等零破坏；
    2. recover_stale_running_turns 仅收敛 RUNNING -> FAILED (STALE_SERVER_RESTART)，不动 WAITING_HITL；
    3. list_valid_turns 精确过滤合法终态；
    4. load_session_working_memory 对存量 v6.1 会话自动完成一次性 Lazy Backfill (memory_version=1)；
    5. save_turn_metrics / record_turn_metrics 新旧签名双向兼容。
    """
    legacy_db_path = tmp_path / "legacy_v61.sqlite"
    con = sqlite3.connect(str(legacy_db_path))
    con.executescript(
        """
        CREATE TABLE datasets (
            dataset_id TEXT PRIMARY KEY,
            display_name TEXT NOT NULL,
            description TEXT DEFAULT '',
            tags_json TEXT DEFAULT '[]',
            input_paths_json TEXT DEFAULT '[]',
            source_types_json TEXT DEFAULT '["l1_srs"]',
            scs_khz INTEGER DEFAULT 30,
            status TEXT DEFAULT 'READY',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE sessions (
            session_id TEXT PRIMARY KEY,
            session_name TEXT NOT NULL,
            category_tags_json TEXT DEFAULT '[]',
            description TEXT DEFAULT '',
            pinned INTEGER DEFAULT 0,
            active_scope_json TEXT DEFAULT '{}',
            subject_assertion TEXT,
            status TEXT DEFAULT 'ACTIVE',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE session_datasets (
            session_id TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            alias_in_session TEXT DEFAULT '',
            role_arm TEXT DEFAULT 'UNASSIGNED',
            enabled INTEGER DEFAULT 1,
            mount_order INTEGER DEFAULT 0,
            mounted_at TEXT NOT NULL,
            PRIMARY KEY (session_id, dataset_id)
        );
        CREATE TABLE analysis_turns (
            analysis_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            parent_analysis_id TEXT,
            question TEXT NOT NULL,
            parsed_intent_json TEXT DEFAULT '{}',
            status TEXT DEFAULT 'RUNNING',
            stop_reason TEXT DEFAULT '',
            error_code TEXT DEFAULT '',
            error_message TEXT DEFAULT '',
            mount_config_hash TEXT DEFAULT '',
            checkpoint_json TEXT DEFAULT '{}',
            report_json TEXT DEFAULT '{}',
            created_at TEXT NOT NULL,
            finished_at TEXT
        );
        CREATE TABLE turn_metrics (
            analysis_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            primary_intent TEXT,
            total_steps INTEGER DEFAULT 0,
            latency_ms REAL DEFAULT 0.0,
            gate_rejections INTEGER DEFAULT 0,
            cache_hits INTEGER DEFAULT 0,
            output_mode TEXT DEFAULT '',
            created_at TEXT NOT NULL
        );
        INSERT INTO datasets(dataset_id, display_name, created_at, updated_at)
        VALUES ('ds_v61', 'Legacy DS', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z');
        INSERT INTO sessions(session_id, session_name, active_scope_json, subject_assertion, created_at, updated_at)
        VALUES (
            'sess_legacy_01',
            'Legacy Session',
            '{"exclude_values": {"taValue": [32767]}}',
            '所有crnti均为同一终端；1_101=4.9GHz',
            '2026-12-01T00:00:00Z',
            '2026-12-01T00:00:00Z'
        );
        INSERT INTO session_datasets(session_id, dataset_id, role_arm, enabled, mount_order, mounted_at)
        VALUES ('sess_legacy_01', 'ds_v61', 'SINGLE', 1, 0, '2026-12-01T00:00:00Z');
        """
    )
    con.commit()
    con.close()

    # 连续两次初始化 MetadataDB 并额外手动调用 _migrate_v62_columns 验证完全幂等
    db = MetadataDB(legacy_db_path)
    db2 = MetadataDB(legacy_db_path)
    with db2._conn() as c2:
        _migrate_v62_columns(c2)
        _migrate_v62_columns(c2)

    # 写入覆盖全部 7 种状态的轮次，检验 recover_stale_running_turns 与 list_valid_turns
    turn_specs = [
        ("t_comp", "COMPLETED", "01:30:01", "看下taValue趋势", {"primary_intent": "METRIC_OBSERVE", "target_metrics": ["taValue"]}),
        ("t_fact", "COMPLETED_FACT_ONLY", "01:30:02", "01:34:54~01:34:56有突变吗", {"primary_intent": "ANOMALY_DIAGNOSE", "target_metrics": ["taValue"], "detected_time_range": ["01:34:54", "01:34:56"]}),
        ("t_part", "PARTIAL_BUDGET", "01:30:03", "继续深挖关联指标", {"primary_intent": "METRIC_COUPLING", "target_metrics": ["taValue", "usrRsrp"]}),
        ("t_hitl", "WAITING_HITL", "01:30:04", "对比A和B", {"primary_intent": "AB_COMPARISON"}),
        ("t_canc", "CANCELLED", "01:30:05", "被取消的提问", {"primary_intent": "METRIC_OBSERVE"}),
        ("t_fail", "FAILED", "01:30:06", "报错的提问", {"primary_intent": "METRIC_OBSERVE"}),
        ("t_zombie", "RUNNING", "01:30:07", "服务崩溃遗留僵尸轮次", {"primary_intent": "METRIC_OBSERVE"}),
    ]
    for tid, st, ts, q, pi in turn_specs:
        db.save_turn(
            analysis_id=tid,
            session_id="sess_legacy_01",
            parent_analysis_id=None,
            question=q,
            parsed_intent=pi,
            status=st,
            report={"direct_answer": f"{tid} 结论"} if st in ("COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET") else {},
            artifacts=[
                {
                    "artifact_id": f"art_{tid}",
                    "tool_name": "compute_stats",
                    "evidence_type": "stats_summary",
                    "grain": "cell",
                    "covered_metrics": pi.get("target_metrics", []),
                }
            ]
            if st == "COMPLETED"
            else [],
        )
        # 强制对齐确定性 created_at 排序
        with db._conn() as c_ord:
            c_ord.execute("UPDATE analysis_turns SET created_at = ? WHERE analysis_id = ?", (f"2026-12-01T{ts}Z", tid))

    # 1. 启动僵尸轮次自愈
    recovered_cnt = db.recover_stale_running_turns()
    assert recovered_cnt == 1
    assert db.recover_stale_running_turns() == 0
    zombie = db.get_turn("t_zombie")
    assert zombie is not None
    assert zombie["status"] == "FAILED"
    assert zombie["error_code"] == "STALE_SERVER_RESTART"
    # WAITING_HITL 必须保持原状，绝不能误杀
    hitl_turn = db.get_turn("t_hitl")
    assert hitl_turn is not None and hitl_turn["status"] == "WAITING_HITL"

    # 2. list_valid_turns 仅返回合法终态，list_turns 返回全量 7 条
    assert len(db.list_turns("sess_legacy_01")) == 7
    valid_turns = db.list_valid_turns("sess_legacy_01")
    assert [t["analysis_id"] for t in valid_turns] == ["t_comp", "t_fact", "t_part"]

    # 3. Lazy Backfill 存量 v6.1 会话
    hydrated = db.load_session_working_memory("sess_legacy_01")
    assert hydrated.memory_version == 1
    assert hydrated.last_valid_turn_id == "t_part"
    assert hydrated.background.scope_constraints.exclude_values == {"taValue": [32767]}
    assert hydrated.background.entity_profiles["cell"]["1_101"]["band"] == "4.9GHz"
    assert hydrated.active_plan is not None
    assert hydrated.active_plan.root_question == "看下taValue趋势"
    assert hydrated.active_plan.focus.primary_intent == PrimaryIntent.METRIC_COUPLING
    assert hydrated.active_plan.focus.stage == InvestigationStage.CAUSAL_DEEP_DIVE
    assert hydrated.active_plan.focus.wall_time_range == ("01:34:54", "01:34:56")
    assert hydrated.active_plan.turn_ids == ["t_comp", "t_fact", "t_part"]
    assert len(hydrated.active_plan.artifact_index) == 1
    assert hydrated.active_plan.artifact_index[0].artifact_id == "art_t_comp"

    # 4. turn_metrics 向后兼容与 v6.2 全字段核验
    db.record_turn_metrics(
        analysis_id="t_comp",
        session_id="sess_legacy_01",
        primary_intent="METRIC_OBSERVE",
        total_steps=3,
        latency_ms=125.4,
        gate_rejections=0,
        cache_hits=1,
        output_mode="CONCLUSIVE",
    )
    db.save_turn_metrics(
        analysis_id="t_part",
        session_id="sess_legacy_01",
        primary_intent="METRIC_COUPLING",
        plan_id=hydrated.active_plan.plan_id,
        plan_action=PlanAction.DEEPEN_INVESTIGATION.value,
        total_steps=0,
        reused_artifact_cnt=2,
        gate_loopbacks=1,
        verifier_repairs=1,
        cache_hits=2,
        llm_calls=2,
        llm_tokens_in=1650,
        llm_tokens_out=420,
        turn_status="PARTIAL_BUDGET",
        output_mode="PARTIAL_BUDGET",
        latency_ms=340.0,
    )
    tm_part = db.get_turn_metrics("t_part")
    assert tm_part is not None
    assert tm_part["plan_action"] == "DEEPEN_INVESTIGATION"
    assert tm_part["reused_artifact_cnt"] == 2
    assert tm_part["gate_loopbacks"] == 1
    assert tm_part["gate_rejections"] == 1
    assert tm_part["verifier_repairs"] == 1
    assert tm_part["llm_calls"] == 2
    assert tm_part["llm_tokens_in"] == 1650
    assert tm_part["llm_tokens_out"] == 420
    assert tm_part["turn_status"] == "PARTIAL_BUDGET"

    summary = db.get_metrics_summary()
    assert summary["total_turns"] == 2
    assert summary["total_reused_artifacts"] == 2
    assert summary["total_gate_loopbacks"] == 1
    assert summary["total_verifier_repairs"] == 1
    assert summary["total_llm_tokens_in"] == 1650


def test_m4_long_term_knowledge_readonly_firewall(tmp_path: Path) -> None:
    """验证 Layer M4 权威知识库与会话私有 M1 记忆严格物理隔离（M1 写入与指标口径备忘绝不污染 M4 知识资产）。"""
    before_hashes = {
        p.relative_to(ASSETS_ROOT).as_posix(): p.read_bytes()
        for p in sorted(ASSETS_ROOT.rglob("*"))
        if p.is_file()
    }

    db = MetadataDB(tmp_path / "srs_agent.sqlite")
    db.create_session("M4 防火墙测试", session_id="sess_m4_guard")
    mem = db.load_session_working_memory("sess_m4_guard")
    apply_interpretation_to_memory(
        mem,
        InputInterpretationResult(
            raw_question="101是4.9G小区，且本次测试把 taValue>60 当作远点门限",
            utterance_kind="DECLARATIVE_FACT",
            plan_action=PlanAction.SUPPLEMENT_FACTS,
            facts_to_upsert=parse_fact_from_raw_text("101是4.9G小区", ["1_101"])[0],
            metric_notes_to_upsert=[
                MetricDefinitionNote(
                    metric_name="taValue",
                    note_kind="CUSTOM_THRESHOLD",
                    content="本次外场拉网将 taValue > 60 视为远点覆盖边界",
                    structured_params={"far_threshold": 60},
                )
            ],
        ),
        "ana_m4_1",
    )
    db.save_session_working_memory(mem)

    assert len(mem.background.active_metric_notes()) == 1
    after_hashes = {
        p.relative_to(ASSETS_ROOT).as_posix(): p.read_bytes()
        for p in sorted(ASSETS_ROOT.rglob("*"))
        if p.is_file()
    }
    assert before_hashes == after_hashes
    assert validate_knowledge_assets(ASSETS_ROOT) == []
