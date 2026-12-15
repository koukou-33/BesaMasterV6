"""BesaMaster v6.2 LangGraph 5 节点有状态环图、Agent Harness、三档复用与有界自修复综合验收套件。

覆盖：
1. 真实 LangGraph 5 节点拓扑编译、SqliteSaver 双库物理隔离与检查点零膨胀铁律（仅存 ArtifactRef）；
2. RL-1 ~ RL-6 前置/后置安全红线与四段式 ContextAssembler（<= 2,200 Tokens 预算 + 100% 保 tool_call_id 配对折叠）；
3. 端到端六轮轨迹 T1 -> T2 -> T3 -> T4 (101=4.9G, 302=2.6G) -> T5 (正交切 SPF) -> T6 (唤醒 SFN 151 + 302 纠偏 2.1G)
   （离线确定性规划 + 在线受控 {{claim:id}} LLM 双轨同构，同时覆盖 Tier-0 0-DuckDB REUSE_ONLY 与 Tier-1 REUSE_PLUS_DELTA）；
4. Cross-Plan Correlation（CROSS_PLAN_CORRELATE 跨活跃计划与归档计划联合复用与合成）；
5. Closure Gate 缺混杂因子自动回环补证（LOOPBACK_TO_PLANNER -> PASS）与超预算冻结（BUDGET_FREEZE -> PARTIAL_BUDGET）；
6. SemanticDedupGuard 前置变焦判重（同尺度 [0.5x, 2.0x] 零 I/O 拦截 vs <0.5x / >2.0x 跨量级变焦放行）；
7. Verifier max_repairs=2 自修复闭环（第 1 轮修复收敛、满 2 轮安全降级、挂高 30米 vs 伪造 30 dB 反欺骗拦截）；
8. 原生 LangGraph interrupt() / Command(resume=...) HITL 防挂载漂移、记忆保持、实时流式回调与 RUNNING/CANCELLED/FAILED 全状态落库。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.context_assembler import ContextAssembler
from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.state import PlannedToolCall, PlannerDecision, fold_and_append_messages
from srs_agent.cancel import CancellationToken, OperationCancelledError
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import (
    ArtifactRef,
    BudgetConfig,
    ComputeStatsOp,
    DrillLevel,
    EvidenceType,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.verifier import render_and_verify_direct_answer, verify_claims_against_artifacts


def _write_dual_freq_ta_and_spf_csv(
    csv_path: Path,
    *,
    include_delay_col: bool = True,
) -> Path:
    """生成支持 T1~T6 全轨迹的双小区（101_1: 4.9G 高频拉远突变 vs 302_2: 2.6G/2.1G 中频平稳）+ SPF 五条件测试集。"""
    base_cols = [
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "l2PhyCellInst",
        "domainFlag",
        "frmNum",
        "subFrmNum",
        "slotId",
        "crnti",
        "logicCellId",
        "ueLayerNum",
        "selLayerNum",
        "srsAntNum",
        "bwpId",
        "bwpReConfigFlag",
        "srsSpfSwitch",
        "isAiranActInd",
        "codeUsrSpfSw",
        "codeUsrSpfFlag",
        "spfPreSinrThd",
        "preSinrUeCurr",
        "resourceDtxStatus",
        "compFlag",
        "freqUserRbStart",
        "freqUserRbNum",
        "resourceId",
        "symIdx",
        "taValue",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        "dbgAgcGain",
        "postTaErr",
        "cheReliaRho[0]",
        "cheReliaRho[1]",
    ]
    if include_delay_col:
        base_cols.append("srsMaxTmDelay")

    rows = [",".join(base_cols)]
    tti = 1
    base_sec = 1 * 3600 + 34 * 60 + 32  # 01:34:32 起，idx=48 对应 01:34:56.000 (SFN 151)

    for idx in range(80):
        frm = 103 + idx  # idx=48 -> frm=151 (SFN 151)
        sec_tot = base_sec + (idx // 2)
        hh, rem = divmod(sec_tot, 3600)
        mm, ss = divmod(rem, 60)
        ms = 0 if (idx % 2 == 0) else 500
        wt = f"{hh:02d}:{mm:02d}:{ss:02d}.{ms:03d}"

        if idx < 20:
            rsrp_101, sinr_101 = -88.0, 16.0
            rsrp_302, sinr_302 = -82.0, 22.0
        elif idx < 38:
            step = idx - 20
            rsrp_101 = round(-88.0 - 0.70 * step, 2)
            sinr_101 = round(16.0 - 0.70 * step, 2)
            rsrp_302 = round(-82.0 - 0.70 * step, 2)
            sinr_302 = round(22.0 - 0.70 * step, 2)
        else:
            rsrp_101, sinr_101 = -101.0, 3.0
            rsrp_302, sinr_302 = -94.5, 9.5

        ta_101 = 18 if idx < 48 else 74
        ta_302 = 16
        agc_101 = 40.0 if idx < 48 else 68.0
        agc_302 = 40.0
        err_101 = 0.0 if idx < 53 else 35.0
        err_302 = 0.0
        rho_101 = 29500 if idx < 48 else 14000
        rho_302 = 29800
        # 故意让 srsMaxTmDelay 全程恒定为 24，使其在 T3 伴随突变 Top 列表中不被收录，从而精准触发 T4 Tier-1 DELTA_QUERY！
        dly_101 = 24
        dly_302 = 20

        # SPF 状态：前半段 ON，后半段部分因 codeUsrSpfSw=0 未生效 OFF
        spf_sw_101 = 1 if idx < 50 else 0
        spf_flg_101 = 1 if idx < 50 else 0

        r101 = [
            str(tti),
            "2026/10/11",
            wt,
            "1",
            "0",
            str(frm),
            "6",
            "0",
            "1001",
            "101",
            "4",
            "2",
            "4",
            "0",
            "0",
            "1",
            "1",
            str(spf_sw_101),
            str(spf_flg_101),
            "25.0",
            str(sinr_101),
            "0",
            "0",
            "0",
            "272",
            "0",
            "0",
            str(ta_101),
            str(rsrp_101),
            str(sinr_101),
            "-118.0",
            str(agc_101),
            str(err_101),
            str(rho_101),
            str(rho_101 - 200),
        ]
        if include_delay_col:
            r101.append(str(dly_101))
        rows.append(",".join(r101))
        tti += 1

        r302 = [
            str(tti),
            "2026/10/11",
            wt,
            "2",
            "0",
            str(frm),
            "6",
            "0",
            "1001",
            "302",
            "4",
            "2",
            "4",
            "0",
            "0",
            "1",
            "1",
            "1",
            "1",
            "25.0",
            str(sinr_302),
            "0",
            "0",
            "0",
            "272",
            "0",
            "0",
            str(ta_302),
            str(rsrp_302),
            str(sinr_302),
            "-118.0",
            str(agc_302),
            str(err_302),
            str(rho_302),
            str(rho_302 - 100),
        ]
        if include_delay_col:
            r302.append(str(dly_302))
        rows.append(",".join(r302))
        tti += 1

    csv_path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    return csv_path


def _assert_zero_hallucination_externally(
    rt: ToolRuntime,
    turn_res: dict[str, Any],
    *,
    active_facts: list[Any] | None = None,
) -> None:
    """在编排器外部独立二次调用 verifier.py 强校验 verified_claims、direct_answer 与 chat_summary 零幻觉。"""
    rep = turn_res["report"]
    art_map = {
        a["artifact_id"]: loaded
        for a in turn_res["artifacts"]
        if (loaded := rt.load_artifact(a["artifact_id"])) is not None
    }
    claims = [VerifiedClaim.model_validate(c) for c in (rep.get("verified_claims") or [])]
    assert verify_claims_against_artifacts(claims, art_map) == []

    if rep.get("direct_answer_template"):
        _, da_errs = render_and_verify_direct_answer(
            rep["direct_answer_template"],
            claims,
            domain_fact_texts=active_facts,
        )
        assert da_errs == [], f"direct_answer_template 核验失败: {da_errs}"

    cs = rep.get("chat_summary") or ""
    assert cs and "——" not in cs and "—" not in cs
    _, cs_errs = render_and_verify_direct_answer(
        cs,
        claims,
        domain_fact_texts=active_facts,
    )
    assert cs_errs == [], f"chat_summary 核验失败: {cs_errs}\nCS={cs}"


def test_langgraph_topology_dual_sqlite_and_zero_bloat_checkpoint(tmp_path: Path) -> None:
    """验证真实 LangGraph 5 节点拓扑、双 SQLite 物理隔离、检查点零膨胀铁律与 ContextAssembler 预算/保对折叠。"""
    csv_p = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_topo.csv")
    settings = load_settings(workspace_dir=tmp_path / "ws_topo")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_topo", display_name="拓扑验证集")
    sess = rt.db.create_session("LangGraph拓扑与检查点测试")
    mount = SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE")
    rt.db.mount_dataset(mount)

    orch = SRSOrchestrator(rt)
    expected_nodes = {
        "interpret_and_update_plan",
        "harness_planner",
        "execute_tools",
        "closure_gate",
        "synthesize_and_verify",
    }
    assert expected_nodes.issubset(set(orch.compiled_graph.nodes.keys()))

    events_seen: list[tuple[str, dict[str, Any]]] = []
    res = orch.run_turn(
        session_id=sess.session_id,
        question="这个用户的ta变化怎么样",
        event_callback=lambda ev, data: events_seen.append((ev, data)),
    )
    assert res["status"] == "COMPLETED"
    assert settings.sqlite_path.is_file()
    assert settings.checkpoint_sqlite_path.is_file()
    assert settings.sqlite_path != settings.checkpoint_sqlite_path

    # 检查实时事件流完整性与单调耗时信封
    ev_names = [e[0] for e in events_seen]
    for required_ev in ("plan_updated", "planner_decision", "tool_started", "artifact_ready", "report_ready"):
        assert required_ev in ev_names, f"缺失实时事件 {required_ev}: {ev_names}"
    assert any(d.get("has_chart_spec") is True for ev, d in events_seen if ev == "artifact_ready")

    # 检查 SqliteSaver 检查点零膨胀铁律：turn_artifacts 仅包含轻量 ArtifactRef，绝不含 summary_dict / sample_rows
    cfg = {"configurable": {"thread_id": f"{sess.session_id}:{res['analysis_id']}"}}
    snap = orch.compiled_graph.get_state(cfg)
    assert snap is not None and isinstance(snap.values, dict)
    ckpt_arts = snap.values.get("turn_artifacts") or []
    assert len(ckpt_arts) >= 3
    for item in ckpt_arts:
        dumped = item.model_dump() if isinstance(item, ArtifactRef) else dict(item)
        assert "summary_dict" not in dumped
        assert "sample_rows" not in dumped
        assert "claimable_metrics" not in dumped

    # 验证 ContextAssembler 四段式预算 <= 2200 Tokens 且保 tool_call_id 1:1 配对折叠
    long_msgs: list[dict[str, Any]] = []
    for i in range(8):
        tc_id = f"tc_long_{i}"
        long_msgs.append({"role": "assistant", "tool_calls": [{"id": tc_id, "name": "compute_stats"}]})
        long_msgs.append(
            {
                "role": "tool",
                "tool_call_id": tc_id,
                "artifact_id": f"art_{i}",
                "evidence_type": "stats_summary",
                "highlights": "X" * 400,
                "content": "Y" * 1200,
            }
        )
    folded = fold_and_append_messages(long_msgs, None)
    assert len(folded) == 16
    assert folded[1]["tool_call_id"] == "tc_long_0" and folded[1]["content"].startswith("[已落盘折叠")
    assert folded[-1]["tool_call_id"] == "tc_long_7" and not folded[-1]["content"].startswith("[已落盘折叠")

    mem = rt.db.load_session_working_memory(sess.session_id)
    assembler = ContextAssembler(
        catalog=rt.catalog,
        playbooks=orch.playbooks,
        knowledge_dir=settings.knowledge_dir,
        max_tokens=2200,
    )
    ctx_out = assembler.assemble(
        memory=mem,
        datasets=[ds],
        mounts=[mount],
        cur_scope_hash="sc_test",
        mount_config_hash=mem.mount_config_hash,
        messages=long_msgs,
    )
    assert ctx_out.estimated_tokens <= 2200
    assert "[Block 1]" in ctx_out.render_prompt()
    assert "[Block 4]" in ctx_out.render_prompt()
    orch.close()


def test_t1_to_t6_six_turn_trajectory_tier1_tier0_and_cross_plan_correlation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """核心痛点端到端回归：T1 -> T2 -> T3 -> T4 (101=4.9G, 302=2.6G, Tier-1 REUSE_PLUS_DELTA)
    -> T4b/T6 (Tier-0 0-DuckDB REUSE_ONLY) -> T5 (正交切 SPF 归档) -> T5b (CROSS_PLAN_CORRELATE 跨计划关联)
    -> T6 (唤醒 SFN 151 归档计划 + 302 链式纠偏 2.1G 零残留)。
    """
    import srs_agent.data.duckdb_session as ddb_mod

    csv_p = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_t1_t6.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_t16")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_t16", display_name="双频拉网实测")
    sess = rt.db.create_session("T1至T6六轮记忆与跨计划关联验证")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    orch = SRSOrchestrator(rt)

    # ---- T1: 全局摸底 (INIT_OR_SWITCH_PLAN / OBSERVE) ----
    r1 = orch.run_turn(session_id=sess.session_id, question="这个用户的ta变化怎么样")
    assert r1["status"] == "COMPLETED"
    assert r1["plan_action"] == "INIT_OR_SWITCH_PLAN"
    mem1 = rt.db.load_session_working_memory(sess.session_id)
    assert mem1.active_plan is not None
    plan_ta_id = mem1.active_plan.plan_id
    assert mem1.active_plan.focus.stage.value == "OBSERVE"
    assert mem1.active_plan.focus.target_metrics == ["taValue"]

    # ---- T2: 局部时间窗定界与非对称突变检测 (NARROW_SCOPE / LOCALIZE) ----
    r2 = orch.run_turn(
        session_id=sess.session_id,
        question="01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的",
    )
    assert r2["status"] == "COMPLETED"
    assert r2["plan_action"] == "NARROW_SCOPE"
    assert r2["intent"]["primary_intent"] == "ANOMALY_DIAGNOSE"
    mem2 = rt.db.load_session_working_memory(sess.session_id)
    assert mem2.active_plan is not None and mem2.active_plan.plan_id == plan_ta_id
    assert mem2.active_plan.focus.stage.value == "LOCALIZE"
    assert mem2.active_plan.focus.wall_time_range == ("01:34:54", "01:34:56")
    assert any(ev.sfn == 151 for ev in mem2.active_plan.focus.known_events)

    # ---- T3: 锚定 SFN 151 因果深挖 (DEEPEN_INVESTIGATION / CAUSAL_DEEP_DIVE) ----
    r3 = orch.run_turn(
        session_id=sess.session_id,
        question="Sfn 151这次突变有什么关联指标一起变化了吗能说明什么问题",
    )
    assert r3["status"] == "COMPLETED"
    assert r3["plan_action"] == "DEEPEN_INVESTIGATION"
    assert r3["intent"]["primary_intent"] == "METRIC_COUPLING"
    mem3 = rt.db.load_session_working_memory(sess.session_id)
    assert mem3.active_plan is not None and mem3.active_plan.plan_id == plan_ta_id
    assert mem3.active_plan.focus.stage.value == "CAUSAL_DEEP_DIVE"
    assert mem3.active_plan.focus.event_anchor is not None and mem3.active_plan.focus.event_anchor.sfn == 151
    assert mem3.active_plan.focus.wall_time_range == ("01:34:41", "01:35:06")
    assert any(
        h.hypothesis_id == "H1_LINK_BUDGET_THRESHOLD_COLLAPSE" and h.status.value == "CONFIRMED"
        for h in mem3.active_plan.hypothesis_ledger
    )

    # ---- T4: 补充双频背景事实 "101是4.9G小区，302是2.6G小区" ----
    # 因 srsMaxTmDelay 存在于 CSV 且尚未被 T3 覆盖，本轮命中 Tier-1 REUSE_PLUS_DELTA：
    # 复用 T3 因果主产物 + 仅在锁定窗口派发 1 次增量 compute_stats(SUMMARY)，绝不退化为全时段 METRIC_OBSERVE！
    orig_open_ddb = ddb_mod.open_session_duckdb
    ddb_opens_t4 = 0

    def _counting_open_ddb(*args: Any, **kwargs: Any):
        nonlocal ddb_opens_t4
        ddb_opens_t4 += 1
        return orig_open_ddb(*args, **kwargs)

    monkeypatch.setattr("srs_agent.tools.compute_stats.open_session_duckdb", _counting_open_ddb)

    r4 = orch.run_turn(session_id=sess.session_id, question="101是4.9G小区，302是2.6G小区")
    assert r4["status"] == "COMPLETED"
    assert r4["plan_action"] == "SUPPLEMENT_FACTS"
    assert r4["intent"]["primary_intent"] == "METRIC_COUPLING"
    mem4 = rt.db.load_session_working_memory(sess.session_id)
    assert mem4.active_plan is not None and mem4.active_plan.plan_id == plan_ta_id
    assert mem4.active_plan.focus.stage.value == "HYPOTHESIS_REFINEMENT"
    # 核心防退化硬断言（不变量 I1 & I2）
    assert mem4.active_plan.focus.event_anchor is not None and mem4.active_plan.focus.event_anchor.sfn == 151
    assert mem4.active_plan.focus.wall_time_range == ("01:34:41", "01:35:06")
    assert mem4.background.entity_profiles["cell"]["101_1"]["band"] == "4.9GHz"
    assert mem4.background.entity_profiles["cell"]["302_2"]["band"] == "2.6GHz"

    tm4 = rt.db.get_turn_metrics(r4["analysis_id"])
    assert tm4 is not None
    assert tm4["reused_artifact_cnt"] >= 2
    assert tm4["total_steps"] <= 1  # Tier-1 最多 1 次窄窗增量补查，绝不重跑全套扫描
    assert ddb_opens_t4 <= 1

    assert "4.9GHz" in r4["report"]["rendered_markdown"]
    assert "2.6GHz" in r4["report"]["rendered_markdown"]
    assert "4.9GHz" in r4["report"]["chat_summary"]
    _assert_zero_hallucination_externally(rt, r4, active_facts=mem4.background.active_facts())

    # ---- T5: 正交话题切换至全时段 SPF 特性审计 (INIT_OR_SWITCH_PLAN，原 TA 计划无损归档) ----
    r5 = orch.run_turn(
        session_id=sess.session_id,
        question="先看下整份数据的SPF特性生效比例和未生效原因",
    )
    assert r5["status"] == "COMPLETED"
    assert r5["plan_action"] == "INIT_OR_SWITCH_PLAN"
    assert r5["intent"]["primary_intent"] == "FEATURE_AUDIT"
    mem5 = rt.db.load_session_working_memory(sess.session_id)
    assert mem5.active_plan is not None and mem5.active_plan.plan_id != plan_ta_id
    assert mem5.active_plan.focus.wall_time_range is None
    assert any(p.plan_id == plan_ta_id and p.status == "PAUSED" for p in mem5.archived_plans)
    # M1 背景事实跨计划 100% 保留
    assert mem5.background.entity_profiles["cell"]["101_1"]["band"] == "4.9GHz"

    # ---- T5b: 跨计划关联分析 (CROSS_PLAN_CORRELATE: 当前 SPF 计划 × 归档 SFN 151 TA 计划) ----
    r5_corr = orch.run_turn(
        session_id=sess.session_id,
        question="把当前SPF未生效问题跟刚才SFN 151的TA突变关联起来看，有关系吗",
    )
    assert r5_corr["status"] == "COMPLETED"
    assert r5_corr["plan_action"] == "CROSS_PLAN_CORRELATE"
    mem5_corr = rt.db.load_session_working_memory(sess.session_id)
    assert mem5_corr.active_plan is not None
    assert plan_ta_id in mem5_corr.active_plan.linked_plan_ids
    tm5_corr = rt.db.get_turn_metrics(r5_corr["analysis_id"])
    assert tm5_corr is not None and tm5_corr["reused_artifact_cnt"] >= 2
    assert "跨计划" in r5_corr["report"]["direct_answer"]
    _assert_zero_hallucination_externally(rt, r5_corr, active_facts=mem5_corr.background.active_facts())

    # ---- T6: 自动重激活归档 SFN 151 计划 + 302 小区链式纠偏 2.6GHz -> 2.1GHz (Tier-0 0-DuckDB REUSE_ONLY) ----
    ddb_opens_t4 = 0
    r6 = orch.run_turn(
        session_id=sess.session_id,
        question="回到刚才SFN 151那个TA突变，更正一下302是2.1G小区，重新评估下结论",
    )
    assert r6["status"] == "COMPLETED"
    mem6 = rt.db.load_session_working_memory(sess.session_id)
    assert mem6.active_plan is not None and mem6.active_plan.plan_id == plan_ta_id
    assert mem6.active_plan.focus.event_anchor is not None and mem6.active_plan.focus.event_anchor.sfn == 151
    assert mem6.active_plan.focus.wall_time_range == ("01:34:41", "01:35:06")

    # 验证 Tier-0 0-DuckDB REUSE_ONLY：所有核验列在 T3+T4 已覆盖，T6 0 次工具执行、0 次 DuckDB 查询！
    tm6 = rt.db.get_turn_metrics(r6["analysis_id"])
    assert tm6 is not None
    assert tm6["total_steps"] == 0
    assert tm6["reused_artifact_cnt"] >= 2
    assert ddb_opens_t4 == 0

    # 验证 superseded_by 纠错链与 2.6GHz 零残留
    facts_302 = [f for f in mem6.background.domain_facts if f.fact_key == "cell:302_2:band"]
    assert len(facts_302) == 2
    old_f = next(f for f in facts_302 if f.value == "2.6GHz")
    new_f = next(f for f in facts_302 if f.value == "2.1GHz")
    assert old_f.status == "SUPERSEDED" and old_f.superseded_by == new_f.fact_id
    assert new_f.status == "ACTIVE"
    assert "2.1GHz" in r6["report"]["direct_answer"]
    assert "2.6G" not in r6["report"]["direct_answer"]
    assert "2.6G" not in r6["report"]["chat_summary"]
    _assert_zero_hallucination_externally(rt, r6, active_facts=mem6.background.active_facts())
    orch.close()


def test_online_llm_t4_band_fusion_and_max_repairs_self_repair_loop(tmp_path: Path) -> None:
    """验证在线 LLM 双轨 T4 频段融合、max_repairs=2 自修复收敛、满 2 轮安全回退及 30米 vs 30 dB 反欺骗防线。"""
    csv_p = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_repair.csv", include_delay_col=False)
    settings = load_settings(workspace_dir=tmp_path / "ws_rep")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_p)], settings=settings, db=rt.db, dataset_id="ds_rep", display_name="自修复测试集")

    # 1) Case A: 首轮故意注入未核验裸数字 "19.88 dB" + 反欺骗测试 "30 dB"，第 1 次自修复后原地修正为合法 {{claim:cX}}
    class _SelfRepairingLLM:
        is_live = True

        def __init__(self) -> None:
            self.synth_calls = 0

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt:
                if "4.9G" in user_prompt:
                    return {
                        "utterance_kind": "DECLARATIVE_FACT",
                        "plan_action": "SUPPLEMENT_FACTS",
                        "primary_intent": "METRIC_COUPLING",
                        "confidence": 0.98,
                    }
                return {"primary_intent": "METRIC_COUPLING", "confidence": 0.96}

            self.synth_calls += 1
            payload = json.loads(user_prompt)
            c0 = payload["claim_table"][0]["claim_id"]
            c1 = payload["claim_table"][1]["claim_id"]

            if not payload.get("repair_attempt"):
                # 初稿：4.9G / 2.6G / 挂高30米 合法豁免，但故意夹带幻觉统计值 "19.88 dB" 与反欺骗伪造 "30 dB"！
                return {
                    "report_markdown": (
                        "**一、双频物理背景与实测融合**\n"
                        f"- 101小区为 4.9G 频段（天线挂高30米），302小区为 2.6G 频段；锚点跳变 {{{{claim:{c0}}}}} → {{{{claim:{c1}}}}}，"
                        "模型幻觉编造平均 RSRP 恶化 19.88 dB 且伪造增益差 30 dB。"
                    ),
                    "chat_summary": f"**结论**：101小区(4.9G) 跳变 {{{{claim:{c0}}}}}→{{{{claim:{c1}}}}}，臆造恶化 19.88 dB。",
                }

            # 第 1 轮自修复：确认收到针对 '19.88' 与 '30' (30 dB) 的结构化诊断并删除违规数字
            offending = {d["offending_token"] for d in payload["verifier_diagnostics"]}
            assert "19.88" in offending
            assert "30" in offending  # "挂高30米" 被豁免，但 "30 dB" 被反欺骗守卫精准拦截！
            return {
                "report_markdown": (
                    "**一、双频物理背景与实测融合**\n"
                    f"- 101小区为 4.9G 高频载波（天线挂高30米），302小区为 2.6G 中频载波；"
                    f"锁定 SFN 151 窗口内 `taValue` 由 {{{{claim:{c0}}}}} 跳变至 {{{{claim:{c1}}}}}，物理机理完全闭合。"
                ),
                "chat_summary": (
                    "**双频复核结论**：\n"
                    f"- 101小区(4.9G, 挂高30米) 较 302小区(2.6G) 路损更高，`taValue` {{{{claim:{c0}}}}}→{{{{claim:{c1}}}}}"
                ),
            }

    sess_a = rt.db.create_session("自修复收敛会话")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_a.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    # 先跑离线 T3 建立 SFN 151 因果产物与挂高背景，再用在线 _SelfRepairingLLM 跑 T4
    orch_seed = SRSOrchestrator(rt)
    orch_seed.run_turn(
        session_id=sess_a.session_id,
        question="101小区天线挂高30米，单用户两小区拉远，一个小区TA突变另一小区不变，是什么导致了变化",
    )
    orch_seed.close()

    repair_events: list[dict[str, Any]] = []
    llm_repair = _SelfRepairingLLM()
    orch_rep = SRSOrchestrator(rt, llm_client=llm_repair)  # type: ignore[arg-type]
    r_t4_ok = orch_rep.run_turn(
        session_id=sess_a.session_id,
        question="101是4.9G小区，302是2.6G小区",
        event_callback=lambda ev, d: repair_events.append(d) if ev == "verifier_repair" else None,
    )
    assert r_t4_ok["status"] == "COMPLETED"
    assert r_t4_ok["report"]["output_mode"] == "CONCLUSIVE"
    assert (r_t4_ok.get("metadata") or {}).get("llm_synthesis_used") is True
    assert len(repair_events) == 1 and repair_events[0]["attempt"] == 1
    tm_ok = rt.db.get_turn_metrics(r_t4_ok["analysis_id"])
    assert tm_ok is not None and tm_ok["verifier_repairs"] == 1 and tm_ok["total_steps"] == 0
    assert "19.88" not in r_t4_ok["report"]["direct_answer"]
    assert "30 dB" not in r_t4_ok["report"]["direct_answer"]
    assert "4.9G" in r_t4_ok["report"]["direct_answer"] and "挂高30米" in r_t4_ok["report"]["direct_answer"]
    mem_a = rt.db.load_session_working_memory(sess_a.session_id)
    _assert_zero_hallucination_externally(rt, r_t4_ok, active_facts=mem_a.background.active_facts())
    orch_rep.close()

    # 2) Case B: 连续 2 轮顽固输出幻觉裸数字 "77.77 dB" -> 严格有界 2 次修复后无缝降级至确定性双层模板
    class _StubbornHallucinatingLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt:
                return {"utterance_kind": "DECLARATIVE_FACT", "plan_action": "SUPPLEMENT_FACTS", "confidence": 0.95}
            payload = json.loads(user_prompt)
            c0 = payload["claim_table"][0]["claim_id"]
            return {
                "report_markdown": f"**一、错误报告**\n- 指标 {{{{claim:{c0}}}}}，顽固编造损耗 77.77 dB。",
                "chat_summary": f"- 指标 {{{{claim:{c0}}}}}，顽固编造 77.77 dB。",
            }

    orch_stub = SRSOrchestrator(rt, llm_client=_StubbornHallucinatingLLM())  # type: ignore[arg-type]
    r_stub = orch_stub.run_turn(session_id=sess_a.session_id, question="101是4.9G小区，302是2.6G小区")
    assert r_stub["status"] == "COMPLETED"
    assert r_stub["report"]["output_mode"] == "CONCLUSIVE"
    assert (r_stub.get("metadata") or {}).get("llm_synthesis_used") is False
    tm_stub = rt.db.get_turn_metrics(r_stub["analysis_id"])
    assert tm_stub is not None and tm_stub["verifier_repairs"] == 2
    assert "77.77" not in r_stub["report"]["direct_answer"]
    assert "77.77" not in r_stub["report"]["chat_summary"]
    _assert_zero_hallucination_externally(rt, r_stub, active_facts=mem_a.background.active_facts())
    orch_stub.close()


def test_closure_gate_self_loop_remediation_budget_freeze_and_zoom_dedup(tmp_path: Path) -> None:
    """验证 MT03 Closure Gate 缺混杂因子自动回环补证、PARTIAL_BUDGET 预算冻结及 SemanticDedupGuard 变焦判重。"""
    csv_a = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_ab_a.csv", include_delay_col=False)
    csv_b = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_ab_b.csv", include_delay_col=False)
    settings = load_settings(workspace_dir=tmp_path / "ws_gate")
    rt = ToolRuntime(settings)
    ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_ga", display_name="基线A")
    ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, dataset_id="ds_gb", display_name="候选B")

    sess_ab = rt.db.create_session("MT03门禁回环测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_ab.session_id, dataset_id=ds_a.dataset_id, role_arm="A"))
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_ab.session_id, dataset_id=ds_b.dataset_id, role_arm="B"))

    # 1) MT03: 首轮故意漏掉 check_confounders，验证 closure_gate 返回 LOOPBACK_TO_PLANNER 并自动补齐！
    def _faulty_first_round_hook(ctx: dict[str, Any]) -> PlannerDecision | None:
        if ctx["planner_rounds"] == 0:
            ds_ids = ctx["target_ds_ids"]
            metrics = ctx["metrics"]
            sc = ctx["scope"]
            return PlannerDecision(
                mode="DISPATCH_TOOLS",
                tool_calls=[
                    PlannedToolCall(
                        call_id="tc_inj_1",
                        tool_name="inspect_schema",
                        dataset_ids=ds_ids,
                        scope_override=sc,
                        expected_evidence=EvidenceType.SCHEMA_OVERVIEW,
                    ),
                    PlannedToolCall(
                        call_id="tc_inj_2",
                        tool_name="compute_stats",
                        op=ComputeStatsOp.COMPARE_GROUPS.value,
                        dataset_ids=ds_ids,
                        metrics=metrics,
                        scope_override=sc,
                        expected_evidence=EvidenceType.GROUP_COMPARISON,
                    ),
                    PlannedToolCall(
                        call_id="tc_inj_3",
                        tool_name="render_chart",
                        op="cdf",
                        dataset_ids=ds_ids,
                        metrics=[metrics[0]],
                        scope_override=sc,
                        expected_evidence=EvidenceType.CDF_CHART,
                    ),
                ],
                reasoning_brief="故障注入：首轮故意省略 confounder_check",
                ui_step_label="执行首轮 A/B 对比（省略混杂核查）",
            )
        if ctx["planner_rounds"] == 1 and not (ctx.get("gate_outcome") or {}).get("verdict"):
            return PlannerDecision(mode="FINISH", reasoning_brief="提交首轮门禁验收")
        return None

    gate_events: list[dict[str, Any]] = []
    orch_loop = SRSOrchestrator(rt, planner_hook=_faulty_first_round_hook)
    res_loop = orch_loop.run_turn(
        session_id=sess_ab.session_id,
        question="对比A组和B组两个版本的usrRsrp与srsUeNiDb性能差异",
        event_callback=lambda ev, d: gate_events.append(d) if ev == "gate_loopback" else None,
    )
    assert res_loop["status"] == "COMPLETED"
    assert res_loop["report"]["output_mode"] == "CONCLUSIVE"
    assert len(gate_events) == 1
    assert "confounder_check" in gate_events[0]["missing_evidence"]
    assert any(a["evidence_type"] == "confounder_check" for a in res_loop["artifacts"])
    tm_loop = rt.db.get_turn_metrics(res_loop["analysis_id"])
    assert tm_loop is not None and tm_loop["gate_loopbacks"] == 1
    orch_loop.close()

    # 2) PARTIAL_BUDGET 预算冻结测试：设置 max_steps=1 执行多步剧本，验证保留已核验断言并披露未完缺口
    sess_bgt = rt.db.create_session("预算冻结测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_bgt.session_id, dataset_id=ds_a.dataset_id, role_arm="A"))
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_bgt.session_id, dataset_id=ds_b.dataset_id, role_arm="B"))

    def _one_step_hook(ctx: dict[str, Any]) -> PlannerDecision | None:
        if ctx["planner_rounds"] == 0:
            return PlannerDecision(
                mode="DISPATCH_TOOLS",
                tool_calls=[
                    PlannedToolCall(
                        call_id="tc_bgt_1",
                        tool_name="inspect_schema",
                        dataset_ids=ctx["target_ds_ids"],
                        scope_override=ctx["scope"],
                        expected_evidence=EvidenceType.SCHEMA_OVERVIEW,
                    )
                ],
                reasoning_brief="仅执行 1 步触发 max_steps=1 冻结",
            )
        return PlannerDecision(mode="FINISH", reasoning_brief="进入门禁触发冻结")

    orch_bgt = SRSOrchestrator(rt, budget=BudgetConfig(max_steps=1), planner_hook=_one_step_hook)
    res_bgt = orch_bgt.run_turn(
        session_id=sess_bgt.session_id,
        question="对比A组和B组两个版本的usrRsrp差异",
    )
    assert res_bgt["status"] == "PARTIAL_BUDGET"
    assert res_bgt["report"]["output_mode"] == "PARTIAL_BUDGET"
    assert len(res_bgt["report"]["verified_claims"]) >= 1
    assert any("冻结未完缺口" in b for b in res_bgt["report"]["boundary_and_gaps"])
    orch_bgt.close()

    # 3) SemanticDedupGuard 前置变焦判重：同窗口重复调用被零 I/O 拦截，而 <0.5x 局部缩窗变焦合法放行
    sess_zoom = rt.db.create_session("变焦判重测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_zoom.session_id, dataset_id=ds_a.dataset_id, role_arm="SINGLE"))

    def _zoom_dedup_hook(ctx: dict[str, Any]) -> PlannerDecision | None:
        if ctx["planner_rounds"] == 0:
            full_sc = ScopeFilter(slot_range=(2000, 3600))  # 1600 slots
            dup_sc = ScopeFilter(slot_range=(2000, 3500))   # 1500 slots (~0.94x -> 必须被拦截!)
            zoom_sc = ScopeFilter(slot_range=(2900, 3100))  # 200 slots (0.125x < 0.5x -> 合法下钻放行!)
            return PlannerDecision(
                mode="DISPATCH_TOOLS",
                tool_calls=[
                    PlannedToolCall(
                        call_id="tc_z1",
                        tool_name="compute_stats",
                        op=ComputeStatsOp.SUMMARY.value,
                        dataset_ids=ctx["target_ds_ids"],
                        metrics=["taValue"],
                        drill_level=DrillLevel.CELL,
                        scope_override=full_sc,
                        expected_evidence=EvidenceType.STATS_SUMMARY,
                    ),
                    PlannedToolCall(
                        call_id="tc_z2_dup",
                        tool_name="compute_stats",
                        op=ComputeStatsOp.SUMMARY.value,
                        dataset_ids=ctx["target_ds_ids"],
                        metrics=["taValue"],
                        drill_level=DrillLevel.CELL,
                        scope_override=dup_sc,
                        expected_evidence=EvidenceType.STATS_SUMMARY,
                    ),
                    PlannedToolCall(
                        call_id="tc_z3_zoom",
                        tool_name="compute_stats",
                        op=ComputeStatsOp.SUMMARY.value,
                        dataset_ids=ctx["target_ds_ids"],
                        metrics=["taValue"],
                        drill_level=DrillLevel.CELL,
                        scope_override=zoom_sc,
                        expected_evidence=EvidenceType.STATS_SUMMARY,
                    ),
                ],
                reasoning_brief="测试同尺度拦截与跨量级变焦放行",
            )
        if ctx["planner_rounds"] == 1:
            # 补齐其余观测目标以便通过门禁
            return None
        return None

    orch_zoom = SRSOrchestrator(rt, planner_hook=_zoom_dedup_hook)
    res_zoom = orch_zoom.run_turn(session_id=sess_zoom.session_id, question="看看taValue变化")
    assert res_zoom["status"] == "COMPLETED"
    stats_produced = [a for a in res_zoom["artifacts"] if a["evidence_type"] == "stats_summary"]
    # tc_z1 与 tc_z3_zoom 执行产出 2 份 stats_summary，而 tc_z2_dup 被前置判重零 I/O 拦截！
    assert len(stats_produced) == 2
    orch_zoom.close()


def test_hitl_interrupt_resume_drift_memory_preservation_and_aborted_turn_persistence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 MT05 LangGraph interrupt/resume 挂载漂移拦截与记忆保持，以及 CANCELLED / FAILED 脱敏落库（不变量 I5）。"""
    csv_a = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_hitl_a.csv", include_delay_col=False)
    csv_b = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_hitl_b.csv", include_delay_col=False)
    settings = load_settings(workspace_dir=tmp_path / "ws_hitl")
    rt = ToolRuntime(settings)
    ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_ha", display_name="拉网单集A")
    ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, dataset_id="ds_hb", display_name="新增对照B")

    sess = rt.db.create_session("MT05挂起恢复与异常隔离测试")
    rt.db.mount_dataset(
        SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_a.dataset_id, role_arm="SINGLE", alias_in_session="初版别名")
    )
    orch = SRSOrchestrator(rt)

    # Step 1: 先声明背景事实 "测试终端是车载拉网CPE" 并完成首轮
    r_fact = orch.run_turn(session_id=sess.session_id, question="测试终端是车载拉网CPE，看下taValue分布")
    assert r_fact["status"] == "COMPLETED"
    mem_before = rt.db.load_session_working_memory(sess.session_id)
    assert any("车载拉网CPE" in str(f.value) for f in mem_before.background.active_facts())
    ver_before = mem_before.memory_version

    # Step 2: 单集挂载下问 "对比两份数据的NI差异" -> 触发原生 interrupt() WAITING_HITL
    hitl_events: list[dict[str, Any]] = []
    r_hitl = orch.run_turn(
        session_id=sess.session_id,
        question="对比两份数据的NI差异",
        event_callback=lambda ev, d: hitl_events.append(d) if ev == "hitl_interrupt" else None,
    )
    assert r_hitl["status"] == "WAITING_HITL"
    assert len(hitl_events) == 1
    tid_hitl = r_hitl["analysis_id"]
    # 不变量 I5：WAITING_HITL 未完结轮次严禁篡改已提交工作记忆版本
    assert rt.db.load_session_working_memory(sess.session_id).memory_version == ver_before

    # Branch B (先测仅改会话别名，mount_config_hash 不变 -> 原地唤醒检查点完成且保留 "车载拉网CPE" 记忆)
    rt.db.mount_dataset(
        SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_a.dataset_id, role_arm="SINGLE", alias_in_session="更新后的展示别名")
    )
    r_resumed = orch.resume_turn(analysis_id=tid_hitl, user_choice="confirm_all")
    assert r_resumed["status"] == "COMPLETED"
    mem_after_resume = rt.db.load_session_working_memory(sess.session_id)
    assert any("车载拉网CPE" in str(f.value) for f in mem_after_resume.background.active_facts())

    # Branch A: 再次挂起一轮并在挂起期间新增挂载 ds_b -> /resume 必须检出 MOUNT_DRIFT_DETECTED
    r_hitl2 = orch.run_turn(session_id=sess.session_id, question="对比两份数据的NI差异")
    assert r_hitl2["status"] == "WAITING_HITL"
    rt.db.mount_dataset(
        SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_b.dataset_id, role_arm="B", enabled=True)
    )
    r_drift = orch.resume_turn(analysis_id=r_hitl2["analysis_id"], user_choice="confirm_all")
    assert r_drift["status"] == "MOUNT_DRIFT_DETECTED"

    # Step 3: 取消轮次落库 CANCELLED + 原样重抛 OperationCancelledError + 不污染记忆
    ver_pre_cancel = rt.db.load_session_working_memory(sess.session_id).memory_version
    tok_cancel = CancellationToken()
    tok_cancel.cancel("测试主动取消落库")
    with pytest.raises(OperationCancelledError):
        orch.run_turn(
            session_id=sess.session_id,
            analysis_id="ana_cancelled_01",
            question="101是3.5G小区，看看usrRsrp变化",
            cancel_token=tok_cancel,
        )
    cancelled_row = rt.db.get_turn("ana_cancelled_01")
    assert cancelled_row is not None and cancelled_row["status"] == "CANCELLED"
    assert cancelled_row["stop_reason"] == "USER_CANCELLED"
    assert rt.db.load_session_working_memory(sess.session_id).memory_version == ver_pre_cancel

    # Step 4: 运行时未预期异常 -> 敏感凭据脱敏后持久化 status='FAILED'，且不污染记忆
    def _boom_node(*args: Any, **kwargs: Any):
        raise RuntimeError("upstream crash with api_key=sk-proj1234567890abcdef and password=supersecret")

    monkeypatch.setattr("srs_agent.agent.harness_nodes.execute_tools_node", _boom_node)
    orch_fail = SRSOrchestrator(rt)
    with pytest.raises(RuntimeError):
        orch_fail.run_turn(
            session_id=sess.session_id,
            analysis_id="ana_failed_01",
            question="看看taValue变化",
        )
    failed_row = rt.db.get_turn("ana_failed_01")
    assert failed_row is not None and failed_row["status"] == "FAILED"
    assert "sk-proj1234567890abcdef" not in failed_row["error_message"]
    assert "supersecret" not in failed_row["error_message"]
    assert "***MASKED" in failed_row["error_message"]
    tm_fail = rt.db.get_turn_metrics("ana_failed_01")
    assert tm_fail is not None and tm_fail["turn_status"] == "FAILED"
    assert rt.db.load_session_working_memory(sess.session_id).memory_version == ver_pre_cancel

    orch_fail.close()
    orch.close()
