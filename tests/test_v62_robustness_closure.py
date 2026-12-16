"""BesaMaster v6.2 V-51 鲁棒性收口 3 项隐蔽缺陷回归测试套件（ROB-01 / POL-01 / ROB-02）。

1. ROB-01：全 NULL 指标列被 ETL 稀疏裁剪后，端到端查询与 SCATTER/CDF/HEATMAP 绘图零 BinderException 崩溃；
2. POL-01：确定性方向极性核验（从低值降至高值、从高值升至低值、大小关系反转、有符号差值与增减动词矛盾）拦截 + Loop 3 自修复闭环 + 合成 Prompt 反迎合规则；
3. ROB-02：20 轮长会话 `langgraph_checkpoints.sqlite` 轮末裁剪 + 滑动窗口控容（< 1.5 MB 且已完结线程<=3、writes=0），同时 100% 保护挂起的 `WAITING_HITL` 检查点可正常恢复。
"""

from __future__ import annotations

import csv
import json
import sqlite3
from pathlib import Path
from typing import Any

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import (
    ChartType,
    SessionDatasetMount,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_render_chart
from srs_agent.verifier import (
    diagnose_template_against_claims,
    render_and_verify_direct_answer,
)

from test_v62_langgraph_harness import _write_dual_freq_ta_and_spf_csv


# =====================================================================
# ROB-01: 全 NULL 指标列被 ETL 裁剪后，绘图与端到端诊断零 BinderException
# =====================================================================


def test_rob01_all_null_pruned_metric_columns_no_binder_crash(tmp_path: Path) -> None:
    """F5_EMPTY_AND_ALLNULL：CSV 中 taValue/usrRsrp/srsUeNiDb/preSinr 全为空被 ETL 裁剪后，绘图与问答均 0 崩溃。"""
    csv_path = tmp_path / "NR_SRS_all_null_metrics.csv"
    headers = [
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "taValue",
        "usrRsrp",
        "srsUeNiDb",
        "preSinr",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for i in range(20):
            w.writerow([i + 1, "2026/12/15", f"01:35:{i:02d}.000", 100 + i, 9, 0, 101, 1, 12345, "", "", "", ""])

    settings = load_settings(workspace_dir=tmp_path / "ws_rob01")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_null", display_name="全空指标数据")

    # 直接验证 SCATTER / CDF / HEATMAP 三类图表工具均不抛 BinderException
    for ct in (ChartType.SCATTER, ChartType.CDF, ChartType.HEATMAP):
        art = run_render_chart(rt, chart_type=ct, dataset_ids=[ds.dataset_id], metric="taValue")
        assert art.row_count == 0
        assert art.limitations and "全为空" in art.limitations[0]
        assert art.summary_dict["series_count"] == 0

    # 端到端完整问句验证
    sess = rt.db.create_session("ROB01_Session")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)
    res = orch.run_turn(session_id=sess.session_id, question="看看 taValue 和 usrRsrp 的变化趋势")
    orch.close()
    assert res["status"] in ("COMPLETED", "COMPLETED_FACT_ONLY"), f"不应崩溃，实际: {res}"
    assert res["report"]["direct_answer"]


# =====================================================================
# POL-01: 方向极性反转核验与 Loop 3 自修复闭环
# =====================================================================


def test_pol01_directional_polarity_verifier_and_self_healing_repair(tmp_path: Path) -> None:
    """验证确定性极性核验器精确拦截 '从 1.75 降至 3.25' 并触发 Verify-Repair 自修复纠偏。"""
    claims = [
        VerifiedClaim(claim_id="c1", claim_text="A组 suRank", artifact_id="a1", metric_path="$.a.suRank", value=1.75, unit="", evidence_kind="fact"),
        VerifiedClaim(claim_id="c2", claim_text="B组 suRank", artifact_id="a1", metric_path="$.b.suRank", value=3.25, unit="", evidence_kind="fact"),
        VerifiedClaim(claim_id="c3", claim_text="A组 MCS", artifact_id="a1", metric_path="$.a.mcs", value=17.0, unit="", evidence_kind="fact"),
        VerifiedClaim(claim_id="c4", claim_text="B组 MCS", artifact_id="a1", metric_path="$.b.mcs", value=22.0, unit="", evidence_kind="fact"),
        VerifiedClaim(claim_id="c5", claim_text="A组 谱效", artifact_id="a1", metric_path="$.a.se", value=20.0, unit="bps/Hz", evidence_kind="fact"),
        VerifiedClaim(claim_id="c6", claim_text="B组 谱效", artifact_id="a1", metric_path="$.b.se", value=30.0, unit="bps/Hz", evidence_kind="fact"),
        VerifiedClaim(claim_id="c7", claim_text="谱效差值", artifact_id="a1", metric_path="$.ab.se.delta", value=10.0, unit="bps/Hz", evidence_kind="fact"),
        VerifiedClaim(claim_id="c8", claim_text="RSRP差值", artifact_id="a1", metric_path="$.ab.rsrp.delta", value=-6.5, unit="dB", evidence_kind="fact"),
    ]

    # 1. 精确复现报告中的真实 DeepSeek 错误原文
    bad_tpl = (
        "吞吐下降主因是调度阶数降低：suRank 从 {{claim:c1}} 降至 {{claim:c2}}，"
        "MCS 从 {{claim:c3}} 降至 {{claim:c4}}，谱效从 {{claim:c5}} 降至 {{claim:c6}}。"
    )
    diag = diagnose_template_against_claims(bad_tpl, claims)
    assert diag["is_valid"] is False
    assert len(diag["polarity_errors"]) == 3
    assert all(d["error_kind"] == "DIRECTIONAL_POLARITY_REVERSAL" for d in diag["diagnostics"])

    _, direct_errs = render_and_verify_direct_answer(bad_tpl, claims)
    assert len(direct_errs) == 3

    # 2. 反向、大小关系与有符号差值矛盾均被精准捕获
    assert diagnose_template_against_claims("谱效由 {{claim:c6}} 升至 {{claim:c5}}。", claims)["is_valid"] is False
    assert diagnose_template_against_claims("B组 {{claim:c2}} 低于 A组 {{claim:c1}}。", claims)["is_valid"] is False
    assert diagnose_template_against_claims("A组 {{claim:c1}} 高于 B组 {{claim:c2}}。", claims)["is_valid"] is False
    assert diagnose_template_against_claims("谱效下降了 {{claim:c7}}。", claims)["is_valid"] is False
    assert diagnose_template_against_claims("RSRP 上升了 {{claim:c8}}。", claims)["is_valid"] is False

    # 3. 正确方向与否定纠偏句 0 误报
    good_tpl = (
        "实测未下降，反而上升：suRank 从 {{claim:c1}} 升至 {{claim:c2}}，"
        "MCS 从 {{claim:c3}} 提高至 {{claim:c4}}，谱效由 {{claim:c5}} 上升至 {{claim:c6}}（提升了 {{claim:c7}}），"
        "且 B组 {{claim:c2}} 高于 A组 {{claim:c1}}，RSRP 下降了 {{claim:c8}}。"
    )
    good_diag = diagnose_template_against_claims(good_tpl, claims)
    assert good_diag["is_valid"] is True, f"合法方向表述不应误报: {good_diag['errors']}"

    # 4. 端到端 Loop 3 Verify-Repair 自修复验证
    csv_path = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_pol01.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_pol01")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_pol01", display_name="POL01数据")
    sess = rt.db.create_session("POL01_Repair")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    synth_calls: list[dict[str, Any]] = []

    class _SycophanticThenFixedLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                return {
                    "utterance_kind": "QUESTION",
                    "plan_action": "INIT_OR_SWITCH_PLAN",
                    "primary_intent": "METRIC_OBSERVE",
                    "target_metrics": ["taValue"],
                    "confidence": 0.95,
                }
            payload = json.loads(user_prompt)
            synth_calls.append({"sys": system_prompt, "payload": payload})
            num_claims = [
                c
                for c in payload.get("claim_table", [])
                if isinstance(c.get("value"), (int, float))
            ]
            # 找两个数值不等的 claim (lo < hi)
            if not num_claims:
                # 兼容精简修复载荷中仅带字符串 v 的情况
                c_lo_id = payload.get("claim_table", [{}])[0].get("claim_id", "c1")
                c_hi_id = payload.get("claim_table", [{}, {}])[1].get("claim_id", "c2")
            else:
                num_claims.sort(key=lambda x: float(x["value"]))
                c_lo_id = num_claims[0]["claim_id"]
                c_hi_id = num_claims[-1]["claim_id"]

            if len(synth_calls) == 1:
                assert "严禁迎合用户错误前提" in system_prompt
                # 首轮故意迎合错误前提：低值 -> 降至 -> 高值
                return {
                    "report_markdown": f"**一、观测结论**\n- 实测数值从 {{{{claim:{c_lo_id}}}}} 降至 {{{{claim:{c_hi_id}}}}}。",
                    "chat_summary": f"- 实测指标从 {{{{claim:{c_lo_id}}}}} 升至 {{{{claim:{c_hi_id}}}}}。",
                }
            # 修复轮：收到 DIRECTIONAL_POLARITY_REVERSAL 诊断后更正为升至
            prev_diag = payload.get("verifier_diagnostics") or []
            assert any(d.get("error_kind") == "DIRECTIONAL_POLARITY_REVERSAL" for d in prev_diag)
            # 从修复提示里直接取出已配对的占位符并改写为正确方向
            draft = str((payload.get("previous_draft") or {}).get("report_markdown") or "")
            fixed_rep = draft.replace("降至", "升至")
            return {
                "report_markdown": fixed_rep,
            }

    orch = SRSOrchestrator(rt, llm_client=_SycophanticThenFixedLLM())  # type: ignore[arg-type]
    res = orch.run_turn(session_id=sess.session_id, question="为什么这个用户的 taValue 下降了")
    orch.close()
    assert res["status"] == "COMPLETED"
    assert len(synth_calls) == 2, f"应触发 1 次极性自修复，实际合成调用次数={len(synth_calls)}"
    assert "升至" in res["report"]["direct_answer"] and "降至" not in res["report"]["direct_answer"]


# =====================================================================
# ROB-02: 20 轮长会话 Checkpoint 控容 + WAITING_HITL 保护
# =====================================================================


def test_rob02_20_turn_checkpoint_pruning_bounds_sqlite_size_and_preserves_hitl(tmp_path: Path) -> None:
    """20 轮连续会话后 langgraph_checkpoints.sqlite 体积可控 (< 1.5 MB)，保留近 3 轮终态且 100% 保护 WAITING_HITL。"""
    csv_a = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_rob02_a.csv", include_delay_col=True)
    csv_b = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_rob02_b.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_rob02")
    rt = ToolRuntime(settings)
    ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_r02_a", display_name="基线A")
    ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, dataset_id="ds_r02_b", display_name="对比B")

    sess = rt.db.create_session("ROB02_20Turns")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds_a.dataset_id, role_arm="SINGLE"))
    orch = SRSOrchestrator(rt)

    # 先在同会话挂起 1 个 WAITING_HITL 轮次（单数据集要求 A/B 对比）验证其检查点在后续 20 轮裁剪中绝不被误删
    r_hitl = orch.run_turn(session_id=sess.session_id, question="把A组和B组做个A/B对比看RSRP")
    assert r_hitl["status"] == "WAITING_HITL"
    hitl_aid = r_hitl["analysis_id"]

    # 连续跑 20 轮（交替指标观测、SPF、背景事实纠错）
    questions = [
        "这个用户的 taValue 变化怎么样",
        "101小区是4.9G，302小区是2.6G",
        "这份数据的 spf 生效情况怎么样",
        "看看 usrRsrp 的分布和趋势",
        "把 101 小区改成 3.5G",
    ]
    completed_aids: list[str] = []
    for i in range(20):
        q = questions[i % len(questions)]
        r = orch.run_turn(session_id=sess.session_id, question=q)
        assert r["status"] in ("COMPLETED", "COMPLETED_FACT_ONLY"), f"第 {i+1} 轮异常: {r}"
        completed_aids.append(r["analysis_id"])

    # 1. 验证物理文件大小显著收敛（旧版 20 轮 11.4 MB -> 新版应远小于 1.5 MB）
    ckpt_path = settings.checkpoint_sqlite_path
    assert ckpt_path.is_file()
    wal_path = ckpt_path.with_name(ckpt_path.name + "-wal")
    total_bytes = ckpt_path.stat().st_size + (wal_path.stat().st_size if wal_path.exists() else 0)
    assert total_bytes < 1_500_000, f"20 轮后检查点文件仍过大: {total_bytes / 1024:.1f} KB"

    # 2. 验证 DB 内部仅保留最近 3 个已完结线程（每个仅 1 条终态 checkpoint，0 条 writes）+ 1 个受保护 HITL 线程
    hitl_tid = f"{sess.session_id}:{hitl_aid}"
    with sqlite3.connect(str(ckpt_path)) as c:
        ckpt_rows = c.execute(
            "SELECT thread_id, COUNT(*) FROM checkpoints WHERE thread_id LIKE ? GROUP BY thread_id",
            (f"{sess.session_id}:%",),
        ).fetchall()
        ckpt_map = {str(r[0]): int(r[1]) for r in ckpt_rows}
        assert hitl_tid in ckpt_map, "WAITING_HITL 检查点必须 100% 保留"
        non_hitl = {k: v for k, v in ckpt_map.items() if k != hitl_tid}
        assert len(non_hitl) <= 3, f"已完结线程数应被滑窗控制在 <=3，实际: {len(non_hitl)}"
        assert all(cnt == 1 for cnt in non_hitl.values()), f"每个已完结线程仅应留 1 条终态快照，实际: {non_hitl}"
        completed_writes = c.execute(
            "SELECT COUNT(*) FROM writes WHERE thread_id LIKE ? AND thread_id != ?",
            (f"{sess.session_id}:%", hitl_tid),
        ).fetchone()[0]
        assert int(completed_writes) == 0, f"已完结线程 writes 应全部清空，实际剩余 {completed_writes}"

    # 3. 最近 3 轮仍可通过 get_state 正常读回 final_report
    for aid in completed_aids[-3:]:
        snap = orch.compiled_graph.get_state({"configurable": {"thread_id": f"{sess.session_id}:{aid}"}})
        assert snap is not None and snap.values.get("final_report") is not None

    # 4. 20 轮之后，最初挂起的 WAITING_HITL 依然完整存活并可正常恢复执行！
    snap_hitl = orch.compiled_graph.get_state({"configurable": {"thread_id": hitl_tid}})
    assert snap_hitl is not None and getattr(snap_hitl, "next", None), "挂起 HITL 断点丢失"
    r_resumed = orch.resume_turn(analysis_id=hitl_aid, user_choice="confirm_all")
    assert r_resumed["status"] == "COMPLETED"
    orch.close()
