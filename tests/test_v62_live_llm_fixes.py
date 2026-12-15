"""BesaMaster v6.2 V-48 真实 LLM（DeepSeek-Chat）在线评测 6 项缺陷回归测试套件（LIVE-01 ~ LIVE-06）。

使用高保真 Mock LLM 精确复现 `live_deepseek_eval_report_v62.md` 中 DeepSeek 触发的 6 类真实在线故障：
1. LIVE-01：MT02 T5 正交切换 SPF 审计时，LLM 误判 `plan_action=DEEPEN_INVESTIGATION`，验证后置护栏强制 `INIT_OR_SWITCH_PLAN`、归档旧 TA 计划、清空旧 25 秒局部时间窗并输出全量 SPF 统计；
2. LIVE-02：单轮意图漂移击穿 RL-5 —— E14（3 份数据集横向对比）LLM 漂移为 `AB_COMPARISON` 强制纠偏 `MULTI_BENCHMARK` 不卡 HITL；E27（剔除 32767 后再看 TA 变化）LLM 漂移为 `DATA_AUDIT` 强制纠偏 `METRIC_OBSERVE` 保留曲线/散点图；
3. LIVE-03：`cell_key` 展示约定反转 —— ETL 主键 `101_1`/`302_2` 与兼容旧桩 `1_101`/`2_302` 均正确展示 `101=4.9GHz` / `302=2.6GHz`（绝不截成 `1=4.9GHz`）；
4. LIVE-04：`{{claim:id}}` 渲染折叠尾随重复单位（`次`/`处`/`条`/`%`/`dB`）且绝不误吞中文复合词（`条件`/`处理`）与英文字母前缀（`dBm`/`slot`）；
5. LIVE-05：Verify-Repair 差量精简载荷显著削减修复轮 Prompt 体积（剔除原始工具摘要与字段上下文）、拦截裸 `40ms` 并支持单层局部修复（保留已通过的 `report_markdown`，仅修 `chat_summary`）；
6. LIVE-06：MT01 T2 从全局 `OBSERVE` 首次引入局部时间窗 `01:34:54～01:34:56` 时，LLM 误判 `DEEPEN_INVESTIGATION` 被规范收敛为 `NARROW_SCOPE` / `LOCALIZE`（绝不跳过 `LOCALIZE`）。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.memory import parse_fact_from_raw_text
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import (
    DomainFact,
    InvestigationStage,
    PrimaryIntent,
    SessionDatasetMount,
    VerifiedClaim,
    extract_cell_display_id,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.verifier import render_and_verify_direct_answer

from test_v62_langgraph_harness import _write_dual_freq_ta_and_spf_csv


# =====================================================================
# LIVE-01: 正交话题切换禁止旧局部时间窗泄漏（MT02 T5）
# =====================================================================


def test_live01_orthogonal_topic_switch_blocks_stale_window_leak(tmp_path: Path) -> None:
    """模拟 DeepSeek 在 MT02 T5（TA SFN 151 → SPF 审计）误判 plan_action=DEEPEN_INVESTIGATION，验证强制切换并清空 25s 旧窗。"""
    csv_path = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_live01.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_live01")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_l01", display_name="Live01数据")

    # 1. 基线会话：空白状态下直接问全量 SPF，记录全量 valid_rows 作为真值参考
    sess_base = rt.db.create_session("SPF全量基线")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_base.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch_base = SRSOrchestrator(rt)
    r_base_spf = orch_base.run_turn(session_id=sess_base.session_id, question="这份数据的spf生效情况怎么样")
    orch_base.close()
    assert r_base_spf["status"] == "COMPLETED"
    base_spf_claims = {c["metric_path"]: c["value"] for c in r_base_spf["report"]["verified_claims"]}
    assert base_spf_claims, "全量 SPF 基线应产出已核验指标"

    # 2. 复现 MT02：先走 T1→T2→T3 锁定 SFN 151 局部 25 秒时间窗
    sess = rt.db.create_session("MT02正交切换复现")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))
    orch_seed = SRSOrchestrator(rt)
    orch_seed.run_turn(session_id=sess.session_id, question="这个用户的ta变化怎么样")
    orch_seed.run_turn(
        session_id=sess.session_id,
        question="01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的",
    )
    orch_seed.run_turn(
        session_id=sess.session_id,
        question="Sfn 151这次突变有什么关联指标一起变化了吗能说明什么问题",
    )
    orch_seed.close()

    mem_before = rt.db.load_session_working_memory(sess.session_id)
    assert mem_before.active_plan is not None
    assert mem_before.active_plan.focus.wall_time_range is not None, "T3 应已锁定局部时间窗"
    ta_plan_id = mem_before.active_plan.plan_id

    # 3. T5 使用模拟 DeepSeek 误判 plan_action=DEEPEN_INVESTIGATION 的在线 LLM
    class _MisclassifyingSwitchLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                return {
                    "utterance_kind": "QUESTION",
                    "plan_action": "DEEPEN_INVESTIGATION",  # DeepSeek 真实在线误判！
                    "primary_intent": "FEATURE_AUDIT",
                    "confidence": 0.94,
                }
            # 合成阶段返回受控占位符
            payload = json.loads(user_prompt)
            c_ids = [c["claim_id"] for c in payload.get("claim_table", [])[:3]]
            tags = "、".join(f"{{{{claim:{cid}}}}}" for cid in c_ids)
            return {
                "report_markdown": f"**一、全量 SPF 生效情况审计**\n- 核心实测统计：{tags}。",
                "chat_summary": f"- 全量 SPF 生效核查完成：{tags}。",
            }

    orch_live = SRSOrchestrator(rt, llm_client=_MisclassifyingSwitchLLM())  # type: ignore[arg-type]
    r_t5 = orch_live.run_turn(session_id=sess.session_id, question="这份数据的spf生效情况怎么样")
    orch_live.close()

    assert r_t5["status"] == "COMPLETED"
    assert r_t5["intent"]["primary_intent"] == "FEATURE_AUDIT"
    assert r_t5["intent"]["detected_time_range"] is None, "正交切换后不得携带旧 TA 局部时间窗"
    assert "时间过滤：" not in r_t5["report"]["direct_answer"], "全量 SPF 报告不应显示旧 TA 局部时间过滤"

    mem_after = rt.db.load_session_working_memory(sess.session_id)
    assert mem_after.active_plan is not None
    assert mem_after.active_plan.plan_id != ta_plan_id
    assert mem_after.active_plan.focus.primary_intent == PrimaryIntent.FEATURE_AUDIT
    assert mem_after.active_plan.focus.wall_time_range is None
    assert mem_after.active_plan.focus.event_anchor is None
    assert "taValue" not in mem_after.active_plan.focus.target_metrics
    assert any(p.plan_id == ta_plan_id for p in mem_after.archived_plans), "旧 TA 计划必须无损归档至 M3"

    # 关键断言：T5 统计的总样本数与全量 SPF 基线完全一致（零 25s 时间窗截断污染）
    t5_spf_claims = {c["metric_path"]: c["value"] for c in r_t5["report"]["verified_claims"]}
    for key in ("$.activation.valid_rows", "$.activation.on_rows", "$.activation.off_rows"):
        if key in base_spf_claims:
            assert t5_spf_claims.get(key) == base_spf_claims[key], f"SPF 统计 {key} 疑似被旧时间窗截断污染"


# =====================================================================
# LIVE-02: RL-5 后置护栏加固（E14 MULTI_BENCHMARK & E27 METRIC_OBSERVE）
# =====================================================================


def test_live02_rl5_guardrails_e14_multi_benchmark_and_e27_metric_observe(tmp_path: Path) -> None:
    """复现 DeepSeek 在 E14 误判 AB_COMPARISON 与 E27 误判 DATA_AUDIT，验证 RL-5 强制纠偏且不误伤显式 A/B。"""
    csv_1 = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_m1.csv", include_delay_col=False)
    csv_2 = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_m2.csv", include_delay_col=False)
    csv_3 = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_m3.csv", include_delay_col=False)

    settings = load_settings(workspace_dir=tmp_path / "ws_live02")
    rt = ToolRuntime(settings)
    ds1, _ = ingest_dataset([str(csv_1)], settings=settings, db=rt.db, dataset_id="ds_m1", display_name="基准A")
    ds2, _ = ingest_dataset([str(csv_2)], settings=settings, db=rt.db, dataset_id="ds_m2", display_name="候选B")
    ds3, _ = ingest_dataset([str(csv_3)], settings=settings, db=rt.db, dataset_id="ds_m3", display_name="对照C")

    # --- Case 1: E14（3 份数据集 + 横向对比多份数据，DeepSeek 返回 AB_COMPARISON）---
    sess_e14 = rt.db.create_session("E14多份横向对比")
    for did in (ds1.dataset_id, ds2.dataset_id, ds3.dataset_id):
        rt.db.mount_dataset(SessionDatasetMount(session_id=sess_e14.session_id, dataset_id=did, role_arm="BATCH"))

    class _DriftABLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                return {"primary_intent": "AB_COMPARISON", "confidence": 0.93}
            return {}

    orch_e14 = SRSOrchestrator(rt, llm_client=_DriftABLLM())  # type: ignore[arg-type]
    r_e14 = orch_e14.run_turn(session_id=sess_e14.session_id, question="横向对比多份数据的 usrRsrp 基准")
    assert r_e14["status"] == "COMPLETED", f"E14 不应卡死在 {r_e14['status']}"
    assert r_e14["intent"]["primary_intent"] == "MULTI_BENCHMARK"
    assert "MULTI_BENCHMARK" in str(r_e14["intent"].get("guardrail_override_reason") or "")

    # 负向保护：显式要求 "A/B对照对比" 但挂载 3 份数据时，仍应触发 WAITING_HITL 澄清
    sess_ab_explicit = rt.db.create_session("显式AB三份防误判")
    for did in (ds1.dataset_id, ds2.dataset_id, ds3.dataset_id):
        rt.db.mount_dataset(SessionDatasetMount(session_id=sess_ab_explicit.session_id, dataset_id=did, role_arm="BATCH"))
    r_ab_hitl = orch_e14.run_turn(session_id=sess_ab_explicit.session_id, question="请对A/B两组数据做对照对比")
    assert r_ab_hitl["status"] == "WAITING_HITL"
    orch_e14.close()

    # --- Case 2: E27（剔除 32767 后再看 TA 变化怎么样，DeepSeek 返回 DATA_AUDIT）---
    sess_e27 = rt.db.create_session("E27剔除哨兵看变化")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess_e27.session_id, dataset_id=ds1.dataset_id, role_arm="SINGLE"))

    class _DriftDataAuditLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                return {"primary_intent": "DATA_AUDIT", "confidence": 0.91}
            return {}

    orch_e27 = SRSOrchestrator(rt, llm_client=_DriftDataAuditLLM())  # type: ignore[arg-type]
    r_e27 = orch_e27.run_turn(session_id=sess_e27.session_id, question="剔除 32767 后再看 TA 变化怎么样")
    orch_e27.close()

    assert r_e27["status"] == "COMPLETED"
    assert r_e27["intent"]["primary_intent"] == "METRIC_OBSERVE"
    assert r_e27["intent"]["control_actions"], "必须保留剔除 32767 的 control_actions"
    assert "METRIC_OBSERVE" in str(r_e27["intent"].get("guardrail_override_reason") or "")
    art_types = {a["evidence_type"] for a in r_e27.get("artifacts", [])}
    assert "scatter_chart" in art_types or "metric_summary" in art_types, f"E27 应保留波形/分布产物，实际: {art_types}"


# =====================================================================
# LIVE-03: cell_key 展示约定统一（ETL 101_1 与旧桩 1_101 均显示 101）
# =====================================================================


def test_live03_cell_display_id_etl_and_legacy_conventions() -> None:
    """验证 extract_cell_display_id 与 parse_fact_from_raw_text 兼容真实 ETL `{logic}_{inst}` 与旧桩 `{inst}_{logic}`。"""
    assert extract_cell_display_id("101_1") == "101"
    assert extract_cell_display_id("302_2") == "302"
    assert extract_cell_display_id("1_101") == "101"
    assert extract_cell_display_id("2_302") == "302"
    assert extract_cell_display_id("101_101") == "101"
    assert extract_cell_display_id("101") == "101"

    # 真实 ETL 格式 known_cells=["101_1", "302_2"]
    facts_etl, _ = parse_fact_from_raw_text("101是4.9G小区，302是2.6G小区", known_cells=["101_1", "302_2"])
    by_eid_etl = {f.entity_id: f for f in facts_etl}
    assert set(by_eid_etl.keys()) == {"101_1", "302_2"}
    assert by_eid_etl["101_1"].display_text == "101=4.9GHz"
    assert by_eid_etl["302_2"].display_text == "302=2.6GHz"

    # 兼容旧测试桩格式 known_cells=["1_101", "2_302"]
    facts_legacy, _ = parse_fact_from_raw_text("101是4.9G小区，302是2.6G小区", known_cells=["1_101", "2_302"])
    by_eid_legacy = {f.entity_id: f for f in facts_legacy}
    assert set(by_eid_legacy.keys()) == {"1_101", "2_302"}
    assert by_eid_legacy["1_101"].display_text == "101=4.9GHz"
    assert by_eid_legacy["2_302"].display_text == "302=2.6GHz"

    # 直接构造 DomainFact 默认 display_text 也绝不截断为 "1=4.9GHz"
    df = DomainFact(entity_type="cell", entity_id="101_1", attribute="band", value="4.9GHz")
    assert df.display_text == "101=4.9GHz"


# =====================================================================
# LIVE-04: {{claim:id}} 渲染尾随重复单位去重与复合词防误吞
# =====================================================================


def test_live04_render_claim_placeholders_deduplicates_trailing_units() -> None:
    """验证渲染器折叠 `{{claim:id}} 次/处/条/%/dB` 重复单位，且不误吞 `条件`/`处理`/`dBm`/`slot` 等复合词。"""
    claims = [
        VerifiedClaim(claim_id="c1", claim_text="独立事件", artifact_id="a1", metric_path="$.n", value=1, unit="次", evidence_kind="fact"),
        VerifiedClaim(claim_id="c2", claim_text="跳变点", artifact_id="a1", metric_path="$.p", value=3, unit="处", evidence_kind="fact"),
        VerifiedClaim(claim_id="c3", claim_text="纳入样本", artifact_id="a1", metric_path="$.r", value=88, unit="条", evidence_kind="fact"),
        VerifiedClaim(claim_id="c4", claim_text="生效率", artifact_id="a1", metric_path="$.pct", value=79.5, unit="%", evidence_kind="fact"),
        VerifiedClaim(claim_id="c5", claim_text="RSRP差值", artifact_id="a1", metric_path="$.db", value=-6.2, unit="dB", evidence_kind="fact"),
        VerifiedClaim(claim_id="c6", claim_text="窗口时长", artifact_id="a1", metric_path="$.sec", value=2, unit="s", evidence_kind="fact"),
    ]

    # 1. 常见 LLM 口吃单位全部折叠去重
    tpl_dup = (
        "全时段共识别 {{claim:c1}} 次独立事件，对应 {{claim:c2}} 处跳变点；"
        "纳入 {{claim:c3}} 条，生效率 {{claim:c4}} %，恶化 {{claim:c5}} dB，持续 {{claim:c6}} s。"
    )
    rendered, errs = render_and_verify_direct_answer(tpl_dup, claims)
    assert errs == []
    assert "1 次独立事件" in rendered and "次 次" not in rendered and "次次" not in rendered
    assert "3 处跳变点" in rendered and "处 处" not in rendered and "处处" not in rendered
    assert "88 条，" in rendered and "条 条" not in rendered and "条条" not in rendered
    assert "79.5%，" in rendered and "% %" not in rendered and "%%" not in rendered
    assert "-6.2 dB，" in rendered and "dB dB" not in rendered
    assert "2 s。" in rendered and "s s" not in rendered

    # 2. 中文复合词与英文扩展词保护（不可误吞）
    tpl_guard = (
        "样本 {{claim:c3}} 条件均满足；跳变 {{claim:c2}} 处理完毕；"
        "参考 {{claim:c5}} dBm 门限；跨度 {{claim:c6}} slot 区间。"
    )
    rendered_guard, errs_guard = render_and_verify_direct_answer(tpl_guard, claims)
    assert errs_guard == []
    assert "88 条 条件均满足" in rendered_guard
    assert "3 处 处理完毕" in rendered_guard
    assert "-6.2 dB dBm 门限" in rendered_guard
    assert "2 s slot 区间" in rendered_guard


# =====================================================================
# LIVE-05: 轻量差量 Verify-Repair 削减 Token + 局部单层修复保主报告
# =====================================================================


def test_live05_compact_verify_repair_and_partial_layer_preservation(tmp_path: Path) -> None:
    """验证修复轮使用精简差量载荷（体积显著下降、移除原始工具摘要）、拦截裸 `40ms` 并仅重修失败的 chat_summary。"""
    csv_path = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_live05.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_live05")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_l05", display_name="Live05数据")

    sess = rt.db.create_session("LIVE05轻量化自修复")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    captured_synth_prompts: list[str] = []
    captured_synth_payloads: list[dict[str, Any]] = []

    class _PartialRepairLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                return {"primary_intent": "METRIC_COUPLING", "confidence": 0.96}

            captured_synth_prompts.append(user_prompt)
            payload = json.loads(user_prompt)
            captured_synth_payloads.append(payload)
            c0 = payload["claim_table"][0]["claim_id"]
            c1 = payload["claim_table"][1]["claim_id"]

            if not payload.get("repair_attempt"):
                # Attempt 0: report_markdown 完全合规，仅 chat_summary 夹带未核验裸时长 "40ms"
                return {
                    "report_markdown": (
                        "**一、因果深挖核验结论（首轮已合规主报告标记）**\n"
                        f"- 锁定窗口内核心跳变量化为 {{{{claim:{c0}}}}} 至 {{{{claim:{c1}}}}}，伴随物理趋势一致。"
                    ),
                    "chat_summary": (
                        f"- 核心跳变 {{{{claim:{c0}}}}} 至 {{{{claim:{c1}}}}}，随后约 40ms 内快速震荡。"
                    ),
                }

            # Attempt 1: 核对收到的修复载荷是精简版且仅要求修复 chat_summary
            assert payload.get("fields_to_repair") == ["chat_summary"]
            assert "field_contexts" not in payload
            assert "artifacts_overview" not in payload
            assert "did_summary" not in payload
            assert "lead_lag_summary" not in payload
            offending = {d["offending_token"] for d in payload.get("verifier_diagnostics", [])}
            assert "40" in offending, f"裸 40ms 必须被 Verifier 拦截并进入诊断，实际: {offending}"
            return {
                "chat_summary": (
                    f"- 核心跳变 {{{{claim:{c0}}}}} 至 {{{{claim:{c1}}}}}，随后出现短时快速震荡。"
                )
            }

    orch = SRSOrchestrator(rt, llm_client=_PartialRepairLLM())  # type: ignore[arg-type]
    r = orch.run_turn(
        session_id=sess.session_id,
        question="单用户两小区拉远，一个小区TA突变另一小区不变，有什么关联指标一起变化，是什么导致了变化",
    )
    orch.close()

    assert r["status"] == "COMPLETED"
    assert (r.get("metadata") or {}).get("llm_synthesis_used") is True
    assert len(captured_synth_prompts) == 2, f"应恰好触发 1 轮局部修复，实际调用次数: {len(captured_synth_prompts)}"

    # 验证修复轮 Prompt 显著瘦身（至少削减 35% 以上）
    len_attempt0 = len(captured_synth_prompts[0])
    len_attempt1 = len(captured_synth_prompts[1])
    assert len_attempt1 < len_attempt0 * 0.65, (
        f"修复轮载荷未显著瘦身：attempt0={len_attempt0} chars, attempt1={len_attempt1} chars"
    )
    # 验证已通过的 attempt-0 report_markdown 被原样保留，且修复后的 chat_summary 不含 40ms
    assert "首轮已合规主报告标记" in r["report"]["direct_answer"]
    assert "40ms" not in (r["report"]["chat_summary"] or "")
    assert "短时快速震荡" in (r["report"]["chat_summary"] or "")


# =====================================================================
# LIVE-06: MT01 T2 OBSERVE → LOCALIZE 规范收敛（防跳过 LOCALIZE）
# =====================================================================


def test_live06_mt01_t2_converges_observe_to_localize_narrow_scope(tmp_path: Path) -> None:
    """模拟 DeepSeek 在 MT01 T2 误判 plan_action=DEEPEN_INVESTIGATION，验证规范收敛为 NARROW_SCOPE / LOCALIZE。"""
    csv_path = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_live06.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_live06")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_l06", display_name="Live06数据")

    sess = rt.db.create_session("MT01_T2阶段收敛测试")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    # T1 建立全局 OBSERVE 活跃计划
    orch_t1 = SRSOrchestrator(rt)
    r_t1 = orch_t1.run_turn(session_id=sess.session_id, question="这个用户的ta变化怎么样")
    orch_t1.close()
    assert r_t1["status"] == "COMPLETED"
    mem_t1 = rt.db.load_session_working_memory(sess.session_id)
    assert mem_t1.active_plan is not None
    assert mem_t1.active_plan.focus.stage == InvestigationStage.OBSERVE
    assert mem_t1.active_plan.focus.wall_time_range is None

    # T2 模拟 DeepSeek 误判 DEEPEN_INVESTIGATION
    class _SkipLocalizeLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                return {
                    "utterance_kind": "QUESTION",
                    "plan_action": "DEEPEN_INVESTIGATION",  # DeepSeek 真实在线误判！
                    "primary_intent": "ANOMALY_DIAGNOSE",
                    "confidence": 0.96,
                }
            return {}

    orch_t2 = SRSOrchestrator(rt, llm_client=_SkipLocalizeLLM())  # type: ignore[arg-type]
    r_t2 = orch_t2.run_turn(
        session_id=sess.session_id,
        question="01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的",
    )
    orch_t2.close()

    assert r_t2["status"] == "COMPLETED"
    mem_t2 = rt.db.load_session_working_memory(sess.session_id)
    assert mem_t2.active_plan is not None
    assert mem_t2.active_plan.focus.stage == InvestigationStage.LOCALIZE, (
        f"MT01 T2 必须收敛至 LOCALIZE 而非跳过，实际: {mem_t2.active_plan.focus.stage}"
    )
    assert mem_t2.active_plan.focus.wall_time_range == ("01:34:54", "01:34:56")


# =====================================================================
# LIVE-07: MT02 T6 归档计划显式回切禁止被 LLM 误判为 CROSS_PLAN_CORRELATE（sfn=151 / wtr=None 矛盾态根治）
# =====================================================================


def test_live07_mt02_t6_reactivation_blocks_spurious_cross_plan_correlate(tmp_path: Path) -> None:
    """复现真实 DeepSeek 在 MT02 T6 误判 plan_action=CROSS_PLAN_CORRELATE，验证强制重激活 SFN 151 计划并完整恢复 wall_time_range；
    同时验证紧随其后的 MT03 T7 真实跨计划关联问句仍正常走 CROSS_PLAN_CORRELATE。
    """
    csv_path = _write_dual_freq_ta_and_spf_csv(tmp_path / "NR_SRS_live07.csv", include_delay_col=True)
    settings = load_settings(workspace_dir=tmp_path / "ws_live07")
    rt = ToolRuntime(settings)
    ds, _ = ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id="ds_l07", display_name="Live07数据")

    sess = rt.db.create_session("MT02_T6归档重激活防误判")
    rt.db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE"))

    # 1. T1 -> T4 建立 SFN 151 TA 突变 + 4.9G/2.6G 双频计划，T5 正交切换至全量 SPF 计划
    orch_seed = SRSOrchestrator(rt)
    orch_seed.run_turn(session_id=sess.session_id, question="这个用户的ta变化怎么样")
    orch_seed.run_turn(
        session_id=sess.session_id,
        question="01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的",
    )
    orch_seed.run_turn(
        session_id=sess.session_id,
        question="Sfn 151这次突变有什么关联指标一起变化了吗能说明什么问题",
    )
    orch_seed.run_turn(session_id=sess.session_id, question="101是4.9G小区，302是2.6G小区")

    mem_t4 = rt.db.load_session_working_memory(sess.session_id)
    assert mem_t4.active_plan is not None
    ta_plan_id = mem_t4.active_plan.plan_id
    ta_wtr = mem_t4.active_plan.focus.wall_time_range
    assert ta_wtr is not None, "T4 应保留 SFN 151 局部时间窗"

    orch_seed.run_turn(session_id=sess.session_id, question="这份数据的spf生效情况怎么样")
    orch_seed.close()

    mem_t5 = rt.db.load_session_working_memory(sess.session_id)
    assert mem_t5.active_plan is not None
    spf_plan_id = mem_t5.active_plan.plan_id
    assert spf_plan_id != ta_plan_id
    assert mem_t5.active_plan.focus.wall_time_range is None
    assert any(p.plan_id == ta_plan_id for p in mem_t5.archived_plans)

    # 2. T6 模拟真实 DeepSeek 将 "回到刚才SFN 151的TA突变，如果101改成3.5G小区呢" 误判为 CROSS_PLAN_CORRELATE
    class _MisclassifyingReactivationLLM:
        is_live = True

        def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
            if "意图路由器" in system_prompt or "语义路由" in system_prompt:
                if "关联分析" in user_prompt:
                    return {
                        "utterance_kind": "QUESTION",
                        "plan_action": "CROSS_PLAN_CORRELATE",
                        "primary_intent": "METRIC_COUPLING",
                        "linked_plan_ids": [spf_plan_id],
                        "confidence": 0.95,
                    }
                return {
                    "utterance_kind": "MIXED_FACT_AND_QUESTION",
                    "plan_action": "CROSS_PLAN_CORRELATE",  # DeepSeek 真实在线误判！
                    "primary_intent": "METRIC_COUPLING",
                    "target_plan_id": None,
                    "linked_plan_ids": [ta_plan_id],
                    "confidence": 0.94,
                }
            return {}

    orch_live = SRSOrchestrator(rt, llm_client=_MisclassifyingReactivationLLM())  # type: ignore[arg-type]
    r_t6 = orch_live.run_turn(
        session_id=sess.session_id,
        question="回到刚才SFN 151的TA突变，如果101改成3.5G小区呢",
    )

    assert r_t6["status"] == "COMPLETED"
    assert r_t6["plan_action"] == "INIT_OR_SWITCH_PLAN", (
        f"T6 必须纠偏为 INIT_OR_SWITCH_PLAN 重激活归档计划，实际: {r_t6['plan_action']}"
    )
    mem_t6 = rt.db.load_session_working_memory(sess.session_id)
    assert mem_t6.active_plan is not None
    assert mem_t6.active_plan.plan_id == ta_plan_id, "必须重新激活原 SFN 151 TA 计划而非停留在 SPF 计划"
    assert mem_t6.active_plan.focus.event_anchor is not None
    assert mem_t6.active_plan.focus.event_anchor.sfn == 151
    assert mem_t6.active_plan.focus.wall_time_range == ta_wtr, (
        f"重激活后不得出现 sfn=151 但 wall_time_range=None 矛盾态！期望 {ta_wtr}，实际 {mem_t6.active_plan.focus.wall_time_range}"
    )
    assert mem_t6.active_plan.linked_plan_ids == [], "非关联回切轮不应挂载误判的 linked_plan_ids"
    assert any(p.plan_id == spf_plan_id for p in mem_t6.archived_plans), "原 SPF 计划应无损移入归档"
    # 确认 4.9G -> 3.5G 纠偏链成立
    active_vals = {f.value for f in mem_t6.background.active_facts()}
    superseded_vals = {f.value for f in mem_t6.background.domain_facts if f.status == "SUPERSEDED"}
    assert "3.5GHz" in active_vals and "4.9GHz" in superseded_vals

    # 3. 负向保护（MT03 T7）：显式跨计划关联问句仍正常走 CROSS_PLAN_CORRELATE，不被误伤为回切
    r_t7 = orch_live.run_turn(
        session_id=sess.session_id,
        question="结合刚才SPF生效审计和前面SFN 151的TA突变一起关联分析一下有什么关系",
    )
    orch_live.close()
    assert r_t7["status"] == "COMPLETED"
    assert r_t7["plan_action"] == "CROSS_PLAN_CORRELATE"
    mem_t7 = rt.db.load_session_working_memory(sess.session_id)
    assert mem_t7.active_plan is not None
    assert spf_plan_id in mem_t7.active_plan.linked_plan_ids

