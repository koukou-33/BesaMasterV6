"""v6.2 零幻觉核验器（RF 频段/前置小区/反欺骗背景事实/自修复诊断）、三态环路 Closure Gate、变焦判重与真实遥测单测。"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import contextvars
import io
import json
from pathlib import Path
import urllib.request

import pytest

from srs_agent.agent.gate import (
    CyclicGateOutcome,
    GateDecision,
    SemanticDedupGuard,
    compute_zoom_invariant_semantic_fingerprint,
    estimate_effective_window_slots,
    evaluate_closure_gate,
    evaluate_cyclic_closure_gate,
)
from srs_agent.config import AppSettings, load_settings
from srs_agent.llm.client import InternalLLMClient
from srs_agent.logging_ctx import (
    get_turn_llm_usage,
    record_llm_call_usage,
    start_turn_llm_usage_scope,
)
from srs_agent.schemas import (
    ArtifactRef,
    BudgetConfig,
    DrillLevel,
    EvidenceType,
    GoalItem,
    PrimaryIntent,
    ScopeFilter,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.search_knowledge import run_search_knowledge
from srs_agent.verifier import (
    build_contextual_domain_fact_patterns,
    diagnose_template_against_claims,
    render_and_verify_direct_answer,
    verify_bare_number_free_template,
)


def _make_ref(artifact_id: str, evidence_type: EvidenceType) -> ArtifactRef:
    return ArtifactRef(
        artifact_id=artifact_id,
        tool_name="mock_tool",
        evidence_type=evidence_type,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint=f"q_{artifact_id}",
        semantic_fingerprint=f"s_{artifact_id}",
        summary_json_path=f"/tmp/{artifact_id}.json",
        sha256="deadbeef01234567",
        row_count=120,
        brief_highlights=f"mock {evidence_type.value}",
    )


def test_rf_band_and_prefix_cell_exemptions_zero_claims_and_strict_boundaries() -> None:
    # 1. 核心 T4 双频与前置小区陈述在 0 VerifiedClaim 下必须 100% 零误杀通过
    t4_statement = "101小区为4.9G(n79)，302小区为2.6GHz(n41)"
    rendered, errs = render_and_verify_direct_answer(t4_statement, [])
    assert errs == [], f"RF 频段与前置小区误报: {errs}"
    assert rendered == t4_statement
    assert verify_bare_number_free_template(t4_statement) == []

    # 2. 扩展无线频段、载波带宽与前置实体写法同样 0 误杀
    extended_wireless_prose = (
        "1_101小区工作在 4.9 GHz 频段（100M 载波，64TR，4端口），"
        "101号小区与 101站 共址覆盖；对比 3.5G(n78)、2.6G频段、2600 MHz 及 700M(n28) 宏站，第151帧发生切换。"
    )
    _, ext_errs = render_and_verify_direct_answer(extended_wireless_prose, [])
    assert ext_errs == [], f"扩展无线实体误报: {ext_errs}"
    assert verify_bare_number_free_template(extended_wireless_prose) == []

    # 3. 严格边界防穿透：带正负号或统计单位的同数值（+4.9 / 4.9 dB / +4.9 dBm / 700 Mbps / 领先 6 帧）绝不可被盲目豁免
    for hallucinated in (
        "101小区 RSRP 抬升 +4.9。",
        "101小区路损差为 4.9 dB。",
        "101小区发射电平偏移 +4.9 dBm。",
        "302小区下行吞吐达到 700 Mbps。",
        "usrRsrp 跌落领先 6 帧。",
    ):
        _, bad_errs = render_and_verify_direct_answer(hallucinated, [])
        assert bad_errs, f"未拦截伪造统计数值: {hallucinated}"
        assert verify_bare_number_free_template(hallucinated), f"模板裸数字扫描未拦截: {hallucinated}"


def test_contextual_domain_facts_and_statistical_anti_spoofing() -> None:
    domain_facts = [
        "101小区天线挂高30米，发射功率200W，下倾角6度，PCI=384",
        "测试车辆拉网时速60km/h，站间距1.5公里",
        # 恶意/混淆注入：试图把统计指标塞进 domain_facts 骗取豁免
        "101小区历史SINR提升30 dB，生效占比30%，RSRP偏移+4.9 dBm，吞吐30 Mbps",
    ]
    pats = build_contextual_domain_fact_patterns(domain_facts)
    assert len(pats) >= 5

    # 1. 合法物理背景原语境复述 -> 0 误杀
    valid_text = (
        "结合 101小区 4.9G 频段、挂高 30 米（30m）、功率 200W、下倾角 6°、PCI 384 及车速 60 km/h、站距 1.5 km 的外场条件，高频路损符合预期。"
    )
    _, ok_errs = render_and_verify_direct_answer(valid_text, [], domain_fact_texts=domain_facts)
    assert ok_errs == [], f"合法物理背景事实误报: {ok_errs}"
    assert verify_bare_number_free_template(valid_text, domain_fact_texts=domain_facts) == []

    # 2. 反欺骗硬红线：即便 30 / 4.9 / 60 出现在 domain_facts 中，一旦后接统计量纲必须 100% 捕获！
    spoof_cases = [
        ("101小区挂高 30 米，实测 SINR 改善 30 dB。", "30"),
        ("101小区挂高 30 米，SPF 生效占比达 30%。", "30%"),
        ("101小区挂高 30 米，增益改善 30 pp。", "30"),
        ("101小区为 4.9G 小区，电平抬升 +4.9 dBm。", "+4.9"),
        ("101小区挂高 30 米，首径时延偏移 30 Ts。", "30"),
        ("101小区挂高 30 米，L2 谱效达到 30 Byte/RB。", "30"),
        ("车速 60 km/h 条件下，用户速率跌至 60 Mbps。", "60"),
    ]
    for bad_txt, expected_tok in spoof_cases:
        _, s_errs = render_and_verify_direct_answer(bad_txt, [], domain_fact_texts=domain_facts)
        assert any(expected_tok in e for e in s_errs), f"反欺骗漏检 ({expected_tok}): {bad_txt} -> {s_errs}"
        diag = diagnose_template_against_claims(bad_txt, [], domain_fact_texts=domain_facts)
        assert diag["is_valid"] is False
        assert expected_tok in diag["bare_number_tokens"]

    # 3. SUPERSEDED 历史纠偏旧事实不得继续获得豁免（对应 MT02 T6 频段/挂高更正）
    fact_dicts = [
        {"raw_statement": "101小区挂高45米", "display_text": "101挂高=45m", "status": "SUPERSEDED"},
        {"raw_statement": "101小区挂高32米", "display_text": "101挂高=32m", "status": "ACTIVE"},
        {"raw_statement": "1小区是4.9G", "display_text": "1=4.9GHz", "status": "ACTIVE"},
        {"raw_statement": "2小区是2.6G", "display_text": "2=2.6GHz", "status": "ACTIVE"},
        {"raw_statement": "101与302共站", "display_text": "101与302共站", "status": "ACTIVE"},
        {"raw_statement": "1=30 dB", "display_text": "1=30dB", "status": "ACTIVE"},
    ]
    _, sup_ok = render_and_verify_direct_answer(
        "（已沿用前提「1=4.9GHz；2=2.6GHz；101挂高=32m；101与302共站」）101小区挂高 32 米，101=4.9GHz、302=2.6G。",
        [],
        domain_fact_texts=fact_dicts,
    )
    assert sup_ok == [], f"合法 display_text 复合前提误报: {sup_ok}"
    _, sup_old_err = render_and_verify_direct_answer("101小区挂高 45 米。", [], domain_fact_texts=fact_dicts)
    assert any("45" in e for e in sup_old_err)
    _, sup_old_kv_err = render_and_verify_direct_answer("（已沿用前提「101挂高=45m」）", [], domain_fact_texts=fact_dicts)
    assert sup_old_kv_err
    _, sup_old_kv_zh_err = render_and_verify_direct_answer("（已沿用前提「101挂高=45米」）", [], domain_fact_texts=fact_dicts)
    assert any("45" in e for e in sup_old_kv_zh_err)
    # 恶意 KV 统计量纲（1=30dB / 101=30%）严禁获得豁免
    _, kv_spoof_err = render_and_verify_direct_answer("1=30 dB 且 101=30%。", [], domain_fact_texts=fact_dicts)
    assert any("30" in e for e in kv_spoof_err) and any("30%" in e for e in kv_spoof_err)

    # 4. Markdown 反引号包裹的未对齐整数小区编号与括号频段标注（如实测 T4 报告模板输出）-> 0 误杀且统计单位仍严格拦截
    backtick_prose = (
        "- **小区 `101`**：工作频段 `4.9GHz`（3GPP `n79` 频段）。\n"
        "- **跨频段第一性原理推演**：`101`（`4.9GHz`）与小区 `101`（`4.9GHz`）载波频率高于对照小区 `302`（`2.6GHz`），"
        "高频小区 `101` 必然承受更高路径损耗。"
    )
    _, bt_ok = render_and_verify_direct_answer(backtick_prose, [], domain_fact_texts=fact_dicts)
    assert bt_ok == [], f"反引号小区编号/括号频段标注误报: {bt_ok}"
    _, bt_spoof = render_and_verify_direct_answer("小区 `30 dB` 且小区 30%。", [], domain_fact_texts=fact_dicts)
    assert any("30" in e for e in bt_spoof) and any("30%" in e for e in bt_spoof)


def test_diagnose_template_against_claims_repair_hints() -> None:
    claims = [
        VerifiedClaim(
            claim_id="c1",
            claim_text="1_101 usrRsrp 突变前均值",
            artifact_id="art_01",
            metric_path="$.did[0].target_pre",
            value=-98.4,
            unit="dBm",
            evidence_kind="fact",
        ),
        VerifiedClaim(
            claim_id="c2",
            claim_text="usrRsrp 领先帧数",
            artifact_id="art_01",
            metric_path="$.lead_lag[0].onset_lead_frames",
            value=6,
            unit="帧",
            evidence_kind="fact",
        ),
    ]

    # 1. 合规模板一次通过
    good_tpl = "101小区(4.9G)在突变前 RSRP 均值为 {{claim:c1}}，且跌落拐点领先 {{claim:c2}}。"
    good_diag = diagnose_template_against_claims(
        good_tpl,
        claims,
        domain_fact_texts=["101是4.9G小区"],
    )
    assert good_diag["is_valid"] is True
    assert "-98.4 dBm" in good_diag["rendered_text"]
    assert "6 帧" in good_diag["rendered_text"]
    assert good_diag["invalid_claim_tags"] == []
    assert good_diag["bare_number_tokens"] == []
    assert good_diag["errors"] == []
    assert good_diag["repair_hint"] == ""

    # 2. 混合违规模板：未定义标签 {{claim:c99}} + 手写已存在数值 "6" + 凭空捏造裸数字 "19.88"
    bad_tpl = (
        "101小区(4.9G) RSRP 均值为 {{claim:c1}}，关联指标为 {{claim:c99}}，"
        "跌落领先 6 帧，平均恶化幅度达 19.88 dB。"
    )
    bad_diag = diagnose_template_against_claims(bad_tpl, claims)
    assert bad_diag["is_valid"] is False
    assert bad_diag["invalid_claim_tags"] == ["{{claim:c99}}"]
    assert bad_diag["bare_number_tokens"] == ["6", "19.88"]
    assert len(bad_diag["errors"]) == 3
    hint = bad_diag["repair_hint"]
    assert "{{claim:c99}}" in hint
    # 手写的 '6' 应自动反查提示替换为 {{claim:c2}}
    assert "{{claim:c2}}" in hint
    # 幻觉数字 '19.88' 应提示删除未授权数字
    assert "19.88" in hint and "删除" in hint


def test_semantic_dedup_guard_zoom_exemption_and_state_serialization() -> None:
    s_wide = ScopeFilter(cell_keys=["1_101"], slot_range=(0, 2000))
    s_near = ScopeFilter(cell_keys=["1_101"], slot_range=(100, 1900))
    s_zoom_in = ScopeFilter(cell_keys=["1_101"], slot_range=(1000, 1400))

    fp_wide = compute_zoom_invariant_semantic_fingerprint(
        tool_name="analyze_series",
        op="changepoint",
        dataset_ids=["ds_1"],
        metrics=["taValue"],
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        drill_level=DrillLevel.RESOURCE,
        scope=s_wide,
    )
    fp_near = compute_zoom_invariant_semantic_fingerprint(
        tool_name="analyze_series",
        op="changepoint",
        dataset_ids=["ds_1"],
        metrics=["taValue"],
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        drill_level=DrillLevel.RESOURCE,
        scope=s_near,
    )
    fp_zoom_in = compute_zoom_invariant_semantic_fingerprint(
        tool_name="analyze_series",
        op="changepoint",
        dataset_ids=["ds_1"],
        metrics=["taValue"],
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        drill_level=DrillLevel.RESOURCE,
        scope=s_zoom_in,
    )
    assert fp_wide == fp_near == fp_zoom_in

    guard = SemanticDedupGuard()
    # 首次查询 2000 slots -> 放行
    assert guard.is_duplicate(fp_wide, window_slots=2000) is False
    res_first = guard.check_and_record(fp_wide, window_slots=2000)
    assert not res_first
    is_dup_0, reason_0 = res_first
    assert is_dup_0 is False and reason_0 == ""

    # 2000 -> 1800 slots (0.9x in [0.5x, 2.0x]) -> 拦截！且只读 is_duplicate 不篡改状态
    assert guard.is_duplicate(fp_near, window_slots=1800) is True
    res_near = guard.check_and_record(fp_near, window_slots=1800)
    assert bool(res_near) is True
    is_dup_1, reason_1 = res_near
    assert is_dup_1 is True and "REDUNDANT_SEMANTIC_RETRY" in reason_1
    # 精确闭区间边界 0.5x (1000) 与 2.0x (4000) 同样拦截
    assert guard.is_duplicate(fp_wide, window_slots=1000) is True
    assert guard.is_duplicate(fp_wide, window_slots=4000) is True

    # 2000 -> 400 slots (0.2x < 0.5x) 合法下钻变焦 -> 放行并刷新窗口基准为 400
    assert guard.is_duplicate(fp_zoom_in, window_slots=400) is False
    res_zoom_in = guard.check_and_record(fp_zoom_in, window_slots=400)
    assert not res_zoom_in
    assert guard.export_state() == {fp_wide: 400}

    # LangGraph 状态序列化 / 反序列化往返保持窗口基准 400
    restored = SemanticDedupGuard.from_state(guard.export_state())
    assert restored.is_duplicate(fp_wide, window_slots=450) is True
    # 400 -> 2000 slots (5.0x > 2.0x) 合法拉远变焦 -> 放行
    assert restored.is_duplicate(fp_wide, window_slots=2000) is False
    assert not restored.check_and_record(fp_wide, window_slots=2000)
    assert restored.export_state() == {fp_wide: 2000}

    # 验证墙钟时间跨度换算等效时隙（T2 2s=4000 slots -> T3 25s=50000 slots, 12.5x > 2.0x）
    w_t2 = estimate_effective_window_slots(ScopeFilter(wall_time_range=("01:34:54", "01:34:56")), scs_khz=30)
    w_t3 = estimate_effective_window_slots(ScopeFilter(wall_time_range=("01:34:41", "01:35:06")), scs_khz=30)
    assert w_t2 == 4000 and w_t3 == 50000


def test_evaluate_cyclic_closure_gate_three_way_verdicts_and_legacy_compat() -> None:
    ab_goals = [
        GoalItem(
            goal_id="g_cmp",
            description="A/B 组间对比",
            required_evidence_types=[EvidenceType.GROUP_COMPARISON],
            status="VERIFIED",
            supporting_artifact_ids=["art_cmp"],
        ),
        GoalItem(
            goal_id="g_conf",
            description="混杂因子齐性检查",
            required_evidence_types=[EvidenceType.CONFOUNDER_CHECK],
            status="PENDING",
        ),
    ]
    art_cmp = _make_ref("art_cmp", EvidenceType.GROUP_COMPARISON)
    art_conf = _make_ref("art_conf", EvidenceType.CONFOUNDER_CHECK)

    # 1. LOOPBACK_TO_PLANNER：缺少 confounder_check 且预算充足（MT03 故障注入自愈前置条件）
    out_loop = evaluate_cyclic_closure_gate(
        primary_intent=PrimaryIntent.AB_COMPARISON,
        goals=ab_goals,
        artifacts=[art_cmp],
        required_dataset_ids=["ds_a", "ds_b"],
        steps_taken=1,
        elapsed_seconds=1.2,
        budget=BudgetConfig(max_steps=12, max_seconds=180, max_model_calls=16),
    )
    assert isinstance(out_loop, CyclicGateOutcome)
    assert out_loop.verdict == "LOOPBACK_TO_PLANNER"
    assert out_loop.stop_reason == "GATE_LOOPBACK"
    assert "confounder_check" in out_loop.missing_evidence_types
    assert "check_confounders" in out_loop.feedback_prompt

    # 2. PASS：补齐 confounder_check 且绑定有效 artifact_id 后五维零缺口通过
    ab_goals[1].status = "VERIFIED"
    ab_goals[1].supporting_artifact_ids = ["art_conf"]
    out_pass = evaluate_cyclic_closure_gate(
        primary_intent=PrimaryIntent.AB_COMPARISON,
        goals=ab_goals,
        artifacts=[art_cmp, art_conf],
        required_dataset_ids=["ds_a", "ds_b"],
        steps_taken=2,
        elapsed_seconds=2.5,
    )
    assert out_pass.verdict == "PASS"
    assert out_pass.stop_reason == "GOALS_VERIFIED"
    assert out_pass.missing_evidence_types == []
    assert out_pass.feedback_prompt == ""

    # 3. 条件检查：SPF off_total > 0 缺少 BAR_CHART -> LOOPBACK_TO_PLANNER
    spf_art = ToolArtifact(
        **_make_ref("art_act", EvidenceType.ACTIVATION_RATIO).model_dump(),
        summary_dict={"activation": {"1_101": {"off_breakdown": {"off_total": 16}}}},
    )
    out_spf = evaluate_cyclic_closure_gate(
        primary_intent=PrimaryIntent.FEATURE_AUDIT,
        goals=[
            GoalItem(
                goal_id="g_act",
                description="SPF生效比例",
                required_evidence_types=[EvidenceType.ACTIVATION_RATIO],
                status="VERIFIED",
                supporting_artifact_ids=["art_act"],
            )
        ],
        artifacts=[spf_art],
        required_dataset_ids=["ds_1"],
        steps_taken=1,
    )
    assert out_spf.verdict == "LOOPBACK_TO_PLANNER"
    assert "bar_chart" in out_spf.missing_evidence_types

    # 4. 因果图 Round-2 未完成检查（常规深挖触发回环，SUPPLEMENT_FACTS 不重跑 Round-2）
    causal_eval_need_r2 = {
        "followup_plan": {
            "should_run_round2": True,
            "focus_metrics": ["usrRsrp", "preSinr"],
            "focus_arrays": ["cheReliaRho"],
            "reason": "需核查赋形相干度",
        }
    }
    out_r2_loop = evaluate_cyclic_closure_gate(
        primary_intent=PrimaryIntent.METRIC_COUPLING,
        goals=[],
        artifacts=[_make_ref("art_c1", EvidenceType.METRIC_COUPLING)],
        required_dataset_ids=["ds_1"],
        causal_evaluation=causal_eval_need_r2,
        hypothesis_rounds=1,
        plan_action="DEEPEN_INVESTIGATION",
    )
    assert out_r2_loop.verdict == "LOOPBACK_TO_PLANNER"
    assert "cheReliaRho" in out_r2_loop.missing_causal_checks

    out_r2_fact = evaluate_cyclic_closure_gate(
        primary_intent=PrimaryIntent.METRIC_COUPLING,
        goals=[],
        artifacts=[_make_ref("art_c1", EvidenceType.METRIC_COUPLING)],
        required_dataset_ids=["ds_1"],
        causal_evaluation=causal_eval_need_r2,
        hypothesis_rounds=1,
        plan_action="SUPPLEMENT_FACTS",
    )
    assert out_r2_fact.verdict == "PASS"

    # 5. BUDGET_FREEZE：存在证据缺口且触达 max_steps / max_seconds 或 stalled_rounds >= 2
    out_budget = evaluate_cyclic_closure_gate(
        primary_intent=PrimaryIntent.AB_COMPARISON,
        goals=ab_goals,
        artifacts=[art_cmp],  # 故意缺失 art_conf
        required_dataset_ids=["ds_a"],  # 且仅单臂
        steps_taken=12,
        elapsed_seconds=15.0,
        budget=BudgetConfig(max_steps=12, max_seconds=180),
    )
    assert out_budget.verdict == "BUDGET_FREEZE"
    assert out_budget.stop_reason == "BUDGET_EXHAUSTED"
    assert "confounder_check" in out_budget.missing_evidence_types

    out_stalled = evaluate_cyclic_closure_gate(
        primary_intent=PrimaryIntent.AB_COMPARISON,
        goals=ab_goals,
        artifacts=[art_cmp],
        required_dataset_ids=["ds_a", "ds_b"],
        steps_taken=3,
        elapsed_seconds=5.0,
        stalled_rounds=2,
    )
    assert out_stalled.verdict == "BUDGET_FREEZE"
    assert out_stalled.stop_reason == "STALLED_FORCE_FREEZE"

    # 6. 旧 evaluate_closure_gate 100% 向后兼容
    legacy_dec = evaluate_closure_gate(
        primary_intent=PrimaryIntent.AB_COMPARISON,
        goals=ab_goals,
        artifacts=[art_cmp],
        required_dataset_ids=["ds_a"],
        steps_taken=1,
        max_steps=12,
        elapsed_seconds=1.0,
        max_seconds=180.0,
    )
    assert isinstance(legacy_dec, GateDecision)
    assert legacy_dec.passed is False
    assert legacy_dec.stop_reason == "GATE_REJECTED"


def test_tool_runtime_ram_cache_hit_tracking_and_isolation(tmp_path: Path) -> None:
    settings = load_settings(workspace_dir=tmp_path / "ws_cache")
    rt = ToolRuntime(settings)
    rt.reset_turn_cache_hits()
    assert rt.get_turn_cache_hits() == 0

    # 第 1 次知识检索：未命中缓存 -> 落盘注册
    art1 = run_search_knowledge(rt, query="taValue", source_types=["l1_srs"], top_k=3)
    assert rt.get_turn_cache_hits() == 0

    # 第 2 次相同指纹检索：命中 ToolRuntime._cache -> cache_hits 递增为 1
    art2 = run_search_knowledge(rt, query="taValue", source_types=["l1_srs"], top_k=3)
    assert art2.artifact_id == art1.artifact_id
    assert rt.get_turn_cache_hits() == 1

    # 显式调用 get_cached_artifact 与 check_or_get_cached 同样精确记账
    got = rt.get_cached_artifact(art1.query_fingerprint)
    assert got is not None and got.artifact_id == art1.artifact_id
    assert rt.get_turn_cache_hits() == 2

    got2, hit_flag = rt.check_or_get_cached(art1.query_fingerprint)
    assert hit_flag is True and got2 is not None
    assert rt.get_turn_cache_hits() == 3

    miss_art, miss_flag = rt.check_or_get_cached("non_existent_fp")
    assert miss_art is None and miss_flag is False
    assert rt.get_turn_cache_hits() == 3
    assert rt.total_cache_hits == 3

    # 验证 tool_exec.jsonl 已记录 cache_hit=True, latency_ms=0.0
    tool_log = (settings.logs_dir / "tool_exec.jsonl").read_text(encoding="utf-8").strip().splitlines()
    parsed_logs = [json.loads(line) for line in tool_log]
    assert any(rec["payload"].get("cache_hit") is True and rec["payload"].get("latency_ms") == 0.0 for rec in parsed_logs)

    # 开启下一轮次重置计数为 0，且跨 LangGraph copy_context 子上下文累加不丢失
    rt.reset_turn_cache_hits()
    assert rt.get_turn_cache_hits() == 0
    child_ctx = contextvars.copy_context()
    child_ctx.run(lambda: rt.get_cached_artifact(art1.query_fingerprint))
    assert rt.get_turn_cache_hits() == 1


def test_contextvars_llm_usage_tracker_and_internal_llm_client(monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. 离线模式：0 调用、0 Token
    start_turn_llm_usage_scope()
    offline_client = InternalLLMClient(AppSettings(llm_base_url="", llm_api_key=""))
    assert offline_client.is_live is False
    assert offline_client.chat_json(system_prompt="sys", user_prompt="usr") is None
    assert get_turn_llm_usage() == {"llm_calls": 0, "llm_tokens_in": 0, "llm_tokens_out": 0}

    # 2. 在线模式：模拟带 usage 与缺失 usage 的两轮 OpenAI 兼容响应，并跨越 copy_context 子步共享
    responses = [
        {
            "choices": [{"message": {"content": '{"primary_intent": "METRIC_COUPLING"}'}}],
            "usage": {"prompt_tokens": 420, "completion_tokens": 85, "total_tokens": 505},
        },
        {
            # 模拟部分内网网关未返回 usage 字段
            "choices": [{"message": {"content": "```json\n{\"ok\": true}\n```"}}],
        },
    ]
    call_idx = 0

    import ssl
    import httpx

    captured_kwargs: list[dict] = []

    class _FakeHttpxResp:
        def __init__(self, payload: dict) -> None:
            self._payload = payload

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return self._payload

    class _FakeHttpxClient:
        def __init__(self, **kwargs: object) -> None:
            captured_kwargs.append(dict(kwargs))

        def __enter__(self) -> _FakeHttpxClient:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def post(self, url: str, *, headers: dict | None = None, content: bytes | None = None) -> _FakeHttpxResp:
            nonlocal call_idx
            payload = responses[call_idx]
            call_idx += 1
            return _FakeHttpxResp(payload)

    monkeypatch.setattr(httpx, "Client", _FakeHttpxClient)
    live_client = InternalLLMClient(
        AppSettings(llm_base_url="http://mock-llm.internal/v1", llm_api_key="sk-test-token")
    )

    with start_turn_llm_usage_scope():
        out1 = contextvars.copy_context().run(
            lambda: live_client.chat_json(system_prompt="router", user_prompt="q1")
        )
        out2 = contextvars.copy_context().run(
            lambda: live_client.chat_json(system_prompt="synth", user_prompt="q2")
        )
        assert out1 == {"primary_intent": "METRIC_COUPLING"}
        assert out2 == {"ok": True}
        assert len(captured_kwargs) == 2
        assert all(kw.get("trust_env") is False and isinstance(kw.get("verify"), ssl.SSLContext) for kw in captured_kwargs)
        assert get_turn_llm_usage() == {
            "llm_calls": 2,
            "llm_tokens_in": 420,
            "llm_tokens_out": 85,
        }

    # 退出 with 作用域后自动还原外层计数
    assert get_turn_llm_usage() == {"llm_calls": 0, "llm_tokens_in": 0, "llm_tokens_out": 0}

    # 3. 多线程并发轮次 contextvars 物理隔离校验
    def _worker(n_calls: int, tok_in: int, tok_out: int) -> dict[str, int]:
        start_turn_llm_usage_scope()
        for _ in range(n_calls):
            record_llm_call_usage(tok_in, tok_out)
        return get_turn_llm_usage()

    with ThreadPoolExecutor(max_workers=4) as pool:
        f1 = pool.submit(_worker, 3, 100, 20)
        f2 = pool.submit(_worker, 5, 250, 60)
        f3 = pool.submit(_worker, 1, 50, 10)
        assert f1.result() == {"llm_calls": 3, "llm_tokens_in": 300, "llm_tokens_out": 60}
        assert f2.result() == {"llm_calls": 5, "llm_tokens_in": 1250, "llm_tokens_out": 300}
        assert f3.result() == {"llm_calls": 1, "llm_tokens_in": 50, "llm_tokens_out": 10}
