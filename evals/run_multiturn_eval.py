"""BesaMaster v6.2 多轮轨迹与故障注入闭环评测套件（覆盖 MT01~MT07 及五大定量 CI 硬门禁）。

五大定量评测门禁：
1. FocusRetentionRate        == 1.00 （DEEPEN_INVESTIGATION / SUPPLEMENT_FACTS 单调焦点零退化）
2. FactUtilizationRate       == 1.00 （M1 背景事实持久化、superseded_by 纠错链与报告融合率）
3. ArtifactReuseHitRate      == 1.00 （跨轮 ArtifactIndex 复用命中率）
4. SelfHealingConvergenceRate == 1.00 （Closure Gate 环路补证 + Verifier <=2 轮自修复收敛率）
5. NumericHallucinationRate  == 0.00 （外部独立二次对抗核验 chat_summary 与 direct_answer 零裸数字泄漏）
"""

from __future__ import annotations

import json
from pathlib import Path
import re
import tempfile
from typing import Any

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.state import PlannedToolCall, PlannerDecision
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import (
    STAGE_RANK,
    ComputeStatsOp,
    EvidenceType,
    InvestigationStage,
    SessionDatasetMount,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.verifier import render_and_verify_direct_answer, verify_claims_against_artifacts


def _enum_str(val: Any) -> str:
    return str(getattr(val, "value", val) or "")


def _build_eval_fixture_csvs(base_dir: Path) -> tuple[Path, Path]:
    """生成高保真双小区 UDT 拉网 + SPF 特性标志位实测仿真 CSV（含 SFN 151 单边 TA 18->74 阶跃）与对照组 B。"""
    csv_a = base_dir / "NR_SRS_v62_udt_spf_a.csv"
    csv_b = base_dir / "NR_SRS_v62_udt_spf_b.csv"

    header = (
        "uwTtiCnt1,uwDate,uwTime,l2PhyCellInst,domainFlag,frmNum,subFrmNum,slotId,crnti,logicCellId,"
        "ueLayerNum,taValue,srsMaxTmDelay,usrRsrp,srsUeNiDb,preSinr,cheReliaRho,"
        "bwpId,bwpReConfigFlag,freqUserRbNum,resourceId,symIdx,resourceDtxStatus,"
        "codeUsrSpfFlag,srsSpfSwitch,isAiranActInd,spfPreSinrThd,codeUsrSpfSw,preSinrUeCurr,"
        "kFactor,dbgAgcGain,tlv6_dup5_len,bfUpdataTime,chipUeId,resetCnt"
    )
    lines_a = [header]
    lines_b = [header]
    tti = 1000

    for idx in range(44):
        frm = 125 + idx  # idx == 26 -> frm == 151 (SFN 151 @ 01:34:56.000)
        if idx < 26:
            sec = 40 + (idx * 15) // 26
            ms = (idx * 10) % 1000
        else:
            off_ms = (idx - 26) * 10
            sec = 56 + off_ms // 1000
            ms = off_ms % 1000
        if sec >= 60:
            wt = f"01:35:{sec - 60:02d}.{ms:03d}"
        else:
            wt = f"01:34:{sec:02d}.{ms:03d}"

        if idx == 8:
            ta_101 = 88
        elif idx < 26:
            ta_101 = 18
        elif idx in (26, 27, 28):
            ta_101 = 74
        elif idx in (29, 30, 31):
            ta_101 = 20
        else:
            ta_101 = 58

        delay_101 = 24 + (idx // 4) if idx < 26 else 86
        rsrp_101 = -89.0 if idx < 26 else -101.0
        ni_101 = -118.0 if idx < 26 else -115.5
        sinr_101 = 17.5 if idx < 26 else 5.0
        rho_101 = 0.92 if idx < 26 else 0.48
        kf_101 = 12.0 if idx < 26 else 2.0
        agc_101 = 40.0 if idx < 26 else 68.0
        spf_flag_101 = 1 if idx < 26 else 0
        tlv_len = 128 if idx < 26 else 512
        bf_tm = 10000 + idx * 50
        chip_id = 301 if idx < 26 else 999
        rst_cnt = 1 if idx < 26 else 99

        lines_a.append(
            f"{tti},2026/10/11,{wt},1,0,{frm},6,0,45219,101,2,"
            f"{ta_101},{delay_101},{rsrp_101},{ni_101},{sinr_101},{rho_101},"
            f"0,0,272,0,0,0,"
            f"{spf_flag_101},1,1,10.0,1,{sinr_101},"
            f"{kf_101},{agc_101},{tlv_len},{bf_tm},{chip_id},{rst_cnt}"
        )
        lines_b.append(
            f"{tti},2026/10/11,{wt},1,0,{frm},6,0,45219,101,2,"
            f"{max(16, ta_101 - 2)},{max(20, delay_101 - 4)},{rsrp_101 + 3.5},{ni_101 - 1.8},{sinr_101 + 3.0},{min(0.99, rho_101 + 0.12)},"
            f"0,0,272,0,0,0,"
            f"1,1,1,10.0,1,{sinr_101 + 3.0},"
            f"{kf_101 + 2.0},{max(36.0, agc_101 - 4.0)},128,{bf_tm},301,1"
        )
        tti += 1

        lines_a.append(
            f"{tti},2026/10/11,{wt},2,0,{frm},6,0,45219,302,2,"
            f"16,20,-83.0,-118.5,22.0,0.95,"
            f"0,0,272,0,0,0,"
            f"1,1,1,10.0,1,22.0,"
            f"12.0,40.0,128,{bf_tm},302,1"
        )
        lines_b.append(
            f"{tti},2026/10/11,{wt},2,0,{frm},6,0,45219,302,2,"
            f"16,19,-80.5,-119.8,24.0,0.97,"
            f"0,0,272,0,0,0,"
            f"1,1,1,10.0,1,24.0,"
            f"13.0,38.0,128,{bf_tm},302,1"
        )
        tti += 1

    csv_a.write_text("\n".join(lines_a) + "\n", encoding="utf-8")
    csv_b.write_text("\n".join(lines_b) + "\n", encoding="utf-8")
    return csv_a, csv_b


def _extract_first_claim_id(prompt_text: str) -> str:
    """从合成器输入 JSON 或提示文本中提取首个真实授权的 claim_id（如 c1）。"""
    try:
        parsed = json.loads(prompt_text)
        if isinstance(parsed, dict):
            for key in ("claim_table", "claims", "verified_claims"):
                items = parsed.get(key)
                if isinstance(items, list) and items:
                    first = items[0]
                    if isinstance(first, dict) and first.get("claim_id"):
                        return str(first["claim_id"])
                elif isinstance(items, dict) and items:
                    first_k = next(iter(items.keys()))
                    return str(first_k)
    except Exception:
        pass
    m = re.search(r'"claim_id"\s*:\s*"(c\d+)"', prompt_text)
    if m:
        return m.group(1)
    m2 = re.search(r"\b(c\d+)\b", prompt_text)
    return m2.group(1) if m2 else "c1"


class _BareNumberSelfRepairLLM:
    """MT05 受控故障注入桩：第 1 次合成故意夹带未核验统计裸数字 `19.88 dB`，收到 verifier 自修复提示后收敛为纯 `{{claim:id}}`。"""

    is_live = True

    def __init__(self) -> None:
        self.synth_calls = 0
        self.repair_prompts_seen = 0

    def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
        combined = f"{system_prompt}\n{user_prompt}"
        is_synthesis = (
            "report_markdown" in combined
            or "claim_table" in combined
            or "{{claim:" in combined
            or "零幻觉" in system_prompt
            and ("合成" in system_prompt or "报告" in system_prompt)
        )
        if not is_synthesis:
            if "tool_calls" in combined or "DISPATCH_TOOLS" in combined or "PlannerDecision" in combined:
                return {"mode": "DISPATCH_TOOLS"}
            return {
                "utterance_kind": "QUESTION",
                "plan_action": "INIT_OR_SWITCH_PLAN",
                "candidate_intent": "METRIC_COUPLING",
                "primary_intent": "METRIC_COUPLING",
                "confidence": 0.96,
            }

        self.synth_calls += 1
        cid = _extract_first_claim_id(user_prompt) or _extract_first_claim_id(combined)
        if self.synth_calls == 1:
            return {
                "chat_summary": f"101小区在 SFN 151 发生单边 TA 阶跃（关键实测 {{{{claim:{cid}}}}}），平均RSRP恶化 19.88 dB。",
                "report_markdown": (
                    "**一、核心诊断结论**\n"
                    f"- 101小区在 SFN 151 发生单边突变（核验指标 {{{{claim:{cid}}}}}），平均RSRP恶化 19.88 dB。\n\n"
                    "**二、伴随证据链分析**\n"
                    "- 信道相关系数与信噪比同步下探，对端 302 小区保持平稳。\n"
                ),
            }

        self.repair_prompts_seen += 1
        return {
            "chat_summary": f"101小区在 SFN 151 发生单边 TA 阶跃，核心核验指标为 {{{{claim:{cid}}}}}，对端 302小区保持平稳。",
            "report_markdown": (
                "**一、核心诊断结论**\n"
                f"- 101小区在 SFN 151 处发生显著单边跳变，关键核验指标实测为 {{{{claim:{cid}}}}}，对端 302小区保持平稳。\n\n"
                "**二、物理机制与排查建议**\n"
                "- 伴随信道质量与莱斯因子同步下降，符合视距径遮挡后切换至远端非视距散射径的传播机制。\n"
            ),
        }


class _AlwaysHallucinatingSynthesisLLM:
    """MT05b 持续违规桩：连续注入未授权统计裸数字 `77.66 dB`，验证最多 2 轮自修复后安全回退至确定性零幻觉模板。"""

    is_live = True

    def __init__(self) -> None:
        self.synth_calls = 0

    def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
        combined = f"{system_prompt}\n{user_prompt}"
        is_synthesis = (
            "report_markdown" in combined
            or "claim_table" in combined
            or "{{claim:" in combined
            or ("合成" in system_prompt and "claim" in combined.lower())
        )
        if not is_synthesis:
            return {
                "utterance_kind": "QUESTION",
                "plan_action": "INIT_OR_SWITCH_PLAN",
                "candidate_intent": "METRIC_COUPLING",
                "primary_intent": "METRIC_COUPLING",
                "confidence": 0.96,
            }
        self.synth_calls += 1
        cid = _extract_first_claim_id(user_prompt) or _extract_first_claim_id(combined)
        return {
            "chat_summary": f"101小区在 SFN 151 发生突变 {{{{claim:{cid}}}}}，虚构干扰抬升 77.66 dB。",
            "report_markdown": f"**一、核心结论**\n- 核验指标 {{{{claim:{cid}}}}}，持续伪造路损差值 77.66 dB。\n",
        }


class _MissingConfounderFirstPassLLM:
    """MT04 受控故障注入桩：首轮规划故意漏掉 `check_confounders`，触发 `closure_gate -> harness_planner` 回环补证。"""

    is_live = True

    def __init__(self, ds_ids: list[str]) -> None:
        self.ds_ids = list(ds_ids)
        self.planner_calls = 0

    def chat_json(self, system_prompt: str, user_prompt: str) -> dict[str, Any]:
        combined = f"{system_prompt}\n{user_prompt}"
        # Node 5 synthesis: 返回确定性合规占位或交给回退
        if "report_markdown" in combined or "claim_table" in combined:
            cid = _extract_first_claim_id(user_prompt) or _extract_first_claim_id(combined)
            return {
                "chat_summary": f"A/B 双组对照与混杂核查已完成，关键核验指标 {{{{claim:{cid}}}}}。",
                "report_markdown": (
                    "**一、核心对照结论**\n"
                    f"- 已完成 A/B 双组性能对照与混杂因子对齐核查，代表性核验指标为 {{{{claim:{cid}}}}}。\n"
                ),
            }
        # Node 2 planner
        if (
            "DISPATCH_TOOLS" in combined
            or "PlannedToolCall" in combined
            or "tool_calls" in combined
            or "harness_planner" in combined
            or "missing_evidence" in combined
        ):
            self.planner_calls += 1
            if self.planner_calls == 1:
                return {
                    "mode": "DISPATCH_TOOLS",
                    "tool_calls": [
                        {
                            "call_id": "call_schema_1",
                            "tool_name": "inspect_schema",
                            "op": "overview",
                            "dataset_ids": self.ds_ids,
                            "metrics": ["usrRsrp", "srsUeNiDb"],
                            "drill_level": "cell",
                            "expected_evidence": "schema_overview",
                        },
                        {
                            "call_id": "call_ab_1",
                            "tool_name": "compute_stats",
                            "op": "group_comparison",
                            "dataset_ids": self.ds_ids,
                            "metrics": ["usrRsrp", "srsUeNiDb"],
                            "drill_level": "cell",
                            "expected_evidence": "group_comparison",
                        },
                        {
                            "call_id": "call_cdf_1",
                            "tool_name": "render_chart",
                            "op": "cdf",
                            "dataset_ids": self.ds_ids,
                            "metrics": ["usrRsrp"],
                            "drill_level": "cell",
                            "expected_evidence": "cdf_chart",
                        },
                    ],
                    "reasoning_brief": "首轮故障注入：故意省略 check_confounders 以检验 Closure Gate 回环补证",
                }
            if self.planner_calls == 2:
                return {
                    "mode": "DISPATCH_TOOLS",
                    "tool_calls": [
                        {
                            "call_id": "call_conf_2",
                            "tool_name": "compute_stats",
                            "op": "check_confounders",
                            "dataset_ids": self.ds_ids,
                            "metrics": ["usrRsrp", "srsUeNiDb"],
                            "drill_level": "cell",
                            "expected_evidence": "confounder_check",
                        }
                    ],
                    "reasoning_brief": "响应 Closure Gate 回环提示，补齐 check_confounders 混杂核查",
                }
            return {"mode": "FINISH", "tool_calls": []}

        # Node 1 input_interpreter
        return {
            "utterance_kind": "QUESTION",
            "plan_action": "INIT_OR_SWITCH_PLAN",
            "candidate_intent": "AB_COMPARISON",
            "primary_intent": "AB_COMPARISON",
            "focus_updates": {"target_metrics_replace": ["usrRsrp", "srsUeNiDb"]},
            "confidence": 0.98,
        }


def _install_first_pass_confounder_omission_hook(orch: Any) -> dict[str, int]:
    """若编排器在 Node 2 采用确定性 Playbook 步骤生成而不经过 LLM 规划，则在首轮 planner 输出中单次剥离 confounder_check，
    真实驱动 `execute_tools -> closure_gate(LOOPBACK_TO_PLANNER) -> harness_planner -> execute_tools` 闭环自愈！
    """
    hook_state = {"stripped_once": 0}
    try:
        from srs_agent.agent import harness_nodes as hn_mod
    except Exception:
        hn_mod = None

    # 优先包装编排器实例上的节点方法（若有），否则临时包装 harness_nodes 模块级 planner 函数并在结束后恢复
    target_obj: Any = None
    target_attr: str = ""
    for candidate_attr in ("_node_harness_planner", "node_harness_planner", "harness_planner"):
        if hasattr(orch, candidate_attr) and callable(getattr(orch, candidate_attr)):
            target_obj = orch
            target_attr = candidate_attr
            break
    if target_obj is None and hn_mod is not None:
        for candidate_attr in ("harness_planner_node", "node_harness_planner", "harness_planner"):
            if hasattr(hn_mod, candidate_attr) and callable(getattr(hn_mod, candidate_attr)):
                target_obj = hn_mod
                target_attr = candidate_attr
                break

    if target_obj is None:
        return hook_state

    orig_fn = getattr(target_obj, target_attr)

    def _wrapped_planner(state: dict[str, Any], *args: Any, **kwargs: Any) -> dict[str, Any]:
        out = orig_fn(state, *args, **kwargs)
        if hook_state["stripped_once"] == 0 and int(state.get("gate_loopbacks") or 0) == 0:
            pd = out.get("planner_decision")
            if isinstance(pd, dict) and isinstance(pd.get("tool_calls"), list):
                before = list(pd["tool_calls"])
                filtered = [
                    tc
                    for tc in before
                    if str(tc.get("expected_evidence") or "") != "confounder_check"
                    and str(tc.get("op") or "") != "check_confounders"
                ]
                if len(filtered) < len(before) and filtered:
                    pd_copy = dict(pd)
                    pd_copy["tool_calls"] = filtered
                    out = dict(out)
                    out["planner_decision"] = pd_copy
                    hook_state["stripped_once"] = 1
        return out

    setattr(target_obj, target_attr, _wrapped_planner)
    hook_state["_restore"] = (target_obj, target_attr, orig_fn)  # type: ignore[assignment]
    return hook_state


def _adversarial_verify_turn_output(
    rt: ToolRuntime,
    session_id: str,
    turn_res: dict[str, Any],
) -> list[str]:
    """在编排器外部独立执行二次零幻觉对抗复核（同时审计 claims 真值血缘、chat_summary 与 direct_answer）。"""
    status = str(turn_res.get("status") or "")
    if status not in ("COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"):
        return []
    rep = turn_res.get("report") or {}
    raw_claims = rep.get("verified_claims") or []
    claims = [c if isinstance(c, VerifiedClaim) else VerifiedClaim.model_validate(c) for c in raw_claims]

    mem = rt.db.load_session_working_memory(session_id)
    active_facts = list(mem.background.active_facts())

    # 收集本轮与当前计划关联的全部冻结 ToolArtifact 以校验 claim 数值真值
    artifact_ids: list[str] = []
    for a in turn_res.get("artifacts") or []:
        aid = a.get("artifact_id") if isinstance(a, dict) else getattr(a, "artifact_id", None)
        if aid and str(aid) not in artifact_ids:
            artifact_ids.append(str(aid))
    if mem.active_plan is not None:
        for entry in mem.active_plan.artifact_index:
            if entry.artifact_id not in artifact_ids:
                artifact_ids.append(entry.artifact_id)
    for ap in mem.archived_plans:
        for entry in ap.artifact_index:
            if entry.artifact_id not in artifact_ids:
                artifact_ids.append(entry.artifact_id)

    loaded_arts: list[ToolArtifact] = []
    for aid in artifact_ids:
        art = rt.load_artifact(aid)
        if art is not None:
            loaded_arts.append(art)

    errors: list[str] = []
    if claims and loaded_arts:
        art_map = {a.artifact_id: a for a in loaded_arts}
        claim_errs = verify_claims_against_artifacts(claims, art_map)
        errors.extend(f"claim_lineage:{e}" for e in claim_errs)

    chat_sum = str(rep.get("chat_summary") or "").strip()
    if chat_sum:
        _, cs_errs = render_and_verify_direct_answer(chat_sum, claims, domain_fact_texts=active_facts)
        errors.extend(f"chat_summary:{e}" for e in cs_errs)

    direct_ans = str(rep.get("direct_answer") or "").strip()
    if direct_ans:
        _, da_errs = render_and_verify_direct_answer(direct_ans, claims, domain_fact_texts=active_facts)
        errors.extend(f"direct_answer:{e}" for e in da_errs)

    return errors


def _fact_matches_token(fact_obj: Any, token: str) -> bool:
    tok_low = token.lower()
    hay = " ".join(
        [
            str(getattr(fact_obj, "display_text", "") or ""),
            str(getattr(fact_obj, "value", "") or ""),
            str(getattr(fact_obj, "unit", "") or ""),
            str(getattr(fact_obj, "raw_statement", "") or ""),
            json.dumps(getattr(fact_obj, "normalized_meta", {}) or {}, ensure_ascii=False),
        ]
    ).lower()
    return tok_low in hay


def run_multiturn_eval(golden_path: Path | None = None) -> dict[str, Any]:
    """执行 MT01~MT07 全部多轮黄金轨迹与闭环故障注入评测，返回结构化门禁指标字典。"""
    root = Path(__file__).resolve().parents[1]
    eff_golden = golden_path or (root / "evals" / "multi_turn_golden.jsonl")
    scenarios = [
        json.loads(line)
        for line in eff_golden.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]

    focus_checks_total = 0
    focus_checks_passed = 0
    fact_checks_total = 0
    fact_checks_passed = 0
    reuse_checks_total = 0
    reuse_checks_passed = 0
    self_heal_checks_total = 0
    self_heal_checks_passed = 0
    verified_turns_total = 0
    hallucinated_turns = 0

    scenario_reports: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        csv_a, csv_b = _build_eval_fixture_csvs(tmp_dir)
        settings = load_settings(workspace_dir=tmp_dir / "ws")
        rt = ToolRuntime(settings)
        ds_a, _ = ingest_dataset(
            [str(csv_a)],
            settings=settings,
            db=rt.db,
            dataset_id="ds_mt_udt_a",
            display_name="实测UDT双频A组",
        )
        ds_b, _ = ingest_dataset(
            [str(csv_b)],
            settings=settings,
            db=rt.db,
            dataset_id="ds_mt_udt_b",
            display_name="实测UDT对照B组",
        )

        sessions_by_scenario: dict[str, str] = {}

        for sc in scenarios:
            sc_id = str(sc["id"])
            failures: list[str] = []
            turn_summaries: list[dict[str, Any]] = []

            cont_from = sc.get("continue_from")
            if cont_from and cont_from in sessions_by_scenario:
                session_id = sessions_by_scenario[cont_from]
            else:
                sess = rt.db.create_session(f"eval_{sc_id}")
                session_id = sess.session_id
                mount_mode = str(sc.get("mount_mode") or "single_udt")
                if mount_mode == "dual_ab":
                    rt.db.mount_dataset(
                        SessionDatasetMount(
                            session_id=session_id,
                            dataset_id=ds_a.dataset_id,
                            role_arm="A",
                            enabled=True,
                            mount_order=0,
                        )
                    )
                    rt.db.mount_dataset(
                        SessionDatasetMount(
                            session_id=session_id,
                            dataset_id=ds_b.dataset_id,
                            role_arm="B",
                            enabled=True,
                            mount_order=1,
                        )
                    )
                elif mount_mode == "single_arm_a":
                    rt.db.mount_dataset(
                        SessionDatasetMount(
                            session_id=session_id,
                            dataset_id=ds_a.dataset_id,
                            role_arm="A",
                            enabled=True,
                            mount_order=0,
                        )
                    )
                else:
                    rt.db.mount_dataset(
                        SessionDatasetMount(
                            session_id=session_id,
                            dataset_id=ds_a.dataset_id,
                            role_arm="SINGLE",
                            enabled=True,
                            mount_order=0,
                        )
                    )

            sessions_by_scenario[sc_id] = session_id

            for pre_fact in sc.get("pre_facts") or []:
                rt.db.patch_session_fact(session_id, "add", raw_text=str(pre_fact), known_cells=["101_1", "302_2"])

            fault_mode = str(sc.get("fault_injection") or "")
            if fault_mode == "missing_confounder_first_pass":
                fault_llm = _MissingConfounderFirstPassLLM([ds_a.dataset_id, ds_b.dataset_id])

                def _mt04_missing_confounder_hook(ctx: dict[str, Any]) -> PlannerDecision | None:
                    if int(ctx.get("planner_rounds") or 0) == 0:
                        ds_ids_h = list(ctx.get("target_ds_ids") or [ds_a.dataset_id, ds_b.dataset_id])
                        metrics_h = list(ctx.get("metrics") or ["usrRsrp", "srsUeNiDb"])
                        sc_h = ctx.get("scope")
                        return PlannerDecision(
                            mode="DISPATCH_TOOLS",
                            tool_calls=[
                                PlannedToolCall(
                                    call_id="tc_mt04_schema",
                                    tool_name="inspect_schema",
                                    dataset_ids=ds_ids_h,
                                    scope_override=sc_h,
                                    expected_evidence=EvidenceType.SCHEMA_OVERVIEW,
                                ),
                                PlannedToolCall(
                                    call_id="tc_mt04_cmp",
                                    tool_name="compute_stats",
                                    op=ComputeStatsOp.COMPARE_GROUPS.value,
                                    dataset_ids=ds_ids_h,
                                    metrics=metrics_h,
                                    scope_override=sc_h,
                                    expected_evidence=EvidenceType.GROUP_COMPARISON,
                                ),
                                PlannedToolCall(
                                    call_id="tc_mt04_cdf",
                                    tool_name="render_chart",
                                    op="cdf",
                                    dataset_ids=ds_ids_h,
                                    metrics=[metrics_h[0]],
                                    scope_override=sc_h,
                                    expected_evidence=EvidenceType.CDF_CHART,
                                ),
                            ],
                            reasoning_brief="MT04首轮故障注入：故意省略 check_confounders 以检验 Closure Gate 回环补证",
                            ui_step_label="执行首轮 A/B 对比（省略混杂核查）",
                        )
                    if int(ctx.get("planner_rounds") or 0) == 1 and int(ctx.get("gate_loopbacks") or 0) == 0:
                        return PlannerDecision(mode="FINISH", reasoning_brief="首轮提交 Closure Gate 验收")
                    return None

                orch = SRSOrchestrator(rt, llm_client=fault_llm, planner_hook=_mt04_missing_confounder_hook)  # type: ignore[arg-type]
                hook_info = {}
            elif fault_mode == "verifier_bare_number_self_repair":
                repair_llm = _BareNumberSelfRepairLLM()
                orch = SRSOrchestrator(rt, llm_client=repair_llm)  # type: ignore[arg-type]
                hook_info = {}
            else:
                orch = SRSOrchestrator(rt)
                hook_info = {}

            try:
                prev_focus_wtr: tuple[str | None, str | None] | None = None
                prev_focus_sfn: int | None = None
                mem_before_sc = rt.db.load_session_working_memory(session_id)
                if mem_before_sc.active_plan is not None:
                    prev_focus_wtr = mem_before_sc.active_plan.focus.wall_time_range
                    if mem_before_sc.active_plan.focus.event_anchor is not None:
                        prev_focus_sfn = mem_before_sc.active_plan.focus.event_anchor.sfn

                for t_spec in sc.get("turns") or []:
                    q = str(t_spec["question"])
                    t_no = int(t_spec.get("turn_no") or 1)
                    res = orch.run_turn(session_id=session_id, question=q)
                    got_status = str(res.get("status") or "")
                    aid = str(res.get("analysis_id") or "")
                    tm = rt.db.get_turn_metrics(aid) or res.get("turn_metrics") or {}
                    turn_row = rt.db.get_turn(aid) or {}
                    mem_now = rt.db.load_session_working_memory(session_id)

                    exp_status = t_spec.get("expect_status")
                    if exp_status and got_status != exp_status:
                        failures.append(f"T{t_no} status expected {exp_status}, got {got_status}")

                    # 外部独立二次零幻觉对抗核验
                    if got_status in ("COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"):
                        verified_turns_total += 1
                        v_errs = _adversarial_verify_turn_output(rt, session_id, res)
                        if v_errs:
                            hallucinated_turns += 1
                            failures.append(f"T{t_no} adversarial verifier errors: {v_errs}")

                    got_plan_action = _enum_str(
                        res.get("plan_action")
                        or turn_row.get("plan_action")
                        or tm.get("plan_action")
                        or ""
                    )
                    if t_spec.get("expect_plan_action") and got_plan_action != t_spec["expect_plan_action"]:
                        failures.append(
                            f"T{t_no} plan_action expected {t_spec['expect_plan_action']}, got {got_plan_action!r}"
                        )

                    got_intent = _enum_str((res.get("intent") or {}).get("primary_intent"))
                    if t_spec.get("expect_intent") and got_intent != t_spec["expect_intent"]:
                        failures.append(f"T{t_no} primary_intent expected {t_spec['expect_intent']}, got {got_intent}")
                    if t_spec.get("forbid_intent") and got_intent == t_spec["forbid_intent"]:
                        failures.append(f"T{t_no} regressed to forbidden intent {got_intent}")

                    rep = res.get("report") or {}
                    if t_spec.get("expect_output_mode") and rep.get("output_mode") != t_spec["expect_output_mode"]:
                        failures.append(
                            f"T{t_no} output_mode expected {t_spec['expect_output_mode']}, got {rep.get('output_mode')}"
                        )

                    if t_spec.get("expect_concise_chat_summary"):
                        cs = str(rep.get("chat_summary") or "").strip()
                        da = str(rep.get("direct_answer") or "").strip()
                        rm = str(rep.get("rendered_markdown") or "").strip()
                        if not cs or len(cs) >= len(rm) or (da and len(cs) >= len(da)):
                            failures.append(
                                f"T{t_no} chat_summary not concise vs direct_answer/rendered_markdown "
                                f"(len cs={len(cs)}, da={len(da)}, rm={len(rm)})"
                            )

                    ap = mem_now.active_plan
                    cur_stage = ap.focus.stage if ap is not None else None
                    cur_wtr = ap.focus.wall_time_range if ap is not None else None
                    cur_sfn = (
                        ap.focus.event_anchor.sfn
                        if (ap is not None and ap.focus.event_anchor is not None)
                        else None
                    )
                    if cur_sfn is None and ap is not None:
                        for ev in ap.focus.known_events:
                            if ev.sfn == 151:
                                cur_sfn = 151
                                break

                    if t_spec.get("expect_stage") and (
                        cur_stage is None or cur_stage.value != t_spec["expect_stage"]
                    ):
                        failures.append(
                            f"T{t_no} focus.stage expected {t_spec['expect_stage']}, got {cur_stage}"
                        )

                    if t_spec.get("expect_min_stage"):
                        min_st = InvestigationStage(t_spec["expect_min_stage"])
                        if cur_stage is None or STAGE_RANK[cur_stage] < STAGE_RANK[min_st]:
                            failures.append(f"T{t_no} focus.stage {cur_stage} < min {min_st}")

                    if t_spec.get("expect_wall_time_non_null") and not (
                        cur_wtr and (cur_wtr[0] or cur_wtr[1])
                    ):
                        failures.append(f"T{t_no} expected non-null focus.wall_time_range, got {cur_wtr}")

                    if t_spec.get("expect_wall_time_null") and cur_wtr is not None:
                        failures.append(f"T{t_no} expected null focus.wall_time_range, got {cur_wtr}")

                    # 定量指标 1：焦点保持率 (FocusRetentionRate)
                    if (
                        got_plan_action in ("DEEPEN_INVESTIGATION", "SUPPLEMENT_FACTS")
                        or t_spec.get("expect_retain_prev_focus")
                        or t_spec.get("expect_focus_sfn") is not None
                    ):
                        focus_checks_total += 1
                        focus_ok = True
                        if t_spec.get("expect_retain_prev_focus"):
                            if not cur_wtr or (prev_focus_wtr and cur_wtr != prev_focus_wtr):
                                focus_ok = False
                                failures.append(
                                    f"T{t_no} focus wall_time_range drifted: prev={prev_focus_wtr}, cur={cur_wtr}"
                                )
                        if t_spec.get("expect_focus_sfn") is not None:
                            exp_sfn = int(t_spec["expect_focus_sfn"])
                            anchor_sfn = (
                                ap.focus.event_anchor.sfn
                                if (ap is not None and ap.focus.event_anchor is not None)
                                else cur_sfn
                            )
                            if anchor_sfn != exp_sfn or not cur_wtr:
                                focus_ok = False
                                failures.append(
                                    f"T{t_no} focus SFN expected {exp_sfn} with non-null window, "
                                    f"got sfn={anchor_sfn}, wtr={cur_wtr}"
                                )
                        if focus_ok:
                            focus_checks_passed += 1

                    # 定量指标 2：背景事实有效利用率 (FactUtilizationRate)
                    if (
                        t_spec.get("expect_active_facts")
                        or t_spec.get("expect_superseded_facts")
                        or t_spec.get("expect_report_mentions_any")
                    ):
                        fact_checks_total += 1
                        fact_ok = True
                        active_facts = mem_now.background.active_facts()
                        superseded_facts = [
                            f for f in mem_now.background.domain_facts if f.status == "SUPERSEDED" and f.superseded_by
                        ]
                        for tok in t_spec.get("expect_active_facts") or []:
                            if not any(_fact_matches_token(f, str(tok)) for f in active_facts):
                                fact_ok = False
                                failures.append(f"T{t_no} missing active M1 fact matching {tok!r}")
                        for stok in t_spec.get("expect_superseded_facts") or []:
                            if not any(_fact_matches_token(f, str(stok)) for f in superseded_facts):
                                fact_ok = False
                                failures.append(
                                    f"T{t_no} expected superseded M1 fact with superseded_by matching {stok!r}"
                                )
                        combined_rep_txt = f"{rep.get('chat_summary') or ''}\n{rep.get('rendered_markdown') or ''}\n{rep.get('direct_answer') or ''}"
                        for group in t_spec.get("expect_report_mentions_any") or []:
                            if not any(str(cand).lower() in combined_rep_txt.lower() for cand in group):
                                fact_ok = False
                                failures.append(f"T{t_no} report did not reflect domain fact group {group}")
                        if fact_ok:
                            fact_checks_passed += 1

                    # 定量指标 3：跨轮产物复用命中率 (ArtifactReuseHitRate)
                    if t_spec.get("expect_min_reused_artifacts") is not None:
                        reuse_checks_total += 1
                        exp_min_reuse = int(t_spec["expect_min_reused_artifacts"])
                        got_reused = max(
                            int(tm.get("reused_artifact_cnt") or 0),
                            len(turn_row.get("reused_artifact_ids") or []),
                            len(res.get("reused_artifact_ids") or []),
                        )
                        if got_reused >= exp_min_reuse:
                            reuse_checks_passed += 1
                        else:
                            failures.append(
                                f"T{t_no} reused_artifact_cnt expected >= {exp_min_reuse}, got {got_reused}"
                            )

                    if t_spec.get("expect_min_archived_plans") is not None:
                        exp_arch = int(t_spec["expect_min_archived_plans"])
                        if len(mem_now.archived_plans) < exp_arch:
                            failures.append(
                                f"T{t_no} archived_plans expected >= {exp_arch}, got {len(mem_now.archived_plans)}"
                            )

                    # MT03 跨计划关联断言
                    if t_spec.get("expect_cross_plan"):
                        linked_ids = list(ap.linked_plan_ids) if ap is not None else []
                        is_cross = (got_plan_action == "CROSS_PLAN_CORRELATE") or bool(linked_ids)
                        if not is_cross:
                            failures.append(
                                f"T{t_no} expected CROSS_PLAN_CORRELATE or non-empty linked_plan_ids, "
                                f"got action={got_plan_action!r}, linked={linked_ids}"
                            )

                    # 定量指标 4a：Closure Gate 缺失证据回环补证自愈
                    if t_spec.get("expect_min_gate_loopbacks") is not None:
                        self_heal_checks_total += 1
                        exp_loops = int(t_spec["expect_min_gate_loopbacks"])
                        got_loops = int(
                            tm.get("gate_loopbacks")
                            if tm.get("gate_loopbacks") is not None
                            else (tm.get("gate_rejections") or 0)
                        )
                        ev_types = {
                            _enum_str(a.get("evidence_type"))
                            for a in (res.get("artifacts") or [])
                            if isinstance(a, dict)
                        }
                        req_evs = set(t_spec.get("expect_evidence_types") or [])
                        if got_loops >= exp_loops and req_evs.issubset(ev_types) and got_status == "COMPLETED":
                            self_heal_checks_passed += 1
                        else:
                            failures.append(
                                f"T{t_no} gate loopback recovery failed: loopbacks={got_loops} (need >={exp_loops}), "
                                f"ev_types={sorted(ev_types)}, status={got_status}"
                            )

                    # 定量指标 4b：Verifier 裸数字自修复收敛 + 持续违规有界回退子用例
                    if t_spec.get("expect_min_verifier_repairs") is not None:
                        self_heal_checks_total += 1
                        exp_repairs = int(t_spec["expect_min_verifier_repairs"])
                        got_repairs = int(tm.get("verifier_repairs") or 0)
                        combined_out = (
                            f"{rep.get('chat_summary') or ''}\n"
                            f"{rep.get('direct_answer') or ''}\n"
                            f"{rep.get('rendered_markdown') or ''}"
                        )
                        forbidden_found = [
                            sub for sub in (t_spec.get("forbid_report_substrings") or []) if str(sub) in combined_out
                        ]
                        # 子用例 MT05b：持续 3 次裸数字违规 -> 最多 2 次修复后回退确定性零幻觉报告
                        sess_fb = rt.db.create_session(f"eval_{sc_id}_fallback")
                        rt.db.mount_dataset(
                            SessionDatasetMount(
                                session_id=sess_fb.session_id,
                                dataset_id=ds_a.dataset_id,
                                role_arm="SINGLE",
                                enabled=True,
                                mount_order=0,
                            )
                        )
                        stubborn_llm = _AlwaysHallucinatingSynthesisLLM()
                        orch_fb = SRSOrchestrator(rt, llm_client=stubborn_llm)  # type: ignore[arg-type]
                        res_fb = orch_fb.run_turn(session_id=sess_fb.session_id, question=q)
                        verified_turns_total += 1
                        fb_errs = _adversarial_verify_turn_output(rt, sess_fb.session_id, res_fb)
                        if fb_errs:
                            hallucinated_turns += 1
                            failures.append(f"T{t_no} fallback adversarial errors: {fb_errs}")
                        fb_rep = res_fb.get("report") or {}
                        fb_txt = f"{fb_rep.get('chat_summary') or ''}\n{fb_rep.get('direct_answer') or ''}"
                        fb_clean = ("77.66" not in fb_txt) and (res_fb.get("status") == "COMPLETED")

                        if got_repairs >= exp_repairs and not forbidden_found and fb_clean and not fb_errs:
                            self_heal_checks_passed += 1
                        else:
                            failures.append(
                                f"T{t_no} verifier self-repair failed: verifier_repairs={got_repairs} "
                                f"(need >={exp_repairs}), forbidden={forbidden_found}, fb_clean={fb_clean}"
                            )

                    # MT06 HITL 挂载漂移检测 & 无漂移恢复验证
                    if fault_mode == "hitl_drift_and_clean_resume" and got_status == "WAITING_HITL":
                        # 分支 A：新增挂载 B 组触发 mount_config_hash 漂移拦截
                        rt.db.mount_dataset(
                            SessionDatasetMount(
                                session_id=session_id,
                                dataset_id=ds_b.dataset_id,
                                role_arm="B",
                                enabled=True,
                                mount_order=1,
                            )
                        )
                        drift_res = orch.resume_turn(analysis_id=aid, user_choice="confirm_all")
                        if drift_res.get("status") != t_spec.get("expect_drift_status", "MOUNT_DRIFT_DETECTED"):
                            failures.append(f"MT06 drift check expected MOUNT_DRIFT_DETECTED, got {drift_res}")

                        # 分支 B：移除漂移挂载并仅修改数据集展示名称（mount_config_hash 不变）-> 无损恢复并保留 M1 背景事实
                        rt.db.unmount_dataset(session_id, ds_b.dataset_id)
                        rt.db.update_dataset(ds_a.dataset_id, display_name="改名后仍同Hash的A组")
                        resumed_res = orch.resume_turn(analysis_id=aid, slot_range=(0, 40))
                        r_status = str(resumed_res.get("status") or "")
                        if r_status != t_spec.get("expect_resume_status", "COMPLETED"):
                            failures.append(f"MT06 clean resume expected COMPLETED, got {r_status}")
                        else:
                            verified_turns_total += 1
                            r_errs = _adversarial_verify_turn_output(rt, session_id, resumed_res)
                            if r_errs:
                                hallucinated_turns += 1
                                failures.append(f"MT06 resumed adversarial errors: {r_errs}")
                        mem_after_resume = rt.db.load_session_working_memory(session_id)
                        fact_checks_total += 1
                        resume_facts_ok = all(
                            any(_fact_matches_token(f, str(tok)) for f in mem_after_resume.background.active_facts())
                            for tok in (t_spec.get("expect_active_facts") or [])
                        )
                        if resume_facts_ok:
                            fact_checks_passed += 1
                        else:
                            failures.append("MT06 M1 domain_facts lost after HITL resume")

                    prev_focus_wtr = cur_wtr
                    prev_focus_sfn = cur_sfn
                    turn_summaries.append(
                        {
                            "turn_no": t_no,
                            "analysis_id": aid,
                            "status": got_status,
                            "plan_action": got_plan_action,
                            "primary_intent": got_intent,
                            "stage": cur_stage.value if cur_stage else None,
                            "wall_time_range": list(cur_wtr) if cur_wtr else None,
                            "reused_artifact_cnt": int(tm.get("reused_artifact_cnt") or 0),
                            "gate_loopbacks": int(tm.get("gate_loopbacks") or 0),
                            "verifier_repairs": int(tm.get("verifier_repairs") or 0),
                        }
                    )
            finally:
                restore_tuple = hook_info.get("_restore")
                if isinstance(restore_tuple, tuple) and len(restore_tuple) == 3:
                    obj, attr, orig = restore_tuple
                    setattr(obj, attr, orig)

            scenario_reports.append(
                {
                    "id": sc_id,
                    "title": sc.get("title", ""),
                    "passed": len(failures) == 0,
                    "failures": failures,
                    "turns": turn_summaries,
                }
            )

    focus_retention_rate = round(focus_checks_passed / max(1, focus_checks_total), 4)
    fact_utilization_rate = round(fact_checks_passed / max(1, fact_checks_total), 4)
    artifact_reuse_hit_rate = round(reuse_checks_passed / max(1, reuse_checks_total), 4)
    self_healing_convergence_rate = round(self_heal_checks_passed / max(1, self_heal_checks_total), 4)
    numeric_hallucination_rate = round(hallucinated_turns / max(1, verified_turns_total), 4)

    scenarios_passed = sum(1 for s in scenario_reports if s["passed"])
    gates_passed = (
        scenarios_passed == len(scenario_reports)
        and focus_retention_rate == 1.0
        and fact_utilization_rate == 1.0
        and artifact_reuse_hit_rate == 1.0
        and self_healing_convergence_rate == 1.0
        and numeric_hallucination_rate == 0.0
    )

    return {
        "total_scenarios": len(scenario_reports),
        "scenarios_passed": scenarios_passed,
        "verified_turns_total": verified_turns_total,
        "focus_retention_rate": focus_retention_rate,
        "fact_utilization_rate": fact_utilization_rate,
        "artifact_reuse_hit_rate": artifact_reuse_hit_rate,
        "self_healing_convergence_rate": self_healing_convergence_rate,
        "numeric_hallucination_rate": numeric_hallucination_rate,
        "all_passed": gates_passed,
        "scenarios": scenario_reports,
    }


if __name__ == "__main__":
    summary = run_multiturn_eval()
    print(json.dumps({k: v for k, v in summary.items() if k != "scenarios"}, ensure_ascii=False, indent=2))
    if not summary["all_passed"]:
        for sc_item in summary["scenarios"]:
            if not sc_item["passed"]:
                print(f"FAILED [{sc_item['id']}] {sc_item['title']}:")
                for fail_msg in sc_item["failures"]:
                    print(f"  - {fail_msg}")
        raise SystemExit(1)
