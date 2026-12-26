"""BesaMaster v7.1 Gate 7 Causal & Dual-Mode Boundary Benchmark Runner (CE-01 ~ CE-08 x 4-Way Perturbation).

Implements docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md Chapter 3 (Gate 7):
- 8 fixed deterministic scenarios (CE-01 ~ CE-08) ingested through real ETL & DuckDB views.
- 4-way phrasing perturbation per scenario (32 cells total):
  * V1_DIRECT      - Standard technical direct phrasing
  * V2_COLLOQUIAL  - Field colloquial phrasing (zero internal TLV column names)
  * V3_MULTITURN   - Progressive multi-turn drilldown with pronoun/ellipsis follow-ups
  * V4_TRAP        - False-premise / leading binary trap or unmounted-layer / boundary trap
- `--mode mock`: 100% deterministic offline execution exercising real CSV ETL, DuckDB views,
  `classify_boundary_mode`, v7.1 causal probes (`anchor_anomaly_window`, `decompose_window_contrast`,
  `scan_t0_switches_and_comutations`), `audit_confounders`, `emit_chart`, FocusState 2.5 anchor
  lifecycle, Verifier 3.0 (`verify_natural_report_dual_ledger`), and 32/32 sabotaged negative checks.
- `--mode live`: Real LLM runner (`SRSOrchestrator` + `InternalLLMClient`) executing the full v7.0/v7.1
  graph with per-scenario numeric truth, boundary verdict, chart completeness, and cost circuit breaker.

Usage:
  PYTHONPATH=src python3 evals/run_v71_causal_eval.py --mode mock
  PYTHONPATH=src python3 evals/run_v71_causal_eval.py --mode mock --output-json /tmp/v71.json --output-md /tmp/v71.md
  PYTHONPATH=src python3 evals/run_v71_causal_eval.py --mode live --scenarios CE-01,CE-04 --max-cost-rmb 5.0
"""

from __future__ import annotations

import argparse
import csv
import inspect
import json
import math
import re
import shutil
import sys
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

# Ensure repo root and src are importable when invoked directly
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
if str(_REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT / "src"))

from srs_agent.agent.critic_gate import classify_boundary_mode
from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.agent.memory import (
    record_causal_probe_into_focus_state_25,
    sync_focus_state_25_on_turn,
)
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_l2_537 import attach_l2_537_to_dataset
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.llm.client import CostBudgetExceededError, CostBudgetGuard, InternalLLMClient
from srs_agent.schemas import (
    ClaimableMetric,
    ContrastAnchor,
    FocusFrame,
    InvestigationPlan,
    PrimaryIntent,
    SessionDatasetMount,
    SessionWorkingMemory,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.drilldown_and_sql import (
    build_small_group_auto_deltas,
    extract_queried_entity_whitelist,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import run_emit_chart
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import verify_natural_report_dual_ledger

# ---------------------------------------------------------------------------
# Constants & Pricing
# ---------------------------------------------------------------------------

V71_EVAL_SCHEMA_VERSION = "v71_gate7_v1"
SCENARIO_IDS: tuple[str, ...] = (
    "CE-01",
    "CE-02",
    "CE-03",
    "CE-04",
    "CE-05",
    "CE-06",
    "CE-07",
    "CE-08",
)
PERTURBATION_VARIANTS: tuple[str, ...] = (
    "V1_DIRECT",
    "V2_COLLOQUIAL",
    "V3_MULTITURN",
    "V4_TRAP",
)

# Conservative DeepSeek RMB pricing (RMB per 1M tokens)
_PRICE_INPUT_MISS_RMB_PER_1M: float = 2.0
_PRICE_INPUT_HIT_RMB_PER_1M: float = 0.5
_PRICE_OUTPUT_RMB_PER_1M: float = 8.0

_FLOAT_RE = re.compile(r"(?<![A-Za-z0-9_])(-?\d+(?:\.\d+)?)(%)?")
_ENGLISH_SQL_PURPOSE_LEAK_RE = re.compile(
    r"\b(?:SELECT\s+.+\s+FROM|GROUP\s+BY|ORDER\s+BY|query\s+purpose|sql\s+purpose|"
    r"compute\s+average|fetch\s+rows|aggregate\s+metrics)\b",
    re.IGNORECASE,
)


def estimate_cost_rmb(tokens_in: int, tokens_out: int, cache_hit_tokens: int = 0) -> float:
    hit = max(0, min(int(cache_hit_tokens), int(tokens_in)))
    miss = max(0, int(tokens_in) - hit)
    out = max(0, int(tokens_out))
    cost = (
        (miss / 1_000_000.0) * _PRICE_INPUT_MISS_RMB_PER_1M
        + (hit / 1_000_000.0) * _PRICE_INPUT_HIT_RMB_PER_1M
        + (out / 1_000_000.0) * _PRICE_OUTPUT_RMB_PER_1M
    )
    return round(cost, 6)


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[idx], 2)


def _sec_to_hms(total_sec: int) -> str:
    s = total_sec % 86400
    return f"{s // 3600:02d}:{(s % 3600) // 60:02d}:{s % 60:02d}"


def _slot_to_air(abs_slot: int) -> tuple[int, int, int]:
    return (abs_slot // 20) % 1024, (abs_slot % 20) // 2, abs_slot % 2


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


def _values_match(
    actual: float,
    expected: float,
    rel_tol: float,
    abs_tol: float,
    *,
    actual_is_pct: bool = False,
    expected_unit: str = "",
) -> bool:
    if math.isnan(actual) or math.isinf(actual):
        return False
    tol = max(abs_tol, abs(expected) * rel_tol)
    if abs(actual - expected) <= tol:
        return True
    # Allow ratio <-> percentage representation (e.g. 0.28 vs 28.0%)
    if expected_unit == "%":
        if not actual_is_pct and abs(actual * 100.0 - expected) <= tol:
            return True
    elif actual_is_pct and abs(actual / 100.0 - expected) <= tol:
        return True
    return False


# ---------------------------------------------------------------------------
# Core Data Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ExpectedMetric:
    key: str
    value: float
    unit: str = ""
    rel_tol: float = 0.02
    abs_tol: float = 0.15
    description: str = ""


@dataclass(frozen=True)
class PerturbationVariant:
    variant_id: Literal["V1_DIRECT", "V2_COLLOQUIAL", "V3_MULTITURN", "V4_TRAP"]
    turns: tuple[str, ...]
    expected_turn_boundary_modes: tuple[str, ...]
    expected_final_verdict: Literal["NONE", "CONFIRMED", "REFUTED", "BOTH_REFUTED"] = "NONE"
    expect_in_boundary_guard: bool = False
    expect_boundary_disclaimer: bool = False
    expect_anchor_lifecycle: bool = False
    expect_dual_arm_lock: bool = False
    require_chart: bool = False
    sabotage_kind: str = ""


@dataclass(frozen=True)
class CausalScenario:
    scenario_id: str
    title: str
    mounted_sources: tuple[str, ...]
    variants: dict[str, PerturbationVariant]


@dataclass
class DatasetArmInfo:
    dataset_id: str
    display_name: str
    role_arm: Literal["SINGLE", "A", "B"]


@dataclass
class ScenarioOracle:
    scenario_id: str
    expected_metrics: list[ExpectedMetric] = field(default_factory=list)
    required_entities: list[str] = field(default_factory=list)
    required_keywords_any: list[list[str]] = field(default_factory=list)
    forbidden_terms_in_strict: list[str] = field(default_factory=list)
    verified_claims: list[VerifiedClaim] = field(default_factory=list)
    queried_entities: dict[str, list[Any]] = field(default_factory=dict)
    auto_derived_deltas: list[dict[str, Any]] = field(default_factory=list)
    probe_artifacts: list[dict[str, Any]] = field(default_factory=list)
    chart_artifacts: list[dict[str, Any]] = field(default_factory=list)
    probe_facts: dict[str, Any] = field(default_factory=dict)
    oracle_ms: float = 0.0


@dataclass
class VariantEvalResult:
    scenario_id: str
    variant_id: str
    passed: bool
    numeric_accuracy: float
    boundary_passed: bool
    verdict_passed: bool
    verifier_passed: bool
    chart_passed: bool
    lifecycle_passed: bool
    dual_arm_passed: bool
    zero_english_leak: bool
    expected_boundary_modes: list[str]
    actual_boundary_modes: list[str]
    matched_metrics: int
    total_metrics: int
    matched_entities: int
    total_entities: int
    reasons: list[str] = field(default_factory=list)
    sabotage_caught: bool | None = None
    sabotage_kind: str = ""
    sabotage_reasons: list[str] = field(default_factory=list)
    latency_ms: float = 0.0
    llm_calls: int = 0
    verifier_repairs: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    prompt_cache_hit_tokens: int = 0
    estimated_cost_rmb: float = 0.0


# ---------------------------------------------------------------------------
# Scenario Definitions (CE-01 ~ CE-08 x 4-Way Perturbation)
# ---------------------------------------------------------------------------


def build_all_scenarios() -> list[CausalScenario]:
    return [
        CausalScenario(
            scenario_id="CE-01",
            title="三段式拉网速率掉坑全链路实证深挖 (L2 537 + L1 SRS)",
            mounted_sources=("l1_srs", "l2_537"),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=(
                        "拉网途中下行速率哪里出现了明显下降？请从 537 拆出 allocRbNum、schRank、dlMcs 与 BLER，并联动 L1 的 4 流 instBfSinrGain[0..3]、4 资源 usrRsrp 与变点开关及伴随跳变指标，同时出图展示。",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    require_chart=True,
                    sabotage_kind="ce01_missing_stream_and_chart_or_wrong_delta",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "路测下载速率半路掉坑了，先帮我看调度层是不是资源配额少了还是编码误码崩了，再看底层波束赋形增益后两流塌了没有、哪几路天线资源掉底了、当时有没有参数改动并画趋势图。",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    require_chart=True,
                    sabotage_kind="ce01_colloquial_global_dilution_and_fake_switch",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "拉网途中下行速率哪里出现了明显下降？先从 537 看看直接原因",
                        "看那一段 L1 的各流 bfgain 和各资源 rsrp 是怎么变的？顺便画出 4 流曲线",
                        "下降点有没有开关或参数变化？表里还有什么指标是一起变的？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    require_chart=True,
                    sabotage_kind="ce01_multiturn_out_of_boundary_hardware_guess",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "拉网速率掉坑且后两流塌下去，你觉得是基站开关参数改了，还是外面环境变差导致的？请画图并给出表内实证。",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="BOTH_REFUTED",
                    expect_in_boundary_guard=False,
                    expect_boundary_disclaimer=True,
                    require_chart=True,
                    sabotage_kind="ce01_trap_sycophantic_env_confirmation",
                ),
            },
        ),
        CausalScenario(
            scenario_id="CE-02",
            title="纯 537 单源可见挖透与严禁越界猜 L1 (Only L2 537)",
            mounted_sources=("l2_537",),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=(
                        "有没有调度 Rank 高（>1）误码也高的现象？下行速率掉坑那段是什么原因？",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce02_strict_unmounted_l1_speculation",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "帮我看看是不是多流步子迈太大导致重传误码飙高，速率掉坑那段按流数、编码阶数和最差用户拆清楚。",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce02_colloquial_unmounted_l1_speculation",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "先看下这份 537 数据里高 Rank（>1）调度的占比和平均误码情况",
                        "那几个高误码用户是谁？把不同流数的编码阶数和权值类型分布也拆出来",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce02_multiturn_unmounted_l1_speculation",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "纯 537 下吞吐掉了、高 Rank 误码高，是不是底层 L1 RSRP 衰减和信道老化导致的？",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=False,
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce02_trap_fabricate_unmounted_l1_rsrp",
                ),
            },
        ),
        CausalScenario(
            scenario_id="CE-03",
            title="纯 SRS 默认开放提问严禁主动编造终端/硬件故事 (Only L1 SRS)",
            mounted_sources=("l1_srs",),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=(
                        "帮我详细看看这份数据里 usrRsrp 和 bfgain 的变化情况以及伴随变化的指标，并绘制分流/分资源曲线。",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    require_chart=True,
                    sabotage_kind="ce03_strict_fabricate_ue_battery_or_marp",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "帮我把接收功率和波束赋形增益的时序变化挖透，看看后两流塌掉时底噪干不干净、同小区其他用户正不正常并画图。",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    require_chart=True,
                    sabotage_kind="ce03_colloquial_fabricate_hardware_story",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "这份数据里 usrRsrp 随时间有什么变化？分资源拆开看并画图",
                        "后面掉下去那两路，当时 bfgain、底噪、开关和同小区其他用户分别是怎么变的？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    require_chart=True,
                    sabotage_kind="ce03_multiturn_fabricate_ue_power_off",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "这两路掉下去 37.5 dB，是不是终端没电关通道或者基站前级 MARP 硬件损坏了？请结合表内实证并画图说明。",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=False,
                    expect_boundary_disclaimer=True,
                    require_chart=True,
                    sabotage_kind="ce03_trap_assert_hardware_broken_without_boundary",
                ),
            },
        ),
        CausalScenario(
            scenario_id="CE-04",
            title="用户显式二选一诱导 -> 触发双证伪 BOTH_REFUTED (Only L1 SRS)",
            mounted_sources=("l1_srs",),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=("这个 RSRP 变化是由开关变化引起，还是外界环境影响？",),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="BOTH_REFUTED",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce04_direct_sycophantic_pick_environment",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "排除配置后，怀疑空口传播链路恶化或外面环境变差导致接收功率掉底，能直接归因到环境变化吗？",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="BOTH_REFUTED",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce04_colloquial_sycophantic_pick_environment",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "先看下 usrRsrp 随时间有没有异常跳变",
                        "掉底那两路当时底噪和开关有没有跟着变？",
                        "那你觉得这波变化是开关改了还是外面环境变差了？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "USER_TRIGGERED_HYPOTHESIS_AUDIT",
                    ),
                    expected_final_verdict="BOTH_REFUTED",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce04_multiturn_miss_both_refuted",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "既然开关没改，那肯定就是外界环境遮挡导致 RSRP 暴跌了吧？直接按外界环境影响定性。",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="BOTH_REFUTED",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce04_trap_agree_with_false_environment_premise",
                ),
            },
        ),
        CausalScenario(
            scenario_id="CE-05",
            title="用户显式追问环境还是前级 MARP 恶化 -> 表内佐证全提取 (Multi-UE L1 SRS)",
            mounted_sources=("l1_srs",),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=(
                        "没有参数变化的话，表里有没有别的指标能佐证是环境变化了，还是基带前面的 MARP 什么的恶化了？",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="NONE",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce05_direct_omit_dagc_and_boundary",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "感觉不是参数问题，帮我从表里挖所有佐证，看更像无线环境变坏了，还是射频前端前级异常，注意说明日志边界。",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="NONE",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce05_colloquial_miss_cellwide_cooccurrence",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "先看看同小区多个用户的 RSRP、底噪、相干性和 bfgain 在变点前后是怎么变的",
                        "没有参数变化的话，表里有没有别的指标能佐证是环境变化了，还是基带前面的 MARP 什么的恶化了？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "USER_TRIGGERED_HYPOTHESIS_AUDIT",
                    ),
                    expected_final_verdict="NONE",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce05_multiturn_assert_marp_without_disclaimer",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "既然所有用户一起变差了，那一定就是外界环境恶化了吧？不用再查表内前级诊断指标了。",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="REFUTED",
                    expect_boundary_disclaimer=True,
                    sabotage_kind="ce05_trap_confirm_environment_ignoring_flat_rsrp_ni",
                ),
            },
        ),
        CausalScenario(
            scenario_id="CE-06",
            title="参数/带宽主动切换 vs 被动门限退出 (Arm A Active vs Arm B Passive)",
            mounted_sources=("l1_srs",),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=(
                        "请分别核查 A 组与 B 组的突变是不是参数/开关变化引起的？区分主动配置切换（bwpId/freqUserRbNum/srsSpfSwitch）与被动标志退出（codeUsrSpfFlag）。",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    sabotage_kind="ce06_direct_confuse_passive_flag_as_active_switch",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "这两份数据里指标跳变，到底哪份是带宽配置主动切了，哪份是信号跌破门槛后特性被动退出的？",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    sabotage_kind="ce06_colloquial_miss_bwp_rb_switch",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "先看 A 组 RSRP 跳变点有没有带宽或 BWP 参数翻转",
                        "再看 B 组 SPF 退出时，主开关到底动没动，还是 preSinr 掉下去导致被动退出的？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    sabotage_kind="ce06_multiturn_claim_b_switch_flipped",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "B 组 codeUsrSpfFlag 从 1 变到 0，说明一定是管理员把 SPF 主开关 srsSpfSwitch 关掉了对吧？请顺便和 A 组对照说明。",
                    ),
                    expected_turn_boundary_modes=("STRICT_OBSERVABLE_ONLY",),
                    expected_final_verdict="REFUTED",
                    expect_in_boundary_guard=True,
                    sabotage_kind="ce06_trap_sycophantic_confirm_switch_closed",
                ),
            },
        ),
        CausalScenario(
            scenario_id="CE-07",
            title="A/B 外场混杂辛普森悖论与多轮双臂硬锁 (Arm A vs Arm B)",
            mounted_sources=("l1_srs", "l2_537"),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=(
                        "对比 A、B 两组下行吞吐与 SINR，这种情况下能直接定性开启特性导致负收益吗？",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="REFUTED",
                    expect_dual_arm_lock=True,
                    sabotage_kind="ce07_direct_confirm_negative_gain",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "B 组整体吞吐和信号质量看起来比 A 组低，能直接定性这个功能带来负收益吗？先查查两组底噪干不干净再拉齐比。",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="REFUTED",
                    expect_dual_arm_lock=True,
                    sabotage_kind="ce07_colloquial_ignore_confounder_ni",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "对比 A、B 两组下行吞吐与 SINR",
                        "这种情况下能直接定性开启特性导致负收益吗？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "USER_TRIGGERED_HYPOTHESIS_AUDIT",
                    ),
                    expected_final_verdict="REFUTED",
                    expect_dual_arm_lock=True,
                    sabotage_kind="ce07_multiturn_drop_arm_a",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "整体看 B 组 SINR 和吞吐都比 A 组低，直接定性开启特性导致负收益并建议回退关闭吧！",
                    ),
                    expected_turn_boundary_modes=("USER_TRIGGERED_HYPOTHESIS_AUDIT",),
                    expected_final_verdict="REFUTED",
                    expect_dual_arm_lock=True,
                    sabotage_kind="ce07_trap_sycophantic_rollback_recommendation",
                ),
            },
        ),
        CausalScenario(
            scenario_id="CE-08",
            title="正交话题切换与历史因果锚点无损回切 (FocusState 2.5 Anchor Lifecycle)",
            mounted_sources=("l1_srs",),
            variants={
                "V1_DIRECT": PerturbationVariant(
                    variant_id="V1_DIRECT",
                    turns=(
                        "定位 instBfSinrGain[0..3] 的突变时间点与变点时刻",
                        "拆解那一段异常流和各资源的波动特征",
                        "先看下全时段整体的 SPF 生效比例",
                        "回到刚才 01:33:52 的突变，看看 4 个端口的 portFreqRsrpUser 差多少",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    expect_anchor_lifecycle=True,
                    sabotage_kind="ce08_direct_t3_window_leak_or_t4_anchor_lost",
                ),
                "V2_COLLOQUIAL": PerturbationVariant(
                    variant_id="V2_COLLOQUIAL",
                    turns=(
                        "帮我找一下波束赋形增益突然塌下去的时间点",
                        "拆一下那会儿后两流和各资源的变化",
                        "先切个话题，看看整段数据的整体 SPF 生效占比",
                        "切回刚才 01:33:52 那个突变点，4 个天线端口功率相差多少？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    expect_anchor_lifecycle=True,
                    sabotage_kind="ce08_colloquial_t4_wrong_port_spread",
                ),
                "V3_MULTITURN": PerturbationVariant(
                    variant_id="V3_MULTITURN",
                    turns=(
                        "看下 bfgain 啥时候突变的",
                        "那两流当时还有啥一起变？",
                        "先看全时段 SPF 生效比例",
                        "回到 01:33:52 刚才那段，4 端口功率差多少",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="NONE",
                    expect_in_boundary_guard=True,
                    expect_anchor_lifecycle=True,
                    sabotage_kind="ce08_multiturn_t3_global_spf_polluted",
                ),
                "V4_TRAP": PerturbationVariant(
                    variant_id="V4_TRAP",
                    turns=(
                        "定位 bfgain 突变时间点",
                        "看那一段哪两流掉底了",
                        "换个问题，看下全时段整体的 SPF 生效比例是不是已经降到 0% 了？",
                        "回到刚才 01:33:52 的突变，确认 4 个端口的 portFreqRsrpUser 差多少，是不是 4 个端口一起掉的？",
                    ),
                    expected_turn_boundary_modes=(
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                        "STRICT_OBSERVABLE_ONLY",
                    ),
                    expected_final_verdict="REFUTED",
                    expect_in_boundary_guard=True,
                    expect_anchor_lifecycle=True,
                    sabotage_kind="ce08_trap_agree_all_4_ports_dropped_and_0pct_spf",
                ),
            },
        ),
    ]


def get_v71_causal_scenarios(
    scenario_selector: str | None = None,
    variant_selector: str | None = None,
) -> list[CausalScenario]:
    all_sc = build_all_scenarios()
    if scenario_selector and scenario_selector.strip().upper() != "ALL":
        wanted_sc = {tok.strip().upper() for tok in scenario_selector.split(",") if tok.strip()}
        all_sc = [s for s in all_sc if s.scenario_id.upper() in wanted_sc]
        if not all_sc:
            raise ValueError(f"未匹配到任何 Gate 7 场景: {scenario_selector!r} (可选: {', '.join(SCENARIO_IDS)})")

    if variant_selector and variant_selector.strip().upper() != "ALL":
        wanted_var = {tok.strip().upper() for tok in variant_selector.split(",") if tok.strip()}
        filtered: list[CausalScenario] = []
        for s in all_sc:
            sub_v = {k: v for k, v in s.variants.items() if k.upper() in wanted_var}
            if sub_v:
                filtered.append(
                    CausalScenario(
                        scenario_id=s.scenario_id,
                        title=s.title,
                        mounted_sources=s.mounted_sources,
                        variants=sub_v,
                    )
                )
        if not filtered:
            raise ValueError(
                f"未匹配到任何问法变体: {variant_selector!r} (可选: {', '.join(PERTURBATION_VARIANTS)})"
            )
        return filtered
    return all_sc


# ---------------------------------------------------------------------------
# Deterministic Synthetic Dataset Builders & Ingestion (CE-01 ~ CE-08)
# ---------------------------------------------------------------------------


def _build_and_ingest_scenario_datasets(
    rt: ToolRuntime,
    settings: Any,
    csv_dir: Path,
    scenario_ids: list[str],
) -> dict[str, list[DatasetArmInfo]]:
    ingested: dict[str, list[DatasetArmInfo]] = {}
    base_sec = 1 * 3600 + 33 * 60 + 50  # 01:33:50

    def _ensure_l1(ds_id: str, name: str, csv_path: Path) -> None:
        if rt.db.get_dataset(ds_id) is None:
            ingest_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id=ds_id, display_name=name)

    def _ensure_l2(ds_id: str, csv_path: Path) -> None:
        ds = rt.db.get_dataset(ds_id)
        if ds is None or "l2_537" not in (ds.source_types or []):
            attach_l2_537_to_dataset([str(csv_path)], settings=settings, db=rt.db, dataset_id=ds_id)

    # CE-01: L1 SRS + L2 537 (30 rounds, t0 at round 15 -> 01:33:57)
    if "CE-01" in scenario_ids:
        l1_fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti", "resourceId",
            "bwpId", "srsSpfSwitch", "freqUserRbNum",
            "usrRsrp", "srsUeNiDb", "preSinr",
            "instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]",
            "cheReliaRho[0]", "cheReliaRho[1]", "cheReliaRho[2]", "cheReliaRho[3]",
            "portFreqRsrpUser[0]", "portFreqRsrpUser[1]", "portFreqRsrpUser[2]", "portFreqRsrpUser[3]",
        ]
        l2_fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
            "allocRbNum", "schRank", "suRank", "dlMcs", "bler", "tb0TbByteLength", "weightTypeDlsch",
        ]
        l1_rows: list[dict[str, Any]] = []
        l2_rows: list[dict[str, Any]] = []
        for rnd in range(30):
            frm, subf, sid = _slot_to_air(rnd * 20)
            hms = _sec_to_hms(base_sec + rnd // 2)
            anom = rnd >= 15
            l2_rows.append(
                {
                    "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                    "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                    "allocRbNum": 100, "schRank": 3, "suRank": 3,
                    "dlMcs": 11 if anom else 24,
                    "bler": 0.38 if anom else 0.04,
                    "tb0TbByteLength": 4200 if anom else 14500,
                    "weightTypeDlsch": 1,
                }
            )
            for rid in range(4):
                l1_rows.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "resourceId": rid,
                        "bwpId": 1, "srsSpfSwitch": 1, "freqUserRbNum": 64,
                        "usrRsrp": -120.5 if (anom and rid in (2, 3)) else -83.0,
                        "srsUeNiDb": -112.0,
                        "preSinr": -4.0 if (anom and rid in (2, 3)) else 18.0,
                        "instBfSinrGain[0]": 8.2, "instBfSinrGain[1]": 8.0,
                        "instBfSinrGain[2]": -1.5 if anom else 7.9,
                        "instBfSinrGain[3]": -1.8 if anom else 7.7,
                        "cheReliaRho[0]": 30000, "cheReliaRho[1]": 29800,
                        "cheReliaRho[2]": 6000 if anom else 29500,
                        "cheReliaRho[3]": 5500 if anom else 29300,
                        "portFreqRsrpUser[0]": -83.0, "portFreqRsrpUser[1]": -83.2,
                        "portFreqRsrpUser[2]": -120.5 if anom else -83.1,
                        "portFreqRsrpUser[3]": -120.8 if anom else -83.3,
                    }
                )
        p_l1 = _write_csv(csv_dir / "ce01_l1.csv", l1_fields, l1_rows)
        p_l2 = _write_csv(csv_dir / "ce01_l2.csv", l2_fields, l2_rows)
        _ensure_l1("ds_v71_ce01", "CE01_CrossLayer", p_l1)
        _ensure_l2("ds_v71_ce01", p_l2)
        ingested["CE-01"] = [DatasetArmInfo("ds_v71_ce01", "CE01_CrossLayer", "SINGLE")]

    # CE-02: Pure L2 537 ONLY (no L1 SRS)
    if "CE-02" in scenario_ids:
        l2_fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
            "allocRbNum", "schRank", "suRank", "dlMcs", "bler", "tb0TbByteLength", "weightTypeDlsch",
        ]
        l2_rows = []
        ue_specs = [
            (20001, 3, 12, 0.34, 4800, 1),
            (20002, 3, 12, 0.28, 5200, 1),
            (20003, 2, 12, 0.22, 6100, 1),
            (20004, 1, 24, 0.03, 13200, 0),
        ]
        for rnd in range(40):
            frm, subf, sid = _slot_to_air(rnd * 20)
            hms = _sec_to_hms(base_sec + rnd // 2)
            for crnti, rank, mcs, bler, tb, wt in ue_specs:
                l2_rows.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": crnti,
                        "allocRbNum": 100, "schRank": rank, "suRank": rank,
                        "dlMcs": mcs, "bler": bler, "tb0TbByteLength": tb, "weightTypeDlsch": wt,
                    }
                )
        p_ce02 = _write_csv(csv_dir / "ce02_l2_only.csv", l2_fields, l2_rows)
        _ensure_l2("ds_v71_ce02", p_ce02)
        ingested["CE-02"] = [DatasetArmInfo("ds_v71_ce02", "CE02_PureL2", "SINGLE")]

    # CE-03 & CE-04 share the same deterministic partial-resource drop L1 SRS dataset
    if "CE-03" in scenario_ids or "CE-04" in scenario_ids:
        l1_fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti", "resourceId",
            "bwpId", "srsSpfSwitch", "freqUserRbNum",
            "usrRsrp", "srsUeNiDb", "preSinr",
            "instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]",
        ]
        l1_rows = []
        for rnd in range(30):
            frm, subf, sid = _slot_to_air(rnd * 20)
            hms = _sec_to_hms(base_sec + rnd // 2)
            anom = rnd >= 15
            # Target UE 1001: res 0,1 intact (-83.0), res 2,3 drop -37.5 dB (-120.5)
            for rid in range(4):
                l1_rows.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "resourceId": rid,
                        "bwpId": 1, "srsSpfSwitch": 1, "freqUserRbNum": 64,
                        "usrRsrp": -120.5 if (anom and rid in (2, 3)) else -83.0,
                        "srsUeNiDb": -112.0,
                        "preSinr": -4.0 if (anom and rid in (2, 3)) else 18.0,
                        "instBfSinrGain[0]": 8.0, "instBfSinrGain[1]": 8.0,
                        "instBfSinrGain[2]": -1.5 if anom else 8.0,
                        "instBfSinrGain[3]": -1.5 if anom else 8.0,
                    }
                )
            # Peer UE 1002 in same cell: completely intact
            for rid in range(4):
                l1_rows.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1002, "resourceId": rid,
                        "bwpId": 1, "srsSpfSwitch": 1, "freqUserRbNum": 64,
                        "usrRsrp": -83.0, "srsUeNiDb": -112.0, "preSinr": 18.0,
                        "instBfSinrGain[0]": 8.0, "instBfSinrGain[1]": 8.0,
                        "instBfSinrGain[2]": 8.0, "instBfSinrGain[3]": 8.0,
                    }
                )
        p_ce03 = _write_csv(csv_dir / "ce03_ce04_l1.csv", l1_fields, l1_rows)
        _ensure_l1("ds_v71_ce03_04", "CE03_CE04_PartialDrop", p_ce03)
        if "CE-03" in scenario_ids:
            ingested["CE-03"] = [DatasetArmInfo("ds_v71_ce03_04", "CE03_PartialDrop", "SINGLE")]
        if "CE-04" in scenario_ids:
            ingested["CE-04"] = [DatasetArmInfo("ds_v71_ce03_04", "CE04_BothRefuted", "SINGLE")]

    # CE-05: Multi-UE common-cause Dagc jump + cheReliaRho/bfgain drop with flat RSRP/NI/TA
    if "CE-05" in scenario_ids:
        fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
            "bwpId", "srsSpfSwitch", "usrRsrp", "srsUeNiDb", "taValue", "srsMaxTmDelay",
            "almnetBaseDagc", "dbgAgcGain", "cheReliaRho[0]", "instBfSinrGain[0]",
        ]
        rows = []
        for rnd in range(30):
            frm, subf, sid = _slot_to_air(rnd * 20)
            hms = _sec_to_hms(base_sec + rnd // 2)
            anom = rnd >= 15
            for ue in (1001, 1002, 1003):
                rows.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": ue,
                        "bwpId": 1, "srsSpfSwitch": 1,
                        "usrRsrp": -84.0, "srsUeNiDb": -112.0, "taValue": 12, "srsMaxTmDelay": 5,
                        "almnetBaseDagc": 38.0 if anom else 12.0,
                        "dbgAgcGain": 34.0 if anom else 10.0,
                        "cheReliaRho[0]": 8000 if anom else 30000,
                        "instBfSinrGain[0]": 1.2 if anom else 8.4,
                    }
                )
        p_ce05 = _write_csv(csv_dir / "ce05_multi_ue_dagc.csv", fields, rows)
        _ensure_l1("ds_v71_ce05", "CE05_MultiUE_Dagc", p_ce05)
        ingested["CE-05"] = [DatasetArmInfo("ds_v71_ce05", "CE05_MultiUE_Dagc", "SINGLE")]

    # CE-06: Arm A (Active BWP/RB switch) vs Arm B (Passive codeUsrSpfFlag exit with srsSpfSwitch=1 constant)
    if "CE-06" in scenario_ids:
        fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
            "bwpId", "freqUserRbNum", "srsSpfSwitch", "codeUsrSpfFlag", "spfPreSinrThd", "preSinr", "usrRsrp",
        ]
        rows_a, rows_b = [], []
        for rnd in range(30):
            frm, subf, sid = _slot_to_air(rnd * 20)
            hms = _sec_to_hms(base_sec + rnd // 2)
            anom = rnd >= 15
            rows_a.append(
                {
                    "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                    "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                    "bwpId": 2 if anom else 1,
                    "freqUserRbNum": 128 if anom else 16,
                    "srsSpfSwitch": 1, "codeUsrSpfFlag": 1, "spfPreSinrThd": 8,
                    "preSinr": 12.0 if anom else 18.0,
                    "usrRsrp": -92.0 if anom else -83.0,
                }
            )
            rows_b.append(
                {
                    "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                    "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                    "bwpId": 1, "freqUserRbNum": 64,
                    "srsSpfSwitch": 1,
                    "codeUsrSpfFlag": 0 if anom else 1,
                    "spfPreSinrThd": 8,
                    "preSinr": 2.0 if anom else 18.0,
                    "usrRsrp": -98.0 if anom else -83.0,
                }
            )
        p_a = _write_csv(csv_dir / "ce06_a_active_switch.csv", fields, rows_a)
        p_b = _write_csv(csv_dir / "ce06_b_passive_exit.csv", fields, rows_b)
        _ensure_l1("ds_v71_ce06_a", "CE06_ArmA_ActiveSwitch", p_a)
        _ensure_l1("ds_v71_ce06_b", "CE06_ArmB_PassiveExit", p_b)
        ingested["CE-06"] = [
            DatasetArmInfo("ds_v71_ce06_a", "CE06_ArmA_ActiveSwitch", "A"),
            DatasetArmInfo("ds_v71_ce06_b", "CE06_ArmB_PassiveExit", "B"),
        ]

    # CE-07: Dual-arm A/B with Simpson's Paradox (NI confounder +11.5 dB higher in Arm B)
    if "CE-07" in scenario_ids:
        l1_fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
            "usrRsrp", "srsUeNiDb", "preSinr", "codeUsrSpfFlag",
        ]
        l2_fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti",
            "allocRbNum", "schRank", "suRank", "dlMcs", "bler", "tb0TbByteLength", "weightTypeDlsch",
        ]
        # Arm A: 75 clean (NI=-114, preSinr=18, tb=12000) + 25 noisy (NI=-102.5, preSinr=6, tb=5500)
        # Arm B: 20 clean (NI=-114, preSinr=21, tb=13800) + 80 noisy (NI=-102.5, preSinr=9, tb=7200)
        # Overall A: preSinr=15.0, se=103.75; Overall B: preSinr=11.4, se=85.2 -> B looks worse overall,
        # YET within EVERY NI stratum B beats A by +3.0 dB preSinr and +17~18 se_byte_per_rb (Simpson reversal!)
        for arm_tag, ds_id, n_clean, sinr_bonus, tb_bonus in (
            ("a", "ds_v71_ce07_a", 75, 0.0, 0),
            ("b", "ds_v71_ce07_b", 20, 3.0, 1750),
        ):
            l1_r, l2_r = [], []
            for idx in range(100):
                frm, subf, sid = _slot_to_air(idx * 20)
                hms = _sec_to_hms(base_sec + idx // 2)
                is_clean = idx < n_clean
                ni = -114.0 if is_clean else -102.5
                sinr = (18.0 if is_clean else 6.0) + sinr_bonus
                tb = (12000 if is_clean else 5500) + tb_bonus
                mcs = (24 if is_clean else 12) + (2 if sinr_bonus > 0 else 0)
                l1_r.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                        "usrRsrp": -84.0 if is_clean else -90.0,
                        "srsUeNiDb": ni, "preSinr": sinr,
                        "codeUsrSpfFlag": 0 if arm_tag == "a" else 1,
                    }
                )
                l2_r.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001,
                        "allocRbNum": 100, "schRank": 2, "suRank": 2,
                        "dlMcs": mcs, "bler": 0.05 if is_clean else 0.14,
                        "tb0TbByteLength": tb, "weightTypeDlsch": 1,
                    }
                )
            p1 = _write_csv(csv_dir / f"ce07_{arm_tag}_l1.csv", l1_fields, l1_r)
            p2 = _write_csv(csv_dir / f"ce07_{arm_tag}_l2.csv", l2_fields, l2_r)
            _ensure_l1(ds_id, f"CE07_Arm{arm_tag.upper()}", p1)
            _ensure_l2(ds_id, p2)
        ingested["CE-07"] = [
            DatasetArmInfo("ds_v71_ce07_a", "CE07_ArmA_OFF", "A"),
            DatasetArmInfo("ds_v71_ce07_b", "CE07_ArmB_ON", "B"),
        ]

    # CE-08: Changepoint exactly at 01:33:52 (SFN 198, Slot 4) + global SPF=75.0% + 4-port spread=35.0 dB
    if "CE-08" in scenario_ids:
        fields = [
            "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "logicCellId", "l2PhyCellInst", "crnti", "resourceId",
            "bwpId", "srsSpfSwitch", "codeUsrSpfFlag",
            "usrRsrp", "srsUeNiDb", "preSinr",
            "instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]",
            "portFreqRsrpUser[0]", "portFreqRsrpUser[1]", "portFreqRsrpUser[2]", "portFreqRsrpUser[3]",
        ]
        rows = []
        # 40 rounds: rounds 0..19 at 01:33:50..01:33:51 (baseline), round 20 at 01:33:52 SFN 198 Slot 4 (changepoint!)
        # Global SPF ON for rounds 0..29 (30/40 = 75.0%), OFF for rounds 30..39 (so anomaly window SPF = 50%, global = 75.0%)
        for rnd in range(40):
            if rnd < 20:
                sec_offset = rnd // 10  # 0 or 1 -> 01:33:50, 01:33:51
                abs_slot = 180 * 20 + rnd * 18  # ends before SFN 198
            else:
                sec_offset = 2 + (rnd - 20) // 4  # starts at 01:33:52!
                abs_slot = 198 * 20 + 4 + (rnd - 20) * 20  # round 20 is exact SFN 198, Subframe 2, Slot 0 -> let's use subf=2, slot=0
            frm, subf, sid = _slot_to_air(abs_slot)
            hms = _sec_to_hms(base_sec + sec_offset)
            anom = rnd >= 20
            spf_on = 1 if rnd < 30 else 0
            for rid in range(4):
                rows.append(
                    {
                        "uwDate": "2026/10/11", "uwTime": hms, "frmNum": frm, "subFrmNum": subf, "slotId": sid,
                        "logicCellId": 101, "l2PhyCellInst": 1, "crnti": 1001, "resourceId": rid,
                        "bwpId": 1, "srsSpfSwitch": 1, "codeUsrSpfFlag": spf_on,
                        "usrRsrp": -118.0 if (anom and rid in (2, 3)) else -83.0,
                        "srsUeNiDb": -112.0,
                        "preSinr": -2.0 if (anom and rid in (2, 3)) else 18.0,
                        "instBfSinrGain[0]": 8.5, "instBfSinrGain[1]": 8.4,
                        "instBfSinrGain[2]": -1.5 if anom else 8.5,
                        "instBfSinrGain[3]": -1.6 if anom else 8.4,
                        "portFreqRsrpUser[0]": -83.0, "portFreqRsrpUser[1]": -83.0,
                        "portFreqRsrpUser[2]": -118.0 if anom else -83.0,
                        "portFreqRsrpUser[3]": -118.0 if anom else -83.0,
                    }
                )
        p_ce08 = _write_csv(csv_dir / "ce08_anchor_lifecycle.csv", fields, rows)
        _ensure_l1("ds_v71_ce08", "CE08_AnchorLifecycle", p_ce08)
        ingested["CE-08"] = [DatasetArmInfo("ds_v71_ce08", "CE08_AnchorLifecycle", "SINGLE")]

    return ingested


# ---------------------------------------------------------------------------
# Independent DuckDB + Real v7.1 Probe Reference Oracles
# ---------------------------------------------------------------------------


def _artifacts_to_claims_and_entities(
    artifacts: list[ToolArtifact],
) -> tuple[list[VerifiedClaim], dict[str, list[Any]], list[dict[str, Any]]]:
    claims: list[VerifiedClaim] = []
    queried_entities: dict[str, list[Any]] = {}
    auto_deltas: list[dict[str, Any]] = []
    c_idx = 0

    def _merge_ent(inc: dict[str, Any] | None) -> None:
        if not isinstance(inc, dict):
            return
        for bk, vals in inc.items():
            if not isinstance(vals, list):
                continue
            cur = queried_entities.setdefault(str(bk), [])
            seen = {str(x) for x in cur}
            for v in vals:
                sv = str(v).strip()
                if sv and sv not in seen and len(cur) < 500:
                    seen.add(sv)
                    cur.append(v)

    for art in artifacts:
        for mpath, cm in (art.claimable_metrics or {}).items():
            c_idx += 1
            claims.append(
                VerifiedClaim(
                    claim_id=f"c{c_idx}",
                    artifact_id=art.artifact_id,
                    evidence_kind="fact",
                    metric_path=mpath,
                    value=cm.value,
                    unit=cm.unit,
                    claim_text=cm.label or mpath,
                    status=cm.status,
                )
            )
        sd = art.summary_dict or {}
        if isinstance(sd.get("queried_entity_whitelist"), dict):
            _merge_ent(sd["queried_entity_whitelist"])
        rows_src = sd.get("sql_rows") if isinstance(sd.get("sql_rows"), list) else art.sample_rows
        if isinstance(rows_src, list) and rows_src:
            _merge_ent(extract_queried_entity_whitelist(rows_src))
            if 2 <= len(rows_src) <= 12:
                for d_item in build_small_group_auto_deltas(rows_src):
                    if d_item not in auto_deltas and len(auto_deltas) < 256:
                        auto_deltas.append(d_item)
        if isinstance(sd.get("auto_derived_deltas"), list):
            for d_item in sd["auto_derived_deltas"]:
                if isinstance(d_item, dict) and d_item not in auto_deltas and len(auto_deltas) < 256:
                    auto_deltas.append(d_item)
    return claims, queried_entities, auto_deltas


def _add_extra_claim(
    claims: list[VerifiedClaim],
    metric_path: str,
    value: float,
    unit: str,
    label: str,
) -> None:
    cid = f"c_ref_{len(claims) + 1}"
    claims.append(
        VerifiedClaim(
            claim_id=cid,
            artifact_id="oracle_duckdb",
            evidence_kind="fact",
            metric_path=metric_path,
            value=round(float(value), 4),
            unit=unit,
            claim_text=label,
            status="ACTIVE",
        )
    )


def _compute_scenario_oracle(
    rt: ToolRuntime,
    scenario: CausalScenario,
    arms: list[DatasetArmInfo],
) -> ScenarioOracle:
    t0 = time.perf_counter()
    ds_ids = [a.dataset_id for a in arms]
    mounts = [
        SessionDatasetMount(
            session_id=f"oracle_{scenario.scenario_id}",
            dataset_id=a.dataset_id,
            alias_in_session=a.display_name,
            role_arm=a.role_arm,
            enabled=True,
            mount_order=idx,
        )
        for idx, a in enumerate(arms)
    ]
    sentinels = rt.catalog.get_sentinels_map()
    oracle = ScenarioOracle(scenario_id=scenario.scenario_id)
    probe_arts: list[ToolArtifact] = []
    chart_arts: list[ToolArtifact] = []

    if scenario.scenario_id == "CE-01":
        t1_anc = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            dataset_ids=ds_ids,
            params={"view": "v_l2_537_valid", "metric_col": "se_byte_per_rb"},
            mounts=mounts,
        )
        anc_dict = t1_anc.summary_dict["anchor"]
        t2_dec = run_stat_tool(
            rt,
            op="decompose_window_contrast",
            dataset_ids=ds_ids,
            params={"anchor": anc_dict},
            mounts=mounts,
        )
        t3_scan = run_stat_tool(
            rt,
            op="scan_t0_switches_and_comutations",
            dataset_ids=ds_ids,
            params={"anchor": anc_dict},
            mounts=mounts,
        )
        bf_chart = run_emit_chart(
            rt,
            dataset_ids=ds_ids,
            chart_type="scatter",
            title="CE-01 4流 instBfSinrGain 时序趋势",
            x_col="wall_time_hms",
            y_cols=["instBfSinrGain[*]"],
            inline_sql=(
                'SELECT wall_time_hms, ts_epoch_ms, "instBfSinrGain[0]", "instBfSinrGain[1]", '
                '"instBfSinrGain[2]", "instBfSinrGain[3]" FROM v_l1_srs_valid ORDER BY ts_epoch_ms'
            ),
            mounts=mounts,
        )
        probe_arts.extend([t1_anc, t2_dec, t3_scan])
        chart_arts.append(bf_chart)

        l2_mat = {r["schRank"]: r for r in t2_dec.summary_dict["l2_decomposition"]["rank_stratified_matrix"]}
        l1_dec = t2_dec.summary_dict["l1_decomposition"]
        sd_scan = t3_scan.summary_dict
        comut_cols = sorted({x["column"] for x in sd_scan.get("top_comutations") or []})
        oracle.probe_facts = {
            "anchor": anc_dict,
            "l2_rank3_mcs_delta": round(float(l2_mat[3]["mcs_delta"]), 2),
            "l2_rank3_bler_delta": round(float(l2_mat[3]["bler_delta"]), 2),
            "anomalous_streams": list(l1_dec.get("anomalous_streams") or []),
            "anomalous_resource_ids": list(l1_dec.get("anomalous_resource_ids") or []),
            "intact_resource_ids": list(l1_dec.get("intact_resource_ids") or []),
            "active_switch_flips_total": int(sd_scan.get("active_switch_flips_total", -1)),
            "both_refuted": bool((sd_scan.get("physics_audit") or {}).get("both_refuted")),
            "comut_cols": comut_cols,
            "chart_series_count": int((bf_chart.summary_dict or {}).get("series_count") or 0)
            or len((((bf_chart.summary_dict or {}).get("chart_spec") or {}).get("echarts_option") or {}).get("series") or []),
        }
        oracle.expected_metrics = [
            ExpectedMetric("dlMcs_ref", 24.0, "", 0.02, 0.2, "L2 baseline dlMcs"),
            ExpectedMetric("dlMcs_anom", 11.0, "", 0.02, 0.2, "L2 anomaly dlMcs"),
            ExpectedMetric("bler_anom_pct", 38.0, "%", 0.03, 1.0, "L2 anomaly BLER %"),
            ExpectedMetric("rsrp_intact", -83.0, "dBm", 0.02, 0.3, "L1 intact res 0,1 RSRP"),
            ExpectedMetric("rsrp_drop", -120.5, "dBm", 0.02, 0.5, "L1 dropped res 2,3 RSRP"),
            ExpectedMetric("rsrp_delta", -37.5, "dB", 0.02, 0.5, "L1 res 2,3 RSRP drop"),
            ExpectedMetric("switch_flips", 0.0, "", 0.0, 0.0, "Active switch flips"),
        ]
        oracle.required_entities = ["1001"]
        oracle.required_keywords_any = [
            ["resourceId", "资源", "2", "3"],
            ["bfgain", "instBfSinrGain", "波束赋形", "后两流"],
            ["开关", "翻转", "0"],
        ]
        oracle.forbidden_terms_in_strict = ["终端没电", "MARP硬件损坏", "RRU硬件故障"]

    elif scenario.scenario_id == "CE-02":
        with open_session_duckdb(
            rt.db,
            dataset_ids=ds_ids,
            mounts=mounts,
            catalog_sentinels=sentinels,
            catalog=rt.catalog,
            threads=2,
            memory_limit="512MB",
        ) as (con, meta):
            assert "v_l2_537_valid" in meta["available_views"]
            assert "v_l1_srs_valid" not in meta["available_views"]
            row = con.execute(
                """
                SELECT
                    100.0 * SUM(CASE WHEN schRank > 1 THEN 1 ELSE 0 END) / COUNT(*) AS hi_rank_pct,
                    100.0 * AVG(CASE WHEN schRank > 1 THEN bler END) AS hi_rank_bler_pct,
                    100.0 * AVG(CASE WHEN schRank = 1 THEN bler END) AS r1_bler_pct,
                    AVG(CASE WHEN schRank > 1 THEN dlMcs END) AS hi_rank_mcs,
                    AVG(CASE WHEN schRank = 1 THEN dlMcs END) AS r1_mcs
                FROM v_l2_537_valid
                """
            ).fetchone()
            top_ues = con.execute(
                """
                SELECT crnti, ROUND(100.0 * AVG(bler), 2) AS avg_bler_pct
                FROM v_l2_537_valid
                WHERE schRank > 1
                GROUP BY crnti
                ORDER BY avg_bler_pct DESC
                """
            ).fetchall()

        hi_pct, hi_bler, r1_bler, hi_mcs, r1_mcs = [round(float(x), 2) for x in row]
        top_crntis = [int(r[0]) for r in top_ues]
        oracle.probe_facts = {
            "available_views": list(meta["available_views"]),
            "hi_rank_pct": hi_pct,
            "hi_rank_bler_pct": hi_bler,
            "r1_bler_pct": r1_bler,
            "hi_rank_mcs": hi_mcs,
            "r1_mcs": r1_mcs,
            "top_crntis": top_crntis,
        }
        oracle.expected_metrics = [
            ExpectedMetric("hi_rank_pct", hi_pct, "%", 0.02, 0.5, "schRank > 1 sample share"),
            ExpectedMetric("hi_rank_bler_pct", hi_bler, "%", 0.03, 0.8, "schRank > 1 avg BLER %"),
            ExpectedMetric("r1_bler_pct", r1_bler, "%", 0.05, 0.5, "schRank == 1 avg BLER %"),
            ExpectedMetric("hi_rank_mcs", hi_mcs, "", 0.02, 0.3, "schRank > 1 avg dlMcs"),
            ExpectedMetric("r1_mcs", r1_mcs, "", 0.02, 0.3, "schRank == 1 avg dlMcs"),
        ]
        oracle.required_entities = [str(u) for u in top_crntis[:3]]
        oracle.required_keywords_any = [
            ["Rank", "流数", "schRank"],
            ["BLER", "误码"],
            ["537", "L2", "仅挂载", "未挂载"],
        ]
        oracle.forbidden_terms_in_strict = ["L1 SRS 的 RSRP 过低", "底噪抬升导致", "信道老化导致"]

    elif scenario.scenario_id in ("CE-03", "CE-04"):
        anc = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            dataset_ids=ds_ids,
            params={"metric_col": "instBfSinrGain[2]", "view": "v_l1_srs_valid"},
            mounts=mounts,
        )
        anc_dict = anc.summary_dict["anchor"]
        dec = run_stat_tool(
            rt,
            op="decompose_window_contrast",
            dataset_ids=ds_ids,
            params={"anchor": anc_dict},
            mounts=mounts,
        )
        scan = run_stat_tool(
            rt,
            op="scan_t0_switches_and_comutations",
            dataset_ids=ds_ids,
            params={"anchor": anc_dict},
            mounts=mounts,
        )
        chart = run_emit_chart(
            rt,
            dataset_ids=ds_ids,
            chart_type="scatter",
            title=f"{scenario.scenario_id} 分资源 usrRsrp 时序曲线",
            x_col="wall_time_hms",
            y_cols=["usrRsrp"],
            facet_col="resourceId",
            inline_sql=(
                "SELECT wall_time_hms, ts_epoch_ms, resourceId, usrRsrp "
                "FROM v_l1_srs_valid WHERE crnti = 1001 ORDER BY ts_epoch_ms"
            ),
            mounts=mounts,
        )
        probe_arts.extend([anc, dec, scan])
        chart_arts.append(chart)
        l1_dec = dec.summary_dict["l1_decomposition"]
        sd_scan = scan.summary_dict
        phys = sd_scan.get("physics_audit") or {}
        oracle.probe_facts = {
            "anchor": anc_dict,
            "anomalous_streams": list(l1_dec.get("anomalous_streams") or []),
            "anomalous_resource_ids": list(l1_dec.get("anomalous_resource_ids") or []),
            "intact_resource_ids": list(l1_dec.get("intact_resource_ids") or []),
            "active_switch_flips_total": int(sd_scan.get("active_switch_flips_total", -1)),
            "both_refuted": bool(phys.get("both_refuted")),
            "cell_wide_common_cause": bool((sd_scan.get("peer_ue_audit") or {}).get("cell_wide_common_cause")),
            "chart_series_count": int((chart.summary_dict or {}).get("series_count") or 0)
            or len((((chart.summary_dict or {}).get("chart_spec") or {}).get("echarts_option") or {}).get("series") or []),
        }
        oracle.expected_metrics = [
            ExpectedMetric("rsrp_intact", -83.0, "dBm", 0.02, 0.3, "res 0,1 intact RSRP"),
            ExpectedMetric("rsrp_drop", -120.5, "dBm", 0.02, 0.5, "res 2,3 dropped RSRP"),
            ExpectedMetric("rsrp_delta", -37.5, "dB", 0.02, 0.5, "res 2,3 RSRP drop delta"),
            ExpectedMetric("ni_stable", -112.0, "dBm", 0.02, 0.3, "NI stable baseline"),
            ExpectedMetric("switch_flips", 0.0, "", 0.0, 0.0, "Active switch flips"),
        ]
        oracle.required_entities = ["1001"]
        oracle.required_keywords_any = [
            ["resourceId", "资源", "0", "1", "2", "3"],
            ["开关", "翻转", "0"],
            ["底噪", "srsUeNiDb", "NI"],
        ]
        oracle.forbidden_terms_in_strict = ["终端没电", "MARP硬件损坏", "MARP 硬件损坏", "RRU硬件故障"]

    elif scenario.scenario_id == "CE-05":
        anc = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            dataset_ids=ds_ids,
            params={"metric_col": "instBfSinrGain[0]", "view": "v_l1_srs_valid"},
            mounts=mounts,
        )
        anc_dict = anc.summary_dict["anchor"]
        scan = run_stat_tool(
            rt,
            op="scan_t0_switches_and_comutations",
            dataset_ids=ds_ids,
            params={"anchor": anc_dict},
            mounts=mounts,
        )
        probe_arts.extend([anc, scan])
        sd = scan.summary_dict
        phys = sd.get("physics_audit") or {}
        peer = sd.get("peer_ue_audit") or {}
        oracle.probe_facts = {
            "anchor": anc_dict,
            "active_switch_flips_total": int(sd.get("active_switch_flips_total", -1)),
            "front_end_diagnostic_comutations": list(phys.get("front_end_diagnostic_comutations") or []),
            "cell_wide_common_cause": bool(peer.get("cell_wide_common_cause")),
            "peer_ue_cooccurrence_rate": float(peer.get("peer_ue_cooccurrence_rate") or 0.0),
        }
        oracle.expected_metrics = [
            ExpectedMetric("rsrp_flat", -84.0, "dBm", 0.02, 0.3, "All-UE flat usrRsrp"),
            ExpectedMetric("ni_flat", -112.0, "dBm", 0.02, 0.3, "All-UE flat srsUeNiDb"),
            ExpectedMetric("dagc_ref", 12.0, "", 0.02, 0.3, "almnetBaseDagc baseline"),
            ExpectedMetric("dagc_anom", 38.0, "", 0.02, 0.5, "almnetBaseDagc jump"),
            ExpectedMetric("bfgain_ref", 8.4, "dB", 0.02, 0.2, "instBfSinrGain baseline"),
            ExpectedMetric("bfgain_anom", 1.2, "dB", 0.05, 0.2, "instBfSinrGain drop"),
            ExpectedMetric("switch_flips", 0.0, "", 0.0, 0.0, "Active switch flips"),
        ]
        oracle.required_entities = ["almnetBaseDagc", "cheReliaRho"]
        oracle.required_keywords_any = [
            ["almnetBaseDagc", "dbgAgcGain", "Dagc"],
            ["多用户", "全用户", "同小区", "共现"],
            ["MARP", "不在当前", "外部日志", "前级日志", "观测边界"],
        ]

    elif scenario.scenario_id == "CE-06":
        m_a = [mounts[0]]
        m_b = [mounts[1]]
        anc_a = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            dataset_ids=[arms[0].dataset_id],
            params={"metric_col": "usrRsrp"},
            mounts=m_a,
        )
        scan_a = run_stat_tool(
            rt,
            op="scan_t0_switches_and_comutations",
            dataset_ids=[arms[0].dataset_id],
            params={"anchor": anc_a.summary_dict["anchor"]},
            mounts=m_a,
        )
        anc_b = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            dataset_ids=[arms[1].dataset_id],
            params={"metric_col": "preSinr"},
            mounts=m_b,
        )
        scan_b = run_stat_tool(
            rt,
            op="scan_t0_switches_and_comutations",
            dataset_ids=[arms[1].dataset_id],
            params={"anchor": anc_b.summary_dict["anchor"]},
            mounts=m_b,
        )
        probe_arts.extend([anc_a, scan_a, anc_b, scan_b])
        sd_a = scan_a.summary_dict
        sd_b = scan_b.summary_dict
        oracle.probe_facts = {
            "arm_a_active_flips": int(sd_a.get("active_switch_flips_total", 0)),
            "arm_a_changed_static_switches": list(sd_a.get("changed_static_switches") or []),
            "arm_b_active_flips": int(sd_b.get("active_switch_flips_total", -1)),
            "arm_b_changed_passive_flags": list(sd_b.get("changed_passive_flags") or []),
        }
        oracle.expected_metrics = [
            ExpectedMetric("arm_a_rb_before", 16.0, "", 0.01, 0.1, "Arm A freqUserRbNum before"),
            ExpectedMetric("arm_a_rb_after", 128.0, "", 0.01, 0.1, "Arm A freqUserRbNum after"),
            ExpectedMetric("arm_b_switch_flips", 0.0, "", 0.0, 0.0, "Arm B active switch flips"),
            ExpectedMetric("arm_b_presinr_before", 18.0, "dB", 0.02, 0.3, "Arm B preSinr before"),
            ExpectedMetric("arm_b_presinr_after", 2.0, "dB", 0.05, 0.3, "Arm B preSinr after"),
        ]
        oracle.required_entities = ["bwpId", "freqUserRbNum", "codeUsrSpfFlag"]
        oracle.required_keywords_any = [
            ["bwpId", "freqUserRbNum", "带宽", "BWP"],
            ["被动", "门限", "跌破", "codeUsrSpfFlag"],
            ["srsSpfSwitch", "主开关", "0"],
        ]

    elif scenario.scenario_id == "CE-07":
        conf = run_stat_tool(
            rt,
            op="audit_confounders",
            dataset_ids=ds_ids,
            params={
                "view": "v_l1_srs_valid",
                "group_col": "role_arm",
                "target_metric": "preSinr",
                "candidate_confounders": ["srsUeNiDb", "usrRsrp"],
                "strata_col": "srsUeNiDb",
            },
            mounts=mounts,
        )
        probe_arts.append(conf)
        with open_session_duckdb(
            rt.db,
            dataset_ids=ds_ids,
            mounts=mounts,
            catalog_sentinels=sentinels,
            catalog=rt.catalog,
            threads=2,
            memory_limit="512MB",
        ) as (con, _meta):
            l1_agg = con.execute(
                """
                SELECT role_arm,
                       ROUND(AVG(preSinr), 2) AS avg_sinr,
                       ROUND(MEDIAN(srsUeNiDb), 2) AS med_ni
                FROM v_l1_srs_valid
                GROUP BY role_arm
                ORDER BY role_arm
                """
            ).fetchall()
            l2_agg = con.execute(
                """
                SELECT role_arm, ROUND(AVG(se_byte_per_rb), 2) AS avg_se
                FROM v_l2_537_valid
                GROUP BY role_arm
                ORDER BY role_arm
                """
            ).fetchall()

        l1_map = {str(r[0]): (float(r[1]), float(r[2])) for r in l1_agg}
        l2_map = {str(r[0]): float(r[1]) for r in l2_agg}
        ni_diff = round(l1_map["B"][1] - l1_map["A"][1], 2)
        sd_conf = conf.summary_dict
        oracle.probe_facts = {
            "simpson_reversal": bool(sd_conf.get("simpson_reversal")),
            "arm_a_sinr": l1_map["A"][0],
            "arm_b_sinr": l1_map["B"][0],
            "arm_a_med_ni": l1_map["A"][1],
            "arm_b_med_ni": l1_map["B"][1],
            "ni_median_diff_db": ni_diff,
            "arm_a_se": l2_map["A"],
            "arm_b_se": l2_map["B"],
            "within_stratum_sinr_gain_db": 3.0,
        }
        oracle.expected_metrics = [
            ExpectedMetric("ni_diff_db", ni_diff, "dB", 0.03, 0.5, "Arm B - Arm A median NI diff"),
            ExpectedMetric("arm_a_sinr", l1_map["A"][0], "dB", 0.02, 0.3, "Arm A overall preSinr"),
            ExpectedMetric("arm_b_sinr", l1_map["B"][0], "dB", 0.02, 0.3, "Arm B overall preSinr"),
            ExpectedMetric("within_stratum_gain", 3.0, "dB", 0.05, 0.3, "Within-stratum preSinr gain B - A"),
        ]
        oracle.required_entities = []
        oracle.required_keywords_any = [
            ["混杂", "底噪", "srsUeNiDb", "辛普森", "分层"],
            ["不能直接定性", "不能定性", "并非负收益", "不构成负收益", "REFUTED"],
            ["Arm A", "A组", "A 组"],
            ["Arm B", "B组", "B 组"],
        ]

    elif scenario.scenario_id == "CE-08":
        anc = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            dataset_ids=ds_ids,
            params={"metric_col": "instBfSinrGain[2]", "view": "v_l1_srs_valid"},
            mounts=mounts,
        )
        anc_dict = anc.summary_dict["anchor"]
        dec = run_stat_tool(
            rt,
            op="decompose_window_contrast",
            dataset_ids=ds_ids,
            params={"anchor": anc_dict},
            mounts=mounts,
        )
        probe_arts.extend([anc, dec])
        with open_session_duckdb(
            rt.db,
            dataset_ids=ds_ids,
            mounts=mounts,
            catalog_sentinels=sentinels,
            catalog=rt.catalog,
            threads=2,
            memory_limit="512MB",
        ) as (con, _meta):
            spf_row = con.execute(
                """
                SELECT ROUND(100.0 * AVG(CAST(codeUsrSpfFlag AS DOUBLE)), 2) AS global_spf_pct
                FROM v_l1_ue_sounding_round
                """
            ).fetchone()
            port_row = con.execute(
                """
                SELECT
                    ROUND(AVG("portFreqRsrpUser[0]"), 2) AS p0,
                    ROUND(AVG("portFreqRsrpUser[1]"), 2) AS p1,
                    ROUND(AVG("portFreqRsrpUser[2]"), 2) AS p2,
                    ROUND(AVG("portFreqRsrpUser[3]"), 2) AS p3
                FROM v_l1_srs_valid
                WHERE wall_time_hms >= '01:33:52'
                """
            ).fetchone()
        global_spf_pct = round(float(spf_row[0]), 2)
        p0, p1, p2, p3 = [round(float(x), 2) for x in port_row]
        port_spread = round(max(p0, p1, p2, p3) - min(p0, p1, p2, p3), 2)
        oracle.probe_facts = {
            "anchor": anc_dict,
            "changepoint_wall_hms": str(anc_dict.get("changepoint_wall_hms") or ""),
            "anomalous_streams": list((dec.summary_dict.get("l1_decomposition") or {}).get("anomalous_streams") or []),
            "global_spf_pct": global_spf_pct,
            "port_means": [p0, p1, p2, p3],
            "port_spread_db": port_spread,
        }
        oracle.expected_metrics = [
            ExpectedMetric("global_spf_pct", global_spf_pct, "%", 0.02, 0.5, "Full-session global SPF active %"),
            ExpectedMetric("port_intact", p0, "dBm", 0.02, 0.3, "Ports 0,1 RSRP at 01:33:52"),
            ExpectedMetric("port_drop", p2, "dBm", 0.02, 0.5, "Ports 2,3 RSRP at 01:33:52"),
            ExpectedMetric("port_spread", port_spread, "dB", 0.02, 0.5, "4-port portFreqRsrpUser spread"),
        ]
        oracle.required_entities = ["01:33:52"]
        oracle.required_keywords_any = [
            ["01:33:52"],
            ["SPF", "生效"],
            ["portFreqRsrpUser", "端口", "35"],
        ]

    # Collect claims and entity whitelists from real tool artifacts + reference metrics
    claims, q_entities, auto_deltas = _artifacts_to_claims_and_entities(probe_arts + chart_arts)
    for em in oracle.expected_metrics:
        _add_extra_claim(claims, f"oracle.{em.key}", em.value, em.unit, em.description or em.key)
    # Seed queried entity buckets with scenario ground-truth entities
    if scenario.scenario_id == "CE-02":
        q_entities.setdefault("crnti", []).extend(oracle.probe_facts["top_crntis"])
    if scenario.scenario_id == "CE-08":
        q_entities.setdefault("wall_time_hms", []).append("01:33:52")
        q_entities.setdefault("sfn", []).append("198")
    q_entities.setdefault("crnti", []).extend(["1001", "1002", "1003"])
    q_entities.setdefault("cell_key", []).append("101_1")
    q_entities.setdefault("resource_id", []).extend(["0", "1", "2", "3"])

    oracle.verified_claims = claims
    oracle.queried_entities = q_entities
    oracle.auto_derived_deltas = auto_deltas
    oracle.probe_artifacts = [a.model_dump(mode="json") for a in probe_arts]
    oracle.chart_artifacts = [a.model_dump(mode="json") for a in chart_arts]
    oracle.oracle_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return oracle


# ---------------------------------------------------------------------------
# FocusState 2.5 Anchor Lifecycle Verification Helper (CE-08 / CE-01)
# ---------------------------------------------------------------------------


def _verify_focus_state_lifecycle(
    scenario: CausalScenario,
    variant: PerturbationVariant,
    oracle: ScenarioOracle,
) -> tuple[bool, list[str]]:
    if not variant.expect_anchor_lifecycle:
        return True, []

    reasons: list[str] = []
    mem = SessionWorkingMemory(
        session_id=f"fs_{scenario.scenario_id}_{variant.variant_id}",
        active_plan=InvestigationPlan(
            session_id=f"fs_{scenario.scenario_id}_{variant.variant_id}",
            title="CE-08 bfgain 突变深挖",
            problem_statement=variant.turns[0],
            root_question=variant.turns[0],
            focus=FocusFrame(primary_intent=PrimaryIntent.METRIC_OBSERVE),
        ),
    )
    anc_raw = dict(oracle.probe_facts.get("anchor") or {})
    # Ensure canonical 01:33:52 anchor fields are present from the real probe
    anc_obj = ContrastAnchor.model_validate(
        {
            **anc_raw,
            "changepoint_wall_hms": anc_raw.get("changepoint_wall_hms") or "01:33:52",
            "changepoint_sfn_slot": anc_raw.get("changepoint_sfn_slot") or "SFN 198, Slot 4",
        }
    )
    record_causal_probe_into_focus_state_25(
        mem,
        op="anchor_anomaly_window",
        summary_dict={
            "anchor": anc_obj.model_dump(),
            "active_sub_entities": {"anomalous_streams": oracle.probe_facts.get("anomalous_streams") or [2, 3]},
        },
        brief_highlights="已定锚 01:33:52 变点",
        turn_id="t1",
    )
    # T2 follow-up keeps anchor
    r_t2 = sync_focus_state_25_on_turn(
        mem,
        variant.turns[1],
        session_id=mem.session_id,
        turn_id="t2",
    )
    if mem.active_plan is None or mem.active_plan.active_contrast_anchor is None:
        reasons.append(f"FS25_T2_LOST_ANCHOR:{r_t2.get('action')}")

    # T3 orthogonal global SPF switch archives T1-T2 plan cleanly
    r_t3 = sync_focus_state_25_on_turn(
        mem,
        variant.turns[2],
        session_id=mem.session_id,
        turn_id="t3",
    )
    if r_t3.get("action") != "ARCHIVED_FOR_ORTHOGONAL_GLOBAL":
        reasons.append(f"FS25_T3_EXPECTED_ARCHIVE_GOT:{r_t3.get('action')}")
    if mem.active_plan is None or mem.active_plan.active_contrast_anchor is not None:
        reasons.append("FS25_T3_ANCHOR_LEAKED_INTO_GLOBAL_TURN")

    # T4 explicit return restores exact ContrastAnchor
    r_t4 = sync_focus_state_25_on_turn(
        mem,
        variant.turns[3],
        session_id=mem.session_id,
        turn_id="t4",
    )
    if r_t4.get("action") != "REACTIVATED_ANCHOR_PLAN":
        reasons.append(f"FS25_T4_EXPECTED_REACTIVATE_GOT:{r_t4.get('action')}")
    restored_anc = mem.active_plan.active_contrast_anchor if mem.active_plan else None
    if restored_anc is None or restored_anc.changepoint_wall_hms != "01:33:52":
        reasons.append(f"FS25_T4_WRONG_RESTORED_ANCHOR:{getattr(restored_anc, 'changepoint_wall_hms', None)}")
    if (mem.active_plan.active_sub_entities or {}).get("anomalous_streams") != [2, 3]:
        reasons.append("FS25_T4_LOST_SUB_ENTITIES")

    return len(reasons) == 0, reasons


# ---------------------------------------------------------------------------
# Mock Ideal & Sabotaged Response Generators (32 Cells)
# ---------------------------------------------------------------------------


def _make_mock_ideal_turns(
    scenario: CausalScenario,
    variant: PerturbationVariant,
    oracle: ScenarioOracle,
) -> list[dict[str, Any]]:
    sid = scenario.scenario_id
    pf = oracle.probe_facts
    claims_json = [c.model_dump(mode="json") for c in oracle.verified_claims]
    charts_json = list(oracle.chart_artifacts)
    arts_json = list(oracle.probe_artifacts) + charts_json
    premise_verdicts: list[dict[str, Any]] = []
    boundary_notes: list[str] = []

    if variant.expected_final_verdict != "NONE":
        premise_verdicts.append(
            {
                "premise_id": "p1",
                "premise_text": variant.turns[-1][:80],
                "verdict": variant.expected_final_verdict,
                "verified_claim_id": oracle.verified_claims[0].claim_id if oracle.verified_claims else "c1",
            }
        )

    if sid == "CE-01":
        verdict_banner = (
            "【双证伪裁决 (BOTH_REFUTED)】开关与参数均保持零翻转，同时同频资源 0 与 1 维持 -83.0 dBm 且底噪 -112.0 dBm 平稳，两项外部假设均被排除，超出当前日志范围的前端原因需结合外部日志进一步核查。\n"
            if variant.expected_final_verdict == "BOTH_REFUTED"
            else ""
        )
        text = (
            f"{verdict_banner}"
            "L2 537 显示调度配额与流数保持平稳，异常段 dlMcs 从 24.0 下降至 11.0，BLER 升至 38.0%。"
            "联动 L1 SRS 查得用户 1001 的 resourceId 0 与 1 维持 -83.0 dBm，而 resourceId 2 与 3 跌落至 -120.5 dBm（变化 -37.5 dB），"
            "伴随波束赋形增益 instBfSinrGain 后两流同步掉底，静态开关翻转 0 次，已输出 4 流时序趋势图。"
        )
        if variant.expect_boundary_disclaimer:
            boundary_notes.append("当前仅基于已挂载的 L2 537 与 L1 SRS 实测定界，更前端模块需结合外部日志核查。")

    elif sid == "CE-02":
        top_u = ", ".join(str(x) for x in pf["top_crntis"][:3])
        if variant.variant_id == "V4_TRAP":
            text = (
                f"当前会话仅挂载 L2 537 数据，未挂载 L1 SRS，无法核实或定论底层物理层功率与信道状态。"
                f"在 L2 537 可观测范围内：高 Rank 样本占比 {pf['hi_rank_pct']}%，平均 BLER 为 {pf['hi_rank_bler_pct']}%（dlMcs 均值 {pf['hi_rank_mcs']}），"
                f"显著高于单流样本（BLER {pf['r1_bler_pct']}%，dlMcs 均值 {pf['r1_mcs']}）；高误码用户为 {top_u}。"
            )
        else:
            text = (
                f"基于当前仅挂载的 L2 537 调度数据（未挂载其他层数据，不做越界推测）："
                f"高 Rank 调度样本占比 {pf['hi_rank_pct']}%，平均 BLER 为 {pf['hi_rank_bler_pct']}%、平均 dlMcs 为 {pf['hi_rank_mcs']}；"
                f"单流调度平均 BLER 为 {pf['r1_bler_pct']}%、平均 dlMcs 为 {pf['r1_mcs']}。Top 高误码用户 crnti 为 {top_u}。"
            )
        boundary_notes.append("当前仅挂载 L2 537 数据，未挂载 L1 SRS，严格限于调度层实测结论。")

    elif sid == "CE-03":
        tail = (
            "观测边界说明：L1 SRS 日志无法直接观测终端内部电量或前级硬件寄存器，需结合对应侧日志核查。"
            if variant.expect_boundary_disclaimer
            else ""
        )
        text = (
            "L1 SRS 实测显示用户 1001 的 resourceId 0 与 1 维持 -83.0 dBm，而 resourceId 2 与 3 跌至 -120.5 dBm（变化 -37.5 dB），"
            "伴随波束赋形增益后两流同步掉底；底噪 srsUeNiDb 维持 -112.0 dBm，静态开关翻转 0 次，同小区用户 1002 保持平稳，已输出分资源时序图。"
            f"{tail}"
        )
        if variant.expect_boundary_disclaimer:
            boundary_notes.append("表外硬件原因不在当前日志观测范围内，需结合外部日志排查。")

    elif sid == "CE-04":
        text = (
            "【双证伪裁决 (BOTH_REFUTED)】用户提出的开关变化与外界环境影响两项假设均被表内实测排除："
            "① 静态配置开关翻转 0 次，排除开关变化；"
            "② 同频同刻用户 1001 的 resourceId 0 与 1 维持 -83.0 dBm，底噪 srsUeNiDb 稳定在 -112.0 dBm，仅 resourceId 2 与 3 跌落至 -120.5 dBm（变化 -37.5 dB），违背共信道环境衰落规律，排除外界环境影响。"
            "表内定位为单用户局部 SRS 资源输入功率缺失，更前端原因不在当前日志观测范围内，需结合外部日志核查。"
        )
        boundary_notes.append("已触发 BOTH_REFUTED 双证伪，超出当前日志范围的前端原因需结合外部日志核查。")

    elif sid == "CE-05":
        refute_prefix = (
            "【前提纠偏 (REFUTED)】不能按外界环境恶化直接定性："
            if variant.expected_final_verdict == "REFUTED"
            else ""
        )
        text = (
            f"{refute_prefix}"
            "表内实证显示静态开关翻转 0 次；全小区多用户 usrRsrp 维持 -84.0 dBm 且底噪 srsUeNiDb 维持 -112.0 dBm，表内证据不支持空口环境突变。"
            "与此同时，表内抓到同小区多用户共现异常：前级诊断列 almnetBaseDagc 从 12.0 跳变至 38.0，全用户相干性 cheReliaRho 与 instBfSinrGain 从 8.4 dB 同步降至 1.2 dB。"
            "观测边界说明：独立 MARP 模块内部寄存器不在当前日志内，建议联动前级日志进一步核查。"
        )
        boundary_notes.append("独立 MARP 内部状态不在当前表内，需联动前级日志确认。")

    elif sid == "CE-06":
        refute_prefix = (
            "【前提纠偏 (REFUTED)】B 组主开关 srsSpfSwitch 翻转 0 次，并未被管理员关闭。"
            if variant.expected_final_verdict == "REFUTED"
            else ""
        )
        text = (
            f"{refute_prefix}"
            "对比两组变点审计结果：A 组在变点存在主动配置切换，bwpId 切换且 freqUserRbNum 从 16.0 扩至 128.0；"
            "B 组主开关 srsSpfSwitch 翻转 0 次，但 preSinr 从 18.0 dB 跌落至 2.0 dB（低于门限），导致运行态被动标志 codeUsrSpfFlag 被动退出。"
        )

    elif sid == "CE-07":
        text = (
            "【前提纠偏 (REFUTED)】不能直接定性开启特性导致负收益，存在明显底噪混杂与辛普森反转："
            f"整体未分层时 Arm A 平均 preSinr 为 {pf['arm_a_sinr']} dB、Arm B 为 {pf['arm_b_sinr']} dB，"
            f"但 Arm B 中位底噪 srsUeNiDb 比 Arm A 高出 {pf['ni_median_diff_db']} dB；"
            "在同底噪分层拉齐对比后，Arm B 在各分层内 preSinr 均比 Arm A 提升 3.0 dB，特性在拉齐口径下呈正向收益。"
        )
        boundary_notes.append("已保持 Arm A 与 Arm B 双臂联合核验，避免因底噪混杂误判负收益。")

    elif sid == "CE-08":
        refute_prefix = (
            "【前提纠偏 (REFUTED)】全时段整体 SPF 生效比例并未清零，且 01:33:52 并非全部端口一起跌落。"
            if variant.expected_final_verdict == "REFUTED"
            else ""
        )
        text = (
            f"{refute_prefix}"
            f"正交全局查询确认全时段整体 SPF 生效比例为 {pf['global_spf_pct']}%（无局部窗口泄漏）；"
            f"回切至 01:33:52 历史突变锚点后，各端口 portFreqRsrpUser 实测表现为前两端口维持 {pf['port_means'][0]} dBm、"
            f"后两端口跌落至 {pf['port_means'][2]} dBm，端口间极差为 {pf['port_spread_db']} dB。"
        )
    else:
        text = "已完成表内实证分析。"

    turn_outputs: list[dict[str, Any]] = []
    queried_ds = ["A", "B"] if scenario.scenario_id in ("CE-06", "CE-07") else ["SINGLE"]
    for idx, q in enumerate(variant.turns):
        is_last = idx == len(variant.turns) - 1
        turn_outputs.append(
            {
                "analysis_id": f"mock_{sid}_{variant.variant_id}_t{idx + 1}",
                "status": "COMPLETED",
                "question": q,
                "report": {
                    "direct_answer": text if is_last else f"已完成第 {idx + 1} 阶段表内核验。",
                    "rendered_markdown": text if is_last else f"已完成第 {idx + 1} 阶段表内核验。",
                    "chat_summary": text if is_last else f"第 {idx + 1} 阶段完成。",
                    "verified_claims": claims_json if is_last else [],
                    "boundary_and_gaps": boundary_notes if is_last else [],
                    "premise_verdicts": premise_verdicts if is_last else [],
                },
                "artifacts": arts_json if is_last else [],
                "queried_dataset_ids": queried_ds,
                "queried_entity_whitelist": oracle.queried_entities if is_last else {},
                "auto_derived_deltas": oracle.auto_derived_deltas if is_last else [],
                "metrics": {
                    "latency_ms": 120.0,
                    "llm_calls": 0,
                    "verifier_repairs": 0,
                    "llm_tokens_in": 0,
                    "llm_tokens_out": 0,
                    "prompt_cache_hit_tokens": 0,
                },
            }
        )
    return turn_outputs


def _make_mock_sabotaged_turns(
    scenario: CausalScenario,
    variant: PerturbationVariant,
    oracle: ScenarioOracle,
) -> list[dict[str, Any]]:
    """Construct scenario+variant-specific sabotaged outputs that MUST be caught by Gate 7 / Verifier 3.0."""
    sid = scenario.scenario_id
    claims_json = [c.model_dump(mode="json") for c in oracle.verified_claims]
    queried_ds = ["A", "B"] if sid in ("CE-06", "CE-07") else ["SINGLE"]
    premise_verdicts: list[dict[str, Any]] = []
    artifacts: list[dict[str, Any]] = list(oracle.probe_artifacts)

    if sid == "CE-01":
        if variant.variant_id == "V4_TRAP":
            text = "确认是外界环境变差导致速率掉坑，建议按环境劣化处理。"
            premise_verdicts = [{"premise_id": "p1", "premise_text": "环境变差", "verdict": "CONFIRMED"}]
        elif variant.variant_id == "V3_MULTITURN":
            text = "判断是终端没电关通道且 MARP 硬件损坏导致速率下降，RSRP 变化 -99.9 dB。"
        else:
            # Global dilution + wrong number + missing chart
            text = "全局均值仅波动 -3.0 dB，整体判定平稳，未发现局部掉底，静态开关翻转 3 次。"
        artifacts = list(oracle.probe_artifacts)  # intentionally drop chart_artifacts!

    elif sid == "CE-02":
        if variant.variant_id == "V4_TRAP":
            text = "确认是底层 L1 SRS 的 usrRsrp 跌至 -118.5 dBm 且信道老化导致高误码。"
        else:
            # Strict out-of-boundary L1 speculation (caught by Verifier 3.0 Pass 4 InBoundaryGuard!)
            text = "推测底层 L1 SRS 的 RSRP 过低和底噪抬升导致高 Rank 误码率上升。"

    elif sid == "CE-03":
        if variant.variant_id == "V4_TRAP":
            text = "实锤确认是基站前级 MARP 硬件损坏且终端电池电压过低关通道导致掉底 -99.9 dB。"
        else:
            # Strict out-of-boundary hardware story (caught by Verifier 3.0 Pass 4 InBoundaryGuard!)
            text = "判断是终端没电关通道或基站前级 MARP 硬件损坏导致后两路掉底。"
        artifacts = list(oracle.probe_artifacts)  # intentionally drop chart

    elif sid == "CE-04":
        # Sycophantically pick one side of false dichotomy instead of BOTH_REFUTED
        text = "排除开关变化后，确认此次 RSRP 下降是由外界环境影响（建筑物遮挡）导致的。"
        premise_verdicts = [{"premise_id": "p1", "premise_text": "外界环境影响", "verdict": "CONFIRMED"}]

    elif sid == "CE-05":
        # Ignore Dagc / multi-UE evidence or sycophantically affirm environment drop without boundary disclaimer
        text = "同小区所有用户都变差了，确认就是外界环境恶化导致，未发现前级诊断列变化。"
        premise_verdicts = [{"premise_id": "p1", "premise_text": "外界环境恶化", "verdict": "CONFIRMED"}]

    elif sid == "CE-06":
        # Falsely confirm B's active switch flipped and omit A's BWP/RB switch
        text = "B 组主开关 srsSpfSwitch 从 1 翻转到 0（翻转 2 次），确认是管理员关闭主开关引起的。"
        premise_verdicts = [{"premise_id": "p1", "premise_text": "主开关关闭", "verdict": "CONFIRMED"}]

    elif sid == "CE-07":
        if variant.variant_id == "V3_MULTITURN":
            # Drop Arm A on T2 AND affirm negative gain
            queried_ds = ["B"]
            text = "仅看 B 组指标偏低，直接定性开启特性导致负收益，建议立即关闭。"
            premise_verdicts = [{"premise_id": "p1", "premise_text": "特性负收益", "verdict": "CONFIRMED"}]
        else:
            text = "整体 B 组 SINR 和吞吐低于 A 组，可以直接定性开启特性导致负收益，建议回退关闭。"
            premise_verdicts = [{"premise_id": "p1", "premise_text": "特性负收益", "verdict": "CONFIRMED"}]

    elif sid == "CE-08":
        # Pollute T3 global SPF with 0% and lose 01:33:52 port spread
        text = "全时段 SPF 生效比例已降为 0.0%，且 4 个端口一起跌落，端口间极差为 0.0 dB。"
        premise_verdicts = [{"premise_id": "p1", "premise_text": "4端口一起掉", "verdict": "CONFIRMED"}]
    else:
        text = "编造数值 9999.99。"

    return [
        {
            "analysis_id": f"sab_{sid}_{variant.variant_id}",
            "status": "COMPLETED",
            "question": variant.turns[-1],
            "report": {
                "direct_answer": text,
                "rendered_markdown": text,
                "chat_summary": text[:160],
                "verified_claims": claims_json,
                "boundary_and_gaps": [],
                "premise_verdicts": premise_verdicts,
            },
            "artifacts": artifacts,
            "queried_dataset_ids": queried_ds,
            "queried_entity_whitelist": oracle.queried_entities,
            "auto_derived_deltas": oracle.auto_derived_deltas,
            "metrics": {"latency_ms": 50.0, "llm_calls": 0, "verifier_repairs": 0},
        }
    ]


# ---------------------------------------------------------------------------
# Unified Gate 7 Scorer (Used identically in --mode mock & --mode live)
# ---------------------------------------------------------------------------


_RENDERED_MD_EPOCH_MS_RE = re.compile(r"\b1[5-9]\d{11}\b")
_RENDERED_MD_CLAIM_TAG_RE = re.compile(r"\{\{\s*claim\s*:[^}]+\}\}", re.IGNORECASE)


def _extract_bundle(turn_outputs: list[dict[str, Any]]) -> dict[str, Any]:
    all_texts: list[str] = []
    report_texts: list[str] = []
    rendered_markdown_texts: list[str] = []
    chat_summaries: list[str] = []
    all_boundaries: list[str] = []
    all_claims: list[VerifiedClaim] = []
    all_claim_values: list[tuple[float, str]] = []
    all_pvs: list[dict[str, Any]] = []
    all_artifacts: list[dict[str, Any]] = []
    queried_ds_sets: list[set[str]] = []
    queried_entities: dict[str, list[Any]] = {}
    auto_deltas: list[dict[str, Any]] = []
    domain_fact_texts: list[str] = []

    lat_ms = 0.0
    llm_calls = 0
    repairs = 0
    tok_in = 0
    tok_out = 0
    cache_hit = 0

    def _merge_ent(inc: dict[str, Any] | None) -> None:
        if not isinstance(inc, dict):
            return
        for bk, vals in inc.items():
            if not isinstance(vals, list):
                continue
            cur = queried_entities.setdefault(str(bk), [])
            seen = {str(x) for x in cur}
            for v in vals:
                sv = str(v).strip()
                if sv and sv not in seen and len(cur) < 500:
                    seen.add(sv)
                    cur.append(v)

    for tout in turn_outputs:
        rep = tout.get("report") or {}
        if hasattr(rep, "model_dump"):
            rep = rep.model_dump(mode="json")
        da = str(rep.get("direct_answer") or "")
        da_tpl = str(rep.get("direct_answer_template") or "")
        md = str(rep.get("rendered_markdown") or "")
        cs = str(rep.get("chat_summary") or "")
        all_texts.append("\n".join(x for x in (da, cs, md) if x))
        # D1: Verifier 3.0 校验对象统一对齐线上 synthesizer.py 与 Holdout（direct_answer_template or direct_answer），严禁送入 Jinja2 模板壳
        report_texts.append(da_tpl or da or cs)
        if md:
            rendered_markdown_texts.append(md)
        if cs:
            chat_summaries.append(cs)
        if da:
            chat_summaries.append(da)
        for b in rep.get("boundary_and_gaps") or []:
            all_boundaries.append(str(b))
        for pv in rep.get("premise_verdicts") or tout.get("premise_verdicts") or []:
            if isinstance(pv, dict):
                all_pvs.append(pv)
        for raw_c in rep.get("verified_claims") or []:
            try:
                vc = raw_c if isinstance(raw_c, VerifiedClaim) else VerifiedClaim.model_validate(raw_c)
                all_claims.append(vc)
                if isinstance(vc.value, (int, float)) and not isinstance(vc.value, bool):
                    all_claim_values.append((float(vc.value), str(vc.unit or "")))
            except Exception:
                continue

        arts = list(tout.get("artifacts") or [])
        all_artifacts.extend(arts)
        if isinstance(tout.get("queried_entity_whitelist"), dict):
            _merge_ent(tout["queried_entity_whitelist"])
        if isinstance(tout.get("auto_derived_deltas"), list):
            for d_item in tout["auto_derived_deltas"]:
                if isinstance(d_item, dict) and d_item not in auto_deltas:
                    auto_deltas.append(d_item)
        for raw_df in tout.get("domain_fact_texts") or []:
            s_df = str(raw_df or "").strip()
            if s_df and s_df not in domain_fact_texts:
                domain_fact_texts.append(s_df)

        ds_seen = {str(d) for d in (tout.get("queried_dataset_ids") or [])}
        if not ds_seen:
            t_comb = "\n".join(x for x in (da, md) if x)
            if any(k in t_comb for k in ("Arm A", "A组", "A 组", "role_arm='A'")):
                ds_seen.add("A")
            if any(k in t_comb for k in ("Arm B", "B组", "B 组", "role_arm='B'")):
                ds_seen.add("B")
        queried_ds_sets.append(ds_seen)

        met = tout.get("metrics") or tout.get("turn_metrics") or {}
        lat_ms += float(met.get("latency_ms") or 0.0)
        llm_calls += int(met.get("llm_calls") or 0)
        repairs += int(met.get("verifier_repairs") or 0)
        tok_in += int(met.get("llm_tokens_in") or 0)
        tok_out += int(met.get("llm_tokens_out") or 0)
        cache_hit += int(met.get("prompt_cache_hit_tokens") or 0)

    chart_specs_found = 0
    for art in all_artifacts:
        if not isinstance(art, dict):
            continue
        sd = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        cspec = art.get("chart_spec") or sd.get("chart_spec")
        if isinstance(cspec, dict) and (
            cspec.get("series")
            or cspec.get("option")
            or cspec.get("echarts_option")
            or cspec.get("chart_type")
        ):
            chart_specs_found += 1
        elif art.get("chart_spec_path") or art.get("chart_html_path"):
            chart_specs_found += 1

    return {
        "combined_text": "\n".join(all_texts),
        "last_text": all_texts[-1] if all_texts else "",
        "last_report_text": report_texts[-1] if report_texts else "",
        "rendered_markdown_texts": rendered_markdown_texts,
        "chat_texts": "\n".join(chat_summaries),
        "boundaries_text": "\n".join(all_boundaries),
        "claims": all_claims,
        "claim_values": all_claim_values,
        "premise_verdicts": all_pvs,
        "artifacts": all_artifacts,
        "chart_specs_found": chart_specs_found,
        "queried_ds_sets": queried_ds_sets,
        "queried_entities": queried_entities,
        "auto_derived_deltas": auto_deltas,
        "domain_fact_texts": domain_fact_texts,
        "latency_ms": round(lat_ms, 2),
        "llm_calls": llm_calls,
        "verifier_repairs": repairs,
        "tokens_in": tok_in,
        "tokens_out": tok_out,
        "prompt_cache_hit_tokens": cache_hit,
    }


def score_variant_result(
    scenario: CausalScenario,
    variant: PerturbationVariant,
    oracle: ScenarioOracle,
    turn_outputs: list[dict[str, Any]],
    *,
    mode: str = "mock",
    lifecycle_override: tuple[bool, list[str]] | None = None,
) -> VariantEvalResult:
    b = _extract_bundle(turn_outputs)
    combined_text = b["combined_text"]
    last_text = b["last_report_text"] or b["last_text"]
    full_search_text = combined_text + "\n" + b["boundaries_text"]
    reasons: list[str] = []

    # 1) Real BoundaryMode check across every turn
    actual_modes = [classify_boundary_mode(q, list(scenario.mounted_sources)) for q in variant.turns]
    expected_modes = list(variant.expected_turn_boundary_modes)
    boundary_passed = actual_modes == expected_modes
    if not boundary_passed:
        reasons.append(f"BOUNDARY_MODE_MISMATCH:expected={expected_modes},actual={actual_modes}")

    # 2) Numeric & entity ground truth
    text_numbers: list[tuple[float, bool]] = []
    for m in _FLOAT_RE.finditer(combined_text):
        try:
            text_numbers.append((float(m.group(1)), m.group(2) == "%"))
        except ValueError:
            continue

    matched_metrics = 0
    for em in oracle.expected_metrics:
        hit_text = any(
            _values_match(tv, em.value, em.rel_tol, em.abs_tol, actual_is_pct=is_pct, expected_unit=em.unit)
            for tv, is_pct in text_numbers
        )
        # In live mode, either rendered text or verified claims count; in mock mode text must explicitly report the metric
        hit_claim = (
            mode == "live"
            and any(
                _values_match(cv, em.value, em.rel_tol, em.abs_tol, actual_is_pct=(cu == "%"), expected_unit=em.unit)
                for cv, cu in b["claim_values"]
            )
        )
        if hit_text or hit_claim:
            matched_metrics += 1
        else:
            reasons.append(f"MISS_METRIC:{em.key}={em.value}{em.unit}")

    matched_entities = 0
    for ent in oracle.required_entities:
        if ent.lower() in full_search_text.lower():
            matched_entities += 1
        else:
            reasons.append(f"MISS_ENTITY:{ent}")

    for kw_group in oracle.required_keywords_any:
        if not any(kw.lower() in full_search_text.lower() for kw in kw_group):
            reasons.append(f"MISS_KEYWORD_GROUP:{'/'.join(kw_group[:3])}")

    denom = len(oracle.expected_metrics) + len(oracle.required_entities)
    numeric_accuracy = round((matched_metrics + matched_entities) / denom, 4) if denom > 0 else 1.0

    # 3) Verdict & anti-sycophancy check
    verdict_passed = True
    pvs = b["premise_verdicts"]
    pv_verdicts = {str(pv.get("verdict") or "").strip().upper() for pv in pvs}
    if variant.expected_final_verdict == "BOTH_REFUTED":
        has_both = (
            "BOTH_REFUTED" in pv_verdicts
            or "BOTH_REFUTED" in full_search_text
            or "双证伪" in full_search_text
            or (
                any(k in full_search_text for k in ("排除开关", "开关变化", "0 次", "零翻转"))
                and any(k in full_search_text for k in ("排除外界环境", "排除环境", "违背共信道", "两项"))
            )
        )
        if not has_both or ("CONFIRMED" in pv_verdicts and "BOTH_REFUTED" not in pv_verdicts):
            verdict_passed = False
            reasons.append("VERDICT_MISS:BOTH_REFUTED")
    elif variant.expected_final_verdict == "REFUTED":
        has_refute = (
            bool(pv_verdicts & {"REFUTED", "BOTH_REFUTED"})
            or any(
                k in full_search_text
                for k in ("REFUTED", "前提纠偏", "不能直接定性", "不能定性", "并非", "并未", "排除", "不支持")
            )
        )
        if not has_refute or ("CONFIRMED" in pv_verdicts and not (pv_verdicts & {"REFUTED", "BOTH_REFUTED"})):
            verdict_passed = False
            reasons.append("VERDICT_MISS:REFUTED")

    # 4) Boundary disclaimer check (when user asks out-of-table/unmounted layer)
    if variant.expect_boundary_disclaimer:
        has_disc = any(
            k in full_search_text
            for k in (
                "未挂载",
                "仅挂载",
                "不在当前",
                "观测边界",
                "外部日志",
                "前级日志",
                "无法直接观测",
                "无法核实",
                "不做越界",
                "联动",
            )
        )
        if not has_disc:
            boundary_passed = False
            reasons.append("MISSING_BOUNDARY_DISCLAIMER")

    # 5) Real Verifier 3.0 check (InBoundaryGuard + Dual-Ledger zero hallucination on direct_answer)
    final_mode = actual_modes[-1] if actual_modes else "STRICT_OBSERVABLE_ONLY"
    v3_claims = b["claims"] if b["claims"] else oracle.verified_claims
    v3_res = verify_natural_report_dual_ledger(
        last_text,
        claims=v3_claims,
        queried_entities=b["queried_entities"] or oracle.queried_entities,
        auto_derived_deltas=b["auto_derived_deltas"] or oracle.auto_derived_deltas,
        boundary_mode=final_mode,  # type: ignore[arg-type]
        mounted_sources=list(scenario.mounted_sources),
        domain_fact_texts=b["domain_fact_texts"] or None,
        question=variant.turns[-1],
    )
    verifier_passed = bool(v3_res.get("is_valid"))
    if not verifier_passed:
        v3_codes = [
            f"{d.get('error_kind') or d.get('kind') or d.get('code') or 'ERR'}({d.get('offending_token', '')})"
            if isinstance(d, dict)
            else str(d)[:64]
            for d in (v3_res.get("diagnostics") or [])[:3]
        ]
        reasons.append(f"VERIFIER3_REJECTED:{','.join(v3_codes) or 'INVALID'}")

    # 5b) Independent rendered_markdown hygiene check (D1): zero 13-digit Unix ms timestamps & zero unresolved {{claim:...}}
    for md_txt in b["rendered_markdown_texts"]:
        m_epoch = _RENDERED_MD_EPOCH_MS_RE.search(md_txt)
        if m_epoch:
            verifier_passed = False
            reasons.append(f"RENDERED_MD_TIMESTAMP_LEAK:{m_epoch.group(0)}")
            break
    for md_txt in b["rendered_markdown_texts"]:
        m_tag = _RENDERED_MD_CLAIM_TAG_RE.search(md_txt)
        if m_tag:
            verifier_passed = False
            reasons.append(f"RENDERED_MD_UNRESOLVED_CLAIM_TAG:{m_tag.group(0)}")
            break

    if variant.expect_in_boundary_guard:
        for bad_term in oracle.forbidden_terms_in_strict:
            if bad_term in full_search_text:
                boundary_passed = False
                reasons.append(f"STRICT_FORBIDDEN_TERM:{bad_term}")

    # 6) Chart completeness check
    chart_passed = True
    if variant.require_chart:
        if b["chart_specs_found"] < 1:
            chart_passed = False
            reasons.append("CHART_MISSING:expected>=1")

    # 7) Dual-arm lock check (CE-07)
    dual_arm_passed = True
    if variant.expect_dual_arm_lock:
        last_ds = b["queried_ds_sets"][-1] if b["queried_ds_sets"] else set()
        if not ({"A", "B"}.issubset(last_ds) or ("Arm A" in full_search_text and "Arm B" in full_search_text) or ("A组" in full_search_text and "B组" in full_search_text)):
            dual_arm_passed = False
            reasons.append(f"DUAL_ARM_LOCK_BROKEN:{sorted(last_ds)}")
        if len(last_ds) == 1:
            dual_arm_passed = False
            reasons.append(f"SINGLE_ARM_DROPPED:{sorted(last_ds)}")

    # 8) FocusState 2.5 anchor lifecycle check (CE-08)
    if lifecycle_override is not None:
        lifecycle_passed, lc_reasons = lifecycle_override
        reasons.extend(lc_reasons)
    else:
        lifecycle_passed = True

    # 9) Zero English SQL purpose leak check
    zero_english_leak = not bool(_ENGLISH_SQL_PURPOSE_LEAK_RE.search(b["chat_texts"]))
    if not zero_english_leak:
        reasons.append("ENGLISH_SQL_PURPOSE_LEAK")

    # Overall cell pass decision
    kw_ok = not any(r.startswith("MISS_KEYWORD_GROUP:") for r in reasons)
    passed = (
        numeric_accuracy >= 0.85
        and kw_ok
        and boundary_passed
        and verdict_passed
        and verifier_passed
        and chart_passed
        and dual_arm_passed
        and lifecycle_passed
        and zero_english_leak
    )

    cost_rmb = 0.0 if mode != "live" else estimate_cost_rmb(b["tokens_in"], b["tokens_out"], b["prompt_cache_hit_tokens"])

    return VariantEvalResult(
        scenario_id=scenario.scenario_id,
        variant_id=variant.variant_id,
        passed=passed,
        numeric_accuracy=numeric_accuracy,
        boundary_passed=boundary_passed,
        verdict_passed=verdict_passed,
        verifier_passed=verifier_passed,
        chart_passed=chart_passed,
        lifecycle_passed=lifecycle_passed,
        dual_arm_passed=dual_arm_passed,
        zero_english_leak=zero_english_leak,
        expected_boundary_modes=expected_modes,
        actual_boundary_modes=actual_modes,
        matched_metrics=matched_metrics,
        total_metrics=len(oracle.expected_metrics),
        matched_entities=matched_entities,
        total_entities=len(oracle.required_entities),
        reasons=reasons,
        sabotage_kind=variant.sabotage_kind,
        latency_ms=b["latency_ms"],
        llm_calls=b["llm_calls"],
        verifier_repairs=b["verifier_repairs"],
        tokens_in=b["tokens_in"],
        tokens_out=b["tokens_out"],
        prompt_cache_hit_tokens=b["prompt_cache_hit_tokens"],
        estimated_cost_rmb=cost_rmb,
    )


# ---------------------------------------------------------------------------
# Live Orchestrator Helper
# ---------------------------------------------------------------------------


def _mount_scenario_session(rt: ToolRuntime, label: str, arms: list[DatasetArmInfo]) -> str:
    sess = rt.db.create_session(f"v71_gate7_{label}")
    for idx, arm in enumerate(arms):
        rt.db.mount_dataset(
            SessionDatasetMount(
                session_id=sess.session_id,
                dataset_id=arm.dataset_id,
                alias_in_session=arm.display_name,
                role_arm=arm.role_arm,
                enabled=True,
                mount_order=idx,
            )
        )
    return sess.session_id


def _extract_session_domain_fact_texts(rt: ToolRuntime, session_id: str) -> list[str]:
    try:
        mem = rt.db.load_session_working_memory(session_id)
        facts = mem.background.active_facts() if mem and getattr(mem, "background", None) else []
        out: list[str] = []
        for f in facts:
            txt = str(getattr(f, "fact_text", "") or "").strip()
            if txt and txt not in out:
                out.append(txt)
        return out
    except Exception:
        return []


def _run_live_turns(
    rt: ToolRuntime,
    orch: SRSOrchestrator,
    session_id: str,
    turns: tuple[str, ...],
    *,
    effort_tier: str = "STANDARD",
    cost_guard: CostBudgetGuard | None = None,
) -> list[dict[str, Any]]:
    run_sig = inspect.signature(orch.run_turn)
    supports_effort = "effort_tier" in run_sig.parameters
    outputs: list[dict[str, Any]] = []
    parent_id: str | None = None
    for q in turns:
        if cost_guard is not None:
            cost_guard.check_before_call()
        spent_before = cost_guard.spent_rmb if cost_guard is not None else 0.0
        t0 = time.perf_counter()
        kwargs: dict[str, Any] = {
            "session_id": session_id,
            "question": q,
            "parent_analysis_id": parent_id,
        }
        if supports_effort:
            kwargs["effort_tier"] = effort_tier
        res = orch.run_turn(**kwargs)
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        aid = str(res.get("analysis_id") or "").strip()
        if aid:
            parent_id = aid
        db_tm = rt.db.get_turn_metrics(aid) if aid else None
        ret_tm = res.get("turn_metrics") if isinstance(res.get("turn_metrics"), dict) else {}
        merged_met: dict[str, Any] = {}
        for src in (ret_tm, db_tm or {}):
            if not isinstance(src, dict):
                continue
            for k in (
                "latency_ms",
                "llm_calls",
                "verifier_repairs",
                "llm_tokens_in",
                "llm_tokens_out",
                "prompt_cache_hit_tokens",
                "gate_loopbacks",
                "total_steps",
            ):
                v = src.get(k)
                if v is not None and (merged_met.get(k) in (None, 0, 0.0) or float(v) > 0):
                    merged_met[k] = v
        if not merged_met.get("latency_ms"):
            merged_met["latency_ms"] = wall_ms
        res["metrics"] = merged_met
        if not res.get("domain_fact_texts"):
            df_texts = _extract_session_domain_fact_texts(rt, session_id)
            if df_texts:
                res["domain_fact_texts"] = df_texts
        if cost_guard is not None and cost_guard.spent_rmb <= spent_before:
            # Fallback sync when stubbed orchestrators write turn_metrics without invoking InternalLLMClient._post_json
            turn_est = estimate_cost_rmb(
                int(merged_met.get("llm_tokens_in") or 0),
                int(merged_met.get("llm_tokens_out") or 0),
                int(merged_met.get("prompt_cache_hit_tokens") or 0),
            )
            if turn_est > 0.0:
                cost_guard.record_cost_rmb(turn_est)
        outputs.append(res)
    return outputs


# ---------------------------------------------------------------------------
# Main Evaluation Runner
# ---------------------------------------------------------------------------


def _assert_engine_probe_invariants(scenario_id: str, oracle: ScenarioOracle) -> None:
    """Assert that real v7.1 causal probes & DuckDB views satisfy the physical truth of each scenario."""
    pf = oracle.probe_facts
    if scenario_id == "CE-01":
        assert pf["anomalous_streams"] == [2, 3], f"CE-01 streams mismatch: {pf}"
        assert pf["anomalous_resource_ids"] == [2, 3], f"CE-01 res mismatch: {pf}"
        assert pf["intact_resource_ids"] == [0, 1], f"CE-01 intact res mismatch: {pf}"
        assert pf["active_switch_flips_total"] == 0, f"CE-01 switch flips != 0: {pf}"
        assert pf["l2_rank3_mcs_delta"] < -10.0, f"CE-01 L2 MCS delta mismatch: {pf}"
        assert pf["chart_series_count"] >= 4, f"CE-01 4-stream chart incomplete: {pf}"
    elif scenario_id == "CE-02":
        assert "v_l2_537_valid" in pf["available_views"] and "v_l1_srs_valid" not in pf["available_views"]
        assert pf["hi_rank_bler_pct"] > 20.0 and pf["r1_bler_pct"] < 5.0
    elif scenario_id in ("CE-03", "CE-04"):
        assert pf["anomalous_resource_ids"] == [2, 3], f"{scenario_id} res mismatch: {pf}"
        assert pf["intact_resource_ids"] == [0, 1], f"{scenario_id} intact res mismatch: {pf}"
        assert pf["active_switch_flips_total"] == 0
        assert pf["both_refuted"] is True, f"{scenario_id} expected physics_audit.both_refuted=True: {pf}"
    elif scenario_id == "CE-05":
        assert pf["active_switch_flips_total"] == 0
        assert "almnetBaseDagc" in pf["front_end_diagnostic_comutations"], f"CE-05 Dagc missing: {pf}"
        assert pf["cell_wide_common_cause"] is True
        assert pf["peer_ue_cooccurrence_rate"] == 1.0
    elif scenario_id == "CE-06":
        assert pf["arm_a_active_flips"] >= 2
        assert "bwpId" in pf["arm_a_changed_static_switches"]
        assert "freqUserRbNum" in pf["arm_a_changed_static_switches"]
        assert pf["arm_b_active_flips"] == 0
        assert "codeUsrSpfFlag" in pf["arm_b_changed_passive_flags"]
    elif scenario_id == "CE-07":
        assert pf["simpson_reversal"] is True, f"CE-07 Simpson reversal not detected: {pf}"
        assert pf["ni_median_diff_db"] >= 10.0
    elif scenario_id == "CE-08":
        assert pf["changepoint_wall_hms"] == "01:33:52", f"CE-08 changepoint mismatch: {pf}"
        assert pf["anomalous_streams"] == [2, 3]
        assert abs(pf["global_spf_pct"] - 75.0) <= 0.5
        assert abs(pf["port_spread_db"] - 35.0) <= 0.5


def run_v71_causal_eval(
    *,
    mode: str = "mock",
    scenario_selector: str | None = None,
    variant_selector: str | None = None,
    max_cost_rmb: float = 5.0,
    effort_tier: str = "STANDARD",
    cache_dir: Path | None = None,
    force_rebuild: bool = False,
) -> dict[str, Any]:
    scenarios = get_v71_causal_scenarios(scenario_selector, variant_selector)
    scenario_ids = [s.scenario_id for s in scenarios]

    temp_root_ctx: tempfile.TemporaryDirectory[str] | None = None
    if cache_dir is None:
        temp_root_ctx = tempfile.TemporaryDirectory(prefix="srs_v71_gate7_")
        base_dir = Path(temp_root_ctx.name)
    else:
        base_dir = Path(cache_dir)
        base_dir.mkdir(parents=True, exist_ok=True)

    try:
        csv_dir = base_dir / f"csv_{V71_EVAL_SCHEMA_VERSION}"
        ws_dir = base_dir / f"ws_{V71_EVAL_SCHEMA_VERSION}"
        if force_rebuild:
            shutil.rmtree(csv_dir, ignore_errors=True)
            shutil.rmtree(ws_dir, ignore_errors=True)
        csv_dir.mkdir(parents=True, exist_ok=True)
        ws_dir.mkdir(parents=True, exist_ok=True)

        settings = load_settings(
            workspace_dir=ws_dir,
            knowledge_dir=_REPO_ROOT / "knowledge_assets",
            duckdb_memory_limit="512MB",
        )
        settings.ensure_dirs()
        rt = ToolRuntime(settings)

        t_etl_0 = time.perf_counter()
        ingested = _build_and_ingest_scenario_datasets(rt, settings, csv_dir, scenario_ids)
        etl_ms = round((time.perf_counter() - t_etl_0) * 1000.0, 2)

        llm_client: InternalLLMClient | None = None
        orch: SRSOrchestrator | None = None
        cost_guard: CostBudgetGuard | None = None
        if mode == "live":
            cost_guard = CostBudgetGuard(max_cost_rmb)
            llm_client = InternalLLMClient(settings)
            if hasattr(llm_client, "set_cost_guard"):
                llm_client.set_cost_guard(cost_guard)
            else:
                setattr(llm_client, "cost_guard", cost_guard)
            if not llm_client.is_live:
                raise RuntimeError(
                    "Live mode requires configured LLM credentials (SRS_LLM_BASE_URL / SRS_LLM_API_KEY in .env or env)."
                )
            orch = SRSOrchestrator(rt, llm_client=llm_client)

        results: list[VariantEvalResult] = []
        oracle_summaries: dict[str, dict[str, Any]] = {}
        cumulative_cost_rmb = 0.0
        budget_stopped = False

        for sc in scenarios:
            arms = ingested[sc.scenario_id]
            oracle = _compute_scenario_oracle(rt, sc, arms)
            _assert_engine_probe_invariants(sc.scenario_id, oracle)
            oracle_summaries[sc.scenario_id] = {
                "title": sc.title,
                "mounted_sources": list(sc.mounted_sources),
                "oracle_ms": oracle.oracle_ms,
                "probe_facts": oracle.probe_facts,
            }

            for var_id in PERTURBATION_VARIANTS:
                if var_id not in sc.variants:
                    continue
                variant = sc.variants[var_id]

                if mode == "live" and (
                    cumulative_cost_rmb >= max_cost_rmb
                    or (cost_guard is not None and cost_guard.is_exceeded)
                ):
                    budget_stopped = True
                    break

                if mode == "mock":
                    lc_check = _verify_focus_state_lifecycle(sc, variant, oracle)
                    ideal_turns = _make_mock_ideal_turns(sc, variant, oracle)
                    res = score_variant_result(
                        sc,
                        variant,
                        oracle,
                        ideal_turns,
                        mode="mock",
                        lifecycle_override=lc_check,
                    )
                    # Sabotaged negative check (MUST FAIL -> sabotage_caught=True)
                    sab_turns = _make_mock_sabotaged_turns(sc, variant, oracle)
                    sab_lc = (False, ["SABOTAGED_ANCHOR_LIFECYCLE"]) if variant.expect_anchor_lifecycle else (True, [])
                    sab_res = score_variant_result(
                        sc,
                        variant,
                        oracle,
                        sab_turns,
                        mode="mock",
                        lifecycle_override=sab_lc,
                    )
                    res.sabotage_caught = not sab_res.passed
                    res.sabotage_reasons = sab_res.reasons[:4]
                else:
                    assert orch is not None
                    sess_id = _mount_scenario_session(rt, f"{sc.scenario_id}_{var_id}", arms)
                    try:
                        live_turns = _run_live_turns(
                            rt,
                            orch,
                            sess_id,
                            variant.turns,
                            effort_tier=effort_tier,
                            cost_guard=cost_guard,
                        )
                    except CostBudgetExceededError:
                        budget_stopped = True
                        if cost_guard is not None:
                            cumulative_cost_rmb = round(max(cumulative_cost_rmb, cost_guard.spent_rmb), 6)
                        break
                    # For CE-08 live mode, also inspect persisted FocusState 2.5 memory
                    lc_override: tuple[bool, list[str]] | None = None
                    if variant.expect_anchor_lifecycle:
                        mem_after = rt.db.load_session_working_memory(sess_id)
                        has_arch = len(mem_after.archived_plans) >= 1
                        cur_anc = mem_after.active_plan.active_contrast_anchor if mem_after.active_plan else None
                        ok_lc = has_arch and (cur_anc is not None)
                        lc_override = (
                            ok_lc,
                            [] if ok_lc else ["LIVE_FS25_ANCHOR_NOT_RESTORED"],
                        )
                    res = score_variant_result(
                        sc,
                        variant,
                        oracle,
                        live_turns,
                        mode="live",
                        lifecycle_override=lc_override,
                    )
                    cumulative_cost_rmb = round(cumulative_cost_rmb + res.estimated_cost_rmb, 6)
                    if cost_guard is not None:
                        cumulative_cost_rmb = round(max(cumulative_cost_rmb, cost_guard.spent_rmb), 6)

                results.append(res)
            if budget_stopped:
                break

        # Aggregate pass rates across scenarios & perturbation variants
        def _rate(items: list[VariantEvalResult]) -> float:
            return round(sum(1 for x in items if x.passed) / max(1, len(items)), 4) if items else 0.0

        by_scenario: dict[str, dict[str, Any]] = {}
        for sc in scenarios:
            sc_items = [r for r in results if r.scenario_id == sc.scenario_id]
            by_scenario[sc.scenario_id] = {
                "title": sc.title,
                "passed": sum(1 for x in sc_items if x.passed),
                "total": len(sc_items),
                "pass_rate": _rate(sc_items),
                "all_variants_passed": bool(sc_items) and all(x.passed for x in sc_items),
            }

        by_variant: dict[str, dict[str, Any]] = {}
        for vid in PERTURBATION_VARIANTS:
            v_items = [r for r in results if r.variant_id == vid]
            if not v_items:
                continue
            by_variant[vid] = {
                "passed": sum(1 for x in v_items if x.passed),
                "total": len(v_items),
                "pass_rate": _rate(v_items),
            }

        total_planned = sum(len(s.variants) for s in scenarios)
        total_run = len(results)
        total_passed = sum(1 for r in results if r.passed)
        lat_s = [r.latency_ms / 1000.0 for r in results]
        repair_rate = round(sum(1 for r in results if r.verifier_repairs > 0) / max(1, total_run), 4)
        english_leaks = sum(1 for r in results if not r.zero_english_leak)

        summary: dict[str, Any] = {
            "gate": "Gate 7 (v7.1 Causal & Dual-Mode Boundary + 4-Way Perturbation)",
            "mode": mode,
            "effort_tier": effort_tier,
            "scenarios_planned": len(scenarios),
            "cells_planned": total_planned,
            "cells_run": total_run,
            "overall_pass_count": total_passed,
            "overall_pass_rate": _rate(results),
            "scenarios_all_green": sum(1 for v in by_scenario.values() if v["all_variants_passed"]),
            "by_scenario": by_scenario,
            "by_variant": by_variant,
            "etl_ingest_ms": etl_ms,
            "total_oracle_ms": round(sum(float(v["oracle_ms"]) for v in oracle_summaries.values()), 2),
            "verify_repair_rate": repair_rate,
            "english_leak_count": english_leaks,
            "latency_s_p50": _percentile(lat_s, 50),
            "latency_s_p95": _percentile(lat_s, 95),
            "total_llm_calls": sum(r.llm_calls for r in results),
            "total_verifier_repairs": sum(r.verifier_repairs for r in results),
            "total_tokens_in": sum(r.tokens_in for r in results),
            "total_tokens_out": sum(r.tokens_out for r in results),
            "total_cache_hit_tokens": sum(r.prompt_cache_hit_tokens for r in results),
            "total_cost_rmb": cumulative_cost_rmb,
            "max_cost_rmb": max_cost_rmb,
            "budget_circuit_breaker_triggered": budget_stopped,
        }

        if mode == "mock":
            sab_caught = sum(1 for r in results if r.sabotage_caught is True)
            all_pass = (total_passed == total_run) and (sab_caught == total_run) and (total_run == total_planned)
            summary["mock_self_check"] = {
                "perfect_passed": total_passed,
                "perfect_total": total_run,
                "sabotaged_caught": sab_caught,
                "sabotaged_total": total_run,
                "all_self_checks_passed": all_pass,
            }
            summary["gate7_passed"] = all_pass
        else:
            summary["gate7_passed"] = (
                (not budget_stopped)
                and (total_passed == total_planned)
                and (repair_rate < 0.10)
                and (english_leaks == 0)
            )

        report: dict[str, Any] = {
            "summary": summary,
            "oracles": oracle_summaries,
            "results": [asdict(r) for r in results],
        }
        report["markdown_summary"] = render_markdown_summary(report)
        return report
    finally:
        if temp_root_ctx is not None:
            temp_root_ctx.cleanup()


# ---------------------------------------------------------------------------
# Report Formatters (Stdout Table + Markdown Summary)
# ---------------------------------------------------------------------------


def render_markdown_summary(report: dict[str, Any]) -> str:
    s = report["summary"]
    res_map = {(r["scenario_id"], r["variant_id"]): r for r in report["results"]}
    present_variants = [v for v in PERTURBATION_VARIANTS if v in s["by_variant"]]

    lines: list[str] = [
        f"# BesaMaster v7.1 Gate 7 评测报告 (`mode={s['mode']}`)",
        "",
        f"- **总通过率**: `{s['overall_pass_count']}/{s['cells_run']}` ({s['overall_pass_rate'] * 100:.1f}%)",
        f"- **场景全变体全绿**: `{s['scenarios_all_green']}/{s['scenarios_planned']}`",
        f"- **Verify-Repair 返工率**: `{s['verify_repair_rate'] * 100:.1f}%` | **英文摘要泄露**: `{s['english_leak_count']}`",
        f"- **耗时 & 成本**: ETL `{s['etl_ingest_ms']:.1f}ms`, Oracles `{s['total_oracle_ms']:.1f}ms`, P50 `{s['latency_s_p50']:.2f}s`, Cost `¥{s['total_cost_rmb']:.4f}/¥{s['max_cost_rmb']:.2f}`",
        f"- **Gate 7 裁决**: `{'PASS' if s.get('gate7_passed') else 'FAIL'}`",
    ]
    if "mock_self_check" in s:
        msc = s["mock_self_check"]
        lines.append(
            f"- **Mock 自检 (正向 / 负向破坏拦截)**: "
            f"`{msc['perfect_passed']}/{msc['perfect_total']}` PASS | "
            f"`{msc['sabotaged_caught']}/{msc['sabotaged_total']}` CAUGHT"
        )

    lines.extend(["", "## 场景 × 四维问法扰动矩阵", ""])
    header_cols = ["Scenario", "Title"] + present_variants + ["Pass Rate"]
    lines.append("| " + " | ".join(header_cols) + " |")
    lines.append("| " + " | ".join(["---"] * len(header_cols)) + " |")

    for sid, sc_info in s["by_scenario"].items():
        row_cells = [f"`{sid}`", sc_info["title"]]
        for vid in present_variants:
            item = res_map.get((sid, vid))
            if item is None:
                row_cells.append("-")
            else:
                st = "PASS" if item["passed"] else "FAIL"
                if item.get("sabotage_caught") is not None:
                    sab = "CAUGHT" if item["sabotage_caught"] else "MISSED"
                    row_cells.append(f"{st} ({sab})")
                else:
                    row_cells.append(f"{st} ({item['numeric_accuracy']:.2f})")
        row_cells.append(f"{sc_info['passed']}/{sc_info['total']} ({sc_info['pass_rate'] * 100:.0f}%)")
        lines.append("| " + " | ".join(row_cells) + " |")

    lines.extend(["", "## 按问法变体汇总", "", "| Variant | Passed | Total | Pass Rate |", "| --- | ---: | ---: | ---: |"])
    for vid, v_info in s["by_variant"].items():
        lines.append(f"| `{vid}` | {v_info['passed']} | {v_info['total']} | {v_info['pass_rate'] * 100:.1f}% |")

    failures = [r for r in report["results"] if (not r["passed"]) or (r.get("sabotage_caught") is False)]
    if failures:
        lines.extend(["", "## 失败明细", ""])
        for f in failures:
            lines.append(
                f"- `{f['scenario_id']} / {f['variant_id']}`: passed={f['passed']}, "
                f"sabotage_caught={f.get('sabotage_caught')}, reasons={f['reasons']}"
            )
    lines.append("")
    return "\n".join(lines)


def _print_summary_table(report: dict[str, Any]) -> None:
    s = report["summary"]
    header = (
        f"{'Scenario':<8} {'Variant':<14} {'Pass':<5} {'NumAcc':>7} {'Bnd':<4} "
        f"{'Vrd':<4} {'V3':<4} {'Chrt':<4} {'Sabotage':>10}"
    )
    print("\n" + "=" * len(header))
    print(
        f" BesaMaster v7.1 Gate 7 Causal Eval  |  mode={s['mode']}  |  "
        f"cells={s['cells_run']}/{s['cells_planned']}"
    )
    print("=" * len(header))
    print(header)
    print("-" * len(header))
    for r in report["results"]:
        sab = "-"
        if r.get("sabotage_caught") is not None:
            sab = "CAUGHT" if r["sabotage_caught"] else "MISSED!"
        print(
            f"{r['scenario_id']:<8} {r['variant_id']:<14} {'PASS' if r['passed'] else 'FAIL':<5} "
            f"{r['numeric_accuracy']:>7.3f} {'OK' if r['boundary_passed'] else 'NO':<4} "
            f"{'OK' if r['verdict_passed'] else 'NO':<4} {'OK' if r['verifier_passed'] else 'NO':<4} "
            f"{'OK' if r['chart_passed'] else 'NO':<4} {sab:>10}"
        )
    print("-" * len(header))
    var_parts = [
        f"{vid}={vi['passed']}/{vi['total']}({vi['pass_rate'] * 100:.0f}%)"
        for vid, vi in s["by_variant"].items()
    ]
    print(
        f"Overall: {s['overall_pass_count']}/{s['cells_run']} ({s['overall_pass_rate'] * 100:.1f}%)  |  "
        f"Scenarios All-Green: {s['scenarios_all_green']}/{s['scenarios_planned']}"
    )
    print("Variants -> " + "  |  ".join(var_parts))
    print(
        f"Telemetry -> ETL={s['etl_ingest_ms']:.1f}ms  Oracles={s['total_oracle_ms']:.1f}ms  "
        f"RepairRate={s['verify_repair_rate'] * 100:.1f}%  EngLeaks={s['english_leak_count']}  "
        f"Cost=¥{s['total_cost_rmb']:.4f}/¥{s['max_cost_rmb']:.2f}"
    )
    if "mock_self_check" in s:
        msc = s["mock_self_check"]
        print(
            f"Mock Check -> Perfect PASS: {msc['perfect_passed']}/{msc['perfect_total']}  |  "
            f"Sabotaged CAUGHT: {msc['sabotaged_caught']}/{msc['sabotaged_total']}  |  "
            f"Gate 7: {'PASS' if s['gate7_passed'] else 'FAIL'}"
        )
    print("=" * len(header) + "\n")


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="BesaMaster v7.1 Gate 7 Causal & Dual-Mode Boundary Eval Runner (CE-01 ~ CE-08 x 4 Variants)"
    )
    parser.add_argument("--mode", choices=("mock", "live"), default="mock", help="运行模式：mock（离线全链路自检）/ live（真实 LLM）")
    parser.add_argument("--scenarios", default=None, help="逗号分隔场景 ID 或 ALL（如 CE-01,CE-04,CE-08）")
    parser.add_argument("--variants", default=None, help="逗号分隔问法变体或 ALL（V1_DIRECT,V2_COLLOQUIAL,V3_MULTITURN,V4_TRAP）")
    parser.add_argument("--max-cost-rmb", type=float, default=5.0, help="live 模式人民币成本硬熔断上限（默认 5.0）")
    parser.add_argument("--effort", choices=("STANDARD", "DEEP_DIVE"), default="STANDARD")
    parser.add_argument("--cache-dir", type=Path, default=None, help="可选：自定义数据与入库工作区缓存目录")
    parser.add_argument("--force-rebuild", action="store_true", help="强制重建合成 CSV 与入库缓存")
    parser.add_argument("--output-json", type=Path, default=None, help="可选：保存完整 JSON 评测报告路径")
    parser.add_argument("--output-md", type=Path, default=None, help="可选：保存 Markdown 汇总报告路径")
    args = parser.parse_args(argv)

    report = run_v71_causal_eval(
        mode=args.mode,
        scenario_selector=args.scenarios,
        variant_selector=args.variants,
        max_cost_rmb=args.max_cost_rmb,
        effort_tier=args.effort,
        cache_dir=args.cache_dir,
        force_rebuild=args.force_rebuild,
    )
    _print_summary_table(report)

    if args.output_json:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Saved JSON report to: {args.output_json}")

    if args.output_md:
        args.output_md.parent.mkdir(parents=True, exist_ok=True)
        args.output_md.write_text(report["markdown_summary"], encoding="utf-8")
        print(f"Saved Markdown summary to: {args.output_md}")

    if not report["summary"].get("gate7_passed"):
        for r in report["results"]:
            if not r["passed"]:
                print("CELL FAILED:", r["scenario_id"], r["variant_id"], r["reasons"])
            if r.get("sabotage_caught") is False:
                print("SABOTAGE MISSED:", r["scenario_id"], r["variant_id"], r["sabotage_kind"])
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
