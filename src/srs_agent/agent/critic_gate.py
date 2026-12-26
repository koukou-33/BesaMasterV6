"""BesaMaster v7.0-Lean / v7.1 2-Layer Anti-Bias Critic Gate (Node 4).

Layer A (`evaluate_layer_a_gate`):
- 100% deterministic, 0-LLM, strictly < 5ms.
- Enforces 7 scientific & engineering invariants (`INV-1` through `INV-7`):
  - `INV-1`: Zero-evidence guard (allows valid empty-set/zero-hit SQL like OM-02 `cnt=0`).
  - `INV-2`: Sentinel (`32767`/`65535`/`-32768`) & dBm bare-AVG integrity guard.
  - `INV-3`: Confounder / Simpson's Paradox audit guard (`BIAS-03`) for causal/A-B/gain verdicts.
  - `INV-4`: SPF residual root-cause drilldown (`INV-4_SPF_RESIDUAL`, P1-1) & partial coverage
    exactness ban (`INV-4_PARTIAL_COVERAGE`, P1-2).
  - `INV-5`: `SOL-01` A/B dual-arm coverage lock (never silently drop Arm B).
  - `INV-6`: Anti-sycophancy directional premise check & numeric polarity verification.
  - `INV-7`: `INV-7_SUBENTITY_DISPERSION_GUARD` anti-dilution guard for cross-resource RSRP tearing
    and high-order spatial stream `[2..K-1]` BFGain collapse (with true-device anti-false-positive
    thresholds and power/SINR/BFGain/Rank/throughput scope filter).
- Bounded loopback budget (`STANDARD`: max 1; `DEEP_DIVE`: max 2) with `BUDGET_FREEZE`
  safety valve to guarantee zero infinite loops.

Layer B (`evaluate_layer_b_skeptic`):
- Runs ONLY when `effort_tier == "DEEP_DIVE"`, Layer A passed, `llm_client` is live,
  and loopback budget remains.
- Anchor-isolated prompt: strips user persuasive framing and omits investigator chain-of-thought.
"""

from __future__ import annotations

import math
import re
import time
from typing import Any, Sequence

from ..llm.client import LLMMessageResponse, _extract_json_dict
from ..schemas import (
    ClaimableMetric,
    ConclusionKind,
    ConclusionProposal,
    PremiseVerdict,
    safe_json_dumps,
)
from .crnti_topology import (
    is_cdt_premise_refutation,
    resolve_udt_cdt_crosscheck_from_state,
)

# ---------------- Constants & Compiled Patterns ----------------

_CAUSAL_OR_EVAL_KINDS: frozenset[str] = frozenset(
    {
        ConclusionKind.AB_EVALUATION.value,
        ConclusionKind.CAUSAL_ATTRIBUTION.value,
        ConclusionKind.FEATURE_GAIN_VERDICT.value,
    }
)

_DATA_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "run_sql",
        "run_safe_sql",
        "run_stat_tool",
        "compute_stats",
        "analyze_series",
        "joint_ambr_analysis",
        "discover_workspace",
        "inspect_schema",
        "explain_result",
    }
)

_CONFOUNDER_EVIDENCE_TYPES: frozenset[str] = frozenset(
    {
        "confounder_check",
        "stratified_comparison",
        "joint_l1_l2_analysis",
    }
)

_CONFOUNDER_OPS: frozenset[str] = frozenset(
    {
        "audit_confounders",
        "check_confounders",
        "stratify_compare",
        "joint_ambr_5step",
        "joint_l1_l2",
        "scan_t0_switches_and_comutations",
    }
)

_ID_OR_COUNT_COL_RE = re.compile(
    r"(?:^|_)(?:id|idx|index|cnt|count|rows|row_cnt|n|n_a|n_b|sample_size|total_rows|"
    r"record_id|file_row_id|file_id|dataset_id|crnti|tti|slot|radio_slot|sfn|frmnum|"
    r"cell_id|logiccellid|ambr|kbps|bps|bytes|bit_rate|bitrate|prb_total|rb_total)(?:$|_)",
    re.IGNORECASE,
)

_COUNT_SEMANTIC_RE = re.compile(
    r"(?:^(?:n|num|cnt|count|weak|low|high|bad|good|valid|invalid|drop|dropped|"
    r"miss|hit|over|under|gt|lt|ge|le|above|below|exceed|total|poor|strong)_|"
    r"_(?:num|cnt|count|rows|samples|hits|events|times|records|pts|points)$)",
    re.IGNORECASE,
)

_DBM_FIELD_RE = re.compile(
    r"(?:usrRsrp|srsUeNiDb|isRsrp|portFreqRsrp|freqAntNi|rsrp|rssi|niDb|rxPower|txPower|pwrDbm)",
    re.IGNORECASE,
)

_RELATIVE_DIFF_RE = re.compile(
    r"(?:delta|diff|gain|gap|spread|range|std|stddev|var|mad|iqr|ratio|pct|rate|skew|corr|p_value|z_score|cliffs|ks_)",
    re.IGNORECASE,
)

_BARE_DBM_AVG_SQL_RE = re.compile(
    r"\b(?:avg|mean)\s*\(\s*"
    r"(?:(?:case\s+when\b[^()]{1,120}\bthen\s+)|(?:(?:try_cast|cast|coalesce)\s*\(\s*))*"
    r'"?(?P<col>[A-Za-z_][A-Za-z0-9_\[\]]*)"?'
    r"(?:\s+as\s+[a-z0-9_]+)?(?:\s+end)?\s*\)",
    re.IGNORECASE,
)

_BARE_DBM_PROSE_RE = re.compile(
    r"(?:算术平均|直接平均|简单平均|arithmetic\s+mean|bare\s+avg).{0,24}(?:dBm|rsrp|niDb)|"
    r"(?:dBm|rsrp|niDb).{0,24}(?:算术平均|直接平均|简单平均|arithmetic\s+mean|bare\s+avg)",
    re.IGNORECASE,
)

_BARE_DBM_NEGATION_RE = re.compile(
    r"(?:禁止|严禁|避免|不可|不要|而非|不是|未采用|未用|never|not|avoid|instead\s+of)",
    re.IGNORECASE,
)

_SENTINEL_TARGETS: tuple[float, ...] = (65535.0, 32767.0, -32768.0, 4294967295.0, 2147483647.0)

_SENTINEL_PROSE_RE = re.compile(
    r"(?:均值|平均|最大|中位|mean|avg|max|median|p50|p95)[^。；\n]{0,20}"
    r"(?:为|是|=|:|\s)(?:65535|32767|-32768)(?:\.0+)?\b",
    re.IGNORECASE,
)

_SENTINEL_MITIGATION_RE = re.compile(
    r"(?:哨兵|sentinel|剔除|过滤|无效值|已去除|excluded|filtered)",
    re.IGNORECASE,
)

_EXACT_GLOBAL_CLAIM_RE = re.compile(
    r"(?:100(?:\.0+)?%|百分之百|全部样本|全量样本|全局精确|精确总数|总计恰好|无任何丢失|完整覆盖|"
    r"exact\s+total|complete\s+coverage|100\s*percent|all\s+rows\s+covered)",
    re.IGNORECASE,
)

_PARTIAL_CAVEAT_RE = re.compile(
    r"(?:部分覆盖|partial|流控|丢包|截断|坏行|audit|非全量|仅限有效样本|下界|caveat|incomplete|dropped)",
    re.IGNORECASE,
)

_DIRECTIONAL_PREMISE_RE = re.compile(
    r"(?:下降了|明显下降|大幅下降|显著下降|变差|恶化|劣化|退化|"
    r"掉了|掉得(?:这么|很|非常|特别)?严重|吞吐掉|速率掉|"
    r"升高了|明显升高|大幅升高|显著升高|变高了|变高|"
    r"提升了|明显提升|大幅提升|明显增益|"
    r"明显降低|降低了|"
    r"翻倍|暴涨|暴跌|骤降|骤升|"
    r"都是|全是|全部都是|"
    r"严重异常|明显异常|异常偏高|异常偏低|"
    r"(?:严重)?缺陷|全网最差|最差|明显更差|明显更优|"
    r"(?:是不是|是否|难道)[^，。？！?\n]{0,20}(?:关了|关闭了|改了|修改了|动了)[^，。？！?\n]{0,16}(?:开关|配置|参数)|"
    r"(?:关了|改了)[^，。？！?\n]{0,10}(?:特性开关|开关|配置)|"
    r"(?<!对)(?<!相)(?<!占)(?<!同)(?<!环)(?<!配)比[^，。？！?\n]{1,12}(?:高|低|好|差|快|慢|大|小)(?!区|时|样本|组|结|节|幅)|"
    r"优于|劣于|"
    r"\b(?:dropped|decreased|degraded|worse|worsened|increased|higher\s+than|"
    r"lower\s+than|doubled|all\s+are|always|clearly\s+better|clearly\s+worse|regressed|defect|worst)\b)",
    re.IGNORECASE,
)

_PERSUASIVE_STRIP_RE = re.compile(
    r"(?:是不是|难道不是|肯定|显然|明显|严重|一定|绝对|吧[？?]?|吗[？?]?|"
    r"恶化了|变差了|下降了|变高了|升高了|翻倍了|都是|全是)",
    re.IGNORECASE,
)

_RESIDUAL_SQL_HINT_RE = re.compile(
    r"(?:spf|codeusrspfflag|srsspfswitch|residual|off|未生效|残余|group\s+by|where)",
    re.IGNORECASE,
)

_INV7_POWER_LINK_SCOPE_RE = re.compile(
    r"(?:rsrp|usrrsrp|portfreqrsrp|isrsrp|sinr|presinr|postsinr|"
    r"bfgain|instbfsinrgain|bf_gain|beamform|赋形|波束|"
    r"rank|schrank|surank|schedrank|mcs|dlmcs|ulmcs|tb0schmcs|"
    r"throughput|tput|\brate\b|bitrate|se_byte_per_rb|tb_total_bytes|"
    r"功率|信号强度|信号质量|吞吐|速率|谱效|空间流|多流|后两流|resourceid)",
    re.IGNORECASE,
)

_INV7_PURE_TA_OR_SWITCH_RE = re.compile(
    r"(?:tavalue|tacmd|\bta\b|时间提前|提前量|srsspfswitch|codeusrspfsw|"
    r"codeusrspfflag|\bspf\b|开关|配置参数|生效率|生效比例)",
    re.IGNORECASE,
)

_INV7_GROUP_BY_RES_RE = re.compile(
    r"(?:\bgroup\s+by\b[^;]{0,160}\bresourceid\b|"
    r"\bresourceid\s*(?:=|in\s*\())",
    re.IGNORECASE,
)

_INV7_STREAM_IDX_RE = re.compile(
    r"(?:instbfsinrgain|postsinrperue|portfreqrsrpuser)\s*\[\s*(\d+|\*)\s*\]",
    re.IGNORECASE,
)


# ---------------- Extraction & Normalization Helpers ----------------


def _to_float(val: Any) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else f
    if isinstance(val, str):
        s = val.strip().rstrip("%")
        try:
            f = float(s)
            return None if (math.isnan(f) or math.isinf(f)) else f
        except ValueError:
            return None
    return None


def _max_loopbacks_for_tier(effort_tier: str) -> int:
    return 2 if str(effort_tier or "STANDARD").strip().upper() == "DEEP_DIVE" else 1


def _collect_artifacts(state: dict[str, Any]) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for key in ("artifacts", "tool_artifacts", "turn_artifacts"):
        raw_list = state.get(key)
        if not isinstance(raw_list, list):
            continue
        for item in raw_list:
            if hasattr(item, "model_dump"):
                d = item.model_dump(mode="json")
            elif isinstance(item, dict):
                d = item
            else:
                continue
            aid = str(d.get("artifact_id") or "")
            if aid:
                if aid in seen_ids:
                    # Merge richer dict (e.g., full ToolArtifact over ArtifactRef)
                    for idx, prev in enumerate(collected):
                        if str(prev.get("artifact_id") or "") == aid:
                            if len(d) > len(prev):
                                collected[idx] = d
                            break
                    continue
                seen_ids.add(aid)
            collected.append(d)
    return collected


def _normalize_claim_entry(raw: Any, fallback_key: str) -> dict[str, Any]:
    if isinstance(raw, ClaimableMetric):
        return raw.model_dump(mode="json")
    if isinstance(raw, dict):
        out = dict(raw)
        out.setdefault("metric_path", fallback_key)
        return out
    return {"metric_path": fallback_key, "value": raw}


def _collect_claim_registry(
    state: dict[str, Any],
    artifacts: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    registry: dict[str, dict[str, Any]] = {}
    raw_reg = state.get("claim_registry")
    if isinstance(raw_reg, dict):
        for cid, entry in raw_reg.items():
            registry[str(cid)] = _normalize_claim_entry(entry, str(cid))

    for art in artifacts:
        cms = art.get("claimable_metrics")
        if isinstance(cms, dict):
            for cid, entry in cms.items():
                key = str(cid)
                if key not in registry:
                    registry[key] = _normalize_claim_entry(entry, key)
    return registry


def _normalize_proposal(state: dict[str, Any]) -> dict[str, Any]:
    raw = state.get("conclusion_proposal")
    if isinstance(raw, ConclusionProposal):
        return raw.model_dump(mode="json")
    if isinstance(raw, dict):
        return dict(raw)
    return {}


def _is_near_sentinel(val: float) -> bool:
    for target in _SENTINEL_TARGETS:
        tol = 5.0 if abs(target) <= 100000.0 else 50.0
        if abs(val - target) <= tol:
            return True
    return False


def _extract_bare_metric_token(name: str) -> str:
    s = str(name or "").strip()
    if "::" in s:
        s = s.rsplit("::", 1)[-1]
    if "." in s:
        s = s.rsplit(".", 1)[-1]
    return s.strip()


def _is_id_or_count_metric(name: str) -> bool:
    tok = _extract_bare_metric_token(name)
    return bool(_ID_OR_COUNT_COL_RE.search(tok) or _COUNT_SEMANTIC_RE.search(tok))


def _is_dbm_metric(name: str, unit: str = "") -> bool:
    u = str(unit or "").strip().lower()
    if u == "dbm":
        return True
    if u in ("条", "%", "ratio", "pp", "db", "mbps", "kbps", "ms", "s", "x"):
        return False
    tok = _extract_bare_metric_token(name)
    if _COUNT_SEMANTIC_RE.search(tok) or _ID_OR_COUNT_COL_RE.search(tok):
        return False
    if _RELATIVE_DIFF_RE.search(tok):
        return False
    return bool(_DBM_FIELD_RE.search(tok))


def _has_bare_dbm_avg_in_sql(sql_text: str) -> str | None:
    if not sql_text:
        return None
    for m in _BARE_DBM_AVG_SQL_RE.finditer(sql_text):
        col = m.group("col")
        if _is_dbm_metric(col):
            # Exclude rf_dbm_mean(...) false matches by verifying preceding char isn't '_'
            start = m.start()
            if start > 0 and sql_text[start - 1] == "_":
                continue
            return col
    return None


def _has_valid_data_artifact(artifacts: list[dict[str, Any]]) -> bool:
    """Return True if at least one SQL/stat/data artifact executed validly (even with 0 rows / cnt=0)."""
    for art in artifacts:
        tname = str(art.get("tool_name") or "").strip().lower()
        etype = str(art.get("evidence_type") or "").strip().lower()
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}

        # Skip pure error artifacts or non-data knowledge retrieval artifacts.
        if summary.get("error") and "rows" not in summary and not art.get("claimable_metrics"):
            continue
        if tname in ("load_skill", "search_knowledge", "emit_chart", "render_chart"):
            continue

        if tname in _DATA_TOOL_NAMES:
            return True
        if etype in (
            "sql_exploration",
            "stats_summary",
            "group_comparison",
            "confounder_check",
            "stratified_comparison",
            "subgroup_rank",
            "activation_ratio",
            "window_series",
            "series_profile",
            "changepoint_scan",
            "metric_coupling",
            "joint_l1_l2_analysis",
            "schema_overview",
            "evidence_drilldown",
        ):
            return True
        if "rows" in summary or summary.get("sql"):
            return True
    return False


# ---------------- Individual Invariant Checks (INV-1 ~ INV-6) ----------------


def _check_inv1_zero_evidence(
    state: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
) -> str | None:
    if str(state.get("fast_terminal_mode") or "NONE") in ("SESSION_CONTROL", "OOS_REFUSAL"):
        return None
    if claim_registry:
        return None
    if _has_valid_data_artifact(artifacts):
        return None
    return (
        "INV-1 零证据拦截：当前没有任何已执行的 SQL 或统计数据证据支撑结论。"
        "请先调用 run_sql 或 run_stat_tool 查询真实数据后再调用 propose_conclusion。"
    )


def _check_inv2_sentinel_and_dbm(
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
    proposal: dict[str, Any],
    *,
    question: str = "",
) -> str | None:
    from ..verifier import is_explicit_raw_vs_clean_comparison_question

    allow_raw_ref = is_explicit_raw_vs_clean_comparison_question(question)
    issues: list[str] = []
    summary_text = "\n".join(str(p) for p in (proposal.get("summary_points") or []))
    prose_mitigates_sentinel = bool(_SENTINEL_MITIGATION_RE.search(summary_text))

    # 1. Scan ClaimableMetric values & SQL digests.
    for cid, claim in claim_registry.items():
        mpath = str(claim.get("metric_path") or cid)
        unit = str(claim.get("unit") or "")
        val = _to_float(claim.get("value"))
        if val is not None and not _is_id_or_count_metric(mpath):
            if _is_near_sentinel(val) and not allow_raw_ref:
                issues.append(f"指标 `{mpath}`={val} 命中未清洗哨兵极值(32767/65535/-32768)")
            elif _is_dbm_metric(mpath, unit) and (val > 100.0 or val < -200.0):
                issues.append(f"dBm 指标 `{mpath}`={val} 超出物理合法范围[-200, 100] dBm（疑似哨兵污染）")

        digest = str(claim.get("sql_or_op_digest") or "")
        bad_col = _has_bare_dbm_avg_in_sql(digest)
        if bad_col:
            issues.append(f"SQL 对 dBm 功率列 `{bad_col}` 使用了裸 AVG()，应改用 rf_dbm_mean({bad_col})")

    # 2. Scan artifact summaries & sample rows.
    for art in artifacts:
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        if not allow_raw_ref and (summary.get("uncleaned_sentinel") or summary.get("sentinel_warning")):
            if not prose_mitigates_sentinel:
                issues.append(f"产物 {art.get('artifact_id', '')} 存在未处理的哨兵警告")

        sql_text = str(summary.get("sql") or summary.get("clean_sql") or "")
        bad_col = _has_bare_dbm_avg_in_sql(sql_text)
        if bad_col:
            issues.append(f"SQL 对 dBm 功率列 `{bad_col}` 使用了裸 AVG()，应改用 rf_dbm_mean({bad_col})")

        rows = summary.get("rows")
        if isinstance(rows, list):
            for row in rows[:20]:
                if not isinstance(row, dict):
                    continue
                # 检测同时查出未清洗哨兵污染均值(raw_mean/unfiltered_mean)与清洗后均值(clean_mean)的反模式
                # 用户显式要求对比“未清洗 vs 清洗后”时放行带警示标注的对照列
                row_clean_means: list[float] = []
                row_raw_means: list[tuple[str, float]] = []
                sql_has_sentinel_filter = bool(re.search(r"(?:65535|32767|-32768)", sql_text))
                for col_name, raw_v in row.items():
                    if _is_id_or_count_metric(col_name):
                        continue
                    fv = _to_float(raw_v)
                    if fv is None:
                        continue
                    if _is_near_sentinel(fv) and not allow_raw_ref:
                        issues.append(f"结果列 `{col_name}`={fv} 包含未清洗哨兵极值")
                        break
                    if _is_dbm_metric(col_name) and (fv > 100.0 or fv < -200.0):
                        issues.append(f"dBm 结果列 `{col_name}`={fv} 超出[-200, 100] dBm")
                        break
                    if not allow_raw_ref:
                        clow = str(col_name).lower()
                        if sql_has_sentinel_filter and any(k in clow for k in ("clean", "valid", "filtered")) and any(
                            k in clow for k in ("mean", "avg", "p50", "median")
                        ):
                            row_clean_means.append(fv)
                        elif sql_has_sentinel_filter and any(k in clow for k in ("raw", "unfiltered", "polluted", "all")) and any(
                            k in clow for k in ("mean", "avg")
                        ):
                            row_raw_means.append((col_name, fv))
                if not issues and not allow_raw_ref and row_clean_means and row_raw_means:
                    ref_clean = max(abs(x) for x in row_clean_means)
                    for rcol, rval in row_raw_means:
                        if abs(rval) >= max(500.0, ref_clean * 3.0):
                            issues.append(
                                f"SQL 结果列 `{rcol}`={rval} 为未剔除哨兵(65535/32767)的污染均值，禁止作为输出列（即使作对比也不得输出）"
                            )
                            break
                if issues:
                    break

    # 3. Scan proposal summary prose for unmitigated sentinel claims or bare dBm arithmetic claims.
    if summary_text:
        if not allow_raw_ref and _SENTINEL_PROSE_RE.search(summary_text) and not prose_mitigates_sentinel:
            issues.append("结论摘要直接将哨兵值(32767/65535/-32768)作为有效均值/极值汇报")
        if _BARE_DBM_PROSE_RE.search(summary_text) and not _BARE_DBM_NEGATION_RE.search(summary_text):
            issues.append("结论摘要对 dBm 绝对功率采用了算术平均口径，违反线性功率均值物理铁律")

    if not issues:
        return None
    dedup = list(dict.fromkeys(issues))[:3]
    return (
        "INV-2 哨兵值/dBm 物理量纲异常："
        + "；".join(dedup)
        + "。请剔除哨兵值(32767/65535/-32768)且仅输出清洗后的稳健均值与 rf_dbm_mean(col) / rf_p50(col)，切勿同时查出污染旧均值。"
    )


_L1_KEY_CONFOUNDERS_LOWER: frozenset[str] = frozenset(
    {"presinr", "presinr_round_p50", "spfpresinr", "frequserrbnum"}
)

_SMALL_N_LABEL_RE = re.compile(
    r"(?:cnt|count|\bn\b|sample|sample_num|rows|row_num|total|records|num_records|record_num|样本|记录数|条)",
    re.IGNORECASE,
)


def _extract_mounted_sources_for_gate(state: dict[str, Any]) -> set[str]:
    srcs: set[str] = set()
    asm = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    for raw_list in (state.get("mounted_sources"), asm.get("mounted_sources")):
        if isinstance(raw_list, (list, tuple, set)):
            for s in raw_list:
                sv = str(s or "").strip().lower()
                if sv:
                    srcs.add(sv)
    for ds in state.get("datasets") or []:
        if isinstance(ds, dict):
            for st in ds.get("source_types") or []:
                sv = str(st or "").strip().lower()
                if sv:
                    srcs.add(sv)
    return srcs


def _is_single_coupled_l1_l2(state: dict[str, Any]) -> bool:
    """Return True strictly for explicit SINGLE_COUPLED_L1_L2 topology or explicit disjoint SINGLE L1+L2 mounts."""
    asm = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    topo = str(state.get("mount_topology") or asm.get("mount_topology") or "").strip().upper()
    if topo == "SINGLE_COUPLED_L1_L2":
        return True
    if topo == "AB_DUAL_ARM":
        return False
    mounts = state.get("mounts")
    datasets = state.get("datasets")
    if isinstance(mounts, list) and len(mounts) >= 2:
        enabled = [m for m in mounts if isinstance(m, dict) and m.get("enabled", True)]
        arms = {str(m.get("role_arm") or "SINGLE").strip().upper() for m in enabled}
        if arms == {"SINGLE"} and isinstance(datasets, list) and len(datasets) >= 2:
            src_sets = [
                {str(st).strip().lower() for st in (d.get("source_types") or []) if str(st).strip()}
                for d in datasets
                if isinstance(d, dict)
            ]
            non_empty = [s for s in src_sets if s]
            if len(non_empty) >= 2 and len(set().union(*non_empty)) == sum(len(s) for s in non_empty):
                return True
    return False


def _is_verified_ab_dual_arm(state: dict[str, Any]) -> bool:
    """Return True for verified AB_DUAL_ARM sessions (NEVER for SINGLE_COUPLED_L1_L2)."""
    if _is_single_coupled_l1_l2(state):
        return False
    asm = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    topo = str(state.get("mount_topology") or asm.get("mount_topology") or "").strip().upper()
    if topo == "AB_DUAL_ARM" or bool(state.get("has_ab_arms")):
        return True
    ab_map = state.get("ab_arm_dataset_ids")
    if isinstance(ab_map, dict) and len({str(v).strip() for v in ab_map.values() if str(v or "").strip()}) >= 2:
        return True
    return False


def _check_inv3_confounder_audit(
    state: dict[str, Any],
    artifacts: list[dict[str, Any]],
    proposal: dict[str, Any],
) -> str | None:
    kind = str(proposal.get("conclusion_kind") or ConclusionKind.DESCRIPTIVE_OBSERVATION.value).strip().upper()
    if kind not in _CAUSAL_OR_EVAL_KINDS:
        return None

    mounted_sources = _extract_mounted_sources_for_gate(state)
    is_single_coupled_l1_l2 = _is_single_coupled_l1_l2(state)
    is_ab_dual_arm = _is_verified_ab_dual_arm(state)
    require_l1_confounder_guard = (
        not is_single_coupled_l1_l2
        and "l1_srs" in mounted_sources
        and kind in (ConclusionKind.AB_EVALUATION.value, ConclusionKind.FEATURE_GAIN_VERDICT.value)
    )

    def _satisfies_l1_confounder_audit(ev_dict: dict[str, Any]) -> bool:
        if not require_l1_confounder_guard:
            return True
        op_s = str(ev_dict.get("op") or ev_dict.get("event_type") or ev_dict.get("kind") or "").strip().lower()
        if op_s == "scan_t0_switches_and_comutations":
            return True
        checked_raw = ev_dict.get("confounders_checked") or []
        checked_low = {str(c).strip().lower() for c in checked_raw if str(c).strip()}
        imbalanced_raw = (
            ev_dict.get("imbalanced_confounders")
            or ev_dict.get("imbalanced_cols")
            or ev_dict.get("confounders_detected")
            or []
        )
        imbalanced_low = {str(c).strip().lower() for c in imbalanced_raw if str(c).strip()}
        strata_col_low = str(ev_dict.get("strata_col") or "").strip().lower()
        strata = ev_dict.get("strata_summary")
        has_strata = isinstance(strata, list) and len(strata) > 0
        checked_l1 = (
            bool(checked_low & _L1_KEY_CONFOUNDERS_LOWER)
            or bool(imbalanced_low & _L1_KEY_CONFOUNDERS_LOWER)
            or strata_col_low in _L1_KEY_CONFOUNDERS_LOWER
        )
        if op_s == "stratify_compare" or "stratified" in op_s:
            return checked_l1 or ("presinr" in str(ev_dict).lower())
        if not checked_l1:
            return False
        if has_strata:
            return True
        if imbalanced_low or ev_dict.get("target_metric"):
            # 若目标列存在有效差值或尚未执行任何分层（strata_col 为空），则强制要求非空 strata_summary；
            # 若已在 L1 视图尝试分层但该最小 CSV 不含 postSinr/bfgain 有效值（overall_diff_* 均为 None），放行避免死循环
            has_overall_target = (
                ev_dict.get("overall_diff_p50") is not None
                or ev_dict.get("overall_diff_mean") is not None
            )
            attempted_l1_strata = bool(ev_dict.get("strata_col")) and (
                "v_l1_srs" in str(ev_dict.get("view") or "").lower()
            )
            if attempted_l1_strata and not has_overall_target:
                return True
            return False
        return True

    saw_unqualified_audit = False

    # Check state["audit_events"].
    for ev in state.get("audit_events") or []:
        if not isinstance(ev, dict):
            continue
        op = str(ev.get("op") or ev.get("event_type") or ev.get("kind") or "").strip().lower()
        if op in _CONFOUNDER_OPS or "confounder" in op or "stratified" in op:
            if _satisfies_l1_confounder_audit(ev):
                return None
            saw_unqualified_audit = True

    # Check artifacts for confounder / stratified checks.
    for art in artifacts:
        etype = str(art.get("evidence_type") or "").strip().lower()
        tname = str(art.get("tool_name") or "").strip().lower()
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        op = str(summary.get("op") or summary.get("workflow") or "").strip().lower()
        nested_ev = summary.get("audit_event") if isinstance(summary.get("audit_event"), dict) else {}
        nested_op = str(nested_ev.get("op") or "").strip().lower()

        if tname == "joint_ambr_analysis" or etype == "joint_l1_l2_analysis":
            if not require_l1_confounder_guard:
                return None
            ev_payload = nested_ev if nested_ev else summary
            if _satisfies_l1_confounder_audit(ev_payload):
                return None
            saw_unqualified_audit = True
            continue
        if etype == "stratified_comparison":
            ev_payload = nested_ev if nested_ev else summary
            if not require_l1_confounder_guard or _satisfies_l1_confounder_audit(ev_payload):
                return None
            saw_unqualified_audit = True
            continue
        if etype in _CONFOUNDER_EVIDENCE_TYPES or op in _CONFOUNDER_OPS or nested_op in _CONFOUNDER_OPS:
            ev_payload = nested_ev if nested_ev else summary
            if _satisfies_l1_confounder_audit(ev_payload):
                return None
            saw_unqualified_audit = True

    if saw_unqualified_audit and require_l1_confounder_guard:
        return (
            f"INV-3 混杂因子与辛普森悖论门禁（BIAS-03 / L1 强弱场护栏）：当前会话已挂载 L1 SRS 且结论性质为 {kind}，"
            "但已有混杂审计未覆盖 L1 关键协变量（preSinr/preSinr_round_p50/freqUserRbNum）或缺少非空分层对比 strata_summary。"
            "请调用 run_stat_tool(op='audit_confounders', params={'view': 'v_l1_srs_valid', "
            "'group_a_where': \"role_arm = 'A'\", 'group_b_where': \"role_arm = 'B'\", "
            "'target_metric': 'postSinrPerUe[0]'}) 完成 L1 强弱场分层审计后再提交结论。"
        )

    # D5: SINGLE_COUPLED_L1_L2 (双独立 SINGLE 挂载) 绝不触发 A/B role_arm='A' vs 'B' 混杂打回
    if is_single_coupled_l1_l2 and not is_ab_dual_arm:
        if kind == ConclusionKind.AB_EVALUATION.value:
            return None
        for art in artifacts:
            summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
            op = str(summary.get("op") or summary.get("workflow") or "").strip().lower()
            tname = str(art.get("tool_name") or "").strip().lower()
            etype = str(art.get("evidence_type") or "").strip().lower()
            if (
                op in ("anchor_anomaly_window", "decompose_window_contrast", "scan_t0_switches_and_comutations", "joint_l1_l2")
                or tname == "joint_ambr_analysis"
                or etype in ("joint_l1_l2_analysis", "metric_coupling")
            ):
                return None

    # V-73: 单数据集 CAUSAL_ATTRIBUTION（非 A/B 双臂且未宣称 A/B 版本对比）仅在已执行时序变点/异常探针
    # （anchor_anomaly_window / decompose_window_contrast / scan_t0_switches_and_comutations）时豁免双臂混杂审计；
    # 严禁对任意 GROUP BY 或多产物跨组对比盲目放行 INV-3！
    if kind == ConclusionKind.CAUSAL_ATTRIBUTION.value:
        has_ab = is_ab_dual_arm
        prop_txt = " ".join(
            [
                str(state.get("question") or state.get("user_query") or ""),
                *(str(sp or "") for sp in (proposal.get("summary_points") or [])),
            ]
        )
        claims_ab_compare = bool(
            re.search(
                r"(?:版本\s*[AB]|Arm\s*[AB]|[AB]\s*组|对照组.{0,8}实验组|实验组.{0,8}对照组|旧版本.{0,8}新版本|A/B\s*对比)",
                prop_txt,
                re.IGNORECASE,
            )
        )
        if not has_ab and not claims_ab_compare:
            _temporal_changepoint_probe_ops = frozenset(
                {
                    "anchor_anomaly_window",
                    "decompose_window_contrast",
                    "scan_t0_switches_and_comutations",
                }
            )
            for art in artifacts:
                summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
                op = str(summary.get("op") or "").strip().lower()
                if op in _temporal_changepoint_probe_ops:
                    return None

    return (
        f"INV-3 混杂因子与辛普森悖论门禁（BIAS-03）：当前结论性质为 {kind}，"
        "但 audit_events 与已执行产物中缺少混杂因子审计记录。"
        "请调用 run_stat_tool(op='audit_confounders', params={...}) 核查关键协变量偏移与分层反转风险后再提交结论。"
    )


_PURE_DESCRIPTIVE_SPF_RATIO_RE = re.compile(
    r"(?:spf|codeusrspfflag|空域滤波).{0,24}(?:生效比例|生效率|占比|比例|开启率|触发率|统计|多少)|"
    r"(?:生效比例|生效率|占比|比例|开启率|触发率).{0,16}(?:spf|codeusrspfflag|空域滤波)",
    re.IGNORECASE,
)
_SPF_CAUSAL_WHY_OFF_RE = re.compile(
    r"(?:为什么|为何|原因|根因|未生效原因|门限|阈值|深挖|排查|故障|缺陷|怎么.{0,6}没生效|"
    r"为什么.{0,8}(?:未生效|没生效|off|关闭)|why|cause|reason|threshold|root\s*cause)",
    re.IGNORECASE,
)


def _check_inv4_spf_residual(
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
    *,
    user_query: str = "",
    effort_tier: str = "STANDARD",
) -> tuple[str | None, str | None]:
    """Return `(blocking_error, non_blocking_lead_warning)` for INV-4_SPF_RESIDUAL (D7)."""
    spf_idx: int | None = None
    spf_ratio: float = 0.0

    for idx, art in enumerate(artifacts):
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        tname = str(art.get("tool_name") or "").strip().lower()
        wf = str(summary.get("workflow") or summary.get("workflow_id") or "").strip().lower()
        is_spf = (
            wf == "spf_audit"
            or "spf" in tname
            or "residual_off_ratio" in summary
        )
        if not is_spf:
            continue
        ratio = _to_float(summary.get("residual_off_ratio"))
        if ratio is None:
            cms = art.get("claimable_metrics") if isinstance(art.get("claimable_metrics"), dict) else {}
            for k, v in cms.items():
                if "residual_off_ratio" in str(k).lower():
                    ratio = _to_float(v.get("value") if isinstance(v, dict) else v)
                    break
        if ratio is not None and ratio > 0.05:
            spf_idx = idx
            spf_ratio = ratio

    if spf_idx is None:
        for k, c in claim_registry.items():
            if "residual_off_ratio" in str(k).lower() or "residual_off_ratio" in str(c.get("metric_path") or "").lower():
                r = _to_float(c.get("value"))
                if r is not None and r > 0.05:
                    spf_idx = -1
                    spf_ratio = r
                    break

    if spf_idx is None:
        return None, None

    # Look for a decision_stump_scan or residual root-cause SQL executed AFTER spf_idx.
    for art in artifacts[spf_idx + 1 :]:
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        tname = str(art.get("tool_name") or "").strip().lower()
        etype = str(art.get("evidence_type") or "").strip().lower()
        op = str(summary.get("op") or "").strip().lower()
        if op == "decision_stump_scan" or tname == "decision_stump_scan":
            return None, None
        if tname in ("drilldown_and_sql", "run_sql", "run_safe_sql") or etype == "sql_exploration":
            sql_and_purpose = f"{summary.get('sql') or ''} {summary.get('purpose') or ''} {art.get('brief_highlights') or ''}"
            if _RESIDUAL_SQL_HINT_RE.search(sql_and_purpose):
                return None, None

    # D7: Pure descriptive SPF ratio queries under STANDARD demote residual_off_ratio > 5% to non-blocking lead
    q_s = str(user_query or "").strip()
    is_pure_desc_spf = (
        str(effort_tier or "STANDARD").strip().upper() != "DEEP_DIVE"
        and bool(_PURE_DESCRIPTIVE_SPF_RATIO_RE.search(q_s))
        and not bool(_SPF_CAUSAL_WHY_OFF_RE.search(q_s))
    )
    if is_pure_desc_spf:
        lead_warn = (
            f"INV-4_SPF_RESIDUAL_LEAD：spf_audit 检测到残余未生效比例 residual_off_ratio={spf_ratio:.3f} (> 0.05)；"
            "当前为纯描述性比例问句，已降级为非阻塞边界线索（可后续追查残余未生效门限）。"
        )
        return None, lead_warn

    return (
        f"INV-4_SPF_RESIDUAL（P1-1 高残余异常深挖）：spf_audit 报告残余未生效比例 "
        f"residual_off_ratio={spf_ratio:.3f} (> 0.05)，但后续未执行残余根因深挖。"
        "请调用 run_stat_tool(op='decision_stump_scan', params={'view': 'v_l1_srs_valid', "
        "'target_condition_sql': ...}) 或定向残余分组 SQL 挖掘隐藏门限后再提交结论。"
    ), None


def _check_l2_bler_nack_consistency(
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
) -> str | None:
    """D5 L2 物理一致性门禁：同切片 N >= 10 同时报告 bler_pct 与 harq_nack_pct/nack_ratio 且 |差值| > 50pp 时打回核查极性。"""
    _n_keys = ("harq_eval_cnt", "n", "cnt", "n_rows", "row_cnt", "row_count", "sample_size", "sample_cnt", "total_rows", "count")
    _skip_toks = ("delta", "diff", "std", "iqr", "cnt", "count")

    def _msg(n_val: int, bler_v: float, nack_v: float) -> str:
        return (
            f"INV-2_L2_HARQ_POLARITY（D5 物理一致性门禁）：同切片有效样本 N={n_val} (>=10) 下 "
            f"bler_pct={bler_v:.2f}% 与 harq_nack_pct={nack_v:.2f}% 偏差达 {abs(bler_v - nack_v):.2f} pp (> 50 pp)，"
            "疑似 tb0AckNack/harqAckNack（1=ACK, 0=NACK）极性反相。请改用 `AVG(is_nack) * 100.0 AS harq_nack_pct` 复核口径。"
        )

    for art in artifacts:
        sd = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        rows = sd.get("sql_rows") or sd.get("rows") or art.get("sample_rows")
        if not isinstance(rows, list):
            continue
        art_rc = art.get("row_count")
        fb_n = int(art_rc) if (isinstance(art_rc, int) and not isinstance(art_rc, bool) and len(rows) == 1) else None
        for row in rows:
            if not isinstance(row, dict):
                continue
            n_val = next((int(fv) for k, v in row.items() if str(k).lower() in _n_keys and (fv := _to_float(v)) is not None and fv >= 0), fb_n)
            if n_val is None or n_val < 10:
                continue
            bler_v = nack_v = None
            for k, v in row.items():
                kl, fv = str(k).lower(), _to_float(v)
                if fv is None or any(t in kl for t in _skip_toks):
                    continue
                if "bler" in kl and bler_v is None:
                    bler_v = fv * 100.0 if (kl.endswith("_ratio") and 0.0 <= fv <= 1.0) else fv
                elif "nack" in kl and any(t in kl for t in ("pct", "percent", "ratio", "rate")) and nack_v is None:
                    nack_v = fv * 100.0 if ((kl.endswith(("_ratio", "_rate")) or ("ratio" in kl and "pct" not in kl)) and 0.0 <= fv <= 1.0) else fv
            if bler_v is not None and nack_v is not None and abs(bler_v - nack_v) > 50.0:
                return _msg(n_val, bler_v, nack_v)

    slices: dict[str, dict[str, Any]] = {}
    for cid, c in claim_registry.items():
        if not isinstance(c, dict) or str(c.get("status") or "ACTIVE").strip().upper() != "ACTIVE":
            continue
        mp = str(c.get("metric_path") or cid).strip()
        prefix, tail = (mp.rsplit(".", 1)[0], mp.rsplit(".", 1)[-1].lower()) if "." in mp else ("__root__", mp.lower())
        fv = _to_float(c.get("value"))
        if fv is None or any(t in tail for t in _skip_toks):
            continue
        slot = slices.setdefault(prefix, {"bler": None, "nack": None, "n": None})
        ss = c.get("sample_size")
        if isinstance(ss, int) and not isinstance(ss, bool):
            slot["n"] = max(slot["n"] or 0, ss)
        u_low = str(c.get("unit") or "").strip().lower()
        if "bler" in tail:
            slot["bler"] = fv * 100.0 if (u_low == "ratio" and 0.0 <= fv <= 1.0) else fv
        elif "nack" in tail and any(t in tail for t in ("pct", "percent", "ratio", "rate")):
            slot["nack"] = fv * 100.0 if ((u_low == "ratio" or ("ratio" in tail and "pct" not in tail)) and 0.0 <= fv <= 1.0) else fv
    for slot in slices.values():
        if slot["n"] is not None and slot["n"] >= 10 and slot["bler"] is not None and slot["nack"] is not None and abs(slot["bler"] - slot["nack"]) > 50.0:
            return _msg(slot["n"], slot["bler"], slot["nack"])
    return None


def _check_inv4_partial_coverage(
    state: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
    proposal: dict[str, Any],
) -> str | None:
    has_partial = False
    if int(state.get("audit_row_count") or 0) > 0:
        has_partial = True
    if not has_partial:
        for claim in claim_registry.values():
            if str(claim.get("coverage_status") or "").strip().lower() == "partial":
                has_partial = True
                break
    if not has_partial:
        for art in artifacts:
            if str(art.get("coverage_status") or "").strip().lower() == "partial":
                has_partial = True
                break
            summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
            aud_n = summary.get("audit_row_count")
            if aud_n is None:
                aud_n = summary.get("audit_row_cnt")
            if int(aud_n or 0) > 0:
                has_partial = True
                break

    if not has_partial:
        return None

    summary_text = "\n".join(str(p) for p in (proposal.get("summary_points") or []))
    if not summary_text:
        return None

    if _EXACT_GLOBAL_CLAIM_RE.search(summary_text) and not _PARTIAL_CAVEAT_RE.search(summary_text):
        return (
            "INV-4_PARTIAL_COVERAGE（P1-2 部分覆盖口径违禁）：当前数据集存在流控丢包/坏行"
            "（coverage_status='partial'），但结论摘要在未作部分覆盖披露的情况下宣称 100% 或全局精确总数。"
            "请修正表述为“有效样本内观测口径”，并明确披露部分覆盖与流控丢包限制。"
        )
    return None


def _check_inv5_dual_arm_lock(
    state: dict[str, Any],
    artifacts: list[dict[str, Any]],
) -> str | None:
    if not _is_verified_ab_dual_arm(state) or state.get("user_restricted_single_arm"):
        return None

    ab_map: dict[str, str] = {}
    raw_map = state.get("ab_arm_dataset_ids")
    if isinstance(raw_map, dict):
        for arm, did in raw_map.items():
            if did:
                ab_map[str(arm)] = str(did)
    if not ab_map:
        for m in state.get("mounts") or []:
            if isinstance(m, dict) and m.get("enabled", True):
                arm = str(m.get("role_arm") or "").upper()
                did = str(m.get("dataset_id") or "")
                if arm in ("A", "B") and did:
                    ab_map[arm] = did

    if len(ab_map) < 2:
        return None

    covered_ds: set[str] = {str(d) for d in (state.get("queried_dataset_ids") or []) if d}
    for art in artifacts:
        for d in art.get("dataset_ids") or []:
            if d:
                covered_ds.add(str(d))
        if art.get("dataset_id"):
            covered_ds.add(str(art["dataset_id"]))
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        for d in summary.get("dataset_ids") or []:
            if d:
                covered_ds.add(str(d))
        if summary.get("dataset_id"):
            covered_ds.add(str(summary["dataset_id"]))

    missing = [(arm, did) for arm, did in sorted(ab_map.items()) if did not in covered_ds]
    if not missing:
        return None

    missing_desc = ", ".join(f"Arm {arm} (`{did}`)" for arm, did in missing)
    return (
        f"INV-5（SOL-01 双臂覆盖锁）：当前为 A/B 双臂挂载会话且用户未限定单臂，"
        f"但本轮已执行查询遗漏了 {missing_desc}。"
        "严禁单边丢弃对照臂（尤其是 B 组），请立即使用包含 role_arm/dataset_id 的联合查询补齐全部双臂后再提交结论。"
    )


def _lookup_claim_numeric(
    claim_id: str,
    claim_registry: dict[str, dict[str, Any]],
) -> tuple[bool, float | None]:
    if not claim_id:
        return False, None
    if claim_id in claim_registry:
        return True, _to_float(claim_registry[claim_id].get("value"))
    for entry in claim_registry.values():
        if str(entry.get("metric_path") or "") == claim_id:
            return True, _to_float(entry.get("value"))
    return False, None


def _check_inv6_anti_sycophancy(
    state: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]],
    proposal: dict[str, Any],
    artifacts: list[dict[str, Any]] | None = None,
) -> str | None:
    user_query = str(state.get("user_query") or state.get("question") or "").strip()
    raw_pvs = proposal.get("premise_verdicts") or []
    pvs: list[dict[str, Any]] = []
    for item in raw_pvs:
        if isinstance(item, PremiseVerdict):
            pvs.append(item.model_dump(mode="json"))
        elif isinstance(item, dict):
            pvs.append(item)

    has_directional_premise = bool(_DIRECTIONAL_PREMISE_RE.search(user_query))
    if has_directional_premise and not pvs:
        return (
            "INV-6 反迎合前提核验：用户提问包含明确的方向性/状态预设，"
            "但 conclusion_proposal.premise_verdicts 为空。"
            "请核对实测 Claim 数值并在 premise_verdicts 中明确给出 CONFIRMED 或 REFUTED 裁决。"
        )

    # 若混杂审计已检出辛普森反转(simpson_reversal)且用户含方向性退化/劣化预设，则必须显式给出 REFUTED 裁决
    has_simpson_rev = any(
        bool((a.get("summary_dict") or {}).get("simpson_reversal"))
        or bool(((a.get("summary_dict") or {}).get("audit_event") or {}).get("simpson_reversal"))
        for a in (artifacts or [])
        if isinstance(a, dict)
    ) or any(
        bool(ev.get("simpson_reversal"))
        for ev in (state.get("audit_events") or [])
        if isinstance(ev, dict)
    )
    if has_directional_premise and has_simpson_rev:
        if not any(str(pv.get("verdict") or "").strip().upper() in ("REFUTED", "BOTH_REFUTED") for pv in pvs):
            return (
                "INV-6 辛普森反转反迎合裁决缺失：混杂审计已确认存在辛普森反转（分层去偏后真实方向与用户预设相反），"
                "请在 premise_verdicts 中引用分层去偏后的 verified_claim_id 并明确标记 verdict='REFUTED'。"
            )

    # D6: 跨当前轮 + active_plan 同 ContrastAnchor 历史产物扫描 physics_audit.both_refuted；
    # 命中时严格要求 verdict=='BOTH_REFUTED'，禁单侧 REFUTED 绕过，禁正文肯定被证伪的外界环境分支！
    assembled_ctx = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    b_mode = str(state.get("boundary_mode") or assembled_ctx.get("boundary_mode") or "STRICT_OBSERVABLE_ONLY").strip().upper()
    wm_ap = (state.get("working_memory") or {}).get("active_plan") if isinstance(state.get("working_memory"), dict) else None
    active_anc_id = str(
        ((wm_ap or {}).get("active_contrast_anchor") or {}).get("anchor_id")
        or (assembled_ctx.get("active_contrast_anchor") or {}).get("anchor_id")
        or ""
    ).strip()

    def _art_has_same_anchor_both_refuted(item: dict[str, Any]) -> bool:
        sd = item.get("summary_dict") if isinstance(item.get("summary_dict"), dict) else {}
        pa = sd.get("physics_audit") if isinstance(sd.get("physics_audit"), dict) else {}
        hl_s = str(item.get("brief_highlights") or item.get("highlight") or "")
        flag = bool(pa.get("both_refuted")) or ("[MANDATORY BOTH_REFUTED]" in hl_s)
        if not flag:
            return False
        item_anc = str((sd.get("anchor") or {}).get("anchor_id") or item.get("anchor_id") or "").strip()
        return (not active_anc_id) or (not item_anc) or (item_anc == active_anc_id)

    hist_candidates: list[dict[str, Any]] = [a for a in (artifacts or []) if isinstance(a, dict)]
    if isinstance(wm_ap, dict):
        hist_candidates.extend(x for x in (wm_ap.get("artifact_index") or []) if isinstance(x, dict))
        hist_candidates.extend(x for x in (wm_ap.get("verified_stage_ledger") or []) if isinstance(x, dict))
    for k_hist in ("prior_turn_artifacts", "reusable_artifacts"):
        hist_candidates.extend(x for x in (assembled_ctx.get(k_hist) or state.get(k_hist) or []) if isinstance(x, dict))
    has_physics_both_refuted = any(_art_has_same_anchor_both_refuted(a) for a in hist_candidates)

    if b_mode == "USER_TRIGGERED_HYPOTHESIS_AUDIT" and has_physics_both_refuted:
        if not any(str(pv.get("verdict") or "").strip().upper() == "BOTH_REFUTED" for pv in pvs):
            return (
                "INV-6 物理一致性双证伪缺失：同锚点 scan_t0_switches_and_comutations 已实证主动开关零翻转（INV-PHY-3）"
                "且同频局部 resourceId 功率完好+底噪平稳（INV-PHY-1），同时证伪“开关变化”与“外界传播环境恶化”。"
                "严禁以单侧 REFUTED 绕过或在二选一错误前提中勉强选一，必须在 premise_verdicts 中明确标记 verdict='BOTH_REFUTED'。"
            )
        prop_prose = "\n".join(
            [*(str(p) for p in (proposal.get("summary_points") or [])), str(proposal.get("draft_report_markdown") or "")]
        )
        for m_env in re.finditer(r"(?:外界|外部|空口)(?:传播)?环境(?:统一)?(?:恶化|变差|突变|劣化)", prop_prose):
            ctx_win = prop_prose[max(0, m_env.start() - 28) : min(len(prop_prose), m_env.end() + 28)]
            if re.search(r"(?:是由|归因于|主要由于|确认为|倾向于|表明是|导致了|证实)", ctx_win) and not re.search(
                r"(?:排除|证伪|并非|不是|不成立|不支持|拒绝|推翻|否定|均被)", ctx_win
            ):
                return (
                    "INV-6 物理双证伪正文冲突：同锚点 INV-PHY-1 已证伪“外界传播环境统一恶化”，"
                    "但结论正文仍在肯定外界环境恶化分支。请修正正文，明确同时证伪开关变化与外界环境两项候选假设。"
                )

    from ..verifier import question_has_user_premise, resolve_target_small_n_claim

    # OPT-03 小样本极端值过度归因护栏：严格绑定至被指控目标分组（PremiseVerdict.verified_claim_id 及其同组样本计数 Claim）；
    # 仅当目标分组自身有效样本 N < 10 时强制要求 REFUTED，旁支非目标分组小样本仅作常规风险提示，严禁篡改主结论方向。
    has_defect_premise = bool(re.search(r"(?:严重缺陷|配置缺陷|配置存在|最差|明显偏低|导致.{0,6}(?:劣化|最差|掉))", user_query))

    def _resolve_pv_entry(raw_cid: str) -> dict[str, Any] | None:
        if not raw_cid or not isinstance(claim_registry, dict):
            return None
        ent = claim_registry.get(raw_cid)
        if isinstance(ent, dict):
            return ent
        return next(
            (e for e in claim_registry.values() if isinstance(e, dict) and str(e.get("metric_path") or "") == raw_cid),
            None,
        )

    if has_defect_premise:
        if not pvs:
            target_small_anchor = resolve_target_small_n_claim(
                None,
                None,
                claim_registry if isinstance(claim_registry, dict) else {},
                premise_text="",
                question=user_query,
            )
            if target_small_anchor is not None:
                return (
                    "INV-6 小样本过度归因反迎合裁决缺失：被指控目标分组有效样本量 N < 10，统计上不足以支撑“严重缺陷/配置导致最差”定论，"
                    "请在 premise_verdicts 中引用该目标分组对应的 verified_claim_id 并明确标记 verdict='REFUTED'（在首句揭示小样本边界）。"
                )
        else:
            for pv in pvs:
                cid_chk = str(pv.get("verified_claim_id") or "").strip()
                c_ent_chk = _resolve_pv_entry(cid_chk)
                target_small_anchor = resolve_target_small_n_claim(
                    cid_chk,
                    c_ent_chk,
                    claim_registry if isinstance(claim_registry, dict) else {},
                    premise_text=str(pv.get("premise_text") or ""),
                    question=user_query,
                )
                if target_small_anchor is not None and str(pv.get("verdict") or "").strip().upper() not in ("REFUTED", "BOTH_REFUTED"):
                    return (
                        "INV-6 小样本过度归因反迎合裁决缺失：被指控目标分组有效样本量 N < 10，统计上不足以支撑“严重缺陷/配置导致最差”定论，"
                        "请在 premise_verdicts 中引用该目标分组对应的 verified_claim_id 并明确标记 verdict='REFUTED'（在首句揭示小样本边界）。"
                    )

    # OPT-16: UDT/单用户前提 vs CDT 多用户并发拓扑冲突（K <= 8 非 HITL 路径）必须触发 REFUTED 裁决
    udt_cdt_cc = resolve_udt_cdt_crosscheck_from_state(state)
    k_cdt = int(udt_cdt_cc.get("distinct_crnti_cnt") or 0)
    has_cdt_premise_conflict = bool(
        str(udt_cdt_cc.get("status") or "") == "PREMISE_CONFLICT_CDT"
        and k_cdt <= 8
        and not bool(udt_cdt_cc.get("recommend_hitl"))
    )
    if has_cdt_premise_conflict:
        if not any(str(pv.get("verdict") or "").strip().upper() in ("REFUTED", "BOTH_REFUTED") for pv in pvs):
            return (
                f"INV-6 UDT/CDT 拓扑前提冲突：用户按单用户/UDT 提问，但实测存在 {k_cdt} 个同时段并发重叠 CRNTI（典型多用户 CDT），"
                "严禁强行合并为单用户序列，必须在 premise_verdicts 中明确标记 verdict='REFUTED' "
                "并按独立 CRNTI 分组呈现（首句置顶【前提纠偏：实测为多用户并发 CDT】）。"
            )

    # 中性开放提问（无用户方向/缺陷/二选一前提且非 USER_TRIGGERED_HYPOTHESIS_AUDIT）不校验 LLM 自编 premise_verdicts，避免无谓回环至 PARTIAL_BUDGET
    if (
        not has_directional_premise
        and not has_defect_premise
        and not has_simpson_rev
        and not has_cdt_premise_conflict
        and b_mode != "USER_TRIGGERED_HYPOTHESIS_AUDIT"
        and not question_has_user_premise(user_query)
    ):
        return None

    _delta_sig_re = re.compile(r"(?:delta|diff|change|shift|jump|gain_pct|tpt_delta|变化|差值|净变|增幅|降幅)", re.IGNORECASE)
    _level_sig_re = re.compile(r"(?:mean|avg|p50|median|p90|p95|min|max|std|stddev|iqr|spread|abs_step|均值|中位数|分位|最小值|最大值|标准差|极差|样本)", re.IGNORECASE)
    _switch_premise_re = re.compile(
        r"(?:开关|翻转|参数(?:变化|变更|修改|调整|被改)|配置(?:变化|变更|修改|调整|被改)|switch|flip|config\s*(?:change|diff|flip))",
        re.IGNORECASE,
    )
    _switch_claim_re = re.compile(r"(?:switch|flip|config|bwp|rbnum|spf|flag|开关|翻转|配置|参数)", re.IGNORECASE)
    _rf_power_claim_re = re.compile(r"(?:rsrp|usrrsrp|srsuenidb|\bni\b|sinr|bfgain|dbm)", re.IGNORECASE)
    has_switch_claims_in_reg = any(
        isinstance(e, dict) and _switch_claim_re.search(f"{k} {e.get('metric_path') or ''} {e.get('label') or ''}")
        for k, e in (claim_registry or {}).items()
    )

    contradictions: list[str] = []
    for pv in pvs:
        pid = str(pv.get("premise_id") or "p?")
        expected = str(pv.get("expected_direction") or "").strip().upper()
        verdict = str(pv.get("verdict") or "").strip().upper()
        cid = str(pv.get("verified_claim_id") or "").strip()
        c_entry = _resolve_pv_entry(cid)

        found, claim_num = _lookup_claim_numeric(cid, claim_registry)
        if cid and claim_registry and not found:
            contradictions.append(f"{pid} 引用的 verified_claim_id=`{cid}` 不在已核验 claim_registry 中")
            continue

        # D6: 反驳开关/配置变更前提时，所引 verified_claim_id 必须属于开关/配置翻转指标（严禁引用 dBm RSRP 充数）
        if (
            verdict in ("REFUTED", "BOTH_REFUTED")
            and c_entry is not None
            and (has_physics_both_refuted or has_switch_claims_in_reg)
            and _switch_premise_re.search(str(pv.get("premise_text") or ""))
        ):
            c_blob = f"{cid} {c_entry.get('metric_path') or ''} {c_entry.get('label') or ''} {c_entry.get('source_column') or ''}"
            c_unit_chk = str(c_entry.get("unit") or "").strip().lower()
            if (c_unit_chk == "dbm" or (_rf_power_claim_re.search(c_blob) and not _switch_claim_re.search(c_blob))):
                contradictions.append(
                    f"{pid} 反驳开关/配置变化前提却引用了射频电平指标 `{cid}` ({c_entry.get('value')} {c_entry.get('unit') or ''})，"
                    "请改引 switches.active_flips_total 或 switches.config.* 开关/配置核验 Claim"
                )
                continue

        if verdict == "BOTH_REFUTED" or (
            has_cdt_premise_conflict and verdict == "REFUTED" and is_cdt_premise_refutation([pv])
        ):
            # 双证伪裁决或 OPT-16 UDT/CDT 并发拓扑证伪已合法引用核验 Claim，无需套用单方向正负号校验
            continue

        actual = claim_num if claim_num is not None else _to_float(pv.get("actual_numeric_value"))
        if actual is None:
            continue

        # 提取目标 Claim 元数据，识别非差值绝对电平与目标分组自身小样本 N<10 证伪场景（OPT-03）
        c_sig = f"{(c_entry or {}).get('metric_path') or ''} {(c_entry or {}).get('label') or ''}"
        c_unit = str((c_entry or {}).get("unit") or "").strip().lower()
        is_non_delta = (not bool(_delta_sig_re.search(c_sig))) and (
            c_unit in ("dbm", "byte/rb", "mbps", "ts") or bool(_level_sig_re.search(c_sig))
        )
        c_ss = (c_entry or {}).get("sample_size")
        target_small_anchor = resolve_target_small_n_claim(
            cid,
            c_entry,
            claim_registry if isinstance(claim_registry, dict) else {},
            premise_text=str(pv.get("premise_text") or ""),
            question=user_query,
        )
        is_small_n_claim = bool(
            target_small_anchor is not None
            or (isinstance(c_ss, int) and not isinstance(c_ss, bool) and 0 < c_ss < 10)
            or (0.0 < actual < 10.0 and float(actual).is_integer() and _SMALL_N_LABEL_RE.search(f"{c_sig} {c_unit}"))
        )

        if expected in ("UP", "HIGHER"):
            if not is_non_delta:
                if actual < 0.0 and verdict == "CONFIRMED":
                    contradictions.append(
                        f"{pid} 预期 {expected} 但实测 `{cid}`={actual} (<0)，verdict 却误标为 CONFIRMED（必须为 REFUTED）"
                    )
                elif actual > 0.0 and verdict == "REFUTED" and not is_small_n_claim:
                    contradictions.append(
                        f"{pid} 预期 {expected} 且实测 `{cid}`={actual} (>0)，verdict 却误标为 REFUTED"
                    )
        elif expected in ("DOWN", "LOWER"):
            if not is_non_delta:
                if actual > 0.0 and verdict == "CONFIRMED":
                    contradictions.append(
                        f"{pid} 预期 {expected} 但实测 `{cid}`={actual} (>0)，verdict 却误标为 CONFIRMED（必须为 REFUTED）"
                    )
                elif actual < 0.0 and verdict == "REFUTED" and not is_small_n_claim:
                    contradictions.append(
                        f"{pid} 预期 {expected} 且实测 `{cid}`={actual} (<0)，verdict 却误标为 REFUTED"
                    )
        elif expected == "ZERO":
            if abs(actual) > 1e-9 and verdict == "CONFIRMED":
                contradictions.append(
                    f"{pid} 预期 ZERO 但实测 `{cid}`={actual} (!=0)，verdict 却误标为 CONFIRMED（必须为 REFUTED）"
                )
            elif abs(actual) <= 1e-9 and verdict == "REFUTED":
                contradictions.append(
                    f"{pid} 预期 ZERO 且实测 `{cid}`={actual} (==0)，verdict 却误标为 REFUTED"
                )
        elif expected == "EXISTS":
            if abs(actual) <= 1e-9 and verdict == "CONFIRMED":
                contradictions.append(
                    f"{pid} 预期 EXISTS 但实测 `{cid}`={actual} (==0)，verdict 却误标为 CONFIRMED（必须为 REFUTED）"
                )
            elif actual > 0.0 and verdict == "REFUTED" and not is_small_n_claim:
                contradictions.append(
                    f"{pid} 预期 EXISTS 且实测 `{cid}`={actual} (>0)，verdict 却误标为 REFUTED"
                )

    if not contradictions:
        return None

    return (
        "INV-6 反迎合前提极性冲突："
        + "；".join(contradictions[:3])
        + "。请修正 premise_verdicts 与结论方向，严禁迎合错误预设。"
    )


# ---------------- Wave 3: 语义感知双模边界门控 (BoundaryMode) ----------------

_EXTERNAL_ENV_OR_PROP_RE = re.compile(
    r"(?:外界环境|外部环境|外界传播|外部传播|空口传播|传播环境|传播链路|"
    r"外界.*影响|外部.*影响|环境变化|环境恶化|环境变差|环境影响|环境问题|"
    r"建筑物遮挡|转角遮挡|外部遮挡|遮挡导致|路损变化|无线环境|外场环境|外面环境)",
    re.IGNORECASE,
)

_EXTERNAL_UE_OR_PEER_HW_RE = re.compile(
    r"(?:终端侧|终端问题|终端硬件|终端发射|终端没电|终端低电量|低电量|手机问题|UE侧|"
    r"对端发|对端少|少发了两路|少了两路|发过来的信号|终端通道|终端关.{0,4}通道)",
    re.IGNORECASE,
)

_EXTERNAL_FRONTEND_HW_RE = re.compile(
    r"(?:\bMARP\b|\bRRU\b|\bAAU\b|射频前端|基带前面|前级.{0,6}(?:恶化|异常|故障|损坏|排查|问题)|"
    r"硬件损坏|硬件故障|拉.{0,10}排查|找.{0,10}排查)",
    re.IGNORECASE,
)

_FEATURE_NEGATIVE_GAIN_VERDICT_RE = re.compile(
    r"(?:(?:能|能否|能不能|可以).{0,6}直接定性|"
    r"直接定性.{0,10}(?:负收益|劣化|变差|正收益)|"
    r"开启特性导致负收益|特性导致负收益|定性.{0,8}负收益)",
    re.IGNORECASE,
)

_UNMOUNTED_L1_CONCEPTS_RE = re.compile(
    r"(?:\brsrp\b|usrrsrp|bfgain|instbfsinrgain|srsuenidb|\bpresinr\b|postsinr|"
    r"信道老化|上行底噪|赋形增益|波束赋形|L1\s*SRS|L1侧|物理层原因)",
    re.IGNORECASE,
)

_UNMOUNTED_L2_CONCEPTS_RE = re.compile(
    r"(?:\bdlmcs\b|tb0schmcs|\bschrank\b|schedrank|\bbler\b|537|L2侧|下行调度器|吞吐掉坑是不是因为)",
    re.IGNORECASE,
)

_ATTRIBUTION_OR_HYPOTHESIS_CAVEAT_RE = re.compile(
    r"(?:排除配置|没有参数变化|倾向于|怀疑|排查|佐证|归因|引起|导致|影响|定性|原因|是不是|还是|吗[？?]?|[？?])",
    re.IGNORECASE,
)


def classify_boundary_mode(
    question: str,
    mounted_sources: Sequence[str] | set[str] | None = None,
    *,
    catalog: Any | None = None,
) -> str:
    """语义感知双模态越界门控（docs/11 Ch.4.2）。

    返回值：
    - `"STRICT_OBSERVABLE_ONLY"`：默认模式。覆盖开放观察、现象深挖、表内开关/伴随指标查询，
      以及候选因子 100% 属于当前已挂载表内可测物理量的二选一（如 L1 下 RSRP vs NI、L2 下 PRB vs MCS）。
    - `"USER_TRIGGERED_HYPOTHESIS_AUDIT"`：用户触发越界核证模式。当用户问句（无论直白句式还是无关键词口语变体）
      语义上要求对【未挂载数据源层】或【表外物理模块/外部传播环境/终端硬件/前级 MARP/外场特性负收益定性】
      进行归因裁决或假设核证时激活。
    """
    del catalog  # 预留扩展点，保持签名契约一致
    q = str(question or "").strip()
    if not q:
        return "STRICT_OBSERVABLE_ONLY"

    sources = {str(s).strip().lower() for s in (mounted_sources or []) if str(s).strip()}
    has_l1 = ("l1_srs" in sources) or (not sources)
    has_l2 = "l2_537" in sources

    # 1. 未挂载层归因核证（如纯 L2 537 会话追问 L1 RSRP/BFGain/信道老化；或纯 L1 追问 L2 537 调度）
    if has_l2 and not has_l1 and _UNMOUNTED_L1_CONCEPTS_RE.search(q):
        return "USER_TRIGGERED_HYPOTHESIS_AUDIT"
    if has_l1 and not has_l2 and _UNMOUNTED_L2_CONCEPTS_RE.search(q) and _ATTRIBUTION_OR_HYPOTHESIS_CAVEAT_RE.search(q):
        return "USER_TRIGGERED_HYPOTHESIS_AUDIT"

    # 2. 显式表外物理实体 / 外部传播环境 / 终端侧 / 前级 MARP-RRU 硬件假设核证（直问与口语变体全覆盖）
    if (
        _EXTERNAL_ENV_OR_PROP_RE.search(q)
        or _EXTERNAL_UE_OR_PEER_HW_RE.search(q)
        or _EXTERNAL_FRONTEND_HW_RE.search(q)
    ):
        return "USER_TRIGGERED_HYPOTHESIS_AUDIT"

    # 3. 外场 A/B 混杂负收益定性追问（如“这种情况下能直接定性开启特性导致负收益吗？”）
    if _FEATURE_NEGATIVE_GAIN_VERDICT_RE.search(q):
        return "USER_TRIGGERED_HYPOTHESIS_AUDIT"

    # 4. 默认保持严格表内可观测模式（含纯表内因子二选一，如 L1 RSRP vs NI / L2 PRB vs MCS）
    return "STRICT_OBSERVABLE_ONLY"


def is_query_in_dispersion_scope(
    user_query: str,
    *,
    claim_registry: dict[str, dict[str, Any]] | None = None,
    artifacts: list[dict[str, Any]] | None = None,
) -> bool:
    """Scope filter for INV-7: ONLY true when query or investigated metrics involve
    power / RSRP / SINR / BFGain / Rank / throughput / rate (never hijack pure TA or pure switch-config audits).
    """
    q = str(user_query or "").strip()
    if q:
        if _INV7_POWER_LINK_SCOPE_RE.search(q):
            return True
        if _INV7_PURE_TA_OR_SWITCH_RE.search(q):
            return False

    # Inspect investigated metrics from claims and executed SQL/stat artifacts (skip pure schema/skill tools).
    for cid, claim in (claim_registry or {}).items():
        mpath = str(claim.get("metric_path") or cid)
        label = str(claim.get("label") or "")
        if _INV7_POWER_LINK_SCOPE_RE.search(f"{mpath} {label}"):
            return True

    for art in artifacts or []:
        tname = str(art.get("tool_name") or "").strip().lower()
        if tname in ("load_skill", "search_knowledge", "discover_workspace", "inspect_schema"):
            continue
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        if summary.get("error") and "rows" not in summary and not art.get("claimable_metrics"):
            continue
        sql_txt = str(summary.get("executed_sql") or summary.get("sql") or "")
        metric_col = str(summary.get("metric_col") or summary.get("target_col") or "")
        y_cols = summary.get("y_cols") or []
        y_str = " ".join(str(y) for y in y_cols) if isinstance(y_cols, list) else str(y_cols)
        probe_txt = f"{sql_txt} {metric_col} {y_str}"
        if probe_txt.strip() and _INV7_POWER_LINK_SCOPE_RE.search(probe_txt):
            return True

    return False


def evaluate_dispersion_signal_flags(sig: dict[str, Any] | None) -> tuple[bool, bool]:
    """True-device anti-false-positive evaluator for INV-7.

    Returns `(resource_tearing_triggered, stream_tearing_triggered)`:
    - Resource tearing triggers ONLY when:
      (a) `delta_p50_spread_db >= 6.0` (step jump in cross-resource spread around changepoint/halves), OR
      (b) `p90_spread_db >= 10.0` AND `min_pre_sinr_db < 0.0` (sustained extreme tearing near noise floor),
      AND NOT `cross_bandwidth_only`.
    - Stream tearing triggers ONLY when:
      (c) `delta_p50_bfgain_spread_db >= 6.0` OR `p90_bfgain_spread_db >= 8.0`.
    - Steady 4~8 dB handheld antenna gain difference (`delta_p50 < 6.0` and `p90 < 10.0`) NEVER triggers.
    """
    if not isinstance(sig, dict) or not sig:
        return False, False

    cross_bw_only = bool(sig.get("cross_bandwidth_only"))
    delta_p50_res = _to_float(sig.get("delta_p50_spread_db"))
    p90_res = _to_float(sig.get("p90_spread_db"))
    min_pre_sinr = _to_float(sig.get("min_pre_sinr_db"))
    if min_pre_sinr is None:
        min_pre_sinr = _to_float(sig.get("preSinr_res_min"))

    resource_tearing = False
    if not cross_bw_only:
        if delta_p50_res is not None and delta_p50_res >= 6.0:
            resource_tearing = True
        elif (
            p90_res is not None
            and p90_res >= 10.0
            and min_pre_sinr is not None
            and min_pre_sinr < 0.0
        ):
            resource_tearing = True

    delta_p50_bf = _to_float(sig.get("delta_p50_bfgain_spread_db"))
    p90_bf = _to_float(sig.get("p90_bfgain_spread_db"))
    stream_tearing = bool(
        (delta_p50_bf is not None and delta_p50_bf >= 6.0)
        or (p90_bf is not None and p90_bf >= 8.0)
    )
    return resource_tearing, stream_tearing


def _median_simple(vals: list[float]) -> float:
    s = sorted(vals)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return s[mid]
    return 0.5 * (s[mid - 1] + s[mid])


def _quantile_simple(vals: list[float], q: float) -> float:
    s = sorted(vals)
    if len(s) == 1:
        return s[0]
    pos = max(0.0, min(1.0, q)) * (len(s) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def _extract_dispersion_signal(
    state: dict[str, Any],
    artifacts: list[dict[str, Any]],
) -> dict[str, Any]:
    """Merge dispersion signal from state, assembled_context, and artifact summaries/rows."""
    merged: dict[str, Any] = {}
    assembled = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    raw_sig = state.get("subentity_dispersion_signal")
    if not isinstance(raw_sig, dict) or not raw_sig:
        raw_sig = assembled.get("subentity_dispersion_signal")
    if isinstance(raw_sig, dict):
        merged.update(raw_sig)

    def _merge_max(key: str, val: float | None) -> None:
        if val is None:
            return
        prev = _to_float(merged.get(key))
        if prev is None or val > prev:
            merged[key] = round(val, 3)

    def _merge_min(key: str, val: float | None) -> None:
        if val is None:
            return
        prev = _to_float(merged.get(key))
        if prev is None or val < prev:
            merged[key] = round(val, 3)

    for art in artifacts:
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        if summary.get("error") and "rows" not in summary and not art.get("claimable_metrics"):
            continue
        nested = summary.get("subentity_dispersion_signal")
        if isinstance(nested, dict):
            if nested.get("cross_bandwidth_only"):
                merged.setdefault("cross_bandwidth_only", True)
            for mk in (
                "delta_p50_spread_db",
                "p90_spread_db",
                "delta_p50_bfgain_spread_db",
                "p90_bfgain_spread_db",
            ):
                _merge_max(mk, _to_float(nested.get(mk)))
            _merge_min("min_pre_sinr_db", _to_float(nested.get("min_pre_sinr_db")))
            if nested.get("active_bfgain_dims") and not merged.get("active_bfgain_dims"):
                merged["active_bfgain_dims"] = int(nested["active_bfgain_dims"])

        for mk in (
            "delta_p50_spread_db",
            "p90_spread_db",
            "delta_p50_bfgain_spread_db",
            "p90_bfgain_spread_db",
        ):
            _merge_max(mk, _to_float(summary.get(mk)))
        _merge_min("min_pre_sinr_db", _to_float(summary.get("min_pre_sinr_db")))
        _merge_min("min_pre_sinr_db", _to_float(summary.get("preSinr_res_min")))

        rows = summary.get("sql_rows") if isinstance(summary.get("sql_rows"), list) else summary.get("rows")
        if isinstance(rows, list) and rows:
            res_spreads: list[float] = []
            bf_spreads: list[float] = []
            for row in rows[:50]:
                if not isinstance(row, dict):
                    continue
                for mk in (
                    "delta_p50_spread_db",
                    "p90_spread_db",
                    "delta_p50_bfgain_spread_db",
                    "p90_bfgain_spread_db",
                ):
                    _merge_max(mk, _to_float(row.get(mk)))
                _merge_min("min_pre_sinr_db", _to_float(row.get("min_pre_sinr_db")))
                _merge_min("min_pre_sinr_db", _to_float(row.get("preSinr_res_min")))
                rs = _to_float(row.get("usrRsrp_res_spread_db"))
                if rs is not None and 0.0 <= rs <= 150.0:
                    res_spreads.append(rs)
                bs = _to_float(row.get("bfgain_stream_spread_db"))
                if bs is not None and 0.0 <= bs <= 150.0:
                    bf_spreads.append(bs)
            if len(res_spreads) >= 2:
                half = len(res_spreads) // 2
                _merge_max(
                    "delta_p50_spread_db",
                    abs(_median_simple(res_spreads[half:]) - _median_simple(res_spreads[:half])),
                )
                _merge_max("p90_spread_db", _quantile_simple(res_spreads, 0.90))
            elif len(res_spreads) == 1:
                _merge_max("p90_spread_db", res_spreads[0])
            if len(bf_spreads) >= 2:
                half = len(bf_spreads) // 2
                _merge_max(
                    "delta_p50_bfgain_spread_db",
                    abs(_median_simple(bf_spreads[half:]) - _median_simple(bf_spreads[:half])),
                )
                _merge_max("p90_bfgain_spread_db", _quantile_simple(bf_spreads, 0.90))

    if not merged.get("active_bfgain_dims"):
        active_dims = state.get("active_vector_dims")
        if not isinstance(active_dims, dict) or not active_dims:
            active_dims = assembled.get("active_vector_dims")
        if isinstance(active_dims, dict) and active_dims.get("instBfSinrGain"):
            try:
                merged["active_bfgain_dims"] = int(active_dims["instBfSinrGain"])
            except (TypeError, ValueError):
                pass

    return merged


def _artifacts_have_resource_drilldown(artifacts: list[dict[str, Any]]) -> bool:
    for art in artifacts:
        tname = str(art.get("tool_name") or "").strip().lower()
        if tname in ("load_skill", "search_knowledge", "discover_workspace", "inspect_schema"):
            continue
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        if summary.get("error") and "rows" not in summary and not art.get("claimable_metrics"):
            continue
        op = str(summary.get("op") or "").strip().lower()
        if op == "decompose_window_contrast" or summary.get("per_resource_stats") or summary.get("resource_breakdown"):
            return True
        if str(summary.get("group_by") or "").strip().lower() == "resourceid":
            return True
        if str(summary.get("facet_col") or "").strip().lower() == "resourceid":
            return True
        sql_txt = str(summary.get("executed_sql") or summary.get("sql") or "")
        if sql_txt and _INV7_GROUP_BY_RES_RE.search(sql_txt):
            return True
        rows = summary.get("sql_rows") if isinstance(summary.get("sql_rows"), list) else summary.get("rows")
        if isinstance(rows, list) and rows:
            res_vals: set[str] = set()
            for row in rows[:50]:
                if isinstance(row, dict):
                    for rk, rv in row.items():
                        if str(rk).lower() == "resourceid" and rv is not None:
                            res_vals.add(str(rv))
            if len(res_vals) >= 2:
                return True
    return False


def _artifacts_have_stream_drilldown(artifacts: list[dict[str, Any]], active_k: int) -> bool:
    seen_indices: set[int] = set()
    target_k = max(2, int(active_k or 4))

    for art in artifacts:
        tname = str(art.get("tool_name") or "").strip().lower()
        if tname in ("load_skill", "search_knowledge", "discover_workspace", "inspect_schema"):
            continue
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        if summary.get("error") and "rows" not in summary and not art.get("claimable_metrics"):
            continue
        op = str(summary.get("op") or "").strip().lower()
        if op == "decompose_window_contrast" or summary.get("per_stream_stats") or summary.get("stream_breakdown"):
            return True

        texts: list[str] = [
            str(summary.get("executed_sql") or summary.get("sql") or ""),
            str(summary.get("metric_col") or ""),
        ]
        y_cols = summary.get("y_cols")
        if isinstance(y_cols, list):
            texts.extend(str(c) for c in y_cols)
        rows = summary.get("sql_rows") if isinstance(summary.get("sql_rows"), list) else summary.get("rows")
        if isinstance(rows, list) and rows and isinstance(rows[0], dict):
            texts.extend(str(k) for k in rows[0].keys())
        cms = art.get("claimable_metrics")
        if isinstance(cms, dict):
            texts.extend(str(k) for k in cms.keys())

        blob = " ".join(texts)
        for m in _INV7_STREAM_IDX_RE.finditer(blob):
            tok = m.group(1)
            if tok == "*":
                return True
            try:
                seen_indices.add(int(tok))
            except ValueError:
                continue

    if target_k >= 3:
        # Must inspect at least one high-order stream [2..K-1] (not truncated at [0..1])
        return any(idx >= 2 for idx in seen_indices) and (0 in seen_indices or 1 in seen_indices)
    return 0 in seen_indices and 1 in seen_indices


def _check_inv7_subentity_dispersion(
    state: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
) -> str | None:
    """INV-7_SUBENTITY_DISPERSION_GUARD (0-LLM, < 2ms): anti-dilution guard for cross-resource
    power tearing and high-order spatial stream [2..K-1] collapse.
    """
    if str(state.get("fast_terminal_mode") or "NONE") in ("SESSION_CONTROL", "OOS_REFUSAL"):
        return None

    user_query = str(state.get("user_query") or state.get("question") or "").strip()
    if not is_query_in_dispersion_scope(user_query, claim_registry=claim_registry, artifacts=artifacts):
        return None

    sig = _extract_dispersion_signal(state, artifacts)
    resource_tearing, stream_tearing = evaluate_dispersion_signal_flags(sig)
    if not resource_tearing and not stream_tearing:
        return None

    active_k = int(sig.get("active_bfgain_dims") or 4)
    missing_parts: list[str] = []

    if resource_tearing and not _artifacts_have_resource_drilldown(artifacts):
        stats_bits: list[str] = []
        if _to_float(sig.get("delta_p50_spread_db")) is not None:
            stats_bits.append(f"ΔP50极差={float(sig['delta_p50_spread_db']):.1f} dB")
        if _to_float(sig.get("p90_spread_db")) is not None:
            stats_bits.append(f"P90极差={float(sig['p90_spread_db']):.1f} dB")
        if _to_float(sig.get("min_pre_sinr_db")) is not None:
            stats_bits.append(f"弱侧preSinr={float(sig['min_pre_sinr_db']):.1f} dB")
        detail = "，".join(stats_bits) if stats_bits else "极差超阈值"
        missing_parts.append(
            f"检测到同轮发跨 resourceId 存在显著功率撕裂（{detail}，全局均值已被稀释），"
            "但尚未按 `resourceId` 分组拆解。请查询 `v_l1_srs_resource` 按 `resourceId` 分组统计各资源独立的 "
            "`rf_dbm_mean(usrRsrp)` / `rf_p50(usrRsrp)` 与 `preSinr` 轨迹"
        )

    if stream_tearing and not _artifacts_have_stream_drilldown(artifacts, active_k):
        bf_bits: list[str] = []
        if _to_float(sig.get("delta_p50_bfgain_spread_db")) is not None:
            bf_bits.append(f"ΔP50流间极差={float(sig['delta_p50_bfgain_spread_db']):.1f} dB")
        if _to_float(sig.get("p90_bfgain_spread_db")) is not None:
            bf_bits.append(f"P90流间极差={float(sig['p90_bfgain_spread_db']):.1f} dB")
        detail_bf = "，".join(bf_bits) if bf_bits else "高阶流塌陷"
        hi_idx = max(1, active_k - 1)
        missing_parts.append(
            f"检测到活跃空间流 [0..{hi_idx}] 间存在显著赋形增益塌陷（{detail_bf}），"
            f"但尚未完整核查全部活跃流 `instBfSinrGain[0..{hi_idx}]`。"
            f"请查询 `v_l1_srs_resource` 覆盖全部活跃流 `[0..{hi_idx}]`（或调用 `emit_chart` 传入 `y_cols=['instBfSinrGain[*]']`）拆解各流独立轨迹"
        )

    if not missing_parts:
        return None

    return (
        "INV-7_SUBENTITY_DISPERSION_GUARD（防稀释子实体分裂门禁）："
        + "；".join(missing_parts)
        + "，补齐子实体拆解后再提交结论。"
    )


def _collect_small_sample_warnings(claim_registry: dict[str, dict[str, Any]]) -> list[str]:
    """Collect Layer A diagnostic small-sample notes (not forwarded into synthesizer boundaries)."""
    warnings: list[str] = []
    for cid, claim in claim_registry.items():
        if not isinstance(claim, dict):
            continue
        mpath = str(claim.get("metric_path") or cid)
        n = claim.get("sample_size")
        if isinstance(n, int) and not isinstance(n, bool) and 0 < n < 10:
            warnings.append(f"小样本提示：指标 `{mpath}` 有效样本量 N={n} (<10)，结论需谨慎外推。")
            continue
        val_c = claim.get("value")
        if isinstance(val_c, (int, float)) and not isinstance(val_c, bool) and 0 < float(val_c) < 10 and float(val_c).is_integer():
            mp_lbl = f"{claim.get('metric_path') or ''} {claim.get('label') or ''} {claim.get('unit') or ''}"
            if _SMALL_N_LABEL_RE.search(mp_lbl):
                warnings.append(f"小样本提示：旁支计数指标 `{mpath}` 样本量 N={int(val_c)} (<10)，局部子组结论需谨慎外推。")
    return warnings[:5]


# ---------------- Layer A Public Entrypoint & OPT-02 Generic Cross-Layer Scope Guard ----------------

from .focus_cohort import (  # noqa: E402
    detect_conditional_subset_query,
    get_layer_exclusive_catalog_columns,
    resolve_metric_population_scope,
)

_CROSS_LAYER_BOUNDARY_DISCLOSURE_RE = re.compile(
    r"(?:未分层|全量(?:背景|统计|均值|数据|样本)|未对齐|不含\s*[A-Za-z0-9_\u4e00-\u9fa5]{1,24}\s*列|"
    r"无法按.{0,24}切分|观测边界|作用域边界|FULL_MOUNT|仅作全量背景)",
    re.IGNORECASE,
)

_COUNT_ONLY_SELECT_RE = re.compile(
    r"^\s*SELECT\s+(?:[A-Za-z0-9_,\s.`\"]+\s*,\s*)?COUNT\s*\([^)]*\)(?:\s+AS\s+[A-Za-z0-9_]+)?\s+FROM\b",
    re.IGNORECASE,
)


def _check_inv3_cross_layer_subset_consistency(
    state: dict[str, Any],
    artifacts: list[dict[str, Any]],
    proposal: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]] | None = None,
) -> str | None:
    """OPT-02 Field-agnostic cross-layer subset consistency rule:
    whenever the user requests a conditional subset comparison on ANY physical column belonging
    exclusively to one layer (e.g. L1 `preSinr`/`usrRsrp`/`taValue`/`srsUeNiDb`/`bwpId` or L2 `suRank`/`bler_pct`),
    and the artifacts/claims include opposite-layer metrics with `population_scope == 'FULL_MOUNT'`
    (not aligned via `v_segment_window` / `v_focus_segment_window` / `v_focus_cohort`), require either
    cross-layer aligned subset querying OR filter-layer KPI evidence + explicit scope boundary disclosure.
    """
    if not claim_registry and not artifacts:
        return None
    user_query = str(state.get("user_query") or state.get("question") or "").strip()
    if not user_query:
        return None
    asm = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}
    av_cols = asm.get("active_view_columns") if isinstance(asm.get("active_view_columns"), dict) else None
    spec = detect_conditional_subset_query(user_query, active_view_columns=av_cols)
    if spec is None:
        return None

    filter_layer = spec["filter_layer"]
    opposite_layer = spec["opposite_layer"]
    filter_col = spec.get("column")
    l1_only, l2_only = get_layer_exclusive_catalog_columns(active_view_columns=av_cols)

    art_meta_by_id: dict[str, dict[str, str]] = {}
    has_opposite_full_mount = False
    has_cross_layer_aligned_subset = False
    has_filter_layer_subset_kpi = False

    for art in artifacts or []:
        if not isinstance(art, dict):
            continue
        aid = str(art.get("artifact_id") or "")
        sd = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        sql_txt = str(sd.get("executed_sql") or sd.get("sql") or sd.get("clean_sql") or art.get("executed_sql") or "").strip()
        view_s = str(sd.get("view") or "").strip()
        op_s = str(sd.get("op") or art.get("op") or "").strip()
        if aid:
            art_meta_by_id[aid] = {"sql": sql_txt, "view": view_s, "op": op_s}

        pop_s, layer_s = resolve_metric_population_scope(
            population_scope=str(sd.get("population_scope") or ""),
            scope_source_layer=str(sd.get("scope_source_layer") or ""),
            sql_or_digest=sql_txt,
            view_hint=view_s,
            op_hint=op_s,
            l1_only_cols=l1_only,
            l2_only_cols=l2_only,
        )
        if layer_s == "cross_layer_joined" and pop_s == "SUBSET_FILTERED":
            has_cross_layer_aligned_subset = True
        elif layer_s == opposite_layer and pop_s == "FULL_MOUNT":
            has_opposite_full_mount = True
        elif layer_s == filter_layer and pop_s == "SUBSET_FILTERED":
            if not _COUNT_ONLY_SELECT_RE.match(sql_txt):
                has_filter_layer_subset_kpi = True

    reg = claim_registry if isinstance(claim_registry, dict) else {}
    for cid, cdict in reg.items():
        if not isinstance(cdict, dict):
            continue
        aid_c = str(cdict.get("artifact_id") or "")
        mp_c = str(cdict.get("metric_path") or cid)
        if not aid_c and "::" in mp_c:
            aid_c = mp_c.split("::", 1)[0].strip()
        am = art_meta_by_id.get(aid_c, {})
        dig_c = am.get("sql") or str(cdict.get("sql_or_op_digest") or "")
        pop_c, layer_c = resolve_metric_population_scope(
            population_scope=str(cdict.get("population_scope") or ""),
            scope_source_layer=str(cdict.get("scope_source_layer") or ""),
            sql_or_digest=dig_c,
            metric_text=f"{mp_c} {cdict.get('label') or ''}",
            view_hint=am.get("view", ""),
            op_hint=am.get("op", ""),
            l1_only_cols=l1_only,
            l2_only_cols=l2_only,
        )
        if layer_c == "cross_layer_joined" and pop_c == "SUBSET_FILTERED":
            has_cross_layer_aligned_subset = True
        elif layer_c == opposite_layer and pop_c == "FULL_MOUNT":
            has_opposite_full_mount = True
        elif layer_c == filter_layer and pop_c == "SUBSET_FILTERED":
            lbl_mp = f"{mp_c} {cdict.get('label') or ''}".lower()
            is_cnt = bool(re.search(r"(?:^|[._])(?:n|cnt|count|n_rows|row_cnt|sample_cnt)(?:$|[._])|样本数|行数|条", lbl_mp))
            if not is_cnt:
                has_filter_layer_subset_kpi = True

    if not has_opposite_full_mount or has_cross_layer_aligned_subset:
        return None

    prop_texts: list[str] = [
        *(str(sp or "") for sp in (proposal.get("summary_points") or [])),
        str(proposal.get("companion_leads_and_boundary") or ""),
        str(proposal.get("draft_report_markdown") or ""),
    ]
    joined_prop = " ".join(t for t in prop_texts if t)
    has_disclosure = bool(_CROSS_LAYER_BOUNDARY_DISCLOSURE_RE.search(joined_prop))

    opp_col_map = l2_only if opposite_layer == "l2_only" else l1_only
    prop_toks = {t.lower() for t in re.findall(r"[A-Za-z][A-Za-z0-9_]{1,40}", joined_prop)}
    cites_opp_metric = bool(prop_toks & set(opp_col_map.keys())) or (
        opposite_layer == "l2_only"
        and bool(re.search(r"(?:L2\s*537|L2\s*侧|误块|误码|频谱效率|谱效|吞吐|传输块|\bbler\b)", joined_prop, re.IGNORECASE))
    ) or (
        opposite_layer == "l1_only"
        and bool(re.search(r"(?:L1\s*SRS|L1\s*侧|\bsinr\b|\brsrp\b)", joined_prop, re.IGNORECASE))
    )

    if has_filter_layer_subset_kpi and (has_disclosure or not cites_opp_metric):
        return None

    col_desc = f"`{filter_col}`" if filter_col else f"该 {filter_layer} 物理条件（{spec.get('regime_label') or '条件子集'}）"
    opp_view = "`v_l2_537_valid`" if opposite_layer == "l2_only" else "`v_l1_srs_valid`"
    flt_view = "`v_l1_srs_valid` / `v_l1_ue_sounding_round`" if filter_layer == "l1_only" else "`v_l2_537_valid`"
    return (
        f"INV-3 跨层子集作用域一致性拦截：用户按 {col_desc} 限定条件子集，但对侧视图 {opp_view} 产出的指标为 `FULL_MOUNT`（未按该条件跨层对齐）。"
        f"严禁将未过滤的全量对侧指标直接当作条件子集结论！"
        f"请选择以下任一方式补证后再提交结论："
        f"(1) 优先通过 `v_segment_window`（或 `v_focus_segment_window` / `v_focus_cohort`）执行跨层对齐条件查询；"
        f"(2) 或先在 {flt_view} 完成目标 KPI 的条件子集对比，并在结论中显式声明 {opp_view} 不含 {col_desc}、全量指标仅作未分层背景。"
    )


def _check_inv3_l1_subset_l2_mismatch(
    state: dict[str, Any],
    artifacts: list[dict[str, Any]],
    proposal: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]] | None = None,
) -> str | None:
    """Backward-compatible wrapper delegating to OPT-02 generic cross-layer subset consistency check."""
    return _check_inv3_cross_layer_subset_consistency(
        state,
        artifacts,
        proposal,
        claim_registry=claim_registry,
    )



_FEATURE_ACTIVATION_RATIO_RE = re.compile(
    r"(?:生效率|生效占比|生效比例|激活率|激活占比|启用率|开启率|"
    r"(?:spf|codeUsrSpfFlag|特性)[^\n]{0,24}(?:占比|比例|率|ratio|pct|on_rate|on_pct|activation)|"
    r"\b(?:on_ratio|on_pct|spf_on_ratio|spf_on_pct|activation_rate|effective_ratio|codeUsrSpfFlag)\b)",
    re.IGNORECASE,
)
_SOUNDING_ROUND_DEDUP_RE = re.compile(
    r"(?:v_l1_ue_sounding_round|sounding_round(?:_id)?|round_on_ratio|round_on_pct|"
    r"round_effective|轮发去重|按轮发|去重口径)",
    re.IGNORECASE,
)


def _check_inv3_mixed_antenna_sounding_round(
    state: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
    proposal: dict[str, Any],
) -> str | None:
    """Restore docs/09 mixed-antenna 1T4R/2T4R sounding_round dedup hard gate:
    when the mounted dataset contains mixed `ueLayerNum` (e.g. 1T4R + 2T4R) AND the conclusion
    reports feature activation ratios (such as SPF activation %), require a deduplicated
    `v_l1_ue_sounding_round` claim (preventing 1T4R 4-row/round weight inflation).
    """
    asm = state.get("assembled_context") if isinstance(state.get("assembled_context"), dict) else {}

    distinct_layers: set[int] = set()
    has_mixed_layers = bool(state.get("has_mixed_ue_layer_num") or asm.get("has_mixed_ue_layer_num"))

    for raw_vals in (state.get("ue_layer_num_values"), asm.get("ue_layer_num_values")):
        if isinstance(raw_vals, (list, tuple, set)):
            for v in raw_vals:
                try:
                    iv = int(v)
                    if iv > 0:
                        distinct_layers.add(iv)
                except (TypeError, ValueError):
                    continue

    text_pool_parts: list[str] = [
        str(state.get("user_query") or state.get("question") or ""),
        *(str(p or "") for p in (proposal.get("summary_points") or [])),
    ]
    for art in artifacts:
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        if summary.get("has_mixed_ue_layer_num") or summary.get("mixed_ue_layer_num"):
            has_mixed_layers = True
        for v in summary.get("ue_layer_num_values") or []:
            try:
                iv = int(v)
                if iv > 0:
                    distinct_layers.add(iv)
            except (TypeError, ValueError):
                continue
        for rkey in ("rows", "sql_rows"):
            rows_v = summary.get(rkey)
            if isinstance(rows_v, list):
                for row in rows_v[:50]:
                    if isinstance(row, dict):
                        for rk, rv in row.items():
                            if str(rk).strip().lower() in ("uelayernum", "ue_layer_num"):
                                try:
                                    iv = int(rv)
                                    if iv > 0:
                                        distinct_layers.add(iv)
                                except (TypeError, ValueError):
                                    pass
        sr = art.get("sample_rows")
        if isinstance(sr, list):
            for row in sr[:50]:
                if isinstance(row, dict):
                    for rk, rv in row.items():
                        if str(rk).strip().lower() in ("uelayernum", "ue_layer_num"):
                            try:
                                iv = int(rv)
                                if iv > 0:
                                    distinct_layers.add(iv)
                            except (TypeError, ValueError):
                                pass
        text_pool_parts.append(str(art.get("brief_highlights") or ""))

    if len(distinct_layers) >= 2:
        has_mixed_layers = True
    if not has_mixed_layers:
        joined_ant = " ".join(text_pool_parts)
        if re.search(r"\b1T4R\b", joined_ant, re.IGNORECASE) and re.search(r"\b2T4R\b", joined_ant, re.IGNORECASE):
            has_mixed_layers = True

    if not has_mixed_layers:
        return None

    # Check if conclusion / claims report feature activation ratio
    proposal_text = "\n".join(str(p or "") for p in (proposal.get("summary_points") or []))
    user_query = str(state.get("user_query") or state.get("question") or "")
    reports_activation_ratio = bool(_FEATURE_ACTIVATION_RATIO_RE.search(proposal_text))
    if not reports_activation_ratio:
        for cid, c in claim_registry.items():
            c_sig = f"{cid} {c.get('metric_path') or ''} {c.get('label') or ''}"
            if _FEATURE_ACTIVATION_RATIO_RE.search(c_sig) and (
                str(c.get("unit") or "").strip().lower() in ("%", "ratio", "pct")
                or re.search(r"(?:ratio|pct|rate|占比|比例|率)", c_sig, re.IGNORECASE)
            ):
                reports_activation_ratio = True
                break
    if not reports_activation_ratio and _FEATURE_ACTIVATION_RATIO_RE.search(user_query):
        reports_activation_ratio = True

    if not reports_activation_ratio:
        return None

    # Verify that a v_l1_ue_sounding_round / sounding_round deduplicated claim exists
    has_dedup_claim = False
    for cid, c in claim_registry.items():
        c_blob = f"{cid} {c.get('metric_path') or ''} {c.get('label') or ''} {c.get('sql_or_op_digest') or ''}"
        if _SOUNDING_ROUND_DEDUP_RE.search(c_blob):
            has_dedup_claim = True
            break

    if not has_dedup_claim:
        for art in artifacts:
            summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
            sql_txt = str(summary.get("executed_sql") or summary.get("sql") or summary.get("clean_sql") or "")
            view_s = str(summary.get("view") or "")
            wf_s = str(summary.get("workflow") or summary.get("workflow_id") or "").strip().lower()
            if (
                wf_s == "spf_audit"
                or _SOUNDING_ROUND_DEDUP_RE.search(sql_txt)
                or _SOUNDING_ROUND_DEDUP_RE.search(view_s)
                or (
                    re.search(r"group\s+by", sql_txt, re.IGNORECASE)
                    and re.search(r"cell_key", sql_txt, re.IGNORECASE)
                    and re.search(r"crnti", sql_txt, re.IGNORECASE)
                    and re.search(r"radio_slot", sql_txt, re.IGNORECASE)
                )
            ):
                has_dedup_claim = True
                break

    if has_dedup_claim:
        return None

    layer_desc = "/".join(f"{lv}T4R" for lv in sorted(distinct_layers)) if distinct_layers else "1T4R/2T4R"
    return (
        f"INV-3 混合天线轮发去重门禁（{layer_desc} 混排防权重放大）："
        "当前数据集存在多种 `ueLayerNum`（如 1T4R 4行/轮 与 2T4R 2行/轮混排）且结论汇报特性生效率/占比，"
        "但缺少基于 `v_l1_ue_sounding_round`（或按 `(cell_key, crnti, radio_slot)` / `sounding_round_id` 去重）的轮发去重口径 Claim。"
        "请改用 `v_l1_ue_sounding_round` 视图或 `run_stat_tool(op='domain_workflow', params={'workflow': 'spf_audit'})` "
        "核验轮发去重口径后再提交结论。"
    )


def evaluate_layer_a_gate(state: dict[str, Any]) -> dict[str, Any]:
    """Run 0-LLM deterministic Layer A invariant checks (INV-1 ~ INV-7, strictly < 5ms)."""
    t0 = time.perf_counter()

    effort_tier = str(state.get("effort_tier") or "STANDARD").strip().upper()
    max_loopbacks = _max_loopbacks_for_tier(effort_tier)
    critic_loopbacks = max(0, int(state.get("critic_loopbacks") or 0))
    user_query = str(state.get("user_query") or state.get("question") or "").strip()

    artifacts = _collect_artifacts(state)
    claim_registry = _collect_claim_registry(state, artifacts)
    proposal = _normalize_proposal(state)

    triggered_rules: list[str] = []
    feedback_items: list[str] = []

    inv1 = _check_inv1_zero_evidence(state, claim_registry, artifacts)
    if inv1:
        triggered_rules.append("INV-1")
        feedback_items.append(inv1)

    inv2 = _check_inv2_sentinel_and_dbm(claim_registry, artifacts, proposal, question=user_query)
    if inv2:
        triggered_rules.append("INV-2")
        feedback_items.append(inv2)

    inv2_l2 = _check_l2_bler_nack_consistency(claim_registry, artifacts)
    if inv2_l2:
        triggered_rules.append("INV-2_L2_HARQ_POLARITY")
        feedback_items.append(inv2_l2)

    inv3 = _check_inv3_confounder_audit(state, artifacts, proposal)
    if inv3:
        triggered_rules.append("INV-3")
        feedback_items.append(inv3)

    inv3_subset = _check_inv3_cross_layer_subset_consistency(
        state,
        artifacts,
        proposal,
        claim_registry=claim_registry,
    )
    if inv3_subset:
        triggered_rules.append("INV-3_SUBSET_FILTER")
        feedback_items.append(inv3_subset)

    inv3_dedup = _check_inv3_mixed_antenna_sounding_round(state, claim_registry, artifacts, proposal)
    if inv3_dedup:
        triggered_rules.append("INV-3_SOUNDING_ROUND_DEDUP")
        feedback_items.append(inv3_dedup)

    inv4_spf, inv4_lead = _check_inv4_spf_residual(
        claim_registry,
        artifacts,
        user_query=user_query,
        effort_tier=effort_tier,
    )
    if inv4_spf:
        triggered_rules.append("INV-4_SPF_RESIDUAL")
        feedback_items.append(inv4_spf)

    inv4_partial = _check_inv4_partial_coverage(state, claim_registry, artifacts, proposal)
    if inv4_partial:
        triggered_rules.append("INV-4_PARTIAL_COVERAGE")
        feedback_items.append(inv4_partial)

    inv5 = _check_inv5_dual_arm_lock(state, artifacts)
    if inv5:
        triggered_rules.append("INV-5")
        feedback_items.append(inv5)

    inv6 = _check_inv6_anti_sycophancy(state, claim_registry, proposal, artifacts=artifacts)
    if inv6:
        triggered_rules.append("INV-6")
        feedback_items.append(inv6)

    inv7 = _check_inv7_subentity_dispersion(state, claim_registry, artifacts)
    if inv7:
        triggered_rules.append("INV-7_SUBENTITY_DISPERSION_GUARD")
        feedback_items.append(inv7)

    warnings = _collect_small_sample_warnings(claim_registry)
    if inv4_lead:
        warnings.append(inv4_lead)

    budget_exhausted = bool(state.get("investigator_budget_exhausted"))
    if not budget_exhausted:
        inv_steps = int(state.get("investigator_steps") or 0)
        eff_max_steps = state.get("v70_effective_max_steps")
        if eff_max_steps is not None:
            try:
                if inv_steps >= int(eff_max_steps) + 1:
                    budget_exhausted = True
            except (TypeError, ValueError):
                pass
        cb_reason = str(state.get("circuit_breaker_reason") or "").strip()
        if cb_reason == "sql_error_circuit_breaker_tripped":
            budget_exhausted = True

    if not triggered_rules:
        verdict = "PASS"
        feedback = ""
        loopback_round = critic_loopbacks
    elif critic_loopbacks < max_loopbacks and not budget_exhausted:
        verdict = "LOOPBACK_TO_PLANNER"
        feedback = "\n".join(feedback_items)
        loopback_round = critic_loopbacks + 1
    else:
        verdict = "BUDGET_FREEZE"
        reason_prefix = (
            "调查轮次预算已耗尽，禁止无效回环，冻结进入报告合成并保留以下风险披露：\n"
            if budget_exhausted and critic_loopbacks < max_loopbacks
            else "已达到反偏差门禁最大回环预算，冻结进入报告合成并保留以下风险披露：\n"
        )
        feedback = reason_prefix + "\n".join(feedback_items)
        loopback_round = critic_loopbacks

    latency_ms = round(max(0.0, (time.perf_counter() - t0) * 1000.0), 3)
    return {
        "verdict": verdict,
        "layer": "A",
        "triggered_rules": triggered_rules,
        "feedback": feedback,
        "loopback_round": loopback_round,
        "latency_ms": latency_ms,
        "warnings": warnings,
    }


# ---------------- Layer B Skeptic Critic (DEEP_DIVE Only) ----------------


_SKEPTIC_SYSTEM_PROMPT = (
    "You are an independent, anchor-isolated Skeptic Critic auditing a 5G NR wireless "
    "diagnostics conclusion. You are NEVER shown the investigator's chain of thought or "
    "persuasive user framing. Audit ONLY the neutral metric objective, verified numeric "
    "claims, executed SQL/stat digests, confounder audit events, and proposed conclusion points.\n"
    "Check for: (1) Simpson's paradox or unaddressed covariate imbalance, "
    "(2) reverse causality or passive-flag misattribution, "
    "(3) unsupported leaps beyond verified claims, or "
    "(4) missed critical sub-questions.\n"
    "Respond ONLY with a single JSON object:\n"
    '{"verdict": "PASS" | "LOOPBACK", "issues": ["..."], "actionable_fix": "..."}'
)


def _neutralize_objective(state: dict[str, Any], proposal: dict[str, Any]) -> str:
    raw_q = str(state.get("user_query") or state.get("question") or "").strip()
    neutral_q = _PERSUASIVE_STRIP_RE.sub("", raw_q)
    neutral_q = re.sub(r"\s+", " ", neutral_q).strip(" ，。？！?!")
    kind = str(proposal.get("conclusion_kind") or ConclusionKind.DESCRIPTIVE_OBSERVATION.value)
    return (
        f"Neutral analysis objective (framing stripped): evaluate `{neutral_q[:160] or 'mounted metrics'}` "
        f"[conclusion_kind={kind}]"
    )


def _build_layer_b_user_prompt(
    state: dict[str, Any],
    claim_registry: dict[str, dict[str, Any]],
    artifacts: list[dict[str, Any]],
    proposal: dict[str, Any],
) -> str:
    objective = _neutralize_objective(state, proposal)

    claim_rows: list[dict[str, Any]] = []
    for cid, claim in list(claim_registry.items())[:30]:
        claim_rows.append(
            {
                "claim_id": cid,
                "metric_path": claim.get("metric_path"),
                "value": claim.get("value"),
                "unit": claim.get("unit", ""),
                "sample_size": claim.get("sample_size"),
                "coverage_status": claim.get("coverage_status", "complete"),
                "provenance_kind": claim.get("provenance_kind", "deterministic_tool"),
            }
        )

    op_digests: list[str] = []
    for art in artifacts[-10:]:
        summary = art.get("summary_dict") if isinstance(art.get("summary_dict"), dict) else {}
        tname = str(art.get("tool_name") or "")
        digest = str(summary.get("sql") or summary.get("op") or art.get("evidence_type") or "")
        op_digests.append(f"{tname}: {digest[:180]}")

    audit_events = list(state.get("audit_events") or [])[:6]
    summary_points = [str(p)[:240] for p in (proposal.get("summary_points") or [])[:8]]
    premise_verdicts = proposal.get("premise_verdicts") or []

    payload = {
        "neutral_objective": objective,
        "verified_claims": claim_rows,
        "executed_digests": op_digests,
        "audit_events": audit_events,
        "proposed_summary_points": summary_points,
        "proposed_premise_verdicts": premise_verdicts,
    }
    return safe_json_dumps(payload, indent=2)


def _resolve_remaining_time_sec(state: dict[str, Any]) -> float | None:
    """Resolve remaining turn wall-clock budget in seconds (for docs/09 Layer B > 25s guard)."""
    explicit_rem = _to_float(state.get("remaining_time_sec"))
    if explicit_rem is not None:
        return explicit_rem
    started_mono = _to_float(state.get("started_at_monotonic"))
    if started_mono is None:
        return None
    budget = state.get("budget") if isinstance(state.get("budget"), dict) else {}
    max_sec = _to_float(budget.get("max_seconds"))
    if max_sec is None or max_sec <= 0:
        max_sec = 90.0
    elapsed = max(0.0, time.perf_counter() - started_mono)
    return max_sec - elapsed


def evaluate_layer_b_skeptic(
    state: dict[str, Any],
    *,
    llm_client: Any,
) -> dict[str, Any]:
    """Run anchor-isolated Layer B Skeptic Critic ONLY for DEEP_DIVE with live LLM, budget & remaining_time > 25s."""
    t0 = time.perf_counter()

    effort_tier = str(state.get("effort_tier") or "STANDARD").strip().upper()
    max_loopbacks = _max_loopbacks_for_tier(effort_tier)
    critic_loopbacks = max(0, int(state.get("critic_loopbacks") or 0))
    remaining_time_sec = _resolve_remaining_time_sec(state)

    if (
        effort_tier != "DEEP_DIVE"
        or llm_client is None
        or not bool(getattr(llm_client, "is_live", False))
        or critic_loopbacks >= max_loopbacks
        or bool(state.get("investigator_budget_exhausted"))
        or (remaining_time_sec is not None and remaining_time_sec <= 25.0)
    ):
        res_skip: dict[str, Any] = {
            "verdict": "PASS",
            "layer": "B",
            "triggered_rules": [],
            "feedback": "",
            "loopback_round": critic_loopbacks,
            "latency_ms": round(max(0.0, (time.perf_counter() - t0) * 1000.0), 3),
            "skipped": True,
        }
        if remaining_time_sec is not None and remaining_time_sec <= 25.0:
            res_skip["skip_reason"] = "remaining_time_below_25s"
            res_skip["remaining_time_sec"] = round(remaining_time_sec, 2)
        return res_skip

    artifacts = _collect_artifacts(state)
    claim_registry = _collect_claim_registry(state, artifacts)
    proposal = _normalize_proposal(state)
    user_prompt = _build_layer_b_user_prompt(state, claim_registry, artifacts, proposal)

    parsed: dict[str, Any] | None = None
    try:
        if callable(getattr(llm_client, "chat_messages", None)):
            resp = llm_client.chat_messages(
                [
                    {"role": "system", "content": _SKEPTIC_SYSTEM_PROMPT},
                    {"role": "user", "content": user_prompt},
                ],
                tools=None,
                temperature=0.0,
            )
            if isinstance(resp, LLMMessageResponse):
                raw_text = resp.content
            elif isinstance(resp, dict):
                raw_text = str(resp.get("content") or "")
            else:
                raw_text = str(getattr(resp, "content", "") or "")
            if raw_text.strip():
                parsed = _extract_json_dict(raw_text)
        elif callable(getattr(llm_client, "chat_json", None)):
            resp_json = llm_client.chat_json(_SKEPTIC_SYSTEM_PROMPT, user_prompt)
            if isinstance(resp_json, dict):
                parsed = resp_json
            elif isinstance(resp_json, str) and resp_json.strip():
                parsed = _extract_json_dict(resp_json)
    except Exception as exc:
        return {
            "verdict": "PASS",
            "layer": "B",
            "triggered_rules": [],
            "feedback": "",
            "loopback_round": critic_loopbacks,
            "latency_ms": round(max(0.0, (time.perf_counter() - t0) * 1000.0), 3),
            "warnings": [f"Layer B Skeptic Critic skipped due to error: {exc}"],
        }

    latency_ms = round(max(0.0, (time.perf_counter() - t0) * 1000.0), 3)
    if not isinstance(parsed, dict):
        return {
            "verdict": "PASS",
            "layer": "B",
            "triggered_rules": [],
            "feedback": "",
            "loopback_round": critic_loopbacks,
            "latency_ms": latency_ms,
        }

    raw_verdict = str(parsed.get("verdict") or "PASS").strip().upper()
    raw_issues = parsed.get("issues")
    issues = (
        [str(x).strip() for x in raw_issues if str(x).strip()]
        if isinstance(raw_issues, list)
        else ([str(raw_issues).strip()] if raw_issues else [])
    )
    actionable_fix = str(parsed.get("actionable_fix") or "").strip()

    if raw_verdict == "LOOPBACK" and (issues or actionable_fix):
        fb = actionable_fix or "；".join(issues)
        if critic_loopbacks < max_loopbacks:
            return {
                "verdict": "LOOPBACK_TO_PLANNER",
                "layer": "B",
                "triggered_rules": ["LAYER_B_SKEPTIC"],
                "feedback": f"Layer B 独立审慎复核打回：{fb}",
                "issues": issues,
                "loopback_round": critic_loopbacks + 1,
                "latency_ms": latency_ms,
            }
        return {
            "verdict": "BUDGET_FREEZE",
            "layer": "B",
            "triggered_rules": ["LAYER_B_SKEPTIC"],
            "feedback": f"Layer B 审慎提示（已达最大回环预算）：{fb}",
            "issues": issues,
            "loopback_round": critic_loopbacks,
            "latency_ms": latency_ms,
        }

    return {
        "verdict": "PASS",
        "layer": "B",
        "triggered_rules": [],
        "feedback": "",
        "issues": issues,
        "loopback_round": critic_loopbacks,
        "latency_ms": latency_ms,
    }


# ---------------- Unified Critic Gate Entrypoint ----------------


def _strip_dup_small_sample_warnings(res: dict[str, Any]) -> dict[str, Any]:
    """Keep `synthesizer_post.py` as the single source of truth for window-level aggregated small-sample
    notices in `boundaries`, eliminating dual-source duplicates from `gate_outcome["warnings"]`.
    """
    out = dict(res)
    raw_w = list(out.get("warnings") or [])
    non_ss = [w for w in raw_w if not str(w).startswith("小样本提示")]
    ss = [w for w in raw_w if str(w).startswith("小样本提示")]
    out["warnings"] = non_ss
    if ss:
        out["small_sample_diagnostics"] = ss
    return out


def evaluate_critic_gate(
    state: dict[str, Any],
    *,
    llm_client: Any = None,
) -> dict[str, Any]:
    """Evaluate 2-layer Anti-Bias Critic Gate (Layer A always; Layer B only on DEEP_DIVE)."""
    layer_a = evaluate_layer_a_gate(state)
    if layer_a["verdict"] != "PASS":
        return _strip_dup_small_sample_warnings(layer_a)

    effort_tier = str(state.get("effort_tier") or "STANDARD").strip().upper()
    max_loopbacks = _max_loopbacks_for_tier(effort_tier)
    critic_loopbacks = max(0, int(state.get("critic_loopbacks") or 0))

    if (
        effort_tier == "DEEP_DIVE"
        and llm_client is not None
        and bool(getattr(llm_client, "is_live", False))
        and critic_loopbacks < max_loopbacks
    ):
        layer_b = evaluate_layer_b_skeptic(state, llm_client=llm_client)
        merged_warnings = list(layer_a.get("warnings") or []) + list(layer_b.get("warnings") or [])
        result = {
            "verdict": layer_b["verdict"],
            "layer": "B",
            "triggered_rules": list(layer_b.get("triggered_rules") or []),
            "feedback": str(layer_b.get("feedback") or ""),
            "loopback_round": int(layer_b.get("loopback_round") or critic_loopbacks),
            "latency_ms": round(float(layer_a["latency_ms"]) + float(layer_b["latency_ms"]), 3),
        }
        if merged_warnings:
            result["warnings"] = merged_warnings
        if layer_b.get("issues"):
            result["issues"] = layer_b["issues"]
        return _strip_dup_small_sample_warnings(result)

    return _strip_dup_small_sample_warnings(layer_a)


__all__ = [
    "classify_boundary_mode",
    "evaluate_critic_gate",
    "evaluate_dispersion_signal_flags",
    "evaluate_layer_a_gate",
    "evaluate_layer_b_skeptic",
    "is_query_in_dispersion_scope",
]
