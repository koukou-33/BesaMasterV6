"""原子工具 7：joint_analysis（L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步固化联合对照分析与批量出图）。"""

from __future__ import annotations

import re
import time
from typing import Any

from ..agent.redlines import classify_session_mount_topology
from ..data.duckdb_session import open_session_duckdb, resolve_session_scs_khz
from ..data.joint_l1_l2 import (
    _natural_ambr_sort_key,
    compare_joint_ambr_ab,
    compute_l1_l2_overlap_window,
    compute_l1_srs_batch_summary_and_series,
    compute_l1_srs_user_summary_and_series,
    compute_l2_537_user_kpis,
    extract_ambr_crnti_mapping,
    extract_l2_537_batch_series,
    extract_l2_537_user_series,
)
from ..reporting.chart_provenance import resolve_chart_file_map
from ..reporting.chart_spec import (
    build_joint_ambr_activation_chart_spec,
    build_joint_group_metric_compare_chart_spec,
    build_joint_timeseries_chart_spec,
)
from ..schemas import (
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint

_HMS_EXTRACT_RE = re.compile(r"\b(\d{1,2}:\d{2}:\d{2})\b")
MAX_JOINT_CLAIMS = 1500
JOINT_PRIORITY_AMBR_TOP_N = 10

_AB_REDUNDANT_L1_ALIAS_KEYS: frozenset[str] = frozenset(
    {
        "mean_usrRsrp",
        "mean_srsUeNiDb",
        "mean_portFreqRsrpUser_0",
        "mean_portFreqRsrpUser_1",
        "mean_portFreqRsrpUser_2",
        "mean_portFreqRsrpUser_3",
        "linear_mean_portFreqRsrpUser_0",
        "linear_mean_portFreqRsrpUser_1",
        "linear_mean_portFreqRsrpUser_2",
        "linear_mean_portFreqRsrpUser_3",
    }
)
_AB_REL_PCT_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "spectral_efficiency",
        "all_drb_spectral_efficiency",
        "mean_suRank",
        "mean_schRank",
        "mean_cw0SuMcs",
        "mean_tb0SchMcs",
        "mean_preSinr",
        "mean_cheReliaRho_0_norm",
        "mean_instBfSinrGain_0",
    }
)


def _extract_joint_entity_whitelist(
    per_ds_results: dict[str, Any],
    *,
    max_per_bucket: int = 500,
) -> dict[str, list[Any]]:
    """提取联合分析中真实观测到的 ambr / crnti / cell_key / bwpId / wall_time_hms 实体白名单（供 Verifier 3.0 Pass 2 核验）。"""
    buckets: dict[str, list[Any]] = {}
    seen: dict[str, set[str]] = {}

    def _add(bname: str, raw_v: Any) -> None:
        if raw_v is None or isinstance(raw_v, bool):
            return
        cur = buckets.setdefault(bname, [])
        b_seen = seen.setdefault(bname, set())
        if len(cur) >= max_per_bucket:
            return
        if bname == "wall_time_hms":
            s_raw = str(raw_v).strip()
            mh = _HMS_EXTRACT_RE.search(s_raw)
            if not mh:
                return
            val_norm: Any = ":".join(p.zfill(2) for p in mh.group(1).split(":"))
        elif isinstance(raw_v, float) and raw_v.is_integer():
            val_norm = int(raw_v)
        else:
            val_norm = str(raw_v).strip() if isinstance(raw_v, str) else raw_v
        sv = str(val_norm).strip()
        if not sv or sv in b_seen:
            return
        b_seen.add(sv)
        cur.append(val_norm)

    for obj in (per_ds_results or {}).values():
        if not isinstance(obj, dict):
            continue
        for rng_key in ("overlap_window", "l1_full_range", "l2_full_range"):
            rng_obj = obj.get(rng_key) or {}
            if isinstance(rng_obj, dict):
                _add("wall_time_hms", rng_obj.get("start_hms"))
                _add("wall_time_hms", rng_obj.get("end_hms"))
        mapping = obj.get("ambr_mapping") or {}
        ambrs_map = mapping.get("ambrs") or {}
        for ak, ainfo in ambrs_map.items():
            _add("ambr", ak)
            if not isinstance(ainfo, dict):
                continue
            for ck in ainfo.get("crnti_list") or []:
                _add("crnti", ck)
            _add("wall_time_hms", ainfo.get("start_time"))
            _add("wall_time_hms", ainfo.get("end_time"))
            for cinfo in ainfo.get("crntis") or []:
                if not isinstance(cinfo, dict):
                    continue
                _add("crnti", cinfo.get("crnti"))
                _add("wall_time_hms", cinfo.get("start_time"))
                _add("wall_time_hms", cinfo.get("end_time"))

        l1_per_ambr = obj.get("l1_per_ambr") or {}
        for l1_obj in l1_per_ambr.values():
            if not isinstance(l1_obj, dict):
                continue
            sa = l1_obj.get("summary") or {}
            for cell_k in sa.get("cells") or []:
                _add("cell_key", cell_k)
            for bwp_v in sa.get("bwp_values") or []:
                _add("bwpId", bwp_v)
            for ml in l1_obj.get("bwp_mark_lines") or []:
                if isinstance(ml, dict):
                    _add("cell_key", ml.get("cell_key"))
                    _add("wall_time_hms", ml.get("wall_time"))

    return {k: v for k, v in buckets.items() if v}


def _sort_ambr_keys(keys: list[str] | set[str]) -> list[str]:
    """统一复用 _natural_ambr_sort_key 自然排序 AMBR 键（200 < 500 < 1000；200M < 500M < 1000M < 1G）。"""
    return sorted((str(k).strip() for k in keys), key=_natural_ambr_sort_key)


def _ab_diff_unit(metric_key: str, sub_key: str) -> str:
    """为 A/B 对比指标的 a/b/delta/rel_pct 分配显式物理单位。"""
    if sub_key == "rel_pct":
        return "%"
    mk = str(metric_key or "")
    mk_low = mk.lower()
    if mk in ("spectral_efficiency", "all_drb_spectral_efficiency"):
        return "Byte/RB"
    if mk_low.endswith("_pct"):
        return "pp" if sub_key == "delta" else "%"
    if "rsrp" in mk_low or "nidb" in mk_low:
        return "dB" if sub_key == "delta" else "dBm"
    if "sinr" in mk_low or "bfgain" in mk_low:
        return "dB"
    if "rank" in mk_low:
        return "流"
    if "mcs" in mk_low:
        return "MCS"
    if "rho" in mk_low:
        return "ratio"
    return ""


def _rank_priority_ambrs(
    all_ambrs: list[str],
    per_ds_results: dict[str, Any],
    ab_comparison: dict[str, Any] | None,
    dataset_ids: list[str],
) -> list[str]:
    """按异常/差值/干扰强度对全部 AMBR 做确定性优先级排序（供 K > 10 分层断言预算筛选 Top-10 重点 AMBR）。"""
    ab_per = (ab_comparison or {}).get("per_ambr") or {}

    def _fval(v: Any) -> float | None:
        if v is None or isinstance(v, bool):
            return None
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    scores: dict[str, float] = {}
    for ak in all_ambrs:
        score = 0.0
        for did in dataset_ids:
            ds_obj = per_ds_results.get(did) or {}
            ka = ((ds_obj.get("l2_kpis") or {}).get("per_ambr") or {}).get(ak) or {}
            sa = ((ds_obj.get("l1_per_ambr") or {}).get(ak) or {}).get("summary") or {}
            ambr_meta = ((ds_obj.get("ambr_mapping") or {}).get("ambrs") or {}).get(ak) or {}

            bler = _fval(ka.get("bler_pct"))
            if bler is not None and bler > 0.0:
                score += bler * 1.5
            err_r = _fval(ka.get("sch_err_ratio_pct"))
            if err_r is not None and err_r > 0.0:
                score += err_r * 1.0
            rgap = _fval(ka.get("mean_rank_gap"))
            if rgap is not None and rgap > 0.0:
                score += rgap * 10.0
            if len(ambr_meta.get("crnti_list") or []) > 1:
                score += 15.0
            ni = _fval(sa.get("linear_mean_srsUeNiDb"))
            if ni is None:
                ni = _fval(sa.get("mean_srsUeNiDb"))
            if ni is not None and ni > -110.0:
                score += (ni - (-110.0)) * 2.0
            sinr = _fval(sa.get("mean_preSinr"))
            if sinr is not None and sinr < 10.0:
                score += (10.0 - sinr) * 1.5
            st = str(sa.get("l1_match_status") or "")
            if st and st != "matched_with_flag":
                score += 5.0

        cmp_item = ab_per.get(ak)
        if isinstance(cmp_item, dict):
            if cmp_item.get("has_env_imbalance"):
                score += 25.0
            l2d = cmp_item.get("l2_diffs") or {}
            l1d = cmp_item.get("l1_diffs") or {}
            se_rel = _fval((l2d.get("spectral_efficiency") or {}).get("rel_pct"))
            if se_rel is not None:
                score += min(100.0, abs(se_rel))
            for d_map, k_name, mult in (
                (l2d, "bler_pct", 2.5),
                (l2d, "mean_schRank", 15.0),
                (l2d, "mean_tb0SchMcs", 2.0),
                (l1d, "linear_mean_usrRsrp", 2.0),
                (l1d, "linear_mean_srsUeNiDb", 2.0),
                (l1d, "mean_preSinr", 2.0),
                (l1d, "feature_activation_ratio_pct", 0.5),
            ):
                dv = _fval((d_map.get(k_name) or {}).get("delta"))
                if dv is not None:
                    score += abs(dv) * mult

        scores[ak] = round(score, 6)

    return sorted(all_ambrs, key=lambda ak: (-scores.get(ak, 0.0), _natural_ambr_sort_key(ak)))


_L2_FULL_METRIC_SPECS: tuple[tuple[str, str, str], ...] = (
    ("spectral_efficiency", "Byte/RB", "谱效 (valid DRB)"),
    ("all_drb_spectral_efficiency", "Byte/RB", "全量 DRB 谱效"),
    ("valid_drb_rows", "条", "有效 DRB 调度行数"),
    ("all_drb_rows", "条", "全量 DRB 调度行数"),
    ("sch_err_rows", "条", "非零 schErrCode 调度行数"),
    ("sch_err_ratio_pct", "%", "非零 schErrCode 占比"),
    ("bler_pct", "%", "全量 DRB BLER"),
    ("harq_nack_ratio_pct", "%", "HARQ NACK 占比"),
    ("total_tb_bytes", "Byte", "累计 TB 字节数"),
    ("total_alloc_rb", "RB", "累计分配 RB 数"),
    ("srs_weight_ratio_pct", "%", "SRS权占比"),
    ("pmi_weight_ratio_pct", "%", "PMI权占比"),
    ("openloop_weight_ratio_pct", "%", "开环权占比"),
    ("su_ratio_pct", "%", "SU占比"),
    ("mu_ratio_pct", "%", "MU占比"),
    ("mean_suRank", "", "均值 suRank"),
    ("mean_schRank", "", "均值 schRank"),
    ("mean_rank_gap", "", "均值 Rank 剪刀差 (suRank-schRank)"),
    ("all_drb_mean_schRank", "", "全量 DRB 均值 schRank"),
    ("mean_cw0SuMcs", "", "均值 cw0SuMcs"),
    ("mean_tb0SchMcs", "", "均值 tb0SchMcs"),
    ("all_drb_mean_tb0SchMcs", "", "全量 DRB 均值 tb0SchMcs"),
)


def _l1_summary_metric_specs(sa: dict[str, Any]) -> list[tuple[str, str, str]]:
    specs: list[tuple[str, str, str]] = []
    if sa.get("linear_mean_usrRsrp") is not None:
        specs.append(("linear_mean_usrRsrp", "dBm", "线性功率均值 usrRsrp"))
    elif sa.get("mean_usrRsrp") is not None:
        specs.append(("mean_usrRsrp", "dBm", "均值 usrRsrp"))
    specs.append(("mean_preSinr", "dB", "均值 preSinr"))
    if sa.get("linear_mean_srsUeNiDb") is not None:
        specs.append(("linear_mean_srsUeNiDb", "dBm", "线性功率均值 srsUeNiDb"))
    elif sa.get("mean_srsUeNiDb") is not None:
        specs.append(("mean_srsUeNiDb", "dBm", "均值 srsUeNiDb"))
    specs.extend(
        [
            ("bwp_switch_count", "次", "BWP 切换次数"),
            ("mean_cheReliaRho_0_norm", "", "均值 cheReliaRho[0] (归一化)"),
            ("mean_cheReliaRho_1_norm", "", "均值 cheReliaRho[1] (归一化)"),
            ("mean_cheReliaRho_2_norm", "", "均值 cheReliaRho[2] (归一化)"),
            ("mean_cheReliaRho_3_norm", "", "均值 cheReliaRho[3] (归一化)"),
            ("mean_instBfSinrGain_0", "dB", "均值 instBfSinrGain[0]"),
            ("mean_instBfSinrGain_1", "dB", "均值 instBfSinrGain[1]"),
            ("mean_instBfSinrGain_2", "dB", "均值 instBfSinrGain[2]"),
            ("mean_instBfSinrGain_3", "dB", "均值 instBfSinrGain[3]"),
        ]
    )
    return specs


def _l1_activation_metric_specs(feature_flag_field: str) -> tuple[tuple[str, str, str], ...]:
    return (
        ("feature_activation_ratio_pct", "%", f"{feature_flag_field} 非空有效生效比例"),
        ("feature_activation_ratio_incl_null_pct", "%", f"{feature_flag_field} 含空全量参考比例"),
        ("feature_null_ratio_pct", "%", f"{feature_flag_field} 为空(NULL)占比"),
        ("matched_srs_rows", "条", "匹配 L1 SRS 行数"),
        ("feature_non_null_cnt", "条", f"{feature_flag_field} 非空有效行数"),
        ("feature_on_cnt", "条", f"{feature_flag_field} 生效(ON)行数"),
        ("feature_off_cnt", "条", f"{feature_flag_field} 未生效(OFF)行数"),
        ("feature_null_cnt", "条", f"{feature_flag_field} 为空(NULL)行数"),
        ("dtx_excluded_cnt", "条", "DTX 剔除行数"),
    )


def _emit_per_ambr_full_ds_claims(
    did: str,
    d_lbl: str,
    ak: str,
    ds_obj: dict[str, Any],
    feature_flag_field: str,
    total_crntis_in_ds: int,
    *,
    include_per_crnti: bool = True,
) -> tuple[dict[str, ClaimableMetric], dict[str, ClaimableMetric], dict[str, ClaimableMetric]]:
    """为单个 (dataset, AMBR) 展开完整 L2 + L1 + activation + 可选 per_crnti 断言。"""
    base_claims: dict[str, ClaimableMetric] = {}
    act_claims: dict[str, ClaimableMetric] = {}
    crnti_claims: dict[str, ClaimableMetric] = {}

    ka = ((ds_obj.get("l2_kpis") or {}).get("per_ambr") or {}).get(ak) or {}
    for mk, unit, mlbl in _L2_FULL_METRIC_SPECS:
        if ka.get(mk) is not None:
            mp = f"$.datasets.{did}.l2_kpis.{ak}.{mk}"
            base_claims[mp] = ClaimableMetric(
                metric_path=mp,
                value=ka[mk],
                unit=unit,
                label=f"{d_lbl} AMBR={ak} {mlbl}",
                is_exact_ratio=False,
            )

    ambr_meta = ((ds_obj.get("ambr_mapping") or {}).get("ambrs") or {}).get(ak) or {}
    crnti_list_ak = list(ambr_meta.get("crnti_list") or [])
    crnti_cnt_val = len(crnti_list_ak)
    mp_cc = f"$.datasets.{did}.ambr_mapping.ambrs.{ak}.crnti_count"
    base_claims[mp_cc] = ClaimableMetric(
        metric_path=mp_cc,
        value=crnti_cnt_val,
        unit="个",
        label=f"{d_lbl} AMBR={ak} 关联 CRNTI 数",
        is_exact_ratio=False,
    )

    sa = ((ds_obj.get("l1_per_ambr") or {}).get(ak) or {}).get("summary") or {}
    sa_cov = str(sa.get("coverage_status") or "complete")
    for mk, unit, mlbl in _l1_activation_metric_specs(feature_flag_field):
        if sa.get(mk) is not None:
            mp = f"$.datasets.{did}.l1_summary.{ak}.{mk}"
            act_claims[mp] = ClaimableMetric(
                metric_path=mp,
                value=sa[mk],
                unit=unit,
                label=f"{d_lbl} AMBR={ak} {mlbl}",
                is_exact_ratio=False,
                coverage_status=sa_cov,
            )
    for mk, unit, mlbl in _l1_summary_metric_specs(sa):
        if sa.get(mk) is not None:
            mp = f"$.datasets.{did}.l1_summary.{ak}.{mk}"
            base_claims[mp] = ClaimableMetric(
                metric_path=mp,
                value=sa[mk],
                unit=unit,
                label=f"{d_lbl} AMBR={ak} {mlbl}",
                is_exact_ratio=False,
                coverage_status=sa_cov,
            )

    if include_per_crnti:
        l2_per_c = ka.get("per_crnti") or {}
        l1_per_c = sa.get("per_crnti") or {}
        if crnti_cnt_val > 1 or (total_crntis_in_ds <= 16 and (l2_per_c or l1_per_c)):
            for ck_id in crnti_list_ak[:16]:
                lc2 = l2_per_c.get(ck_id) or {}
                for mk, unit, mlbl in (
                    ("mean_suRank", "", "均值 suRank"),
                    ("mean_schRank", "", "均值 schRank"),
                    ("mean_rank_gap", "", "Rank 剪刀差 (suRank-schRank)"),
                    ("all_drb_mean_schRank", "", "全量 DRB 均值 schRank"),
                    ("bler_pct", "%", "BLER"),
                    ("all_drb_rows", "条", "全量 DRB 行数"),
                    ("valid_drb_rows", "条", "有效 DRB 行数"),
                    ("spectral_efficiency", "Byte/RB", "有效 DRB 谱效"),
                    ("all_drb_spectral_efficiency", "Byte/RB", "全量 DRB 谱效"),
                ):
                    if lc2.get(mk) is not None:
                        mp = f"$.datasets.{did}.l2_kpis.{ak}.per_crnti.{ck_id}.{mk}"
                        crnti_claims[mp] = ClaimableMetric(
                            metric_path=mp,
                            value=lc2[mk],
                            unit=unit,
                            label=f"{d_lbl} AMBR={ak} CRNTI={ck_id} {mlbl}",
                            is_exact_ratio=False,
                        )
                lc1 = l1_per_c.get(ck_id) or {}
                for mk, unit, mlbl in (
                    ("linear_mean_srsUeNiDb", "dBm", "线性功率均值 srsUeNiDb"),
                    ("mean_preSinr", "dB", "均值 preSinr"),
                    ("linear_mean_usrRsrp", "dBm", "线性功率均值 usrRsrp"),
                    ("matched_srs_rows", "条", "匹配 L1 SRS 行数"),
                ):
                    if lc1.get(mk) is not None:
                        mp = f"$.datasets.{did}.l1_summary.{ak}.per_crnti.{ck_id}.{mk}"
                        crnti_claims[mp] = ClaimableMetric(
                            metric_path=mp,
                            value=lc1[mk],
                            unit=unit,
                            label=f"{d_lbl} AMBR={ak} CRNTI={ck_id} {mlbl}",
                            is_exact_ratio=False,
                            coverage_status=sa_cov,
                        )
    return base_claims, act_claims, crnti_claims


def _emit_joint_claims(
    *,
    dataset_ids: list[str],
    labels: dict[str, str],
    per_ds_results: dict[str, Any],
    sel_ambrs_by_ds: dict[str, list[str]],
    ab_comparison: dict[str, Any] | None,
    feature_flag_field: str,
    eff_focus: str,
    session_cov_status: str,
    ds_level_claims: dict[str, ClaimableMetric],
    ds_level_act_claims: dict[str, ClaimableMetric],
) -> tuple[dict[str, ClaimableMetric], bool, list[str]]:
    """统一组装联合分析可核验断言：
    - K <= 10：100% 保持原全量断言输出（零回归）；
    - K > 10：执行分层预算（硬上限 MAX_JOINT_CLAIMS = 1500）：
      1. 全量保留数据集级与交集窗断言；
      2. Top-10 优先级 AMBR 全量保留 per-AMBR 指标与去重 A/B delta/rel_pct；
      3. 其余 K-10 AMBR 按重要度分层输出紧凑核心 KPI 与去重 A/B delta/rel_pct（不重复输出冗余 a/b）。
    """
    is_ab_mode = len(dataset_ids) >= 2 and ab_comparison is not None
    all_ambr_union: set[str] = set()
    for ambrs in sel_ambrs_by_ds.values():
        all_ambr_union.update(ambrs)
    all_ambrs_sorted = _sort_ambr_keys(all_ambr_union)

    total_crntis_by_ds: dict[str, int] = {}
    for did in dataset_ids:
        ambrs_map = ((per_ds_results.get(did) or {}).get("ambr_mapping") or {}).get("ambrs") or {}
        total_crntis_by_ds[did] = sum(len((ambrs_map.get(a) or {}).get("crnti_list") or []) for a in (sel_ambrs_by_ds.get(did) or []))

    # ---------- K <= 10: 100% 保持原有全量断言路径 ----------
    if len(all_ambrs_sorted) <= JOINT_PRIORITY_AMBR_TOP_N:
        claims: dict[str, ClaimableMetric] = dict(ds_level_claims)
        activation_claims: dict[str, ClaimableMetric] = dict(ds_level_act_claims)
        for did in dataset_ids:
            d_lbl = labels.get(did, did)
            ds_obj = per_ds_results[did]
            for ak in sel_ambrs_by_ds.get(did) or []:
                bc, ac, cc = _emit_per_ambr_full_ds_claims(
                    did,
                    d_lbl,
                    ak,
                    ds_obj,
                    feature_flag_field,
                    total_crntis_by_ds[did],
                    include_per_crnti=True,
                )
                claims.update(bc)
                claims.update(cc)
                activation_claims.update(ac)

        if is_ab_mode and ab_comparison is not None:
            ab_claims: dict[str, ClaimableMetric] = {}
            ab_act_claims: dict[str, ClaimableMetric] = {}
            for ak in ab_comparison["common_ambrs"]:
                cmp_item = ab_comparison["per_ambr"][ak]
                for group_k, src_map in (("l2_diffs", cmp_item["l2_diffs"]), ("l1_diffs", cmp_item["l1_diffs"])):
                    for mk, dv in src_map.items():
                        for sub_k in ("a", "b", "delta", "rel_pct"):
                            if dv.get(sub_k) is not None:
                                unit = _ab_diff_unit(mk, sub_k)
                                cm_obj = ClaimableMetric(
                                    metric_path=f"$.ab_comparison.per_ambr.{ak}.{group_k}.{mk}.{sub_k}",
                                    value=dv[sub_k],
                                    unit=unit,
                                    label=f"AMBR={ak} {dv['label']} ({sub_k})",
                                    is_exact_ratio=False,
                                    coverage_status=session_cov_status,
                                )
                                if mk == "feature_activation_ratio_pct":
                                    ab_act_claims[cm_obj.metric_path] = cm_obj
                                else:
                                    ab_claims[cm_obj.metric_path] = cm_obj
            common_cnt_cm = ClaimableMetric(
                metric_path="$.ab_comparison.common_ambr_count",
                value=ab_comparison["common_ambr_count"],
                unit="个",
                label="A/B 共有拉齐 AMBR 数",
                is_exact_ratio=False,
                coverage_status=session_cov_status,
            )
            ab_claims[common_cnt_cm.metric_path] = common_cnt_cm
            ab_act_claims[common_cnt_cm.metric_path] = common_cnt_cm
            if eff_focus == "feature_activation":
                merged = {**ab_act_claims, **activation_claims, **ab_claims, **claims}
            else:
                merged = {**ab_claims, **ab_act_claims, **claims, **activation_claims}
        else:
            if eff_focus == "feature_activation":
                merged = {**activation_claims, **claims}
            else:
                merged = {**claims, **activation_claims}
        return merged, False, all_ambrs_sorted

    # ---------- K > 10: 分层预算（硬上限 MAX_JOINT_CLAIMS = 1500） ----------
    ranked_ambrs = _rank_priority_ambrs(all_ambrs_sorted, per_ds_results, ab_comparison, dataset_ids)
    priority_ambrs = ranked_ambrs[:JOINT_PRIORITY_AMBR_TOP_N]
    remaining_ambrs = ranked_ambrs[JOINT_PRIORITY_AMBR_TOP_N:]

    budgeted: dict[str, ClaimableMetric] = {}

    def _add(cm: ClaimableMetric) -> bool:
        if cm.metric_path in budgeted:
            return True
        if len(budgeted) >= MAX_JOINT_CLAIMS:
            return False
        budgeted[cm.metric_path] = cm
        return True

    def _add_map(m: dict[str, ClaimableMetric]) -> None:
        for cm in m.values():
            if not _add(cm):
                break

    def _make_ab_cm(ak: str, group_k: str, mk: str, dv: dict[str, Any], sub_k: str) -> ClaimableMetric | None:
        if dv.get(sub_k) is None:
            return None
        return ClaimableMetric(
            metric_path=f"$.ab_comparison.per_ambr.{ak}.{group_k}.{mk}.{sub_k}",
            value=dv[sub_k],
            unit=_ab_diff_unit(mk, sub_k),
            label=f"AMBR={ak} {dv['label']} ({sub_k})",
            is_exact_ratio=False,
            coverage_status=session_cov_status,
        )

    # Stage 0: 全部数据集级与交集窗断言（100% 保留）
    if eff_focus == "feature_activation":
        _add_map(ds_level_act_claims)
        _add_map(ds_level_claims)
    else:
        _add_map(ds_level_claims)
        _add_map(ds_level_act_claims)
    if is_ab_mode and ab_comparison is not None:
        _add(
            ClaimableMetric(
                metric_path="$.ab_comparison.common_ambr_count",
                value=ab_comparison["common_ambr_count"],
                unit="个",
                label="A/B 共有拉齐 AMBR 数",
                is_exact_ratio=False,
                coverage_status=session_cov_status,
            )
        )

    # Stage 1: Top-10 优先级 AMBR 全量 per-AMBR 指标 + 去重 A/B delta/rel_pct
    ab_per = (ab_comparison or {}).get("per_ambr") or {}
    sel_sets_by_ds = {did: set(sel_ambrs_by_ds.get(did) or []) for did in dataset_ids}
    deferred_crnti_claims: list[ClaimableMetric] = []

    for ak in priority_ambrs:
        if is_ab_mode and ak in ab_per:
            cmp_item = ab_per[ak]
            if eff_focus == "feature_activation":
                dv_act = (cmp_item.get("l1_diffs") or {}).get("feature_activation_ratio_pct")
                if dv_act:
                    cm = _make_ab_cm(ak, "l1_diffs", "feature_activation_ratio_pct", dv_act, "delta")
                    if cm:
                        _add(cm)
            else:
                for group_k, src_map in (("l2_diffs", cmp_item["l2_diffs"]), ("l1_diffs", cmp_item["l1_diffs"])):
                    for mk, dv in src_map.items():
                        if group_k == "l1_diffs" and mk in _AB_REDUNDANT_L1_ALIAS_KEYS:
                            continue
                        cm_d = _make_ab_cm(ak, group_k, mk, dv, "delta")
                        if cm_d:
                            _add(cm_d)
                        if mk in _AB_REL_PCT_METRIC_KEYS:
                            cm_r = _make_ab_cm(ak, group_k, mk, dv, "rel_pct")
                            if cm_r:
                                _add(cm_r)

        for did in dataset_ids:
            if ak not in sel_sets_by_ds.get(did, set()):
                continue
            bc, ac, cc = _emit_per_ambr_full_ds_claims(
                did,
                labels.get(did, did),
                ak,
                per_ds_results[did],
                feature_flag_field,
                total_crntis_by_ds[did],
                include_per_crnti=True,
            )
            if eff_focus == "feature_activation":
                _add_map(ac)
                _add_map(bc)
            else:
                _add_map(bc)
                _add_map(ac)
            deferred_crnti_claims.extend(cc.values())

    # Stage 2: 其余 (K - 10) AMBR — 紧凑核心 KPI + 去重 A/B delta/rel_pct（按重要度分层，确保所有 AMBR 均获核心覆盖）
    def _emit_compact_ds_metric(did: str, ak: str, layer: str, mk: str, unit: str, mlbl: str) -> None:
        if ak not in sel_sets_by_ds.get(did, set()):
            return
        ds_obj = per_ds_results[did]
        d_lbl = labels.get(did, did)
        if layer == "l2":
            src = ((ds_obj.get("l2_kpis") or {}).get("per_ambr") or {}).get(ak) or {}
            val = src.get(mk)
            if val is not None:
                _add(
                    ClaimableMetric(
                        metric_path=f"$.datasets.{did}.l2_kpis.{ak}.{mk}",
                        value=val,
                        unit=unit,
                        label=f"{d_lbl} AMBR={ak} {mlbl}",
                        is_exact_ratio=False,
                    )
                )
        else:
            sa = ((ds_obj.get("l1_per_ambr") or {}).get(ak) or {}).get("summary") or {}
            sa_cov = str(sa.get("coverage_status") or "complete")
            eff_mk = mk
            if mk == "linear_mean_usrRsrp" and sa.get(mk) is None and sa.get("mean_usrRsrp") is not None:
                eff_mk = "mean_usrRsrp"
            elif mk == "linear_mean_srsUeNiDb" and sa.get(mk) is None and sa.get("mean_srsUeNiDb") is not None:
                eff_mk = "mean_srsUeNiDb"
            val = sa.get(eff_mk)
            if val is not None:
                _add(
                    ClaimableMetric(
                        metric_path=f"$.datasets.{did}.l1_summary.{ak}.{eff_mk}",
                        value=val,
                        unit=unit,
                        label=f"{d_lbl} AMBR={ak} {mlbl}",
                        is_exact_ratio=False,
                        coverage_status=sa_cov,
                    )
                )

    def _emit_compact_ab_metric(ak: str, group_k: str, mk: str, sub_k: str) -> None:
        if not is_ab_mode or ak not in ab_per:
            return
        dv = ((ab_per[ak].get(group_k) or {}).get(mk)) or {}
        cm = _make_ab_cm(ak, group_k, mk, dv, sub_k)
        if cm:
            _add(cm)

    if eff_focus == "feature_activation":
        for ak in remaining_ambrs:
            _emit_compact_ab_metric(ak, "l1_diffs", "feature_activation_ratio_pct", "delta")
            for did in dataset_ids:
                _emit_compact_ds_metric(did, ak, "l1", "feature_activation_ratio_pct", "%", f"{feature_flag_field} 非空有效生效比例")
        for ak in remaining_ambrs:
            for did in dataset_ids:
                _emit_compact_ds_metric(did, ak, "l1", "matched_srs_rows", "条", "匹配 L1 SRS 行数")
                _emit_compact_ds_metric(did, ak, "l1", "feature_non_null_cnt", "条", f"{feature_flag_field} 非空有效行数")
    else:
        # Layer 2A: 头条谱效与特性生效比例 + A/B 差值/相对变化
        for ak in remaining_ambrs:
            _emit_compact_ab_metric(ak, "l2_diffs", "spectral_efficiency", "delta")
            _emit_compact_ab_metric(ak, "l2_diffs", "spectral_efficiency", "rel_pct")
            _emit_compact_ab_metric(ak, "l1_diffs", "feature_activation_ratio_pct", "delta")
            for did in dataset_ids:
                _emit_compact_ds_metric(did, ak, "l2", "spectral_efficiency", "Byte/RB", "谱效 (valid DRB)")
                _emit_compact_ds_metric(did, ak, "l1", "feature_activation_ratio_pct", "%", f"{feature_flag_field} 非空有效生效比例")
        # Layer 2B: 核心质量/干扰/链路指标 + A/B delta
        for ak in remaining_ambrs:
            if len(budgeted) >= MAX_JOINT_CLAIMS:
                break
            _emit_compact_ab_metric(ak, "l2_diffs", "bler_pct", "delta")
            _emit_compact_ab_metric(ak, "l2_diffs", "mean_schRank", "delta")
            _emit_compact_ab_metric(ak, "l2_diffs", "mean_tb0SchMcs", "delta")
            _emit_compact_ab_metric(ak, "l1_diffs", "mean_preSinr", "delta")
            _emit_compact_ab_metric(ak, "l1_diffs", "linear_mean_srsUeNiDb", "delta")
            for did in dataset_ids:
                _emit_compact_ds_metric(did, ak, "l2", "bler_pct", "%", "全量 DRB BLER")
                _emit_compact_ds_metric(did, ak, "l1", "mean_preSinr", "dB", "均值 preSinr")
                _emit_compact_ds_metric(did, ak, "l1", "linear_mean_srsUeNiDb", "dBm", "线性功率均值 srsUeNiDb")
        # Layer 2C: 覆盖/调度补充（在上限余量内填充）
        for ak in remaining_ambrs:
            if len(budgeted) >= MAX_JOINT_CLAIMS:
                break
            _emit_compact_ab_metric(ak, "l1_diffs", "linear_mean_usrRsrp", "delta")
            for did in dataset_ids:
                _emit_compact_ds_metric(did, ak, "l1", "linear_mean_usrRsrp", "dBm", "线性功率均值 usrRsrp")
                _emit_compact_ds_metric(did, ak, "l2", "mean_schRank", "", "均值 schRank")
                _emit_compact_ds_metric(did, ak, "l2", "mean_tb0SchMcs", "", "均值 tb0SchMcs")

    # Stage 3: 若仍有预算余量，补充 Top-10 的 per_crnti 细粒度断言
    for cm in deferred_crnti_claims:
        if not _add(cm):
            break

    return budgeted, True, priority_ambrs


def _resolve_joint_logical_arms(
    rt: ToolRuntime,
    con: Any,
    dataset_ids: list[str],
    mounts: list[SessionDatasetMount] | None,
    labels: dict[str, str],
    *,
    has_l1: bool,
    has_l2: bool,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """用统一挂载拓扑分类器将数据集归组为逻辑分析臂，避免双独立 SINGLE (L1+L2) 误入 A/B 对比。"""
    db_l1_dids: set[str] = set()
    db_l2_dids: set[str] = set()
    if has_l1:
        try:
            db_l1_dids = {
                str(r[0]) for r in con.execute("SELECT DISTINCT dataset_id FROM v_l1_srs_valid WHERE dataset_id IS NOT NULL").fetchall()
            }
        except Exception:
            db_l1_dids = set()
    if has_l2:
        try:
            db_l2_dids = {
                str(r[0]) for r in con.execute("SELECT DISTINCT dataset_id FROM v_l2_537_valid WHERE dataset_id IS NOT NULL").fetchall()
            }
        except Exception:
            db_l2_dids = set()

    mount_arm_by_did: dict[str, str] = {}
    for m in mounts or []:
        if not getattr(m, "enabled", True):
            continue
        did_m = str(getattr(m, "dataset_id", "") or "").strip()
        arm_m = str(getattr(m, "role_arm", "") or "").strip().upper()
        if did_m:
            mount_arm_by_did[did_m] = arm_m

    topo_datasets: list[dict[str, Any]] = []
    for did in dataset_ids:
        sts: list[str] = []
        if did in db_l1_dids:
            sts.append("l1_srs")
        if did in db_l2_dids:
            sts.append("l2_537")
        if not sts and getattr(rt, "db", None) is not None and hasattr(rt.db, "get_dataset"):
            try:
                ds_obj = rt.db.get_dataset(did)
                for st in (getattr(ds_obj, "source_types", None) or []):
                    st_s = str(st or "").strip().lower()
                    if st_s and st_s not in sts:
                        sts.append(st_s)
            except Exception:
                pass
        topo_datasets.append(
            {
                "dataset_id": did,
                "role_arm": mount_arm_by_did.get(did, ""),
                "source_types": sts,
                "enabled": True,
            }
        )

    mount_topo = classify_session_mount_topology(topo_datasets, mounts=mounts)
    topo_kind = str(mount_topo.get("topology") or "SINGLE")

    if topo_kind == "SINGLE_COUPLED_L1_L2":
        l1_dids = [d for d in (mount_topo.get("l1_dataset_ids") or []) if d in dataset_ids] or [
            d for d in dataset_ids if d in db_l1_dids
        ]
        l2_dids = [d for d in (mount_topo.get("l2_dataset_ids") or []) if d in dataset_ids] or [
            d for d in dataset_ids if d in db_l2_dids
        ]
        all_dids = list(dict.fromkeys([*l1_dids, *l2_dids])) or list(dataset_ids)
        arm_id = l2_dids[0] if l2_dids else dataset_ids[0]
        arm_lbl = " + ".join(labels.get(d, d) for d in all_dids)
        return mount_topo, [
            {
                "arm_id": arm_id,
                "label": arm_lbl,
                "l1_dids": l1_dids or [arm_id],
                "l2_dids": l2_dids or [arm_id],
                "all_dids": all_dids,
            }
        ]

    if topo_kind == "AB_DUAL_ARM":
        dids_by_arm: dict[str, list[str]] = {}
        for d in dataset_ids:
            a_tag = mount_arm_by_did.get(d, "")
            if a_tag in ("A", "B"):
                dids_by_arm.setdefault(a_tag, []).append(d)
        if len(dids_by_arm.get("A", [])) + len(dids_by_arm.get("B", [])) == len(dataset_ids) and (
            len(dids_by_arm.get("A", [])) > 1 or len(dids_by_arm.get("B", [])) > 1
        ):
            grouped_arms: list[dict[str, Any]] = []
            for a_tag in ("A", "B"):
                a_dids = dids_by_arm.get(a_tag) or []
                if not a_dids:
                    continue
                a_l1 = [d for d in a_dids if d in db_l1_dids] or list(a_dids)
                a_l2 = [d for d in a_dids if d in db_l2_dids] or list(a_dids)
                arm_id = a_l2[0]
                arm_lbl = " + ".join(labels.get(d, d) for d in a_dids)
                grouped_arms.append(
                    {
                        "arm_id": arm_id,
                        "label": arm_lbl,
                        "l1_dids": a_l1,
                        "l2_dids": a_l2,
                        "all_dids": list(a_dids),
                    }
                )
            if len(grouped_arms) >= 2:
                return mount_topo, grouped_arms

        return mount_topo, [
            {
                "arm_id": d,
                "label": labels.get(d, d),
                "l1_dids": [d],
                "l2_dids": [d],
                "all_dids": [d],
            }
            for d in dataset_ids
        ]

    # SINGLE（单数据集或非双臂默认路径）
    return mount_topo, [
        {
            "arm_id": d,
            "label": labels.get(d, d),
            "l1_dids": [d],
            "l2_dids": [d],
            "all_dids": [d],
        }
        for d in dataset_ids[:1]
    ]


def run_joint_ambr_analysis(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    feature_flag_field: str = "codeUsrSpfFlag",
    target_ambrs: list[str] | None = None,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    max_ambr_charts: int = 30,
    focus_mode: str = "full",
) -> tuple[ToolArtifact, list[ToolArtifact]]:
    """执行固化 5 步 L2 537 + L1 SRS 联合分析：
    - focus_mode='full'：输出步骤 1~4（单组）或步骤 1~5（A/B 双组）全量 KPI 与标准拉齐对比图；
    - focus_mode='feature_activation'：专向按 AMBR 统计特性生效比例（非空有效口径，不被 NULL 稀释），
      全量列出所有 AMBR 并显式披露无 L1 SRS 匹配样本或标志位全空的 AMBR，产出全 AMBR 生效比例对比图。
    返回 (主统计产物 ToolArtifact, 图表产物列表 list[ToolArtifact])。
    """
    t0 = time.perf_counter()
    eff_focus = "feature_activation" if focus_mode == "feature_activation" else "full"
    op_name = "joint_ambr_feature_activation" if eff_focus == "feature_activation" else "joint_ambr_5step"
    qfp = compute_query_fingerprint(
        {
            "tool": "joint_analysis",
            "op": op_name,
            "ds": list(dataset_ids),
            "feature_flag": feature_flag_field,
            "target_ambrs": sorted(target_ambrs) if target_ambrs else [],
            "scope": scope.model_dump() if scope else {},
            "focus_mode": eff_focus,
        }
    )

    labels = rt.get_dataset_labels(dataset_ids, mounts)
    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    activation_claims: dict[str, ClaimableMetric] = {}
    claims: dict[str, ClaimableMetric] = {}
    limitations: list[str] = []
    chart_artifacts: list[ToolArtifact] = []
    per_ds_results: dict[str, Any] = {}
    row_count = 0

    with open_session_duckdb(
        rt.db,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
        threads=rt.settings.duckdb_threads,
        memory_limit=rt.settings.duckdb_memory_limit,
    ) as (con, meta):
        has_l1 = bool(meta.get("has_l1"))
        has_l2 = bool(meta.get("has_l2"))
        l1_cols = set(meta.get("l1_columns") or [])
        l2_cols = set(meta.get("l2_columns") or [])

        if not has_l2:
            limitations.append("当前会话/数据集未挂载 L2 537 跟踪数据，无法执行基于 537 AMBR 的联合分析步骤 1~3。")
            art = rt.register_artifact(
                tool_name="joint_analysis",
                op=op_name,
                evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
                grain=DrillLevel.SEGMENT,
                coverage_status="unknown",
                query_fingerprint=qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="joint_analysis",
                    op=op_name,
                    dataset_ids=dataset_ids,
                    metrics=["ambr", "spectral_efficiency"],
                    evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
                    drill_level=DrillLevel.SEGMENT,
                    scope=scope,
                ),
                row_count=0,
                brief_highlights="未检测到 L2 537 跟踪数据，请先通过 attach-l2 挂载 537 CSV",
                summary_dict={
                    "available": False,
                    "focus_mode": eff_focus,
                    "has_l1": has_l1,
                    "has_l2": False,
                    "dataset_labels": labels,
                },
                claimable_metrics={},
                limitations=limitations,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )
            return art, []

        if not has_l1:
            limitations.append("当前数据集未挂载 L1 SRS 跟踪数据，将仅输出 L2 537 步骤 1~3 指标与图表，跳过步骤 4 L1 SRS 统计。")

        session_scs_khz = resolve_session_scs_khz(rt.db, con, dataset_ids, meta)
        audit_cnt_by_ds: dict[str, int] = {}
        try:
            for aud_did, aud_cnt in con.execute(
                "SELECT dataset_id, COUNT(*) FROM v_audit_rows GROUP BY dataset_id"
            ).fetchall():
                audit_cnt_by_ds[str(aud_did)] = int(aud_cnt or 0)
        except Exception:
            audit_cnt_by_ds = {}
        session_audit_cnt = sum(audit_cnt_by_ds.values())
        any_l1_partial = False
        dual_caliber_notes: list[str] = []
        multi_ue_conflation_warnings: list[dict[str, Any]] = []
        env_confounder_warnings: list[str] = []
        sel_ambrs_by_ds: dict[str, list[str]] = {}
        overlap_bounds_by_ds: dict[str, tuple[int, int, str] | None] = {}
        cropped_l2_ambrs_by_ds: dict[str, set[str]] = {}
        ds_scs_by_ds: dict[str, int] = {}
        joint_file_idx_map: dict[str, int] = {}

        mount_topo, logical_arms = _resolve_joint_logical_arms(
            rt,
            con,
            dataset_ids,
            mounts,
            labels,
            has_l1=has_l1,
            has_l2=has_l2,
        )
        arm_by_id: dict[str, dict[str, Any]] = {arm["arm_id"]: arm for arm in logical_arms}
        active_arm_ids: list[str] = [arm["arm_id"] for arm in logical_arms]
        arm_labels: dict[str, str] = {**labels, **{arm["arm_id"]: arm["label"] for arm in logical_arms}}

        # 针对每个逻辑分析臂执行步骤 1 ~ 4（O(D) 批处理 SQL；支持 SINGLE_COUPLED_L1_L2 跨数据集 L1+L2 关联）
        for arm in logical_arms:
            did = arm["arm_id"]
            arm_l1_dids = arm["l1_dids"]
            arm_l2_dids = arm["l2_dids"]
            arm_all_dids = arm["all_dids"]
            ds_scs_khz = resolve_session_scs_khz(rt.db, con, arm_all_dids, meta)
            ds_scs_by_ds[did] = ds_scs_khz
            ov_info = compute_l1_l2_overlap_window(
                con,
                did,
                l1_cols,
                l2_cols,
                has_l1=has_l1,
                has_l2=has_l2,
                scs_khz=ds_scs_khz,
                l1_dataset_ids=arm_l1_dids,
                l2_dataset_ids=arm_l2_dids,
            )
            overlap_win = ov_info["overlap_window"]
            l1_full_rng = ov_info["l1_full_range"]
            l2_full_rng = ov_info["l2_full_range"]
            overlap_bounds: tuple[int, int, str] | None = None
            if (
                has_l1
                and has_l2
                and overlap_win.get("has_overlap")
                and overlap_win.get("applied")
                and overlap_win.get("start_epoch_ms") is not None
                and overlap_win.get("end_epoch_ms") is not None
            ):
                overlap_bounds = (
                    int(overlap_win["start_epoch_ms"]),
                    int(overlap_win["end_epoch_ms"]),
                    str(overlap_win.get("time_scale") or "wall"),
                )
            overlap_bounds_by_ds[did] = overlap_bounds

            # 步骤 1 保留全量 L2 扫描，确保不丢弃无 L1 匹配的 AMBR（如 only_in_a / coverage_audit）
            mapping = extract_ambr_crnti_mapping(con, arm_l2_dids, l2_cols, scs_khz=ds_scs_khz)
            # 步骤 2 对重叠 L1∩L2 执行严格交集窗裁剪（若仅单层或无墙钟则全量）
            kpis = compute_l2_537_user_kpis(
                con,
                arm_l2_dids,
                l2_cols,
                overlap_bounds_ms=overlap_bounds,
                scs_khz=ds_scs_khz,
            )
            ambrs_dict = mapping.get("ambrs") or {}
            shared_set = set(mapping.get("shared_crntis_across_ambrs") or [])

            sel_ambrs = _sort_ambr_keys(ambrs_dict.keys())
            if target_ambrs:
                t_set = {str(x).strip() for x in target_ambrs}
                sel_ambrs = [a for a in sel_ambrs if a in t_set]
            sel_ambrs_by_ds[did] = sel_ambrs

            l2_series_per_ambr: dict[str, Any] = {}
            l1_per_ambr: dict[str, Any] = {}
            l1_matched_with_flag: list[str] = []
            l1_flag_all_null: list[str] = []
            l1_no_srs_match: list[str] = []
            unmatched_reasons: dict[str, str] = {}
            cropped_l2_ambrs: set[str] = set()
            l2_only_unmatched_ambrs: list[str] = []
            cropped_ambr_keys = set((kpis.get("per_ambr") or {}).keys())

            if has_l1 and sel_ambrs:
                sel_entries = {ak: ambrs_dict[ak] for ak in sel_ambrs}
                arm_audit_cnt = sum(audit_cnt_by_ds.get(d, 0) for d in arm_all_dids)
                l1_per_ambr = compute_l1_srs_batch_summary_and_series(
                    con,
                    arm_l1_dids,
                    sel_entries,
                    l1_cols,
                    feature_flag_field=feature_flag_field,
                    shared_crntis=shared_set,
                    time_window_tol_ms=0,
                    overlap_bounds_ms=overlap_bounds,
                    scs_khz=ds_scs_khz,
                    audit_cnt=arm_audit_cnt,
                    build_series=(eff_focus != "feature_activation"),
                    file_idx_map=joint_file_idx_map,
                )

            for ak in sel_ambrs:
                matched_l1_cnt = 0
                if has_l1:
                    sa_cur = (l1_per_ambr.get(ak) or {}).get("summary") or {}
                    if str(sa_cur.get("coverage_status") or "") == "partial":
                        any_l1_partial = True
                    matched_l1_cnt = int(sa_cur.get("matched_srs_rows") or 0)
                    row_count += matched_l1_cnt
                    st = str(sa_cur.get("l1_match_status") or "no_srs_match")
                    if st == "matched_with_flag":
                        l1_matched_with_flag.append(ak)
                    elif st == "matched_flag_all_null":
                        l1_flag_all_null.append(ak)
                        if sa_cur.get("l1_unmatched_reason"):
                            unmatched_reasons[ak] = str(sa_cur["l1_unmatched_reason"])
                    else:
                        l1_no_srs_match.append(ak)
                        if sa_cur.get("l1_unmatched_reason"):
                            unmatched_reasons[ak] = str(sa_cur["l1_unmatched_reason"])
                else:
                    l1_no_srs_match.append(ak)
                    unmatched_reasons[ak] = "当前数据集未挂载 L1 SRS 跟踪数据"

                # Decision 2: 具备 L1∩L2 跨层匹配的 AMBR 严格按交集窗裁切；无 L1 匹配的纯 L2 AMBR
                # 无论是完全在交集窗外还是跨越交集窗边界，其 L2 KPI 与 L2 序列统一保留单层全量（消除 KPI 与序列口径分裂）
                if has_l1 and matched_l1_cnt > 0:
                    cropped_l2_ambrs.add(ak)
                elif matched_l1_cnt == 0 and overlap_bounds is not None:
                    l2_only_unmatched_ambrs.append(ak)

            cropped_l2_ambrs_by_ds[did] = cropped_l2_ambrs

            if l2_only_unmatched_ambrs:
                full_kpis = compute_l2_537_user_kpis(
                    con,
                    arm_l2_dids,
                    l2_cols,
                    overlap_bounds_ms=None,
                    scs_khz=ds_scs_khz,
                )
                full_per_ambr = full_kpis.get("per_ambr") or {}
                full_per_crnti = full_kpis.get("per_crnti") or {}
                for ak_out in l2_only_unmatched_ambrs:
                    fk = full_per_ambr.get(ak_out)
                    if fk:
                        kpis.setdefault("per_ambr", {})[ak_out] = {
                            **fk,
                            "outside_l1_overlap": ak_out not in cropped_ambr_keys,
                            "l2_only_full_window": True,
                        }
                        # 同步更新 per_crnti，保持与全量 L2 KPI 严格一致
                        for c_k, c_v in full_per_crnti.items():
                            if str(c_k).startswith(f"{ak_out}:"):
                                kpis.setdefault("per_crnti", {})[c_k] = c_v

            l1_cov_audit = {
                "total_ambr_count": len(sel_ambrs),
                "matched_with_flag_count": len(l1_matched_with_flag),
                "matched_with_flag_ambrs": l1_matched_with_flag,
                "flag_all_null_count": len(l1_flag_all_null),
                "flag_all_null_ambrs": l1_flag_all_null,
                "no_srs_match_count": len(l1_no_srs_match),
                "no_srs_match_ambrs": l1_no_srs_match,
                "per_ambr_unmatched_reasons": unmatched_reasons,
            }

            d_lbl = arm_labels.get(did, did)
            if has_l1 and overlap_win.get("available"):
                if not overlap_win.get("has_overlap"):
                    limitations.append(
                        f"[OVERLAP_DISJOINT] 数据集「{d_lbl}」L1({l1_full_rng.get('start_hms')}~{l1_full_rng.get('end_hms')}) "
                        f"与 L2({l2_full_rng.get('start_hms')}~{l2_full_rng.get('end_hms')}) 墙钟时间无交集（重叠 0s），"
                        "无法执行跨层同步拉齐。"
                    )
                elif overlap_win.get("is_partial_overlap"):
                    ov_pct = round(float(overlap_win.get("overlap_ratio") or 0.0) * 100.0, 2)
                    limitations.append(
                        f"[OVERLAP_WINDOW] 数据集「{d_lbl}」L1 全量窗 {l1_full_rng.get('start_hms')}~{l1_full_rng.get('end_hms')} "
                        f"与 L2 全量窗 {l2_full_rng.get('start_hms')}~{l2_full_rng.get('end_hms')} 仅部分重叠，"
                        f"跨层联合指标与序列已严格裁切至交集窗 {overlap_win.get('start_hms')}~{overlap_win.get('end_hms')}"
                        f"（时长 {overlap_win.get('duration_s')}s，重叠率 {ov_pct}%）；单层视图保留各自 100% 全量数据。"
                    )

            if has_l1 and l1_no_srs_match:
                limitations.append(
                    f"数据集「{d_lbl}」共有 {len(l1_no_srs_match)} 个 AMBR（{', '.join(l1_no_srs_match)}）"
                    f"在 L1 SRS 有效跟踪中无匹配样本，无法计算 {feature_flag_field} 生效比例。"
                )
            if has_l1 and l1_flag_all_null:
                limitations.append(
                    f"数据集「{d_lbl}」共有 {len(l1_flag_all_null)} 个 AMBR（{', '.join(l1_flag_all_null)}）"
                    f"虽匹配到 L1 SRS 行，但 {feature_flag_field} 非空有效样本为 0（全 NULL 或全 DTX），无法计算非空生效比例。"
                )

            per_ds_results[did] = {
                "dataset_id": did,
                "label": d_lbl,
                "l1_dataset_ids": list(arm_l1_dids),
                "l2_dataset_ids": list(arm_l2_dids),
                "scs_khz": ds_scs_khz,
                "overlap_window": overlap_win,
                "l1_full_range": l1_full_rng,
                "l2_full_range": l2_full_rng,
                "ambr_mapping": mapping,
                "l2_kpis": kpis,
                "l2_series_per_ambr": l2_series_per_ambr,
                "l1_per_ambr": l1_per_ambr,
                "l1_coverage_audit": l1_cov_audit,
            }

            # 注册交集时间窗与单层全量时间窗可核验断言（数据集级始终 100% 保留）
            if overlap_win.get("available"):
                claims[f"$.datasets.{did}.overlap_window.duration_s"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.overlap_window.duration_s",
                    value=float(overlap_win.get("duration_s") or 0.0),
                    unit="s",
                    label=f"{d_lbl} L1∩L2 严格交集窗时长",
                    is_exact_ratio=False,
                )
                claims[f"$.datasets.{did}.overlap_window.overlap_ratio"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.overlap_window.overlap_ratio",
                    value=float(overlap_win.get("overlap_ratio") or 0.0),
                    unit="",
                    label=f"{d_lbl} L1∩L2 时间窗重叠率",
                    is_exact_ratio=False,
                )
            if l1_full_rng.get("available") and l1_full_rng.get("duration_s") is not None:
                claims[f"$.datasets.{did}.l1_full_range.duration_s"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.l1_full_range.duration_s",
                    value=float(l1_full_rng["duration_s"]),
                    unit="s",
                    label=f"{d_lbl} L1 全量观测时长",
                    is_exact_ratio=False,
                )
            if l2_full_rng.get("available") and l2_full_rng.get("duration_s") is not None:
                claims[f"$.datasets.{did}.l2_full_range.duration_s"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.l2_full_range.duration_s",
                    value=float(l2_full_rng["duration_s"]),
                    unit="s",
                    label=f"{d_lbl} L2 全量观测时长",
                    is_exact_ratio=False,
                )

            # 注册数据集级 L1 覆盖审计计数断言与 AMBR 总数
            if mapping.get("ambr_count") is not None:
                claims[f"$.datasets.{did}.ambr_mapping.ambr_count"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.ambr_mapping.ambr_count",
                    value=int(mapping["ambr_count"]),
                    unit="个",
                    label=f"{d_lbl} 识别 AMBR 用户数",
                    is_exact_ratio=False,
                )
            for ck_name, ck_lbl in (
                ("total_ambr_count", "AMBR 总数"),
                ("matched_with_flag_count", "具备有效非空标志位 AMBR 数"),
                ("flag_all_null_count", "SRS匹配但标志位全空 AMBR 数"),
                ("no_srs_match_count", "L1 SRS 无匹配样本 AMBR 数"),
            ):
                activation_claims[f"$.datasets.{did}.l1_coverage_audit.{ck_name}"] = ClaimableMetric(
                    metric_path=f"$.datasets.{did}.l1_coverage_audit.{ck_name}",
                    value=l1_cov_audit[ck_name],
                    unit="个",
                    label=f"{d_lbl} {ck_lbl}",
                    is_exact_ratio=False,
                )

            # 针对全部 AMBR 执行双口径提示、crnti_count 写回与多 UE 混叠预警（不受分层断言预算裁剪）
            for ak in sel_ambrs:
                ka = (kpis.get("per_ambr") or {}).get(ak) or {}
                err_r = ka.get("sch_err_ratio_pct")
                bler_r = ka.get("bler_pct")
                nack_r = ka.get("harq_nack_ratio_pct")
                if (
                    (err_r is not None and float(err_r) > 0.0)
                    or (bler_r is not None and float(bler_r) > 0.0)
                    or (nack_r is not None and float(nack_r) > 0.0)
                ):
                    dc_parts = [f"all_drb={ka.get('all_drb_rows')} / valid_drb={ka.get('valid_drb_rows')}"]
                    if err_r is not None and float(err_r) > 0.0:
                        dc_parts.append(f"schErr!=0x0占比={err_r}%")
                    if bler_r is not None and float(bler_r) > 0.0:
                        dc_parts.append(f"BLER={bler_r}%")
                    if nack_r is not None and float(nack_r) > 0.0 and nack_r != bler_r:
                        dc_parts.append(f"HARQ_NACK={nack_r}%")
                    if ka.get("all_drb_spectral_efficiency") is not None and ka.get("spectral_efficiency") is not None:
                        dc_parts.append(
                            f"全量DRB谱效={ka['all_drb_spectral_efficiency']} vs 有效DRB谱效={ka['spectral_efficiency']} Byte/RB"
                        )
                    note_dc = f"[DUAL_CALIBER] {d_lbl} AMBR={ak}: " + "，".join(dc_parts)
                    dual_caliber_notes.append(note_dc)
                    limitations.append(note_dc)

                ambr_meta = ambrs_dict.get(ak) or {}
                crnti_list_ak = list(ambr_meta.get("crnti_list") or [])
                crnti_cnt_val = len(crnti_list_ak)
                ambr_meta["crnti_count"] = crnti_cnt_val

                if crnti_cnt_val > 1:
                    sa = (l1_per_ambr.get(ak) or {}).get("summary") or {}
                    l2_per_c = ka.get("per_crnti") or {}
                    l1_per_c = sa.get("per_crnti") or {}
                    c_entries = ambr_meta.get("crntis") or []
                    has_concurrent = False
                    for i_c in range(len(c_entries)):
                        s1 = int(c_entries[i_c].get("start_epoch_ms") or 0)
                        e1 = int(c_entries[i_c].get("end_epoch_ms") or 0)
                        for j_c in range(i_c + 1, len(c_entries)):
                            s2 = int(c_entries[j_c].get("start_epoch_ms") or 0)
                            e2 = int(c_entries[j_c].get("end_epoch_ms") or 0)
                            if max(s1, s2) <= min(e1, e2):
                                has_concurrent = True
                                break
                        if has_concurrent:
                            break
                    ue_bits: list[str] = []
                    scissors_crntis: list[str] = []
                    for ck_id in crnti_list_ak[:8]:
                        lc2 = l2_per_c.get(ck_id) or {}
                        lc1 = l1_per_c.get(ck_id) or {}
                        if lc2.get("rank_scissors_flag"):
                            scissors_crntis.append(ck_id)
                        seg_parts = []
                        if lc2.get("mean_suRank") is not None and lc2.get("mean_schRank") is not None:
                            seg_parts.append(
                                f"suRank={lc2['mean_suRank']}/schRank={lc2['mean_schRank']}(gap={lc2.get('mean_rank_gap')})"
                            )
                        if lc2.get("bler_pct") is not None:
                            seg_parts.append(f"BLER={lc2['bler_pct']}%")
                        if lc1.get("linear_mean_srsUeNiDb") is not None:
                            seg_parts.append(f"NI={lc1['linear_mean_srsUeNiDb']}dBm")
                        if lc1.get("mean_preSinr") is not None:
                            seg_parts.append(f"preSinr={lc1['mean_preSinr']}dB")
                        ue_bits.append(f"CRNTI={ck_id}({', '.join(seg_parts) or 'L2/L1见明细'})")
                    conc_tag = "同时并发在线（多 UE 共享同 AMBR 档位）" if has_concurrent else "含多个 CRNTI"
                    warn_msg = (
                        f"[MULTI_UE_CONFLATION] {d_lbl} AMBR={ak} 下检测到 {crnti_cnt_val} 个 CRNTI ({', '.join(crnti_list_ak[:8])}) "
                        f"{conc_tag}，请结合 per_crnti 分用户指标诊断避免 AMBR 汇总混叠：" + "；".join(ue_bits)
                    )
                    limitations.append(warn_msg)
                    multi_ue_conflation_warnings.append(
                        {
                            "dataset_id": did,
                            "label": d_lbl,
                            "ambr": ak,
                            "crntis": crnti_list_ak,
                            "concurrent_overlap": has_concurrent,
                            "scissors_crntis": scissors_crntis,
                            "message": warn_msg,
                        }
                    )

        session_cov_status: str = "partial" if (session_audit_cnt > 0 or any_l1_partial) else "complete"
        if session_audit_cnt > 0:
            limitations.append(
                f"检测到 v_audit_rows 存在 {session_audit_cnt} 条流控截断或结构异常行，联合分析产物已标记 coverage_status='partial'。"
            )

        # 步骤 5：仅在真正 A/B 双臂拓扑下按相同 AMBR 拉齐 A/B 两组细化对比（SINGLE_COUPLED_L1_L2 走单臂耦合路径）
        ab_comparison: dict[str, Any] | None = None
        is_ab_mode = len(active_arm_ids) >= 2
        if is_ab_mode:
            did_a, did_b = active_arm_ids[0], active_arm_ids[1]
            ab_comparison = compare_joint_ambr_ab(
                per_ds_results[did_a],
                per_ds_results[did_b],
                label_a=arm_labels.get(did_a, did_a),
                label_b=arm_labels.get(did_b, did_b),
            )
            ab_comparison["common_ambrs"] = _sort_ambr_keys(ab_comparison.get("common_ambrs") or [])
            ab_comparison["only_in_a"] = _sort_ambr_keys(ab_comparison.get("only_in_a") or [])
            ab_comparison["only_in_b"] = _sort_ambr_keys(ab_comparison.get("only_in_b") or [])
            ab_comparison["common_ambr_count"] = len(ab_comparison["common_ambrs"])
            if not ab_comparison["common_ambrs"]:
                limitations.append(
                    f"两组数据集未找到相同 AMBR（{arm_labels.get(did_a, did_a)} 独有: {ab_comparison['only_in_a']}；"
                    f"{arm_labels.get(did_b, did_b)} 独有: {ab_comparison['only_in_b']}），严禁跨不同用户强行拉齐。"
                )
            for ak in ab_comparison["common_ambrs"]:
                cmp_item = ab_comparison["per_ambr"][ak]
                for ew in cmp_item.get("env_warnings") or []:
                    ew_msg = f"[ENV_CONFOUNDER] {ew}"
                    env_confounder_warnings.append(ew_msg)
                    limitations.append(ew_msg)

        # 步骤 3（O(D) 批处理）：仅对真正选中出图的 AMBR 执行单次逻辑臂级 L2 时序批量扫描
        selected_chart_ambrs: list[str] = []
        selected_chart_dids: list[str] = []
        if eff_focus != "feature_activation":
            if is_ab_mode and ab_comparison:
                cand_chart_ambrs = list(ab_comparison["common_ambrs"])
                if target_ambrs:
                    t_set = {str(x).strip() for x in target_ambrs}
                    cand_chart_ambrs = [a for a in cand_chart_ambrs if a in t_set]
                selected_chart_ambrs = cand_chart_ambrs[:max_ambr_charts]
                selected_chart_dids = list(active_arm_ids[:2])
            else:
                did0 = active_arm_ids[0]
                cand_chart_ambrs = list(sel_ambrs_by_ds.get(did0) or [])
                selected_chart_ambrs = cand_chart_ambrs[:max_ambr_charts]
                selected_chart_dids = [did0]

            selected_chart_set = set(selected_chart_ambrs)
            charted_dids_set = set(selected_chart_dids)
            for c_did in selected_chart_dids:
                ds_sel_ambrs = sel_ambrs_by_ds.get(c_did) or []
                c_ambrs_in_ds = [ak for ak in selected_chart_ambrs if ak in set(ds_sel_ambrs)]
                c_l2_dids = (arm_by_id.get(c_did) or {}).get("l2_dids") or [c_did]
                if c_ambrs_in_ds:
                    batched_l2 = extract_l2_537_batch_series(
                        con,
                        c_l2_dids,
                        c_ambrs_in_ds,
                        l2_cols,
                        scs_khz=ds_scs_by_ds.get(c_did, session_scs_khz),
                        overlap_bounds_ms=overlap_bounds_by_ds.get(c_did),
                        cropped_ambrs=cropped_l2_ambrs_by_ds.get(c_did),
                        file_idx_map=joint_file_idx_map,
                    )
                    per_ds_results[c_did]["l2_series_per_ambr"] = batched_l2
                    for ak in c_ambrs_in_ds:
                        row_count += int((batched_l2.get(ak) or {}).get("sample_count") or 0)
                k_map = (per_ds_results[c_did].get("l2_kpis") or {}).get("per_ambr") or {}
                for ak in ds_sel_ambrs:
                    if ak not in selected_chart_set:
                        row_count += int((k_map.get(ak) or {}).get("valid_drb_rows") or 0)
            for other_did in active_arm_ids:
                if other_did not in charted_dids_set:
                    k_map = (per_ds_results[other_did].get("l2_kpis") or {}).get("per_ambr") or {}
                    for ak in sel_ambrs_by_ds.get(other_did) or []:
                        row_count += int((k_map.get(ak) or {}).get("valid_drb_rows") or 0)

        chart_file_map = resolve_chart_file_map(meta, file_idx_map=joint_file_idx_map)

        claims, claim_budget_applied, priority_ambrs = _emit_joint_claims(
            dataset_ids=active_arm_ids,
            labels=arm_labels,
            per_ds_results=per_ds_results,
            sel_ambrs_by_ds=sel_ambrs_by_ds,
            ab_comparison=ab_comparison,
            feature_flag_field=feature_flag_field,
            eff_focus=eff_focus,
            session_cov_status=session_cov_status,
            ds_level_claims=claims,
            ds_level_act_claims=activation_claims,
        )

    # ---------- 生成固化 5 组标准时序图表（单组单面板 / A-B 双组上下拉齐分面） ----------
    def _register_joint_chart(
        *,
        chart_tag: str,
        ambr_key: str,
        title: str,
        subtitle: str,
        facets: list[dict[str, Any]],
        coverage_status: str | None = None,
    ) -> ToolArtifact | None:
        eff_cov = coverage_status or session_cov_status
        if not any(any(s.get("data") for s in (fc.get("series") or [])) for fc in facets):
            return None
        spec = build_joint_timeseries_chart_spec(
            artifact_id="pending",
            title=title,
            subtitle=subtitle,
            facets=facets,
            dataset_labels=labels,
            drill_level=DrillLevel.SEGMENT,
            coverage_status=eff_cov,
            file_map=chart_file_map,
        )
        spec.scs_khz = session_scs_khz
        pts_cnt = sum(len(s.data) for s in spec.series)
        c_qfp = compute_query_fingerprint(
            {"tool": "joint_analysis_chart", "tag": chart_tag, "ambr": ambr_key, "ds": list(dataset_ids), "flag": feature_flag_field}
        )
        return rt.register_artifact(
            tool_name="joint_analysis",
            op=f"chart_{chart_tag}",
            evidence_type=EvidenceType.SCATTER_CHART,
            grain=DrillLevel.SEGMENT,
            coverage_status=eff_cov,
            query_fingerprint=c_qfp,
            semantic_fingerprint=compute_semantic_fingerprint(
                tool_name="joint_analysis",
                op=f"chart_{chart_tag}_{ambr_key}",
                dataset_ids=dataset_ids,
                metrics=[chart_tag, ambr_key],
                evidence_type=EvidenceType.SCATTER_CHART,
                drill_level=DrillLevel.SEGMENT,
                scope=scope,
            ),
            row_count=pts_cnt,
            brief_highlights=f"已生成 {title}（{len(spec.series)} 条曲线，{len(spec.mark_lines)} 条 BWP/重配竖虚线）",
            summary_dict={
                "chart_tag": chart_tag,
                "ambr": ambr_key,
                "title": title,
                "mark_line_count": len(spec.mark_lines),
                "series_count": len(spec.series),
                "points": pts_cnt,
            },
            chart_spec=spec,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
        )

    def _build_5_charts_for_ambr(ambr_key: str, ds_pair: list[str]) -> None:
        is_pair = len(ds_pair) >= 2
        tag_suffix = "ab" if is_pair else "single"
        arm_desc = " vs ".join(arm_labels.get(d, d) for d in ds_pair[:2])

        def _s_entry(name: str, data: list[Any], role: str, prov: dict[str, Any] | None = None) -> dict[str, Any]:
            ent: dict[str, Any] = {"name": name, "data": data or [], "role": role}
            if isinstance(prov, dict):
                if prov.get("csv_times"):
                    ent["csv_times"] = prov["csv_times"]
                if prov.get("pointers"):
                    ent["pointers"] = prov["pointers"]
            return ent

        # 1) 步骤 3 图1：L2 suRank & schRank
        facets_rank: list[dict[str, Any]] = []
        facets_mcs: list[dict[str, Any]] = []
        facets_rho: list[dict[str, Any]] = []
        facets_bf: list[dict[str, Any]] = []
        facets_port: list[dict[str, Any]] = []

        for d_id in ds_pair[:2]:
            d_lbl = arm_labels.get(d_id, d_id)
            ds_obj = per_ds_results[d_id]
            l2s = (ds_obj.get("l2_series_per_ambr") or {}).get(ambr_key) or {}
            l2_cells = [c for c in (l2s.get("cells") or []) if c]
            l2_rank_by_cell = l2s.get("rank_series_by_cell") or {}
            l2_mcs_by_cell = l2s.get("mcs_series_by_cell") or {}
            l2_rank_by_cell_p = l2s.get("rank_series_by_cell_prov") or {}
            l2_mcs_by_cell_p = l2s.get("mcs_series_by_cell_prov") or {}
            if len(l2_cells) > 1:
                for ck in l2_cells[:4]:
                    rs_c = l2_rank_by_cell.get(ck) or {}
                    ms_c = l2_mcs_by_cell.get(ck) or {}
                    rs_cp = l2_rank_by_cell_p.get(ck) or {}
                    ms_cp = l2_mcs_by_cell_p.get(ck) or {}
                    f_lbl = f"{d_lbl} · 小区 {ck} · AMBR {ambr_key}"
                    s_sfx = f" ({d_lbl}/小区{ck})" if is_pair else f" (小区{ck})"
                    facets_rank.append(
                        {
                            "facet_label": f_lbl,
                            "y_axis_name": f"Rank (小区{ck})",
                            "series": [
                                _s_entry(f"suRank{s_sfx}", rs_c.get("suRank") or [], "normal", rs_cp.get("suRank")),
                                _s_entry(f"schRank{s_sfx}", rs_c.get("schRank") or [], "normal", rs_cp.get("schRank")),
                            ],
                            "mark_lines": [],
                        }
                    )
                    facets_mcs.append(
                        {
                            "facet_label": f_lbl,
                            "y_axis_name": f"MCS (小区{ck})",
                            "series": [
                                _s_entry(f"cw0SuMcs{s_sfx}", ms_c.get("cw0SuMcs") or [], "normal", ms_cp.get("cw0SuMcs")),
                                _s_entry(f"tb0SchMcs{s_sfx}", ms_c.get("tb0SchMcs") or [], "normal", ms_cp.get("tb0SchMcs")),
                            ],
                            "mark_lines": [],
                        }
                    )
            else:
                rs = l2s.get("rank_series") or {}
                ms = l2s.get("mcs_series") or {}
                rs_p = l2s.get("rank_series_prov") or {}
                ms_p = l2s.get("mcs_series_prov") or {}
                c_tag = f" · 小区 {l2_cells[0]}" if (len(l2_cells) == 1 and l2_cells[0] != "default_cell") else ""
                facets_rank.append(
                    {
                        "facet_label": f"{d_lbl}{c_tag} · AMBR {ambr_key}",
                        "y_axis_name": f"Rank ({d_lbl})",
                        "series": [
                            _s_entry(f"suRank ({d_lbl})" if is_pair else "suRank", rs.get("suRank") or [], "normal", rs_p.get("suRank")),
                            _s_entry(f"schRank ({d_lbl})" if is_pair else "schRank", rs.get("schRank") or [], "normal", rs_p.get("schRank")),
                        ],
                        "mark_lines": [],
                    }
                )
                facets_mcs.append(
                    {
                        "facet_label": f"{d_lbl}{c_tag} · AMBR {ambr_key}",
                        "y_axis_name": f"MCS ({d_lbl})",
                        "series": [
                            _s_entry(f"cw0SuMcs ({d_lbl})" if is_pair else "cw0SuMcs", ms.get("cw0SuMcs") or [], "normal", ms_p.get("cw0SuMcs")),
                            _s_entry(f"tb0SchMcs ({d_lbl})" if is_pair else "tb0SchMcs", ms.get("tb0SchMcs") or [], "normal", ms_p.get("tb0SchMcs")),
                        ],
                        "mark_lines": [],
                    }
                )

            l1_obj = (ds_obj.get("l1_per_ambr") or {}).get(ambr_key) or {}
            l1_cells = [c for c in (l1_obj.get("cells") or []) if c]
            l1_by_cell = l1_obj.get("series_by_cell") or {}
            l1_by_cell_p = l1_obj.get("series_by_cell_prov") or {}
            bwp_by_cell = l1_obj.get("bwp_mark_lines_by_cell") or {}
            flag_name = (l1_obj.get("summary") or {}).get("feature_flag_field") or feature_flag_field

            max_rho_k = 2
            max_bf_k = 2

            def _append_l1_facets(
                f_lbl: str,
                y_sfx: str,
                s_sfx: str,
                l1s_map: dict[str, Any],
                mls: list[dict[str, Any]],
                l1p_map: dict[str, Any] | None = None,
            ) -> None:
                nonlocal max_rho_k, max_bf_k
                p_root = l1p_map or {}
                rho_s = l1s_map.get("cheReliaRho_norm") or {}
                rho_p = p_root.get("cheReliaRho_norm") or {}
                rho_keys = [
                    k for k in sorted(rho_s.keys())
                    if k != "feature_flag" and (rho_s.get(k) or k in ("cheReliaRho[0]", "cheReliaRho[1]"))
                ]
                if not rho_keys:
                    rho_keys = ["cheReliaRho[0]", "cheReliaRho[1]"]
                max_rho_k = max(max_rho_k, len(rho_keys))
                rho_list = [
                    _s_entry(f"{rk.replace('/32767', '')}{s_sfx}", rho_s.get(rk) or [], "normal", rho_p.get(rk))
                    for rk in rho_keys
                ]
                if rho_s.get("feature_flag"):
                    rho_list.append(_s_entry(f"{flag_name}{s_sfx}", rho_s["feature_flag"], "flag_overlay", rho_p.get("feature_flag")))
                facets_rho.append(
                    {
                        "facet_label": f_lbl,
                        "y_axis_name": f"信道可靠性 ρ ({y_sfx})",
                        "series": rho_list,
                        "mark_lines": mls,
                    }
                )

                bf_s = l1s_map.get("instBfSinrGain") or {}
                bf_p = p_root.get("instBfSinrGain") or {}
                bf_keys = [
                    k for k in sorted(bf_s.keys())
                    if k != "feature_flag" and (bf_s.get(k) or k in ("instBfSinrGain[0]", "instBfSinrGain[1]"))
                ]
                if not bf_keys:
                    bf_keys = ["instBfSinrGain[0]", "instBfSinrGain[1]"]
                max_bf_k = max(max_bf_k, len(bf_keys))
                bf_list = [
                    _s_entry(f"{bk}{s_sfx}", bf_s.get(bk) or [], "normal", bf_p.get(bk))
                    for bk in bf_keys
                ]
                if bf_s.get("feature_flag"):
                    bf_list.append(_s_entry(f"{flag_name}{s_sfx}", bf_s["feature_flag"], "flag_overlay", bf_p.get("feature_flag")))
                facets_bf.append(
                    {
                        "facet_label": f_lbl,
                        "y_axis_name": f"BF Gain dB ({y_sfx})",
                        "series": bf_list,
                        "mark_lines": mls,
                    }
                )

                pt_s = l1s_map.get("portFreqRsrpUser") or {}
                pt_p = p_root.get("portFreqRsrpUser") or {}
                pt_list = [
                    _s_entry(
                        f"portFreqRsrpUser[{i}]{s_sfx}",
                        pt_s.get(f"portFreqRsrpUser[{i}]") or [],
                        "normal",
                        pt_p.get(f"portFreqRsrpUser[{i}]"),
                    )
                    for i in range(4)
                ]
                if pt_s.get("feature_flag"):
                    pt_list.append(_s_entry(f"{flag_name}{s_sfx}", pt_s["feature_flag"], "flag_overlay", pt_p.get("feature_flag")))
                facets_port.append(
                    {
                        "facet_label": f_lbl,
                        "y_axis_name": f"Port RSRP dBm ({y_sfx})",
                        "series": pt_list,
                        "mark_lines": mls,
                    }
                )

            if len(l1_cells) > 1:
                for ck in l1_cells[:4]:
                    c_map = l1_by_cell.get(ck) or {}
                    c_mls = bwp_by_cell.get(ck) or []
                    _append_l1_facets(
                        f"{d_lbl} · 小区 {ck} · AMBR {ambr_key}",
                        f"{d_lbl}/小区{ck}" if is_pair else f"小区{ck}",
                        f" ({d_lbl}/小区{ck})" if is_pair else f" (小区{ck})",
                        c_map,
                        c_mls,
                        l1_by_cell_p.get(ck) or {},
                    )
            else:
                l1s = l1_obj.get("series") or {}
                bwp_mls = l1_obj.get("bwp_mark_lines") or []
                c_tag = f" · 小区 {l1_cells[0]}" if (len(l1_cells) == 1 and l1_cells[0] != "default_cell") else ""
                _append_l1_facets(
                    f"{d_lbl}{c_tag} · AMBR {ambr_key}",
                    d_lbl,
                    f" ({d_lbl})" if is_pair else "",
                    l1s,
                    bwp_mls,
                    l1_obj.get("series_prov") or {},
                )

        rho_rng = f"0..{max(1, max_rho_k - 1)}"
        bf_rng = f"0..{max(1, max_bf_k - 1)}"
        per_ambr_entries: list[dict[str, Any]] = []
        for tag, ttl, sub, fcs in (
            (f"l2_rank_{tag_suffix}", f"AMBR={ambr_key} L2 调度流数对比 (suRank / schRank)", f"537 跟踪 (schErrCode=0x0 & DRB · tti升序) · {arm_desc}", facets_rank),
            (f"l2_mcs_{tag_suffix}", f"AMBR={ambr_key} L2 调度 MCS 对比 (cw0SuMcs / tb0SchMcs)", f"537 跟踪 (schErrCode=0x0 & DRB · tti升序) · {arm_desc}", facets_mcs),
            (f"l1_rho_{tag_suffix}", f"AMBR={ambr_key} L1 信道可靠性 (cheReliaRho[{rho_rng}])", f"SRS 跟踪 · 已归一化 [0,1] · 竖虚线=bwpId切换/bwpReConfigFlag=1 · {arm_desc}", facets_rho),
            (f"l1_bfgain_{tag_suffix}", f"AMBR={ambr_key} L1 赋形增益 (instBfSinrGain[{bf_rng}])", f"SRS 跟踪 · 竖虚线=bwpId切换/bwpReConfigFlag=1 · {arm_desc}", facets_bf),
            (f"l1_port_rsrp_{tag_suffix}", f"AMBR={ambr_key} L1 分端口 RSRP (portFreqRsrpUser[0..3])", f"SRS 跟踪 · 竖虚线=bwpId切换/bwpReConfigFlag=1 · {arm_desc}", facets_port),
        ):
            ca = _register_joint_chart(chart_tag=tag, ambr_key=ambr_key, title=ttl, subtitle=sub, facets=fcs)
            if ca is not None:
                chart_artifacts.append(ca)
                per_ambr_entries.append(
                    {
                        "artifact_id": ca.artifact_id,
                        "ambr": ambr_key,
                        "chart_tag": tag,
                        "title": ttl,
                        "brief_highlights": ca.brief_highlights,
                        "evidence_type": ca.evidence_type.value,
                    }
                )

        # V-41 新增图 6：A/B 多组模式下绘制“相同指标在不同组的变化对比图”
        if is_pair and ab_comparison and ambr_key in (ab_comparison.get("per_ambr") or {}):
            cmp_ambr = ab_comparison["per_ambr"][ambr_key]
            la = str(ab_comparison.get("label_a") or labels.get(ds_pair[0], ds_pair[0]))
            lb = str(ab_comparison.get("label_b") or labels.get(ds_pair[1], ds_pair[1]))
            g_title = f"AMBR={ambr_key} 同指标跨组变化对比 ({la} vs {lb})"
            g_sub = f"相同 AMBR 拉齐跨组对比 · 上栏：全指标变化幅度；下栏：比例类(%)与调度/增益实测并列对比"
            g_spec = build_joint_group_metric_compare_chart_spec(
                artifact_id="pending",
                ambr_key=ambr_key,
                title=g_title,
                subtitle=g_sub,
                label_a=la,
                label_b=lb,
                l2_diffs=cmp_ambr.get("l2_diffs") or {},
                l1_diffs=cmp_ambr.get("l1_diffs") or {},
                dataset_labels=labels,
                drill_level=DrillLevel.SEGMENT,
                coverage_status=session_cov_status,
            )
            g_spec.scs_khz = session_scs_khz
            delta_cnt = len((g_spec.children_breakdown or {}).get("delta_items") or [])
            if delta_cnt > 0:
                g_tag = "ab_metric_change"
                g_qfp = compute_query_fingerprint(
                    {"tool": "joint_analysis_chart", "tag": g_tag, "ambr": ambr_key, "ds": list(dataset_ids), "flag": feature_flag_field}
                )
                g_art = rt.register_artifact(
                    tool_name="joint_analysis",
                    op=f"chart_{g_tag}",
                    evidence_type=EvidenceType.BAR_CHART,
                    grain=DrillLevel.SEGMENT,
                    coverage_status=session_cov_status,
                    query_fingerprint=g_qfp,
                    semantic_fingerprint=compute_semantic_fingerprint(
                        tool_name="joint_analysis",
                        op=f"chart_{g_tag}_{ambr_key}",
                        dataset_ids=dataset_ids,
                        metrics=[g_tag, ambr_key],
                        evidence_type=EvidenceType.BAR_CHART,
                        drill_level=DrillLevel.SEGMENT,
                        scope=scope,
                    ),
                    row_count=delta_cnt,
                    brief_highlights=f"已生成 {g_title}（覆盖 {delta_cnt} 项 L1+L2 核心指标跨组变化对比）",
                    summary_dict={
                        "chart_tag": g_tag,
                        "ambr": ambr_key,
                        "title": g_title,
                        "mark_line_count": 0,
                        "series_count": 3,
                        "points": delta_cnt,
                    },
                    chart_spec=g_spec,
                    latency_ms=(time.perf_counter() - t0) * 1000.0,
                )
                chart_artifacts.append(g_art)
                per_ambr_entries.append(
                    {
                        "artifact_id": g_art.artifact_id,
                        "ambr": ambr_key,
                        "chart_tag": g_tag,
                        "title": g_title,
                        "brief_highlights": g_art.brief_highlights,
                        "evidence_type": g_art.evidence_type.value,
                    }
                )

        if per_ambr_entries:
            chart_artifacts_by_ambr[ambr_key] = per_ambr_entries

    chart_artifacts_by_ambr: dict[str, list[dict[str, Any]]] = {}

    if is_ab_mode and ab_comparison:
        ab_comparison["common_ambrs"] = _sort_ambr_keys(ab_comparison.get("common_ambrs") or [])
        ab_comparison["only_in_a"] = _sort_ambr_keys(ab_comparison.get("only_in_a") or [])
        ab_comparison["only_in_b"] = _sort_ambr_keys(ab_comparison.get("only_in_b") or [])

    if eff_focus == "feature_activation":
        # V-42：专向生成全量 AMBR 特性生效比例柱状图（覆盖全部 AMBR，显式呈现非空生效比例、NULL 占比与无 SRS 匹配状态）
        active_dids = active_arm_ids[:2] if is_ab_mode else [active_arm_ids[0]]
        arm_lbls = [arm_labels.get(d, d) for d in active_dids]
        all_ambr_union: set[str] = set()
        for d in active_dids:
            all_ambr_union.update(((per_ds_results[d].get("ambr_mapping") or {}).get("ambrs") or {}).keys())
        ordered_ambrs = _sort_ambr_keys(all_ambr_union)
        if target_ambrs:
            t_set = {str(x).strip() for x in target_ambrs}
            ordered_ambrs = [a for a in ordered_ambrs if a in t_set]

        act_items: list[dict[str, Any]] = []
        for ak in ordered_ambrs:
            arm_entries: list[dict[str, Any]] = []
            for d, dlbl in zip(active_dids, arm_lbls):
                ambr_exists = ak in (((per_ds_results[d].get("ambr_mapping") or {}).get("ambrs") or {}))
                sa = ((per_ds_results[d].get("l1_per_ambr") or {}).get(ak) or {}).get("summary") or {}
                if not ambr_exists:
                    arm_entries.append(
                        {
                            "dataset_label": dlbl,
                            "non_null_pct": None,
                            "incl_null_pct": None,
                            "null_pct": None,
                            "on_cnt": 0,
                            "off_cnt": 0,
                            "non_null_cnt": 0,
                            "null_cnt": 0,
                            "matched_srs_rows": 0,
                            "status": "ambr_absent",
                            "unmatched_reason": f"数据集「{dlbl}」537 跟踪中无该 AMBR",
                        }
                    )
                else:
                    arm_entries.append(
                        {
                            "dataset_label": dlbl,
                            "non_null_pct": sa.get("feature_activation_ratio_pct"),
                            "incl_null_pct": sa.get("feature_activation_ratio_incl_null_pct"),
                            "null_pct": sa.get("feature_null_ratio_pct"),
                            "on_cnt": int(sa.get("feature_on_cnt") or 0),
                            "off_cnt": int(sa.get("feature_off_cnt") or 0),
                            "non_null_cnt": int(sa.get("feature_non_null_cnt") or 0),
                            "null_cnt": int(sa.get("feature_null_cnt") or 0),
                            "matched_srs_rows": int(sa.get("matched_srs_rows") or 0),
                            "status": str(sa.get("l1_match_status") or "no_srs_match"),
                            "unmatched_reason": sa.get("l1_unmatched_reason"),
                        }
                    )
            act_items.append({"ambr": ak, "arms": arm_entries})

        if act_items:
            a_title = (
                f"各 AMBR {feature_flag_field} 非空有效生效比例对比（{' vs '.join(arm_lbls)}）"
                if len(arm_lbls) >= 2
                else f"各 AMBR {feature_flag_field} 非空有效生效比例分布（{arm_lbls[0]}）"
            )
            a_sub = (
                f"主口径 = ON / 非空有效样本（已剔除 DTX 与 NULL 空值，不被 NULL 稀释）；"
                f"共覆盖 {len(act_items)} 个 AMBR，无 SRS 匹配或标志位全空 AMBR 已显式标出"
            )
            a_spec = build_joint_ambr_activation_chart_spec(
                artifact_id="pending",
                title=a_title,
                subtitle=a_sub,
                feature_flag_field=feature_flag_field,
                arm_labels=arm_lbls,
                items=act_items,
                dataset_labels=labels,
                drill_level=DrillLevel.SEGMENT,
                coverage_status=session_cov_status,
            )
            a_spec.scs_khz = session_scs_khz
            a_tag = "ambr_feature_activation"
            a_qfp = compute_query_fingerprint(
                {"tool": "joint_analysis_chart", "tag": a_tag, "ds": list(active_dids), "flag": feature_flag_field}
            )
            a_art = rt.register_artifact(
                tool_name="joint_analysis",
                op=f"chart_{a_tag}",
                evidence_type=EvidenceType.BAR_CHART,
                grain=DrillLevel.SEGMENT,
                coverage_status=session_cov_status,
                query_fingerprint=a_qfp,
                semantic_fingerprint=compute_semantic_fingerprint(
                    tool_name="joint_analysis",
                    op=f"chart_{a_tag}",
                    dataset_ids=active_dids,
                    metrics=[feature_flag_field, "ambr"],
                    evidence_type=EvidenceType.BAR_CHART,
                    drill_level=DrillLevel.SEGMENT,
                    scope=scope,
                ),
                row_count=len(act_items),
                brief_highlights=f"已生成全量 {len(act_items)} 个 AMBR 的 {feature_flag_field} 非空有效生效比例对比图（含无 SRS 匹配/全空标注）",
                summary_dict={
                    "chart_tag": a_tag,
                    "ambr": "ALL",
                    "title": a_title,
                    "mark_line_count": 0,
                    "series_count": len(arm_lbls),
                    "points": len(act_items),
                },
                chart_spec=a_spec,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )
            chart_artifacts.append(a_art)
            chart_artifacts_by_ambr["ALL"] = [
                {
                    "artifact_id": a_art.artifact_id,
                    "ambr": "ALL",
                    "chart_tag": a_tag,
                    "title": a_title,
                    "brief_highlights": a_art.brief_highlights,
                    "evidence_type": a_art.evidence_type.value,
                }
            ]
    elif is_ab_mode and ab_comparison:
        for ak in selected_chart_ambrs:
            _build_5_charts_for_ambr(ak, active_arm_ids[:2])
    else:
        did0 = active_arm_ids[0]
        for ak in selected_chart_ambrs:
            _build_5_charts_for_ambr(ak, [did0])

    # 剥离海量点阵后再落盘 summary_dict（点阵已存入各自 ChartSpec JSON），保持主产物轻盈清晰
    compact_datasets: dict[str, Any] = {}
    for did, obj in per_ds_results.items():
        compact_datasets[did] = {
            "dataset_id": did,
            "label": obj["label"],
            "l1_dataset_ids": list(obj.get("l1_dataset_ids") or []),
            "l2_dataset_ids": list(obj.get("l2_dataset_ids") or []),
            "scs_khz": obj.get("scs_khz", session_scs_khz),
            "overlap_window": obj.get("overlap_window") or {},
            "l1_full_range": obj.get("l1_full_range") or {},
            "l2_full_range": obj.get("l2_full_range") or {},
            "ambr_mapping": obj["ambr_mapping"],
            "l2_kpis": (obj.get("l2_kpis") or {}).get("per_ambr") or {},
            "l2_per_crnti": (obj.get("l2_kpis") or {}).get("per_crnti") or {},
            "l1_summary": {ak: (v.get("summary") or {}) for ak, v in (obj.get("l1_per_ambr") or {}).items()},
            "l1_coverage_audit": obj.get("l1_coverage_audit") or {},
            "bwp_mark_counts": {ak: len(v.get("bwp_mark_lines") or []) for ak, v in (obj.get("l1_per_ambr") or {}).items()},
        }

    primary_did = active_arm_ids[0]
    primary_ov = (per_ds_results.get(primary_did) or {}).get("overlap_window") or {}
    primary_l1_rng = (per_ds_results.get(primary_did) or {}).get("l1_full_range") or {}
    primary_l2_rng = (per_ds_results.get(primary_did) or {}).get("l2_full_range") or {}

    if eff_focus == "feature_activation":
        cov_bits: list[str] = []
        for did, dobj in compact_datasets.items():
            ca = dobj.get("l1_coverage_audit") or {}
            cov_bits.append(
                f"{dobj['label']}: 共 {ca.get('total_ambr_count', 0)} 个 AMBR"
                f"（有效非空 {ca.get('matched_with_flag_count', 0)}、标志位全空 {ca.get('flag_all_null_count', 0)}、无SRS匹配 {ca.get('no_srs_match_count', 0)}）"
            )
        hl = f"已完成按 AMBR 拆解的 {feature_flag_field} 特性生效比例审计（非空有效口径，不受 NULL 稀释）：" + "；".join(cov_bits)
    elif is_ab_mode and ab_comparison:
        hl = (
            f"已完成 A/B 两组 L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步联合对照分析："
            f"拉齐共有 AMBR {len(ab_comparison['common_ambrs'])} 个（{', '.join(ab_comparison['common_ambrs'][:5])}），"
            f"产出 {len(chart_artifacts)} 张标准时序对比图（含 BWP 切换/重配竖虚线）"
        )
    else:
        did0 = active_arm_ids[0]
        n_ambr = int(((per_ds_results[did0].get("ambr_mapping") or {}).get("ambr_count")) or 0)
        coupled_tag = (
            "单臂双源耦合（SINGLE_COUPLED_L1_L2）"
            if str(mount_topo.get("topology") or "") == "SINGLE_COUPLED_L1_L2"
            else "单数据集"
        )
        hl = (
            f"已完成{coupled_tag} L2 537 + L1 SRS 联合分析（步骤 1~4）："
            f"识别 {n_ambr} 个 AMBR 用户，产出 {len(chart_artifacts)} 张标准时序图（含 BWP 切换/重配竖虚线）"
        )

    hl_extra_notes: list[str] = []
    if primary_ov.get("available") and primary_ov.get("is_partial_overlap"):
        hl_extra_notes.append(
            f"交集窗={primary_ov.get('start_hms')}~{primary_ov.get('end_hms')}({primary_ov.get('duration_s')}s)"
        )
    if dual_caliber_notes:
        hl_extra_notes.append(f"双口径BLER/错码提示({len(dual_caliber_notes)}项)")
    if multi_ue_conflation_warnings:
        hl_extra_notes.append(f"同AMBR多CRNTI拆分提醒({len(multi_ue_conflation_warnings)}组)")
    if env_confounder_warnings:
        hl_extra_notes.append("环境混杂预警: " + "；".join(w.replace("[ENV_CONFOUNDER] ", "") for w in env_confounder_warnings[:2]))
    if hl_extra_notes:
        hl += " ｜ " + "；".join(hl_extra_notes)

    queried_entity_whitelist = _extract_joint_entity_whitelist(per_ds_results)

    summary_art = rt.register_artifact(
        tool_name="joint_analysis",
        op=op_name,
        evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
        grain=DrillLevel.SEGMENT,
        coverage_status=session_cov_status,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="joint_analysis",
            op=op_name,
            dataset_ids=dataset_ids,
            metrics=["ambr", feature_flag_field] if eff_focus == "feature_activation" else ["ambr", "spectral_efficiency", feature_flag_field],
            evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
            drill_level=DrillLevel.SEGMENT,
            scope=scope,
        ),
        row_count=row_count,
        brief_highlights=hl,
        summary_dict={
            "available": True,
            "focus_mode": eff_focus,
            "mode": "ab_aligned" if is_ab_mode else "single_dataset",
            "mount_topology": str(mount_topo.get("topology") or "SINGLE"),
            "coupled_l1_dataset_ids": list(mount_topo.get("l1_dataset_ids") or []),
            "coupled_l2_dataset_ids": list(mount_topo.get("l2_dataset_ids") or []),
            "scs_khz": session_scs_khz,
            "premise": "对比测试中用户 AMBR 保持不变；单次测试内一个 AMBR 可能对应多个 CRNTI",
            "l2_filter": "schErrCode==0x0 AND schType==DRB",
            "l2_dual_caliber": True,
            "overlap_window": primary_ov,
            "l1_full_range": primary_l1_rng,
            "l2_full_range": primary_l2_rng,
            "overlap_windows": {did: (obj.get("overlap_window") or {}) for did, obj in per_ds_results.items()},
            "dual_caliber_notes": dual_caliber_notes,
            "multi_ue_conflation_warnings": multi_ue_conflation_warnings,
            "env_confounder_warnings": env_confounder_warnings,
            "feature_flag_field": feature_flag_field,
            "dataset_labels": labels,
            "datasets": compact_datasets,
            "ab_comparison": ab_comparison,
            "queried_entity_whitelist": queried_entity_whitelist,
            "generated_chart_artifact_ids": [a.artifact_id for a in chart_artifacts],
            "chart_artifacts_by_ambr": chart_artifacts_by_ambr,
            "max_ambr_charts": max_ambr_charts,
            "claim_budget_applied": claim_budget_applied,
            "priority_ambrs": priority_ambrs,
            "max_joint_claims": MAX_JOINT_CLAIMS,
        },
        claimable_metrics=claims,
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
    return summary_art, chart_artifacts
