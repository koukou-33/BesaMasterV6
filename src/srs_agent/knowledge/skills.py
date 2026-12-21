"""On-demand wireless diagnostic SOP SkillRegistry (v7.0-Lean).

Maps existing authoritative files under ``knowledge_assets/`` (playbooks,
feature specs, causal graphs, ontology concepts, and field catalogs) into 6
structured on-demand SOP skills so ``knowledge_assets/`` remains the single
source of truth while keeping the static system prompt index compact
(< 250 tokens / < 900 chars).
"""

from __future__ import annotations

import json
import math
import re
import time
from pathlib import Path
from typing import Any, TYPE_CHECKING

import yaml

from ..schemas import DrillLevel, EvidenceType, ToolArtifact

if TYPE_CHECKING:
    from ..tools.registry import ToolRuntime

SKILL_IDS: tuple[str, ...] = (
    "spf_audit",
    "ab_comparison",
    "tdd_cli_interference",
    "ta_causal_graph",
    "joint_l1_l2_ambr",
    "changepoint_diagnose",
)

SKILL_INDEX_MAX_CHARS: int = 900
SKILL_INDEX_MAX_TOKENS: int = 250

_SKILL_INDEX_SPECS: dict[str, dict[str, Any]] = {
    "spf_audit": {
        "title": "SPF特性审计",
        "when_to_use": "SPF生效率、OFF拆解、3D/4D及A/B增益",
        "source_assets": [
            "features/spf.md",
            "playbooks/feature_audit.yaml",
            "field_catalog/l1_srs/v1.yaml",
        ],
    },
    "ab_comparison": {
        "title": "A/B双组对比",
        "when_to_use": "双臂/版本对比、混杂校验与分层去偏",
        "source_assets": [
            "playbooks/ab_comparison.yaml",
            "field_catalog/_concepts.yaml",
            "field_catalog/l1_srs/v1.yaml",
        ],
    },
    "tdd_cli_interference": {
        "title": "TDD干扰与底噪",
        "when_to_use": "symIdx递减、远端CLI或突发底噪干扰",
        "source_assets": [
            "field_catalog/_concepts.yaml",
            "playbooks/changepoint_diagnose.yaml",
            "field_catalog/l1_srs/v1.yaml",
        ],
    },
    "ta_causal_graph": {
        "title": "TA跳变因果图",
        "when_to_use": "taValue阶跃漂移的DiD/Lead-Lag归因",
        "source_assets": [
            "playbooks/causal_graphs/ta_anomaly.yaml",
            "field_catalog/_concepts.yaml",
            "field_catalog/l1_srs/v1.yaml",
        ],
    },
    "joint_l1_l2_ambr": {
        "title": "L1+L2按AMBR联合",
        "when_to_use": "537 Rank/MCS/谱效与L1 SRS按AMBR联合",
        "source_assets": [
            "playbooks/cross_layer_l1_l2.yaml",
            "field_catalog/l2_537/v1.yaml",
            "field_catalog/l1_srs/v1.yaml",
        ],
    },
    "changepoint_diagnose": {
        "title": "变点与指标耦合",
        "when_to_use": "连续劣化起点、突发毛刺与多指标时滞",
        "source_assets": [
            "playbooks/changepoint_diagnose.yaml",
            "playbooks/metric_coupling.yaml",
            "field_catalog/_concepts.yaml",
        ],
    },
}

_REQUIRED_SKILL_KEYS: tuple[str, ...] = (
    "skill_id",
    "title",
    "anti_bias_checklist",
    "recommended_ops",
    "sql_patterns",
    "domain_rules",
    "source_assets",
)

_CJK_CHAR_RE = re.compile(r"[\u3400-\u9fff\uf900-\ufaff\u3000-\u303f\uff00-\uffef]")


def estimate_token_count(text: str) -> int:
    """Conservative token estimator for mixed CJK + ASCII JSON payloads."""
    if not text:
        return 0
    cjk_count = len(_CJK_CHAR_RE.findall(text))
    non_cjk_len = max(0, len(text) - cjk_count)
    # CJK chars average ~0.7-1.0 tokens; ASCII JSON averages ~3.5-4.0 chars/token.
    return cjk_count + math.ceil(non_cjk_len / 3.5)


def _load_yaml_file(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"Missing knowledge asset: {path}")
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Expected YAML mapping in {path}")
    return data


def _load_markdown_frontmatter(path: Path) -> tuple[dict[str, Any], str]:
    if not path.is_file():
        raise FileNotFoundError(f"Missing knowledge asset: {path}")
    text = path.read_text(encoding="utf-8")
    m = re.match(r"^---\s*\n(.*?)\n---\s*\n(.*)$", text, flags=re.DOTALL)
    if not m:
        raise ValueError(f"Missing YAML frontmatter in {path}")
    fm = yaml.safe_load(m.group(1))
    if not isinstance(fm, dict):
        raise ValueError(f"Invalid YAML frontmatter in {path}")
    return fm, m.group(2).strip()


def _summarize_field_anchor(
    catalog_data: dict[str, Any],
    field_name: str,
) -> str | None:
    fields = catalog_data.get("fields") or {}
    arrays = catalog_data.get("array_families") or {}
    meta = fields.get(field_name) or arrays.get(field_name)
    if not isinstance(meta, dict):
        return None
    parts = [field_name]
    zh = str(meta.get("zh_name") or "").strip()
    if zh and zh.upper() != "TBD":
        parts.append(f"({zh})")
    unit = str(meta.get("unit") or "").strip()
    role = str(meta.get("physical_role") or "").strip()
    if unit or role:
        parts.append(f"[{unit or '-'} / {role or '-'}]")
    if "scale" in meta and meta.get("scale") is None and unit == "raw":
        parts.append("原始定点(未标定物理换算，禁臆造系数)")
    elif meta.get("scale") not in (None, 1, 1.0):
        parts.append(f"scale={meta.get('scale')}(视图已自动换算)")
    sentinels = [
        s.get("value")
        for s in (meta.get("sentinels") or [])
        if isinstance(s, dict)
        and (
            s.get("source") == "HUMAN"
            or s.get("verified") is True
            or (s.get("source") == "CODE_AGENT" and bool(str(s.get("code_ref") or "").strip()))
        )
    ]
    if sentinels:
        parts.append(f"sentinels={sentinels}")
    if meta.get("storage") == "arrays_list":
        parts.append(f"arrays_list(len={meta.get('length')}, 用array_channel_stats)")
    return " ".join(parts)


class SkillRegistry:
    """On-demand wireless diagnostic SOP registry backed by ``knowledge_assets/``."""

    SKILL_IDS: tuple[str, ...] = SKILL_IDS

    def __init__(self, assets_root: Path | str) -> None:
        self.assets_root = Path(assets_root)
        self._cache: dict[str, dict[str, Any]] = {}

    def reload(self) -> None:
        """Clear cached skill payloads so subsequent loads re-read YAML/MD assets."""
        self._cache.clear()

    def list_skill_index(self) -> list[dict[str, str]]:
        """Return compact index of all 6 SOP skills (< 250 tokens / < 900 chars)."""
        return [
            {
                "skill_id": sid,
                "title": str(_SKILL_INDEX_SPECS[sid]["title"]),
                "when_to_use": str(_SKILL_INDEX_SPECS[sid]["when_to_use"]),
            }
            for sid in SKILL_IDS
        ]

    def load_skill(self, skill_id: str) -> dict[str, Any]:
        """Dynamically load structured SOP payload for ``skill_id`` from ``assets_root``."""
        sid = str(skill_id or "").strip()
        if sid not in _SKILL_INDEX_SPECS:
            raise KeyError(
                f"Unknown skill_id={skill_id!r}. Available skill_ids: {', '.join(SKILL_IDS)}"
            )
        if sid in self._cache:
            return dict(self._cache[sid])

        builder = {
            "spf_audit": self._build_spf_audit,
            "ab_comparison": self._build_ab_comparison,
            "tdd_cli_interference": self._build_tdd_cli_interference,
            "ta_causal_graph": self._build_ta_causal_graph,
            "joint_l1_l2_ambr": self._build_joint_l1_l2_ambr,
            "changepoint_diagnose": self._build_changepoint_diagnose,
        }[sid]
        payload = builder()
        self._cache[sid] = payload
        return dict(payload)

    def validate_skills(self) -> list[str]:
        """Validate all 6 skills, their source asset paths, and index compactness."""
        errors: list[str] = []
        index = self.list_skill_index()
        index_ids = tuple(item.get("skill_id") for item in index)
        if index_ids != SKILL_IDS:
            errors.append(
                f"SkillRegistry.list_skill_index() 顺序或集合与 SKILL_IDS 不一致: {index_ids!r} != {SKILL_IDS!r}"
            )

        for item in index:
            for k in ("skill_id", "title", "when_to_use"):
                v = item.get(k)
                if not isinstance(v, str) or not v.strip():
                    errors.append(f"SkillRegistry index 条目缺失非空字段 {k!r}: {item!r}")

        serialized = json.dumps(index, ensure_ascii=False, separators=(",", ":"))
        if len(serialized) >= SKILL_INDEX_MAX_CHARS:
            errors.append(
                f"SkillRegistry.list_skill_index() 序列化长度={len(serialized)} chars 超过上限 {SKILL_INDEX_MAX_CHARS}"
            )
        est_tokens = estimate_token_count(serialized)
        if est_tokens >= SKILL_INDEX_MAX_TOKENS:
            errors.append(
                f"SkillRegistry.list_skill_index() 估算 Token 数={est_tokens} 超过上限 {SKILL_INDEX_MAX_TOKENS}"
            )

        self.reload()
        for sid in SKILL_IDS:
            try:
                skill = self.load_skill(sid)
            except Exception as exc:
                errors.append(f"SkillRegistry.load_skill({sid!r}) 加载失败: {exc}")
                continue

            if skill.get("skill_id") != sid:
                errors.append(f"Skill {sid!r}: 返回 skill_id={skill.get('skill_id')!r} 不一致")

            for req_key in _REQUIRED_SKILL_KEYS:
                val = skill.get(req_key)
                if val is None or (isinstance(val, (str, list, dict)) and len(val) == 0):
                    errors.append(f"Skill {sid!r}: 缺失或空字段 {req_key!r}")

            src_assets = skill.get("source_assets") or []
            for rel in src_assets:
                full = self.assets_root / rel
                if not full.is_file() or full.stat().st_size == 0:
                    errors.append(f"Skill {sid!r}: 引用的源资产不存在或为空: {rel}")

            for idx_p, pat in enumerate(skill.get("sql_patterns") or []):
                if not isinstance(pat, dict) or not str(pat.get("sql") or "").strip():
                    errors.append(f"Skill {sid!r}: sql_patterns[{idx_p}] 缺少有效 sql")

        return errors

    # ------------------------------------------------------------------
    # Dynamic asset builders (knowledge_assets/ is single source of truth)
    # ------------------------------------------------------------------

    def _build_spf_audit(self) -> dict[str, Any]:
        spec = _SKILL_INDEX_SPECS["spf_audit"]
        fm, _ = _load_markdown_frontmatter(self.assets_root / "features/spf.md")
        pb = _load_yaml_file(self.assets_root / "playbooks/feature_audit.yaml")
        l1_cat = _load_yaml_file(self.assets_root / "field_catalog/l1_srs/v1.yaml")

        flag_field = str(fm.get("flag_field") or "codeUsrSpfFlag")
        dtx = fm.get("dtx_exclusion_default") or {}
        dtx_field = str(dtx.get("field") or "resourceDtxStatus")
        conditions = fm.get("conditions") or []
        quadrants = fm.get("anomaly_quadrants") or []
        ver_rules = fm.get("verification_rules") or []
        effects = (fm.get("expected_effects") or {}).get("rules") or []
        ab_cohort = fm.get("ab_eligible_cohort") or {}
        screening = fm.get("screening_fields") or []
        fill_fields = fm.get("cell_continuity_fill_fields") or []

        anti_bias: list[str] = [
            f"DTX 隔离：统计 SPF 生效率与残余异常前默认排除 {dtx_field} != {dtx.get('exclude_when_ne', 0)}，并披露 dtx_ratio。",
            "三层去重口径（INV-3）：混合 ueLayerNum(1T4R/2T4R/4T4R) 数据必须并列输出 record / sounding_round(轮发去重) / segment 生效率，消除 1T4R 4 行权重放大偏差。",
            f"主判据纪律：OFF 拆解必须过滤 {flag_field} = 0（严禁混用 srsSpfSwitch = 0）；{flag_field} 严禁随小区参数补齐。",
            "三值逻辑隔离：严格区分 FALSE(unexpected_on_anomaly) 与 UNKNOWN(unfilled_context_on)，杜绝将未补齐小区参数行误判为误生效。",
            "条件有效域：spfModelType(0=3D,1=4D) 与 userLevelRsrp/userLevelNi 仅在 codeUsrSpfFlag = 1 时有效；A/B 对比必须使用豁免 c1 的 ab_eligible_cohort 并核查混杂因子。",
            "高残余下钻（INV-6）：若 5 条件全满足仍 OFF 的 residual_off_ratio > 5%，先核查 screening_fields 并调用 run_stat_tool(op='decision_stump_scan') 挖掘隐藏门限。",
        ]
        for bc in pb.get("boundary_conditions") or []:
            anti_bias.append(f"边界约束：{bc}")

        domain_rules: list[str] = [
            f"特性规格 {fm.get('feature_id', 'SPF')} (rev {fm.get('revision', '?')}): 主标志={flag_field}, 补齐列={fill_fields}, 筛选列={screening}",
        ]
        for c in conditions:
            if isinstance(c, dict):
                domain_rules.append(
                    f"必要条件 {c.get('condition_id')}: {c.get('label')}；失败口径: {c.get('fail_label')}"
                )
        for q in quadrants:
            if isinstance(q, dict):
                domain_rules.append(
                    f"三值象限 {q.get('quadrant_id')}(expected={q.get('expected_state')}, actual={q.get('actual_flag')}): {q.get('label')}"
                )
        for vr in ver_rules:
            if isinstance(vr, dict):
                domain_rules.append(
                    f"核验规则 {vr.get('rule_id')} [{vr.get('inference_boundary')}]: {vr.get('note')}"
                )
        if ab_cohort.get("note"):
            domain_rules.append(f"A/B 同质切片(ab_eligible_cohort): {ab_cohort['note']}")
        for eff in effects:
            if isinstance(eff, dict):
                domain_rules.append(
                    f"参考效应 {eff.get('metric')} vs {eff.get('baseline') or 'Arm A'} ({eff.get('expected_direction')}): {eff.get('note')}"
                )
        for fname in (
            "codeUsrSpfFlag",
            "srsSpfSwitch",
            "spfPreSinrThd",
            "spfPreSinr3D4DThd",
            "spfModelType",
            "instBfSinrGain",
        ):
            anchor = _summarize_field_anchor(l1_cat, fname)
            if anchor:
                domain_rules.append(f"字段锚点: {anchor}")

        recommended_ops = [
            {
                "tool": "run_stat_tool",
                "op": "domain_workflow",
                "params": {"workflow_id": "spf_audit"},
                "why": "一键输出 DTX 隔离后的 record/sounding_round/segment 三层生效率、c1~c5 非互斥 OFF 拆解与三值异常象限",
            },
            {
                "tool": "run_stat_tool",
                "op": "decision_stump_scan",
                "params": {
                    "view": "v_l1_srs_valid",
                    "target_condition_sql": (
                        "codeUsrSpfFlag = 0 AND srsSpfSwitch = 1 AND isAiranActInd = 1 "
                        "AND preSinr <= spfPreSinrThd AND codeUsrSpfSw = 1 AND preSinrUeCurr <= spfPreSinrThd"
                    ),
                },
                "why": "当 residual_off_ratio > 5% 时自动挖掘导致 5 条件全满足仍 OFF 的隐藏门限或特征",
            },
            {
                "tool": "run_stat_tool",
                "op": "audit_confounders",
                "params": {"view": "v_l1_srs_valid", "group_col": "role_arm"},
                "why": "输出 A/B 特性收益结论前必跑 6 维混杂体检（满足 INV-2）",
            },
        ]

        sql_patterns = [
            {
                "name": "spf_sounding_round_dedup",
                "note": "排除 DTX 后按 (role_arm, cell_key, crnti, radio_slot) 轮发去重统计 SPF 生效率",
                "sql": (
                    "WITH rounds AS ("
                    " SELECT role_arm, cell_key, crnti, radio_slot,"
                    "  MAX(codeUsrSpfFlag) AS round_spf_on"
                    " FROM v_l1_srs_valid"
                    " WHERE COALESCE(resourceDtxStatus, 0) = 0 AND codeUsrSpfFlag IS NOT NULL"
                    " GROUP BY role_arm, cell_key, crnti, radio_slot"
                    ") SELECT role_arm, cell_key, COUNT(*) AS rounds_cnt,"
                    " SUM(CASE WHEN round_spf_on = 1 THEN 1 ELSE 0 END) AS on_rounds_cnt,"
                    " ROUND(100.0 * AVG(CASE WHEN round_spf_on = 1 THEN 1.0 ELSE 0.0 END), 2) AS on_ratio_pct"
                    " FROM rounds GROUP BY role_arm, cell_key ORDER BY role_arm, cell_key"
                ),
            },
            {
                "name": "spf_3d_4d_consistency",
                "note": "仅在 codeUsrSpfFlag = 1 子集核验 3D(0)/4D(1) 与 spfPreSinr3D4DThd 门限一致性",
                "sql": (
                    "SELECT role_arm, spfModelType, COUNT(*) AS cnt,"
                    " SUM(CASE WHEN (spfModelType = 1 AND preSinrUeCurr <= spfPreSinr3D4DThd)"
                    "   OR (spfModelType = 0 AND preSinrUeCurr > spfPreSinr3D4DThd AND preSinrUeCurr <= spfPreSinrThd)"
                    "  THEN 1 ELSE 0 END) AS consistent_cnt"
                    " FROM v_l1_srs_valid"
                    " WHERE codeUsrSpfFlag = 1 AND spfPreSinr3D4DThd IS NOT NULL"
                    "  AND spfPreSinrThd IS NOT NULL AND preSinrUeCurr IS NOT NULL"
                    " GROUP BY role_arm, spfModelType ORDER BY role_arm, spfModelType"
                ),
            },
        ]

        return {
            "skill_id": "spf_audit",
            "title": str(fm.get("title") or spec["title"]),
            "anti_bias_checklist": anti_bias,
            "recommended_ops": recommended_ops,
            "sql_patterns": sql_patterns,
            "domain_rules": domain_rules,
            "source_assets": list(spec["source_assets"]),
        }

    def _build_ab_comparison(self) -> dict[str, Any]:
        spec = _SKILL_INDEX_SPECS["ab_comparison"]
        pb = _load_yaml_file(self.assets_root / "playbooks/ab_comparison.yaml")
        concepts = _load_yaml_file(self.assets_root / "field_catalog/_concepts.yaml")
        l1_cat = _load_yaml_file(self.assets_root / "field_catalog/l1_srs/v1.yaml")

        fps = {
            str(fp.get("rule_id")): fp
            for fp in (concepts.get("first_principles") or [])
            if isinstance(fp, dict)
        }

        anti_bias: list[str] = [
            "双臂防丢锁（SOL-01 / INV-5）：查询必须保留 role_arm='A' 与 role_arm='B' 双组分组，严禁单边丢弃 B 组。",
            "因果/优劣前强制混杂审计（INV-3）：输出 A/B 优劣结论前必须运行 audit_confounders，核查 preSinr/freqUserRbNum/bwpId/compFlag/rxAntNum/ueLayerNum/usrRsrp 分布偏移与强弱场辛普森反转风险。",
            "dBm 物理量纲铁律（BIAS-01）：对 usrRsrp/srsUeNiDb 等 dBm 绝对功率列禁止裸 AVG()，必须用 rf_dbm_mean() 或 rf_p50()/rf_p95()。",
            "窄带跳频功率谱密度陷阱：若 freqUserRbNum 或 RSRP 分布失衡，必须在同 (freqUserRbNum, RSRP 分桶) 内分层对比，防止窄带单 RE 功率抬升 6~9 dB 误判为覆盖变好。",
            "差值引擎直出（BIAS-02）：B - A 差值与变化率必须在 SQL SELECT 或 compare_groups 中由引擎直接算出，严禁心算。",
            "覆盖与小样本边界：若 v_audit_rows > 0 需披露流控 partial 覆盖；任一分组 N < 10 需披露小样本风险。",
        ]
        for bc in pb.get("boundary_conditions") or []:
            anti_bias.append(f"边界约束：{bc}")

        domain_rules: list[str] = []
        for step in pb.get("required_steps") or []:
            if isinstance(step, dict) and step.get("description"):
                domain_rules.append(f"必查步({step.get('evidence_type')}): {step['description']}")
        for step in pb.get("conditional_steps") or []:
            if isinstance(step, dict) and step.get("description"):
                domain_rules.append(f"条件步({step.get('when')}): {step['description']}")
        for rid in ("fp_srs_bandwidth_psd_shift", "fp_sinr_from_rsrp_ni", "fp_sinr_from_ni_spike"):
            fp = fps.get(rid)
            if fp:
                domain_rules.append(
                    f"第一性原理 {rid} ({fp.get('condition')} => {fp.get('expected')}): {fp.get('note')}"
                )
        for fname in ("usrRsrp", "srsUeNiDb", "preSinr", "freqUserRbNum"):
            anchor = _summarize_field_anchor(l1_cat, fname)
            if anchor:
                domain_rules.append(f"字段锚点: {anchor}")

        recommended_ops = [
            {
                "tool": "run_stat_tool",
                "op": "audit_confounders",
                "params": {"view": "v_l1_srs_valid", "group_col": "role_arm"},
                "why": "核查 6 维混杂因子偏移（SMD/TVD）并写入 audit_events 通过 INV-2",
            },
            {
                "tool": "run_stat_tool",
                "op": "compare_groups",
                "params": {
                    "view": "v_l1_srs_valid",
                    "metric": "<target_metric>",
                    "group_a_where": "role_arm = 'A'",
                    "group_b_where": "role_arm = 'B'",
                },
                "why": "输出双组 N、P50/P95/IQR、线性功率均值、B-A 差值、Mann-Whitney P 值、Cliff's delta 与 Bootstrap 95% CI",
            },
            {
                "tool": "emit_chart",
                "op": "cdf",
                "params": {"chart_type": "cdf", "x_col": "<target_metric>", "facet_col": "role_arm"},
                "why": "小区级默认输出按 role_arm 分色的 CDF 分布对比图",
            },
        ]

        sql_patterns = [
            {
                "name": "ab_pivot_delta_dbm",
                "note": "同小区 A/B 双臂 dBm 指标线性功率均值与 P50/P95 差值直出（B - A）",
                "sql": (
                    "WITH agg AS ("
                    " SELECT cell_key, role_arm, COUNT(*) AS n,"
                    "  rf_dbm_mean(usrRsrp) AS rsrp_lin_mean,"
                    "  rf_p50(usrRsrp) AS rsrp_p50,"
                    "  rf_dbm_mean(srsUeNiDb) AS ni_lin_mean,"
                    "  rf_p50(srsUeNiDb) AS ni_p50,"
                    "  rf_p95(srsUeNiDb) - rf_p50(srsUeNiDb) AS ni_spike"
                    " FROM v_l1_srs_valid"
                    " WHERE role_arm IN ('A', 'B')"
                    " GROUP BY cell_key, role_arm"
                    ") SELECT a.cell_key, a.n AS n_a, b.n AS n_b,"
                    " ROUND(a.rsrp_p50, 3) AS rsrp_p50_a, ROUND(b.rsrp_p50, 3) AS rsrp_p50_b,"
                    " ROUND(b.rsrp_p50 - a.rsrp_p50, 3) AS rsrp_p50_delta,"
                    " ROUND(a.ni_p50, 3) AS ni_p50_a, ROUND(b.ni_p50, 3) AS ni_p50_b,"
                    " ROUND(b.ni_p50 - a.ni_p50, 3) AS ni_p50_delta"
                    " FROM agg a JOIN agg b ON a.cell_key = b.cell_key"
                    " WHERE a.role_arm = 'A' AND b.role_arm = 'B'"
                    " ORDER BY a.cell_key"
                ),
            },
            {
                "name": "ab_stratified_by_rb_bwp",
                "note": "按 (cell_key, bwpId, freqUserRbNum) 分层核查窄带跳频功率谱密度混淆",
                "sql": (
                    "SELECT cell_key, bwpId, freqUserRbNum, role_arm, COUNT(*) AS n,"
                    " ROUND(rf_p50(usrRsrp), 3) AS rsrp_p50, ROUND(rf_p50(preSinr), 3) AS sinr_p50"
                    " FROM v_l1_srs_valid WHERE role_arm IN ('A', 'B')"
                    " GROUP BY cell_key, bwpId, freqUserRbNum, role_arm"
                    " HAVING COUNT(*) >= 10"
                    " ORDER BY cell_key, bwpId, freqUserRbNum, role_arm"
                ),
            },
        ]

        return {
            "skill_id": "ab_comparison",
            "title": str(pb.get("title") or spec["title"]),
            "anti_bias_checklist": anti_bias,
            "recommended_ops": recommended_ops,
            "sql_patterns": sql_patterns,
            "domain_rules": domain_rules,
            "source_assets": list(spec["source_assets"]),
        }

    def _build_tdd_cli_interference(self) -> dict[str, Any]:
        spec = _SKILL_INDEX_SPECS["tdd_cli_interference"]
        concepts = _load_yaml_file(self.assets_root / "field_catalog/_concepts.yaml")
        pb = _load_yaml_file(self.assets_root / "playbooks/changepoint_diagnose.yaml")
        l1_cat = _load_yaml_file(self.assets_root / "field_catalog/l1_srs/v1.yaml")

        fps = {
            str(fp.get("rule_id")): fp
            for fp in (concepts.get("first_principles") or [])
            if isinstance(fp, dict)
        }

        anti_bias: list[str] = [
            "dBm 线性均值保护（BIAS-01）：统计 srsUeNiDb / userLevelNi 必须使用 rf_dbm_mean() 与 rf_p50()/rf_p95()，严禁裸 AVG()。",
            "区分持续底噪 vs 突发脉冲：必须并列 P50（稳态底噪）与 P95 - P50（毛刺度），避免平均值掩盖脉冲干扰。",
            "TDD 符号递减指纹：在 Special Slot 内按 symIdx 对比前序符号（如 symIdx=10/11）与后序符号（symIdx=12/13）差值，确认是否符合超 GP 大气波导/远端下行 CLI 特征。",
            "排除同频码分负荷混淆：必须同步核查 userNum 与 freqUserRbStart/freqUserRbNum 频域分布，区分外部干扰、同频用户数激增与远端 CLI。",
            "长数组安全通道：查 freqAntNi / srsLocCellNiPerSeg / beamLevelNi 等多通道数组严禁在 run_sql 查 v_l1_srs_arrays，必须走 run_stat_tool(op='array_channel_stats') 按 rxAntNum 截断。",
        ]

        domain_rules: list[str] = []
        for rid in ("fp_tdd_remote_cli_symbol_decay", "fp_sinr_from_ni_spike"):
            fp = fps.get(rid)
            if fp:
                domain_rules.append(
                    f"第一性原理 {rid} ({fp.get('condition')} => {fp.get('expected')}): {fp.get('note')}"
                )
        for step in (pb.get("required_steps") or []) + (pb.get("conditional_steps") or []):
            if isinstance(step, dict) and step.get("description"):
                desc = str(step["description"])
                if any(k in desc for k in ("symIdx", "符号", "干扰", "热力图", "子群")):
                    domain_rules.append(f"排查步({step.get('evidence_type')}): {desc}")
        for fname in ("symIdx", "srsUeNiDb", "userNum", "freqAntNi", "srsLocCellNiPerSeg", "beamLevelNi"):
            anchor = _summarize_field_anchor(l1_cat, fname)
            if anchor:
                domain_rules.append(f"字段锚点: {anchor}")

        recommended_ops = [
            {
                "tool": "run_stat_tool",
                "op": "domain_workflow",
                "params": {"workflow_id": "tdd_cli_scan"},
                "why": "按 symIdx × RB 扫描干扰指纹并检验前序高、后序递减的 TDD CLI 特征",
            },
            {
                "tool": "run_stat_tool",
                "op": "array_channel_stats",
                "params": {"array_col": "freqAntNi"},
                "why": "按 rxAntNum 流式聚合 64T64R 各通道底噪中位数与离群通道（零全表数组物化）",
            },
            {
                "tool": "emit_chart",
                "op": "heatmap",
                "params": {"chart_type": "heatmap", "x_col": "freqUserRbStart", "y_cols": ["srsUeNiDb"]},
                "why": "输出 symIdx × RB 或 时间 × RB 干扰热力图定位窄带/符号热点",
            },
        ]

        sql_patterns = [
            {
                "name": "tdd_symidx_ni_decay_and_delta",
                "note": "按小区与 symIdx 计算底噪线性均值、P50、脉冲毛刺度及 sym10 - sym13 递减差值",
                "sql": (
                    "WITH per_sym AS ("
                    " SELECT role_arm, cell_key, symIdx, COUNT(*) AS n,"
                    "  ROUND(rf_dbm_mean(srsUeNiDb), 3) AS ni_lin_mean,"
                    "  ROUND(rf_p50(srsUeNiDb), 3) AS ni_p50,"
                    "  ROUND(rf_p95(srsUeNiDb) - rf_p50(srsUeNiDb), 3) AS ni_spike,"
                    "  ROUND(rf_p50(userNum), 2) AS user_num_p50"
                    " FROM v_l1_srs_valid WHERE srsUeNiDb IS NOT NULL"
                    " GROUP BY role_arm, cell_key, symIdx"
                    ") SELECT *, ROUND(ni_p50 - LAST_VALUE(ni_p50) OVER ("
                    "  PARTITION BY role_arm, cell_key ORDER BY symIdx"
                    "  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), 3) AS delta_vs_last_sym"
                    " FROM per_sym ORDER BY role_arm, cell_key, symIdx"
                ),
            },
            {
                "name": "tdd_sym_rb_hotspot",
                "note": "定位 symIdx × freqUserRbStart 频域/符号联合底噪热点",
                "sql": (
                    "SELECT cell_key, symIdx, freqUserRbStart, COUNT(*) AS n,"
                    " ROUND(rf_p50(srsUeNiDb), 3) AS ni_p50,"
                    " ROUND(rf_p95(srsUeNiDb), 3) AS ni_p95"
                    " FROM v_l1_srs_valid WHERE srsUeNiDb IS NOT NULL"
                    " GROUP BY cell_key, symIdx, freqUserRbStart"
                    " HAVING COUNT(*) >= 10"
                    " ORDER BY ni_p50 DESC LIMIT 12"
                ),
            },
        ]

        return {
            "skill_id": "tdd_cli_interference",
            "title": "TDD 交叉时隙(CLI)与上行底噪干扰诊断 SOP",
            "anti_bias_checklist": anti_bias,
            "recommended_ops": recommended_ops,
            "sql_patterns": sql_patterns,
            "domain_rules": domain_rules,
            "source_assets": list(spec["source_assets"]),
        }

    def _build_ta_causal_graph(self) -> dict[str, Any]:
        spec = _SKILL_INDEX_SPECS["ta_causal_graph"]
        cg = _load_yaml_file(self.assets_root / "playbooks/causal_graphs/ta_anomaly.yaml")
        concepts = _load_yaml_file(self.assets_root / "field_catalog/_concepts.yaml")
        l1_cat = _load_yaml_file(self.assets_root / "field_catalog/l1_srs/v1.yaml")

        hyps = cg.get("hypotheses") or []
        fps = {
            str(fp.get("rule_id")): fp
            for fp in (concepts.get("first_principles") or [])
            if isinstance(fp, dict)
        }

        anti_bias: list[str] = [
            "哨兵与量纲护栏：v_l1_srs_valid 已按 v1.yaml 动态掩码权威哨兵（如 taValue=32767 置 NULL）并自动应用已标定的定点 scale/offset 物理换算；具体字段单位与换算状态以 v1.yaml / discover_workspace 为准，未标定物理换算系数前严禁臆造 ns/米 换算。",
            "区分主动配置翻转 vs 被动运行态掉落：H4 仅认 bwpId/bwpReConfigFlag/freqUserRbNum/srsSpfSwitch/isAiranActInd 主动翻转；codeUsrSpfFlag 随 preSinr 跌破门限被动归零不是主动配置翻转。",
            "先做双小区 DiD 与 Lead-Lag 时序验证再定因：区分双小区共同衰落+初始预算缺口(H1: common_drift_threshold_gap) 与单小区独占跳变(H2/H3/H4/H5/H6: cell_exclusive_jump)。",
            "因果归因前核查混杂（INV-2）：提交 CAUSAL_ATTRIBUTION 前需完成混杂/对照审计，避免把移动拉远误判为突发硬件故障。",
            "跨层印证：若同时挂载 L2 537，联动回查 MAC CE taCmd 区分闭环下发调整与 L1 定时抓错径。",
        ]

        domain_rules: list[str] = [
            f"因果图 {cg.get('id')} (targets={cg.get('target_metrics')}): {str(cg.get('description') or '').strip()}",
        ]
        for h in hyps:
            if isinstance(h, dict):
                domain_rules.append(
                    f"假设 {h.get('id')} ({h.get('title')}): "
                    f"DiD={h.get('did_expectation')}, temporal={h.get('temporal_expectation')}, "
                    f"check={h.get('check_metrics')}, arrays={h.get('array_metrics')}, flags={h.get('discrete_flags')}"
                )
        for rid in ("fp_move_away_ta_rsrp", "fp_dispersion_bf_gain"):
            fp = fps.get(rid)
            if fp:
                domain_rules.append(
                    f"第一性原理 {rid} ({fp.get('condition')} => {fp.get('expected')}): {fp.get('note')}"
                )
        for fname in ("taValue", "srsMaxTmDelay", "cheReliaRho"):
            anchor = _summarize_field_anchor(l1_cat, fname)
            if anchor:
                domain_rules.append(f"字段锚点: {anchor}")

        recommended_ops = [
            {
                "tool": "run_stat_tool",
                "op": "domain_workflow",
                "params": {"workflow_id": "ta_causal_graph"},
                "why": "按 ta_anomaly.yaml 6 类物理假设执行确定性 DiD + Lead-Lag + 阈值规则 + 离散翻转证伪排序",
            },
            {
                "tool": "run_stat_tool",
                "op": "co_moving_causal_scan",
                "params": {"anchor_metric": "taValue"},
                "why": "对指定事件窗/对比小区执行伴随变化、Lead-Lag 领先滞后与多面板同步因果图生成",
            },
            {
                "tool": "run_stat_tool",
                "op": "array_channel_stats",
                "params": {"array_col": "cheReliaRho"},
                "why": "核查 H3 多径切径假设下的信道估计可靠性数组分布变化",
            },
        ]

        sql_patterns = [
            {
                "name": "ta_cell_peer_window_summary",
                "note": "分小区对比 taValue/usrRsrp/preSinr/srsUeNiDb 稳态与离散配置翻转计数（识别 H1/H4/H5）",
                "sql": (
                    "SELECT cell_key, COUNT(*) AS n,"
                    " ROUND(rf_p50(taValue), 3) AS ta_p50,"
                    " ROUND(rf_p95(taValue), 3) AS ta_p95,"
                    " ROUND(rf_p50(usrRsrp), 3) AS rsrp_p50,"
                    " ROUND(rf_p50(preSinr), 3) AS sinr_p50,"
                    " ROUND(rf_p50(srsUeNiDb), 3) AS ni_p50,"
                    " COUNT(DISTINCT bwpId) AS bwp_states,"
                    " COUNT(DISTINCT freqUserRbNum) AS rb_states"
                    " FROM v_l1_srs_valid WHERE taValue IS NOT NULL"
                    " GROUP BY cell_key ORDER BY cell_key"
                ),
            },
            {
                "name": "ta_jump_pre_post_did",
                "note": "围绕指定 radio_slot 突变点计算前后半段 TA 与 RSRP/NI 差值",
                "sql": (
                    "WITH win AS ("
                    " SELECT cell_key,"
                    "  CASE WHEN radio_slot < <event_slot> THEN 'pre' ELSE 'post' END AS phase,"
                    "  rf_p50(taValue) AS ta_p50, rf_p50(usrRsrp) AS rsrp_p50,"
                    "  rf_p50(preSinr) AS sinr_p50, rf_p50(srsUeNiDb) AS ni_p50"
                    " FROM v_l1_srs_valid WHERE taValue IS NOT NULL"
                    " GROUP BY cell_key, phase"
                    ") SELECT pre.cell_key,"
                    " ROUND(post.ta_p50 - pre.ta_p50, 3) AS ta_delta,"
                    " ROUND(post.rsrp_p50 - pre.rsrp_p50, 3) AS rsrp_delta,"
                    " ROUND(post.sinr_p50 - pre.sinr_p50, 3) AS sinr_delta,"
                    " ROUND(post.ni_p50 - pre.ni_p50, 3) AS ni_delta"
                    " FROM win pre JOIN win post ON pre.cell_key = post.cell_key"
                    " WHERE pre.phase = 'pre' AND post.phase = 'post'"
                    " ORDER BY pre.cell_key"
                ),
            },
        ]

        return {
            "skill_id": "ta_causal_graph",
            "title": "5G NR L1 SRS TA 异常跳变 6 假设因果排查 SOP",
            "anti_bias_checklist": anti_bias,
            "recommended_ops": recommended_ops,
            "sql_patterns": sql_patterns,
            "domain_rules": domain_rules,
            "source_assets": list(spec["source_assets"]),
        }

    def _build_joint_l1_l2_ambr(self) -> dict[str, Any]:
        spec = _SKILL_INDEX_SPECS["joint_l1_l2_ambr"]
        pb = _load_yaml_file(self.assets_root / "playbooks/cross_layer_l1_l2.yaml")
        l2_cat = _load_yaml_file(self.assets_root / "field_catalog/l2_537/v1.yaml")
        l1_cat = _load_yaml_file(self.assets_root / "field_catalog/l1_srs/v1.yaml")

        anti_bias: list[str] = [
            "严格区分流数口径：L1 ueLayerNum 是终端天线能力流数(1/2/4/8)，L2 schedRank/suRank/schRank 才是实际调度流数 Rank，严禁混为一谈。",
            "AMBR 对齐铁律：双组对照必须按相同 ambr 拉齐同一终端；单侧独有 ambr 必须单列披露，严禁跨不同 ambr 强行对比。",
            "L2 谱效正确口径：必须先筛有效 DRB 调度（schErrCode=0 / '0x0' 且 schType='DRB'），并用总量比 SUM(tb0TbByteLength)/NULLIF(SUM(allocRbNum), 0)，严禁逐行比值求平均。",
            "跨层视图复用：会话同时挂载 L1+L2 时，v_l1_srs_valid 已自动通过 1:1 crnti->ambr 映射投影 ambr 列，可直接按 (role_arm, ambr) 汇总 L1 指标。",
            "自动量纲换算与双引号：v_l1_srs_valid 已按 v1.yaml 自动应用定点 scale/offset 换算（如 cheReliaRho 已为 [0, 1] 物理归一化值，切勿重复缩放）；带下标列如 \"instBfSinrGain[0]\" / \"portFreqRsrpUser[0]\" 在 SQL 中必须双引号包裹。",
        ]
        for bc in pb.get("boundary_conditions") or []:
            anti_bias.append(f"边界约束：{bc}")

        domain_rules: list[str] = []
        for step in (pb.get("required_steps") or []) + (pb.get("conditional_steps") or []):
            if isinstance(step, dict) and step.get("description"):
                domain_rules.append(f"联合步({step.get('evidence_type')}): {str(step['description']).strip()}")
        for fname in ("schedRank", "dlMcs", "ulMcs", "bler", "harqNackFlag", "taCmd"):
            anchor = _summarize_field_anchor(l2_cat, fname)
            if anchor:
                domain_rules.append(f"L2 字段锚点: {anchor}")
        for fname in ("ueLayerNum", "cheReliaRho", "instBfSinrGain", "portFreqRsrpUser"):
            anchor = _summarize_field_anchor(l1_cat, fname)
            if anchor:
                domain_rules.append(f"L1 字段锚点: {anchor}")

        recommended_ops = [
            {
                "tool": "run_stat_tool",
                "op": "domain_workflow",
                "params": {"workflow_id": "joint_ambr_5step"},
                "why": "一键执行固化 5 步 L2 537 + L1 SRS 按 AMBR 对齐联合分析工艺与并列对照图",
            },
            {
                "tool": "discover_workspace",
                "op": "discover_workspace",
                "params": {"query": "ambr rank mcs bler tb0TbByteLength allocRbNum", "source_types": ["l2_537"]},
                "why": "确认当前 537 实际列名变体（如 schRank vs schedRank vs suRank，cw0SuMcs vs tb0SchMcs vs dlMcs）",
            },
            {
                "tool": "run_stat_tool",
                "op": "audit_confounders",
                "params": {"view": "v_l1_srs_valid", "group_col": "role_arm"},
                "why": "跨层 A/B 收益归因前核查 L1 信道/带宽混杂偏移（满足 INV-2）",
            },
        ]

        sql_patterns = [
            {
                "name": "l2_ambr_spectral_efficiency_and_rank",
                "note": "在 v_l2_537_valid 按 (role_arm, ambr) 计算 DRB 谱效与平均调度流数/MCS（先用 discover_workspace 核实实际列名）",
                "sql": (
                    "SELECT role_arm, ambr, COUNT(*) AS sched_cnt,"
                    " COUNT(DISTINCT crnti) AS crnti_cnt,"
                    " ROUND(SUM(TRY_CAST(tb0TbByteLength AS DOUBLE))"
                    "  / NULLIF(SUM(TRY_CAST(allocRbNum AS DOUBLE)), 0.0), 4) AS byte_per_rb,"
                    " ROUND(AVG(TRY_CAST(suRank AS DOUBLE)), 3) AS avg_rank,"
                    " ROUND(AVG(TRY_CAST(cw0SuMcs AS DOUBLE)), 3) AS avg_mcs"
                    " FROM v_l2_537_valid"
                    " WHERE CAST(schErrCode AS VARCHAR) IN ('0', '0x0')"
                    "  AND UPPER(CAST(schType AS VARCHAR)) = 'DRB'"
                    " GROUP BY role_arm, ambr ORDER BY ambr, role_arm"
                ),
            },
            {
                "name": "l1_by_projected_ambr",
                "note": "利用 v_l1_srs_valid 自动投影的 ambr 列按 (role_arm, ambr) 聚合 L1 SRS 信号/底噪/信道可靠性（视图已按 v1.yaml scale 自动归一化 cheReliaRho 至 [0, 1]）",
                "sql": (
                    "SELECT role_arm, ambr, COUNT(*) AS srs_cnt,"
                    " ROUND(rf_dbm_mean(usrRsrp), 3) AS rsrp_lin_mean,"
                    " ROUND(rf_p50(preSinr), 3) AS pre_sinr_p50,"
                    " ROUND(rf_dbm_mean(srsUeNiDb), 3) AS ni_lin_mean,"
                    " ROUND(rf_p50(\"cheReliaRho[0]\"), 4) AS rho0_p50"
                    " FROM v_l1_srs_valid WHERE ambr IS NOT NULL"
                    " GROUP BY role_arm, ambr ORDER BY ambr, role_arm"
                ),
            },
        ]

        return {
            "skill_id": "joint_l1_l2_ambr",
            "title": str(pb.get("title") or spec["title"]),
            "anti_bias_checklist": anti_bias,
            "recommended_ops": recommended_ops,
            "sql_patterns": sql_patterns,
            "domain_rules": domain_rules,
            "source_assets": list(spec["source_assets"]),
        }

    def _build_changepoint_diagnose(self) -> dict[str, Any]:
        spec = _SKILL_INDEX_SPECS["changepoint_diagnose"]
        pb_cp = _load_yaml_file(self.assets_root / "playbooks/changepoint_diagnose.yaml")
        pb_mc = _load_yaml_file(self.assets_root / "playbooks/metric_coupling.yaml")
        concepts = _load_yaml_file(self.assets_root / "field_catalog/_concepts.yaml")

        anti_bias: list[str] = [
            "连续时钟域隔离：变点扫描与前后窗对比必须在同 (cell_key, domain_id) 内进行，严禁跨时钟重置断层拼接。",
            "先剥离已知配置跳变：排查突变时必须同步检查 bwpId 与 freqUserRbNum 带宽切换边界，避免将配置变更误报为射频劣化。",
            "量纲与换算守卫：v_l1_srs_valid 已按 v1.yaml 动态应用定点 scale/offset 物理换算；对字典中尚未标定物理换算系数的原始定点字段（unit=raw），仅比较相对方向与统计显著性，严禁臆造物理单位换算系数。",
            "引入三角验证指标：双指标联动归因需引入第三指标（userNum/freqUserRbNum/usrRsrp/srsUeNiDb）并运行 audit_confounders 满足 INV-2。",
            "引擎直算前后差值：变点前/后窗口差值(delta)必须在 SQL SELECT 或 compare_groups 中直接生成，并核查样本量 N >= 10。",
        ]
        for bc in (pb_cp.get("boundary_conditions") or []) + (pb_mc.get("boundary_conditions") or []):
            anti_bias.append(f"边界约束：{bc}")

        domain_rules: list[str] = []
        for step in (pb_cp.get("required_steps") or []) + (pb_cp.get("conditional_steps") or []):
            if isinstance(step, dict) and step.get("description"):
                domain_rules.append(f"变点步({step.get('evidence_type')}): {step['description']}")
        for step in pb_mc.get("required_steps") or []:
            if isinstance(step, dict) and step.get("description"):
                domain_rules.append(f"耦合步({step.get('evidence_type')}): {step['description']}")
        for fp in concepts.get("first_principles") or []:
            if isinstance(fp, dict):
                domain_rules.append(
                    f"第一性原理 {fp.get('rule_id')}: {fp.get('condition')} => {fp.get('expected')}"
                )

        recommended_ops = [
            {
                "tool": "run_stat_tool",
                "op": "co_moving_causal_scan",
                "params": {"anchor_metric": "<target_metric>"},
                "why": "计算双指标突变起点时滞(Lead-Lag)、双小区 DiD 差分、离散开关翻转与多面板联动图",
            },
            {
                "tool": "run_stat_tool",
                "op": "decision_stump_scan",
                "params": {"view": "v_l1_srs_valid", "target_condition_sql": "<anomaly_boolean_expr>"},
                "why": "自动扫描触发异常窗口的最强单维/双维阈值规则与 Lift",
            },
            {
                "tool": "run_stat_tool",
                "op": "audit_confounders",
                "params": {"view": "v_l1_srs_valid", "group_a_where": "<pre_window>", "group_b_where": "<post_window>"},
                "why": "核查变点前后窗 6 维混杂配置是否漂移（满足 INV-2）",
            },
            {
                "tool": "emit_chart",
                "op": "scatter",
                "params": {"chart_type": "scatter", "x_col": "radio_slot", "y_cols": ["<target_metric>"]},
                "why": "绘制共享 X 轴的时序散点图定位精确突变点",
            },
        ]

        sql_patterns = [
            {
                "name": "changepoint_time_bucket_profile",
                "note": "在同 (cell_key, domain_id) 按等宽时间窗聚合，快速定位突变起点及 bwpId/freqUserRbNum 是否同步切换",
                "sql": (
                    "SELECT cell_key, domain_id, FLOOR(radio_slot / 2000) AS win_idx,"
                    " MIN(uwTime) AS start_time, MAX(uwTime) AS end_time, COUNT(*) AS n,"
                    " ROUND(rf_p50(preSinr), 3) AS sinr_p50,"
                    " ROUND(rf_p50(usrRsrp), 3) AS rsrp_p50,"
                    " ROUND(rf_p50(srsUeNiDb), 3) AS ni_p50,"
                    " COUNT(DISTINCT bwpId) AS bwp_cnt, COUNT(DISTINCT freqUserRbNum) AS rb_cnt"
                    " FROM v_l1_srs_valid"
                    " GROUP BY cell_key, domain_id, win_idx"
                    " ORDER BY cell_key, domain_id, win_idx LIMIT 12"
                ),
            },
            {
                "name": "changepoint_pre_post_delta",
                "note": "对比变点前后窗口核心指标 P50 与差值（post - pre）",
                "sql": (
                    "WITH split AS ("
                    " SELECT cell_key,"
                    "  CASE WHEN radio_slot < <split_slot> THEN 'pre' ELSE 'post' END AS half,"
                    "  COUNT(*) AS n, rf_p50(preSinr) AS sinr_p50,"
                    "  rf_p50(usrRsrp) AS rsrp_p50, rf_p50(srsUeNiDb) AS ni_p50"
                    " FROM v_l1_srs_valid GROUP BY cell_key, half"
                    ") SELECT a.cell_key, a.n AS n_pre, b.n AS n_post,"
                    " ROUND(b.sinr_p50 - a.sinr_p50, 3) AS sinr_delta,"
                    " ROUND(b.rsrp_p50 - a.rsrp_p50, 3) AS rsrp_delta,"
                    " ROUND(b.ni_p50 - a.ni_p50, 3) AS ni_delta"
                    " FROM split a JOIN split b ON a.cell_key = b.cell_key"
                    " WHERE a.half = 'pre' AND b.half = 'post'"
                    " ORDER BY a.cell_key"
                ),
            },
        ]

        return {
            "skill_id": "changepoint_diagnose",
            "title": str(pb_cp.get("title") or spec["title"]),
            "anti_bias_checklist": anti_bias,
            "recommended_ops": recommended_ops,
            "sql_patterns": sql_patterns,
            "domain_rules": domain_rules,
            "source_assets": list(spec["source_assets"]),
        }


_SOP_COL_CANDIDATE_RE = re.compile(r"\b([a-z][a-zA-Z0-9_]{2,40})\b")
_SOP_SQL_KEYWORDS_LOWER: frozenset[str] = frozenset(
    {
        "select", "from", "where", "group", "order", "by", "having", "limit", "as",
        "and", "or", "not", "in", "is", "null", "case", "when", "then", "else", "end",
        "join", "left", "right", "inner", "outer", "on", "using", "with", "distinct",
        "desc", "asc", "between", "over", "partition", "rows", "unbounded", "preceding",
        "following", "count", "sum", "avg", "min", "max", "round", "coalesce", "nullif",
        "try_cast", "cast", "double", "varchar", "upper", "lower", "floor", "last_value",
        "rf_dbm_mean", "rf_p50", "rf_p95", "rf_iqr", "v_l1_srs_valid", "v_l1_srs_raw",
        "v_audit_rows", "v_l2_537_valid", "v_segment_window", "v_l1_srs_arrays",
        "role_arm", "alias_label", "dataset_id", "cell_key", "domain_id", "radio_slot",
        "record_id", "file_id", "file_row_id", "rounds", "agg", "win", "split", "pre",
        "post", "per_sym", "phase", "half", "true", "false", "drb", "spf", "srs", "l1",
        "l2", "raw", "scale", "sentinels", "arrays_list", "len", "run_stat_tool",
        "run_sql", "emit_chart", "discover_workspace", "load_skill", "audit_confounders",
        "compare_groups", "decision_stump_scan", "co_moving_causal_scan",
        "array_channel_stats", "domain_workflow", "spf_audit", "tdd_cli_scan",
        "ta_causal_graph", "joint_ambr_5step", "scatter", "bar", "cdf", "heatmap", "pie",
        "view", "workflow_id", "group_col", "metric", "group_a_where", "group_b_where",
        "target_condition_sql", "anchor_metric", "array_col", "chart_type", "x_col",
        "y_cols", "facet_col", "query", "source_types", "l1_srs", "l2_537",
        "rounds_cnt", "on_rounds_cnt", "on_ratio_pct", "round_spf_on", "consistent_cnt",
        "rsrp_lin_mean", "rsrp_p50", "ni_lin_mean", "ni_p50", "ni_spike", "rsrp_p50_a",
        "rsrp_p50_b", "rsrp_p50_delta", "ni_p50_a", "ni_p50_b", "ni_p50_delta",
        "sinr_p50", "user_num_p50", "delta_vs_last_sym", "ni_p95", "ta_p50", "ta_p95",
        "bwp_states", "rb_states", "ta_delta", "rsrp_delta", "sinr_delta", "ni_delta",
        "sched_cnt", "crnti_cnt", "byte_per_rb", "avg_rank", "avg_mcs", "srs_cnt",
        "pre_sinr_p50", "rho0_p50", "win_idx", "start_time", "end_time", "bwp_cnt",
        "rb_cnt", "n_pre", "n_post", "cnt", "check", "arrays", "flags", "expected",
        "actual", "note", "condition", "title", "params", "why", "name", "sql",
        "expected_state", "actual_flag", "ab_eligible_cohort", "screening_fields",
        "residual_off_ratio", "dtx_ratio", "sounding_round", "segment", "record",
        "unexpected_on_anomaly", "unfilled_context_on", "common_drift_threshold_gap",
        "cell_exclusive_jump", "tbd", "dbm", "db", "raw", "null", "false", "unknown",
    }
)


def _detect_missing_skill_columns(
    skill: dict[str, Any],
    active_columns: set[str] | list[str] | tuple[str, ...] | None,
    *,
    catalog_fields: set[str] | None = None,
) -> list[str]:
    """Identify field-catalog columns referenced by a skill that do not exist in active dataset views."""
    if not active_columns:
        return []
    active_low = {str(c).strip().lower() for c in active_columns if str(c).strip()}
    if not active_low:
        return []
    known_catalog_low = (
        {str(f).strip().lower() for f in catalog_fields if str(f).strip()}
        if catalog_fields
        else None
    )

    chunks: list[str] = []
    for item in skill.get("anti_bias_checklist") or []:
        chunks.append(str(item))
    for item in skill.get("domain_rules") or []:
        chunks.append(str(item))
    for pat in skill.get("sql_patterns") or []:
        if isinstance(pat, dict):
            chunks.append(str(pat.get("sql") or ""))
    for op in skill.get("recommended_ops") or []:
        if isinstance(op, dict):
            chunks.append(json.dumps(op.get("params") or {}, ensure_ascii=False))

    blob = "\n".join(chunks)
    missing: list[str] = []
    seen_low: set[str] = set()
    for m in _SOP_COL_CANDIDATE_RE.finditer(blob):
        tok = m.group(1)
        tok_low = tok.lower()
        if tok_low in seen_low or tok_low in _SOP_SQL_KEYWORDS_LOWER:
            continue
        # Only flag camelCase field names or explicit catalog field names (never English prose words)
        is_camel = any(ch.isupper() for ch in tok[1:])
        in_cat = known_catalog_low is not None and tok_low in known_catalog_low
        if not (is_camel or in_cat):
            continue
        if tok_low not in active_low and f"{tok_low}[0]" not in active_low:
            seen_low.add(tok_low)
            missing.append(tok)
    return missing


def _annotate_missing_columns_in_text(text: str, missing_cols: list[str]) -> str:
    if not missing_cols or not text:
        return text
    out = text
    for col in missing_cols:
        pat = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(col)}(?![A-Za-z0-9_])")
        out = pat.sub(f"{col}(当前数据集无此列，切勿查询)", out, count=1)
    return out


def format_skill_sop_text(
    skill: dict[str, Any],
    *,
    active_columns: set[str] | list[str] | tuple[str, ...] | None = None,
    missing_columns: list[str] | None = None,
) -> str:
    """Format a loaded SOP skill dict into compact structured text for LLM tool replies."""
    miss = (
        list(missing_columns)
        if missing_columns is not None
        else _detect_missing_skill_columns(skill, active_columns)
    )
    lines: list[str] = [
        f"## Skill [{skill['skill_id']}]: {skill['title']}",
        f"源资产: {', '.join(skill.get('source_assets') or [])}",
    ]
    if miss:
        miss_fmt = "、".join(f"`{c}`(当前数据集无此列，切勿查询)" for c in miss[:12])
        lines.append("")
        lines.append(f"### ⚠️ 当前数据集缺列提醒（切勿在 SQL 中引用以下列）")
        lines.append(f"- 缺失列：{miss_fmt}")
        lines.append("- 请仅使用 Workspace Brief 中列出的真实存在列名编写 SQL。")

    lines.append("")
    lines.append("### 反偏差必查清单")
    for item in skill.get("anti_bias_checklist") or []:
        lines.append(f"- {_annotate_missing_columns_in_text(str(item), miss)}")

    lines.append("")
    lines.append("### 推荐执行算子")
    for op in skill.get("recommended_ops") or []:
        if isinstance(op, dict):
            lines.append(
                f"- {op.get('tool')}({op.get('op')}): {op.get('why')} | params={json.dumps(op.get('params') or {}, ensure_ascii=False)}"
            )
        else:
            lines.append(f"- {op}")

    lines.append("")
    lines.append("### 推荐 SQL 范式")
    for pat in skill.get("sql_patterns") or []:
        if isinstance(pat, dict):
            lines.append(f"- {pat.get('name')}: {pat.get('note')}")
            sql_s = str(pat.get("sql") or "")
            pat_miss = [c for c in miss if re.search(rf"(?<![A-Za-z0-9_]){re.escape(c)}(?![A-Za-z0-9_])", sql_s)]
            if pat_miss:
                lines.append(f"  ⚠️ 注意：下方范式含当前数据集缺失列 {pat_miss}，执行前请删除或替换为真实列名！")
            lines.append(f"  SQL: {sql_s}")

    domain_rules = skill.get("domain_rules") or []
    if domain_rules:
        lines.append("")
        lines.append("### 领域规则与字段锚点")
        for r in domain_rules[:10]:
            lines.append(f"- {_annotate_missing_columns_in_text(str(r), miss)}")

    return "\n".join(lines)


def run_load_skill(
    rt: ToolRuntime,
    *,
    skill_id: str,
    registry: SkillRegistry | None = None,
    active_columns: set[str] | list[str] | tuple[str, ...] | None = None,
) -> ToolArtifact:
    """Tool-callable wrapper for Node 3 to execute ``load_skill(skill_id)``."""
    from ..tools.registry import compute_query_fingerprint, compute_semantic_fingerprint

    t0 = time.perf_counter()
    sid = str(skill_id or "").strip()

    assets_root = getattr(getattr(rt, "catalog", None), "assets_root", None) or rt.settings.knowledge_dir
    reg = registry or SkillRegistry(assets_root)
    skill = reg.load_skill(sid)

    catalog_fields: set[str] = set()
    cat = getattr(rt, "catalog", None)
    if cat is not None:
        for st in ("l1_srs", "l2_537"):
            fdict = getattr(cat, "fields", None)
            if isinstance(fdict, dict) and isinstance(fdict.get(st), dict):
                catalog_fields.update(str(k) for k in fdict[st].keys())
            elif callable(getattr(cat, "get_fields", None)):
                try:
                    catalog_fields.update(str(k) for k in (cat.get_fields(st) or {}).keys())
                except Exception:
                    pass

    missing_cols = _detect_missing_skill_columns(
        skill,
        active_columns,
        catalog_fields=catalog_fields or None,
    )
    qfp = compute_query_fingerprint(
        {"tool": "load_skill", "skill_id": sid, "missing_cols": sorted(missing_cols)}
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    sop_text = format_skill_sop_text(skill, missing_columns=missing_cols)

    summary_dict = {
        **skill,
        "missing_columns_in_dataset": missing_cols,
        "sop_text": sop_text,
    }
    miss_note = f"；缺列提醒 {len(missing_cols)} 项" if missing_cols else ""
    highlights = (
        f"已加载 SOP Skill [{sid}] ({skill['title']})："
        f"反偏差项 {len(skill['anti_bias_checklist'])} 条，"
        f"推荐算子 {len(skill['recommended_ops'])} 个，"
        f"SQL 范式 {len(skill['sql_patterns'])} 条，"
        f"领域规则 {len(skill['domain_rules'])} 条{miss_note}。"
    )
    return rt.register_artifact(
        tool_name="load_skill",
        op="load_skill",
        evidence_type=EvidenceType.KNOWLEDGE_RETRIEVAL,
        grain=DrillLevel.CELL,
        coverage_status="complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="load_skill",
            op="load_skill",
            dataset_ids=[],
            metrics=[],
            evidence_type=EvidenceType.KNOWLEDGE_RETRIEVAL,
            drill_level=DrillLevel.CELL,
        ),
        row_count=len(skill["anti_bias_checklist"]) + len(skill["recommended_ops"]),
        brief_highlights=highlights,
        summary_dict=summary_dict,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


load_skill_tool = run_load_skill
