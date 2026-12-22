r"""知识资产与 Playbook 静态契约门禁（CI 必跑，v6.1）

v6.1 强化校验内容：
1. _concepts.yaml physical_roles 白名单完整性；
2. field_catalog/{source_type}/v*.yaml：
   - source_type 小写规范；
   - fields 与 array_families 的 data_level 100% 命中全局 DataLevel 枚举；
   - VERIFIED 字段与 VERIFIED 数组族的 physical_role 100% 命中 _concepts.yaml，且数组族必须声明 dtype；
   - 备注统一使用 `notes`（禁用混用 `note`）；
3. playbooks/*.yaml 与 intent_matrix.yaml：
   - 所有 evidence_type / primary_intent / default_grain / default_chart_type 100% 属于全局枚举；
   - intent_matrix.yaml 中声明的所有非空 playbook_id 必须在 playbooks/*.yaml 中真实存在（消灭悬空剧本引用）；
   - compute_stats / analyze_series / render_chart 的 recommended_op / recommended_chart_type 与 evidence_type 严格 1:1 对应；
4. features/*.md YAML frontmatter：
   - [Bug 修复] 修复原 `not v.startswith("c")` 误跳过所有 `c` 开头字段（如 `codeUsrSpfFlag` / `compFlag` / `crnti`）的严重漏检缺陷，
     改为精确匹配条件引用 `^c\d+$` 与显式声明的衍生切片标识（`expected_enabled` / `ab_eligible_cohort`）；
   - 所有引用标量字段与数组下标均真实存在于对应 field_catalog 且不越界；
5. playbooks/causal_graphs/*.yaml：
   - 必填顶层字段（id / version / target_metrics / description / hypotheses）与跨文件 graph id 唯一性；
   - 假设必填字段完整性、图内 hypothesis id 唯一性以及 did_expectation / temporal_expectation / criterion type 等枚举白名单校验。
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any

import yaml

from .causal_graph import (
    VALID_CRITERION_TYPES,
    VALID_DID_EXPECTATIONS,
    VALID_DID_PATTERNS,
    VALID_TEMPORAL_EXPECTATIONS,
    VALID_TEMPORAL_ROLES,
)
from ..schemas import (
    ANALYZE_SERIES_OP_TO_EVIDENCE,
    CHART_TYPE_TO_EVIDENCE,
    COMPUTE_STATS_OP_TO_EVIDENCE,
    AnalyzeSeriesOp,
    ChartType,
    ComputeStatsOp,
    DataLevel,
    DrillLevel,
    EvidenceType,
    PrimaryIntent,
)

ARRAY_INDEX_RE = re.compile(r"^([A-Za-z0-9_]+)\[(\d+)\]$")
CONDITION_ID_RE = re.compile(r"^c\d+$")
VIRTUAL_COHORT_REFS = frozenset({"expected_enabled", "ab_eligible_cohort"})
VALID_FIELD_DTYPES = frozenset(
    {
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float32",
        "float64",
        "string",
        "bool",
        "unknown",
    }
)
VALID_ARRAY_DTYPES = VALID_FIELD_DTYPES
VALID_SENTINEL_KINDS = frozenset({"UNMEASURABLE", "INVALID_INIT", "NOT_APPLICABLE"})
STRICT_VERIFIED_STATUSES = frozenset({"VERIFIED", "CODE_VERIFIED"})


def _validate_sentinels(
    label: str,
    meta: dict[str, Any],
    errors: list[str],
) -> None:
    sents = meta.get("sentinels")
    if sents is None:
        return
    if not isinstance(sents, list):
        errors.append(f"{label}: sentinels 必须为列表，当前={type(sents).__name__}")
        return
    for s_idx, s in enumerate(sents):
        if not isinstance(s, dict):
            errors.append(f"{label}: sentinels[{s_idx}] 必须为对象")
            continue
        if s.get("value") is None:
            errors.append(f"{label}: sentinels[{s_idx}] 缺失 value")
        kind = s.get("kind")
        if kind not in VALID_SENTINEL_KINDS:
            errors.append(
                f"{label}: sentinels[{s_idx}] kind={kind!r} 不在白名单 {sorted(VALID_SENTINEL_KINDS)} 中"
            )


def _extract_frontmatter(md_path: Path) -> dict[str, Any]:
    text = md_path.read_text(encoding="utf-8")
    m = re.match(r"^---\s*\n(.*?)\n---\s*\n", text, flags=re.DOTALL)
    if not m:
        raise ValueError(f"{md_path}: 缺少 YAML frontmatter")
    return yaml.safe_load(m.group(1)) or {}


def _collect_expr_fields(node: Any, out: set[str], defined_cond_ids: set[str]) -> None:
    if isinstance(node, dict):
        for k in ("field", "value_field", "metric", "baseline"):
            v = node.get(k)
            if isinstance(v, str):
                if v in defined_cond_ids or CONDITION_ID_RE.fullmatch(v) or v in VIRTUAL_COHORT_REFS:
                    continue
                out.add(v)
        for v in node.values():
            _collect_expr_fields(v, out, defined_cond_ids)
    elif isinstance(node, list):
        for item in node:
            _collect_expr_fields(item, out, defined_cond_ids)


def validate_knowledge_assets(assets_root: Path) -> list[str]:
    errors: list[str] = []
    concepts_path = assets_root / "field_catalog" / "_concepts.yaml"
    if not concepts_path.exists():
        return [f"缺失核心本体文件: {concepts_path}"]

    concepts = yaml.safe_load(concepts_path.read_text(encoding="utf-8")) or {}
    valid_roles = set((concepts.get("physical_roles") or {}).keys())
    if "VALIDITY_STATE" not in valid_roles:
        errors.append(f"{concepts_path}: physical_roles 缺失必需角色 'VALIDITY_STATE'（OPT-17 17类角色体系）")
    valid_data_levels = {d.value for d in DataLevel}
    valid_drill_levels = {d.value for d in DrillLevel}

    # 1. 校验所有 field_catalog（含标量 fields 与数组族 array_families）
    catalog_fields_by_source: dict[str, set[str]] = {}
    catalog_arrays_by_source: dict[str, dict[str, int]] = {}
    for cat_path in sorted((assets_root / "field_catalog").glob("*/*.yaml")):
        data = yaml.safe_load(cat_path.read_text(encoding="utf-8")) or {}
        st = str(data.get("source_type", ""))
        if st != st.lower() or not st:
            errors.append(f"{cat_path}: source_type 必须为非空小写，当前={st!r}")

        fields = data.get("fields") or {}
        arrays = data.get("array_families") or {}
        catalog_fields_by_source[st] = set(fields.keys())
        catalog_arrays_by_source[st] = {k: int(v.get("length", 0)) for k, v in arrays.items()}

        for fname, meta in fields.items():
            meta = meta or {}
            label = f"{cat_path}::{fname}"
            if "note" in meta:
                errors.append(f"{label}: 请统一使用复数键名 `notes:`，勿用 `note:`")
            dl = meta.get("data_level")
            if dl not in valid_data_levels:
                errors.append(f"{label}: data_level={dl!r} 不在全局 DataLevel 枚举中")
            f_dt = meta.get("dtype")
            if f_dt is not None and f_dt not in VALID_FIELD_DTYPES:
                errors.append(
                    f"{label}: 非法 dtype={f_dt!r}，允许白名单={sorted(VALID_FIELD_DTYPES)}"
                )
            _validate_sentinels(label, meta, errors)

            status = meta.get("status")
            if status in STRICT_VERIFIED_STATUSES:
                role = meta.get("physical_role")
                if not isinstance(role, str) or not role.strip() or role not in valid_roles:
                    errors.append(
                        f"{label}: {status} 字段 physical_role={role!r} 不在 _concepts.yaml 白名单中"
                    )
                if f_dt is None or f_dt == "unknown":
                    errors.append(f"{label}: {status} 字段必须显式声明非 unknown 的合法 dtype，当前={f_dt!r}")
                if dl == "unknown":
                    errors.append(f"{label}: {status} 字段 data_level 不能为 unknown")
                if status == "CODE_VERIFIED":
                    code_ref = meta.get("code_ref")
                    if not isinstance(code_ref, str) or not code_ref.strip():
                        errors.append(f"{label}: CODE_VERIFIED 字段必须声明非空字符串 code_ref")

        for fam_name, meta in arrays.items():
            meta = meta or {}
            label = f"{cat_path}::array_families.{fam_name}"
            if "note" in meta:
                errors.append(f"{label}: 请统一使用复数键名 `notes:`，勿用 `note:`")
            dl = meta.get("data_level")
            if dl not in valid_data_levels:
                errors.append(f"{label}: data_level={dl!r} 不在全局 DataLevel 枚举中")
            arr_dt = meta.get("dtype")
            if arr_dt not in VALID_ARRAY_DTYPES:
                errors.append(
                    f"{label}: 必须显式声明合法 dtype（如 uint8/uint16/uint32/int32/float32/unknown），当前={arr_dt!r}"
                )
            _validate_sentinels(label, meta, errors)

            status = meta.get("status")
            if status in STRICT_VERIFIED_STATUSES:
                role = meta.get("physical_role")
                if not isinstance(role, str) or not role.strip() or role not in valid_roles:
                    errors.append(
                        f"{label}: {status} 数组族 physical_role={role!r} 不在 _concepts.yaml 白名单中"
                    )
                if arr_dt == "unknown":
                    errors.append(f"{label}: {status} 数组族 dtype 不能为 unknown")
                if dl == "unknown":
                    errors.append(f"{label}: {status} 数组族 data_level 不能为 unknown")
                if status == "CODE_VERIFIED":
                    code_ref = meta.get("code_ref")
                    if not isinstance(code_ref, str) or not code_ref.strip():
                        errors.append(f"{label}: CODE_VERIFIED 数组族必须声明非空字符串 code_ref")

    # 1.5 校验信号链物理本体 signal_chain_ontology.yaml（v7.1 Gate 1）
    ontology_path = assets_root / "field_catalog" / "signal_chain_ontology.yaml"
    if ontology_path.exists():
        ont = yaml.safe_load(ontology_path.read_text(encoding="utf-8")) or {}
        valid_directions = {
            "HIGHER_IS_BETTER",
            "LOWER_IS_BETTER",
            "CLOSER_TO_ZERO_IS_BETTER",
            "NEUTRAL_STATE",
        }
        expected_causal_roles = {
            "STATIC_CONFIG_SWITCH",
            "RUNTIME_PASSIVE_FLAG",
            "CHANNEL_SIGNAL_AND_NI",
            "FRONT_END_DIAGNOSTIC",
            "BEAMFORMING_GAIN_SINR",
            "L2_LINK_ADAPTATION_SCHED",
        }
        causal_roles = ont.get("causal_roles") or {}
        if not isinstance(causal_roles, dict):
            errors.append(f"{ontology_path}: causal_roles 必须为映射对象")
        else:
            missing_roles = sorted(expected_causal_roles - set(causal_roles.keys()))
            if missing_roles:
                errors.append(f"{ontology_path}: causal_roles 缺失必填因果角色 {missing_roles}")
            for role_name, role_meta in causal_roles.items():
                if not isinstance(role_meta, dict):
                    errors.append(f"{ontology_path}::causal_roles.{role_name}: 必须为对象")
                    continue
                for pr in role_meta.get("bound_physical_roles") or []:
                    if pr not in valid_roles:
                        errors.append(
                            f"{ontology_path}::causal_roles.{role_name}: bound_physical_roles={pr!r} 不在 _concepts.yaml 白名单中"
                        )

        phys_invs = ont.get("physics_invariants") or {}
        if not isinstance(phys_invs, dict):
            errors.append(f"{ontology_path}: physics_invariants 必须为映射对象")
        else:
            for req_inv in ("INV-PHY-1", "INV-PHY-2", "INV-PHY-3", "INV-PHY-4", "INV-PHY-5"):
                inv_meta = phys_invs.get(req_inv)
                if not isinstance(inv_meta, dict) or not str(inv_meta.get("statement") or "").strip():
                    errors.append(f"{ontology_path}: 缺失或空物理不变量 {req_inv}")

        pol_sec = ont.get("polarity_and_deadbands") or {}
        if not isinstance(pol_sec, dict):
            errors.append(f"{ontology_path}: polarity_and_deadbands 必须为映射对象")
        else:
            role_defs = pol_sec.get("role_defaults") or {}
            if not isinstance(role_defs, dict):
                errors.append(f"{ontology_path}: polarity_and_deadbands.role_defaults 必须为映射对象")
            else:
                for pr, cfg in role_defs.items():
                    if pr not in valid_roles:
                        errors.append(
                            f"{ontology_path}::polarity_and_deadbands.role_defaults.{pr}: 不在 _concepts.yaml physical_roles 白名单中"
                        )
                    if not isinstance(cfg, dict):
                        errors.append(f"{ontology_path}::role_defaults.{pr}: 必须为对象")
                        continue
                    bd = cfg.get("better_direction")
                    if bd not in valid_directions:
                        errors.append(
                            f"{ontology_path}::role_defaults.{pr}: better_direction={bd!r} 不在 {sorted(valid_directions)} 中"
                        )
                    for db_k in ("ab_deadband", "changepoint_deadband"):
                        v = cfg.get(db_k)
                        if isinstance(v, bool) or not isinstance(v, (int, float)) or float(v) < 0:
                            errors.append(f"{ontology_path}::role_defaults.{pr}: {db_k}={v!r} 必须为非负数值")
            metric_ovs = pol_sec.get("metric_overrides") or {}
            if isinstance(metric_ovs, dict):
                for mname, cfg in metric_ovs.items():
                    if not isinstance(cfg, dict):
                        errors.append(f"{ontology_path}::metric_overrides.{mname}: 必须为对象")
                        continue
                    bd = cfg.get("better_direction")
                    if bd not in valid_directions:
                        errors.append(
                            f"{ontology_path}::metric_overrides.{mname}: better_direction={bd!r} 不在 {sorted(valid_directions)} 中"
                        )
                    for db_k in ("ab_deadband", "changepoint_deadband"):
                        v = cfg.get(db_k)
                        if isinstance(v, bool) or not isinstance(v, (int, float)) or float(v) < 0:
                            errors.append(f"{ontology_path}::metric_overrides.{mname}: {db_k}={v!r} 必须为非负数值")

    # 2. 校验 playbooks 与 intent_matrix（双向核对 playbook_id 存在性与全工具 op 映射）
    valid_evidence = {e.value for e in EvidenceType}
    valid_intents = {i.value for i in PrimaryIntent}
    valid_chart_types = {c.value for c in ChartType}

    discovered_playbook_ids: set[str] = set()
    referenced_playbook_ids: list[tuple[Path, str, str]] = []

    for pb_path in sorted((assets_root / "playbooks").glob("*.yaml")):
        data = yaml.safe_load(pb_path.read_text(encoding="utf-8")) or {}
        if pb_path.name == "intent_matrix.yaml":
            for item in data.get("intents") or []:
                pi = item.get("primary_intent")
                if pi not in valid_intents:
                    errors.append(f"{pb_path}: 非法 primary_intent={pi!r}")
                for ev in item.get("required_evidence_types") or []:
                    if ev not in valid_evidence:
                        errors.append(f"{pb_path}::{pi}: 非法 evidence_type={ev!r}")
                ct = item.get("default_chart_type")
                if ct is not None and ct not in valid_chart_types:
                    errors.append(f"{pb_path}::{pi}: 非法 default_chart_type={ct!r}（必须在 {sorted(valid_chart_types)} 中）")
                pb_id = item.get("playbook_id")
                if pb_id is not None:
                    referenced_playbook_ids.append((pb_path, str(pi), str(pb_id)))
            continue

        pb_id = data.get("playbook_id")
        if not pb_id:
            errors.append(f"{pb_path}: 缺失 playbook_id")
        else:
            discovered_playbook_ids.add(str(pb_id))

        dg = data.get("default_grain")
        if dg not in valid_drill_levels:
            errors.append(f"{pb_path}({pb_id}): default_grain={dg!r} 不在全局 DrillLevel 枚举 {sorted(valid_drill_levels)} 中")

        for section in ("required_steps", "conditional_steps"):
            for step in data.get(section) or []:
                ev = step.get("evidence_type")
                tool = step.get("recommended_tool")
                op = step.get("recommended_op")
                ct = step.get("recommended_chart_type")
                if ev not in valid_evidence:
                    errors.append(f"{pb_path}::{section}: 非法 evidence_type={ev!r}")
                    continue

                if tool == "compute_stats":
                    if not op:
                        errors.append(f"{pb_path}::{section}({ev}): compute_stats 必须声明 recommended_op")
                    else:
                        try:
                            expected_ev = COMPUTE_STATS_OP_TO_EVIDENCE[ComputeStatsOp(op)].value
                            if expected_ev != ev:
                                errors.append(
                                    f"{pb_path}::{section}: compute_stats(op={op!r}) 产出 {expected_ev!r} != {ev!r}"
                                )
                        except ValueError:
                            errors.append(f"{pb_path}::{section}: 非法 compute_stats op={op!r}")

                elif tool == "analyze_series":
                    if not op:
                        errors.append(f"{pb_path}::{section}({ev}): analyze_series 必须声明 recommended_op")
                    else:
                        try:
                            expected_ev = ANALYZE_SERIES_OP_TO_EVIDENCE[AnalyzeSeriesOp(op)].value
                            if expected_ev != ev:
                                errors.append(
                                    f"{pb_path}::{section}: analyze_series(op={op!r}) 产出 {expected_ev!r} != {ev!r}"
                                )
                        except ValueError:
                            errors.append(f"{pb_path}::{section}: 非法 analyze_series op={op!r}")

                elif tool == "render_chart":
                    if not ct:
                        errors.append(f"{pb_path}::{section}({ev}): render_chart 必须声明 recommended_chart_type")
                    else:
                        try:
                            expected_ev = CHART_TYPE_TO_EVIDENCE[ChartType(ct)].value
                            if expected_ev != ev:
                                errors.append(
                                    f"{pb_path}::{section}: render_chart(chart_type={ct!r}) 产出 {expected_ev!r} != {ev!r}"
                                )
                        except ValueError:
                            errors.append(f"{pb_path}::{section}: 非法 render_chart chart_type={ct!r}")

    for im_path, pi, pb_id in referenced_playbook_ids:
        if pb_id not in discovered_playbook_ids:
            errors.append(f"{im_path}::{pi}: 引用的 playbook_id={pb_id!r} 未找到对应的 playbooks/*.yaml 定义")

    # 3. 校验 features/*.md
    for feat_path in sorted((assets_root / "features").glob("*.md")):
        fm = _extract_frontmatter(feat_path)
        st = str(fm.get("source_type", ""))
        if st != st.lower():
            errors.append(f"{feat_path}: source_type 必须为小写，当前={st!r}")
        known_scalars = catalog_fields_by_source.get(st, set())
        known_arrays = catalog_arrays_by_source.get(st, {})
        defined_cond_ids = {
            str(c.get("condition_id"))
            for c in (fm.get("conditions") or [])
            if isinstance(c, dict) and c.get("condition_id")
        }

        refs: set[str] = set()
        for k in ("flag_field",):
            if fm.get(k):
                refs.add(fm[k])
        for k in ("screening_fields", "cell_continuity_fill_fields"):
            refs.update(fm.get(k) or [])
        for section_key in (
            "conditions",
            "ab_eligible_cohort",
            "sub_state_rules",
            "verification_rules",
            "off_breakdown_hint",
            "expected_effects",
            "dtx_exclusion_default",
        ):
            _collect_expr_fields(fm.get(section_key), refs, defined_cond_ids)

        for ref in sorted(refs):
            m = ARRAY_INDEX_RE.match(ref)
            if m:
                fam, idx = m.group(1), int(m.group(2))
                if fam not in known_arrays or idx >= known_arrays[fam]:
                    errors.append(f"{feat_path}: 引用数组字段 {ref!r} 未在 {st} 字段字典中定义或下标越界")
            elif ref not in known_scalars:
                errors.append(f"{feat_path}: 引用字段 {ref!r} 未在 {st} 字段字典中定义")

    # 4. 校验 playbooks/causal_graphs/*.yaml
    _validate_causal_graphs(assets_root, errors)

    # 5. 校验 v7.0 按需诊断 SOP Skills（6 大 Skill 完整性、源资产存在性及索引紧凑度）
    _validate_skills(assets_root, errors)

    return errors


def _validate_skills(assets_root: Path, errors: list[str]) -> None:
    from .skills import SKILL_IDS, SkillRegistry

    registry = SkillRegistry(assets_root)
    skill_errors = registry.validate_skills()
    for err in skill_errors:
        errors.append(f"skills: {err}")
    # 二次兜底断言：确保 6 个核心 skill_id 均在索引中
    idx_ids = [item.get("skill_id") for item in registry.list_skill_index()]
    for sid in SKILL_IDS:
        if sid not in idx_ids:
            errors.append(f"skills: 缺失核心 Skill 索引 {sid!r}")


_REQUIRED_CAUSAL_HYP_KEYS = (
    "id",
    "title",
    "mechanism",
    "check_metrics",
    "array_metrics",
    "discrete_flags",
    "did_expectation",
    "temporal_expectation",
    "confirm_criteria",
    "falsify_criteria",
    "followup_focus_metrics",
    "followup_focus_arrays",
    "engineering_next_steps",
)
_CAUSAL_HYP_STR_LIST_KEYS = (
    "check_metrics",
    "array_metrics",
    "discrete_flags",
    "followup_focus_metrics",
    "followup_focus_arrays",
    "engineering_next_steps",
)
_VALID_THRESHOLD_DIRECTIONS = frozenset({"<", ">=", "<=", ">"})
_VALID_DELTA_DIRECTIONS = frozenset({"positive", "negative", "any"})


def _validate_causal_graphs(assets_root: Path, errors: list[str]) -> None:
    cg_dir = assets_root / "playbooks" / "causal_graphs"
    if not cg_dir.is_dir():
        return

    seen_graph_ids: set[str] = set()
    for cg_path in sorted(cg_dir.glob("*.yaml")):
        data = yaml.safe_load(cg_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            errors.append(f"{cg_path}: 因果图顶层必须为 YAML 映射对象")
            continue

        gid = data.get("id")
        if not isinstance(gid, str) or not gid.strip():
            errors.append(f"{cg_path}: 缺失或非法的顶层 id")
        elif gid in seen_graph_ids:
            errors.append(f"{cg_path}: 重复的因果图 id={gid!r}")
        else:
            seen_graph_ids.add(gid)

        version = data.get("version")
        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            errors.append(f"{cg_path}: version 必须为 >= 1 的整数，当前={version!r}")

        target_metrics = data.get("target_metrics")
        if (
            not isinstance(target_metrics, list)
            or not target_metrics
            or not all(isinstance(m, str) and m.strip() for m in target_metrics)
        ):
            errors.append(f"{cg_path}: target_metrics 必须为非空字符串列表")

        desc = data.get("description")
        if not isinstance(desc, str) or not desc.strip():
            errors.append(f"{cg_path}: 缺失或空的 description")

        hyps = data.get("hypotheses")
        if not isinstance(hyps, list) or not hyps:
            errors.append(f"{cg_path}: hypotheses 必须为非空假设列表")
            continue

        seen_hyp_ids: set[str] = set()
        for idx, hyp in enumerate(hyps):
            if not isinstance(hyp, dict):
                errors.append(f"{cg_path}: hypotheses[{idx}] 必须为对象")
                continue

            hid = hyp.get("id")
            if not isinstance(hid, str) or not hid.strip():
                errors.append(f"{cg_path}: hypotheses[{idx}] 缺失或非法的 id")
                hid_label = f"hypotheses[{idx}]"
            else:
                hid_label = hid
                if hid in seen_hyp_ids:
                    errors.append(f"{cg_path}::{hid}: 图内存在重复的假设 id")
                else:
                    seen_hyp_ids.add(hid)

            for req_key in _REQUIRED_CAUSAL_HYP_KEYS:
                if req_key not in hyp:
                    errors.append(f"{cg_path}::{hid_label}: 缺失必填假设字段 {req_key!r}")

            for str_key in ("title", "mechanism"):
                val = hyp.get(str_key)
                if not isinstance(val, str) or not val.strip():
                    errors.append(f"{cg_path}::{hid_label}: {str_key} 必须为非空字符串")

            for list_key in _CAUSAL_HYP_STR_LIST_KEYS:
                val = hyp.get(list_key)
                if not isinstance(val, list) or not all(
                    isinstance(x, str) and x.strip() for x in val
                ):
                    errors.append(f"{cg_path}::{hid_label}: {list_key} 必须为字符串列表")

            did_exp = hyp.get("did_expectation")
            if did_exp not in VALID_DID_EXPECTATIONS:
                errors.append(
                    f"{cg_path}::{hid_label}: did_expectation={did_exp!r} 不在白名单 {sorted(VALID_DID_EXPECTATIONS)} 中"
                )

            temp_exp = hyp.get("temporal_expectation")
            if temp_exp not in VALID_TEMPORAL_EXPECTATIONS:
                errors.append(
                    f"{cg_path}::{hid_label}: temporal_expectation={temp_exp!r} 不在白名单 {sorted(VALID_TEMPORAL_EXPECTATIONS)} 中"
                )

            for crit_section in ("confirm_criteria", "falsify_criteria"):
                crits = hyp.get(crit_section)
                if not isinstance(crits, list):
                    errors.append(f"{cg_path}::{hid_label}: {crit_section} 必须为列表")
                    continue
                if crit_section == "confirm_criteria" and not crits:
                    errors.append(f"{cg_path}::{hid_label}: confirm_criteria 不能为空")
                    continue
                for c_idx, crit in enumerate(crits):
                    if not isinstance(crit, dict):
                        errors.append(
                            f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: 准则必须为对象"
                        )
                        continue
                    ctype = crit.get("type")
                    if ctype not in VALID_CRITERION_TYPES:
                        errors.append(
                            f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: 非法 criterion type={ctype!r}"
                        )
                    for pat_key in ("patterns", "forbidden_patterns"):
                        if pat_key in crit:
                            pats = crit[pat_key]
                            if not isinstance(pats, list) or not all(
                                p in VALID_DID_PATTERNS for p in pats
                            ):
                                errors.append(
                                    f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: {pat_key} 包含非法 DiD 模式 {pats!r}"
                                )
                    if "roles" in crit:
                        roles = crit["roles"]
                        if not isinstance(roles, list) or not all(
                            r in VALID_TEMPORAL_ROLES for r in roles
                        ):
                            errors.append(
                                f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: roles 包含非法时序角色 {roles!r}"
                            )
                    if "direction" in crit and crit["direction"] is not None:
                        dval = crit["direction"]
                        if ctype == "threshold_rule":
                            if dval not in _VALID_THRESHOLD_DIRECTIONS:
                                errors.append(
                                    f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: 非法 threshold direction={dval!r}"
                                )
                        elif ctype in ("did_pattern", "co_moving"):
                            if dval not in _VALID_DELTA_DIRECTIONS:
                                errors.append(
                                    f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: 非法 direction={dval!r}"
                                )
                    if "weight" in crit:
                        w = crit["weight"]
                        if isinstance(w, bool) or not isinstance(w, (int, float)) or w <= 0:
                            errors.append(
                                f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: weight 必须为正数，当前={w!r}"
                            )
                    for bool_key in ("required", "is_context_only"):
                        if bool_key in crit and not isinstance(crit[bool_key], bool):
                            errors.append(
                                f"{cg_path}::{hid_label}.{crit_section}[{c_idx}]: {bool_key} 必须为布尔值，当前={crit[bool_key]!r}"
                            )


validate_all = validate_knowledge_assets


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("knowledge_assets")
    errs = validate_knowledge_assets(target)
    if errs:
        print("知识资产契约校验失败:")
        for e in errs:
            print("  -", e)
        sys.exit(1)
    print("知识资产契约校验 100% 通过。")
