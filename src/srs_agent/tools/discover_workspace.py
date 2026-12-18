"""Layer 2 Primitive 1: discover_workspace (v7.0-Lean).

Zero-full-table-scan workspace reconnaissance across 4,000+ columns:
- Uses DuckDB ``DESCRIBE`` metadata (0-row scan) + ``KnowledgeCatalog`` field
  dictionaries, aliases, units, sentinels, and physical roles;
- Supports fuzzy / keyword / regex / Chinese-English semantic search;
- Runs targeted single-column ``LIMIT 200 -> DISTINCT LIMIT 3`` sample queries
  ONLY for the final ``top_k`` matched columns;
- Reports active views, dataset summaries, audit row counts / coverage status,
  cells, time spans, UE/AMBR counts, and actionable SQL hints (dBm macros,
  double-quoting bracketed columns, array_channel_stats routing).
"""

from __future__ import annotations

import difflib
import inspect
import re
import time
from typing import Any

import duckdb

from ..data.duckdb_session import open_session_duckdb
from ..data.header_norm import sql_ident
from ..data.metrics import is_linear_power_field
from ..schemas import (
    ClaimableMetric,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
    SessionDatasetMount,
    ToolArtifact,
    sanitize_json_value,
)
from .registry import ToolRuntime, compute_query_fingerprint, compute_semantic_fingerprint

_ARRAY_IDX_RE = re.compile(r"\[\d+\]$")
_TLV_DUP_RE = re.compile(r"^tlv\d+_dup\d+_", re.IGNORECASE)
_PLAIN_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CAMEL_SPLIT_RE = re.compile(r"[A-Z]+(?=[A-Z][a-z]|\d|\b)|[A-Z]?[a-z]+|\d+")
_CJK_SPAN_RE = re.compile(r"[\u4e00-\u9fff]+")
_PUNCT_SPLIT_RE = re.compile(r"[\s,，、;；/|｜+()（）\[\]【】?？!！:：\"'“”‘’<>《》]+")

# Chinese query connector / filler words stripped when splitting compound questions
_ZH_FILLER_RE = re.compile(
    r"(?:对比|比较|看看|查看|查询|统计|分析|计算|一下|各个|各小区|每个小区|不同小区|"
    r"中位数|均值|平均|分布|差异|差距|变化|趋势|情况|怎么样|如何|为什么|什么|哪些|多少|"
    r"指标|字段|列名|数据|以及|还有|并且|或者|还是|分别|的是|的|与|和|及|在|按|对|把)"
)

# Supplemental telecom synonyms merged with KnowledgeCatalog aliases/zh_name
_EXTRA_SYNONYMS: dict[str, list[str]] = {
    "kfactor": ["K因子", "莱斯K因子", "莱斯因子", "rician", "k-factor", "los"],
    "srsmaxtmdelay": ["多径时延扩展", "时延扩展", "最大时延", "delay spread", "ds", "multipath"],
    "usrrsrp": ["RSRP", "接收功率", "信号强度", "覆盖"],
    "srsuenidb": ["NI", "底噪", "干扰", "噪声", "noise", "interference"],
    "presinr": ["SINR", "信干噪比", "滤波前SINR", "pre-sinr"],
    "presinruecurr": ["瞬时SINR", "当前SINR", "瞬时preSinr"],
    "postsinrperue": ["postSinr", "后验SINR", "滤波后SINR", "合并后SINR"],
    "tavalue": ["TA", "时间提前量", "定时提前量", "timing advance"],
    "instbfsinrgain": ["bfgain", "BF增益", "波束赋形增益", "赋形增益"],
    "chereliarho": ["信道可靠性", "相关系数", "rho", "信道估计可靠性"],
    "codeusrspfflag": ["SPF生效标志", "SPF开关状态", "SPF实际生效"],
    "srsspfswitch": ["SPF总开关", "小区SPF开关"],
    "frequserrbnum": ["SRS带宽", "占用RB数", "RB带宽", "bandwidth"],
    "frequserrbstart": ["起始RB", "频域起始位置", "RB起点"],
    "symidx": ["OFDM符号", "符号索引", "符号号", "symbol"],
    "uelayernum": ["终端能力流数", "天线能力", "4R", "1T4R", "2T4R"],
    "sellayernum": ["选发流数", "选发天线", "1T", "2T"],
    "rxantnum": ["接收天线数", "通道数", "64T64R", "天线通道"],
    "srsdopplerfreq": ["多普勒", "多普勒频偏", "doppler", "移动速度"],
    "userdopplerlevel": ["多普勒等级", "高速", "doppler"],
    "isrsrp": ["通道RSRP", "天线RSRP", "64天线RSRP", "单通道掉电"],
    "freqantni": ["通道底噪", "天线NI", "频域天线底噪"],
    "schedrank": ["调度Rank", "调度流数", "RI", "rank"],
    "schrank": ["调度Rank", "调度流数", "RI", "rank"],
    "surank": ["调度Rank", "单用户流数", "SU Rank", "rank"],
    "dlmcs": ["下行MCS", "MCS", "调制编码"],
    "ulmcs": ["上行MCS", "MCS"],
    "cw0sumcs": ["下行MCS", "SU MCS", "MCS"],
    "tb0schmcs": ["调度MCS", "TB0 MCS", "MCS"],
    "bler": ["BLER", "误码率", "块误码率", "误块率", "错包率"],
    "harqnackflag": ["HARQ NACK", "NACK", "错包", "重传"],
    "tb0acknack": ["ACK/NACK", "HARQ", "NACK", "错包"],
    "tb0tbbytelength": ["吞吐字节", "TB字节数", "谱效", "吞吐"],
    "allocrbnum": ["分配RB数", "调度RB", "谱效"],
    "tacmd": ["TA Command", "MAC CE TA", "TA命令"],
    "ambr": ["AMBR", "用户标识", "签约带宽", "1000M"],
    "role_arm": ["A/B分组", "对照组", "试验组", "arm"],
}

_BUILTIN_VIRTUAL_COLS: dict[str, dict[str, Any]] = {
    "role_arm": {
        "zh_name": "会话 A/B 对比分组角色（A / B / SINGLE）",
        "physical_role": "IDENTITY",
        "unit": "id",
        "status": "SYSTEM",
        "aliases": ["A/B分组", "arm", "对照组"],
        "notes": "双臂挂载会话中用于按 A/B 分组对比，查询时请保留 role_arm 分组。",
    },
    "alias_label": {
        "zh_name": "数据集会话显示别名",
        "physical_role": "IDENTITY",
        "unit": "label",
        "status": "SYSTEM",
        "aliases": ["数据集别名", "alias"],
        "notes": "会话内可读数据集名称。",
    },
    "ambr": {
        "zh_name": "终端 AMBR 签约标识（L2 537 1:1 映射投影）",
        "physical_role": "IDENTITY",
        "unit": "id",
        "status": "SYSTEM",
        "aliases": ["AMBR", "用户AMBR", "1000M"],
        "notes": "同时挂载 L1+L2 时由 crnti -> ambr 1:1 映射自动投影至 v_l1_srs_valid。",
    },
}

_DEFAULT_PRIORITY_COLS: tuple[str, ...] = (
    "cell_key",
    "role_arm",
    "ambr",
    "symIdx",
    "usrRsrp",
    "srsUeNiDb",
    "preSinr",
    "taValue",
    "kFactor",
    "srsMaxTmDelay",
    "codeUsrSpfFlag",
    "srsSpfSwitch",
    "freqUserRbNum",
    "bwpId",
    "ueLayerNum",
    "instBfSinrGain[0]",
    "cheReliaRho[0]",
    "schedRank",
    "schRank",
    "suRank",
    "dlMcs",
    "cw0SuMcs",
    "bler",
    "harqNackFlag",
    "tb0TbByteLength",
    "allocRbNum",
)


def _normalize_mounts(
    mounts: list[SessionDatasetMount] | dict[str, Any] | None,
) -> list[SessionDatasetMount] | None:
    if mounts is None:
        return None
    if isinstance(mounts, list):
        out: list[SessionDatasetMount] = []
        for item in mounts:
            if isinstance(item, SessionDatasetMount):
                out.append(item)
            elif isinstance(item, dict):
                out.append(SessionDatasetMount.model_validate(item))
        return out or None
    if isinstance(mounts, dict):
        out = []
        for did, val in mounts.items():
            if isinstance(val, SessionDatasetMount):
                out.append(val)
            elif isinstance(val, dict):
                payload = dict(val)
                payload.setdefault("session_id", "session")
                payload.setdefault("dataset_id", str(did))
                payload.setdefault("role_arm", "SINGLE")
                out.append(SessionDatasetMount.model_validate(payload))
            elif isinstance(val, str):
                arm = val.upper() if val.upper() in ("A", "B", "SINGLE") else "SINGLE"
                alias = "" if arm != "SINGLE" else val
                out.append(
                    SessionDatasetMount(
                        session_id="session",
                        dataset_id=str(did),
                        role_arm=arm,  # type: ignore[arg-type]
                        alias_in_session=alias,
                    )
                )
        return out or None
    return None


def _normalize_scope(scope: ScopeFilter | dict[str, Any] | None) -> ScopeFilter | None:
    if scope is None:
        return None
    if isinstance(scope, ScopeFilter):
        return scope
    if isinstance(scope, dict):
        return ScopeFilter.model_validate(scope)
    return None


def _normalize_source_types(
    source_types: tuple[str, ...] | list[str] | set[str] | None,
) -> tuple[str, ...]:
    if not source_types:
        return ("l1_srs", "l2_537")
    cleaned = sorted({str(s).strip().lower() for s in source_types if str(s).strip()})
    return tuple(cleaned) if cleaned else ("l1_srs", "l2_537")


def _strip_col_base(col: str) -> str:
    base = _ARRAY_IDX_RE.sub("", col.strip())
    base = _TLV_DUP_RE.sub("", base)
    return base


def _cjk_bigrams(text: str) -> set[str]:
    grams: set[str] = set()
    for span in _CJK_SPAN_RE.findall(text):
        if len(span) < 2:
            continue
        for i in range(len(span) - 1):
            grams.add(span[i : i + 2])
    return grams


def _tokenize_query(query: str) -> tuple[list[str], list[str], set[str]]:
    """Return (phrase_tokens, word_tokens, query_cjk_bigrams) for bilingual matching."""
    q_raw = str(query or "").strip()
    if not q_raw:
        return [], [], set()

    # Split into coarse segments on punctuation first, then split Chinese connectors
    coarse = [seg.strip() for seg in _PUNCT_SPLIT_RE.split(q_raw) if seg.strip()]
    phrases: list[str] = []
    words: list[str] = []
    seen_p: set[str] = set()
    seen_w: set[str] = set()

    # Preserve normalized whole-query compact form if short
    compact_q = re.sub(r"\s+", "", q_raw).lower()
    if 2 <= len(compact_q) <= 32:
        phrases.append(compact_q)
        seen_p.add(compact_q)

    # Split on Chinese filler words to extract semantic concepts (e.g. OM-12)
    zh_stripped = _ZH_FILLER_RE.sub(" ", q_raw)
    for seg in _PUNCT_SPLIT_RE.split(zh_stripped):
        s = seg.strip()
        if not s:
            continue
        norm_s = re.sub(r"\s+", "", s).lower()
        if norm_s and norm_s not in seen_p:
            phrases.append(norm_s)
            seen_p.add(norm_s)

    # Re-combine adjacent short tokens like "莱斯" + "K" + "因子" -> "莱斯k因子"
    compact_zh_stripped = re.sub(r"\s+", " ", zh_stripped).strip()
    for sub in re.split(r"\s{2,}", compact_zh_stripped):
        c_sub = re.sub(r"\s+", "", sub).lower()
        if 2 <= len(c_sub) <= 24 and c_sub not in seen_p:
            phrases.append(c_sub)
            seen_p.add(c_sub)

    # Also build sliding 2-token and 3-token joins from coarse tokens (handles "莱斯 K 因子")
    for n_join in (2, 3):
        for i in range(max(0, len(coarse) - n_join + 1)):
            joined = "".join(coarse[i : i + n_join]).lower()
            joined_clean = _ZH_FILLER_RE.sub("", joined)
            if 2 <= len(joined_clean) <= 24 and joined_clean not in seen_p:
                phrases.append(joined_clean)
                seen_p.add(joined_clean)

    for tok in coarse + phrases:
        t_low = tok.lower()
        if len(t_low) >= 2 and t_low not in seen_w:
            words.append(t_low)
            seen_w.add(t_low)
        # Extract camelCase / alphanumeric sub-words (e.g. srsMaxTmDelay -> srs, max, tm, delay)
        for sub in _CAMEL_SPLIT_RE.findall(tok):
            s_low = sub.lower()
            if len(s_low) >= 2 and s_low not in seen_w:
                words.append(s_low)
                seen_w.add(s_low)

    cjk_grams = set()
    for p in phrases:
        cjk_grams.update(_cjk_bigrams(p))
    if not cjk_grams:
        cjk_grams = _cjk_bigrams(zh_stripped)

    return phrases, words, cjk_grams


def _is_non_unit_scale(scale: Any, offset: Any = None) -> bool:
    if scale is None or isinstance(scale, bool):
        return False
    try:
        sf = float(scale)
    except (TypeError, ValueError):
        return False
    of = 0.0
    if offset is not None and not isinstance(offset, bool):
        try:
            of = float(offset)
        except (TypeError, ValueError):
            of = 0.0
    return abs(sf - 1.0) > 1e-12 or abs(of) > 1e-12


def _format_dual_caliber_hint(scale: Any, unit: str) -> str:
    unit_disp = str(unit or "").strip() or "物理量"
    return f"[已按 scale={scale} 换算为 {unit_disp}；若按 CSV 原始整数过滤请换算门限或对照 v_l1_srs_raw]"


def _format_auto_sentinel_tag(entry: Any) -> str:
    if isinstance(entry, dict):
        vals = entry.get("sentinels")
        if vals is None:
            vals = entry.get("values")
        if vals is None and entry.get("value") is not None:
            vals = [entry.get("value")]
        if isinstance(vals, (list, tuple, set)):
            vals_list = list(vals)
        elif vals is not None:
            vals_list = [vals]
        else:
            vals_list = []
        ratio_pct = entry.get("ratio_pct")
        if ratio_pct is None and entry.get("ratio") is not None:
            try:
                ratio_pct = float(entry["ratio"]) * 100.0
            except (TypeError, ValueError):
                ratio_pct = None
        if not vals_list:
            return ""
        vals_str = ", ".join(str(v) for v in vals_list)
        if ratio_pct is not None:
            try:
                return f"[auto_sentinel_masked: {vals_str} ({float(ratio_pct):.1f}%)]"
            except (TypeError, ValueError):
                pass
        return f"[auto_sentinel_masked: {vals_str}]"
    if isinstance(entry, (list, tuple, set)) and entry:
        vals_str = ", ".join(str(v) for v in entry)
        return f"[auto_sentinel_masked: {vals_str}]"
    return ""


def _build_sql_hint(
    *,
    view: str,
    col: str,
    unit: str,
    scale: Any,
    physical_role: str,
    offset: Any = None,
) -> str:
    hints: list[str] = []
    q_col = sql_ident(col)

    if view == "v_l1_srs_arrays":
        hints.append(
            f'长数组列禁止直接用 run_sql 查 v_l1_srs_arrays，请用 run_stat_tool(op="array_channel_stats", params={{"array_col": "{col}"}})'
        )
        if _is_non_unit_scale(scale, offset):
            hints.append(_format_dual_caliber_hint(scale, unit))
        return "; ".join(hints)

    is_power = is_linear_power_field(col, unit=unit) or physical_role in (
        "SIGNAL_POWER",
        "INTERFERENCE_NOISE",
    )
    if is_power and str(unit).strip().lower() in ("dbm", ""):
        if is_linear_power_field(col, unit=unit) or str(unit).strip().lower() == "dbm":
            hints.append(f"dBm 功率列禁裸 AVG()，请用 rf_dbm_mean({q_col}) 或 rf_p50({q_col})")

    if not _PLAIN_IDENT_RE.fullmatch(col):
        hints.append(f"含特殊字符/下标，SQL 中必须双引号包裹: {q_col}")

    if _is_non_unit_scale(scale, offset):
        hints.append(_format_dual_caliber_hint(scale, unit))
    elif scale is None and str(unit).strip().lower() == "raw" and physical_role in (
        "PROPAGATION_DELAY",
        "CHANNEL_DISPERSION",
    ):
        hints.append("定点原始值(未标定物理换算)，严禁臆造物理换算系数")

    return "; ".join(hints)


def _lookup_column_metadata(
    rt: ToolRuntime,
    *,
    col: str,
    source_type: str,
    sys_coords_map: dict[str, dict[str, Any]],
    roles_desc_map: dict[str, str],
) -> dict[str, Any]:
    fields = rt.catalog.fields_by_source.get(source_type) or {}
    arrays = rt.catalog.arrays_by_source.get(source_type) or {}

    meta: dict[str, Any] = {}
    if col in fields and isinstance(fields[col], dict):
        meta = fields[col]
    else:
        base = _ARRAY_IDX_RE.sub("", col)
        if base in fields and isinstance(fields[base], dict):
            meta = fields[base]
        elif base in arrays and isinstance(arrays[base], dict):
            meta = arrays[base]
        else:
            base_nodup = _TLV_DUP_RE.sub("", base)
            if base_nodup in fields and isinstance(fields[base_nodup], dict):
                meta = fields[base_nodup]
            elif base_nodup in arrays and isinstance(arrays[base_nodup], dict):
                meta = arrays[base_nodup]

    if not meta and col in sys_coords_map:
        sc = sys_coords_map[col]
        meta = {
            "status": "SYSTEM",
            "zh_name": str(sc.get("description") or ""),
            "physical_role": "IDENTITY" if col != "radio_slot" else "TIME_COORD",
            "unit": "slot" if col == "radio_slot" else "id",
            "notes": "",
            "aliases": [],
            "sentinels": [],
        }
    elif not meta and col in _BUILTIN_VIRTUAL_COLS:
        meta = _BUILTIN_VIRTUAL_COLS[col]

    zh_name = str(meta.get("zh_name") or "").strip()
    if zh_name.upper() == "TBD":
        zh_name = ""
    notes = str(meta.get("notes") or "").strip()
    physical_role = str(meta.get("physical_role") or "").strip()
    unit = str(meta.get("unit") or "").strip()
    status = str(meta.get("status") or "UNMAPPED_FIELD").strip()
    scale = meta.get("scale")
    offset = meta.get("offset")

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

    aliases: list[str] = []
    seen_al: set[str] = set()
    for al in meta.get("aliases") or []:
        s = str(al).strip()
        if s and s.lower() not in seen_al:
            aliases.append(s)
            seen_al.add(s.lower())

    base_low = _strip_col_base(col).lower()
    for syn in _EXTRA_SYNONYMS.get(base_low, []):
        if syn.lower() not in seen_al:
            aliases.append(syn)
            seen_al.add(syn.lower())

    description = zh_name
    if not description and notes:
        description = notes[:120]

    return {
        "status": status,
        "zh_name": zh_name,
        "description": description,
        "notes": notes,
        "unit": unit,
        "scale": scale,
        "offset": offset,
        "sentinels": sentinels,
        "physical_role": physical_role,
        "role_description": roles_desc_map.get(physical_role, ""),
        "aliases": aliases,
    }


def _score_candidate(
    *,
    col: str,
    info: dict[str, Any],
    query: str,
    phrases: list[str],
    words: list[str],
    q_cjk_grams: set[str],
) -> float:
    col_low = col.lower()
    base_low = _strip_col_base(col).lower()
    col_parts = {p.lower() for p in _CAMEL_SPLIT_RE.findall(base_low) if len(p) >= 2}

    zh_norm = re.sub(r"\s+", "", info["zh_name"]).lower()
    notes_norm = re.sub(r"\s+", "", info["notes"]).lower()
    role_low = info["physical_role"].lower()
    role_desc_norm = re.sub(r"\s+", "", info["role_description"]).lower()
    unit_low = info["unit"].lower()
    aliases_norm = [re.sub(r"\s+", "", a).lower() for a in info["aliases"] if a]

    score = 0.0
    q_low = query.strip().lower()
    q_compact = re.sub(r"\s+", "", q_low)

    # 1. Exact matches
    if q_low == col_low or q_low == base_low:
        score += 140.0
    if any(q_compact == a for a in aliases_norm):
        score += 120.0
    if zh_norm and q_compact == zh_norm:
        score += 115.0

    # 2. Phrase-level matching (great for bilingual multi-concept queries like OM-12)
    matched_phrases = 0
    for p in phrases:
        if not p:
            continue
        p_hit = 0.0
        if p == col_low or p == base_low:
            p_hit = max(p_hit, 110.0)
        elif p in col_low:
            p_hit = max(p_hit, 65.0)

        for a in aliases_norm:
            if not a:
                continue
            if p == a:
                p_hit = max(p_hit, 105.0)
            elif len(a) >= 2 and (a in p or p in a):
                p_hit = max(p_hit, 75.0)

        if zh_norm:
            if p == zh_norm:
                p_hit = max(p_hit, 100.0)
            elif len(p) >= 2 and (p in zh_norm or (len(zh_norm) >= 2 and zh_norm in p)):
                p_hit = max(p_hit, 70.0)

        if p_hit > 0.0:
            score += p_hit
            matched_phrases += 1

    # 3. Token-level matching across column name, aliases, zh_name, role, unit, notes
    for w in words:
        if not w:
            continue
        if w == col_low or w == base_low or w in col_parts:
            score += 42.0
        elif w in col_low:
            score += 28.0

        if any(w == a for a in aliases_norm):
            score += 42.0
        elif any(w in a for a in aliases_norm):
            score += 24.0

        if zh_norm and w in zh_norm:
            score += 26.0
        elif role_low and w in role_low:
            score += 18.0
        elif role_desc_norm and w in role_desc_norm:
            score += 14.0
        elif unit_low and w == unit_low:
            score += 18.0
        elif notes_norm and len(w) >= 2 and w in notes_norm:
            score += 10.0
        elif w.isascii() and len(w) >= 3 and base_low:
            lo_len, hi_len = (len(w), len(base_low)) if len(w) <= len(base_low) else (len(base_low), len(w))
            if lo_len / hi_len >= 0.60:
                ratio = difflib.SequenceMatcher(None, w, base_low).ratio()
                if ratio >= 0.72:
                    score += 22.0 * ratio

    # 4. CJK bigram overlap between query and zh_name / aliases
    if q_cjk_grams:
        target_grams = _cjk_bigrams(info["zh_name"])
        for a in info["aliases"]:
            target_grams.update(_cjk_bigrams(a))
        overlap = q_cjk_grams & target_grams
        if overlap:
            score += min(36.0, 12.0 * len(overlap))

    if score <= 0.0:
        return 0.0

    # 5. Tie-breakers favoring verified, non-duplicate, primary scalar/[0] columns
    if info["status"].upper() in ("VERIFIED", "CODE_VERIFIED"):
        score += 10.0
    elif info["status"].upper() == "SYSTEM":
        score += 6.0
    if not _TLV_DUP_RE.match(col):
        score += 4.0
    m_idx = _ARRAY_IDX_RE.search(col)
    if not m_idx:
        score += 2.0
    elif m_idx.group(0) == "[0]":
        score += 1.5

    return score


def _fetch_column_samples(
    con: duckdb.DuckDBPyConnection,
    *,
    view: str,
    col: str,
    is_array_view: bool = False,
) -> list[Any]:
    q = sql_ident(col)
    try:
        if is_array_view:
            row = con.execute(
                f"SELECT {q} FROM {view} WHERE {q} IS NOT NULL LIMIT 1"
            ).fetchone()
            if not row or row[0] is None:
                return []
            val = row[0]
            if isinstance(val, (list, tuple)):
                non_null = [v for v in val if v is not None]
                head = sanitize_json_value(non_null[:4])
                return [f"list(len={len(val)}, non_null={len(non_null)}, head={head})"]
            return [sanitize_json_value(val)]

        rows = con.execute(
            f"SELECT DISTINCT {q} FROM ("
            f" SELECT {q} FROM {view} WHERE {q} IS NOT NULL LIMIT 200"
            f") LIMIT 3"
        ).fetchall()
        return [sanitize_json_value(r[0]) for r in rows if r and r[0] is not None]
    except Exception:
        return []


def _describe_view(con: duckdb.DuckDBPyConnection, view_name: str) -> list[tuple[str, str]]:
    rows = con.execute(f"DESCRIBE {view_name}").fetchall()
    return [(str(r[0]), str(r[1])) for r in rows]


def _inspect_view_stats(
    con: duckdb.DuckDBPyConnection,
    *,
    view_name: str,
    cols_set: set[str],
    meta_time_range: list[str] | None = None,
    audit_row_count: int = 0,
) -> dict[str, Any]:
    sel_parts = ["COUNT(*) AS cnt"]
    if "cell_key" in cols_set:
        sel_parts.append("COUNT(DISTINCT cell_key) AS cell_cnt")
    else:
        sel_parts.append("0 AS cell_cnt")
    if "crnti" in cols_set:
        sel_parts.append("COUNT(DISTINCT crnti) AS ue_cnt")
    else:
        sel_parts.append("0 AS ue_cnt")
    if "radio_slot" in cols_set:
        sel_parts.append("MIN(radio_slot) AS min_slot, MAX(radio_slot) AS max_slot")
    else:
        sel_parts.append("NULL AS min_slot, NULL AS max_slot")
    if "uwTime" in cols_set:
        norm_t = "LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0')"
        sel_parts.append(f"MIN({norm_t}) AS min_t, MAX({norm_t}) AS max_t")
    else:
        sel_parts.append("NULL AS min_t, NULL AS max_t")

    row = con.execute(f"SELECT {', '.join(sel_parts)} FROM {view_name}").fetchone()
    row_cnt = int(row[0] or 0) if row else 0
    cell_cnt = int(row[1] or 0) if row else 0
    ue_cnt = int(row[2] or 0) if row else 0
    slot_range = [sanitize_json_value(row[3]), sanitize_json_value(row[4])] if row else [None, None]
    wall_range = (
        [str(row[5]), str(row[6])]
        if (row and row[5] is not None and row[6] is not None)
        else (list(meta_time_range) if meta_time_range else None)
    )

    cell_ids: list[str] = []
    if "cell_key" in cols_set and row_cnt > 0:
        c_rows = con.execute(
            f"SELECT DISTINCT cell_key FROM {view_name} WHERE cell_key IS NOT NULL ORDER BY cell_key LIMIT 50"
        ).fetchall()
        cell_ids = [str(r[0]) for r in c_rows]

    role_arms: list[str] = []
    if "role_arm" in cols_set and row_cnt > 0:
        a_rows = con.execute(
            f"SELECT DISTINCT role_arm FROM {view_name} WHERE role_arm IS NOT NULL ORDER BY role_arm"
        ).fetchall()
        role_arms = [str(r[0]) for r in a_rows]

    ambr_col = next((c for c in ("ambr", "ueAmbr", "dlAmbr") if c in cols_set), None)
    ambr_values: list[str] = []
    if ambr_col and row_cnt > 0:
        aq = sql_ident(ambr_col)
        am_rows = con.execute(
            f"SELECT DISTINCT TRIM(CAST({aq} AS VARCHAR)) AS v FROM {view_name}"
            f" WHERE {aq} IS NOT NULL AND TRIM(CAST({aq} AS VARCHAR)) != ''"
            f" ORDER BY v LIMIT 30"
        ).fetchall()
        ambr_values = [str(r[0]) for r in am_rows]

    bwp_ids: list[Any] = []
    if "bwpId" in cols_set and row_cnt > 0:
        b_rows = con.execute(
            f"SELECT DISTINCT bwpId FROM {view_name} WHERE bwpId IS NOT NULL ORDER BY bwpId LIMIT 20"
        ).fetchall()
        bwp_ids = [sanitize_json_value(r[0]) for r in b_rows]

    cov = "partial" if audit_row_count > 0 else "complete"
    return {
        "row_count": row_cnt,
        "column_count": len(cols_set),
        "time_range": wall_range,
        "slot_range": slot_range,
        "cell_ids": cell_ids,
        "cell_count": cell_cnt,
        "ue_count": ue_cnt,
        "ambr_count": len(ambr_values),
        "ambr_values": ambr_values,
        "bwp_ids": bwp_ids,
        "role_arms": role_arms,
        "audit_row_count": audit_row_count,
        "coverage_status": cov,
    }


def _collect_dataset_stats_for_view(
    con: duckdb.DuckDBPyConnection,
    *,
    view_name: str,
    cols_set: set[str],
) -> dict[str, dict[str, Any]]:
    if "dataset_id" not in cols_set:
        return {}
    sel_parts = ["dataset_id", "COUNT(*) AS cnt"]
    sel_parts.append("COUNT(DISTINCT crnti) AS ue_cnt" if "crnti" in cols_set else "0 AS ue_cnt")
    sel_parts.append(
        "MIN(radio_slot) AS min_slot, MAX(radio_slot) AS max_slot"
        if "radio_slot" in cols_set
        else "NULL AS min_slot, NULL AS max_slot"
    )
    if "uwTime" in cols_set:
        norm_t = "LPAD(SPLIT_PART(TRIM(CAST(uwTime AS VARCHAR)), '.', 1), 8, '0')"
        sel_parts.append(f"MIN({norm_t}) AS min_t, MAX({norm_t}) AS max_t")
    else:
        sel_parts.append("NULL AS min_t, NULL AS max_t")

    rows = con.execute(
        f"SELECT {', '.join(sel_parts)} FROM {view_name} GROUP BY dataset_id"
    ).fetchall()
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        did = str(r[0])
        out[did] = {
            "row_count": int(r[1] or 0),
            "ue_count": int(r[2] or 0),
            "slot_range": [sanitize_json_value(r[3]), sanitize_json_value(r[4])],
            "wall_time_range": [str(r[5]), str(r[6])] if (r[5] is not None and r[6] is not None) else None,
            "cells": [],
        }

    if "cell_key" in cols_set and out:
        c_rows = con.execute(
            f"SELECT DISTINCT dataset_id, cell_key FROM {view_name}"
            f" WHERE cell_key IS NOT NULL ORDER BY dataset_id, cell_key"
        ).fetchall()
        for r in c_rows:
            did = str(r[0])
            if did in out and len(out[did]["cells"]) < 50:
                out[did]["cells"].append(str(r[1]))

    return out


def run_discover_workspace(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    query: str = "",
    column_pattern: str = "",
    source_types: tuple[str, ...] | list[str] = ("l1_srs", "l2_537"),
    top_k: int = 15,
    mounts: list[SessionDatasetMount] | dict[str, Any] | None = None,
    scope: ScopeFilter | dict[str, Any] | None = None,
) -> ToolArtifact:
    """Discover views, dataset coverage, and matching columns across 4,000+ columns without full-table scans."""
    t0 = time.perf_counter()
    norm_mounts = _normalize_mounts(mounts)
    norm_scope = _normalize_scope(scope)
    norm_source_types = _normalize_source_types(source_types)
    k = max(1, min(int(top_k), 100))
    q_str = str(query or "").strip()
    pat_str = str(column_pattern or "").strip()

    qfp = compute_query_fingerprint(
        {
            "tool": "discover_workspace",
            "ds": sorted(dataset_ids),
            "q": q_str,
            "pat": pat_str,
            "st": list(norm_source_types),
            "k": k,
            "scope": norm_scope.model_dump() if norm_scope else {},
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    labels = rt.get_dataset_labels(dataset_ids, norm_mounts)
    mount_by_id = {m.dataset_id: m for m in (norm_mounts or [])}
    sentinels = rt.catalog.get_sentinels_map("l1_srs", include_array_families=True)

    concepts = rt.catalog.concepts or {}
    sys_coords_map = {
        str(c.get("name")): c
        for c in (concepts.get("system_coordinates") or [])
        if isinstance(c, dict) and c.get("name")
    }
    roles_desc_map = {
        str(k_r): str(v_r)
        for k_r, v_r in (concepts.get("physical_roles") or {}).items()
    }

    views_available: dict[str, Any] = {}
    datasets_summary: dict[str, Any] = {}
    matched_columns: list[dict[str, Any]] = []
    claims: dict[str, ClaimableMetric] = {}
    total_rows = 0
    any_partial = False
    auto_detected_sentinels: dict[str, Any] = {}
    scaled_columns_meta: dict[str, Any] = {}

    session_kwargs: dict[str, Any] = {
        "dataset_ids": dataset_ids,
        "mounts": norm_mounts,
        "scope": norm_scope,
        "catalog_sentinels": sentinels,
        "threads": rt.settings.duckdb_threads,
        "memory_limit": rt.settings.duckdb_memory_limit,
    }
    try:
        if "catalog" in inspect.signature(open_session_duckdb).parameters:
            session_kwargs["catalog"] = rt.catalog
    except (TypeError, ValueError):
        pass

    with open_session_duckdb(rt.db, **session_kwargs) as (con, meta):
        has_l1 = bool(meta.get("has_l1"))
        has_l1_arrays = bool(meta.get("has_l1_arrays"))
        has_l2 = bool(meta.get("has_l2"))
        raw_auto_sents = meta.get("auto_detected_sentinels")
        if isinstance(raw_auto_sents, dict):
            auto_detected_sentinels = dict(raw_auto_sents)
        raw_scaled_cols = meta.get("scaled_columns")
        if isinstance(raw_scaled_cols, dict):
            scaled_columns_meta = dict(raw_scaled_cols)

        # Audit row counts (fast metadata/single-column count)
        total_audit_rows = 0
        audit_by_ds: dict[str, int] = {}
        if has_l1:
            try:
                aud_rows = con.execute(
                    "SELECT dataset_id, COUNT(*) FROM v_audit_rows GROUP BY dataset_id"
                ).fetchall()
                for r in aud_rows:
                    cnt = int(r[1] or 0)
                    audit_by_ds[str(r[0])] = cnt
                    total_audit_rows += cnt
            except Exception:
                total_audit_rows = 0
            if total_audit_rows > 0:
                any_partial = True

        # Metadata-only DESCRIBE for active views
        view_schemas: list[tuple[str, str, list[tuple[str, str]]]] = []
        l1_ds_stats: dict[str, dict[str, Any]] = {}
        l2_ds_stats: dict[str, dict[str, Any]] = {}

        if has_l1:
            l1_desc = _describe_view(con, "v_l1_srs_valid")
            l1_cols_set = {c for c, _ in l1_desc}
            v1_info = _inspect_view_stats(
                con,
                view_name="v_l1_srs_valid",
                cols_set=l1_cols_set,
                meta_time_range=meta.get("actual_time_range"),
                audit_row_count=total_audit_rows,
            )
            v1_info["source_type"] = "l1_srs"
            views_available["v_l1_srs_valid"] = v1_info
            total_rows += v1_info["row_count"]
            l1_ds_stats = _collect_dataset_stats_for_view(
                con, view_name="v_l1_srs_valid", cols_set=l1_cols_set
            )
            if "l1_srs" in norm_source_types:
                view_schemas.append(("v_l1_srs_valid", "l1_srs", l1_desc))

            views_available["v_audit_rows"] = {
                "source_type": "l1_srs",
                "row_count": total_audit_rows,
                "column_count": len(l1_desc),
                "audit_row_count": total_audit_rows,
                "coverage_status": "partial" if total_audit_rows > 0 else "complete",
            }

        if has_l1_arrays:
            arr_desc = _describe_view(con, "v_l1_srs_arrays")
            arr_cols_only = [
                (c, dt)
                for c, dt in arr_desc
                if c not in ("record_id", "dataset_id", "file_id", "file_row_id")
            ]
            arr_cnt_row = con.execute("SELECT COUNT(*) FROM v_l1_srs_arrays").fetchone()
            views_available["v_l1_srs_arrays"] = {
                "source_type": "l1_srs",
                "row_count": int(arr_cnt_row[0] or 0) if arr_cnt_row else 0,
                "column_count": len(arr_desc),
                "array_columns": [c for c, _ in arr_cols_only],
                "audit_row_count": total_audit_rows,
                "coverage_status": "partial" if total_audit_rows > 0 else "complete",
                "note": "禁止在 run_sql 直接查 v_l1_srs_arrays，请使用 run_stat_tool(op='array_channel_stats')",
            }
            if "l1_srs" in norm_source_types:
                view_schemas.append(("v_l1_srs_arrays", "l1_srs", arr_cols_only))

        if has_l2:
            l2_desc = _describe_view(con, "v_l2_537_valid")
            l2_cols_set = {c for c, _ in l2_desc}
            v2_info = _inspect_view_stats(
                con,
                view_name="v_l2_537_valid",
                cols_set=l2_cols_set,
                meta_time_range=meta.get("actual_time_range") if not has_l1 else None,
                audit_row_count=0,
            )
            v2_info["source_type"] = "l2_537"
            views_available["v_l2_537_valid"] = v2_info
            total_rows += v2_info["row_count"]
            l2_ds_stats = _collect_dataset_stats_for_view(
                con, view_name="v_l2_537_valid", cols_set=l2_cols_set
            )
            if "l2_537" in norm_source_types:
                view_schemas.append(("v_l2_537_valid", "l2_537", l2_desc))

        if has_l1 and has_l2:
            seg_desc = _describe_view(con, "v_segment_window")
            views_available["v_segment_window"] = {
                "source_type": "l1_srs+l2_537",
                "row_count": views_available.get("v_l2_537_valid", {}).get("row_count", 0),
                "column_count": len(seg_desc),
                "audit_row_count": total_audit_rows,
                "coverage_status": "partial" if total_audit_rows > 0 else "complete",
                "note": "L2 537 ASOF LEFT JOIN L1 SRS 跨层关联视图",
            }

        # Build per-dataset summaries
        for did in dataset_ids:
            ds_obj = rt.db.get_dataset(did)
            m = mount_by_id.get(did)
            role_arm = m.role_arm if m else "SINGLE"
            l1_s = l1_ds_stats.get(did)
            l2_s = l2_ds_stats.get(did)

            src_list: list[str] = []
            if l1_s is not None:
                src_list.append("l1_srs")
            if l2_s is not None:
                src_list.append("l2_537")
            if not src_list and ds_obj and ds_obj.source_types:
                src_list = [str(s).lower() for s in ds_obj.source_types]
            src_label = "+".join(src_list) if src_list else "unknown"

            l1_rows = l1_s["row_count"] if l1_s else 0
            l2_rows = l2_s["row_count"] if l2_s else 0
            ds_rows = l1_rows + l2_rows
            ds_audit = audit_by_ds.get(did, 0)
            ds_cov = "partial" if ds_audit > 0 else "complete"

            cells = sorted(set((l1_s["cells"] if l1_s else []) + (l2_s["cells"] if l2_s else [])))
            primary_s = l1_s or l2_s or {}
            time_span = {
                "wall_time_range": primary_s.get("wall_time_range"),
                "slot_range": primary_s.get("slot_range") or [None, None],
            }

            datasets_summary[did] = {
                "dataset_id": did,
                "alias": labels.get(did, did),
                "role_arm": role_arm,
                "source_type": src_label,
                "source_types": src_list,
                "row_count": ds_rows,
                "l1_row_count": l1_rows,
                "l2_row_count": l2_rows,
                "audit_row_count": ds_audit,
                "coverage_status": ds_cov,
                "cells": cells,
                "cell_count": len(cells),
                "ue_count": max(
                    l1_s["ue_count"] if l1_s else 0,
                    l2_s["ue_count"] if l2_s else 0,
                ),
                "time_span": time_span,
            }

            claims[f"$.datasets.{did}.valid_rows"] = ClaimableMetric(
                metric_path=f"$.datasets.{did}.valid_rows",
                value=ds_rows,
                unit="条",
                label=f"{labels.get(did, did)} 有效业务行数",
                coverage_status=ds_cov,  # type: ignore[arg-type]
                sample_size=ds_rows,
            )
            claims[f"$.datasets.{did}.audit_row_count"] = ClaimableMetric(
                metric_path=f"$.datasets.{did}.audit_row_count",
                value=ds_audit,
                unit="条",
                label=f"{labels.get(did, did)} 流控/损坏剔除行数",
                coverage_status=ds_cov,  # type: ignore[arg-type]
            )
            claims[f"$.datasets.{did}.cell_count"] = ClaimableMetric(
                metric_path=f"$.datasets.{did}.cell_count",
                value=len(cells),
                unit="个",
                label=f"{labels.get(did, did)} 覆盖小区数",
                coverage_status=ds_cov,  # type: ignore[arg-type]
            )

        # Compile optional regex filter
        pat_re: re.Pattern[str] | None = None
        if pat_str:
            try:
                pat_re = re.compile(pat_str, re.IGNORECASE)
            except re.error:
                pat_re = re.compile(re.escape(pat_str), re.IGNORECASE)

        phrases, words, q_cjk_grams = _tokenize_query(q_str)
        prio_rank = {c.lower(): idx for idx, c in enumerate(_DEFAULT_PRIORITY_COLS)}

        scored: list[tuple[float, int, str, str, str, str, dict[str, Any]]] = []
        view_order_map = {"v_l1_srs_valid": 0, "v_l2_537_valid": 1, "v_l1_srs_arrays": 2}

        for view_name, st, desc_rows in view_schemas:
            v_ord = view_order_map.get(view_name, 9)
            for col_name, dtype_str in desc_rows:
                if pat_re is not None and not pat_re.search(col_name):
                    continue
                info = _lookup_column_metadata(
                    rt,
                    col=col_name,
                    source_type=st,
                    sys_coords_map=sys_coords_map,
                    roles_desc_map=roles_desc_map,
                )
                if q_str:
                    sc = _score_candidate(
                        col=col_name,
                        info=info,
                        query=q_str,
                        phrases=phrases,
                        words=words,
                        q_cjk_grams=q_cjk_grams,
                    )
                    if sc <= 0.0:
                        continue
                else:
                    # Pattern-only or general overview ranking
                    col_l = col_name.lower()
                    if col_l in prio_rank:
                        sc = 200.0 - prio_rank[col_l]
                    elif info["status"].upper() in ("VERIFIED", "CODE_VERIFIED"):
                        sc = 50.0
                    elif info["status"].upper() == "SYSTEM":
                        sc = 30.0
                    else:
                        sc = 5.0
                    if pat_re is not None:
                        sc += 20.0
                scored.append((sc, v_ord, view_name, st, col_name, dtype_str, info))

        scored.sort(key=lambda item: (-item[0], item[1], item[4]))
        if not q_str and not pat_str:
            top_hits = []
            seen_ov_cols: set[str] = set()
            for item in scored:
                col_key = item[4].lower()
                if col_key in seen_ov_cols:
                    continue
                seen_ov_cols.add(col_key)
                top_hits.append(item)
                if len(top_hits) >= k:
                    break
        else:
            top_hits = scored[:k]

        # Targeted single-column sample queries ONLY for the final top_k matched columns
        for _, _, view_name, st, col_name, dtype_str, info in top_hits:
            samples = _fetch_column_samples(
                con,
                view=view_name,
                col=col_name,
                is_array_view=(view_name == "v_l1_srs_arrays"),
            )
            sc_meta = scaled_columns_meta.get(col_name) if isinstance(scaled_columns_meta.get(col_name), dict) else {}
            col_scale = info["scale"] if info["scale"] is not None else sc_meta.get("scale")
            col_offset = info.get("offset") if info.get("offset") is not None else sc_meta.get("offset")
            col_unit = info["unit"] or str(sc_meta.get("unit") or "")

            sql_hint = _build_sql_hint(
                view=view_name,
                col=col_name,
                unit=col_unit,
                scale=col_scale,
                physical_role=info["physical_role"],
                offset=col_offset,
            )

            col_desc = str(info["description"] or "").strip()
            if _is_non_unit_scale(col_scale, col_offset):
                dual_hint = _format_dual_caliber_hint(col_scale, col_unit)
                if dual_hint not in col_desc:
                    col_desc = f"{col_desc} {dual_hint}".strip()

            auto_entry = auto_detected_sentinels.get(col_name)
            if auto_entry is None:
                base_col = _ARRAY_IDX_RE.sub("", col_name)
                if base_col != col_name:
                    auto_entry = auto_detected_sentinels.get(base_col)
            auto_tag = _format_auto_sentinel_tag(auto_entry) if auto_entry is not None else ""
            col_sentinels = list(info["sentinels"])
            if auto_tag:
                if auto_tag not in col_desc:
                    col_desc = f"{col_desc} {auto_tag}".strip()
                sql_hint = f"{sql_hint}; {auto_tag}".strip("; ") if sql_hint else auto_tag
                if isinstance(auto_entry, dict):
                    raw_vals = auto_entry.get("sentinels") or auto_entry.get("values") or []
                    for sv in raw_vals:
                        if sv not in col_sentinels:
                            col_sentinels.append(sv)

            col_record: dict[str, Any] = {
                "view": view_name,
                "source_type": st,
                "column": col_name,
                "dtype": dtype_str,
                "unit": col_unit,
                "scale": col_scale,
                "sentinels": col_sentinels,
                "physical_role": info["physical_role"],
                "status": info["status"],
                "description": col_desc,
                "aliases": info["aliases"],
                "notes": info["notes"],
                "samples": samples,
                "sql_hint": sql_hint,
            }
            if auto_entry is not None:
                col_record["auto_detected_sentinels"] = sanitize_json_value(auto_entry)
            matched_columns.append(col_record)

    cov_global = "partial" if any_partial else "complete"
    summary_dict = {
        "query": q_str,
        "column_pattern": pat_str,
        "source_types": list(norm_source_types),
        "views_available": views_available,
        "datasets_summary": datasets_summary,
        "matched_columns": matched_columns,
        "matched_count": len(matched_columns),
        "auto_detected_sentinels": sanitize_json_value(auto_detected_sentinels),
        "scaled_columns": sanitize_json_value(scaled_columns_meta),
        "total_columns_indexed": sum(
            int(v.get("column_count") or 0)
            for vname, v in views_available.items()
            if vname in ("v_l1_srs_valid", "v_l2_537_valid", "v_l1_srs_arrays")
        ),
    }

    # Build concise, LLM-friendly brief_highlights
    view_parts = []
    for vn in ("v_l1_srs_valid", "v_l2_537_valid", "v_l1_srs_arrays"):
        if vn in views_available:
            vi = views_available[vn]
            view_parts.append(f"{vn}({vi['row_count']:,}行/{vi['column_count']}列)")
    top_col_preview = ", ".join(
        f"{m['view']}.{m['column']}" + (f"[{m['unit']}]" if m["unit"] else "")
        for m in matched_columns[:8]
    )
    hl_parts = [
        f"工作区侦察完成：{len(dataset_ids)} 份数据集，视图=[{', '.join(view_parts) or '无'}]，覆盖态={cov_global}",
    ]
    if any_partial:
        hl_parts.append(f"流控/损坏剔除 {total_audit_rows:,} 行(v_audit_rows>0)")
    if q_str or pat_str:
        hl_parts.append(f"检索命中 {len(matched_columns)} 列（Top: {top_col_preview or '无'}）")
    else:
        hl_parts.append(f"核心代表列 Top-{len(matched_columns)}: {top_col_preview or '无'}")
    if auto_detected_sentinels:
        auto_items = []
        for a_col, a_ent in list(auto_detected_sentinels.items())[:6]:
            tag = _format_auto_sentinel_tag(a_ent)
            if tag:
                auto_items.append(f"{a_col} {tag}")
        if auto_items:
            hl_parts.append("自动哨兵掩码: " + ", ".join(auto_items))
    scaled_matched = [
        f"{m['column']} {_format_dual_caliber_hint(m['scale'], m['unit'])}"
        for m in matched_columns
        if _is_non_unit_scale(m.get("scale"))
    ][:4]
    if scaled_matched:
        hl_parts.append("物理换算口径: " + "; ".join(scaled_matched))
    highlights = "；".join(hl_parts)

    return rt.register_artifact(
        tool_name="discover_workspace",
        op="discover_workspace",
        evidence_type=EvidenceType.SCHEMA_OVERVIEW,
        grain=DrillLevel.CELL,
        coverage_status=cov_global,
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="discover_workspace",
            op="discover_workspace",
            dataset_ids=dataset_ids,
            metrics=[m["column"] for m in matched_columns[:8]],
            evidence_type=EvidenceType.SCHEMA_OVERVIEW,
            drill_level=DrillLevel.CELL,
            scope=norm_scope,
        ),
        row_count=total_rows,
        brief_highlights=highlights,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )
