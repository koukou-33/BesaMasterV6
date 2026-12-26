"""权威知识资产加载器：字段字典、哨兵优先级解析、第一性原理本体与特性规格。"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

_PLACEHOLDER_ZH_NAMES: frozenset[str] = frozenset(
    {"tbd", "todo", "unknown", "none", "null", "n/a", "-"}
)
_SIMPLE_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _clean_zh_name(zh_name: str | None) -> str:
    """清洗字段中文名，剥离空白与占位符（TBD/TODO/unknown/none/null/n/a/-）。"""
    s = str(zh_name or "").strip()
    if not s or s.lower() in _PLACEHOLDER_ZH_NAMES:
        return ""
    return s


def sql_col_ref(col: str) -> str:
    """安全格式化 SQL 列引用：含 `[`、`]`、空格、连字符或非 `[A-Za-z0-9_]` 字符时自动双引号包裹（防重复加引号）。"""
    s = str(col or "").strip()
    if not s:
        return s
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return s
    if _SIMPLE_SQL_IDENT_RE.match(s):
        return s
    return '"' + s.replace('"', '""') + '"'


def fmt_col_zh(col: str, zh_name: str | None = None, *, is_unmapped: bool = False) -> str:
    """格式化列名+中文名展示文本：未入典列渲染 `col（未入典列）`，有效中文名且与列名不同时渲染 `col（zh）`，否则仅返回 `col`。"""
    c = str(col or "").strip()
    if is_unmapped:
        return f"{c}（未入典列）" if c else ""
    zh = _clean_zh_name(zh_name)
    if zh and zh.lower() != c.lower():
        return f"{c}（{zh}）"
    return c


class KnowledgeCatalog:
    """加载并缓存 knowledge_assets/ 下的本体、分源字段字典与特性文档。"""

    def __init__(self, assets_root: Path | str) -> None:
        self.assets_root = Path(assets_root)
        self.concepts: dict[str, Any] = {}
        self.signal_chain_ontology: dict[str, Any] = {}
        self.fields_by_source: dict[str, dict[str, dict[str, Any]]] = {}
        self.arrays_by_source: dict[str, dict[str, dict[str, Any]]] = {}
        self.features: dict[str, dict[str, Any]] = {}
        self.reload()

    def reload(self) -> None:
        concepts_path = self.assets_root / "field_catalog" / "_concepts.yaml"
        if concepts_path.exists():
            self.concepts = yaml.safe_load(concepts_path.read_text(encoding="utf-8")) or {}

        ontology_path = self.assets_root / "field_catalog" / "signal_chain_ontology.yaml"
        if ontology_path.exists():
            self.signal_chain_ontology = yaml.safe_load(ontology_path.read_text(encoding="utf-8")) or {}
        else:
            self.signal_chain_ontology = {}

        self.fields_by_source.clear()
        self.arrays_by_source.clear()
        for cat_path in sorted((self.assets_root / "field_catalog").glob("*/*.yaml")):
            data = yaml.safe_load(cat_path.read_text(encoding="utf-8")) or {}
            st = str(data.get("source_type", "")).strip().lower()
            if not st:
                continue
            self.fields_by_source[st] = data.get("fields") or {}
            self.arrays_by_source[st] = data.get("array_families") or {}

        self.features.clear()
        for feat_path in sorted((self.assets_root / "features").glob("*.md")):
            text = feat_path.read_text(encoding="utf-8")
            m = re.match(r"^---\s*\n(.*?)\n---\s*\n(.*)$", text, flags=re.DOTALL)
            if m:
                fm = yaml.safe_load(m.group(1)) or {}
                fid = str(fm.get("feature_id", feat_path.stem)).upper()
                self.features[fid] = {"frontmatter": fm, "body": m.group(2).strip(), "path": str(feat_path)}

    @staticmethod
    def _is_active_sentinel(entry: Any, *, trust_code_agent: bool = True) -> bool:
        if not isinstance(entry, dict) or entry.get("value") is None:
            return False
        source = str(entry.get("source") or "").strip().upper()
        if source == "HUMAN" or entry.get("verified") is True:
            return True
        if trust_code_agent and source == "CODE_AGENT" and bool(str(entry.get("code_ref") or "").strip()):
            return True
        return False

    @staticmethod
    def _extract_scale_offset(meta: dict[str, Any] | None) -> tuple[float, float, str] | None:
        if not isinstance(meta, dict):
            return None
        raw_scale = meta.get("scale")
        if raw_scale is None or isinstance(raw_scale, bool):
            return None
        try:
            scale_f = float(raw_scale)
        except (TypeError, ValueError):
            return None
        raw_offset = meta.get("offset")
        if raw_offset is None or isinstance(raw_offset, bool):
            offset_f = 0.0
        else:
            try:
                offset_f = float(raw_offset)
            except (TypeError, ValueError):
                offset_f = 0.0
        if abs(scale_f - 1.0) <= 1e-12 and abs(offset_f) <= 1e-12:
            return None
        return (scale_f, offset_f, str(meta.get("unit") or ""))

    def get_sentinels_map(
        self,
        source_type: str = "l1_srs",
        *,
        trust_code_agent: bool = True,
        include_array_families: bool = False,
    ) -> dict[str, list[int | float]]:
        """返回 {name: [sentinel_values]}（默认激活 HUMAN、verified=True 及携带非空 code_ref 的 CODE_AGENT 哨兵）。"""
        st = source_type.lower()
        out: dict[str, list[int | float]] = {}

        def _collect(entries: dict[str, dict[str, Any]]) -> None:
            for fname, meta in entries.items():
                vals: list[int | float] = []
                for s in (meta or {}).get("sentinels") or []:
                    if self._is_active_sentinel(s, trust_code_agent=trust_code_agent):
                        val = s["value"]
                        if val not in vals:
                            vals.append(val)
                if vals:
                    if fname in out:
                        for v in vals:
                            if v not in out[fname]:
                                out[fname].append(v)
                    else:
                        out[fname] = vals

        _collect(self.fields_by_source.get(st) or {})
        if include_array_families:
            _collect(self.arrays_by_source.get(st) or {})
        return out

    def get_scale_offset_map(
        self,
        source_type: str = "l1_srs",
        *,
        include_array_families: bool = True,
    ) -> dict[str, tuple[float, float, str]]:
        """返回需执行物理量纲换算的字段与数组族映射：{name: (scale, offset, unit)}。"""
        st = source_type.lower()
        out: dict[str, tuple[float, float, str]] = {}
        for fname, meta in (self.fields_by_source.get(st) or {}).items():
            parsed = self._extract_scale_offset(meta)
            if parsed is not None:
                out[fname] = parsed
        if include_array_families:
            for fam_name, meta in (self.arrays_by_source.get(st) or {}).items():
                if fam_name in out:
                    continue
                parsed = self._extract_scale_offset(meta)
                if parsed is not None:
                    out[fam_name] = parsed
        return out

    def get_column_scale_offset(
        self,
        col_name: str,
        source_type: str = "l1_srs",
    ) -> tuple[float, float, str] | None:
        """解析单列（含 main_flat 展开列如 cheReliaRho[0]）的 (scale, offset, unit)；无需换算返回 None。"""
        st = source_type.lower()
        raw_name = str(col_name or "").strip()
        if not raw_name:
            return None
        fields = self.fields_by_source.get(st) or {}
        if raw_name in fields:
            return self._extract_scale_offset(fields.get(raw_name))
        arrays = self.arrays_by_source.get(st) or {}
        base = re.sub(r"\[\d+\]$", "", raw_name)
        if base and base != raw_name:
            if base in fields:
                return self._extract_scale_offset(fields.get(base))
            if base in arrays:
                return self._extract_scale_offset(arrays.get(base))
        if raw_name in arrays:
            return self._extract_scale_offset(arrays.get(raw_name))
        base_no_dup = re.sub(r"^tlv\d+_dup\d+_", "", base, flags=re.IGNORECASE)
        if base_no_dup and base_no_dup != base:
            if base_no_dup in fields:
                return self._extract_scale_offset(fields.get(base_no_dup))
            if base_no_dup in arrays:
                return self._extract_scale_offset(arrays.get(base_no_dup))
        return None

    def get_array_family_meta(self, family_name: str, source_type: str = "l1_srs") -> dict[str, Any] | None:
        """获取 array_families 元数据（支持传家族名或带下标列如 cheReliaRho[0]）。"""
        st = source_type.lower()
        raw_name = str(family_name or "").strip()
        if not raw_name:
            return None
        arrays = self.arrays_by_source.get(st) or {}
        meta = arrays.get(raw_name)
        if isinstance(meta, dict):
            return meta
        base = re.sub(r"\[\d+\]$", "", raw_name)
        if base and base != raw_name:
            meta_base = arrays.get(base)
            if isinstance(meta_base, dict):
                return meta_base
        base_no_dup = re.sub(r"^tlv\d+_dup\d+_", "", base, flags=re.IGNORECASE)
        if base_no_dup and base_no_dup != base:
            meta_nd = arrays.get(base_no_dup)
            if isinstance(meta_nd, dict):
                return meta_nd
        return None

    def get_field_unit(self, field_name: str, source_type: str = "l1_srs") -> str:
        meta = self.get_field_meta(field_name, source_type)
        if isinstance(meta, dict):
            return str(meta.get("unit") or "")
        return ""

    def get_field_meta(self, field_name: str, source_type: str = "l1_srs") -> dict[str, Any] | None:
        """获取字段元数据；若为数组展开列（如 cheReliaRho[0]）或数组族名，则自动继承 array_families 定义。"""
        st = source_type.lower()
        raw_name = str(field_name or "").strip()
        if not raw_name:
            return None
        fields = self.fields_by_source.get(st) or {}
        meta = fields.get(raw_name)
        if isinstance(meta, dict):
            return meta
        arrays = self.arrays_by_source.get(st) or {}
        base = re.sub(r"\[\d+\]$", "", raw_name)
        if base and base != raw_name:
            meta_base = fields.get(base)
            if isinstance(meta_base, dict):
                return meta_base
            arr_base = arrays.get(base)
            if isinstance(arr_base, dict):
                return arr_base
        arr_exact = arrays.get(raw_name)
        if isinstance(arr_exact, dict):
            return arr_exact
        base_no_dup = re.sub(r"^tlv\d+_dup\d+_", "", base, flags=re.IGNORECASE)
        if base_no_dup and base_no_dup != base:
            m2 = fields.get(base_no_dup) or arrays.get(base_no_dup)
            if isinstance(m2, dict):
                return m2
        return None

    def get_field_status(self, field_name: str, source_type: str = "l1_srs") -> str:
        """返回字段或数组族的核实状态（VERIFIED / CODE_VERIFIED / UNMAPPED_FIELD）。"""
        meta = self.get_field_meta(field_name, source_type)
        if not isinstance(meta, dict):
            return "UNMAPPED_FIELD"
        status = str(meta.get("status") or "").strip()
        return status or "UNMAPPED_FIELD"

    def is_mapped_field(self, field_name: str, source_type: str = "l1_srs") -> bool:
        """VERIFIED 与 CODE_VERIFIED 均视为已核实映射字段。"""
        meta = self.get_field_meta(field_name, source_type)
        if not isinstance(meta, dict):
            return False
        return str(meta.get("status") or "").upper() in {"VERIFIED", "CODE_VERIFIED"}

    _SYSTEM_COORD_NON_PHYSICAL_LOWER: frozenset[str] = frozenset(
        {
            "record_id",
            "file_row_id",
            "radio_slot",
            "ts_epoch_ms",
            "ts_rel_sec",
            "wall_time_ms",
            "wall_time_hms",
            "radio_time_label",
            "sounding_round_id",
            "dataset_id",
            "file_id",
            "domain_id",
            "segment_id",
            "flow_status",
            "csv_structure_status",
            "role_arm",
            "alias_label",
        }
    )

    def is_non_physical_field(self, field_name: str, source_type: str = "l1_srs") -> bool:
        """基于系统坐标白名单与字段字典判定是否为非物理元数据/时间坐标/内部身份列（同时识别 VERIFIED 与 CODE_VERIFIED）。"""
        raw_low = str(field_name or "").strip().lower()
        if not raw_low:
            return False
        if raw_low in self._SYSTEM_COORD_NON_PHYSICAL_LOWER:
            return True
        meta = self.get_field_meta(field_name, source_type)
        if not isinstance(meta, dict):
            return False
        status = str(meta.get("status") or "").upper()
        role = str(meta.get("physical_role") or "").upper()
        notes = str(meta.get("notes") or "")
        if "[NON_PHYSICAL_METADATA" in notes.upper():
            return True
        if status in {"VERIFIED", "CODE_VERIFIED"} and role in {"IDENTITY", "TIME_COORD"}:
            return True
        return False

    def get_field_context(self, field_name: str, source_type: str = "l1_srs") -> dict[str, Any]:
        """提取字段（或继承自 array_families 的数组展开列）的权威语义上下文供报告与受控 LLM 通信推理消费。"""
        meta = self.get_field_meta(field_name, source_type) or {}
        return {
            "field": field_name,
            "status": str(meta.get("status") or "UNMAPPED_FIELD"),
            "zh_name": _clean_zh_name(meta.get("zh_name")),
            "physical_role": str(meta.get("physical_role") or ""),
            "data_level": str(meta.get("data_level") or ""),
            "unit": str(meta.get("unit") or ""),
            "scale": meta.get("scale"),
            "offset": meta.get("offset"),
            "notes": str(meta.get("notes") or ""),
            "code_ref": meta.get("code_ref"),
        }

    def resolve_metric_alias(self, token: str, source_type: str = "l1_srs") -> str | None:
        t = token.strip().lower()
        fields = self.fields_by_source.get(source_type.lower()) or {}
        for fname, meta in fields.items():
            if fname.lower() == t:
                return fname
            for al in (meta or {}).get("aliases") or []:
                if str(al).strip().lower() == t:
                    return fname
        return None

    def extract_metrics_from_text(
        self,
        text: str,
        *,
        source_type: str = "l1_srs",
        available_cols: set[str] | None = None,
    ) -> list[str]:
        """基于权威字段字典（字段名 + aliases + 指标类 zh_name）从自然语言问句中精准识别目标观测指标。

        防护规则：
        1. Python 正则中 \\w 包含中文字符，纯 ASCII 标识/缩写统一使用 (?<![A-Za-z0-9_])...(?![A-Za-z0-9_]) 边界；
        2. 严格屏蔽非观测指标角色（IDENTITY / TIME_COORD / SERVING_STATE 及 bwpId/resourceId/resNum/ueAntBitMap 等分组坐标），
           杜绝如 "这份数据中的所有crnti均为一个用户...taValue变化怎么样" 把 crnti 误当成分析指标。
        """
        if not text:
            return []
        fields = self.fields_by_source.get(source_type.lower()) or {}
        metric_roles = {
            "SIGNAL_POWER",
            "INTERFERENCE_NOISE",
            "SINR",
            "PROPAGATION_DELAY",
            "CHANNEL_DISPERSION",
            "BF_GAIN",
            "THRESHOLD",
            "FEATURE_FLAG",
            "FEATURE_SWITCH",
            "VALIDITY_STATE",
            "LAYER_COUNT",
            "TERMINAL_CAPABILITY",
        }
        non_metric_roles = {"IDENTITY", "TIME_COORD", "SERVING_STATE"}
        allowed_freq_metric_cols = {"freqUserRbNum", "freqUserRbStart"}

        # 收集 (token, field_name, priority) 候选列表：字段原名优先于别名，长词优先于短词
        candidates: list[tuple[str, str, int]] = []
        for fname, meta in fields.items():
            if available_cols is not None and fname not in available_cols:
                continue
            if not isinstance(meta, dict):
                continue
            role = str(meta.get("physical_role") or "").upper()
            if role in non_metric_roles:
                continue
            if role == "FREQ_RESOURCE" and fname not in allowed_freq_metric_cols:
                continue

            is_metric_col = (role in metric_roles) or (fname in allowed_freq_metric_cols)
            if not is_metric_col:
                continue

            # 1) 精确英文列名（如 taValue / usrRsrp / srsUeNiDb / preSinr / freqUserRbNum）
            if len(fname) >= 4:
                candidates.append((fname, fname, 0))

            # 2) 别名与中文核心名
            for al in meta.get("aliases") or []:
                al_s = str(al).strip()
                if al_s:
                    candidates.append((al_s, fname, 1))
            zh = _clean_zh_name(meta.get("zh_name"))
            if zh:
                zh_core = re.split(r"[（(]", zh)[0].strip()
                if len(zh_core) >= 2:
                    candidates.append((zh_core, fname, 2))

        # 补充常见口语别名与数组族工程简称兜底（含 IB-03 bfgain/postSinr 与 L2 537 常用别名）
        extra_aliases: list[tuple[str, str]]
        if source_type.lower() == "l1_srs":
            extra_aliases = [
                ("K因子", "kFactor"),
                ("莱斯K因子", "kFactor"),
                ("多普勒等级", "userDopplerLevel"),
                ("提前量", "taValue"),
                ("bfgain", "instBfSinrGain[0]"),
                ("bfGain", "instBfSinrGain[0]"),
                ("bf增益", "instBfSinrGain[0]"),
                ("赋形增益", "instBfSinrGain[0]"),
                ("波束赋形增益", "instBfSinrGain[0]"),
                ("instBfSinrGain", "instBfSinrGain[0]"),
                ("postSinr", "postSinrPerUe[0]"),
                ("post_sinr", "postSinrPerUe[0]"),
                ("滤波后SINR", "postSinrPerUe[0]"),
                ("后验SINR", "postSinrPerUe[0]"),
                ("合并后SINR", "postSinrPerUe[0]"),
                ("postSinrPerUe", "postSinrPerUe[0]"),
                ("freqAntNi", "freqAntNi[0]"),
                ("srsLocCellNiPerSeg", "srsLocCellNiPerSeg[0]"),
                ("cheReliaRho", "cheReliaRho[0]"),
                ("portFreqRsrpUser", "portFreqRsrpUser[0]"),
            ]
        elif source_type.lower() == "l2_537":
            extra_aliases = [
                ("调度rank", "schRank"),
                ("调度Rank", "schRank"),
                ("调度流数", "schRank"),
                ("误码率", "bler"),
                ("误码", "bler"),
                ("BLER", "bler"),
                ("错包", "harqNackFlag"),
                ("NACK", "harqNackFlag"),
            ]
        else:
            extra_aliases = []

        array_fams = self.arrays_by_source.get(source_type.lower()) or {}

        def _resolve_target_col(raw_col: str) -> str | None:
            if available_cols is None:
                base = raw_col.split("[", 1)[0]
                if raw_col in fields or base in array_fams or base in fields:
                    return raw_col
                return None
            if raw_col in available_cols:
                return raw_col
            base = raw_col.split("[", 1)[0]
            if base in available_cols:
                return base
            if f"{base}[0]" in available_cols:
                return f"{base}[0]"
            for col_c in sorted(available_cols):
                if col_c.startswith(f"{base}["):
                    return col_c
            # 兼容 L2 537 列名变体（如 schRank vs schedRank，bler vs dlBler/tb0Bler，harqNackFlag vs tb0AckNack）
            alt_map = {
                "schRank": ("schedRank", "suRank"),
                "bler": ("dlBler", "tb0Bler", "ulBler", "harqNackFlag", "tb0AckNack"),
                "harqNackFlag": ("tb0AckNack", "bler"),
                "instBfSinrGain[0]": ("instBfSinrGain", "bfgain", "bfGain"),
                "postSinrPerUe[0]": ("postSinrPerUe", "postSinr", "postSinrPerUe[0]"),
            }
            for alt in alt_map.get(raw_col, ()):
                if alt in available_cols:
                    return alt
            return None

        for al_s, fname in extra_aliases:
            resolved = _resolve_target_col(fname)
            if resolved:
                candidates.append((al_s, resolved, 1))

        # 若文本显式写出带下标数组列（如 instBfSinrGain[1]、postSinrPerUe[0]），直接优先匹配
        for m_arr in re.finditer(r"(?<![A-Za-z0-9_])([A-Za-z][A-Za-z0-9_]{2,}\[\d+\])", text):
            arr_tok = m_arr.group(1)
            base_n = arr_tok.split("[", 1)[0]
            if base_n in array_fams or (available_cols is not None and arr_tok in available_cols):
                if available_cols is None or arr_tok in available_cols:
                    candidates.append((arr_tok, arr_tok, 0))

        # 按 (优先级升序, 词长降序) 排序，避免短词抢占长词区间
        candidates.sort(key=lambda x: (x[2], -len(x[0])))

        hits: dict[str, tuple[int, int, int]] = {}
        occupied_spans: list[tuple[int, int]] = []

        for tok, fname, prio in candidates:
            is_ascii = all(ord(ch) < 128 for ch in tok)
            if is_ascii:
                pat = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(tok)}(?![A-Za-z0-9_])", re.IGNORECASE)
            else:
                pat = re.compile(re.escape(tok), re.IGNORECASE)
            for m in pat.finditer(text):
                s, e = m.span()
                if any(not (e <= os or s >= oe) for os, oe in occupied_spans):
                    continue
                occupied_spans.append((s, e))
                prev = hits.get(fname)
                cand_rank = (s, prio, -len(tok))
                if prev is None or cand_rank < prev:
                    hits[fname] = cand_rank
                break

        return [fname for fname, _ in sorted(hits.items(), key=lambda kv: kv[1])]

    def extract_metrics_for_datasets(
        self,
        text: str,
        datasets: list[Any] | None = None,
        *,
        available_cols: set[str] | None = None,
    ) -> list[str]:
        """按已挂载数据集的真实数据源类型提取目标指标（自动兼容纯 L1 SRS、纯 L2 537 与 L1+L2 混合会话）。"""
        if not text:
            return []
        has_l1 = False
        has_l2 = False
        for ds in datasets or []:
            sts = [str(s).lower() for s in (getattr(ds, "source_types", None) or [])]
            if "l1_srs" in sts:
                has_l1 = True
            if "l2_537" in sts:
                has_l2 = True
        if not has_l1 and not has_l2:
            has_l1 = True

        out: list[str] = []
        if has_l1:
            out.extend(self.extract_metrics_from_text(text, source_type="l1_srs", available_cols=available_cols))
        if has_l2 and (not has_l1 or not out or re.search(r"schRank|schedRank|suRank|bler|误码|NACK|harqNack|tb0AckNack|tb0SchMcs|cw0SuMcs|dlMcs|ulMcs", text, re.IGNORECASE)):
            l2_found = self.extract_metrics_from_text(text, source_type="l2_537", available_cols=available_cols)
            for m in l2_found:
                if m not in out:
                    out.append(m)
        return out

    # ── v7.1 Wave 3: 信号链物理本体查询与四类极性/工程死区统一裁决 ──────────

    def get_signal_chain_ontology(self) -> dict[str, Any]:
        """返回已加载的 signal_chain_ontology.yaml 字典（若未存在返回空字典）。"""
        return self.signal_chain_ontology or {}

    def get_metric_causal_role(self, field_name: str, source_type: str = "l1_srs") -> str:
        """解析字段所属的 6 类信号链因果角色（静态配置开关 / 被动运行标志 / 信道信号底噪 / 前级诊断 / 赋形增益 / L2调度）。"""
        raw = str(field_name or "").strip()
        if not raw:
            return "UNKNOWN"
        base = re.sub(r"\[\d+\]$", "", raw)
        base_no_dup = re.sub(r"^tlv\d+_dup\d+_", "", base, flags=re.IGNORECASE)
        ont = self.signal_chain_ontology or {}
        causal_roles = ont.get("causal_roles") or {}

        # 1. 优先查字段字典的 physical_role 绑定
        meta = self.get_field_meta(raw, source_type)
        if meta is None and source_type != "l2_537":
            meta = self.get_field_meta(raw, "l2_537")
        phys_role = str((meta or {}).get("physical_role") or "").strip().upper()
        if phys_role:
            for crole, cmeta in causal_roles.items():
                if not isinstance(cmeta, dict):
                    continue
                bound = [str(r).upper() for r in (cmeta.get("bound_physical_roles") or [])]
                if phys_role in bound:
                    # 细化：DIAGNOSTIC_ARRAY 中的前级 Dagc/Agc 归 FRONT_END_DIAGNOSTIC
                    return str(crole)

        # 2. 次优按 col_hints 精确或前缀匹配（兼容 L2 537 及未入字典列）
        cand_lowers = {raw.lower(), base.lower(), base_no_dup.lower()}
        for crole, cmeta in causal_roles.items():
            if not isinstance(cmeta, dict):
                continue
            hints = [str(h).lower() for h in (cmeta.get("col_hints") or [])]
            for h in hints:
                if h in cand_lowers or any(c.startswith(h) for c in cand_lowers if len(h) >= 4):
                    return str(crole)

        if source_type.lower() == "l2_537":
            return "L2_LINK_ADAPTATION_SCHED"
        return "CHANNEL_SIGNAL_AND_NI"

    def get_metric_polarity_and_deadband(
        self,
        field_name: str,
        source_type: str = "l1_srs",
        mode: str = "changepoint",
    ) -> dict[str, Any]:
        """返回字段的四类极性、对应场景最小工程死区与 Cliff's delta 阈值。"""
        raw = str(field_name or "").strip()
        base = re.sub(r"\[\d+\]$", "", raw)
        base_no_dup = re.sub(r"^tlv\d+_dup\d+_", "", base, flags=re.IGNORECASE)
        ont = self.signal_chain_ontology or {}
        pol_sec = ont.get("polarity_and_deadbands") or {}
        overrides = pol_sec.get("metric_overrides") or {}
        role_defs = pol_sec.get("role_defaults") or {}

        cfg: dict[str, Any] | None = None
        for key in (raw, base, base_no_dup):
            if key in overrides and isinstance(overrides[key], dict):
                cfg = dict(overrides[key])
                break
        if cfg is None:
            lower_map = {str(k).lower(): v for k, v in overrides.items() if isinstance(v, dict)}
            for key in (raw.lower(), base.lower(), base_no_dup.lower()):
                if key in lower_map:
                    cfg = dict(lower_map[key])
                    break

        meta = self.get_field_meta(raw, source_type)
        if meta is None and source_type != "l2_537":
            meta = self.get_field_meta(raw, "l2_537")
        phys_role = str((meta or {}).get("physical_role") or "").strip().upper()

        if cfg is None and phys_role and phys_role in role_defs and isinstance(role_defs[phys_role], dict):
            cfg = dict(role_defs[phys_role])

        if cfg is None:
            # 常见命名兜底（如自定义长尾指标或未入字典列）
            low = base_no_dup.lower()
            is_ni_metric = (
                low in ("ni", "nidb", "ni_db", "ni_dbm")
                or "srsueni" in low
                or "ni_db" in low
                or "nidb" in low
                or low.startswith("ni_")
                or "_ni_" in low
                or low.endswith("_ni")
                or bool(re.search(r"(?:^|[a-z0-9_])Ni(?:$|Db|Dbm|[A-Z_])", base_no_dup))
            )
            if (
                "spread" in low
                or "_diff" in low
                or low.endswith("diff")
                or is_ni_metric
                or any(tok in low for tok in ("noise", "interf", "bler", "nack", "delay"))
            ):
                cfg = {
                    "better_direction": "LOWER_IS_BETTER",
                    "ab_deadband": 1.0,
                    "changepoint_deadband": 2.0,
                    "min_cliffs_delta": 0.33,
                    "unit": str((meta or {}).get("unit") or ""),
                }
            elif any(tok in low for tok in ("rsrp", "sinr", "bfgain", "gain", "mcs", "se_", "throughput", "rho", "kfactor")):
                cfg = {
                    "better_direction": "HIGHER_IS_BETTER",
                    "ab_deadband": 1.0,
                    "changepoint_deadband": 2.0,
                    "min_cliffs_delta": 0.33,
                    "unit": str((meta or {}).get("unit") or ""),
                }
            elif any(tok in low for tok in ("freqoffset", "timingerr", "phaseerr")):
                cfg = {
                    "better_direction": "CLOSER_TO_ZERO_IS_BETTER",
                    "ab_deadband": 1.0,
                    "changepoint_deadband": 2.0,
                    "min_cliffs_delta": 0.33,
                    "unit": str((meta or {}).get("unit") or ""),
                }
            else:
                cfg = {
                    "better_direction": "NEUTRAL_STATE",
                    "ab_deadband": 0.05,
                    "changepoint_deadband": 0.10,
                    "min_cliffs_delta": 0.33,
                    "unit": str((meta or {}).get("unit") or ""),
                }

        mode_key = "ab_deadband" if str(mode).lower() in ("ab", "ab_compare", "ab_test") else "changepoint_deadband"
        deadband = float(cfg.get(mode_key, cfg.get("changepoint_deadband", 0.0)) or 0.0)
        dimensionless_tokens = {"raw", "flag", "id", "enum", "index", "code", "bitmap", "none"}
        raw_meta_unit = str((meta or {}).get("unit") or "").strip()
        if raw_meta_unit:
            resolved_unit = "" if raw_meta_unit.lower() in dimensionless_tokens else raw_meta_unit
        else:
            cfg_unit = str(cfg.get("unit") or "").strip()
            resolved_unit = "" if cfg_unit.lower() in dimensionless_tokens else cfg_unit
        return {
            "better_direction": str(cfg.get("better_direction") or "NEUTRAL_STATE"),
            "deadband": deadband,
            "ab_deadband": float(cfg.get("ab_deadband", deadband) or 0.0),
            "changepoint_deadband": float(cfg.get("changepoint_deadband", deadband) or 0.0),
            "relative_deadband": bool(cfg.get("relative_deadband", False)),
            "min_cliffs_delta": float(cfg.get("min_cliffs_delta", 0.33) or 0.0),
            "unit": resolved_unit,
            "physical_role": phys_role or "UNKNOWN",
            "causal_role": self.get_metric_causal_role(raw, source_type),
        }

    def evaluate_metric_shift(
        self,
        field_name: str,
        val_before: float,
        val_after: float,
        *,
        cliffs_delta: float | None = None,
        source_type: str = "l1_srs",
        mode: str = "changepoint",
    ) -> dict[str, Any]:
        """按 signal_chain_ontology.yaml 四类极性与工程死区裁决变化语义（IMPROVED / DEGRADED / NEGLIGIBLE_DRIFT / NEUTRAL_STATE_SHIFT）。"""
        pol = self.get_metric_polarity_and_deadband(field_name, source_type=source_type, mode=mode)
        bd = pol["better_direction"]
        deadband = float(pol["deadband"])
        rel_db = bool(pol["relative_deadband"])
        min_cd = float(pol["min_cliffs_delta"])

        vb = float(val_before)
        va = float(val_after)
        delta = va - vb
        abs_delta = abs(delta)

        if rel_db:
            denom = max(abs(vb), 1e-9)
            eff_mag = abs_delta / denom
        else:
            eff_mag = abs_delta

        if bd == "CLOSER_TO_ZERO_IS_BETTER":
            shift_from_zero = abs(va) - abs(vb)
            mag_for_db = abs(shift_from_zero) / max(abs(vb), 1e-9) if rel_db else abs(shift_from_zero)
            below_db = mag_for_db < deadband or abs(shift_from_zero) <= 1e-12
            below_cd = cliffs_delta is not None and min_cd > 0 and abs(float(cliffs_delta)) < min_cd
            if below_db or below_cd:
                verdict = "NEGLIGIBLE_DRIFT"
            elif shift_from_zero < 0:
                verdict = "IMPROVED"
            else:
                verdict = "DEGRADED"
        elif bd == "NEUTRAL_STATE":
            below_db = (deadband > 0 and eff_mag < deadband) or abs_delta <= 1e-12
            below_cd = cliffs_delta is not None and min_cd > 0 and abs(float(cliffs_delta)) < min_cd
            if below_db or below_cd:
                verdict = "NEGLIGIBLE_DRIFT"
            else:
                verdict = "NEUTRAL_STATE_SHIFT"
        elif bd == "HIGHER_IS_BETTER":
            below_db = eff_mag < deadband or abs_delta <= 1e-12
            below_cd = cliffs_delta is not None and min_cd > 0 and abs(float(cliffs_delta)) < min_cd
            if below_db or below_cd:
                verdict = "NEGLIGIBLE_DRIFT"
            elif delta > 0:
                verdict = "IMPROVED"
            else:
                verdict = "DEGRADED"
        elif bd == "LOWER_IS_BETTER":
            below_db = eff_mag < deadband or abs_delta <= 1e-12
            below_cd = cliffs_delta is not None and min_cd > 0 and abs(float(cliffs_delta)) < min_cd
            if below_db or below_cd:
                verdict = "NEGLIGIBLE_DRIFT"
            elif delta < 0:
                verdict = "IMPROVED"
            else:
                verdict = "DEGRADED"
        else:
            verdict = "NEGLIGIBLE_DRIFT" if abs_delta <= 1e-12 else "NEUTRAL_STATE_SHIFT"

        return {
            "field": field_name,
            "val_before": round(vb, 6),
            "val_after": round(va, 6),
            "delta": round(delta, 6),
            "abs_delta": round(abs_delta, 6),
            "verdict": verdict,
            "better_direction": bd,
            "deadband": deadband,
            "relative_deadband": rel_db,
            "cliffs_delta": round(float(cliffs_delta), 4) if cliffs_delta is not None else None,
            "min_cliffs_delta": min_cd,
            "causal_role": pol["causal_role"],
            "physical_role": pol["physical_role"],
            "unit": pol["unit"],
        }

    def get_semantic_card(self, field_name: str, source_type: str = "l1_srs") -> dict[str, Any]:
        """提取字段的中文语义卡，供 causal_probes 伴随跳变回执直出（CAT-04）。"""
        meta = self.get_field_meta(field_name, source_type)
        if meta is None and source_type != "l2_537":
            meta = self.get_field_meta(field_name, "l2_537")
        meta = meta or {}
        zh = _clean_zh_name(meta.get("zh_name"))
        role_str = str(meta.get("physical_role") or "UNKNOWN")
        return {
            "field": field_name,
            "zh_name": zh or field_name,
            "physical_role": role_str,
            "causal_role": self.get_metric_causal_role(field_name, source_type),
            "data_level": str(meta.get("data_level") or "unknown"),
            "unit": str(meta.get("unit") or ""),
            "status": str(meta.get("status") or "UNMAPPED_FIELD"),
            "code_ref": str(meta.get("code_ref") or ""),
            "is_validity_state": role_str.upper() == "VALIDITY_STATE",
            "notes": str(meta.get("notes") or "")[:240],
        }

    def get_validity_state_fields(self, source_type: str = "l1_srs") -> list[str]:
        """返回字段字典中 physical_role == VALIDITY_STATE 的前置有效性/DTX 门控列名列表（OPT-17）。"""
        fields = self.fields_by_source.get(source_type.lower()) or {}
        out: list[str] = []
        for fname, meta in fields.items():
            if isinstance(meta, dict) and str(meta.get("physical_role") or "").strip().upper() == "VALIDITY_STATE":
                out.append(str(fname))
        return out

