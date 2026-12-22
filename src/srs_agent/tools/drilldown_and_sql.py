"""原子工具 5：drilldown_and_sql（毫秒级单点/区间回查 + 纵深锁死列裁剪只读 SQL 沙箱）。"""

from __future__ import annotations

import difflib
import inspect
import json
import re
import threading
import time
from typing import Any, Iterable

import duckdb

from ..data.duckdb_session import open_session_duckdb
from ..data.header_norm import build_clean_array_sql_expr, sql_ident
from ..safe_sql import (
    ALLOWED_VIEWS as _SAFE_SQL_ALLOWED_VIEWS,
    UnsafeSqlError,
    analyze_and_validate_readonly_sql,
    extract_count_star_aliases_from_ast,
    extract_direct_cohort_where_from_ast,
    run_sandboxed_sql,
)

try:
    from ..safe_sql import SafeSqlUwTimeError  # type: ignore[attr-defined]
except ImportError:
    class SafeSqlUwTimeError(UnsafeSqlError):  # type: ignore[no-redef]
        """Fallback sentinel class when safe_sql has not exported SafeSqlUwTimeError yet."""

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

_UWTIME_GUARD_GUIDANCE: str = (
    "视图已预置后台连续数值轴 ts_epoch_ms、相对秒 ts_rel_sec 与原生整秒墙钟列 wall_time_hms ('HH:MM:SS')，"
    "请直接使用它们排序或过滤，无需将无日期的 uwTime 转为 TIMESTAMP。"
)

_SQL_TOOL_ALLOWED_VIEWS: frozenset[str] = _SAFE_SQL_ALLOWED_VIEWS | frozenset(
    {
        "v_focus_cohort",
        "v_focus_segment_window",
    }
)

_DERIVED_VIEW_NAMES: frozenset[str] = frozenset(
    {
        "v_segment_window",
        "v_focus_cohort",
        "v_focus_segment_window",
        "v_l1_ue_sounding_round",
        "v_l1_srs_resource",
        "v_l1_timefreq_ni",
        "v_l2_537_tti",
    }
)

_DERIVED_VIRTUAL_COLS_LOWER: frozenset[str] = frozenset(
    {
        "ts_epoch_ms",
        "ts_rel_sec",
        "wall_time_hms",
        "radio_time_label",
        "bfgain_stream_spread_db",
        "bfgain_min_stream_val",
        "tb_total_bytes",
        "se_byte_per_rb",
        "bler_pct",
        "usrrsrp_round_dbm",
        "usrrsrp_res_max_dbm",
        "usrrsrp_res_min_dbm",
        "usrrsrp_res_spread_db",
        "active_resource_cnt",
        "srsuenidb_round_dbm",
        "srsuenidb_res_spread_db",
        "presinr_round_p50",
        "presinr_res_min",
    }
)

_WIDE_VIEW_COL_THRESHOLD: int = 64
_WIDE_VIEW_STAR_MAX_LIMIT: int = 50
_AUTO_CLAIM_MAX_ROWS: int = 12
_TRUNCATION_HINT_THRESHOLD: int = 15


def is_uwtime_guard_error(exc: BaseException) -> bool:
    """Safely detect SafeSqlUwTimeError even across deferred or reloaded safe_sql definitions."""
    if isinstance(exc, SafeSqlUwTimeError):
        return True
    for cls in type(exc).__mro__:
        if cls.__name__ == "SafeSqlUwTimeError":
            return True
    return False


def _open_session_duckdb_compat(db: Any, *, catalog: Any | None = None, **kwargs: Any) -> Any:
    """Pass `catalog=rt.catalog` and `active_cohort_recipe` when `open_session_duckdb` accepts them (backward-safe)."""
    call_kwargs = dict(kwargs)
    try:
        sig = inspect.signature(open_session_duckdb)
        has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        if catalog is not None and ("catalog" in sig.parameters or has_var_kw):
            call_kwargs["catalog"] = catalog
        if "active_cohort_recipe" in call_kwargs and "active_cohort_recipe" not in sig.parameters and not has_var_kw:
            call_kwargs.pop("active_cohort_recipe", None)
    except (TypeError, ValueError):
        if catalog is not None:
            call_kwargs["catalog"] = catalog
    return open_session_duckdb(db, **call_kwargs)

_AUTO_CLAIM_SKIP_COLS_LOWER: frozenset[str] = frozenset(
    {
        "record_id",
        "file_row_id",
        "crnti",
        "tti",
        "dataset_id",
        "file_id",
        "frmnum",
        "subfrmnum",
        "slotid",
        "radio_slot",
        "ambr",
        "resourceid",
        "res_id",
        "bwpid",
        "bwp_id",
        "symidx",
        "sym_idx",
        "uesympos",
        "ue_sym_pos",
        "slot_in_frame",
        "slotinframe",
        "ktcidx",
        "ktc_idx",
        "logiccellid",
        "l2phycellinst",
        "ts_epoch_ms",
        "ts_rel_sec",
        "min_ts",
        "max_ts",
        "ts_min",
        "ts_max",
        "first_ts",
        "last_ts",
        "rel_first",
        "rel_last",
        "min_rel_sec",
        "max_rel_sec",
        "start_ts_epoch_ms",
        "end_ts_epoch_ms",
        "min_ts_epoch_ms",
        "max_ts_epoch_ms",
        "sounding_round_id",
    }
)

_PLACEHOLDER_ZH_NAMES_LOWER: frozenset[str] = frozenset(
    {"tbd", "待补充", "待确认", "未知", "unknown", "n/a", "na", "none", "null", "-", "—"}
)

_PSEUDO_NON_MEASUREMENT_UNITS_LOWER: frozenset[str] = frozenset(
    {"raw", "id", "index", "idx", "flag", "enum", "code", "bitmap", "bool", "boolean", "unknown", "tbd", "none", "null"}
)

_INTERNAL_TIME_COL_RE = re.compile(
    r"(?:^|_)(?:ts_epoch_ms|ts_rel_sec|epoch_ms|rel_sec|rel_first|rel_last|min_ts|max_ts|ts_min|ts_max|first_ts|last_ts)(?:$|_)",
    re.IGNORECASE,
)


def is_internal_time_align_col(col_k: str, val: Any = None) -> bool:
    """识别禁止暴露给报告的内部对齐时间戳（ts_epoch_ms / min_ts / 1.79e+12）与相对秒（ts_rel_sec / rel_first）。"""
    col_low = str(col_k or "").strip().lower()
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        fval = abs(float(val))
        # Unix 毫秒时间戳（2001~2065 年区间 1e12..3e12），无论 SQL 别名是否简写为 e/s/t0 一律拦截
        if 1e12 <= fval <= 3e12:
            return True
        if fval >= 1e11 and any(tok in col_low for tok in ("ts", "time", "epoch", "ms")):
            return True
    if not col_low:
        return False
    if col_low in ("ts", "ts_epoch_ms", "ts_rel_sec", "rel_first", "rel_last"):
        return True
    if _INTERNAL_TIME_COL_RE.search(col_low):
        return True
    return False

_SAMPLE_SIZE_COL_NAMES: frozenset[str] = frozenset(
    {
        "cnt",
        "n",
        "n_rows",
        "n_samples",
        "n_records",
        "row_cnt",
        "row_count",
        "rows_cnt",
        "rows_count",
        "sample_cnt",
        "sample_count",
        "samples_cnt",
        "sample_size",
        "total_rows",
        "total_cnt",
        "total_count",
        "total_samples",
        "total_records",
        "rows",
        "count",
        "records",
        "record_cnt",
        "record_count",
        "num_records",
        "num_rows",
        "num_samples",
        "record_num",
        "sample_num",
        "row_num",
        "total",
        "count_star()",
    }
)

_PHYSICAL_CARDINALITY_COL_RE = re.compile(
    r"^(?:"
    r"n_(?:ue|ues|crnti|crntis|cell|cells|rb|rbs|prb|prbs|res|resource|resources|"
    r"stream|streams|layer|layers|ant|ants|port|ports|bwp|bwps|sym|syms|slot|slots|"
    r"frame|frames|switch|switches|flip|flips|jump|jumps)|"
    r".*(?:^|_)(?:active_resource|resource|res|ue|crnti|cell|switch|flip|rb|prb|"
    r"stream|layer|ant|port|sym|slot|bwp|frame|jump|err|error|anomaly|off|on)s?_(?:cnt|count)"
    r")$",
    re.IGNORECASE,
)

_RATIO_COL_RE = re.compile(r"(pct|percent|ratio|rate|share)", re.IGNORECASE)
_MEM_LIMIT_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(mb|mib|gb|gib|kb|kib)\s*$", re.IGNORECASE)
_BINDER_COL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r'Referenced column "([^"]+)" not found', re.IGNORECASE),
    re.compile(r'does not have a column named "([^"]+)"', re.IGNORECASE),
    re.compile(r'Column "([^"]+)" not found', re.IGNORECASE),
)

_ENTITY_BUCKET_COL_MAP: dict[str, tuple[str, ...]] = {
    "crnti": ("crnti", "ue_crnti", "user_crnti"),
    "cell_key": ("cell_key", "logiccellid", "cellid", "cell_id", "l2phycellinst"),
    "ambr": ("ambr",),
    "resourceId": ("resourceid", "res_id"),
    "bwpId": ("bwpid", "bwp_id", "bwp"),
    "symIdx": ("symidx", "sym_idx", "uesympos"),
    "ktcIdx": ("ktcidx", "ktc_idx", "ktctype", "combidx"),
    "wall_time_hms": ("wall_time_hms", "uwtime", "wall_time", "start_time", "end_time", "switch_time", "jump_time"),
    "frmNum": ("frmnum", "sfn", "frame_num"),
    "slot_in_frame": ("slot_in_frame",),
    "radio_slot": ("radio_slot", "slotid", "slotidx", "slot", "subfrmnum"),
    "tti": ("tti", "uwtticnt1"),
    "file_row_id": ("file_row_id", "record_id", "row_id"),
}

_HMS_EXTRACT_RE = re.compile(r"\b(\d{1,2}:\d{2}:\d{2})\b")

_SQL_STAT_PREFIX_ZH: tuple[tuple[str, str], ...] = (
    ("rf_dbm_mean_", "线性功率均值"),
    ("linear_mean_", "线性功率均值"),
    ("avg_", "均值"),
    ("mean_", "均值"),
    ("p50_", "中位数(P50)"),
    ("median_", "中位数(P50)"),
    ("p95_", "P95分位"),
    ("p90_", "P90分位"),
    ("p10_", "P10分位"),
    ("max_", "最大值"),
    ("min_", "最小值"),
    ("std_", "标准差"),
    ("stddev_", "标准差"),
    ("iqr_", "四分位距"),
    ("delta_", "变化量"),
    ("diff_", "差值"),
    ("sum_", "总和"),
    ("cnt_", "计数"),
    ("count_", "计数"),
)

_SQL_STAT_SUFFIX_ZH: tuple[tuple[str, str], ...] = (
    ("_round_dbm", "轮发线性均值"),
    ("_res_spread_db", "跨资源极差"),
    ("_res_max_dbm", "跨资源最大值"),
    ("_res_min_dbm", "跨资源最小值"),
    ("_round_p50", "轮发中位数"),
    ("_res_min", "跨资源最小值"),
    ("_stream_spread_db", "跨流极差"),
    ("_min_stream_val", "最弱流值"),
    ("_mean", "均值"),
    ("_avg", "均值"),
    ("_p50", "中位数(P50)"),
    ("_median", "中位数(P50)"),
    ("_p95", "P95分位"),
    ("_p90", "P90分位"),
    ("_max", "最大值"),
    ("_min", "最小值"),
    ("_std", "标准差"),
    ("_iqr", "四分位距"),
    ("_delta", "变化量"),
    ("_diff", "差值"),
    ("_pct", "占比(%)"),
    ("_ratio", "比例"),
    ("_rate", "比率"),
    ("_cnt", "样本数"),
    ("_count", "样本数"),
)

_COMMON_METRIC_ZH_FALLBACK: dict[str, str] = {
    "usrrsrp": "用户接收功率(usrRsrp)",
    "rsrp": "用户接收功率(RSRP)",
    "srsuenidb": "底噪干扰(srsUeNiDb)",
    "ni": "底噪干扰(NI)",
    "presinr": "预估SINR(preSinr)",
    "sinr": "信噪比(SINR)",
    "tavalue": "时间提前量(taValue)",
    "ta": "时间提前量(TA)",
    "ta_cmd": "TA调整命令",
    "instbfsinrgain": "瞬时赋形增益(instBfSinrGain)",
    "bfgain": "瞬时赋形增益(bfGain)",
    "postsinrperue": "后处理SINR(postSinrPerUe)",
    "chereliarho": "信道可靠性(cheReliaRho)",
    "portfreqrsrpuser": "分端口RSRP(portFreqRsrpUser)",
    "codeusrspfflag": "SPF生效标志(codeUsrSpfFlag)",
    "srsspfswitch": "SPF开关(srsSpfSwitch)",
    "kfactor": "莱斯K因子(kFactor)",
    "srsmaxtmdelay": "最大多径时延(srsMaxTmDelay)",
    "bler": "误块率(BLER)",
    "bler_pct": "误块率(BLER)",
    "dlmcs": "下行MCS(dlMcs)",
    "dl_mcs": "下行MCS",
    "ulmcs": "上行MCS(ulMcs)",
    "ul_mcs": "上行MCS",
    "tb0schmcs": "调度MCS(tb0SchMcs)",
    "cw0sumcs": "推荐MCS(cw0SuMcs)",
    "schrank": "调度流数(schRank)",
    "schedrank": "调度流数(schedRank)",
    "surank": "推荐流数(suRank)",
    "su_rank": "推荐流数",
    "allocrbnum": "调度RB数(allocRbNum)",
    "alloc_rb": "调度RB数",
    "tb_total_bytes": "传输块总字节",
    "tb_bytes": "传输块字节数",
    "se_byte_per_rb": "单RB频谱效率",
    "se": "频谱效率",
    "throughput": "吞吐量",
    "n_ue": "用户数",
    "n_slot": "时隙样本数",
    "n_nack": "HARQ NACK次数",
    "n_sch_err_code": "调度错误计数",
    "n_cells": "涉及小区数",
    "n_rounds": "轮发次数",
    "cnt": "命中记录数(cnt)",
    "n": "样本量(n)",
    "n_rows": "样本行数",
    "row_cnt": "样本行数",
    "flips": "翻转次数",
    "switch_flips": "开关翻转次数",
}


def _extract_canonical_source_col(col_k: str) -> str:
    """从 SQL 输出列名还原底层物理列主干（例如 avg_srsMaxTmDelay -> srsMaxTmDelay）。"""
    s = str(col_k or "").strip()
    s_low = s.lower()
    for pref, _ in _SQL_STAT_PREFIX_ZH:
        if s_low.startswith(pref) and len(s) > len(pref):
            s = s[len(pref) :]
            s_low = s.lower()
            break
    for sfx, _ in _SQL_STAT_SUFFIX_ZH:
        if s_low.endswith(sfx) and len(s) > len(sfx):
            s = s[: -len(sfx)]
            break
    return s.strip("_") or str(col_k or "").strip()


def _infer_sql_column_unit(col_k: str, val: Any, *, catalog: Any | None = None) -> str:
    """根据列名、量值与权威字典推断统计列的物理量纲（支持 dBm / dB / % / ratio / 条，严禁输出伪单位 id/raw）。"""
    from ..data.metrics import is_linear_power_field

    col_s = str(col_k or "").strip()
    col_low = col_s.lower()
    fval = float(val) if isinstance(val, (int, float)) and not isinstance(val, bool) else 0.0

    if col_low.endswith("_pp") or "delta_pp" in col_low:
        return "pp"
    if "pct" in col_low or "percent" in col_low:
        return "ratio" if (isinstance(val, float) and 0.0 < abs(fval) <= 1.0) else "%"
    if (
        "bitrate" not in col_low
        and "datarate" not in col_low
        and (
            col_low.endswith(("_ratio", "_rate", "_share"))
            or re.search(r"(?:^|_)(?:ratio|rate|share)(?:$|_)", col_low)
        )
    ):
        return "%" if abs(fval) > 1.0 else "ratio"
    if col_low.endswith("_cnt") or col_low.endswith("_count") or col_low in _SAMPLE_SIZE_COL_NAMES:
        return "条"
    if col_low.endswith(("_spread_db", "_diff_db", "_delta_db", "_gap_db", "_range_db", "_iqr_db", "_std_db", "_db")):
        return "dB"
    if col_low.endswith("_dbm"):
        return "dBm"
    if "byte_per_rb" in col_low or col_low.startswith("se_") or col_low == "se":
        return "Byte/RB"
    if "mbps" in col_low:
        return "Mbps"

    canon = _extract_canonical_source_col(col_s)
    if catalog is not None:
        _, unit_c, _ = _lookup_column_catalog_meta(col_s, catalog)
        if not unit_c and canon != col_s:
            _, unit_c, _ = _lookup_column_catalog_meta(canon, catalog)
        if unit_c:
            u_norm = unit_c.strip()
            if u_norm.lower() == "dbm" and any(tok in col_low for tok in ("delta", "diff", "spread", "gap", "std", "iqr")):
                return "dB"
            if u_norm.lower() == "ratio" and abs(fval) > 1.0:
                return "%"
            if u_norm.lower() not in _PSEUDO_NON_MEASUREMENT_UNITS_LOWER:
                return u_norm

    if is_linear_power_field(col_s) or (
        canon != col_s
        and is_linear_power_field(canon)
        and not any(tok in col_low for tok in ("delta", "diff", "spread", "gap", "std", "iqr", "cnt", "count", "pct", "ratio"))
    ):
        return "dBm"
    if any(tok in col_low for tok in ("sinr", "bfgain", "instbfsinrgain", "rsrq")):
        return "dB"
    return ""


_TIME_WINDOW_COL_NAMES: tuple[str, ...] = (
    "period",
    "window",
    "time_window",
    "phase",
    "stage",
    "segment",
    "time_seg",
    "half",
    "win",
)


def _extract_time_window_val(row: dict[str, Any]) -> str | None:
    """提取行内显式时间窗/阶段列名对应的标签（如 period='after' / window='正常窗'）。"""
    for tw_k in _TIME_WINDOW_COL_NAMES:
        for rk, rv in row.items():
            if str(rk).lower() == tw_k and rv is not None and str(rv).strip():
                return str(rv).strip()
    return None


def _extract_chinese_group_tag(row: dict[str, Any]) -> str:
    """从 SQL 分组行中提取规范中文分组前缀（如 [101_1小区] / [AMBR=1000] / [after · 资源2]）。"""
    parts: list[str] = []
    tw_val = _extract_time_window_val(row)
    has_tw = bool(tw_val)
    if tw_val:
        parts.append(tw_val)
    max_parts = 3 if has_tw else 2
    row_ci = {str(rk).lower(): rv for rk, rv in row.items()}
    for gk, prefix in (
        ("role_arm", ""),
        ("cell_key", "小区"),
        ("logicCellId", "小区"),
        ("ambr", "AMBR="),
        ("crnti", "CRNTI="),
        ("resourceId", "资源"),
        ("bwpId", "BWP "),
        ("rank_group", ""),
        ("group_label", ""),
        ("bucket", ""),
        ("grp", ""),
        ("regime", ""),
    ):
        rv = row.get(gk) if gk in row else row_ci.get(gk.lower())
        if rv is not None and str(rv).strip():
            v = str(rv).strip()
            if gk in ("cell_key", "logicCellId"):
                parts.append(f"{v}小区")
            elif prefix:
                parts.append(f"{prefix}{v}")
            else:
                parts.append(v)
            if len(parts) >= max_parts:
                break
    return f"[{' · '.join(parts)}] " if parts else ""


def format_chinese_sql_claim_label(
    col_k: str,
    *,
    grp_lbl: str = "",
    catalog: Any | None = None,
) -> str:
    """合成纯中文指标展示标签（物理禁止拼接英文 SQL purpose）。"""
    raw_col = str(col_k or "").strip()
    col_low = raw_col.lower()
    if col_low in _COMMON_METRIC_ZH_FALLBACK:
        return f"{grp_lbl}{_COMMON_METRIC_ZH_FALLBACK[col_low]}".strip()

    stat_zh = ""
    core = raw_col
    core_low = col_low
    for pref, zh in _SQL_STAT_PREFIX_ZH:
        if core_low.startswith(pref) and len(core) > len(pref):
            stat_zh = zh
            core = core[len(pref) :]
            core_low = core.lower()
            break
    for sfx, zh in _SQL_STAT_SUFFIX_ZH:
        if core_low.endswith(sfx) and len(core) > len(sfx):
            stat_zh = f"{zh}" if not stat_zh else f"{stat_zh}·{zh}"
            core = core[: -len(sfx)]
            core_low = core.lower()
            break

    zh_name = ""
    if catalog is not None:
        zh_c, _, _ = _lookup_column_catalog_meta(raw_col, catalog)
        if not zh_c and core != raw_col:
            zh_c, _, _ = _lookup_column_catalog_meta(core, catalog)
        if zh_c:
            zh_name = zh_c

    if not zh_name:
        base_core = re.sub(r"\[\d+\]$", "", core_low)
        if core_low in _COMMON_METRIC_ZH_FALLBACK:
            zh_name = _COMMON_METRIC_ZH_FALLBACK[core_low]
        elif base_core in _COMMON_METRIC_ZH_FALLBACK:
            idx_m = re.search(r"(\[\d+\])$", core)
            zh_name = f"{_COMMON_METRIC_ZH_FALLBACK[base_core]}{idx_m.group(1) if idx_m else ''}"
        else:
            zh_name = core or raw_col

    if stat_zh and stat_zh not in zh_name:
        return f"{grp_lbl}{zh_name} {stat_zh}".strip()
    return f"{grp_lbl}{zh_name}".strip()


def extract_queried_entity_whitelist(
    rows: list[dict[str, Any]],
    *,
    max_per_bucket: int = 500,
) -> dict[str, list[Any]]:
    """按实体类型分桶提取本次 SQL 返回结果集中真实出现的标识与坐标值（Verifier 3.0 Pass 2）。"""
    buckets: dict[str, list[Any]] = {}
    seen: dict[str, set[str]] = {}
    if not rows:
        return buckets

    col_to_bucket: dict[str, str] = {}
    for bname, aliases in _ENTITY_BUCKET_COL_MAP.items():
        for al in aliases:
            col_to_bucket[al.lower()] = bname

    for r in rows[:500]:
        if not isinstance(r, dict):
            continue
        for ck, raw_v in r.items():
            if raw_v is None or isinstance(raw_v, bool):
                continue
            bname = col_to_bucket.get(str(ck).lower())
            if not bname:
                # 兼容别名列如 start_wall_time / jump_sfn / top_crnti / uesympos / slot_in_frame
                ck_low = str(ck).lower()
                if "crnti" in ck_low:
                    bname = "crnti"
                elif "wall_time" in ck_low or "uwtime" in ck_low or ck_low.endswith("_hms"):
                    bname = "wall_time_hms"
                elif "frmnum" in ck_low or "sfn" in ck_low:
                    bname = "frmNum"
                elif "resourceid" in ck_low:
                    bname = "resourceId"
                elif "cell_key" in ck_low or "logiccellid" in ck_low:
                    bname = "cell_key"
                elif "uesympos" in ck_low or "symidx" in ck_low:
                    bname = "symIdx"
                elif "slot_in_frame" in ck_low:
                    bname = "slot_in_frame"
                else:
                    continue

            cur = buckets.setdefault(bname, [])
            b_seen = seen.setdefault(bname, set())
            if len(cur) >= max_per_bucket:
                continue

            if bname == "wall_time_hms":
                s_raw = str(raw_v).strip()
                mh = _HMS_EXTRACT_RE.search(s_raw)
                val_norm: Any = mh.group(1) if mh else s_raw
            elif isinstance(raw_v, float) and raw_v.is_integer():
                val_norm = int(raw_v)
            else:
                val_norm = str(raw_v).strip() if isinstance(raw_v, str) else raw_v

            sv = str(val_norm).strip()
            if not sv:
                continue
            if sv not in b_seen:
                b_seen.add(sv)
                cur.append(val_norm)
            # slot_in_frame 保持独立低基数桶（供 Pass 2f-ii 统计 "2 个时隙"），同时镜像写入 radio_slot 供 Pass 2f 放行
            if bname == "slot_in_frame":
                rs_cur = buckets.setdefault("radio_slot", [])
                rs_seen = seen.setdefault("radio_slot", set())
                if sv not in rs_seen and len(rs_cur) < max_per_bucket:
                    rs_seen.add(sv)
                    rs_cur.append(val_norm)
            # cell_key 形如 "1_101" / "101_1" 时同时登记底层小区编号，便于放行前置实体名 "101小区"
            if bname == "cell_key" and "_" in sv:
                for part in sv.split("_"):
                    if part.isdigit() and part not in b_seen and len(cur) < max_per_bucket:
                        b_seen.add(part)
                        cur.append(part)
    return buckets


_BEFORE_LABEL_RE = re.compile(
    r"(?:^|[\s_\-\[（(·])"
    r"(?:before|pre|w_ref|ref|baseline|arm\s*a|a组|a臂|"
    r"正常窗|正常基线窗|基线窗|正常|基线|"
    r"劣化前|异常前|突变前|变点前|跳变前|t0\s*前|t0\s*之前|前段|前半|前窗|之前|阶段1|第1段)"
    r"(?:$|[\s_\-\]）)·])",
    re.IGNORECASE,
)
_AFTER_LABEL_RE = re.compile(
    r"(?:^|[\s_\-\[（(·])"
    r"(?:after|post|w_anom|anom|anomaly|arm\s*b|b组|b臂|"
    r"异常窗|异常劣化窗|劣化窗|异常|劣化|"
    r"劣化后|异常后|突变后|变点后|跳变后|t0\s*后|t0\s*之后|后段|后半|后窗|之后|阶段2|第2段)"
    r"(?:$|[\s_\-\]）)·])",
    re.IGNORECASE,
)
_ORDER_TIME_COL_HINTS: tuple[str, ...] = (
    "min_ts", "start_ts", "first_ts", "ts_epoch_ms", "min_time", "start_time",
    "first_time", "wall_time_hms", "min_wall_time", "min_sfn", "frmnum", "sfn",
)

_DELTA_PAIR_ENTITY_KEYS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("resourceId", ("resourceid", "res_id")),
    ("cell_key", ("cell_key", "logiccellid", "cellid", "cell_id")),
    ("crnti", ("crnti", "ue_crnti", "user_crnti")),
    ("ambr", ("ambr", "ueambr", "dlambr")),
    ("bwpId", ("bwpid", "bwp_id")),
    ("ueSymPos", ("uesympos", "ue_sym_pos", "symidx", "sym_idx")),
    ("slot_in_frame", ("slot_in_frame", "slotinframe")),
)


def _extract_row_entity_signature(row: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    """提取行内关键实体键签名 (resourceId / cell_key / crnti)，用于时间窗对比时严格限定同实体配对。"""
    sig: list[tuple[str, str]] = []
    row_ci = {str(rk).lower(): rv for rk, rv in row.items()}
    for canon, aliases in _DELTA_PAIR_ENTITY_KEYS:
        for al in aliases:
            if al in row_ci and row_ci[al] is not None and str(row_ci[al]).strip():
                v = row_ci[al]
                sv = str(int(v)) if (isinstance(v, float) and v.is_integer()) else str(v).strip()
                sig.append((canon, sv))
                break
    return tuple(sig)


def _extract_row_order_label(row: dict[str, Any], idx: int) -> str:
    tw = _extract_time_window_val(row)
    if tw:
        return tw
    tag = _extract_chinese_group_tag(row).strip("[] ")
    if tag:
        return tag
    for rk, rv in row.items():
        if str(rk).lower() == "label" and rv is not None and str(rv).strip():
            return str(rv).strip()
    return f"组{idx + 1}"


def _resolve_ordered_pair(
    row_a: dict[str, Any],
    lbl_a: str,
    row_b: dict[str, Any],
    lbl_b: str,
) -> tuple[bool, bool]:
    """返回 (is_ordered, should_swap)：
    - 若两行存在明确时序/对照先后（before->after、Arm A->Arm B、或行内起始时间/SFN 递增），返回 (True, should_swap)；
    - 若两行属于无向平行实体对比（如 101_1 小区 vs 302_2 小区），返回 (False, False)，严禁误用于 Pass 3a 方向反转否决！
    """
    a_is_before = bool(_BEFORE_LABEL_RE.search(lbl_a)) or lbl_a.strip().upper() == "A"
    a_is_after = bool(_AFTER_LABEL_RE.search(lbl_a)) or lbl_a.strip().upper() == "B"
    b_is_before = bool(_BEFORE_LABEL_RE.search(lbl_b)) or lbl_b.strip().upper() == "A"
    b_is_after = bool(_AFTER_LABEL_RE.search(lbl_b)) or lbl_b.strip().upper() == "B"
    if a_is_before and b_is_after and not a_is_after and not b_is_before:
        return True, False
    if a_is_after and b_is_before and not a_is_before and not b_is_after:
        return True, True

    # 兜底检查行内是否存在可比时间/SFN 起始列
    for hint in _ORDER_TIME_COL_HINTS:
        va_t = None
        vb_t = None
        for rk, rv in row_a.items():
            if str(rk).lower() == hint and rv is not None:
                va_t = rv
                break
        for rk, rv in row_b.items():
            if str(rk).lower() == hint and rv is not None:
                vb_t = rv
                break
        if va_t is not None and vb_t is not None and va_t != vb_t:
            try:
                if isinstance(va_t, (int, float)) and isinstance(vb_t, (int, float)):
                    return True, float(va_t) > float(vb_t)
                sa, sb = str(va_t).strip(), str(vb_t).strip()
                if sa and sb and sa != sb:
                    return True, sa > sb
            except Exception:
                pass
    return False, False


def build_small_group_auto_deltas(
    rows: list[dict[str, Any]],
    *,
    catalog: Any | None = None,
    max_group_rows: int = 12,
) -> list[dict[str, Any]]:
    """小分组（2..12 行）同列成对差值自动预注册（Verifier 3.0 Pass 3）：
    严格在同一数值指标列的不同分组行间计算 `b - a` 与 `|b - a|`（严禁跨列相减），
    原列量纲为 `dBm` 时差值量纲自动转为 `dB`，`%` 转为 `pp`；
    自动按 `before->after` / `Arm A->Arm B` / 行内时间戳正向定向，避免 SQL 字典序 `'after' < 'before'` 颠倒极性；
    当结果同时包含实体键（resourceId/cell_key/crnti）与多时间窗标签时，严格仅在同实体行间计算有序差值。
    """
    if not isinstance(rows, list) or not (2 <= len(rows) <= max_group_rows):
        return []
    clean_rows = [r for r in rows if isinstance(r, dict)]
    if len(clean_rows) < 2:
        return []

    entity_cols_lower = {al.lower() for als in _ENTITY_BUCKET_COL_MAP.values() for al in als}
    skip_lower = _AUTO_CLAIM_SKIP_COLS_LOWER | entity_cols_lower | _SAMPLE_SIZE_COL_NAMES

    row_labels = [_extract_row_order_label(r, idx) for idx, r in enumerate(clean_rows)]
    row_display_labels = [
        _extract_chinese_group_tag(r).strip("[] ") or row_labels[idx]
        for idx, r in enumerate(clean_rows)
    ]
    row_tw_vals = [_extract_time_window_val(r) for r in clean_rows]
    distinct_tw_vals = {tw.lower() for tw in row_tw_vals if tw}
    row_entity_sigs = [_extract_row_entity_signature(r) for r in clean_rows]
    enforce_same_entity = len(distinct_tw_vals) >= 2 and any(bool(es) for es in row_entity_sigs)

    all_cols: list[str] = []
    seen_c: set[str] = set()
    for r in clean_rows:
        for k in r.keys():
            ks = str(k)
            if ks not in seen_c:
                seen_c.add(ks)
                all_cols.append(ks)

    deltas: list[dict[str, Any]] = []
    for col_k in all_cols:
        col_low = col_k.lower()
        if col_low in skip_lower or col_low.endswith(("_cnt", "_count", "_id", "_idx")) or is_internal_time_align_col(col_k):
            continue
        col_vals: list[tuple[int, float]] = []
        sample_raw: Any = None
        for idx, r in enumerate(clean_rows):
            v = r.get(col_k)
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                fv = float(v)
                if fv == fv and abs(fv) < 1e15 and not is_internal_time_align_col(col_k, v):  # finite guard
                    col_vals.append((idx, fv))
                    if sample_raw is None:
                        sample_raw = v
        if len(col_vals) < 2:
            continue

        orig_unit = _infer_sql_column_unit(col_k, sample_raw, catalog=catalog)
        if orig_unit.lower() == "dbm":
            delta_unit = "dB"
        elif orig_unit == "%":
            delta_unit = "pp"
        else:
            delta_unit = orig_unit

        for pos_a in range(len(col_vals)):
            idx_a, va = col_vals[pos_a]
            for pos_b in range(pos_a + 1, len(col_vals)):
                idx_b, vb = col_vals[pos_b]
                if enforce_same_entity:
                    if row_entity_sigs[idx_a] != row_entity_sigs[idx_b]:
                        continue
                    if (
                        row_tw_vals[idx_a] is not None
                        and row_tw_vals[idx_b] is not None
                        and row_tw_vals[idx_a].lower() == row_tw_vals[idx_b].lower()
                    ):
                        continue
                is_ordered, should_swap = _resolve_ordered_pair(
                    clean_rows[idx_a], row_labels[idx_a], clean_rows[idx_b], row_labels[idx_b]
                )
                if should_swap:
                    idx_a_eff, va_eff, idx_b_eff, vb_eff = idx_b, vb, idx_a, va
                else:
                    idx_a_eff, va_eff, idx_b_eff, vb_eff = idx_a, va, idx_b, vb
                signed = round(vb_eff - va_eff, 4)
                abs_d = round(abs(vb_eff - va_eff), 4)
                deltas.append(
                    {
                        "column": col_k,
                        "group_a": row_display_labels[idx_a_eff],
                        "group_b": row_display_labels[idx_b_eff],
                        "val_a": round(va_eff, 4),
                        "val_b": round(vb_eff, 4),
                        "signed_delta": signed,
                        "abs_delta": abs_d,
                        "unit": delta_unit,
                        "source_unit": orig_unit,
                        "is_ordered_transition": is_ordered,
                    }
                )
    return deltas


class SqlColumnNotFoundError(ValueError):
    """DuckDB BinderException 缺列异常，携带基于目标视图真实列排序的 Top-5 候选列及跨视图跳转提示。"""

    def __init__(
        self,
        missing_col: str,
        suggestions: list[dict[str, Any]],
        message: str = "",
        *,
        referenced_views: Iterable[str] | None = None,
        other_views_with_col: list[str] | None = None,
    ) -> None:
        self.missing_col = missing_col
        self.suggestions = list(suggestions)
        self.candidate_columns = [str(s.get("column") or "") for s in self.suggestions if s.get("column")]
        self.referenced_views = [str(v) for v in (referenced_views or []) if str(v).strip()]
        self.other_views_with_col = [str(v) for v in (other_views_with_col or []) if str(v).strip()]
        if not message:
            parts: list[str] = []
            for s in self.suggestions:
                col = str(s.get("column") or "")
                zh = str(s.get("zh_name") or "").strip()
                unit = str(s.get("unit") or "").strip()
                if zh and unit:
                    parts.append(f"{col}({zh}, {unit})")
                elif zh:
                    parts.append(f"{col}({zh})")
                elif unit:
                    parts.append(f"{col}({unit})")
                elif col:
                    parts.append(col)
            view_ctx = f"（目标视图: {', '.join(self.referenced_views)}）" if self.referenced_views else ""
            cross_view_hint = (
                f"提示：列 '{missing_col}' 存在于其他活跃视图 ({', '.join(self.other_views_with_col)})，"
                f"如需查询该原始列请改查对应视图。"
                if self.other_views_with_col
                else ""
            )
            if parts:
                message = (
                    f"SQL 列名不存在: '{missing_col}'{view_ctx}。"
                    f"该视图中最相似的 Top-{len(parts)} 候选列: {', '.join(parts)}。"
                    f"{cross_view_hint}"
                    "请核对真实列名后改写 SQL（含方括号的数组展开列请使用双引号，如 \"postSinrPerUe[0]\"）。"
                )
            elif cross_view_hint:
                message = (
                    f"SQL 列名不存在: '{missing_col}'{view_ctx}。{cross_view_hint}"
                    "或调用 discover_workspace 检索当前视图真实列名。"
                )
            else:
                message = (
                    f"SQL 列名不存在: '{missing_col}'{view_ctx}。该列在当前数据集中可能不存在，"
                    "请先调用 discover_workspace 检索真实列名后再重写 SQL。"
                )
        super().__init__(message)


def parse_missing_column_from_binder_error(err_msg: str) -> str | None:
    """从 DuckDB BinderException 文本中解析缺失的列名。"""
    text = str(err_msg or "")
    for pat in _BINDER_COL_PATTERNS:
        m = pat.search(text)
        if m:
            return m.group(1).strip()
    return None


def _lookup_column_catalog_meta(col: str, catalog: Any | None) -> tuple[str, str, list[str]]:
    """从 KnowledgeCatalog 提取指定列的 (zh_name, unit, aliases)，自动过滤 TBD 等占位词与 id/raw 伪单位。"""
    if catalog is None or not col:
        return "", "", []
    base = re.sub(r"\[\d+\]$", "", col.strip())
    for st in ("l1_srs", "l2_537"):
        fields_map = getattr(catalog, "fields_by_source", {}).get(st) or {}
        arrays_map = getattr(catalog, "arrays_by_source", {}).get(st) or {}
        meta = fields_map.get(col) or fields_map.get(base) or arrays_map.get(base)
        if isinstance(meta, dict):
            zh = str(meta.get("zh_name") or "").strip()
            if zh.lower() in _PLACEHOLDER_ZH_NAMES_LOWER:
                zh = ""
            unit = str(meta.get("unit") or "").strip()
            if unit.lower() in _PSEUDO_NON_MEASUREMENT_UNITS_LOWER:
                unit = ""
            aliases = [str(a).strip() for a in (meta.get("aliases") or []) if str(a).strip()]
            return zh, unit, aliases
    return "", "", []


def rank_similar_columns(
    missing_col: str,
    active_columns: Iterable[str],
    catalog: Any | None = None,
    *,
    top_k: int = 5,
) -> list[dict[str, Any]]:
    """按大小写不敏感前缀/子串 + SequenceMatcher 综合相似度对活跃视图列排序，返回 Top-K 候选列。"""
    q = str(missing_col or "").strip()
    if not q:
        return []
    q_low = q.lower()
    q_base = re.sub(r"\[\d+\]$", "", q_low)

    dedup_cols: list[str] = []
    seen_low: set[str] = set()
    for c in active_columns:
        cs = str(c or "").strip()
        if cs and cs.lower() not in seen_low:
            seen_low.add(cs.lower())
            dedup_cols.append(cs)

    def _pair_score(query_s: str, target_s: str) -> float:
        if not query_s or not target_s:
            return 0.0
        if query_s == target_s:
            return 1.0
        ratio = difflib.SequenceMatcher(None, query_s, target_s).ratio()
        if target_s.startswith(query_s) or query_s.startswith(target_s):
            return 0.85 + 0.14 * ratio
        if query_s in target_s or target_s in query_s:
            return 0.70 + 0.25 * ratio
        return ratio

    scored: list[tuple[float, int, str, str, str]] = []
    for col in dedup_cols:
        c_low = col.lower()
        c_base = re.sub(r"\[\d+\]$", "", c_low)
        best = max(_pair_score(q_low, c_low), _pair_score(q_base, c_base))
        zh, unit, aliases = _lookup_column_catalog_meta(col, catalog)
        for al in aliases:
            best = max(best, _pair_score(q_low, al.lower()))
        if zh:
            best = max(best, _pair_score(q_low, zh.lower()))
        scored.append((best, len(col), col, zh, unit))

    scored.sort(key=lambda x: (-x[0], x[1], x[2]))
    return [
        {
            "column": col,
            "zh_name": zh,
            "unit": unit,
            "score": round(score, 4),
        }
        for score, _clen, col, zh, unit in scored[: max(1, int(top_k))]
    ]


def _resolve_sql_memory_limit(configured: str | None, cap_mb: int = 512) -> str:
    """尊重配置中更严格的 DuckDB 内存上限（如 256MB 压测），同时为常规 SQL 沙箱设置 512MB 封顶。"""
    raw = str(configured or "").strip()
    m = _MEM_LIMIT_RE.match(raw)
    if not m:
        return f"{cap_mb}MB"
    val = float(m.group(1))
    unit = m.group(2).lower()
    if unit in ("kb", "kib"):
        mb = val / 1024.0
    elif unit in ("mb", "mib"):
        mb = val
    else:
        mb = val * 1024.0
    if mb <= cap_mb:
        return raw
    return f"{cap_mb}MB"


_SQL_AGGREGATION_RE = re.compile(
    r"\b(?:group\s+by|count|sum|avg|mean|min|max|median|quantile_cont|quantile_disc|"
    r"stddev|variance|rf_dbm_mean|rf_p50|rf_p95|rf_iqr)\b",
    re.IGNORECASE,
)


def _is_aggregated_sql(sql_text: str) -> bool:
    """判断 SQL 是否为聚合/汇总查询（GROUP BY 或聚合函数）。"""
    return bool(_SQL_AGGREGATION_RE.search(str(sql_text or "")))


_SQL_SCOPE_AST_TLS = threading.local()


def _get_sql_scope_ast_conn() -> duckdb.DuckDBPyConnection:
    con = getattr(_SQL_SCOPE_AST_TLS, "con", None)
    if con is None:
        con = duckdb.connect(":memory:")
        con.execute("SET enable_external_access = false;")
        _SQL_SCOPE_AST_TLS.con = con
    return con


def _slice_ast_clause(raw_sql_bytes: bytes, node: Any) -> str | None:
    if not isinstance(node, dict):
        return None
    spans: list[tuple[int, int]] = []

    def _collect_spans(obj: Any) -> None:
        if isinstance(obj, list):
            for it in obj:
                _collect_spans(it)
            return
        if not isinstance(obj, dict):
            return
        loc = obj.get("query_location")
        ln = obj.get("query_location_length")
        if isinstance(loc, int) and isinstance(ln, int) and loc >= 0 and ln > 0 and loc + ln <= len(raw_sql_bytes):
            spans.append((loc, loc + ln))
        for v in obj.values():
            if isinstance(v, (dict, list)):
                _collect_spans(v)

    _collect_spans(node)
    if not spans:
        return None
    start = min(s for s, _ in spans)
    end = max(e for _, e in spans)
    txt = raw_sql_bytes[start:end].decode("utf-8", errors="replace").strip()
    # Expand end by trailing ')' if an expression ended inside parens (e.g. NOT IN / compound parens)
    while txt.count("(") > txt.count(")") and end < len(raw_sql_bytes):
        next_ch = raw_sql_bytes[end : end + 1].decode("utf-8", errors="replace")
        if next_ch in (" ", "\t", "\n", "\r", ")"):
            end += 1
            txt = raw_sql_bytes[start:end].decode("utf-8", errors="replace").strip()
        else:
            break
    txt = re.sub(r"\s+", " ", txt)
    return txt or None


def _extract_limit_from_ast_node(node: dict[str, Any]) -> int | None:
    for mod in node.get("modifiers") or []:
        if not isinstance(mod, dict) or mod.get("type") != "LIMIT_MODIFIER":
            continue
        limit_type = str(mod.get("limit_type") or "ROW_COUNT").upper()
        if limit_type not in ("ROW_COUNT", ""):
            return None
        lim = mod.get("limit")
        if not isinstance(lim, dict):
            continue
        lit = lim.get("literal")
        if isinstance(lit, dict) and str(lit.get("kind") or "").upper() in ("INTEGER", "NUMERIC", ""):
            txt = str(lit.get("text") or "").strip()
            if txt.isdigit():
                return int(txt)
        val = lim.get("value")
        if isinstance(val, dict) and isinstance(val.get("value"), int):
            return int(val["value"])
    return None


def extract_sql_scope_from_ast(
    sql: str,
    *,
    fallback_limit: int | None = None,
) -> dict[str, Any]:
    """OPT-01 查询过滤自描述：直接从 DuckDB C++ SQL AST 提取 WHERE / HAVING / LIMIT 作用域元数据。"""
    clean_sql = str(sql or "").strip()
    where_exprs: list[str] = []
    having_exprs: list[str] = []
    limit_n: int | None = int(fallback_limit) if isinstance(fallback_limit, int) else None

    if clean_sql:
        raw_bytes = clean_sql.encode("utf-8")
        try:
            con = _get_sql_scope_ast_conn()
            row = con.execute("SELECT json_serialize_sql(?)", [clean_sql]).fetchone()
            obj = json.loads(row[0]) if (row and row[0]) else None
        except Exception:
            obj = None

        if isinstance(obj, dict) and obj.get("error") is False:
            stmts = obj.get("statements") or []
            top_node = stmts[0].get("node") if (stmts and isinstance(stmts[0], dict)) else None

            def _append_unique(dst: list[str], val: str | None) -> None:
                if val and val not in dst:
                    dst.append(val)

            def _walk_scope(qnode: Any, *, is_top: bool = False) -> None:
                if not isinstance(qnode, dict):
                    return
                if is_top:
                    top_lim = _extract_limit_from_ast_node(qnode)
                    nonlocal limit_n
                    if top_lim is not None:
                        limit_n = top_lim

                ntype = qnode.get("type")
                if ntype == "SELECT_NODE":
                    _append_unique(where_exprs, _slice_ast_clause(raw_bytes, qnode.get("where_clause")))
                    _append_unique(having_exprs, _slice_ast_clause(raw_bytes, qnode.get("having")))
                    # 遍历 FROM 子查询
                    def _walk_tref(tref: Any) -> None:
                        if not isinstance(tref, dict):
                            return
                        tt = tref.get("type")
                        if tt == "JOIN":
                            _walk_tref(tref.get("left"))
                            _walk_tref(tref.get("right"))
                        elif tt == "SUBQUERY":
                            sq = tref.get("subquery")
                            if isinstance(sq, dict):
                                _walk_scope(sq.get("node"), is_top=False)
                    _walk_tref(qnode.get("from_table"))
                elif ntype in ("SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"):
                    _walk_scope(qnode.get("left"), is_top=False)
                    _walk_scope(qnode.get("right"), is_top=False)
                    for ch in qnode.get("children") or []:
                        _walk_scope(ch, is_top=False)

                for cte_entry in ((qnode.get("cte_map") or {}).get("map") or []):
                    if isinstance(cte_entry, dict):
                        val = cte_entry.get("value") or {}
                        _walk_scope(val.get("query_node"), is_top=False)

            _walk_scope(top_node, is_top=True)

    where_expr = " AND ".join(where_exprs) if where_exprs else None
    having_expr = " AND ".join(having_exprs) if having_exprs else None

    tag_parts: list[str] = []
    if where_expr:
        tag_parts.append(f"WHERE({where_expr[:120]})")
    if having_expr:
        tag_parts.append(f"HAVING({having_expr[:120]})")
    if limit_n is not None:
        tag_parts.append(f"LIMIT({limit_n})")
    scope_tag = " | ".join(tag_parts)

    return {
        "has_where": bool(where_expr),
        "where_expr": where_expr,
        "has_having": bool(having_expr),
        "having_expr": having_expr,
        "limit_n": limit_n,
        "scope_tag": scope_tag,
    }


_L1_VIEW_NAMES_LOWER: frozenset[str] = frozenset(
    {
        "v_l1_srs_valid",
        "v_l1_srs_resource",
        "v_l1_ue_sounding_round",
        "v_l1_timefreq_ni",
        "v_l1_srs_raw",
        "v_audit_rows",
    }
)
_L2_VIEW_NAMES_LOWER: frozenset[str] = frozenset({"v_l2_537_valid", "v_l2_537_tti"})
_CROSS_LAYER_VIEW_NAMES_LOWER: frozenset[str] = frozenset({"v_segment_window", "v_focus_segment_window"})

_BOILERPLATE_WHERE_ATOM_RE = re.compile(
    r"^\s*(?:TRUE|1\s*=\s*1|flow_status\s*=\s*'VALID_FLOW'|"
    r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?(?:dataset_id|role_arm)\s*(?:=|IN)\s*[^()]+|"
    r"[A-Za-z_\"][A-Za-z0-9_\[\]\".]*\s+IS\s+NOT\s+NULL)\s*$",
    re.IGNORECASE,
)


def _has_business_where_predicate(where_expr: str | None) -> bool:
    """Return True if a SQL WHERE clause contains any business filter predicate (beyond routing/NOT NULL boilerplate)."""
    raw = str(where_expr or "").strip()
    if not raw:
        return False
    while raw.startswith("(") and raw.endswith(")"):
        inner = raw[1:-1].strip()
        if not inner:
            return False
        depth = 0
        ok = True
        for ch in inner:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth < 0:
                    ok = False
                    break
        if ok and depth == 0:
            raw = inner
        else:
            break
    if _BOILERPLATE_WHERE_ATOM_RE.match(raw):
        return False
    atoms = re.split(r"\bAND\b", raw, flags=re.IGNORECASE)
    return any(a.strip() and not _BOILERPLATE_WHERE_ATOM_RE.match(a.strip()) for a in atoms)


def _layer_for_single_view(vname: str, *, active_cohort_recipe: dict[str, Any] | None = None) -> str:
    vl = str(vname or "").strip().lower()
    if vl in _CROSS_LAYER_VIEW_NAMES_LOWER:
        return "cross_layer_joined"
    if vl == "v_focus_cohort":
        bv = str((active_cohort_recipe or {}).get("base_view") or "").strip().lower()
        if bv in _CROSS_LAYER_VIEW_NAMES_LOWER:
            return "cross_layer_joined"
        if bv in _L1_VIEW_NAMES_LOWER:
            return "l1_only"
        if bv in _L2_VIEW_NAMES_LOWER:
            return "l2_only"
        return "cross_layer_joined"
    if vl in _L1_VIEW_NAMES_LOWER:
        return "l1_only"
    if vl in _L2_VIEW_NAMES_LOWER:
        return "l2_only"
    return ""


def classify_sql_population_scope(
    sql: str,
    referenced_views: Iterable[str] = (),
    *,
    sql_scope: dict[str, Any] | None = None,
    active_cohort_recipe: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """OPT-02: Derive `(population_scope, scope_source_layer)` directly from the reachable SQL AST.

    Walks ONLY CTEs actually referenced by the top-level query (preventing unreferenced CTEs from
    spoofing cross-layer alignment or subset filtering).
    Returns:
      - `population_scope`: `"SUBSET_FILTERED"` or `"FULL_MOUNT"`
      - `scope_source_layer`: `"l1_only"`, `"l2_only"`, `"cross_layer_joined"`, or `""`
    """
    clean_sql = str(sql or "").strip()
    reachable_views: set[str] = set()
    reachable_wheres: list[str] = []
    parsed_ok = False

    if clean_sql:
        raw_bytes = clean_sql.encode("utf-8")
        try:
            con = _get_sql_scope_ast_conn()
            row = con.execute("SELECT json_serialize_sql(?)", [clean_sql]).fetchone()
            obj = json.loads(row[0]) if (row and row[0]) else None
        except Exception:
            obj = None

        if isinstance(obj, dict) and obj.get("error") is False:
            stmts = obj.get("statements") or []
            top_node = stmts[0].get("node") if (stmts and isinstance(stmts[0], dict)) else None
            if isinstance(top_node, dict):
                parsed_ok = True
                visited_ctes: set[str] = set()

                def _walk_reachable(qnode: Any, cte_env: dict[str, dict[str, Any]]) -> None:
                    if not isinstance(qnode, dict):
                        return
                    local_env = dict(cte_env)
                    for entry in ((qnode.get("cte_map") or {}).get("map") or []):
                        if isinstance(entry, dict):
                            ck = str(entry.get("key") or "").strip().lower()
                            qn = (entry.get("value") or {}).get("query_node")
                            if ck and isinstance(qn, dict):
                                local_env[ck] = qn

                    ntype = qnode.get("type")
                    if ntype == "SELECT_NODE":
                        wc = _slice_ast_clause(raw_bytes, qnode.get("where_clause"))
                        if wc:
                            reachable_wheres.append(wc)

                        def _walk_tref(tref: Any) -> None:
                            if not isinstance(tref, dict):
                                return
                            tt = tref.get("type")
                            if tt == "BASE_TABLE":
                                tn = str(tref.get("table_name") or "").strip().lower()
                                if tn in local_env:
                                    if tn not in visited_ctes:
                                        visited_ctes.add(tn)
                                        _walk_reachable(local_env[tn], local_env)
                                elif tn:
                                    reachable_views.add(tn)
                            elif tt == "JOIN":
                                _walk_tref(tref.get("left"))
                                _walk_tref(tref.get("right"))
                                _walk_subq_expr(tref.get("condition"), local_env)
                            elif tt == "SUBQUERY":
                                sq = tref.get("subquery")
                                if isinstance(sq, dict):
                                    _walk_reachable(sq.get("node"), local_env)

                        def _walk_subq_expr(expr: Any, env: dict[str, dict[str, Any]]) -> None:
                            if isinstance(expr, list):
                                for it in expr:
                                    _walk_subq_expr(it, env)
                            elif isinstance(expr, dict):
                                if expr.get("class") == "SUBQUERY" or expr.get("type") == "SUBQUERY":
                                    sq = expr.get("subquery")
                                    if isinstance(sq, dict):
                                        _walk_reachable(sq.get("node"), env)
                                for v in expr.values():
                                    if isinstance(v, (dict, list)):
                                        _walk_subq_expr(v, env)

                        _walk_tref(qnode.get("from_table"))
                        _walk_subq_expr(qnode.get("where_clause"), local_env)
                    elif ntype in ("SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"):
                        _walk_reachable(qnode.get("left"), local_env)
                        _walk_reachable(qnode.get("right"), local_env)
                        for ch in qnode.get("children") or []:
                            _walk_reachable(ch, local_env)

                _walk_reachable(top_node, {})

    if not parsed_ok:
        reachable_views = {str(v).strip().lower() for v in (referenced_views or []) if str(v).strip()}
        if not reachable_views and clean_sql:
            for m in re.finditer(
                r"\b(v_l1_srs_valid|v_l1_srs_resource|v_l1_ue_sounding_round|v_l1_timefreq_ni|"
                r"v_l1_srs_raw|v_audit_rows|v_l2_537_valid|v_l2_537_tti|"
                r"v_segment_window|v_focus_cohort|v_focus_segment_window)\b",
                clean_sql,
                re.IGNORECASE,
            ):
                reachable_views.add(m.group(1).lower())
        if sql_scope and sql_scope.get("where_expr"):
            reachable_wheres.append(str(sql_scope["where_expr"]))
        elif clean_sql:
            m_w = re.search(r"\bWHERE\b(.+?)(?:\bGROUP\s+BY\b|\bORDER\s+BY\b|\bHAVING\b|\bLIMIT\b|$)", clean_sql, re.IGNORECASE | re.DOTALL)
            if m_w:
                reachable_wheres.append(m_w.group(1).strip())

    # Determine source layer
    layers: set[str] = set()
    for vn in reachable_views:
        ly = _layer_for_single_view(vn, active_cohort_recipe=active_cohort_recipe)
        if ly:
            layers.add(ly)
    if "cross_layer_joined" in layers or ("l1_only" in layers and "l2_only" in layers):
        scope_source_layer = "cross_layer_joined"
    elif "l1_only" in layers:
        scope_source_layer = "l1_only"
    elif "l2_only" in layers:
        scope_source_layer = "l2_only"
    else:
        scope_source_layer = ""

    # Determine population_scope
    if "v_focus_cohort" in reachable_views or "v_focus_segment_window" in reachable_views:
        population_scope = "SUBSET_FILTERED"
    elif any(_has_business_where_predicate(w) for w in reachable_wheres):
        population_scope = "SUBSET_FILTERED"
    else:
        population_scope = "FULL_MOUNT"

    return population_scope, scope_source_layer



_EXPLICIT_NON_AGG_SAMPLE_COLS: frozenset[str] = frozenset(
    {"sample_cnt", "sample_count", "sample_size", "sample_num", "n_samples", "total_samples"}
)


def _extract_row_sample_size(
    row: dict[str, Any],
    default_n: int,
    *,
    is_aggregated: bool = False,
    count_star_aliases: Iterable[str] | None = None,
) -> int | None:
    """提取 SQL 结果行样本量 N：
    - 非聚合明细/单点查询（`is_aggregated=False`）严禁拿 `len(rows)=1` 冒充样本量，
      仅当查询显式投影了 `sample_cnt`/`sample_size` 列时采用该值，否则统一返回 `None`；
    - 聚合查询优先匹配 AST `COUNT(*)` 投影列，其次严格匹配样本计数白名单，
      显式屏蔽物理基数列（`active_resource_cnt`, `n_ue`, `n_cells`, `switch_cnt`, `rb_cnt`, `prb_cnt`, `ue_cnt`, `cell_cnt` 等）。
    """
    _ = default_n
    if not is_aggregated:
        for k, v in row.items():
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                continue
            k_low = str(k).strip().lower()
            if k_low in _EXPLICIT_NON_AGG_SAMPLE_COLS:
                iv = int(v)
                if iv >= 0:
                    return iv
        return None

    alias_lows = {str(a).strip().lower() for a in (count_star_aliases or ()) if str(a).strip()}
    if alias_lows:
        for k, v in row.items():
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                continue
            k_low = str(k).strip().lower()
            if k_low in alias_lows and not _PHYSICAL_CARDINALITY_COL_RE.match(k_low):
                iv = int(v)
                if iv >= 0:
                    return iv

    for k, v in row.items():
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            continue
        k_low = str(k).strip().lower()
        if _PHYSICAL_CARDINALITY_COL_RE.match(k_low):
            continue
        if k_low in _SAMPLE_SIZE_COL_NAMES:
            iv = int(v)
            if iv >= 0:
                return iv
    return None


def run_explain_result(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    record_id: int | None = None,
    slot_range: tuple[int, int] | None = None,
    rb_range: tuple[int, int] | None = None,
    limit: int = 20,
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
) -> ToolArtifact:
    """毫秒级回查原始宽表行、source_file:file_row_id 及按 rxAntNum 清洗后的有效长数组。"""
    t0 = time.perf_counter()
    eff_scope = scope.model_copy() if scope else ScopeFilter()
    if slot_range is not None:
        eff_scope.slot_range = slot_range
    if rb_range is not None:
        eff_scope.rb_range = rb_range

    qfp = compute_query_fingerprint(
        {
            "tool": "explain_result",
            "ds": sorted(dataset_ids),
            "record_id": record_id,
            "slot_range": slot_range,
            "rb_range": rb_range,
            "limit": limit,
            "scope": eff_scope.model_dump(),
        }
    )
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")

    with _open_session_duckdb_compat(
        rt.db,
        catalog=rt.catalog,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=eff_scope,
        catalog_sentinels=sentinels_map,
        threads=rt.settings.duckdb_threads,
        memory_limit=rt.settings.duckdb_memory_limit,
    ) as (con, meta):
        where = f"record_id = {int(record_id)}" if record_id is not None else "TRUE"
        raw_rows: list[dict[str, Any]] = []
        arrays_attached: dict[str, Any] = {}
        limitations: list[str] = []
        source_view = "v_l1_srs_raw" if meta["has_l1"] else ("v_l2_537_valid" if meta["has_l2"] else None)

        if source_view is not None:
            cur = con.execute(f"SELECT * FROM {source_view} WHERE {where} LIMIT {int(limit)}")
            cols = [d[0] for d in cur.description]
            raw_rows = [sanitize_json_value(dict(zip(cols, r))) for r in cur.fetchall()]

            # 补充原始文件名定位
            file_map = meta.get("file_map") or {}
            for row in raw_rows:
                fid = str(row.get("file_id", ""))
                row["source_location"] = f"{file_map.get(fid, fid)}:{row.get('file_row_id')}"

            # 若存在 L1 长数组附表且回查单条记录，附加按 rxAntNum 截断去空后的有效长数组
            if meta["has_l1"] and meta["has_l1_arrays"] and raw_rows:
                rec_ids = ", ".join(str(int(r["record_id"])) for r in raw_rows[:5] if r.get("record_id") is not None)
                if rec_ids:
                    arr_cols = [
                        r[0]
                        for r in con.execute("DESCRIBE SELECT * FROM v_l1_srs_arrays LIMIT 0").fetchall()
                        if r[0] not in ("record_id", "dataset_id", "file_id", "file_row_id")
                    ]
                    for ac in arr_cols[:4]:
                        rx_col = "rxAntNum" if (ac in ("isRsrp", "freqAntNi") and "rxAntNum" in set(meta["l1_columns"])) else None
                        clean_expr = build_clean_array_sql_expr(ac, rx_col, sentinels=(-32768, 65535))
                        arows = con.execute(
                            f"""
                            SELECT m.record_id, {clean_expr} AS clean_arr
                            FROM v_l1_srs_raw m
                            JOIN v_l1_srs_arrays a USING (record_id)
                            WHERE m.record_id IN ({rec_ids})
                            """
                        ).fetchall()
                        arrays_attached[ac] = {int(r[0]): sanitize_json_value(r[1]) for r in arows}
        else:
            limitations.append("当前会话未挂载任何可读 L1 SRS 或 L2 537 数据视图，无法回查原始行")

    hl = f"回查命中 {len(raw_rows)} 条原始记录" + (f"（视图={source_view}）" if source_view == "v_l2_537_valid" else "") + (
        f"（含 {len(arrays_attached)} 族有效长数组）" if arrays_attached else ""
    )
    return rt.register_artifact(
        tool_name="drilldown_and_sql",
        op="explain_result",
        evidence_type=EvidenceType.EVIDENCE_DRILLDOWN,
        grain=DrillLevel.RECORD,
        coverage_status="complete" if source_view else "partial",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="drilldown_and_sql",
            op="explain_result",
            dataset_ids=dataset_ids,
            metrics=[],
            evidence_type=EvidenceType.EVIDENCE_DRILLDOWN,
            drill_level=DrillLevel.RECORD,
            scope=eff_scope,
        ),
        row_count=len(raw_rows),
        brief_highlights=hl,
        summary_dict={"matched_count": len(raw_rows), "source_view": source_view, "arrays_attached": arrays_attached},
        sample_rows=raw_rows[:limit],
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


def _format_scaled_col_expr(
    base_expr: str,
    col_name: str,
    scale_entry: Any,
) -> str:
    """Apply idempotent `(TRY_CAST(x AS DOUBLE) + offset) * scale` projection for scaled columns."""
    q = sql_ident(col_name)
    scale: float | None = None
    offset: float = 0.0
    if isinstance(scale_entry, dict):
        raw_s = scale_entry.get("scale")
        scale = float(raw_s) if raw_s is not None else None
        offset = float(scale_entry.get("offset") or 0.0)
    elif isinstance(scale_entry, (tuple, list)) and len(scale_entry) >= 2:
        scale = float(scale_entry[0]) if scale_entry[0] is not None else None
        offset = float(scale_entry[1] or 0.0)
    if scale is None or (abs(scale - 1.0) <= 1e-12 and abs(offset) <= 1e-12):
        return f"{base_expr} AS {q}" if base_expr != f"src.{q}" else base_expr
    val_cast = f"TRY_CAST(({base_expr}) AS DOUBLE)"
    if abs(scale) < 1e-3 and abs(offset) <= 1e-12:
        return (
            f"CASE WHEN {val_cast} IS NULL THEN NULL "
            f"WHEN ABS({val_cast}) <= 1.0 THEN {val_cast} "
            f"ELSE {val_cast} * ({scale!r}) END AS {q}"
        )
    if abs(offset) > 1e-12:
        return f"(({val_cast} + ({offset!r})) * ({scale!r})) AS {q}"
    return f"({val_cast} * ({scale!r})) AS {q}"


def _build_narrow_recipe_select_sql(
    recipe: dict[str, Any],
    needed_cols: list[str] | None,
    *,
    star_limit: int | None = None,
    catalog: Any | None = None,
    apply_scale: bool = False,
) -> str:
    """根据 open_session_duckdb 的视图配方直接构造极窄列投影 SQL（规避 4,000 列 VIEW 绑定开销）。"""
    from ..data import duckdb_session as _duckdb_session_mod

    ext_builder = getattr(_duckdb_session_mod, "build_narrow_recipe_select_sql", None)
    if callable(ext_builder):
        return str(ext_builder(recipe, needed_cols, star_limit=star_limit))

    read_src_sql = str(recipe["read_src_sql"])
    where_sql = str(recipe.get("where_sql") or "TRUE")
    has_ambr_join = bool(recipe.get("has_ambr_join"))
    ambr_join_sql = str(recipe.get("ambr_join_sql") or "")
    merged_sentinels: dict[str, list[Any]] = recipe.get("merged_sentinels") or {}
    col_exprs: dict[str, str] = recipe.get("col_exprs") or recipe.get("derived_sql_map") or {}
    recipe_scales: dict[str, Any] = recipe.get("scale_offset_map") or recipe.get("scaled_columns") or {}

    def _resolve_scale(col_name: str) -> Any:
        if not apply_scale:
            return None
        if col_name in recipe_scales:
            return recipe_scales[col_name]
        if catalog is not None and callable(getattr(catalog, "get_column_scale_offset", None)):
            try:
                return catalog.get_column_scale_offset(col_name, source_type="l1_srs")
            except Exception:
                return None
        return None

    def _project_one(col_name: str) -> str:
        q = sql_ident(col_name)
        if col_name in col_exprs:
            expr = str(col_exprs[col_name]).strip()
            if re.search(r"\bAS\s+\"?[A-Za-z0-9_\[\]]+\"?\s*$", expr, re.IGNORECASE):
                return expr
            return f"({expr}) AS {q}"
        if col_name in merged_sentinels:
            s_vals = merged_sentinels[col_name]
            lit_list = ", ".join(
                ("'" + str(v).replace("'", "''") + "'") if isinstance(v, str) else str(v)
                for v in s_vals
            )
            base_expr = f"CASE WHEN src.{q} IN ({lit_list}) THEN NULL ELSE src.{q} END"
        else:
            base_expr = f"src.{q}"
        sc = _resolve_scale(col_name)
        if sc is not None:
            return _format_scaled_col_expr(base_expr, col_name, sc)
        return f"{base_expr} AS {q}" if base_expr != f"src.{q}" else base_expr

    if needed_cols is None:
        # 完整列投影（仅限 <=64 列视图或已带 LIMIT <= 50 的宽表抽样）
        raw_cols = [
            c
            for c in (recipe.get("columns") or [])
            if c not in ("role_arm", "alias_label") and not (has_ambr_join and c == "ambr")
        ]
        select_exprs: list[str] = ["m.role_arm", "m.alias_label"]
        if has_ambr_join:
            select_exprs.append("am.ambr_val AS ambr")
        if merged_sentinels or col_exprs or (apply_scale and (recipe_scales or catalog is not None)):
            for c in raw_cols:
                select_exprs.append(_project_one(c))
        else:
            select_exprs.append("src.*")
        join_mounts = "LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id"
        join_ambr = ambr_join_sql if has_ambr_join else ""
        lim_clause = f" LIMIT {int(star_limit)}" if star_limit is not None else ""
        return (
            f"SELECT {', '.join(select_exprs)} FROM {read_src_sql} AS src "
            f"{join_mounts} {join_ambr} WHERE {where_sql}{lim_clause}"
        )

    need_mounts = any(c in ("role_arm", "alias_label") for c in needed_cols)
    need_ambr = has_ambr_join and any(c == "ambr" for c in needed_cols)
    proj_exprs: list[str] = []
    for c in needed_cols:
        if c == "role_arm":
            proj_exprs.append("m.role_arm")
        elif c == "alias_label":
            proj_exprs.append("m.alias_label")
        elif c == "ambr" and has_ambr_join:
            proj_exprs.append("am.ambr_val AS ambr")
        else:
            proj_exprs.append(_project_one(c))

    join_mounts = "LEFT JOIN __ds_mounts m ON src.dataset_id = m.dataset_id" if need_mounts else ""
    join_ambr = ambr_join_sql if need_ambr else ""
    proj_sql = ", ".join(proj_exprs) if proj_exprs else "1 AS __dummy"
    return f"SELECT {proj_sql} FROM {read_src_sql} AS src {join_mounts} {join_ambr} WHERE {where_sql}"


def _build_uwtime_guard_artifact(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    sql: str,
    purpose: str,
    scope: ScopeFilter | None,
    exc: BaseException,
    t0: float,
) -> ToolArtifact:
    """Return a structured non-breaker error artifact when SQL tries to cast date-less uwTime to TIMESTAMP."""
    raw_msg = str(exc).strip()
    if not raw_msg:
        msg = _UWTIME_GUARD_GUIDANCE
    elif "ts_epoch_ms" not in raw_msg or "wall_time_hms" not in raw_msg:
        msg = f"{raw_msg} {_UWTIME_GUARD_GUIDANCE}"
    else:
        msg = raw_msg

    rt.logger.emit(
        "tool_exec",
        "sql_uwtime_guard",
        {"sql": sql, "reason": msg, "counts_toward_sql_breaker": False},
        level="INFO",
    )
    qfp = compute_query_fingerprint(
        {
            "tool": "run_safe_sql_uwtime_guard",
            "ds": sorted(dataset_ids),
            "sql": sql,
            "scope": scope.model_dump() if scope else {},
        }
    )
    return rt.register_artifact(
        tool_name="drilldown_and_sql",
        op="run_safe_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="partial",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="drilldown_and_sql",
            op="run_safe_sql",
            dataset_ids=dataset_ids,
            metrics=[],
            evidence_type=EvidenceType.SQL_EXPLORATION,
            drill_level=DrillLevel.RECORD,
            scope=scope,
        ),
        row_count=0,
        brief_highlights=f"uwTime 时间解析护栏（不计入 SQL 熔断）：{msg}",
        summary_dict={
            "error": "SafeSqlUwTimeError",
            "uwTime_guard": True,
            "counts_toward_sql_breaker": False,
            "message": msg,
            "fix_guidance": _UWTIME_GUARD_GUIDANCE,
            "purpose": purpose,
            "sql": sql,
            "row_count": 0,
        },
        limitations=[msg],
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )


def run_safe_sql_tool(
    rt: ToolRuntime,
    *,
    dataset_ids: list[str],
    sql: str,
    purpose: str = "",
    mounts: list[SessionDatasetMount] | None = None,
    scope: ScopeFilter | None = None,
    active_cohort_recipe: dict[str, Any] | Any | None = None,
) -> ToolArtifact:
    """在 AST 按需列裁剪物化 + `SET enable_external_access = false;` 白名单沙箱中执行只读 SQL。"""
    t0 = time.perf_counter()

    cohort_dict: dict[str, Any] | None = None
    if active_cohort_recipe is not None:
        if hasattr(active_cohort_recipe, "model_dump"):
            cohort_dict = dict(active_cohort_recipe.model_dump(mode="json"))
        elif isinstance(active_cohort_recipe, dict):
            cohort_dict = dict(active_cohort_recipe)

    # 1. 前置 C++ AST 校验与裁剪计划提取（含 uwTime 护栏、dBm 裸 AVG 护栏与 v_l1_srs_arrays 阻断）
    try:
        plan = analyze_and_validate_readonly_sql(
            sql,
            allowed_views=_SQL_TOOL_ALLOWED_VIEWS,
            catalog=rt.catalog,
        )
    except Exception as exc:
        if is_uwtime_guard_error(exc):
            return _build_uwtime_guard_artifact(
                rt,
                dataset_ids=dataset_ids,
                sql=sql,
                purpose=purpose,
                scope=scope,
                exc=exc,
                t0=t0,
            )
        if isinstance(exc, UnsafeSqlError):
            rt.logger.emit("tool_exec", "sql_sandbox_blocked", {"sql": sql, "reason": str(exc)}, level="WARNING")
        raise

    uses_focus_view = bool(plan.referenced_views & {"v_focus_cohort", "v_focus_segment_window"})
    qfp_payload: dict[str, Any] = {
        "tool": "run_safe_sql",
        "ds": sorted(dataset_ids),
        "sql": plan.clean_sql,
        "scope": scope.model_dump() if scope else {},
    }
    if uses_focus_view and cohort_dict:
        qfp_payload["cohort"] = {
            "base_view": cohort_dict.get("base_view"),
            "where_sql": cohort_dict.get("where_sql"),
            "anchor_window": cohort_dict.get("anchor_window"),
            "key_grain": cohort_dict.get("key_grain"),
        }
    qfp = compute_query_fingerprint(qfp_payload)
    if (cached := rt.get_cached(qfp)) is not None:
        return cached

    sentinels_map = rt.catalog.get_sentinels_map("l1_srs")
    eff_mem_limit = _resolve_sql_memory_limit(getattr(rt.settings, "duckdb_memory_limit", "512MB"), cap_mb=512)
    audit_row_cnt = 0
    focus_cohort_rows_meta: int | None = None
    focus_segment_window_rows_meta: int | None = None
    materialized_cols_map: dict[str, list[str]] = {}
    star_truncated_views: set[str] = set()
    cohort_where_candidate: str | None = None
    cohort_candidate_view: str | None = None
    cohort_explain_ok: bool = False
    cohort_is_direct_base_table: bool = False
    cohort_hit_ratio: float | None = None
    cohort_matched_rows: int | None = None
    cohort_base_total_rows: int | None = None
    cohort_is_baseline_only: bool = True
    cohort_is_substantive: bool = False
    mat_ms = 0.0
    from ..data import duckdb_session as _duckdb_session_mod

    has_ext_recipe_builder = callable(getattr(_duckdb_session_mod, "build_narrow_recipe_select_sql", None))
    if has_ext_recipe_builder:
        defer_views = not bool(plan.referenced_views & {"v_segment_window", "v_focus_cohort", "v_focus_segment_window"})
    else:
        needs_derived_views = bool(plan.referenced_views & _DERIVED_VIEW_NAMES) or any(
            c.lower() in _DERIVED_VIRTUAL_COLS_LOWER for c in plan.referenced_columns
        )
        defer_views = not needs_derived_views

    with _open_session_duckdb_compat(
        rt.db,
        catalog=rt.catalog,
        dataset_ids=dataset_ids,
        mounts=mounts,
        scope=scope,
        catalog_sentinels=sentinels_map,
        threads=rt.settings.duckdb_threads,
        memory_limit=eff_mem_limit,
        defer_views=defer_views,
        active_cohort_recipe=cohort_dict if uses_focus_view else None,
    ) as (con, meta):
        recipes: dict[str, dict[str, Any]] = meta.get("_view_recipes") or {}
        if meta.get("focus_cohort_rows") is not None:
            focus_cohort_rows_meta = int(meta["focus_cohort_rows"])
        if meta.get("focus_segment_window_rows") is not None:
            focus_segment_window_rows_meta = int(meta["focus_segment_window_rows"])

        # 2. 在裁剪/删除 v_audit_rows 前先检查流控/结构异常行数（INV-1 / SQL-26 自动打标 partial）
        if meta.get("has_l1"):
            try:
                aud_recipe = recipes.get("v_audit_rows")
                if aud_recipe:
                    aud_row = con.execute(
                        f"SELECT COUNT(*) FROM {aud_recipe['read_src_sql']} AS src WHERE {aud_recipe['where_sql']}"
                    ).fetchone()
                else:
                    aud_row = con.execute("SELECT COUNT(*) FROM v_audit_rows").fetchone()
                audit_row_cnt = int(aud_row[0] or 0) if aud_row else 0
            except Exception:
                audit_row_cnt = 0

        view_enabled = {
            "v_l1_srs_valid": bool(meta.get("has_l1")),
            "v_l1_srs_raw": bool(meta.get("has_l1")),
            "v_l1_srs_resource": bool(meta.get("has_l1")),
            "v_l1_ue_sounding_round": bool(meta.get("has_l1")),
            "v_l1_timefreq_ni": bool(meta.get("has_l1")),
            "v_audit_rows": bool(meta.get("has_l1")),
            "v_l2_537_valid": bool(meta.get("has_l2")),
            "v_l2_537_tti": bool(meta.get("has_l2")),
            "v_segment_window": bool(meta.get("has_l1") and meta.get("has_l2")),
            "v_focus_cohort": "v_focus_cohort" in (meta.get("available_views") or []),
            "v_focus_segment_window": "v_focus_segment_window" in (meta.get("available_views") or []),
        }
        for av in meta.get("available_views") or []:
            if av and av != "v_l1_srs_arrays":
                view_enabled[str(av)] = True

        missing_views = [v for v in sorted(plan.referenced_views) if not view_enabled.get(v, False)]
        if missing_views:
            avail_views = sorted(v for v, ok in view_enabled.items() if ok)
            raise ValueError(
                f"当前会话未挂载视图 {missing_views}；当前可用视图: {avail_views}"
            )

        # 3. SYS-01 按需表+列极窄物化（优先走直接 Parquet 极窄配方，规避 4,000 列 VIEW 绑定开销）
        t_mat = time.perf_counter()
        real_view_cols_by_view: dict[str, list[str]] = {}

        for vname in sorted(plan.referenced_views):
            recipe = recipes.get(vname)
            if has_ext_recipe_builder and recipe is not None:
                use_recipe = True
            else:
                use_recipe = recipe is not None and (defer_views or vname not in _DERIVED_VIEW_NAMES)
                if use_recipe and not defer_views:
                    # 若当前查询涉及虚拟衍生列（如 ts_epoch_ms / bfgain_stream_spread_db），且配方不含对应表达式，
                    # 则改从已挂载 DuckDB 视图投影物化（保留列裁剪，确保衍生列不缺失）
                    r_exprs = (recipe or {}).get("col_exprs") or (recipe or {}).get("derived_sql_map") or {}
                    if any(
                        c.lower() in _DERIVED_VIRTUAL_COLS_LOWER and c not in r_exprs
                        for c in plan.referenced_columns
                    ):
                        use_recipe = False

            if use_recipe and recipe is not None:
                actual_cols = list(recipe.get("columns") or [])
            else:
                actual_cols = [str(r[0]) for r in con.execute(f"DESCRIBE {vname}").fetchall()]
            real_view_cols_by_view[vname] = actual_cols
            actual_by_lower = {c.lower(): c for c in actual_cols}
            apply_scale = vname in ("v_l1_srs_valid", "v_l1_srs_resource")

            view_has_star = vname in plan.star_views
            if view_has_star:
                if len(actual_cols) > _WIDE_VIEW_COL_THRESHOLD and (
                    plan.top_limit is None or plan.top_limit > _WIDE_VIEW_STAR_MAX_LIMIT
                ):
                    msg = (
                        f"宽表视图 '{vname}' 包含 {len(actual_cols)} 列（>{_WIDE_VIEW_COL_THRESHOLD} 列），"
                        f"禁止无小 LIMIT 的 SELECT *，请显式指定所需列名（可先用 discover_workspace 查列名）"
                        f"或添加 LIMIT <= {_WIDE_VIEW_STAR_MAX_LIMIT}。"
                    )
                    rt.logger.emit("tool_exec", "sql_sandbox_blocked", {"sql": sql, "reason": msg}, level="WARNING")
                    raise UnsafeSqlError(msg)
                if len(actual_cols) > _WIDE_VIEW_COL_THRESHOLD:
                    mat_lim = max(1, min(_WIDE_VIEW_STAR_MAX_LIMIT, int(plan.top_limit or _WIDE_VIEW_STAR_MAX_LIMIT)))
                    if use_recipe and recipe is not None:
                        mat_sql = _build_narrow_recipe_select_sql(
                            recipe,
                            None,
                            star_limit=mat_lim,
                            catalog=rt.catalog,
                            apply_scale=apply_scale,
                        )
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS {mat_sql};")
                    else:
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS SELECT * FROM {vname} LIMIT {mat_lim};")
                    materialized_cols_map[vname] = [f"* (LIMIT {mat_lim})"]
                    star_truncated_views.add(vname)
                else:
                    if use_recipe and recipe is not None:
                        mat_sql = _build_narrow_recipe_select_sql(
                            recipe,
                            None,
                            catalog=rt.catalog,
                            apply_scale=apply_scale,
                        )
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS {mat_sql};")
                    else:
                        con.execute(f"CREATE TEMP TABLE __mat_{vname} AS SELECT * FROM {vname};")
                    materialized_cols_map[vname] = list(actual_cols)
            else:
                needed_cols: list[str] = []
                seen_low: set[str] = set()
                for rc in sorted(plan.referenced_columns):
                    rc_low = rc.lower()
                    real_c = actual_by_lower.get(rc_low)
                    if real_c is not None and rc_low not in seen_low:
                        needed_cols.append(real_c)
                        seen_low.add(rc_low)
                if not needed_cols:
                    fallback_col = actual_by_lower.get("dataset_id") or (actual_cols[0] if actual_cols else None)
                    if fallback_col is not None:
                        needed_cols = [fallback_col]
                if use_recipe and recipe is not None:
                    mat_sql = _build_narrow_recipe_select_sql(
                        recipe,
                        needed_cols,
                        catalog=rt.catalog,
                        apply_scale=apply_scale,
                    )
                    con.execute(f"CREATE TEMP TABLE __mat_{vname} AS {mat_sql};")
                else:
                    proj_sql = ", ".join(sql_ident(c) for c in needed_cols) if needed_cols else "1 AS __dummy"
                    con.execute(f"CREATE TEMP TABLE __mat_{vname} AS SELECT {proj_sql} FROM {vname};")
                materialized_cols_map[vname] = needed_cols

        # 先按依赖逆序卸载全部原始 Parquet 视图（含未引用视图及 v_l1_srs_arrays），再将极窄临时表就地重命名
        if not defer_views:
            for v_drop in (
                "v_focus_segment_window",
                "v_focus_cohort",
                "v_segment_window",
                "v_l1_ue_sounding_round",
                "v_l1_timefreq_ni",
                "v_l1_srs_resource",
                "v_l1_srs_valid",
                "v_l1_srs_raw",
                "v_audit_rows",
                "v_l2_537_tti",
                "v_l2_537_valid",
                "v_l1_srs_arrays",
            ):
                con.execute(f"DROP VIEW IF EXISTS {v_drop};")

        for vname in sorted(plan.referenced_views):
            con.execute(f"ALTER TABLE __mat_{vname} RENAME TO {vname};")

        mat_ms = (time.perf_counter() - t_mat) * 1000.0

        # 4. 锁死外部文件访问并在超时护栏下执行受控 SQL；捕获 BinderException 返回 Top-5 相似列
        try:
            rows = run_sandboxed_sql(
                con,
                plan.clean_sql,
                timeout_seconds=rt.settings.sql_timeout_s,
                max_rows=500,
                lock_external_access=True,
                allowed_views=_SQL_TOOL_ALLOWED_VIEWS,
                catalog=rt.catalog,
                enforce_dbm_guard=True,
            )
        except duckdb.BinderException as exc:
            missing_col = parse_missing_column_from_binder_error(str(exc))
            if missing_col:
                ref_views_sorted = sorted(plan.referenced_views)
                missing_low = missing_col.lower()
                scoped_cols: list[str] = []
                if ref_views_sorted:
                    for vname in ref_views_sorted:
                        for c_name in real_view_cols_by_view.get(vname) or []:
                            if str(c_name).lower() != missing_low:
                                scoped_cols.append(c_name)
                if not scoped_cols:
                    for cols_list in real_view_cols_by_view.values():
                        for c_name in cols_list:
                            if str(c_name).lower() != missing_low:
                                scoped_cols.append(c_name)
                other_views_set: set[str] = set()
                for vname, cols_list in real_view_cols_by_view.items():
                    if vname not in plan.referenced_views and any(
                        str(c_name).lower() == missing_low for c_name in cols_list
                    ):
                        other_views_set.add(vname)
                for vname, rec in recipes.items():
                    if (
                        vname not in plan.referenced_views
                        and view_enabled.get(vname, False)
                        and isinstance(rec, dict)
                        and any(str(c_name).lower() == missing_low for c_name in (rec.get("columns") or []))
                    ):
                        other_views_set.add(vname)
                other_views_with_col = sorted(other_views_set)
                suggestions = rank_similar_columns(missing_col, scoped_cols, catalog=rt.catalog, top_k=5)
                rt.logger.emit(
                    "tool_exec",
                    "sql_column_not_found",
                    {
                        "sql": sql,
                        "missing_col": missing_col,
                        "referenced_views": ref_views_sorted,
                        "other_views_with_col": other_views_with_col,
                        "suggestions": [s["column"] for s in suggestions],
                    },
                    level="WARNING",
                )
                raise SqlColumnNotFoundError(
                    missing_col=missing_col,
                    suggestions=suggestions,
                    referenced_views=ref_views_sorted,
                    other_views_with_col=other_views_with_col,
                ) from exc
            raise
        except Exception as exc:
            if is_uwtime_guard_error(exc):
                return _build_uwtime_guard_artifact(
                    rt,
                    dataset_ids=dataset_ids,
                    sql=sql,
                    purpose=purpose,
                    scope=scope,
                    exc=exc,
                    t0=t0,
                )
            if isinstance(exc, UnsafeSqlError):
                rt.logger.emit("tool_exec", "sql_sandbox_blocked", {"sql": sql, "reason": str(exc)}, level="WARNING")
            raise

        # 4b. Breakpoint 2: Direct base-table cohort WHERE extraction + <1ms EXPLAIN bind check + hit_ratio
        if len(plan.referenced_views) == 1:
            _cand_v = next(iter(plan.referenced_views))
            _cand_w = extract_direct_cohort_where_from_ast(plan.clean_sql, _cand_v)
            if _cand_w:
                from ..agent.focus_cohort import (
                    ALLOWED_COHORT_BASE_VIEWS,
                    is_baseline_only_cohort_where,
                    is_substantive_cohort_where,
                    validate_cohort_where_sql,
                )

                _eff_bv = (
                    str((cohort_dict or {}).get("base_view") or "").strip().lower()
                    if _cand_v == "v_focus_cohort"
                    else ("v_segment_window" if _cand_v == "v_focus_segment_window" else _cand_v)
                )
                if _eff_bv in ALLOWED_COHORT_BASE_VIEWS:
                    try:
                        validate_cohort_where_sql(
                            _cand_w,
                            base_view=_eff_bv,
                            allowed_columns=real_view_cols_by_view.get(_cand_v),
                        )
                        con.execute(f"EXPLAIN SELECT 1 FROM {_cand_v} WHERE ({_cand_w})")
                        cohort_where_candidate = _cand_w
                        cohort_candidate_view = _cand_v
                        cohort_explain_ok = True
                        cohort_is_direct_base_table = True
                        cohort_is_baseline_only = is_baseline_only_cohort_where(_cand_w)
                        cohort_is_substantive = is_substantive_cohort_where(_cand_w)
                        if _cand_v not in star_truncated_views:
                            _m_row = con.execute(
                                f"SELECT COUNT(*) FROM {_cand_v} WHERE ({_cand_w})"
                            ).fetchone()
                            _t_row = con.execute(f"SELECT COUNT(*) FROM {_cand_v}").fetchone()
                            _m_cnt = int(_m_row[0] or 0) if _m_row else 0
                            _t_cnt = int(_t_row[0] or 0) if _t_row else 0
                            if _t_cnt > 0:
                                cohort_matched_rows = _m_cnt
                                cohort_base_total_rows = _t_cnt
                                cohort_hit_ratio = round(float(_m_cnt) / float(_t_cnt), 6)
                    except Exception:
                        cohort_where_candidate = None
                        cohort_explain_ok = False

    # 5. 引擎单向 Auto-Claim 2.0 + Verifier 3.0 双账本（分桶实体白名单 + 小分组同列差值自动注册 + 脏均值标记）
    claims: dict[str, ClaimableMetric] = {}
    sql_rows_for_summary = rows[:_AUTO_CLAIM_MAX_ROWS]
    sql_scope = extract_sql_scope_from_ast(plan.clean_sql, fallback_limit=plan.top_limit)
    population_scope, scope_source_layer = classify_sql_population_scope(
        plan.clean_sql,
        plan.referenced_views,
        sql_scope=sql_scope,
        active_cohort_recipe=cohort_dict,
    )
    sql_scope["population_scope"] = population_scope
    sql_scope["scope_source_layer"] = scope_source_layer
    scope_tag = str(sql_scope.get("scope_tag") or "")
    sql_is_aggregated = _is_aggregated_sql(plan.clean_sql)
    count_star_aliases = extract_count_star_aliases_from_ast(plan.clean_sql) if sql_is_aggregated else []
    is_scoped_filtered_query = bool(
        sql_scope["has_having"]
        or sql_scope["has_where"]
        or (sql_is_aggregated and sql_scope["limit_n"] is not None)
    )
    if len(plan.clean_sql) <= 220:
        sql_digest = plan.clean_sql[:220]
    elif scope_tag and (
        (sql_scope["has_having"] and "having" not in plan.clean_sql[:220].lower())
        or (sql_scope["limit_n"] is not None and "limit" not in plan.clean_sql[:220].lower())
    ):
        sql_digest = f"{plan.clean_sql[:150]} ... [{scope_tag}]"[:260]
    else:
        sql_digest = plan.clean_sql[:220]
    cm_fields = set(getattr(ClaimableMetric, "model_fields", {}).keys())
    has_prov_fields = {"provenance_kind", "sql_or_op_digest", "sample_size"}.issubset(cm_fields)
    has_v3_fields = {"status", "suspect_sentinel_unfiltered", "source_column"}.issubset(cm_fields)
    has_pop_scope_fields = {"population_scope", "scope_source_layer"}.issubset(cm_fields)

    # 判定本次 SQL 是否直接查未清洗原始视图 v_l1_srs_raw 且未显式过滤硬件哨兵
    clean_views_in_sql = plan.referenced_views & {
        "v_l1_srs_valid",
        "v_l1_srs_resource",
        "v_l1_ue_sounding_round",
        "v_l2_537_valid",
        "v_l2_537_tti",
    }
    _sent_val_pat = r"(?:65535|32767|-32768|60000|30000|2147483647|4294967295|-2147483648)"
    sql_has_explicit_sentinel_filter = bool(
        re.search(
            rf"(?:!=|<>|not\s+in|<|<=)\s*\(?\s*{_sent_val_pat}\b",
            plan.clean_sql,
            re.IGNORECASE,
        )
        or re.search(
            r"(?:>|>=)\s*-?(?:32768|2147483648)\b",
            plan.clean_sql,
            re.IGNORECASE,
        )
        or re.search(
            rf"\bNULLIF\s*\([^,]+,\s*{_sent_val_pat}\s*\)",
            plan.clean_sql,
            re.IGNORECASE,
        )
        or re.search(
            r"\bBETWEEN\s+-?\d{1,6}(?:\.\d+)?\s+AND\s+-?\d{1,6}(?:\.\d+)?\b",
            plan.clean_sql,
            re.IGNORECASE,
        )
    )
    is_unfiltered_raw_query = bool(
        "v_l1_srs_raw" in plan.referenced_views
        and not clean_views_in_sql
        and not sql_has_explicit_sentinel_filter
    )

    queried_entity_whitelist = extract_queried_entity_whitelist(rows)
    auto_derived_deltas = build_small_group_auto_deltas(sql_rows_for_summary, catalog=rt.catalog)
    if len(sql_rows_for_summary) == 1 and isinstance(sql_rows_for_summary[0], dict):
        row0 = sql_rows_for_summary[0]
        for col_k, val in row0.items():
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                continue
            col_low = str(col_k).lower()
            if (
                any(tok in col_low for tok in ("_delta", "delta_", "_diff", "diff_"))
                and col_low not in _AUTO_CLAIM_SKIP_COLS_LOWER
                and not is_internal_time_align_col(col_k, val)
            ):
                fv = float(val)
                if fv == fv and abs(fv) < 1e15:
                    u_s = _infer_sql_column_unit(col_k, val, catalog=rt.catalog)
                    auto_derived_deltas.append(
                        {
                            "column": str(col_k),
                            "signed_delta": round(fv, 4),
                            "abs_delta": round(abs(fv), 4),
                            "unit": u_s,
                            "source_unit": u_s,
                            "is_ordered_transition": False,
                        }
                    )

    for i, row in enumerate(sql_rows_for_summary):
        if not isinstance(row, dict):
            continue
        grp_lbl = _extract_chinese_group_tag(row)
        row_sample_n = _extract_row_sample_size(
            row,
            len(rows),
            is_aggregated=sql_is_aggregated,
            count_star_aliases=count_star_aliases,
        )
        for col_k, val in row.items():
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                continue
            col_low = str(col_k).lower()
            if col_low in _AUTO_CLAIM_SKIP_COLS_LOWER or is_internal_time_align_col(col_k, val):
                continue
            fval = float(val)
            unit_s = _infer_sql_column_unit(col_k, val, catalog=rt.catalog)
            rval = round(fval, 4) if isinstance(val, float) else int(val)
            is_partial_ratio = bool(audit_row_cnt > 0 and _RATIO_COL_RE.search(col_k))
            zh_label = format_chinese_sql_claim_label(col_k, grp_lbl=grp_lbl, catalog=rt.catalog)
            if is_scoped_filtered_query and scope_tag:
                zh_label = f"{zh_label} [{scope_tag}]"
            is_suspect_tainted = bool(
                is_unfiltered_raw_query
                and not (col_low.endswith("_cnt") or col_low.endswith("_count") or col_low in _SAMPLE_SIZE_COL_NAMES)
                and not col_low.endswith("_pct")
                and not col_low.endswith("_ratio")
            )
            cm_kwargs: dict[str, Any] = {
                "metric_path": f"$.sql_rows[{i}].{col_k}",
                "value": rval,
                "unit": unit_s,
                "label": zh_label,
                "is_exact_ratio": is_partial_ratio,
                "coverage_status": "partial" if is_partial_ratio else "complete",
            }
            if has_prov_fields:
                cm_kwargs["provenance_kind"] = "sandbox_sql"
                cm_kwargs["sql_or_op_digest"] = sql_digest
                cm_kwargs["sample_size"] = row_sample_n
            if has_v3_fields:
                cm_kwargs["status"] = "ACTIVE"
                cm_kwargs["suspect_sentinel_unfiltered"] = is_suspect_tainted
                cm_kwargs["source_column"] = _extract_canonical_source_col(col_k)
            if has_pop_scope_fields:
                cm_kwargs["population_scope"] = population_scope
                cm_kwargs["scope_source_layer"] = scope_source_layer
            if "notes" in cm_fields and scope_tag:
                cm_kwargs["notes"] = f"sql_scope: {scope_tag}"
            if "sql_scope" in cm_fields:
                cm_kwargs["sql_scope"] = sql_scope
            claims[f"$.sql_rows[{i}].{col_k}"] = ClaimableMetric(**cm_kwargs)

    truncation_hint: str | None = None
    if len(rows) > _TRUNCATION_HINT_THRESHOLD:
        truncation_hint = (
            f"查询共返回 {len(rows)} 行明细，系统仅自动将前 {_AUTO_CLAIM_MAX_ROWS} 行注册为可引用 Claim；"
            "如需引用全局汇总指标，请编写 GROUP BY / LIMIT 聚合 SQL 并直接在 SELECT 中计算差值(delta)或占比(pct)。"
        )
    if (
        not sql_is_aggregated
        and len(rows) >= 10
        and re.search(r"\bLIMIT\s+\d+\b", plan.clean_sql, re.IGNORECASE)
    ):
        limit_warn = (
            f"【抽样截断警示】当前为非聚合明细 LIMIT 抽样（仅返回 {len(rows)} 行），严禁将前段局部走势外推为全时间窗结论；"
            "涉及全量变点或前后对比时请改用 anchor_anomaly_window / decompose_window_contrast 或按时间窗 GROUP BY 聚合！"
        )
        truncation_hint = f"{limit_warn} | {truncation_hint}" if truncation_hint else limit_warn

    limitations: list[str] = []
    if audit_row_cnt > 0:
        limitations.append(
            f"检测到 v_audit_rows 存在 {audit_row_cnt} 条流控截断或结构异常行，比率/占比类衍生指标已自动标记 coverage_status='partial'。"
        )

    hl = f"受控只读 SQL 返回 {len(rows)} 行" + (f" ({purpose})" if purpose else "")
    if is_scoped_filtered_query and scope_tag:
        hl = f"{hl} [作用域: {scope_tag}]"
    if truncation_hint:
        hl = f"{truncation_hint} | {hl}"

    summary_dict: dict[str, Any] = {
        "purpose": purpose,
        "row_count": len(rows),
        "sql": plan.clean_sql,
        "executed_sql": plan.clean_sql,
        "sql_scope": sql_scope,
        "population_scope": population_scope,
        "scope_source_layer": scope_source_layer,
        "sql_rows": sql_rows_for_summary,
        "audit_row_count": audit_row_cnt,
        "audit_row_cnt": audit_row_cnt,
        "referenced_views": sorted(plan.referenced_views),
        "materialized_columns": materialized_cols_map,
        "materialization_ms": round(mat_ms, 2),
        "queried_entity_whitelist": queried_entity_whitelist,
        "auto_derived_deltas": auto_derived_deltas,
        "is_unfiltered_raw_query": is_unfiltered_raw_query,
        "cohort_where_candidate": cohort_where_candidate,
        "cohort_candidate_view": cohort_candidate_view,
        "cohort_explain_ok": cohort_explain_ok,
        "cohort_is_direct_base_table": cohort_is_direct_base_table,
        "cohort_hit_ratio": cohort_hit_ratio,
        "cohort_matched_rows": cohort_matched_rows,
        "cohort_base_total_rows": cohort_base_total_rows,
        "cohort_is_baseline_only": cohort_is_baseline_only,
        "cohort_is_substantive": cohort_is_substantive,
    }
    if focus_cohort_rows_meta is not None:
        summary_dict["focus_cohort_rows"] = focus_cohort_rows_meta
    if focus_segment_window_rows_meta is not None:
        summary_dict["focus_segment_window_rows"] = focus_segment_window_rows_meta
    if truncation_hint:
        summary_dict["truncation_hint"] = truncation_hint

    return rt.register_artifact(
        tool_name="drilldown_and_sql",
        op="run_safe_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        grain=DrillLevel.RECORD,
        coverage_status="partial" if audit_row_cnt > 0 else "complete",
        query_fingerprint=qfp,
        semantic_fingerprint=compute_semantic_fingerprint(
            tool_name="drilldown_and_sql",
            op="run_safe_sql",
            dataset_ids=dataset_ids,
            metrics=[],
            evidence_type=EvidenceType.SQL_EXPLORATION,
            drill_level=DrillLevel.RECORD,
            scope=scope,
        ),
        row_count=len(rows),
        brief_highlights=hl,
        summary_dict=summary_dict,
        claimable_metrics=claims,
        sample_rows=rows[:50],
        limitations=limitations,
        latency_ms=(time.perf_counter() - t0) * 1000.0,
    )

