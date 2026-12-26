"""DuckDB 波形查询、6D 特征提取、时隙/墙钟对齐、字段物理分类与因果耦合时序提取（从 `waveform.py` 拆分）。"""

from __future__ import annotations

from collections import Counter
import datetime as dt
import math
import re
import statistics
from typing import Any

import duckdb

from ..cancel import OperationCancelledError, get_active_cancel_token
from ..reporting.chart_provenance import (
    PROVENANCE_COLS,
    build_provenance_select_exprs,
    extract_provenance_from_tuple,
    resolve_chart_file_map,
)
from .header_norm import sql_ident


def _parse_wall_utc_ms(date_str: Any, time_str: Any) -> int | None:
    if not time_str:
        return None
    ts = str(time_str).strip()
    if not ts:
        return None
    ds = str(date_str).strip() if date_str else "1970-01-01"
    if not ds or ds.lower() == "none":
        ds = "1970-01-01"
    for fmt in ("%Y/%m/%d %H:%M:%S.%f", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return int(round(dt.datetime.strptime(f"{ds} {ts}", fmt).replace(tzinfo=dt.timezone.utc).timestamp() * 1000))
        except ValueError:
            continue
    return None


def _fmt_wall_time(slot_val: int, anchor_slot: int | None, anchor_ms: int | None, scs_khz: int = 30) -> tuple[str, str]:
    """返回 (HH:MM:SS.mmm, YYYY/MM/DD HH:MM:SS.mmm)；若无墙钟锚点则返回相对时长。"""
    sps = max(1, scs_khz // 15)
    slot_ms = 1.0 / sps
    if anchor_slot is not None and anchor_ms is not None:
        ms = int(round(anchor_ms + (slot_val - anchor_slot) * slot_ms))
        d = dt.datetime.fromtimestamp(ms / 1000.0, tz=dt.timezone.utc)
        hms = d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"
        full = d.strftime("%Y/%m/%d ") + hms
        return hms, full
    rel = ((slot_val - (anchor_slot or 0)) * slot_ms) / 1000.0
    lbl = f"+{rel:.3f}s"
    return lbl, lbl


def _rank_values(vals: list[float]) -> list[float]:
    n = len(vals)
    indexed = sorted(enumerate(vals), key=lambda x: x[1])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and indexed[j + 1][1] == indexed[i][1]:
            j += 1
        avg_rank = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[indexed[k][0]] = avg_rank
        i = j + 1
    return ranks


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 3:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if dx < 1e-12 or dy < 1e-12:
        return None
    return round(num / (dx * dy), 4)


def spearman_corr(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) < 3 or len(xs) != len(ys):
        return None
    return _pearson(_rank_values(xs), _rank_values(ys))


def extract_6d_waveform_profile(
    con: duckdb.DuckDBPyConnection,
    metric: str,
    *,
    dataset_id: str | None = None,
) -> dict[str, Any]:
    """提取 6 维正交波形特征（支持按 cell_key 分小区提取，消除多小区交错拼接产生的跨小区伪抖动）。"""
    q = sql_ident(metric)
    where = f"dataset_id = '{dataset_id.replace(chr(39), chr(39)*2)}'" if dataset_id else "TRUE"
    cols_view = {str(r[0]) for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
    cell_sel = "CAST(cell_key AS VARCHAR)" if "cell_key" in cols_view else "'default_cell'"
    rows = con.execute(
        f"""
        SELECT {cell_sel} AS ck, radio_slot, {q}
        FROM v_l1_srs_valid
        WHERE ({where}) AND radio_slot IS NOT NULL
        ORDER BY radio_slot, file_row_id
        """
    ).fetchall()

    def _profile_pts(pts_raw: list[tuple[float, float]], total_cnt: int) -> dict[str, Any]:
        n_c = len(pts_raw)
        if n_c == 0:
            return {"sample_count": 0, "missing_ratio": 1.0}
        slots_c = [p[0] for p in pts_raw]
        vals_c = [p[1] for p in pts_raw]
        svals_c = sorted(vals_c)

        def _pct_c(p: float) -> float:
            idx = min(n_c - 1, max(0, int(round(p * (n_c - 1)))))
            return svals_c[idx]

        mean_c = sum(vals_c) / n_c
        p10_c, p25_c, p50_c, p75_c, p95_c = _pct_c(0.10), _pct_c(0.25), _pct_c(0.50), _pct_c(0.75), _pct_c(0.95)
        iqr_c = p75_c - p25_c
        diffs_c = [abs(vals_c[i] - vals_c[i - 1]) for i in range(1, n_c)]
        mad_c = sum(diffs_c) / len(diffs_c) if diffs_c else 0.0
        ms_c = sum(slots_c) / n_c
        denom_c = sum((s - ms_c) ** 2 for s in slots_c)
        slope_c = (
            (sum((s - ms_c) * (v - mean_c) for s, v in zip(slots_c, vals_c)) / denom_c) * 1000.0
            if denom_c > 1e-9
            else 0.0
        )
        spike_c = sum(1 for v in vals_c if v > p95_c or v < p10_c)
        return {
            "sample_count": n_c,
            "missing_ratio": round((total_cnt - n_c) / max(1, total_cnt), 4),
            "level_mean": round(mean_c, 4),
            "level_p50": round(p50_c, 4),
            "min": round(svals_c[0], 4),
            "max": round(svals_c[-1], 4),
            "spike_p10": round(p10_c, 4),
            "spike_p95": round(p95_c, 4),
            "spike_ratio": round(spike_c / n_c, 4),
            "drift_slope_per_1k_slot": round(slope_c, 4),
            "jitter_mean_abs_diff": round(mad_c, 4),
            "dispersion_iqr": round(iqr_c, 4),
        }

    total = len(rows)
    valid_all: list[tuple[float, float]] = []
    by_cell_pts: dict[str, list[tuple[float, float]]] = {}
    by_cell_tot: dict[str, int] = {}
    for r in rows:
        ck = str(r[0] or "default_cell")
        by_cell_tot[ck] = by_cell_tot.get(ck, 0) + 1
        if r[2] is not None:
            fv = float(r[2])
            if math.isfinite(fv):
                pt = (float(r[1]), fv)
                valid_all.append(pt)
                by_cell_pts.setdefault(ck, []).append(pt)

    if not valid_all:
        return {"metric": metric, "sample_count": 0, "missing_ratio": 1.0}

    prof_all = _profile_pts(valid_all, total)
    prof_all["metric"] = metric

    if len(by_cell_pts) >= 2:
        by_cell_out: dict[str, dict[str, Any]] = {}
        jitter_num = 0.0
        jitter_den = 0
        for ck in sorted(by_cell_pts.keys())[:10]:
            cp = _profile_pts(by_cell_pts[ck], by_cell_tot.get(ck, len(by_cell_pts[ck])))
            cp["cell_key"] = ck
            by_cell_out[ck] = cp
            if cp.get("sample_count", 0) >= 2 and cp.get("jitter_mean_abs_diff") is not None:
                w = int(cp["sample_count"]) - 1
                jitter_num += float(cp["jitter_mean_abs_diff"]) * w
                jitter_den += w
        if jitter_den > 0:
            # 用同小区内加权一阶差分取代跨小区交错伪抖动
            prof_all["jitter_mean_abs_diff"] = round(jitter_num / jitter_den, 4)
        prof_all["by_cell"] = by_cell_out

    return prof_all


def _row_wall_time(
    rec: dict[str, Any],
    *,
    sec_first_slot: dict[tuple[str, str, str], int],
    global_anchor_slot: int | None,
    global_anchor_ms: int | None,
    scs_khz: int,
) -> tuple[str, str]:
    """优先锚定当前行真实 uwTime（避免跨 domain_id 缺口漂移），秒内毫秒由同秒首 slot 偏移推算。"""
    sps = max(1, scs_khz // 15)
    slot_ms = 1.0 / sps
    wt = rec.get("uw_time")
    wd = rec.get("uw_date")
    if wt:
        base_ms = _parse_wall_utc_ms(wd, wt)
        if base_ms is not None:
            sec_key = (rec["domain_id"], str(wd or ""), str(wt))
            f_slot = sec_first_slot.get(sec_key, rec["radio_slot"])
            offset_ms = max(0.0, min(999.0, (rec["radio_slot"] - f_slot) * slot_ms))
            # 若全文件只有一个 uwTime 秒，退回与图表对齐的整帧锚点偏移，保持与图表毫秒完全一致
            if len(sec_first_slot) <= 1 and global_anchor_slot is not None and global_anchor_ms is not None:
                return _fmt_wall_time(rec["radio_slot"], global_anchor_slot, global_anchor_ms, scs_khz)
            d = dt.datetime.fromtimestamp((base_ms + offset_ms) / 1000.0, tz=dt.timezone.utc)
            hms = d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"
            full = (f"{wd} " if wd else "") + hms
            return hms, full
    return _fmt_wall_time(rec["radio_slot"], global_anchor_slot, global_anchor_ms, scs_khz)


def _metric_changepoint_floors(metric: str, vals: list[float]) -> tuple[float, float]:
    """返回 (min_abs_step, min_global_std) 物理最小台阶下限，防止平稳小区小幅高斯底噪触发伪变点。"""
    m_low = (metric or "").strip().lower()
    if m_low in {
        "srsuenidb",
        "usrrsrp",
        "presinr",
        "postsinr",
        "presinruecurr",
        "instbfsinrgain",
        "icaftercombnidb",
        "icbeforecombnidb",
        "userlevelrsrp",
        "userlevelni",
    } or m_low.startswith(
        (
            "portfreqrsrpuser",
            "freqantni",
            "srsloccellniperseg",
            "instbfsinrgain",
            "beamlevelni",
        )
    ):
        return 2.5, 0.6
    if m_low in {"tavalue", "tacmd"}:
        return 5.0, 1.0
    if m_low in {"srsmaxtmdelay"}:
        return 3.0, 0.6
    if m_low in {"schrank", "schedrank", "surank", "uelayernum", "sellayernum"}:
        return 1.0, 0.2
    if m_low.startswith("bler") or m_low in {"dlbler", "ulbler", "tb0bler", "ibler"}:
        max_v = max(vals) if vals else 0.0
        return (5.0 if max_v > 1.5 else 0.05), 0.0
    return 0.0, 0.0


def _check_cancel() -> None:
    tok = get_active_cancel_token()
    if tok is not None:
        tok.check()


def _sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _clean_discrete_val(v: Any) -> int | float | str | None:
    if v is None:
        return None
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, (int, float)):
        if not math.isfinite(float(v)):
            return None
        if abs(float(v) - round(float(v))) < 1e-6:
            return int(round(float(v)))
        return round(float(v), 4)
    return str(v)


_NON_METRIC_COORD_COLS = {
    "record_id",
    "file_row_id",
    "file_id",
    "dataset_id",
    "cell_key",
    "segment_id",
    "domain_id",
    "radio_slot",
    "slot_in_frame",
    "scs_khz",
    "role_arm",
    "alias_label",
    "uwTtiCnt1",
    "uwDate",
    "uwTime",
    "frmNum",
    "subFrmNum",
    "slotId",
    "symIdx",
    "crnti",
    "ue_id",
    "cell_id",
    "timestamp",
    "sfn",
    "slot",
    "subframe",
    "frame_seq",
    "logicCellId",
    "l2PhyCellInst",
    "domainFlag",
    "resourceId",
    "is_filled",
    "flow_status",
    "csv_structure_status",
    "srsSpfSwitch_is_filled",
    "spfPreSinrThd_is_filled",
    "spfPreSinr3D4DThd_is_filled",
}

# T3 物理量显式白名单：即使列名含 Id/Idx/Time 子串也属于真实无线物理/配置维度，严禁误杀
_PHYSICAL_ALLOWLIST = {
    "pdpMaxStrongPathIdx",
    "bwpId",
    "srsMaxTmDelay",
    "srsMaxTmDelayDiff",
    "ucTimeChnCorrThld",
    "timeFreqMeasSelDl",
    "timeFreqMeasSelUl",
    "srsPpdTimeDomianNiFlag",
    "taValue",
    "usrRsrp",
    "srsUeNiDb",
    "preSinr",
    "preSinrUeCurr",
    "srsDopplerFreq",
    "freqUserRbNum",
    "freqUserRbStart",
}

_NON_PHYSICAL_TLV_LEN_RE = re.compile(
    r"(?:^tlv\d*_.*|_(?:len|lenth|length|tag|slot|rsv\d*)$"
    r"|^(?:uwlenth|totallen|pdplen|rsrplen|noiselen|bestpmilen|rsv\d*)$"
    r"|(?:tlv|pkt|msg|buf|hdr|pdp|rsrp|noise|pmi|total|uw|dup\d+).*(?:len|lenth|length)$"
    r"|(?<![a-z])(?:rsv|reserve|reserved|padding|pad)\d*$)",
    re.IGNORECASE,
)
_NON_PHYSICAL_TIME_RE = re.compile(
    r"(?:updata?time|timestamp|systime|localtime|tick\d*$|subfrm|frmnum|frameid|slotid|tticnt|(?<![a-z])sfn$)",
    re.IGNORECASE,
)
_NON_PHYSICAL_ID_RE = re.compile(
    r"(?:chip.*(?:id|idx)|ueid|cellid|gnbid|usridxinchip|useridxinchip|instid|procid|taskid|coreid|crnti|(?<![a-z])rnti$)",
    re.IGNORECASE,
)
_NON_PHYSICAL_CNT_RE = re.compile(
    r"(?:(?:reset|sche|filter|rpt|report|tx|rx|msg|pkt|err|drop|buf|alloc|free|tti|frm|slot|subfrm|dup|tlv).*cnt\d*$"
    r"|seq\d*$|seqnum$|^(?:reset|filter|sche|rpt)cnt\d*$)",
    re.IGNORECASE,
)


def _catalog_is_mapped_field(catalog: Any | None, cname: str) -> bool:
    if catalog is None or not hasattr(catalog, "is_mapped_field"):
        return False
    try:
        return bool(
            catalog.is_mapped_field(cname, "l1_srs")
            or catalog.is_mapped_field(cname, "l2_537")
        )
    except TypeError:
        return bool(catalog.is_mapped_field(cname))


def _catalog_is_non_physical_field(catalog: Any | None, cname: str) -> bool:
    if catalog is None or not hasattr(catalog, "is_non_physical_field"):
        return False
    try:
        return bool(
            catalog.is_non_physical_field(cname, "l1_srs")
            or catalog.is_non_physical_field(cname, "l2_537")
        )
    except TypeError:
        return bool(catalog.is_non_physical_field(cname))


def _is_non_physical_column(cname: str, catalog: Any | None = None) -> bool:
    """多层非物理列过滤器（T3）：
    Layer 1: 系统坐标与填充标志硬黑名单；
    Layer 2: 显式物理白名单豁免（如 pdpMaxStrongPathIdx / bwpId / srsMaxTmDelay）；
    Layer 3: 动态读取 KnowledgeCatalog（识别 IDENTITY/TIME_COORD 或 [NON_PHYSICAL_METADATA]，支持外部 Code Agent 更新的 v1.yaml）；
    Layer 4: 协议 TLV/len/tag/rsv、时间戳拷贝、芯片/用户 ID 及单调调试计数器正则黑名单（保留 dbgAgcGain/postTaErr 等未映射物理列）。
    """
    if not cname or cname in _NON_METRIC_COORD_COLS or cname.endswith("_is_filled"):
        return True
    if cname in _PHYSICAL_ALLOWLIST:
        return False
    if catalog is not None:
        if _catalog_is_non_physical_field(catalog, cname):
            return True
        if _catalog_is_mapped_field(catalog, cname):
            return False
    if (
        _NON_PHYSICAL_TLV_LEN_RE.search(cname)
        or _NON_PHYSICAL_TIME_RE.search(cname)
        or _NON_PHYSICAL_ID_RE.search(cname)
        or _NON_PHYSICAL_CNT_RE.search(cname)
    ):
        return True
    return False


def _is_monotonic_clock_or_counter(ys: list[float]) -> bool:
    """统计兜底过滤：识别未命名规范的单调递增时钟/帧号/递增计数器列（防进入伴随物理因果链）。"""
    n = len(ys)
    if n < 12:
        return False
    n_dist = len(set(ys))
    if n_dist < max(6, int(0.40 * n)):
        return False
    sample_check = ys[: min(30, n)]
    if not all(abs(v - round(v)) < 1e-6 for v in sample_check):
        return False
    diffs = [ys[i] - ys[i - 1] for i in range(1, n)]
    non_dec = sum(1 for d in diffs if d >= 0.0)
    pos = sum(1 for d in diffs if d > 0.0)
    span = ys[-1] - ys[0]
    return (non_dec / len(diffs) >= 0.96) and (pos / len(diffs) >= 0.30) and (span >= max(10.0, 0.5 * n))


_PRIORITY_PHYSICAL_METRICS = [
    "usrRsrp",
    "srsUeNiDb",
    "preSinr",
    "preSinrUeCurr",
    "taValue",
    "srsMaxTmDelay",
    "srsMaxTmDelayDiff",
    "srsDopplerFreq",
    "freqUserRbNum",
    "freqUserRbStart",
    "srsPathLoss",
    "srsPower",
    "ueTxPower",
    "bwpId",
    "bwpReConfigFlag",
    "codeUsrSpfFlag",
    "ueLayerNum",
    "srsAntNum",
    "selLayerNum",
    "compFlag",
    "resourceDtxStatus",
    "userLevelRsrp",
    "userLevelNi",
    "srsSpfSwitch",
    "codeUsrSpfSw",
    "isAiranActInd",
    "spfModelType",
    "rhoHSpf",
]

_DISCRETE_NAME_RE = re.compile(
    r"(flag|mode|cfg|config|state|switch|reconfig|bwpid|layernum|antnum|algind|gaincalc|enflag|sw$)",
    re.IGNORECASE,
)

_DISCRETE_EXPLICIT_COLS = {
    "bwpId",
    "bwpReConfigFlag",
    "codeUsrSpfFlag",
    "ueLayerNum",
    "srsAntNum",
    "selLayerNum",
    "compFlag",
    "resourceDtxStatus",
    "srsSpfSwitch",
    "codeUsrSpfSw",
    "isAiranActInd",
    "spfModelType",
    "postSinrIrcFlag",
    "bfGainAlgInd",
    "isBfGainCalc",
    "spfFreqEnFlag",
    "spfFreqCdtEnFlag",
}

_FLAT_ARRAY_COL_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\[(\d+)\]$")
_PRIORITY_ARRAY_FAMILIES = [
    "cheReliaRho",
    "instBfSinrGain",
    "postSinrPerUe",
    "portFreqRsrpUser",
    "isRsrp",
    "freqAntNi",
]
_NUMERIC_TYPE_TOKENS = (
    "INT",
    "DOUBLE",
    "FLOAT",
    "DECIMAL",
    "REAL",
    "HUGEINT",
    "BIGINT",
    "SMALLINT",
    "TINYINT",
    "BOOL",
)


def _is_numeric_duckdb_type(ctype: str) -> bool:
    u = ctype.upper()
    if "[" in u or "LIST" in u or "ARRAY" in u or "STRUCT" in u or "MAP" in u:
        return False
    return any(tok in u for tok in _NUMERIC_TYPE_TOKENS)


def _aggregate_frame_medians(
    slots: list[int],
    vals: list[float | None],
    slots_per_frame: int,
) -> dict[int, float]:
    buckets: dict[int, list[float]] = {}
    for sl, v in zip(slots, vals):
        if v is None or not math.isfinite(v):
            continue
        f = int(sl) // slots_per_frame
        buckets.setdefault(f, []).append(float(v))
    return {f: float(statistics.median(vs)) for f, vs in buckets.items() if vs}


def _prescreen_numeric_columns(
    con: duckdb.DuckDBPyConnection,
    numeric_cols: list[str],
    *,
    anchor_metric: str,
    base_where: str,
    ev_slot: int | None,
    pre_lo: int | None,
    post_hi: int | None,
    chunk_size: int = 50,
) -> dict[str, dict[str, Any]]:
    """DuckDB 单遍（分块防 SQL 表达式过深）全列预筛：不截断候选列，动态识别活跃连续列与低基数离散列。"""
    q_anchor = sql_ident(anchor_metric)
    stats: dict[str, dict[str, Any]] = {}
    if not numeric_cols:
        return stats

    has_ev = ev_slot is not None and pre_lo is not None and post_hi is not None
    pre_cond = f"radio_slot >= {int(pre_lo)} AND radio_slot < {int(ev_slot)}" if has_ev else "FALSE"
    post_cond = f"radio_slot >= {int(ev_slot)} AND radio_slot <= {int(post_hi)}" if has_ev else "FALSE"

    for start in range(0, len(numeric_cols), chunk_size):
        _check_cancel()
        chunk = numeric_cols[start : start + chunk_size]
        exprs: list[str] = []
        for idx, col in enumerate(chunk):
            qc = f"TRY_CAST({sql_ident(col)} AS DOUBLE)"
            p = f"c{idx}"
            exprs.extend(
                [
                    f"COUNT({qc}) AS {p}_n",
                    f"MIN({qc}) AS {p}_min",
                    f"MAX({qc}) AS {p}_max",
                    f"COUNT(DISTINCT {qc}) AS {p}_nd",
                    f"STDDEV_POP({qc}) AS {p}_std",
                    f"CORR({qc}, TRY_CAST({q_anchor} AS DOUBLE)) AS {p}_corr",
                ]
            )
            if has_ev:
                exprs.extend(
                    [
                        f"AVG({qc}) FILTER (WHERE {pre_cond}) AS {p}_pre_avg",
                        f"STDDEV_POP({qc}) FILTER (WHERE {pre_cond}) AS {p}_pre_std",
                        f"AVG({qc}) FILTER (WHERE {post_cond}) AS {p}_post_avg",
                        f"MIN({qc}) FILTER (WHERE {post_cond}) AS {p}_post_min",
                        f"MAX({qc}) FILTER (WHERE {post_cond}) AS {p}_post_max",
                    ]
                )

        row = con.execute(
            f"""
            SELECT {", ".join(exprs)}
            FROM v_l1_srs_valid
            WHERE ({base_where}) AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
            """
        ).fetchone()
        if row is None:
            continue

        stride = 11 if has_ev else 6
        for idx, col in enumerate(chunk):
            off = idx * stride
            n_valid = int(row[off] or 0)
            c_min = float(row[off + 1]) if row[off + 1] is not None and math.isfinite(float(row[off + 1])) else None
            c_max = float(row[off + 2]) if row[off + 2] is not None and math.isfinite(float(row[off + 2])) else None
            n_dist = int(row[off + 3] or 0)
            all_std = float(row[off + 4]) if row[off + 4] is not None and math.isfinite(float(row[off + 4])) else 0.0
            corr_raw = row[off + 5]
            corr_val = float(corr_raw) if corr_raw is not None and math.isfinite(float(corr_raw)) else 0.0

            pre_avg = pre_std = post_avg = post_min = post_max = None
            z_pre = 0.0
            if has_ev:
                pre_avg = float(row[off + 6]) if row[off + 6] is not None and math.isfinite(float(row[off + 6])) else None
                pre_std = float(row[off + 7]) if row[off + 7] is not None and math.isfinite(float(row[off + 7])) else 0.0
                post_avg = float(row[off + 8]) if row[off + 8] is not None and math.isfinite(float(row[off + 8])) else None
                post_min = float(row[off + 9]) if row[off + 9] is not None and math.isfinite(float(row[off + 9])) else None
                post_max = float(row[off + 10]) if row[off + 10] is not None and math.isfinite(float(row[off + 10])) else None
                if pre_avg is not None and post_avg is not None:
                    span = (c_max - c_min) if (c_min is not None and c_max is not None) else 0.0
                    min_floor = 0.05 if (0.0 < span <= 2.0) else 0.5
                    denom = max(pre_std or 0.0, all_std * 0.25, min_floor)
                    avg_shift = abs(post_avg - pre_avg)
                    peak_shift = 0.0
                    if post_min is not None and post_max is not None:
                        peak_shift = max(abs(post_max - pre_avg), abs(post_min - pre_avg))
                    z_pre = max(avg_shift, 0.7 * peak_shift) / denom

            score = z_pre * 1.2 + abs(corr_val) * 3.0
            stats[col] = {
                "n_valid": n_valid,
                "c_min": c_min,
                "c_max": c_max,
                "n_distinct": n_dist,
                "all_std": all_std,
                "corr_val": corr_val,
                "pre_avg": pre_avg,
                "pre_std": pre_std,
                "post_avg": post_avg,
                "z_pre": round(z_pre, 4),
                "prescreen_score": round(score, 4),
            }
    return stats


def _autodetect_target_cell(
    con: duckdb.DuckDBPyConnection,
    anchor_metric: str,
    *,
    ds_where: str,
) -> str | None:
    """当未显式指定目标小区且存在多小区时，自动选择锚点指标变化幅度最显著的小区作为 target_cell。"""
    q_anchor = sql_ident(anchor_metric)
    rows = con.execute(
        f"""
        SELECT cell_key,
               COUNT(*) AS cnt,
               MIN(TRY_CAST({q_anchor} AS DOUBLE)) AS min_v,
               MAX(TRY_CAST({q_anchor} AS DOUBLE)) AS max_v,
               STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS std_v
        FROM v_l1_srs_valid
        WHERE ({ds_where}) AND cell_key IS NOT NULL AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
        GROUP BY cell_key
        HAVING COUNT(*) >= 4
        ORDER BY cell_key
        """
    ).fetchall()
    if not rows:
        return None
    if len(rows) == 1:
        return str(rows[0][0])

    ranked: list[tuple[float, float, int, str]] = []
    for r in rows:
        ck = str(r[0])
        cnt = int(r[1] or 0)
        mn = float(r[2]) if r[2] is not None else 0.0
        mx = float(r[3]) if r[3] is not None else 0.0
        sd = float(r[4]) if r[4] is not None and math.isfinite(float(r[4])) else 0.0
        ranked.append((mx - mn, sd, cnt, ck))
    ranked.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
    return ranked[0][3]


def _autodetect_peer_cell(
    con: duckdb.DuckDBPyConnection,
    anchor_metric: str,
    *,
    target_cell: str,
    ds_where: str,
    ev_slot: int | None,
    pre_lo: int | None,
    post_hi: int | None,
) -> str | None:
    """在同一时间窗内自动检出与 target_cell 共活跃且主指标相对平稳的对照小区 peer_cell。"""
    q_anchor = sql_ident(anchor_metric)
    has_ev = ev_slot is not None and pre_lo is not None and post_hi is not None
    t_lit = _sql_str(target_cell)

    if has_ev:
        rows = con.execute(
            f"""
            SELECT cell_key,
                   COUNT(*) AS cnt,
                   AVG(TRY_CAST({q_anchor} AS DOUBLE)) FILTER (WHERE radio_slot >= {int(pre_lo)} AND radio_slot < {int(ev_slot)}) AS pre_avg,
                   AVG(TRY_CAST({q_anchor} AS DOUBLE)) FILTER (WHERE radio_slot >= {int(ev_slot)} AND radio_slot <= {int(post_hi)}) AS post_avg,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) FILTER (WHERE radio_slot >= {int(ev_slot)} AND radio_slot <= {int(post_hi)}) AS post_std,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS all_std
            FROM v_l1_srs_valid
            WHERE ({ds_where}) AND cell_key IS NOT NULL AND cell_key != {t_lit}
              AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
            GROUP BY cell_key
            HAVING COUNT(*) >= 4
            """
        ).fetchall()
    else:
        rows = con.execute(
            f"""
            SELECT cell_key,
                   COUNT(*) AS cnt,
                   NULL AS pre_avg,
                   NULL AS post_avg,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS post_std,
                   STDDEV_POP(TRY_CAST({q_anchor} AS DOUBLE)) AS all_std
            FROM v_l1_srs_valid
            WHERE ({ds_where}) AND cell_key IS NOT NULL AND cell_key != {t_lit}
              AND radio_slot IS NOT NULL AND {q_anchor} IS NOT NULL
            GROUP BY cell_key
            HAVING COUNT(*) >= 4
            """
        ).fetchall()

    if not rows:
        return None

    best_cell: str | None = None
    best_key: tuple[float, int, str] | None = None
    for r in rows:
        ck = str(r[0])
        cnt = int(r[1] or 0)
        pre_a = float(r[2]) if r[2] is not None and math.isfinite(float(r[2])) else None
        post_a = float(r[3]) if r[3] is not None and math.isfinite(float(r[3])) else None
        p_std = float(r[4]) if r[4] is not None and math.isfinite(float(r[4])) else None
        a_std = float(r[5]) if r[5] is not None and math.isfinite(float(r[5])) else 0.0
        jump_mag = abs(post_a - pre_a) if (pre_a is not None and post_a is not None) else 0.0
        instability = jump_mag + (p_std if p_std is not None else a_std)
        # 越小越平稳；同平稳度优先样本数更多者
        cand_key = (instability, -cnt, ck)
        if best_key is None or cand_key < best_key:
            best_key = cand_key
            best_cell = ck
    return best_cell


def _detect_discrete_flips(
    con: duckdb.DuckDBPyConnection,
    *,
    candidates: list[str],
    prescreen: dict[str, dict[str, Any]],
    rows: list[tuple[Any, ...]],
    slots: list[int],
    slots_per_frame: int,
    ev_slot: int | None,
    ev_frame_seq: int | None,
    pre_win_slots: int,
    post_win_slots: int,
    avail_set: set[str],
    base_where: str,
) -> list[dict[str, Any]]:
    """扫描低基数/标志位/配置类列（含 crnti 瞬态检查），检测事件前后分布与模态翻转。"""
    if ev_slot is None or ev_frame_seq is None or not rows:
        return []

    cand_idx_map = {c: idx for idx, c in enumerate(candidates)}
    discrete_cols: list[tuple[str, bool]] = []  # (col_name, is_explicit_config_flag)
    seen: set[str] = set()

    for c in candidates:
        is_named_flag = bool(c in _DISCRETE_EXPLICIT_COLS or _DISCRETE_NAME_RE.search(c))
        nd = int((prescreen.get(c) or {}).get("n_distinct") or 0)
        n_val = int((prescreen.get(c) or {}).get("n_valid") or 0)
        if is_named_flag:
            discrete_cols.append((c, True))
            seen.add(c)
        elif 2 <= nd <= 12 and n_val >= 6:
            # 检查是否整数化/低基数状态列，避免误把极短连续小数列归类为离散翻转
            idx = cand_idx_map[c]
            sample_vals = [float(r[2 + idx]) for r in rows[:40] if r[2 + idx] is not None]
            if sample_vals and (
                all(abs(v - round(v)) < 1e-6 for v in sample_vals)
                or (n_val >= 16 and nd <= 8)
            ):
                discrete_cols.append((c, False))
                seen.add(c)

    def _eval_series(col_name: str, sl_vals: list[tuple[int, Any]], keep_if_unflipped: bool) -> dict[str, Any] | None:
        if len(sl_vals) < 4:
            return None
        pre_vals = [v for sl, v in sl_vals if ev_slot - pre_win_slots <= sl < ev_slot]
        post_vals = [v for sl, v in sl_vals if ev_slot <= sl <= ev_slot + post_win_slots]
        if not pre_vals:
            pre_vals = [v for sl, v in sl_vals if sl < ev_slot][-8:]
        if not post_vals:
            post_vals = [v for sl, v in sl_vals if sl >= ev_slot][:8]
        if not pre_vals or not post_vals:
            return None

        pre_cnt = Counter(pre_vals)
        post_cnt = Counter(post_vals)
        pre_mode, pre_mode_n = pre_cnt.most_common(1)[0]
        post_mode, post_mode_n = post_cnt.most_common(1)[0]
        pre_top_rate = round(pre_mode_n / len(pre_vals), 4)
        post_top_rate = round(post_mode_n / len(post_vals), 4)
        post_pre_mode_rate = post_cnt.get(pre_mode, 0) / len(post_vals)

        # 按帧聚合用于精确定位首次翻转帧
        frame_first_non_pre: int | None = None
        frame_near_pulse: int | None = None
        for sl, v in sl_vals:
            f_seq = int(sl) // slots_per_frame
            if v != pre_mode:
                if ev_frame_seq - 40 <= f_seq <= ev_frame_seq + 40 and frame_first_non_pre is None:
                    frame_first_non_pre = f_seq
                if ev_frame_seq - 15 <= f_seq <= ev_frame_seq + 15 and frame_near_pulse is None:
                    frame_near_pulse = f_seq

        mode_changed = pre_mode != post_mode
        rate_dropped = (pre_top_rate - post_pre_mode_rate) >= 0.20
        near_pulse = (pre_top_rate >= 0.90) and (frame_near_pulse is not None)
        flipped = bool(mode_changed or rate_dropped or near_pulse)

        if not flipped and not keep_if_unflipped:
            return None

        first_flip_frame: int | None = None
        lead_frames: int | None = None
        if flipped:
            first_flip_frame = frame_first_non_pre if (mode_changed or rate_dropped) else frame_near_pulse
            if first_flip_frame is None:
                for sl, v in sl_vals:
                    if v != pre_mode:
                        first_flip_frame = int(sl) // slots_per_frame
                        break
            if first_flip_frame is not None:
                lead_frames = int(ev_frame_seq - first_flip_frame)

        return {
            "metric": col_name,
            "pre_mode": pre_mode,
            "post_mode": post_mode,
            "pre_top_rate": pre_top_rate,
            "post_top_rate": post_top_rate,
            "flipped": flipped,
            "first_flip_frame_seq": first_flip_frame,
            "lead_frames": lead_frames,
        }

    flips: list[dict[str, Any]] = []
    for cname, is_explicit in discrete_cols:
        idx = cand_idx_map[cname]
        sl_vals = [
            (slots[i], _clean_discrete_val(rows[i][2 + idx]))
            for i in range(len(rows))
            if rows[i][2 + idx] is not None
        ]
        sl_vals = [(sl, v) for sl, v in sl_vals if v is not None]
        item = _eval_series(cname, sl_vals, keep_if_unflipped=is_explicit)
        if item is not None:
            flips.append(item)

    # 额外检查 crnti 重接入/切换翻转（不纳入连续伴随指标，仅服务于离散/重接入排查）
    if "crnti" in avail_set and "crnti" not in seen:
        try:
            crows = con.execute(
                f"""
                SELECT radio_slot, crnti
                FROM v_l1_srs_valid
                WHERE ({base_where}) AND radio_slot IS NOT NULL AND crnti IS NOT NULL
                ORDER BY radio_slot, file_row_id
                LIMIT 4000
                """
            ).fetchall()
            c_vals = [(int(r[0]), _clean_discrete_val(r[1])) for r in crows if r[1] is not None]
            c_vals = [(sl, v) for sl, v in c_vals if v is not None]
            c_item = _eval_series("crnti", c_vals, keep_if_unflipped=True)
            if c_item is not None:
                # T3 身份脱敏：保留 flipped/pre_top_rate/post_top_rate/lead_frames 供 H6 假说评估，屏蔽原始临时标识防泄露
                c_item["pre_mode"] = "[REDACTED_ID]" if c_item.get("pre_mode") is not None else None
                c_item["post_mode"] = "[REDACTED_ID]" if c_item.get("post_mode") is not None else None
                c_item["identity_redacted"] = True
                flips.append(c_item)
        except OperationCancelledError:
            raise
        except Exception:
            pass

    prio = {m: i for i, m in enumerate(["bwpReConfigFlag", "bwpId", "codeUsrSpfFlag", "ueLayerNum", "srsAntNum", "crnti"])}
    flips.sort(
        key=lambda x: (
            0 if x["flipped"] else 1,
            abs(x["lead_frames"]) if x["lead_frames"] is not None else 9999,
            prio.get(x["metric"], 99),
            x["metric"],
        )
    )
    return flips[:16]


def _compute_did_comparison(
    con: duckdb.DuckDBPyConnection,
    *,
    did_metrics: list[str],
    target_cell: str,
    peer_cell: str,
    ds_where: str,
    target_rows: list[tuple[Any, ...]],
    target_slots: list[int],
    cand_idx_map: dict[str, int],
    slots_per_frame: int,
    ev_slot: int | None,
    pre_win_slots: int,
    post_win_slots: int,
) -> tuple[list[dict[str, Any]], dict[str, dict[int, float]]]:
    """双小区差分对照 (Difference-in-Differences)，区分 cell_exclusive_jump / common_drift_threshold_gap / common_drift_no_gap。"""
    if not did_metrics or ev_slot is None:
        return [], {}

    _check_cancel()
    p_lit = _sql_str(peer_cell)
    sel_cols = ["radio_slot"] + [
        f"TRY_CAST({sql_ident(c)} AS DOUBLE) AS {sql_ident('__p_' + str(i))}"
        for i, c in enumerate(did_metrics)
    ]
    peer_rows = con.execute(
        f"""
        SELECT {", ".join(sel_cols)}
        FROM v_l1_srs_valid
        WHERE ({ds_where}) AND cell_key = {p_lit} AND radio_slot IS NOT NULL
        ORDER BY radio_slot, file_row_id
        LIMIT 8000
        """
    ).fetchall()
    if not peer_rows:
        return [], {}

    peer_slots = [int(r[0]) for r in peer_rows]
    peer_frame_series: dict[str, dict[int, float]] = {}
    did_items: list[dict[str, Any]] = []

    for p_idx, m in enumerate(did_metrics):
        t_idx = cand_idx_map.get(m)
        if t_idx is None:
            continue

        t_pre: list[float] = []
        t_post: list[float] = []
        t_all: list[float] = []
        for i, r in enumerate(target_rows):
            v = r[2 + t_idx]
            if v is None:
                continue
            fv = float(v)
            if not math.isfinite(fv):
                continue
            t_all.append(fv)
            sl = target_slots[i]
            if ev_slot - pre_win_slots <= sl < ev_slot:
                t_pre.append(fv)
            elif ev_slot <= sl <= ev_slot + post_win_slots:
                t_post.append(fv)
        if not t_pre:
            t_pre = [float(target_rows[i][2 + t_idx]) for i in range(len(target_rows)) if target_slots[i] < ev_slot and target_rows[i][2 + t_idx] is not None][-8:]
        if not t_post:
            t_post = [float(target_rows[i][2 + t_idx]) for i in range(len(target_rows)) if target_slots[i] >= ev_slot and target_rows[i][2 + t_idx] is not None][:8]

        p_pre: list[float] = []
        p_post: list[float] = []
        p_all: list[float] = []
        p_vals_raw: list[float | None] = []
        for i, r in enumerate(peer_rows):
            v = r[1 + p_idx]
            if v is None or not math.isfinite(float(v)):
                p_vals_raw.append(None)
                continue
            fv = float(v)
            p_vals_raw.append(fv)
            p_all.append(fv)
            sl = peer_slots[i]
            if ev_slot - pre_win_slots <= sl < ev_slot:
                p_pre.append(fv)
            elif ev_slot <= sl <= ev_slot + post_win_slots:
                p_post.append(fv)
        if not p_pre:
            p_pre = [float(peer_rows[i][1 + p_idx]) for i in range(len(peer_rows)) if peer_slots[i] < ev_slot and peer_rows[i][1 + p_idx] is not None][-8:]
        if not p_post:
            p_post = [float(peer_rows[i][1 + p_idx]) for i in range(len(peer_rows)) if peer_slots[i] >= ev_slot and peer_rows[i][1 + p_idx] is not None][:8]

        peer_frame_series[m] = _aggregate_frame_medians(peer_slots, p_vals_raw, slots_per_frame)

        if not t_pre or not t_post or not p_pre or not p_post:
            continue

        t_pre_v = float(statistics.median(t_pre))
        p_pre_v = float(statistics.median(p_pre))
        t_post_med = float(statistics.median(t_post))
        p_post_med = float(statistics.median(p_post))

        # 兼顾瞬态尖峰与平台阶跃：若目标小区后窗前段存在更显著瞬态响应，双小区同口径取近窗极值
        t_near = t_post[:4]
        t_near_peak = max(t_near, key=lambda x: abs(x - t_pre_v))
        use_near = abs(t_near_peak - t_pre_v) > abs(t_post_med - t_pre_v) * 1.35
        if use_near:
            t_post_v = float(t_near_peak)
            p_near = p_post[:4]
            p_post_v = float(max(p_near, key=lambda x: abs(x - p_pre_v)))
        else:
            t_post_v = t_post_med
            p_post_v = p_post_med

        t_delta = t_post_v - t_pre_v
        p_delta = p_post_v - p_pre_v
        did_delta = t_delta - p_delta
        pre_gap = t_pre_v - p_pre_v
        post_gap = t_post_v - p_post_v

        pooled = t_all + p_all
        pooled_std = statistics.pstdev(pooled) if len(pooled) >= 2 else 0.0
        scale = max(abs(t_pre_v), abs(p_pre_v), 1.0)
        small_scale = (max(pooled) - min(pooled)) <= 2.0 and scale <= 2.0
        min_move = max(0.05 if small_scale else 0.5, 0.25 * pooled_std)
        gap_thr = max(0.10 if small_scale else 1.5, 0.35 * pooled_std)

        same_dir = (t_delta * p_delta) > 0
        if abs(t_delta) >= min_move and (
            (not same_dir)
            or abs(p_delta) <= 0.35 * abs(t_delta)
            or (abs(did_delta) >= 0.65 * abs(t_delta) and abs(t_delta) >= 2.0 * max(abs(p_delta), 1e-6))
        ):
            pattern = "cell_exclusive_jump"
        elif same_dir and abs(t_delta) >= min_move and abs(p_delta) >= 0.35 * abs(t_delta) and (
            abs(pre_gap) >= gap_thr or abs(post_gap) >= gap_thr
        ):
            pattern = "common_drift_threshold_gap"
        elif (abs(pre_gap) >= gap_thr or abs(post_gap) >= gap_thr) and (
            abs(t_delta) >= 0.5 * min_move and abs(p_delta) >= 0.5 * min_move and same_dir
        ):
            pattern = "common_drift_threshold_gap"
        else:
            pattern = "common_drift_no_gap"

        did_items.append(
            {
                "metric": m,
                "target_cell": target_cell,
                "peer_cell": peer_cell,
                "target_pre": round(t_pre_v, 4),
                "target_post": round(t_post_v, 4),
                "target_delta": round(t_delta, 4),
                "peer_pre": round(p_pre_v, 4),
                "peer_post": round(p_post_v, 4),
                "peer_delta": round(p_delta, 4),
                "did_delta": round(did_delta, 4),
                "pre_gap": round(pre_gap, 4),
                "post_gap": round(post_gap, 4),
                "did_pattern": pattern,
            }
        )

    pat_rank = {"cell_exclusive_jump": 0, "common_drift_threshold_gap": 1, "common_drift_no_gap": 2}
    did_items.sort(
        key=lambda x: (
            pat_rank.get(x["did_pattern"], 9),
            -(abs(x["did_delta"]) + max(abs(x["pre_gap"]), abs(x["post_gap"])) + abs(x["target_delta"])),
        )
    )
    return did_items, peer_frame_series


def _scan_array_metric_changes(
    con: duckdb.DuckDBPyConnection,
    *,
    target_cell: str | None,
    peer_cell: str | None,
    ds_where: str,
    ev_slot: int | None,
    pre_lo: int | None,
    post_hi: int | None,
    avail_set: set[str],
    focus_arrays: list[str] | None = None,
) -> list[dict[str, Any]]:
    """数组族事件前后切片对比：同时兼容 v_l1_srs_arrays（宽表 LIST 列 / 长表 metric_name）及主表扁平数组列 family[idx]。"""
    if ev_slot is None or pre_lo is None or post_hi is None:
        return []

    _check_cancel()
    focus_set = {f.strip() for f in (focus_arrays or []) if f and f.strip()}
    results: list[dict[str, Any]] = []
    seen_families: set[str] = set()

    cells_filter = [c for c in (target_cell, peer_cell) if c]
    cell_in_sql = ", ".join(_sql_str(c) for c in cells_filter)
    cell_cond = f"m.cell_key IN ({cell_in_sql})" if cells_filter else "TRUE"
    win_cond = f"m.radio_slot >= {int(pre_lo)} AND m.radio_slot <= {int(post_hi)}"

    # 1. 检查 v_l1_srs_arrays 是否存在
    arr_desc: list[tuple[Any, ...]] = []
    try:
        arr_desc = con.execute("DESCRIBE v_l1_srs_arrays").fetchall()
    except OperationCancelledError:
        raise
    except Exception:
        arr_desc = []

    if arr_desc:
        arr_cols = {str(r[0]): str(r[1]).upper() for r in arr_desc}
        # 形态 A：长表 (metric_name, element_idx/idx, val/value)
        if "metric_name" in arr_cols:
            val_col = next((c for c in ("val", "value", "metric_value", "elem_val") if c in arr_cols), None)
            idx_col = next((c for c in ("elem_idx", "element_idx", "idx", "element_index") if c in arr_cols), None)
            if val_col is not None:
                has_cell = "cell_key" in arr_cols
                has_slot = "radio_slot" in arr_cols
                if has_cell and has_slot:
                    from_sql = "v_l1_srs_arrays a"
                    c_expr = "a.cell_key"
                    s_expr = "a.radio_slot"
                    c_where = f"a.cell_key IN ({cell_in_sql})" if cells_filter else "TRUE"
                    w_where = f"a.radio_slot >= {int(pre_lo)} AND a.radio_slot <= {int(post_hi)}"
                elif "record_id" in arr_cols:
                    from_sql = "v_l1_srs_valid m JOIN v_l1_srs_arrays a USING (record_id)"
                    c_expr = "m.cell_key"
                    s_expr = "m.radio_slot"
                    c_where = cell_cond
                    w_where = win_cond
                else:
                    from_sql = ""
                    c_expr = s_expr = c_where = w_where = ""

                if from_sql:
                    idx_expr = f"CAST(a.{sql_ident(idx_col)} AS INTEGER)" if idx_col else "0"
                    q_val = f"TRY_CAST(a.{sql_ident(val_col)} AS DOUBLE)"
                    try:
                        qrows = con.execute(
                            f"""
                            SELECT a.metric_name,
                                   {c_expr} AS ck,
                                   CASE WHEN {s_expr} < {int(ev_slot)} THEN 'pre' ELSE 'post' END AS phase,
                                   {idx_expr} AS e_idx,
                                   AVG({q_val}) AS avg_v,
                                   STDDEV_POP({q_val}) AS std_v,
                                   COUNT({q_val}) AS cnt
                            FROM {from_sql}
                            WHERE ({c_where}) AND ({w_where})
                              AND {q_val} IS NOT NULL
                              AND {q_val} NOT IN (-32768.0, 32767.0, 65535.0)
                            GROUP BY a.metric_name, ck, phase, e_idx
                            """
                        ).fetchall()
                        by_fam: dict[str, list[tuple[Any, ...]]] = {}
                        for qr in qrows:
                            by_fam.setdefault(str(qr[0]), []).append(qr[1:])
                        for fam, frows in by_fam.items():
                            item = _build_array_change_item(
                                fam,
                                frows,
                                source="v_l1_srs_arrays",
                                target_cell=target_cell,
                                peer_cell=peer_cell,
                            )
                            if item is not None:
                                results.append(item)
                                seen_families.add(fam)
                    except OperationCancelledError:
                        raise
                    except Exception:
                        pass
        else:
            # 形态 B：生产 ETL 宽表 (record_id, dataset_id, ..., <family> FLOAT[]/DOUBLE[]/LIST)
            list_cols = [
                cname
                for cname, ctype in arr_cols.items()
                if cname not in ("record_id", "dataset_id", "file_id", "file_row_id")
                and ("[" in ctype or "LIST" in ctype or "ARRAY" in ctype)
            ]
            # 优先扫描 focus_arrays + 高优先级物理数组族，其余按名称扫描（上限 16 族）
            ordered_arr = [c for c in list_cols if c in focus_set]
            ordered_arr.extend(c for c in _PRIORITY_ARRAY_FAMILIES if c in list_cols and c not in ordered_arr)
            ordered_arr.extend(c for c in sorted(list_cols) if c not in ordered_arr)

            for ac in ordered_arr[:16]:
                _check_cancel()
                q_ac = sql_ident(ac)
                try:
                    qrows = con.execute(
                        f"""
                        WITH exploded AS (
                            SELECT m.cell_key AS ck,
                                   CASE WHEN m.radio_slot < {int(ev_slot)} THEN 'pre' ELSE 'post' END AS phase,
                                   UNNEST(a.{q_ac}) AS val,
                                   UNNEST(range(0, len(a.{q_ac}))) AS e_idx
                            FROM v_l1_srs_valid m
                            JOIN v_l1_srs_arrays a USING (record_id)
                            WHERE ({ds_where.replace('dataset_id', 'm.dataset_id')})
                              AND ({cell_cond}) AND ({win_cond})
                              AND a.{q_ac} IS NOT NULL AND len(a.{q_ac}) > 0
                        )
                        SELECT ck, phase, e_idx,
                               AVG(TRY_CAST(val AS DOUBLE)) AS avg_v,
                               STDDEV_POP(TRY_CAST(val AS DOUBLE)) AS std_v,
                               COUNT(val) AS cnt
                        FROM exploded
                        WHERE val IS NOT NULL
                          AND TRY_CAST(val AS DOUBLE) NOT IN (-32768.0, 32767.0, 65535.0)
                        GROUP BY ck, phase, e_idx
                        """
                    ).fetchall()
                    item = _build_array_change_item(
                        ac,
                        qrows,
                        source="v_l1_srs_arrays",
                        target_cell=target_cell,
                        peer_cell=peer_cell,
                    )
                    if item is not None:
                        results.append(item)
                        seen_families.add(ac)
                except OperationCancelledError:
                    raise
                except Exception:
                    continue

    # 2. 补充检查主表扁平短数组列（如 cheReliaRho[0..1], instBfSinrGain[0..1], portFreqRsrpUser[0..3]）
    flat_fams: dict[str, list[tuple[int, str]]] = {}
    for col in avail_set:
        m_flat = _FLAT_ARRAY_COL_RE.match(col)
        if not m_flat:
            continue
        fam, idx_s = m_flat.group(1), int(m_flat.group(2))
        if fam in seen_families:
            continue
        flat_fams.setdefault(fam, []).append((idx_s, col))

    ordered_flat = [f for f in flat_fams if f in focus_set]
    ordered_flat.extend(f for f in _PRIORITY_ARRAY_FAMILIES if f in flat_fams and f not in ordered_flat)
    ordered_flat.extend(f for f in sorted(flat_fams) if f not in ordered_flat)

    for fam in ordered_flat[:10]:
        _check_cancel()
        members = sorted(flat_fams[fam], key=lambda x: x[0])[:16]
        if not members:
            continue
        union_parts = []
        for e_idx, col_name in members:
            qc = f"TRY_CAST(m.{sql_ident(col_name)} AS DOUBLE)"
            union_parts.append(
                f"SELECT m.cell_key AS ck, "
                f"CASE WHEN m.radio_slot < {int(ev_slot)} THEN 'pre' ELSE 'post' END AS phase, "
                f"{int(e_idx)} AS e_idx, {qc} AS val "
                f"FROM v_l1_srs_valid m "
                f"WHERE ({ds_where.replace('dataset_id', 'm.dataset_id')}) AND ({cell_cond}) AND ({win_cond}) "
                f"AND {qc} IS NOT NULL AND {qc} NOT IN (-32768.0, 32767.0, 65535.0)"
            )
        try:
            qrows = con.execute(
                f"""
                WITH u AS ({' UNION ALL '.join(union_parts)})
                SELECT ck, phase, e_idx, AVG(val) AS avg_v, STDDEV_POP(val) AS std_v, COUNT(val) AS cnt
                FROM u
                GROUP BY ck, phase, e_idx
                """
            ).fetchall()
            item = _build_array_change_item(
                fam,
                qrows,
                source="v_l1_srs_valid_flat",
                target_cell=target_cell,
                peer_cell=peer_cell,
            )
            if item is not None:
                results.append(item)
                seen_families.add(fam)
        except OperationCancelledError:
            raise
        except Exception:
            continue

    results.sort(
        key=lambda x: (
            0 if x["metric_name"] in focus_set else 1,
            -x["z_shift"],
            -(abs(x["did_delta"]) if x["did_delta"] is not None else abs(x["target_delta"] or 0.0)),
        )
    )
    return results[:10]


def _build_array_change_item(
    metric_name: str,
    qrows: list[tuple[Any, ...]],
    *,
    source: str,
    target_cell: str | None,
    peer_cell: str | None,
) -> dict[str, Any] | None:
    if not qrows:
        return None
    # qrows: (ck, phase, e_idx, avg_v, std_v, cnt)
    by_cell_elem: dict[tuple[str, int, str], tuple[float, float, int]] = {}
    all_elems: set[int] = set()
    for r in qrows:
        ck = str(r[0]) if r[0] is not None else ""
        phase = str(r[1])
        e_idx = int(r[2])
        if r[3] is None or not math.isfinite(float(r[3])):
            continue
        avg_v = float(r[3])
        std_v = float(r[4]) if r[4] is not None and math.isfinite(float(r[4])) else 0.0
        cnt = int(r[5] or 0)
        by_cell_elem[(ck, e_idx, phase)] = (avg_v, std_v, cnt)
        all_elems.add(e_idx)

    if not all_elems:
        return None

    def _agg_cell(ck_match: str | None) -> tuple[float | None, float | None, float]:
        pre_sum = pre_cnt = post_sum = post_cnt = 0.0
        stds: list[float] = []
        for (ck, _ei, ph), (av, sd, ct) in by_cell_elem.items():
            if ck_match is not None and ck != ck_match:
                continue
            if ph == "pre":
                pre_sum += av * ct
                pre_cnt += ct
                stds.append(sd)
            elif ph == "post":
                post_sum += av * ct
                post_cnt += ct
        pre_v = (pre_sum / pre_cnt) if pre_cnt > 0 else None
        post_v = (post_sum / post_cnt) if post_cnt > 0 else None
        pre_sd = (sum(stds) / len(stds)) if stds else 0.0
        return pre_v, post_v, pre_sd

    t_pre, t_post, t_pre_sd = _agg_cell(target_cell)
    if t_pre is None or t_post is None:
        return None
    t_delta = t_post - t_pre
    t_rel = (t_delta / abs(t_pre)) if abs(t_pre) > 1e-6 else None

    p_pre = p_post = p_delta = did_delta = None
    if peer_cell is not None:
        p_pre, p_post, _ = _agg_cell(peer_cell)
        if p_pre is not None and p_post is not None:
            p_delta = p_post - p_pre
            did_delta = t_delta - p_delta

    top_elements: list[dict[str, Any]] = []
    for ei in sorted(all_elems):
        t_e_pre = by_cell_elem.get((target_cell or "", ei, "pre"))
        t_e_post = by_cell_elem.get((target_cell or "", ei, "post"))
        if target_cell is None:
            # 单小区/未指定小区回退匹配任意 ck
            t_e_pre = next((v for (ck, e, ph), v in by_cell_elem.items() if e == ei and ph == "pre"), None)
            t_e_post = next((v for (ck, e, ph), v in by_cell_elem.items() if e == ei and ph == "post"), None)
        if t_e_pre is None or t_e_post is None:
            continue
        ed = t_e_post[0] - t_e_pre[0]
        p_ed = None
        if peer_cell is not None:
            pe_pre = by_cell_elem.get((peer_cell, ei, "pre"))
            pe_post = by_cell_elem.get((peer_cell, ei, "post"))
            if pe_pre is not None and pe_post is not None:
                p_ed = round(pe_post[0] - pe_pre[0], 4)
        top_elements.append(
            {
                "index": ei,
                "target_pre": round(t_e_pre[0], 4),
                "target_post": round(t_e_post[0], 4),
                "target_delta": round(ed, 4),
                "peer_delta": p_ed,
            }
        )
    top_elements.sort(key=lambda x: abs(x["target_delta"] or 0.0), reverse=True)

    scale_floor = 0.05 if max(abs(t_pre), abs(t_post)) <= 2.0 else max(0.5, abs(t_pre) * 0.03)
    denom = max(t_pre_sd, scale_floor)
    z_shift = round(abs(t_delta) / denom, 3)

    return {
        "metric_name": metric_name,
        "source": source,
        "target_pre": round(t_pre, 4),
        "target_post": round(t_post, 4),
        "target_delta": round(t_delta, 4),
        "target_rel_change": round(t_rel, 4) if t_rel is not None else None,
        "peer_pre": round(p_pre, 4) if p_pre is not None else None,
        "peer_post": round(p_post, 4) if p_post is not None else None,
        "peer_delta": round(p_delta, 4) if p_delta is not None else None,
        "did_delta": round(did_delta, 4) if did_delta is not None else None,
        "z_shift": z_shift,
        "top_elements": top_elements[:4],
    }


def extract_causal_coupling_series(
    con: duckdb.DuckDBPyConnection,
    primary_metric: str,
    target_cell: str | None,
    event_frame_seq: int | None,
    top_metrics: list[str],
    peer_cell: str | None = None,
    window_frames: int = 200,
    max_points: int = 600,
    threshold_info: dict[str, Any] | list[dict[str, Any]] | None = None,
    *,
    dataset_id: str | None = None,
    scs_khz: int = 30,
    available_cols: set[str] | None = None,
    lead_lag_map: dict[str, dict[str, Any]] | None = None,
    did_map: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """提取图表就绪的双小区多指标同步帧对齐序列（供 chart_spec / orchestrator 直接渲染，零重复 SQL）。"""
    _check_cancel()
    slots_per_subframe = max(1, scs_khz // 15)
    slots_per_frame = 10 * slots_per_subframe

    desc_rows = con.execute("DESCRIBE v_l1_srs_valid").fetchall()
    all_view_cols = {str(r[0]) for r in desc_rows}
    avail_set = (set(available_cols) & all_view_cols) if available_cols is not None else set(all_view_cols)

    # 规范化 threshold_info（兼容 dict[metric, rule] / 单条 rule dict / list[rule]）
    thr_by_metric: dict[str, dict[str, Any]] = {}
    if isinstance(threshold_info, list):
        for r in threshold_info:
            if isinstance(r, dict) and r.get("metric"):
                thr_by_metric[str(r["metric"])] = dict(r)
    elif isinstance(threshold_info, dict):
        if "metric" in threshold_info and "threshold" in threshold_info:
            thr_by_metric[str(threshold_info["metric"])] = dict(threshold_info)
        else:
            for k, v in threshold_info.items():
                if isinstance(v, dict):
                    item = dict(v)
                    item.setdefault("metric", str(k))
                    thr_by_metric[str(k)] = item

    # 最多取 3 个有效伴随指标
    coupled_names: list[str] = []
    for m in top_metrics:
        if m and m != primary_metric and m in avail_set and m not in coupled_names:
            coupled_names.append(m)
        if len(coupled_names) >= 3:
            break

    all_metrics = [primary_metric] + coupled_names if primary_metric in avail_set else list(coupled_names)

    where_parts: list[str] = ["radio_slot IS NOT NULL"]
    if dataset_id:
        where_parts.append(f"dataset_id = {_sql_str(dataset_id)}")
    cells_list = [c for c in (target_cell, peer_cell) if c]
    if cells_list and "cell_key" in avail_set:
        where_parts.append("cell_key IN (" + ", ".join(_sql_str(c) for c in cells_list) + ")")

    # 校验并归一化 event_frame_seq（若调用方误传 radio_slot 则自动换算为 frame_seq）
    ev_f = int(event_frame_seq) if event_frame_seq is not None else None
    base_w = " AND ".join(where_parts)
    if ev_f is not None:
        mm_row = con.execute(
            f"SELECT MIN(radio_slot), MAX(radio_slot) FROM v_l1_srs_valid WHERE {base_w}"
        ).fetchone()
        if mm_row and mm_row[0] is not None and mm_row[1] is not None:
            min_f = int(mm_row[0]) // slots_per_frame
            max_f = int(mm_row[1]) // slots_per_frame
            if not (min_f <= ev_f <= max_f):
                cand_f = ev_f // slots_per_frame
                if min_f <= cand_f <= max_f:
                    ev_f = cand_f

    win_where = base_w
    if ev_f is not None and window_frames > 0:
        s_lo = max(0, (ev_f - int(window_frames)) * slots_per_frame)
        s_hi = (ev_f + int(window_frames) + 1) * slots_per_frame - 1
        cand_w = f"{base_w} AND radio_slot >= {s_lo} AND radio_slot <= {s_hi}"
        cnt_w = int(con.execute(f"SELECT COUNT(*) FROM v_l1_srs_valid WHERE {cand_w}").fetchone()[0])
        if cnt_w >= 4:
            win_where = cand_w

    cell_expr = "COALESCE(cell_key, 'default_cell')" if "cell_key" in avail_set else "'default_cell'"
    date_expr = "CAST(uwDate AS VARCHAR)" if "uwDate" in avail_set else "NULL"
    time_expr = "CAST(uwTime AS VARCHAR)" if "uwTime" in avail_set else "NULL"
    m_exprs = [f"TRY_CAST({sql_ident(m)} AS DOUBLE) AS {sql_ident('__m_' + str(i))}" for i, m in enumerate(all_metrics)]
    prov_exprs = ", ".join(build_provenance_select_exprs(avail_set))

    rows = con.execute(
        f"""
        SELECT {cell_expr} AS ck, radio_slot, {date_expr} AS wd, {time_expr} AS wt
               {(', ' + ', '.join(m_exprs)) if m_exprs else ''}, {prov_exprs}
        FROM v_l1_srs_valid
        WHERE {win_where}
        ORDER BY radio_slot, file_row_id
        LIMIT 20000
        """
    ).fetchall()

    # 提取墙钟锚点 + 按 (cell_key, frame_seq) 聚合中位数并同步保留对应原行 csv_times/pointers 溯源
    prov_start = 4 + len(all_metrics)
    prov_end = prov_start + len(PROVENANCE_COLS)
    cc_file_idx_map: dict[str, int] = {}
    min_slot: int | None = None
    first_wall_ref: tuple[int, int] | None = None
    sec_first_slot: dict[tuple[str, str], int] = {}
    frame_wall_rec: dict[int, tuple[int, str, str]] = {}
    buckets: dict[tuple[str, int, str], list[tuple[float, Any, Any]]] = {}
    frame_cell_prov: dict[tuple[str, int], tuple[Any, Any]] = {}
    all_frames_set: set[int] = set()

    for r in rows:
        ck = str(r[0])
        rs = int(r[1])
        wd = str(r[2]).strip() if r[2] is not None else ""
        wt = str(r[3]).strip() if r[3] is not None else ""
        f_seq = rs // slots_per_frame
        all_frames_set.add(f_seq)
        min_slot = rs if min_slot is None else min(min_slot, rs)
        if wt:
            sk = (wd, wt)
            if sk not in sec_first_slot or rs < sec_first_slot[sk]:
                sec_first_slot[sk] = rs
            if first_wall_ref is None:
                wms = _parse_wall_utc_ms(wd, wt)
                if wms is not None:
                    first_wall_ref = (rs, wms)
        if f_seq not in frame_wall_rec or (not frame_wall_rec[f_seq][2] and wt):
            frame_wall_rec[f_seq] = (rs, wd, wt)

        row_ct, row_ptr = (
            extract_provenance_from_tuple(r[prov_start:prov_end], cc_file_idx_map, fallback_slot=rs)
            if len(r) >= prov_end
            else (None, None)
        )
        if (ck, f_seq) not in frame_cell_prov:
            frame_cell_prov[(ck, f_seq)] = (row_ct, row_ptr)

        for i, m in enumerate(all_metrics):
            v = r[4 + i]
            if v is None:
                continue
            fv = float(v)
            if math.isfinite(fv):
                buckets.setdefault((ck, f_seq, m), []).append((fv, row_ct, row_ptr))

    slot_ms = 1.0 / slots_per_subframe
    anchor_slot = (min_slot // slots_per_frame) * slots_per_frame if min_slot is not None else None
    anchor_ms = (
        int(round(first_wall_ref[1] - (first_wall_ref[0] - anchor_slot) * slot_ms))
        if (first_wall_ref is not None and anchor_slot is not None)
        else None
    )

    def _frame_time_label(f_seq: int) -> str:
        rec = frame_wall_rec.get(f_seq)
        if rec is not None and rec[2]:
            rs_f, wd_f, wt_f = rec
            base_ms = _parse_wall_utc_ms(wd_f, wt_f)
            if base_ms is not None:
                if len(sec_first_slot) <= 1 and anchor_slot is not None and anchor_ms is not None:
                    return _fmt_wall_time(rs_f, anchor_slot, anchor_ms, scs_khz)[0]
                f_sl = sec_first_slot.get((wd_f, wt_f), rs_f)
                off_ms = max(0.0, min(999.0, (rs_f - f_sl) * slot_ms))
                d = dt.datetime.fromtimestamp((base_ms + off_ms) / 1000.0, tz=dt.timezone.utc)
                return d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"
        return _fmt_wall_time(f_seq * slots_per_frame, anchor_slot, anchor_ms, scs_khz)[0]

    sorted_frames = sorted(all_frames_set)
    # 若点数超出 max_points，执行保关键帧等步长降采样
    keep_frames: set[int] = set()
    if ev_f is not None and sorted_frames:
        nearest_ev = min(sorted_frames, key=lambda x: abs(x - ev_f))
        keep_frames.add(nearest_ev)

    # 预先收集阈值交叉与领先起偏帧以便降采样必保
    thr_cross_frames: dict[str, int | None] = {}
    for m in coupled_names:
        ti = thr_by_metric.get(m)
        if ti and ev_f is not None and ti.get("target_cross_lead_frames") is not None:
            cf = ev_f - int(ti["target_cross_lead_frames"])
            thr_cross_frames[m] = cf
            if sorted_frames:
                keep_frames.add(min(sorted_frames, key=lambda x: abs(x - cf)))
        elif lead_lag_map and m in lead_lag_map and lead_lag_map[m].get("onset_frame_seq") is not None:
            of = int(lead_lag_map[m]["onset_frame_seq"])
            if sorted_frames:
                keep_frames.add(min(sorted_frames, key=lambda x: abs(x - of)))

    if len(sorted_frames) > max(10, int(max_points)):
        stride = max(2, (len(sorted_frames) + int(max_points) - 1) // int(max_points))
        sampled = {sorted_frames[i] for i in range(0, len(sorted_frames), stride)}
        sampled.add(sorted_frames[-1])
        sampled |= keep_frames
        sorted_frames = sorted(sampled)

    eff_target_cell = target_cell or (str(rows[0][0]) if rows else None)
    eff_peer_cell = peer_cell if (peer_cell and peer_cell != eff_target_cell) else None

    def _med_series_with_prov(ck: str | None, m: str) -> tuple[list[float | None], list[Any], list[Any]]:
        if ck is None:
            return [], [], []
        vals_out: list[float | None] = []
        cts_out: list[Any] = []
        ptrs_out: list[Any] = []
        for f_seq in sorted_frames:
            recs = buckets.get((ck, f_seq, m))
            if not recs:
                vals_out.append(None)
                cts_out.append(None)
                ptrs_out.append(None)
            else:
                ordered = sorted(recs, key=lambda item: item[0])
                med_val = round(float(statistics.median([it[0] for it in ordered])), 4)
                rep = ordered[len(ordered) // 2]
                vals_out.append(med_val)
                cts_out.append(rep[1])
                ptrs_out.append(rep[2])
        return vals_out, cts_out, ptrs_out

    radio_slots_out = [int(f * slots_per_frame) for f in sorted_frames]
    time_labels_out = [_frame_time_label(f) for f in sorted_frames]
    bundle_t_cts = [frame_cell_prov.get((eff_target_cell, f), (None, None))[0] if eff_target_cell else None for f in sorted_frames]
    bundle_t_ptrs = [frame_cell_prov.get((eff_target_cell, f), (None, None))[1] if eff_target_cell else None for f in sorted_frames]
    bundle_p_cts = [frame_cell_prov.get((eff_peer_cell, f), (None, None))[0] for f in sorted_frames] if eff_peer_cell else []
    bundle_p_ptrs = [frame_cell_prov.get((eff_peer_cell, f), (None, None))[1] for f in sorted_frames] if eff_peer_cell else []

    def _nearest_idx(f_target: int | None) -> int | None:
        if f_target is None or not sorted_frames:
            return None
        return min(range(len(sorted_frames)), key=lambda i: abs(sorted_frames[i] - f_target))

    prim_t_vals, prim_t_cts, prim_t_ptrs = _med_series_with_prov(eff_target_cell, primary_metric)
    prim_p_vals, prim_p_cts, prim_p_ptrs = (
        _med_series_with_prov(eff_peer_cell, primary_metric) if eff_peer_cell else ([], [], [])
    )
    primary_series = {
        "metric": primary_metric,
        "target_cell": eff_target_cell,
        "peer_cell": eff_peer_cell,
        "target_values": prim_t_vals,
        "peer_values": prim_p_vals,
        "target_csv_times": prim_t_cts,
        "target_pointers": prim_t_ptrs,
        "peer_csv_times": prim_p_cts,
        "peer_pointers": prim_p_ptrs,
    }

    coupled_series: list[dict[str, Any]] = []
    markers: list[dict[str, Any]] = []

    ev_time_label: str | None = None
    if ev_f is not None:
        ev_idx = _nearest_idx(ev_f)
        ev_time_label = time_labels_out[ev_idx] if ev_idx is not None else _frame_time_label(ev_f)
        markers.append(
            {
                "kind": "primary_jump",
                "label": f"主指标跳变 ({primary_metric})",
                "metric": primary_metric,
                "frame_seq": ev_f,
                "radio_slot": ev_f * slots_per_frame,
                "time_label": ev_time_label,
                "x_index": ev_idx,
            }
        )

    lead_marker_added = False
    for m in coupled_names:
        ll = (lead_lag_map or {}).get(m) or {}
        dd = (did_map or {}).get(m) or {}
        ti = thr_by_metric.get(m)
        thr_payload: dict[str, Any] | None = None

        if ti is not None and ti.get("threshold") is not None:
            cf = thr_cross_frames.get(m)
            cf_idx = _nearest_idx(cf) if cf is not None else None
            cf_lbl = (
                time_labels_out[cf_idx]
                if cf_idx is not None
                else (_frame_time_label(cf) if cf is not None else None)
            )
            thr_payload = {
                "metric": m,
                "direction": str(ti.get("direction", "<")),
                "threshold": float(ti["threshold"]),
                "p_anomaly_triggered": ti.get("p_anomaly_triggered"),
                "p_anomaly_not_triggered": ti.get("p_anomaly_not_triggered"),
                "lift": ti.get("lift"),
                "target_crossed_before_event": bool(ti.get("target_crossed_before_event", False)),
                "target_cross_lead_frames": ti.get("target_cross_lead_frames"),
                "cross_frame_seq": cf,
                "cross_time_label": cf_lbl,
            }
            if (
                not lead_marker_added
                and cf is not None
                and ev_f is not None
                and cf < ev_f
                and cf_lbl is not None
            ):
                lead_f = int(ev_f - cf)
                markers.append(
                    {
                        "kind": "leading_threshold_cross",
                        "label": f"领先阈值触发 ({m} {thr_payload['direction']} {thr_payload['threshold']}, 提前{lead_f}帧)",
                        "metric": m,
                        "frame_seq": cf,
                        "radio_slot": cf * slots_per_frame,
                        "time_label": cf_lbl,
                        "x_index": cf_idx,
                        "lead_frames": lead_f,
                    }
                )
                lead_marker_added = True

        m_t_vals, m_t_cts, m_t_ptrs = _med_series_with_prov(eff_target_cell, m)
        m_p_vals, m_p_cts, m_p_ptrs = (
            _med_series_with_prov(eff_peer_cell, m) if eff_peer_cell else ([], [], [])
        )
        coupled_series.append(
            {
                "metric": m,
                "target_cell": eff_target_cell,
                "peer_cell": eff_peer_cell,
                "target_values": m_t_vals,
                "peer_values": m_p_vals,
                "target_csv_times": m_t_cts,
                "target_pointers": m_t_ptrs,
                "peer_csv_times": m_p_cts,
                "peer_pointers": m_p_ptrs,
                "temporal_role": ll.get("temporal_role"),
                "onset_lead_frames": ll.get("onset_lead_frames"),
                "did_pattern": dd.get("did_pattern"),
                "did_delta": dd.get("did_delta"),
                "threshold": thr_payload,
            }
        )

    # 若无阈值提前交叉标线，但有 LEADING 起偏指标，则补充 leading_onset 标线
    if not lead_marker_added and ev_f is not None and lead_lag_map:
        for m in coupled_names:
            ll = lead_lag_map.get(m) or {}
            if ll.get("temporal_role") == "LEADING" and ll.get("onset_frame_seq") is not None:
                of = int(ll["onset_frame_seq"])
                of_idx = _nearest_idx(of)
                of_lbl = time_labels_out[of_idx] if of_idx is not None else _frame_time_label(of)
                lead_f = int(ev_f - of)
                markers.append(
                    {
                        "kind": "leading_onset",
                        "label": f"领先起偏 ({m}, 提前{lead_f}帧)",
                        "metric": m,
                        "frame_seq": of,
                        "radio_slot": of * slots_per_frame,
                        "time_label": of_lbl,
                        "x_index": of_idx,
                        "lead_frames": lead_f,
                    }
                )
                break

    return {
        "primary_metric": primary_metric,
        "target_cell": eff_target_cell,
        "peer_cell": eff_peer_cell,
        "scs_khz": scs_khz,
        "slots_per_frame": slots_per_frame,
        "event_frame_seq": ev_f,
        "event_radio_slot": (ev_f * slots_per_frame) if ev_f is not None else None,
        "event_time_label": ev_time_label,
        "time_anchor_slot": anchor_slot,
        "time_anchor_epoch_ms": anchor_ms,
        "frame_seq": sorted_frames,
        "radio_slot": radio_slots_out,
        "time_labels": time_labels_out,
        "csv_times": bundle_t_cts,
        "pointers": bundle_t_ptrs,
        "peer_csv_times": bundle_p_cts,
        "peer_pointers": bundle_p_ptrs,
        "file_idx_map": dict(cc_file_idx_map),
        "file_map": resolve_chart_file_map(None, file_idx_map=cc_file_idx_map),
        "primary_series": primary_series,
        "coupled_series": coupled_series,
        "markers": markers,
    }
