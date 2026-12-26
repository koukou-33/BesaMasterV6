"""OPT-16: CRNTI 时空重叠度 <2ms 零 LLM 预画像与 UDT vs CDT 双向交叉核验模块。

纯 Python + DuckDB 窄列聚合实现（零 LLM、零 scipy/numpy、纯 JSON 原生返回）：
1. `profile_crnti_topology`: 单条轻量 CTE 聚合统计各 `crnti` 时间窗与同秒并发度，
   经精确 O(K log K) 扫描线计算 `crnti_time_overlap_ratio` 并判定四类数据拓扑：
   - `SINGLE_CRNTI`
   - `SEQUENTIAL_HANDOFF_SINGLE_UE`（真 UDT：单终端多 CRNTI 首尾接力）
   - `CONCURRENT_MULTI_UE`（真 CDT：多终端同时段/同秒并发重叠）
   - `DOMINANT_UE_WITH_BACKGROUND`（主终端/主接力链伴随少量局部背景并发终端）
2. `detect_user_single_ue_premise`: 提取用户显式 UDT/单终端声明或单数指代前提（支持否定词豁免与多用户词防误判）。
3. `evaluate_udt_cdt_crosscheck`: 将用户文本前提与数据实测拓扑进行双向交叉核验，
   输出 `UDT_CONFIRMED` / `PREMISE_CONFLICT_CDT` / `DOMINANT_WITH_BG` / `NEUTRAL` 策略指令。
4. `format_crnti_topology_brief`: 生成注入 Workspace Brief 的紧凑高信号 Markdown 摘要。
5. 反迎合横幅与 Critic 复用辅助函数（保持 `synthesizer_post.py` <= 2,490 行红线）。
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from ..data.header_norm import sql_ident
from ..schemas import sanitize_json_value

_EXPLICIT_UDT_SINGLE_UE_RE = re.compile(
    r"(?:(?<![A-Za-z0-9_])udt(?![A-Za-z0-9_])"
    r"|单用户拉网|单终端路测|单用户路测|单终端拉网"
    r"|单\s*ue(?![A-Za-z0-9_])|单终端|单用户"
    r"|同[一1]个?用户|同[一1]个?终端|按同一个)",
    re.IGNORECASE,
)

_SINGULAR_UE_PHRASE_RE = re.compile(
    r"(?:这个用户|该用户|该终端|这台终端|这台手机|此用户)",
    re.IGNORECASE,
)

_MULTI_UE_PHRASE_RE = re.compile(
    r"(?:每个用户|各个用户|各\s*crnti|所有用户|全网用户|按\s*crnti|每个\s*crnti"
    r"|多个用户|多用户|(?<![A-Za-z0-9_])cdt(?![A-Za-z0-9_]))",
    re.IGNORECASE,
)

_PREMISE_NEGATION_RE = re.compile(
    r"(?:不是|并非|非|不要当成|别当成|不属于|而不是|而非)\s*(?:一份|一个|纯)?$",
    re.IGNORECASE,
)

_CDT_PREMISE_BANNER_RE = re.compile(
    r"(?:(?<![A-Za-z0-9_])(?:udt|cdt)(?![A-Za-z0-9_])"
    r"|单用户|单终端|单\s*ue|多用户并发|同[一1]个?用户|同[一1]个?终端|并发\s*crnti)",
    re.IGNORECASE,
)


def _empty_topology(source_view: str | None = None) -> dict[str, Any]:
    return {
        "topology": "SINGLE_CRNTI",
        "distinct_crnti_cnt": 0,
        "crnti_time_overlap_ratio": 0.0,
        "concurrent_sec_ratio": 0.0,
        "max_concurrent_crntis_per_sec": 0,
        "dominant_crnti": None,
        "dominant_row_share": 0.0,
        "crnti_windows": [],
        "handoff_transitions": [],
        "source_view": source_view,
    }


def _ms_to_hms(ts_ms: float | None) -> str:
    if ts_ms is None:
        return ""
    try:
        total_sec = int(float(ts_ms) // 1000.0) % 86400
    except (TypeError, ValueError):
        return ""
    if total_sec < 0:
        return ""
    hh, rem = divmod(total_sec, 3600)
    mm, ss = divmod(rem, 60)
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


def _build_narrow_time_exprs(col_by_low: dict[str, str]) -> tuple[str | None, str, bool]:
    """根据原始 Parquet 列名构造零物化窄列时间戳表达式 `(ts_ms_expr, wall_hms_expr, is_epoch_ms)`。"""
    wall_col = col_by_low.get("wall_time_hms")
    uw_time_col = col_by_low.get("uwtime")
    uw_date_col = col_by_low.get("uwdate")

    if wall_col:
        wall_expr = f"NULLIF(TRIM(CAST(src.{sql_ident(wall_col)} AS VARCHAR)), '')"
    elif uw_time_col:
        tq = f"TRIM(CAST(src.{sql_ident(uw_time_col)} AS VARCHAR))"
        t_clean = (
            f"CASE WHEN CONTAINS({tq}, ' ') THEN SPLIT_PART({tq}, ' ', 2) ELSE {tq} END"
        )
        wall_expr = (
            f"CASE WHEN NULLIF({tq}, '') IS NOT NULL "
            f"THEN LPAD(SPLIT_PART({t_clean}, '.', 1), 8, '0') ELSE NULL END"
        )
    else:
        wall_expr = "CAST(NULL AS VARCHAR)"

    if "ts_epoch_ms" in col_by_low:
        return f"TRY_CAST(src.{sql_ident(col_by_low['ts_epoch_ms'])} AS DOUBLE)", wall_expr, True

    if "wall_time_ms" in col_by_low:
        return f"TRY_CAST(src.{sql_ident(col_by_low['wall_time_ms'])} AS DOUBLE)", wall_expr, True

    if uw_time_col:
        tq = f"TRIM(CAST(src.{sql_ident(uw_time_col)} AS VARCHAR))"
        t_clean = (
            f"CASE WHEN CONTAINS({tq}, ' ') THEN SPLIT_PART({tq}, ' ', 2) ELSE {tq} END"
        )
        tod_ms = (
            f"(CASE WHEN CONTAINS({t_clean}, ':') THEN "
            f"COALESCE(TRY_CAST(SPLIT_PART({t_clean}, ':', 1) AS DOUBLE), 0.0) * 3600000.0 "
            f"+ COALESCE(TRY_CAST(SPLIT_PART({t_clean}, ':', 2) AS DOUBLE), 0.0) * 60000.0 "
            f"+ COALESCE(TRY_CAST(SPLIT_PART({t_clean}, ':', 3) AS DOUBLE), 0.0) * 1000.0 "
            f"ELSE TRY_CAST({t_clean} AS DOUBLE) END)"
        )
        if uw_date_col:
            dq = f"REPLACE(TRIM(CAST(src.{sql_ident(uw_date_col)} AS VARCHAR)), '/', '-')"
            date_ms = (
                f"COALESCE("
                f"CAST(EPOCH(TRY_CAST({dq} AS DATE)) AS DOUBLE) * 1000.0, "
                f"CAST(EPOCH(TRY_STRPTIME({dq}, '%Y-%m-%d')) AS DOUBLE) * 1000.0, "
                f"0.0)"
            )
            return f"({date_ms} + {tod_ms})", wall_expr, True
        return tod_ms, wall_expr, True

    if "radio_slot" in col_by_low:
        rslot_q = sql_ident(col_by_low["radio_slot"])
        if "scs_khz" in col_by_low:
            scs_q = sql_ident(col_by_low["scs_khz"])
            slot_ms = (
                f"(CASE WHEN TRY_CAST(src.{scs_q} AS DOUBLE) > 0 "
                f"THEN 15.0 / TRY_CAST(src.{scs_q} AS DOUBLE) ELSE 0.5 END)"
            )
        else:
            slot_ms = "0.5"
        return f"(TRY_CAST(src.{rslot_q} AS DOUBLE) * {slot_ms})", wall_expr, False

    if "file_row_id" in col_by_low:
        return f"TRY_CAST(src.{sql_ident(col_by_low['file_row_id'])} AS DOUBLE)", wall_expr, False

    if "record_id" in col_by_low:
        return f"TRY_CAST(src.{sql_ident(col_by_low['record_id'])} AS DOUBLE)", wall_expr, False

    return None, wall_expr, False


def _sweep_line_overlap_ratio(intervals: list[tuple[float, float]]) -> tuple[float, float, float]:
    """精确 O(K log K) 扫描线计算 `(union_span_ms, overlap_span_ms, overlap_ratio)`。

    边界点处先处理结束事件 `-1` 再处理开始事件 `+1`，确保首尾恰好相接 `[a, b]` 与 `[b, c]` 的重叠时长为 0。
    """
    events: list[tuple[float, int]] = []
    for s, e in intervals:
        if e > s:
            events.append((s, 1))
            events.append((e, -1))
    if not events:
        return 0.0, 0.0, 0.0
    events.sort(key=lambda item: (item[0], item[1]))
    active = 0
    prev_t = events[0][0]
    union_ms = 0.0
    overlap_ms = 0.0
    for cur_t, delta in events:
        dt = cur_t - prev_t
        if dt > 0.0:
            if active >= 1:
                union_ms += dt
            if active >= 2:
                overlap_ms += dt
        active += delta
        prev_t = cur_t
    ratio = overlap_ms / max(union_ms, 1.0) if union_ms > 0.0 else 0.0
    return union_ms, overlap_ms, ratio


def _compute_main_chain_row_share(
    windows: list[dict[str, Any]],
    total_rows: int,
) -> float:
    """估算最大非重叠接力主链（或单一主 CRNTI）的行数占比，用于识别“主接力链 + 局部背景”。"""
    if not windows or total_rows <= 0:
        return 0.0
    by_rows = sorted(windows, key=lambda w: (-int(w["row_cnt"]), float(w["min_ts"])))
    selected: list[tuple[float, float]] = []
    chain_rows = 0
    for w in by_rows:
        s = float(w["min_ts"])
        e = float(w["max_ts"])
        dur = max(e - s, 1.0)
        conflicts = False
        for ps, pe in selected:
            ov = min(e, pe) - max(s, ps)
            if ov > 0.0:
                min_dur = max(min(dur, max(pe - ps, 1.0)), 1.0)
                if ov / min_dur >= 0.05 and ov > 2000.0:
                    conflicts = True
                    break
        if not conflicts:
            selected.append((s, e))
            chain_rows += int(w["row_cnt"])
    return chain_rows / max(total_rows, 1)


def _compute_minor_bg_span_ratio(
    windows: list[dict[str, Any]],
    dominant_crnti: str | None,
    union_span_ms: float,
) -> float:
    if not windows or dominant_crnti is None or union_span_ms <= 0.0:
        return 0.0
    bg_intervals = [
        (float(w["min_ts"]), float(w["max_ts"]))
        for w in windows
        if str(w["crnti"]) != str(dominant_crnti) and float(w["max_ts"]) > float(w["min_ts"])
    ]
    if not bg_intervals:
        return 0.0
    bg_union, _, _ = _sweep_line_overlap_ratio(bg_intervals)
    return bg_union / max(union_span_ms, 1.0)


def _extract_handoff_transitions(
    windows_by_time: list[dict[str, Any]],
    *,
    topology: str,
    limit: int = 12,
) -> list[dict[str, Any]]:
    if topology not in ("SEQUENTIAL_HANDOFF_SINGLE_UE", "DOMINANT_UE_WITH_BACKGROUND"):
        return []
    if len(windows_by_time) < 2:
        return []
    transitions: list[dict[str, Any]] = []
    prev = windows_by_time[0]
    for curr in windows_by_time[1:]:
        p_end = float(prev["max_ts"])
        c_start = float(curr["min_ts"])
        c_end = float(curr["max_ts"])
        if c_start >= p_end - 2000.0 and c_end >= p_end:
            transitions.append(
                {
                    "from_crnti": prev["crnti"],
                    "to_crnti": curr["crnti"],
                    "ts_epoch_ms": round(c_start, 3),
                    "wall_time_hms": str(curr.get("min_wall") or ""),
                }
            )
            prev = curr
            if len(transitions) >= limit:
                break
        elif c_end > p_end and int(curr["row_cnt"]) > int(prev["row_cnt"]):
            prev = curr
    return transitions


def profile_crnti_topology(
    con: Any,
    meta: dict[str, Any] | None,
    recipes: dict[str, dict[str, Any]] | None,
) -> dict[str, Any]:
    """<2ms 0-LLM CRNTI 时空并发拓扑预画像。

    仅扫描挂载表的窄列（`crnti` + 时间列），单条 DuckDB 聚合 CTE + O(K log K) 扫描线即可判定：
    `SINGLE_CRNTI` / `SEQUENTIAL_HANDOFF_SINGLE_UE` / `CONCURRENT_MULTI_UE` / `DOMINANT_UE_WITH_BACKGROUND`。
    """
    rec_map = recipes if isinstance(recipes, dict) else {}
    chosen_view: str | None = None
    chosen_rec: dict[str, Any] | None = None
    for vname in (
        "v_l1_srs_valid",
        "v_l1_ue_sounding_round",
        "v_l2_537_valid",
        "v_l2_537_tti",
    ):
        cand = rec_map.get(vname)
        if isinstance(cand, dict) and cand.get("read_src_sql"):
            chosen_view = vname
            chosen_rec = cand
            break

    if chosen_rec is None or con is None:
        return _empty_topology(chosen_view)

    read_src_sql = str(chosen_rec["read_src_sql"])
    where_sql = str(chosen_rec.get("where_sql") or "TRUE")
    raw_cols = [
        str(c)
        for c in (
            chosen_rec.get("raw_columns")
            or (meta or {}).get("l1_columns" if (chosen_view or "").startswith("v_l1") else "l2_columns")
            or chosen_rec.get("columns")
            or []
        )
    ]
    col_by_low = {c.lower(): c for c in raw_cols}

    crnti_col = col_by_low.get("crnti")
    if not crnti_col:
        return _empty_topology(chosen_view)

    ts_expr, wall_expr, is_epoch_ms = _build_narrow_time_exprs(col_by_low)
    if not ts_expr:
        return _empty_topology(chosen_view)

    crnti_q = sql_ident(crnti_col)
    merged_sentinels = chosen_rec.get("merged_sentinels") or {}
    crnti_sentinels = [
        v for v in (merged_sentinels.get(crnti_col) or []) if isinstance(v, (int, float))
    ]
    sent_clause = ""
    if crnti_sentinels:
        sent_lits = ", ".join(str(v) for v in crnti_sentinels)
        sent_clause = f" AND TRY_CAST(src.{crnti_q} AS DOUBLE) NOT IN ({sent_lits})"

    cell_col = col_by_low.get("cell_key") or col_by_low.get("cellid") or col_by_low.get("scellid")
    cell_expr = (
        f"NULLIF(TRIM(CAST(src.{sql_ident(cell_col)} AS VARCHAR)), '')"
        if cell_col
        else "CAST(NULL AS VARCHAR)"
    )

    # Lean single-evaluation projection avoids redundant DuckDB binder expansion
    q1_sql = f"""
    WITH b AS (
        SELECT
            src.{crnti_q} AS _raw_crnti,
            ({ts_expr}) AS _ts,
            ({wall_expr}) AS _wall,
            ({cell_expr}) AS _cell
        FROM {read_src_sql} AS src
        WHERE ({where_sql})
          AND src.{crnti_q} IS NOT NULL{sent_clause}
    )
    SELECT
        _raw_crnti,
        MIN(_ts) AS min_ts,
        MAX(_ts) AS max_ts,
        COUNT(*) AS row_cnt,
        MIN(_wall) AS min_wall,
        MAX(_wall) AS max_wall,
        MODE(_cell) AS cell_key
    FROM b
    WHERE _ts IS NOT NULL
    GROUP BY 1
    """

    try:
        raw_rows = con.execute(q1_sql).fetchall()
    except Exception:
        return _empty_topology(chosen_view)

    if not raw_rows:
        return _empty_topology(chosen_view)

    def _norm_crnti_py(val: Any) -> str:
        if val is None:
            return ""
        if isinstance(val, bool):
            return ""
        if isinstance(val, int):
            return str(val)
        if isinstance(val, float):
            return str(int(val)) if val.is_integer() else str(val)
        s = str(val).strip()
        if not s:
            return ""
        try:
            fv = float(s)
            if fv.is_integer():
                return str(int(fv))
        except ValueError:
            pass
        return s

    merged_by_crnti: dict[str, list[Any]] = {}
    for r in raw_rows:
        c_key = _norm_crnti_py(r[0])
        if not c_key:
            continue
        mn_ts, mx_ts, rcnt = float(r[1]), float(r[2]), int(r[3] or 0)
        mn_w = str(r[4] or "").strip()
        mx_w = str(r[5] or "").strip()
        ck_str = str(r[6] or "").strip() if len(r) > 6 and r[6] is not None else ""
        if c_key not in merged_by_crnti:
            merged_by_crnti[c_key] = [c_key, mn_ts, mx_ts, rcnt, mn_w, mx_w, ck_str]
        else:
            cur = merged_by_crnti[c_key]
            if mn_ts < cur[1]:
                cur[1] = mn_ts
                if mn_w:
                    cur[4] = mn_w
            if mx_ts > cur[2]:
                cur[2] = mx_ts
                if mx_w:
                    cur[5] = mx_w
            if ck_str and not cur[6]:
                cur[6] = ck_str
            cur[3] += rcnt

    norm_rows = list(merged_by_crnti.values())
    if not norm_rows:
        return _empty_topology(chosen_view)

    distinct_crnti_cnt = len(norm_rows)
    total_rows = sum(int(r[3]) for r in norm_rows)

    # Top-64 CRNTIs by row count, then ordered by min_ts ASC for exact sweep-line & handoff chain
    top_rows = sorted(norm_rows, key=lambda r: (-int(r[3]), float(r[1])))[:64]
    top_rows.sort(key=lambda r: (float(r[1]), -int(r[3])))

    concurrent_sec_cnt = 0
    if distinct_crnti_cnt <= 1:
        max_conc_sec = 1 if total_rows > 0 else 0
        conc_sec_ratio = 0.0
    else:
        uw_time_col = col_by_low.get("uwtime")
        uw_date_col = col_by_low.get("uwdate")
        if (
            "ts_epoch_ms" not in col_by_low
            and "wall_time_ms" not in col_by_low
            and uw_time_col
        ):
            t_bkt = f"SPLIT_PART(TRIM(CAST(src.{sql_ident(uw_time_col)} AS VARCHAR)), '.', 1)"
            if uw_date_col:
                sec_bucket_expr = f"(CAST(src.{sql_ident(uw_date_col)} AS VARCHAR) || ' ' || {t_bkt})"
            else:
                sec_bucket_expr = t_bkt
            q2_sql = f"""
            SELECT
                COALESCE(MAX(active_cnt), 0) AS max_conc_sec,
                COALESCE(AVG(CASE WHEN active_cnt >= 2 THEN 1.0 ELSE 0.0 END), 0.0) AS conc_sec_ratio,
                COALESCE(SUM(CASE WHEN active_cnt >= 2 THEN 1 ELSE 0 END), 0) AS concurrent_sec_cnt
            FROM (
                SELECT
                    {sec_bucket_expr} AS sec_b,
                    COUNT(DISTINCT src.{crnti_q}) AS active_cnt
                FROM {read_src_sql} AS src
                WHERE ({where_sql})
                  AND src.{crnti_q} IS NOT NULL{sent_clause}
                  AND src.{sql_ident(uw_time_col)} IS NOT NULL
                GROUP BY 1
            )
            """
        else:
            q2_sql = f"""
            SELECT
                COALESCE(MAX(active_cnt), 0) AS max_conc_sec,
                COALESCE(AVG(CASE WHEN active_cnt >= 2 THEN 1.0 ELSE 0.0 END), 0.0) AS conc_sec_ratio,
                COALESCE(SUM(CASE WHEN active_cnt >= 2 THEN 1 ELSE 0 END), 0) AS concurrent_sec_cnt
            FROM (
                SELECT
                    FLOOR(({ts_expr}) / 1000.0) AS sec_b,
                    COUNT(DISTINCT src.{crnti_q}) AS active_cnt
                FROM {read_src_sql} AS src
                WHERE ({where_sql})
                  AND src.{crnti_q} IS NOT NULL{sent_clause}
                  AND ({ts_expr}) IS NOT NULL
                GROUP BY 1
            )
            """
        try:
            srow = con.execute(q2_sql).fetchone()
            max_conc_sec = int(srow[0] or 0) if srow else 0
            conc_sec_ratio = round(float(srow[1] or 0.0), 4) if srow else 0.0
            concurrent_sec_cnt = int(srow[2] or 0) if (srow and len(srow) > 2) else 0
        except Exception:
            max_conc_sec = 0
            conc_sec_ratio = 0.0
            concurrent_sec_cnt = 0

    windows_all: list[dict[str, Any]] = []
    intervals: list[tuple[float, float]] = []
    dominant_crnti: str | None = None
    dominant_rows = -1

    for r in top_rows:
        c_str = str(r[0])
        min_ts = float(r[1])
        max_ts = float(r[2])
        rcnt = int(r[3] or 0)
        min_wall = str(r[4] or "").strip() or (_ms_to_hms(min_ts) if is_epoch_ms else "")
        max_wall = str(r[5] or "").strip() or (_ms_to_hms(max_ts) if is_epoch_ms else "")
        ck_str = str(r[6] or "").strip() if len(r) > 6 and r[6] else ""
        if rcnt > dominant_rows:
            dominant_rows = rcnt
            dominant_crnti = c_str
        intervals.append((min_ts, max_ts))
        win_entry: dict[str, Any] = {
            "crnti": c_str,
            "min_ts": round(min_ts, 3),
            "max_ts": round(max_ts, 3),
            "row_cnt": rcnt,
            "min_wall": min_wall,
            "max_wall": max_wall,
        }
        if ck_str:
            win_entry["cell_key"] = ck_str
        windows_all.append(win_entry)

    dominant_row_share = round(dominant_rows / max(total_rows, 1), 4) if dominant_rows > 0 else 0.0
    union_span_ms, _overlap_span_ms, sweep_overlap_ratio = _sweep_line_overlap_ratio(intervals)

    # Zero-span single-timestamp edge case: fall back to same-second concurrency ratio
    if union_span_ms <= 0.0 and distinct_crnti_cnt >= 2 and conc_sec_ratio > 0.0:
        overlap_ratio = round(conc_sec_ratio, 4)
    else:
        overlap_ratio = round(sweep_overlap_ratio, 4)

    main_chain_share = _compute_main_chain_row_share(windows_all, total_rows)
    minor_bg_span_ratio = _compute_minor_bg_span_ratio(windows_all, dominant_crnti, union_span_ms)

    if distinct_crnti_cnt <= 1:
        topology = "SINGLE_CRNTI"
    elif (
        overlap_ratio < 0.05
        and max_conc_sec <= 2
        and (conc_sec_ratio < 0.10 or concurrent_sec_cnt <= distinct_crnti_cnt)
    ):
        topology = "SEQUENTIAL_HANDOFF_SINGLE_UE"
    elif overlap_ratio >= 0.25 or conc_sec_ratio >= 0.25 or max_conc_sec >= 3:
        if dominant_row_share >= 0.85 and max_conc_sec <= 2 and minor_bg_span_ratio < 0.20:
            topology = "DOMINANT_UE_WITH_BACKGROUND"
        else:
            topology = "CONCURRENT_MULTI_UE"
    elif max(dominant_row_share, main_chain_share) >= 0.75 and overlap_ratio < 0.25:
        topology = "DOMINANT_UE_WITH_BACKGROUND"
    elif overlap_ratio >= 0.05 and max_conc_sec >= 2:
        topology = "CONCURRENT_MULTI_UE"
    else:
        topology = "DOMINANT_UE_WITH_BACKGROUND"

    handoff_transitions = _extract_handoff_transitions(windows_all, topology=topology, limit=12)

    return sanitize_json_value(
        {
            "topology": topology,
            "distinct_crnti_cnt": distinct_crnti_cnt,
            "crnti_time_overlap_ratio": overlap_ratio,
            "concurrent_sec_ratio": conc_sec_ratio,
            "concurrent_sec_cnt": concurrent_sec_cnt,
            "max_concurrent_crntis_per_sec": max_conc_sec,
            "dominant_crnti": dominant_crnti,
            "dominant_row_share": dominant_row_share,
            "crnti_windows": windows_all[:12],
            "handoff_transitions": handoff_transitions,
            "source_view": chosen_view,
        }
    )


def _find_non_negated_match(pattern: re.Pattern[str], text: str) -> str | None:
    if not text:
        return None
    for m in pattern.finditer(text):
        prefix = text[max(0, m.start() - 12) : m.start()]
        if _PREMISE_NEGATION_RE.search(prefix):
            continue
        return m.group(0).strip()
    return None


def _extract_fact_texts(active_facts: list[Any] | None) -> list[str]:
    texts: list[str] = []
    for f in active_facts or []:
        if isinstance(f, str):
            s = f.strip()
        elif isinstance(f, dict):
            s = str(f.get("content") or f.get("statement") or f.get("value") or f.get("fact") or "").strip()
        else:
            s = str(
                getattr(f, "content", None)
                or getattr(f, "statement", None)
                or getattr(f, "value", None)
                or ""
            ).strip()
        if s:
            texts.append(s)
    return texts


def detect_user_single_ue_premise(
    question: str,
    *,
    subject_assertion: str | None = None,
    active_facts: list[Any] | None = None,
) -> dict[str, Any]:
    """检测用户是否声称本数据为 UDT / 单终端单用户（含否定词豁免与多用户问法防误判）。"""
    q = str(question or "").strip()
    has_multi_ue_in_q = bool(_find_non_negated_match(_MULTI_UE_PHRASE_RE, q))

    # 若当前问题显式否定 UDT（例如 "不是UDT"），则不从旧轮次事实继承单用户前提
    explicitly_negated_udt = False
    for m in _EXPLICIT_UDT_SINGLE_UE_RE.finditer(q):
        prefix = q[max(0, m.start() - 12) : m.start()]
        if _PREMISE_NEGATION_RE.search(prefix):
            explicitly_negated_udt = True
            break

    explicit_match = _find_non_negated_match(_EXPLICIT_UDT_SINGLE_UE_RE, q)
    if not explicit_match and not explicitly_negated_udt and not has_multi_ue_in_q:
        if subject_assertion:
            explicit_match = _find_non_negated_match(_EXPLICIT_UDT_SINGLE_UE_RE, str(subject_assertion))
        if not explicit_match:
            for ft in _extract_fact_texts(active_facts):
                explicit_match = _find_non_negated_match(_EXPLICIT_UDT_SINGLE_UE_RE, ft)
                if explicit_match:
                    break

    singular_match: str | None = None
    if not has_multi_ue_in_q and not explicitly_negated_udt:
        singular_match = _find_non_negated_match(_SINGULAR_UE_PHRASE_RE, q)

    explicit_udt_claim = bool(explicit_match)
    singular_ue_phrasing = bool(singular_match)
    matched_phrase = explicit_match or singular_match

    return {
        "has_single_ue_premise": bool(explicit_udt_claim or singular_ue_phrasing),
        "explicit_udt_claim": explicit_udt_claim,
        "singular_ue_phrasing": singular_ue_phrasing,
        "matched_phrase": matched_phrase,
    }


def evaluate_udt_cdt_crosscheck(
    question: str,
    crnti_topology: dict[str, Any] | None,
    *,
    subject_assertion: str | None = None,
    active_facts: list[Any] | None = None,
) -> dict[str, Any]:
    """将用户单终端/UDT 文本声明与 CRNTI 时空拓扑进行双向交叉核验。"""
    topo = crnti_topology if isinstance(crnti_topology, dict) else {}
    topology = str(topo.get("topology") or "SINGLE_CRNTI")
    k = int(topo.get("distinct_crnti_cnt") or 0)
    overlap_ratio = float(topo.get("crnti_time_overlap_ratio") or 0.0)
    conc_sec_ratio = float(topo.get("concurrent_sec_ratio") or 0.0)
    max_conc = int(topo.get("max_concurrent_crntis_per_sec") or 0)
    dominant_crnti = topo.get("dominant_crnti")
    dominant_share = float(topo.get("dominant_row_share") or 0.0)

    premise = detect_user_single_ue_premise(
        question,
        subject_assertion=subject_assertion,
        active_facts=active_facts,
    )
    has_single_ue = bool(premise["has_single_ue_premise"])

    status = "NEUTRAL"
    recommend_single_ue = False
    forbid_merge = bool(topology == "CONCURRENT_MULTI_UE" and k >= 2)
    recommend_hitl = False
    require_refuted = False
    brief_banner = ""

    if topology == "SEQUENTIAL_HANDOFF_SINGLE_UE" and k >= 2:
        status = "UDT_CONFIRMED"
        recommend_single_ue = True
        forbid_merge = False
        brief_banner = (
            f"[UDT Topology Confirmed: {k} sequential non-overlapping CRNTIs "
            f"(overlap_ratio={overlap_ratio:.2%}, max_concurrent_per_sec={max_conc}) — "
            "verified single-UE handoff/re-establishment chain] "
            "Pass `treat_crntis_as_single_ue=True` directly on Step 1 in `anchor_anomaly_window`, "
            "`decompose_window_contrast`, `domain_workflow(ta_causal|changepoint)`, and `emit_chart` "
            "to stitch the continuous global timeline and capture cross-CRNTI handoff jumps (NO per-CRNTI split, NO HITL)."
        )
    elif has_single_ue and topology == "CONCURRENT_MULTI_UE" and k >= 2:
        status = "PREMISE_CONFLICT_CDT"
        recommend_single_ue = False
        forbid_merge = True
        require_refuted = True
        recommend_hitl = k > 8
        if k <= 8:
            action_directive = (
                f"Since K={k} <= 8: on Step 1, NEVER merge concurrent terminals (`treat_crntis_as_single_ue=False`); "
                "group and analyze per independent `crnti`, AND emit `PremiseVerdict(verdict='REFUTED')` "
                "with opening banner `【前提纠偏：实测为多用户并发 CDT】`."
            )
        else:
            action_directive = (
                f"Since K={k} > 8: NEVER merge concurrent terminals (`treat_crntis_as_single_ue=False`); "
                "call `request_clarification` on Step 1 asking the user to select target `crnti`(s) "
                "or switch to cell-wide multi-UE distribution analysis."
            )
        brief_banner = (
            f"[Premise Conflict Alert: {k} concurrent time-overlapping CRNTIs detected (CDT multi-UE pattern)] "
            f"(overlap_ratio={overlap_ratio:.2%}, concurrent_sec_ratio={conc_sec_ratio:.2%}, "
            f"max_concurrent_per_sec={max_conc}). "
            f"User premise `{premise.get('matched_phrase') or 'single-UE/UDT'}` conflicts with multi-UE CDT data! "
            f"{action_directive}"
        )
    elif topology == "DOMINANT_UE_WITH_BACKGROUND" and k >= 2:
        status = "DOMINANT_WITH_BG"
        brief_banner = (
            f"[CRNTI Topology Note: Dominant UE `crnti={dominant_crnti}` ({dominant_share:.1%} rows) "
            f"with {k - 1} minor background CRNTI(s), overlap_ratio={overlap_ratio:.2%}] "
            "Prioritize the dominant CRNTI (or separate background bursts) instead of blindly merging concurrent spikes."
        )

    return sanitize_json_value(
        {
            "status": status,
            "topology": topology,
            "distinct_crnti_cnt": k,
            "crnti_time_overlap_ratio": round(overlap_ratio, 4),
            "concurrent_sec_ratio": round(conc_sec_ratio, 4),
            "max_concurrent_crntis_per_sec": max_conc,
            "dominant_crnti": dominant_crnti,
            "dominant_row_share": round(dominant_share, 4),
            "user_claimed_single_ue": has_single_ue,
            "explicit_udt_claim": bool(premise["explicit_udt_claim"]),
            "matched_phrase": premise.get("matched_phrase"),
            "recommend_treat_crntis_as_single_ue": recommend_single_ue,
            "forbid_merge": forbid_merge,
            "recommend_hitl": recommend_hitl,
            "require_refuted_verdict": require_refuted,
            "brief_banner": brief_banner,
        }
    )


def format_crnti_topology_brief(
    crnti_topology: dict[str, Any] | None,
    crosscheck: dict[str, Any] | None,
) -> str:
    """生成注入 Workspace Brief 的紧凑 CRNTI 时空拓扑与 UDT/CDT 交叉核验摘要（仅 distinct_crnti_cnt >= 2 时输出）。"""
    topo = crnti_topology if isinstance(crnti_topology, dict) else {}
    k = int(topo.get("distinct_crnti_cnt") or 0)
    if k < 2:
        return ""

    topology = str(topo.get("topology") or "SINGLE_CRNTI")
    overlap_ratio = float(topo.get("crnti_time_overlap_ratio") or 0.0)
    conc_sec_ratio = float(topo.get("concurrent_sec_ratio") or 0.0)
    max_conc = int(topo.get("max_concurrent_crntis_per_sec") or 0)
    src_view = str(topo.get("source_view") or "v_l1_srs_valid")

    lines: list[str] = [
        f"CRNTI Spatio-Temporal Topology (`{src_view}`): `{topology}` | "
        f"distinct_crnti_cnt={k} | overlap_ratio={overlap_ratio:.2%} | "
        f"concurrent_sec_ratio={conc_sec_ratio:.2%} | max_concurrent_per_sec={max_conc}"
    ]

    transitions = topo.get("handoff_transitions") or []
    if topology == "SEQUENTIAL_HANDOFF_SINGLE_UE" and isinstance(transitions, list) and transitions:
        chain_parts = [
            f"{t.get('from_crnti')}->{t.get('to_crnti')}@{t.get('wall_time_hms') or t.get('ts_epoch_ms')}"
            for t in transitions[:6]
            if isinstance(t, dict)
        ]
        if chain_parts:
            lines.append(f"  - Sequential Handoff Chain: {', '.join(chain_parts)}")

    wins = topo.get("crnti_windows") or []
    if isinstance(wins, list) and wins:
        top_parts = []
        for w in wins[:8]:
            if not isinstance(w, dict):
                continue
            ck = str(w.get("cell_key") or "").strip()
            ck_part = f", cell={ck}" if ck else ""
            top_parts.append(
                f"crnti={w.get('crnti')}(n={w.get('row_cnt')}{ck_part}, "
                f"{w.get('min_wall') or w.get('min_ts')}~{w.get('max_wall') or w.get('max_ts')})"
            )
        if top_parts:
            lines.append(f"  - Active CRNTI Windows: {', '.join(top_parts)}")

    cc = crosscheck if isinstance(crosscheck, dict) else {}
    banner = str(cc.get("brief_banner") or "").strip()
    if banner:
        lines.append(f"  - {banner}")

    return "\n".join(lines)


def _row_field_ci(row: Any, key: str) -> Any:
    if not key:
        return None
    if isinstance(row, dict):
        if key in row:
            return row[key]
        low = key.lower()
        for k, v in row.items():
            if str(k).lower() == low:
                return v
        return None
    return getattr(row, key, None)


def _finite_float_or_none(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return None
    if fv != fv or fv in (float("inf"), float("-inf")):
        return None
    return fv


def _normalize_crnti_val(v: Any) -> int | str | None:
    if v is None or isinstance(v, bool):
        return None
    fv = _finite_float_or_none(v)
    if fv is not None:
        if float(int(round(fv))) == fv:
            return int(round(fv))
        return str(fv)
    s = str(v).strip()
    return s or None


def _mean_handoff_vals(vals: list[float], *, is_dbm: bool = False) -> float | None:
    if not vals:
        return None
    if is_dbm:
        lin = [10.0 ** (v / 10.0) for v in vals if -200.0 <= v <= 100.0]
        if lin:
            import math as _math

            avg_lin = sum(lin) / len(lin)
            if avg_lin > 0.0:
                return 10.0 * _math.log10(avg_lin)
    return sum(vals) / len(vals)


def detect_macro_crnti_handoffs(
    rows: list[Any],
    *,
    overlap_tol_ms: int = 300,
    ts_key: str = "ts_epoch_ms",
    crnti_key: str = "crnti",
    wall_key: str = "wall_time_hms",
    cell_key: str = "cell_key",
    value_key: str | None = None,
    is_dbm: bool = False,
) -> list[dict[str, Any]]:
    """OPT-16 宏观驻留段跨 CRNTI 切换检测器（300ms 先通后断防抖）。

    对每个 CRNTI 统计驻留区间 `(min_ts, max_ts, row_cnt, cell_key)` 并按 `min_ts` 升序排列，
    将 `< overlap_tol_ms`（默认 300ms）内的 A/B 交替抖动折叠为单次真实切换，锚定于
    `to_crnti.min_ts`（附 `handoff_wall`）；当提供 `value_key` 时，严格基于非重叠区样本
    （`from_crnti` 中 `ts < to.min_ts` vs `to_crnti` 中 `ts > from.max_ts`）计算
    `val_before` / `val_after` / `delta`。
    """
    if not rows:
        return []

    tol_ms = max(0.0, float(overlap_tol_ms))
    seg_by_crnti: dict[str, dict[str, Any]] = {}
    samples_by_crnti: dict[str, list[tuple[float, float]]] = {}

    for row in rows:
        c_val = _normalize_crnti_val(_row_field_ci(row, crnti_key))
        ts_val = _finite_float_or_none(_row_field_ci(row, ts_key))
        if c_val is None or ts_val is None:
            continue
        c_key = str(c_val)
        w_raw = _row_field_ci(row, wall_key) or _row_field_ci(row, "uwTime")
        w_str = str(w_raw).strip() if w_raw is not None else ""
        if " " in w_str:
            w_str = w_str.split()[-1]
        if "." in w_str and ":" in w_str:
            w_str = w_str.split(".", 1)[0]
        cell_raw = _row_field_ci(row, cell_key)
        cell_str = str(cell_raw).strip() if cell_raw is not None and str(cell_raw).strip() else None

        seg = seg_by_crnti.get(c_key)
        if seg is None:
            seg = {
                "crnti": c_val,
                "crnti_key": c_key,
                "min_ts": ts_val,
                "max_ts": ts_val,
                "row_cnt": 1,
                "min_wall": w_str or _ms_to_hms(ts_val),
                "cell_counts": {cell_str: 1} if cell_str else {},
            }
            seg_by_crnti[c_key] = seg
        else:
            seg["row_cnt"] += 1
            if ts_val < seg["min_ts"]:
                seg["min_ts"] = ts_val
                if w_str:
                    seg["min_wall"] = w_str
                elif not seg["min_wall"]:
                    seg["min_wall"] = _ms_to_hms(ts_val)
            elif ts_val == seg["min_ts"] and w_str and not seg["min_wall"]:
                seg["min_wall"] = w_str
            if ts_val > seg["max_ts"]:
                seg["max_ts"] = ts_val
            if cell_str:
                seg["cell_counts"][cell_str] = seg["cell_counts"].get(cell_str, 0) + 1

        if value_key:
            fv = _finite_float_or_none(_row_field_ci(row, value_key))
            if fv is not None:
                samples_by_crnti.setdefault(c_key, []).append((ts_val, fv))

    if len(seg_by_crnti) < 2:
        return []

    segments: list[dict[str, Any]] = []
    for seg in seg_by_crnti.values():
        cc = seg["cell_counts"]
        dom_cell = max(cc.items(), key=lambda kv: (kv[1], kv[0]))[0] if cc else None
        segments.append(
            {
                "crnti": seg["crnti"],
                "crnti_key": seg["crnti_key"],
                "min_ts": float(seg["min_ts"]),
                "max_ts": float(seg["max_ts"]),
                "row_cnt": int(seg["row_cnt"]),
                "min_wall": str(seg["min_wall"] or _ms_to_hms(seg["min_ts"])),
                "cell_key": dom_cell,
            }
        )

    segments.sort(key=lambda s: (s["min_ts"], s["max_ts"], -s["row_cnt"]))

    handoffs: list[dict[str, Any]] = []
    prev = segments[0]
    for curr in segments[1:]:
        p_end = prev["max_ts"]
        c_start = curr["min_ts"]
        c_end = curr["max_ts"]
        overlap_ms = p_end - c_start

        if c_end < p_end:
            # Completely nested minor segment inside prev's dwell — ignore as non-takeover
            continue

        if overlap_ms <= tol_ms:
            val_before: float | None = None
            val_after: float | None = None
            delta: float | None = None
            if value_key:
                pre_pts = samples_by_crnti.get(prev["crnti_key"], [])
                post_pts = samples_by_crnti.get(curr["crnti_key"], [])
                pre_clean = [v for t, v in pre_pts if t < c_start]
                if not pre_clean:
                    pre_clean = [v for t, v in pre_pts if t <= c_start] or [v for _, v in pre_pts]
                post_clean = [v for t, v in post_pts if t > p_end]
                if not post_clean:
                    post_clean = [v for t, v in post_pts if t >= p_end] or [v for _, v in post_pts]
                mb = _mean_handoff_vals(pre_clean, is_dbm=is_dbm)
                ma = _mean_handoff_vals(post_clean, is_dbm=is_dbm)
                if mb is not None and ma is not None:
                    val_before = round(mb, 4)
                    val_after = round(ma, 4)
                    delta = round(ma - mb, 4)

            handoffs.append(
                {
                    "from_crnti": prev["crnti"],
                    "to_crnti": curr["crnti"],
                    "handoff_ts_ms": round(c_start, 3),
                    "handoff_wall": curr["min_wall"],
                    "from_cell": prev["cell_key"],
                    "to_cell": curr["cell_key"],
                    "val_before": val_before,
                    "val_after": val_after,
                    "delta": delta,
                }
            )
            prev = curr
        elif c_end > p_end and curr["row_cnt"] > prev["row_cnt"]:
            prev = curr

    return handoffs


def resolve_udt_cdt_crosscheck_from_state(state: dict[str, Any] | None) -> dict[str, Any]:
    """从 graph state / workspace_metadata / assembled_context 统一读取 udt_cdt_crosscheck。"""
    if not isinstance(state, dict):
        return {}
    direct = state.get("udt_cdt_crosscheck")
    if isinstance(direct, dict) and direct:
        return direct
    ws_meta = state.get("workspace_metadata")
    if isinstance(ws_meta, dict) and isinstance(ws_meta.get("udt_cdt_crosscheck"), dict):
        return ws_meta["udt_cdt_crosscheck"]
    asm = state.get("assembled_context")
    if isinstance(asm, dict) and isinstance(asm.get("udt_cdt_crosscheck"), dict):
        return asm["udt_cdt_crosscheck"]
    return {}


def is_cdt_premise_refutation(verdicts: Sequence[Any] | None) -> bool:
    """判断 PremiseVerdict 列表是否包含 UDT/单用户 vs CDT 多用户并发前提证伪。"""
    for pv in verdicts or []:
        if isinstance(pv, dict):
            v_str = str(pv.get("verdict") or "").strip().upper()
            sig = f"{pv.get('premise_id') or ''} {pv.get('premise_text') or ''}"
        else:
            v_str = str(getattr(pv, "verdict", "") or "").strip().upper()
            sig = f"{getattr(pv, 'premise_id', '') or ''} {getattr(pv, 'premise_text', '') or ''}"
        if v_str == "REFUTED" and _CDT_PREMISE_BANNER_RE.search(sig):
            return True
    return False


def resolve_anti_sycophancy_banner_tags(
    verdicts: Sequence[Any] | None,
    *,
    has_both: bool = False,
) -> tuple[str, str]:
    """为 `synthesizer_post.build_anti_sycophancy_banners` 解析主报告与摘要横幅标签。"""
    if has_both:
        return "【前提纠偏 / 双证伪裁决 (BOTH_REFUTED)】", "【双证伪裁决 (BOTH_REFUTED)】"
    if is_cdt_premise_refutation(verdicts):
        return "【前提纠偏：实测为多用户并发 CDT】", "【前提纠偏：实测为多用户并发 CDT】"
    return "【前提纠偏 / 结论前置】", "【前提纠偏】"


def format_cdt_refutation_contrast(pv: Any) -> str | None:
    """若该条 REFUTED 裁决属于 UDT/CDT 并发前提纠偏，返回精准物理对比短语。"""
    if not is_cdt_premise_refutation([pv]):
        return None
    return "实测存在多终端同时段并发重叠（多用户 CDT 特征），并非单终端 UDT 接力，严禁合并为单用户序列"
