"""分小区实例半周期迟滞 `radio_slot` 展开、8 大系统坐标生成与 ETL `BRACKET_EQUAL` 预补齐引擎。"""

from __future__ import annotations

import bisect
import collections
import datetime as dt
from typing import Any

CELL_CONTINUITY_FILL_COLS: tuple[str, ...] = ("srsSpfSwitch", "spfPreSinrThd", "spfPreSinr3D4DThd")


def _parse_wall_epoch(date_str: Any, time_str: Any) -> float | None:
    if not date_str or not time_str:
        return None
    ds = str(date_str).strip()
    ts = str(time_str).strip()
    if not ds or not ts:
        return None
    iso_ds = ds.replace("/", "-") if "/" in ds else ds
    try:
        return dt.datetime.fromisoformat(f"{iso_ds}T{ts}").timestamp()
    except ValueError:
        for fmt in ("%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y/%m/%d %H:%M:%S.%f"):
            try:
                return dt.datetime.strptime(f"{ds} {ts}", fmt).timestamp()
            except ValueError:
                continue
        return None


def _is_near_midnight(uw_time: Any) -> bool:
    if not uw_time:
        return False
    ts = str(uw_time).strip()
    if " " in ts:
        ts = ts.split()[-1]
    return ts.startswith(("23:59:", "00:00:", "0:00:"))


def compute_coordinates_and_continuity_fill(
    meta_rows: list[tuple[Any, ...]],
    *,
    dataset_id: str,
    file_id: str,
    file_seq: int = 1,
    scs_khz: int = 30,
    segment_gap_sec: float = 5.0,
    fill_max_gap_sec: float = 60.0,
) -> tuple[
    list[tuple[int, int, str, int | None, str, str, Any, bool, Any, bool, Any, bool]],
    int,
    int,
    int,
    dict[str, int],
]:
    """按 `(logicCellId, l2PhyCellInst)` 分区展开 `radio_slot`、切分 `domain_id / segment_id` 并执行带护栏 `BRACKET_EQUAL` 预补齐。"""
    slots_per_subframe = max(1, scs_khz // 15)
    slots_per_frame = 10 * slots_per_subframe
    cycle_slots = 1024 * slots_per_frame
    slot_sec = 1.0 / (1000.0 * slots_per_subframe)
    cycle_sec = cycle_slots * slot_sec
    half_cycle_slots = cycle_slots // 2
    max_air_fwd_slots = int(round(5.0 / slot_sec))
    seg_gap_slots = int(round(segment_gap_sec / slot_sec))
    fill_max_gap_slots = int(round(fill_max_gap_sec / slot_sec))

    cell_states: dict[str, list[Any]] = {}
    seg_last_slot: dict[tuple[str, str, int], tuple[int, int]] = {}
    seg_counter_by_ue: dict[tuple[str, str, int], int] = collections.defaultdict(int)
    wall_cache: dict[tuple[Any, Any], float | None] = {}

    domains_seen: set[str] = set()
    segments_seen: set[str] = set()
    cells_seen: set[str] = set()

    n = len(meta_rows)
    row_ids: list[int] = [0] * n
    rec_ids: list[int] = [0] * n
    dom_ids: list[str] = [""] * n
    r_slots: list[int | None] = [None] * n
    cell_keys: list[str] = [""] * n
    seg_ids: list[str] = [""] * n
    val_sw: list[Any] = [None] * n
    val_thd: list[Any] = [None] * n
    val_thd34: list[Any] = [None] * n
    flag_sw: list[bool] = [False] * n
    flag_thd: list[bool] = [False] * n
    flag_thd34: list[bool] = [False] * n

    domain_groups: dict[tuple[str, str], list[int]] = collections.defaultdict(list)
    rec_base = file_seq * 10_000_000

    for idx, row in enumerate(meta_rows):
        (
            file_row_id,
            flow_status,
            logic_cell,
            phy_inst,
            frm,
            subf,
            slot_id,
            uw_date,
            uw_time,
            crnti,
            comp_flag,
            sw_val,
            thd_val,
            thd34_val,
        ) = row

        f_rid = int(file_row_id)
        row_ids[idx] = f_rid
        rec_ids[idx] = rec_base + f_rid
        val_sw[idx] = sw_val
        val_thd[idx] = thd_val
        val_thd34[idx] = thd34_val

        if logic_cell is None:
            cell_key = "invalid_cell"
        else:
            inst_val = 0 if phy_inst is None else int(phy_inst)
            cell_key = f"{int(logic_cell)}_{inst_val}"
            cells_seen.add(cell_key)
        cell_keys[idx] = cell_key

        if (
            logic_cell is None
            or frm is None
            or subf is None
            or slot_id is None
        ):
            dom_ids[idx] = f"{file_id}_{cell_key}_audit"
            seg_ids[idx] = f"{dataset_id}_{cell_key}_audit"
            continue

        frm_i = int(frm)
        subf_i = int(subf)
        slot_i = int(slot_id)
        if not (0 <= frm_i < 1024 and 0 <= subf_i < 10 and 0 <= slot_i < slots_per_subframe):
            dom_ids[idx] = f"{file_id}_{cell_key}_audit"
            seg_ids[idx] = f"{dataset_id}_{cell_key}_audit"
            continue

        slot_in_cycle = frm_i * slots_per_frame + subf_i * slots_per_subframe + slot_i
        if uw_date and uw_time:
            wk = (uw_date, uw_time)
            wall_ts = wall_cache.get(wk)
            if wall_ts is None and wk not in wall_cache:
                wall_ts = _parse_wall_epoch(uw_date, uw_time)
                wall_cache[wk] = wall_ts
        else:
            wall_ts = None

        st = cell_states.get(cell_key)
        if st is None:
            # [domain_seq, cycle_id, max_raw_slot, prev_wall_ts, cached_dom_id, max_unwrapped_slot]
            dom_id = f"{file_id}_{cell_key}_d0"
            st = [0, 0, slot_in_cycle, wall_ts, dom_id, slot_in_cycle]
            cell_states[cell_key] = st
            domains_seen.add(dom_id)
            r_slot = slot_in_cycle
        else:
            delta_raw = slot_in_cycle - st[2]
            prev_wall = st[3]
            eff_wall_ts = wall_ts
            wall_gap = (eff_wall_ts - prev_wall) if (eff_wall_ts is not None and prev_wall is not None) else None

            # BUG-04: 跨午夜日期滞后/超前翻页修正（仅在空口 SFN 严格连续且墙钟处于 23:59:/00:00: 附近时修正 ±86400s）
            if wall_gap is not None and eff_wall_ts is not None and _is_near_midnight(uw_time):
                if delta_raw < -half_cycle_slots:
                    air_fwd = delta_raw + cycle_slots
                elif delta_raw > half_cycle_slots:
                    air_fwd = delta_raw - cycle_slots
                else:
                    air_fwd = delta_raw
                if -500 <= air_fwd <= max_air_fwd_slots:
                    if abs(wall_gap + 86400.0) < 5.0:
                        eff_wall_ts += 86400.0
                        wall_gap += 86400.0
                    elif abs(wall_gap - 86400.0) < 5.0:
                        eff_wall_ts -= 86400.0
                        wall_gap -= 86400.0

            new_domain = False
            is_late_reorder = False
            row_cycle = st[1]

            if wall_gap is not None and (wall_gap < -3.0 or wall_gap > 60.0):
                new_domain = True
            elif wall_gap is not None and wall_gap >= 5.0:
                est_cycles = (wall_gap - delta_raw * slot_sec) / cycle_sec
                nearest = round(est_cycles)
                if abs(est_cycles - nearest) > 0.25 or nearest < 0:
                    new_domain = True
                else:
                    st[1] += int(nearest)
                    row_cycle = st[1]
            else:
                if delta_raw < -half_cycle_slots:
                    st[1] += 1
                    row_cycle = st[1]
                elif (
                    delta_raw > half_cycle_slots
                    and (cycle_slots - delta_raw) <= 500
                    and st[1] > 0
                    and (wall_gap is None or wall_gap < 4.5)
                ):
                    # BUG-03: 跨 SFN 1023->0 边界的微乱序迟到帧，归属上一周期且不回退高水位
                    row_cycle = st[1] - 1
                    is_late_reorder = True
                elif delta_raw < -500:
                    new_domain = True
                elif delta_raw < 0:
                    # 同周期内微乱序（-500 <= delta_raw < 0），归属当前周期且不回退高水位
                    row_cycle = st[1]
                    is_late_reorder = True

            if new_domain:
                st[0] += 1
                st[1] = 0
                st[4] = f"{file_id}_{cell_key}_d{st[0]}"
                domains_seen.add(st[4])
                r_slot = slot_in_cycle
                st[2] = slot_in_cycle
                st[3] = eff_wall_ts
                st[5] = r_slot
            else:
                r_slot = row_cycle * cycle_slots + slot_in_cycle
                if not is_late_reorder and r_slot >= st[5]:
                    st[2] = slot_in_cycle
                    st[5] = r_slot
                    if eff_wall_ts is not None:
                        st[3] = eff_wall_ts
            dom_id = st[4]

        dom_ids[idx] = dom_id
        r_slots[idx] = r_slot

        if crnti is not None and flow_status == "VALID_FLOW":
            crnti_i = int(crnti)
            ue_key = (cell_key, dom_id, crnti_i)
            prev_seg = seg_last_slot.get(ue_key)
            if prev_seg is None or abs(r_slot - prev_seg[1]) > seg_gap_slots:
                seg_counter_by_ue[ue_key] += 1
                seg_seq = seg_counter_by_ue[ue_key]
                seg_last_slot[ue_key] = (seg_seq, r_slot)
            else:
                seg_seq = seg_counter_by_ue[ue_key]
                seg_last_slot[ue_key] = (seg_seq, max(prev_seg[1], r_slot))
            seg_id = f"{dataset_id}_{cell_key}_d{st[0]}_u{crnti_i}_s{seg_seq}"
            segments_seen.add(seg_id)
        else:
            seg_id = f"{dataset_id}_{cell_key}_audit"
        seg_ids[idx] = seg_id

        if flow_status == "VALID_FLOW" and (comp_flag is None or int(comp_flag) == 0):
            domain_groups[(cell_key, dom_id)].append(idx)

    filled_counts = {col: 0 for col in CELL_CONTINUITY_FILL_COLS}
    val_lists = (val_sw, val_thd, val_thd34)
    flag_lists = (flag_sw, flag_thd, flag_thd34)

    for idxs in domain_groups.values():
        idxs_sorted = sorted(idxs, key=lambda i: (r_slots[i], row_ids[i]))  # type: ignore[arg-type]
        for p_idx, col_name in enumerate(CELL_CONTINUITY_FILL_COLS):
            vlist = val_lists[p_idx]
            flist = flag_lists[p_idx]
            anchor_slots: list[int] = []
            anchor_vals: list[Any] = []
            distinct_transitions: list[Any] = []
            has_missing = False

            for i in idxs_sorted:
                v = vlist[i]
                if v is None:
                    has_missing = True
                else:
                    anchor_slots.append(r_slots[i])  # type: ignore[arg-type]
                    anchor_vals.append(v)
                    if not distinct_transitions or distinct_transitions[-1] != v:
                        distinct_transitions.append(v)

            n_anchors = len(anchor_slots)
            if not has_missing or n_anchors < 2 or len(distinct_transitions) >= 3:
                continue

            for i in idxs_sorted:
                if vlist[i] is not None:
                    continue
                s = r_slots[i]
                pos = bisect.bisect_left(anchor_slots, s)  # type: ignore[arg-type]
                if pos < n_anchors and anchor_slots[pos] == s:
                    first_val = anchor_vals[pos]
                    same_ok = True
                    k = pos + 1
                    while k < n_anchors and anchor_slots[k] == s:
                        if anchor_vals[k] != first_val:
                            same_ok = False
                            break
                        k += 1
                    if same_ok:
                        vlist[i] = first_val
                        flist[i] = True
                        filled_counts[col_name] += 1
                elif 0 < pos < n_anchors:
                    left_val = anchor_vals[pos - 1]
                    if left_val == anchor_vals[pos] and (anchor_slots[pos] - anchor_slots[pos - 1]) <= fill_max_gap_slots:
                        vlist[i] = left_val
                        flist[i] = True
                        filled_counts[col_name] += 1

    out_coords = list(
        zip(
            row_ids,
            rec_ids,
            dom_ids,
            r_slots,
            cell_keys,
            seg_ids,
            val_sw,
            flag_sw,
            val_thd,
            flag_thd,
            val_thd34,
            flag_thd34,
        )
    )
    return out_coords, len(cells_seen), len(domains_seen), len(segments_seen), filled_counts


def compute_sounding_round_ids(
    row_ids: list[int],
    flow_statuses: list[str],
    cell_keys: list[str],
    dom_ids: list[str],
    r_slots: list[int | None],
    crntis: list[Any],
    resource_ids: list[Any],
    *,
    srs_period_slots: int = 80,
) -> list[int]:
    """按 `(cell_key, crnti)` 以 `(COALESCE(radio_slot, file_row_id), file_row_id)` 顺序物化 UE 轮发周期 `sounding_round_id` (BIGINT)。

    分簇规则：
    - 仅对 `VALID_FLOW` 行按 UE 分簇（非 `VALID_FLOW` 行记为 0）；
    - 同簇内一旦 `resourceId` 重复出现、跨 `domain_id` 切换、或相邻时隙间隔超过 `srs_period_slots`（默认 80 slot），
      即开启新轮发周期（`sounding_round_id += 1`）；
    - 缺失 `resourceId` 时按 `radio_slot` 变化切分轮发；
    - 保证 `1T4R`（4 资源/轮 × 50 轮 = 200 行）与 `2T4R`（2 资源/轮 × 50 轮 = 100 行）均精确产出 50 个独立 `sounding_round_id`。
    """
    n = len(row_ids)
    out: list[int] = [0] * n
    if n == 0:
        return out

    # 保持 domain 首次出现顺序，避免字符串排序把 d10 排到 d2 前
    dom_order: dict[str, int] = {}
    for d in dom_ids:
        if d not in dom_order:
            dom_order[d] = len(dom_order)

    ue_groups: dict[tuple[str, int | None], list[int]] = collections.defaultdict(list)
    for idx in range(n):
        if flow_statuses[idx] != "VALID_FLOW":
            out[idx] = 0
            continue
        raw_c = crntis[idx]
        c_key = int(raw_c) if raw_c is not None else None
        ue_groups[(cell_keys[idx], c_key)].append(idx)

    max_span_slots = max(1, int(srs_period_slots)) * 2
    period_lim = max(1, int(srs_period_slots))

    for idxs in ue_groups.values():
        idxs_sorted = sorted(
            idxs,
            key=lambda i: (
                dom_order.get(dom_ids[i], 0),
                r_slots[i] if r_slots[i] is not None else row_ids[i],
                row_ids[i],
            ),
        )
        round_id = 0
        active_res: set[int] = set()
        prev_dom: str | None = None
        prev_slot: int | None = None
        cluster_start_slot: int | None = None

        for i in idxs_sorted:
            dom = dom_ids[i]
            slot = r_slots[i]
            raw_res = resource_ids[i]
            res_i = int(raw_res) if raw_res is not None else None

            start_new = False
            if round_id == 0:
                start_new = True
            elif dom != prev_dom:
                start_new = True
            elif res_i is not None:
                if res_i in active_res:
                    start_new = True
                elif slot is not None and prev_slot is not None:
                    if slot < prev_slot or (slot - prev_slot) > period_lim:
                        start_new = True
                    elif cluster_start_slot is not None and (slot - cluster_start_slot) > max_span_slots:
                        start_new = True
                elif slot is None and prev_slot is not None:
                    start_new = True
            else:
                if slot is None or prev_slot is None or slot != prev_slot:
                    start_new = True

            if start_new:
                round_id += 1
                active_res = {res_i} if res_i is not None else set()
                cluster_start_slot = slot
            else:
                if res_i is not None:
                    active_res.add(res_i)

            out[i] = round_id
            prev_dom = dom
            prev_slot = slot

    return out


def build_time_quadruple_cte_sql(
    read_src_sql: str,
    cols_set: set[str],
    *,
    where_sql: str = "TRUE",
    is_l2: bool = False,
    cte_name: str = "__tq",
) -> tuple[str, list[str]]:
    """构造标准时间四元组（ts_epoch_ms / ts_rel_sec / wall_time_hms / radio_time_label）的窄列 DuckDB CTE SQL。

    返回 `(cte_sql, join_key_cols)`，其中 `cte_sql` 不含前导 `WITH`，可直接嵌入 `WITH ... SELECT ...`；
    `join_key_cols` 为 1:1 连接主键列列表（优先 `['dataset_id', 'record_id']`）。
    """
    from .header_norm import sql_ident

    cols_ci = {c.lower(): c for c in cols_set}

    def _col(name: str) -> str | None:
        return cols_ci.get(name.lower())

    def _q(name: str | None) -> str:
        return f"src.{sql_ident(name)}" if name else "NULL"

    ds_c = _col("dataset_id")
    rec_c = _col("record_id")
    fid_c = _col("file_id")
    frid_c = _col("file_row_id")
    dom_c = _col("domain_id")
    rslot_c = _col("radio_slot")
    scs_c = _col("scs_khz")
    date_c = _col("uwDate")
    time_c = _col("uwTime")
    frm_c = _col("frmNum")
    subf_c = _col("subFrmNum")
    slotid_c = _col("slotId")
    slotno_c = _col("slotNo")
    slot_in_f_c = _col("slot_in_frame")
    tti_c = _col("tti") or _col("uwTtiCnt1")
    # 时间符号维度优先使用 ueSymPos，缺失时回退 symIdx
    sym_c = _col("ueSymPos") or _col("symIdx")

    join_keys: list[str] = []
    if ds_c and rec_c:
        join_keys = [ds_c, rec_c]
    elif ds_c and fid_c and frid_c:
        join_keys = [ds_c, fid_c, frid_c]
    elif rec_c:
        join_keys = [rec_c]
    elif frid_c:
        join_keys = [frid_c]

    key_selects = ", ".join(f"src.{sql_ident(k)} AS {sql_ident(k)}" for k in join_keys)
    key_names = ", ".join(sql_ident(k) for k in join_keys)
    key_prefix = (key_selects + ", ") if key_selects else ""
    key_pass = (key_names + ", ") if key_names else ""

    if frid_c:
        ord_expr = f"TRY_CAST(src.{sql_ident(frid_c)} AS BIGINT)"
    elif rec_c:
        ord_expr = f"TRY_CAST(src.{sql_ident(rec_c)} AS BIGINT)"
    else:
        ord_expr = "ROW_NUMBER() OVER ()"

    if ds_c and fid_c:
        file_part_expr = f"COALESCE(CAST(src.{sql_ident(ds_c)} AS VARCHAR), '') || '|' || COALESCE(CAST(src.{sql_ident(fid_c)} AS VARCHAR), '')"
    elif ds_c:
        file_part_expr = f"COALESCE(CAST(src.{sql_ident(ds_c)} AS VARCHAR), '')"
    elif fid_c:
        file_part_expr = f"COALESCE(CAST(src.{sql_ident(fid_c)} AS VARCHAR), '')"
    else:
        file_part_expr = "'0'"

    dom_expr = f"COALESCE(CAST(src.{sql_ident(dom_c)} AS VARCHAR), {file_part_expr})" if dom_c else file_part_expr
    rslot_expr = f"TRY_CAST(src.{sql_ident(rslot_c)} AS DOUBLE)" if rslot_c else "CAST(NULL AS DOUBLE)"

    if scs_c:
        slot_ms_expr = (
            f"CASE WHEN TRY_CAST(src.{sql_ident(scs_c)} AS DOUBLE) > 0 "
            f"THEN 15.0 / TRY_CAST(src.{sql_ident(scs_c)} AS DOUBLE) ELSE 0.5 END"
        )
        slots_per_subf_expr = (
            f"GREATEST(1, CAST(COALESCE(TRY_CAST(src.{sql_ident(scs_c)} AS BIGINT), 30) / 15 AS BIGINT))"
        )
    else:
        slot_ms_expr = "0.5"
        slots_per_subf_expr = "2"

    if time_c:
        tq = f"TRIM(CAST(src.{sql_ident(time_c)} AS VARCHAR))"
        t_clean_expr = (
            f"CASE WHEN NULLIF({tq}, '') IS NOT NULL THEN "
            f"CASE WHEN CONTAINS({tq}, ' ') THEN SPLIT_PART({tq}, ' ', 2) ELSE {tq} END "
            f"ELSE NULL END"
        )
    else:
        t_clean_expr = "CAST(NULL AS VARCHAR)"

    if date_c:
        dq = f"REPLACE(TRIM(CAST(src.{sql_ident(date_c)} AS VARCHAR)), '/', '-')"
        date_ms_expr = (
            f"COALESCE("
            f"CAST(EPOCH(TRY_CAST({dq} AS DATE)) AS DOUBLE) * 1000.0, "
            f"CAST(EPOCH(TRY_STRPTIME({dq}, '%Y-%m-%d')) AS DOUBLE) * 1000.0, "
            f"0.0)"
        )
    else:
        date_ms_expr = "0.0"

    frm_expr = f"TRY_CAST(src.{sql_ident(frm_c)} AS BIGINT)" if frm_c else "CAST(NULL AS BIGINT)"
    if slot_in_f_c:
        slot_disp_expr = f"TRY_CAST(src.{sql_ident(slot_in_f_c)} AS BIGINT)"
    elif slotno_c:
        slot_disp_expr = f"TRY_CAST(src.{sql_ident(slotno_c)} AS BIGINT)"
    elif subf_c and slotid_c:
        slot_disp_expr = (
            f"CASE WHEN TRY_CAST(src.{sql_ident(subf_c)} AS BIGINT) IS NOT NULL "
            f"AND TRY_CAST(src.{sql_ident(slotid_c)} AS BIGINT) IS NOT NULL "
            f"THEN TRY_CAST(src.{sql_ident(subf_c)} AS BIGINT) * ({slots_per_subf_expr}) "
            f"+ TRY_CAST(src.{sql_ident(slotid_c)} AS BIGINT) "
            f"ELSE TRY_CAST(src.{sql_ident(slotid_c)} AS BIGINT) END"
        )
    elif slotid_c:
        slot_disp_expr = f"TRY_CAST(src.{sql_ident(slotid_c)} AS BIGINT)"
    elif rslot_c:
        slot_disp_expr = f"(TRY_CAST(src.{sql_ident(rslot_c)} AS BIGINT) % (10 * ({slots_per_subf_expr})))"
    else:
        slot_disp_expr = "CAST(NULL AS BIGINT)"

    tti_expr = f"TRY_CAST(src.{sql_ident(tti_c)} AS BIGINT)" if tti_c else "CAST(NULL AS BIGINT)"
    if sym_c:
        sym_pos_expr = (
            f"CASE WHEN TRY_CAST(src.{sql_ident(sym_c)} AS DOUBLE) >= 0 "
            f"AND TRY_CAST(src.{sql_ident(sym_c)} AS DOUBLE) < 14 "
            f"THEN TRY_CAST(src.{sql_ident(sym_c)} AS DOUBLE) ELSE 0.0 END"
        )
    else:
        sym_pos_expr = "0.0"

    if is_l2:
        # L2 537 若采用模 1024 SFN 展开（未跨 10.24s 解绕），利用墙钟差自动解绕 10240ms 周期，同时保留秒内单调性
        l2_cycle_adj = """
            + CASE
                WHEN __dom_max_slot < (10240.0 / __slot_ms)
                 AND __unwrapped_wall_ms IS NOT NULL
                 AND ABS((__unwrapped_wall_ms - __dom_anchor_ms) - (__rslot - __dom_anchor_slot) * __slot_ms) > 5120.0
                THEN ROUND(((__unwrapped_wall_ms - __dom_anchor_ms) - (__rslot - __dom_anchor_slot) * __slot_ms) / 10240.0) * 10240.0
                ELSE 0.0
              END
        """
    else:
        l2_cycle_adj = ""

    radio_label_expr = """
        CASE
            WHEN wall_time_hms IS NOT NULL AND __frm IS NOT NULL AND __slot_disp IS NOT NULL
                THEN wall_time_hms || ' (SFN ' || CAST(__frm AS VARCHAR) || ', Slot ' || CAST(__slot_disp AS VARCHAR) || ')'
            WHEN wall_time_hms IS NOT NULL AND __frm IS NOT NULL
                THEN wall_time_hms || ' (SFN ' || CAST(__frm AS VARCHAR) || ')'
            WHEN wall_time_hms IS NOT NULL AND __tti IS NOT NULL
                THEN wall_time_hms || ' (TTI ' || CAST(__tti AS VARCHAR) || ')'
            WHEN wall_time_hms IS NOT NULL AND __rslot IS NOT NULL
                THEN wall_time_hms || ' (Slot ' || CAST(CAST(__rslot AS BIGINT) AS VARCHAR) || ')'
            WHEN wall_time_hms IS NOT NULL
                THEN wall_time_hms
            WHEN __frm IS NOT NULL AND __slot_disp IS NOT NULL
                THEN 'SFN ' || CAST(__frm AS VARCHAR) || ', Slot ' || CAST(__slot_disp AS VARCHAR)
            WHEN __tti IS NOT NULL
                THEN 'TTI ' || CAST(__tti AS VARCHAR)
            WHEN __rslot IS NOT NULL
                THEN 'Slot ' || CAST(CAST(__rslot AS BIGINT) AS VARCHAR)
            ELSE NULL
        END
    """

    p = cte_name
    cte_sql = f"""
    {p}_t0 AS (
        SELECT
            {key_prefix}
            {ord_expr} AS __ord,
            {file_part_expr} AS __fpart,
            {dom_expr} AS __dom,
            {rslot_expr} AS __rslot,
            {slot_ms_expr} AS __slot_ms,
            {t_clean_expr} AS __t_clean,
            {date_ms_expr} AS __date_ms,
            {frm_expr} AS __frm,
            {slot_disp_expr} AS __slot_disp,
            {tti_expr} AS __tti,
            {sym_pos_expr} AS __sym_pos
        FROM {read_src_sql} AS src
        WHERE {where_sql}
    ),
    {p}_t1 AS (
        SELECT
            {key_pass}
            __ord, __fpart, __dom, __rslot, __slot_ms, __frm, __slot_disp, __tti, __sym_pos,
            CASE
                WHEN __t_clean IS NOT NULL AND NULLIF(SPLIT_PART(__t_clean, '.', 1), '') IS NOT NULL
                THEN LPAD(SPLIT_PART(__t_clean, '.', 1), 8, '0')
                ELSE NULL
            END AS wall_time_hms,
            CASE
                WHEN __t_clean IS NOT NULL AND CONTAINS(__t_clean, '.') AND LENGTH(SPLIT_PART(__t_clean, '.', 2)) > 0
                     AND COALESCE(TRY_CAST('0.' || SPLIT_PART(__t_clean, '.', 2) AS DOUBLE), 0.0) > 0.0
                THEN TRUE
                ELSE FALSE
            END AS __has_frac_ms,
            CASE
                WHEN __t_clean IS NOT NULL
                 AND TRY_CAST(SPLIT_PART(SPLIT_PART(__t_clean, '.', 1), ':', 1) AS DOUBLE) IS NOT NULL
                THEN __date_ms
                   + TRY_CAST(SPLIT_PART(SPLIT_PART(__t_clean, '.', 1), ':', 1) AS DOUBLE) * 3600000.0
                   + COALESCE(TRY_CAST(SPLIT_PART(SPLIT_PART(__t_clean, '.', 1), ':', 2) AS DOUBLE), 0.0) * 60000.0
                   + COALESCE(TRY_CAST(SPLIT_PART(SPLIT_PART(__t_clean, '.', 1), ':', 3) AS DOUBLE), 0.0) * 1000.0
                   + CASE
                       WHEN CONTAINS(__t_clean, '.') AND LENGTH(SPLIT_PART(__t_clean, '.', 2)) > 0
                       THEN COALESCE(TRY_CAST('0.' || SPLIT_PART(__t_clean, '.', 2) AS DOUBLE), 0.0) * 1000.0
                       ELSE 0.0
                     END
                ELSE NULL
            END AS __raw_wall_ms
        FROM {p}_t0
    ),
    {p}_t2 AS (
        SELECT
            {key_pass}
            __ord, __fpart, __dom, __rslot, __slot_ms, __frm, __slot_disp, __tti, __sym_pos,
            wall_time_hms, __has_frac_ms, __raw_wall_ms,
            CASE
                WHEN __raw_wall_ms - LAG(__raw_wall_ms) OVER (PARTITION BY __fpart ORDER BY __ord) < -43200000.0
                    THEN 86400000.0
                WHEN __raw_wall_ms - LAG(__raw_wall_ms) OVER (PARTITION BY __fpart ORDER BY __ord) > 43200000.0
                    THEN -86400000.0
                ELSE 0.0
            END AS __mid_step_ms
        FROM {p}_t1
    ),
    {p}_t3 AS (
        SELECT
            {key_pass}
            __ord, __fpart, __dom, __rslot, __slot_ms, __frm, __slot_disp, __tti, __sym_pos,
            wall_time_hms, __has_frac_ms,
            __raw_wall_ms + SUM(__mid_step_ms) OVER (
                PARTITION BY __fpart ORDER BY __ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS __unwrapped_wall_ms
        FROM {p}_t2
    ),
    {p}_t4 AS (
        SELECT
            {key_pass}
            __ord, __dom, __rslot, __slot_ms, __frm, __slot_disp, __tti, __sym_pos,
            wall_time_hms, __has_frac_ms, __unwrapped_wall_ms,
            FIRST_VALUE(__rslot) OVER (
                PARTITION BY __dom ORDER BY __rslot ASC NULLS LAST, __ord ASC
            ) AS __dom_anchor_slot,
            FIRST_VALUE(__unwrapped_wall_ms IGNORE NULLS) OVER (
                PARTITION BY __dom ORDER BY __rslot ASC NULLS LAST, __ord ASC
            ) AS __dom_anchor_ms,
            MAX(__rslot) OVER (PARTITION BY __dom) AS __dom_max_slot,
            MIN(wall_time_hms) OVER (PARTITION BY __dom) AS __dom_min_hms,
            MAX(wall_time_hms) OVER (PARTITION BY __dom) AS __dom_max_hms,
            ROW_NUMBER() OVER (PARTITION BY __fpart, wall_time_hms ORDER BY __ord ASC) - 1 AS __same_sec_rn
        FROM {p}_t3
    ),
    {p}_t4b AS (
        SELECT
            {key_pass}
            __ord, __dom, __rslot, __slot_ms, __frm, __slot_disp, __tti, __sym_pos,
            wall_time_hms, __has_frac_ms, __unwrapped_wall_ms,
            __dom_anchor_slot, __dom_anchor_ms, __dom_min_hms, __dom_max_hms, __same_sec_rn,
            CASE
                WHEN __rslot IS NOT NULL AND __dom_anchor_slot IS NOT NULL
                THEN (__rslot - __dom_anchor_slot) * __slot_ms
                     + (__sym_pos / 14.0) * __slot_ms
                     {l2_cycle_adj}
                ELSE NULL
            END AS __dt_ms
        FROM {p}_t4
    ),
    {p}_t4c AS (
        SELECT
            {key_pass}
            __ord, __dom, __rslot, __slot_ms, __frm, __slot_disp, __tti, __sym_pos,
            wall_time_hms, __has_frac_ms, __unwrapped_wall_ms,
            __dom_anchor_ms, __dom_min_hms, __dom_max_hms, __same_sec_rn, __dt_ms,
            MAX(
                CASE WHEN __unwrapped_wall_ms IS NOT NULL AND __dt_ms IS NOT NULL
                THEN __unwrapped_wall_ms - __dt_ms ELSE NULL END
            ) OVER (PARTITION BY __dom) AS __cal_lb_ms,
            MIN(
                CASE WHEN __unwrapped_wall_ms IS NOT NULL AND __dt_ms IS NOT NULL
                THEN __unwrapped_wall_ms + (CASE WHEN __has_frac_ms THEN 1.0 ELSE 1000.0 END) - __dt_ms ELSE NULL END
            ) OVER (PARTITION BY __dom) AS __cal_ub_ms,
            MIN(__dt_ms) OVER (PARTITION BY __dom, __unwrapped_wall_ms) AS __sec_min_dt_ms,
            MAX(__dt_ms) OVER (PARTITION BY __dom, __unwrapped_wall_ms) AS __sec_max_dt_ms
        FROM {p}_t4b
    ),
    {p}_t5 AS (
        SELECT
            {key_pass}
            wall_time_hms, __frm, __slot_disp, __tti, __rslot,
            CASE
                WHEN __dt_ms IS NOT NULL AND __cal_lb_ms IS NOT NULL AND __cal_ub_ms IS NOT NULL AND __cal_lb_ms < __cal_ub_ms
                    THEN (
                        CASE
                            WHEN __dom_min_hms IS NOT NULL AND __dom_max_hms IS NOT NULL AND __dom_min_hms <> __dom_max_hms
                            THEN LEAST(__cal_ub_ms - 0.001, GREATEST(__cal_lb_ms, 0.5 * (__cal_lb_ms + __cal_ub_ms)))
                            ELSE __cal_lb_ms
                        END
                    ) + __dt_ms
                WHEN __dt_ms IS NOT NULL AND __unwrapped_wall_ms IS NOT NULL
                    THEN __unwrapped_wall_ms + (
                        CASE
                            WHEN __has_frac_ms THEN 0.0
                            WHEN (__sec_max_dt_ms - __sec_min_dt_ms) > 999.0
                                THEN (__dt_ms - __sec_min_dt_ms) * (999.0 / (__sec_max_dt_ms - __sec_min_dt_ms))
                            ELSE (__dt_ms - __sec_min_dt_ms)
                        END
                    )
                WHEN __rslot IS NOT NULL AND __dom_anchor_ms IS NOT NULL
                    THEN __dom_anchor_ms + COALESCE(__dt_ms, 0.0)
                WHEN __rslot IS NOT NULL
                    THEN __rslot * __slot_ms + (__sym_pos / 14.0) * __slot_ms
                WHEN __unwrapped_wall_ms IS NOT NULL
                    THEN __unwrapped_wall_ms + CAST(__same_sec_rn AS DOUBLE) * 0.001
                ELSE CAST(__ord AS DOUBLE) * __slot_ms
            END AS ts_epoch_ms
        FROM {p}_t4c
    ),
    {p} AS (
        SELECT
            {key_pass}
            ts_epoch_ms,
            (ts_epoch_ms - MIN(ts_epoch_ms) OVER ()) / 1000.0 AS ts_rel_sec,
            wall_time_hms,
            {radio_label_expr} AS radio_time_label
        FROM {p}_t5
    )
    """.strip()
    return cte_sql, join_keys

