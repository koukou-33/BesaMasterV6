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
