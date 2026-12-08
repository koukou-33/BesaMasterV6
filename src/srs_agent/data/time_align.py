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
    try:
        return dt.datetime.fromisoformat(f"{ds}T{ts}").timestamp()
    except ValueError:
        for fmt in ("%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
            try:
                return dt.datetime.strptime(f"{ds} {ts}", fmt).timestamp()
            except ValueError:
                continue
        return None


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
    seg_gap_slots = int(round(segment_gap_sec / slot_sec))
    fill_max_gap_slots = int(round(fill_max_gap_sec / slot_sec))

    cell_states: dict[str, dict[str, Any]] = {}
    seg_last_slot: dict[tuple[str, str, int], tuple[int, int]] = {}
    seg_counter_by_ue: dict[tuple[str, str, int], int] = collections.defaultdict(int)

    domains_seen: set[str] = set()
    segments_seen: set[str] = set()
    cells_seen: set[str] = set()

    n = len(meta_rows)
    interim: list[dict[str, Any]] = []

    for row in meta_rows:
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
        rec_id = file_seq * 10_000_000 + f_rid

        if logic_cell is None:
            cell_key = "invalid_cell"
        else:
            inst_val = 0 if phy_inst is None else int(phy_inst)
            cell_key = f"{int(logic_cell)}_{inst_val}"
            cells_seen.add(cell_key)

        has_valid_time = (
            logic_cell is not None
            and frm is not None
            and subf is not None
            and slot_id is not None
            and 0 <= int(frm) < 1024
            and 0 <= int(subf) < 10
            and 0 <= int(slot_id) < slots_per_subframe
        )

        if not has_valid_time:
            dom_id = f"{file_id}_{cell_key}_audit"
            interim.append(
                {
                    "file_row_id": f_rid,
                    "record_id": rec_id,
                    "flow_status": flow_status,
                    "cell_key": cell_key,
                    "domain_id": dom_id,
                    "radio_slot": None,
                    "segment_id": f"{dataset_id}_{cell_key}_audit",
                    "comp_flag": comp_flag,
                    "vals": [sw_val, thd_val, thd34_val],
                }
            )
            continue

        slot_in_cycle = int(frm) * slots_per_frame + int(subf) * slots_per_subframe + int(slot_id)
        wall_ts = _parse_wall_epoch(uw_date, uw_time)

        st = cell_states.get(cell_key)
        if st is None:
            st = {
                "domain_seq": 0,
                "cycle_id": 0,
                "prev_slot_in_cycle": slot_in_cycle,
                "prev_wall_ts": wall_ts,
            }
            cell_states[cell_key] = st
        else:
            delta_raw = slot_in_cycle - st["prev_slot_in_cycle"]
            wall_gap = (
                (wall_ts - st["prev_wall_ts"])
                if (wall_ts is not None and st["prev_wall_ts"] is not None)
                else None
            )

            if wall_gap is not None and (wall_gap < -3.0 or wall_gap > 60.0):
                st["domain_seq"] += 1
                st["cycle_id"] = 0
            elif wall_gap is not None and wall_gap >= 5.0:
                est_cycles = (wall_gap - delta_raw * slot_sec) / cycle_sec
                nearest = round(est_cycles)
                if abs(est_cycles - nearest) > 0.25 or nearest < 0:
                    st["domain_seq"] += 1
                    st["cycle_id"] = 0
                else:
                    st["cycle_id"] += int(nearest)
            else:
                if delta_raw < -half_cycle_slots:
                    st["cycle_id"] += 1
                elif delta_raw < -500:
                    st["domain_seq"] += 1
                    st["cycle_id"] = 0

            st["prev_slot_in_cycle"] = slot_in_cycle
            if wall_ts is not None:
                st["prev_wall_ts"] = wall_ts

        dom_id = f"{file_id}_{cell_key}_d{st['domain_seq']}"
        domains_seen.add(dom_id)
        r_slot = int(st["cycle_id"] * cycle_slots + slot_in_cycle)

        if crnti is not None and flow_status == "VALID_FLOW":
            ue_key = (cell_key, dom_id, int(crnti))
            prev_seg = seg_last_slot.get(ue_key)
            if prev_seg is None or abs(r_slot - prev_seg[1]) > seg_gap_slots:
                seg_counter_by_ue[ue_key] += 1
            seg_seq = seg_counter_by_ue[ue_key]
            seg_last_slot[ue_key] = (seg_seq, r_slot)
            seg_id = f"{dataset_id}_{cell_key}_d{st['domain_seq']}_u{int(crnti)}_s{seg_seq}"
            segments_seen.add(seg_id)
        else:
            seg_id = f"{dataset_id}_{cell_key}_audit"

        interim.append(
            {
                "file_row_id": f_rid,
                "record_id": rec_id,
                "flow_status": flow_status,
                "cell_key": cell_key,
                "domain_id": dom_id,
                "radio_slot": r_slot,
                "segment_id": seg_id,
                "comp_flag": comp_flag,
                "vals": [sw_val, thd_val, thd34_val],
            }
        )

    filled_flags = [[False, False, False] for _ in range(n)]
    filled_counts = {col: 0 for col in CELL_CONTINUITY_FILL_COLS}

    domain_groups: dict[tuple[str, str], list[int]] = collections.defaultdict(list)
    for idx, item in enumerate(interim):
        if item["flow_status"] != "VALID_FLOW" or item["radio_slot"] is None:
            continue
        cf = item["comp_flag"]
        if cf is not None and int(cf) != 0:
            continue
        domain_groups[(item["cell_key"], item["domain_id"])].append(idx)

    for _, idxs in domain_groups.items():
        idxs_sorted = sorted(idxs, key=lambda i: (interim[i]["radio_slot"], interim[i]["file_row_id"]))
        for p_idx, col_name in enumerate(CELL_CONTINUITY_FILL_COLS):
            anchors: list[tuple[int, Any]] = [
                (interim[i]["radio_slot"], interim[i]["vals"][p_idx])
                for i in idxs_sorted
                if interim[i]["vals"][p_idx] is not None
            ]
            if len(anchors) < 2:
                continue

            distinct_transitions: list[Any] = []
            for _, v in anchors:
                if not distinct_transitions or distinct_transitions[-1] != v:
                    distinct_transitions.append(v)
            if len(distinct_transitions) >= 3:
                continue

            anchor_slots = [a[0] for a in anchors]
            for i in idxs_sorted:
                if interim[i]["vals"][p_idx] is not None:
                    continue
                s = interim[i]["radio_slot"]
                pos = bisect.bisect_left(anchor_slots, s)
                if pos < len(anchors) and anchor_slots[pos] == s:
                    same_vals = {
                        anchors[k][1]
                        for k in range(pos, len(anchors))
                        if anchor_slots[k] == s
                    }
                    if len(same_vals) == 1:
                        interim[i]["vals"][p_idx] = next(iter(same_vals))
                        filled_flags[i][p_idx] = True
                        filled_counts[col_name] += 1
                elif 0 < pos < len(anchors):
                    left_slot, left_val = anchors[pos - 1]
                    right_slot, right_val = anchors[pos]
                    if left_val == right_val and (right_slot - left_slot) <= fill_max_gap_slots:
                        interim[i]["vals"][p_idx] = left_val
                        filled_flags[i][p_idx] = True
                        filled_counts[col_name] += 1

    out_coords = [
        (
            it["file_row_id"],
            it["record_id"],
            it["domain_id"],
            it["radio_slot"],
            it["cell_key"],
            it["segment_id"],
            it["vals"][0],
            filled_flags[idx][0],
            it["vals"][1],
            filled_flags[idx][1],
            it["vals"][2],
            filled_flags[idx][2],
        )
        for idx, it in enumerate(interim)
    ]
    return out_coords, len(cells_seen), len(domains_seen), len(segments_seen), filled_counts
