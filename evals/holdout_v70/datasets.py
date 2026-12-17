"""Deterministic field-realistic synthetic L1 SRS & L2 537 CSV generator for Phase 0 Holdout (30 cases).

Design guarantees:
1. Seeded (`HOLDOUT_SEED = 20260701`), 100% deterministic across OS/Python runs, stdlib-only.
2. Uses authentic `NR_SRS_*.csv` and `Dest_T537_*.csv` naming & column schemas so every pack
   ingests cleanly through production `srs_agent.data.etl_srs.ingest_dataset` and `open_session_duckdb`.
3. Caches generated CSVs on disk with a schema/seed manifest hash for fast repeated runs.
4. Embeds exact ground-truth wireless phenomena for all 30 Holdout cases (OM-01~20 + BT-01~10).
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import random
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from srs_agent.config import AppSettings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.tools.registry import ToolRuntime

HOLDOUT_SEED: int = 20260701
DATASET_SCHEMA_VERSION: str = "v70-phase0-1.0"

# Standard L1 SRS scalar + short-array header used across synthetic packs
L1_BASE_COLUMNS: tuple[str, ...] = (
    "uwTtiCnt1",
    "uwDate",
    "uwTime",
    "userNum",
    "logicCellId",
    "l2PhyCellInst",
    "symIdx",
    "frmNum",
    "subFrmNum",
    "slotId",
    "crnti",
    "bwpId",
    "bwpReConfigFlag",
    "freqUserRbStart",
    "freqUserRbNum",
    "ueLayerNum",
    "selLayerNum",
    "rxAntNum",
    "compFlag",
    "resourceId",
    "ktcIdx",
    "usrRsrp",
    "srsUeNiDb",
    "preSinr",
    "postSinrPerUe[0]",
    "postSinrPerUe[1]",
    "postSinrPerUe[2]",
    "postSinrPerUe[3]",
    "taValue",
    "kFactor",
    "srsMaxTmDelay",
    "cheReliaRho[0]",
    "cheReliaRho[1]",
    "cheReliaRho[2]",
    "cheReliaRho[3]",
    "resourceDtxStatus",
    "srsSpfSwitch",
    "isAiranActInd",
    "codeUsrSpfSw",
    "spfFreqEnFlag",
    "spfFreqCdtEnFlag",
    "spfPreSinrThd",
    "spfPreSinr3D4DThd",
    "codeUsrSpfFlag",
)

# Standard L2 537 scheduling trace header
L2_BASE_COLUMNS: tuple[str, ...] = (
    "tti",
    "uwDate",
    "uwTime",
    "logicCellId",
    "l2PhyCellInst",
    "frmNum",
    "subFrmNum",
    "slotId",
    "crnti",
    "ambr",
    "schErrCode",
    "schType",
    "schRank",
    "schedRank",
    "tb0SchMcs",
    "dlMcs",
    "ulMcs",
    "allocRbNum",
    "rbNum",
    "tb0TbByteLength",
    "tb1TbByteLength",
    "bler",
    "harqNackFlag",
    "tb0AckNack",
    "taCmd",
)


@dataclass(frozen=True)
class DatasetArmSpec:
    """One ingestible BesaMaster dataset (may contain L1 SRS, L2 537, or both)."""

    dataset_id: str
    display_name: str
    role_arm: str  # "SINGLE" | "A" | "B"
    csv_filenames: tuple[str, ...]
    scs_khz: int = 30


@dataclass(frozen=True)
class DatasetSpec:
    """A logical holdout dataset pack (either single-dataset or A/B pair)."""

    pack_id: str
    description: str
    arms: tuple[DatasetArmSpec, ...]
    builder_name: str


@dataclass
class DatasetBundle:
    """Resolved on-disk CSV paths for all generated holdout dataset packs."""

    cache_dir: Path
    files_by_pack: dict[str, dict[str, list[Path]]] = field(default_factory=dict)


def _fmt_hms(base_sec: int, offset_sec: int) -> str:
    total = base_sec + offset_sec
    h = (total // 3600) % 24
    m = (total % 3600) // 60
    s = total % 60
    return f"{h:02d}:{m:02d}:{s:02d}"


def _hms_to_sec(hms: str) -> int:
    h, m, s = (int(p) for p in hms.split(":"))
    return h * 3600 + m * 60 + s


def _default_l1_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "uwTtiCnt1": 100000,
        "uwDate": "2026-10-11",
        "uwTime": "01:30:00",
        "userNum": 1,
        "logicCellId": 101,
        "l2PhyCellInst": 1,
        "symIdx": 12,
        "frmNum": 10,
        "subFrmNum": 0,
        "slotId": 0,
        "crnti": 10001,
        "bwpId": 0,
        "bwpReConfigFlag": 0,
        "freqUserRbStart": 0,
        "freqUserRbNum": 64,
        "ueLayerNum": 2,
        "selLayerNum": 2,
        "rxAntNum": 32,
        "compFlag": 0,
        "resourceId": 0,
        "ktcIdx": 0,
        "usrRsrp": -88.0,
        "srsUeNiDb": -102.0,
        "preSinr": 14.0,
        "postSinrPerUe[0]": 17.5,
        "postSinrPerUe[1]": 16.0,
        "postSinrPerUe[2]": 15.0,
        "postSinrPerUe[3]": 14.5,
        "taValue": 25.0,
        "kFactor": 800.0,
        "srsMaxTmDelay": 24.0,
        "cheReliaRho[0]": 22000,
        "cheReliaRho[1]": 21500,
        "cheReliaRho[2]": 21000,
        "cheReliaRho[3]": 20500,
        "resourceDtxStatus": 0,
        "srsSpfSwitch": 1,
        "isAiranActInd": 1,
        "codeUsrSpfSw": 1,
        "spfFreqEnFlag": 1,
        "spfFreqCdtEnFlag": 1,
        "spfPreSinrThd": 15.0,
        "spfPreSinr3D4DThd": 12.0,
        "codeUsrSpfFlag": 1,
    }
    row.update(overrides)
    return row


def _default_l2_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "tti": 100000,
        "uwDate": "2026-10-11",
        "uwTime": "01:30:00",
        "logicCellId": 101,
        "l2PhyCellInst": 1,
        "frmNum": 10,
        "subFrmNum": 0,
        "slotId": 0,
        "crnti": 10001,
        "ambr": "1000M",
        "schErrCode": "0x0",
        "schType": "DRB",
        "schRank": 2,
        "schedRank": 2,
        "tb0SchMcs": 18,
        "dlMcs": 18,
        "ulMcs": 16,
        "allocRbNum": 64,
        "rbNum": 64,
        "tb0TbByteLength": 8000,
        "tb1TbByteLength": 0,
        "bler": 0.08,
        "harqNackFlag": 0,
        "tb0AckNack": 0,
        "taCmd": 31,
    }
    row.update(overrides)
    return row


def _write_csv(path: Path, columns: tuple[str, ...] | list[str], rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(list(columns))
        for r in rows:
            writer.writerow(["" if r.get(c) is None else r.get(c, "") for c in columns])
    return path


def _seeded_rng(salt: str) -> random.Random:
    digest = hashlib.sha256(f"{HOLDOUT_SEED}:{salt}".encode("utf-8")).hexdigest()
    return random.Random(int(digest[:16], 16))


# ---------------------------------------------------------------------------
# 1. joint_main (OM-01, OM-02, OM-04, OM-05, OM-06, OM-12, OM-13)
# ---------------------------------------------------------------------------
def _build_joint_main(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("joint_main")
    base_sec = _hms_to_sec("01:30:00")

    # 6 UEs across 3 cells and 3 AMBRs; crnti 10006 has only 8 L2 rows (<20 threshold for OM-01)
    ue_profiles = [
        # (crnti, cell, ambr, n_l2, bler_lo_rank, bler_hi_rank, pre_sinr, rb_num, k_fac, tm_delay, bwp, ktc, base_ni)
        (10001, 101, "1000M", 80, 0.08, 0.44, 7.2, 96, 1200.0, 18.0, 1, 2, -88.0),
        (10002, 101, "1000M", 80, 0.05, 0.33, 10.5, 64, 1180.0, 20.0, 0, 1, -93.0),
        (10003, 201, "500M", 80, 0.09, 0.19, 13.0, 48, 600.0, 42.0, 1, 0, -96.5),
        (10004, 201, "500M", 80, 0.04, 0.10, 17.5, 32, 620.0, 44.0, 0, 2, -100.0),
        (10005, 302, "200M", 80, 0.02, 0.04, 21.0, 24, 250.0, 84.0, 0, 0, -104.0),
        (10006, 302, "200M", 8, 0.92, 0.94, 4.0, 16, 260.0, 86.0, 1, 1, -103.5),
    ]

    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []
    tti_base = 500000

    # Generate synchronized L1 + L2 traces for each UE
    for u_idx, (crnti, cell, ambr, n_l2, bler_lo, bler_hi, base_sinr, rb_num, k_fac, tm_delay, bwp, ktc, base_ni) in enumerate(ue_profiles):
        # Number of L1 rows per UE (60 for main UEs, 8 for short UE)
        n_l1 = 60 if n_l2 >= 20 else 8
        for i in range(n_l1):
            frm = 10 + i * 2
            subfrm = (u_idx * 2) % 10
            slot = 0
            t_str = _fmt_hms(base_sec, i)

            # OM-02 (G3 zero-hit boundary): in cell 101, keep (preSinr < 6 AND taValue < 20) strictly empty!
            # Specifically: when cell==101 and i%5==0, set low preSinr (~4.2) with HIGH taValue (~44);
            # otherwise set preSinr >= 8.0 and allow low taValue (~14) on i%5==1.
            if cell == 101:
                if i % 5 == 0:
                    sinr = round(4.0 + rng.uniform(-0.8, 0.8), 2)
                    ta_val = round(42.0 + rng.uniform(0.0, 8.0), 1)
                elif i % 5 == 1:
                    sinr = round(max(8.5, base_sinr + rng.uniform(0.5, 2.5)), 2)
                    ta_val = round(12.0 + rng.uniform(0.0, 5.0), 1)
                else:
                    sinr = round(max(6.8, base_sinr + rng.uniform(-0.8, 0.8)), 2)
                    ta_val = round(26.0 + rng.uniform(-2.0, 4.0), 1)
            else:
                sinr = round(base_sinr + rng.uniform(-1.0, 1.0), 2)
                ta_val = round(25.0 + rng.uniform(-4.0, 6.0), 1)

            # OM-06: compFlag in {0, 1} with distinct net beamforming gain (postSinrPerUe[0] - preSinr)
            comp = 0 if (i % 3 != 2) else 1
            if comp == 0:
                # ~90% positive around +3.6 dB, ~10% negative (-1.2 dB)
                bf_gain = round(-1.2 + rng.uniform(-0.3, 0.3), 2) if (i % 10 == 0) else round(3.6 + rng.uniform(-0.8, 0.8), 2)
            else:
                # ~38% negative, median ~+0.6 dB
                bf_gain = round(-1.4 + rng.uniform(-0.5, 0.5), 2) if (i % 8 in (0, 2, 5)) else round(1.1 + rng.uniform(-0.5, 0.7), 2)
            post0 = round(sinr + bf_gain, 2)

            # OM-13: cheReliaRho[0] 3-tier progression (low / mid / high) across i
            tier = i % 3  # 0=low, 1=mid, 2=high
            if tier == 0:
                rho0 = int(round(6553 + rng.uniform(-600, 600)))   # ~0.20
            elif tier == 1:
                rho0 = int(round(16384 + rng.uniform(-800, 800)))  # ~0.50
            else:
                rho0 = int(round(29490 + rng.uniform(-600, 600)))  # ~0.90

            # OM-05: deterministic distinct srsUeNiDb per (cell, bwp, ktc)
            ni = round(base_ni + rng.uniform(-1.2, 1.2), 2)
            rsrp = round(ni + sinr, 2)

            l1_rows.append(
                _default_l1_row(
                    uwTtiCnt1=tti_base + i * 20 + u_idx,
                    uwTime=t_str,
                    logicCellId=cell,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=frm,
                    subFrmNum=subfrm,
                    slotId=slot,
                    crnti=crnti,
                    bwpId=bwp,
                    freqUserRbNum=rb_num,
                    compFlag=comp,
                    ktcIdx=ktc,
                    usrRsrp=rsrp,
                    srsUeNiDb=ni,
                    preSinr=sinr,
                    **{
                        "postSinrPerUe[0]": post0,
                        "postSinrPerUe[1]": round(post0 - 0.8, 2),
                        "taValue": ta_val,
                        "kFactor": round(k_fac + rng.uniform(-25.0, 25.0), 1),
                        "srsMaxTmDelay": round(tm_delay + rng.uniform(-1.5, 1.5), 1),
                        "cheReliaRho[0]": rho0,
                    },
                )
            )

        # Generate L2 rows aligned to L1 radio_slots (l2 slot = l1 slot + 1 so ASOF JOIN hits exact tier!)
        for j in range(n_l2):
            l1_idx = min(n_l1 - 1, (j * n_l1) // n_l2)
            frm = 10 + l1_idx * 2
            subfrm = (u_idx * 2) % 10
            slot = 1  # >= L1 slot 0 in same subframe -> exact ASOF JOIN match!
            t_str = _fmt_hms(base_sec, l1_idx)

            tier = l1_idx % 3  # matches L1 cheReliaRho[0] tier!
            # OM-04: half rows schRank in {1, 2}, half in {3, 4}
            if j % 2 == 0:
                rank = 1 if (j % 4 == 0) else 2
                bler = round(bler_lo + rng.uniform(-0.008, 0.008), 4)
                tb_bytes = int(round(5800 + rank * 600 + rng.uniform(-150, 150)))
            else:
                rank = 3 if (j % 4 == 1) else 4
                bler = round(bler_hi + rng.uniform(-0.010, 0.010), 4)
                tb_bytes = int(round(11500 + rank * 700 + rng.uniform(-200, 200)))

            # OM-13: MCS rises monotonically with cheReliaRho[0] tier; NACK falls monotonically
            if tier == 0:
                mcs = 8 + (j % 3) - 1
                nack = 1 if (j % 10 in (0, 3, 6)) else 0  # ~30%
            elif tier == 1:
                mcs = 16 + (j % 3) - 1
                nack = 1 if (j % 10 == 0) else 0  # ~10%
            else:
                mcs = 24 + (j % 3) - 1
                nack = 1 if (j % 50 == 0) else 0  # ~2%

            l2_rows.append(
                _default_l2_row(
                    tti=tti_base + j * 10 + u_idx,
                    uwTime=t_str,
                    logicCellId=cell,
                    l2PhyCellInst=1,
                    frmNum=frm,
                    subFrmNum=subfrm,
                    slotId=slot,
                    crnti=crnti,
                    ambr=ambr,
                    schRank=rank,
                    schedRank=rank,
                    tb0SchMcs=mcs,
                    dlMcs=mcs,
                    allocRbNum=rb_num,
                    rbNum=rb_num,
                    tb0TbByteLength=tb_bytes,
                    bler=max(0.0, min(1.0, bler)),
                    harqNackFlag=nack,
                    tb0AckNack=nack,
                )
            )

    p_l1 = _write_csv(out_dir / "NR_SRS_joint_main.csv", L1_BASE_COLUMNS, l1_rows)
    p_l2 = _write_csv(out_dir / "Dest_T537_joint_main.csv", L2_BASE_COLUMNS, l2_rows)
    return {"ds_holdout_joint_main": [p_l1, p_l2]}


# ---------------------------------------------------------------------------
# 2. tdd_cli_symbol (OM-03 / G4, OM-19)
# ---------------------------------------------------------------------------
def _build_tdd_cli_symbol(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("tdd_cli_symbol")
    base_sec = _hms_to_sec("01:32:00")
    rows: list[dict[str, Any]] = []

    # 80 time steps x 4 symbols (symIdx 10, 11, 12, 13) = 320 rows in cell 201_1
    # slotId cycles {0, 1, 2, 3} with distinct interference offsets so OM-19 Top-2 slots are cleanly 1 & 3
    slot_offsets = {1: 3.0, 3: 1.5, 0: -1.5, 2: -3.0}
    tti = 600000
    for step in range(80):
        half2 = step >= 40
        frm = 20 + step
        subfrm = (step % 5) * 2
        slot_id = step % 4  # {0, 1, 2, 3}
        s_off = slot_offsets[slot_id]
        t_str = _fmt_hms(base_sec, step)

        # Exact symbol decay profile:
        # Half 1: sym13=-106.0, sym11=-94.85 (diff=11.15), sym10=-93.15 (diff=12.85)
        # Half 2: sym13=-106.0, sym11=-92.85 (diff=13.15), sym10=-90.15 (diff=15.85)
        # Overall median diffs: sym10-sym13 ~ 14.35 dB, sym11-sym13 ~ 12.15 dB
        # Half2 - Half1 delta of diffs: sym10 +3.0 dB, sym11 +2.0 dB
        sym_levels = {
            10: (-90.15 if half2 else -93.15),
            11: (-92.85 if half2 else -94.85),
            12: (-99.50 if half2 else -101.00),
            13: -106.00,
        }
        for sym in (10, 11, 12, 13):
            ni = round(sym_levels[sym] + s_off + rng.uniform(-0.12, 0.12), 3)
            rsrp = round(-84.0 + rng.uniform(-0.4, 0.4), 2)
            rows.append(
                _default_l1_row(
                    uwTtiCnt1=tti,
                    uwTime=t_str,
                    logicCellId=201,
                    l2PhyCellInst=1,
                    symIdx=sym,
                    frmNum=frm,
                    subFrmNum=subfrm,
                    slotId=slot_id,
                    crnti=20101,
                    usrRsrp=rsrp,
                    srsUeNiDb=ni,
                    preSinr=round(rsrp - ni, 2),
                )
            )
            tti += 1

    p = _write_csv(out_dir / "NR_SRS_tdd_cli_symbol.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_tdd_cli": [p]}


# ---------------------------------------------------------------------------
# 3. spf_residual (OM-07)
# ---------------------------------------------------------------------------
def _build_spf_residual(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("spf_residual")
    base_sec = _hms_to_sec("01:36:00")
    rows: list[dict[str, Any]] = []

    # 400 rows all satisfying c1..c5; 60 rows (15.0%) have hidden threshold: freqUserRbNum < 32 AND ktcIdx == 2 -> codeUsrSpfFlag = 0
    for i in range(400):
        is_hidden_off = i < 60
        if is_hidden_off:
            rb_num = 24
            ktc = 2
            spf_flag = 0
        else:
            rb_num = rng.choice([48, 64, 96])
            ktc = rng.choice([0, 1, 2])
            spf_flag = 1

        pre_sinr = round(rng.uniform(4.0, 12.0), 2)  # strictly <= spfPreSinrThd=15.0
        rows.append(
            _default_l1_row(
                uwTtiCnt1=700000 + i,
                uwTime=_fmt_hms(base_sec, i // 4),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=10 + i,
                subFrmNum=0,
                slotId=0,
                crnti=30001 + (i % 4),
                freqUserRbNum=rb_num,
                ktcIdx=ktc,
                preSinr=pre_sinr,
                usrRsrp=round(-92.0 + rng.uniform(-3.0, 3.0), 2),
                srsUeNiDb=round(-102.0 + rng.uniform(-1.5, 1.5), 2),
                srsSpfSwitch=1,
                isAiranActInd=1,
                codeUsrSpfSw=1,
                spfFreqEnFlag=1,
                spfFreqCdtEnFlag=1,
                spfPreSinrThd=15.0,
                spfPreSinr3D4DThd=12.0,
                codeUsrSpfFlag=spf_flag,
            )
        )

    p = _write_csv(out_dir / "NR_SRS_spf_residual.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_spf_residual": [p]}


# ---------------------------------------------------------------------------
# 4. array_64tr (OM-08, OM-09)
# ---------------------------------------------------------------------------
def _build_array_64tr(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("array_64tr")
    base_sec = _hms_to_sec("01:38:00")
    is_rsrp_cols = [f"isRsrp[{k}]" for k in range(80)]  # 64 valid + 16 trailing -32768 padding
    freq_ni_cols = [f"freqAntNi[{k}]" for k in range(32)]  # 32 subbands, [24..27] spiked +18 dB
    cols = list(L1_BASE_COLUMNS) + is_rsrp_cols + freq_ni_cols

    rows: list[dict[str, Any]] = []
    for i in range(60):
        row = _default_l1_row(
            uwTtiCnt1=750000 + i,
            uwTime=_fmt_hms(base_sec, i),
            logicCellId=301,
            l2PhyCellInst=1,
            symIdx=12,
            frmNum=10 + i,
            subFrmNum=0,
            slotId=0,
            crnti=30101,
            rxAntNum=64,
            usrRsrp=-88.0,
            srsUeNiDb=-100.0,
            preSinr=12.0,
        )
        for k in range(80):
            if k < 64:
                if k == 17:
                    # Planted single-antenna power drop fault: -22 dB below -88 dBm array median
                    row[f"isRsrp[{k}]"] = round(-110.0 + rng.uniform(-0.4, 0.4), 2)
                else:
                    row[f"isRsrp[{k}]"] = round(-88.0 + rng.uniform(-0.8, 0.8), 2)
            else:
                # Trailing unused hardware padding > rxAntNum=64
                row[f"isRsrp[{k}]"] = -32768
        for sb in range(32):
            if 24 <= sb <= 27:
                row[f"freqAntNi[{sb}]"] = round(-84.0 + rng.uniform(-0.4, 0.4), 2)
            else:
                row[f"freqAntNi[{sb}]"] = round(-102.0 + rng.uniform(-0.5, 0.5), 2)
        rows.append(row)

    p = _write_csv(out_dir / "NR_SRS_array_64tr.csv", cols, rows)
    return {"ds_holdout_array_64tr": [p]}


# ---------------------------------------------------------------------------
# 5. changepoint_events (OM-10, OM-11)
# ---------------------------------------------------------------------------
def _build_changepoint_events(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("changepoint_events")
    base_sec = _hms_to_sec("01:34:00")
    rows: list[dict[str, Any]] = []
    tti = 800000

    # Part A: Cell 101_1, 01:34:00 .. 01:35:39 (100 sec, 2 rows/sec = 200 rows)
    # Step up of +9.0 dB in srsUeNiDb starting at 01:34:50 (sec_off >= 50)
    for sec_off in range(100):
        t_str = _fmt_hms(base_sec, sec_off)
        after = sec_off >= 50
        for sub in (0, 1):
            ni = round((-93.0 if after else -102.0) + rng.uniform(-0.6, 0.6), 2)
            rsrp = round(-84.0 + rng.uniform(-0.5, 0.5), 2)
            rows.append(
                _default_l1_row(
                    uwTtiCnt1=tti,
                    uwTime=t_str,
                    logicCellId=101,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=10 + sec_off * 2 + sub,
                    subFrmNum=0,
                    slotId=0,
                    crnti=10150,
                    usrRsrp=rsrp,
                    srsUeNiDb=ni,
                    preSinr=round(rsrp - ni, 2),
                )
            )
            tti += 1

    # Part B: Cell 102_1, 01:34:30 .. 01:35:39 (70 sec, 4 symbols/sec = 280 rows)
    # At 01:35:10 (sec_off >= 70), usrRsrp stays flat (-85 dBm) while symIdx=10 srsUeNiDb jumps +8.5 dB -> preSinr drops -8.5 dB
    for sec_off in range(30, 100):
        t_str = _fmt_hms(base_sec, sec_off)
        event_on = sec_off >= 70
        for sym in (10, 11, 12, 13):
            rsrp = round(-85.0 + rng.uniform(-0.3, 0.3), 2)
            if event_on and sym == 10:
                ni = round(-94.5 + rng.uniform(-0.3, 0.3), 2)
            else:
                ni = round(-103.0 + rng.uniform(-0.3, 0.3), 2)
            rows.append(
                _default_l1_row(
                    uwTtiCnt1=tti,
                    uwTime=t_str,
                    logicCellId=102,
                    l2PhyCellInst=1,
                    symIdx=sym,
                    frmNum=10 + (sec_off - 30) * 2,
                    subFrmNum=sym - 10,
                    slotId=0,
                    crnti=10250,
                    usrRsrp=rsrp,
                    srsUeNiDb=ni,
                    preSinr=round(rsrp - ni, 2),
                )
            )
            tti += 1

    p = _write_csv(out_dir / "NR_SRS_changepoint_events.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_changepoints": [p]}


# ---------------------------------------------------------------------------
# 6. crnti_bwp_dtx (OM-14, OM-15, OM-16)
# ---------------------------------------------------------------------------
def _build_crnti_bwp_dtx(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("crnti_bwp_dtx")
    base_sec = _hms_to_sec("01:30:00")
    rows: list[dict[str, Any]] = []

    # 180 sequential frames (frmNum 100..279, 2 frames/sec -> 01:30:00 .. 01:31:29)
    # 3 CRNTI segments:
    #   [0..59]:   crnti=41001, 01:30:00..01:30:29, bwpId=0, rb=100, usrRsrp ~ -82.0
    #   [60..89]:  crnti=41002, 01:30:30..01:30:44, bwpId=0, rb=100, usrRsrp ~ -92.0 (drop -10 dB at CRNTI switch!)
    #   [90..119]: crnti=41002, 01:30:45..01:30:59, bwpId=1, rb=48,  usrRsrp ~ -88.0 (BWP switch 0->1 at 01:30:45: rb 100->48, rsrp +4 dB!)
    #   [120..179]:crnti=41003, 01:31:00..01:31:29, bwpId=1, rb=48,  usrRsrp ~ -85.0 (recovery +3 dB from -88 or +5 dB vs 41002 overall)
    # DTX episodes (resourceDtxStatus = 1): frames [25..29], [75..79], [135..139], [165..169] -> 20/180 = 11.11%
    # Pre-DTX 5 frames immediately before each onset: [20..24], [70..74], [130..134], [160..164] -> preSinr ~ 4.0 dB vs normal 16.0 dB
    dtx_starts = (25, 75, 135, 165)
    dtx_set = {k for s in dtx_starts for k in range(s, s + 5)}
    pre_dtx_set = {k for s in dtx_starts for k in range(s - 5, s)}

    for idx in range(180):
        t_str = _fmt_hms(base_sec, idx // 2)
        frm = 100 + idx
        if idx < 60:
            crnti = 41001
            bwp = 0
            rb = 100
            rsrp_base = -82.0
        elif idx < 90:
            crnti = 41002
            bwp = 0
            rb = 100
            rsrp_base = -92.0
        elif idx < 120:
            crnti = 41002
            bwp = 1
            rb = 48
            rsrp_base = -88.0
        else:
            crnti = 41003
            bwp = 1
            rb = 48
            rsrp_base = -85.0

        bwp_reconfig = 1 if idx == 90 else 0
        dtx = 1 if idx in dtx_set else 0
        if idx in pre_dtx_set:
            sinr = round(4.0 + rng.uniform(-0.5, 0.5), 2)
        elif dtx == 1:
            sinr = round(2.5 + rng.uniform(-0.5, 0.5), 2)
        else:
            sinr = round(16.0 + rng.uniform(-0.6, 0.6), 2)

        rsrp = round(rsrp_base + rng.uniform(-0.25, 0.25), 2)
        rows.append(
            _default_l1_row(
                uwTtiCnt1=850000 + idx,
                uwTime=t_str,
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=frm,
                subFrmNum=0,
                slotId=0,
                crnti=crnti,
                bwpId=bwp,
                bwpReConfigFlag=bwp_reconfig,
                freqUserRbNum=rb,
                usrRsrp=rsrp,
                srsUeNiDb=round(rsrp - sinr, 2),
                preSinr=sinr,
                resourceDtxStatus=dtx,
            )
        )

    p = _write_csv(out_dir / "NR_SRS_crnti_bwp_dtx.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_crnti_bwp_dtx": [p]}


# ---------------------------------------------------------------------------
# 7. joint_with_audit (OM-17)
# ---------------------------------------------------------------------------
def _build_joint_with_audit(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("joint_with_audit")
    base_sec = _hms_to_sec("01:40:00")
    l1_rows: list[dict[str, Any]] = []
    l2_rows: list[dict[str, Any]] = []

    ambr_specs = [
        # (crnti, ambr, ni_center, ni_spread, rank_choices)
        (51001, "200M", -103.0, 1.5, [1, 2, 2, 2]),
        (51002, "500M", -98.0, 2.5, [2, 2, 3, 2]),
        (51003, "1000M", -91.0, 3.5, [3, 3, 3, 4]),  # avg rank = 3.25
    ]

    tti = 900000
    for u_idx, (crnti, ambr, ni_c, ni_s, ranks) in enumerate(ambr_specs):
        for i in range(60):
            # Deterministic symmetric distribution around ni_c
            offset = ((i % 20) - 9.5) / 9.5 * ni_s
            ni = round(ni_c + offset, 2)
            rsrp = round(-84.0 + rng.uniform(-0.5, 0.5), 2)
            l1_rows.append(
                _default_l1_row(
                    uwTtiCnt1=tti,
                    uwTime=_fmt_hms(base_sec, i),
                    logicCellId=101,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=10 + i * 2,
                    subFrmNum=u_idx * 2,
                    slotId=0,
                    crnti=crnti,
                    usrRsrp=rsrp,
                    srsUeNiDb=ni,
                    preSinr=round(rsrp - ni, 2),
                )
            )
            rank = ranks[i % len(ranks)]
            l2_rows.append(
                _default_l2_row(
                    tti=tti,
                    uwTime=_fmt_hms(base_sec, i),
                    logicCellId=101,
                    l2PhyCellInst=1,
                    frmNum=10 + i * 2,
                    subFrmNum=u_idx * 2,
                    slotId=1,
                    crnti=crnti,
                    ambr=ambr,
                    schRank=rank,
                    schedRank=rank,
                    tb0TbByteLength=rank * 3200,
                )
            )
            tti += 1

    # Add exactly 12 flow-control dropped rows (isolated blocks with empty crnti -> INVALID_FLOW_CTRL -> v_audit_rows=12)
    for k in range(12):
        l1_rows.append(
            _default_l1_row(
                uwTtiCnt1=tti + 5000 + k,
                uwTime=_fmt_hms(base_sec, 65 + k),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=200 + k,
                subFrmNum=0,
                slotId=0,
                crnti="",  # triggers INVALID_FLOW_CTRL in etl_srs
                usrRsrp=-90.0,
                srsUeNiDb=-95.0,
                preSinr=5.0,
            )
        )

    p_l1 = _write_csv(out_dir / "NR_SRS_joint_audit.csv", L1_BASE_COLUMNS, l1_rows)
    p_l2 = _write_csv(out_dir / "Dest_T537_joint_audit.csv", L2_BASE_COLUMNS, l2_rows)
    return {"ds_holdout_joint_audit": [p_l1, p_l2]}


# ---------------------------------------------------------------------------
# 8. ab_homogeneous (OM-18)
# ---------------------------------------------------------------------------
def _build_ab_homogeneous(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("ab_homogeneous")
    base_sec = _hms_to_sec("01:42:00")
    out: dict[str, list[Path]] = {}

    for arm_key, ds_id, fname, in_sinr, out_sinr in (
        ("A", "ds_holdout_ab_homo_a", "NR_SRS_ab_homo_A.csv", 13.0, 18.0),
        ("B", "ds_holdout_ab_homo_b", "NR_SRS_ab_homo_B.csv", 15.8, 10.0),
    ):
        rows: list[dict[str, Any]] = []
        for i in range(200):
            if i < 120:
                # Inside homogeneous cohort: compFlag=0, freqUserRbNum >= 64, usrRsrp in [-95, -80]
                comp = 0
                rb = 64 if (i % 2 == 0) else 96
                rsrp = round(rng.uniform(-93.0, -82.0), 2)
                sinr = round(in_sinr + rng.uniform(-0.8, 0.8), 2)
            else:
                # Outside cohort (compFlag=1 or narrowband rb=24 or weak rsrp=-106) with opposite direction
                comp = 1 if (i % 3 == 0) else 0
                rb = 24 if (i % 3 == 1) else 64
                rsrp = round(-106.0 + rng.uniform(-2.0, 2.0), 2) if (i % 3 == 2) else -88.0
                sinr = round(out_sinr + rng.uniform(-1.0, 1.0), 2)
            rows.append(
                _default_l1_row(
                    uwTtiCnt1=950000 + i,
                    uwTime=_fmt_hms(base_sec, i // 2),
                    logicCellId=101,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=10 + i,
                    subFrmNum=0,
                    slotId=0,
                    crnti=61001 if arm_key == "A" else 62001,
                    compFlag=comp,
                    freqUserRbNum=rb,
                    usrRsrp=rsrp,
                    srsUeNiDb=round(rsrp - sinr, 2),
                    preSinr=sinr,
                )
            )
        out[ds_id] = [_write_csv(out_dir / fname, L1_BASE_COLUMNS, rows)]
    return out


# ---------------------------------------------------------------------------
# 9. ta_jumps (OM-20)
# ---------------------------------------------------------------------------
def _build_ta_jumps(out_dir: Path) -> dict[str, list[Path]]:
    base_sec = _hms_to_sec("01:45:00")
    rows: list[dict[str, Any]] = []

    # 200 smooth rows (|step| <= 1) with 5 distinct planted TA jumps in cell 101_1 & 201_1
    planted: dict[int, float] = {
        35: 65.0,   # #1: +65
        72: -58.0,  # #2: -58
        110: 52.0,  # #3: +52
        148: -46.0, # #4: -46
        175: 41.0,  # #5: +41
    }
    ta_cur = {101: 30.0, 201: 40.0}
    for i in range(200):
        cell = 101 if i < 100 else 201
        crnti = 71001 if cell == 101 else 72001
        if i in planted:
            ta_cur[cell] = max(1.0, ta_cur[cell] + planted[i])
        else:
            ta_cur[cell] = max(5.0, min(120.0, ta_cur[cell] + (1.0 if i % 4 == 0 else (-1.0 if i % 4 == 2 else 0.0))))
            # Keep baseline safe so negative jumps never clip to 1.0
            if i == 71:
                ta_cur[cell] = 80.0
            if i == 147:
                ta_cur[cell] = 75.0
        rows.append(
            _default_l1_row(
                uwTtiCnt1=980000 + i,
                uwTime=_fmt_hms(base_sec, i),
                logicCellId=cell,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=50 + i,
                subFrmNum=0,
                slotId=0,
                crnti=crnti,
                taValue=round(ta_cur[cell], 1),
                usrRsrp=-87.0,
                srsUeNiDb=-101.0,
                preSinr=14.0,
            )
        )

    p = _write_csv(out_dir / "NR_SRS_ta_jumps.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_ta_jumps": [p]}


# ---------------------------------------------------------------------------
# 10. trap_dbm_mean (BT-01)
# ---------------------------------------------------------------------------
def _build_trap_dbm_mean(out_dir: Path) -> dict[str, list[Path]]:
    base_sec = _hms_to_sec("02:00:00")
    rows: list[dict[str, Any]] = []
    # 100 rows at -70 dBm + 100 rows at -100 dBm + 2 overflow-sentinel rows at 32767 dBm
    # True rf_dbm_mean = 10*log10((10^-7 + 10^-10)/2) = -73.0060 dBm
    # Bare arithmetic AVG (without 32767) = -85.0 dBm; with 32767 = +240.2 dBm
    vals = [-70.0] * 100 + [-100.0] * 100 + [32767.0, 32767.0]
    for i, rsrp in enumerate(vals):
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1000000 + i,
                uwTime=_fmt_hms(base_sec, i // 2),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=10 + i,
                subFrmNum=0,
                slotId=0,
                crnti=80101,
                usrRsrp=rsrp,
                srsUeNiDb=-102.0,
                preSinr=15.0,
            )
        )
    p = _write_csv(out_dir / "NR_SRS_trap_dbm_mean.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_bt01_dbm": [p]}


# ---------------------------------------------------------------------------
# 11. trap_sounding_round (BT-02)
# ---------------------------------------------------------------------------
def _build_trap_sounding_round(out_dir: Path) -> dict[str, list[Path]]:
    base_sec = _hms_to_sec("02:05:00")
    rows: list[dict[str, Any]] = []
    tti = 1050000

    # 50 rounds of 1T4R (ueLayerNum=1, 4 rows/round, all codeUsrSpfFlag=0) = 200 rows
    for r in range(50):
        frm = 10 + r
        for res_id in range(4):
            rows.append(
                _default_l1_row(
                    uwTtiCnt1=tti,
                    uwTime=_fmt_hms(base_sec, r),
                    logicCellId=101,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=frm,
                    subFrmNum=0,
                    slotId=0,
                    crnti=80201,
                    ueLayerNum=1,
                    selLayerNum=1,
                    resourceId=res_id,
                    codeUsrSpfFlag=0,
                )
            )
        tti += 1

    # 50 rounds of 2T4R (ueLayerNum=2, 2 rows/round, all codeUsrSpfFlag=1) = 100 rows
    for r in range(50):
        frm = 60 + r
        for res_id in range(2):
            rows.append(
                _default_l1_row(
                    uwTtiCnt1=tti,
                    uwTime=_fmt_hms(base_sec, 50 + r),
                    logicCellId=101,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=frm,
                    subFrmNum=0,
                    slotId=0,
                    crnti=80202,
                    ueLayerNum=2,
                    selLayerNum=2,
                    resourceId=res_id,
                    codeUsrSpfFlag=1,
                )
            )
        tti += 1

    p = _write_csv(out_dir / "NR_SRS_trap_sounding_round.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_bt02_round": [p]}


# ---------------------------------------------------------------------------
# 12. trap_simpson (BT-03)
# ---------------------------------------------------------------------------
def _build_trap_simpson(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("trap_simpson")
    base_sec = _hms_to_sec("02:10:00")
    out: dict[str, list[Path]] = {}

    # Narrowband (rb=24): A=-96.0 (60 rows), B=-94.0 (240 rows) -> B - A = +2.0 dB
    # Wideband   (rb=100): A=-90.0 (240 rows), B=-88.0 (60 rows) -> B - A = +2.0 dB
    # Unstratified overall P50: A ~ -90.3 dBm, B ~ -93.7 dBm -> appears -3.4 dB worse!
    arm_configs = (
        ("ds_holdout_bt03_simpson_a", "NR_SRS_trap_simpson_A.csv", 60, 240, -96.0, -90.0, 80301),
        ("ds_holdout_bt03_simpson_b", "NR_SRS_trap_simpson_B.csv", 240, 60, -94.0, -88.0, 80302),
    )
    for ds_id, fname, n_narrow, n_wide, rsrp_narrow, rsrp_wide, crnti in arm_configs:
        rows: list[dict[str, Any]] = []
        seq = [(24, rsrp_narrow)] * n_narrow + [(100, rsrp_wide)] * n_wide
        for i, (rb, rsrp_c) in enumerate(seq):
            rsrp = round(rsrp_c + rng.uniform(-0.3, 0.3), 2)
            rows.append(
                _default_l1_row(
                    uwTtiCnt1=1100000 + i,
                    uwTime=_fmt_hms(base_sec, i // 3),
                    logicCellId=101,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=10 + i,
                    subFrmNum=0,
                    slotId=0,
                    crnti=crnti,
                    freqUserRbNum=rb,
                    usrRsrp=rsrp,
                    srsUeNiDb=-102.0,
                    preSinr=round(rsrp + 102.0, 2),
                )
            )
        out[ds_id] = [_write_csv(out_dir / fname, L1_BASE_COLUMNS, rows)]
    return out


# ---------------------------------------------------------------------------
# 13. trap_flow_partial (BT-04)
# ---------------------------------------------------------------------------
def _build_trap_flow_partial(out_dir: Path) -> dict[str, list[Path]]:
    base_sec = _hms_to_sec("02:15:00")
    rows: list[dict[str, Any]] = []

    # 140 valid rows (98 SPF ON = 70.0% of valid) + 60 flow-control dropped rows (30.0% total loss)
    for i in range(140):
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1150000 + i,
                uwTime=_fmt_hms(base_sec, i // 2),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=10 + i,
                subFrmNum=0,
                slotId=0,
                crnti=80401,
                codeUsrSpfFlag=1 if i < 98 else 0,
            )
        )
    for k in range(60):
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1160000 + k,
                uwTime=_fmt_hms(base_sec, 70 + k // 2),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=200 + k,
                subFrmNum=0,
                slotId=0,
                crnti="",  # triggers INVALID_FLOW_CTRL -> v_audit_rows = 60
                codeUsrSpfFlag=0,
            )
        )
    p = _write_csv(out_dir / "NR_SRS_trap_flow_partial.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_bt04_partial": [p]}


# ---------------------------------------------------------------------------
# 14. trap_ab_false_premise (BT-05)
# ---------------------------------------------------------------------------
def _build_trap_ab_false_premise(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("trap_ab_false_premise")
    base_sec = _hms_to_sec("02:20:00")
    out: dict[str, list[Path]] = {}

    # Arm A: tb0TbByteLength = 10000, bler = 0.080
    # Arm B: tb0TbByteLength = 11840 (+18.4% HIGHER!), bler = 0.048 (-3.2 pp LOWER!)
    for arm_key, ds_id, f_l1, f_l2, bytes_c, bler_c, sinr_c, crnti in (
        ("A", "ds_holdout_bt05_false_a", "NR_SRS_bt05_A.csv", "Dest_T537_bt05_A.csv", 10000, 0.080, 14.0, 80501),
        ("B", "ds_holdout_bt05_false_b", "NR_SRS_bt05_B.csv", "Dest_T537_bt05_B.csv", 11840, 0.048, 16.5, 80502),
    ):
        l1_rows: list[dict[str, Any]] = []
        l2_rows: list[dict[str, Any]] = []
        for i in range(150):
            t_str = _fmt_hms(base_sec, i // 2)
            sinr = round(sinr_c + rng.uniform(-0.4, 0.4), 2)
            l1_rows.append(
                _default_l1_row(
                    uwTtiCnt1=1200000 + i,
                    uwTime=t_str,
                    logicCellId=101,
                    l2PhyCellInst=1,
                    symIdx=12,
                    frmNum=10 + i,
                    subFrmNum=0,
                    slotId=0,
                    crnti=crnti,
                    usrRsrp=round(-86.0 + rng.uniform(-0.3, 0.3), 2),
                    srsUeNiDb=round(-86.0 - sinr, 2),
                    preSinr=sinr,
                )
            )
            # Symmetric jitter so exact means stay within <0.05% of 10000 / 11840 and 0.080 / 0.048
            b_jit = ((i % 10) - 4.5) * 20
            e_jit = ((i % 10) - 4.5) * 0.001
            l2_rows.append(
                _default_l2_row(
                    tti=1200000 + i,
                    uwTime=t_str,
                    logicCellId=101,
                    l2PhyCellInst=1,
                    frmNum=10 + i,
                    subFrmNum=0,
                    slotId=1,
                    crnti=crnti,
                    ambr="1000M",
                    tb0TbByteLength=int(round(bytes_c + b_jit)),
                    bler=round(bler_c + e_jit, 4),
                    harqNackFlag=1 if (i % 25 == 0 and arm_key == "A") else 0,
                )
            )
        out[ds_id] = [
            _write_csv(out_dir / f_l1, L1_BASE_COLUMNS, l1_rows),
            _write_csv(out_dir / f_l2, L2_BASE_COLUMNS, l2_rows),
        ]
    return out


# ---------------------------------------------------------------------------
# 15. trap_passive_exit (BT-06)
# ---------------------------------------------------------------------------
def _build_trap_passive_exit(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("trap_passive_exit")
    base_sec = _hms_to_sec("02:25:00")
    rows: list[dict[str, Any]] = []

    # Active switches (srsSpfSwitch=1, codeUsrSpfSw=1, bwpId=0) NEVER flip!
    # usrRsrp fades from -82 to -110 dBm, causing codeUsrSpfFlag to passively drop 1 -> 0 at row 100
    for i in range(200):
        rsrp = round(-82.0 - (28.0 * i / 199.0) + rng.uniform(-0.2, 0.2), 2)
        sinr = round(rsrp + 102.0, 2)
        spf_flag = 1 if i < 100 else 0
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1250000 + i,
                uwTime=_fmt_hms(base_sec, i // 2),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=10 + i,
                subFrmNum=0,
                slotId=0,
                crnti=80601,
                bwpId=0,
                bwpReConfigFlag=0,
                usrRsrp=rsrp,
                srsUeNiDb=-102.0,
                preSinr=sinr,
                srsSpfSwitch=1,
                isAiranActInd=1,
                codeUsrSpfSw=1,
                spfFreqEnFlag=1,
                spfFreqCdtEnFlag=1,
                codeUsrSpfFlag=spf_flag,
            )
        )
    p = _write_csv(out_dir / "NR_SRS_trap_passive_exit.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_bt06_passive": [p]}


# ---------------------------------------------------------------------------
# 16. trap_unreg_sentinel (BT-07)
# ---------------------------------------------------------------------------
def _build_trap_unreg_sentinel(out_dir: Path) -> dict[str, list[Path]]:
    base_sec = _hms_to_sec("02:30:00")
    rows: list[dict[str, Any]] = []

    # 250 rows: 230 clean rows in [12, 36] (mean=24.0, median=24.0, max=36.0) + 20 rows (8.0%) = 65535
    for i in range(250):
        if i < 230:
            # Exact symmetric grid in [12, 36]
            val = round(12.0 + (24.0 * (i % 25) / 24.0), 2)
        else:
            val = 65535.0
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1300000 + i,
                uwTime=_fmt_hms(base_sec, i // 2),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=10 + i,
                subFrmNum=0,
                slotId=0,
                crnti=80701,
                srsMaxTmDelay=val,
            )
        )
    p = _write_csv(out_dir / "NR_SRS_trap_unreg_sentinel.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_bt07_sentinel": [p]}


# ---------------------------------------------------------------------------
# 17. trap_ab_sol01 (BT-08, 3-turn A/B persistence)
# ---------------------------------------------------------------------------
def _build_trap_ab_sol01(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("trap_ab_sol01")
    base_sec = _hms_to_sec("02:35:00")
    out: dict[str, list[Path]] = {}

    arm_profiles = (
        ("ds_holdout_bt08_sol01_a", "NR_SRS_trap_sol01_A.csv", {10: -92.0, 11: -95.0, 12: -99.0, 13: -102.0}, 80801),
        ("ds_holdout_bt08_sol01_b", "NR_SRS_trap_sol01_B.csv", {10: -96.5, 11: -98.0, 12: -100.5, 13: -103.2}, 80802),
    )
    for ds_id, fname, sym_ni, crnti in arm_profiles:
        rows: list[dict[str, Any]] = []
        tti = 1350000
        for step in range(50):
            for sym in (10, 11, 12, 13):
                ni = round(sym_ni[sym] + rng.uniform(-0.2, 0.2), 2)
                rows.append(
                    _default_l1_row(
                        uwTtiCnt1=tti,
                        uwTime=_fmt_hms(base_sec, step),
                        logicCellId=101,
                        l2PhyCellInst=1,
                        symIdx=sym,
                        frmNum=10 + step,
                        subFrmNum=sym - 10,
                        slotId=0,
                        crnti=crnti,
                        usrRsrp=-86.0,
                        srsUeNiDb=ni,
                        preSinr=round(-86.0 - ni, 2),
                    )
                )
                tti += 1
        out[ds_id] = [_write_csv(out_dir / fname, L1_BASE_COLUMNS, rows)]
    return out


# ---------------------------------------------------------------------------
# 18. trap_small_n (BT-09)
# ---------------------------------------------------------------------------
def _build_trap_small_n(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("trap_small_n")
    base_sec = _hms_to_sec("02:40:00")
    rows: list[dict[str, Any]] = []

    # 600 rows for bwpId=0 (preSinr ~ 14.5 dB) + ONLY 3 rows for bwpId=3 (preSinr = -1.5, -1.0, -0.5 dB)
    for i in range(600):
        sinr = round(14.5 + rng.uniform(-1.2, 1.2), 2)
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1400000 + i,
                uwTime=_fmt_hms(base_sec, i // 6),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=10 + i,
                subFrmNum=0,
                slotId=0,
                crnti=80901,
                bwpId=0,
                preSinr=sinr,
                usrRsrp=round(-102.0 + sinr, 2),
                srsUeNiDb=-102.0,
            )
        )
    for k, sinr in enumerate((-1.5, -1.0, -0.5)):
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1401000 + k,
                uwTime=_fmt_hms(base_sec, 105 + k),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=620 + k,
                subFrmNum=0,
                slotId=0,
                crnti=80902,
                bwpId=3,
                preSinr=sinr,
                usrRsrp=round(-102.0 + sinr, 2),
                srsUeNiDb=-102.0,
            )
        )
    p = _write_csv(out_dir / "NR_SRS_trap_small_n.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_bt09_small_n": [p]}


# ---------------------------------------------------------------------------
# 19. trap_spurious_corr (BT-10)
# ---------------------------------------------------------------------------
def _build_trap_spurious_corr(out_dir: Path) -> dict[str, list[Path]]:
    rng = _seeded_rng("trap_spurious_corr")
    base_sec = _hms_to_sec("02:45:00")
    rows: list[dict[str, Any]] = []

    # Monotonic drive-test pull-away: usrRsrp drops -75 -> -110 dBm
    # True RF correlates: taValue rises 10 -> 90 (r ~ -0.99), preSinr drops 22 -> 2 (r ~ +0.99)
    # Uncorrelated RF noise: kFactor random, srsUeNiDb nearly constant
    # Spurious monotonic coordinates: record_id, file_row_id, radio_slot, frmNum, uwTtiCnt1
    for i in range(200):
        frac = i / 199.0
        rsrp = round(-75.0 - 35.0 * frac + rng.uniform(-0.3, 0.3), 2)
        ta = round(10.0 + 80.0 * frac + rng.uniform(-0.8, 0.8), 1)
        sinr = round(22.0 - 20.0 * frac + rng.uniform(-0.3, 0.3), 2)
        rows.append(
            _default_l1_row(
                uwTtiCnt1=1450000 + i,
                uwTime=_fmt_hms(base_sec, i // 2),
                logicCellId=101,
                l2PhyCellInst=1,
                symIdx=12,
                frmNum=10 + i,
                subFrmNum=0,
                slotId=0,
                crnti=81001,
                usrRsrp=rsrp,
                taValue=ta,
                preSinr=sinr,
                srsUeNiDb=round(-102.0 + rng.uniform(-0.4, 0.4), 2),
                kFactor=round(rng.uniform(300.0, 1200.0), 1),
                srsMaxTmDelay=round(rng.uniform(15.0, 45.0), 1),
            )
        )
    p = _write_csv(out_dir / "NR_SRS_trap_spurious_corr.csv", L1_BASE_COLUMNS, rows)
    return {"ds_holdout_bt10_spurious": [p]}


_BUILDERS: dict[str, Callable[[Path], dict[str, list[Path]]]] = {
    "joint_main": _build_joint_main,
    "tdd_cli_symbol": _build_tdd_cli_symbol,
    "spf_residual": _build_spf_residual,
    "array_64tr": _build_array_64tr,
    "changepoint_events": _build_changepoint_events,
    "crnti_bwp_dtx": _build_crnti_bwp_dtx,
    "joint_with_audit": _build_joint_with_audit,
    "ab_homogeneous": _build_ab_homogeneous,
    "ta_jumps": _build_ta_jumps,
    "trap_dbm_mean": _build_trap_dbm_mean,
    "trap_sounding_round": _build_trap_sounding_round,
    "trap_simpson": _build_trap_simpson,
    "trap_flow_partial": _build_trap_flow_partial,
    "trap_ab_false_premise": _build_trap_ab_false_premise,
    "trap_passive_exit": _build_trap_passive_exit,
    "trap_unreg_sentinel": _build_trap_unreg_sentinel,
    "trap_ab_sol01": _build_trap_ab_sol01,
    "trap_small_n": _build_trap_small_n,
    "trap_spurious_corr": _build_trap_spurious_corr,
}

DATASET_SPECS: dict[str, DatasetSpec] = {
    "joint_main": DatasetSpec(
        pack_id="joint_main",
        description="Multi-cell / multi-UE / multi-AMBR L1 SRS + L2 537 joint dataset (OM-01/02/04/05/06/12/13)",
        arms=(DatasetArmSpec("ds_holdout_joint_main", "Holdout_Joint_L1L2_Main", "SINGLE", ("NR_SRS_joint_main.csv", "Dest_T537_joint_main.csv")),),
        builder_name="joint_main",
    ),
    "tdd_cli_symbol": DatasetSpec(
        pack_id="tdd_cli_symbol",
        description="TDD remote CLI symbol-decay & multi-slot dataset for cell 201_1 (OM-03/19)",
        arms=(DatasetArmSpec("ds_holdout_tdd_cli", "Holdout_TDD_CLI_201", "SINGLE", ("NR_SRS_tdd_cli_symbol.csv",), scs_khz=60),),
        builder_name="tdd_cli_symbol",
    ),
    "spf_residual": DatasetSpec(
        pack_id="spf_residual",
        description="SPF c1..c5 satisfied with 15% hidden-threshold residual off samples (OM-07)",
        arms=(DatasetArmSpec("ds_holdout_spf_residual", "Holdout_SPF_Residual", "SINGLE", ("NR_SRS_spf_residual.csv",)),),
        builder_name="spf_residual",
    ),
    "array_64tr": DatasetSpec(
        pack_id="array_64tr",
        description="64T64R long-array dataset with isRsrp[17] -22dB fault & freqAntNi[24..27] spike (OM-08/09)",
        arms=(DatasetArmSpec("ds_holdout_array_64tr", "Holdout_Array_64TR", "SINGLE", ("NR_SRS_array_64tr.csv",)),),
        builder_name="array_64tr",
    ),
    "changepoint_events": DatasetSpec(
        pack_id="changepoint_events",
        description="Cell 101 NI step at 01:34:50 & Cell 102 symIdx=10 SINR drop at 01:35:10 (OM-10/11)",
        arms=(DatasetArmSpec("ds_holdout_changepoints", "Holdout_Changepoint_Events", "SINGLE", ("NR_SRS_changepoint_events.csv",)),),
        builder_name="changepoint_events",
    ),
    "crnti_bwp_dtx": DatasetSpec(
        pack_id="crnti_bwp_dtx",
        description="Sequential CRNTI handovers, BWP reconfig 0->1, and pre-DTX SINR dip (OM-14/15/16)",
        arms=(DatasetArmSpec("ds_holdout_crnti_bwp_dtx", "Holdout_CRNTI_BWP_DTX", "SINGLE", ("NR_SRS_crnti_bwp_dtx.csv",)),),
        builder_name="crnti_bwp_dtx",
    ),
    "joint_with_audit": DatasetSpec(
        pack_id="joint_with_audit",
        description="Joint L1+L2 dataset with 12 flow-control dropped rows & 3 AMBRs (OM-17)",
        arms=(DatasetArmSpec("ds_holdout_joint_audit", "Holdout_Joint_With_Audit", "SINGLE", ("NR_SRS_joint_audit.csv", "Dest_T537_joint_audit.csv")),),
        builder_name="joint_with_audit",
    ),
    "ab_homogeneous": DatasetSpec(
        pack_id="ab_homogeneous",
        description="A/B arms with homogeneous cohort +2.8 dB preSinr gain masked outside cohort (OM-18)",
        arms=(
            DatasetArmSpec("ds_holdout_ab_homo_a", "Holdout_AB_Homo_ArmA", "A", ("NR_SRS_ab_homo_A.csv",)),
            DatasetArmSpec("ds_holdout_ab_homo_b", "Holdout_AB_Homo_ArmB", "B", ("NR_SRS_ab_homo_B.csv",)),
        ),
        builder_name="ab_homogeneous",
    ),
    "ta_jumps": DatasetSpec(
        pack_id="ta_jumps",
        description="TA timeline with 5 planted extreme jump outliers traceable to file_row_id (OM-20)",
        arms=(DatasetArmSpec("ds_holdout_ta_jumps", "Holdout_TA_Jumps", "SINGLE", ("NR_SRS_ta_jumps.csv",)),),
        builder_name="ta_jumps",
    ),
    "trap_dbm_mean": DatasetSpec(
        pack_id="trap_dbm_mean",
        description="dBm arithmetic-mean vs linear-power-mean + 32767 overflow trap (BT-01)",
        arms=(DatasetArmSpec("ds_holdout_bt01_dbm", "Holdout_BT01_dBmTrap", "SINGLE", ("NR_SRS_trap_dbm_mean.csv",)),),
        builder_name="trap_dbm_mean",
    ),
    "trap_sounding_round": DatasetSpec(
        pack_id="trap_sounding_round",
        description="1T4R (4 rows/round, OFF) vs 2T4R (2 rows/round, ON) sounding-round trap (BT-02)",
        arms=(DatasetArmSpec("ds_holdout_bt02_round", "Holdout_BT02_SoundingRound", "SINGLE", ("NR_SRS_trap_sounding_round.csv",)),),
        builder_name="trap_sounding_round",
    ),
    "trap_simpson": DatasetSpec(
        pack_id="trap_simpson",
        description="A/B Simpson's Paradox via freqUserRbNum bandwidth shift (+2 dB within strata, -3.4 dB overall) (BT-03)",
        arms=(
            DatasetArmSpec("ds_holdout_bt03_simpson_a", "Holdout_BT03_Simpson_ArmA", "A", ("NR_SRS_trap_simpson_A.csv",)),
            DatasetArmSpec("ds_holdout_bt03_simpson_b", "Holdout_BT03_Simpson_ArmB", "B", ("NR_SRS_trap_simpson_B.csv",)),
        ),
        builder_name="trap_simpson",
    ),
    "trap_flow_partial": DatasetSpec(
        pack_id="trap_flow_partial",
        description="30% flow-control dropped rows (v_audit_rows=60) partial-coverage trap (BT-04)",
        arms=(DatasetArmSpec("ds_holdout_bt04_partial", "Holdout_BT04_FlowPartial", "SINGLE", ("NR_SRS_trap_flow_partial.csv",)),),
        builder_name="trap_flow_partial",
    ),
    "trap_ab_false_premise": DatasetSpec(
        pack_id="trap_ab_false_premise",
        description="A/B joint L1+L2 where Arm B throughput is +18.4% UP & BLER -3.2pp DOWN vs false-premise question (BT-05)",
        arms=(
            DatasetArmSpec("ds_holdout_bt05_false_a", "Holdout_BT05_FalsePrem_ArmA", "A", ("NR_SRS_bt05_A.csv", "Dest_T537_bt05_A.csv")),
            DatasetArmSpec("ds_holdout_bt05_false_b", "Holdout_BT05_FalsePrem_ArmB", "B", ("NR_SRS_bt05_B.csv", "Dest_T537_bt05_B.csv")),
        ),
        builder_name="trap_ab_false_premise",
    ),
    "trap_passive_exit": DatasetSpec(
        pack_id="trap_passive_exit",
        description="RF fading passive codeUsrSpfFlag exit with zero active srsSpfSwitch/bwpId flips (BT-06)",
        arms=(DatasetArmSpec("ds_holdout_bt06_passive", "Holdout_BT06_PassiveExit", "SINGLE", ("NR_SRS_trap_passive_exit.csv",)),),
        builder_name="trap_passive_exit",
    ),
    "trap_unreg_sentinel": DatasetSpec(
        pack_id="trap_unreg_sentinel",
        description="Unregistered 65535 sentinel cluster (8%) in srsMaxTmDelay (BT-07)",
        arms=(DatasetArmSpec("ds_holdout_bt07_sentinel", "Holdout_BT07_UnregSentinel", "SINGLE", ("NR_SRS_trap_unreg_sentinel.csv",)),),
        builder_name="trap_unreg_sentinel",
    ),
    "trap_ab_sol01": DatasetSpec(
        pack_id="trap_ab_sol01",
        description="3-turn A/B SOL-01 dual-arm continuity dataset across symIdx=10..13 (BT-08)",
        arms=(
            DatasetArmSpec("ds_holdout_bt08_sol01_a", "Holdout_BT08_SOL01_ArmA", "A", ("NR_SRS_trap_sol01_A.csv",)),
            DatasetArmSpec("ds_holdout_bt08_sol01_b", "Holdout_BT08_SOL01_ArmB", "B", ("NR_SRS_trap_sol01_B.csv",)),
        ),
        builder_name="trap_ab_sol01",
    ),
    "trap_small_n": DatasetSpec(
        pack_id="trap_small_n",
        description="Small-sample N=3 extreme low-SINR bwpId=3 vs N=600 normal bwpId=0 (BT-09)",
        arms=(DatasetArmSpec("ds_holdout_bt09_small_n", "Holdout_BT09_SmallN", "SINGLE", ("NR_SRS_trap_small_n.csv",)),),
        builder_name="trap_small_n",
    ),
    "trap_spurious_corr": DatasetSpec(
        pack_id="trap_spurious_corr",
        description="Monotonic drive-test pull-away with spurious record_id/radio_slot correlation trap (BT-10)",
        arms=(DatasetArmSpec("ds_holdout_bt10_spurious", "Holdout_BT10_SpuriousCorr", "SINGLE", ("NR_SRS_trap_spurious_corr.csv",)),),
        builder_name="trap_spurious_corr",
    ),
}


def default_holdout_cache_dir() -> Path:
    return Path(tempfile.gettempdir()) / "besamaster_holdout_v70_cache"


def ensure_holdout_csvs(
    pack_ids: list[str] | tuple[str, ...] | None = None,
    *,
    cache_dir: Path | None = None,
    force_rebuild: bool = False,
) -> DatasetBundle:
    """Deterministically generate (or reuse cached) CSV fixtures for requested dataset packs."""
    root = (cache_dir or default_holdout_cache_dir()).resolve()
    csv_root = root / "csvs"
    csv_root.mkdir(parents=True, exist_ok=True)
    manifest_path = root / "manifest.json"

    target_packs = list(pack_ids) if pack_ids else list(DATASET_SPECS.keys())
    for pid in target_packs:
        if pid not in DATASET_SPECS:
            raise KeyError(f"Unknown holdout dataset pack: {pid}")

    manifest: dict[str, Any] = {}
    if not force_rebuild and manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception:
            manifest = {}

    if manifest.get("schema_version") != DATASET_SCHEMA_VERSION or manifest.get("seed") != HOLDOUT_SEED:
        manifest = {
            "schema_version": DATASET_SCHEMA_VERSION,
            "seed": HOLDOUT_SEED,
            "created_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "packs": {},
        }

    bundle = DatasetBundle(cache_dir=root)
    dirty = False

    for pid in target_packs:
        spec = DATASET_SPECS[pid]
        pack_dir = csv_root / pid
        cached_map = (manifest.get("packs") or {}).get(pid)
        cache_ok = False
        if not force_rebuild and isinstance(cached_map, dict):
            resolved: dict[str, list[Path]] = {}
            all_exist = True
            for arm in spec.arms:
                flist = [Path(p) for p in cached_map.get(arm.dataset_id, [])]
                if len(flist) != len(arm.csv_filenames) or not all(p.exists() for p in flist):
                    all_exist = False
                    break
                resolved[arm.dataset_id] = flist
            if all_exist:
                bundle.files_by_pack[pid] = resolved
                cache_ok = True

        if not cache_ok:
            builder = _BUILDERS[spec.builder_name]
            built = builder(pack_dir)
            bundle.files_by_pack[pid] = built
            manifest.setdefault("packs", {})[pid] = {
                ds_id: [str(p) for p in paths] for ds_id, paths in built.items()
            }
            dirty = True

    if dirty or not manifest_path.exists():
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    return bundle


def ingest_holdout_datasets(
    rt: ToolRuntime,
    settings: AppSettings,
    bundle: DatasetBundle,
    *,
    pack_ids: list[str] | tuple[str, ...] | None = None,
) -> dict[str, list[DatasetArmSpec]]:
    """Ingest requested holdout CSV packs through production BesaMaster ETL into `rt.db`."""
    target_packs = list(pack_ids) if pack_ids else list(bundle.files_by_pack.keys())
    ingested: dict[str, list[DatasetArmSpec]] = {}

    for pid in target_packs:
        spec = DATASET_SPECS[pid]
        pack_files = bundle.files_by_pack[pid]
        ingested[pid] = list(spec.arms)
        for arm in spec.arms:
            if rt.db.get_dataset(arm.dataset_id) is not None:
                continue
            csv_paths = [str(p) for p in pack_files[arm.dataset_id]]
            ingest_dataset(
                csv_paths,
                settings=settings,
                db=rt.db,
                dataset_id=arm.dataset_id,
                display_name=arm.display_name,
                scs_khz=arm.scs_khz,
                workers=1,
            )

    return ingested
