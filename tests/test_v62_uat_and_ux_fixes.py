"""V-52 端到端回归测试：覆盖 UAT-01 ~ UAT-06 与 UX-01 ~ UX-07 全部 13 项真实场测/可用性修复。"""

from __future__ import annotations

import csv
import math
import random
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from srs_agent.agent.harness_nodes import _build_l2_rank_error_cross_sql
from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.tools.registry import ToolRuntime
from srs_agent.agent.synthesizer import _join_prefix_and_body, _normalize_direct_answer_headings
from srs_agent.app.api_server import create_app
from srs_agent.config import AppSettings
from srs_agent.data.etl_srs import attach_l1_srs_to_dataset, ingest_dataset
from srs_agent.data.joint_l1_l2 import extract_ambr_crnti_mapping
from srs_agent.data.metadata_db import MetadataDB
from srs_agent.data.waveform import scan_changepoints
from srs_agent.knowledge.causal_graph import evaluate_causal_hypotheses, find_causal_graph_for_metric
from srs_agent.reporting.chart_html import render_chart_html
from srs_agent.reporting.chart_spec import build_heatmap_chart_spec
from srs_agent.reporting.renderer import render_final_report_markdown
from srs_agent.schemas import (
    ArtifactRef,
    ChartType,
    DrillLevel,
    EvidenceType,
    FinalReport,
    SessionDatasetMount,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.compute_stats import run_compute_stats
from srs_agent.tools.joint_analysis import run_joint_ambr_analysis
from srs_agent.verifier import render_and_verify_direct_answer


def _make_settings(tmp_path: Path) -> AppSettings:
    repo_root = Path(__file__).resolve().parents[1]
    s = AppSettings(
        workspace_dir=tmp_path / "ws",
        knowledge_dir=repo_root / "knowledge_assets",
        llm_api_key="",
        llm_base_url="",
        duckdb_threads=2,
    )
    s.ensure_dirs()
    return s


def _write_l2_537_noisy_csv(path: Path, *, n_rows: int = 90) -> None:
    headers = [
        "uwDate",
        "uwTime",
        "tti",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "ambr",
        "schErrCode",
        "schType",
        "schRank",
        "tb0SchMcs",
        "tb0TbByteLength",
        "allocRbNum",
        "bler",
        "tb0AckNack",
        "weightType",
        "suMuFlag",
        "taCmd",
    ]
    ambr_cycle = [("1000M", 1001), ("500M", 1002), ("200M", 1003)]
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for i in range(n_rows):
            ambr_val, crnti = ambr_cycle[i % 3]
            rank = 4 if (i % 2 == 0) else 1
            nack = "NACK" if (rank > 1 and i % 4 == 0) else "ACK"
            bler = 0.25 if nack == "NACK" else 0.02
            sec = 10 + (i // 10)
            ms = (i % 10) * 100
            w.writerow(
                [
                    "2026/12/15",
                    f"01:30:{sec:02d}.{ms:03d}",
                    1000 + i * 2,
                    101,
                    1,
                    crnti,
                    ambr_val,
                    "0x0",
                    "DRB",
                    rank,
                    18 + (i % 5),
                    12000 + (i % 3) * 1000,
                    100,
                    bler,
                    nack,
                    "SRS",
                    "SU",
                    "NA_STR" if i % 2 == 0 else "10",  # 50% non-numeric -> triggers auto-downgrade to VARCHAR
                ]
            )


def _write_l1_srs_matching_csv(path: Path, *, n_rows: int = 60) -> None:
    headers = [
        "uwDate",
        "uwTime",
        "uwTtiCnt1",
        "frmNum",
        "subFrmNum",
        "slotId",
        "symIdx",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "bwpId",
        "freqUserRbStart",
        "freqUserRbNum",
        "ktcIdx",
        "ktcType",
        "taValue",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        "codeUsrSpfFlag",
        "srsSpfSwitch",
        "isAiranActInd",
        "codeUsrSpfSw",
        "cheReliaRho[0]",
        "instBfSinrGain[0]",
        "portFreqRsrpUser[0]",
    ]
    crntis = [1001, 1002, 1003]
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for i in range(n_rows):
            frm = 100 + i // 2
            subfrm = 1
            slot = 1
            sym = 10 + (i % 4)
            sec = 10 + (i // 10)
            ms = (i % 10) * 100
            w.writerow(
                [
                    "2026/12/15",
                    f"01:30:{sec:02d}.{ms:03d}",
                    frm * 20 + subfrm * 2 + slot,
                    frm,
                    subfrm,
                    slot,
                    sym,
                    101,
                    1,
                    crntis[i % 3],
                    i % 2,
                    1,
                    0,
                    272,
                    i % 2,
                    2,
                    20,
                    -86.5,
                    14.2,
                    -115.0,
                    1,
                    1,
                    1,
                    1,
                    30000,
                    2.4,
                    -86.0,
                ]
            )


def test_uat01_l2_537_string_ambr_and_acknack_preserved_and_joint_analysis(tmp_path: Path) -> None:
    """UAT-01: 537 ETL 不再把字符串 ambr('1000M') / tb0AckNack('ACK'/'NACK') 抹成 NULL，联合分析与 NACK SQL 均准确。"""
    settings = _make_settings(tmp_path)
    db = MetadataDB(settings.sqlite_path)

    l2_csv = tmp_path / "Dest_T537_field_test.csv"
    l1_csv = tmp_path / "NR_SRS_field_test.csv"
    _write_l2_537_noisy_csv(l2_csv)
    _write_l1_srs_matching_csv(l1_csv)

    ds, _ = ingest_dataset([str(l2_csv)], settings=settings, db=db, display_name="537_only_test")
    assert ds.source_types == ["l2_537"]

    l2_files = [f for f in db.get_source_files(ds.dataset_id) if f.get("source_type") == "l2_537"]
    assert len(l2_files) == 1
    pq = l2_files[0].get("main_parquet")
    assert pq

    with duckdb.connect(":memory:") as con:
        ambr_rows = con.execute(
            f"SELECT DISTINCT ambr FROM read_parquet('{pq}') WHERE ambr IS NOT NULL ORDER BY ambr"
        ).fetchall()
        assert {r[0] for r in ambr_rows} == {"1000M", "500M", "200M"}

        ack_rows = con.execute(
            f"SELECT tb0AckNack, COUNT(*) FROM read_parquet('{pq}') GROUP BY tb0AckNack"
        ).fetchall()
        ack_map = {r[0]: r[1] for r in ack_rows}
        assert ack_map.get("NACK", 0) > 0
        assert ack_map.get("ACK", 0) > 0

        # 验证 50% 非数字的 taCmd 自动降级为 VARCHAR 未被静默抹空
        tacmd_non_null = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{pq}') WHERE taCmd = 'NA_STR'"
        ).fetchone()[0]
        assert tacmd_non_null > 0

        # 验证 _build_l2_rank_error_cross_sql 正确识别字符串 NACK
        con.execute(f"CREATE VIEW v_l2_537_valid AS SELECT * FROM read_parquet('{pq}')")
        cols = {r[0] for r in con.execute("DESCRIBE v_l2_537_valid").fetchall()}
        sql, _ = _build_l2_rank_error_cross_sql(cols, "调度rank>1且误码NACK情况")
        res_rows = con.execute(sql).fetchall()
        desc_cols = [d[0] for d in con.description]
        nack_idx = desc_cols.index("nack_cnt")
        high_rank_row = [r for r in res_rows if any((">1" in str(v) or "> 1" in str(v)) for v in r)]
        assert high_rank_row and int(high_rank_row[0][nack_idx]) > 0, f"Unexpected rows: {res_rows}"

        # 验证 joint_l1_l2 自然带宽排序 (200M < 500M < 1000M)
        mapping = extract_ambr_crnti_mapping(con, ds.dataset_id, cols)
        assert list(mapping["ambrs"].keys()) == ["200M", "500M", "1000M"]

    # 追加挂载 L1 SRS 后验证 joint_analysis 能识别全部 3 个字符串 AMBR
    attach_l1_srs_to_dataset([str(l1_csv)], settings=settings, db=db, dataset_id=ds.dataset_id)
    rt = ToolRuntime(settings)
    j_res = run_joint_ambr_analysis(rt, dataset_ids=[ds.dataset_id])
    j_art = j_res[0] if isinstance(j_res, tuple) else j_res
    ambrs = ((j_art.summary_dict.get("datasets") or {}).get(ds.dataset_id) or {}).get("ambr_mapping", {}).get("ambrs", {})
    assert list(ambrs.keys()) == ["200M", "500M", "1000M"]


def test_uat02_and_uat06_calm_cell_zero_false_cp_and_per_cell_ducting_heatmap(tmp_path: Path) -> None:
    """UAT-02 & UAT-06: 平稳小区 0 伪变点 + 分小区 symIdx/slot/ktc 隔离统计 + 大气波导指纹召回 + Slot×Sym×Ktc×RB 热力图。"""
    settings = _make_settings(tmp_path)
    db = MetadataDB(settings.sqlite_path)

    rng = random.Random(42)
    srs_csv = tmp_path / "NR_SRS_ducting_field.csv"
    headers = [
        "uwDate",
        "uwTime",
        "uwTtiCnt1",
        "frmNum",
        "subFrmNum",
        "slotId",
        "symIdx",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "bwpId",
        "freqUserRbStart",
        "freqUserRbNum",
        "ktcIdx",
        "ktcType",
        "taValue",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        "freqAntNi[0]",
        "freqAntNi[1]",
        "codeUsrSpfFlag",
    ]
    with srs_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for i in range(120):
            frm = 200 + i
            sec = i // 10
            ms = (i % 10) * 100
            # Cell 202_2: calm Gaussian cell (sigma ~ 0.4 dB) -> MUST produce 0 false changepoints!
            for sym in (10, 11, 12, 13):
                ni_calm = round(-118.0 + rng.gauss(0.0, 0.35), 3)
                w.writerow(
                    [
                        "2026/12/15",
                        f"02:00:{sec:02d}.{ms:03d}",
                        frm * 20 + 3,
                        frm,
                        1,
                        1,  # slot_in_frame = 3 (Special Slot)
                        sym,
                        202,
                        2,
                        5002,
                        0,
                        1,
                        (i % 4) * 32,
                        32,
                        i % 2,
                        2,
                        16,
                        -85.0 + rng.gauss(0.0, 0.3),
                        15.0 + rng.gauss(0.0, 0.3),
                        ni_calm,
                        ni_calm,
                        ni_calm,
                        1,
                    ]
                )
            # Cell 201_1: after frame 260, atmospheric ducting hits Special Slot S3 sym 10/11 (+14.5 dB) & decays on sym 12/13, stronger on ktcIdx=0
            is_ducting = frm >= 260
            for sym in (10, 11, 12, 13):
                ktc = 0 if (i % 2 == 0) else 1
                rb_start = (i % 4) * 32
                if is_ducting:
                    if sym == 10:
                        ni = -102.5 if ktc == 0 else -108.0
                    elif sym == 11:
                        ni = -104.0 if ktc == 0 else -109.5
                    elif sym == 12:
                        ni = -114.0
                    else:
                        ni = -117.5
                else:
                    ni = -117.5 + rng.gauss(0.0, 0.3)
                w.writerow(
                    [
                        "2026/12/15",
                        f"02:00:{sec:02d}.{ms:03d}",
                        frm * 20 + 3,
                        frm,
                        1,
                        1,  # slot_in_frame = 3
                        sym,
                        201,
                        1,
                        5001,
                        0,
                        1,
                        rb_start,
                        32,
                        ktc,
                        2,
                        16,
                        -86.0,
                        14.0 if not is_ducting else 3.5,
                        round(ni, 3),
                        round(ni + 2.0, 3),
                        round(ni - 3.0, 3),
                        1,
                    ]
                )

    ds, _ = ingest_dataset([str(srs_csv)], settings=settings, db=db, display_name="ducting_2cell")
    rt = ToolRuntime(settings)

    # 1) 验证变点物理底线：平静小区 202_2 必须 0 伪变点，波导小区 201_1 检出真实跳变
    from srs_agent.data.duckdb_session import open_session_duckdb

    with open_session_duckdb(db, dataset_ids=[ds.dataset_id]) as (con, meta):
        avail = set(meta.get("available_cols") or [r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()])
        assert "ktcIdx" in avail and "slotId" in avail and "subFrmNum" in avail
        cp_res = scan_changepoints(con, "srsUeNiDb", available_cols=avail)
        ep_counts = cp_res.get("cell_episode_counts") or {}
        assert (ep_counts.get("202_2") or {}).get("raw_jumps", 0) == 0, f"Calm cell 202_2 got false CPs: {ep_counts}"
        assert (ep_counts.get("201_1") or {}).get("raw_jumps", 0) >= 1, f"Ducting cell 201_1 missed real jump: {ep_counts}"

        # 2) UAT-06: 构建 Slot×Sym×Ktc×RB 热力图，确保不混算不同 slot 与不同 ktc
        hm_spec = build_heatmap_chart_spec(
            con,
            artifact_id="art_hm_test",
            metric="srsUeNiDb",
            dataset_labels={ds.dataset_id: "ducting_2cell"},
            available_cols=avail,
            drill_level=DrillLevel.SYM_RB,
            agg_func="p50",
            scs_khz=30,
            metric_unit="dBm",
        )
        cb = hm_spec.children_breakdown or {}
        assert cb.get("mode") == "slot_sym_ktc_heatmap"
        assert cb.get("has_slot") is True
        assert cb.get("has_ktc") is True
        assert cb.get("ktc_col") == "ktcIdx"
        assert cb.get("ktc_values") == [0, 1]
        assert cb.get("metric_unit") == "dBm"
        x_keys = [xb["key"] for xb in cb.get("x_bins", [])]
        assert "S3·sym10" in x_keys and "S3·sym13" in x_keys
        # 验证 201_1 小区同一 (slot=3, sym=10) 下 ktc=0 与 ktc=1 分开存储且数值区分显著
        cell_201_pts = cb["cells"]["201_1"]
        sym10_ktc0 = [p[2] for p in cell_201_pts if p[4] == 3 and p[5] == 10 and p[6] == 0]
        sym10_ktc1 = [p[2] for p in cell_201_pts if p[4] == 3 and p[5] == 10 and p[6] == 1]
        assert sym10_ktc0 and sym10_ktc1
        assert max(sym10_ktc0) > max(sym10_ktc1)

        # 验证离线 HTML 渲染包含 slot/sym/ktc/dBm
        out_html = tmp_path / "hm.html"
        render_chart_html(hm_spec, out_html)
        html_txt = out_html.read_text(encoding="utf-8")
        assert "slot_sym_ktc_heatmap" in html_txt
        assert "dBm" in html_txt

    # 3) 验证 compute_stats RANK_SUBGROUPS 分小区隔离 + TDD 大气波导指纹检出
    sg_art = run_compute_stats(
        rt,
        op="rank_subgroups",
        dataset_ids=[ds.dataset_id],
        metrics=["srsUeNiDb"],
        drill_level=DrillLevel.SYM_RB,
        group_by="symIdx",
    )
    sd = sg_art.summary_dict
    assert sd.get("top_anomalous_cell") == "201_1"
    assert "201_1" in (sd.get("per_cell_subgroups") or {})
    assert "202_2" in (sd.get("per_cell_subgroups") or {})
    fp = sd.get("tdd_remote_cli_fingerprint") or {}
    assert fp.get("detected") is True
    assert fp.get("concept_id") == "fp_tdd_remote_cli_symbol_decay"
    assert fp.get("cell_key") == "201_1"
    assert float(fp.get("decay_db", 0.0)) >= 3.0
    assert sd.get("slot_sym_breakdown")
    assert sd.get("ktc_breakdown")


def test_uat03_causal_graph_h1_beats_h4_on_passive_spf_exit_and_h4_confirms_on_active_switch() -> None:
    """UAT-03: 被动 codeUsrSpfFlag 退出不得误判为 H4 配置翻转，H1 稳居第一；真正配置开关变化时 H4 仍正常确认。"""
    graph = find_causal_graph_for_metric("taValue")
    assert graph is not None

    # 场景 A: preSinr 缓降跌穿门限 -> codeUsrSpfFlag 被动 1->0，但 srsSpfSwitch/bwpId/bwpReConfigFlag 全程不变
    ev_passive = {
        "primary_metric": "taValue",
        "target_cell": "101_1",
        "peer_cell": "302_2",
        "co_moving_metrics": [
            {"metric": "preSinr", "delta": -10.5, "z_shift": -4.2, "spearman_rho": -0.78, "direction": "negative"},
            {"metric": "usrRsrp", "delta": -9.0, "z_shift": -3.8, "spearman_rho": -0.72, "direction": "negative"},
        ],
        "stable_reference_metrics": [
            {"metric": "srsUeNiDb", "delta": 0.2, "z_shift": 0.3},
            {"metric": "srsSpfSwitch", "delta": 0.0, "z_shift": 0.0},
            {"metric": "bwpId", "delta": 0.0, "z_shift": 0.0},
            {"metric": "bwpReConfigFlag", "delta": 0.0, "z_shift": 0.0},
            {"metric": "freqUserRbNum", "delta": 0.0, "z_shift": 0.0},
        ],
        "did_comparison": [
            {
                "metric": "preSinr",
                "did_pattern": "common_drift_threshold_gap",
                "target_delta": -10.5,
                "peer_delta": -5.0,
                "did_delta": -5.5,
                "pre_gap": -4.2,
            }
        ],
        "lead_lag_analysis": [
            {"metric": "preSinr", "temporal_role": "LEADING", "onset_lead_frames": 4, "peak_corr": -0.81}
        ],
        "threshold_rules": [
            {
                "metric": "preSinr",
                "direction": "<=",
                "threshold": 5.0,
                "lift": 3.2,
                "p_anomaly_triggered": 0.85,
                "target_crossed_before_event": True,
                "target_cross_lead_frames": 0,
                "peer_crossed": False,
            }
        ],
        "discrete_flips": [
            {"metric": "codeUsrSpfFlag", "flipped": True, "pre_mode": 1, "post_mode": 0, "lead_frames": 1},
            {"metric": "srsSpfSwitch", "flipped": False, "pre_mode": 1, "post_mode": 1},
            {"metric": "bwpReConfigFlag", "flipped": False, "pre_mode": 0, "post_mode": 0},
            {"metric": "bwpId", "flipped": False, "pre_mode": 1, "post_mode": 1},
        ],
    }
    res_passive = evaluate_causal_hypotheses(graph, ev_passive)
    hyps = {h["id"]: h for h in res_passive["evaluated_hypotheses"]}
    assert res_passive["top_hypothesis"]["id"] == "H1_LINK_BUDGET_THRESHOLD_COLLAPSE"
    assert hyps["H1_LINK_BUDGET_THRESHOLD_COLLAPSE"]["status"] == "CONFIRMED"
    assert hyps["H4_BWP_OR_SRS_CONFIG_FLIP"]["status"] == "FALSIFIED"

    # 场景 B: 真正主动配置切换 (bwpId 0->1 & bwpReConfigFlag 0->1) 且链路平稳 -> H4 正常 CONFIRMED
    ev_active = {
        "primary_metric": "taValue",
        "target_cell": "101_1",
        "peer_cell": "302_2",
        "co_moving_metrics": [],
        "stable_reference_metrics": [
            {"metric": "preSinr", "delta": 0.1, "z_shift": 0.2},
            {"metric": "usrRsrp", "delta": -0.2, "z_shift": -0.1},
            {"metric": "srsUeNiDb", "delta": 0.0, "z_shift": 0.0},
        ],
        "discrete_flips": [
            {"metric": "bwpId", "flipped": True, "pre_mode": 0, "post_mode": 1, "lead_frames": 0},
            {"metric": "bwpReConfigFlag", "flipped": True, "pre_mode": 0, "post_mode": 1, "lead_frames": 0},
        ],
    }
    res_active = evaluate_causal_hypotheses(graph, ev_active)
    hyps_active = {h["id"]: h for h in res_active["evaluated_hypotheses"]}
    assert hyps_active["H4_BWP_OR_SRS_CONFIG_FLIP"]["status"] == "CONFIRMED"


def test_uat04_l2_537_tb0schmcs_not_flagged_unmapped(tmp_path: Path) -> None:
    """UAT-04: 纯 L2 537 查询 tb0SchMcs / schRank / bler 不得误报未映射字段。"""
    settings = _make_settings(tmp_path)
    db = MetadataDB(settings.sqlite_path)
    l2_csv = tmp_path / "Dest_T537_unmapped_check.csv"
    _write_l2_537_noisy_csv(l2_csv, n_rows=40)
    ds, _ = ingest_dataset([str(l2_csv)], settings=settings, db=db, display_name="l2_check")

    rt = ToolRuntime(settings)
    art = run_compute_stats(
        rt,
        op="summary",
        dataset_ids=[ds.dataset_id],
        metrics=["tb0SchMcs", "schRank", "bler"],
    )
    assert art.summary_dict.get("active_source_type") == "l2_537"
    assert not art.summary_dict.get("unmapped_fields_queried")
    assert not any("未映射" in lim for lim in art.limitations)


def test_uat05_multimetric_anomaly_diagnose_and_verifier_rf_guards(tmp_path: Path) -> None:
    """UAT-05: 多指标 ANOMALY_DIAGNOSE 自动补采次指标 STATS_SUMMARY；Verifier 豁免无害 RF 标识同时严格拦截伪造统计值。"""
    settings = _make_settings(tmp_path)
    db = MetadataDB(settings.sqlite_path)
    l1_csv = tmp_path / "NR_SRS_multi_metric.csv"
    _write_l1_srs_matching_csv(l1_csv, n_rows=50)
    ds, _ = ingest_dataset([str(l1_csv)], settings=settings, db=db, display_name="mm_ds")
    sess = db.create_session("MultiMetric Test")
    db.mount_dataset(
        SessionDatasetMount(
            session_id=sess.session_id,
            dataset_id=ds.dataset_id,
            role_arm="SINGLE",
            enabled=True,
        )
    )

    rt = ToolRuntime(settings)
    orch = SRSOrchestrator(rt)
    try:
        res = orch.run_turn(session_id=sess.session_id, question="TA 和 RSRP 变化怎么样，有没有突变？")
    finally:
        orch.close()
    raw_arts = res.get("artifacts") or []
    ev_types = {
        a.evidence_type.value if hasattr(a, "evidence_type") else str(a.get("evidence_type") or "")
        for a in raw_arts
    }
    assert EvidenceType.CHANGEPOINT_SCAN.value in ev_types
    assert EvidenceType.STATS_SUMMARY.value in ev_types, f"Secondary metric STATS_SUMMARY missing: {ev_types}"
    rep_obj = res.get("report")
    direct_ans = rep_obj.direct_answer if hasattr(rep_obj, "direct_answer") else (rep_obj or {}).get("direct_answer", "")
    assert "usrRsrp" in (direct_ans or "")

    # Verifier 精准豁免 + 零放水红线
    claims = [
        VerifiedClaim(
            claim_id="c1",
            evidence_kind="fact",
            artifact_id="art_1",
            metric_path="$.p50",
            value=-102.5,
            unit="dBm",
            claim_text="底噪 P50",
        )
    ]
    _, ok_errs = render_and_verify_direct_answer(
        "在 Slot 3（S3·sym10，Ktc=2，H1 假设）观测到底噪 P50 为 {{claim:c1}}。",
        claims,
    )
    assert ok_errs == []

    _, forged_errs = render_and_verify_direct_answer(
        "在 Slot 3（Ktc=2）观测到底噪抬升了 +9.5 dB，P50 为 {{claim:c1}}。",
        claims,
    )
    assert forged_errs, "Forged statistical value +9.5 dB MUST be rejected!"


def test_ux05_report_markdown_headings_numbering_and_path_redaction() -> None:
    """UX-05: 前缀与标题间自动补 \\n\\n、正文 ## 降级为 ###、章节连续编号、脱敏服务器绝对路径。"""
    normalized = _normalize_direct_answer_headings("## 一、背景与诊断范围\n内容\n## 二、核心结论\n要点")
    assert "### 背景与诊断范围" in normalized
    assert "### 核心结论" in normalized
    assert "\n## " not in f"\n{normalized}"

    joined = _join_prefix_and_body("", "（延续会话上下文）", "## 一、背景与诊断范围\n正文")
    assert joined == "（延续会话上下文）\n\n### 背景与诊断范围\n正文"

    rep = FinalReport(
        analysis_id="ana_ux05",
        output_mode="CONCLUSIVE",
        stop_reason="ALL_GOALS_VERIFIED",
        direct_answer="### 背景与诊断范围\n已核验完成。",
        verified_claims=[],
        boundary_and_gaps=[],  # 空 -> 不应出现跳号
        code_handoff_payload=None,  # 空 -> 不应出现跳号
        suggested_expert_actions=["核查现场天线倾角"],
    )
    arts = [
        ArtifactRef(
            artifact_id="art_abc123",
            tool_name="render_chart",
            evidence_type=EvidenceType.HEATMAP_CHART,
            grain=DrillLevel.SYM_RB,
            coverage_status="complete",
            query_fingerprint="qfp_test",
            semantic_fingerprint="sfp_test",
            summary_json_path="/tmp/art_abc123/summary.json",
            sha256="0" * 64,
            row_count=16,
            brief_highlights="Slot×Sym×Ktc×RB 热力图",
            chart_html_path="/home/antigravity/secret_dir/artifacts/art_abc123/chart.html",
        )
    ]
    md = render_final_report_markdown(rep, arts)
    assert "/home/antigravity" not in md
    assert "/api/artifacts/art_abc123/export-html" in md
    # 章节严格连号：一、二、三、四（因为边界与交接包为空，下一步建议应编号为“四”而非“六”）
    assert "## 一、核心结论" in md
    assert "## 二、经核验的证据链" in md
    assert "## 三、产物与交互图表清单" in md
    assert "## 四、下一步建议" in md
    assert "## 六、" not in md


def test_ux07_attach_l1_api_and_frontend_ux01_to_ux07_contracts(tmp_path: Path) -> None:
    """UX-07 后端 attach-l1 接口 + 前端 UX-01 ~ UX-07 关键静态契约断言。"""
    settings = _make_settings(tmp_path)
    app = create_app(settings)
    client = TestClient(app)

    l2_csv = tmp_path / "Dest_T537_api.csv"
    l1_csv = tmp_path / "NR_SRS_api.csv"
    _write_l2_537_noisy_csv(l2_csv, n_rows=30)
    _write_l1_srs_matching_csv(l1_csv, n_rows=30)

    db = MetadataDB(settings.sqlite_path)
    ds, _ = ingest_dataset([str(l2_csv)], settings=settings, db=db, display_name="api_537_only")
    assert ds.source_types == ["l2_537"]

    resp = client.post(
        f"/api/datasets/{ds.dataset_id}/attach-l1",
        json={"input_paths": [str(l1_csv)], "scs_khz": 30},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["l1_files_attached"] == 1
    assert set(body["dataset"]["source_types"]) == {"l1_srs", "l2_537"}

    # 前端 CSS & HTML 契约核验 (UX-01 ~ UX-07)
    repo_root = Path(__file__).resolve().parents[1]
    css = (repo_root / "src/srs_agent/app/static/styles.css").read_text(encoding="utf-8")
    html = (repo_root / "src/srs_agent/app/static/index.html").read_text(encoding="utf-8")

    # UX-01: wide-right 为 2 列，无 0px 幽灵首列
    assert "0px minmax(" not in css
    assert ".workspace-grid.wide-right" in css

    # UX-02: 滚动容器、markLine 去重、整型刻度、中文热力图页签、框选开关按图型显隐、热力图 visualMap 维度绑定
    assert "overflow-y: auto" in css
    assert "selectVisibleMarkLineIndices" in html
    assert "minInterval = 1" in html or "minInterval: 1" in html
    assert "时频热力图" in html or "时隙符号热力图" in html
    assert "updateBrushSwitchVisibility" in html
    assert "dimension: 2" in html

    # UX-03: 联合横幅要求同时具备 L1 与 L2
    assert "mountedJointPairCnt" in html and "mountedL1Cnt" in html

    # UX-04: 左侧栏加宽至 228px + contextPlanStrip 折叠展开
    assert "228px" in css
    assert "toggleCpsFactsExpanded" in html

    # UX-06: 回查原始行表格化渲染
    assert "renderDrilldownTable" in html

    # UX-07: ✓ SRS / + SRS / ✓ 537 / + 537 + attach-l1 端点对接
    assert "✓ SRS" in html and "+ SRS" in html
    assert "✓ 537" in html and "+ 537" in html
    assert "attach-l1-jobs" in html and "attach-l1-upload" in html


def test_v53_per_ambr_l1_interference_query_not_hijacked_to_joint_analysis(tmp_path: Path) -> None:
    """V-53: 双源(L1+L2)下询问“每个ambr干扰的变化情况怎么样，分布如何”走分 AMBR 的 L1 干扰分析与热力图，而非劫持为 5 步 L1+L2 联合分析。"""
    import json

    settings = _make_settings(tmp_path)
    db = MetadataDB(settings.sqlite_path)

    l2_csv = tmp_path / "Dest_T537_v53.csv"
    l1_csv = tmp_path / "NR_SRS_v53.csv"
    _write_l2_537_noisy_csv(l2_csv, n_rows=90)

    # 构造带清晰 AMBR 差异的 L1 SRS：crnti=1001(1000M) 后半段底噪抬升 +12 dB，crnti=1002(500M) 和 1003(200M) 平稳
    headers = [
        "uwDate", "uwTime", "uwTtiCnt1", "frmNum", "subFrmNum", "slotId", "symIdx",
        "logicCellId", "l2PhyCellInst", "crnti", "resourceId", "bwpId",
        "freqUserRbStart", "freqUserRbNum", "ktcIdx", "ktcType",
        "taValue", "usrRsrp", "preSinr", "srsUeNiDb", "codeUsrSpfFlag",
    ]
    with l1_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for i in range(90):
            frm = 100 + i
            sec, ms = 10 + i // 10, (i % 10) * 100
            for crnti, base_ni in ((1001, -116.0), (1002, -118.0), (1003, -119.5)):
                sym = 10 + (i % 4)
                ni = base_ni + (12.0 if (crnti == 1001 and i >= 45) else 0.0)
                w.writerow([
                    "2026/12/15", f"01:30:{sec:02d}.{ms:03d}", frm * 20 + 3, frm, 1, 1, sym,
                    101, 1, crnti, 0, 1, (i % 4) * 32, 32, i % 2, 2,
                    20, -86.0, 14.0, ni, 1,
                ])

    ds, _ = ingest_dataset([str(l2_csv)], settings=settings, db=db, display_name="dual_v53")
    attach_l1_srs_to_dataset([str(l1_csv)], settings=settings, db=db, dataset_id=ds.dataset_id)

    sess = db.create_session("V53 AMBR Interference")
    db.mount_dataset(SessionDatasetMount(session_id=sess.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True))

    rt = ToolRuntime(settings)
    orch = SRSOrchestrator(rt)
    try:
        res = orch.run_turn(
            session_id=sess.session_id,
            question="这份数据下每个ambr干扰的变化情况怎么样，分布如何",
        )
        # 负向回归：显式按 AMBR 查 SPF 特性生效 / 5 步联合分析仍走 cross_layer_l1_l2_v1
        sess_j = db.create_session("V53 Joint Guard")
        db.mount_dataset(SessionDatasetMount(session_id=sess_j.session_id, dataset_id=ds.dataset_id, role_arm="SINGLE", enabled=True))
        res_feat = orch.run_turn(session_id=sess_j.session_id, question="按每个AMBR看SPF特性生效比例")
    finally:
        orch.close()

    # 1) 路由与产物校验：绝不进入 5 步 L1+L2 联合分析，必须产出分 AMBR 子群统计、散点图与热力图
    parsed = res.get("intent") or res.get("parsed_intent") or {}
    pb_id = parsed.matched_playbook_id if hasattr(parsed, "matched_playbook_id") else parsed.get("matched_playbook_id")
    assert pb_id != "cross_layer_l1_l2_v1", f"Per-AMBR L1 interference query hijacked to {pb_id}!"

    raw_arts = res.get("artifacts") or []
    ev_types = {
        a.evidence_type.value if hasattr(a, "evidence_type") else str(a.get("evidence_type") or "")
        for a in raw_arts
    }
    assert EvidenceType.JOINT_L1_L2_ANALYSIS.value not in ev_types
    assert EvidenceType.SUBGROUP_RANK.value in ev_types
    assert EvidenceType.SCATTER_CHART.value in ev_types
    assert EvidenceType.HEATMAP_CHART.value in ev_types

    # 2) 验证分 AMBR 子群统计含全部 3 个 AMBR 且 1000M 前后半段变化量 ≈ +12 dB
    sg_ref = next(
        a for a in raw_arts
        if (a.evidence_type.value if hasattr(a, "evidence_type") else a.get("evidence_type")) == EvidenceType.SUBGROUP_RANK.value
    )
    sg_path = sg_ref.summary_json_path if hasattr(sg_ref, "summary_json_path") else sg_ref["summary_json_path"]
    sg_raw = json.loads(Path(sg_path).read_text(encoding="utf-8"))
    sg_sd = sg_raw.get("summary_dict") if isinstance(sg_raw.get("summary_dict"), dict) else sg_raw
    assert sg_sd.get("group_col") == "ambr"
    profs = {p["ambr"]: p for p in (sg_sd.get("ambr_profiles") or [])}
    assert set(profs.keys()) == {"200M", "500M", "1000M"}
    assert float(profs["1000M"]["trend_delta"]) >= 10.0

    # 3) 验证散点图与热力图均按 AMBR 分面
    for c_ev in (EvidenceType.SCATTER_CHART.value, EvidenceType.HEATMAP_CHART.value):
        c_ref = next(
            a for a in raw_arts
            if (a.evidence_type.value if hasattr(a, "evidence_type") else a.get("evidence_type")) == c_ev
        )
        c_spec_path = c_ref.chart_spec_path if hasattr(c_ref, "chart_spec_path") else c_ref["chart_spec_path"]
        c_spec = json.loads(Path(c_spec_path).read_text(encoding="utf-8"))
        assert c_spec.get("facet_cells") == ["200M", "500M", "1000M"], f"{c_ev} not faceted by AMBR: {c_spec.get('facet_cells')}"
        assert "AMBR" in (c_spec.get("title") or "")

    # 4) 验证报告正文聚焦各 AMBR 干扰变化与分布，无无关 L2 谱效/权值联合报告
    rep_obj = res.get("report")
    direct_ans = rep_obj.direct_answer if hasattr(rep_obj, "direct_answer") else (rep_obj or {}).get("direct_answer", "")
    out_mode = rep_obj.output_mode if hasattr(rep_obj, "output_mode") else (rep_obj or {}).get("output_mode", "")
    assert out_mode == "CONCLUSIVE"
    assert "1000M" in direct_ans and "500M" in direct_ans and "200M" in direct_ans
    assert "5 步联合对照" not in direct_ans and "谱效" not in direct_ans

    # 5) 验证负向回归：按 AMBR 查 SPF 特性生效仍走 cross_layer_l1_l2_v1（产出 JOINT_L1_L2_ANALYSIS）
    feat_evs = {
        a.evidence_type.value if hasattr(a, "evidence_type") else str(a.get("evidence_type") or "")
        for a in (res_feat.get("artifacts") or [])
    }
    assert EvidenceType.JOINT_L1_L2_ANALYSIS.value in feat_evs

