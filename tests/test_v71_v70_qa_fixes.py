"""BesaMaster v7.1 V-70 QA fixes comprehensive regression test suite.

Covers all 6 issues from the d4d8abb (V-68 + V-69) QA verification report:
- Issue 1: `export-html` (`render_chart_html`) custom_echarts pass-through without collapsing
  `ts_epoch_ms` as `slot`, `build_custom_chart_spec` setting `x_unit="epoch_ms"`, explicit
  plain-text `axisLabel.formatter` (no `{primary|...}`), UTC hover formatter + mod-1024 SFN
  in both `chart_html.py` and `index.html`, and `radio_slot` formatter.
- Issue 2: `S0-Neg` (1-second flat no-mutation 400-row dataset, 2 Slots x 2 Symbols) ->
  `anchor_anomaly_window` returns `NO_SIGNIFICANT_MUTATION`, `mark_lines == []`,
  `changepoint_ts_ms is None`, honest highlights/title/subtitle, honest deterministic fallback
  report, and Verifier 3.0 exact grid-cardinality acceptance/rejection.
- Issue 3 & 4: `_prioritize_claims_for_display` keeps focused `stat_tool` probes & aggregated
  `sandbox_sql` ahead of bulk `joint_l1_l2` and `N=1` raw-row `sandbox_sql` dumps; `W3-D1`
  multi-stream anchor scan locks true `-7.21 dB` drop on stream 0 (`01:33:52`) instead of
  flat stream 2; duplicate charts deduped & flat probes suppressed alongside genuine mutations;
  `S2B-Q1` `PERIODIC_INTRA_FRAME_MUTATION` `dominant_dim` (`ueSymPos`/`symIdx`) &
  `co_splitting_dims` surfaced in synth prompt; Verifier 3.0 sub-second & entity-list hygiene.
- Issue 5: `audit_confounders` catches L1 `preSinr -> postSinrPerUe[0]` Simpson reversal even
  when called on `v_l1_ue_sounding_round` or `v_l1_srs_valid` with non-reversing target
  (`srsUeNiDb`); `critic_gate` blocks `joint_l1_l2` bypass and catches Chinese weak-field
  queries; `synthesize_v70_report` 100% purges unfiltered L2 metrics (`se_byte_per_rb`,
  `bler`, `tb_total_bytes`) on Chinese weak-field queries (`"如果只看弱场呢"`, `"preSinr 小于 10 dB"`)
  even from mixed-CTE / `joint_l1_l2` artifacts and registers them in `forbidden_tainted_values`.
- Issue 6: Odd-slot single-second scatter chart (`T3c`/`T4c`, starting slot 7 at `10:11:21`)
  keeps leftmost `shared_x_frame_bounds[0]` from crossing back to `10:11:20.996` (while
  preserving frame alignment `% 20 == 0`); `index.html` uses sequential `shortRichChartLabel`
  in rich mode (never hardcoded `图4 · L1 BF Gain`) and shifts near-left `t0` markLine labels
  away from the Y-axis title in both `index.html` and `chart_html.py`.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

from srs_agent.agent.critic_gate import (
    _check_inv3_confounder_audit,
    _check_inv3_l1_subset_l2_mismatch,
)
from srs_agent.agent.synthesizer import (
    _build_v70_synth_prompts,
    _extract_mutation_regime_signals,
    _filter_empty_placeholder_charts,
    _prioritize_claims_for_display,
    build_universal_deterministic_fallback_report,
    synthesize_v70_report,
)
from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.reporting.chart_html import render_chart_html
from srs_agent.reporting.chart_spec import (
    build_custom_chart_spec,
    build_scatter_chart_spec,
)
from srs_agent.schemas import (
    ArtifactRef,
    ChartSpec,
    ConclusionKind,
    DrillLevel,
    EvidenceType,
    SessionDatasetMount,
    ToolArtifact,
    VerifiedClaim,
)
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool
from srs_agent.verifier import verify_natural_report_dual_ledger

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"


def _write_csv(path: Path, header: list[str], rows: list[list[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def _hms_from_ms(epoch_ms: float) -> str:
    d = dt.datetime.fromtimestamp(epoch_ms / 1000.0, tz=dt.timezone.utc)
    return d.strftime("%H:%M:%S")


def _hms_ms_from_ms(epoch_ms: float) -> str:
    d = dt.datetime.fromtimestamp(epoch_ms / 1000.0, tz=dt.timezone.utc)
    return f"{d.strftime('%H:%M:%S')}.{int(round(epoch_ms % 1000)) % 1000:03d}"


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(workspace_dir=tmp_path, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _ingest_l1(
    tmp_path: Path, name: str, header: list[str], rows: list[list[Any]], rt: ToolRuntime | None = None
) -> tuple[ToolRuntime, str]:
    runtime = rt or _make_runtime(tmp_path)
    csv_path = tmp_path / f"{name}.csv"
    _write_csv(csv_path, header, rows)
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=runtime.settings,
        db=runtime.db,
        display_name=name,
    )
    return runtime, ds.dataset_id


def _mk_claim(
    claim_id: str,
    artifact_id: str,
    metric_path: str,
    claim_text: str,
    value: float | int | str | None,
    unit: str = "dB",
    *,
    sample_size: int | None = 100,
    provenance_kind: str = "stat_tool",
    sql_or_op_digest: str | None = None,
) -> VerifiedClaim:
    return VerifiedClaim(
        claim_id=claim_id,
        artifact_id=artifact_id,
        metric_path=metric_path,
        claim_text=claim_text,
        value=value,
        unit=unit,
        evidence_kind="fact",
        provenance_kind=provenance_kind,  # type: ignore[arg-type]
        sample_size=sample_size,
        sql_or_op_digest=sql_or_op_digest,
    )


def _mk_art_ref(
    artifact_id: str,
    *,
    tool_name: str = "run_stat_tool",
    evidence_type: EvidenceType = EvidenceType.SCATTER_CHART,
    brief_highlights: str = "",
    chart_spec_path: str | None = None,
) -> ArtifactRef:
    return ArtifactRef(
        artifact_id=artifact_id,
        tool_name=tool_name,
        evidence_type=evidence_type,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint=f"qfp_{artifact_id}",
        semantic_fingerprint=f"sfp_{artifact_id}",
        summary_json_path=f"/tmp/{artifact_id}.json",
        chart_spec_path=chart_spec_path,
        sha256="0" * 64,
        row_count=10,
        brief_highlights=brief_highlights,
    )


def _mk_tool_art(
    artifact_id: str,
    *,
    tool_name: str = "run_stat_tool",
    evidence_type: EvidenceType = EvidenceType.CHANGEPOINT_SCAN,
    brief_highlights: str = "",
    summary_dict: dict[str, Any] | None = None,
) -> ToolArtifact:
    return ToolArtifact(
        artifact_id=artifact_id,
        tool_name=tool_name,
        evidence_type=evidence_type,
        grain=DrillLevel.RECORD,
        coverage_status="complete",
        query_fingerprint=f"qfp_{artifact_id}",
        semantic_fingerprint=f"sfp_{artifact_id}",
        summary_json_path=f"/tmp/{artifact_id}.json",
        sha256="0" * 64,
        row_count=10,
        brief_highlights=brief_highlights,
        summary_dict=summary_dict or {},
        claimable_metrics={},
    )


# ---------------------------------------------------------------------------
# Issue 1: export-html custom_echarts pass-through + epoch_ms + UTC hover + SFN
# ---------------------------------------------------------------------------


def test_v70_issue1_custom_echarts_export_html_and_hover_utc_sfn() -> None:
    """Issue 1: build_custom_chart_spec + render_chart_html + index.html handle custom_echarts
    ts_epoch_ms & radio_slot charts cleanly without collapsing epoch_ms as slot."""
    base_ms = int(dt.datetime(2026, 3, 25, 10, 11, 21, tzinfo=dt.timezone.utc).timestamp() * 1000)

    # 1A) Short-window (<5000ms) custom scatter chart with ts_epoch_ms + radio_slot + ueSymPos
    short_rows = [
        {
            "ts_epoch_ms": base_ms + i * 50,
            "radio_slot": 2007 + i * 100,
            "ueSymPos": 12 if i % 2 == 0 else 13,
            "bfgain_0": round(8.5 - 0.1 * i, 3),
            "bfgain_2": round(8.1 + 0.05 * i, 3),
        }
        for i in range(16)
    ]
    short_spec_dict = build_custom_chart_spec(
        rows=short_rows,
        chart_type="scatter",
        x_col="ts_epoch_ms",
        y_cols=["bfgain_0", "bfgain_2"],
        title="亚秒级 BF Gain 时序散点图",
        subtitle="10:11:21.000 ~ 10:11:21.750",
    )
    assert short_spec_dict["x_unit"] == "epoch_ms"
    eopt_short = short_spec_dict["echarts_option"]
    assert eopt_short["useUTC"] is True
    assert eopt_short["xAxis"]["type"] == "time"
    assert eopt_short["xAxis"]["axisLabel"]["formatter"] == "{HH}:{mm}:{ss}.{SSS}"
    assert "{primary|" not in str(eopt_short["xAxis"]["axisLabel"]["formatter"])
    assert eopt_short["legend"]["itemGap"] == 16
    assert eopt_short["grid"]["right"] >= 48
    meta_short = short_spec_dict["children_breakdown"]["meta"]
    assert meta_short["has_slot_dim"] is True
    assert meta_short["has_sym_dim"] is True

    # 1B) Long-window (>=5000ms) custom scatter chart -> explicit plain {HH}:{mm}:{ss}
    long_rows = [
        {
            "ts_epoch_ms": base_ms + i * 10000,
            "radio_slot": 19180 + i * 20000,
            "bfgain_0": round(9.0 - (6.0 if i >= 8 else 0.0), 2),
        }
        for i in range(16)
    ]
    long_spec_dict = build_custom_chart_spec(
        rows=long_rows,
        chart_type="scatter",
        x_col="ts_epoch_ms",
        y_cols=["bfgain_0"],
        title="长窗 BF Gain 时序散点图",
    )
    assert long_spec_dict["x_unit"] == "epoch_ms"
    eopt_long = long_spec_dict["echarts_option"]
    assert eopt_long["xAxis"]["type"] == "time"
    assert eopt_long["xAxis"]["axisLabel"]["formatter"] == "{HH}:{mm}:{ss}"
    assert "{primary|" not in str(eopt_long["xAxis"]["axisLabel"]["formatter"])

    # 1C) radio_slot custom scatter chart
    slot_rows = [
        {"radio_slot": 1800 + i * 200, "preSinr": round(16.0 + (i % 2) * 2.0, 2)}
        for i in range(12)
    ]
    slot_spec_dict = build_custom_chart_spec(
        rows=slot_rows,
        chart_type="scatter",
        x_col="radio_slot",
        y_cols=["preSinr"],
        title="空口时隙散点图",
    )
    assert slot_spec_dict["echarts_option"]["xAxis"]["scale"] is True

    # 1D) Render export-html and verify custom_echarts pass-through + UTC hover formatter
    short_spec_obj = ChartSpec.model_validate(short_spec_dict)
    html_short = render_chart_html(short_spec_obj)
    assert "function buildCustomEChartsOption(" in html_short
    assert 'cbTop.mode === "custom_echarts"' in html_short
    assert "opt.useUTC = true;" in html_short
    assert "formatUtcMs" in html_short
    assert "formatSfnSlotLabel" in html_short
    assert "if (isCustomEcharts)" in html_short

    # Verify index.html also carries custom_echarts UTC hover + radio_slot formatters
    index_html = (REPO_ROOT / "src/srs_agent/app/static/index.html").read_text(encoding="utf-8")
    assert "const fmtUtcMs = (ms, withMs) =>" in index_html
    assert "const fmtSfnSlot = (slotVal, verbose) =>" in index_html
    assert "optClone.useUTC = true;" in index_html
    assert 'ax.axisLabel.formatter = shortWin ? "{HH}:{mm}:{ss}.{SSS}" : "{HH}:{mm}:{ss}"' in index_html

    # 1E) Execute generated export-html JS in Node.js to prove runtime option & hover formatting
    if shutil.which("node"):
        m_script = re.search(
            r"(function pad2\(n\).*?function buildEChartsOption\(spec, containerEl\) \{.*?\n\}\n)",
            html_short,
            re.DOTALL,
        )
        assert m_script is not None, "Could not locate chart_html JS runtime functions"
        js_runtime = m_script.group(1)
        node_probe = f"""
{js_runtime}
const shortSpec = {json.dumps(short_spec_dict, ensure_ascii=False)};
const longSpec = {json.dumps(long_spec_dict, ensure_ascii=False)};
const slotSpec = {json.dumps(slot_spec_dict, ensure_ascii=False)};

const optShort = buildEChartsOption(shortSpec, null);
const optLong = buildEChartsOption(longSpec, null);
const optSlot = buildEChartsOption(slotSpec, null);

const firstPt = optShort.series[0].data[0];
const tipShort = optShort.tooltip.formatter([{{
  seriesName: optShort.series[0].name,
  value: firstPt,
  marker: "*"
}}]);
const tipSlot = optSlot.tooltip.formatter([{{
  seriesName: optSlot.series[0].name,
  value: optSlot.series[0].data[0],
  marker: "*"
}}]);
const slotAxisTick = optSlot.xAxis.axisLabel.formatter(2007);

console.log(JSON.stringify({{
  short_x_type: optShort.xAxis.type,
  short_utc: optShort.useUTC,
  short_fmt: optShort.xAxis.axisLabel.formatter,
  short_grid_right: optShort.grid.right,
  short_tip: tipShort,
  long_x_type: optLong.xAxis.type,
  long_fmt: optLong.xAxis.axisLabel.formatter,
  slot_scale: optSlot.xAxis.scale,
  slot_tick: slotAxisTick,
  slot_tip: tipSlot,
}}));
"""
        proc = subprocess.run(
            ["node", "-e", node_probe],
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        )
        res = json.loads(proc.stdout.strip())
        assert res["short_x_type"] == "time"
        assert res["short_utc"] is True
        assert res["short_fmt"] == "{HH}:{mm}:{ss}.{SSS}"
        assert res["short_grid_right"] >= 48
        assert "10:11:21.000" in res["short_tip"]
        assert "SFN 100" in res["short_tip"]
        assert "Slot 7" in res["short_tip"]
        assert "sym 12" in res["short_tip"]
        assert "+896" not in res["short_tip"]
        assert res["long_x_type"] == "time"
        assert res["long_fmt"] == "{HH}:{mm}:{ss}"
        assert res["slot_scale"] is True
        assert "SFN 100" in res["slot_tick"]
        assert "SFN 90" in res["slot_tip"]


# ---------------------------------------------------------------------------
# Issue 2: S0-Neg 1-second flat no-mutation negative control
# ---------------------------------------------------------------------------


def test_v70_issue2_s0_neg_flat_no_mutation_end_to_end(tmp_path: Path) -> None:
    """Issue 2: S0-Neg (1s flat 400-row dataset, 2 Slots x 2 Symbols) -> NO_SIGNIFICANT_MUTATION,
    mark_lines == [], changepoint_ts_ms is None, honest fallback report & Verifier 3.0 acceptance."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "postSinrPerUe[0]",
    ]
    rows: list[list[Any]] = []
    # 100 frames (1s @ 10ms/frame) x 2 slots (7, 17) x 2 symbols (12, 13) = 400 flat rows
    for f_idx in range(100):
        sfn = 100 + f_idx
        for slot_in_frame in (7, 17):
            subfrm = slot_in_frame // 2
            slot_id = slot_in_frame % 2
            for sym in (12, 13):
                jitter = ((f_idx * 7 + slot_in_frame + sym) % 5 - 2) * 0.015
                pre_sinr = round(18.00 + jitter, 3)
                ni = round(-114.50 + jitter * 0.5, 3)
                rsrp = round(-84.20 + jitter * 0.5, 3)
                bf0 = round(8.40 + jitter * 0.5, 3)
                bf1 = round(8.20 + jitter * 0.5, 3)
                post0 = round(pre_sinr + bf0, 3)
                rows.append([
                    "2026-03-25",
                    "10:11:21",
                    sfn,
                    subfrm,
                    slot_id,
                    sym,
                    sym,
                    101,
                    40001,
                    0,
                    pre_sinr,
                    ni,
                    rsrp,
                    bf0,
                    bf1,
                    post0,
                ])

    assert len(rows) == 400
    rt, ds_id = _ingest_l1(tmp_path, "s0_neg_flat", header, rows)
    mounts = [SessionDatasetMount(session_id="s_s0neg", dataset_id=ds_id, role_arm="A", source_type="l1_srs")]

    art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        params={"metric_col": "preSinr"},
        dataset_ids=[ds_id],
        mounts=mounts,
    )

    sd = art.summary_dict
    assert sd["mutation_regime"] == "NO_SIGNIFICANT_MUTATION"
    anchor = sd["anchor"]
    assert anchor["changepoint_ts_ms"] is None
    assert anchor["changepoint_wall_hms"] is None
    assert anchor["changepoint_sfn_slot"] is None

    # Chart must NOT draw any fake orange t0 changepoint line (and must emit only 1 stability scan chart)
    chart_ids = sd.get("child_chart_artifact_ids") or []
    assert len(chart_ids) == 1, f"Expected single stability scan chart (no companion changepoint charts), got {chart_ids}"
    spec_dict = rt.load_chart_spec(chart_ids[0])
    assert spec_dict is not None
    assert (spec_dict.get("mark_lines") or []) == []
    assert "无显著突变" in str(spec_dict.get("title") or "")
    assert "变点定锚时序图" not in str(spec_dict.get("title") or "")
    assert "全窗平稳" in str(spec_dict.get("subtitle") or "")
    assert "异常劣化窗" not in str(spec_dict.get("subtitle") or "")

    # Honest highlights & registered claims
    assert "NO_SIGNIFICANT_MUTATION" in art.brief_highlights
    assert "无显著突变" in art.brief_highlights
    ck = set(art.claimable_metrics.keys())
    for suffix in ("overall_val", "ref_val", "anom_val", "delta", "abs_delta"):
        assert f"anchor.preSinr.{suffix}" in ck, ck

    # Deterministic fallback report must state honest no-mutation conclusion
    claims = [
        _mk_claim(
            f"c_{i}",
            art.artifact_id,
            cm.metric_path,
            cm.label,
            cm.value,
            cm.unit,
            sample_size=cm.sample_size,
            provenance_kind="stat_tool",
        )
        for i, cm in enumerate(art.claimable_metrics.values(), start=1)
    ]
    mut_sig = _extract_mutation_regime_signals([art], claims)
    assert mut_sig["has_no_significant_mutation"] is True
    assert any("NO_SIGNIFICANT_MUTATION" in pf for pf in mut_sig["priority_facts"])

    fb = build_universal_deterministic_fallback_report(
        analysis_id="ana_s0_neg",
        question="这一秒内有没有突变",
        claims=claims,
        artifacts=[art],
        boundaries=[],
        next_mining_leads=[],
        is_no_significant_mutation=True,
    )
    assert "全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变" in (fb.chat_summary or "")
    assert "无显著突变" in fb.rendered_markdown

    # Verifier 3.0 accepts natural S0-Neg phrasing & rejects fabricated symbol count ("4 个符号")
    ov = float(art.claimable_metrics["anchor.preSinr.overall_val"].value)
    dl = float(art.claimable_metrics["anchor.preSinr.delta"].value)
    q_entities = {
        "wall_time_hms": ["10:11:21"],
        "radio_slot": [7, 17],
        "symIdx": [12, 13],
    }
    good_text = (
        f"在 1 秒内（10:11:21.000~10:11:21.995），数据覆盖 2 个 Slot（slot_in_frame=7 vs 17）"
        f"与 2 个符号（symIdx=12 vs 13），preSinr 全窗均值 {ov:.2f} dB，波动幅度 {dl:+.4f} dB，"
        f"全窗平稳，未检测到显著突变。"
    )
    v_ok = verify_natural_report_dual_ledger(
        good_text,
        claims,
        queried_entities=q_entities,
        question="这一秒内有没有突变",
    )
    assert v_ok["is_valid"], f"Expected S0-Neg natural text to pass Verifier 3.0, got: {v_ok['errors']}"

    bad_text = f"在 1 秒内，数据覆盖 4 个符号，preSinr 全窗均值 {ov:.2f} dB，全窗平稳无显著突变。"
    v_bad = verify_natural_report_dual_ledger(
        bad_text,
        claims,
        queried_entities=q_entities,
        question="这一秒内有没有突变",
    )
    assert not v_bad["is_valid"], "Fabricated '4 个符号' when only 2 symbols exist must be caught!"


# ---------------------------------------------------------------------------
# Issue 3 & 4: Claim priority, W3-D1 multi-stream scan, chart dedup, S2B-Q1 dim
# ---------------------------------------------------------------------------


def test_v70_issue3_4_claim_priority_w3d1_multistream_dedup_and_s2b_dim(tmp_path: Path) -> None:
    """Issue 3 & 4: _prioritize_claims_for_display, W3-D1 multi-stream anchor scan,
    chart deduplication + flat suppression, S2B-Q1 dominant_dim in synth prompt, Verifier 3.0."""
    # Part A: _prioritize_claims_for_display
    n1_sql_claim = _mk_claim(
        "c_sql_n1", "art_sql_n1", "sql.row0.bfg0", "单行样本 bfg0", 8.45,
        sample_size=1, provenance_kind="sandbox_sql",
    )
    probe_claim = _mk_claim(
        "c_probe_anchor", "art_anchor", "anchor.instBfSinrGain[0].delta", "主跌落幅度", -7.21,
        sample_size=120, provenance_kind="stat_tool",
    )
    agg_sql_claim = _mk_claim(
        "c_sql_agg", "art_sql_agg", "sql.agg.bfg0", "聚合均值 bfg0", 5.12,
        sample_size=240, provenance_kind="sandbox_sql",
    )
    bulk_claims = [
        _mk_claim(
            f"c_bulk_{i}", "art_bulk_joint", f"joint_l1_l2.ambr_{i}.mean", f"批量联合指标 {i}",
            float(i), sample_size=100, provenance_kind="stat_tool",
        )
        for i in range(55)
    ]

    ordered = _prioritize_claims_for_display(
        [n1_sql_claim, *bulk_claims, probe_claim, agg_sql_claim]
    )
    order_ids = [c.claim_id for c in ordered]
    assert order_ids[0] == "c_probe_anchor"
    assert order_ids[1] == "c_sql_agg"
    assert order_ids.index("c_bulk_0") < order_ids.index("c_sql_n1")
    assert order_ids.index("c_bulk_47") < order_ids.index("c_sql_n1")
    assert order_ids.index("c_sql_n1") < order_ids.index("c_bulk_48")

    # Part B: W3-D1 multi-stream anchor scan (stream 0 drops -7.21 dB at 01:33:52, stream 2 flat)
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
        "instBfSinrGain[0]",
        "instBfSinrGain[1]",
        "instBfSinrGain[2]",
        "instBfSinrGain[3]",
        "postSinrPerUe[0]",
    ]
    base_dt = dt.datetime(2026, 3, 25, 1, 33, 30, tzinfo=dt.timezone.utc)
    base_ms = int(base_dt.timestamp() * 1000)
    rows: list[list[Any]] = []
    # 40 seconds (01:33:30..01:34:09), 5 rows/sec = 200 rows; step drop at 01:33:52 (sec_idx=22)
    for sec_idx in range(40):
        for sub in range(5):
            ms = base_ms + sec_idx * 1000 + sub * 200
            tot_slots = 500 * 20 + (sec_idx * 1000 + sub * 200) * 2
            sfn = (tot_slots // 20) % 1024
            sl_in_f = tot_slots % 20
            uw_t = _hms_from_ms(ms)
            after_drop = sec_idx >= 22  # 01:33:52 onwards
            jitter = ((sec_idx * 3 + sub) % 5 - 2) * 0.02
            bf0 = round((2.00 if after_drop else 9.21) + jitter, 3)  # -7.21 dB step
            bf1 = round((2.10 if after_drop else 9.00) + jitter, 3)
            bf2 = round(8.50 + jitter * 0.5, 3)  # flat stream 2
            bf3 = round(8.45 + jitter * 0.5, 3)  # flat stream 3
            post0 = round((14.14 if after_drop else 30.35) + jitter, 3)  # -16.21 dB step
            rows.append([
                "2026-03-25",
                uw_t,
                sfn,
                sl_in_f // 2,
                sl_in_f % 2,
                12,
                12,
                101,
                40001,
                0,
                21.14 + jitter,
                -114.0,
                -85.0,
                bf0,
                bf1,
                bf2,
                bf3,
                post0,
            ])

    rt, ds_id = _ingest_l1(tmp_path, "w3_d1_multistream", header, rows)
    mounts = [SessionDatasetMount(session_id="s_w3d1", dataset_id=ds_id, role_arm="A", source_type="l1_srs")]

    for p_params in ({}, {"metric_col": "instBfSinrGain"}):
        art_w3d1 = run_stat_tool(
            rt,
            op="anchor_anomaly_window",
            params=p_params,
            dataset_ids=[ds_id],
            mounts=mounts,
        )
        sd_w = art_w3d1.summary_dict
        assert sd_w["mutation_regime"] == "SINGLE_CHANGEPOINT"
        assert sd_w["metric"] == "instBfSinrGain[0]", sd_w
        t0_hms = str(sd_w["anchor"]["changepoint_wall_hms"] or "")
        assert t0_hms in ("01:33:51", "01:33:52", "01:33:53"), f"Wrong t0 locked: {t0_hms}"
        delta_cm = art_w3d1.claimable_metrics["anchor.instBfSinrGain[0].delta"]
        assert abs(float(delta_cm.value) - (-7.21)) < 0.35, delta_cm

    # Explicitly pinned flat stream [2] must yield NO_SIGNIFICANT_MUTATION (never fake 01:33:34 split!)
    art_flat2 = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        params={"metric_col": "instBfSinrGain[2]"},
        dataset_ids=[ds_id],
        mounts=mounts,
    )
    assert art_flat2.summary_dict["mutation_regime"] == "NO_SIGNIFICANT_MUTATION"
    flat2_cids = art_flat2.summary_dict.get("child_chart_artifact_ids") or []
    assert len(flat2_cids) == 1
    flat2_spec = rt.load_chart_spec(flat2_cids[0])
    assert flat2_spec is not None and (flat2_spec.get("mark_lines") or []) == []

    # Part C: Duplicate chart dedup + NO_SIGNIFICANT_MUTATION suppression alongside genuine mutation
    spec_cp_path = tmp_path / "cp_chart.json"
    spec_cp_path.write_text(
        json.dumps(
            {
                "title": "L1 BF Gain 变点定锚时序图（t0=09:20:16）",
                "series": [{"name": "bf0", "data": [[1, 9.0], [2, 2.0]]}],
                "mark_lines": [{"x_slot": 2, "kind": "changepoint", "label": "t0 09:20:16"}],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    spec_dup_path = tmp_path / "cp_chart_dup.json"
    spec_dup_path.write_text(spec_cp_path.read_text(encoding="utf-8"), encoding="utf-8")

    spec_flat_path = tmp_path / "flat_chart.json"
    spec_flat_path.write_text(
        json.dumps(
            {
                "title": "预估 SINR 时序稳定性扫描（全窗平稳，无显著突变）",
                "series": [{"name": "preSinr", "data": [[1, 18.0], [2, 18.0]]}],
                "mark_lines": [],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    ref_cp1 = _mk_art_ref("art_cp_1", brief_highlights="SINGLE_CHANGEPOINT t0=09:20:16", chart_spec_path=str(spec_cp_path))
    ref_cp2_dup = _mk_art_ref("art_cp_2", brief_highlights="SINGLE_CHANGEPOINT t0=09:20:16", chart_spec_path=str(spec_dup_path))
    ref_flat = _mk_art_ref("art_flat_1", brief_highlights="NO_SIGNIFICANT_MUTATION 全窗平稳，无显著突变", chart_spec_path=str(spec_flat_path))

    deduped = _filter_empty_placeholder_charts([ref_flat, ref_cp1, ref_cp2_dup])
    assert [r.artifact_id for r in deduped] == ["art_cp_1"]

    kept_flat = _filter_empty_placeholder_charts([ref_flat])
    assert [r.artifact_id for r in kept_flat] == ["art_flat_1"]

    # Part D: S2B-Q1 PERIODIC_INTRA_FRAME_MUTATION dominant_dim surfaced in synth prompt
    s2b_art = _mk_tool_art(
        "art_s2b_periodic",
        tool_name="run_stat_tool",
        evidence_type=EvidenceType.CHANGEPOINT_SCAN,
        brief_highlights="PERIODIC_INTRA_FRAME_MUTATION dominant_dim=ueSymPos (12 vs 13), co_splitting_dims=['resourceId']",
        summary_dict={
            "op": "anchor_anomaly_window",
            "mutation_regime": "PERIODIC_INTRA_FRAME_MUTATION",
            "periodic_mutation": {
                "dominant_dim": "ueSymPos",
                "dominant_dim_label": "符号位置 (ueSymPos/symIdx)",
                "pairing_level": "intra_slot",
                "co_splitting_dims": ["resourceId"],
                "group_stats": {"12": {"median": 18.0}, "13": {"median": 2.0}},
            },
        },
    )
    sig_s2b = _extract_mutation_regime_signals([s2b_art], [])
    assert sig_s2b["has_genuine_mutation"] is True
    assert sig_s2b["has_no_significant_mutation"] is False
    assert any("ueSymPos" in pf and "resourceId" in pf for pf in sig_s2b["priority_facts"])

    sys_prompt, payload = _build_v70_synth_prompts(
        question="这一秒内有什么变化",
        claims=[probe_claim],
        premise_verdicts=[],
        summary_points=[],
        conclusion_kind=ConclusionKind.DESCRIPTIVE_OBSERVATION.value,
        boundaries=[],
        domain_facts=[],
        next_mining_leads=[],
        priority_facts=sig_s2b["priority_facts"],
    )
    assert "dominant_dim" in sys_prompt
    assert any("ueSymPos" in pf and "resourceId" in pf for pf in payload.get("priority_facts", []))

    # Part E: Verifier 3.0 sub-second HH:MM:SS.mmm, Cycle #N, vs entity lists, and unit equivalences
    v_res = verify_natural_report_dual_ledger(
        "于 01:34:56.061（SFN 151, Slot 12, Cycle #18）观测到 symIdx=12 vs 13 与 slot_in_frame=7 vs 17 跳变，"
        "主跌落幅度 -7.21 dB，持续 2 秒，延迟 50 毫秒，传输 1024 字节。",
        {
            "c1": {"claim_id": "c1", "metric_path": "anchor.delta", "label": "主跌落", "value": -7.21, "unit": "dB"},
            "c2": {"claim_id": "c2", "metric_path": "dur", "label": "持续时长", "value": 2.0, "unit": "s"},
            "c3": {"claim_id": "c3", "metric_path": "lat", "label": "延迟", "value": 50.0, "unit": "ms"},
            "c4": {"claim_id": "c4", "metric_path": "tb", "label": "传输字节", "value": 1024.0, "unit": "bytes"},
        },
        queried_entities={
            "wall_time_hms": ["01:34:56"],
            "frmNum": [151],
            "radio_slot": [7, 12, 17],
            "symIdx": [12, 13],
        },
        question="分析突变时刻与符号跳变",
    )
    assert v_res["is_valid"], f"Unexpected Verifier 3.0 violations: {v_res['errors']}"


# ---------------------------------------------------------------------------
# Issue 5: Companion L1 Simpson check + Critic Gate + Weak-field Chinese L2 purge
# ---------------------------------------------------------------------------


def test_v70_issue5_simpson_companion_l1_and_weak_field_chinese_l2_purge(tmp_path: Path) -> None:
    """Issue 5: audit_confounders catches L1 preSinr->postSinrPerUe[0] Simpson reversal even on
    v_l1_ue_sounding_round or non-reversing target srsUeNiDb; critic_gate blocks joint bypass &
    matches Chinese weak-field queries; synthesize_v70_report purges unfiltered L2 metrics from
    mixed-CTE / joint_l1_l2 artifacts and registers them in forbidden_tainted_values."""
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "preSinr",
        "srsUeNiDb",
        "usrRsrp",
        "instBfSinrGain[0]",
        "postSinrPerUe[0]",
    ]

    def _build_arm_rows(is_arm_b: bool) -> list[list[Any]]:
        out: list[list[Any]] = []
        n_total = 100
        # Arm A: 80 strong (preSinr ~ 18), 20 weak (preSinr ~ 4)
        # Arm B: 20 strong (preSinr ~ 18), 80 weak (preSinr ~ 4)
        n_strong = 20 if is_arm_b else 80
        for i in range(n_total):
            strong = i < n_strong
            jitter = ((i % 5) - 2) * 0.1
            pre = (18.0 if strong else 4.0) + jitter
            bf_gain = (8.7 if is_arm_b else 6.0) + jitter * 0.2  # +2.7 dB true gain for B
            post = pre + bf_gain
            ni = -114.0 + jitter * 0.1
            rsrp = (-78.0 if strong else -98.0) + jitter
            out.append([
                "2026-03-25",
                f"09:00:{i % 60:02d}",
                100 + i,
                0,
                0,
                12,
                12,
                101,
                40001 + (i % 4),
                0,
                round(pre, 3),
                round(ni, 3),
                round(rsrp, 3),
                round(bf_gain, 3),
                round(post, 3),
            ])
        return out

    rt = _make_runtime(tmp_path)
    _, ds_a = _ingest_l1(tmp_path, "w3_f1_arm_a", header, _build_arm_rows(False), rt=rt)
    _, ds_b = _ingest_l1(tmp_path, "w3_f1_arm_b", header, _build_arm_rows(True), rt=rt)
    mounts = [
        SessionDatasetMount(session_id="s_f1", dataset_id=ds_a, role_arm="A", source_type="l1_srs"),
        SessionDatasetMount(session_id="s_f1", dataset_id=ds_b, role_arm="B", source_type="l1_srs"),
    ]

    # Case 1: Called on v_l1_ue_sounding_round with target_metric="srsUeNiDb"
    art_round = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "view": "v_l1_ue_sounding_round",
            "group_col": "role_arm",
            "target_metric": "srsUeNiDb",
        },
        dataset_ids=[ds_a, ds_b],
        mounts=mounts,
    )
    assert art_round.summary_dict["simpson_reversal"] is True, art_round.summary_dict
    assert len(art_round.summary_dict.get("strata_summary") or []) >= 2

    # Case 2: Called on v_l1_srs_valid with non-reversing target_metric="srsUeNiDb"
    art_ni = run_stat_tool(
        rt,
        op="audit_confounders",
        params={
            "view": "v_l1_srs_valid",
            "group_col": "role_arm",
            "target_metric": "srsUeNiDb",
        },
        dataset_ids=[ds_a, ds_b],
        mounts=mounts,
    )
    assert art_ni.summary_dict["simpson_reversal"] is True, art_ni.summary_dict
    assert len(art_ni.summary_dict.get("strata_summary") or []) >= 2

    # Part B: critic_gate guards
    gate_state_ab = {
        "mounted_sources": ["l1_srs", "l2_537"],
        "mounted_datasets": [{"dataset_id": ds_a, "source_type": "l1_srs", "role_arm": "A"}],
        "audit_events": [],
    }
    joint_only_art = [
        {
            "tool_name": "joint_ambr_analysis",
            "evidence_type": "joint_l1_l2_analysis",
            "summary_dict": {"op": "joint_l1_l2", "confounders_checked": ["srsUeNiDb"]},
        }
    ]
    err_inv3 = _check_inv3_confounder_audit(
        gate_state_ab,
        joint_only_art,
        {"conclusion_kind": ConclusionKind.AB_EVALUATION.value},
    )
    assert err_inv3 is not None, "joint_ambr_analysis without L1 preSinr coverage must NOT bypass INV-3!"

    for cn_q in ("如果只看弱场呢", "preSinr 小于 10 dB 对比结果", "弱场下对比 A 和 B"):
        err_wf = _check_inv3_l1_subset_l2_mismatch(
            {"user_query": cn_q},
            [
                {
                    "tool_name": "run_sandbox_sql",
                    "summary_dict": {
                        "sql": "WITH l1 AS (SELECT * FROM v_l1_srs_valid WHERE preSinr < 10) "
                        "SELECT AVG(se_byte_per_rb) FROM v_l2_537_valid"
                    },
                }
            ],
            {"summary_points": ["频谱效率 25.76 vs 20.88"]},
        )
        assert err_wf is not None, f"Weak-field guard missed Chinese query: {cn_q}"

    # Part C: synthesize_v70_report weak-field Chinese query + mixed-CTE & joint_l1_l2 L2 purge
    art_l1_filtered = _mk_tool_art(
        "art_l1_wf",
        tool_name="run_sandbox_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        brief_highlights="弱场 preSinr < 10 dB L1 postSinrPerUe[0] 对比：A=10.0 dB vs B=12.8 dB (+2.8 dB)",
        summary_dict={"sql": 'SELECT role_arm, AVG("postSinrPerUe[0]") FROM v_l1_srs_valid WHERE preSinr < 10 GROUP BY role_arm'},
    )
    art_mixed_cte_l2 = _mk_tool_art(
        "art_mixed_cte",
        tool_name="run_sandbox_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        brief_highlights="L2 频谱效率 25.76 vs 20.88 Byte/RB，BLER 6.2% vs 7.8%",
        summary_dict={
            "sql": (
                "WITH l1_wf AS (SELECT crnti FROM v_l1_srs_valid WHERE preSinr < 10) "
                "SELECT role_arm, AVG(se_byte_per_rb) AS se, AVG(bler) AS bler FROM v_l2_537_valid GROUP BY role_arm"
            )
        },
    )
    art_joint_l2 = _mk_tool_art(
        "art_joint_mix",
        tool_name="joint_ambr_analysis",
        evidence_type=EvidenceType.JOINT_L1_L2_ANALYSIS,
        brief_highlights="joint_l1_l2 v_l1_srs preSinr + v_l2_537 tb_total_bytes",
        summary_dict={"op": "joint_l1_l2", "view": "v_l1_srs_valid + v_l2_537_valid"},
    )
    art_aligned_l2 = _mk_tool_art(
        "art_joined_win",
        tool_name="run_sandbox_sql",
        evidence_type=EvidenceType.SQL_EXPLORATION,
        brief_highlights="显式 JOIN v_segment_window 时间窗对齐 L2 吞吐",
        summary_dict={
            "sql": (
                "SELECT role_arm, AVG(se_byte_per_rb) AS se_aligned "
                "FROM v_l2_537_valid JOIN v_segment_window USING (dataset_id) GROUP BY role_arm"
            )
        },
    )

    wf_claims = [
        _mk_claim(
            "c_l1_a", "art_l1_wf", "l1.weak.postSinr.A", "弱场 A 组 postSinrPerUe[0]", 10.0, "dB",
            sample_size=20, provenance_kind="sandbox_sql",
            sql_or_op_digest="SELECT AVG(postSinrPerUe[0]) FROM v_l1_srs_valid WHERE preSinr < 10",
        ),
        _mk_claim(
            "c_l1_b", "art_l1_wf", "l1.weak.postSinr.B", "弱场 B 组 postSinrPerUe[0]", 12.8, "dB",
            sample_size=80, provenance_kind="sandbox_sql",
            sql_or_op_digest="SELECT AVG(postSinrPerUe[0]) FROM v_l1_srs_valid WHERE preSinr < 10",
        ),
        _mk_claim(
            "c_l2_se_a", "art_mixed_cte", "sql.l2.se_byte_per_rb.A", "A 组频谱效率 se_byte_per_rb", 25.76, "Byte/RB",
            sample_size=500, provenance_kind="sandbox_sql",
            sql_or_op_digest="WITH l1_wf AS (SELECT * FROM v_l1_srs_valid WHERE preSinr < 10) SELECT AVG(se_byte_per_rb) FROM v_l2_537_valid",
        ),
        _mk_claim(
            "c_l2_se_b", "art_mixed_cte", "sql.l2.se_byte_per_rb.B", "B 组频谱效率 se_byte_per_rb", 20.88, "Byte/RB",
            sample_size=500, provenance_kind="sandbox_sql",
            sql_or_op_digest="WITH l1_wf AS (SELECT * FROM v_l1_srs_valid WHERE preSinr < 10) SELECT AVG(se_byte_per_rb) FROM v_l2_537_valid",
        ),
        _mk_claim(
            "c_l2_bler", "art_mixed_cte", "sql.l2.bler.A", "A 组误块率 bler", 6.2, "%",
            sample_size=500, provenance_kind="sandbox_sql",
            sql_or_op_digest="WITH l1_wf AS (SELECT * FROM v_l1_srs_valid WHERE preSinr < 10) SELECT AVG(bler) FROM v_l2_537_valid",
        ),
        _mk_claim(
            "c_l2_tb", "art_joint_mix", "joint_l1_l2.l2_summary.tb_total_bytes", "L2 传输块总字节 tb_total_bytes", 98765.0, "bytes",
            sample_size=500, provenance_kind="stat_tool",
            sql_or_op_digest="joint_l1_l2 v_l1_srs_valid preSinr v_l2_537_valid",
        ),
        _mk_claim(
            "c_l2_joined_ok", "art_joined_win", "sql.l2.aligned.se_byte_per_rb", "时间窗对齐频谱效率 se_byte_per_rb", 19.44, "Byte/RB",
            sample_size=120, provenance_kind="sandbox_sql",
            sql_or_op_digest="SELECT AVG(se_byte_per_rb) FROM v_l2_537_valid JOIN v_segment_window USING (dataset_id)",
        ),
    ]

    class _LeakingLlm:
        """Simulates a live LLM attempting to leak purged L2 numbers (25.76 / 6.2% / 98765)."""

        is_live = True

        def __init__(self) -> None:
            self.calls = 0

        def chat_json(self, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            return {
                "direct_answer": (
                    "弱场下 B 组 postSinrPerUe[0] 为 12.8 dB，高于 A 组 10.0 dB；"
                    "但 L2 频谱效率为 25.76 Byte/RB，BLER 为 6.2%，总字节 98765 bytes。"
                ),
                "chat_summary": "弱场 L1 B=12.8 dB vs A=10.0 dB，但 L2 频谱效率 25.76 Byte/RB。",
            }

    from srs_agent.schemas import ClaimableMetric

    reg_in: dict[str, ClaimableMetric] = {}
    for c in wf_claims:
        reg_in[c.claim_id] = ClaimableMetric(
            metric_path=c.metric_path,
            label=c.claim_text,
            value=c.value,
            unit=c.unit,
            artifact_id=c.artifact_id,
            sample_size=c.sample_size,
            provenance_kind=c.provenance_kind,
            sql_or_op_digest=c.sql_or_op_digest,
        )

    for cn_q in ("如果只看弱场呢", "preSinr 小于 10 dB 怎么对比"):
        state_base: dict[str, Any] = {
            "analysis_id": "ana_wf_test",
            "user_query": cn_q,
            "mounted_sources": ["l1_srs", "l2_537"],
            "mounted_datasets": [
                {"dataset_id": ds_a, "source_type": "l1_srs", "role_arm": "A"},
                {"dataset_id": "ds_l2", "source_type": "l2_537", "role_arm": "A"},
            ],
        }
        prop_in = {
            "conclusion_kind": ConclusionKind.AB_EVALUATION.value,
            "proposed_claims": [c.model_dump() for c in wf_claims],
            "summary_points": [
                "弱场 L1 postSinrPerUe[0] B=12.8 dB 优于 A=10.0 dB",
                "L2 频谱效率 25.76 vs 20.88 Byte/RB，BLER 6.2% vs 7.8%",
            ],
        }
        report_off = synthesize_v70_report(
            state_base,
            claim_registry=reg_in,
            artifacts=[art_l1_filtered, art_mixed_cte_l2, art_joint_l2, art_aligned_l2],
            conclusion_proposal=prop_in,
            llm_client=None,
        )
        kept_ids = {c.claim_id for c in report_off.verified_claims}
        assert "c_l1_a" in kept_ids and "c_l1_b" in kept_ids, kept_ids
        assert "c_l2_joined_ok" in kept_ids, "Explicit JOIN v_segment_window L2 claim must be preserved"
        for purged_id in ("c_l2_se_a", "c_l2_se_b", "c_l2_bler", "c_l2_tb"):
            assert purged_id not in kept_ids, f"Unfiltered L2 claim {purged_id} leaked on query '{cn_q}'!"
        for bad_num in ("25.76", "20.88", "6.2", "98765"):
            assert bad_num not in (report_off.chat_summary or "")
            assert bad_num not in (report_off.direct_answer or "")
        assert any("L2 537 视图不含 preSinr 列" in b for b in report_off.boundary_and_gaps)

        # Live path with leaking LLM proves forbidden_tainted_values catches 25.76/6.2/98765 and blocks leak!
        leaker = _LeakingLlm()
        report_live = synthesize_v70_report(
            state_base,
            claim_registry=reg_in,
            artifacts=[art_l1_filtered, art_mixed_cte_l2, art_joint_l2],
            conclusion_proposal=prop_in,
            llm_client=leaker,
            max_repairs=1,
        )
        assert leaker.calls >= 2, f"Expected Verifier 3.0 Pass 1 rejection via forbidden_tainted_values, calls={leaker.calls}"
        assert "25.76" not in (report_live.direct_answer or "")
        assert "25.76" not in (report_live.chat_summary or "")
        assert "98765" not in (report_live.direct_answer or "")
        assert "98765" not in (report_live.chat_summary or "")


# ---------------------------------------------------------------------------
# Issue 6: Odd-slot single-second left bound, shortRichChartLabel, near-left t0 label
# ---------------------------------------------------------------------------


def test_v70_issue6_odd_slot_scatter_left_bound_rich_tabs_and_near_left_markline(
    tmp_path: Path,
) -> None:
    """Issue 6: Odd-slot single-second scatter chart (T3c/T4c starting slot 7 at 10:11:21) never
    crosses backward to 10:11:20.996 while keeping frame alignment (% 20 == 0); index.html uses
    sequential shortRichChartLabel in rich mode; both index.html and chart_html.py shift near-left
    t0 markLine labels away from Y-axis title."""
    # Part A: Odd-slot single-second scatter (T4c: 100 frames SFN 100..199, slots 7 & 17, syms 12 & 13)
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "ueSymPos",
        "symIdx",
        "logicCellId",
        "crnti",
        "resourceId",
        "preSinr",
    ]
    rows: list[list[Any]] = []
    for f_idx in range(100):
        sfn = 100 + f_idx
        for slot_in_frame in (7, 17):
            for sym in (12, 13):
                rows.append([
                    "2026-03-25",
                    "10:11:21",
                    sfn,
                    slot_in_frame // 2,
                    slot_in_frame % 2,
                    sym,
                    sym,
                    101,
                    40001,
                    0,
                    18.0 if sym == 12 else 12.0,
                ])

    rt, ds_id = _ingest_l1(tmp_path, "t4c_odd_slot", header, rows)
    sent_map = rt.catalog.get_sentinels_map("l1_srs")
    earliest_sec_ms = int(dt.datetime(2026, 3, 25, 10, 11, 21, tzinfo=dt.timezone.utc).timestamp() * 1000)

    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog_sentinels=sent_map) as (con, meta):
        avail_cols = set(meta.get("l1_columns", []))
        spec = build_scatter_chart_spec(
            con,
            artifact_id="art_t4c",
            metric="preSinr",
            dataset_labels={ds_id: "T4c"},
            available_cols=avail_cols,
        )
        assert spec.shared_x_frame_bounds is not None
        assert spec.time_anchor_slot is not None
        assert spec.time_anchor_epoch_ms is not None
        assert spec.shared_x_frame_bounds[0] % 20 == 0
        assert spec.shared_x_frame_bounds[1] % 20 == 0
        slot_ms = 1.0 / max(1, (spec.scs_khz or 30) // 15)
        left_tick_ms = spec.time_anchor_epoch_ms + (
            spec.shared_x_frame_bounds[0] - spec.time_anchor_slot
        ) * slot_ms
        assert left_tick_ms >= earliest_sec_ms, (
            f"Leftmost X-axis tick crossed backward before 10:11:21.000: {_hms_ms_from_ms(left_tick_ms)}"
        )
        assert not _hms_ms_from_ms(left_tick_ms).startswith("10:11:20."), _hms_ms_from_ms(left_tick_ms)
        first_x = spec.series[0].data[0][0]
        first_pt_ms = spec.time_anchor_epoch_ms + (first_x - spec.time_anchor_slot) * slot_ms
        assert _hms_ms_from_ms(first_pt_ms).startswith("10:11:21."), _hms_ms_from_ms(first_pt_ms)

    # Part B: index.html shortRichChartLabel + near-left markLine label shift in index.html & chart_html.py
    index_html = (REPO_ROOT / "src/srs_agent/app/static/index.html").read_text(encoding="utf-8")
    assert "function shortRichChartLabel(" in index_html
    assert "shortRichChartLabel(a, ci, displayCharts)" in index_html
    assert "shortRichChartLabel(a, ci, streamedCharts)" in index_html
    assert "function shortJointChartLabel(" in index_html
    assert "isNearLeft" in index_html
    assert 'cpLabel.position = mIdx % 2 === 0 ? "insideMiddleTop" : "insideStartTop"' in index_html
    assert "cpLabel.distance = [10, 12]" in index_html
    assert "distance: isCp ? [8, 18] : [6, 4]" in index_html
    assert 'cpLabel.align = isLeftHalf ? "left" : "right"' in index_html

    chart_html_src = (REPO_ROOT / "src/srs_agent/reporting/chart_html.py").read_text(encoding="utf-8")
    assert "isNearLeft" in chart_html_src
    assert "insideMiddleTop" in chart_html_src

    # Execute shortRichChartLabel in Node.js to verify sequential numbering & disambiguation
    if shutil.which("node"):
        m_fn = re.search(
            r"(function extractRichChartBaseLabel\(.*?function shortRichChartLabel\(.*?\n\}\n)",
            index_html,
            re.DOTALL,
        )
        assert m_fn is not None, "Could not extract extractRichChartBaseLabel + shortRichChartLabel from index.html"
        js_fn = m_fn.group(1)
        node_tab_probe = f"""
{js_fn}
const charts = [
  {{ title: "L1 BF Gain 变点定锚时序图（t0=09:20:16）", brief_highlights: "bfgain" }},
  {{ title: "L1 BF Gain 变点定锚时序图（t0=09:20:16）", brief_highlights: "bfgain" }},
  {{ title: "综合 KPI 分组对比柱状图", brief_highlights: "kpi" }},
  {{ title: "信道可靠性 cheReliaRho 时序图", brief_highlights: "cheReliaRho" }},
];
const labels = charts.map((a, idx) => shortRichChartLabel(a, idx, charts));
console.log(JSON.stringify(labels));
"""
        proc = subprocess.run(
            ["node", "-e", node_tab_probe],
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        )
        labels = json.loads(proc.stdout.strip())
        assert len(labels) == 4
        for idx, lbl in enumerate(labels, start=1):
            assert lbl.startswith(f"图{idx} · "), f"Expected sequential 图{idx}, got: {lbl}"
        assert labels[0] != labels[1]
        assert "图4 · L1 BF Gain" not in labels[0]
        assert "图4 · L1 BF Gain" not in labels[1]
        assert "L2 MCS" not in labels[2]


# ---------------------------------------------------------------------------
# Investigator Static Prompt Byte-Lock & V-70 Hygiene Guard
# ---------------------------------------------------------------------------


def test_v70_investigator_static_prompt_byte_lock_and_hygiene() -> None:
    """Investigator static system prompt stays deterministic/byte-locked, preserves verbatim
    'ORDER BY uwTime LIMIT 12', and encodes V-70 mutation-regime & weak-field chart hygiene."""
    from srs_agent.agent.investigator import build_static_system_prompt

    p1 = build_static_system_prompt()
    p2 = build_static_system_prompt()
    assert p1 == p2
    assert "ORDER BY uwTime LIMIT 12" in p1
    assert "NO_SIGNIFICANT_MUTATION" in p1
    assert "PERIODIC_INTRA_FRAME_MUTATION" in p1
    assert "dominant_dim" in p1
    assert "co_splitting_dims" in p1
    assert "postSinr" in p1
