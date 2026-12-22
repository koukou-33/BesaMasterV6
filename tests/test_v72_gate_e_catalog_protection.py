"""BesaMaster v7.2 Phase 1 Gate E, OPT-11a, OPT-12 & OPT-01 comprehensive tests.

Covers:
1. Gate E / OPT-11a: Authoritative field-level VERIFIED write-lock in crystallizer.py
   (both scalar `fields` and `array_families`, structured `conflict_report`, non-destructive
   empty `code_ref` + non-conflicting CODE_AGENT sentinel enrichment, HUMAN full edit rights,
   and 100% `validate_knowledge_assets` pass).
2. OPT-11a: `srs-agent catalog-gap-report <csv_paths...> --emit-yaml-skeleton` (CSV & Parquet
   streaming via DuckDB, all-null & constant header exclusion, ranking, min/max/non_null_rate/
   distinct_count/3 samples, validator-compliant YAML skeleton with Appendix A.1 guidance,
   L2 537 auto-detection, and CLI end-to-end execution).
3. OPT-12 & Gate E: Dual-layer confidence isolation in `scan_t0_switches_and_comutations`
   (`verified_comutations` vs `unmapped_raw_leads`, strict disjointness, minimal unmapped schema
   with non-speculation contract notice, segregated `brief_highlights` / `limitations`,
   backward-compatible `top_comutations`, and zero coordinate leakage).
4. OPT-01: Operator source hygiene (`catalog.is_non_physical_field()` + explicit system
   coordinate exclusion in `co_moving_causal_scan`, `decision_stump_scan`, and
   `scan_t0_switches_and_comutations`) and AST-based SQL filter self-description (`sql_scope`
   with `has_where`, `where_expr`, `has_having`, `having_expr`, `limit_n` in `run_safe_sql_tool`).
"""

from __future__ import annotations

import csv
import json
import shutil
from pathlib import Path
from typing import Any

import duckdb
import yaml

from srs_agent.app import cli as cli_mod
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.knowledge.catalog import KnowledgeCatalog
from srs_agent.knowledge.crystallizer import apply_field_catalog_patch
from srs_agent.knowledge.gap_report import (
    generate_catalog_gap_report,
    render_gap_report_markdown,
)
from srs_agent.knowledge.validator import validate_knowledge_assets
from srs_agent.tools.drilldown_and_sql import extract_sql_scope_from_ast, run_safe_sql_tool
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.stat_tools import run_stat_tool

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"

UNMAPPED_NOTICE = "字典未登记物理定义，仅作原始异动线索，严禁根据英文缩写臆测其物理含义"


def _stage_assets(tmp_path: Path) -> Path:
    dst = tmp_path / "knowledge_assets"
    shutil.copytree(KNOWLEDGE_DIR, dst)
    return dst


def _make_runtime(tmp_path: Path, assets_dir: Path | None = None) -> ToolRuntime:
    settings = load_settings(workspace_dir=tmp_path, knowledge_dir=assets_dir or KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _ingest_l1_csv(
    tmp_path: Path,
    name: str,
    header: list[str],
    rows: list[list[Any]],
    *,
    assets_dir: Path | None = None,
) -> tuple[ToolRuntime, str]:
    rt = _make_runtime(tmp_path / f"ws_{name}", assets_dir=assets_dir)
    csv_path = tmp_path / f"{name}.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    ds, _ = ingest_dataset(
        [str(csv_path)],
        settings=rt.settings,
        db=rt.db,
        display_name=name,
        scs_khz=30,
    )
    return rt, ds.dataset_id


# ---------------------------------------------------------------------------
# 1. Gate E / OPT-11a: Authoritative VERIFIED Write-Lock (Scalar & Array)
# ---------------------------------------------------------------------------


def test_gate_e_verified_scalar_write_lock_and_conflict_report(tmp_path: Path) -> None:
    """CODE_AGENT cannot overwrite any core semantic attribute or HUMAN sentinel on a VERIFIED scalar field,
    while empty code_ref + non-conflicting CODE_AGENT sentinel enrichment and HUMAN edits remain allowed."""
    staged = _stage_assets(tmp_path)
    l1_yaml = staged / "field_catalog" / "l1_srs" / "v1.yaml"

    # 1) HUMAN authors a VERIFIED scalar field `srsPeriod` following Appendix A.2
    human_res = apply_field_catalog_patch(
        staged,
        source_type="l1_srs",
        field_name="srsPeriod",
        actor="HUMAN",
        patch={
            "status": "VERIFIED",
            "tlv_segment": "tlv1",
            "dtype": "uint16",
            "physical_role": "FREQ_RESOURCE",
            "data_level": "ue",
            "zh_name": "SRS 轮发周期",
            "unit": "slot",
            "scale": None,
            "offset": 0,
            "notes": "专家人工确认：SRS 轮发周期配置值，切勿标为 TIME_COORD。",
            "code_ref": None,
            "sentinels": [
                {
                    "value": 65535,
                    "kind": "INVALID_INIT",
                    "source": "HUMAN",
                    "meaning": "未配置或无效周期占位",
                }
            ],
        },
    )
    assert human_res["ok"] is True, human_res
    assert human_res["conflict_report"] == []
    assert validate_knowledge_assets(staged) == []

    snapshot_after_human = l1_yaml.read_text(encoding="utf-8")

    # 2) CODE_AGENT attempts purely conflicting overwrite of all core semantic attributes -> HARD BLOCKED
    conflict_patch = {
        "status": "CODE_VERIFIED",
        "physical_role": "TIME_COORD",
        "data_level": "record",
        "dtype": "int32",
        "scale": 0.5,
        "offset": -10,
        "unit": "ms",
        "zh_name": "错误覆盖名称",
        "notes": "试图覆盖人工说明",
    }
    res_block = apply_field_catalog_patch(
        staged,
        source_type="l1_srs",
        field_name="srsPeriod",
        actor="CODE_AGENT",
        patch=conflict_patch,
    )
    assert res_block["ok"] is False
    assert l1_yaml.read_text(encoding="utf-8") == snapshot_after_human

    conflicts = res_block.get("conflict_report") or []
    conflict_attrs = {c["attribute"] for c in conflicts}
    assert conflict_attrs == {
        "status",
        "physical_role",
        "data_level",
        "dtype",
        "scale",
        "offset",
        "unit",
        "zh_name",
        "notes",
    }
    for c in conflicts:
        assert c["field"] == "srsPeriod"
        assert "existing_value" in c and "proposed_value" in c
        assert c["reason"]

    # 3) CODE_AGENT attempts to overwrite HUMAN sentinel 65535 -> HARD BLOCKED + logged in conflict_report
    res_sent_block = apply_field_catalog_patch(
        staged,
        source_type="l1_srs",
        field_name="srsPeriod",
        actor="CODE_AGENT",
        patch={
            "sentinels": [
                {
                    "value": 65535,
                    "kind": "UNMEASURABLE",
                    "meaning": "试图篡改人工哨兵",
                    "code_ref": "srs_cfg.c:L10",
                }
            ]
        },
    )
    assert res_sent_block["ok"] is False
    assert "HUMAN" in res_sent_block.get("error", "")
    assert any(c["attribute"] == "sentinels" for c in res_sent_block.get("conflict_report", []))
    assert l1_yaml.read_text(encoding="utf-8") == snapshot_after_human

    # 4) CODE_AGENT sends mixed patch: conflicting core fields + empty code_ref enrichment + non-conflicting sentinel
    res_enrich = apply_field_catalog_patch(
        staged,
        source_type="l1_srs",
        field_name="srsPeriod",
        actor="CODE_AGENT",
        patch={
            "status": "CODE_VERIFIED",
            "physical_role": "TIME_COORD",
            "scale": 0.25,
            "code_ref": "l1_srs_cfg.c:L218",
            "sentinels": [
                {
                    "value": 65534,
                    "kind": "NOT_APPLICABLE",
                    "meaning": "非周期场景占位",
                    "code_ref": "l1_srs_cfg.c:L220",
                }
            ],
        },
    )
    assert res_enrich["ok"] is True, res_enrich
    assert res_enrich["partially_applied"] is True
    assert set(res_enrich["applied_attributes"]) == {"code_ref", "sentinels"}
    assert {c["attribute"] for c in res_enrich["conflict_report"]} == {"status", "physical_role", "scale"}

    # Verify zero-tampering of VERIFIED attributes + enrichment persisted + validator 100% pass
    reloaded = yaml.safe_load(l1_yaml.read_text(encoding="utf-8"))["fields"]["srsPeriod"]
    assert reloaded["status"] == "VERIFIED"
    assert reloaded["physical_role"] == "FREQ_RESOURCE"
    assert reloaded["data_level"] == "ue"
    assert reloaded["dtype"] == "uint16"
    assert reloaded["scale"] is None
    assert reloaded["offset"] == 0
    assert reloaded["unit"] == "slot"
    assert reloaded["zh_name"] == "SRS 轮发周期"
    assert reloaded["notes"] == "专家人工确认：SRS 轮发周期配置值，切勿标为 TIME_COORD。"
    assert reloaded["code_ref"] == "l1_srs_cfg.c:L218"
    sent_by_val = {s["value"]: s for s in reloaded["sentinels"]}
    assert sent_by_val[65535]["source"] == "HUMAN"
    assert sent_by_val[65534]["source"] == "CODE_AGENT"
    assert sent_by_val[65534]["verified"] is False
    assert validate_knowledge_assets(staged) == []

    # 5) Once code_ref is non-empty, CODE_AGENT cannot overwrite existing code_ref
    res_ref_block = apply_field_catalog_patch(
        staged,
        source_type="l1_srs",
        field_name="srsPeriod",
        actor="CODE_AGENT",
        patch={"code_ref": "other_file.c:L99"},
    )
    assert res_ref_block["ok"] is False
    assert any(c["attribute"] == "code_ref" for c in res_ref_block["conflict_report"])

    # 6) HUMAN retains full edit rights on VERIFIED entry (including unit, notes, and HUMAN sentinels)
    res_human_edit = apply_field_catalog_patch(
        staged,
        source_type="l1_srs",
        field_name="srsPeriod",
        actor="HUMAN",
        patch={
            "unit": "ms",
            "notes": "人工更新单位为 ms",
            "sentinels": [
                {
                    "value": 65535,
                    "kind": "INVALID_INIT",
                    "source": "HUMAN",
                    "meaning": "人工修订哨兵含义",
                }
            ],
        },
    )
    assert res_human_edit["ok"] is True, res_human_edit
    reloaded2 = yaml.safe_load(l1_yaml.read_text(encoding="utf-8"))["fields"]["srsPeriod"]
    assert reloaded2["unit"] == "ms"
    assert reloaded2["notes"] == "人工更新单位为 ms"
    assert any(s["value"] == 65535 and s["meaning"] == "人工修订哨兵含义" for s in reloaded2["sentinels"])
    assert validate_knowledge_assets(staged) == []


def test_gate_e_verified_array_families_write_lock(tmp_path: Path) -> None:
    """VERIFIED write-lock applies identically to `array_families` entries (both auto and explicit section)."""
    staged = _stage_assets(tmp_path)
    l1_yaml = staged / "field_catalog" / "l1_srs" / "v1.yaml"
    raw_cat = yaml.safe_load(l1_yaml.read_text(encoding="utf-8"))
    # Confirm cheReliaRho is a VERIFIED array_family in v1.yaml
    assert raw_cat["array_families"]["cheReliaRho"]["status"] == "VERIFIED"
    orig_entry = dict(raw_cat["array_families"]["cheReliaRho"])
    before_text = l1_yaml.read_text(encoding="utf-8")

    # 1) CODE_AGENT attempts to downgrade status & tamper scale/unit/physical_role/zh_name on VERIFIED array_family
    res_arr_block = apply_field_catalog_patch(
        staged,
        source_type="l1_srs",
        field_name="cheReliaRho",
        actor="CODE_AGENT",
        section="auto",
        patch={
            "status": "CODE_VERIFIED",
            "physical_role": "DIAGNOSTIC_ARRAY",
            "scale": 1.0,
            "unit": "dB",
            "zh_name": "篡改数组名",
            "dtype": "int32",
            "data_level": "record",
        },
    )
    assert res_arr_block["ok"] is False
    assert res_arr_block["section"] == "array_families"
    assert l1_yaml.read_text(encoding="utf-8") == before_text
    blocked = {c["attribute"] for c in res_arr_block["conflict_report"]}
    assert {"status", "scale", "unit", "zh_name"}.issubset(blocked)

    # 2) Non-destructive code_ref enrichment on VERIFIED array_family when existing code_ref is empty
    if not str(orig_entry.get("code_ref") or "").strip():
        res_arr_ref = apply_field_catalog_patch(
            staged,
            source_type="l1_srs",
            field_name="cheReliaRho",
            actor="CODE_AGENT",
            section="array_families",
            patch={"code_ref": "che_relia.c:L55", "scale": 999.0},
        )
        assert res_arr_ref["ok"] is True, res_arr_ref
        assert res_arr_ref["partially_applied"] is True
        assert any(c["attribute"] == "scale" for c in res_arr_ref["conflict_report"])
        after_entry = yaml.safe_load(l1_yaml.read_text(encoding="utf-8"))["array_families"]["cheReliaRho"]
        assert after_entry["status"] == "VERIFIED"
        assert after_entry["scale"] == orig_entry.get("scale")
        assert after_entry["code_ref"] == "che_relia.c:L55"
        assert validate_knowledge_assets(staged) == []


# ---------------------------------------------------------------------------
# 2. OPT-11a: `srs-agent catalog-gap-report --emit-yaml-skeleton`
# ---------------------------------------------------------------------------


def test_opt11a_catalog_gap_report_csv_parquet_yaml_skeleton_and_cli(tmp_path: Path) -> None:
    """Stream CSV & Parquet via DuckDB, exclude all-null & constant wrapper headers, rank active
    UNMAPPED_FIELD/uncatalogued columns, emit validator-compliant YAML skeleton with Appendix A.1 guidance."""
    v1_fields = yaml.safe_load((KNOWLEDGE_DIR / "field_catalog" / "l1_srs" / "v1.yaml").read_text(encoding="utf-8"))["fields"]
    unmapped_pool = [
        k for k, v in v1_fields.items() if (v or {}).get("status") == "UNMAPPED_FIELD" and "[" not in k
    ]
    unm_const_1, unm_const_2, unm_active_1, unm_active_2 = unmapped_pool[:4]

    csv_path = tmp_path / "NR_SRS_gap_sample.csv"
    # Columns mix: VERIFIED, active UNMAPPED_FIELD, uncatalogued active (customDeltaMetric),
    # all-null (allNullUnmapped), constant unmapped/wrapper headers
    header = [
        "uwDate",
        "uwTime",
        unm_const_1,
        unm_const_2,
        "constHeaderCol",
        "allNullUnmapped",
        "logicCellId",
        "usrRsrp",
        unm_active_1,
        unm_active_2,
        "customDeltaMetric",
    ]
    rows = [
        ["2026-03-25", "10:00:01", "1", "4096", "HDR_CONST", "", "101", "-85.0", "10", "20", "1.5"],
        ["2026-03-25", "10:00:02", "1", "4096", "HDR_CONST", "", "101", "-86.0", "12", "40", "2.5"],
        ["2026-03-25", "10:00:03", "1", "4096", "HDR_CONST", "", "101", "-87.0", "15", "80", "3.5"],
        ["2026-03-25", "10:00:04", "1", "4096", "HDR_CONST", "", "101", "-88.0", "18", "20", ""],
    ]
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

    report = generate_catalog_gap_report(
        [csv_path],
        assets_root=KNOWLEDGE_DIR,
        top_k=20,
        emit_yaml_skeleton=True,
    )
    assert report["source_type"] == "l1_srs"
    assert report["total_rows"] == 4
    assert report["verified_columns_count"] >= 4  # uwDate, uwTime, logicCellId, usrRsrp
    assert report["excluded_all_null_count"] >= 1  # allNullUnmapped
    assert report["excluded_constant_count"] >= 2  # unm_const_1, unm_const_2, constHeaderCol

    gaps_by_col = {g["column"]: g for g in report["active_gaps"]}
    # Excluded columns MUST NOT appear
    for excluded in ("allNullUnmapped", unm_const_2, "constHeaderCol", "usrRsrp", "logicCellId"):
        assert excluded not in gaps_by_col

    # Active unmapped & uncatalogued columns MUST appear with accurate stats & 3 samples
    assert unm_active_1 in gaps_by_col
    assert unm_active_2 in gaps_by_col
    assert "customDeltaMetric" in gaps_by_col

    g1 = gaps_by_col[unm_active_1]
    assert g1["catalog_status"] == "UNMAPPED_FIELD"
    assert g1["non_null_rate"] == 1.0
    assert g1["distinct_count"] == 4
    assert g1["min"] == 10 and g1["max"] == 18
    assert len(g1["sample_values"]) == 3

    g2 = gaps_by_col[unm_active_2]
    assert g2["non_null_rate"] == 1.0
    assert g2["distinct_count"] == 3
    assert g2["min"] == 20 and g2["max"] == 80
    assert len(g2["sample_values"]) == 3

    custom_g = gaps_by_col["customDeltaMetric"]
    assert custom_g["catalog_status"] == "UNCATALOGUED"
    assert custom_g["non_null_rate"] == 0.75
    assert custom_g["distinct_count"] == 3
    assert custom_g["inferred_dtype"] == "float32"

    # Ranking: non_null_rate=1.0 & distinct=4 (unm_active_1) before non_null_rate=1.0 & distinct=3 (unm_active_2) before 0.75 (customDeltaMetric)
    ranked_cols = [g["column"] for g in report["active_gaps"]]
    assert ranked_cols.index(unm_active_1) < ranked_cols.index(unm_active_2) < ranked_cols.index("customDeltaMetric")

    # Markdown report renders cleanly
    md_text = render_gap_report_markdown(report)
    assert f"`{unm_active_2}`" in md_text and f"`{unm_active_1}`" in md_text

    # YAML skeleton includes Appendix A.1 guidance and is 100% validator.py-compliant!
    skel_yaml = report["yaml_skeleton"]
    assert "FREQ_RESOURCE" in skel_yaml
    assert "TIME_COORD" in skel_yaml
    assert unm_active_2 in skel_yaml
    parsed_skel = yaml.safe_load(skel_yaml)
    assert parsed_skel["source_type"] == "l1_srs"
    assert unm_active_2 in parsed_skel["fields"]
    assert "customDeltaMetric" in parsed_skel["fields"]

    # Merge emitted YAML skeleton fields into staged knowledge_assets and run validator.py!
    staged = _stage_assets(tmp_path / "val_stage")
    v1_path = staged / "field_catalog" / "l1_srs" / "v1.yaml"
    v1_data = yaml.safe_load(v1_path.read_text(encoding="utf-8"))
    v1_data["fields"].update(parsed_skel["fields"])
    v1_path.write_text(yaml.safe_dump(v1_data, allow_unicode=True, sort_keys=False), encoding="utf-8")
    assert validate_knowledge_assets(staged) == []

    # Parquet streaming support
    pq_path = tmp_path / "NR_SRS_gap.parquet"
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t AS
            SELECT * FROM (VALUES
                (101, -85.0, 20, 'CONST', NULL::VARCHAR),
                (101, -86.0, 40, 'CONST', NULL::VARCHAR),
                (101, -87.0, 80, 'CONST', NULL::VARCHAR)
            ) v(logicCellId, usrRsrp, pqActiveUnmapped, pqConstCol, pqNullCol)
            """
        )
        con.execute(f"COPY t TO '{pq_path.as_posix()}' (FORMAT PARQUET);")
    finally:
        con.close()
    pq_rep = generate_catalog_gap_report([pq_path], assets_root=KNOWLEDGE_DIR, emit_yaml_skeleton=True)
    pq_cols = {g["column"] for g in pq_rep["active_gaps"]}
    assert pq_cols == {"pqActiveUnmapped"}

    # L2 537 auto-detection
    l2_csv = tmp_path / "Dest_T537_gap.csv"
    with l2_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["logicCellId", "crnti", "dlMcs", "schedRank", "bler", "l2MysteryFlag"])
        w.writerow([101, 5001, 20, 2, 0.05, 1])
        w.writerow([101, 5001, 22, 2, 0.04, 3])
        w.writerow([101, 5001, 18, 2, 0.08, 5])
    l2_rep = generate_catalog_gap_report([l2_csv], assets_root=KNOWLEDGE_DIR, emit_yaml_skeleton=False)
    assert l2_rep["source_type"] == "l2_537"
    assert [g["column"] for g in l2_rep["active_gaps"]] == ["l2MysteryFlag"]

    # CLI end-to-end test with --emit-yaml-skeleton --output-json --output-yaml --top-k
    out_json = tmp_path / "gap_out.json"
    out_yaml = tmp_path / "gap_out.yaml"
    cli_mod.main(
        [
            "catalog-gap-report",
            str(csv_path),
            "--emit-yaml-skeleton",
            "--output-json",
            str(out_json),
            "--output-yaml",
            str(out_yaml),
            "--top-k",
            "10",
        ]
    )
    assert out_json.exists() and out_yaml.exists()
    j_loaded = json.loads(out_json.read_text(encoding="utf-8"))
    assert j_loaded["source_type"] == "l1_srs"
    assert len(j_loaded["active_gaps"]) == 3
    y_loaded = yaml.safe_load(out_yaml.read_text(encoding="utf-8"))
    assert unm_active_2 in y_loaded["fields"]


# ---------------------------------------------------------------------------
# 3. OPT-12 & Gate E: Dual-Layer Confidence Isolation in scan_t0
# ---------------------------------------------------------------------------


def test_opt12_gate_e_dual_layer_comutation_isolation_and_coord_hygiene(tmp_path: Path) -> None:
    """scan_t0_switches_and_comutations splits verified_comutations vs unmapped_raw_leads cleanly,
    attaches non-speculation contract notice, and blocks all system coordinates from leaking."""
    v1_fields = yaml.safe_load((KNOWLEDGE_DIR / "field_catalog" / "l1_srs" / "v1.yaml").read_text(encoding="utf-8"))["fields"]
    unmapped_col = next(
        k
        for k, v in v1_fields.items()
        if (v or {}).get("status") == "UNMAPPED_FIELD"
        and "[" not in k
        and not any(tok in k.lower() for tok in ("cnt", "time", "id", "len", "tag", "num", "idx"))
    )

    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "symIdx",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "usrRsrp",
        "preSinr",
        "srsUeNiDb",
        "instBfSinrGain[0]",
        unmapped_col,        # UNMAPPED_FIELD in l1_srs/v1.yaml
        "xyzAbcUnmapped",    # completely uncatalogued raw column
    ]
    rows: list[list[Any]] = []
    # 60 samples: 30 before t0 (10:00:00..10:00:29), 30 after t0 (10:00:30..10:00:59)
    for i in range(60):
        sec = i
        hms = f"10:00:{sec:02d}"
        sfn = 100 + i
        is_after = i >= 30
        rsrp = -105.0 if is_after else -82.0
        sinr = 2.0 if is_after else 20.0
        ni = -112.0  # stable NI
        bf = 1.5 if is_after else 9.0
        # Non-monotonic step jumps on unmapped columns (values alternate slightly so not monotonic clock)
        unm_v = (500 + (i % 3)) if is_after else (10 + (i % 3))
        xyz_v = (880 + (i % 4)) if is_after else (120 + (i % 4))
        rows.append(
            [
                "2026-03-25",
                hms,
                sfn,
                0,
                0,
                12,
                101,
                1,
                50001,
                0,
                rsrp,
                sinr,
                ni,
                bf,
                unm_v,
                xyz_v,
            ]
        )

    rt, ds_id = _ingest_l1_csv(tmp_path, "opt12_dual_layer", header, rows)
    anc_art = run_stat_tool(
        rt,
        op="anchor_anomaly_window",
        dataset_ids=[ds_id],
        params={"view": "v_l1_srs_valid", "metric_col": "usrRsrp"},
    )
    anchor_dict = anc_art.summary_dict["anchor"]
    assert anchor_dict["changepoint_ts_ms"] is not None

    scan_art = run_stat_tool(
        rt,
        op="scan_t0_switches_and_comutations",
        dataset_ids=[ds_id],
        params={"anchor": anchor_dict, "top_k": 20},
    )
    sd = scan_art.summary_dict

    # 1) Both disjoint top-level lists exist + legacy top_comutations preserved
    assert "verified_comutations" in sd
    assert "unmapped_raw_leads" in sd
    assert "top_comutations" in sd

    v_list = sd["verified_comutations"]
    u_list = sd["unmapped_raw_leads"]
    v_cols = {x["column"] for x in v_list}
    u_cols = {x["column"] for x in u_list}

    # Strictly disjoint
    assert v_cols.isdisjoint(u_cols)
    assert {"usrRsrp", "preSinr", "instBfSinrGain[0]"}.issubset(v_cols)
    assert {unmapped_col, "xyzAbcUnmapped"}.issubset(u_cols)
    assert not ({unmapped_col, "xyzAbcUnmapped"} & v_cols)

    # Verified entries carry rich semantic fields
    for item in v_list:
        assert item["status"] in {"VERIFIED", "CODE_VERIFIED"}
        assert item["zh_name"]
        assert "causal_role" in item and "physical_role" in item and "notes" in item

    # Unmapped entries carry ONLY raw column, before->after, delta, effect_size, and exact contract notice
    allowed_unmapped_keys = {"column", "val_before", "val_after", "before_to_after", "delta", "effect_size", "notice"}
    for item in u_list:
        assert set(item.keys()) == allowed_unmapped_keys
        assert "->" in item["before_to_after"]
        assert item["notice"] == UNMAPPED_NOTICE
        for forbidden_k in ("zh_name", "notes", "causal_role", "physical_role", "better_direction"):
            assert forbidden_k not in item

    # Highlights & limitations explicitly segregate unmapped_raw_leads and carry contract notice
    assert "verified_comutations" in scan_art.brief_highlights
    assert "unmapped_raw_leads" in scan_art.brief_highlights
    assert UNMAPPED_NOTICE in scan_art.brief_highlights
    assert any(UNMAPPED_NOTICE in lim for lim in scan_art.limitations)

    # System coordinate columns NEVER leak into scan results, highlights, or claims
    forbidden_coords = {"radio_slot", "record_id", "ts_epoch_ms", "sounding_round_id", "frmNum", "file_row_id"}
    all_result_cols = (
        v_cols
        | u_cols
        | {x["column"] for x in sd["top_comutations"]}
        | {x["column"] for x in sd["static_switches_audit"]}
        | {x["column"] for x in sd["passive_flags_audit"]}
    )
    assert not (all_result_cols & forbidden_coords)
    for fc in forbidden_coords:
        assert fc not in scan_art.brief_highlights
        assert not any(fc in k for k in scan_art.claimable_metrics)


# ---------------------------------------------------------------------------
# 4. OPT-01: Operator Source Hygiene & SQL AST Scope Self-Description
# ---------------------------------------------------------------------------


def test_opt01_operator_source_hygiene_and_sql_scope_self_description(tmp_path: Path) -> None:
    """Verify catalog.is_non_physical_field() + coordinate exclusion in co_moving_causal_scan &
    decision_stump_scan, and AST-extracted sql_scope metadata in run_safe_sql_tool."""
    # 4a) catalog.is_non_physical_field() catches all system coordinates + catalog IDENTITY/TIME_COORD
    cat = KnowledgeCatalog(KNOWLEDGE_DIR)
    for sys_coord in ("radio_slot", "record_id", "ts_epoch_ms", "sounding_round_id", "frmNum", "uwTtiCnt1"):
        assert cat.is_non_physical_field(sys_coord, "l1_srs") is True
    for phys_col in ("usrRsrp", "preSinr", "srsUeNiDb", "taValue"):
        assert cat.is_non_physical_field(phys_col, "l1_srs") is False

    # Build L1 dataset where coordinates correlate strongly with usrRsrp & target condition
    header = [
        "uwDate",
        "uwTime",
        "frmNum",
        "subFrmNum",
        "slotId",
        "symIdx",
        "logicCellId",
        "l2PhyCellInst",
        "crnti",
        "resourceId",
        "usrRsrp",
        "preSinr",
        "taValue",
        "freqUserRbNum",
    ]
    rows: list[list[Any]] = []
    for i in range(80):
        # Monotonic degradation so radio_slot / record_id / ts_epoch_ms / frmNum correlate 1.0 with usrRsrp!
        is_bad = i >= 40
        crnti = 50001 if i < 50 else (50002 if i < 70 else 50003)
        rsrp = -110.0 - 0.1 * i if is_bad else -80.0 - 0.1 * i
        sinr = 1.0 if is_bad else 20.0
        ta = 120 + i if is_bad else 10 + i
        rb = 16 if is_bad else 64
        rows.append(
            [
                "2026-03-25",
                f"10:01:{i % 60:02d}",
                200 + i,
                0,
                0,
                12,
                101,
                1,
                crnti,
                0,
                rsrp,
                sinr,
                ta,
                rb,
            ]
        )

    rt, ds_id = _ingest_l1_csv(tmp_path, "opt01_hygiene", header, rows)
    forbidden_coords = {"radio_slot", "record_id", "ts_epoch_ms", "sounding_round_id", "frmNum", "file_row_id"}

    # 4b) co_moving_causal_scan with explicit coordinate injection -> 0 coordinate leaks
    cm_art = run_stat_tool(
        rt,
        op="co_moving_causal_scan",
        dataset_ids=[ds_id],
        params={
            "target_col": "usrRsrp",
            "candidate_cols": [
                "radio_slot",
                "record_id",
                "ts_epoch_ms",
                "sounding_round_id",
                "frmNum",
                "taValue",
                "preSinr",
            ],
            "top_k": 5,
        },
    )
    cm_cols = {item["column"] for item in cm_art.summary_dict["co_moving_metrics"]}
    assert not (cm_cols & forbidden_coords)
    assert {"taValue", "preSinr"}.issubset(cm_cols)
    for fc in forbidden_coords:
        assert fc not in cm_art.brief_highlights
        assert not any(fc in c.label for c in cm_art.claimable_metrics.values())

    # 4c) decision_stump_scan with explicit coordinate injection (including catalog non-physical frmNum) -> 0 leaks
    stump_art = run_stat_tool(
        rt,
        op="decision_stump_scan",
        dataset_ids=[ds_id],
        params={
            "target_condition_sql": "preSinr < 5",
            "candidate_features": [
                "radio_slot",
                "record_id",
                "ts_epoch_ms",
                "sounding_round_id",
                "frmNum",
                "freqUserRbNum",
                "taValue",
            ],
            "top_k": 5,
        },
    )
    stump_sd = stump_art.summary_dict
    assert stump_sd["excluded_coordinate_count"] >= 4
    rule_feats = {f for r in stump_sd["top_rules"] for f in r.get("features", [])}
    assert not (rule_feats & forbidden_coords)
    assert rule_feats & {"freqUserRbNum", "taValue"}
    for fc in forbidden_coords:
        assert fc not in stump_art.brief_highlights
        assert not any(fc in c.label for c in stump_art.claimable_metrics.values())

    # 4d) SQL AST scope self-description in run_safe_sql_tool (WHERE + HAVING + LIMIT)
    filtered_sql = (
        "SELECT crnti, COUNT(*) AS cnt, ROUND(AVG(preSinr), 2) AS avg_sinr "
        "FROM v_l1_srs_valid "
        "WHERE freqUserRbNum <= 64 "
        "GROUP BY crnti "
        "HAVING COUNT(*) >= 15 "
        "ORDER BY avg_sinr ASC "
        "LIMIT 2"
    )
    sql_art = run_safe_sql_tool(rt, dataset_ids=[ds_id], sql=filtered_sql, purpose="top2_filtered_users")
    sql_scope = sql_art.summary_dict.get("sql_scope")
    assert isinstance(sql_scope, dict)
    assert sql_scope["has_where"] is True
    assert "freqUserRbNum <= 64" in str(sql_scope["where_expr"])
    assert sql_scope["has_having"] is True
    assert "COUNT(*) >= 15" in str(sql_scope["having_expr"])
    assert sql_scope["limit_n"] == 2
    assert "WHERE(" in sql_scope["scope_tag"]
    assert "HAVING(" in sql_scope["scope_tag"]
    assert "LIMIT(2)" in sql_scope["scope_tag"]

    # ClaimableMetric provenance/label self-describes scope without post-hoc synthesizer regex hacks
    assert sql_art.claimable_metrics
    for cm in sql_art.claimable_metrics.values():
        assert "HAVING(" in cm.label and "LIMIT(2)" in cm.label
        assert "HAVING COUNT(*) >= 15" in str(cm.sql_or_op_digest or "")
    assert "作用域:" in sql_art.brief_highlights

    # 4e) Unfiltered SQL -> has_where=False, has_having=False, limit_n=None
    unfiltered_scope = extract_sql_scope_from_ast("SELECT COUNT(*) AS cnt FROM v_l1_srs_valid")
    assert unfiltered_scope["has_where"] is False
    assert unfiltered_scope["where_expr"] is None
    assert unfiltered_scope["has_having"] is False
    assert unfiltered_scope["having_expr"] is None
    assert unfiltered_scope["limit_n"] is None
    assert unfiltered_scope["scope_tag"] == ""

    # 4f) CTE + outer HAVING + LIMIT -> AST extracts all clauses cleanly
    cte_sql = (
        "WITH sub AS ("
        "  SELECT crnti, preSinr, taValue FROM v_l1_srs_valid WHERE taValue > 50"
        ") "
        "SELECT crnti, COUNT(*) AS cnt, AVG(preSinr) AS avg_sinr "
        "FROM sub GROUP BY crnti HAVING COUNT(*) >= 5 LIMIT 3"
    )
    cte_scope = extract_sql_scope_from_ast(cte_sql)
    assert cte_scope["has_where"] is True and "taValue > 50" in str(cte_scope["where_expr"])
    assert cte_scope["has_having"] is True and "COUNT(*) >= 5" in str(cte_scope["having_expr"])
    assert cte_scope["limit_n"] == 3


# ---------------------------------------------------------------------------
# 5. Gate E (OPT-17): 17-Role VALIDITY_STATE + 1T4R bfgain Recalc Row + DTX Gate
# ---------------------------------------------------------------------------


def test_gate_e_opt17_recalc_row_anchoring_and_validity_state_dtx_gating(tmp_path: Path) -> None:
    """Gate E OPT-17 acceptance:
    - 17-role taxonomy (including VALIDITY_STATE) passes validate_knowledge_assets;
    - 1T4R v_l1_ue_sounding_round anchors UE filtered preSinr/SPF flag on instBfSinrGain[0] IS NOT NULL row (zero lag);
    - resourceDtxStatus=1 (-122 dBm measured low value) is pre-gated out of non-DTX spread & counted in dtx_resource_cnt.
    """
    import pytest
    from srs_agent.data.duckdb_session import open_session_duckdb

    assert validate_knowledge_assets(KNOWLEDGE_DIR) == []

    header = [
        "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "symIdx",
        "logicCellId", "crnti", "resourceId", "bwpId", "freqUserRbNum",
        "usrRsrp", "srsUeNiDb", "preSinr", "instBfSinrGain[0]", "codeUsrSpfFlag", "resourceDtxStatus",
    ]
    rows = [
        ["2026-12-22", "10:00:00.000", 10, 0, 7, 12, 12, 101, 60001, 0, 0, 64, -84.0, -112.0, 6.0, "", 0, 0],
        ["2026-12-22", "10:00:00.100", 10, 1, 7, 12, 12, 101, 60001, 1, 0, 64, -84.0, -112.0, 6.0, "", 0, 0],
        ["2026-12-22", "10:00:00.200", 10, 2, 7, 12, 12, 101, 60001, 2, 0, 64, -84.0, -112.0, 6.0, "", 0, 0],
        ["2026-12-22", "10:00:00.300", 10, 3, 7, 12, 12, 101, 60001, 3, 0, 64, -122.0, -112.0, 15.5, 7.2, 1, 1],
    ]
    rt, ds_id = _ingest_l1_csv(tmp_path, "gate_e_opt17", header, rows)
    with open_session_duckdb(rt.db, dataset_ids=[ds_id], catalog=rt.catalog) as (con, _meta):
        row = con.execute(
            "SELECT usrRsrp_round_dbm, usrRsrp_res_spread_db, dtx_resource_cnt, preSinr_round_p50, codeUsrSpfFlag, recalc_row_present "
            "FROM v_l1_ue_sounding_round"
        ).fetchone()
    assert row is not None
    assert row[0] == pytest.approx(-84.0, abs=0.1)
    assert row[1] == pytest.approx(0.0, abs=0.1)
    assert row[2] == 1
    assert row[3] == pytest.approx(15.5, abs=1e-4)
    assert row[4] == 1
    assert row[5] == 1

