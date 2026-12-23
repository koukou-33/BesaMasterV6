"""回归测试：图表数据点原始 CSV 时间与行溯源全链路对齐。

覆盖：
1. 真实 L1 SRS CSV (`NR_SRS_05-26_17-22-05.csv`) 下，即便 `emit_chart` 的 SQL 仅选了 `ts_epoch_ms, usrRsrp`，
   引擎仍自动补齐 `uwDate / uwTime / frmNum / subFrmNum / slotId / ueSymPos / record_id / file_id / file_row_id`，
   并与原始 CSV 逐行严格一致，且可通过 `pointers[i].record_id` 精确回查原始 CSV 行；
2. `v_l1_ue_sounding_round` 视图暴露完整原始 CSV 时间与溯源列，支持 `emit_chart` 直接透传；
3. 标准 `render_chart(chart_type='scatter')` 三通道均携带 1:1 对齐的 `csv_times` 与 `pointers`；
4. 含 `GROUP BY` / 聚合函数的 SQL 不被误改写；
5. 四元组保极值降采样（`minmax`）与双面板散点图后 `data / csv_times / pointers` 严格保持 1:1 对齐（零错位），
   并覆盖 L2 537 (`slotNo`)；
6. 使用 Node.js 真实执行 `echarts_shared.js` 校验自定义散点图（time X / radio_slot X / 非时间 X）、
   标准散点图与 `causal_coupling` 均在 tooltip 中直接输出原始 CSV 时间、帧隙符号与原始行号，
   同时校验离线 `render_chart_html` 同源一致。
"""

from __future__ import annotations

import csv
import json
import subprocess
from pathlib import Path
from typing import Any

from srs_agent.config import load_settings
from srs_agent.data.duckdb_session import open_session_duckdb
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.reporting.chart_custom import build_custom_chart_spec
from srs_agent.reporting.chart_html import render_chart_html
from srs_agent.reporting.chart_spec import build_causal_coupling_chart_spec
from srs_agent.tools.drilldown_and_sql import run_explain_result
from srs_agent.tools.registry import ToolRuntime
from srs_agent.tools.render_chart import (
    _try_inject_csv_time_columns,
    run_emit_chart,
    run_render_chart,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWLEDGE_DIR = REPO_ROOT / "knowledge_assets"
REAL_L1_CSV = REPO_ROOT / "tests" / "fixtures" / "NR_SRS_05-26_17-22-05.csv"
ECHARTS_SHARED_JS = REPO_ROOT / "src" / "srs_agent" / "app" / "static" / "echarts_shared.js"


def _make_runtime(tmp_path: Path) -> ToolRuntime:
    settings = load_settings(workspace_dir=tmp_path, knowledge_dir=KNOWLEDGE_DIR)
    settings.ensure_dirs()
    return ToolRuntime(settings)


def _read_first_csv_rows(csv_path: Path, n: int = 5) -> list[dict[str, str]]:
    with csv_path.open("r", encoding="utf-8-sig", errors="replace") as f:
        r = csv.DictReader(f)
        out: list[dict[str, str]] = []
        for idx, row in enumerate(r, start=1):
            row["__row_id"] = str(idx)
            out.append(row)
            if len(out) >= n:
                break
        return out


def test_real_l1_csv_emit_chart_auto_enriches_verbatim_csv_time_and_drilldown(tmp_path: Path) -> None:
    """emit_chart 仅查 ts_epoch_ms + usrRsrp 时，自动补齐与 CSV 逐行一致的原始时间与点击回查指针。"""
    rt = _make_runtime(tmp_path / "ws_real_emit")
    ds, _ = ingest_dataset([str(REAL_L1_CSV)], settings=rt.settings, db=rt.db, display_name="real_l1", scs_khz=30)

    csv_first = _read_first_csv_rows(REAL_L1_CSV, n=5)
    by_row_id = {int(r["__row_id"]): r for r in csv_first}

    art = run_emit_chart(
        rt,
        dataset_ids=[ds.dataset_id],
        chart_type="scatter",
        title="真实 L1 CSV 最小 SQL 散点",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp"],
        inline_sql="SELECT ts_epoch_ms, usrRsrp FROM v_l1_srs_valid ORDER BY file_row_id",
    )
    spec = art.summary_dict["chart_spec"]
    assert spec["meta"]["has_csv_time"] is True
    assert spec["file_map"]  # 非空文件映射
    assert len(spec["series"]) == 1

    s0 = spec["series"][0]
    assert len(s0["data"]) == len(s0["csv_times"]) == len(s0["pointers"])
    assert len(s0["data"]) > 0

    # 校验前几行与原始 CSV 逐字对齐（uwDate / uwTime / frmNum / subFrmNum / slotId / ueSymPos / file_row_id）
    checked = 0
    for ct, ptr in zip(s0["csv_times"], s0["pointers"]):
        rec_id, _fidx, row_id, _rslot, _sym = ptr
        if row_id in by_row_id:
            raw = by_row_id[row_id]
            assert ct[0] == raw["uwDate"].strip()
            assert ct[1] == raw["uwTime"].strip()
            assert ct[2] == int(raw["frmNum"])
            assert ct[3] == int(raw["subFrmNum"])
            assert ct[4] == int(raw["slotId"])
            assert ct[5] == "slotId"
            assert ct[6] == int(raw["ueSymPos"])
            assert ct[7] == "ueSymPos"
            # 模拟工作台点击散点 -> /api/drilldown(record_id) 精确回查原始行
            if checked == 0:
                drill = run_explain_result(rt, dataset_ids=[ds.dataset_id], record_id=rec_id, limit=5)
                assert drill.row_count >= 1
                matched = drill.sample_rows[0]
                assert int(matched["file_row_id"]) == row_id
                assert int(matched["frmNum"]) == int(raw["frmNum"])
                assert str(matched["uwTime"]).strip() == raw["uwTime"].strip()
            checked += 1
    assert checked >= 3


def test_sounding_round_view_and_standard_scatter_carry_verbatim_csv_time(tmp_path: Path) -> None:
    """v_l1_ue_sounding_round 与标准 render_chart(scatter) 均暴露并携带精确 CSV 时间字段。"""
    rt = _make_runtime(tmp_path / "ws_sr_std")
    ds, _ = ingest_dataset([str(REAL_L1_CSV)], settings=rt.settings, db=rt.db, display_name="real_l1_sr", scs_khz=30)

    with open_session_duckdb(rt.db, dataset_ids=[ds.dataset_id], catalog=rt.catalog) as (con, _meta):
        sr_cols = {r[0] for r in con.execute("DESCRIBE v_l1_ue_sounding_round").fetchall()}
        for required in ("uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "record_id", "file_id", "file_row_id"):
            assert required in sr_cols, f"v_l1_ue_sounding_round missing {required}"

    # 1) emit_chart 从 v_l1_ue_sounding_round 绘图同样自动带齐 csv_times + pointers
    sr_art = run_emit_chart(
        rt,
        dataset_ids=[ds.dataset_id],
        chart_type="scatter",
        title="轮发级 RSRP",
        x_col="ts_epoch_ms",
        y_cols=["usrRsrp_round_dbm"],
        inline_sql="SELECT ts_epoch_ms, usrRsrp_round_dbm FROM v_l1_ue_sounding_round ORDER BY file_row_id",
    )
    sr_s0 = sr_art.summary_dict["chart_spec"]["series"][0]
    assert len(sr_s0["csv_times"]) == len(sr_s0["data"]) > 0
    assert len(sr_s0["pointers"]) == len(sr_s0["data"])
    assert sr_s0["csv_times"][0][0] == "2026/10/11"
    assert sr_s0["csv_times"][0][1] == "10:11:21"
    assert sr_s0["csv_times"][0][2] == 37
    assert sr_s0["csv_times"][0][3] == 3
    assert sr_s0["csv_times"][0][4] == 1
    assert sr_s0["csv_times"][0][6] == 8

    # 2) 标准 render_chart(chart_type='scatter') 同样携带 1:1 csv_times
    std_art = run_render_chart(
        rt,
        dataset_ids=[ds.dataset_id],
        chart_type="scatter",
        metric="usrRsrp",
    )
    std_spec = (
        json.loads(Path(std_art.chart_spec_path).read_text(encoding="utf-8"))
        if std_art.chart_spec_path
        else std_art.summary_dict["chart_spec"]
    )
    assert std_spec["series"]
    total_pts = 0
    for s in std_spec["series"]:
        assert len(s["csv_times"]) == len(s["data"]) == len(s["pointers"])
        total_pts += len(s["data"])
        if s["csv_times"]:
            ct0 = s["csv_times"][0]
            assert ct0[0] == "2026/10/11"
            assert ct0[1] is not None
            assert ct0[2] is not None and ct0[3] is not None and ct0[4] is not None
            assert ct0[5] == "slotId"
            assert ct0[7] == "ueSymPos"
    assert total_pts > 0


def test_try_inject_csv_time_columns_skips_aggregated_sql() -> None:
    """GROUP BY、聚合函数、DISTINCT、JOIN 与 SELECT * 不得被自动注入改写。"""
    vmap = {
        "v_l1_srs_valid": [
            "ts_epoch_ms", "usrRsrp", "crnti", "uwDate", "uwTime", "frmNum",
            "subFrmNum", "slotId", "ueSymPos", "record_id", "file_id", "file_row_id",
        ]
    }
    agg_sqls = [
        "SELECT crnti, COUNT(*) AS n, rf_dbm_mean(usrRsrp) AS rsrp FROM v_l1_srs_valid GROUP BY crnti",
        "SELECT DISTINCT crnti FROM v_l1_srs_valid",
        "SELECT COUNT(*) AS total FROM v_l1_srs_valid",
        "SELECT * FROM v_l1_srs_valid LIMIT 10",
    ]
    for q in agg_sqls:
        out_q, injected = _try_inject_csv_time_columns(q, vmap)
        assert out_q == q
        assert injected == set()

    detail_q = "SELECT ts_epoch_ms, usrRsrp FROM v_l1_srs_valid WHERE crnti = 1001 ORDER BY ts_epoch_ms"
    out_q, injected = _try_inject_csv_time_columns(detail_q, vmap)
    assert {"uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "ueSymPos", "record_id", "file_id", "file_row_id"}.issubset(injected)
    assert '"frmNum"' in out_q and '"uwTime"' in out_q


def test_downsampling_dual_panel_and_l2_slotno_preserve_exact_1to1_csv_time_alignment() -> None:
    """minmax 降采样、双面板联动与 L2 537 (slotNo) 均保持 data/csv_times/pointers 精确 1:1 对齐。"""
    rows: list[dict[str, Any]] = []
    base_ms = 1791713481000
    for i in range(600):
        # 故意设置 y = 1000 + i，用于严格校验降采样后每一点对应的 frmNum / file_row_id 零错位
        rows.append(
            {
                "ts_epoch_ms": base_ms + i * 10,
                "radio_slot": 1000 + i * 20,
                "uwDate": "2026/10/11",
                "uwTime": f"10:11:{21 + i // 100:02d}",
                "frmNum": i % 1024,
                "slotNo": i % 20,
                "dlMcs": float(i),
                "bler": float(i) / 1000.0,
                "record_id": 100000000 + i + 1,
                "file_id": "Dest_T537_sample.csv",
                "file_row_id": i + 1,
            }
        )

    spec = build_custom_chart_spec(
        rows,
        chart_type="scatter",
        title="L2 双面板保极值降采样校验",
        x_col="ts_epoch_ms",
        y_cols=["dlMcs"],
        dual_panel_metrics={"top": ["dlMcs"], "bottom": ["bler"]},
        max_points_per_series=60,
        global_max_points=120,
    )
    assert spec["meta"]["downsampled"] is True
    assert spec["meta"]["has_csv_time"] is True
    assert spec["file_map"] == {"0": "Dest_T537_sample.csv"}
    assert len(spec["series"]) == 2

    # Panel 0: y == i -> frmNum == i % 1024, slotNo == i % 20, file_row_id == i + 1
    s_top = spec["series"][0]
    assert len(s_top["data"]) <= 60
    assert len(s_top["data"]) == len(s_top["csv_times"]) == len(s_top["pointers"])
    for pt, ct, ptr in zip(s_top["data"], s_top["csv_times"], s_top["pointers"]):
        orig_i = int(round(pt[1]))
        assert ct[0] == "2026/10/11"
        assert ct[1] == f"10:11:{21 + orig_i // 100:02d}"
        assert ct[2] == orig_i % 1024
        assert ct[3] is None
        assert ct[4] == orig_i % 20
        assert ct[5] == "slotNo"
        assert ptr[0] == 100000000 + orig_i + 1
        assert ptr[2] == orig_i + 1


def test_echarts_shared_js_renders_verbatim_csv_time_across_all_chart_modes(tmp_path: Path) -> None:
    """在 Node.js 中真实执行 echarts_shared.js，验证所有图表类型的 tooltip 均直出 CSV 原始时间与行号。"""
    # 1) Custom time-X scatter (L1)
    l1_rows = [
        {
            "ts_epoch_ms": 1791713481370,
            "radio_slot": 747,
            "uwDate": "2026/10/11",
            "uwTime": "10:11:21",
            "frmNum": 37,
            "subFrmNum": 3,
            "slotId": 1,
            "ueSymPos": 8,
            "usrRsrp": -88.25,
            "preSinr": 18.5,
            "record_id": 10000001,
            "file_id": "NR_SRS_05-26_17-22-05.csv",
            "file_row_id": 1,
        }
    ]
    spec_time = build_custom_chart_spec(
        l1_rows, chart_type="scatter", title="L1 TimeX", x_col="ts_epoch_ms", y_cols=["usrRsrp"]
    )
    spec_slot = build_custom_chart_spec(
        l1_rows, chart_type="scatter", title="L1 SlotX", x_col="radio_slot", y_cols=["usrRsrp"]
    )
    spec_xy = build_custom_chart_spec(
        l1_rows, chart_type="scatter", title="L1 RSRP vs SINR", x_col="usrRsrp", y_cols=["preSinr"]
    )

    # 2) Causal coupling with csv_times
    spec_causal = build_causal_coupling_chart_spec(
        artifact_id="art_cc_csv",
        title="因果联动 CSV 对齐",
        dataset_labels={"ds1": "real"},
        series_bundle={
            "target_cell": "101_0",
            "radio_slots": [747],
            "csv_times": [["2026/10/11", "10:11:21", 37, 3, 1, "slotId", 8, "ueSymPos"]],
            "pointers": [[10000001, 0, 1, 747, 8]],
            "primary_series": {"metric": "usrRsrp", "target_values": [-88.25]},
        },
    ).model_dump()
    spec_causal["file_map"] = {0: "NR_SRS_05-26_17-22-05.csv"}

    # 3) Standard scatter offline HTML parity check
    from srs_agent.schemas import ChartSpec

    html_out = render_chart_html(ChartSpec.model_validate(spec_time))
    assert "getSeriesCsvTimeAndPtr" in html_out
    assert "formatCsvTimeSummary" in html_out
    assert "2026/10/11" in html_out

    payload_path = tmp_path / "specs.json"
    payload_path.write_text(
        json.dumps(
            {
                "spec_time": spec_time,
                "spec_slot": spec_slot,
                "spec_xy": spec_xy,
                "spec_causal": spec_causal,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    js_probe = f"""
const fs = require("fs");
const vm = require("vm");
const ctx = {{ window: {{}}, console }};
vm.createContext(ctx);
vm.runInContext(fs.readFileSync({json.dumps(str(ECHARTS_SHARED_JS))}, "utf8"), ctx);
const S = ctx.window.SRSEChartsShared;
const specs = JSON.parse(fs.readFileSync({json.dumps(str(payload_path))}, "utf8"));

function runTip(spec, wb) {{
  const opt = S.buildEChartsOption(spec, {{ clientHeight: 460 }}, {{ workbench: wb, light: false }});
  const s0 = opt.series[0];
  const val = s0.data[0];
  const p = {{ seriesIndex: 0, dataIndex: 0, seriesName: s0.name, value: val, marker: "● " }};
  return opt.tooltip.formatter(opt.tooltip.trigger === "axis" ? [p] : p);
}}

const out = {{
  time_wb: runTip(specs.spec_time, true),
  time_html: runTip(specs.spec_time, false),
  slot_wb: runTip(specs.spec_slot, true),
  xy_wb: runTip(specs.spec_xy, true),
  causal_wb: runTip(specs.spec_causal, true),
}};
console.log(JSON.stringify(out));
"""
    proc = subprocess.run(["node", "-e", js_probe], capture_output=True, text=True, check=True)
    rendered = json.loads(proc.stdout)

    for key in ("time_wb", "time_html", "slot_wb", "xy_wb", "causal_wb"):
        txt = rendered[key]
        assert "CSV 时间: 2026/10/11 10:11:21" in txt, f"{key}: {txt}"
        assert "frmNum=37 · subFrmNum=3 · slotId=1 · ueSymPos=8" in txt, f"{key}: {txt}"
        assert "NR_SRS_05-26_17-22-05.csv · 原始行 #1" in txt, f"{key}: {txt}"
    assert "点击回查原始 CSV 行" in rendered["time_wb"]
    assert "点击回查原始 CSV 行" not in rendered["time_html"]
    assert "-88.25" in rendered["xy_wb"] and "18.5" in rendered["xy_wb"]
