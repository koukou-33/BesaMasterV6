"""5G NR SRS Agent 命令行入口（ingest / stats / chart / explain / diagnose / serve / validate / eval）。"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Iterable

from ..agent.graph import SRSOrchestrator
from ..config import load_settings
from ..data.etl_l2_537 import attach_l2_537_to_dataset
from ..data.etl_srs import ingest_dataset
from ..knowledge.gap_report import (
    generate_catalog_gap_report,
    render_gap_report_markdown,
    render_yaml_skeleton,
)
from ..knowledge.validator import validate_knowledge_assets
from ..schemas import ChartType, ComputeStatsOp, DrillLevel, SessionDatasetMount, safe_json_dumps
from ..tools.compute_stats import run_compute_stats
from ..tools.drilldown_and_sql import run_explain_result
from ..tools.joint_analysis import run_joint_ambr_analysis
from ..tools.registry import ToolRuntime
from ..tools.render_chart import run_render_chart
from .turn_runner import _call_with_supported_kwargs


def _norm_upper(val: str) -> str:
    return str(val or "").strip().upper()


def _norm_lower(val: str) -> str:
    return str(val or "").strip().lower()


def main(argv: Iterable[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="srs-agent", description="5G NR SRS 基带智能诊断 Agent CLI (v7.0)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ing = sub.add_parser("ingest", help="极速无损入库 L1 SRS CSV 数据集")
    p_ing.add_argument("inputs", nargs="+", help="CSV 文件、目录或 UNC 共享路径")
    p_ing.add_argument("--dataset-id", default=None)
    p_ing.add_argument("--name", default=None, help="数据集展示名称")
    p_ing.add_argument("--scs-khz", type=int, default=30, choices=[15, 30, 60, 120])
    p_ing.add_argument("--workers", type=int, default=1)

    p_l2 = sub.add_parser("attach-l2", help="挂载并入库 L2 537 调度跟踪 CSV 至既有数据集")
    p_l2.add_argument("--dataset", required=True, help="目标 dataset_id")
    p_l2.add_argument("inputs", nargs="+", help="L2 537 CSV 文件或目录")
    p_l2.add_argument("--scs-khz", type=int, default=30, choices=[15, 30, 60, 120])

    p_ja = sub.add_parser("joint-analyze", help="执行固化 5 步 L2 537 + L1 SRS 基于 AMBR 的联合对照分析")
    p_ja.add_argument("--dataset", required=True, nargs="+", help="1 份（步骤1~4）或 2 份（A/B 步骤1~5拉齐对比）dataset_id")
    p_ja.add_argument("--feature-flag", default="codeUsrSpfFlag", help="特性生效标志位列名（默认 codeUsrSpfFlag）")
    p_ja.add_argument("--ambr", nargs="*", default=None, help="可选：指定聚焦分析的 AMBR 列表")

    p_st = sub.add_parser("stats", help="零 LLM 确定性统计计算")
    p_st.add_argument("--dataset", required=True, nargs="+", help="一个或多个 dataset_id")
    p_st.add_argument("--op", default="summary", choices=[o.value for o in ComputeStatsOp])
    p_st.add_argument("--metrics", nargs="+", default=["usrRsrp", "srsUeNiDb", "preSinr"])
    p_st.add_argument("--grain", default="cell", choices=[g.value for g in DrillLevel])

    p_ch = sub.add_parser("chart", help="生成 ECharts 5 ChartSpec 与离线单文件 HTML")
    p_ch.add_argument("--dataset", required=True, nargs="+")
    p_ch.add_argument("--type", required=True, choices=[c.value for c in ChartType])
    p_ch.add_argument("--metric", default="srsUeNiDb")
    p_ch.add_argument("--grain", default="resource", choices=[g.value for g in DrillLevel])

    p_ex = sub.add_parser("explain", help="毫秒级单点或区间原始宽表与稀疏长数组回查")
    p_ex.add_argument("--dataset", required=True)
    p_ex.add_argument("--record-id", type=int, default=None)
    p_ex.add_argument("--limit", type=int, default=10)

    p_dg = sub.add_parser("diagnose", help="发起自然语言端到端智能诊断")
    p_dg.add_argument("--dataset", required=True, nargs="+")
    p_dg.add_argument("-q", "--question", required=True)
    p_dg.add_argument("--session-name", default="CLI 诊断会话")
    p_dg.add_argument(
        "--effort",
        type=_norm_upper,
        choices=["STANDARD", "DEEP_DIVE"],
        default="STANDARD",
        help="推理与审计档位（STANDARD 标准 / DEEP_DIVE 深度审计）",
    )
    p_dg.add_argument(
        "--shortcut",
        type=_norm_lower,
        choices=["joint_5step"],
        default=None,
        help="可选：显式快捷工作流（如 joint_5step，不触发自然语言劫持）",
    )
    p_dg.add_argument(
        "--playbook-only",
        action="store_true",
        help="仅运行 v6.2 Playbook 确定性轨迹（强制关闭 v7.0 CodeAgent 单环模式）",
    )

    p_sv = sub.add_parser("serve", help="启动 FastAPI + 轻量 SPA 工作台")
    p_sv.add_argument("--host", default=None)
    p_sv.add_argument("--port", type=int, default=None)

    sub.add_parser("validate", help="运行知识资产与 Playbook 静态契约门禁")

    p_gap = sub.add_parser(
        "catalog-gap-report",
        help="流式扫描 CSV/Parquet 输出活跃 UNMAPPED_FIELD 缺口报告及可选 YAML 填空骨架 (OPT-11a)",
    )
    p_gap.add_argument("csv_paths", nargs="+", help="一个或多个 CSV / Parquet 文件或目录路径")
    p_gap.add_argument(
        "--source-type",
        type=_norm_lower,
        choices=["l1_srs", "l2_537"],
        default=None,
        help="可选：显式指定数据源类型（默认自动识别 l1_srs / l2_537）",
    )
    p_gap.add_argument(
        "--emit-yaml-skeleton",
        action="store_true",
        help="输出 100%% 通过 validator.py 校验的 YAML 字段填空骨架（含附录 A.1 角色指引）",
    )
    p_gap.add_argument("--output-json", default=None, help="可选：保存结构化 JSON 缺口报告路径")
    p_gap.add_argument("--output-yaml", default=None, help="可选：保存 YAML 填空骨架的目标路径")
    p_gap.add_argument("--output-md", default=None, help="可选：保存 Markdown 缺口报告路径")
    p_gap.add_argument("--top-k", type=int, default=50, help="最多输出的活跃缺口列数（默认 50）")

    p_mt = sub.add_parser("eval-multiturn", help="运行 v6.2 多轮轨迹与故障注入闭环评测套件 (MT01~MT07)")
    p_mt.add_argument("--golden", default=None, help="可选：自定义 multi_turn_golden.jsonl 路径")
    p_mt.add_argument("--details", action="store_true", help="输出逐场景详细断言明细")

    p_ho = sub.add_parser("eval-holdout", help="运行 v7.0-Lean 30 题 Holdout 盲测基准与独立 DuckDB 真值评测")
    p_ho.add_argument("--mode", choices=["mock", "offline", "live"], default="mock", help="运行模式：mock / offline / live")
    p_ho.add_argument("--max-cost-rmb", type=float, default=5.0, help="live 模式人民币成本硬熔断上限（默认 5.0）")
    p_ho.add_argument("--cases", default=None, help="可选：逗号分隔题号或分组别名（如 OM-01,BT-01 / OM / BT / G2-G5 / ALL）")
    p_ho.add_argument(
        "--effort",
        type=_norm_upper,
        choices=["STANDARD", "DEEP_DIVE"],
        default="STANDARD",
        help="推理与审计档位（STANDARD / DEEP_DIVE）",
    )
    p_ho.add_argument("--output-json", default=None, help="可选：保存完整 JSON 评测报告的目标路径")
    p_ho.add_argument("--force-rebuild", action="store_true", help="强制重建合成 Holdout CSV 与入库工作区缓存")
    p_ho.add_argument("--cache-dir", default=None, help="可选：自定义 Holdout 合成数据缓存目录")

    p_v71 = sub.add_parser("eval-v71", help="运行 v7.1 Gate 7 分段因果、双模边界与四维问法扰动评测 (CE-01~CE-08)")
    p_v71.add_argument("--mode", choices=["mock", "live"], default="mock", help="运行模式：mock（离线全链路自检）/ live（真实 LLM）")
    p_v71.add_argument("--scenarios", default=None, help="可选：逗号分隔场景 ID 或 ALL（如 CE-01,CE-04,CE-08）")
    p_v71.add_argument("--variants", default=None, help="可选：逗号分隔问法变体或 ALL（V1_DIRECT,V2_COLLOQUIAL,V3_MULTITURN,V4_TRAP）")
    p_v71.add_argument("--max-cost-rmb", type=float, default=5.0, help="live 模式人民币成本硬熔断上限（默认 5.0）")
    p_v71.add_argument(
        "--effort",
        type=_norm_upper,
        choices=["STANDARD", "DEEP_DIVE"],
        default="STANDARD",
        help="推理与审计档位（STANDARD / DEEP_DIVE）",
    )
    p_v71.add_argument("--output-json", default=None, help="可选：保存完整 JSON 评测报告路径")
    p_v71.add_argument("--output-md", default=None, help="可选：保存 Markdown 汇总报告路径")
    p_v71.add_argument("--force-rebuild", action="store_true", help="强制重建合成 CSV 与入库工作区缓存")
    p_v71.add_argument("--cache-dir", default=None, help="可选：自定义 Gate 7 合成数据缓存目录")

    args = parser.parse_args(list(argv) if argv is not None else None)
    overrides: dict[str, object] = {}
    if args.cmd == "diagnose" and getattr(args, "playbook_only", False):
        overrides["playbook_only"] = True
    settings = load_settings(**overrides)

    if args.cmd == "validate":
        errs = validate_knowledge_assets(settings.knowledge_dir)
        if errs:
            print("知识资产契约校验失败:")
            for e in errs:
                print("  -", e)
            sys.exit(1)
        print("知识资产契约校验 100% 通过。")
        return

    if args.cmd == "catalog-gap-report":
        want_yaml = bool(args.emit_yaml_skeleton or args.output_yaml)
        report = generate_catalog_gap_report(
            args.csv_paths,
            assets_root=settings.knowledge_dir,
            source_type=args.source_type,
            top_k=args.top_k,
            emit_yaml_skeleton=want_yaml,
            threads=settings.duckdb_threads,
            memory_limit=settings.duckdb_memory_limit,
        )
        yaml_text = str(report.get("yaml_skeleton") or "") if want_yaml else ""
        if args.output_json:
            out_jp = Path(args.output_json).expanduser().resolve()
            out_jp.parent.mkdir(parents=True, exist_ok=True)
            out_jp.write_text(safe_json_dumps(report, indent=2), encoding="utf-8")
        if args.output_yaml:
            out_yp = Path(args.output_yaml).expanduser().resolve()
            out_yp.parent.mkdir(parents=True, exist_ok=True)
            out_yp.write_text(yaml_text or render_yaml_skeleton(report), encoding="utf-8")
        if args.output_md:
            out_mp = Path(args.output_md).expanduser().resolve()
            out_mp.parent.mkdir(parents=True, exist_ok=True)
            out_mp.write_text(render_gap_report_markdown(report), encoding="utf-8")

        if args.emit_yaml_skeleton and not args.output_yaml:
            print(yaml_text, end="")
        else:
            stdout_payload = {k: v for k, v in report.items() if k != "yaml_skeleton"}
            print(safe_json_dumps(stdout_payload, indent=2))
        return

    if args.cmd == "eval-multiturn":
        import importlib.util

        repo_root = Path(__file__).resolve().parents[3]
        eval_script = repo_root / "evals" / "run_multiturn_eval.py"
        if not eval_script.exists():
            print(f"未找到多轮评测脚本: {eval_script}", file=sys.stderr)
            sys.exit(1)
        spec = importlib.util.spec_from_file_location("srs_run_multiturn_eval", eval_script)
        if spec is None or spec.loader is None:
            print(f"无法加载多轮评测模块: {eval_script}", file=sys.stderr)
            sys.exit(1)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        golden_p = Path(args.golden).resolve() if args.golden else (repo_root / "evals" / "multi_turn_golden.jsonl")
        report = mod.run_multiturn_eval(golden_path=golden_p)
        out = report if args.details else {k: v for k, v in report.items() if k != "scenarios"}
        print(safe_json_dumps(out, indent=2))
        if not report.get("all_passed"):
            for sc in report.get("scenarios", []):
                if not sc.get("passed"):
                    print(f"FAILED [{sc.get('id')}]: {sc.get('failures')}", file=sys.stderr)
            sys.exit(1)
        return

    if args.cmd == "eval-holdout":
        import importlib.util

        repo_root = Path(__file__).resolve().parents[3]
        holdout_script = repo_root / "evals" / "run_v70_holdout.py"
        if not holdout_script.exists():
            print(f"未找到 v7.0 Holdout 评测脚本: {holdout_script}", file=sys.stderr)
            sys.exit(1)
        if str(repo_root) not in sys.path:
            sys.path.insert(0, str(repo_root))
        spec = importlib.util.spec_from_file_location("srs_run_v70_holdout", holdout_script)
        if spec is None or spec.loader is None:
            print(f"无法加载 v7.0 Holdout 评测模块: {holdout_script}", file=sys.stderr)
            sys.exit(1)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        holdout_argv: list[str] = [
            "--mode",
            str(args.mode),
            "--max-cost-rmb",
            str(args.max_cost_rmb),
            "--effort",
            str(args.effort),
        ]
        if args.cases:
            holdout_argv.extend(["--cases", str(args.cases)])
        if args.output_json:
            holdout_argv.extend(["--output-json", str(args.output_json)])
        if args.cache_dir:
            holdout_argv.extend(["--cache-dir", str(args.cache_dir)])
        if args.force_rebuild:
            holdout_argv.append("--force-rebuild")

        rc = int(mod.main(holdout_argv) or 0)
        if rc != 0:
            sys.exit(rc)
        return

    if args.cmd == "eval-v71":
        import importlib.util

        repo_root = Path(__file__).resolve().parents[3]
        v71_script = repo_root / "evals" / "run_v71_causal_eval.py"
        if not v71_script.exists():
            print(f"未找到 v7.1 Gate 7 评测脚本: {v71_script}", file=sys.stderr)
            sys.exit(1)
        if str(repo_root) not in sys.path:
            sys.path.insert(0, str(repo_root))
        spec = importlib.util.spec_from_file_location("srs_run_v71_causal_eval", v71_script)
        if spec is None or spec.loader is None:
            print(f"无法加载 v7.1 Gate 7 评测模块: {v71_script}", file=sys.stderr)
            sys.exit(1)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)

        v71_argv: list[str] = [
            "--mode",
            str(args.mode),
            "--max-cost-rmb",
            str(args.max_cost_rmb),
            "--effort",
            str(args.effort),
        ]
        if args.scenarios:
            v71_argv.extend(["--scenarios", str(args.scenarios)])
        if args.variants:
            v71_argv.extend(["--variants", str(args.variants)])
        if args.output_json:
            v71_argv.extend(["--output-json", str(args.output_json)])
        if args.output_md:
            v71_argv.extend(["--output-md", str(args.output_md)])
        if args.cache_dir:
            v71_argv.extend(["--cache-dir", str(args.cache_dir)])
        if args.force_rebuild:
            v71_argv.append("--force-rebuild")

        rc = int(mod.main(v71_argv) or 0)
        if rc != 0:
            sys.exit(rc)
        return

    rt = ToolRuntime(settings)

    if args.cmd == "ingest":
        ds, res = ingest_dataset(
            args.inputs,
            settings=settings,
            db=rt.db,
            dataset_id=args.dataset_id,
            display_name=args.name,
            scs_khz=args.scs_khz,
            workers=args.workers,
        )
        print(
            safe_json_dumps(
                {
                    "dataset_id": ds.dataset_id,
                    "display_name": ds.display_name,
                    "status": ds.status,
                    "files": len(res),
                    "valid_rows": sum(r.valid_flow_rows for r in res),
                },
                indent=2,
            )
        )
    elif args.cmd == "attach-l2":
        res = attach_l2_537_to_dataset(
            args.inputs,
            settings=settings,
            db=rt.db,
            dataset_id=args.dataset,
            scs_khz=args.scs_khz,
        )
        print(
            safe_json_dumps(
                {
                    "dataset_id": args.dataset,
                    "l2_files_attached": len(res),
                    "total_l2_rows": sum(int(r.get("total_rows") or 0) for r in res),
                },
                indent=2,
            )
        )
    elif args.cmd == "joint-analyze":
        summary_art, chart_arts = run_joint_ambr_analysis(
            rt,
            dataset_ids=args.dataset,
            feature_flag_field=args.feature_flag,
            target_ambrs=args.ambr or None,
        )
        print(
            safe_json_dumps(
                {
                    "summary_artifact_id": summary_art.artifact_id,
                    "highlights": summary_art.brief_highlights,
                    "summary": summary_art.summary_dict,
                    "charts": [
                        {
                            "artifact_id": c.artifact_id,
                            "title": c.summary_dict.get("title"),
                            "chart_html": c.chart_html_path,
                        }
                        for c in chart_arts
                    ],
                },
                indent=2,
            )
        )
    elif args.cmd == "stats":
        art = run_compute_stats(
            rt,
            op=args.op,
            dataset_ids=args.dataset,
            metrics=args.metrics,
            drill_level=DrillLevel(args.grain),
        )
        print(safe_json_dumps({"artifact_id": art.artifact_id, "highlights": art.brief_highlights, "summary": art.summary_dict}, indent=2))
    elif args.cmd == "chart":
        art = run_render_chart(
            rt,
            chart_type=args.type,
            dataset_ids=args.dataset,
            metric=args.metric,
            drill_level=DrillLevel(args.grain),
        )
        print(safe_json_dumps({"artifact_id": art.artifact_id, "chart_html": art.chart_html_path, "highlights": art.brief_highlights}, indent=2))
    elif args.cmd == "explain":
        art = run_explain_result(rt, dataset_ids=[args.dataset], record_id=args.record_id, limit=args.limit)
        print(safe_json_dumps({"artifact_id": art.artifact_id, "row_count": art.row_count, "sample_rows": art.sample_rows[:5]}, indent=2))
    elif args.cmd == "diagnose":
        sess = rt.db.create_session(args.session_name)
        for idx, did in enumerate(args.dataset):
            arm = "A" if (len(args.dataset) == 2 and idx == 0) else ("B" if (len(args.dataset) == 2 and idx == 1) else "SINGLE")
            rt.db.mount_dataset(
                SessionDatasetMount(session_id=sess.session_id, dataset_id=did, role_arm=arm, enabled=True, mount_order=idx)  # type: ignore[arg-type]
            )
        orch = SRSOrchestrator(rt)
        res = _call_with_supported_kwargs(
            orch.run_turn,
            session_id=sess.session_id,
            question=args.question,
            effort_tier=args.effort,
            explicit_shortcut=args.shortcut,
        )
        if res.get("report") and res["report"].get("rendered_markdown"):
            print(res["report"]["rendered_markdown"])
        else:
            print(safe_json_dumps(res, indent=2))
    elif args.cmd == "serve":
        import uvicorn
        from .api_server import create_app

        app = create_app(settings)
        uvicorn.run(
            app,
            host=args.host or settings.host,
            port=args.port or settings.port,
            timeout_keep_alive=120,
            h11_max_incomplete_event_size=64 * 1024 * 1024,
        )


if __name__ == "__main__":
    main()
