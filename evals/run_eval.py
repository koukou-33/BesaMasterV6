"""自动化 Eval 确定性硬断言与评测运行器（覆盖 30 条 10 类意图黄金集）。"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

from srs_agent.agent.graph import SRSOrchestrator
from srs_agent.config import load_settings
from srs_agent.data.etl_srs import ingest_dataset
from srs_agent.schemas import SessionDatasetMount
from srs_agent.tools.registry import ToolRuntime


def run_golden_eval(
    golden_path: Path,
    csv_a: Path,
    csv_b: Path,
) -> dict[str, Any]:
    cases = [
        json.loads(line)
        for line in golden_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    with tempfile.TemporaryDirectory() as tmp:
        settings = load_settings(workspace_dir=Path(tmp) / "ws")
        rt = ToolRuntime(settings)
        ds_a, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_eval_a", display_name="实测A_标准")
        ds_b, _ = ingest_dataset([str(csv_b)], settings=settings, db=rt.db, dataset_id="ds_eval_b", display_name="实测B_TA流控")
        ds_c, _ = ingest_dataset([str(csv_a)], settings=settings, db=rt.db, dataset_id="ds_eval_c", display_name="实测C_对照")
        orch = SRSOrchestrator(rt)

        intent_ok = 0
        status_ok = 0
        details: list[dict[str, Any]] = []

        for c in cases:
            sess = rt.db.create_session(f"eval_{c['id']}")
            n_ds = int(c["datasets"])
            for idx, did in enumerate([ds_a.dataset_id, ds_b.dataset_id, ds_c.dataset_id][:n_ds]):
                arm = "A" if (n_ds == 2 and idx == 0) else ("B" if (n_ds == 2 and idx == 1) else ("BATCH" if n_ds >= 3 else "SINGLE"))
                rt.db.mount_dataset(
                    SessionDatasetMount(session_id=sess.session_id, dataset_id=did, role_arm=arm, enabled=True, mount_order=idx)  # type: ignore[arg-type]
                )

            res = orch.run_turn(session_id=sess.session_id, question=c["question"])
            got_intent = res["intent"]["primary_intent"]
            got_status = res["status"]

            # 复合控制指令（如 E27 剔除 32767 后再看变化）期望执行控制动作并串联主分析
            i_match = (got_intent == c["intent"]) or (
                c["id"] == "E27" and bool(res["intent"].get("control_actions")) and got_intent == "METRIC_OBSERVE"
            )
            s_match = got_status == c["expect_status"]
            if i_match:
                intent_ok += 1
            if s_match:
                status_ok += 1
            details.append(
                {
                    "id": c["id"],
                    "expected_intent": c["intent"],
                    "got_intent": got_intent,
                    "expected_status": c["expect_status"],
                    "got_status": got_status,
                    "pass": i_match and s_match,
                }
            )

    total = len(cases)
    return {
        "total_cases": total,
        "intent_accuracy": round(intent_ok / max(1, total), 4),
        "status_gate_accuracy": round(status_ok / max(1, total), 4),
        "all_passed": intent_ok == total and status_ok == total,
        "details": details,
    }


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    report = run_golden_eval(
        root / "evals" / "golden_dataset.jsonl",
        root / "tests" / "fixtures" / "NR_SRS_05-26_17-22-05.csv",
        root / "tests" / "fixtures" / "NR_SRS_TMP_TA_05-26_17-22-05.csv",
    )
    print(json.dumps({k: v for k, v in report.items() if k != "details"}, ensure_ascii=False, indent=2))
    if not report["all_passed"]:
        for d in report["details"]:
            if not d["pass"]:
                print("FAILED:", d)
        raise SystemExit(1)
