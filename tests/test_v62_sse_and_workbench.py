"""BesaMaster v6.2 Layer 4 双模 API、11 事件实时 SSE、Last-Event-ID 重放、工作记忆 REST 契约与取消/自愈端到端测试。"""

from __future__ import annotations

import json
from pathlib import Path
import threading
import time
from typing import Any

from fastapi.testclient import TestClient

from srs_agent.app.api_server import create_app
from srs_agent.app.turn_runner import TurnStreamBuffer
from srs_agent.cancel import CancellationToken
from srs_agent.config import load_settings
from srs_agent.data.metadata_db import MetadataDB

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
CSV_STD = FIXTURES_DIR / "NR_SRS_05-26_17-22-05.csv"
CSV_TA = FIXTURES_DIR / "NR_SRS_TMP_TA_05-26_17-22-05.csv"


def _parse_sse_frames(raw_sse_text: str) -> list[dict[str, Any]]:
    """解析标准 SSE 文本流为结构化帧列表 `[{id, event, data}, ...]`。"""
    frames: list[dict[str, Any]] = []
    for block in raw_sse_text.split("\n\n"):
        lines = [ln for ln in block.splitlines() if ln.strip() and not ln.startswith(":")]
        if not lines:
            continue
        frame_id: int | None = None
        ev_name = "message"
        data_lines: list[str] = []
        for ln in lines:
            if ln.startswith("id:"):
                raw_id = ln[3:].strip()
                if raw_id.isdigit():
                    frame_id = int(raw_id)
            elif ln.startswith("event:"):
                ev_name = ln[6:].strip()
            elif ln.startswith("data:"):
                data_lines.append(ln[5:].strip())
        payload_raw = "\n".join(data_lines)
        payload = json.loads(payload_raw) if payload_raw else {}
        frames.append({"id": frame_id, "event": ev_name, "data": payload})
    return frames


def test_turn_stream_buffer_multisubscriber_and_last_event_id_replay() -> None:
    """验证 256 帧环形缓冲的多订阅者并发唤醒与 Last-Event-ID / after_seq 断点续传零丢帧。"""
    buf = TurnStreamBuffer(analysis_id="ana_buf_01", session_id="sess_buf_01", max_events=256)
    sub1_frames: list[int] = []
    sub2_frames: list[int] = []

    def _reader(out_list: list[int], start_after: int = 0) -> None:
        cursor = start_after
        while True:
            batch, is_eof = buf.read_after(cursor, timeout_s=2.0)
            for f in batch:
                out_list.append(f.seq)
                cursor = f.seq
            if is_eof:
                break

    t1 = threading.Thread(target=_reader, args=(sub1_frames, 0), daemon=True)
    t2 = threading.Thread(target=_reader, args=(sub2_frames, 0), daemon=True)
    t1.start()
    t2.start()

    events_to_emit = [
        ("memory_updated", {"node": "interpret_and_update_plan", "ui_step_label": "更新背景事实"}),
        ("plan_updated", {"node": "interpret_and_update_plan", "plan_action": "SUPPLEMENT_FACTS"}),
        ("planner_decision", {"node": "harness_planner", "decision_mode": "REUSE_ONLY"}),
        ("artifact_ready", {"node": "execute_tools", "artifact_id": "art_1", "has_chart_spec": True}),
        ("report_ready", {"node": "synthesize_and_verify", "status": "COMPLETED"}),
        ("done", {"node": "turn_runner", "final_status": "COMPLETED"}),
    ]
    for ev_name, payload in events_to_emit:
        time.sleep(0.005)
        buf.publish(ev_name, payload)

    t1.join(timeout=3.0)
    t2.join(timeout=3.0)
    assert sub1_frames == [1, 2, 3, 4, 5, 6]
    assert sub2_frames == [1, 2, 3, 4, 5, 6]

    # 断线重连模拟：携带 Last-Event-ID = 3 仅拉取 seq > 3 的后续帧
    resumed_frames, eof_after_replay = buf.read_after(3, timeout_s=0.2)
    assert eof_after_replay is True
    assert [f.seq for f in resumed_frames] == [4, 5, 6]
    assert [f.event for f in resumed_frames] == ["artifact_ready", "report_ready", "done"]


def test_startup_recover_stale_running_turns_preserves_waiting_hitl(tmp_path: Path) -> None:
    """验证 create_app 启动时自动将遗留 RUNNING 僵尸轮次收敛为 FAILED (STALE_SERVER_RESTART)，且不破坏 WAITING_HITL。"""
    settings = load_settings(workspace_dir=tmp_path / "ws_recover")
    db = MetadataDB(settings.sqlite_path)
    sess = db.create_session("重启自愈测试会话")
    db.save_turn(
        analysis_id="ana_zombie_running",
        session_id=sess.session_id,
        parent_analysis_id=None,
        question="异常断电前未完成轮次",
        parsed_intent={},
        status="RUNNING",
    )
    db.save_turn(
        analysis_id="ana_valid_hitl",
        session_id=sess.session_id,
        parent_analysis_id=None,
        question="等待人工澄清口径轮次",
        parsed_intent={"ambiguity_reason": "need_arm_confirm"},
        status="WAITING_HITL",
        mount_config_hash="hash_abc",
        checkpoint={"hitl_prompt": "请确认对照组"},
    )

    app = create_app(settings)
    client = TestClient(app)

    zombie = app.state.runtime.db.get_turn("ana_zombie_running")
    assert zombie is not None
    assert zombie["status"] == "FAILED"
    assert zombie["error_code"] == "STALE_SERVER_RESTART"
    assert zombie["stop_reason"] == "STALE_SERVER_RESTART"
    assert zombie["finished_at"] is not None

    hitl_row = app.state.runtime.db.get_turn("ana_valid_hitl")
    assert hitl_row is not None
    assert hitl_row["status"] == "WAITING_HITL"

    # 冷回放 FAILED 与 WAITING_HITL 轮次的 SSE 契约
    sse_failed = _parse_sse_frames(client.get("/api/turns/ana_zombie_running/events").text)
    assert [f["event"] for f in sse_failed] == ["status", "turn_error", "done"]
    assert sse_failed[1]["data"]["status"] == "FAILED"

    sse_hitl = _parse_sse_frames(client.get("/api/turns/ana_valid_hitl/events").text)
    assert [f["event"] for f in sse_hitl] == ["status", "hitl_interrupt", "done"]
    assert sse_hitl[1]["data"]["status"] == "WAITING_HITL"


def test_sync_and_async_turns_live_sse_last_event_id_and_memory_apis(tmp_path: Path) -> None:
    """端到端验证双模 /turns、实时 SSE 流 + Last-Event-ID 重放、以及 /memory、/memory/facts、/plan/reset 三大接口。"""
    settings = load_settings(workspace_dir=tmp_path / "ws_e2e")
    app = create_app(settings)
    client = TestClient(app)

    # 0. 检查工作台首页 HTML 已集成 #contextPlanStrip 与 SSE 流式钩子
    index_res = client.get("/")
    assert index_res.status_code == 200
    assert "contextPlanStrip" in index_res.text
    assert "consumeTurnSSE" in index_res.text

    # 1. 入库真实 CSV 并挂载至新会话
    ds_res = client.post("/api/datasets", json={"input_paths": [str(CSV_STD)], "display_name": "实测基线数据"})
    assert ds_res.status_code == 200
    ds_id = ds_res.json()["dataset"]["dataset_id"]

    sess = client.post("/api/sessions", json={"session_name": "v6.2流式与记忆测试会话"}).json()
    sid = sess["session_id"]
    client.put(f"/api/sessions/{sid}/datasets", json={"dataset_id": ds_id, "role_arm": "SINGLE", "enabled": True})

    # 2. 初始空记忆查询 + UI 手动新增、纠偏（superseded_by）与撤回背景事实
    mem0 = client.get(f"/api/sessions/{sid}/memory")
    assert mem0.status_code == 200
    assert mem0.json()["session_id"] == sid
    assert mem0.json()["background_memory"]["domain_facts"] == []

    # 单条 op="add" 形态（工作台前端直发契约）
    m_add = client.patch(
        f"/api/sessions/{sid}/memory/facts",
        json={"op": "add", "raw_text": "1是4.9G小区，2是2.6G小区", "category": "ENTITY_PROFILE"},
    )
    assert m_add.status_code == 200
    facts_after_add = m_add.json()["background_memory"]["domain_facts"]
    active_after_add = [f for f in facts_after_add if f["active"]]
    assert len(active_after_add) == 2
    for item in active_after_add:
        for req_field in (
            "fact_id",
            "category",
            "entity_key",
            "subject",
            "attribute",
            "value",
            "raw_text",
            "status",
            "active",
            "superseded_by",
        ):
            assert req_field in item

    fact_cell1 = next(f for f in active_after_add if "4.9" in str(f["value"]))
    # op="update" 纠偏 4.9G -> 3.5G，验证 superseded_by 血缘链且不物理删除旧记录
    m_upd = client.patch(
        f"/api/sessions/{sid}/memory/facts",
        json={"op": "update", "fact_id": fact_cell1["fact_id"], "raw_text": "1是3.5G小区"},
    )
    assert m_upd.status_code == 200
    all_facts_upd = m_upd.json()["background_memory"]["domain_facts"]
    old_rec = next(f for f in all_facts_upd if f["fact_id"] == fact_cell1["fact_id"])
    assert old_rec["status"] == "SUPERSEDED"
    assert old_rec["active"] is False
    assert old_rec["superseded_by"] is not None
    new_rec = next(f for f in all_facts_upd if f["fact_id"] == old_rec["superseded_by"])
    assert new_rec["status"] == "ACTIVE"
    assert new_rec["active"] is True
    assert "3.5" in str(new_rec["value"])

    # 批量 mutations 形态 + op="delete" 撤回测试
    m_batch = client.patch(
        f"/api/sessions/{sid}/memory/facts",
        json={"mutations": [{"op": "upsert", "raw_text": "所有crnti均为同一车载终端重接入"}]},
    )
    assert m_batch.status_code == 200
    temp_fact = next(
        f for f in m_batch.json()["background_memory"]["domain_facts"] if f["active"] and "车载" in f["raw_text"]
    )
    m_del = client.patch(
        f"/api/sessions/{sid}/memory/facts",
        json={"op": "delete", "fact_id": temp_fact["fact_id"]},
    )
    assert m_del.status_code == 200
    del_rec = next(f for f in m_del.json()["background_memory"]["domain_facts"] if f["fact_id"] == temp_fact["fact_id"])
    assert del_rec["status"] == "RETRACTED" and del_rec["active"] is False

    # 3. mode="sync" 默认同步诊断轮次（100% 向后兼容 HTTP 200）
    r_sync = client.post(f"/api/sessions/{sid}/turns", json={"question": "看看这份数据的usrRsrp变化怎么样"})
    assert r_sync.status_code == 200
    sync_body = r_sync.json()
    assert sync_body["status"] == "COMPLETED"
    sync_aid = sync_body["analysis_id"]

    # SSE 获取既包含新 report_ready 也保留 legacy report 帧
    sse_sync = client.get(f"/api/turns/{sync_aid}/events")
    assert sse_sync.status_code == 200
    assert "event: report_ready" in sse_sync.text
    assert "event: report" in sse_sync.text
    assert "event: done" in sse_sync.text

    # 4. mode="async" 非阻塞启动（HTTP 202）+ 实时 SSE 订阅 + Last-Event-ID 断点续传
    r_async = client.post(
        f"/api/sessions/{sid}/turns?mode=async",
        json={"question": "10:11:20～10:11:22内usrRsrp有没有异常波动"},
    )
    assert r_async.status_code == 202
    async_launch = r_async.json()
    assert async_launch["status"] == "RUNNING"
    async_aid = async_launch["analysis_id"]
    assert async_launch["session_id"] == sid

    sse_async = client.get(f"/api/turns/{async_aid}/events")
    assert sse_async.status_code == 200
    frames_all = _parse_sse_frames(sse_async.text)
    assert len(frames_all) >= 3
    assert frames_all[-1]["event"] == "done"
    assert frames_all[-1]["data"]["final_status"] == "COMPLETED"
    assert any(f["event"] == "report_ready" for f in frames_all)
    assert any(f["event"] == "report" for f in frames_all)

    # 校验 Last-Event-ID 请求头严格跳过已消费前缀帧
    cutoff_id = frames_all[0]["id"]
    assert cutoff_id == 1
    sse_replay = client.get(f"/api/turns/{async_aid}/events", headers={"Last-Event-ID": str(cutoff_id)})
    frames_replayed = _parse_sse_frames(sse_replay.text)
    assert all(f["id"] > cutoff_id for f in frames_replayed)
    assert [f["id"] for f in frames_replayed] == [f["id"] for f in frames_all if f["id"] > cutoff_id]

    # 5. /api/sessions/{sid}/plan/reset 三种动作（reset_focus / new_plan / switch_plan）及 M1 事实保留验证
    mem_with_plan = client.get(f"/api/sessions/{sid}/memory").json()
    active_plan_before = mem_with_plan["active_plan"]
    assert active_plan_before is not None
    first_plan_id = active_plan_before["plan_id"]

    # 5a. reset_focus：清空局部时间窗并重置 stage=OBSERVE，100% 保留 M1 活跃事实
    r_reset = client.post(f"/api/sessions/{sid}/plan/reset", json={"action": "reset_focus"})
    assert r_reset.status_code == 200
    reset_json = r_reset.json()
    assert reset_json["active_plan"]["focus"]["wall_time_range"] is None
    assert reset_json["active_plan"]["focus"]["stage"] == "OBSERVE"
    active_facts_after_reset = [f for f in reset_json["background_memory"]["domain_facts"] if f["active"]]
    assert len(active_facts_after_reset) == 2

    # 5b. new_plan：当前活跃计划归档入 archived_plans (PAUSED)，M1 事实依然保留
    r_new_plan = client.post(f"/api/sessions/{sid}/plan/reset", json={"action": "new_plan"})
    assert r_new_plan.status_code == 200
    np_json = r_new_plan.json()
    assert np_json["active_plan"] is None
    assert len(np_json["archived_plans"]) >= 1
    arch_item = next(p for p in np_json["archived_plans"] if p["plan_id"] == first_plan_id)
    for req_p_key in (
        "plan_id",
        "title",
        "problem_statement",
        "status",
        "stage",
        "target_metrics",
        "conclusion_digest",
        "updated_at",
        "focus",
    ):
        assert req_p_key in arch_item
    assert arch_item["status"] == "PAUSED"

    # 5c. switch_plan：按 target_plan_id 原地重激活历史归档计划
    r_switch = client.post(
        f"/api/sessions/{sid}/plan/reset",
        json={"action": "switch_plan", "target_plan_id": first_plan_id},
    )
    assert r_switch.status_code == 200
    sw_json = r_switch.json()
    assert sw_json["active_plan"] is not None
    assert sw_json["active_plan"]["plan_id"] == first_plan_id
    assert sw_json["active_plan"]["status"] == "ACTIVE"


def test_async_turn_cancellation_conflict_guard_and_secret_masking(tmp_path: Path) -> None:
    """验证异步执行期间互斥 409 保护、实时取消落库 CANCELLED，以及运行时异常敏感凭据脱敏落库 FAILED。"""
    settings = load_settings(workspace_dir=tmp_path / "ws_cancel")
    app = create_app(settings)
    client = TestClient(app)

    sess = client.post("/api/sessions", json={"session_name": "异步取消与异常脱敏测试会话"}).json()
    sid = sess["session_id"]

    entered_ev = threading.Event()

    class _ControllableSlowOrchestrator:
        def __init__(self, rt: Any) -> None:
            self.rt = rt

        def run_turn(
            self,
            *,
            session_id: str,
            question: str,
            scope_override: Any = None,
            parent_analysis_id: str | None = None,
            analysis_id: str | None = None,
            cancel_token: CancellationToken | None = None,
            event_callback: Any = None,
        ) -> dict[str, Any]:
            if "触发上游密钥异常" in question:
                raise RuntimeError("Upstream failed with Authorization: Bearer sk-SuperSecretKey987654321")
            if event_callback is not None:
                event_callback(
                    "tool_started",
                    {"node": "execute_tools", "tool_name": "compute_stats", "ui_step_label": "执行耗时查询"},
                )
            entered_ev.set()
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if cancel_token is not None:
                    cancel_token.check()
                time.sleep(0.02)
            return {"status": "COMPLETED", "analysis_id": analysis_id, "report": {}}

    orig_orch = app.state.orchestrator
    app.state.orchestrator = _ControllableSlowOrchestrator(app.state.runtime)
    try:
        # 1. 启动耗时异步轮次
        r_start = client.post(f"/api/sessions/{sid}/turns?mode=async", json={"question": "执行长耗时全表扫描"})
        assert r_start.status_code == 202
        aid = r_start.json()["analysis_id"]
        assert entered_ev.wait(timeout=2.0)

        # SQLite 中立即可观测到 RUNNING 状态
        running_row = app.state.runtime.db.get_turn(aid)
        assert running_row is not None and running_row["status"] == "RUNNING"

        # 同会话并发再发轮次或修改记忆事实必须返回 HTTP 409 Conflict
        r_busy_turn = client.post(f"/api/sessions/{sid}/turns?mode=async", json={"question": "并发冲突请求"})
        assert r_busy_turn.status_code == 409
        r_busy_fact = client.patch(f"/api/sessions/{sid}/memory/facts", json={"op": "add", "raw_text": "101=4.9G"})
        assert r_busy_fact.status_code == 409

        # 调用取消接口立即中断后台轮次
        r_cancel = client.post(f"/api/turns/{aid}/cancel")
        assert r_cancel.status_code == 200 and r_cancel.json()["cancelled"] is True

        # SSE 流接收 turn_error (CANCELLED) + done，且 SQLite 确切持久化为 CANCELLED
        sse_cancel = _parse_sse_frames(client.get(f"/api/turns/{aid}/events").text)
        ev_names = [f["event"] for f in sse_cancel]
        assert "tool_started" in ev_names
        assert "turn_error" in ev_names
        assert ev_names[-1] == "done"
        err_frame = next(f for f in sse_cancel if f["event"] == "turn_error")
        assert err_frame["data"]["status"] == "CANCELLED"

        cancelled_row = app.state.runtime.db.get_turn(aid)
        assert cancelled_row is not None
        assert cancelled_row["status"] == "CANCELLED"
        assert cancelled_row["stop_reason"] == "USER_CANCELLED"

        # 2. 验证未预期异常经 mask_sensitive_text 脱敏落库 FAILED（绝不泄漏 Bearer / sk- 密钥）
        r_fail = client.post(f"/api/sessions/{sid}/turns?mode=async", json={"question": "触发上游密钥异常"})
        assert r_fail.status_code == 202
        fail_aid = r_fail.json()["analysis_id"]
        sse_fail = _parse_sse_frames(client.get(f"/api/turns/{fail_aid}/events").text)
        fail_err = next(f for f in sse_fail if f["event"] == "turn_error")
        assert fail_err["data"]["status"] == "FAILED"
        assert "sk-SuperSecretKey987654321" not in json.dumps(fail_err["data"])

        failed_row = app.state.runtime.db.get_turn(fail_aid)
        assert failed_row is not None and failed_row["status"] == "FAILED"
        assert "sk-SuperSecretKey987654321" not in failed_row["error_message"]
        assert "MASKED" in failed_row["error_message"]
    finally:
        app.state.orchestrator = orig_orch


def test_hitl_resume_mount_drift_and_async_resume_cancellation(tmp_path: Path) -> None:
    """验证 /resume 在 sync 与 async 双模下的 mount_config_hash 漂移拦截、异步恢复 SSE 流与恢复途中取消持久化。"""
    settings = load_settings(workspace_dir=tmp_path / "ws_resume")
    app = create_app(settings)
    client = TestClient(app)

    ds_a = client.post("/api/datasets", json={"input_paths": [str(CSV_STD)], "display_name": "A组数据"}).json()[
        "dataset"
    ]["dataset_id"]
    ds_b = client.post("/api/datasets", json={"input_paths": [str(CSV_TA)], "display_name": "B组数据"}).json()[
        "dataset"
    ]["dataset_id"]

    sess = client.post("/api/sessions", json={"session_name": "HITL恢复与漂移测试会话"}).json()
    sid = sess["session_id"]
    client.put(f"/api/sessions/{sid}/datasets", json={"dataset_id": ds_a, "role_arm": "A", "enabled": True})
    client.patch(f"/api/sessions/{sid}/memory/facts", json={"op": "add", "raw_text": "1是4.9G小区"})

    # 1. 仅挂载单组问 A/B 对比 -> WAITING_HITL
    t_hitl = client.post(f"/api/sessions/{sid}/turns", json={"question": "对比两份数据的NI差异"}).json()
    assert t_hitl["status"] == "WAITING_HITL"
    tid = t_hitl["analysis_id"]

    # 2. 新增挂载 B 组触发挂载漂移 -> sync 与 async /resume 均必须返回 MOUNT_DRIFT_DETECTED
    client.put(f"/api/sessions/{sid}/datasets", json={"dataset_id": ds_b, "role_arm": "B", "enabled": True})
    drift_sync = client.post(f"/api/turns/{tid}/resume", json={"user_choice": "confirm_all"})
    assert drift_sync.status_code == 200 and drift_sync.json()["status"] == "MOUNT_DRIFT_DETECTED"

    drift_async = client.post(f"/api/turns/{tid}/resume?mode=async", json={"user_choice": "confirm_all"})
    assert drift_async.status_code == 200 and drift_async.json()["status"] == "MOUNT_DRIFT_DETECTED"

    # 3. 恢复原挂载配置（哈希一致），使用 async 模式通过框选区间正常恢复至 COMPLETED，且背景事实完整保留
    app.state.runtime.db.unmount_dataset(sid, ds_b)
    res_async_resume = client.post(
        f"/api/turns/{tid}/resume?mode=async",
        json={"slot_range": [0, 30]},
    )
    assert res_async_resume.status_code == 202
    assert res_async_resume.json()["status"] == "RUNNING"

    frames_resumed = _parse_sse_frames(client.get(f"/api/turns/{tid}/events").text)
    assert frames_resumed[-1]["event"] == "done"
    assert frames_resumed[-1]["data"]["final_status"] == "COMPLETED"
    assert app.state.runtime.db.get_turn(tid)["status"] == "COMPLETED"

    mem_after = client.get(f"/api/sessions/{sid}/memory").json()
    assert any(f["active"] and "4.9" in str(f["value"]) for f in mem_after["background_memory"]["domain_facts"])

    # 4. 验证 /resume 执行途中的 CancellationToken 强中断与 CANCELLED 落盘
    t_hitl2 = client.post(f"/api/sessions/{sid}/turns", json={"question": "对比两份数据的RSRP差异"}).json()
    assert t_hitl2["status"] == "WAITING_HITL"
    tid2 = t_hitl2["analysis_id"]

    resume_entered = threading.Event()
    orig_orch = app.state.orchestrator

    class _SlowResumeOrchestrator:
        def __init__(self, rt: Any) -> None:
            self.rt = rt

        def resume_turn(
            self,
            *,
            analysis_id: str,
            user_choice: str = "",
            slot_range: Any = None,
            rb_range: Any = None,
            cancel_token: CancellationToken | None = None,
            event_callback: Any = None,
        ) -> dict[str, Any]:
            if event_callback is not None:
                event_callback("tool_started", {"node": "execute_tools", "tool_name": "explain_result"})
            resume_entered.set()
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if cancel_token is not None:
                    cancel_token.check()
                time.sleep(0.02)
            return {"status": "COMPLETED", "analysis_id": analysis_id, "report": {}}

    app.state.orchestrator = _SlowResumeOrchestrator(app.state.runtime)
    try:
        r_res2 = client.post(f"/api/turns/{tid2}/resume?mode=async", json={"slot_range": [0, 20]})
        assert r_res2.status_code == 202
        assert resume_entered.wait(timeout=2.0)

        r_cancel_res = client.post(f"/api/sessions/{sid}/cancel-turn")
        assert r_cancel_res.status_code == 200 and r_cancel_res.json()["cancelled_count"] == 1

        frames_c = _parse_sse_frames(client.get(f"/api/turns/{tid2}/events").text)
        assert any(f["event"] == "turn_error" and f["data"]["status"] == "CANCELLED" for f in frames_c)
        assert app.state.runtime.db.get_turn(tid2)["status"] == "CANCELLED"
    finally:
        app.state.orchestrator = orig_orch
