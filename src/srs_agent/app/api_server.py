"""FastAPI + 轻量 SPA 轻接口服务（支持 M:N 数据集热配置、SSE 流、/resume 漂移校验与免 LLM /api/drilldown）。"""

from __future__ import annotations

import json
import shutil
import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from ..agent.graph import SRSOrchestrator
from ..config import AppSettings, load_settings
from ..data.etl_srs import ingest_dataset
from ..knowledge.crystallizer import aggregate_probe_leaderboard, apply_field_catalog_patch
from ..schemas import ScopeFilter, SessionDatasetMount, safe_json_dumps
from ..tools.drilldown_and_sql import run_explain_result
from ..tools.registry import ToolRuntime


class DatasetIngestRequest(BaseModel):
    input_paths: list[str]
    display_name: str | None = None
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    scs_khz: int = 30


class DatasetPatchRequest(BaseModel):
    display_name: str | None = None
    description: str | None = None
    tags: list[str] | None = None


class SessionCreateRequest(BaseModel):
    session_name: str
    category_tags: list[str] = Field(default_factory=list)
    description: str = ""


class SessionPatchRequest(BaseModel):
    session_name: str | None = None
    category_tags: list[str] | None = None
    description: str | None = None
    pinned: bool | None = None
    status: str | None = None


class MountPatchRequest(BaseModel):
    dataset_id: str
    alias_in_session: str = ""
    role_arm: str = "UNASSIGNED"
    enabled: bool = True
    mount_order: int = 0


class TurnCreateRequest(BaseModel):
    question: str
    parent_analysis_id: str | None = None
    scope: ScopeFilter | None = None


class TurnResumeRequest(BaseModel):
    user_choice: str = ""
    slot_range: tuple[int, int] | None = None
    rb_range: tuple[int, int] | None = None


class CrystallizePatchRequest(BaseModel):
    source_type: str = "l1_srs"
    field_name: str
    patch: dict[str, Any]
    actor: str = "HUMAN"
    dry_run: bool = False


def create_app(settings: AppSettings | None = None) -> FastAPI:
    cfg = settings or load_settings()
    rt = ToolRuntime(cfg)
    orchestrator = SRSOrchestrator(rt)

    app = FastAPI(title="5G NR SRS Agent API", version="6.1.0")
    app.state.settings = cfg
    app.state.runtime = rt
    app.state.orchestrator = orchestrator

    static_dir = Path(__file__).parent / "static"
    if static_dir.exists():
        app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @app.get("/", response_class=HTMLResponse)
    def index_page() -> str:
        idx = static_dir / "index.html"
        if idx.exists():
            return idx.read_text(encoding="utf-8")
        return "<h1>5G NR SRS Agent v6.1 API Running</h1>"

    # ---------------- Datasets ----------------
    @app.get("/api/datasets")
    def list_datasets() -> list[dict[str, Any]]:
        return [d.model_dump() for d in rt.db.list_datasets()]

    @app.post("/api/datasets")
    def create_dataset(req: DatasetIngestRequest) -> dict[str, Any]:
        try:
            ds, results = ingest_dataset(
                req.input_paths,
                settings=cfg,
                db=rt.db,
                display_name=req.display_name,
                description=req.description,
                tags=req.tags,
                scs_khz=req.scs_khz,
            )
            return {
                "dataset": ds.model_dump(),
                "files_ingested": len(results),
                "valid_flow_rows": sum(r.valid_flow_rows for r in results),
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/fs/browse")
    def browse_filesystem(path: str = Query("")) -> dict[str, Any]:
        """可视化文件浏览接口：按目录浏览本地/服务器上的 .csv / .zip / .gz 数据文件。"""
        base = Path(path).expanduser() if path.strip() else Path.cwd()
        try:
            target = base.resolve()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"无效路径: {exc}") from exc
        if not target.exists() or not target.is_dir():
            raise HTTPException(status_code=404, detail=f"目录不存在: {target}")

        allowed_exts = {".csv", ".zip", ".gz", ".tsv", ".txt"}
        entries: list[dict[str, Any]] = []
        try:
            for item in sorted(target.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
                if item.name.startswith("."):
                    continue
                if item.is_dir():
                    entries.append({"name": item.name, "path": str(item), "is_dir": True, "size_bytes": 0})
                elif item.is_file() and item.suffix.lower() in allowed_exts:
                    try:
                        sz = item.stat().st_size
                    except OSError:
                        sz = 0
                    entries.append({"name": item.name, "path": str(item), "is_dir": False, "size_bytes": sz})
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=f"无目录读取权限: {exc}") from exc

        parent = str(target.parent) if target.parent != target else None
        return {
            "current_path": str(target),
            "parent_path": parent,
            "entries": entries,
        }

    @app.post("/api/datasets/upload")
    async def upload_and_ingest_dataset(
        files: list[UploadFile] = File(...),
        display_name: str = Form(""),
        description: str = Form(""),
        scs_khz: int = Form(30),
    ) -> dict[str, Any]:
        """前端浏览器本地选文件/多文件直传入库。"""
        if not files:
            raise HTTPException(status_code=400, detail="请至少选择一个 CSV/ZIP/GZ 文件")
        batch_dir = cfg.workspace_dir / "uploads" / f"up_{uuid.uuid4().hex[:10]}"
        batch_dir.mkdir(parents=True, exist_ok=True)
        saved_paths: list[str] = []
        try:
            for f in files:
                safe_name = Path(f.filename or f"upload_{len(saved_paths)}.csv").name
                dst = batch_dir / safe_name
                with dst.open("wb") as out:
                    shutil.copyfileobj(f.file, out)
                saved_paths.append(str(dst))
            ds, results = ingest_dataset(
                saved_paths,
                settings=cfg,
                db=rt.db,
                display_name=display_name.strip() or None,
                description=description.strip(),
                scs_khz=scs_khz,
            )
            return {
                "dataset": ds.model_dump(),
                "files_ingested": len(results),
                "valid_flow_rows": sum(r.valid_flow_rows for r in results),
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.patch("/api/datasets/{dataset_id}")
    def patch_dataset(dataset_id: str, req: DatasetPatchRequest) -> dict[str, Any]:
        ds = rt.db.update_dataset(
            dataset_id,
            display_name=req.display_name,
            description=req.description,
            tags=req.tags,
        )
        if ds is None:
            raise HTTPException(status_code=404, detail="数据集不存在")
        return ds.model_dump()

    # ---------------- Sessions & Mounts ----------------
    @app.get("/api/sessions")
    def list_sessions() -> list[dict[str, Any]]:
        return [s.model_dump() for s in rt.db.list_sessions()]

    @app.post("/api/sessions")
    def create_session(req: SessionCreateRequest) -> dict[str, Any]:
        s = rt.db.create_session(req.session_name, category_tags=req.category_tags, description=req.description)
        return s.model_dump()

    @app.patch("/api/sessions/{session_id}")
    def patch_session(session_id: str, req: SessionPatchRequest) -> dict[str, Any]:
        s = rt.db.update_session(
            session_id,
            session_name=req.session_name,
            category_tags=req.category_tags,
            description=req.description,
            pinned=req.pinned,
            status=req.status,
        )
        if s is None:
            raise HTTPException(status_code=404, detail="会话不存在")
        return s.model_dump()

    @app.put("/api/sessions/{session_id}/datasets")
    @app.patch("/api/sessions/{session_id}/datasets")
    def upsert_session_dataset(session_id: str, req: MountPatchRequest) -> dict[str, Any]:
        if rt.db.get_session(session_id) is None:
            raise HTTPException(status_code=404, detail="会话不存在")
        if rt.db.get_dataset(req.dataset_id) is None:
            raise HTTPException(status_code=404, detail="数据集不存在")
        m = SessionDatasetMount(
            session_id=session_id,
            dataset_id=req.dataset_id,
            alias_in_session=req.alias_in_session,
            role_arm=req.role_arm,  # type: ignore[arg-type]
            enabled=req.enabled,
            mount_order=req.mount_order,
        )
        rt.db.mount_dataset(m)
        return (rt.db.get_session(session_id)).model_dump()  # type: ignore[union-attr]

    # ---------------- Turns, SSE & HITL Resume ----------------
    @app.get("/api/sessions/{session_id}/turns")
    def get_session_turns(session_id: str) -> list[dict[str, Any]]:
        return rt.db.list_turns(session_id)

    @app.post("/api/sessions/{session_id}/turns")
    def create_turn(session_id: str, req: TurnCreateRequest) -> dict[str, Any]:
        try:
            return orchestrator.run_turn(
                session_id=session_id,
                question=req.question,
                scope_override=req.scope,
                parent_analysis_id=req.parent_analysis_id,
            )
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"诊断执行异常: {exc}") from exc

    @app.get("/api/turns/{analysis_id}/events")
    def stream_turn_events(analysis_id: str) -> StreamingResponse:
        turn = rt.db.get_turn(analysis_id)
        if turn is None:
            raise HTTPException(status_code=404, detail="轮次不存在")

        def _gen():
            yield f"event: status\ndata: {safe_json_dumps({'analysis_id': analysis_id, 'status': turn['status'], 'intent': turn['parsed_intent']})}\n\n"
            yield f"event: report\ndata: {safe_json_dumps(turn['report'])}\n\n"
            yield "event: done\ndata: {}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream")

    @app.post("/api/turns/{analysis_id}/resume")
    def resume_turn(analysis_id: str, req: TurnResumeRequest) -> dict[str, Any]:
        try:
            return orchestrator.resume_turn(
                analysis_id=analysis_id,
                user_choice=req.user_choice,
                slot_range=req.slot_range,
                rb_range=req.rb_range,
            )
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    # ---------------- Artifacts & Direct DuckDB Drilldown ----------------
    @app.get("/api/artifacts/{artifact_id}/spec")
    def get_artifact_spec(artifact_id: str) -> JSONResponse:
        spec = rt.load_chart_spec(artifact_id)
        if spec is None:
            raise HTTPException(status_code=404, detail="图表规约不存在")
        return JSONResponse(content=spec)

    @app.get("/api/artifacts/{artifact_id}/export-html", response_class=HTMLResponse)
    def export_artifact_html(artifact_id: str) -> str:
        html_path = cfg.artifacts_dir / artifact_id / "chart.html"
        if not html_path.exists():
            raise HTTPException(status_code=404, detail="离线图表 HTML 不存在")
        return html_path.read_text(encoding="utf-8")

    @app.get("/api/drilldown")
    def direct_drilldown(
        dataset_id: str = Query(...),
        record_id: int | None = Query(None),
        slot_start: int | None = Query(None),
        slot_end: int | None = Query(None),
        rb_start: int | None = Query(None),
        rb_end: int | None = Query(None),
        limit: int = Query(20, ge=1, le=200),
    ) -> dict[str, Any]:
        """绕过 LLM 直连 :memory: DuckDB 毫秒响应单点溯源与框选回查。"""
        sr = (slot_start, slot_end) if (slot_start is not None and slot_end is not None) else None
        rr = (rb_start, rb_end) if (rb_start is not None and rb_end is not None) else None
        art = run_explain_result(rt, dataset_ids=[dataset_id], record_id=record_id, slot_range=sr, rb_range=rr, limit=limit)
        return {
            "artifact_id": art.artifact_id,
            "row_count": art.row_count,
            "sample_rows": art.sample_rows,
            "arrays_attached": art.summary_dict.get("arrays_attached", {}),
        }

    # ---------------- Logs & Crystallize ----------------
    @app.get("/api/logs/summary")
    def logs_summary() -> dict[str, Any]:
        metrics = rt.db.get_metrics_summary()
        probes = aggregate_probe_leaderboard(cfg.logs_dir / "tool_exec.jsonl")
        return {"metrics": metrics, "probes": probes}

    @app.get("/api/logs/turns/{turn_id}")
    def logs_by_turn(turn_id: str) -> dict[str, Any]:
        events: list[dict[str, Any]] = []
        for cat in ("etl", "agent_trace", "tool_exec", "feedback"):
            p = cfg.logs_dir / f"{cat}.jsonl"
            if not p.exists():
                continue
            for line in p.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rec.get("turn_id") == turn_id or rec.get("payload", {}).get("analysis_id") == turn_id:
                    events.append(rec)
        events.sort(key=lambda e: e.get("timestamp", ""))
        return {"turn_id": turn_id, "events": events}

    @app.post("/api/crystallize")
    def crystallize_patch(req: CrystallizePatchRequest) -> dict[str, Any]:
        res = apply_field_catalog_patch(
            cfg.knowledge_dir,
            source_type=req.source_type,
            field_name=req.field_name,
            patch=req.patch,
            actor=req.actor,
            dry_run=req.dry_run,
        )
        if res.get("ok") and not req.dry_run:
            rt.catalog.reload()
            rt.knowledge_store.rebuild_index()
        return res

    return app
