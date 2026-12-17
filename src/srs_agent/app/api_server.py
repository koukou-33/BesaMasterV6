"""FastAPI + 轻量 SPA 轻接口服务（支持 M:N 数据集热配置、SSE 流、/resume 漂移校验与免 LLM /api/drilldown）。"""

from __future__ import annotations

import datetime as dt
import json
import shutil
import threading
import uuid
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

from ..agent.graph import SRSOrchestrator
from ..cancel import CancellationToken, OperationCancelledError
from ..config import AppSettings, load_settings
from ..data.duckdb_session import open_session_duckdb
from ..data.etl_l2_537 import attach_l2_537_to_dataset
from ..data.etl_srs import attach_l1_srs_to_dataset, ingest_dataset
from ..knowledge.crystallizer import aggregate_probe_leaderboard, apply_field_catalog_patch
from ..logging_ctx import mask_sensitive_text
from ..schemas import (
    EffortTier,
    FactCategory,
    InvestigationPlan,
    ScopeFilter,
    SessionDatasetMount,
    SessionWorkingMemory,
    safe_json_dumps,
)
from ..tools.drilldown_and_sql import run_explain_result
from ..tools.joint_analysis import run_joint_ambr_analysis
from ..tools.registry import ToolRuntime
from .turn_runner import (
    SSEFrame,
    SessionTurnBusyError,
    TurnExecutionHub,
    normalize_effort_tier,
    normalize_mining_leads,
    normalize_report_v70_fields,
)


class DatasetIngestRequest(BaseModel):
    input_paths: list[str]
    display_name: str | None = None
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    scs_khz: int = 30


class AttachL2Request(BaseModel):
    input_paths: list[str]
    scs_khz: int = 30


class AttachL1Request(BaseModel):
    input_paths: list[str]
    scs_khz: int = 30
    workers: int | None = None


class JointAnalysisRequest(BaseModel):
    dataset_ids: list[str]
    feature_flag_field: str = "codeUsrSpfFlag"
    target_ambrs: list[str] | None = None
    max_ambr_charts: int = 30


class UploadSessionCreateRequest(BaseModel):
    display_name: str | None = None
    description: str = ""
    scs_khz: int = 30
    file_count: int = 0
    target_dataset_id: str | None = None
    attach_source_type: str | None = None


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
    effort_tier: Literal["STANDARD", "DEEP_DIVE"] | None = None
    explicit_shortcut: Literal["joint_5step"] | None = None

    @field_validator("effort_tier", mode="before")
    @classmethod
    def _normalize_effort_tier(cls, v: Any) -> Any:
        if v is None:
            return None
        if isinstance(v, EffortTier):
            return v.value
        if isinstance(v, str):
            s = v.strip().upper()
            return s or None
        return v

    @field_validator("explicit_shortcut", mode="before")
    @classmethod
    def _normalize_explicit_shortcut(cls, v: Any) -> Any:
        if v is None:
            return None
        if isinstance(v, str):
            s = v.strip().lower()
            return s or None
        return v


def _serialize_turn_view(
    turn: dict[str, Any],
    *,
    turn_metrics: dict[str, Any] | None = None,
    default_effort: str = "STANDARD",
    include_metrics: bool = False,
) -> dict[str, Any]:
    """统一序列化轮次详情与列表项，显式暴露 v7.0 档位、缓存命中、深挖线索、前提裁决与 Provenance 2.0 字段。"""
    out = dict(turn)
    tm = turn_metrics if isinstance(turn_metrics, dict) else {}
    raw_rep = out.get("report")
    rep = normalize_report_v70_fields(raw_rep) if isinstance(raw_rep, dict) and raw_rep else {}
    if rep:
        out["report"] = rep
    eff_effort = normalize_effort_tier(
        out.get("effort_tier") or tm.get("effort_tier"),
        default=default_effort,
    )
    cache_hit_tokens = max(
        0,
        int(out.get("prompt_cache_hit_tokens") or tm.get("prompt_cache_hit_tokens") or 0),
    )
    leads = normalize_mining_leads(
        rep.get("next_mining_leads") if rep.get("next_mining_leads") else out.get("next_mining_leads")
    )
    verdicts = list(rep.get("premise_verdicts") or out.get("premise_verdicts") or [])
    out["effort_tier"] = eff_effort
    out["prompt_cache_hit_tokens"] = cache_hit_tokens
    out["next_mining_leads"] = leads
    out["premise_verdicts"] = verdicts
    if include_metrics:
        out["turn_metrics"] = tm
    return out


def _serialize_turn_report_view(
    turn: dict[str, Any],
    *,
    turn_metrics: dict[str, Any] | None = None,
    default_effort: str = "STANDARD",
) -> dict[str, Any]:
    """序列化单个轮次的报告端点载荷（含 Provenance 2.0 verified_claims、next_mining_leads 与 premise_verdicts）。"""
    tm = turn_metrics if isinstance(turn_metrics, dict) else {}
    rep = normalize_report_v70_fields(turn.get("report") if isinstance(turn.get("report"), dict) else {})
    eff_effort = normalize_effort_tier(
        turn.get("effort_tier") or tm.get("effort_tier"),
        default=default_effort,
    )
    cache_hit_tokens = max(
        0,
        int(turn.get("prompt_cache_hit_tokens") or tm.get("prompt_cache_hit_tokens") or 0),
    )
    leads = normalize_mining_leads(rep.get("next_mining_leads"))
    verdicts = list(rep.get("premise_verdicts") or [])
    verified_claims = list(rep.get("verified_claims") or [])
    payload: dict[str, Any] = dict(rep)
    payload.update(
        {
            "analysis_id": str(turn.get("analysis_id") or rep.get("analysis_id") or ""),
            "session_id": str(turn.get("session_id") or ""),
            "status": str(turn.get("status") or ""),
            "effort_tier": eff_effort,
            "prompt_cache_hit_tokens": cache_hit_tokens,
            "next_mining_leads": leads,
            "premise_verdicts": verdicts,
            "verified_claims": verified_claims,
            "turn_metrics": tm,
        }
    )
    return payload


class TurnResumeRequest(BaseModel):
    user_choice: str = ""
    slot_range: tuple[int, int] | None = None
    rb_range: tuple[int, int] | None = None


class FactMutationItem(BaseModel):
    op: Literal["upsert", "edit", "retract", "add", "update", "delete"]
    fact_id: str | None = None
    raw_text: str = ""
    fact_key: str | None = None
    entity_type: Literal["cell", "ue", "site", "dataset", "metric", "session"] = "cell"
    entity_id: str | None = None
    subject: str | None = None
    attribute: str | None = None
    value: Any = None
    unit: str = ""
    display_text: str = ""
    category: FactCategory = FactCategory.ENTITY_PROFILE


class MemoryFactsPatchRequest(BaseModel):
    """兼容单条 `{op, fact_id?, raw_text?, ...}` 与批量 `{mutations: [...]}` 两种载荷形态。"""

    mutations: list[FactMutationItem] | None = Field(default=None, max_length=20)
    op: Literal["upsert", "edit", "retract", "add", "update", "delete"] | None = None
    fact_id: str | None = None
    raw_text: str = ""
    fact_key: str | None = None
    entity_type: Literal["cell", "ue", "site", "dataset", "metric", "session"] = "cell"
    entity_id: str | None = None
    subject: str | None = None
    attribute: str | None = None
    value: Any = None
    unit: str = ""
    display_text: str = ""
    category: FactCategory = FactCategory.ENTITY_PROFILE


class PlanResetRequest(BaseModel):
    action: Literal["reset_focus", "new_plan", "switch_plan"] = "reset_focus"
    target_plan_id: str | None = None


class CrystallizePatchRequest(BaseModel):
    source_type: str = "l1_srs"
    field_name: str
    patch: dict[str, Any]
    actor: str = "HUMAN"
    dry_run: bool = False


def _serialize_plan_view(plan: InvestigationPlan) -> dict[str, Any]:
    raw = plan.model_dump(mode="json")
    raw["stage"] = plan.focus.stage.value
    raw["primary_intent"] = plan.focus.primary_intent.value
    raw["target_metrics"] = list(plan.focus.target_metrics)
    raw["target_cells"] = list(plan.focus.target_cells)
    raw["title"] = plan.title
    raw["problem_statement"] = plan.problem_statement
    raw["status"] = plan.status
    raw["conclusion_digest"] = plan.conclusion_digest
    raw["linked_plan_ids"] = list(plan.linked_plan_ids)
    raw["updated_at"] = plan.updated_at
    raw["focus"] = plan.focus.model_dump(mode="json")
    return raw


def _serialize_session_memory_view(mem: SessionWorkingMemory) -> dict[str, Any]:
    mem.background.rebuild_entity_profiles()
    facts_view: list[dict[str, Any]] = []
    for f in mem.background.domain_facts:
        fd = f.model_dump(mode="json")
        fd["entity_key"] = f"{f.entity_type}:{f.entity_id}"
        fd["subject"] = f.entity_id
        fd["raw_text"] = f.raw_statement or f.display_text
        fd["active"] = f.status == "ACTIVE"
        facts_view.append(fd)

    bg_view: dict[str, Any] = {
        "domain_facts": facts_view,
        "metric_definitions": [n.model_dump(mode="json") for n in mem.background.metric_definitions],
        "entity_profiles": dict(mem.background.entity_profiles),
        "scope_constraints": mem.background.scope_constraints.model_dump(mode="json"),
    }
    return {
        "schema_version": mem.schema_version,
        "session_id": mem.session_id,
        "memory_version": mem.memory_version,
        "mount_config_hash": mem.mount_config_hash,
        "last_valid_turn_id": mem.last_valid_turn_id,
        "subject_assertion": mem.background.compile_subject_assertion_summary(),
        "background_memory": bg_view,
        "background": bg_view,
        "active_plan": _serialize_plan_view(mem.active_plan) if mem.active_plan is not None else None,
        "archived_plans": [_serialize_plan_view(p) for p in mem.archived_plans],
        "updated_at": mem.updated_at,
    }


class _ImportJobStore:
    """线程安全的后台 ETL 导入任务状态仓库，支持实时进度上报、DuckDB 即时中断取消与临时目录清理。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._jobs: dict[str, dict[str, Any]] = {}
        self._tokens: dict[str, CancellationToken] = {}
        self._cleanup_dirs: dict[str, list[Path]] = {}

    @staticmethod
    def _now_hms() -> str:
        return dt.datetime.now().strftime("%H:%M:%S")

    def create(self, *, display_name: str | None, input_count: int) -> dict[str, Any]:
        job_id = f"imp_{uuid.uuid4().hex[:10]}"
        now = self._now_hms()
        job: dict[str, Any] = {
            "job_id": job_id,
            "status": "RUNNING",
            "stage": "QUEUED",
            "percent": 1,
            "display_name": display_name or "",
            "dataset_id": "",
            "total_files": input_count,
            "completed_files": 0,
            "current_file_index": 0,
            "current_file_name": "",
            "rows_scanned": 0,
            "valid_flow_rows": 0,
            "message": f"已创建导入任务（共 {input_count} 项输入），正在启动后台 ETL...",
            "files": [],
            "logs": [f"[{now}] 导入任务已创建（输入项: {input_count}）"],
            "result": None,
            "error": None,
            "created_at": now,
            "updated_at": now,
        }
        with self._lock:
            self._jobs[job_id] = job
            self._tokens[job_id] = CancellationToken()
            self._cleanup_dirs[job_id] = []
            return self._clone(job)

    def get_token(self, job_id: str) -> CancellationToken | None:
        with self._lock:
            return self._tokens.get(job_id)

    def register_cleanup_dir(self, job_id: str, path: Path) -> None:
        with self._lock:
            dirs = self._cleanup_dirs.get(job_id)
            if dirs is not None:
                dirs.append(path)

    def _cleanup_job_dirs(self, job_id: str) -> None:
        with self._lock:
            dirs = list(self._cleanup_dirs.pop(job_id, []))
        for d in dirs:
            shutil.rmtree(d, ignore_errors=True)

    def update(self, job_id: str, payload: dict[str, Any]) -> None:
        now = self._now_hms()
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or job["status"] in ("COMPLETED", "FAILED", "CANCELLED"):
                return
            for k in (
                "dataset_id",
                "display_name",
                "stage",
                "percent",
                "total_files",
                "completed_files",
                "current_file_index",
                "current_file_name",
                "rows_scanned",
                "valid_flow_rows",
                "message",
            ):
                if k in payload and payload[k] is not None:
                    if k == "stage" and job["status"] == "CANCELING":
                        continue
                    job[k] = payload[k]
            if "files" in payload and isinstance(payload["files"], list):
                job["files"] = [dict(f) for f in payload["files"]]
            msg = str(payload.get("message") or "").strip()
            if msg:
                line = f"[{now}] {msg}"
                if not job["logs"] or not job["logs"][-1].endswith(msg):
                    job["logs"].append(line)
                    if len(job["logs"]) > 80:
                        job["logs"] = job["logs"][-80:]
            job["updated_at"] = now

    def request_cancel(self, job_id: str, reason: str = "用户已手动取消导入任务") -> dict[str, Any] | None:
        now = self._now_hms()
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return None
            if job["status"] in ("COMPLETED", "FAILED", "CANCELLED"):
                return self._clone(job)
            tok = self._tokens.get(job_id)
            job["status"] = "CANCELING"
            job["stage"] = "CANCELING"
            job["message"] = "正在取消导入任务并中断后台处理..."
            job["logs"].append(f"[{now}] 收到取消指令：{reason}，正在立即中断后台任务并清理临时文件...")
            job["updated_at"] = now
            snap = self._clone(job)
        if tok is not None:
            tok.cancel(reason)
        return snap

    def mark_cancelled(self, job_id: str, reason: str = "用户已手动取消导入任务") -> None:
        now = self._now_hms()
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return
            job["status"] = "CANCELLED"
            job["stage"] = "CANCELLED"
            job["error"] = reason
            job["message"] = f"已取消：{reason}"
            job["logs"].append(f"[{now}] {job['message']}（临时与半成品文件已清理）")
            job["updated_at"] = now
            self._tokens.pop(job_id, None)
        self._cleanup_job_dirs(job_id)

    def cancel_by_dataset_id(self, dataset_id: str, reason: str = "数据集已被删除，终止后台导入") -> list[str]:
        with self._lock:
            target_ids = [
                jid
                for jid, job in self._jobs.items()
                if job.get("dataset_id") == dataset_id and job.get("status") in ("RUNNING", "CANCELING")
            ]
        for jid in target_ids:
            self.request_cancel(jid, reason=reason)
        return target_ids

    def complete(self, job_id: str, result: dict[str, Any]) -> None:
        now = self._now_hms()
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return
            job["status"] = "COMPLETED"
            job["stage"] = "COMPLETED"
            job["percent"] = 100
            job["result"] = result
            ds_obj = result.get("dataset") or {}
            ds_name = ds_obj.get("display_name") or job.get("display_name") or ""
            if result.get("l2_files_attached") is not None:
                job["message"] = (
                    f"L2 537 挂载成功：{ds_name}（{result.get('l2_files_attached', 0)} 份文件，"
                    f"共 {result.get('total_l2_rows', 0)} 行）"
                )
            elif result.get("l1_files_attached") is not None:
                job["message"] = (
                    f"L1 SRS 挂载成功：{ds_name}（{result.get('l1_files_attached', 0)} 份文件，"
                    f"有效流控行 {result.get('valid_flow_rows', 0)}）"
                )
            else:
                stypes = ds_obj.get("source_types") or []
                row_label = "有效行" if stypes == ["l2_537"] else "有效流控行"
                job["message"] = (
                    f"入库成功：{ds_name}（{result.get('files_ingested', 0)} 份文件，"
                    f"{row_label} {result.get('valid_flow_rows', 0)}）"
                )
            job["logs"].append(f"[{now}] {job['message']}")
            job["updated_at"] = now
            self._tokens.pop(job_id, None)
            self._cleanup_dirs.pop(job_id, None)

    def fail(self, job_id: str, error: str) -> None:
        now = self._now_hms()
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return
            job["status"] = "FAILED"
            job["stage"] = "FAILED"
            job["error"] = error
            job["message"] = f"导入失败：{error}"
            job["logs"].append(f"[{now}] 导入失败：{error}")
            job["updated_at"] = now
            self._tokens.pop(job_id, None)
            self._cleanup_dirs.pop(job_id, None)

    def get(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return self._clone(job) if job is not None else None

    def list_recent(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._jobs.values())[-limit:]
            return [self._clone(j) for j in reversed(items)]

    @staticmethod
    def _clone(job: dict[str, Any]) -> dict[str, Any]:
        c = dict(job)
        c["files"] = [dict(f) for f in job.get("files", [])]
        c["logs"] = list(job.get("logs", []))
        return c


class _UploadBatchStore:
    """线程安全的分片直写上传会话仓库：避免单次 GB 级 multipart 请求触发 Windows WinError 64 与双倍磁盘拷贝。"""

    def __init__(self, uploads_root: Path) -> None:
        self._lock = threading.Lock()
        self._uploads_root = uploads_root
        self._batches: dict[str, dict[str, Any]] = {}

    def create(
        self,
        *,
        display_name: str | None,
        description: str,
        scs_khz: int,
        file_count: int,
        target_dataset_id: str | None = None,
        attach_source_type: str | None = None,
    ) -> dict[str, Any]:
        batch_id = f"up_{uuid.uuid4().hex[:10]}"
        batch_dir = self._uploads_root / batch_id
        batch_dir.mkdir(parents=True, exist_ok=True)
        rec: dict[str, Any] = {
            "batch_id": batch_id,
            "batch_dir": str(batch_dir),
            "display_name": (display_name or "").strip() or None,
            "description": description.strip(),
            "scs_khz": int(scs_khz) or 30,
            "expected_file_count": int(file_count),
            "target_dataset_id": (target_dataset_id or "").strip() or None,
            "attach_source_type": (attach_source_type or "").strip().lower() or None,
            "files": {},  # file_index -> {"name": ..., "path": ..., "bytes_written": ...}
            "committed_job_id": None,
            "aborted": False,
        }
        with self._lock:
            self._batches[batch_id] = rec
            return {
                "batch_id": batch_id,
                "scs_khz": rec["scs_khz"],
                "target_dataset_id": rec["target_dataset_id"],
                "attach_source_type": rec["attach_source_type"],
            }

    def get(self, batch_id: str) -> dict[str, Any] | None:
        with self._lock:
            return self._batches.get(batch_id)

    def register_chunk(self, batch_id: str, file_index: int, safe_name: str, file_path: Path, end_offset: int) -> None:
        with self._lock:
            rec = self._batches.get(batch_id)
            if rec is None or rec.get("aborted"):
                return
            info = rec["files"].get(file_index) or {"name": safe_name, "path": str(file_path), "bytes_written": 0}
            info["bytes_written"] = max(int(info.get("bytes_written") or 0), int(end_offset))
            rec["files"][file_index] = info

    def mark_committed(self, batch_id: str, job_id: str) -> None:
        with self._lock:
            rec = self._batches.get(batch_id)
            if rec is not None:
                rec["committed_job_id"] = job_id

    def abort(self, batch_id: str) -> dict[str, Any] | None:
        with self._lock:
            rec = self._batches.get(batch_id)
            if rec is None:
                return None
            rec["aborted"] = True
            batch_dir = Path(rec["batch_dir"])
            committed_job_id = rec.get("committed_job_id")
        shutil.rmtree(batch_dir, ignore_errors=True)
        return {"batch_id": batch_id, "aborted": True, "committed_job_id": committed_job_id}


class _ActiveTurnStore:
    """线程安全的活跃诊断轮次取消注册表：支持用户点击“停止分析”毫秒级中断运行中的 DuckDB 查询与编排循环。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_session: dict[str, list[CancellationToken]] = {}

    def register(self, session_id: str) -> CancellationToken:
        tok = CancellationToken()
        with self._lock:
            self._by_session.setdefault(session_id, []).append(tok)
        return tok

    def unregister(self, session_id: str, tok: CancellationToken) -> None:
        with self._lock:
            lst = self._by_session.get(session_id)
            if lst and tok in lst:
                lst.remove(tok)
                if not lst:
                    self._by_session.pop(session_id, None)

    def cancel_session(self, session_id: str, reason: str = "用户已停止当前诊断分析") -> int:
        with self._lock:
            tokens = list(self._by_session.get(session_id) or [])
        for tok in tokens:
            tok.cancel(reason)
        return len(tokens)


def create_app(settings: AppSettings | None = None) -> FastAPI:
    cfg = settings or load_settings()
    rt = ToolRuntime(cfg)
    rt.db.recover_stale_ingesting_datasets()
    rt.db.recover_stale_running_turns()
    orchestrator = SRSOrchestrator(rt)
    import_jobs = _ImportJobStore()
    upload_batches = _UploadBatchStore(cfg.workspace_dir / "uploads")
    turn_hub = TurnExecutionHub(orchestrator, db=rt.db, logger=rt.logger)

    app = FastAPI(title="5G NR SRS Agent API", version="6.2.0")
    app.state.settings = cfg
    app.state.runtime = rt
    app.state.orchestrator = orchestrator
    app.state.import_jobs = import_jobs
    app.state.upload_batches = upload_batches
    app.state.turn_hub = turn_hub
    app.state.active_turns = turn_hub

    static_dir = Path(__file__).parent / "static"
    if static_dir.exists():
        app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @app.get("/", response_class=HTMLResponse)
    def index_page() -> str:
        idx = static_dir / "index.html"
        if idx.exists():
            return idx.read_text(encoding="utf-8")
        return "<h1>5G NR SRS Agent v6.2 API Running</h1>"

    def _launch_import_job(
        *,
        input_paths: list[str],
        display_name: str | None,
        description: str = "",
        tags: list[str] | None = None,
        scs_khz: int = 30,
        cleanup_dir: Path | None = None,
    ) -> dict[str, Any]:
        job = import_jobs.create(display_name=display_name, input_count=len(input_paths))
        job_id = job["job_id"]
        cancel_tok = import_jobs.get_token(job_id)
        if cleanup_dir is not None:
            import_jobs.register_cleanup_dir(job_id, cleanup_dir)

        def _worker() -> None:
            try:
                ds, results = ingest_dataset(
                    input_paths,
                    settings=cfg,
                    db=rt.db,
                    display_name=display_name,
                    description=description,
                    tags=tags or [],
                    scs_khz=scs_khz,
                    progress_callback=lambda ev: import_jobs.update(job_id, ev),
                    cancel_token=cancel_tok,
                )
                import_jobs.complete(
                    job_id,
                    {
                        "dataset": ds.model_dump(),
                        "files_ingested": len(results),
                        "valid_flow_rows": sum(r.valid_flow_rows for r in results),
                    },
                )
            except OperationCancelledError as exc:
                import_jobs.mark_cancelled(job_id, exc.reason)
            except Exception as exc:
                if cancel_tok is not None and cancel_tok.is_cancelled():
                    import_jobs.mark_cancelled(job_id, cancel_tok.reason)
                else:
                    import_jobs.fail(job_id, str(exc))

        t = threading.Thread(target=_worker, name=f"srs-import-{job_id}", daemon=True)
        t.start()
        return job

    def _launch_attach_l2_job(
        *,
        dataset_id: str,
        input_paths: list[str],
        scs_khz: int = 30,
        cleanup_dir: Path | None = None,
    ) -> dict[str, Any]:
        target_ds = rt.db.get_dataset(dataset_id)
        if target_ds is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        job = import_jobs.create(display_name=target_ds.display_name, input_count=len(input_paths))
        job_id = job["job_id"]
        cancel_tok = import_jobs.get_token(job_id)
        if cleanup_dir is not None:
            import_jobs.register_cleanup_dir(job_id, cleanup_dir)
        import_jobs.update(
            job_id,
            {
                "dataset_id": dataset_id,
                "display_name": target_ds.display_name,
                "stage": "QUEUED",
                "percent": 2,
                "message": f"已创建 L2 537 挂载任务（{len(input_paths)} 项输入 -> {target_ds.display_name}）...",
            },
        )

        def _worker() -> None:
            try:
                res = attach_l2_537_to_dataset(
                    input_paths,
                    settings=cfg,
                    db=rt.db,
                    dataset_id=dataset_id,
                    scs_khz=scs_khz,
                    progress_callback=lambda ev: import_jobs.update(job_id, ev),
                    cancel_token=cancel_tok,
                )
                ds_after = rt.db.get_dataset(dataset_id)
                total_rows = sum(int(r.get("total_rows") or 0) for r in res)
                import_jobs.complete(
                    job_id,
                    {
                        "dataset": ds_after.model_dump() if ds_after else target_ds.model_dump(),
                        "l2_files_attached": len(res),
                        "total_l2_rows": total_rows,
                        "files_ingested": len(res),
                        "valid_flow_rows": total_rows,
                    },
                )
            except OperationCancelledError as exc:
                import_jobs.mark_cancelled(job_id, exc.reason)
            except Exception as exc:
                if cancel_tok is not None and cancel_tok.is_cancelled():
                    import_jobs.mark_cancelled(job_id, cancel_tok.reason)
                else:
                    import_jobs.fail(job_id, str(exc))

        t = threading.Thread(target=_worker, name=f"l2-attach-{job_id}", daemon=True)
        t.start()
        return import_jobs.get(job_id) or job

    def _launch_attach_l1_job(
        *,
        dataset_id: str,
        input_paths: list[str],
        scs_khz: int = 30,
        workers: int | None = None,
        cleanup_dir: Path | None = None,
    ) -> dict[str, Any]:
        target_ds = rt.db.get_dataset(dataset_id)
        if target_ds is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        job = import_jobs.create(display_name=target_ds.display_name, input_count=len(input_paths))
        job_id = job["job_id"]
        cancel_tok = import_jobs.get_token(job_id)
        if cleanup_dir is not None:
            import_jobs.register_cleanup_dir(job_id, cleanup_dir)
        import_jobs.update(
            job_id,
            {
                "dataset_id": dataset_id,
                "display_name": target_ds.display_name,
                "stage": "QUEUED",
                "percent": 2,
                "message": f"已创建 L1 SRS 挂载任务（{len(input_paths)} 项输入 -> {target_ds.display_name}）...",
            },
        )

        def _worker() -> None:
            try:
                res = attach_l1_srs_to_dataset(
                    input_paths,
                    settings=cfg,
                    db=rt.db,
                    dataset_id=dataset_id,
                    scs_khz=scs_khz,
                    workers=workers,
                    progress_callback=lambda ev: import_jobs.update(job_id, ev),
                    cancel_token=cancel_tok,
                )
                ds_after = rt.db.get_dataset(dataset_id)
                total_rows = sum(int(r.get("total_rows") or 0) for r in res)
                valid_flow_rows = sum(int(r.get("valid_flow_rows") or 0) for r in res)
                import_jobs.complete(
                    job_id,
                    {
                        "dataset": ds_after.model_dump() if ds_after else target_ds.model_dump(),
                        "l1_files_attached": len(res),
                        "total_l1_rows": total_rows,
                        "files_ingested": len(res),
                        "valid_flow_rows": valid_flow_rows,
                    },
                )
            except OperationCancelledError as exc:
                import_jobs.mark_cancelled(job_id, exc.reason)
            except Exception as exc:
                if cancel_tok is not None and cancel_tok.is_cancelled():
                    import_jobs.mark_cancelled(job_id, cancel_tok.reason)
                else:
                    import_jobs.fail(job_id, str(exc))

        t = threading.Thread(target=_worker, name=f"l1-attach-{job_id}", daemon=True)
        t.start()
        return import_jobs.get(job_id) or job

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

    @app.post("/api/datasets/import-jobs")
    def start_import_job(req: DatasetIngestRequest) -> dict[str, Any]:
        """非阻塞启动后台多文件 ETL 入库任务，配合 GET /api/datasets/import-jobs/{job_id} 实时展示进度。"""
        if not req.input_paths:
            raise HTTPException(status_code=400, detail="请至少选择一个输入文件或目录")
        return _launch_import_job(
            input_paths=req.input_paths,
            display_name=req.display_name,
            description=req.description,
            tags=req.tags,
            scs_khz=req.scs_khz,
        )

    @app.post("/api/datasets/upload-sessions")
    def create_upload_session(req: UploadSessionCreateRequest) -> dict[str, Any]:
        """创建分片直写上传批次（适用于 10x200MB 等 GB 级多文件上传，彻底规避 Windows WinError 64 与双倍临时盘拷贝）。"""
        if req.target_dataset_id and rt.db.get_dataset(req.target_dataset_id) is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        return upload_batches.create(
            display_name=req.display_name,
            description=req.description,
            scs_khz=req.scs_khz,
            file_count=req.file_count,
            target_dataset_id=req.target_dataset_id,
            attach_source_type=req.attach_source_type,
        )

    @app.post("/api/datasets/upload-sessions/{batch_id}/chunks")
    async def upload_session_chunk(
        batch_id: str,
        request: Request,
        filename: str = Query(...),
        file_index: int = Query(0, ge=0),
        chunk_index: int = Query(0, ge=0),
        total_chunks: int = Query(1, ge=1),
        offset: int = Query(0, ge=0),
    ) -> dict[str, Any]:
        """按偏移量幂等直写单个原始二进制分片（支持失败单片重试不重复追加字节）。"""
        batch = upload_batches.get(batch_id)
        if batch is None:
            raise HTTPException(status_code=404, detail="上传批次不存在或已过期")
        if batch.get("aborted"):
            raise HTTPException(status_code=409, detail="该上传批次已被用户取消")
        if batch.get("committed_job_id"):
            raise HTTPException(status_code=409, detail="该上传批次已提交入库")

        safe_name = Path(filename or f"upload_{file_index}.csv").name
        batch_dir = Path(batch["batch_dir"])
        batch_dir.mkdir(parents=True, exist_ok=True)
        # 若同批次存在同名文件，按 file_index 防冲突；首文件保留原文件名便于展示
        dst = batch_dir / (safe_name if file_index == 0 or not (batch_dir / safe_name).exists() or chunk_index > 0 else f"{file_index}_{safe_name}")
        existing = (batch.get("files") or {}).get(file_index)
        if existing is not None:
            dst = Path(existing["path"])

        try:
            body_chunks: list[bytes] = []
            async for part in request.stream():
                if part:
                    body_chunks.append(part)
            payload = b"".join(body_chunks)

            def _write_at_offset(target: Path, data: bytes, pos: int, is_first: bool) -> int:
                mode = "wb" if (is_first and pos == 0 and not target.exists()) else ("r+b" if target.exists() else "wb")
                with target.open(mode) as fh:
                    fh.seek(pos)
                    fh.write(data)
                return pos + len(data)

            end_pos = await run_in_threadpool(_write_at_offset, dst, payload, offset, chunk_index == 0)
            upload_batches.register_chunk(batch_id, file_index, safe_name, dst, end_pos)
            return {
                "batch_id": batch_id,
                "file_index": file_index,
                "chunk_index": chunk_index,
                "total_chunks": total_chunks,
                "bytes_received": len(payload),
                "end_offset": end_pos,
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"分片写入失败 ({safe_name} #{chunk_index}): {exc}") from exc

    @app.delete("/api/datasets/upload-sessions/{batch_id}")
    def abort_upload_session(batch_id: str) -> dict[str, Any]:
        """用户取消正在进行中的分片上传：标记批次作废并立即清理磁盘上已写入的半成品分片，若已提交则一并取消后台 ETL。"""
        res = upload_batches.abort(batch_id)
        if res is None:
            raise HTTPException(status_code=404, detail="上传批次不存在")
        if res.get("committed_job_id"):
            import_jobs.request_cancel(str(res["committed_job_id"]), reason="用户取消了分片上传批次")
        return res

    @app.post("/api/datasets/upload-sessions/{batch_id}/commit")
    def commit_upload_session(batch_id: str) -> dict[str, Any]:
        """提交分片上传批次，毫秒级启动后台并发 ETL 并返回 job_id（幂等防重复提交）。"""
        batch = upload_batches.get(batch_id)
        if batch is None:
            raise HTTPException(status_code=404, detail="上传批次不存在")
        if batch.get("aborted"):
            raise HTTPException(status_code=409, detail="该上传批次已被用户取消")
        existing_jid = batch.get("committed_job_id")
        if existing_jid:
            job = import_jobs.get(existing_jid)
            if job is not None:
                return job

        files_dict = batch.get("files") or {}
        if not files_dict:
            raise HTTPException(status_code=400, detail="上传批次中没有任何已写入的文件")
        saved_paths = [files_dict[idx]["path"] for idx in sorted(files_dict.keys())]
        batch_dir = Path(batch["batch_dir"])
        target_ds_id = batch.get("target_dataset_id")
        if target_ds_id:
            attach_src = str(batch.get("attach_source_type") or "").strip().lower()
            use_l1 = attach_src == "l1_srs"
            if not attach_src:
                target_ds = rt.db.get_dataset(target_ds_id)
                if target_ds is not None and "l2_537" in target_ds.source_types and "l1_srs" not in target_ds.source_types:
                    from ..data.header_norm import classify_source_type_by_filename

                    inferred_types = {classify_source_type_by_filename(Path(p).name) for p in saved_paths}
                    if inferred_types == {"l1_srs"}:
                        use_l1 = True
            if use_l1:
                job = _launch_attach_l1_job(
                    dataset_id=target_ds_id,
                    input_paths=saved_paths,
                    scs_khz=int(batch.get("scs_khz") or 30),
                    cleanup_dir=batch_dir,
                )
            else:
                job = _launch_attach_l2_job(
                    dataset_id=target_ds_id,
                    input_paths=saved_paths,
                    scs_khz=int(batch.get("scs_khz") or 30),
                    cleanup_dir=batch_dir,
                )
        else:
            job = _launch_import_job(
                input_paths=saved_paths,
                display_name=batch.get("display_name"),
                description=batch.get("description") or "",
                scs_khz=int(batch.get("scs_khz") or 30),
                cleanup_dir=batch_dir,
            )
        upload_batches.mark_committed(batch_id, job["job_id"])
        return job

    @app.post("/api/datasets/upload-jobs")
    async def start_upload_import_job(
        files: list[UploadFile] = File(...),
        display_name: str = Form(""),
        description: str = Form(""),
        scs_khz: int = Form(30),
    ) -> dict[str, Any]:
        """非阻塞上传本地多文件并立即返回后台 ETL 任务 ID（兼容小文件直传；大文件推荐使用 upload-sessions 分片接口）。"""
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
                    while True:
                        buf = await f.read(4 * 1024 * 1024)
                        if not buf:
                            break
                        await run_in_threadpool(out.write, buf)
                await f.close()
                saved_paths.append(str(dst))
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"文件接收失败: {exc}") from exc

        return _launch_import_job(
            input_paths=saved_paths,
            display_name=display_name.strip() or None,
            description=description.strip(),
            scs_khz=scs_khz,
            cleanup_dir=batch_dir,
        )

    @app.get("/api/datasets/import-jobs")
    def list_import_jobs() -> list[dict[str, Any]]:
        return import_jobs.list_recent()

    @app.get("/api/datasets/import-jobs/{job_id}")
    def get_import_job(job_id: str) -> dict[str, Any]:
        job = import_jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="导入任务不存在")
        return job

    @app.post("/api/datasets/import-jobs/{job_id}/cancel")
    def cancel_import_job(job_id: str) -> dict[str, Any]:
        """立即中断正在进行的后台导入/挂载任务（含 DuckDB 原生 con.interrupt()）并触发半成品清理。"""
        job = import_jobs.request_cancel(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="导入任务不存在")
        return job

    @app.get("/api/fs/browse")
    def browse_filesystem(path: str = Query("")) -> dict[str, Any]:
        """可视化文件与文件夹浏览接口：支持本地目录与 Windows UNC/SMB 共享路径，按文件名前缀标注 NR_SRS / Dest_T537 分流类型。"""
        from ..data.header_norm import classify_source_type_by_filename
        from ..data.input_resolver import normalize_input_path

        try:
            target = normalize_input_path(path) if path.strip() else Path.cwd().resolve()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"无效路径: {exc}") from exc
        if not target.exists() or not target.is_dir():
            raise HTTPException(status_code=404, detail=f"目录不存在: {target}")

        allowed_exts = {".csv", ".zip", ".gz", ".tsv", ".txt"}
        entries: list[dict[str, Any]] = []
        l1_cnt = 0
        l2_cnt = 0
        try:
            for item in sorted(target.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
                if item.name.startswith("."):
                    continue
                if item.is_dir():
                    entries.append(
                        {"name": item.name, "path": str(item), "is_dir": True, "size_bytes": 0, "detected_source": ""}
                    )
                elif item.is_file() and item.suffix.lower() in allowed_exts:
                    try:
                        sz = item.stat().st_size
                    except OSError:
                        sz = 0
                    det = classify_source_type_by_filename(item.name) or ""
                    if det == "l1_srs":
                        l1_cnt += 1
                    elif det == "l2_537":
                        l2_cnt += 1
                    entries.append(
                        {
                            "name": item.name,
                            "path": str(item),
                            "is_dir": False,
                            "size_bytes": sz,
                            "detected_source": det,
                        }
                    )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=f"无目录读取权限: {exc}") from exc

        parent = str(target.parent) if target.parent != target else None
        return {
            "current_path": str(target),
            "parent_path": parent,
            "entries": entries,
            "dir_match_counts": {"l1_srs": l1_cnt, "l2_537": l2_cnt},
        }

    @app.post("/api/datasets/upload")
    async def upload_and_ingest_dataset(
        files: list[UploadFile] = File(...),
        display_name: str = Form(""),
        description: str = Form(""),
        scs_khz: int = Form(30),
    ) -> dict[str, Any]:
        """前端浏览器本地选文件/多文件直传入库（同步兼容接口，内部放线程池防止卡死事件循环）。"""
        if not files:
            raise HTTPException(status_code=400, detail="请至少选择一个 CSV/ZIP/GZ 文件")
        batch_dir = cfg.workspace_dir / "uploads" / f"up_{uuid.uuid4().hex[:10]}"
        batch_dir.mkdir(parents=True, exist_ok=True)
        saved_paths: list[str] = []
        try:
            for f in files:
                safe_name = Path(f.filename or f"upload_{len(saved_paths)}.csv").name
                dst = batch_dir / safe_name

                def _save_one(src_file: Any, target: Path) -> None:
                    with target.open("wb") as out:
                        shutil.copyfileobj(src_file, out)

                await run_in_threadpool(_save_one, f.file, dst)
                saved_paths.append(str(dst))
            ds, results = await run_in_threadpool(
                lambda: ingest_dataset(
                    saved_paths,
                    settings=cfg,
                    db=rt.db,
                    display_name=display_name.strip() or None,
                    description=description.strip(),
                    scs_khz=scs_khz,
                )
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

    @app.delete("/api/datasets/{dataset_id}")
    def delete_dataset_endpoint(dataset_id: str) -> dict[str, Any]:
        """删除数据集及其挂载关系与磁盘 Parquet 文件；若该数据集正在后台入库，先自动中断其导入任务。"""
        cancelled_jobs = import_jobs.cancel_by_dataset_id(dataset_id)
        existed = rt.db.delete_dataset(dataset_id)
        if not existed and not cancelled_jobs:
            raise HTTPException(status_code=404, detail="数据集不存在")
        shutil.rmtree(cfg.parquet_dir / dataset_id, ignore_errors=True)
        return {"dataset_id": dataset_id, "deleted": True, "cancelled_jobs": cancelled_jobs}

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

    @app.delete("/api/sessions/{session_id}")
    def delete_session_endpoint(session_id: str) -> dict[str, Any]:
        """删除诊断会话及其历史轮次；若会话中有正在运行的分析任务，先立即中断。"""
        cancelled_turns = turn_hub.cancel_session(session_id, reason="会话已被删除，终止诊断分析")
        if not rt.db.delete_session(session_id):
            raise HTTPException(status_code=404, detail="会话不存在")
        return {"session_id": session_id, "deleted": True, "cancelled_turns": cancelled_turns}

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

    # ---------------- v6.2 Working Memory & Investigation Plan APIs ----------------
    def _discover_session_known_cells(session_id: str) -> list[str]:
        sess = rt.db.get_session(session_id)
        if sess is None:
            return []
        enabled_ds = [m.dataset_id for m in sess.mounted_datasets if m.enabled]
        if not enabled_ds:
            return []
        try:
            with open_session_duckdb(rt.db, dataset_ids=enabled_ds, mounts=sess.mounted_datasets) as (con, info):
                if not info.get("has_l1_srs"):
                    return []
                rows = con.execute(
                    "SELECT DISTINCT cell_key FROM v_l1_srs_valid WHERE cell_key IS NOT NULL ORDER BY cell_key LIMIT 32"
                ).fetchall()
                return [str(r[0]) for r in rows if r and r[0]]
        except Exception:
            return []

    @app.get("/api/sessions/{session_id}/memory")
    def get_session_memory(session_id: str) -> dict[str, Any]:
        """获取会话四层工作记忆快照（M1 BackgroundMemory + M2 ActivePlan + M3 ArchivedPlans）。"""
        if rt.db.get_session(session_id) is None:
            raise HTTPException(status_code=404, detail="会话不存在")
        mem = rt.db.load_session_working_memory(session_id)
        return _serialize_session_memory_view(mem)

    @app.patch("/api/sessions/{session_id}/memory/facts")
    def patch_session_memory_facts(session_id: str, req: MemoryFactsPatchRequest) -> dict[str, Any]:
        """手动增/改（superseded_by 纠错链）/撤回背景事实（严禁清空或回归 active_plan.focus）。"""
        if rt.db.get_session(session_id) is None:
            raise HTTPException(status_code=404, detail="会话不存在")
        if turn_hub.has_active_turn(session_id):
            raise HTTPException(status_code=409, detail="当前会话正在执行诊断轮次，请等待完成或先停止分析")

        items: list[FactMutationItem] = []
        if req.mutations:
            items = list(req.mutations)
        elif req.op is not None:
            items = [
                FactMutationItem(
                    op=req.op,
                    fact_id=req.fact_id,
                    raw_text=req.raw_text,
                    fact_key=req.fact_key,
                    entity_type=req.entity_type,
                    entity_id=req.entity_id,
                    subject=req.subject,
                    attribute=req.attribute,
                    value=req.value,
                    unit=req.unit,
                    display_text=req.display_text,
                    category=req.category,
                )
            ]
        else:
            raise HTTPException(status_code=400, detail="请提供 op 或 mutations 列表")

        known_cells = _discover_session_known_cells(session_id)
        mem: SessionWorkingMemory | None = None
        try:
            for item in items:
                eff_entity_id = item.entity_id if item.entity_id is not None else item.subject
                mem = rt.db.patch_session_fact(
                    session_id,
                    item.op,
                    fact_id=item.fact_id,
                    raw_text=item.raw_text,
                    fact_key=item.fact_key,
                    entity_type=item.entity_type,
                    entity_id=eff_entity_id,
                    attribute=item.attribute,
                    value=item.value,
                    unit=item.unit,
                    display_text=item.display_text,
                    category=item.category,
                    known_cells=known_cells,
                    source="USER_UI_EDIT",
                )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        rt.logger.emit(
            "feedback",
            "memory_facts_patched",
            {
                "session_id": session_id,
                "actor": "HUMAN_UI",
                "mutation_count": len(items),
                "ops": [it.op for it in items],
            },
        )
        final_mem = mem if mem is not None else rt.db.load_session_working_memory(session_id)
        return _serialize_session_memory_view(final_mem)

    @app.post("/api/sessions/{session_id}/plan/reset")
    def reset_or_switch_plan(session_id: str, req: PlanResetRequest) -> dict[str, Any]:
        """显式重置当前焦点（保留 M1 背景事实）、新建调查计划或切换激活 M3 归档计划。"""
        if rt.db.get_session(session_id) is None:
            raise HTTPException(status_code=404, detail="会话不存在")
        if turn_hub.has_active_turn(session_id):
            raise HTTPException(status_code=409, detail="当前会话正在执行诊断轮次，请等待完成或先停止分析")
        try:
            mem = rt.db.reset_or_switch_session_plan(
                session_id,
                action=req.action,
                target_plan_id=req.target_plan_id,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        rt.logger.emit(
            "feedback",
            "session_plan_reset",
            {
                "session_id": session_id,
                "actor": "HUMAN_UI",
                "action": req.action,
                "target_plan_id": req.target_plan_id,
            },
        )
        return _serialize_session_memory_view(mem)

    # ---------------- Turns, SSE & HITL Resume ----------------
    @app.get("/api/sessions/{session_id}/turns")
    def get_session_turns(session_id: str) -> list[dict[str, Any]]:
        turns = rt.db.list_turns(session_id)
        return [
            _serialize_turn_view(
                t,
                turn_metrics=rt.db.get_turn_metrics(str(t.get("analysis_id") or "")),
                default_effort=cfg.default_effort_tier,
            )
            for t in turns
        ]

    @app.get("/api/turns/{analysis_id}")
    def get_turn_detail(analysis_id: str) -> dict[str, Any]:
        """获取单个诊断轮次的完整详情（含 effort_tier、prompt_cache_hit_tokens、next_mining_leads、premise_verdicts 与 Provenance 2.0）。"""
        turn = rt.db.get_turn(analysis_id)
        if turn is None:
            raise HTTPException(status_code=404, detail="轮次不存在")
        return _serialize_turn_view(
            turn,
            turn_metrics=rt.db.get_turn_metrics(analysis_id),
            default_effort=cfg.default_effort_tier,
            include_metrics=True,
        )

    @app.get("/api/turns/{analysis_id}/report")
    def get_turn_report(analysis_id: str) -> dict[str, Any]:
        """获取单个诊断轮次的报告详情（含 verified_claims Provenance 2.0、next_mining_leads、premise_verdicts 与缓存命中指标）。"""
        turn = rt.db.get_turn(analysis_id)
        if turn is None:
            raise HTTPException(status_code=404, detail="轮次不存在")
        return _serialize_turn_report_view(
            turn,
            turn_metrics=rt.db.get_turn_metrics(analysis_id),
            default_effort=cfg.default_effort_tier,
        )

    @app.post("/api/sessions/{session_id}/turns", response_model=None)
    def create_turn(
        session_id: str,
        req: TurnCreateRequest,
        mode: Literal["sync", "async"] = Query(default="sync"),
    ) -> dict[str, Any] | JSONResponse:
        turn_hub._orch = app.state.orchestrator
        eff_effort = normalize_effort_tier(req.effort_tier, default=cfg.default_effort_tier)
        try:
            if mode == "async":
                launch_payload = turn_hub.start_turn_async(
                    session_id=session_id,
                    question=req.question,
                    scope_override=req.scope,
                    parent_analysis_id=req.parent_analysis_id,
                    effort_tier=eff_effort,
                    explicit_shortcut=req.explicit_shortcut,
                )
                return JSONResponse(status_code=202, content=launch_payload)
            sync_res = turn_hub.run_turn_sync(
                session_id=session_id,
                question=req.question,
                scope_override=req.scope,
                parent_analysis_id=req.parent_analysis_id,
                effort_tier=eff_effort,
                explicit_shortcut=req.explicit_shortcut,
            )
            aid = str(sync_res.get("analysis_id") or "")
            tm = rt.db.get_turn_metrics(aid) if aid else None
            db_turn = rt.db.get_turn(aid) if aid else None
            if isinstance(db_turn, dict):
                sync_res.setdefault("prompt_cache_hit_tokens", db_turn.get("prompt_cache_hit_tokens", 0))
            return _serialize_turn_view(
                sync_res,
                turn_metrics=tm,
                default_effort=eff_effort,
            )
        except SessionTurnBusyError as exc:
            raise HTTPException(
                status_code=409,
                detail=f"当前会话已有正在运行的诊断轮次 ({exc.active_analysis_id})",
            ) from exc
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=500,
                detail=f"诊断执行异常: {mask_sensitive_text(str(exc))}",
            ) from exc

    @app.post("/api/sessions/{session_id}/cancel-turn")
    def cancel_session_turn(session_id: str) -> dict[str, Any]:
        """立即停止当前会话正在运行的诊断分析任务（同步触发 DuckDB 原生 con.interrupt()）。"""
        cnt = turn_hub.cancel_session(session_id)
        return {"session_id": session_id, "cancelled_count": cnt, "cancelled": cnt > 0}

    @app.post("/api/turns/{analysis_id}/cancel")
    def cancel_turn_by_id(analysis_id: str) -> dict[str, Any]:
        """按 analysis_id 停止指定运行中的诊断轮次（供异步模式 cancel_url 调用）。"""
        ok = turn_hub.cancel_turn(analysis_id)
        return {"analysis_id": analysis_id, "cancelled": ok, "cancelled_count": 1 if ok else 0}

    @app.get("/api/turns/{analysis_id}/events")
    def stream_turn_events(
        analysis_id: str,
        request: Request,
        after_seq: int | None = Query(default=None, ge=0),
    ) -> StreamingResponse:
        start_after = 0
        if after_seq is not None:
            start_after = int(after_seq)
        else:
            raw_last_id = (request.headers.get("last-event-id") or "").strip()
            if raw_last_id.isdigit():
                start_after = int(raw_last_id)

        sse_headers = {
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        }

        buf = turn_hub.get_buffer(analysis_id)
        if buf is not None:
            def _live_gen():
                cursor = start_after
                while True:
                    frames, is_eof = buf.read_after(cursor, timeout_s=15.0)
                    if frames:
                        for f in frames:
                            yield f.encode()
                        cursor = frames[-1].seq
                    elif not is_eof:
                        yield f": ping {dt.datetime.now(dt.timezone.utc).isoformat()}\n\n"
                    if is_eof:
                        break

            return StreamingResponse(_live_gen(), media_type="text/event-stream", headers=sse_headers)

        turn = rt.db.get_turn(analysis_id)
        if turn is None:
            raise HTTPException(status_code=404, detail="轮次不存在")

        all_cold = turn_hub.build_cold_replay_frames(
            turn,
            turn_metrics=rt.db.get_turn_metrics(analysis_id),
        )
        cold_frames = [f for f in all_cold if f.seq > start_after]

        def _cold_gen():
            for f in cold_frames:
                yield f.encode()

        return StreamingResponse(_cold_gen(), media_type="text/event-stream", headers=sse_headers)

    @app.post("/api/turns/{analysis_id}/resume", response_model=None)
    def resume_turn(
        analysis_id: str,
        req: TurnResumeRequest,
        mode: Literal["sync", "async"] = Query(default="sync"),
    ) -> dict[str, Any] | JSONResponse:
        turn_hub._orch = app.state.orchestrator
        try:
            if mode == "async":
                payload, status_code = turn_hub.start_resume_async(
                    analysis_id=analysis_id,
                    user_choice=req.user_choice,
                    slot_range=req.slot_range,
                    rb_range=req.rb_range,
                )
                return JSONResponse(status_code=status_code, content=payload)
            return turn_hub.resume_turn_sync(
                analysis_id=analysis_id,
                user_choice=req.user_choice,
                slot_range=req.slot_range,
                rb_range=req.rb_range,
            )
        except SessionTurnBusyError as exc:
            raise HTTPException(
                status_code=409,
                detail=f"当前会话已有正在运行的诊断轮次 ({exc.active_analysis_id})",
            ) from exc
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=500,
                detail=f"恢复执行异常: {mask_sensitive_text(str(exc))}",
            ) from exc

    # ---------------- Artifacts & Direct DuckDB Drilldown ----------------
    @app.get("/api/artifacts/{artifact_id}/spec")
    def get_artifact_spec(artifact_id: str) -> JSONResponse:
        spec = rt.load_chart_spec(artifact_id)
        if spec is None:
            raise HTTPException(status_code=404, detail="图表规约不存在")
        return JSONResponse(content=spec)

    @app.get("/api/artifacts/{artifact_id}/summary")
    def get_artifact_summary(artifact_id: str) -> JSONResponse:
        """返回任意冻结产物（如 joint_l1_l2_analysis）的结构化 summary_dict 供工作台前端直接渲染。"""
        art = rt.load_artifact(artifact_id)
        if art is None:
            raise HTTPException(status_code=404, detail="产物不存在")
        return JSONResponse(
            content={
                "artifact_id": art.artifact_id,
                "tool_name": art.tool_name,
                "evidence_type": art.evidence_type.value,
                "coverage_status": art.coverage_status,
                "brief_highlights": art.brief_highlights,
                "limitations": art.limitations,
                "summary": art.summary_dict,
            }
        )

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

    @app.post("/api/datasets/{dataset_id}/attach-l2-jobs")
    def start_attach_l2_job(dataset_id: str, req: AttachL2Request) -> dict[str, Any]:
        """非阻塞启动 L2 537 调度跟踪后台流式入库挂载任务，配合 GET /api/datasets/import-jobs/{job_id} 实时展示进度。"""
        if not req.input_paths:
            raise HTTPException(status_code=400, detail="请至少选择一个 L2 537 CSV 文件或目录")
        return _launch_attach_l2_job(
            dataset_id=dataset_id,
            input_paths=req.input_paths,
            scs_khz=req.scs_khz,
        )

    @app.post("/api/datasets/{dataset_id}/attach-l2")
    async def attach_l2_dataset(dataset_id: str, req: AttachL2Request) -> dict[str, Any]:
        """将 L2 537 调度跟踪 CSV 挂载入库至既有数据集，启用基于 AMBR 的联合对照分析。"""
        if rt.db.get_dataset(dataset_id) is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        try:
            res = await run_in_threadpool(
                lambda: attach_l2_537_to_dataset(
                    req.input_paths,
                    settings=cfg,
                    db=rt.db,
                    dataset_id=dataset_id,
                    scs_khz=req.scs_khz,
                )
            )
            ds = rt.db.get_dataset(dataset_id)
            return {
                "dataset": ds.model_dump() if ds else {"dataset_id": dataset_id},
                "l2_files_attached": len(res),
                "total_l2_rows": sum(int(r.get("total_rows") or 0) for r in res),
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/datasets/{dataset_id}/attach-l2-upload")
    async def attach_l2_dataset_upload(
        dataset_id: str,
        files: list[UploadFile] = File(...),
        scs_khz: int = Form(30),
    ) -> dict[str, Any]:
        """从工作台浏览器直接上传本地 L2 537 调度跟踪 CSV 并挂载至目标数据集。"""
        if rt.db.get_dataset(dataset_id) is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        if not files:
            raise HTTPException(status_code=400, detail="请至少选择一个 L2 537 CSV 文件")
        batch_dir = cfg.workspace_dir / "uploads" / f"l2_{uuid.uuid4().hex[:10]}"
        batch_dir.mkdir(parents=True, exist_ok=True)
        saved_paths: list[str] = []
        try:
            for f in files:
                safe_name = Path(f.filename or f"l2_537_{len(saved_paths)}.csv").name
                dst = batch_dir / safe_name
                with dst.open("wb") as out:
                    while True:
                        buf = await f.read(4 * 1024 * 1024)
                        if not buf:
                            break
                        await run_in_threadpool(out.write, buf)
                await f.close()
                saved_paths.append(str(dst))
            res = await run_in_threadpool(
                lambda: attach_l2_537_to_dataset(
                    saved_paths,
                    settings=cfg,
                    db=rt.db,
                    dataset_id=dataset_id,
                    scs_khz=scs_khz,
                )
            )
            ds = rt.db.get_dataset(dataset_id)
            return {
                "dataset": ds.model_dump() if ds else {"dataset_id": dataset_id},
                "l2_files_attached": len(res),
                "total_l2_rows": sum(int(r.get("total_rows") or 0) for r in res),
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/datasets/{dataset_id}/attach-l1-jobs")
    def start_attach_l1_job(dataset_id: str, req: AttachL1Request) -> dict[str, Any]:
        """UX-07：非阻塞启动 L1 SRS 后台无损入库挂载任务，配合 GET /api/datasets/import-jobs/{job_id} 实时展示进度。"""
        if not req.input_paths:
            raise HTTPException(status_code=400, detail="请至少选择一个 L1 SRS CSV 文件或目录")
        return _launch_attach_l1_job(
            dataset_id=dataset_id,
            input_paths=req.input_paths,
            scs_khz=req.scs_khz,
            workers=req.workers,
        )

    @app.post("/api/datasets/{dataset_id}/attach-l1")
    async def attach_l1_dataset(dataset_id: str, req: AttachL1Request) -> dict[str, Any]:
        """UX-07：将 L1 SRS CSV 挂载入库至既有数据集（如纯 L2 537 数据集），启用 L1×L2 联合分析。"""
        if rt.db.get_dataset(dataset_id) is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        try:
            res = await run_in_threadpool(
                lambda: attach_l1_srs_to_dataset(
                    req.input_paths,
                    settings=cfg,
                    db=rt.db,
                    dataset_id=dataset_id,
                    scs_khz=req.scs_khz,
                    workers=req.workers,
                )
            )
            ds = rt.db.get_dataset(dataset_id)
            return {
                "dataset": ds.model_dump() if ds else {"dataset_id": dataset_id},
                "l1_files_attached": len(res),
                "total_l1_rows": sum(int(r.get("total_rows") or 0) for r in res),
                "valid_flow_rows": sum(int(r.get("valid_flow_rows") or 0) for r in res),
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/datasets/{dataset_id}/attach-l1-upload")
    async def attach_l1_dataset_upload(
        dataset_id: str,
        files: list[UploadFile] = File(...),
        scs_khz: int = Form(30),
    ) -> dict[str, Any]:
        """UX-07：从工作台浏览器直接上传本地 L1 SRS CSV 并挂载至目标数据集。"""
        if rt.db.get_dataset(dataset_id) is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        if not files:
            raise HTTPException(status_code=400, detail="请至少选择一个 L1 SRS CSV 文件")
        batch_dir = cfg.workspace_dir / "uploads" / f"l1_{uuid.uuid4().hex[:10]}"
        batch_dir.mkdir(parents=True, exist_ok=True)
        saved_paths: list[str] = []
        try:
            for f in files:
                safe_name = Path(f.filename or f"l1_srs_{len(saved_paths)}.csv").name
                dst = batch_dir / safe_name
                with dst.open("wb") as out:
                    while True:
                        buf = await f.read(4 * 1024 * 1024)
                        if not buf:
                            break
                        await run_in_threadpool(out.write, buf)
                await f.close()
                saved_paths.append(str(dst))
            res = await run_in_threadpool(
                lambda: attach_l1_srs_to_dataset(
                    saved_paths,
                    settings=cfg,
                    db=rt.db,
                    dataset_id=dataset_id,
                    scs_khz=scs_khz,
                )
            )
            ds = rt.db.get_dataset(dataset_id)
            return {
                "dataset": ds.model_dump() if ds else {"dataset_id": dataset_id},
                "l1_files_attached": len(res),
                "total_l1_rows": sum(int(r.get("total_rows") or 0) for r in res),
                "valid_flow_rows": sum(int(r.get("valid_flow_rows") or 0) for r in res),
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/joint-analysis")
    async def run_joint_analysis_endpoint(req: JointAnalysisRequest) -> dict[str, Any]:
        """直接执行固化 5 步 L2 537 + L1 SRS 基于 AMBR 拉齐的联合对照分析，返回指标表与 5 组标准图表产物。"""
        if not req.dataset_ids:
            raise HTTPException(status_code=400, detail="请至少传入 1 个 dataset_id")
        try:
            summary_art, chart_arts = await run_in_threadpool(
                lambda: run_joint_ambr_analysis(
                    rt,
                    dataset_ids=req.dataset_ids,
                    feature_flag_field=req.feature_flag_field,
                    target_ambrs=req.target_ambrs,
                    max_ambr_charts=req.max_ambr_charts,
                )
            )
            return {
                "summary_artifact_id": summary_art.artifact_id,
                "highlights": summary_art.brief_highlights,
                "summary": summary_art.summary_dict,
                "limitations": summary_art.limitations,
                "charts": [
                    {
                        "artifact_id": c.artifact_id,
                        "title": c.summary_dict.get("title"),
                        "chart_tag": c.summary_dict.get("chart_tag"),
                        "ambr": c.summary_dict.get("ambr"),
                        "mark_line_count": c.summary_dict.get("mark_line_count", 0),
                        "spec_url": f"/api/artifacts/{c.artifact_id}/spec",
                        "export_html_url": f"/api/artifacts/{c.artifact_id}/export-html",
                    }
                    for c in chart_arts
                ],
            }
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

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
