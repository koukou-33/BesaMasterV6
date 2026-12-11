"""SQLite M:N 元数据与审计日志仓库（WAL 短连接模式，Windows 零锁）。"""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from ..schemas import (
    DatasetAsset,
    SessionDatasetMount,
    SessionRecord,
    safe_json_dumps,
)


def _now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


class MetadataDB:
    """管理 datasets / source_files / sessions / session_datasets / analysis_turns / etl_audit_logs / turn_metrics。"""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(str(self.db_path), timeout=30.0)
        con.row_factory = sqlite3.Row
        try:
            con.execute("PRAGMA journal_mode=WAL;")
            con.execute("PRAGMA foreign_keys=ON;")
            yield con
            con.commit()
        finally:
            con.close()

    def _init_schema(self) -> None:
        with self._conn() as con:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS datasets (
                    dataset_id TEXT PRIMARY KEY,
                    display_name TEXT NOT NULL,
                    description TEXT DEFAULT '',
                    tags_json TEXT DEFAULT '[]',
                    input_paths_json TEXT DEFAULT '[]',
                    source_types_json TEXT DEFAULT '["l1_srs"]',
                    scs_khz INTEGER DEFAULT 30,
                    status TEXT DEFAULT 'READY',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS source_files (
                    file_id TEXT NOT NULL,
                    dataset_id TEXT NOT NULL,
                    source_type TEXT DEFAULT 'l1_srs',
                    original_uri TEXT NOT NULL,
                    fingerprint TEXT DEFAULT '',
                    encoding TEXT DEFAULT 'utf-8-sig',
                    file_size_mb REAL DEFAULT 0.0,
                    total_rows INTEGER DEFAULT 0,
                    valid_flow_rows INTEGER DEFAULT 0,
                    short_rows INTEGER DEFAULT 0,
                    rejected_rows INTEGER DEFAULT 0,
                    cell_count INTEGER DEFAULT 0,
                    domain_count INTEGER DEFAULT 0,
                    segment_count INTEGER DEFAULT 0,
                    main_parquet TEXT DEFAULT '',
                    arrays_parquet TEXT DEFAULT '',
                    status TEXT DEFAULT 'READY',
                    error_message TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (dataset_id, file_id),
                    FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS sessions (
                    session_id TEXT PRIMARY KEY,
                    session_name TEXT NOT NULL,
                    category_tags_json TEXT DEFAULT '[]',
                    description TEXT DEFAULT '',
                    pinned INTEGER DEFAULT 0,
                    active_scope_json TEXT DEFAULT '{}',
                    subject_assertion TEXT,
                    status TEXT DEFAULT 'ACTIVE',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS session_datasets (
                    session_id TEXT NOT NULL,
                    dataset_id TEXT NOT NULL,
                    alias_in_session TEXT DEFAULT '',
                    role_arm TEXT DEFAULT 'UNASSIGNED',
                    enabled INTEGER DEFAULT 1,
                    mount_order INTEGER DEFAULT 0,
                    mounted_at TEXT NOT NULL,
                    PRIMARY KEY (session_id, dataset_id),
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE,
                    FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS analysis_turns (
                    analysis_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    parent_analysis_id TEXT,
                    question TEXT NOT NULL,
                    parsed_intent_json TEXT DEFAULT '{}',
                    status TEXT DEFAULT 'RUNNING',
                    stop_reason TEXT DEFAULT '',
                    error_code TEXT DEFAULT '',
                    error_message TEXT DEFAULT '',
                    mount_config_hash TEXT DEFAULT '',
                    checkpoint_json TEXT DEFAULT '{}',
                    report_json TEXT DEFAULT '{}',
                    artifacts_json TEXT DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    finished_at TEXT,
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS etl_audit_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trace_id TEXT NOT NULL,
                    dataset_id TEXT NOT NULL,
                    file_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS turn_metrics (
                    analysis_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    primary_intent TEXT,
                    total_steps INTEGER DEFAULT 0,
                    latency_ms REAL DEFAULT 0.0,
                    gate_rejections INTEGER DEFAULT 0,
                    cache_hits INTEGER DEFAULT 0,
                    output_mode TEXT DEFAULT '',
                    created_at TEXT NOT NULL
                );
                """
            )
            # 兼容既有 SQLite 库的平滑列迁移
            cols = {r["name"] for r in con.execute("PRAGMA table_info(analysis_turns)").fetchall()}
            if "artifacts_json" not in cols:
                con.execute("ALTER TABLE analysis_turns ADD COLUMN artifacts_json TEXT DEFAULT '[]'")

    # ---------------- Datasets ----------------
    def upsert_dataset(self, ds: DatasetAsset) -> DatasetAsset:
        now = _now_iso()
        with self._conn() as con:
            con.execute(
                """
                INSERT INTO datasets(dataset_id, display_name, description, tags_json, input_paths_json,
                                     source_types_json, scs_khz, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(dataset_id) DO UPDATE SET
                    display_name=excluded.display_name,
                    description=excluded.description,
                    tags_json=excluded.tags_json,
                    input_paths_json=excluded.input_paths_json,
                    source_types_json=excluded.source_types_json,
                    scs_khz=excluded.scs_khz,
                    status=excluded.status,
                    updated_at=excluded.updated_at
                """,
                (
                    ds.dataset_id,
                    ds.display_name,
                    ds.description,
                    safe_json_dumps(ds.tags),
                    safe_json_dumps(ds.input_paths),
                    safe_json_dumps(ds.source_types),
                    ds.scs_khz,
                    ds.status,
                    now,
                    now,
                ),
            )
        return ds

    def update_dataset(
        self,
        dataset_id: str,
        *,
        display_name: str | None = None,
        description: str | None = None,
        tags: list[str] | None = None,
        status: str | None = None,
    ) -> DatasetAsset | None:
        ds = self.get_dataset(dataset_id)
        if ds is None:
            return None
        upd = ds.model_copy(
            update={
                "display_name": display_name if display_name is not None else ds.display_name,
                "description": description if description is not None else ds.description,
                "tags": tags if tags is not None else ds.tags,
                "status": status if status is not None else ds.status,
            }
        )
        return self.upsert_dataset(upd)

    def get_dataset(self, dataset_id: str) -> DatasetAsset | None:
        with self._conn() as con:
            row = con.execute("SELECT * FROM datasets WHERE dataset_id = ?", (dataset_id,)).fetchone()
        if row is None:
            return None
        return DatasetAsset(
            dataset_id=row["dataset_id"],
            display_name=row["display_name"],
            description=row["description"],
            tags=json.loads(row["tags_json"] or "[]"),
            input_paths=json.loads(row["input_paths_json"] or "[]"),
            source_types=json.loads(row["source_types_json"] or '["l1_srs"]'),
            scs_khz=row["scs_khz"],
            status=row["status"],
        )

    def list_datasets(self) -> list[DatasetAsset]:
        with self._conn() as con:
            rows = con.execute("SELECT * FROM datasets ORDER BY updated_at DESC").fetchall()
        return [
            DatasetAsset(
                dataset_id=r["dataset_id"],
                display_name=r["display_name"],
                description=r["description"],
                tags=json.loads(r["tags_json"] or "[]"),
                input_paths=json.loads(r["input_paths_json"] or "[]"),
                source_types=json.loads(r["source_types_json"] or '["l1_srs"]'),
                scs_khz=r["scs_khz"],
                status=r["status"],
            )
            for r in rows
        ]

    def delete_dataset(self, dataset_id: str) -> bool:
        """删除数据集及其所有源文件记录与会话挂载关系，便于用户清理异常/失败/已取消数据集。"""
        with self._conn() as con:
            cur = con.execute("SELECT 1 FROM datasets WHERE dataset_id = ?", (dataset_id,)).fetchone()
            if cur is None:
                return False
            con.execute("DELETE FROM session_datasets WHERE dataset_id = ?", (dataset_id,))
            con.execute("DELETE FROM source_files WHERE dataset_id = ?", (dataset_id,))
            con.execute("DELETE FROM datasets WHERE dataset_id = ?", (dataset_id,))
        return True

    def delete_session(self, session_id: str) -> bool:
        """删除诊断会话及其挂载记录与历史轮次。"""
        with self._conn() as con:
            cur = con.execute("SELECT 1 FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
            if cur is None:
                return False
            con.execute("DELETE FROM session_datasets WHERE session_id = ?", (session_id,))
            con.execute("DELETE FROM analysis_turns WHERE session_id = ?", (session_id,))
            con.execute("DELETE FROM sessions WHERE session_id = ?", (session_id,))
        return True

    def recover_stale_ingesting_datasets(self) -> int:
        """服务重启自愈：将意外中断遗留的 INGESTING 僵尸数据集恢复为 PARTIAL_READY 或 FAILED，防止前端永久轮询。"""
        recovered = 0
        now = _now_iso()
        with self._conn() as con:
            rows = con.execute("SELECT dataset_id FROM datasets WHERE status = 'INGESTING'").fetchall()
            for r in rows:
                did = r["dataset_id"]
                ready_cnt = con.execute(
                    "SELECT COUNT(*) FROM source_files WHERE dataset_id = ? AND status = 'READY'",
                    (did,),
                ).fetchone()[0]
                new_status = "PARTIAL_READY" if int(ready_cnt or 0) > 0 else "FAILED"
                con.execute(
                    "UPDATE datasets SET status = ?, updated_at = ? WHERE dataset_id = ?",
                    (new_status, now, did),
                )
                recovered += 1
        return recovered

    def record_source_file(
        self,
        *,
        dataset_id: str,
        file_id: str,
        source_type: str,
        original_uri: str,
        fingerprint: str,
        encoding: str,
        file_size_mb: float,
        total_rows: int,
        valid_flow_rows: int,
        short_rows: int,
        rejected_rows: int,
        cell_count: int,
        domain_count: int,
        segment_count: int,
        main_parquet: str,
        arrays_parquet: str,
        status: str,
        error_message: str = "",
    ) -> None:
        with self._conn() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO source_files(
                    file_id, dataset_id, source_type, original_uri, fingerprint, encoding,
                    file_size_mb, total_rows, valid_flow_rows, short_rows, rejected_rows,
                    cell_count, domain_count, segment_count, main_parquet, arrays_parquet,
                    status, error_message, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    file_id,
                    dataset_id,
                    source_type.lower(),
                    original_uri,
                    fingerprint,
                    encoding,
                    file_size_mb,
                    total_rows,
                    valid_flow_rows,
                    short_rows,
                    rejected_rows,
                    cell_count,
                    domain_count,
                    segment_count,
                    main_parquet,
                    arrays_parquet,
                    status,
                    error_message,
                    _now_iso(),
                ),
            )

    def get_source_files(self, dataset_id: str, source_type: str | None = None) -> list[dict[str, Any]]:
        with self._conn() as con:
            if source_type:
                rows = con.execute(
                    "SELECT * FROM source_files WHERE dataset_id = ? AND source_type = ? ORDER BY created_at",
                    (dataset_id, source_type.lower()),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT * FROM source_files WHERE dataset_id = ? ORDER BY created_at",
                    (dataset_id,),
                ).fetchall()
        return [dict(r) for r in rows]

    def record_etl_audit(self, trace_id: str, dataset_id: str, file_id: str, payload: dict[str, Any]) -> None:
        with self._conn() as con:
            con.execute(
                "INSERT INTO etl_audit_logs(trace_id, dataset_id, file_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                (trace_id, dataset_id, file_id, safe_json_dumps(payload), _now_iso()),
            )

    # ---------------- Sessions & M:N Mounts ----------------
    def create_session(
        self,
        session_name: str,
        *,
        session_id: str | None = None,
        category_tags: list[str] | None = None,
        description: str = "",
        subject_assertion: str | None = None,
    ) -> SessionRecord:
        sid = session_id or f"sess_{uuid.uuid4().hex[:8]}"
        now = _now_iso()
        with self._conn() as con:
            con.execute(
                """
                INSERT INTO sessions(session_id, session_name, category_tags_json, description,
                                     pinned, active_scope_json, subject_assertion, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, 0, '{}', ?, 'ACTIVE', ?, ?)
                """,
                (sid, session_name, safe_json_dumps(category_tags or []), description, subject_assertion, now, now),
            )
        return self.get_session(sid)  # type: ignore[return-value]

    def update_session(
        self,
        session_id: str,
        *,
        session_name: str | None = None,
        category_tags: list[str] | None = None,
        description: str | None = None,
        pinned: bool | None = None,
        active_scope: dict[str, Any] | None = None,
        subject_assertion: str | None = None,
        status: str | None = None,
    ) -> SessionRecord | None:
        with self._conn() as con:
            row = con.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
            if row is None:
                return None
            con.execute(
                """
                UPDATE sessions SET
                    session_name = ?,
                    category_tags_json = ?,
                    description = ?,
                    pinned = ?,
                    active_scope_json = ?,
                    subject_assertion = ?,
                    status = ?,
                    updated_at = ?
                WHERE session_id = ?
                """,
                (
                    session_name if session_name is not None else row["session_name"],
                    safe_json_dumps(category_tags) if category_tags is not None else row["category_tags_json"],
                    description if description is not None else row["description"],
                    int(pinned) if pinned is not None else row["pinned"],
                    safe_json_dumps(active_scope) if active_scope is not None else row["active_scope_json"],
                    subject_assertion if subject_assertion is not None else row["subject_assertion"],
                    status if status is not None else row["status"],
                    _now_iso(),
                    session_id,
                ),
            )
        return self.get_session(session_id)

    def get_session(self, session_id: str) -> SessionRecord | None:
        with self._conn() as con:
            row = con.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
            if row is None:
                return None
            mrows = con.execute(
                "SELECT * FROM session_datasets WHERE session_id = ? ORDER BY mount_order, mounted_at",
                (session_id,),
            ).fetchall()
        mounts = [
            SessionDatasetMount(
                session_id=m["session_id"],
                dataset_id=m["dataset_id"],
                alias_in_session=m["alias_in_session"],
                role_arm=m["role_arm"],
                enabled=bool(m["enabled"]),
                mount_order=m["mount_order"],
            )
            for m in mrows
        ]
        return SessionRecord(
            session_id=row["session_id"],
            session_name=row["session_name"],
            category_tags=json.loads(row["category_tags_json"] or "[]"),
            description=row["description"],
            pinned=bool(row["pinned"]),
            subject_assertion=row["subject_assertion"],
            status=row["status"],
            mounted_datasets=mounts,
        )

    def get_session_scope(self, session_id: str) -> dict[str, Any]:
        with self._conn() as con:
            row = con.execute("SELECT active_scope_json FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
        if row is None:
            return {}
        return json.loads(row["active_scope_json"] or "{}")

    def list_sessions(self) -> list[SessionRecord]:
        with self._conn() as con:
            rows = con.execute("SELECT session_id FROM sessions ORDER BY pinned DESC, updated_at DESC").fetchall()
        return [s for r in rows if (s := self.get_session(r["session_id"])) is not None]

    def mount_dataset(self, mount: SessionDatasetMount) -> SessionDatasetMount:
        with self._conn() as con:
            con.execute(
                """
                INSERT INTO session_datasets(session_id, dataset_id, alias_in_session, role_arm, enabled, mount_order, mounted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id, dataset_id) DO UPDATE SET
                    alias_in_session=excluded.alias_in_session,
                    role_arm=excluded.role_arm,
                    enabled=excluded.enabled,
                    mount_order=excluded.mount_order
                """,
                (
                    mount.session_id,
                    mount.dataset_id,
                    mount.alias_in_session,
                    mount.role_arm,
                    int(mount.enabled),
                    mount.mount_order,
                    _now_iso(),
                ),
            )
        return mount

    def unmount_dataset(self, session_id: str, dataset_id: str) -> None:
        with self._conn() as con:
            con.execute(
                "DELETE FROM session_datasets WHERE session_id = ? AND dataset_id = ?",
                (session_id, dataset_id),
            )

    # ---------------- Analysis Turns & Metrics ----------------
    def save_turn(
        self,
        *,
        analysis_id: str,
        session_id: str,
        parent_analysis_id: str | None,
        question: str,
        parsed_intent: dict[str, Any],
        status: str,
        stop_reason: str = "",
        mount_config_hash: str = "",
        checkpoint: dict[str, Any] | None = None,
        report: dict[str, Any] | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        error_code: str = "",
        error_message: str = "",
    ) -> None:
        now = _now_iso()
        finished = now if status in ("COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET", "FAILED", "CANCELLED") else None
        with self._conn() as con:
            con.execute(
                """
                INSERT INTO analysis_turns(
                    analysis_id, session_id, parent_analysis_id, question, parsed_intent_json,
                    status, stop_reason, error_code, error_message, mount_config_hash,
                    checkpoint_json, report_json, artifacts_json, created_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(analysis_id) DO UPDATE SET
                    parsed_intent_json=excluded.parsed_intent_json,
                    status=excluded.status,
                    stop_reason=excluded.stop_reason,
                    error_code=excluded.error_code,
                    error_message=excluded.error_message,
                    mount_config_hash=excluded.mount_config_hash,
                    checkpoint_json=excluded.checkpoint_json,
                    report_json=excluded.report_json,
                    artifacts_json=excluded.artifacts_json,
                    finished_at=excluded.finished_at
                """,
                (
                    analysis_id,
                    session_id,
                    parent_analysis_id,
                    question,
                    safe_json_dumps(parsed_intent),
                    status,
                    stop_reason,
                    error_code,
                    error_message,
                    mount_config_hash,
                    safe_json_dumps(checkpoint or {}),
                    safe_json_dumps(report or {}),
                    safe_json_dumps(artifacts or []),
                    now,
                    finished,
                ),
            )

    def get_turn(self, analysis_id: str) -> dict[str, Any] | None:
        with self._conn() as con:
            row = con.execute("SELECT * FROM analysis_turns WHERE analysis_id = ?", (analysis_id,)).fetchone()
        if row is None:
            return None
        d = dict(row)
        d["parsed_intent"] = json.loads(d.pop("parsed_intent_json") or "{}")
        d["checkpoint"] = json.loads(d.pop("checkpoint_json") or "{}")
        d["report"] = json.loads(d.pop("report_json") or "{}")
        d["artifacts"] = json.loads(d.pop("artifacts_json", "[]") or "[]")
        return d

    def list_turns(self, session_id: str) -> list[dict[str, Any]]:
        with self._conn() as con:
            rows = con.execute(
                "SELECT * FROM analysis_turns WHERE session_id = ? ORDER BY created_at ASC",
                (session_id,),
            ).fetchall()
        out = []
        for row in rows:
            d = dict(row)
            d["parsed_intent"] = json.loads(d.pop("parsed_intent_json") or "{}")
            d["checkpoint"] = json.loads(d.pop("checkpoint_json") or "{}")
            d["report"] = json.loads(d.pop("report_json") or "{}")
            d["artifacts"] = json.loads(d.pop("artifacts_json", "[]") or "[]")
            out.append(d)
        return out

    def record_turn_metrics(
        self,
        *,
        analysis_id: str,
        session_id: str,
        primary_intent: str,
        total_steps: int,
        latency_ms: float,
        gate_rejections: int,
        cache_hits: int,
        output_mode: str,
    ) -> None:
        with self._conn() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO turn_metrics(
                    analysis_id, session_id, primary_intent, total_steps,
                    latency_ms, gate_rejections, cache_hits, output_mode, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    analysis_id,
                    session_id,
                    primary_intent,
                    total_steps,
                    latency_ms,
                    gate_rejections,
                    cache_hits,
                    output_mode,
                    _now_iso(),
                ),
            )

    def get_metrics_summary(self) -> dict[str, Any]:
        with self._conn() as con:
            etl_cnt = con.execute("SELECT COUNT(*) FROM etl_audit_logs").fetchone()[0]
            tm = con.execute(
                """
                SELECT COUNT(*), AVG(total_steps), AVG(latency_ms), SUM(gate_rejections), SUM(cache_hits)
                FROM turn_metrics
                """
            ).fetchone()
        return {
            "etl_file_runs": int(etl_cnt or 0),
            "total_turns": int(tm[0] or 0),
            "avg_steps": round(float(tm[1] or 0.0), 2),
            "avg_latency_ms": round(float(tm[2] or 0.0), 1),
            "total_gate_rejections": int(tm[3] or 0),
            "total_cache_hits": int(tm[4] or 0),
        }
