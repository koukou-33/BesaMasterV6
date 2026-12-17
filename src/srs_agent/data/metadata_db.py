"""SQLite M:N 元数据与审计日志仓库（WAL 短连接模式，Windows 零锁）。"""

from __future__ import annotations

import datetime as dt
import json
import re
import sqlite3
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Literal

from ..agent.memory import (
    DEFAULT_PLAYBOOK_BY_INTENT,
    VALID_MEMORY_TURN_STATUSES,
    artifact_to_index_entry,
    build_topic_signature,
    is_valid_memory_commit_status,
    normalize_incoming_fact,
    parse_fact_from_raw_text,
    refresh_hypothesis_physics_alignment,
    reset_or_switch_plan_in_memory,
    sync_legacy_subject_assertion_into_memory,
)
from ..schemas import (
    DatasetAsset,
    DomainFact,
    DrillLevel,
    EvidenceType,
    FactCategory,
    FocusFrame,
    InvestigationPlan,
    InvestigationStage,
    PrimaryIntent,
    ScopeFilter,
    SessionDatasetMount,
    SessionRecord,
    SessionWorkingMemory,
    compute_mount_config_hash,
    compute_scope_hash,
    safe_json_dumps,
)


def _now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _migrate_v62_columns(con: sqlite3.Connection) -> None:
    """在 MetadataDB._init_schema() 尾部调用的幂等列迁移，100% 兼容存量 v6.0/v6.1 srs_agent.sqlite。"""
    table_migrations: dict[str, list[tuple[str, str]]] = {
        "sessions": [
            ("working_memory_json", "TEXT DEFAULT '{}'"),
            ("active_plan_id", "TEXT DEFAULT NULL"),
            ("memory_version", "INTEGER DEFAULT 0"),
        ],
        "analysis_turns": [
            ("artifacts_json", "TEXT DEFAULT '[]'"),
            ("plan_id", "TEXT DEFAULT NULL"),
            ("plan_action", "TEXT DEFAULT ''"),
            ("memory_version_after", "INTEGER DEFAULT 0"),
            ("reused_artifact_ids_json", "TEXT DEFAULT '[]'"),
            ("causal_context_json", "TEXT DEFAULT '{}'"),
        ],
        "turn_metrics": [
            ("plan_id", "TEXT DEFAULT ''"),
            ("plan_action", "TEXT DEFAULT ''"),
            ("reused_artifact_cnt", "INTEGER DEFAULT 0"),
            ("gate_loopbacks", "INTEGER DEFAULT 0"),
            ("verifier_repairs", "INTEGER DEFAULT 0"),
            ("llm_calls", "INTEGER DEFAULT 0"),
            ("llm_tokens_in", "INTEGER DEFAULT 0"),
            ("llm_tokens_out", "INTEGER DEFAULT 0"),
            ("turn_status", "TEXT DEFAULT 'COMPLETED'"),
        ],
        "investigation_plans": [
            ("conclusion_digest", "TEXT DEFAULT ''"),
            ("linked_plan_ids_json", "TEXT DEFAULT '[]'"),
        ],
    }
    for table, additions in table_migrations.items():
        existing_cols = {r["name"] for r in con.execute(f"PRAGMA table_info({table})").fetchall()}
        if not existing_cols:
            continue
        for col_name, col_ddl in additions:
            if col_name not in existing_cols:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_ddl}")


def _migrate_v70_columns(con: sqlite3.Connection) -> None:
    """在 MetadataDB._init_schema() 尾部调用的 v7.0-Lean 幂等列迁移，100% 兼容存量 v6.0~v6.2 srs_agent.sqlite。"""
    table_migrations: dict[str, list[tuple[str, str]]] = {
        "analysis_turns": [
            ("effort_tier", "TEXT DEFAULT 'STANDARD'"),
            ("prompt_cache_hit_tokens", "INTEGER DEFAULT 0"),
        ],
        "turn_metrics": [
            ("prompt_cache_hit_tokens", "INTEGER DEFAULT 0"),
            ("effort_tier", "TEXT DEFAULT 'STANDARD'"),
        ],
    }
    for table, additions in table_migrations.items():
        existing_cols = {r["name"] for r in con.execute(f"PRAGMA table_info({table})").fetchall()}
        if not existing_cols:
            continue
        for col_name, col_ddl in additions:
            if col_name not in existing_cols:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_ddl}")


class MetadataDB:
    """管理 datasets / source_files / sessions / session_datasets / session_facts / investigation_plans / analysis_turns / etl_audit_logs / turn_metrics。"""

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
            con.execute("PRAGMA synchronous=NORMAL;")
            con.execute("PRAGMA busy_timeout=30000;")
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
                    working_memory_json TEXT DEFAULT '{}',
                    active_plan_id TEXT DEFAULT NULL,
                    memory_version INTEGER DEFAULT 0,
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

                CREATE TABLE IF NOT EXISTS session_facts (
                    session_id TEXT NOT NULL,
                    fact_id TEXT NOT NULL,
                    fact_key TEXT NOT NULL,
                    category TEXT NOT NULL DEFAULT 'ENTITY_PROFILE',
                    entity_type TEXT NOT NULL DEFAULT 'cell',
                    entity_id TEXT NOT NULL DEFAULT 'global',
                    attribute TEXT NOT NULL,
                    value_json TEXT NOT NULL,
                    unit TEXT DEFAULT '',
                    display_text TEXT DEFAULT '',
                    normalized_meta_json TEXT DEFAULT '{}',
                    raw_statement TEXT DEFAULT '',
                    physical_implication TEXT DEFAULT '',
                    source TEXT DEFAULT 'USER_DIALOG',
                    source_turn_id TEXT,
                    confirmed_turn_ids_json TEXT DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'ACTIVE',
                    superseded_by TEXT,
                    confidence REAL DEFAULT 1.0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (session_id, fact_id),
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_session_facts_lookup
                    ON session_facts(session_id, status, fact_key);

                CREATE TABLE IF NOT EXISTS investigation_plans (
                    plan_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    topic_signature TEXT DEFAULT '',
                    problem_statement TEXT NOT NULL,
                    root_question TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'ACTIVE',
                    stage TEXT NOT NULL DEFAULT 'OBSERVE',
                    primary_intent TEXT NOT NULL,
                    focus_frame_json TEXT NOT NULL DEFAULT '{}',
                    plan_steps_json TEXT NOT NULL DEFAULT '[]',
                    hypothesis_ledger_json TEXT NOT NULL DEFAULT '[]',
                    artifact_index_json TEXT NOT NULL DEFAULT '[]',
                    key_conclusions_json TEXT NOT NULL DEFAULT '[]',
                    conclusion_digest TEXT DEFAULT '',
                    linked_plan_ids_json TEXT DEFAULT '[]',
                    turn_ids_json TEXT NOT NULL DEFAULT '[]',
                    created_at_turn_id TEXT,
                    updated_at_turn_id TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_investigation_plans_session
                    ON investigation_plans(session_id, status, updated_at DESC);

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
                    plan_id TEXT DEFAULT NULL,
                    plan_action TEXT DEFAULT '',
                    memory_version_after INTEGER DEFAULT 0,
                    reused_artifact_ids_json TEXT DEFAULT '[]',
                    causal_context_json TEXT DEFAULT '{}',
                    effort_tier TEXT DEFAULT 'STANDARD',
                    prompt_cache_hit_tokens INTEGER DEFAULT 0,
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
                    plan_id TEXT DEFAULT '',
                    plan_action TEXT DEFAULT '',
                    total_steps INTEGER DEFAULT 0,
                    reused_artifact_cnt INTEGER DEFAULT 0,
                    latency_ms REAL DEFAULT 0.0,
                    gate_rejections INTEGER DEFAULT 0,
                    gate_loopbacks INTEGER DEFAULT 0,
                    verifier_repairs INTEGER DEFAULT 0,
                    cache_hits INTEGER DEFAULT 0,
                    llm_calls INTEGER DEFAULT 0,
                    llm_tokens_in INTEGER DEFAULT 0,
                    llm_tokens_out INTEGER DEFAULT 0,
                    prompt_cache_hit_tokens INTEGER DEFAULT 0,
                    effort_tier TEXT DEFAULT 'STANDARD',
                    turn_status TEXT DEFAULT 'COMPLETED',
                    output_mode TEXT DEFAULT '',
                    created_at TEXT NOT NULL
                );
                """
            )
            _migrate_v62_columns(con)
            _migrate_v70_columns(con)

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
        """删除诊断会话及其挂载记录、背景事实、调查计划与历史轮次。"""
        with self._conn() as con:
            cur = con.execute("SELECT 1 FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
            if cur is None:
                return False
            con.execute("DELETE FROM session_facts WHERE session_id = ?", (session_id,))
            con.execute("DELETE FROM investigation_plans WHERE session_id = ?", (session_id,))
            con.execute("DELETE FROM turn_metrics WHERE session_id = ?", (session_id,))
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
    @staticmethod
    def _deserialize_turn_row(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["parsed_intent"] = json.loads(d.pop("parsed_intent_json", "{}") or "{}")
        d["checkpoint"] = json.loads(d.pop("checkpoint_json", "{}") or "{}")
        d["report"] = json.loads(d.pop("report_json", "{}") or "{}")
        d["artifacts"] = json.loads(d.pop("artifacts_json", "[]") or "[]")
        if "reused_artifact_ids_json" in d:
            d["reused_artifact_ids"] = json.loads(d.pop("reused_artifact_ids_json") or "[]")
        else:
            d["reused_artifact_ids"] = []
        if "causal_context_json" in d:
            d["causal_context"] = json.loads(d.pop("causal_context_json") or "{}")
        else:
            d["causal_context"] = {}
        d["effort_tier"] = str(d.get("effort_tier") or "STANDARD")
        d["prompt_cache_hit_tokens"] = int(d.get("prompt_cache_hit_tokens") or 0)
        return d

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
        plan_id: str | None = None,
        plan_action: str = "",
        memory_version_after: int = 0,
        reused_artifact_ids: list[str] | None = None,
        causal_context: dict[str, Any] | None = None,
        effort_tier: str | None = None,
        prompt_cache_hit_tokens: int | None = None,
    ) -> None:
        now = _now_iso()
        finished = now if status in ("COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET", "FAILED", "CANCELLED") else None
        effort_tier_provided = 1 if (effort_tier is not None and str(effort_tier).strip() != "") else 0
        norm_effort_tier = str(effort_tier).strip().upper() if effort_tier_provided else "STANDARD"
        cache_tokens_provided = 1 if prompt_cache_hit_tokens is not None else 0
        eff_cache_tokens = max(0, int(prompt_cache_hit_tokens or 0))
        with self._conn() as con:
            con.execute(
                """
                INSERT INTO analysis_turns(
                    analysis_id, session_id, parent_analysis_id, question, parsed_intent_json,
                    status, stop_reason, error_code, error_message, mount_config_hash,
                    checkpoint_json, report_json, artifacts_json,
                    plan_id, plan_action, memory_version_after, reused_artifact_ids_json, causal_context_json,
                    effort_tier, prompt_cache_hit_tokens,
                    created_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    plan_id=COALESCE(excluded.plan_id, analysis_turns.plan_id),
                    plan_action=CASE WHEN excluded.plan_action != '' THEN excluded.plan_action ELSE analysis_turns.plan_action END,
                    memory_version_after=CASE WHEN excluded.memory_version_after > 0 THEN excluded.memory_version_after ELSE analysis_turns.memory_version_after END,
                    reused_artifact_ids_json=excluded.reused_artifact_ids_json,
                    causal_context_json=excluded.causal_context_json,
                    effort_tier=CASE WHEN ? THEN excluded.effort_tier ELSE analysis_turns.effort_tier END,
                    prompt_cache_hit_tokens=CASE WHEN ? THEN excluded.prompt_cache_hit_tokens ELSE analysis_turns.prompt_cache_hit_tokens END,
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
                    plan_id,
                    plan_action,
                    int(memory_version_after or 0),
                    safe_json_dumps(reused_artifact_ids or []),
                    safe_json_dumps(causal_context or {}),
                    norm_effort_tier,
                    eff_cache_tokens,
                    now,
                    finished,
                    effort_tier_provided,
                    cache_tokens_provided,
                ),
            )

    def get_turn(self, analysis_id: str) -> dict[str, Any] | None:
        with self._conn() as con:
            row = con.execute("SELECT * FROM analysis_turns WHERE analysis_id = ?", (analysis_id,)).fetchone()
        if row is None:
            return None
        return self._deserialize_turn_row(row)

    def list_turns(self, session_id: str) -> list[dict[str, Any]]:
        with self._conn() as con:
            rows = con.execute(
                "SELECT * FROM analysis_turns WHERE session_id = ? ORDER BY created_at ASC",
                (session_id,),
            ).fetchall()
        return [self._deserialize_turn_row(row) for row in rows]

    def list_valid_turns(self, session_id: str) -> list[dict[str, Any]]:
        """仅检索合法业务终态轮次（COMPLETED / COMPLETED_FACT_ONLY / PARTIAL_BUDGET），
        彻底跳过 RUNNING / WAITING_HITL / CANCELLED / FAILED 脏轮次。
        """
        placeholders = ",".join("?" for _ in VALID_MEMORY_TURN_STATUSES)
        with self._conn() as con:
            rows = con.execute(
                f"SELECT * FROM analysis_turns WHERE session_id = ? AND status IN ({placeholders}) ORDER BY created_at ASC",
                (session_id, *VALID_MEMORY_TURN_STATUSES),
            ).fetchall()
        return [self._deserialize_turn_row(row) for row in rows]

    def recover_stale_running_turns(self) -> int:
        """服务重启自愈：将异常中断遗留的 RUNNING 僵尸轮次收敛为 FAILED (STALE_SERVER_RESTART)，
        保留 WAITING_HITL 合法挂起检查点不受影响。
        """
        now = _now_iso()
        with self._conn() as con:
            cur = con.execute(
                """
                UPDATE analysis_turns
                SET status = 'FAILED',
                    stop_reason = 'STALE_SERVER_RESTART',
                    error_code = 'STALE_SERVER_RESTART',
                    error_message = '服务重启时检测到未完成遗留轮次，已自动收敛为失败状态',
                    finished_at = ?
                WHERE status = 'RUNNING'
                """,
                (now,),
            )
            return int(cur.rowcount or 0)

    def save_turn_metrics(
        self,
        *,
        analysis_id: str,
        session_id: str,
        primary_intent: str = "",
        total_steps: int = 0,
        latency_ms: float = 0.0,
        gate_rejections: int | None = None,
        cache_hits: int = 0,
        output_mode: str = "",
        plan_id: str = "",
        plan_action: str = "",
        reused_artifact_cnt: int = 0,
        gate_loopbacks: int = 0,
        verifier_repairs: int = 0,
        llm_calls: int = 0,
        llm_tokens_in: int = 0,
        llm_tokens_out: int = 0,
        prompt_cache_hit_tokens: int = 0,
        effort_tier: str = "STANDARD",
        turn_status: str = "COMPLETED",
    ) -> None:
        eff_gate_rejections = int(gate_rejections if gate_rejections is not None else gate_loopbacks)
        eff_gate_loopbacks = int(gate_loopbacks if gate_loopbacks > 0 or gate_rejections is None else eff_gate_rejections)
        norm_effort_tier = str(effort_tier or "STANDARD").strip().upper() or "STANDARD"
        with self._conn() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO turn_metrics(
                    analysis_id, session_id, primary_intent, plan_id, plan_action,
                    total_steps, reused_artifact_cnt, latency_ms,
                    gate_rejections, gate_loopbacks, verifier_repairs, cache_hits,
                    llm_calls, llm_tokens_in, llm_tokens_out,
                    prompt_cache_hit_tokens, effort_tier,
                    turn_status, output_mode, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    analysis_id,
                    session_id,
                    primary_intent,
                    plan_id,
                    plan_action,
                    int(total_steps),
                    int(reused_artifact_cnt),
                    float(latency_ms),
                    eff_gate_rejections,
                    eff_gate_loopbacks,
                    int(verifier_repairs),
                    int(cache_hits),
                    int(llm_calls),
                    int(llm_tokens_in),
                    int(llm_tokens_out),
                    max(0, int(prompt_cache_hit_tokens or 0)),
                    norm_effort_tier,
                    str(turn_status or "COMPLETED"),
                    output_mode,
                    _now_iso(),
                ),
            )

    def record_turn_metrics(
        self,
        *,
        analysis_id: str,
        session_id: str,
        primary_intent: str = "",
        total_steps: int = 0,
        latency_ms: float = 0.0,
        gate_rejections: int | None = None,
        cache_hits: int = 0,
        output_mode: str = "",
        plan_id: str = "",
        plan_action: str = "",
        reused_artifact_cnt: int = 0,
        gate_loopbacks: int = 0,
        verifier_repairs: int = 0,
        llm_calls: int = 0,
        llm_tokens_in: int = 0,
        llm_tokens_out: int = 0,
        prompt_cache_hit_tokens: int = 0,
        effort_tier: str = "STANDARD",
        turn_status: str = "COMPLETED",
    ) -> None:
        """向后兼容 v6.1 record_turn_metrics 入口，透明转发至 save_turn_metrics。"""
        self.save_turn_metrics(
            analysis_id=analysis_id,
            session_id=session_id,
            primary_intent=primary_intent,
            total_steps=total_steps,
            latency_ms=latency_ms,
            gate_rejections=gate_rejections,
            cache_hits=cache_hits,
            output_mode=output_mode,
            plan_id=plan_id,
            plan_action=plan_action,
            reused_artifact_cnt=reused_artifact_cnt,
            gate_loopbacks=gate_loopbacks,
            verifier_repairs=verifier_repairs,
            llm_calls=llm_calls,
            llm_tokens_in=llm_tokens_in,
            llm_tokens_out=llm_tokens_out,
            prompt_cache_hit_tokens=prompt_cache_hit_tokens,
            effort_tier=effort_tier,
            turn_status=turn_status,
        )

    def get_turn_metrics(self, analysis_id: str) -> dict[str, Any] | None:
        with self._conn() as con:
            row = con.execute("SELECT * FROM turn_metrics WHERE analysis_id = ?", (analysis_id,)).fetchone()
        return dict(row) if row is not None else None

    def get_metrics_summary(self) -> dict[str, Any]:
        with self._conn() as con:
            etl_cnt = con.execute("SELECT COUNT(*) FROM etl_audit_logs").fetchone()[0]
            tm = con.execute(
                """
                SELECT COUNT(*),
                       AVG(total_steps),
                       AVG(latency_ms),
                       SUM(gate_rejections),
                       SUM(cache_hits),
                       SUM(reused_artifact_cnt),
                       SUM(gate_loopbacks),
                       SUM(verifier_repairs),
                       SUM(llm_calls),
                       SUM(llm_tokens_in),
                       SUM(llm_tokens_out),
                       SUM(prompt_cache_hit_tokens)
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
            "total_reused_artifacts": int(tm[5] or 0),
            "total_gate_loopbacks": int(tm[6] or 0),
            "total_verifier_repairs": int(tm[7] or 0),
            "total_llm_calls": int(tm[8] or 0),
            "total_llm_tokens_in": int(tm[9] or 0),
            "total_llm_tokens_out": int(tm[10] or 0),
            "total_prompt_cache_hit_tokens": int(tm[11] or 0),
        }

    # ---------------- v6.2 4-Layer Working Memory & Investigation Plans ----------------
    def list_session_facts(self, session_id: str, *, status: str | None = None) -> list[dict[str, Any]]:
        with self._conn() as con:
            if status:
                rows = con.execute(
                    "SELECT * FROM session_facts WHERE session_id = ? AND status = ? ORDER BY created_at ASC",
                    (session_id, status),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT * FROM session_facts WHERE session_id = ? ORDER BY created_at ASC",
                    (session_id,),
                ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["value"] = json.loads(d.pop("value_json") or "null")
            d["normalized_meta"] = json.loads(d.pop("normalized_meta_json") or "{}")
            d["confirmed_turn_ids"] = json.loads(d.pop("confirmed_turn_ids_json") or "[]")
            out.append(d)
        return out

    def list_investigation_plans(self, session_id: str, *, status: str | None = None) -> list[dict[str, Any]]:
        with self._conn() as con:
            if status:
                rows = con.execute(
                    "SELECT * FROM investigation_plans WHERE session_id = ? AND status = ? ORDER BY updated_at DESC",
                    (session_id, status),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT * FROM investigation_plans WHERE session_id = ? ORDER BY updated_at DESC",
                    (session_id,),
                ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["focus_frame"] = json.loads(d.pop("focus_frame_json") or "{}")
            d["plan_steps"] = json.loads(d.pop("plan_steps_json") or "[]")
            d["hypothesis_ledger"] = json.loads(d.pop("hypothesis_ledger_json") or "[]")
            d["artifact_index"] = json.loads(d.pop("artifact_index_json") or "[]")
            d["key_conclusions"] = json.loads(d.pop("key_conclusions_json") or "[]")
            d["linked_plan_ids"] = json.loads(d.pop("linked_plan_ids_json", "[]") or "[]")
            d["turn_ids"] = json.loads(d.pop("turn_ids_json") or "[]")
            out.append(d)
        return out

    def _lazy_backfill_legacy_v61_memory(
        self,
        session_id: str,
        *,
        subject_assertion: str | None,
        active_scope_raw: dict[str, Any],
        mount_config_hash: str,
        dataset_ids: list[str],
        valid_turns: list[dict[str, Any]],
    ) -> SessionWorkingMemory:
        """存量 v6.1 会话惰性迁移（Lazy Backfill）：从 sessions 元数据与合法历史轮次一次性构建 SessionWorkingMemory。"""
        memory = SessionWorkingMemory(
            session_id=session_id,
            memory_version=1,
            mount_config_hash=mount_config_hash,
        )
        if active_scope_raw:
            try:
                memory.background.scope_constraints = ScopeFilter.model_validate(active_scope_raw)
            except Exception:
                pass
        if subject_assertion:
            sync_legacy_subject_assertion_into_memory(memory, subject_assertion)

        root_q = ""
        latest_q = ""
        active_metrics: list[str] = []
        active_intent = PrimaryIntent.METRIC_OBSERVE
        active_wtr: tuple[str | None, str | None] | None = None
        time_src: Literal["explicit", "event_anchor", "inherited_plan", "brush", "none"] = "none"
        start_grain = DrillLevel.CELL
        turn_ids: list[str] = []
        conclusions: list[str] = []

        for t in valid_turns:
            tid = str(t.get("analysis_id") or "")
            if tid:
                turn_ids.append(tid)
            q_txt = str(t.get("question") or "").strip()
            if q_txt:
                latest_q = q_txt
            pi = t.get("parsed_intent") or {}
            pi_str = str(pi.get("primary_intent") or "")
            if not root_q and q_txt and pi_str != PrimaryIntent.SESSION_CONTROL.value:
                root_q = q_txt
            if pi.get("detected_subject_assertion"):
                sync_legacy_subject_assertion_into_memory(memory, str(pi["detected_subject_assertion"]))

            t_metrics = [str(m) for m in (pi.get("target_metrics") or []) if str(m).strip()]
            if t_metrics:
                active_metrics = t_metrics
            if pi_str in {p.value for p in PrimaryIntent} and pi_str != PrimaryIntent.SESSION_CONTROL.value:
                active_intent = PrimaryIntent(pi_str)
            raw_grain = str(pi.get("start_grain") or "")
            if raw_grain in {g.value for g in DrillLevel}:
                start_grain = DrillLevel(raw_grain)

            det_tr = pi.get("detected_time_range")
            if isinstance(det_tr, (list, tuple)) and len(det_tr) == 2 and (det_tr[0] or det_tr[1]):
                active_wtr = (str(det_tr[0]) if det_tr[0] else None, str(det_tr[1]) if det_tr[1] else None)
                raw_ts = str(pi.get("time_range_source") or "explicit")
                time_src = "event_anchor" if raw_ts == "event_anchor" else "explicit"
            elif re.search(r"全时段|全局|全量|整份数据|全部时间|整个过程|回到全局", q_txt):
                active_wtr = None
                time_src = "none"

            rep = t.get("report") or {}
            ans = str(rep.get("chat_summary") or rep.get("direct_answer") or "").strip()
            if ans:
                compact = re.sub(r"\s+", " ", ans)[:280]
                if not conclusions or conclusions[-1] != compact:
                    conclusions.append(compact)

        if active_intent == PrimaryIntent.METRIC_COUPLING:
            inferred_stage = InvestigationStage.CAUSAL_DEEP_DIVE
        elif active_intent in (PrimaryIntent.ANOMALY_DIAGNOSE, PrimaryIntent.MICRO_DRILLDOWN) or active_wtr is not None:
            inferred_stage = InvestigationStage.LOCALIZE
        else:
            inferred_stage = InvestigationStage.OBSERVE

        focus = FocusFrame(
            stage=inferred_stage,
            primary_intent=active_intent,
            primary_grain=start_grain,
            matched_playbook_id=DEFAULT_PLAYBOOK_BY_INTENT.get(active_intent),
            target_metrics=active_metrics,
            target_cells=list(memory.background.scope_constraints.cell_keys),
            wall_time_range=active_wtr,
            time_range_source=time_src,
        )
        plan = InvestigationPlan(
            session_id=session_id,
            topic_signature=build_topic_signature(active_intent, active_metrics, focus.target_cells, root_q),
            problem_statement=latest_q or root_q or "历史会话恢复诊断主线",
            root_question=root_q or latest_q or "历史会话恢复诊断主线",
            status="ACTIVE",
            focus=focus,
            key_conclusions=conclusions[-12:],
            conclusion_digest=conclusions[-1] if conclusions else "",
            turn_ids=turn_ids,
            created_at_turn_id=turn_ids[0] if turn_ids else None,
            updated_at_turn_id=turn_ids[-1] if turn_ids else None,
        )

        # 回填各有效历史轮次的产物索引与已检出突变事件
        for t in valid_turns:
            tid = str(t.get("analysis_id") or "")
            pi = t.get("parsed_intent") or {}
            det_tr = pi.get("detected_time_range")
            t_wtr = (
                (str(det_tr[0]) if det_tr[0] else None, str(det_tr[1]) if det_tr[1] else None)
                if isinstance(det_tr, (list, tuple)) and len(det_tr) == 2 and (det_tr[0] or det_tr[1])
                else None
            )
            t_scope = memory.background.scope_constraints.model_copy(update={"wall_time_range": t_wtr})
            t_hash = str(t.get("mount_config_hash") or mount_config_hash)
            t_scope_hash = compute_scope_hash(t_scope, dataset_ids, t_hash)
            for raw_art in t.get("artifacts") or []:
                if not isinstance(raw_art, dict) or not raw_art.get("artifact_id"):
                    continue
                try:
                    entry, evs, _ = artifact_to_index_entry(
                        raw_art,
                        turn_id=tid,
                        scope_hash=t_scope_hash,
                        mount_config_hash=t_hash,
                        dataset_ids=dataset_ids,
                        focus=focus,
                    )
                    if mount_config_hash and t_hash and t_hash != mount_config_hash:
                        entry.reusable = False
                        entry.stale_reason = f"mount_config_changed:{t_hash}->{mount_config_hash}"
                    plan.artifact_index.append(entry)
                    for ev in evs:
                        plan.focus.known_events.append(ev)
                    if entry.cells_covered and not plan.focus.target_cells:
                        plan.focus.target_cells = list(entry.cells_covered)
                except Exception:
                    continue

        memory.active_plan = plan
        memory.last_valid_turn_id = turn_ids[-1] if turn_ids else None
        return self.save_session_working_memory(memory)

    def load_session_working_memory(self, session_id: str) -> SessionWorkingMemory:
        """O(1) 反序列化会话四层工作记忆；若遇到 memory_version == 0 的存量 v6.1 会话则自动执行惰性迁移。"""
        with self._conn() as con:
            row = con.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
            if row is None:
                return SessionWorkingMemory(session_id=session_id)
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
        cur_mount_hash = compute_mount_config_hash(mounts)
        enabled_ds_ids = [m.dataset_id for m in mounts if m.enabled]
        mem_ver = int(row["memory_version"] or 0)
        raw_wm_str = row["working_memory_json"] or "{}"
        try:
            raw_wm = json.loads(raw_wm_str)
        except Exception:
            raw_wm = {}
        active_scope_raw = json.loads(row["active_scope_json"] or "{}")
        subj_assertion = row["subject_assertion"]

        if mem_ver > 0 and isinstance(raw_wm, dict) and raw_wm.get("session_id"):
            memory = SessionWorkingMemory.model_validate(raw_wm)
            # 双向同步：吸收外部可能通过 update_session 写入的 active_scope_json / subject_assertion
            if isinstance(active_scope_raw, dict) and isinstance(active_scope_raw.get("exclude_values"), dict):
                for fld, vals in active_scope_raw["exclude_values"].items():
                    cur_v = list(memory.background.scope_constraints.exclude_values.get(fld, []))
                    for v in vals or []:
                        if v not in cur_v:
                            cur_v.append(v)
                    if cur_v:
                        memory.background.scope_constraints.exclude_values[str(fld)] = cur_v
            if subj_assertion and subj_assertion != memory.background.compile_subject_assertion_summary():
                known_c = list(memory.background.entity_profiles.get("cell", {}).keys())
                if memory.active_plan:
                    known_c.extend(memory.active_plan.focus.target_cells)
                sync_legacy_subject_assertion_into_memory(memory, subj_assertion, known_cells=known_c)
            # 不变量 I4：挂载漂移脏标记隔离
            if cur_mount_hash:
                memory.mark_mount_drift(cur_mount_hash)
            return memory

        # memory_version == 0：检查是否存在存量 v6.1 合法历史轮次以触发惰性迁移
        valid_turns = self.list_valid_turns(session_id)
        if valid_turns:
            return self._lazy_backfill_legacy_v61_memory(
                session_id,
                subject_assertion=subj_assertion,
                active_scope_raw=active_scope_raw if isinstance(active_scope_raw, dict) else {},
                mount_config_hash=cur_mount_hash,
                dataset_ids=enabled_ds_ids,
                valid_turns=valid_turns,
            )

        memory = SessionWorkingMemory(
            session_id=session_id,
            memory_version=0,
            mount_config_hash=cur_mount_hash,
        )
        if isinstance(active_scope_raw, dict) and active_scope_raw:
            try:
                memory.background.scope_constraints = ScopeFilter.model_validate(active_scope_raw)
            except Exception:
                pass
        if subj_assertion:
            sync_legacy_subject_assertion_into_memory(memory, subj_assertion)
        return memory

    load_working_memory = load_session_working_memory

    def save_session_working_memory(
        self,
        memory: SessionWorkingMemory,
        *,
        turn_status: str | None = None,
    ) -> SessionWorkingMemory:
        """同事务原子双写 session_facts + investigation_plans 明细表与 sessions.working_memory_json 快照。

        严格执行不变量 I5：当传入非合法终态（如 WAITING_HITL / CANCELLED / FAILED）时拒绝写入并返回库内已提交记忆。
        """
        if not is_valid_memory_commit_status(turn_status):
            return self.load_session_working_memory(memory.session_id)

        now = _now_iso()
        memory.background.rebuild_entity_profiles()
        subj_summary = memory.background.compile_subject_assertion_summary()

        with self._conn() as con:
            srow = con.execute(
                "SELECT memory_version FROM sessions WHERE session_id = ?",
                (memory.session_id,),
            ).fetchone()
            if srow is None:
                raise KeyError(f"Session not found: {memory.session_id}")

            db_ver = int(srow["memory_version"] or 0)
            memory.memory_version = max(int(memory.memory_version), db_ver + 1)
            memory.updated_at = now

            # 1. 同步规范化明细表 session_facts（保留 SUPERSEDED / RETRACTED 完整审计血缘）
            keep_fact_ids: list[str] = []
            for f in memory.background.domain_facts:
                keep_fact_ids.append(f.fact_id)
                con.execute(
                    """
                    INSERT INTO session_facts(
                        session_id, fact_id, fact_key, category, entity_type, entity_id,
                        attribute, value_json, unit, display_text, normalized_meta_json,
                        raw_statement, physical_implication, source, source_turn_id,
                        confirmed_turn_ids_json, status, superseded_by, confidence,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(session_id, fact_id) DO UPDATE SET
                        fact_key=excluded.fact_key,
                        category=excluded.category,
                        entity_type=excluded.entity_type,
                        entity_id=excluded.entity_id,
                        attribute=excluded.attribute,
                        value_json=excluded.value_json,
                        unit=excluded.unit,
                        display_text=excluded.display_text,
                        normalized_meta_json=excluded.normalized_meta_json,
                        raw_statement=excluded.raw_statement,
                        physical_implication=excluded.physical_implication,
                        source=excluded.source,
                        source_turn_id=excluded.source_turn_id,
                        confirmed_turn_ids_json=excluded.confirmed_turn_ids_json,
                        status=excluded.status,
                        superseded_by=excluded.superseded_by,
                        confidence=excluded.confidence,
                        updated_at=excluded.updated_at
                    """,
                    (
                        memory.session_id,
                        f.fact_id,
                        f.fact_key,
                        f.category.value,
                        f.entity_type,
                        f.entity_id,
                        f.attribute,
                        safe_json_dumps(f.value),
                        f.unit,
                        f.display_text,
                        safe_json_dumps(f.normalized_meta),
                        f.raw_statement,
                        f.physical_implication,
                        f.source,
                        f.source_turn_id,
                        safe_json_dumps(f.confirmed_turn_ids),
                        f.status,
                        f.superseded_by,
                        float(f.confidence),
                        f.created_at or now,
                        f.updated_at or now,
                    ),
                )
            if keep_fact_ids:
                ph = ",".join("?" for _ in keep_fact_ids)
                con.execute(
                    f"DELETE FROM session_facts WHERE session_id = ? AND fact_id NOT IN ({ph})",
                    (memory.session_id, *keep_fact_ids),
                )
            else:
                con.execute("DELETE FROM session_facts WHERE session_id = ?", (memory.session_id,))

            # 2. 同步规范化调查计划表 investigation_plans（活跃计划 + 归档计划栈）
            all_plans: list[InvestigationPlan] = []
            if memory.active_plan is not None:
                memory.active_plan.status = "ACTIVE"
                all_plans.append(memory.active_plan)
            for ap in memory.archived_plans:
                if ap.status == "ACTIVE":
                    ap.status = "PAUSED"
                all_plans.append(ap)

            keep_plan_ids: list[str] = []
            for p in all_plans:
                keep_plan_ids.append(p.plan_id)
                con.execute(
                    """
                    INSERT INTO investigation_plans(
                        plan_id, session_id, topic_signature, problem_statement, root_question,
                        status, stage, primary_intent, focus_frame_json, plan_steps_json,
                        hypothesis_ledger_json, artifact_index_json, key_conclusions_json,
                        conclusion_digest, linked_plan_ids_json, turn_ids_json,
                        created_at_turn_id, updated_at_turn_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(plan_id) DO UPDATE SET
                        topic_signature=excluded.topic_signature,
                        problem_statement=excluded.problem_statement,
                        root_question=excluded.root_question,
                        status=excluded.status,
                        stage=excluded.stage,
                        primary_intent=excluded.primary_intent,
                        focus_frame_json=excluded.focus_frame_json,
                        plan_steps_json=excluded.plan_steps_json,
                        hypothesis_ledger_json=excluded.hypothesis_ledger_json,
                        artifact_index_json=excluded.artifact_index_json,
                        key_conclusions_json=excluded.key_conclusions_json,
                        conclusion_digest=excluded.conclusion_digest,
                        linked_plan_ids_json=excluded.linked_plan_ids_json,
                        turn_ids_json=excluded.turn_ids_json,
                        created_at_turn_id=COALESCE(excluded.created_at_turn_id, investigation_plans.created_at_turn_id),
                        updated_at_turn_id=excluded.updated_at_turn_id,
                        updated_at=excluded.updated_at
                    """,
                    (
                        p.plan_id,
                        memory.session_id,
                        p.topic_signature,
                        p.problem_statement,
                        p.root_question,
                        p.status,
                        p.focus.stage.value,
                        p.focus.primary_intent.value,
                        safe_json_dumps(p.focus.model_dump(mode="json")),
                        safe_json_dumps([s.model_dump(mode="json") for s in p.plan_steps]),
                        safe_json_dumps([h.model_dump(mode="json") for h in p.hypothesis_ledger]),
                        safe_json_dumps([a.model_dump(mode="json") for a in p.artifact_index]),
                        safe_json_dumps(p.key_conclusions),
                        p.conclusion_digest,
                        safe_json_dumps(p.linked_plan_ids),
                        safe_json_dumps(p.turn_ids),
                        p.created_at_turn_id,
                        p.updated_at_turn_id,
                        p.created_at or now,
                        p.updated_at or now,
                    ),
                )
            if keep_plan_ids:
                ph_p = ",".join("?" for _ in keep_plan_ids)
                con.execute(
                    f"UPDATE investigation_plans SET status = 'ABANDONED', updated_at = ? WHERE session_id = ? AND plan_id NOT IN ({ph_p}) AND status != 'ABANDONED'",
                    (now, memory.session_id, *keep_plan_ids),
                )

            # 3. 同步更新 sessions 聚合快照与双向兼容列（subject_assertion & active_scope_json）
            con.execute(
                """
                UPDATE sessions
                SET working_memory_json = ?,
                    active_plan_id = ?,
                    memory_version = ?,
                    subject_assertion = ?,
                    active_scope_json = ?,
                    updated_at = ?
                WHERE session_id = ?
                """,
                (
                    safe_json_dumps(memory.model_dump(mode="json")),
                    memory.active_plan.plan_id if memory.active_plan else None,
                    memory.memory_version,
                    subj_summary,
                    safe_json_dumps(memory.background.scope_constraints.model_dump(mode="json")),
                    now,
                    memory.session_id,
                ),
            )
        return memory

    save_working_memory = save_session_working_memory

    def patch_session_fact(
        self,
        session_id: str,
        op: Literal["upsert", "edit", "retract", "add", "update", "delete"],
        *,
        fact_id: str | None = None,
        raw_text: str = "",
        fact_key: str | None = None,
        entity_type: Literal["cell", "ue", "site", "dataset", "metric", "session"] = "cell",
        entity_id: str | None = None,
        attribute: str | None = None,
        value: Any = None,
        unit: str = "",
        display_text: str = "",
        normalized_meta: dict[str, Any] | None = None,
        physical_implication: str = "",
        category: FactCategory | str = FactCategory.ENTITY_PROFILE,
        known_cells: list[str] | None = None,
        source: Literal["USER_DIALOG", "USER_UI_EDIT", "SESSION_META", "SYSTEM_INFERRED"] = "USER_UI_EDIT",
        source_turn_id: str | None = None,
        fact: DomainFact | None = None,
    ) -> SessionWorkingMemory:
        """对 Layer M1 单条或多条背景事实执行增/改（superseded_by 纠错链）/撤回（RETRACTED），
        严禁触碰或清空 active_plan.focus，同步回写 sessions.subject_assertion。
        """
        memory = self.load_session_working_memory(session_id)
        eff_known_cells: list[str] = list(known_cells or [])
        eff_known_cells.extend(memory.background.entity_profiles.get("cell", {}).keys())
        if memory.active_plan:
            eff_known_cells.extend(memory.active_plan.focus.target_cells)
        eff_known_cells = list(dict.fromkeys(c for c in eff_known_cells if c))

        _op_aliases = {"add": "upsert", "update": "edit", "delete": "retract", "remove": "retract"}
        raw_op = str(op).strip().lower()
        norm_op = _op_aliases.get(raw_op, raw_op)
        if norm_op == "retract":
            if fact_id:
                memory.background.retract_fact(fact_id)
            elif fact_key:
                for f in list(memory.background.active_facts()):
                    if f.fact_key == fact_key:
                        memory.background.retract_fact(f.fact_id)
            else:
                raise ValueError("retract requires fact_id or fact_key")
        elif norm_op in ("upsert", "edit"):
            target_old: DomainFact | None = None
            if fact_id:
                target_old = next(
                    (f for f in memory.background.domain_facts if f.fact_id == fact_id and f.status == "ACTIVE"),
                    None,
                )

            upserted_facts: list[DomainFact] = []
            cat_enum = category if isinstance(category, FactCategory) else FactCategory(str(category))

            if fact is not None:
                nf = normalize_incoming_fact(fact, eff_known_cells, turn_id=source_turn_id)
                res_f, _ = memory.background.upsert_fact(nf)
                upserted_facts.append(res_f)
            elif value is not None and (attribute or (target_old is not None)):
                eff_ent_type = entity_type if entity_id is not None or target_old is None else target_old.entity_type
                eff_ent_id = (
                    entity_id
                    if entity_id is not None
                    else (target_old.entity_id if target_old is not None else "global")
                )
                eff_attr = attribute or (target_old.attribute if target_old is not None else "note")
                eff_cat = cat_enum if attribute is not None or target_old is None else target_old.category
                built = DomainFact(
                    fact_key=fact_key or "",
                    category=eff_cat,
                    entity_type=eff_ent_type,
                    entity_id=eff_ent_id,
                    attribute=eff_attr,
                    value=value,
                    unit=unit or (target_old.unit if target_old is not None else ""),
                    display_text=display_text,
                    normalized_meta=dict(normalized_meta or {}),
                    raw_statement=raw_text or (target_old.raw_statement if target_old is not None else ""),
                    physical_implication=physical_implication,
                    source=source,
                    source_turn_id=source_turn_id,
                )
                nf = normalize_incoming_fact(built, eff_known_cells, turn_id=source_turn_id)
                res_f, _ = memory.background.upsert_fact(nf)
                upserted_facts.append(res_f)
            elif raw_text.strip():
                parsed_list, _ = parse_fact_from_raw_text(
                    raw_text,
                    eff_known_cells,
                    source=source,
                    turn_id=source_turn_id,
                )
                for pf in parsed_list:
                    nf = normalize_incoming_fact(pf, eff_known_cells, turn_id=source_turn_id)
                    res_f, _ = memory.background.upsert_fact(nf)
                    upserted_facts.append(res_f)
            else:
                raise ValueError(f"{norm_op} requires fact, (attribute, value), or non-empty raw_text")

            # 若 edit 指定了旧 fact_id 且新事实改变了 fact_key（例如修正了写错的小区号），同样补齐 superseded_by 审计链
            if (
                norm_op == "edit"
                and target_old is not None
                and target_old.status == "ACTIVE"
                and upserted_facts
                and all(uf.fact_id != target_old.fact_id for uf in upserted_facts)
            ):
                target_old.status = "SUPERSEDED"
                target_old.superseded_by = upserted_facts[0].fact_id
                target_old.updated_at = _now_iso()
                memory.background.rebuild_entity_profiles()
        else:
            raise ValueError(f"Unsupported fact patch op: {op}")

        refresh_hypothesis_physics_alignment(memory, turn_id=source_turn_id)
        return self.save_session_working_memory(memory)

    def reset_or_switch_session_plan(
        self,
        session_id: str,
        action: Literal["reset_focus", "new_plan", "switch_plan"] = "reset_focus",
        target_plan_id: str | None = None,
    ) -> SessionWorkingMemory:
        """重置当前活跃计划局部焦点、开启新计划或切换重激活归档计划（100% 保留 M1 背景事实）。"""
        memory = self.load_session_working_memory(session_id)
        reset_or_switch_plan_in_memory(memory, action=action, target_plan_id=target_plan_id)
        refresh_hypothesis_physics_alignment(memory)
        return self.save_session_working_memory(memory)

