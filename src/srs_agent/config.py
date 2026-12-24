"""全局配置加载（支持环境变量覆盖与 Windows 短路径默认配置）。"""

from __future__ import annotations

import os
import re
from pathlib import Path
from pydantic import BaseModel, Field

_REASONING_MODEL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"reasoner", re.IGNORECASE),
    re.compile(r"(?:^|[/:\-_])deepseek[\-_]?r1(?:$|[/:\-_.\d])", re.IGNORECASE),
    re.compile(r"(?:^|[/:\-_])(?:o1|o3|o4)(?:$|[/:\-_])", re.IGNORECASE),
    re.compile(r"(?:^|[/:\-_])qwq(?:$|[/:\-_.\d])", re.IGNORECASE),
)


def is_reasoning_model(model_name: str) -> bool:
    """Return True if `model_name` identifies a reasoning/thinking model (e.g. deepseek-reasoner, deepseek-r1, o1/o3/o4-mini, qwq)."""
    name = (model_name or "").strip()
    if not name:
        return False
    return any(pat.search(name) for pat in _REASONING_MODEL_PATTERNS)


def _default_repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_duckdb_threads() -> int:
    # 4,186 列超宽 SRS CSV 在 Pass 1（5,700+ 聚合）下每线程均需分配全列解析缓冲与聚合态；
    # 实测 2 线程最优（3.80s），4 线程略降（4.06s），8 线程触发 3.7 GiB 内存上限/落盘抖动与调度税，
    # 故默认单连接锁定 2 线程（多文件并行由 etl_workers 承担），仍支持 SRS_DUCKDB_THREADS 手动覆盖。
    raw = os.getenv("SRS_DUCKDB_THREADS")
    if raw:
        try:
            return max(1, int(raw))
        except ValueError:
            pass
    return 2


def _env_bool(*names: str, default: bool = False) -> bool:
    for name in names:
        raw = os.getenv(name)
        if raw is not None and raw.strip() != "":
            return raw.strip().lower() in ("1", "true", "yes", "on")
    return default


def _env_int(*names: str, default: int) -> int:
    for name in names:
        raw = os.getenv(name)
        if raw is not None and raw.strip() != "":
            try:
                return max(1, int(raw.strip()))
            except ValueError:
                pass
    return default


def _env_float(*names: str, default: float) -> float:
    for name in names:
        raw = os.getenv(name)
        if raw is not None and raw.strip() != "":
            try:
                val = float(raw.strip())
                if val > 0:
                    return val
            except ValueError:
                pass
    return default


def _env_str(*names: str, default: str = "") -> str:
    for name in names:
        raw = os.getenv(name)
        if raw is not None and raw.strip() != "":
            return raw.strip()
    return default


def _load_dotenv_file(dotenv_path: Path) -> None:
    """轻量零依赖加载 .env（仅补缺，绝不覆盖已有进程环境变量）。"""
    if not dotenv_path.is_file():
        return
    try:
        text = dotenv_path.read_text(encoding="utf-8")
    except OSError:
        return
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        if not key or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", key):
            continue
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        elif " #" in val:
            val = val.split(" #", 1)[0].strip()
        os.environ.setdefault(key, val)


def _load_dotenv_if_present(search_dirs: tuple[Path, ...] | None = None) -> None:
    dirs = search_dirs if search_dirs is not None else (Path.cwd(), _default_repo_root())
    seen: set[Path] = set()
    for base in dirs:
        try:
            cand = (base / ".env").resolve()
        except OSError:
            continue
        if cand in seen:
            continue
        seen.add(cand)
        _load_dotenv_file(cand)


def _default_effort_tier() -> str:
    raw = (
        os.getenv("SRS_AGENT_DEFAULT_EFFORT_TIER")
        or os.getenv("SRS_DEFAULT_EFFORT_TIER")
        or "STANDARD"
    ).strip().upper()
    return raw if raw in ("STANDARD", "DEEP_DIVE") else "STANDARD"


class AppSettings(BaseModel):
    llm_base_url: str = Field(default_factory=lambda: os.getenv("SRS_LLM_BASE_URL", ""))
    llm_api_key: str = Field(default_factory=lambda: os.getenv("SRS_LLM_API_KEY", ""))
    llm_model: str = Field(default_factory=lambda: os.getenv("SRS_LLM_MODEL", "offline-deterministic"))
    llm_timeout_s: float = Field(default_factory=lambda: _env_float("SRS_LLM_TIMEOUT_S", default=60.0))
    llm_ca_bundle: str = Field(
        default_factory=lambda: _env_str("LLM_CA_BUNDLE", "SRS_LLM_CA_BUNDLE", default="")
    )
    llm_reasoning_model: str = Field(default_factory=lambda: os.getenv("SRS_LLM_REASONING_MODEL", "").strip())
    llm_reasoning_timeout_s: float = Field(
        default_factory=lambda: _env_float("SRS_LLM_REASONING_TIMEOUT_S", default=120.0)
    )

    workspace_dir: Path = Field(
        default_factory=lambda: Path(os.getenv("SRS_WORKSPACE_DIR", str(_default_repo_root() / "workspace_storage")))
    )
    knowledge_dir: Path = Field(
        default_factory=lambda: Path(os.getenv("SRS_KNOWLEDGE_DIR", str(_default_repo_root() / "knowledge_assets")))
    )

    etl_workers: int = Field(default_factory=lambda: int(os.getenv("SRS_ETL_WORKERS", "2")))
    duckdb_threads: int = Field(default_factory=_default_duckdb_threads)
    duckdb_memory_limit: str = Field(default_factory=lambda: os.getenv("SRS_DUCKDB_MEMORY_LIMIT", "4GB"))
    sql_timeout_s: float = Field(default_factory=lambda: float(os.getenv("SRS_SQL_TIMEOUT_S", "15")))

    max_agent_steps: int = Field(default_factory=lambda: int(os.getenv("SRS_MAX_AGENT_STEPS", "12")))
    max_agent_seconds: int = Field(default_factory=lambda: int(os.getenv("SRS_MAX_AGENT_SECONDS", "180")))
    playbook_only: bool = Field(
        default_factory=lambda: _env_bool(
            "SRS_AGENT_PLAYBOOK_ONLY",
            "PLAYBOOK_ONLY",
            "SRS_PLAYBOOK_ONLY",
            default=False,
        )
    )
    default_effort_tier: str = Field(default_factory=_default_effort_tier)
    v70_max_steps_standard: int = Field(
        default_factory=lambda: _env_int("SRS_AGENT_V70_MAX_STEPS_STANDARD", default=8)
    )
    v70_max_steps_deep_dive: int = Field(
        default_factory=lambda: _env_int("SRS_AGENT_V70_MAX_STEPS_DEEP_DIVE", default=12)
    )
    v70_max_llm_calls_standard: int = Field(
        default_factory=lambda: _env_int("SRS_AGENT_V70_MAX_LLM_CALLS_STANDARD", default=12)
    )
    v70_max_llm_calls_deep_dive: int = Field(
        default_factory=lambda: _env_int("SRS_AGENT_V70_MAX_LLM_CALLS_DEEP_DIVE", default=16)
    )
    log_llm_payload: bool = Field(
        default_factory=lambda: os.getenv("SRS_LOG_LLM_PAYLOAD", "false").lower() == "true"
    )
    log_retention_days: int = Field(default_factory=lambda: int(os.getenv("SRS_LOG_RETENTION_DAYS", "14")))

    host: str = Field(default_factory=lambda: os.getenv("SRS_HOST", "127.0.0.1"))
    port: int = Field(default_factory=lambda: int(os.getenv("SRS_PORT", "8080")))

    @property
    def parquet_dir(self) -> Path:
        return self.workspace_dir / "parquet"

    @property
    def artifacts_dir(self) -> Path:
        return self.workspace_dir / "artifacts"

    @property
    def logs_dir(self) -> Path:
        return self.workspace_dir / "logs"

    @property
    def tmp_dir(self) -> Path:
        return self.workspace_dir / "tmp"

    @property
    def sqlite_path(self) -> Path:
        return self.workspace_dir / "srs_agent.sqlite"

    @property
    def checkpoint_sqlite_path(self) -> Path:
        return self.sqlite_path.with_name("langgraph_checkpoints.sqlite")

    @property
    def effective_reasoning_model(self) -> str:
        """Return configured DEEP_DIVE reasoning model, falling back to `llm_model` when empty."""
        return self.llm_reasoning_model.strip() or self.llm_model

    def resolve_model_for_effort(self, effort_tier: str) -> tuple[str, float, bool]:
        """Resolve `(model, timeout_s, is_reasoning_route)` for the given `effort_tier`."""
        tier = (effort_tier or "STANDARD").strip().upper()
        configured_reasoning = self.llm_reasoning_model.strip()
        if tier == "DEEP_DIVE" and configured_reasoning:
            return configured_reasoning, float(self.llm_reasoning_timeout_s), True
        return self.llm_model, float(self.llm_timeout_s), is_reasoning_model(self.llm_model)

    def ensure_dirs(self) -> None:
        for d in (self.workspace_dir, self.parquet_dir, self.artifacts_dir, self.logs_dir, self.tmp_dir):
            d.mkdir(parents=True, exist_ok=True)


def load_settings(**overrides: object) -> AppSettings:
    _load_dotenv_if_present()
    settings = AppSettings(**overrides)  # type: ignore[arg-type]
    settings.ensure_dirs()
    return settings
