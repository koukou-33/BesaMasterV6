"""混合输入路径解析（本地单/多文件、目录及 Windows UNC/SMB 共享路径）与幂等指纹生成。"""

from __future__ import annotations

import hashlib
import os
import re
from pathlib import Path

DEFAULT_SRS_FILE_RE = re.compile(r"^NR_SRS.*\.csv$", re.IGNORECASE)
DEFAULT_L2_537_FILE_RE = re.compile(
    r"^(?:Dest_T537.*|L2_537.*|NR_L2_537.*|(?:.*[^0-9])?537(?:[^0-9].*)?)\.csv$", re.IGNORECASE
)


def compute_file_id(orig_path: str) -> str:
    """基于规范化路径生成 8 位稳定短哈希，彻底防止多目录同名 CSV 落盘覆盖。"""
    return hashlib.sha1(orig_path.lower().encode("utf-8")).hexdigest()[:8]


def compute_file_fingerprint(file_path: Path, is_unc: bool = False) -> str:
    """本地文件采用字节 SHA-256 幂等去重，UNC 文件采用轻量 (uri, size, mtime) 指纹。"""
    st = file_path.stat()
    if is_unc:
        raw = f"{str(file_path).lower()}|{st.st_size}|{int(st.st_mtime)}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
    h = hashlib.sha256()
    with file_path.open("rb") as f:
        while True:
            chunk = f.read(4 * 1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def is_unc_path(raw: str) -> bool:
    """判断是否为服务器 UNC/SMB 共享路径（兼容 //100.2.13.4/... 与 \\\\100.2.13.4\\...）。"""
    s = raw.strip()
    return s.startswith("//") or s.startswith("\\\\")


def normalize_input_path(raw: str) -> Path:
    """规范化本地或 UNC 共享路径，严禁折叠开头的双斜杠。"""
    s = raw.strip().strip('"').strip("'")
    if is_unc_path(s):
        body = s.lstrip("/\\").replace("/", "\\") if os.name == "nt" else s.lstrip("/\\").replace("\\", "/")
        prefix = "\\\\" if os.name == "nt" else "//"
        return Path(prefix + body)
    return Path(s).expanduser().resolve()


def _scan_dir(root_dir: Path, recursive: bool, pattern: re.Pattern[str]) -> list[Path]:
    found: list[Path] = []
    stack = [root_dir]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    if entry.is_dir(follow_symlinks=False):
                        if recursive:
                            stack.append(Path(entry.path))
                    elif entry.is_file(follow_symlinks=False):
                        name = entry.name
                        low = name.lower()
                        if low.startswith("sys_info") or low.endswith("_temp.csv") or low.endswith(".bak"):
                            continue
                        if pattern.match(name):
                            found.append(Path(entry.path))
        except PermissionError as exc:
            raise PermissionError(
                f"无法访问路径（若为共享服务器路径，请先在资源管理器访问或执行 net use 鉴权）: {cur}"
            ) from exc
    return sorted(found)


DEFAULT_AUTO_FILE_RE = re.compile(
    r"^(?:NR_SRS.*|Dest_T537.*|L2_537.*|NR_L2_537.*|(?:.*[^0-9])?537(?:[^0-9].*)?)\.csv$", re.IGNORECASE
)


def resolve_input_files(
    inputs: list[str],
    *,
    source_type: str = "l1_srs",
    recursive: bool = True,
) -> list[Path]:
    """同时支持本地单/多文件、文件夹及 UNC/SMB 共享路径混合输入。"""
    st_low = source_type.lower()
    if st_low == "l2_537":
        pat = DEFAULT_L2_537_FILE_RE
    elif st_low == "auto":
        pat = DEFAULT_AUTO_FILE_RE
    else:
        pat = DEFAULT_SRS_FILE_RE
    resolved: list[Path] = []
    seen: set[str] = set()
    for raw in inputs:
        p = normalize_input_path(raw)
        try:
            exists = os.path.exists(p)
        except OSError as exc:
            raise FileNotFoundError(
                f"无法访问输入路径（若为共享路径如 //100.2.13.4/...，请检查网络连通性与 SMB 权限）: {raw}"
            ) from exc
        if not exists:
            raise FileNotFoundError(f"输入路径不存在或无权限访问: {p}")
        if os.path.isfile(p):
            key = str(p).lower()
            if key not in seen:
                seen.add(key)
                resolved.append(p)
        elif os.path.isdir(p):
            for f in _scan_dir(p, recursive=recursive, pattern=pat):
                key = str(f).lower()
                if key not in seen:
                    seen.add(key)
                    resolved.append(f)
    return resolved
