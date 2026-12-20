#!/usr/bin/env python3
"""Shared helpers for the Mandarin Antigravity adapter."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_MANDARIN_BIN = "/usr/local/bin/mandarin"
TOKEN_RE = re.compile(r"(csrf|token|authorization|bearer)[\s:=]+[^\s\"',}]+", re.IGNORECASE)
SENDER_ENV_VARS = (
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_ROOT_CONVERSATION_ID",
    "ANTIGRAVITY_TRAJECTORY_ID",
    "ANTIGRAVITY_SOURCE_METADATA",
)


def strip_sender_env(env: dict[str, str] | os._Environ[str] | None = None) -> dict[str, str]:
    src = os.environ if env is None else env
    return {k: v for k, v in src.items() if k not in SENDER_ENV_VARS}


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def get_mandarin_bin() -> str:
    return os.environ.get("MANDARIN_BIN") or DEFAULT_MANDARIN_BIN


def get_state_dir() -> Path:
    override = os.environ.get("MANDARIN_AGY_STATE_DIR")
    base = Path(override) if override else (Path.home() / ".local/state/mandarin-agy")
    base.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(base, 0o700)
    except OSError:
        pass
    return base


def normalize_project(project: str | None) -> str:
    val = (project or "").strip()
    return val if val else "-"


def project_key(project: str) -> str:
    norm = normalize_project(project)
    if norm == "-":
        return "default"
    safe = re.sub(r"[^a-zA-Z0-9._-]+", "_", norm)[:48].strip("_")
    digest = hashlib.sha256(norm.encode("utf-8")).hexdigest()[:8]
    return f"{safe}-{digest}" if safe else digest


def worker_paths(project: str, state_dir: Path | None = None) -> dict[str, Path]:
    root = state_dir or get_state_dir()
    key = project_key(project)
    return {
        "lock": root / f"worker-{key}.lock",
        "meta": root / f"worker-{key}.meta.json",
        "log": root / f"worker-{key}.log",
    }


def agy_setting(key: str) -> str | None:
    config = Path(os.environ.get("MANDARIN_CONFIG") or "/etc/mandarin/mandarin.env")
    with config.open(encoding="utf-8") as stream:
        for line in stream:
            name, _, path = line.strip().partition("=")
            if name == key and os.path.isabs(path):
                return path
    return None


def resolve_agy_bin() -> str | None:
    path = agy_setting("MANDARIN_AGY_BIN")
    return path if path and os.path.isfile(path) and os.access(path, os.X_OK) else None


def sender_database() -> Path | None:
    """Track only a conversation file we actually saw when the worker started."""
    sender = os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "")
    if not re.fullmatch(r"[0-9a-fA-F-]{36}", sender):
        return None
    home = Path(agy_setting("MANDARIN_AGY_HOME") or Path.home() / ".gemini/antigravity")
    db = home / "conversations" / f"{sender}.db"
    return db if db.is_file() else None


def sanitize_error(text: str, limit: int = 240) -> str:
    cleaned = TOKEN_RE.sub(r"\1=<redacted>", text or "")
    cleaned = " ".join(cleaned.replace("\r", " ").split())
    if len(cleaned) > limit:
        return cleaned[:limit] + "...[truncated]"
    return cleaned


def load_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json_atomic(path: Path, data: Any, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    os.replace(tmp, path)
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def check_ls_healthz(ls_address: str, timeout: float = 2.0) -> tuple[bool, str | None]:
    if not ls_address:
        return False, None
    url = f"http://{ls_address}/healthz"
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status != 200:
                return False, None
            body = json.loads(resp.read().decode("utf-8", errors="replace"))
            if isinstance(body, dict) and body.get("status") == "ok":
                inst = body.get("instanceId")
                return True, str(inst) if inst else None
            return True, None
    except (urllib.error.URLError, TimeoutError, ValueError, OSError):
        return False, None


def is_lock_held(lock_path: Path) -> bool:
    if not lock_path.exists():
        return False
    fd = -1
    try:
        fd = os.open(lock_path, os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        except BlockingIOError:
            return True
    except OSError:
        return False
    finally:
        if fd != -1:
            os.close(fd)


def inspect_worker(project: str, state_dir: Path | None = None) -> tuple[bool, str, dict[str, Any] | None]:
    paths = worker_paths(project, state_dir)
    meta = load_json(paths["meta"], default=None)
    if not is_lock_held(paths["lock"]):
        return False, "not_running", meta if isinstance(meta, dict) else None
    if not isinstance(meta, dict):
        return False, "missing_meta", None
    if meta.get("worker_mtime_ns") != Path(__file__).with_name("worker.py").stat().st_mtime_ns:
        return False, "worker_updated", meta
    # Hub health alone cannot tell us if the worker still has a live sender.
    db = meta.get("sender_db")
    if meta.get("sender_missing") or (db and not Path(db).is_file()):
        return False, "sender_missing", meta
    ls_address = str(meta.get("ls_address") or "")
    expected_instance = meta.get("instance_id")
    ok, current_instance = check_ls_healthz(ls_address)
    if not ok:
        return False, "ls_unreachable", meta
    if expected_instance and current_instance and expected_instance != current_instance:
        return False, "ls_instance_changed", meta
    return True, "healthy", meta
