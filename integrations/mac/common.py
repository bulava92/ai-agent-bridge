#!/usr/bin/env python3
"""Shared helpers for the Mandarin macOS Antigravity adapter."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import subprocess
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

UUID_RE = re.compile(r"^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$")
TITLE_FIELD_RE = re.compile(r'(?:^|\s)title:\s*("(?:[^"\\]|\\.)*")')
ARCHIVED_FIELD_RE = re.compile(r"(?:^|\s)archived:\s*(true|false)\b")
TOKEN_RE = re.compile(r"(csrf[_-]?token|authorization|bearer)\s*[:=]\s*\S+", re.IGNORECASE)

SENDER_ENV_VARS = (
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_TRAJECTORY_ID",
    "ANTIGRAVITY_SOURCE_METADATA",
)


def strip_sender_env(env: dict[str, str] | os._Environ[str] | None = None) -> dict[str, str]:
    src = os.environ if env is None else env
    return {k: v for k, v in src.items() if k not in SENDER_ENV_VARS}


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def get_ssh_host() -> str:
    return os.environ.get("MANDARIN_SSH_HOST") or "mandarin-hub"


def get_agy_home() -> Path:
    return Path(os.environ.get("MANDARIN_AGY_HOME") or (Path.home() / ".gemini/antigravity"))


def get_agentapi_bin() -> str:
    p = os.environ.get("MANDARIN_AGENTAPI_BIN") or str(get_agy_home() / "bin/agentapi")
    return p


def get_agy_bin() -> str:
    return os.environ.get("MANDARIN_AGY_BIN") or str(Path.home() / ".local/bin/agy")


def get_state_dir() -> Path:
    return Path(os.environ.get("MANDARIN_AGY_STATE_DIR") or (Path.home() / ".local/state/mandarin-agy"))


def normalize_project(raw: str | None) -> str:
    val = (raw or "").strip()
    return val if val else "-"


def project_key(project: str) -> str:
    norm = normalize_project(project)
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", norm)[:48].strip("_")
    digest = hashlib.sha256(norm.encode("utf-8")).hexdigest()[:8]
    return f"{safe}-{digest}" if safe else digest


def worker_paths(project: str, state_dir: Path | None = None) -> dict[str, Path]:
    root = state_dir or get_state_dir()
    key = project_key(project)
    return {
        "lock": root / f"worker-{key}.lock",
        "meta": root / f"worker-{key}.meta.json",
        "log": root / f"worker-{key}.log",
        "stderr": root / f"worker-{key}.stderr.log",
    }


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
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(f"http://{ls_address}/healthz", method="GET")
    try:
        with opener.open(req, timeout=timeout) as resp:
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


def is_our_worker_pid(pid: int, worker_script: Path) -> bool:
    if pid <= 1 or pid == os.getpid():
        return False
    try:
        proc = subprocess.run(
            ["ps", "-p", str(pid), "-o", "command="],
            capture_output=True,
            text=True,
            timeout=3.0,
            check=False,
        )
        cmd = proc.stdout.strip()
        return str(worker_script.resolve()) in cmd or "/mandarin/mac/worker.py" in cmd
    except Exception:
        return False


def inspect_worker(project: str, state_dir: Path | None = None) -> tuple[bool, str, dict[str, Any] | None]:
    paths = worker_paths(project, state_dir)
    meta = load_json(paths["meta"], default=None)
    if not is_lock_held(paths["lock"]):
        return False, "not_running", meta if isinstance(meta, dict) else None
    if not isinstance(meta, dict):
        return False, "missing_meta", None
    worker_py = Path(__file__).with_name("worker.py")
    if worker_py.exists() and meta.get("worker_mtime_ns") != worker_py.stat().st_mtime_ns:
        return False, "worker_updated", meta
    ls_address = str(meta.get("ls_address") or "")
    expected_instance = meta.get("instance_id")
    ok, current_instance = check_ls_healthz(ls_address)
    if not ok:
        return False, "ls_unreachable", meta
    if expected_instance and current_instance and expected_instance != current_instance:
        return False, "ls_instance_changed", meta
    return True, "healthy", meta
