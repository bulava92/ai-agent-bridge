#!/usr/bin/env python3
"""Ensure current Mac Antigravity chat is registered and its project worker is running."""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from common import (
    get_state_dir,
    inspect_worker,
    is_lock_held,
    is_our_worker_pid,
    load_json,
    normalize_project,
    sanitize_error,
    save_json_atomic,
    strip_sender_env,
    worker_paths,
)


def remember_workspace(state_dir: Path, project: str) -> None:
    if project == "-":
        return
    try:
        cwd = str(Path.cwd().resolve())
    except OSError:
        return
    ws_path = state_dir / "workspaces.json"
    ws_map = load_json(ws_path, default={})
    if not isinstance(ws_map, dict):
        ws_map = {}
    if ws_map.get(cwd) != project:
        ws_map[cwd] = project
        save_json_atomic(ws_path, ws_map)


def stop_stale_worker(meta: dict[str, Any] | None, lock_path: Path) -> None:
    if not is_lock_held(lock_path):
        return
    pid: int | None = None
    try:
        raw = lock_path.read_text(encoding="utf-8").strip()
        if raw.isdigit():
            pid = int(raw)
    except OSError:
        pass
    if pid is None and isinstance(meta, dict) and isinstance(meta.get("pid"), int):
        pid = meta["pid"]
    if pid is None or not is_our_worker_pid(pid, SCRIPT_DIR / "worker.py"):
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        return
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        if not is_lock_held(lock_path):
            return
        time.sleep(0.1)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", default=None)
    parser.add_argument("--name", default=None)
    args = parser.parse_args()

    project = normalize_project(args.project if args.project is not None else os.environ.get("ANTIGRAVITY_PROJECT_ID"))
    conv_id = (os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    mandarin_bin = str(Path.home() / ".local/bin/mandarin")

    reg: dict[str, Any] = {"attempted": False}
    if conv_id and os.access(mandarin_bin, os.X_OK):
        cmd = [mandarin_bin, "register"]
        if args.name:
            cmd.append(args.name)
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15.0, check=False)
        reg = {"attempted": True, "ok": proc.returncode == 0, "detail": sanitize_error(proc.stdout or proc.stderr)}

    state_dir = get_state_dir()
    remember_workspace(state_dir, project)
    healthy, reason, meta = inspect_worker(project, state_dir)
    started = False
    if not healthy and os.environ.get("ANTIGRAVITY_LS_ADDRESS") and os.environ.get("ANTIGRAVITY_CSRF_TOKEN"):
        paths = worker_paths(project, state_dir)
        stop_stale_worker(meta, paths["lock"])
        state_dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(paths["stderr"], os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            with os.fdopen(fd, "a", encoding="utf-8") as err_fh:
                subprocess.Popen(
                    [sys.executable, str(SCRIPT_DIR / "worker.py"), "--project", project],
                    env=strip_sender_env(),
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=err_fh,
                    start_new_session=True,
                )
        except Exception:
            os.close(fd)
            raise
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            healthy, reason, meta = inspect_worker(project, state_dir)
            if healthy:
                started = True
                break
            time.sleep(0.15)

    print(json.dumps({"project": project, "register": reg, "worker_healthy": healthy, "worker_reason": reason, "started": started}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
