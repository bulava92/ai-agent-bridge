#!/usr/bin/env python3
"""Ensure the current Antigravity chat is registered and its project worker is bound to the live Hub."""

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
    check_ls_healthz,
    get_mandarin_bin,
    get_state_dir,
    inspect_worker,
    is_lock_held,
    load_json,
    normalize_project,
    resolve_agy_bin,
    sanitize_error,
    save_json_atomic,
    strip_sender_env,
    utc_now,
    worker_paths,
)


def remember_workspace_project(state_dir: Path, workspace: str | None, project: str) -> None:
    if not workspace or project == "-":
        return
    try:
        resolved = str(Path(workspace).resolve())
    except OSError:
        resolved = workspace
    ws_file = state_dir / "workspaces.json"
    mapping = load_json(ws_file, default={})
    if not isinstance(mapping, dict):
        mapping = {}
    if mapping.get(resolved) != project:
        mapping[resolved] = project
        save_json_atomic(ws_file, mapping, mode=0o600)


def register_chat(conv_id: str, project: str, name: str | None = None) -> dict[str, Any]:
    mandarin_bin = get_mandarin_bin()
    if not conv_id:
        return {"attempted": False, "reason": "no_conversation_id"}
    if not (os.path.isfile(mandarin_bin) and os.access(mandarin_bin, os.X_OK)):
        return {"attempted": False, "reason": "mandarin_bin_missing", "path": mandarin_bin}

    env = os.environ.copy()
    env["ANTIGRAVITY_CONVERSATION_ID"] = conv_id
    if project != "-":
        env["ANTIGRAVITY_PROJECT_ID"] = project
    else:
        env.pop("ANTIGRAVITY_PROJECT_ID", None)

    cmd = [mandarin_bin, "register"]
    if name:
        cmd.append(name)

    try:
        proc = subprocess.run(
            cmd,
            env=env,
            capture_output=True,
            text=True,
            timeout=10.0,
            shell=False,
            check=False,
        )
        return {
            "attempted": True,
            "ok": proc.returncode == 0,
            "rc": proc.returncode,
            "detail": sanitize_error(proc.stdout or proc.stderr),
        }
    except Exception as exc:
        return {"attempted": True, "ok": False, "detail": sanitize_error(str(exc))}


def is_our_worker_process(pid: int) -> bool:
    if pid <= 1 or pid == os.getpid():
        return False
    proc_dir = Path(f"/proc/{pid}")
    try:
        if proc_dir.stat().st_uid != os.getuid():
            return False
        cmdline = (proc_dir / "cmdline").read_bytes().decode("utf-8", errors="ignore")
    except OSError:
        return False
    worker_script = str((SCRIPT_DIR / "worker.py").resolve())
    args = [part for part in cmdline.split("\x00") if part]
    return any(part == worker_script or part.endswith("/antigravity/worker.py") for part in args)


def stop_stale_worker(meta: dict[str, Any] | None, lock_path: Path) -> None:
    if not is_lock_held(lock_path):
        return
    pid: int | None = None
    try:
        raw_pid = lock_path.read_text(encoding="utf-8").strip()
        if raw_pid.isdigit():
            pid = int(raw_pid)
    except OSError:
        pid = None
    if pid is None and isinstance(meta, dict) and isinstance(meta.get("pid"), int):
        pid = meta["pid"]
    if pid is None or not is_our_worker_process(pid):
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


def start_worker_detached(project: str, state_dir: Path) -> tuple[bool, dict[str, Any] | None, str]:
    worker_script = SCRIPT_DIR / "worker.py"
    paths = worker_paths(project, state_dir)
    err_log = state_dir / f"worker-{paths['lock'].stem.removeprefix('worker-')}.stderr.log"

    fd = os.open(err_log, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        with os.fdopen(fd, "a", encoding="utf-8") as err_fh:
            subprocess.Popen(
                [sys.executable, str(worker_script), "--project", project],
                env=strip_sender_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=err_fh,
                start_new_session=True,
                close_fds=True,
            )
    except Exception as exc:
        return False, None, sanitize_error(str(exc))

    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        healthy, _reason, meta = inspect_worker(project, state_dir)
        if healthy and meta:
            return True, meta, "started"
        time.sleep(0.1)

    healthy, reason, meta = inspect_worker(project, state_dir)
    return healthy, meta, reason


def main() -> int:
    parser = argparse.ArgumentParser(description="Register current chat and ensure Antigravity Mandarin worker is running.")
    parser.add_argument("--project", default=None, help="Override project ID")
    parser.add_argument("--name", default=None, help="Optional chat display name for `mandarin register`")
    parser.add_argument("--workspace", default=None, help="Workspace path to associate with this project")
    parser.add_argument("--no-register", action="store_true", help="Skip `mandarin register`")
    parser.add_argument("--status", action="store_true", help="Only inspect worker health without starting")
    parser.add_argument("--json", action="store_true", help="Output JSON")
    args = parser.parse_args()

    state_dir = get_state_dir()
    project = normalize_project(args.project if args.project is not None else os.environ.get("ANTIGRAVITY_PROJECT_ID"))
    conv_id = os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "").strip()
    root_id = os.environ.get("ANTIGRAVITY_ROOT_CONVERSATION_ID", "").strip()
    is_subagent = bool(conv_id and root_id and conv_id != root_id)
    workspace = args.workspace or os.getcwd()

    if not args.status:
        remember_workspace_project(state_dir, workspace, project)

    reg_info: dict[str, Any] = {"attempted": False}
    if not args.status and not args.no_register and not is_subagent:
        reg_info = register_chat(conv_id, project, args.name)
    elif is_subagent:
        reg_info = {"attempted": False, "reason": "subagent_skipped"}

    healthy, reason, meta = inspect_worker(project, state_dir)

    if args.status:
        out = {
            "ok": healthy,
            "project": project,
            "worker_status": reason,
            "meta": meta,
            "mandarin_bin_present": os.path.isfile(get_mandarin_bin()),
            "agy_bin": resolve_agy_bin(),
        }
        print(json.dumps(out, ensure_ascii=False, indent=2) if args.json else f"project={project} worker={reason} pid={meta.get('pid') if meta else None}")
        return 0 if healthy else 1

    ls_address = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
    has_csrf = bool(os.environ.get("ANTIGRAVITY_CSRF_TOKEN"))
    agy_bin = resolve_agy_bin()

    if not ls_address or not has_csrf:
        out = {
            "ok": False,
            "error": "missing_antigravity_auth_env",
            "project": project,
            "worker_status": reason,
            "register": reg_info,
        }
        print(json.dumps(out, ensure_ascii=False, indent=2) if args.json else f"ERROR: missing ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN (project={project})")
        return 2

    if not agy_bin:
        out = {"ok": False, "error": "agy_bin_not_found", "project": project, "register": reg_info}
        print(json.dumps(out, ensure_ascii=False, indent=2) if args.json else "ERROR: check MANDARIN_AGY_BIN")
        return 2

    cur_ok, cur_instance = check_ls_healthz(ls_address)
    if not cur_ok:
        out = {"ok": False, "error": "current_ls_healthz_failed", "ls_address": ls_address, "project": project, "register": reg_info}
        print(json.dumps(out, ensure_ascii=False, indent=2) if args.json else f"ERROR: healthz failed on {ls_address}")
        return 1

    same_binding = (
        healthy
        and isinstance(meta, dict)
        and meta.get("ls_address") == ls_address
        and (not cur_instance or not meta.get("instance_id") or meta.get("instance_id") == cur_instance)
    )
    if same_binding:
        out = {
            "ok": True,
            "action": "already_running",
            "project": project,
            "meta": meta,
            "register": reg_info,
        }
        print(json.dumps(out, ensure_ascii=False, indent=2) if args.json else f"OK: worker already running (project={project}, pid={meta.get('pid')}, ls={ls_address})")
        return 0

    paths = worker_paths(project, state_dir)
    if is_lock_held(paths["lock"]):
        stop_stale_worker(meta, paths["lock"])

    started, new_meta, detail = start_worker_detached(project, state_dir)
    out = {
        "ok": started,
        "action": "restarted" if meta else "started",
        "detail": detail,
        "project": project,
        "meta": new_meta,
        "register": reg_info,
        "checked_at": utc_now(),
    }
    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
    else:
        pid = new_meta.get("pid") if isinstance(new_meta, dict) else None
        print(f"{'OK' if started else 'ERROR'}: worker {out['action']} ({detail}, project={project}, pid={pid}, ls={ls_address})")
    return 0 if started else 1


if __name__ == "__main__":
    raise SystemExit(main())
