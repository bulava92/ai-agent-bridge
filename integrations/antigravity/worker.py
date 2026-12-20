#!/usr/bin/env python3
"""Per-project Mandarin delivery worker for Antigravity.

Polls `mandarin take <project>` every 2s, delivers each message to the target
Antigravity conversation via `agy agentapi send-message`, then calls
`mandarin ack <id>` on success or `mandarin fail <id>` on error.

Auth tokens (`ANTIGRAVITY_CSRF_TOKEN`) remain strictly in process memory.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import re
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
    normalize_project,
    resolve_agy_bin,
    sanitize_error,
    save_json_atomic,
    sender_database,
    utc_now,
    worker_paths,
)

DEFAULT_POLL_SEC = 2.0
ERROR_BACKOFF_SEC = 5.0
HEALTHZ_INTERVAL_SEC = 30.0
MAX_HEALTHZ_FAILURES = 3
MAX_TITLE_LEN = 120


def log_event(log_path: Path, event: str, **fields: Any) -> None:
    entry = {"ts": utc_now(), "event": event, **fields}
    line = json.dumps(entry, ensure_ascii=False) + "\n"
    try:
        fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8") as fh:
            fh.write(line)
    except OSError:
        pass


def acquire_lock(lock_path: Path) -> Any:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    fh = os.fdopen(fd, "r+", encoding="utf-8")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fh.close()
        return None
    fh.seek(0)
    fh.truncate()
    fh.write(f"{os.getpid()}\n")
    fh.flush()
    return fh


def run_mandarin(mandarin_bin: str, args: list[str], timeout: float = 15.0) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            [mandarin_bin, *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            shell=False,
            check=False,
        )
        return proc.returncode, proc.stdout, proc.stderr
    except Exception as exc:
        return 1, "", sanitize_error(str(exc))


def deliver_message(agy_bin: str, msg: dict[str, Any]) -> tuple[bool, str, bool]:
    """Deliver a bridge message via `agentapi send-message`.

    Returns (ok, detail, maybe_auth_stale).
    """
    msg_id = str(msg.get("id") or "").strip()
    recipient = str(msg.get("to") or "").strip()
    text = str(msg.get("text") or "")

    if not msg_id or not recipient:
        return False, "invalid_message_payload", False

    title = msg["label"][:MAX_TITLE_LEN]
    body = f"{title}\n{text}"

    try:
        proc = subprocess.run(
            [agy_bin, "agentapi", "send-message", f"--title={title}", recipient, body],
            capture_output=True,
            text=True,
            timeout=30.0,
            shell=False,
            check=False,
        )
    except Exception as exc:
        return False, sanitize_error(str(exc)), False

    # agentapi can exit nonzero with a JSON error on either stream. Decode
    # it before matching the quoted conversation ID or truncating the log.
    detail = proc.stderr or proc.stdout
    for is_output, stream in ((True, proc.stdout), (False, proc.stderr)):
        if not stream:
            continue
        try:
            parsed = json.loads(stream)
        except ValueError:
            continue
        if isinstance(parsed, dict) and parsed.get("error"):
            detail = str(parsed["error"])
            break
        if is_output and proc.returncode == 0 and isinstance(parsed, dict):
            return True, "delivered", False

    detail = sanitize_error(detail)
    stale_hint = any(
        marker in detail.lower()
        for marker in ("401", "csrf", "connection refused", "connect:", "eof", "unavailable")
    )
    reason = f"exit_code={proc.returncode}" if proc.returncode else "invalid_agentapi_json"
    return False, detail or reason, stale_hint


def main() -> int:
    parser = argparse.ArgumentParser(description="Mandarin Antigravity per-project delivery worker.")
    parser.add_argument("--project", default=None, help="Project ID (defaults to ANTIGRAVITY_PROJECT_ID or '-')")
    parser.add_argument("--poll-sec", type=float, default=DEFAULT_POLL_SEC, help="Polling interval in seconds")
    parser.add_argument("--once", action="store_true", help="Poll once, process at most one message, and exit")
    args = parser.parse_args()

    project = normalize_project(args.project if args.project is not None else os.environ.get("ANTIGRAVITY_PROJECT_ID"))
    ls_address = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
    has_csrf = bool(os.environ.get("ANTIGRAVITY_CSRF_TOKEN"))
    agy_bin = resolve_agy_bin()

    if not ls_address or not has_csrf:
        print("ERROR: missing ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN in environment", file=sys.stderr)
        return 2
    if not agy_bin:
        print("ERROR: check MANDARIN_AGY_BIN", file=sys.stderr)
        return 2

    state_dir = get_state_dir()
    paths = worker_paths(project, state_dir)
    lock_fh = acquire_lock(paths["lock"])
    if lock_fh is None:
        print(f"Worker already running for project {project}", file=sys.stderr)
        return 0

    health_ok, instance_id = check_ls_healthz(ls_address)
    meta = {
        "pid": os.getpid(),
        "worker_mtime_ns": Path(__file__).stat().st_mtime_ns,
        "project": project,
        "ls_address": ls_address,
        "instance_id": instance_id,
        "agy_bin": agy_bin,
        "started_at": utc_now(),
        "healthz_ok_at_start": health_ok,
    }
    sender_db = sender_database()
    if sender_db:
        meta["sender_db"] = str(sender_db)
    save_json_atomic(paths["meta"], meta, mode=0o600)

    stop_state = {"stop": False}

    def _on_signal(signum: int, _frame: Any) -> None:
        stop_state["stop"] = True
        log_event(paths["log"], "worker_stopping", signal=signum, project=project)

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    log_event(
        paths["log"],
        "worker_started",
        pid=os.getpid(),
        project=project,
        ls_address=ls_address,
        instance_id=instance_id,
        once=args.once,
    )

    last_healthz = time.monotonic()
    healthz_failures = 0
    logged_missing_mandarin = False

    try:
        while not stop_state["stop"]:
            now = time.monotonic()
            if not args.once and (now - last_healthz) >= HEALTHZ_INTERVAL_SEC:
                last_healthz = now
                ok_hz, cur_inst = check_ls_healthz(ls_address)
                if not ok_hz:
                    healthz_failures += 1
                    if healthz_failures >= MAX_HEALTHZ_FAILURES:
                        log_event(paths["log"], "ls_stale_exit", reason="healthz_failed", project=project)
                        break
                elif instance_id and cur_inst and cur_inst != instance_id:
                    log_event(paths["log"], "ls_stale_exit", reason="instance_changed", project=project)
                    break
                else:
                    healthz_failures = 0

            mandarin_bin = get_mandarin_bin()
            if not (os.path.isfile(mandarin_bin) and os.access(mandarin_bin, os.X_OK)):
                if not logged_missing_mandarin:
                    log_event(paths["log"], "mandarin_bin_missing", path=mandarin_bin, project=project)
                    logged_missing_mandarin = True
                if args.once:
                    return 0
                time.sleep(ERROR_BACKOFF_SEC)
                continue
            logged_missing_mandarin = False

            rc, stdout, stderr = run_mandarin(mandarin_bin, ["take", project], timeout=15.0)
            if rc != 0:
                log_event(paths["log"], "take_error", rc=rc, error=sanitize_error(stderr or stdout), project=project)
                if args.once:
                    return 1
                time.sleep(ERROR_BACKOFF_SEC)
                continue

            raw = stdout.strip()
            if not raw or raw == "{}":
                if args.once:
                    return 0
                time.sleep(max(0.5, args.poll_sec))
                continue

            try:
                msg = json.loads(raw)
            except ValueError:
                log_event(paths["log"], "take_invalid_json", raw=sanitize_error(raw), project=project)
                if args.once:
                    return 1
                time.sleep(ERROR_BACKOFF_SEC)
                continue

            if not isinstance(msg, dict) or not msg.get("id"):
                if args.once:
                    return 0
                time.sleep(max(0.5, args.poll_sec))
                continue

            msg_id = str(msg["id"])
            ok, detail, maybe_stale = deliver_message(agy_bin, msg)
            if ok:
                ack_rc, ack_out, ack_err = run_mandarin(mandarin_bin, ["ack", msg_id], timeout=15.0)
                log_event(
                    paths["log"],
                    "delivered",
                    msg_id=msg_id,
                    to=msg.get("to"),
                    ack_ok=(ack_rc == 0),
                    ack_err=sanitize_error(ack_err or ack_out) if ack_rc != 0 else None,
                )
            else:
                fail_rc, fail_out, fail_err = run_mandarin(mandarin_bin, ["fail", msg_id], timeout=15.0)
                log_event(
                    paths["log"],
                    "delivery_failed",
                    msg_id=msg_id,
                    to=msg.get("to"),
                    error=detail,
                    fail_ok=(fail_rc == 0),
                    fail_err=sanitize_error(fail_err or fail_out) if fail_rc != 0 else None,
                )
                # Keep serving control requests (including new-conversation).
                # The next authorized chat can rebind via ensure.py. Only the
                # broker retries the original ID, never a second local send.
                if not meta.get("sender_missing") and re.search(
                    r"\bsender conversation [^\w\s]?[0-9a-f-]{36}[^\w\s]? not found\b", detail, re.I
                ):
                    meta["sender_missing"] = True
                    save_json_atomic(paths["meta"], meta)
                if maybe_stale:
                    ok_hz, cur_inst = check_ls_healthz(ls_address)
                    if not ok_hz or (instance_id and cur_inst and cur_inst != instance_id):
                        log_event(paths["log"], "ls_stale_exit", reason="delivery_auth_or_conn_failed", project=project)
                        if args.once:
                            return 1
                        break

            if args.once:
                return 0 if ok else 1

    finally:
        try:
            paths["meta"].unlink(missing_ok=True)
        except OSError:
            pass
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
            lock_fh.close()
        except OSError:
            pass
        log_event(paths["log"], "worker_stopped", pid=os.getpid(), project=project)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
