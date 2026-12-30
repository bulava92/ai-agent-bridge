#!/usr/bin/env python3
"""Persistent SSH Mandarin delivery worker for local Antigravity on macOS."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from common import (
    ARCHIVED_FIELD_RE,
    TITLE_FIELD_RE,
    UUID_RE,
    check_ls_healthz,
    get_agentapi_bin,
    get_agy_bin,
    get_agy_home,
    get_ssh_host,
    get_state_dir,
    normalize_project,
    sanitize_error,
    save_json_atomic,
    strip_sender_env,
    utc_now,
    worker_paths,
)

WAIT_SEC = 20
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


class RemoteStream:
    def __init__(self, ssh_host: str) -> None:
        self.ssh_host = ssh_host
        self.proc: subprocess.Popen[str] | None = None

    def close(self) -> None:
        if self.proc is not None:
            try:
                if self.proc.stdin:
                    self.proc.stdin.close()
                self.proc.terminate()
                self.proc.wait(timeout=2.0)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
            self.proc = None

    def ensure(self) -> subprocess.Popen[str]:
        if self.proc is not None and self.proc.poll() is None:
            return self.proc
        self.close()
        self.proc = subprocess.Popen(
            ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", self.ssh_host],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        return self.proc

    def call(self, req: dict[str, Any]) -> dict[str, Any]:
        proc = self.ensure()
        assert proc.stdin is not None and proc.stdout is not None
        try:
            proc.stdin.write(json.dumps(req, ensure_ascii=False) + "\n")
            proc.stdin.flush()
            line = proc.stdout.readline()
            if not line:
                stderr = ""
                if proc.stderr:
                    try:
                        stderr = proc.stderr.read()
                    except Exception:
                        pass
                self.close()
                raise RuntimeError(f"ssh stream closed: {sanitize_error(stderr)}")
            return json.loads(line)
        except Exception:
            self.close()
            raise


def read_meta(agy_home: Path, chat_id: str) -> tuple[str, bool]:
    pb = agy_home / "annotations" / f"{chat_id}.pbtxt"
    try:
        data = pb.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return "", False
    title = ""
    m = TITLE_FIELD_RE.search(data)
    if m:
        try:
            title = json.loads(m.group(1))
        except Exception:
            title = ""
    am = ARCHIVED_FIELD_RE.search(data)
    archived = bool(am and am.group(1) == "true")
    return title, archived


def read_title(agy_home: Path, chat_id: str) -> str:
    title, _ = read_meta(agy_home, chat_id)
    return title


def read_titles(agy_home: Path, ids: list[str]) -> dict[str, Any]:
    root = agy_home / "conversations"
    if not root.is_dir():
        return {}
    children: set[str] = set()
    for p in (agy_home / "brain").glob("*/.system_generated/subagents/*.json"):
        children.add(p.stem)
    out: dict[str, Any] = {}
    for cid in ids:
        if cid in children:
            out[cid] = {"Subagent": True}
            continue
        if not UUID_RE.match(cid):
            continue
        db = root / f"{cid}.db"
        if db.exists():
            title, archived = read_meta(agy_home, cid)
            info: dict[str, Any] = {"Title": title, "Archived": archived}
            log_file = agy_home / "brain" / cid / ".system_generated/logs/transcript_full.jsonl"
            if log_file.exists():
                info["UpdatedAt"] = int(log_file.stat().st_mtime)
            out[cid] = info
        else:
            if not (agy_home / "brain" / cid).exists() and not (agy_home / "annotations" / f"{cid}.pbtxt").exists():
                out[cid] = None
    return out


def parse_transcript(agy_home: Path, target: str) -> tuple[str, list[dict[str, str]], str | None]:
    log_file = agy_home / "brain" / target / ".system_generated/logs/transcript_full.jsonl"
    if not log_file.is_file():
        return "", [], "no local transcript"
    state = ""
    entries: list[dict[str, str]] = []
    try:
        with log_file.open(encoding="utf-8", errors="replace") as fh:
            for raw in fh:
                raw = raw.strip()
                if not raw:
                    continue
                step = json.loads(raw)
                st = step.get("type") or step.get("Type") or ""
                src = step.get("source") or step.get("Source") or ""
                content = step.get("content") or step.get("Content") or ""
                status = step.get("status") or step.get("Status") or ""
                tool_calls = step.get("tool_calls") or []
                if st == "USER_INPUT" and src == "USER_EXPLICIT":
                    state = "active"
                    if content.startswith("<USER_REQUEST>") and "</USER_REQUEST>" in content:
                        body = content[len("<USER_REQUEST>"):].split("</USER_REQUEST>", 1)[0].strip()
                        entries.append({"role": "user", "text": body})
                elif st == "PLANNER_RESPONSE" and src == "MODEL":
                    state = "active"
                    if status == "DONE" and content and not tool_calls:
                        state = "idle"
                        entries.append({"role": "assistant", "text": content})
                elif st == "ERROR_MESSAGE":
                    state = "failed"
    except Exception:
        return "", [], "transcript unavailable"
    return state, entries, None


def set_archived(target: str, archived: bool) -> dict[str, Any]:
    addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
    csrf = os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "")
    if not addr or not csrf:
        return {"error": "Antigravity auth unavailable"}
    body = json.dumps({"conversationId": target, "annotations": {"archived": archived}}).encode("utf-8")
    req = urllib.request.Request(
        f"http://{addr}/product.v1.ConversationService/UpdateConversation",
        data=body,
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": csrf,
        },
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10.0) as resp:
            if resp.status != 200:
                return {"error": f"UpdateConversation failed ({resp.status})"}
            return {"id": target}
    except urllib.error.HTTPError as exc:
        return {"error": f"UpdateConversation failed ({exc.code})"}
    except Exception:
        return {"error": "UpdateConversation unreachable"}


def execute_task(task: dict[str, Any], agy_home: Path, agentapi_bin: str, agy_bin: str) -> dict[str, Any]:
    action = str(task.get("Action") or "")
    target = str(task.get("Target") or "")
    if action in ("archive", "restore"):
        return set_archived(target, action == "archive")
    if action == "check-model":
        model = str(task.get("Model") or "")
        try:
            proc = subprocess.run([agy_bin, "models"], capture_output=True, text=True, timeout=10.0, check=False)
            if proc.returncode == 0 and any(line.split()[0] == model for line in proc.stdout.splitlines() if line.strip()):
                return {"model": model}
        except Exception:
            pass
        return {"error": "Antigravity model unavailable or catalog inaccessible"}
    if action == "create":
        cmd = [agentapi_bin, "new-conversation", f"--title={task.get('Title') or ''}"]
        if task.get("Model"):
            cmd.append(f"--model={task['Model']}")
        cmd.append(str(task.get("Text") or ""))
        try:
            proc = subprocess.run(cmd, env=strip_sender_env(), capture_output=True, text=True, timeout=25.0, check=False)
            data = json.loads(proc.stdout or "{}")
            cid = (data.get("response") or {}).get("newConversation", {}).get("conversationId", "")
            if proc.returncode == 0 and UUID_RE.match(cid):
                return {"id": cid, "title": str(task.get("Title") or ""), "state": "active"}
        except Exception:
            pass
        return {"error": "new-conversation not confirmed, check list before retrying"}
    state, entries, err = parse_transcript(agy_home, target)
    if err:
        return {"error": err}
    view: dict[str, Any] = {"id": target, "title": read_title(agy_home, target), "state": state}
    if action == "chat-status":
        return view
    if action == "result":
        for e in reversed(entries):
            if e["role"] == "assistant":
                view["entries"] = [e]
                break
        return view
    if action == "search":
        needle = str(task.get("Text") or "").lower()
        entries = [e for e in entries if needle in e["text"].lower()]
    offset = int(task.get("Offset") or 0)
    page = entries[offset:offset + 20]
    view["entries"] = page
    if offset + len(page) < len(entries):
        view["next"] = offset + len(page)
    return view


def deliver_message(agentapi_bin: str, msg: dict[str, Any]) -> tuple[bool, str, bool]:
    msg_id = str(msg.get("id") or "").strip()
    recipient = str(msg.get("to") or "").strip()
    text = str(msg.get("text") or "")
    if not msg_id or not recipient:
        return False, "invalid_message_payload", False
    title = str(msg.get("label") or "🍊 Mandarin")[:MAX_TITLE_LEN]
    body = f"{title}\n{text}"
    try:
        proc = subprocess.run(
            [agentapi_bin, "send-message", f"--title={title}", recipient, body],
            env=strip_sender_env(),
            capture_output=True,
            text=True,
            timeout=30.0,
            shell=False,
            check=False,
        )
    except Exception as exc:
        return False, sanitize_error(str(exc)), False
    detail = proc.stderr or proc.stdout
    for is_out, stream in ((True, proc.stdout), (False, proc.stderr)):
        if not stream:
            continue
        try:
            parsed = json.loads(stream)
        except ValueError:
            continue
        if isinstance(parsed, dict) and parsed.get("error"):
            detail = str(parsed["error"])
            break
        if is_out and proc.returncode == 0 and isinstance(parsed, dict):
            return True, "delivered", False
    detail = sanitize_error(detail)
    stale = any(m in detail.lower() for m in ("401", "csrf", "connection refused", "connect:", "eof", "unavailable"))
    return False, detail or f"exit_code={proc.returncode}", stale


def main() -> int:
    parser = argparse.ArgumentParser(description="Mandarin macOS Antigravity persistent SSH worker.")
    parser.add_argument("--project", default=None)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    project = normalize_project(args.project if args.project is not None else os.environ.get("ANTIGRAVITY_PROJECT_ID"))
    ls_address = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
    if not ls_address or not os.environ.get("ANTIGRAVITY_CSRF_TOKEN"):
        print("ERROR: missing ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN", file=sys.stderr)
        return 2
    agentapi_bin = get_agentapi_bin()
    agy_bin = get_agy_bin()
    agy_home = get_agy_home()
    if not (os.path.isfile(agentapi_bin) and os.access(agentapi_bin, os.X_OK)):
        print(f"ERROR: missing agentapi binary at {agentapi_bin}", file=sys.stderr)
        return 2

    state_dir = get_state_dir()
    paths = worker_paths(project, state_dir)
    lock_fh = acquire_lock(paths["lock"])
    if lock_fh is None:
        return 0

    stop = False
    def _handle_sig(_signum: int, _frame: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    health_ok, instance_id = check_ls_healthz(ls_address)
    save_json_atomic(paths["meta"], {
        "pid": os.getpid(),
        "worker_mtime_ns": Path(__file__).stat().st_mtime_ns,
        "project": project,
        "ls_address": ls_address,
        "instance_id": instance_id,
        "agentapi_bin": agentapi_bin,
        "ssh_host": get_ssh_host(),
        "started_at": utc_now(),
        "healthz_ok_at_start": health_ok,
    })
    log_event(paths["log"], "worker_started", pid=os.getpid(), project=project, ssh_host=get_ssh_host())

    stream = RemoteStream(get_ssh_host())
    last_healthz = time.monotonic()
    healthz_fails = 0
    try:
        while not stop:
            now = time.monotonic()
            if not args.once and (now - last_healthz) >= HEALTHZ_INTERVAL_SEC:
                last_healthz = now
                ok, inst = check_ls_healthz(ls_address)
                if not ok or (instance_id and inst and inst != instance_id):
                    healthz_fails += 1
                    log_event(paths["log"], "healthz_failed", count=healthz_fails, instance=inst)
                    if healthz_fails >= MAX_HEALTHZ_FAILURES:
                        break
                else:
                    healthz_fails = 0
            try:
                resp = stream.call({
                    "Action": "take",
                    "Agent": "antigravity",
                    "Project": project,
                    "WaitSec": 0 if args.once else WAIT_SEC,
                })
            except Exception as exc:
                log_event(paths["log"], "stream_error", detail=sanitize_error(str(exc)))
                if args.once:
                    return 1
                time.sleep(ERROR_BACKOFF_SEC)
                continue

            if resp.get("Error"):
                log_event(paths["log"], "broker_error", detail=sanitize_error(str(resp["Error"])))
                if args.once:
                    return 1
                time.sleep(ERROR_BACKOFF_SEC)
                continue

            if resp.get("Task"):
                task = resp["Task"]
                view = execute_task(task, agy_home, agentapi_bin, agy_bin)
                stream.call({
                    "Action": "complete",
                    "Agent": "antigravity",
                    "Project": project,
                    "Key": task.get("Key", ""),
                    "View": view,
                })
                log_event(paths["log"], "task_completed", action=task.get("Action"), ok=not view.get("error"))
            elif resp.get("Message") and resp["Message"].get("id"):
                msg = resp["Message"]
                ok, detail, stale = deliver_message(agentapi_bin, msg)
                stream.call({
                    "Action": "ack" if ok else "fail",
                    "Agent": "antigravity",
                    "Project": project,
                    "Target": msg["id"],
                })
                log_event(paths["log"], "delivered" if ok else "delivery_failed", id=msg["id"], to=msg.get("to"), detail=detail)
                if stale:
                    break
            elif resp.get("Watch"):
                cid = resp["Watch"]
                st, _, err = parse_transcript(agy_home, cid)
                if not err and st in ("idle", "failed"):
                    stream.call({
                        "Action": "finished",
                        "Agent": "antigravity",
                        "Project": project,
                        "Target": cid,
                        "Text": "ready" if st == "idle" else "failed",
                    })
                    log_event(paths["log"], "watch_notified", child=cid, state=st)
            elif resp.get("Refresh"):
                titles = read_titles(agy_home, resp["Refresh"])
                if titles:
                    stream.call({
                        "Action": "titles",
                        "Agent": "antigravity",
                        "Project": project,
                        "Titles": titles,
                    })
                    log_event(paths["log"], "titles_refreshed", count=len(titles))

            if args.once:
                break
    finally:
        stream.close()
        log_event(paths["log"], "worker_stopped", pid=os.getpid())
        try:
            lock_fh.close()
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
