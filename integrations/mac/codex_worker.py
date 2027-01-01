#!/usr/bin/env python3
"""Persistent SSH Mandarin delivery worker for the macOS Codex desktop app."""

from __future__ import annotations

import argparse
import base64
import fcntl
import json
import os
import re
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from common import (
    UUID_RE,
    get_ssh_host,
    sanitize_error,
    utc_now,
)

WAIT_SEC = 20
ERROR_BACKOFF_SEC = 5.0
APP_CODEX_BIN = "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"
CLI_CODEX_BIN = str(Path.home() / ".local/bin/codex")
MODEL_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,119}$")
EFFORT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
SLOW_RPC_TIMEOUT = 20.0
LIST_RPC_TIMEOUT = 10.0
CODEX_SOURCE_KINDS = [
    "cli",
    "vscode",
    "exec",
    "appServer",
    "subAgent",
    "subAgentReview",
    "subAgentCompact",
    "subAgentThreadSpawn",
    "subAgentOther",
    "unknown",
]


class RPCError(RuntimeError):
    def __init__(self, message: str, code: int | None = None, not_loaded: bool = False, detail: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.not_loaded = not_loaded
        self.detail = detail


def get_codex_bin() -> str:
    env_bin = os.environ.get("MANDARIN_CODEX_BIN")
    if env_bin and os.access(env_bin, os.X_OK):
        return env_bin
    if os.access(APP_CODEX_BIN, os.X_OK):
        return APP_CODEX_BIN
    return CLI_CODEX_BIN


def get_codex_home() -> Path:
    return Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex"))


def get_codex_socket(codex_home: Path) -> Path:
    env_sock = os.environ.get("MANDARIN_CODEX_SOCKET")
    if env_sock:
        return Path(env_sock)
    return codex_home / "app-server-control" / "app-server-control.sock"


def get_default_workspace() -> str:
    return os.environ.get("MANDARIN_WORKSPACE") or str(Path.home())


def get_state_dir() -> Path:
    return Path(os.environ.get("MANDARIN_CODEX_STATE_DIR") or (Path.home() / ".local/state/mandarin-codex"))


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


class AppServerClient:
    """Minimal RFC 6455 WebSocket JSON-RPC client over app-server-control.sock."""

    def __init__(self, sock_path: Path, timeout: float = 8.0) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        self.sock.connect(str(sock_path))
        self._rest = b""
        self._next_id = 1
        try:
            self._handshake()
            self._initialize()
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> AppServerClient:
        return self

    def __exit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> None:
        self.close()

    def _handshake(self) -> None:
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            "GET / HTTP/1.1\r\n"
            "Host: localhost\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(req.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("app-server handshake EOF")
            buf += chunk
        head, self._rest = buf.split(b"\r\n\r\n", 1)
        if b"101 " not in head.splitlines()[0]:
            raise RuntimeError("app-server handshake failed")

    def _read_exact(self, n: int) -> bytes:
        while len(self._rest) < n:
            chunk = self.sock.recv(max(4096, n - len(self._rest)))
            if not chunk:
                raise RuntimeError("app-server connection closed")
            self._rest += chunk
        out, self._rest = self._rest[:n], self._rest[n:]
        return out

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        mask = os.urandom(4)
        header = bytearray([0x80 | opcode])
        ln = len(payload)
        if ln < 126:
            header.append(0x80 | ln)
        elif ln < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", ln))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", ln))
        header.extend(mask)
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + masked)

    def _send_json(self, obj: dict[str, Any]) -> None:
        self._send_frame(0x1, json.dumps(obj, ensure_ascii=False).encode("utf-8"))

    def _recv_json(self) -> dict[str, Any]:
        chunks: list[bytes] = []
        while True:
            b1, b2 = self._read_exact(2)
            fin = (b1 >> 7) & 1
            op = b1 & 0x0F
            masked = (b2 >> 7) & 1
            ln = b2 & 0x7F
            if ln == 126:
                ln = struct.unpack("!H", self._read_exact(2))[0]
            elif ln == 127:
                ln = struct.unpack("!Q", self._read_exact(8))[0]
            mkey = self._read_exact(4) if masked else b""
            data = self._read_exact(ln)
            if masked:
                data = bytes(b ^ mkey[i & 3] for i, b in enumerate(data))
            if op == 8:
                raise RuntimeError("app-server closed socket")
            if op == 9:
                self._send_frame(0xA, data)
                continue
            if op == 10:
                continue
            chunks.append(data)
            if fin:
                return json.loads(b"".join(chunks).decode("utf-8"))

    def _initialize(self) -> None:
        self.rpc("initialize", {"clientInfo": {"name": "mandarin", "version": "1"}})
        self._send_json({"method": "initialized"})

    def rpc(self, method: str, params: dict[str, Any], timeout: float | None = None) -> dict[str, Any]:
        req_id = self._next_id
        self._next_id += 1
        prev_timeout = self.sock.gettimeout()
        if timeout is not None:
            self.sock.settimeout(timeout)
        try:
            self._send_json({"id": req_id, "method": method, "params": params})
            while True:
                msg = self._recv_json()
                if msg.get("id") != req_id or "method" in msg:
                    continue
                err = msg.get("error")
                if err:
                    code = err.get("code") if isinstance(err, dict) else None
                    text = str(err.get("message") or "").strip() if isinstance(err, dict) else str(err).strip()
                    not_loaded = method == "thread/read" and code == -32600 and text.startswith("thread not loaded: ")
                    summary = f"{method} failed ({code}: {text})" if text else f"{method} failed"
                    raise RPCError(summary, code=code, not_loaded=not_loaded, detail=text)
                res = msg.get("result")
                return res if isinstance(res, dict) else {}
        finally:
            if timeout is not None:
                try:
                    self.sock.settimeout(prev_timeout)
                except OSError:
                    pass


def connect_app_server(codex_bin: str, codex_home: Path, auto_start: bool = True) -> AppServerClient:
    sock_path = get_codex_socket(codex_home)
    try:
        return AppServerClient(sock_path)
    except OSError:
        if not auto_start:
            raise
    subprocess.run(
        [codex_bin, "app-server", "daemon", "start"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=15.0,
        check=False,
    )
    deadline = time.monotonic() + 4.0
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return AppServerClient(sock_path)
        except OSError as exc:
            last_err = exc
            time.sleep(0.2)
    raise last_err or FileNotFoundError(str(sock_path))


def state_db_path(codex_home: Path) -> Path | None:
    dbs = sorted(codex_home.glob("state_*.sqlite"))
    return dbs[-1] if dbs else None


def query_threads(codex_home: Path, ids: list[str]) -> dict[str, Any]:
    db_path = state_db_path(codex_home)
    if not db_path or not ids:
        return {}
    out: dict[str, Any] = {}
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=2.0)
    except sqlite3.Error:
        return {}
    try:
        cur = conn.cursor()
        for cid in ids:
            if not UUID_RE.match(cid):
                continue
            row = cur.execute(
                "SELECT title, updated_at, source, archived FROM threads WHERE id = ?",
                (cid,),
            ).fetchone()
            if row is None:
                out[cid] = None
                continue
            title, updated_at, source, archived = row
            src = str(source or "").lower()
            if "subagent" in src or "sub_agent" in src:
                out[cid] = {"Subagent": True}
                continue
            info: dict[str, Any] = {"Title": str(title or ""), "Archived": bool(archived)}
            if isinstance(updated_at, int) and updated_at > 0:
                info["UpdatedAt"] = updated_at
            out[cid] = info
    except sqlite3.Error:
        return {}
    finally:
        conn.close()
    return out


def codex_model_available(ws: AppServerClient, model_id: str, effort: str) -> bool:
    if model_id and not MODEL_ID_RE.match(model_id):
        return False
    if effort and not EFFORT_RE.match(effort):
        return False
    if not model_id and not effort:
        return True
    params: dict[str, Any] = {"limit": 100}
    any_effort = False
    has_default = False
    default_supports_effort = False
    while True:
        page = ws.rpc("model/list", params)
        data = page.get("data") or []
        for item in data:
            if not isinstance(item, dict):
                continue
            efforts = {
                str(e.get("reasoningEffort") or "")
                for e in (item.get("supportedReasoningEfforts") or [])
                if isinstance(e, dict)
            }
            if model_id:
                if item.get("model") == model_id or item.get("id") == model_id:
                    return (not effort) or (effort in efforts)
                continue
            is_default = bool(item.get("isDefault"))
            if effort in efforts:
                any_effort = True
                if is_default:
                    default_supports_effort = True
            if is_default:
                has_default = True
        nxt = str(page.get("nextCursor") or "")
        if not nxt or params.get("cursor") == nxt:
            if not model_id:
                return default_supports_effort if has_default else any_effort
            return False
        params["cursor"] = nxt


def build_thread_view(task: dict[str, Any], th: dict[str, Any]) -> dict[str, Any]:
    action = str(task.get("Action") or "")
    status_obj = th.get("status") if isinstance(th.get("status"), dict) else {}
    state = str(status_obj.get("type") or "")
    entries: list[dict[str, str]] = []
    turns = th.get("turns") if isinstance(th.get("turns"), list) else []
    for turn in turns:
        if not isinstance(turn, dict):
            continue
        for item in (turn.get("items") or []):
            if not isinstance(item, dict):
                continue
            itype = item.get("type")
            if itype == "userMessage":
                for part in (item.get("content") or []):
                    if isinstance(part, dict) and part.get("type") == "text":
                        txt = str(part.get("text") or "")
                        if txt:
                            entries.append({"role": "user", "text": txt})
            elif itype == "agentMessage":
                txt = str(item.get("text") or "")
                phase = str(item.get("phase") or "")
                if txt and phase in ("", "final_answer"):
                    entries.append({"role": "assistant", "text": txt})
    if turns:
        last_status = str((turns[-1] or {}).get("status") or "")
        if last_status in ("failed", "interrupted"):
            state = last_status
        elif last_status == "inProgress":
            state = "active"
        elif last_status == "completed" and state == "notLoaded":
            state = "idle"
    if action == "watch" and state == "idle" and (not turns or str((turns[-1] or {}).get("status") or "") != "completed"):
        return {}
    view: dict[str, Any] = {
        "id": str(th.get("id") or task.get("Target") or ""),
        "title": str(th.get("name") or ""),
        "state": state,
    }
    if action == "chat-status":
        return view
    if action in ("result", "watch"):
        if state == "idle" and entries and entries[-1]["role"] == "assistant":
            view["entries"] = [entries[-1]]
        return view
    if action == "search":
        needle = str(task.get("Text") or "").lower()
        entries = [e for e in entries if needle in e["text"].lower()]
    tail = int(task.get("Tail") or 0)
    if tail > 0 and action in ("read", "search"):
        size = 0
        start = len(entries)
        for i in range(len(entries) - 1, -1, -1):
            if len(entries) - i > tail:
                break
            e = dict(entries[i])
            if len(e["text"]) > 128000:
                e["text"] = e["text"][:32000] + "…"
            if start < len(entries) and size >= 100000:
                break
            entries[i] = e
            size += len(e["text"])
            start = i
        view["entries"] = entries[start:]
        return view
    offset = int(task.get("Offset") or 0)
    page = entries[offset:offset + 20]
    view["entries"] = page
    if offset + len(page) < len(entries):
        view["next"] = offset + len(page)
    return view


def execute_task(task: dict[str, Any], codex_bin: str, codex_home: Path) -> dict[str, Any]:
    action = str(task.get("Action") or "")
    target = str(task.get("Target") or "")
    model = str(task.get("Model") or "")
    effort = str(task.get("Effort") or "")
    try:
        with connect_app_server(codex_bin, codex_home) as ws:
            if action == "check-model":
                if not codex_model_available(ws, model, effort):
                    return {"error": "Codex model or effort unavailable"}
                out: dict[str, Any] = {}
                if model:
                    out["model"] = model
                if effort:
                    out["effort"] = effort
                return out

            if action == "create":
                cwd = get_default_workspace()
                if target and UUID_RE.match(target):
                    try:
                        ref = ws.rpc("thread/read", {"threadId": target, "includeTurns": False})
                        ref_cwd = str((ref.get("thread") or {}).get("cwd") or "")
                        if ref_cwd:
                            cwd = ref_cwd
                    except Exception:
                        pass
                start_params: dict[str, Any] = {"cwd": cwd, "ephemeral": False}
                if model:
                    start_params["model"] = model
                started = ws.rpc("thread/start", start_params, timeout=SLOW_RPC_TIMEOUT)
                tid = str((started.get("thread") or {}).get("id") or "")
                if not UUID_RE.match(tid):
                    return {"error": "thread/start failed"}
                title = str(task.get("Title") or "")
                text = str(task.get("Text") or "")
                turn_params: dict[str, Any] = {
                    "threadId": tid,
                    "input": [{"type": "text", "text": text}],
                }
                if effort:
                    turn_params["effort"] = effort
                try:
                    ws.rpc("turn/start", turn_params, timeout=SLOW_RPC_TIMEOUT)
                except Exception:
                    return {"id": tid, "state": "turn_failed"}
                try:
                    ws.rpc("thread/name/set", {"threadId": tid, "name": title})
                except Exception:
                    title = ""
                return {"id": tid, "title": title, "state": "active"}

            if action in ("archive", "restore"):
                want_archived = action == "archive"
                method = "thread/archive" if want_archived else "thread/unarchive"
                try:
                    ws.rpc(method, {"threadId": target}, timeout=SLOW_RPC_TIMEOUT)
                except Exception as exc:
                    is_rpc = isinstance(exc, RPCError)
                    err_detail = sanitize_error(exc.detail) if is_rpc and exc.detail else ""
                    err_msg = f"{method} failed: {err_detail}" if err_detail else f"{method} failed"
                    list_params = {
                        "includedThreadIds": [target],
                        "archived": want_archived,
                        "modelProviders": [],
                        "sourceKinds": CODEX_SOURCE_KINDS,
                        "limit": 1,
                    }
                    chk_ws = ws if is_rpc else connect_app_server(codex_bin, codex_home)
                    try:
                        chk = chk_ws.rpc("thread/list", list_params, timeout=LIST_RPC_TIMEOUT)
                        if not (chk.get("data") or []):
                            if not want_archived or "no rollout found" not in str(exc):
                                return {"error": err_msg}
                            live = chk_ws.rpc(
                                "thread/list",
                                {
                                    "includedThreadIds": [target],
                                    "archived": False,
                                    "modelProviders": [],
                                    "sourceKinds": CODEX_SOURCE_KINDS,
                                    "limit": 1,
                                },
                                timeout=LIST_RPC_TIMEOUT,
                            )
                            if live.get("data"):
                                return {"error": err_msg}
                    finally:
                        if chk_ws is not ws:
                            chk_ws.close()
                return {"id": target}

            if action == "watch":
                meta = ws.rpc("thread/read", {"threadId": target, "includeTurns": False})
                mth = meta.get("thread") if isinstance(meta.get("thread"), dict) else {}
                mstat = mth.get("status") if isinstance(mth.get("status"), dict) else {}
                if mstat.get("type") == "active":
                    return {}

            read_timeout = SLOW_RPC_TIMEOUT if action != "chat-status" else 8.0
            read = ws.rpc("thread/read", {"threadId": target, "includeTurns": action != "chat-status"}, timeout=read_timeout)
            th = read.get("thread") if isinstance(read.get("thread"), dict) else {}
            return build_thread_view(task, th)
    except Exception:
        return {"error": "Codex unavailable"}


def steer_message(ws: AppServerClient, target: str, body: str) -> bool:
    try:
        out = ws.rpc("thread/read", {"threadId": target, "includeTurns": False})
    except RPCError as exc:
        if exc.not_loaded:
            return False
        raise
    th = out.get("thread") if isinstance(out.get("thread"), dict) else {}
    status_type = str((th.get("status") or {}).get("type") or "")
    if status_type in ("idle", "notLoaded"):
        return False
    if status_type != "active":
        raise RuntimeError("thread unavailable")
    page = ws.rpc(
        "thread/turns/list",
        {"threadId": target, "limit": 1, "sortDirection": "desc", "itemsView": "notLoaded"},
    )
    data = page.get("data") or []
    if len(data) != 1 or not data[0].get("id") or data[0].get("status") != "inProgress":
        raise RuntimeError("active turn changed")
    turn_id = str(data[0]["id"])
    res = ws.rpc(
        "turn/steer",
        {
            "threadId": target,
            "expectedTurnId": turn_id,
            "input": [{"type": "text", "text": body}],
        },
    )
    if str(res.get("turnId") or "") != turn_id:
        raise RuntimeError("unexpected turn ID")
    return True


def deliver_message(codex_bin: str, codex_home: Path, msg: dict[str, Any]) -> tuple[bool, str]:
    target = str(msg.get("to") or "").strip()
    label = str(msg.get("label") or "🍊 Mandarin").strip()
    text = str(msg.get("text") or "")
    if not target:
        return False, "missing recipient"
    body = f"{label}\n{text}"
    try:
        with connect_app_server(codex_bin, codex_home) as ws:
            if steer_message(ws, target, body):
                return True, "turn/steer accepted"
            try:
                ws.rpc("thread/resume", {"threadId": target}, timeout=SLOW_RPC_TIMEOUT)
            except RPCError as exc:
                if "already has an active writer" not in (exc.detail or str(exc)):
                    raise
            else:
                ws.rpc(
                    "turn/start",
                    {"threadId": target, "input": [{"type": "text", "text": body}]},
                    timeout=SLOW_RPC_TIMEOUT,
                )
                return True, "turn/start accepted"
    except OSError:
        pass
    except Exception as exc:
        return False, sanitize_error(str(exc))
    try:
        proc = subprocess.run(
            [codex_bin, "queue", "--thread", target, "--resume", "--message", body],
            capture_output=True,
            text=True,
            timeout=45.0,
            check=False,
        )
    except Exception as exc:
        return False, sanitize_error(str(exc))
    if proc.returncode != 0:
        return False, sanitize_error(proc.stderr or proc.stdout or f"exit_code={proc.returncode}")
    return True, sanitize_error(proc.stderr or "queued")


def completion_state(view: dict[str, Any]) -> str:
    if not view or view.get("error"):
        return ""
    st = str(view.get("state") or "")
    if st in ("failed", "interrupted"):
        return st
    if st == "idle" and view.get("entries"):
        return "ready"
    return ""


def main() -> int:
    parser = argparse.ArgumentParser(description="Mandarin macOS Codex persistent SSH worker.")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    codex_bin = get_codex_bin()
    codex_home = get_codex_home()
    state_dir = get_state_dir()
    lock_path = state_dir / "codex-worker.lock"
    log_path = state_dir / "codex-worker.log"

    lock_fh = acquire_lock(lock_path)
    if lock_fh is None:
        return 0

    stop = False

    def _handle_sig(_signum: int, _frame: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    log_event(log_path, "worker_started", pid=os.getpid(), codex_bin=codex_bin, ssh_host=get_ssh_host())
    try:
        with connect_app_server(codex_bin, codex_home):
            pass
    except Exception as exc:
        log_event(log_path, "app_server_warmup_failed", detail=sanitize_error(str(exc)))
    stream = RemoteStream(get_ssh_host())
    reply_stream = RemoteStream(get_ssh_host())
    reply_lock = threading.Lock()
    task_sem = threading.Semaphore(8)
    deliver_sem = threading.Semaphore(4)
    watch_sem = threading.Semaphore(2)
    refresh_lock = threading.Lock()
    chat_locks_mu = threading.Lock()
    chat_locks: dict[str, tuple[threading.Lock, int]] = {}
    inflight: set[threading.Thread] = set()
    inflight_mu = threading.Lock()

    def reply_call(req: dict[str, Any]) -> None:
        with reply_lock:
            try:
                reply_stream.call(req)
            except Exception as exc:
                log_event(log_path, "reply_error", action=req.get("Action"), detail=sanitize_error(str(exc)))

    def spawn(fn: Any) -> None:
        def _wrapped() -> None:
            try:
                fn()
            finally:
                with inflight_mu:
                    inflight.discard(t)

        t = threading.Thread(target=_wrapped, daemon=True)
        with inflight_mu:
            inflight.add(t)
        t.start()

    def run_task(task: dict[str, Any]) -> None:
        with task_sem:
            view = execute_task(task, codex_bin, codex_home)
            reply_call({
                "Action": "complete",
                "Agent": "codex",
                "Project": "-",
                "Key": task.get("Key", ""),
                "View": view,
            })
            err = view.get("error")
            if err:
                log_event(log_path, "task_completed", action=task.get("Action"), ok=False, detail=sanitize_error(str(err)))
            else:
                log_event(log_path, "task_completed", action=task.get("Action"), ok=True)

    def run_deliver(msg: dict[str, Any]) -> None:
        to_id = str(msg.get("to") or "")
        with chat_locks_mu:
            lk, refs = chat_locks.get(to_id, (threading.Lock(), 0))
            chat_locks[to_id] = (lk, refs + 1)
        try:
            with lk:
                with deliver_sem:
                    ok, detail = deliver_message(codex_bin, codex_home, msg)
                    reply_call({
                        "Action": "ack" if ok else "fail",
                        "Agent": "codex",
                        "Project": "-",
                        "Target": msg["id"],
                    })
                    log_event(log_path, "delivered" if ok else "delivery_failed", id=msg["id"], to=to_id, detail=detail)
        finally:
            with chat_locks_mu:
                cur_lk, cur_refs = chat_locks[to_id]
                if cur_refs <= 1:
                    chat_locks.pop(to_id, None)
                else:
                    chat_locks[to_id] = (cur_lk, cur_refs - 1)

    def run_watch(cid: str) -> None:
        try:
            view = execute_task({"Action": "watch", "Target": cid}, codex_bin, codex_home)
            st = completion_state(view)
            if st:
                try:
                    with connect_app_server(codex_bin, codex_home, auto_start=False) as ws:
                        ws.rpc("thread/unsubscribe", {"threadId": cid})
                except Exception:
                    pass
                reply_call({
                    "Action": "finished",
                    "Agent": "codex",
                    "Project": "-",
                    "Target": cid,
                    "Text": st,
                })
                log_event(log_path, "watch_notified", child=cid, state=st)
        finally:
            watch_sem.release()

    def run_refresh(ids: list[str]) -> None:
        try:
            titles = query_threads(codex_home, ids)
            if titles:
                reply_call({
                    "Action": "titles",
                    "Agent": "codex",
                    "Project": "-",
                    "Titles": titles,
                })
                log_event(log_path, "titles_refreshed", count=len(titles))
        finally:
            refresh_lock.release()

    try:
        had_work = False
        while not stop:
            try:
                resp = stream.call({
                    "Action": "take",
                    "Agent": "codex",
                    "Project": "-",
                    "WaitSec": 0 if (args.once or had_work) else WAIT_SEC,
                })
            except Exception as exc:
                log_event(log_path, "stream_error", detail=sanitize_error(str(exc)))
                if args.once:
                    return 1
                had_work = False
                time.sleep(ERROR_BACKOFF_SEC)
                continue

            if resp.get("Error"):
                log_event(log_path, "broker_error", detail=sanitize_error(str(resp["Error"])))
                if args.once:
                    return 1
                had_work = False
                time.sleep(ERROR_BACKOFF_SEC)
                continue

            had_work = False
            if resp.get("Task"):
                had_work = True
                task = resp["Task"]
                spawn(lambda t=task: run_task(t))
            elif resp.get("Message") and resp["Message"].get("id"):
                had_work = True
                msg = resp["Message"]
                spawn(lambda m=msg: run_deliver(m))
            else:
                if resp.get("Watch"):
                    had_work = True
                    cid = resp["Watch"]
                    if watch_sem.acquire(blocking=False):
                        spawn(lambda c=cid: run_watch(c))
                if resp.get("Refresh"):
                    had_work = True
                    ids = resp["Refresh"]
                    if refresh_lock.acquire(blocking=False):
                        spawn(lambda i=ids: run_refresh(i))

            if args.once:
                break
    finally:
        with inflight_mu:
            threads = list(inflight)
        for t in threads:
            t.join(timeout=5.0)
        stream.close()
        reply_stream.close()
        log_event(log_path, "worker_stopped", pid=os.getpid())
        try:
            lock_fh.close()
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
