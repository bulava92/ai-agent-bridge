#!/usr/bin/env python3
"""Codex SessionStart hook: register the active macOS Codex thread with Mandarin."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

def main() -> int:
    try:
        raw = sys.stdin.read()
        data = json.loads(raw) if raw.strip() else {}
    except Exception:
        data = {}
    if data.get("parent_thread_id") or data.get("parentThreadId"):
        return 0
    thread_id = str(data.get("thread_id") or data.get("session_id") or os.environ.get("CODEX_THREAD_ID") or "").strip()
    if not thread_id:
        return 0
    mandarin_bin = str(Path.home() / ".local/bin/mandarin")
    if not os.access(mandarin_bin, os.X_OK):
        return 0
    env = os.environ.copy()
    env["CODEX_THREAD_ID"] = thread_id
    env["MANDARIN_AGENT"] = "codex"
    subprocess.run([mandarin_bin, "register"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10.0, check=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
