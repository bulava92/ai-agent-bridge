#!/usr/bin/env python3
"""Claude Code (DeepSeek) SessionStart hook for Mandarin bridge."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

MANDARIN_BIN = "/usr/local/bin/mandarin"
UUID_RE = re.compile(r"^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$")


def export_session_env(session_id: str) -> None:
    env_file = os.environ.get("CLAUDE_ENV_FILE", "").strip()
    if not env_file:
        return
    line = f"export MANDARIN_DEEPSEEK_SESSION_ID={session_id}\n"
    path = Path(env_file)
    try:
        existing = path.read_text(encoding="utf-8") if path.exists() else ""
        if line in existing:
            return
        with path.open("a", encoding="utf-8") as fh:
            if existing and not existing.endswith("\n"):
                fh.write("\n")
            fh.write(line)
    except OSError:
        pass


def try_register(session_id: str) -> None:
    if not (os.path.isfile(MANDARIN_BIN) and os.access(MANDARIN_BIN, os.X_OK)):
        return
    env = os.environ.copy()
    env["MANDARIN_DEEPSEEK_SESSION_ID"] = session_id
    try:
        subprocess.run(
            [MANDARIN_BIN, "register"],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=3.0,
            shell=False,
            check=False,
        )
    except Exception:
        pass


def main() -> int:
    try:
        parsed = json.load(sys.stdin)
        event = parsed if isinstance(parsed, dict) else {}
    except Exception:
        event = {}

    transcript = str(event.get("transcript_path") or "")
    if "/subagents/" in transcript or event.get("agent_id"):
        return 0

    session_id = str(
        event.get("session_id") or ""
    ).strip()
    if not UUID_RE.match(session_id):
        return 0

    export_session_env(session_id)
    try_register(session_id)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
