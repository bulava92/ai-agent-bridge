#!/usr/bin/env python3
"""Antigravity SessionStart hook for Mandarin bridge auto-registration and worker check."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from common import (
    get_mandarin_bin,
    get_state_dir,
    inspect_worker,
    load_json,
    normalize_project,
)


def infer_project_from_workspaces(state_dir: Path, event: dict[str, Any]) -> tuple[str, bool]:
    env_project = os.environ.get("ANTIGRAVITY_PROJECT_ID", "").strip()
    if env_project:
        return env_project, True

    ws_map = load_json(state_dir / "workspaces.json", default={})
    if not isinstance(ws_map, dict):
        return "-", False

    candidates: list[str] = []
    ws_paths = event.get("workspacePaths")
    if isinstance(ws_paths, list):
        candidates.extend(str(p) for p in ws_paths if isinstance(p, str))
    cwd = event.get("cwd")
    if isinstance(cwd, str):
        candidates.append(cwd)

    for raw in candidates:
        try:
            resolved = Path(raw).resolve()
        except OSError:
            continue
        for p in (resolved, *resolved.parents):
            proj = ws_map.get(str(p))
            if isinstance(proj, str) and proj.strip():
                return proj.strip(), True

    return "-", False


def try_register(mandarin_bin: str, conv_id: str, project: str) -> None:
    if not conv_id:
        return
    if not (os.path.isfile(mandarin_bin) and os.access(mandarin_bin, os.X_OK)):
        return
    env = os.environ.copy()
    env["ANTIGRAVITY_CONVERSATION_ID"] = conv_id
    if project != "-":
        env["ANTIGRAVITY_PROJECT_ID"] = project
    else:
        env.pop("ANTIGRAVITY_PROJECT_ID", None)
    try:
        subprocess.run(
            [mandarin_bin, "register"],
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


def emit_empty() -> int:
    print("{}")
    return 0


def main() -> int:
    try:
        parsed = json.load(sys.stdin)
        event = parsed if isinstance(parsed, dict) else {}
    except Exception:
        event = {}

    resumed = event.get("hookEventName") == "PreInvocation"
    if resumed and (event.get("invocationNum") != 0 or not event.get("initialNumSteps")):
        return emit_empty()

    conv_id = str(event.get("conversationId") or os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    root_id = str(event.get("rootConversationId") or os.environ.get("ANTIGRAVITY_ROOT_CONVERSATION_ID") or "").strip()
    if conv_id and root_id and conv_id != root_id:
        return emit_empty()

    state_dir = get_state_dir()
    project, project_known = infer_project_from_workspaces(state_dir, event)
    mandarin_bin = get_mandarin_bin()
    mandarin_present = os.path.isfile(mandarin_bin) and os.access(mandarin_bin, os.X_OK)

    # If AGY ever provides auth env directly inside SessionStart, ensure the worker right here.
    if os.environ.get("ANTIGRAVITY_LS_ADDRESS") and os.environ.get("ANTIGRAVITY_CSRF_TOKEN"):
        try:
            subprocess.run(
                [sys.executable, str(SCRIPT_DIR / "ensure.py"), "--project", normalize_project(project)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=6.0,
                shell=False,
                check=False,
            )
            return emit_empty()
        except Exception:
            pass

    if mandarin_present and (project_known or not resumed):
        try_register(mandarin_bin, conv_id, project)

    healthy, reason, _meta = inspect_worker(project, state_dir)

    if healthy and project_known:
        return emit_empty()

    if not mandarin_present:
        return emit_empty()

    ensure_path = SCRIPT_DIR / "ensure.py"
    if not healthy:
        notice = (
            f"Mandarin bridge: воркер Antigravity для проекта `{project}` сейчас не запущен "
            f"({reason}, например после перезапуска Hub или ребута). Выполни `{ensure_path}` через "
            f"`run_command` сразу при первой активации чата — это идемпотентно зарегистрирует чат "
            f"с актуальным `ANTIGRAVITY_PROJECT_ID` и поднимет/перепривяжет воркер к текущему Hub."
        )
    else:
        notice = (
            f"Mandarin bridge: для этого воркспейса ещё не сохранена привязка к `ANTIGRAVITY_PROJECT_ID` "
            f"(чат временно зарегистрирован в `-`). Выполни `{ensure_path}` один раз через `run_command` "
            f"при первой активации чата, чтобы перерегистрировать чат в свой проект и проверить воркер."
        )

    print(
        json.dumps(
            {
                "injectSteps": [
                    {
                        "systemMessage": {
                            "systemMessage": notice,
                        }
                    }
                ]
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
