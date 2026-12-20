#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_DIR="${HOME}/.gemini/config"
RULES_DIR="${CONFIG_DIR}/rules"
HOOKS_JSON="${CONFIG_DIR}/hooks.json"

TARGET="${HOME}/.local/share/mandarin/antigravity"
install -d -m 0700 "$TARGET"
install -m 0700 "$SCRIPT_DIR"/{worker,ensure,session_start_hook,common}.py "$TARGET/"

mkdir -p "${RULES_DIR}"
install -m 0600 "$SCRIPT_DIR/mandarin-rule.md" "$RULES_DIR/mandarin.md"

python3 - "${HOOKS_JSON}" "${TARGET}/session_start_hook.py" <<'PY'
import json
import os
import sys
import shlex
from pathlib import Path

hooks_path = Path(sys.argv[1])
hook_script = sys.argv[2]

if hooks_path.exists():
    raw = hooks_path.read_text(encoding="utf-8").strip()
    data = json.loads(raw) if raw else {}
    if not isinstance(data, dict):
        raise SystemExit(f"Unexpected non-object JSON in {hooks_path}")
else:
    data = {}

handler = {
    "type": "command",
    "command": shlex.join([sys.executable, hook_script]),
    "timeout": 10,
}
data["mandarin-session-start"] = {"SessionStart": [handler], "PreInvocation": [handler]}

tmp_path = hooks_path.with_name(f".{hooks_path.name}.{os.getpid()}.tmp")
tmp_path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
os.replace(tmp_path, hooks_path)
PY

echo "Installed Mandarin Antigravity hook and rule:"
echo "  rule:  ${RULES_DIR}/mandarin.md"
echo "  hooks: ${HOOKS_JSON} (entry: mandarin-session-start)"
