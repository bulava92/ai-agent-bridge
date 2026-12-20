#!/usr/bin/env bash
set -euo pipefail
umask 077

CONFIG="${MANDARIN_CONFIG:-/etc/mandarin/mandarin.env}"
ACCOUNT="$(sed -n 's/^MANDARIN_DEEPSEEK_USER=//p' "$CONFIG")"
PROFILE="$(sed -n 's/^MANDARIN_DEEPSEEK_HOME=//p' "$CONFIG")"
if [ "$(id -un)" != "$ACCOUNT" ]; then
    echo "ERROR: run integrations/deepseek/install.sh as the configured DeepSeek user (current: $(id -un))" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET="${HOME}/.local/share/mandarin/deepseek"
CLAUDE_DIR="${PROFILE:-${HOME}/.deepseek-claude}"
SETTINGS_JSON="${CLAUDE_DIR}/settings.json"
CLAUDE_MD="${CLAUDE_DIR}/CLAUDE.md"

install -d -m 0700 "${TARGET}"
install -m 0700 "${SCRIPT_DIR}/session_start_hook.py" "${TARGET}/session_start_hook.py"

install -d -m 0700 "${CLAUDE_DIR}"

python3 - "${CLAUDE_MD}" "${SCRIPT_DIR}/mandarin-rule.md" <<'PY'
import os
import sys
from pathlib import Path

claude_md = Path(sys.argv[1])
rule_path = Path(sys.argv[2])

start_mark = "<!-- mandarin-rule:start -->"
end_mark = "<!-- mandarin-rule:end -->"
block = f"{start_mark}\n{rule_path.read_text(encoding='utf-8').strip()}\n{end_mark}\n"

existing = claude_md.read_text(encoding="utf-8") if claude_md.exists() else ""
if start_mark in existing and end_mark in existing:
    before, rest = existing.split(start_mark, 1)
    _, after = rest.split(end_mark, 1)
    updated = before.rstrip("\n") + ("\n\n" if before.strip() else "") + block + after.lstrip("\n")
else:
    sep = "\n\n" if existing.strip() else ""
    updated = existing.rstrip("\n") + sep + block

tmp = claude_md.with_name(f".{claude_md.name}.{os.getpid()}.tmp")
tmp.write_text(updated, encoding="utf-8")
os.chmod(tmp, 0o600)
os.replace(tmp, claude_md)
PY

python3 - "${SETTINGS_JSON}" "${TARGET}/session_start_hook.py" <<'PY'
import json
import os
import sys
import shlex
from pathlib import Path

settings_path = Path(sys.argv[1])
hook_script = sys.argv[2]
hook_cmd = shlex.join([sys.executable, hook_script])

if settings_path.exists():
    raw = settings_path.read_text(encoding="utf-8").strip()
    data = json.loads(raw) if raw else {}
    if not isinstance(data, dict):
        raise SystemExit(f"Unexpected non-object JSON in {settings_path}")
else:
    data = {}

hooks = data.setdefault("hooks", {})
if not isinstance(hooks, dict):
    raise SystemExit(f"Unexpected non-object hooks in {settings_path}")

session_start = hooks.setdefault("SessionStart", [])
if not isinstance(session_start, list):
    raise SystemExit(f"Unexpected non-list SessionStart in {settings_path}")

desired_handler = {
    "type": "command",
    "command": hook_cmd,
    "timeout": 10,
}

found = False
for group in session_start:
    if not isinstance(group, dict):
        continue
    handlers = group.get("hooks")
    if not isinstance(handlers, list):
        continue
    for idx, h in enumerate(handlers):
        if isinstance(h, dict) and h.get("command") == hook_cmd:
            handlers[idx] = desired_handler
            found = True
            break
    if found:
        break

if not found:
    session_start.append({
        "matcher": "startup|resume|clear|compact",
        "hooks": [desired_handler],
    })

tmp = settings_path.with_name(f".{settings_path.name}.{os.getpid()}.tmp")
tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
os.chmod(tmp, 0o600)
os.replace(tmp, settings_path)
PY

echo "Installed Mandarin DeepSeek hook and rule:"
echo "  hook:     ${SETTINGS_JSON} -> ${TARGET}/session_start_hook.py"
echo "  rule:     ${CLAUDE_MD} (synced from ${SCRIPT_DIR}/mandarin-rule.md)"

install -Dm0644 "${SCRIPT_DIR}/../../systemd/mandarin-deepseek.service" "${HOME}/.config/systemd/user/mandarin-deepseek.service"
systemctl --user daemon-reload
systemctl --user enable mandarin-deepseek.service
systemctl --user restart mandarin-deepseek.service
