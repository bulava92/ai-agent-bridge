"""Isolated delivery checks. No live Hub or broker."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import common
import worker

SENDER = "11111111-1111-4111-8111-111111111111"
RECIPIENT = "22222222-2222-4222-8222-222222222222"


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        config = self.root / "config"
        config.write_text(f"MANDARIN_AGY_HOME={self.root}\nMANDARIN_AGY_BIN={sys.executable}\n")
        self.enter_patch(patch.dict(os.environ, {
            "MANDARIN_CONFIG": str(config), "MANDARIN_BIN": sys.executable,
            "MANDARIN_AGY_STATE_DIR": tmp.name, "ANTIGRAVITY_CONVERSATION_ID": SENDER,
            "ANTIGRAVITY_LS_ADDRESS": "fixture", "ANTIGRAVITY_CSRF_TOKEN": "fixture",
        }, clear=True))
        self.enter_patch(patch.object(worker, "check_ls_healthz", return_value=(True, "hub")))
        self.enter_patch(patch.object(common, "check_ls_healthz", return_value=(True, "hub")))
        self.enter_patch(patch.object(worker.signal, "signal"))
        self.enter_patch(patch.object(sys, "argv", ["worker.py", "--once"]))
        self.msg = dict(id="msg-test", to=RECIPIENT, label="🍊 от Codex", text="hello")

    def enter_patch(self, p):
        self.addCleanup(p.stop)
        return p.start()

    def test_sender_deletion(self):
        db = self.root / "conversations" / (SENDER + ".db")
        db.parent.mkdir()
        db.touch()
        self.assertEqual(common.sender_database(), db)
        paths = common.worker_paths("-", self.root)
        meta = dict(sender_db=str(db), worker_mtime_ns=Path(worker.__file__).stat().st_mtime_ns)
        common.save_json_atomic(paths["meta"], meta)
        with worker.acquire_lock(paths["lock"]):
            self.assertTrue(common.inspect_worker("-")[0])
            db.unlink()
            self.assertEqual(common.inspect_worker("-")[1], "sender_missing")

    def test_delivery(self):
        missing = f'invalid_argument: sender conversation "{SENDER}" not found'
        for error, code, stderr, stale in [
            ("", 0, False, False),
            (f"invalid_argument: sender conversation {SENDER} not found", 0, False, True),
            (missing, 1, False, True),
            (missing, 1, True, True),
            (f'recipient conversation "{RECIPIENT}" not found', 1, False, False),
            ("", 1, False, False),
        ]:
            states = []
            def record(path, meta, **kwargs):
                states.append(dict(meta))
            output = json.dumps({"error": error, "response": {}})
            result = subprocess.CompletedProcess([], code, "" if stderr else output, output if stderr else "")
            with self.subTest(error=error, code=code, stderr=stderr), patch.object(worker, "save_json_atomic", record), \
                    patch.object(worker, "run_mandarin", side_effect=[(0, json.dumps(self.msg), ""), (0, "", "")]) as broker, \
                    patch.object(worker.subprocess, "run", return_value=result) as send:
                self.assertEqual(worker.main(), int(bool(error or code)))
                send.assert_called_once()
                args, kwargs = send.call_args
                for key in common.SENDER_ENV_VARS:
                    self.assertNotIn(key, kwargs["env"])
                self.assertEqual(args[0][-2:], [RECIPIENT, "🍊 от Codex\nhello"])
                self.assertEqual(broker.call_args.args[1], ["fail" if error or code else "ack", self.msg["id"]])
                self.assertEqual(bool(states[-1].get("sender_missing")), stale)
