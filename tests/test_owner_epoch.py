"""Owner handover (owner_epoch) rejects stale dispatches; isolated journal only."""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest

from bridge import hapi, journal


ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "bin" / "cocodb-bridge"
GATE = ROOT / "bin" / "cocodb-hold-gate"


class OwnerEpochTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.journal = Path(self.temp.name) / "journal.sqlite"
        # Isolated HOME: never read the host's real journal registry.
        self.env = {**os.environ, "COCODB_JOURNAL": str(self.journal), "HOME": self.temp.name}

    def cli(self, *args, ok=True):
        result = subprocess.run([str(CLI), *map(str, args)], env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        return result

    def gate(self, event, session, **fields):
        payload = {"hook_event_name": event, "session_id": session, **fields}
        result = subprocess.run([str(GATE)], input=json.dumps(payload), env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout) if result.stdout else None, result.stderr

    def held_inputs(self):
        return json.loads(self.cli("held-inputs").stdout)

    def handover(self):
        """old session at epoch 0, new owner at epoch 1, then the work item is parked."""
        self.cli("bind", "old", "task", "item", "--mode", "managed", "--owner-epoch", 0)
        self.cli("bind", "new", "task", "item", "--mode", "managed", "--owner-epoch", 1)
        self.cli("park", "task", "item", 1, "event-1")

    def test_stale_session_is_not_parked_or_recorded_after_handover(self):
        self.handover()
        result, err = self.gate("UserPromptSubmit", "old", prompt="旧会话输入")
        self.assertIsNone(result)
        self.assertIn("stale", err)
        result, _ = self.gate("PreToolUse", "old", tool_name="Bash")
        self.assertIsNone(result)
        self.assertEqual(self.held_inputs(), [])

    def test_new_epoch_session_is_parked_and_recorded(self):
        self.handover()
        result, _ = self.gate("UserPromptSubmit", "new", prompt="新会话输入")
        self.assertEqual(result["decision"], "block")
        result, _ = self.gate("PreToolUse", "new", tool_name="Bash")
        self.assertEqual(result["hookSpecificOutput"]["permissionDecision"], "deny")
        inputs = self.held_inputs()
        self.assertEqual([(i["session_id"], i["prompt_text"]) for i in inputs],
                         [("new", "新会话输入")])

    def test_stale_bind_is_refused_and_does_not_reclaim(self):
        self.handover()
        result = self.cli("bind", "old", "task", "item", "--mode", "managed",
                          "--owner-epoch", 0, ok=False)
        self.assertIn("stale owner_epoch 0 < current 1", result.stderr)
        result = self.cli("bind", "late", "task", "item", "--mode", "managed",
                          "--owner-epoch", 0, ok=False)
        self.assertFalse(journal.was_managed(self.journal, "late"))
        status = json.loads(self.cli("status").stdout)
        self.assertEqual({b["session_id"]: b["owner_epoch"] for b in status["bindings"]},
                         {"old": 0, "new": 1})
        self.assertEqual(status["owner_epochs"][0]["owner_epoch"], 1)

    def test_unbinding_new_owner_does_not_revive_old_epoch(self):
        self.handover()
        self.cli("unbind", "new")
        result, _ = self.gate("UserPromptSubmit", "old", prompt="x")
        self.assertIsNone(result)
        self.assertEqual(self.held_inputs(), [])

    def test_default_epoch_inherits_current(self):
        self.handover()
        self.cli("bind", "helper", "task", "item", "--mode", "managed")
        result, _ = self.gate("UserPromptSubmit", "helper", prompt="y")
        self.assertEqual(result["decision"], "block")
        status = json.loads(self.cli("status").stdout)
        self.assertIn({"session_id": "helper", "owner_epoch": 1},
                      [{k: b[k] for k in ("session_id", "owner_epoch")} for b in status["bindings"]])

    def test_record_input_rechecks_epoch_inside_transaction(self):
        self.cli("bind", "old", "task", "item", "--mode", "managed", "--owner-epoch", 0)
        self.cli("park", "task", "item", 1, "event-1")
        with journal.connect(self.journal) as conn:
            binding, hold = journal.binding_and_hold(conn, "old")
        self.assertTrue(hold["held"])
        # Handover lands between the gate's read and its write.
        self.cli("bind", "new", "task", "item", "--mode", "managed", "--owner-epoch", 1)
        with journal.connect(self.journal, writable=True) as writer:
            self.assertIsNone(journal.record_input(writer, binding, "UserPromptSubmit", "z", 1))
        self.assertEqual(self.held_inputs(), [])

    def test_legacy_journal_without_owner_epochs_table(self):
        self.cli("bind", "old", "task", "item", "--mode", "managed", "--owner-epoch", 0)
        self.cli("bind", "new", "task", "item", "--mode", "managed", "--owner-epoch", 1)
        self.cli("park", "task", "item", 1, "event-1")
        conn = sqlite3.connect(self.journal)
        conn.execute("DROP TABLE owner_epochs")
        conn.commit()
        conn.close()
        # Read-only gate falls back to the bindings max and still rejects the old epoch.
        self.assertIsNone(self.gate("UserPromptSubmit", "old", prompt="a")[0])
        self.assertEqual(self.gate("UserPromptSubmit", "new", prompt="b")[0]["decision"], "block")
        self.assertEqual(json.loads(self.cli("status").stdout)["owner_epochs"], [])

    def operation(self, operation_id, hapi_session_id):
        journal.start_operation(self.journal, {
            "operation_id": operation_id, "slot_id": "slot-" + operation_id,
            "task_ref": "task", "work_item_id": "item", "request_fingerprint": "fp",
            "machine_id": "m", "local_id": "l-" + operation_id})
        journal.update_operation(self.journal, operation_id, "running",
                                 hapi_session_id=hapi_session_id)

    def test_hapi_bind_native_keeps_dispatch_epoch(self):
        self.operation("op-old", "hapi-old")
        journal.bind(self.journal, "hapi-old", "task", "item", "managed")  # epoch 0 dispatch
        journal.bind(self.journal, "owner-2", "task", "item", "managed", 1)  # handover
        with self.assertRaisesRegex(ValueError, "stale owner_epoch"):
            hapi.bind_native(self.journal, "op-old", "native-old")
        self.assertIsNone(journal.operation(self.journal, "op-old")["native_session_id"])
        self.operation("op-new", "hapi-new")
        journal.bind(self.journal, "hapi-new", "task", "item", "managed")  # inherits epoch 1
        hapi.bind_native(self.journal, "op-new", "native-new")
        with journal.connect(self.journal) as conn:
            binding, _ = journal.binding_and_hold(conn, "native-new")
        self.assertEqual(binding["owner_epoch"], 1)


if __name__ == "__main__":
    unittest.main()
