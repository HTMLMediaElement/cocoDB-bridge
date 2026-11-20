import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from bridge import journal, journal_guard


ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "bin" / "cocodb-bridge"
GATE = ROOT / "bin" / "cocodb-hold-gate"


class HoldGateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.journal = Path(self.temp.name) / "journal.sqlite"
        # Isolated HOME: never read the host's real journal registry.
        self.env = {**os.environ, "COCODB_JOURNAL": str(self.journal),
                    "COCODB_JOURNAL_REGISTRY": str(Path(self.temp.name) /
                                                   ".config/cocodb-bridge/journal-registry.json"),
                    "HOME": self.temp.name}

    def cli(self, *args, ok=True):
        result = subprocess.run([str(CLI), *map(str, args)], env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        return result

    def gate(self, event, session="claude-1", **fields):
        payload = {"hook_event_name": event, "session_id": session, **fields}
        result = subprocess.run([str(GATE)], input=json.dumps(payload), env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout) if result.stdout else None, result.stderr

    def bind_and_park(self):
        self.cli("bind", "claude-1", "task", "item", "--mode", "managed")
        self.cli("park", "task", "item", 1, "event-1")

    def test_unbound_allows(self):
        result, _ = self.gate("UserPromptSubmit", prompt="hello")
        self.assertIsNone(result)

    def test_managed_unheld_allows(self):
        self.cli("bind", "claude-1", "task", "item", "--mode", "managed")
        result, _ = self.gate("UserPromptSubmit", prompt="hello")
        self.assertIsNone(result)

    def test_direct_ignores_hold(self):
        self.cli("bind", "claude-1", "task", "item", "--mode", "direct")
        self.cli("park", "task", "item", 1, "event-1")
        result, _ = self.gate("UserPromptSubmit", prompt="hello")
        self.assertIsNone(result)

    def test_held_prompt_is_recorded_then_blocked(self):
        self.bind_and_park()
        result, _ = self.gate("UserPromptSubmit", prompt="你好")
        self.assertEqual(result["decision"], "block")
        self.assertIn("id=1", result["reason"])
        inputs = json.loads(self.cli("held-inputs").stdout)
        self.assertEqual(len(inputs), 1)
        self.assertEqual(inputs[0]["prompt_text"], "你好")
        self.assertEqual(inputs[0]["prompt_sha256"], hashlib.sha256("你好".encode()).hexdigest())
        self.assertEqual(inputs[0]["control_seq"], 1)

    def test_held_tools(self):
        self.bind_and_park()
        result, _ = self.gate("PreToolUse", tool_name="Bash", tool_input={"command": "true"})
        self.assertEqual(result["hookSpecificOutput"]["permissionDecision"], "deny")
        result, _ = self.gate("PreToolUse", tool_name="Read")
        self.assertIsNone(result)
        result, _ = self.gate("PreToolUse", tool_name="mcp__write")
        self.assertEqual(result["hookSpecificOutput"]["permissionDecision"], "deny")
        self.env["COCODB_READONLY_TOOLS"] = "mcp__lookup"
        result, _ = self.gate("PreToolUse", tool_name="mcp__lookup")
        self.assertIsNone(result)
        for tool in ("Task", "Agent", "KillShell", "SomeFutureTool"):
            result, _ = self.gate("PreToolUse", tool_name=tool)
            self.assertEqual(result["hookSpecificOutput"]["permissionDecision"], "deny", tool)

    def test_repark_between_read_and_write_still_records(self):
        import sqlite3, sys as _sys
        _sys.path.insert(0, str(ROOT))
        from bridge import journal
        self.bind_and_park()
        with journal.connect(self.journal) as conn:
            binding, hold = journal.binding_and_hold(conn, "claude-1")
        self.cli("park", "task", "item", 2, "event-2")
        with journal.connect(self.journal, writable=True) as writer:
            input_id = journal.record_input(writer, binding, "UserPromptSubmit", "x", hold["control_seq"])
        self.assertIsNotNone(input_id)
        self.cli("continue", "task", "item", 3, "event-3")
        with journal.connect(self.journal, writable=True) as writer:
            self.assertIsNone(journal.record_input(writer, binding, "UserPromptSubmit", "y", 2))

    def test_stale_seq_and_duplicate_park(self):
        self.bind_and_park()
        self.cli("park", "task", "item", 1, "event-1")
        self.cli("continue", "task", "item", 1, "event-2", ok=False)
        self.cli("park", "task", "item", 0, "event-old", ok=False)
        self.cli("park", "task", "item", 1, "different", ok=False)
        status = json.loads(self.cli("status").stdout)
        self.assertEqual(status["holds"][0]["control_seq"], 1)
        self.assertEqual(status["holds"][0]["held"], 1)

    def test_corrupt_journal_fails_closed_only_for_managed(self):
        self.bind_and_park()
        self.journal.write_bytes(b"not a sqlite database")
        result, warning = self.gate("UserPromptSubmit", prompt="hello")
        self.assertEqual(result["decision"], "block")
        self.assertIn("journal unavailable", warning)
        result, warning = self.gate("UserPromptSubmit", session="unknown", prompt="hello")
        self.assertIsNone(result)
        self.assertIn("journal unavailable", warning)

    def test_registry_id_mismatch_keeps_managed_session_blocked(self):
        self.bind_and_park()
        registry = Path(self.temp.name) / ".config/cocodb-bridge/journal-registry.json"
        with journal.connect(self.journal, write=True):
            pass
        journal_guard.init_journal(self.journal, registry=registry,
                                   state_dir=Path(self.temp.name))
        record = json.loads(registry.read_text())
        record["journal_id"] = "different-id"
        registry.write_text(json.dumps(record))
        self.env["HOME"] = self.temp.name
        result, warning = self.gate("UserPromptSubmit", prompt="hello")
        self.assertEqual(result["decision"], "block")
        self.assertIn("journal_id differs", warning)

    def test_missing_registered_journal_keeps_managed_session_blocked(self):
        self.bind_and_park()
        registry = Path(self.temp.name) / ".config/cocodb-bridge/journal-registry.json"
        journal_guard.init_journal(self.journal, registry=registry,
                                   state_dir=Path(self.temp.name))
        self.env["HOME"] = self.temp.name
        self.journal.unlink()
        result, warning = self.gate("UserPromptSubmit", prompt="hello")
        self.assertEqual(result["decision"], "block")
        self.assertIn("journal unavailable", warning)

    def test_changed_path_checks_registered_managed_marker(self):
        self.bind_and_park()
        registry = Path(self.temp.name) / ".config/cocodb-bridge/journal-registry.json"
        journal_guard.init_journal(self.journal, registry=registry,
                                   state_dir=Path(self.temp.name))
        self.env["HOME"] = self.temp.name
        self.env["COCODB_JOURNAL"] = str(Path(self.temp.name) / "wrong.sqlite")
        result, warning = self.gate("UserPromptSubmit", prompt="hello")
        self.assertEqual(result["decision"], "block")
        self.assertIn("journal unavailable", warning)

    def test_continue_allows_and_keeps_inputs(self):
        self.bind_and_park()
        self.gate("UserPromptSubmit", prompt="held")
        self.cli("continue", "task", "item", 2, "event-2")
        result, _ = self.gate("UserPromptSubmit", prompt="released")
        self.assertIsNone(result)
        inputs = json.loads(self.cli("held-inputs").stdout)
        self.assertEqual([item["prompt_text"] for item in inputs], ["held"])


if __name__ == "__main__":
    unittest.main()
