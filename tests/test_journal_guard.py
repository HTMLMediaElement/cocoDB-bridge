import json
import os
from pathlib import Path
import shlex
import sqlite3
import stat
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import journal, journal_guard


ROOT = Path(__file__).resolve().parents[1]


class JournalGuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "state/journal.sqlite"
        self.registry = self.root / "config/journal-registry.json"
        self.state = self.root / "state"
        self.env = mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "",
            "COCODB_PROJECT_NUMBER": "", "COCODB_RESULTS_REPO": "",
            "COCODB_SA_HOLD_FILE": ""})
        self.env.start()
        self.addCleanup(self.env.stop)

    def init(self, **kwargs):
        return journal_guard.init_journal(self.path, self.registry, self.state, **kwargs)

    def existing(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with journal.connect(self.path, write=True):
            pass

    def test_existing_without_registry_is_adopted_with_private_registry(self):
        self.existing()
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org",
                                       "COCODB_PROJECT_NUMBER": "1"}):
            runner = mock.Mock(side_effect=AssertionError("unexpected network"))
            self.assertEqual(self.init(runner=runner)["status"], "adopted")
            runner.assert_not_called()
        record = json.loads(self.registry.read_text())
        self.assertEqual(record["path"], str(self.path.resolve()))
        self.assertTrue(record["journal_id"])
        self.assertTrue(record["created_at"])
        self.assertEqual(stat.S_IMODE(self.registry.stat().st_mode), 0o600)
        with sqlite3.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT journal_id,created_at FROM meta").fetchone(),
                             (record["journal_id"], record["created_at"]))

    def test_existing_with_registry_verifies_and_reports_differences(self):
        self.existing()
        self.init()
        self.assertEqual(self.init()["status"], "verified")
        record = json.loads(self.registry.read_text())
        for field, value in (("path", "/different/journal.sqlite"),
                             ("journal_id", "different-id")):
            changed = {**record, field: value}
            self.registry.write_text(json.dumps(changed))
            result = self.init()
            self.assertEqual(result["status"], "refused")
            self.assertIn(field, result["reason"])
            self.assertIn(value, result["reason"])

    def test_missing_journal_with_registry_refuses(self):
        self.existing()
        self.init()
        self.path.unlink()
        result = self.init()
        self.assertEqual(result["status"], "refused")
        self.assertIn(str(self.path.resolve()), result["reason"])
        self.assertFalse(self.path.exists())

    def test_clean_first_run_creates_without_project_access(self):
        runner = mock.Mock(side_effect=AssertionError("unexpected network"))
        self.assertEqual(self.init(runner=runner)["status"], "created")
        self.assertEqual(self.init(runner=runner)["status"], "verified")
        runner.assert_not_called()

    def test_default_registry_path_is_unchanged(self):
        with mock.patch.dict(os.environ, {"HOME": str(self.root),
                                       "COCODB_JOURNAL_REGISTRY": ""}):
            self.assertEqual(journal_guard.registry_path(),
                             self.root / ".config/cocodb-bridge/journal-registry.json")

    def test_isolated_registry_initializes_and_verifies_without_home_access(self):
        home = self.root / "home"
        home.mkdir()
        environment = {"HOME": str(home), "COCODB_JOURNAL": str(self.path),
                       "COCODB_JOURNAL_REGISTRY": str(self.registry)}
        with mock.patch.dict(os.environ, environment), \
                mock.patch("bridge.journal_guard.Path.home",
                           side_effect=AssertionError("HOME registry accessed")):
            self.assertEqual(journal_guard.registry_path(), self.registry)
            self.assertEqual(journal_guard.init_journal(
                self.path, state_dir=self.state)["status"], "created")
            with journal.connect(self.path) as conn:
                journal_guard.verify(self.path, conn)
            self.assertEqual(journal_guard.init_journal(
                self.path, state_dir=self.state)["status"], "verified")
        self.assertTrue(self.registry.exists())
        self.assertFalse((home / ".config/cocodb-bridge/journal-registry.json").exists())

    def test_isolated_journal_without_registry_refuses_before_home_access(self):
        with mock.patch.dict(os.environ, {"HOME": str(self.root),
                                       "COCODB_JOURNAL": str(self.path),
                                       "COCODB_JOURNAL_REGISTRY": ""}), \
                mock.patch("bridge.journal_guard.Path.home",
                           side_effect=AssertionError("HOME registry accessed")):
            result = journal_guard.init_journal(self.path, state_dir=self.state)
            self.assertEqual(result["status"], "refused")
            self.assertIn("隔离 journal 需要独立登记文件", result["reason"])
            with self.assertRaisesRegex(ValueError, "隔离 journal 需要独立登记文件"):
                journal_guard.verify(self.path, None)
            with self.assertRaisesRegex(ValueError, "隔离 journal 需要独立登记文件"):
                journal_guard.read_registry()
        self.assertFalse(self.path.exists())

    def test_registry_override_requires_absolute_path(self):
        with mock.patch.dict(os.environ, {"COCODB_JOURNAL_REGISTRY": "relative.json"}):
            with self.assertRaisesRegex(ValueError, "absolute path"):
                journal_guard.registry_path()
            self.assertIn("absolute path", journal_guard.init_journal(
                self.path, state_dir=self.state)["reason"])

    def test_prior_local_traces_refuse_without_creating(self):
        cursor = self.state / "last_sync_sha"
        cursor.parent.mkdir(parents=True)
        cursor.write_text("sha")
        self.assertIn("last_sync_sha", self.init()["reason"])
        cursor.unlink()
        results = self.root / "results-repo/results/task"
        results.mkdir(parents=True)
        with mock.patch.dict(os.environ, {"COCODB_RESULTS_REPO": str(results.parent.parent)}):
            self.assertIn("results/", self.init()["reason"])
        hold = self.root / "hold.json"
        hold.write_text(json.dumps({"held_threads": ["repo#1"]}))
        with mock.patch.dict(os.environ, {"COCODB_SA_HOLD_FILE": str(hold)}):
            self.assertIn("held_threads", self.init()["reason"])
        self.assertFalse(self.path.exists())

    def test_project_execution_trace_refuses_with_injected_runner(self):
        def runner(command, **kwargs):
            self.assertIn("item-list", command)
            return subprocess.CompletedProcess(command, 0,
                json.dumps({"items": [{"Execution": "seq=1 hold=true"}]}), "")
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org",
                                       "COCODB_PROJECT_NUMBER": "1"}):
            result = self.init(runner=runner)
        self.assertEqual(result["status"], "refused")
        self.assertIn("Execution", result["reason"])
        self.assertFalse(self.path.exists())

    def test_empty_configured_project_allows_creation(self):
        runner = mock.Mock(return_value=subprocess.CompletedProcess([], 0,
            json.dumps({"items": [{"Execution": " "}, {"title": "old"}]}), ""))
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org",
                                       "COCODB_PROJECT_NUMBER": "1"}):
            self.assertEqual(self.init(runner=runner)["status"], "created")
        runner.assert_called_once()

    def test_project_query_limit_refuses_unproven_empty_ledger(self):
        runner = mock.Mock(return_value=subprocess.CompletedProcess([], 0,
            json.dumps({"items": [{}] * 1000}), ""))
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org",
                                       "COCODB_PROJECT_NUMBER": "1"}):
            result = self.init(runner=runner)
        self.assertEqual(result["status"], "refused")
        self.assertIn("limit", result["reason"])

    def test_force_records_reason_and_warning(self):
        self.state.mkdir()
        (self.state / "last_sync_sha").write_text("sha")
        self.assertIn("--reason", self.init(force=True)["reason"])
        result = self.init(force=True, reason="operator confirmed new ledger")
        self.assertEqual(result["status"], "created")
        self.assertIn("operator confirmed", result["warning"])
        with sqlite3.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT force_reason FROM meta").fetchone()[0],
                             "operator confirmed new ledger")

    def test_prod_exits_on_refusal_before_loading_token(self):
        script = (ROOT / "bin/cocodb-bridge-prod").read_text()
        first = 'ROOT=$(dirname "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")")'
        script = script.replace(first, f"ROOT={shlex.quote(str(ROOT))}")
        script = script.replace(str(ROOT / "state"), str(self.state))
        local_script = self.root / "prod"
        local_script.write_text(script)
        local_script.chmod(0o700)
        registry = self.root / ".config/cocodb-bridge/journal-registry.json"
        registry.parent.mkdir(parents=True)
        registry.write_text(json.dumps({"path": "/missing/old.sqlite",
                                        "journal_id": "old", "created_at": "old"}))
        result = subprocess.run([str(local_script), "status"],
            env={**os.environ, "HOME": str(self.root), "COCODB_JOURNAL": str(self.path),
                 "COCODB_JOURNAL_REGISTRY": str(registry)},
            text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('"status": "refused"', result.stderr)
        self.assertIn("/missing/old.sqlite", result.stderr)
        self.assertFalse(self.path.exists())


if __name__ == "__main__":
    unittest.main()
