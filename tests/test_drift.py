"""The active release is checked without touching production services."""
import json
import io
import os
import subprocess
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

from bridge import deploy, drift
from tests import test_deploy as deploy_tests


class DriftTests(unittest.TestCase):
    deployer = deploy_tests.DeployTests.deployer

    def setUp(self):
        deploy_tests.DeployTests.setUp(self)
        self.deployer().apply("old")
        self.calls = []

    def fake_gh(self, command, **kwargs):
        self.calls.append((command, kwargs))
        return subprocess.CompletedProcess(command, 0, stdout="{}", stderr="")

    def check(self):
        return drift.check(self.current, self.sa_hold, "example/alerts", 42, gh_runner=self.fake_gh)

    def test_clean_release_has_no_side_effect(self):
        before = self.sa_hold.read_bytes()
        self.assertEqual(drift.differences(self.current.resolve()), [])
        result = self.check()
        self.assertEqual(result["status"], "clean")
        self.assertEqual(self.sa_hold.read_bytes(), before)
        self.assertEqual(self.calls, [])

    def test_just_deployed_release_has_no_permission_only_drift(self):
        release = self.current.resolve()
        target = release / "config/config.json"
        target.chmod(target.stat().st_mode | 0o200)
        self.assertEqual(drift.differences(release), [])
        self.assertEqual(self.check()["status"], "clean")
        self.assertEqual(self.calls, [])

    def test_cli_exit_codes_match_readme(self):
        args = ["--current", str(self.current), "--hold-file", str(self.sa_hold),
                "--alert-repo", "example/alerts", "--alert-issue", "42"]
        for result, expected in (({"status": "clean"}, 0), ({"status": "drift"}, 2)):
            with self.subTest(status=result["status"]), mock.patch.object(drift, "check", return_value=result):
                with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    self.assertEqual(drift.main(args), expected)
        with mock.patch.object(drift, "check", side_effect=deploy.DeployError("alert failed")):
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                self.assertEqual(drift.main(args), 1)

    def test_drift_holds_globally_and_alerts_with_changed_paths(self):
        target = self.current / "config/config.json"
        target.chmod(0o644)
        target.write_text('{"version":2}\n')
        result = self.check()
        self.assertEqual(result["status"], "drift")
        self.assertIn("config/config.json", result["differences"])
        state = json.loads(self.sa_hold.read_text())
        self.assertEqual(state["global_hold"], {"held": True, "reason": "drift"})
        self.assertIn("*", state["held_threads"])
        self.assertEqual(len(self.calls), 1)
        command, kwargs = self.calls[0]
        self.assertEqual(command[0], os.environ["COCODB_GH"])
        self.assertIn("repos/example/alerts/issues/42/comments", command)
        body = json.loads(kwargs["input"])["body"]
        self.assertIn("config/config.json", body)
        self.assertNotIn("version", body)
        again = self.check()
        self.assertFalse(again["hold_written"])
        self.assertFalse(again["alert_sent"])
        self.assertEqual(len(self.calls), 1)

    def test_existing_thread_hold_is_preserved(self):
        self.sa_hold.write_text(json.dumps({"held_threads": ["example/bridge#7"]}))
        target = self.current / "sa/lib/index.js"
        target.chmod(0o644)
        target.write_text("different")
        self.check()
        state = json.loads(self.sa_hold.read_text())
        self.assertEqual(state["held_threads"], ["*", "example/bridge#7"])

    def test_failed_alert_leaves_hold_and_retries(self):
        from bridge.deploy import DeployError
        target = self.current / "config/config.json"
        target.chmod(0o644)
        target.write_text("changed")
        failure = subprocess.CompletedProcess(["gh"], 1, stdout="", stderr="failed")
        with self.assertRaisesRegex(DeployError, "alert failed"):
            drift.check(self.current, self.sa_hold, "example/alerts", 42,
                        gh_runner=lambda *_args, **_kwargs: failure)
        self.assertEqual(json.loads(self.sa_hold.read_text())["global_hold"]["reason"], "drift")
        result = self.check()
        self.assertFalse(result["hold_written"])
        self.assertTrue(result["alert_sent"])
        self.assertEqual(len(self.calls), 1)


if __name__ == "__main__":
    unittest.main()
