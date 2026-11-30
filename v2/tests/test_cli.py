import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from v2.cli import main
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub


class CliTests(unittest.TestCase):
    def test_owner_cli_reserves_intents_and_single_tick_executes(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            with Store(db) as store:
                store.add_task("example/repo", 1, title="Explicitly admitted root")
            hub, gh = FakeHub(Clock()), FakeGh()
            common = ["--db", str(db), "--hub", "http://fake.invalid"]
            spawn = json.dumps({"machine": "m1", "directory": "/runs/root", "agent": "codex"})
            with patch("v2.cli.HttpTransport", return_value=hub), patch("v2.cli.Gh", return_value=gh):
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(main(common + ["dispatch", "example/repo#1", "--run-id", "first",
                                                    "--prompt", "Resolved work", "--spawn-json", spawn]), 0)
                    self.assertEqual(main(common + ["post", "example/repo#1", "--op", "post-1", "--body", "Progress"]), 0)
                self.assertEqual(hub.calls, [])
                self.assertEqual(gh.calls, [])
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(main(common + ["tick"]), 0)
                with Store(db) as store:
                    self.assertEqual(store.run("first")["state"], "queued")
                    self.assertEqual(store.post("post-1")["state"], "posted")
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(main(["--db", str(db), "status", "example/repo#1"]), 0)
                self.assertEqual(json.loads(output.getvalue())["runs"][0]["session_id"], "s1")
