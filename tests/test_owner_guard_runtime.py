import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "bin/cocodb-owner-guard-runtime"
KEYS = ("enabled", "state", "socket", "sessions", "scratch", "binaries")


class OwnerGuardRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.source = root / "runtime.json"
        self.out = root / "nested" / "owner-runtime.json"

    def run_tool(self):
        return subprocess.run([sys.executable, str(SCRIPT), "--source", str(self.source),
                               "--out", str(self.out)], capture_output=True, text=True)

    def test_whitelist_permissions_and_atomic_cleanup(self):
        data = {key: key for key in KEYS}
        data.update(code_host_tools_socket="host", code_docker_socket="docker", extra="drop")
        self.source.write_text(json.dumps(data))
        self.out.parent.mkdir()
        self.out.write_text("old")
        self.out.chmod(0o644)
        result = self.run_tool()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(self.out.read_text()), {key: key for key in KEYS})
        self.assertEqual(self.out.read_text(),
                         json.dumps({key: key for key in KEYS}, sort_keys=True,
                                    separators=(",", ":")) + "\n")
        self.assertEqual(self.out.stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(self.out.parent.glob(".owner-guard-runtime-*")), [])

    def test_bad_source_does_not_clobber_output(self):
        self.out.parent.mkdir()
        self.out.write_text("keep")
        for content in (None, "{bad", "[]", json.dumps({key: key for key in KEYS[:-1]})):
            with self.subTest(content=content):
                if content is None:
                    self.source.unlink(missing_ok=True)
                else:
                    self.source.write_text(content)
                result = self.run_tool()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Owner guard runtime refused:", result.stderr)
                self.assertNotIn("Traceback", result.stderr)
                self.assertEqual(self.out.read_text(), "keep")
                self.assertEqual(list(self.out.parent.glob(".owner-guard-runtime-*")), [])


if __name__ == "__main__":
    unittest.main()
