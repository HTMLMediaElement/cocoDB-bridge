import json
import os
from pathlib import Path
import tempfile
import unittest

from bridge.sandbox import SandboxError, build_argv


class SandboxTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.prod = root / "production"
        self.prod.mkdir()
        self.secret = root / "broker-private"
        self.secret.mkdir()
        self.tool = root / "claude-host-run"
        self.tool.write_text("host tool")
        self.worktree = root / "worktree"
        self.worktree.mkdir()
        self.home = root / "session-home"
        self.home.mkdir()
        self.tmp = root / "session-tmp"
        self.tmp.mkdir()
        self.config = root / "config.json"
        self.config.write_text(json.dumps({
            "protected_ro": [str(self.prod)], "hidden": [str(self.secret)],
            "host_tools": [str(self.tool)], "pass_env": ["LANG", "TERM"]
        }))

    def build(self, *, role="owner", worktree=None, which=None):
        return build_argv(self.config, role, worktree or self.worktree, self.home,
                          self.tmp, ["/bin/sh", "-c", "true"],
                          environ={"LANG": "C", "CLAUDE_HOST_TOOLS_SOCKET": "/host.sock",
                                   "CLAUDE_HOST_RUN": "/host-run"},
                          which=which or (lambda name: "/usr/bin/bwrap" if name == "bwrap" else None))

    def test_mounts_roles_and_environment(self):
        for role in ("owner", "codex_worker", "dsh_worker", "sa_native"):
            with self.subTest(role=role):
                argv = self.build(role=role)
                triples = list(zip(argv, argv[1:], argv[2:]))
                self.assertIn(("--ro-bind", "/", "/"), triples)
                self.assertIn(("--ro-bind", str(self.prod), str(self.prod)), triples)
                self.assertIn(("--tmpfs", str(self.secret)), list(zip(argv, argv[1:])))
                self.assertIn(("--ro-bind", "/dev/null", str(self.tool)), triples)
                for path in (self.worktree, self.home, self.tmp):
                    self.assertIn(("--bind", str(path), str(path)), triples)
                self.assertEqual(argv.count("--bind"), 3)
                self.assertIn("--clearenv", argv)
                self.assertIn(("--setenv", "LANG", "C"), triples)
                self.assertNotIn("CLAUDE_HOST_TOOLS_SOCKET", argv)
                self.assertNotIn("CLAUDE_HOST_RUN", argv)
                self.assertEqual(argv[-3:], ["/bin/sh", "-c", "true"])

    def test_rejects_protected_or_broad_worktree(self):
        inside = self.prod / "inside"
        inside.mkdir()
        for path in (inside, self.prod, self.prod.parent):
            with self.subTest(path=path), self.assertRaisesRegex(SandboxError, "overlaps"):
                self.build(worktree=path)

    def test_missing_bwrap_fails_closed(self):
        with self.assertRaisesRegex(SandboxError, "bwrap is required"):
            self.build(which=lambda name: None)

    def test_reserved_host_environment_cannot_be_passed(self):
        config = json.loads(self.config.read_text())
        config["pass_env"] = ["CLAUDE_HOST_TOOLS_SOCKET"]
        self.config.write_text(json.dumps(config))
        with self.assertRaisesRegex(SandboxError, "reserved"):
            self.build()


if __name__ == "__main__":
    unittest.main()
