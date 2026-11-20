import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from bridge.sandbox import SandboxError, build_argv, worker_argv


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
                self.assertIn(("--tmpfs", str(self.secret), "--remount-ro", str(self.secret)),
                              list(zip(argv, argv[1:], argv[2:], argv[3:])))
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

    def test_owner_journal_exception_and_missing_home_tmp(self):
        config = json.loads(self.config.read_text())
        config["hidden"] = [str(self.secret)]
        config["writable_exceptions"] = {"owner": [str(self.secret)]}
        self.config.write_text(json.dumps(config))
        home = self.worktree / ".cocodb-session" / "one" / "home"
        tmp = home.parent / "tmp"
        argv = build_argv(self.config, "owner", self.worktree, home, tmp,
                          ["/bin/true"], environ={"COCODB_JOURNAL": str(self.secret / "journal.sqlite"),
                                                  "COCODB_OWNER_CREDENTIAL": "secret",
                                                  "HAPI_SESSION_ID": "session-1"},
                          which=lambda name: "/usr/bin/bwrap" if name == "bwrap" else None)
        self.assertTrue(home.is_dir())
        self.assertTrue(tmp.is_dir())
        self.assertLess(argv.index("--tmpfs"), argv.index("--bind"))
        self.assertLess(argv.index("--remount-ro"), argv.index("--bind"))
        self.assertIn(("--bind", str(self.secret), str(self.secret)), list(zip(argv, argv[1:], argv[2:])))
        self.assertIn(("--setenv", "COCODB_JOURNAL", str(self.secret / "journal.sqlite")),
                      list(zip(argv, argv[1:], argv[2:])))
        worker = build_argv(self.config, "codex_worker", self.worktree, self.home, self.tmp,
                            ["/bin/true"], which=lambda name: "/usr/bin/bwrap" if name == "bwrap" else None)
        self.assertNotIn(("--bind", str(self.secret), str(self.secret)), list(zip(worker, worker[1:], worker[2:])))

    def test_host_run_requires_declared_path_or_probe_or_explicit_exemption(self):
        config = json.loads(self.config.read_text())
        config["host_tools"] = []
        self.config.write_text(json.dumps(config))
        with self.assertRaisesRegex(SandboxError, "claude-host-run"):
            self.build()
        argv = self.build(which=lambda name: "/usr/bin/bwrap" if name == "bwrap" else
                          str(self.tool) if name == "claude-host-run" else None)
        self.assertIn(str(self.tool), argv)
        config["allow_missing_host_run"] = True
        self.config.write_text(json.dumps(config))
        self.assertIn("--clearenv", self.build())

    def test_worker_argv_checks_worktree_root(self):
        config = json.loads(self.config.read_text())
        config["allowed_worktree_roots"] = [str(self.worktree)]
        config["worker_commands"] = {"codex_worker": "/bin/true", "dsh_worker": "/bin/true"}
        self.config.write_text(json.dumps(config))
        args = worker_argv(self.config, "codex_worker", self.worktree, ["app-server"])
        self.assertEqual(args[-2:], [str(Path("/bin/true").resolve()), "app-server"])
        with self.assertRaisesRegex(SandboxError, "outside allowed roots"):
            worker_argv(self.config, "dsh_worker", self.prod, ["--profile", "acp"])

    def test_nested_session_directory_symlink_escape_is_rejected_before_write(self):
        link = self.worktree / ".cocodb-session"
        link.symlink_to(self.prod, target_is_directory=True)
        home = link / "owner" / "home"
        with self.assertRaisesRegex(SandboxError, "escapes worktree"):
            build_argv(self.config, "owner", self.worktree, home, link / "owner" / "tmp",
                       ["/bin/true"], which=lambda name: "/usr/bin/bwrap" if name == "bwrap" else None)
        self.assertFalse((self.prod / "owner").exists())

    def test_launcher_fake_bwrap_argv_and_two_line_error(self):
        root = Path(self.temp.name)
        fake_bin = root / "fake-bin"
        fake_bin.mkdir()
        fake = fake_bin / "bwrap"
        fake.write_text("#!/usr/bin/env python3\nimport json,os,sys\n"
                        "open(os.environ['FAKE_BWRAP_OUTPUT'],'w').write(json.dumps(sys.argv[1:]))\n")
        fake.chmod(0o755)
        output = root / "argv.json"
        launcher = Path(__file__).resolve().parents[1] / "bin/cocodb-session-sandbox"
        env = {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
               "FAKE_BWRAP_OUTPUT": str(output)}
        missing_home = root / "new-home"
        cmd = [sys.executable, str(launcher), "--config", str(self.config), "--role", "owner",
               "--worktree", str(self.worktree), "--home", str(missing_home),
               "--tmp", str(root / "new-tmp"), "--", "/bin/true"]
        result = subprocess.run(cmd, env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(missing_home.is_dir())
        self.assertEqual(json.loads(output.read_text())[-1], "/bin/true")
        cmd[cmd.index(str(self.worktree))] = str(root / "absent-worktree")
        result = subprocess.run(cmd, env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(len(result.stderr.splitlines()), 2)
        self.assertNotIn("Traceback", result.stderr)

    def test_worker_shims_use_runner_cwd_and_fail_closed(self):
        root = Path(self.temp.name)
        fake_bin = root / "fake-bin"
        fake_bin.mkdir()
        fake = fake_bin / "bwrap"
        fake.write_text("#!/usr/bin/env python3\nimport json,os,sys\n"
                        "open(os.environ['FAKE_BWRAP_OUTPUT'],'w').write(json.dumps(sys.argv[1:]))\n")
        fake.chmod(0o755)
        output = root / "worker-argv.json"
        config = json.loads(self.config.read_text())
        config["allowed_worktree_roots"] = [str(self.worktree)]
        config["worker_commands"] = {"codex_worker": "/bin/true", "dsh_worker": "/bin/true"}
        self.config.write_text(json.dumps(config))
        env = {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
               "FAKE_BWRAP_OUTPUT": str(output), "COCODB_SESSION_SANDBOX_CONFIG": str(self.config)}
        for shim, role, argument in (("cocodb-codex-sandboxed", "codex_worker", "app-server"),
                                     ("cocodb-dsh-sandboxed", "dsh_worker", "--profile")):
            path = Path(__file__).resolve().parents[1] / "bin" / shim
            with self.subTest(role=role):
                result = subprocess.run([sys.executable, str(path), argument], cwd=self.worktree,
                                        env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                argv = json.loads(output.read_text())
                self.assertIn(("--chdir", str(self.worktree)), list(zip(argv, argv[1:])))
                self.assertEqual(argv[-2:], [str(Path("/bin/true").resolve()), argument])
                result = subprocess.run([sys.executable, str(path), argument], cwd=self.prod,
                                        env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 1)
                self.assertIn("outside allowed roots", result.stderr)


if __name__ == "__main__":
    unittest.main()
