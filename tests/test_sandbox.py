import json
import errno
import os
from pathlib import Path
import runpy
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from bridge.sandbox import (SandboxError, build_argv, claim_worker_environment, managed_worker_session,
                            worker_argv)

BRIDGE_BIN = Path(__file__).resolve().parents[1] / "bin"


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
            "host_tools": [str(self.tool)], "pass_env": ["LANG", "TERM"],
            "home_mode": {role: "isolated" for role in
                          ("owner", "codex_worker", "dsh_worker", "sa_native")}
        }))

    def build(self, *, role="owner", worktree=None, which=None, environ=None):
        return build_argv(self.config, role, worktree or self.worktree, self.home,
                          self.tmp, ["/bin/sh", "-c", "true"],
                          environ=environ or {"LANG": "C", "CLAUDE_HOST_TOOLS_SOCKET": "/host.sock",
                                              "CLAUDE_HOST_RUN": "/host-run"},
                          which=which or (lambda name: sys.executable if name == "bwrap" else None))

    def real_config(self, **changes):
        config = json.loads(self.config.read_text())
        config.pop("home_mode", None)
        config.update(changes)
        self.config.write_text(json.dumps(config))

    def worker_journal(self, operations=(), bindings=()):
        path = Path(self.temp.name) / "journal.sqlite"
        with sqlite3.connect(path) as conn:
            conn.execute("CREATE TABLE operations (hapi_session_id TEXT, work_item_id TEXT, state TEXT)")
            conn.execute("CREATE TABLE bindings (session_id TEXT, work_item_id TEXT, mode TEXT)")
            conn.executemany("INSERT INTO operations VALUES (?,?,?)", operations)
            conn.executemany("INSERT INTO bindings VALUES (?,?,?)", bindings)
        return path

    def worker_config(self, commands):
        config = json.loads(self.config.read_text())
        config["allowed_worktree_roots"] = [str(self.worktree)]
        config["worker_commands"] = commands
        self.config.write_text(json.dumps(config))

    def test_real_home_default_and_environment(self):
        (self.home / ".config").mkdir()
        (self.home / ".config" / "claude-state").mkdir()
        self.real_config(writable_paths={"owner": ["~/.claude", "~/.claude.json", "~/.cache",
                                                   "~/.config/claude*"]})
        env = {"HOME": str(self.home), "USER": "tester", "PATH": "/usr/bin:/bin",
               "LANG": "C", "TERM": "xterm", "CLAUDE_CODE_OAUTH_TOKEN": "token",
               "CLAUDE_HOST_TOOLS_SOCKET": "/host.sock"}
        for role in ("owner", "codex_worker", "dsh_worker"):
            with self.subTest(role=role):
                argv = self.build(role=role, environ=env)
                triples = list(zip(argv, argv[1:], argv[2:]))
                self.assertIn(("--setenv", "HOME", str(self.home)), triples)
                self.assertNotIn(("--bind", str(self.home), str(self.home)), triples)
                self.assertIn(("--setenv", "USER", "tester"), triples)
                expected_path = str(BRIDGE_BIN) + ":/usr/bin:/bin" if role == "owner" else "/usr/bin:/bin"
                self.assertIn(("--setenv", "PATH", expected_path), triples)
                self.assertIn(("--setenv", "CLAUDE_CODE_OAUTH_TOKEN", "token"), triples)
                self.assertNotIn("CLAUDE_HOST_TOOLS_SOCKET", argv)
        argv = self.build(role="owner", environ=env)
        triples = list(zip(argv, argv[1:], argv[2:]))
        for path in (self.home / ".claude", self.home / ".claude.json", self.home / ".cache",
                     self.home / ".config" / "claude-state"):
            self.assertIn(("--bind", str(path), str(path)), triples)
        self.assertTrue((self.home / ".claude").is_dir())
        self.assertTrue((self.home / ".claude.json").is_file())
        unused_home = self.worktree / ".cocodb-session" / "unused" / "home"
        build_argv(self.config, "owner", self.worktree, unused_home, self.tmp,
                   ["/bin/true"], environ=env,
                   which=lambda name: sys.executable if name == "bwrap" else None)
        self.assertFalse(unused_home.exists())

    def test_owner_paths_are_injected_once_independently_of_pass_env(self):
        config = json.loads(self.config.read_text())
        for pass_path in (False, True):
            config["pass_env"] = ["PATH"] if pass_path else []
            self.config.write_text(json.dumps(config))
            for path in (None, f"/usr/bin:{BRIDGE_BIN}:/bin:{BRIDGE_BIN}:/usr/bin"):
                env = {"HOME": str(self.home)}
                if path is not None:
                    env["PATH"] = path
                for role in ("owner", "agy_owner", "codex_worker", "dsh_worker", "sa_native"):
                    with self.subTest(pass_path=pass_path, path=path, role=role):
                        argv = self.build(role=role, environ=env)
                        paths = [value.split(os.pathsep) for flag, name, value in zip(argv, argv[1:], argv[2:])
                                 if flag == "--setenv" and name == "PATH"]
                        self.assertEqual(len(paths), 1)
                        if role in ("owner", "agy_owner"):
                            self.assertEqual(paths[0][0], str(BRIDGE_BIN))
                            self.assertEqual(paths[0].count(str(BRIDGE_BIN)), 1)
                            self.assertEqual(len(paths[0]), len(set(paths[0])))
                        else:
                            self.assertNotIn(str(BRIDGE_BIN), paths[0])
                        self.assertIn("/usr/bin", paths[0])
                        self.assertIn("/bin", paths[0])

    def test_role_path_prepend_and_bridge_bin_override(self):
        self.real_config(role_path_prepend={"owner": ["/usr/local/bin", "/usr/local/bin"],
                                           "agy_owner": ["/usr/bin"], "codex_worker": ["/usr/bin"]})
        env = {"HOME": str(self.home), "PATH": "/bin:/usr/local/bin:/usr/bin"}
        separate_bin = ["/bin"] if Path("/bin").resolve() != Path("/usr/bin").resolve() else []
        for role, expected in (("owner", [str(BRIDGE_BIN), "/usr/local/bin", "/bin", "/usr/bin"]),
                               ("agy_owner", [str(BRIDGE_BIN), "/usr/bin", *separate_bin, "/usr/local/bin"]),
                               ("codex_worker", ["/usr/bin", *separate_bin])):
            with self.subTest(role=role):
                argv = self.build(role=role, environ=env)
                self.assertEqual(argv[argv.index("PATH") + 1].split(os.pathsep), expected)
        self.real_config(role_path_prepend={}, owner_bridge_bin="/usr/local/bin", pass_env=["COCODB_BRIDGE_BIN"])
        argv = self.build(environ=env)
        self.assertEqual(argv[argv.index("PATH") + 1].split(":")[0], "/usr/local/bin")
        argv = self.build(environ={**env, "COCODB_BRIDGE_BIN": str(BRIDGE_BIN)})
        self.assertEqual(argv[argv.index("PATH") + 1].split(":")[0], str(BRIDGE_BIN))
        self.assertNotIn("COCODB_BRIDGE_BIN", argv)

    def test_path_prepend_rejects_unsafe_locations_and_types(self):
        original = json.loads(self.config.read_text())
        for changes, candidate in (({"hidden": ["/usr/local/bin"]}, "/usr/local/bin"),
                                   ({"host_tools": [str(self.tool), "/usr/local/bin"]}, "/usr/local/bin"),
                                   ({"hidden": [str(Path("/bin").resolve())]}, "/bin"),
                                   ({"allowed_worktree_roots": ["/usr/local"]}, "/usr/local/bin"),
                                   ({}, str(self.worktree)), ({}, str(self.tmp)), ({}, "/tmp"),
                                   ({}, "bin"), ({}, "/usr/local/bin:/usr/bin"), ({}, 7)):
            for field in ("role_path_prepend", "owner_bridge_bin", "COCODB_BRIDGE_BIN"):
                with self.subTest(candidate=candidate, field=field):
                    config = {**original, **changes}
                    env = {"HOME": str(self.home)}
                    if field == "role_path_prepend":
                        config[field] = {"owner": [candidate]}
                    elif field == "owner_bridge_bin":
                        config[field] = candidate
                    elif isinstance(candidate, str):
                        env[field] = candidate
                    else:
                        continue
                    self.config.write_text(json.dumps(config))
                    with self.assertRaises(SandboxError):
                        self.build(environ=env)
        for value in ([], {"unknown": []}, {"owner": "/usr/local/bin"}):
            self.config.write_text(json.dumps({**original, "role_path_prepend": value}))
            with self.assertRaisesRegex(SandboxError, "role_path_prepend"):
                self.build()
        for field in ("writable_paths", "writable_exceptions"):
            self.config.write_text(json.dumps({**original, field: {"owner": [str(BRIDGE_BIN)]}}))
            with self.assertRaisesRegex(SandboxError, "PATH prepend overlaps"):
                self.build()

    def test_inherited_host_tool_masks_preserve_sibling_path_entries(self):
        bin_dir = self.tool.parent / "bin"
        bin_dir.mkdir()
        tool = self.tool.rename(bin_dir / self.tool.name)
        tool.chmod(0o755)
        sibling = bin_dir / "sibling-tool"
        sibling.write_text("#!/bin/sh\nexit 0\n")
        sibling.chmod(0o755)
        masked_dir = self.tool.parent / "host-tools"
        nested = masked_dir / "nested"
        nested.mkdir(parents=True)
        config = json.loads(self.config.read_text())
        config["host_tools"] = [str(tool), str(masked_dir)]
        self.config.write_text(json.dumps(config))
        env = {"HOME": str(self.home), "PATH": f"{bin_dir}:{masked_dir}:{nested}:/usr/bin:/bin"}
        for role in ("owner", "agy_owner", "codex_worker", "dsh_worker", "sa_native"):
            with self.subTest(role=role):
                argv = self.build(role=role, environ=env)
                path = argv[argv.index("PATH") + 1].split(os.pathsep)
                self.assertNotIn(str(masked_dir), path)
                self.assertNotIn(str(nested), path)
                self.assertIn(str(bin_dir), path)
                self.assertIn("/usr/bin", path)
                self.assertEqual(shutil.which("sibling-tool", path=os.pathsep.join(path)), str(sibling))
                self.assertIn(("--ro-bind", "/dev/null", str(tool)), list(zip(argv, argv[1:], argv[2:])))
                self.assertIn(("--tmpfs", str(masked_dir), "--remount-ro", str(masked_dir)),
                              list(zip(argv, argv[1:], argv[2:], argv[3:])))

    def test_owner_writable_probe_paths_are_derived_from_effective_mounts(self):
        cache = self.home / ".cache"
        cache.mkdir()
        settings = self.home / "settings.json"
        settings.touch()
        git = self.worktree / ".git"
        git.mkdir()
        agents = self.worktree / ".agents"
        agents.mkdir()
        (agents / "hooks.json").write_text("{}")
        paths = [str(path) for path in (cache, settings, git, agents)]
        key = "COCODB_OWNER_WRITABLE_PATHS"
        self.real_config(writable_paths={role: paths for role in ("owner", "agy_owner")}, pass_env=[key])
        env = {"HOME": str(self.home), key: '["/untrusted-path"]'}
        for role in ("owner", "agy_owner", "codex_worker", "dsh_worker", "sa_native"):
            with self.subTest(role=role):
                argv = self.build(role=role, environ=env)
                values = [json.loads(value) for flag, name, value in zip(argv, argv[1:], argv[2:])
                          if flag == "--setenv" and name == key]
                if role in ("owner", "agy_owner"):
                    expected = [str(path) for path in (self.worktree, self.tmp, cache, settings)]
                    if role == "owner":
                        expected.append(str(agents))
                    self.assertEqual(values, [expected])
                else:
                    self.assertEqual(values, [])

    def test_managed_git_metadata_is_readonly_after_legacy_writable_mounts(self):
        repo = self.prod / "repo"
        for args in (("init", "-b", "main", str(repo)),):
            subprocess.run(["git", *args], check=True, capture_output=True)
        def git(*args):
            return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)
        git("-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "--allow-empty", "-m", "initial")
        linked = self.worktree / "linked"
        git("worktree", "add", "-b", "agent/task", str(linked))
        common = repo / ".git"
        gitdir = common / "worktrees" / "linked"
        # A production path cannot appear in writable_paths; use a separate
        # target repo to model legacy P9 configurations with writable metadata.
        config = json.loads(self.config.read_text())
        config["protected_ro"] = [str(self.prod / "other")]
        (self.prod / "other").mkdir()
        config["writable_paths"] = {role: [str(common), str(common / "objects"), str(linked / ".git")]
                                    for role in ("owner", "codex_worker", "dsh_worker")}
        self.config.write_text(json.dumps(config))
        for role in ("owner", "codex_worker", "dsh_worker"):
            with self.subTest(role=role):
                argv = self.build(role=role, worktree=linked)
                triples = list(zip(argv, argv[1:], argv[2:]))
                for path in (linked / ".git", common, gitdir, common / "objects"):
                    self.assertIn(("--ro-bind", str(path), str(path)), triples)
                    mounts = [triple[0] for triple in triples if triple[0] in ("--bind", "--ro-bind")
                              and triple[1:] == (str(path), str(path))]
                    self.assertEqual(mounts[-1], "--ro-bind")
                self.assertIn(("--setenv", "GIT_OPTIONAL_LOCKS", "0"), triples)
        if not shutil.which("bwrap"):
            self.skipTest("real bubblewrap is not installed; mount arguments checked above")
        script = """import errno,json,subprocess,sys
from pathlib import Path
work=Path(sys.argv[1])
def git(*args):
    return subprocess.run(['/usr/bin/git','-c','user.name=Test','-c','user.email=test@example.test',*args],
                          capture_output=True,text=True)
reads=[git(*args).returncode for args in [('status','--porcelain'),('diff',),('log','-1','--oneline')]]
writes=[git(*args) for args in [('commit','--allow-empty','-m','denied'),
    ('update-ref','refs/heads/agent/task','HEAD'),('checkout','agent/task')]]
try:
    (work/'.git').write_text('replaced')
    error=0
except OSError as exc:
    error=exc.errno
print(json.dumps([reads,[p.returncode != 0 and 'Read-only file system' in p.stderr for p in writes],error]))
"""
        for role in ("owner", "codex_worker", "dsh_worker"):
            argv = build_argv(self.config, role, linked, self.home, self.tmp,
                              [sys.executable, "-c", script, str(linked)],
                              environ={"HOME": str(self.home)},
                              which=lambda name: shutil.which("bwrap") if name == "bwrap" else None)
            result = subprocess.run(argv, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), [[0, 0, 0], [True, True, True], errno.EROFS])

    def test_regular_repository_git_directory_is_forced_readonly(self):
        (self.worktree / ".git").mkdir()
        for role in ("owner", "codex_worker", "dsh_worker"):
            argv = self.build(role=role)
            path = str(self.worktree / ".git")
            self.assertIn(("--ro-bind", path, path), list(zip(argv, argv[1:], argv[2:])))

    def test_gitfile_cannot_unmask_an_isolated_directory(self):
        (self.worktree / ".git").write_text("gitdir: " + str(self.secret))
        with self.assertRaisesRegex(SandboxError, "isolated"):
            self.build()

    def test_writable_path_conflicts_and_missing_outside_home(self):
        link = self.home / "alias"
        link.symlink_to(self.prod, target_is_directory=True)
        hidden_link = self.home / "hidden-alias"
        hidden_link.symlink_to(self.secret, target_is_directory=True)
        for forbidden in (self.prod, self.secret):
            for path in (forbidden, forbidden.parent, forbidden / "child"):
                with self.subTest(path=path):
                    self.real_config(writable_paths={"owner": [str(path)]})
                    with self.assertRaisesRegex(SandboxError, "overlaps"):
                        self.build(environ={"HOME": str(self.home)})
        for path in (str(link), str(link / "child"), str(hidden_link), str(hidden_link / "child")):
            with self.subTest(path=path):
                self.real_config(writable_paths={"owner": [path]})
                with self.assertRaisesRegex(SandboxError, "overlaps"):
                    self.build(environ={"HOME": str(self.home)})
        absent = self.prod.parent / "outside-home"
        self.real_config(writable_paths={"owner": [str(absent)]})
        with self.assertRaisesRegex(SandboxError, "under HOME"):
            self.build(environ={"HOME": str(self.home)})
        self.assertFalse(absent.exists())

    def test_example_dsh_atlassian_state_is_writable_only_for_dsh(self):
        self.check_example_dsh_paths((".mcporter", ".npm"))

    def test_example_dsh_harness_state_is_writable_only_for_dsh(self):
        example = Path(__file__).resolve().parents[1] / "deploy/session-sandbox.example.json"
        config = json.loads(example.read_text())
        state = "~/.local/share/deepseek-harness-cli"
        self.assertIn(state, config["writable_paths"]["dsh_worker"])
        for role, paths in config["writable_paths"].items():
            if role != "dsh_worker":
                self.assertNotIn(state, paths)
        self.check_example_dsh_paths((".local/share/deepseek-harness-cli",))

    def check_example_dsh_paths(self, names):
        example = Path(__file__).resolve().parents[1] / "deploy/session-sandbox.example.json"
        config = json.loads(example.read_text())
        # Relocate the example's host paths into temporary copies, retaining its
        # role maps and writable-path lists.
        root = Path(self.temp.name)
        def relocate(value):
            if isinstance(value, str):
                return value.replace("/home/<user>", str(self.home)).replace(
                    "/srv/cocodb", str(root / "srv")).replace("/opt/host-tools", str(root / "tools")).replace(
                    "/run/user/<uid>", str(root / "run"))
            if isinstance(value, list):
                return [relocate(item) for item in value]
            if isinstance(value, dict):
                return {key: relocate(item) for key, item in value.items()}
            return value
        config = relocate(config)
        for path in config["protected_ro"] + config["hidden"] + config["allowed_worktree_roots"]:
            Path(path).mkdir(parents=True, exist_ok=True)
        for path in config["host_tools"]:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).write_text("host tool")
        self.config.write_text(json.dumps(config))
        native_home = root / "native-home"
        native_home.mkdir()
        for role in ("dsh_worker", "codex_worker", "owner", "agy_owner", "sa_native"):
            argv = build_argv(self.config, role, self.worktree, native_home, self.tmp, ["/bin/true"],
                              environ={"HOME": str(self.home)}, which=lambda name: sys.executable)
            triples = list(zip(argv, argv[1:], argv[2:]))
            pairs = list(zip(argv, argv[1:]))
            for protected in config["protected_ro"]:
                self.assertIn(("--ro-bind", protected, protected), triples)
                self.assertNotIn(("--bind", protected, protected), triples)
            for hidden in config["hidden"]:
                self.assertIn(("--tmpfs", hidden), pairs)
                if hidden not in config["writable_exceptions"].get(role, []):
                    self.assertNotIn(("--bind", hidden, hidden), triples)
            for name in names:
                path = str(self.home / name)
                with self.subTest(role=role, name=name):
                    if role == "dsh_worker":
                        self.assertIn(("--bind", path, path), triples)
                    else:
                        self.assertNotIn(("--bind", path, path), triples)
                        writable = [Path(triple[1]) for triple in triples if triple[0] == "--bind"]
                        self.assertFalse(any(Path(path).is_relative_to(mount) for mount in writable))

    @unittest.skipUnless(shutil.which("bwrap"), "real bubblewrap is not installed")
    def test_real_bwrap_owner_bridge_bin_resolves_and_is_readonly(self):
        config = json.loads(self.config.read_text())
        config["protected_ro"].append(str(BRIDGE_BIN.parent))
        config["owner_bridge_bin"] = str(BRIDGE_BIN)
        self.config.write_text(json.dumps(config))
        # Open the existing executable for writing without truncating or modifying it.
        script = ("import json, os, shutil\n"
                  "path = shutil.which('cocodb-bridge-sa')\n"
                  "try:\n    fd = os.open(path, os.O_WRONLY)\n"
                  "except OSError as exc:\n    error = exc.errno\n"
                  "else:\n    os.close(fd)\n    error = 0\n"
                  "print(json.dumps([path, error, os.getuid()]))\n")
        for role in ("owner", "agy_owner"):
            with self.subTest(role=role):
                argv = build_argv(self.config, role, self.worktree, self.home, self.tmp,
                                  [sys.executable, "-c", script], environ={"HOME": str(self.home)},
                                  which=lambda name: shutil.which("bwrap") if name == "bwrap" else None)
                result = subprocess.run(argv, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                path, write_errno, uid = json.loads(result.stdout)
                self.assertEqual(path, str(BRIDGE_BIN / "cocodb-bridge-sa"))
                self.assertIn(write_errno, (errno.EROFS, errno.EACCES))
                self.assertEqual(uid, os.getuid())

    @unittest.skipUnless(shutil.which("bwrap"), "real bubblewrap is not installed")
    def test_real_bwrap_mounts_on_tmp_copies(self):
        vault = self.prod.parent / "ObsNotes"
        vault.mkdir()
        self.real_config(writable_paths={"owner": ["~/.cache", "~/.claude", str(vault)]})
        cache = self.home / ".cache"
        cache.mkdir()
        claude = self.home / ".claude"
        claude.mkdir()
        script = ("import json, os\nfrom pathlib import Path\nresults = []\n"
                  "for p in json.loads(os.environ['TARGETS']):\n"
                  "    try:\n        Path(p).write_text('x')\n        results.append(0)\n"
                  "    except OSError as exc:\n        results.append(exc.errno)\n"
                  "print(json.dumps(results))\n")
        targets = [cache / "yes", claude / "yes", vault / "yes",
                   self.home / "no", self.prod / "no", self.secret / "no"]
        # TARGETS is test data, passed through the explicit environment whitelist.
        config = json.loads(self.config.read_text())
        config["pass_env"].append("TARGETS")
        self.config.write_text(json.dumps(config))
        argv = build_argv(self.config, "owner", self.worktree, self.home, self.tmp,
                          [sys.executable, "-c", script],
                          environ={"HOME": str(self.home), "TARGETS": json.dumps([str(p) for p in targets])},
                          which=lambda name: shutil.which("bwrap") if name == "bwrap" else None)
        result = subprocess.run(argv, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [0, 0, 0, errno.EROFS, errno.EROFS, errno.EROFS])
        self.assertTrue(all(path.is_file() for path in targets[:3]))
        self.assertFalse(any(path.exists() for path in targets[3:]))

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

    def test_all_roles_keep_host_uid_and_gid(self):
        expected = ["--unshare-user", "--uid", str(os.getuid()),
                    "--gid", str(os.getgid())]
        for role in ("owner", "codex_worker", "dsh_worker", "sa_native"):
            with self.subTest(role=role):
                argv = self.build(role=role)
                start = argv.index("--unshare-user")
                self.assertEqual(argv[start:start + len(expected)], expected)

    def test_claude_runtime_environment_is_owner_only(self):
        env = {"CLAUDE_BACKEND": "backend-test", "CLAUDE_GUARD_RUNTIME": "guard-test"}
        for role in ("owner", "codex_worker", "dsh_worker", "sa_native"):
            with self.subTest(role=role):
                argv = self.build(role=role, environ=env)
                triples = list(zip(argv, argv[1:], argv[2:]))
                for key, value in env.items():
                    if role == "owner":
                        self.assertIn(("--setenv", key, value), triples)
                    else:
                        self.assertNotIn(key, argv)

    def test_owner_broker_socket_is_available_to_workers(self):
        env = {"COCODB_OWNER_BROKER_SOCKET": "/tmp/owner-broker/broker.sock"}
        for role in ("owner", "codex_worker", "dsh_worker", "sa_native"):
            argv = self.build(role=role, environ=env)
            triples = list(zip(argv, argv[1:], argv[2:]))
            entry = ("--setenv", "COCODB_OWNER_BROKER_SOCKET", env["COCODB_OWNER_BROKER_SOCKET"])
            if role in ("owner", "codex_worker", "dsh_worker"):
                self.assertIn(entry, triples)
            else:
                self.assertNotIn(entry, triples)

    def test_legacy_pass_env_never_leaks_owner_identity(self):
        owner_env = {name: "owner-secret-" + name for name in (
            "COCODB_OWNER_CREDENTIAL", "COCODB_OWNER_EPOCH", "COCODB_OWNER_TASK_REF",
            "COCODB_OWNER_GUARD_RUNTIME", "COCODB_OWNER_PROBE_COMMAND")}
        worker_env = {name: "worker-value-" + name for name in (
            "COCODB_WORKER_CREDENTIAL", "COCODB_WORKER_OPERATION_ID", "COCODB_WORKER_TASK_REF",
            "HAPI_SESSION_ID", "COCODB_OWNER_BROKER_SOCKET", "COCODB_BRIDGE_DAEMON_MODE")}
        config = json.loads(self.config.read_text())
        config["pass_env"] = list(owner_env)
        # Role-specific additions cannot override the hard filter either.
        config["role_pass_env"] = {role: list(owner_env) for role in
                                   ("codex_worker", "dsh_worker", "sa_native")}
        self.config.write_text(json.dumps(config))
        env = {**owner_env, **worker_env}
        for role in ("owner", "codex_worker", "dsh_worker", "sa_native"):
            argv = self.build(role=role, environ=env)
            triples = list(zip(argv, argv[1:], argv[2:]))
            for key, value in owner_env.items():
                with self.subTest(role=role, key=key):
                    if role == "owner":
                        self.assertIn(("--setenv", key, value), triples)
                    else:
                        self.assertNotIn(key, argv)
                        self.assertNotIn(value, argv)
            if role in ("codex_worker", "dsh_worker"):
                for key, value in worker_env.items():
                    self.assertIn(("--setenv", key, value), triples)

    def test_owner_only_passes_journal_registry_and_probe_command(self):
        env = {"COCODB_JOURNAL_REGISTRY": "/tmp/registry.json",
               "COCODB_OWNER_PROBE_COMMAND": "/bin/probe"}
        owner_argv = self.build(role="owner", environ=env)
        for key, value in env.items():
            with self.subTest(key=key):
                self.assertIn(("--setenv", key, value),
                              list(zip(owner_argv, owner_argv[1:], owner_argv[2:])))
                for role in ("codex_worker", "dsh_worker"):
                    self.assertNotIn(key, self.build(role=role, environ=env))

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
                          which=lambda name: sys.executable if name == "bwrap" else None)
        self.assertTrue(home.is_dir())
        self.assertTrue(tmp.is_dir())
        self.assertLess(argv.index("--tmpfs"), argv.index("--bind"))
        self.assertLess(argv.index("--remount-ro"), argv.index("--bind"))
        self.assertIn(("--bind", str(self.secret), str(self.secret)), list(zip(argv, argv[1:], argv[2:])))
        self.assertIn(("--setenv", "COCODB_JOURNAL", str(self.secret / "journal.sqlite")),
                      list(zip(argv, argv[1:], argv[2:])))
        worker = build_argv(self.config, "codex_worker", self.worktree, self.home, self.tmp,
                            ["/bin/true"], which=lambda name: sys.executable if name == "bwrap" else None)
        self.assertNotIn(("--bind", str(self.secret), str(self.secret)), list(zip(worker, worker[1:], worker[2:])))

    def test_host_run_requires_declared_path_or_probe_or_explicit_exemption(self):
        config = json.loads(self.config.read_text())
        config["host_tools"] = []
        self.config.write_text(json.dumps(config))
        with self.assertRaisesRegex(SandboxError, "claude-host-run"):
            self.build()
        argv = self.build(which=lambda name: sys.executable if name == "bwrap" else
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
                       ["/bin/true"], which=lambda name: sys.executable if name == "bwrap" else None)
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
        self.worker_config({"codex_worker": "/bin/true", "dsh_worker": "/bin/true"})
        journal = self.worker_journal(operations=[("worker-session", "worker-1", "running")])
        env = {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
               "FAKE_BWRAP_OUTPUT": str(output), "COCODB_SESSION_SANDBOX_CONFIG": str(self.config),
               "COCODB_JOURNAL": str(journal), "HAPI_SESSION_ID": "worker-session"}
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
        config = json.loads(self.config.read_text())
        config["home_mode"] = {"codex_worker": "real", "dsh_worker": "real"}
        self.config.write_text(json.dumps(config))
        for shim, argument in (("cocodb-codex-sandboxed", "app-server"),
                               ("cocodb-dsh-sandboxed", "--profile")):
            path = Path(__file__).resolve().parents[1] / "bin" / shim
            result = subprocess.run([sys.executable, str(path), argument], cwd=self.worktree,
                                    env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            argv = json.loads(output.read_text())
            self.assertIn(("--setenv", "HOME", env["HOME"]), list(zip(argv, argv[1:], argv[2:])))
            self.assertNotIn(("--bind", env["HOME"], env["HOME"]), list(zip(argv, argv[1:], argv[2:])))

    def _shim_case(self):
        root = Path(self.temp.name)
        upstream = root / "upstream"
        upstream.write_text("#!/usr/bin/env python3\nimport json, os, sys\n"
                            "print(json.dumps({'args': sys.argv[1:], "
                            "'custom': os.environ.get('CUSTOM_SENTINEL'), "
                            "'journal': os.environ.get('COCODB_JOURNAL')}))\n")
        upstream.chmod(0o755)
        fake_bin = root / "fake-bin"
        fake_bin.mkdir()
        fake = fake_bin / "bwrap"
        fake.write_text("#!/usr/bin/env python3\nimport json, os, sys\n"
                        "open(os.environ['FAKE_BWRAP_OUTPUT'], 'w').write(json.dumps(sys.argv[1:]))\n")
        fake.chmod(0o755)
        marker = root / "bwrap-argv.json"
        self.worker_config({"codex_worker": str(upstream), "dsh_worker": str(upstream)})
        env = {**os.environ, "COCODB_SESSION_SANDBOX_CONFIG": str(self.config),
               "CUSTOM_SENTINEL": "kept", "FAKE_BWRAP_OUTPUT": str(marker),
               "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", "")}
        env.pop("HAPI_SESSION_ID", None)
        return env, marker

    def _run_shim(self, shim, cwd, env, *args):
        path = Path(__file__).resolve().parents[1] / "bin" / shim
        return subprocess.run([sys.executable, str(path), *args], cwd=cwd,
                              env=env, capture_output=True, text=True)

    def test_unmanaged_worker_shims_pass_through_with_and_without_journal(self):
        env, marker = self._shim_case()
        journal = self.worker_journal(operations=[("owner-session", "owner", "spawning"),
                                                  ("other-worker", "worker-1", "running")])
        for shim in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
            for cwd, use_journal, args in ((self.prod, True, ("--profile", "acp")),
                                           (self.prod, False, ("--version",)),
                                           (self.worktree, True, ("--version",))):
                with self.subTest(shim=shim, cwd=cwd, journal=use_journal):
                    marker.unlink(missing_ok=True)
                    case_env = {**env}
                    if use_journal:
                        case_env["COCODB_JOURNAL"] = str(journal)
                    else:
                        case_env.pop("COCODB_JOURNAL", None)
                    result = self._run_shim(shim, cwd, case_env, *args)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(json.loads(result.stdout),
                                     {"args": list(args), "custom": "kept",
                                      "journal": str(journal) if use_journal else None})
                    self.assertFalse(marker.exists())
        missing = Path(self.temp.name) / "missing.sqlite"
        env["COCODB_JOURNAL"] = str(missing)
        result = self._run_shim("cocodb-codex-sandboxed", self.prod, env, "--version")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(missing.exists())

    def test_worker_shims_spawning_operation_enters_sandbox(self):
        env, marker = self._shim_case()
        journal = self.worker_journal(operations=[(None, "worker-1", "spawning")])
        env["COCODB_JOURNAL"] = str(journal)
        for shim, role in (("cocodb-codex-sandboxed", "codex_worker"),
                           ("cocodb-dsh-sandboxed", "dsh_worker")):
            with self.subTest(shim=shim):
                marker.unlink(missing_ok=True)
                result = self._run_shim(shim, self.worktree, env, "--version")
                self.assertEqual(result.returncode, 0, result.stderr)
                argv = json.loads(marker.read_text())
                self.assertIn(("--setenv", "PATH", env["PATH"]),
                              list(zip(argv, argv[1:], argv[2:])))
                self.assertEqual(argv[-2:], [str(Path(self.temp.name) / "upstream"), "--version"])
                # This is the explicit legacy journal-only path, without daemon credentials.
                self.assertNotIn("COCODB_WORKER_CREDENTIAL", argv)
                self.assertNotIn("COCODB_BRIDGE_DAEMON_MODE", argv)

    def test_legacy_managed_worker_claim_preserves_environment(self):
        journal = self.worker_journal(operations=[("worker", "item", "running")])
        self.worker_config({"codex_worker": "/bin/true", "dsh_worker": "/bin/true"})
        with mock.patch.dict(os.environ, {"COCODB_JOURNAL": str(journal), "HAPI_SESSION_ID": "worker"}, clear=True):
            self.assertTrue(managed_worker_session(self.config, self.worktree))
            before = dict(os.environ)
            claim_worker_environment(self.config, self.worktree)
            self.assertEqual(dict(os.environ), before)

    def test_worker_daemon_without_runner_socket_fails_closed(self):
        env, marker = self._shim_case()
        journal = self.worker_journal(operations=[("worker", "item", "running")])
        for indicators in ({"COCODB_BRIDGE_DAEMON_MODE": "1"}, {"COCODB_OWNER_BROKER_SOCKET": "/owner.sock"}):
            for use_journal in (True, False):
                case_env = {**env, **indicators, "HAPI_SESSION_ID": "worker"}
                case_env.pop("COCODB_RUNNER_BROKER_SOCKET", None)
                case_env.pop("COCODB_JOURNAL", None)
                if use_journal:
                    case_env["COCODB_JOURNAL"] = str(journal)
                with self.subTest(indicators=indicators, journal=use_journal), \
                        mock.patch.dict(os.environ, case_env, clear=True):
                    with self.assertRaisesRegex(SandboxError, "COCODB_RUNNER_BROKER_SOCKET required"):
                        claim_worker_environment(self.config, self.worktree)
                    for shim in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
                        result = self._run_shim(shim, self.worktree, case_env, "--version")
                        self.assertEqual(result.returncode, 1, result.stderr)
                        self.assertIn("COCODB_RUNNER_BROKER_SOCKET required", result.stderr)
                        self.assertFalse(marker.exists())

    def test_worker_shims_spawning_operation_passes_expected_role(self):
        env, _ = self._shim_case()
        env["COCODB_JOURNAL"] = str(self.worker_journal(
            operations=[(None, "worker-1", "spawning")]))
        for shim, role in (("cocodb-codex-sandboxed", "codex_worker"),
                           ("cocodb-dsh-sandboxed", "dsh_worker")):
            with self.subTest(shim=shim):
                path = Path(__file__).resolve().parents[1] / "bin" / shim
                main = runpy.run_path(str(path), run_name="shim_test")["main"]
                with mock.patch.dict(os.environ, env, clear=True), \
                     mock.patch.object(Path, "cwd", return_value=self.worktree), \
                     mock.patch("os.execv", side_effect=RuntimeError("executed")) as execv, \
                     mock.patch.object(sys, "argv", [str(path), "--version"]):
                    with self.assertRaisesRegex(RuntimeError, "executed"):
                        main()
                launcher, argv = execv.call_args.args
                self.assertEqual(launcher, str(path.with_name("cocodb-session-sandbox")))
                self.assertEqual(argv[argv.index("--role") + 1], role)

    def test_worker_shims_match_operation_or_binding_and_reject_outside_root(self):
        env, marker = self._shim_case()
        journal = self.worker_journal(operations=[("op-session", "worker-1", "running")],
                                      bindings=[("binding-session", "worker-2", "managed")])
        env["COCODB_JOURNAL"] = str(journal)
        for shim in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
            for session in ("op-session", "binding-session"):
                with self.subTest(shim=shim, session=session):
                    marker.unlink(missing_ok=True)
                    case_env = {**env, "HAPI_SESSION_ID": session}
                    result = self._run_shim(shim, self.worktree, case_env, "--version")
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertTrue(marker.exists())
                    marker.unlink()
                    result = self._run_shim(shim, self.prod, case_env, "--version")
                    self.assertEqual(result.returncode, 1)
                    self.assertIn("outside allowed roots", result.stderr)
                    self.assertFalse(marker.exists())

    def test_worker_session_id_from_parent_cmdline(self):
        journal = self.worker_journal(operations=[("parent-session", "worker-1", "running")])
        self.worker_config({"codex_worker": "/bin/true", "dsh_worker": "/bin/true"})
        env = {"COCODB_JOURNAL": str(journal)}
        for cmdline in (b"hapi\0codex\0--hapi-session-id\0parent-session\0",
                        b"hapi\0codex\0--hapi-session-id=parent-session\0"):
            with self.subTest(cmdline=cmdline):
                self.assertTrue(managed_worker_session(self.config, self.worktree,
                                                       environ=env, ppid_cmdline=cmdline))
        self.assertFalse(managed_worker_session(self.config, self.worktree, environ=env,
                                                ppid_cmdline=b"hapi\0codex\0--version\0"))

    def test_worker_shims_reject_recursive_upstream_and_bad_journal(self):
        env, marker = self._shim_case()
        journal = Path(self.temp.name) / "invalid.sqlite"
        journal.write_text("not sqlite")
        env["COCODB_JOURNAL"] = str(journal)
        for shim, override in (("cocodb-codex-sandboxed", "COCODB_UPSTREAM_CODEX"),
                               ("cocodb-dsh-sandboxed", "COCODB_UPSTREAM_DSH")):
            with self.subTest(shim=shim):
                case_env = {**env, override: str(Path(__file__).resolve().parents[1] / "bin" / shim)}
                result = self._run_shim(shim, self.prod, case_env, "--version")
                self.assertEqual(result.returncode, 1)
                self.assertIn("sandbox shim", result.stderr)
                result = self._run_shim(shim, self.worktree, env, "--version")
                self.assertEqual(result.returncode, 1)
                self.assertIn("journal", result.stderr)
                self.assertFalse(marker.exists())
                case_env["HAPI_SESSION_ID"] = "unknown-session"
                result = self._run_shim(shim, self.prod, case_env, "--version")
                self.assertEqual(result.returncode, 1)
                self.assertIn("journal", result.stderr)

    def test_worker_shims_reject_invalid_config(self):
        env, marker = self._shim_case()
        self.config.write_text("{bad")
        for shim in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
            with self.subTest(shim=shim):
                result = self._run_shim(shim, self.prod, env, "--version")
                self.assertEqual(result.returncode, 1)
                self.assertIn("configuration", result.stderr)
                self.assertFalse(marker.exists())


if __name__ == "__main__":
    unittest.main()
