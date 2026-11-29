"""Production entry points keep mutable state outside a frozen release."""

from contextlib import redirect_stderr
import errno
import io
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


SOURCE = Path(__file__).resolve().parents[1]


class OwnerNoticeTests(unittest.TestCase):
    def test_owner_notice_bounds_and_delegation_contract(self):
        from bridge import deploy, owner
        notice = (SOURCE / "deploy/owner-notice.md").read_text(encoding="utf-8")
        self.assertLessEqual(len(notice.encode("utf-8")), 1200)
        for text in ("理解需求与验收条件", "派发与回收 Worker", "签名回执与决策",
                     "禁止 Owner 自己编写或修改业务代码、测试代码",
                     "禁止自己跑长耗时测试", "禁止自己做大范围源码或日志读取",
                     "直接用 PATH 中的命令（不依赖 cwd）",
                     "cocodb-bridge-sa dispatch --role code --tier sol",
                     "--role worker --tier luna", "--role tool_user --tier flash",
                     "Owner 核实作者 operation：OpenAI→Flash，其他→sol",
                     "简短、结构化结论", "不贴大段代码或完整测试日志"):
            with self.subTest(text=text):
                self.assertIn(text, notice)
        # Every delegation role documented in owner-notice.md must be accepted by owner.resolve.
        for role, tier in (("code", "sol"), ("worker", "luna"),
                           ("tool_user", "flash"), ("crossreview_small", "flash")):
            with self.subTest(role=role, tier=tier):
                fake = mock.Mock(returncode=0, stdout=json.dumps({
                    "schema_version": "model-resolution/v1", "requested_tier": tier,
                    "execution_target": "resolved-" + tier}))
                resolved = owner.resolve(role, tier, runner=lambda *a, **kw: fake)
                self.assertEqual(resolved["requested_tier"], tier)
        self.assertIn("deploy/owner-notice.md", deploy.release_inventory(SOURCE))

    def test_owner_notice_is_packaged_and_router_rules_agree(self):
        dockerfile = (SOURCE / "deploy/containers/Dockerfile.cocodb-core").read_text()
        self.assertIn("COCODB_QUOTA_PROBE_ENABLED=1", dockerfile)
        self.assertIn("COPY deploy/owner-notice.md /opt/cocodb/deploy/owner-notice.md", dockerfile)
        rules = (SOURCE / "sa-templates/AGENTS.md").read_text(encoding="utf-8")
        self.assertLessEqual(len(rules.encode("utf-8")), 1100)
        self.assertEqual(rules, (SOURCE / "sa-templates/dsh-home/AGENTS.md").read_text(encoding="utf-8"))
        for text in ("禁自写业务/测试、跑长测试、批量读源码/日志",
                     "sol/code", "luna/worker", "flash/tool_user",
                     "PR 均由 Owner 响应", "核实作者 operation 模型族",
                     "OpenAI→Flash，其他→sol", "Router 不代派发、审阅或发布"):
            with self.subTest(text=text):
                self.assertIn(text, rules)


class OwnerEnvProbeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.journal_dir = self.root / "state"
        self.journal_dir.mkdir()
        self.journal = self.journal_dir / "journal.sqlite"
        self.journal.write_bytes(b"")
        self.rules = self.root / "AGENTS.md"
        self.rules.write_text("rules\n")
        self.tmp = self.root / "tmp"
        self.tmp.mkdir()
        self.env = {
            "PATH": str(SOURCE / "bin") + os.pathsep + os.environ.get("PATH", ""),
            "TMPDIR": str(self.tmp),
            "COCODB_OWNER_CREDENTIAL": "test-credential",
            "COCODB_JOURNAL": str(self.journal),
            "COCODB_JOURNAL_REGISTRY": str(self.root / "registry.json"),
            "HAPI_SESSION_ID": "test-session",
            "COCODB_AGENTS_RULES": str(self.rules),
        }

    def probe(self, overrides=None):
        return subprocess.run([sys.executable, "-B", str(SOURCE / "bin/cocodb-owner-env-probe")],
                              env={**self.env, **(overrides or {})},
                              cwd=self.root, capture_output=True, text=True)

    def test_valid_environment_passes(self):
        result = self.probe()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_official_bootstrap_probe_resolves_installed_copy_and_keeps_checks(self):
        env = dict(self.env, PYTHONPATH=str(SOURCE), PYTHONDONTWRITEBYTECODE='1',
                   COCODB_OWNER_PROBE_COMMAND='["/opt/cocodb/bin/cocodb-owner-env-probe"]')
        command = [sys.executable, '-B', '-c',
                   'from bridge.owner import probe_environment; raise SystemExit(0 if probe_environment() else 1)']
        for overrides, expected in (({}, 0), ({'COCODB_AGENTS_RULES': str(self.root / 'missing')}, 1),
                                    ({'PATH': str(self.tmp)}, 1),
                                    ({'COCODB_OWNER_PROBE_COMMAND': '["/missing/cocodb-owner-env-probe"]'}, 1)):
            with self.subTest(overrides=overrides):
                result = subprocess.run(command, env=dict(env, **overrides), cwd=self.root,
                                        capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, expected, result.stderr)

    def test_daemon_probe_keeps_path_checks_and_does_not_touch_legacy_journal(self):
        env = {**self.env, "COCODB_OWNER_BROKER_SOCKET": str(self.root / "owner.sock"),
               "COCODB_BRIDGE_DAEMON_MODE": "1", "COCODB_JOURNAL": str(self.root / "absent/journal.db")}
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch("pathlib.Path.cwd", return_value=self.root), \
                mock.patch("bridge.daemon_client.send", return_value={"status": "ok", "result": {"ok": True}}) as send:
            loaded = runpy.run_path(str(SOURCE / "bin/cocodb-owner-env-probe"), run_name="test")
            self.assertEqual(loaded["main"](), 0)
        self.assertEqual(send.call_args.args[:2], (env["COCODB_OWNER_BROKER_SOCKET"], "owner.probe"))
        self.assertFalse((self.root / "absent").exists())

    def test_missing_bridge_command_in_path_is_reported_without_credentials(self):
        env = {"PATH": str(self.tmp), "OPENAI_API_KEY": "secret-api-value",
               "ANTHROPIC_AUTH_TOKEN": "secret-token-value"}
        result = self.probe(env)
        self.assertEqual(result.returncode, 1)
        self.assertIn("current PATH is missing cocodb-bridge-sa", result.stderr)
        for secret in (self.env["COCODB_OWNER_CREDENTIAL"], env["OPENAI_API_KEY"],
                       env["ANTHROPIC_AUTH_TOKEN"]):
            self.assertNotIn(secret, result.stdout + result.stderr)

    def test_shadowed_bridge_command_in_path_is_rejected(self):
        shadow = self.root / "shadow" / "cocodb-bridge-sa"
        shadow.parent.mkdir()
        env = {"PATH": str(shadow.parent) + os.pathsep + self.env["PATH"]}
        shadow.symlink_to(SOURCE / "bin/cocodb-bridge-sa")
        result = self.probe(env)
        self.assertEqual(result.returncode, 0, result.stderr)

        shadow.unlink()
        shadow.write_text("#!/bin/sh\nexit 0\n")
        shadow.chmod(0o755)
        result = self.probe(env)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(f"current PATH resolves cocodb-bridge-sa to unexpected binary: {shadow}", result.stderr)
        self.assertNotIn(self.env["COCODB_OWNER_CREDENTIAL"], result.stdout + result.stderr)

    def test_writable_path_probes_leave_files_unchanged(self):
        writable = self.root / "writable"
        writable.mkdir()
        file = writable / "settings.json"
        file.write_text("private test contents")
        before = sorted(self.root.rglob("*"))
        result = self.probe({"COCODB_OWNER_WRITABLE_PATHS": json.dumps([str(writable), str(file)])})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(sorted(self.root.rglob("*")), before)
        self.assertEqual(file.read_text(), "private test contents")

    def test_writable_probe_reports_exact_path_and_errno(self):
        readonly = self.root / "readonly"
        readonly.mkdir()
        denied = self.root / "denied"
        denied.mkdir()
        file = self.root / "file.json"
        file.write_text("private test contents")
        missing = self.root / "missing"
        env = {**self.env, "TMPDIR": str(readonly), "OPENAI_API_KEY": "secret-api-value",
               "COCODB_OWNER_WRITABLE_PATHS": json.dumps([str(file), str(missing)])}
        create = tempfile.TemporaryFile
        open_file = os.open

        def create_probe(*args, dir, **kwargs):
            if dir == readonly:
                raise OSError(errno.EROFS, "private error detail")
            if dir == denied:
                raise OSError(errno.EACCES, "private error detail")
            return create(*args, dir=dir, **kwargs)

        def open_probe(path, flags, *args, **kwargs):
            if path == file:
                self.assertEqual(flags & os.O_ACCMODE, os.O_WRONLY)
                self.assertFalse(flags & (os.O_TRUNC | os.O_CREAT))
                raise OSError(errno.EROFS, "private error detail")
            return open_file(path, flags, *args, **kwargs)

        stderr = io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch("pathlib.Path.cwd", return_value=denied), \
                mock.patch("tempfile.TemporaryFile", side_effect=create_probe), \
                mock.patch("os.open", side_effect=open_probe), redirect_stderr(stderr):
            loaded = runpy.run_path(str(SOURCE / "bin/cocodb-owner-env-probe"), run_name="test")
            self.assertEqual(loaded["main"](), 1)
        output = stderr.getvalue()
        for path, category in ((readonly, "EROFS"), (denied, "EACCES"), (file, "EROFS"), (missing, "ENOENT")):
            self.assertIn(f"writable probe failed ({category}): {path}", output)
        for secret in (env["COCODB_OWNER_CREDENTIAL"], env["OPENAI_API_KEY"], "private error detail"):
            self.assertNotIn(secret, output)
        self.assertEqual(file.read_text(), "private test contents")

    def test_missing_required_environment_fails_closed(self):
        for name in ("COCODB_OWNER_CREDENTIAL", "COCODB_JOURNAL",
                     "COCODB_JOURNAL_REGISTRY", "HAPI_SESSION_ID"):
            with self.subTest(name=name):
                result = self.probe({name: ""})
                self.assertEqual(result.returncode, 1)
                self.assertIn(name, result.stderr)
                self.assertIn("owner environment probe failed:", result.stderr)

    def test_unwritable_journal_parent_fails_closed(self):
        if os.geteuid() == 0:
            self.skipTest("root bypasses directory write permissions")
        self.journal_dir.chmod(0o555)
        self.addCleanup(self.journal_dir.chmod, 0o700)
        result = self.probe()
        self.assertEqual(result.returncode, 1)
        self.assertIn("parent is not writable", result.stderr)
        if sys.platform.startswith("linux"):
            self.assertIn(f"writable probe failed (EACCES): {self.journal_dir}", result.stderr)

    def test_unreadable_rules_fail_closed(self):
        if os.geteuid() == 0:
            self.skipTest("root bypasses file read permissions")
        self.rules.chmod(0o000)
        result = self.probe()
        self.assertEqual(result.returncode, 1)
        self.assertIn("rules are not a readable file", result.stderr)


class FrozenBridgeTests(unittest.TestCase):
    def test_dispatch_merges_remit_beside_journal(self):
        from bridge import deploy
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            release = base / "release" / "bridge"
            bin_dir = release / "bin"
            bin_dir.mkdir(parents=True)
            shutil.copy2(SOURCE / "bin/cocodb-bridge-sa", bin_dir / "cocodb-bridge-sa")
            bridge_prod = bin_dir / "cocodb-bridge-prod"
            bridge_prod.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$TRACE_ARGS"\n'
                                   'printf "%s\\n" \'{"status":"ok"}\'\n')
            bridge_prod.chmod(0o755)
            session_link = bin_dir / "cocodb-session-link"
            session_link.write_text("#!/bin/sh\nexit 0\n")
            session_link.chmod(0o755)
            notice = release / "deploy/worker-notice.md"
            notice.parent.mkdir()
            notice.write_text("fixed worker notice\n")
            state = base / "state"
            state.mkdir()
            journal = state / "journal.sqlite"
            journal.write_bytes(b"")
            remit = base / "remit.md"
            remit.write_text("bounded remit\n")
            trace = base / "args.txt"
            cwd = base / "business-repo"
            cwd.mkdir()
            deploy._freeze(release)
            try:
                deploy._verify_frozen(release)
                self.assertTrue(os.access(bin_dir / "cocodb-bridge-sa", os.X_OK))
                result = subprocess.run(["cocodb-bridge-sa", "dispatch",
                                         "--prompt-file", str(remit)],
                                        env={"PATH": str(bin_dir) + os.pathsep + os.environ.get("PATH", ""),
                                             "COCODB_JOURNAL": str(journal),
                                             "TRACE_ARGS": str(trace)},
                                        cwd=cwd, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                args = trace.read_text().splitlines()
                merged = Path(args[args.index("--prompt-file") + 1])
                self.assertEqual(merged.parent, state / "prompts")
                self.assertEqual(merged.read_text(), "bounded remit\n\n\nfixed worker notice\n")
                self.assertFalse((release / "state").exists())
            finally:
                release.chmod(0o755)
                for directory in (path for path in release.rglob("*") if path.is_dir()):
                    directory.chmod(0o755)


class SaReleaseTests(unittest.TestCase):
    def test_external_prod_dir_and_model_resolver_reach_child(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            release = base / "release" / "bridge"
            shutil.copytree(SOURCE / "sa-templates", release / "sa-templates")
            (release / "bin").mkdir()
            shutil.copy2(SOURCE / "bin/cocodb-sa-prod", release / "bin/cocodb-sa-prod")
            package = release / "upstream/dsh-superagent-prototype"
            (package / "lib").mkdir(parents=True)
            (package / "package.json").write_text('{"version":"0.1.0"}')
            (package / "tsdown.config.ts").write_text("export default {}\n")
            (package / "cordis.patch.yml").write_text("[]\n")
            (package / "src").mkdir()
            (package / "src/index.ts").write_text("export {}\n")
            (package / "lib/index.js").write_text("export {};\n")
            manifest = runpy.run_path(str(SOURCE / "bin/cocodb-sa-build-manifest"))["write_manifest"]
            manifest(release)
            prod = base / "mutable-sa"
            with mock.patch.dict(os.environ, {"PATH": "/usr/bin",
                                           "COCODB_SA_PROD_DIR": str(prod),
                                           "COCODB_MODEL_RESOLVER": "test-resolver"}, clear=True):
                loaded = runpy.run_path(str(release / "bin/cocodb-sa-prod"))
                self.assertEqual(loaded["PROD"], prod)
                with mock.patch("sys.argv", ["cocodb-sa-prod"]), \
                     mock.patch("subprocess.run") as bootstrap, \
                     mock.patch("os.chdir"), mock.patch("os.execvpe") as execute:
                    loaded["prepare"]()
            self.assertFalse((release / "sa-prod").exists())
            self.assertTrue((prod / "sa-state").is_dir())
            self.assertTrue((prod / "dsh-home").is_dir())
            self.assertTrue((prod / "sa-hold.json").is_file())
            self.assertTrue((prod / "sa.patch.json").is_file())
            self.assertEqual(bootstrap.call_args.kwargs["env"]["COCODB_MODEL_RESOLVER"], "test-resolver")
            self.assertEqual(execute.call_args.args[2]["COCODB_MODEL_RESOLVER"], "test-resolver")
            self.assertEqual(execute.call_args.args[2]["DSH_HOME"], str(prod / "dsh-home"))


class PinTests(unittest.TestCase):
    def test_e4_sa_pin(self):
        self.assertEqual(json.loads((SOURCE / "sa-pin.json").read_text()), {
            "repo": "deepseek-ai/dsh-superagent-prototype",
            "commit": "b17481e1fd272f8771ded50e09efca99481b68a6",
            "tree": "5a01e0cdb7ccae8da816baa277ec5e541e86d6fe",
        })
