"""Production entry points keep mutable state outside a frozen release."""

import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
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
        self.env = {
            "PATH": os.environ.get("PATH", ""),
            "COCODB_OWNER_CREDENTIAL": "test-credential",
            "COCODB_JOURNAL": str(self.journal),
            "COCODB_JOURNAL_REGISTRY": str(self.root / "registry.json"),
            "HAPI_SESSION_ID": "test-session",
            "COCODB_AGENTS_RULES": str(self.rules),
        }

    def probe(self, overrides=None):
        return subprocess.run([str(SOURCE / "bin/cocodb-owner-env-probe")],
                              env={**self.env, **(overrides or {})},
                              capture_output=True, text=True)

    def test_valid_environment_passes(self):
        result = self.probe()
        self.assertEqual(result.returncode, 0, result.stderr)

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

    def test_unreadable_rules_fail_closed(self):
        if os.geteuid() == 0:
            self.skipTest("root bypasses file read permissions")
        self.rules.chmod(0o000)
        result = self.probe()
        self.assertEqual(result.returncode, 1)
        self.assertIn("rules are not a readable file", result.stderr)


class FrozenBridgeTests(unittest.TestCase):
    def test_dispatch_merges_remit_beside_journal(self):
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
            release.chmod(0o555)
            try:
                result = subprocess.run([str(bin_dir / "cocodb-bridge-sa"), "dispatch",
                                         "--prompt-file", str(remit)],
                                        env={"PATH": os.environ.get("PATH", ""),
                                             "COCODB_JOURNAL": str(journal),
                                             "TRACE_ARGS": str(trace)},
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                args = trace.read_text().splitlines()
                merged = Path(args[args.index("--prompt-file") + 1])
                self.assertEqual(merged.parent, state / "prompts")
                self.assertEqual(merged.read_text(), "bounded remit\n\n\nfixed worker notice\n")
                self.assertFalse((release / "state").exists())
            finally:
                release.chmod(0o755)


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
            "commit": "3c7c40fcb4c1ca4dcd23e734c45cb7459b0fd8a1",
            "tree": "35c862b4d7990511f83ad9d83d4c674450dc5d4a",
        })
