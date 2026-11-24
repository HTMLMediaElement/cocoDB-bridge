"""Production defaults and explicit isolation overrides at the SA entry point."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class ProdWrapperEnvironmentTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        for name in ("cocodb-bridge-sa", "cocodb-bridge-prod"):
            target = bin_dir / name
            target.write_bytes((ROOT / "bin" / name).read_bytes())
            target.chmod(0o700)
        bridge = bin_dir / "cocodb-bridge"
        bridge.write_text("#!/bin/sh\n"
                          "if [ \"$1\" = init-journal ]; then echo '{\"status\":\"ok\"}'; exit 0; fi\n"
                          "printf '%s\\n' \"$@\" > \"$TRACE_ARGS\"\n"
                          "env > \"$TRACE_ENV\"\n")
        bridge.chmod(0o700)
        fake_bin = self.root / "fake-bin"
        fake_bin.mkdir()
        fake_python = fake_bin / "python3"
        fake_python.write_text("#!/bin/sh\nprintf '%s' \"$3\" > \"$TRACE_TOKEN_PATH\"\n"
                               "printf '%s\\n' synthetic-token\n")
        fake_python.chmod(0o700)
        fake_install = fake_bin / "install"
        fake_install.write_text("#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$TRACE_INSTALL\"\n")
        fake_install.chmod(0o700)
        self.args = self.root / "args"
        self.env_file = self.root / "env"
        self.token_path = self.root / "token-path"
        self.install = self.root / "install"
        self.env = {"PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
                    "TRACE_ARGS": str(self.args), "TRACE_ENV": str(self.env_file),
                    "TRACE_TOKEN_PATH": str(self.token_path), "TRACE_INSTALL": str(self.install)}

    def run_sa(self, overrides=None):
        result = subprocess.run([str(self.root / "bin/cocodb-bridge-sa"), "status", "--json"],
                                env={**self.env, **(overrides or {})}, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        captured = dict(line.split("=", 1) for line in self.env_file.read_text().splitlines()
                        if "=" in line)
        self.assertEqual(self.args.read_text().splitlines(), ["status", "--json"])
        self.assertEqual(captured["HAPI_ACCESS_TOKEN"], "synthetic-token")
        self.assertEqual(captured["CLI_API_TOKEN"], "synthetic-token")
        return captured

    def test_missing_or_malformed_token_file_returns_only_stable_failure(self):
        import json
        import sys
        fake_python = self.root / 'fake-bin/python3'
        fake_python.write_text('#!/bin/sh\nexec ' + sys.executable + ' "$@"\n')
        settings = self.root / 'synthetic-settings.json'
        for contents in (None, '{}', '{', '{"cliApiToken":null}', '{"cliApiToken":""}'):
            if contents is not None:
                settings.write_text(contents)
            result = subprocess.run([str(self.root / 'bin/cocodb-bridge-prod'), 'status'],
                env=dict(self.env, COCODB_HAPI_TOKEN_FILE=str(settings)), capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stderr, '')
            self.assertEqual(json.loads(result.stdout), {'status': 'failed', 'error_code': 'hapi_token_unavailable'})
            self.assertFalse(self.env_file.exists())

    def test_explicit_environment_token_is_propagated_without_reading_settings(self):
        self.run_sa({'CLI_API_TOKEN': 'synthetic-token', 'COCODB_HAPI_TOKEN_FILE': '/nonexistent'})
        self.assertFalse(self.token_path.exists())

    def test_unset_uses_production_defaults(self):
        env = self.run_sa()
        self.assertEqual(env["HAPI_PUBLIC_URL"], "http://192.168.20.187:3006")
        self.assertEqual(env["COCODB_JOURNAL"],
                         "/home/cclt/soft/cocodb-bridge/state/journal.sqlite")
        self.assertEqual(env["COCODB_JOURNAL_REGISTRY"], "")
        self.assertEqual(env["COCODB_HMAC_KEY_FILE"],
                         "/home/cclt/.config/cocodb-bridge/hmac.key")
        self.assertEqual(env["COCODB_GH"], str(self.root / "bin/gh-cocodb-agent"))
        self.assertEqual(env["COCODB_RESULTS_REPO"],
                         "/home/cclt/soft/cocodb-bridge/assets")
        self.assertEqual(env["COCODB_PROJECT_ORG"], "HTMLMediaElement")
        self.assertEqual(env["COCODB_PROJECT_NUMBER"], "1")
        self.assertEqual(env["COCODB_PROJECT_PAUSED_OPTION"], "Paused")
        self.assertEqual(env["COCODB_CONTRACT_REF"],
                         "https://github.com/HTMLMediaElement/cocoDB/blob/main/projects/"
                         "agentsdb-refine/tasks/active/"
                         "task-aofc-goal-orchestration-research-20261024/WORKFLOW.md")
        self.assertEqual(self.token_path.read_text(), "/home/cclt/.hapi/settings.json")
        self.assertEqual(self.install.read_text().splitlines(),
                         ["-d", "-m", "700", "/home/cclt/soft/cocodb-bridge/state"])

    def test_explicit_overrides_use_isolated_paths(self):
        isolated = self.root / "isolated"
        overrides = {"HAPI_PUBLIC_URL": "http://127.0.0.1:33307",
                     "COCODB_JOURNAL": str(isolated / "journal.sqlite"),
                     "COCODB_JOURNAL_REGISTRY": str(isolated / "journal-registry.json"),
                     "COCODB_HMAC_KEY_FILE": str(isolated / "hmac.key"),
                     "COCODB_HAPI_TOKEN_FILE": str(isolated / "settings.json"),
                     "COCODB_RESULTS_REPO": str(isolated / "assets"),
                     "COCODB_GH": str(isolated / "gh")}
        env = self.run_sa(overrides)
        for key, value in overrides.items():
            if key != "COCODB_HAPI_TOKEN_FILE":
                self.assertEqual(env[key], value)
        self.assertEqual(self.token_path.read_text(), overrides["COCODB_HAPI_TOKEN_FILE"])
        self.assertEqual(self.install.read_text().splitlines()[-1], str(isolated))

    def test_operator_quota_probe_keeps_prod_hapi_token_route(self):
        args = ['owner', 'quota-probe', '--operator', '--pool', 'claude', '--force',
                '--machine-id', 'machine', '--directory', '/work', '--model', 'haiku']
        result = subprocess.run([str(self.root / 'bin/cocodb-bridge-sa'), *args],
                                env=self.env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.args.read_text().splitlines(), args)
        captured = dict(line.split('=', 1) for line in self.env_file.read_text().splitlines() if '=' in line)
        self.assertEqual(captured['HAPI_ACCESS_TOKEN'], 'synthetic-token')
        self.assertTrue(self.token_path.exists())


if __name__ == "__main__":
    unittest.main()
