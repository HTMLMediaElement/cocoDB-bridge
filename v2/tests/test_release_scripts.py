"""Exercise release orchestration in a disposable Git repo, without systemd writes."""
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import unittest


SOURCE = Path(__file__).resolve().parents[2]


@unittest.skipUnless((SOURCE / "deploy/release-v2.sh").exists(), "source-only shell tests")
class ReleaseScriptsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.prod = self.root / "prod"
        self.unit = self.root / "systemd"
        self.calls = self.root / "calls"
        self.pid_file = self.root / "pid"
        self.env = {**os.environ, "PATH": f"{self.bin}:{os.environ['PATH']}",
                    "COCODB_V2_PROD_ROOT": str(self.prod),
                    "COCODB_V2_SYSTEMD_DIR": str(self.unit),
                    "FIXTURE_CALLS": str(self.calls), "FIXTURE_PID": str(self.pid_file)}
        for name in ("deploy/release-v2.sh", "scripts/slice_verify.sh"):
            dest = self.repo / name
            dest.parent.mkdir(exist_ok=True)
            shutil.copyfile(SOURCE / name, dest)
        (self.repo / "v2").mkdir()
        (self.repo / "v2/cli.py").write_text("")
        self.git("init", "-q")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("config", "user.name", "Fixture")
        self.git("add", ".")
        self.git("commit", "-qm", "fixture")
        self.sha = self.git("rev-parse", "HEAD").strip()

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.repo, text=True,
                                       stderr=subprocess.DEVNULL)

    def run_release(self, *args):
        return subprocess.run(["bash", "deploy/release-v2.sh", *args], cwd=self.repo,
                              env=self.env, capture_output=True, text=True)

    def stub(self, name, body):
        path = self.bin / name
        path.write_text("#!/usr/bin/env python3\n" + body)
        path.chmod(0o755)

    def test_dry_run_is_read_only_and_resolves_commit(self):
        result = self.run_release("HEAD", "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"commit={self.sha}", result.stdout)
        self.assertFalse(self.prod.exists())
        self.assertFalse(self.unit.exists())
        self.assertNotIn("detached", self.git("worktree", "list"))

    def test_rejects_dirty_untracked_and_invalid_ref(self):
        for path in ("v2/cli.py", "untracked.py"):
            with self.subTest(path=path):
                target = self.repo / path
                target.write_text("dirty\n")
                self.assertNotEqual(self.run_release("HEAD", "--dry-run").returncode, 0)
                if path == "v2/cli.py":
                    self.git("checkout", "--", path)
                else:
                    target.unlink()
        self.assertNotEqual(self.run_release("missing-ref", "--dry-run").returncode, 0)
        self.assertFalse(self.prod.exists())

    def test_release_pins_checkout_and_verifies_live_cwd(self):
        target = self.prod / self.sha
        self.env["FIXTURE_TARGET"] = str(target)
        self.stub("systemctl", """import os, pathlib, subprocess, sys
args = sys.argv[1:]
with open(os.environ['FIXTURE_CALLS'], 'a') as out:
    out.write(' '.join(args) + '\\n')
pid_file = pathlib.Path(os.environ['FIXTURE_PID'])
if 'restart' in args:
    child = subprocess.Popen(['sleep', '60'], cwd=os.environ['FIXTURE_TARGET'],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    pid_file.write_text(str(child.pid))
elif 'show' in args:
    prop = args[args.index('-p') + 1]
    print({'ActiveState': 'active', 'MainPID': pid_file.read_text(), 'NRestarts': '0'}[prop])
""")
        def stop_fixture():
            if self.pid_file.exists():
                try:
                    os.kill(int(self.pid_file.read_text()), signal.SIGTERM)
                except ProcessLookupError:
                    pass
        self.addCleanup(stop_fixture)
        result = self.run_release("--skip-tests", "HEAD")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((target.parent / "current").readlink(), target)
        self.assertIn(f"cwd={target}", result.stdout)
        self.assertIn("NRestarts=0", result.stdout)
        self.assertIn("--user daemon-reload", self.calls.read_text())
        self.assertIn("--user restart cocodb-v2.service", self.calls.read_text())
        dropin = self.unit / "cocodb-v2.service.d/20-production-checkout.conf"
        self.assertEqual(dropin.read_text(), f"[Service]\nWorkingDirectory={target}\n")
        self.assertEqual(subprocess.run(["git", "-C", str(target), "symbolic-ref", "-q", "HEAD"],
                                        capture_output=True).returncode, 1)
        (target / "untracked.py").write_text("dirty")
        self.assertNotEqual(self.run_release("HEAD", "--dry-run").returncode, 0)

    def test_failed_tests_do_not_switch_service(self):
        python = self.bin / "python3"
        python.write_text("#!/bin/sh\nexit 44\n")
        python.chmod(0o755)
        result = self.run_release("HEAD")
        self.assertEqual(result.returncode, 44, result.stderr)
        self.assertFalse(self.unit.exists())
        self.assertFalse(self.calls.exists())

    def test_slice_fails_on_residue_and_freezes_committed_diff(self):
        smoke = self.repo / "docker/test/run-tests.sh"
        smoke.parent.mkdir(parents=True)
        smoke.write_text("exit 0\n")
        self.git("add", ".")
        self.git("commit", "-qm", "smoke fixture")
        (self.bin / "python3").write_text("#!/bin/sh\necho '{}'\n")
        (self.bin / "python3").chmod(0o755)
        (self.bin / "docker").write_text("#!/bin/sh\nprintf '%s' \"${FIXTURE_RESIDUE:-}\"\n")
        (self.bin / "docker").chmod(0o755)
        patch = self.root / "review.patch"
        env = {**self.env, "COCODB_REVIEW_PATCH": str(patch)}
        result = subprocess.run(["bash", "scripts/slice_verify.sh", "HEAD~1"], cwd=self.repo,
                                env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"cocodb_run_containers":0,"cocodb_run_images":0', result.stdout)
        self.assertIn("docker/test/run-tests.sh", patch.read_text())
        result = subprocess.run(["bash", "scripts/slice_verify.sh", "HEAD~1"], cwd=self.repo,
                                env={**env, "FIXTURE_RESIDUE": "leftover\n"},
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("resources remain", result.stderr)
