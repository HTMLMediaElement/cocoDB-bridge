"""The production lock closes the deploy gap: a sync re-locks, and status fails on a writable tree."""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "bin" / "cocodb-prod-lock"

# A production tree with one tracked file in the bridge repo and one in the SA checkout, each with an origin to pull from.
SCRIPT = """set -e
git init -q --bare origin.git
git init -q --bare sa-origin.git
mkdir -p repo/bin repo/upstream/dsh-superagent-prototype/src
cd repo
git init -q .
git config user.email t@example.com
git config user.name t
printf '#!/bin/bash\\n' > bin/tool
printf 'export const a = 1\\n' > upstream/dsh-superagent-prototype/src/a.ts
git add -A
git commit -q -m base
cp {lock} bin/cocodb-prod-lock
chmod +x bin/cocodb-prod-lock
git add -A
git commit -q -m lock
git remote add origin ../origin.git
git push -qu origin master
cd upstream/dsh-superagent-prototype
git init -q .
git config user.email t@example.com
git config user.name t
git add -A src
git commit -q -m base
git remote add origin ../../../sa-origin.git
git push -qu origin master
"""


class ProdLockTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "repo"
        subprocess.run(["bash", "-c", SCRIPT.format(lock=LOCK)], cwd=self.temp.name, check=True,
                       capture_output=True)

    def run_lock(self, *args):
        return subprocess.run([str(self.root / "bin" / "cocodb-prod-lock"), *args], capture_output=True, text=True)

    def test_lock_makes_sources_read_only_and_status_passes(self):
        self.assertEqual(self.run_lock("lock").returncode, 0)
        self.assertFalse(os.access(self.root / "upstream/dsh-superagent-prototype/src/a.ts", os.W_OK))
        done = self.run_lock("status")
        # A read-only tree is the passing case, so a scan that dies on a failed test instead of counting it fails here.
        self.assertEqual(done.returncode, 0, done.stderr or done.stdout)
        self.assertIn("writable tracked files: 0", done.stdout)

    def test_status_fails_when_a_deploy_left_the_tree_open(self):
        self.run_lock("lock")
        # What a deploy does: unlock, pull, and forget the closing lock.
        self.run_lock("unlock")
        self.assertTrue(os.access(self.root / "upstream/dsh-superagent-prototype/src/a.ts", os.W_OK))
        failed = self.run_lock("status")
        self.assertEqual(failed.returncode, 1, failed.stdout)
        # The tracked file, the lock script itself and the two code directories holding them.
        self.assertIn("writable tracked files: 5", failed.stdout)
        self.assertIn("production code is writable", failed.stderr)
        self.assertIn("src/a.ts", failed.stderr)
        # The bridge repository's own file is reported too, not only the SA checkout.
        self.assertIn("bin/tool", failed.stderr)

    def test_sync_pulls_and_locks_in_one_step(self):
        self.run_lock("lock")
        self.run_lock("unlock")
        done = self.run_lock("sync")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("synced and locked", done.stdout)
        self.assertFalse(os.access(self.root / "upstream/dsh-superagent-prototype/src/a.ts", os.W_OK))
        self.assertEqual(self.run_lock("status").returncode, 0)

    def test_lock_reports_every_open_path_once(self):
        self.run_lock("lock")
        self.run_lock("unlock")
        failed = self.run_lock("status")
        paths = [line for line in failed.stderr.splitlines() if line.startswith(str(self.root))]
        self.assertEqual(len(paths), len(set(paths)), paths)
        self.assertEqual(len(paths), 5, paths)

    def test_an_unreadable_sa_checkout_does_not_hide_the_bridge_files(self):
        self.run_lock("lock")
        (self.root / "upstream/dsh-superagent-prototype/.git").rename(self.root / "sa-git")
        done = self.run_lock("status")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("writable tracked files: 0", done.stdout)


if __name__ == "__main__":
    unittest.main()
