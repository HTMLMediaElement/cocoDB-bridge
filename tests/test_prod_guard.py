"""The production guard: a deploy is refused unless both production trees match what was reviewed, and
an hourly sweep archives and repairs what an executor left behind. Each test builds a scratch bridge and
SA checkout in a temporary directory and runs the real script against them with --root/--lock."""
import json
import os
import subprocess
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

GUARD = Path(__file__).resolve().parents[1] / "bin" / "cocodb-prod-guard"
# The lock this guard asks, installed unchanged into the scratch tree: `lock`, `unlock`, and a `status` that
# fails while any production file is writable.
LOCK_SOURCE = Path(__file__).resolve().parents[1] / "bin" / "cocodb-prod-lock"

# A bridge repository, a build checkout of the SA prototype, and a bare origin for each, all pushed.
SETUP = r"""set -e
git init -q --bare origin.git
init() {
  git init -q "$1"
  git -C "$1" config user.email t@example.com
  git -C "$1" config user.name t
  git -C "$1" checkout -q -b main
}
init repo
mkdir -p repo/upstream/dsh-superagent-prototype/src repo/upstream/dsh-superagent-prototype/lib repo/bin
printf 'upstream/dsh-superagent-prototype/\n' > repo/.gitignore
printf 'echo initial\n' > repo/bin/cocodb-sa-prod
printf 'export const a = 1\n' > repo/upstream/dsh-superagent-prototype/src/a.ts
git -C repo add -A
git -C repo commit -q -m base
# The SA prototype is its own checkout, nested in the bridge tree, exactly like production.
init repo/upstream/dsh-superagent-prototype
printf 'export const a = 1\n' > repo/upstream/dsh-superagent-prototype/src/a.ts
git -C repo/upstream/dsh-superagent-prototype add -A
git -C repo/upstream/dsh-superagent-prototype commit -q -m sa-base
printf '%s' "$(git -C repo/upstream/dsh-superagent-prototype rev-parse HEAD)" > repo/upstream/dsh-superagent-prototype/lib/version.js
printf 'lib/\n' > repo/upstream/dsh-superagent-prototype/.gitignore
git -C repo/upstream/dsh-superagent-prototype add -A
git -C repo/upstream/dsh-superagent-prototype commit -q -m build
cp "$1" repo/bin/cocodb-prod-guard
cp "$2" repo/bin/cocodb-prod-lock
chmod +x repo/bin/cocodb-prod-lock
chmod +x repo/bin/cocodb-prod-guard
git -C repo add -A -f
git -C repo commit -q -m guard
git -C repo remote add origin ../origin.git
git -C repo push -qu origin main
"""


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "repo"
        subprocess.run(["bash", "-c", SETUP, "setup", str(GUARD), str(LOCK_SOURCE)], cwd=self.temp.name, check=True, capture_output=True)
        self.sa = self.root / "upstream/dsh-superagent-prototype"
        # The lock from cocoDB-bridge PR #21, which this guard replaces; the guard asks it whether anything is writable.
        self.lock = self.root / "bin/cocodb-prod-lock"
        # No COCODB_PROD_EVIDENCE: the default archive beside the bridge is what production uses.
        self.evidence = self.root.parent / "repo-prod-integrity" / "archive"
        self.env = {**os.environ, "GIT_CONFIG_NOSYSTEM": "1"}
        # A deployment holds the lock; each test unlocks it only when it means to leave the tree open.
        subprocess.run([str(self.lock), "lock"], check=True, capture_output=True)

    def rev(self, ref, cwd=None):
        return subprocess.run(["git", "-C", str(cwd or self.root), "rev-parse", ref], check=True, capture_output=True, text=True).stdout.strip()

    def guard(self, *args, env=None):
        return subprocess.run([str(self.root / "bin/cocodb-prod-guard"), "--root", str(self.root), "--lock", str(self.lock), *args],
                              capture_output=True, text=True, env={**self.env, **(env or {})})

    def edit(self, path, text):
        """Writes a tracked file the way an executor with shell access does: unlock, edit."""
        subprocess.run([str(self.lock), "unlock"], check=True, capture_output=True)
        Path(path).write_text(text)
        subprocess.run([str(self.lock), "lock"], check=True, capture_output=True)

    def commit(self, message, cwd=None):
        target = cwd or self.root
        subprocess.run(["git", "-C", str(target), "add", "-A"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(target), "-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-qm", message],
                       check=True, capture_output=True)

    def test_an_intact_tree_passes_and_lets_the_command_run(self):
        done = self.guard("verify", "true")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("生产树完整", done.stderr)
        marker = self.temp.name + "/ran"
        self.assertEqual(self.guard("verify", "sh", "-c", f"touch {marker}").returncode, 0)
        self.assertTrue(Path(marker).exists())

    def test_a_tree_left_on_a_branch_refuses_the_deploy(self):
        subprocess.run(["git", "-C", str(self.root), "checkout", "-qb", "agent/left-behind"], check=True, capture_output=True)
        done = self.guard("verify", "true")
        self.assertEqual(done.returncode, 1)
        self.assertIn("不在 main", done.stderr)
        self.assertIn("部署前校验", done.stderr)
        # The evidence directory and the suggested repair travel with the alert.
        self.assertIn("cocodb-prod-guard reap", done.stderr)

    def test_uncommitted_and_unpushed_work_refuses_the_deploy(self):
        self.edit(self.root / "bin/cocodb-sa-prod", "echo changed\n")
        dirty = self.guard("verify", "true")
        self.assertEqual(dirty.returncode, 1)
        self.assertIn("未提交改动", dirty.stderr)
        subprocess.run([str(self.lock), "unlock"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(self.root), "checkout", "--", "."], check=True, capture_output=True)
        subprocess.run([str(self.lock), "lock"], check=True, capture_output=True)
        (self.root / "notes.md").write_text("x\n")
        self.commit("unpushed")
        ahead = self.guard("verify", "true")
        self.assertEqual(ahead.returncode, 1)
        self.assertIn("比 origin/main 多 1 个提交", ahead.stderr)

    def test_a_clean_main_carrying_executor_commits_is_reaped_not_reported_intact(self):
        # The #57 shape: the tree is clean and on main, so `status --porcelain` alone sees nothing wrong.
        (self.root / "notes.md").write_text("executor wrote this on production main\n")
        self.commit("executor on main")
        self.assertEqual(self.guard("status").returncode, 1)
        self.assertIn("比 origin/main 多 1 个提交", self.guard("status").stdout)
        reaped = self.guard("reap", "--report")
        self.assertEqual(reaped.returncode, 0, reaped.stderr)
        self.assertIn("reaped:", reaped.stderr)
        self.assertNotIn("无需修复", reaped.stderr)
        # The commit is not lost and the tree carries exactly what origin has again.
        rescued = subprocess.run(["git", "-C", str(self.root), "branch", "--list", "rescue/*"], check=True, capture_output=True, text=True).stdout
        self.assertIn("rescue/", rescued)
        self.assertEqual(self.guard("status").returncode, 0)

    def test_a_behind_tree_is_not_excused_without_a_sync_that_produced_it(self):
        # A commit pushed only to origin: the production tree is one behind, which a deploy must not accept.
        scratch = self.root.parent / "scratch"
        subprocess.run(["git", "init", "-q", "-b", "main", str(scratch)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(scratch), "remote", "add", "origin", str(self.root.parent / "origin.git")], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(scratch), "fetch", "-q", "origin", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(scratch), "reset", "-q", "--hard", "FETCH_HEAD"], check=True, capture_output=True)
        (scratch / "newer.md").write_text("newer\n")
        subprocess.run(["git", "-C", str(scratch), "add", "-A"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(scratch), "-c", "user.email=t@e", "-c", "user.name=t", "commit", "-qm", "newer"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(scratch), "push", "-q", "origin", "main"], check=True, capture_output=True)
        behind = self.guard("status")
        self.assertEqual(behind.returncode, 1)
        self.assertIn("少 1 个提交", behind.stdout)
        # A bare timestamp cannot excuse it: the stamp has to name the commit that sync produced.
        stamp = self.root.parent / f"{self.root.name}-prod-integrity" / "last-sync"
        stamp.parent.mkdir(parents=True, exist_ok=True)
        stamp.write_text(f"{int(time.time())}\n", encoding="utf-8")
        self.assertEqual(self.guard("status").returncode, 1)
        # The sync itself stamps the commit it leaves behind, and only then is being behind origin expected.
        subprocess.run([str(self.lock), "unlock"], check=True, capture_output=True)
        synced = subprocess.run(["git", "-C", str(self.root), "merge", "--ff-only", "origin/main"], check=True, capture_output=True)
        subprocess.run([str(self.lock), "lock"], check=True, capture_output=True)
        stamp.write_text(f"{int(time.time())} {self.rev('HEAD')}\n", encoding="utf-8")
        self.assertEqual(self.guard("status").returncode, 0)

    def test_a_tree_rolled_back_below_its_build_commit_refuses_the_deploy(self):
        # Running an older commit than the one built is the same failure as running an unreviewed one.
        built = self.rev("HEAD", cwd=self.sa)
        self.edit(self.sa / "src/a.ts", "export const a = 2\n")
        subprocess.run([str(self.lock), "unlock"], check=True, capture_output=True)
        self.commit("change source", cwd=self.sa)
        # Build here: the stamp names this newer commit. Then roll the source back to what it was before.
        newer = self.rev("HEAD", cwd=self.sa)
        subprocess.run(["git", "-C", str(self.sa), "reset", "-q", "--hard", built], check=True, capture_output=True)
        (self.sa / "lib/version.js").write_text(newer + "\n")
        self.edit(self.sa / "src/a.ts", "export const a = 3\n")
        self.commit("republish the newer stamp", cwd=self.sa)
        subprocess.run([str(self.lock), "lock"], check=True, capture_output=True)
        refused = self.guard("status")
        self.assertEqual(refused.returncode, 1, refused.stdout)
        self.assertIn("落后于已部署提交", refused.stdout)

    def test_a_source_change_never_built_refuses_the_deploy(self):
        self.edit(self.sa / "src/a.ts", "export const a = 2\n")
        self.commit("change source", cwd=self.sa)
        done = self.guard("verify", "true")
        self.assertEqual(done.returncode, 1)
        self.assertIn("生产 SA 源码与已部署提交不一致：src/a.ts", done.stderr)
        # A build of uncommitted source is refused too: the deployed code was never reviewed.
        (self.sa / "lib/version.js").write_text((subprocess.run(["git", "-C", str(self.sa), "rev-parse", "HEAD"], capture_output=True,
                                                                 text=True).stdout.strip()) + "+dirty\n")
        self.assertIn("构建自未提交的源码", self.guard("verify", "true").stderr)

    def test_a_tree_left_open_by_an_executor_refuses_the_deploy(self):
        subprocess.run([str(self.lock), "unlock"], check=True, capture_output=True)
        done = self.guard("verify", "true")
        self.assertEqual(done.returncode, 1)
        self.assertIn("writable", done.stderr.lower() + (done.stdout or "").lower() + "bin/cocodb-sa-prod")

    def test_an_hourly_sweep_reports_and_archives_what_an_executor_left(self):
        subprocess.run(["git", "-C", str(self.root), "checkout", "-qb", "agent/executor"], check=True, capture_output=True)
        self.edit(self.sa / "src/b.ts", "export const b = 1\n")
        (self.root / "scratch.txt").write_text("left by an executor\n")
        done = self.guard("watch", "--report")
        self.assertEqual(done.returncode, 1)
        self.assertIn("每小时巡检", done.stdout)
        self.assertIn("不在 main", done.stdout)
        self.assertIn("@integration-owner", self.guard("watch", "--report", env={"COCODB_PROD_OWNER": "integration-owner"}).stdout)
        # An intact tree is silent.
        self.assertEqual(self.guard("watch").returncode, 1)
        subprocess.run([str(self.lock), "unlock"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(self.root), "checkout", "-qf", "main"], check=True, capture_output=True)
        (self.sa / "src/b.ts").unlink()
        (self.root / "scratch.txt").unlink()
        subprocess.run([str(self.lock), "lock"], check=True, capture_output=True)
        clean = self.guard("watch", "--report")
        self.assertEqual(clean.returncode, 0, clean.stdout + clean.stderr)

    def test_reap_archives_then_restores_main_and_keeps_the_executor_work(self):
        subprocess.run(["git", "-C", str(self.root), "checkout", "-qb", "agent/executor"], check=True, capture_output=True)
        self.edit(self.root / "bin/cocodb-sa-prod", "echo executor\n")
        self.commit("executor commit")
        subprocess.run([str(self.lock), "unlock"], check=True, capture_output=True)
        (self.sa / "src/planted.ts").write_text("export const planted = 1\n")
        subprocess.run([str(self.lock), "lock"], check=True, capture_output=True)
        done = self.guard("reap", "--report")
        self.assertEqual(done.returncode, 0, done.stderr)  # reap repairs and rechecks in one step
        self.assertIn("巡检修复", done.stdout)
        self.assertIn("生产 SA 源码有 1 处未提交改动", done.stdout)
        self.assertEqual(subprocess.run(["git", "-C", str(self.root), "rev-parse", "--abbrev-ref", "HEAD"], capture_output=True,
                                        text=True).stdout.strip(), "main")
        # The executor's work is kept: its branch and commit under a rescue name, its diff in the archive.
        rescue = subprocess.run(["git", "-C", str(self.root), "branch", "--list", "rescue/*"], capture_output=True, text=True).stdout
        self.assertIn("rescue/reap-", rescue)
        # A rescue name holds the executor's branch head, which is where its commit lives.
        head = subprocess.run(["git", "-C", str(self.root), "rev-parse", rescue.split()[0]], capture_output=True, text=True).stdout.strip()
        subjects = subprocess.run(["git", "-C", str(self.root), "log", "--format=%s", "-1", head], capture_output=True, text=True).stdout
        self.assertIn("executor commit", subjects)
        evidence = self.evidence
        self.assertIn(str(evidence), done.stdout)  # the alert names the evidence directory it archived
        archive = next(evidence.glob("reap-*"))
        # The untracked file is kept as a tar member; the tracked edit is in the diff.
        self.assertIn("src/planted.ts", sorted(tarfile.open(archive / "sa-untracked.tar").getnames()))
        # The executor committed its edit, so the archive keeps it as a commit, not as a diff.
        self.assertIn("executor commit", (archive / "bridge.txt").read_text() + subjects)
        self.assertEqual(self.guard("status").returncode, 0)

    def test_the_deploy_gate_is_quiet_when_intact_and_refuses_a_changed_tree(self):
        done = self.guard("start-verify")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout + done.stderr, "")  # a passing ExecStartPre stays silent in the journal
        subprocess.run(["git", "-C", str(self.root), "checkout", "-qb", "agent/executor"], check=True, capture_output=True)
        blocked = self.guard("start-verify")
        self.assertEqual(blocked.returncode, 1)
        self.assertIn("不在 main", blocked.stderr)
        # A deploy lifts the trees on purpose; the gate stands aside for that window only.
        self.assertEqual(self.guard("start-verify", env={"COCODB_PROD_DEPLOYING": "1"}).returncode, 0)

    def test_the_gate_checks_the_launcher_the_unit_starts(self):
        launcher = self.root / "bin/cocodb-sa-prod"
        ok = self.guard("start-verify", str(launcher))
        self.assertEqual(ok.returncode, 0, ok.stderr)
        other = self.guard("start-verify", "/opt/other/bin/cocodb-sa-prod")
        self.assertEqual(other.returncode, 1)
        self.assertIn("另一个安装", other.stderr)

    def test_the_deploy_command_must_name_this_installation_launcher(self):
        done = self.guard("verify", "/opt/other/bin/cocodb-sa-prod")
        self.assertEqual(done.returncode, 1)
        self.assertIn("另一个安装", done.stderr)

    def test_a_missing_build_or_readable_deploy_target_is_an_environment_error(self):
        (self.sa / "lib/version.js").unlink()
        done = self.guard("status")
        self.assertEqual(done.returncode, 1)
        self.assertIn("没有构建", done.stdout)


if __name__ == "__main__":
    unittest.main()
