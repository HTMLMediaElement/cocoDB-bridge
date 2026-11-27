"""Isolated release deployment: no real service or production path is used."""
import contextlib
from datetime import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from bridge import deploy, journal, quota


def git(path, *args):
    result = subprocess.run(["git", "-C", str(path), *args], check=True,
                            capture_output=True, text=True).stdout.strip()
    if "commit" in args and (path / "sa-pin.json").exists():
        subprocess.run(["git", "-C", str(path), "update-ref", "refs/remotes/origin/main", "HEAD"], check=True)
    return result


class FakeService:
    def __init__(self, fixture):
        self.fixture = fixture
        self.held = False
        self.running = True
        self.calls = []
        self.fail_quiesce = False
        self.fail_new_health = False
        self.fail_health = False
        self.fail_verify = False
        self.mutate_new_state = False
        self.fail_new_restart = False
        self.new_schema = None
        self.fail_old_restart_once = False
        self.open_wal_on_new_restart = False
        self.open_connection = None
        self.stop_receipts = []

    def hold(self):
        self.calls.append("hold")
        self.held = True

    def quiesce(self):
        self.calls.append("quiesce")
        self.running = False
        if self.fail_quiesce:
            raise deploy.DeployError("fake quiesce failed")

    def stop(self):
        self.calls.append("stop")
        self.running = False
        self.stop_receipts.append(json.loads((self.fixture.backup_root / "new/receipt.json").read_text()))
        if self.open_connection is not None:
            self.open_connection.close()
            self.open_connection = None

    def restart(self):
        self.calls.append("restart")
        if self.fail_new_restart and self.fixture.current.resolve().name == "new":
            raise deploy.DeployError("fake restart failed")
        if self.fail_old_restart_once and self.fixture.current.resolve().name == "old":
            self.fail_old_restart_once = False
            raise deploy.DeployError("fake old restart failed")
        if self.new_schema is not None and self.fixture.current.resolve().name == "new":
            with sqlite3.connect(self.fixture.journal) as conn:
                conn.execute(f"PRAGMA user_version={self.new_schema['journal']}")
            with sqlite3.connect(self.fixture.sa_state / "orchestrator.sqlite") as conn:
                conn.execute("UPDATE kv SET value=? WHERE key='schema'", (json.dumps(self.new_schema["sa"]),))
        if self.open_wal_on_new_restart and self.fixture.current.resolve().name == "new":
            self.open_connection = sqlite3.connect(self.fixture.journal)
            self.open_connection.execute("PRAGMA journal_mode=WAL")
            self.open_connection.execute("INSERT INTO owner_epochs VALUES ('wal', 'open', 1)")
            self.open_connection.commit()
        if self.mutate_new_state and self.fixture.current.resolve().name == "new":
            with sqlite3.connect(self.fixture.journal) as conn:
                conn.execute("UPDATE owner_epochs SET owner_epoch=7")
            with sqlite3.connect(self.fixture.sa_state / "orchestrator.sqlite") as conn:
                conn.execute("CREATE TABLE IF NOT EXISTS changed (x INTEGER)")
                conn.execute("INSERT INTO changed VALUES (1)")
            self.fixture.sa_hold.write_text('{"held":false}')
        self.running = True

    def healthy(self):
        self.calls.append("health")
        return self.running and not self.fail_health and not (
            self.fail_new_health and self.fixture.current.resolve().name == "new")

    def verify(self, release_id):
        self.calls.append("verify")
        return not self.fail_verify and self.fixture.current.resolve().name == release_id

    def inspect(self):
        self.calls.append("status")
        return {"fake.service": {"pid": 1, "start_marker": self.fixture.current.resolve().name,
                                 "executable": "/fixture/service", "version": "v1"}}

    def release(self):
        self.calls.append("release")
        self.held = False


class DeployTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.release_root = self.root / "published"
        self.release_root.mkdir()
        (self.release_root / "releases" / "old").mkdir(parents=True)
        deploy._freeze(self.release_root / "releases" / "old")
        self.current = self.release_root / "current"
        self.current.symlink_to("releases/old")
        self.backup_root = self.root / "backups"
        self.journal = self.root / "state/journal.sqlite"
        self.journal.parent.mkdir()
        with contextlib.closing(journal.connect(self.journal, write=True)) as conn, conn:
            conn.execute("INSERT INTO owner_epochs VALUES (?,?,?)", ("task", "item", 2))
        self.sa_state = self.root / "sa-prod/sa-state"
        self.sa_state.mkdir(parents=True)
        with sqlite3.connect(self.sa_state / "orchestrator.sqlite") as conn:
            conn.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            conn.execute("INSERT INTO kv VALUES ('schema', '11')")
            conn.execute("CREATE TABLE settings (value TEXT)")
            conn.execute("INSERT INTO settings VALUES ('old')")
        self.sa_hold = self.sa_state.parent / "sa-hold.json"
        self.sa_hold.write_text('{"held":true}')
        self.bridge = self.root / "bridge-repo"
        self.sa = self.root / "sa-repo"
        self.bridge.mkdir()
        self.sa.mkdir()
        (self.bridge / "bin").mkdir()
        (self.bridge / "bin/bridge").write_text("#!/bin/sh\n")
        (self.bridge / "bin/cocodb-sa-build-manifest").write_text('''#!/usr/bin/env python3
import hashlib
import json
import os
from pathlib import Path
root = Path(__file__).resolve().parents[1]
package = root / "upstream/dsh-superagent-prototype"
sources = [package / name for name in ("package.json", "tsdown.config.ts", "cordis.patch.yml")]
for folder in ("src", "prompts", "skills", "locale"):
    sources.extend(path for path in (package / folder).rglob("*") if path.is_file())
digest = hashlib.sha256()
for source in sorted(sources):
    digest.update(str(source.relative_to(package)).encode() + b"\\0")
    digest.update(hashlib.sha256(source.read_bytes()).digest())
built = sorted((package / "lib").glob("*.js"))
manifest = {"packageVersion": json.loads((package / "package.json").read_text())["version"],
            "sourceSha256": digest.hexdigest(),
            "files": {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in built}}
target = root / "sa-templates/build-manifest.json"
target.parent.mkdir(exist_ok=True)
target.write_text(json.dumps(manifest) + "\\n")
if os.environ.get("COCODB_TEST_MUTATE_SOURCE"):
    (package / "src/index.ts").write_text("changed after manifest\\n")
''')
        template = self.bridge / "sa-templates"
        (template / "dsh-home/profiles/superagent").mkdir(parents=True)
        (template / "AGENTS.md").write_text("Router 准入；简单回复。\n")
        (template / "dsh-home/AGENTS.md").write_text("Router 准入；简单回复。\n")
        (template / "dsh-home/cordis.patch.yml").write_text("provider: reviewed\n")
        (template / "dsh-home/profiles/superagent/package.json").write_text('{"name":"reviewed"}\n')
        (template / "dsh-home/profiles/superagent/cordis.yml").write_text("name: reviewed\n")
        (self.sa / "package.json").write_text('{"name":"sa","version":"1.0.0"}\n')
        (self.sa / "tsdown.config.ts").write_text("export default {};\n")
        (self.sa / "cordis.patch.yml").write_text("[]\n")
        (self.sa / "src").mkdir()
        (self.sa / "src/index.ts").write_text("export {};\n")
        for repo in (self.bridge, self.sa):
            git(repo, "init", "-q")
            git(repo, "add", ".")
            if repo == self.bridge:
                git(repo, "add", "-f", "sa-templates/AGENTS.md", "sa-templates/dsh-home/AGENTS.md")
            git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "fixture")
        git(self.bridge, "remote", "add", "origin", "https://github.com/example/bridge.git")
        git(self.sa, "remote", "add", "origin", "https://github.com/example/sa.git")
        (self.bridge / "sa-pin.json").write_text(json.dumps({
            "repo": "example/sa", "commit": git(self.sa, "rev-parse", "HEAD"),
            "tree": git(self.sa, "rev-parse", "HEAD^{tree}")}))
        git(self.bridge, "add", "sa-pin.json")
        git(self.bridge, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "pin SA")
        self.gh_script = self.root / "fake-gh"
        self.gh_script.write_text('''#!/usr/bin/env python3
import json
import sys
''' + f"head_sha = {git(self.bridge, 'rev-parse', 'HEAD')!r}\n" + '''
endpoint = sys.argv[2]
if endpoint.endswith('/pulls'):
    print(json.dumps([[{'number': 7, 'merged_at': '2026-11-20T00:00:00Z', 'user': {'login': 'author'}, 'head': {'sha': head_sha}}]]))
else:
    print(json.dumps([[{'state': 'APPROVED', 'user': {'login': 'reviewer'}, 'commit_id': head_sha,
                       'submitted_at': '2026-11-19T00:00:00Z'}]]))
''')
        self.gh_script.chmod(0o755)
        patcher = mock.patch.dict(os.environ, {"COCODB_GH": str(self.gh_script)})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.config = self.root / "config-v1"
        self.config.mkdir()
        (self.config / "config.json").write_text('{"version":1}\n')
        self.modules = self.root / "modules"
        self.modules.mkdir()
        (self.modules / "index.js").write_text("export default 1;\n")
        runtime_files = self.root / "runtime-files"
        runtime_files.mkdir()
        runtime = {}
        for name in ("hapi", "runner", "node", "dsh", "wrapper", "unit"):
            asset = runtime_files / name
            asset.write_text(f"reviewed {name}\n")
            runtime[name] = {"path": str(asset), "sha256": deploy._sha(asset), "version": "v1"}
        runtime["model_resolver_version"] = "v1"
        runtime["router_migration_marker"] = "router-v1"
        runtime["env_names"] = ["NONSECRET_SETTING"]
        runtime["nonsecret_env"] = {"NONSECRET_SETTING": "v1"}
        runtime["nonsecret_env_sha256"] = hashlib.sha256(json.dumps(runtime["nonsecret_env"], sort_keys=True).encode()).hexdigest()
        self.manifest = {
            "release_id": "new",
            "runtime": runtime,
            "bridge": {"source": str(self.bridge), "commit": git(self.bridge, "rev-parse", "HEAD"),
                       "tree": git(self.bridge, "rev-parse", "HEAD^{tree}")},
            "sa": {"source": str(self.sa), "commit": git(self.sa, "rev-parse", "HEAD"),
                   "tree": git(self.sa, "rev-parse", "HEAD^{tree}")},
            "config": {"source": str(self.config), "version": "v1", "sha256": deploy.tree_digest(self.config)},
            "sa_template": {"path": "sa-templates", "sha256": deploy.tree_digest(template)},
            "sa_modules": {"source": str(self.modules), "sha256": deploy.tree_digest(self.modules)},
            "schema": {"journal": {"from": journal.SCHEMA_VERSION, "to": journal.SCHEMA_VERSION,
                                   "allowed": [[journal.SCHEMA_VERSION, journal.SCHEMA_VERSION]]},
                       "sa": {"from": 11, "to": 11, "allowed": [[11, 11]]}},
        }
        self.service = FakeService(self)
        self.fake_install = [sys.executable, "-c", "pass"]
        self.fake_build = [sys.executable, "-c", "from pathlib import Path; Path('lib').mkdir(exist_ok=True); Path('lib/index.js').write_text('export {};\\n')"]

    def deployer(self, **kwargs):
        return deploy.Deployer(self.manifest, release_root=self.release_root,
                               current=self.current, journal_path=self.journal,
                               sa_state=self.sa_state, backup_root=self.backup_root,
                               service=self.service, sa_install_command=self.fake_install,
                               sa_build_command=self.fake_build, **kwargs)

    def test_reviewed_bridge_admission_rejections(self):
        self.assertEqual(self.deployer().plan("old")["bridge_review"]["pr"], 7)
        original = git(self.bridge, "rev-parse", "refs/remotes/origin/main")
        git(self.bridge, "update-ref", "refs/remotes/origin/main", "HEAD^")
        with self.assertRaisesRegex(deploy.DeployError, "not an ancestor"):
            self.deployer().plan("old")
        git(self.bridge, "update-ref", "refs/remotes/origin/main", original)
        cases = (
            ([], "no associated PR"),
            ([{"number": 7, "merged_at": None, "user": {"login": "author"}}], "no merged PR"),
        )
        for pulls, reason in cases:
            with self.subTest(reason=reason), mock.patch.object(deploy, "_gh_json", return_value=pulls):
                with self.assertRaisesRegex(deploy.DeployError, reason):
                    self.deployer().plan("old")
        merged = [{"number": 7, "merged_at": "now", "user": {"login": "author"},
                   "head": {"sha": self.manifest["bridge"]["commit"]}}]
        for reviews, reason in (([], "fewer than 1"),
                                ([{"state": "APPROVED", "user": {"login": "author"}}], "fewer than 1")):
            with self.subTest(reviews=reviews):
                with mock.patch.object(deploy, "_gh_json", side_effect=[merged, reviews]):
                    with self.assertRaisesRegex(deploy.DeployError, reason):
                        self.deployer().apply("old")
                self.assertEqual(self.service.calls, [])

    def test_review_latest_state_and_head_commit(self):
        head = self.manifest["bridge"]["commit"]
        merged = [{"number": 7, "merged_at": "now", "user": {"login": "author"}, "head": {"sha": head}}]

        def review(login, state, when, commit=head):
            return {"state": state, "user": {"login": login}, "submitted_at": when, "commit_id": commit}

        approved = review("reviewer", "APPROVED", "2026-01-01T00:00:00Z")
        cases = (
            ([approved, review("reviewer", "CHANGES_REQUESTED", "2026-01-02T00:00:00Z")], "CHANGES_REQUESTED"),
            ([approved, review("reviewer", "DISMISSED", "2026-01-02T00:00:00Z")], "fewer than 1"),
            ([review("reviewer", "APPROVED", "2026-01-01T00:00:00Z", "0" * 40)], "fewer than 1"),
            ([approved, review("second", "CHANGES_REQUESTED", "2026-01-02T00:00:00Z")], "CHANGES_REQUESTED"),
        )
        for reviews, reason in cases:
            with self.subTest(reason=reason, reviews=reviews):
                with mock.patch.object(deploy, "_gh_json", side_effect=[merged, reviews]):
                    with self.assertRaisesRegex(deploy.DeployError, reason):
                        self.deployer().plan("old")
        # COMMENTED is ignored, and submitted_at rather than API order selects the latest effective state.
        reviews = [review("reviewer", "DISMISSED", "2026-01-01T00:00:00Z"),
                   review("reviewer", "APPROVED", "2026-01-02T00:00:00Z"),
                   review("reviewer", "COMMENTED", "2026-01-03T00:00:00Z")]
        with mock.patch.object(deploy, "_gh_json", side_effect=[merged, reviews]):
            self.assertEqual(self.deployer().plan("old")["bridge_review"]["approvals"], 1)
        another = {**merged[0], "number": 8}
        with mock.patch.object(deploy, "_gh_json", side_effect=[merged + [another], [approved],
                                                               [review("second", "CHANGES_REQUESTED", "2026-01-03T00:00:00Z")]]):
            self.assertEqual(self.deployer().plan("old")["bridge_review"]["pr"], 7)
        # A squash/rebase commit on main differs from the PR's pre-merge head.
        pre_merge_head = "f" * 40
        squashed = [{**merged[0], "head": {"sha": pre_merge_head}}]
        with mock.patch.object(deploy, "_gh_json", side_effect=[squashed, [review(
                "reviewer", "APPROVED", "2026-01-02T00:00:00Z", pre_merge_head)]]):
            self.assertEqual(self.deployer().plan("old")["bridge_review"]["approvals"], 1)
        with mock.patch.object(deploy, "_gh_json", side_effect=[squashed, [approved]]):
            with self.assertRaisesRegex(deploy.DeployError, "fewer than 1"):
                self.deployer().plan("old")

    def test_review_decisions_and_multiple_prs_are_order_independent(self):
        head = self.manifest["bridge"]["commit"]
        stale = "0" * 40

        def pr(number, author="author"):
            return {"number": number, "merged_at": "now", "user": {"login": author},
                    "head": {"sha": head}}

        def review(state, when=None, commit=head, login="reviewer"):
            return {"state": state, "submitted_at": when, "commit_id": commit,
                    "user": {"login": login}}

        approved = review("APPROVED", "2026-01-03T00:00:00Z")
        old_cr = review("CHANGES_REQUESTED", "2026-01-02T00:00:00Z", stale)
        late_old_cr = review("CHANGES_REQUESTED", "2026-01-04T00:00:00Z", stale)
        late_old_approval = review("APPROVED", "2026-01-05T00:00:00Z", stale)
        current_cr = review("CHANGES_REQUESTED", "2026-01-04T00:00:00Z")
        cases = (
            # The latest decisive position supersedes the old-head objection.
            ("old CR then head approval", [pr(7)], {7: [approved, old_cr]}, 7, None),
            ("old CR then head approval reversed", [pr(7)], {7: [old_cr, approved]}, 7, None),
            ("latest CR on old head", [pr(7)], {7: [approved, late_old_cr]}, None, "CHANGES_REQUESTED"),
            ("latest approval on old head", [pr(7)],
             {7: [approved, old_cr, late_old_approval]}, None, "fewer than 1"),
            ("CR PR then clean PR", [pr(7), pr(8)], {7: [current_cr], 8: [approved]}, 8, None),
            ("clean PR then CR PR", [pr(8), pr(7)], {7: [current_cr], 8: [approved]}, 8, None),
            ("two clean PRs forward", [pr(7), pr(8)], {7: [approved], 8: [approved]}, 7, None),
            ("two clean PRs reversed", [pr(8), pr(7)], {7: [approved], 8: [approved]}, 7, None),
            ("malformed review on other PR", [pr(7), pr(8)],
             {7: [review("CHANGES_REQUESTED")], 8: [approved]}, 8, None),
            ("missing time on comment ignored", [pr(7)],
             {7: [approved, review("COMMENTED")]}, 7, None),
            ("missing time on author ignored", [pr(7)],
             {7: [approved, review("CHANGES_REQUESTED", login="author")]}, 7, None),
            ("missing time on relevant decision", [pr(7)],
             {7: [approved, review("CHANGES_REQUESTED")]}, None, "submitted_at"),
            ("missing author", [pr(7, "")], {}, None, "author login"),
            ("missing approval commit", [pr(7)],
             {7: [review("APPROVED", "2026-01-03T00:00:00Z", None)]}, None, "commit_id"),
        )
        for label, pulls, reviews_by_pr, expected_pr, reason in cases:
            def gh_json(endpoint, runner=None):
                if endpoint.endswith("/pulls"):
                    return pulls
                return reviews_by_pr[int(endpoint.split("/")[-2])]

            with self.subTest(label=label), mock.patch.object(deploy, "_gh_json", side_effect=gh_json):
                if reason:
                    with self.assertRaisesRegex(deploy.DeployError, reason):
                        self.deployer().plan("old")
                else:
                    self.assertEqual(self.deployer().plan("old")["bridge_review"]["pr"], expected_pr)

    def test_gh_json_paginates_prs_and_reviews(self):
        calls = []
        head = self.manifest["bridge"]["commit"]

        def runner(command, **kwargs):
            calls.append(command)
            if command[2].endswith("/pulls"):
                rows = [[{"number": 7, "merged_at": "now", "user": {"login": "author"},
                          "head": {"sha": head}}]]
            else:
                rows = [[{"state": "COMMENTED", "user": {"login": f"observer-{n}"}}
                         for n in range(30)],
                        [{"state": "APPROVED", "user": {"login": "reviewer"},
                          "submitted_at": "2026-01-02T00:00:00Z", "commit_id": head}]]
            return subprocess.CompletedProcess(command, 0, stdout=json.dumps(rows), stderr="")

        self.assertEqual(self.deployer(gh_runner=runner).plan("old")["bridge_review"]["approvals"], 1)
        self.assertEqual(len(calls), 2)
        for command in calls:
            self.assertEqual(command[0], os.environ["COCODB_GH"])
            self.assertEqual(command[-2:], ["--paginate", "--slurp"])

    def test_sa_pin_mismatch_rejected(self):
        (self.sa / "src/index.ts").write_text("export const next = 1;\n")
        git(self.sa, "add", "src/index.ts")
        git(self.sa, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "new SA")
        self.manifest["sa"]["commit"] = git(self.sa, "rev-parse", "HEAD")
        self.manifest["sa"]["tree"] = git(self.sa, "rev-parse", "HEAD^{tree}")
        with self.assertRaisesRegex(deploy.DeployError, "differs from bridge sa-pin"):
            self.deployer().plan("old")

    def test_release_copy_uses_pinned_git_bytes(self):
        original = (self.bridge / "bin/bridge").read_bytes()
        (self.bridge / "bin/bridge").write_text("unreviewed worktree edit\n")
        destination = self.root / "snapshot"
        deploy._tracked_copy(self.bridge, destination, self.manifest["bridge"]["commit"])
        self.assertEqual((destination / "bin/bridge").read_bytes(), original)

    def test_test_only_unmerged_override_is_gated_and_recorded(self):
        git(self.bridge, "update-ref", "refs/remotes/origin/main", "HEAD^")
        with self.assertRaisesRegex(deploy.DeployError, "requires COCODB_TEST_FIXTURE"):
            self.deployer(allow_unmerged_for_test=True)
        with mock.patch.dict(os.environ, {"COCODB_TEST_FIXTURE": "1"}):
            plan = self.deployer(allow_unmerged_for_test=True).plan("old")
            self.assertTrue(plan["bridge_review"]["allow_unmerged_for_test"])
            receipt = self.deployer(allow_unmerged_for_test=True).apply("old")
            self.assertTrue(receipt["bridge_review"]["allow_unmerged_for_test"])

    def test_plan_requires_every_reviewed_sa_template_file(self):
        self.assertEqual(self.deployer().plan("old")["new_release"], "new")
        template = self.bridge / "sa-templates"
        required = (
            "AGENTS.md", "dsh-home/AGENTS.md", "dsh-home/cordis.patch.yml",
            "dsh-home/profiles/superagent/package.json",
            "dsh-home/profiles/superagent/cordis.yml",
        )

        def refresh_manifest():
            self.manifest["bridge"]["commit"] = git(self.bridge, "rev-parse", "HEAD")
            self.manifest["bridge"]["tree"] = git(self.bridge, "rev-parse", "HEAD^{tree}")
            self.manifest["sa_template"]["sha256"] = deploy.tree_digest(template)

        for name in required:
            with self.subTest(missing=name):
                path = template / name
                contents = path.read_bytes()
                git(self.bridge, "rm", f"sa-templates/{name}")
                git(self.bridge, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                    "commit", "-qm", "remove template file")
                refresh_manifest()
                with self.assertRaisesRegex(deploy.DeployError, "incomplete reviewed SA template"):
                    self.deployer().plan("old")
                path.write_bytes(contents)
                git(self.bridge, "add", "-f", f"sa-templates/{name}")
                git(self.bridge, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                    "commit", "-qm", "restore template file")
                refresh_manifest()
                self.assertEqual(self.deployer().plan("old")["new_release"], "new")

    def test_success_switches_to_immutable_release(self):
        receipt = self.deployer().apply("old")
        self.assertEqual(receipt["phase"], "committed")
        self.assertTrue(receipt["backup_complete"])
        self.assertEqual(self.current.resolve().name, "new")
        self.assertFalse(self.service.held)
        self.assertIn("release", self.service.calls)
        self.assertEqual(receipt["service_identity"]["fake.service"]["start_marker"], "new")
        deploy._verify_frozen(self.release_root / "releases/new")
        self.assertTrue((self.release_root / "releases/new/sa-prod/dsh-home/profiles/superagent/node_modules/index.js").is_file())
        release = self.release_root / "releases/new"
        metadata = json.loads((release / "release.json").read_text())
        self.assertEqual(metadata["sa_build_manifest_sha256"],
                         deploy._sha(release / "bridge/sa-templates/build-manifest.json"))
        self.assertEqual(deploy._verify_sa_build_manifest(release / "bridge"),
                         metadata["sa_build_manifest_sha256"])
        with sqlite3.connect(self.backup_root / "new/journal.sqlite") as conn:
            self.assertEqual(conn.execute("PRAGMA quick_check").fetchone()[0], "ok")

    def test_health_failure_restores_release_state_and_keeps_dispatch_held(self):
        self.service.fail_new_health = True
        self.service.mutate_new_state = True
        with self.assertRaisesRegex(deploy.DeployError, "health check failed"):
            self.deployer().apply("old")
        self.assertEqual(self.current.resolve().name, "old")
        self.assertTrue(self.service.held)
        with sqlite3.connect(self.sa_state / "orchestrator.sqlite") as conn:
            self.assertEqual(conn.execute("SELECT value FROM settings").fetchone()[0], "old")
            self.assertFalse(conn.execute("SELECT 1 FROM sqlite_master WHERE name='changed'").fetchone())
        receipt = json.loads((self.backup_root / "new/receipt.json").read_text())
        self.assertEqual(receipt["phase"], "rolled_back")
        self.assertTrue(receipt["manual_confirmation_required"])
        self.assertIn("delivery", receipt["unknown_external"])
        self.assertEqual(self.sa_hold.read_text(), '{"held":true}')
        self.assertEqual(receipt["backup_sa_hold_sha256"], deploy._sha(self.backup_root / "new/sa-hold.json"))
        self.assertNotIn("release", self.service.calls)

    def test_explicit_rollback_after_commit_keeps_gate_held(self):
        manager = self.deployer()
        manager.apply("old")
        receipt = manager.rollback()
        self.assertEqual(receipt["phase"], "rolled_back")
        self.assertEqual(self.current.resolve().name, "old")
        self.assertTrue(self.service.held)
        self.assertTrue(receipt["manual_confirmation_required"])
        self.assertTrue(receipt["dispatch_held"])

    def test_explicit_rollback_failure_is_resumable_with_durable_gate(self):
        manager = self.deployer()
        manager.apply("old")
        self.service.fail_old_restart_once = True
        with self.assertRaisesRegex(deploy.DeployError, "service_down: .*fake old restart failed"):
            manager.rollback()
        pending = json.loads(manager.receipt_path.read_text())
        self.assertEqual(pending["phase"], "rollback_pending")
        self.assertEqual(pending["rollback_stage"], "restart")
        self.assertTrue(pending["service_down"])
        self.assertTrue(pending["dispatch_held"])
        self.assertTrue(pending["manual_confirmation_required"])
        self.assertEqual(self.current.resolve().name, "old")
        restored = manager.rollback()
        self.assertEqual(restored["phase"], "rolled_back")
        self.assertFalse(restored.get("service_down"))
        self.assertTrue(self.service.held)

    def test_rollback_stops_wal_owner_before_restoring(self):
        self.service.open_wal_on_new_restart = True
        self.service.fail_new_health = True
        with self.assertRaisesRegex(deploy.DeployError, "health check failed"):
            self.deployer().apply("old")
        self.assertIn("stop", self.service.calls)
        self.assertIsNone(self.service.open_connection)
        self.assertEqual(self.current.resolve().name, "old")
        self.assertEqual(self.service.stop_receipts[0]["rollback_stage"], "stop")
        self.assertTrue(self.service.stop_receipts[0]["dispatch_held"])
        self.assertTrue(self.service.stop_receipts[0]["manual_confirmation_required"])
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("PRAGMA quick_check").fetchone()[0], "ok")
            self.assertGreater(conn.execute("SELECT owner_epoch FROM owner_epochs WHERE task_ref='wal'").fetchone()[0], 1)

    def test_missing_manifest_schema_uses_release_schema_for_preflight(self):
        del self.manifest["schema"]
        with sqlite3.connect(self.journal) as conn:
            conn.execute("PRAGMA user_version=20")
        with self.assertRaisesRegex(deploy.DeployError, "journal forward migration checker is required"):
            self.deployer().plan("old")

        manager = self.deployer(migration_check=mock.Mock())
        schema_file = Path(__file__).resolve().parents[1] / "deploy/release-schema.json"
        self.assertEqual(manager.manifest["schema"], json.loads(schema_file.read_text(encoding="utf-8"))["schema"])
        self.assertEqual(manager.plan("old")["schema"], {"journal": 20, "sa": 11})
        with sqlite3.connect(self.journal) as conn:
            conn.execute("PRAGMA user_version=19")
        with self.assertRaisesRegex(deploy.DeployError, r"incompatible journal schema edge: \[19, 21\]"):
            manager.plan("old")

    def test_forward_schema_requires_and_uses_isolated_preview(self):
        with sqlite3.connect(self.journal) as conn:
            conn.execute("PRAGMA user_version=8")
        self.manifest["schema"]["journal"] = {"from": 8, "to": journal.SCHEMA_VERSION,
                                               "allowed": [[8, journal.SCHEMA_VERSION]]}
        self.manifest["schema"]["sa"] = {"from": 11, "to": 12, "allowed": [[11, 12]]}
        with self.assertRaisesRegex(deploy.DeployError, "forward migration checker is required"):
            self.deployer().apply("old")
        self.assertFalse(self.backup_root.exists())
        calls = []
        def check(kind, database, target, source):
            calls.append(kind)
            with sqlite3.connect(database) as conn:
                if kind == "journal":
                    conn.execute(f"PRAGMA user_version={target}")
                else:
                    conn.execute("UPDATE kv SET value=? WHERE key='schema'", (json.dumps(target),))
        self.service.new_schema = {"journal": journal.SCHEMA_VERSION, "sa": 12}
        manager = deploy.Deployer(self.manifest, release_root=self.release_root,
                                  current=self.current, journal_path=self.journal,
                                  sa_state=self.sa_state, backup_root=self.backup_root,
                                  service=self.service, migration_check=check,
                                  sa_install_command=self.fake_install, sa_build_command=self.fake_build)
        self.assertEqual(manager.apply("old")["phase"], "committed")
        self.assertEqual(calls, ["journal", "sa"])
        with sqlite3.connect(self.backup_root / "new/journal.sqlite") as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 8)

    def test_schema17_terminal_lifecycle_deploy_preview_and_backup(self):
        with sqlite3.connect(self.journal) as conn:
            conn.execute('DROP TABLE task_lifecycle')
            conn.execute('PRAGMA user_version=17')
        self.manifest['schema']['journal'] = {'from': 17, 'to': journal.SCHEMA_VERSION,
                                            'allowed': [[17, journal.SCHEMA_VERSION]]}
        checked = []
        def check(kind, database, target, source):
            if kind == 'journal':
                with sqlite3.connect(database) as conn:
                    self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM task_lifecycle').fetchone()[0], 0)
                    self.assertEqual(conn.execute('SELECT owner_epoch FROM owner_epochs').fetchone()[0], 2)
                checked.append(kind)
        restart = self.service.restart
        def migrated_restart():
            if self.current.resolve().name == 'new':
                with journal.connect(self.journal, write=True):
                    pass
            restart()
        manager = deploy.Deployer(self.manifest, release_root=self.release_root,
                                  current=self.current, journal_path=self.journal,
                                  sa_state=self.sa_state, backup_root=self.backup_root,
                                  service=self.service, migration_check=check,
                                  sa_install_command=self.fake_install, sa_build_command=self.fake_build)
        with mock.patch.object(self.service, 'restart', side_effect=migrated_restart):
            self.assertEqual(manager.apply('old')['phase'], 'committed')
        self.assertEqual(checked, ['journal'])
        with sqlite3.connect(self.backup_root / 'new/journal.sqlite') as conn:
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], 17)
            self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE name='task_lifecycle'").fetchone())

    def test_old_journal_to_nine_plan_is_forward_migration(self):
        with sqlite3.connect(self.journal) as conn:
            for table in ("owner_slots", "owner_instances", "owner_assignments",
                          "owner_inputs", "owner_events", "owner_modes",
                          "owner_admission_intents", "owner_control_events",
                          "owner_quota_queue", "owner_quota_modes", "owner_tool_turns"):
                conn.execute(f"DROP TABLE IF EXISTS {table}")
            conn.execute("PRAGMA user_version=0")
        self.manifest["schema"]["journal"] = {"from": 0, "to": journal.SCHEMA_VERSION,
                                               "allowed": [[0, journal.SCHEMA_VERSION]]}
        with self.assertRaisesRegex(deploy.DeployError, "forward migration checker is required"):
            self.deployer().plan("old")
        manager = deploy.Deployer(self.manifest, release_root=self.release_root,
                                  current=self.current, journal_path=self.journal,
                                  sa_state=self.sa_state, backup_root=self.backup_root,
                                  service=self.service, migration_check=lambda *_: None)
        self.assertEqual(manager.plan("old")["schema"], {"journal": 0, "sa": 11})
        self.assertFalse(self.backup_root.exists())
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 0)

    def test_v0_v9_v12_v13_v14_v15_v16_to_v17_preserves_quota_and_worktree_rows(self):
        for version in (0, 9, 12, 13, 14, 15, 16):
            with self.subTest(version=version), tempfile.TemporaryDirectory() as directory:
                database = Path(directory) / 'migration.sqlite'
                with journal.connect(database, write=True) as conn:
                    conn.execute("INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,task_ref,work_item_id,actor_kind,owner_epoch,status,created_at,updated_at) VALUES ('lease','repo','/repo','/work','feature','org/repo#1','owner','owner',1,'active',1,1)")
                    conn.execute("INSERT INTO claude_usage_ledger VALUES ('claude','message','org/repo#1','managed_owner','claude',1,2,3,4,16.3,1)")
                    conn.execute("INSERT INTO claude_quota_signals VALUES ('operator',75,100,0,1,'five_hour')")
                    conn.execute("INSERT INTO claude_quota_sampling VALUES (1,2,1,'missing')")
                    conn.execute("INSERT INTO claude_session_activity VALUES ('claude',1,1)")
                    conn.execute("DROP TABLE owner_quota_queue")
                    conn.execute("CREATE TABLE owner_quota_queue (task_ref TEXT PRIMARY KEY, start_json TEXT NOT NULL, reason TEXT NOT NULL, queued_at REAL NOT NULL, draining_at REAL)")
                    conn.execute("INSERT INTO owner_quota_queue VALUES ('org/repo#1','{}','pool_threshold',1,NULL)")
                    conn.execute("DROP TABLE owner_quota_modes")
                    conn.execute("CREATE TABLE owner_quota_modes (task_ref TEXT PRIMARY KEY, dispatch_only INTEGER NOT NULL DEFAULT 0)")
                    conn.execute("INSERT INTO owner_quota_modes VALUES ('org/repo#1',1)")
                    conn.execute("DROP TABLE agy_usage_ledger")
                    conn.execute("CREATE TABLE agy_usage_ledger (session_id TEXT NOT NULL,msg_uuid TEXT PRIMARY KEY,task_ref TEXT,model TEXT NOT NULL,input_tokens INTEGER NOT NULL,output_tokens INTEGER NOT NULL,thinking_tokens INTEGER NOT NULL,cache_read_tokens INTEGER NOT NULL,total_tokens INTEGER NOT NULL,observed_at REAL NOT NULL)")
                    conn.execute("INSERT INTO agy_usage_ledger VALUES ('agy','message','org/repo#1','gemini-neon',1,2,3,4,10,1)")
                    for table in ('agy_quota_signals', 'agy_quota_sampling', 'agy_session_activity'):
                        conn.execute(f'DROP TABLE {table}')
                    tables = ('worktree_leases','agy_usage_ledger','claude_usage_ledger','claude_quota_signals',
                              'claude_quota_sampling','claude_session_activity','owner_quota_queue','owner_quota_modes')
                    before = {table: ([r[1] for r in conn.execute(f'PRAGMA table_info({table})')],
                                      [tuple(r) for r in conn.execute(f'SELECT * FROM {table}')]) for table in tables}
                    conn.execute('DROP TABLE circuit_breakers')
                    conn.execute('DROP TABLE quota_calibration_samples')
                    conn.execute(f'PRAGMA user_version={version}')
                for _ in range(2):
                    with journal.connect(database, write=True) as conn:
                        self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
                        for table, (columns, rows) in before.items():
                            self.assertEqual([tuple(r) for r in conn.execute(f"SELECT {','.join(columns)} FROM {table}")], rows, table)
                        self.assertEqual(conn.execute('SELECT pool FROM owner_quota_queue').fetchone()[0], 'claude')
                        self.assertEqual(conn.execute('SELECT pool FROM owner_quota_modes').fetchone()[0], 'claude')
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_calibration_samples').fetchone()[0], 0)
                        self.assertEqual(conn.execute('PRAGMA quick_check').fetchone()[0], 'ok')

    def test_journal_downgrade_is_rejected(self):
        self.manifest["schema"]["journal"] = {"from": journal.SCHEMA_VERSION, "to": 8,
                                               "allowed": [[journal.SCHEMA_VERSION, 8]]}
        with self.assertRaisesRegex(deploy.DeployError, "incompatible journal schema edge"):
            self.deployer().plan("old")

    def test_real_sa_marker_and_unversioned_owner_journal_rejected(self):
        self.assertEqual(self.deployer().plan("old")["schema"], {"journal": journal.SCHEMA_VERSION, "sa": 11})
        self.manifest["schema"]["sa"] = {"from": 0, "to": 0, "allowed": [[0, 0]]}
        with self.assertRaisesRegex(deploy.DeployError, "incompatible sa schema"):
            self.deployer().plan("old")
        self.manifest["schema"]["sa"] = {"from": 11, "to": 11, "allowed": [[11, 11]]}
        with sqlite3.connect(self.journal) as conn:
            conn.execute("PRAGMA user_version=0")
        with self.assertRaisesRegex(deploy.DeployError, "unversioned owner journal schema"):
            self.deployer().plan("old")
        with sqlite3.connect(self.journal) as conn:
            conn.execute("ALTER TABLE meta ADD COLUMN schema_version INTEGER")
            conn.execute("INSERT INTO meta (journal_id, created_at, schema_version) VALUES ('marker', 'now', 2)")
            conn.execute("PRAGMA user_version=2")
        self.assertEqual(deploy._sqlite_version(self.journal, kind="journal"), 2)
        with sqlite3.connect(self.journal) as conn:
            conn.execute("PRAGMA user_version=1")
        with self.assertRaisesRegex(deploy.DeployError, "journal schema marker mismatch"):
            self.deployer().plan("old")

    def test_incompatible_schema_rejected_before_side_effect(self):
        with sqlite3.connect(self.journal) as conn:
            conn.execute("PRAGMA user_version=8")
        self.manifest["schema"]["journal"]["from"] = 3
        self.manifest["schema"]["journal"]["allowed"] = [[3, journal.SCHEMA_VERSION]]
        with self.assertRaisesRegex(deploy.DeployError, "incompatible journal schema"):
            self.deployer().apply("old")
        self.assertFalse(self.backup_root.exists())
        self.assertEqual(self.service.calls, [])

    def test_runtime_digest_mismatch_rejected(self):
        self.manifest["runtime"]["hapi"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(deploy.DeployError, "hapi runtime digest mismatch"):
            self.deployer().apply("old")
        self.assertEqual(self.service.calls, [])

    def test_dirty_worktree_rejected(self):
        (self.bridge / "bin/bridge").write_text("changed\n")
        with self.assertRaisesRegex(deploy.DeployError, "dirty worktree"):
            self.deployer().apply("old")
        self.assertEqual(self.service.calls, [])

    def test_source_change_after_manifest_generation_is_rejected(self):
        with mock.patch.dict(os.environ, {"COCODB_TEST_MUTATE_SOURCE": "1"}):
            with self.assertRaisesRegex(deploy.DeployError, "SA build manifest does not match"):
                self.deployer().apply("old")
        self.assertEqual(self.current.resolve().name, "old")
        self.assertFalse((self.release_root / "releases/new").exists())
        self.assertEqual(json.loads((self.backup_root / "new/receipt.json").read_text())["phase"], "rolled_back")

    def test_missing_manifest_script_fails_before_side_effects(self):
        git(self.bridge, "rm", "bin/cocodb-sa-build-manifest")
        git(self.bridge, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "without generator")
        self.manifest["bridge"]["commit"] = git(self.bridge, "rev-parse", "HEAD")
        self.manifest["bridge"]["tree"] = git(self.bridge, "rev-parse", "HEAD^{tree}")
        with self.assertRaisesRegex(deploy.DeployError, "SA build manifest script missing"):
            self.deployer().apply("old")
        self.assertFalse(self.backup_root.exists())
        self.assertEqual(self.service.calls, [])

    def test_rollback_never_lowers_epoch_or_releases_dispatch(self):
        self.service.fail_new_health = True
        self.service.mutate_new_state = True
        with self.assertRaises(deploy.DeployError):
            self.deployer().apply("old")
        with sqlite3.connect(self.journal) as conn:
            epoch = conn.execute("SELECT owner_epoch FROM owner_epochs WHERE task_ref='task' AND work_item_id='item'").fetchone()[0]
        self.assertGreater(epoch, 7)
        self.assertTrue(self.service.held)

    def test_backup_failure_keeps_original_state_and_pointer(self):
        with mock.patch.object(deploy, "_copy_state", side_effect=deploy.DeployError("fake snapshot failed")):
            with self.assertRaisesRegex(deploy.DeployError, "fake snapshot failed"):
                self.deployer().apply("old")
        self.assertEqual(self.current.resolve().name, "old")
        self.assertTrue(self.service.held)
        self.assertTrue(self.service.running)
        self.assertFalse((self.release_root / "releases/new").exists())
        self.assertTrue((self.backup_root / "new/journal.sqlite").is_file())
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT owner_epoch FROM owner_epochs").fetchone()[0], 2)
        receipt = json.loads((self.backup_root / "new/receipt.json").read_text())
        self.assertEqual(receipt["phase"], "rolled_back")
        self.assertFalse(receipt["backup_complete"])
        self.assertEqual(receipt["rollback_service_identity"]["fake.service"]["start_marker"], "old")
        self.assertTrue(receipt["manual_confirmation_required"])
        self.assertTrue(receipt["dispatch_held"])
        self.assertFalse(receipt.get("service_down"))
        self.assertEqual(self.service.calls, ["hold", "quiesce", "hold", "quiesce", "restart", "health", "verify", "status"])

    def pending_incomplete_backup(self):
        manager = self.deployer()
        with mock.patch.object(self.service, "fail_quiesce", True):
            with self.assertRaisesRegex(deploy.DeployError, "fake quiesce failed"):
                manager.apply("old")
        pending = json.loads(manager.receipt_path.read_text())
        self.assertEqual(pending["phase"], "rollback_pending")
        self.assertEqual(pending["old_release"], "old")
        self.assertFalse(pending["backup_complete"])
        self.assertEqual(pending["rollback_stage"], "quiesce")
        self.assertIn("fake quiesce failed", pending["error"])
        self.assertIn("fake quiesce failed", pending["rollback_error"])
        self.assertTrue(pending["manual_confirmation_required"])
        self.assertTrue(pending["dispatch_held"])
        self.assertEqual(pending["unknown_external"], ["delivery", "job", "pr", "hapi_session"])
        self.assertTrue(self.service.held)
        self.assertEqual(self.service.calls, ["hold", "quiesce", "hold", "quiesce"])
        self.assertEqual({path.name for path in manager.backup.iterdir()}, {"receipt.json"})
        self.assertFalse(manager.release.exists())
        self.service.calls.clear()
        return manager

    def assert_incomplete_backup_resume_rejected(self, manager, error, expected="old"):
        self.service.calls.clear()
        before_receipt = manager.receipt_path.read_bytes()
        current = self.current.readlink() if self.current.is_symlink() else None
        releases = set((self.release_root / "releases").iterdir())
        paths = (self.journal, self.sa_state / "orchestrator.sqlite", self.sa_hold)
        before = [deploy._sha(path) for path in paths]
        with self.assertRaisesRegex(deploy.DeployError, error):
            self.deployer().apply(expected)
        self.assertEqual(manager.receipt_path.read_bytes(), before_receipt)
        self.assertEqual(self.service.calls, [])
        self.assertEqual(self.current.readlink() if self.current.is_symlink() else None, current)
        self.assertEqual(set((self.release_root / "releases").iterdir()), releases)
        self.assertEqual({path.name for path in manager.backup.iterdir()}, {"receipt.json"})
        self.assertEqual([deploy._sha(path) for path in paths], before)

    def test_incomplete_backup_resume_rejects_unexpected_current(self):
        manager = self.pending_incomplete_backup()
        for release_id in ("other", "new", None):
            with self.subTest(current=release_id):
                self.current.unlink()
                if release_id is not None:
                    (self.release_root / "releases" / release_id).mkdir()
                    self.current.symlink_to(Path("releases") / release_id)
                self.assert_incomplete_backup_resume_rejected(manager, "incomplete backup")
        self.current.symlink_to("releases/old")
        self.assert_incomplete_backup_resume_rejected(manager, "release id already exists")
        manager.release.rmdir()
        self.assert_incomplete_backup_resume_rejected(manager, "current release mismatch", expected="other")
        with mock.patch.dict(self.manifest["config"], version="different"):
            self.assert_incomplete_backup_resume_rejected(manager, "different manifest")
        Path(self.manifest["runtime"]["hapi"]["path"]).write_text("changed fixture")
        self.assert_incomplete_backup_resume_rejected(manager, "hapi runtime digest mismatch")

    def test_incomplete_backup_resume_requires_old_release(self):
        manager = self.pending_incomplete_backup()
        pending = json.loads(manager.receipt_path.read_text())
        del pending["old_release"]
        deploy._atomic_json(manager.receipt_path, pending)
        self.assert_incomplete_backup_resume_rejected(manager, "incomplete backup")

    def test_incomplete_backup_rollback_restarts_old_release_without_restoring_state(self):
        paths = (self.journal, self.sa_state / "orchestrator.sqlite", self.sa_hold)

        def live_state():
            return {path: (path.stat().st_ino, path.stat().st_mtime_ns, deploy._sha(path)) for path in paths}

        before = live_state()
        current = (self.current.lstat().st_ino, self.current.readlink())
        manager = self.pending_incomplete_backup()
        pending = json.loads(manager.receipt_path.read_text())
        self.assertEqual(live_state(), before)

        receipt = manager.rollback()
        self.assertEqual(self.service.calls, ["hold", "quiesce", "restart", "health", "verify", "status"])
        self.assertTrue(self.service.running)
        self.assertTrue(self.service.held)
        self.assertEqual(receipt["phase"], "rolled_back")
        self.assertFalse(receipt["backup_complete"])
        self.assertTrue(receipt["manual_confirmation_required"])
        self.assertTrue(receipt["dispatch_held"])
        self.assertEqual(receipt["unknown_external"], pending["unknown_external"])
        self.assertEqual(receipt["error"], pending["error"])
        self.assertNotIn("rollback_error", receipt)
        self.assertNotIn("rollback_stage", receipt)
        self.assertFalse(receipt.get("service_down"))
        self.assertEqual(receipt["rollback_service_identity"]["fake.service"]["start_marker"], "old")
        self.assertEqual(json.loads(manager.receipt_path.read_text()), receipt)
        self.assertEqual((self.current.lstat().st_ino, self.current.readlink()), current)
        self.assertFalse(manager.release.exists())
        self.assertEqual({path.name for path in manager.backup.iterdir()}, {"receipt.json"})
        self.assertEqual(live_state(), before)
        with contextlib.closing(sqlite3.connect(self.journal)) as conn:
            self.assertEqual(conn.execute("SELECT owner_epoch FROM owner_epochs").fetchone()[0], 2)

        calls = list(self.service.calls)
        self.assertEqual(manager.rollback(), receipt)
        self.assertEqual(self.service.calls, calls)

    def assert_incomplete_backup_rollback_fails(self, error, calls):
        manager = self.deployer()
        manifest = self.root / "reviewed.json"
        manifest.write_text(json.dumps(self.manifest))
        argv = ["apply", "--manifest", str(manifest), "--expect-current", "old",
                "--release-root", str(self.release_root), "--current", str(self.current),
                "--journal", str(self.journal), "--sa-state", str(self.sa_state),
                "--backup-root", str(self.backup_root), "--service-control", "fixture-only",
                "--service", "fake.service"]
        stdout, stderr = io.StringIO(), io.StringIO()
        paths = (self.journal, self.sa_state / "orchestrator.sqlite", self.sa_hold)
        before = [deploy._sha(path) for path in paths]
        with mock.patch.object(deploy, "CommandService", return_value=self.service), \
                mock.patch.object(deploy, "Deployer", return_value=manager), \
                mock.patch.object(deploy, "_copy_state", side_effect=deploy.DeployError("fake snapshot failed")), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            self.assertEqual(deploy.main(argv), 1)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("service_down", stderr.getvalue())
        self.assertIn(error, stderr.getvalue())
        pending = json.loads(manager.receipt_path.read_text())
        self.assertEqual(pending["phase"], "rollback_pending")
        self.assertFalse(pending["backup_complete"])
        self.assertTrue(pending["service_down"])
        self.assertEqual(pending["rollback_stage"], "restart")
        self.assertIn(error, pending["rollback_error"])
        self.assertIn("fake snapshot failed", pending["error"])
        self.assertTrue(pending["dispatch_held"])
        self.assertTrue(pending["manual_confirmation_required"])
        self.assertEqual(pending["unknown_external"], ["delivery", "job", "pr", "hapi_session"])
        self.assertTrue(self.service.held)
        self.assertEqual(self.service.calls, ["hold", "quiesce", "hold", "quiesce", *calls])
        self.assertEqual(self.current.resolve().name, "old")
        self.assertFalse(manager.release.exists())
        self.assertEqual([deploy._sha(path) for path in paths], before)

    def test_incomplete_backup_rollback_restart_failure_stays_pending(self):
        self.service.fail_old_restart_once = True
        self.assert_incomplete_backup_rollback_fails("fake old restart failed", ["restart"])
        self.assertFalse(self.service.running)

    def test_incomplete_backup_rollback_health_failure_stays_pending(self):
        self.service.fail_health = True
        self.assert_incomplete_backup_rollback_fails("previous release unhealthy after rollback", ["restart", "health"])

    def test_incomplete_backup_rollback_identity_failure_stays_pending(self):
        self.service.fail_verify = True
        self.assert_incomplete_backup_rollback_fails("previous release identity mismatch", ["restart", "health", "verify"])

    def test_incomplete_backup_rollback_unsealed_release_stays_pending(self):
        self.current.resolve().chmod(0o755)
        self.assert_incomplete_backup_rollback_fails("writable release root", ["restart", "health", "verify", "status"])

    def assert_incomplete_backup_resumes(self, phase):
        manager = self.deployer()
        copy_state = deploy._copy_state

        def incomplete_copy(source, target):
            copy_state(source, target)
            (target / "stale").write_text("incomplete backup")
            raise deploy.DeployError("fake snapshot failed")

        self.service.fail_old_restart_once = phase == "rollback_pending"
        with mock.patch.object(deploy, "_copy_state", side_effect=incomplete_copy):
            with self.assertRaises(deploy.DeployError):
                manager.apply("old")
        initial = json.loads(manager.receipt_path.read_text())
        self.assertEqual(initial["phase"], phase)
        self.assertFalse(initial["backup_complete"])
        self.assertTrue((manager.backup / "sa-state/stale").is_file())
        with sqlite3.connect(self.journal) as conn:
            conn.execute("UPDATE owner_epochs SET owner_epoch=3")
        with sqlite3.connect(self.sa_state / "orchestrator.sqlite") as conn:
            conn.execute("UPDATE settings SET value='latest'")
        self.service.calls.clear()

        def preview(kind, database, target, source):
            receipt = json.loads(manager.receipt_path.read_text())
            self.assertEqual(receipt["phase"], "backup")
            self.assertTrue(receipt["backup_complete"])
            self.assertFalse(self.service.running)
            self.assertEqual(self.current.resolve().name, "old")
            self.assertFalse(manager.release.exists())
            self.assertTrue(database.is_relative_to(manager.backup))
            self.assertEqual(deploy._sqlite_version(database, kind=kind), target)
            with sqlite3.connect(database) as conn:
                query, expected = ("SELECT owner_epoch FROM owner_epochs", 3) if kind == "journal" else ("SELECT value FROM settings", "latest")
                self.assertEqual(conn.execute(query).fetchone()[0], expected)
            self.service.calls.append("preview:" + kind)

        manager = self.deployer(migration_check=preview)
        validate, build, switch = manager._validate_schema, manager._build_release, manager._switch

        def record(event, method):
            def call(*args, **kwargs):
                self.service.calls.append(event)
                return method(*args, **kwargs)
            return call

        with mock.patch.object(manager, "_validate_schema", side_effect=record("schema", validate)), \
                mock.patch.object(manager, "_build_release", side_effect=record("build", build)), \
                mock.patch.object(manager, "_switch", side_effect=record("switch", switch)):
            receipt = manager.apply("old")
        self.assertEqual(self.service.calls, ["schema", "hold", "quiesce", "schema", "preview:journal",
                                             "preview:sa", "build", "switch", "restart", "health", "verify", "status"])
        self.assertEqual(receipt["phase"], "committed")
        self.assertTrue(receipt["backup_complete"])
        self.assertEqual(receipt["manifest_sha256"], initial["manifest_sha256"])
        self.assertFalse((manager.backup / "sa-state/stale").exists())
        self.assertEqual(receipt["backup_journal_sha256"], deploy._sha(manager.backup / "journal.sqlite"))
        self.assertEqual(receipt["backup_sa_sha256"], deploy.tree_digest(manager.backup / "sa-state"))
        self.assertEqual(receipt["unknown_external"], initial["unknown_external"])
        self.assertTrue(receipt["manual_confirmation_required"])
        self.assertTrue(receipt["dispatch_held"])
        self.assertTrue(self.service.held)
        self.assertTrue(self.service.running)
        self.assertFalse(receipt.get("service_down"))
        self.assertNotIn("rollback_error", receipt)
        self.assertEqual(self.current.resolve().name, "new")
        self.assertEqual(json.loads(manager.receipt_path.read_text()), receipt)

    def test_apply_resumes_pending_incomplete_backup(self):
        self.assert_incomplete_backup_resumes("rollback_pending")

    def test_apply_resumes_rolled_back_incomplete_backup(self):
        self.assert_incomplete_backup_resumes("rolled_back")

    def test_restart_failure_rolls_back_after_pointer_switch(self):
        self.service.fail_new_restart = True
        with self.assertRaisesRegex(deploy.DeployError, "fake restart failed"):
            self.deployer().apply("old")
        self.assertEqual(self.current.resolve().name, "old")
        self.assertTrue(self.service.held)
        self.assertEqual(json.loads((self.backup_root / "new/receipt.json").read_text())["phase"], "rolled_back")

    def test_incomplete_receipt_recovers_once_without_new_deployment(self):
        manager = self.deployer()
        plan = manager.plan("old")
        manager.backup.mkdir(parents=True)
        deploy._sqlite_backup(self.journal, manager.backup / "journal.sqlite")
        deploy._copy_state(self.sa_state, manager.backup / "sa-state")
        receipt = {**plan, "phase": "switched", "backup_complete": True,
                   "backup_journal_sha256": deploy._sha(manager.backup / "journal.sqlite"),
                   "backup_sa_sha256": deploy.tree_digest(manager.backup / "sa-state"),
                   "dispatch_held": True, "unknown_external": []}
        deploy._atomic_json(manager.receipt_path, receipt)
        manager.release.mkdir(parents=True)
        manager._switch("new")
        self.service.held = True
        first = manager.apply("old")
        self.assertEqual(first["phase"], "rolled_back")
        self.assertEqual(self.current.resolve().name, "old")
        calls = list(self.service.calls)
        self.assertEqual(manager.apply("old")["phase"], "rolled_back")
        self.assertEqual(self.service.calls, calls)
        self.assertTrue(self.service.held)

    def test_dry_run_has_no_side_effects(self):
        manifest = self.root / "reviewed.json"
        manifest.write_text(json.dumps(self.manifest))
        output = io.StringIO()
        before_state = {p.relative_to(self.root).as_posix(): (p.stat().st_mtime_ns, deploy._sha(p))
                        for directory in (self.journal.parent, self.sa_state) for p in directory.rglob("*") if p.is_file()}
        argv = ["apply", "--dry-run", "--manifest", str(manifest),
                "--expect-current", "old", "--release-root", str(self.release_root),
                "--current", str(self.current), "--journal", str(self.journal),
                "--sa-state", str(self.sa_state), "--backup-root", str(self.backup_root)]
        with contextlib.redirect_stdout(output):
            self.assertEqual(deploy.main(argv), 0)
        self.assertEqual(json.loads(output.getvalue())["new_release"], "new")
        self.assertFalse(self.backup_root.exists())
        self.assertFalse((self.release_root / "releases/new").exists())
        self.assertEqual(self.current.resolve().name, "old")
        self.assertEqual(self.service.calls, [])
        after_state = {p.relative_to(self.root).as_posix(): (p.stat().st_mtime_ns, deploy._sha(p))
                       for directory in (self.journal.parent, self.sa_state) for p in directory.rglob("*") if p.is_file()}
        self.assertEqual(after_state, before_state)


class CalibrationMigrationTests(unittest.TestCase):
    def test_v16_production_shape_folds_22_rows_to_six_episodes(self):
        def at(value):
            return datetime.fromisoformat('2026-11-' + value + '+00:00').timestamp()

        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / 'migration.sqlite'
            # Thirteen Claude hits in five reset buckets, including the 4x/5x
            # repeated buckets observed in production.
            claude = (
                ('20T00:10:00', '20T01:10:00', 1, 5_000_000),
                ('20T08:10:00', '20T09:10:00', 1, 4_800_000),
                ('20T14:10:00', '20T15:10:00', 2, 4_600_000),
                ('20T19:10:00', '20T20:10:00', 4, 4_400_000),
                ('21T03:10:00', '21T04:10:00', 5, 4_200_000),
            )
            agy_observations = ('21T05:46:18', '21T05:55:00', '21T06:05:00',
                                '21T06:13:48', '21T06:30:00', '21T06:50:00',
                                '21T07:10:00', '21T07:30:00', '21T07:43:51')
            agy_tokens = (3_610_000, 3_687_434.5, 3_600_000, 3_550_000,
                          3_500_000, 3_450_000, 3_400_000, 3_300_000, 3_250_000)
            with journal.connect(database, write=True) as conn:
                rows = []
                for observed, reset, repeats, peak in claude:
                    for index in range(repeats):
                        rows.append(('claude', 'hapi:claude', at(observed)+index*120,
                                     at(reset), peak-index*100_000, 'limit'))
                for index, (observed, total) in enumerate(zip(agy_observations, agy_tokens)):
                    reset = '21T08:16:15' if index == 3 else '21T07:48:45'
                    rows.append(('agy', 'hapi:agy', at(observed), at(reset), total, 'limit'))
                # Insertion order differs from observation order, as a history
                # backfill can do; migration must explicitly sort the observations.
                conn.executemany('''INSERT INTO quota_calibration_samples
                    (pool,source,observed_at,reset_at,window_weighted_tokens,note)
                    VALUES (?,?,?,?,?,?)''', reversed(rows))
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_calibration_samples').fetchone()[0], 22)
                first_ids = {pool: conn.execute('SELECT id FROM quota_calibration_samples WHERE pool=? ORDER BY observed_at,id LIMIT 1',
                                               (pool,)).fetchone()[0] for pool in ('claude', 'agy')}
                conn.execute('PRAGMA user_version=16')
            previous = None
            for _ in range(2):
                with journal.connect(database, write=True) as conn:
                    self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
                    folded = [tuple(row) for row in conn.execute('SELECT * FROM quota_calibration_samples ORDER BY pool,observed_at,id')]
                    if previous is not None:
                        self.assertEqual(folded, previous)
                    previous = folded
                    self.assertEqual(dict(conn.execute('SELECT pool,COUNT(*) FROM quota_calibration_samples GROUP BY pool')),
                                     {'claude': 5, 'agy': 1})
                    for pool, sample_id in first_ids.items():
                        self.assertEqual(conn.execute('SELECT id FROM quota_calibration_samples WHERE pool=? ORDER BY observed_at,id LIMIT 1',
                                                      (pool,)).fetchone()[0], sample_id)
                    agy = conn.execute("SELECT * FROM quota_calibration_samples WHERE pool='agy'").fetchone()
                    self.assertEqual(agy['observed_at'], at('21T05:46:18'))
                    self.assertEqual(agy['reset_at'], at('21T07:48:45'))
                    self.assertEqual(agy['window_weighted_tokens'], 3_687_434.5)
                    self.assertEqual(conn.execute('PRAGMA quick_check').fetchone()[0], 'ok')
                for evaluate, count, budget in ((quota.evaluate_quota, 5, .9*4_200_000),
                                                 (quota.evaluate_agy_quota, 1, max(quota.AgyConfig.from_env().token_budget, .9*3_687_434.5))):
                    snap = evaluate(database, now=at('21T09:00:00'), update_modes=False)
                    self.assertEqual(snap['calibration_samples_count'], count)
                    self.assertEqual(snap['calibrated_token_budget'], budget)
                    self.assertEqual(snap['token_budget'], max(snap['initial_token_budget'], 1.5*budget)
                                     if evaluate is quota.evaluate_quota else budget)


if __name__ == "__main__":
    unittest.main()
