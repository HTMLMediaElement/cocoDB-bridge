import tempfile
import unittest
from pathlib import Path

from v2 import labels
from v2.controller import Controller
from v2.github_sync import GithubSync
from v2.hapi_client import HapiClient
from v2.reclaim import Kinds
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub, child_dispatch


class LabelSpecTests(unittest.TestCase):
    def test_type_projects_only_delivery_kinds(self):
        kinds = Kinds()
        self.assertEqual(kinds.label("worktree_coder"), "type:sa-dev")
        self.assertEqual(kinds.label("cross_reviewer"), "type:review")
        # Operations work got its own type by the maintainer's decision on cocoDB#95.
        self.assertEqual(kinds.label("host_ops"), "type:ops")
        # A consult or a borrowed human session is not a delivery; guessing a type for
        # them is exactly what the design forbids.
        for kind in ("advisor", "manual_attached", None, "unknown"):
            self.assertIsNone(kinds.label(kind))

    def test_project_skips_worktrees_container_not_just_its_name(self):
        cases = {
            "/home/cclt/soft/cocodb-worktrees/p10-agy-capacity-fix": "soft",
            "/home/cclt/soft/cocodb-worktrees/owner/ab12cd34ef567890": "soft",
            "/home/cclt/soft/cocodb-worktrees/v2": "soft",
            "/home/cclt/dev/VM_dev/qemu-xen": "qemu-xen",
            "/home/cclt/soft/cocodb": "cocodb",
        }
        for path, project in cases.items():
            self.assertEqual(labels.project_of(path), project, path)

    def test_branch_needs_a_known_product(self):
        self.assertEqual(labels.branch_of("cosdb-vas3-dom0-20261023"), "vas3")
        self.assertEqual(labels.branch_of("auto-vas2.0"), "vas2")
        self.assertIsNone(labels.branch_of("agent/cocodb-95-auto-label"))

    def test_compose_adds_only_known_dimensions(self):
        self.assertEqual(
            labels.compose("/home/cclt/soft/cocodb-worktrees/v2", "amd-temp-vas-staging", "type:sa-dev"),
            ["proj:soft", "branch:vas", "type:sa-dev"])
        self.assertEqual(labels.compose("/home/cclt/soft/cocodb-worktrees/v2", None, "type:ops"),
                         ["proj:soft", "type:ops"])

    def test_compose_inherits_only_missing_project_and_branch_dimensions(self):
        parent = ["proj:VM_dev", "branch:vas3", "type:regression", "bug"]
        self.assertEqual(labels.compose("/home/cclt/soft/cocodb-worktrees/v2",
                                        None, "type:ops", parent),
                         ["proj:soft", "branch:vas3", "type:ops"])
        self.assertEqual(labels.compose(None, "auto-vas2.0", None, parent),
                         ["proj:VM_dev", "branch:vas2"])
        self.assertEqual(labels.compose(parent_labels=parent),
                         ["proj:VM_dev", "branch:vas3"])

    def test_check_rejects_bad_dimensions(self):
        for bad in ("PROJ:Soft", "complexity:high", "type:unknown-kind", "proj:", "proj:a b"):
            with self.assertRaises(ValueError, msg=bad):
                labels.check(bad)

    def test_an_unlabelable_value_is_dropped_not_retried(self):
        # A project segment longer than GitHub's 50-character limit can never become a
        # legal label; dropping it keeps the child operation from retrying forever.
        self.assertEqual(labels.compose("/home/cclt/" + "x" * 60, None, "type:sa-dev"),
                         ["type:sa-dev"])


class ChildLabelTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.gh = FakeGh()
        self.github = GithubSync(self.store, self.gh)
        self.core = Controller(self.store, HapiClient(FakeHub(self.clock)), self.github,
                               clock=self.clock, max_child_thinking=1, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="[code] Root")
        self.gh.add_issue(1, "[code] Root")

    def reserve(self, op="child-1", **fields):
        fields.setdefault("workspace", "/home/cclt/soft/cocodb-worktrees/v2")
        return self.core.reserve_child(
            self.root["id"], op, "worktree_coder", title="work", body="Body",
            dispatch=child_dispatch("run-" + op), **fields)

    def tick_until_child(self):
        for _ in range(3):
            self.core.tick()
            if self.store.child_op("child-1")["state"] == "done":
                return
        self.fail(self.store.child_op("child-1"))

    def test_child_gets_one_label_per_known_dimension(self):
        self.reserve(branch="amd-temp-vas-staging")
        self.tick_until_child()
        child = self.store.child_op("child-1")
        self.assertEqual(child["labels"]["attached"], ["proj:soft", "branch:vas", "type:sa-dev"])
        number = int(child["child"].rsplit("#", 1)[1])
        self.assertEqual(self.gh.issues[number]["labels"], ["proj:soft", "branch:vas", "type:sa-dev"])

    def test_child_inherits_root_project_and_branch_after_create(self):
        parent = ["proj:VM_dev", "branch:vas3", "type:regression", "bug"]
        self.gh.issues[1]["labels"] = [{"name": name} for name in parent]
        self.gh.repository_labels.extend(parent)
        self.reserve(workspace=None)
        self.tick_until_child()
        child = self.store.child_op("child-1")
        number = int(child["child"].rsplit("#", 1)[1])
        expected = ["proj:VM_dev", "branch:vas3", "type:sa-dev"]
        self.assertEqual(child["labels"]["attached"], expected)
        self.assertEqual(self.gh.issues[number]["labels"], expected)
        self.assertEqual(self.gh.issues[1]["labels"], [{"name": name} for name in parent])
        creates = [call for call in self.gh.calls if call[0] == "POST" and call[1].endswith("/issues")]
        self.assertEqual(len(creates), 1)
        self.assertNotIn("labels", creates[0][2])

    def test_child_type_comes_from_active_registry(self):
        self.core.kinds.entries["worktree_coder"]["label"] = "type:review"
        self.reserve(workspace=None)
        self.tick_until_child()
        self.assertEqual(self.store.child_op("child-1")["labels"]["attached"], ["type:review"])

    def test_inherited_project_does_not_collide_with_child_type(self):
        self.gh.issues[1]["labels"] = ["proj:ops"]
        self.gh.repository_labels.append("proj:ops")
        self.core.reserve_child(self.root["id"], "child-1", "host_ops", title="ops", body="Body",
                                dispatch=child_dispatch("run-child-1"))
        self.tick_until_child()
        child = self.store.child_op("child-1")
        self.assertEqual(child["labels"]["attached"], ["proj:ops", "type:ops"])

    def test_unmapped_kind_attaches_only_what_it_can_prove(self):
        self.core.reserve_child(self.root["id"], "child-1", "host_ops", title="ops", body="Body",
                                dispatch=child_dispatch("run-child-1"),
                                workspace="/home/cclt/soft/cocodb-worktrees/v2")
        self.tick_until_child()
        self.assertEqual(self.store.child_op("child-1")["labels"]["attached"],
                         ["proj:soft", "type:ops"])

    def test_second_tick_attaches_nothing_new(self):
        self.reserve()
        self.tick_until_child()
        before = list(self.gh.calls)
        self.core.tick()
        writes = [call for call in self.gh.calls[len(before):] if call[0] == "POST"]
        self.assertEqual(writes, [])
        self.assertEqual(self.store.child_op("child-1")["labels"]["attached"], ["proj:soft", "type:sa-dev"])

    def test_label_failure_keeps_the_child_and_retries_once(self):
        self.gh.label_mode = "lost"
        self.reserve()
        self.core.tick()
        record = self.store.child_op("child-1")
        # A failed projection stays revisitable; the child itself already exists.
        self.assertEqual(record["state"], "waiting")
        self.assertEqual(self.store.task(record["child"])["parent_id"], self.root["id"])
        self.assertTrue(record["labels"]["error"])
        self.gh.label_mode = "ok"
        self.core.tick()
        record = self.store.child_op("child-1")
        self.assertEqual(record["state"], "done")
        self.assertEqual(record["labels"]["error"], "")
        self.assertEqual(record["labels"]["tries"], 1)
        number = int(record["child"].rsplit("#", 1)[1])
        self.assertEqual(self.gh.issues[number]["labels"], ["proj:soft", "type:sa-dev"])
        # The retry attaches labels; it never creates a second child.
        creates = [call for call in self.gh.calls if call[0] == "POST" and call[1].endswith("/issues")]
        self.assertEqual(len(creates), 1)
        before = len(self.gh.calls)
        self.core.tick()
        self.assertEqual([call for call in self.gh.calls[before:] if call[0] == "POST"], [])

    def test_case_and_alias_fold_so_no_twin_label_is_created(self):
        # Comparison folds case/separators/aliases consistently, or an
        # existing proj:vmdev would be silently skipped and proj:VM_dev created beside it.
        self.gh.repository_labels.extend(["proj:vmdev", "proj:VM_dev"])
        self.reserve(workspace="/home/cclt/dev/VM_dev")
        self.tick_until_child()
        record = self.store.child_op("child-1")
        # VM_dev folds onto the existing vmdev spelling: nothing new is attached or created.
        self.assertEqual(record["labels"]["attached"], ["type:sa-dev"])
        self.assertEqual(record["labels"]["skipped"], ["proj:VM_dev"])
        self.assertEqual(self.gh.repository_labels.count("proj:VM_dev"), 1)
        self.assertEqual(self.gh.repository_labels.count("proj:vmdev"), 1)

    def test_existing_spelling_is_reused_not_duplicated(self):
        self.gh.repository_labels.append("proj:soft")
        self.reserve()
        self.tick_until_child()
        # The label already existed by that spelling: it is attached, not re-created.
        self.assertEqual(self.store.child_op("child-1")["labels"]["attached"], ["proj:soft", "type:sa-dev"])
        self.assertEqual(self.gh.repository_labels.count("proj:soft"), 1)


    def test_truncated_repository_listing_refuses_to_create_a_twin(self):
        self.gh.label_mode = "truncated"
        self.reserve()
        self.core.tick()
        record = self.store.child_op("child-1")
        self.assertEqual(record["state"], "waiting")
        self.assertIn("truncated", record["labels"]["error"])
        # The child Issue is created; no label is created or attached on a guess.
        self.assertEqual([c for c in self.gh.calls if c[0] == "POST" and "/labels" in c[1]], [])

    def test_a_failed_create_is_not_mistaken_for_a_benign_race(self):
        self.gh.label_mode = "create-failed"
        self.reserve()
        self.core.tick()
        record = self.store.child_op("child-1")
        # The label was never created, so the attach must not be attempted or claimed.
        self.assertIn("label create rejected", record["labels"]["error"])
        self.assertEqual(record["labels"]["attached"], [])
        self.assertEqual([c for c in self.gh.calls if "/issues/" in c[1] and c[1].endswith("/labels")], [])

    def test_a_lost_create_race_is_benign_when_the_label_exists(self):
        self.gh.label_mode = "exists-race"
        self.reserve()
        self.core.tick()
        record = self.store.child_op("child-1")
        # The label appeared anyway, so the attach succeeded and no error is recorded.
        self.assertEqual(record["state"], "done")
        self.assertEqual(record["labels"]["error"], "")
        self.assertIn("proj:soft", self.gh.issues[
            int(record["child"].rsplit("#", 1)[1])]["labels"])


class LabelRetryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.gh = FakeGh()
        self.gh.label_mode = "lost"
        self.core = Controller(self.store, HapiClient(FakeHub(Clock())),
                               GithubSync(self.store, self.gh), max_child_thinking=1, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")
        self.gh.add_issue(1, "Root")
        self.core.reserve_child(self.root["id"], "child-1", "worktree_coder", title="w", body="b",
                                dispatch=child_dispatch("run-child-1"),
                                workspace="/home/cclt/soft/cocodb-worktrees/v2")

    def test_a_permanently_failing_attach_finishes_with_a_recorded_error(self):
        for _ in range(6):
            self.core.tick()
        record = self.store.child_op("child-1")
        self.assertEqual(record["state"], "done")
        self.assertTrue(record["labels"]["error"])
        self.assertEqual(record["labels"]["tries"], 3)
        creates = [call for call in self.gh.calls if call[0] == "POST" and call[1].endswith("/issues")]
        self.assertEqual(len(creates), 1)

    def test_a_partial_attach_still_reports_the_labels_it_created(self):
        self.gh.label_mode = "ok"
        real = self.gh.request

        def fail_attach(method, path, body=None):
            if method == "POST" and path.endswith("/labels") and "/issues/" in path:
                from v2.github_sync import GhError
                raise GhError("attach rejected")
            return real(method, path, body)

        self.gh.request = fail_attach
        self.core.tick()
        record = self.store.child_op("child-1")
        self.assertTrue(record["labels"]["error"])
        # The repository labels exist but the attach did not happen: the receipt must not
        # claim they were attached, and a retry re-attaches them.
        self.assertEqual(record["labels"]["attached"], [])
        self.assertEqual(record["labels"]["created"], ["proj:soft", "type:sa-dev"])


class BackfillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.gh = FakeGh()
        self.core = Controller(self.store, HapiClient(FakeHub(Clock())),
                               GithubSync(self.store, self.gh), max_child_thinking=1, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")
        self.gh.add_issue(1, "Root")

    def test_plan_writes_nothing_and_apply_is_idempotent(self):
        self.core.reserve_child(self.root["id"], "old", "worktree_coder", title="w", body="b",
                                dispatch=child_dispatch("run-old"),
                                workspace="/home/cclt/soft/cocodb-worktrees/v2")
        self.core.tick()
        number = int(self.store.child_op("old")["child"].rsplit("#", 1)[1])
        self.gh.issues[number]["labels"] = []
        before = len(self.gh.calls)
        plan = self.core.backfill_labels()
        self.assertFalse(plan["applied"])
        self.assertEqual(len(self.gh.calls), before)
        self.assertEqual(plan["plan"][0]["labels"], ["proj:soft", "type:sa-dev"])
        done = self.core.backfill_labels(apply=True)
        self.assertEqual(done["plan"][0]["attached"], ["proj:soft", "type:sa-dev"])
        self.assertEqual(self.gh.issues[number]["labels"], ["proj:soft", "type:sa-dev"])
        again = self.core.backfill_labels(apply=True)
        self.assertEqual(again["plan"][0]["attached"], [])

    def test_an_operation_without_source_fields_is_not_guessed(self):
        self.core.reserve_child(self.root["id"], "bare", "worktree_coder", title="w", body="b",
                                dispatch=child_dispatch("run-bare"))
        self.core.tick()
        # No workspace and no branch means only type: is provable, never a made-up proj:.
        self.assertEqual(self.core.backfill_labels()["plan"][0]["labels"], ["type:sa-dev"])


if __name__ == "__main__":
    unittest.main()
