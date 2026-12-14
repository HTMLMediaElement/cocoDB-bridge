"""S2 atomic handoff and readback contracts, using a local ledger and fake services."""
import hashlib
import sqlite3
import tempfile
import unittest
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

from v2.controller import Controller
from v2.github_sync import CHILD_READBACK_TIMEOUT_MS, Gh, GhError, GithubSync
from v2.hapi_client import HapiClient
from v2.store import Store
from v2.task_context import OWNER_PROMPT
from v2.tests.fakes import Clock, FakeGh, FakeHub, child_dispatch


class S2Fixture(unittest.TestCase):
    use_context = False

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.store = Store(self.path / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.gh, self.hub = FakeGh(), FakeHub(self.clock)
        self.github = GithubSync(self.store, self.gh)
        self.core = Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                               task_root=self.path / "tasks" if self.use_context else None, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.parent = self.gh.add_issue(1, "Root")

    def reserve(self, op="atomic", **fields):
        fields.setdefault("dispatch", child_dispatch("run-" + op))
        return self.core.reserve_child(self.root, op, "worktree_coder", title="Fixture work",
                                       body="Explicit scope", **fields)

    def writes(self, endpoint):
        return [call for call in self.gh.calls if call[0] == "POST" and call[1].endswith(endpoint)]

    def hub_writes(self, endpoint):
        return [call for call in self.hub.calls if call[0] == "POST" and call[1].endswith(endpoint)]


class AtomicChildTests(S2Fixture):
    def test_reservation_is_atomic_and_tick_starts_exact_dispatch_once(self):
        spec = child_dispatch("run-atomic")
        spec["resources"] = {"worktree": {"path": "/runs/run-atomic"}}
        reservation = self.reserve(dispatch=spec)
        self.assertEqual(reservation["request"]["dispatch"], spec)
        self.assertEqual(reservation["created_at"], self.clock())
        self.assertEqual(self.store.runs(), [])
        self.assertEqual((self.gh.calls, self.hub.calls), ([], []))
        self.clock.advance(1000)
        self.assertEqual(self.reserve(dispatch=spec), reservation)

        self.core.tick()
        record = self.store.child_op("atomic")
        self.assertEqual(record["state"], "done")
        child = self.store.task(record["child"])
        run = self.store.run("run-atomic")
        self.assertEqual((child["parent_id"], run["task_id"], child["origin_id"]),
                         (self.root, child["id"], "run-atomic"))
        self.assertEqual(run["state"], "queued")
        self.assertEqual(run["prompt"], spec["prompt"])
        self.assertEqual(run["spawn"], spec["spawn"])
        self.assertEqual(run["resources"], spec["resources"])
        self.assertEqual(self.reserve(dispatch=spec), record)
        self.core.tick()
        self.assertEqual(len(self.writes("/issues")), 1)
        self.assertEqual(len(self.hub_writes("/spawn")), 1)
        self.assertEqual(len(self.hub_writes("/messages")), 1)

    def test_all_delegated_kinds_require_dispatch(self):
        for kind in ("worktree_coder", "host_ops", "cross_reviewer"):
            with self.subTest(kind=kind):
                with self.assertRaisesRegex(ValueError, "requires atomic child dispatch"):
                    self.core.reserve_child(self.root, kind, kind, title="Work", body="Scope")
                self.assertIsNone(self.store.child_op(kind))
        self.assertEqual(self.gh.calls, [])

    def test_invalid_atomic_dispatch_specs_never_reserve(self):
        valid = child_dispatch("run-atomic")
        invalid = [None, [], "dispatch", {},
                   {**valid, "unknown": True},
                   *[{**valid, "run_id": value} for value in (None, 1, "", "a:b", "a" * 91)],
                   *[{**valid, "prompt": value} for value in (None, 1, "", " \n ")],
                   *[{**valid, "resources": value} for value in ([], "host", 0)]]
        for spec in invalid:
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                self.reserve(dispatch=spec)
        self.assertIsNone(self.store.child_op("atomic"))
        self.assertEqual((self.gh.calls, self.hub.calls), ([], []))

    def test_invalid_spawns_are_rejected_at_both_dispatch_entrypoints(self):
        valid = child_dispatch("run-atomic")
        spawn = valid["spawn"]
        invalid = [None, [], "spawn", {},
                   *[{**spawn, "machine": value} for value in (None, "")],
                   *[{**spawn, "agent": value} for value in (None, "")],
                   *[{**spawn, "directory": value} for value in
                     (None, 42, "", "relative", "/a/../b", "/a/./b", "/a//b", "/a/")],
                   *[{**spawn, key: None} for key in ("message", "prompt", "text", "_advisor")]]
        for value in invalid:
            with self.subTest(spawn=value):
                with self.assertRaises(ValueError):
                    self.reserve(dispatch={**valid, "spawn": value})
                if value is not None:
                    with self.assertRaises(ValueError):
                        self.core.dispatch(self.root, "direct", "Work", spawn=value)
        self.assertIsNone(self.store.child_op("atomic"))
        self.assertEqual(self.store.runs(), [])

    def test_normalized_dispatch_replays_and_conflicts_are_immutable(self):
        spec = child_dispatch("run-atomic")
        first = self.reserve(dispatch=spec)
        self.clock.advance(1000)
        for resources in ({}, None):
            self.assertEqual(self.reserve(dispatch={**spec, "resources": resources}), first)
        for changed in ({"run_id": "another"}, {"prompt": "Other work"},
                        {"spawn": {**spec["spawn"], "directory": "/different"}},
                        {"resources": {"temporary": {"path": "/different"}}}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, "different request"):
                self.reserve(dispatch={**spec, **changed})
        self.assertEqual(self.store.child_op("atomic"), first)
        self.assertEqual(self.gh.calls, [])

    def test_new_child_operation_rejects_an_existing_run_id(self):
        self.core.dispatch(self.root, "run-atomic", "Owner remit", spawn=child_dispatch("owner")["spawn"])
        with self.assertRaisesRegex(ValueError, "run id already used"):
            self.reserve()
        self.assertIsNone(self.store.child_op("atomic"))
        self.assertEqual(self.gh.calls, [])

    def test_exempt_kinds_do_not_accept_dispatch_and_advance_without_runs(self):
        for kind in ("manual_attached", "advisor"):
            for spec in ({}, child_dispatch("run-" + kind)):
                with self.subTest(kind=kind, spec=spec):
                    with self.assertRaisesRegex(ValueError, "does not accept atomic child dispatch"):
                        self.core.reserve_child(self.root, kind, kind, title="Exempt", body="Scope",
                                                dispatch=spec)
            self.core.reserve_child(self.root, kind, kind, title="Exempt", body="Scope")
        self.core.tick()
        for kind in ("manual_attached", "advisor"):
            record = self.store.child_op(kind)
            self.assertEqual(record["state"], "done")
            self.assertIsNone(record["request"]["dispatch"])
        with self.assertRaisesRegex(ValueError, "only attaches a human-created session"):
            self.core.dispatch(self.store.child_op("manual_attached")["child"], "manual", "Work",
                               spawn=child_dispatch("manual")["spawn"])
        self.assertEqual(self.store.runs(), [])
        self.assertEqual(self.hub.calls, [])

    def test_legacy_child_operation_without_dispatch_or_attempt_flags_is_still_reconciled(self):
        row = self.github.reserve_child("legacy", self.root, "worktree_coder", "[code]",
                                        title="[code] Legacy", body="Old reservation")
        del row["request"]["dispatch"]
        row.pop("created_at", None)
        row.pop("create_attempted", None)
        row.pop("link_attempted", None)
        self.store.set_kv("github:child:legacy", row)
        self.gh.create_mode = "unlinked"
        self.core.tick()
        record = self.store.child_op("legacy")
        self.assertEqual(record["state"], "done")
        self.assertEqual(record["child"], "example/repo#2")
        self.assertTrue(record["create_attempted"])
        self.assertTrue(record["link_attempted"])
        self.assertEqual(len(self.writes("/issues")), 1)
        self.assertEqual(len(self.writes("/sub_issues")), 1)
        self.assertEqual(self.store.runs(), [])

    def test_failed_label_projection_cannot_delay_or_duplicate_dispatch(self):
        self.gh.label_mode = "lost"
        self.reserve()
        self.core.tick()
        record = self.store.child_op("atomic")
        self.assertEqual(record["state"], "waiting")
        run = self.store.run("run-atomic")
        self.assertEqual((run["task_id"], run["state"]), (record["child"], "queued"))
        self.gh.label_mode = "ok"
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.child_op("atomic")["state"], "done")
        self.assertEqual(self.store.run("run-atomic"), run)
        self.assertEqual(len(self.writes("/issues")), 1)
        self.assertEqual(len(self.hub_writes("/spawn")), 1)
        self.assertEqual(len(self.hub_writes("/messages")), 1)

    def assert_dispatch_failure(self, detail):
        self.core.tick()
        record = self.store.child_op("atomic")
        self.assertEqual(record["state"], "needs-human")
        self.assertIn(detail, record["detail"])
        self.assertEqual((record["child"], record["github_issue_id"]),
                         ("example/repo#2", self.gh.issues[2]["id"]))
        self.assertEqual(self.store.task(record["child"])["parent_id"], self.root)
        self.assertEqual(self.store.runs(record["child"]), [])
        self.assertEqual(self.gh.issues[2]["labels"], ["type:sa-dev"])
        self.assertEqual(record["labels"], {"attached": ["type:sa-dev"], "skipped": [],
                                            "error": "", "tries": 0})
        self.core.tick()
        self.assertEqual(len(self.writes("/issues")), 1)

    def test_dispatch_conflict_preserves_child_identity_and_needs_human(self):
        self.reserve()
        self.core.dispatch(self.root, "run-atomic", "Other work", spawn=child_dispatch("owner")["spawn"])
        self.assert_dispatch_failure("run id already used")

    def test_dispatch_integrity_error_preserves_child_identity_and_needs_human(self):
        self.reserve()
        with patch.object(self.store, "reserve_dispatch", side_effect=sqlite3.IntegrityError("fixture conflict")):
            self.assert_dispatch_failure("fixture conflict")


class GhStatusTests(unittest.TestCase):
    def test_http_status_from_stderr_or_json_without_raw_output(self):
        cases = [
            ("private fixture HTTP 422: invalid", '{"status": 500, "message": "private fixture"}', 422),
            ("private fixture", '{"status": 429, "message": "private fixture"}', 429),
            ("private fixture HTTP 503", "not JSON", 503),
            ("HTTP 200 private fixture", '{"status": 409}', 409),
            ("HTTP 200 private fixture", '{"status": 503}', 503),
            ("HTTP 200 private fixture", '{"status": 200}', None),
            ("HTTP 200 private fixture", "not JSON", None),
            ("HTTP 399 private fixture", '{"status": 600}', None),
            ("HTTP 600 private fixture", '{"status": "403"}', None),
            ("private fixture", '{"status": 403.0}', None),
            ("private fixture", '["private fixture"]', None),
            ("private fixture", "not JSON", None),
        ]
        for stderr, stdout, status in cases:
            with self.subTest(status=status), patch(
                    "v2.github_sync.subprocess.run", return_value=CompletedProcess([], 1, stdout, stderr)):
                with self.assertRaises(GhError) as caught:
                    Gh(config_dir="/fixture/bot")._call("POST", "repos/example/repo/issues", {})
                self.assertEqual(caught.exception.status, status)
                self.assertEqual(str(caught.exception), "gh POST failed (1)" + (
                    f" HTTP {status}" if status is not None else ""))


class ChildReadbackTests(S2Fixture):
    def test_98_99_native_parent_readback_precedes_lagging_repository_list(self):
        self.gh.issues_mode = "lag"
        for number in (98, 99):
            op = f"child-{number}"
            row = self.reserve(op)["request"]
            created = self.gh.add_issue(number, row["title"], body=row["body"], login="cocoDB-bot")
            self.gh.sub_issues.setdefault(self.parent["id"], []).append(created["id"])
            self.store.set_child(op, create_attempted=True, create_attempted_at=self.clock())
        self.core.tick()
        for number in (98, 99):
            op = f"child-{number}"
            record = self.store.child_op(op)
            self.assertEqual((record["state"], record["child"]), ("done", f"example/repo#{number}"))
            self.assertEqual(self.store.run("run-" + op)["state"], "queued")
        self.assertEqual(self.writes("/issues"), [])
        self.assertEqual(self.writes("/sub_issues"), [])
        self.assertFalse(any(path.startswith("repos/example/repo/issues?")
                             for _, path, _ in self.gh.calls))

    def test_lost_create_response_is_reconciled_by_native_parent_despite_list_lag(self):
        self.gh.issues_mode = "lag"
        self.gh.create_mode = "lost"
        self.reserve()
        self.core.tick()
        self.assertEqual(self.store.child_op("atomic")["state"], "done")
        self.assertEqual(self.store.run("run-atomic")["state"], "queued")
        self.assertEqual(len(self.writes("/issues")), 1)
        self.assertEqual(self.writes("/sub_issues"), [])

    def test_direct_create_response_recovers_when_both_lists_miss_marker(self):
        self.gh.issues_mode = "lag"
        self.gh.create_mode = "unlinked"
        self.reserve()
        request = self.gh.request

        def persisted_attempt(method, path, body=None):
            if method == "POST" and path.endswith(("/issues", "/sub_issues")):
                stage = "create" if path.endswith("/issues") else "link"
                record = self.store.child_op("atomic")
                self.assertTrue(record[f"{stage}_attempted"])
                self.assertEqual(record[f"{stage}_attempted_at"], self.clock())
            return request(method, path, body)

        with patch.object(self.gh, "request", side_effect=persisted_attempt):
            self.core.tick()
        record = self.store.child_op("atomic")
        self.assertEqual((record["state"], record["child"]), ("done", "example/repo#2"))
        self.assertEqual(self.store.run("run-atomic")["state"], "queued")
        self.assertIn(("GET", "repos/example/repo/issues/2", None), self.gh.calls)
        self.assertEqual(len(self.writes("/issues")), 1)
        self.assertEqual(len(self.writes("/sub_issues")), 1)

    def test_direct_create_response_requires_the_requested_repo_marker_and_identity(self):
        self.gh.issues_mode = "lag"
        self.gh.create_mode = "unlinked"
        request = self.gh.request
        for index, fields in enumerate(({"repository_url": "https://api.github.com/repos/other/repo"},
                                         {"body": "Missing marker"}, {"id": 999})):
            op = f"invalid-{index}"
            self.reserve(op)

            def mismatched(method, path, body=None):
                response = request(method, path, body)
                return {**response, **fields} if method == "POST" and path.endswith("/issues") else response

            with self.subTest(fields=fields), patch.object(self.gh, "request", side_effect=mismatched):
                self.core.tick()
                self.assertEqual(self.store.child_op(op)["state"], "needs-human")
        self.assertEqual(self.writes("/sub_issues"), [])
        self.assertEqual(self.store.runs(), [])

    def reserve_link(self, op, number=2):
        self.gh.add_issue(number, "[code] Existing child")
        return self.core.reserve_child(self.root, op, "worktree_coder", child=f"example/repo#{number}",
                                       dispatch=child_dispatch("run-" + op))

    def assert_status_classification(self, stage):
        rejected = (400, 401, 403, 404, 409, 422)
        uncertain = (408, 429, 500, 503, None)
        endpoint = "/issues" if stage == "create" else "/sub_issues"
        waiting = ("child creation unconfirmed; no replay" if stage == "create"
                   else "native parent link unconfirmed; no reparent or replay")
        failure = "child create" if stage == "create" else "child parent link"
        for number, status in enumerate(rejected + uncertain, 2):
            op = f"{stage}-{status}"
            with self.subTest(stage=stage, status=status):
                if stage == "create":
                    self.reserve(op)
                else:
                    self.reserve_link(op, number)
                setattr(self.gh, f"{stage}_mode", status if status is not None else "lost-before")
                self.core.tick()
                record = self.store.child_op(op)
                self.assertTrue(record[f"{stage}_attempted"])
                self.assertEqual(record[f"{stage}_attempted_at"], self.clock())
                self.assertEqual(record["state"], "needs-human" if status in rejected else "waiting")
                self.assertEqual(record["detail"], f"{failure} rejected by GitHub (HTTP {status})"
                                 if status in rejected else waiting)
                self.assertIsNone(record.get("child"))
        setattr(self.gh, f"{stage}_mode", "ok")
        self.core.tick()
        self.core.tick()
        self.assertEqual(len(self.writes(endpoint)), len(rejected + uncertain))
        self.assertEqual(self.store.runs(), [])
        self.assertEqual(len(self.store.tasks()), 1)

    def test_create_definite_4xx_vs_uncertain_http_errors(self):
        self.assert_status_classification("create")

    def test_link_definite_4xx_vs_uncertain_http_errors(self):
        self.assert_status_classification("link")
        self.assertTrue(all(call[2]["replace_parent"] is False for call in self.writes("/sub_issues")))

    def assert_readback_timeout(self, stage, *, legacy=False):
        self.assertEqual(CHILD_READBACK_TIMEOUT_MS, 600_000)
        if stage == "create":
            self.reserve()
            endpoint, detail = "/issues", "child creation unconfirmed after 10 minutes; no replay"
        else:
            self.reserve_link("atomic")
            endpoint = "/sub_issues"
            detail = "native parent link unconfirmed after 10 minutes; no reparent or replay"
        setattr(self.gh, f"{stage}_mode", "lost-before")
        if legacy:
            # Old KV attempts did not record a timestamp. First readback starts
            # the budget, not the (unknown) historical attempt time.
            self.store.set_child("atomic", **{f"{stage}_attempted": True})
            self.clock.advance(2 * CHILD_READBACK_TIMEOUT_MS)
        self.core.tick()
        started = self.clock()
        record = self.store.child_op("atomic")
        self.assertEqual((record["state"], record[f"{stage}_attempted_at"]), ("waiting", started))
        setattr(self.gh, f"{stage}_mode", "ok")
        self.clock.advance(CHILD_READBACK_TIMEOUT_MS - 1)
        self.core.tick()
        self.assertEqual(self.store.child_op("atomic")["state"], "waiting")
        self.clock.advance(1)
        self.core.tick()
        record = self.store.child_op("atomic")
        self.assertEqual((record["state"], record["detail"]), ("needs-human", detail))
        self.assertEqual(record[f"{stage}_attempted_at"], started)
        self.core.tick()
        self.assertEqual(len(self.writes(endpoint)), 0 if legacy else 1)
        self.assertEqual(self.store.runs(), [])
        self.assertEqual(len(self.store.tasks()), 1)

    def test_create_readback_times_out_without_replay(self):
        self.assert_readback_timeout("create")

    def test_link_readback_times_out_without_reparent_or_replay(self):
        self.assert_readback_timeout("link")

    def test_legacy_create_attempt_gets_readback_deadline_on_first_observation(self):
        self.assert_readback_timeout("create", legacy=True)

    def test_legacy_link_attempt_gets_readback_deadline_on_first_observation(self):
        self.assert_readback_timeout("link", legacy=True)

    def test_late_confirmations_win_over_timeout_without_replaying_writes(self):
        self.gh.create_mode = 503
        request = self.reserve()["request"]
        self.core.tick()
        self.assertEqual(self.store.child_op("atomic")["state"], "waiting")
        created = self.gh.add_issue(2, request["title"], body=request["body"], login="cocoDB-bot")
        self.gh.sub_issues[self.parent["id"]] = [created["id"]]
        self.clock.advance(CHILD_READBACK_TIMEOUT_MS)
        self.core.tick()
        self.assertEqual(self.store.child_op("atomic")["state"], "done")

        self.gh.link_mode = 429
        self.reserve_link("link", 3)
        self.core.tick()
        self.assertEqual(self.store.child_op("link")["state"], "waiting")
        self.gh.sub_issues[self.parent["id"]].append(self.gh.issues[3]["id"])
        self.clock.advance(CHILD_READBACK_TIMEOUT_MS)
        self.core.tick()
        self.assertEqual(self.store.child_op("link")["state"], "done")
        self.assertEqual(len(self.writes("/issues")), 1)
        self.assertEqual(len(self.writes("/sub_issues")), 1)
        self.assertEqual(len(self.hub_writes("/spawn")), 2)


class CallbackTests(S2Fixture):
    use_context = True

    @staticmethod
    def cb_id(source):
        return "cb-" + hashlib.sha256(source.encode()).hexdigest()[:32]

    def start_owner(self, *, settled=True):
        self.core.dispatch(self.root, "owner", "Owner remit", spawn=child_dispatch("owner")["spawn"])
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "queued")
        if settled:
            self.settle("owner")

    def settle(self, run_id):
        run = self.store.run(run_id)
        self.hub.invoke(run["session_id"], run["dispatch_local_id"])
        self.hub.end(run["session_id"])
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.assertEqual(self.store.run(run_id)["state"], "settled")

    def start_child(self, op="atomic"):
        self.reserve(op)
        self.core.tick()
        child = self.store.task(self.store.child_op(op)["child"])
        self.assertEqual(self.store.run("run-" + op)["state"], "queued")
        return child

    def callbacks(self):
        return [run for run in self.store.runs() if run["id"].startswith("cb-")]

    def test_settled_child_returns_factual_result_once_without_delivery_gate(self):
        self.start_owner()
        child = self.start_child()
        self.github.reserve_post("child-result", child["id"], "Evidence", target=self.root)
        self.core.tick()
        post = self.store.post("child-result")
        self.assertEqual(post["state"], "posted")
        self.github.reserve_post("other-child-result", child["id"], "Unconfirmed")
        self.store.set_post("other-child-result", state="needs-human", detail="Unconfirmed")
        self.github.reserve_post("root-only", self.root, "Not the child's output")
        self.core.tick()
        self.settle("run-atomic")
        self.store.set_run("run-atomic", detail="Fixture completion")
        cb_id = self.cb_id("run-atomic")
        self.assertIsNone(self.store.run(cb_id))
        self.core.tick()
        callback = self.store.run(cb_id)
        self.assertIsNotNone(callback)
        self.assertEqual((callback["task_id"], callback["session_id"], callback["state"]),
                         (self.root, "s1", "queued"))
        prompt = callback["prompt"]
        for expected in (child["id"], child["kind"], child["title"], "run-atomic", "settled",
                         "Fixture completion", "child-result", "posted", str(post["comment_id"]),
                         "other-child-result", "needs-human", self.root,
                         child["metadata"]["task_directory"]):
            self.assertIn(expected, prompt)
        self.assertNotIn("root-only", prompt)
        self.assertTrue(prompt.endswith("只做机械核对、原样转发结论并汇总进展，不自行研判或操作。"))
        self.assertEqual(self.store.events(), [])

        # A later ledger update cannot change the already-reserved callback.
        self.store.set_run("run-atomic", detail="Later detail")
        self.store.set_post("other-child-result", state="posted", comment_id=900)
        self.settle(cb_id)
        for _ in range(3):
            self.core.tick()
        self.assertEqual([run["id"] for run in self.callbacks()], [cb_id])
        self.assertEqual(self.store.run(cb_id)["prompt"], prompt)
        self.assertEqual(self.store.events(), [])
        self.assertFalse(any(run["id"].startswith("nudge-") for run in self.store.runs()))
        self.assertFalse(any(post["op"].startswith("sys-") for post in self.store.posts()))

    def test_needs_human_child_run_is_returned_with_no_outbound_posts(self):
        self.start_owner()
        self.hub.spawn_mode = "lost-before"
        self.reserve()
        self.core.tick()
        run = self.store.run("run-atomic")
        self.assertEqual(run["state"], "needs-human")
        self.core.tick()
        callback = self.store.run(self.cb_id(run["id"]))
        self.assertEqual((callback["task_id"], callback["state"]), (self.root, "queued"))
        for expected in (run["task_id"], "run_id: run-atomic", "state: needs-human",
                         run["detail"], "outbound_posts:\n无"):
            self.assertIn(expected, callback["prompt"])
        self.assertTrue(callback["prompt"].endswith("只做机械核对、原样转发结论并汇总进展，不自行研判或操作。"))

    def test_child_create_rejection_returns_child_op_on_the_same_tick(self):
        self.start_owner()
        self.gh.create_mode = 422
        self.reserve()
        self.core.tick()
        record = self.store.child_op("atomic")
        self.assertEqual(record["state"], "needs-human")
        self.assertIsNone(self.store.run("run-atomic"))
        callback = self.store.run(self.cb_id("child-op:atomic"))
        self.assertEqual((callback["task_id"], callback["session_id"], callback["state"]),
                         (self.root, "s1", "queued"))
        for expected in ("op: atomic", "kind: worktree_coder", "child: 未创建",
                         "title: [code] Fixture work", "run_id: run-atomic", "state: needs-human",
                         "child create rejected by GitHub (HTTP 422)",
                         self.store.task(self.root)["metadata"]["task_directory"]):
            self.assertIn(expected, callback["prompt"])
        self.assertTrue(callback["prompt"].endswith("只做机械核对、原样转发结论并汇总进展，不自行研判或操作。"))
        self.settle(callback["id"])
        self.core.tick()
        self.assertEqual(len(self.callbacks()), 1)
        self.assertEqual(self.store.events(), [])
        self.assertEqual(self.store.posts(), [])

    def test_needs_human_root_callback_does_not_recurse(self):
        self.start_owner()
        self.gh.create_mode = 422
        self.reserve()
        # A reserved callback cannot deliver to an Owner whose ownership changed.
        self.hub.sessions["s1"]["metadata"]["path"] = "/runs/moved-owner"
        self.core.tick()
        cb_id = self.cb_id("child-op:atomic")
        callback = self.store.run(cb_id)
        self.assertEqual((callback["task_id"], callback["state"]), (self.root, "needs-human"))
        self.assertEqual(callback["detail"], "session ownership changed")
        for _ in range(3):
            self.core.tick()
            self.assertEqual([run["id"] for run in self.callbacks()], [cb_id])
            self.assertEqual(self.store.run(cb_id), callback)
        self.assertIsNone(self.store.run(self.cb_id(cb_id)))
        self.assertEqual(self.store.posts(), [])

    def test_writer_wait_retains_created_child_identity_and_labels_without_failure_callback(self):
        self.start_owner()
        spec = child_dispatch("run-atomic")
        spec["spawn"]["directory"] = "/runs/owner"
        self.reserve(dispatch=spec, workspace="/home/fixture/soft/cocodb-worktrees/s2",
                     branch="amd-temp-vas-staging")
        writer = self.core.add_task("example/repo", 9, parent=self.root, kind="worktree_coder")
        self.core.dispatch(writer["id"], "existing-writer", "Other code", spawn=spec["spawn"])
        self.core.tick()
        record = self.store.child_op("atomic")
        self.assertEqual(record["state"], "waiting")
        self.assertIn("active worktree_coder run existing-writer owns directory", record["detail"])
        self.assertEqual((record["child"], record["github_issue_id"]),
                         ("example/repo#2", self.gh.issues[2]["id"]))
        expected = ["proj:soft", "branch:vas", "type:sa-dev"]
        self.assertEqual(self.gh.issues[2]["labels"], expected)
        self.assertEqual(record["labels"], {"attached": expected, "skipped": [],
                                            "error": "", "tries": 0})
        self.assertIsNone(self.store.run("run-atomic"))
        self.assertIsNone(self.store.run(self.cb_id("child-op:atomic")))
        self.settle("existing-writer")
        self.core.tick()
        resumed = self.store.child_op("atomic")
        self.assertEqual(resumed["state"], "done")
        self.assertEqual(resumed["child"], record["child"])
        self.assertEqual(resumed["labels"], record["labels"])
        self.assertEqual(self.store.run("run-atomic")["state"], "queued")
        self.assertIsNone(self.store.run(self.cb_id("child-op:atomic")))
        self.assertEqual(len(self.writes("/issues")), 1)

    def test_failed_attach_callback_reports_requested_child_even_without_dispatch(self):
        self.start_owner()
        self.gh.add_issue(2, "[adv] Advice")
        self.gh.link_mode = 422
        self.core.reserve_child(self.root, "attach", "advisor", child="example/repo#2")
        self.core.tick()
        record = self.store.child_op("attach")
        self.assertEqual(record["state"], "needs-human")
        self.assertIsNone(record.get("child"))
        callback = self.store.run(self.cb_id("child-op:attach"))
        self.assertEqual(callback["state"], "queued")
        for expected in ("kind: advisor", "child: example/repo#2", "title: 无", "run_id: 无"):
            self.assertIn(expected, callback["prompt"])

    def test_failed_manual_child_attach_returns_callback_to_bound_owner(self):
        self.start_owner()
        self.gh.add_issue(2, "[man] Existing session")
        self.gh.link_mode = 422
        self.core.reserve_child(self.root, "child-attach", "manual_attached", child="example/repo#2")
        self.core.tick()
        record = self.store.child_op("child-attach")
        self.assertEqual(record["state"], "needs-human")
        self.assertIsNone(record["request"]["dispatch"])
        self.assertIsNone(record.get("child"))
        self.assertEqual(self.store.task(self.root)["state"], "open")
        callback = self.store.run(self.cb_id("child-op:child-attach"))
        self.assertEqual((callback["task_id"], callback["session_id"], callback["state"]),
                         (self.root, self.store.origin(self.root)["session_id"], "queued"))
        for expected in ("op: child-attach", "kind: manual_attached", "child: example/repo#2",
                         "run_id: 无", "child parent link rejected by GitHub (HTTP 422)"):
            self.assertIn(expected, callback["prompt"])

    def test_nonbusy_callback_constraint_failure_is_warned(self):
        self.start_owner()
        self.start_child()
        self.settle("run-atomic")
        cb_id = self.cb_id("run-atomic")
        # Inject a local dispatch identity collision, not a busy input slot.
        self.store.conn.execute("UPDATE runs SET dispatch_local_id=? WHERE id=?",
                                (f"cocodb-v2-{cb_id}", "run-atomic"))
        with self.assertLogs("v2.handoff", level="WARNING") as captured:
            self.core.tick()
        self.assertEqual(captured.output, [
            f"WARNING:v2.handoff:callback {cb_id} constraint failure: "
            "UNIQUE constraint failed: runs.dispatch_local_id"])
        self.assertIsNone(self.store.run(cb_id))
        self.assertEqual(self.store.posts(), [])

    def test_callback_busy_constraints_are_silent_and_retried(self):
        self.start_owner()
        self.gh.create_mode = 422
        self.reserve()
        # Exercise both possible SQLite error messages independent of index order.
        for col in ("runs.task_id", "runs.session_id"):
            with self.subTest(col=col), patch.object(
                    self.core, "dispatch", side_effect=sqlite3.IntegrityError(f"UNIQUE constraint failed: {col}")):
                with self.assertNoLogs("v2.handoff", level="WARNING"):
                    self.core.tick()
                self.assertEqual(self.callbacks(), [])
                self.assertEqual(self.store.posts(), [])
        self.assertEqual(self.store.child_op("atomic")["state"], "needs-human")
        self.core.tick()
        self.assertEqual(self.store.run(self.cb_id("child-op:atomic"))["state"], "queued")

    def test_malformed_child_ops_cannot_starve_sibling_callback_or_run(self):
        self.start_owner()
        self.store.set_kv("github:child:malformed", {
            "op": "malformed", "state": "needs-human"})
        self.store.set_kv("github:child:missing-op", {
            "state": "needs-human", "request": {"parent": self.root}})
        self.store.set_kv("github:child:malformed-dispatch", {
            "op": "malformed-dispatch", "state": "needs-human", "detail": "Invalid dispatch",
            "request": {"parent": self.root, "dispatch": "invalid"}})
        self.reserve("failed")
        self.store.set_child("failed", state="needs-human", detail="Fixture failure")
        self.reserve("progress")
        with self.assertLogs("v2.handoff", level="WARNING") as captured:
            self.core.tick()
        self.assertEqual(len(captured.output), 3)
        for warning in captured.output:
            self.assertIn("callback reconciliation skipped:", warning)
        callback = self.store.run(self.cb_id("child-op:failed"))
        self.assertEqual((callback["task_id"], callback["session_id"], callback["state"]),
                         (self.root, "s1", "queued"))
        self.assertEqual(self.store.run("run-progress")["state"], "queued")

    def test_busy_owner_defers_both_callback_namespaces_without_busy_notice(self):
        self.start_owner(settled=False)
        self.start_child()
        self.settle("run-atomic")
        # The failed operation and the terminal run deliberately share a source
        # identifier; their callback namespaces must still be disjoint.
        self.gh.create_mode = 422
        self.reserve("run-atomic")
        with self.assertNoLogs("v2.handoff", level="WARNING"):
            for _ in range(3):
                self.core.tick()
                self.assertEqual(self.callbacks(), [])
                self.assertEqual(self.store.posts(), [])
        self.assertEqual(self.store.child_op("run-atomic")["state"], "needs-human")
        self.settle("owner")
        self.core.tick()
        run_cb, op_cb = self.cb_id("run-atomic"), self.cb_id("child-op:run-atomic")
        self.assertEqual(self.store.run(run_cb)["state"], "queued")
        self.assertIsNone(self.store.run(op_cb))
        self.settle(run_cb)
        self.core.tick()
        self.assertEqual(self.store.run(op_cb)["state"], "queued")
        self.assertEqual([run["id"] for run in self.callbacks()], [run_cb, op_cb])
        self.assertEqual(self.store.events(), [])
        self.assertEqual(self.store.posts(), [])

    def test_human_input_takes_priority_over_eligible_callback_on_same_tick(self):
        self.start_owner()
        self.start_child()
        self.settle("run-atomic")
        event = {"repo": "example/repo", "number": 1, "key": "comment:42", "kind": "comment",
                 "actor": "oodavy41", "issue_state": "open", "body": "Please prioritize this",
                 "raw": {"id": 42}}
        self.store.record_event(event)
        human_id = hashlib.sha256(f"{self.root}:{event['key']}".encode()).hexdigest()[:32]
        cb_id = self.cb_id("run-atomic")
        self.core.tick()
        self.assertEqual(self.store.run(human_id)["state"], "queued")
        self.assertIsNone(self.store.run(cb_id))
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertEqual(self.store.posts(), [])
        self.github.reserve_post("reply-" + human_id, self.root, "Human answer")
        self.settle(human_id)
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertEqual(self.store.run(cb_id)["state"], "queued")
        self.assertFalse(any(post["op"].startswith("sys-busy-") for post in self.store.posts()))

    def test_child_closed_before_reconciliation_is_not_returned(self):
        self.start_owner()
        child = self.start_child()
        self.settle("run-atomic")
        self.core.close(child["id"], facts={"published": True})
        self.core.tick()
        self.assertEqual(self.store.task(child["id"])["state"], "closed")
        self.assertEqual(self.store.run("run-atomic")["state"], "settled")
        self.assertEqual(self.callbacks(), [])

    def test_advisor_terminal_runs_are_not_returned(self):
        self.start_owner()
        child = self.core.add_task("example/repo", 2, parent=self.root, kind="advisor", title="Advice")
        self.gh.add_issue(2, child["title"])
        spec = child_dispatch("advisor")
        self.core.dispatch(child["id"], "advisor", spec["prompt"], spawn={**spec["spawn"], "agent": "agy"})
        self.core.tick()
        self.settle("advisor")
        self.core.tick()
        self.assertEqual(self.callbacks(), [])
        self.core.dispatch(child["id"], "advisor-next", "More advice")
        self.store.set_run("advisor-next", state="needs-human", detail="Unconfirmed")
        self.core.tick()
        self.assertEqual(self.callbacks(), [])

    def prepare_terminal_records(self):
        child = self.core.add_task("example/repo", 2, parent=self.root, kind="worktree_coder", title="Work")
        self.gh.add_issue(2, child["title"])
        self.core.dispatch(child["id"], "terminal", "Work", spawn=child_dispatch("terminal")["spawn"])
        self.store.set_run("terminal", state="settled")
        self.reserve("failed")
        self.store.set_child("failed", state="needs-human", detail="Fixture failure")
        return child

    def test_closed_root_excludes_both_terminal_records(self):
        self.start_owner()
        self.prepare_terminal_records()
        self.core.close(self.root)
        self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "closed")
        self.assertEqual(self.callbacks(), [])

    def test_parked_root_excludes_both_terminal_records(self):
        self.start_owner()
        self.prepare_terminal_records()
        self.core.park(self.root)
        self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "parked")
        self.assertEqual(self.callbacks(), [])

    def test_unbound_open_root_excludes_both_terminal_records(self):
        self.prepare_terminal_records()
        self.core.tick()
        self.assertEqual(self.callbacks(), [])  # no origin yet
        self.core.dispatch(self.root, "owner", "Remit", spawn=child_dispatch("owner")["spawn"])
        self.store.set_run("owner", state="settled")
        self.core.tick()
        self.assertIsNone(self.store.origin(self.root)["session_id"])
        self.assertEqual(self.callbacks(), [])  # origin exists, but not bound

    def test_missing_callback_facts_are_reported_as_unknown(self):
        self.start_owner()
        child = self.prepare_terminal_records()
        self.store.set_task(child["id"], metadata={})
        self.core.tick()
        callback = self.store.run(self.cb_id("terminal"))
        for expected in ("detail: 无", "outbound_posts:\n无", "task_directory: 无"):
            self.assertIn(expected, callback["prompt"])


class OwnerInstructionTests(S2Fixture):
    use_context = True

    def test_owner_prompt_budget_and_router_only(self):
        rules = OWNER_PROMPT.read_text(encoding="utf-8")
        self.assertLessEqual(len(rules.encode("utf-8")), 1100)
        for required in ("v4f", "2500", "前台 v4f Owner 只转发信息", "原子 child-create 建派",
                         "派完即结束本轮等回流汇总",
                         "禁技术分析、技术决策、根因归因、方案取舍、业务裁决",
                         "禁 SSH、板卡/宿主机操作及环境变更、跑分析排查脚本、读写业务代码",
                         "修改已派子单文件、前台短 delegate 试探干活",
                         "验收只机械核对产物文件存在、状态标签自洽、无空回",
                         "需派子单或超 1 分钟先 ack 再 reply，短答直接 reply"):
            self.assertIn(required, rules)

    def test_owner_post_instruction_uses_one_atomic_command_and_reply_last(self):
        for ack in (False, True):
            with self.subTest(ack=ack):
                instruction = self.core._owner_post_instruction(self.root, "fixture", ack=ack,
                                                                target="example/repo#2")
                self.assertIn("子 Issue 原子建派（免凭据，正文与 prompt 先写文件再引用）", instruction)
                atomic = [line for line in instruction.splitlines() if " child-create " in line]
                self.assertEqual(len(atomic), 1)
                self.assertTrue(atomic[0].endswith(
                    " child-create example/repo#1 --op child-<key> "
                    "--kind <worktree_coder|host_ops|cross_reviewer> --title <标题> --body-file <路径> "
                    "--run-id <key> --delegate-result-file <resolve结果文件> "
                    "--machine <machine> --directory <绝对目录> --prompt-file <路径>"))
                self.assertNotIn("--spawn-json", instruction)
                self.assertNotIn(" dispatch ", instruction)
                if ack:
                    self.assertIn("若需派子单或预计超过 1 分钟：先在 1 分钟内把计划", instruction)
                    self.assertLess(instruction.index("--op ack-"), instruction.index("--op reply-"))
                else:
                    self.assertNotIn("--op ack-", instruction)
                reply = self.core._owner_post_instruction(self.root, "fixture", target="example/repo#2",
                                                           reply_only=True)
                self.assertEqual(instruction.splitlines()[-1], reply.splitlines()[-1])
                self.assertIn("--op reply-fixture", instruction.splitlines()[-1])
                for forbidden in ("原子建派", "ack-", "child-create", "dispatch"):
                    self.assertNotIn(forbidden, reply)
