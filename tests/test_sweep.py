import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock
from datetime import datetime, timedelta, timezone

from bridge import cli, journal, message, poll, review


class SweepTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.db"
        self.hold = Path(self.temp.name) / "hold.json"
        env = mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(Path(self.temp.name) / "key"),
            "COCODB_HUMAN": "owner", "COCODB_PROJECT_ORG": "org", "COCODB_PROJECT_NUMBER": "3"})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        self.comments = {7: [], 11: [], 12: []}
        self.updated = datetime.now(timezone.utc).isoformat()
        self.sent = []
        self.project = {}
        self.edits = []
        self.broken_issue = None
        self.broken_project = None

    def add(self, number, key):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO work_items (task_ref,work_item_id,logical_key,issue_number,title,created_at) "
                         "VALUES (?,?,?,?,?,?)", ("a/b#7", f"issue:{number}", key, number, key, 1))

    def runner(self, command, **kwargs):
        if "--method" in command:
            self.sent.append(json.loads(kwargs["input"])["body"])
            value = {"id": 100 + len(self.sent)}
        else:
            endpoint = command[2]
            number = int(endpoint.split("/")[4])
            value = [self.comments[number]] if endpoint.endswith("/comments") else {
                "state": "open", "updated_at": self.updated}
        return mock.Mock(returncode=0, stdout=json.dumps(value))

    def command(self, number, ident, text):
        stamp = datetime.now(timezone.utc).isoformat()
        self.comments[number].append({"id": ident, "body": text,
            "user": {"login": "owner", "type": "User"},
            "created_at": stamp, "updated_at": stamp})

    def native_result(self, number, role="owner", kind="brief", confirmed=True):
        sender = mock.Mock(return_value=str(200 + number))
        if not confirmed:
            sender.side_effect = RuntimeError("uncertain delivery")
        return message.send(self.path, "a/b", number, role, kind, "成果已交付", sender=sender)

    def project_runner(self, command, **kwargs):
        if command[1] == "api":
            if command[2] == f"repos/a/b/issues/{self.broken_issue}":
                raise RuntimeError("issue unavailable")
            return self.runner(command, **kwargs)
        if "item-list" in command:
            value = {"items": list(self.project.values())}
        elif "item-add" in command:
            number = int(command[command.index("--url") + 1].rsplit("/", 1)[1])
            value = {"id": str(number), "content": {"number": number, "repository": "a/b"}}
            self.project[number] = value
        elif "field-list" in command:
            value = {"fields": [
                {"name": "Status", "id": "status", "options": [
                    {"name": name, "id": name} for name in ("In Progress", "Paused")]},
                {"name": "WaitingOn", "id": "waitingOn"},
                {"name": "NextAction", "id": "nextAction"}]}
        elif "view" in command:
            value = {"id": "PROJECT"}
        elif "item-edit" in command:
            number = int(command[command.index("--id") + 1])
            if number == self.broken_project:
                raise RuntimeError("project unavailable")
            field = command[command.index("--field-id") + 1]
            flag = "--text" if "--text" in command else "--single-select-option-id"
            value = command[command.index(flag) + 1]
            self.project[number][field] = value
            self.edits.append((number, field, value))
            value = {}
        else:
            self.fail(f"unexpected command: {command}")
        return mock.Mock(returncode=0, stdout=json.dumps(value))

    def test_sweep_finds_native_result_without_work_items_or_pending(self):
        self.native_result(7)
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(result, [{"repo": "a/b", "issue": 7, "events": []}])
        self.assertEqual(self.edits, [(7, "status", "In Progress"),
            (7, "waitingOn", "人类"), (7, "nextAction", "审阅成果")])
        self.assertEqual(self.sent, [])
        with journal.connect(self.path) as conn:
            for table in ("work_items", "operations", "project_pending"):
                self.assertEqual(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)

    def test_native_sweep_is_idempotent_and_repairs_field_drift(self):
        self.native_result(7)
        poll.sweep(self.path, runner=self.project_runner)
        self.edits.clear()
        poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(self.edits, [])
        self.project[7]["nextAction"] = "旧值"
        poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(self.edits, [(7, "nextAction", "审阅成果")])
        self.assertEqual(self.sent, [])

    def test_native_sweep_already_correct_project_never_writes(self):
        self.native_result(7)
        self.project[7] = {"id": "7", "content": {"number": 7, "repository": "a/b"},
            "status": "In Progress", "waitingOn": "人类", "nextAction": "审阅成果"}
        # The same Issue is discovered through two sources, but polled once.
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO project_pending VALUES ('a/b',7,'previous failure')")
        self.assertEqual(len(poll.sweep(self.path, runner=self.project_runner)), 1)
        self.assertEqual(self.edits, [])
        self.assertEqual(self.sent, [])
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM project_pending").fetchone())

    def test_native_sweep_excludes_unconfirmed_and_other_messages(self):
        self.native_result(7, confirmed=False)
        self.native_result(11, role="worker")
        self.native_result(12, kind="discussion")
        self.assertEqual(poll.sweep(self.path, runner=self.project_runner), [])
        self.assertEqual(self.project, {})

    def test_native_sweep_isolates_issue_read_failure(self):
        self.native_result(7)
        self.native_result(11)
        self.broken_issue = 7
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(result[0]["error"], "issue unavailable")
        self.assertEqual(result[1], {"repo": "a/b", "issue": 11, "events": []})
        self.assertEqual(self.project[11]["waitingOn"], "人类")

    def test_native_sweep_reports_project_failure_and_retries(self):
        self.native_result(7)
        self.native_result(11)
        self.broken_project = 7
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(result[0]["error"], "project unavailable")
        self.assertNotIn("error", result[1])
        self.assertEqual(self.project[11]["waitingOn"], "人类")
        self.broken_project = None
        self.edits.clear()
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertTrue(all("error" not in row for row in result))
        self.assertEqual({number for number, _, _ in self.edits}, {7})
        self.assertEqual(self.sent, [])

    def test_native_stale_sweep_posts_only_one_comment(self):
        self.native_result(7)
        self.updated = (datetime.now(timezone.utc) - timedelta(days=16)).isoformat()
        poll.sweep(self.path, runner=self.project_runner)
        self.edits.clear()
        poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(self.project[7]["status"], "Paused")
        self.assertEqual(self.edits, [])
        self.assertEqual(len(self.sent), 1)

    def test_native_result_keeps_hold_and_live_operation_priority(self):
        self.native_result(7)
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                         ("op", "slot", "a/b#7", "issue:11", 1, "running", "x", "m", 1, 1))
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "Worker")
            self.assertIsNone(sync.call_args.kwargs["next_action"])
            journal.set_hold(self.path, "a/b#7", "issue:11", True, 1, "park")
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "人类")
            self.assertEqual(sync.call_args.kwargs["status"], "Paused")

    def test_reverse_lookup_parent_and_child_hold(self):
        self.add(11, "one")
        self.add(12, "two")
        self.command(7, 1, "@cocoDB-bot /agent park")
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            events = poll.poll_commands(self.path, "a/b", 7, hold_file=self.hold, runner=self.runner)
        self.assertEqual(events[0]["work_items"], ["issue:11", "issue:12"])
        with journal.connect(self.path) as conn:
            self.assertEqual([row[0] for row in conn.execute("SELECT held FROM holds ORDER BY work_item_id")], [1, 1])
        self.assertEqual(json.loads(self.hold.read_text())["held_threads"], ["a/b#11", "a/b#12"])
        self.command(11, 2, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            poll.poll_commands(self.path, "a/b", 11, hold_file=self.hold, runner=self.runner)
        with journal.connect(self.path) as conn:
            self.assertEqual([row[0] for row in conn.execute("SELECT held FROM holds ORDER BY work_item_id")], [0, 1])
        self.assertEqual(cli.parser().parse_args(["poll-commands", "--repo", "a/b", "--issue", "11"]).task, None)

    def test_project_overwrites_and_retry_after_cursor(self):
        self.add(11, "one")
        self.command(11, 1, "@cocoDB-bot /agent park")
        with mock.patch("bridge.issue_tree.project_sync", side_effect=RuntimeError("offline")):
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT issue FROM project_pending").fetchone()[0], 11)
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            self.assertEqual(poll.poll_commands(self.path, "a/b", 11, runner=self.runner), [])
        self.assertEqual(sync.call_args.kwargs["status"], "Paused")
        self.assertEqual(sync.call_args.kwargs["waiting_on"], "人类")
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM project_pending").fetchone())

    def test_stale_once_and_human_reply_restores_without_hold(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                         ("op", "slot", "a/b#7", "issue:11", 1, "completed", "x", "m", 1, 1))
        self.updated = (datetime.now(timezone.utc) - timedelta(days=16)).isoformat()
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["status"], "Paused")
            self.assertEqual(len(self.sent), 1)
            self.assertTrue(message.verify(self.sent[0])["valid"])
            self.command(11, 2, "回复")
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["status"], "In Progress")
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM stale_issues").fetchone())
            self.assertIsNone(conn.execute("SELECT * FROM holds").fetchone())

    def test_sweep_isolates_issues(self):
        self.add(11, "one")
        self.add(12, "two")
        with mock.patch("bridge.issue_tree.api", return_value={"state": "open"}), \
             mock.patch("bridge.poll.poll_commands", side_effect=[[], RuntimeError("broken"), []]):
            result = poll.sweep(self.path)
        self.assertEqual(len(result), 3)
        self.assertEqual(sum("error" in row for row in result), 1)

    def test_sweep_skips_closed_issue(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO project_pending VALUES (?,?,?)", ("a/b", 11, "offline"))
        with mock.patch("bridge.issue_tree.api", side_effect=lambda endpoint, **_: {
                "state": "closed" if endpoint.endswith("/11") else "open"}), \
             mock.patch("bridge.poll.poll_commands", return_value=[]) as run:
            result = poll.sweep(self.path)
        self.assertEqual(result[1]["status"], "closed")
        self.assertEqual(run.call_count, 1)
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM project_pending").fetchone())

    def test_sweep_reminds_owner_of_unregistered_delivery_once(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                         ("op", "slot", "a/b#7", "issue:11", 1, "completed", "x", "m", 1, 1))
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            first = poll.sweep(self.path, runner=self.project_runner)
            # The delivery is on #11; the parent #7 only lists the same work item.
            self.assertNotIn("finish", first[0])
            self.assertEqual(first[1]["finish"]["status"], "sent")
            self.assertEqual(len(self.sent), 1)
            self.assertEqual(message.verify(self.sent[0])["role"], "owner")
            self.assertIn("未登记结果", self.sent[0])
            # The reminder is not repeated every hour.
            second = poll.sweep(self.path, runner=self.project_runner)
            self.assertEqual(second[1]["finish"]["status"], "already")
            self.assertEqual(len(self.sent), 1)

    def test_sweep_does_not_remind_before_delivery_live_worker_or_hold(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                         ("op", "slot", "a/b#7", "issue:11", 1, "running", "x", "m", 1, 1))
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            self.assertNotIn("finish", poll.sweep(self.path, runner=self.project_runner)[1])
            self.assertEqual(self.sent, [])
            # The worker delivered, but the issue is parked: its result is not the Owner's to close.
            with journal.connect(self.path, write=True) as conn:
                conn.execute("UPDATE operations SET state='completed' WHERE operation_id='op'")
            journal.set_hold(self.path, "a/b#7", "issue:11", True, 1, "park")
            self.assertNotIn("finish", poll.sweep(self.path, runner=self.project_runner)[1])
            self.assertEqual(self.sent, [])

    def test_sweep_does_not_remind_after_result_registered(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,created_at,updated_at,outcome) "
                         "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                         ("op", "slot", "a/b#7", "issue:11", 1, "completed", "x", "m", 1, 1,
                          "result_received"))
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            self.assertNotIn("finish", poll.sweep(self.path, runner=self.project_runner)[1])
        self.assertEqual(self.sent, [])

    def test_a_retried_and_closed_attempt_is_not_reminded(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            for attempt, state, outcome in ((1, "completed", None), (2, "completed", "result_received")):
                conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,"
                             "state,request_fingerprint,machine_id,created_at,updated_at,outcome) "
                             "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                             (f"op{attempt}", "slot", "a/b#7", "issue:11", attempt, state,
                              "x", "m", 1, 1, outcome))
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            self.assertNotIn("finish", poll.sweep(self.path, runner=self.project_runner)[1])
        self.assertEqual(self.sent, [])

class SweepReviewTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.db"
        env = mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(Path(self.temp.name) / "key"),
            "COCODB_HUMAN": "owner", "COCODB_CONTRACT_REF": "https://example.test/WORKFLOW.md"})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        journal.connect(self.path, write=True).close()
        self.client = mock.Mock()
        self.review_dir = Path(self.temp.name) / "review"

    def sweep(self, pulls, **kwargs):
        with mock.patch("bridge.review.pages", return_value=[{"number": number} for number in pulls]):
            return poll.sweep_reviews(self.path, "a/b", "/clone", "machine-1",
                                      client=self.client, **kwargs)

    def record(self, pr, **fields):
        return mock.patch("bridge.review.record", return_value={
            "state": "planned", "reviewer": "sol61", "round": 1, "review_path": None, **fields})

    def plan(self, pr, state="planned", review_path=None):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT OR REPLACE INTO reviews (repo,pr,task_ref,work_item_id,state,round,"
                "blocked,reviewer,review_path,reviewed_head,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                ("a/b", pr, "a/b#1", f"review:{pr}:r1:x", state, 1, 0, "sol61",
                 str(review_path) if review_path else None, "abc", 1, 1))

    def test_unplanned_pull_is_prepared_then_dispatched(self):
        with mock.patch("bridge.review.prepare",
                        side_effect=lambda *a, **k: (self.plan(10), {"status": "planned"})[1]) as prepare, \
             mock.patch("bridge.review.dispatch_review",
                        side_effect=lambda *a, **k: (self.plan(10, "dispatched"),
                                                     {"status": "dispatched"})[1]) as dispatch:
            result = self.sweep([10])
        self.assertEqual(result["reviews"][0]["status"], "dispatched")
        self.assertEqual(result["reviews"][0]["reviewer"], "sol61")
        self.assertEqual(prepare.call_args.kwargs["repository_root"], "/clone")
        self.assertEqual(dispatch.call_args.args[3], self.client)

    def test_finished_reviewer_is_applied_but_a_running_one_is_left(self):
        self.plan(10, "dispatched")
        with mock.patch("bridge.review.apply_review", return_value={"state": "approved"}) as apply:
            result = self.sweep([10])
        self.assertEqual(result["reviews"][0]["status"], "dispatched")
        apply.assert_not_called()
        written = self.review_dir / "review.md"
        written.parent.mkdir(parents=True, exist_ok=True)
        written.write_text("- 结论：通过\n")
        self.plan(10, "dispatched", written)
        with mock.patch("bridge.review.apply_review",
                        side_effect=lambda *a, **k: (self.plan(10, "approved"), {"state": "approved"})[1]), \
             mock.patch("bridge.review.finish",
                        side_effect=lambda *a, **k: (self.plan(10, "merged"), None)[1]):
            result = self.sweep([10])
        self.assertEqual(result["reviews"][0]["status"], "merged")

    def test_approved_review_is_merged_and_a_blocked_one_is_not(self):
        self.plan(10, "approved")
        with mock.patch("bridge.review.finish",
                        side_effect=lambda *a, **k: (self.plan(10, "merged"), None)[1]) as finish:
            result = self.sweep([10])
        self.assertEqual(result["reviews"][0]["status"], "merged")
        finish.assert_called_once()
        self.plan(11, "blocked")
        with mock.patch("bridge.review.finish") as finish:
            result = self.sweep([11])
        self.assertEqual(result["reviews"][0]["status"], "blocked")
        finish.assert_not_called()

    def test_a_moved_head_is_reported_blocked_not_merged(self):
        self.plan(10, "approved")
        with mock.patch("bridge.review.finish", side_effect=review.Blocked("PR 的提交已不同于被审阅的提交")), \
             mock.patch("bridge.review.merge") as merge:
            result = self.sweep([10])
        self.assertEqual(result["reviews"][0]["status"], "blocked")
        merge.assert_not_called()

    def test_blocked_pull_and_a_failing_pull_do_not_stop_the_others(self):
        with mock.patch("bridge.review.prepare",
                        side_effect=[review.Blocked("无法判定作者族"),
                                     (self.plan(11), {"status": "planned"})[1]]), \
             mock.patch("bridge.review.dispatch_review", side_effect=RuntimeError("HAPI down")):
            result = self.sweep([10, 11])
        self.assertEqual([item["status"] for item in result["reviews"]], ["blocked", "failed"])

    def test_missing_machine_hapi_or_repo_skips_without_github(self):
        with mock.patch("bridge.review.pages") as pages:
            self.assertEqual(poll.sweep_reviews(self.path, "a/b", "/c", "")["reason"], "machine")
            self.assertEqual(poll.sweep_reviews(self.path, "bad", "/c", "m", client=self.client)["reason"], "repo")
            self.assertEqual(poll.sweep_reviews(self.path, "a/b", "/c", "m", client=None)["reason"], "hapi")
        pages.assert_not_called()

    def test_github_listing_failure_is_reported_not_raised(self):
        with mock.patch("bridge.review.pages", side_effect=RuntimeError("502")):
            result = poll.sweep_reviews(self.path, "a/b", "/clone", "machine-1", client=self.client)
        self.assertEqual(result["status"], "failed")
