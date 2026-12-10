"""Offline delivery contracts at the event, native-run and GitHub boundaries."""
import hashlib
from pathlib import Path
import shlex
import tempfile
import unittest
from unittest.mock import Mock, patch

from v2.controller import Controller
from v2.github_sync import GhError, GithubSync, USAGE_MARKER
from v2.handoff import notice
from v2.hapi_client import HapiClient
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub
from v2.usage import with_footer


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.store = Store(self.path / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.hub, self.gh = FakeHub(self.clock), FakeGh()
        self.usage_reader = Mock(return_value={})
        self.github = GithubSync(self.store, self.gh, self.usage_reader)
        self.spawn = {"machine": "m1", "agent": "codex", "model": "fixture", "effort": "high"}
        self.core = Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                               task_root=self.path / "tasks", owner_spawn=self.spawn, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.gh.add_issue(1, "Root")

    def child(self, kind="worktree_coder"):
        task = self.core.add_task("example/repo", 2, parent=self.root, kind=kind, title="Child")
        self.gh.add_issue(2, task["title"])
        return task["id"]

    def start_owner(self):
        self.core.dispatch(self.root, "owner", "Initial work",
                           spawn={**self.spawn, "directory": str(self.path / "owner")})
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "queued")

    def settle(self, key):
        run = self.store.run(key)
        self.hub.invoke(run["session_id"], run["dispatch_local_id"])
        self.hub.end(run["session_id"])
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.assertEqual(self.store.run(key)["state"], "settled")

    def record(self, number=1, ident=42, *, kind="comment", body="Follow up"):
        event = {"repo": "example/repo", "number": number, "key": f"{kind}:{ident}",
                 "kind": kind, "actor": "oodavy41", "issue_state": "open", "body": body,
                 "raw": {"id": ident}}
        self.assertTrue(self.store.record_event(event))
        return hashlib.sha256(f"example/repo#{number}:{event['key']}".encode()).hexdigest()[:32]

    def comment_posts(self):
        return [call for call in self.gh.calls if call[0] == "POST" and call[1].endswith("/comments")]

    def assert_busy_followup(self, number, *, body="Follow up"):
        self.start_owner()
        key = self.record(number, body=body)
        op = f"sys-busy-{key}"
        with patch.object(self.github, "reserve_post", wraps=self.github.reserve_post) as reserve:
            for repos in (("example/repo",), (), (), (), ()):
                self.core.tick(repos)
                self.assertEqual(self.store.events()[0]["state"], "waiting")
                self.assertIsNone(self.store.run(key))
            self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/comments/42/reactions", "eyes")])
            reserve.assert_called_once()
        post = self.store.post(op)
        self.assertEqual((post["task_id"], post["target"], post["state"]),
                         (self.root, f"example/repo#{number}", "posted"))
        self.assertEqual(post["body"], "Owner 正在处理上一条输入，本条已排队，结束后自动送达。"
                                      f"\n\n<!-- cocodb:v2 op={op} -->")
        self.assertNotIn(USAGE_MARKER, post["body"])
        self.assertEqual(self.comment_posts(), [("POST", f"repos/example/repo/issues/{number}/comments",
                                                 {"body": post["body"]})])
        self.usage_reader.assert_not_called()

        self.settle("owner")
        self.core.tick()
        run = self.store.run(key)
        self.assertEqual((run["task_id"], run["session_id"], run["state"]), (self.root, "s1", "queued"))
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertEqual(len(self.gh.reactions), 1)
        self.assertEqual(len(self.comment_posts()), 1)
        self.usage_reader.assert_not_called()
        return run

    def test_busy_owner_followup_one_reaction_and_notice(self):
        self.assert_busy_followup(1)

    def test_busy_child_comment_targets_child_but_dispatches_owner(self):
        self.child()
        self.assert_busy_followup(2)

    def test_busy_closed_advisor_quote_is_queued_for_owner(self):
        self.gh.add_comment(1, "Advice.\n<!-- advisor=neon backend=agy session=old status=closed -->", ident=19)
        run = self.assert_busy_followup(1, body="> Advice.\n\nWhy?")
        self.assertIn("Closed advisor generation", run["prompt"])

    def test_admission_retry_reacts_once_after_dispatch_failure(self):
        self.gh.add_issue(3, "New request")
        key = self.record(3, kind="issue", body="Please handle this")
        with patch.object(self.core, "dispatch", side_effect=OSError("reservation interrupted")):
            with self.assertLogs("v2.controller", level="WARNING"):
                self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertTrue(self.store.events()[0]["payload"].get("acknowledged"))
        self.assertIsNone(self.store.origin("example/repo#3"))
        self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/3/reactions", "eyes")])

        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.origin("example/repo#3")["id"], key)
        self.assertEqual(self.store.run(key)["state"], "queued")
        self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/3/reactions", "eyes")])

    def test_quoted_followup_retries_reaction_after_comments_read_failure(self):
        self.start_owner()
        self.settle("owner")
        self.gh.add_comment(1, "Advice.\n<!-- advisor=neon backend=agy session=old status=closed -->", ident=19)
        key = self.record(body="> Advice.\n\nWhy?")
        original = self.gh.request
        fail_comments = True

        def request(method, path, body=None):
            nonlocal fail_comments
            if fail_comments and method == "GET" and path.startswith("repos/example/repo/issues/1/comments?"):
                fail_comments = False
                raise GhError("fixture comments read failure")
            return original(method, path, body)

        with patch.object(self.gh, "request", side_effect=request):
            with self.assertLogs("v2.controller", level="WARNING"):
                self.core.tick()
            event = self.store.events()[0]
            self.assertEqual(event["state"], "waiting")
            self.assertIn("GhError: fixture comments read failure", event["detail"])
            self.assertFalse(event["payload"].get("acknowledged"))
            self.assertEqual(self.gh.reactions, [])
            self.assertIsNone(self.store.run(key))

            self.core.tick()
            self.assertEqual(self.store.run(key)["state"], "queued")
            self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/comments/42/reactions", "eyes")])
            self.assertTrue(self.store.events()[0]["payload"].get("acknowledged"))
            for _ in range(3):
                self.core.tick()
            self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/comments/42/reactions", "eyes")])

    def test_unbound_owner_retries_reaction_after_binding(self):
        self.core.dispatch(self.root, "owner", "Initial work",
                           spawn={**self.spawn, "directory": str(self.path / "owner")})
        self.core.park(self.root)
        key = self.record()
        self.core.tick()
        event = self.store.events()[0]
        self.assertEqual(event["state"], "waiting")
        self.assertEqual(event["detail"], "waiting for the existing Owner/advisor binding")
        self.assertFalse(event["payload"].get("acknowledged"))
        self.assertIsNone(self.store.origin(self.root)["session_id"])
        self.assertEqual(self.gh.reactions, [])

        self.store.set_task(self.root, state="open")
        self.core.tick()
        self.assertEqual(self.store.origin(self.root)["session_id"], "s1")
        self.assertEqual(self.gh.reactions, [])
        self.settle("owner")
        self.core.tick()
        self.assertEqual(self.store.run(key)["state"], "queued")
        self.assertTrue(self.store.events()[0]["payload"].get("acknowledged"))
        self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/comments/42/reactions", "eyes")])
        for _ in range(3):
            self.core.tick()
        self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/comments/42/reactions", "eyes")])

    def test_admission_reaction_persists_across_store_reopen(self):
        self.start_owner()
        self.settle("owner")
        key = self.record()
        # Restart between the receipt and any dispatch or event-state advancement.
        self.core._acknowledge(self.store.events()[0]["payload"])
        self.assertEqual(self.store.events()[0]["state"], "pending")
        self.assertIsNone(self.store.run(key))
        self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/comments/42/reactions", "eyes")])
        self.store.close()
        self.store = Store(self.path / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.github = GithubSync(self.store, self.gh, self.usage_reader)
        self.core = Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                               task_root=self.path / "tasks", owner_spawn=self.spawn, project_roots_strict=False)
        self.assertTrue(self.store.events()[0]["payload"].get("acknowledged"))
        for _ in range(3):
            self.core.tick()
        self.assertEqual(self.store.run(key)["state"], "queued")
        self.assertEqual(self.gh.reactions, [("repos/example/repo/issues/comments/42/reactions", "eyes")])

    def followup(self, number=1):
        self.start_owner()
        self.settle("owner")
        key = self.record(number)
        self.core.tick()
        self.assertEqual(self.store.run(key)["state"], "queued")
        self.settle(key)
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        return key

    def reply_path(self, owner, key):
        return Path(self.store.task(owner)["metadata"]["task_directory"]) / "runs" / f"reply-{key}.md"

    def assert_pickup(self, owner, key, number, *, text="Substantive answer", encoding="utf-8"):
        op = f"reply-{key}"
        self.assertIsNone(self.store.post(op))
        self.reply_path(owner, key).write_text(text, encoding=encoding)
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertEqual(self.store.events()[0]["detail"], f"dispatch settled: {op} picked up; awaiting publication")
        self.assertEqual(self.store.events()[0]["task_id"], owner)
        self.assertIsNone(self.store.run(f"nudge-{key}"))
        post = self.store.post(op)
        self.assertIsNotNone(post)
        self.assertEqual((post["state"], post["task_id"], post["target"]),
                         ("posted", owner, f"example/repo#{number}"))
        self.assertTrue(post["body"].startswith(text + "\n"))
        self.assertIn(USAGE_MARKER, post["body"])
        self.usage_reader.assert_called()
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertEqual(self.store.events()[0]["detail"], f"dispatch settled: {op} posted")
        self.assertIsNone(self.store.run(f"nudge-{key}"))
        self.assertEqual(self.comment_posts(), [("POST", f"repos/example/repo/issues/{number}/comments",
                                                 {"body": post["body"]})])

    def test_settled_root_admission_picks_up_answer_file(self):
        self.gh.add_issue(3, "New request")
        key = self.record(3, kind="issue")
        self.core.tick()
        self.settle(key)
        self.assert_pickup("example/repo#3", key, 3)

    def test_settled_child_comment_picks_up_owner_answer_to_child_issue(self):
        self.child()
        key = self.followup(2)
        self.assert_pickup(self.root, key, 2)

    def test_settled_advisor_child_run_is_exempt_from_delivery_gate(self):
        self.start_owner()
        self.settle("owner")
        child = self.child(kind="advisor")
        self.core.dispatch(child, "advisor", "Advice",
                           spawn={**self.spawn, "agent": "agy", "directory": str(self.path / "advisor")})
        self.core.tick()
        self.settle("advisor")
        self.gh.add_comment(1, "Advice.\n<!-- advisor=neon backend=agy session=s2 -->", ident=19)
        key = self.record(body="> Advice.\n\nWhy?")
        self.core.tick()
        self.assertEqual(self.store.run(key)["task_id"], child)
        self.settle(key)
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertEqual(self.store.events()[0]["task_id"], child)
        self.assertIsNone(self.store.run(f"nudge-{key}"))
        self.assertEqual(self.store.posts(), [])

    def assert_one_nudge(self, key):
        self.assertEqual([r["id"] for r in self.store.runs() if r["id"].startswith("nudge-")], [f"nudge-{key}"])

    def test_reply_only_owner_post_instruction(self):
        key = "fixture"
        prompt = self.core._owner_post_instruction(self.root, key, reply_only=True)
        self.assertTrue(prompt.startswith("将面向用户的实质答复写入"))
        self.assertIn("无需读取凭据", prompt)
        self.assertEqual(prompt.count("cd "), 1)
        for forbidden in ("原子建派", "ack-", "child-create", "dispatch"):
            self.assertNotIn(forbidden, prompt)

    def assert_nudge(self, key, number=1, *, advance=True):
        nudge_id = f"nudge-{key}"
        if advance:
            self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertEqual(self.store.events()[0]["detail"], f"delivery nudge reserved: {nudge_id}")
        nudge = self.store.run(nudge_id)
        self.assertIsNotNone(nudge)
        self.assertEqual((nudge["task_id"], nudge["session_id"], nudge["state"]), (self.root, "s1", "queued"))
        for forbidden in ("原子建派", "ack-", "child-create", "dispatch"):
            self.assertNotIn(forbidden, nudge["prompt"])
        command = nudge["prompt"].splitlines()[-1]
        self.assertEqual(command, self.store.run(key)["prompt"].splitlines()[-1])
        args = ["--db", str(self.path / "ledger.sqlite"), "post", self.root, "--op", f"reply-{key}",
                "--body-file", str(self.reply_path(self.root, key))]
        if number != 1:
            args += ["--target", f"example/repo#{number}"]
        argv = shlex.split(command)
        self.assertEqual(argv[argv.index("v2.cli") + 1:], args)
        for _ in range(3):
            self.core.tick()
            self.assertEqual(self.store.events()[0]["state"], "waiting")
            self.assertIsNone(self.store.post(f"reply-{key}"))
            self.assertIsNone(self.store.post(f"sys-noreply-{key}"))
        self.assert_one_nudge(key)
        return nudge_id

    def assert_rejected_contents(self, body, *, marker=False):
        key = self.followup()
        self.reply_path(self.root, key).write_bytes(body)
        if marker:
            with self.assertLogs("v2.handoff", level="WARNING"):
                self.assert_nudge(key)
        else:
            self.assert_nudge(key)

    def test_empty_reply_file_nudges(self):
        self.assert_rejected_contents(b"")

    def test_whitespace_reply_file_nudges(self):
        self.assert_rejected_contents(b" \n\t")

    def test_bom_only_reply_file_nudges(self):
        self.assert_rejected_contents(b"\xef\xbb\xbf")

    def test_bom_and_whitespace_reply_file_nudges(self):
        self.assert_rejected_contents(b"\xef\xbb\xbf \n\t")

    def test_zero_width_only_reply_file_nudges(self):
        self.assert_rejected_contents("\u200b\u200c\u200d ".encode("utf-8"))

    def test_reply_file_strips_bom_prefix(self):
        key = self.followup()
        self.assert_pickup(self.root, key, 1, text="Real answer", encoding="utf-8-sig")

    def test_reserve_post_rejects_non_substantive_bodies(self):
        bodies = ("", " \n\t", "\ufeff", "\ufeff \n\t", "\u200b\u200c\u200d ")
        for index, body in enumerate(bodies):
            op = f"empty-body-{index}"
            with self.subTest(body=body):
                with self.assertRaises(ValueError):
                    self.github.reserve_post(op, self.root, body)
                self.assertIsNone(self.store.post(op))

    def test_invalid_utf8_reply_file_nudges(self):
        self.assert_rejected_contents(b"\xff")

    def test_op_marker_polluted_file_nudges(self):
        self.assert_rejected_contents(b"Answer\n<!-- cocodb:v2 op=previous -->", marker=True)

    def test_usage_marker_polluted_file_nudges(self):
        self.assert_rejected_contents(b"Answer\n<!-- cocodb:v2 usage -->", marker=True)

    def test_symlink_reply_file_nudges(self):
        key = self.followup()
        path = self.reply_path(self.root, key)
        actual = path.with_name("other.md")
        actual.write_text("Not the canonical reply file", encoding="utf-8")
        path.symlink_to(actual)
        self.assert_nudge(key)

    def test_symlink_loop_reply_file_nudges(self):
        key = self.followup()
        path = self.reply_path(self.root, key)
        path.symlink_to(path)
        self.assert_nudge(key)

    def test_non_file_reply_path_nudges(self):
        key = self.followup()
        self.reply_path(self.root, key).mkdir()
        self.assert_nudge(key)

    def test_unreadable_reply_file_nudges(self):
        key = self.followup()
        reply = self.reply_path(self.root, key)
        reply.write_text("Answer", encoding="utf-8")
        original = Path.read_text

        def read_text(path, *args, **kwargs):
            if path == reply:
                raise OSError("fixture read failure")
            return original(path, *args, **kwargs)

        with patch.object(Path, "read_text", read_text):
            self.assert_nudge(key)

    def test_posted_ack_alone_does_not_satisfy_delivery(self):
        key = self.followup()
        self.assertEqual(self.github.post(f"ack-{key}", self.root, "Plan")["state"], "posted")
        self.assert_nudge(key)

    def test_busy_nudge_retries_and_reserved_reply_finishes_while_nudge_active(self):
        child = self.child()
        key = self.followup(2)
        self.core.dispatch(self.root, "other", "Another input")
        for _ in range(3):
            self.core.tick()
            self.assertEqual(self.store.events()[0]["state"], "waiting")
            self.assertEqual(self.store.events()[0]["detail"], f"waiting for Owner session to reserve nudge-{key}")
            self.assertIsNone(self.store.run(f"nudge-{key}"))
        self.settle("other")
        nudge_id = f"nudge-{key}"
        self.assertIsNone(self.store.run(nudge_id))
        self.core.tick()
        self.assertEqual(self.store.run(nudge_id)["state"], "queued")
        self.assert_nudge(key, 2, advance=False)
        op = f"reply-{key}"
        self.assertEqual(self.github.reserve_post(op, self.root, "Answer", target=child)["state"], "pending")
        self.core.tick()
        self.assertEqual(self.store.post(op)["state"], "posted")
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertEqual(self.store.run(nudge_id)["state"], "queued")
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertEqual(self.store.run(nudge_id)["state"], "queued")
        self.settle(nudge_id)
        self.core.tick()
        self.assertIsNone(self.store.post(f"sys-noreply-{key}"))
        self.assertEqual(self.comment_posts(), [("POST", "repos/example/repo/issues/2/comments",
                                                 {"body": self.store.post(op)["body"]})])
        self.assert_one_nudge(key)

    def test_reply_file_waits_until_nudge_settles_then_delivers(self):
        key = self.followup()
        nudge_id = self.assert_nudge(key)
        self.reply_path(self.root, key).write_text("Answer from nudge", encoding="utf-8")
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertIsNone(self.store.post(f"reply-{key}"))
        self.settle(nudge_id)
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertEqual(self.store.post(f"reply-{key}")["state"], "posted")
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertIsNone(self.store.post(f"sys-noreply-{key}"))
        self.assertEqual(len(self.comment_posts()), 1)
        self.assert_one_nudge(key)

    def test_unconfirmed_reply_waits_until_publication_readback(self):
        key = self.followup()
        op = f"reply-{key}"
        self.github.reserve_post(op, self.root, "Answer")
        self.gh.lost_response = True
        original = self.gh.request

        def request(method, path, body=None):
            result = original(method, path, body)
            if method == "GET" and path.startswith("repos/example/repo/issues/1/comments?"):
                return []
            return result

        with patch.object(self.gh, "request", side_effect=request):
            for _ in range(3):
                self.core.tick()
                self.assertEqual(self.store.post(op)["state"], "sending")
                self.assertEqual(self.store.events()[0]["state"], "waiting")
                self.assertEqual(len(self.comment_posts()), 1)
                self.assertIsNone(self.store.run(f"nudge-{key}"))
            self.assertEqual(self.store.events()[0]["detail"], f"waiting for {op} publication (sending)")

        self.core.tick()
        self.assertEqual(self.store.post(op)["state"], "posted")
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertEqual(len(self.comment_posts()), 1)
        self.assertIsNone(self.store.run(f"nudge-{key}"))

    def test_ambiguous_reply_readback_needs_human(self):
        key = self.followup()
        op = f"reply-{key}"
        post = self.github.reserve_post(op, self.root, "Answer")
        for ident in (20, 21):
            self.gh.add_comment(1, post["body"], ident=ident)
        self.core.tick()
        self.assertEqual(self.store.post(op)["state"], "needs-human")
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        for _ in range(3):
            self.core.tick()
            self.assertEqual(self.store.events()[0]["state"], "needs-human")
        self.assertEqual(self.store.events()[0]["detail"], f"{op} needs-human: ambiguous outbound marker readback")
        self.assertEqual(self.comment_posts(), [])
        self.assertIsNone(self.store.run(f"nudge-{key}"))

    def assert_no_substantive_reply(self, key):
        op = f"reply-{key}"
        for _ in range(3):
            self.core.tick()
            self.assertEqual(self.store.events()[0]["state"], "needs-human")
        self.assertEqual(self.store.events()[0]["detail"], f"{op} has no substantive body")
        self.assertIsNone(self.store.run(f"nudge-{key}"))
        notice_op = f"sys-noreply-{key}"
        post = self.store.post(notice_op)
        self.assertIsNotNone(post)
        self.assertEqual((post["state"], post["task_id"], post["target"]), ("posted", self.root, self.root))
        self.assertEqual(post["body"], f"本轮预留答复无实质内容（run `{key}`），请人工查看或回复以重试。"
                                      f"\n\n<!-- cocodb:v2 op={notice_op} -->")
        self.assertEqual(self.comment_posts(), [("POST", "repos/example/repo/issues/1/comments",
                                                 {"body": post["body"]})])

    def test_corrupted_empty_reply_row_needs_human(self):
        key = self.followup()
        op = f"reply-{key}"
        # Bypass admission validation to simulate an already persisted invalid row.
        self.store.reserve_post(op, self.root, self.root, "")
        self.store.set_post(op, state="posted")
        self.assert_no_substantive_reply(key)

    def test_usage_footer_without_substantive_reply_needs_human(self):
        key = self.followup()
        op = f"reply-{key}"
        marked = f"\n\n<!-- cocodb:v2 op={op} -->"
        self.store.reserve_post(op, self.root, self.root, marked)
        self.assertTrue(self.store.begin_post(op, marked, with_footer(marked, op, "Usage only")))
        self.store.set_post(op, state="posted")
        self.assert_no_substantive_reply(key)

    def assert_no_reply_exit(self, terminal):
        key = self.followup()
        nudge_id = self.assert_nudge(key)
        if terminal == "settled":
            self.settle(nudge_id)
        else:
            self.store.set_run(nudge_id, state=terminal, detail="Fixture terminal nudge")
        with patch.object(self.github, "reserve_post", wraps=self.github.reserve_post) as reserve:
            for _ in range(5):
                self.core.tick()
                self.assertEqual(self.store.events()[0]["state"], "needs-human")
            reserve.assert_called_once()
        self.assertEqual(self.store.events()[0]["detail"], f"settled without reply-{key} after {nudge_id} ({terminal})")
        op = f"sys-noreply-{key}"
        post = self.store.post(op)
        self.assertIsNotNone(post)
        self.assertEqual((post["state"], post["task_id"], post["target"]), ("posted", self.root, self.root))
        self.assertEqual(post["body"], f"本轮运行已结束但仍未产出可验证答复（run `{key}` / `{nudge_id}`），"
                                      f"请回复以重试或人工查看。\n\n<!-- cocodb:v2 op={op} -->")
        self.assertEqual(self.comment_posts(), [("POST", "repos/example/repo/issues/1/comments", {"body": post["body"]})])
        self.assertNotIn(USAGE_MARKER, post["body"])
        self.usage_reader.assert_not_called()
        self.assert_one_nudge(key)

    def test_settled_nudge_without_reply_needs_human(self):
        self.assert_no_reply_exit("settled")

    def test_needs_human_nudge_without_reply_needs_human(self):
        self.assert_no_reply_exit("needs-human")

    def test_closed_nudge_without_reply_needs_human(self):
        self.assert_no_reply_exit("closed")

    def test_parked_owner_waits_to_resume_delivery_check(self):
        key = self.followup()
        self.core.park(self.root)
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.assertEqual(self.store.events()[0]["detail"], "Owner parked; waiting to resume delivery check")
        self.assertIsNone(self.store.run(f"nudge-{key}"))
        self.assertEqual(self.store.posts(), [])
        self.store.set_task(self.root, state="open")
        self.assert_nudge(key)

    def assert_parked_reply_waits_for_publication(self, *, from_file):
        key = self.followup()
        op = f"reply-{key}"
        self.core.park(self.root)
        if from_file:
            self.reply_path(self.root, key).write_text("Answer", encoding="utf-8")
            self.assertIsNone(self.store.post(op))
        else:
            self.assertEqual(self.github.reserve_post(op, self.root, "Answer")["state"], "pending")
        for _ in range(3):
            self.core.tick()
            self.assertEqual(self.store.post(op)["state"], "pending")
            self.assertEqual(self.store.events()[0]["state"], "waiting")
            self.assertEqual(self.comment_posts(), [])
            self.assertIsNone(self.store.run(f"nudge-{key}"))
        self.assertEqual(self.store.events()[0]["detail"], f"waiting for {op} publication (pending)")

        self.store.set_task(self.root, state="open")
        self.core.tick()
        self.assertEqual(self.store.post(op)["state"], "posted")
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertEqual(len(self.comment_posts()), 1)
        self.assertIsNone(self.store.run(f"nudge-{key}"))

    def test_parked_owner_reserved_reply_waits_for_publication(self):
        self.assert_parked_reply_waits_for_publication(from_file=False)

    def test_parked_owner_picked_up_reply_waits_for_publication(self):
        self.assert_parked_reply_waits_for_publication(from_file=True)

    def test_unbound_open_owner_notifies_once_and_waits(self):
        key = self.record()
        self.core.dispatch(self.root, key, "Work", spawn={**self.spawn, "directory": str(self.path / "owner")})
        self.store.set_run(key, state="settled")
        self.assertIsNone(self.store.origin(self.root)["session_id"])
        op = f"sys-noreply-{key}"
        with patch.object(self.github, "reserve_post", wraps=self.github.reserve_post) as reserve:
            for _ in range(5):
                self.core.tick()
                self.assertEqual(self.store.events()[0]["state"], "waiting")
                self.assertEqual(self.store.events()[0]["detail"], "waiting for Owner session to reserve delivery nudge")
            reserve.assert_called_once()
        post = self.store.post(op)
        self.assertEqual(post["state"], "posted")
        self.assertEqual(post["body"], f"本轮运行已结束但未产出答复（run `{key}`），当前 Owner 不可自动提醒，"
                                      f"请人工查看或回复以重试。\n\n<!-- cocodb:v2 op={op} -->")
        self.assertIsNone(self.store.run(f"nudge-{key}"))
        self.assertEqual(len(self.comment_posts()), 1)
        self.usage_reader.assert_not_called()

    def test_closed_owner_needs_human_without_notice(self):
        key = self.followup()
        self.store.set_task(self.root, state="closed")
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "needs-human")
        self.assertEqual(self.store.events()[0]["detail"], f"settled without reply-{key}; Owner not open")
        self.assertIsNone(self.store.run(f"nudge-{key}"))
        self.assertEqual(self.store.posts(), [])

    def test_notice_idempotence_even_if_wording_changes(self):
        with patch.object(self.github, "reserve_post", wraps=self.github.reserve_post) as reserve:
            first = notice(self.store, self.github, "sys-test", self.root, self.root, "First wording")
            self.assertEqual(notice(self.store, self.github, "sys-test", self.root, self.root, "New wording"), first)
            reserve.assert_called_once_with("sys-test", self.root, "First wording", target=self.root)
        self.assertIsNone(notice(self.store, None, "sys-disabled", self.root, self.root, "Disabled"))
