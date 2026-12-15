import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timezone
from unittest.mock import patch
from subprocess import CompletedProcess

from v2.github_sync import Gh, GhError, GithubSync, route_event
from v2.store import Store
from v2.controller import Controller
from v2.hapi_client import HapiClient
from v2.tests.fakes import Clock, FakeGh, FakeHub, child_dispatch


class GhRuntimeTests(unittest.TestCase):
    def test_bot_profile_isolated_and_identity_checked_before_any_write(self):
        responses = [CompletedProcess([], 0, "cocoDB-bot\n", ""),
                     CompletedProcess([], 0, '{"id": 1}', ""),
                     CompletedProcess([], 0, '{"id": 1}', "")]
        with patch("v2.github_sync.subprocess.run", side_effect=responses) as run:
            gh = Gh(config_dir="/isolated/bot")
            gh.request("POST", "repos/example/repo/issues", {"title": "Fixture"})
            gh.request("PATCH", "repos/example/repo/issues/1", {"title": "Fixture"})
        calls = run.call_args_list
        self.assertEqual(len(calls), 3)
        self.assertIn("user", calls[0].args[0])
        self.assertIn(".login", calls[0].args[0])
        for call in calls:
            env = call.kwargs["env"]
            self.assertEqual(env["GH_CONFIG_DIR"], "/isolated/bot")
            self.assertEqual(env["GH_HOST"], "github.com")
            self.assertEqual(env["GH_PROMPT_DISABLED"], "1")
            self.assertFalse({"GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN",
                              "GITHUB_ENTERPRISE_TOKEN", "GH_DEBUG", "DEBUG"} & env.keys())

    def test_wrong_identity_never_reaches_write_endpoint(self):
        with patch("v2.github_sync.subprocess.run",
                   return_value=CompletedProcess([], 0, "oodavy41\n", "")) as run:
            with self.assertRaisesRegex(GhError, "cocoDB-bot"):
                Gh(config_dir="/isolated/human").request("POST", "repos/example/repo/issues", {})
            self.assertEqual(run.call_count, 1)
            self.assertIn("user", run.call_args.args[0])

    def test_config_default_and_environment_override(self):
        with patch("v2.github_sync.os.getenv", side_effect=lambda name: {
                "COCODB_GH_CONFIG_DIR": "/configured/bot"}.get(name)):
            self.assertEqual(Gh().env["GH_CONFIG_DIR"], "/configured/bot")
        with patch("v2.github_sync.os.getenv", return_value=None):
            self.assertEqual(Gh().env["GH_CONFIG_DIR"], "/home/cclt/.config/gh-cocodb-agent")


class GithubContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.task = self.store.add_task("example/repo", 1)
        self.gh = FakeGh()
        self.sync = GithubSync(self.store, self.gh)

    def event(self, text, actor="oodavy41", **fields):
        return {"key": "comment:5", "kind": "comment", "repo": "example/repo", "number": 1,
                "actor": actor, "actor_type": "User", "body": text, "issue_state": "open", **fields}

    def test_open_owner_issues_and_comments_admit_without_commands(self):
        for kind in ("issue", "comment"):
            with self.subTest(kind=kind):
                self.assertEqual(route_event(self.event("Ordinary request", "OoDaVy41", kind=kind),
                                             exists=False).action, "admit")
                self.assertEqual(route_event(self.event("Closed", kind=kind, issue_state="closed"),
                                             exists=False).action, "ignore")
        self.assertEqual(route_event(self.event("", kind="label", label="agent"), exists=False).action, "ignore")
        self.assertEqual(route_event(self.event("Old issue", kind="issue"), exists=True).action, "ignore")
        for body in ("Ordinary follow-up", "/agent close --reclaim", "@cocoDB-bot hi"):
            route = route_event(self.event(body), exists=True)
            self.assertEqual((route.action, route.question), ("owner-followup", body))

    def test_other_actors_bots_and_pull_requests_never_route(self):
        for exists in (False, True):
            for fields in ({"actor": "someone"}, {"actor": "COCODB-BOT"},
                           {"actor": "app[bot]"}, {"actor_type": "Bot"}, {"is_pr": True}):
                event = self.event("@cocoDB-bot /agent start\n> Advisor answer", **fields)
                with self.subTest(exists=exists, fields=fields):
                    self.assertEqual(route_event(event, exists=exists).action, "ignore")
        closed = self.event("", kind="closed", issue_state="closed")
        self.assertEqual(route_event(closed, exists=True).action, "close")
        self.assertEqual(route_event(dict(closed, actor="someone"), exists=True).action, "ignore")
        self.assertEqual(route_event(dict(closed, is_pr=True), exists=True).action, "ignore")
        self.assertEqual(route_event(dict(closed, issue_state="open"), exists=True).action, "ignore")
        self.assertEqual(route_event(closed, exists=False).action, "ignore")

    def test_outbound_readback_dedup_and_self_loop(self):
        self.gh.lost_response = True
        first = self.sync.post("op-1", self.task["id"], "Answer")
        self.assertEqual(first["state"], "posted")
        self.assertIn("<!-- cocodb:v2 op=op-1 -->", first["body"])
        self.assertEqual(self.sync.post("op-1", self.task["id"], "Answer")["comment_id"], first["comment_id"])
        self.assertEqual(sum(row[0] == "POST" for row in self.gh.calls), 1)
        self.assertEqual(route_event(self.event(first["body"] + "\n/agent start", "cocoDB-bot"), exists=False).action, "ignore")
        with self.assertRaises(ValueError):
            self.sync.post("op-1", self.task["id"], "Different text")

    def test_quote_open_and_closed_canonical_metadata(self):
        text = "Use X.\n\n<!-- advisor=neon backend=agy session=adv-1 -->"
        comment = self.gh.add_comment(1, text, ident=42)
        quote = self.event("> Use X.\n\nWhy?")
        route = route_event(quote, exists=True, comments=[comment])
        self.assertEqual(route.action, "advisor-reply")
        self.assertEqual(route.advisor["session"], "adv-1")
        self.assertEqual(route.question, "Why?")
        self.assertEqual(route_event(dict(quote, actor="someone"), exists=True, comments=[comment]).action, "ignore")
        self.assertTrue(self.sync.close_advisor("adv-1", [self.task["id"]]))
        closed = self.sync.comments(self.task["id"])
        self.assertIn("status=closed", closed[0]["body"])
        route = route_event(quote, exists=True, comments=closed)
        self.assertEqual(route.action, "owner-advisor-new-generation")
        self.assertEqual(route.advisor["backend"], "agy")

    def test_canonical_advisor_quote_treats_legacy_command_as_question(self):
        text = "Use X.\n\n<!-- advisor=neon backend=agy session=adv-1 -->"
        comment = self.gh.add_comment(1, text, ident=42)
        quote = self.event("> Use X.\n\n/agent close")
        route = route_event(quote, exists=True, comments=[comment])
        self.assertEqual(route.action, "advisor-reply")
        self.assertEqual(route.advisor["session"], "adv-1")
        self.assertEqual(route.question, "/agent close")

    def test_quote_ambiguity_does_not_guess(self):
        comments = [
            self.gh.add_comment(1, f"Same.\n<!-- advisor=neon backend=agy session={sid} -->", ident=i)
            for i, sid in enumerate(("adv1", "adv2"), 1)
        ]
        self.assertEqual(route_event(self.event("> Same.\nWhy?"), exists=True, comments=comments).action, "needs-human")

    def test_embedded_advisor_metadata_without_matching_comment_needs_human(self):
        comment = self.gh.add_comment(1, "Same.\n<!-- advisor=neon backend=agy session=adv1 -->", ident=42)
        for reference in ("", " #issuecomment-42"):
            quote = self.event(f"> Same.{reference}\n> <!-- advisor=neon backend=agy session=missing -->\n\nWhy?")
            for comments in ([], [comment]):
                with self.subTest(reference=reference, comments=comments):
                    route = route_event(quote, exists=True, comments=comments)
                    self.assertEqual(route.action, "needs-human")
                    self.assertIn("canonical advisor", route.detail)

    def test_poll_has_fresh_baseline_not_bulk_admission(self):
        now = 1_800_000_000_000
        iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
        self.gh.issues[7] = {
            "id": 7, "number": 7, "title": "Old", "state": "open", "body": "", "labels": [],
            "user": {"login": "oodavy41", "type": "User"}, "created_at": iso(now - 60_000),
        }
        self.assertEqual(self.sync.poll("example/repo", now), 0)
        self.gh.issues[8] = dict(self.gh.issues[7], id=8, number=8, title="New", created_at=iso(now + 2000))
        self.assertEqual(self.sync.poll("example/repo", now + 3000), 1)
        self.assertEqual(self.sync.poll("example/repo", now + 4000), 0)
        self.assertEqual([e["payload"]["number"] for e in self.store.events()], [8])
        self.assertEqual(route_event(self.store.events()[0]["payload"], exists=False).action, "admit")

    def test_poll_bounds_issue_event_pages_and_reads_closed_snapshot(self):
        now = 1_800_000_000_000
        iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
        owner = {"login": "oodavy41", "type": "User"}
        self.sync.poll("example/repo", now)
        self.gh.issues[1] = {
            "id": 1, "number": 1, "state": "closed", "title": "Crowded Issue",
            "user": owner, "created_at": iso(now - 60_000), "closed_at": iso(now + 2000),
        }
        endpoint = "repos/example/repo/issues/1/events"
        self.gh.issue_events[endpoint] = [
            {"id": i, "event": "labeled", "created_at": iso(now - 60_000),
             "actor": owner, "label": {"name": "other"}} for i in range(1, 502)
        ]
        request = self.gh.request

        def with_detail(method, path, body=None):
            response = request(method, path, body)
            if path == "repos/example/repo/issues/1":
                return dict(response, closed_by=owner)
            return response

        with patch.object(self.gh, "request", side_effect=with_detail):
            with self.assertLogs("v2.github_sync", level="WARNING"):
                self.assertEqual(self.sync.poll("example/repo", now + 3000), 1)
            requests = [c for c in self.gh.calls if c[1].startswith(endpoint + "?")]
            self.assertEqual(len(requests), 5)
            event = self.store.events()[0]["payload"]
            self.assertEqual(event["kind"], "closed")
            self.assertEqual(route_event(event, exists=True).action, "close")
            # An overlapping feed may now include the close event itself.
            self.gh.issue_events[endpoint].insert(0, {
                "id": 999, "event": "closed", "created_at": iso(now + 2000), "actor": owner,
            })
            with self.assertLogs("v2.github_sync", level="WARNING"):
                self.assertEqual(self.sync.poll("example/repo", now + 4000), 0)
        self.assertEqual(len(self.store.events()), 1)

    def test_poll_does_not_close_reopened_or_unauthorized_issue(self):
        now = 1_800_000_000_000
        iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
        owner = {"login": "oodavy41", "type": "User"}
        self.sync.poll("example/repo", now)
        self.gh.issues[1] = {
            "id": 1, "number": 1, "state": "open", "title": "Reopened",
            "user": owner, "created_at": iso(now - 60_000), "closed_at": None,
        }
        self.gh.issue_events["repos/example/repo/issues/1/events"] = [
            {"id": 2, "event": "closed", "created_at": iso(now + 1000), "actor": owner},
        ]
        self.gh.issues[2] = dict(self.gh.issues[1], id=2, number=2, state="closed",
                                 closed_at=iso(now + 2000), closed_by={"login": "other", "type": "User"})
        self.assertEqual(self.sync.poll("example/repo", now + 3000), 1)
        event = self.store.events()[0]["payload"]
        self.assertEqual(event["number"], 2)
        self.assertEqual(event["actor"], "other")
        self.assertEqual(route_event(event, exists=True).action, "ignore")


class ChildIssueContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.gh = FakeGh()
        self.hub = FakeHub(Clock())
        self.core = Controller(self.store, HapiClient(self.hub), GithubSync(self.store, self.gh), project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.parent = self.gh.add_issue(1, "Root")

    def writes(self):
        return [call for call in self.gh.calls if call[0] in ("POST", "PATCH", "DELETE")]

    def creates(self):
        """Issue and sub-Issue writes only; label projection is a separate idempotent step."""
        return [call for call in self.writes() if "/labels" not in call[1]]

    def create(self, op, kind="worktree_coder"):
        dispatch = (child_dispatch("run-" + op)
                    if kind in ("worktree_coder", "host_ops", "cross_reviewer", "external_comms") else None)
        return self.core.reserve_child(self.root, op, kind, title="Fixture work",
                                       body="Explicit scope", project_item="project-item", dispatch=dispatch)

    def test_all_kinds_create_link_and_deduplicate(self):
        self.core.max_child_thinking = len(self.core.kinds.entries)
        for kind in self.core.kinds.entries:
            self.assertEqual(self.create(kind, kind)["state"], "pending")
        self.assertEqual(self.gh.calls, [])
        self.core.tick()
        children = []
        for kind, config in self.core.kinds.entries.items():
            operation = self.store.child_op(kind)
            self.assertEqual(operation["state"], "done")
            task = self.store.task(operation["child"])
            self.assertEqual(task["parent_id"], self.root)
            self.assertEqual(task["kind"], kind)
            self.assertEqual(task["title"], config["prefix"] + " Fixture work")
            self.assertEqual(task["metadata"]["project_item_id"], "project-item")
            child = self.gh.issues[task["number"]]
            self.assertIn("Parent: example/repo#1", child["body"])
            self.assertIn(f"<!-- cocodb:v2 child={kind} -->", child["body"])
            children.append(child["id"])
            self.assertEqual(self.create(kind, kind)["child"], task["id"])
            self.assertEqual(route_event(dict(actor="cocoDB-bot", kind="issue", body=child["body"]),
                                         exists=False).action, "ignore")
        self.assertCountEqual(self.gh.sub_issues[self.parent["id"]], children)
        self.core.tick()
        self.assertEqual(len(self.creates()), len(self.core.kinds.entries))
        self.assertTrue(all(call[2]["parent_issue_id"] == self.parent["id"] for call in self.creates()))
        with self.assertRaises(ValueError):
            self.core.reserve_child(self.root, "worktree_coder", "host_ops", title="Other", body="Other",
                                    dispatch=child_dispatch("different-run"))

    def test_lost_create_response_and_unlinked_create_are_reconciled(self):
        self.gh.create_mode = "lost"
        self.create("lost")
        self.core.tick()
        self.assertEqual(self.store.child_op("lost")["state"], "done")
        self.gh.create_mode = "unlinked"
        self.gh.link_mode = "lost"
        self.create("unlinked")
        self.core.tick()
        self.assertEqual(self.store.child_op("unlinked")["state"], "done")
        self.core.tick()
        self.assertEqual(len([call for call in self.writes() if call[1].endswith("/issues")]), 2)
        link = [call for call in self.writes() if call[1].endswith("/sub_issues")]
        self.assertEqual(len(link), 1)
        self.assertFalse(link[0][2]["replace_parent"])

    def test_uncertain_create_never_replays_or_creates_local_child(self):
        self.gh.create_mode = "lost-before"
        self.create("unknown")
        self.core.tick()
        self.gh.create_mode = "ok"
        self.core.tick()
        self.core.tick()
        operation = self.store.child_op("unknown")
        self.assertTrue(operation["create_attempted"])
        self.assertEqual(operation["state"], "waiting")
        self.assertEqual(len(self.writes()), 1)
        self.assertEqual(len(self.store.tasks()), 1)

    def test_untrusted_marker_is_visible_conflict_not_a_new_create(self):
        record = self.create("untrusted")
        self.gh.add_issue(2, record["request"]["title"], body=record["request"]["body"], login="oodavy41")
        self.core.tick()
        self.assertEqual(self.store.child_op("untrusted")["state"], "needs-human")
        self.assertEqual(self.writes(), [])
        self.assertEqual(len(self.store.tasks()), 1)

    def test_marker_on_later_page_links_existing_child_without_new_create(self):
        record = self.create("later-page")
        for number in range(2, 103):
            self.gh.add_issue(number, "Unrelated")
        child = self.gh.add_issue(103, record["request"]["title"],
                                  body=record["request"]["body"], login="cocoDB-bot")
        self.core.tick()
        self.assertEqual(self.store.child_op("later-page")["child"], "example/repo#103")
        self.assertTrue(any(path.startswith("repos/example/repo/issues?") and "page=2" in path
                            for method, path, _ in self.gh.calls if method == "GET"))
        self.assertEqual(self.creates(), [("POST", "repos/example/repo/issues/1/sub_issues",
                                          {"sub_issue_id": child["id"], "replace_parent": False})])

    def test_expected_line_ending_normalization_keeps_bot_create_identity(self):
        self.create("normalized")
        request = self.gh.request

        def normalized(method, path, body=None):
            result = request(method, path, body)
            if method == "POST" and path.endswith("/issues"):
                self.gh.issues[result["number"]]["body"] = body["body"].replace("\n", "\r\n") + "\r\n"
            return result

        with patch.object(self.gh, "request", side_effect=normalized):
            self.core.tick()
        self.assertEqual(self.store.child_op("normalized")["state"], "done")
        self.assertEqual(len(self.creates()), 1)

    def test_candidate_identity_is_pinned_after_uncertain_link(self):
        self.gh.create_mode = "unlinked"
        self.gh.link_mode = "lost-before"
        self.create("pinned")
        self.core.tick()
        record = self.store.child_op("pinned")
        self.assertEqual(record["state"], "waiting")
        original = self.gh.issues[2]
        self.gh.add_issue(3, original["title"], body=original["body"], login="cocoDB-bot")
        original["body"] = "Edited after creation"
        self.core.tick()
        self.assertEqual(self.store.child_op("pinned")["state"], "needs-human")
        self.assertEqual(len(self.writes()), 2)
        self.assertIsNone(self.store.task("example/repo#3"))

    def test_attach_existing_manual_issue_keeps_session_and_issue_content(self):
        row = self.gh.add_issue(2, "[man] Existing session", body="Human-owned")
        self.gh.link_mode = "lost"
        self.core.reserve_child(self.root, "manual-link", "manual_attached", child="example/repo#2")
        self.core.tick()
        self.assertEqual(self.store.child_op("manual-link")["child"], "example/repo#2")
        self.assertEqual(self.gh.issues[2], row)
        self.assertEqual(len(self.writes()), 1)
        self.hub.add_session("human", path="/human/workspace")
        self.core.attach_manual("example/repo#2", "manual-run", "human")
        self.core.tick()
        self.assertFalse(any(path.endswith("/spawn") for _, path, _ in self.hub.calls))
        self.core.close("example/repo#2")
        self.core.tick()
        self.assertTrue(self.hub.sessions["human"]["active"])
        self.assertEqual(self.store.task("example/repo#2")["state"], "closed")

    def test_existing_parent_is_never_replaced_or_retried(self):
        self.gh.add_issue(3, "Other root")
        child = self.gh.add_issue(2, "[rev] Existing review")
        self.gh.sub_issues[self.gh.issues[3]["id"]] = [child["id"]]
        self.core.reserve_child(self.root, "conflict", "cross_reviewer", child="example/repo#2",
                                dispatch=child_dispatch("run-conflict"))
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.child_op("conflict")["state"], "waiting")
        self.assertIsNone(self.store.task("example/repo#2"))
        self.assertEqual(len(self.writes()), 1)
        self.assertFalse(self.writes()[0][2]["replace_parent"])
        self.assertEqual(self.gh.sub_issues[self.gh.issues[3]["id"]], [child["id"]])

    def test_marker_conflict_and_nonbot_identity_fail_closed(self):
        self.gh.add_issue(2, "[code] Other", body="<!-- cocodb:v2 child=conflict -->", login="cocoDB-bot")
        self.create("conflict")
        self.core.tick()
        self.assertEqual(self.store.child_op("conflict")["state"], "needs-human")
        self.assertEqual(self.writes(), [])
        self.gh.login = "oodavy41"
        self.create("wrong-bot")
        self.core.tick()
        self.assertEqual(self.writes(), [])
        self.assertFalse(self.store.child_op("wrong-bot")["create_attempted"])

    def test_unverified_kind_title_and_closed_root_do_not_write(self):
        self.gh.add_issue(2, "[ops] Wrong kind")
        self.core.reserve_child(self.root, "wrong-kind", "advisor", child="example/repo#2")
        self.core.tick()
        self.assertEqual(self.store.child_op("wrong-kind")["state"], "needs-human")
        self.create("parked")
        self.core.park(self.root)
        self.core.tick()
        self.assertEqual(self.writes(), [])
        self.assertEqual(self.store.child_op("parked")["state"], "waiting")
