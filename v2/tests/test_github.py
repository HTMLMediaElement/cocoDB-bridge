import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timezone
from unittest.mock import patch

from v2.github_sync import GithubSync, route_event, parse_command
from v2.store import Store
from v2.tests.fakes import FakeGh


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
        return dict(key="comment:5", kind="comment", repo="example/repo", number=1,
                    actor=actor, actor_type="User", body=text, **fields)

    def test_admission_and_commands_are_deterministic(self):
        self.assertEqual(route_event(self.event("/agent start"), exists=False).action, "admit")
        self.assertEqual(route_event(self.event("@cocoDB-bot hi", "someone"), exists=False).action, "ignore")
        self.assertEqual(route_event(self.event("ordinary", "oodavy41"), exists=False).action, "ignore")
        self.assertEqual(route_event(self.event("@cocoDB-bot hi"), exists=False).action, "admit")
        self.assertEqual(route_event(self.event("/agent close --reclaim", "someone"), exists=True).action, "ignore")
        self.assertEqual(parse_command("/agent close --reclaim"), "close-reclaim")
        self.assertIsNone(parse_command("> /agent start\nOrdinary follow-up"))
        self.assertIsNone(parse_command("```sh\n/agent close\n```"))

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
        self.assertTrue(self.sync.close_advisor("adv-1", [self.task["id"]]))
        closed = self.sync.comments(self.task["id"])
        self.assertIn("status=closed", closed[0]["body"])
        route = route_event(quote, exists=True, comments=closed)
        self.assertEqual(route.action, "owner-advisor-new-generation")
        self.assertEqual(route.advisor["backend"], "agy")

    def test_canonical_advisor_quote_takes_precedence_over_close_command(self):
        text = "Use X.\n\n<!-- advisor=neon backend=agy session=adv-1 -->"
        comment = self.gh.add_comment(1, text, ident=42)
        quote = self.event("> Use X.\n\n/agent close")
        self.assertEqual(parse_command(quote["body"]), "close")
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
            "id": 7, "number": 7, "title": "Old", "state": "open", "body": "", "labels": [{"name": "agent"}],
            "user": {"login": "oodavy41", "type": "User"}, "created_at": iso(now - 60_000),
        }
        self.assertEqual(self.sync.poll("example/repo", now), 0)
        self.gh.issues[8] = dict(self.gh.issues[7], id=8, number=8, title="New", created_at=iso(now + 2000))
        self.assertEqual(self.sync.poll("example/repo", now + 3000), 1)
        self.assertEqual(self.sync.poll("example/repo", now + 4000), 0)
        self.assertEqual([e["payload"]["number"] for e in self.store.events()], [8])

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
