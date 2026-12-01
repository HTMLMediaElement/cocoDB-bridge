from dataclasses import replace
import unittest

from v2.advisor.base import (
    AdvisorAnswer, AdvisorBackend, AdvisorMetadata, AdvisorTopic, TopicClosedError, UnconfirmedCloseError,
)
from v2.advisor.hapi_agy import HapiAgyBackend
from v2.advisor.opus_claude import OpusClaudeBackend


class FakeHub:
    """No network: start, reply and confirmed archive of fixture sessions."""

    def __init__(self):
        self.open_sessions = set()
        self.calls = []
        self.fail_close = False

    def start(self, topic):
        session_id = f"fixture-{len(self.calls) + 1}"
        self.open_sessions.add(session_id)
        self.calls.append(("start", topic))
        return session_id, AdvisorAnswer("initial decision", (topic.context,), ("review?",))

    def reply(self, session_id, question):
        if session_id not in self.open_sessions:
            raise RuntimeError("session is not open")
        self.calls.append(("reply", session_id, question))
        return AdvisorAnswer("follow-up decision", (question,))

    def close(self, session_id):
        self.calls.append(("archive", session_id))
        if self.fail_close:
            raise RuntimeError("stop not confirmed")
        self.open_sessions.remove(session_id)
        return True


class AdvisorContractTests(unittest.TestCase):
    def test_hapi_neon_topic_lifecycle(self):
        hub = FakeHub()
        backend = HapiAgyBackend(hub)
        topic = AdvisorTopic("Build choice", "local evidence", "Which option?")

        first = backend.start_topic(topic)
        self.assertEqual(first.session.topic, topic)
        self.assertEqual(first.answer.conclusion, "initial decision")
        self.assertIn("local evidence", first.to_comment())
        self.assertIn("review?", first.to_comment())
        self.assertIn("<!-- advisor=neon backend=hapi_agy session=fixture-1 -->", first.to_comment())

        follow_up = backend.reply_topic(first.session, "Why?")
        self.assertEqual(follow_up.session, first.session)
        self.assertEqual(follow_up.answer.conclusion, "follow-up decision")

        closed = backend.close_topic(first.session)
        self.assertEqual(closed.metadata.status, "closed")
        self.assertEqual(closed.metadata.to_html_comment(),
                         "<!-- advisor=neon backend=hapi_agy session=fixture-1 status=closed -->")
        self.assertFalse(hub.open_sessions)
        self.assertEqual(hub.calls, [("start", topic), ("reply", "fixture-1", "Why?"),
                                    ("archive", "fixture-1")])

    def test_closed_quote_requires_new_generation(self):
        hub = FakeHub()
        backend = HapiAgyBackend(hub)
        old = backend.start_topic(AdvisorTopic("A", "evidence", "question"))
        closed = backend.close_topic(old.session)
        comment = replace(old, session=closed).to_comment()
        self.assertIn("initial decision", comment)
        self.assertTrue(comment.endswith("<!-- advisor=neon backend=hapi_agy session=fixture-1 status=closed -->"))

        with self.assertRaises(TopicClosedError):
            backend.reply_topic(closed, "quoted follow-up")
        self.assertEqual(backend.close_topic(closed), closed)
        self.assertEqual(len(hub.calls), 2)
        new = backend.start_topic(AdvisorTopic("A", "persisted old decision", "quoted follow-up"))
        self.assertNotEqual(new.session.metadata.session, closed.metadata.session)
        self.assertEqual(new.session.metadata.status, "open")

    def test_unknown_close_does_not_mark_closed(self):
        hub = FakeHub()
        backend = HapiAgyBackend(hub)
        first = backend.start_topic(AdvisorTopic("A", "evidence", "question"))
        hub.fail_close = True
        with self.assertRaisesRegex(RuntimeError, "stop not confirmed"):
            backend.close_topic(first.session)
        self.assertEqual(first.session.metadata.status, "open")
        self.assertIn(first.session.metadata.session, hub.open_sessions)

    def test_close_requires_explicit_confirmation(self):
        hub = FakeHub()
        backend = HapiAgyBackend(hub)
        first = backend.start_topic(AdvisorTopic("A", "B", "C"))
        hub.close = lambda _: None
        with self.assertRaises(UnconfirmedCloseError):
            backend.close_topic(first.session)
        self.assertEqual(first.session.metadata.status, "open")
        self.assertIn(first.session.metadata.session, hub.open_sessions)

    def test_opus_uses_same_contract_and_preserves_handoff(self):
        hub = FakeHub()
        opus = OpusClaudeBackend(hub)
        self.assertIsInstance(opus, AdvisorBackend)
        handoff = AdvisorTopic("A", "Owner's Neon handoff", "new decision")
        reply = opus.start_topic(handoff)
        self.assertEqual(hub.calls, [("start", handoff)])
        self.assertIn("<!-- advisor=opus backend=opus_claude session=fixture-1 -->", reply.to_comment())
        with self.assertRaises(ValueError):
            HapiAgyBackend(hub).reply_topic(reply.session, "wrong backend")
        closed = opus.close_topic(reply.session)
        self.assertEqual(closed.metadata.status, "closed")

    def test_metadata_cannot_add_another_routing_field(self):
        with self.assertRaises(ValueError):
            AdvisorMetadata("neon", "hapi_agy", "id status=closed")


if __name__ == "__main__":
    unittest.main()
