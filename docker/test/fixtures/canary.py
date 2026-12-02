"""Minimal offline advisor Canary, not a real Issue/business acceptance."""

from dataclasses import replace
import sys

from v2.advisor.base import AdvisorAnswer, AdvisorTopic, TopicClosedError
from v2.advisor.hapi_agy import HapiAgyBackend
from v2.advisor.selector import AdvisorSelector


class FixtureHub:
    def __init__(self):
        self.active = set()

    def start(self, topic):
        assert not self.active
        self.active.add("canary-1")
        return "canary-1", AdvisorAnswer("fixture decision", (topic.context,))

    def reply(self, session_id, question):
        assert session_id in self.active
        return AdvisorAnswer("fixture follow-up", (question,))

    def close(self, session_id):
        # A confirmed fake archive; no production HAPI call.
        self.active.remove(session_id)
        return True


def check_core_routes(open_reply, closed_session):
    """Exercise the real 2B routing seam, with only in-memory GitHub events."""
    from v2.github_sync import route_event

    human = {"kind": "comment", "actor": "oodavy41", "actor_type": "User", "issue_state": "open"}
    assert route_event(dict(human, body="New request"), exists=False).action == "admit"
    comment = {"id": 42, "user": {"login": "cocoDB-bot"}, "body": open_reply.to_comment()}
    quote = dict(human, body="> fixture decision\n\nFollow-up?")
    route = route_event(quote, exists=True, comments=[comment])
    assert route.action == "advisor-reply"
    assert route.advisor["backend"] == "hapi_agy" and route.advisor["session"] == "canary-1"
    assert route_event(dict(human, actor="cocoDB-bot", body=comment["body"]), exists=True).action == "ignore"

    comment["body"] = replace(open_reply, session=closed_session).to_comment()
    route = route_event(quote, exists=True, comments=[comment])
    assert route.action == "owner-advisor-new-generation"
    assert route.advisor["session"] == "canary-1" and route.advisor["status"] == "closed"
    print("2B/2C routing Canary: PASS (admission, bot echo, open/closed quote; in-memory events)")


def main():
    hub = FixtureHub()
    backend = AdvisorSelector((HapiAgyBackend(hub),)).select_neon()
    first = backend.start_topic(AdvisorTopic("Fixture Canary", "Owner fixture context", "Decision?"))
    assert first.answer.conclusion == "fixture decision"
    assert "<!-- advisor=neon backend=hapi_agy session=canary-1 -->" in first.to_comment()
    reply = backend.reply_topic(first.session, "Follow-up?")
    assert reply.session == first.session and reply.answer.conclusion == "fixture follow-up"
    closed = backend.close_topic(reply.session)
    assert not hub.active
    assert closed.metadata.to_html_comment() == (
        "<!-- advisor=neon backend=hapi_agy session=canary-1 status=closed -->"
    )
    try:
        backend.reply_topic(closed, "Quoted follow-up after close")
    except TopicClosedError:
        pass
    else:
        raise AssertionError("closed advisor generation was reused")
    print("Fixture Canary: PASS (fake hub, reply, confirmed close, closed-generation routing)")
    if sys.argv[1:] == ["core"]:
        check_core_routes(first, closed)


if __name__ == "__main__":
    main()
