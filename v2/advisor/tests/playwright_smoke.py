"""Optional real Chromium smoke, entirely against the offline HTML fixture."""

import os
from pathlib import Path
import unittest

from v2.advisor.base import AdvisorTopic, TopicClosedError
from v2.advisor.webui_playwright import PlaywrightFixtureTransport, WebUIPlaywrightBackend


class FakeAofcTunnel:
    def read_context(self, topic, question):
        return f"fixture-only evidence for {topic.subject}: {question}"


class ChromiumFixtureSmoke(unittest.TestCase):
    def test_headless_profile_survives_browser_restart(self):
        html = Path(__file__).with_name("fixtures").joinpath("gemini.html").read_text(encoding="utf-8")
        with PlaywrightFixtureTransport(
            html, FakeAofcTunnel(), executable_path=os.environ.get("COCODB_TEST_CHROMIUM")
        ) as transport:
            profile = transport.profile_dir
            print(f"Isolated browser profile: {profile}")
            backend = WebUIPlaywrightBackend(transport)
            first = backend.start_topic(AdvisorTopic("Canary", "Owner context", "Question one"))
            self.assertEqual(first.answer.conclusion, "Fixture decision 1")
            self.assertIn("@mcp-aofc", first.answer.evidence[0])
            self.assertIn("fixture-only evidence", first.answer.evidence[0])
            second = backend.reply_topic(first.session, "Question two")
            self.assertEqual(second.answer.conclusion, "Fixture decision 2")
            self.assertIn("Question two", second.answer.evidence[0])
            closed = backend.close_topic(second.session)
            self.assertEqual(closed.metadata.status, "closed")
            with self.assertRaises(TopicClosedError):
                backend.reply_topic(first.session, "stale open handle")

            # Chromium has been closed, but the run-owned profile persists.
            new = backend.start_topic(AdvisorTopic("Canary", "Owner handoff", "Question three"))
            self.assertEqual(new.answer.conclusion, "Fixture decision 3")
            self.assertNotEqual(new.session.metadata.session, closed.metadata.session)
            backend.close_topic(new.session)
        self.assertFalse(profile.exists())


if __name__ == "__main__":
    unittest.main()
