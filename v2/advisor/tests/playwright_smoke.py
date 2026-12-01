"""Optional real Chromium smoke, entirely against the offline HTML fixture."""

from contextlib import contextmanager
import os
import tempfile
from pathlib import Path
import unittest

from v2.advisor.base import AdvisorTopic, GEMINI_APP, TopicClosedError
from v2.advisor.profile import DedicatedProfile, open_browser
from v2.advisor.webui_playwright import GeminiTransport, PlaywrightFixtureTransport, WebUIPlaywrightBackend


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


    def test_real_transport_dom_and_saved_chat_against_intercepted_fixture(self):
        html = Path(__file__).with_name("fixtures").joinpath("gemini_real.html").read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory(prefix="cocodb-gemini-real-fixture-") as tmp:
            profile = DedicatedProfile(Path(tmp) / "profile")
            with profile.locked(create=True):
                pass

            @contextmanager
            def fixture_browser(profile, **options):
                # All real operations use the same virtual display path
                # as login, but there is no viewer for unattended work.
                self.assertFalse(options["headless"])
                self.assertNotIn("on_display", options)
                # Intercept every request; no live Gemini/login/tunnel.
                # Local request-intercepted fixture only; never contact the real proxy.
                options['proxy_server'] = None
                with open_browser(profile, **options) as context:
                    def route(request):
                        url = request.request.url
                        if url == GEMINI_APP or url.startswith(GEMINI_APP + "/fixture-chat-"):
                            request.fulfill(status=200, content_type="text/html; charset=utf-8", body=html)
                        else:
                            request.abort()
                    context.route("**/*", route)
                    yield context

            transport = GeminiTransport(profile_dir=profile.path, model="pro",
                                        executable_path=os.environ.get("COCODB_TEST_CHROMIUM"),
                                        _open_browser=fixture_browser, timeout=15, ready_timeout=10)
            backend = WebUIPlaywrightBackend(transport)
            first = backend.start_topic(AdvisorTopic("Canary", "Local fixture Context Package", "Question one"))
            self.assertIn("## Decision 1", first.answer.conclusion)
            self.assertIn("**Pro**", first.answer.conclusion)
            self.assertIn("@mcp-aofc", first.answer.conclusion)
            self.assertIn("Local fixture Context Package", first.answer.conclusion)
            self.assertIn("fixture-code", first.answer.conclusion)
            self.assertEqual(first.session.metadata.session, GEMINI_APP + "/fixture-chat-1")
            # A fresh browser loads the persisted fixture chat URL and waits
            # for the new assistant response, not the old copy button/text.
            second = backend.reply_topic(first.session, "Question two")
            self.assertIn("## Decision 2", second.answer.conclusion)
            self.assertIn("Question two", second.answer.conclusion)
            self.assertNotIn("Decision 1", second.answer.conclusion)
            self.assertEqual(second.session, first.session)
            self.assertEqual(backend.close_topic(second.session).metadata.status, "closed")
            with profile.locked():
                pass


if __name__ == "__main__":
    unittest.main()
