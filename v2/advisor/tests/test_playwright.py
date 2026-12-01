import json
from pathlib import Path
import unittest
from unittest.mock import Mock

from v2.advisor.base import AdvisorTopic, TopicClosedError
from v2.advisor.webui_playwright import PlaywrightFixtureTransport, WebUIPlaywrightBackend


FIXTURE_HTML = Path(__file__).with_name("fixtures").joinpath("gemini.html").read_text(encoding="utf-8")


class PlaywrightProtocolTests(unittest.TestCase):
    def test_isolated_profile_and_tunnel_contract(self):
        playwright = Mock()
        launch = playwright.chromium.launch_persistent_context
        context = launch.return_value
        page = context.new_page.return_value
        page.is_closed.return_value = True
        prompt, response, send = Mock(), Mock(), Mock()
        page.get_by_test_id.side_effect = {"prompt": prompt, "response": response, "send": send}.__getitem__
        response.get_attribute.return_value = "0"
        response.text_content.return_value = json.dumps({
            "conclusion": "fixture decision", "evidence": ["fixture"], "pending": []
        })
        tunnel = Mock()
        tunnel.read_context.return_value = "read-only fixture evidence"
        start_playwright = Mock(return_value=playwright)
        topic = AdvisorTopic("A topic", "Owner context", "Initial question")

        with PlaywrightFixtureTransport(FIXTURE_HTML, tunnel, playwright_start=start_playwright) as transport:
            profile = transport.profile_dir
            backend = WebUIPlaywrightBackend(transport)
            first = backend.start_topic(topic)
            self.assertEqual(first.answer.conclusion, "fixture decision")
            self.assertEqual(first.session.metadata.backend, "webui_playwright")
            tunnel.read_context.assert_called_with(topic, "Initial question")
            sent = prompt.fill.call_args.args[0]
            self.assertIn("@mcp-aofc", sent)
            self.assertIn("Owner context", sent)
            self.assertIn("read-only fixture evidence", sent)
            send.click.assert_called_once()
            page.wait_for_function.assert_called_once()

            route_handler = context.route.call_args.args[1]
            fixture_route = Mock()
            fixture_route.request.url = page.goto.call_args.args[0]
            route_handler(fixture_route)
            self.assertEqual(fixture_route.fulfill.call_args.kwargs["body"], FIXTURE_HTML)
            external_route = Mock()
            external_route.request.url = "https://unrelated.invalid/"
            route_handler(external_route)
            external_route.abort.assert_called_once()

            follow_up = backend.reply_topic(first.session, "Follow-up question")
            self.assertEqual(follow_up.session, first.session)
            self.assertIn("Follow-up question", prompt.fill.call_args.args[0])
            closed = backend.close_topic(first.session)
            self.assertEqual(closed.metadata.status, "closed")
            context.close.assert_called_once()
            playwright.stop.assert_called_once()
            with self.assertRaises(TopicClosedError):
                backend.reply_topic(closed, "don't reopen")

            new = backend.start_topic(topic)
            self.assertNotEqual(new.session.metadata.session, first.session.metadata.session)
            self.assertEqual(launch.call_count, 2)
            self.assertEqual([call.kwargs["user_data_dir"] for call in launch.call_args_list],
                             [str(profile), str(profile)])
            self.assertTrue(launch.call_args.kwargs["headless"])
            backend.close_topic(new.session)

        self.assertFalse(profile.exists())

    def test_failed_topic_start_closes_unowned_browser(self):
        playwright = Mock()
        context = playwright.chromium.launch_persistent_context.return_value
        page = context.new_page.return_value
        page.goto.side_effect = TimeoutError("fixture navigation did not finish")

        with PlaywrightFixtureTransport(FIXTURE_HTML, Mock(), playwright_start=lambda: playwright) as transport:
            with self.assertRaises(TimeoutError):
                WebUIPlaywrightBackend(transport).start_topic(AdvisorTopic("A", "B", "C"))
            # A start that returned no session must not leave a browser running.
            page.close.assert_called_once()
            context.close.assert_called_once()
            playwright.stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()
