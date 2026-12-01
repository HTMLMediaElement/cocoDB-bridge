import unittest
from unittest.mock import Mock

from v2.advisor.base import AdvisorAnswer, AdvisorTopic
from v2.advisor.hapi_agy import HapiAgyBackend
from v2.advisor.opus_claude import OpusClaudeBackend
from v2.advisor.selector import AdvisorSelector, BackendUnavailableError
from v2.advisor.webui_playwright import WebUIPlaywrightBackend


class AdvisorSelectorTests(unittest.TestCase):
    def setUp(self):
        self.webui_transport, self.hapi_transport, self.opus_transport = Mock(), Mock(), Mock()
        self.webui = WebUIPlaywrightBackend(self.webui_transport)
        self.hapi = HapiAgyBackend(self.hapi_transport)
        self.opus = OpusClaudeBackend(self.opus_transport)
        self.selector = AdvisorSelector((self.webui, self.hapi, self.opus))

    def test_priority_and_explicit_neon_fallback(self):
        self.assertIs(self.selector.select_neon(), self.hapi)
        with self.assertRaises(BackendUnavailableError):
            self.selector.select_neon(unavailable=("hapi_agy",))
        web_first = ("webui_playwright", "hapi_agy")
        self.assertIs(self.selector.select_neon(priority=web_first), self.webui)
        self.assertIs(self.selector.select_neon(priority=web_first, unavailable=("webui_playwright",)), self.hapi)
        self.assertIs(self.selector.select_neon(priority=("hapi_agy", "webui_playwright")), self.hapi)
        self.assertIs(self.selector.select_neon(), self.hapi)

    def test_opus_is_explicit_owner_choice_only(self):
        with self.assertRaises(BackendUnavailableError):
            self.selector.select_neon(unavailable=("webui_playwright", "hapi_agy"))
        with self.assertRaises(BackendUnavailableError):
            self.selector.select_neon(priority=("opus_claude",))
        self.assertIs(self.selector.select_opus(), self.opus)
        self.opus_transport.start.assert_not_called()

    def test_session_remains_pinned_when_preference_changes(self):
        self.webui_transport.start.return_value = ("webui-123", AdvisorAnswer("decision"))
        reply = self.selector.select_neon(priority=("webui_playwright",)).start_topic(AdvisorTopic("A", "B", "C"))
        self.assertIs(self.selector.select_neon(priority=("hapi_agy",)), self.hapi)
        self.assertIs(self.selector.for_session(reply.session), self.webui)
        with self.assertRaises(BackendUnavailableError):
            AdvisorSelector((self.hapi, self.opus)).for_session(reply.session)

    def test_unknown_start_result_is_not_retried_on_another_backend(self):
        self.webui_transport.start.side_effect = TimeoutError("start response lost")
        with self.assertRaises(TimeoutError):
            self.selector.select_neon(priority=("webui_playwright",)).start_topic(AdvisorTopic("A", "B", "C"))
        self.webui_transport.start.assert_called_once()
        self.hapi_transport.start.assert_not_called()
        self.opus_transport.start.assert_not_called()
