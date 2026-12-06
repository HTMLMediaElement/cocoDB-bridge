import unittest
from unittest.mock import Mock

from v2.advisor.base import AdvisorAnswer, AdvisorTopic
from v2.advisor.hapi_agy import HapiAgyBackend
from v2.advisor.opus_claude import OpusClaudeBackend
from v2.advisor.selector import AdvisorSelector, BackendUnavailableError


class AdvisorSelectorTests(unittest.TestCase):
    def setUp(self):
        self.hapi_transport, self.opus_transport = Mock(), Mock()
        self.hapi = HapiAgyBackend(self.hapi_transport)
        self.opus = OpusClaudeBackend(self.opus_transport)
        self.selector = AdvisorSelector((self.hapi, self.opus))

    def test_native_default_and_retired_backend_is_not_silently_skipped(self):
        self.assertIs(self.selector.select_neon(), self.hapi)
        with self.assertRaises(BackendUnavailableError):
            self.selector.select_neon(unavailable=("hapi_agy",))
        with self.assertRaises(BackendUnavailableError):
            self.selector.select_neon(priority=("webui_playwright", "hapi_agy"))

    def test_opus_is_explicit_owner_choice_only(self):
        with self.assertRaises(BackendUnavailableError):
            self.selector.select_neon(unavailable=("webui_playwright", "hapi_agy"))
        with self.assertRaises(BackendUnavailableError):
            self.selector.select_neon(priority=("opus_claude",))
        self.assertIs(self.selector.select_opus(), self.opus)
        self.opus_transport.start.assert_not_called()

    def test_session_remains_pinned_when_preference_changes(self):
        self.hapi_transport.start.return_value = ("neon-123", AdvisorAnswer("decision"))
        reply = self.selector.select_neon(priority=("hapi_agy",)).start_topic(AdvisorTopic("A", "B", "C"))
        self.assertIs(self.selector.select_neon(priority=("hapi_agy",)), self.hapi)
        self.assertIs(self.selector.for_session(reply.session), self.hapi)
        with self.assertRaises(BackendUnavailableError):
            AdvisorSelector((self.opus,)).for_session(reply.session)

    def test_unknown_start_result_is_not_retried_on_another_backend(self):
        self.hapi_transport.start.side_effect = TimeoutError("start response lost")
        with self.assertRaises(TimeoutError):
            self.selector.select_neon(priority=("hapi_agy",)).start_topic(AdvisorTopic("A", "B", "C"))
        self.hapi_transport.start.assert_called_once()
        self.opus_transport.start.assert_not_called()
