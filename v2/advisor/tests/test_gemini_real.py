"""Mock only the Playwright boundary; exercise real-mode DOM/identity contracts."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from v2.advisor.base import (AdvisorMetadata, AdvisorTopic, AdvisorUnavailableError, AuthRequiredError,
                             GEMINI_APP, UnconfirmedCloseError)
from v2.advisor.profile import (DedicatedProfile, MARKER, DEFAULT_GEMINI_PROXY,
                                browser_environment, configured_browser_proxy, open_browser)
from v2.advisor.virtual_display import VirtualDisplay
from v2.advisor.webui_playwright import (GeminiTransport, WebUIPlaywrightBackend, _SELECTOR_KEYS,
                                         load_selectors)

CHAT = GEMINI_APP + "/chat-one"


class VirtualTime:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class Locator:
    def __init__(self, page, name, index=None):
        self.page, self.name, self.index = page, name, index

    def count(self):
        return len(self.page.nodes(self.name))

    def nth(self, index):
        return Locator(self.page, self.name, index)

    def is_visible(self):
        return self.index < self.count()

    def is_editable(self):
        return self.name == "input" and self.is_visible()

    def click(self, **_):
        self.page.click(self.name)

    def fill(self, text, **_):
        self.page.prompt = text

    def evaluate(self, _):
        assert self.name == "response"
        return self.page.nodes("response")[self.index]


class FakePlaywrightError(RuntimeError):
    """Dependency-free stand-in for a Playwright Error during navigation."""
    __module__ = "playwright._impl._errors"


class Page:
    def __init__(self, clock, scenario="ready"):
        self.clock, self.scenario = clock, scenario
        self._url = GEMINI_APP
        self.history = []
        self.prompt = None
        self.sent_at = None
        self.chosen = "neon"
        self.menu_open = False
        self.stopped = False
        self.calls = []
        self.navigation_probe_failed = False

    @property
    def url(self):
        if self.scenario == "manual_login" and self.clock() >= 1:
            return GEMINI_APP
        if self.scenario == "manual_refused" and self.clock() >= .6:
            return "https://accounts.google.com/signin?ignored=opaque"
        if self.scenario == "manual_navigation":
            if .6 <= self.clock() < 1.4:
                return "https://accounts.google.com/signin"
            return GEMINI_APP
        return self._url

    def is_closed(self):
        return False

    def on(self, *_):
        pass

    def wait_for_timeout(self, milliseconds):
        self.clock.sleep(milliseconds / 1000)

    def goto(self, url, **_):
        self.calls.append(("goto", url))
        self._url = url
        if self.scenario in ("login", "manual_login"):
            self._url = "https://accounts.google.com/signin?ignored=opaque"
        elif self.scenario == "consent":
            self._url = "https://consent.google.com/"
        elif self.scenario in ("mismatch", "start_redirect"):
            self._url = GEMINI_APP + "/different-chat"
        elif self.scenario == "navigation_error":
            raise RuntimeError("private browser error detail")
        if url != GEMINI_APP:
            self.history = ["old decision"]
        return Mock(status=429 if self.scenario == "http_limit" else 200)

    def locator(self, selector):
        if self.scenario == "manual_navigation" and self.clock() >= .2 and not self.navigation_probe_failed:
            self.navigation_probe_failed = True
            raise FakePlaywrightError("synthetic DOM navigation interruption")
        return Locator(self, selector.removeprefix("#"))

    def nodes(self, name):
        ready = self.url.startswith(GEMINI_APP)
        if name in ("input", "account", "send", "model_menu"):
            return ["node"] if ready and not (name == "account" and self.scenario == "guest") else []
        if name == "login":
            return ["login"] if (self.scenario == "login_wall"
                                 or self.scenario == "manual_navigation" and self.clock() < 1.4
                                 or self.scenario == "manual_refused") else []
        if name == "auth_refused":
            return ["refusal banner"] if self.scenario == "manual_refused" else []
        if name == "error":
            return ["error"] if self.scenario == "limit_banner" else []
        if name == "consent":
            return ["consent"] if self.scenario == "consent_wall" else []
        if name == "selected_" + self.chosen:
            return ["selected"]
        if name in ("model_pro", "model_neon"):
            return ["option"] if self.menu_open else []
        elapsed = self.clock() - self.sent_at if self.sent_at is not None else -1
        if name == "stop":
            if self.scenario in ("close_busy", "close_stuck") and not self.stopped:
                return ["stop"]
            return ["stop"] if 0 <= elapsed < 0.8 else []
        if name == "tool_busy":
            return ["tool"] if 0.8 <= elapsed < 1.6 else []
        if name == "response":
            if self.sent_at is None or self.scenario == "stale":
                return self.history
            return self.history + ["partial" if elapsed < 1.6 else "## Decision\n\n**final**"]
        if name == "complete":
            return ["copy"] * (len(self.history) + (elapsed >= 1.6 and self.scenario != "stale"))
        return []

    def click(self, name):
        self.calls.append(("click", name))
        if name == "model_menu":
            self.menu_open = True
        elif name.startswith("model_"):
            self.chosen = name.removeprefix("model_")
            self.menu_open = False
        elif name == "send":
            self.sent_at = self.clock()
            self._url = CHAT + "?hl=en"
        elif name == "stop" and self.scenario != "close_stuck":
            self.stopped = True


class GeminiRealTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="cocodb-gemini-unit-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.selectors = self.root / "selectors.json"
        self.selectors.write_text(json.dumps({key: ["#" + key] for key in _SELECTOR_KEYS}))
        self.env = patch.dict(os.environ, {"COCODB_GEMINI_DIAGNOSTICS": str(self.root / "diagnostics")})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.opened = []
        self.closed = []
        self.topic = AdvisorTopic("Decision", "Owner Context Package", "Choose?")

    def transport(self, scenario="ready", *, close_error=False, model="pro"):
        clock = VirtualTime()
        page = Page(clock, scenario)
        context = Mock()
        context.new_page.return_value = page
        context.pages = [page]

        @contextmanager
        def browser(profile, **options):
            self.opened.append((profile.path, options))
            try:
                yield context
            finally:
                self.closed.append(page)
                if close_error:
                    raise RuntimeError("private close detail")

        transport = GeminiTransport(profile_dir=self.root / "profile", selectors_path=self.selectors,
                                    model=model, proxy_server=DEFAULT_GEMINI_PROXY, ready_timeout=3, timeout=6, poll=.2,
                                    _open_browser=browser, _clock=clock, _sleep=clock.sleep)
        return transport, page, clock

    def test_streaming_tool_wait_stability_model_and_canonical_chat(self):
        transport, page, clock = self.transport()
        reply = WebUIPlaywrightBackend(transport).start_topic(self.topic)
        self.assertEqual(reply.session.metadata.session, CHAT)
        self.assertIn(CHAT, reply.to_comment())
        self.assertEqual(reply.answer.conclusion, "## Decision\n\n**final**")
        self.assertIn("@mcp-aofc", page.prompt)
        self.assertIn("Owner Context Package", page.prompt)
        self.assertEqual(page.chosen, "pro")
        self.assertGreaterEqual(clock(), page.sent_at + 1.6 + 2.5)
        self.assertEqual(len(self.closed), 1)
        self.assertFalse(self.opened[0][1]["headless"])
        self.assertNotIn("on_display", self.opened[0][1])

    def test_reply_reopens_saved_url_and_does_not_reuse_previous_response(self):
        transport, page, _ = self.transport()
        answer = transport.reply(CHAT, "Why?")
        self.assertEqual(page.calls[0], ("goto", CHAT))
        self.assertFalse(self.opened[-1][1]["headless"])
        self.assertNotIn("on_display", self.opened[-1][1])
        self.assertIn("@mcp-aofc", page.prompt)
        self.assertIn("Why?", page.prompt)
        self.assertEqual(answer.conclusion, "## Decision\n\n**final**")
        transport, page, _ = self.transport("stale")
        with self.assertRaisesRegex(AdvisorUnavailableError, "stable completed"):
            transport.reply(CHAT, "Why?")
        self.assertEqual(len(self.closed), 2)

    def test_auth_and_consent_limit_and_guest_are_distinct(self):
        for scenario, error in (("login", AuthRequiredError), ("login_wall", AuthRequiredError),
                                ("consent", AdvisorUnavailableError), ("consent_wall", AdvisorUnavailableError),
                                ("http_limit", AdvisorUnavailableError), ("limit_banner", AdvisorUnavailableError),
                                ("guest", AdvisorUnavailableError)):
            with self.subTest(scenario=scenario):
                transport, page, _ = self.transport(scenario)
                with self.assertRaises(error) as caught:
                    transport.start(self.topic)
                if error == AdvisorUnavailableError:
                    self.assertNotIsInstance(caught.exception, AuthRequiredError)
                self.assertFalse(caught.exception.submitted)
                self.assertIsNone(page.prompt)
                self.assertNotIn("opaque", str(caught.exception))
        self.assertEqual(len(self.closed), 7)

    def test_reply_rejects_changed_chat_and_bad_url(self):
        transport, page, _ = self.transport("mismatch")
        with self.assertRaisesRegex(AdvisorUnavailableError, "identity changed"):
            transport.reply(CHAT, "Why?")
        self.assertIsNone(page.prompt)
        for bad in ("https://other.invalid/app/chat", CHAT + "?x=1", "/app/../chat"):
            with self.assertRaises(ValueError):
                transport.reply(bad, "Why?")
            with self.assertRaises(ValueError):
                AdvisorMetadata("neon", "webui_playwright", bad)

    def test_new_topic_does_not_send_to_redirected_history(self):
        transport, page, _ = self.transport("start_redirect")
        with self.assertRaisesRegex(AdvisorUnavailableError, "fresh Gemini chat"):
            transport.start(self.topic)
        self.assertIsNone(page.prompt)

    def test_confirmed_close_and_timeout_and_context_close_failure(self):
        transport, page, _ = self.transport("close_busy")
        self.assertIs(transport.close(CHAT), True)
        self.assertIn(("click", "stop"), page.calls)
        transport, _, _ = self.transport("close_stuck")
        with self.assertRaises(UnconfirmedCloseError):
            transport.close(CHAT)
        transport, _, _ = self.transport("close_busy", close_error=True)
        with self.assertRaises(AdvisorUnavailableError) as caught:
            transport.close(CHAT)
        self.assertNotIn("private close detail", str(caught.exception))
        self.assertEqual(len(self.closed), 3)

    def test_selector_schema_and_navigation_diagnostics_are_sanitized(self):
        transport, page, _ = self.transport("navigation_error")
        with self.assertRaises(AdvisorUnavailableError) as caught:
            transport.start(self.topic)
        self.assertNotIn("private browser error detail", str(caught.exception))
        reports = list((self.root / "diagnostics").glob("*.json"))
        self.assertEqual(len(reports), 1)
        record = json.loads(reports[0].read_text())
        self.assertEqual(record["phase"], "navigation")
        self.assertNotIn("prompt", record)
        self.selectors.write_text("{}")
        with self.assertRaisesRegex(AdvisorUnavailableError, "selector table"):
            load_selectors(self.selectors)

    def test_pre_existing_custom_selector_table_keeps_default_refusal_check(self):
        table = json.loads(self.selectors.read_text())
        del table["auth_refused"]
        self.selectors.write_text(json.dumps(table))
        self.assertEqual(load_selectors(self.selectors)["auth_refused"],
                         load_selectors()["auth_refused"])

    def test_all_real_operations_use_the_same_explicit_proxy(self):
        for action in (lambda t: t.start(self.topic), lambda t: t.reply(CHAT, "Why?"),
                       lambda t: t.close(CHAT), lambda t: t.health(),
                       lambda t: t.login(timeout=3)):
            transport, _, _ = self.transport()
            action(transport)
            self.assertEqual(self.opened[-1][1]["proxy_server"], DEFAULT_GEMINI_PROXY)
        self.assertEqual(len(self.closed), 5)

    def test_invalid_proxy_stops_before_browser_start(self):
        transport, page, _ = self.transport()
        transport.proxy_server = "http://userinfo@localhost:1090"
        with self.assertRaisesRegex(AdvisorUnavailableError, "invalid browser proxy") as caught:
            transport.start(self.topic)
        self.assertNotIn("userinfo", str(caught.exception))
        self.assertEqual(self.opened, [])
        self.assertIsNone(page.prompt)

    def test_manual_sign_in_survives_playwright_navigation_probe_error(self):
        transport, page, clock = self.transport("manual_navigation")
        self.assertEqual(transport.login(timeout=3), "logged_in")
        self.assertTrue(page.navigation_probe_failed)
        self.assertGreaterEqual(clock(), 1.4)
        self.assertIsNone(page.prompt)
        self.assertEqual(len(self.closed), 1)

    def test_manual_login_stops_on_explicit_google_signin_refusal(self):
        transport, page, clock = self.transport("manual_refused")
        with self.assertRaisesRegex(AuthRequiredError, "Google sign-in was refused") as caught:
            transport.login(timeout=600)
        self.assertEqual(caught.exception.code, "auth_required")
        self.assertFalse(caught.exception.submitted)
        self.assertIn("accounts.google.com/<login>", str(caught.exception))
        self.assertNotIn("opaque", str(caught.exception))
        self.assertLess(clock(), 3)
        self.assertIsNone(page.prompt)
        self.assertEqual(self.closed, [page])

    def test_manual_login_wait_is_bounded_and_provider_errors_are_not_hidden(self):
        transport, page, clock = self.transport("login")
        self.assertEqual(transport.login(timeout=1), "timeout")
        self.assertGreaterEqual(clock(), 1)
        self.assertIsNone(page.prompt)
        transport, page, _ = self.transport("limit_banner")
        with self.assertRaisesRegex(AdvisorUnavailableError, "limit/error"):
            transport.login(timeout=3)
        self.assertIsNone(page.prompt)
        self.assertEqual(len(self.closed), 2)

    def test_health_never_sends_and_headed_login_waits_for_manual_ready(self):
        transport, page, _ = self.transport("login")
        health = transport.health()
        self.assertEqual(health["status"], "auth_required")
        self.assertFalse(self.opened[-1][1]["headless"])
        self.assertNotIn("on_display", self.opened[-1][1])
        self.assertIsNone(page.prompt)
        self.assertFalse((self.root / "diagnostics").exists())
        transport, page, clock = self.transport("manual_login")
        self.assertEqual(transport.login(timeout=3), "logged_in")
        self.assertGreaterEqual(clock(), 1)
        self.assertFalse(self.opened[-1][1]["headless"])
        self.assertTrue(self.opened[-1][1]["create"])
        self.assertIsNone(page.prompt)
        self.assertEqual(len(self.closed), 2)


class ProfileTests(unittest.TestCase):
    def test_proxy_configuration_is_explicit_and_credential_free(self):
        with patch("v2.advisor.profile.os.getenv", side_effect=lambda name, default=None: default):
            self.assertEqual(configured_browser_proxy(), DEFAULT_GEMINI_PROXY)
        self.assertEqual(configured_browser_proxy("socks5://localhost:1080"), "socks5://localhost:1080")
        for bad in ("", "direct", "localhost:1090", "http://localhost:0",
                    "http://localhost:65536", "http://userinfo@localhost:1090",
                    "http://localhost:1090/path"):
            with self.assertRaises(AdvisorUnavailableError):
                configured_browser_proxy(bad)

    def test_lock_create_release_and_reject_unowned_and_daily_paths(self):
        with tempfile.TemporaryDirectory(prefix="cocodb-gemini-lock-") as tmp:
            root = Path(tmp)
            path = root / "owned-profile"
            profile = DedicatedProfile(path)
            with self.assertRaises(AuthRequiredError):
                with profile.locked():
                    pass
            self.assertFalse(path.exists())
            with profile.locked(create=True):
                self.assertTrue((path / MARKER).is_file())
                with self.assertRaisesRegex(AdvisorUnavailableError, "in use"):
                    with DedicatedProfile(path).locked():
                        pass
            with profile.locked():
                pass
            unowned = root / "unowned"
            unowned.mkdir(mode=0o700)
            with self.assertRaisesRegex(AdvisorUnavailableError, "not a cocoDB-owned"):
                with DedicatedProfile(unowned).locked(create=True):
                    pass
            self.assertFalse((unowned / MARKER).exists())
            with patch("pathlib.Path.home", return_value=root / "home"):
                with self.assertRaisesRegex(AdvisorUnavailableError, "normal browser"):
                    DedicatedProfile(root / "home/.config/google-chrome/Default")

    def test_browser_environment_ignores_the_physical_display(self):
        configured = {"DISPLAY": ":0", "WAYLAND_DISPLAY": "real-wayland",
                      "XAUTHORITY": "/not-used/physical-authority",
                      "DBUS_SESSION_BUS_ADDRESS": "not-used-desktop-bus",
                      "XDG_RUNTIME_DIR": "/not-used/desktop-runtime", "LANG": "different-locale"}
        with tempfile.TemporaryDirectory(prefix="cocodb-display-") as tmp:
            info = VirtualDisplay(":220", Path(tmp) / "private-authority", Path(tmp) / "vnc.sock", 99)
            with patch("v2.advisor.profile.os.getenv",
                       side_effect=lambda name, default=None: configured.get(name, default)) as getenv:
                headless = browser_environment(Path(tmp))
                headed = browser_environment(Path(tmp), display=info)
                self.assertNotIn("DISPLAY", headless)
                self.assertNotIn("XAUTHORITY", headless)
                self.assertEqual(headed["DISPLAY"], ":220")
                self.assertEqual(headed["XAUTHORITY"], str(info.xauthority))
                self.assertNotIn("WAYLAND_DISPLAY", headed)
                self.assertEqual(headed["HOME"], str(Path(tmp) / ".browser-home"))
                self.assertFalse({"DISPLAY", "WAYLAND_DISPLAY", "XAUTHORITY",
                                  "DBUS_SESSION_BUS_ADDRESS", "XDG_RUNTIME_DIR", "LANG"} &
                                 {call.args[0] for call in getenv.call_args_list})
                self.assertNotIn("DBUS_SESSION_BUS_ADDRESS", headed)
                self.assertEqual(headed["XDG_RUNTIME_DIR"], str(Path(tmp) / ".browser-home/runtime"))
                self.assertEqual(headed["LANG"], "C.UTF-8")

    def test_headed_owns_virtual_display_until_chrome_cleanup(self):
        with tempfile.TemporaryDirectory(prefix="cocodb-display-") as tmp:
            root = Path(tmp)
            info = VirtualDisplay(":221", root / "private-authority", root / "vnc.sock", 99)
            lifecycle = []

            @contextmanager
            def desktop():
                lifecycle.append("virtual-start")
                try:
                    yield info
                finally:
                    lifecycle.append("virtual-stop")

            driver = Mock()
            launch = driver.chromium.launch_persistent_context
            launch.return_value.close.side_effect = lambda: lifecycle.append("context-close")
            driver.stop.side_effect = lambda: lifecycle.append("driver-stop")
            announce = Mock()
            profile = DedicatedProfile(root / "profile")
            with patch("v2.advisor.profile.virtual_display", side_effect=desktop):
                with open_browser(profile, headless=False, create=True,
                                  playwright_start=lambda: driver, on_display=announce):
                    lifecycle.append("window-ready")
            self.assertEqual(lifecycle, ["virtual-start", "window-ready", "context-close",
                                         "driver-stop", "virtual-stop"])
            announce.assert_called_once_with(info)
            options = launch.call_args.kwargs
            self.assertFalse(options["headless"])
            self.assertTrue(options["chromium_sandbox"])
            self.assertEqual(options["env"]["DISPLAY"], ":221")
            self.assertIn("--ozone-platform=x11", options["args"])
            self.assertNotIn("--no-sandbox", options["args"])

    def test_headed_launch_failure_also_releases_virtual_display(self):
        with tempfile.TemporaryDirectory(prefix="cocodb-display-") as tmp:
            root = Path(tmp)
            info = VirtualDisplay(":222", root / "private-authority", root / "vnc.sock", 99)
            stopped = []

            @contextmanager
            def desktop():
                try:
                    yield info
                finally:
                    stopped.append(True)

            driver = Mock()
            driver.chromium.launch_persistent_context.side_effect = RuntimeError("launch error")
            with patch("v2.advisor.profile.virtual_display", side_effect=desktop):
                with self.assertRaises(RuntimeError):
                    with open_browser(DedicatedProfile(root / "profile"), headless=False, create=True,
                                      playwright_start=lambda: driver):
                        pass
            self.assertEqual(stopped, [True])
            driver.stop.assert_called_once()

    def test_browser_cleanup_on_launch_and_context_close_failure(self):
        with tempfile.TemporaryDirectory(prefix="cocodb-gemini-cleanup-") as tmp:
            profile = DedicatedProfile(Path(tmp) / "profile")
            driver = Mock()
            launch = driver.chromium.launch_persistent_context
            launch.side_effect = RuntimeError("launch error")
            with self.assertRaises(RuntimeError):
                with open_browser(profile, headless=True, create=True, playwright_start=lambda: driver):
                    pass
            driver.stop.assert_called_once()
            launch.side_effect = None
            launch.return_value.close.side_effect = RuntimeError("close error")
            driver.reset_mock()
            with self.assertRaises(RuntimeError):
                with open_browser(profile, headless=True, playwright_start=lambda: driver,
                                  proxy_server=DEFAULT_GEMINI_PROXY):
                    pass
            driver.stop.assert_called_once()
            options = launch.call_args.kwargs
            self.assertEqual(options["proxy"], {"server": DEFAULT_GEMINI_PROXY})
            self.assertTrue(options["chromium_sandbox"])
            self.assertNotIn("--no-sandbox", options["args"])
            self.assertEqual(options["user_data_dir"], str(profile.path))
            with profile.locked():
                pass
