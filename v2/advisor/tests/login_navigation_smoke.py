"""Opt-in real Playwright navigation-race fixture; never visits a live login page."""
from contextlib import contextmanager
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from v2.advisor.base import AuthRequiredError, GEMINI_APP
from v2.advisor.profile import open_browser
from v2.advisor.webui_playwright import GeminiTransport, GeminiUI


class ManualNavigationFixtureSmoke(unittest.TestCase):
    def test_explicit_signin_refusal_stops_the_browser(self):
        # All requests are fulfilled locally. This verifies the public
        # refusal-banner selector, not Google's actual authentication flow.
        refusal_url = "https://accounts.google.com/fixture-refused?ignored=fixture-only"
        login_page = (
            "<!doctype html><button>Sign in</button>"
            f"<script>setTimeout(() => location.href={refusal_url!r}, 300);</script>"
        )
        refusal_page = (
            "<!doctype html><h1>Couldn't sign you in</h1>"
            "<p>This browser or app may not be secure. <a>Learn more</a></p>"
        )
        displays = []

        @contextmanager
        def fixture_browser(profile, **options):
            options["proxy_server"] = None
            with open_browser(profile, **options) as context:
                def route(request):
                    body = {GEMINI_APP: login_page, refusal_url: refusal_page}.get(request.request.url)
                    if body is None:
                        request.abort()
                    else:
                        request.fulfill(status=200, content_type="text/html; charset=utf-8", body=body)
                context.route("**/*", route)
                yield context

        with tempfile.TemporaryDirectory(prefix="cocodb-login-refusal-fixture-") as tmp:
            transport = GeminiTransport(profile_dir=Path(tmp) / "profile",
                                        executable_path=os.environ.get("COCODB_TEST_CHROMIUM"),
                                        _open_browser=fixture_browser, ready_timeout=10)
            with self.assertRaisesRegex(AuthRequiredError, "Google sign-in was refused") as caught:
                transport.login(timeout=6, on_display=displays.append)
            self.assertEqual(caught.exception.code, "auth_required")
            self.assertFalse(caught.exception.submitted)
            self.assertNotIn("fixture-only", str(caught.exception))
        self.assertEqual(len(displays), 1)
        self.assertFalse(displays[0].socket.exists())
        with self.assertRaises(ProcessLookupError):
            os.kill(displays[0].pid, 0)

    def test_manual_sign_in_remains_open_across_a_real_navigation_error(self):
        signed_in = Path(__file__).with_name("fixtures").joinpath("gemini_real.html").read_text(encoding="utf-8")
        login_page = """<!doctype html><button id="login" onclick=
          "location.href='https://accounts.google.com/fixture-signin'">Sign in</button>"""
        account_page = """<!doctype html><h1>Local sign-in fixture</h1><script>
          setTimeout(() => location.href='https://gemini.google.com/app?fixture-ready=1', 500);
          </script>"""
        interrupted = []

        @contextmanager
        def fixture_browser(profile, **options):
            # Local request-intercepted fixture only; never contact the real proxy.
            options['proxy_server'] = None
            with open_browser(profile, **options) as context:
                def route(request):
                    url = request.request.url
                    body = {GEMINI_APP: login_page,
                            GEMINI_APP + "?fixture-ready=1": signed_in,
                            "https://accounts.google.com/fixture-signin": account_page}.get(url)
                    if body is None:
                        request.abort()
                    else:
                        request.fulfill(status=200, content_type="text/html; charset=utf-8", body=body)
                context.route("**/*", route)
                yield context

        original = GeminiUI.ready
        def ready(ui):
            if interrupted:
                return original(ui)
            try:
                return original(ui)
            except AuthRequiredError:
                # Emulate a user click only on our intercepted local fixture.
                # The in-flight JS probe is destroyed by that navigation.
                try:
                    ui.page.evaluate("""() => {
                      document.querySelector('#login').click();
                      return new Promise(resolve => setTimeout(resolve, 2000));
                    }""")
                except Exception as exc:
                    interrupted.append(type(exc).__name__)
                    raise
                self.fail("fixture failed to induce a Playwright navigation error")

        with tempfile.TemporaryDirectory(prefix="cocodb-login-navigation-fixture-") as tmp:
            transport = GeminiTransport(profile_dir=Path(tmp) / "profile",
                                        executable_path=os.environ.get("COCODB_TEST_CHROMIUM"),
                                        _open_browser=fixture_browser, ready_timeout=10)
            with patch.object(GeminiUI, "ready", ready):
                self.assertEqual(transport.login(timeout=6), "logged_in")
        self.assertTrue(interrupted)
        print("Local sign-in navigation interruption class:", interrupted[0])


if __name__ == "__main__":
    unittest.main()
