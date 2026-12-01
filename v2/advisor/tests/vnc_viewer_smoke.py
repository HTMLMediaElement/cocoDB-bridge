"""Opt-in GUI smoke: briefly opens only a Viewer, against a local fixture."""
from contextlib import contextmanager
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from v2.advisor.base import GEMINI_APP
from v2.advisor.login_gemini import main
from v2.advisor.profile import open_browser
from v2.advisor.vnc_viewer import open_viewer, socket_connected
from v2.advisor.webui_playwright import GeminiTransport


class AutoViewerFixtureSmoke(unittest.TestCase):
    def test_login_cli_opens_and_releases_the_exact_viewer_connection(self):
        html = Path(__file__).with_name("fixtures").joinpath("gemini_real.html").read_text(encoding="utf-8")
        attachments = []

        @contextmanager
        def fixture_browser(profile, **options):
            self.assertFalse(options["headless"])
            # Local request-intercepted fixture only; never contact the real proxy.
            options['proxy_server'] = None
            with open_browser(profile, **options) as context:
                def route(request):
                    if request.request.url == GEMINI_APP:
                        request.fulfill(status=200, content_type="text/html; charset=utf-8", body=html)
                    else:
                        request.abort()
                context.route("**/*", route)
                yield context

        @contextmanager
        def observed_viewer(info):
            with open_viewer(info) as process:
                self.assertTrue(socket_connected(process.pid, info))
                attachments.append((info, process.pid))
                print("Actual viewer RFB peer identity: PASS")
                yield process

        with tempfile.TemporaryDirectory(prefix="cocodb-auto-viewer-fixture-") as tmp:
            transport = GeminiTransport(profile_dir=Path(tmp) / "profile",
                                        executable_path=os.environ.get("COCODB_TEST_CHROMIUM"),
                                        _open_browser=fixture_browser, ready_timeout=10)
            with patch("v2.advisor.login_gemini.GeminiTransport", return_value=transport), \
                    patch("v2.advisor.login_gemini.open_viewer", side_effect=observed_viewer):
                self.assertEqual(main(["--timeout", "5"]), 0)
        self.assertEqual(len(attachments), 1)
        info, viewer_pid = attachments[0]
        self.assertFalse(info.socket.exists())
        self.assertFalse(Path("/tmp/.X11-unix/X" + info.display[1:]).exists())
        for pid in (viewer_pid, info.pid):
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        print("Viewer, Xvnc and owned private socket released")


if __name__ == "__main__":
    unittest.main()
