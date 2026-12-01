"""Opt-in actual Xvnc/Chrome login lifecycle against an intercepted local fixture."""
from contextlib import contextmanager
import os
from pathlib import Path
import socket
import stat
import subprocess
import tempfile
import unittest

from v2.advisor.base import GEMINI_APP
from v2.advisor.profile import open_browser
from v2.advisor.webui_playwright import GeminiTransport


class VirtualDisplayFixtureSmoke(unittest.TestCase):
    def test_virtual_login_uses_private_vnc_socket_and_releases_display(self):
        html = Path(__file__).with_name("fixtures").joinpath("gemini_real.html").read_text(encoding="utf-8")
        displays = []

        @contextmanager
        def fixture_browser(profile, **options):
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

        def check_display(info):
            displays.append(info)
            number = int(info.display[1:])
            self.assertIn(number, range(200, 300))
            self.assertEqual(stat.S_IMODE(info.socket.stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(info.socket.parent.stat().st_mode), 0o700)
            # Read only the protocol greeting, never a screenshot or browser data.
            with socket.socket(socket.AF_UNIX) as conn:
                conn.settimeout(3)
                conn.connect(str(info.socket))
                self.assertTrue(conn.recv(12).startswith(b"RFB "))
            listeners = subprocess.check_output(["ss", "-ltnp"], text=True)
            self.assertFalse(any(f"pid={info.pid}," in line for line in listeners.splitlines()))
            self.assertTrue(Path(f"/tmp/.X11-unix/X{number}").is_socket())
            print(f"Private virtual display {info.display}, RFB greeting PASS, TCP listeners 0")

        with tempfile.TemporaryDirectory(prefix="cocodb-vnc-login-fixture-") as tmp:
            transport = GeminiTransport(profile_dir=Path(tmp) / "profile",
                                        executable_path=os.environ.get("COCODB_TEST_CHROMIUM"),
                                        _open_browser=fixture_browser, ready_timeout=10)
            self.assertEqual(transport.login(timeout=5, on_display=check_display), "logged_in")
        self.assertEqual(len(displays), 1)
        info = displays[0]
        self.assertFalse(info.socket.exists())
        self.assertFalse(Path("/tmp/.X11-unix/X" + info.display[1:]).exists())
        with self.assertRaises(ProcessLookupError):
            os.kill(info.pid, 0)
        print("Owned Xvnc, UNIX endpoint and X11 display released")


if __name__ == "__main__":
    unittest.main()
