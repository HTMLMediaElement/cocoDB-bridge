"""Viewer-only display selection, exact socket attachment and login CLI wiring."""
from contextlib import contextmanager, redirect_stdout
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from v2.advisor.login_gemini import main
from v2.advisor.virtual_display import VirtualDisplay
from v2.advisor.vnc_viewer import _active_viewer_display, open_viewer, socket_connected


class ViewerTests(unittest.TestCase):
    def test_active_desktop_excludes_the_owned_virtual_display(self):
        props = ("User=1000\nType=x11\nActive=yes\nRemote=no\n"
                 "Class=user\nSeat=seat0\nDisplay=\n")
        with patch("v2.advisor.vnc_viewer.os.getuid", return_value=1000), \
                patch("v2.advisor.vnc_viewer.subprocess.run",
                      side_effect=[Mock(stdout="2\n"), Mock(stdout=props)]), \
                patch("pathlib.Path.glob", return_value=[Path("/tmp/.X11-unix/X0"),
                                                       Path("/tmp/.X11-unix/X250")]), \
                patch("pathlib.Path.is_socket", return_value=True):
            self.assertEqual(_active_viewer_display(":250"), ":0")

    def test_rfb_connection_requires_exact_peer_inodes(self):
        info = VirtualDisplay(":250", Path("/private/auth"), Path("/private/vnc.sock"), 101)
        # Viewer has an unrelated established X11 link too.
        server = 'u_str ESTAB 0 0 /private/vnc.sock 21 * 22 users:(("Xtigervnc",pid=101,fd=8))'
        unrelated = 'u_str ESTAB 0 0 * 30 * 31 users:(("viewer",pid=202,fd=3))'
        client = 'u_str ESTAB 0 0 * 22 * 21 users:(("viewer",pid=202,fd=4))'
        with patch("v2.advisor.vnc_viewer.subprocess.run",
                   side_effect=[Mock(stdout=server+"\n"+unrelated),
                                Mock(stdout=server+"\n"+unrelated+"\n"+client)]):
            self.assertFalse(socket_connected(202, info))
            self.assertTrue(socket_connected(202, info))

    def test_viewer_uses_separate_config_and_retains_virtual_geometry(self):
        info = VirtualDisplay(":250", Path("/private/auth"), Path("/private/vnc.sock"), 101)
        process = Mock(pid=202)
        process.poll.return_value = None
        configured = {"DISPLAY": ":0", "WAYLAND_DISPLAY": "not-used"}
        with patch("v2.advisor.vnc_viewer._viewer_binary", return_value=("/fixture/viewer", None)), \
                patch("v2.advisor.vnc_viewer.os.getenv",
                      side_effect=lambda name, default=None: configured.get(name, default)), \
                patch("v2.advisor.vnc_viewer.subprocess.Popen", return_value=process) as launch, \
                patch("v2.advisor.vnc_viewer.socket_connected", return_value=True):
            with open_viewer(info) as viewer:
                self.assertIs(viewer, process)
                args = launch.call_args.args[0]
                env = launch.call_args.kwargs["env"]
                self.assertEqual(args[-1], str(info.socket))
                self.assertIn("-RemoteResize=0", args)
                self.assertIn("-FullScreen=0", args)
                self.assertEqual(env["DISPLAY"], ":0")
                self.assertNotIn("WAYLAND_DISPLAY", env)
                self.assertNotEqual(env["HOME"], str(Path.home()))
                viewer_home = Path(env["HOME"])
            self.assertFalse(viewer_home.exists())
            process.terminate.assert_called_once()
            process.wait.assert_called_once_with(timeout=5)

    def test_login_cli_automatically_attaches_and_releases_viewer(self):
        info = VirtualDisplay(":250", Path("/private/auth"), Path("/private/vnc.sock"), 101)
        events = []

        @contextmanager
        def viewer(display):
            self.assertIs(display, info)
            events.append("viewer-open")
            try:
                yield Mock()
            finally:
                events.append("viewer-close")

        def login(timeout, on_display):
            events.append("browser-start")
            on_display(info)
            events.append("browser-close")
            return "logged_in"

        with patch("v2.advisor.login_gemini.GeminiTransport") as transport, \
                patch("v2.advisor.login_gemini.open_viewer", side_effect=viewer), \
                redirect_stdout(io.StringIO()) as output:
            transport.return_value.login.side_effect = login
            self.assertEqual(main(["--timeout", "600"]), 0)
            self.assertEqual(events, ["browser-start", "viewer-open", "browser-close", "viewer-close"])
            self.assertIn("VNC Viewer window opened", output.getvalue())
            self.assertNotIn(str(info.xauthority), output.getvalue())
        events.clear()
        with patch("v2.advisor.login_gemini.GeminiTransport") as transport, \
                patch("v2.advisor.login_gemini.open_viewer") as open_local, \
                redirect_stdout(io.StringIO()):
            transport.return_value.login.side_effect = login
            self.assertEqual(main(["--no-viewer"]), 0)
            open_local.assert_not_called()
            self.assertEqual(events, ["browser-start", "browser-close"])
