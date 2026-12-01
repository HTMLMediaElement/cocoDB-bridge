"""Unit tests of the private virtual display lifecycle, with no real GUI/network."""
from pathlib import Path
import socket
import stat
import subprocess
import unittest
from unittest.mock import Mock, patch

from v2.advisor.base import AdvisorUnavailableError
from v2.advisor.virtual_display import virtual_display


class VirtualDisplayTests(unittest.TestCase):
    def test_private_unix_endpoint_and_owned_cleanup(self):
        self._check_endpoint(0o600, expect_error=False)

    def test_unsafe_endpoint_does_not_escape_and_stops_server(self):
        self._check_endpoint(0o666, expect_error=True)

    def _check_endpoint(self, mode, *, expect_error):
        process = Mock(pid=1234, returncode=None)
        process.poll.return_value = None
        created = {}
        connections = []
        original_is_socket = Path.is_socket

        def is_socket(path):
            return str(path) == "/tmp/.X11-unix/X250" or original_is_socket(path)

        def start(args, **kwargs):
            endpoint = Path(args[args.index("-rfbunixpath") + 1])
            listener = socket.socket(socket.AF_UNIX)
            listener.bind(str(endpoint))
            listener.close()
            endpoint.chmod(mode)
            created["endpoint"] = endpoint
            connections.append((args, kwargs))
            return process

        with patch("v2.advisor.virtual_display._server_binary", return_value="/fixture/Xtigervnc"), \
                patch("v2.advisor.virtual_display._free_display", return_value=250), \
                patch("v2.advisor.virtual_display.subprocess.run") as auth, \
                patch("v2.advisor.virtual_display.subprocess.Popen", side_effect=start), \
                patch("pathlib.Path.is_socket", is_socket):
            if expect_error:
                with self.assertRaisesRegex(AdvisorUnavailableError, "permissions"):
                    with virtual_display():
                        self.fail("unsafe socket must not become available")
            else:
                with virtual_display() as display:
                    self.assertEqual(display.display, ":250")
                    self.assertEqual(display.pid, 1234)
                    self.assertEqual(stat.S_IMODE(display.socket.stat().st_mode), 0o600)
                    self.assertEqual(stat.S_IMODE(display.socket.parent.stat().st_mode), 0o700)
            args, launch_options = connections[0]
            self.assertEqual(args[args.index("-rfbport") + 1], "-1")
            self.assertEqual(args[args.index("-nolisten") + 1], "tcp")
            self.assertIn("-auth", args)
            self.assertNotIn("-ac", args)
            self.assertNotIn("DISPLAY", launch_options["env"])
            self.assertEqual(auth.call_args.kwargs["stdout"], subprocess.DEVNULL)
            self.assertEqual(auth.call_args.kwargs["stderr"], subprocess.DEVNULL)
            process.terminate.assert_called_once()
            process.wait.assert_called_once_with(timeout=5)
            self.assertFalse(created["endpoint"].exists())
