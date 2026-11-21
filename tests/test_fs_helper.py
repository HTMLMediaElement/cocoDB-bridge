"""Owner helper validation and real Unix socket lifecycle."""
import io
import json
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from bridge import fs_helper as helper

ROOT = Path(__file__).resolve().parents[1]


class HandlerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.owner = self.root / "owner"
        self.owner.mkdir()

    def request(self, action, params):
        return helper.handle_request(json.dumps({"schema_version": helper.SCHEMA,
            "action": action, "params": params}).encode(), owner_root=self.owner)

    def test_create_mode_and_idempotence(self):
        with mock.patch("subprocess.run", side_effect=AssertionError("no subprocess")):
            response = self.request("ensure_owner_dir", {"name": "Ticket_1.2-3"})
        self.assertTrue(response["result"]["created"])
        self.assertEqual(stat.S_IMODE((self.owner / "Ticket_1.2-3").stat().st_mode), 0o750)
        self.assertFalse(self.request("ensure_owner_dir", {"name": "Ticket_1.2-3"})["result"]["created"])

    def test_configurable_mode(self):
        helper.ensure_owner_dir(self.owner, "ticket", 0o710)
        self.assertEqual(stat.S_IMODE((self.owner / "ticket").stat().st_mode), 0o710)

    def test_traversal_and_invalid_names(self):
        for name in ("../x", "a/b", "a\\b", "..", "a..b", "a\x00b", "", ".x", "x" * 129, 3, None):
            with self.subTest(name=name):
                self.assertEqual(self.request("ensure_owner_dir", {"name": name})["status"], "failed")
        self.assertEqual(list(self.owner.iterdir()), [])

    def test_symlink_root_and_ancestor_rejected(self):
        link = self.root / "link"
        link.symlink_to(self.owner, target_is_directory=True)
        for root in (link, link / "child"):
            with self.subTest(root=root), self.assertRaises((OSError, ValueError)):
                helper.ensure_owner_dir(root, "ticket")

    def test_symlink_target_and_file_collision_rejected(self):
        (self.owner / "linked").symlink_to(self.root)
        (self.owner / "file").write_text("collision")
        for name in ("linked", "file"):
            self.assertEqual(self.request("ensure_owner_dir", {"name": name})["status"], "failed")
        self.assertFalse((self.root / "ticket").exists())

    def test_protocol_has_only_two_actions(self):
        self.assertEqual(self.request("health.ping", {})["result"], {"ok": True})
        for action, params in (("exec", {}), ("ensure_owner_dir", {"name": "x", "mode": 511}), ("health.ping", {"x": 1})):
            self.assertEqual(self.request(action, params)["status"], "failed")
        for raw in (b"{}", b"[]", b"not json", b"x" * 4097):
            self.assertEqual(helper.handle_request(raw, owner_root=self.owner)["status"], "failed")

    def test_frame_boundary_excludes_trailing_newline(self):
        request = json.dumps({"schema_version": helper.SCHEMA, "action": "health.ping", "params": {}}).encode()
        frame = request + b" " * (helper.MAX_FRAME - len(request))
        for raw, status in ((frame + b"\n", "ok"), (frame + b" \n", "failed"), (frame, "failed")):
            with self.subTest(length=len(raw), newline=raw.endswith(b"\n")):
                handler = helper._Handler.__new__(helper._Handler)
                handler.connection = mock.Mock()
                handler.server = mock.Mock(owner_root=self.owner, dir_mode=0o750)
                handler.rfile = io.BytesIO(raw)
                handler.wfile = io.BytesIO()
                handler.handle()
                self.assertEqual(json.loads(handler.wfile.getvalue())["status"], status)


class UnixSocketTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.owner = self.root / "owner"
        self.owner.mkdir()
        self.socket_dir = self.root / "socket"
        self.socket_dir.mkdir()
        self.socket_dir.chmod(0o2750)
        self.sock = self.socket_dir / "helper.sock"
        self.pid = self.root / "helper.pid"
        self.process = subprocess.Popen([sys.executable, str(ROOT / "bin/cocodb-fs-helper"),
            "--socket", str(self.sock), "--owner-root", str(self.owner), "--pid-file", str(self.pid)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(self.stop)
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            if self.pid.exists():
                return
            if self.process.poll() is not None:
                self.fail(self.process.communicate()[1].decode())
            time.sleep(0.01)
        self.fail("helper not ready")

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
        self.process.communicate(timeout=5)

    def request(self, action, params):
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(2)
            conn.connect(str(self.sock))
            conn.sendall(json.dumps({"schema_version": helper.SCHEMA, "action": action, "params": params}).encode() + b"\n")
            with conn.makefile("rb") as stream:
                return json.loads(stream.readline())

    def test_real_requests_and_sgid_preserved(self):
        self.assertEqual(stat.S_IMODE(self.socket_dir.stat().st_mode), 0o2750)
        self.assertEqual(stat.S_IMODE(self.sock.stat().st_mode), 0o660)
        self.assertTrue(self.request("health.ping", {})["result"]["ok"])
        self.assertEqual(self.request("ensure_owner_dir", {"name": "ticket"})["status"], "ok")
        self.assertTrue((self.owner / "ticket").is_dir())
        self.assertEqual(self.request("ensure_owner_dir", {"name": "../escape"})["status"], "failed")

    def test_sigterm_cleans_socket_and_pid(self):
        self.stop()
        self.assertEqual(self.process.returncode, 0)
        self.assertFalse(self.sock.exists())
        self.assertFalse(self.pid.exists())

    def test_sigint_cleans_socket_and_pid(self):
        self.process.send_signal(signal.SIGINT)
        self.process.communicate(timeout=5)
        self.assertEqual(self.process.returncode, 0)
        self.assertFalse(self.sock.exists())
        self.assertFalse(self.pid.exists())
