"""Small, filesystem-only owner directory service."""
from __future__ import annotations

import argparse
import errno
import json
import os
from pathlib import Path
import re
import signal
import socket
import socketserver
import stat

SCHEMA = "cocodb-fs-helper/v1"
MAX_FRAME = 4096


class Error(ValueError):
    pass


def open_directory(path):
    """Walk every component with O_NOFOLLOW, including the configured root."""
    absolute = Path(os.path.abspath(path))
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in absolute.parts[1:]:
            info = os.lstat(part, dir_fd=fd)
            if not stat.S_ISDIR(info.st_mode):
                raise Error("unsafe_directory")
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def ensure_owner_dir(owner_root, name, dir_mode=0o750):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", name) or ".." in name:
        raise Error("invalid_name")
    if not 0 <= dir_mode <= 0o777:
        raise Error("invalid_mode")
    root_fd = open_directory(owner_root)
    try:
        created = False
        try:
            os.mkdir(name, mode=dir_mode, dir_fd=root_fd)
            created = True
        except FileExistsError:
            pass
        try:
            target_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                dir_fd=root_fd)
        except OSError as exc:
            if exc.errno in (errno.ENOTDIR, errno.ELOOP):
                raise Error("unsafe_target") from None
            raise
        try:
            if created:
                os.fchmod(target_fd, dir_mode)
        finally:
            os.close(target_fd)
        return {"name": name, "created": created}
    finally:
        os.close(root_fd)


def handle_request(raw, *, owner_root, dir_mode=0o750):
    try:
        if len(raw) > MAX_FRAME:
            raise Error("request_too_large")
        data = json.loads(raw)
        if not isinstance(data, dict) or set(data) != {"schema_version", "action", "params"} or data["schema_version"] != SCHEMA:
            raise Error("invalid_request")
        params = data["params"]
        if data["action"] == "health.ping" and params == {}:
            fd = open_directory(owner_root)
            os.close(fd)
            result = {"ok": True}
        elif data["action"] == "ensure_owner_dir" and isinstance(params, dict) and set(params) == {"name"}:
            result = ensure_owner_dir(owner_root, params["name"], dir_mode)
        else:
            raise Error("invalid_action_or_params")
        return {"status": "ok", "result": result}
    except (OSError, ValueError, TypeError):
        return {"status": "failed", "error_code": "request_rejected", "exit_code": 1}


class _Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(1)
        try:
            raw = self.rfile.readline(MAX_FRAME + 2)
            response = handle_request(raw[:-1], owner_root=self.server.owner_root, dir_mode=self.server.dir_mode) if raw.endswith(b"\n") else {
                "status": "failed", "error_code": "invalid_frame", "exit_code": 1}
            self.wfile.write(json.dumps(response).encode() + b"\n")
        except OSError:
            pass


def serve(socket_path, owner_root, *, dir_mode=0o750, pid_file=None):
    fd = open_directory(owner_root)
    os.close(fd)
    path = Path(socket_path)
    try:
        path.parent.mkdir(parents=True, mode=0o750)
        created_parent = True
    except FileExistsError:
        created_parent = False
    fd = open_directory(path.parent)
    os.close(fd)
    if created_parent:
        path.parent.chmod(0o750)
    if path.exists() or path.is_symlink():
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise Error("socket_path_occupied")
        try:
            with socket.socket(socket.AF_UNIX) as probe:
                probe.settimeout(0.2)
                probe.connect(str(path))
            raise Error("already_running")
        except (ConnectionRefusedError, FileNotFoundError):
            path.unlink(missing_ok=True)
    stopped = False
    def stop(*_args):
        nonlocal stopped
        stopped = True
    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    bound = False
    wrote_pid = False
    try:
        with socketserver.UnixStreamServer(str(path), _Handler) as server:
            bound = True
            path.chmod(0o660)
            server.owner_root, server.dir_mode = owner_root, dir_mode
            server.timeout = 0.1
            if pid_file:
                with open(pid_file, "x", encoding="ascii") as stream:
                    stream.write(str(os.getpid()) + "\n")
                wrote_pid = True
            while not stopped:
                server.handle_request()
    finally:
        if bound:
            path.unlink(missing_ok=True)
        if wrote_pid:
            Path(pid_file).unlink(missing_ok=True)
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--owner-root", required=True)
    parser.add_argument("--dir-mode", type=lambda value: int(value, 8), default=0o750)
    parser.add_argument("--pid-file")
    args = parser.parse_args(argv)
    try:
        if not 0 <= args.dir_mode <= 0o777:
            raise Error("invalid_mode")
        serve(args.socket, args.owner_root, dir_mode=args.dir_mode, pid_file=args.pid_file)
        return 0
    except (OSError, ValueError):
        parser.exit(1, "cocodb-fs-helper: startup failed\n")
