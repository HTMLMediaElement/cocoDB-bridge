"""Private, disposable Xvnc display shared by real Gemini login and runtime.

The VNC endpoint is a mode-0600 Unix socket in a private temporary directory;
there is no TCP listener. SSH's normal authentication can forward that socket
to a viewer on the user's machine. Never attach to the real desktop.
"""
from contextlib import contextmanager
from dataclasses import dataclass
import os
from pathlib import Path
import secrets
import shutil
import stat
import subprocess
import tempfile
import time

from .base import AdvisorUnavailableError


@dataclass(frozen=True)
class VirtualDisplay:
    display: str
    xauthority: Path
    socket: Path
    pid: int


def _server_binary():
    configured = os.getenv("COCODB_VNC_SERVER")
    candidate = configured or shutil.which("Xtigervnc") or (
        Path.home() / ".local/lib/cocodb-v2/tigervnc/Xtigervnc")
    path = Path(candidate).expanduser()
    if not path.is_file() or not os.access(path, os.X_OK):
        raise AdvisorUnavailableError(
            "Xtigervnc is required for isolated login; install tigervnc-standalone-server "
            "or set COCODB_VNC_SERVER", submitted=False)
    return str(path)


def _free_display():
    # Never reuse :0 or another real/virtual session's socket or lock.
    start = secrets.randbelow(100)
    for n in range(200, 300):
        number = 200 + (n - 200 + start) % 100
        if not (os.path.lexists(f"/tmp/.X11-unix/X{number}") or os.path.lexists(f"/tmp/.X{number}-lock")):
            return number
    raise AdvisorUnavailableError("no free private Xvnc display", submitted=False)


@contextmanager
def virtual_display():
    binary = _server_binary()
    with tempfile.TemporaryDirectory(prefix="cocodb-gemini-vnc-") as directory:
        root = Path(directory)
        number = _free_display()
        display = f":{number}"
        authority, endpoint = root / "Xauthority", root / "vnc.sock"
        authority.touch(mode=0o600)
        # The only X11 auth is a newly generated, temporary display-only
        # value passed via stdin. Do not inspect/copy the user's Xauthority.
        env = {"PATH": os.getenv("PATH", os.defpath), "HOME": str(root),
               "XDG_CONFIG_HOME": str(root / "config")}
        try:
            subprocess.run(
                ["xauth", "-f", str(authority)],
                input=f"add {display} MIT-MAGIC-COOKIE-1 {secrets.token_hex(16)}\n",
                text=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                check=True, timeout=5,
            )
            # None is used only inside the private OS-authenticated Unix
            # socket. Never listen on an unauthenticated TCP port.
            process = subprocess.Popen(
                [binary, display, "-geometry", "1280x900", "-depth", "24",
                 "-rfbport", "-1", "-rfbunixpath", str(endpoint), "-SecurityTypes", "None",
                 "-nolisten", "tcp", "-auth", str(authority), "-noreset",
                 "-desktop", "cocoDB Gemini login", "-SendCutText=0", "-AcceptCutText=0"],
                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except (OSError, subprocess.SubprocessError):
            raise AdvisorUnavailableError("cannot initialize private Xvnc display", submitted=False) from None
        try:
            deadline = time.monotonic() + 8
            x_socket = Path(f"/tmp/.X11-unix/X{number}")
            while True:
                if process.poll() is not None:
                    raise AdvisorUnavailableError(
                        f"private Xvnc startup exited ({process.returncode})", submitted=False)
                if endpoint.is_socket() and x_socket.is_socket():
                    info = endpoint.stat()
                    if stat.S_IMODE(info.st_mode) != 0o600 or info.st_uid != os.getuid():
                        raise AdvisorUnavailableError("private VNC socket permissions are not safe", submitted=False)
                    break
                if time.monotonic() >= deadline:
                    raise AdvisorUnavailableError("private Xvnc startup timed out", submitted=False)
                time.sleep(.1)
            yield VirtualDisplay(display, authority, endpoint, process.pid)
        finally:
            # Only the process we created. No desktop service or other VNC
            # instance is ever stopped; the private directory owns its files.
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
