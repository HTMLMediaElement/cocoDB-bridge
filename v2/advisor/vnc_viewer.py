"""Attach a viewer to an owned VNC socket, not Chrome to the real desktop."""
from contextlib import contextmanager
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

from .base import AdvisorUnavailableError


def _viewer_binary():
    configured = os.getenv("COCODB_VNC_VIEWER")
    system = shutil.which("xtigervncviewer") or shutil.which("vncviewer")
    local = Path.home() / ".local/lib/cocodb-v2/tigervnc/viewer-root"
    binary = Path(configured or system or local / "usr/bin/xtigervncviewer").expanduser()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise AdvisorUnavailableError("TigerVNC viewer is not available", submitted=False)
    libraries = local / "usr/lib/x86_64-linux-gnu" if binary == local / "usr/bin/xtigervncviewer" else None
    return str(binary), libraries


def _active_viewer_display(excluded):
    """Confirm the current user's active local X11 seat; viewer only."""
    def query(*args):
        return subprocess.run(
            ["loginctl", "--no-pager", *args], check=True, timeout=2,
            capture_output=True, text=True,
        ).stdout.strip()

    uid = str(os.getuid())
    try:
        session = query("show-user", uid, "--property=Display", "--value")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", session):
            return None
        info = dict(line.split("=", 1) for line in query(
            "show-session", session, "-p", "User", "-p", "Type", "-p", "Active",
            "-p", "Remote", "-p", "Class", "-p", "Seat", "-p", "Display",
        ).splitlines() if "=" in line)
        if (info.get("User") != uid or info.get("Type") != "x11"
                or info.get("Active") != "yes" or info.get("Remote") != "no"
                or info.get("Class") != "user" or not info.get("Seat")):
            return None
        directory = Path("/tmp/.X11-unix")
        display = info.get("Display", "")
        if display:
            return display if (display != excluded and re.fullmatch(r":[0-9]+(?:\\.[0-9]+)?", display)
                               and (directory / ("X" + display[1:].split(".")[0])).is_socket()) else None
        sockets = [p for p in directory.glob("X[0-9]*")
                   if (re.fullmatch(r"X[0-9]+", p.name) and p.is_socket()
                       and ":" + p.name[1:] != excluded)]
        return ":" + sockets[0].name[1:] if len(sockets) == 1 else None
    except (OSError, subprocess.SubprocessError):
        return None


def _viewer_environment(home, libraries, virtual):
    # The viewer must not open the user's normal .vnc config/password files.
    explicit = os.getenv("COCODB_VNC_VIEWER_DISPLAY") or os.getenv("DISPLAY")
    display = explicit or _active_viewer_display(virtual.display)
    if not display or display == virtual.display:
        raise AdvisorUnavailableError("no graphical display available for the VNC viewer", submitted=False)
    for name in ("config", "cache", "data"):
        (home / name).mkdir(mode=0o700, exist_ok=True)
    env = {"PATH": os.getenv("PATH", os.defpath), "HOME": str(home),
           "XDG_CONFIG_HOME": str(home / "config"), "XDG_CACHE_HOME": str(home / "cache"),
           "XDG_DATA_HOME": str(home / "data"), "DISPLAY": display}
    # Explicit display authority is passed as a path only; never read it or
    # search for the user's Xauthority. Chrome does not receive these values.
    if explicit and (authority := os.getenv("XAUTHORITY")):
        env["XAUTHORITY"] = authority
    for name in ("LANG", "LC_ALL", "XDG_RUNTIME_DIR"):
        if value := os.getenv(name):
            env[name] = value
    if libraries is not None:
        env["LD_LIBRARY_PATH"] = str(libraries)
    return env


def socket_connected(viewer_pid, display):
    """Exact RFB peer inode correspondence; an X11 connection is not enough."""
    try:
        rows = subprocess.run(["ss", "-xnp"], check=True, timeout=2,
                              capture_output=True, text=True).stdout.splitlines()
    except (OSError, subprocess.SubprocessError):
        return None
    servers, clients = [], []
    for line in rows:
        cols = line.split()
        if len(cols) < 9 or cols[1] != "ESTAB":
            continue
        local, peer = cols[5], cols[7]
        if cols[4] == str(display.socket) and f"pid={display.pid}," in line:
            servers.append((local, peer))
        if f"pid={viewer_pid}," in line:
            clients.append((peer, local))
    return any(pair in clients for pair in servers)


@contextmanager
def open_viewer(display):
    binary, libraries = _viewer_binary()
    with tempfile.TemporaryDirectory(prefix="cocodb-vnc-viewer-") as tmp:
        env = _viewer_environment(Path(tmp), libraries, display)
        try:
            # Keep the virtual desktop geometry fixed across viewing and
            # unattended operation; no clipboard sharing or fullscreen.
            process = subprocess.Popen(
                [binary, "-FullScreen=0", "-RemoteResize=0", "-SendClipboard=0",
                 "-AcceptClipboard=0", str(display.socket)],
                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except OSError:
            raise AdvisorUnavailableError("could not start the VNC viewer", submitted=False) from None
        try:
            deadline = time.monotonic() + 5
            while True:
                if process.poll() is not None:
                    raise AdvisorUnavailableError("VNC viewer exited before attaching", submitted=False)
                connected = socket_connected(process.pid, display)
                if connected is True:
                    break
                if connected is None:
                    # iproute2 is optional; verify the process is still alive.
                    time.sleep(.3)
                    if process.poll() is not None:
                        raise AdvisorUnavailableError("VNC viewer exited before attaching", submitted=False)
                    break
                if time.monotonic() >= deadline:
                    raise AdvisorUnavailableError("VNC viewer attachment timed out", submitted=False)
                time.sleep(.1)
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
