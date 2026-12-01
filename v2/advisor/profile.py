"""A profile owned only by cocoDB's Gemini browser, never an imported Chrome profile."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import subprocess

from .base import AdvisorUnavailableError, AuthRequiredError

MARKER = ".cocodb-gemini-profile-v1"
LOCK = ".cocodb-gemini-profile.lock"


def _default_profile():
    return Path.home() / ".local/state/cocodb-v2/playwright-gemini-profile"


class DedicatedProfile:
    def __init__(self, path=None):
        candidate = Path(path or os.getenv("COCODB_GEMINI_PROFILE") or _default_profile()).expanduser()
        lexical = Path(os.path.abspath(candidate))
        home = Path.home().resolve()
        configs = (home / ".config", Path(os.path.abspath(os.getenv("XDG_CONFIG_HOME") or home / ".config")))
        everyday = [base / name for base in configs for name in
                    ("google-chrome", "google-chrome-beta", "google-chrome-unstable", "chromium",
                     "chromium-browser", "BraveSoftware", "microsoft-edge")]
        everyday += [home / ".var/app/com.google.Chrome", home / ".var/app/org.chromium.Chromium",
                     home / "snap/chromium", home / "snap/google-chrome"]
        def forbidden(path):
            return any(path == root or path.is_relative_to(root) or root.is_relative_to(path)
                       for root in everyday)

        # Reject familiar paths lexically before resolving anything in them;
        # also reject an override symlink resolving into a familiar path.
        if forbidden(lexical):
            raise AdvisorUnavailableError("refusing a normal browser profile path", submitted=False)
        path = candidate.resolve()
        if forbidden(path):
            raise AdvisorUnavailableError("refusing a normal browser profile path", submitted=False)
        self.path = path

    def _ensure(self, create):
        if not self.path.exists():
            if not create:
                raise AuthRequiredError("independent Gemini profile is not initialized", submitted=False)
            try:
                self.path.mkdir(parents=True, mode=0o700, exist_ok=False)
            except FileExistsError:
                pass  # Another initializer may have won; require its marker below.
            else:
                fd = os.open(self.path / MARKER, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
                os.close(fd)
        marker = self.path / MARKER
        # Refuse existing unowned directories, even when supplied by an env override.
        # Never enumerate them or read browser databases.
        if not self.path.is_dir() or marker.is_symlink() or not marker.is_file():
            raise AdvisorUnavailableError("existing directory is not a cocoDB-owned Gemini profile", submitted=False)
        if self.path.stat().st_mode & 0o077:
            raise AdvisorUnavailableError("independent profile must be private (0700)", submitted=False)

    @contextmanager
    def locked(self, *, create=False):
        self._ensure(create)
        fd = os.open(self.path / LOCK, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise AdvisorUnavailableError("independent Gemini profile is in use", submitted=False) from None
            yield self.path
        finally:
            os.close(fd)


def start_playwright():
    # Optional runtime dependency; offline tests and Docker don't import it.
    from playwright.sync_api import sync_playwright
    return sync_playwright().start()


def _active_x11_display():
    """Find the current user's local graphical session without reading its environment."""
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
            return display if (re.fullmatch(r":[0-9]+(?:\.[0-9]+)?", display)
                               and (directory / ("X" + display[1:].split(".")[0])).is_socket()) else None
        # Some logind/X11 desktops leave Display empty. A unique local
        # socket plus the confirmed active same-user seat is unambiguous.
        sockets = [p for p in directory.glob("X[0-9]*")
                   if re.fullmatch(r"X[0-9]+", p.name) and p.is_socket()]
        return ":" + sockets[0].name[1:] if len(sockets) == 1 else None
    except (OSError, subprocess.SubprocessError):
        return None


def browser_environment(profile, *, headed=False):
    # Deliberately do not inherit arbitrary environment variables or the daily
    # browser's config/cache directories. Desktop transport is only for login.
    home = profile / ".browser-home"
    if home.is_symlink():
        raise AdvisorUnavailableError("invalid isolated browser home", submitted=False)
    home.mkdir(mode=0o700, exist_ok=True)
    for name in ("config", "cache", "data"):
        child = home / name
        if child.is_symlink():
            raise AdvisorUnavailableError("invalid isolated browser environment", submitted=False)
        child.mkdir(mode=0o700, exist_ok=True)
    env = {"PATH": os.getenv("PATH", os.defpath), "HOME": str(home),
           "XDG_CONFIG_HOME": str(home / "config"), "XDG_CACHE_HOME": str(home / "cache"),
           "XDG_DATA_HOME": str(home / "data")}
    # Chrome itself may use the desktop keyring in both modes to manage
    # its own dedicated profile. We never inspect the keyring or storage.
    names = ["LANG", "LC_ALL", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"]
    if headed:
        names += ["DISPLAY", "WAYLAND_DISPLAY", "XAUTHORITY"]
    for name in names:
        value = os.getenv(name)
        if value:
            env[name] = value
    if headed and not (env.get("DISPLAY") or env.get("WAYLAND_DISPLAY")):
        display = _active_x11_display()
        if display is None:
            raise AdvisorUnavailableError(
                "no confirmed graphical display; run from the desktop terminal or set DISPLAY explicitly",
                submitted=False,
            )
        env["DISPLAY"] = display
    return env


@contextmanager
def open_browser(profile, *, headless, create=False, executable_path=None, playwright_start=start_playwright):
    """One serial operation owns the entire persistent context until clean exit."""
    with profile.locked(create=create) as path:
        driver = context = None
        try:
            environment = browser_environment(path, headed=not headless)
            driver = playwright_start()
            context = driver.chromium.launch_persistent_context(
                user_data_dir=str(path),
                executable_path=executable_path or os.getenv("COCODB_CHROME") or "/usr/bin/google-chrome",
                headless=headless,
                # Real remote pages keep Chrome's sandbox; no automatic bypass
                # if the host cannot support it.
                chromium_sandbox=True,
                args=["--no-first-run", "--no-default-browser-check", "--disable-breakpad",
                      "--disable-crash-reporter"],
                env=environment,
            )
            yield context
        finally:
            try:
                if context is not None:
                    context.close()
            finally:
                if driver is not None:
                    driver.stop()
