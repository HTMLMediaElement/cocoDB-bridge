"""A profile owned only by cocoDB's Gemini browser, never an imported Chrome profile."""
from contextlib import contextmanager, ExitStack
import fcntl
import os
from pathlib import Path
import re

from .base import AdvisorUnavailableError, AuthRequiredError
from .virtual_display import virtual_display

MARKER = ".cocodb-gemini-profile-v1"
LOCK = ".cocodb-gemini-profile.lock"


DEFAULT_GEMINI_PROXY = "http://192.168.2.1:1090"


def configured_browser_proxy(value=None):
    """A fixed, unauthenticated proxy for the dedicated real browser."""
    value = value if value is not None else os.getenv("COCODB_GEMINI_PROXY", DEFAULT_GEMINI_PROXY)
    # Reject userinfo, query strings, paths and credentials without logging
    # the supplied text. No automatic direct/alternate route is configured.
    match = re.fullmatch(r"(?:http|https|socks5)://(?:[A-Za-z0-9.-]+|\[[0-9a-fA-F:]+\]):([0-9]{1,5})", value)
    if match is None or not 1 <= int(match.group(1)) <= 65535:
        raise AdvisorUnavailableError("invalid browser proxy; expected an unauthenticated scheme://host:port",
                                      submitted=False)
    return value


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


def browser_environment(profile, *, display=None):
    # Deliberately do not inherit arbitrary environment variables, the daily
    # browser's config/cache, or the physical desktop's display variables.
    home = profile / ".browser-home"
    if home.is_symlink():
        raise AdvisorUnavailableError("invalid isolated browser home", submitted=False)
    home.mkdir(mode=0o700, exist_ok=True)
    for name in ("config", "cache", "data", "runtime"):
        child = home / name
        if child.is_symlink():
            raise AdvisorUnavailableError("invalid isolated browser environment", submitted=False)
        child.mkdir(mode=0o700, exist_ok=True)
    # Login and the controller may be launched from different shells or
    # a user service. Keep Chrome's locale, HOME and XDG runtime identical;
    # don't attach it to the physical desktop's DBus/keyring session.
    env = {"PATH": os.defpath, "HOME": str(home),
           "XDG_CONFIG_HOME": str(home / "config"), "XDG_CACHE_HOME": str(home / "cache"),
           "XDG_DATA_HOME": str(home / "data"), "XDG_RUNTIME_DIR": str(home / "runtime"),
           "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8"}
    if display is not None:
        env["DISPLAY"] = display.display
        env["XAUTHORITY"] = str(display.xauthority)
    return env


@contextmanager
def open_browser(profile, *, headless, create=False, executable_path=None, playwright_start=start_playwright,
                 on_display=None, proxy_server=None):
    """A disposable virtual display for real Chrome; fixtures may use true headless."""
    with profile.locked(create=create) as path, ExitStack() as resources:
        display = resources.enter_context(virtual_display()) if not headless else None
        driver = context = None
        try:
            environment = browser_environment(path, display=display)
            driver = playwright_start()
            network = {"proxy": {"server": proxy_server}} if proxy_server is not None else {}
            context = driver.chromium.launch_persistent_context(
                user_data_dir=str(path),
                executable_path=executable_path or os.getenv("COCODB_CHROME") or "/usr/bin/google-chrome",
                headless=headless,
                # Real remote pages keep Chrome's sandbox; no automatic bypass
                # if the host cannot support it.
                chromium_sandbox=True,
                args=["--no-first-run", "--no-default-browser-check", "--disable-breakpad",
                      "--disable-crash-reporter"] + (
                         ["--ozone-platform=x11", "--window-size=1280,900"] if display else []),
                env=environment,
                **network,
            )
            if display is not None and on_display is not None:
                on_display(display)
            yield context
        finally:
            try:
                if context is not None:
                    context.close()
            finally:
                if driver is not None:
                    driver.stop()
