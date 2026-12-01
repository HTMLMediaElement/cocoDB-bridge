"""Priority 1 Neon adapter: explicit real transport and isolated offline fixture."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlsplit
from typing import Protocol
from uuid import uuid4

from .base import (AdvisorAnswer, AdvisorTopic, AdvisorUnavailableError, AuthRequiredError,
                   GEMINI_APP, TopicClosedError, TransportAdvisorBackend, UnconfirmedCloseError,
                   gemini_chat_url)
from .profile import DedicatedProfile, configured_browser_proxy, open_browser, start_playwright


class WebUIPlaywrightBackend(TransportAdvisorBackend):
    advisor = "neon"
    backend_id = "webui_playwright"


class AofcContextTunnel(Protocol):
    """Fixture seam for secure-mcp-tunnel / @mcp-aofc read-only context."""

    def read_context(self, topic: AdvisorTopic, question: str) -> str: ...


def _start_playwright():
    return start_playwright()


class PlaywrightFixtureTransport:
    """One isolated persistent profile, one page per decision topic.

    Use as a context manager. Closing the last topic stops Chromium; a new
    topic can reuse the profile within this run. Leaving the context removes
    the profile. No option accepts an existing browser/login profile or URL.
    """

    _FIXTURE_URL = "https://gemini.fixture.invalid/chat"

    def __init__(self, fixture_html: str, tunnel: AofcContextTunnel, *,
                 executable_path: str | None = None, playwright_start=_start_playwright):
        self._fixture_html = fixture_html
        self._tunnel = tunnel
        self._executable_path = executable_path
        self._playwright_start = playwright_start
        self._sandbox = None
        self._driver = None
        self._context = None
        self._topics = {}

    def __enter__(self):
        self._sandbox = TemporaryDirectory(prefix="cocodb-advisor-profile-")
        self.profile_dir = Path(self._sandbox.name) / "profile"
        self.profile_dir.mkdir()
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            self._stop_browser()
        finally:
            self._topics.clear()
            self._sandbox.cleanup()
            self._sandbox = None

    def _serve_fixture(self, route):
        if route.request.url == self._FIXTURE_URL:
            route.fulfill(status=200, content_type="text/html; charset=utf-8", body=self._fixture_html)
        else:
            route.abort()

    def _browser_context(self):
        if self._sandbox is None:
            raise RuntimeError("use PlaywrightFixtureTransport as a context manager")
        if self._context is None:
            self._driver = self._playwright_start()
            sandbox_dir = self.profile_dir.parent
            options = {
                "user_data_dir": str(self.profile_dir),
                "headless": True,
                "service_workers": "block",
                # Only the offline, request-intercepted disposable fixture
                # may use the container-friendly no-sandbox launch.
                "chromium_sandbox": False,
                "args": ["--no-sandbox", "--disable-background-networking", "--disable-breakpad",
                         "--disable-crash-reporter"],
                "env": {
                    "PATH": os.environ.get("PATH", os.defpath),
                    "HOME": str(sandbox_dir),
                    "XDG_CONFIG_HOME": str(sandbox_dir / "config"),
                    "XDG_CACHE_HOME": str(sandbox_dir / "cache"),
                    "XDG_DATA_HOME": str(sandbox_dir / "data"),
                },
            }
            if self._executable_path is not None:
                options["executable_path"] = self._executable_path
            try:
                self._context = self._driver.chromium.launch_persistent_context(**options)
                self._context.route("**/*", self._serve_fixture)
            except BaseException:
                self._stop_browser()
                raise
        return self._context

    def _stop_browser(self):
        context, driver = self._context, self._driver
        self._context = self._driver = None
        try:
            if context is not None:
                context.close()
        finally:
            if driver is not None:
                driver.stop()

    def _submit(self, page, topic: AdvisorTopic, question: str) -> AdvisorAnswer:
        context = self._tunnel.read_context(topic, question)
        prompt = (f"@mcp-aofc\nSubject: {topic.subject}\nOwner context: {topic.context}\n"
                  f"Read-only fixture context: {context}\nQuestion: {question}")
        response = page.get_by_test_id("response")
        previous = response.get_attribute("data-revision")
        page.get_by_test_id("prompt").fill(prompt)
        page.get_by_test_id("send").click()
        # The fixture exposes a revision marker, so a prior answer is not
        # mistaken for the result of the current follow-up.
        page.wait_for_function(
            "old => { const el = document.querySelector('[data-testid=response]'); "
            "return el && el.dataset.revision !== old && el.textContent; }",
            arg=previous, timeout=5000,
        )
        payload = json.loads(response.text_content())
        return AdvisorAnswer(payload["conclusion"], tuple(payload["evidence"]), tuple(payload["pending"]))

    def start(self, topic: AdvisorTopic) -> tuple[str, AdvisorAnswer]:
        page = None
        try:
            page = self._browser_context().new_page()
            page.goto(self._FIXTURE_URL, wait_until="domcontentloaded")
            answer = self._submit(page, topic, topic.question)
        except BaseException:
            try:
                if page is not None:
                    page.close()
            finally:
                if not self._topics:
                    self._stop_browser()
            raise
        session_id = uuid4().hex
        self._topics[session_id] = (topic, page)
        return session_id, answer

    def _open_topic(self, session_id: str):
        try:
            return self._topics[session_id]
        except KeyError:
            raise TopicClosedError("fixture topic is closed or unknown") from None

    def reply(self, session_id: str, question: str) -> AdvisorAnswer:
        topic, page = self._open_topic(session_id)
        try:
            return self._submit(page, topic, question)
        except BaseException:
            try:
                self._stop_browser()
            finally:
                self._topics.clear()
            raise

    def close(self, session_id: str) -> bool:
        _, page = self._open_topic(session_id)
        try:
            page.close()
            confirmed = page.is_closed() is True
            if len(self._topics) == 1 or not confirmed:
                self._stop_browser()
            if not confirmed:
                self._topics.clear()
                return False
            del self._topics[session_id]
            return True
        except BaseException:
            try:
                self._stop_browser()
            finally:
                self._topics.clear()
            raise


_SELECTOR_KEYS = frozenset({
    "input", "send", "account", "login", "auth_refused", "consent", "error", "model_menu",
    "model_pro", "model_neon", "selected_pro", "selected_neon", "stop", "tool_busy",
    "response", "complete", "new_chat",
})


class _GoogleSigninRefused(AuthRequiredError):
    """A public Google sign-in rejection, rather than a pending manual login."""


def load_selectors(path=None):
    defaults = Path(__file__).with_name("gemini_selectors.json")
    path = Path(path or os.getenv("COCODB_GEMINI_SELECTORS") or defaults)
    try:
        table = json.loads(path.read_text(encoding="utf-8"))
        # Existing custom tables predate the public denial-banner selector.
        if isinstance(table, dict) and "auth_refused" not in table and path != defaults:
            table["auth_refused"] = json.loads(defaults.read_text(encoding="utf-8"))["auth_refused"]
        if not isinstance(table, dict) or any(
            not isinstance(table.get(name), list) or not table[name]
            or any(not isinstance(s, str) or not s.strip() for s in table[name])
            for name in _SELECTOR_KEYS
        ):
            raise ValueError
    except (OSError, ValueError, KeyError):
        raise AdvisorUnavailableError("missing or invalid Gemini selector table", submitted=False) from None
    return table


# Extract only the visible assistant response, rather than a page dump,
# hidden application state, clipboard, link destinations or browser storage.
_MARKDOWN = r"""
root => {
  const render = n => {
    if (n.nodeType === Node.TEXT_NODE) return n.nodeValue;
    if (n.nodeType !== Node.ELEMENT_NODE) return '';
    const tag = n.tagName.toLowerCase(), style = getComputedStyle(n);
    if (n.hidden || n.getAttribute('aria-hidden') === 'true' ||
        style.display === 'none' || style.visibility === 'hidden' ||
        ['button', 'svg', 'script', 'style', 'mat-icon'].includes(tag)) return '';
    const inner = () => Array.from(n.childNodes).map(render).join('');
    if (tag === 'pre') return '\n\n```\n' + (n.querySelector('code') || n).innerText + '\n```\n\n';
    if (tag === 'code') return '`' + inner() + '`';
    if (/^h[1-6]$/.test(tag)) return '\n\n' + '#'.repeat(Number(tag[1])) + ' ' + inner().trim() + '\n\n';
    if (tag === 'br') return '\n';
    if (tag === 'p') return inner() + '\n\n';
    if (tag === 'strong' || tag === 'b') return '**' + inner() + '**';
    if (tag === 'em' || tag === 'i') return '*' + inner() + '*';
    if (tag === 'blockquote') return inner().trim().split('\n').map(t => '> ' + t).join('\n') + '\n\n';
    if (tag === 'li') return '- ' + inner().trim() + '\n';
    return inner();
  };
  return render(root).trim();
}
"""


def advisor_prompt(topic, question):
    if topic is None:
        package = "Continue the recorded topic and its Context Package."
    else:
        package = f"Subject: {topic.subject}\nContext Package:\n{topic.context}"
    return ("@mcp-aofc\nDecision-only advisor: use read-only context; do not dispatch execution, "
            "modify records, or send external messages.\n" + package +
            f"\nQuestion: {question}\nReturn the conclusion, evidence, and pending questions in Markdown.")


class GeminiUI:
    """Bounded DOM operations. No storage/cookie access or DOM dump diagnostics."""

    def __init__(self, page, selectors, *, clock=time.monotonic, sleep=time.sleep,
                 timeout=120, ready_timeout=20, stable_seconds=2.5, poll=0.2):
        self.page, self.selectors = page, selectors
        self.clock, self.sleep = clock, sleep
        self.timeout, self.ready_timeout = timeout, ready_timeout
        self.stable_seconds, self.poll = stable_seconds, poll
        self.phase, self.submitted = "navigation", False
        self.site, self.http_status, self.hits, self.console_errors = "unknown", None, {}, 0
        self.login_observation_errors = 0
        page.on("console", self._console)
        page.on("pageerror", lambda _: self._count_error())

    def _count_error(self):
        self.console_errors += 1

    def _console(self, event):
        if event.type == "error":
            self._count_error()

    def _site(self):
        url = urlsplit(self.page.url)
        host = url.hostname if url.scheme == "https" and url.netloc == url.hostname else None
        # Do not return query strings, fragments, account identifiers or raw URLs.
        if host == "gemini.google.com":
            self.site = "gemini.google.com" + ("/app/<chat>" if url.path.startswith("/app/") else "/app")
        elif host == "accounts.google.com":
            self.site = "accounts.google.com/<login>"
        elif host == "consent.google.com":
            self.site = "consent.google.com/<consent>"
        else:
            self.site = "<other>"
        return host

    def diagnostic(self):
        return {"phase": self.phase, "site": self.site, "http_status": self.http_status,
                "selector_hits": self.hits.copy(), "console_error_count": self.console_errors,
                "login_observation_error_count": self.login_observation_errors,
                "submitted_or_uncertain": self.submitted}

    def visible(self, name):
        for selector in self.selectors[name]:
            matches = self.page.locator(selector)
            found = [matches.nth(i) for i in range(matches.count()) if matches.nth(i).is_visible()]
            if found:
                self.hits[name] = True
                return found
        self.hits[name] = False
        return []

    def first(self, name):
        found = self.visible(name)
        return found[0] if found else None

    def _check_wall(self):
        host = self._site()
        if host == "consent.google.com":
            raise AdvisorUnavailableError("manual consent is required", submitted=self.submitted)
        if host == "accounts.google.com":
            # Match only the fixed public refusal warning. Never read an
            # account label, credential-entry field or raw auth-page content.
            if self.first("auth_refused") is not None:
                raise _GoogleSigninRefused(
                    "Google sign-in was refused for this browser; stop and use a supported authentication flow",
                    submitted=self.submitted)
            raise AuthRequiredError("manual Gemini login is required", submitted=self.submitted)
        if host != "gemini.google.com":
            raise AdvisorUnavailableError("unexpected Gemini navigation", submitted=self.submitted)
        if self.first("consent") is not None:
            raise AdvisorUnavailableError("manual consent is required", submitted=self.submitted)
        if self.first("login") is not None:
            raise AuthRequiredError("manual Gemini login is required", submitted=self.submitted)
        if self.http_status is not None and self.http_status >= 400:
            raise AdvisorUnavailableError(f"Gemini HTTP {self.http_status}", submitted=self.submitted)
        if self.first("error") is not None:
            raise AdvisorUnavailableError("Gemini unavailable or limit/error banner visible", submitted=self.submitted)

    def navigate(self, url):
        self.phase = "navigation"
        response = self.page.goto(url, wait_until="domcontentloaded", timeout=int(self.ready_timeout * 1000))
        self.http_status = response.status if response is not None else None

    def ready(self):
        self._check_wall()
        field = self.first("input")
        # The public app can expose a guest composer. Require the account
        # affordance as well as the input, without reading its label or identity.
        return field is not None and field.is_editable() and self.first("account") is not None

    def until(self, predicate, deadline, detail, *, check=True):
        while True:
            if check:
                self._check_wall()
            result = predicate()
            if result:
                return result
            if self.clock() >= deadline:
                raise AdvisorUnavailableError(detail, submitted=self.submitted)
            self.sleep(self.poll)

    def wait_ready(self):
        self.phase = "composer"
        self.until(self.ready, self.clock() + self.ready_timeout, "signed-in composer selector not ready")

    def _chat(self, expected=None):
        try:
            url = urlsplit(self.page.url)
            if url.scheme != "https" or url.netloc != "gemini.google.com":
                return None
            current = gemini_chat_url(url.path)
        except ValueError:
            return None
        if expected is not None and current != expected:
            raise AdvisorUnavailableError("Gemini chat identity changed", submitted=self.submitted)
        return current

    def fresh_topic(self):
        self.phase = "new chat"

        def fresh():
            url = urlsplit(self.page.url)
            return (url.scheme == "https" and url.netloc == "gemini.google.com"
                    and url.path.rstrip("/") == "/app" and not self.visible("response"))

        if not fresh():
            button = self.until(lambda: self.first("new_chat"), self.clock() + self.ready_timeout,
                                "fresh Gemini chat not confirmed")
            button.click(timeout=int(self.ready_timeout * 1000))
            self.until(fresh, self.clock() + self.ready_timeout, "fresh Gemini chat not confirmed")
        self.wait_ready()

    def wait_history(self, expected):
        self.phase = "chat history"
        self.until(lambda: self._chat(expected) and self.visible("response"),
                   self.clock() + self.ready_timeout, "saved Gemini chat history not ready")

    def choose_model(self, model):
        self.phase = "model"
        if self.first("selected_" + model) is not None:
            return
        deadline = self.clock() + self.ready_timeout
        menu = self.until(lambda: self.first("model_menu"), deadline, "model menu selector not ready")
        menu.click(timeout=int(self.ready_timeout * 1000))
        item = self.until(lambda: self.first("model_" + model), deadline, "configured model option unavailable")
        item.click(timeout=int(self.ready_timeout * 1000))
        self.until(lambda: self.first("selected_" + model), deadline, "model selection unconfirmed")

    def busy(self):
        # Always check both indicators, including tool execution after text appears.
        stop, tools = self.first("stop"), self.first("tool_busy")
        return stop is not None or tools is not None

    def submit(self, prompt, expected=None):
        self.phase = "submit"
        if expected is not None and self._chat(expected) != expected:
            raise AdvisorUnavailableError("saved chat is not the current page", submitted=False)
        if self.busy():
            raise AdvisorUnavailableError("previous Gemini generation still active", submitted=False)
        before = len(self.visible("response"))
        before_complete = len(self.visible("complete"))
        field = self.first("input")
        if field is None or not field.is_editable():
            raise AdvisorUnavailableError("Gemini composer not ready", submitted=False)
        field.fill(prompt, timeout=int(self.ready_timeout * 1000))
        button = self.until(lambda: self.first("send"), self.clock() + self.ready_timeout, "send selector not ready")
        # A click timeout/lost result cannot prove that the prompt was unsent.
        self.submitted = True
        button.click(timeout=int(self.ready_timeout * 1000))
        self.phase = "generation"
        deadline = self.clock() + self.timeout
        previous, stable_since, saw_busy = None, None, False
        while True:
            self._check_wall()
            active = self.busy()
            saw_busy |= active
            responses = self.visible("response")
            chat = self._chat(expected)
            sample = None
            # A previous answer must never satisfy a follow-up. Require a new
            # response node, a known new/settled generation and a chat identity.
            if len(responses) > before and chat and not active:
                if saw_busy or len(self.visible("complete")) > before_complete:
                    markdown = responses[-1].evaluate(_MARKDOWN).strip()
                    if markdown:
                        sample = (chat, len(responses), markdown)
            if sample is None or sample != previous:
                previous, stable_since = sample, self.clock() if sample else None
            elif stable_since is not None and self.clock() - stable_since >= self.stable_seconds:
                return chat, AdvisorAnswer(sample[2])
            if self.clock() >= deadline:
                raise AdvisorUnavailableError("new Gemini response did not reach a stable completed state",
                                              submitted=True)
            self.sleep(self.poll)

    def stop_topic(self, expected):
        self.phase = "stop"
        if self._chat(expected) != expected:
            raise UnconfirmedCloseError("saved Gemini chat is not the current page")
        stop = self.first("stop")
        if stop is not None:
            stop.click(timeout=int(self.ready_timeout * 1000))
        deadline, quiet_since = self.clock() + self.ready_timeout, None
        while True:
            self._check_wall()
            if self._chat(expected) != expected:
                raise UnconfirmedCloseError("Gemini chat identity changed before close")
            if self.busy():
                quiet_since = None
            elif quiet_since is None:
                quiet_since = self.clock()
            elif self.clock() - quiet_since >= self.stable_seconds:
                return
            if self.clock() >= deadline:
                raise UnconfirmedCloseError("Gemini generation stop not confirmed")
            self.sleep(self.poll)


def _playwright_observation_error(exc):
    # Offline tests do not require Playwright. Its Error hierarchy is in
    # playwright._impl._errors; identify the type without inspecting message
    # text, which might contain auth URLs or page details.
    return any(cls.__module__.startswith("playwright.") for cls in type(exc).__mro__)


def _wait_manual_login_tick(ui, context, pages):
    # A sync Playwright context only advances its event loop while a
    # Playwright operation is running. Sleeping in Python would freeze
    # cached page URLs/popup discovery when every open tab is on Google auth.
    duration = max(1, int(ui.poll * 1000))
    for page in reversed(pages):
        try:
            if not page.is_closed():
                page.wait_for_timeout(duration)
                return
        except Exception as exc:
            if not _playwright_observation_error(exc):
                raise
            ui.login_observation_errors += 1
    # Tab replacement can briefly leave no usable page. Pump the context
    # while waiting for a replacement, without inspecting any auth DOM.
    started = ui.clock()
    try:
        context.wait_for_event("page", timeout=duration)
    except Exception as exc:
        if not _playwright_observation_error(exc):
            raise
    if (remaining := ui.poll - (ui.clock() - started)) > 0:
        ui.sleep(remaining)


class GeminiTransport:
    """Real Gemini WebUI in a private Xvnc display, with no viewer unless requested.

    Each operation owns one browser and saves its profile. Login and unattended
    work use the same virtual display geometry and Chrome launch options.

    The remote conversation is identified only by a canonical chat URL. No
    resident tabs, credentials, private Chrome profile or tunnel response copies
    are maintained in Python.
    """

    def __init__(self, *, profile_dir=None, selectors_path=None, model=None, executable_path=None,
                 proxy_server=None, timeout=120, ready_timeout=20, stable_seconds=2.5, poll=0.2,
                 _open_browser=open_browser, _clock=time.monotonic, _sleep=time.sleep):
        self.profile_dir, self.selectors_path = profile_dir, selectors_path
        self.model = model
        self.executable_path = executable_path
        self.proxy_server = proxy_server
        self.options = dict(timeout=timeout, ready_timeout=ready_timeout, stable_seconds=stable_seconds,
                            poll=poll, clock=_clock, sleep=_sleep)
        if min(timeout, ready_timeout, poll) <= 0 or not 2 <= stable_seconds <= 3:
            raise ValueError("requiring positive timeouts and a 2–3s stable window")
        self._browser = _open_browser

    def _run(self, url, action, *, create=False, diagnostics=True, on_display=None):
        ui = None
        try:
            selectors = load_selectors(self.selectors_path)
            profile = DedicatedProfile(self.profile_dir)
            options = dict(headless=False, create=create, executable_path=self.executable_path,
                           proxy_server=configured_browser_proxy(self.proxy_server))
            if on_display is not None:
                options["on_display"] = on_display
            with self._browser(profile, **options) as context:
                ui = GeminiUI(context.new_page(), selectors, **self.options)
                ui.navigate(url)
                result = action(ui, context)
            # The context and driver must have closed successfully before
            # a reply/stop receipt escapes this operation.
            return result
        except Exception as exc:
            detail = str(exc) if isinstance(exc, AdvisorUnavailableError) else "Gemini browser " + type(exc).__name__
            evidence = ui.diagnostic() if ui is not None else {"phase": "profile/browser startup"}
            submitted = ui.submitted if ui is not None else False
            cls = type(exc) if isinstance(exc, AdvisorUnavailableError) else AdvisorUnavailableError
            if diagnostics:
                self._save_diagnostic(evidence)
            raise cls(f"{detail}; {json.dumps(evidence, ensure_ascii=False, sort_keys=True)}",
                      submitted=submitted) from None

    @staticmethod
    def _save_diagnostic(evidence):
        # Fixed-field summary only: no page HTML, exception messages from
        # Playwright, console text, query strings, prompts or storage dumps.
        try:
            directory = DedicatedProfile(os.getenv("COCODB_GEMINI_DIAGNOSTICS") or
                                         Path.home() / ".local/state/cocodb-v2/diagnostics").path
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            path = directory / (uuid4().hex + ".json")
            with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as handle:
                json.dump(evidence, handle, ensure_ascii=False, sort_keys=True)
        except (OSError, AdvisorUnavailableError):
            pass  # Never replace the classified transport error with diagnostic I/O.

    def _model(self):
        model = (self.model or os.getenv("COCODB_GEMINI_MODEL") or "pro").lower()
        if model not in ("pro", "neon"):
            raise AdvisorUnavailableError("configured Gemini model must be pro or neon", submitted=False)
        return model

    def start(self, topic):
        def run(ui, _):
            ui.wait_ready()
            ui.fresh_topic()
            ui.choose_model(self._model())
            return ui.submit(advisor_prompt(topic, topic.question))
        return self._run(GEMINI_APP, run)

    def reply(self, session_id, question):
        url = gemini_chat_url(session_id)
        def run(ui, _):
            ui.wait_ready()
            ui.wait_history(url)
            return ui.submit(advisor_prompt(None, question), expected=url)[1]
        return self._run(url, run)

    def close(self, session_id):
        url = gemini_chat_url(session_id)
        def run(ui, _):
            ui.wait_ready()
            ui.wait_history(url)
            ui.stop_topic(url)
        self._run(url, run)
        return True

    def health(self):
        """Read-only login/composer health. Never submits, selects a model or creates a profile."""
        try:
            self._run(GEMINI_APP, lambda ui, _: ui.wait_ready(), diagnostics=False)
            return {"backend": "webui_playwright", "status": "ready", "detail": "signed-in composer ready"}
        except AdvisorUnavailableError as exc:
            return {"backend": "webui_playwright", "status": exc.code, "detail": str(exc)}

    def login(self, timeout=300, on_display=None):
        """Manual login on an isolated VNC display; observe the ready Gemini composer."""
        if timeout <= 0:
            raise ValueError("login timeout must be positive")

        def run(ui, context):
            ui.phase = "manual login"
            deadline = ui.clock() + timeout
            while ui.clock() < deadline:
                # Sign-in can navigate, replace a tab or open a popup while
                # this read-only observation is in flight. A destroyed DOM
                # context is not a failed login. Let the user finish the
                # normal sign-in flow and re-observe on the next bounded tick.
                try:
                    pages = list(context.pages)
                except Exception as exc:
                    if not _playwright_observation_error(exc):
                        raise
                    ui.login_observation_errors += 1
                    pages = []
                for page in reversed(pages):
                    try:
                        if page.is_closed():
                            continue
                        host = urlsplit(page.url).hostname
                        if host not in ("accounts.google.com", "gemini.google.com"):
                            continue
                        ui.page = page
                        if host == "accounts.google.com":
                            ui._check_wall()
                            continue
                        if ui.ready():
                            return "logged_in"
                    except _GoogleSigninRefused:
                        raise
                    except AuthRequiredError:
                        pass
                    except AdvisorUnavailableError as exc:
                        if str(exc) not in ("manual consent is required", "unexpected Gemini navigation"):
                            raise
                    except Exception as exc:
                        if not _playwright_observation_error(exc):
                            raise
                        ui.login_observation_errors += 1
                _wait_manual_login_tick(ui, context, pages)
            return "timeout"
        return self._run(GEMINI_APP, run, create=True, diagnostics=False,
                         on_display=on_display)
