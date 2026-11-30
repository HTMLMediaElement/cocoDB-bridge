"""Priority 1 Neon adapter and an isolated Playwright protocol prototype.

The fixture follows the persistent-profile browser proxy approach without
opening Gemini, importing a user profile, or connecting to a live MCP tunnel.
"""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Protocol
from uuid import uuid4

from .base import AdvisorAnswer, AdvisorTopic, TopicClosedError, TransportAdvisorBackend


class WebUIPlaywrightBackend(TransportAdvisorBackend):
    advisor = "neon"
    backend_id = "webui_playwright"


class AofcContextTunnel(Protocol):
    """Fixture seam for secure-mcp-tunnel / @mcp-aofc read-only context."""

    def read_context(self, topic: AdvisorTopic, question: str) -> str: ...


def _start_playwright():
    # Optional dependency: all contract tests and the Docker fixture use fakes.
    from playwright.sync_api import sync_playwright

    return sync_playwright().start()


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
                "args": ["--disable-background-networking", "--disable-breakpad", "--disable-crash-reporter"],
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
        page = self._browser_context().new_page()
        try:
            page.goto(self._FIXTURE_URL, wait_until="domcontentloaded")
            answer = self._submit(page, topic, topic.question)
        except BaseException:
            try:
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
        return self._submit(page, topic, question)

    def close(self, session_id: str) -> None:
        _, page = self._open_topic(session_id)
        page.close()
        if len(self._topics) == 1:
            self._stop_browser()
        del self._topics[session_id]
