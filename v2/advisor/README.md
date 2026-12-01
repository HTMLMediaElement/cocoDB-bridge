# Route A advisor adapters

The controller/Owner uses the same decision-only `AdvisorBackend` contract for
all topic generations. `AdvisorTopic` carries the subject, Owner context and
question; the reply carries the answer and the original session metadata.

| Advisor | Backend ID | Selection |
| --- | --- | --- |
| Neon | `webui_playwright` | Priority 1 |
| Neon | `hapi_agy` | Priority 2 |
| Opus | `opus_claude` | Explicit Owner handoff only |

Build an `AdvisorSelector` with the available backend instances. Use
`select_neon(priority=..., unavailable=...)` with the current configuration and
known availability **before** starting a topic. A transport error is not a
reason to replay a start on another backend. Existing sessions always use
`for_session(session)`, even after configuration changes. Use `select_opus()`
only when the Owner has explicitly upgraded the topic and prepared its context.

```python
from dataclasses import replace
from v2.advisor.base import AdvisorTopic

# selector was constructed with injected transports.
backend = selector.select_neon()
first = backend.start_topic(AdvisorTopic("Subject", "Owner context", "Question"))
follow_up = backend.reply_topic(first.session, "Another question")
comment = follow_up.to_comment()

# The Owner first persists the decision/handoff, then closes this generation.
closed = backend.close_topic(follow_up.session)
closed_comment = replace(follow_up, session=closed).to_comment()
```

After closing, persist the returned metadata and update the related advisor
comment to `status=closed`. A quoted follow-up to a closed generation is for
the Owner to package into a new `AdvisorTopic`, not for `reply_topic` to resume.
The adapter does not own the Issue relationship, dispatch execution, send
external posts, or implement the controller's close gate.

## Transport boundary

`HapiAgyBackend` and `OpusClaudeBackend` use the injected `AdvisorTransport`
contract. A real HAPI transport must correlate results and prove closure using
the D2 native REST/turn facts; these adapters do not implement or bypass that
contract. A failed or uncertain close must raise, so an open generation is not
mistakenly marked closed. The separate `external_comms` role may produce drafts
but this package contains no external-send or delegate/dispatch interface.

`WebUIPlaywrightBackend` accepts the same transport. Its
`PlaywrightFixtureTransport` is a persistent-profile protocol prototype: it
launches a headless context using a newly allocated profile, makes one page per
topic, submits a structured prompt with the `@mcp-aofc` mention and read-only
context from an injected tunnel fixture, and waits for a new response revision.
When the last topic closes, the browser stops; the next topic uses the same
profile during that run. The context manager removes the temporary profile.

The prototype deliberately has no Gemini login, live-site selectors, existing
profile input, or real `secure-mcp-tunnel` connection. The WebUI is a local HTML
fixture served via Playwright request interception, with other page requests
aborted. The tunnel is an injectable read-only context seam, not a live MCP
client. Actual authenticated Gemini/MCP integration is outside this prototype.

## Offline tests

```sh
python3 -m compileall -q v2/advisor
python3 -m unittest discover -s v2/advisor/tests -v
```

The default suite requires only the standard library. An optional real browser
smoke uses a locally installed Playwright and Chromium/Chrome, with no downloads
or login. If Playwright's own Chromium is installed, omit the executable override.

```sh
COCODB_TEST_CHROMIUM=/usr/bin/google-chrome \
  python3 -m unittest v2.advisor.tests.playwright_smoke -v
```

The smoke demonstrates a changed response on follow-up and persistent fixture
local storage across browser restarts, rather than successful live Gemini use.
