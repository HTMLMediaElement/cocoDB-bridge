# Route A advisor adapters

The Owner remains the only execution-dispatch authority. An advisor is a
decision-only topic, not an Owner and not an execution worker. The controller
uses the existing run ledger for explicit advisor intents and publishes a
trusted `advisor/backend/session` comment only for a correlated answer.

| Advisor | Backend | Selection |
| --- | --- | --- |
| Neon | `webui_playwright` | Priority 1 (real Gemini) |
| Neon | `hapi_agy` | Priority 2, existing native D2 run protocol |
| Opus | `opus_claude` | Explicit Owner escalation with recorded handoff |

The selector pins the backend when a new run is reserved. For new topics,
change the current priority or supply known unavailable backends before
reservation. A failed/uncertain send is **not replayed on another backend**.
For native HAPI choices use the Owner's resolver-supplied spawn parameters
and advisor configuration (including the decision-only/no-delegate tool
boundary); this code reuses existing D2 reconciliation rather than building
another HAPI dispatcher. Actual native-agy/Claude runtime and tool provisioning
are not part of the offline acceptance.

## Dedicated Gemini login and read-only health

Requirements: Python 3.10+, locally installed Playwright Python package,
and Chrome at `/usr/bin/google-chrome` (or `COCODB_CHROME`). The real
Gemini transport also needs TigerVNC's `Xtigervnc` and `xauth`.
For automatic manual viewing, TigerVNC's `xtigervncviewer` is needed. The server binary is
resolved from `COCODB_VNC_SERVER`, PATH, or the user-local
`~/.local/lib/cocodb-v2/tigervnc/Xtigervnc`. No automatic package/browser
downloads and no credential import.

From any working directory, use the user launcher (a symlink to
`deploy/cocodb-login-gemini` can be placed in `~/.local/bin`):

```sh
cocodb-login-gemini --timeout 600
```

Equivalently, from the v2 repository directory:

```sh
python3 -m v2.advisor.login_gemini --timeout 600
python3 -m v2.cli advisor-health
```

The login tool launches a separate, temporary Xvnc virtual display and
opens only the dedicated profile
`~/.local/state/cocodb-v2/playwright-gemini-profile` and waits for the user to
complete Google login/consent normally. During manual sign-in, navigation,
tab replacement and transient Playwright DOM observation errors are waited
through within the login timeout. The tool checks the Gemini composer and
matches only the fixed public "This browser or app may not be secure" warning
on the Google Accounts host, never credential-entry fields or raw page text.
It returns `logged_in` only when the signed-in composer is ready and the browser
closes cleanly. An explicit Google sign-in refusal returns `auth_required`
with exit 2 rather than waiting for the remaining timeout. Do not retry
against a security refusal; use a supported authentication integration.
See [Google's supported-browser guidance](https://support.google.com/accounts/answer/7675428).
The tool does not type credentials or solve login challenges.
`--timeout 300` controls the manual wait. Chrome never uses the physical X11/Wayland desktop, even if
the shell has a DISPLAY; it receives only its temporary Xvnc display and
new display-local Xauthority. By default the command automatically starts
a VNC Viewer window attached to the private socket on the caller's graphical
display (or the confirmed local active X11 desktop). Only the Viewer opens
a visible host window. The viewer keeps the virtual screen geometry fixed
and uses an isolated config directory. The local viewer is resolved from
`COCODB_VNC_VIEWER`, PATH, or the user-local
`~/.local/lib/cocodb-v2/tigervnc/viewer-root/usr/bin/xtigervncviewer`.
Use `--no-viewer` for a remote manual connection. If no local Viewer display
is available, the program prints the private Unix socket and suggested
SSH forwarding command; connect from your workstation with
`ssh -N -L 127.0.0.1:15905:<printed-socket> <your-SSH-host>` and connect
your viewer to `127.0.0.1::15905`. Keep the login command running while
you sign in. There is no server-side VNC TCP listener, and the socket is
mode 0600 inside a private temporary directory. The owned Xvnc server
and its auth/socket directory are released after login, timeout, or error.
All real advisor/health/start/reply/close operations use the same Xvnc
pseudo-headless mode, fixed 1280x900 geometry, isolated HOME/XDG runtime,
locale, profile and Chrome launch flags as login, **without starting a
Viewer**. Login and all real operations use the explicit HTTP browser
proxy `http://192.168.2.1:1090` by default. Override with a non-credential
`COCODB_GEMINI_PROXY=scheme://host:port` when operating on a different
authorized network. There is no automatic direct or alternate proxy
fallback. This is a browser HTTP(S) transport setting, not an OS-level
egress policy. No physical display or desktop DBus is passed to Chrome. The
legacy offline fixture remains true headless.
A nonblocking file lock serializes all profile access, and a
private ownership marker prevents attaching to an existing unowned profile.
Set `COCODB_GEMINI_PROFILE` to a new dedicated directory to override the
default (never to a normal Chrome profile). A directory created by the login
tool can be reused across runs.

`advisor-health` requires no DB, HAPI client, GitHub client, or credentials
from Python. It does not send a prompt or select a model. Exit 0 = `ready`,
exit 2 = `auth_required` (including missing independent profile), exit 1 =
`unavailable`. The signed-in account affordance and composer must both be
visible; a guest composer alone is not logged in. Chrome itself manages the
dedicated browser storage. The adapter never reads cookies, account labels,
storage state, or the regular profile.

## Real and offline modes

The temporary Phase 2E default for new Neon topics is `hapi_agy` only;
supply resolver-provided native `--spawn-json` with `agent: "agy"`.
The WebUI backend remains registered so existing sessions keep their binding
and can be explicitly selected. Restore Priority 1 for a new reservation
with `--priority webui_playwright --priority hapi_agy` or
`COCODB_ADVISOR_PRIORITY=webui_playwright,hapi_agy`. The preference is read at
reservation and does not re-route existing generations.
`--advisor-mode off` (or `COCODB_ADVISOR_MODE=off`) excludes WebUI entirely.
There is no automatic retry on either WebUI or Opus after a send failure.
Opus remains an explicit Owner upgrade via `advisor-escalate`.

The real transport reads `gemini_selectors.json` each operation;
`COCODB_GEMINI_SELECTORS` overrides the table. It validates all required
selector categories. `COCODB_GEMINI_MODEL=pro` (default) or `neon` selects
the configured WebUI model option; if the local UI labels differ, adjust the
menu/selected selectors rather than silently using another model. The
`neon` key denotes a configured UI option, not a claimed Google model ID.
On each new topic, the prompt contains the `@mcp-aofc` mention, Context
Package and decision-only request. The transport does not fabricate MCP
outputs, invoke a production tunnel directly, or claim the mention was
resolved before an authenticated live smoke.

The browser must show a fresh conversation before the first send. A reply
opens the exact saved canonical `https://gemini.google.com/app/<chat_id>`;
query/fragment data is not stored as session identity. The adapter requires
a new assistant response, generation/tool indicators stopped, and a 2.5-second
stable nonempty Markdown window. It extracts visible response content only.
A timeout, selector change, limit, consent, auth wall, or uncertain result
is classified rather than replayed. Diagnostics contain phase, sanitized
site category, HTTP status, selector hits and console-error counts only
(no console text/page HTML, prompts, or browser storage). The default
diagnostic directory is `~/.local/state/cocodb-v2/diagnostics` (override
`COCODB_GEMINI_DIAGNOSTICS`).

Each real operation owns one context/browser under the lock and closes it
before returning. Close explicitly checks the saved conversation, stops a
visible generation if necessary, waits for quiet, and confirms browser
cleanup; a false/missing stop acknowledgement cannot mark the generation
closed. Closed generations are never reopened by the controller. The
cloud chat history is not deleted.

`PlaywrightFixtureTransport` remains the independent, request-intercepted
offline prototype with an injected read-only context fixture. It cannot
use a pre-existing login profile. The fixture alone uses explicit
`--no-sandbox`; the real browser retains Chromium sandboxing and does not
fall back to disabling it.

## Local verification

```sh
python3 -m unittest discover -s v2/advisor/tests -v
COCODB_TEST_CHROMIUM=/usr/bin/google-chrome \
  python3 -m unittest v2.advisor.tests.playwright_smoke -v
# Optional actual virtual-display login fixture (requires Xtigervnc + xauth)
python3 -m unittest v2.advisor.tests.virtual_display_smoke -v
# Explicit GUI smoke: briefly opens only a Viewer against the local fixture
python3 -m unittest v2.advisor.tests.vnc_viewer_smoke -v
# Actual navigation-race smoke against intercepted sign-in pages only
python3 -m unittest v2.advisor.tests.login_navigation_smoke -v
# Standard proxy transport against a local non-forwarding fixture only
python3 -m unittest v2.advisor.tests.proxy_smoke -v
bash docker/test/run-tests.sh --smoke
```

The default unit and Docker suites use only stdlib, fake transports and
local test data. The optional two browser fixture tests use isolated
temporary profiles and intercept all page requests, including a test of
the real-mode DOM, persisted chat URL, Markdown, model selection and
tool/stream completion under the normal Chromium sandbox. The virtual-display smoke additionally checks the VNC Unix socket and
owned display cleanup while using the same intercepted Gemini fixture.
These are not proof of authenticated Gemini or `@mcp-aofc` connectivity.
