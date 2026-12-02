"""HAPI native REST facts (v0.34.5+ / v0.36.7). SSE never supplies a terminal state."""
from urllib import error, parse, request
from http.client import HTTPException
import json
import time

QUEUE_GRACE_MS = 15_000
RESTART_WINDOW_MS = 10 * 60_000
ACTIVITY_WINDOW_MS = 31 * 24 * 60 * 60_000
ARCHIVE_CLEANUP_ERRORS = frozenset({"archive-cleanup-unconfirmed", "archive-cleanup-unavailable",
                                    "archive-cleanup-timeout"})
_NATIVE_ERROR_CODES = ARCHIVE_CLEANUP_ERRORS | {"session_inactive", "session_not_found", "access_denied",
                                               "resume_unavailable", "resume_failed", "no_machine_online"}


class HubError(RuntimeError):
    def __init__(self, message, *, status=None, code=None):
        super().__init__(message)
        self.status, self.code = status, code


class HttpTransport:
    """Use caller-provided HAPI authorization; never discover local credentials."""

    def __init__(self, base_url, token, timeout=100):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self._jwt = None
        self.timeout = timeout

    def _open(self, method, path, body=None, *, stream=False, _retry=True, timeout=None):
        headers = {"Accept": "text/event-stream" if stream else "application/json"}
        if (bearer := self._jwt or self.token) and path != "/api/auth":
            headers["Authorization"] = f"Bearer {bearer}"
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        req = request.Request(self.base_url + path, method=method, data=data, headers=headers)
        try:
            deadline = self.timeout if timeout is None else timeout
            return request.urlopen(req, timeout=30 if stream else deadline)
        except error.HTTPError as exc:
            # Retain only known native machine-readable error codes, not raw
            # provider error text (which may contain paths or sensitive data).
            code = None
            try:
                failure = json.loads(exc.read(4096))
                candidate = failure.get("code") if isinstance(failure, dict) else None
                if isinstance(candidate, str) and candidate in _NATIVE_ERROR_CODES:
                    code = candidate
            except (ValueError, OSError, HTTPException):
                pass
            finally:
                exc.close()
            if exc.code == 401 and path != "/api/auth" and self.token and _retry:
                exchange = self.request("POST", "/api/auth", {"accessToken": self.token}, timeout=timeout)
                jwt = exchange.get("token") if isinstance(exchange, dict) else None
                if not isinstance(jwt, str) or not jwt:
                    raise HubError("HAPI auth exchange returned no token") from None
                self._jwt = jwt
                return self._open(method, path, body, stream=stream, _retry=False, timeout=timeout)
            detail = f"HAPI HTTP {exc.code}" + (f" ({code})" if code else "")
            raise HubError(detail, status=exc.code, code=code) from None
        except (OSError, HTTPException) as exc:
            raise HubError("HAPI transport unavailable") from exc

    def request(self, method, path, body=None, *, timeout=None, auth_retry=True):
        try:
            with self._open(method, path, body, timeout=timeout, _retry=auth_retry) as response:
                return json.load(response)
        except (ValueError, OSError, HTTPException) as exc:
            raise HubError("HAPI response unavailable or invalid") from exc

    def stream_events(self, path):
        try:
            with self._open("GET", path, stream=True) as response:
                for line in response:
                    yield line.decode("utf-8", errors="replace")
        except (OSError, HTTPException) as exc:
            raise HubError("HAPI SSE disconnected") from exc


def session_path(session_id, suffix=""):
    return f"/api/sessions/{parse.quote(session_id, safe='')}{suffix}"


def metadata(session):
    return session.get("metadata") or {}


def is_idle(session):
    return session.get("thinking") is False and session.get("backgroundTaskCount") == 0


def runner_owned(session):
    meta = metadata(session)
    return (meta.get("startedBy") == "runner" or meta.get("startedFromRunner") is True
            or bool(meta.get("codexResumePending")))


def is_archived(session):
    return (session.get("active") is False and is_idle(session)
            and metadata(session).get("lifecycleState") == "archived")


def envelope(row):
    value = row.get("content")
    if not isinstance(value, dict):
        return {}
    for candidate in (
        value, value.get("message"),
        (value.get("data") or {}).get("message") if isinstance(value.get("data"), dict) else None,
        (value.get("payload") or {}).get("message") if isinstance(value.get("payload"), dict) else None,
    ):
        if isinstance(candidate, dict) and "role" in candidate and "content" in candidate:
            return candidate
    return {}


def has_output(row):
    """Recognize native visible reply/error shapes, not model status envelopes or prose guesses."""
    record = envelope(row)
    body = record.get("content")
    if record.get("role") not in ("agent", "assistant") or not isinstance(body, dict):
        return False

    def nonempty(value):
        return isinstance(value, str) and bool(value.strip())

    if body.get("type") == "text":
        return not body.get("live") and nonempty(body.get("text"))
    data = body.get("data") or {}
    if not isinstance(data, dict) or data.get("live") or data.get("isMeta") or data.get("isCompactSummary"):
        return False
    if body.get("type") == "codex":
        if data.get("type") == "generated-image":
            return nonempty(data.get("imageId") or data.get("image_id"))
        return data.get("type") in ("message", "error") and nonempty(data.get("message"))
    if body.get("type") == "output":
        tag = data.get("type")
        if tag == "agy_message":
            return nonempty(data.get("content"))
        if tag == "result":
            return data.get("is_error") is True or nonempty(data.get("result"))
        if tag == "system":
            return data.get("subtype") == "api_error"
        if tag == "assistant":
            if nonempty(data.get("message")) or nonempty(data.get("error")):
                return True
            message = data.get("message")
            content = message.get("content") if isinstance(message, dict) else None
            return nonempty(content) or (isinstance(content, list) and any(
                isinstance(block, dict) and block.get("type") == "text" and nonempty(block.get("text"))
                for block in content
            ))
    return False


class HapiClient:
    def __init__(self, transport):
        self.transport = transport
        self._usage_cache = {}

    def usage_request(self, path):
        """Optional native dashboard facts: short timeout, no auth refresh or busy retry."""
        now = time.monotonic()
        previous = self._usage_cache.get(path)
        if previous is not None and now - previous[0] < 60:
            return previous[1]
        try:
            value = self.transport.request("GET", path, timeout=2, auth_retry=False)
        except HubError:
            value = None
        self._usage_cache[path] = (now, value)
        return value

    def sessions(self):
        return self.transport.request("GET", "/api/sessions")["sessions"]

    def session(self, session_id):
        return self.transport.request("GET", session_path(session_id))["session"]

    def activity(self, session_id, since, until):
        since = max(0, since, until - ACTIVITY_WINDOW_MS)
        query = parse.urlencode({"since": min(since, until - 1), "until": until})
        response = self.transport.request("GET", f"/api/activity?{query}")
        return next((row for row in response["sessions"] if row["id"] == session_id),
                    {"turns": [], "waits": []})

    def queued_state(self, session_id, local_id):
        return self.transport.request(
            "POST", session_path(session_id, "/messages/queued-state"), {"localIds": [local_id]},
        )

    def message_head(self, session_id):
        page = self.transport.request("GET", session_path(session_id, "/messages?limit=1"))
        head = page["page"]
        return {
            "at": head["snapshotHeadAt"] if head["snapshotHeadAt"] is not None else 0,
            "seq": head["snapshotHeadSeq"] if head["snapshotHeadSeq"] is not None else 1,
            "epoch": head["epoch"],
            "pending": [
                row["localId"] for row in page["messages"]
                if envelope(row).get("role") == "user" and row.get("localId") and row.get("invokedAt") is None
            ],
        }

    def messages_after(self, session_id, before, max_pages=10):
        """Only the interval following the dispatch cursor, capped at 2,000 rows."""
        cursor = (before["at"], before["seq"])
        until = None
        messages = []
        for _ in range(max_pages):
            query = {"limit": 200, "afterAt": cursor[0], "afterSeq": cursor[1], "epoch": before["epoch"]}
            if until is not None:
                query.update(untilAt=until[0], untilSeq=until[1])
            response = self.transport.request(
                "GET", session_path(session_id, "/messages?" + parse.urlencode(query)),
            )
            page = response["page"]
            if page["reset"] or page["epoch"] != before["epoch"]:
                return messages, "message history epoch changed"
            head = (page["snapshotHeadAt"], page["snapshotHeadSeq"])
            if until is None:
                until = head
            elif head != until:
                return messages, "message interval changed during readback"
            messages.extend(response["messages"])
            if not page["hasMore"]:
                return messages, None
            next_cursor = (page["nextAfterAt"], page["nextAfterSeq"])
            if None in next_cursor or next_cursor <= cursor:
                return messages, "message cursor did not advance"
            cursor = next_cursor
        return messages, "bounded message interval exceeds 2,000 rows"

    def send(self, session_id, local_id, prompt):
        return self.transport.request("POST", session_path(session_id, "/messages"), {
            "text": prompt, "localId": local_id, "deliveryMode": "queue",
        })

    def resume(self, session_id):
        return self.transport.request("POST", session_path(session_id, "/resume"), {})

    def spawn(self, spec):
        machine = spec["machine"]
        body = {key: value for key, value in spec.items() if key != "machine"}
        body.pop("waitForReply", None)
        # Owner supplies the resolved backend and an exact, already prepared directory.
        body["sessionType"] = "simple"
        agent = body.get("agent")
        if agent == "codex":
            body["permissionMode"] = "yolo"
            if body.get("effort") and not body.get("modelReasoningEffort"):
                body["modelReasoningEffort"] = body.pop("effort")
        elif agent == "claude":
            body["permissionMode"] = "bypassPermissions"
        elif agent == "dsh":
            # HAPI >=0.35.1 maps boolean yolo on /spawn to `hapi dsh --yolo`
            # (DSH_PERMISSION_MODE=danger-full-access + AcpPermissionHandler),
            # while rejecting permissionMode (empty flavor catalog) and spawn-time
            # effort flags (effort is applied post-spawn via /model-reasoning-effort).
            body.pop("permissionMode", None)
            body.pop("effort", None)
            body.pop("modelReasoningEffort", None)
            if body.get("yolo") is not False:
                body["yolo"] = True
        return self.transport.request("POST", f"/api/machines/{parse.quote(machine, safe='')}/spawn", body)

    def set_model_reasoning_effort(self, session_id, effort):
        return self.transport.request(
            "POST",
            session_path(session_id, "/model-reasoning-effort"),
            {"modelReasoningEffort": effort},
        )

    def spawn_matches(self, spec):
        return [session for session in self.sessions() if
                metadata(session).get("path") == spec["directory"]
                and metadata(session).get("machineId") == spec["machine"]]

    def archive(self, session_id, *, require_receipt=False):
        failure = None
        try:
            receipt = self.transport.request("POST", session_path(session_id, "/archive"), {})
            if not isinstance(receipt, dict) or receipt.get("ok") is not True:
                return False
        except HubError as exc:
            if exc.status not in (None, 409):
                raise
            failure = exc
        try:
            observed = self.session(session_id)
        except HubError:
            return False  # receipt or conflict without readback is unconfirmed
        # v0.34.5 can mark the row archived before Runner StopSession proves
        # process-tree exit. Retry native archive, not just the cached state.
        if failure and (require_receipt or runner_owned(observed) or failure.code in ARCHIVE_CLEANUP_ERRORS):
            return False
        return observed.get("id") == session_id and is_archived(observed)

    def abort(self, session_id):
        self.transport.request("POST", session_path(session_id, "/abort"), {})
        return self.session(session_id)

    def wakes(self):
        """Every complete data frame wakes REST, including connection/gap/heartbeat.
        Reconnect without a replay cursor: REST reconciles all unsettled runs.
        """
        data = False
        for line in self.transport.stream_events("/api/events?all=true"):
            if line.startswith("data:"):
                data = True
            elif not line.strip():
                if data:
                    yield None
                data = False


class Reconciler:
    def __init__(self, hapi, *, settle_ms=1000):
        self.hapi = hapi
        self.settle_ms = settle_ms

    @staticmethod
    def _observation(state, detail, evidence=None):
        return {"state": state, "detail": detail, "evidence": evidence, "stable_since": None}

    def observe(self, run, now, *, origin=None):
        sid, local_id = run["session_id"], run["dispatch_local_id"]
        attempted_at = run["attempted_at"]
        queue = self.hapi.queued_state(sid, local_id)
        session = self.hapi.session(sid)
        facts = {"queue": queue, "session": {
            "active": session.get("active"), "thinking": session.get("thinking"),
            "backgroundTaskCount": session.get("backgroundTaskCount"),
            "lifecycleState": metadata(session).get("lifecycleState"),
            "activeTurnStartedAt": session.get("activeTurnStartedAt"),
        }}
        if (session.get("id") != sid or origin and (
                metadata(session).get("path") != origin["directory"]
                or metadata(session).get("machineId") != origin["machine_id"])):
            return self._observation("needs-human", "native session identity changed", facts)
        invoked = [row["invokedAt"] for row in queue["invokedLocalMessages"]
                   if row["localId"] == local_id]
        prior_invocation = (run.get("evidence") or {}).get("invokedAt")
        if prior_invocation is not None and invoked != [prior_invocation]:
            return self._observation("needs-human", "native invocation identity changed",
                                     {**facts, "priorInvokedAt": prior_invocation})
        if local_id in queue.get("dispatchingLocalIds", []):
            if session.get("active") is False and now - attempted_at >= QUEUE_GRACE_MS:
                return self._observation("needs-human", "delivery confirmation unavailable in inactive session", facts)
            return self._observation("sending", "native delivery confirmation pending", facts)
        if local_id in queue["indeterminateLocalIds"]:
            # Shared Codex dequeues before its userMessage projection can ACK consumption.
            meta = metadata(session)
            if (meta.get("flavor") == "codex" and (meta.get("capabilities") or {}).get("concurrentClients") is True
                    and session.get("active") is True and now - attempted_at < QUEUE_GRACE_MS):
                return self._observation("sending", "waiting for native shared Codex dequeue ACK", facts)
            return self._observation("needs-human", "native delivery is indeterminate", facts)
        if local_id in queue["queuedLocalIds"]:
            if invoked:
                return self._observation("needs-human", "contradictory queued/invoked facts", facts)
            if session.get("active") is False and now - attempted_at >= QUEUE_GRACE_MS:
                return self._observation("needs-human", "queued input remains undelivered in inactive session", facts)
            return self._observation("queued", "waiting for native consumption", facts)
        if len(invoked) != 1:
            state = "needs-human" if now - attempted_at >= QUEUE_GRACE_MS or invoked else "sending"
            return self._observation(state, "cannot uniquely locate dispatched input", facts)

        invocation = invoked[0]
        facts["invokedAt"] = invocation
        activity = self.hapi.activity(sid, min(attempted_at, invocation) - 1, now)
        turns = [turn for turn in activity["turns"]
                 if turn["end"] is None or turn["end"] >= invocation]
        turn = max(turns, key=lambda item: item["start"], default=None)
        facts.update(turn=turn, waits=activity["waits"])
        if not is_idle(session) or any(t["end"] is None for t in turns):
            return self._observation("invoked", "native turn or background work still active", facts)
        if any(wait["end"] is None for wait in activity["waits"]):
            return self._observation("invoked", "native input/permission wait is still open", facts)
        recovery = turn["endReason"] if turn and turn["endReason"] in ("hub_restart", "expired") else None
        if recovery and now - turn["end"] < RESTART_WINDOW_MS:
            # Use the relevant ended REST turn, not a deadline restarted on each poll.
            return self._observation("recovering", f"{recovery} recovery window", facts)

        messages, problem = self.hapi.messages_after(sid, run["before"])
        inputs = [row for row in messages if envelope(row).get("role") == "user"]
        ours = [row for row in inputs if row.get("localId") == local_id and row.get("invokedAt") == invocation]
        # Other inputs (including a batch consumed together) cannot share a result.
        input_position = (invocation, ours[0].get("seq") or 0) if len(ours) == 1 else (invocation, 0)
        outputs = [row for row in messages if has_output(row)
                   and (row["createdAt"], row.get("seq") or 0) > input_position]
        facts.update(inputs=inputs, outputs=outputs,
                     message_ids=[[row["id"], row.get("contentRevision"), row.get("invokedAt")] for row in messages])
        if not turn:
            problem = problem or "no relevant ended turn"
        elif turn["endReason"] == "session_end" and invocation == turn["end"]:
            problem = problem or "invocation coincides with session-end queue sweep"
        if len(inputs) != 1 or len(ours) != 1:
            problem = problem or "input/result association is ambiguous"
        if not outputs:
            problem = problem or "no attributable output or error"
        if recovery and session.get("active") is not True:
            problem = problem or f"{recovery} recovery window elapsed without a live readback"
        # Check the native level again so the interval wasn't read across a new turn.
        after = self.hapi.session(sid)
        if (not is_idle(after) or after.get("active") != session.get("active")
                or after.get("thinkingAt") != session.get("thinkingAt")):
            return self._observation("invoked", "session changed during message readback", facts)
        facts["ambiguity"] = problem
        if run["stable_since"] is not None and facts == run["evidence"]:
            if now - run["stable_since"] >= self.settle_ms:
                return {
                    "state": "needs-human" if problem else "settled",
                    "detail": problem or "native turn stopped; business acceptance belongs to Owner",
                    "evidence": facts, "stable_since": run["stable_since"],
                }
            return {"state": "invoked", "detail": "waiting for second separated snapshot",
                    "evidence": facts, "stable_since": run["stable_since"]}
        return {"state": "invoked", "detail": "first stopped-turn snapshot",
                "evidence": facts, "stable_since": now}
