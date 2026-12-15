"""HAPI native REST facts (v0.34.5+ / v0.36.7). SSE never supplies a terminal state."""
from urllib import error, parse, request
from enum import Enum
from http.client import HTTPException
import hashlib
import json
import threading
import time

QUEUE_GRACE_MS = 15_000
RESTART_WINDOW_MS = 10 * 60_000
ACTIVITY_WINDOW_MS = 31 * 24 * 60 * 60_000
ARCHIVE_CLEANUP_ERRORS = frozenset({"archive-cleanup-unconfirmed", "archive-cleanup-unavailable",
                                    "archive-cleanup-timeout"})
_NATIVE_ERROR_CODES = ARCHIVE_CLEANUP_ERRORS | {"session_inactive", "session_not_found", "access_denied",
                                               "resume_unavailable", "resume_failed", "no_machine_online",
                                               "runner_upgrade_required"}
# Explicit quota collection allows room for the Hub's 20s machine RPC.
# The usage cache below covers passive dashboard summaries only.
USAGE_TIMEOUT = 25
USAGE_SUCCESS_TTL = 60
USAGE_FAILURE_TTL = 5
USAGE_AUTH_TIMEOUT = 4


class HubError(RuntimeError):
    def __init__(self, message, *, status=None, code=None):
        super().__init__(message)
        self.status, self.code = status, code


class UsageFailure(str, Enum):
    TIMEOUT = "timeout"
    AUTH = "auth"
    HTTP = "http"
    UNSUPPORTED = "unsupported"


def usage_failure(exc):
    """Classify an optional read without carrying an exception/body into a receipt."""
    if isinstance(exc, HubError):
        if exc.status in (401, 403):
            return UsageFailure.AUTH
        if exc.code == "runner_upgrade_required" or exc.status in (404, 405, 501):
            return UsageFailure.UNSUPPORTED
        if exc.status in (408, 504):
            return UsageFailure.TIMEOUT
    cause = exc
    while cause is not None:
        if isinstance(cause, TimeoutError) or (
                isinstance(cause, error.URLError) and isinstance(cause.reason, TimeoutError)):
            return UsageFailure.TIMEOUT
        cause = cause.__cause__
    return UsageFailure.HTTP


class HttpTransport:
    """Use caller-provided HAPI authorization; never discover local credentials."""

    def __init__(self, base_url, token, timeout=100):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self._jwt = None
        self.timeout = timeout
        self._auth_lock = threading.Lock()

    def _open(self, method, path, body=None, *, stream=False, _retry=True, timeout=None):
        started = time.monotonic()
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
                def remaining():
                    if timeout is None:
                        return None
                    left = timeout - (time.monotonic() - started)
                    if left <= 0:
                        raise HubError("HAPI auth budget elapsed") from TimeoutError()
                    return left

                budget = remaining()
                if not self._auth_lock.acquire(timeout=-1 if budget is None else budget):
                    raise HubError("HAPI auth budget elapsed") from TimeoutError()
                try:
                    # SSE and optional reads can see the same expired JWT.
                    # If another request refreshed it, reuse that exchange.
                    if not self._jwt or self._jwt == bearer:
                        budget = remaining()
                        exchange = self.request("POST", "/api/auth", {"accessToken": self.token},
                                                timeout=None if budget is None else min(USAGE_AUTH_TIMEOUT, budget))
                        jwt = exchange.get("token") if isinstance(exchange, dict) else None
                        if not isinstance(jwt, str) or not jwt:
                            raise HubError("HAPI auth exchange returned no token", status=401) from None
                        self._jwt = jwt
                finally:
                    self._auth_lock.release()
                return self._open(method, path, body, stream=stream, _retry=False, timeout=remaining())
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


def message_position(row):
    return (row["invokedAt"] if row.get("invokedAt") is not None else row["createdAt"], row["seq"])


def _messages_after(read, session_id, before, max_pages=10, *, until=None, continuation=None):
    """Shared forward pagination for reconciliation and optional usage.

    A pinned head and epoch bound the scan, including non-visible usage rows.
    """
    cursor = (before["at"], before["seq"])
    messages = []

    def fail(reason, detail):
        if continuation is not None:
            continuation["block_reason"] = reason
        return messages, detail

    for _ in range(max_pages):
        query = {"limit": 200, "afterAt": cursor[0], "afterSeq": cursor[1], "epoch": before["epoch"]}
        if until is not None:
            query.update(untilAt=until[0], untilSeq=until[1])
        response = read(session_path(session_id, "/messages?" + parse.urlencode(query)))
        if isinstance(response, UsageFailure):
            return fail("history_unavailable", "message interval unavailable")
        page = response["page"]
        if page["reset"] or page["epoch"] != before["epoch"]:
            return fail("history_reset", "message history epoch changed")
        head = (page["snapshotHeadAt"], page["snapshotHeadSeq"])
        if until is None:
            until = head
        elif head != until:
            return fail("history_changed", "message interval changed during readback")
        next_cursor = (page["nextAfterAt"], page["nextAfterSeq"])
        position = cursor
        for row in response["messages"]:
            point = message_position(row)
            if None in next_cursor or not position < point <= next_cursor <= until:
                return fail("history_invalid", "message outside native page bounds")
            position = point
            messages.append(row)
        if not page["hasMore"]:
            if None not in until and cursor < until and next_cursor != until:
                return fail("history_invalid", "message interval ended before snapshot head")
            return messages, None
        if None in next_cursor or not cursor < next_cursor < until:
            return fail("history_invalid", "message cursor did not advance")
        cursor = next_cursor
    if continuation is not None:
        continuation["cursor"] = list(cursor)
        return messages, None
    return messages, "bounded message interval exceeds page budget"


def usage_history(read, session_id):
    """Read a fresh bounded transcript, retaining a valid prefix as partial.

    Read from the beginning (including pre-binding rows for Codex baselines).
    An observed epoch change invalidates the whole sample, not just its tail.
    """
    path = session_path(session_id, "/messages?limit=1")
    first = read(path)
    if not isinstance(first, dict):
        return [], None, False
    page = first["page"]
    epoch = page["epoch"]
    head = (page["snapshotHeadAt"], page["snapshotHeadSeq"])
    if type(epoch) is not int or epoch < 0 or page["reset"]:
        return [], None, False
    if head == (None, None):
        rows, problem = [], None
    elif not all(type(value) is int and value >= 0 for value in head):
        return [], None, False
    else:
        rows, problem = _messages_after(read, session_id, {"at": 0, "seq": 1, "epoch": epoch}, until=head)
        if problem in ("message history epoch changed", "message interval changed during readback"):
            return [], None, False

    # Check the live epoch again, also detecting an in-place content revision
    # or a head advance while the pages were read.
    last = read(path)
    complete = problem is None
    if not isinstance(last, dict):
        complete = False
    else:
        after = last["page"]
        if after["reset"] or after["epoch"] != epoch:
            return [], None, False
        complete &= ((after["snapshotHeadAt"], after["snapshotHeadSeq"]) == head
                     and after.get("readThroughRevision") == page.get("readThroughRevision"))
    positions = [message_position(row) for row in rows]
    if any(not all(type(value) is int for value in pos) for pos in positions):
        return [], None, False
    if (positions != sorted(set(positions)) or len({row["id"] for row in rows}) != len(rows)
            or any(pos > head for pos in positions)):
        return [], None, False
    return rows, epoch, complete


class HapiClient:
    def __init__(self, transport):
        self.transport = transport
        self._usage_cache = {}
        self._usage_failures = {}
        self._usage_lock = threading.Lock()

    def usage_request(self, path, *, timeout=None):
        """Optional controller observations; cache dashboard facts, not transcript pages.

        Return native JSON on success or a whitelisted UsageFailure. Only one
        bounded JWT refresh is allowed; neither 403 nor provider failures retry.
        """
        endpoint = parse.urlsplit(path).path.rstrip("/")
        if endpoint.endswith("/agent-quotas") or endpoint == "/api/usage/quotas":
            return UsageFailure.UNSUPPORTED  # active probes belong exclusively to usage-refresh
        dashboard = path.startswith("/api/usage/")
        now = time.monotonic()
        if dashboard:
            with self._usage_lock:
                previous = self._usage_cache.get(path)
                if previous is not None and now - previous[0] < USAGE_SUCCESS_TTL:
                    return previous[1]
                previous = self._usage_failures.get(path)
                if previous is not None and now - previous[0] < USAGE_FAILURE_TTL:
                    return previous[1]
        try:
            budget = USAGE_TIMEOUT if timeout is None else min(timeout, USAGE_TIMEOUT)
            if budget <= 0:
                return UsageFailure.TIMEOUT
            value = self.transport.request("GET", path, timeout=budget, auth_retry=True)
            if not isinstance(value, dict):
                value = UsageFailure.HTTP
            elif path.startswith("/api/usage/summary") and not isinstance(value.get("totals"), dict):
                value = UsageFailure.UNSUPPORTED
        except (HubError, OSError, HTTPException, ValueError, TypeError, KeyError) as exc:
            value = usage_failure(exc)
        if dashboard:
            with self._usage_lock:
                observed = (time.monotonic(), value)
                if isinstance(value, UsageFailure):
                    self._usage_cache.pop(path, None)
                    self._usage_failures[path] = observed
                else:
                    self._usage_failures.pop(path, None)
                    self._usage_cache[path] = observed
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
            "revision": head.get("readThroughRevision"),
            "pending": [
                row["localId"] for row in page["messages"]
                if envelope(row).get("role") == "user" and row.get("localId") and row.get("invokedAt") is None
            ],
        }

    def messages_after(self, session_id, before, max_pages=10, *, until=None, continuation=None):
        """Read one budget. Callers without a continuation cannot accept a partial interval."""
        return _messages_after(lambda path: self.transport.request("GET", path), session_id, before,
                               max_pages, until=until, continuation=continuation)

    def send(self, session_id, local_id, prompt):
        return self.transport.request("POST", session_path(session_id, "/messages"), {
            "text": prompt, "localId": local_id, "deliveryMode": "queue",
        })

    def resume(self, session_id):
        return self.transport.request("POST", session_path(session_id, "/resume"), {})

    def spawn(self, spec):
        machine = spec["machine"]
        body = {key: value for key, value in spec.items()
                if key not in ("machine", "runtime_only", "runtime_only_actor", "runtime_only_source")}
        body.pop("waitForReply", None)
        # Owner supplies the resolved backend and an exact, already prepared directory.
        body["sessionType"] = "simple"
        agent = body.get("agent")
        restricted = body.get("permissionMode") in ("read-only", "plan")
        if restricted:
            body["permissionMode"] = read_mode(agent)
            body.pop("yolo", None)
        if agent == "codex":
            body.setdefault("permissionMode", "yolo")
            if body.get("effort") and not body.get("modelReasoningEffort"):
                body["modelReasoningEffort"] = body.pop("effort")
        elif agent == "claude":
            body.setdefault("permissionMode", "bypassPermissions")
        elif agent == "cursor":
            body.setdefault("permissionMode", "yolo")
            body.pop("effort", None)
            body.pop("modelReasoningEffort", None)
            body.pop("yolo", None)
        elif agent == "dsh":
            # DSH launch presets are separate from the UI permission catalog.
            body.pop("effort", None)
            body.pop("modelReasoningEffort", None)
            if body.get("permissionMode") == "yolo":
                body.pop("permissionMode")
            if "permissionMode" not in body and body.get("yolo") is not False:
                body["yolo"] = True
        return self.transport.request("POST", f"/api/machines/{parse.quote(machine, safe='')}/spawn", body)

    def set_model(self, session_id, model):
        return self.transport.request("POST", session_path(session_id, "/model"), {"model": model})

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

    def matches_spawn_identity(self, row, spec, attempted_at):
        # /sessions summaries omit startedBy. Check the full record before
        # binding, including the identity used to select the summary.
        if attempted_at is None or metadata(row).get("groupLeaderId") is not None:
            return False
        session = self.session(row["id"])
        meta = metadata(session)
        created = session.get("createdAt")
        return (session.get("id") == row["id"]
                and meta.get("path") == spec["directory"]
                and meta.get("machineId") == spec["machine"]
                and meta.get("flavor") == spec["agent"]
                and session.get("model") == spec.get("model")
                and meta.get("startedBy") == "runner"
                and meta.get("groupLeaderId") is None
                and type(created) is int and created >= attempted_at)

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


def read_mode(agent):
    # Launch modes. Plan restricts tools but is not an OS sandbox.
    if agent in ("cursor", "claude", "agy"):
        return "plan"
    if agent in ("codex", "dsh"):
        return "read-only"
    raise ValueError("no read-only launch mode for this agent")


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _summarize_batch(scan, rows, local_id):
    """Retain enough of a long interval to prove uniqueness and recover its answer."""
    refs = [[row["id"], row.get("contentRevision"), row.get("invokedAt")] for row in rows]
    scan["message_count"] = scan.get("message_count", 0) + len(rows)
    # Usage only charges intervals it can reread in full. Never offer prefix IDs
    # for a multi-budget reply. The chained digest covers *all* batches.
    scan["message_ids"] = refs if "cursor" not in scan and "digest" not in scan else []
    inputs = list(scan.get("inputs", []))
    outputs = list(scan.get("outputs", []))
    for row in rows:
        if envelope(row).get("role") == "user":
            scan["input_count"] = scan.get("input_count", 0) + 1
            # A second input already disproves unique attribution.
            if len(inputs) < 2:
                inputs.append(row)
        elif (inputs and inputs[0].get("localId") == local_id and has_output(row)
              and (row["createdAt"], row["seq"]) > message_position(inputs[0])):
            outputs.append(row)
    scan["digest"] = _digest([scan.get("digest"), refs, inputs, outputs])
    scan["inputs"] = inputs
    if not scan["message_ids"] and outputs:
        # An earlier error vetoes native_answer even when later output is text.
        # A trailing generated image must not displace the last textual answer.
        keep = {len(outputs) - 1}
        for index, row in enumerate(outputs):
            data = envelope(row)["content"].get("data") or {}
            if (data.get("is_error") or data.get("error") or data.get("type") == "error"
                    or data.get("subtype") == "api_error"):
                keep.add(index)
                break
        for index in reversed(range(len(outputs))):
            if (envelope(outputs[index])["content"].get("data") or {}).get("type") != "generated-image":
                keep.add(index)
                break
        outputs = [outputs[index] for index in sorted(keep)]
    scan["outputs"] = outputs


class Reconciler:
    def __init__(self, hapi, *, settle_ms=1000):
        self.hapi = hapi
        self.settle_ms = settle_ms

    @staticmethod
    def _observation(state, detail, evidence=None):
        return {"state": state, "detail": detail, "evidence": evidence, "stable_since": None}

    def _blocked(self, code, detail, facts):
        return self._observation("needs-human", detail, {**facts, "block_reason": code})

    @staticmethod
    def _pending_request_ids(session, turn):
        # Native async questions remain in requests until answered, even after
        # their turn ends. Only explicitly nonblocking, older input is historical.
        requests = (session.get("agentState") or {}).get("requests") or {}
        return sorted(key for key, row in requests.items() if not (
            is_idle(session) and turn and turn["endReason"] == "idle" and turn["end"] is not None
            and row.get("tool") == "request_user_input"
            and isinstance(row.get("arguments"), dict) and row["arguments"].get("isBlocking") is False
            and isinstance(row.get("createdAt"), (int, float)) and row["createdAt"] < turn["end"]))

    def _interval(self, run):
        """One read budget of one stopped-turn snapshot. Resume from the ledger after restart."""
        sid, before = run["session_id"], run["before"]
        head = self.hapi.message_head(sid)
        scan = dict((run.get("evidence") or {}).get("scan", {}))
        if head["epoch"] != before["epoch"]:
            return {}, ("history_reset", "message history epoch changed")
        if scan.get("head") != head:
            scan = {"head": head}
        at, seq = scan.pop("cursor", (before["at"], before["seq"]))
        rows, problem = self.hapi.messages_after(
            sid, {"at": at, "seq": seq, "epoch": before["epoch"]},
            until=(head["at"], head["seq"]), continuation=scan)
        if problem:
            return {}, (scan["block_reason"], problem)
        _summarize_batch(scan, rows, run["dispatch_local_id"])
        return scan, None

    def observe(self, run, now, *, origin=None, recover_indeterminate=False):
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
            return self._blocked("session_changed", "native session identity changed", facts)
        invoked = [row["invokedAt"] for row in queue["invokedLocalMessages"]
                   if row["localId"] == local_id]
        previous = run.get("evidence") or {}
        scan = previous.get("scan") or {}
        comparison = scan.get("comparison")
        if run["stable_since"] is not None:
            comparison = [run["stable_since"], previous.get("snapshot_digest")]

        def scanning(interval):
            if comparison:
                interval["comparison"] = comparison
            facts["scan"] = interval
            return self._observation("invoked", "reading native message interval", facts)

        interval = None
        recovered = False
        if ((recover_indeterminate or scan.get("recover") or previous.get("recoveredInvocation"))
                and local_id in queue["indeterminateLocalIds"]
                and local_id not in queue["queuedLocalIds"]
                and local_id not in queue.get("dispatchingLocalIds", [])):
            # Explicit recovery may use the persisted native user message when
            # the transient queue receipt remains indeterminate. Normal polling
            # retains its existing stop; never synthesize or re-send an input.
            interval, problem = self._interval(run)
            if "cursor" in interval:
                interval["recover"] = True
                if "invokedAt" in previous:
                    facts["invokedAt"] = previous["invokedAt"]
                return scanning(interval)
            inputs = interval.get("inputs", [])
            ours = [row for row in inputs if row.get("localId") == local_id]
            invocation = ours[0].get("invokedAt") if len(ours) == 1 else None
            if (not problem and len(inputs) == 1 and type(invocation) is int
                    and invocation >= attempted_at and (not invoked or invoked == [invocation])):
                invoked = [invocation]
                recovered = True
                facts["recoveredInvocation"] = {"message_id": ours[0]["id"], "invokedAt": invocation}
        prior_invocation = previous.get("invokedAt")
        if prior_invocation is not None and invoked != [prior_invocation]:
            return self._blocked("invocation_changed", "native invocation identity changed",
                                 {**facts, "priorInvokedAt": prior_invocation})
        if local_id in queue.get("dispatchingLocalIds", []):
            if session.get("active") is False and now - attempted_at >= QUEUE_GRACE_MS:
                return self._blocked("delivery_unconfirmed", "delivery confirmation unavailable in inactive session", facts)
            return self._observation("sending", "native delivery confirmation pending", facts)
        if local_id in queue["indeterminateLocalIds"] and not recovered:
            # Shared Codex dequeues before its userMessage projection can ACK consumption.
            meta = metadata(session)
            if (meta.get("flavor") == "codex" and (meta.get("capabilities") or {}).get("concurrentClients") is True
                    and session.get("active") is True and now - attempted_at < QUEUE_GRACE_MS):
                return self._observation("sending", "waiting for native shared Codex dequeue ACK", facts)
            return self._blocked("indeterminate", "native delivery is indeterminate", facts)
        if local_id in queue["queuedLocalIds"]:
            if invoked:
                return self._blocked("queue_conflict", "contradictory queued/invoked facts", facts)
            if session.get("active") is False and now - attempted_at >= QUEUE_GRACE_MS:
                return self._blocked("queued_inactive", "queued input remains undelivered in inactive session", facts)
            return self._observation("queued", "waiting for native consumption", facts)
        if len(invoked) != 1:
            detail = "cannot uniquely locate dispatched input"
            if invoked or now - attempted_at >= QUEUE_GRACE_MS:
                return self._blocked("conflicting_inputs" if invoked else "invocation_missing", detail, facts)
            return self._observation("sending", detail, facts)

        invocation = invoked[0]
        facts["invokedAt"] = invocation
        activity = self.hapi.activity(sid, min(attempted_at, invocation) - 1, now)
        turns = [turn for turn in activity["turns"]
                 if turn["end"] is None or turn["end"] >= invocation]
        turn = max(turns, key=lambda item: item["start"], default=None)
        facts.update(turn=turn, waits=activity["waits"])
        facts["session"]["pendingRequestIds"] = self._pending_request_ids(session, turn)
        if not is_idle(session) or any(t["end"] is None for t in turns):
            return self._observation("invoked", "native turn or background work still active", facts)
        if facts["session"]["pendingRequestIds"]:
            return self._observation("invoked", "native input/permission request is still pending", facts)
        # An idle-ended turn with no active pending requests implicitly closes earlier
        # waits, including while the session remains connected. The active-turn
        # and background-work guard above still applies.
        if any(wait["end"] is None and not (
                turn and turn["endReason"] == "idle"
                and wait["start"] < turn["end"])
               for wait in activity["waits"]):
            return self._observation("invoked", "native input/permission wait is still open", facts)
        recovery = turn["endReason"] if turn and turn["endReason"] in ("hub_restart", "expired") else None
        if recovery and now - turn["end"] < RESTART_WINDOW_MS:
            # Use the relevant ended REST turn, not a deadline restarted on each poll.
            return self._observation("recovering", f"{recovery} recovery window", facts)

        if interval is None:
            interval, problem = self._interval(run)
            if "cursor" in interval:
                return scanning(interval)
        inputs = interval.get("inputs", [])
        ours = [row for row in inputs if row.get("localId") == local_id and row.get("invokedAt") == invocation]
        outputs = interval.get("outputs", [])
        facts.update({k: v for k, v in interval.items() if k not in ("comparison", "recover")})
        # Shared Codex can identify a turn by localId. Multiple inputs bound to
        # the same turn cannot own its result, even if a row is missing on REST.
        mapping = metadata(session).get("conversationHistoryTurns") or {}
        if turn_id := mapping.get(local_id):
            facts["native_turn_id"] = turn_id
            if any(key != local_id and value == turn_id for key, value in mapping.items()):
                problem = problem or ("conflicting_inputs", "input/result association is ambiguous")
        if not turn:
            problem = problem or ("no_ended_turn", "no relevant ended turn")
        elif turn["endReason"] == "session_end" and invocation == turn["end"]:
            problem = problem or ("session_end_sweep", "invocation coincides with session-end queue sweep")
        if len(inputs) != 1 or len(ours) != 1:
            problem = problem or ("conflicting_inputs" if inputs else "invocation_missing",
                                  "input/result association is ambiguous")
        if not outputs:
            problem = problem or ("no_output", "no attributable output or error")
        if recovery and session.get("active") is not True:
            problem = problem or ("recovery_expired", f"{recovery} recovery window elapsed without a live readback")
        # A forward page echoes requestedUntil even if the live head advanced.
        if interval and self.hapi.message_head(sid) != interval["head"]:
            return self._observation("invoked", "message interval changed during readback",
                                     {"invokedAt": invocation})
        # Check the native level again so the interval wasn't read across a new turn.
        after = self.hapi.session(sid)
        if (after.get("id") != sid or not is_idle(after) or self._pending_request_ids(after, turn)
                or any(metadata(after).get(key) != metadata(session).get(key)
                       for key in ("machineId", "path", "conversationHistoryTurns"))
                or after.get("active") != session.get("active")
                or after.get("thinkingAt") != session.get("thinkingAt")):
            return self._observation("invoked", "session changed during message readback", facts)
        facts["ambiguity"] = problem[1] if problem else None
        # Only the native observation participates. Controller recovery markers
        # may be added to evidence after this read.
        facts["snapshot_digest"] = _digest(facts)
        if comparison and facts["snapshot_digest"] == comparison[1]:
            if now - comparison[0] >= self.settle_ms:
                if problem:
                    facts["block_reason"] = problem[0]
                return {
                    "state": "needs-human" if problem else "settled",
                    "detail": facts["ambiguity"] or "worker turn stopped; Owner routes and summarizes only",
                    "evidence": facts, "stable_since": comparison[0],
                }
            return {"state": "invoked", "detail": "waiting for second separated snapshot",
                    "evidence": facts, "stable_since": comparison[0]}
        return {"state": "invoked", "detail": "first stopped-turn snapshot",
                "evidence": facts, "stable_since": now}
