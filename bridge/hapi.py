"""Journal-first, two-step HAPI dispatch. No HAPI process is started here."""

import hashlib
import json
import math
import os
from pathlib import Path
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from bridge import breaker, journal

class HapiError(Exception):
    def __init__(self, message, unknown=False, retry_after=None, code=None, *,
                 http_status=None, http_method=None, request_path=None):
        super().__init__(message)
        self.unknown = unknown
        self.retry_after = retry_after
        self.code = code
        self.http_status = http_status
        self.http_method = http_method
        self.request_path = request_path


PUBLIC_ERROR_CODES = frozenset({"hapi_http_4xx", "hapi_http_5xx", "hapi_transport",
    "hapi_invalid_json", "hapi_session_not_found", "owner_session_mismatch",
    "spawn_payload_invalid"})


def error_code(error):
    """Only typed, fixed codes cross the broker boundary; never parse free prose."""
    if isinstance(error, HapiError) and error.code in PUBLIC_ERROR_CODES:
        return error.code
    return "operation_failed"


def incompatibility_code(error):
    """Return a safe HAPI validation code that must never trigger capability fallback."""
    match = re.search(r"\[([a-z_]{1,64})(?::[A-Za-z_]{1,64})?\]$", str(error))
    code = match.group(1) if match else None
    if code and ("permission" in code or "schema" in code or
                 "backend" in code or "model" in code or "agent" in code):
        return code
    return None

def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()

def slot_id(task_ref, work_item_id):
    return digest(task_ref + "\0" + work_item_id)

def fingerprint(revision, role, agent, model, permission_mode, directory, prompt):
    parts = (revision, role, agent, model, permission_mode, directory, digest(prompt))
    return digest("\0".join(parts))

def required(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} is required")
    return value


def opus_model(model):
    return isinstance(model, str) and bool(re.search(r'(?<![a-z0-9])opus(?![a-z0-9])', model, re.I))

class Client:
    def __init__(self, base_url=None, access_token=None, timeout=None, cli_api_token=None):
        self.base = required(base_url or os.environ.get("HAPI_PUBLIC_URL"), "HAPI_PUBLIC_URL").rstrip("/")
        parsed = urllib.parse.urlsplit(self.base)
        if (parsed.scheme not in ("http", "https") or not parsed.netloc or
                parsed.username or parsed.password or parsed.query or parsed.fragment):
            raise ValueError("HAPI_PUBLIC_URL must be an HTTP(S) URL without credentials or query")
        self.token = required(access_token or os.environ.get("HAPI_ACCESS_TOKEN") or
                              os.environ.get("CLI_API_TOKEN"), "HAPI access token")
        self.timeout = float(timeout or os.environ.get("HAPI_HTTP_TIMEOUT", "5"))
        self.jwt = None
        self.cli_token = cli_api_token or os.environ.get("CLI_API_TOKEN")

    def _request(self, method, path, body=None, authorized=True, timeout=None):
        url = self.base + path
        data = None if body is None else json.dumps(body).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if authorized == "cli":
            headers["Authorization"] = "Bearer " + required(self.cli_token, "CLI_API_TOKEN")
        elif authorized:
            if self.jwt is None:
                self.authenticate()
            headers["Authorization"] = "Bearer " + self.jwt
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=timeout or self.timeout) as response:
                raw = response.read().decode("utf-8")
                status = response.status
        except urllib.error.HTTPError as exc:
            # Never copy arbitrary HTTP error bodies: they may echo credentials.
            # Only a machine-readable validation code is attached; it carries no input.
            reason = f"HTTP {exc.code} at {path}" + self._validation_code(exc)
            delay = None
            if exc.code == 429:
                try:
                    delay = max(0, int(exc.headers.get("Retry-After", "1")))
                except (TypeError, ValueError, AttributeError):
                    delay = 1
            code = ("hapi_session_not_found" if exc.code in (404, 410) and
                    method == "GET" and re.fullmatch(r"/api/sessions/[^/]+", path) else
                    "hapi_http_5xx" if exc.code >= 500 else "hapi_http_4xx")
            raise HapiError(reason, unknown=exc.code >= 500, retry_after=delay, code=code,
                            http_status=exc.code, http_method=method, request_path=path) from None
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            raise HapiError(f"transport failure at {path}: {type(exc).__name__}",
                            unknown=True, code="hapi_transport") from None
        try:
            return status, json.loads(raw), raw
        except (ValueError, TypeError):
            raise HapiError(f"invalid JSON at {path}", unknown=True, code="hapi_invalid_json") from None

    def _validation_code(self, exc):
        try:
            body = json.loads(exc.read(4096) or b"{}")
        except (ValueError, OSError, AttributeError):
            return ""
        code = body.get("code") if isinstance(body, dict) else None
        if not isinstance(code, str) or not re.fullmatch(r"[a-z_]{1,64}", code):
            return ""
        field = body.get("field") if isinstance(body, dict) else None
        if isinstance(field, str) and re.fullmatch(r"[A-Za-z_]{1,64}", field):
            return f" [{code}:{field}]"
        return f" [{code}]"

    def authenticate(self):
        _, body, _ = self._request("POST", "/api/auth", {"accessToken": self.token}, False)
        # HAPI auth responses use token; accept jwt for compatible test doubles.
        jwt = body.get("token") or body.get("jwt") if isinstance(body, dict) else None
        if not isinstance(jwt, str) or not jwt:
            raise HapiError("auth response missing JWT")
        self.jwt = jwt

    def register(self, body):
        return self._request("POST", "/cli/sessions", body, "cli")[1]

    def post(self, path, body, timeout=None):
        for attempt in range(2):
            try:
                return self._request("POST", path, body, timeout=timeout)[1]
            except HapiError as exc:
                if exc.retry_after is None or attempt or exc.retry_after > 2:
                    raise
                time.sleep(exc.retry_after)

    def post_with_raw(self, path, body, allowed=()):
        """POST exactly the requested capability set; validation errors are final."""
        self.last_body = dict(body)
        for attempt in range(2):
            try:
                _, parsed, raw = self._request("POST", path, self.last_body)
                return parsed, raw
            except HapiError as exc:
                if exc.retry_after is None or attempt or exc.retry_after > 2:
                    raise
                time.sleep(exc.retry_after)

    def get(self, path, timeout=None):
        return self._request("GET", path, timeout=timeout)[1]

    def patch(self, path, body):
        return self._request("PATCH", path, body)[1]

    def put(self, path, body):
        return self._request("PUT", path, body)[1]

    def safe(self, value):
        text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
        for secret in (self.token, self.jwt, self.cli_token):
            if secret:
                text = text.replace(secret, "[REDACTED]")
        return text

def session_path(session_id):
    return "/api/sessions/" + urllib.parse.quote(session_id, safe="")

def register_session(path, tag, role, name, summary_file, directory, client):
    with Path(summary_file).open(encoding="utf-8") as source:
        summary = source.read(1025)
    if len(summary) > 1024:
        raise ValueError("summary file is too long; provide an overview, not a transcript")
    return register_reference(path, tag, role, name, summary, directory, client)

def register_reference(path, tag, role, name, summary, directory, client):
    """Register or update a read-only linked_history entry; never spawns or sends."""
    required(tag, "tag")
    if role not in ("router", "owner", "worker"):
        raise ValueError("invalid SA role")
    summary = summary.strip()
    for label, text in (("name", name), ("summary", summary)):
        required(text, label)
        if len(text.encode("utf-16-le")) // 2 > 255:
            raise ValueError(label + " exceeds HAPI's 255 UTF-16 unit limit")
        if not re.search(r"[\u3400-\u9fff]", text):
            raise ValueError(label + " must contain a Chinese overview")
    metadata = {"flavor": "dsh", "path": directory or os.getcwd(), "name": name,
                "host": "SuperAgent " + role + " · 只读引用（不可对话）",
                "summary": {"text": summary, "updatedAt": int(time.time() * 1000)}}
    # HAPI's namespace/tag identity handles concurrent registrants and lost responses.
    # Never hold the journal write lock while waiting for the Hub.
    with journal.connect(path, write=True) as conn:
        row = conn.execute("SELECT * FROM sa_sessions WHERE hapi_base=? AND tag=?",
                           (client.base, tag)).fetchone()
    if row and row["role"] != role:
        raise ValueError("tag already registered with a different role")
    request = {"tag": tag, "metadata": metadata}
    if row:
        request["id"] = row["hapi_session_id"]
    body = client.register(request)
    session = body.get("session") if isinstance(body, dict) else None
    if not isinstance(session, dict) or not isinstance(session.get("id"), str) or not session["id"]:
        raise HapiError("registration response missing session ID", unknown=True)
    sid = session["id"]
    if session.get("active") is not False or (row and row["hapi_session_id"] != sid):
        raise HapiError("registration is not an inactive linked_history session")
    with journal.transaction(path) as conn:
        # Another registrant may have committed while the request was in flight.
        current = conn.execute("SELECT * FROM sa_sessions WHERE hapi_base=? AND tag=?",
                               (client.base, tag)).fetchone()
        if current and current["role"] != role:
            raise ValueError("tag already registered with a different role")
        if current and current["hapi_session_id"] != sid:
            raise HapiError("registration is not an inactive linked_history session")
        conn.execute("INSERT INTO sa_sessions VALUES (?,?,?,?) ON CONFLICT(hapi_base,tag) "
                     "DO UPDATE SET hapi_session_id=excluded.hapi_session_id",
                     (client.base, tag, sid, role))
    result = {"tag": tag, "hapi_session_id": sid, "state": "linked_history",
              "hapi_url": client.base + "/sessions/" + urllib.parse.quote(sid, safe="")}
    try:
        client.patch(session_path(sid), {"name": name})
        client.patch(session_path(sid) + "/summary", {"text": summary})
        result["summary_status"] = "updated"
    except HapiError as exc:
        result.update(summary_status="not_updated", warning=client.safe(str(exc)))
    # A scratchlist note is visible in the detail drawer; never promote it to the message queue.
    note_path = session_path(sid) + "/scratchlist"
    note = {"text": "只读引用（不可对话）\n" + summary}
    try:
        client.post(note_path, {"entryId": "cocodb-sa-reference", **note})
        client.put(note_path + "/cocodb-sa-reference", note)
        result["asset_note_status"] = "updated"
    except HapiError as exc:
        result.update(asset_note_status="not_updated", asset_note_warning=client.safe(str(exc)))
    return result

def session_name(task_ref, work_item_id, override=None):
    if override is not None:
        return required(override, "session-name")[:255]
    task = re.fullmatch(r"[^/]+/([^/#]+)#(\d+)", task_ref)
    short_task = f"{task[1]}#{task[2]}" if task else task_ref
    item = re.fullmatch(r"issue:(\d+)", work_item_id)
    short_item = f"#{item[1]}" if item else work_item_id
    return f"[{short_task}] {short_item}"[:255]

def name_warning(client, session_id, task_ref, work_item_id, override):
    try:
        client.patch(session_path(session_id),
                     {"name": session_name(task_ref, work_item_id, override)})
    except Exception as exc:
        return "session_name: " + client.safe(str(exc))
    return None

def record_warning(path, operation_id, warning):
    if warning:
        op = journal.operation(path, operation_id)
        previous = op["last_error"]
        journal.update_operation(path, operation_id, expected=op, guarded=True, last_error=
                                 f"{previous}; {warning}" if previous else warning)
    return journal.operation(path, operation_id)

def queued_state(client, op):
    if not isinstance(op['local_id'], str) or not op['local_id'] or not op['hapi_session_id']:
        return 'delivery_unknown'
    path = session_path(op["hapi_session_id"]) + "/messages/queued-state"
    body = client.post(path, {"localIds": [op["local_id"]]})
    if not isinstance(body, dict):
        raise HapiError("invalid queued-state response", unknown=True)
    local_id = op["local_id"]
    invoked = body.get("invokedLocalMessages", [])
    if any(isinstance(item, dict) and item.get("localId") == local_id for item in invoked):
        return "running"
    if local_id in body.get("indeterminateLocalIds", []):
        return "delivery_unknown"
    if local_id in body.get("queuedLocalIds", []) or local_id in body.get("dispatchingLocalIds", []):
        return "delivering"
    return "delivery_unknown"

WORKER_RESULT_MARKER = "COCODB_WORKER_RESULT "


def worker_notice_prompt(prompt):
    return (prompt + "\n\n" + (Path(__file__).resolve().parents[1] /
                             "deploy/worker-notice.md").read_text(encoding="utf-8") + "\n")


def _worker_result_prompt(prompt, operation_id):
    example = json.dumps({"operation_id": operation_id, "outcome": "result_received", "summary": "实际结果摘要",
                          "evidence_refs": []}, ensure_ascii=False, separators=(",", ":"))
    return (prompt.rstrip('\n') + '\n' + "【结果回报】任务结束时，最后一条 agent 回复必须包含且仅包含一行独立结果标记（非引用/代码块），"
            "outcome 取 " + "/".join(journal.RESULT_STATES) + "，summary 填实际非空摘要，"
            "evidence_refs 填证据引用列表；格式为：" + WORKER_RESULT_MARKER + example + '\n')


def result_notice_record(conn, operation_id):
    return conn.execute("SELECT * FROM owner_events WHERE event_id=? AND kind IN ('worker_result_notice_intent','worker_result_notice')",
                        ('worker-result-notice:' + operation_id,)).fetchone()


def _notice_identity(op):
    return {key: op[key] for key in ('operation_id', 'hapi_session_id', 'local_id')}


def result_notice_bound(conn, op, *, allow_intent=False):
    record = result_notice_record(conn, op['operation_id'])
    sid = op['hapi_session_id']
    if (not record or (record['kind'] != 'worker_result_notice' and not allow_intent) or not sid or not op['local_id']
            or record['task_ref'] != op['task_ref']
            or record['owner_epoch'] != (op['caller_owner_epoch'] or op['owner_epoch'] or 0)):
        return False
    try:
        if json.loads(record['payload_json']) != _notice_identity(op):
            return False
    except (ValueError, TypeError):
        return False
    return managed_operation_binding(conn, op)


def managed_operation_binding(conn, op):
    sid = op['hapi_session_id']
    if not sid or conn.execute('SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?',
                               (sid, op['operation_id'])).fetchone():
        return False
    binding = conn.execute('SELECT * FROM bindings WHERE session_id=?',
                           (op['native_session_id'] or sid,)).fetchone()
    return bool(binding and binding['mode'] == 'managed' and not journal.is_stale(conn, binding)
                and all(binding[key] == op[key] for key in ('task_ref', 'work_item_id', 'owner_epoch')))


def _delivery_state(path, op, state, *, result_notice=False, accepted=False, **fields):
    # All deliveries, not only strict result-notice workers, use the same
    # persisted dispatch identity and generation. A native bind may arrive
    # while an ACK is in flight, but a terminal result always wins.
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
        if (journal.same_operation(current, op, native_optional=True) and current['state'] in journal.LIVE_STATES
                and journal.operation_current(conn, current)):
            if current['state'] == op['state']:
                if current['kind'] == 'owner':
                    # A queue receipt proves delivery, never authenticated
                    # Owner readiness. Only owner.bind_native sets running.
                    if current['state'] in ('spawn_unknown', 'delivering', 'delivery_unknown') and state in ('delivering', 'running'):
                        journal._update_operation(conn, op['operation_id'], 'delivering', expected=current, guarded=True, **fields)
                else:
                    journal._update_operation(conn, op['operation_id'], state, expected=current, guarded=True, **fields)
            if result_notice and accepted:
                conn.execute("UPDATE owner_events SET kind='worker_result_notice' WHERE event_id=? "
                    "AND kind='worker_result_notice_intent' AND task_ref=? AND payload_json=?",
                    ('worker-result-notice:' + op['operation_id'], op['task_ref'],
                     json.dumps(_notice_identity(op), ensure_ascii=False)))


def _send(path, client, op, prompt, handoff=False, *, result_notice=False):
    endpoint = session_path(op["hapi_session_id"]) + "/messages"
    if handoff:
        try:
            response = client.post(endpoint, {"text": prompt, "localId": op["local_id"]})
            return "sent" if isinstance(response, dict) and response.get("ok") is True else "unknown"
        except Exception:
            return "unknown"
    journal.check_operation_epoch(path, op["operation_id"])
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
        if (not journal.same_operation(current, op, native_optional=True) or
                current['state'] != op['state'] or current['state'] not in ('spawning', 'delivery_unknown') or
                not journal.operation_current(conn, current)):
            return dict(current)
        if result_notice:
            # Journal the assigned contract before attempting network delivery.
            if not result_notice_record(conn, op['operation_id']):
                journal._operation_audit(conn, 'worker-result-notice:' + op['operation_id'], op['task_ref'],
                    op['caller_owner_epoch'] or op['owner_epoch'], 'worker_result_notice_intent', _notice_identity(op), time.time())
        if not journal._update_operation(conn, op['operation_id'], 'delivering', expected=current, guarded=True):
            return dict(current)
        op = dict(conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone())
    try:
        response = client.post(endpoint, {"text": prompt, "localId": op["local_id"]})
        if not isinstance(response, dict) or response.get("ok") is not True:
            _delivery_state(path, op, "delivery_failed", result_notice=result_notice,
                            last_error=client.safe(response))
            return journal.operation(path, op["operation_id"])
    except HapiError as exc:
        state = "delivery_unknown" if exc.unknown else "delivery_failed"
        _delivery_state(path, op, state, result_notice=result_notice, last_error=str(exc))
        return journal.operation(path, op["operation_id"])
    try:
        state = queued_state(client, op)
        error = None
    except HapiError as exc:
        state, error = "delivery_unknown", str(exc)
    _delivery_state(path, op, state, result_notice=result_notice, accepted=True, last_error=error)
    return journal.operation(path, op["operation_id"])

def spawn_body(directory, agent, model, permission_mode, effort=None):
    body = {"directory": directory, "agent": agent, "model": model,
            "startingMode": "remote"}
    if agent == "claude":
        if permission_mode not in ("default", "acceptEdits", "auto", "bypassPermissions", "plan"):
            raise ValueError("invalid_permission_mode:claude")
        body.update(permissionMode=permission_mode, effort=effort or "high")
    elif agent == "agy":
        if not isinstance(model, str) or not re.fullmatch(r"gemini-[A-Za-z0-9_.-]+", model):
            raise ValueError("agy_model_forbidden")
        permission_mode = "always-proceed" if permission_mode == "yolo" else permission_mode
        if permission_mode not in ("request-review", "acceptEdits", "plan", "always-proceed"):
            raise ValueError("invalid_permission_mode:agy")
        body["permissionMode"] = permission_mode
    elif agent == "codex":
        if permission_mode not in ("default", "read-only", "autoReview", "yolo"):
            raise ValueError("invalid_permission_mode:codex")
        body.update(permissionMode=permission_mode, modelReasoningEffort=effort or "high")
    elif agent != "dsh":
        raise ValueError("unsupported HAPI agent")
    return body


def dispatch(path, task_ref, work_item_id, machine_id, agent, model,
             permission_mode, directory, prompt_file, contract_revision, role,
             client, parent_operation_id=None, session_name_override=None,
             allowed=(), caller=None, effort=None, requested_tier=None,
             resolver_evidence=None, prompt_text=None, *, result_notice=False, review_plan=None):
    breaker.dispatch_guard(path, task_ref, work_item_id)
    result = _dispatch(path, task_ref, work_item_id, machine_id, agent, model,
                       permission_mode, directory, prompt_file, contract_revision, role,
                       client, parent_operation_id, session_name_override, allowed, caller,
                       effort, requested_tier, resolver_evidence, prompt_text, result_notice=result_notice, review_plan=review_plan)
    return breaker.dispatch_result(path, task_ref, work_item_id, result, caller)

def _dispatch(path, task_ref, work_item_id, machine_id, agent, model,
             permission_mode, directory, prompt_file, contract_revision, role,
             client, parent_operation_id=None, session_name_override=None,
             allowed=(), caller=None, effort=None, requested_tier=None,
             resolver_evidence=None, prompt_text=None, *, result_notice=False, review_plan=None):
    from bridge import tool_roles
    if role in tool_roles.REGISTRY:
        tool_roles.validate_dispatch(path, task_ref, work_item_id, role, agent, model,
                                     requested_tier, caller)
    for name, value in (("task", task_ref), ("work-item", work_item_id),
                        ("machine", machine_id), ("agent", agent), ("model", model),
                        ("permissionMode", permission_mode), ("directory", directory),
                        ("contract-revision", contract_revision), ("role", role)):
        required(value, name)
    if not os.path.isabs(directory):
        # The runner resolves relative paths against its own cwd, not the caller's.
        raise ValueError("directory must be an absolute path on the HAPI machine")
    body = spawn_body(directory, agent, model, permission_mode, effort)
    prompt = prompt_text if prompt_text is not None else Path(prompt_file).read_text(encoding="utf-8")
    required(prompt, "prompt")
    if role in tool_roles.REGISTRY:
        prompt = tool_roles.compose_prompt(role, prompt)
        result_notice = False
    original_prompt = prompt
    operation_id = str(uuid.uuid4())
    if result_notice:
        prompt = _worker_result_prompt(prompt, operation_id)
    values = {"operation_id": operation_id, "slot_id": slot_id(task_ref, work_item_id),
              "worktree": directory,
              "task_ref": task_ref, "work_item_id": work_item_id, "machine_id": machine_id,
              "local_id": "cocodb-" + operation_id,
              "request_fingerprint": fingerprint(contract_revision, role, agent, model,
                                                 permission_mode, directory, prompt)}
    values.update(resolved_model=model, requested_tier=requested_tier, effort=effort,
                  resolver_evidence_json=json.dumps(resolver_evidence) if resolver_evidence else None,
                  permission_mode_effective=permission_mode,
                  spawn_request_key=digest(values["request_fingerprint"] + '\0' + prompt) if result_notice else values["request_fingerprint"])
    if role in tool_roles.REGISTRY:
        values["kind"] = "tool"
    elif agent == 'claude' and opus_model(model):
        # The initial input is durable before dispatch, independently of the
        # transient Owner prompt file and the operation-specific result notice.
        values['context_request_json'] = json.dumps(dict(directory=directory,
            agent=agent, prompt=original_prompt, contract_revision=contract_revision,
            role=role, result_notice=result_notice, session_name=session_name_override), ensure_ascii=False)
    op, created = journal.start_operation(path, values, parent_operation_id, caller=caller,
                                          **({'review_plan': review_plan} if review_plan is not None else {}))
    if not created:
        return op
    return launch_operation(path, op, body, prompt, client, session_name_override,
                            result_notice=result_notice)


def launch_operation(path, op, body, prompt, client, session_name_override=None, *, result_notice=False,
                     retiring_session_id=None):
    """Launch a journal-reserved worker attempt using the normal dispatch protocol."""
    operation_id, machine_id = op['operation_id'], op['machine_id']
    task_ref, work_item_id = op['task_ref'], op['work_item_id']
    if getattr(client, "jwt", "") is None:
        # Authenticate after attaching live operations, but before any spawn request.
        try:
            client.authenticate()
        except HapiError as exc:
            journal.update_operation(path, operation_id, "spawn_failed",
                                     last_error="auth failed before spawn: " + str(exc))
            return journal.operation(path, operation_id)
    # Authentication can outlast an owner handover. Context successors have
    # an additional pre-POST hold and child lifecycle check. Both paths use
    # the same guarded spawning transition and publication protocol.
    if retiring_session_id is not None:
        from bridge import context_handoff
        with journal.connect(path) as conn:
            current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
            if (not journal.same_operation(current, op) or current['state'] != 'intent'
                    or context_handoff._spawn_blocked(conn, current)):
                return dict(current)
    else:
        try:
            journal.check_operation_epoch(path, operation_id)
        except ValueError as exc:
            journal.update_operation(path, operation_id, "spawn_failed", last_error=str(exc))
            raise
        if not journal.update_operation(path, operation_id, 'spawning', expected=op, guarded=True):
            return journal.operation(path, operation_id)
    endpoint = "/api/machines/" + urllib.parse.quote(machine_id, safe="") + "/spawn"
    if retiring_session_id is not None and not context_handoff._confirm_spawn(path, operation_id):
        return journal.operation(path, operation_id)
    op = journal.operation(path, operation_id)
    if op['state'] != 'spawning':
        return op
    try:
        result, raw = client.post_with_raw(endpoint, body)
    except HapiError as exc:
        state = "spawn_unknown" if exc.unknown else "incompatible" if incompatibility_code(exc) else "spawn_failed"
        journal.update_operation(path, operation_id, state, expected=op, guarded=True, last_error=str(exc))
        return journal.operation(path, operation_id)
    if not isinstance(result, dict) or result.get("type") != "success" or not result.get("sessionId"):
        journal.update_operation(path, operation_id, "spawn_failed", expected=op, guarded=True,
                                 last_error=client.safe(raw))
        return journal.operation(path, operation_id)
    session_id = result["sessionId"]
    if retiring_session_id is not None:
        with journal.connect(path) as conn:
            duplicate = conn.execute('SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?',
                                     (session_id, operation_id)).fetchone()
        if session_id == retiring_session_id or duplicate:
            journal.update_operation(path, operation_id, 'spawn_unknown', expected=op, guarded=True,
                                     last_error='context_session_conflict')
            return journal.operation(path, operation_id)
    url = client.base + "/sessions/" + urllib.parse.quote(session_id, safe="")
    # Recheck after spawn using the immutable intent epoch, never a new owner's epoch;
    # refuse to overwrite a conflicting pre-webhook session binding.
    try:
        with journal.transaction(path) as conn:
            current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
            # Codex's early claim may have supplied the very same HAPI ID.
            expected = dict(op, hapi_session_id=current['hapi_session_id'], native_session_id=current['native_session_id'])
            if (not journal.same_operation(current, expected) or current['state'] != 'spawning'):
                return dict(current)
            if current['hapi_session_id'] not in (None, session_id):
                raise ValueError('session_conflict')
            journal._update_operation(conn, operation_id, expected=current, hapi_session_id=session_id, hapi_url=url)
        journal.check_operation_epoch(path, operation_id)
        with journal.transaction(path) as conn:
            current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
            if current['state'] != 'spawning' or not journal.operation_current(conn, current):
                return dict(current)
            if conn.execute('SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?',
                            (session_id, operation_id)).fetchone():
                raise ValueError('session_conflict')
            binding = conn.execute('SELECT * FROM bindings WHERE session_id=?', (session_id,)).fetchone()
            if binding and (binding['task_ref'], binding['work_item_id'], binding['owner_epoch'], binding['mode']) != (
                    task_ref, work_item_id, op['owner_epoch'], 'managed'):
                raise ValueError('session_conflict')
            journal._bind(conn, path, session_id, task_ref, work_item_id, 'managed', op['owner_epoch'])
    except ValueError as exc:
        journal.update_operation(path, operation_id, "spawn_failed",
                                 last_error=str(exc) + "; spawned session was not sent a prompt")
        raise
    warning = name_warning(client, session_id, task_ref, work_item_id, session_name_override)
    _send(path, client, journal.operation(path, operation_id), prompt, result_notice=result_notice)
    return record_warning(path, operation_id, warning)

def adopt(path, hapi_session_id, task_ref, work_item_id, machine_id, client,
          session_name_override=None):
    for name, value in (("hapi-session", hapi_session_id), ("task", task_ref),
                        ("work-item", work_item_id)):
        required(value, name)
    body = client.get(session_path(hapi_session_id))
    session = body.get("session", body) if isinstance(body, dict) else None
    if not isinstance(session, dict) or session.get("id") != hapi_session_id:
        raise ValueError("HAPI session does not exist")
    operation_id = str(uuid.uuid4())
    values = {"operation_id": operation_id, "slot_id": slot_id(task_ref, work_item_id),
              "task_ref": task_ref, "work_item_id": work_item_id,
              "machine_id": machine_id or "unknown", "local_id": None,
              "request_fingerprint": digest("adopt\0" + hapi_session_id)}
    op, _ = journal.start_operation(path, values, adopt=True)
    journal.update_operation(path, operation_id, "running", expected=op, guarded=True, hapi_session_id=hapi_session_id,
        hapi_url=client.base + "/sessions/" + urllib.parse.quote(hapi_session_id, safe=""),
        last_error="adopted=1; source=direct")
    name_error = name_warning(client, hapi_session_id, task_ref, work_item_id,
                              session_name_override)
    try:
        sync_native(path, operation_id, client)
    except (HapiError, ValueError) as exc:
        warning = "linked_history: native ID not bound; " + client.safe(str(exc))
        journal.update_operation(path, operation_id, last_error="adopted=1; " + warning)
        return {**record_warning(path, operation_id, name_error), "warning": warning}
    return record_warning(path, operation_id, name_error)

def machines(client):
    """Read-only list of HAPI machines, so callers can pick --machine."""
    body = client.get("/api/machines")
    items = body if isinstance(body, list) else (body.get("machines", []) if isinstance(body, dict) else [])
    result = []
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("id"), str):
            continue
        meta = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        result.append({"id": item["id"], "active": item.get("active"),
                       "host": meta.get("host"), "displayName": meta.get("displayName")})
    return result

# Non-success states that need an explicit operator step; the CLI exits non-zero.
ALERTS = {
    "unknown": "执行者会话已结束但缺少可信结果：保留身份、证据与 lease，请核查正式回执",
    "incompatible": "HAPI 能力或模型配置不兼容（终态）：查看 last_error 并修正配置；禁止删除权限字段重试",
    "spawn_failed": "spawn 失败且未记录会话 ID（终态）：查看 last_error，修正连接或 "
                    "machine/agent/model/目录后用 retry 重新派发",
    "spawn_unknown": "spawn 结果未知（HAPI 未返回会话 ID，reconcile 无法推进）：先在 HAPI 中确认是否已出现该会话；"
                     "已出现则 cancel 后 adopt --hapi-session，未出现则 cancel 后 retry",
    "delivery_failed": "任务投递被 HAPI 拒绝（终态）：用 retry 重新派发",
    "delivery_unknown": "投递结果未知：先 reconcile，仍未知再 redeliver（同一 localId，不会重复 spawn）",
}

DEFAULT_DELIVERING_TIMEOUT_SECONDS = 1800
DEFAULT_ZOMBIE_IDLE_SECONDS = 86400
REVIEW_IDLE_TIMEOUT_SECONDS = 1800
DEFAULT_RECONCILE_SAMPLE_SECONDS = 60
DEFAULT_STALE_READY_SECONDS = 86400
RECONCILE_REASONS = ('zombie_active', 'no_session', 'stale_ready', 'cross_table_divergence')


def delivering_timeout_seconds(timeout_seconds=None):
    return _positive_seconds(timeout_seconds, 'COCODB_DELIVERING_TIMEOUT_SECONDS',
                             DEFAULT_DELIVERING_TIMEOUT_SECONDS, 'delivering timeout')


def _positive_seconds(value, env, default, name):
    value = value if value is not None else os.environ.get(env, default)
    try:
        timeout = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{name} must be a positive finite number") from None
    if isinstance(value, bool) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return timeout


def _delivery_held(conn, op):
    return journal.operation_held(conn, op)


def _reconcile_alert(receipt, category, detail, status):
    bucket = receipt['alerts'][category]
    ident = detail.get('operation_id')
    record = dict(detail, status=status)
    if record not in bucket['records']:
        bucket['records'].append(record)
    if ident is not None and ident not in bucket['operation_ids']:
        bucket['operation_ids'].append(ident)
    if detail['task_ref'] not in bucket['task_refs']:
        bucket['task_refs'].append(detail['task_ref'])
    bucket['count'] = len({(r.get('operation_id'), r['task_ref']) for r in bucket['records']})
    bucket['oldest_age_seconds'] = max(bucket['oldest_age_seconds'], detail.get('age_seconds', 0))


def _session_progress(session, sid):
    """Only explicit HAPI state and activity evidence can qualify a sample."""
    if not isinstance(session, dict) or session.get('id', sid) != sid:
        raise HapiError('invalid session identity', code='owner_session_mismatch')
    fields = ('active', 'thinking', 'backgroundTaskCount', 'updatedAt', 'lastUserMessageAt',
              'lastAssistantMessageAt', 'lastMessageAt', 'lastActivityAt')
    metadata = session.get('metadata')
    return {**{field: session.get(field) for field in fields},
            'process': [metadata.get('hostPid'), metadata.get('hostStartMarker')]
                       if isinstance(metadata, dict) else None}


def _activity_times(values):
    from bridge.quota import timestamp
    for value in values:
        if value is not None:
            if type(value) not in (str, int, float):
                raise ValueError('invalid activity timestamp')
            yield timestamp(value)


def _reconcile_evidence(client, op, now, timeout, idle):
    """Take one read-only observation; never infer death from a transport error."""
    sid = op['hapi_session_id']
    endpoint = session_path(sid)

    def read_session():
        body = client.get(endpoint)
        session = body.get('session', body) if isinstance(body, dict) else None
        return session, _session_progress(session, sid)

    try:
        session, progress = read_session()
    except HapiError as exc:
        if exc.code == 'hapi_session_not_found':
            return ('no_session', 'absent', 'absent', {})
        raise
    active, thinking, bg = (progress[key] for key in ('active', 'thinking', 'backgroundTaskCount'))
    if active is True:
        if thinking is not False or type(bg) is not int or bg != 0 or progress['updatedAt'] is None:
            return None
        category, confirmation, threshold = 'zombie_active', 'active_idle', idle
    elif active is False:
        if thinking is True or (bg is not None and (type(bg) is not int or bg != 0)):
            return None
        category, confirmation, threshold = 'no_session', 'inactive', timeout
    else:
        return None
    timestamps = ('updatedAt', 'lastUserMessageAt', 'lastAssistantMessageAt', 'lastMessageAt', 'lastActivityAt')
    last_progress = max((op['updated_at'], *_activity_times(progress[key] for key in timestamps)))
    if now - last_progress < threshold:
        return None
    body = client.get(endpoint + '/messages')
    messages = body.get('messages') if isinstance(body, dict) else None
    if not isinstance(messages, list) or any(not isinstance(item, dict) for item in messages):
        raise HapiError('invalid messages', code='hapi_invalid_json')
    last_progress = max((last_progress, *_activity_times(
        item.get('createdAt', item.get('timestamp')) for item in messages)))
    if now - last_progress < threshold:
        return None
    # A session that resumed while we fetched messages is not an idle sample.
    try:
        final_session, final_progress = read_session()
    except HapiError as exc:
        if exc.code == 'hapi_session_not_found':
            return ('no_session', 'absent', 'absent', {})
        raise
    if final_progress != progress:
        return None
    signature = digest(json.dumps([progress, messages], sort_keys=True, ensure_ascii=False))
    result = (_inspect_message_result(op['operation_id'], final_session, messages, client)
              if op['kind'] == 'worker' else {})
    return category, confirmation, signature, result


def _confirmed_observation(conn, row, evidence, now, interval, *, previous_row=None):
    """Bounded durable observation in the v21 event ledger, across CLI invocations."""
    event_id = 'reconcile-observation:' + row['operation_id']
    previous = conn.execute('SELECT payload_json FROM owner_events WHERE event_id=?', (event_id,)).fetchone()
    sample = json.loads(previous[0]) if previous else None
    if evidence is None and not previous:
        return False
    fingerprint = None
    if evidence is not None:
        holds = [tuple(r) for r in conn.execute('SELECT work_item_id,control_seq FROM holds '
            'WHERE task_ref=? AND work_item_id IN (?,?) ORDER BY work_item_id',
            (row['task_ref'], 'owner', row['work_item_id']))]
        fingerprint = digest(json.dumps([dict(row), holds, evidence[:3]], sort_keys=True, ensure_ascii=False))
        fingerprints = {fingerprint}
        if previous_row is not None:
            # A diagnostic-only write must not invalidate an already durable sample.
            fingerprints.add(digest(json.dumps([dict(previous_row), holds, evidence[:3]], sort_keys=True, ensure_ascii=False)))
        if sample and sample.get('fingerprint') in fingerprints and now >= sample['sampled_at']:
            if sample['fingerprint'] != fingerprint:
                conn.execute('UPDATE owner_events SET payload_json=? WHERE event_id=?',
                             (json.dumps(dict(sample, fingerprint=fingerprint)), event_id))
            return now - sample['sampled_at'] >= interval
    if sample and sample.get('fingerprint') is None and fingerprint is None:
        return False
    current = {'operation_id': row['operation_id'], 'fingerprint': fingerprint, 'sampled_at': now}
    if previous:
        conn.execute('UPDATE owner_events SET payload_json=? WHERE event_id=?',
                     (json.dumps(current), event_id))
    else:
        journal._operation_audit(conn, event_id, row['task_ref'], row['caller_owner_epoch'] or row['owner_epoch'],
                                 'reconcile_observation', current, now)
    return False


def _outbox_diverged(conn, op, outbox):
    if journal.review_timed_out(conn, op):
        return (not outbox or outbox['state'] != 'stale_evidence' or
                outbox['task_ref'] == op['task_ref'] and not journal._worker_result_payload(op, outbox))
    if not outbox:
        if journal.review_result_ref(op) and op['caller_owner_epoch'] is None:
            return False
        return journal._has_worker_result(op)
    if outbox['state'] == 'stale_evidence':
        # Historical evidence is never automatically retargeted. Its result
        # payload can nevertheless be repaired when the authoritative text exists.
        return (journal._has_worker_result(op, outbox) and outbox['task_ref'] == op['task_ref']
                and not journal._worker_result_payload(op, outbox))
    return (not journal._has_worker_result(op, outbox) or not journal._worker_target_current(conn, op, outbox)
            or not journal._worker_result_payload(op, outbox)
            or outbox['state'] not in ('pending', 'queued', 'unknown', 'failed', 'invoked'))


def _operation_links_diverged(conn, op):
    return op['state'] in journal.TERMINAL_STATES and (any(op[key] is not None for key in (
        'worker_credential_hash', 'worker_credential_issued_at', 'worker_process_marker')) or conn.execute(
        'SELECT 1 FROM owner_admission_intents WHERE operation_id=? AND task_ref=? AND lease_until IS NOT NULL',
        (op['operation_id'], op['task_ref'])).fetchone() is not None)


def _link_audit(conn, receipt, detail, changes, now, *, unresolved=False):
    if not changes and not unresolved:
        return
    record = dict(detail, repairs=changes)
    if changes:
        journal._operation_audit(conn, 'reconcile-link:' + uuid.uuid4().hex, detail['task_ref'],
                                 detail.get('owner_epoch'), 'cross_table_divergence', record, now)
        receipt['repairs'].append(record)
    _reconcile_alert(receipt, 'cross_table_divergence', record, 'unresolved' if unresolved else 'repaired')


def _reconcile_operation_links(path, client, now, receipt):
    """Repair proven DB disagreements, recovering missing result text only by hash."""
    with journal.connect(path) as conn:
        candidates = []
        states = ','.join('?' for _ in journal.TERMINAL_STATES)
        for row in conn.execute(f'''SELECT * FROM operations o WHERE o.state IN ({states})
            OR EXISTS (SELECT 1 FROM worker_outbox w WHERE w.operation_id=o.operation_id) ORDER BY operation_id''',
            journal.TERMINAL_STATES):
            outbox = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (row['operation_id'],)).fetchone()
            if _outbox_diverged(conn, row, outbox) or _operation_links_diverged(conn, row):
                detail = dict(operation_id=row['operation_id'], task_ref=row['task_ref'],
                              age_seconds=max(0, now-row['updated_at']))
                if outbox:
                    detail['previous_outbox_state'] = outbox['state']
                if _delivery_held(conn, row) or (outbox and journal.root_held(conn, outbox['task_ref'])):
                    _reconcile_alert(receipt, 'cross_table_divergence', detail, 'held')
                    continue
                summary = journal._worker_summary(conn, row, outbox) if journal._has_worker_result(row, outbox) else None
                candidates.append((dict(row), dict(outbox) if outbox else None, summary, detail))
    for op, outbox, summary, detail in candidates:
        if (journal._has_worker_result(op, outbox) and op['result_summary_sha'] and summary is None
                and op['hapi_session_id']):
            try:
                evidence = inspect(path, op['operation_id'], client)
                if (evidence.get('completed') is True and isinstance(evidence.get('assistant_text'), str)
                        and digest(evidence['assistant_text']) == op['result_summary_sha']):
                    summary = evidence['assistant_text']
            except (HapiError, OSError, ValueError, TypeError, KeyError, AttributeError):
                pass  # Never synthesize a lost result from a hash or partial response.
        with journal.transaction(path) as conn:
            current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
            delivery = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (op['operation_id'],)).fetchone()
            if (not current or dict(current) != op or (dict(delivery) if delivery else None) != outbox):
                continue
            if _delivery_held(conn, current) or (delivery and journal.root_held(conn, delivery['task_ref'])):
                _reconcile_alert(receipt, 'cross_table_divergence', detail, 'held')
                continue
            changes = journal._retire_operation_links(conn, current, now)
            unresolved = False
            if _outbox_diverged(conn, current, delivery):
                if journal._has_worker_result(current, delivery) and journal._queue_worker_result(
                        conn, current, summary, json.loads(current['evidence_refs'] or '[]')):
                    changes.append('worker_outbox_repaired')
                else:
                    unresolved = journal._has_worker_result(current, delivery)
                    if delivery and delivery['state'] != 'stale_evidence':
                        conn.execute("UPDATE worker_outbox SET state='stale_evidence' WHERE operation_id=?",
                                     (op['operation_id'],))
                        if 'outbox_without_result' not in changes:
                            changes.append('outbox_quarantined')
            _link_audit(conn, receipt, detail, changes, now, unresolved=unresolved)


def _reconcile_orphan_links(path, now, timeout, receipt):
    """Fence orphaned DB reservations; never claim that a worktree was removed."""
    with journal.connect(path) as conn:
        outboxes = [dict(r) for r in conn.execute('''SELECT w.* FROM worker_outbox w
            WHERE w.state!='stale_evidence' AND NOT EXISTS (SELECT 1 FROM operations o WHERE o.operation_id=w.operation_id)''')]
        admissions = [dict(r) for r in conn.execute('''SELECT i.* FROM owner_admission_intents i
            WHERE i.lease_until<=? AND NOT EXISTS (SELECT 1 FROM operations o WHERE o.operation_id=i.operation_id
                AND o.task_ref=i.task_ref AND o.work_item_id=i.slot_role AND o.state IN
                ('intent','spawning','spawn_unknown','delivering','delivery_unknown','running'))''', (now,))]
        leases = [dict(r) for r in conn.execute('''SELECT l.* FROM worktree_leases l
            WHERE l.operation_id IS NOT NULL AND l.status IN ('active','intent','releasing') AND l.updated_at<=?
            AND NOT EXISTS (SELECT 1 FROM operations o WHERE o.operation_id=l.operation_id
                AND o.task_ref=l.task_ref AND o.work_item_id=l.work_item_id AND o.lease_id=l.lease_id
                AND (l.status='active' OR o.state IN ('intent','spawning','spawn_unknown','delivering','delivery_unknown','running')))''', (now-timeout,))]
    for table, rows, keys, changes, sql in (
        ('worker_outbox', outboxes, ('operation_id',), ['orphan_outbox'], "SET state='stale_evidence'"),
        ('owner_admission_intents', admissions, ('task_ref','slot_role','ticket_id','assignment_id','input_id'),
         ['orphan_admission_lease'], "SET lease_until=NULL,claim_version=claim_version+1,state=CASE WHEN state='reserved' THEN 'held' ELSE state END,reason=CASE WHEN state='reserved' THEN 'explicit_replace_required' ELSE reason END"),
        ('worktree_leases', leases, ('lease_id',), ['orphan_worktree_lease'], "SET status='unknown'"),
    ):
        where = ' AND '.join(key + '=?' for key in keys)
        for row in rows:
            detail = dict(operation_id=row['operation_id'], task_ref=row['task_ref'], table=table)
            with journal.connect(path) as conn:
                if journal.root_held(conn, row['task_ref']):
                    _reconcile_alert(receipt, 'cross_table_divergence', detail, 'held')
                    continue
            with journal.transaction(path) as conn:
                params = tuple(row[key] for key in keys)
                current = conn.execute(f'SELECT * FROM {table} WHERE {where}', params).fetchone()
                if not current or dict(current) != row or journal.root_held(conn, row['task_ref']):
                    continue
                op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (row['operation_id'],)).fetchone()
                if op and (_delivery_held(conn, op) or (table == 'worker_outbox') or
                           (table == 'owner_admission_intents' and op['state'] in journal.LIVE_STATES
                            and op['task_ref'] == row['task_ref'] and op['work_item_id'] == row['slot_role']) or
                           (table == 'worktree_leases' and op['task_ref'] == row['task_ref']
                            and op['work_item_id'] == row['work_item_id'] and op['lease_id'] == row['lease_id']
                            and (row['status'] == 'active' or op['state'] in journal.LIVE_STATES))):
                    continue  # A concurrent repair or new binding wins.
                if table != 'worker_outbox':
                    conn.execute(f'UPDATE {table} {sql},updated_at=? WHERE {where}', (now, *params))
                else:
                    conn.execute(f'UPDATE {table} {sql} WHERE {where}', params)
                _link_audit(conn, receipt, detail, changes, now)


def _owner_work_pending(conn, task_ref, role):
    return bool(conn.execute("SELECT 1 FROM owner_assignments WHERE task_ref=? AND slot_role=? AND state!='ended'",
                             (task_ref, role)).fetchone() or conn.execute(
        "SELECT 1 FROM owner_inputs WHERE task_ref=? AND slot_role=? AND (state IN ('accepted','held','queued','unknown') OR (state='invoked' AND finished_at IS NULL))",
        (task_ref, role)).fetchone())


def _reconcile_stale_ready(path, now, stale, receipt):
    for role in ('owner', 'secondary_owner'):
        table = journal.slot_table(role)
        with journal.connect(path) as conn:
            slots = [dict(row) for row in conn.execute(
                f"SELECT * FROM {table} WHERE status='ready' AND updated_at<=? ORDER BY task_ref", (now-stale,))]
        for slot in slots:
            task_ref = slot['task_ref']
            detail = dict(task_ref=task_ref, work_item_id=role, operation_id=slot['current_operation_id'],
                          owner_epoch=slot['owner_epoch'], age_seconds=now-slot['updated_at'])
            def actionable(conn):
                states = ','.join('?' for _ in journal.LIVE_STATES)
                return not (_owner_work_pending(conn, task_ref, role) or conn.execute(
                    f'''SELECT 1 FROM operations WHERE state IN ({states}) AND
                    (operation_id=? OR (task_ref=? AND work_item_id=?))''',
                    (*journal.LIVE_STATES, slot['current_operation_id'], task_ref, role)).fetchone())
            with journal.connect(path) as conn:
                if not actionable(conn):
                    continue
                if journal.operation_held(conn, detail):
                    _reconcile_alert(receipt, 'stale_ready', detail, 'held')
                    continue
            with journal.transaction(path) as conn:
                current = conn.execute(f'SELECT * FROM {table} WHERE task_ref=?', (task_ref,)).fetchone()
                if not current or dict(current) != slot or not actionable(conn):
                    continue
                if journal.operation_held(conn, detail):
                    _reconcile_alert(receipt, 'stale_ready', detail, 'held')
                    continue
                if journal._retire_owner_slot(conn, current, role, 'stopped', 'stale_ready', now):
                    record = dict(detail, state='stopped', category='stale_ready')
                    journal._operation_audit(conn, 'stale-ready:' + uuid.uuid4().hex, task_ref,
                                             slot['owner_epoch'], 'stale_ready', record, now)
                    receipt['repairs'].append(record)
                    _reconcile_alert(receipt, 'stale_ready', record, 'repaired')


def reconcile_delivering(path, client, *, timeout_seconds=None, zombie_idle_seconds=None,
                         sample_interval_seconds=None, stale_ready_seconds=None, now=None):
    """Converge expired operations only with two stable, affirmative observations.

    Network I/O stays outside the write transaction. Holds, state, timestamp and
    session identity are checked again under the write lock before any mutation.
    """
    timeout = delivering_timeout_seconds(timeout_seconds)
    idle = _positive_seconds(zombie_idle_seconds, 'COCODB_ZOMBIE_IDLE_SECONDS',
                             DEFAULT_ZOMBIE_IDLE_SECONDS, 'zombie idle timeout')
    interval = _positive_seconds(sample_interval_seconds, 'COCODB_RECONCILE_SAMPLE_SECONDS',
                                 DEFAULT_RECONCILE_SAMPLE_SECONDS, 'reconcile sample interval')
    stale = _positive_seconds(stale_ready_seconds, 'COCODB_STALE_READY_SECONDS',
                              DEFAULT_STALE_READY_SECONDS, 'stale ready timeout')
    clock_now = time.time() if now is None else now
    receipt = {"timeout_seconds": timeout, "converged": [], "skipped_held": [],
               "skipped_active": [], "skipped_error": [], "skipped_changed": [],
               "zombie_idle_seconds": idle, "sample_interval_seconds": interval,
               "stale_ready_seconds": stale, "pending_confirmation": [], "repairs": [],
               "alerts": {reason: dict(count=0, operation_ids=[], task_refs=[], records=[], oldest_age_seconds=0)
                          for reason in RECONCILE_REASONS}}
    _reconcile_stale_ready(path, clock_now, stale, receipt)
    _reconcile_operation_links(path, client, clock_now, receipt)
    _reconcile_orphan_links(path, clock_now, timeout, receipt)
    with journal.connect(path) as conn:
        candidates = [dict(row) for row in conn.execute(
            "SELECT * FROM operations WHERE state IN ('delivering','running') AND updated_at<=? ORDER BY operation_id",
            (clock_now - timeout,))]
    for op in candidates:
        detail = {key: op[key] for key in ("operation_id", "task_ref", "work_item_id", "slot_id")}
        detail["age_seconds"] = clock_now - op["updated_at"]
        with journal.connect(path) as conn:
            held = _delivery_held(conn, op)
            strict_result = result_notice_record(conn, op['operation_id'])
            formal_collection = strict_result or journal.is_review_operation(conn, op) or op['kind'] == 'tool'
            current_identity = journal.operation_current(conn, op, allow_stale_caller=True)
        if held:
            receipt["skipped_held"].append(dict(detail, stage="initial"))
            continue
        if not current_identity:
            receipt['skipped_changed'].append(detail)
            _reconcile_alert(receipt, 'cross_table_divergence', dict(detail, reason='operation_identity_unresolved'), 'unresolved')
            continue
        if not op["hapi_session_id"]:
            receipt["skipped_error"].append(dict(detail, error_code="no_session"))
            _reconcile_alert(receipt, 'no_session', detail, 'unresolved')
            continue
        if formal_collection:
            continue  # Typed result contracts are not terminalized by timeout inference.
        evidence = None
        try:
            evidence = _reconcile_evidence(client, op, clock_now, timeout, idle)
            if evidence is None:
                receipt['skipped_active'].append(detail)
        except HapiError as exc:
            receipt['skipped_error'].append(dict(detail, error_code=error_code(exc)))
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            receipt["skipped_error"].append(dict(detail, error_code=type(exc).__name__))
        sampled_at = time.time() if now is None else now
        with journal.transaction(path) as conn:
            current = conn.execute("SELECT * FROM operations WHERE operation_id=?",
                                   (op["operation_id"],)).fetchone()
            if current and _delivery_held(conn, current):
                current_detail = {key: current[key] for key in
                                  ("operation_id", "task_ref", "work_item_id", "slot_id")}
                current_detail["age_seconds"] = sampled_at - current["updated_at"]
                receipt["skipped_held"].append(dict(current_detail, stage="final"))
                continue
            if not current or dict(current) != op:
                receipt['skipped_changed'].append(detail)
                continue
            if (result_notice_record(conn, op['operation_id']) or journal.is_review_operation(conn, current)
                    or current['kind'] == 'tool' or not journal.operation_current(conn, current, allow_stale_caller=True)):
                continue
            if (evidence and evidence[1] != 'absent' and current['kind'] == 'owner'
                    and current['state'] == 'running' and _owner_work_pending(conn, current['task_ref'], current['work_item_id'])):
                # A long-lived Owner may be waiting on an authorized assignment.
                evidence = None
                receipt['skipped_active'].append(detail)
            if (current['kind'] == 'worker' and evidence and evidence[0] == 'zombie_active'
                    and evidence[1] != 'absent'):
                result = evidence[3]
                if result.get('assistant_text') and result.get('completed') is False:
                    # Record the first observation without changing the confirmation path.
                    event_id = 'worker-result-observed:' + op['operation_id']
                    if not conn.execute('SELECT 1 FROM owner_events WHERE event_id=?', (event_id,)).fetchone():
                        journal._operation_audit(conn, event_id, op['task_ref'],
                            current['caller_owner_epoch'] or current['owner_epoch'], 'worker_result_observed',
                            {'operation_id': op['operation_id'], 'assistant_text_sha256': digest(result['assistant_text']),
                             'completed': False, 'frame': result.get('frame', 'message'), 'observed_at': sampled_at},
                            sampled_at)
            previous_row = None
            if evidence:
                category, confirmation, _, result = evidence
                reason = (op['state'] + ' timeout: HAPI confirmed ' + confirmation if category == 'no_session'
                          else 'zombie_active: HAPI idle across confirmed samples')
                if not current['last_error']:
                    diagnostic = reason if category == 'no_session' else 'zombie_active: HAPI idle observation'
                    conn.execute('UPDATE operations SET last_error=? WHERE operation_id=?', (diagnostic, op['operation_id']))
                    previous_row, current = current, dict(current, last_error=diagnostic)
            if not _confirmed_observation(conn, current, evidence, sampled_at, interval, previous_row=previous_row):
                if evidence:
                    receipt['pending_confirmation'].append(dict(detail, category=evidence[0], confirmation=evidence[1]))
                continue
            if (confirmation != 'absent' and result.get("completed") is True and
                    result.get("assistant_text") and current["kind"] == "worker"):
                finished = journal._finish_operation(conn, op["operation_id"], "result_received",
                    result["assistant_text"], json.loads(current["evidence_refs"] or "[]"), now=sampled_at)
                conn.execute('UPDATE operations SET last_error=? WHERE operation_id=?',
                             (current['last_error'], op['operation_id']))
                state = finished["state"]
            else:
                state = journal._mark_unknown(conn, op['operation_id'], reason=reason, now=sampled_at)['state']
            audit = dict(detail, operation_type="delivering_timeout", state=state,
                         confirmation=confirmation, reconciled_at=sampled_at, reason=reason, category=category)
            journal._operation_audit(conn, "delivering-timeout:" + op["operation_id"], op["task_ref"],
                current["caller_owner_epoch"] or current["owner_epoch"], "delivering_timeout", audit, sampled_at)
            receipt["converged"].append(audit)
            _reconcile_alert(receipt, category, audit, 'converged')
    return receipt


def alert(op):
    message = ALERTS.get(op.get("state"))
    if op.get("state") == "spawn_failed":
        if op.get("hapi_session_id"):
            message = (f"已创建会话 {op['hapi_session_id']}，后续阶段失败（如 epoch 绑定被拒绝）："
                       "先在 HAPI 中核实并处置该会话，查看 last_error；不要直接重新派发")
        elif (op.get("last_error") or "").startswith("auth failed before spawn:"):
            message = "认证在 spawn 前失败，确定未 spawn：查看 last_error，修正认证后用 retry 重新派发"
    return f"派发告警 [{op['state']}] operation={op['operation_id']}：{message}" if message else None

def operations(path, task_ref=None, live=False):
    query, params = "SELECT * FROM operations", []
    clauses = []
    if task_ref:
        clauses.append("task_ref=?")
        params.append(task_ref)
    if live:
        clauses.append("state IN (%s)" % ",".join("?" * len(journal.LIVE_STATES)))
        params.extend(journal.LIVE_STATES)
    if clauses:
        query += " WHERE " + " AND ".join(clauses)
    with journal.connect(path) as conn:
        rows = []
        for row in conn.execute(query + ' ORDER BY created_at', params):
            value = dict(row, alert=alert(dict(row)))
            events = [dict(event) for event in conn.execute("SELECT event_id,payload_json FROM owner_events "
                "WHERE task_ref=? AND kind='owner_liveness_alert' AND json_extract(payload_json,'$.worker.operation_id')=? ORDER BY seq",
                (row['task_ref'], row['operation_id']))]
            if events:
                value['liveness'] = [dict(event_id=event['event_id'], **json.loads(event['payload_json'])) for event in events]
            rows.append(value)
        return rows

def reconcile(path, operation_id, client):
    op = journal.operation(path, operation_id)
    with journal.connect(path) as conn:
        if op['state'] not in journal.LIVE_STATES or not journal.operation_current(conn, op):
            return op
        result_notice = bool(result_notice_record(conn, operation_id))
    if op["state"] == "spawn_unknown" and op["hapi_session_id"]:
        try:
            sessions = client.get("/api/sessions")
            candidates = sessions if isinstance(sessions, list) else sessions.get("sessions", [])
            if any(isinstance(item, dict) and item.get("id") == op["hapi_session_id"]
                   for item in candidates):
                _delivery_state(path, op, 'delivering')
        except HapiError:
            pass
    elif op["state"] in ("delivery_unknown", "delivering"):
        try:
            state = queued_state(client, op)
            _delivery_state(path, op, state, result_notice=result_notice, accepted=state in ('delivering', 'running'))
        except HapiError:
            pass
    return journal.operation(path, operation_id)

def redeliver(path, operation_id, prompt_file, client):
    op = journal.operation(path, operation_id)
    if op["state"] != "delivery_unknown" or not op["hapi_session_id"]:
        raise ValueError("redeliver requires delivery_unknown with a session ID")
    prompt = Path(prompt_file).read_text(encoding="utf-8")
    required(prompt, "prompt")
    with journal.connect(path) as conn:
        result_notice = bool(result_notice_record(conn, operation_id))
    # S1 reuses the exact authorized prompt; caller-supplied notice text is not authority.
    if result_notice and digest(op['request_fingerprint'] + '\0' + prompt) != op['spawn_request_key']:
        sent = _worker_result_prompt(prompt, operation_id)
        prompt = (sent if digest(op['request_fingerprint'] + '\0' + sent) == op['spawn_request_key'] else
                  _worker_result_prompt(worker_notice_prompt(prompt), operation_id))
        if digest(op['request_fingerprint'] + '\0' + prompt) != op['spawn_request_key']:
            raise ValueError('invalid_prompt')
    try:
        state = queued_state(client, op)
        if state != "delivery_unknown":
            _delivery_state(path, op, state, result_notice=result_notice, accepted=True)
            return journal.operation(path, operation_id)
    except HapiError:
        pass
    return _send(path, client, op, prompt, result_notice=result_notice)
def finalize_worker_exit(path, operation_id, result, session, *, expected=None):
    """Only a positively inactive session can be finalized by exit reconciliation."""
    with journal.transaction(path) as conn:
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        if (op['kind'] != 'worker' or op['state'] not in journal.LIVE_STATES or
                expected is not None and (not journal.same_operation(op, expected) or op['state'] != expected['state']) or
                session.get('id', op['hapi_session_id']) != op['hapi_session_id'] or
                session.get('active') is not False or not journal.operation_current(conn, op, allow_stale_caller=True)
                or journal.is_review_operation(conn, op) or result_notice_record(conn, operation_id)):
            return dict(op)
        if result.get('completed') is True and result.get('assistant_text'):
            return journal._finish_operation(conn, operation_id, 'result_received', result['assistant_text'],
                                              json.loads(op['evidence_refs'] or '[]'))
        return journal._mark_unknown(conn, operation_id)


def wait(path, operation_id, client, deadline, interval=10):
    """Poll one operation until its HAPI turn reports an assistant text or the deadline.

    Polls session/message GETs and finalizes workers only on a confirmed inactive
    session. Transient inspection failures and active sessions stay live.
    """
    last_error = None
    while True:
        op = journal.operation(path, operation_id)
        if path is not None and op.get('kind') in ('worker', 'tool'):
            with journal.connect(path) as conn:
                is_review = journal.is_review_operation(conn, op)
                formal = (op['kind'] == 'tool' or is_review or
                          result_notice_record(conn, operation_id) is not None)
            if formal:
                if op['state'] in journal.LIVE_STATES and op['hapi_session_id']:
                    from bridge import bridge_daemon
                    try:
                        bridge_daemon._collect_operation(path, op, client)
                    except (HapiError, ValueError, OSError):
                        pass
                    op = journal.operation(path, operation_id)
                if op['state'] in journal.TERMINAL_STATES:
                    with journal.connect(path) as conn:
                        box = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (operation_id,)).fetchone()
                        summary = journal._worker_summary(conn, op, box) if op['kind'] == 'worker' else None
                    completed = op['state'] == 'completed' and op['outcome'] == 'result_received'
                    if is_review and not journal.review_result_ref(op):
                        completed = False
                    return {'status': 'completed' if completed else 'ended', 'assistant_text': summary}
                if time.time() >= deadline:
                    return {'status': 'timeout', 'last_error': 'formal_result_unproven'}
                time.sleep(max(1.0, float(interval)))
                continue
        if not op["hapi_session_id"]:
            return {"status": "ended" if op["state"] in journal.TERMINAL_STATES else "unknown",
                    "assistant_text": None,
                    "last_error": op["last_error"] or "operation has no HAPI session ID"}
        try:
            result = inspect(path, operation_id, client)
            session = client.get(session_path(op["hapi_session_id"])).get("session") or {}
            if session.get('active') is False:
                finalized = finalize_worker_exit(path, operation_id, result, session, expected=op)
                if finalized['state'] == 'unknown':
                    return {'status': 'ended', 'assistant_text': None,
                            'last_error': finalized['last_error'], 'warning': alert(finalized)}
            if result["assistant_text"] and (result["completed"] or
                                             session.get("active") is False or
                                             session.get("thinking") is False):
                return {"status": "completed", "assistant_text": result["assistant_text"],
                        "thinking": session.get("thinking")}
            if session.get("active") is False:
                # The turn ended without closing prose: fail closed instead of waiting
                # for a reply that will not come.
                return {"status": "ended", "assistant_text": None,
                        "thinking": session.get("thinking")}
            last_error = "no assistant text yet"
        except HapiError as exc:
            last_error = client.safe(str(exc))
        if time.time() >= deadline:
            return {"status": "timeout", "last_error": last_error}
        time.sleep(max(1.0, float(interval)))
def unwrap_dsh(data):
    """Keep the legacy single output/event layer, then unwrap explicit codex."""
    if isinstance(data, dict) and data.get("type") in ("output", "event"):
        data = data.get("data", {})
    if isinstance(data, dict) and data.get("type") == "codex":
        data = data.get("data", {})
    return data


def _last_result_agent_text(messages, session_id):
    # Examine only the newest real agent message on the latest page. Never
    # replace an empty/malformed latest reply with an earlier result.
    if (not isinstance(messages, list) or any(not isinstance(item, dict) or
            type(item.get('seq')) is not int or item.get('sessionId', session_id) != session_id
            for item in messages) or len({item['seq'] for item in messages}) != len(messages)):
        return None
    for item in sorted(messages, key=lambda value: value['seq'], reverse=True):
        content = item.get('content')
        if isinstance(content, str):
            try:
                content = json.loads(content)
            except ValueError:
                content = None
        if not isinstance(content, dict):
            if item.get('role') in ('agent', 'user'):
                return None
            continue
        roles = [role for role in (item.get('role'), content.get('role')) if role is not None]
        if 'user' in roles or len(roles) == 2 and roles[0] != roles[1]:
            return None
        envelope = content.get('content', content)
        data = unwrap_dsh(envelope)
        if not isinstance(data, dict) or not data.get('type') or data.get('type') == 'text':
            if roles and roles[0] == 'agent':
                return None
            continue
        if data.get('type') not in ('assistant', 'message'):
            # Codex emits these metering/timing frames after the actual reply.
            # Only skip the confirmed telemetry types in a Codex envelope.
            backend = envelope.get('data') if envelope.get('type') in ('event', 'output') else envelope
            if (isinstance(backend, dict) and backend.get('type') == 'codex'
                    and data.get('type') in ('token_count', 'turn_duration')):
                continue
            if roles and roles[0] == 'agent' and data.get('type') not in (
                    'ready', 'result', 'tool_use', 'tool_result', 'tool-call', 'tool-call-result',
                    'reasoning', 'thinking', 'system', 'error', 'round-summary'):
                return None
            continue
        # A plain event/output message can be a runner diagnostic, not an agent reply.
        if (envelope.get('type') in ('event', 'output') and isinstance(envelope.get('data'), dict)
                and envelope['data'].get('type') == 'message'):
            return None  # Ambiguous source: do not fall back to an older reply either.
        if not roles or roles[0] != 'agent' or data.get('role', 'agent') not in ('agent', 'assistant'):
            return None
        message = data.get('message')
        if data['type'] == 'assistant':
            if not isinstance(message, dict) or message.get('role', 'assistant') != 'assistant':
                return None
            message = message.get('content')
        elif isinstance(message, str):
            return message
        if isinstance(message, list):
            if any(isinstance(block, dict) and block.get('type') == 'text'
                   and not isinstance(block.get('text'), str) for block in message):
                return None
            return '\n'.join(block['text'] for block in message if isinstance(block, dict)
                             and block.get('type') == 'text' and isinstance(block.get('text'), str))
        return None
    return None


def _observation_messages(client, endpoint, sid, *, cover_dispatch):
    """Read the newest page and, for dispatch proof, its older pages in order.

    HAPI's backward cursor consists of BOTH creation time and sequence. A
    broken cursor, missing continuation, overlapping or foreign page is not
    a complete history. Bound each observation; exhaustion is also unknown.
    """
    base = endpoint + '/messages'
    url, messages, previous_cursor = base, [], None
    for _ in range(20 if cover_dispatch else 1):
        body = client.get(url)
        if not isinstance(body, dict) or body.get('sessionId', sid) != sid:
            return None
        rows = body.get('messages')
        if (not isinstance(rows, list) or any(not isinstance(item, dict) or
                type(item.get('seq')) is not int or item.get('sessionId', sid) != sid for item in rows)
                or len({item['seq'] for item in rows}) != len(rows)):
            return None
        rows = sorted(rows, key=lambda value: value['seq'])
        if previous_cursor is not None:
            if not rows or rows[-1]['seq'] >= previous_cursor[1]:
                return None
            if any(type(item.get('createdAt')) in (int, float) and
                   (item['createdAt'], item['seq']) >= previous_cursor for item in rows):
                return None
        messages = rows + messages
        if not cover_dispatch:
            return messages  # Preserve the strict worker/legacy latest-page contract.
        if 'page' not in body and previous_cursor is None:
            return messages  # Legacy single-page response; still requires the exact localId.
        page = body.get('page')
        if not isinstance(page, dict) or type(page.get('hasMore')) is not bool:
            return None
        if not page['hasMore']:
            return messages
        cursor = (page.get('nextBeforeAt'), page.get('nextBeforeSeq'))
        if (not rows or any(type(value) is not int or value < 0 for value in cursor)
                or cursor[1] != rows[0]['seq'] or previous_cursor is not None and cursor >= previous_cursor):
            return None
        if type(rows[0].get('createdAt')) in (int, float) and rows[0]['createdAt'] != cursor[0]:
            return None
        previous_cursor = cursor
        url = f'{base}?limit=200&beforeAt={cursor[0]}&beforeSeq={cursor[1]}'
    return None


def operation_observation(client, op, *, cover_dispatch=True):
    """Read a session/history/session sample without inferring a turn from silence."""
    sid = op['hapi_session_id']
    endpoint = session_path(sid)

    def read_session():
        body = client.get(endpoint)
        return body.get('session', body) if isinstance(body, dict) else None

    session = read_session()
    if not isinstance(session, dict) or session.get('id') != sid:
        return None
    progress = _session_progress(session, sid)
    messages = _observation_messages(client, endpoint, sid, cover_dispatch=cover_dispatch)
    final = read_session()
    if not isinstance(final, dict) or final.get('id') != sid:
        return None
    if messages is None:
        return None
    stable = _session_progress(final, sid) == progress
    if cover_dispatch:
        stable = stable and final.get('seq') == session.get('seq')
    return {'session': final, 'messages': messages, 'stable': stable, 'sampled_at': time.time()}


def _frame(item):
    content = item.get('content')
    if isinstance(content, str):
        try:
            content = json.loads(content)
        except ValueError:
            return None, None
    if not isinstance(content, dict):
        return item.get('role'), None
    role = item.get('role') or content.get('role')
    if item.get('role') and content.get('role') and item['role'] != content['role']:
        return None, None
    return role, unwrap_dsh(content.get('content', content))


def dispatch_frames(op, sample):
    """The exact localId's user turn, not an earlier or a later prompt."""
    if not sample or not op['local_id']:
        return None
    messages = sample['messages']
    starts = [i for i, item in enumerate(messages)
              if item.get('localId') == op['local_id'] and _frame(item)[0] == 'user']
    if len(starts) != 1:
        return None
    tail = messages[starts[0]+1:]
    if any(_frame(item)[0] == 'user' or (isinstance(_frame(item)[1], dict) and _frame(item)[1].get('type') == 'user')
           for item in tail):
        return None
    return tail


def review_terminal_evidence(op, sample):
    """Fail closed unless a correlated, explicit native result proves final output.

    Require an actual agent reply in this dispatch before the native result,
    with explicit quiescent telemetry. Neither ready+result alone nor missing
    background telemetry, active/idle, file age or verdict text proves finality.
    """
    tail = dispatch_frames(op, sample)
    if tail is None or not sample['stable']:
        return None
    session = sample['session']
    bg = session.get('backgroundTaskCount')
    if session.get('thinking') is not False or type(bg) is not int or bg != 0:
        return None
    terminal = None
    replied = False
    for item in tail:
        role, data = _frame(item)
        if role != 'agent' or not isinstance(data, dict):
            return None
        kind = data.get('type')
        if kind == 'result':
            if (not isinstance(data.get('result'), str) or not data['result'].strip() or
                    data.get('is_error') is True or data.get('subtype') not in (None, 'success')):
                return None
            terminal = item if replied else None
        elif kind in ('assistant', 'message'):
            reply = _last_result_agent_text([item], op['hapi_session_id'])
            replied = bool(reply and reply.strip())
            terminal = None
        elif kind not in ('ready', 'token_count', 'turn_duration'):
            terminal = None  # Any later real output invalidates the prior end.
    if terminal is None:
        return None
    return {'session_id': op['hapi_session_id'], 'local_id': op['local_id'],
            'terminal_seq': terminal['seq'],
            'terminal_sha256': digest(json.dumps([_session_progress(session, op['hapi_session_id']),
                sample['messages']], ensure_ascii=False, sort_keys=True)),
            'summary': _frame(terminal)[1]['result']}


def tool_terminal_text(op, sample):
    """The existing tool native-final-message contract with dispatch fencing."""
    if not sample or not sample['stable']:
        return None
    session = sample['session']
    bg = session.get('backgroundTaskCount')
    if session.get('thinking') is not False or bg is not None and (type(bg) is not int or bg != 0):
        return None
    tail = dispatch_frames(op, sample)
    if tail is None:
        if op['state'] != 'running' or any(_frame(item)[0] == 'user' for item in sample['messages']):
            return None
        tail = sample['messages']  # Persisted exact queued-state invocation.
    final = None
    ended = False
    for item in tail:
        role, data = _frame(item)
        if role != 'agent' or not isinstance(data, dict):
            return None
        kind = data.get('type')
        if kind in ('assistant', 'message'):
            final, ended = _last_result_agent_text([item], op['hapi_session_id']), False
        elif kind in ('ready', 'result'):
            if data.get('is_error') is True:
                return None
            if kind == 'result' and isinstance(data.get('result'), str) and data['result'].strip():
                final = data['result']
            ended = True
        elif kind not in ('token_count', 'turn_duration'):
            ended = False  # Later activity invalidates a preceding end frame.
    return final if ended else None


def observe_worker_result(client, op):
    """The existing S1 strict marker contract, sampled from one stable page."""
    sample = operation_observation(client, op, cover_dispatch=False)
    if not sample or not sample['stable']:
        return False, None
    session = sample['session']
    bg = session.get('backgroundTaskCount')
    if session.get('thinking') is not False or (bg is not None and (type(bg) is not int or bg != 0)):
        return False, None
    return True, _last_result_agent_text(sample['messages'], op['hapi_session_id'])


def observation_identity(op):
    return {key: op[key] for key in journal.OPERATION_IDENTITY}


def observation_record(conn, op):
    event = conn.execute('SELECT * FROM owner_events WHERE event_id=?', ('op-observation:' + op['operation_id'],)).fetchone()
    if not event or event['kind'] != 'operation_observation' or event['task_ref'] != op['task_ref']:
        return None
    value = json.loads(event['payload_json'])
    return value if value.get('identity') == observation_identity(op) and value.get('state') == op['state'] else None


def classify_observation(op, sample, *, strict=False, invoked=False, review=False, artifact_incomplete=False):
    """Classify current matching telemetry; absence is never evidence of idle."""
    if not sample:
        return 'telemetry_unknown', None
    session, messages = sample['session'], sample['messages']
    tail = dispatch_frames(op, sample)
    if review and tail is None:
        return 'delivery_unconfirmed', None  # No running/empty-page fallback for a review.
    # Running is persisted queued-state invocation evidence. A later user
    # turn invalidates that association even if the session is still active.
    users = [item for item in messages if _frame(item)[0] == 'user']
    matched = tail is not None or (invoked or op['state'] == 'running') and not users
    if not matched:
        return 'delivery_unconfirmed', None
    meaningful = [item for item in (tail if tail is not None else messages)
                  if _frame(item)[0] == 'agent' and isinstance(_frame(item)[1], dict)
                  and _frame(item)[1].get('type') not in ('ready', 'token_count', 'turn_duration')]
    last = meaningful[-1] if meaningful else None
    bg = session.get('backgroundTaskCount')
    if review:
        if (not isinstance(_frame(messages[-len(tail)-1])[1], dict)
                or any(role != 'agent' or not isinstance(data, dict) or not data.get('type')
                                       for role, data in map(_frame, tail))):
            return 'telemetry_unknown', last
        if session.get('active') is True and (session.get('thinking') is True or type(bg) is int and bg > 0):
            return 'executing', last
        if (sample['stable'] and type(session.get('active')) is bool and session.get('thinking') is False
                and type(bg) is int and bg == 0 and (meaningful or invoked or op['state'] == 'running')):
            # A proven terminal may still be waiting for authoritative artifact
            # readback. Only its verified incomplete artifact or a complete,
            # correlated history without a terminal proves no usable result.
            if not artifact_incomplete and review_terminal_evidence(op, sample):
                return 'result_wait', last
            if _review_activity_at(op, sample, sample['sampled_at']) is None:
                # An inactive, untimestamped turn cannot prove timed idle.
                # Pending delivery still needs the original queued-state readback.
                if (not artifact_incomplete and not invoked and session['active'] is False
                        and op['state'] in ('delivering', 'delivery_unknown')):
                    return 'delivery_unconfirmed', last
                return 'telemetry_unknown', last
            return 'idle_without_result', last
        return 'telemetry_unknown', last
    if session.get('active') is True and (session.get('thinking') is True or type(bg) is int and bg > 0):
        return 'executing', last
    if sample['stable'] and session.get('thinking') is False and (bg is None or type(bg) is int and bg == 0):
        if strict and (meaningful or invoked or op['state'] == 'running'):
            return 'idle_without_result', last
        if meaningful or invoked or op['state'] == 'running':
            return 'result_wait', last
    return 'telemetry_unknown', last


def _review_activity_at(op, sample, now):
    """Actual activity on the matched turn, not when an old page was fetched."""
    tail = dispatch_frames(op, sample)
    if tail is None or not sample['stable']:
        return None
    turn = sample['messages'][-(len(tail) + 1):]
    session = sample['session']
    message_times = [item.get('createdAt', item.get('timestamp')) for item in turn]
    activity_times = [session.get(key) for key in ('lastUserMessageAt', 'lastAssistantMessageAt',
                                                   'lastMessageAt', 'lastActivityAt')]
    # In particular, neither a late queue ACK (operations.updated_at) nor a
    # session metadata update (updatedAt) establishes progress on this turn.
    if not any(value is not None for value in (message_times[-1], *activity_times[2:],
                                               activity_times[1 if tail else 0])):
        return None
    try:
        times = list(_activity_times([*message_times, *activity_times]))
        if any(not math.isfinite(value) or not 0 <= value <= now for value in times):
            return None
        return max(op['created_at'], *times)
    except (ValueError, TypeError, OSError, OverflowError):
        return None


def record_observation(conn, op, status, message, now, *, review=False, sample=None):
    """Persist latest evidence and the *last real progress* in the v21 ledger."""
    key = 'op-observation:' + op['operation_id']
    event = conn.execute('SELECT * FROM owner_events WHERE event_id=?', (key,)).fetchone()
    previous = json.loads(event['payload_json']) if event else {}
    if previous.get('identity') != observation_identity(op):
        previous = {}
    observed_at = sample['sampled_at'] if review and sample else now
    if review and previous.get('observed_at', 0) > observed_at:
        return None  # An older concurrent observation cannot overwrite a newer one.
    activity_at = _review_activity_at(op, sample, observed_at) if review and sample else None
    if review:
        # An old v21 progress_at may include load/ACK time; don't inherit it
        # as evidence of recent review activity. Keep verified healthy_at.
        progress_at = max(op['created_at'], activity_at or 0,
                          previous.get('progress_at', 0) if previous.get('clock') == 'review_dispatch/v1' else 0)
        if status == 'idle_without_result' and activity_at is None:
            status = 'telemetry_unknown'
    else:
        progress_at = max(op['updated_at'], previous.get('progress_at', 0))
    seq, sha = previous.get('message_seq'), previous.get('message_sha256')
    if message is not None:
        current_seq = message['seq']
        current_sha = digest(json.dumps(message, ensure_ascii=False, sort_keys=True))
        if not review and seq is not None and (current_seq > seq or current_seq == seq and current_sha != sha):
            progress_at = max(progress_at, now)
        if seq is None or current_seq >= seq:
            seq, sha = current_seq, current_sha
        if not review:
            try:
                progress_at = max([progress_at, *[value for value in _activity_times(
                    [message.get('createdAt', message.get('timestamp'))]) if value <= now]])
            except (ValueError, TypeError):
                pass
    value = dict(identity=observation_identity(op), state=op['state'], status=status,
                 observed_at=observed_at, progress_at=progress_at, message_seq=seq, message_sha256=sha,
                 healthy_at=observed_at if status == 'executing' else previous.get('healthy_at', 0))
    if review:
        value['clock'] = 'review_dispatch/v1'
    if event:
        conn.execute('UPDATE owner_events SET payload_json=? WHERE event_id=?', (json.dumps(value, ensure_ascii=False), key))
    else:
        journal._operation_audit(conn, key, op['task_ref'], op['caller_owner_epoch'] or op['owner_epoch'],
                                 'operation_observation', value, now)
    return value


def inspect(path, operation_id, client):
    op = journal.operation(path, operation_id)
    if not op["hapi_session_id"]:
        raise ValueError("operation has no HAPI session ID")
    endpoint = session_path(op["hapi_session_id"])
    session = client.get(endpoint)["session"]
    messages = client.get(endpoint + "/messages").get("messages", [])
    return _inspect_message_result(operation_id, session, messages, client)


def _inspect_message_result(operation_id, session, messages, client):
    latest, completed = None, False
    for item in sorted(messages, key=lambda item: item.get("seq", 0)):
        content = item.get("content", {})
        if isinstance(content, str):
            try:
                content = json.loads(content)
            except ValueError:
                continue
        if isinstance(content, dict) and content.get("role") == "user":
            latest, completed = None, False
            continue
        data = content.get("content", {}) if isinstance(content, dict) else {}
        data = unwrap_dsh(data)
        if not isinstance(data, dict):
            continue
        if data.get("type") == "user":
            latest = None
        if data.get("type") in ("user", "assistant", "message"):
            completed = False
        if data.get("type") == "assistant":
            text = "\n".join(v.get("text", "") for v in data.get("message", {}).get("content", []) if v.get("type") == "text")
            if text:
                latest = client.safe(text)
        if data.get("type") == "message":
            text = data.get("message")
            if isinstance(text, list):
                text = "\n".join(v.get("text", "") for v in text
                                 if isinstance(v, dict) and v.get("type") == "text")
            if isinstance(text, str) and text:
                latest = client.safe(text)
        if data.get("type") == "result" or data.get("type") == "ready":
            if data.get('type') == 'result' and isinstance(data.get('result'), str) and data['result'].strip():
                latest = client.safe(data['result'])
            completed = True
    return {"operation_id": operation_id, "assistant_text": latest,
            "completed": completed and session.get("thinking") is False}

NATIVE_ID_FIELD = "claudeSessionId"  # Legacy public constant.
NATIVE_ID_FIELDS = {"claude": NATIVE_ID_FIELD, "agy": "agySessionId"}

def _native_identity(client, hapi_session_id):
    """Read the flavor-specific native ID and its metadata field name."""
    body = client.get(session_path(hapi_session_id))
    session = body.get("session", body) if isinstance(body, dict) else None
    if isinstance(session, dict) and session.get('id', hapi_session_id) != hapi_session_id:
        raise ValueError('session_conflict')
    metadata = session.get("metadata") if isinstance(session, dict) else None
    flavor = metadata.get("flavor", session.get("flavor", "claude")) if isinstance(metadata, dict) else None
    field = NATIVE_ID_FIELDS.get(flavor, NATIVE_ID_FIELD)
    if flavor == "agy" and metadata.get("agyProtocol") != "acp":
        return None, field
    value = metadata.get(NATIVE_ID_FIELDS.get(flavor)) if isinstance(metadata, dict) else None
    return (value if isinstance(value, str) and value.strip() else None), field


def native_id(client, hapi_session_id):
    return _native_identity(client, hapi_session_id)[0]


def sync_native(path, operation_id, client):
    """Bind the operation to the native session ID HAPI already knows."""
    op = journal.operation(path, operation_id)
    if op['state'] in journal.TERMINAL_STATES or op['kind'] == 'owner':
        return op  # Owner startup is confirmed only by its authenticated hook.
    if not op["hapi_session_id"]:
        raise ValueError("operation has no HAPI session ID")
    value, field = _native_identity(client, op["hapi_session_id"])
    if value is None:
        raise ValueError("HAPI session metadata has no " + field)
    bound = bind_native(path, operation_id, value, expected=op)
    if bound["state"] in ("spawning", "delivering"):
        # Binding happened after delivery: re-read the queued state so the journal
        # reflects the session instead of the last known transitional state.
        try:
            state = queued_state(client, bound)
            with journal.connect(path) as conn:
                result_notice = bool(result_notice_record(conn, operation_id))
            _delivery_state(path, bound, state, result_notice=result_notice, accepted=state in ('delivering', 'running'))
        except HapiError:
            pass
        return journal.operation(path, operation_id)
    return bound

def bind_native(path, operation_id, native_session_id, *, expected=None):
    required(native_session_id, "native_session_id")
    op = journal.operation(path, operation_id)
    if expected is not None and not journal.same_operation(op, expected):
        return op
    if op['kind'] == 'owner':
        raise ValueError('owner native binding requires authenticated owner hook')
    if op['state'] in journal.TERMINAL_STATES:
        return op
    if not op["hapi_session_id"]:
        raise ValueError("operation has no HAPI session ID")
    # Keep the epoch the operation was dispatched under: an operation from before an
    # owner handover is refused here instead of becoming the current managed session.
    journal.check_operation_epoch(path, operation_id)
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        if (not journal.same_operation(current, op) or current['state'] not in journal.LIVE_STATES
                or not journal.operation_current(conn, current)):
            return dict(current)
        if current['native_session_id'] not in (None, native_session_id):
            raise ValueError('session_conflict')
        binding = conn.execute('SELECT * FROM bindings WHERE session_id=?', (native_session_id,)).fetchone()
        if binding and (binding['task_ref'], binding['work_item_id'], binding['owner_epoch'], binding['mode']) != (
                op['task_ref'], op['work_item_id'], op['owner_epoch'], 'managed'):
            raise ValueError('session_conflict')
        if current['native_session_id'] != native_session_id or not binding:
            journal._bind(conn, path, native_session_id, op['task_ref'], op['work_item_id'], 'managed', op['owner_epoch'])
            journal._update_operation(conn, operation_id, expected=current, guarded=True, native_session_id=native_session_id)
        if native_session_id != op['hapi_session_id']:
            conn.execute('DELETE FROM bindings WHERE session_id=? AND task_ref=? AND work_item_id=? AND owner_epoch=?',
                         (op['hapi_session_id'], op['task_ref'], op['work_item_id'], op['owner_epoch']))
            journal.marker(path, op['hapi_session_id']).unlink(missing_ok=True)
    return journal.operation(path, operation_id)
