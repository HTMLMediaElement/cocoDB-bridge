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
    def __init__(self, message, unknown=False, retry_after=None, code=None):
        super().__init__(message)
        self.unknown = unknown
        self.retry_after = retry_after
        self.code = code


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
            raise HapiError(reason, unknown=exc.code >= 500, retry_after=delay, code=code) from None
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

    def get(self, path):
        return self._request("GET", path)[1]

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
        journal.update_operation(path, operation_id, last_error=
                                 f"{previous}; {warning}" if previous else warning)
    return journal.operation(path, operation_id)

def queued_state(client, op):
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

def _send(path, client, op, prompt, handoff=False):
    endpoint = session_path(op["hapi_session_id"]) + "/messages"
    if handoff:
        try:
            response = client.post(endpoint, {"text": prompt, "localId": op["local_id"]})
            return "sent" if isinstance(response, dict) and response.get("ok") is True else "unknown"
        except Exception:
            return "unknown"
    journal.check_operation_epoch(path, op["operation_id"])
    journal.update_operation(path, op["operation_id"], "delivering")
    try:
        response = client.post(endpoint, {"text": prompt, "localId": op["local_id"]})
        if not isinstance(response, dict) or response.get("ok") is not True:
            journal.update_operation(path, op["operation_id"], "delivery_failed",
                                     last_error=client.safe(response))
            return journal.operation(path, op["operation_id"])
    except HapiError as exc:
        state = "delivery_unknown" if exc.unknown else "delivery_failed"
        journal.update_operation(path, op["operation_id"], state, last_error=str(exc))
        return journal.operation(path, op["operation_id"])
    try:
        state = queued_state(client, op)
        journal.update_operation(path, op["operation_id"], state, last_error=None)
    except HapiError as exc:
        journal.update_operation(path, op["operation_id"], "delivery_unknown",
                                 last_error=str(exc))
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
             resolver_evidence=None, prompt_text=None):
    breaker.dispatch_guard(path, task_ref, work_item_id)
    result = _dispatch(path, task_ref, work_item_id, machine_id, agent, model,
                       permission_mode, directory, prompt_file, contract_revision, role,
                       client, parent_operation_id, session_name_override, allowed, caller,
                       effort, requested_tier, resolver_evidence, prompt_text)
    return breaker.dispatch_result(path, task_ref, work_item_id, result, caller)

def _dispatch(path, task_ref, work_item_id, machine_id, agent, model,
             permission_mode, directory, prompt_file, contract_revision, role,
             client, parent_operation_id=None, session_name_override=None,
             allowed=(), caller=None, effort=None, requested_tier=None,
             resolver_evidence=None, prompt_text=None):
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
    operation_id = str(uuid.uuid4())
    values = {"operation_id": operation_id, "slot_id": slot_id(task_ref, work_item_id),
              "worktree": directory,
              "task_ref": task_ref, "work_item_id": work_item_id, "machine_id": machine_id,
              "local_id": "cocodb-" + operation_id,
              "request_fingerprint": fingerprint(contract_revision, role, agent, model,
                                                 permission_mode, directory, prompt)}
    values.update(resolved_model=model, requested_tier=requested_tier, effort=effort,
                  resolver_evidence_json=json.dumps(resolver_evidence) if resolver_evidence else None,
                  permission_mode_effective=permission_mode,
                  spawn_request_key=values["request_fingerprint"])
    if role in tool_roles.REGISTRY:
        values["kind"] = "tool"
    op, created = journal.start_operation(path, values, parent_operation_id, caller=caller)
    if not created:
        return op
    if getattr(client, "jwt", "") is None:
        # Authenticate after attaching live operations, but before any spawn request.
        try:
            client.authenticate()
        except HapiError as exc:
            journal.update_operation(path, operation_id, "spawn_failed",
                                     last_error="auth failed before spawn: " + str(exc))
            return journal.operation(path, operation_id)
    # Authentication can outlast an owner handover; validate the persisted intent epoch.
    try:
        journal.check_operation_epoch(path, operation_id)
    except ValueError as exc:
        journal.update_operation(path, operation_id, "spawn_failed", last_error=str(exc))
        raise
    journal.update_operation(path, operation_id, "spawning")
    endpoint = "/api/machines/" + urllib.parse.quote(machine_id, safe="") + "/spawn"
    try:
        result, raw = client.post_with_raw(endpoint, body)
    except HapiError as exc:
        state = "spawn_unknown" if exc.unknown else "incompatible" if incompatibility_code(exc) else "spawn_failed"
        journal.update_operation(path, operation_id, state, last_error=str(exc))
        return journal.operation(path, operation_id)
    if not isinstance(result, dict) or result.get("type") != "success" or not result.get("sessionId"):
        journal.update_operation(path, operation_id, "spawn_failed",
                                 last_error=client.safe(raw))
        return journal.operation(path, operation_id)
    session_id = result["sessionId"]
    url = client.base + "/sessions/" + urllib.parse.quote(session_id, safe="")
    # Recheck after spawn using the immutable intent epoch, never a new owner's epoch;
    # refuse to overwrite a conflicting pre-webhook session binding.
    try:
        journal.update_operation(path, operation_id, hapi_session_id=session_id, hapi_url=url)
        journal.check_operation_epoch(path, operation_id)
        journal.bind(path, session_id, task_ref, work_item_id, "managed", op["owner_epoch"])
    except ValueError as exc:
        extra = {"hapi_session_id": None} if str(exc) == "session_conflict" else {}
        journal.update_operation(path, operation_id, "spawn_failed",
                                 last_error=str(exc) + "; spawned session was not sent a prompt", **extra)
        raise
    warning = name_warning(client, session_id, task_ref, work_item_id, session_name_override)
    _send(path, client, journal.operation(path, operation_id), prompt)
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
    journal.start_operation(path, values, adopt=True)
    journal.update_operation(path, operation_id, "running", hapi_session_id=hapi_session_id,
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


def delivering_timeout_seconds(timeout_seconds=None):
    value = (timeout_seconds if timeout_seconds is not None else
             os.environ.get("COCODB_DELIVERING_TIMEOUT_SECONDS", DEFAULT_DELIVERING_TIMEOUT_SECONDS))
    try:
        timeout = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("delivering timeout must be a positive finite number") from None
    if isinstance(value, bool) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("delivering timeout must be a positive finite number")
    return timeout


def _delivery_held(conn, op):
    item = conn.execute("SELECT held FROM holds WHERE task_ref=? AND work_item_id=?",
                        (op["task_ref"], op["work_item_id"])).fetchone()
    return journal.root_held(conn, op["task_ref"]) or bool(item and item[0])


def reconcile_delivering(path, client, *, timeout_seconds=None, now=None):
    """Converge expired deliveries only with affirmative HAPI exit evidence.

    Network I/O stays outside the write transaction. Holds, state, timestamp and
    session identity are checked again under the write lock before any mutation.
    """
    timeout = delivering_timeout_seconds(timeout_seconds)
    now = time.time() if now is None else now
    receipt = {"timeout_seconds": timeout, "converged": [], "skipped_held": [],
               "skipped_active": [], "skipped_error": [], "skipped_changed": []}
    with journal.connect(path) as conn:
        candidates = [dict(row) for row in conn.execute(
            "SELECT * FROM operations WHERE state='delivering' AND updated_at<=? ORDER BY operation_id",
            (now - timeout,))]
    for op in candidates:
        detail = {key: op[key] for key in ("operation_id", "task_ref", "work_item_id", "slot_id")}
        detail["age_seconds"] = now - op["updated_at"]
        with journal.connect(path) as conn:
            held = _delivery_held(conn, op)
        if held:
            receipt["skipped_held"].append(dict(detail, stage="initial"))
            continue
        if not op["hapi_session_id"]:
            receipt["skipped_error"].append(dict(detail, error_code="no_session"))
            continue
        result = {}
        try:
            body = client.get(session_path(op["hapi_session_id"]))
            session = body.get("session", body) if isinstance(body, dict) else {}
            if not isinstance(session, dict) or session.get("active") is not False:
                receipt["skipped_active"].append(detail)
                continue
            confirmation = "inactive"
            if op["kind"] == "worker":
                result = inspect(path, op["operation_id"], client)
                # inspect reads messages; confirm the session has not become active again.
                body = client.get(session_path(op["hapi_session_id"]))
                session = body.get("session", body) if isinstance(body, dict) else {}
                if not isinstance(session, dict) or session.get("active") is not False:
                    receipt["skipped_active"].append(detail)
                    continue
        except HapiError as exc:
            if exc.code == "hapi_session_not_found":
                confirmation, result = "absent", {}
            else:
                receipt["skipped_error"].append(dict(detail, error_code=error_code(exc)))
                continue
        except (OSError, TimeoutError, ConnectionError) as exc:
            receipt["skipped_error"].append(dict(detail, error_code=type(exc).__name__))
            continue
        with journal.transaction(path) as conn:
            current = conn.execute("SELECT * FROM operations WHERE operation_id=?",
                                   (op["operation_id"],)).fetchone()
            if (not current or current["state"] != "delivering" or
                    current["updated_at"] != op["updated_at"] or
                    current["hapi_session_id"] != op["hapi_session_id"]):
                receipt["skipped_changed"].append(detail)
                continue
            if _delivery_held(conn, current):
                current_detail = {key: current[key] for key in
                                  ("operation_id", "task_ref", "work_item_id", "slot_id")}
                current_detail["age_seconds"] = now - current["updated_at"]
                receipt["skipped_held"].append(dict(current_detail, stage="final"))
                continue
            reason = "delivering timeout: HAPI confirmed " + confirmation
            if (confirmation == "inactive" and result.get("completed") is True and
                    result.get("assistant_text") and current["kind"] == "worker"):
                finished = journal._finish_operation(conn, op["operation_id"], "result_received",
                    result["assistant_text"], json.loads(current["evidence_refs"] or "[]"))
                state = finished["state"]
            else:
                state = "unknown"
                # Match journal.mark_unknown by recording finished_at for unknown.
                conn.execute("""UPDATE operations SET state='unknown',finished_at=COALESCE(finished_at,?),
                    updated_at=?,last_error=?,worker_credential_hash=NULL,worker_credential_issued_at=NULL,
                    worker_process_marker=NULL WHERE operation_id=?""",
                    (now, now, reason, op["operation_id"]))
            audit = dict(detail, operation_type="delivering_timeout", state=state,
                         confirmation=confirmation, reconciled_at=now, reason=reason)
            journal._operation_audit(conn, "delivering-timeout:" + op["operation_id"], op["task_ref"],
                current["caller_owner_epoch"] or current["owner_epoch"], "delivering_timeout", audit, now)
            receipt["converged"].append(audit)
    return receipt


def alert(op):
    message = ALERTS.get(op.get("state"))
    if (op.get("state") == "delivering" and op.get("updated_at") is not None and
            time.time() - op["updated_at"] >= delivering_timeout_seconds()):
        message = "投递超时；检查 hold 并经 HAPI 确认会话状态后运行 reconcile-delivering"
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
        return [{**dict(row), "alert": alert(dict(row))}
                for row in conn.execute(query + " ORDER BY created_at", params)]

def reconcile(path, operation_id, client):
    op = journal.operation(path, operation_id)
    with journal.connect(path) as conn:
        if journal.root_held(conn, op['task_ref']):
            return op
    if op["state"] == "spawn_unknown" and op["hapi_session_id"]:
        try:
            sessions = client.get("/api/sessions")
            candidates = sessions if isinstance(sessions, list) else sessions.get("sessions", [])
            if any(isinstance(item, dict) and item.get("id") == op["hapi_session_id"]
                   for item in candidates):
                journal.update_operation(path, operation_id, "delivering")
        except HapiError:
            pass
    elif op["state"] in ("delivery_unknown", "delivering"):
        try:
            journal.update_operation(path, operation_id, queued_state(client, op))
        except HapiError:
            pass
    return journal.operation(path, operation_id)

def redeliver(path, operation_id, prompt_file, client):
    op = journal.operation(path, operation_id)
    if op["state"] != "delivery_unknown" or not op["hapi_session_id"]:
        raise ValueError("redeliver requires delivery_unknown with a session ID")
    prompt = Path(prompt_file).read_text(encoding="utf-8")
    required(prompt, "prompt")
    # Retry uses the original file; only its hash lives in the multi-field fingerprint.
    try:
        state = queued_state(client, op)
        if state != "delivery_unknown":
            journal.update_operation(path, operation_id, state)
            return journal.operation(path, operation_id)
    except HapiError:
        pass
    return _send(path, client, op, prompt)
def finalize_worker_exit(path, operation_id, result, session):
    """Only a positively inactive session can be finalized by exit reconciliation."""
    op = journal.operation(path, operation_id)
    if (op['kind'] != 'worker' or op['state'] not in journal.LIVE_STATES or
            session.get('active') is not False):
        return op
    if result.get('completed') is True and result.get('assistant_text'):
        try:
            return journal.finish_operation(path, operation_id, 'result_received',
                result['assistant_text'], json.loads(op['evidence_refs'] or '[]'))
        except ValueError:
            # A formal result/cancellation can arrive between the GET and transaction.
            current = journal.operation(path, operation_id)
            if current['state'] in journal.TERMINAL_STATES:
                return current
            raise
    return journal.mark_unknown(path, operation_id)


def wait(path, operation_id, client, deadline, interval=10):
    """Poll one operation until its HAPI turn reports an assistant text or the deadline.

    Polls session/message GETs and finalizes workers only on a confirmed inactive
    session. Transient inspection failures and active sessions stay live.
    """
    last_error = None
    while True:
        op = journal.operation(path, operation_id)
        if not op["hapi_session_id"]:
            return {"status": "ended" if op["state"] in journal.TERMINAL_STATES else "unknown",
                    "assistant_text": None,
                    "last_error": op["last_error"] or "operation has no HAPI session ID"}
        try:
            result = inspect(path, operation_id, client)
            session = client.get(session_path(op["hapi_session_id"])).get("session") or {}
            if session.get('active') is False:
                finalized = finalize_worker_exit(path, operation_id, result, session)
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


def inspect(path, operation_id, client):
    op = journal.operation(path, operation_id)
    if not op["hapi_session_id"]:
        raise ValueError("operation has no HAPI session ID")
    endpoint = session_path(op["hapi_session_id"])
    session = client.get(endpoint)["session"]
    latest, completed = None, False
    for item in sorted(client.get(endpoint + "/messages").get("messages", []),
                       key=lambda item: item.get("seq", 0)):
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
    if not op["hapi_session_id"]:
        raise ValueError("operation has no HAPI session ID")
    value, field = _native_identity(client, op["hapi_session_id"])
    if value is None:
        raise ValueError("HAPI session metadata has no " + field)
    bound = bind_native(path, operation_id, value)
    if bound["state"] in ("spawning", "delivering"):
        # Binding happened after delivery: re-read the queued state so the journal
        # reflects the session instead of the last known transitional state.
        try:
            journal.update_operation(path, operation_id, queued_state(client, bound))
        except HapiError:
            pass
        return journal.operation(path, operation_id)
    return bound

def bind_native(path, operation_id, native_session_id):
    required(native_session_id, "native_session_id")
    op = journal.operation(path, operation_id)
    if not op["hapi_session_id"]:
        raise ValueError("operation has no HAPI session ID")
    # Keep the epoch the operation was dispatched under: an operation from before an
    # owner handover is refused here instead of becoming the current managed session.
    journal.check_operation_epoch(path, operation_id)
    journal.bind(path, native_session_id, op["task_ref"], op["work_item_id"], "managed",
                 op["owner_epoch"])
    journal.update_operation(path, operation_id, native_session_id=native_session_id)
    if native_session_id != op["hapi_session_id"]:
        journal.unbind(path, op["hapi_session_id"])
    return journal.operation(path, operation_id)
