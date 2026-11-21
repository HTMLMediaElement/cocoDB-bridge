"""Owner JSON v1 journal and HAPI delivery. All input identities are durable."""

import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import time
import urllib.parse
import uuid

from bridge import hapi, journal

TASK = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+#[1-9][0-9]*$")
SOURCES = {"github", "hapi", "worker", "control"}
RESOLVER = "/home/cclt/ObsNotes/cc_notes/AGENTS/scripts/model-resolver.mjs"


def field(data, name):
    value = data.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(name + " is required")
    return value


def task(data):
    value = field(data, "task_ref")
    if not TASK.fullmatch(value):
        raise ValueError("invalid task_ref")
    return value


def resolve(role, tier, runner=subprocess.run):
    target = {"owner": "opus_claude", "code": "sol", "worker": "luna",
              "tool_user": "flash_amd", "crossreview_small": "flash_amd"}.get(role)
    if not target:
        raise ValueError("unsupported role")
    resolver_path = os.environ.get("COCODB_MODEL_RESOLVER") or RESOLVER
    if runner is subprocess.run and not Path(resolver_path).is_file():
        raise ValueError("resolver_unavailable")
    command = ["node", resolver_path,
               "--target", target, "--json"]
    try:
        result = runner(command, capture_output=True, text=True, timeout=10, check=False)
    except OSError as exc:
        raise ValueError("resolver_unavailable") from exc
    if result.returncode:
        raise ValueError("model_resolver_failed")
    data = json.loads(result.stdout)
    if data.get("schema_version") != "model-resolution/v1":
        raise ValueError("model_resolver_schema_incompatible")
    if data.get("requested_tier") != tier or not data.get("execution_target"):
        raise ValueError("model_resolver_tier_mismatch")
    return data


def _event(conn, task_ref, epoch, kind, input_id=None, assignment_id=None, payload=None):
    # event_id is an identity; seq is the transaction-ordered cursor.
    event_id = uuid.uuid4().hex
    conn.execute("""INSERT INTO owner_events
        (event_id,task_ref,owner_epoch,kind,input_id,assignment_id,payload_json,created_at,seq)
        VALUES (?,?,?,?,?,?,?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))""",
        (event_id, task_ref, epoch, kind, input_id, assignment_id,
         json.dumps(payload or {}, ensure_ascii=False), time.time()))
    return event_id


def _input(conn, task_ref, epoch, ticket_id, assignment_id, item, held):
    input_id = field(item, "input_id")
    source = field(item, "source")
    if source not in SOURCES:
        raise ValueError("invalid input source")
    source_event_id = field(item, "source_event_id")
    text = field(item, "text")
    digest = hashlib.sha256(text.encode()).hexdigest()
    if item.get("payload_sha256") != digest:
        raise ValueError("payload_sha256 mismatch")
    row = conn.execute("SELECT * FROM owner_inputs WHERE task_ref=? AND (input_id=? OR (source=? AND source_event_id=?))",
                       (task_ref, input_id, source, source_event_id)).fetchone()
    if row:
        if row["input_id"] != input_id or row["payload_sha256"] != digest or \
                row["source"] != source or row["source_event_id"] != source_event_id:
            raise ValueError("input identity conflict")
        return dict(row)
    cursor = conn.execute("""INSERT INTO owner_inputs
        (task_ref,owner_epoch,ticket_id,assignment_id,input_id,source,source_event_id,
         payload_sha256,text,state,received_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
        (task_ref, epoch, ticket_id, assignment_id, input_id, source, source_event_id,
         digest, text, "held" if held else "accepted", time.time()))
    local_id = "cocodb-owner-input-" + str(cursor.lastrowid)
    conn.execute("UPDATE owner_inputs SET local_id=? WHERE id=?", (local_id, cursor.lastrowid))
    _event(conn, task_ref, epoch, "accepted", input_id, assignment_id,
           {"local_id": local_id, "state": "held" if held else "accepted"})
    return dict(conn.execute("SELECT * FROM owner_inputs WHERE id=?", (cursor.lastrowid,)).fetchone())


def _receipt(row):
    return {"input_id": row["input_id"], "local_id": row["local_id"], "state": row["state"]}


def _slot(conn, task_ref):
    return conn.execute("SELECT * FROM owner_slots WHERE task_ref=?", (task_ref,)).fetchone()


def is_managed_session(path, session):
    """Check whether a HAPI session belongs to an Owner without claiming it."""
    with journal.connect(path) as conn:
        try:
            return conn.execute("SELECT 1 FROM owner_instances WHERE hapi_session_id=?",
                                (session,)).fetchone() is not None
        except journal.sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                return False
            raise


def _assign(conn, data, epoch, state="authorized"):
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    old = conn.execute("SELECT * FROM owner_assignments WHERE assignment_id=?", (assignment_id,)).fetchone()
    if old:
        if old["ticket_id"] != ticket_id or old["task_ref"] != data["task_ref"] or old["owner_epoch"] != epoch:
            raise ValueError("assignment identity conflict")
        if old["state"] == "ended":
            raise ValueError("assignment_ended")
    else:
        conn.execute("INSERT INTO owner_assignments VALUES (?,?,?,?,?,NULL)",
                     (ticket_id, assignment_id, data["task_ref"], epoch, state))


def _deliver_one(path, row, slot, client):
    if row["state"] in ("invoked", "turn_ended", "failed"):
        return _receipt(row)
    if slot["status"] != "ready" or slot["current_native_session_id"] is None:
        return _receipt(row)
    with journal.transaction(path) as conn:
        current = _slot(conn, row["task_ref"])
        if current["owner_epoch"] != row["owner_epoch"] or journal.root_held(conn, row["task_ref"]):
            return _receipt(row)
    endpoint = hapi.session_path(slot["current_hapi_session_id"])
    lookup = {"local_id": row["local_id"], "hapi_session_id": slot["current_hapi_session_id"]}
    try:
        if row["state"] in ("queued", "unknown"):
            state = hapi.queued_state(client, lookup)
            status = "invoked" if state == "running" else \
                     "queued" if state == "delivering" else "unknown"
        else:
            response = client.post(endpoint + "/messages", {
                "text": "cocodb-owner-input:" + row["local_id"] + "\n" + row["text"],
                "localId": row["local_id"]})
            status = "queued" if isinstance(response, dict) and response.get("ok") is True else "failed"
    except hapi.HapiError as exc:
        status = "unknown" if exc.unknown else "failed"
    with journal.transaction(path) as conn:
        current = _slot(conn, row["task_ref"])
        if current["owner_epoch"] != row["owner_epoch"]:
            return _receipt(row)
        conn.execute("UPDATE owner_inputs SET state=?,invoked_at=CASE WHEN ?='invoked' THEN ? ELSE invoked_at END WHERE id=?",
                     (status, status, time.time(), row["id"]))
        _event(conn, row["task_ref"], row["owner_epoch"], "invoked" if status == "invoked" else
               "failed" if status == "failed" else "accepted", row["input_id"], row["assignment_id"],
               {"state": status, "local_id": row["local_id"]})
        return _receipt(dict(conn.execute("SELECT * FROM owner_inputs WHERE id=?", (row["id"],)).fetchone()))


def start(path, data, client=None, resolver=resolve):
    task_ref = task(data)
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    input_id, text = field(data, "input_id"), field(data, "text")
    field(data, "source_event_id")
    machine, directory = field(data, "machine_id"), field(data, "directory")
    if not os.path.isabs(directory):
        raise ValueError("directory must be absolute")
    if data.get("role") != "owner" or data.get("tier") != "opus":
        raise ValueError("owner role/tier required")
    if field(data, "contract_revision") != "p9-e1":
        raise ValueError("contract_revision_incompatible")
    facts = data.get("facts_ref", [])
    if not isinstance(facts, list) or any(not isinstance(x, str) for x in facts):
        raise ValueError("facts_ref must be string array")
    if facts:
        text += "\n\n已有成果引用：\n" + "\n".join("- " + ref for ref in facts)
    migration_id = data.get("migration_id")
    if migration_id is not None:
        field(data, "migration_id")
        if not isinstance(data.get("expected_old_epoch"), int):
            raise ValueError("expected_old_epoch required for migration")
        if not isinstance(data.get("legacy_assignments", []), list):
            raise ValueError("legacy_assignments must be array")
    client = client or hapi.Client()
    digest = hashlib.sha256(text.encode()).hexdigest()
    with journal.transaction(path) as conn:
        old = _slot(conn, task_ref)
        if old and migration_id:
            current_migration = conn.execute("SELECT migration_id FROM owner_instances WHERE task_ref=? AND owner_epoch=?",
                                             (task_ref, old["owner_epoch"])).fetchone()
            if current_migration and current_migration[0] != migration_id:
                raise ValueError("migration_id_conflict")
        if old and old["status"] == "stopped" and not data.get("migration_id"):
            return {"status": "failed", "owner_epoch": old["owner_epoch"],
                    "hapi_session_id": old["current_hapi_session_id"],
                    "native_session_id": old["current_native_session_id"],
                    "hapi_url": None, "operation_id": old["current_operation_id"],
                    "input": {"local_id": None, "state": "unknown"},
                    "error_code": "explicit_replace_required"}
        if old and old["status"] not in ("stopped", "replacing"):
            epoch = old["owner_epoch"]
            _assign(conn, data, epoch)
            held = journal.root_held(conn, task_ref) or old["status"] == "held"
            row = _input(conn, task_ref, epoch, ticket_id, assignment_id,
                         {"input_id": input_id, "source": "control", "source_event_id": data["source_event_id"],
                          "text": text, "payload_sha256": digest}, held)
            slot = dict(old)
            attached = True
        else:
            epoch = (max(old["owner_epoch"], journal.current_epoch(conn, task_ref, "owner") + 1)
                     if old and old["status"] == "replacing" else
                     max(journal.current_epoch(conn, task_ref, "owner"),
                         old["owner_epoch"] if old else 0) + 1)
            if data.get("expected_old_epoch") is not None and data["expected_old_epoch"] != (old["owner_epoch"] if old else 0):
                raise ValueError("migration_epoch_conflict")
            if old and old["status"] == "replacing" and epoch != old["owner_epoch"]:
                # Rollback may invalidate the epoch reserved by stop. Keep the
                # predecessor pointing at the replacement actually being created.
                conn.execute("UPDATE owner_instances SET superseded_by_epoch=? WHERE task_ref=? AND superseded_by_epoch=?",
                             (epoch, task_ref, old["owner_epoch"]))
            held = journal.root_held(conn, task_ref)
            operation_id = str(uuid.uuid4())
            conn.execute("""INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(task_ref) DO UPDATE SET owner_epoch=excluded.owner_epoch,
                current_hapi_session_id=NULL,current_native_session_id=NULL,
                current_operation_id=excluded.current_operation_id,status=excluded.status,
                updated_at=excluded.updated_at,previous_session_id=owner_slots.current_hapi_session_id""",
                (task_ref, epoch, None, None, operation_id, "held" if held else "provisioning", time.time(),
                 old["current_hapi_session_id"] if old else None))
            conn.execute("""INSERT INTO owner_instances
                (task_ref,owner_epoch,operation_id,started_at,migration_id,worktree) VALUES (?,?,?,?,?,?)""",
                (task_ref, epoch, operation_id, time.time(), migration_id, directory))
            attempt = conn.execute("SELECT COALESCE(MAX(attempt_no),0)+1 FROM operations WHERE slot_id=?",
                                   ("owner:" + task_ref,)).fetchone()[0]
            conn.execute("""INSERT INTO operations
                (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,
                 request_fingerprint,machine_id,local_id,created_at,updated_at,owner_epoch,kind,
                 spawn_request_key) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (operation_id, "owner:" + task_ref, task_ref, "owner", attempt, "intent",
                 hashlib.sha256((task_ref + str(epoch) + data["contract_revision"]).encode()).hexdigest(),
                 machine, "cocodb-owner-bootstrap-" + operation_id, time.time(), time.time(),
                 epoch, "owner", "owner:" + task_ref + ":" + str(epoch)))
            _assign(conn, data, epoch)
            for legacy in data.get("legacy_assignments", []):
                if not isinstance(legacy, dict):
                    raise ValueError("invalid legacy assignment")
                _assign(conn, {"task_ref": task_ref, "ticket_id": field(legacy, "ticket_id"),
                               "assignment_id": field(legacy, "assignment_id")}, epoch, "waiting")
            row = _input(conn, task_ref, epoch, ticket_id, assignment_id,
                         {"input_id": input_id, "source": "control", "source_event_id": data["source_event_id"],
                          "text": text, "payload_sha256": digest}, held)
            slot = dict(_slot(conn, task_ref))
            attached = False
    if attached:
        receipt = _deliver_one(path, row, slot, client)
        with journal.connect(path) as conn:
            operation = conn.execute("SELECT last_error FROM operations WHERE operation_id=?",
                                     (slot["current_operation_id"],)).fetchone()
        return {"status": "held" if held else "spawn_unknown" if slot["status"] == "unknown"
                else "attached", "owner_epoch": epoch,
                "hapi_session_id": slot["current_hapi_session_id"], "native_session_id": slot["current_native_session_id"],
                "hapi_url": (client.base + "/sessions/" + urllib.parse.quote(slot["current_hapi_session_id"], safe=""))
                            if slot["current_hapi_session_id"] else None,
                "operation_id": slot["current_operation_id"], "input": {"local_id": receipt["local_id"],
                "state": receipt["state"]},
                "error_code": operation[0] if slot["status"] == "unknown" and operation else None}
    # Resolver failure is deterministic; no HAPI spawn has happened yet.
    try:
        model = resolver("owner", "opus")
        if model["runtime"] != "claude":
            raise ValueError("owner resolver runtime mismatch")
        body = hapi.spawn_body(directory, "claude", model["execution_target"],
                               "bypassPermissions", model["effort"])
        with journal.transaction(path) as conn:
            conn.execute("""UPDATE operations SET state='spawning',resolved_model=?,requested_tier=?,
                effort=?,resolver_evidence_json=?,permission_mode_effective=?,updated_at=?
                WHERE operation_id=?""", (model["execution_target"], "opus", model["effort"],
                json.dumps(model, ensure_ascii=False), "bypassPermissions", time.time(),
                slot["current_operation_id"]))
        result, _ = client.post_with_raw("/api/machines/" + urllib.parse.quote(machine, safe="") + "/spawn", body)
        if result.get("type") != "success" or not result.get("sessionId"):
            raise ValueError("spawn_response_invalid")
    except hapi.HapiError as exc:
        status = "spawn_unknown" if exc.unknown else "failed"
        compatibility = hapi.incompatibility_code(exc)
        error = "spawn_unknown" if exc.unknown else "rate_limited" if exc.retry_after is not None else \
                compatibility or "spawn_failed"
        retry_after = exc.retry_after
        result = None
    except Exception as exc:
        status, error, result, retry_after = "failed", str(exc), None, None
        compatibility = error.split(":", 1)[0] if error.startswith(
            ("invalid_permission_mode", "model_resolver_schema_incompatible",
             "model_resolver_tier_mismatch", "owner resolver runtime mismatch")) else None
    if result is None:
        with journal.transaction(path) as conn:
            conn.execute("UPDATE owner_slots SET status=?,updated_at=? WHERE task_ref=? AND owner_epoch=?",
                         ("unknown" if status == "spawn_unknown" else "stopped", time.time(), task_ref, epoch))
            conn.execute("UPDATE operations SET state=?,last_error=?,updated_at=? WHERE operation_id=?",
                         ("spawn_unknown" if status == "spawn_unknown" else
                          "incompatible" if compatibility else "spawn_failed", error,
                          time.time(), slot["current_operation_id"]))
            _event(conn, task_ref, epoch, "failed", input_id, assignment_id, {"error_code": error})
        return {"status": status, "owner_epoch": epoch, "hapi_session_id": None,
                "native_session_id": None, "hapi_url": None, "operation_id": slot["current_operation_id"],
                "input": {"local_id": row["local_id"], "state": "unknown" if status == "spawn_unknown" else "accepted"},
                "error_code": error, "retry_after": retry_after}
    session = result["sessionId"]
    with journal.transaction(path) as conn:
        current = _slot(conn, task_ref)
        if current["owner_epoch"] != epoch:
            raise ValueError("stale_owner")
        conn.execute("UPDATE owner_slots SET current_hapi_session_id=?,updated_at=? WHERE task_ref=?",
                     (session, time.time(), task_ref))
        conn.execute("UPDATE owner_instances SET hapi_session_id=? WHERE task_ref=? AND owner_epoch=?",
                     (session, task_ref, epoch))
        conn.execute("UPDATE operations SET state='delivering',hapi_session_id=?,hapi_url=?,updated_at=? WHERE operation_id=?",
                     (session, client.base + "/sessions/" + urllib.parse.quote(session, safe=""),
                      time.time(), slot["current_operation_id"]))
    # Start the SDK query so its SessionStart hook can establish the native ID.
    # This bootstrap has no business task content. The real input remains durable
    # and is sent only after the hook has bound the native session.
    try:
        info = client.get(hapi.session_path(session))
        metadata = info.get("session", {}).get("metadata", {}) if isinstance(info, dict) else {}
        pid = metadata.get("hostPid") if isinstance(metadata, dict) else None
        started = metadata.get("hostStartMarker") if isinstance(metadata, dict) else None
        if not isinstance(metadata, dict) or metadata.get("startedBy") != "runner" or metadata.get("machineId") != machine or \
                not isinstance(pid, int) or pid <= 1 or not isinstance(started, str) or not started:
            raise hapi.HapiError("runner_marker_unavailable", unknown=True)
        with journal.transaction(path) as conn:
            current = _slot(conn, task_ref)
            if not current or current["owner_epoch"] != epoch or current["current_hapi_session_id"] != session:
                raise ValueError("stale_owner")
            conn.execute("UPDATE owner_instances SET process_marker=? WHERE task_ref=? AND owner_epoch=?",
                         (f"{pid}:{started}", task_ref, epoch))
        ack = client.post(hapi.session_path(session) + "/messages", {
            "text": "cocodb-owner-bootstrap:" + slot["current_operation_id"] +
                    "\n等待身份绑定；此消息不得执行工具或业务动作。",
            "localId": "cocodb-owner-bootstrap-" + slot["current_operation_id"]})
        if not isinstance(ack, dict) or ack.get("ok") is not True:
            raise hapi.HapiError("bootstrap rejected", unknown=True)
    except hapi.HapiError:
        with journal.transaction(path) as conn:
            conn.execute("UPDATE owner_slots SET status='unknown' WHERE task_ref=? AND owner_epoch=?",
                         (task_ref, epoch))
            conn.execute("UPDATE operations SET state='delivery_unknown',last_error='bootstrap_unknown' WHERE operation_id=?",
                         (slot["current_operation_id"],))
        return {"status": "unknown", "owner_epoch": epoch, "hapi_session_id": session,
                "native_session_id": None, "hapi_url": client.base + "/sessions/" + urllib.parse.quote(session, safe=""),
                "operation_id": slot["current_operation_id"], "input": {"local_id": row["local_id"],
                "state": "accepted"}, "error_code": "bootstrap_unknown"}
    return {"status": "held" if held else "created", "owner_epoch": epoch,
            "hapi_session_id": session, "native_session_id": None,
            "hapi_url": client.base + "/sessions/" + urllib.parse.quote(session, safe=""),
            "operation_id": slot["current_operation_id"], "input": {"local_id": row["local_id"],
            "state": row["state"]}, "error_code": None}


def deliver(path, data, client=None):
    task_ref = task(data)
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    items = data.get("inputs")
    if not isinstance(items, list) or not items:
        raise ValueError("inputs must be nonempty array")
    client = client or hapi.Client()
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot:
            return {"status": "unrelated", "owner_epoch": None, "receipts": []}
        _assign(conn, data, slot["owner_epoch"])
        held = journal.root_held(conn, task_ref) or slot["status"] == "held"
        rows = [_input(conn, task_ref, slot["owner_epoch"], ticket_id, assignment_id, item, held)
                for item in items]
        slot = dict(slot)
    receipts = [_deliver_one(path, row, slot, client) for row in rows]
    return {"status": "held" if held else "unknown" if slot["status"] == "unknown" or
            any(x["state"] == "unknown" for x in receipts) else "delivered",
            "owner_epoch": slot["owner_epoch"], "receipts": receipts}


def bind_native(path, data):
    task_ref = task(data)
    session, native = field(data, "hapi_session_id"), field(data, "native_session_id")
    require_owner(path, task_ref, "bind-native", session=session, native=None)
    if not probe_environment():
        raise ValueError("owner_environment_probe_failed")
    with journal.connect(path) as conn:
        current = _slot(conn, task_ref)
        if not current or current["owner_epoch"] != data.get("owner_epoch"):
            raise ValueError("stale_owner")
    journal.bind(path, native, task_ref, "owner", "managed", data["owner_epoch"])
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot or slot["current_hapi_session_id"] != session:
            raise ValueError("stale_owner")
        if slot["owner_epoch"] != data.get("owner_epoch"):
            raise ValueError("stale_owner")
        if slot["current_native_session_id"] and slot["current_native_session_id"] != native:
            raise ValueError("native_session_conflict")
        conn.execute("UPDATE owner_slots SET current_native_session_id=?,status=?,updated_at=? WHERE task_ref=?",
                     (native, "held" if journal.root_held(conn, task_ref) else "ready", time.time(), task_ref))
        conn.execute("""UPDATE owner_instances SET native_session_id=?,environment_probe_passed=1
            WHERE task_ref=? AND owner_epoch=?""", (native, task_ref, slot["owner_epoch"]))
        conn.execute("UPDATE operations SET state='running',native_session_id=?,updated_at=? WHERE operation_id=?",
                     (native, time.time(), slot["current_operation_id"]))
        _event(conn, task_ref, slot["owner_epoch"], "accepted", payload={"native_session_id": native})
    return {"status": "ready", "owner_epoch": slot["owner_epoch"]}


def probe_environment():
    """Run the configured, bounded first-input capability check without a shell."""
    raw = os.environ.get("COCODB_OWNER_PROBE_COMMAND")
    if not raw:
        return False
    try:
        argv = json.loads(raw)
        if not isinstance(argv, list) or not argv or not all(isinstance(x, str) for x in argv):
            return False
        if not os.path.isabs(argv[0]):
            return False
        result = subprocess.run(argv, capture_output=True, timeout=10, check=False)
        return result.returncode == 0
    except (ValueError, OSError, subprocess.TimeoutExpired):
        return False


def stop(path, data, runner=subprocess.run):
    task_ref = task(data)
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    scope, reason = field(data, "scope"), field(data, "reason")
    if scope not in ("assignment", "owner") or reason not in ("ticket_ended", "operator_replace", "shutdown"):
        raise ValueError("invalid stop scope/reason")
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot:
            return {"status": "already_gone", "owner_epoch": None, "hapi_session_id": None}
        conn.execute("UPDATE owner_assignments SET state='ended' WHERE task_ref=? AND ticket_id=? AND assignment_id=?",
                     (task_ref, ticket_id, assignment_id))
        status = "detached"
        next_epoch = slot["owner_epoch"]
        if scope == "owner" and reason == "operator_replace":
            next_epoch = max(journal.current_epoch(conn, task_ref, "owner"), slot["owner_epoch"]) + 1
            conn.execute("UPDATE owner_slots SET status='replacing',owner_epoch=?,updated_at=? WHERE task_ref=?",
                         (next_epoch, time.time(), task_ref))
            conn.execute("UPDATE owner_instances SET ended_at=?,superseded_by_epoch=? WHERE task_ref=? AND owner_epoch=?",
                         (time.time(), next_epoch, task_ref, slot["owner_epoch"]))
            conn.execute("""UPDATE operations SET state='cancelled',finished_at=?,updated_at=?,
                last_error='owner replaced; external work may still be active' WHERE operation_id=?""",
                (time.time(), time.time(), slot["current_operation_id"]))
            status = "still_alive"
        receipt = {"status": status, "owner_epoch": next_epoch,
                   "hapi_session_id": slot["current_hapi_session_id"]}
    if status == "still_alive" and slot["current_hapi_session_id"]:
        executable = os.environ.get("COCODB_HAPI_RUNNER_CLI")
        if not executable:
            receipt["status"] = "unknown"
        else:
            try:
                completed = runner([executable, "runner", "stop-session", slot["current_hapi_session_id"]],
                                   capture_output=True, text=True, timeout=15, check=False)
                output = completed.stdout.lower()
                receipt["status"] = ("already_gone" if "already stopped" in output else
                                     "stopped" if "session stopped" in output else "unknown")
            except (OSError, subprocess.TimeoutExpired):
                receipt["status"] = "unknown"
    return receipt


def _launch_exit_detail(client, session_id):
    """Return a short terminal launch error, or None while HAPI may still retry."""
    endpoint = hapi.session_path(session_id)
    try:
        response = client.get(endpoint + "/messages")
        messages = response["messages"]
        if not isinstance(messages, list):
            return None
        single_exit = None
        for item in messages:
            if not isinstance(item, dict):
                continue
            content = item.get("content", {})
            if isinstance(content, str):
                try:
                    content = json.loads(content)
                except ValueError:
                    continue
            if not isinstance(content, dict):
                continue
            role = item.get("role") or content.get("role")
            if role != "agent":
                continue
            event = content.get("content", content) if isinstance(content, dict) else None
            if not isinstance(event, dict) or event.get("type") != "event":
                continue
            data = event.get("data")
            if not isinstance(data, dict) or data.get("type") != "message":
                continue
            message = data.get("message")
            if not isinstance(message, str) or "Process exited unexpectedly" not in message:
                continue
            if "3 times in a row" in message or "Dropping the queued message" in message:
                return message.replace("\n", " ")[:160]
            single_exit = message.replace("\n", " ")[:160]
        if single_exit is not None:
            info = client.get(endpoint)
            session = info.get("session", info)
            if isinstance(session, dict) and session.get("active") is False:
                return single_exit
    except (hapi.HapiError, ValueError, TypeError, KeyError, AttributeError):
        return None
    return None


def _reconcile_launch_exit(path, task_ref, client):
    with journal.connect(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot or slot["status"] != "provisioning" or slot["current_native_session_id"] is not None or \
                not slot["current_hapi_session_id"] or not slot["current_operation_id"]:
            return
        epoch, session, operation_id = (slot["owner_epoch"], slot["current_hapi_session_id"],
                                        slot["current_operation_id"])
    detail = _launch_exit_detail(client, session)
    if detail is None:
        return
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot or slot["owner_epoch"] != epoch or slot["status"] != "provisioning" or \
                slot["current_native_session_id"] is not None or \
                slot["current_hapi_session_id"] != session or slot["current_operation_id"] != operation_id:
            return
        now = time.time()
        conn.execute("UPDATE owner_slots SET status='unknown',updated_at=? WHERE task_ref=?", (now, task_ref))
        conn.execute("""UPDATE operations SET state='spawn_failed',last_error='owner_process_exited',
            updated_at=? WHERE operation_id=?""", (now, operation_id))
        _event(conn, task_ref, epoch, "failed", payload={"error_code": "owner_process_exited",
                                                    "detail": detail})


def inspect(path, data, client=None):
    task_ref = task(data)
    ticket_id = data.get("ticket_id")
    if ticket_id is not None:
        field(data, "ticket_id")
    with journal.connect(path) as schema_conn:
        try:
            schema_conn.execute("SELECT 1 FROM owner_slots LIMIT 1")
        except journal.sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                raise ValueError("schema_incompatible") from exc
            raise
    if client is not None:
        _reconcile_launch_exit(path, task_ref, client)
        reconcile_inputs(path, task_ref, client)
        with journal.connect(path) as pending_conn:
            pending_worker = [row[0] for row in pending_conn.execute(
                """SELECT operation_id FROM worker_outbox WHERE task_ref=?
                AND state IN ('pending','queued','unknown') ORDER BY rowid""",
                (task_ref,))]
        for operation_id in pending_worker:
            flush_worker(path, operation_id, client)
    cursor = data.get("since_event_id")
    with journal.connect(path) as conn:
        try:
            slot = _slot(conn, task_ref)
        except Exception as exc:
            if "no such table" in str(exc):
                raise ValueError("schema_incompatible") from exc
            raise
        if not slot:
            return {"status": "absent", "owner": None, "deliveries": [], "events": []}
        held = journal.root_held(conn, task_ref) or slot["status"] == "held"
        cursor_seq = 0
        if cursor:
            row = conn.execute("SELECT seq FROM owner_events WHERE event_id=? AND task_ref=?",
                               (cursor, task_ref)).fetchone()
            if not row:
                raise ValueError("unknown since_event_id")
            cursor_seq = row["seq"]
        delivery_sql = "SELECT input_id,local_id,state,source,source_event_id FROM owner_inputs WHERE task_ref=?"
        delivery_args = [task_ref]
        event_sql = "SELECT * FROM owner_events WHERE task_ref=? AND seq>?"
        event_args = [task_ref, cursor_seq]
        if ticket_id is not None:
            delivery_sql += " AND ticket_id=?"
            delivery_args.append(ticket_id)
            event_sql += """ AND (assignment_id IS NULL OR assignment_id IN
                (SELECT assignment_id FROM owner_assignments WHERE task_ref=? AND ticket_id=?))"""
            event_args.extend((task_ref, ticket_id))
        deliveries = [dict(r) for r in conn.execute(delivery_sql + " ORDER BY id", delivery_args)]
        events = [dict(r) for r in conn.execute(event_sql + " ORDER BY seq", event_args)]
        for event in events:
            event["payload"] = json.loads(event.pop("payload_json"))
        instance = conn.execute("""SELECT * FROM owner_instances
            WHERE task_ref=? AND owner_epoch=?""", (task_ref, slot["owner_epoch"])).fetchone()
        authenticated = bool(instance and slot["current_hapi_session_id"] and
            slot["current_native_session_id"] and instance["hapi_session_id"] == slot["current_hapi_session_id"] and
            instance["native_session_id"] == slot["current_native_session_id"] and
            instance["credential_hash"] and instance["environment_probe_passed"])
        status = ("held" if held else "unknown" if slot["status"] in ("unknown", "stopped", "replacing")
                  else "provisioning" if slot["status"] != "ready" or not authenticated
                  else "unknown" if client is None else "current")
        return {"status": status, "owner": dict(slot), "deliveries": deliveries, "events": events}


def flush_worker(path, operation_id, client=None):
    """Deliver one completed worker result to its own current Owner, idempotently."""
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM worker_outbox WHERE operation_id=?", (operation_id,)).fetchone()
        if row is None:
            return {"status": "absent"}
        row = dict(row)
        slot = _slot(conn, row["task_ref"])
        if row["state"] in ("stale_evidence", "invoked"):
            return {"status": row["state"], "local_id": row["local_id"]}
        if not slot or slot["owner_epoch"] != row["owner_epoch"] or \
                slot["current_hapi_session_id"] != row["target_hapi_session_id"]:
            with journal.transaction(path) as writer:
                writer.execute("UPDATE worker_outbox SET state='stale_evidence' WHERE operation_id=?",
                               (operation_id,))
            return {"status": "stale_evidence", "local_id": row["local_id"]}
        if journal.root_held(conn, row["task_ref"]) or slot["status"] != "ready":
            return {"status": "held", "local_id": row["local_id"]}
    client = client or hapi.Client()
    endpoint = hapi.session_path(row["target_hapi_session_id"])
    lookup = {"local_id": row["local_id"], "hapi_session_id": row["target_hapi_session_id"]}
    try:
        if row["state"] in ("queued", "unknown"):
            state = hapi.queued_state(client, lookup)
            status = "invoked" if state == "running" else "queued" if state == "delivering" else "unknown"
        else:
            response = client.post(endpoint + "/messages", {"text": row["payload_json"],
                                                           "localId": row["local_id"]})
            status = "queued" if isinstance(response, dict) and response.get("ok") is True else "failed"
    except hapi.HapiError as exc:
        status = "unknown" if exc.unknown else "failed"
    with journal.transaction(path) as conn:
        slot = _slot(conn, row["task_ref"])
        if slot["owner_epoch"] != row["owner_epoch"]:
            status = "stale_evidence"
        conn.execute("UPDATE worker_outbox SET state=?,delivered_at=? WHERE operation_id=?",
                     (status, time.time() if status == "invoked" else None, operation_id))
    return {"status": status, "local_id": row["local_id"]}


def _runner_marker(session):
    """Identify the HAPI process in the wrapper's ancestry without reading environ."""
    pid = os.getppid()
    for _ in range(12):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text().split()
            argv = [item.decode("utf-8", errors="replace") for item in
                    Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0") if item]
        except OSError:
            break
        runner = any(arg == "--started-by=runner" or
                     (arg == "--started-by" and i + 1 < len(argv) and argv[i + 1] == "runner")
                     for i, arg in enumerate(argv))
        session_match = any(arg in (f"--existing-session-id={session}", f"--hapi-session-id={session}") or
                            (arg in ("--existing-session-id", "--hapi-session-id") and
                             i + 1 < len(argv) and argv[i + 1] == session)
                            for i, arg in enumerate(argv))
        if runner and session_match:
            started = subprocess.run(["ps", "-p", str(pid), "-o", "lstart="],
                capture_output=True, text=True, timeout=2, check=False,
                env={**os.environ, "LC_ALL": "C", "TZ": "UTC"})
            return f"{pid}:{started.stdout.strip()}" if started.returncode == 0 and started.stdout.strip() else None
        parent = int(stat[3])
        if parent <= 1 or parent == pid:
            break
        pid = parent
    return None


def claim(path, data, runner_marker=None):
    """Wrapper-only one-time credential claim; never logs or persists the secret."""
    session = field(data, "hapi_session_id")
    if runner_marker is None and os.environ.get("HAPI_SESSION_ID") != session:
        raise ValueError("hapi_session_env_mismatch")
    marker = _runner_marker(session) if runner_marker is None else runner_marker
    if not marker:
        raise ValueError("hapi_runner_ancestry_missing")
    with journal.transaction(path) as conn:
        row = conn.execute("SELECT * FROM owner_instances WHERE hapi_session_id=?", (session,)).fetchone()
        if not row:
            return {"status": "direct"}
        slot = _slot(conn, row["task_ref"])
        if not slot or slot["owner_epoch"] != row["owner_epoch"] or \
                slot["current_hapi_session_id"] != session:
            raise ValueError("stale_owner")
        if not row["process_marker"] or row["process_marker"] != marker:
            raise ValueError("hapi_runner_marker_mismatch")
        if row["credential_hash"]:
            raise ValueError("credential_already_claimed")
        secret = os.urandom(32).hex()
        conn.execute("""UPDATE owner_instances SET credential_hash=?,credential_issued_at=?
            WHERE task_ref=? AND owner_epoch=?""",
            (hashlib.sha256(secret.encode()).hexdigest(), time.time(),
             row["task_ref"], row["owner_epoch"]))
        return {"status": "claimed", "task_ref": row["task_ref"],
                "owner_epoch": row["owner_epoch"], "credential": secret,
                "worktree": row["worktree"]}


WORKER_ACTIVE_STATES = frozenset({"delivering", "running", "spawning"})


def claim_worker(path, data, runner_marker=None):
    """Issue one worker secret through the host runner; persist only its hash."""
    # Only the runner plane may supply runner_marker; local callers must prove ancestry.
    session = field(data, "hapi_session_id")
    if runner_marker is None and os.environ.get("HAPI_SESSION_ID") != session:
        raise ValueError("hapi_session_env_mismatch")
    marker = _runner_marker(session) if runner_marker is None else runner_marker
    if not isinstance(marker, str) or not marker.strip():
        raise ValueError("hapi_runner_ancestry_missing")
    with journal.transaction(path) as conn:
        rows = conn.execute("SELECT * FROM operations WHERE hapi_session_id=? AND work_item_id!='owner'",
                            (session,)).fetchall()
        if not rows:
            # /spawn may still be publishing this session; managed wrappers retry this result.
            return {"status": "direct"}
        active = [row for row in rows if row["state"] in WORKER_ACTIVE_STATES]
        if len(active) != 1:
            raise ValueError("stale_worker")
        row = active[0]
        if row["worker_process_marker"] and row["worker_process_marker"] != marker:
            logging.getLogger(__name__).warning(
                "worker claim rejected: hapi_runner_marker_mismatch operation_id=%s",
                row["operation_id"])
            raise ValueError("hapi_runner_marker_mismatch")
        if row["worker_credential_hash"]:
            raise ValueError("credential_already_claimed")
        secret = os.urandom(32).hex()
        # The host-only runner attests the wrapper ancestry on first issuance.
        conn.execute("""UPDATE operations SET worker_credential_hash=?,
            worker_credential_issued_at=?,worker_process_marker=? WHERE operation_id=?""",
            (hashlib.sha256(secret.encode()).hexdigest(), time.time(), marker, row["operation_id"]))
        return {"status": "claimed", "operation_id": row["operation_id"],
                "task_ref": row["task_ref"], "work_item_id": row["work_item_id"],
                "owner_epoch": row["owner_epoch"], "credential": secret}


def require_worker(path, operation_id, credential=None, session=None):
    credential = credential or os.environ.get("COCODB_WORKER_CREDENTIAL")
    session = session or os.environ.get("HAPI_SESSION_ID")
    if not credential or not session:
        raise ValueError("worker_credential_required")
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
        if not row or row["work_item_id"] == "owner" or row["state"] not in WORKER_ACTIVE_STATES:
            raise ValueError("stale_worker")
        if row["hapi_session_id"] != session or not row["worker_credential_hash"] or not hmac.compare_digest(
                row["worker_credential_hash"], hashlib.sha256(credential.encode()).hexdigest()):
            raise ValueError("worker_credential_invalid")
        return {"kind": "worker", "operation_id": row["operation_id"], "task_ref": row["task_ref"],
                "work_item_id": row["work_item_id"], "owner_epoch": row["owner_epoch"],
                "hapi_session_id": session}


def require_owner(path, task_ref, action, credential=None, session=None, native=None,
                  expected_epoch=None, required_role="owner"):
    credential = credential or os.environ.get("COCODB_OWNER_CREDENTIAL")
    session = session or os.environ.get("HAPI_SESSION_ID")
    if not credential or not session:
        raise ValueError("owner_credential_required")
    with journal.connect(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot or slot["current_hapi_session_id"] != session or (expected_epoch is not None and
                slot["owner_epoch"] != expected_epoch):
            raise ValueError("stale_owner")
        instance = conn.execute("SELECT * FROM owner_instances WHERE task_ref=? AND owner_epoch=?",
                                (task_ref, slot["owner_epoch"])).fetchone()
        if not instance or instance["role"] != required_role or instance["hapi_session_id"] != session or \
                not instance["credential_hash"] or not hmac.compare_digest(
                instance["credential_hash"], hashlib.sha256(credential.encode()).hexdigest()):
            raise ValueError("owner_credential_invalid")
        environmental_epoch = os.environ.get("COCODB_OWNER_EPOCH")
        if environmental_epoch is not None and environmental_epoch != str(slot["owner_epoch"]):
            raise ValueError("stale_owner")
        if native and slot["current_native_session_id"] != native:
            raise ValueError("native_session_mismatch")
        allowed_status = ("ready", "held", "provisioning") if action in ("hook", "bind-native") else ("ready",)
        if slot["status"] not in allowed_status:
            raise ValueError("owner_not_ready")
        if action not in ("hook", "bind-native") and not slot["current_native_session_id"]:
            raise ValueError("owner_native_unbound")
        if journal.root_held(conn, task_ref) and action not in ("inspect", "bind-native", "hook"):
            raise ValueError("owner_held")
        return {"kind": "owner", "task_ref": task_ref, "owner_epoch": slot["owner_epoch"],
                "hapi_session_id": session, "native_session_id": slot["current_native_session_id"],
                "credential": credential}


def resume(path, task_ref, client=None):
    """Release and reconcile held Owner inputs using their original local IDs."""
    with journal.transaction(path) as conn:
        if journal.root_held(conn, task_ref):
            raise ValueError("continue requires released root hold")
        slot = _slot(conn, task_ref)
        if not slot:
            return {"status": "absent", "receipts": []}
        if slot["status"] == "held":
            state = "ready" if slot["current_native_session_id"] else "provisioning"
            conn.execute("UPDATE owner_slots SET status=?,updated_at=? WHERE task_ref=?",
                         (state, time.time(), task_ref))
        slot = dict(_slot(conn, task_ref))
        rows = [dict(row) for row in conn.execute("""SELECT * FROM owner_inputs WHERE task_ref=?
            AND owner_epoch=? AND state IN ('held','queued','unknown') ORDER BY id""",
            (task_ref, slot["owner_epoch"]))]
        outbox = [row[0] for row in conn.execute("SELECT operation_id FROM worker_outbox WHERE task_ref=? AND state IN ('pending','queued','unknown') ORDER BY rowid", (task_ref,))]
    if slot["status"] != "ready":
        return {"status": "unknown", "receipts": [_receipt(row) for row in rows]}
    client = client or hapi.Client()
    receipts = [_deliver_one(path, row, slot, client) for row in rows]
    worker = [flush_worker(path, operation_id, client) for operation_id in outbox]
    return {"status": "delivered", "receipts": receipts, "worker_receipts": worker}


def ingest(path, task_ref, source, source_event_id, text, client=None):
    """Route a known GitHub/HAPI event to its parent without SA reassessment."""
    if not TASK.fullmatch(task_ref) or source not in ("github", "hapi"):
        raise ValueError("invalid known input route")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("input text is required")
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot:
            return {"status": "unrelated"}
        held = journal.root_held(conn, task_ref) or slot["status"] == "held"
        item = {"input_id": source + ":" + source_event_id, "source": source,
                "source_event_id": source_event_id, "text": text,
                "payload_sha256": hashlib.sha256(text.encode()).hexdigest()}
        row = _input(conn, task_ref, slot["owner_epoch"], None, None, item, held)
        slot = dict(slot)
    if slot["status"] != "ready" or held:
        return {"status": "held" if held else "unknown", "receipt": _receipt(row)}
    receipt = _deliver_one(path, row, slot, client or hapi.Client())
    return {"status": receipt["state"], "receipt": receipt}


def require_if_managed(path, task_ref, action):
    with journal.connect(path, write=True) as conn:
        managed = _slot(conn, task_ref) is not None
    return require_owner(path, task_ref, action) if managed else None


REPORT_STATES = {"progress", "waiting", "ready", "blocked", "failed", "dropped"}


def record_report(path, task_ref, data, commit=True):
    """Project one confirmed Owner report to SA, keyed by its caller report ID."""
    if not isinstance(data, dict) or data.get("task_ref") != task_ref:
        raise ValueError("report task_ref mismatch")
    report_id = field(data, "report_id")
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    state, summary = field(data, "state"), field(data, "summary")
    if state not in REPORT_STATES:
        raise ValueError("invalid report state")
    question = data.get("question")
    if question is not None and (not isinstance(question, str) or not question.strip()):
        raise ValueError("invalid report question")
    actor = require_owner(path, task_ref, "report")
    payload = {"report_id": report_id, "state": state, "summary": summary}
    for key in ("question", "askedBy", "answers"):
        if key in data:
            payload[key] = data[key]
    with journal.transaction(path) as conn:
        journal.require_caller(conn, actor, task_ref)
        assignment = conn.execute("""SELECT 1 FROM owner_assignments WHERE task_ref=?
            AND ticket_id=? AND assignment_id=? AND owner_epoch=? AND state!='ended'""",
            (task_ref, ticket_id, assignment_id, actor["owner_epoch"])).fetchone()
        if not assignment:
            raise ValueError("report assignment not active")
        for row in conn.execute("SELECT event_id,assignment_id,payload_json FROM owner_events WHERE task_ref=? AND kind='report'",
                                (task_ref,)):
            previous = json.loads(row["payload_json"])
            if previous.get("report_id") == report_id:
                if row["assignment_id"] != assignment_id or previous != payload:
                    raise ValueError("report identity conflict")
                return {"status": "recorded", "event_id": row["event_id"]}
        if not commit:
            return {"status": "validated"}
        event_id = _event(conn, task_ref, actor["owner_epoch"], "report",
                          assignment_id=assignment_id, payload=payload)
        if question:
            attention = dict(payload, question=question, askedBy=data.get("askedBy") or "owner")
            _event(conn, task_ref, actor["owner_epoch"], "attention",
                   assignment_id=assignment_id, payload=attention)
        conn.execute("UPDATE owner_assignments SET last_report_event_id=? WHERE assignment_id=?",
                     (event_id, assignment_id))
        return {"status": "recorded", "event_id": event_id}


def _turn_finished(client, session_id, local_id):
    endpoint = hapi.session_path(session_id)
    details = client.get(endpoint)
    session = details.get("session", details)
    if not isinstance(session, dict) or session.get("thinking") is not False:
        return False
    messages = client.get(endpoint + "/messages").get("messages", [])
    started_seq = None
    for item in sorted(messages, key=lambda value: value.get("seq", 0)):
        if item.get("localId") == local_id:
            started_seq = item.get("seq")
        if started_seq is None or item.get("seq", 0) <= started_seq:
            continue
        content = item.get("content")
        if isinstance(content, str):
            try:
                content = json.loads(content)
            except ValueError:
                continue
        if isinstance(content, dict):
            content = content.get("content", content)
            if isinstance(content, dict) and content.get("type") in ("output", "event"):
                content = content.get("data", content)
        if isinstance(content, dict) and content.get("type") in ("result", "ready"):
            return True
    return False


def reconcile_inputs(path, task_ref, client):
    with journal.connect(path) as conn:
        slot = _slot(conn, task_ref)
        if not slot or not slot["current_hapi_session_id"]:
            return
        rows = [dict(row) for row in conn.execute("""SELECT * FROM owner_inputs WHERE task_ref=?
            AND owner_epoch=? AND state IN ('queued','unknown','invoked') ORDER BY id""",
            (task_ref, slot["owner_epoch"]))]
        slot = dict(slot)
    for row in rows:
        try:
            state = row["state"]
            if state in ("queued", "unknown"):
                observed = hapi.queued_state(client, {"hapi_session_id": slot["current_hapi_session_id"],
                                                      "local_id": row["local_id"]})
                state = "invoked" if observed == "running" else \
                        "queued" if observed == "delivering" else "unknown"
            if state == "invoked" and _turn_finished(client, slot["current_hapi_session_id"],
                                                       row["local_id"]):
                state = "turn_ended"
        except (hapi.HapiError, ValueError, KeyError, TypeError):
            continue
        if state != row["state"]:
            with journal.transaction(path) as conn:
                current = _slot(conn, task_ref)
                if current["owner_epoch"] != row["owner_epoch"]:
                    continue
                conn.execute("""UPDATE owner_inputs SET state=?,invoked_at=CASE WHEN ? IN
                    ('invoked','turn_ended') THEN COALESCE(invoked_at,?) ELSE invoked_at END,
                    finished_at=CASE WHEN ?='turn_ended' THEN ? ELSE finished_at END WHERE id=?""",
                    (state, state, time.time(), state, time.time(), row["id"]))
                _event(conn, task_ref, row["owner_epoch"],
                       "turn_ended" if state == "turn_ended" else "invoked" if state == "invoked"
                       else "accepted", row["input_id"], row["assignment_id"],
                       {"state": state, "local_id": row["local_id"]})
