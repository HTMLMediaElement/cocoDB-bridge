"""Durable exponential backoff and explicit-reset circuit breakers."""

import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time

from bridge import journal


def _number(name, default, minimum, maximum):
    try:
        value = float(os.environ.get(name, default))
        if not math.isfinite(value):
            raise ValueError
        return min(maximum, max(minimum, value))
    except (TypeError, ValueError, OverflowError):
        return default


def _config():
    base = _number("COCODB_BREAKER_BASE_SECONDS", 5.0, 0.01, 3600.0)
    maximum = max(base, _number("COCODB_BREAKER_MAX_SECONDS", 300.0, 0.01, 86400.0))
    threshold = int(_number("COCODB_BREAKER_THRESHOLD", 5, 1, 1000))
    window = _number("COCODB_BREAKER_RESET_WINDOW_SECONDS", 900.0, 0.01, 604800.0)
    return base, maximum, threshold, window


def _state(row, now):
    delay = max(0.0, (row["backoff_until"] or 0) - now) if row else 0.0
    return {"state": "open" if row and row["tripped_at"] is not None else
            "backoff" if delay else "closed",
            "consecutive_failures": row["consecutive_failures"] if row else 0,
            "retry_after": delay, "last_reason": row["last_reason"] if row else None,
            "tripped_at": row["tripped_at"] if row else None}


def check(path, scope, subject_key, now=None):
    now = time.time() if now is None else now
    if not Path(path).exists():
        return _state(None, now)
    try:
        with journal.connect(path) as conn:
            row = conn.execute("SELECT * FROM circuit_breakers WHERE scope=? AND subject_key=?",
                               (scope, subject_key)).fetchone()
    except sqlite3.OperationalError as exc:
        if str(exc) != "no such table: circuit_breakers":
            raise
        row = None  # The dispatch transaction migrates an older journal before spawn.
    return _state(row, now)


def record_failure(path, scope, subject_key, task_ref, reason, now=None):
    now = time.time() if now is None else now
    base, maximum, threshold, window = _config()
    with journal.transaction(path) as conn:
        row = conn.execute("SELECT * FROM circuit_breakers WHERE scope=? AND subject_key=?",
                           (scope, subject_key)).fetchone()
        if row and row["tripped_at"] is not None:
            return dict(_state(row, now), just_tripped=False)
        reset = not row or row["last_failure_at"] is None or now - row["last_failure_at"] > window
        failures = 1 if reset else row["consecutive_failures"] + 1
        first = now if reset else row["first_failure_at"]
        delay = min(maximum, base * 2 ** min(failures - 1, 30))
        tripped = now if failures >= threshold else None
        conn.execute("""INSERT INTO circuit_breakers
            (scope,subject_key,task_ref,consecutive_failures,first_failure_at,last_failure_at,
             backoff_until,tripped_at,last_reason) VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT(scope,subject_key) DO UPDATE SET
            task_ref=excluded.task_ref,consecutive_failures=excluded.consecutive_failures,
            first_failure_at=excluded.first_failure_at,last_failure_at=excluded.last_failure_at,
            backoff_until=excluded.backoff_until,tripped_at=excluded.tripped_at,
            last_reason=excluded.last_reason,
            alerted_at=COALESCE(circuit_breakers.alerted_at, excluded.alerted_at)""",
            (scope, subject_key, task_ref, failures, first, now, now + delay, tripped, str(reason)))
        row = conn.execute("SELECT * FROM circuit_breakers WHERE scope=? AND subject_key=?",
                           (scope, subject_key)).fetchone()
        return dict(_state(row, now), just_tripped=tripped is not None)


def record_success(path, scope, subject_key):
    with journal.transaction(path) as conn:
        conn.execute("DELETE FROM circuit_breakers WHERE scope=? AND subject_key=?", (scope, subject_key))


def reset_task(path, task_ref, scope=None):
    with journal.transaction(path) as conn:
        if scope is None:
            conn.execute("DELETE FROM circuit_breakers WHERE task_ref=?", (task_ref,))
        else:
            conn.execute("DELETE FROM circuit_breakers WHERE task_ref=? AND scope=?", (task_ref, scope))


def mark_alerted(path, scope, subject_key, now=None):
    with journal.transaction(path) as conn:
        return conn.execute("UPDATE circuit_breakers SET alerted_at=? WHERE scope=? AND subject_key=? "
                            "AND alerted_at IS NULL",
                            (time.time() if now is None else now, scope, subject_key)).rowcount == 1


def alert_trip(path, scope, subject_key, task_ref, slot_role, owner_epoch, failures, reason, session_id=None):
    """Persist and log one alert; an unavailable notification service cannot undo it."""
    from bridge import message, owner
    try:
        if not mark_alerted(path, scope, subject_key):
            return
        payload = dict(scope=scope, subject_key=subject_key, slot_role=slot_role,
                       owner_epoch=owner_epoch, consecutive_failures=failures,
                       reason=reason, session_id=session_id)
        with journal.transaction(path) as conn:
            owner._event(conn, task_ref, owner_epoch, "circuit_breaker_tripped", payload=payload)
        print("cocodb-bridge: circuit_breaker_tripped " + json.dumps(
            dict(task_ref=task_ref, **payload), ensure_ascii=False), file=sys.stderr)
        match = re.fullmatch(r"([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)#([1-9][0-9]*)", task_ref)
        if match and os.environ.get("COCODB_HMAC_KEY_FILE") and os.environ.get("COCODB_GH"):
            def bounded_runner(*args, **kwargs):
                return subprocess.run(*args, **dict(kwargs, timeout=2))
            # Operational metadata only; raw upstream errors can contain credentials.
            body = (f"cocoDB-bot: circuit breaker opened for {scope} after {failures} consecutive failures. "
                    f"Owner slot {slot_role} held. Inspect the journal, correct the failure, then continue or replace the Owner.")
            tripped_at = check(path, scope, subject_key)["tripped_at"]
            alert_id = hashlib.sha256(f"{scope}:{subject_key}:{tripped_at}".encode()).hexdigest()[:24]
            message.send(path, match[1], int(match[2]), "control", "brief", body,
                         op="circuit-breaker:" + alert_id, runner=bounded_runner,
                         sender=lambda repo, issue, signed: message.gh_send(repo, issue, signed, runner=bounded_runner))
    except Exception:
        pass


def trip_owner(path, scope, subject_key, task_ref, slot_role, owner_epoch, state, reason, session_id=None):
    """Fence only the failing epoch before attempting any external notification."""
    from bridge import owner
    with journal.transaction(path) as conn:
        table = journal.slot_table(slot_role)
        slot = conn.execute(f"SELECT * FROM {table} WHERE task_ref=?", (task_ref,)).fetchone()
        if slot and slot["owner_epoch"] == owner_epoch:
            conn.execute(f"UPDATE {table} SET status=?,updated_at=? WHERE task_ref=? AND owner_epoch=?",
                         ("held" if slot["status"] in ("ready", "held", "provisioning") else "unknown",
                          time.time(), task_ref, owner_epoch))
            session_id = session_id or slot["current_hapi_session_id"]
    alert_trip(path, scope, subject_key, task_ref, slot_role, owner_epoch,
               state["consecutive_failures"], reason, session_id)
    if scope.startswith("owner_hook:") and session_id and os.environ.get("COCODB_HAPI_RUNNER_CLI"):
        try:
            def bounded_stop(*args, **kwargs):
                return subprocess.run(*args, **dict(kwargs, timeout=2))
            owner._stop_session(session_id, runner=bounded_stop)
        except Exception:
            pass


def dispatch_guard(path, task_ref, work_item_id):
    state = check(path, "worker_dispatch", f"{task_ref}:{work_item_id}")
    if state["state"] == "open":
        raise ValueError("dispatch_circuit_open")
    if state["state"] == "backoff":
        raise ValueError("dispatch_backoff_active")


def dispatch_result(path, task_ref, work_item_id, op, caller=None):
    subject = f"{task_ref}:{work_item_id}"
    if op["state"] in ("running", "delivering", "completed"):
        record_success(path, "worker_dispatch", subject)
    elif op["state"] in ("spawn_failed", "delivery_failed"):
        reason = op.get("last_error") or op["state"]
        state = record_failure(path, "worker_dispatch", subject, task_ref, reason)
        if state["just_tripped"]:
            role = (caller or {}).get("slot_role", op.get("caller_slot_role") or "owner")
            with journal.connect(path) as conn:
                slot = conn.execute(f"SELECT * FROM {journal.slot_table(role)} WHERE task_ref=?", (task_ref,)).fetchone()
            epoch = (caller or {}).get("owner_epoch") or (slot["owner_epoch"] if slot else op.get("owner_epoch") or 0)
            trip_owner(path, "worker_dispatch", subject, task_ref, role, epoch, state, reason,
                       (caller or {}).get("hapi_session_id"))
    return op
