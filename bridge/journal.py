"""SQLite journal and a conservative managed-session recovery index."""

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (journal_id TEXT PRIMARY KEY, created_at TEXT NOT NULL, force_reason TEXT);
CREATE TABLE IF NOT EXISTS sa_sessions (
    hapi_base TEXT NOT NULL, tag TEXT NOT NULL, hapi_session_id TEXT NOT NULL,
    role TEXT NOT NULL, PRIMARY KEY(hapi_base, tag)
);
CREATE TABLE IF NOT EXISTS bindings (
    session_id TEXT PRIMARY KEY, task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK(mode IN ('direct','managed','linked_history')),
    owner_epoch INTEGER NOT NULL, bound_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS holds (
    task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL,
    held INTEGER NOT NULL CHECK(held IN (0,1)), control_seq INTEGER NOT NULL,
    applied_at REAL NOT NULL, source_event_id TEXT NOT NULL,
    PRIMARY KEY(task_ref, work_item_id)
);
CREATE TABLE IF NOT EXISTS control_events (
    task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL, source_event_id TEXT NOT NULL,
    PRIMARY KEY(task_ref, work_item_id, source_event_id)
);
CREATE TABLE IF NOT EXISTS command_cursors (
    repo TEXT NOT NULL, issue INTEGER NOT NULL, comment_id INTEGER NOT NULL,
    PRIMARY KEY(repo, issue)
);
CREATE TABLE IF NOT EXISTS project_pending (
    repo TEXT NOT NULL, issue INTEGER NOT NULL, error TEXT,
    PRIMARY KEY(repo, issue)
);
CREATE TABLE IF NOT EXISTS stale_issues (
    repo TEXT NOT NULL, issue INTEGER NOT NULL, human_comment_id INTEGER NOT NULL,
    PRIMARY KEY(repo, issue)
);
CREATE TABLE IF NOT EXISTS held_inputs (
    id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL,
    task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL, received_at REAL NOT NULL,
    hook_event TEXT NOT NULL, prompt_sha256 TEXT NOT NULL, prompt_text TEXT NOT NULL,
    control_seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS messages_out (
    repo TEXT NOT NULL, issue INTEGER NOT NULL, seq INTEGER NOT NULL,
    role TEXT NOT NULL, kind TEXT NOT NULL, op TEXT NOT NULL,
    body_sha TEXT NOT NULL, comment_id TEXT, created_at REAL NOT NULL,
    PRIMARY KEY(repo, issue, seq)
);
CREATE TABLE IF NOT EXISTS work_items (
    task_ref TEXT NOT NULL, work_item_id TEXT, logical_key TEXT NOT NULL,
    issue_number INTEGER, issue_node_id TEXT, title TEXT NOT NULL,
    created_at REAL NOT NULL, evidence_refs TEXT,
    PRIMARY KEY(task_ref, logical_key)
);
CREATE TABLE IF NOT EXISTS scan_state (
    id INTEGER PRIMARY KEY, completed INTEGER NOT NULL, cursor INTEGER NOT NULL,
    calls INTEGER NOT NULL, at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS usage_wakes (
    session_id TEXT PRIMARY KEY, woken_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS unsigned_comments (
    repo TEXT NOT NULL, issue INTEGER NOT NULL, findings TEXT NOT NULL,
    audited_at REAL NOT NULL, PRIMARY KEY(repo, issue)
);
CREATE TABLE IF NOT EXISTS project_fields (
    org TEXT NOT NULL, project INTEGER NOT NULL, field_name TEXT NOT NULL,
    field_id TEXT NOT NULL, PRIMARY KEY(org, project, field_name)
);
CREATE TABLE IF NOT EXISTS operations (
    operation_id TEXT PRIMARY KEY, slot_id TEXT NOT NULL,
    task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL,
    attempt_no INTEGER NOT NULL, parent_operation_id TEXT,
    state TEXT NOT NULL, request_fingerprint TEXT NOT NULL,
    machine_id TEXT NOT NULL, hapi_session_id TEXT, native_session_id TEXT,
    local_id TEXT, hapi_url TEXT, last_error TEXT,
    created_at REAL NOT NULL, updated_at REAL NOT NULL,
    outcome TEXT, result_summary_sha TEXT, evidence_refs TEXT, finished_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_operation ON operations(slot_id)
    WHERE state IN ('intent','spawning','spawn_unknown','delivering',
                    'delivery_unknown','running','cancel_requested','cancel_unknown');
"""

def journal_path():
    value = os.environ.get("COCODB_JOURNAL")
    if not value:
        raise ValueError("COCODB_JOURNAL is required")
    return Path(value)

def marker(path, session_id):
    return Path(str(path) + ".managed") / hashlib.sha256(session_id.encode()).hexdigest()

def was_managed(path, session_id):
    return marker(path, session_id).exists()

def connect(path, write=False, writable=False):
    if write:
        conn = sqlite3.connect(str(path), timeout=5)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript("BEGIN IMMEDIATE;" + SCHEMA + "COMMIT;")
        for table, columns in {
            "operations": {"outcome": "TEXT", "result_summary_sha": "TEXT",
                           "evidence_refs": "TEXT", "finished_at": "REAL"},
            "held_inputs": {"delivered_at": "REAL", "delivery_ref": "TEXT"},
        }.items():
            existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
            for name, kind in columns.items():
                if name not in existing:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")
        # 旧库的唯一索引不含取消中的状态，需重建才会生效。
        index = conn.execute("SELECT sql FROM sqlite_master WHERE name='one_live_operation'").fetchone()
        if index and "cancel_requested" not in (index[0] or ""):
            conn.execute("DROP INDEX IF EXISTS one_live_operation")
            conn.executescript(SCHEMA[SCHEMA.index("CREATE UNIQUE INDEX"):])
    else:
        mode = "rw" if writable else "ro"
        conn = sqlite3.connect(f"file:{path}?mode={mode}", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn
@contextmanager
def transaction(path):
    with connect(path, write=True) as conn:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
def bind(path, session_id, task_ref, work_item_id, mode, owner_epoch):
    if mode not in ("direct", "managed", "linked_history"):
        raise ValueError("invalid mode")
    mark = marker(path, session_id)
    if mode == "managed":
        mark.parent.mkdir(parents=True, exist_ok=True)
        mark.touch()
    with transaction(path) as conn:
        conn.execute("""INSERT INTO bindings VALUES (?,?,?,?,?,?)
            ON CONFLICT(session_id) DO UPDATE SET task_ref=excluded.task_ref,
            work_item_id=excluded.work_item_id, mode=excluded.mode,
            owner_epoch=excluded.owner_epoch, bound_at=excluded.bound_at""",
            (session_id, task_ref, work_item_id, mode, owner_epoch, time.time()))
    if mode != "managed":
        mark.unlink(missing_ok=True)
def unbind(path, session_id):
    with transaction(path) as conn:
        conn.execute("DELETE FROM bindings WHERE session_id=?", (session_id,))
    marker(path, session_id).unlink(missing_ok=True)
def set_hold(path, task_ref, work_item_id, held, control_seq, source_event_id):
    with transaction(path) as conn:
        if conn.execute("SELECT 1 FROM control_events WHERE task_ref=? AND work_item_id=? "
                        "AND source_event_id=?", (task_ref, work_item_id, source_event_id)).fetchone():
            return False
        row = conn.execute("SELECT held,control_seq,source_event_id FROM holds "
                           "WHERE task_ref=? AND work_item_id=?",
                           (task_ref, work_item_id)).fetchone()
        if row and control_seq <= row["control_seq"]:
            if (control_seq == row["control_seq"] and held == bool(row["held"])
                    and source_event_id == row["source_event_id"]):
                return False
            raise ValueError("stale or conflicting control_seq")
        conn.execute("""INSERT INTO holds VALUES (?,?,?,?,?,?)
            ON CONFLICT(task_ref,work_item_id) DO UPDATE SET
            held=excluded.held, control_seq=excluded.control_seq,
            applied_at=excluded.applied_at, source_event_id=excluded.source_event_id""",
            (task_ref, work_item_id, int(held), control_seq, time.time(), source_event_id))
        conn.execute("INSERT INTO control_events VALUES (?,?,?)",
                     (task_ref, work_item_id, source_event_id))
    return True
def binding_and_hold(conn, session_id):
    binding = conn.execute("SELECT * FROM bindings WHERE session_id=?", (session_id,)).fetchone()
    if not binding or binding["mode"] != "managed":
        return binding, None
    hold = conn.execute("SELECT * FROM holds WHERE task_ref=? AND work_item_id=?",
                        (binding["task_ref"], binding["work_item_id"])).fetchone()
    return binding, hold
def record_input(conn, binding, event, prompt, control_seq):
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        current_binding, current_hold = binding_and_hold(conn, binding["session_id"])
        if not current_binding or not current_hold or not current_hold["held"]:
            return None
        control_seq = current_hold["control_seq"]
        cursor = conn.execute("""INSERT INTO held_inputs
            (session_id,task_ref,work_item_id,received_at,hook_event,prompt_sha256,prompt_text,control_seq)
            VALUES (?,?,?,?,?,?,?,?)""",
            (binding["session_id"], binding["task_ref"], binding["work_item_id"],
             time.time(), event, hashlib.sha256(prompt.encode()).hexdigest(), prompt,
             control_seq))
    return cursor.lastrowid

LIVE_STATES = ("intent", "spawning", "spawn_unknown", "delivering",
               "delivery_unknown", "running")
# 取消是两阶段：请求后仍占用名额，确认原执行停止才算终态。
CANCEL_STATES = ("cancel_requested", "cancel_unknown")
RESULT_STATES = {"interrupted": "cancelled", "error": "failed",
                 "finished_no_report": "completed", "result_received": "completed"}
TERMINAL_STATES = ("completed", "failed", "cancelled", "spawn_failed", "delivery_failed")
def finish_operation(path, operation_id, outcome=None, summary=None, evidence_refs=(), reason=None):
    if outcome is not None and outcome not in RESULT_STATES:
        raise ValueError("invalid outcome")
    with transaction(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
        if row is None:
            raise ValueError("unknown operation_id")
        if row["state"] in TERMINAL_STATES:
            if outcome and row["outcome"] == outcome:
                return dict(row)
            raise ValueError("operation already terminal")
        if row["state"] not in LIVE_STATES + CANCEL_STATES:
            raise ValueError("operation is not live")
        if outcome is None and not reason:
            raise ValueError("cancel reason is required")
        state = RESULT_STATES[outcome] if outcome else "cancelled"
        digest = hashlib.sha256(summary.encode()).hexdigest() if summary is not None else None
        refs = json.dumps(list(evidence_refs), ensure_ascii=False)
        now = time.time()
        conn.execute("""UPDATE operations SET state=?, outcome=?, result_summary_sha=?,
            evidence_refs=?, finished_at=?, updated_at=?, last_error=? WHERE operation_id=?""",
            (state, outcome, digest, refs, now, now,
             f"{reason}; 原生会话可能仍在运行" if outcome is None else None, operation_id))
        return dict(conn.execute("SELECT * FROM operations WHERE operation_id=?",
                                 (operation_id,)).fetchone())
def pending_inputs(path, task_ref, work_item_id):
    with connect(path, write=True) as conn:
        hold = conn.execute("SELECT held FROM holds WHERE task_ref=? AND work_item_id=?",
                            (task_ref, work_item_id)).fetchone()
        if not hold or hold["held"]:
            raise ValueError("continue requires released hold")
        return [dict(row) for row in conn.execute("""SELECT * FROM held_inputs
            WHERE task_ref=? AND work_item_id=? AND delivered_at IS NULL ORDER BY id""",
            (task_ref, work_item_id))]
def mark_delivered(path, ids, delivery_ref):
    if not ids:
        return
    with transaction(path) as conn:
        conn.executemany("""UPDATE held_inputs SET delivered_at=?, delivery_ref=?
            WHERE id=? AND delivered_at IS NULL""",
            [(time.time(), delivery_ref, item_id) for item_id in ids])
def operation(path, operation_id):
    with connect(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
    if row is None:
        raise ValueError("unknown operation_id")
    return dict(row)
def start_operation(path, values, parent_operation_id=None, adopt=False):
    """Atomically attach to a live slot or persist a new spawn intent."""
    with transaction(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE slot_id=? AND state IN "
                           "('intent','spawning','spawn_unknown','delivering',"
                           "'delivery_unknown','running','cancel_requested',"
                           "'cancel_unknown')", (values["slot_id"],)).fetchone()
        if row:
            if parent_operation_id or adopt:
                raise ValueError("slot already has a live operation")
            return dict(row), False
        previous = conn.execute("SELECT * FROM operations WHERE slot_id=? "
                                "ORDER BY attempt_no DESC LIMIT 1", (values["slot_id"],)).fetchone()
        if row is None and previous and previous["state"] in CANCEL_STATES:
            # 取消未确认的 attempt 仍占名额：不得以新 attempt 顶替。
            raise ValueError("previous attempt cancel is unconfirmed")
        if parent_operation_id:
            if not previous or previous["operation_id"] != parent_operation_id:
                raise ValueError("retry requires the latest terminal operation")
        elif previous:
            if not adopt:
                raise ValueError("terminal slot requires explicit retry")
            parent_operation_id = previous["operation_id"]
        now = time.time()
        conn.execute("""INSERT INTO operations
            (operation_id,slot_id,task_ref,work_item_id,attempt_no,parent_operation_id,
             state,request_fingerprint,machine_id,local_id,created_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (values["operation_id"], values["slot_id"], values["task_ref"],
             values["work_item_id"], 1 if not previous else previous["attempt_no"] + 1,
             parent_operation_id, "intent", values["request_fingerprint"],
             values["machine_id"], values["local_id"], now, now))
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?",
                           (values["operation_id"],)).fetchone()
        return dict(row), True
def update_operation(path, operation_id, state=None, **fields):
    allowed = {"hapi_session_id", "native_session_id", "local_id", "hapi_url", "last_error"}
    if set(fields) - allowed:
        raise ValueError("invalid operation field")
    if state is not None:
        fields["state"] = state
    fields["updated_at"] = time.time()
    columns = ",".join(f"{name}=?" for name in fields)
    with transaction(path) as conn:
        conn.execute(f"UPDATE operations SET {columns} WHERE operation_id=?",
                     (*fields.values(), operation_id))
