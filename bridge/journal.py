"""SQLite journal and a conservative managed-session recovery index."""

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import sqlite3
import socket
import subprocess
import time
import uuid

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (journal_id TEXT PRIMARY KEY, created_at TEXT NOT NULL, force_reason TEXT);
CREATE TABLE IF NOT EXISTS task_lifecycle (
    task_ref TEXT PRIMARY KEY, terminal_state TEXT,
    terminal_at REAL, terminal_source TEXT,
    github_state TEXT, verified_at REAL, verification_error TEXT
);
CREATE TABLE IF NOT EXISTS sa_sessions (
    hapi_base TEXT NOT NULL, tag TEXT NOT NULL, hapi_session_id TEXT NOT NULL,
    role TEXT NOT NULL, PRIMARY KEY(hapi_base, tag)
);
CREATE TABLE IF NOT EXISTS bindings (
    session_id TEXT PRIMARY KEY, task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK(mode IN ('direct','managed','linked_history')),
    owner_epoch INTEGER NOT NULL, bound_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS owner_epochs (
    task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL, owner_epoch INTEGER NOT NULL,
    PRIMARY KEY(task_ref, work_item_id)
);
CREATE TABLE IF NOT EXISTS owner_slots (
    task_ref TEXT PRIMARY KEY, owner_epoch INTEGER NOT NULL DEFAULT 0,
    current_hapi_session_id TEXT, current_native_session_id TEXT,
    current_operation_id TEXT, status TEXT NOT NULL CHECK(status IN
    ('provisioning','ready','held','replacing','unknown','stopped')),
    updated_at REAL NOT NULL, previous_session_id TEXT
);
CREATE TABLE IF NOT EXISTS owner_instances (
    task_ref TEXT NOT NULL, owner_epoch INTEGER NOT NULL,
    hapi_session_id TEXT UNIQUE, native_session_id TEXT UNIQUE,
    operation_id TEXT NOT NULL, started_at REAL NOT NULL, ended_at REAL,
    superseded_by_epoch INTEGER, role TEXT NOT NULL DEFAULT 'owner',
    credential_hash TEXT, credential_issued_at REAL, process_marker TEXT,
    migration_id TEXT, environment_probe_passed INTEGER NOT NULL DEFAULT 0,
    worktree TEXT,
    PRIMARY KEY(task_ref,owner_epoch)
);
CREATE TABLE IF NOT EXISTS owner_assignments (
    ticket_id TEXT NOT NULL, assignment_id TEXT PRIMARY KEY, task_ref TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL, state TEXT NOT NULL CHECK(state IN
    ('authorized','active','waiting','ended')), last_report_event_id TEXT,
    UNIQUE(ticket_id,assignment_id)
);
CREATE TABLE IF NOT EXISTS owner_inputs (
    id INTEGER PRIMARY KEY, task_ref TEXT NOT NULL, owner_epoch INTEGER NOT NULL,
    ticket_id TEXT, assignment_id TEXT, input_id TEXT NOT NULL,
    source TEXT NOT NULL, source_event_id TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL, text TEXT NOT NULL, local_id TEXT UNIQUE,
    state TEXT NOT NULL CHECK(state IN
    ('accepted','queued','invoked','turn_ended','held','unknown','failed')),
    received_at REAL NOT NULL, invoked_at REAL, finished_at REAL,
    UNIQUE(task_ref,source,source_event_id), UNIQUE(task_ref,input_id)
);
CREATE TABLE IF NOT EXISTS owner_events (
    event_id TEXT PRIMARY KEY, task_ref TEXT NOT NULL, owner_epoch INTEGER NOT NULL,
    kind TEXT NOT NULL, input_id TEXT, assignment_id TEXT,
    payload_json TEXT NOT NULL, created_at REAL NOT NULL, seq INTEGER
);
CREATE TABLE IF NOT EXISTS owner_admission_intents (
    task_ref TEXT NOT NULL, slot_role TEXT NOT NULL, ticket_id TEXT NOT NULL,
    assignment_id TEXT NOT NULL, input_id TEXT NOT NULL,
    request_sha256 TEXT NOT NULL, start_json TEXT NOT NULL,
    mode TEXT NOT NULL, pool TEXT NOT NULL, state TEXT NOT NULL, reason TEXT,
    operation_id TEXT,
    queued_at REAL NOT NULL, lease_until REAL, claim_version INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL,
    PRIMARY KEY(task_ref, slot_role, ticket_id, assignment_id, input_id)
);
CREATE TABLE IF NOT EXISTS owner_control_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE NOT NULL,
    scope TEXT NOT NULL CHECK(scope IN ('task','pool','assignment')), kind TEXT NOT NULL,
    task_ref TEXT, pool TEXT, assignment_id TEXT, input_id TEXT,
    owner_epoch INTEGER, control_seq INTEGER, reason TEXT, created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS owner_control_events_task ON owner_control_events(task_ref,seq);
CREATE INDEX IF NOT EXISTS owner_control_events_pool ON owner_control_events(pool,seq);
CREATE TABLE IF NOT EXISTS worker_outbox (
    operation_id TEXT PRIMARY KEY, task_ref TEXT NOT NULL,
    owner_epoch INTEGER, target_hapi_session_id TEXT, local_id TEXT UNIQUE,
    state TEXT NOT NULL, delivered_at REAL, payload_json TEXT
);
CREATE TABLE IF NOT EXISTS circuit_breakers (
    scope TEXT NOT NULL, subject_key TEXT NOT NULL, task_ref TEXT NOT NULL,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    first_failure_at REAL, last_failure_at REAL, backoff_until REAL, tripped_at REAL,
    last_reason TEXT, alerted_at REAL, PRIMARY KEY(scope, subject_key)
);
CREATE INDEX IF NOT EXISTS circuit_breakers_task ON circuit_breakers(task_ref, tripped_at);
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
CREATE TABLE IF NOT EXISTS command_steps (
    task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL, source_event_id TEXT NOT NULL,
    step TEXT NOT NULL, PRIMARY KEY(task_ref, work_item_id, source_event_id, step)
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
    outcome TEXT, result_summary_sha TEXT, evidence_refs TEXT, finished_at REAL,
    owner_epoch INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_operation ON operations(slot_id)
    WHERE state IN ('intent','spawning','spawn_unknown','delivering',
                    'delivery_unknown','running');
CREATE TABLE IF NOT EXISTS context_handoffs (
    slot_id TEXT NOT NULL, generation INTEGER NOT NULL,
    operation_id TEXT NOT NULL UNIQUE, task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL,
    kind TEXT NOT NULL, old_hapi_session_id TEXT NOT NULL, old_native_session_id TEXT,
    message_id TEXT NOT NULL, model TEXT NOT NULL, context_tokens INTEGER NOT NULL,
    threshold INTEGER NOT NULL, consecutive INTEGER NOT NULL,
    status TEXT NOT NULL, reason TEXT NOT NULL, handoff_json TEXT, request_json TEXT,
    successor_operation_id TEXT UNIQUE, receipt_comment_id TEXT,
    created_at REAL NOT NULL, updated_at REAL NOT NULL,
    PRIMARY KEY(slot_id,generation)
);
CREATE INDEX IF NOT EXISTS context_handoffs_native ON context_handoffs(old_native_session_id);
CREATE INDEX IF NOT EXISTS context_handoffs_hapi ON context_handoffs(old_hapi_session_id);
CREATE TABLE IF NOT EXISTS context_worker_requests (
    operation_id TEXT PRIMARY KEY, request_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS context_scan (
    operation_id TEXT PRIMARY KEY, last_seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS reviews (
    repo TEXT NOT NULL, pr INTEGER NOT NULL,
    task_ref TEXT, work_item_id TEXT, declared_author TEXT,
    state TEXT NOT NULL, round INTEGER NOT NULL, blocked INTEGER NOT NULL,
    worktree TEXT, machine TEXT, agent TEXT, flavor TEXT, model TEXT,
    permission_mode TEXT, requested_tier TEXT, effort TEXT,
    resolver_evidence_json TEXT, operation_id TEXT, repository_root TEXT,
    reviewer TEXT, family TEXT, author_families TEXT, reviewer_family TEXT,
    review_path TEXT, reviewed_head TEXT,
    pending_review TEXT, review_comment_id TEXT,
    merged_sha TEXT, merge_method TEXT, worktree_status TEXT, last_error TEXT,
    created_at REAL NOT NULL, updated_at REAL NOT NULL,
    PRIMARY KEY(repo, pr)
);
CREATE TABLE IF NOT EXISTS worktree_leases (
    lease_id TEXT PRIMARY KEY, repo_id TEXT NOT NULL, repo TEXT NOT NULL,
    worktree_path TEXT NOT NULL, branch TEXT NOT NULL, base_oid TEXT,
    previous_lease_id TEXT, slot_name TEXT,
    task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL, operation_id TEXT,
    actor_kind TEXT NOT NULL, owner_epoch INTEGER NOT NULL, status TEXT NOT NULL,
    old_oid TEXT, new_oid TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL,
    released_at REAL
);
CREATE TABLE IF NOT EXISTS quota_recoveries (
    request_id TEXT PRIMARY KEY,
    pool TEXT NOT NULL CHECK(pool IN ('agy','claude')),
    window TEXT NOT NULL DEFAULT 'five_hour' CHECK(window IN ('five_hour','seven_day','all')),
    source TEXT NOT NULL CHECK(source IN ('operator','hapi_probe','hapi_success')),
    confirmed_at REAL NOT NULL, request_json TEXT NOT NULL,
    operator_json TEXT, signals_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quota_probe_state (
    pool TEXT PRIMARY KEY CHECK(pool IN ('agy','claude')),
    last_probe_at REAL NOT NULL, last_outcome TEXT NOT NULL,
    last_session_id TEXT, last_error TEXT
);
CREATE TABLE IF NOT EXISTS git_operations (
    request_id TEXT PRIMARY KEY, lease_id TEXT NOT NULL, action TEXT NOT NULL,
    task_ref TEXT NOT NULL, actor_kind TEXT NOT NULL, operation_id TEXT,
    repo TEXT NOT NULL, worktree TEXT NOT NULL, branch TEXT NOT NULL,
    old_oid TEXT, new_oid TEXT, status TEXT NOT NULL, request_sha256 TEXT NOT NULL,
    result_json TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL
);
"""

SCHEMA_VERSION = 21


class _WriteConnection(sqlite3.Connection):
    owner_wake_pending = False


def _record_calibration_sample(conn, pool, source, observed_at, reset_at,
                               window_weighted_tokens, note, sample_id=None, calibration_floor=0):
    """Keep the first hit and peak usage of one exhaustion episode."""
    episode = conn.execute("""SELECT id FROM quota_calibration_samples
        WHERE pool=? AND reset_at IS NOT NULL
        AND (
            (observed_at<=? AND ? < reset_at)
            OR (? < observed_at AND ? IS NOT NULL AND observed_at < ?)
            OR (? IS NOT NULL AND ABS(? - reset_at)<=60 AND ABS(? - observed_at)<=18000)
        )
        ORDER BY ABS(observed_at - ?) ASC, id ASC LIMIT 1""",
        (pool, observed_at, observed_at, observed_at, reset_at, reset_at,
         reset_at, reset_at, observed_at, observed_at)).fetchone()
    if episode is not None:
        conn.execute("""UPDATE quota_calibration_samples SET
            observed_at=MIN(observed_at,?),
            window_weighted_tokens=MAX(window_weighted_tokens,?),
            reset_at=CASE WHEN ? IS NULL THEN reset_at ELSE MIN(reset_at,?) END,
            calibration_floor=MAX(calibration_floor,?)
            WHERE id=?""",
            (observed_at, window_weighted_tokens, reset_at, reset_at, calibration_floor, episode[0]))
    else:
        conn.execute("""INSERT OR IGNORE INTO quota_calibration_samples
            (id,pool,source,observed_at,reset_at,window_weighted_tokens,note,calibration_floor)
            VALUES (?,?,?,?,?,?,?,?)""",
            (sample_id, pool, source, observed_at, reset_at, window_weighted_tokens, note, calibration_floor))


def journal_path():
    value = os.environ.get("COCODB_JOURNAL")
    if not value:
        raise ValueError("COCODB_JOURNAL is required")
    return Path(value)

def marker(path, session_id):
    return Path(str(path) + ".managed") / hashlib.sha256(session_id.encode()).hexdigest()

def was_managed(path, session_id):
    return marker(path, session_id).exists()


def context_fenced(conn, session_id):
    """Only a recorded retiring generation, not generic stale bindings."""
    try:
        return conn.execute("""SELECT 1 FROM context_handoffs WHERE
            status IN ('provisioning','retiring','replaced','finished','needs-human')
            AND (old_native_session_id=? OR old_hapi_session_id=?)""",
            (session_id, session_id)).fetchone() is not None
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):
            raise
        return False  # A read-only hook can precede the additive migration.

def connect(path, write=False, writable=False):
    if write:
        conn = sqlite3.connect(str(path), timeout=10, factory=_WriteConnection)
        conn.execute("PRAGMA busy_timeout = 10000")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript("BEGIN IMMEDIATE;" + SCHEMA)
        for table, columns in {
            "operations": {"outcome": "TEXT", "result_summary_sha": "TEXT",
                           "evidence_refs": "TEXT", "finished_at": "REAL",
                           "owner_epoch": "INTEGER", "kind": "TEXT DEFAULT 'worker'",
                           "caller_hapi_session_id": "TEXT", "caller_owner_epoch": "INTEGER",
                           "resolved_model": "TEXT", "requested_tier": "TEXT",
                           "actual_model": "TEXT", "model_evidence": "TEXT", "effort": "TEXT",
                           "resolver_evidence_json": "TEXT", "permission_mode_effective": "TEXT",
                           "spawn_request_key": "TEXT", "worker_credential_hash": "TEXT",
                           "worker_credential_issued_at": "REAL", "worker_process_marker": "TEXT",
                           "caller_slot_role": "TEXT NOT NULL DEFAULT 'owner'",
                           "lease_id": "TEXT"},
            "worktree_leases": {"previous_lease_id": "TEXT", "slot_name": "TEXT"},
            "messages_out": {"receipt_usage_line": "TEXT", "receipt_source_sha": "TEXT"},
            "held_inputs": {"delivered_at": "REAL", "delivery_ref": "TEXT"},
            "owner_instances": {"migration_id": "TEXT", "environment_probe_passed": "INTEGER NOT NULL DEFAULT 0",
                                "worktree": "TEXT"},
            "owner_events": {"seq": "INTEGER"},
            "worker_outbox": {"payload_json": "TEXT", "slot_role": "TEXT NOT NULL DEFAULT 'owner'"},
            "owner_inputs": {"slot_role": "TEXT NOT NULL DEFAULT 'owner'"},
            "owner_assignments": {"slot_role": "TEXT NOT NULL DEFAULT 'owner'"},
            "work_items": {"project": "TEXT", "task_directory": "TEXT"},
            # Added after the first cross-family review plans were recorded.
            "reviews": {"repository_root": "TEXT", "reviewed_head": "TEXT",
                        "pending_review": "TEXT", "author_families": "TEXT",
                        "reviewer_family": "TEXT", "requested_tier": "TEXT",
                        "effort": "TEXT", "resolver_evidence_json": "TEXT"},
        }.items():
            existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
            for name, kind in columns.items():
                if name not in existing:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")
        # Replace the legacy all-history path constraint without dropping rows.
        table_sql = conn.execute("SELECT sql FROM sqlite_master WHERE name='worktree_leases'").fetchone()[0]
        if "worktree_path TEXT NOT NULL UNIQUE" in table_sql:
            conn.execute("ALTER TABLE worktree_leases RENAME TO worktree_leases_v11")
            definition = SCHEMA.split("CREATE TABLE IF NOT EXISTS worktree_leases (")[1].split(";", 1)[0]
            conn.execute("CREATE TABLE worktree_leases (" + definition)
            columns = ",".join(row[1] for row in conn.execute("PRAGMA table_info(worktree_leases_v11)"))
            conn.execute(f"INSERT INTO worktree_leases ({columns}) SELECT {columns} FROM worktree_leases_v11")
            conn.execute("DROP TABLE worktree_leases_v11")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_active_worktree_path ON worktree_leases(worktree_path) "
                     "WHERE status IN ('intent','active','releasing','unknown')")
        # Preserve the v9 primary slot shape and every existing row. Only the
        # instance key needs rebuilding to permit independent role epochs.
        instance_columns = {row[1] for row in conn.execute("PRAGMA table_info(owner_instances)")}
        if "slot_role" not in instance_columns:
            conn.execute("ALTER TABLE owner_instances RENAME TO owner_instances_v9")
            definition = SCHEMA.split("CREATE TABLE IF NOT EXISTS owner_instances (")[1].split(";", 1)[0]
            definition = definition.replace("PRIMARY KEY(task_ref,owner_epoch)",
                "slot_role TEXT NOT NULL DEFAULT 'owner' CHECK(slot_role IN ('owner','secondary_owner')), "
                "runtime TEXT NOT NULL DEFAULT 'claude', PRIMARY KEY(task_ref,owner_epoch,slot_role)")
            conn.execute("CREATE TABLE owner_instances (" + definition)
            columns = ",".join(row[1] for row in conn.execute("PRAGMA table_info(owner_instances_v9)"))
            conn.execute(f"INSERT INTO owner_instances ({columns}) SELECT {columns} FROM owner_instances_v9")
            conn.execute("DROP TABLE owner_instances_v9")
        secondary_definition = SCHEMA.split("CREATE TABLE IF NOT EXISTS owner_slots (")[1].split(";", 1)[0]
        conn.execute("CREATE TABLE IF NOT EXISTS secondary_owner_slots (" + secondary_definition)
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS secondary_slot_task ON secondary_owner_slots(task_ref)")
        conn.execute("""CREATE TABLE IF NOT EXISTS owner_modes (
            task_ref TEXT PRIMARY KEY, owner_mode TEXT NOT NULL,
            upgraded INTEGER NOT NULL DEFAULT 0, upgrade_reason TEXT, receipt_text TEXT,
            start_json TEXT NOT NULL, upgrade_state TEXT)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS agy_usage_ledger (
            session_id TEXT NOT NULL, msg_uuid TEXT PRIMARY KEY, task_ref TEXT,
            model TEXT NOT NULL, input_tokens INTEGER NOT NULL, output_tokens INTEGER NOT NULL,
            thinking_tokens INTEGER NOT NULL, cache_read_tokens INTEGER NOT NULL,
            total_tokens INTEGER NOT NULL, observed_at REAL NOT NULL)""")
        quota_schema = """
            CREATE TABLE IF NOT EXISTS claude_usage_ledger (
                hapi_session_id TEXT NOT NULL, message_id TEXT NOT NULL, task_ref TEXT,
                session_kind TEXT NOT NULL CHECK(session_kind IN ('managed_owner','unmanaged_claude')),
                model TEXT NOT NULL, input_tokens INTEGER NOT NULL, output_tokens INTEGER NOT NULL,
                cache_read_tokens INTEGER NOT NULL, cache_creation_tokens INTEGER NOT NULL,
                weighted_tokens REAL NOT NULL, recorded_at REAL NOT NULL,
                PRIMARY KEY(hapi_session_id,message_id));
            CREATE TABLE IF NOT EXISTS claude_quota_signals (
                source TEXT NOT NULL, utilization_pct REAL, reset_at REAL, limited INTEGER NOT NULL,
                recorded_at REAL NOT NULL, note TEXT, UNIQUE(source,recorded_at,note));
            CREATE TABLE IF NOT EXISTS owner_quota_queue (
                task_ref TEXT PRIMARY KEY, start_json TEXT NOT NULL, reason TEXT NOT NULL,
                queued_at REAL NOT NULL, draining_at REAL);
            CREATE TABLE IF NOT EXISTS owner_quota_modes (
                task_ref TEXT PRIMARY KEY, dispatch_only INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS owner_tool_turns (
                hapi_session_id TEXT PRIMARY KEY, turn_id TEXT, read_calls INTEGER NOT NULL DEFAULT 0,
                read_bytes INTEGER NOT NULL DEFAULT 0, edit_calls INTEGER NOT NULL DEFAULT 0,
                long_commands INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS claude_quota_sampling (
                id INTEGER PRIMARY KEY CHECK(id=1), missing_sessions INTEGER NOT NULL,
                sampled_at REAL NOT NULL, error TEXT);
            CREATE TABLE IF NOT EXISTS claude_session_activity (
                hapi_session_id TEXT PRIMARY KEY, active INTEGER NOT NULL, sampled_at REAL NOT NULL);
            CREATE INDEX IF NOT EXISTS claude_usage_window ON claude_usage_ledger(recorded_at);
            CREATE INDEX IF NOT EXISTS claude_signal_window ON claude_quota_signals(recorded_at);
        """
        for statement in quota_schema.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("""CREATE TABLE IF NOT EXISTS quota_calibration_samples (
            id INTEGER PRIMARY KEY AUTOINCREMENT, pool TEXT NOT NULL, source TEXT NOT NULL,
            observed_at REAL NOT NULL, reset_at REAL, window_weighted_tokens REAL NOT NULL,
            note TEXT, UNIQUE(pool, source, observed_at))""")
        if 'calibration_floor' not in {row[1] for row in conn.execute('PRAGMA table_info(quota_calibration_samples)')}:
            conn.execute('ALTER TABLE quota_calibration_samples ADD COLUMN calibration_floor REAL NOT NULL DEFAULT 0')
        conn.execute("""CREATE TABLE IF NOT EXISTS claude_no_banner_observations (
            source TEXT NOT NULL, observed_at REAL NOT NULL, weighted_tokens REAL NOT NULL,
            provenance TEXT NOT NULL, operator_json TEXT, imported_at REAL NOT NULL,
            PRIMARY KEY(source,observed_at))""")
        conn.execute('CREATE INDEX IF NOT EXISTS claude_no_banner_window ON claude_no_banner_observations(observed_at)')
        conn.execute("""CREATE TABLE IF NOT EXISTS claude_calibration_audit (
            source TEXT NOT NULL, observed_at REAL NOT NULL, note TEXT NOT NULL,
            reset_at REAL, raw_weighted_tokens REAL NOT NULL, no_banner_floor REAL NOT NULL,
            reason TEXT NOT NULL, PRIMARY KEY(source,observed_at,note))""")
        if conn.execute("PRAGMA user_version").fetchone()[0] < 17:
            # Replay chronologically through the same rule used for live banners.
            # Explicit IDs preserve the first hit's identity and ordering on ties.
            samples = conn.execute("""SELECT id,pool,source,observed_at,reset_at,
                window_weighted_tokens,note FROM quota_calibration_samples
                ORDER BY observed_at ASC,id ASC""").fetchall()
            conn.execute("DELETE FROM quota_calibration_samples")
            for sample_id, pool, source, observed, reset, total, note in samples:
                _record_calibration_sample(conn, pool, source, observed, reset,
                                           total, note, sample_id=sample_id)
        for table, definition in (
            ("agy_quota_signals", "source TEXT PRIMARY KEY, utilization_pct REAL, reset_at REAL, limited INTEGER NOT NULL DEFAULT 0, recorded_at REAL NOT NULL, note TEXT"),
            ("agy_quota_sampling", "id INTEGER PRIMARY KEY CHECK(id=1), missing_sessions INTEGER NOT NULL, sampled_at REAL NOT NULL, error TEXT"),
            ("agy_session_activity", "hapi_session_id TEXT PRIMARY KEY, active INTEGER NOT NULL, sampled_at REAL NOT NULL"),
        ):
            conn.execute(f"CREATE TABLE IF NOT EXISTS {table} ({definition})")
        for table, columns in (
            ("owner_quota_queue", "task_ref TEXT NOT NULL, start_json TEXT NOT NULL, reason TEXT NOT NULL, queued_at REAL NOT NULL, draining_at REAL"),
            ("owner_quota_modes", "task_ref TEXT NOT NULL, dispatch_only INTEGER NOT NULL DEFAULT 0"),
        ):
            if "pool" not in {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}:
                names = [row[1] for row in conn.execute(f"PRAGMA table_info({table})")]
                conn.execute(f"DROP TABLE IF EXISTS {table}_v13")
                conn.execute(f"ALTER TABLE {table} RENAME TO {table}_v13")
                conn.execute(f"CREATE TABLE {table} ({columns}, pool TEXT NOT NULL DEFAULT 'claude', PRIMARY KEY(pool,task_ref))")
                fields = ','.join(names)
                conn.execute(f"INSERT INTO {table} ({fields}) SELECT {fields} FROM {table}_v13")
                conn.execute(f"DROP TABLE IF EXISTS {table}_v13")
        ledger_pk = [row[1] for row in conn.execute("PRAGMA table_info(agy_usage_ledger)") if row[5]]
        if ledger_pk == ["msg_uuid"]:
            conn.execute("DROP TABLE IF EXISTS agy_usage_ledger_v13")
            conn.execute("ALTER TABLE agy_usage_ledger RENAME TO agy_usage_ledger_v13")
            conn.execute("""CREATE TABLE agy_usage_ledger (
                session_id TEXT NOT NULL, msg_uuid TEXT NOT NULL, task_ref TEXT, model TEXT NOT NULL,
                input_tokens INTEGER NOT NULL, output_tokens INTEGER NOT NULL, thinking_tokens INTEGER NOT NULL,
                cache_read_tokens INTEGER NOT NULL, total_tokens INTEGER NOT NULL, observed_at REAL NOT NULL,
                PRIMARY KEY(session_id,msg_uuid))""")
            conn.execute("INSERT INTO agy_usage_ledger SELECT * FROM agy_usage_ledger_v13")
            conn.execute("DROP TABLE IF EXISTS agy_usage_ledger_v13")
        conn.execute("CREATE INDEX IF NOT EXISTS agy_usage_window ON agy_usage_ledger(observed_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS agy_signal_window ON agy_quota_signals(recorded_at)")
        conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        # Existing event rowids preserve insertion order during the additive migration.
        conn.execute("UPDATE owner_events SET seq=rowid WHERE seq IS NULL")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS owner_events_seq ON owner_events(seq)")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_owner_migration ON owner_instances(task_ref,migration_id,slot_role)")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_active_git_branch ON worktree_leases(repo_id,branch) "
                     "WHERE status IN ('intent','active','releasing','unknown')")
        conn.commit()
    else:
        mode = "rw" if writable else "ro"
        conn = sqlite3.connect(f"file:{path}?mode={mode}", uri=True, timeout=10)
        conn.execute("PRAGMA busy_timeout = 10000")
    conn.row_factory = sqlite3.Row
    return conn
@contextmanager
def transaction(path):
    with connect(path, write=True) as conn:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
    if getattr(conn, "owner_wake_pending", False):
        _wake_owner(path)


def owner_control_event(conn, scope, kind, *, task_ref=None, pool=None, assignment_id=None,
                        input_id=None, owner_epoch=None, control_seq=None, reason=None, event_id=None):
    inserted = conn.execute("""INSERT INTO owner_control_events
        (event_id,scope,kind,task_ref,pool,assignment_id,input_id,owner_epoch,control_seq,reason,created_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING""",
        (event_id or uuid.uuid4().hex, scope, kind, task_ref, pool, assignment_id,
         input_id, owner_epoch, control_seq, reason, datetime.now(timezone.utc).isoformat())).rowcount
    if inserted and isinstance(conn, _WriteConnection):
        conn.owner_wake_pending = True


def _wake_owner(path):
    # In-process producers such as the core daemon share the launchers' default.
    address = os.environ.get("COCODB_OWNER_WAKE_SOCK", str(Path(path).with_name("owner-wake.sock")))
    if not address:
        return
    hint = b'{"kind":"owner_events"}\n'
    for transport in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
        try:
            with socket.socket(socket.AF_UNIX, transport) as client:
                client.setblocking(False)
                client.connect(address)
                client.sendall(hint)
            logging.getLogger(__name__).debug("Sent owner_events wake hint via %s", transport.name)
            return
        except OSError:
            pass


def current_epoch(conn, task_ref, work_item_id):
    """Owner epoch high-water mark of a work item (0 when never bound).

    Takes the max of the persisted mark and existing bindings so journals created
    before ``owner_epochs`` existed (or opened read-only) still compare correctly.
    """
    row = conn.execute("SELECT MAX(owner_epoch) FROM bindings WHERE task_ref=? AND work_item_id=?",
                       (task_ref, work_item_id)).fetchone()
    value = row[0] or 0
    try:
        mark = conn.execute("SELECT owner_epoch FROM owner_epochs WHERE task_ref=? AND work_item_id=?",
                            (task_ref, work_item_id)).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc):
            raise
        mark = None
    return max(value, mark[0]) if mark else value

def is_stale(conn, binding):
    return binding["owner_epoch"] < current_epoch(conn, binding["task_ref"], binding["work_item_id"])

def require_epoch(conn, task_ref, work_item_id, owner_epoch):
    """Fail closed when a dispatch epoch is unknown or superseded."""
    if owner_epoch is None:
        raise ValueError("operation has no persisted owner_epoch")
    current = current_epoch(conn, task_ref, work_item_id)
    if owner_epoch < current:
        raise ValueError(f"stale owner_epoch {owner_epoch} < current {current} "
                         f"for {task_ref}/{work_item_id}")

def root_held(conn, task_ref):
    row = conn.execute("SELECT held FROM holds WHERE task_ref=? AND work_item_id='owner'",
                       (task_ref,)).fetchone()
    return bool(row and row[0])

def slot_table(slot_role="owner"):
    if slot_role not in ("owner", "secondary_owner"):
        raise ValueError("invalid slot_role")
    return "owner_slots" if slot_role == "owner" else "secondary_owner_slots"


def require_caller(conn, caller, task_ref, action="dispatch"):
    """Check an already verified actor against the current root slot in this transaction."""
    if caller is None:
        raise ValueError("caller_required")
    if caller.get("kind") == "tool":
        from bridge import tool_roles
        return tool_roles.require_caller(conn, caller, task_ref, action)
    if caller.get("kind") == "control":
        if action == "dispatch" and conn.execute("SELECT 1 FROM owner_slots WHERE task_ref=? UNION ALL SELECT 1 FROM secondary_owner_slots WHERE task_ref=?",
                                                (task_ref, task_ref)).fetchone():
            raise ValueError("control_cannot_dispatch_managed_worker")
        return None
    if caller.get("kind") != "owner" or caller.get("task_ref") != task_ref:
        raise ValueError("owner_identity_mismatch")
    role = caller.get("slot_role", "owner")
    if role == "secondary_owner" and action not in ("dispatch", "inspect", "reconcile", "result", "report", "escalate", "task.publish_md.local"):
        raise ValueError("secondary_owner_forbidden")
    slot = conn.execute(f"SELECT * FROM {slot_table(role)} WHERE task_ref=?", (task_ref,)).fetchone()
    if not slot or slot["owner_epoch"] != caller.get("owner_epoch") or \
            slot["current_hapi_session_id"] != caller.get("hapi_session_id"):
        raise ValueError("stale_owner")
    instance = conn.execute("SELECT credential_hash,role,runtime FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?",
                            (task_ref, slot["owner_epoch"], role)).fetchone()
    credential = caller.get("credential")
    if not instance or instance["role"] != role or not credential or not instance["credential_hash"] or \
            not hmac.compare_digest(instance["credential_hash"], hashlib.sha256(credential.encode()).hexdigest()):
        raise ValueError("owner_credential_invalid")
    if caller.get("native_session_id") != slot["current_native_session_id"]:
        raise ValueError("native_session_mismatch")
    if slot["status"] != "ready" and action not in ("inspect", "result"):
        raise ValueError("owner_not_ready")
    if root_held(conn, task_ref) and action not in ("inspect", "result"):
        raise ValueError("owner_held")
    from bridge import owner
    if instance['runtime'] == 'agy' and owner._quota_exhausted(conn, slot, role):
        raise ValueError('owner_held')
    return slot


def check_operation_epoch(path, operation_id):
    from bridge import task_lifecycle
    with transaction(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?",
                           (operation_id,)).fetchone()
        if row is None:
            raise ValueError("unknown operation_id")
        if task_lifecycle.terminal(conn, row['task_ref']):
            raise ValueError('task_terminal')
        if operation_held(conn, row):
            raise ValueError('owner_held')
        require_epoch(conn, row["task_ref"], row["work_item_id"], row["owner_epoch"])
        if row["caller_owner_epoch"] is not None:
            slot = conn.execute(f"SELECT owner_epoch,current_hapi_session_id,status FROM {slot_table(row['caller_slot_role'])} WHERE task_ref=?",
                                (row["task_ref"],)).fetchone()
            if not slot or slot["owner_epoch"] != row["caller_owner_epoch"] or \
                    slot["current_hapi_session_id"] != row["caller_hapi_session_id"]:
                raise ValueError("stale_owner")
            if slot["status"] != "ready" or root_held(conn, row["task_ref"]):
                raise ValueError("owner_not_ready")


OPERATION_IDENTITY = ('operation_id', 'slot_id', 'task_ref', 'work_item_id', 'kind',
                      'owner_epoch', 'caller_slot_role', 'caller_owner_epoch',
                      'caller_hapi_session_id', 'hapi_session_id', 'local_id', 'native_session_id')


def same_operation(row, expected, *, native_optional=False):
    return bool(row and all(row[key] == expected[key] or
                            (native_optional and key == 'native_session_id' and expected[key] is None)
                            for key in OPERATION_IDENTITY))


def operation_current(conn, row, *, allow_held=False, allow_stale_caller=False):
    """Common generation/hold fence for asynchronous observations and writes.

    A known authenticated result may be retained for a stale caller, but must
    never acquire that caller's successor as a new delivery target.
    """
    from bridge import task_lifecycle
    if (task_lifecycle.terminal(conn, row['task_ref']) or
            (not allow_held and operation_held(conn, row)) or
            current_epoch(conn, row['task_ref'], row['work_item_id']) > (row['owner_epoch'] or 0)):
        return False
    if row['kind'] == 'owner':
        role = row['work_item_id']
        if role not in ('owner', 'secondary_owner'):
            return False
        slot = conn.execute(f'SELECT * FROM {slot_table(role)} WHERE task_ref=?', (row['task_ref'],)).fetchone()
        return bool(slot and slot['current_operation_id'] == row['operation_id']
                    and slot['owner_epoch'] == row['owner_epoch']
                    and slot['current_hapi_session_id'] in (None, row['hapi_session_id'])
                    and slot['status'] not in ('stopped', 'replacing')
                    and (allow_held or slot['status'] != 'held'))
    if allow_stale_caller or row['caller_owner_epoch'] is None:
        return True
    role = row['caller_slot_role']
    if role not in ('owner', 'secondary_owner'):
        return False
    slot = conn.execute(f'SELECT * FROM {slot_table(role)} WHERE task_ref=?', (row['task_ref'],)).fetchone()
    return bool(slot and slot['owner_epoch'] == row['caller_owner_epoch']
                and slot['current_hapi_session_id'] == row['caller_hapi_session_id']
                and current_epoch(conn, row['task_ref'], role) <= row['caller_owner_epoch']
                and slot['status'] not in ('stopped', 'replacing')
                and (allow_held or slot['status'] != 'held'))


def is_review_operation(conn, row):
    # Prepared identities remain reviews even before association or after a
    # replacement. Never let those attempts fall through to legacy collection.
    return (row['work_item_id'].startswith('review:') or review_timed_out(conn, row) or
            conn.execute('SELECT 1 FROM reviews WHERE operation_id=?', (row['operation_id'],)).fetchone() is not None or
            conn.execute('SELECT 1 FROM owner_events WHERE event_id=? AND kind=\'review_dispatch\'',
                         ('review-dispatch:' + row['operation_id'],)).fetchone() is not None)


REVIEW_IDENTITY = ('repo', 'pr', 'task_ref', 'work_item_id', 'reviewed_head', 'round', 'review_path', 'machine',
                   'reviewer', 'agent', 'resolver_evidence_json')
REVIEW_CALLER_IDENTITY = ('operation_id', 'local_id', 'owner_epoch', 'caller_slot_role', 'caller_owner_epoch',
                          'caller_hapi_session_id')


def same_review(row, expected):
    return bool(row and all(row[key] == expected[key] for key in REVIEW_IDENTITY))


def review_dispatch_identity(plan, op):
    return {**{key: plan[key] for key in REVIEW_IDENTITY}, **{key: op[key] for key in REVIEW_CALLER_IDENTITY}}


def review_result_ref(row):
    return next((ref for ref in json.loads(row['evidence_refs'] or '[]')
                 if isinstance(ref, dict) and ref.get('type') == 'review-result/v1'
                 and ref.get('operation_id') == row['operation_id']), None)


REVIEW_TIMEOUT_REASON = 'review_idle_timeout'


def review_timeout_epoch(row):
    return row['caller_owner_epoch'] if row['caller_owner_epoch'] is not None else row['owner_epoch'] or 0


def review_timeout_ref(row):
    """A timeout failure is an operator receipt, never a deliverable result."""
    if not row or row['kind'] != 'worker' or row['state'] != 'failed' or row['outcome'] != 'error':
        return None
    try:
        return next((ref for ref in json.loads(row['evidence_refs'] or '[]')
                     if isinstance(ref, dict) and ref.get('type') == 'review-timeout/v1'
                     and ref.get('operation_id') == row['operation_id']
                     and ref.get('reason') == REVIEW_TIMEOUT_REASON and ref.get('automatic_delivery') is False), None)
    except (TypeError, ValueError):
        return None


def review_timed_out(conn, row):
    """Keep the no-delivery policy even while a timeout receipt is being repaired."""
    return bool(row and row['kind'] == 'worker' and row['state'] == 'failed' and row['outcome'] == 'error' and (
        row['last_error'] == REVIEW_TIMEOUT_REASON or review_timeout_ref(row) or conn.execute(
            'SELECT 1 FROM owner_events WHERE event_id=? AND kind=? AND task_ref=?',
            ('review-idle-timeout:' + row['operation_id'], REVIEW_TIMEOUT_REASON, row['task_ref'])).fetchone()))


def review_timeout_record(conn, op):
    failure = review_timeout_ref(op)
    event = conn.execute('SELECT * FROM owner_events WHERE event_id=? AND kind=?',
                         ('review-idle-timeout:' + op['operation_id'], REVIEW_TIMEOUT_REASON)).fetchone()
    if (not failure or not event or event['task_ref'] != op['task_ref']
            or event['owner_epoch'] != review_timeout_epoch(op)
            or op['last_error'] != REVIEW_TIMEOUT_REASON):
        return None
    try:
        return failure if json.loads(event['payload_json']) == failure and same_operation(op, failure) else None
    except (KeyError, TypeError, ValueError):
        return None


def formal_review_outbox(conn, operation_id):
    """A formal receipt owns its delivery, even while pending/unknown or stale."""
    row = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
    return bool(row and is_review_operation(conn, row) and (review_timed_out(conn, row) or
        conn.execute('SELECT 1 FROM worker_outbox WHERE operation_id=?', (operation_id,)).fetchone()))


def bind(path, session_id, task_ref, work_item_id, mode, owner_epoch=None):
    """Bind a session; ``owner_epoch=None`` inherits the work item's current epoch.

    An explicit epoch below the current one is a stale dispatch and is refused;
    a higher one is an owner handover that makes older bindings non-current.
    """
    with transaction(path) as conn:
        _bind(conn, path, session_id, task_ref, work_item_id, mode, owner_epoch)


def _bind(conn, path, session_id, task_ref, work_item_id, mode, owner_epoch=None):
    if mode not in ("direct", "managed", "linked_history"):
        raise ValueError("invalid mode")
    mark = marker(path, session_id)
    if owner_epoch is None:
        owner_epoch = current_epoch(conn, task_ref, work_item_id)
    require_epoch(conn, task_ref, work_item_id, owner_epoch)
    if mode == "managed":
        # Marker before commit: a crash never leaves a managed row without it.
        mark.parent.mkdir(parents=True, exist_ok=True)
        mark.touch()
    conn.execute("""INSERT INTO owner_epochs VALUES (?,?,?)
            ON CONFLICT(task_ref,work_item_id) DO UPDATE SET owner_epoch=excluded.owner_epoch""",
            (task_ref, work_item_id, owner_epoch))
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
        # Only the root Owner work item emits Owner control events for holds.
        if work_item_id == "owner":
            owner_control_event(conn, "task", "hold_set" if held else "hold_released",
                                task_ref=task_ref, control_seq=control_seq)
        if not held:
            conn.execute("DELETE FROM circuit_breakers WHERE task_ref=?", (task_ref,))
    return True
def binding_and_hold(conn, session_id):
    binding = conn.execute("SELECT * FROM bindings WHERE session_id=?", (session_id,)).fetchone()
    if not binding or binding["mode"] != "managed" or is_stale(conn, binding):
        # A binding from an older owner epoch is no longer the managed session:
        # current holds/controls of the work item do not apply to it.
        return binding, None
    hold = conn.execute("SELECT * FROM holds WHERE task_ref=? AND work_item_id=?",
                        (binding["task_ref"], "owner" if binding["work_item_id"] == "secondary_owner" else binding["work_item_id"])).fetchone()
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
RESULT_STATES = {"interrupted": "cancelled", "error": "failed",
                 "finished_no_report": "completed", "result_received": "completed"}
TERMINAL_STATES = ("completed", "failed", "cancelled", "spawn_failed", "delivery_failed",
                   "incompatible", "unknown")
def mark_unknown(path, operation_id):
    """Record a confirmed worker exit without inventing a result or dropping identity."""
    with transaction(path) as conn:
        row = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        if row is None or row['kind'] != 'worker':
            raise ValueError('worker operation required')
        return _mark_unknown(conn, operation_id)


def operation_held(conn, row):
    return root_held(conn, row['task_ref']) or _item_held(conn, row)


def _item_held(conn, row):
    return bool(conn.execute(
        'SELECT 1 FROM holds WHERE task_ref=? AND work_item_id=? AND held=1',
        (row['task_ref'], row['work_item_id'])).fetchone())


def _termination_inputs(target_state, reason, summary):
    if target_state not in ('cancelled', 'failed', 'completed'):
        raise ValueError('invalid target_state')
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError('reason is required')
    if summary is not None and (not isinstance(summary, str) or len(summary.encode('utf-8')) > 32768):
        raise ValueError('invalid summary')


def _termination_target(conn, operation_id, expected_task_ref):
    row = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
    if row is None:
        raise ValueError('unknown operation_id')
    if row['kind'] not in ('worker', 'tool'):
        raise ValueError('operation_not_worker')
    if expected_task_ref is not None and row['task_ref'] != expected_task_ref:
        raise ValueError('operation_task_mismatch')
    return row


def _termination_slot(conn, row):
    role = row['caller_slot_role']
    table = slot_table(role)
    return conn.execute(f'SELECT * FROM {table} WHERE task_ref=?', (row['task_ref'],)).fetchone()


def _termination_lease(conn, row):
    return conn.execute('''SELECT * FROM worktree_leases WHERE status='active' AND task_ref=? AND work_item_id=?
        AND (operation_id=? OR (lease_id=? AND operation_id IS NULL)) ORDER BY lease_id=? DESC,lease_id LIMIT 1''',
        (row['task_ref'], row['work_item_id'], row['operation_id'], row['lease_id'], row['lease_id'])).fetchone()


def _lease_clean(lease):
    def git(*args):
        return subprocess.run(['git', '--no-optional-locks', '-C', lease['worktree_path'], *args],
                              capture_output=True, text=True, check=True, timeout=5).stdout.strip()
    if (Path(git('rev-parse', '--show-toplevel')).resolve() != Path(lease['worktree_path']).resolve()
            or git('symbolic-ref', '--quiet', '--short', 'HEAD') != lease['branch']
            or git('status', '--porcelain', '--untracked-files=all')):
        return False
    ref = 'refs/remotes/origin/main'
    if os.environ.get('COCODB_REPOS_CONFIG'):
        from bridge.fs_helper import repositories
        ref = 'refs/remotes/origin/' + repositories()['repos'][lease['repo_id']].get('cleanup_base_ref', 'main')
    return git('rev-list', '--count', f'{ref}..HEAD') == '0'


def preview_operator_termination(path, operation_id, *, target_state, reason, summary=None, expected_task_ref=None):
    _termination_inputs(target_state, reason, summary)
    with connect(path) as conn:
        row = _termination_target(conn, operation_id, expected_task_ref)
        slot, lease = _termination_slot(conn, row), _termination_lease(conn, row)
        return dict(status='dry_run', mutated=False, operation_id=operation_id, state=row['state'],
                    target_state=target_state, task_ref=row['task_ref'], work_item_id=row['work_item_id'],
                    kind=row['kind'], root_held=root_held(conn, row['task_ref']), item_held=_item_held(conn, row),
                    slot_role=row['caller_slot_role'], caller_epoch=row['caller_owner_epoch'] or row['owner_epoch'],
                    slot=dict(slot) if slot else None, lease=dict(lease) if lease else None)


def operator_terminate_delivering(path, operation_id, *, target_state, reason, summary=None,
                                  idempotency_key=None, expected_task_ref=None, release_clean_lease=False,
                                  allow_held=False, lease_clean_checker=None, now=None):
    """Terminate exactly one worker/tool; fence its result to the calling Owner epoch."""
    _termination_inputs(target_state, reason, summary)
    idem = idempotency_key or f'op-term:{operation_id}'
    with transaction(path) as conn:
        row = _termination_target(conn, operation_id, expected_task_ref)
        receipt = dict(mutated=False, operation_id=operation_id, state=row['state'], lease_action='none')
        if conn.execute('SELECT 1 FROM owner_events WHERE event_id=?', (idem,)).fetchone():
            return dict(receipt, status='duplicate')
        if row['state'] in TERMINAL_STATES:
            return dict(receipt, status='already_terminal')
        if not allow_held:
            if root_held(conn, row['task_ref']):
                return dict(receipt, status='blocked_by_root_hold')
            if _item_held(conn, row):
                return dict(receipt, status='blocked_by_item_hold')
        now = time.time() if now is None else now
        outcome = {'cancelled': 'interrupted', 'failed': 'error', 'completed': 'finished_no_report'}[target_state]
        conn.execute('''UPDATE operations SET state=?,outcome=?,result_summary_sha=?,
            finished_at=COALESCE(finished_at,?),updated_at=?,last_error=?,worker_credential_hash=NULL,
            worker_credential_issued_at=NULL,worker_process_marker=NULL WHERE operation_id=?''',
            (target_state, outcome, hashlib.sha256(summary.encode()).hexdigest() if summary is not None else None,
             now, now, row['last_error'] if target_state == 'completed' else reason, operation_id))
        epoch = row['caller_owner_epoch'] or row['owner_epoch']
        slot = _termination_slot(conn, row)
        current = slot and slot['owner_epoch'] == epoch and slot['status'] != 'stopped'
        notification = ('queued' if slot['status'] == 'ready' else 'deferred') if current else 'owner_epoch_superseded'
        payload = dict(operation_id=operation_id, work_item_id=row['work_item_id'], state=target_state,
                       outcome=outcome, reason=reason, terminated_by='operator',
                       evidence_refs=json.loads(row['evidence_refs'] or '[]'))
        if summary is not None:
            payload['summary'] = summary
        conn.execute('''INSERT INTO worker_outbox (operation_id,task_ref,owner_epoch,target_hapi_session_id,
            local_id,state,payload_json,slot_role) VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT(operation_id) DO UPDATE SET task_ref=excluded.task_ref,owner_epoch=excluded.owner_epoch,
            target_hapi_session_id=excluded.target_hapi_session_id,local_id=excluded.local_id,state=excluded.state,
            payload_json=excluded.payload_json,slot_role=excluded.slot_role,delivered_at=NULL''',
            (operation_id, row['task_ref'], epoch, slot['current_hapi_session_id'] if current else None,
             'cocodb-worker-' + operation_id, 'pending' if current else 'stale_evidence',
             json.dumps(payload, ensure_ascii=False), row['caller_slot_role']))
        terminal = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        _retire_operation_links(conn, terminal, now, allow_held=allow_held)
        _operation_audit(conn, idem, row['task_ref'], epoch, 'worker', payload, now)
        if current:
            owner_control_event(conn, 'task', 'worker_result', task_ref=row['task_ref'], owner_epoch=epoch,
                                reason='operator_terminated', event_id='worker-terminated:' + idem)
        receipt.update(status='terminated', mutated=True, state=target_state, owner_notification=notification)
        lease = _termination_lease(conn, row)
        if lease:
            receipt.update(lease_id=lease['lease_id'], lease_action='retained')
            if release_clean_lease:
                try:
                    clean = (lease_clean_checker or _lease_clean)(dict(lease))
                except Exception:
                    clean = False  # Missing or uncertain Git evidence never releases the reservation.
                receipt['lease_action'] = 'released' if clean else 'retained_dirty'
                if clean:
                    conn.execute("UPDATE worktree_leases SET status='released',released_at=?,updated_at=? WHERE lease_id=?",
                                 (now, now, lease['lease_id']))
        return receipt


def _mark_unknown(conn, operation_id, *, reason='worker_exited_without_result', now=None):
    """Transaction-scoped unknown transition shared by exit and timeout recovery."""
    row = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
    if row is None:
        raise ValueError('unknown operation_id')
    if row['state'] in TERMINAL_STATES or not operation_current(conn, row, allow_stale_caller=True):
        return dict(row)  # A racing formal result or hold always wins.
    if row['state'] not in LIVE_STATES:
        raise ValueError('operation is not live')
    now = time.time() if now is None else now
    conn.execute("""UPDATE operations SET state='unknown',finished_at=COALESCE(finished_at,?),updated_at=?,
        last_error=COALESCE(NULLIF(last_error,''),?),worker_credential_hash=NULL,worker_credential_issued_at=NULL,
        worker_process_marker=NULL WHERE operation_id=?""", (now, now, reason, operation_id))
    if row['kind'] == 'worker':
        conn.execute("""INSERT OR IGNORE INTO owner_events
            (event_id,task_ref,owner_epoch,kind,payload_json,created_at,seq)
            VALUES (?,?,?,'worker_unknown',?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))""",
            ('worker:unknown:' + operation_id, row['task_ref'], row['caller_owner_epoch'] or 0,
             json.dumps({'operation_id': operation_id, 'reason': reason}), now))
    terminal = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
    _retire_operation_links(conn, terminal, now)
    if row['kind'] == 'owner' and row['work_item_id'] in ('owner', 'secondary_owner'):
        role = row['work_item_id']
        slot = conn.execute(f'SELECT * FROM {slot_table(role)} WHERE task_ref=?', (row['task_ref'],)).fetchone()
        if (slot and slot['current_operation_id'] == operation_id and slot['owner_epoch'] == row['owner_epoch']
                and slot['current_hapi_session_id'] == row['hapi_session_id']):
            _retire_owner_slot(conn, slot, role, 'unknown', reason, now)
    return dict(terminal)


def finish_operation(path, operation_id, outcome=None, summary=None, evidence_refs=(), reason=None):
    if outcome is not None and outcome not in RESULT_STATES:
        raise ValueError("invalid outcome")
    with transaction(path) as conn:
        return _finish_operation(conn, operation_id, outcome, summary, evidence_refs, reason)


def _finish_operation(conn, operation_id, outcome=None, summary=None, evidence_refs=(), reason=None, *, now=None,
                      review_accept=False, review_timeout=False):
    row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
    if row is None:
        raise ValueError("unknown operation_id")
    if row["state"] in TERMINAL_STATES:
        if outcome and row["outcome"] == outcome:
            if not operation_held(conn, row):
                _retire_operation_links(conn, row, time.time())
                if _has_worker_result(row):
                    _queue_worker_result(conn, row, summary, json.loads(row['evidence_refs'] or '[]'))
            return dict(conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone())
        raise ValueError("operation already terminal")
    if row["state"] not in LIVE_STATES:
        raise ValueError("operation is not live")
    if RESULT_STATES.get(outcome) == 'completed' and is_review_operation(conn, row) and not review_accept:
        raise ValueError('review_result_unproven')
    if review_timeout and (outcome != 'error' or reason != REVIEW_TIMEOUT_REASON or not is_review_operation(conn, row)):
        raise ValueError('review_timeout_unproven')
    if outcome is None and not reason:
        raise ValueError("cancel reason is required")
    state = RESULT_STATES[outcome] if outcome else "cancelled"
    digest = hashlib.sha256(summary.encode()).hexdigest() if summary is not None else None
    refs = json.dumps(list(evidence_refs), ensure_ascii=False)
    now = time.time() if now is None else now
    conn.execute("""UPDATE operations SET state=?, outcome=?, result_summary_sha=?,
        evidence_refs=?, finished_at=COALESCE(finished_at,?), updated_at=?, last_error=?,
        worker_credential_hash=NULL,worker_credential_issued_at=NULL,worker_process_marker=NULL
        WHERE operation_id=? AND state=?""",
        (state, outcome, digest, refs, now, now,
         f"{reason}; 原生会话可能仍在运行" if outcome is None else reason if review_timeout else None,
         operation_id, row['state']))
    completed = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
    _retire_operation_links(conn, completed, now)
    if row["kind"] == "worker":
        _queue_worker_result(conn, completed, summary, evidence_refs, new_result=True)
    return dict(conn.execute("SELECT * FROM operations WHERE operation_id=?",
                             (operation_id,)).fetchone())


def _has_worker_result(row, outbox=None):
    return bool(row and (row['kind'] == 'worker' or row['kind'] == 'tool' and _operator_result_payload(row, outbox))
                and row['state'] in RESULT_STATES.values()
                and (row['state'] != 'completed' or not row['work_item_id'].startswith('review:')
                     or review_result_ref(row) is not None or _worker_result_payload(row, outbox) is not None)
                and (row['outcome'] is None or RESULT_STATES.get(row['outcome']) == row['state']))


def _worker_result_payload(row, outbox):
    if not outbox:
        return None
    try:
        payload = json.loads(outbox['payload_json'])
        if (not isinstance(payload, dict) or payload.get('operation_id') != row['operation_id']
                or payload.get('state') != row['state']
                or payload.get('evidence_refs') != json.loads(row['evidence_refs'] or '[]')):
            return None
        summary = payload.get('summary')
        if row['result_summary_sha'] and (not isinstance(summary, str) or
                hashlib.sha256(summary.encode()).hexdigest() != row['result_summary_sha']):
            return None
        return payload
    except (ValueError, TypeError, AttributeError):
        return None


def _operator_result_payload(row, outbox):
    payload = _worker_result_payload(row, outbox)
    return payload if payload and payload.get('terminated_by') == 'operator' else None


def _worker_target_current(conn, row, outbox):
    if review_timed_out(conn, row):
        return False  # Repair or a later caller must never make this receipt deliverable.
    operator_result = _operator_result_payload(row, outbox)
    if (not outbox or outbox['task_ref'] != row['task_ref'] or
            outbox['local_id'] != 'cocodb-worker-' + row['operation_id'] or
            outbox['slot_role'] not in ('owner', 'secondary_owner') or
            not (operator_result or outbox['target_hapi_session_id'])):
        return False
    role = outbox['slot_role']
    if (not operator_result and current_epoch(conn, row['task_ref'], row['work_item_id']) > (row['owner_epoch'] or 0)):
        return False
    accepted = review_result_ref(row)
    if is_review_operation(conn, row) and outbox['state'] != 'invoked':
        review = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (row['operation_id'],)).fetchone()
        if not review or (review['task_ref'], review['work_item_id']) != (row['task_ref'], row['work_item_id']):
            return False
        if accepted and (any(review[key] != accepted.get(key) for key in
                             ('repo', 'pr', 'task_ref', 'work_item_id', 'reviewed_head', 'round', 'review_path')) or
                        any(accepted.get(key) != row[key] for key in (*REVIEW_CALLER_IDENTITY, 'hapi_session_id', 'native_session_id'))):
            return False
    slot = conn.execute(f'SELECT * FROM {slot_table(role)} WHERE task_ref=?', (row['task_ref'],)).fetchone()
    if (not slot or slot['status'] == 'stopped' or slot['owner_epoch'] != outbox['owner_epoch']
            or (slot['current_hapi_session_id'] != outbox['target_hapi_session_id'] and not (
                operator_result and outbox['state'] == 'pending' and outbox['target_hapi_session_id'] is None))):
        return False
    if operator_result and role == row['caller_slot_role'] and outbox['owner_epoch'] == (row['caller_owner_epoch'] or row['owner_epoch']):
        return True
    if slot['status'] == 'replacing':
        return False
    if (role, outbox['owner_epoch'], outbox['target_hapi_session_id']) == (
            row['caller_slot_role'], row['caller_owner_epoch'], row['caller_hapi_session_id']):
        return current_epoch(conn, row['task_ref'], role) <= outbox['owner_epoch']
    if is_review_operation(conn, row):
        return False  # The review result belongs only to its original caller.
    # A recorded secondary-to-primary fallback may legitimately retarget delivery.
    return bool(role == 'owner' and row['caller_slot_role'] == 'secondary_owner' and conn.execute(
        "SELECT 1 FROM owner_modes WHERE task_ref=? AND upgraded=1 AND upgrade_reason IN "
        "('agy_long_exhausted','operator_upgrade')", (row['task_ref'],)).fetchone())


def _worker_summary(conn, row, outbox):
    payload = _worker_result_payload(row, outbox)
    if payload:
        return payload.get('summary')
    event = conn.execute("SELECT payload_json FROM owner_events WHERE event_id=? AND task_ref=?",
                         ('worker:' + row['operation_id'], row['task_ref'])).fetchone()
    if event:
        try:
            payload = json.loads(event[0])
        except (ValueError, TypeError):
            return None
        summary = payload.get('summary') if isinstance(payload, dict) else None
        if isinstance(summary, str) and hashlib.sha256(summary.encode()).hexdigest() == row['result_summary_sha']:
            return summary
    return None


def _retire_operation_links(conn, row, now, *, allow_held=False):
    """Revoke obsolete authority, retaining worktree/branch evidence for recovery."""
    if row['state'] not in TERMINAL_STATES or (not allow_held and operation_held(conn, row)):
        return []
    changes = []
    if any(row[key] is not None for key in ('worker_credential_hash', 'worker_credential_issued_at', 'worker_process_marker')):
        conn.execute('UPDATE operations SET worker_credential_hash=NULL,worker_credential_issued_at=NULL,worker_process_marker=NULL '
                     'WHERE operation_id=?', (row['operation_id'],))
        changes.append('terminal_credentials')
    if conn.execute("""UPDATE owner_admission_intents SET lease_until=NULL,claim_version=claim_version+1,
        state=CASE WHEN state='reserved' THEN 'held' ELSE state END,
        reason=CASE WHEN state='reserved' THEN 'explicit_replace_required' ELSE reason END,updated_at=?
        WHERE operation_id=? AND task_ref=? AND lease_until IS NOT NULL""",
        (now, row['operation_id'], row['task_ref'])).rowcount:
        changes.append('admission_lease')
    outbox = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (row['operation_id'],)).fetchone()
    if not _has_worker_result(row, outbox) and conn.execute("""UPDATE worker_outbox SET state='stale_evidence'
        WHERE operation_id=? AND state!='stale_evidence' AND NOT EXISTS (SELECT 1 FROM holds h
            WHERE h.task_ref=worker_outbox.task_ref AND h.work_item_id='owner' AND h.held=1)""",
        (row['operation_id'],)).rowcount:
        changes.append('outbox_without_result')
    return changes


def _retire_owner_slot(conn, slot, role, status, reason, now):
    if root_held(conn, slot['task_ref']) or slot['status'] in ('held', 'stopped', 'replacing'):
        return False
    task_ref, epoch = slot['task_ref'], slot['owner_epoch']
    instance = conn.execute('SELECT * FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                            (task_ref, epoch, role)).fetchone()
    conn.execute(f'UPDATE {slot_table(role)} SET status=?,updated_at=? WHERE task_ref=? AND owner_epoch=?',
                 (status, now, task_ref, epoch))
    if instance and (instance['operation_id'] == slot['current_operation_id'] or
                     (slot['current_hapi_session_id'] and instance['hapi_session_id'] == slot['current_hapi_session_id'])):
        conn.execute("""UPDATE owner_instances SET ended_at=COALESCE(ended_at,?),credential_hash=NULL,
            credential_issued_at=NULL,process_marker=NULL WHERE task_ref=? AND owner_epoch=? AND slot_role=?""",
            (now, task_ref, epoch, role))
    conn.execute("""UPDATE owner_admission_intents SET lease_until=NULL,claim_version=claim_version+1,
        state='held',reason='explicit_replace_required',updated_at=? WHERE task_ref=? AND slot_role=?
        AND operation_id IS ? AND state='reserved'""", (now, task_ref, role, slot['current_operation_id']))
    conn.execute("""UPDATE worker_outbox SET state='stale_evidence' WHERE task_ref=? AND slot_role=?
        AND owner_epoch=? AND target_hapi_session_id=? AND state!='stale_evidence'
        AND NOT EXISTS (SELECT 1 FROM operations o JOIN holds h
            ON h.task_ref=o.task_ref AND h.work_item_id=o.work_item_id AND h.held=1
            WHERE o.operation_id=worker_outbox.operation_id)""",
        (task_ref, role, epoch, slot['current_hapi_session_id']))
    pool = instance['runtime'] if instance else None
    key = f'reconcile-owner:{task_ref}:{role}:{epoch}'
    owner_control_event(conn, 'task', 'owner_exited', task_ref=task_ref, pool=pool,
                        owner_epoch=epoch, reason=reason, event_id=key)
    if pool in ('claude', 'agy'):
        owner_control_event(conn, 'pool', 'capacity_available', pool=pool, reason=reason, event_id=key + ':capacity')
    return True


def _queue_worker_result(conn, row, summary, evidence_refs, *, new_result=False):
    """Repair result payloads without changing a delivery's localId or replaying an acknowledgement."""
    operation_id = row["operation_id"]
    if row['caller_slot_role'] not in ('owner', 'secondary_owner'):
        return False
    timeout = review_timed_out(conn, row)
    existing = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (operation_id,)).fetchone()
    if not timeout and _operator_result_payload(row, existing):
        valid = _worker_target_current(conn, row, existing) and existing['state'] in ('pending', 'failed', 'queued', 'unknown', 'invoked')
        if (existing['state'] != 'stale_evidence' and not valid and
                (existing['task_ref'] == row['task_ref'] or not root_held(conn, existing['task_ref']))):
            conn.execute("UPDATE worker_outbox SET state='stale_evidence' WHERE operation_id=?", (operation_id,))
        return True  # Keep the operator's authoritative receipt, not a late native result.
    if row['result_summary_sha'] and (not isinstance(summary, str) or
            hashlib.sha256(summary.encode()).hexdigest() != row['result_summary_sha']):
        summary = _worker_summary(conn, row, existing)
        if summary is None:
            return False  # A hash is evidence of a result, not the result itself.
    elif summary is None and existing and (payload := _worker_result_payload(row, existing)):
        summary = payload.get('summary')
    slot = conn.execute(f"SELECT * FROM {slot_table(row['caller_slot_role'])} WHERE task_ref=?",
                        (row["task_ref"],)).fetchone()
    current = bool(not timeout and slot and slot['status'] not in ('stopped', 'replacing') and row["caller_owner_epoch"] is not None and
                   row['caller_hapi_session_id'] and
                   row["caller_owner_epoch"] == slot["owner_epoch"] and
                   row["caller_hapi_session_id"] == slot["current_hapi_session_id"] and
                   operation_current(conn, row, allow_held=True))
    if review_result_ref(row) and row['caller_owner_epoch'] is None:
        # A direct legacy review has no original Owner audience, but await
        # can still read back the one durable result event.
        conn.execute("""INSERT OR IGNORE INTO owner_events (event_id,task_ref,owner_epoch,kind,payload_json,created_at,seq)
            VALUES (?,?,0,'worker_result',?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))""",
            ('worker:' + operation_id, row['task_ref'], json.dumps({'operation_id': operation_id,
             'state': row['state'], 'outbox_state': 'absent', 'summary': summary, 'evidence_refs': list(evidence_refs)},
             ensure_ascii=False), time.time()))
        return False
    out_state = "pending" if current else "stale_evidence"
    payload = {"operation_id": operation_id, "state": row["state"],
               "summary": summary, "evidence_refs": list(evidence_refs)}
    encoded = json.dumps(payload, ensure_ascii=False)
    queued = True
    if existing:
        old_state = existing['state']
        valid_target = _worker_target_current(conn, row, existing)
        same_payload = _worker_result_payload(row, existing) == payload
        if valid_target and old_state in ('pending', 'failed'):
            out_state = old_state
        elif valid_target and old_state in ('queued', 'unknown', 'invoked') and same_payload:
            out_state = old_state
        elif valid_target and old_state == 'stale_evidence' and new_result and existing['delivered_at'] is None:
            # Only a known unsent quarantine may resume; uncertain or invoked
            # identities remain historical even when their result arrives late.
            previous = conn.execute("""SELECT payload_json FROM owner_events WHERE task_ref=?
                AND kind='cross_table_divergence' AND json_extract(payload_json,'$.operation_id')=?
                ORDER BY seq DESC LIMIT 1""", (row['task_ref'], operation_id)).fetchone()
            prior_state = json.loads(previous[0]).get('previous_outbox_state') if previous else None
            out_state = 'pending' if prior_state in ('pending', 'failed') else 'stale_evidence'
        else:
            out_state = 'stale_evidence'
        if not (existing['task_ref'] != row['task_ref'] and root_held(conn, existing['task_ref'])):
            # A foreign task/target is quarantined, never retargeted. Keep its
            # old payload; the authoritative receipt below retains the result.
            conn.execute('UPDATE worker_outbox SET state=?,payload_json=? WHERE operation_id=?',
                         (out_state, encoded if existing['task_ref'] == row['task_ref'] else existing['payload_json'], operation_id))
    elif conn.execute('SELECT 1 FROM worker_outbox WHERE local_id=?', ('cocodb-worker-' + operation_id,)).fetchone():
        # The unique localId is already bound to another operation. Do not steal
        # that identity; persist the result receipt so a later repair can recover it.
        queued, out_state = False, 'stale_evidence'
    else:
        conn.execute("""INSERT INTO worker_outbox
        (operation_id,task_ref,owner_epoch,target_hapi_session_id,local_id,state,payload_json,slot_role)
        VALUES (?,?,?,?,?,?,?,?)""", (operation_id, row["task_ref"],
        row["caller_owner_epoch"], slot["current_hapi_session_id"] if current else None,
        "cocodb-worker-" + operation_id, out_state, encoded, row["caller_slot_role"]))
    conn.execute("""INSERT OR IGNORE INTO owner_events
        (event_id,task_ref,owner_epoch,kind,input_id,assignment_id,payload_json,created_at,seq)
        VALUES (?,?,?,?,?,?,?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))""", ("worker:" + operation_id, row["task_ref"],
        row["caller_owner_epoch"] or 0, "worker_result", None, None,
        json.dumps({"operation_id": operation_id, "state": row["state"],
                    "outbox_state": out_state, "summary_sha256": row["result_summary_sha"],
                    "summary": summary, "evidence_refs": list(evidence_refs)}, ensure_ascii=False), time.time()))
    return queued


def recover_completed(path, operation_id, summary=None):
    """Reconcile a terminal worker only with a confirmed native result, never reopen it."""
    with transaction(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
        if row is None or row["kind"] != "worker" or row["state"] != "completed":
            raise ValueError("completed worker required")
        if is_review_operation(conn, row):
            return dict(row)  # Never infer a review result from an old terminal row.
        if _operator_result_payload(row, conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (operation_id,)).fetchone()):
            return dict(row)
        if summary and row["outcome"] != "result_received":
            conn.execute("""UPDATE operations SET outcome='result_received',result_summary_sha=?,
                updated_at=? WHERE operation_id=?""",
                (hashlib.sha256(summary.encode()).hexdigest(), time.time(), operation_id))
            row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
            conn.execute("""UPDATE worker_outbox SET payload_json=? WHERE operation_id=?
                AND state IN ('pending','failed')""",
                (json.dumps({"operation_id": operation_id, "state": row["state"],
                             "summary": summary, "evidence_refs": json.loads(row["evidence_refs"] or "[]")},
                            ensure_ascii=False), operation_id))
        _queue_worker_result(conn, row, summary, json.loads(row["evidence_refs"] or "[]"))
        return dict(row)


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
def latest_operation(path, slot_id):
    """Read the authoritative latest attempt for a slot, including terminal attempts."""
    with connect(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE slot_id=? "
                           "ORDER BY attempt_no DESC LIMIT 1", (slot_id,)).fetchone()
    return dict(row) if row else None

def start_operation(path, values, parent_operation_id=None, adopt=False, caller=None, *, review_plan=None):
    """Atomically attach to a live slot or persist a new spawn intent."""
    with transaction(path) as conn:
        # Existing legacy operations remain readable and finishable. New managed
        # worker attempts require a current Owner; maintenance uses control actor.
        if caller is not None:
            require_caller(conn, caller, values["task_ref"])
            if caller.get("kind") == "tool" and caller.get("tool_work_item") != values["work_item_id"]:
                raise ValueError("tool_scope_denied")
        elif conn.execute("SELECT 1 FROM owner_slots WHERE task_ref=? UNION ALL SELECT 1 FROM secondary_owner_slots WHERE task_ref=?",
                          (values["task_ref"], values["task_ref"])).fetchone():
            raise ValueError("caller_required")
        if review_plan is not None:
            current = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?',
                                   (review_plan['repo'], review_plan['pr'])).fetchone()
            if not same_review(current, review_plan):
                raise ValueError('review_identity_changed')
            if current['operation_id']:
                reserved = conn.execute('SELECT * FROM operations WHERE operation_id=?', (current['operation_id'],)).fetchone()
                if not reserved or reserved['task_ref'] != values['task_ref'] or reserved['work_item_id'] != values['work_item_id']:
                    raise ValueError('review_identity_changed')
                return dict(reserved), False
            if current['state'] != 'planned':
                raise ValueError('review_identity_changed')

        def reserve_review(row):
            if review_plan is not None:
                if (row['kind'] != 'worker' or row['request_fingerprint'] != values['request_fingerprint'] or
                        row['task_ref'] != values['task_ref'] or row['work_item_id'] != values['work_item_id']):
                    raise ValueError('review_identity_changed')
                conn.execute("UPDATE reviews SET operation_id=?,state='dispatched',updated_at=? WHERE repo=? AND pr=?",
                             (row['operation_id'], time.time(), review_plan['repo'], review_plan['pr']))
                _operation_audit(conn, 'review-dispatch:' + row['operation_id'], row['task_ref'],
                    row['caller_owner_epoch'], 'review_dispatch',
                    review_dispatch_identity(review_plan, row), time.time())
        row = conn.execute("SELECT * FROM operations WHERE slot_id=? AND state IN "
                           "('intent','spawning','spawn_unknown','delivering',"
                           "'delivery_unknown','running')", (values["slot_id"],)).fetchone()
        if row:
            if values.get("kind") == "tool" and row["request_fingerprint"] != values["request_fingerprint"]:
                raise ValueError("tool_request_conflict")
            if parent_operation_id or adopt:
                raise ValueError("slot already has a live operation")
            reserve_review(row)
            return dict(row), False
        previous = conn.execute("SELECT * FROM operations WHERE slot_id=? "
                                "ORDER BY attempt_no DESC LIMIT 1", (values["slot_id"],)).fetchone()
        if parent_operation_id:
            if not previous or previous["operation_id"] != parent_operation_id:
                raise ValueError("retry requires the latest terminal operation")
        elif previous:
            if not adopt:
                raise ValueError("terminal slot requires explicit retry")
            parent_operation_id = previous["operation_id"]
        row = _insert_operation(conn, values, previous, parent_operation_id, caller)
        reserve_review(row)
        return row, True


def _insert_operation(conn, values, previous, parent_operation_id, caller):
    """Insert an attempt in an already validated, exclusive slot transaction."""
    now = time.time()
    conn.execute("""INSERT INTO operations
        (operation_id,slot_id,task_ref,work_item_id,attempt_no,parent_operation_id,
         state,request_fingerprint,machine_id,local_id,created_at,updated_at,owner_epoch,
         kind,caller_hapi_session_id,caller_owner_epoch,resolved_model,requested_tier,
         effort,resolver_evidence_json,permission_mode_effective,spawn_request_key)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (values["operation_id"], values["slot_id"], values["task_ref"],
         values["work_item_id"], 1 if not previous else previous["attempt_no"] + 1,
         parent_operation_id, "intent", values["request_fingerprint"],
         values["machine_id"], values["local_id"], now, now,
         current_epoch(conn, values["task_ref"], values["work_item_id"]),
         values.get("kind", "worker"), caller.get("hapi_session_id") if caller and
         caller.get("kind") in ("owner", "tool") else None,
         caller.get("owner_epoch") if caller and caller.get("kind") in ("owner", "tool") else None,
         values.get("resolved_model"), values.get("requested_tier"), values.get("effort"),
         values.get("resolver_evidence_json"), values.get("permission_mode_effective"),
         values.get("spawn_request_key")))
    conn.execute("UPDATE operations SET caller_slot_role=? WHERE operation_id=?",
                 (caller.get("slot_role", "owner") if caller else "owner", values["operation_id"]))
    if values.get("context_request_json") is not None:
        conn.execute("INSERT INTO context_worker_requests (request_json,operation_id) VALUES (?,?)",
                     (values["context_request_json"], values["operation_id"]))
    if values.get("worktree"):
        lease = conn.execute("SELECT * FROM worktree_leases WHERE worktree_path=? "
                             "AND status='active'", (os.path.normpath(values["worktree"]),)).fetchone()
        if lease:
            if lease["task_ref"] != values["task_ref"] or lease["work_item_id"] != values["work_item_id"]:
                raise ValueError("task_mismatch")
            conn.execute("UPDATE operations SET lease_id=? WHERE operation_id=?",
                         (lease["lease_id"], values["operation_id"]))
            conn.execute("UPDATE worktree_leases SET operation_id=? WHERE lease_id=?",
                         (values["operation_id"], lease["lease_id"]))
    row = conn.execute("SELECT * FROM operations WHERE operation_id=?",
                       (values["operation_id"],)).fetchone()
    return dict(row)


def update_operation(path, operation_id, state=None, *, expected=None, guarded=False, **fields):
    with transaction(path) as conn:
        return _update_operation(conn, operation_id, state, expected=expected, guarded=guarded, **fields)


def _update_operation(conn, operation_id, state=None, *, expected=None, guarded=False,
                      allow_held=False, **fields):
    allowed = {"hapi_session_id", "native_session_id", "local_id", "hapi_url", "last_error"}
    if set(fields) - allowed:
        raise ValueError("invalid operation field")
    row = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
    if not row or row['state'] in TERMINAL_STATES:
        return False
    if expected is not None and (not same_operation(row, expected) or row['state'] != expected['state']):
        return False
    if guarded and not operation_current(conn, row, allow_held=allow_held):
        return False
    if state is not None:
        fields["state"] = state
    for key in ('hapi_session_id', 'native_session_id', 'local_id'):
        if fields.get(key) is not None and row[key] not in (None, fields[key]):
            raise ValueError('session_conflict')
    fields = {key: value for key, value in fields.items() if row[key] != value}
    if not fields:
        return True
    # Polling the same queue or updating diagnostics is not new execution
    # progress. Neither is losing a previously observed delivery receipt.
    if (any(key in fields for key in ('hapi_session_id', 'native_session_id', 'local_id')) or
            'state' in fields and (state in TERMINAL_STATES or state in ('running', 'spawning') or
            state == 'delivering' and row['state'] in ('intent', 'spawning', 'spawn_unknown'))):
        fields['updated_at'] = time.time()
    if state in TERMINAL_STATES:
        # A failed launch must retire its consumed secret and runner identity atomically.
        fields.update(worker_credential_hash=None, worker_credential_issued_at=None,
                      worker_process_marker=None)
    columns = ",".join(f"{name}=?" for name in fields)
    params = list(fields.values())
    if state in TERMINAL_STATES:
        columns += ",finished_at=COALESCE(finished_at,?)"
        params.append(fields["updated_at"])
    return bool(conn.execute(f"UPDATE operations SET {columns} WHERE operation_id=? AND state=?",
                             (*params, operation_id, row['state'])).rowcount)


def record_agy_usage(path, session_id, msg_uuid, task_ref, model, input_tokens=0,
                     output_tokens=0, thinking_tokens=0, cache_read_tokens=0,
                     total_tokens=None, observed_at=None):
    """Idempotent provider-isolated usage; never accepts Claude/OpenAI models."""
    import re
    if not isinstance(model, str) or not re.fullmatch(r"gemini-[A-Za-z0-9_.-]+", model):
        raise ValueError("agy_model_forbidden")
    values = [input_tokens, output_tokens, thinking_tokens, cache_read_tokens]
    if total_tokens is None:
        total_tokens = sum(values)
    if any(type(value) is not int or value < 0 for value in [*values, total_tokens]):
        raise ValueError("invalid_agy_usage")
    if not session_id or not msg_uuid:
        raise ValueError("invalid_agy_usage_identity")
    if observed_at is not None and (not isinstance(observed_at, (int, float)) or isinstance(observed_at, bool)):
        raise ValueError("invalid_agy_usage_timestamp")
    if observed_at is not None and observed_at > 100_000_000_000:
        observed_at /= 1000  # HAPI message timestamps are milliseconds.
    with transaction(path) as conn:
        conn.execute("INSERT OR IGNORE INTO agy_usage_ledger VALUES (?,?,?,?,?,?,?,?,?,?)",
                     (session_id, msg_uuid, task_ref, model, *values, total_tokens,
                      time.time() if observed_at is None else observed_at))


def record_agy_messages(path, session_id, task_ref, messages):
    """Harvest HAPI round-summary events without touching a Claude ledger."""
    for message in messages:
        content = message.get("content")
        if isinstance(content, str):
            try:
                content = json.loads(content)
            except ValueError:
                continue
        for _ in range(5):
            if not isinstance(content, dict):
                break
            if content.get("type") == "round-summary":
                summary = content.get("summary", {})
                usage = summary.get("agy_usage")
                identity = message.get("uuid", message.get("id"))
                if isinstance(usage, dict) and identity:
                    record_agy_usage(path, session_id, identity, task_ref, summary.get("model"),
                        **{key: usage.get(key, 0) for key in ("input_tokens", "output_tokens", "thinking_tokens", "cache_read_tokens")},
                        total_tokens=usage.get("total_tokens"), observed_at=message.get("createdAt"))
                break
            content = content.get("data", content.get("content"))


def _operation_audit(conn, event_id, task_ref, epoch, kind, payload, now):
    conn.execute("""INSERT INTO owner_events
        (event_id,task_ref,owner_epoch,kind,payload_json,created_at,seq)
        VALUES (?,?,?,?,?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))""",
        (event_id, task_ref, epoch or 0, kind, json.dumps(payload, ensure_ascii=False), now))


def backfill_terminal_finished_at(path, *, dry_run=False, reason="terminal timestamp hygiene"):
    """Repair historical timestamps and audit the batch atomically, without schema changes."""
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("backfill reason is required")
    placeholders = ",".join("?" for _ in TERMINAL_STATES)
    context = connect(path) if dry_run else transaction(path)
    with context as conn:
        rows = list(conn.execute(f"""SELECT operation_id,
            COALESCE(updated_at,created_at,?) AS finished_at FROM operations
            WHERE state IN ({placeholders}) AND finished_at IS NULL ORDER BY operation_id""",
            (now := time.time(), *TERMINAL_STATES)))
        receipt = {"operation_type": "backfill_terminal_finished_at", "dry_run": dry_run,
                   "count": len(rows), "operation_ids": [row["operation_id"] for row in rows],
                   "backfilled_at": now, "reason": reason,
                   "records": [dict(row) for row in rows]}
        if rows and not dry_run:
            conn.executemany("UPDATE operations SET finished_at=? WHERE operation_id=?",
                             [(row["finished_at"], row["operation_id"]) for row in rows])
            event_id = "backfill-finished-at:" + hashlib.sha256(
                json.dumps(receipt, sort_keys=True).encode()).hexdigest()
            _operation_audit(conn, event_id, "__journal__", 0,
                             "backfill_terminal_finished_at", receipt, now)
        return receipt
