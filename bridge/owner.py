"""Owner JSON v1 journal and HAPI delivery. All input identities are durable."""

from contextlib import closing
from functools import partial
import hashlib
import hmac
import json
import logging
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.parse
import uuid
from datetime import datetime, timezone

from bridge import hapi, journal, task_lifecycle

TASK = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+#[1-9][0-9]*$")
SOURCES = {"github", "hapi", "worker", "control"}
RESOLVER = "/home/cclt/ObsNotes/cc_notes/AGENTS/scripts/model-resolver.mjs"
OWNER_CONTRACT_REVISION = 'p9-e1'
# Public aliases are compatible inputs, not a choice of server identity.
CONTRACT_REVISIONS = frozenset({OWNER_CONTRACT_REVISION, 'p10-v1'})
ADMISSION_LEASE_SECONDS = 120
ADMISSION_KEY = "(task_ref,slot_role,ticket_id,assignment_id,input_id)=(?,?,?,?,?)"


def _admission_key(data):
    data = dict(data)
    return (data['task_ref'], data.get('slot_role', 'owner'), data.get('ticket_id'),
            data.get('assignment_id'), data.get('input_id'))


def _admission_config(data):
    keys = ('task_ref', 'ticket_id', 'assignment_id', 'source_event_id', 'machine_id', 'directory',
            'contract_revision', 'input_id', 'text', 'facts_ref', 'owner_mode', 'slot_role', 'role',
            'tier', 'runtime', 'migration_id', 'expected_old_epoch', 'legacy_assignments')
    config = {key: data[key] for key in keys if key in data}
    if 'legacy_assignments' in config:
        if not isinstance(config['legacy_assignments'], list) or any(
                not isinstance(item, dict) for item in config['legacy_assignments']):
            raise ValueError('invalid legacy assignment')
        config['legacy_assignments'] = [{key: field(item, key) for key in ('ticket_id', 'assignment_id')}
                                        for item in config['legacy_assignments']]
    return config


def _queued_request(conn, task_ref, role, *, key=None):
    for row in conn.execute('SELECT * FROM owner_quota_queue WHERE task_ref=? ORDER BY queued_at,pool',
                            (task_ref,)):
        config = json.loads(row['start_json'])
        if config.get('slot_role', 'owner') == role and (key is None or _admission_key(config) == key):
            return row
    return None


def _admission_digest(config):
    # Effective routing and revision aliases may change during an authorized takeover.
    content = {name: value for name, value in config.items()
               if name not in ('owner_mode', 'runtime', 'role', 'tier', 'contract_revision')}
    content.setdefault('slot_role', 'owner')
    content.setdefault('facts_ref', [])
    content.setdefault('legacy_assignments', [])
    return hashlib.sha256(json.dumps(content, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def _admission_intent(conn, data, *, previous_directory=None):
    key = _admission_key(data)
    config = _admission_config(data)
    digest = _admission_digest(config)
    old = conn.execute('SELECT * FROM owner_admission_intents WHERE ' + ADMISSION_KEY, key).fetchone()
    mode = data.get('owner_mode') or ('single_neon' if data['runtime'] == 'agy' else 'single_opus')
    pool, now = data['runtime'], time.time()
    if old:
        expected = _admission_digest(dict(config, directory=previous_directory)) if previous_directory else digest
        if old['request_sha256'] != expected:
            raise ValueError('quota_queue_request_conflict')
        if old['state'] != 'cancelled' and (previous_directory or (old['mode'], old['pool']) != (mode, pool)):
            conn.execute('''UPDATE owner_admission_intents SET mode=?,pool=?,start_json=?,request_sha256=?,state='pending',
                            reason=NULL,lease_until=NULL,operation_id=NULL,claim_version=claim_version+1,
                            updated_at=? WHERE ''' + ADMISSION_KEY,
                         (mode, pool, json.dumps(config, ensure_ascii=False), digest, now, *key))
        else:
            return old
    else:
        queued = _queued_request(conn, key[0], key[1], key=key)
        queued_at = queued['queued_at'] if queued else now
        conn.execute('''INSERT INTO owner_admission_intents
            (task_ref,slot_role,ticket_id,assignment_id,input_id,request_sha256,start_json,
             mode,pool,state,queued_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,'pending',?,?)''',
            (*key, digest, json.dumps(config, ensure_ascii=False), mode, pool, queued_at, now))
    return conn.execute('SELECT * FROM owner_admission_intents WHERE ' + ADMISSION_KEY, key).fetchone()


def _set_admission_state(conn, intent, state, *, reason=None, lease=None, operation_id=None):
    # A blocked drain tick is not a fresh admission claim. Keep its version
    # and timestamp stable unless the reason, lease or operation changes.
    if state == 'quota_queued' and conn.execute('''SELECT 1 FROM owner_admission_intents
        WHERE claim_version=? AND state=? AND reason IS ? AND lease_until IS ?
        AND (? IS NULL OR operation_id=?) AND ''' + ADMISSION_KEY,
        (intent['claim_version'], state, reason, lease, operation_id, operation_id,
         *_admission_key(intent))).fetchone():
        return intent['claim_version']
    version = intent['claim_version'] + 1
    updated = conn.execute('''UPDATE owner_admission_intents SET state=?,reason=?,lease_until=?,
        operation_id=COALESCE(?,operation_id),claim_version=?,updated_at=?
        WHERE claim_version=? AND ''' + ADMISSION_KEY,
        (state, reason, lease, operation_id, version, time.time(), intent['claim_version'],
         *_admission_key(intent))).rowcount
    if not updated:
        raise ValueError('stale_admission_claim')
    return version


def _service_start(conn, data, pool=None):
    """Choose identity from the private journal, or the server's new-admission revision."""
    # Quota's internal admission probes may omit the revision; public start
    # and direct runtime start separately require the complete start contract.
    incoming = data.get('contract_revision', OWNER_CONTRACT_REVISION)
    if not isinstance(incoming, str) or incoming not in CONTRACT_REVISIONS:
        raise ValueError('contract_revision_incompatible')
    task_ref = data['task_ref']
    role = data.get('slot_role', 'secondary_owner' if data.get('role') == 'secondary_owner' else 'owner')
    mode = conn.execute('SELECT * FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
    slot = _slot(conn, task_ref, role)
    expected_pool = None
    if mode:
        expected_pool = 'agy' if mode['owner_mode'] == 'single_neon' or role == 'secondary_owner' else 'claude'
    elif slot and slot['status'] not in ('stopped', 'replacing'):
        instance = conn.execute('SELECT runtime FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                                (task_ref, slot['owner_epoch'], role)).fetchone()
        expected_pool = instance[0] if instance else None
    if expected_pool is None:
        queued_pools = [row['pool'] for row in conn.execute(
            'SELECT pool,start_json FROM owner_quota_queue WHERE task_ref=?', (task_ref,))
            if json.loads(row['start_json']).get('slot_role', 'owner') == role]
        if len(queued_pools) > 1:
            raise ValueError('owner_runtime_mismatch')
        expected_pool = queued_pools[0] if queued_pools else None
    if pool is not None and expected_pool is not None and pool != expected_pool:
        raise ValueError('owner_runtime_mismatch')
    pool = expected_pool or pool or ('agy' if data.get('runtime') == 'agy' else 'claude')
    if data.get('runtime', pool) != pool:
        raise ValueError('owner_runtime_mismatch')
    persisted = conn.execute('SELECT start_json FROM owner_quota_queue WHERE task_ref=? AND pool=?',
                             (task_ref, pool)).fetchone()
    if persisted and json.loads(persisted[0]).get('slot_role', 'owner') != role:
        persisted = None
    live = slot and slot['status'] not in ('stopped', 'replacing')
    pending = (role == 'owner' and not slot and mode and _fallback_mode(conn, task_ref)
               and mode['upgrade_state'] in ('provisioning', 'quota_queued')
               and _slot(conn, task_ref, 'secondary_owner'))
    # A mode row outlives its slot. It preserves replay/restart identity, but
    # does not grant a later replacement or migration the old revision.
    if not persisted and mode and (live or pending):
        persisted = (mode['start_json'],)
    revision = field(json.loads(persisted[0]), 'contract_revision') if persisted else OWNER_CONTRACT_REVISION
    if revision not in CONTRACT_REVISIONS:
        raise ValueError('contract_revision_incompatible')
    return dict(data, contract_revision=revision)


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


def _validate_start_fields(data):
    task(data)
    for name in ('ticket_id', 'assignment_id', 'input_id', 'text',
                 'source_event_id', 'machine_id'):
        field(data, name)
    if not os.path.isabs(field(data, 'directory')):
        raise ValueError('directory must be absolute')
    if field(data, 'contract_revision') not in CONTRACT_REVISIONS:
        raise ValueError('contract_revision_incompatible')
    facts = data.get('facts_ref', [])
    if not isinstance(facts, list) or any(not isinstance(ref, str) for ref in facts):
        raise ValueError('facts_ref must be string array')


def resolve(role, tier, runner=subprocess.run):
    from bridge import tool_roles
    if role in tool_roles.REGISTRY:
        return tool_roles.resolve(role, tier)
    target = {"owner": "neon" if tier == "neon" else "opus_claude",
              "neon_owner": "neon", "secondary_owner": "neon", "code": "sol", "worker": "luna",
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
    if target == "neon":
        validate_neon(data)
    return data


def validate_neon(model):
    value = model.get("resolved_id", model.get("execution_target"))
    target = model.get("execution_target")
    if model.get("runtime") != "agy" or not isinstance(value, str) or not re.fullmatch(r"gemini-.*-neon-high", value) or target != value:
        raise ValueError("agy_model_forbidden")


def _event(conn, task_ref, epoch, kind, input_id=None, assignment_id=None, payload=None, *, event_id=None):
    # event_id is an identity; seq is the transaction-ordered cursor.
    event_id = event_id or uuid.uuid4().hex
    conn.execute("""INSERT INTO owner_events
        (event_id,task_ref,owner_epoch,kind,input_id,assignment_id,payload_json,created_at,seq)
        VALUES (?,?,?,?,?,?,?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))""",
        (event_id, task_ref, epoch, kind, input_id, assignment_id,
         json.dumps(payload or {}, ensure_ascii=False), time.time()))
    return event_id


def _input(conn, task_ref, epoch, ticket_id, assignment_id, item, held, slot_role="owner"):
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
        if row["input_id"] != input_id or row["payload_sha256"] != digest or\
                row["source"] != source or row["source_event_id"] != source_event_id or row["slot_role"] != slot_role:
            raise ValueError("input identity conflict")
        return dict(row)
    cursor = conn.execute("""INSERT INTO owner_inputs
        (task_ref,owner_epoch,ticket_id,assignment_id,input_id,source,source_event_id,
         payload_sha256,text,state,received_at,slot_role) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
        (task_ref, epoch, ticket_id, assignment_id, input_id, source, source_event_id,
         digest, text, "held" if held else "accepted", time.time(), slot_role))
    local_id = "cocodb-owner-input-" + str(cursor.lastrowid)
    conn.execute("UPDATE owner_inputs SET local_id=? WHERE id=?", (local_id, cursor.lastrowid))
    _event(conn, task_ref, epoch, "accepted", input_id, assignment_id,
           {"local_id": local_id, "state": "held" if held else "accepted"})
    return dict(conn.execute("SELECT * FROM owner_inputs WHERE id=?", (cursor.lastrowid,)).fetchone())


def _receipt(row):
    return {"input_id": row["input_id"], "local_id": row["local_id"], "state": row["state"]}


def _brief_key(ticket_id, epoch):
    return f'assignment:{ticket_id}:e{epoch}'


def _brief_input(row):
    """Only assignment identities, never arbitrary control/origin/worker inputs."""
    ticket_id, assignment_id = row['ticket_id'], row['assignment_id']
    return bool(row['source'] == 'control' and ticket_id and assignment_id and row['input_id'] in (
        _brief_key(ticket_id, row['owner_epoch']), f'assignment:{ticket_id}',
        f'assignment:{ticket_id}:{assignment_id}'))


BRIEF_INPUT_SQL = """(source='control' AND ticket_id IS NOT NULL AND assignment_id IS NOT NULL
    AND input_id IN ('assignment:' || ticket_id || ':e' || owner_epoch,
                     'assignment:' || ticket_id, 'assignment:' || ticket_id || ':' || assignment_id))"""


def _brief_receipt(row):
    # An ACK or queued-state observation alone is not native invocation evidence.
    return {key: row[key] for key in ('task_ref', 'ticket_id', 'assignment_id', 'slot_role',
        'owner_epoch', 'input_id', 'source', 'source_event_id', 'local_id', 'payload_sha256',
        'state', 'received_at', 'invoked_at', 'finished_at')}


def _brief_invoked(row):
    return row['invoked_at'] is not None or (row['state'] == 'turn_ended' and row['finished_at'] is not None)


def _slot(conn, task_ref, slot_role="owner"):
    return conn.execute(f"SELECT * FROM {journal.slot_table(slot_role)} WHERE task_ref=?", (task_ref,)).fetchone()


def _mode_change_busy(conn, task_ref):
    for role in ('owner', 'secondary_owner'):
        slot = _slot(conn, task_ref, role)
        if slot and slot['status'] != 'stopped':
            return True
    return conn.execute("SELECT 1 FROM owner_admission_intents WHERE task_ref=? AND state='reserved' LIMIT 1",
                        (task_ref,)).fetchone() is not None


def _mode_reset_post_stop(conn, task_ref):
    """Only the private mode reset may treat a fenced operator replacement as idle."""
    replaceable = set()
    for role in ('owner', 'secondary_owner'):
        slot = _slot(conn, task_ref, role)
        if not slot or slot['status'] == 'stopped':
            continue
        if slot['status'] != 'replacing':
            return False
        # stop(operator_replace) leaves the old operation on the slot, bumps
        # its epoch and records each predecessor assignment's replacement.
        # Neither the replacing status nor a cancelled operation alone
        # distinguishes it from shutdown or secondary invalidation.
        assignments = conn.execute("""SELECT a.ticket_id,a.assignment_id
            FROM owner_instances i
            JOIN operations o ON o.operation_id=i.operation_id
                AND o.task_ref=i.task_ref AND o.owner_epoch=i.owner_epoch
            JOIN owner_assignments a ON a.task_ref=i.task_ref
                AND a.slot_role=i.slot_role AND a.owner_epoch=i.owner_epoch
            JOIN owner_events e ON e.task_ref=a.task_ref AND e.assignment_id=a.assignment_id
                AND e.owner_epoch=i.superseded_by_epoch
            WHERE i.task_ref=? AND i.slot_role=? AND i.operation_id=?
                AND i.superseded_by_epoch=? AND i.owner_epoch<i.superseded_by_epoch
                AND i.ended_at IS NOT NULL AND o.state='cancelled' AND a.state='ended'
                AND e.kind='assignment_replacement_pending'
                AND CASE WHEN json_valid(e.payload_json) THEN
                    json_extract(e.payload_json,'$.reason')='operator_replace'
                    AND json_extract(e.payload_json,'$.slot_role')=i.slot_role
                    AND json_extract(e.payload_json,'$.previous_epoch')=i.owner_epoch
                    AND json_extract(e.payload_json,'$.ticket_id')=a.ticket_id END""",
            (task_ref, role, slot['current_operation_id'], slot['owner_epoch'])).fetchall()
        if not assignments:
            return False
        replaceable.update((role, slot['current_operation_id'], row['ticket_id'], row['assignment_id'])
                           for row in assignments)
    # Reserved intents have no stop reason in v21. Each must belong to
    # the cancelled predecessor and its recorded replacement assignment.
    return bool(replaceable) and all(tuple(row) in replaceable for row in conn.execute(
        """SELECT slot_role,operation_id,ticket_id,assignment_id FROM owner_admission_intents
           WHERE task_ref=? AND state='reserved'""", (task_ref,)))


def _admission_route(mode, role):
    runtime = 'agy' if mode == 'single_neon' or role == 'secondary_owner' else 'claude'
    return dict(owner_mode=mode, runtime=runtime, tier='neon' if runtime == 'agy' else 'opus',
                slot_role=role, role=role)


def _converge_idle_route(conn, task_ref, mode, *, preferred_key=None):
    """Move waiting work with the mode CAS, keeping displaced heads as intents."""
    queued = [(row, json.loads(row['start_json'])) for row in conn.execute(
        'SELECT * FROM owner_quota_queue WHERE task_ref=? ORDER BY queued_at,pool', (task_ref,))]
    heads = {}
    # v21 has one queue head per task and pool. Keep start's matching head if
    # present, otherwise the oldest; every displaced key remains replayable.
    for row, request in sorted(queued, key=lambda item: _admission_key(item[1]) != preferred_key):
        key = _admission_key(request)
        config = _admission_config(dict(request, **_admission_route(mode, key[1])))
        intent = conn.execute('SELECT state,request_sha256 FROM owner_admission_intents WHERE ' + ADMISSION_KEY,
                              key).fetchone()
        if intent is None:
            # Legacy queue rows can predate the per-key admission ledger.
            intent = _admission_intent(conn, config)
        if intent['state'] == 'cancelled':
            continue
        if intent['request_sha256'] != _admission_digest(config):
            raise ValueError('quota_queue_request_conflict')
        if key[1] != 'secondary_owner' or mode == 'dual_opus_neon':
            heads.setdefault(config['runtime'], (json.dumps(config, ensure_ascii=False), row['reason'], row['queued_at']))

    intents = conn.execute("""SELECT * FROM owner_admission_intents WHERE task_ref=?
        AND state IN ('pending','quota_queued','held')""", (task_ref,)).fetchall()
    now = time.time()
    for intent in intents:
        role = intent['slot_role']
        config = _admission_config(dict(json.loads(intent['start_json']), **_admission_route(mode, role)))
        reason = intent['reason'] if intent['reason'] == 'explicit_replace_required' else None
        if role == 'secondary_owner' and mode != 'dual_opus_neon':
            reason = 'secondary_owner_requires_dual'
        conn.execute("""UPDATE owner_admission_intents SET mode=?,pool=?,start_json=?,state=?,reason=?,
            lease_until=NULL,operation_id=NULL,claim_version=claim_version+1,updated_at=? WHERE """ + ADMISSION_KEY,
            (mode, config['runtime'], json.dumps(config, ensure_ascii=False), 'held' if reason else 'pending',
             reason, now, *_admission_key(intent)))
    if queued:
        # v21's PRIMARY KEY(pool,task_ref) permits exactly one head per pool.
        # Invalidate the old drain claims intentionally: after rerouting, only a
        # fresh claim may promote a rewritten head. In-flight drainers skip
        # stale_admission_claim; all displaced admission keys remain durable.
        deleted = conn.executemany('DELETE FROM owner_quota_queue WHERE task_ref=? AND pool=?',
                                   ((task_ref, row['pool']) for row, _ in queued)).rowcount
        if deleted != len(queued):
            raise ValueError('quota_queue_head_conflict')
        conn.executemany('INSERT INTO owner_quota_queue (task_ref,pool,start_json,reason,queued_at) VALUES (?,?,?,?,?)',
                         ((task_ref, pool, *head) for pool, head in heads.items()))


def _mode_change_event(conn, task_ref, reason, payload, *, event_id=None):
    event_id = _event(conn, task_ref, journal.current_epoch(conn, task_ref, 'owner'),
                      'owner_mode_changed', payload=payload, event_id=event_id)
    journal.owner_control_event(conn, 'task', 'owner_mode_changed', task_ref=task_ref,
                                reason=reason, event_id=event_id)
    return event_id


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
        if old["ticket_id"] != ticket_id or old["task_ref"] != data["task_ref"] or old["owner_epoch"] != epoch or old["slot_role"] != data.get("slot_role", "owner"):
            raise ValueError("assignment identity conflict")
        if old["state"] == "ended":
            raise ValueError("assignment_ended")
    else:
        conn.execute("INSERT INTO owner_assignments (ticket_id,assignment_id,task_ref,owner_epoch,state,slot_role) VALUES (?,?,?,?,?,?)",
                     (ticket_id, assignment_id, data["task_ref"], epoch, state, data.get("slot_role", "owner")))


def _quota_exhausted(conn, slot, slot_role='owner'):
    from bridge import quota
    instance = conn.execute('SELECT runtime FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                            (slot['task_ref'], slot['owner_epoch'], slot_role)).fetchone()
    return bool(instance and instance[0] in ('agy', 'claude') and (
        quota.exhausted_until(conn, instance[0]) or
        instance[0] == 'agy' and _fallback_mode(conn, slot['task_ref'])))


AGY_FALLBACK_REASON = 'agy_long_exhausted'
OPERATOR_UPGRADE_REASON = 'operator_upgrade'


def _fallback_mode(conn, task_ref):
    return conn.execute("SELECT 1 FROM owner_modes WHERE task_ref=? AND upgraded=1 AND upgrade_reason IN (?,?)",
                        (task_ref, AGY_FALLBACK_REASON, OPERATOR_UPGRADE_REASON)).fetchone() is not None


def _secondary_wait(reason='agy_exhausted'):
    return {'status': 'suppressed', 'reason': reason,
            'review_todo': {'executor': 'looper', 'backend': 'MCP',
                            'requirement': 'Delegate independent cross-family review; do not wait for Neon.'}}


def _ensure_quota_fallback(path, task_ref, client=None, resolver=None):
    from bridge import quota
    with journal.connect(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        if journal.root_held(conn, task_ref):
            return None
        needed = quota.agy_long_exhausted(conn)
    if needed:
        result = maybe_upgrade(path, task_ref, AGY_FALLBACK_REASON, client, resolver or resolve, explicit=True)
        if result:
            return result
    # Reconcile the existing upgrade's transaction/provisioning gap, including
    # concurrent triggers and a process restart after demotion was committed.
    with journal.connect(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        if journal.root_held(conn, task_ref):
            return None
        mode = conn.execute('SELECT * FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
        pending = (_fallback_mode(conn, task_ref) and mode['upgrade_state'] == 'provisioning'
                   and _slot(conn, task_ref, 'secondary_owner') and not _slot(conn, task_ref) and
                   not conn.execute("SELECT 1 FROM owner_quota_queue WHERE task_ref=? AND pool='claude'", (task_ref,)).fetchone())
    if pending:
        blocked = task_lifecycle.gate(path, task_ref)
        if blocked:
            return blocked
        result = _start(path, _upgrade_request(mode), client, resolver or resolve)
        if result.get('reason') == 'task_terminal':
            return result
        _adopt_fallback_inputs(path, task_ref)
        with journal.transaction(path) as conn:
            conn.execute('UPDATE owner_modes SET upgrade_state=? WHERE task_ref=?',
                         ('quota_queued' if result['status'] == 'quota_queued' else
                          'failed' if result['status'] == 'failed' else 'provisioning', task_ref))
        return {'owner_mode': 'dual_opus_neon', 'upgraded': True, 'primary': result}
    return None


def _upgrade_request(mode):
    config = json.loads(mode['start_json'])
    _validate_start_fields(config)
    return dict(config, owner_mode='dual_opus_neon', slot_role='owner', role='owner', runtime='claude', tier='opus',
                assignment_id=config['assignment_id'] + ':upgrade', input_id=config['input_id'] + ':upgrade',
                source_event_id=config['source_event_id'] + ':upgrade',
                text=mode['receipt_text'] + '\n请经签名出口发布升级回执，然后审阅原任务：\n' + config['text'])


def _adopt_fallback_inputs(path, task_ref):
    """Keep durable input/assignment identities while Claude takes over."""
    with journal.transaction(path) as conn:
        if task_lifecycle.terminal(conn, task_ref) or not _fallback_mode(conn, task_ref):
            return
        primary = _slot(conn, task_ref)
        if not primary:
            return
        conn.execute("UPDATE owner_assignments SET slot_role='owner',owner_epoch=? WHERE task_ref=? AND slot_role='secondary_owner'",
                     (primary['owner_epoch'], task_ref))
        # A brief's epoch is part of its logical identity. In particular, a
        # claimed/unknown brief must not become a resendable held input on takeover.
        conn.execute(f"""UPDATE owner_inputs SET slot_role='owner',owner_epoch=?,
            state=CASE WHEN invoked_at IS NULL AND state IN ('accepted','held','queued','unknown')
                       THEN 'held' ELSE state END WHERE task_ref=? AND slot_role='secondary_owner'
                       AND NOT {BRIEF_INPUT_SQL}""",
                     (primary['owner_epoch'], task_ref))


DELIVERY_KEY = 'id=? AND task_ref=? AND assignment_id IS ? AND input_id=? AND owner_epoch=? AND slot_role=?'


def _delivery_key(row):
    return (row['id'], row['task_ref'], row['assignment_id'], row['input_id'],
            row['owner_epoch'], row['slot_role'])


def _delivery_blocked(conn, row, reason):
    # At most one audit row per input identity, epoch and guard reason, even
    # across daemon restarts and arbitrarily many blocked ticks.
    event_id = 'delivery-blocked:' + hapi.digest(json.dumps((*_delivery_key(row), reason)))
    if not conn.execute('SELECT 1 FROM owner_events WHERE event_id=?', (event_id,)).fetchone():
        _event(conn, row['task_ref'], row['owner_epoch'], 'delivery_blocked',
               row['input_id'], row['assignment_id'],
               {'reason': reason, 'local_id': row['local_id'], 'slot_role': row['slot_role']}, event_id=event_id)
    return _receipt(row)


def _current_input_instance(row, instance):
    # This is a non-retroactive boundary, not the daemon's startup time:
    # a recovered input must have been created for this very instance and
    # have the unambiguous row-ID-based local ID used by current producers.
    return bool(instance and instance['ended_at'] is None and instance['superseded_by_epoch'] is None
                and row['received_at'] >= instance['started_at']
                and row['local_id'] == 'cocodb-owner-input-' + str(row['id']))


def _brief_assignment(conn, row, *, active=True):
    assignment = conn.execute('''SELECT * FROM owner_assignments WHERE task_ref=? AND ticket_id=?
        AND assignment_id=? AND owner_epoch=? AND slot_role=?''',
        tuple(row[key] for key in ('task_ref', 'ticket_id', 'assignment_id', 'owner_epoch', 'slot_role'))).fetchone()
    return assignment if assignment and (not active or assignment['state'] != 'ended') else None


def _brief_context(conn, row, expected_slot=None):
    """Fence both admission and the native invocation at the current primary instance."""
    ref, epoch, role = row['task_ref'], row['owner_epoch'], row['slot_role']
    slot = _slot(conn, ref, role)
    if (role != 'owner' or not slot or slot['owner_epoch'] != epoch
            or journal.current_epoch(conn, ref, role) > epoch
            or (expected_slot and any(slot[k] != expected_slot[k] for k in (
                'current_hapi_session_id', 'current_native_session_id', 'current_operation_id')))):
        raise ValueError('stale_owner_epoch')
    if task_lifecycle.terminal(conn, ref):
        raise ValueError('task_terminal')
    if journal.root_held(conn, ref) or slot['status'] == 'held':
        raise ValueError('owner_held')
    if slot['status'] != 'ready':
        raise ValueError('slot_not_ready')
    instance = conn.execute('SELECT * FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                            (ref, epoch, role)).fetchone()
    binding = conn.execute('SELECT * FROM bindings WHERE session_id=?', (slot['current_native_session_id'],)).fetchone()
    operation = conn.execute('SELECT * FROM operations WHERE operation_id=?', (slot['current_operation_id'],)).fetchone()
    if (not _authenticated_slot(slot, instance) or instance['ended_at'] is not None
            or instance['superseded_by_epoch'] is not None or instance['role'] != role
            or instance['operation_id'] != slot['current_operation_id'] or not binding
            or (binding['task_ref'], binding['work_item_id'], binding['owner_epoch'], binding['mode']) != (ref, role, epoch, 'managed')
            or not operation or (operation['task_ref'], operation['work_item_id'], operation['owner_epoch'],
                operation['kind'], operation['hapi_session_id'], operation['native_session_id']) !=
               (ref, role, epoch, 'owner', slot['current_hapi_session_id'], slot['current_native_session_id'])
            or operation['state'] not in journal.LIVE_STATES):
        raise ValueError('slot_not_authenticated')
    if not _brief_assignment(conn, row):
        raise ValueError('assignment_inactive')
    if _quota_exhausted(conn, slot, role):
        raise ValueError('quota_exhausted')
    return slot, instance


def _find_brief(conn, identity, text):
    """Resolve both UNIQUE keys together, and only explicit legacy brief identities.

    An old assignment on the same ticket/epoch may be ended. Its row is still
    the authority for readback, but never acquires the new assignment's send fence.
    """
    ref, ticket_id, epoch, role = (identity[k] for k in ('task_ref', 'ticket_id', 'owner_epoch', 'slot_role'))
    key, prefix = _brief_key(ticket_id, epoch), f'assignment:{ticket_id}'
    rows = conn.execute('''SELECT * FROM owner_inputs WHERE task_ref=?
        AND (input_id=? OR (source='control' AND source_event_id=?))''', (ref, key, key)).fetchall()
    if len(rows) > 1 or (rows and (rows[0]['input_id'], rows[0]['source'], rows[0]['source_event_id']) != (key, 'control', key)):
        raise ValueError('brief input identity conflict')
    # Legacy assignment (including assignment-ID-suffixed) keys are only
    # candidates in this epoch; an origin trigger or unrelated control is not.
    rows.extend(conn.execute('''WITH legacy_keys(key) AS (
        SELECT ? UNION ALL SELECT ? || ':' || assignment_id FROM owner_assignments
        WHERE task_ref=? AND ticket_id=? AND owner_epoch=? AND slot_role=?)
        SELECT * FROM owner_inputs WHERE task_ref=? AND owner_epoch=? AND input_id!=?
        AND (input_id IN (SELECT key FROM legacy_keys) OR input_id=? || ':' || assignment_id
            OR (source='control' AND source_event_id IN (SELECT key FROM legacy_keys)))''',
        (prefix, prefix, ref, ticket_id, epoch, role, ref, epoch, key, prefix)).fetchall())
    if not rows:
        return None
    digest = hashlib.sha256(text.encode()).hexdigest()
    row = rows[0]
    if (len(rows) != 1 or not _brief_input(row) or (row['ticket_id'], row['owner_epoch'], row['slot_role']) != (ticket_id, epoch, role)
            or not row['source_event_id'] or not row['local_id'] or row['text'] != text
            or row['payload_sha256'] != digest or not _brief_assignment(conn, row, active=False)):
        raise ValueError('brief input identity conflict')
    return row


def _deliver_one(path, row, slot, client, *, recovery=False):
    slot_role = row['slot_role']
    key = _delivery_key(row)
    with journal.transaction(path) as conn:
        fresh = conn.execute('SELECT * FROM owner_inputs WHERE ' + DELIVERY_KEY, key).fetchone()
        if not fresh:
            return _receipt(row)
        row = dict(fresh)
        brief = _brief_input(row)
        if (row['invoked_at'] is not None or row['state'] in ('invoked', 'turn_ended', 'failed')
                or recovery and row['state'] == 'held'):
            return _receipt(row)
        if row['source'] == 'control' and _formal_review_wake(conn, row['task_ref'], row['source_event_id']):
            return _delivery_blocked(conn, row, 'formal_review_result_outbox')
        if brief:
            try:
                _, instance = _brief_context(conn, row, slot)
            except ValueError as exc:
                return _delivery_blocked(conn, row, str(exc))
            if not _current_input_instance(row, instance):
                return _delivery_blocked(conn, row, 'historical_input')
            # A legacy held brief may already have crossed the HTTP gap.
            # Unlike normal held inputs, do not infer that another POST is safe.
            if row['state'] == 'held':
                return _delivery_blocked(conn, row, 'brief_held_uncertain')
        if task_lifecycle.terminal(conn, row['task_ref']):
            return dict(_delivery_blocked(conn, row, 'task_terminal'), status='held', reason='task_terminal')
        current = _slot(conn, row['task_ref'], slot_role)
        if (not current or current['owner_epoch'] != row['owner_epoch']
                or current['current_hapi_session_id'] != slot['current_hapi_session_id']
                or journal.current_epoch(conn, row['task_ref'], slot_role) > row['owner_epoch']):
            return _delivery_blocked(conn, row, 'stale_owner_epoch')
        if journal.root_held(conn, row['task_ref']):
            return _delivery_blocked(conn, row, 'root_held')
        if current['status'] != 'ready' or not current['current_native_session_id'] or not current['current_hapi_session_id']:
            return _delivery_blocked(conn, row, 'slot_not_ready')
        context = conn.execute("""SELECT slot_id,generation FROM context_handoffs WHERE
            successor_operation_id=? AND kind='owner' AND status='provisioning'""",
            (current['current_operation_id'],)).fetchone()
        if context and row['source_event_id'] != f"context-handoff:{context['slot_id']}:{context['generation']}":
            return _delivery_blocked(conn, row, 'context_handoff_pending')
        if _quota_exhausted(conn, current, slot_role):
            return _delivery_blocked(conn, row, 'quota_exhausted')
        if recovery or row['state'] == 'accepted':
            instance = conn.execute('SELECT * FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                                    (row['task_ref'], row['owner_epoch'], slot_role)).fetchone()
            # Existing explicit delivery paths can create a fresh input on a
            # legacy slot without an instance record. Automatic recovery
            # never infers provenance for such a slot.
            if (row['local_id'] != 'cocodb-owner-input-' + str(row['id']) or
                    (recovery or instance is not None) and not _current_input_instance(row, instance)):
                return _delivery_blocked(conn, row, 'historical_input')
            if recovery and not _authenticated_slot(current, instance):
                return _delivery_blocked(conn, row, 'slot_not_authenticated')
            if recovery and row['assignment_id'] is not None and not conn.execute('''SELECT 1 FROM owner_assignments
                WHERE task_ref=? AND owner_epoch=? AND slot_role=? AND assignment_id=? AND ticket_id=? AND state!='ended' ''',
                (row['task_ref'], row['owner_epoch'], slot_role, row['assignment_id'], row['ticket_id'])).fetchone():
                return _delivery_blocked(conn, row, 'assignment_inactive')
        slot = dict(current)
        sending = row['state'] in ('accepted', 'held')
        expected_state = row['state']
        if sending:
            # Commit the delivery claim BEFORE the remote POST. Unknown is
            # deliberately non-resendable: a crash in the HTTP gap can only
            # be resolved by HAPI's queued-state or the native prompt hook.
            if not conn.execute("UPDATE owner_inputs SET state='unknown' WHERE " + DELIVERY_KEY +
                                ' AND state=? AND invoked_at IS NULL', (*key, expected_state)).rowcount:
                return _receipt(row)
            expected_state = 'unknown'
    if brief and sending:
        # Recheck after committing the claim. Hold/replacement may race the
        # HTTP call itself; the native hook also enforces this fence. Never
        # reset an already committed claim to accepted/held on either race.
        with journal.transaction(path) as conn:
            fresh = conn.execute('SELECT * FROM owner_inputs WHERE ' + DELIVERY_KEY, key).fetchone()
            if not fresh or fresh['state'] != 'unknown' or fresh['invoked_at'] is not None:
                return _receipt(fresh or row)
            try:
                _brief_context(conn, fresh, slot)
            except ValueError as exc:
                return _delivery_blocked(conn, fresh, str(exc))
    endpoint = hapi.session_path(slot["current_hapi_session_id"])
    lookup = {"local_id": row["local_id"], "hapi_session_id": slot["current_hapi_session_id"]}
    try:
        if not sending:
            state = hapi.queued_state(client, lookup)
            status = "invoked" if state == "running" and not brief else\
                     "queued" if state in ("running", "delivering") else "unknown"
        else:
            response = client.post(endpoint + "/messages", {
                "text": "cocodb-owner-input:" + row["local_id"] + "\n" + row["text"],
                "localId": row["local_id"]})
            status = "queued" if isinstance(response, dict) and response.get("ok") is True else "failed"
    except hapi.HapiError as exc:
        # A failed status lookup cannot reject a previously accepted POST.
        status = ("unknown" if exc.unknown else "failed") if sending else expected_state
    if recovery and sending and status == 'queued' and not brief:
        try:
            observed = hapi.queued_state(client, lookup)
            if observed == 'running':
                status = 'invoked'
        except hapi.HapiError:
            pass  # ACK is durable; a later tick can confirm invocation.
    with journal.transaction(path) as conn:
        current = _slot(conn, row["task_ref"], slot_role)
        if (not current or current['owner_epoch'] != row['owner_epoch']
                or current['current_hapi_session_id'] != slot['current_hapi_session_id']):
            return _receipt(row)
        if brief:
            fresh = conn.execute('SELECT * FROM owner_inputs WHERE ' + DELIVERY_KEY, key).fetchone()
            if not fresh:
                return _receipt(row)
            try:
                _brief_context(conn, fresh, slot)
            except ValueError as exc:
                return _delivery_blocked(conn, fresh, str(exc))
        # Do not overwrite an invocation (or a hold) established by another
        # reconciler or the native hook while the HTTP request was in flight.
        changed = (sending or status != expected_state) and conn.execute(
            "UPDATE owner_inputs SET state=?,invoked_at=CASE WHEN ?='invoked' THEN ? ELSE invoked_at END WHERE "
            + DELIVERY_KEY + ' AND state=? AND invoked_at IS NULL',
            (status, status, time.time(), *key, expected_state)).rowcount
        if changed:
            _event(conn, row["task_ref"], row["owner_epoch"], "invoked" if status == "invoked" else
                   "failed" if status == "failed" else "accepted", row["input_id"], row["assignment_id"],
                   {"state": status, "local_id": row["local_id"]})
        fresh = conn.execute('SELECT * FROM owner_inputs WHERE ' + DELIVERY_KEY, key).fetchone()
        receipt = _receipt(fresh or row)
    if changed and status == "failed" and slot_role == "owner" and not brief:
        upgrade = maybe_upgrade(path, row["task_ref"], "failed: input delivery rejected", client)
        if upgrade:
            receipt["upgrade"] = upgrade
    return receipt


AGY_ACP_READY_SECONDS = 25


def _bootstrap_text(operation_id):
    return ("cocodb-owner-bootstrap:" + operation_id +
            "\n等待身份绑定；此消息不得执行工具或业务动作。")


def _replacement_request(conn, data, slot):
    if not slot:
        return data, None
    role = data.get('slot_role', 'owner')
    event = conn.execute("""SELECT payload_json FROM owner_events
        WHERE task_ref=? AND owner_epoch=? AND assignment_id=?
        AND kind='assignment_replacement_pending' ORDER BY seq DESC LIMIT 1""",
        (data['task_ref'], slot['owner_epoch'], data['assignment_id'])).fetchone()
    if not event:
        return data, None
    pending = json.loads(event['payload_json'])
    if (pending['ticket_id'] != data['ticket_id'] or pending['slot_role'] != role or
            pending['reason'] != 'operator_replace' or pending['previous_epoch'] >= slot['owner_epoch']):
        raise ValueError('assignment identity conflict')
    # A rollback may invalidate the epoch reserved by stop.
    epoch = (max(slot['owner_epoch'], journal.current_epoch(conn, data['task_ref'], role) + 1)
             if slot['status'] == 'replacing' else slot['owner_epoch'])
    return dict(data, **{key: data[key] + ':e' + str(epoch) for key in
                         ('assignment_id', 'input_id', 'source_event_id')}), pending


def _replacement_alias(conn, intent, data, pending):
    # A cancelled predecessor may replay only its current, non-cancelled successor.
    return pending and intent['reason'] == 'operator_replace' and conn.execute(
        "SELECT 1 FROM owner_admission_intents WHERE state!='cancelled' AND " + ADMISSION_KEY,
        _admission_key(data)).fetchone()


def _complete_replacement(conn, intent, data, row, epoch, pending):
    if row['owner_epoch'] != epoch or _admission_key(row) != _admission_key(data):
        raise ValueError('input identity conflict')
    if _admission_key(intent) == _admission_key(data):
        return intent
    # A private mode reset deliberately reopens the original admission key and
    # preserves its historical input. Recognize the audit between this fence
    # and replacement creation, not a sticky mode label or a later reset.
    if conn.execute("""WITH fence AS (SELECT task_ref,seq FROM owner_events
        WHERE task_ref=? AND assignment_id=? AND kind='assignment_replacement_pending'
        ORDER BY seq LIMIT 1)
        SELECT 1 FROM fence f JOIN owner_events e ON e.task_ref=f.task_ref AND e.seq>f.seq
        JOIN owner_control_events c ON c.event_id=e.event_id
        WHERE e.kind='owner_mode_changed' AND c.reason='operator_reset'
        AND NOT EXISTS (SELECT 1 FROM owner_events r WHERE r.task_ref=f.task_ref
            AND r.kind='assignment_replaced' AND r.seq>f.seq AND r.seq<e.seq
            AND json_extract(r.payload_json,'$.slot_role')=?) LIMIT 1""",
        (intent['task_ref'], intent['assignment_id'], intent['slot_role'])).fetchone():
        return intent
    # Preserve the old key and its request evidence as a cancelled alias; carry
    # admission age and any outstanding claim to the canonical lifecycle key.
    config = _admission_config(data)
    conn.execute("""INSERT INTO owner_admission_intents
        (task_ref,slot_role,ticket_id,assignment_id,input_id,request_sha256,start_json,
         mode,pool,state,queued_at,updated_at,reason,operation_id,lease_until,claim_version)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING""",
        (*_admission_key(config), _admission_digest(config), json.dumps(config, ensure_ascii=False),
         *(intent[key] for key in ('mode','pool','state','queued_at','updated_at','reason',
                                  'operation_id','lease_until','claim_version'))))
    successor = _admission_intent(conn, data)
    if successor['state'] == 'cancelled':
        raise ValueError('assignment_ended')
    _set_admission_state(conn, intent, 'cancelled', reason='operator_replace')
    previous = conn.execute("SELECT * FROM owner_inputs WHERE " + ADMISSION_KEY + """
        AND owner_epoch=? AND source='control' AND source_event_id=? AND payload_sha256=? AND text=?
        AND state IN ('accepted','held') AND invoked_at IS NULL AND finished_at IS NULL
        AND EXISTS (SELECT 1 FROM owner_assignments a WHERE a.assignment_id=owner_inputs.assignment_id
            AND a.task_ref=owner_inputs.task_ref AND a.ticket_id=owner_inputs.ticket_id
            AND a.slot_role=owner_inputs.slot_role AND a.owner_epoch=owner_inputs.owner_epoch AND a.state='ended')""",
        (*_admission_key(intent), pending['previous_epoch'], json.loads(intent['start_json'])['source_event_id'],
         row['payload_sha256'], row['text'])).fetchone()
    if previous:
        conn.execute("UPDATE owner_inputs SET state='failed',finished_at=? WHERE id=?", (time.time(), previous['id']))
        _event(conn, previous['task_ref'], previous['owner_epoch'], 'failed', previous['input_id'],
               previous['assignment_id'], {'state': 'failed', 'local_id': previous['local_id'],
               'reason': 'operator_replace', 'replacement_assignment_id': row['assignment_id'],
               'replacement_input_id': row['input_id']})
    queued = _queued_request(conn, intent['task_ref'], intent['slot_role'], key=_admission_key(intent))
    if queued:
        conn.execute('DELETE FROM owner_quota_queue WHERE pool=? AND task_ref=?', (queued['pool'], intent['task_ref']))
    return successor


def _start_slot(path, data, client=None, resolver=resolve, *, drain_claim=None):
    _validate_start_fields(data)
    slot_role = data.get("slot_role", "owner")
    task_ref = task(data)
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    input_id, text = field(data, "input_id"), field(data, "text")
    field(data, "source_event_id")
    machine, directory = field(data, "machine_id"), field(data, "directory")
    if not os.path.isabs(directory):
        raise ValueError("directory must be absolute")
    if data.get("role") not in ("owner", "secondary_owner") or data.get("tier") not in ("opus", "neon"):
        raise ValueError("owner role/tier required")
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
    from bridge import quota
    with journal.connect(path) as conn:
        data = _service_start(conn, data)
        held = journal.root_held(conn, task_ref)
        exhausted = quota.exhausted_until(conn, data['runtime'])
    if not held:
        if data["runtime"] == "claude":
            if exhausted:
                quota.sync_claude_rate_limits(path)
            else:
                quota.sync_claude_usage(path, client)
        elif data["runtime"] == "agy" and not exhausted:
            quota.sync_agy_usage(path, client)
    with journal.transaction(path) as conn:
        data = _service_start(conn, data)
        if task_lifecycle.terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        mode = conn.execute('SELECT owner_mode FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
        if mode and data.get('owner_mode', mode[0]) != mode[0]:
            raise ValueError('owner_mode_conflict')
        admission_data = data
        intent = _admission_intent(conn, admission_data)
        held = journal.root_held(conn, task_ref)
        old = _slot(conn, task_ref, slot_role)
        requested_assignment = assignment_id
        data, replacement = _replacement_request(conn, data, old)
        if intent['state'] == 'cancelled':
            if not _replacement_alias(conn, intent, data, replacement):
                return {'status': 'failed', 'error_code': 'assignment_ended', 'task_ref': task_ref}
            admission_data, intent = data, _admission_intent(conn, data)
        assignment_id, input_id = data['assignment_id'], data['input_id']
        if old and migration_id:
            current_migration = conn.execute(f"SELECT migration_id FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role='{slot_role}'",
                                             (task_ref, old["owner_epoch"])).fetchone()
            if current_migration and current_migration[0] != migration_id:
                raise ValueError("migration_id_conflict")
        if old and old["status"] == "stopped" and not data.get("migration_id"):
            _set_admission_state(conn, intent, 'held', reason='explicit_replace_required')
            return {"status": "failed", "owner_epoch": old["owner_epoch"],
                    "hapi_session_id": old["current_hapi_session_id"],
                    "native_session_id": old["current_native_session_id"],
                    "hapi_url": None, "operation_id": old["current_operation_id"],
                    "input": {"local_id": None, "state": "unknown"},
                    "error_code": "explicit_replace_required"}
        if old and old["status"] not in ("stopped", "replacing"):
            epoch = old["owner_epoch"]
            _assign(conn, data, epoch)
            held = journal.root_held(conn, task_ref) or old["status"] == "held" or _quota_exhausted(conn, old, slot_role)
            row = _input(conn, task_ref, epoch, ticket_id, assignment_id,
                         {"input_id": input_id, "source": "control", "source_event_id": data["source_event_id"],
                          "text": text, "payload_sha256": digest}, held, slot_role)
            if replacement:
                intent = _complete_replacement(conn, intent, data, row, epoch, replacement)
                admission_data = json.loads(intent['start_json'])
            slot = dict(old)
            attached = True
            operation = conn.execute('SELECT state FROM operations WHERE operation_id=?',
                                     (slot['current_operation_id'],)).fetchone()
            context_reserved = conn.execute("SELECT 1 FROM context_handoffs WHERE successor_operation_id=? AND kind='owner' AND status='provisioning'",
                                           (slot['current_operation_id'],)).fetchone()
            if operation and operation[0] == 'intent' and intent['operation_id'] == slot['current_operation_id'] and not context_reserved:
                if held:
                    _set_admission_state(conn, intent, 'held', reason='root_held')
                elif intent['lease_until'] is None or intent['lease_until'] <= time.time():
                    claim = _set_admission_state(conn, intent, 'reserved', lease=time.time()+ADMISSION_LEASE_SECONDS)
                    attached = False
            else:
                _set_admission_state(conn, intent, 'held' if held else 'reserved',
                                     reason='root_held' if held else None, operation_id=slot['current_operation_id'])
                queued = _queued_request(conn, task_ref, slot_role)
                if queued and _admission_key(json.loads(queued['start_json'])) == _admission_key(intent):
                    conn.execute('DELETE FROM owner_quota_queue WHERE pool=? AND task_ref=?', (queued['pool'], task_ref))
        else:
            queued = _queued_request(conn, task_ref, slot_role)
            if held:
                _set_admission_state(conn, intent, 'held', reason='root_held')
                if queued:
                    return {'status': 'quota_queued', 'reason': queued['reason'], 'task_ref': task_ref}
                return {'status': 'held', 'reason': 'root_held', 'task_ref': task_ref}
            if (queued and (queued['pool'], queued['draining_at']) != drain_claim and
                    queued['draining_at'] is not None and queued['draining_at'] > time.time()-ADMISSION_LEASE_SECONDS):
                _set_admission_state(conn, intent, 'quota_queued', reason=queued['reason'])
                return {'status': 'quota_queued', 'reason': queued['reason'], 'task_ref': task_ref}
            if data["runtime"] == "agy" or (data["runtime"] == "claude" and slot_role == "owner"):
                queued = (quota.admit_agy if data["runtime"] == "agy" else quota.admit)(conn, admission_data)
                if queued:
                    _set_admission_state(conn, intent, 'quota_queued', reason=queued['reason'])
                    return queued
            epoch = (max(old["owner_epoch"], journal.current_epoch(conn, task_ref, slot_role) + 1)
                     if old and old["status"] == "replacing" else
                     max(journal.current_epoch(conn, task_ref, slot_role),
                         old["owner_epoch"] if old else 0) + 1)
            if data.get("expected_old_epoch") is not None and data["expected_old_epoch"] != (old["owner_epoch"] if old else 0):
                raise ValueError("migration_epoch_conflict")
            if old and old["status"] == "replacing" and epoch != old["owner_epoch"]:
                # Rollback may invalidate the epoch reserved by stop. Keep the
                # predecessor pointing at the replacement actually being created.
                conn.execute("UPDATE owner_instances SET superseded_by_epoch=? WHERE task_ref=? AND superseded_by_epoch=? AND slot_role=?",
                             (epoch, task_ref, old["owner_epoch"], slot_role))
            conn.execute("DELETE FROM circuit_breakers WHERE task_ref=?", (task_ref,))
            operation_id = str(uuid.uuid4())
            conn.execute(f"""INSERT INTO {journal.slot_table(slot_role)} VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(task_ref) DO UPDATE SET owner_epoch=excluded.owner_epoch,
                current_hapi_session_id=NULL,current_native_session_id=NULL,
                current_operation_id=excluded.current_operation_id,status=excluded.status,
                updated_at=excluded.updated_at,previous_session_id={journal.slot_table(slot_role)}.current_hapi_session_id""",
                (task_ref, epoch, None, None, operation_id, "held" if held else "provisioning", time.time(),
                 old["current_hapi_session_id"] if old else None))
            conn.execute("""INSERT INTO owner_instances
                (task_ref,owner_epoch,operation_id,started_at,migration_id,worktree,slot_role,role,runtime) VALUES (?,?,?,?,?,?,?,?,?)""",
                (task_ref, epoch, operation_id, time.time(), migration_id, directory, slot_role, slot_role, data["runtime"]))
            attempt = conn.execute("SELECT COALESCE(MAX(attempt_no),0)+1 FROM operations WHERE slot_id=?",
                                   ("owner:" + task_ref + (":secondary" if slot_role == "secondary_owner" else ""),)).fetchone()[0]
            conn.execute("""INSERT INTO operations
                (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,
                 request_fingerprint,machine_id,local_id,created_at,updated_at,owner_epoch,kind,
                 spawn_request_key) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (operation_id, "owner:" + task_ref + (":secondary" if slot_role == "secondary_owner" else ""), task_ref, slot_role, attempt, "intent",
                 hashlib.sha256((task_ref + str(epoch) + data["contract_revision"]).encode()).hexdigest(),
                 machine, "cocodb-owner-bootstrap-" + operation_id, time.time(), time.time(),
                 epoch, "owner", "owner:" + task_ref + (":secondary" if slot_role == "secondary_owner" else "") + ":" + str(epoch)))
            _assign(conn, data, epoch)
            if old and old['status'] == 'replacing':
                # Old assignment termination, replacement creation and audit commit together,
                # including callers that already supplied a fresh assignment identity.
                predecessor = conn.execute('SELECT assignment_id FROM owner_assignments WHERE task_ref=? AND ticket_id=? AND slot_role=? AND owner_epoch<? ORDER BY owner_epoch DESC LIMIT 1',
                                           (task_ref, ticket_id, slot_role, epoch)).fetchone()
                conn.execute("UPDATE owner_assignments SET state='ended' WHERE task_ref=? AND ticket_id=? "
                             "AND slot_role=? AND assignment_id!=?", (task_ref, ticket_id, slot_role, assignment_id))
                _event(conn, task_ref, epoch, 'assignment_replaced', assignment_id=assignment_id,
                       payload={'previous_assignment_id': predecessor[0] if predecessor else None,
                                'assignment_id': assignment_id, 'ticket_id': ticket_id, 'slot_role': slot_role})
                if replacement and epoch != old['owner_epoch']:
                    _event(conn, task_ref, epoch, 'assignment_replacement_pending', assignment_id=requested_assignment,
                           payload=replacement)
            for legacy in data.get("legacy_assignments", []):
                if not isinstance(legacy, dict):
                    raise ValueError("invalid legacy assignment")
                _assign(conn, {"task_ref": task_ref, "ticket_id": field(legacy, "ticket_id"),
                               "assignment_id": field(legacy, "assignment_id"), "slot_role": slot_role}, epoch, "waiting")
            row = _input(conn, task_ref, epoch, ticket_id, assignment_id,
                         {"input_id": input_id, "source": "control", "source_event_id": data["source_event_id"],
                          "text": text, "payload_sha256": digest}, held, slot_role)
            if replacement:
                intent = _complete_replacement(conn, intent, data, row, epoch, replacement)
                admission_data = json.loads(intent['start_json'])
            slot = dict(_slot(conn, task_ref, slot_role))
            claim = _set_admission_state(conn, intent, 'reserved', lease=time.time()+ADMISSION_LEASE_SECONDS,
                                         operation_id=operation_id)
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
    sent = False
    try:
        tier, runtime = data["tier"], data["runtime"]
        model = resolver(slot_role, tier)
        if runtime == "agy":
            validate_neon(model)
        elif model["runtime"] != "claude":
            raise ValueError("owner resolver runtime mismatch")
        permission = "always-proceed" if runtime == "agy" else "bypassPermissions"
        body = hapi.spawn_body(directory, runtime, model["execution_target"], permission, model.get("effort"))
        with journal.transaction(path) as conn:
            if task_lifecycle.terminal(conn, task_ref):
                return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
            intent = conn.execute('SELECT * FROM owner_admission_intents WHERE ' + ADMISSION_KEY,
                                  _admission_key(admission_data)).fetchone()
            if journal.root_held(conn, task_ref):
                if intent['claim_version'] == claim:
                    _set_admission_state(conn, intent, 'held', reason='root_held')
                return {'status': 'held', 'reason': 'root_held', 'task_ref': task_ref}
            if intent['claim_version'] != claim or not intent['lease_until'] or intent['lease_until'] <= time.time():
                return {'status': 'provisioning', 'owner_epoch': epoch, 'task_ref': task_ref}
            current = _slot(conn, task_ref, slot_role)
            if (not current or current['owner_epoch'] != epoch or current['status'] in ('stopped', 'replacing')
                    or current['current_operation_id'] != slot['current_operation_id']):
                raise ValueError('stale_owner')
            launch = conn.execute('SELECT * FROM operations WHERE operation_id=?', (slot['current_operation_id'],)).fetchone()
            if not launch or not journal.operation_current(conn, launch):
                raise ValueError('stale_owner')
            sent = conn.execute("""UPDATE operations SET state='spawning',resolved_model=?,requested_tier=?,
                effort=?,resolver_evidence_json=?,permission_mode_effective=?,updated_at=?
                WHERE operation_id=? AND state='intent'""", (model["execution_target"], tier, model.get("effort"),
                json.dumps(model, ensure_ascii=False), permission, time.time(),
                slot["current_operation_id"])).rowcount
            if not sent:
                return {'status': 'provisioning', 'owner_epoch': epoch, 'task_ref': task_ref}
            claim = _set_admission_state(conn, intent, 'reserved')
        result, _ = client.post_with_raw("/api/machines/" + urllib.parse.quote(machine, safe="") + "/spawn", body)
        if result.get("type") != "success" or not result.get("sessionId"):
            raise ValueError("spawn_response_invalid")
    except hapi.HapiError as exc:
        status = "spawn_unknown" if exc.unknown else "failed"
        compatibility = hapi.incompatibility_code(exc)
        error = "spawn_unknown" if exc.unknown else "rate_limited" if exc.retry_after is not None else\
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
            intent = conn.execute('SELECT * FROM owner_admission_intents WHERE ' + ADMISSION_KEY,
                                  _admission_key(admission_data)).fetchone()
            current = _slot(conn, task_ref, slot_role)
            if task_lifecycle.terminal(conn, task_ref):
                return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
            if not current or current['owner_epoch'] != epoch or (not sent and intent['claim_version'] != claim):
                return {'status': 'provisioning', 'owner_epoch': epoch, 'task_ref': task_ref}
            launch = conn.execute('SELECT * FROM operations WHERE operation_id=?', (slot['current_operation_id'],)).fetchone()
            if (not launch or launch['state'] not in ('intent', 'spawning') or
                    not journal.operation_current(conn, launch, allow_held=True)):
                return {'status': 'provisioning', 'owner_epoch': epoch, 'task_ref': task_ref}
            if status != 'spawn_unknown':
                _owner_exited(conn, current, slot_role, 'spawn_failed')
            conn.execute(f"UPDATE {journal.slot_table(slot_role)} SET status=?,updated_at=? WHERE task_ref=? AND owner_epoch=?",
                         ("unknown" if status == "spawn_unknown" else "stopped", time.time(), task_ref, epoch))
            journal._update_operation(conn, slot["current_operation_id"],
                "spawn_unknown" if status == "spawn_unknown" else
                "incompatible" if compatibility else "spawn_failed", expected=launch, last_error=error)
            _event(conn, task_ref, epoch, "failed", input_id, assignment_id, {"error_code": error})
        return {"status": status, "owner_epoch": epoch, "hapi_session_id": None,
                "native_session_id": None, "hapi_url": None, "operation_id": slot["current_operation_id"],
                "input": {"local_id": row["local_id"], "state": "unknown" if status == "spawn_unknown" else "accepted"},
                "error_code": error, "retry_after": retry_after}
    return publish_spawned_owner(path, slot, row, result['sessionId'], machine, runtime, client,
                                 held=held)


def publish_spawned_owner(path, slot, row, session, machine, runtime, client, *, held=False, on_publish=None):
    """Publish a reserved Owner session and perform its existing native bootstrap."""
    task_ref, epoch = slot['task_ref'], slot['owner_epoch']
    slot_role = row['slot_role']
    with journal.transaction(path) as conn:
        current = _slot(conn, task_ref, slot_role)
        launch = conn.execute('SELECT * FROM operations WHERE operation_id=?', (slot['current_operation_id'],)).fetchone()
        if (not current or current["owner_epoch"] != epoch or current['current_operation_id'] != slot['current_operation_id']
                or not launch or launch['state'] != 'spawning'
                or not journal.operation_current(conn, launch, allow_held=True)):
            raise ValueError("stale_owner")
        if on_publish is not None and conn.execute('SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?',
                                                   (session, launch['operation_id'])).fetchone():
            journal._update_operation(conn, launch['operation_id'], 'spawn_unknown', expected=launch,
                                      guarded=True, allow_held=True, last_error='context_session_conflict')
            return {'status': 'unknown', 'owner_epoch': epoch, 'task_ref': task_ref, 'operation_id': launch['operation_id']}
        journal._update_operation(conn, launch['operation_id'], 'delivering', expected=launch,
            guarded=True, allow_held=True, hapi_session_id=session,
            hapi_url=client.base + '/sessions/' + urllib.parse.quote(session, safe=''))
        conn.execute(f"UPDATE {journal.slot_table(slot_role)} SET current_hapi_session_id=?,updated_at=? WHERE task_ref=?",
                     (session, time.time(), task_ref))
        conn.execute(f"UPDATE owner_instances SET hapi_session_id=? WHERE task_ref=? AND owner_epoch=? AND slot_role='{slot_role}'",
                     (session, task_ref, epoch))
        if on_publish is not None:
            on_publish(conn, session)
        launch = dict(conn.execute('SELECT * FROM operations WHERE operation_id=?', (launch['operation_id'],)).fetchone())
        if journal.operation_held(conn, launch) or current['status'] == 'held':
            return {'status': 'held', 'owner_epoch': epoch, 'task_ref': task_ref, 'operation_id': launch['operation_id']}
    # Start the SDK query so its SessionStart hook can establish the native ID.
    # This bootstrap has no business task content. The real input remains durable
    # and is sent only after the hook has bound the native session.
    try:
        info = client.get(hapi.session_path(session))
        metadata = info.get("session", {}).get("metadata", {}) if isinstance(info, dict) else {}
        pid = metadata.get("hostPid") if isinstance(metadata, dict) else None
        started = metadata.get("hostStartMarker") if isinstance(metadata, dict) else None
        if not isinstance(metadata, dict) or metadata.get("startedBy") != "runner" or metadata.get("machineId") != machine or\
                not isinstance(pid, int) or pid <= 1 or not isinstance(started, str) or not started:
            raise hapi.HapiError("runner_marker_unavailable", unknown=True)
        with journal.transaction(path) as conn:
            current = _slot(conn, task_ref, slot_role)
            if not current or current["owner_epoch"] != epoch or current["current_hapi_session_id"] != session:
                raise ValueError("stale_owner")
            live = conn.execute('SELECT * FROM operations WHERE operation_id=?', (launch['operation_id'],)).fetchone()
            if not journal.same_operation(live, launch) or live['state'] != 'delivering' or not journal.operation_current(conn, live):
                return {'status': 'held' if live and journal.operation_held(conn, live) else 'provisioning',
                        'owner_epoch': epoch, 'task_ref': task_ref, 'operation_id': launch['operation_id']}
            conn.execute(f"UPDATE owner_instances SET process_marker=? WHERE task_ref=? AND owner_epoch=? AND slot_role='{slot_role}'",
                         (f"{pid}:{started}", task_ref, epoch))
        if runtime == "agy":
            for _ in range(int(AGY_ACP_READY_SECONDS / 0.1)):
                meta = info.get("session", {}).get("metadata", {})
                if meta.get("agyProtocol") == "acp" and meta.get("agySessionId"):
                    break
                time.sleep(0.1)
                info = client.get(hapi.session_path(session))
            else:
                raise hapi.HapiError("agy_acp_not_ready", unknown=True)
        with journal.connect(path) as conn:
            live = conn.execute('SELECT * FROM operations WHERE operation_id=?', (launch['operation_id'],)).fetchone()
            if not journal.same_operation(live, launch) or live['state'] != 'delivering' or not journal.operation_current(conn, live):
                return {'status': 'held' if live and journal.operation_held(conn, live) else 'provisioning',
                        'owner_epoch': epoch, 'task_ref': task_ref, 'operation_id': launch['operation_id']}
        ack = client.post(hapi.session_path(session) + "/messages", {
            "text": _bootstrap_text(slot["current_operation_id"]),
            "localId": "cocodb-owner-bootstrap-" + slot["current_operation_id"]})
        if not isinstance(ack, dict) or ack.get("ok") is not True:
            raise hapi.HapiError("bootstrap rejected", unknown=True)
    except hapi.HapiError:
        with journal.transaction(path) as conn:
            if not journal._update_operation(conn, launch['operation_id'], 'delivery_unknown',
                    expected=launch, guarded=True, last_error='bootstrap_unknown'):
                # Native bootstrap may already have committed before a lost ACK.
                live = conn.execute('SELECT * FROM operations WHERE operation_id=?', (launch['operation_id'],)).fetchone()
                return {'status': 'created' if live and live['state'] == 'running' else 'unknown',
                        'owner_epoch': epoch, 'task_ref': task_ref, 'operation_id': launch['operation_id'],
                        'hapi_session_id': session, 'hapi_url': launch['hapi_url'],
                        'native_session_id': live['native_session_id'] if live else None,
                        'input': {'local_id': row['local_id'], 'state': row['state']},
                        'error_code': None if live and live['state'] == 'running' else 'bootstrap_unknown'}
            conn.execute(f"UPDATE {journal.slot_table(slot_role)} SET status='unknown' WHERE task_ref=? AND owner_epoch=? AND current_operation_id=?",
                         (task_ref, epoch, launch['operation_id']))
        return {"status": "unknown", "owner_epoch": epoch, "hapi_session_id": session,
                "native_session_id": None, "hapi_url": client.base + "/sessions/" + urllib.parse.quote(session, safe=""),
                "operation_id": slot["current_operation_id"], "input": {"local_id": row["local_id"],
                "state": "accepted"}, "error_code": "bootstrap_unknown"}
    live = journal.operation(path, launch['operation_id'])
    return {"status": "held" if held else "created", "owner_epoch": epoch,
            "hapi_session_id": session, "native_session_id": live['native_session_id'],
            "hapi_url": client.base + "/sessions/" + urllib.parse.quote(session, safe=""),
            "operation_id": slot["current_operation_id"], "input": {"local_id": row["local_id"],
            "state": row["state"]}, "error_code": None}



def _start(path, data, client=None, resolver=resolve, *, drain_claim=None):
    result = _start_slot(path, data, client, resolver, drain_claim=drain_claim)
    local_id = result.get('input', {}).get('local_id')
    if local_id:
        with journal.connect(path) as conn:
            assignment = conn.execute('SELECT assignment_id FROM owner_inputs WHERE local_id=?', (local_id,)).fetchone()
        if assignment:
            result['assignment_id'] = assignment[0]
    if data.get("runtime") in ("claude", "agy"):
        from bridge import quota
        snapshot = (quota.evaluate_agy_quota if data["runtime"] == "agy" else quota.evaluate_quota)(path)
        result.update(quota=snapshot, dispatch_only=data["task_ref"] in snapshot["dispatch_only"])
    # Queue admission/restart reconciliation must complete the same operator
    # audit as the initial call, even if that process died after demotion.
    with journal.transaction(path) as conn:
        _record_operator_result(conn, data['task_ref'], result)
    return result


def _record_operator_result(conn, task_ref, result):
    audit_row = conn.execute("""SELECT e.event_id,e.payload_json FROM owner_events e
        JOIN owner_modes m ON m.task_ref=e.task_ref AND m.upgraded=1 AND m.upgrade_reason=?
        WHERE e.task_ref=? AND e.kind='operator_upgrade' ORDER BY e.seq DESC LIMIT 1""",
        (OPERATOR_UPGRADE_REASON, task_ref)).fetchone()
    if audit_row:
        audit = json.loads(audit_row['payload_json'])
        result.update(request_id=audit['request']['request_id'], event_id=audit_row['event_id'],
                      owner_mode='dual_opus_neon', upgraded=True)
        result.setdefault('owner_epoch', journal.current_epoch(conn, task_ref, 'owner'))
        audit.update(outcome=result['status'], result=result, after_epoch=result['owner_epoch'])
        conn.execute('UPDATE owner_events SET payload_json=? WHERE event_id=?',
                     (json.dumps(audit, ensure_ascii=False), audit_row['event_id']))


def _ensure_brief(path, data, client=None):
    """Admit a current authorized assignment brief, or read its original row.

    This branch deliberately does not call _assign or any routing/fallback
    operation. A failed/unknown send can only be reconciled by its original ID.
    """
    ref, ticket_id, assignment_id = task(data), field(data, 'ticket_id'), field(data, 'assignment_id')
    epoch, role = data.get('expected_owner_epoch'), data.get('slot_role', 'owner')
    items = data.get('inputs')
    if type(epoch) is not int or epoch <= 0 or role != 'owner':
        raise ValueError('brief expected owner epoch/slot required')
    if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict):
        raise ValueError('brief requires exactly one input')
    item = items[0]
    key, text = _brief_key(ticket_id, epoch), field(item, 'text')
    if (item.get('input_id'), item.get('source'), item.get('source_event_id')) != (key, 'control', key):
        raise ValueError('brief input identity conflict')
    if item.get('payload_sha256') != hashlib.sha256(text.encode()).hexdigest():
        raise ValueError('payload_sha256 mismatch')
    identity = dict(task_ref=ref, ticket_id=ticket_id, assignment_id=assignment_id, owner_epoch=epoch, slot_role=role)
    with journal.transaction(path) as conn:
        slot, _ = _brief_context(conn, identity)
        row = _find_brief(conn, identity, text)
        created = row is None
        if created:
            row = _input(conn, ref, epoch, ticket_id, assignment_id, item, False, role)
        row, slot = dict(row), dict(slot)
    if created:
        if client is None:
            try:
                client = hapi.Client()
            except (ValueError, hapi.HapiError):
                # Admission already committed. Return that evidence even if
                # the transport is unavailable; normal recovery owns the send.
                pass
        if client is not None:
            _deliver_one(path, row, slot, client)
        with journal.connect(path) as conn:
            row = conn.execute('SELECT * FROM owner_inputs WHERE ' + DELIVERY_KEY, _delivery_key(row)).fetchone()
            if not row:
                raise ValueError('brief input identity conflict')
    return dict(identity, status='ensured', receipts=[_brief_receipt(row)])


def deliver(path, data, client=None):
    if 'ensure_brief' in data:
        if data['ensure_brief'] is not True:
            raise ValueError('invalid ensure_brief')
        return _ensure_brief(path, data, client)
    slot_role = data.get("slot_role", "owner")
    task_ref = task(data)
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    items = data.get("inputs")
    if not isinstance(items, list) or not items:
        raise ValueError("inputs must be nonempty array")
    client = client or hapi.Client()
    if slot_role == 'owner':
        _ensure_quota_fallback(path, task_ref, client)
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref, slot_role)
        if not slot and slot_role == 'owner' and _fallback_mode(conn, task_ref):
            slot_role = 'secondary_owner'
            slot = _slot(conn, task_ref, slot_role)
            data = dict(data, slot_role=slot_role)
        if not slot:
            return {"status": "unrelated", "owner_epoch": None, "receipts": []}
        _assign(conn, data, slot["owner_epoch"])
        terminal = task_lifecycle.terminal(conn, task_ref)
        held = terminal or journal.root_held(conn, task_ref) or slot["status"] == "held" or _quota_exhausted(conn, slot, slot_role)
        rows = [_input(conn, task_ref, slot["owner_epoch"], ticket_id, assignment_id, item, held, slot_role)
                for item in items]
        slot = dict(slot)
    receipts = [_deliver_one(path, row, slot, client) for row in rows]
    if terminal or any(x.get('reason') == 'task_terminal' for x in receipts):
        return {'status': 'held', 'reason': 'task_terminal',
                'owner_epoch': slot['owner_epoch'], 'receipts': receipts}
    return {"status": "held" if held else "unknown" if slot["status"] == "unknown" or
            any(x["state"] == "unknown" for x in receipts) else "delivered",
            "owner_epoch": slot["owner_epoch"], "receipts": receipts}


def bind_native(path, data):
    slot_role = session_role(path, data.get("hapi_session_id"))
    task_ref = task(data)
    session = field(data, "hapi_session_id")
    native = field(data, "native_session_id" if data.get("native_session_id") else "conversationId")
    require_owner(path, task_ref, "bind-native", session=session, native=None,
                  expected_epoch=data.get("owner_epoch"))
    with journal.connect(path) as conn:
        instance = conn.execute("SELECT * FROM owner_instances WHERE hapi_session_id=?", (session,)).fetchone()
        current = _slot(conn, task_ref, slot_role)
        if (not current or (current['owner_epoch'], current['current_hapi_session_id']) != (data.get('owner_epoch'), session)
                or not instance or (instance['task_ref'], instance['owner_epoch'], instance['slot_role']) !=
                (task_ref, current['owner_epoch'], slot_role) or
                instance['ended_at'] is not None or instance['superseded_by_epoch'] is not None or
                instance['operation_id'] != current['current_operation_id']):
            raise ValueError("stale_owner")
        if (current['current_native_session_id'] not in (None, native) or
                instance['native_session_id'] not in (None, native)):
            raise ValueError("stale_owner")
        if task_lifecycle.terminal(conn, task_ref):
            raise ValueError('task_terminal')
    if not probe_environment():
        raise ValueError("owner_environment_probe_failed")
    if instance['runtime'] == "agy":
        info = hapi.Client().get(hapi.session_path(session))
        metadata = info.get("session", {}).get("metadata", {})
        if metadata.get("agyProtocol") != "acp" or not metadata.get("agySessionId"):
            raise ValueError("agy_native_not_ready")
        if metadata["agySessionId"] != native:
            raise ValueError("agy_native_session_mismatch")
    with journal.transaction(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            raise ValueError('task_terminal')
        slot = _slot(conn, task_ref, slot_role)
        if not slot or slot["current_hapi_session_id"] != session:
            raise ValueError("stale_owner")
        if slot["owner_epoch"] != data.get("owner_epoch"):
            raise ValueError("stale_owner")
        live = conn.execute("SELECT * FROM owner_instances WHERE hapi_session_id=?", (session,)).fetchone()
        if (slot['status'] not in ('ready', 'held', 'provisioning') or not live or
                (live['task_ref'], live['owner_epoch'], live['slot_role'], live['role']) !=
                (task_ref, slot['owner_epoch'], slot_role, slot_role) or
                live['ended_at'] is not None or live['superseded_by_epoch'] is not None or
                live['operation_id'] != slot['current_operation_id'] or live['operation_id'] != instance['operation_id'] or
                live['runtime'] != instance['runtime'] or live['credential_hash'] != instance['credential_hash'] or
                live['native_session_id'] not in (None, native) or
                slot['current_native_session_id'] not in (None, native)):
            raise ValueError("stale_owner")
        launch = conn.execute('SELECT * FROM operations WHERE operation_id=?', (slot['current_operation_id'],)).fetchone()
        binding = conn.execute('SELECT * FROM bindings WHERE session_id=?', (native,)).fetchone()
        binding_matches = bool(binding and (binding['task_ref'], binding['work_item_id'], binding['owner_epoch'], binding['mode']) ==
                               (task_ref, slot_role, slot['owner_epoch'], 'managed'))
        if launch is None:
            # A retained managed binding can restore its authenticated current
            # Owner even without a launch row. Never use this case to admit a
            # new native identity or to manufacture an operation.
            if not binding_matches or journal.is_stale(conn, binding):
                raise ValueError('stale_owner')
        elif (launch['state'] not in journal.LIVE_STATES or
                (launch['kind'], launch['task_ref'], launch['work_item_id'], launch['owner_epoch'], launch['hapi_session_id']) !=
                ('owner', task_ref, slot_role, slot['owner_epoch'], session)
                or launch['native_session_id'] not in (None, native) or not journal.operation_current(conn, launch, allow_held=True)):
            raise ValueError('stale_owner')
        if slot_role in ('owner', 'secondary_owner'):
            # Withdraw the active block on committed binding, retaining its audit identity and sequence.
            conn.execute("UPDATE owner_events SET kind='bootstrap_hook_recovered' WHERE event_id=? AND kind='bootstrap_hook_block'",
                         (_liveness_key(task_ref, slot['owner_epoch'], 'bootstrap_hook_block', slot['current_operation_id']),))
        if slot['current_native_session_id'] == native:
            if (not _authenticated_slot(slot, live) or not binding_matches or journal.is_stale(conn, binding)):
                raise ValueError("stale_owner")
            return {"status": "ready", "owner_epoch": slot["owner_epoch"]}
        if current['current_native_session_id'] is not None:
            raise ValueError("stale_owner")
        if binding and not binding_matches:
            raise ValueError('stale_owner')
        journal._bind(conn, path, native, task_ref, slot_role, 'managed', slot['owner_epoch'])
        if launch is not None and not journal._update_operation(conn, launch['operation_id'], 'running', expected=launch,
                                                               guarded=True, allow_held=True, native_session_id=native):
            raise ValueError('stale_owner')
        conn.execute(f"UPDATE {journal.slot_table(slot_role)} SET current_native_session_id=?,status=?,updated_at=? WHERE task_ref=?",
                     (native, "held" if journal.root_held(conn, task_ref) else "ready", time.time(), task_ref))
        conn.execute(f"""UPDATE owner_instances SET native_session_id=?,environment_probe_passed=1
            WHERE task_ref=? AND owner_epoch=? AND slot_role='{slot_role}'""", (native, task_ref, slot["owner_epoch"]))
        _event(conn, task_ref, slot["owner_epoch"], "accepted", payload={"native_session_id": native})
        if not slot['current_native_session_id']:
            journal.owner_control_event(conn, 'task', 'owner_ready', task_ref=task_ref,
                                        pool=instance['runtime'], owner_epoch=slot['owner_epoch'])
        if slot_role == "owner":
            conn.execute("UPDATE owner_modes SET upgrade_state='ready' WHERE task_ref=? AND upgraded=1", (task_ref,))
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
        # The container's official probe name is also used by host launchers.
        # Invoke the installed copy of that exact command, not a PATH lookup or
        # a substitute for any of its capability checks.
        if argv == ["/opt/cocodb/bin/cocodb-owner-env-probe"]:
            probe = Path(__file__).resolve().parents[1] / "bin/cocodb-owner-env-probe"
            if not probe.is_file() or not os.access(probe, os.X_OK):
                return False
            argv = [sys.executable, str(probe)]
        result = subprocess.run(argv, capture_output=True, timeout=10, check=False)
        return result.returncode == 0
    except (ValueError, OSError, subprocess.TimeoutExpired):
        return False


def _owner_exited(conn, slot, role, reason):
    from bridge import quota
    if not slot or slot['status'] in ('stopped', 'replacing'):
        return
    task_ref, epoch = slot['task_ref'], slot['owner_epoch']
    instance = conn.execute('SELECT runtime FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                            (task_ref, epoch, role)).fetchone()
    pool = instance[0] if instance else None
    journal.owner_control_event(conn, 'task', 'owner_exited', task_ref=task_ref, pool=pool,
                                owner_epoch=epoch, reason=reason)
    if pool in ('claude', 'agy'):
        config = quota.Config.from_env() if pool == 'claude' else quota.AgyConfig.from_env()
        if any(row['task_ref'] == task_ref and row['slot_role'] == role
               for row in quota.active_owner_slots(conn, pool, time.time(), config.window_seconds)):
            journal.owner_control_event(conn, 'pool', 'capacity_available', pool=pool, reason=reason)


def _cancel_admission(conn, task_ref, slot_role, scope, ticket_id, assignment_id):
    return conn.execute("""UPDATE owner_admission_intents SET state='cancelled',lease_until=NULL,
        claim_version=claim_version+1,updated_at=? WHERE task_ref=? AND slot_role=?
        AND (?='owner' OR (ticket_id=? AND assignment_id=?)) AND state!='cancelled'""",
        (time.time(), task_ref, slot_role, scope, ticket_id, assignment_id)).rowcount


def stop(path, data, runner=subprocess.run):
    slot_role = data.get("slot_role", "owner")
    task_ref = task(data)
    ticket_id, assignment_id = field(data, "ticket_id"), field(data, "assignment_id")
    scope, reason = field(data, "scope"), field(data, "reason")
    if scope not in ("assignment", "owner") or reason not in ("ticket_ended", "operator_replace", "shutdown"):
        raise ValueError("invalid stop scope/reason")
    secondary = None
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref, slot_role)
        previous_assignment = conn.execute('SELECT * FROM owner_assignments WHERE assignment_id=? AND task_ref=? AND ticket_id=? AND slot_role=?',
                                           (assignment_id, task_ref, ticket_id, slot_role)).fetchone()
        if (scope == 'owner' and slot and previous_assignment and previous_assignment['state'] == 'ended'
                and previous_assignment['owner_epoch'] < slot['owner_epoch']):
            previous_instance = conn.execute('SELECT hapi_session_id FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                                            (task_ref, previous_assignment['owner_epoch'], slot_role)).fetchone()
            # A replay cannot cancel a new quota request or claim that an external
            # session is gone merely because its old journal identity was fenced.
            return {'status': 'unknown', 'owner_epoch': slot['owner_epoch'],
                    'hapi_session_id': previous_instance[0] if previous_instance else None}
        queued = next((row for row in conn.execute("SELECT start_json,pool FROM owner_quota_queue WHERE task_ref=?", (task_ref,))
                       if json.loads(row['start_json']).get('slot_role', 'owner') == slot_role), None)
        if queued:
            config = json.loads(queued['start_json'])
            if scope == "owner" or (config.get("ticket_id"), config.get("assignment_id")) == (ticket_id, assignment_id):
                conn.execute("DELETE FROM owner_quota_queue WHERE task_ref=? AND pool=?", (task_ref, queued['pool']))
                _cancel_admission(conn, task_ref, slot_role, scope, ticket_id, assignment_id)
                if scope == 'owner':
                    journal.owner_control_event(conn, 'task', 'owner_exited', task_ref=task_ref, reason=reason)
                return {"status": "stopped", "owner_epoch": None, "hapi_session_id": None}
        if slot_role == 'owner' and scope == 'owner':
            conn.execute("DELETE FROM owner_quota_queue WHERE task_ref=?", (task_ref,))
        slot = _slot(conn, task_ref, slot_role)
        if not slot:
            cancelled = _cancel_admission(conn, task_ref, slot_role, scope, ticket_id, assignment_id)
            if cancelled:
                if scope == 'owner':
                    journal.owner_control_event(conn, 'task', 'owner_exited', task_ref=task_ref, reason=reason)
                return {"status": "stopped", "owner_epoch": None, "hapi_session_id": None}
            return {"status": "already_gone", "owner_epoch": None, "hapi_session_id": None}
        conn.execute("UPDATE owner_assignments SET state='ended' WHERE task_ref=? AND ticket_id=? AND assignment_id=?",
                     (task_ref, ticket_id, assignment_id))
        if scope == 'assignment':
            _cancel_admission(conn, task_ref, slot_role, scope, ticket_id, assignment_id)
        status = "detached"
        next_epoch = slot["owner_epoch"]
        if scope == "owner" and reason in ("operator_replace", "shutdown"):
            _owner_exited(conn, slot, slot_role, reason)
            if slot_role == "owner":
                secondary = _invalidate_secondary(conn, task_ref)
            next_epoch = max(journal.current_epoch(conn, task_ref, slot_role), slot["owner_epoch"]) + 1
            if reason == 'operator_replace':
                assignments = list(conn.execute('SELECT * FROM owner_assignments WHERE task_ref=? AND slot_role=? AND owner_epoch=?',
                                                (task_ref, slot_role, slot['owner_epoch'])))
                for assignment in assignments:
                    conn.execute("UPDATE owner_assignments SET state='ended' WHERE assignment_id=?", (assignment['assignment_id'],))
                    _event(conn, task_ref, next_epoch, 'assignment_replacement_pending',
                           assignment_id=assignment['assignment_id'],
                           payload={'ticket_id': assignment['ticket_id'], 'slot_role': slot_role,
                                    'previous_epoch': slot['owner_epoch'], 'reason': reason})
            conn.execute(f"UPDATE {journal.slot_table(slot_role)} SET status='replacing',owner_epoch=?,updated_at=? WHERE task_ref=?",
                         (next_epoch, time.time(), task_ref))
            conn.execute(f"UPDATE owner_instances SET ended_at=?,superseded_by_epoch=? WHERE task_ref=? AND owner_epoch=? AND slot_role='{slot_role}'",
                         (time.time(), next_epoch, task_ref, slot["owner_epoch"]))
            journal._update_operation(conn, slot['current_operation_id'], 'cancelled',
                                      last_error='owner replaced; external work may still be active')
            status = "still_alive"
        receipt = {"status": status, "owner_epoch": next_epoch,
                   "hapi_session_id": slot["current_hapi_session_id"]}
    if secondary:
        _stop_session(secondary, runner)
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


def _reconcile_launch_exit(path, task_ref, client, slot_role="owner"):
    with journal.connect(path) as conn:
        if journal.root_held(conn, task_ref):
            return
        slot = _slot(conn, task_ref, slot_role)
        if not slot or slot["status"] != "provisioning" or slot["current_native_session_id"] is not None or\
                not slot["current_hapi_session_id"] or not slot["current_operation_id"]:
            return
        epoch, session, operation_id = (slot["owner_epoch"], slot["current_hapi_session_id"],
                                        slot["current_operation_id"])
    detail = _launch_exit_detail(client, session)
    if detail is None:
        return
    with journal.transaction(path) as conn:
        if journal.root_held(conn, task_ref):
            return
        slot = _slot(conn, task_ref, slot_role)
        if not slot or slot["owner_epoch"] != epoch or slot["status"] != "provisioning" or\
                slot["current_native_session_id"] is not None or\
                slot["current_hapi_session_id"] != session or slot["current_operation_id"] != operation_id:
            return
        now = time.time()
        launch = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        if not launch or launch['state'] not in journal.LIVE_STATES or not journal.operation_current(conn, launch):
            return
        _owner_exited(conn, slot, slot_role, 'owner_process_exited')
        conn.execute(f"UPDATE {journal.slot_table(slot_role)} SET status='unknown',updated_at=? WHERE task_ref=?", (now, task_ref))
        journal._update_operation(conn, operation_id, "spawn_failed", expected=launch, last_error="owner_process_exited")
        _event(conn, task_ref, epoch, "failed", payload={"error_code": "owner_process_exited",
                                                    "detail": detail})


def _require_control_schema(conn):
    if conn.execute('PRAGMA user_version').fetchone()[0] < 21:
        raise ValueError('schema_incompatible')


def mode_show(path, data):
    task_ref = task(data)
    with journal.connect(path) as conn:
        _require_control_schema(conn)
        mode = conn.execute('SELECT owner_mode,upgraded,upgrade_reason,upgrade_state FROM owner_modes WHERE task_ref=?',
                            (task_ref,)).fetchone()
    return dict(mode, status='ok', task_ref=task_ref) if mode else dict(status='absent', task_ref=task_ref)


def mode_reset(path, data):
    from bridge.core_admin import require_operator
    from bridge.owner_routing import OWNER_MODES

    identity = require_operator(path)
    task_ref = task(data)
    expected, target = field(data, 'expected_mode'), field(data, 'to')
    request_id, reason = field(data, 'request_id'), field(data, 'reason')
    upgraded, dry_run = data.get('expected_upgraded'), data.get('dry_run', False)
    if (data.keys() - {'task_ref', 'expected_mode', 'expected_upgraded', 'to', 'request_id', 'reason', 'dry_run'}
            or expected not in OWNER_MODES or target not in OWNER_MODES or len(request_id) > 128
            or type(upgraded) not in (bool, int) or upgraded not in (0, 1) or type(dry_run) is not bool):
        raise ValueError('invalid_mode_reset_request')
    before, after = dict(owner_mode=expected, upgraded=int(upgraded)), dict(owner_mode=target, upgraded=0)
    request = dict(task_ref=task_ref, expected_mode=expected, expected_upgraded=int(upgraded),
                   to=target, request_id=request_id, reason=reason)
    event_id = 'operator-mode-reset:' + hashlib.sha256((task_ref + '\0' + request_id).encode()).hexdigest()
    context = journal.connect(path) if dry_run else journal.transaction(path)
    with context as conn:
        if dry_run:
            conn.execute('BEGIN')
        _require_control_schema(conn)
        result = dict(status='reset', before=before, after=after, event_id=event_id, control_seq=None)
        if not dry_run:
            previous = conn.execute("""SELECT e.payload_json,c.seq FROM owner_events e
                JOIN owner_control_events c ON c.event_id=e.event_id WHERE e.event_id=?""", (event_id,)).fetchone()
            if previous:
                if json.loads(previous['payload_json'])['request'] != request:
                    raise ValueError('owner_mode_cas_conflict')
                return dict(result, control_seq=previous['seq'])
        mode = conn.execute('SELECT owner_mode,upgraded FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
        if (not mode or dict(mode) != before or journal.root_held(conn, task_ref)
                or task_lifecycle.terminal(conn, task_ref)
                or (_mode_change_busy(conn, task_ref) and not _mode_reset_post_stop(conn, task_ref))):
            raise ValueError('owner_mode_cas_conflict')
        if dry_run:
            return dict(result, status='dry_run', event_id=None)
        changed = conn.execute("""UPDATE owner_modes SET owner_mode=?,upgraded=0,upgrade_reason='operator_reset',
            upgrade_state=NULL,receipt_text=NULL WHERE task_ref=? AND owner_mode=? AND upgraded=?""",
            (target, task_ref, expected, int(upgraded))).rowcount
        if changed != 1:
            raise ValueError('owner_mode_cas_conflict')
        # Any reserved intents that passed the guard belong to an operator
        # replacement. Reopen them so convergence clears the old claim and
        # reroutes the original admission key. Keep the replacing epoch for
        # _start_slot's normal replacement path; stopped would block admission.
        conn.execute("UPDATE owner_admission_intents SET state='pending',reason=NULL "
                     "WHERE task_ref=? AND state='reserved'", (task_ref,))
        _converge_idle_route(conn, task_ref, target)
        _mode_change_event(conn, task_ref, 'operator_reset',
                           dict(before=before, after=after, request=request, operator=identity), event_id=event_id)
        result['control_seq'] = conn.execute('SELECT seq FROM owner_control_events WHERE event_id=?', (event_id,)).fetchone()[0]
        return result


def events(path, data):
    if data.keys() - {'after_seq', 'limit'}:
        raise ValueError('invalid_owner_events_request')
    after_seq, limit = data.get('after_seq', 0), data.get('limit', 100)
    if type(after_seq) is not int or not 0 <= after_seq <= 2**63-1:
        raise ValueError('invalid_after_seq')
    if type(limit) is not int or limit < 1:
        raise ValueError('invalid_limit')
    limit = min(limit, 1000)
    with journal.connect(path) as conn:
        conn.execute('BEGIN')
        _require_control_schema(conn)
        high_water = conn.execute('SELECT COALESCE(MAX(seq),0) FROM owner_control_events').fetchone()[0]
        page = [dict(row) for row in conn.execute(
            'SELECT * FROM owner_control_events WHERE seq>? ORDER BY seq LIMIT ?', (after_seq, limit+1))]
    next_seq = page[limit-1]['seq'] if len(page) > limit else max(after_seq, high_water)
    return dict(status='ok', events=page[:limit], next_seq=next_seq, high_water_seq=high_water)


def _authenticated_slot(slot, instance):
    return bool(instance and slot['current_hapi_session_id'] and slot['current_native_session_id'] and
                instance['hapi_session_id'] == slot['current_hapi_session_id'] and
                instance['native_session_id'] == slot['current_native_session_id'] and
                instance['credential_hash'] and instance['environment_probe_passed'])


def _liveness_key(task_ref, epoch, reason, identity):
    return 'sa-liveness:' + hashlib.sha256(json.dumps([task_ref, epoch, reason, identity]).encode()).hexdigest()


def _liveness_provisioning(conn, task_ref=None, slot_role="owner"):
    """Only current, live role-specific epochs with work not yet taken up."""
    return conn.execute(f'''SELECT s.*, MAX(s.updated_at,n.started_at,o.updated_at) AS progress_at
        FROM {journal.slot_table(slot_role)} s JOIN owner_instances n ON n.task_ref=s.task_ref AND n.owner_epoch=s.owner_epoch
            AND n.slot_role='{slot_role}' AND n.operation_id=s.current_operation_id
        JOIN operations o ON o.operation_id=s.current_operation_id AND o.task_ref=s.task_ref
            AND o.owner_epoch=s.owner_epoch AND o.kind='owner' AND o.work_item_id='{slot_role}'
        WHERE s.status IN ('provisioning','unknown') AND s.current_native_session_id IS NULL
        AND (? IS NULL OR s.task_ref=?) AND n.hapi_session_id IS s.current_hapi_session_id
        AND o.hapi_session_id IS s.current_hapi_session_id
        AND n.ended_at IS NULL AND n.superseded_by_epoch IS NULL
        AND o.state IN ({','.join('?' for _ in journal.LIVE_STATES)})
        AND (EXISTS (SELECT 1 FROM owner_inputs i WHERE i.task_ref=s.task_ref AND i.owner_epoch=s.owner_epoch
            AND i.slot_role='{slot_role}' AND i.invoked_at IS NULL AND i.state IN ('accepted','queued','unknown','held')
            AND (i.assignment_id IS NULL OR EXISTS (SELECT 1 FROM owner_assignments a
                WHERE a.assignment_id=i.assignment_id AND a.task_ref=i.task_ref AND a.owner_epoch=i.owner_epoch
                AND a.slot_role='{slot_role}' AND a.state!='ended')))
            OR EXISTS (SELECT 1 FROM worker_outbox w JOIN operations j ON j.operation_id=w.operation_id
                AND j.task_ref=w.task_ref AND j.kind IN ('worker','tool') AND j.state IN ('completed','failed','cancelled')
                WHERE w.task_ref=s.task_ref AND w.owner_epoch=s.owner_epoch AND w.slot_role='{slot_role}'
                AND w.target_hapi_session_id IS s.current_hapi_session_id AND w.state IN ('pending','queued','unknown')))''',
        (task_ref, task_ref, *journal.LIVE_STATES))


def _liveness_eligible(conn, task_ref):
    return (TASK.fullmatch(task_ref) and not task_lifecycle.terminal(conn, task_ref)
            and not journal.root_held(conn, task_ref))


def note_bootstrap_refusal(path, actor, prompt=None):
    """Authenticated refusal; prompt-less calls are lifecycle or verified ACP bootstrap."""
    if actor['slot_role'] not in ('owner', 'secondary_owner') or actor.get('native_session_id'):
        return
    try:
        with closing(journal.connect(path, writable=True)) as conn, conn:
            conn.execute('PRAGMA busy_timeout=200')
            conn.execute('BEGIN IMMEDIATE')
            for slot in _liveness_provisioning(conn, actor['task_ref'], actor['slot_role']):
                ref, epoch, op = slot['task_ref'], slot['owner_epoch'], slot['current_operation_id']
                if (ref, epoch, slot['current_hapi_session_id']) != (
                        actor['task_ref'], actor['owner_epoch'], actor['hapi_session_id']):
                    continue
                if not _liveness_eligible(conn, ref) or _quota_exhausted(conn, slot, actor['slot_role']):
                    return
                if prompt is not None and (not isinstance(prompt, str) or
                        prompt.split('\n', 1)[0] != 'cocodb-owner-bootstrap:' + op):
                    return
                key = _liveness_key(ref, epoch, 'bootstrap_hook_block', op)
                if not conn.execute('SELECT 1 FROM owner_events WHERE event_id=?', (key,)).fetchone():
                    _event(conn, ref, epoch, 'bootstrap_hook_block', payload={'reason': 'bootstrap_hook_rejected'}, event_id=key)
                return
    except Exception:
        # Observing a refusal must not alter the hook's existing decision.
        pass


_LIVENESS_SA_WARNED = set()


def _read_sa_liveness_node(state, queries, now):
    """Read the same SQL snapshot with SA's SQLite runtime on older hosts.

    Python SQLite <3.38 cannot even parse schema-11 generated columns using
    the JSON -> operators. Do not alter the SA schema or open it for writes.
    """
    script = '''const {DatabaseSync} = require('node:sqlite');
const {readFileSync} = require('node:fs');
const {queries:q, now} = JSON.parse(readFileSync(0, 'utf8'));
const db = new DatabaseSync(process.argv[1], {readOnly:true});
try {
  db.exec('PRAGMA busy_timeout=1000; BEGIN');
  const schema = db.prepare(q.schema).get()?.value;
  const result = schema !== '11' ? {status:'schema_mismatch', rows:[]} :
    {status:'ok', rows:db.prepare(q.paused).get()?.paused ? [] :
      [...db.prepare(q.waits).all(), ...db.prepare(q.briefs).all(now)]};
  process.stdout.write(JSON.stringify(result));
} finally { db.close(); }'''
    result = subprocess.run(['node', '--no-warnings', '--input-type=commonjs', '-e', script, str(state.absolute())],
                            input=json.dumps(dict(queries=queries, now=now)), text=True,
                            capture_output=True, timeout=3, check=False)
    if result.returncode:
        raise ValueError('database_unreadable')
    body = json.loads(result.stdout)
    if (not isinstance(body, dict) or body.get('status') not in ('ok', 'schema_mismatch')
            or not isinstance(body.get('rows'), list)):
        raise ValueError('database_unreadable')
    return body['status'], body['rows']


def _liveness_budget_waits():
    """Read only the pinned SA schema-11 wait/ticket projection from the shared state volume."""
    def unavailable(reason):
        if reason not in _LIVENESS_SA_WARNED:
            _LIVENESS_SA_WARNED.add(reason)
            logging.getLogger(__name__).warning('SA liveness budget evidence unavailable: %s', reason)
        return []  # Lack of SA evidence is not budget exhaustion.

    root = os.environ.get('COCODB_SA_PROD_DIR')
    if not root:
        return unavailable('not_configured')
    state = Path(root) / 'sa-state/orchestrator.sqlite'
    queries = dict(
        schema="SELECT value FROM kv WHERE key='schema'",
        paused='''SELECT json_extract(s.value,'$.settings.paused') AS paused FROM kv r JOIN kv s
                ON s.key='settings-version:' || r.value WHERE r.key='settings-revision' ''',
        # A normal quota wait or ongoing reconciliation has a nextDue. Each
        # counter arm requires both integer type and >=6.
        waits='''SELECT 'wait' AS kind, t.id AS ticket_id, json_extract(w.value,'$.taskRef') AS task_ref,
                COALESCE(json_extract(w.value,'$.ownerEpoch'),
                         json_extract(t.value,'$.assignments[#-1].execution.owner.epoch')) AS owner_epoch,
                json_extract(w.value,'$.assignmentId') AS assignment_id,
                json_extract(w.value,'$.inputId') AS input_id, json_extract(w.value,'$.since') AS since
                FROM kv w JOIN ticket t ON w.key='owner-wait:' || t.id
                LEFT JOIN kv b ON b.key='owner-reconcile-budget:' || json_extract(w.value,'$.assignmentId')
                LEFT JOIN kv h ON h.key='owner-root-hold:' || json_extract(w.value,'$.taskRef')
                WHERE json_extract(w.value,'$.kind') IN ('quota_queued','reconciling')
                AND json_extract(w.value,'$.alert')='error' AND json_extract(w.value,'$.nextDue') IS NULL
                AND ((json_type(w.value,'$.reconcileAttempts')='integer' AND json_extract(w.value,'$.reconcileAttempts')>=6)
                     OR (json_type(b.value,'$.checks')='integer' AND json_extract(b.value,'$.checks')>=6)
                     OR (json_type(b.value,'$.launches')='integer' AND json_extract(b.value,'$.launches')>=6)
                     OR json_extract(w.value,'$.reason')='no_progress')
                AND COALESCE(json_extract(h.value,'$.held'),0)=0 AND json_extract(t.value,'$.ended') IS NULL
                AND json_extract(t.value,'$.assignments[#-1].id')=json_extract(w.value,'$.assignmentId')
                AND json_extract(t.value,'$.assignments[#-1].state') IN ('pending','running')
                AND (json_extract(w.value,'$.ownerEpoch') IS NULL OR
                    json_extract(t.value,'$.assignments[#-1].execution.owner.epoch') IS NULL OR
                    json_extract(w.value,'$.ownerEpoch')=json_extract(t.value,'$.assignments[#-1].execution.owner.epoch'))
                AND COALESCE(json_extract(t.value,'$.assignments[#-1].execution.owner.taskRef'),
                             json_extract(w.value,'$.taskRef'))=json_extract(w.value,'$.taskRef')
                AND EXISTS (SELECT 1 FROM json_each(t.value,'$.inputs') i
                    WHERE json_extract(i.value,'$.id')=json_extract(w.value,'$.inputId'))
                AND (EXISTS (SELECT 1 FROM json_each(t.value,'$.undelivered') i
                    WHERE i.value=json_extract(w.value,'$.inputId')) OR
                    EXISTS (SELECT 1 FROM json_each(t.value,'$.assignments[#-1].execution.pendingAction') a
                    WHERE json_extract(a.value,'$.kind')='reconcile' AND json_extract(a.value,'$.state')='pending'
                    AND json_extract(a.value,'$.id')=json_extract(w.value,'$.inputId')))''',
        # The brief is not a TicketInput or an owner-wait. Its absolute budget
        # survives a cleared wait and an idle turn in the same KV.
        briefs='''SELECT 'brief' AS kind, t.id AS ticket_id,
                json_extract(b.value,'$.taskRef') AS task_ref,
                json_extract(b.value,'$.ownerEpoch') AS owner_epoch,
                json_extract(b.value,'$.assignmentId') AS assignment_id,
                json_extract(b.value,'$.inputId') AS input_id,
                json_extract(b.value,'$.payloadSha256') AS payload_sha256,
                json_extract(t.value,'$.execution.assignment') AS brief_text
                FROM kv b JOIN ticket t ON b.key='owner-brief:' || t.id
                LEFT JOIN kv h ON h.key='owner-root-hold:' || json_extract(b.value,'$.taskRef')
                WHERE json_extract(b.value,'$.status')='exhausted'
                AND json_type(b.value,'$.deadline')='integer' AND json_extract(b.value,'$.deadline')<=?
                AND json_type(b.value,'$.ownerEpoch')='integer' AND json_extract(b.value,'$.ownerEpoch')>0
                AND COALESCE(json_extract(h.value,'$.held'),0)=0 AND json_extract(t.value,'$.ended') IS NULL
                AND json_extract(t.value,'$.assignments[#-1].id')=json_extract(b.value,'$.assignmentId')
                AND json_extract(t.value,'$.assignments[#-1].state') IN ('pending','running')
                AND json_extract(t.value,'$.assignments[#-1].execution.owner.epoch')=json_extract(b.value,'$.ownerEpoch')
                AND json_extract(t.value,'$.assignments[#-1].execution.owner.taskRef')=json_extract(b.value,'$.taskRef')
                AND json_type(t.value,'$.execution.assignment')='text'
                AND length(trim(json_extract(t.value,'$.execution.assignment')))>0''')
    now = int(time.time()*1000)
    try:
        if not state.is_file():
            return unavailable('database_missing')
        with closing(journal.sqlite3.connect(state.absolute().as_uri() + '?mode=ro', uri=True, timeout=1)) as conn:
            conn.row_factory = journal.sqlite3.Row
            conn.execute('BEGIN')
            schema = conn.execute(queries['schema']).fetchone()
            if not schema or schema[0] != '11':
                return unavailable('schema_mismatch')
            paused = conn.execute(queries['paused']).fetchone()
            if paused and paused[0]:
                return []
            return conn.execute(queries['waits']).fetchall() + conn.execute(queries['briefs'], (now,)).fetchall()
    except (OSError, journal.sqlite3.Error) as exc:
        if (journal.sqlite3.sqlite_version_info < (3, 38, 0) and isinstance(exc, journal.sqlite3.DatabaseError)
                and 'malformed database schema' in str(exc) and 'near ">"' in str(exc)):
            try:
                status, rows = _read_sa_liveness_node(state, queries, now)
                return rows if status == 'ok' else unavailable(status)
            except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
                pass
        return unavailable('database_unreadable')


def _liveness_external(conn, ref, epoch, slot_role='owner'):
    def states(rows, confirmed):
        return '/'.join(sorted({row[0] if row[0] in confirmed else 'unknown' for row in rows})) or 'unknown'

    delivery = states(conn.execute('''SELECT state FROM owner_inputs WHERE task_ref=? AND owner_epoch=? AND slot_role=?
        UNION SELECT state FROM worker_outbox WHERE task_ref=? AND owner_epoch=? AND slot_role=? ''',
        (ref, epoch, slot_role, ref, epoch, slot_role)), {'queued', 'invoked', 'turn_ended', 'failed'})
    job = states(conn.execute('''SELECT state FROM operations WHERE task_ref=? AND kind IN ('worker','tool')
        AND caller_slot_role=? AND caller_owner_epoch=?''', (ref, slot_role, epoch)),
        {'running', 'completed', 'failed', 'cancelled', 'spawn_failed', 'delivery_failed', 'incompatible'})
    pr = states(conn.execute("SELECT CASE WHEN state='merged' AND COALESCE(merged_sha,'')!='' THEN 'merged' ELSE 'unknown' END "
                             'FROM reviews WHERE task_ref=?', (ref,)), {'merged'})
    instance = conn.execute('''SELECT runtime,hapi_session_id,started_at FROM owner_instances
        WHERE task_ref=? AND owner_epoch=? AND slot_role=? ''', (ref, epoch, slot_role)).fetchone()
    session = 'unknown'
    if instance and instance['runtime'] in ('claude', 'agy') and instance['hapi_session_id']:
        sample = conn.execute(f"SELECT active,sampled_at FROM {instance['runtime']}_session_activity "
                              'WHERE hapi_session_id=? AND sampled_at>=?',
                              (instance['hapi_session_id'], instance['started_at'])).fetchone()
        if sample and sample['active'] in (0, 1):
            session = ('active' if sample['active'] else 'inactive') + f"@{sample['sampled_at']:.0f}"
    # A worker/tool operation receipt is not a receipt for an external build/BTM job.
    return dict(delivery=delivery, job='operation:' + job if job != 'unknown' else job,
                pr=pr, hapi_session=session)


def _outbox_identity(row):
    return {key: row[key] for key in ('operation_id', 'task_ref', 'slot_role', 'owner_epoch', 'target_hapi_session_id', 'local_id')}


def _outbox_progress(conn, row, default):
    event = conn.execute('SELECT payload_json FROM owner_events WHERE event_id=? AND kind=\'result_delivery_progress\'',
                         ('outbox-progress:' + row['operation_id'],)).fetchone()
    value = json.loads(event[0]) if event else {}
    return max(default, value['progress_at']) if value.get('identity') == _outbox_identity(row) else default


def _record_outbox_progress(conn, row, now):
    key = 'outbox-progress:' + row['operation_id']
    existing = conn.execute('SELECT payload_json FROM owner_events WHERE event_id=?', (key,)).fetchone()
    identity = _outbox_identity(row)
    if existing and json.loads(existing[0]).get('identity') == identity:
        return  # Repeated queued/unknown readback is not another progress event.
    payload = {'identity': identity, 'progress_at': now}
    if existing:
        conn.execute('UPDATE owner_events SET payload_json=? WHERE event_id=?', (json.dumps(payload), key))
    else:
        journal._operation_audit(conn, key, row['task_ref'], row['owner_epoch'], 'result_delivery_progress', payload, now)


def _review_timeout_audience(conn, op):
    """Resolve the original timeout audience, never a successor or guessed issue.

    Holds defer a new alert; a lost association remains operator-visible.
    """
    from bridge import review
    epoch = journal.review_timeout_epoch(op)
    role = op['caller_slot_role'] if op['caller_owner_epoch'] is not None else None
    slot = _slot(conn, op['task_ref'], role) if role in ('owner', 'secondary_owner') else None
    if journal.operation_held(conn, op) or slot and slot['status'] == 'held':
        return None
    failure = journal.review_timeout_record(conn, op)
    if not failure or not TASK.fullmatch(op['task_ref']):
        return epoch, None, False
    plan = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (op['operation_id'],)).fetchone()
    try:
        if (not journal.same_review(plan, failure) or plan['state'] != 'dispatch_failed'
                or plan['last_error'] != journal.REVIEW_TIMEOUT_REASON or not review._associated_review(conn, plan, op)
                or not journal.operation_current(conn, op) or not hapi.managed_operation_binding(conn, op)
                or role is not None and (not slot or not op['caller_hapi_session_id'])):
            return epoch, None, False
    except (KeyError, TypeError, ValueError):
        return epoch, None, False
    # A legacy direct review has no Owner slot. Its own verified PR/task
    # association can still name an issue, without borrowing any Owner.
    if role is None and (op['caller_hapi_session_id'] is not None or op['task_ref'] != f"{plan['repo']}#{plan['pr']}"):
        return epoch, None, False
    return epoch, role, True


def sweep_liveness(path):
    """Detect and hand off; never advance an assignment, deliver work or change an epoch."""
    from bridge import message
    waits, now = _liveness_budget_waits(), time.time()
    alerts = {}
    with closing(journal.connect(path, writable=True)) as conn, conn:
        conn.execute('BEGIN IMMEDIATE')

        def alert(ref, epoch, reason, identity, *, brief_state=None, worker=None, slot_role='owner', external=True):
            key = _liveness_key(ref, epoch, reason, identity)
            previous = conn.execute('SELECT payload_json FROM owner_events WHERE event_id=?', (key,)).fetchone()
            if not previous:
                payload = dict(status='needs-human', reason=reason, detected_at=now,
                               unknown_external=_liveness_external(conn, ref, epoch, slot_role) if slot_role else
                               dict.fromkeys(('delivery', 'job', 'pr', 'hapi_session'), 'unknown'))
                if brief_state is not None:
                    payload['brief'] = {'input_id': identity, 'state': brief_state}
                if worker is not None:
                    payload['worker'] = worker
                if not external:
                    payload['operator_only'] = True
                _event(conn, ref, epoch, 'owner_liveness_alert', payload=payload, event_id=key)
            if (external and not (previous and json.loads(previous[0]).get('operator_only')) and
                    not conn.execute('SELECT 1 FROM messages_out WHERE op=? AND comment_id IS NOT NULL', (key,)).fetchone()):
                alerts.setdefault(key, previous is None)

        startup = set()
        for role in ('owner', 'secondary_owner'):
            for slot in _liveness_provisioning(conn, slot_role=role):
                ref, epoch, ident = slot['task_ref'], slot['owner_epoch'], slot['current_operation_id']
                startup.add(ident)
                op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (ident,)).fetchone()
                if _quota_exhausted(conn, slot, role) or not journal.operation_current(conn, op):
                    continue
                refused = conn.execute("SELECT 1 FROM owner_events WHERE event_id=? AND kind='bootstrap_hook_block'",
                                       (_liveness_key(ref, epoch, 'bootstrap_hook_block', ident),)).fetchone()
                observation = hapi.observation_record(conn, op) or {}
                progress = max(slot['progress_at'], observation.get('progress_at', 0), observation.get('healthy_at', 0))
                if refused or now - progress > ADMISSION_LEASE_SECONDS:
                    alert(ref, epoch, 'bootstrap_hook_rejected' if refused else 'provisioning_native_unbound', ident,
                          slot_role=role, external=bool(TASK.fullmatch(ref)))

        try:
            delivery_timeout = hapi.delivering_timeout_seconds()
        except ValueError:
            delivery_timeout = None
        try:
            idle_timeout = hapi._positive_seconds(None, 'COCODB_ZOMBIE_IDLE_SECONDS',
                                                  hapi.DEFAULT_ZOMBIE_IDLE_SECONDS, 'zombie idle timeout')
        except ValueError:
            idle_timeout = None  # Invalid settings do not prove expiry.

        def audience(op):
            """No guessing a caller or repo. Missing identities remain operator-visible."""
            ref, epoch, role = op['task_ref'], op['caller_owner_epoch'], op['caller_slot_role']
            if op['kind'] == 'owner':
                epoch, role = op['owner_epoch'], op['work_item_id']
            proven = conn.execute('SELECT 1 FROM work_items WHERE task_ref=? AND work_item_id=? UNION ALL '
                                  'SELECT 1 FROM reviews WHERE operation_id=? AND task_ref=? AND work_item_id=? UNION ALL '
                                  "SELECT 1 FROM task_lifecycle WHERE task_ref=? AND github_state='open'",
                                  (ref, op['work_item_id'], op['operation_id'], ref, op['work_item_id'], ref)).fetchone()
            if epoch is not None and role in ('owner', 'secondary_owner'):
                slot = _slot(conn, ref, role)
                sid = op['hapi_session_id'] if op['kind'] == 'owner' else op['caller_hapi_session_id']
                if slot:
                    if (slot['owner_epoch'] != epoch or slot['status'] in ('held', 'stopped', 'replacing')
                            or journal.current_epoch(conn, ref, role) > epoch
                            or sid and slot['current_hapi_session_id'] != sid
                            or op['kind'] == 'owner' and slot['current_operation_id'] != op['operation_id']):
                        return None  # Old or held generations do not alert a successor.
                    return epoch, role if sid else None, bool(sid and TASK.fullmatch(ref))
                return epoch, None, bool(TASK.fullmatch(ref) and proven)
            return op['owner_epoch'] or 0, None, bool(TASK.fullmatch(ref) and proven)

        for op in conn.execute('SELECT * FROM operations WHERE state IN (' +
                               ','.join('?' for _ in journal.LIVE_STATES) + ') ORDER BY operation_id', journal.LIVE_STATES):
            ref, ident = op['task_ref'], op['operation_id']
            if (ident in startup or task_lifecycle.terminal(conn, ref) or journal.operation_held(conn, op)
                    or journal.current_epoch(conn, ref, op['work_item_id']) > (op['owner_epoch'] or 0)):
                continue
            target = audience(op)
            if target is None:
                continue
            epoch, role, external = target
            if op['kind'] == 'owner' and role:
                slot = _slot(conn, ref, role)
                if slot and slot['current_operation_id'] == ident:
                    continue  # The role's actual admission/startup fence owns this launch.
            observation = hapi.observation_record(conn, op) or {}
            is_review = journal.is_review_operation(conn, op)
            strict = op['kind'] == 'worker' and not is_review and hapi.result_notice_record(conn, ident) is not None
            if ((strict and not hapi.result_notice_bound(conn, op, allow_intent=True)) or
                    (is_review and not hapi.managed_operation_binding(conn, op))):
                observation = {}  # A stale/unbound sample is not current idle or activity evidence.
            fresh = delivery_timeout is not None and 0 <= now - observation.get('observed_at', 0) < delivery_timeout
            status = observation.get('status') if fresh else 'telemetry_unknown'
            progress = max(op['updated_at'], observation.get('progress_at', 0), observation.get('healthy_at', 0))
            if is_review and status == 'result_wait' and observation.get('clock') == 'review_dispatch/v1':
                progress = max(observation['progress_at'], observation['healthy_at'])
            if status == 'executing':
                continue
            if is_review and status == 'idle_without_result':
                continue  # Only the fresh collector may close/alert this review at 1800s.
            threshold = idle_timeout if status == 'result_wait' else delivery_timeout
            if status != 'idle_without_result' and (threshold is None or now - progress < threshold):
                continue
            alert(ref, epoch, 'worker_result_unresolved' if strict else 'operation_result_unresolved', ident,
                  slot_role=role, external=external, worker={'operation_id': ident, 'state': op['state'],
                      'trigger': 'delivering_timeout' if status == 'delivery_blocked' else status or 'telemetry_unknown'})

        # A committed timeout survives a crash before the liveness reservation.
        # Its outbox deliberately never delivers; this audit owns the one alert.
        for op in conn.execute("""SELECT o.* FROM operations o JOIN owner_events e
                ON e.event_id='review-idle-timeout:' || o.operation_id AND e.kind='review_idle_timeout'"""):
            target = _review_timeout_audience(conn, op)
            if target is None:
                continue
            epoch, role, external = target
            alert(op['task_ref'], epoch, journal.REVIEW_TIMEOUT_REASON, op['operation_id'],
                  slot_role=role, external=external, worker={'operation_id': op['operation_id'],
                      'state': op['state'], 'trigger': journal.REVIEW_TIMEOUT_REASON})

        # A terminal operation is not evidence that its independently durable
        # result reached the original caller. Unknown receipts remain fenced.
        if delivery_timeout is not None:
            for box in conn.execute("SELECT * FROM worker_outbox WHERE state IN ('pending','queued','unknown','failed')"):
                op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (box['operation_id'],)).fetchone()
                if not op or op['state'] not in journal.TERMINAL_STATES or journal.review_timed_out(conn, op):
                    continue
                ref, ident = op['task_ref'], op['operation_id']
                if task_lifecycle.terminal(conn, ref) or journal.operation_held(conn, op):
                    continue
                progress = _outbox_progress(conn, box, op['finished_at'] or op['updated_at'])
                if now - progress < delivery_timeout:
                    continue
                current_target = journal._has_worker_result(op, box) and journal._worker_target_current(conn, op, box)
                if current_target:
                    target_slot = _slot(conn, ref, box['slot_role'])
                    if target_slot and target_slot['status'] == 'held':
                        continue
                    epoch, role, external = box['owner_epoch'], box['slot_role'], bool(TASK.fullmatch(ref))
                    external = external and bool(journal._worker_result_payload(op, box))
                else:
                    # A stranded unknown receipt still needs an operator even
                    # if its original caller no longer exists. Never alert a successor.
                    epoch, role, external = box['owner_epoch'] or op['owner_epoch'] or 0, None, False
                alert(ref, epoch, 'result_delivery_unresolved', ident, slot_role=role, external=external,
                      worker={'operation_id': ident, 'state': op['state'], 'trigger': 'outbox_' + box['state']})

            for op in conn.execute("""SELECT o.* FROM operations o JOIN owner_events e
                ON e.event_id='tool-result:' || o.operation_id AND e.kind='tool_result_payload'
                WHERE o.kind='tool' AND o.state='completed' AND o.outcome='result_received'"""):
                ref, ident = op['task_ref'], op['operation_id']
                if (task_lifecycle.terminal(conn, ref) or journal.operation_held(conn, op)
                        or now - (op['finished_at'] or op['updated_at']) < delivery_timeout):
                    continue
                target = audience(op)
                epoch, role, external = target or (op['caller_owner_epoch'] or op['owner_epoch'] or 0, None, False)
                from bridge import tool_roles, markdown
                pending = None
                try:
                    meta = tool_roles.metadata(conn, ref, op['work_item_id'])
                    draft = tool_roles.stored_result(conn, op, meta)
                    item = conn.execute('SELECT issue_number FROM work_items WHERE task_ref=? AND work_item_id=?',
                                        (ref, op['work_item_id'])).fetchone()
                    if not TASK.fullmatch(ref) or not item or not item['issue_number'] or op['work_item_id'] != f"issue:{item['issue_number']}":
                        raise ValueError('tool_scope_denied')
                    repo = ref.rsplit('#', 1)[0]
                    body_sha = message.body_hash(markdown.guarded(draft[tool_roles.spec(meta['role'])['result_field']]))
                    receipt = conn.execute("SELECT comment_id FROM messages_out WHERE repo=? AND issue=? AND op=? AND role='worker' AND kind='discussion' AND body_sha=?",
                                           (repo, item['issue_number'], ident, body_sha)).fetchone()
                    if receipt and receipt['comment_id']:
                        continue
                    pending = receipt is not None
                except (ValueError, TypeError, KeyError):
                    external = False
                alert(ref, epoch, 'tool_result_receipt_unresolved', ident, slot_role=role, external=external,
                      worker={'operation_id': ident, 'state': op['state'],
                              'trigger': 'tool_comment_unknown' if pending else 'tool_result_unconsumed'})

        for wait in waits:
            ref = wait['task_ref']
            if not isinstance(ref, str) or not TASK.fullmatch(ref):
                continue
            slot = _slot(conn, ref)
            epoch = slot['owner_epoch'] if slot else journal.current_epoch(conn, ref, 'owner')
            if (not _liveness_eligible(conn, ref) or wait['owner_epoch'] not in (None, epoch)
                    or slot and slot['status'] in ('held', 'stopped', 'replacing')):
                continue
            assignment = conn.execute('''SELECT owner_epoch,state FROM owner_assignments
                WHERE task_ref=? AND slot_role='owner' AND ticket_id=? AND assignment_id=?''',
                (ref, wait['ticket_id'], wait['assignment_id'])).fetchone()
            if wait['kind'] == 'brief':
                # Recheck the current journal generation and the exact brief
                # after reading SA's independent snapshot. A late invocation
                # suppresses a new alert, not a pending signed-send recovery.
                text = wait['brief_text']
                if (not slot or not assignment or assignment['owner_epoch'] != epoch or assignment['state'] == 'ended'
                        or journal.current_epoch(conn, ref, 'owner') > epoch or wait['input_id'] != _brief_key(wait['ticket_id'], epoch)
                        or not isinstance(text, str) or not text.strip()
                        or hashlib.sha256(text.encode()).hexdigest() != wait['payload_sha256']):
                    continue
                identity = dict(task_ref=ref, ticket_id=wait['ticket_id'], owner_epoch=epoch, slot_role='owner')
                try:
                    brief = _find_brief(conn, identity, text)
                    brief_state = brief['state'] if brief else 'absent'
                except ValueError:
                    brief = None  # An identity conflict is unresolved, never replay it.
                    brief_state = 'identity_conflict'
                if not brief or not _brief_invoked(brief):
                    alert(ref, epoch, 'brief_budget_exhausted', wait['input_id'], brief_state=brief_state)
                continue
            if (assignment and (assignment['owner_epoch'] != epoch or assignment['state'] == 'ended')
                    or slot and wait['owner_epoch'] is None and not assignment):
                continue
            alert(ref, epoch, 'budget_exhausted', [wait[k] for k in ('ticket_id', 'assignment_id', 'input_id', 'since')])

        # Finish an already attempted signed send even if the observed state
        # recovered meanwhile; leaving its pending sequence would block later issue replies.
        # This bypass relies on message.send reusing a matching latest nonempty comment_id without a POST.
        for (key,) in conn.execute('''SELECT e.event_id FROM owner_events e JOIN messages_out m ON m.op=e.event_id
            WHERE e.kind='owner_liveness_alert' AND m.comment_id IS NULL'''):
            alerts.setdefault(key, False)

    # Same durable event key and signed message ledger across ticks/restarts. Never
    # repost a confirmed comment; unresolved sends use the existing reconciliation.
    runner = partial(subprocess.run, timeout=2)
    for key, fresh in alerts.items():
        with closing(journal.connect(path)) as conn:
            ref, epoch, raw = conn.execute('SELECT task_ref,owner_epoch,payload_json FROM owner_events WHERE event_id=?',
                                           (key,)).fetchone()
        payload = json.loads(raw)
        if fresh:
            print('cocodb-bridge: owner_liveness_alert ' + json.dumps(dict(task_ref=ref, owner_epoch=epoch, **payload)), file=sys.stderr)
        if not os.environ.get('COCODB_HMAC_KEY_FILE') or payload.get('operator_only') or not TASK.fullmatch(ref):
            continue
        repo, issue = ref.rsplit('#', 1)
        evidence = ', '.join(f'{k}={v}' for k, v in payload['unknown_external'].items())
        detected = datetime.fromtimestamp(payload['detected_at'], timezone.utc).isoformat(timespec='seconds')
        brief = payload.get('brief')
        brief_detail = f"brief={brief['input_id']} state={brief['state']}; " if brief else ''
        worker = payload.get('worker')
        worker_detail = (f"operation={worker['operation_id']} state={worker['state']} trigger={worker['trigger']}; "
                         if worker else '')
        body = (f"cocoDB-bot: needs-human {ref} epoch={epoch}, {payload['reason']} observed {detected}; "
                f"{brief_detail}{worker_detail}journal evidence: {evidence}. Unrecorded external effects remain unknown; "
                "please reconcile manually if still pending.")
        try:
            guard = None
            sender = partial(message.gh_send, runner=runner)
            if payload['reason'] == journal.REVIEW_TIMEOUT_REASON:
                from bridge import markdown
                sha = message.body_hash(markdown.guarded(body))

                def verify_timeout_target(conn):
                    op = conn.execute('SELECT * FROM operations WHERE operation_id=?',
                                      (worker['operation_id'],)).fetchone()
                    target = _review_timeout_audience(conn, op) if op and op['task_ref'] == ref else None
                    if not target or not target[2] or target[0] != epoch:
                        raise ValueError('review_timeout_audience_unresolved')

                def guard(conn):
                    # An existing exact send reservation permits reconciliation
                    # only (retry_unknown=False), even after a hold or handover.
                    if not conn.execute("SELECT 1 FROM messages_out WHERE repo=? AND issue=? AND op=? "
                                        "AND role='control' AND kind='brief' AND body_sha=?",
                                        (repo, int(issue), key, sha)).fetchone():
                        verify_timeout_target(conn)

                def sender(repo, issue, signed):
                    with closing(journal.connect(path)) as conn:
                        conn.execute('BEGIN')
                        verify_timeout_target(conn)
                    return message.gh_send(repo, issue, signed, runner=runner)

            message.send(path, repo, int(issue), 'control', 'brief', body, key,
                         runner=runner, sender=sender, retry_unknown=False, **({'guard': guard} if guard else {}))
        except Exception:
            pass


def snapshot(path, data):
    from bridge import quota
    task_ref = task(data)
    with journal.connect(path) as conn:
        conn.execute('BEGIN')
        _require_control_schema(conn)
        slot = _slot(conn, task_ref)
        instance = conn.execute("""SELECT * FROM owner_instances
            WHERE task_ref=? AND owner_epoch=? AND slot_role='owner'""",
            (task_ref, slot['owner_epoch'])).fetchone() if slot else None
        hold = conn.execute("SELECT held,control_seq FROM holds WHERE task_ref=? AND work_item_id='owner'",
                            (task_ref,)).fetchone()
        lifecycle = conn.execute('SELECT terminal_state FROM task_lifecycle WHERE task_ref=?',
                                 (task_ref,)).fetchone()
        terminal = lifecycle[0] if lifecycle and lifecycle[0] in task_lifecycle.TERMINAL_STATES else None
        queued = _queued_request(conn, task_ref, 'owner')
        intent = conn.execute("""SELECT * FROM owner_admission_intents WHERE task_ref=?
            AND slot_role='owner' AND state!='cancelled' ORDER BY queued_at,input_id LIMIT 1""", (task_ref,)).fetchone()
        mode = conn.execute('SELECT owner_mode FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
        pool = (instance['runtime'] if instance else queued['pool'] if queued else intent['pool'] if intent else
                ('agy' if mode[0] == 'single_neon' else 'claude') if mode else None)
        now = time.time()
        active = False
        if slot and pool in ('claude', 'agy') and not terminal:
            config = quota.Config.from_env() if pool == 'claude' else quota.AgyConfig.from_env()
            active = any(row['task_ref'] == task_ref and row['slot_role'] == 'owner'
                         for row in quota.active_owner_slots(conn, pool, now, config.window_seconds))
        held = bool(hold and hold['held'] or slot and slot['status'] == 'held')
        reason, due = None, None
        if terminal:
            status, reason = 'terminal', 'task_terminal'
        elif held:
            status, reason = 'held', 'root_held' if hold and hold['held'] else 'owner_held'
        elif active:
            status = ('unknown' if slot['status'] == 'unknown' else
                      'current' if slot['status'] == 'ready' and _authenticated_slot(slot, instance)
                      else 'provisioning')
            if status == 'provisioning' and intent and intent['operation_id'] == slot['current_operation_id']:
                due = intent['lease_until']
        elif queued or intent and intent['state'] == 'quota_queued':
            status, reason = 'quota_queued', queued['reason'] if queued else intent['reason']
            if pool == 'claude' and reason in ('seven_day_limited', 'seven_day_threshold'):
                due = quota._weekly_snapshot(conn, quota.Config.from_env(), now)['reset_at']
            elif pool in ('claude', 'agy') and reason == 'five_hour_limited':
                due = quota.exhausted_until(conn, pool, now)
        else:
            status = 'unknown' if slot else 'absent'
        result = dict(status=status, control_seq=hold['control_seq'] if hold else 0, pool=pool, reason=reason,
                      retry_after_seconds=max(0, math.ceil(due-now)) if due is not None else None,
                      next_due_at=datetime.fromtimestamp(due, timezone.utc).isoformat() if due is not None else None,
                      has_active_slot=active, has_admission_intent=bool(intent or queued), held=held,
                      terminal_state=terminal)
        epoch = slot['owner_epoch'] if slot else journal.current_epoch(conn, task_ref, 'owner')
        if epoch:
            result['owner_epoch'] = epoch
        return result


def _inspect_control_events(conn, task_ref, cursor=None):
    if conn.execute('PRAGMA user_version').fetchone()[0] < 21:
        return []
    control = conn.execute('''SELECT seq FROM owner_control_events WHERE event_id=?
        AND (task_ref=? OR scope='pool')''', (cursor, task_ref)).fetchone() if cursor else None
    return [dict(row, payload={}) for row in conn.execute('''SELECT * FROM owner_control_events
        WHERE seq>? AND (task_ref=? OR (scope='pool' AND pool IN (
            SELECT pool FROM owner_admission_intents WHERE task_ref=?
            UNION SELECT pool FROM owner_quota_queue WHERE task_ref=?
            UNION SELECT runtime FROM owner_instances WHERE task_ref=?
            UNION SELECT CASE owner_mode WHEN 'single_neon' THEN 'agy' ELSE 'claude' END
                FROM owner_modes WHERE task_ref=?
            UNION SELECT 'agy' FROM owner_modes WHERE task_ref=? AND owner_mode='dual_opus_neon')))
        ORDER BY seq''', (control[0] if control else 0, task_ref, *(task_ref,)*5))]


def _inspect_liveness_events(conn, task_ref, cursor=None):
    previous = conn.execute('SELECT seq FROM owner_events WHERE event_id=? AND task_ref=?', (cursor, task_ref)).fetchone() if cursor else None
    events = []
    for row in conn.execute("SELECT * FROM owner_events WHERE task_ref=? AND kind IN ('owner_liveness_alert','review_idle_timeout') AND seq>? ORDER BY seq",
                            (task_ref, previous[0] if previous else 0)):
        event = dict(row)
        event['payload'] = json.loads(event.pop('payload_json'))
        events.append(event)
    return events


def inspect(path, data, client=None):
    slot_role = data.get("slot_role", "owner")
    task_ref = task(data)
    ticket_id = data.get("ticket_id")
    if ticket_id is not None:
        field(data, "ticket_id")
    with journal.connect(path) as schema_conn:
        try:
            schema_conn.execute(f"SELECT 1 FROM {journal.slot_table(slot_role)} LIMIT 1")
        except journal.sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                raise ValueError("schema_incompatible") from exc
            raise
    from bridge import quota
    quota_snapshot = quota_status(path, client)
    if slot_role == 'owner':
        _ensure_quota_fallback(path, task_ref, client)
    cursor = data.get("since_event_id")
    with journal.connect(path) as conn:
        queued = _queued_request(conn, task_ref, slot_role)
        root_held = journal.root_held(conn, task_ref)
        secondary_suppressed = _fallback_mode(conn, task_ref) or bool(quota.exhausted_until(conn, 'agy'))
        if queued and not root_held:
            result = {"status": "quota_queued", "reason": queued['reason'], "quota": quota_snapshot,
                      "owner": None, "deliveries": [], "events": _inspect_control_events(conn, task_ref, cursor) +
                      _inspect_liveness_events(conn, task_ref, cursor)}
            if secondary_suppressed:
                result['secondary_status'] = _secondary_wait()
            return result
    if client is not None:
        _reconcile_launch_exit(path, task_ref, client, slot_role)
        reconcile_inputs(path, task_ref, client, slot_role)
        collect_agy_usage(path, task_ref, client, slot_role)
        if slot_role == "owner":
            _reconcile_launch_exit(path, task_ref, client, "secondary_owner")
            reconcile_inputs(path, task_ref, client, "secondary_owner")
            collect_agy_usage(path, task_ref, client, "secondary_owner")
            with journal.connect(path) as failed_conn:
                failed = failed_conn.execute("SELECT 1 FROM operations o JOIN owner_slots s ON s.current_operation_id=o.operation_id WHERE s.task_ref=? AND o.state='spawn_failed'", (task_ref,)).fetchone()
            if failed:
                maybe_upgrade(path, task_ref, "failed: owner_process_exited", client)
        with journal.connect(path) as pending_conn:
            pending_worker = [row[0] for row in pending_conn.execute(
                """SELECT operation_id FROM worker_outbox WHERE task_ref=?
                AND state IN ('pending','queued','unknown') ORDER BY rowid""",
                (task_ref,))]
        for operation_id in pending_worker:
            flush_worker(path, operation_id, client)
    quota_snapshot = quota_status(path)
    with journal.connect(path) as conn:
        try:
            slot = _slot(conn, task_ref, slot_role)
        except Exception as exc:
            if "no such table" in str(exc):
                raise ValueError("schema_incompatible") from exc
            raise
        if not slot:
            return {"status": "held" if journal.root_held(conn, task_ref) else "absent",
                    "owner": None, "deliveries": [], "events": _inspect_control_events(conn, task_ref, cursor) +
                    _inspect_liveness_events(conn, task_ref, cursor)}
        held = journal.root_held(conn, task_ref) or slot["status"] == "held"
        cursor_seq = 0
        if cursor:
            row = conn.execute("SELECT seq FROM owner_events WHERE event_id=? AND task_ref=?",
                               (cursor, task_ref)).fetchone()
            if not row:
                raise ValueError("unknown since_event_id")
            cursor_seq = row["seq"]
        delivery_sql = f"""SELECT task_ref,ticket_id,assignment_id,slot_role,owner_epoch,input_id,local_id,state,
            source,source_event_id,payload_sha256,received_at,invoked_at,finished_at
            FROM owner_inputs WHERE task_ref=? AND slot_role='{slot_role}'"""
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
            if event['kind'] == 'tool_result_payload':
                event['payload'].pop('text', None)  # Only tool.inspect exposes the consumable draft.
        instance = conn.execute(f"""SELECT * FROM owner_instances
            WHERE task_ref=? AND owner_epoch=? AND slot_role='{slot_role}'""", (task_ref, slot["owner_epoch"])).fetchone()
        authenticated = _authenticated_slot(slot, instance)
        status = ("held" if held else "unknown" if slot["status"] in ("unknown", "stopped", "replacing")
                  else "provisioning" if slot["status"] != "ready" or not authenticated
                  else "unknown" if client is None else "current")
        result = {"status": status, "owner": dict(slot), "deliveries": deliveries, "events": events,
                  "quota": quota_snapshot, "dispatch_only": bool(instance and task_ref in (quota_snapshot["agy"] if instance["runtime"] == "agy" else quota_snapshot)["dispatch_only"])}
        if held:
            events.extend(_inspect_control_events(conn, task_ref, cursor))
        mode = conn.execute("SELECT owner_mode,upgraded,upgrade_reason,receipt_text,upgrade_state FROM owner_modes WHERE task_ref=?", (task_ref,)).fetchone()
        if mode and mode["owner_mode"] != "single_opus":
            result.update(dict(mode))
            secondary = _slot(conn, task_ref, "secondary_owner")
            result["secondary_owner"] = dict(secondary) if secondary else None
            if secondary_suppressed:
                result['secondary_status'] = _secondary_wait()
        return result


def flush_worker(path, operation_id, client=None):
    """Deliver one completed worker result to its own current Owner, idempotently."""
    with journal.connect(path) as conn:
        task_row = conn.execute('''SELECT o.* FROM worker_outbox w JOIN operations o
            ON o.operation_id=w.operation_id AND o.task_ref=w.task_ref
            WHERE w.operation_id=? AND o.kind='worker' AND o.state IN ('completed','failed','cancelled')''',
            (operation_id,)).fetchone()
        box = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (operation_id,)).fetchone()
        fallback = (task_row and box and box['state'] not in ('invoked', 'stale_evidence')
                    and not journal.is_review_operation(conn, task_row) and not journal.operation_held(conn, task_row)
                    and not task_lifecycle.terminal(conn, task_row['task_ref']) and journal._worker_target_current(conn, task_row, box))
    if fallback:
        _ensure_quota_fallback(path, task_row['task_ref'], client)
    with journal.transaction(path) as conn:
        row = conn.execute("SELECT * FROM worker_outbox WHERE operation_id=?", (operation_id,)).fetchone()
        if row is None:
            return {"status": "absent"}
        row = dict(row)
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        if (not journal._has_worker_result(op, row) or op['task_ref'] != row['task_ref']
                or not journal._worker_result_payload(op, row)):
            if not journal.root_held(conn, row['task_ref']) and not (op and journal.operation_held(conn, op)):
                conn.execute("UPDATE worker_outbox SET state='stale_evidence' WHERE operation_id=?", (operation_id,))
            return {'status': 'stale_evidence', 'local_id': row['local_id']}
        if task_lifecycle.terminal(conn, row['task_ref']):
            return {'status': 'held', 'reason': 'task_terminal', 'local_id': row['local_id']}
        if journal.operation_held(conn, op):
            return {'status': 'held', 'local_id': row['local_id']}
        if journal.review_timed_out(conn, op):
            if row['state'] != 'stale_evidence':
                conn.execute("UPDATE worker_outbox SET state='stale_evidence' WHERE operation_id=?", (operation_id,))
            return {'status': 'stale_evidence', 'local_id': row['local_id']}
        slot_role = row["slot_role"]
        slot = _slot(conn, row["task_ref"], slot_role)
        if row["state"] in ("stale_evidence", "invoked"):
            return {"status": row["state"], "local_id": row["local_id"]}
        if (row['state'] == 'pending' and row['target_hapi_session_id'] is None
                and journal._operator_result_payload(op, row) and journal._worker_target_current(conn, op, row)):
            if not slot['current_hapi_session_id']:
                return {'status': 'held', 'local_id': row['local_id']}
            row['target_hapi_session_id'] = slot['current_hapi_session_id']
            conn.execute('UPDATE worker_outbox SET target_hapi_session_id=? WHERE operation_id=?',
                         (row['target_hapi_session_id'], operation_id))
        if (slot_role == 'secondary_owner' and _fallback_mode(conn, row['task_ref'])
                and not journal.is_review_operation(conn, op) and row['state'] != 'unknown'):
            if (not slot or slot['owner_epoch'] != row['owner_epoch'] or
                    slot['current_hapi_session_id'] != row['target_hapi_session_id']):
                conn.execute("UPDATE worker_outbox SET state='stale_evidence' WHERE operation_id=?", (operation_id,))
                return {'status': 'stale_evidence', 'local_id': row['local_id']}
            primary = _slot(conn, row['task_ref'])
            if not primary or not primary['current_hapi_session_id']:
                return {'status': 'held', 'local_id': row['local_id']}
            # Preserve the payload and local ID; only its delivery target changes.
            conn.execute("""UPDATE worker_outbox SET slot_role='owner',owner_epoch=?,target_hapi_session_id=?,
                state='pending' WHERE operation_id=?""",
                (primary['owner_epoch'], primary['current_hapi_session_id'], operation_id))
            row = dict(conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (operation_id,)).fetchone())
            slot_role, slot = 'owner', primary
        if not journal._worker_target_current(conn, op, row) or not slot or slot["owner_epoch"] != row["owner_epoch"] or\
                slot["current_hapi_session_id"] != row["target_hapi_session_id"]:
            conn.execute("UPDATE worker_outbox SET state='stale_evidence' WHERE operation_id=?", (operation_id,))
            return {"status": "stale_evidence", "local_id": row["local_id"]}
        if journal.root_held(conn, row["task_ref"]) or slot["status"] != "ready" or _quota_exhausted(conn, slot, slot_role):
            return {"status": "held", "local_id": row["local_id"]}
        if conn.execute("SELECT 1 FROM context_handoffs WHERE successor_operation_id=? AND kind='owner' AND status='provisioning'",
                        (slot['current_operation_id'],)).fetchone():
            return {"status": "held", "local_id": row["local_id"]}
        sending = row['state'] in ('pending', 'failed')
        if sending:
            # Only one unconsumed result for this exact Owner identity. Claim
            # durably before POST so concurrent finish/inspect/tick calls
            # cannot both send (or resend an ambiguous HTTP request).
            if conn.execute("""SELECT 1 FROM worker_outbox WHERE task_ref=? AND slot_role=?
                    AND owner_epoch=? AND target_hapi_session_id=? AND operation_id!=?
                    AND state IN ('queued','unknown') LIMIT 1""",
                    (row['task_ref'], slot_role, row['owner_epoch'], row['target_hapi_session_id'], operation_id)).fetchone():
                return {'status': row['state'], 'local_id': row['local_id']}
            client = client or hapi.Client()  # Constructor validates config; no I/O before the claim.
            conn.execute("UPDATE worker_outbox SET state='unknown' WHERE operation_id=?", (operation_id,))
            row['state'] = 'unknown'
        elif row['state'] not in ('queued', 'unknown'):
            return {'status': row['state'], 'local_id': row['local_id']}
    client = client or hapi.Client()
    endpoint = hapi.session_path(row["target_hapi_session_id"])
    lookup = {"local_id": row["local_id"], "hapi_session_id": row["target_hapi_session_id"]}
    try:
        if not sending:
            state = hapi.queued_state(client, lookup)
            status = "invoked" if state == "running" else "queued" if state == "delivering" else "unknown"
        else:
            response = client.post(endpoint + "/messages", {"text": row["payload_json"],
                                                           "localId": row["local_id"]})
            ack = response.get('ok') if isinstance(response, dict) else None
            status = 'queued' if ack is True else 'failed' if ack is False else 'unknown'
    except hapi.HapiError as exc:
        status = ("unknown" if exc.unknown else "failed") if sending else row['state']
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (operation_id,)).fetchone()
        if not current:
            return {'status': 'absent'}
        if dict(current) != row:
            return {'status': current['state'], 'local_id': current['local_id']}
        slot = _slot(conn, row["task_ref"], slot_role)
        if not slot or slot['status'] in ('stopped', 'replacing') or slot["owner_epoch"] != row["owner_epoch"] or \
                slot['current_hapi_session_id'] != row['target_hapi_session_id']:
            status = "stale_evidence"
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        if not op or not journal._worker_target_current(conn, op, row):
            status = 'stale_evidence'
        if status == 'queued':
            _record_outbox_progress(conn, row, time.time())
        if status != row['state']:
            conn.execute("UPDATE worker_outbox SET state=?,delivered_at=? WHERE operation_id=?",
                         (status, time.time() if status == "invoked" else None, operation_id))
    return {"status": status, "local_id": row["local_id"]}


def sweep_worker_outbox(path, client):
    """Advance formal results on the existing daemon tick, not on queue ACK."""
    with journal.connect(path) as conn:
        pending = [row[0] for row in conn.execute("SELECT operation_id FROM worker_outbox "
                   "WHERE state IN ('pending','queued','unknown') ORDER BY rowid")]
    for operation_id in pending:
        try:
            flush_worker(path, operation_id, client)
        except (ValueError, hapi.HapiError, KeyError, TypeError, journal.sqlite3.Error):
            continue


def flush_operator_termination(path, receipt):
    if receipt.get('mutated') and receipt.get('owner_notification') == 'queued':
        try:
            receipt['owner_delivery'] = flush_worker(path, receipt['operation_id'])
        except Exception as exc:
            receipt['owner_delivery'] = {'status': 'pending', 'reason': type(exc).__name__}
    return receipt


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
    slot_role = session_role(path, data.get("hapi_session_id"))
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
        slot = _slot(conn, row["task_ref"], slot_role)
        if not slot or slot["owner_epoch"] != row["owner_epoch"] or\
                slot["current_hapi_session_id"] != session:
            raise ValueError("stale_owner")
        if not row["process_marker"] or row["process_marker"] != marker:
            raise ValueError("hapi_runner_marker_mismatch")
        if row["credential_hash"]:
            raise ValueError("credential_already_claimed")
        secret = os.urandom(32).hex()
        conn.execute(f"""UPDATE owner_instances SET credential_hash=?,credential_issued_at=?
            WHERE task_ref=? AND owner_epoch=? AND slot_role='{slot_role}'""",
            (hashlib.sha256(secret.encode()).hexdigest(), time.time(),
             row["task_ref"], row["owner_epoch"]))
        return {"status": "claimed", "slot_role": slot_role, "runtime": row["runtime"], "task_ref": row["task_ref"],
                "owner_epoch": row["owner_epoch"], "credential": secret,
                "worktree": row["worktree"]}


WORKER_ACTIVE_STATES = frozenset({"delivering", "running", "spawning"})


def claim_worker(path, data, runner_marker=None, cwd=None):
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
        fallback = False
        if not rows and cwd:
            # HAPI codex spawns app-server before sending the session webhook, so /spawn has
            # not yet published hapi_session_id. Match only a fresh, uniquely bound spawning
            # worker whose active lease matches the canonicalized worktree and task/work_item.
            canonical_cwd = str(Path(cwd).resolve())
            rows = conn.execute("""SELECT o.* FROM operations o
                JOIN worktree_leases l ON l.lease_id=o.lease_id
                WHERE o.state='spawning' AND o.work_item_id!='owner'
                AND o.hapi_session_id IS NULL AND o.worker_credential_hash IS NULL
                AND o.updated_at>=?
                AND l.status IN ('intent','active','releasing','unknown')
                AND l.task_ref=o.task_ref AND l.work_item_id=o.work_item_id
                AND l.worktree_path=?""", (time.time() - 60.0, canonical_cwd)).fetchall()
            if len(rows) > 1:
                raise ValueError("ambiguous_spawning_worker")
            fallback = bool(rows)
        if not rows:
            # /spawn may still be publishing this session; managed wrappers retry this result.
            return {"status": "direct"}
        active = [row for row in rows if row["state"] in WORKER_ACTIVE_STATES]
        if len(active) != 1:
            raise ValueError("stale_worker")
        row = active[0]
        if conn.execute("SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?",
                        (session, row["operation_id"])).fetchone():
            raise ValueError("session_conflict")
        if row["worker_process_marker"] and row["worker_process_marker"] != marker:
            logging.getLogger(__name__).warning(
                "worker claim rejected: hapi_runner_marker_mismatch operation_id=%s",
                row["operation_id"])
            raise ValueError("hapi_runner_marker_mismatch")
        if fallback and conn.execute("""SELECT 1 FROM operations WHERE worker_process_marker=?
            AND operation_id!=? AND state IN ('spawning','delivering','running')""",
            (marker, row["operation_id"])).fetchone():
            raise ValueError("hapi_runner_marker_mismatch")
        if row["worker_credential_hash"]:
            raise ValueError("credential_already_claimed")
        secret = os.urandom(32).hex()
        # The host-only runner attests the wrapper ancestry on first issuance.
        updated = conn.execute("""UPDATE operations SET hapi_session_id=COALESCE(hapi_session_id, ?),
            worker_credential_hash=?,worker_credential_issued_at=?,worker_process_marker=?
            WHERE operation_id=? AND worker_credential_hash IS NULL
            AND (hapi_session_id IS NULL OR hapi_session_id=?)""",
            (session, hashlib.sha256(secret.encode()).hexdigest(), time.time(), marker,
             row["operation_id"], session)).rowcount
        if updated != 1:
            raise ValueError("credential_already_claimed")
        return {"status": "claimed", "operation_id": row["operation_id"],
                "task_ref": row["task_ref"], "work_item_id": row["work_item_id"],
                "owner_epoch": row["owner_epoch"], "credential": secret}


def require_worker(path, operation_id, credential=None, session=None, *, include_operation=False):
    credential = credential or os.environ.get("COCODB_WORKER_CREDENTIAL")
    session = session or os.environ.get("HAPI_SESSION_ID")
    if not credential or not session:
        raise ValueError("worker_credential_required")
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
        active = WORKER_ACTIVE_STATES | {'delivery_unknown'} if include_operation else WORKER_ACTIVE_STATES
        if (not row or row["kind"] not in ("worker", "tool") or row["work_item_id"] in ("owner", "secondary_owner")
                or row["state"] not in active):
            raise ValueError("stale_worker")
        if row["hapi_session_id"] != session or not row["worker_credential_hash"] or not hmac.compare_digest(
                row["worker_credential_hash"], hashlib.sha256(credential.encode()).hexdigest()):
            raise ValueError("worker_credential_invalid")
        actor = {"kind": "worker", "operation_id": row["operation_id"], "task_ref": row["task_ref"],
                "work_item_id": row["work_item_id"], "owner_epoch": row["owner_epoch"],
                "hapi_session_id": session}
        if include_operation:
            actor['_operation'] = dict(row)
        return actor


def session_role(path, session):
    with journal.connect(path) as conn:
        row = conn.execute("SELECT slot_role FROM owner_instances WHERE hapi_session_id=?", (session,)).fetchone()
    return row[0] if row else "owner"


def safe_held_detail(detail):
    allowed = {'root_held', 'agy_quota_limited', 'upgrade_queued', 'agy_fallback_mode'}
    if isinstance(detail, str) and re.fullmatch(r'[a-z0-9_,]+', detail) and set(detail.split(',')) <= allowed:
        return detail
    return None


class OwnerHeldError(ValueError):
    def __init__(self, detail):
        super().__init__('owner_held')
        self.error_detail = safe_held_detail(detail)


def require_owner(path, task_ref, action, credential=None, session=None, native=None,
                  expected_epoch=None, required_role=None):
    credential = credential or os.environ.get("COCODB_OWNER_CREDENTIAL")
    session = session or os.environ.get("HAPI_SESSION_ID")
    if not credential or not session:
        raise ValueError("owner_credential_required")
    with journal.connect(path) as conn:
        instance = conn.execute("SELECT * FROM owner_instances WHERE hapi_session_id=?", (session,)).fetchone()
        slot_role = instance["slot_role"] if instance else "owner"
        slot = _slot(conn, task_ref, slot_role)
        if not slot or slot["current_hapi_session_id"] != session or (expected_epoch is not None and slot["owner_epoch"] != expected_epoch):
            raise ValueError("stale_owner")
        if not instance or instance["task_ref"] != task_ref or instance["owner_epoch"] != slot["owner_epoch"] or instance["ended_at"] is not None:
            raise ValueError("stale_owner")
        if instance["role"] != slot_role or (required_role and slot_role != required_role) or not instance["credential_hash"] or not hmac.compare_digest(instance["credential_hash"], hashlib.sha256(credential.encode()).hexdigest()):
            raise ValueError("owner_credential_invalid")
        if slot_role == "secondary_owner" and action not in ("hook", "bind-native", "dispatch", "inspect", "reconcile", "report", "escalate", "task.work_item.list", "task.labels.plan", "task.labels.dry-run", "task.publish_md.local", "owner.probe"):
            raise ValueError("secondary_owner_forbidden")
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
            raise OwnerHeldError('root_held')
        if instance['runtime'] == 'agy' and _quota_exhausted(conn, slot, slot_role):
            from bridge import quota
            details = ['agy_quota_limited'] if quota.exhausted_until(conn, 'agy') else []
            if _fallback_mode(conn, slot['task_ref']):
                mode = conn.execute('SELECT upgrade_state FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
                details.append('upgrade_queued' if mode and mode[0] == 'quota_queued' else 'agy_fallback_mode')
            raise OwnerHeldError(','.join(details))
        return {"kind": "owner", "slot_role": slot_role, "task_ref": task_ref, "owner_epoch": slot["owner_epoch"],
                "hapi_session_id": session, "native_session_id": slot["current_native_session_id"], "credential": credential}


def _resume_slot(path, task_ref, client=None, slot_role="owner"):
    """Release and reconcile held Owner inputs using their original local IDs."""
    with journal.transaction(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            rows = conn.execute('SELECT * FROM owner_inputs WHERE task_ref=? AND slot_role=? '
                                "AND state IN ('accepted','held','queued','unknown') AND invoked_at IS NULL ORDER BY id",
                                (task_ref, slot_role))
            return {'status': 'held', 'reason': 'task_terminal',
                    'receipts': [_receipt(row) for row in rows]}
        if journal.root_held(conn, task_ref):
            raise ValueError("continue requires released root hold")
        slot = _slot(conn, task_ref, slot_role)
        if not slot:
            return {"status": "absent", "receipts": []}
        if slot["status"] == "held":
            state = "ready" if slot["current_native_session_id"] else "provisioning"
            conn.execute(f"UPDATE {journal.slot_table(slot_role)} SET status=?,updated_at=? WHERE task_ref=?",
                         (state, time.time(), task_ref))
        slot = dict(_slot(conn, task_ref, slot_role))
        rows = [dict(row) for row in conn.execute(f"""SELECT * FROM owner_inputs WHERE task_ref=?
            AND owner_epoch=? AND slot_role='{slot_role}' AND state IN ('accepted','held','queued','unknown') AND invoked_at IS NULL ORDER BY id""",
            (task_ref, slot["owner_epoch"]))]
        outbox = [row[0] for row in conn.execute("SELECT operation_id FROM worker_outbox WHERE task_ref=? AND state IN ('pending','queued','unknown') ORDER BY rowid", (task_ref,))]
    if slot["status"] != "ready":
        return {"status": "unknown", "receipts": [_receipt(row) for row in rows]}
    client = client or hapi.Client()
    receipts = [_deliver_one(path, row, slot, client) for row in rows]
    worker = [flush_worker(path, operation_id, client) for operation_id in outbox]
    return {"status": "delivered", "receipts": receipts, "worker_receipts": worker}


def ingest(path, task_ref, source, source_event_id, text, client=None):
    slot_role = "owner"
    """Route a known GitHub/HAPI event to its parent without SA reassessment."""
    if not TASK.fullmatch(task_ref) or source not in ("github", "hapi"):
        raise ValueError("invalid known input route")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("input text is required")
    _ensure_quota_fallback(path, task_ref, client)
    with journal.transaction(path) as conn:
        slot = _slot(conn, task_ref, slot_role)
        if not slot and _fallback_mode(conn, task_ref):
            slot_role = 'secondary_owner'
            slot = _slot(conn, task_ref, slot_role)
        if not slot:
            return {"status": "unrelated"}
        terminal = task_lifecycle.terminal(conn, task_ref)
        held = terminal or journal.root_held(conn, task_ref) or slot["status"] == "held" or _quota_exhausted(conn, slot, slot_role)
        item = {"input_id": source + ":" + source_event_id, "source": source,
                "source_event_id": source_event_id, "text": text,
                "payload_sha256": hashlib.sha256(text.encode()).hexdigest()}
        row = _input(conn, task_ref, slot["owner_epoch"], None, None, item, held, slot_role)
        slot = dict(slot)
    if slot["status"] != "ready" or held:
        if terminal:
            return {'status': 'held', 'reason': 'task_terminal', 'receipt': _receipt(row)}
        return {"status": "held" if held else "unknown", "receipt": _receipt(row)}
    receipt = _deliver_one(path, row, slot, client or hapi.Client())
    if receipt.get('reason') == 'task_terminal':
        return {'status': 'held', 'reason': 'task_terminal', 'receipt': receipt}
    return {"status": receipt["state"], "receipt": receipt}


def _formal_review_wake(conn, task_ref, event_id):
    if event_id.startswith('sweep:completion:'):
        return journal.formal_review_outbox(conn, event_id[len('sweep:completion:'):])
    if event_id.startswith('sweep:review:'):
        parts = event_id.split(':', 4)
        if len(parts) == 5:
            plan = conn.execute('SELECT operation_id FROM reviews WHERE task_ref=? AND repo=? AND pr=? AND reviewed_head=?',
                                (task_ref, parts[2], parts[3], parts[4])).fetchone()
            return bool(plan and plan['operation_id'] and journal.formal_review_outbox(conn, plan['operation_id']))
    return False


def sweep_wake(path, task_ref, event_id, text, client, slot_role="owner"):
    """Persist a control input once, then reconcile with its original local ID."""
    with journal.transaction(path) as conn:
        if _formal_review_wake(conn, task_ref, event_id):
            return {'status': 'duplicate', 'reason': 'formal_review_result_outbox'}
        slot = _slot(conn, task_ref, slot_role)
        if (task_lifecycle.terminal(conn, task_ref) or not slot or
                slot["status"] != "ready" or journal.root_held(conn, task_ref)):
            return {"status": "held"}
        # A PR/head identity stays unique even if its task association changes.
        row = conn.execute("SELECT * FROM owner_inputs WHERE source='control' AND source_event_id=?",
                           (event_id,)).fetchone()
        if row:
            if (row["task_ref"], row["owner_epoch"], row["slot_role"]) != (
                    task_ref, slot["owner_epoch"], slot_role):
                return {"status": "duplicate"}
            row = dict(row)
        else:
            row = _input(conn, task_ref, slot["owner_epoch"], None, None,
                {"input_id": event_id, "source": "control", "source_event_id": event_id,
                 "text": text, "payload_sha256": hashlib.sha256(text.encode()).hexdigest()}, False,
                slot_role)
        slot = dict(slot)
    receipt = _deliver_one(path, row, slot, client or hapi.Client())
    return {"status": receipt["state"], "receipt": receipt}


def require_if_managed(path, task_ref, action):
    with journal.connect(path, write=True) as conn:
        managed = _slot(conn, task_ref) is not None or _slot(conn, task_ref, "secondary_owner") is not None
    return require_owner(path, task_ref, action) if managed else None


REPORT_STATES = {"progress", "waiting", "ready", "blocked", "failed", "dropped"}


def record_report(path, task_ref, data, commit=True, actor=None, client=None):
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
    actor = actor or require_owner(path, task_ref, "report")
    if actor["slot_role"] == "secondary_owner" and state != "progress":
        raise ValueError("secondary_owner_forbidden")
    payload = {"report_id": report_id, "state": state, "summary": summary}
    for key in ("question", "askedBy", "answers"):
        if key in data:
            payload[key] = data[key]
    with journal.transaction(path) as conn:
        journal.require_caller(conn, actor, task_ref, "report")
        assignment = conn.execute("""SELECT 1 FROM owner_assignments WHERE task_ref=?
            AND ticket_id=? AND assignment_id=? AND owner_epoch=? AND slot_role=? AND state!='ended'""",
            (task_ref, ticket_id, assignment_id, actor["owner_epoch"], actor["slot_role"])).fetchone()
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
        result = {"status": "recorded", "event_id": event_id}
    if state == "failed":
        result["upgrade"] = maybe_upgrade(path, task_ref, "failed: " + summary, client)
    return result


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


def reconcile_inputs(path, task_ref, client, slot_role="owner"):
    with journal.connect(path) as conn:
        blocked_reason = None
        if task_lifecycle.terminal(conn, task_ref):
            blocked_reason = 'task_terminal'
        elif journal.root_held(conn, task_ref):
            blocked_reason = 'root_held'
        else:
            slot = _slot(conn, task_ref, slot_role)
            if not slot or not slot["current_hapi_session_id"]:
                blocked_reason = 'slot_not_ready'
            elif _quota_exhausted(conn, slot, slot_role):
                blocked_reason = 'quota_exhausted'
        if blocked_reason:
            # These guards return before held rows can reach _deliver_one's
            # audit path. Record the denial without attempting delivery.
            held = conn.execute("""SELECT * FROM owner_inputs WHERE task_ref=? AND slot_role=?
                AND state='held' AND invoked_at IS NULL ORDER BY id""", (task_ref, slot_role)).fetchall()
            if held:
                with journal.transaction(path) as audit_conn:
                    for row in held:
                        _delivery_blocked(audit_conn, row, blocked_reason)
            if blocked_reason in ('task_terminal', 'root_held'):
                return {'status': 'held', 'reason': blocked_reason}
            return
        rows = [dict(row) for row in conn.execute(f"""SELECT * FROM owner_inputs WHERE task_ref=?
            AND owner_epoch=? AND slot_role='{slot_role}' AND state IN ('accepted','held','queued','unknown','invoked') ORDER BY id""",
            (task_ref, slot["owner_epoch"]))]
        slot = dict(slot)
        instance = conn.execute('SELECT * FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                                (task_ref, slot['owner_epoch'], slot_role)).fetchone()
    for row in rows:
        try:
            if row['state'] == 'accepted':
                if row['invoked_at'] is None:
                    if _current_input_instance(row, instance):
                        _deliver_one(path, row, slot, client, recovery=True)
                    else:
                        with journal.transaction(path) as conn:
                            _delivery_blocked(conn, row, 'historical_input')
                continue
            if row['state'] == 'held':
                _deliver_one(path, row, slot, client)
                continue
            state = row["state"]
            if state in ("queued", "unknown"):
                observed = hapi.queued_state(client, {"hapi_session_id": slot["current_hapi_session_id"],
                                                      "local_id": row["local_id"]})
                state = "invoked" if observed == "running" and not _brief_input(row) else\
                        "queued" if observed in ("running", "delivering") else "unknown"
            if state == "invoked" and _turn_finished(client, slot["current_hapi_session_id"],
                                                       row["local_id"]):
                state = "turn_ended"
        except (hapi.HapiError, ValueError, KeyError, TypeError):
            continue
        if state != row["state"]:
            with journal.transaction(path) as conn:
                current = _slot(conn, task_ref, slot_role)
                if (journal.root_held(conn, task_ref) or not current or current['owner_epoch'] != row['owner_epoch']
                        or current['current_hapi_session_id'] != slot['current_hapi_session_id']):
                    continue
                if _brief_input(row):
                    try:
                        _brief_context(conn, row, slot)
                    except ValueError as exc:
                        _delivery_blocked(conn, row, str(exc))
                        continue
                changed = conn.execute("""UPDATE owner_inputs SET state=?,invoked_at=CASE WHEN ? IN
                    ('invoked','turn_ended') THEN COALESCE(invoked_at,?) ELSE invoked_at END,
                    finished_at=CASE WHEN ?='turn_ended' THEN ? ELSE finished_at END WHERE """ +
                    DELIVERY_KEY + ' AND state=?',
                    (state, state, time.time(), state, time.time(), *_delivery_key(row), row['state'])).rowcount
                if not changed:
                    continue
                _event(conn, task_ref, row["owner_epoch"],
                       "turn_ended" if state == "turn_ended" else "invoked" if state == "invoked"
                       else "accepted", row["input_id"], row["assignment_id"],
                       {"state": state, "local_id": row["local_id"]})


def sweep_ready_inputs(path, client):
    """Recover current ready inputs, and only observe uncertain/queued sends."""
    for role in ('owner', 'secondary_owner'):
        with journal.connect(path) as conn:
            rows = [dict(row) for row in conn.execute(f'''SELECT i.* FROM owner_inputs i
                JOIN {journal.slot_table(role)} s ON s.task_ref=i.task_ref AND s.owner_epoch=i.owner_epoch
                JOIN owner_instances n ON n.task_ref=i.task_ref AND n.owner_epoch=i.owner_epoch AND n.slot_role=i.slot_role
                WHERE i.slot_role=? AND s.status='ready' AND i.invoked_at IS NULL
                AND i.state IN ('accepted','queued','unknown') AND n.ended_at IS NULL AND n.superseded_by_epoch IS NULL
                AND i.received_at>=n.started_at AND i.local_id='cocodb-owner-input-' || i.id ORDER BY i.id''', (role,))]
        for row in rows:
            with journal.connect(path) as conn:
                slot = _slot(conn, row['task_ref'], role)
            if slot:
                try:
                    _deliver_one(path, row, slot, client, recovery=True)
                except (hapi.HapiError, ValueError, KeyError, TypeError):
                    continue


def _advance_epoch(conn, task_ref, slot_role, epoch):
    conn.execute("""INSERT INTO owner_epochs VALUES (?,?,?)
        ON CONFLICT(task_ref,work_item_id) DO UPDATE SET owner_epoch=MAX(owner_epoch,excluded.owner_epoch)""",
                 (task_ref, slot_role, epoch))


def _invalidate_secondary(conn, task_ref):
    secondary = _slot(conn, task_ref, "secondary_owner")
    if not secondary:
        return None
    _owner_exited(conn, secondary, 'secondary_owner', 'secondary_invalidated')
    epoch = secondary["owner_epoch"] + 1
    _advance_epoch(conn, task_ref, "secondary_owner", epoch)
    conn.execute("UPDATE secondary_owner_slots SET owner_epoch=?,status='replacing',updated_at=? WHERE task_ref=?",
                 (epoch, time.time(), task_ref))
    conn.execute("""UPDATE owner_instances SET ended_at=?,superseded_by_epoch=?
        WHERE task_ref=? AND slot_role='secondary_owner' AND ended_at IS NULL""",
                 (time.time(), epoch, task_ref))
    journal._update_operation(conn, secondary['current_operation_id'], 'cancelled', last_error='stale secondary_owner')
    _event(conn, task_ref, epoch, "secondary_stale", payload={"slot_role": "secondary_owner"})
    return secondary["current_hapi_session_id"]


def _stop_session(session, runner=subprocess.run):
    executable = os.environ.get("COCODB_HAPI_RUNNER_CLI")
    if session and executable:
        try:
            runner([executable, "runner", "stop-session", session], capture_output=True,
                   text=True, timeout=15, check=False)
        except (OSError, subprocess.TimeoutExpired):
            pass  # The durable epoch fence is authoritative even if stop is unknown.


def _legacy_directory(previous, directory):
    if not isinstance(previous, str):
        return None
    old = Path(previous)
    if old.is_absolute() and old.parent.parts[-2:] == ('sa-state', 'work') and old.name == directory.name:
        return previous
    return None


def _directory_rebuild(conn, data, existing, queued_config):
    directory = Path(data['directory'])
    if directory.parent != Path(os.environ.get('COCODB_SA_OWNER_DIRECTORY', '/owner')):
        return None, None
    previous = conn.execute('SELECT start_json FROM owner_admission_intents WHERE ' + ADMISSION_KEY,
                            _admission_key(data)).fetchone()
    intent_directory = _legacy_directory(json.loads(previous[0]).get('directory'), directory) if previous else None
    mode_directory = _legacy_directory(json.loads(existing['start_json']).get('directory'), directory) if existing else None
    queue_directory = _legacy_directory(queued_config.get('directory'), directory)
    return intent_directory or mode_directory or queue_directory, intent_directory


def _refresh_quota_request(conn, queued, previous, data, rebuilt_from):
    if not previous:
        return
    pool = data['runtime']
    if (previous.get('owner_mode', data['owner_mode']), queued['pool'], previous.get('directory')) == (
            data['owner_mode'], pool, data['directory']):
        return
    config = _admission_config(data)
    expected = dict(config, directory=rebuilt_from) if rebuilt_from else config
    if _admission_digest(_admission_config(previous)) != _admission_digest(expected):
        raise ValueError('quota_queue_request_conflict')
    if queued['pool'] == pool:
        conn.execute('UPDATE owner_quota_queue SET start_json=?,draining_at=NULL WHERE task_ref=? AND pool=?',
                     (json.dumps(config, ensure_ascii=False), data['task_ref'], pool))
    else:
        # The admission intent retains queued_at. Recheck capacity in the new pool.
        conn.execute('DELETE FROM owner_quota_queue WHERE task_ref=? AND pool=?',
                     (data['task_ref'], queued['pool']))


def _current_admission_replay(conn, data, drain_claim):
    if drain_claim:
        row = conn.execute('SELECT start_json FROM owner_quota_queue WHERE task_ref=? AND pool=? AND draining_at=?',
                           (data['task_ref'], *drain_claim)).fetchone()
    else:
        row = conn.execute("SELECT start_json FROM owner_admission_intents WHERE state!='cancelled' AND " + ADMISSION_KEY,
                           _admission_key(data)).fetchone()
    return row is not None and json.loads(row[0]) == data


def start(path, data, client=None, resolver=resolve, *, drain_claim=None, replay_intent=False):
    from bridge.owner_routing import OWNER_MODES, select_owner_mode
    from bridge import quota
    data = dict(data)
    task_ref = task(data)
    _validate_start_fields(data)
    role = data.get("slot_role", "secondary_owner" if data.get("role") == "secondary_owner" else "owner")
    journal.slot_table(role)
    # start also initializes a new/legacy journal before quota routing reads it.
    with journal.connect(path, write=True):
        pass
    replay = drain_claim is not None or replay_intent
    stale = {'status': 'skipped', 'reason': 'stale_admission_claim', 'task_ref': task_ref}
    with journal.connect(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        if replay and not _current_admission_replay(conn, data, drain_claim):
            return stale
        mode = conn.execute('SELECT owner_mode FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
        if mode and data.get('owner_mode', mode[0]) == mode[0]:
            # Validate the existing lane before fallback reconciliation writes.
            # An original single_neon request may still route to sticky Claude.
            _service_start(conn, data)
        automatic_fallback = role == 'owner' and (quota.agy_long_exhausted(conn) or _fallback_mode(conn, task_ref))
    if automatic_fallback:
        blocked = task_lifecycle.gate(path, task_ref)
        if blocked:
            return blocked
    if role == 'owner':
        blocked = _ensure_quota_fallback(path, task_ref, client, resolver)
        if blocked and blocked.get('reason') in ('task_terminal', 'github_unverified'):
            return blocked
        _adopt_fallback_inputs(path, task_ref)
    with journal.transaction(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        if replay and not _current_admission_replay(conn, data, drain_claim):
            return stale
        existing = conn.execute("SELECT * FROM owner_modes WHERE task_ref=?", (task_ref,)).fetchone()
        mode = data.get("owner_mode", existing["owner_mode"] if existing else
                        "dual_opus_neon" if role == "secondary_owner" else
                        "single_neon" if data.get("runtime") == "agy" or data.get("tier") == "neon" else "single_opus")
        if any(key in data for key in ("labels", "comment_text", "complexity")) and "owner_mode" not in data and not existing:
            mode = select_owner_mode(data.get("labels", ()), data.get("comment_text", ""),
                                     data.get("complexity", "complex"),
                                     comment_author=data.get("comment_author"))
        if mode not in OWNER_MODES:
            raise ValueError("invalid owner_mode")
        fallback = _fallback_mode(conn, task_ref)
        if role == 'owner' and (fallback or mode == 'single_neon' and quota.agy_long_exhausted(conn)
                                and not journal.root_held(conn, task_ref)):
            mode = 'dual_opus_neon'
            data.update(runtime='claude', tier='opus')
            if existing and existing['owner_mode'] == 'single_neon':
                conn.execute("UPDATE owner_modes SET owner_mode=?,upgraded=1,upgrade_reason=? WHERE task_ref=?",
                             (mode, AGY_FALLBACK_REASON, task_ref))
                conn.execute("DELETE FROM owner_quota_queue WHERE task_ref=? AND pool=?", (task_ref, 'agy'))
                existing = conn.execute('SELECT * FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
            fallback = True
        changed_mode = existing and existing['owner_mode'] != mode
        if changed_mode:
            # A queue snapshot is a replay of its original admission, not a new routing decision.
            if replay:
                return stale
            if existing['upgraded'] != 0 or _mode_change_busy(conn, task_ref):
                raise ValueError('owner_mode_conflict')
            if journal.root_held(conn, task_ref):
                return {'status': 'held', 'reason': 'root_held', 'task_ref': task_ref}
        routing = _admission_route(mode, role)
        expected_runtime = routing['runtime']
        if role == "secondary_owner" and mode != "dual_opus_neon":
            raise ValueError("secondary_owner_requires_dual")
        if data.get("runtime", expected_runtime) != expected_runtime:
            raise ValueError("owner_runtime_mismatch")
        expected_tier = routing['tier']
        if data.get("tier", expected_tier) != expected_tier or data.get("role", role) != role:
            raise ValueError("owner role/tier required")
        current_slot = _slot(conn, task_ref, role)
        if current_slot and current_slot["status"] not in ("stopped", "replacing"):
            instance = conn.execute(
                "SELECT runtime FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?",
                (task_ref, current_slot["owner_epoch"], role)).fetchone()
            if instance and instance[0] != expected_runtime:
                raise ValueError("owner_runtime_mismatch")
        elif data.get('expected_old_epoch') is not None and data['expected_old_epoch'] != (
                current_slot['owner_epoch'] if current_slot else 0):
            raise ValueError('migration_epoch_conflict')
        data.update(routing)
        key = _admission_key(data)
        queued_request = _queued_request(conn, task_ref, role, key=key)
        queued_config = json.loads(queued_request['start_json']) if queued_request else {}
        rebuilt_from, intent_directory = _directory_rebuild(conn, data, existing, queued_config)
        if rebuilt_from:
            if journal.root_held(conn, task_ref):
                return {'status': 'held', 'reason': 'root_held', 'task_ref': task_ref}
            if _mode_change_busy(conn, task_ref):
                raise ValueError('owner_directory_conflict')
            from bridge.fs_helper import open_directory, validate_owner_name
            validate_owner_name(Path(data['directory']).name)
            os.close(open_directory(data['directory']))
        if changed_mode:
            updated = conn.execute("""UPDATE owner_modes SET owner_mode=?,upgraded=0,upgrade_reason='routing_label'
                WHERE task_ref=? AND owner_mode=?""", (mode, task_ref, existing['owner_mode'])).rowcount
            if updated != 1:
                raise ValueError('owner_mode_conflict')
            _converge_idle_route(conn, task_ref, mode, preferred_key=key)
            queued_request = _queued_request(conn, task_ref, role, key=key)
            queued_config = json.loads(queued_request['start_json']) if queued_request else {}
        data = _service_start(conn, data)
        # Persist only restart inputs, never any credential or arbitrary request keys.
        config = {key: data[key] for key in ("task_ref", "ticket_id", "assignment_id", "source_event_id",
            "machine_id", "directory", "contract_revision", "input_id", "text", "facts_ref") if key in data}
        if not existing:
            conn.execute("INSERT INTO owner_modes(task_ref,owner_mode,start_json) VALUES (?,?,?)",
                         (task_ref, mode, json.dumps(config, ensure_ascii=False)))
            if fallback:
                conn.execute('UPDATE owner_modes SET upgraded=1,upgrade_reason=? WHERE task_ref=?',
                             (AGY_FALLBACK_REASON, task_ref))
        elif (changed_mode and role == 'owner') or rebuilt_from:
            start_config = config if role == 'owner' else dict(json.loads(existing['start_json']), directory=data['directory'])
            conn.execute('UPDATE owner_modes SET start_json=? WHERE task_ref=?',
                         (json.dumps(start_config, ensure_ascii=False), task_ref))
        intent = _admission_intent(conn, data, previous_directory=intent_directory)
        if intent['state'] == 'cancelled':
            if changed_mode or rebuilt_from:
                raise ValueError('assignment_ended')
            successor, pending = _replacement_request(conn, data, current_slot)
            if not _replacement_alias(conn, intent, successor, pending):
                return {'status': 'failed', 'error_code': 'assignment_ended', 'task_ref': task_ref}
        if not fallback or rebuilt_from:
            _refresh_quota_request(conn, queued_request, queued_config, data,
                                   _legacy_directory(queued_config.get('directory'), Path(data['directory']))
                                   if rebuilt_from else None)
        if changed_mode:
            _mode_change_event(conn, task_ref, 'routing_label',
                               {'before': existing['owner_mode'], 'after': mode, 'labels': data.get('labels', [])})
        if rebuilt_from:
            _event(conn, task_ref, journal.current_epoch(conn, task_ref, role), 'owner_directory_normalized',
                   input_id=data['input_id'], assignment_id=data['assignment_id'],
                   payload={'before': rebuilt_from, 'after': data['directory']})
        if role == 'secondary_owner' and (fallback or quota.exhausted_until(conn, 'agy')):
            reason = 'sticky_claude_owner' if fallback else 'agy_exhausted'
            _set_admission_state(conn, intent, 'held', reason=reason)
            return _secondary_wait(reason)
        queued = conn.execute("SELECT reason,start_json FROM owner_quota_queue WHERE task_ref=? AND pool='claude'", (task_ref,)).fetchone()
        held = journal.root_held(conn, task_ref)
        secondary = _slot(conn, task_ref, 'secondary_owner')
        waiting_primary = fallback and secondary and not _slot(conn, task_ref)
        takeover = json.loads(queued['start_json']) if queued else _upgrade_request(existing) if waiting_primary else None
        if (waiting_primary and (queued or held) and data['input_id'] != takeover['input_id']):
            if not os.path.isabs(field(data, 'directory')):
                raise ValueError('directory must be absolute')
            field(data, 'machine_id')
            text, facts = field(data, 'text'), data.get('facts_ref', [])
            if not isinstance(facts, list) or any(not isinstance(ref, str) for ref in facts):
                raise ValueError('facts_ref must be string array')
            if facts:
                text += '\n\n已有成果引用：\n' + '\n'.join('- ' + ref for ref in facts)
            _assign(conn, dict(data, slot_role='secondary_owner'), secondary['owner_epoch'])
            row = _input(conn, task_ref, secondary['owner_epoch'], data['ticket_id'], data['assignment_id'],
                         dict(data, text=text, source='control', payload_sha256=hashlib.sha256(text.encode()).hexdigest()),
                         True, 'secondary_owner')
            _set_admission_state(conn, intent, 'held', reason='root_held' if held else queued['reason'])
            return dict(status='quota_queued' if queued else 'held',
                        reason=queued[0] if queued else 'root_held', owner_mode=mode, input=_receipt(row),
                        secondary_owner=_secondary_wait('sticky_claude_owner'))
        if fallback and not _slot(conn, task_ref) and held and (queued or waiting_primary):
            # A retry of the queued takeover must not consume Claude capacity
            # while parked, even if quota has recovered since it was queued.
            if any(data.get(key) != value for key, value in takeover.items()):
                raise ValueError('quota_queue_request_conflict')
            _set_admission_state(conn, intent, 'held', reason='root_held')
            return dict(status='quota_queued' if queued else 'held',
                        reason=queued['reason'] if queued else 'root_held', owner_mode=mode)
    result = (_start(path, data, client, resolver, drain_claim=drain_claim) if drain_claim
              else _start(path, data, client, resolver))
    if result.get('reason') == 'task_terminal':
        return result
    if role == 'owner' and mode == 'single_neon':
        with journal.connect(path) as conn:
            discovered_limit = quota.agy_long_exhausted(conn) and not journal.root_held(conn, task_ref)
        if discovered_limit:
            # Admission's usage sync can discover the provider limit after routing.
            return start(path, data, client, resolver)
    _adopt_fallback_inputs(path, task_ref)
    if mode != "single_opus" or role != "owner":
        result.update(owner_mode=mode, slot_role=role)
    if mode == "dual_opus_neon" and role == "owner" and result["status"] in ("created", "attached", "held"):
        secondary = dict(config, slot_role="secondary_owner", role="secondary_owner", tier="neon", runtime="agy",
                         owner_mode=mode, assignment_id=config["assignment_id"] + ":secondary",
                         input_id=config["input_id"] + ":secondary", source_event_id=config["source_event_id"] + ":secondary")
        result["secondary_owner"] = start(path, secondary, client, resolver)
    if mode == "single_neon" and result["status"] == "failed" and result.get("error_code") in ("spawn_failed", "owner_process_exited"):
        result["upgrade"] = maybe_upgrade(path, task_ref, "failed: " + result["error_code"], client, resolver)
    return result


def resume(path, task_ref, client=None):
    _ensure_quota_fallback(path, task_ref, client)
    result = _resume_slot(path, task_ref, client)
    with journal.connect(path) as conn:
        secondary = _slot(conn, task_ref, "secondary_owner")
        suppressed = secondary and _quota_exhausted(conn, secondary, 'secondary_owner')
        sticky = _fallback_mode(conn, task_ref)
    if secondary:
        result["secondary_owner"] = (_secondary_wait('sticky_claude_owner' if sticky else 'agy_exhausted')
                                     if suppressed else _resume_slot(path, task_ref, client, "secondary_owner"))
    return result


def _start_upgrade(path, task_ref, takeover, client, resolver):
    from bridge import quota
    with journal.transaction(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        held = journal.root_held(conn, task_ref)
        if held:
            # Admission can retain a blocked request without executing it. If
            # capacity is free, leave the gap pending until formal continue.
            result = quota.admit(conn, takeover) or dict(status='held', reason='root_held')
            _record_operator_result(conn, task_ref, result)
    if not held:
        result = _start(path, takeover, client, resolver)
    if result.get('reason') == 'task_terminal':
        return result
    _adopt_fallback_inputs(path, task_ref)
    with journal.transaction(path) as conn:
        conn.execute('UPDATE owner_modes SET upgrade_state=? WHERE task_ref=?',
                     ('failed' if result['status'] == 'failed' else
                      'quota_queued' if result['status'] == 'quota_queued' else 'provisioning', task_ref))
    return result


def _replay_operator_upgrade(path, task_ref, operator_request, client, resolver):
    with journal.transaction(path) as conn:
        previous = conn.execute('SELECT payload_json FROM owner_events WHERE event_id=?',
                                (operator_request['event_id'],)).fetchone()
        if not previous:
            return None
        previous = json.loads(previous[0])
        if previous['request'] != operator_request['request']:
            raise ValueError('operator_request_conflict')
        mode = conn.execute('SELECT * FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
        # An occupied slot (including unknown/spawn_unknown) or a durable queue
        # is already admitted. Only the actual demotion/provisioning gap retries.
        pending = (mode and mode['owner_mode'] == 'dual_opus_neon' and mode['upgraded']
                   and mode['upgrade_reason'] == OPERATOR_UPGRADE_REASON
                   and mode['upgrade_state'] == 'provisioning'
                   and _slot(conn, task_ref, 'secondary_owner') and not _slot(conn, task_ref)
                   and not conn.execute("SELECT 1 FROM owner_quota_queue WHERE task_ref=? AND pool='claude'",
                                        (task_ref,)).fetchone())
        takeover = _upgrade_request(mode) if pending else None
    result = (_start_upgrade(path, task_ref, takeover, client, resolver) if pending else
              previous.get('result', {'status': 'provisioning'}))
    return dict(result, request_id=operator_request['request']['request_id'],
                event_id=operator_request['event_id'], duplicate=True)


def maybe_upgrade(path, task_ref, reason, client=None, resolver=resolve, explicit=False, operator_request=None):
    """Demote Neon atomically before provisioning Opus; old signing rights end now."""
    if not operator_request:
        with journal.connect(path) as conn:
            if journal.root_held(conn, task_ref):
                return None
            mode = conn.execute('SELECT owner_mode FROM owner_modes WHERE task_ref=?', (task_ref,)).fetchone()
            if not mode or mode[0] != 'single_neon':
                return None
    blocked = task_lifecycle.gate(path, task_ref)
    if blocked:
        return blocked
    if operator_request:
        replay = _replay_operator_upgrade(path, task_ref, operator_request, client, resolver)
        if replay is not None:
            return replay
    with journal.transaction(path) as conn:
        if task_lifecycle.terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        if not operator_request and journal.root_held(conn, task_ref):
            return None
        if operator_request:
            previous = conn.execute('SELECT payload_json FROM owner_events WHERE event_id=?',
                                    (operator_request['event_id'],)).fetchone()
            if previous:
                previous = json.loads(previous[0])
                if previous['request'] != operator_request['request']:
                    raise ValueError('operator_request_conflict')
                return dict(previous.get('result', {'status': 'provisioning'}),
                            request_id=operator_request['request']['request_id'],
                            event_id=operator_request['event_id'], duplicate=True)
        mode = conn.execute("SELECT * FROM owner_modes WHERE task_ref=?", (task_ref,)).fetchone()
        if not mode or mode["owner_mode"] != "single_neon":
            if operator_request:
                raise ValueError('owner_mode_conflict')
            return None
        primary = _slot(conn, task_ref)
        if not primary:
            if operator_request:
                raise ValueError('owner_not_ready')
            return None
        if operator_request and primary['status'] in ('stopped', 'replacing'):
            raise ValueError('owner_not_ready')
        if reason == AGY_FALLBACK_REASON and primary['status'] in ('stopped', 'replacing'):
            return None
        turns = conn.execute("SELECT COUNT(*) FROM owner_inputs WHERE task_ref=? AND slot_role='owner' AND owner_epoch=? AND invoked_at IS NOT NULL",
                             (task_ref, primary["owner_epoch"])).fetchone()[0]
        if turns > 2 and not explicit:
            return None
        receipt = ("Owner 自动升级 single_neon → dual_opus_neon；原因：" + reason +
                   "。Opus 主 Owner 接管决策与对外签名；Neon 转为 secondary_owner 推进，等待 Opus 握手就绪。")
        if reason == AGY_FALLBACK_REASON:
            receipt = ('AGY 长期耗尽，Claude Opus primary Owner 接管至关单；保留 Worker 与 worktree，不重做已完成 Worker。'
                       'Neon secondary 在耗尽期间静默；需要独立异族审阅时由 looper 经 MCP 委派，不得等待 Neon。')
        if operator_request:
            request = operator_request['request']
            config = json.loads(mode['start_json'])
            handoff = request.get('handoff', {})
            directory = handoff.get('worktree', field(config, 'directory'))
            # Operator references describe existing artifacts; never run git or a Worker.
            config['directory'] = directory
            mode = dict(mode, start_json=json.dumps(config, ensure_ascii=False))
            _validate_start_fields(config)
            workers = [dict(row) for row in conn.execute(
                "SELECT operation_id,state,result_summary_sha,evidence_refs,lease_id FROM operations "
                "WHERE task_ref=? AND kind='worker'", (task_ref,))]
            outbox = [dict(row) for row in conn.execute(
                'SELECT operation_id,local_id,state,payload_json FROM worker_outbox WHERE task_ref=?', (task_ref,))]
            receipt = ('Operator 升级：' + request['reason'] +
                       '\n继续原 worktree 和已有产物；不要重做或重新派发已完成 Worker。'
                       '\nNeon secondary 保持静默；独立异族审阅由 looper 经 MCP 委派。'
                       '\n交接引用：' + json.dumps(dict(handoff, worktree=directory), ensure_ascii=False) +
                       '\n已有 Worker：' + json.dumps(workers, ensure_ascii=False) +
                       '\n已有结果 outbox 快照（不依赖旧投递路由）：' + json.dumps(outbox, ensure_ascii=False))
        # Validate the complete successor before changing start_json, audit,
        # signing fences or either slot. Missing legacy fields fail cleanly.
        takeover = _upgrade_request(dict(mode, receipt_text=receipt))
        if operator_request:
            conn.execute('UPDATE owner_modes SET start_json=? WHERE task_ref=?',
                         (mode['start_json'], task_ref))
            epoch = primary['owner_epoch']
            payload = dict(operator_request, before_epoch=epoch, after_epoch=epoch+1,
                           before_mode='single_neon', after_mode='dual_opus_neon', outcome='provisioning')
            conn.execute('''INSERT INTO owner_events
                (event_id,task_ref,owner_epoch,kind,payload_json,created_at,seq)
                VALUES (?,?,?,'operator_upgrade',?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))''',
                (operator_request['event_id'], task_ref, epoch+1, json.dumps(payload, ensure_ascii=False), time.time()))
        conn.execute("UPDATE owner_modes SET owner_mode='dual_opus_neon',upgraded=1,upgrade_reason=?,receipt_text=?,upgrade_state='provisioning' WHERE task_ref=?",
                     (reason, receipt, task_ref))
        conn.execute("INSERT INTO secondary_owner_slots SELECT * FROM owner_slots WHERE task_ref=?", (task_ref,))
        conn.execute("UPDATE owner_instances SET slot_role='secondary_owner',role='secondary_owner' WHERE task_ref=? AND owner_epoch=? AND slot_role='owner'",
                     (task_ref, primary["owner_epoch"]))
        conn.execute(f"""UPDATE owner_inputs SET slot_role='secondary_owner' WHERE task_ref=? AND owner_epoch=?
            AND slot_role='owner' AND NOT {BRIEF_INPUT_SQL}""", (task_ref, primary["owner_epoch"]))
        conn.execute("UPDATE owner_assignments SET slot_role='secondary_owner' WHERE task_ref=? AND owner_epoch=? AND slot_role='owner'", (task_ref, primary["owner_epoch"]))
        conn.execute("UPDATE operations SET slot_id=slot_id || ':secondary',work_item_id='secondary_owner' WHERE operation_id=?", (primary["current_operation_id"],))
        conn.execute("UPDATE bindings SET work_item_id='secondary_owner' WHERE session_id=?", (primary["current_native_session_id"],))
        conn.execute("""UPDATE operations SET caller_slot_role='secondary_owner' WHERE caller_hapi_session_id=?
            AND work_item_id NOT LIKE 'review:%' AND NOT EXISTS (SELECT 1 FROM reviews WHERE operation_id=operations.operation_id)
            AND NOT EXISTS (SELECT 1 FROM owner_events WHERE event_id='review-dispatch:' || operations.operation_id)""", (primary['current_hapi_session_id'],))
        conn.execute("UPDATE worker_outbox SET slot_role='secondary_owner' WHERE target_hapi_session_id=?", (primary["current_hapi_session_id"],))
        _advance_epoch(conn, task_ref, "secondary_owner", primary["owner_epoch"])
        _advance_epoch(conn, task_ref, "owner", primary["owner_epoch"])
        if operator_request:
            # Fence immediately, including when Claude has no capacity. The
            # successor may use a later epoch; epochs need not be contiguous.
            _advance_epoch(conn, task_ref, 'owner', primary['owner_epoch'] + 1)
        conn.execute("DELETE FROM owner_slots WHERE task_ref=?", (task_ref,))
        if reason in (AGY_FALLBACK_REASON, OPERATOR_UPGRADE_REASON):
            conn.execute("DELETE FROM owner_quota_queue WHERE task_ref=? AND pool='agy'", (task_ref,))
        _event(conn, task_ref, primary["owner_epoch"], "owner_upgraded", payload={"reason": reason, "receipt_text": receipt, "owner_mode": "dual_opus_neon"})
    # Use _start: Neon is already in the secondary slot; don't spawn a second one.
    result = _start_upgrade(path, task_ref, takeover, client, resolver)
    if operator_request:
        return result
    return {"owner_mode": "dual_opus_neon", "upgraded": True, "reason": reason, "receipt_text": receipt, "primary": result}


def terminal(path, data, runner=None):
    """Record a confirmed GitHub closure through the private operator interface."""
    from bridge.core_admin import require_operator
    identity = require_operator(path)
    if set(data) != {'task_ref'}:
        raise ValueError('invalid_terminal_request')
    task_ref = task(data)
    state = task_lifecycle.verify(path, task_ref, runner)
    if state != 'closed':
        return {'status': 'held', 'reason': 'github_unverified' if state == 'unknown' else 'github_open',
                'task_ref': task_ref}
    with journal.transaction(path) as conn:
        if not conn.execute("SELECT 1 FROM owner_events WHERE task_ref=? AND kind='operator_terminal'",
                            (task_ref,)).fetchone():
            _event(conn, task_ref, journal.current_epoch(conn, task_ref, 'owner'), 'operator_terminal',
                   payload={'operator': identity, 'github_state': state})
    from bridge.bridge_daemon import cleanup_terminal_worktrees
    return {'status': 'terminal', 'task_ref': task_ref, 'terminal_state': 'closed',
            'worktree_cleanup': cleanup_terminal_worktrees(path, task_ref, runner)}


def cleanup_terminal(path, data, runner=None, client=None, stop_runner=None):
    """Fence terminal Owners, then recycle only their proven merged managed leases."""
    from bridge.core_admin import require_operator
    identity = require_operator(path)
    if set(data) == {'scan'} and data['scan'] is True:
        with journal.connect(path) as conn:
            refs = [row[0] for row in conn.execute('''SELECT task_ref FROM owner_slots
                UNION SELECT task_ref FROM secondary_owner_slots
                UNION SELECT task_ref FROM owner_quota_queue
                UNION SELECT task_ref FROM worktree_leases ORDER BY task_ref LIMIT 101''')]
    elif set(data) == {'task_refs'} and isinstance(data['task_refs'], list):
        refs = sorted(set(task({'task_ref': ref}) for ref in data['task_refs']))
    else:
        raise ValueError('invalid_cleanup_request')
    if len(refs) > 100:
        raise ValueError('cleanup_batch_limit_100_use_explicit_task_refs')
    results = []
    for task_ref in refs:
        blocked = task_lifecycle.gate(path, task_ref, runner=runner, fresh=True)
        if not blocked or blocked['reason'] != 'task_terminal':
            results.append(blocked or {'status': 'skipped', 'reason': 'github_open', 'task_ref': task_ref})
            continue
        with journal.transaction(path) as conn:
            if not task_lifecycle.terminal(conn, task_ref):
                results.append({'status': 'held', 'reason': 'task_unverified', 'task_ref': task_ref})
                continue
            queued = conn.execute('DELETE FROM owner_quota_queue WHERE task_ref=?', (task_ref,)).rowcount
            fences = []
            for role in ('owner', 'secondary_owner'):
                slot = _slot(conn, task_ref, role)
                previous = conn.execute('''SELECT 1 FROM owner_events
                    WHERE task_ref=? AND kind='terminal_cleanup' ''', (task_ref,)).fetchone()
                if not slot or slot['status'] == 'stopped' and previous:
                    continue
                epoch = max(journal.current_epoch(conn, task_ref, role), slot['owner_epoch']) + 1
                _advance_epoch(conn, task_ref, role, epoch)
                conn.execute(f'''UPDATE {journal.slot_table(role)} SET status='stopped',owner_epoch=?,updated_at=?
                    WHERE task_ref=?''', (epoch, time.time(), task_ref))
                conn.execute('''UPDATE owner_instances SET ended_at=COALESCE(ended_at,?),
                    superseded_by_epoch=COALESCE(superseded_by_epoch,?)
                    WHERE task_ref=? AND slot_role=? AND owner_epoch<?''',
                    (time.time(), epoch, task_ref, role, epoch))
                conn.execute('''UPDATE operations SET state='cancelled',finished_at=COALESCE(finished_at,?),
                    updated_at=?,last_error='terminal task cleanup'
                    WHERE operation_id=? AND kind IN ('owner','secondary_owner')
                    AND state IN ('intent','spawning','spawn_unknown','delivering','delivery_unknown','running')''',
                    (time.time(), time.time(), slot['current_operation_id']))
                fences.append({'slot_role': role, 'before_epoch': slot['owner_epoch'], 'after_epoch': epoch})
            if queued or fences:
                _event(conn, task_ref, journal.current_epoch(conn, task_ref, 'owner'), 'terminal_cleanup',
                       payload={'operator': identity, 'fences': fences, 'quota_rows_removed': queued})
            result = {'status': 'stopped' if queued or fences else 'already_stopped',
                      'task_ref': task_ref, 'fences': fences, 'quota_rows_removed': queued}
        # Commit stop/fences before any filesystem call; cleanup failures never undo them.
        from bridge.bridge_daemon import cleanup_terminal_worktrees
        result['worktree_cleanup'] = cleanup_terminal_worktrees(path, task_ref, runner)
        from bridge import closeout
        try:
            try:
                archive_client = hapi.Client() if client is None else client
            except ValueError:
                archive_client = None
            result['session_archive'] = closeout.archive_terminal_sessions(path, task_ref, client=archive_client,
                    stop_runner=stop_runner, label_runner=runner, write_audit=bool(archive_client))
        except Exception as exc:
            result['session_archive'] = closeout._warning(path, task_ref, 'session_archive_warning', type(exc).__name__)
        try:
            result['closeout_resign'] = closeout.resign_closeout_reclaim(path, task_ref, result['worktree_cleanup'], result['session_archive'], runner=runner)
        except Exception as exc:
            result['closeout_resign'] = closeout._warning(path, task_ref, 'closeout_resign_warning', str(exc))
        results.append(result)
    return {'status': 'ok', 'tasks': results}


def upgrade(path, data, client=None, resolver=resolve):
    """Local admin entry only; intentionally absent from both daemon planes."""
    from bridge.core_admin import require_operator
    identity = require_operator(path)
    task_ref = task(data)
    request_id, reason = field(data, 'request_id'), field(data, 'reason')
    if len(request_id) > 128 or data.get('to', 'dual_opus_neon') != 'dual_opus_neon':
        raise ValueError('invalid_upgrade_request')
    if set(data) - {'task_ref', 'request_id', 'reason', 'to', 'handoff'}:
        raise ValueError('invalid_upgrade_request')
    handoff = data.get('handoff', {})
    if not isinstance(handoff, dict) or set(handoff) - {'worktree', 'head', 'dirty_refs'}:
        raise ValueError('invalid_handoff')
    if 'worktree' in handoff and not os.path.isabs(field(handoff, 'worktree')):
        raise ValueError('invalid_handoff')
    if 'head' in handoff:
        field(handoff, 'head')
    if 'dirty_refs' in handoff and (not isinstance(handoff['dirty_refs'], list) or
            any(not isinstance(ref, str) or not ref.strip() for ref in handoff['dirty_refs'])):
        raise ValueError('invalid_handoff')
    request = dict(task_ref=task_ref, request_id=request_id, reason=reason,
                   to='dual_opus_neon', handoff=handoff)
    event_id = 'operator-upgrade:' + hashlib.sha256((task_ref + '\0' + request_id).encode()).hexdigest()
    return maybe_upgrade(path, task_ref, OPERATOR_UPGRADE_REASON, client, resolver, explicit=True,
                         operator_request={'event_id': event_id, 'request': request, 'operator': identity})


def escalate(path, data, client=None, actor=None, resolver=resolve):
    task_ref = task(data)
    actor = actor or require_owner(path, task_ref, "escalate")
    summary = field(data, "summary")
    result = maybe_upgrade(path, task_ref, "escalate: " + summary, client, resolver, explicit=True)
    if result:
        return result
    event_id = field(data, "request_id")
    with journal.transaction(path) as conn:
        journal.require_caller(conn, actor, task_ref, "escalate")
        primary = _slot(conn, task_ref)
        if not primary:
            raise ValueError("owner_not_ready")
        text = "secondary_owner 审阅请求：\n" + summary
        row = _input(conn, task_ref, primary["owner_epoch"], None, None,
            {"input_id": "escalate:" + event_id, "source": "control", "source_event_id": "escalate:" + event_id,
             "text": text, "payload_sha256": hashlib.sha256(text.encode()).hexdigest()}, journal.root_held(conn, task_ref))
        primary = dict(primary)
    return {"status": "escalated", "input": _deliver_one(path, row, primary, client or hapi.Client())}


def report(path, data, client=None, actor=None):
    return record_report(path, task(data), data, actor=actor, client=client)


def bind_bootstrap(path, actor, native, prompt):
    """Recover an omitted lifecycle bind only from the current official bootstrap."""
    task_ref, role, session = actor['task_ref'], actor['slot_role'], actor['hapi_session_id']
    with journal.connect(path) as conn:
        slot = _slot(conn, task_ref, role)
        instance = conn.execute('SELECT * FROM owner_instances WHERE hapi_session_id=?', (session,)).fetchone()
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?',
                          (slot['current_operation_id'],)).fetchone() if slot else None
        if (not slot or not instance or not op or slot['current_native_session_id'] or
                instance['ended_at'] is not None or instance['superseded_by_epoch'] is not None or
                (instance['task_ref'], instance['owner_epoch'], instance['slot_role']) != (task_ref, actor['owner_epoch'], role) or
                instance['native_session_id'] not in (None, native) or
                not instance['process_marker'] or instance['operation_id'] != op['operation_id'] or
                (slot['current_hapi_session_id'], slot['owner_epoch']) != (session, actor['owner_epoch']) or
                (op['task_ref'], op['work_item_id'], op['hapi_session_id'], op['owner_epoch'], op['kind']) !=
                (task_ref, role, session, actor['owner_epoch'], 'owner') or
                op['state'] not in ('delivering', 'running', 'delivery_unknown')):
            raise ValueError('owner_bootstrap_unverified')
    operation_id = op['operation_id']
    runtime = instance['runtime']
    if (runtime not in hapi.NATIVE_ID_FIELDS or
            (prompt is None and runtime != 'agy') or
            (prompt is not None and prompt != _bootstrap_text(operation_id))):
        raise ValueError('owner_native_unbound')
    client = hapi.Client()
    info = client.get(hapi.session_path(session)).get('session', {})
    meta = info.get('metadata', {})
    if (info.get('id', session) != session or info.get('active') is not True or
            meta.get(hapi.NATIVE_ID_FIELDS[runtime]) != native or meta.get('startedBy') != 'runner' or
            meta.get('machineId') != op['machine_id'] or
            f"{meta.get('hostPid')}:{meta.get('hostStartMarker')}" != instance['process_marker']):
        raise ValueError('native_session_mismatch')
    if controlled_agy_prompt(path, task_ref, session, actor, client=client) != 'cocodb-owner-bootstrap:' + operation_id:
        raise ValueError('owner_bootstrap_unverified')
    try:
        return bind_native(path, {'task_ref': task_ref, 'hapi_session_id': session,
                                 'native_session_id': native, 'owner_epoch': actor['owner_epoch']})
    except Exception:
        # ACP PreInvocation has no prompt. Only the already verified official
        # HAPI input above establishes that this was the bootstrap, not a direct input.
        if prompt is None:
            note_bootstrap_refusal(path, actor)
        raise


def controlled_agy_prompt(path, task_ref, session_id, actor, *, client=None):
    """PreInvocation has no prompt field: authorize the newest HAPI user input.

    Read it in core, never from a hook-supplied transcript filename. A direct or
    unidentifiable input is refused even if an older controlled input exists.
    Paginate backwards via HAPI's `page` cursor (`nextBeforeAt` + `nextBeforeSeq`)
    so turns with >50 agent messages still locate the newest controlling user
    input instead of failing with agy_input_evidence_unavailable. `turn_ended`
    is accepted for the newest controlling input because autonomous agy timers
    and background-task wakeups fire PreInvocation after the first turn ends;
    any newer uncontrolled user message still has a higher seq and is refused.
    """
    client = client or hapi.Client()
    base = hapi.session_path(session_id) + "/messages"
    endpoint = base
    seen = set()
    for _ in range(20):
        response = client.get(endpoint)
        if not isinstance(response, dict):
            break
        messages = response.get("messages", [])
        if not isinstance(messages, list) or not messages:
            break
        if (any(not isinstance(item, dict) or type(item.get('seq')) is not int or
                item.get('sessionId', session_id) != session_id for item in messages) or
                len({item['seq'] for item in messages}) != len(messages)):
            raise ValueError('agy_input_evidence_unavailable')
        ordered = sorted(messages, key=lambda value: value.get("seq", 0), reverse=True)
        for message in ordered:
            content = message.get("content", {})
            if isinstance(content, str):
                content = json.loads(content)
            if message.get('role') == 'user' and not isinstance(content, dict):
                raise ValueError('agy_input_evidence_unavailable')
            if not isinstance(content, dict) or message.get("role", content.get("role")) != "user":
                continue
            local = message.get("localId")
            with journal.connect(path) as conn:
                slot = _slot(conn, task_ref, actor["slot_role"])
                op = conn.execute(
                    "SELECT operation_id FROM operations WHERE operation_id=? AND task_ref=? AND owner_epoch=? "
                    "AND local_id=? AND kind='owner' AND work_item_id=? AND hapi_session_id=? "
                    "AND state IN ('delivering','running','delivery_unknown')",
                    (slot["current_operation_id"], task_ref, actor["owner_epoch"], local, actor["slot_role"], session_id),
                ).fetchone() if slot and slot["owner_epoch"] == actor["owner_epoch"] and slot["current_hapi_session_id"] == session_id else None
                if op:
                    body = content.get('content', content)
                    if (message.get('sessionId', session_id) != session_id or
                            local != 'cocodb-owner-bootstrap-' + op['operation_id'] or
                            not isinstance(body, dict) or body.get('type', 'text') != 'text' or
                            body.get('text') != _bootstrap_text(op['operation_id'])):
                        raise ValueError('agy_uncontrolled_input')
                    return "cocodb-owner-bootstrap:" + op["operation_id"]
                row = conn.execute("SELECT * FROM owner_inputs WHERE task_ref=? AND local_id=? AND owner_epoch=? AND slot_role=?",
                    (task_ref, local, actor["owner_epoch"], actor["slot_role"])).fetchone()
                outbox = conn.execute("SELECT * FROM worker_outbox WHERE task_ref=? AND local_id=? AND owner_epoch=? AND slot_role=? AND target_hapi_session_id=?",
                    (task_ref, local, actor["owner_epoch"], actor["slot_role"], session_id)).fetchone()
            if row and row["state"] in ("accepted", "queued", "invoked", "unknown", "held", "turn_ended"):
                if _brief_input(row):
                    body = content.get('content', content)
                    if (not isinstance(body, dict) or body.get('type', 'text') != 'text' or
                            body.get('text') != 'cocodb-owner-input:' + local + '\n' + row['text']):
                        raise ValueError('agy_uncontrolled_input')
                return "cocodb-owner-input:" + local + "\n" + row["text"]
            if outbox and outbox["state"] in ("pending", "queued", "unknown", "invoked"):
                return outbox["payload_json"]
            raise ValueError("agy_uncontrolled_input")
        page = response.get("page")
        if not isinstance(page, dict) or not page.get("hasMore"):
            break
        cursor = (page.get("nextBeforeAt"), page.get("nextBeforeSeq"))
        if None in cursor or cursor in seen:
            break
        seen.add(cursor)
        endpoint = f"{base}?limit=100&beforeAt={cursor[0]}&beforeSeq={cursor[1]}"
    raise ValueError("agy_input_evidence_unavailable")


def collect_agy_usage(path, task_ref, client, slot_role="owner"):
    with journal.connect(path) as conn:
        slot = _slot(conn, task_ref, slot_role)
        if not slot or not slot["current_hapi_session_id"]:
            return
        session = slot["current_hapi_session_id"]
        instance = conn.execute("SELECT runtime FROM owner_instances WHERE hapi_session_id=?", (session,)).fetchone()
    if not instance or instance[0] != "agy":
        return
    try:
        messages = client.get(hapi.session_path(session) + "/messages").get("messages", [])
    except hapi.HapiError:
        return
    journal.record_agy_messages(path, session, task_ref, messages)


def accept_worker_prompt(path, actor, prompt):
    """Recognize only the exact result journaled for this session and role."""
    try:
        content = json.loads(prompt)
    except ValueError:
        return False
    if not isinstance(content, dict) or not content.get("operation_id"):
        return False
    with journal.transaction(path) as conn:
        row = conn.execute("SELECT * FROM worker_outbox WHERE operation_id=? AND task_ref=? AND slot_role=? AND owner_epoch=? AND target_hapi_session_id=?",
            (content["operation_id"], actor["task_ref"], actor["slot_role"], actor["owner_epoch"], actor["hapi_session_id"])).fetchone()
        if not row or row["payload_json"] != prompt or row["state"] not in ("pending", "queued", "unknown", "invoked"):
            return False
        journal.require_caller(conn, actor, actor["task_ref"], "inspect")
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (content['operation_id'],)).fetchone()
        if (not op or task_lifecycle.terminal(conn, actor['task_ref']) or journal.operation_held(conn, op)
                or not journal._has_worker_result(op, row) or not journal._worker_target_current(conn, op, row)
                or not journal._worker_result_payload(op, row)):
            return False
        conn.execute("UPDATE worker_outbox SET state='invoked',delivered_at=COALESCE(delivered_at,?) WHERE operation_id=?",
                     (time.time(), content["operation_id"]))
    return True


def quota_status(path, client=None, pool="both"):
    from bridge import quota
    if pool not in ('claude', 'agy', 'both'):
        raise ValueError('invalid_quota_pool')
    def snapshot(name):
        if name == 'agy':
            return quota.sync_agy_usage(path, client) if client else quota.evaluate_agy_quota(path, update_modes=False)
        return quota.sync_claude_usage(path, client) if client else quota.evaluate_quota(path, update_modes=False)
    if pool != 'both':
        return snapshot(pool)
    result = snapshot('claude')
    result['agy'] = snapshot('agy')
    return result


def drain_quota_queue(path, client=None, resolver=resolve, pool="both"):
    from bridge import quota
    client = client or hapi.Client()
    pools = ('claude', 'agy') if pool == 'both' else (pool,)
    if any(name not in ('claude', 'agy') for name in pools):
        raise ValueError('invalid_quota_pool')
    held_tasks = {}

    def eligible(task_ref):
        with journal.connect(path) as conn:
            if journal.root_held(conn, task_ref):
                held_tasks[task_ref] = {'status': 'held', 'reason': 'root_held', 'task_ref': task_ref}
                return False
        blocked = task_lifecycle.gate(path, task_ref)
        if blocked:
            held_tasks[task_ref] = blocked
        return not blocked

    def pending_requests(name):
        with journal.connect(path) as conn:
            now = time.time()
            return conn.execute("""SELECT pool,start_json,queued_at,task_ref,0 AS priority FROM owner_quota_queue
                WHERE (?='both' OR pool=?) AND (draining_at IS NULL OR draining_at<=?)
                UNION ALL SELECT i.pool,i.start_json,i.queued_at,i.task_ref,1 FROM owner_admission_intents i
                WHERE (?='both' OR i.pool=?) AND (i.lease_until IS NULL OR i.lease_until<=?)
                AND (i.reason IS NULL OR i.reason NOT IN (
                    'sticky_claude_owner','explicit_replace_required','secondary_owner_requires_dual'))
                AND (i.state IN ('pending','quota_queued','held') OR (i.state='reserved' AND EXISTS (
                    SELECT 1 FROM operations o WHERE o.operation_id=i.operation_id AND o.state='intent')))
                AND NOT EXISTS (SELECT 1 FROM owner_quota_queue q WHERE q.task_ref=i.task_ref AND q.pool=i.pool)
                ORDER BY queued_at,priority,task_ref""",
                (name, name, now-ADMISSION_LEASE_SECONDS, name, name, now)).fetchall()

    # Confirm recovery before deciding whether attached Owners need takeover.
    exhausted_pools = set()
    for name in pools:
        snapshot = quota_status(path, client, name)
        with journal.connect(path) as conn:
            hard_exhausted = quota.exhausted_until(conn, name, window='all') is not None
            should_probe = ((snapshot['exhausted'] or hard_exhausted)
                            and os.environ.get('COCODB_QUOTA_PROBE_ENABLED') == '1'
                            and quota.probe_due(conn, name))
            # Automatic quota fallback moves the request to Claude but still
            # needs agy recovery checks. Operator upgrades alone are not demand.
            agy_quota_fallback = should_probe and name == 'agy' and any(
                not task_lifecycle.terminal(conn, row[0]) and not journal.root_held(conn, row[0])
                for row in conn.execute('SELECT task_ref FROM owner_modes WHERE upgraded=1 AND upgrade_reason=?',
                                        (AGY_FALLBACK_REASON,)))
        if should_probe and (any(eligible(ref) for ref in dict.fromkeys(row['task_ref'] for row in pending_requests(name)))
                             or agy_quota_fallback):
            if quota.probe_exhausted_pool(path, name, client)['status'] == 'recovered':
                snapshot = quota._evaluate_pool(path, name, time.time())
                with journal.connect(path) as conn:
                    hard_exhausted = quota.exhausted_until(conn, name, window='all') is not None
        if hard_exhausted or snapshot['exhausted'] or snapshot.get('seven_day', {}).get('blocked'):
            exhausted_pools.add(name)
    # Stalled attached Owners need takeover even when no quota request exists.
    with journal.connect(path) as conn:
        takeover_tasks = [row[0] for row in conn.execute("""SELECT task_ref FROM owner_modes
            WHERE (owner_mode='single_neon' AND ?) OR (upgrade_reason IN (?,?) AND upgrade_state='provisioning'
            AND NOT EXISTS (SELECT 1 FROM owner_slots s WHERE s.task_ref=owner_modes.task_ref))""",
            (quota.agy_long_exhausted(conn), AGY_FALLBACK_REASON, OPERATOR_UPGRADE_REASON))]
    for task_ref in takeover_tasks:
        if eligible(task_ref):
            _ensure_quota_fallback(path, task_ref, client, resolver)
    with journal.connect(path) as conn:
        provisioning = [row[0] for row in conn.execute(
            "SELECT task_ref FROM owner_slots WHERE status='provisioning'")
            if not _quota_exhausted(conn, _slot(conn, row[0]))]
    for task_ref in provisioning:
        if eligible(task_ref):
            _reconcile_launch_exit(path, task_ref, client)
    requests = {}
    for row in pending_requests(pool):
        request = json.loads(row['start_json'])
        requests.setdefault(_admission_key(request), (row['pool'], request, row['priority'] == 0))
    results = []
    blocked_pools = set(exhausted_pools)
    for request_pool, request, queue_head in requests.values():
        with journal.connect(path) as conn:
            fallback_request = (request_pool == 'agy' and request.get('slot_role', 'owner') == 'owner'
                                and quota.agy_long_exhausted(conn))
        if request_pool in blocked_pools and not fallback_request:
            continue
        task_ref = request["task_ref"]
        if not eligible(task_ref):
            continue
        if queue_head:
            now = time.time()
            with journal.transaction(path) as conn:
                if task_lifecycle.terminal(conn, task_ref) or journal.root_held(conn, task_ref):
                    continue
                queued = conn.execute('SELECT * FROM owner_quota_queue WHERE task_ref=? AND pool=?',
                                      (task_ref, request_pool)).fetchone()
                if not queued or json.loads(queued['start_json']) != request:
                    continue
                claimed = conn.execute("""UPDATE owner_quota_queue SET draining_at=? WHERE task_ref=? AND pool=?
                    AND (draining_at IS NULL OR draining_at<=?)""",
                    (now, task_ref, request_pool, now-ADMISSION_LEASE_SECONDS)).rowcount
                if not claimed:
                    continue
                if all(_admission_key(request)) and request.get('runtime') == request_pool:
                    _admission_intent(conn, request)
            result = None
            try:
                result = start(path, request, client, resolver, drain_claim=(request_pool, now))
            finally:
                # Preserve the normal-path releases, and release this exact
                # claim on any exception before start could finish.
                if result is None or result['status'] in ('quota_queued', 'held'):
                    with journal.transaction(path) as conn:
                        conn.execute('UPDATE owner_quota_queue SET draining_at=NULL WHERE task_ref=? AND pool=? AND draining_at=?',
                                     (task_ref, request_pool, now))
        else:
            result = start(path, request, client, resolver, replay_intent=True)
        if result.get('reason') == 'stale_admission_claim':
            continue
        if result.get('reason') in ('task_terminal', 'github_unverified'):
            held_tasks[task_ref] = dict(result, task_ref=task_ref)
            continue
        results.append(dict(result, task_ref=task_ref))
        if result["status"] == "quota_queued":
            blocked_pools.add(request_pool)
    quota.evaluate_quota(path)
    quota.evaluate_agy_quota(path)
    return {"promoted": results, "held": list(held_tasks.values()), "quota": quota_status(path, pool=pool)}
