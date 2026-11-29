"""Journal-first rollover of managed Claude Opus slots at an idle turn boundary.

The HAPI assistant envelope is the runner's persisted Claude SDK message, not
query-cumulative result. The core can read it even when the JSONL lives on a
remote runner. No new conversation with the retiring model is required.
"""

import fcntl
from functools import lru_cache, partial
import json
import logging
import os
from pathlib import Path
import subprocess
import time
import urllib.parse
import uuid

from bridge import breaker, handoff, hapi, issue_tree, journal, message, owner, quota, task_lifecycle

REASON = 'opus_context_limit'
ABANDONED = 'context_successor_abandoned'
LOG = logging.getLogger(__name__)


@lru_cache(maxsize=1024)
def _warn_once(operation_id, stage, error, window):
    # Only stable identifiers and exception types: HAPI/GitHub errors may
    # contain conversation contents or credentials.
    LOG.warning('context_handoff operation_id=%s stage=%s error=%s', operation_id, stage, error)


def _warn(operation_id, stage, exc):
    _warn_once(operation_id, stage, type(exc).__name__, int(time.monotonic() // 300))


def _positive_int(name, default):
    value = int(os.environ.get(name, str(default)))
    if value <= 0:
        raise ValueError(f'{name} must be positive')
    return value


def _event_key(row):
    return f"context-handoff:{row['slot_id']}:{row['generation']}"


def _dump(value):
    return json.dumps(value, ensure_ascii=False)


def _envelope(row):
    content = row.get('content', row)
    if isinstance(content, str):
        try:
            content = json.loads(content)
        except ValueError:
            return None, None
    if not isinstance(content, dict):
        return None, None
    role = row.get('role') or content.get('role')
    if row.get('role') and content.get('role') and row['role'] != content['role']:
        return None, None
    return role, hapi.unwrap_dsh(content.get('content', content) if 'type' not in content else content)


def _assistant(row):
    role, data = _envelope(row)
    if role in ('user', 'human') or not isinstance(data, dict) or data.get('type') != 'assistant':
        return None
    value = data.get('message')
    if isinstance(value, dict) and value.get('role', 'assistant') == 'assistant':
        return value
    return None


def reading(row):
    """One response's input context; never sum responses or count output/result usage."""
    assistant = _assistant(row)
    if assistant is None or not hapi.opus_model(assistant.get('model')):
        return None
    usage = assistant.get('usage')
    if not isinstance(usage, dict) or 'input_tokens' not in usage:
        return None
    counts = [usage.get(key, 0) for key in
              ('input_tokens', 'cache_creation_input_tokens', 'cache_read_input_tokens')]
    if any(type(value) is not int or value < 0 for value in counts):
        return None
    ident = assistant.get('id') or row.get('id') or row.get('uuid')
    if not isinstance(ident, str) or not ident:
        return None
    return {'model': assistant['model'], 'message_id': ident, 'context_tokens': sum(counts)}


def _messages(client, sid, after=-1):
    # Same cursor contract as the full-coverage quota sampler. Scan each new
    # sequence only once, but never skip a page on a malformed cursor.
    rows = []
    for page in quota._message_pages(client, sid, 0):
        if any(type(row.get('seq')) is not int or row.get('sessionId', sid) != sid for row in page):
            raise ValueError('context_message_identity_invalid')
        rows.extend(row for row in page if row['seq'] > after)
        if page and min(row['seq'] for row in page) <= after:
            break
    return sorted(rows, key=lambda row: row['seq'])


def _session(client, sid, **kwargs):
    result = client.get(hapi.session_path(sid), **kwargs)
    session = result.get('session', result) if isinstance(result, dict) else None
    if not isinstance(session, dict) or session.get('id', sid) != sid:
        raise ValueError('context_session_identity_invalid')
    return session


def _metadata(session):
    metadata = session.get('metadata')
    return metadata if isinstance(metadata, dict) else {}


def _idle(session):
    background = session.get('backgroundTaskCount')
    return (type(session.get('active')) is bool and session.get('thinking') is False
            and (background is None or type(background) is int and background == 0))


def _claude_session(session, op):
    metadata = _metadata(session)
    flavor = session.get('flavor') or metadata.get('flavor')
    if flavor is not None:
        return flavor == 'claude'
    # Older hubs omit flavor. Owner runtime and known Claude dispatch evidence
    # are checked by the caller; a positive native ID is also required.
    return bool(metadata.get('claudeSessionId') or op['native_session_id'])


def _prompt(row):
    role, data = _envelope(row)
    if role not in ('user', 'human') or not isinstance(data, dict):
        return None
    value = data.get('text')
    if not isinstance(value, str):
        value = data.get('message')
        if isinstance(value, dict):
            value = value.get('content')
    if isinstance(value, list):
        value = '\n'.join(block['text'] for block in value if isinstance(block, dict)
                          and block.get('type') == 'text' and isinstance(block.get('text'), str))
    return value if isinstance(value, str) and value.strip() else None


def _worker_request(conn, op, session, rows):
    saved = conn.execute('SELECT request_json FROM context_worker_requests WHERE operation_id=?',
                         (op['operation_id'],)).fetchone()
    if saved:
        return json.loads(saved[0])
    if not op['local_id']:
        raise ValueError('original_worker_instruction_unavailable')
    # Rollout support for an already live attempt: recover its exact localId,
    # never guess the task instruction from an unrelated user message.
    for row in rows:
        if row.get('localId') != op['local_id']:
            continue
        prompt = _prompt(row)
        if prompt:
            suffix = hapi._worker_result_prompt('', op['operation_id']).rstrip('\n')
            prompt = prompt.rstrip('\n')
            notice = prompt.endswith(suffix)
            if hapi.result_notice_record(conn, op['operation_id']) and not notice:
                raise ValueError('original_worker_result_notice_unavailable')
            if notice:
                prompt = prompt[:-len(suffix)]
            directory = _metadata(session).get('path')
            return dict(agent='claude', prompt=prompt, directory=directory,
                        contract_revision='context-handoff-v1', role='code',
                        result_notice=notice, session_name=None)
    raise ValueError('original_worker_instruction_unavailable')


def _worktree(directory, lease=None, *, operation_id=None):
    snapshot = {'path': directory, 'branch': lease['branch'] if lease else None,
                'head': (lease['new_oid'] or lease['base_oid']) if lease else None,
                'dirty': None, 'verified': False}
    if not isinstance(directory, str) or not os.path.isabs(directory):
        return snapshot
    if lease and os.environ.get('COCODB_FS_HELPER_SOCKET'):
        # The production core can see a read-only worktree without being able
        # to read its common Git database. Use the existing trusted helper.
        from bridge.bridge_daemon import _git_helper
        try:
            status = _git_helper('git.status', dict(repo_id=lease['repo_id'], worktree=directory, branch=lease['branch']), timeout=3)
            return dict(snapshot, branch=status['branch'], head=status['head_oid'], dirty=status['dirty'], verified=True)
        except (OSError, ValueError, KeyError, RuntimeError) as exc:
            _warn(operation_id, 'worktree_helper', exc)
    def git(*args):
        result = subprocess.run(['git', '-C', directory, *args], capture_output=True, text=True,
                                env=dict(os.environ, GIT_OPTIONAL_LOCKS='0'), timeout=3, check=True)
        return result.stdout.rstrip('\n')
    try:
        snapshot['head'] = git('rev-parse', '--verify', 'HEAD')
        snapshot['branch'] = git('rev-parse', '--abbrev-ref', 'HEAD')
        snapshot['dirty'] = bool(git('status', '--porcelain', '--untracked-files=normal'))
        snapshot['verified'] = True
    except (OSError, subprocess.SubprocessError) as exc:
        _warn(operation_id, 'worktree_read', exc)
    return snapshot


def _summary(client, sid, timeout, *, operation_id=None):
    # Optional existing HAPI summary, NOT another model turn. An unavailable
    # or slow summary cannot block the deterministic journal/response packet.
    try:
        session = _session(client, sid, timeout=timeout)
        value = _metadata(session).get('summary') or session.get('summary')
        if isinstance(value, str) and value.strip():
            return client.safe(value[:8000])
    except (hapi.HapiError, OSError, ValueError, TypeError) as exc:
        _warn(operation_id, 'summary_read', exc)
    return None


def _target(conn, op):
    repo, parent = op['task_ref'].rsplit('#', 1)
    if op['kind'] == 'owner':
        return repo, int(parent)
    item = conn.execute('SELECT issue_number FROM work_items WHERE task_ref=? AND work_item_id=?',
                        (op['task_ref'], op['work_item_id'])).fetchone()
    if item and item[0]:
        return repo, item[0]
    if op['work_item_id'].startswith('issue:') and op['work_item_id'][6:].isdigit():
        return repo, int(op['work_item_id'][6:])
    raise ValueError('context_child_issue_unavailable')


def _spawn_blocked(conn, op):
    """Check the reserved identity and current controls, without network I/O."""
    ref, work = op['task_ref'], op['work_item_id']
    if (journal.operation_held(conn, op) or task_lifecycle.terminal(conn, ref)
            or journal.current_epoch(conn, ref, work) != op['owner_epoch']):
        return True
    repo, issue = _target(conn, op)
    if task_lifecycle.terminal(conn, f'{repo}#{issue}'):
        return True
    if op['kind'] == 'owner':
        slot = owner._slot(conn, ref, work)
        return not (slot and slot['status'] == 'provisioning' and slot['owner_epoch'] == op['owner_epoch']
                    and slot['current_operation_id'] == op['operation_id'])
    if op['caller_owner_epoch'] is not None:
        role = op['caller_slot_role']
        slot = owner._slot(conn, ref, role)
        return not (slot and slot['status'] == 'ready' and slot['owner_epoch'] == op['caller_owner_epoch']
                    and slot['current_hapi_session_id'] == op['caller_hapi_session_id']
                    and journal.current_epoch(conn, ref, role) == slot['owner_epoch'])
    return False


def _confirm_spawn(path, operation_id):
    # A park/stop/close could have won after the first validation. Claim the
    # intent only here, immediately before POST, so a blocked or failed check
    # leaves a definitely unsent intent rather than an ambiguous 'spawning'.
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (operation_id,)).fetchone()
        if not current or current['state'] != 'intent' or current['hapi_session_id'] is not None:
            return False
        if _spawn_blocked(conn, current):
            return False
        return journal._update_operation(conn, operation_id, 'spawning', expected=current, guarded=True)


def _packet(path, op, session, rows, sample, client, timeout, runner):
    """Build only from this task's immutable instruction, journal and HAPI record."""
    ref, work = op['task_ref'], op['work_item_id']
    with journal.connect(path) as conn:
        repo, issue = _target(conn, op)
        if op['kind'] == 'worker':
            request = _worker_request(conn, op, session, rows)
            original = request['prompt']
        else:
            mode = conn.execute('SELECT start_json FROM owner_modes WHERE task_ref=?', (ref,)).fetchone()
            if not mode:
                raise ValueError('original_owner_instruction_unavailable')
            config = json.loads(mode[0])
            instance = conn.execute('SELECT worktree FROM owner_instances WHERE operation_id=?',
                                    (op['operation_id'],)).fetchone()
            request = {'directory': instance[0] if instance and instance[0] else config['directory']}
            original = config['text']
            if config.get('facts_ref'):
                original += '\n\n已有成果引用：\n' + '\n'.join(config['facts_ref'])
        if not isinstance(request.get('directory'), str) or not os.path.isabs(request['directory']):
            raise ValueError('context_worktree_unavailable')
        items = [dict(row) for row in conn.execute('''SELECT work_item_id,issue_number,title,evidence_refs
            FROM work_items WHERE task_ref=? AND (?='owner' OR work_item_id=?) ORDER BY created_at''',
            (ref, op['kind'], work))]
        attempts = [dict(row) for row in conn.execute('''SELECT operation_id,work_item_id,attempt_no,state,
            hapi_url,outcome,evidence_refs,result_summary_sha FROM operations WHERE task_ref=?
            AND (?='owner' OR work_item_id=?) ORDER BY created_at''', (ref, op['kind'], work))]
        held = [dict(row) for row in conn.execute('''SELECT * FROM held_inputs WHERE task_ref=?
            AND (?='owner' OR work_item_id=?) AND delivered_at IS NULL ORDER BY id''', (ref, op['kind'], work))]
        inputs, outbox, assignments = [], [], []
        report = None
        if op['kind'] == 'owner':
            inputs = [dict(row) for row in conn.execute("""SELECT input_id,source,source_event_id,text,state,received_at
                FROM owner_inputs WHERE task_ref=? AND slot_role=? AND owner_epoch=? AND state IN
                ('accepted','held','queued','unknown','invoked') AND source_event_id NOT LIKE 'context-handoff:%' ORDER BY id""",
                (ref, work, op['owner_epoch']))]
            assignments = [dict(row) for row in conn.execute('''SELECT ticket_id,assignment_id,state,last_report_event_id
                FROM owner_assignments WHERE task_ref=? AND slot_role=? AND owner_epoch=? AND state!='ended' ''',
                (ref, work, op['owner_epoch']))]
            outbox = [dict(operation_id=row['operation_id'], state=row['outbox_state'], payload_json=row['payload_json'])
                      for row in conn.execute('''SELECT o.*,w.state AS outbox_state,w.payload_json FROM worker_outbox w
                JOIN operations o ON o.operation_id=w.operation_id AND o.task_ref=w.task_ref
                WHERE w.task_ref=? AND w.slot_role=? AND w.owner_epoch=? AND w.state!='invoked' ORDER BY w.rowid''',
                (ref, work, op['owner_epoch'])) if not journal.is_review_operation(conn, row)]
            report = conn.execute("SELECT payload_json FROM owner_events WHERE task_ref=? AND kind='report' ORDER BY seq DESC LIMIT 1",
                                  (ref,)).fetchone()
        brief = conn.execute("""SELECT repo,issue,comment_id,body_sha FROM messages_out WHERE repo=? AND issue=?
            AND kind IN ('brief','final') AND comment_id IS NOT NULL ORDER BY seq DESC LIMIT 1""", (repo, issue)).fetchone()
        brief = dict(brief) if brief else None
        leases = {row['worktree_path']: dict(row) for row in conn.execute('''SELECT * FROM worktree_leases WHERE task_ref=?
            AND (?='owner' OR work_item_id=?) AND status='active' ORDER BY created_at''', (ref, op['kind'], work))}
        if op['kind'] == 'worker' and op['lease_id'] and (
                request['directory'] not in leases or leases[request['directory']]['lease_id'] != op['lease_id']):
            raise ValueError('context_lease_mismatch')
    # Check only the journal-recorded signed brief, not arbitrary Issue prose.
    if brief:
        brief['url'] = f"https://github.com/{repo}/issues/{issue}#issuecomment-{brief['comment_id']}"
        try:
            raw = issue_tree.api(f"repos/{repo}/issues/comments/{brief['comment_id']}",
                                 runner=runner or partial(subprocess.run, timeout=timeout))
            body = raw.get('body', '') if isinstance(raw, dict) else ''
            parts = message.MARKER.fullmatch(body.rstrip())
            if parts and message.verify(body)['valid'] and message.body_hash(parts[1]) == brief['body_sha']:
                brief['text'] = parts[1][:8000]
        except (OSError, ValueError, subprocess.SubprocessError, RuntimeError) as exc:
            _warn(op['operation_id'], 'brief_read', exc)
    summary = _summary(client, op['hapi_session_id'], timeout, operation_id=op['operation_id'])
    latest = hapi._last_result_agent_text(rows, op['hapi_session_id'])
    direct_inputs = []
    if op['kind'] == 'worker':
        # HAPI user steering after the original dispatch is not necessarily
        # represented in held_inputs. Retain recent input identities and text.
        direct_inputs = [{'local_id': row.get('localId'), 'message_id': row.get('id'), 'text': text[:8000]}
                         for row in rows if row.get('localId') != op['local_id'] and (text := _prompt(row))][-10:]
    packet = {'task_ref': ref, 'work_item_id': work, 'previous_operation_id': op['operation_id'],
              'previous_session_id': op['hapi_session_id'], 'reading': sample,
              'source_progress': hapi._session_progress(session, op['hapi_session_id']),
              'original_instruction': original, 'work_items': items, 'operations': attempts,
              'worktree': _worktree(request['directory'], leases.get(request['directory']), operation_id=op['operation_id']),
              'worker_worktrees': [_worktree(value, lease, operation_id=op['operation_id'])
                                   for value, lease in leases.items() if value != request['directory']],
              'latest_result': client.safe(latest[:8000]) if latest else None,
              'latest_brief': brief, 'latest_owner_report': json.loads(report[0]) if report else None,
              'assignments': assignments, 'pending_owner_inputs': inputs, 'pending_worker_results': outbox,
              'recent_hapi_inputs': direct_inputs, 'held_input_ids': [row['id'] for row in held],
              'held_messages': handoff.handoff_text(held) if held else None,
              'summary': summary, 'summary_source': 'hapi_metadata' if summary else 'code'}
    return packet, request


def _text(packet):
    # No new agent rule; the original remit is followed by code-produced facts.
    return packet['original_instruction'] + '\n\n【上下文换代交接】\n' + _dump(
        {key: value for key, value in packet.items() if key not in ('original_instruction', 'source_progress')})


def _collect_current_worker(path, op, client):
    """Give the unified collector every chance to commit before fencing."""
    if op['kind'] == 'worker' and op['state'] in journal.LIVE_STATES:
        from bridge.bridge_daemon import _collect_operation
        _collect_operation(path, op, client)
    return journal.operation(path, op['operation_id'])


def _review_obligation(conn, op):
    """Formal reviews retain #93's original-caller/round/result identity.

    Defer automatic Owner replacement while that caller has a current review
    or a deliverable, unconsumed formal result. A committed #94 idle timeout
    must also have its needs-human audit/send reserved before losing the caller.
    """
    for worker in conn.execute('''SELECT * FROM operations WHERE task_ref=? AND kind='worker'
        AND caller_slot_role=? AND caller_owner_epoch=? AND caller_hapi_session_id=?''',
        (op['task_ref'], op['work_item_id'], op['owner_epoch'], op['hapi_session_id'])):
        if not journal.is_review_operation(conn, worker):
            continue
        if worker['state'] in journal.LIVE_STATES and journal.operation_current(conn, worker, allow_held=True):
            return True
        if journal.review_timed_out(conn, worker):
            audience = owner._review_timeout_audience(conn, worker)
            if audience and audience[2]:
                key = owner._liveness_key(op['task_ref'], audience[0], journal.REVIEW_TIMEOUT_REASON, worker['operation_id'])
                if not conn.execute('SELECT 1 FROM owner_events WHERE event_id=?', (key,)).fetchone():
                    return True
                if (os.environ.get('COCODB_HMAC_KEY_FILE') and not conn.execute(
                        'SELECT 1 FROM messages_out WHERE op=?', (key,)).fetchone()):
                    return True
            continue
        box = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (worker['operation_id'],)).fetchone()
        if (box and box['state'] in ('pending', 'failed', 'queued', 'unknown')
                and journal._worker_target_current(conn, worker, box)):
            return True
    return False


def _current(conn, op):
    if not op or op['state'] not in ('running', 'delivering', 'delivery_unknown') or not op['hapi_session_id']:
        return False
    ref, work = op['task_ref'], op['work_item_id']
    if not journal.operation_current(conn, op):
        return False
    if not owner.TASK.fullmatch(ref):
        return False
    try:
        repo, issue = _target(conn, op)
        if task_lifecycle.terminal(conn, f'{repo}#{issue}'):
            return False
    except ValueError:
        return False
    if conn.execute('SELECT 1 FROM operations WHERE slot_id=? AND attempt_no>?',
                    (op['slot_id'], op['attempt_no'])).fetchone():
        return False
    if op['owner_epoch'] is None or journal.current_epoch(conn, ref, work) != op['owner_epoch']:
        return False
    if op['kind'] == 'owner':
        if work not in ('owner', 'secondary_owner'):
            return False
        slot = owner._slot(conn, ref, work)
        instance = conn.execute('SELECT * FROM owner_instances WHERE operation_id=?', (op['operation_id'],)).fetchone()
        return bool(slot and slot['status'] == 'ready' and slot['owner_epoch'] == op['owner_epoch']
                    and slot['current_operation_id'] == op['operation_id'] and owner._authenticated_slot(slot, instance)
                    and instance['runtime'] == 'claude' and instance['ended_at'] is None
                    and instance['superseded_by_epoch'] is None and not owner._quota_exhausted(conn, slot, work)
                    and not _review_obligation(conn, op))
    if (op['kind'] != 'worker' or journal.is_review_operation(conn, op)
            or not hapi.opus_model(op['actual_model'] or op['resolved_model'])):
        return False
    if op['caller_owner_epoch'] is not None:
        if op['caller_slot_role'] not in ('owner','secondary_owner'):
            return False
        slot = owner._slot(conn, ref, op['caller_slot_role'])
        if (not slot or slot['status'] != 'ready' or slot['owner_epoch'] != op['caller_owner_epoch']
                or slot['current_hapi_session_id'] != op['caller_hapi_session_id']):
            return False
        instance = conn.execute('SELECT * FROM owner_instances WHERE operation_id=?', (slot['current_operation_id'],)).fetchone()
        if (not owner._authenticated_slot(slot, instance) or instance['ended_at'] is not None
                or instance['superseded_by_epoch'] is not None or
                journal.current_epoch(conn, ref, op['caller_slot_role']) != slot['owner_epoch']):
            return False
    elif owner._slot(conn, ref) or owner._slot(conn, ref, 'secondary_owner'):
        # Legacy direct operations cannot manufacture authority in a managed
        # Owner task. The regular dispatch/retry entry has the same rule.
        return False
    return True


def _registered(path, op, session, sample, threshold, limit, packet, request, error=None):
    native = _metadata(session).get('claudeSessionId') or op['native_session_id']
    generation = op['owner_epoch'] if op['kind'] == 'owner' else op['attempt_no']
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
        if not _current(conn, current) or current['hapi_session_id'] != op['hapi_session_id']:
            return
        previous = conn.execute('SELECT consecutive FROM context_handoffs WHERE successor_operation_id=?',
                                (op['operation_id'],)).fetchone()
        consecutive = previous[0] + 1 if previous else 0
        now = time.time()
        conn.execute('''INSERT INTO context_handoffs (slot_id,generation,operation_id,task_ref,work_item_id,kind,
            old_hapi_session_id,old_native_session_id,message_id,model,context_tokens,threshold,consecutive,
            status,reason,handoff_json,request_json,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(slot_id,generation) DO NOTHING''', (op['slot_id'], generation, op['operation_id'],
            op['task_ref'], op['work_item_id'], op['kind'], op['hapi_session_id'], native, sample['message_id'],
            sample['model'], sample['context_tokens'], threshold, consecutive, 'registered',
            'consecutive_context_limit' if consecutive >= limit else error or REASON,
            _dump(packet), _dump(request), now, now))


def _load(path, operation_id):
    with journal.connect(path) as conn:
        row = conn.execute('SELECT * FROM context_handoffs WHERE operation_id=?', (operation_id,)).fetchone()
        return dict(row) if row else None


def _phase(conn, record, status, reason=None, **extra):
    fields = {'status': status, 'reason': reason or record['reason'], 'updated_at': time.time(), **extra}
    conn.execute('UPDATE context_handoffs SET ' + ','.join(key+'=?' for key in fields) + ' WHERE operation_id=?',
                 (*fields.values(), record['operation_id']))


def _successor_needs_human(path, record):
    """Release an unsent reservation and retire the matching Owner slot atomically."""
    with journal.transaction(path) as conn:
        successor = conn.execute('SELECT * FROM operations WHERE operation_id=?',
                                 (record['successor_operation_id'],)).fetchone()
        if journal.operation_held(conn, successor):
            return False
        if successor['state'] == 'intent' and successor['hapi_session_id'] is None:
            journal._update_operation(conn, successor['operation_id'], 'cancelled', last_error=ABANDONED)
        # An ambiguous POST is not evidence that no session exists. Preserve
        # that attempt for explicit reconciliation/cancel rather than auto-spawn.
        if successor['kind'] == 'owner':
            role = successor['work_item_id']
            slot = owner._slot(conn, successor['task_ref'], role)
            if (slot and slot['current_operation_id'] == successor['operation_id']
                    and slot['owner_epoch'] == successor['owner_epoch']):
                journal._retire_owner_slot(conn, slot, role, 'stopped', 'successor_unconfirmed', time.time())
        _phase(conn, record, 'needs-human', 'successor_unconfirmed')
        return True


def _fence(conn, op, next_epoch=None):
    journal._update_operation(conn, op['operation_id'], 'cancelled', last_error=REASON)
    if op['kind'] == 'owner':
        conn.execute('''UPDATE owner_instances SET ended_at=?,superseded_by_epoch=?,credential_hash=NULL,
            credential_issued_at=NULL,process_marker=NULL WHERE operation_id=?''',
            (time.time(), next_epoch, op['operation_id']))
    # Reject a late native bind from the predecessor, not a generic retry or
    # an unrelated slot. The hook also recognizes the recorded native ID.
    owner._advance_epoch(conn, op['task_ref'], op['work_item_id'], next_epoch)


def _reserve(path, record):
    with journal.transaction(path) as conn:
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (record['operation_id'],)).fetchone()
        if not _current(conn, op):
            return None
        # A competing manual retry or stop cannot create a second context attempt.
        row = conn.execute('SELECT * FROM context_handoffs WHERE operation_id=? AND status=\'registered\'',
                           (record['operation_id'],)).fetchone()
        if not row:
            return None
        ref, work = op['task_ref'], op['work_item_id']
        epoch = max(journal.current_epoch(conn, ref, work), op['owner_epoch']) + 1
        reason = record['reason']
        if reason == REASON:
            request, packet = json.loads(record['request_json']), json.loads(record['handoff_json'])
            if op['kind'] == 'worker' and op['lease_id']:
                lease = conn.execute('SELECT * FROM worktree_leases WHERE lease_id=?', (op['lease_id'],)).fetchone()
                if (not lease or lease['status'] != 'active' or lease['operation_id'] != op['operation_id']
                        or lease['worktree_path'] != request['directory']
                        or lease['task_ref'] != ref or lease['work_item_id'] != work):
                    reason = 'context_lease_mismatch'
        if reason != REASON:
            if op['kind'] == 'owner':
                owner._owner_exited(conn, owner._slot(conn, ref, work), work, reason)
            _fence(conn, op, epoch)
            if op['kind'] == 'owner':
                conn.execute(f"UPDATE {journal.slot_table(work)} SET status='stopped',updated_at=? WHERE task_ref=? AND owner_epoch=?",
                             (time.time(), ref, op['owner_epoch']))
            _phase(conn, record, 'needs-human', reason)
            return None
        model = op['resolved_model'] if hapi.opus_model(op['resolved_model']) else record['model']
        body = hapi.spawn_body(request['directory'], 'claude', model,
                               op['permission_mode_effective'] or 'bypassPermissions', op['effort'])
        # Reuse attempt lineage and one-live-operation invariant. Only a trusted
        # maintenance transaction can reserve this retry from the exact old slot.
        new_id = str(uuid.uuid4())
        values = {key: op[key] for key in ('slot_id','task_ref','work_item_id','machine_id','kind',
                  'requested_tier','effort','resolver_evidence_json')}
        values.update(operation_id=new_id, local_id=('cocodb-owner-bootstrap-' if op['kind'] == 'owner' else 'cocodb-')+new_id,
                      request_fingerprint=hapi.digest(_event_key(record)), spawn_request_key=hapi.digest(new_id),
                      resolved_model=model, permission_mode_effective=body['permissionMode'])
        caller = None
        if op['kind'] == 'worker':
            prompt = _text(packet)
            if request.get('result_notice'):
                prompt = hapi._worker_result_prompt(prompt, new_id)
            fingerprint = hapi.fingerprint(request['contract_revision'], request['role'], 'claude',
                                           model, body['permissionMode'], request['directory'], prompt)
            values.update(request_fingerprint=fingerprint,
                          spawn_request_key=hapi.digest(fingerprint + '\0' + prompt) if request.get('result_notice') else fingerprint)
            values.update(worktree=request['directory'], context_request_json=record['request_json'])
            if op['caller_owner_epoch'] is not None:
                caller = dict(kind='owner', owner_epoch=op['caller_owner_epoch'],
                              hapi_session_id=op['caller_hapi_session_id'], slot_role=op['caller_slot_role'])
        _fence(conn, op, epoch)
        successor = journal._insert_operation(conn, values, op, op['operation_id'], caller)
        if op['kind'] == 'owner':
            conn.execute(f'''UPDATE {journal.slot_table(work)} SET owner_epoch=?,current_hapi_session_id=NULL,
                current_native_session_id=NULL,current_operation_id=?,status='provisioning',updated_at=?,previous_session_id=?
                WHERE task_ref=? AND owner_epoch=?''', (epoch, new_id, time.time(), op['hapi_session_id'], ref, op['owner_epoch']))
            conn.execute('''INSERT INTO owner_instances (task_ref,owner_epoch,operation_id,started_at,worktree,slot_role,role,runtime)
                VALUES (?,?,?,?,?,?,?,'claude')''', (ref, epoch, new_id, time.time(), request['directory'], work, work))
            # Preserve active SA assignment IDs. Only an epoch-specific brief
            # remains historical; pending inputs are recovered, not duplicated.
            conn.execute("UPDATE owner_assignments SET owner_epoch=? WHERE task_ref=? AND slot_role=? AND owner_epoch=? AND state!='ended'",
                         (epoch, ref, work, op['owner_epoch']))
            conn.execute(f'''UPDATE owner_inputs SET owner_epoch=?,state='accepted',received_at=?
                WHERE task_ref=? AND slot_role=? AND owner_epoch=? AND invoked_at IS NULL
                  AND state IN ('accepted','held','queued','unknown') AND NOT {owner.BRIEF_INPUT_SQL}
                  AND source_event_id NOT LIKE 'context-handoff:%' ''',
                (epoch, time.time(), ref, work, op['owner_epoch']))
            conn.execute('''UPDATE owner_admission_intents SET operation_id=?,lease_until=NULL,claim_version=claim_version+1
                WHERE task_ref=? AND slot_role=? AND operation_id=? AND state!='cancelled' ''',
                (new_id, ref, work, op['operation_id']))
            event = _event_key(record)
            text = _text(packet)
            owner._input(conn, ref, epoch, None, None, dict(input_id=event, source='control', source_event_id=event,
                text=text, payload_sha256=hapi.digest(text)), False, work)
        _phase(conn, record, 'provisioning', successor_operation_id=new_id)
        return successor


def _transfer_workers(conn, record, successor, sid):
    """Transfer only still-current work authorized by this pre-fenced Owner."""
    ref, role, old_epoch = record['task_ref'], record['work_item_id'], record['generation']
    old_sid = record['old_hapi_session_id']
    new_epoch = successor['owner_epoch']
    ids = [row[0] for row in conn.execute('''SELECT operation_id FROM operations WHERE task_ref=?
        AND caller_slot_role=? AND caller_owner_epoch=? AND caller_hapi_session_id=? AND kind='worker' ''',
        (ref, role, old_epoch, old_sid))]
    for ident in ids:
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (ident,)).fetchone()
        # Formal review evidence and timeout receipts are immutable under
        # the unified collector; never retarget them as ordinary Worker results.
        if (journal.is_review_operation(conn, op) or
                not journal.operation_current(conn, op, allow_held=True, allow_stale_caller=True)):
            continue
        box = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (ident,)).fetchone()
        # A result that arrived in the provisioning gap with no target was
        # never sent. Preserve normal stale-evidence semantics for any earlier
        # uncertain/invoked delivery; its snapshot is in the handoff packet.
        pending = bool(box and box['task_ref'] == ref and box['slot_role'] == role and
                       box['owner_epoch'] == old_epoch and box['delivered_at'] is None and
                       journal._worker_result_payload(op, box) and (
                       box['target_hapi_session_id'] == old_sid and box['state'] in ('pending','failed') or
                       box['target_hapi_session_id'] is None and box['state'] == 'stale_evidence' and
                       op['finished_at'] is not None and op['finished_at'] >= record['created_at']))
        if op['state'] in journal.LIVE_STATES or pending:
            try:
                observation = hapi.observation_record(conn, op) if op['state'] in journal.LIVE_STATES else None
            except (ValueError, TypeError) as exc:
                _warn(ident, 'observation_transfer', exc)
                observation = None
            conn.execute('UPDATE operations SET caller_owner_epoch=?,caller_hapi_session_id=? WHERE operation_id=?',
                         (new_epoch, sid, ident))
            conn.execute('UPDATE worktree_leases SET owner_epoch=? WHERE operation_id=? AND task_ref=? AND owner_epoch=? AND status=\'active\'',
                         (new_epoch, ident, ref, old_epoch))
            conn.execute("UPDATE owner_events SET owner_epoch=? WHERE event_id=? AND owner_epoch=? AND task_ref=? "
                         "AND kind IN ('worker_result_notice','worker_result_notice_intent')",
                         (new_epoch, 'worker-result-notice:' + ident, old_epoch, ref))
            # #91 keys idle-without-result liveness by the same caller epoch.
            # Carry this existing observation only for the transferred live attempt.
            if op['state'] in journal.LIVE_STATES:
                conn.execute("UPDATE owner_events SET owner_epoch=? WHERE event_id=? AND owner_epoch=? AND task_ref=? "
                             "AND kind='idle_without_result'",
                             (new_epoch, 'idle-without-result:' + ident, old_epoch, ref))
                if observation is not None:
                    # The session/localId and real progress are unchanged;
                    # re-key only this matching observation's explicit caller.
                    current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (ident,)).fetchone()
                    observation['identity'] = hapi.observation_identity(current)
                    conn.execute("UPDATE owner_events SET owner_epoch=?,payload_json=? WHERE event_id=? AND task_ref=? "
                                 "AND owner_epoch=? AND kind='operation_observation'",
                                 (new_epoch, _dump(observation), 'op-observation:' + ident, ref, old_epoch))
            owner._event(conn, ref, new_epoch, 'context_worker_transfer', payload={
                'operation_id': ident, 'previous_epoch': old_epoch, 'previous_session_id': old_sid,
                'owner_session_id': sid}, event_id=_event_key(record)+':worker:'+ident)
        if pending:
            conn.execute('UPDATE worker_outbox SET owner_epoch=?,target_hapi_session_id=?,state=\'pending\' WHERE operation_id=?',
                         (new_epoch, sid, ident))


def _launch(path, record, successor, client):
    request, packet = json.loads(record['request_json']), json.loads(record['handoff_json'])
    body = hapi.spawn_body(request['directory'], 'claude', successor['resolved_model'],
                           successor['permission_mode_effective'], successor['effort'])
    if successor['kind'] == 'worker':
        prompt = _text(packet)
        if request.get('result_notice'):
            prompt = hapi._worker_result_prompt(prompt, successor['operation_id'])
        result = hapi.launch_operation(path, successor, body, prompt, client, request.get('session_name'),
                                      result_notice=bool(request.get('result_notice')), retiring_session_id=record['old_hapi_session_id'])
        return breaker.dispatch_result(path, successor['task_ref'], successor['work_item_id'], result)
    with journal.transaction(path) as conn:
        slot = owner._slot(conn, record['task_ref'], record['work_item_id'])
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (successor['operation_id'],)).fetchone()
        if not current or current['state'] != 'intent' or _spawn_blocked(conn, current):
            return
        row = conn.execute('SELECT * FROM owner_inputs WHERE source_event_id=? AND task_ref=?',
                           (_event_key(record), record['task_ref'])).fetchone()
        slot, row = dict(slot), dict(row)
    endpoint = '/api/machines/' + urllib.parse.quote(successor['machine_id'], safe='') + '/spawn'
    if not _confirm_spawn(path, successor['operation_id']):
        return
    launch = journal.operation(path, successor['operation_id'])
    if launch['state'] != 'spawning':
        return
    try:
        result, _ = client.post_with_raw(endpoint, body)
        if (not isinstance(result, dict) or result.get('type') != 'success' or not result.get('sessionId')
                or result['sessionId'] == record['old_hapi_session_id']):
            raise hapi.HapiError('context_spawn_invalid')
    except hapi.HapiError as exc:
        with journal.transaction(path) as conn:
            journal._update_operation(conn, launch['operation_id'], 'spawn_unknown' if exc.unknown else 'spawn_failed',
                                      expected=launch, guarded=True, allow_held=True, last_error='context_owner_spawn_failed')
        return
    owner.publish_spawned_owner(path, slot, row, result['sessionId'], successor['machine_id'], 'claude', client,
                                 on_publish=lambda conn, sid: _transfer_workers(conn, record, successor, sid))


def _resume_known_spawn(path, record, successor, client):
    """Recover a persisted session ID when the process died before its first POST.

    A spawning attempt with no ID, or a delivering attempt with an uncertain
    POST, is deliberately not replayed. Those cases require reconciliation.
    """
    sid = successor['hapi_session_id']
    if not sid or sid == record['old_hapi_session_id'] or successor['state'] != 'spawning' or successor['kind'] != 'worker':
        return
    with journal.connect(path) as conn:
        if conn.execute('SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?',
                        (sid, successor['operation_id'])).fetchone():
            raise ValueError('context_session_conflict')
        binding = conn.execute('SELECT * FROM bindings WHERE session_id=?', (sid,)).fetchone()
        if binding and (binding['task_ref'], binding['work_item_id'], binding['owner_epoch'], binding['mode']) != (
                successor['task_ref'], successor['work_item_id'], successor['owner_epoch'], 'managed'):
            raise ValueError('context_session_conflict')
    if not _idle(_session(client, sid)):
        return
    journal.check_operation_epoch(path, successor['operation_id'])
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (successor['operation_id'],)).fetchone()
        if (not journal.same_operation(current, successor) or current['state'] != 'spawning'
                or not journal.operation_current(conn, current) or _spawn_blocked(conn, current)):
            return
        if conn.execute('SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?',
                        (sid, current['operation_id'])).fetchone():
            raise ValueError('context_session_conflict')
        binding = conn.execute('SELECT * FROM bindings WHERE session_id=?', (sid,)).fetchone()
        if binding and (binding['task_ref'], binding['work_item_id'], binding['owner_epoch'], binding['mode']) != (
                current['task_ref'], current['work_item_id'], current['owner_epoch'], 'managed'):
            raise ValueError('context_session_conflict')
        journal._bind(conn, path, sid, current['task_ref'], current['work_item_id'], 'managed', current['owner_epoch'])
        successor = dict(current)
    request, packet = json.loads(record['request_json']), json.loads(record['handoff_json'])
    prompt = _text(packet)
    notice = bool(request.get('result_notice'))
    if notice:
        prompt = hapi._worker_result_prompt(prompt, successor['operation_id'])
    hapi._send(path, client, successor, prompt, result_notice=notice)


def _ready(path, record, successor, client):
    if not successor['hapi_session_id'] or successor['hapi_session_id'] == record['old_hapi_session_id']:
        return False
    if successor['kind'] == 'worker':
        if successor['state'] in ('delivering', 'delivery_unknown'):
            successor = hapi.reconcile(path, successor['operation_id'], client)
        return successor['state'] == 'running' or (successor['state'] == 'completed' and successor['outcome'] == 'result_received')
    with journal.connect(path) as conn:
        slot = owner._slot(conn, successor['task_ref'], successor['work_item_id'])
        instance = conn.execute('SELECT * FROM owner_instances WHERE operation_id=?', (successor['operation_id'],)).fetchone()
        row = conn.execute('SELECT * FROM owner_inputs WHERE task_ref=? AND source_event_id=?',
                           (successor['task_ref'], _event_key(record))).fetchone()
        if (not slot or slot['current_operation_id'] != successor['operation_id'] or slot['status'] != 'ready'
                or not owner._authenticated_slot(slot, instance) or not row):
            return False
        slot, row = dict(slot), dict(row)
    receipt = owner._deliver_one(path, row, slot, client, recovery=True)
    return receipt['state'] in ('queued', 'invoked', 'turn_ended')


def _retire(client, record, deadline):
    # Stop/Archive only the exact predecessor. Readback makes both retries
    # (including a lost archive acknowledgement) and later sweep ticks safe.
    sid = record['old_hapi_session_id']
    state = _session(client, sid)
    if state.get('active') is False and state.get('lifecycleState') in ('archived','stopped','inactive'):
        return True
    if time.time() >= deadline or not _idle(state):
        return False
    if state['active']:
        owner._stop_session(sid)
    if time.time() >= deadline:
        return False  # A slow stop must not cause a post-timeout archive write.
    client.post(hapi.session_path(sid) + '/archive', {})
    state = _session(client, sid)
    return state.get('active') is False and state.get('lifecycleState') == 'archived'


def _receipt(path, record, runner):
    runner = runner or partial(subprocess.run, timeout=10)
    with journal.connect(path) as conn:
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (record['operation_id'],)).fetchone()
        repo, issue = _target(conn, op)
        successor = conn.execute('SELECT * FROM operations WHERE operation_id=?', (record['successor_operation_id'],)).fetchone()
    key = _event_key(record)
    body = (f"Opus 会话上下文换代：槽位 `{record['work_item_id']}`，代次 {record['generation']}，"
            f"读数 {record['context_tokens']} tokens（上限 {record['threshold']}），"
            f"连续接替超限 {record['consecutive']} 次。\n旧执行记录 `{record['operation_id']}`。")
    if record['status'] == 'needs-human':
        body += f"\n状态 needs-human；原因 `{record['reason']}`，不再自动换代。"
        if record['successor_operation_id']:
            body += f" 待核对接替记录 `{record['successor_operation_id']}`。"
    else:
        body += f"\n接替记录 `{record['successor_operation_id']}` 已接管，旧 HAPI 会话已退役。"
        if successor and successor['hapi_url']:
            generation = successor['owner_epoch'] if record['kind'] == 'owner' else successor['attempt_no']
            body += f" 接替代次 {generation}，[接替会话]({successor['hapi_url']})。"
    # This is a signed bridge control-plane receipt, not an Owner report:
    # neither the fenced Owner's identity nor its usage/upgrade text belongs
    # to this event. Uncertain POST uses the same marker and body on the next
    # sweep, never re-spawn to retry a comment.
    if message.already_sent(path, repo, issue, 'control', 'discussion', body, key):
        with journal.connect(path) as conn:
            comment = conn.execute('SELECT comment_id FROM messages_out WHERE op=? AND comment_id IS NOT NULL', (key,)).fetchone()[0]
    else:
        result = message.send(path, repo, issue, 'control', 'discussion', body, key,
                              sender=partial(message.gh_send, runner=runner), runner=runner)
        if result['status'] != 'sent':
            _warn_once(record['operation_id'], 'receipt_unconfirmed', 'unknown', int(time.monotonic() // 300))
            return
        comment = result['comment_id']
    with journal.transaction(path) as conn:
        _phase(conn, record, 'finished' if record['status'] == 'replaced' else 'needs-human', receipt_comment_id=comment)


def _advance(path, record, client, runner, timeout):
    ref = record['task_ref']
    if record['status'] in ('needs-human', 'replaced'):
        if not record['receipt_comment_id']:
            _receipt(path, record, runner)
        return
    with journal.connect(path) as conn:
        op = conn.execute('SELECT * FROM operations WHERE operation_id=?', (record['operation_id'],)).fetchone()
        if task_lifecycle.terminal(conn, ref) or journal.operation_held(conn, op):
            return
        repo, issue = _target(conn, op)
        if task_lifecycle.terminal(conn, f'{repo}#{issue}'):
            return
    if record['status'] == 'registered':
        if task_lifecycle.gate(path, ref, runner=runner) or (
                record['kind'] == 'worker' and task_lifecycle.gate(path, f'{repo}#{issue}', runner=runner)):
            return
        session = _session(client, record['old_hapi_session_id'])
        if not _idle(session):
            return
        with journal.connect(path) as conn:
            if op['state'] not in journal.LIVE_STATES or conn.execute('SELECT 1 FROM operations WHERE slot_id=? AND attempt_no>?',
                    (op['slot_id'], op['attempt_no'])).fetchone():
                with journal.transaction(path) as writer:
                    _phase(writer, record, 'abandoned', 'predecessor_superseded')
                return
            if not _current(conn, op):
                return
        if record['kind'] == 'worker' and record['reason'] == REASON:
            breaker.dispatch_guard(path, ref, record['work_item_id'])
        if record['reason'] == REASON and (record['kind'] == 'owner' or
                json.loads(record['handoff_json'])['source_progress'] != hapi._session_progress(session, record['old_hapi_session_id'])):
            # A new turn completed during package construction. Keep the
            # original threshold evidence, but do not hand off a stale snapshot.
            # An Owner may also have waited for its formal review obligation.
            sid = record['old_hapi_session_id']
            rows = _messages(client, sid)
            sample = {key: record[key] for key in ('model','message_id','context_tokens')}
            packet, request = _packet(path, op, session, rows, sample, client,
                                      _positive_int('COCODB_OPUS_CONTEXT_SUMMARY_TIMEOUT_SECONDS', 2), runner)
            if hapi._session_progress(_session(client, sid), sid) != packet['source_progress']:
                return
            with journal.transaction(path) as conn:
                _phase(conn, record, 'registered', handoff_json=_dump(packet), request_json=_dump(request))
            record = _load(path, record['operation_id'])
        # A result may have arrived since discovery, including during the
        # packet refresh. Collect it before the reservation transaction.
        op = _collect_current_worker(path, dict(op), client)
        if op['state'] not in journal.LIVE_STATES:
            with journal.transaction(path) as conn:
                _phase(conn, record, 'abandoned', 'predecessor_superseded')
            return
        confirmed = _session(client, record['old_hapi_session_id'])
        if (not _idle(confirmed) or hapi._session_progress(session, record['old_hapi_session_id']) !=
                hapi._session_progress(confirmed, record['old_hapi_session_id'])):
            return
        successor = _reserve(path, record)
        record = _load(path, record['operation_id'])
        if not successor:
            if record['status'] == 'needs-human':
                _receipt(path, record, runner)
            return
    if record['status'] == 'provisioning':
        successor = journal.operation(path, record['successor_operation_id'])
        launch_failed = False
        if time.time() - record['updated_at'] < timeout:
            try:
                if successor['state'] == 'intent':
                    _launch(path, record, successor, client)
                elif successor['state'] == 'spawning' and successor['hapi_session_id'] and successor['kind'] == 'worker':
                    _resume_known_spawn(path, record, successor, client)
            except (hapi.HapiError, OSError, ValueError, KeyError, TypeError, journal.sqlite3.Error, RuntimeError) as exc:
                _warn(successor['operation_id'], 'successor_launch', exc)
                launch_failed = True
        successor = journal.operation(path, successor['operation_id'])
        try:
            ready = _ready(path, record, successor, client)
        except (hapi.HapiError, OSError, ValueError, TypeError) as exc:
            _warn(successor['operation_id'], 'successor_read', exc)
            ready = False
        if ready:
            with journal.transaction(path) as conn:
                packet = json.loads(record['handoff_json'])
                conn.executemany('''UPDATE held_inputs SET delivered_at=?,delivery_ref=? WHERE id=? AND task_ref=?
                    AND delivered_at IS NULL''', [(time.time(), 'context:'+successor['operation_id'], ident, ref)
                    for ident in packet['held_input_ids']])
                _phase(conn, record, 'retiring')
            record = _load(path, record['operation_id'])
        elif (successor['state'] in journal.TERMINAL_STATES or time.time() - record['updated_at'] >= timeout
              or launch_failed and successor['state'] == 'intent'):
            if _successor_needs_human(path, record):
                _receipt(path, _load(path, record['operation_id']), runner)
            return
    if record['status'] == 'retiring':
        deadline = record['updated_at'] + timeout
        try:
            retired = _retire(client, record, deadline)
        except (hapi.HapiError, OSError, ValueError, TypeError) as exc:
            _warn(record['operation_id'], 'retirement', exc)
            retired = False
        if retired or time.time() >= deadline:
            with journal.transaction(path) as conn:
                _phase(conn, record, 'replaced' if retired else 'needs-human',
                       None if retired else 'retirement_unconfirmed')
            _receipt(path, _load(path, record['operation_id']), runner)


def _discover(path, client, runner, threshold, limit, summary_timeout):
    with journal.connect(path) as conn:
        candidates = [dict(row) for row in conn.execute('''SELECT o.* FROM operations o
            WHERE o.kind IN ('worker','owner') AND o.hapi_session_id IS NOT NULL
            AND o.state IN ('running','delivering','delivery_unknown')
            AND NOT EXISTS (SELECT 1 FROM context_handoffs h WHERE h.operation_id=o.operation_id)
            AND NOT EXISTS (SELECT 1 FROM context_handoffs h WHERE h.successor_operation_id=o.operation_id
                AND h.status NOT IN ('replaced','finished')) ORDER BY o.created_at,o.operation_id''') if
            hapi.opus_model(row['actual_model'] or row['resolved_model']) and _current(conn, row)]
    for op in candidates:
        try:
            sid = op['hapi_session_id']
            before = _session(client, sid)
            if not _idle(before) or not _claude_session(before, op):
                continue
            with journal.connect(path) as conn:
                cursor = conn.execute('SELECT last_seq FROM context_scan WHERE operation_id=?', (op['operation_id'],)).fetchone()
            rows = _messages(client, sid, cursor[0] if cursor else -1)
            after = _session(client, sid)
            if not _idle(after) or hapi._session_progress(before, sid) != hapi._session_progress(after, sid):
                continue
            sample = next((value for row in rows if (value := reading(row)) and value['context_tokens'] > threshold), None)
            if sample is None:
                if rows:
                    with journal.transaction(path) as conn:
                        conn.execute('''INSERT INTO context_scan VALUES (?,?) ON CONFLICT(operation_id)
                            DO UPDATE SET last_seq=MAX(last_seq,excluded.last_seq)''', (op['operation_id'], rows[-1]['seq']))
                continue
            op = _collect_current_worker(path, op, client)
            with journal.connect(path) as conn:
                if not _current(conn, op):
                    continue
            # No external spawn on an unverified/closed Issue, or a formal result.
            with journal.connect(path) as conn:
                repo, issue = _target(conn, op)
            if task_lifecycle.gate(path, op['task_ref'], runner=runner) or (
                    op['kind'] == 'worker' and task_lifecycle.gate(path, f'{repo}#{issue}', runner=runner)):
                continue
            if cursor:
                rows = _messages(client, sid)
            try:
                packet, request = _packet(path, op, after, rows, sample, client, summary_timeout, runner)
                native = _metadata(after).get('claudeSessionId')
                error = None if op['native_session_id'] or native else 'native_identity_unavailable'
                if native and op['native_session_id'] and native != op['native_session_id']:
                    error = 'native_identity_mismatch'
            except (hapi.HapiError, OSError, ValueError, KeyError, TypeError, journal.sqlite3.Error, RuntimeError) as exc:
                # The reading is still durable evidence even if the original
                # remit cannot be reconstructed safely. Do not invent a prompt.
                _warn(op['operation_id'], 'packet_read', exc)
                error = ('context_lease_mismatch' if isinstance(exc, ValueError) and str(exc) == 'context_lease_mismatch'
                         else 'handoff_package_unavailable')
                packet, request = None, None
            _registered(path, op, after, sample, threshold, limit, packet, request, error)
        except (hapi.HapiError, OSError, ValueError, KeyError, TypeError, journal.sqlite3.Error, RuntimeError) as exc:
            _warn(op['operation_id'], 'discover_read', exc)
            continue


def sweep(path, client=None, runner=None):
    """Existing maintenance tick/sweep only. Serialize side effects, not SQLite reads."""
    threshold = _positive_int('COCODB_OPUS_CONTEXT_LIMIT', 300000)
    limit = _positive_int('COCODB_OPUS_CONTEXT_MAX_CONSECUTIVE', 2)
    summary_timeout = _positive_int('COCODB_OPUS_CONTEXT_SUMMARY_TIMEOUT_SECONDS', 2)
    timeout = _positive_int('COCODB_OPUS_CONTEXT_HANDOFF_TIMEOUT_SECONDS', 180)
    if os.environ.get('COCODB_HAPI_DISPATCH') == '0':
        return []
    with journal.transaction(path):
        pass  # Additive journal tables on an existing v21 journal.
    with journal.connect(path) as conn:
        needed = conn.execute("""SELECT 1 FROM operations WHERE kind IN ('worker','owner')
            AND state IN ('running','delivering','delivery_unknown') AND hapi_session_id IS NOT NULL
            AND (LOWER(COALESCE(actual_model,resolved_model,'')) LIKE '%opus%')
            UNION ALL SELECT 1 FROM context_handoffs WHERE status IN ('registered','provisioning','retiring','replaced')
            OR (status='needs-human' AND receipt_comment_id IS NULL) LIMIT 1""").fetchone()
    if not needed:
        return []
    client = client or hapi.Client()
    lock_path = Path(str(path) + '.context-handoff.lock')
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    with os.fdopen(fd, 'rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return []
        _discover(path, client, runner, threshold, limit, summary_timeout)
        with journal.connect(path) as conn:
            records = [dict(row) for row in conn.execute("""SELECT * FROM context_handoffs WHERE
                status IN ('registered','provisioning','retiring','replaced') OR
                (status='needs-human' AND receipt_comment_id IS NULL) ORDER BY created_at""")]
        for record in records:
            try:
                _advance(path, record, client, runner, timeout)
            except (hapi.HapiError, OSError, ValueError, KeyError, TypeError, journal.sqlite3.Error, RuntimeError) as exc:
                # No replay of an ambiguous spawn. Reconcile the existing
                # successor/receipt at the next ordinary maintenance tick.
                _warn(record['operation_id'], record['status'], exc)
        return [{key: row[key] for key in ('operation_id','generation','context_tokens','status','reason','successor_operation_id')}
                for record in records if (row := _load(path, record['operation_id']))]
