"""Explicit task closure and bounded GitHub verification, independent of attempts."""
from functools import partial
import json
import subprocess
import time

from bridge import issue_tree, journal

TERMINAL_STATES = ('closed', 'completed', 'cancelled')
VERIFY_TTL = 30


def terminal(conn, task_ref):
    row = conn.execute('SELECT terminal_state FROM task_lifecycle WHERE task_ref=?',
                       (task_ref,)).fetchone()
    return bool(row and row[0] in TERMINAL_STATES)


def observe(path, task_ref, state, source='github_poll'):
    """Only an explicit CLOSED observation marks a task terminal; OPEN never reopens it."""
    if state not in ('open', 'closed'):
        state = 'unknown'
    now = time.time()
    with journal.transaction(path) as conn:
        if state == 'closed' and not terminal(conn, task_ref):
            from bridge import quota
            slot = conn.execute('SELECT owner_epoch FROM owner_slots WHERE task_ref=?', (task_ref,)).fetchone()
            epoch = slot[0] if slot else journal.current_epoch(conn, task_ref, 'owner')
            journal.owner_control_event(conn, 'task', 'owner_exited', task_ref=task_ref,
                                        owner_epoch=epoch or None, reason='task_terminal')
            for pool, config in (('claude', quota.Config.from_env()), ('agy', quota.AgyConfig.from_env())):
                if any(row['task_ref'] == task_ref for row in quota.active_owner_slots(
                        conn, pool, now, config.window_seconds)):
                    journal.owner_control_event(conn, 'pool', 'capacity_available', pool=pool, reason='task_terminal')
            conn.execute("""UPDATE owner_admission_intents SET state='cancelled',lease_until=NULL,
                claim_version=claim_version+1,updated_at=? WHERE task_ref=? AND state!='cancelled'""", (now, task_ref))
        conn.execute('''INSERT INTO task_lifecycle
            (task_ref,terminal_state,terminal_at,terminal_source,github_state,verified_at,verification_error)
            VALUES (?,?,?,?,?,?,?) ON CONFLICT(task_ref) DO UPDATE SET
            terminal_state=CASE WHEN task_lifecycle.terminal_state IN ('closed','completed','cancelled')
                THEN task_lifecycle.terminal_state ELSE excluded.terminal_state END,
            terminal_at=COALESCE(task_lifecycle.terminal_at,excluded.terminal_at),
            terminal_source=COALESCE(task_lifecycle.terminal_source,excluded.terminal_source),
            github_state=excluded.github_state,verified_at=excluded.verified_at,
            verification_error=excluded.verification_error''',
            (task_ref, 'closed' if state == 'closed' else None,
             now if state == 'closed' else None, source if state == 'closed' else None,
             state, now, 'github_unverified' if state == 'unknown' else None))
        if state == 'closed':
            conn.execute('''INSERT OR IGNORE INTO owner_events
                (event_id,task_ref,owner_epoch,kind,payload_json,created_at,seq)
                VALUES (?,?,?,'task_terminal',?,?,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))''',
                ('task-terminal:' + task_ref, task_ref, journal.current_epoch(conn, task_ref, 'owner'),
                 json.dumps({'state': 'closed', 'source': source}), now))


def verify(path, task_ref, runner=None):
    repo, number = task_ref.rsplit('#', 1)
    issue_tree.task_ref(repo, int(number))
    try:
        data = issue_tree.api(f'repos/{repo}/issues/{number}',
                              runner=runner or partial(subprocess.run, timeout=10))
        state = data.get('state') if isinstance(data, dict) else None
    except Exception:
        state = None
    observe(path, task_ref, state, source='github_verification')
    return state if state in ('open', 'closed') else 'unknown'


def gate(path, task_ref, *, runner=None, fresh=False):
    """Return a held receipt unless the journal is nonterminal AND GitHub is verified OPEN."""
    with journal.connect(path) as conn:
        if terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        row = conn.execute('SELECT github_state,verified_at FROM task_lifecycle WHERE task_ref=?',
                           (task_ref,)).fetchone()
    if fresh or not row or row['verified_at'] is None or time.time() - row['verified_at'] >= VERIFY_TTL:
        verify(path, task_ref, runner)
    with journal.connect(path) as conn:
        if terminal(conn, task_ref):
            return {'status': 'held', 'reason': 'task_terminal', 'task_ref': task_ref}
        row = conn.execute('SELECT github_state FROM task_lifecycle WHERE task_ref=?',
                           (task_ref,)).fetchone()
        if not row or row[0] != 'open':
            return {'status': 'held', 'reason': 'github_unverified', 'task_ref': task_ref}
    return None
