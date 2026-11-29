"""Journal-scoped, deterministic compensation for reviews and worker delivery."""

from functools import partial
import json
import re

from bridge import hapi, journal, message, owner, review, task_lifecycle

PR_LINK = re.compile(r"https://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/pull/([1-9][0-9]*)")


def links(value):
    """Only explicit journal evidence is an association; Issue prose is not."""
    if isinstance(value, str):
        match = PR_LINK.fullmatch(value)
        if match:
            yield match[1], int(match[2])
    elif isinstance(value, dict):
        for item in value.values():
            yield from links(item)
    elif isinstance(value, list):
        for item in value:
            yield from links(item)


def evidence(value):
    return json.loads(value or "[]")


def available(path, task_ref, work_item, slot_role, client, event_id, operation_id=None):
    """Fail closed for holds, active workers, queued input or unknown Owner activity."""
    with journal.connect(path) as conn:
        if not owner.TASK.fullmatch(task_ref):
            return False
        if task_lifecycle.terminal(conn, task_ref) or journal.root_held(conn, task_ref):
            return False
        if conn.execute("SELECT 1 FROM holds WHERE task_ref=? AND held=1 AND work_item_id=?",
                        (task_ref, work_item)).fetchone():
            return False
        repo, number = task_ref.rsplit("#", 1)
        item = conn.execute("SELECT issue_number FROM work_items WHERE task_ref=? AND work_item_id=?",
                            (task_ref, work_item)).fetchone()
        if conn.execute("SELECT 1 FROM stale_issues WHERE repo=? AND issue IN (?,?)",
                        (repo, int(number), item[0] if item else None)).fetchone():
            return False
        if conn.execute("SELECT 1 FROM circuit_breakers WHERE task_ref=? AND tripped_at IS NOT NULL",
                        (task_ref,)).fetchone():
            return False
        if conn.execute("SELECT 1 FROM operations WHERE task_ref=? AND kind IN ('worker','reviewer','tool') "
                        "AND state IN ('intent','spawning','spawn_unknown','delivering','delivery_unknown','running')",
                        (task_ref,)).fetchone():
            return False
        primary = owner._slot(conn, task_ref)
        slot = owner._slot(conn, task_ref, slot_role)
        if primary and primary["status"] == "held":
            return False
        if not slot:
            return True  # A legacy managed operation can still receive a signed reminder.
        if (slot["status"] != "ready" or not slot["current_hapi_session_id"] or
                not slot["current_native_session_id"] or owner._quota_exhausted(conn, slot, slot_role)):
            return False
        pending = [dict(row) for row in conn.execute(
            "SELECT * FROM owner_inputs WHERE task_ref=? AND owner_epoch=? AND slot_role=? "
            "AND state IN ('accepted','held','queued','unknown')",
            (task_ref, slot["owner_epoch"], slot_role))]
        outbox = [row[0] for row in conn.execute(
            "SELECT operation_id FROM worker_outbox WHERE task_ref=? AND slot_role=? "
            "AND owner_epoch=? AND state IN ('queued','unknown') AND operation_id!=?",
            (task_ref, slot_role, slot["owner_epoch"], operation_id or ''))]
        slot = dict(slot)
    client = client or hapi.Client()
    details = client.get(hapi.session_path(slot["current_hapi_session_id"]))
    session = details.get("session", details)
    if not isinstance(session, dict) or session.get("thinking") is not False:
        return False
    # Reconcile queued identities without posting another message. Otherwise two
    # queued results, or a new PR head, could keep each other blocked forever.
    for row in pending:
        if row["source_event_id"] == event_id:
            continue
        if row["state"] not in ('queued', 'unknown'):
            return False
        if owner._deliver_one(path, row, slot, client)["state"] != 'invoked':
            return False
    for ident in outbox:
        if owner.flush_worker(path, ident, client)["status"] != 'invoked':
            return False
    return True


def author_lineages(operations):
    """Join worker attempts only within the same task and work item."""
    by_id = {op['operation_id']: op for op in operations}
    roots = {ident: ident for ident in by_id}

    def root(ident):
        while roots[ident] != ident:
            roots[ident] = roots[roots[ident]]
            ident = roots[ident]
        return ident

    leases = {}
    for op in operations:
        ident = op['operation_id']
        scope = op['task_ref'], op['work_item_id']
        parent = by_id.get(op.get('parent_operation_id'))
        if parent and (parent['task_ref'], parent['work_item_id']) == scope:
            roots[root(ident)] = root(parent['operation_id'])
        if op.get('lease_id'):
            key = (*scope, op['lease_id'])
            previous = leases.setdefault(key, ident)
            roots[root(ident)] = root(previous)
    return {ident: root(ident) for ident in by_id}


def candidates(path, runner, output):
    """Use recorded plans/evidence and exact managed branch associations."""
    found, authors = {}, {}
    with journal.connect(path) as conn:
        plans = [dict(row) for row in conn.execute("SELECT * FROM reviews")]
        operations = [dict(row) for row in conn.execute("SELECT * FROM operations WHERE kind='worker'")]
        leases = [dict(row) for row in conn.execute("SELECT * FROM worktree_leases WHERE actor_kind='worker'")]
    excluded = {(row['repo'], row['pr']) for row in plans if row['state'] in ('merged', 'closed')}
    plans = [row for row in plans if (row['repo'], row['pr']) not in excluded]
    valid_plans = []
    for plan in plans:
        try:
            resolver = json.loads(plan.get('resolver_evidence_json') or '{}')
            if not isinstance(resolver, dict):
                raise ValueError('invalid review resolver evidence')
            ident = resolver.get('review_author_operation_id')
            if ident is not None and (not isinstance(ident, str) or not ident):
                raise ValueError('invalid review author operation')
            plan['author_operation_id'] = ident
            valid_plans.append(plan)
        except (ValueError, TypeError) as exc:
            output.append({'rule': 'review', 'repo': plan['repo'], 'pr': plan['pr'], 'error': str(exc)})
            excluded.add((plan['repo'], plan['pr']))
    plans = valid_plans
    by_id = {row["operation_id"]: row for row in operations}
    lineages = author_lineages(operations)
    for op in operations:
        try:
            for repo, pr in links(evidence(op["evidence_refs"])):
                authors.setdefault((repo, pr), set()).add(op['operation_id'])
        except (ValueError, TypeError):
            output.append({"rule": "review", "operation_id": op["operation_id"], "error": "invalid evidence_refs"})
    registered = {}
    for lease in leases:
        try:
            repo = review.lease_repository(lease)
            op, bound = review.author_binding(path, repo, lease['operation_id'],
                                              {'task_ref': lease['task_ref']})
            if bound['lease_id'] == lease['lease_id']:
                registered.setdefault(repo, []).append((op, lease))
        except Exception as exc:
            output.append({'rule': 'review', 'repo': lease['repo'], 'error': str(exc)})
            continue
    for repo, bindings in sorted(registered.items()):
        try:
            pulls = review.pages(f"repos/{repo}/pulls?state=open&per_page=100", runner=runner)
            for pr in pulls:
                head = pr.get("head") or {}
                if ((head.get("repo") or {}).get("full_name") != repo or
                        ((pr.get('base') or {}).get('repo') or {}).get('full_name') != repo):
                    continue
                for op, lease in bindings:
                    if lease['branch'] == head.get('ref'):
                        authors.setdefault((repo, pr['number']), set()).add(op['operation_id'])
        except Exception as exc:
            output.append({"rule": "review", "repo": repo, "error": str(exc)})
    for plan in plans:
        key = plan["repo"], plan["pr"]
        found[key] = plan
        if plan.get('author_operation_id'):
            authors.setdefault(key, set()).add(plan['author_operation_id'])
    reviewer_ids = {plan["operation_id"] for plan in plans if plan["operation_id"]}
    for key, plan in found.items():
        # Legacy plans did not retain the author ID. Recover an unambiguous
        # association only; the Owner decides when several workers contributed.
        if not authors.get(key) and (plan.get('task_ref') or '').startswith(key[0] + '#'):
            legacy = [op for op in operations if op['task_ref'] == plan['task_ref']
                      and op['operation_id'] not in reviewer_ids
                      and not op['work_item_id'].startswith('review:')]
            authors[key] = {op['operation_id'] for op in legacy}
    bound_authors = {}
    for repo, bindings in registered.items():
        for op, _ in bindings:
            bound_authors.setdefault((repo, lineages[op['operation_id']]), []).append(op)
    for key, identities in authors.items():
        families = {lineages.get(ident, ident) for ident in identities}
        if len(families) != 1:
            found.pop(key, None)
            continue
        bound = bound_authors.get((key[0], next(iter(families))), [])
        if bound:
            # A retry rebinds the lease. Use the current terminal author accepted
            # by review prepare, even when the plan still records an old attempt.
            ident = max(bound, key=lambda op: (op['attempt_no'], op['created_at'],
                                               op['operation_id']))['operation_id']
        elif len(identities) == 1:
            ident = next(iter(identities))
        else:
            found.pop(key, None)
            continue
        op = by_id.get(ident)
        plan = found.get(key, {})
        if not op or plan.get('task_ref', op['task_ref']) != op['task_ref']:
            found.pop(key, None)
            continue
        found[key] = dict(plan, task_ref=op['task_ref'], author_operation_id=ident)
    return {key: value for key, value in found.items()
            if key not in excluded and value.get('author_operation_id')}


def reviews(path, client, runner, closed, plans=None):
    output = []
    for (repo, pr), plan in sorted((candidates(path, runner, output) if plans is None else plans).items()):
        entry = {"rule": "review", "repo": repo, "pr": pr}
        try:
            task_ref = plan.get("task_ref")
            if not task_ref or not owner.TASK.fullmatch(task_ref) or task_ref in closed:
                continue
            if task_lifecycle.gate(path, task_ref, runner=runner):
                continue
            author_id = plan.get("author_operation_id")
            author = journal.operation(path, author_id) if author_id else None
            if author and (author["task_ref"] != task_ref or author["kind"] != "worker"):
                raise ValueError("review author association mismatch")
            role = (author or {}).get("caller_slot_role", "owner")
            item = (author or {}).get("work_item_id", plan.get("work_item_id"))
            with journal.connect(path) as conn:
                if not owner._slot(conn, task_ref, role):
                    continue
            current = review.pr_view(repo, pr, runner=runner)
            if current["state"] != "open" or current["draft"] or not current["head_sha"]:
                continue
            if current['base_repo'] != repo or current['head_repo'] != repo:
                continue
            head = current["head_sha"]
            event_id = f"sweep:review:{repo}:{pr}:{head}"
            if plan.get('reviewed_head') == head and plan.get('operation_id'):
                with journal.connect(path) as conn:
                    if journal.formal_review_outbox(conn, plan['operation_id']):
                        continue  # Its one formal result owns this round's wake.
            if not available(path, task_ref, item, role, client, event_id):
                continue
            if plan.get("reviewed_head") == head:
                if plan.get("state") in ('approved', 'changes_requested', 'merged'):
                    continue
                if plan.get("operation_id"):
                    op = journal.operation(path, plan["operation_id"])
                    if op["state"] in journal.LIVE_STATES:
                        continue
            remote = review.pages(f"repos/{repo}/pulls/{pr}/reviews", runner=runner)
            if any(row.get("commit_id") == head and row.get("state", "").upper() in
                   ('APPROVED', 'CHANGES_REQUESTED') for row in remote):
                continue
            payload = {"repo": repo, "pr": pr, "head_sha": head, "review": plan,
                       "author_operation_id": author_id, "declared_author": plan.get("declared_author"),
                       "author_operation": author}
            text = ("请由当前主 Owner 沿用作者 operation 与 declared_author 发起或推进跨族审阅。"
                    "使用 cocodb-bridge-sa review prepare --repo <repo> --pr <pr> "
                    "--author-operation-id <author_operation_id> --declared-author <declared_author>；"
                    "随后 cocodb-bridge-sa review dispatch --repo <repo> --pr <pr> --contract-revision p9-e1，"
                    "按已有计划继续 await/apply/finish。身份与当前 head：\n") + json.dumps(payload, ensure_ascii=False, sort_keys=True)
            entry.update(owner.sweep_wake(path, task_ref, event_id, text, client or hapi.Client(), role))
            output.append(entry)
        except Exception as exc:
            output.append(dict(entry, error=str(exc)))
    return output


def completion(path, op, client, runner, closed):
    task_ref, operation_id = op["task_ref"], op["operation_id"]
    if task_ref in closed or not owner.TASK.fullmatch(task_ref):
        return None
    with journal.connect(path) as conn:
        if journal.is_review_operation(conn, op):
            return None
        if op['state'] == 'cancelled' and conn.execute('''SELECT 1 FROM context_handoffs
                WHERE (operation_id=? AND status IN ('provisioning','retiring','replaced','finished','needs-human'))
                   OR (successor_operation_id=? AND status='needs-human')''',
                (operation_id, operation_id)).fetchone():
            return None  # The handoff receipt, not a Worker completion wake, owns retirement.
        box = conn.execute("SELECT state FROM worker_outbox WHERE operation_id=?", (operation_id,)).fetchone()
        if box and box[0] == 'stale_evidence':
            return None
    if task_lifecycle.gate(path, task_ref, runner=runner):
        return None
    role = op["caller_slot_role"]
    event = "sweep:completion:" + operation_id
    if not available(path, task_ref, op["work_item_id"], role, client, event, operation_id):
        return None
    with journal.connect(path) as conn:
        if journal.is_review_operation(conn, op):
            return None
        box = conn.execute("SELECT state FROM worker_outbox WHERE operation_id=?", (operation_id,)).fetchone()
        if box and box[0] == 'stale_evidence':
            return None
        missing_outbox = box is None
        item = conn.execute("SELECT issue_number FROM work_items WHERE task_ref=? AND work_item_id=?",
                            (task_ref, op["work_item_id"])).fetchone()
    repo, parent = task_ref.rsplit("#", 1)
    target = item[0] if item and item[0] else int(parent)
    if (f"{repo}#{target}" in closed or
            (target != int(parent) and task_lifecycle.gate(path, f'{repo}#{target}', runner=runner))):
        return None
    entry = {"rule": "completion", "operation_id": operation_id}
    previous_outcome = op['outcome']
    if op["state"] == "completed":
        summary = None
        if op["outcome"] != "result_received" and op["hapi_session_id"]:
            try:
                result = hapi.inspect(path, operation_id, client or hapi.Client())
                if result["completed"]:
                    summary = result["assistant_text"]
            except Exception as exc:
                entry["reconcile_error"] = str(exc)
        op = journal.recover_completed(path, operation_id, summary)
    delivery = owner.flush_worker(path, operation_id, client)
    entry["delivery"] = delivery
    if delivery['status'] in ('stale_evidence', 'held'):
        return entry
    repaired = missing_outbox or op['outcome'] != previous_outcome
    if delivery["status"] == 'absent' or (
            delivery["status"] == 'invoked' and op["outcome"] != 'result_received'):
        text = "执行者已交付，请 Owner 核对结果并收尾：\n" + json.dumps(op, ensure_ascii=False, sort_keys=True)
        entry["owner"] = owner.sweep_wake(path, task_ref, "sweep:completion:" + operation_id, text, client, role)
        repaired = repaired or entry['owner']['status'] not in ('held', 'duplicate')
    body = f"执行记录 `{operation_id}` 已结束，正在补齐结果对账与 Owner 收尾。"
    with journal.connect(path) as conn:
        pending_reminder = conn.execute("SELECT 1 FROM messages_out WHERE op=? AND comment_id IS NULL", (event,)).fetchone()
    if (repaired or pending_reminder) and not message.already_sent(path, repo, target, "control", "discussion", body, event):
        entry["reminder"] = message.send(path, repo, target, "control", "discussion", body, event,
            sender=partial(message.gh_send, runner=runner), runner=runner)
    return entry


def finalize(path, op, client, runner):
    with journal.connect(path) as conn:
        if journal.is_review_operation(conn, op):
            return op, None  # Review-specific collection and wake own this identity.
    if op['state'] in journal.LIVE_STATES:
        if not op['hapi_session_id']:
            return op, None
        client = client or hapi.Client()
        result = hapi.inspect(path, op['operation_id'], client)
        session = client.get(hapi.session_path(op['hapi_session_id'])).get('session') or {}
        op = hapi.finalize_worker_exit(path, op['operation_id'], result, session, expected=op)
    if op['state'] != 'unknown':
        return op, None
    entry = {'rule': 'finalize', 'operation_id': op['operation_id'], 'warning': hapi.alert(op)}
    if owner.TASK.fullmatch(op['task_ref']):
        repo, number = op['task_ref'].rsplit('#', 1)
        event = 'sweep:unknown:' + op['operation_id']
        body = entry['warning']
        if not message.already_sent(path, repo, int(number), 'control', 'discussion', body, event):
            entry['reminder'] = message.send(path, repo, int(number), 'control', 'discussion', body, event,
                sender=partial(message.gh_send, runner=runner), runner=runner)
    return op, entry


def selected_operations(path):
    with journal.connect(path) as conn:
        return [dict(row) for row in conn.execute("""SELECT o.* FROM operations o
            LEFT JOIN worker_outbox w ON w.operation_id=o.operation_id
            WHERE o.kind='worker' AND COALESCE(w.state,'')!='stale_evidence' AND (
                (o.state IN ('intent','spawning','spawn_unknown','delivering','delivery_unknown','running')
                    AND o.hapi_session_id IS NOT NULL) OR o.state='unknown'
                OR (o.state='completed' AND w.operation_id IS NULL)
                OR w.state IN ('pending','queued','unknown','failed')
                OR (o.state='completed' AND COALESCE(o.outcome,'')!='result_received'
                    AND NOT EXISTS (SELECT 1 FROM owner_inputs i
                        WHERE i.source_event_id='sweep:completion:' || o.operation_id
                          AND (i.state IN ('invoked','turn_ended','failed') OR i.owner_epoch != COALESCE(
                            (SELECT owner_epoch FROM owner_slots WHERE task_ref=i.task_ref AND i.slot_role='owner'),
                            (SELECT owner_epoch FROM secondary_owner_slots WHERE task_ref=i.task_ref AND i.slot_role='secondary_owner'), -1))))
                OR EXISTS (SELECT 1 FROM messages_out m
                    WHERE m.op='sweep:completion:' || o.operation_id AND m.comment_id IS NULL))
            ORDER BY o.created_at,o.operation_id""")]


def task_refs(path, operations, plans):
    refs = {op['task_ref'] for op in operations}
    refs.update(plan['task_ref'] for plan in plans.values() if plan.get('task_ref'))
    with journal.connect(path) as conn:
        for op in operations:
            item = conn.execute('SELECT issue_number FROM work_items WHERE task_ref=? AND work_item_id=?',
                                (op['task_ref'], op['work_item_id'])).fetchone()
            if item and item[0]:
                refs.add(op['task_ref'].rsplit('#', 1)[0] + '#' + str(item[0]))
    return {ref for ref in refs if owner.TASK.fullmatch(ref)}


def run(path, runner=None, client=None, closed=(), operations=None, plans=None):
    """Reconcile each recorded PR and operation independently."""
    from bridge import context_handoff
    operations = selected_operations(path) if operations is None else operations
    output = []
    try:
        output.extend(dict(row, rule='context-handoff') for row in context_handoff.sweep(path, client, runner))
    except (hapi.HapiError, OSError, ValueError, journal.sqlite3.Error) as exc:
        context_handoff._warn(None, 'sweep', exc)
        output.append({'rule': 'context-handoff', 'error': type(exc).__name__})
    for op in operations:
        try:
            # The context sweep may have reserved a successor for this exact op.
            op = journal.operation(path, op['operation_id'])
            op, finalized = finalize(path, op, client, runner)
            if finalized:
                output.append(finalized)
            if op['state'] in journal.LIVE_STATES or op['state'] == 'unknown':
                continue
            entry = completion(path, op, client, runner, closed)
            if entry:
                output.append(entry)
        except Exception as exc:
            output.append({"rule": "completion", "operation_id": op["operation_id"], "error": str(exc)})
    output.extend(reviews(path, client, runner, closed, plans))
    return output
