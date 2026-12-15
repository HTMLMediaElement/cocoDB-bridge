"""Generation-bound follow-ups. Only the normal run dispatcher sends input."""
import json
import re
import sqlite3

from .store import ActiveWriterError, UNSETTLED_INPUT, dumps, now_ms

PREFIX = "supplement:"
KINDS = {"host_ops", "worktree_coder", "cross_reviewer", "external_comms"}


def _write(store, row):
    store.conn.execute("INSERT OR REPLACE INTO kv(key,value) VALUES (?,?)",
                       (PREFIX + row["run_id"], dumps(row)))


def _after(store, run_id):
    return store.conn.execute(
        """SELECT value FROM kv WHERE key GLOB 'supplement:*'
           AND json_extract(value,'$.after_run')=?
           AND json_extract(value,'$.state') IN ('waiting','reserved')""", (run_id,)).fetchone()


def pending_after(store, run_id):
    return _after(store, run_id) is not None


def reserve(store, task_id, after_run, run_id, prompt, *, supersedes=None, parent=None):
    """Amend an outstanding instruction by replacing only an unsent supplement."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,90}", run_id) or not prompt.strip():
        raise ValueError("supplement requires a stable run id and nonempty prompt")
    request = dict(task_id=task_id, after_run=after_run, run_id=run_id,
                   prompt=prompt, supersedes=supersedes)
    with store.transaction():
        task = store.task(task_id)
        if (not task or task["kind"] not in KINDS or not task["parent_id"]
                or parent is not None and task["parent_id"] != parent):
            raise ValueError("supplement requires a managed worker of this root")
        old = store.get_kv(PREFIX + run_id)
        if old:
            if any(old[k] != v for k, v in request.items()):
                raise ValueError("supplement id already used for a different request")
            return old
        if store.run(run_id):
            raise ValueError("run id already used")
        origin = store.origin(task_id)
        root = store.task(task["parent_id"])
        last = store.conn.execute(
            "SELECT id,state FROM runs WHERE task_id=? ORDER BY rowid DESC LIMIT 1", (task_id,)).fetchone()
        tail = store.get_kv(PREFIX + after_run)
        chained = (tail and tail["state"] == "waiting" and tail["task_id"] == task_id
                   and tail["origin_id"] == task["origin_id"] and tail["owner_origin_id"] == root["origin_id"])
        if (task["state"] != "open" or root["state"] != "open" or not origin
                or origin["stopped_at"] is not None or not last or (last["id"] != after_run and not chained)
                or last["state"] == "closed"):
            raise ValueError("supplement requires the latest live generation and its last run")
        previous = _after(store, after_run)
        if previous or supersedes:
            prior = json.loads(previous[0]) if previous else None
            if (not prior or prior["run_id"] != supersedes or prior["state"] != "waiting"
                    or pending_after(store, supersedes)):
                raise ValueError("supersedes must identify the waiting, unsent supplement")
            _write(store, dict(prior, state="superseded", replaced_by=run_id))
        if task["kind"] == "cross_reviewer" and store.conn.execute("""
                SELECT (SELECT count(*) FROM runs WHERE id=? OR origin_id=?) +
                       (SELECT count(*) FROM kv WHERE key GLOB 'supplement:*'
                         AND json_extract(value,'$.origin_id')=? AND json_extract(value,'$.state')='waiting')
                """, (origin["id"],)*3).fetchone()[0] >= 3:
            raise ValueError("review generation has reached its 3 turn limit")
        source = store.conn.execute(f"SELECT id FROM runs WHERE task_id=? AND {UNSETTLED_INPUT}",
                                    (root["id"],)).fetchone()
        row = dict(request, origin_id=origin["id"], owner_origin_id=root["origin_id"],
                   source_run_id=source[0] if parent and source else None, created_at=now_ms(), state="waiting")
        _write(store, row)
        return row


def claim_input(store, task, run_id, prompt, supplement):
    """Called inside reserve_dispatch's transaction. Roll back with the run on conflict."""
    row = store.get_kv(PREFIX + run_id)
    if not supplement:
        if row:
            raise ValueError("run id reserved by a supplement")
        if task["state"] == "open" and task["kind"] in KINDS and store.conn.execute(
                """SELECT 1 FROM kv WHERE key GLOB 'supplement:*' AND json_extract(value,'$.state')='waiting'
                   AND json_extract(value,'$.origin_id')=?""", (task["origin_id"],)).fetchone():
            raise ValueError("waiting supplement must be dispatched first")
        return
    if (not row or row["state"] != "waiting" or row["task_id"] != task["id"]
            or row["prompt"] != prompt or row["origin_id"] != task["origin_id"]):
        raise ValueError("stale supplement")
    root = store.task(task["parent_id"])
    prior = store.run(row["after_run"])
    if (root["state"] != "open" or root["origin_id"] != row["owner_origin_id"]
            or prior["state"] != "settled" or not prior["session_id"]):
        raise ValueError("supplement predecessor or owner changed")
    _write(store, dict(row, state="reserved"))


def summaries(conn, task_id=None):
    query = """SELECT value FROM kv WHERE key GLOB 'supplement:*'"""
    args = ()
    if task_id:
        query += " AND json_extract(value,'$.task_id')=?"
        args = (task_id,)
    return [{k: v for k, v in json.loads(r[0]).items() if k != "prompt"}
            for r in conn.execute(query + " ORDER BY rowid", args)]


def still_authorized(store, run_id):
    """Recheck at the last transactional boundary before resume or message send."""
    row = store.get_kv(PREFIX + run_id)
    if not row:
        return True
    task = store.task(row["task_id"])
    root = store.task(task["parent_id"])
    if (row["state"] != "reserved" or row["owner_origin_id"] != root["origin_id"]
            or row["origin_id"] != task["origin_id"] or root["state"] == "closed"):
        if store.conn.execute("""UPDATE runs SET state='closed',writer_held=0,detail='supplement generation ended'
                WHERE id=? AND state IN ('pending','resuming') AND before IS NULL""", (run_id,)).rowcount:
            _write(store, dict(row, state="cancelled", detail="generation ended"))
        return False
    return root["state"] == "open"


def advance_supplements(controller):
    store = controller.store
    rows = store.conn.execute("""SELECT value FROM kv WHERE key GLOB 'supplement:*'
        AND json_extract(value,'$.state')='waiting' ORDER BY rowid""").fetchall()
    for item in rows:
        row = json.loads(item[0])
        task = store.task(row["task_id"])
        root = store.task(task["parent_id"])
        prior = store.run(row["after_run"])
        queued = store.get_kv(PREFIX + row["after_run"]) if not prior else None
        if (root["origin_id"] != row["owner_origin_id"] or task["origin_id"] != row["origin_id"]
                or "closed" in (task["state"], root["state"])
                or (prior and prior["state"] == "closed")
                or (not prior and (not queued or queued["state"] != "waiting"))):
            with store.transaction():
                if store.get_kv(PREFIX + row["run_id"]) == row:
                    _write(store, dict(row, state="cancelled", detail="generation ended"))
            continue
        if not prior or root["state"] != "open" or task["state"] != "open" or prior["state"] != "settled":
            continue
        try:
            controller.dispatch(task["id"], row["run_id"], row["prompt"],
                                expected_origin_id=row["origin_id"], supplement=True)
        except (ActiveWriterError, sqlite3.IntegrityError):
            continue  # Another writer has the slot. No delivery was attempted.
        except ValueError as exc:
            with store.transaction():
                if store.get_kv(PREFIX + row["run_id"]) == row:
                    _write(store, dict(row, state="blocked", detail=str(exc)))
