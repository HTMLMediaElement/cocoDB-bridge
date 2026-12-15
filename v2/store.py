"""The one control ledger. A run is one dispatch; its origin owns the session."""
from contextlib import contextmanager
import json
import re
import sqlite3
import time

from .usage import source_body

SCHEMA_VERSION = 1
UNSETTLED = "state NOT IN ('settled','closed')"
# An attachment is reconciled/closed too, but does not consume an input slot.
UNSETTLED_INPUT = "state NOT IN ('attached','settled','closed')"
SCHEMA = f"""
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    repo TEXT NOT NULL,
    number INTEGER NOT NULL,
    title TEXT NOT NULL,
    parent_id TEXT REFERENCES tasks(id),
    kind TEXT,
    origin_id TEXT REFERENCES runs(id),
    state TEXT NOT NULL DEFAULT 'open'
        CHECK (state IN ('open','parked','closing','closed')),
    metadata TEXT NOT NULL DEFAULT '{{}}',
    close_request TEXT,
    detail TEXT NOT NULL DEFAULT '',
    UNIQUE(repo, number)
);
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    origin_id TEXT REFERENCES runs(id),
    session_id TEXT,
    directory TEXT,
    machine_id TEXT,
    spawn TEXT,
    resources TEXT NOT NULL DEFAULT '{{}}',
    dispatch_local_id TEXT,
    prompt TEXT,
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending','spawning','resuming','sending','queued',
                         'invoked','recovering','needs-human','attached','settled','closed')),
    created_at INTEGER NOT NULL,
    attempted_at INTEGER,
    before TEXT,
    evidence TEXT,
    stable_since INTEGER,
    stopped_at INTEGER,
    reclaim_result TEXT,
    detail TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_run_per_task
    ON runs(task_id) WHERE {UNSETTLED_INPUT};
CREATE UNIQUE INDEX IF NOT EXISTS one_live_input_per_session
    ON runs(session_id) WHERE session_id IS NOT NULL AND {UNSETTLED_INPUT};
CREATE UNIQUE INDEX IF NOT EXISTS dispatch_identity
    ON runs(dispatch_local_id) WHERE dispatch_local_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS run_recovery_callbacks ON runs(id)
    WHERE json_extract(evidence,'$.recovered_from_block')=1
       OR json_extract(evidence,'$.writer_release.notify_owner')=1;
CREATE INDEX IF NOT EXISTS task_runs ON runs(task_id);
CREATE INDEX IF NOT EXISTS advancing_runs ON runs(state)
    WHERE state NOT IN ('settled','closed','needs-human');
DROP INDEX IF EXISTS spawn_directory;
CREATE TABLE IF NOT EXISTS github_events (
    repo TEXT NOT NULL,
    event_key TEXT,
    task_id TEXT REFERENCES tasks(id),
    payload TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    detail TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS github_event_identity
    ON github_events(repo, event_key) WHERE event_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS outbound_posts (
    op TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    body TEXT NOT NULL,
    target TEXT NOT NULL,
    comment_id INTEGER,
    state TEXT NOT NULL DEFAULT 'pending',
    detail TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS supplement_after ON kv(json_extract(value,'$.after_run'))
    WHERE key GLOB 'supplement:*';
CREATE INDEX IF NOT EXISTS child_source ON kv(json_extract(value,'$.source_run_id'))
    WHERE key GLOB 'github:child:*';
"""
JSON_FIELDS = {
    "metadata", "spawn", "resources", "before", "evidence",
    "reclaim_result", "payload", "close_request", "reclaim_request", "block",
}


def now_ms():
    return time.time_ns() // 1_000_000


def dumps(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def decode(row):
    if row is None:
        return None
    value = dict(row)
    for key in JSON_FIELDS & value.keys():
        if value[key] is not None:
            value[key] = json.loads(value[key])
    return value


def issue_key(repo, number):
    if (not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo)
            or any(part in (".", "..") for part in repo.split("/")) or int(number) <= 0):
        raise ValueError("expected OWNER/REPO and a positive issue number")
    return f"{repo.lower()}#{int(number)}"


class ActiveWriterError(ValueError):
    """A still-live coder temporarily owns the requested directory."""


def recovery_actions(conn, task_id=None):
    """Possible operator paths. Every side effect still requires fresh native checks."""
    result = {}
    sql = """SELECT r.id,r.origin_id,r.session_id,r.writer_held,r.before IS NOT NULL sent,
                    r.attempted_at, json_extract(o.spawn,'$._advisor.native') native,
                    EXISTS(SELECT 1 FROM kv WHERE key='writer-release:'||r.id) releasing,
                    EXISTS(SELECT 1 FROM kv WHERE key='spawn:'||r.id
                        AND json_type(value,'$.spawn_before_session_ids')='array') snapshot
             FROM runs r JOIN runs o ON o.id=coalesce(r.origin_id,r.id)
             WHERE r.state='needs-human' AND (? IS NULL OR r.task_id=?)"""
    for row in conn.execute(sql, (task_id, task_id)):
        actions = []
        if row["native"] != 0 and not row["releasing"] and row["attempted_at"] is not None:
            if row["session_id"] and row["sent"]:
                actions.append("reconcile-run")
            elif not row["session_id"] and row["snapshot"] and not row["origin_id"]:
                actions.append("reconcile-spawn")
        if row["writer_held"] and row["session_id"] and (not row["origin_id"] or row["sent"]):
            actions.append("release-run")
        result[row["id"]] = actions or ["inspect"]
    return result


class Store:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, timeout=5, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        with self.transaction():
            self.conn.execute(
                "INSERT OR IGNORE INTO kv(key,value) VALUES ('schema_version',?)",
                (dumps(SCHEMA_VERSION),),
            )
            if self.get_kv("schema_version") != SCHEMA_VERSION:
                raise ValueError("unsupported ledger schema version")
            # Additive for live CLI/MCP clients. Absence of a GitHub marker in
            # old metadata is not proof that an Owner authorized an archive.
            if not any(col["name"] == "close_request" for col in self.conn.execute("PRAGMA table_info(tasks)")):
                self.conn.execute("ALTER TABLE tasks ADD COLUMN close_request TEXT")
                self.conn.execute("""
                    UPDATE tasks SET close_request=json_object('source','github','origin_id',origin_id)
                    WHERE state='closing' AND json_extract(metadata,'$.github_close.source')='github-current-issue'
                """)
            if not any(col["name"] == "reclaim_request" for col in self.conn.execute("PRAGMA table_info(tasks)")):
                self.conn.execute("ALTER TABLE tasks ADD COLUMN reclaim_request TEXT")
                self.conn.execute("""UPDATE tasks SET reclaim_request=json_object('origin_id',origin_id),
                    metadata=json_remove(metadata,'$.reclaim_requested')
                    WHERE json_extract(metadata,'$.reclaim_requested')=1""")
            # Keep older, already-running MCP writers inside the same lease protocol.
            columns = {col["name"] for col in self.conn.execute("PRAGMA table_info(runs)")}
            if "writer_held" not in columns:
                self.conn.execute("ALTER TABLE runs ADD COLUMN writer_held INTEGER NOT NULL DEFAULT 0")
                self.conn.execute(f"""UPDATE runs SET writer_held=1 WHERE {UNSETTLED}
                    AND task_id IN (SELECT id FROM tasks WHERE kind='worktree_coder')""")
                self.conn.execute("""CREATE TRIGGER acquire_writer AFTER INSERT ON runs
                    WHEN (SELECT kind FROM tasks WHERE id=NEW.task_id)='worktree_coder'
                    BEGIN UPDATE runs SET writer_held=1 WHERE id=NEW.id; END""")
                self.conn.execute("CREATE INDEX held_writer ON runs(id) WHERE writer_held=1")
            if "block" not in columns:
                self.conn.execute("ALTER TABLE runs ADD COLUMN block TEXT")
                # Do not invent historical onset times or parse old free-form diagnostics.
                self.conn.execute("""UPDATE runs SET block=json_object('reason','legacy','first_at',NULL)
                    WHERE state='needs-human'""")
                self.conn.execute("""CREATE TRIGGER record_block AFTER UPDATE OF state ON runs
                    WHEN NEW.state='needs-human'
                    BEGIN UPDATE runs SET block=json_object(
                      'reason',coalesce(json_extract(NEW.evidence,'$.block_reason'), CASE
                         WHEN NEW.session_id IS NULL AND NEW.spawn IS NOT NULL THEN 'spawn_unconfirmed'
                         WHEN NEW.before IS NULL THEN 'pre_delivery'
                         ELSE 'delivery_unconfirmed' END),
                      'first_at',CASE WHEN OLD.block IS NOT NULL THEN json_extract(OLD.block,'$.first_at')
                                      ELSE CAST(strftime('%s','now') AS INTEGER)*1000 END)
                    WHERE id=NEW.id; END""")
                self.conn.execute("""CREATE TRIGGER resolve_block AFTER UPDATE OF state ON runs
                    WHEN NEW.block IS NOT NULL AND NEW.state IN ('settled','closed') AND OLD.state!=NEW.state
                    BEGIN UPDATE runs SET block=json_set(NEW.block,
                      '$.resolved_at',CAST(strftime('%s','now') AS INTEGER)*1000,
                      '$.resolution',CASE WHEN NEW.state='settled' THEN 'reconciled'
                         WHEN json_extract(NEW.evidence,'$.writer_release') IS NOT NULL THEN 'released'
                         ELSE 'closed' END) WHERE id=NEW.id; END""")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self.conn.close()

    @contextmanager
    def transaction(self):
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.rollback()
            raise
        else:
            self.conn.commit()

    def _one(self, sql, args=()):
        return decode(self.conn.execute(sql, args).fetchone())

    def _all(self, sql, args=()):
        return [decode(row) for row in self.conn.execute(sql, args)]

    def get_kv(self, key, default=None):
        row = self.conn.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def set_kv(self, key, value):
        with self.transaction():
            self.conn.execute(
                "INSERT INTO kv(key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, dumps(value)),
            )

    def child_op(self, op):
        return self.get_kv("github:child:" + op)

    def reserve_child(self, op, request, *, at=None, rejection=None):
        with self.transaction():
            old = self.child_op(op)
            if old and old["state"] != "rejected":
                if old["request"] != request:
                    raise ValueError("child operation id already used for a different request")
                return old
            owner = self.task(request["parent"])
            source = self.conn.execute(
                f"SELECT id FROM runs WHERE task_id=? AND {UNSETTLED_INPUT}", (request["parent"],)
            ).fetchone()
            row = {"op": op, "request": request, "state": "rejected" if rejection else "pending",
                   "source_run_id": source[0] if source else None,
                   "callback_owner_origin_id": owner["origin_id"] if owner else None,
                   "detail": rejection or "",
                   "create_attempted": False, "link_attempted": False,
                   "created_at": now_ms() if at is None else at}
            self.conn.execute("INSERT OR REPLACE INTO kv(key,value) VALUES (?,?)",
                              ("github:child:" + op, dumps(row)))
            return row

    def child_ops(self, *, pending=False):
        where = " AND json_extract(value,'$.state') IN ('pending','waiting')" if pending else ""
        return [json.loads(row[0]) for row in self.conn.execute(
            "SELECT value FROM kv WHERE key GLOB 'github:child:*'" + where + " ORDER BY rowid")]

    def set_child(self, op, **fields):
        with self.transaction():
            row = self.child_op(op)
            row.update(fields)
            self.conn.execute("UPDATE kv SET value=? WHERE key=?", (dumps(row), "github:child:" + op))

    def task(self, task_id):
        return self._one("SELECT * FROM tasks WHERE id=?", (task_id,))

    def tasks(self):
        return self._all("SELECT * FROM tasks ORDER BY rowid")

    def add_task(self, repo, number, *, title="", parent=None, kind=None, metadata=None):
        key = issue_key(repo, number)
        with self.transaction():
            parent_task = self.task(parent) if parent else None
            if parent_task and parent_task["parent_id"] is not None:
                raise ValueError("a child must reference its root Issue")
            if bool(parent) != bool(kind):
                raise ValueError("a child requires a root and a kind; a root has neither")
            self.conn.execute(
                """INSERT OR IGNORE INTO tasks(id,repo,number,title,parent_id,kind,metadata)
                   VALUES (?,?,?,?,?,?,?)""",
                (key, repo.lower(), int(number), title, parent, kind, dumps(metadata or {})),
            )
            task = self.task(key)
            if (task["parent_id"], task["kind"]) != (parent, kind):
                raise ValueError("existing Issue has a different root or kind")
            return task

    def set_task(self, task_id, **fields):
        self._update("tasks", "id", task_id, fields, {"state", "detail", "metadata", "title"})
        return self.task(task_id)

    def patch_metadata(self, task_id, updates, *, expected=None, detail=None):
        """Merge only the caller's fields under the write lock."""
        with self.transaction():
            task = self.task(task_id)
            if expected is not None and (task["origin_id"], task["state"]) != (
                    expected["origin_id"], expected["state"]):
                raise ValueError("Issue generation or state changed")
            self.conn.execute("UPDATE tasks SET metadata=?, detail=coalesce(?,detail) WHERE id=?",
                              (dumps({**task["metadata"], **updates}), detail, task_id))
            return self.task(task_id)

    def request_close(self, observed, *, facts=None, reclaim=False, github_close=None):
        with self.transaction():
            task = self.task(observed["id"])
            if task["origin_id"] != observed["origin_id"]:
                raise ValueError("Issue generation changed during close request")
            if task["close_request"] != observed["close_request"] or task["state"] != observed["state"]:
                raise ValueError("close request changed during readback")
            meta = task["metadata"]
            closed = task["state"] == "closed"
            if github_close is not None:
                if meta.get("github_issue_id") is not None and meta["github_issue_id"] != github_close["issue_id"]:
                    raise ValueError("registered GitHub Issue identity changed")
                meta["github_close"] = github_close
            elif not closed:
                meta.pop("github_close", None)
            meta["close_facts"] = {**meta.get("close_facts", {}), **(facts or {})}
            cleanup = {"origin_id": task["origin_id"]} if reclaim else task["reclaim_request"]
            request = {"source": "github" if github_close else "owner", "origin_id": task["origin_id"]}
            self.conn.execute("UPDATE tasks SET metadata=?,state=?,detail=?,close_request=?,reclaim_request=? WHERE id=?",
                              (dumps(meta), "closed" if closed else "closing",
                               task["detail"] if closed else "close requested",
                               None if closed else dumps(request), dumps(cleanup) if cleanup else None, task["id"]))
            return self.task(task["id"])

    def set_reclaim(self, task, requested, detail):
        with self.transaction():
            current = self.task(task["id"])
            if (current["state"] != "closed" or current["origin_id"] != task["origin_id"]
                    or current["reclaim_request"] != task["reclaim_request"]):
                raise ValueError("reclaim generation or request changed")
            request = dumps({"origin_id": task["origin_id"]}) if requested else None
            self.conn.execute("UPDATE tasks SET reclaim_request=?,detail=? WHERE id=?", (request, detail, task["id"]))
            return self.task(task["id"])

    def close_is_current(self, task):
        current = self.task(task["id"])
        return (current["state"] == "closing" and current["origin_id"] == task["origin_id"]
                and current["close_request"] == task["close_request"]
                and current["reclaim_request"] == task["reclaim_request"]
                and all(current["metadata"].get(field) == task["metadata"].get(field)
                        for field in ("github_close", "close_facts")))

    def defer_close(self, task, reason, detail, now):
        with self.transaction():
            if not self.close_is_current(task):
                return
            request = task["close_request"]
            delay = min(3_600_000, request.get("delay_ms", 0) * 2 or 300_000)
            self.conn.execute("UPDATE tasks SET close_request=?,detail=? WHERE id=?",
                              (dumps({**request, "reason": reason, "delay_ms": delay,
                                      "next_check_at": now + delay}), detail, task["id"]))

    def run(self, run_id):
        return self._one("SELECT * FROM runs WHERE id=?", (run_id,))

    def runs(self, task_id=None, *, unsettled=False):
        clauses, args = [], []
        if task_id is not None:
            clauses.append("task_id=?")
            args.append(task_id)
        if unsettled:
            clauses.append(UNSETTLED)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        return self._all("SELECT * FROM runs" + where + " ORDER BY rowid", args)

    def origin(self, task_id):
        task = self.task(task_id)
        return self.run(task["origin_id"]) if task and task["origin_id"] else None

    def bound_task(self, session_id):
        return self._one(
            """SELECT tasks.* FROM tasks JOIN runs ON runs.id=tasks.origin_id
               WHERE runs.session_id=? AND tasks.state!='closed'""",
            (session_id,),
        )

    def _new_origin(self, task, *, allow_retained=False):
        if task["state"] in ("closing", "parked"):
            raise ValueError("Issue is not open for a new generation")
        if task["origin_id"]:
            old = self.run(task["origin_id"])
            never_started = not old["session_id"] and old["attempted_at"] is None
            if task["state"] != "closed" or not (old["stopped_at"] or never_started or allow_retained):
                raise ValueError("previous generation must be explicitly closed and stopped")
        meta = task["metadata"]
        if task["reclaim_request"]:
            raise ValueError("previous generation has an explicit reclaim pending")
        meta.pop("close_facts", None)
        meta.pop("github_close", None)
        self.conn.execute("UPDATE tasks SET state='open', detail='', close_request=NULL, metadata=? WHERE id=?",
                          (dumps(meta), task["id"]))

    def reserve_dispatch(self, task_id, run_id, prompt, *, spawn=None, resources=None, at=None,
                         max_conversation_turns=None, expected_origin_id=None, supplement=False):
        """Commit a unique input before a side effect. Same key is a readback."""
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,90}", run_id) or not prompt.strip():
            raise ValueError("a dispatch requires a stable run id and nonempty prompt")
        with self.transaction():
            old = self.run(run_id)
            if old:
                if (old["task_id"], old["prompt"], old["spawn"], old["resources"]) != (
                    task_id, prompt, spawn, resources or {},
                ):
                    raise ValueError("run id already used for a different request")
                return old
            task = self.task(task_id)
            if not task:
                raise ValueError("unknown Issue")
            if expected_origin_id is not None and task["origin_id"] != expected_origin_id:
                raise ValueError("session generation changed")
            from .supplements import claim_input
            claim_input(self, task, run_id, prompt, supplement)
            if spawn is not None:
                self._new_origin(task)
                origin, origin_id, session_id = None, None, None
                directory, machine = spawn["directory"], spawn["machine"]
            else:
                if task["state"] != "open" or not task["origin_id"]:
                    raise ValueError("an open Issue with an existing session is required")
                origin_id = task["origin_id"]
                origin = self.run(origin_id)
                if task["kind"] == "worktree_coder" and (origin["stopped_at"] is not None
                        or (origin["evidence"] or {}).get("writer_release")):
                    raise ValueError("released writer requires a new generation")
                session_id = origin["session_id"]
                directory, machine = None, None
                if resources:
                    raise ValueError("resources belong to the session's origin run")
                # Count committed conversation inputs, including the origin, under
                # the same transaction as insertion. Idempotent readback is above.
                if max_conversation_turns is not None:
                    turns = self.conn.execute(
                        "SELECT count(*) FROM runs WHERE id=? OR origin_id=?", (origin_id, origin_id),
                    ).fetchone()[0]
                    if turns >= max_conversation_turns:
                        raise ValueError(f"已达 {max_conversation_turns} 轮对话上限，需换代或结单")
            if task["kind"] == "worktree_coder":
                writer_directory = origin["directory"] if origin else directory
                writer_machine = origin["machine_id"] if origin else machine
                conflict = self._one(
                    """SELECT r.id FROM runs r
                       JOIN runs o ON o.id=COALESCE(r.origin_id,r.id)
                       WHERE r.writer_held=1 AND o.directory=? AND o.machine_id=? LIMIT 1""",
                    (writer_directory, writer_machine))
                if conflict:
                    raise ActiveWriterError(f"active worktree_coder run {conflict['id']} owns directory {writer_directory}")
            self.conn.execute(
                """INSERT INTO runs(id,task_id,origin_id,session_id,directory,machine_id,spawn,resources,
                                    dispatch_local_id,prompt,created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                (run_id, task_id, origin_id, session_id, directory, machine,
                 dumps(spawn) if spawn is not None else None, dumps(resources or {}),
                 f"cocodb-v2-{run_id}", prompt, now_ms() if at is None else at),
            )
            if spawn is not None:
                self.conn.execute("UPDATE tasks SET origin_id=? WHERE id=?", (run_id, task_id))
            return self.run(run_id)

    def begin_spawn(self, run_id, *, at=None):
        """Own only the spawn/claim phase; bound Owners may share a directory.

        HAPI has no spawn correlation field. Serialize this short phase so a
        lost response's session-set difference cannot belong to another run.
        The claim survives restart, including an ambiguous or absent response.
        """
        with self.transaction():
            run = self.run(run_id)
            if not run or run["state"] != "pending" or run["session_id"]:
                return False
            if self.task(run["task_id"])["state"] != "open":
                return False
            conflict = self._one(
                """SELECT id FROM runs WHERE id!=? AND machine_id=? AND directory=?
                   AND spawn IS NOT NULL AND session_id IS NULL AND attempted_at IS NOT NULL
                   AND state NOT IN ('settled','closed') LIMIT 1""",
                (run_id, run["machine_id"], run["directory"]))
            if conflict:
                self.conn.execute("UPDATE runs SET detail=? WHERE id=?",
                                  (f"waiting for spawn claim {conflict['id']}", run_id))
                return False
            self.conn.execute(
                "UPDATE runs SET state='spawning',attempted_at=?,detail='' WHERE id=?",
                (now_ms() if at is None else at, run_id))
            self.conn.execute("INSERT INTO kv(key,value) VALUES (?,?)",
                              ("spawn:" + run_id, dumps({})))
            return True

    def release_spawn(self, run_id, *, detail):
        """Release a failed pre-spawn snapshot read; the native spawn was not sent."""
        with self.transaction():
            run, receipt = self.run(run_id), self.spawn_receipt(run_id)
            if (not run or run["state"] != "spawning" or run["session_id"] is not None
                    or receipt is None
                    or "spawn_before_session_ids" in receipt):
                return False
            self.conn.execute(
                "UPDATE runs SET state='pending',attempted_at=NULL,detail=? WHERE id=?",
                (detail, run_id))
            self.conn.execute("DELETE FROM kv WHERE key=?", ("spawn:" + run_id,))
            return True

    def spawn_receipt(self, run_id):
        return self.get_kv("spawn:" + run_id)

    def set_spawn_receipt(self, run_id, **fields):
        with self.transaction():
            receipt = {**(self.spawn_receipt(run_id) or {}), **fields}
            self.conn.execute("UPDATE kv SET value=? WHERE key=?", (dumps(receipt), "spawn:" + run_id))
            return receipt

    def attach(self, task_id, run_id, session_id, *, directory, machine_id, resources=None):
        """Bind a human-created session; never spawn or deliver a prompt."""
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,90}", run_id):
            raise ValueError("invalid run id")
        with self.transaction():
            task = self.task(task_id)
            if not task:
                raise ValueError("unknown Issue")
            old = self.run(run_id)
            if old:
                if (old["task_id"], old["session_id"], old["dispatch_local_id"], old["resources"]) != (
                    task_id, session_id, None, resources or {},
                ):
                    raise ValueError("run id already used")
                return old
            if self.bound_task(session_id):
                raise ValueError("session is already bound")
            self._new_origin(task, allow_retained=True)
            self.conn.execute(
                """INSERT INTO runs(id,task_id,session_id,directory,machine_id,resources,state,created_at)
                   VALUES (?,?,?,?,?,?,'attached',?)""",
                (run_id, task_id, session_id, directory, machine_id, dumps(resources or {}), now_ms()),
            )
            self.conn.execute("UPDATE tasks SET origin_id=? WHERE id=?", (run_id, task_id))
            return self.run(run_id)

    def bind_session(self, run_id, session_id, *, recovery=None):
        with self.transaction():
            run = self.run(run_id)
            if recovery is not None:
                if (run != recovery or run["state"] != "needs-human" or run["session_id"]
                        or run["before"] is not None or self.task(run["task_id"])["origin_id"] != run_id):
                    raise ValueError("spawn identity or generation changed during recovery")
            elif not run or run["state"] != "spawning":
                raise ValueError("only a preregistered spawn may be bound")
            bound = self.bound_task(session_id)
            if bound and bound["id"] != run["task_id"]:
                raise ValueError("session is bound to another Issue")
            self.conn.execute(
                "UPDATE runs SET session_id=?, state='pending', detail='' WHERE id=?",
                (session_id, run_id),
            )
            return self.run(run_id)

    def set_run(self, run_id, *, expected=None, require_open=False, **fields):
        return self._update(
            "runs", "id", run_id, fields,
            {"state", "attempted_at", "before", "evidence", "stable_since", "dispatch_local_id",
             "stopped_at", "reclaim_result", "detail"},
            expected=expected,
            require_open=require_open,
        )

    def begin_writer_release(self, run, origin, receipt):
        # Stop and reconcile are distinct CLI processes. Never allow a concurrent
        # reconciliation to reopen this session for work while archive is in flight.
        with self.transaction():
            if self.run(run["id"]) != run or self.origin(run["task_id"]) != origin:
                raise ValueError("writer run or origin changed during release")
            parent = self.task(self.task(run["task_id"])["parent_id"])
            receipt = dict(receipt, owner_origin_id=parent["origin_id"])
            self.conn.execute("INSERT OR IGNORE INTO kv(key,value) VALUES (?,?)",
                              ("writer-release:" + run["id"], dumps(receipt)))
            return self.get_kv("writer-release:" + run["id"])

    def finish_writer_release(self, run, origin, receipt):
        """Commit the archive receipt only if the inspected writer still holds this binding."""
        with self.transaction():
            current = self.run(run["id"])
            if current["state"] == "closed" and (current["evidence"] or {}).get("writer_release"):
                return current
            if (current != run or current["state"] != "needs-human"
                    or self.origin(run["task_id"]) != origin):
                raise ValueError("writer run or origin changed during release")
            evidence = {**(run["evidence"] or {}), "writer_release": receipt,
                        "callback_owner_origin_id": receipt["owner_origin_id"]}
            if run["origin_id"]:
                self.conn.execute("UPDATE runs SET stopped_at=? WHERE id=?",
                                  (receipt["archive_confirmed_at"], origin["id"]))
            self.conn.execute(
                "UPDATE runs SET state='closed',writer_held=0,detail=?,evidence=?,stopped_at=? WHERE id=?",
                ("writer abandoned by operator", dumps(evidence), receipt["archive_confirmed_at"], run["id"]))
            self.conn.execute("DELETE FROM kv WHERE key=?", ("writer-release:" + run["id"],))
            return self.run(run["id"])

    def finish_close(self, task_id, *, stopped, at=None, expected=None):
        with self.transaction():
            task = self.task(task_id)
            if not task:
                raise ValueError("unknown Issue")
            if expected is not None and not self.close_is_current(expected):
                return False
            if expected is not None and not task["origin_id"] and task["parent_id"]:
                if any(row.get("child") == task_id or row["request"].get("child") == task_id
                       or row["op"] == task["metadata"].get("child_op")
                       for row in self.child_ops(pending=True)):
                    self.conn.execute("UPDATE tasks SET detail='waiting for child operation' WHERE id=?", (task_id,))
                    return False
            if stopped and task["origin_id"]:
                self.conn.execute(
                    "UPDATE runs SET stopped_at=? WHERE id=?",
                    (now_ms() if at is None else at, task["origin_id"]),
                )
            self.conn.execute(
                f"""UPDATE runs SET state='closed',
                      writer_held=CASE WHEN ? OR (attempted_at IS NULL AND session_id IS NULL)
                                      THEN 0 ELSE writer_held END
                    WHERE task_id=? AND {UNSETTLED}""", (stopped, task_id))
            self.conn.execute("""DELETE FROM kv WHERE key IN (
                SELECT 'writer-release:'||id FROM runs WHERE task_id=? AND state='closed' AND writer_held=0
            )""", (task_id,))
            self.conn.execute("UPDATE tasks SET state='closed', detail='', close_request=NULL WHERE id=?", (task_id,))
            return True

    def record_event(self, event):
        if not event.get("key"):
            raise ValueError("GitHub event has no stable key")
        with self.transaction():
            cursor = self.conn.execute(
                "INSERT OR IGNORE INTO github_events(repo,event_key,payload) VALUES (?,?,?)",
                (event["repo"].lower(), str(event["key"]), dumps(event)),
            )
            return cursor.rowcount == 1

    def events(self, *, pending=False):
        where = " WHERE state IN ('pending','waiting')" if pending else ""
        return self._all("SELECT rowid,* FROM github_events" + where + " ORDER BY rowid")

    def set_event(self, event, *, state, detail="", task_id=None):
        if state not in ("done", "waiting", "needs-human"):
            raise ValueError("unsupported GitHub event state")
        with self.transaction():
            self.conn.execute(
                "UPDATE github_events SET state=?,detail=?,task_id=? WHERE repo=? AND event_key=?",
                (state, detail, task_id, event["repo"].lower(), str(event["key"])),
            )

    def mark_event_acknowledged(self, event):
        with self.transaction():
            row = self._one("SELECT payload FROM github_events WHERE repo=? AND event_key=?",
                            (event["repo"].lower(), str(event["key"])))
            if row is None or row["payload"].get("acknowledged"):
                return
            payload = {**row["payload"], "acknowledged": True}
            self.conn.execute(
                "UPDATE github_events SET payload=? WHERE repo=? AND event_key=?",
                (dumps(payload), event["repo"].lower(), str(event["key"])),
            )

    def post(self, op):
        return self._one("SELECT * FROM outbound_posts WHERE op=?", (op,))

    def posts(self, *, pending=False):
        where = " WHERE state IN ('pending','sending')" if pending else ""
        return self._all("SELECT * FROM outbound_posts" + where + " ORDER BY rowid")

    def reserve_post(self, op, task_id, target, body):
        with self.transaction():
            self.conn.execute(
                "INSERT OR IGNORE INTO outbound_posts(op,task_id,target,body) VALUES (?,?,?,?)",
                (op, task_id, target, body),
            )
            post = self.post(op)
            if (post["task_id"], post["target"], source_body(post["body"], op)) != (task_id, target, body):
                raise ValueError("outbound operation id already used for a different post")
            return post

    def begin_post(self, op, source, body):
        # Claim the pending side effect and freeze the exact fully formatted
        # body in the same transaction, before any GitHub mutation.
        if source_body(body, op) != source:
            raise ValueError("outbound formatting changed the reserved source")
        with self.transaction():
            cursor = self.conn.execute("UPDATE outbound_posts SET state='sending',body=? "
                                       "WHERE op=? AND state='pending' AND body=?", (body, op, source))
            return cursor.rowcount == 1

    def set_post(self, op, *, expected=None, **fields):
        return self._update(
            "outbound_posts", "op", op, fields, {"state", "detail", "comment_id"}, expected=expected,
        )

    def _update(self, table, key, identity, fields, allowed, *, expected=None, require_open=False):
        if not fields or not fields.keys() <= allowed:
            raise ValueError("unsupported ledger update")
        columns = ",".join(f"{field}=?" for field in fields)
        # A successful native settlement confirms quiescence. A generic state
        # change to closed or needs-human alone cannot release an ambiguous writer.
        if table == "runs" and fields.get("state") == "settled":
            columns += ",writer_held=0"
        args = [dumps(value) if field in JSON_FIELDS and value is not None else value
                for field, value in fields.items()] + [identity]
        where = f"{key}=?"
        if expected is not None:
            where += " AND state=?"
            args.append(expected)
            if table == "runs" and expected == "needs-human":
                where += " AND NOT EXISTS(SELECT 1 FROM kv WHERE key='writer-release:' || runs.id)"
        if require_open:
            where += " AND EXISTS (SELECT 1 FROM tasks WHERE tasks.id=runs.task_id AND tasks.state='open')"
        with self.transaction():
            if require_open and fields.get("state") in ("sending", "resuming"):
                from .supplements import still_authorized
                if not still_authorized(self, identity):
                    return False
            cursor = self.conn.execute(f"UPDATE {table} SET {columns} WHERE {where}", args)
            return cursor.rowcount == 1
