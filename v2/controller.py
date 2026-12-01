"""One mechanical control loop; the Owner decides work and business acceptance."""
import hashlib
import logging
from pathlib import Path, PurePosixPath
import sqlite3
import threading
import time

from .github_sync import GhError, parts, route_event
from .hapi_client import HubError, Reconciler, is_archived, is_idle, metadata
from .reclaim import Kinds, Reclaimer, owned, result
from .store import dumps, issue_key, now_ms

LOG = logging.getLogger(__name__)
HAPI_BACKENDS = frozenset({"agy", "claude", "codex", "dsh"})
RECONCILE_DEADLINE_MS = 15 * 60 * 1000


class Controller:
    def __init__(self, store, hapi, github=None, *, kinds=None, reclaimer=None,
                 clock=now_ms, max_thinking=4, settle_ms=1000, task_root=None):
        if max_thinking < 1:
            raise ValueError("max_thinking must be positive")
        self.store, self.hapi, self.github = store, hapi, github
        self.kinds = kinds or Kinds()
        self.reclaimer = reclaimer or Reclaimer(self.kinds)
        self.clock, self.max_thinking = clock, max_thinking
        self.task_root = Path(task_root).resolve() if task_root else None
        self.reconciler = Reconciler(hapi, settle_ms=settle_ms)
        self.close_hooks = {"post_review": self._post_review, "close_advisor": self._close_advisor}

    def add_task(self, repo, number, *, title="", parent=None, kind=None, metadata=None):
        metadata = dict(metadata or {})
        root = self._task(parent) if parent else None
        if root and root["metadata"].get("task_directory"):
            metadata["task_directory"] = root["metadata"]["task_directory"]
        # Only a directory skeleton, never Owner-authored README/LOG or a second ledger.
        elif self.task_root:
            root_key = parent or issue_key(repo, number)
            root_repo, root_number = root_key.rsplit("#", 1)
            directory = (self.task_root / root_repo / root_number).resolve()
            if not directory.is_relative_to(self.task_root):
                raise ValueError("task directory escapes configured task root")
            (directory / "runs").mkdir(parents=True, exist_ok=True)
            metadata["task_directory"] = str(directory)
        return self.store.add_task(repo, number, title=self.kinds.title(kind, title),
                                   parent=parent, kind=kind, metadata=metadata)

    def dispatch(self, task_id, run_id, prompt, *, spawn=None, resources=None):
        task = self._task(task_id)
        if spawn is not None:
            if self.kinds.get(task["kind"]).get("attach_only"):
                raise ValueError("this kind only attaches a human-created session")
            directory = PurePosixPath(spawn.get("directory", ""))
            if (not spawn.get("machine") or not spawn.get("agent")
                    or not directory.is_absolute() or ".." in directory.parts
                    or str(directory) != spawn.get("directory")
                    or any(key in spawn for key in ("message", "prompt", "text"))):
                raise ValueError("spawn requires a resolved agent, machine and unique absolute directory")
        return self.store.reserve_dispatch(task_id, run_id, prompt, spawn=spawn, resources=resources,
                                           at=self.clock())

    def attach_manual(self, task_id, run_id, session_id, *, resources=None):
        if not self.kinds.get(self._task(task_id)["kind"]).get("attach_only"):
            raise ValueError("attachment requires an attach-only kind")
        session = self.hapi.session(session_id)
        if session["id"] != session_id:
            raise ValueError("HAPI session identity differs")
        meta = metadata(session)
        return self.store.attach(task_id, run_id, session_id, directory=meta.get("path"),
                                 machine_id=meta.get("machineId"), resources=resources)

    def _task(self, task_id):
        task = self.store.task(task_id)
        if not task:
            raise ValueError(f"unknown Issue: {task_id}")
        return task

    def close(self, task_id, *, facts=None, reclaim=False):
        """Request closure. Only the explicit reclaim flag requests resource cleanup."""
        task = self._task(task_id)
        meta = task["metadata"]
        meta["close_facts"] = {**meta.get("close_facts", {}), **(facts or {})}
        if reclaim:
            meta["reclaim_requested"] = True
        return self.store.set_task(task_id, metadata=meta,
                                   state="closed" if task["state"] == "closed" else "closing",
                                   detail="close requested" if task["state"] != "closed" else task["detail"])

    def reclaim(self, task_id):
        task = self._task(task_id)
        if task["state"] != "closed":
            raise ValueError("close the Issue before reclaim (or request close --reclaim)")
        meta = task["metadata"]
        meta["reclaim_requested"] = True
        return self.store.set_task(task_id, metadata=meta, detail="reclaim requested")

    def park(self, task_id):
        task = self._task(task_id)
        if task["state"] not in ("open", "parked"):
            raise ValueError("only open Issues may be parked")
        return self.store.set_task(task_id, state="parked", detail="park requested")

    def status(self, task_id=None):
        tasks = [self._task(task_id)] if task_id else self.store.tasks()
        return {
            "tasks": tasks, "runs": self.store.runs(task_id),
            "children": [task for task in self.store.tasks() if task_id and task["parent_id"] == task_id],
            "events": [event for event in self.store.events()
                       if not task_id or event["task_id"] == task_id],
            "outbound_posts": [post for post in self.store.posts()
                               if not task_id or post["task_id"] == task_id],
        }

    def _resolve_spawn(self, run):
        matches = self.hapi.spawn_matches(run["spawn"])
        expected = (run["evidence"] or {}).get("spawn_session_id")
        if len(matches) > 1 or (len(matches) == 1 and expected and matches[0]["id"] != expected):
            self.store.set_run(run["id"], state="needs-human", detail="spawn directory is ambiguous",
                               evidence={"matches": [row["id"] for row in matches], "spawn_session_id": expected})
            return False
        if not matches:
            self.store.set_run(run["id"], state="spawning" if expected else "needs-human",
                               detail="spawn unconfirmed by directory readback (no retry)")
            return False
        try:
            self.store.bind_session(run["id"], matches[0]["id"])
        except (ValueError, sqlite3.IntegrityError) as exc:
            self.store.set_run(run["id"], state="needs-human", detail=str(exc))
            return False
        return True

    def _advance_run(self, run):
        rid = run["id"]
        task = self._task(run["task_id"])
        if run["state"] == "needs-human":
            return
        if run["state"] == "attached":
            session = self.hapi.session(run["session_id"])
            if owned(run, session) and is_archived(session):
                self.store.set_run(rid, expected="attached", state="settled",
                                   detail="native attached session archived")
            return
        if run["state"] in ("pending", "spawning", "resuming"):
            if task["state"] != "open":
                return
            if run["state"] == "pending" and run["spawn"] is not None and not run["session_id"]:
                if self.hapi.spawn_matches(run["spawn"]):
                    self.store.set_run(rid, state="needs-human", detail="directory already has a session before spawn")
                    return
                if not self.store.set_run(rid, expected="pending", require_open=True,
                                          state="spawning", attempted_at=self.clock()):
                    return
                try:
                    response = self.hapi.spawn(run["spawn"])
                    self.store.set_run(rid, evidence={"spawn_session_id": response.get("sessionId"),
                                                       "spawn_response": response})
                except HubError:
                    LOG.warning("spawn response unconfirmed for %s; reconcile by directory", rid)
                run = self.store.run(rid)
            if run["state"] == "spawning":
                if not self._resolve_spawn(run):
                    return
                run = self.store.run(rid)
            sid = run["session_id"]
            if not sid:
                self.store.set_run(rid, state="needs-human", detail="missing bound session identity")
                return
            session = self.hapi.session(sid)
            origin = self.store.origin(task["id"])
            if not owned(origin, session):
                self.store.set_run(rid, state="needs-human", detail="session ownership changed")
                return
            if session.get("active") is not True:
                if run["state"] == "pending":
                    if not self.store.set_run(rid, expected="pending", require_open=True, state="resuming",
                                              attempted_at=self.clock(), detail="waiting for native resume"):
                        return
                    run = self.store.run(rid)
                if run["state"] == "resuming":
                    resume_error = False
                    try:
                        resumed = self.hapi.resume(sid)
                        if resumed.get("type") != "success" or resumed.get("sessionId") != sid:
                            self.store.set_run(rid, state="needs-human", detail="resume identity unconfirmed",
                                               evidence=resumed)
                            return
                    except HubError:
                        resume_error = True
                        LOG.warning("resume response unconfirmed for %s", rid)
                    session = self.hapi.session(sid)
                    if resume_error and session.get("active") is not True:
                        self.store.set_run(rid, state="needs-human", detail="resume/active identity unconfirmed")
                        return
                if session.get("active") is not True:
                    self.store.set_run(rid, detail="native resume not yet active; no message sent")
                    return
            if run["state"] == "resuming":
                if not self.store.set_run(rid, expected="resuming", require_open=True, state="pending", detail=""):
                    return
            if not is_idle(session):
                self.store.set_run(rid, detail="waiting for previous native turn/background work")
                return
            if sum(row.get("thinking") is True for row in self.hapi.sessions()) >= self.max_thinking:
                self.store.set_run(rid, detail="waiting for static thinking-turn capacity")
                return
            before = self.hapi.message_head(sid)
            if before["pending"]:
                self.store.set_run(rid, detail="waiting for prior native queued inputs")
                return
            readback = self.hapi.session(sid)
            if (not owned(origin, readback) or not is_idle(readback) or readback.get("active") is not True
                    or session.get("thinkingAt") != readback.get("thinkingAt")):
                self.store.set_run(rid, detail="session changed before dispatch")
                return
            if not self.store.set_run(rid, expected="pending", require_open=True, state="sending", before=before,
                                      attempted_at=self.clock(), evidence=None, stable_since=None):
                return
            try:
                self.hapi.send(sid, run["dispatch_local_id"], run["prompt"])
            except HubError:
                LOG.warning("message response unconfirmed for %s; do not replay", rid)
            run = self.store.run(rid)

        if run["state"] in ("sending", "queued", "invoked", "recovering"):
            updates = self.reconciler.observe(run, self.clock(), origin=self.store.origin(task["id"]))
            self.store.set_run(rid, expected=run["state"], **updates)

    def _stop(self, task, origin):
        sid = origin["session_id"]
        if not sid:
            return False
        other = self.store.bound_task(sid)
        if other and other["id"] != task["id"]:
            return False
        session = self.hapi.session(sid)
        if not owned(origin, session):
            return False
        if is_archived(session):
            return True
        if not self.hapi.archive(sid):
            return False
        session = self.hapi.session(sid)
        return owned(origin, session) and is_archived(session)

    def _post_review(self, task, origin, facts):
        if not self.github:
            return False
        post = self.github.post("review-" + origin["id"], task["id"], facts["review_conclusion"],
                                target=facts.get("review_target") or task["parent_id"] or task["id"])
        return post["state"] == "posted"

    def _close_advisor(self, task, origin, facts):
        if not self.github:
            return False
        return self.github.close_advisor(origin["session_id"],
                                         [task["id"], task["parent_id"] or task["id"]])

    def _advance_close(self, task):
        config = self.kinds.get(task["kind"])
        facts = task["metadata"].get("close_facts", {})
        missing = self.kinds.missing(task["kind"], facts)
        if missing:
            self.store.set_task(task["id"], detail="waiting for Owner close facts: " + ", ".join(missing))
            return
        origin = self.store.origin(task["id"])
        if not config.get("archive_on_close") or origin is None:
            if (origin and config.get("explicit_reclaim_only")
                    and not task["metadata"].get("reclaim_requested")):
                self.store.set_run(origin["id"], reclaim_result=result(
                    "retained", "manual session/workspace kept by default"))
            self.store.finish_close(task["id"], stopped=False, at=self.clock())
            return
        if not origin["session_id"]:
            if origin["state"] == "pending" and origin["attempted_at"] is None:
                self.store.finish_close(task["id"], stopped=False, at=self.clock())
            else:
                self.store.set_task(task["id"], detail="spawn identity unresolved; cannot confirm close")
            return
        hook = config.get("close_hook")
        if hook and not self.close_hooks[hook](task, origin, facts):
            self.store.set_task(task["id"], detail="close hook not confirmed")
            return
        if not self._stop(task, origin):
            self.store.set_task(task["id"], detail="archive/actual stop unconfirmed")
            return
        self.store.finish_close(task["id"], stopped=True, at=self.clock())

    def _advance_reclaim(self, task):
        origin = self.store.origin(task["id"])
        if origin is None:
            cleanup = result("retained", "no resources registered")
        elif not origin["session_id"]:
            cleanup = result("retained", "no confirmed session stop; resources preserved")
        elif not origin["stopped_at"] and not self._stop(task, origin):
            self.store.set_task(task["id"], detail="reclaim waiting for confirmed stop")
            return
        else:
            # _stop also confirms an already archived, owned manual attachment.
            # Record its stop only on the explicit reclaim path.
            if not origin["stopped_at"]:
                self.store.set_run(origin["id"], stopped_at=self.clock())
                origin = self.store.run(origin["id"])
            session = self.hapi.session(origin["session_id"])
            # A different live session in this directory defeats exclusive ownership.
            binding = self.store.bound_task(origin["session_id"])
            other = (binding and binding["id"] != task["id"]) or any(
                        row["id"] != origin["session_id"] and not is_archived(row)
                        and metadata(row).get("path") == origin["directory"]
                        and metadata(row).get("machineId") == origin["machine_id"] for row in self.hapi.sessions())
            cleanup = (result("retained", "another session still owns this directory") if other else
                       self.reclaimer.reclaim(task["kind"], origin, session, explicit=True))
        if origin:
            self.store.set_run(origin["id"], reclaim_result=cleanup)
        meta = task["metadata"]
        meta["reclaim_requested"] = False
        self.store.set_task(task["id"], metadata=meta, detail=cleanup["detail"])

    def _advance_park(self, task):
        origin = self.store.origin(task["id"])
        detail = "parked; session retained"
        if origin and origin["session_id"]:
            session = self.hapi.session(origin["session_id"])
            if not owned(origin, session):
                detail = "parked; session ownership unconfirmed"
            else:
                if session.get("active") is True and session.get("thinking") is True:
                    session = self.hapi.abort(origin["session_id"])
                if not is_idle(session) or session.get("active") is False and not is_archived(session):
                    detail = "parked; abort/turn stop unconfirmed"
        self.store.set_task(task["id"], detail=detail)

    def _route(self, event):
        task_id = issue_key(event["repo"], event["number"])
        task = self.store.task(task_id)
        key = hashlib.sha256((task_id + ":" + event["key"]).encode()).hexdigest()[:32]

        def finish(state="done", detail="", associated=None):
            self.store.set_event(event, state=state, detail=detail,
                                 task_id=associated if associated else task_id if self.store.task(task_id) else None)

        existing = self.store.run(key)
        if existing:
            if existing["state"] in ("settled", "closed"):
                state = "done"
            elif existing["state"] == "needs-human":
                state = "needs-human"
            else:
                state = "waiting"
            return finish(state, f"dispatch {existing['state']}: {existing['detail']}", existing["task_id"])

        body = event.get("body") or ""
        comments = self.github.comments(task_id) if task and parts(body)[1] else []
        route = route_event(event, exists=task is not None, comments=comments)
        action = route.action
        if action == "admit":
            self.add_task(event["repo"], event["number"], title=event.get("title", ""),
                          metadata={"admitted_by": event["actor"]})
            return finish(detail="admitted; awaiting resolved v4f Owner dispatch")
        if action == "ignore":
            return finish(detail=route.detail or "ignored")
        if action == "needs-human":
            return finish("needs-human", route.detail)
        if action == "start":
            if task["state"] == "parked":
                self.store.set_task(task_id, state="open", detail="")
            return finish(detail="already admitted; closed generations require explicit new dispatch")
        if action == "status":
            if not self.store.post(key):
                summary = self.status(task_id)
                text = f"Issue {task_id}: {task['state']} {task['detail']}\n"
                text += "\n".join(f"- {r['id']}: {r['state']} {r['detail']}" for r in summary["runs"])
                self.github.post(key, task_id, text)
            return finish()
        if action in ("close", "close-reclaim"):
            if event.get("kind") == "closed" and task["state"] in ("open", "parked"):
                # An observed Issue closure must not cut off an already reserved
                # reply. Explicit Owner close commands keep their stop semantics.
                inflight = {"sending", "queued", "invoked", "recovering"}
                if task["state"] == "open":
                    inflight.update(("pending", "spawning", "resuming"))
                pending = [run for run in self.store.runs(task_id, unsettled=True)
                           if run["state"] in inflight]
                if pending:
                    now = self.clock()
                    oldest = min(run["attempted_at"] or run["created_at"] or now for run in pending)
                    if now - oldest < RECONCILE_DEADLINE_MS:
                        return finish("waiting", "waiting for in-flight reply reconciliation")
                    detail = "closed after reconcile deadline; unsettled: " + ",".join(
                        f"{run['id']}:{run['state']}" for run in pending)
                    self.close(task_id, reclaim=action == "close-reclaim")
                    return finish("needs-human", detail)
            self.close(task_id, reclaim=action == "close-reclaim")
            return finish(detail="close requested")
        if action == "reclaim":
            if task["state"] != "closed":
                return finish("needs-human", "close the Issue first")
            self.reclaim(task_id)
            return finish(detail="reclaim requested")
        if action == "park":
            if task["state"] not in ("open", "parked"):
                return finish("needs-human", "Issue cannot be parked")
            self.park(task_id)
            return finish(detail="park requested")

        target = self._task(task["parent_id"] or task_id)
        prompt = f"GitHub {task_id} {event['key']} from {event['actor']}:\n{body}"
        if action == "advisor-reply":
            meta = route.advisor
            if meta["backend"] not in HAPI_BACKENDS:
                return finish("waiting", "AdvisorBackend route pending: " + dumps(meta))
            advisor = self.store.bound_task(meta["session"])
            if not advisor:
                return finish("waiting", "AdvisorBackend route pending: " + dumps(meta))
            if (self.kinds.get(advisor["kind"]).get("close_hook") != "close_advisor"
                    or advisor["parent_id"] != target["id"]):
                return finish("needs-human", "canonical advisor is not bound to this Owner")
            target = advisor
        elif action == "owner-advisor-new-generation":
            prompt = ("Closed advisor generation: use the recorded topic context and open a new generation; "
                      "do not resume the closed session.\n" + dumps(route.advisor) + "\n" + prompt)
        origin = self.store.origin(target["id"])
        if action == "advisor-reply" and (not origin or origin["session_id"] != route.advisor["session"]):
            return finish("needs-human", "canonical advisor session no longer matches its binding", target["id"])
        if target["state"] == "closed":
            return finish("needs-human", "Owner generation is closed; explicit new dispatch required", target["id"])
        if target["state"] != "open" or not origin or not origin["session_id"]:
            return finish("waiting", "waiting for the existing Owner/advisor binding", target["id"])
        try:
            self.dispatch(target["id"], key, prompt)
        except sqlite3.IntegrityError:
            return finish("waiting", "previous input not yet reconciled", target["id"])
        return finish("waiting", "dispatch reserved", target["id"])

    def tick(self, repos=()):
        """Poll and advance durable intents. Lost edges never prevent REST reconciliation."""
        if self.github:
            for repo in repos:
                try:
                    self.github.poll(repo, self.clock())
                except (GhError, ValueError, KeyError) as exc:
                    LOG.warning("GitHub poll %s: %s", repo, exc)
            for row in self.store.events(pending=True):
                try:
                    self._route(row["payload"])
                except (GhError, ValueError, KeyError, sqlite3.Error, OSError) as exc:
                    LOG.warning("GitHub event %s: %s", row["event_key"], exc)
                    state = "needs-human" if isinstance(exc, (ValueError, KeyError)) else "waiting"
                    try:
                        self.store.set_event(row["payload"], state=state, detail=f"{type(exc).__name__}: {exc}",
                                             task_id=row["task_id"])
                    except sqlite3.Error as ledger_error:
                        LOG.warning("GitHub event %s ledger readback: %s", row["event_key"], ledger_error)
        for task in self.store.tasks():
            try:
                if task["state"] == "closing":
                    self._advance_close(task)
                elif task["state"] == "parked":
                    self._advance_park(task)
                elif task["state"] == "closed" and task["metadata"].get("reclaim_requested"):
                    self._advance_reclaim(task)
            except (HubError, GhError, ValueError, KeyError) as exc:
                self.store.set_task(task["id"], detail=f"readback pending: {exc}")
        for run in self.store.runs(unsettled=True):
            try:
                self._advance_run(run)
                # A long/silent run is an operator warning, never a state transition.
                if self.clock() - run["created_at"] > 60 * 60_000 and run["state"] not in ("needs-human", "attached"):
                    LOG.warning("run %s has been unsettled for over an hour: %s", run["id"], run["state"])
            except (HubError, ValueError, KeyError, TypeError) as exc:
                self.store.set_run(run["id"], detail=f"native readback pending: {exc}", stable_since=None)
        if self.github:
            for post in self.store.posts(pending=True):
                if self._task(post["task_id"])["state"] == "parked" and post["state"] == "pending":
                    continue
                try:
                    self.github.sync_post(post["op"])
                except GhError as exc:
                    LOG.warning("outbound %s: %s", post["op"], exc)

    def loop(self, repos=(), *, interval=5):
        """SSE wakes periodic reconciliation; disconnect/reconnect also wakes it."""
        wake, stop = threading.Event(), threading.Event()

        def listen():
            while not stop.is_set():
                try:
                    for _ in self.hapi.wakes():
                        wake.set()
                        if stop.is_set():
                            return
                except HubError as exc:
                    LOG.warning("SSE: %s; REST polling continues", exc)
                wake.set()
                stop.wait(interval)

        thread = threading.Thread(target=listen, daemon=True, name="hapi-sse")
        thread.start()
        try:
            next_poll = 0
            while True:
                wake.clear()
                now = time.monotonic()
                poll = now >= next_poll
                if poll:
                    next_poll = now + interval
                self.tick(repos if poll else ())
                wake.wait(interval)
        finally:
            stop.set()
