"""One mechanical control loop; the Owner routes and summarizes only."""
from dataclasses import asdict, replace
import hashlib
import json
import logging
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import subprocess
import sys
import threading
import time

from .advisor.base import AdvisorReply, AdvisorTopic, AdvisorUnavailableError, UnconfirmedCloseError
from .advisor.routing import (MANAGED_BACKENDS, NATIVE_AGENTS, external_spawn, make_plan,
                              matches_session, native_answer, native_spec, plan_for, session_for,
                              verified_reply)
from .advisor.selector import NEON_PRIORITY
from .advisor.base import advisor_prompt
from .github_sync import BOT, GhError, advisor_metadata, issue_identity, parts, route_event
from .handoff import notice, reconcile_callbacks, reconcile_delivery
from .hapi_client import HubError, Reconciler, envelope, is_archived, is_idle, metadata, read_mode, runner_owned
from . import labels
from .reclaim import Kinds, Reclaimer, owned, result
from .store import ActiveWriterError, dumps, issue_key, now_ms, recovery_actions
from .supplements import advance_supplements, summaries
from .task_context import inside, root_owner_prompt, sync_packages, task_directory
from .workspace import (DEFAULT_AGENTS_DB, ProjectDirectoryError, directory_error, parse_project_roots,
                        resolve_project_root, validate_directory)

LOG = logging.getLogger(__name__)
HAPI_BACKENDS = frozenset({"agy", "claude", "codex", "dsh", "cursor"})
RECONCILE_DEADLINE_MS = 15 * 60 * 1000
# Label projection is a receipt field, never a reason to hold an Issue open. Three
# attempts ride out a transient failure; after that the error is recorded and the child
# operation finishes, so a permanently impossible attach cannot poll forever.
LABEL_ATTEMPTS = 3
OWNER_RETRIES = 5
OWNER_BACKUP_MODEL = ""
CLOSE_LIFECYCLE_SCRIPT = Path("/home/cclt/ObsNotes/cc_notes/AGENTS/scripts/close_task_lifecycle.py")
TECHNICAL_OWNER_ERRORS = frozenset({"connection_error", "connection_timeout", "timeout", "rate_limit_exceeded",
                                    "server_error", "service_unavailable", "overloaded_error"})


class Controller:
    def __init__(self, store, hapi, github=None, *, kinds=None, reclaimer=None,
                 clock=now_ms, max_child_thinking=3, settle_ms=1000, task_root=None, advisors=None,
                 owner_spawn=None, owner_backup_model=OWNER_BACKUP_MODEL,
                 project_roots=None, project_roots_strict=True, agents_db=DEFAULT_AGENTS_DB,
                 owner_project_cwd=False):
        if max_child_thinking < 1:
            raise ValueError("max_child_thinking must be positive")
        self.store, self.hapi, self.github = store, hapi, github
        self.advisors = advisors
        self.kinds = kinds or Kinds()
        self.reclaimer = reclaimer or Reclaimer(self.kinds)
        self.clock, self.max_child_thinking = clock, max_child_thinking
        self.task_root = Path(task_root).resolve() if task_root else None
        self.owner_spawn = dict(owner_spawn) if owner_spawn is not None else None
        self.project_roots = parse_project_roots(project_roots) if project_roots not in (None, "") else None
        self.project_roots_strict = project_roots_strict
        self.agents_db, self.owner_project_cwd = Path(agents_db).resolve(), owner_project_cwd
        if not isinstance(owner_backup_model, str):
            raise ValueError("Owner backup model must be a resolved model string or empty")
        self.owner_backup_model = owner_backup_model
        if self.owner_spawn is not None and (not self.task_root or not all(
                self.owner_spawn.get(field) for field in ("machine", "agent", "model", "effort"))):
            raise ValueError("automatic Owner requires task root and resolved machine, agent, model and effort")
        self.reconciler = Reconciler(hapi, settle_ms=settle_ms)
        self.close_hooks = {"post_review": self._post_review, "close_advisor": self._close_advisor}

    def add_task(self, repo, number, *, title="", parent=None, kind=None, metadata=None):
        metadata = dict(metadata or {})
        root = self._task(parent) if parent else None
        if root and root["metadata"].get("task_directory"):
            metadata["task_directory"] = root["metadata"]["task_directory"]
        # Only a directory skeleton, never Owner-authored README/LOG or a second ledger.
        elif self.task_root:
            metadata["task_directory"] = str(task_directory(self.task_root, parent or issue_key(repo, number)))
        return self.store.add_task(repo, number, title=self.kinds.title(kind, title),
                                   parent=parent, kind=kind, metadata=metadata)

    def _check_spawn(self, kind, spawn):
        if self.kinds.get(kind).get("attach_only"):
            raise ValueError("this kind only attaches a human-created session")
        error = "spawn requires a resolved agent, machine and canonical absolute directory"
        if not isinstance(spawn, dict) or not isinstance(spawn.get("directory"), str):
            raise ValueError(error)
        directory = PurePosixPath(spawn["directory"])
        if (not spawn.get("machine") or not spawn.get("agent")
                or not directory.is_absolute() or ".." in directory.parts
                or str(directory) != spawn.get("directory")
                or any(key in spawn for key in ("message", "prompt", "text", "_advisor"))):
            raise ValueError(error)
        if "model" in spawn and (not isinstance(spawn["model"], str) or not spawn["model"].strip()):
            raise ValueError("spawn model must be a nonempty string when supplied")
        if spawn["agent"] == "dsh":
            try:
                model = json.loads(spawn.get("model", ""))
            except ValueError as exc:
                raise ValueError("DSH model requires a compact JSON [provider, model] tuple") from exc
            if (not isinstance(model, list) or len(model) != 2
                    or not all(isinstance(value, str) and value.strip() for value in model)
                    or spawn["model"] != json.dumps(model, separators=(",", ":"), ensure_ascii=False)):
                raise ValueError("DSH model requires a compact JSON [provider, model] tuple")
        if self.project_roots_strict:
            validate_directory(kind, spawn, project_roots=self.project_roots, agents_db=self.agents_db)

    def _requires_child_dispatch(self, kind):
        config = self.kinds.get(kind)
        return not config.get("attach_only") and config.get("delegate", True)

    def reserve_child(self, parent, op, kind, *, title=None, body=None, child=None, project_item=None,
                      workspace=None, branch=None, dispatch=None):
        root = self._task(parent)
        if root["parent_id"] or root["state"] != "open" or not kind or self.github is None:
            raise ValueError("child operation requires an open root Issue and a registered kind")
        prefix = self.kinds.get(kind)["prefix"]
        dispatch_spec = None
        refusal = None
        if self._requires_child_dispatch(kind):
            if not isinstance(dispatch, dict) or not set(dispatch) <= {"run_id", "spawn", "prompt", "resources"}:
                raise ValueError("this kind requires atomic child dispatch")
            run_id, spawn = dispatch.get("run_id"), dispatch.get("spawn")
            prompt, resources = dispatch.get("prompt"), dispatch.get("resources")
            if (not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,90}", run_id)
                    or not isinstance(prompt, str) or not prompt.strip()):
                raise ValueError("child dispatch requires a stable run id and nonempty prompt")
            try:
                self._check_spawn(kind, spawn)
            except ProjectDirectoryError as exc:
                refusal = exc
            if resources is not None and not isinstance(resources, dict):
                raise ValueError("child dispatch resources must be an object")
            old = self.store.child_op(op)
            if (old is None or old["state"] == "rejected") and self.store.run(run_id) is not None:
                raise ValueError("run id already used")
            dispatch_spec = {"run_id": run_id, "spawn": spawn, "prompt": prompt}
            if resources:
                dispatch_spec["resources"] = resources
        elif dispatch is not None:
            raise ValueError("this kind does not accept atomic child dispatch")
        record = self.github.reserve_child(op, parent, kind, prefix,
                                         title=self.kinds.title(kind, title) if title else None,
                                         body=body, child=child, project_item=project_item,
                                         workspace=workspace, branch=branch,
                                         dispatch=dispatch_spec, at=self.clock(),
                                         rejection=str(refusal) if refusal else None)
        if refusal and record["state"] == "rejected":
            raise refusal
        return record

    def _advance_child(self, record):
        op, req = record["op"], record["request"]
        parent = self._task(req["parent"])
        if record.get("callback_owner_origin_id") and record["callback_owner_origin_id"] != parent["origin_id"]:
            self.store.set_child(op, state="needs-human", detail="Owner generation changed before child dispatch")
            return
        if parent["state"] != "open":
            self.store.set_child(op, state="waiting", detail="root is not open")
            return
        if not record.get("child") and not record.get("create_attempted") and (spec := req.get("dispatch")):
            try:
                self._check_spawn(req["kind"], spec["spawn"])
            except ProjectDirectoryError as exc:
                self.store.set_child(op, state="rejected", detail=str(exc))
                return
        confirmed = self.github.sync_child(op, now=self.clock())
        if confirmed is None:
            return
        row, parent_labels = confirmed
        key = issue_identity(row)
        repo, number = key.rsplit("#", 1)
        meta = {"github_issue_id": row["id"], "child_op": op}
        if req["project_item"]:
            meta["project_item_id"] = req["project_item"]
        self.add_task(repo, int(number), title=row["title"], parent=req["parent"],
                      kind=req["kind"], metadata=meta)
        self.store.patch_metadata(key, meta)
        self.store.set_child(op, child=key, github_issue_id=row["id"])
        dispatch_error = None
        if spec := req.get("dispatch"):
            try:
                self.dispatch(key, spec["run_id"], spec["prompt"], spawn=spec["spawn"],
                              resources=spec.get("resources"))
            except (ValueError, KeyError, sqlite3.IntegrityError) as exc:
                dispatch_error = exc
        # The confirmed child and its dispatch stand even when label projection fails.
        # A failed attach stays ``waiting`` for the bounded retry; an empty projection
        # is a success, not a pending write.
        previous = record.get("labels") or {}
        tries = int(previous.get("tries") or 0)
        receipt = {"attached": list(previous.get("attached") or []),
                   "skipped": list(previous.get("skipped") or []), "error": "", "tries": tries}
        if (previous.get("error") or not previous) and tries < LABEL_ATTEMPTS:
            try:
                result = self.github.attach_labels(
                    key, labels.compose(req.get("workspace"), req.get("branch"),
                                        self.kinds.label(req["kind"]), parent_labels))
                receipt["attached"] = list(dict.fromkeys(receipt["attached"] + result["attached"]))
                receipt["skipped"] = list(dict.fromkeys(receipt["skipped"] + result["skipped"]))
            except (GhError, ValueError, KeyError) as exc:
                receipt["tries"] = tries + 1
                receipt["created"] = list(dict.fromkeys(
                    list(receipt.get("created") or []) + list(getattr(exc, "created", ()))))
                receipt["error"] = f"{type(exc).__name__}: {exc}"
                LOG.warning("child %s label attach (%d/%d): %s", op, receipt["tries"],
                            LABEL_ATTEMPTS, exc)
        if isinstance(dispatch_error, ActiveWriterError):
            self.store.set_child(op, state="waiting", detail=str(dispatch_error), labels=receipt)
            return
        if dispatch_error is not None:
            self.store.set_child(op, labels=receipt)
            raise dispatch_error
        exhausted = receipt["error"] and receipt["tries"] >= LABEL_ATTEMPTS
        self.store.set_child(op, state="done" if not receipt["error"] or exhausted else "waiting",
                             detail=receipt["error"], labels=receipt)

    def backfill_labels(self, *, apply=False):
        """Attach the labels already-recorded child operations prove, and nothing guessed.

        Only a child operation stores the fields a dimension needs, so this is the only
        historical source that satisfies "a value exists before the label does".
        ``apply=False`` returns the same plan without writing.
        """
        plan = []
        for record in self.store.child_ops():
            req, labels_now = record.get("request") or {}, record.get("labels") or {}
            child = record.get("child")
            if not child or record.get("state") != "done" or labels_now.get("error"):
                continue
            desired = labels.compose(req.get("workspace"), req.get("branch"),
                                     self.kinds.label(req.get("kind")))
            if not desired:
                continue
            plan.append({"child": child, "op": record["op"], "labels": desired})
        if not apply:
            return {"applied": False, "plan": plan}
        applied = []
        for item in plan:
            result = self.github.attach_labels(item["child"], item["labels"])
            applied.append({**item, **result})
        return {"applied": True, "plan": applied}

    def dispatch(self, task_id, run_id, prompt, *, spawn=None, resources=None, _advisor_plan=None,
                 expected_origin_id=None, supplement=False):
        task = self._task(task_id)
        previous = self.store.run(run_id)
        if spawn is not None and (not previous or previous["task_id"] != task_id):
            self._check_spawn(task["kind"], spawn)
        if spawn is not None and task["parent_id"] is None:
            if not prompt.strip():
                raise ValueError("root Owner requires an explicit remit")
            if self.task_root:
                directory = task_directory(self.task_root, task_id)
                current = task["metadata"].get("task_directory")
                if current and Path(current).resolve() != directory:
                    raise ValueError("stored task directory differs from configured root")
                if not current:
                    task = self.store.patch_metadata(task_id, {"task_directory": str(directory)})
            prompt = root_owner_prompt(task, prompt, previous["prompt"] if previous else None)
        if _advisor_plan:
            spawn = {**spawn, "_advisor": _advisor_plan}
        return self.store.reserve_dispatch(task_id, run_id, prompt, spawn=spawn, resources=resources,
                                           at=self.clock(), expected_origin_id=expected_origin_id,
                                           supplement=supplement, max_conversation_turns=(
                                               3 if task["parent_id"] and task["kind"] in
                                               ("advisor", "cross_reviewer") else None))

    def _advisor_task(self, task_id):
        task = self._task(task_id)
        if task["kind"] != "advisor" or not task["parent_id"]:
            raise ValueError("advisor commands require an advisor child Issue")
        return task

    def advisor_start(self, task_id, run_id, topic: AdvisorTopic, *, priority=NEON_PRIORITY,
                      unavailable=(), spawn=None, backup=False):
        task = self._advisor_task(task_id)
        if self._task(task["parent_id"])["state"] != "open":
            raise ValueError("advisor root Owner Issue is not open")
        if not all(value.strip() for value in (topic.subject, topic.context, topic.question)):
            raise ValueError("advisor topic requires a subject, Context Package and question")
        old = self.store.run(run_id)
        if old:
            plan = plan_for(old)
            if (old["task_id"] != task_id or not plan or plan["topic"] != asdict(topic)
                    or (plan["advisor"] == "opus") != backup
                    or (plan["native"] and spawn is not None and native_spec(old["spawn"]) != spawn)):
                raise ValueError("advisor run id already used for a different request")
            return old  # Configuration changes cannot reselect this generation.
        if self.advisors is None:
            raise AdvisorUnavailableError("advisor selector not configured", submitted=False)
        backend = (self.advisors.select_opus() if backup else
                   self.advisors.select_neon(priority=priority, unavailable=unavailable))
        plan = make_plan(backend, topic)
        if plan["native"]:
            if not spawn or spawn.get("agent") != NATIVE_AGENTS.get(plan["backend"]):
                raise ValueError("native advisor requires matching, resolver-supplied spawn parameters")
            return self.dispatch(task_id, run_id, advisor_prompt(topic, topic.question),
                                 spawn=spawn, _advisor_plan=plan)
        return self.store.reserve_dispatch(task_id, run_id, topic.question,
                                           spawn=external_spawn(plan), at=self.clock())

    def advisor_reply(self, task_id, run_id, question, *, expected=None):
        task = self._advisor_task(task_id)
        origin = self.store.origin(task_id)
        if not plan_for(origin) or not origin["session_id"]:
            raise ValueError("advisor generation not bound")
        if expected is not None and not matches_session(origin, expected):
            raise ValueError("canonical advisor/backend/session does not match the binding")
        if (task["state"] != "open" or origin["stopped_at"]
                or self._task(task["parent_id"])["state"] != "open"):
            raise ValueError("closed or parked advisor generation cannot receive a reply")
        if self.advisors is None:
            raise AdvisorUnavailableError("advisor selector not configured", submitted=False)
        backend = self.advisors.for_session(session_for(origin))
        if bool(getattr(backend, "native_runs", False)) != plan_for(origin)["native"]:
            raise AdvisorUnavailableError("advisor transport changed for the bound session", submitted=False)
        prompt = advisor_prompt(None, question) if plan_for(origin)["native"] else question
        return self.store.reserve_dispatch(task_id, run_id, prompt, at=self.clock(), max_conversation_turns=3)

    def advisor_close(self, task_id, handoff_path):
        self._advisor_task(task_id)
        if not handoff_path.strip():
            raise ValueError("Owner must record the advisor handoff before close")
        return self.close(task_id, facts={"handoff_path": handoff_path})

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
        """Request Owner closure with kind gates and optional explicit reclamation."""
        return self.store.request_close(self._task(task_id), facts=facts, reclaim=reclaim)

    def reconcile_issue_close(self, task_id):
        """Reserve closure for one registered Issue after a fresh GitHub readback."""
        task = self._task(task_id)
        snapshot, detail = self.github.closed_issue(task_id)
        if snapshot is None:
            raise ValueError(detail)
        return self._close_from_github(task, snapshot)

    def _close_from_github(self, task, snapshot, *, event_key=None):
        provenance = {"source": "github-current-issue", "issue": task["id"],
                      "issue_id": snapshot["id"], "closed_at": snapshot["closed_at"],
                      "actor": snapshot["closed_by"]["login"], "origin_id": task["origin_id"]}
        previous = task["metadata"].get("github_close") or {}
        if all(previous.get(key) == value for key, value in provenance.items()):
            provenance = previous
        else:
            provenance.update(verified_at=self.clock(), event_key=event_key)
        return self.store.request_close(task, github_close=provenance)

    def reclaim(self, task_id):
        task = self._task(task_id)
        if task["state"] != "closed":
            raise ValueError("close the Issue before reclaim (or request close --reclaim)")
        return self.store.set_reclaim(task, True, "reclaim requested")

    def park(self, task_id):
        task = self._task(task_id)
        if task["state"] not in ("open", "parked"):
            raise ValueError("only open Issues may be parked")
        return self.store.set_task(task_id, state="parked", detail="park requested")

    def status(self, task_id=None):
        tasks = [self._task(task_id)] if task_id else self.store.tasks()
        return {
            "tasks": tasks, "runs": self.store.runs(task_id),
            "supplements": summaries(self.store.conn, task_id),
            "recovery_actions": recovery_actions(self.store.conn, task_id),
            "children": [task for task in self.store.tasks() if task_id and task["parent_id"] == task_id],
            "events": [event for event in self.store.events()
                       if not task_id or event["task_id"] == task_id],
            "outbound_posts": [post for post in self.store.posts()
                               if not task_id or post["task_id"] == task_id],
            "child_operations": [row for row in self.store.child_ops()
                                 if not task_id or row["request"]["parent"] == task_id or row.get("child") == task_id],
        }

    def release_run(self, run_id, reason):
        """Abandon one inactive writer without settling its delivery or closing its Issue."""
        if not reason.strip():
            raise ValueError("release requires a nonempty reason")
        run = self.store.run(run_id)
        if not run:
            raise ValueError("unknown run")
        task = self._task(run["task_id"])
        if task["kind"] != "worktree_coder":
            raise ValueError("release requires a worktree_coder")
        if run["state"] == "closed" and (run["evidence"] or {}).get("writer_release"):
            return run
        if run["state"] != "needs-human":
            raise ValueError("release requires a needs-human run")
        sid = run["session_id"]
        origin = self.store.origin(task["id"])
        if (not sid or not origin or origin["id"] != (run["origin_id"] or run_id)
                or origin["session_id"] != sid or not origin["machine_id"] or not origin["directory"]
                or plan_for(origin) or origin["stopped_at"] is not None
                or run["origin_id"] and (not run["before"] or run["attempted_at"] is None)):
            raise ValueError("release requires a bound native writer origin")
        session = self.hapi.session(sid)
        if not owned(origin, session) or session.get("active") is not False or not is_idle(session):
            raise ValueError("release requires an owned inactive idle session")
        receipt = {
            "reason": reason.strip(), "prior_state": run["state"], "prior_detail": run["detail"],
            "observed_at": self.clock(), "origin_id": origin["id"], "session_id": sid,
            "machine_id": origin["machine_id"], "directory": origin["directory"],
            "notify_owner": True,
            "active": session["active"], "thinking": session["thinking"],
            "backgroundTaskCount": session["backgroundTaskCount"],
            "lifecycleState": metadata(session).get("lifecycleState"),
        }
        receipt = self.store.begin_writer_release(run, origin, receipt)
        if not self._stop(task, origin, session=session):
            raise ValueError("inactive writer archive/actual stop unconfirmed")
        receipt["archive_confirmed_at"] = self.clock()
        return self.store.finish_writer_release(run, origin, receipt)

    def _observe(self, run, origin, *, explicit=False):
        """Carry the original notification binding across paginated or delayed recovery."""
        previous = run.get("evidence") or {}
        recovering = "recovery_owner_origin_id" in previous
        updates = self.reconciler.observe(run, self.clock(), origin=origin,
                                          recover_indeterminate=explicit or recovering)
        if not recovering and not run.get("block") and not (explicit and run["state"] == "needs-human"):
            return updates
        task = self._task(run["task_id"])
        if task["parent_id"] and updates["state"] != "needs-human":
            owner_id = (previous["recovery_owner_origin_id"] if recovering
                        else self._task(task["parent_id"])["origin_id"])
            evidence = updates["evidence"] or {}
            if updates["state"] == "settled":
                evidence.update(recovered_from_block=True, callback_owner_origin_id=owner_id)
            else:
                evidence["recovery_owner_origin_id"] = owner_id
            updates["evidence"] = evidence
        return updates

    def reconcile_run(self, run_id):
        """Read native delivery evidence without replaying input or retrying a provider."""
        run = self.store.run(run_id)
        if run is None:
            raise ValueError("unknown run")
        if run["state"] in ("settled", "closed"):
            return run
        origin = self.store.origin(run["task_id"])
        plan = plan_for(origin)
        if (not run["session_id"] or not run["dispatch_local_id"] or run["attempted_at"] is None
                or not run["before"] or plan and not plan["native"]):
            raise ValueError("run has no native dispatched input to reconcile")
        if self.store.get_kv("writer-release:" + run_id):
            raise ValueError("writer archive pending; retry release-run to confirm stop")
        updates = self._observe(run, origin, explicit=True)
        if (updates["state"] == "invoked" and updates["stable_since"] is not None
                and updates["evidence"].get("ambiguity") is None):
            if not self.store.set_run(run_id, expected=run["state"], **updates):
                return self.store.run(run_id)
            run = {**run, **updates}
            delay = max(0, updates["stable_since"] + self.reconciler.settle_ms - self.clock())
            if delay:
                time.sleep(delay / 1000)
            updates = self._observe(run, origin, explicit=True)
        if updates["state"] == "settled" and plan:
            answer = native_answer(updates["evidence"])
            if answer is None:
                updates.update(state="needs-human", detail="native advisor has no attributable text answer")
            else:
                updates["evidence"]["advisor_reply"] = AdvisorReply(session_for(origin), answer).record()
        self.store.set_run(run_id, expected=run["state"], **updates)
        return self.store.run(run_id)

    def reconcile_spawn(self, run_id, session_id):
        """Bind a late, unique native registration without ever spawning again."""
        run = self.store.run(run_id)
        if not run or not run["spawn"] or run["origin_id"] or run["attempted_at"] is None:
            raise ValueError("expected a preregistered native spawn")
        if run["session_id"] == session_id and session_id:
            return run
        receipt = self.store.spawn_receipt(run_id) or {}
        if (run["session_id"] or run["state"] != "needs-human" or run["before"] is not None
                or not isinstance(receipt.get("spawn_before_session_ids"), list)
                or (receipt.get("spawn_session_id") and receipt["spawn_session_id"] != session_id)):
            raise ValueError("no matching unresolved native spawn")
        matches = self.hapi.spawn_matches(run["spawn"])
        eligible = [row["id"] for row in matches if row["id"] not in receipt["spawn_before_session_ids"]
                    and self.hapi.matches_spawn_identity(row, run["spawn"], run["attempted_at"])]
        if eligible != [session_id]:
            raise ValueError("late spawn must be the only eligible native session")
        return self.store.bind_session(run_id, session_id, recovery=run)

    def _resolve_spawn(self, run):
        matches = self.hapi.spawn_matches(run["spawn"])
        receipt = self.store.spawn_receipt(run["id"])
        attempted_at = run["attempted_at"] if run["attempted_at"] is not None else run["created_at"]
        expired = self.clock() - attempted_at >= RECONCILE_DEADLINE_MS
        if receipt is None or not isinstance(receipt.get("spawn_before_session_ids"), list):
            self.store.set_run(run["id"], expected="spawning",
                               state="needs-human" if expired or receipt is None else "spawning",
                               detail="missing durable pre-spawn session snapshot; no retry")
            return False
        expected, before = receipt.get("spawn_session_id"), receipt["spawn_before_session_ids"]
        candidates = [row for row in matches
                      if row["id"] not in before and (not expected or row["id"] == expected)
                      and self.hapi.matches_spawn_identity(row, run["spawn"], run["attempted_at"])]
        finished = receipt.get("spawn_response_finished") is True
        if len(candidates) > 1 or (expected in before):
            if not finished and not expired:
                return False
            self.store.set_run(run["id"], expected="spawning", state="needs-human", detail="spawn directory is ambiguous",
                               evidence={**receipt, "matches": [row["id"] for row in matches]})
            return False
        if not candidates:
            self.store.set_run(run["id"], expected="spawning",
                               state="needs-human" if expired or (not expected and finished) else "spawning",
                               detail="spawn unconfirmed by identity readback (no retry)")
            return False
        try:
            self.store.bind_session(run["id"], candidates[0]["id"])
        except (ValueError, sqlite3.IntegrityError) as exc:
            self.store.set_run(run["id"], expected="spawning", state="needs-human", detail=str(exc))
            return False
        return True

    def _thinking_children(self):
        slots = {}
        for row in self.hapi.sessions():
            if row.get("thinking") is True:
                task = self.store.bound_task(row["id"])
                if task and task["parent_id"] is not None:
                    slots[row["id"]] = task["id"]
        return slots

    def _owner_failure(self, run, evidence):
        """Only native machine errors; prose and tool-bearing turns cannot authorize replay."""
        def error_data(row):
            body = envelope(row).get("content") or {}
            if not isinstance(body, dict):
                return None
            data = body.get("data") or {}
            if not isinstance(data, dict):
                return None
            if body.get("type") in ("codex", "output") and (data.get("type") == "error" or (data.get("type") == "result" and data.get("is_error") is True)
                    or (data.get("type") == "system" and data.get("subtype") == "api_error")):
                return data
            return None

        if not any(error_data(row) is not None for row in evidence.get("outputs", [])):
            return None
        failures = []
        rows, problem = self.hapi.messages_after(run["session_id"], run["before"])
        if problem:
            return "unknown"
        for row in rows:
            message = envelope(row)
            if message.get("role") not in ("agent", "assistant"):
                continue
            body = message.get("content") or {}
            data = body.get("data") if isinstance(body, dict) else None
            if not isinstance(data, dict):
                failures.append("non-replayable")
                continue
            tag = data.get("type")
            if error_data(row) is not None:
                error = data.get("error") if isinstance(data.get("error"), dict) else data
                code = error.get("code") or error.get("type")
                status = error.get("status") or error.get("status_code")
                technical_status = type(status) is int and (status in (408, 429) or 500 <= status <= 599)
                known = (code in TECHNICAL_OWNER_ERRORS and (status is None or technical_status)) or (
                    code in (None, "error", "system", "result") and technical_status)
                failures.append("technical" if known else "unknown-or-refused")
            elif tag not in ("round-summary", "usage"):
                # Any text, tool event or unrecognized output could mean work happened.
                failures.append("non-replayable")
        return "technical" if failures and all(v == "technical" for v in failures) else "unknown-or-refused"

    def _apply_owner_retry(self, run, task, retry):
        """Resume a durable decision; changing model configuration never re-sends a prompt."""
        rid, sid = run["id"], run["session_id"]
        if task["state"] != "open":
            return
        notice(self.store, self.github, retry["op"], task["id"], task["id"], retry["notice"])
        origin = self.store.origin(task["id"])
        session = self.hapi.session(sid)
        if not owned(origin, session) or not is_idle(session) or session.get("active") is not True:
            self.store.set_run(rid, state="needs-human", detail="Owner retry requires owned active idle session")
            return
        if session.get("model") != retry["model"]:
            if session.get("model") != (origin["spawn"] or {}).get("model"):
                self.store.set_run(rid, state="needs-human", detail="Owner model changed before retry")
                return
            try:
                self.hapi.set_model(sid, retry["model"])
            except HubError:
                # Read back a lost configuration ACK; no prompt is sent on uncertainty.
                pass
            session = self.hapi.session(sid)
            if (session.get("model") != retry["model"] or not owned(origin, session)
                    or not is_idle(session) or session.get("active") is not True):
                self.store.set_run(rid, state="needs-human", detail="Owner backup model switch unconfirmed or refused")
                notice(self.store, self.github, f"sys-owner-stop-{rid}", task["id"], task["id"],
                       "Owner 备用模型切换未获确认，已停止自动重试，请人工查看。")
                return
        self.store.set_run(rid, expected=run["state"], require_open=True, state="pending",
                           dispatch_local_id=retry["next_local_id"], before=None, evidence=None,
                           stable_since=None, attempted_at=None, detail=retry["notice"])

    def _retry_owner(self, run, task, updates):
        origin = self.store.origin(task["id"])
        spec = (origin or {}).get("spawn") or {}
        if task["parent_id"] is not None or spec.get("agent") != "dsh":
            return False
        try:
            model = json.loads(spec.get("model", "null"))
        except (ValueError, TypeError):
            return False
        if not isinstance(model, list) or len(model) != 2 or model[0] != "amdai-deepseek-v4.1-flash":
            return False
        failure = self._owner_failure(run, updates["evidence"])
        if failure is None:
            return False
        rid, sid = run["id"], run["session_id"]
        old = self.store.get_kv("owner-retry:" + rid, {})
        retries = old.get("retries", 0)
        current = self.hapi.session(sid).get("model")
        if failure != "technical" or current != spec["model"] or retries > OWNER_RETRIES:
            updates.update(state="needs-human", detail="Owner failure: unknown/refused/non-replayable or backup failed")
            notice(self.store, self.github, f"sys-owner-stop-{rid}", task["id"], task["id"],
                   "Owner 失败已停靠：拒绝、未知/可能有副作用的错误或备用模型失败，不自动重试或换模型。")
            return False
        retries += 1
        backup = retries > OWNER_RETRIES
        if backup and not self.owner_backup_model:
            updates.update(state="needs-human", detail="Owner retries exhausted; no backup model configured")
            notice(self.store, self.github, f"sys-owner-stop-{rid}", task["id"], task["id"],
                   "Owner 技术失败，5次重试已用尽；未配置备用模型，请人工查看。")
            return False
        tag = "backup" if backup else f"retry-{retries}"
        retry = {"retries": retries, "failed_local_id": run["dispatch_local_id"],
                 "failures": old.get("failures", []) + [{"local_id": run["dispatch_local_id"],
                     "before": run["before"], "invokedAt": updates["evidence"].get("invokedAt"),
                     "message_ids": updates["evidence"].get("message_ids"), "classification": failure}],
                 "next_local_id": f"cocodb-v2-{rid}-{tag}",
                 "model": self.owner_backup_model if backup else spec["model"],
                 "op": f"sys-owner-{rid}-{tag}",
                 "notice": ("Owner flash_amd 技术失败，5次重试已用尽；切换已配置备用模型，继续同一会话。"
                            if backup else f"Owner flash_amd 技术失败，准备确定性重试 {retries}/5；未切换模型。")}
        self.store.set_kv("owner-retry:" + rid, retry)
        self._apply_owner_retry(run, task, retry)
        return True

    def _advance_run(self, run, child_slots):
        rid = run["id"]
        task = self._task(run["task_id"])
        if run["state"] == "needs-human":
            return
        origin = self.store.origin(task["id"])
        retry = self.store.get_kv("owner-retry:" + rid)
        if retry and retry["failed_local_id"] == run["dispatch_local_id"]:
            return self._apply_owner_retry(run, task, retry)
        plan = plan_for(origin)
        if plan and not plan["native"]:
            return self._advance_advisor_run(run, task, origin)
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
                if not self.store.begin_spawn(rid, at=self.clock()):
                    return
                try:
                    before = sorted(row["id"] for row in self.hapi.spawn_matches(run["spawn"]))
                except HubError as exc:
                    self.store.release_spawn(
                        rid, detail=f"pre-spawn session snapshot failed; spawn not sent: {exc}")
                    return
                self.store.set_spawn_receipt(rid, spawn_before_session_ids=before)
                try:
                    spec = native_spec(run["spawn"])
                    if self.kinds.get(task["kind"]).get("access") == "read_only":
                        spec["permissionMode"] = read_mode(spec["agent"])
                    response = self.hapi.spawn(spec)
                    self.store.set_spawn_receipt(rid, spawn_session_id=response.get("sessionId"),
                                                 spawn_response=response, spawn_response_finished=True)
                except HubError:
                    self.store.set_spawn_receipt(rid, spawn_response_finished=True)
                    LOG.warning("spawn response unconfirmed for %s; reconcile by session difference", rid)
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
            if isinstance(run["spawn"], dict) and run["spawn"].get("agent") == "dsh":
                desired_effort = run["spawn"].get("modelReasoningEffort") or run["spawn"].get("effort")
                if isinstance(desired_effort, str) and desired_effort.strip():
                    desired_effort = desired_effort.strip()
                    if session.get("modelReasoningEffort") != desired_effort:
                        try:
                            self.hapi.set_model_reasoning_effort(sid, desired_effort)
                        except HubError as exc:
                            if exc.status == 400:
                                self.store.set_run(rid, state="needs-human",
                                                   detail="native dsh reasoning effort rejected")
                            else:
                                self.store.set_run(rid, detail="waiting to apply native dsh reasoning effort")
                            return
                        session = self.hapi.session(sid)
                        if not owned(origin, session):
                            self.store.set_run(rid, state="needs-human", detail="session ownership changed")
                            return
                        if session.get("active") is not True:
                            self.store.set_run(rid, detail="native resume not yet active; no message sent")
                            return
                        if not is_idle(session):
                            self.store.set_run(rid, detail="waiting for previous native turn/background work")
                            return
            slots = None
            if task["parent_id"] is not None:
                slots = child_slots()
                if slots is None:
                    self.store.set_run(rid, detail="waiting for managed child thinking snapshot")
                    return
                if len(slots) >= self.max_child_thinking:
                    self.store.set_run(rid, detail="waiting for managed child thinking capacity")
                    notice(self.store, self.github, f"sys-queued-{rid}", task["id"], task["id"],
                           f"受管子任务并发已满（{self.max_child_thinking}），排队等待；当前占槽："
                           + ", ".join(sorted(slots.values())) + "。")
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
            if slots is not None:
                # The native thinking bit can lag this tick's send/claim.
                slots[sid] = task["id"]
            try:
                text = run["prompt"]
                if task["kind"] == "external_comms":
                    text = "仅起草文字，直接回复草稿。禁止外发、改文件或代执行。\n" + text
                self.hapi.send(sid, run["dispatch_local_id"], text)
            except HubError:
                LOG.warning("message response unconfirmed for %s; do not replay", rid)
            run = self.store.run(rid)

        if run["state"] in ("sending", "queued", "invoked", "recovering"):
            updates = self._observe(run, self.store.origin(task["id"]))
            if updates["state"] == "settled" and self._retry_owner(run, task, updates):
                return
            if updates["state"] == "settled" and plan:
                answer = native_answer(updates["evidence"])
                if answer is None:
                    updates.update(state="needs-human", detail="native advisor has no attributable text answer")
                else:
                    reply = AdvisorReply(session_for(self.store.origin(task["id"])), answer)
                    updates["evidence"]["advisor_reply"] = reply.record()
            self.store.set_run(rid, expected=run["state"], **updates)

    def _advance_advisor_run(self, run, task, origin):
        """Reuse the run's pending/sending/settled contract for the external transport.

        A provider without a dispatch receipt cannot be replayed after a
        crash. A persisted reply can finish its binding without another send.
        """
        rid, first = run["id"], run["id"] == origin["id"]
        plan = plan_for(origin)
        if run["state"] == "pending" and run["attempted_at"] is None:
            if task["state"] != "open" or self._task(task["parent_id"])["state"] != "open":
                return
            state = "spawning" if first else "sending"
            try:
                if self.advisors is None:
                    raise AdvisorUnavailableError("advisor selector not configured", submitted=False)
                backend = self.advisors.for_identity(plan["advisor"], plan["backend"])
                if getattr(backend, "native_runs", False):
                    raise AdvisorUnavailableError("advisor transport changed", submitted=False)
                if not self.store.set_run(rid, expected="pending", require_open=True, state=state,
                                          attempted_at=self.clock(), evidence=None):
                    return
                reply = (backend.start_topic(AdvisorTopic(**plan["topic"])) if first else
                         backend.reply_topic(session_for(origin), run["prompt"]))
                record = verified_reply(reply.record(), origin, first=first).record()
                self.store.set_run(rid, expected=state, evidence={"advisor_reply": record})
            except AdvisorUnavailableError as exc:
                # A definite pre-send auth/config failure is parked for the
                # Owner, not retried or silently routed to another backend.
                fields = {"state": "needs-human", "detail": f"{exc.code}: {exc}",
                          "evidence": {"advisor_error": exc.code}}
                if first and exc.submitted is False:
                    fields["attempted_at"] = None
                self.store.set_run(rid, **fields)
                return
            except Exception as exc:
                self.store.set_run(rid, state="needs-human",
                                   detail=f"advisor result unconfirmed ({type(exc).__name__}); no replay")
                return
            run = self.store.run(rid)
        record = (run["evidence"] or {}).get("advisor_reply")
        if run["state"] in ("spawning", "sending", "pending") and record:
            try:
                reply = verified_reply(record, origin, first=first)
                if first and not run["session_id"]:
                    meta = asdict(reply.session.metadata)
                    if any(row["id"] != rid and matches_session(row, meta)
                           for row in self.store.runs()):
                        raise ValueError("advisor generation reused an existing session")
                    self.store.bind_session(rid, reply.session.metadata.session)
                    run = self.store.run(rid)
                if run["session_id"] != reply.session.metadata.session:
                    raise ValueError("advisor session identity differs")
                self.store.set_run(rid, expected=run["state"], state="settled",
                                   detail="advisor reply correlated; Owner forwards and summarizes only")
            except (ValueError, KeyError, sqlite3.IntegrityError):
                self.store.set_run(rid, state="needs-human", detail="advisor result binding unconfirmed; no replay")
        elif run["state"] in ("spawning", "sending") or run["attempted_at"] is not None:
            self.store.set_run(rid, state="needs-human", detail="previous advisor result unconfirmed; no replay")

    def _publish_advisor_answers(self, task_id=None):
        if not self.github:
            return
        for run in self.store._all(
                """SELECT r.* FROM runs r JOIN tasks t ON r.task_id=t.id
                   WHERE t.kind='advisor' AND r.state='settled' AND (? IS NULL OR t.id=?)
                   AND NOT EXISTS(SELECT 1 FROM outbound_posts WHERE op='advisor-' || r.id)
                   ORDER BY r.rowid""", (task_id, task_id)):
            record = (run["evidence"] or {}).get("advisor_reply")
            op = "advisor-" + run["id"]
            if run["state"] != "settled" or not record or self.store.post(op):
                continue
            origin = self.store.run(run["origin_id"] or run["id"])
            if not plan_for(origin):
                continue
            reply = verified_reply(record, origin)
            task = self._task(run["task_id"])
            if origin["stopped_at"]:
                reply = replace(reply, session=replace(reply.session,
                                metadata=replace(reply.session.metadata, status="closed")))
            self.github.reserve_post(op, task["id"], reply.to_comment(), target=task["parent_id"] or task["id"])

    def _stop(self, task, origin, *, session=None):
        sid = origin["session_id"]
        if not sid:
            return False
        plan = plan_for(origin)
        if plan and not plan["native"]:
            if origin["stopped_at"]:
                return True  # persisted confirmed provider stop; no resident browser
            if self.advisors is None:
                return False
            session = session_for(origin)
            backend = self.advisors.for_session(session)
            if getattr(backend, "native_runs", False):
                return False
            closed = backend.close_topic(session)
            if closed != replace(session, metadata=replace(session.metadata, status="closed")):
                raise UnconfirmedCloseError("advisor close identity not confirmed")
            self.store.set_run(origin["id"], stopped_at=self.clock())
            return True
        other = self.store.bound_task(sid)
        if other and other["id"] != task["id"]:
            return False
        if session is None:
            session = self.hapi.session(sid)
        if not owned(origin, session):
            return False
        require_receipt = origin.get("spawn") is not None or runner_owned(session)
        if is_archived(session) and (origin["stopped_at"] or not require_receipt):
            return True
        if task["state"] == "closing" and not self.store.close_is_current(task):
            return False
        if not self.hapi.archive(sid, require_receipt=require_receipt):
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
            return bool(plan_for(origin))
        targets = [task["id"], task["parent_id"] or task["id"]]
        if plan_for(origin):
            self._publish_advisor_answers(task["id"])
            # Do not let a pending open reply be published after close.
            for post in self.store.posts():
                if post["task_id"] == task["id"] and post["state"] != "posted":
                    meta = advisor_metadata(post["body"])
                    if meta and matches_session(origin, meta):
                        return False
            # GithubSync's legacy close hook is session-keyed. Verify it will
            # not alter a different managed advisor/backend with the same ID.
            for target in set(targets):
                for comment in self.github.comments(target):
                    if (comment.get("user") or {}).get("login", "").casefold() != BOT.casefold():
                        continue
                    meta = advisor_metadata(comment.get("body") or "")
                    if meta and meta["session"] == origin["session_id"] and not matches_session(origin, meta):
                        return False
        return self.github.close_advisor(origin["session_id"], targets)

    def _vault_close_lifecycle(self, task):
        """Schedule the optional canonical hook once; its outcome cannot hold closure."""
        vault_task = task["metadata"].get("vault_task")
        if (task["parent_id"] or not vault_task or not Path(vault_task).is_absolute()
                or os.getenv("COCODB_CLOSE_LIFECYCLE", "1").lower() in ("0", "false", "no")
                or not CLOSE_LIFECYCLE_SCRIPT.is_file()):
            return
        identity = dumps([task["id"], task["origin_id"], vault_task])
        key = "vault-close:" + hashlib.sha256(identity.encode()).hexdigest()
        if self.store.get_kv(key):
            return
        self.store.set_kv(key, {"attempted_at": self.clock()})

        def invoke():
            try:
                receipt = subprocess.run([sys.executable, str(CLOSE_LIFECYCLE_SCRIPT), vault_task],
                                         capture_output=True, timeout=60, check=False)
                if receipt.returncode:
                    LOG.warning("Vault close lifecycle failed for %s: exit %s", task["id"], receipt.returncode)
            except (OSError, subprocess.SubprocessError) as exc:
                LOG.warning("Vault close lifecycle failed for %s: %s", task["id"], type(exc).__name__)

        try:
            threading.Thread(target=invoke, name="cocodb-vault-close", daemon=True).start()
        except RuntimeError as exc:
            LOG.warning("Vault close lifecycle start failed for %s: %s", task["id"], type(exc).__name__)

    def _finish_close(self, task, *, stopped):
        if self.store.finish_close(task["id"], stopped=stopped, at=self.clock(), expected=task):
            self._vault_close_lifecycle(self._task(task["id"]))

    def _advance_close(self, task):
        request = task["close_request"] or {}
        if request.get("next_check_at", 0) > self.clock():
            return
        external = task["metadata"].get("github_close")
        if (request.get("source") != ("github" if external else "owner")
                or request.get("origin_id") != task["origin_id"]):
            detail = "close source unconfirmed; explicit close or reconcile-issue-close required"
            if task["detail"] != detail and self.store.close_is_current(task):
                self.store.set_task(task["id"], detail=detail)
            return
        config = self.kinds.get(task["kind"])
        origin = self.store.run(task["origin_id"]) if task["origin_id"] else None
        if external:
            snapshot, detail = self.github.closed_issue(task["id"])
            if (snapshot is None or external.get("source") != "github-current-issue"
                    or external.get("issue") != task["id"] or external.get("origin_id") != task["origin_id"]
                    or any(external.get(key) != value for key, value in {
                        "issue_id": snapshot["id"], "closed_at": snapshot["closed_at"],
                        "actor": snapshot["closed_by"]["login"]}.items())):
                self.store.set_task(task["id"], detail=(detail or "GitHub closure changed")
                                    + "; explicit Owner close or reconcile-issue-close required")
                return
        if not self.store.close_is_current(task):
            return
        # finish_close also checks an unbound child's outstanding operations
        # in the same transaction as the terminal transition.
        if origin is None or (not origin["session_id"] and origin["attempted_at"] is None):
            self._finish_close(task, stopped=False)
            return
        if not origin["session_id"]:
            self.store.defer_close(task, "spawn_unconfirmed", "spawn identity unresolved; cannot confirm close",
                                   self.clock())
            return
        facts = task["metadata"].get("close_facts", {})
        missing = [] if external else self.kinds.missing(task["kind"], facts)
        if missing:
            self.store.set_task(task["id"], detail="waiting for Owner close facts: " + ", ".join(missing))
            return
        if not config.get("archive_on_close"):
            if config.get("explicit_reclaim_only") and not task["reclaim_request"]:
                self.store.set_run(origin["id"], reclaim_result=result(
                    "retained", "manual session/workspace kept by default"))
            self._finish_close(task, stopped=False)
            return
        hook = config.get("close_hook")
        # External shutdown carries no business review conclusion to publish.
        # Advisor metadata still requires confirmed backend stop/native archive.
        if hook and hook != "close_advisor" and not external and not self.close_hooks[hook](task, origin, facts):
            self.store.set_task(task["id"], detail="close hook not confirmed")
            return
        if not self._stop(task, origin):
            self.store.set_task(task["id"], detail="archive/actual stop unconfirmed")
            return
        if hook == "close_advisor":
            self.store.set_run(origin["id"], stopped_at=self.clock())
            origin = self.store.run(origin["id"])
            if not self._close_advisor(task, origin, facts):
                self.store.set_task(task["id"], detail="advisor closed-comment readback pending")
                return
        self._finish_close(task, stopped=True)

    def _advance_reclaim(self, task):
        if task["reclaim_request"] != {"origin_id": task["origin_id"]}:
            return
        origin = self.store.origin(task["id"])
        if origin is None:
            cleanup = result("retained", "no resources registered")
        elif not origin["session_id"]:
            cleanup = result("retained", "no confirmed session stop; resources preserved")
        elif plan_for(origin) and not plan_for(origin)["native"]:
            cleanup = result("retained", "external advisor has no registered native worktree to reclaim")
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
        self.store.set_reclaim(task, False, cleanup["detail"])

    def _advance_park(self, task):
        origin = self.store.origin(task["id"])
        detail = "parked; session retained"
        if origin and origin["session_id"] and not (plan_for(origin) and not plan_for(origin)["native"]):
            session = self.hapi.session(origin["session_id"])
            if not owned(origin, session):
                detail = "parked; session ownership unconfirmed"
            else:
                if session.get("active") is True and session.get("thinking") is True:
                    session = self.hapi.abort(origin["session_id"])
                if not is_idle(session) or session.get("active") is False and not is_archived(session):
                    detail = "parked; abort/turn stop unconfirmed"
        self.store.set_task(task["id"], detail=detail)

    def _owner_post_instruction(self, task_id, key, *, target=None, ack=False, reply_only=False):
        if not self.task_root:
            return ""
        def post(op):
            dest = f", target={target!r}" if target and target != task_id else ""
            return f"mcp__cocodb_owner__owner_post(issue={task_id!r}, op='{op}-{key}', body=<正文>{dest})"

        reply = "实质答复由 controller 对账发布，调用 " + post("reply")
        if reply_only:
            return reply
        text = (f"\n\n仅用 MCP：先经 obsidian-mcp-guard 建 Vault task，再 owner_annotate(root={task_id!r}, vault_task=<绝对路径>)。"
                f"子 Issue 原子建派 mcp__cocodb_owner__owner_child_create(parent={task_id!r}, "
                "op=<唯一键>, kind=<worktree_coder|host_ops|cross_reviewer|external_comms>, title, body, run_id, "
                "delegate_result=<mcp__delegate__resolve 原样结果>, machine, directory, prompt)。"
                "external_comms 仅起草，不外发。advisor 先建单再用 owner_advisor；owner_status 查状态。"
                "受管子单补充或纠正只用 owner_supplement(parent,issue,after_run,run_id,prompt)，禁直接 ping_peer。"
                "待发补充可用 supersedes 指明旧补充 ID 整体替换。派单后只发计划，等关联结果回流再答复。")
        if ack:
            text += "\n若需派子单或预计超过 1 分钟，先在 1 分钟内发计划 " + post("ack")
        return text + "\n" + reply

    def _acknowledge(self, event):
        """Mechanical admission receipt: zero-model latency, best effort only."""
        if self.github is None or event.get("acknowledged"):
            return
        raw = event.get("raw") or {}
        comment_id = raw.get("id") if event.get("kind") == "comment" else None
        try:
            self.github.react(issue_key(event["repo"], event["number"]), "eyes",
                              comment_id=comment_id)
        except (GhError, ValueError, KeyError, TypeError) as exc:
            LOG.warning("admission reaction unconfirmed: %s", type(exc).__name__)
        event["acknowledged"] = True
        try:
            self.store.mark_event_acknowledged(event)
        except sqlite3.Error as exc:
            LOG.warning("admission reaction state unconfirmed: %s", type(exc).__name__)

    def _reserve_owner(self, task, event, key):
        task_id = task["id"]
        directory = task_directory(self.task_root, task_id)
        run_dir = inside(directory, directory / "runs" / "owner-1")
        run_dir.mkdir(exist_ok=True)
        snapshot = event.get("issue_snapshot") or {}
        if event["kind"] == "comment" and "body" not in snapshot:
            snapshot = self.github.issue(task_id)
        prompt = (f"GitHub Issue: https://github.com/{event['repo']}/issues/{event['number']}\n"
                  f"标题: {snapshot.get('title', task['title'])}\n"
                  f"正文:\n{snapshot.get('body', event.get('body')) or ''}")
        if event["kind"] == "comment":
            prompt += f"\n\n触发评论 {event['key']} from {event['actor']}:\n{event.get('body') or ''}"
        prompt += self._owner_post_instruction(task_id, key, ack=True)
        spawn = {**self.owner_spawn, "directory": str(run_dir)}
        if self.owner_project_cwd:
            project = resolve_project_root(issue_labels=snapshot.get("labels", ()),
                                           project_roots=self.project_roots, agents_db=self.agents_db)
            if project is None:
                raise directory_error(None, spawn["directory"], [
                    "Issue proj: labels did not resolve a registered project root"],
                    project_roots=self.project_roots, agents_db=self.agents_db)
            spawn = {**spawn, "directory": project}
        return self.dispatch(task_id, key, prompt, spawn=spawn)

    def _route(self, event):
        task_id = issue_key(event["repo"], event["number"])
        task = self.store.task(task_id)
        key = hashlib.sha256((task_id + ":" + event["key"]).encode()).hexdigest()[:32]

        def finish(state="done", detail="", associated=None):
            self.store.set_event(event, state=state, detail=detail,
                                 task_id=associated if associated else task_id if self.store.task(task_id) else None)

        existing = self.store.run(key)
        if existing:
            if existing["state"] == "settled":
                state, detail = reconcile_delivery(self, event, existing, key, task_id)
                return finish(state, detail, existing["task_id"])
            if existing["state"] == "closed":
                state = "done"
            elif existing["state"] == "needs-human":
                state = "needs-human"
            else:
                state = "waiting"
            return finish(state, f"dispatch {existing['state']}: {existing['detail']}", existing["task_id"])

        body = event.get("body") or ""
        # Retry the same admission if interrupted between task and dispatch
        # reservation; never reinterpret other historical Issue create events.
        retry_admission = (self.owner_spawn is not None and task and task["state"] == "open"
                           and not task["origin_id"] and task["metadata"].get("admission_event") == event["key"])
        route = route_event(event, exists=task is not None and not retry_admission)
        if task and route.action in ("owner-followup", "needs-human") and parts(body)[1]:
            route = route_event(event, exists=True, comments=self.github.comments(task_id))
        action = route.action
        if action == "admit":
            task = self.add_task(event["repo"], event["number"], title=event.get("title", ""),
                                 metadata={"admitted_by": event["actor"], "admission_event": event["key"]})
            if self.owner_spawn is None:
                return finish(detail="admitted; awaiting resolved v4f Owner dispatch")
        # Also accept the next authorized comment on an already admitted root
        # that never received its first Owner (no new generation or bulk scan).
        if (action in ("admit", "owner-followup") and self.owner_spawn is not None
                and task["parent_id"] is None and task["state"] == "open"
                and not task["origin_id"] and event.get("issue_state") == "open"):
            self._acknowledge(event)
            try:
                self._reserve_owner(task, event, key)
            except ProjectDirectoryError as exc:
                self.store.set_task(task_id, detail=str(exc))
                notice(self.store, self.github, f"sys-admission-{key}", task_id, task_id,
                       "Owner 尚未启动，请核对项目登记和 Issue 的 proj: 标签。修正后在本 Issue 评论即可重试。")
                return finish("needs-human", str(exc))
            return finish("waiting", "admitted; v4f Owner dispatch reserved")
        if action == "ignore":
            return finish(detail=route.detail or "ignored")
        if action == "needs-human":
            return finish("needs-human", route.detail)
        if action == "close":
            snapshot, detail = self.github.closed_issue(task_id, observed=event)
            if snapshot is None:
                return finish(detail=detail)
            if task["state"] in ("open", "parked"):
                # An observed Issue closure must not cut off an already reserved
                # reply. Explicit CLI close keeps its stop semantics.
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
                    self._close_from_github(task, snapshot, event_key=event["key"])
                    return finish("needs-human", detail)
            self._close_from_github(task, snapshot, event_key=event["key"])
            return finish(detail="close requested")

        target = self._task(task["parent_id"] or task_id)
        prompt = f"GitHub {task_id} {event['key']} from {event['actor']}:\n{body}"
        if action == "advisor-reply":
            meta = route.advisor
            if meta["backend"] in MANAGED_BACKENDS and self.advisors is not None:
                advisor = self.store.bound_task(meta["session"])
                origin = self.store.origin(advisor["id"]) if advisor else None
                if (not advisor or advisor["kind"] != "advisor" or advisor["parent_id"] != target["id"]
                        or not matches_session(origin, meta) or origin["stopped_at"]):
                    return finish("needs-human", "canonical advisor/backend/session does not match this Owner")
                if advisor["state"] != "open" or target["state"] != "open":
                    return finish("waiting", "advisor or Owner is not open", advisor["id"])
                try:
                    self.advisor_reply(advisor["id"], key, route.question, expected=meta)
                except sqlite3.IntegrityError:
                    return finish("waiting", "previous advisor input not yet reconciled", advisor["id"])
                except (AdvisorUnavailableError, ValueError):
                    return finish("needs-human", "configured advisor binding cannot accept the quote", advisor["id"])
                return finish("waiting", "advisor dispatch reserved", advisor["id"])
            if meta["backend"] not in HAPI_BACKENDS:
                if self.advisors is not None:
                    return finish("needs-human", "canonical advisor backend is not configured")
                return finish("waiting", "AdvisorBackend route pending: " + dumps(meta))
            advisor = self.store.bound_task(meta["session"])
            if not advisor:
                return finish("waiting", "AdvisorBackend route pending: " + dumps(meta))
            if (self.kinds.get(advisor["kind"]).get("close_hook") != "close_advisor"
                    or advisor["parent_id"] != target["id"]):
                return finish("needs-human", "canonical advisor is not bound to this Owner")
            target = advisor
        elif action == "owner-advisor-new-generation":
            if route.advisor["backend"] in MANAGED_BACKENDS and self.advisors is not None:
                historical = [origin for origin in self.store.runs()
                              if matches_session(origin, route.advisor) and origin["stopped_at"]
                              and self._task(origin["task_id"])["parent_id"] == target["id"]]
                if not historical:
                    return finish("needs-human", "closed advisor generation has no confirmed stop/binding")
            prompt = ("Closed advisor generation: use the recorded topic context and open a new generation; "
                      "do not resume the closed session.\n" + dumps(route.advisor) + "\n" + prompt)
        origin = self.store.origin(target["id"])
        if action == "advisor-reply" and (not origin or origin["session_id"] != route.advisor["session"]
                or plan_for(origin) or (origin["spawn"] or {}).get("agent") != route.advisor["backend"]):
            return finish("needs-human", "canonical advisor session no longer matches its binding", target["id"])
        if target["state"] == "closed":
            return finish("needs-human", "Owner generation is closed; explicit new dispatch required", target["id"])
        if target["state"] != "open" or not origin or not origin["session_id"]:
            return finish("waiting", "waiting for the existing Owner/advisor binding", target["id"])
        if action in ("owner-followup", "owner-advisor-new-generation"):
            self._acknowledge(event)
            prompt += self._owner_post_instruction(target["id"], key, target=task_id, ack=True)
        try:
            self.dispatch(target["id"], key, prompt)
        except sqlite3.IntegrityError:
            if action in ("owner-followup", "owner-advisor-new-generation"):
                notice(self.store, self.github, f"sys-busy-{key}", target["id"], task_id,
                       "Owner 正在处理上一条输入，本条已排队，结束后自动送达。")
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
        if self.github:
            for record in self.store.child_ops(pending=True):
                try:
                    self._advance_child(record)
                except GhError as exc:
                    self.store.set_child(record["op"], state="waiting", detail=f"child readback pending: {exc}")
                except (ValueError, KeyError, sqlite3.IntegrityError) as exc:
                    self.store.set_child(record["op"], state="needs-human", detail=str(exc))
        for task in self.store._all("""SELECT * FROM tasks WHERE state='parked'
                OR (state='closing' AND coalesce(json_extract(close_request,'$.next_check_at'),0)<=?)
                OR (state='closed' AND (reclaim_request IS NOT NULL OR
                    (parent_id IS NULL AND json_extract(metadata,'$.vault_task') IS NOT NULL)))
                ORDER BY rowid""", (self.clock(),)):
            try:
                if task["state"] == "closing":
                    try:
                        self._advance_close(task)
                    except HubError as exc:
                        if exc.status != 404:
                            raise
                        self.store.defer_close(task, "session_missing", "HAPI 404; actual stop unconfirmed",
                                               self.clock())
                elif task["state"] == "parked":
                    self._advance_park(task)
                elif task["state"] == "closed":
                    self._vault_close_lifecycle(task)
                    if task["reclaim_request"]:
                        self._advance_reclaim(task)
            except (HubError, GhError, ValueError, KeyError, AdvisorUnavailableError) as exc:
                self.store.set_task(task["id"], detail=f"readback pending: {exc}")
        advance_supplements(self)
        reconcile_callbacks(self)
        runs = self.store._all("SELECT * FROM runs WHERE state NOT IN ('settled','closed','needs-human') ORDER BY rowid")
        root_starts = {run["task_id"] for run in runs if run["state"] == "pending" and run["spawn"]
                       and self._task(run["task_id"])["parent_id"] is None}
        context_ready = (sync_packages(self.store, self.github, self.task_root, only_roots=root_starts)
                         if self.task_root and self.github and root_starts else None)
        # One lazy capacity snapshot per tick; spawn/reclaim keep their native readbacks.
        slots, sampled = None, False

        def child_slots():
            nonlocal slots, sampled
            if not sampled:
                sampled = True
                slots = self._thinking_children()
            return slots

        for run in runs:
            try:
                if (context_ready is not None and run["task_id"] in root_starts
                        and run["task_id"] not in context_ready):
                    self.store.set_run(run["id"], detail="waiting for root Context Package")
                    continue
                self._advance_run(run, child_slots)
                # A long/silent run is an operator warning, never a state transition.
                if self.clock() - run["created_at"] > 60 * 60_000 and run["state"] != "attached":
                    key = "warned:" + run["id"]
                    last = self.store.get_kv(key, {})
                    if last.get("state") != run["state"] or self.clock() - last["at"] >= 3_600_000:
                        LOG.warning("run %s has been unsettled for over an hour: %s", run["id"], run["state"])
                        self.store.set_kv(key, {"state": run["state"], "at": self.clock()})
            except (HubError, ValueError, KeyError, TypeError) as exc:
                self.store.set_run(run["id"], detail=f"native readback pending: {exc}", stable_since=None)
        if self.github:
            try:
                self._publish_advisor_answers()
            except (GhError, ValueError, KeyError, sqlite3.Error) as exc:
                LOG.warning("advisor reply publication pending: %s", type(exc).__name__)
            for post in self.store.posts(pending=True):
                if self._task(post["task_id"])["state"] == "parked" and post["state"] == "pending":
                    continue
                try:
                    self.github.sync_post(post["op"])
                except GhError as exc:
                    LOG.warning("outbound %s: %s", post["op"], exc)
        if self.task_root and self.github:
            # data_version covers writes by CLI/MCP, total_changes our own. Sample
            # before projection so a concurrent change always invalidates this pass.
            conn = self.store.conn
            stamp = (conn.total_changes, conn.execute("PRAGMA data_version").fetchone()[0], self.task_root)
            if (self.github.snapshot_dirty or self.github.snapshot_cold or stamp != getattr(self, "_projected", None)
                    or self.clock() >= self._project_again):
                ready = sync_packages(self.store, self.github, self.task_root, cold_limit=2)
                roots = conn.execute("SELECT count(*) FROM tasks WHERE parent_id IS NULL").fetchone()[0]
                self._projected = stamp if len(ready) == roots else None
                self._project_again = self.clock() + 60_000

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
