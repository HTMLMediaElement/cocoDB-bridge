"""Mechanical root-task package; the Owner records progress, routes and summarizes only."""
from collections import defaultdict
from itertools import islice
import json
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from .advisor.routing import plan_for
from .github_sync import GhError, issue_identity
from .store import issue_key
from .supplements import summaries

LOG = logging.getLogger(__name__)
OWNER_PROMPT = Path(__file__).with_name("prompts") / "v4f_owner.md"
OWNER_REMIT = "\n\nOwner remit:\n"


def inside(root, path):
    resolved = path.resolve()
    if not resolved.is_relative_to(root) or resolved != path.absolute():
        raise ValueError("task context path escapes or aliases its configured location")
    return resolved


def task_directory(root, task_id):
    repo, number = task_id.rsplit("#", 1)
    issue_key(repo, number)
    directory = inside(root, root / repo / number)
    for name in ("runs", "raw"):
        inside(directory, directory / name).mkdir(parents=True, exist_ok=True)
    return directory


def root_owner_prompt(task, remit, previous=None):
    # Repeated reservations read back the exact already-recorded prompt,
    # including across a task-directory or template update.
    if previous is not None:
        header, separator, stored_remit = previous.partition(OWNER_REMIT)
        if previous == remit or (separator and stored_remit == remit
                                  and f"\n\nRoot Issue: {task['id']}\nContext Package: " in header):
            return previous
    directory = task["metadata"].get("task_directory")
    context = str(Path(directory) / "context.json") if directory else "Owner-supplied Context Package"
    return (OWNER_PROMPT.read_text(encoding="utf-8").rstrip()
            + "\n受管子会话只通过 owner_supplement 补充或纠正指令，禁用 ping_peer。"
              "等待已派工作回流后汇总，技术结论由受派执行者或审阅者给出。"
            + f"\n\nRoot Issue: {task['id']}\nContext Package: {context}" + OWNER_REMIT + remit)


def read_json(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def write_json(path, value):
    content = json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    if path.exists() and path.read_text(encoding="utf-8") == content:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = None
    try:
        with NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as out:
            tmp = Path(out.name)
            out.write(content)
        os.replace(tmp, path)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def _snapshot_pointer(github, directory, key, event_key):
    repo, number = key.rsplit("#", 1)
    path = inside(directory, directory / "raw" / repo / (number + ".json"))
    previous = read_json(path)
    try:
        valid = (isinstance(previous, dict) and isinstance(previous.get("issue"), dict)
                 and issue_identity(previous["issue"]) == key and isinstance(previous.get("comments"), list))
    except (ValueError, KeyError):
        valid = False
    if (key not in github.snapshot_cold and not valid) or (valid and previous.get("event_key") != event_key):
        github.snapshot_dirty.add(key)
    refresh = key in github.snapshot_dirty or key in github.snapshot_cold
    pointer = {"path": str(path.relative_to(directory)) if valid else None,
               "status": "pending" if refresh else "ready",
               "event_key": previous.get("event_key") if valid else None}
    return path, pointer, refresh


def sync_packages(store, github, task_root, *, only_roots=None, cold_limit=None):
    # Failed historical reads rotate to the back. A dirty observation or initial
    # Owner preflight always bypasses the historical budget.
    batch = list(islice(github.snapshot_cold, cold_limit)) if cold_limit is not None else None
    for key in batch or ():
        github.snapshot_cold[key] = github.snapshot_cold.pop(key)
    tasks = store.tasks()
    ready = set()
    children, operations, runs, supplements = (defaultdict(list) for _ in range(4))
    for task in tasks:
        children[task["parent_id"]].append(task)
    for row in store.child_ops():
        request = row.get("request")
        if isinstance(request, dict) and isinstance(request.get("parent"), str) and row.get("op"):
            operations[request["parent"]].append({k: row.get(k) for k in ("op", "state", "child", "detail")})
    for row in summaries(store.conn):
        supplements[row["task_id"]].append(row)
    for row in store._all("""SELECT task_id,id,state,session_id,origin_id,detail,block,writer_held
                             FROM runs ORDER BY rowid"""):
        runs[row.pop("task_id")].append(row)
    last_event = {issue_key(repo, number): event for repo, number, event in store.conn.execute(
        "SELECT repo,json_extract(payload,'$.number'),event_key FROM github_events ORDER BY rowid")}
    for root in children[None]:
        if only_roots is not None and root["id"] not in only_roots:
            continue
        try:
            directory = task_directory(task_root, root["id"])
            entries, refreshes = [], []
            for task in (root, *children[root["id"]]):
                meta = task["metadata"]
                current = meta.get("task_directory")
                if current and Path(current).resolve() != directory:
                    raise ValueError("stored task directory differs from configured root")
                if not current:
                    store.patch_metadata(task["id"], {"task_directory": str(directory)})
                entry = {key: task[key] for key in ("id", "parent_id", "kind", "title", "state", "detail", "origin_id")}
                entry["project_item_id"] = meta.get("project_item_id")
                entry["github_close"] = meta.get("github_close")
                event_key = last_event.get(task["id"])
                path, entry["snapshot"], refresh = _snapshot_pointer(github, directory, task["id"], event_key)
                if refresh and (batch is None or task["id"] in batch or task["id"] in github.snapshot_dirty):
                    refreshes.append((task["id"], path, entry, event_key))
                entry["runs"] = runs[task["id"]]
                if supplements[task["id"]]:
                    entry["supplements"] = supplements[task["id"]]
                origin = store.origin(task["id"]) if task["kind"] == "advisor" else None
                plan = plan_for(origin)
                if plan:
                    entry["advisor"] = {"advisor": plan["advisor"], "backend": plan["backend"],
                                        "session": origin["session_id"], "stopped": origin["stopped_at"] is not None,
                                        "handoff_path": (meta.get("close_facts") or {}).get("handoff_path")}
                entries.append(entry)
            manifest = inside(directory, directory / "context.json")
            package = {"root": root["id"], "owner_prompt": str(OWNER_PROMPT.resolve()),
                       "vault_task": root["metadata"].get("vault_task"), "runs": "runs/",
                       "tasks": entries,
                       "child_operations": operations[root["id"]]}
            # Publish the stale/pending boundary before replacing any raws.
            # A crash before the final manifest cannot advertise new ready data.
            if refreshes:
                write_json(manifest, package)
            completed = set()
            for key, path, entry, event_key in refreshes:
                try:
                    issue, comments = github.issue(key), github.comments(key)
                    if not isinstance(comments, list):
                        raise ValueError("invalid comment snapshot")
                    write_json(path, {"issue": issue, "comments": comments, "event_key": event_key})
                except (GhError, ValueError, KeyError, OSError):
                    continue
                entry["snapshot"] = {"path": str(path.relative_to(directory)), "status": "ready",
                                     "event_key": event_key}
                completed.add(key)
            write_json(manifest, package)
            github.snapshot_dirty.difference_update(completed)
            for key in completed:
                github.snapshot_cold.pop(key, None)
            if all(entry["snapshot"]["status"] == "ready" for entry in entries):
                ready.add(root["id"])
        except (OSError, ValueError, KeyError) as exc:
            LOG.warning("context package %s pending: %s", root["id"], type(exc).__name__)
    return ready
