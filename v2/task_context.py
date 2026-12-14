"""Mechanical root-task package; the Owner records progress, routes and summarizes only."""
import json
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from .advisor.routing import plan_for
from .github_sync import GhError, issue_identity
from .store import issue_key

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
    refresh = not valid or previous.get("event_key") != event_key or key in github.snapshot_dirty
    if refresh:
        github.snapshot_dirty.add(key)
    pointer = {"path": str(path.relative_to(directory)) if valid else None,
               "status": "pending" if refresh else "ready",
               "event_key": previous.get("event_key") if valid else None}
    return path, pointer, refresh


def sync_packages(store, github, task_root):
    tasks = store.tasks()
    ready = set()
    last_event = {issue_key(row["payload"]["repo"], row["payload"]["number"]): row["event_key"]
                  for row in store.events()}
    for root in tasks:
        if root["parent_id"]:
            continue
        try:
            directory = task_directory(task_root, root["id"])
            entries, refreshes = [], []
            for task in [root, *(child for child in tasks if child["parent_id"] == root["id"])]:
                meta = task["metadata"]
                current = meta.get("task_directory")
                if current and Path(current).resolve() != directory:
                    raise ValueError("stored task directory differs from configured root")
                if not current:
                    store.set_task(task["id"], metadata={**meta, "task_directory": str(directory)})
                origin = store.origin(task["id"])
                entry = {key: task[key] for key in ("id", "parent_id", "kind", "title", "state", "detail", "origin_id")}
                entry["project_item_id"] = meta.get("project_item_id")
                entry["github_close"] = meta.get("github_close")
                event_key = last_event.get(task["id"])
                path, entry["snapshot"], refresh = _snapshot_pointer(github, directory, task["id"], event_key)
                if refresh:
                    refreshes.append((task["id"], path, entry, event_key))
                entry["runs"] = [{key: run[key] for key in ("id", "state", "session_id", "origin_id", "detail")}
                                 for run in store.runs(task["id"])]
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
                       "child_operations": [{"op": row["op"], "state": row["state"], "child": row.get("child"),
                                             "detail": row["detail"]} for row in store.child_ops()
                                            if row["request"]["parent"] == root["id"]]}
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
            if all(entry["snapshot"]["status"] == "ready" for entry in entries):
                ready.add(root["id"])
        except (OSError, ValueError, KeyError) as exc:
            LOG.warning("context package %s pending: %s", root["id"], type(exc).__name__)
    return ready
