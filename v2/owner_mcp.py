"""Local stdio MCP facade. Only the controller loop delivers reserved intents."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import NamedTemporaryFile

from .cli import AdvisorTopic, advisor_selector, annotate, issue, resolved_spawn
from .controller import Controller
from .github_sync import GithubSync
from .store import Store, recovery_actions
from .supplements import reserve as reserve_supplement, summaries
from .task_context import inside, task_directory
from .workspace import DEFAULT_AGENTS_DB

STATE = Path("/home/cclt/.local/state/cocodb-v2")


def tool(description, required, optional=""):
    props = {key: {"type": "string", "minLength": 1} for key in (required + " " + optional).split()}
    if "delegate_result" in props:
        props["delegate_result"] = {"type": ["object", "string"], "description": "Unchanged delegate.resolve result"}
    if "action" in props:
        props["action"]["enum"] = ["start", "escalate", "reply", "close"]
    return dict(description=description, inputSchema=dict(type="object", properties=props,
                required=required.split(), additionalProperties=False))


TOOLS = {
    "owner_supplement": tool("Queue one managed worker correction after its last run. To replace an "
                             "unsent supplement, supply its id in supersedes and send the full revised text.",
                             "parent issue after_run run_id prompt", "supersedes"),
    "owner_post": tool("Reserve a comment. Use OWNER/REPO#N and a stable op.", "issue op body", "target"),
    "owner_child_create": tool("Create and dispatch. Except advisor, supply run_id, delegate_result for "
                               "kind.role, machine, absolute directory and prompt.",
                               "parent op kind title body", "run_id delegate_result machine directory prompt workspace branch"),
    "owner_annotate": tool("Link absolute Vault task path.", "root vault_task"),
    "owner_advisor": tool("Advisor child: start/escalate need run_id, subject, context, question and native "
                          "resolution if applicable. Reply needs run_id and question. Close needs handoff_path.",
                          "action issue", "run_id subject context question delegate_result machine directory handoff_path"),
    "owner_status": tool("Read task states, or details for OWNER/REPO#N.", "", "issue"),
}


def status(db, key):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row

        def rows(sql, *args):
            return [dict(row) for row in conn.execute(sql, args)]

        tasks = "SELECT id,parent_id,kind,state FROM tasks"
        if not key:
            return {"tasks": rows(tasks)}
        return dict(tasks=rows(tasks + " WHERE id=?", key), supplements=summaries(conn, key),
                    recovery_actions=recovery_actions(conn, key),
                    children=rows(tasks + " WHERE parent_id=?", key),
                    runs=[{**dict(r), "block": json.loads(r["block"]) if r["block"] else None}
                          for r in conn.execute("SELECT id,state,block,writer_held FROM runs WHERE task_id=?", (key,))],
                    outbound_posts=rows("SELECT op,target,state FROM outbound_posts WHERE task_id=?", key),
                    child_operations=rows("SELECT json_extract(value,'$.op') op,json_extract(value,'$.state') state,"
                                          "json_extract(value,'$.child') child FROM kv WHERE key LIKE 'github:child:%' "
                                          "AND json_extract(value,'$.request.parent')=?", key))


def artifact(path, text):
    with NamedTemporaryFile("w", dir=path.parent, encoding="utf-8", delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(text)
            f.flush()
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def call(name, args):
    schema = TOOLS[name]["inputSchema"]
    for key in schema["required"]:
        if key not in args:
            raise ValueError("missing " + key)
    for key, value in args.items():
        if key not in schema["properties"] or not (isinstance(value, str) and value.strip()
                                                   or key == "delegate_result" and isinstance(value, dict)):
            raise ValueError("invalid argument: " + key)
    db = Path(os.getenv("COCODB_V2_DB") or STATE / "controller.db").absolute()
    root = Path(os.getenv("COCODB_TASK_ROOT") or os.getenv("COCODB_V2_TASK_ROOT") or STATE / "tasks").resolve()
    target = args.get("issue") or args.get("parent") or args.get("root")
    key = issue(target) if target else None
    if name == "owner_status":
        return status(db, key)
    with Store(db) as store:
        if name == "owner_supplement":
            row = reserve_supplement(store, key, args["after_run"], args["run_id"], args["prompt"],
                                     parent=issue(args["parent"]), supersedes=args.get("supersedes"))
            return {k: row[k] for k in ("run_id", "state", "after_run")}
        core = Controller(store, None, GithubSync(store, None), advisors=advisor_selector(), task_root=root,
                          agents_db=os.getenv("COCODB_AGENTS_DB") or DEFAULT_AGENTS_DB,
                          project_roots=os.getenv("COCODB_PROJECT_ROOTS"))
        if name == "owner_annotate":
            return annotate(store, key, Path(args["vault_task"]))
        spawn = None
        if "delegate_result" in args:
            raw = args["delegate_result"]
            spawn = resolved_spawn(json.loads(raw) if isinstance(raw, str) else raw,
                                   args.get("machine"), args.get("directory"), core.kinds, args.get("kind"))
        if name == "owner_advisor":
            action = args["action"]
            if action == "close":
                return core.advisor_close(key, args["handoff_path"])
            if action == "reply":
                return core.advisor_reply(key, args["run_id"], args["question"])
            if action not in ("start", "escalate"):
                raise ValueError("unknown advisor action")
            topic = AdvisorTopic(args["subject"], args["context"], args["question"])
            return core.advisor_start(key, args["run_id"], topic, spawn=spawn, backup=action == "escalate")
        op, body = args["op"], args["body"]
        runs = task_directory(root, key) / "runs"
        if name == "owner_post":
            task = store.task(key)
            if not task or task["state"] == "parked":
                raise ValueError("unknown or parked Issue")
            record = core.github.reserve_post(op, key, body, target=issue(args["target"]) if "target" in args else None)
            artifact(runs / (op + ".md"), body)
        else:
            dispatch = None
            if args["kind"] != "advisor" or spawn or "run_id" in args or "prompt" in args:
                dispatch = dict(run_id=args["run_id"], prompt=args["prompt"], spawn=spawn)
            record = core.reserve_child(key, op, args["kind"], title=args["title"], body=body,
                                        workspace=args.get("workspace"), branch=args.get("branch"), dispatch=dispatch)
            folder = inside(runs, runs / ("child-" + op))
            folder.mkdir(exist_ok=True)
            artifact(folder / "body.md", body)
            if dispatch:
                artifact(folder / "prompt.md", args["prompt"])
                artifact(folder / "delegate.json", json.dumps(args["delegate_result"], ensure_ascii=False))
        return {"op": op, "state": record["state"]}


def respond(msg):
    def error(code, reason):
        return dict(jsonrpc="2.0", id=msg.get("id") if isinstance(msg, dict) else None,
                    error=dict(code=code, message=reason))

    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
        return error(-32600, "Invalid request")
    if "id" not in msg:
        return None
    method, params = msg["method"], msg.get("params", {})
    if not isinstance(params, dict):
        return error(-32602, "Invalid params")
    if method == "initialize":
        version = params.get("protocolVersion")
        result = dict(protocolVersion=version if version in ("2024-11-05", "2025-03-26", "2025-06-18",
                      "2025-11-25") else "2025-11-25", capabilities={"tools": {}},
                      serverInfo=dict(name="cocodb_owner", version="1"))
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": [dict(name=name, **spec) for name, spec in TOOLS.items()]}
    elif method == "tools/call":
        name, args = params.get("name"), params.get("arguments", {})
        if not isinstance(name, str) or name not in TOOLS or not isinstance(args, dict):
            return error(-32602, "Unknown tool or invalid arguments")
        try:
            text = json.dumps(call(name, args), ensure_ascii=False)
            failed = False
        except Exception as exc:
            text, failed = str(exc), True
        result = dict(content=[dict(type="text", text=text)], isError=failed)
    else:
        return error(-32601, "Method not found")
    return dict(jsonrpc="2.0", id=msg["id"], result=result)


if __name__ == "__main__":
    for line in sys.stdin:
        try:
            response = respond(json.loads(line))
        except ValueError:
            response = dict(jsonrpc="2.0", id=None, error=dict(code=-32700, message="Parse error"))
        if response is not None:
            print(json.dumps(response), flush=True)
