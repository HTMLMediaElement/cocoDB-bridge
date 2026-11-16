"""GitHub work items, Project execution text, and local Markdown evidence."""

from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time

from bridge import journal, message

def gh(args, payload=None, runner=None, failure="GitHub command failed",
       invalid="GitHub response is not JSON"):
    command = [os.environ.get("COCODB_GH", "gh-cocodb-agent"), *args]
    result = (runner or subprocess.run)(command, input=json.dumps(payload) if payload is not None else None,
                                        text=True, capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError(failure)
    if not result.stdout.strip():
        return {}  # e.g. `gh project item-edit` succeeds without printing anything
    try:
        return json.loads(result.stdout)
    except ValueError:
        raise RuntimeError(invalid) from None

def api(endpoint, method=None, payload=None, paginate=False, **kwargs):
    args = ["api", endpoint]
    if method:
        args += ["--method", method, "--input", "-"]
    if paginate:
        args += ["--paginate", "--slurp"]
    return gh(args, payload, **kwargs)

def pages(value):
    if isinstance(value, dict):
        return value.get("items", value.get("issues", []))
    if value and isinstance(value[0], list):
        return [item for page in value for item in page]
    return value

def task_ref(repo, parent):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo) or parent <= 0:
        raise ValueError("invalid repo or parent issue")
    return f"{repo}#{parent}"

def work_item_list(path, task):
    with journal.connect(path, write=True) as conn:
        return [dict(row) for row in conn.execute(
            "SELECT * FROM work_items WHERE task_ref=? ORDER BY created_at,logical_key", (task,))]

def _matches(issue, row, key):
    body = issue.get("body") or ""
    found = message.verify(body)
    match = message.MARKER.fullmatch(body.rstrip())
    return (found["valid"] and found["role"] == "owner" and found["kind"] == "brief"
            and found["op"] == f"work-item:{key}" and found["seq"] == row["rowid"]
            and match is not None and int(match[6]) == int(row["created_at"]))

def _find(repo, parent, row, key, runner):
    for endpoint in (f"repos/{repo}/issues/{parent}/sub_issues",
                     f"repos/{repo}/issues?state=all&per_page=100"):
        for issue in pages(api(endpoint, paginate=True, runner=runner)):
            if _matches(issue, row, key):
                return issue, endpoint.endswith("/sub_issues")
    return None, False
def create_work_item(path, repo, parent, key, title, body, role, runner=None):
    task = task_ref(repo, parent)
    if role != "owner" or not re.fullmatch(r"[A-Za-z0-9_.-]+", key):
        raise ValueError("work item requires owner role and safe key")
    if not title.strip():
        raise ValueError("title is required")
    with journal.transaction(path) as conn:
        existing = conn.execute("SELECT rowid,* FROM work_items WHERE task_ref=? AND logical_key=?",
                                (task, key)).fetchone()
        fresh = existing is None
        if existing is None:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,title,created_at,evidence_refs) VALUES (?,?,?,?,?)""",
                (task, key, title, time.time(), "[]"))
            existing = conn.execute("SELECT rowid,* FROM work_items WHERE task_ref=? AND logical_key=?",
                                    (task, key)).fetchone()
        row = dict(existing)
    if row["issue_number"]:
        return {"status": "created", **{k: v for k, v in row.items() if k != "rowid"},
                "project": _created_project(path, repo, parent, row["issue_number"], runner)}
    # An existing intent means a previous create might have reached GitHub.
    if row["title"] != title:
        raise ValueError("unresolved work item requires original title")
    issue, attached = None, False
    if not fresh:
        try:
            issue, attached = _find(repo, parent, row, key, runner)
        except Exception:
            return {"status": "unknown", "task_ref": task, "logical_key": key}
    if issue is None:
        # A repeated intent may already have created an issue; never create twice.
        if not fresh:
            return {"status": "unknown", "task_ref": task, "logical_key": key}
        signed = message.sign(body, "owner", "brief", f"work-item:{key}",
                              row["rowid"], int(row["created_at"]), message.read_key())
        try:
            issue = api(f"repos/{repo}/issues", "POST",
                        {"title": title, "body": signed, "type": "Task"}, runner=runner)
        except Exception:
            return {"status": "unknown", "task_ref": task, "logical_key": key}
        attached = False
    try:
        if not attached:
            api(f"repos/{repo}/issues/{parent}/sub_issues", "POST",
                {"sub_issue_id": issue["id"]}, runner=runner)
        number, node_id = int(issue["number"]), issue["node_id"]
    except Exception:
        return {"status": "unknown", "task_ref": task, "logical_key": key}
    with journal.connect(path, write=True) as conn:
        conn.execute("UPDATE work_items SET work_item_id=?,issue_number=?,issue_node_id=? "
                     "WHERE task_ref=? AND logical_key=?",
                     (f"issue:{number}", number, node_id, task, key))
    return {"status": "created", "task_ref": task, "logical_key": key,
            "work_item_id": f"issue:{number}", "issue_number": number, "issue_node_id": node_id,
            "project": _created_project(path, repo, parent, number, runner)}
def _created_project(path, repo, parent, child, runner):
    return {"parent": configured_project(path, repo, parent, runner=runner),
            "child": configured_project(path, repo, child,
                contract_ref=os.environ.get("COCODB_CONTRACT_REF"), runner=runner)}

EXECUTION = re.compile(r"\Aseq=([0-9]+) observed_at=([^ ]+) hold=(true|false) active_turn=([^ ]+) sig=([0-9a-f]{16})\Z")
def execution_text(seq, held, active_turn, observed_at=None):
    if not re.fullmatch(r"[^\s]+", active_turn):
        raise ValueError("active turn must be one token")
    stamp = observed_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    unsigned = f"seq={seq} observed_at={stamp} hold={str(bool(held)).lower()} active_turn={active_turn}"
    sig = hmac.new(message.read_key(), unsigned.encode(), hashlib.sha256).hexdigest()[:16]
    return f"{unsigned} sig={sig}"
def verify_execution(text):
    match = EXECUTION.fullmatch(text)
    if not match:
        return {"valid": False}
    try:
        observed = datetime.fromisoformat(match[2].replace("Z", "+00:00"))
        if observed.utcoffset() != timezone.utc.utcoffset(observed):
            return {"valid": False}
        expected = hmac.new(message.read_key(), text.rsplit(" sig=", 1)[0].encode(),
                            hashlib.sha256).hexdigest()[:16]
        return {"valid": hmac.compare_digest(match[5], expected)}
    except (OSError, ValueError):
        return {"valid": False}
def project_items(org, project, runner=None):
    owner = [str(project), "--owner", org]
    return gh(["project", "item-list", *owner, "--format", "json", "--limit", "1000"],
              runner=runner)["items"]
class ProjectCache:
    """一次扫描内的 Project 与 Issue 只读缓存：条目列表、字段与视图只取一次。"""

    def __init__(self, path, runner=None):
        self.path, self.runner = path, runner
        self.org = os.environ.get("COCODB_PROJECT_ORG")
        self.project = os.environ.get("COCODB_PROJECT_NUMBER")
        self._items = self._view = self._sessions = None
        self._ids, self._definitions, self._loaded = {}, None, False
        self._states, self._latest = {}, {}

    def items(self):
        if self._items is None:
            self._items = (project_items(self.org, int(self.project), self.runner)
                           if self.org and self.project else [])
        return self._items

    def item(self, repo, issue):
        return next((entry for entry in self.items()
                     if entry.get("content", {}).get("number") == issue
                     and entry.get("content", {}).get("repository") == repo), None)

    def fields(self, names):
        """同一次扫描内字段定义与 Status 选项不变，取到一次就复用。"""
        wanted = {"Status"} | set(names)
        if not self._loaded or wanted - set(self._ids):
            self._ids, self._definitions = _project_fields(
                self.path, self.org, int(self.project), wanted, self.runner)
            self._loaded = True
        return self._ids, self._definitions

    def view(self):
        if self._view is None:
            self._view = gh(["project", "view", str(self.project), "--owner", self.org,
                             "--format", "json"], runner=self.runner)
        return self._view

    def issue_state(self, repo, issue):
        key = (repo, issue)
        if key not in self._states:
            state = api(f"repos/{repo}/issues/{issue}", runner=self.runner)
            self._states[key] = state if isinstance(state, dict) else {}
        return self._states[key]

    def quiet_for(self, repo, issue):
        """Issue 自上次处理后没有新评论的秒数；无法判断时返回 None。"""
        state = self.issue_state(repo, issue)
        stamp = state.get("updated_at") or state.get("created_at")
        if not stamp:
            return None
        try:
            last = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        except ValueError:
            return None
        return (datetime.now(timezone.utc) - last).total_seconds()

    def latest_comment_id(self, repo, issue):
        """最新评论编号；取不到时返回一个很大的值，让调用方按有变化处理。"""
        key = (repo, issue)
        if key not in self._latest:
            try:
                comments = pages(api(f"repos/{repo}/issues/{issue}/comments",
                                     paginate=True, runner=self.runner) or [])
                self._latest[key] = max((int(item["id"]) for item in comments), default=0)
            except Exception:
                self._latest[key] = float("inf")
        return self._latest[key]

    def sessions(self):
        if self._sessions is None:
            try:
                from bridge import hapi
                body = hapi.Client().get("/api/sessions")
                found = body if isinstance(body, list) else body.get("sessions", [])
                self._sessions = {item["id"]: item for item in found if isinstance(item, dict)}
            except Exception:
                self._sessions = {}
        return self._sessions


def _project_item(org, project, repo, issue, runner):
    owner = [str(project), "--owner", org]
    item = next((entry for entry in project_items(org, project, runner) if entry.get("content", {}).get("number") == issue
                 and entry.get("content", {}).get("repository") == repo), None)
    return item or gh(["project", "item-add", *owner,
                       "--url", f"https://github.com/{repo}/issues/{issue}",
                       "--format", "json"], runner=runner)
def _project_fields(path, org, project, names, runner):
    with journal.connect(path, write=True) as conn:
        cached = {row["field_name"]: row["field_id"] for row in conn.execute(
            "SELECT field_name,field_id FROM project_fields WHERE org=? AND project=?", (org, project))}
    missing = names - cached.keys()
    fields = (gh(["project", "field-list", str(project), "--owner", org,
                  "--format", "json"], runner=runner)["fields"]
              if missing or "Status" in names else None)
    found = {field["name"]: field["id"] for field in fields or [] if field["name"] in missing}
    if missing - found.keys():
        raise ValueError(f"{next(iter(missing - found.keys()))} field is missing")
    if found:
        with journal.connect(path, write=True) as conn:
            conn.executemany("INSERT OR REPLACE INTO project_fields VALUES (?,?,?,?)",
                             [(org, project, name, ident) for name, ident in found.items()])
        cached.update(found)
    return cached, fields
def current_values(item):
    """item-list 把字段放在条目顶层（status/waitingOn）或 fieldValues 里，两种都读。"""
    values = {}
    for entry in item.get("fieldValues") or []:
        name = (entry.get("name") or "").lower()
        values[name] = entry.get("value") or entry.get("name")
    for key, value in item.items():
        if not isinstance(value, (dict, list)) and value:
            values.setdefault(key.lower(), str(value))
    return values


def project_sync(path, org, project, repo, issue, status=None, waiting_on=None,
                 next_action=None, contract_ref=None, runner=None, cache=None):
    task_ref(repo, issue)
    item = cache.item(repo, issue) if cache else _project_item(org, project, repo, issue, runner)
    item = item or _project_item(org, project, repo, issue, runner)
    values = {"Status": status, "WaitingOn": waiting_on,
              "NextAction": next_action, "ContractRef": contract_ref}
    values = {name: value for name, value in values.items() if value}
    if values:
        fields, definitions = (cache.fields(values.keys()) if cache
                               else _project_fields(path, org, project, values.keys(), runner))
        view = cache.view() if cache else gh(["project", "view", str(project), "--owner", org,
                                              "--format", "json"], runner=runner)
        current = current_values(item)
        for name, value in values.items():
            if current.get(name.lower()) == value:
                continue  # 目标值未变：不产生远端写
            option = ["--text", value]
            if name == "Status":
                field = next((entry for entry in definitions if entry["name"] == "Status"), None)
                if field is None:
                    raise ValueError("Status field is missing")
                chosen = next((entry["id"] for entry in field["options"] if entry["name"] == value), None)
                if chosen is None:
                    raise ValueError(f"Status option is missing: {value}")
                option = ["--single-select-option-id", chosen]
            gh(["project", "item-edit", "--id", item["id"], "--project-id", view["id"],
                "--field-id", fields[name], *option], runner=runner)
    return {"status": "synced", "item_id": item["id"]}
def configured_project(path, repo, issue, runner=None, cache=None, **fields):
    org, number = os.environ.get("COCODB_PROJECT_ORG"), os.environ.get("COCODB_PROJECT_NUMBER")
    if not org or not number:
        return {"status": "skipped"}
    try:
        result = project_sync(path, org, int(number), repo, issue, runner=runner,
                              cache=cache, **fields)
        with journal.connect(path, write=True) as conn:
            conn.execute("DELETE FROM project_pending WHERE repo=? AND issue=?", (repo, issue))
        return result
    except Exception as exc:
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT OR REPLACE INTO project_pending VALUES (?,?,?)",
                         (repo, issue, str(exc)))
        return {"status": "failed"}
def project_execution(path, org, project, repo, issue, hold, active_turn, runner=None):
    task_ref(repo, issue)
    with journal.connect(path, write=True) as conn:
        # A never-parked work item has no holds row: project it as seq=0, hold=false.
        row = conn.execute("""SELECT w.task_ref,w.work_item_id,
                COALESCE(h.control_seq,0) AS control_seq,COALESCE(h.held,0) AS held
            FROM work_items w LEFT JOIN holds h ON h.task_ref=w.task_ref AND h.work_item_id=w.work_item_id
            WHERE w.task_ref LIKE ? AND w.issue_number=?""", (f"{repo}#%", issue)).fetchone()
    if row is None:
        raise ValueError("work item control state is missing")
    if bool(row["held"]) != hold:
        raise ValueError("hold differs from journal")
    field_id = _project_fields(path, org, project, {"Execution"}, runner)[0]["Execution"]
    view = gh(["project", "view", str(project), "--owner", org, "--format", "json"], runner=runner)
    item = _project_item(org, project, repo, issue, runner)
    value = execution_text(row["control_seq"], hold, active_turn)
    gh(["project", "item-edit", "--id", item["id"], "--project-id", view["id"],
        "--field-id", field_id, "--text", value], runner=runner)
    return {"text": value, "item_id": item["id"], "field_id": field_id}
def safe_name(value):
    name = re.sub(r"[^A-Za-z0-9_.-]+", "-", value).strip(".-")
    if not name or name in (".", ".."):
        raise ValueError("unsafe task or work item")
    return name
def git(directory, *args):
    result = subprocess.run(["git", "-C", str(directory), *args], text=True,
                            capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError("git command failed")
    return result.stdout.strip()
def publish_md(path, results_repo, task, work_item, source, commit_message, push=False):
    configured = os.environ.get("COCODB_RESULTS_REPO")
    root = Path(results_repo or configured or "").resolve()
    if not results_repo and not configured:
        raise ValueError("results-repo or COCODB_RESULTS_REPO is required")
    push = push or bool(configured and root == Path(configured).resolve())
    if git(root, "rev-parse", "--show-toplevel") != str(root):
        raise ValueError("results directory must be a git repository root")
    source = Path(source)
    if source.suffix.lower() != ".md" or not source.is_file():
        raise ValueError("source must be a Markdown file")
    with journal.connect(path, write=True) as conn:
        known = conn.execute("SELECT 1 FROM work_items WHERE task_ref=? AND work_item_id=?",
                             (task, work_item)).fetchone()
    if known is None:
        raise ValueError("work item is not registered")
    relative = Path("results") / safe_name(task) / (safe_name(work_item) + ".md")
    target = root / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.parent.resolve().is_relative_to(root) or target.is_symlink():
        raise ValueError("result path escapes repository")
    shutil.copyfile(source, target)
    git(root, "add", "-f", "--", str(relative))  # mirrored vault .gitignore whitelists /*, which hides results/
    git(root, "-c", "user.name=cocoDB-bot",
        "-c", "user.email=cocoDB-bot@users.noreply.github.com",
        "commit", "--only", "-m", commit_message, "--", str(relative))
    sha = git(root, "rev-parse", "HEAD")
    ref = f"git:{sha}:{relative.as_posix()}"
    result = {"commit_sha": sha, "path": relative.as_posix(), "evidence_ref": ref}
    if push:
        try:
            origin = git(root, "remote", "get-url", "origin")
            repo = re.search(r"github\.com[:/]([^/]+/[^/]+?)(?:\.git)?/?$", origin)
            if repo is None:
                raise ValueError("origin must be a GitHub repository")
            result["url"] = f"https://github.com/{repo[1]}/blob/{sha}/{relative.as_posix()}"
            helper = str(Path(__file__).resolve().parents[1] / "bin/gh-cocodb-agent")
            git(root, "-c", "credential.helper=",
                "-c", f"credential.helper=!{helper} auth git-credential",
                "push", "origin", "HEAD:main")
        except (RuntimeError, ValueError):
            result["status"] = "unknown"
            return result
    with journal.transaction(path) as conn:
        row = conn.execute("SELECT rowid,evidence_refs FROM work_items WHERE task_ref=? AND work_item_id=?",
                           (task, work_item)).fetchone()
        if row is None:
            raise ValueError("work item is not registered")
        refs = json.loads(row["evidence_refs"] or "[]")
        if ref not in refs:
            refs.append(ref)
        conn.execute("UPDATE work_items SET evidence_refs=? WHERE rowid=?",
                     (json.dumps(refs), row["rowid"]))
    result["status"] = "published" if push else "local"
    return result
