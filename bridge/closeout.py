"""Structured final receipts and terminal asset reconciliation."""

import json, os, re, subprocess
from datetime import datetime, timezone
from pathlib import Path

from bridge import hapi, issue_tree, journal, labels, message, owner

SA_CLOSE_PREFIX = "<!-- cocodb:sa-close:v1 "
SA_CLOSE_RE = re.compile(r"^<!-- cocodb:sa-close:v1 (\{[^\n]+\}) -->$", re.MULTILINE)
HEADER_KEYS = ("issue", "jira", "outcome", "reclaim", "knowledge", "open_questions", "rule_suggestions", "artifacts", "draft")
OUTCOMES = ("completed", "wont_do", "superseded")
RECLAIMS = ("pending", "ok", "warn", "skipped")
OPEN_TARGETS = ("new_issue", "merge_into", "wont_follow")
JIRA_RE = re.compile(r"^[A-Z][A-Z0-9]+-[0-9]+$")
MAX_COMMENT_BYTES, MAX_HEADER_BYTES = 4096, 1024
MAX_ITEMS, MAX_ITEM_CHARS, MAX_ARTIFACTS = 5, 200, 8
MAX_DRAFT_BYTES, MAX_SUMMARY_BYTES, MAX_AUDIT_BYTES = 8192, 512, 1048576
DEFAULT_PROJECT = "agentsdb-refine"
EXEMPT_PATH = "/home/cclt/ObsNotes/cc_notes/AGENTS/projects/agentsdb-refine/tasks/active/task-aofc-goal-orchestration-research-20261024/runs/hapi-reaper/PERMANENT-EXEMPT-SESSIONS.json"


def _safe_name(value):
    return isinstance(value, str) and not value.startswith(".") and ".." not in value and re.fullmatch(r"[A-Za-z0-9_.-]+", value)


def resolve_hdd_closeout_dir(issue_labels, task_id, *, artifacts_root=None, projects_root=None):
    if not _safe_name(task_id):
        raise ValueError("invalid task_id")
    root = Path(artifacts_root or os.environ.get("COCODB_ARTIFACTS_ROOT", "/mnt/hhd4t/cclt/AGENTS-artifacts")).resolve()
    projects = Path(projects_root or os.environ.get("COCODB_AGENTS_PROJECTS_ROOT", "/home/cclt/ObsNotes/cc_notes/AGENTS/projects")).resolve()
    dimensions = (labels.split(label.get("name") if isinstance(label, dict) else label) for label in issue_labels)
    candidates = (labels.ALIASES["proj"].get(labels.key(v), v) for d, v in dimensions if d == "proj" and _safe_name(v))
    project = next((v for v in candidates if _safe_name(v) and (projects / v).is_dir() and (projects / v).resolve().is_relative_to(projects)), DEFAULT_PROJECT)
    resolved = (root / "projects" / project / "tasks" / task_id / "closeout").resolve()
    if not resolved.is_relative_to(root):
        raise ValueError("closeout directory outside artifacts root")
    return resolved


def _bounded(text, limit):
    if not isinstance(text, str) or len(text.encode()) > limit:
        raise ValueError("closeout byte limit exceeded")
    return text


def _items(items, limit=MAX_ITEMS):
    if not isinstance(items, (list, tuple)) or len(items) > limit or any(
            not isinstance(item, str) or not item.strip() or len(item) > MAX_ITEM_CHARS or "\n" in item or "\r" in item for item in items):
        raise ValueError("invalid closeout items")
    return list(items)


def _header_json(header):
    if (not isinstance(header, dict) or set(header) != set(HEADER_KEYS) or type(header["issue"]) is not int or header["issue"] <= 0
            or header["outcome"] not in OUTCOMES or header["reclaim"] not in RECLAIMS
            or any(type(header[k]) is not int or not 0 <= header[k] <= (1 if k == "knowledge" else MAX_ITEMS) for k in HEADER_KEYS[4:7])
            or not isinstance(header["jira"], list) or any(not isinstance(v, str) or not JIRA_RE.fullmatch(v) for v in header["jira"])):
        raise ValueError("invalid closeout header")
    _items(header["artifacts"], MAX_ARTIFACTS)
    if (draft := header["draft"]) is not None and (not isinstance(draft, str) or not all(_safe_name(part) for part in draft.split("/"))):
        raise ValueError("invalid closeout draft path")
    if "-->" in (raw := _bounded(json.dumps(header, ensure_ascii=False, separators=(",", ":")), MAX_HEADER_BYTES)) or "<!--" in raw:
        raise ValueError("invalid closeout header marker")
    return raw


def _read_header(body):
    match, = SA_CLOSE_RE.finditer(body)
    _header_json(header := json.loads(_bounded(match[1], MAX_HEADER_BYTES)))
    return match, header


def _write_artifact(directory, filename, contents):
    directory.mkdir(parents=True, exist_ok=True)
    if (output := directory / filename).is_symlink():
        raise ValueError("closeout artifact is a symlink")
    output.write_text(contents, encoding="utf-8")


def build_closeout_comment(issue, *, jira=(), outcome="completed", reclaim="pending", knowledge=(),
                          open_questions=(), rule_suggestions=(), artifacts=(), draft=None):
    knowledge, rules = _items(knowledge, 1), _items(rule_suggestions)
    if not isinstance(open_questions, (list, tuple)) or any(not isinstance(q, dict) or q.get("target") not in OPEN_TARGETS
            or not isinstance(reason := q.get("reason", q.get("text")), str) or not reason.strip() for q in open_questions):
        raise ValueError("invalid open questions")
    questions = _items([f'{q["target"]}：{q.get("reason", q.get("text"))}' for q in open_questions])
    header = dict(zip(HEADER_KEYS, (issue, _items(jira), outcome, reclaim, len(knowledge), len(questions), len(rules), _items(artifacts, MAX_ARTIFACTS), draft)))
    sections = ["待回收", *["\n".join("- " + v for v in values) or empty for values, empty in
                           ((knowledge, "无新增知识"), (questions, "无"), (rules, "无"))]]
    return _bounded(SA_CLOSE_PREFIX + _header_json(header) + " -->\n\n" + "\n\n".join(
        f"### {name}\n{section}" for name, section in zip(("资产回收", "知识采集", "剩余问题", "rules 建议"), sections)), MAX_COMMENT_BYTES)


def _event(path, task_ref, kind, payload):
    with journal.transaction(path) as conn:
        owner._event(conn, task_ref, journal.current_epoch(conn, task_ref, "owner"), kind, payload=payload)


def _warning(path, task_ref, kind, reason, **extra):
    receipt = {"status": "warning", "reason": reason[:MAX_ITEM_CHARS], **extra}
    try:
        _event(path, task_ref, kind, receipt)
    except Exception as exc:
        receipt["audit_error"] = type(exc).__name__
    return receipt


def send_closeout_comment(path, data, *, runner=None, sender=None):
    fields = data.copy()
    repo, issue = fields.pop("repo"), fields["issue"]
    task_ref = issue_tree.task_ref(repo, issue)
    role, op = fields.pop("role", "owner"), fields.pop("op", None)
    issue_labels, task_id = fields.pop("issue_labels", ()), fields.pop("task_id", f"issue-{issue}")
    root, projects, draft = fields.pop("artifacts_root", None), fields.pop("projects_root", None), fields.pop("knowledge_draft", None)
    if role not in message.ROLES or "COCODB_OWNER_CREDENTIAL" in os.environ and role != "owner":
        raise ValueError("invalid closeout role")
    if draft is not None:
        directory = resolve_hdd_closeout_dir(issue_labels, task_id, artifacts_root=root, projects_root=projects)
        base = Path(root or os.environ.get("COCODB_ARTIFACTS_ROOT", "/mnt/hhd4t/cclt/AGENTS-artifacts")).resolve()
        fields["draft"] = (directory / f"issue-{issue}-knowledge-draft.md").relative_to(base).as_posix()
        _bounded(draft, MAX_DRAFT_BYTES)
    body = build_closeout_comment(**fields)
    if sender is None and runner is not None:
        sender = lambda r, n, b: message.gh_send(r, n, b, runner=runner)
    try:
        if "COCODB_OWNER_CREDENTIAL" in os.environ:
            owner.require_owner(path, task_ref, "task-message")
        if draft is not None:
            owner.require_if_managed(path, task_ref, "task-message")
            _write_artifact(directory, f"issue-{issue}-knowledge-draft.md", draft)
        receipt = message.send(path, repo, issue, role, "final", body, op=op, sender=sender, runner=runner)
        if receipt["status"] == "unknown":
            return {**receipt, **_warning(path, task_ref, "closeout_comment_failed", "unknown")}
        _event(path, task_ref, "closeout_comment", receipt)
        return receipt
    except Exception as exc:
        return _warning(path, task_ref, "closeout_comment_failed", str(exc))


def parse_closeout(comments, *, verify_fn=message.verify):
    try:
        for body in (c if isinstance(c, str) else c.get("body") or "" for c in reversed(list(comments))):
            if (verified := verify_fn(body)).get("valid") is not True or verified.get("kind") != "final" or SA_CLOSE_PREFIX not in body:
                continue
            _, header = _read_header(body)
            questions = body.partition("### 剩余问题\n")[2].split("\n### rules 建议", 1)[0]
            summary = {"status": "parsed", **{k: header[k] for k in ("issue", "jira", "outcome", "reclaim", "artifacts", "draft")},
                       "open_questions_top3": [line[2:] for line in questions.splitlines() if line.startswith("- ")][:3]}
            for key in ("open_questions_top3", "artifacts"):
                while summary[key] and len(json.dumps(summary).encode()) > MAX_SUMMARY_BYTES:
                    summary[key].pop()
            return summary if len(json.dumps(summary).encode()) <= MAX_SUMMARY_BYTES else {"status": "unparsed", "reason": "closeout summary too large"}
    except Exception as exc:
        return {"status": "unparsed", "reason": str(exc)}
    return {"status": "unparsed", "reason": "no verified final closeout"}


def archive_terminal_sessions(path, task_ref, *, client=None, exempt_path=None, stop_runner=None,
                              issue_labels=None, label_runner=None, task_id=None, artifacts_root=None, projects_root=None, write_audit=False):
    result = {"status": "ok", "sessions": [], "warnings": []}

    def warn(reason, **extra):
        result["status"] = "skipped_no_client" if reason == "no_client" else "warning"
        result["warnings"].append(_warning(path, task_ref, "session_archive_warning", reason, **extra))

    def state(sid):
        session = (payload := client.get(hapi.session_path(sid))).get("session", payload)
        active, lifecycle = session.get("active"), session.get("lifecycleState")
        return {"active": active if type(active) is bool else None,
                "lifecycleState": lifecycle if lifecycle in ("active", "running", "idle", "archived", "stopped", "inactive") else None}

    try:
        with journal.connect(path) as conn:
            sessions = [r[0] for r in conn.execute("SELECT DISTINCT hapi_session_id FROM owner_instances WHERE task_ref=? AND hapi_session_id<>'' ORDER BY hapi_session_id", (task_ref,))]
        if not sessions:
            return {**result, "status": "no_sessions"}
        if client is None:
            raise ValueError("no_client")
        policy = json.loads(Path(exempt_path or os.environ.get("COCODB_HAPI_EXEMPT_PATH", EXEMPT_PATH)).read_text(encoding="utf-8"))
        if policy.get("match_by") != "session_id" or policy.get("match_by_cwd_forbidden") is not True or not isinstance(rows := policy.get("exempt_sessions"), list) or any(
                not isinstance(row, dict) or type(row.get("exemption_active")) is not bool or not isinstance(row.get("session_id"), str) or not row["session_id"] for row in rows):
            raise ValueError("invalid permanent exemption policy")
        exempt = {row["session_id"] for row in rows if row["exemption_active"] is True}
        for sid in sessions:
            result["sessions"].append(item := {"session_id": sid, "status": "warning"})
            try:
                if sid in exempt:
                    item["status"] = "exempt_skipped"
                    _event(path, task_ref, "session_archive_exempt", item)
                    continue
                before = item["before"] = state(sid)
                if before["lifecycleState"] == "archived" or before["active"] is False and before["lifecycleState"] in ("stopped", "inactive"):
                    item["status"] = "already_archived"
                    continue
                if before["active"] is None:
                    raise ValueError("unverified session state")
                if before["active"] is True:
                    owner._stop_session(sid, runner=stop_runner or subprocess.run)
                client.post(hapi.session_path(sid) + "/archive", {})
                item["after"] = state(sid)
                if item["after"] != {"active": False, "lifecycleState": "archived"}:
                    raise ValueError("archive readback unverified")
                item["status"] = "archived"
                _event(path, task_ref, "session_archive", item)
            except Exception as exc:
                warn(str(exc) if str(exc) in ("unverified session state", "archive readback unverified") else hapi.error_code(exc), session_id=sid)
    except Exception as exc:
        warn(str(exc) if str(exc) in ("no_client", "invalid permanent exemption policy") else type(exc).__name__)
    if client is not None and (write_audit or artifacts_root is not None):
        # Label lookup and the optional audit file are independent of the archive result.
        try:
            repo, number = task_ref.rsplit("#", 1)
            number = int(number)
            if issue_labels is None:
                try:
                    fetched = issue_tree.api(f"repos/{repo}/issues/{number}", runner=label_runner).get("labels", ())
                    issue_labels = fetched if isinstance(fetched, list) else ()
                except Exception:
                    issue_labels = ()
            directory = resolve_hdd_closeout_dir(issue_labels, f"issue-{number}" if task_id is None else task_id, artifacts_root=artifacts_root, projects_root=projects_root)
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
            _write_artifact(directory, f"issue-{number}-{stamp}.json", _bounded(json.dumps(result, ensure_ascii=False), MAX_AUDIT_BYTES))
        except Exception as exc:
            result["audit_warning"] = _warning(path, task_ref, "session_archive_audit_warning", type(exc).__name__)
    return result


def resign_closeout_reclaim(path, task_ref, worktree_cleanup, session_archive, *, runner=None):
    try:
        repo, number = task_ref.rsplit("#", 1)
        with journal.connect(path) as conn:
            row = conn.execute("SELECT comment_id FROM messages_out WHERE repo=? AND issue=? AND kind='final' AND comment_id IS NOT NULL ORDER BY seq DESC LIMIT 1", (repo, int(number))).fetchone()
        if row is None:
            return {"status": "skipped_no_comment"}
        comment_id = row[0]
        original = issue_tree.api(f"repos/{repo}/issues/comments/{comment_id}", runner=runner)["body"]
        verified, marker = message.verify(original), message.MARKER.fullmatch(original.rstrip())
        if verified.get("valid") is not True or verified.get("kind") != "final" or marker is None:
            raise ValueError("unverified final comment")
        if SA_CLOSE_PREFIX not in (body := marker[1]):
            return {"status": "skipped_no_comment"}
        match, header = _read_header(body)
        if header["issue"] != int(number):
            raise ValueError("closeout issue mismatch")
        work_warn, session_warn = (bool(r.get("warnings") or r.get("errors") or r.get("error") or r.get("status") in ("warning", "failed", "error", "skipped_no_client")) for r in (worktree_cleanup, session_archive))
        reclaim = "warn" if work_warn or session_warn else "ok"
        exempt = sum(row.get("status") == "exempt_skipped" for row in session_archive.get("sessions", []))
        summary = "终态和 Owner 栅栏已保留。\nWorktree：" + ("回收有告警。" if work_warn else "回收已核验。") + "\n受管 HAPI：" + ("归档有告警" if session_warn else "归档已核验或无需归档") + f"；已核对 {len(session_archive.get('sessions', []))} 个会话，永久豁免 {exempt}。"
        raw = re.sub(r'("reclaim"\s*:\s*)"(?:\\.|[^"\\])*"', lambda m: m[1] + json.dumps(reclaim), match[1], count=1)
        if json.loads(raw)["reclaim"] != reclaim:
            raise ValueError("invalid reclaim marker")
        updated = body[:match.start(1)] + _bounded(raw, MAX_HEADER_BYTES) + body[match.end(1):]
        updated, count = re.subn(r"(^### 资产回收\n).*?(?=\n+### 知识采集$)", lambda m: m[1] + summary, updated, flags=re.M | re.S)
        if count != 1:
            raise ValueError("invalid asset section")
        if updated == body:
            return {"status": "already_updated", "comment_id": comment_id, "reclaim": reclaim}
        _bounded(updated + original[marker.end(1):].rstrip(), MAX_COMMENT_BYTES)
        # The verified final comment keeps its original references; only reclaim and the fixed summary change.
        return {**message.resign(repo, updated, comment_id=int(comment_id), runner=runner, scope_path=None), "comment_id": comment_id, "reclaim": reclaim}
    except Exception as exc:
        return _warning(path, task_ref, "closeout_resign_warning", str(exc))
