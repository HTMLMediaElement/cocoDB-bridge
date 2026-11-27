"""Constrain outbound Issue and PR references to the current discussion."""

import json
import os
import re

from bridge import issue_tree, journal, markdown

ROLES = ("router", "owner", "worker")
NAME = r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+"
URL = re.compile(r"https?://github\.com/(" + NAME + r")/(?:pull|issues)/"
                 r"([0-9]+)(?![A-Za-z0-9_])", re.IGNORECASE)
SHORT = re.compile(r"(?<![A-Za-z0-9_./-])(" + NAME + r")#([0-9]+)(?![A-Za-z0-9_])")
LOCAL = re.compile(r"(?<![A-Za-z0-9_&#/.-])#([0-9]+)(?![A-Za-z0-9_])")


def references(text, repo):
    """Return ordered, unique references with canonical repository casing."""
    found = [(m.start(), m[1], int(m[2])) for m in URL.finditer(text)]
    prose = markdown.FENCE.sub(lambda m: " " * len(m[0]), text)
    prose = markdown.CODE.sub(lambda m: " " * len(m[0]), prose)
    found.extend((m.start(), m[1], int(m[2])) for m in SHORT.finditer(prose))
    found.extend((m.start(), repo, int(m[1])) for m in LOCAL.finditer(prose))
    result, seen = [], set()
    for _, name, number in sorted(found):
        ref = (name.lower(), number)
        if ref not in seen:
            seen.add(ref)
            result.append(ref)
    return result


def _issue_ref(value, repo):
    if isinstance(value, dict):
        number = value.get("number")
        value = value.get("url") or value.get("html_url") or (f"{value['repository_url']}/issues/{number}" if value.get("repository_url") else number)
    if type(value) is int:
        return (repo.lower(), value)
    match = re.fullmatch(r"https?://(?:api\.github\.com/repos|github\.com)/(" + NAME + r")/issues/([0-9]+)/?", value or "", re.I)
    return (match[1].lower(), int(match[2])) if match else None


def _jira_tags(item):
    return {name for label in item.get("labels") or [] if isinstance(name := label.get("name") if isinstance(label, dict) else label, str)
            and re.fullmatch(r"jira:[A-Z][A-Z0-9]+-[0-9]+", name)}


def check(path, repo, issue, body, runner=None, kind=None):
    """Reject references outside local work items and explicit GitHub context."""
    current = (repo.lower(), issue)
    pending = [ref for ref in references(body, repo) if ref != current]
    if not pending:
        return
    allowed = {current}
    with journal.connect(path) as conn:
        for row in conn.execute("SELECT issue_number,evidence_refs FROM work_items WHERE task_ref=?",
                                (f"{repo}#{issue}",)):
            if row["issue_number"] is not None:
                allowed.add((repo.lower(), row["issue_number"]))
            for evidence in json.loads(row["evidence_refs"] or "[]"):
                # Internal role metadata is not an outbound reference.
                if isinstance(evidence, str):
                    allowed.update(references(evidence, repo))
    pending = [ref for ref in pending if ref not in allowed]
    if not pending:
        return

    cache = {}

    def read(name, number, comments=False):
        endpoint = f"repos/{name}/issues/{number}" + ("/comments" if comments else "")
        key = (name.lower(), number, comments)
        if key not in cache:
            cache[key] = issue_tree.api(endpoint, paginate=comments, runner=runner)
        return cache[key]

    def context(item, name):
        return references((item["title"] or "") + "\n" + (item["body"] or ""), name)

    def unverified(ref):
        return ValueError(f"reply_scope_unverified:{ref[0]}#{ref[1]}")

    try:
        allowed.update(context(read(repo, issue), repo))
    except (RuntimeError, ValueError, KeyError, TypeError):
        raise unverified(pending[0]) from None
    pending = [ref for ref in pending if ref not in allowed]
    if not pending:
        return
    try:
        for comment in issue_tree.pages(read(repo, issue, comments=True)):
            user = comment["user"]
            if (user["login"] == os.environ.get("COCODB_HUMAN", "oodavy41")
                    and user.get("type") != "Bot"):
                allowed.update(references(comment["body"] or "", repo))
    except (RuntimeError, ValueError, KeyError, TypeError):
        raise unverified(pending[0]) from None
    pending = [ref for ref in pending if ref not in allowed]
    if not pending:
        return
    if kind == "final" and any(name == current[0] for name, _ in pending):
        try:
            with journal.connect(path) as conn:
                for parent, child in conn.execute("""SELECT task_ref,issue_number FROM work_items WHERE lower(task_ref)=?
                    OR lower(task_ref) IN (SELECT lower(task_ref) FROM work_items WHERE issue_number=?
                    AND substr(lower(task_ref),1,instr(task_ref,'#')-1)=?)""", (f"{current[0]}#{issue}", issue, current[0])):
                    allowed.update((current[0], n) for n in (int(parent.rsplit("#", 1)[1]), child) if n is not None)
        except Exception:
            raise unverified(pending[0]) from None
        pending = [ref for ref in pending if ref not in allowed]
    violations = []
    children = None
    for name, number in pending:
        try:
            item = read(name, number)
            if kind == "final" and name == current[0]:
                origin = read(repo, issue)
                parent, target_parent = (_issue_ref(v.get("parent_issue_url") or v.get("parent"), name) for v in (origin, item))
                if _jira_tags(origin) & _jira_tags(item) or parent == (name, number) or target_parent == current or parent is not None and parent == target_parent:
                    continue
                if "title" in item and "body" in item and current in context(item, name):
                    continue
                if children is None:
                    rows = issue_tree.api(f"repos/{repo}/issues/{issue}/sub_issues", paginate=True, runner=runner)
                    children = {_issue_ref(row, repo) for row in issue_tree.pages(rows)} if isinstance(rows, list) else set()
                if (name, number) in children:
                    continue
            bound = current in context(item, name)
        except Exception as exc:
            if kind != "final" and not isinstance(exc, (RuntimeError, ValueError, KeyError, TypeError)):
                raise
            raise unverified((name, number)) from None
        if not bound:
            violations.append(f"{name}#{number}")
    if violations:
        raise ValueError("reply_scope_violation:" + ",".join(violations))
