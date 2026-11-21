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


def check(path, repo, issue, body, runner=None):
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
    violations = []
    for name, number in pending:
        try:
            bound = current in context(read(name, number), name)
        except (RuntimeError, ValueError, KeyError, TypeError):
            raise unverified((name, number)) from None
        if not bound:
            violations.append(f"{name}#{number}")
    if violations:
        raise ValueError("reply_scope_violation:" + ",".join(violations))
