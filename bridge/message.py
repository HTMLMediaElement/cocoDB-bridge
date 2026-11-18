"""Signed GitHub issue comments and human command parsing."""

import hashlib
import hmac
import os
from pathlib import Path
import re
import time

from bridge import issue_tree, journal, markdown, topic_scope

ROLES = ("router", "owner", "worker", "control")
KINDS = ("discussion", "brief")
MARKER_HEAD = "<!-- cocodb:v1 "
MARKER = re.compile(r"\A(.*)\n\n<!-- cocodb:v1 role=(router|owner|worker|control) "
                    r"kind=(discussion|brief) op=([^\s]+) seq=([1-9][0-9]*) "
                    r"ts=([0-9]+) sig=([0-9a-f]{64}) -->\Z", re.DOTALL)
COMMAND = re.compile(r"\A@(?i:cocoDB-bot) /agent (park|continue|accept|"
                     r"cancel-run ([^\s]+)|stop-ticket ([^\s]+))\Z")

def key_path():
    return Path(os.environ.get("COCODB_HMAC_KEY_FILE", "~/.config/cocodb-bridge/hmac.key")).expanduser()

def init_key(path=None):
    path = Path(path or key_path())
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(os.urandom(32))
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return path

def read_key():
    key = key_path().read_bytes()
    if len(key) != 32:
        raise ValueError("HMAC key must be 32 bytes")
    return key

def body_hash(body):
    return hashlib.sha256(body.encode("utf-8")).hexdigest()

def signature(key, role, kind, op, seq, ts, body):
    canonical = f"v1|{role}|{kind}|{op}|{seq}|{ts}|{body_hash(body)}"
    return hmac.new(key, canonical.encode("utf-8"), hashlib.sha256).hexdigest()

def sign(body, role, kind, op, seq, ts, key):
    sig = signature(key, role, kind, op, seq, ts, body)
    return (f"{body}\n\n<!-- cocodb:v1 role={role} kind={kind} op={op} "
            f"seq={seq} ts={ts} sig={sig} -->")

def verify(body):
    # Whitespace after the marker is outside the signed content (gh/jq append a newline).
    match = MARKER.fullmatch(body.rstrip())
    invalid = {"valid": False, "role": None, "kind": None, "op": None, "seq": None}
    if not match:
        return invalid
    original, role, kind, op, seq, ts, sig = match.groups()
    try:
        valid = hmac.compare_digest(sig, signature(read_key(), role, kind, op,
                                                    int(seq), int(ts), original))
    except (OSError, ValueError):
        valid = False
    if not valid:
        return invalid
    return {"valid": True, "role": role, "kind": kind,
            "op": op, "seq": int(seq)}

def resign(repo, body, comment_id=None, issue=None, title=None, runner=None):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("repo must be OWNER/NAME")
    if (comment_id is None) == (issue is None) or title and issue is None:
        raise ValueError("select one comment or issue")
    number = comment_id if comment_id is not None else issue
    if number <= 0:
        raise ValueError("invalid comment or issue ID")
    endpoint = (f"repos/{repo}/issues/comments/{number}" if comment_id is not None
                else f"repos/{repo}/issues/{number}")
    original = issue_tree.api(endpoint, runner=runner)["body"] or ""
    verified = verify(original)
    if not verified["valid"]:
        raise ValueError("original body has no valid signature")
    marker = MARKER.fullmatch(original.rstrip())
    body = markdown.guarded(body, ignore=(MARKER_HEAD,))
    signed = sign(body, verified["role"], verified["kind"], verified["op"],
                  verified["seq"], int(marker[6]), read_key())
    payload = {"body": signed}
    if title is not None:
        payload["title"] = title
    updated = issue_tree.api(endpoint, "PATCH", payload, runner=runner)
    return {"status": "updated", "id": updated.get("id", number),
            "signature": verify(signed)}

def parse_command(comment_body, author_login):
    if author_login != os.environ.get("COCODB_HUMAN", "oodavy41"):
        return None
    first = comment_body.split("\n", 1)[0].rstrip("\r")
    match = COMMAND.fullmatch(first)
    if not match:
        return None
    action = match.group(1).split(" ", 1)[0]
    return {"action": action, "target": match.group(2) or match.group(3)}

def gh_send(repo, issue, body, runner=None):
    try:
        return str(issue_tree.api(f"repos/{repo}/issues/{issue}/comments", "POST",
                                  {"body": body}, runner=runner,
                                  failure="GitHub comment send failed",
                                  invalid="GitHub comment response missing id")["id"])
    except (KeyError, TypeError):
        raise RuntimeError("GitHub comment response missing id") from None

def reconcile_comment(path, repo, issue, seq, runner=None):
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM messages_out WHERE repo=? AND issue=? AND seq=?",
                           (repo, issue, seq)).fetchone()
    if row is None:
        raise ValueError("unknown comment sequence")
    for comment in issue_tree.pages(issue_tree.api(
            f"repos/{repo}/issues/{issue}/comments", paginate=True,
            runner=runner, failure="GitHub comment list failed")):
        body = comment.get("body", "")
        verified = verify(body)
        match = MARKER.fullmatch(body.rstrip())
        if (verified["valid"] and verified["seq"] == seq and
            (verified["role"], verified["kind"], verified["op"], body_hash(match[1])) ==
            (row["role"], row["kind"], row["op"], row["body_sha"])):
            with journal.connect(path, write=True) as conn:
                conn.execute("UPDATE messages_out SET comment_id=? WHERE repo=? AND issue=? AND seq=?",
                             (str(comment["id"]), repo, issue, seq))
            return {"status": "sent", "seq": seq, "comment_id": str(comment["id"])}
    return {"status": "unknown", "seq": seq, "comment_id": None}

def already_sent(path, repo, issue, role, kind, body, op=None):
    """Return True when an identical body already has a confirmed comment ID."""
    body = markdown.guarded(body)
    with journal.connect(path) as conn:
        return conn.execute("""SELECT 1 FROM messages_out WHERE repo=? AND issue=?
            AND role=? AND kind=? AND op=? AND body_sha=? AND comment_id IS NOT NULL""",
            (repo, issue, role, kind, op or "-", body_hash(body))).fetchone() is not None

def ticket_prs(path, repo, issue):
    """PRs this Issue's own work items bound: its review children and recorded results."""
    with journal.connect(path) as conn:
        rows = conn.execute("SELECT work_item_id, logical_key FROM work_items "
                            "WHERE task_ref=?", (f"{repo}#{issue}",)).fetchall()
    return topic_scope.bound_prs([row["work_item_id"] for row in rows] +
                                 [row["logical_key"] for row in rows])


def existing_reply_scope(repo, issue, runner=None):
    """The reply-scope comment already on this Issue, or None; a read failure is None too."""
    try:
        comments = issue_tree.pages(issue_tree.api(
            f"repos/{repo}/issues/{issue}/comments", paginate=True, runner=runner) or [])
    except Exception:
        return None
    for comment in comments:
        if topic_scope.FACTS_MARKER in ((comment or {}).get("body") or ""):
            return comment
    return None


def reply_scope(path, repo, issue, runner=None):
    """Attach the generated reply-scope comment under a human-facing brief; never fatal.

    The person's request is answered by the reply itself; this companion states which
    PRs belong to the Issue so the worker cannot drift onto another ticket's PRs. It is
    posted once per Issue and only re-stated when the bindings actually changed, so a
    long discussion does not fill the Issue with identical copies. A companion that
    cannot be posted is reported, not raised: the reply already stands.
    """
    if not topic_scope.enabled():
        return {"status": "skipped", "reason": "disabled"}
    prs = ticket_prs(path, repo, issue)
    subject = f"{repo}#{issue}"
    text = topic_scope.facts_comment(subject, prs)
    if text is None:
        return {"status": "skipped", "reason": "not an Issue"}
    existing = existing_reply_scope(repo, issue, runner=runner)
    if existing is not None and topic_scope.facts_bindings(existing["body"]) == prs:
        return {"status": "exists", "comment_id": str((existing or {}).get("id") or "")}
    try:
        return {"status": "sent", "comment_id": str(gh_send(repo, issue, text, runner=runner))}
    except Exception as exc:
        return {"status": "failed", "reason": str(exc)[:200]}


def send(path, repo, issue, role, kind, body, op=None, sender=None, runner=None):
    body = markdown.guarded(body)
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("repo must be OWNER/NAME")
    if int(issue) <= 0 or role not in ROLES or kind not in KINDS:
        raise ValueError("invalid issue, role, or kind")
    op = op or "-"
    if not re.fullmatch(r"[^\s]+", op):
        raise ValueError("invalid operation ID")
    sha = body_hash(body)
    key = read_key()
    with journal.transaction(path) as conn:
        pending = conn.execute("""SELECT * FROM messages_out WHERE repo=? AND issue=?
            ORDER BY seq DESC LIMIT 1""", (repo, issue)).fetchone()
        if pending:
            same = (pending["role"], pending["kind"], pending["op"], pending["body_sha"]) == (role, kind, op, sha)
            if not same and pending["comment_id"] is None:
                raise ValueError("unresolved comment send requires retry with original body")
            row = pending if same else None
        else:
            row = None
        recovering = row is not None
        if row is None:
            seq = conn.execute("SELECT COALESCE(MAX(seq),0)+1 FROM messages_out WHERE repo=? AND issue=?",
                               (repo, issue)).fetchone()[0]
            now = int(time.time())
            conn.execute("""INSERT INTO messages_out
                (repo,issue,seq,role,kind,op,body_sha,comment_id,created_at)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                (repo, issue, seq, role, kind, op, sha, None, now))
            row = conn.execute("SELECT * FROM messages_out WHERE repo=? AND issue=? AND seq=?",
                               (repo, issue, seq)).fetchone()
        data = dict(row)
    if data["comment_id"]:
        return {"status": "sent", "seq": data["seq"], "comment_id": data["comment_id"]}
    if recovering:
        # A previous POST may have succeeded before its ID reached the journal.
        # Only retry after a successful remote listing found no matching comment.
        try:
            reconciled = reconcile_comment(path, repo, issue, data["seq"], runner=runner)
        except Exception:
            return {"status": "unknown", "seq": data["seq"], "comment_id": None}
        if reconciled["status"] == "sent":
            return reconciled
    signed = sign(body, role, kind, op, data["seq"], int(data["created_at"]), key)
    try:
        comment_id = str((sender or gh_send)(repo, issue, signed))
        if not comment_id or comment_id == "None":
            raise ValueError("sender returned no comment ID")
    except Exception:
        return {"status": "unknown", "seq": data["seq"], "comment_id": None}
    with journal.transaction(path) as conn:
        conn.execute("""UPDATE messages_out SET comment_id=? WHERE repo=? AND issue=?
            AND seq=? AND comment_id IS NULL""", (comment_id, repo, issue, data["seq"]))
    return {"status": "sent", "seq": data["seq"], "comment_id": comment_id}
