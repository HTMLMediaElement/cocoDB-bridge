"""Signed GitHub issue comments and human command parsing."""

import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import subprocess
import time

from bridge import journal


ROLES = ("router", "owner", "worker", "control")
KINDS = ("discussion", "brief")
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


def parse_command(comment_body, author_login):
    if author_login != os.environ.get("COCODB_HUMAN", "oodavy41"):
        return None
    first = comment_body.split("\n", 1)[0].rstrip("\r")
    match = COMMAND.fullmatch(first)
    if not match:
        return None
    action = match.group(1).split(" ", 1)[0]
    return {"action": action, "target": match.group(2) or match.group(3)}


def gh_send(repo, issue, body):
    command = os.environ.get("COCODB_GH", "gh-cocodb-agent")
    endpoint = f"repos/{repo}/issues/{issue}/comments"
    result = subprocess.run([command, "api", endpoint, "--method", "POST", "--input", "-"],
                            input=json.dumps({"body": body}), text=True,
                            capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError("GitHub comment send failed")
    try:
        comment_id = json.loads(result.stdout)["id"]
    except (ValueError, KeyError, TypeError):
        raise RuntimeError("GitHub comment response missing id") from None
    return str(comment_id)

def reconcile_comment(path, repo, issue, seq):
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM messages_out WHERE repo=? AND issue=? AND seq=?",
                           (repo, issue, seq)).fetchone()
    if row is None:
        raise ValueError("unknown comment sequence")
    result = subprocess.run([os.environ.get("COCODB_GH", "gh-cocodb-agent"), "api",
        f"repos/{repo}/issues/{issue}/comments", "--paginate", "--slurp"],
        text=True, capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError("GitHub comment list failed")
    for page in json.loads(result.stdout):
        for comment in page:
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


def send(path, repo, issue, role, kind, body, op=None, sender=None):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("repo must be OWNER/NAME")
    if int(issue) <= 0 or role not in ROLES or kind not in KINDS:
        raise ValueError("invalid issue, role, or kind")
    op = op or "-"
    if not re.fullmatch(r"[^\s]+", op):
        raise ValueError("invalid operation ID")
    sha = body_hash(body)
    key = read_key()
    with journal.connect(path, write=True) as conn:
        conn.execute("BEGIN IMMEDIATE")
        pending = conn.execute("""SELECT * FROM messages_out WHERE repo=? AND issue=?
            ORDER BY seq DESC LIMIT 1""", (repo, issue)).fetchone()
        if pending:
            same = (pending["role"], pending["kind"], pending["op"], pending["body_sha"]) == (role, kind, op, sha)
            if not same and pending["comment_id"] is None:
                raise ValueError("unresolved comment send requires retry with original body")
            row = pending if same else None
        else:
            row = None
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
    signed = sign(body, role, kind, op, data["seq"], int(data["created_at"]), key)
    try:
        comment_id = str((sender or gh_send)(repo, issue, signed))
        if not comment_id or comment_id == "None":
            raise ValueError("sender returned no comment ID")
    except Exception:
        return {"status": "unknown", "seq": data["seq"], "comment_id": None}
    with journal.connect(path, write=True) as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("""UPDATE messages_out SET comment_id=? WHERE repo=? AND issue=?
            AND seq=? AND comment_id IS NULL""", (comment_id, repo, issue, data["seq"]))
    return {"status": "sent", "seq": data["seq"], "comment_id": comment_id}
