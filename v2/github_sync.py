"""Deterministic GitHub admission, quote routing and marked outbound comments."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import os
import re
import subprocess
from urllib.parse import quote, urlencode

from . import labels
from .store import dumps, issue_key, now_ms
from .usage import USAGE_MARKER, footer, with_footer

OWNER = "oodavy41"
BOT = "cocoDB-bot"
ISSUE_EVENT_PAGE_LIMIT = 5
CHILD_READBACK_TIMEOUT_MS = 10 * 60 * 1000
LOG = logging.getLogger(__name__)
OP_MARKER = re.compile(r"<!--\s*cocodb:v2 op=([A-Za-z0-9_-]+)\s*-->")
CHILD_MARKER = re.compile(r"<!--\s*cocodb:v2 child=([A-Za-z0-9_-]+)\s*-->")
HTML_COMMENT = re.compile(r"<!--.*?-->", re.S)
# Stable colours keep each dimension consistent wherever it is attached.
LABEL_COLORS = {"proj": "1d76db", "branch": "5319e7", "type": "fbca04"}
LABEL_DIMENSIONS = ("proj", "branch", "type")
# A repository label list is small; three pages of 100 is a bound, not a guess.
LABEL_PAGES = 3


class GhError(RuntimeError):
    def __init__(self, message, *, status=None):
        super().__init__(message)
        self.status = status


class Gh:
    """One isolated gh outlet; all mutation requires the canonical bot identity."""

    def __init__(self, config_dir=None):
        directory = (config_dir or os.getenv("COCODB_GH_CONFIG_DIR") or os.getenv("GH_CONFIG_DIR")
                     or "/home/cclt/.config/gh-cocodb-agent")
        # Do not inherit GH/GITHUB tokens, endpoint overrides or debug flags.
        # gh itself opens the explicitly selected credential configuration.
        self.env = {key: value for key in ("PATH", "HOME", "LANG", "LC_ALL")
                    if (value := os.getenv(key)) is not None}
        self.env.update(GH_CONFIG_DIR=os.path.abspath(os.path.expanduser(str(directory))),
                        GH_HOST="github.com", GH_PROMPT_DISABLED="1",
                        GH_NO_UPDATE_NOTIFIER="1", GH_TELEMETRY="false")
        self._bot_verified = False

    def _call(self, method, path, body=None, *, jq=None):
        args = ["gh", "api", "--hostname", "github.com", "--method", method,
                "-H", "Accept: application/vnd.github+json",
                "-H", "X-GitHub-Api-Version: 2026-03-10", path]
        if jq:
            args.extend(["--jq", jq])
        if body is not None:
            args.extend(["--input", "-"])
        try:
            result = subprocess.run(args, input=dumps(body) if body is not None else "",
                                    text=True, capture_output=True, timeout=120, env=self.env)
        except (OSError, subprocess.TimeoutExpired):
            raise GhError("gh request unavailable") from None
        if result.returncode:
            match = re.search(r"\bHTTP\s+(\d{3})\b", result.stderr or "")
            code = int(match[1]) if match else None
            status = code if code is not None and 400 <= code < 600 else None
            if status is None:
                try:
                    payload = json.loads(result.stdout or "")
                except ValueError:
                    payload = None
                if isinstance(payload, dict):
                    out_code = payload.get("status")
                    if type(out_code) is int and 400 <= out_code < 600:
                        status = out_code
            raise GhError(f"gh {method} failed ({result.returncode})"
                          + (f" HTTP {status}" if status else ""), status=status)
        return result.stdout

    def require_bot(self):
        if not self._bot_verified:
            if self._call("GET", "user", jq=".login").strip() != BOT:
                raise GhError("automation writes require the cocoDB-bot identity")
            self._bot_verified = True
        return BOT

    def request(self, method, path, body=None):
        if method not in ("GET", "HEAD"):
            self.require_bot()
        try:
            return json.loads(self._call(method, path, body))
        except ValueError:
            raise GhError("gh returned invalid JSON") from None


@dataclass(frozen=True)
class Route:
    action: str
    question: str = ""
    advisor: dict | None = None
    comment_id: int | None = None
    detail: str = ""


def parts(body, *, preserve_code=False):
    """Unquoted text and contiguous Markdown quote blocks."""
    own, quotes, block = [], [], []
    fence = None
    for line in body.splitlines():
        stripped = line.lstrip()
        if stripped.startswith(("```", "~~~")):
            marker = stripped[:3]
            if fence in (None, marker):
                fence = None if fence else marker
            if preserve_code:
                own.append(line)
            continue
        if fence:
            if preserve_code:
                own.append(line)
            continue
        if stripped.startswith(">"):
            block.append(stripped[1:].lstrip())
        else:
            if block:
                quotes.append("\n".join(block).strip())
                block = []
            own.append(line)
    if block:
        quotes.append("\n".join(block).strip())
    return "\n".join(own).strip(), quotes


def advisor_metadata(body):
    found = []
    for comment in HTML_COMMENT.findall(body):
        fields = dict(re.findall(r"([a-z_]+)=([^\s<>]+)", comment[4:-3]))
        if {"advisor", "backend", "session"} <= fields.keys():
            found.append(fields)
    return found[0] if len(found) == 1 else None


def _bot_comment(comment):
    return (comment.get("user") or {}).get("login", "").casefold() == BOT.casefold()


def route_quote(body, comments):
    question, quotes = parts(body, preserve_code=True)
    if not quotes:
        return None
    candidates = []
    quote = "\n".join(quotes)
    explicit = set(re.findall(r"#issuecomment-(\d+)", quote))
    embedded = advisor_metadata(quote)
    for comment in comments:
        if not _bot_comment(comment):
            continue
        original = comment.get("body") or ""
        meta = advisor_metadata(original)
        if not meta:
            continue
        visible = HTML_COMMENT.sub("", original).strip()
        if explicit and str(comment["id"]) not in explicit:
            continue
        if embedded:
            match = all(embedded.get(k) == meta[k] for k in ("advisor", "backend", "session"))
        elif explicit:
            match = True
        else:
            match = any(q and HTML_COMMENT.sub("", q).strip()
                        and HTML_COMMENT.sub("", q).strip() in visible for q in quotes)
        if match:
            candidates.append((comment, meta))
    if len(candidates) > 1 or (embedded and not candidates):
        return Route("needs-human", detail="quote does not identify a unique canonical advisor comment")
    if not candidates:
        return None
    comment, meta = candidates[0]
    action = "owner-advisor-new-generation" if meta.get("status") == "closed" else "advisor-reply"
    return Route(action, question=question, advisor=meta, comment_id=comment["id"])


def route_event(event, *, exists, comments=()):
    actor = event.get("actor", "").casefold()
    # Closure is a GitHub state observation for an existing binding, not input
    # admission. Bot-authored Issues/comments still cannot feed themselves.
    bot = actor == BOT.casefold() or event.get("actor_type") == "Bot" or actor.endswith("[bot]")
    if (event.get("kind") == "closed" and exists and not event.get("is_pr")
            and (bot or actor == OWNER.casefold())):
        return (Route("close") if event.get("issue_state") == "closed" else
                Route("ignore", detail="Issue snapshot is no longer closed"))
    if bot:
        return Route("ignore", detail="bot output is not input")
    if event.get("is_pr"):
        return Route("ignore", detail="pull requests are not Issue inputs")
    if actor != OWNER.casefold():
        return Route("ignore", detail="input is not from the authorized human")
    body = event.get("body") or ""
    kind = event.get("kind")
    if not exists:
        if event.get("issue_state") == "open" and kind in ("issue", "comment"):
            return Route("admit")
        return Route("ignore", detail="not an open Issue or comment admission")
    if kind == "comment":
        return route_quote(body, comments) or Route("owner-followup", question=body)
    return Route("ignore")


def _issue_path(task_id):
    repo, number = task_id.rsplit("#", 1)
    issue_key(repo, number)
    return f"repos/{repo}/issues/{int(number)}"


def issue_identity(row):
    prefix = "https://api.github.com/repos/"
    url = row.get("repository_url", "")
    if (not isinstance(url, str) or not url.startswith(prefix)
            or type(row.get("id")) is not int or row["id"] <= 0):
        raise ValueError("GitHub Issue identity not confirmed")
    return issue_key(url[len(prefix):], row["number"])


def _epoch(value):
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000) if value else 0


def _iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class GithubSync:
    def __init__(self, store, gh, usage_reader=None):
        self.store = store
        self.gh = gh
        self.usage_reader = usage_reader
        self._close_snapshots = {}
        # Historical revalidation must never monopolize a control tick after restart.
        self.snapshot_cold = dict.fromkeys(row[0] for row in store.conn.execute("SELECT id FROM tasks ORDER BY rowid"))
        self.snapshot_dirty = set()

    def _pages(self, endpoint, *, max_pages=None, **query):
        page = 1
        while max_pages is None or page <= max_pages:
            params = urlencode({**query, "page": page, "per_page": 100})
            rows = self.gh.request("GET", f"{endpoint}?{params}")
            yield from rows
            if len(rows) < 100:
                return
            page += 1
        LOG.warning("GitHub issue event page limit reached: %s", endpoint)

    def comments(self, task_id):
        return list(self._pages(_issue_path(task_id) + "/comments"))

    def issue(self, task_id):
        row = self.gh.request("GET", _issue_path(task_id))
        if issue_identity(row) != task_id:
            raise ValueError("GitHub Issue identity changed")
        return row

    def closed_issue(self, task_id, *, observed=None):
        """Read the current closure; a historical event cannot close a later cycle."""
        row = self.issue(task_id)
        signature = (row["id"], row.get("state"), row.get("closed_at"), row.get("updated_at"),
                     (row.get("closed_by") or {}).get("login"))
        if self._close_snapshots.get(task_id) != signature:
            self.snapshot_dirty.add(task_id)
            self._close_snapshots[task_id] = signature
        if row.get("state") != "closed":
            return None, "Issue snapshot is no longer closed"
        if "pull_request" in row:
            raise ValueError("pull requests are not Issue closures")
        if not _epoch(row.get("closed_at")) or not (row.get("closed_by") or {}).get("login"):
            raise ValueError("current Issue closure time/actor unconfirmed")
        if observed:
            snapshot = observed.get("issue_snapshot") or {}
            closed_at = snapshot.get("closed_at") or (observed.get("raw") or {}).get("created_at")
            if ((snapshot.get("id") is not None and snapshot["id"] != row["id"])
                    or closed_at and _epoch(closed_at) != _epoch(row["closed_at"])):
                return None, "Issue closure changed since the observed event"
        return row, ""

    def reserve_child(self, op, parent, kind, prefix, *, title=None, body=None, child=None, project_item=None,
                      workspace=None, branch=None, dispatch=None, at=None, rejection=None):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,90}", op):
            raise ValueError("child operation requires a stable id")
        if child:
            if (title is not None or body is not None or child == parent
                    or child.split("/", 1)[0] != parent.split("/", 1)[0]):
                raise ValueError("attach requires a distinct same-owner Issue, without changing its content")
            _issue_path(child)
        else:
            if not title or not title.startswith(prefix + " ") or not body or not body.strip():
                raise ValueError("new child requires a kind-prefixed title and body")
            if CHILD_MARKER.search(body) or OP_MARKER.search(body):
                raise ValueError("preexisting operation marker")
            body = body.rstrip() + f"\n\nParent: {parent}\n\n<!-- cocodb:v2 child={op} -->"
        return self.store.reserve_child(op, dict(parent=parent, kind=kind, prefix=prefix,
                                                title=title, body=body, child=child, project_item=project_item,
                                                workspace=workspace, branch=branch, dispatch=dispatch), at=at,
                                        rejection=rejection)

    def sync_child(self, op, *, now=None):
        """Confirm the native relation without replay; return child and root labels."""
        now = now_ms() if now is None else now
        record = self.store.child_op(op)
        req = record["request"]
        parent = self.issue(req["parent"])
        if parent.get("state") != "open" or "pull_request" in parent:
            raise ValueError("child parent is not an open Issue")
        if req["child"]:
            child = self.issue(req["child"])
        else:
            repo = req["parent"].rsplit("#", 1)[0]
            endpoint = f"repos/{repo}/issues"

            def matches():
                # Native parent membership is the first readback; the repository
                # listing can lag a successful child creation (#98/#99).
                rows = [row for row in self._pages(_issue_path(req["parent"]) + "/sub_issues")
                        if op in CHILD_MARKER.findall(row.get("body") or "")]
                if rows:
                    return rows
                # Fall back to all pages, including untrusted markers.
                return [row for row in self._pages(endpoint, state="all")
                        if op in CHILD_MARKER.findall(row.get("body") or "")]

            rows = matches()
            if not rows and not record.get("create_attempted"):
                self._require_bot()
                record["create_attempted_at"] = record.get("create_attempted_at") or now
                self.store.set_child(op, state="waiting", create_attempted=True,
                                     create_attempted_at=record["create_attempted_at"], detail="create readback pending")
                created = None
                try:
                    created = self.gh.request("POST", endpoint, {"title": req["title"], "body": req["body"],
                                                                 "parent_issue_id": parent["id"]})
                except GhError as exc:
                    if exc.status is not None and 400 <= exc.status < 500 and exc.status not in (408, 429):
                        raise ValueError(f"child create rejected by GitHub (HTTP {exc.status})") from None
                rows = matches()
                if not rows and isinstance(created, dict) and created.get("url"):
                    created_key = issue_identity(created)
                    if created_key.rsplit("#", 1)[0] != repo:
                        raise ValueError("created child is outside the requested repository")
                    if op not in CHILD_MARKER.findall(created.get("body") or ""):
                        raise ValueError("created child marker or identity differs")
                    rows = [self.issue(created_key)]
                    if rows[0]["id"] != created["id"]:
                        raise ValueError("created child marker or identity differs")
            if not rows:
                started = record.get("create_attempted_at")
                if started is None:
                    self.store.set_child(op, create_attempted_at=now)
                elif now - started >= CHILD_READBACK_TIMEOUT_MS:
                    raise ValueError("child creation unconfirmed after 10 minutes; no replay")
                self.store.set_child(op, state="waiting", detail="child creation unconfirmed; no replay")
                return None
            if len(rows) != 1 or not _bot_comment(rows[0]):
                raise ValueError("ambiguous or untrusted child operation marker")
            candidate_key = issue_identity(rows[0])
            if candidate_key.rsplit("#", 1)[0] != repo:
                raise ValueError("created child is outside the requested repository")
            child = self.issue(candidate_key)

            def normalized(text):
                return (text or "").replace("\r\n", "\n").rstrip()

            if (child["id"] != rows[0]["id"] or not _bot_comment(child)
                    or child.get("title") != req["title"]
                    or normalized(child.get("body")) != normalized(req["body"])):
                raise ValueError("created child marker or identity differs")

        key = issue_identity(child)
        if (key == req["parent"] or "pull_request" in child or child.get("state") != "open"
                or not child.get("title", "").startswith(req["prefix"] + " ")):
            raise ValueError("child Issue state or kind prefix differs")
        existing = self.store.task(key)
        if existing and ((existing["parent_id"], existing["kind"]) != (req["parent"], req["kind"])
                         or existing["metadata"].get("github_issue_id", child["id"]) != child["id"]):
            raise ValueError("child is already bound to a different root, kind or identity")

        candidate = {"key": key, "id": child["id"], "parent_id": parent["id"]}
        if record.get("candidate") and record["candidate"] != candidate:
            raise ValueError("child identity changed during link reconciliation")
        if not record.get("candidate"):
            self.store.set_child(op, candidate=candidate)
        endpoint = _issue_path(req["parent"]) + "/sub_issues"

        def linked():
            rows = [row for row in self._pages(endpoint) if row.get("id") == child["id"]]
            if len(rows) > 1 or (rows and issue_identity(rows[0]) != key):
                raise ValueError("ambiguous native child relation")
            return bool(rows)

        confirmed = linked()
        if not confirmed and not record.get("link_attempted"):
            self._require_bot()
            record["link_attempted_at"] = record.get("link_attempted_at") or now
            self.store.set_child(op, state="waiting", link_attempted=True,
                                 link_attempted_at=record["link_attempted_at"], detail="parent link readback pending")
            try:
                self.gh.request("POST", endpoint, {"sub_issue_id": child["id"], "replace_parent": False})
            except GhError as exc:
                if exc.status is not None and 400 <= exc.status < 500 and exc.status not in (408, 429):
                    raise ValueError(f"child parent link rejected by GitHub (HTTP {exc.status})") from None
            confirmed = linked()
        if not confirmed:
            started = record.get("link_attempted_at")
            if started is None:
                self.store.set_child(op, link_attempted_at=now)
            elif now - started >= CHILD_READBACK_TIMEOUT_MS:
                raise ValueError("native parent link unconfirmed after 10 minutes; no reparent or replay")
            self.store.set_child(op, state="waiting", detail="native parent link unconfirmed; no reparent or replay")
            return None
        self.snapshot_dirty.update((req["parent"], key))
        return child, parent.get("labels", ())

    def _label_exists(self, repository, name):
        """Whether a repository label exists, used to tell a benign race from a failure."""
        try:
            rows = self.gh.request("GET", f"{repository}/labels/{quote(name, safe='')}")
        except GhError:
            return False
        return str((rows or {}).get("name", "")).lower() == name.lower()

    def attach_labels(self, task_id, desired_labels):
        """Attach the labels an Issue is missing; never remove one, never duplicate work.

        A label projects a machine-readable field, so a failure here is a receipt field
        and not a reason to withhold the Issue itself. Returns the applied result.
        """
        desired = [label for label in desired_labels or () if label]
        if not desired:
            return {"attached": [], "skipped": []}
        repo, number = task_id.rsplit("#", 1)
        repository = f"repos/{repo}"
        # Compare normalized labels: case, separators and aliases all fold, so
        # ``proj:VM_dev`` reuses an existing ``proj:vmdev`` instead of twinning it.
        existing, seen = {}, 0
        for row in self._pages(f"{repository}/labels", max_pages=LABEL_PAGES):
            seen += 1
            name = str(row.get("name", ""))
            dimension, _, value = name.partition(":")
            if dimension in LABEL_DIMENSIONS and value:
                existing.setdefault(labels.comparable(name), name)
        # The listing stops at the bound: if it filled every page we cannot prove a label
        # is absent, so creating one risks a twin. Refuse and record why instead.
        complete = seen < LABEL_PAGES * 100
        skipped, wanted = [], []
        for label in desired:
            comparison = labels.comparable(label)
            same = existing.get(comparison)
            if same is None and not complete:
                raise GhError("repository label list truncated; cannot prove the label is absent")
            if same is None:
                self._require_bot()
                try:
                    self.gh.request("POST", f"{repository}/labels",
                                    {"name": label,
                                     "color": LABEL_COLORS.get(label.split(":", 1)[0], "ededed")})
                except GhError:
                    # Only "already exists" is benign here; anything else means the label
                    # was not created, so attaching it now would fail obscurely.
                    if not self._label_exists(repository, label):
                        raise
                existing[comparison] = label
            elif same != label:
                # Same meaning, another spelling: reuse it rather than create a twin.
                skipped.append(label)
                continue
            wanted.append(label)
        row = self.issue(task_id)
        # GitHub returns label objects; the fixture also uses plain strings.
        present = {labels.comparable(str(item.get("name", "") if isinstance(item, dict) else item))
                   for item in row.get("labels", [])}
        todo = [label for label in wanted if labels.comparable(label) not in present]
        if todo:
            self._require_bot()
            try:
                self.gh.request("POST", f"{repository}/issues/{int(number)}/labels", {"labels": todo})
            except GhError as exc:
                # The repository labels exist but none were attached: name them as
                # created, not attached, so the receipt does not claim a write that failed.
                exc.created = todo
                exc.skipped = skipped
                raise
        return {"attached": todo, "skipped": skipped}

    def _require_bot(self):
        self.gh.require_bot()

    def poll(self, repo, now):
        """Start at a new watermark, then poll updated issues, comments and label events."""
        key = f"github:cursor:{repo.lower()}"
        window = self.store.get_kv(key)
        if window is None:
            self.store.set_kv(key, {"baseline": now, "cursor": now})
            return 0
        # GitHub timestamps are second-granular; overlap delayed feed updates.
        since = max(window["baseline"], window["cursor"] - 60_000)

        def fresh(row):
            at = _epoch(row.get("created_at"))
            return at > window["baseline"] and at >= since

        issues = list(self._pages(f"repos/{repo}/issues", state="all", since=_iso(since)))
        by_number = {row["number"]: row for row in issues}
        events = []

        def record(issue, source, kind, actor, *, event_key=None, **fields):
            events.append({
                "key": event_key or f"{kind}:{source['id']}", "repo": repo, "number": issue["number"],
                "kind": kind, "actor": (actor or {}).get("login", ""),
                "actor_type": (actor or {}).get("type", "User"), "title": issue.get("title", ""),
                "issue_state": issue.get("state"), "is_pr": "pull_request" in issue,
                "raw": source, "issue_snapshot": issue, **fields,
            })

        for issue in issues:
            observed = issue_key(repo, issue["number"])
            if self.store.task(observed):
                self.snapshot_dirty.add(observed)
            if fresh(issue):
                record(issue, issue, "issue", issue.get("user"), body=issue.get("body"),
                       labels=[row["name"] for row in issue.get("labels", [])])
            endpoint = f"repos/{repo}/issues/{issue['number']}"
            closed_at = issue.get("closed_at")
            close_event = None
            for event in self._pages(endpoint + "/events", max_pages=ISSUE_EVENT_PAGE_LIMIT):
                if not fresh(event):
                    continue
                if event.get("event") == "labeled":
                    record(issue, event, "label", event.get("actor"),
                           label=(event.get("label") or {}).get("name"))
                elif (event.get("event") == "closed" and issue.get("state") == "closed"
                      and (not closed_at or _epoch(event["created_at"]) == _epoch(closed_at))):
                    if (close_event is None or
                            (_epoch(event["created_at"]), event["id"]) >
                            (_epoch(close_event["created_at"]), close_event["id"])):
                        close_event = event
            closed_at = closed_at or (close_event or {}).get("created_at")
            if issue.get("state") == "closed" and fresh({"created_at": closed_at}):
                # Current issue state and close time are authoritative, even if
                # the bounded event history doesn't reach the closure.
                snapshot = issue
                actor = issue.get("closed_by") or (close_event or {}).get("actor")
                if not actor:
                    snapshot = self.gh.request("GET", endpoint)
                    if (snapshot.get("state") != "closed"
                            or _epoch(snapshot.get("closed_at")) != _epoch(closed_at)):
                        continue
                    actor = snapshot.get("closed_by")
                if not actor:
                    LOG.warning("GitHub Issue closure actor unconfirmed: %s", endpoint)
                source = close_event or {"id": issue["id"], "created_at": closed_at}
                record(snapshot, source, "closed", actor,
                       event_key=f"closed:{issue['id']}:{_epoch(closed_at)}")
        for comment in self._pages(f"repos/{repo}/issues/comments", since=_iso(since)):
            number = int(comment["issue_url"].rsplit("/", 1)[1])
            observed = issue_key(repo, number)
            if self.store.task(observed):
                self.snapshot_dirty.add(observed)
            if not fresh(comment):
                continue
            issue = by_number.get(number) or self.gh.request("GET", f"repos/{repo}/issues/{number}")
            record(issue, comment, "comment", comment.get("user"), body=comment.get("body"))
        # Route lifecycle commands in observed timestamp order, not feed-type order.
        events.sort(key=lambda event: (_epoch(event["raw"].get("created_at")),
                                      event["kind"] == "closed", event["raw"]["id"]))
        count = sum(self.store.record_event(event) for event in events)
        # Advance only after the events have been committed. Overlap is de-duplicated in SQLite.
        self.store.set_kv(key, {"baseline": window["baseline"], "cursor": now})
        return count

    def react(self, task_id, content, *, comment_id=None):
        """Best-effort admission receipt on the triggering Issue or comment."""
        if not re.fullmatch(r"[a-z_+-]{1,32}", content or ""):
            raise ValueError("invalid reaction content")
        self._require_bot()
        repo = _issue_path(task_id).rsplit("/issues/", 1)[0]
        path = (f"{repo}/issues/comments/{int(comment_id)}/reactions" if comment_id is not None
                else _issue_path(task_id) + "/reactions")
        return self.gh.request("POST", path, {"content": content})

    def reserve_post(self, op, task_id, body, *, target=None):
        if not re.fullmatch(r"[A-Za-z0-9_-]+", op) or OP_MARKER.search(body) or USAGE_MARKER in body:
            raise ValueError("invalid outbound operation id or preexisting marker")
        if not re.sub(r"[\s\ufeff\u200b\u200c\u200d]+", "", body):
            raise ValueError("outbound post requires a substantive body")
        target = target or task_id
        _issue_path(target)
        marked = body.rstrip() + f"\n\n<!-- cocodb:v2 op={op} -->"
        return self.store.reserve_post(op, task_id, target, marked)

    def post(self, op, task_id, body, *, target=None):
        self.reserve_post(op, task_id, body, target=target)
        return self.sync_post(op)

    def sync_post(self, op):
        post = self.store.post(op)
        if post["state"] == "posted":
            return post

        def matches():
            return [row for row in self.comments(post["target"])
                    if _bot_comment(row) and op in OP_MARKER.findall(row.get("body") or "")]

        rows = matches()
        if not rows and post["state"] == "pending":
            self._require_bot()
            if op.startswith("sys-"):
                claimed = self.store.begin_post(op, post["body"], post["body"])
            else:
                # Only the controller needs native credentials. A CLI reservation
                # stays credential-free; sample once at the first publication.
                try:
                    usage = footer(self.store, post["task_id"], self.usage_reader, now=now_ms(), op=post["op"])
                except Exception as exc:
                    LOG.warning("outbound usage unavailable: %s", type(exc).__name__)
                    usage = "**任务用量**：N/A\n\n**回复用量**：N/A\n\n**当前用量**：N/A"
                claimed = self.store.begin_post(op, post["body"], with_footer(post["body"], op, usage))
            post = self.store.post(op)
            if claimed:
                try:
                    self.gh.request("POST", _issue_path(post["target"]) + "/comments",
                                    {"body": post["body"]})
                except GhError:
                    pass  # response loss is reconciled by the unique marker, never by reposting
            rows = matches()
        if len(rows) == 1 and rows[0]["body"] == post["body"]:
            self.store.set_post(op, state="posted", detail="", comment_id=rows[0]["id"])
            if self.store.task(post["target"]):
                self.snapshot_dirty.add(post["target"])
        elif rows:
            self.store.set_post(op, state="needs-human", detail="ambiguous outbound marker readback")
        else:
            self.store.set_post(op, state="sending", detail="post not yet confirmed; no replay")
        return self.store.post(op)

    def close_advisor(self, session_id, targets):
        """Mark existing trusted replies closed, preserving backend/session and op metadata."""
        for target in set(targets):
            for comment in self.comments(target):
                if not _bot_comment(comment):
                    continue
                meta = advisor_metadata(comment.get("body") or "")
                if not meta or meta["session"] != session_id or meta.get("status") == "closed":
                    continue
                def replace(match):
                    value = match.group()
                    if advisor_metadata(value) == meta:
                        value = re.sub(r"\s+status=[^\s<>]+", "", value)
                        return value[:-3].rstrip() + " status=closed -->"
                    return value

                body = HTML_COMMENT.sub(replace, comment["body"])
                self._require_bot()
                repo = target.rsplit("#", 1)[0]
                try:
                    self.gh.request("PATCH", f"repos/{repo}/issues/comments/{comment['id']}", {"body": body})
                except GhError:
                    pass
                row = next((row for row in self.comments(target) if row["id"] == comment["id"]), None)
                if not row or not _bot_comment(row) or row["body"] != body:
                    return False
                if self.store.task(target):
                    self.snapshot_dirty.add(target)
        return True
