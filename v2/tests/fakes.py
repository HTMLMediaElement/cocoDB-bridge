"""Native-shaped fixtures; no credentials, network, shared paths or real hub."""
import json
from copy import deepcopy
from urllib.parse import parse_qs, unquote, urlsplit
from uuid import uuid4


def child_flags(base, role, spawn):
    source = base / "delegate.json"
    source.write_text(json.dumps({"role": role, "resolution": {
        "runtime": spawn["agent"], "execution_target": spawn["model"]}}))
    return ["--delegate-result-file", str(source), "--machine", spawn["machine"], "--directory", spawn["directory"]]


def child_dispatch(run_id):
    return {"run_id": run_id, "spawn": {"machine": "m1", "agent": "codex",
                                       "directory": f"/runs/{run_id}"},
            "prompt": "Fixture child work"}


class Clock:
    def __init__(self):
        self.ms = 1_800_000_000_000

    def __call__(self):
        return self.ms

    def advance(self, ms):
        self.ms += ms


class FakeHub:
    def __init__(self, clock):
        self.clock = clock
        self.sessions = {}
        self.messages = {}
        self.turns = {}
        self.waits = {}
        self.states = {}
        self.epochs = {}
        self.calls = []
        self.spawn_mode = "ok"
        self.archive_mode = "ok"
        self.resume_mode = "ok"
        self.effort_mode = "ok"
        self.events = []
        self.usage_summary = None
        self.usage_quotas = None

    def add_session(self, sid="s1", path="/runs/one", machine="m1", active=True):
        self.sessions[sid] = {
            "id": sid, "metadata": {"path": path, "machineId": machine, "lifecycleState": "running"},
            "active": active, "thinking": False, "backgroundTaskCount": 0,
        }
        self.messages[sid] = []
        self.turns[sid] = []
        self.waits[sid] = []
        self.states[sid] = {"queuedLocalIds": [], "indeterminateLocalIds": [], "invokedLocalMessages": []}
        self.epochs[sid] = 0
        return self.sessions[sid]

    def add_message(self, sid, role, text, *, local_id=None, at=None, invoked=None, content=None):
        row = {
            "id": f"{sid}-{len(self.messages[sid]) + 1}", "seq": len(self.messages[sid]) + 1,
            "createdAt": self.clock() if at is None else at, "localId": local_id,
            "invokedAt": invoked, "content": {"role": role, "content": content or {"type": "text", "text": text}},
        }
        self.messages[sid].append(row)
        return row

    def invoke(self, sid, local_id):
        self.clock.advance(50)
        at = self.clock()
        self.states[sid]["queuedLocalIds"].remove(local_id)
        self.states[sid]["invokedLocalMessages"].append({"localId": local_id, "invokedAt": at})
        next(m for m in self.messages[sid] if m["localId"] == local_id)["invokedAt"] = at
        self.sessions[sid]["thinking"] = True
        self.turns[sid] = [{"start": at, "end": None, "endReason": None, "startedBy": "hub_prompt"}]
        return at

    def end(self, sid, reason="idle", *, reply="Native reply", active=True, background=0):
        self.clock.advance(100)
        if reply is not None:
            self.add_message(sid, "agent", "", content={"type": "codex", "data": {"type": "message", "message": reply}})
        self.turns[sid][-1].update(end=self.clock(), endReason=reason)
        self.sessions[sid].update(thinking=False, active=active, backgroundTaskCount=background)

    @staticmethod
    def position(msg):
        return msg["invokedAt"] or msg["createdAt"], msg["seq"]

    def request(self, method, url, body=None, **_options):
        from v2.hapi_client import HubError
        self.calls.append((method, url, deepcopy(body)))
        parsed = urlsplit(url)
        parts = parsed.path.split("/")
        query = parse_qs(parsed.query)
        if parsed.path in ("/api/usage/summary", "/api/usage/quotas"):
            value = self.usage_summary if parsed.path.endswith("summary") else self.usage_quotas
            if value is None:
                raise HubError("usage fixture unavailable", status=403)
            return deepcopy(value)
        if parsed.path == "/api/sessions":
            return {"sessions": deepcopy(list(self.sessions.values()))}
        if parsed.path == "/api/activity":
            return {"sessions": [
                {"id": sid, "turns": deepcopy(self.turns[sid]), "waits": deepcopy(self.waits[sid])}
                for sid in self.sessions
            ]}
        if parts[2] == "machines":
            if self.spawn_mode == "lost-before":
                raise HubError("response lost before registration")
            sid = f"s{len(self.sessions) + 1}"
            created = self.add_session(sid, body["directory"], parts[3])
            created["createdAt"] = self.clock()
            created["metadata"]["startedBy"] = "runner"
            if body.get("agent"):
                created["metadata"]["flavor"] = body["agent"]
            if body.get("model") is not None:
                created["model"] = body["model"]
            if self.spawn_mode == "lost":
                raise HubError("response lost")
            if self.spawn_mode == "twins":
                twin = self.add_session("twin", body["directory"], parts[3])
                twin.update(deepcopy(created), id="twin")
                raise HubError("response lost")
            return {"type": "success", "sessionId": sid}
        if parts[2] != "sessions" or parts[3] not in self.sessions:
            raise HubError("no session", status=404)
        sid = parts[3]
        session = self.sessions[sid]
        tail = "/".join(parts[4:])
        if not tail:
            return {"session": deepcopy(session)}
        if tail == "resume":
            if self.resume_mode == "unavailable":
                raise HubError("no machine online", status=503)
            if self.resume_mode in ("conflict", "conflict-active"):
                if self.resume_mode == "conflict-active":
                    session["active"] = True
                raise HubError("resume unavailable", status=409, code="resume_unavailable")
            if self.resume_mode == "ok":
                session["active"] = True
            return {"type": "success", "sessionId": sid}
        if tail == "archive":
            if self.archive_mode in ("ok", "already"):
                session.update(active=False, thinking=False, backgroundTaskCount=0)
                session["metadata"]["lifecycleState"] = "archived"
            if self.archive_mode != "ok":
                raise HubError("inactive", status=409)
            return {"ok": True}
        if tail == "abort":
            session["thinking"] = False
            return {"ok": True}
        if tail == "model":
            session["model"] = body["model"]
            return {"ok": True}
        if tail == "model-reasoning-effort":
            if self.effort_mode == "400":
                raise HubError("bad effort", status=400)
            if self.effort_mode == "409":
                raise HubError("transient", status=409)
            session["modelReasoningEffort"] = body["modelReasoningEffort"]
            return {"ok": True}
        if tail == "messages/queued-state":
            assert "localIds" in body
            return deepcopy(self.states[sid])
        if tail == "messages" and method == "POST":
            assert session["active"]
            self.add_message(sid, "user", body["text"], local_id=body["localId"])
            self.states[sid]["queuedLocalIds"].append(body["localId"])
            session["thinking"] = True
            return {"ok": True}
        if tail == "messages" and method == "GET":
            rows = sorted(self.messages[sid], key=self.position)
            head = self.position(rows[-1]) if rows else (None, None)
            limit = int(query.get("limit", [50])[0])
            reset = "epoch" in query and int(query["epoch"][0]) != self.epochs[sid]
            if "afterAt" in query and not reset:
                after = (int(query["afterAt"][0]), int(query["afterSeq"][0]))
                until = (int(query["untilAt"][0]), int(query["untilSeq"][0])) if "untilAt" in query else head
                rows = [r for r in rows if self.position(r) > after and self.position(r) <= until]
                selected = rows[:limit]
            else:
                selected = rows[-limit:]
                selected += [r for r in rows if r not in selected and r["localId"] and r["invokedAt"] is None]
            next_after = self.position(selected[-1]) if selected else (None, None)
            return {
                "messages": deepcopy(selected),
                "page": {"epoch": self.epochs[sid], "reset": reset,
                         "snapshotHeadAt": head[0], "snapshotHeadSeq": head[1],
                         "nextAfterAt": next_after[0], "nextAfterSeq": next_after[1],
                         "hasMore": len(rows) > limit},
            }
        raise AssertionError((method, url, body))

    def stream_events(self, path):
        self.calls.append(("SSE", path, None))
        yield from self.events


class FakeGh:
    def __init__(self):
        self.comments = {}
        self.issues = {}
        self.issue_events = {}
        self.calls = []
        self.login = "cocoDB-bot"
        self.lost_response = False
        self.next_id = 100
        self.sub_issues = {}
        self.create_mode = "ok"
        self.link_mode = "ok"
        self.issues_mode = "ok"
        self.repository_labels = []
        self.label_mode = "ok"
        self.reactions = []

    def add_issue(self, number, title, *, body="", login="oodavy41", repo="example/repo", ident=None):
        row = {"number": number, "id": ident if ident is not None else 10000 + number,
               "title": title, "body": body, "state": "open", "labels": [],
               "repository_url": f"https://api.github.com/repos/{repo}",
               "url": f"https://api.github.com/repos/{repo}/issues/{number}",
               "user": {"login": login, "type": "User"}}
        self.issues[number] = row
        return row

    def close_issue(self, number, *, actor="oodavy41", at="2026-12-11T00:00:00Z"):
        row = self.issues[number]
        row.update(state="closed", closed_at=at,
                   closed_by={"login": actor, "type": "Bot" if actor == "cocoDB-bot" else "User"})
        return deepcopy(row)

    def require_bot(self):
        from v2.github_sync import BOT, GhError
        if self.request("GET", "user").get("login") != BOT:
            raise GhError("automation writes require the cocoDB-bot identity")
        return BOT

    def request(self, method, path, body=None):
        from v2.github_sync import GhError
        self.calls.append((method, path, deepcopy(body)))
        route = urlsplit(path).path
        if route == "user":
            return {"login": self.login}
        if method == "PATCH":
            cid = int(route.rsplit("/", 1)[1])
            for comments in self.comments.values():
                for comment in comments:
                    if comment["id"] == cid:
                        comment["body"] = body["body"]
                        return deepcopy(comment)
            raise GhError("unknown comment")
        if route.endswith("/comments"):
            if method == "POST":
                self.next_id += 1
                comment = {"id": self.next_id, "body": body["body"], "user": {"login": self.login, "type": "User"}}
                self.comments.setdefault(route, []).append(comment)
                if self.lost_response:
                    raise GhError("response lost")
                return deepcopy(comment)
            if route.endswith("/issues/comments"):
                # Repository-wide feed for polling.
                replies = []
                for key, comments in self.comments.items():
                    if key.startswith(route[:-len("/comments")] + "/") and key != route:
                        replies.extend(comments)
                return deepcopy(replies)
            return deepcopy(self.comments.get(route, []))
        if route.endswith("/reactions"):
            if method == "POST":
                self.reactions.append((route, body["content"]))
                return {"id": len(self.reactions), "content": body["content"]}
            return []
        if route.endswith("/events"):
            query = parse_qs(urlsplit(path).query)
            page = int(query.get("page", ["1"])[0])
            size = int(query.get("per_page", ["100"])[0])
            start = (page - 1) * size
            return deepcopy(self.issue_events.get(route, [])[start:start + size])
        if route.endswith("/sub_issues"):
            parent = self.issues[int(route.split("/")[-2])]["id"]
            children = self.sub_issues.setdefault(parent, [])
            if method == "POST":
                assert body["replace_parent"] is False
                if isinstance(self.link_mode, int):
                    raise GhError("fixture link failed", status=self.link_mode)
                child_id = body["sub_issue_id"]
                if self.link_mode == "lost-before" or any(child_id in ids for root, ids in self.sub_issues.items()
                                                          if root != parent):
                    raise GhError("link not confirmed")
                if child_id not in children:
                    children.append(child_id)
                if self.link_mode == "lost":
                    raise GhError("link response lost")
                return deepcopy(next(row for row in self.issues.values() if row["id"] == child_id))
            return deepcopy([row for row in self.issues.values() if row["id"] in children])
        if route.endswith("/issues"):
            if method == "POST":
                if isinstance(self.create_mode, int):
                    raise GhError("fixture create failed", status=self.create_mode)
                if self.create_mode == "lost-before":
                    raise GhError("create result unknown")
                number = max(self.issues, default=0) + 1
                row = self.add_issue(number, body["title"], body=body["body"], login=self.login,
                                     repo=route.split("/")[1] + "/" + route.split("/")[2])
                if self.create_mode != "unlinked":
                    self.sub_issues.setdefault(body["parent_issue_id"], []).append(row["id"])
                if self.create_mode == "lost":
                    raise GhError("create response lost")
                return deepcopy(row)
            if self.issues_mode == "lag":
                return []
            query = parse_qs(urlsplit(path).query)
            rows = list(self.issues.values())
            creator = query.get("creator", [None])[0]
            if creator:
                rows = [row for row in rows if row.get("user", {}).get("login") == creator]
            page = int(query.get("page", [1])[0])
            size = int(query.get("per_page", [100])[0])
            return deepcopy(rows[(page - 1) * size:page * size])
        if "/labels/" in route:
            name = unquote(route.rsplit("/", 1)[1])
            if name not in self.repository_labels:
                raise GhError("label not found")
            return {"name": name}
        if self.label_mode == "truncated" and route.endswith("/labels"):
            # A full page that never ends: the reader must not treat it as complete.
            return [{"name": f"pad-{index}-{uuid4().hex}"} for index in range(100)]
        if route.endswith("/labels"):
            if self.label_mode == "lost":
                raise GhError("label response lost")
            if self.label_mode == "exists-race" and method == "POST" and "/issues/" not in route:
                self.repository_labels.append(body["name"])
                raise GhError("label already exists")
            if self.label_mode == "create-failed" and method == "POST" and "/issues/" not in route:
                # The create fails and the label really is absent: not a benign race.
                raise GhError("label create rejected")
            if method == "POST" and "/issues/" in route:
                number = int(route.split("/")[-2])
                issue = self.issues[number]
                for name in body["labels"]:
                    if name not in issue["labels"]:
                        issue["labels"].append(name)
                return deepcopy(issue["labels"])
            if method == "POST":
                if body["name"] in self.repository_labels:
                    raise GhError("label already exists")
                self.repository_labels.append(body["name"])
                return {"name": body["name"]}
            return [{"name": name} for name in self.repository_labels]
        if route.startswith("repos/") and "/issues/" in route:
            return deepcopy(self.issues[int(route.rsplit("/", 1)[1])])
        raise AssertionError((method, path, body))

    def add_comment(self, number, text, *, ident, login="cocoDB-bot", created=None):
        route = f"repos/example/repo/issues/{number}/comments"
        comment = {"id": ident, "body": text, "user": {"login": login, "type": "User"},
                   "issue_url": f"https://api.github.com/repos/example/repo/issues/{number}",
                   "created_at": created}
        self.comments.setdefault(route, []).append(comment)
        return comment
