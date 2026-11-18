"""Keep a person's request on one Issue inside that Issue's own topic.

A person writing "同样将 pr comments 贴到这里" under one Issue means that Issue's own
subject. A worker repointed such a request at unrelated pull requests of the SA's own
development repository, so three things now hold together, all enforced by scripts rather
than prose in the worker notice:

* a generated `回复范围与话题` comment below each SA router/owner brief states the Issue and
  the PRs the ticket bound, which are the only PRs the reply may draw on;
* `bin/cocodb-sa-prod` walls each dispatched ticket to its Issue (the recorded work items
  and the links in the Issue body and comments), so `bridge/review.py` refuses to review
  a development-repository pull request that the Issue never bound;
* the wall state file is the lock: its presence for `owner/name#N` limits review tools.

Nothing here reads credentials. A missing wall means no restriction, so the mechanism
fails open for ordinary tickets and closed only where a person's request was recorded.
"""

import json
import os
from pathlib import Path
import re

# Facts the worker needs to stay on the Issue: the thread and its bound PRs, never the
# scope of the request itself (the assignment already carries that).
FACTS_MARKER = "<!-- cocodb:reply-scope-facts "
# Written by `bin/cocodb-sa-prod` only, never by a worker: the browser-visible wall comment.
WALL_MARKER = "<!-- cocodb:topic-wall: "

SUBJECT = re.compile(r"([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)#([1-9][0-9]*)\Z")
TASK = re.compile(r"github:([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)#([1-9][0-9]*)\Z")
# PR URL paths, e.g. `https://github.com/owner/name/pull/12`; the URL itself delimits them,
# so no lookbehind is used (one would reject every path inside a URL).
PR_LINK = re.compile(r"([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/pulls?/([1-9][0-9]*)")
# A review child records the PR number of the SA's own repository, never another one.
REVIEW_CHILD = re.compile(r"review:([1-9][0-9]*):r[1-9][0-9]*:[0-9a-f]+\Z")
DEVELOPMENT_REPOSITORIES = ("HTMLMediaElement/cocoDB-bridge",)


def enabled():
    """Whether anything is generated at all; `COCODB_REPLY_SCOPE=0` turns the feature off."""
    return os.environ.get("COCODB_REPLY_SCOPE", "1") != "0"


def subject_of(task):
    """The Issue a dispatch `--task` names (`github:owner/name#N`); also accepts `owner/name#N`."""
    match = TASK.fullmatch(task or "") or SUBJECT.fullmatch(task or "")
    return f"{match.group(1)}#{match.group(2)}" if match else None


def bound_prs(refs):
    """The `repo#number` PRs these recorded keys name, as `owner/name#N`.

    An Issue's work items bind a PR either as the value itself (`owner/name#N`) or as a
    review child (`review:N:rR:hex`), whose number belongs to the SA's own development
    repository. Anything else records no binding.
    """
    found = []
    for ref in refs:
        value = str(ref or "")
        if SUBJECT.fullmatch(value):
            if value not in found:
                found.append(value)
            continue
        match = REVIEW_CHILD.fullmatch(value)
        if match:
            for repo in sorted(DEVELOPMENT_REPOSITORIES):
                candidate = f"{repo}#{int(match.group(1))}"
                if candidate not in found:
                    found.append(candidate)
    return found


def linked_prs(text):
    """The `repo#number` PRs a piece of Issue text links."""
    found = []
    for match in PR_LINK.finditer(text or ""):
        value = f"{match.group(1)}#{match.group(2)}"
        if value not in found:
            found.append(value)
    return found


def facts_comment(subject, prs):
    """The `回复范围与话题` comment for `subject` with its bound `repo#number` PRs, or None."""
    match = SUBJECT.fullmatch(subject or "")
    if match is None:
        return None
    lines = [f"- 本工单对应 Issue：{subject}",
             "- 已绑定 PR：" + ("、".join(prs) if prs else "无"),
             "- 允许引用的 PR：本 Issue 绑定的 PR，以及正文或评论里明确链接的 PR；"
             "开发仓库的其它 PR 只是实现手段，不替代回复内容"]
    payload = {"subject": subject, "bindings": list(prs)}
    return ("### 回复范围与话题\n" + "\n".join(lines) + "\n\n" + FACTS_MARKER +
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + " -->")


def facts_bindings(body):
    """The bindings recorded in a `回复范围与话题` comment; [] when it carries none."""
    marker = (body or "").rfind(FACTS_MARKER)
    if marker < 0:
        return []
    end = body.find(" -->", marker)
    if end < 0:
        return []
    try:
        payload = json.loads(body[marker + len(FACTS_MARKER):end])
    except ValueError:
        return []
    bindings = payload.get("bindings") if isinstance(payload, dict) else None
    return [str(item) for item in bindings] if isinstance(bindings, list) else []


def wall_comment(prs):
    """The public topic-wall note for bound PRs; None when the Issue bound none."""
    if not prs:
        return None
    return ("### 回复范围\n本工单只谈本 Issue 的话题，已确认的话题内 PR：" + "、".join(prs) +
            "。\n\n" + WALL_MARKER + ",".join(prs) + " -->")


def walls(body):
    """The PRs a wall comment declares; empty for any comment without a wall."""
    marker = (body or "").rfind(WALL_MARKER)
    if marker < 0:
        return []
    end = body.find(" -->", marker)
    if end < 0:
        return []
    return sorted(item.strip() for item in
                  body[marker + len(WALL_MARKER):end].split(",") if item.strip())


def state_file(state_dir, subject):
    """Where the wall of `subject` lives; refused for anything but `owner/name#N`."""
    match = SUBJECT.fullmatch(subject or "")
    if match is None:
        raise ValueError("subject must be OWNER/NAME#NUMBER")
    # The whole subject is encoded: the repository's `/` becomes `__` and the `#` before
    # the number becomes `__`, so `owner/name#42` never shares a name with `owner#42`
    # whose repository merely ends in the substring `name`.
    name = subject.replace("/", "__").replace("#", "__") + ".json"
    return Path(state_dir) / "reply-scope" / name


def record_wall(state_dir, subject, prs):
    """Durably wall `subject` to `prs`; the file is what `bridge/review.py` reads."""
    path = state_file(state_dir, subject)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({"subject": subject, "bindings": list(prs)}, ensure_ascii=False)
    with open(str(path), "w", encoding="utf-8") as handle:
        handle.write(payload + "\n")
    return path


def walled(state_dir, subject):
    """The walled PRs of `subject`, or None when the Issue carries no wall."""
    try:
        path = state_file(state_dir, subject)
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError):
        return None
    # The recorded subject must be this one: a file that names another Issue never applies.
    if not isinstance(data, dict) or data.get("subject") != subject:
        return None
    bindings = data.get("bindings")
    return [str(item) for item in bindings] if isinstance(bindings, list) else None


def blocked_by_wall(state_dir, task_ref, repo, pr, development_owners):
    """Why a walled Issue may not review this PR, or None.

    The wall only restricts the SA's own development repositories: a review the Issue
    itself bound, or any other repository, is out of its reach.
    """
    subject = subject_of(task_ref)
    if subject is None or state_dir is None:
        return None
    allowed = walled(state_dir, subject)
    if allowed is None or f"{repo}#{int(pr)}" in allowed:
        return None
    if not any(repo == owner or repo.startswith(owner + "/") for owner in development_owners):
        return None
    return (f"{subject} 的回复范围只包括 " + ("、".join(allowed) if allowed else "无") +
            f"；{repo}#{pr} 不在本 Issue 的话题内，不能用它回复 PR 评论请求")
