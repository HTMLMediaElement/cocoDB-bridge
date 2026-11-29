"""Cross-family PR review and bot merge (no human approval required).

Journal-first: the intent row is written before GitHub or HAPI is touched, so a
rerun reconciles instead of duplicating a review comment, a merge or a worktree
removal. Dispatch and gh access reuse the existing bridge paths, and the recorded
reviewed commit is the only thing an approval can ever be applied to.

State machine (one row per PR in `reviews`):

    planned → dispatched → reviewed → approved ──┐
       ↑          │            │  └→ changes_requested → (next round)
       └──────────┴────────────┘                    └→ blocked after two rounds
    approved → merged (only with a confirmed merge, then the worktree is recycled)

Any move to a new commit invalidates the plan: the recorded head SHA no longer
matches the PR, so the PR must be reviewed again before it can merge.
"""

from pathlib import Path
import json
import os
import re
import shutil
import subprocess
import time
import uuid

from bridge import hapi
from bridge import issue_tree
from bridge import journal, markdown, message
from bridge import owner

# Execution evidence wins over legacy commit hints; the bot is a transport identity.
OPENAI_HINTS = ("codex", "openai", "gpt", "sol")
OPENAI_EMAIL_DOMAINS = ("openai.com",)
COAUTHOR = re.compile(r"^Co-Authored-By:\s*(.+?)\s*<([^>]+)>\s*$", re.M)
TRANSPORT_AUTHORS = re.compile(r"^hapi$|@hapi\.run$", re.I)
# Reviewer identities only; model IDs and backend are resolved for each attempt.
REVIEWERS = {
    "deepseek": {"label": "DeepSeek V4.1 Flash", "family": "other",
                 "role": "crossreview_small", "tier": "flash"},
    "sol": {"label": "Codex sol", "family": "openai",
            "role": "code", "tier": "sol"},
}
REVIEWER_FOR = {"openai": "deepseek", "other": "sol"}
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
SAFE_DIRECTORY = re.compile(r"/[A-Za-z0-9_.\/-]+")
FIELDS = ("task_ref", "work_item_id", "declared_author", "state", "round", "blocked",
          "worktree", "repository_root", "machine", "agent", "flavor", "model",
          "permission_mode", "requested_tier", "effort", "resolver_evidence_json",
          "operation_id", "reviewer", "family", "author_families",
          "reviewer_family", "review_path",
          "reviewed_head", "pending_review", "review_comment_id", "merged_sha",
          "merge_method", "worktree_status", "last_error")
MAX_ROUNDS = 2
PROMPT = """# 跨族审阅：{name} PR #{pr[number]}

你是独立审阅者，作者属于 **{family} 系**，因此由 **{label}** 审阅。
仓库是 {repo}，PR 分支 {pr[head_ref]}（提交 {sha}）合入 {pr[base_ref]}。

## 只读快照（不要修改、不要 git push）
- 改动前：`{base}`
- 改动后：`{head}`
用 `diff -ru {base} {head}` 或分别读取文件审阅。PR 描述在 `{body}`。

## 输出
只写一个文件：`{review}`，格式：

```
# 跨族审阅：{name} PR #{pr[number]} {pr[title]}

- 审阅者：{label}（HAPI 会话）
- 审阅对象：{sha} → {pr[base_ref]}
- 结论：通过 | 有阻断意见

## 验证执行情况
（实际跑过的命令与结果；没跑过的写明未验证。测试命令示例：
 `cd <快照目录> && env -u HAPI_PUBLIC_URL -u COCODB_JOURNAL python3 -m unittest discover -s tests`）

## 发现
### 阻断
（没有就写“无”。给文件:行、问题、为何阻断合并。）

### 非阻断建议
（明确写“不阻断合并”。）

## 风险与遗留
```

审阅要点：是否真正解决所关联 Issue 的要求、超越范围的改动、功能设计与代码整洁（是否复用现有派发、结果登记与 gh 调用，而不是另起一套）、正确性与边界条件（事务/幂等/失败降级/并发中断重跑）、回归与接口兼容、新增测试是否覆盖关键分支且能在旧代码上失败、文档与实现是否一致。代码不设行数上限。结论行只写“通过”或“有阻断意见”之一，其他写法按未通过处理。不要读取或输出任何凭据内容。只用普通读取、shell 和 diff，不要调用任何 MCP 工具或子代理。
写完后在会话里用一段中文回复：结论（通过/有阻断）、阻断条目数、最重要 3 条发现。
"""


class Blocked(Exception):
    """The PR cannot move forward without a person or a new round of author work."""


def _check(condition, message):
    if not condition:
        raise ValueError(message)


def authorize(path, task_ref, action, caller=None):
    """Recheck a daemon actor without installing request credentials in os.environ."""
    if caller is None:
        return owner.require_if_managed(path, task_ref, action)
    with journal.transaction(path) as conn:
        journal.require_caller(conn, caller, task_ref, action)
    return caller


def pr_view(repo, pr, runner=None):
    data = issue_tree.api(f"repos/{repo}/pulls/{pr}", runner=runner,
                          failure="GitHub pull request lookup failed")
    _check(isinstance(data, dict) and data.get("number") == pr,
           "GitHub pull request response is invalid")
    head, base = data.get("head") or {}, data.get("base") or {}
    state = {key: data.get(key) or "" for key in
             ("title", "state", "mergeable_state", "html_url", "body")}
    state.update(number=int(data["number"]), merged=bool(data.get("merged")),
                 draft=bool(data.get("draft")), mergeable=data.get("mergeable"),
                 head_ref=head.get("ref") or "", head_sha=head.get("sha") or "",
                 head_repo=(head.get("repo") or {}).get("full_name") or "",
                 base_repo=(base.get("repo") or {}).get("full_name") or "",
                 base_ref=base.get("ref") or "", base_sha=base.get("sha") or "",
                 author=(data.get("user") or {}).get("login") or "")
    return state


def pages(endpoint, runner=None, failure="GitHub list failed"):
    return issue_tree.pages(issue_tree.api(endpoint, paginate=True, runner=runner,
                                           failure=failure)) or []


def hint_family(hint):
    """Use model tokens, numeric model suffixes and exact email domains."""
    tokens = re.findall(r"[a-z0-9]+", hint.lower())
    model = any(token in OPENAI_HINTS or
                re.fullmatch(r"(?:codex|openai|gpt|sol)\d+[a-z0-9]*", token)
                for token in tokens)
    domains = re.findall(r"@([a-z0-9.-]+)", hint.lower())
    return "openai" if model or any(domain in OPENAI_EMAIL_DOMAINS
                                   for domain in domains) else "other"


def author_family(commits):
    """Return (family, evidence); family is None unless every commit agrees.

    Squashing loses the author from git history, so the executor's recorded
    Co-Authored-By trailer decides. A bot-only commit proves nothing: HAPI workers
    commit as the bot account, so such a PR needs an explicit declaration.
    """
    evidence, families = [], set()
    for commit in commits:
        message = ((commit.get("commit") or {}).get("message")) or ""
        trailers = [item for item in COAUTHOR.finditer(message)
                    if not TRANSPORT_AUTHORS.search(item.group(1) + " " + item.group(2))]
        if trailers:
            evidence.extend(f"Co-Authored-By: {item.group(1)}" for item in trailers)
            hint = " ".join(item.group(1) + " " + item.group(2) for item in trailers).lower()
        else:
            login = (commit.get("author") or {}).get("login") or "unknown"
            evidence.append(f"author: {login}")
            if login.lower() in ("unknown", "", "cocodb-bot"):
                # The bot account is the HAPI transport, not an author family.
                families.add("unknown")
                continue
            hint = login.lower()
        families.add(hint_family(hint))
    if not commits or "unknown" in families:
        return None, evidence
    return (families.pop(), evidence) if len(families) == 1 else (None, evidence)


def lease_repository(lease):
    """Resolve a lease through the service's repository registry."""
    from bridge.fs_helper import repositories
    spec = repositories()["repos"].get(lease["repo_id"], {})
    _check(spec.get("path") == lease["repo"] and
           REPOSITORY.fullmatch(spec.get("remote_repo") or ""), "task_mismatch")
    return spec["remote_repo"]


def author_binding(path, repo, operation_id, caller):
    """Prove a managed code target from the authenticated task's registered lease."""
    op = journal.operation(path, operation_id)
    _check(op["kind"] == "worker" and op["state"] in journal.TERMINAL_STATES,
           "author operation must be a terminal worker")
    _check(op["task_ref"] == caller["task_ref"], "task_mismatch")
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM worktree_leases WHERE lease_id=?",
                           (op.get("lease_id"),)).fetchone()
    _check(row is not None, "lease_mismatch")
    lease = dict(row)
    _check(lease["task_ref"] == op["task_ref"] and
           lease["work_item_id"] == op["work_item_id"] and
           lease.get("operation_id") == operation_id and
           lease["status"] in ("active", "released") and
           lease_repository(lease) == repo,
           "task_mismatch")
    return op, lease


def artifact_identity(task_ref, work_item_id):
    import hashlib
    return hashlib.sha256((task_ref + "\0" + work_item_id).encode()).hexdigest()


def artifact_directory(repo_id, review_id):
    from bridge.fs_helper import repositories
    return Path(repositories()["worktree_root"]) / ".reviews" / repo_id / review_id


def recorded_author_family(path, repo, operation_id, *, caller=None):
    """Prefer execution evidence over commit trailers or a bot git identity."""
    op = author_binding(path, repo, operation_id, caller)[0] if caller else journal.operation(path, operation_id)
    _check((caller is not None or op["task_ref"].startswith(repo + "#")) and op["kind"] == "worker",
           "author operation does not belong to this repository")
    _check(op["state"] in journal.TERMINAL_STATES, "author operation is still live")
    try:
        evidence = json.loads(op["resolver_evidence_json"] or "{}")
    except ValueError:
        evidence = {}
    family = evidence.get("family")
    if family not in ("openai", "claude", "deepseek", "gemini", "google", "other"):
        # Legacy operations predate resolver evidence. The caller must supply
        # an explicit reviewer; no cross-family choice can be inferred.
        return None, ["operation:" + operation_id, "resolver_family:unknown"]
    return ("openai" if family == "openai" else "other"), ["operation:" + operation_id]


def declared_family(declared_author):
    declared = (declared_author or "").strip().lower()
    if not declared:
        return None
    return hint_family(declared)


def select_reviewer(family, declared_author, reviewer=None):
    """The commit may show the bot account; the executor records its own flavor.

    A reviewer of the author's own family is never acceptable: that is the whole
    point of the cross-family rule, so an override that breaks it is refused.
    """
    family = family or declared_family(declared_author)
    if family is None:
        if reviewer in REVIEWERS:
            return reviewer
        raise Blocked("作者族 unknown：需人工选择 --reviewer（或用 --declared-author 声明执行者）")
    chosen = REVIEWER_FOR[family]
    if reviewer:
        _check(reviewer in REVIEWERS, "reviewer must be one of " + ", ".join(sorted(REVIEWERS)))
        if REVIEWERS[reviewer]["family"] == family:
            raise Blocked(f"审阅者 {REVIEWERS[reviewer]['label']} 与作者同族（{family}），违反跨族要求")
        chosen = reviewer
    return chosen


def latest_verdict(reviews):
    """The newest review of this flow; anything unclear is not an approval."""
    matches = [item for item in reviews or [] if "跨族审阅" in (item.get("body") or "")
               and "cocodb-bridge-review" in (item.get("body") or "")]
    if not matches:
        return None, None
    newest = max(matches, key=lambda item: int(item.get("id") or 0))
    state = (newest.get("state") or "").upper()
    if state in ("APPROVE", "APPROVED"):
        verdict = "approved"
    elif state.startswith(("CHANGES_REQUESTED", "REQUEST_CHANGES")):
        verdict = "changes_requested"
    else:
        verdict = "commented"
    return verdict, newest


def tool_root():
    return Path(__file__).resolve().parents[1]


def _plan(path, repo, pr):
    """The journal row of one PR; every step refuses to work without a plan."""
    current = record(path, repo, pr)
    _check(current is not None, "unknown review plan")
    return current


def git(args, cwd, runner=None, check=True, binary=False):
    result = (runner or subprocess.run)(["git", *args], cwd=str(cwd),
                                        text=not binary, capture_output=True, check=False)
    if check and result.returncode:
        raise RuntimeError(f"git {' '.join(args)} failed: {str(result.stderr)[:200]}")
    return result


def snapshot(repo_dir, ref, destination):
    """Export one commit as files. The archive is piped as bytes: PRs may hold any
    binary asset, so nothing may assume the stream is UTF-8 text."""
    git(["fetch", "--prune", "origin"], repo_dir, check=False)
    archive = git(["archive", "--format=tar", ref], repo_dir, binary=True)
    destination.mkdir(parents=True, exist_ok=True)
    if subprocess.run(["tar", "-x", "-C", str(destination)], input=archive.stdout,
                      capture_output=True, check=False).returncode:
        raise RuntimeError("snapshot extraction failed")


def build_prompt(repo, pr, family, reviewer, workdir):
    return PROMPT.format(name=repo.rsplit("/", 1)[-1], repo=repo, pr=pr, family=family,
                         label=reviewer["label"], sha=pr["head_sha"],
                         base=Path(workdir) / "base", head=Path(workdir) / "head",
                         body=Path(workdir) / "pr-body.md",
                         review=Path(workdir) / "review.md")


def parse_verdict(text):
    """Read the one 结论 line. Only an exact, unambiguous value can approve.

    Model output regularly contains 未通过/通过与否, so a substring test would
    approve the opposite of what the reviewer wrote.
    """
    lines = [line.strip() for line in (text if isinstance(text, str) else "").splitlines()]
    found = {re.sub(r"^[-\s]*结论[：:]\s*", "", line).strip() for line in lines
             if re.match(r"^[-\s]*结论[：:]", line)}
    if len(found) != 1:
        return None
    value = found.pop().rstrip("。").strip()
    if value == "通过":
        return "approved"
    if value == "有阻断意见":
        return "changes_requested"
    return None


def publish(repo, pr, body, event, runner=None):
    """Publish one review for the given commit (the caller checked it is the
    reviewed one). event is APPROVE, REQUEST_CHANGES or COMMENT."""
    payload = {"body": markdown.guarded(body), "event": event, "commit_id": pr["head_sha"]}
    return issue_tree.api(f"repos/{repo}/pulls/{pr['number']}/reviews", "POST", payload,
                          runner=runner, failure="GitHub review publish failed")


def find_review(repo, pr, run_tag, runner=None):
    """Locate this flow's already published review of one round, if any."""
    found = [item for item in pages(f"repos/{repo}/pulls/{pr}/reviews", runner=runner,
                                    failure="GitHub review list failed")
             if f"cocodb-bridge-review:{run_tag}" in (item.get("body") or "")]
    return found[-1] if found else None


def merge(repo, pr, methods, runner=None):
    _check(pr["draft"] is False, "PR 仍是草稿，不能合并")
    _check(pr["mergeable"] is not False and
           pr["mergeable_state"] not in ("dirty", "blocked", "unknown"),
           f"PR 不可合并：mergeable={pr['mergeable']} state={pr['mergeable_state']}")
    last = None
    for method in methods:
        try:
            result = issue_tree.api(f"repos/{repo}/pulls/{pr['number']}/merge", "PUT",
                                    {"merge_method": method, "sha": pr["head_sha"]},
                                    runner=runner, failure="GitHub merge failed")
            if result.get("merged"):
                return {"status": "merged", "method": method, "sha": result.get("sha"),
                        "message": result.get("message")}
            last = f"GitHub 未确认合并：{result.get('message') or 'merged=false'}"
        except RuntimeError as exc:
            last = str(exc)
        # Only a confirmed merge counts; anything else is reconciled against GitHub.
        state = pr_view(repo, pr["number"], runner=runner)
        if state["merged"]:
            return {"status": "merged", "method": method, "sha": state["head_sha"],
                    "message": "already merged"}
    raise Blocked(f"合并未确认，已停止：{last}")


def worktree_for(repo_dir, branch):
    listed = git(["worktree", "list", "--porcelain"], repo_dir, check=False).stdout
    entries = {}
    for block in str(listed).split("\n\n"):
        entry = dict(line.split(" ", 1) for line in block.splitlines() if " " in line)
        if entry.get("worktree"):
            entries[entry["worktree"]] = entry.get("branch")
    return next((path for path, ref in entries.items() if ref == f"refs/heads/{branch}"), None)


def remove_worktree(repo_dir, path, branch=None):
    """Recycle the executor's worktree of this branch, and nothing else.

    The worktree is only removed when git reports it on `branch`, so a stale or
    mistyped path can never delete an unrelated executor's directory.
    """
    if not path:
        return {"status": "none", "reason": "no worktree registered for the branch"}
    resolved = Path(path).resolve()
    _check(str(resolved).startswith("/"), "worktree path must be absolute")
    if resolved == Path(repo_dir).resolve() or ".git" in resolved.parts:
        return {"status": "skipped", "reason": "main worktree and git directories are kept"}
    if branch and worktree_for(repo_dir, branch) != str(resolved):
        return {"status": "skipped",
                "reason": f"{resolved} 不是 {branch} 分支的 worktree，保留给其他执行者"}
    for _ in range(2):
        subprocess.run(["git", "worktree", "remove", "--force", str(resolved)],
                       cwd=str(repo_dir), capture_output=True, text=True, check=False)
        if not resolved.exists():
            # Other executors' worktrees may be outside this process's namespace.
            return {"status": "removed", "path": str(resolved)}
    return {"status": "failed", "path": str(resolved)}


def plan_record(path, values):
    with journal.transaction(path) as conn:
        row = conn.execute("SELECT * FROM reviews WHERE repo=? AND pr=?",
                           (values["repo"], values["pr"])).fetchone()
        if not row:
            columns = ["repo", "pr", *FIELDS, "created_at", "updated_at"]
            defaults = {"agent": "dsh", "flavor": "dsh", "permission_mode": "default",
                        "state": "planned", "round": 1, "blocked": 0}
            now = int(time.time())
            # The journal connect() yields rows, so bind by column order explicitly.
            conn.execute("INSERT INTO reviews (%s) VALUES (%s)" % (
                ",".join(columns), ",".join("?" * len(columns))),
                tuple(values[key] if key in ("repo", "pr")
                      else values.get(key, defaults.get(key)) if key in FIELDS else now
                      for key in columns))
    return _update(path, values["repo"], values["pr"],
                   **{k: v for k, v in values.items() if k not in ("repo", "pr")})


def _update(path, repo, pr, update=True, **fields):
    sets = {key: value for key, value in fields.items() if key in FIELDS}
    if not update:
        return record(path, repo, pr)
    if sets:
        sets["updated_at"] = int(time.time())
        with journal.transaction(path) as conn:
            conn.execute("UPDATE reviews SET " + ",".join(key + "=?" for key in sets) +
                         " WHERE repo=? AND pr=?", (*sets.values(), repo, pr))
    return record(path, repo, pr)


def record(path, repo, pr, write=False):
    if write:
        journal.connect(path, write=True).close()
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM reviews WHERE repo=? AND pr=?", (repo, pr)).fetchone()
    return dict(row) if row else None


def records(path, repo=None):
    query, args = ("SELECT * FROM reviews WHERE repo=? ORDER BY pr" if repo
                   else "SELECT * FROM reviews", (repo,) if repo else ())
    with journal.connect(path) as conn:
        return [dict(row) for row in conn.execute(query, args)]


# ---- prepare ---------------------------------------------------------------

def prepare(path, repo, pr, worktree, machine, declared_author=None, base_branch="main",
            repository_root=None, reviewer=None, workdir=None, runner=None,
            author_operation_id=None, *, caller=None, artifacts=None):
    """Verify the PR, pick the cross-family reviewer and export read-only snapshots."""
    _check(isinstance(repo, str) and REPOSITORY.fullmatch(repo), "repo must be OWNER/NAME")
    _check(isinstance(pr, int) and not isinstance(pr, bool) and pr > 0,
           "pr must be a positive integer")
    _check(isinstance(machine, str) and machine.strip(), "machine is required")
    for value, name in ((worktree, "worktree"), (repository_root, "repository-root"),
                        (workdir, "workdir")):
        _check(not value or SAFE_DIRECTORY.fullmatch(str(value)), f"{name} must be an absolute path")
    current = pr_view(repo, pr, runner=runner)
    if artifacts:
        _op, author_lease = author_binding(path, repo, author_operation_id, caller)
        _check(current["head_ref"] == author_lease["branch"], "branch_mismatch")
    if current["base_ref"] != base_branch:
        raise Blocked(f"PR 目标是 {current['base_ref']}，只审阅合并到 {base_branch} 的 PR")
    existing = record(path, repo, pr, write=True)
    if existing:
        authorize(path, existing["task_ref"], "review prepare", caller)
    round_number, blocked = 1, 0
    if existing:
        round_number, blocked = int(existing["round"]), int(existing["blocked"])
        if (blocked >= MAX_ROUNDS or round_number > MAX_ROUNDS or
                round_number == MAX_ROUNDS and existing["state"] == "changes_requested"):
            raise Blocked("已用满两轮阻断修改，需 Owner 决定")
        same_head = existing["reviewed_head"] == current["head_sha"]
        if same_head and existing["state"] != "dispatch_failed":
            if existing["state"] in ("approved", "merged"):
                return dict(existing, already="approved-or-merged")
            directory = Path(existing["review_path"]).parent
            return {"status": existing["state"], "round": round_number,
                    "directory": str(directory), "prompt_file": str(directory / "prompt.md"),
                    "review_file": existing["review_path"], "record": existing}
        # Only an author's response to a blocking verdict consumes another round.
        # Changing the head invalidates approval but does not create a third round.
        if existing["state"] == "changes_requested":
            round_number += 1
    if blocked >= MAX_ROUNDS or round_number > MAX_ROUNDS:
        raise Blocked("已用满两轮阻断修改，需 Owner 决定")
    dispatch_id = uuid.uuid4().hex
    if author_operation_id:
        family, evidence = recorded_author_family(path, repo, author_operation_id, caller=caller)
        review_task_ref = journal.operation(path, author_operation_id)["task_ref"]
    else:
        family, evidence = author_family(pages(f"repos/{repo}/pulls/{pr}/commits", runner=runner,
                                               failure="GitHub commit list failed"))
        review_task_ref = f"{repo}#{pr}"
    authorize(path, review_task_ref, "review prepare", caller)
    reviewer = select_reviewer(family, declared_author, reviewer)
    chosen = REVIEWERS[reviewer]
    resolved = owner.resolve(chosen["role"], chosen["tier"])
    agent = {"codex": "codex", "dsh": "dsh"}.get(resolved["runtime"])
    _check(agent is not None, "review resolver returned unsupported runtime")
    if artifacts:
        resolved = dict(resolved, review_author_operation_id=author_operation_id)
    actual_family = resolved.get("family")
    if actual_family:
        actual_family = "openai" if actual_family == "openai" else "other"
        _check(actual_family == chosen["family"], "review resolver family mismatch")
    _check((agent == "codex") == (chosen["family"] == "openai"),
           "review resolver family mismatch")
    work_item_id = f"review:{pr}:r{round_number}:{dispatch_id}"
    root = Path(repository_root or tool_root()).resolve()
    base_dir = (Path(workdir) if workdir else
                root / "state" / "reviews" / f"{repo.rsplit('/', 1)[-1]}-{pr}")
    # Each round gets its own directory, so a previous review file can never be
    # mistaken for this round's result.
    directory = base_dir if round_number == 1 else base_dir.with_name(base_dir.name + f"-r{round_number}")
    if existing and existing["state"] != "changes_requested":
        # A superseded or timed-out worker may still write its old directory.
        directory = directory.with_name(directory.name + "-" + dispatch_id)
    shown = {"openai": "openai 系", "other": "其他族"}.get(family, "未知族")
    if artifacts:
        directory = Path(artifacts("prepare", dict(current=current, work_item_id=work_item_id,
            family=shown, reviewer=chosen)))
    else:
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "review.md").unlink(missing_ok=True)
        for name, ref in (("base", current["base_sha"] or current["base_ref"]),
                          ("head", current["head_sha"])):
            shutil.rmtree(directory / name, ignore_errors=True)
            snapshot(root, ref, directory / name)
        (directory / "pr-body.md").write_text(current["body"], encoding="utf-8")
        (directory / "prompt.md").write_text(build_prompt(repo, current, shown, chosen, directory), encoding="utf-8")
    prompt_file = directory / "prompt.md"
    values = {"repo": repo, "pr": pr, "machine": machine, "worktree": worktree,
              "task_ref": review_task_ref,
              "work_item_id": work_item_id,
              "repository_root": str(root), "declared_author": declared_author,
              "reviewer": reviewer, "family": family or declared_family(declared_author) or "unknown",
              "author_families": json.dumps([family or declared_family(declared_author) or "unknown"]),
              "reviewer_family": chosen["family"],
              "agent": agent, "model": (json.dumps([resolved["provider"], resolved["execution_target"]],
                                         separators=(",", ":")) if agent == "dsh"
                                         else resolved["execution_target"]),
              "permission_mode": "yolo" if agent == "codex" else "default",
              "requested_tier": chosen["tier"], "effort": resolved["effort"],
              "resolver_evidence_json": json.dumps(resolved, ensure_ascii=False),
              "review_path": str(directory / "review.md"), "state": "planned",
              "round": round_number, "blocked": blocked,
              "reviewed_head": current["head_sha"], "operation_id": None,
              "review_comment_id": None, "pending_review": None, "merged_sha": None,
              "merge_method": None, "worktree_status": None, "last_error": None}
    planned = plan_record(path, values)
    return {"status": "planned", "round": round_number, "reviewer": chosen["label"],
            "reviewer_key": reviewer, "family": shown, "evidence": evidence[:5],
            "head_sha": current["head_sha"], "directory": str(directory),
            "prompt_file": str(prompt_file), "review_file": str(directory / "review.md"),
            "record": planned}


def dispatch_review(path, repo, pr, client, contract_revision, *, caller=None, artifacts=None):
    """Start the Owner-selected reviewer using the prepared execution contract."""
    current = _plan(path, repo, pr)
    caller = authorize(path, current["task_ref"], "review dispatch", caller)
    if current["operation_id"]:
        op = review_operation(path, current)
        return {"status": "already-dispatched", "operation_id": op["operation_id"],
                "operation_state": op["state"], "hapi_url": op["hapi_url"],
                "announcement": announce_session(path, current, op, caller)}
    _check(current["state"] == "planned" and bool(current["review_path"])
           and bool(current["task_ref"]) and bool(current["work_item_id"]),
           "prepare the review first")
    directory = Path(current["review_path"]).parent
    reviewer = REVIEWERS[current["reviewer"]]
    if os.environ.get("COCODB_HAPI_DISPATCH") == "0":
        raise ValueError("hapi_dispatch_disabled")
    from bridge.owner_broker import validate_prompt
    prompt = artifacts("prompt", current) if artifacts else (directory / "prompt.md").read_text(encoding="utf-8")
    validate_prompt(prompt)
    result = hapi.dispatch(
        path, current["task_ref"], current["work_item_id"], current["machine"], current["agent"],
        current["model"], current.get("permission_mode") or "default", str(directory),
        str(directory / "prompt.md"), contract_revision, "reviewer", client,
        session_name_override=f"[{repo.rsplit('/', 1)[-1]}#{pr}] 跨族审阅：{reviewer['label']}",
        effort=current["effort"], requested_tier=current["requested_tier"],
        resolver_evidence=json.loads(current["resolver_evidence_json"]), caller=caller, review_plan=current,
        **({"prompt_text": prompt} if artifacts else {}))
    # start_operation reserved the association before spawn. An acceptance
    # racing the dispatch ACK must not be overwritten by this return path.
    with journal.transaction(path) as conn:
        latest = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (repo, pr)).fetchone()
        if not journal.same_review(latest, current) or latest['operation_id'] != result['operation_id']:
            raise ValueError('review_identity_changed')
        if latest['state'] == 'dispatched' and result['state'] in journal.TERMINAL_STATES and result['state'] != 'completed':
            conn.execute("UPDATE reviews SET state='dispatch_failed',updated_at=? WHERE repo=? AND pr=?",
                         (time.time(), repo, pr))
    return {"status": "dispatched", "operation_id": result["operation_id"],
            "operation_state": result["state"], "hapi_url": result.get("hapi_url"),
            "announcement": announce_session(path, current, result, caller)}


def announce_session(path, current, operation, caller=None):
    """Publish a retryable signed link; failure must never spawn a second reviewer."""
    if not operation.get("hapi_url"):
        return {"status": "pending"}
    try:
        authorize(path, current["task_ref"], "review dispatch", caller)
        body = (f"跨族审阅会话：[打开 HAPI 会话](<{operation['hapi_url']}>)；"
                f"审阅对象：`{current['reviewed_head']}`。由 Owner 发起并回收结论。")
        if message.already_sent(path, current["repo"], current["pr"], "control", "discussion",
                                body, operation["operation_id"]):
            return {"status": "sent"}
        return message.send(path, current["repo"], current["pr"], "control", "discussion",
                            body, op=operation["operation_id"])
    except Exception:
        return {"status": "pending"}


def review_operation(path, current):
    """Require the managed operation from this preparation, not another round."""
    _check(bool(current["operation_id"]), "dispatch the review first")
    op = journal.operation(path, current["operation_id"])
    _check(bool(current["task_ref"]) and bool(current["work_item_id"]) and
           op["task_ref"] == current["task_ref"] and
           op["work_item_id"] == current["work_item_id"] and
           op["slot_id"] == hapi.slot_id(current["task_ref"], current["work_item_id"]) and
           op["machine_id"] == current["machine"] and
           op["local_id"] == "cocodb-" + current["operation_id"],
           "operation is not this round's review dispatch")
    return op


def artifact_head(text, head):
    """The reviewed commit must be explicitly named in the artifact itself."""
    if not isinstance(text, str) or not isinstance(head, str) or not head:
        return False
    heads = [match.group(1) for line in text.splitlines()
             if (match := re.match(r'^\s*[-*]?\s*审阅对象[：:]\s*`?([0-9A-Fa-f]{40,64})`?(?=\s|$)', line))]
    return heads == [head]


def complete_artifact(text, head):
    # These sections are already part of the prepared review prompt. A
    # terminal frame cannot turn a header-only file into a complete review.
    if not artifact_head(text, head) or parse_verdict(text) is None:
        return False
    sections = re.split(r'^##[ \t]+([^\r\n]+)[ \t]*\r?$', text, flags=re.M)
    bodies = {sections[i].strip(): sections[i+1].strip() for i in range(1, len(sections)-1, 2)}
    # A section containing only another Markdown heading is still empty.
    return all(any(line.strip() and not re.match(r'^\s*#{1,6}(?:\s|$)', line)
                   for line in bodies.get(title, '').splitlines())
               for title in ('验证执行情况', '发现', '风险与遗留'))


def _associated_review(conn, current, op):
    if (not current or not op or current['operation_id'] != op['operation_id'] or op['kind'] != 'worker'
            or (current['task_ref'], current['work_item_id'], current['machine']) !=
               (op['task_ref'], op['work_item_id'], op['machine_id'])
            or op['slot_id'] != hapi.slot_id(op['task_ref'], op['work_item_id'])
            or op['local_id'] != 'cocodb-' + op['operation_id']):
        return False
    if op['caller_owner_epoch'] is not None:
        author_id = json.loads(current['resolver_evidence_json'] or '{}').get('review_author_operation_id')
        author = conn.execute('SELECT * FROM operations WHERE operation_id=?', (author_id,)).fetchone()
        if not author or author['kind'] != 'worker' or author['state'] not in journal.TERMINAL_STATES or author['task_ref'] != op['task_ref']:
            return False
        lease = conn.execute('SELECT * FROM worktree_leases WHERE lease_id=?', (author['lease_id'],)).fetchone()
        if (not lease or lease['operation_id'] != author_id or lease['task_ref'] != op['task_ref']
                or lease['work_item_id'] != author['work_item_id'] or lease['status'] not in ('active', 'released')):
            return False
    reservation = conn.execute('SELECT * FROM owner_events WHERE event_id=?',
                               ('review-dispatch:' + op['operation_id'],)).fetchone()
    return not reservation or (reservation['kind'] == 'review_dispatch' and reservation['task_ref'] == op['task_ref']
        and reservation['owner_epoch'] == (op['caller_owner_epoch'] or 0)
        and json.loads(reservation['payload_json']) == journal.review_dispatch_identity(current, op))


def idle_timeout_current(conn, current, op):
    """Unlike successful stale evidence, a timeout requires a current caller."""
    return (current and current['state'] == 'dispatched' and _associated_review(conn, current, op)
            and (op['caller_hapi_session_id'] is None if op['caller_owner_epoch'] is None
                 else bool(op['caller_hapi_session_id']))
            and op['state'] in journal.LIVE_STATES and journal.operation_current(conn, op)
            and hapi.managed_operation_binding(conn, op))


def finish_idle_timeout(conn, expected, op, sample, observation, now, *, incomplete_artifact=None):
    """Atomically fail a proven idle review using the collector's fresh sample."""
    if (not observation or observation['status'] != 'idle_without_result' or not sample
            or observation['observed_at'] != sample['sampled_at'] or observation['state'] != op['state']):
        return None
    progress = max(observation['progress_at'], observation['healthy_at'])
    if (not 0 <= now - sample['sampled_at'] < hapi.REVIEW_IDLE_TIMEOUT_SECONDS
            or now - progress < hapi.REVIEW_IDLE_TIMEOUT_SECONDS
            or hapi.classify_observation(op, sample, review=True,
                                         artifact_incomplete=incomplete_artifact is not None)[0] != 'idle_without_result'):
        return None
    current = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (expected['repo'], expected['pr'])).fetchone()
    row = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
    if (not journal.same_operation(row, op) or row['state'] != op['state']
            or not journal.same_review(current, expected) or not idle_timeout_current(conn, current, row)
            or observation['identity'] != hapi.observation_identity(row)):
        return None  # A valid result/other terminal commit or replacement wins.
    reason = journal.REVIEW_TIMEOUT_REASON
    failure = {'type': 'review-timeout/v1', **journal.review_dispatch_identity(current, row),
        **hapi.observation_identity(row), 'reason': reason, 'state': 'failed', 'outcome': 'error',
        'automatic_delivery': False, 'timeout_seconds': hapi.REVIEW_IDLE_TIMEOUT_SECONDS,
        'observed_at': observation['observed_at'], 'progress_at': observation['progress_at'],
        'healthy_at': observation['healthy_at'], 'failed_at': now,
        'observation_sha256': hapi.digest(json.dumps(sample, ensure_ascii=False, sort_keys=True))}
    if incomplete_artifact is not None:
        failure['incomplete_artifact_sha256'] = incomplete_artifact
    result = journal._finish_operation(conn, row['operation_id'], 'error', reason,
        [*json.loads(row['evidence_refs'] or '[]'), failure], reason=reason, now=now, review_timeout=True)
    _check(conn.execute("UPDATE reviews SET state='dispatch_failed',last_error=?,updated_at=? "
                        "WHERE repo=? AND pr=? AND operation_id=? AND state='dispatched'",
                        (reason, now, current['repo'], current['pr'], row['operation_id'])).rowcount == 1,
           'review_identity_changed')
    journal._operation_audit(conn, 'review-idle-timeout:' + row['operation_id'], row['task_ref'],
                            journal.review_timeout_epoch(row), reason, failure, now)
    return result


def _accepted_ref(current, op, terminal, text):
    return {'type': 'review-result/v1', **{key: op[key] for key in journal.REVIEW_CALLER_IDENTITY},
            **{key: current[key] for key in ('repo', 'pr', 'task_ref', 'work_item_id', 'reviewed_head', 'round', 'review_path')},
            'hapi_session_id': op['hapi_session_id'], 'native_session_id': op['native_session_id'],
            'local_id': op['local_id'], 'artifact_sha256': hapi.digest(text),
            'terminal_seq': terminal['terminal_seq'], 'terminal_sha256': terminal['terminal_sha256']}


def accepted_artifact(current, op):
    accepted = journal.review_result_ref(op)
    if (not accepted or not re.fullmatch(r'[0-9a-f]{64}', accepted.get('artifact_sha256', '')) or
            not re.fullmatch(r'[0-9a-f]{64}', accepted.get('terminal_sha256', '')) or
            type(accepted.get('terminal_seq')) is not int or any(accepted.get(key) != current[key] for key in
                           ('repo', 'pr', 'task_ref', 'work_item_id', 'reviewed_head', 'round', 'review_path'))):
        return None
    if any(accepted.get(key) != op[key] for key in (*journal.REVIEW_CALLER_IDENTITY, 'hapi_session_id', 'native_session_id')):
        return None
    return accepted


def _accepted_receipt(conn, current, op):
    """The result event must retain the same terminal/artifact association.

    The outbox may still be pending or unknown. Its delivery state is not
    a substitute for the immutable result event written at acceptance.
    """
    accepted = accepted_artifact(current, op)
    if not accepted or op['state'] != 'completed':
        return None
    event = conn.execute('SELECT * FROM owner_events WHERE event_id=?',
                         ('worker:' + op['operation_id'],)).fetchone()
    if (not event or event['kind'] != 'worker_result' or event['task_ref'] != op['task_ref']
            or event['owner_epoch'] != (op['caller_owner_epoch'] or 0)):
        return None
    try:
        payload = json.loads(event['payload_json'])
        if (not isinstance(payload, dict) or payload.get('operation_id') != op['operation_id']
                or payload.get('state') != 'completed'
                or payload.get('evidence_refs') != json.loads(op['evidence_refs'] or '[]')):
            return None
    except (TypeError, ValueError):
        return None
    return accepted


def collect_result(path, current, client, *, artifacts=None, caller=None, sample=None, expected=None, unaccepted=None):
    """One observation/acceptance contract for tick, await, and authenticated RPC.

    No network effects inside the journal transaction. A managed review can
    have no native ID; its persisted HAPI managed binding is sufficient for
    identity, never for finality. Old terminal rows are not retroactively
    assigned an acceptance digest.
    """
    op = review_operation(path, current)
    if expected is not None and not journal.same_operation(op, expected, native_optional=True):
        return None
    if caller is not None and (op['caller_slot_role'], op['caller_owner_epoch'], op['caller_hapi_session_id']) != (
            caller['slot_role'], caller['owner_epoch'], caller['hapi_session_id']):
        raise ValueError('stale_owner')
    with journal.connect(path) as conn:
        latest = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (current['repo'], current['pr'])).fetchone()
        if not journal.same_review(latest, current) or not _associated_review(conn, latest, op):
            return None
        if op['state'] == 'completed' and _accepted_receipt(conn, latest, op):
            return op
        if (current['state'] != 'dispatched' or op['state'] not in journal.LIVE_STATES
                or not journal.operation_current(conn, op, allow_stale_caller=True)
                or not hapi.managed_operation_binding(conn, op)):
            return None
    if client is None:
        return None
    sample = sample if sample is not None else hapi.operation_observation(client, op)
    terminal = hapi.review_terminal_evidence(op, sample)
    if terminal is None:
        return None
    if artifacts is not None:
        text = artifacts('review', current)
    elif op['caller_owner_epoch'] is None:
        # An unmanaged legacy CLI prepared its own local artifact (no helper
        # lease). Managed reviews must use the formal helper, never this path.
        file = Path(current['review_path'])
        text = file.read_bytes().decode('utf-8') if file.exists() else None
    else:
        return None
    complete = complete_artifact(text, current['reviewed_head'])
    if not complete and (unaccepted is None or not isinstance(text, str)):
        return None
    # File read occurred between two equal, correlated terminal observations.
    confirmed = hapi.operation_observation(client, op)
    if hapi.review_terminal_evidence(op, confirmed) != terminal:
        return None
    if not complete:
        # Only the unified collector asks for affirmative negative evidence.
        # A helper exception or a changed terminal is not an incomplete file.
        unaccepted.update(sample=confirmed, artifact_sha256=hapi.digest(text))
        return None
    accepted = _accepted_ref(current, op, terminal, text)
    summary = client.safe(terminal['summary'])
    with journal.transaction(path) as conn:
        if caller is not None:
            journal.require_caller(conn, caller, op['task_ref'], 'review await')
        latest = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (current['repo'], current['pr'])).fetchone()
        row = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
        if (not journal.same_review(latest, current) or not journal.same_operation(row, op)
                or not _associated_review(conn, latest, row)):
            return None
        if row['state'] == 'completed' and _accepted_receipt(conn, latest, row) == accepted:
            return dict(row)
        if (latest['state'] != 'dispatched' or row['state'] != op['state'] or row['state'] not in journal.LIVE_STATES
                or not journal.operation_current(conn, row, allow_stale_caller=True)
                or not hapi.managed_operation_binding(conn, row)):
            return None
        if expected is not None and row['worker_credential_hash'] != expected['worker_credential_hash']:
            return None
        result = journal._finish_operation(conn, op['operation_id'], 'result_received', summary,
            [*json.loads(row['evidence_refs'] or '[]'), accepted], review_accept=True)
        _check(_accepted_receipt(conn, latest, result) == accepted, 'review_result_unproven')
        conn.execute("UPDATE reviews SET state='reviewed',last_error=NULL,updated_at=? WHERE repo=? AND pr=?",
                     (time.time(), latest['repo'], latest['pr']))
        return result


def await_review(path, repo, pr, client, deadline, interval=10, *, caller=None, artifacts=None):
    """Compatibility wait over the same durable acceptance used by the tick."""
    while True:
        current = _plan(path, repo, pr)
        actor = authorize(path, current['task_ref'], 'review await', caller)
        if current['state'] in ('approved', 'merged', 'blocked', 'changes_requested', 'needs_review', 'dispatch_failed'):
            return current
        op = review_operation(path, current)
        try:
            result = collect_result(path, current, client, artifacts=artifacts, caller=actor)
        except hapi.HapiError:
            result = None
        authorize(path, current['task_ref'], 'review await', actor)
        if result is not None:
            with journal.connect(path) as conn:
                summary = journal._worker_summary(conn, result, conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?',
                                                  (result['operation_id'],)).fetchone())
            return {'status': 'completed', 'assistant_text': summary, 'record': record(path, repo, pr)}
        if op['state'] in journal.TERMINAL_STATES and op['state'] != 'completed':
            with journal.transaction(path) as conn:
                latest = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (repo, pr)).fetchone()
                if journal.same_review(latest, current) and latest['state'] == 'dispatched' and latest['operation_id'] == op['operation_id']:
                    conn.execute("UPDATE reviews SET state='dispatch_failed',last_error=?,updated_at=? WHERE repo=? AND pr=?",
                                 (op['state'], time.time(), repo, pr))
            return {'status': 'ended', 'assistant_text': None, 'record': record(path, repo, pr)}
        if time.time() >= deadline:
            return {'status': 'timeout', 'assistant_text': None, 'record': record(path, repo, pr),
                    'last_error': 'review_result_unproven'}
        time.sleep(max(1.0, float(interval)))


def apply_review(path, repo, pr, review_file, verdict=None, runner=None, *, caller=None,
                 review_text=None):
    """Publish the verdict for the recorded commit; two blocking rounds stop the flow."""
    current = _plan(path, repo, pr)
    caller = authorize(path, current["task_ref"], "review apply", caller)
    state = pr_view(repo, pr, runner=runner)
    if state["head_sha"] != current["reviewed_head"]:
        # The author pushed after the snapshot was taken: that review is stale.
        _update(path, repo, pr,
                state=current["state"] if current["state"] in ("changes_requested", "blocked") else "planned",
                last_error="PR 在审阅期间有新提交，评审作废，需重新 prepare")
        raise Blocked("PR 已更新到新提交，旧评审不能用于合并")
    if current["state"] in ("approved", "merged", "blocked", "changes_requested", "needs_review"):
        return current
    _check(current["state"] == "reviewed", "await a successful review before apply")
    op = review_operation(path, current)
    _check(op["state"] == "completed" and bool(op["hapi_session_id"]),
           "review dispatch has not completed successfully")
    file = Path(review_file)
    _check(file.resolve() == Path(current["review_path"]).resolve(),
           "review file must belong to this dispatch")
    text = review_text
    if text is None:
        _check(op['caller_owner_epoch'] is None, 'managed review requires helper readback')
        text = file.read_bytes().decode('utf-8') if file.exists() else ''
    _check(bool(text.strip()), "审阅者没有留下评审文件")
    accepted = accepted_artifact(current, op)
    _check(accepted and accepted['artifact_sha256'] == hapi.digest(text) and complete_artifact(text, current['reviewed_head']),
           'review_artifact_mismatch')
    parsed = parse_verdict(text)
    _check(verdict is None or verdict == parsed, 'review_artifact_mismatch')
    with journal.transaction(path) as conn:
        latest = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (repo, pr)).fetchone()
        live = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
        _check(journal.same_review(latest, current) and latest['state'] == 'reviewed' and
               _associated_review(conn, latest, live) and journal.same_operation(live, op) and
               journal.operation_current(conn, live),
               'review identity changed')
        _check(_accepted_receipt(conn, latest, live) == accepted, 'review_artifact_mismatch')
        if caller is not None:
            journal.require_caller(conn, caller, current['task_ref'], 'review apply')
            _check((op['caller_slot_role'], op['caller_owner_epoch'], op['caller_hapi_session_id']) ==
                   (caller['slot_role'], caller['owner_epoch'], caller['hapi_session_id']), 'review caller changed')
    reviewer = REVIEWERS[current["reviewer"]]
    run_tag = (f"{reviewer['label']} · 第 {current['round']} 轮 · "
               f"{current['reviewed_head']} · {current['operation_id']}")
    # Drop the previous bot receipt block so a refreshed body stays readable.
    index = text.find("\n---\n<!-- cocodb-bridge-review:")
    body = ((text if index < 0 else text[:index].rstrip() + "\n") +
            f"\n\n---\n<!-- cocodb-bridge-review:{run_tag} -->\n"
            f"审阅者：{reviewer['label']}（HAPI 会话，跨族审阅）；"
            f"审阅对象：`{current['reviewed_head'][:8]}`（`{current['family']}` 族的作者）。"
            f"评审由 cocoDB-bot 代为发布。" +
            (f"\n审阅会话：[打开 HAPI](<{op['hapi_url']}>)" if op.get("hapi_url") else ""))
    event, outcome = {"approved": ("APPROVE", "approved"),
                      "changes_requested": ("REQUEST_CHANGES", "changes_requested")}.get(
        parsed, ("COMMENT", "needs_review"))
    # A published verdict is final for this round: adopt it instead of posting twice.
    review = find_review(repo, pr, run_tag, runner=runner)
    if review is None:
        authorize(path, current["task_ref"], "review apply", caller)
        with journal.transaction(path) as conn:
            latest = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (repo, pr)).fetchone()
            live = conn.execute('SELECT * FROM operations WHERE operation_id=?', (op['operation_id'],)).fetchone()
            _check(journal.same_review(latest, current) and latest['operation_id'] == op['operation_id']
                   and latest['state'] == 'reviewed' and journal.same_operation(live, op)
                   and journal.operation_current(conn, live) and _accepted_receipt(conn, latest, live) == accepted,
                   'review identity changed')
            if caller is not None:
                journal.require_caller(conn, caller, current['task_ref'], 'review apply')
            if latest['pending_review']:
                raise Blocked('review publication receipt is unresolved')
            conn.execute('UPDATE reviews SET pending_review=?,updated_at=? WHERE repo=? AND pr=?',
                         (f"{current['round']}|{event}", time.time(), repo, pr))
        try:
            review = publish(repo, state, body, event, runner=runner)
        except RuntimeError:
            # Unknown outcome: look for it before retrying, so a lost response cannot
            # publish the same verdict twice.
            review = find_review(repo, pr, run_tag, runner=runner)
            if review is None:
                # Do not erase an ambiguous side-effect reservation.
                raise
    comment_id = review.get("id") if isinstance(review, dict) else None
    fields = {"review_comment_id": str(comment_id) if comment_id else None,
              "pending_review": None, "state": outcome, "round": current["round"]}
    if outcome == "changes_requested":
        fields["blocked"] = min(int(current["blocked"]) + 1, MAX_ROUNDS)
        # Two blocking rounds are the limit; the third review does not start.
        if fields["blocked"] >= MAX_ROUNDS:
            fields.update(state="blocked",
                          last_error="两轮审阅仍有阻断意见，已停止自动流程，需人工决定")
    with journal.transaction(path) as conn:
        latest = conn.execute('SELECT * FROM reviews WHERE repo=? AND pr=?', (repo, pr)).fetchone()
        _check(journal.same_review(latest, current) and latest['operation_id'] == op['operation_id'], 'review identity changed')
        if latest['state'] == 'reviewed':
            fields['updated_at'] = time.time()
            conn.execute('UPDATE reviews SET ' + ','.join(k + '=?' for k in fields) + ' WHERE repo=? AND pr=?',
                         (*fields.values(), repo, pr))
    return record(path, repo, pr)


def finish(path, repo, pr, base_branch="main", methods=("squash", "merge", "rebase"),
           runner=None, *, caller=None, recycler=None):
    """Merge the reviewed commit, then recycle exactly that branch's worktree."""
    current = _plan(path, repo, pr)
    authorize(path, current["task_ref"], "review finish", caller)
    state = pr_view(repo, pr, runner=runner)
    if not state["merged"]:
        if state["state"] != "open":
            raise Blocked(f"PR 状态是 {state['state']}，未合并")
        if current["state"] != "approved":
            raise Blocked(f"审阅状态是 {current['state']}，未通过，不能合并")
        if state["head_sha"] != current["reviewed_head"]:
            raise Blocked("PR 的提交已不同于被审阅的提交，需重新审阅")
        if state["base_ref"] != base_branch:
            raise Blocked(f"目标分支是 {state['base_ref']}，只允许合并到 {base_branch}")
        authorize(path, current["task_ref"], "review finish", caller)
        attempt = merge(repo, state, methods, runner=runner)
        _update(path, repo, pr, merged_sha=attempt.get("sha") or state["head_sha"],
                merge_method=attempt.get("method"), state="merged")
    else:
        _update(path, repo, pr, merged_sha=state["head_sha"], state="merged")
    repo_dir = Path(current["repository_root"] or tool_root())
    authorize(path, current["task_ref"], "review finish", caller)
    result = (recycler(current, state) if recycler else
              remove_worktree(repo_dir, current["worktree"] or
                              worktree_for(repo_dir, state["head_ref"]), branch=state["head_ref"]))
    updated = _update(path, repo, pr, worktree_status=result["status"],
                      last_error="合并成功但 worktree 删除失败"
                      if result["status"] == "failed" else None)
    return {"state": updated["state"], "merged_sha": updated["merged_sha"],
            "merge_method": updated["merge_method"], "worktree": result}


def status(path, repo, runner=None, *, task_ref=None):
    _check(isinstance(repo, str) and REPOSITORY.fullmatch(repo), "repo must be OWNER/NAME")
    items = [item for item in records(path, repo) if task_ref is None or item["task_ref"] == task_ref]
    for item in items:
        if item.get("operation_id"):
            item["hapi_url"] = journal.operation(path, item["operation_id"])["hapi_url"]
        try:
            state = pr_view(repo, item["pr"], runner=runner)
        except Exception as exc:
            item["pr_state"] = "unavailable"
            item["last_error"] = item["last_error"] or str(exc)[:200]
            continue
        item["pr_state"] = "merged" if state["merged"] else state["state"]
        item["pr_head"] = state["head_sha"]
        item["pr_mergeable_state"] = state["mergeable_state"]
        if state["head_sha"] != item["reviewed_head"]:
            item["stale"] = "PR 有新提交，已记录的评审不再适用"
    return {"repo": repo, "reviews": items}


def undo(path, repo, pr, reason, runner=None, *, caller=None):
    """Drop this tool's plan for one PR so a fresh plan can be made.

    Never touches GitHub: a published review or a merged PR is final, and only a
    plan that has published nothing can be removed.
    """
    current = _plan(path, repo, pr)
    authorize(path, current["task_ref"], "review undo", caller)
    _check(current["state"] in ("planned", "dispatched", "reviewed"),
           f"已发布评审或已合并的状态（{current['state']}）不能回退")
    _check(not current["review_comment_id"], "this plan already published a review")
    _check(isinstance(reason, str) and reason.strip(), "reason is required")
    with journal.transaction(path) as conn:
        conn.execute("DELETE FROM reviews WHERE repo=? AND pr=?", (repo, pr))
    return {"status": "removed", "repo": repo, "pr": pr, "reason": reason}
