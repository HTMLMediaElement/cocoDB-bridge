"""Parent Issue -> AGENTSDB task directory, written only through obsidian-mcp-guard."""

from datetime import datetime, timezone
import asyncio
import json
import os
from pathlib import Path
import re
import subprocess

VAULT = Path("/home/cclt/ObsNotes/cc_notes/AGENTS")
GIT = ["git", "-c", "user.name=cocoDB-bot", "-c",
       "user.email=cocoDB-bot@users.noreply.github.com"]
TASK_ID = re.compile(r"task-[a-z0-9][a-z0-9-]{0,80}")
PROJECT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
WORK_ITEM = re.compile(r"issue:[1-9][0-9]*")


def vault():
    return Path(os.environ.get("COCODB_VAULT") or VAULT)


def task_id(title, task):
    """Readable deterministic id, stable when the parent Issue is retitled."""
    number = task.rpartition("#")[2]
    if not number.isdigit():
        raise ValueError("task reference must be owner/name#number")
    slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")[:64].strip("-")
    return f"task-{slug or 'issue'}-i{int(number)}"


def root(project):
    """Owners judge the project; the bridge only confirms it exists in the vault."""
    if not PROJECT.fullmatch(project or ""):
        raise ValueError("project name is not a safe vault project directory")
    path = vault() / "projects" / project / "tasks" / "active"
    if not path.is_dir():
        raise ValueError(f"vault 项目不存在：projects/{project}/tasks/active")
    return path


def note_path(project, directory):
    """`projects/<project>/tasks/active/<task>/README.md`, the one task note of an Issue."""
    if not TASK_ID.fullmatch(directory or ""):
        raise ValueError("task directory name is not safe")
    return root(project) / directory / "README.md"


class Guard:
    """MCP stdio client for obsidian-mcp-guard: one initialize plus one tools/call per write."""

    def call(self, command, **arguments):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client
        env = dict(os.environ, HOST_VAULT_PATH=str(vault().parent), WRITE_VAULT="AGENTS")
        launcher = (os.environ.get("COCODB_VAULT_LAUNCHER")
                    or vault() / "scripts/obsidian_mcp_guard_launch.py")
        params = StdioServerParameters(command="/usr/bin/python3", args=[str(launcher)], env=env)

        async def run():
            async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
                await session.initialize()
                result = await session.call_tool(command, arguments)
                if result.isError:
                    raise RuntimeError(f"vault guard refused {command}")
                content = result.structuredContent or json.loads(
                    "".join(getattr(block, "text", "") for block in result.content) or "{}")
                return content.get("result") if set(content) == {"result"} else content

        try:
            return asyncio.run(asyncio.wait_for(run(), 120))
        except (RuntimeError, ValueError):
            raise
        except Exception as exc:
            raise RuntimeError(f"vault guard call failed: {command}") from exc

    def _source(self, path):
        return "AGENTS/" + Path(path).resolve().relative_to(vault().resolve()).as_posix()

    def read(self, path):
        text = self.call("read_note", source=self._source(path))
        if not isinstance(text, str):
            raise RuntimeError(f"vault read failed: {text}")
        return text

    def _write(self, command, path, **arguments):
        result = self.call(command, source=self._source(path), **arguments)
        error = result.get("error") if isinstance(result, dict) else "unknown"
        if error and error != "already_exists":
            raise RuntimeError(f"vault {command} failed: {error}")
        if not error and not result.get("ok"):
            raise RuntimeError(f"vault {command} failed: unexpected result")
        return result

    def create(self, path, content):
        """Create the note; an existing note is read back and the task is adopted as-is."""
        result = self._write("create_note", path, content=content)
        if result.get("error") == "already_exists":
            return {"status": "existing", "text": self.read(path)}
        return {"status": result.get("action", "created")}

    def update(self, path, content):
        """Replace the whole note (frontmatter and body) with `content`."""
        self._write("update_note", path, content=content, mode="overwrite")
        return {"status": "updated"}


def readme(directory, project, issue, title, body):
    """Task note per templates/task.md; only necessary state is persisted."""
    today, owner, _, number = datetime.now(timezone.utc).strftime("%Y-%m-%d"), *issue.partition("#")
    return "\n".join(["---", "type: task", f"id: {directory}", "status: active",
        "priority: medium", f"created: {today}", f"last_touched: {today}", "related: []",
        "stale_after_days: 14", "tags: [type/task, status/active, priority/medium]", "---", "",
        f"# {title.strip() or directory}", "", "## Outcome / acceptance", "",
        f"- 父 Issue：[{issue}](https://github.com/{owner}/issues/{number})，目标与验收以父 Issue 为准。",
        f"- 归属项目：`{project}`；只保留任务说明、Issue 链接、状态与成果链接，"
        "成果正文在 cocoDB `results/`。", "",
        "## 任务说明", "", body.strip() or "（见父 Issue）", "",
        "## Current gate", "", "- Claim: 已建立任务目录，等待推进。", "- Attempt: 0",
        "- Latest evidence: 无", "- Blocker: 无", "",
        "## Next action", "", "- [ ] 按父 Issue 推进并回填成果链接。", "",
        "## 成果链接", "", "暂无。", ""])


def ensure_task_directory(task, project, issue, title, body, guard=None):
    """Create or adopt the parent Issue task directory; task content is never rewritten."""
    directory = task if TASK_ID.fullmatch(task or "") else task_id(title, issue)
    path = note_path(project, directory)
    result = (guard or Guard()).create(path, readme(directory, project, issue, title, body))
    if f"id: {directory}" not in result.get("text", f"id: {directory}"):
        raise RuntimeError("task directory path is occupied by an unrelated note")
    return {"directory": directory, "path": path, "status": result["status"]}


def _git(*args):
    done = subprocess.run([*GIT, *args], cwd=vault(), text=True, capture_output=True)
    if done.returncode:
        raise RuntimeError(f"vault git {args[0]} failed")
    return done.stdout.splitlines()


def git_commit(path, message):
    """Commit only the given task directory; unrelated working-tree changes stay out."""
    relative = Path(path).resolve().relative_to(vault().resolve())
    if relative.parts[:1] != ("projects",) or "tasks" not in relative.parts:
        raise ValueError("commit scope must be one task directory")
    target = ["--", str(relative)]
    _git("add", "-f", *target)
    files = _git("diff", "--cached", "--name-only", *target)
    if not files:
        return {"status": "unchanged", "files": files}
    _git("commit", "--only", "-m", message, *target)
    return {"status": "committed", "files": files, "sha": _git("rev-parse", "HEAD")[0]}


def after_commit(path, message, runner=None):
    """Commit the task directory; finish_sync owns the bridge sync cursor.

    Retry sync even without a new commit: a previous push may have failed.
    Its --if-changed check skips snapshots that were actually synchronized.
    """
    from bridge.cli import finish_sync
    commit = git_commit(path, message)
    return {"commit": commit, "sync": finish_sync(runner)}


def record_result(project, directory, work_item, url, guard=None):
    """Append a published result link to the owning task note, once."""
    link = f"- [{work_item}]({url})"
    if not WORK_ITEM.fullmatch(work_item or "") or not url.startswith("https://github.com/"):
        return {"status": "skipped"}
    path, guard = note_path(project, directory), guard or Guard()
    text = guard.read(path)
    if f"id: {directory}" not in text:
        return {"status": "skipped", "reason": "note is not this task"}
    lines = text.splitlines()
    index = next((i for i, line in enumerate(lines) if line.strip() == "## 成果链接"), None)
    if index is None or link in lines:
        return {"status": "unchanged" if index else "skipped"}
    end = next((i for i in range(index + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    kept = [line for line in lines[index + 1:end] if line.strip() and line.strip() != "暂无。"]
    guard.update(path, "\n".join(lines[:index + 1] + ["", *kept, link, ""] + lines[end:]))
    return {"status": "updated"}
