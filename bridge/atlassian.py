"""Fixed read-only remits and reporting through the existing bridge routes."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
SITES = {"amd": "https://amd.atlassian.net", "amdhub": "https://amd-hub.atlassian.net"}
OBJECTS = {"jira": "getJiraIssue", "page": "getConfluencePage"}
KEYS = {"jira": re.compile(r"[A-Z][A-Za-z0-9_]*-[0-9]+"),
        "page": re.compile(r"[A-Za-z0-9_.:-]{1,120}")}
TITLE = re.compile(r"## Atlassian 只读摘要（(?:amd|amdhub)）")


def site(value):
    value = "amdhub" if value == "amd-hub" else value
    if value not in SITES:
        raise ValueError("站点只能是 amd 或 amdhub（别名 amd-hub）")
    return value


def objects(kind, keys):
    if kind not in OBJECTS:
        raise ValueError("对象类型只能是 jira 或 page")
    if not 1 <= len(keys) <= 2:
        raise ValueError("一次须提供 1 至 2 个对象编号")
    if any(not KEYS[kind].fullmatch(key) for key in keys):
        raise ValueError("对象编号格式不合法")
    return keys


def target(repo, issue):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo) or issue <= 0:
        raise ValueError("目标须为 OWNER/REPO 和正整数 Issue 编号")


def remit(site_value, kind, keys, repo, issue):
    selected = site(site_value)
    objects(kind, keys)
    target(repo, issue)
    skill = Path(os.environ.get("COCODB_ATLASSIAN_SKILL",
                    "/home/cclt/ObsNotes/cc_notes/AGENTS/skills/amd-atlassian"))
    if not skill.is_absolute():
        raise ValueError("COCODB_ATLASSIAN_SKILL 须为绝对路径")
    script = shlex.quote(str(skill / "scripts/amd-atlassian"))
    prefix = f"{script} --site {selected}"
    calls = []
    for key in keys:
        arguments = {"cloudId": SITES[selected],
                     "issueIdOrKey" if kind == "jira" else "pageId": key}
        if kind == "jira":
            arguments.update(fields=["summary", "status", "assignee", "updated", "description"],
                             updateHistory=False)
        calls.append(f"{prefix} call {OBJECTS[kind]} --args " +
                     shlex.quote(json.dumps(arguments, ensure_ascii=False, separators=(",", ":"))))
    body = f"""使用 $amd-atlassian 技能，只读读取指定对象，为 {repo}#{issue} 提供中文摘要。
第一步只执行：
{prefix} status
status 会刷新过期 token 并写 ~/.mcporter。若 status 或调用因 ~/.mcporter / ~/.npm 只读（EROFS/EACCES）失败，立即停止并如实报告；不换调用方式重试，不 auth/logout。refresh token 会轮换，反复刷新可能使凭据失效。
随后逐条执行以下精确只读调用（cloudId 为站点 URL）：
{chr(10).join(calls)}
不换站点重试，不用搜索替代精确读取。硬性只读：不评论、不改状态、不建改删、不上传，不运行 submit/auth/logout；不调用 gh、不在 GitHub 发言。不读取或输出任何凭据、token、cookie、授权头，摘录遇到一并略去。
最终回复即摘要全文，首行必须为：
## Atlassian 只读摘要（{selected}）
每对象一段：KEY 标题 / 状态与关键字段 / 最新进展或结论（含时间）/ 工具返回的链接；失败对象单列错误，不凭印象补内容。
末行必须为：未对 Atlassian 做任何在线写入。
"""
    notice = (ROOT / "deploy/worker-notice.md").read_text(encoding="utf-8")
    if len(body) + 2 + len(notice) > 2500:
        raise ValueError("只读 remit 加执行说明超过 2500 字，请缩短对象编号或分批读取")
    return body


def callback(*argv):
    return subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), *argv],
                          text=True, encoding="utf-8", capture_output=True)


def passthrough(process):
    sys.stdout.write(process.stdout)
    sys.stderr.write(process.stderr)
    return process.returncode


def payload(process):
    value = json.loads(process.stdout)
    if not isinstance(value, dict):
        raise ValueError("bridge 返回值须为 JSON 对象")
    if value.get("status") in ("ok", "alert") and isinstance(value.get("result"), dict):
        return value["result"]
    return value


def read(args):
    selected = site(args.site)
    body = remit(selected, args.object, args.key, args.repo, args.issue)
    revision = args.contract_revision or os.environ.get("COCODB_CONTRACT_REF")
    if not revision:
        raise ValueError("须提供 --contract-revision 或 COCODB_CONTRACT_REF")
    identity = json.dumps([selected, args.object, args.key], separators=(",", ":"))
    sha = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:12]
    directory = Path(args.dir) if args.dir else Path.cwd() / "atlassian-read" / sha
    if not directory.is_absolute():
        raise ValueError("--dir 须为绝对路径")
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".md") as prompt:
        prompt.write(body)
        prompt.flush()
        argv = ["dispatch", "--task", args.task or os.environ.get("COCODB_OWNER_TASK_REF") or
                f"{args.repo}#{args.issue}", "--work-item", f"atlassian:{sha}",
                "--role", "tool_user", "--tier", "flash", "--dir", str(directory),
                "--prompt-file", prompt.name, "--contract-revision", revision,
                "--session-name", f"atlassian-read {selected} {' '.join(args.key)}"]
        if args.machine:
            argv.extend(("--machine", args.machine))
        if args.prepare_only:
            print(json.dumps({"remit": body, "argv": [str(ROOT / "bin/cocodb-bridge-sa"), *argv]},
                             ensure_ascii=False))
            return 0
        directory.mkdir(parents=True, exist_ok=True)
        return passthrough(callback(*argv))


def report(args):
    target(args.repo, args.issue)
    if args.timeout < 0 or args.interval <= 0:
        raise ValueError("timeout 须非负，interval 须为正数")
    deadline = time.monotonic() + args.timeout
    while True:
        inspected = callback("inspect", args.operation_id)
        if inspected.returncode:
            return passthrough(inspected)
        reply = payload(inspected)
        if reply.get("status") == "failed":
            passthrough(inspected)
            return 1
        if reply.get("completed") is True:
            break
        remaining = deadline - time.monotonic()
        if not args.wait or remaining <= 0:
            raise ValueError("读取尚未完成" if not args.wait else "等待只读摘要超时")
        time.sleep(min(args.interval, remaining))
    text = reply.get("assistant_text")
    if not isinstance(text, str) or not text or not TITLE.fullmatch(text.splitlines()[0]):
        raise ValueError("摘要首行须为 ## Atlassian 只读摘要（amd 或 amdhub），未发布")
    if next((line for line in reversed(text.splitlines()) if line.strip()), "") != "未对 Atlassian 做任何在线写入。":
        raise ValueError("摘要非空末行须为「未对 Atlassian 做任何在线写入。」，未发布")
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".md") as summary:
        summary.write(text)
        summary.flush()
        argv = ["task-message", "--repo", args.repo, "--issue", str(args.issue),
                "--kind", "discussion", "--body-file", summary.name]
        if not os.environ.get("COCODB_OWNER_CREDENTIAL"):
            argv.extend(("--role", "worker", "--operation-id", args.operation_id))
        published = callback(*argv)
        if published.returncode:
            return passthrough(published)
        publication = payload(published)
        if publication.get("status") != "sent":
            passthrough(published)
            return 1
        if os.environ.get("COCODB_BRIDGE_DAEMON_MODE") == "1":
            result = {"skipped": "daemon_mode"}
        else:
            try:
                finished = callback("result", args.operation_id, "--outcome", "result_received",
                                    "--summary-file", summary.name)
                result = {"exit_code": finished.returncode, "stdout": finished.stdout,
                          "stderr": finished.stderr}
            except OSError as exc:
                result = {"error": str(exc)}
        print(json.dumps({"status": "sent", "publication": publication, "result": result},
                         ensure_ascii=False))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    reader = commands.add_parser("atlassian-read")
    reporter = commands.add_parser("atlassian-report")
    for command in (reader, reporter):
        command.add_argument("--repo", required=True)
        command.add_argument("--issue", type=int, required=True)
    reader.add_argument("--site", required=True)
    reader.add_argument("--key", action="append", required=True)
    reader.add_argument("--object", default="jira")
    for name in ("dir", "machine", "task", "contract-revision"):
        reader.add_argument("--" + name)
    reader.add_argument("--prepare-only", action="store_true")
    reporter.add_argument("--operation-id", required=True)
    reporter.add_argument("--wait", action="store_true")
    reporter.add_argument("--timeout", type=float, default=1200)
    reporter.add_argument("--interval", type=float, default=15)
    args = parser.parse_args(argv)
    try:
        return read(args) if args.command == "atlassian-read" else report(args)
    except (ValueError, OSError) as exc:
        print(json.dumps({"status": "failed", "error": str(exc)}, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    sys.exit(main())
