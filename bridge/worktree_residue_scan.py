#!/usr/bin/env python3
"""Read-only periodic sweep of configured worktree and baseline residue roots.

Report apparent root/child sizes, gone or broken worktree registrations,
dirty/nested checkouts, Git-ignored capacity, baseline residue and L2 age.
Only inspect Git metadata and files; never reclaim or change a checkout.
The optional output report is written outside the scanned trees.

Exit codes: 0 no alert, 2 soft, 3 hard (hard root budget reached),
1 scan or notification failure.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
from fnmatch import fnmatchcase
import json
import math
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_SOFT = 2
EXIT_HARD = 3
SCHEMA = "cocodb-residue-scan/v1"
GB = 1 << 30
DEFAULT_ALLOWLIST = ["dtc", "meson", "keycodemapdb", "openclaw", "subprojects/*"]
DEFAULT_THRESHOLDS = {
    "soft_gb": 0, "hard_gb": 0, "max_share": 0.35, "child_gb": 0,
    "ignored_worktree_bytes": 0, "ignored_root_bytes": 0, "residue_bytes": 0,
    "session_age_days": 0,
}


class ScanError(ValueError):
    pass


class ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        self.print_usage(sys.stderr)
        self.exit(EXIT_ERROR, f"{self.prog}: error: {message}\n")


def read_env():
    env = os.environ.copy()
    # Always inspect the checkout passed to git -C, not the invoking Git hook's
    # index/worktree. Disable optional index refreshes and fsmonitor hooks.
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR",
                "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES",
                "GIT_PREFIX", "GIT_NAMESPACE", "GIT_CONFIG_PARAMETERS"):
        env.pop(key, None)
    env.update(GIT_OPTIONAL_LOCKS="0", LC_ALL="C", PYTHONDONTWRITEBYTECODE="1",
               GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="core.fsmonitor",
               GIT_CONFIG_VALUE_0="false")
    return env


def run(args, cwd=None, timeout=180):
    try:
        proc = subprocess.run(args, cwd=cwd, capture_output=True, timeout=timeout,
                              env=read_env())
    except (OSError, subprocess.SubprocessError) as exc:
        return 127, "", str(exc)
    # Do not translate line endings or lose non-UTF-8 Git pathnames.
    return proc.returncode, os.fsdecode(proc.stdout), os.fsdecode(proc.stderr)


def git(cwd, *args, timeout=180):
    return run(["git", "-C", str(cwd), *args], timeout=timeout)


def du(path: Path) -> dict:
    """Apparent bytes below ``path`` (device-local), with completeness.

    ``.git`` is not excluded: linked-worktree gitdir files are tiny, while a
    nested full clone inside a task directory is residue the sweep must see.
    """
    # A partial failure (unreadable 000 dir inside an overlay upper) still prints
    # the bytes it measured and exits 1: keep them and report the gap as a flag.
    rc, out, err = run(["du", "-sbx", "--", str(path)], timeout=900)
    if rc not in (0, 1):
        raise ScanError(f"du failed: {path}: {err}")
    size = int(out.split("\t", 1)[0]) if out.strip() else -1
    return {"size_bytes": size, "size_complete": rc == 0 and size >= 0}


def load_config(args):
    config_path = args.config.expanduser().resolve()
    config = json.loads(config_path.read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise ScanError("config must be a JSON object")

    def path(value):
        if not isinstance(value, str) or not value.strip():
            raise ScanError("config paths must be non-empty strings")
        return (config_path.parent / Path(os.path.expandvars(value)).expanduser()).resolve()

    def paths(key):
        values = config.get(key, [])
        if not isinstance(values, list):
            raise ScanError(f"{key} must be a list of paths")
        return list(dict.fromkeys(path(v) for v in values))

    roots = config.get("roots")
    if not isinstance(roots, dict) or not roots or any(not name for name in roots):
        raise ScanError("roots must be a non-empty object of name: path")
    args.roots = {name: path(value) for name, value in roots.items()}
    args.source_trees = paths("source_trees")
    args.registry_repos = paths("registry_repos")
    args.baseline_script = path(config.get("baseline_script", "~/dev/VM_dev/docker/scripts/baseline_overlay.py"))
    args.nested_allowlist = config.get("nested_allowlist", DEFAULT_ALLOWLIST)
    if not isinstance(args.nested_allowlist, list) or not all(
            isinstance(p, str) and p for p in args.nested_allowlist):
        raise ScanError("nested_allowlist must be a list of non-empty strings")
    depth = args.nested_depth if args.nested_depth is not None else config.get("nested_depth", 2)
    if type(depth) is not int or depth < 0:
        raise ScanError("nested_depth must be a non-negative integer")
    args.nested_depth = depth
    thresholds = config.get("thresholds", {})
    if not isinstance(thresholds, dict) or thresholds.keys() - DEFAULT_THRESHOLDS.keys():
        raise ScanError("unknown or invalid thresholds")
    for key, default in DEFAULT_THRESHOLDS.items():
        value = getattr(args, key, None)
        if value is None:
            value = thresholds.get(key, default)
        if (type(value) not in (int, float) or not math.isfinite(value) or value < 0
                or (key.endswith("_bytes") and type(value) is not int)
                or (key == "max_share" and value > 1)):
            raise ScanError(f"invalid threshold: {key}")
        setattr(args, key, value)
    if args.soft_gb and args.hard_gb and args.soft_gb > args.hard_gb:
        raise ScanError("soft_gb must not exceed hard_gb")
    if args.notify_cmd is None:
        args.notify_cmd = config.get("notify_cmd", "")
    if not isinstance(args.notify_cmd, str):
        raise ScanError("notify_cmd must be a string")
    return config_path


def base_ref(repo: Path) -> str:
    for ref in ("origin/main", "origin/master", "main", "master"):
        if git(repo, "rev-parse", "--verify", "-q", ref)[0] == 0:
            return ref
    return ""


def admin_root(path: Path) -> Path:
    """The common Git directory shared by all linked worktrees."""
    rc, common, _ = git(path, "rev-parse", "--git-common-dir")
    if rc != 0 or not common.rstrip("\n"):
        raise ScanError(f"cannot read git common dir: {path}")
    return (path / common.rstrip("\n")).resolve()


def owning_repo(path: Path, registries: dict) -> dict:
    """Read each worktree registry once, keyed by its common Git directory."""
    common = admin_root(path)
    if common not in registries:
        rc, out, err = git(path, "worktree", "list", "--porcelain", "-z")
        separator = "\0"
        if rc == 129:
            # Git 2.34 (also used by the worker image) lacks -z for this
            # subcommand. Keep the prototype's line-oriented compatibility.
            rc, out, err = git(path, "worktree", "list", "--porcelain")
            separator = "\n"
        if rc != 0:
            raise ScanError(f"git worktree list failed: {path}: {err}")
        listed = {}
        for block in out.split(separator * 2):
            fields = {}
            for line in block.split(separator):
                key, _, value = line.partition(" ")
                if key:
                    if separator == "\n" and key not in (
                            "worktree", "HEAD", "branch", "bare", "detached", "locked", "prunable"):
                        raise ScanError(f"ambiguous legacy worktree list: {path}")
                    fields[key] = value if value else True
            worktree = fields.get("worktree")
            if isinstance(worktree, str):
                listed[worktree] = fields
        if not listed:
            raise ScanError(f"empty git worktree list: {path}")
        ref = base_ref(path)
        registries[common] = {
            "repo": next(iter(listed), str(common)), "ref": ref,
            "base_sha": git(path, "rev-parse", ref)[1].strip() if ref else "",
            "listed": listed,
        }
    return registries[common]


def local_dirs(directory: Path, *, nested=False):
    # Discover checkouts that are themselves mount roots, e.g. managed
    # overlay worktrees. Size measurements are device-local to each checkout
    # or directory being measured; discovery never follows directory symlinks.
    for entry in sorted(directory.iterdir()):
        if entry.name.startswith(".") or (nested and entry.name == "node_modules"):
            continue
        info = entry.lstat()
        if stat.S_ISDIR(info.st_mode):
            yield entry


def has_git(path: Path) -> bool:
    return os.path.lexists(path / ".git")


def nested_checkouts(child: Path, max_depth: int, incomplete: list[str]) -> list[Path]:
    """Language checkouts below a task directory, without entering ``.git`` or node_modules."""
    found: list[Path] = []
    stack = [(child, 0)]
    while stack:
        current, depth = stack.pop()
        if depth >= max_depth:
            continue
        try:
            entries = list(local_dirs(current, nested=True))
        except OSError:
            incomplete.append(str(current))
            continue
        for entry in entries:
            if has_git(entry):
                found.append(entry)
            else:
                stack.append((entry, depth + 1))
    return found


def worktree_status(path: Path) -> dict:
    rc, top, err = git(path, "rev-parse", "--show-toplevel")
    if rc != 0 or Path(top.rstrip("\n")).resolve() != path:
        raise ScanError(f"not a checkout root: {path}: {err.strip()}")
    rc, out, err = git(path, "status", "--porcelain=v1", "--untracked-files=normal", timeout=600)
    if rc != 0:
        return {"status_ok": False, "status_error": err.strip(), "dirty": 0, "untracked": 0}
    lines = out.splitlines()
    return {"status_ok": True,
            "dirty": sum(1 for line in lines if not line.startswith("??")),
            "untracked": sum(1 for line in lines if line.startswith("??"))}


def admin_missing(path: Path) -> bool:
    dotgit = path / ".git"
    try:
        if dotgit.is_dir():
            return False
        if dotgit.is_file():
            text = dotgit.read_text(errors="surrogateescape").strip()
            target = text[len("gitdir:"):].strip() if text.startswith("gitdir:") else ""
            return not target or not (path / target).is_dir()
    except OSError:
        return True
    return True


def is_flagged(entry: dict, child: dict, args) -> bool:
    size = child["size_bytes"]
    if size < 0:
        return True
    if args.child_gb and size >= args.child_gb * GB:
        return True
    total = entry["size_bytes"]
    return bool(child["same_filesystem"] and args.max_share and total > 0 and size >= total * args.max_share)


def measure_paths(root: Path, paths: list[str], aggregate: set | None = None) -> tuple[int, int, bool]:
    """Apparent file/link bytes, deduplicated by inode, on the root's device.

    Git can collapse an ignored directory to a single pathname. Expand it
    without following symlinks (including ancestor symlinks) or mounts.
    Missing/unreadable entries make the result a lower bound.
    """
    device = root.stat().st_dev
    seen: set[tuple[int, int]] = set()
    parents: dict[Path, bool] = {root: True}
    total = unique = 0
    complete = True

    def info(path):
        nonlocal complete
        try:
            return path.lstat()
        except OSError:
            complete = False
            return None

    for name in paths:
        rel = Path(name)
        if rel.is_absolute() or not rel.parts or ".." in rel.parts:
            raise ScanError(f"invalid residue/ignored relative path: {name!r}")
        parent = root
        for part in rel.parts[:-1]:
            parent = parent / part
            if parent not in parents:
                st = info(parent)
                parents[parent] = bool(st and stat.S_ISDIR(st.st_mode) and st.st_dev == device)
            if not parents[parent]:
                break
        else:
            todo = [root / rel]
            while todo:
                path = todo.pop()
                st = info(path)
                if st is None or st.st_dev != device:
                    continue
                inode = (st.st_dev, st.st_ino)
                if inode in seen:
                    continue
                seen.add(inode)
                if stat.S_ISDIR(st.st_mode):
                    try:
                        todo.extend(path.iterdir())
                    except OSError:
                        complete = False
                else:
                    total += st.st_size
                    if aggregate is None or inode not in aggregate:
                        unique += st.st_size
                        if aggregate is not None:
                            aggregate.add(inode)
    return total, unique, complete


def ignored_capacity(path: Path, aggregate: set) -> tuple[int, int, bool]:
    rc, out, err = git(path, "ls-files", "--others", "--ignored", "--exclude-standard",
                       "--directory", "-z", timeout=600)
    if rc != 0:
        raise ScanError(f"git ignored listing failed: {path}: {err}")
    return measure_paths(path, [p for p in out.split("\0") if p], aggregate)


def nested_allowlisted(root: Path, path: Path, patterns: list[str]) -> bool:
    parts = path.relative_to(root).parts
    return any(
        fnmatchcase(path.name, pattern) if "/" not in pattern else
        any(fnmatchcase("/".join(parts[i:]), pattern) for i in range(len(parts)))
        for pattern in patterns
    )


def baseline_residue(tree: Path, script: Path) -> dict:
    """Invoke the existing VM_dev report command; never request mutation."""
    entry = {"path": str(tree)}
    if not script.is_file():
        return {**entry, "status": "skipped", "reason": "baseline script missing"}
    if not tree.is_dir():
        return {**entry, "status": "skipped", "reason": "source tree missing"}
    rc, out, err = run([sys.executable, "-B", str(script), "residue", "--host-root", str(tree)],
                       timeout=900)
    if rc != 0:
        raise ScanError(f"baseline residue failed: {tree}: {err}")
    doc = json.loads(out)
    if not isinstance(doc, dict) or doc.get("removed", 0) != 0:
        raise ScanError(f"unexpected baseline residue report: {tree}")
    paths = doc.get("residue")
    reported_count = None
    if type(paths) is int and paths >= 0:
        # Current VM_dev returns a count and at most 15 samples rather than a
        # full list. Reuse its read-only tree_residue enumerator when truncated,
        # instead of understating the bytes or duplicating its classifier.
        reported_count = paths
        paths = doc.get("sample", [])
        if not isinstance(paths, list) or len(paths) > reported_count:
            raise ScanError(f"invalid baseline residue sample: {tree}")
        if len(paths) < reported_count:
            rc, out, err = run([
                sys.executable, "-B", "-c",
                "import json, runpy, sys; from pathlib import Path; "
                "sys.path.insert(0, str(Path(sys.argv[1]).parent)); "
                "module = runpy.run_path(sys.argv[1]); "
                "print(json.dumps(module['tree_residue'](Path(sys.argv[2]))))",
                str(script), str(tree),
            ], timeout=900)
            if rc != 0:
                raise ScanError(f"baseline full residue listing failed: {tree}: {err}")
            paths = json.loads(out)
    if not isinstance(paths, list) or not all(isinstance(p, str) for p in paths):
        raise ScanError(f"invalid baseline residue list: {tree}")
    size, _, complete = measure_paths(tree, paths)
    entry.update(status="ok", residue=paths, residue_count=len(paths),
                 residue_bytes=size, size_complete=complete)
    if reported_count is not None:
        entry["reported_count"] = reported_count
    return entry


def sweep_root(name: str, root: Path, args, registries: dict) -> dict:
    entry = {"name": name, "path": str(root), "status": "ok", "size_bytes": -1,
             "children": [], "registered": [], "gone": [], "gitdir_missing": [],
             "baseline_sessions": [], "nested": [], "worktrees": [],
             "ignored_bytes": 0, "ignored_complete": True, "incomplete": [], "errors": []}
    if not root.exists():
        entry.update(status="skipped", reason="root missing")
        return entry

    device = root.stat().st_dev
    children = list(local_dirs(root))
    if name == "baseline_sessions":
        # L2 sessions live on overlay upper dirs (mode 000 inside): du may
        # return partial sizes. Keep those bytes but expose the measurement gap.
        for child in children:
            try:
                created = json.loads((child / "manifest.json").read_text()).get("created", "")
            except (OSError, ValueError, AttributeError):
                created = ""
            timestamp = child.stat().st_mtime
            if isinstance(created, str) and created:
                try:
                    date = datetime.fromisoformat(created.replace("Z", "+00:00"))
                    timestamp = date.replace(tzinfo=date.tzinfo or timezone.utc).timestamp()
                except ValueError:
                    pass
            entry["baseline_sessions"].append({
                "name": child.name, **du(child), "created": created,
                "age_days": round(max(0, time.time() - timestamp) / 86400, 1)})
        entry["size_bytes"] = sum(max(0, s["size_bytes"]) for s in entry["baseline_sessions"])
        entry["size_complete"] = all(s["size_complete"] for s in entry["baseline_sessions"])
        return entry

    entry.update(du(root))
    for child in children:
        entry["children"].append({
            "name": child.name, "path": str(child), **du(child),
            "same_filesystem": child.stat().st_dev == device,
            "mtime": datetime.fromtimestamp(child.stat().st_mtime, timezone.utc).isoformat()})
    entry["children"].sort(key=lambda c: c["size_bytes"], reverse=True)
    entry["flagged"] = [c for c in entry["children"] if is_flagged(entry, c, args)]

    checkouts = {root: False} if has_git(root) else {}
    for child in children:
        # A task-level checkout can itself contain nested repositories; do
        # not drop the task checkout merely because a nested one was found.
        if has_git(child):
            checkouts[child] = False
        if args.nested_depth:
            for path in nested_checkouts(child, args.nested_depth, entry["incomplete"]):
                checkouts.setdefault(path, True)

    if entry["incomplete"]:
        entry["ignored_complete"] = False
    aggregate: set[tuple[int, int]] = set()
    for path, nested in checkouts.items():
        if admin_missing(path):
            entry["gitdir_missing"].append(str(path))
            entry["ignored_complete"] = False
            continue
        try:
            registry = owning_repo(path, registries)
            fields = registry["listed"].get(str(path))
            status = worktree_status(path)
            rec = {"path": str(path), "repo": registry["repo"], "nested": nested,
                   "registered": fields is not None, **status}
            if not status["status_ok"]:
                entry["errors"].append(f"git status failed: {path}: {status['status_error']}")
            if status["dirty"] or status["untracked"]:
                if fields is not None:
                    base_sha = registry["base_sha"]
                    merged = bool(base_sha) and git(
                        path, "merge-base", "--is-ancestor", str(fields.get("HEAD", "")), base_sha)[0] == 0
                    rec.update(base_ref=registry["ref"], merged=merged)
                entry["registered"].append(rec)
            entry["worktrees"].append(rec)
            if nested:
                entry["nested"].append({
                    "path": str(path), "repo": registry["repo"], "registered": fields is not None,
                    "allowlisted": nested_allowlisted(root, path, args.nested_allowlist),
                    "head": git(path, "rev-parse", "--short=12", "HEAD")[1].strip()})
            size, unique, complete = ignored_capacity(path, aggregate)
            rec.update(ignored_bytes=size, ignored_complete=complete)
            entry["ignored_bytes"] += unique
            entry["ignored_complete"] &= complete
        except (OSError, ValueError) as exc:
            entry["errors"].append(str(exc))
            entry["ignored_complete"] = False
    return entry


def collect_gone(entries: dict, registries: dict) -> None:
    """Check all known registries, even if an entire root's worktrees are gone."""
    for entry in entries.values():
        if entry["status"] == "error" or entry["name"] == "baseline_sessions":
            continue
        root = Path(entry["path"])
        seen = set()
        for registry in registries.values():
            for name, fields in registry["listed"].items():
                path = Path(name)
                if (not path.is_absolute() or path == root or not path.is_relative_to(root)
                        or name in seen or has_git(path)):
                    continue
                seen.add(name)
                entry["gone"].append({"repo": registry["repo"], "worktree": name,
                                      "locked": "locked" in fields})


def alert(category: str, message: str, severity: str = "soft") -> dict:
    return {"category": category, "severity": severity, "message": message}


def thresholds(entry: dict, args) -> list[dict]:
    flags = []
    def add(category, message, severity="soft"):
        flags.append(alert(category, f"{entry['name']}: {message}", severity))

    for gone in entry["gone"]:
        add("gone", f"registered worktree gone: {gone['worktree']} (review, no prune)")
    if entry["status"] == "skipped":
        return flags

    size = entry["size_bytes"]
    if size >= 0 and args.hard_gb and size >= args.hard_gb * GB:
        add("hard_budget", f"{size / GB:.1f} GiB >= hard budget {args.hard_gb:g} GiB", "hard")
    elif size >= 0 and args.soft_gb and size >= args.soft_gb * GB:
        add("soft_budget", f"{size / GB:.1f} GiB >= soft budget {args.soft_gb:g} GiB")
    for child in entry.get("flagged", []):
        if child["size_bytes"] >= 0:
            add("child_budget", f"{child['name']}: {child['size_bytes'] / GB:.2f} GiB over share/child threshold")
    if not entry.get("size_complete", False) or entry["incomplete"] or any(
            not child["size_complete"] for child in entry["children"]):
        add("measurement_incomplete", "directory sizes or checkout discovery incomplete")
    for path in entry["gitdir_missing"]:
        add("gitdir_missing", f"worktree without admin entry: {path} (review, no prune)")
    for rec in entry["registered"]:
        add("dirty", f"dirty {rec['path']} ({rec['dirty']} tracked, {rec['untracked']} untracked)")
    for nested in entry["nested"]:
        if not nested["registered"] and not nested["allowlisted"]:
            add("nested_unregistered", f"nested checkout not registered: {nested['path']} "
                f"(HEAD {nested['head']}; review, no prune)")
    for rec in entry["worktrees"]:
        if args.ignored_worktree_bytes and rec.get("ignored_bytes", 0) > args.ignored_worktree_bytes:
            add("ignored_worktree", f"{rec['path']}: ignored bytes {rec['ignored_bytes']} "
                f"> {args.ignored_worktree_bytes}")
    if args.ignored_root_bytes and entry["ignored_bytes"] > args.ignored_root_bytes:
        add("ignored_root", f"ignored bytes {entry['ignored_bytes']} > {args.ignored_root_bytes}")
    if not entry["ignored_complete"]:
        add("measurement_incomplete", "ignored byte count incomplete")
    for session in entry["baseline_sessions"]:
        if args.session_age_days and session["age_days"] > args.session_age_days:
            add("session_age", f"{session['name']}: age {session['age_days']} days > {args.session_age_days}")
    for error in entry["errors"]:
        add("scanner_error", error, "error")
    return flags


def notify(args, flags: list[str]) -> str:
    """Run --notify-cmd once, passing one alert per stdin line."""
    if not args.notify_cmd or not flags:
        return ""
    lines = [f.replace("\r", r"\r").replace("\n", r"\n") + "\n" for f in flags]
    try:
        proc = subprocess.run(["/bin/sh", "-c", args.notify_cmd], input="".join(lines),
                              capture_output=True, text=True, encoding="utf-8",
                              errors="backslashreplace", timeout=120)
    except (OSError, subprocess.SubprocessError) as exc:
        return str(exc)
    return "" if proc.returncode == 0 else (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()


def report_path(output: Path | None, protected: list[Path]) -> Path | None:
    if output is None:
        return None
    target = output.expanduser().resolve()
    if ".git" in target.parts or any(target.is_relative_to(path) for path in protected):
        raise ScanError(f"output must be outside scanned trees and Git registries: {target}")
    return target


def main(argv: list[str] | None = None) -> int:
    ap = ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", type=Path,
                    default=Path(os.environ.get("XDG_CONFIG_HOME", "~/.config")) /
                    "cocodb-residue-scan/config.json", help="JSON scan configuration")
    for key in DEFAULT_THRESHOLDS:
        ap.add_argument("--" + key.replace("_", "-"), type=int if key.endswith("_bytes") else float,
                        help="override the configuration threshold (0 disables)")
    ap.add_argument("--notify-cmd", help="command run once on alerts (one alert per stdin line)")
    ap.add_argument("--nested-depth", type=int, help="override nested checkout depth (0 disables)")
    ap.add_argument("--output", type=Path, help="also write the JSON report atomically, outside scan roots")
    args = ap.parse_args(argv)
    doc = {"schema": SCHEMA, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "readonly": True, "roots": {}, "baseline_residue": {}, "registry_skipped": []}
    alerts: list[dict] = []
    registries: dict = {}
    output = None
    configured = False

    def failure(message):
        alerts.append(alert("scanner_error", message, "error"))

    try:
        config_path = load_config(args)
        output = report_path(args.output, [config_path, args.baseline_script, *args.roots.values(),
                                           *args.source_trees, *args.registry_repos])
        configured = True
        doc["config"] = str(config_path)
        doc["baseline_script"] = str(args.baseline_script)
        doc["thresholds"] = {key: getattr(args, key) for key in DEFAULT_THRESHOLDS}
        # Explicit registry owners make gone detection possible even when none
        # of their linked worktree directories remain. Discover other owners
        # from the checkouts under all configured roots.
        owners = dict.fromkeys([*args.registry_repos, *(p for p in args.source_trees if has_git(p))])
        for repo in owners:
            if not repo.exists():
                doc["registry_skipped"].append(str(repo))
                continue
            try:
                owning_repo(repo, registries)
            except (OSError, ValueError) as exc:
                failure(str(exc))

        for name, root in args.roots.items():
            try:
                doc["roots"][name] = sweep_root(name, root, args, registries)
            except (OSError, ValueError) as exc:
                doc["roots"][name] = {"name": name, "path": str(root), "status": "error", "error": str(exc)}
                failure(f"{name}: {exc}")
        collect_gone(doc["roots"], registries)
        for entry in doc["roots"].values():
            if entry["status"] != "error":
                alerts.extend(thresholds(entry, args))

        for tree in args.source_trees:
            try:
                entry = baseline_residue(tree, args.baseline_script)
                if entry["status"] == "ok":
                    if args.residue_bytes and entry["residue_bytes"] > args.residue_bytes:
                        alerts.append(alert("residue_bytes", f"{tree}: residue bytes "
                                            f"{entry['residue_bytes']} > {args.residue_bytes}"))
                    if not entry["size_complete"]:
                        alerts.append(alert("measurement_incomplete", f"{tree}: residue bytes incomplete"))
            except (OSError, ValueError) as exc:
                entry = {"path": str(tree), "status": "error", "error": str(exc)}
                failure(f"{tree}: {exc}")
            doc["baseline_residue"][str(tree)] = entry

    except Exception as exc:  # Always emit a report, including scanner failures.
        doc["error"] = f"{type(exc).__name__}: {exc}"
        failure(doc["error"])

    # An owner registry may have been discovered outside the configured roots.
    # The report output must not overwrite its index, refs or admin files.
    try:
        candidate, output = output, None
        output = report_path(candidate, list(registries))
    except (OSError, ValueError) as exc:
        failure(str(exc))

    doc["alerts"] = alerts
    doc["flags"] = [a["message"] for a in alerts]
    doc["alert_counts"] = dict(Counter(a["category"] for a in alerts))
    severities = {a["severity"] for a in alerts}
    code = (EXIT_ERROR if "error" in severities else EXIT_HARD if "hard" in severities
            else EXIT_SOFT if alerts else EXIT_OK)
    doc["notify"] = notify(args, doc["flags"]) if configured else ""
    if doc["notify"]:
        print(f"worktree_residue_scan: notify failed: {doc['notify']}", file=sys.stderr)
        code = EXIT_ERROR
    doc["status"] = {EXIT_OK: "clean", EXIT_SOFT: "soft", EXIT_HARD: "hard", EXIT_ERROR: "error"}[code]
    try:
        emit(output, doc)
    except OSError as exc:
        doc.update(status="error", error=f"output failed: {exc}")
        emit(None, doc)
        return EXIT_ERROR
    return code


def emit(output: Path | None, doc: dict) -> None:
    """Print the report and, with --output, keep it atomically for unit logs/timers."""
    text = json.dumps(doc, indent=1, sort_keys=True)
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        # Unique temporary files avoid stale-temp collisions and follow no
        # existing symlink. The only replacement is the requested report.
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=output.parent,
                                         prefix=f".{output.name}.", suffix=".tmp", delete=False) as tmp:
            tmp.write(text + "\n")
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp.name, output)
    print(text)


if __name__ == "__main__":
    sys.exit(main())
