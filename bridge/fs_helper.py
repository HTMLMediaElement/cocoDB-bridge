"""Small, filesystem-only owner directory service."""
from __future__ import annotations

import argparse
import ast
import base64
import errno
import hashlib
import json
import io
import tarfile
import os
from pathlib import Path
import re
import signal
import shutil
import socket
import socketserver
import stat
import subprocess
import tempfile
import threading

SCHEMA = "cocodb-fs-helper/v1"
MAX_FRAME = 4096
MAX_GIT_FRAME = 65536
GIT_ACTIONS = {"git.status", "git.commit", "git.update_ref", "worktree.acquire",
               "worktree.release", "worktree.cleanup_terminal", "worktree.audit", "git.bundle_export", "review.prepare", "review.read"}
_GIT_LOCK = threading.Lock()


class Error(ValueError):
    pass


def repositories(config_path=None):
    """Only the service configuration selects repositories; requests cannot."""
    config_path = config_path or os.environ.get("COCODB_REPOS_CONFIG")
    if not config_path:
        raise Error("repos_unconfigured")
    config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    if not isinstance(config, dict) or not isinstance(config.get("repos"), dict):
        raise Error("invalid_repos_config")
    return config


def validate_push_ref(branch, spec):
    prefixes = spec.get("allowed_branch_prefixes", ["agent/", "p10/"])
    protected = {"main", "master", "HEAD", *spec.get("protected_branches", [])}
    if not isinstance(branch, str) or branch in protected or branch.startswith("refs/") or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9/._-]*", branch) or ".." in branch or branch.endswith(
                ("/", ".", ".lock")) or "//" in branch or any(
                    part.startswith(".") or part.endswith(".lock") for part in branch.split("/")) or not any(
                    isinstance(prefix, str) and prefix and branch.startswith(prefix) for prefix in prefixes):
        raise Error("branch_denied")
    return branch


# Worktree creation and push share the same allowed branch namespace.
validate_branch = validate_push_ref


def validate_message(message):
    if not isinstance(message, str) or not message.strip() or "\0" in message or re.search(
            r"co-authored-by\s*:|(?:generated|written|authored)[ -](?:by|with)\s*:?.*"
            r"(?:ai|claude|codex|cursor|hapi|openai|anthropic|gemini|deepseek)|"
            r"(?:signed-off-by|assisted-by|tool|model)\s*:.*(?:claude|codex|cursor|hapi|openai|anthropic|gemini|deepseek)", message, re.I):
        raise Error("message_denied")
    return message


DEFAULT_MAX_BUNDLE_BYTES = 16 * 1024 * 1024
MAX_BUNDLE_BYTES = 64 * 1024 * 1024
MAX_BUNDLE_REPLY = ((MAX_BUNDLE_BYTES + 2) // 3) * 4 + MAX_GIT_FRAME


def repo_limits(config, spec):
    kind = spec.get("kind", "standard")
    if kind not in ("standard", "monorepo_pool", "android_subproject"):
        raise Error("unsupported_repo")
    slots = spec.get("max_slots", 6 if kind == "standard" else None)
    minimum = spec.get("min_free_gb", config.get("min_free_gb", 20))
    maximum = spec.get("max_bundle_bytes", config.get("max_bundle_bytes", DEFAULT_MAX_BUNDLE_BYTES))
    if (slots is not None and (type(slots) is not int or slots < 1)) or (kind == "monorepo_pool" and slots is None):
        raise Error("invalid_repos_config")
    if type(minimum) not in (int, float) or not 0 <= minimum < float("inf"):
        raise Error("invalid_repos_config")
    if type(maximum) is not int or not 1 <= maximum <= MAX_BUNDLE_BYTES:
        raise Error("invalid_repos_config")
    return slots, minimum, maximum


class ManagedGit:
    """Offline, fixed-argv Git operations on registered repositories."""

    def __init__(self, config, repo_id):
        if not isinstance(repo_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", repo_id):
            raise Error("invalid_repo")
        self.spec = config["repos"].get(repo_id)
        if not isinstance(self.spec, dict):
            raise Error("unsupported_repo")
        self.max_slots, self.min_free_gb, self.max_bundle_bytes = repo_limits(config, self.spec)
        self.kind = self.spec.get("kind", "standard")
        self.repo_id = repo_id
        self.repo = self.directory(self.spec["path"])
        if ".repo" in self.repo.parts:
            raise Error("unsupported_repo")
        if self.kind == "android_subproject":
            self.common = self.directory(self.spec.get("git_dir", ""))
            parts = self.common.parts
            project_dir = any(parts[i:i + 2] == (".repo", "projects") for i in range(len(parts) - 1))
            if (not project_dir or not self.common.name.endswith(".git") or self.common.name == ".repo"
                    or not (self.common / "HEAD").is_file() or not (self.common / "objects").is_dir()):
                raise Error("unsupported_repo")
        else:
            self.common = self.directory(self.repo / ".git")
        if not isinstance(config.get("worktree_root"), str) or not Path(config["worktree_root"]).is_absolute():
            raise Error("invalid_path")
        if not Path(config["worktree_root"]).exists():
            raise Error("worktree_root_missing")
        self.root = self.directory(config["worktree_root"])
        self.author = self.spec.get("author", config.get("author", {
            "name": "cocoDB", "email": "cocodb@localhost"}))
        self.git = os.environ.get("COCODB_FS_HELPER_GIT", "/usr/bin/git")
        if not Path(self.git).is_absolute():
            raise Error("invalid_git_executable")
        self.flags = ["--literal-pathspecs"]
        for key, value in {
            "core.hooksPath": "/dev/null", "core.fsmonitor": "false",
            "core.symlinks": "false", "core.autocrlf": "false",
            "core.attributesFile": "/dev/null", "core.pager": "cat",
            "protocol.ext.allow": "never", "credential.helper": "",
            "diff.external": "", "filter.lfs.process": "", "filter.lfs.clean": "",
            "filter.lfs.smudge": "", "filter.lfs.required": "false",
            "commit.gpgsign": "false", "safe.directory": "*",
            "submodule.recurse": "false",
            "gc.auto": "0", "maintenance.auto": "false", "gc.worktreePruneExpire": "never",
        }.items():
            self.flags.extend(("-c", key + "=" + value))
        # A whitelist also discards inherited GIT_*, loader and credential envs.
        self.env = {"PATH": "/usr/bin:/bin", "HOME": "/nonexistent", "LC_ALL": "C",
                    "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null",
                    "GIT_TERMINAL_PROMPT": "0", "GIT_SSH_COMMAND": "/bin/false",
                    "GIT_ALLOW_PROTOCOL": "file", "GIT_ATTR_NOSYSTEM": "1",
                    "GIT_OPTIONAL_LOCKS": "0", "TMPDIR": tempfile.gettempdir()}
        try:
            probe = subprocess.run([self.git, *self.flags, "--version"], capture_output=True, env=self.env,
                                   shell=False, timeout=10)
            if probe.returncode != 0:
                raise Error("helper_git_unavailable")
        except (OSError, subprocess.SubprocessError):
            raise Error("helper_git_unavailable") from None

    @staticmethod
    def directory(path):
        if not Path(path).is_absolute():
            raise Error("invalid_path")
        fd = open_directory(path)
        os.close(fd)
        return Path(os.path.abspath(path))

    def run(self, cwd, *args, env=None, input=None, allowed=(0,), binary=False):
        try:
            location = ["-C", str(cwd)]
            if self.kind == "android_subproject" and Path(cwd) == self.repo:
                location += ["--git-dir=" + str(self.common), "--work-tree=" + str(self.repo)]
            child = subprocess.run([self.git, *self.flags, *location, *args],
                input=input, capture_output=True, env={**self.env, **(env or {})},
                shell=False, timeout=60)
        except OSError:
            raise Error("helper_git_unavailable") from None
        if child.returncode not in allowed:
            # Never echo arbitrary repo content, configuration or identities;
            # map only fixed diagnostic prefixes so operator can distinguish faults.
            err = child.stderr.decode("utf-8", errors="ignore").lower()
            for needle, code in (
                ("read-only file system", "git_read_only"),
                ("permission denied", "git_permission_denied"),
                ("not a git repository", "not_a_git_repository"),
                ("bad object", "git_bad_object"),
                ("needed a single revision", "invalid_base_ref"),
                ("unknown revision", "invalid_base_ref"),
            ):
                if needle in err:
                    raise Error(code)
            raise Error("git_failed")
        if binary:
            return child.stdout
        return child.stdout.decode("utf-8", errors="surrogateescape").strip() if "-z" not in args else \
            child.stdout.decode("utf-8", errors="surrogateescape")

    def harden(self, cwd):
        # config itself executes no helpers. Read local/worktree files without
        # includes, then the effective keys too, so includeIf cannot hide a filter.
        keys = set()
        scopes = [("--local", "--no-includes"), ()]
        if self.run(cwd, "config", "--bool", "--get", "extensions.worktreeConfig", allowed=(0, 1)) == "true":
            scopes.append(("--worktree", "--no-includes"))
        for scope in scopes:
            raw = self.run(cwd, "config", *scope, "--null", "--name-only", "--get-regexp",
                           r"^(filter\..*\.(clean|smudge|process|required)|diff\..*\.textconv|merge\..*\.driver)$",
                           allowed=(0, 1))
            keys.update(key for key in raw.split("\0") if key)
        for key in sorted(keys):
            self.flags.extend(("-c", key + ("=false" if key.endswith(".required") else "=")))

    def _harden_all(self, path):
        self.harden(self.repo)
        if path != self.repo:
            self.harden(path)

    def branch(self, branch):
        validate_push_ref(branch, self.spec)
        try:
            self.run(self.repo, "check-ref-format", "refs/heads/" + branch)
        except Error:
            raise Error("branch_denied") from None
        return branch

    @staticmethod
    def oid(value):
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value):
            raise Error("old_oid_required_or_invalid")
        return value

    def worktree(self, value):
        path = self.directory(value)
        if path == self.root or self.root not in path.parents or path == self.repo or self.common in path.parents:
            raise Error("worktree_mismatch")
        self._harden_all(path)
        common = self.run(path, "rev-parse", "--git-common-dir")
        if self.directory(path / common) != self.common:
            raise Error("worktree_mismatch")
        if self.run(path, "rev-parse", "--show-toplevel") != str(path):
            raise Error("worktree_mismatch")
        return path

    def status(self, path):
        return {"worktree": str(path), "repo": str(self.repo), "repo_id": self.repo_id,
                "branch": self.run(path, "symbolic-ref", "--short", "HEAD"),
                "head_oid": self.run(path, "rev-parse", "--verify", "HEAD"),
                "dirty": bool(self.run(path, "status", "--porcelain=v1", "-z", "--untracked-files=all"))}

    @staticmethod
    def clean_identity(text):
        if not isinstance(text, str) or not text.strip() or any(c in text for c in "\0\r\n<>") or re.search(
                r"claude|codex|cursor|hapi|openai|anthropic|gemini|deepseek", text, re.I):
            raise Error("identity_denied")
        return text

    @staticmethod
    def check_paths(path, paths):
        if not isinstance(paths, list) or not paths:
            raise Error("explicit_paths_required")
        for item in paths:
            if not isinstance(item, str) or not item or "\0" in item or item.startswith("/") or any(
                    part == ".." or part.lower() == ".git" for part in Path(item).parts):
                raise Error("path_denied")
            # Git stores a leaf symlink as a link, never read through its parents.
            current = path
            for part in Path(item).parts[:-1]:
                current /= part
                if current.is_symlink():
                    raise Error("path_denied")

    def commit(self, path, params, branch):
        old = self.oid(params.get("old_oid"))
        if self.run(path, "rev-parse", "HEAD") != old:
            raise Error("cas_conflict")
        message = validate_message(params.get("message"))
        name = self.clean_identity(self.author["name"])
        email = self.clean_identity(self.author["email"])
        staged = params.get("staged", False)
        if type(staged) is not bool or (staged and params.get("paths")):
            raise Error("invalid_request")
        if staged:
            paths = self.run(path, "diff", "--cached", "--name-only", "-z").split("\0")[:-1]
            self.check_paths(path, paths)
        else:
            self.check_paths(path, params.get("paths"))
        with tempfile.TemporaryDirectory(prefix="cocodb-git-") as folder:
            env = {"GIT_INDEX_FILE": str(Path(folder) / "index"),
                   "GIT_AUTHOR_NAME": name, "GIT_AUTHOR_EMAIL": email,
                   "GIT_COMMITTER_NAME": name, "GIT_COMMITTER_EMAIL": email}
            tree = self.run(path, "write-tree") if staged else old
            self.run(path, "read-tree", tree, env=env)
            if not staged:
                self.run(path, "add", "--", *params["paths"], env=env)
            tree = self.run(path, "write-tree", env=env)
            if tree == self.run(path, "rev-parse", old + "^{tree}"):
                raise Error("nothing_to_commit")
            new = self.run(path, "commit-tree", tree, "-p", old, env=env, input=message.encode())
            try:
                self.run(path, "update-ref", "refs/heads/" + branch, new, old)
            except Error:
                raise Error("cas_conflict") from None
            # Ref has moved. A failed refresh must not cause a second commit.
            try:
                self.run(path, "read-tree", new)
                refreshed = True
            except Error:
                refreshed = False
            return {"branch": branch, "old_oid": old, "new_oid": new,
                    "tree_oid": tree, "index_refreshed": refreshed}

    def audit(self):
        raw = self.run(self.repo, "-c", "core.quotePath=false", "worktree", "list", "--porcelain", "--expire=now")
        entries = []
        for block in raw.split("\n\n"):
            entry = {"repo_id": self.repo_id}
            for line in block.splitlines():
                key, _, value = line.partition(" ")
                if key:
                    if key == "worktree" and value.startswith('"'):
                        value = ast.literal_eval(value)
                    entry[key] = value if value else True
            if "worktree" in entry:
                entry["exists_on_disk"] = Path(entry["worktree"]).is_dir()
                entries.append(entry)
        return entries

    def bundle_export(self, params):
        branch = self.branch(params.get("branch"))
        self.harden(self.repo)
        ref = "refs/heads/" + branch
        head = self.run(self.repo, "rev-parse", "--verify", ref + "^{commit}")
        if params.get("expected_head") is not None and self.oid(params["expected_head"]) != head:
            raise Error("cas_conflict")
        base = params.get("base_oid")
        message_range = self.oid(base) + ".." + head if base else head
        for message in self.run(self.repo, "log", "--format=%B%x00", message_range).split("\0"):
            if message.strip():
                validate_message(message)
        revisions = [ref]
        prerequisite = params.get("prerequisite_oid")
        if prerequisite and self.oid(prerequisite) != head:
            revisions.append("^" + prerequisite)
        # Bound the selected object payload before allocating any bundle on tmpfs.
        disk_bytes = int(self.run(self.repo, "rev-list", "--objects", "--disk-usage", *revisions))
        if disk_bytes + 1024 > self.max_bundle_bytes:
            raise Error("bundle_too_large")
        with tempfile.TemporaryDirectory(prefix="cocodb-bundle-") as folder:
            target = Path(folder) / "branch.bundle"
            self.run(self.repo, "bundle", "create", str(target), *revisions)
            size = target.stat().st_size
            if size > self.max_bundle_bytes:
                raise Error("bundle_too_large")
            payload = target.read_bytes()
        return {"bundle_base64": base64.b64encode(payload).decode("ascii"), "head_oid": head,
                "size_bytes": size, "sha256": hashlib.sha256(payload).hexdigest()}

    def cleanup_terminal(self, params):
        """Private core supplies registry bindings and verified PR evidence, never globs."""
        branch = self.branch(params.get("branch"))
        value = params.get("worktree")
        if not isinstance(value, str) or not Path(value).is_absolute():
            raise Error("worktree_mismatch")
        path = Path(os.path.abspath(value))
        if path.parent != self.root / self.repo_id:
            raise Error("worktree_mismatch")
        # Check existing components even when the target has already gone away.
        current = path
        while not current.exists() and not current.is_symlink():
            current = current.parent
        self.directory(current)
        self.harden(self.repo)
        entries = self.audit()
        registration = next((row for row in entries if row["worktree"] == str(path)), None)
        ref = "refs/heads/" + branch
        if any(row.get("branch") == ref and row["worktree"] != str(path) for row in entries):
            raise Error("branch_busy")
        if registration and "locked" in registration:
            raise Error("worktree_locked")
        if registration and not path.exists():
            # A namespace-invisible host checkout is not a stale registration.
            raise Error("worktree_not_visible")
        head = self.run(self.repo, "rev-parse", "--verify", "--quiet", ref, allowed=(0, 1))
        if path.exists():
            self.worktree(path)
            actual_branch = self.run(path, "symbolic-ref", "--quiet", "--short", "HEAD", allowed=(0, 1))
            detached_pool = (self.kind == "monorepo_pool" and params.get("released") is True
                             and not actual_branch and params.get("expected_head"))
            if actual_branch != branch and not detached_pool:
                raise Error("branch_mismatch")
            if detached_pool and self.run(path, "rev-parse", "HEAD") != params["expected_head"]:
                raise Error("branch_mismatch")
            if self.run(path, "status", "--porcelain=v1", "-z", "--untracked-files=all"):
                raise Error("worktree_dirty")
            if not head:
                raise Error("branch_mismatch")
        if not head:
            return {"changed": False, "worktree_removed": False, "branch_deleted": False}
        base = self.spec.get("cleanup_base_ref", "main")
        if not isinstance(base, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9/._-]*", base) or ".." in base:
            raise Error("invalid_repos_config")
        integration_ref = "refs/remotes/origin/" + base
        base_oid = self.run(self.repo, "rev-parse", "--verify", "--quiet",
                            integration_ref + "^{commit}", allowed=(0, 1))
        if not base_oid:
            raise Error("integration_ref_missing")
        def ancestor(oid, target=base_oid):
            # rev-list produces an empty result exactly when oid is an ancestor.
            return self.run(self.repo, "rev-list", "--max-count=1", oid, "--not", target) == ""
        evidence = "ancestry"
        if not ancestor(head):
            merged = params.get("merged_oid")
            pr_head = params.get("pr_head")
            for oid in (merged, pr_head):
                if (not isinstance(oid, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", oid)
                        or not self.run(self.repo, "rev-parse", "--verify", "--quiet",
                                        oid + "^{commit}", allowed=(0, 1))):
                    raise Error("branch_not_merged")
            if not ancestor(head, pr_head) or not ancestor(merged):
                raise Error("branch_not_merged")
            evidence = "verified_merged_pr_ancestry"
        removed = False
        if path.exists():
            # No --force; recheck ordinary tracked/staged/untracked changes.
            if self.run(path, "status", "--porcelain=v1", "-z", "--untracked-files=all"):
                raise Error("worktree_dirty")
            if self.run(path, "rev-parse", "HEAD") != (params.get("expected_head") if detached_pool else head):
                raise Error("cas_conflict")
            self.run(self.repo, "worktree", "remove", str(path))
            removed = True
        if any(row.get("branch") == ref for row in self.audit()):
            raise Error("branch_busy")
        # Delete exactly the proven tip, including squash tips; never a moved ref.
        self.run(self.repo, "update-ref", "-d", ref, head)
        return {"changed": True, "worktree_removed": removed, "branch_deleted": True,
                "head_oid": head, "merge_evidence": evidence,
                "integration_ref": integration_ref, "integration_oid": base_oid,
                **({"merged_oid": merged, "pr_head_oid": pr_head}
                   if evidence == "verified_merged_pr_ancestry" else {})}

    def review_directory(self, review_id, create=False):
        if not isinstance(review_id, str) or not re.fullmatch(r"[0-9a-f]{64}", review_id):
            raise Error("invalid_request")
        target = self.root
        for part in (".reviews", self.repo_id, review_id):
            target /= part
            if create:
                try:
                    target.mkdir(mode=0o755)
                except FileExistsError:
                    pass
            self.directory(target)
        return target

    def review(self, action, params):
        directory = self.review_directory(params.get("review_id"), create=action == "review.prepare")
        if action == "review.read":
            if params.get("field") not in ("prompt", "review"):
                raise Error("invalid_request")
            target = directory / (params["field"] + ".md")
            try:
                fd = os.open(target, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            except FileNotFoundError:
                return {"text": None}
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise Error("path_denied") from None
                raise
            with os.fdopen(fd, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise Error("path_denied")
                payload = stream.read(24000 + 1)
            if len(payload) > 24000:
                raise Error("request_too_large")
            return {"text": payload.decode("utf-8")}
        if not all(isinstance(params.get(key), str) and len(params[key].encode()) <= 24000
                   for key in ("body", "prompt")):
            raise Error("invalid_request")
        self.harden(self.repo)
        # Offline: managed push already populated this registered object database.
        # No fetch, credentials, caller-selected revisions or output paths.
        for name in ("base", "head"):
            oid = self.oid(params.get(name + "_oid"))
            self.run(self.repo, "rev-parse", "--verify", oid + "^{commit}")
            target = directory / name
            target.mkdir(mode=0o755)  # unique review ID, never overwrite old rounds
            archive = self.run(self.repo, "archive", "--format=tar", oid, binary=True)
            if len(archive) > self.max_bundle_bytes:
                raise Error("bundle_too_large")
            with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
                members = tar.getmembers()
                if sum(item.size for item in members) > self.max_bundle_bytes or any(
                        ".git" in Path(item.name).parts for item in members):
                    raise Error("path_denied")
                tar.extractall(target, members=members, filter="data")
        for name, key in (("pr-body.md", "body"), ("prompt.md", "prompt")):
            with (directory / name).open("x", encoding="utf-8") as stream:
                stream.write(params[key])
        return {"directory": str(directory)}

    def execute(self, action, params):
        if action == "worktree.cleanup_terminal":
            return self.cleanup_terminal(params)
        if action in ("review.prepare", "review.read"):
            return self.review(action, params)
        if action == "worktree.audit":
            return self.audit()
        if action == "git.bundle_export":
            return self.bundle_export(params)
        if action == "worktree.acquire":
            branch = self.branch(params.get("branch"))
            lease = params.get("lease_id")
            if not isinstance(lease, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", lease):
                raise Error("invalid_lease")
            if "base_ref" in params and "base_oid" in params and params["base_ref"] != params["base_oid"]:
                raise Error("invalid_request")
            base = params.get("base_ref", params.get("base_oid", "main"))
            if not isinstance(base, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9/._-]*", base) or ".." in base:
                raise Error("invalid_base_ref")
            self.harden(self.repo)
            base_oid = self.run(self.repo, "rev-parse", "--verify", base + "^{commit}")
            parent = self.root / self.repo_id
            parent.mkdir(mode=0o700, exist_ok=True)
            self.directory(parent)
            slot = params.get("slot_name")
            if self.kind == "monorepo_pool":
                if slot not in {f"slot-{i}" for i in range(1, self.max_slots + 1)}:
                    raise Error("invalid_lease")
            elif slot is not None:
                raise Error("invalid_lease")
            target = parent / (slot or lease)
            reused = target.exists() or target.is_symlink()
            if reused:
                if self.kind != "monorepo_pool":
                    raise Error("worktree_exists")
                self.worktree(target)
                if self.run(target, "status", "--porcelain=v1", "-z", "--untracked-files=all"):
                    raise Error("worktree_dirty")
            else:
                if shutil.disk_usage(self.root).free < self.min_free_gb * (1024 ** 3):
                    raise Error("disk_space_low")
                target.mkdir(mode=0o700)
            try:
                probe = self.run(self.repo, "rev-parse", "--verify", "--quiet", "refs/heads/" + branch,
                                 allowed=(0, 1))
                resumed = bool(probe)
                if reused:
                    self.run(target, "checkout", "--detach", base_oid)
                    if self.run(target, "rev-parse", "--verify", "HEAD") != base_oid:
                        raise Error("cas_conflict")
                if not resumed:
                    self.run(self.repo, "update-ref", "--stdin",
                             input=f"create refs/heads/{branch} {base_oid}\n".encode())
                if not reused:
                    self.run(self.repo, "worktree", "add", "--detach", str(target), base_oid)
                self.run(target, "checkout", branch)
            except BaseException:
                if target.exists() and not any(target.iterdir()):
                    target.rmdir()
                raise
            info = self.status(self.worktree(target))
            return {**info, "lease_id": lease, "base_oid": info["head_oid"] if resumed else base_oid,
                    "requested_base_oid": base_oid, "resumed": resumed, "slot_name": slot, "slot_reused": reused}
        path = self.worktree(params.get("worktree", ""))
        if action == "git.status":
            return self.status(path)
        branch = self.branch(params.get("branch"))
        if self.run(path, "symbolic-ref", "--short", "HEAD") != branch:
            raise Error("branch_mismatch")
        if action == "git.commit":
            return self.commit(path, params, branch)
        if action == "git.update_ref":
            old, new = self.oid(params.get("old_oid")), self.oid(params.get("new_oid"))
            if self.run(path, "rev-parse", "--verify", new + "^{commit}") != new:
                raise Error("invalid_new_oid")
            try:
                self.run(path, "update-ref", "refs/heads/" + branch, new, old)
            except Error:
                raise Error("cas_conflict") from None
            return {"branch": branch, "old_oid": old, "new_oid": new}
        if action == "worktree.release":
            status = self.status(path)
            if type(params.get("allow_dirty", False)) is not bool:
                raise Error("invalid_request")
            if status["dirty"] and not params.get("allow_dirty", False):
                raise Error("worktree_dirty")
            if not params.get("allow_dirty", False):
                # Re-verify immediately before removal to narrow any external write race.
                if self.run(path, "status", "--porcelain=v1", "-z", "--untracked-files=all"):
                    raise Error("worktree_dirty")
            if self.kind == "monorepo_pool":
                if params.get("allow_dirty"):
                    self.run(path, "reset", "--hard", status["head_oid"])
                    self.run(path, "clean", "-ffd", "-x")
                self.run(path, "checkout", "--detach", status["head_oid"])
                retained = self.run(self.repo, "rev-parse", "refs/heads/" + branch)
                return {**status, "branch_retained": retained == status["head_oid"], "released": True}
            self.run(self.repo, "worktree", "remove", *(["--force"] if params.get("allow_dirty") else []), str(path))
            # Host worktrees may be invisible here; only remove this lease's registration.
            retained = self.run(self.repo, "rev-parse", "refs/heads/" + branch)
            return {**status, "branch_retained": retained == status["head_oid"], "released": True}
        raise Error("invalid_action_or_params")


def open_directory(path):
    """Walk every component with O_NOFOLLOW, including the configured root."""
    absolute = Path(os.path.abspath(path))
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in absolute.parts[1:]:
            info = os.lstat(part, dir_fd=fd)
            if not stat.S_ISDIR(info.st_mode):
                raise Error("unsafe_directory")
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def validate_owner_name(name):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", name) or ".." in name:
        raise Error("invalid_name")


def ensure_owner_dir(owner_root, name, dir_mode=0o750):
    validate_owner_name(name)
    if not 0 <= dir_mode <= 0o777:
        raise Error("invalid_mode")
    root_fd = open_directory(owner_root)
    try:
        created = False
        try:
            os.mkdir(name, mode=dir_mode, dir_fd=root_fd)
            created = True
        except FileExistsError:
            pass
        try:
            target_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                dir_fd=root_fd)
        except OSError as exc:
            if exc.errno in (errno.ENOTDIR, errno.ELOOP):
                raise Error("unsafe_target") from None
            raise
        try:
            if created:
                os.fchmod(target_fd, dir_mode)
        finally:
            os.close(target_fd)
        return {"name": name, "created": created}
    finally:
        os.close(root_fd)


def handle_request(raw, *, owner_root, dir_mode=0o750, repos_config=None):
    try:
        if len(raw) > MAX_GIT_FRAME:
            raise Error("request_too_large")
        data = json.loads(raw)
        if not isinstance(data, dict) or set(data) != {"schema_version", "action", "params"} or data["schema_version"] != SCHEMA:
            raise Error("invalid_request")
        params = data["params"]
        if len(raw) > (MAX_GIT_FRAME if data["action"] in GIT_ACTIONS else MAX_FRAME):
            raise Error("request_too_large")
        if data["action"] == "health.ping" and params == {}:
            fd = open_directory(owner_root)
            os.close(fd)
            result = {"ok": True}
        elif data["action"] == "ensure_owner_dir" and isinstance(params, dict) and set(params) == {"name"}:
            result = ensure_owner_dir(owner_root, params["name"], dir_mode)
        elif data["action"] in GIT_ACTIONS and isinstance(params, dict):
            allowed = {"repo_id", "worktree", "branch"} | {
                "review.prepare": {"review_id", "base_oid", "head_oid", "body", "prompt"},
                "review.read": {"review_id", "field"},
                "git.status": set(), "git.commit": {"paths", "staged", "message", "old_oid"},
                "git.update_ref": {"old_oid", "new_oid"},
                "worktree.acquire": {"lease_id", "base_ref", "base_oid", "slot_name"},
                "worktree.audit": set(), "git.bundle_export": {"expected_head", "base_oid", "prerequisite_oid"},
                "worktree.release": {"allow_dirty"},
                "worktree.cleanup_terminal": {"released", "expected_head", "merged_oid", "pr_head"}}[data["action"]]
            if data["action"].startswith("review."):
                allowed -= {"worktree", "branch"}
            if set(params) - allowed:
                raise Error("invalid_request")
            with _GIT_LOCK:
                result = ManagedGit(repositories(repos_config), params.get("repo_id")).execute(data["action"], params)
        else:
            raise Error("invalid_action_or_params")
        return {"status": "ok", "result": result}
    except Error as exc:
        return {"status": "failed", "error_code": str(exc), "exit_code": 1}
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError, tarfile.TarError):
        return {"status": "failed", "error_code": "request_rejected", "exit_code": 1}


class _Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(1)
        try:
            raw = self.rfile.readline(MAX_GIT_FRAME + 2)
            response = handle_request(raw[:-1], owner_root=self.server.owner_root, dir_mode=self.server.dir_mode,
                repos_config=getattr(self.server, "repos_config", None)) if raw.endswith(b"\n") else {
                "status": "failed", "error_code": "invalid_frame", "exit_code": 1}
            self.wfile.write(json.dumps(response).encode() + b"\n")
        except OSError:
            pass


def serve(socket_path, owner_root, *, dir_mode=0o750, pid_file=None, repos_config=None):
    fd = open_directory(owner_root)
    os.close(fd)
    path = Path(socket_path)
    try:
        path.parent.mkdir(parents=True, mode=0o750)
        created_parent = True
    except FileExistsError:
        created_parent = False
    fd = open_directory(path.parent)
    os.close(fd)
    if created_parent:
        path.parent.chmod(0o750)
    if path.exists() or path.is_symlink():
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise Error("socket_path_occupied")
        try:
            with socket.socket(socket.AF_UNIX) as probe:
                probe.settimeout(0.2)
                probe.connect(str(path))
            raise Error("already_running")
        except (ConnectionRefusedError, FileNotFoundError):
            path.unlink(missing_ok=True)
    stopped = False
    def stop(*_args):
        nonlocal stopped
        stopped = True
    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    bound = False
    wrote_pid = False
    try:
        with socketserver.UnixStreamServer(str(path), _Handler) as server:
            bound = True
            path.chmod(0o660)
            server.owner_root, server.dir_mode = owner_root, dir_mode
            server.repos_config = repos_config
            server.timeout = 0.1
            if pid_file:
                with open(pid_file, "x", encoding="ascii") as stream:
                    stream.write(str(os.getpid()) + "\n")
                wrote_pid = True
            while not stopped:
                server.handle_request()
    finally:
        if bound:
            path.unlink(missing_ok=True)
        if wrote_pid:
            Path(pid_file).unlink(missing_ok=True)
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--owner-root", required=True)
    parser.add_argument("--dir-mode", type=lambda value: int(value, 8), default=0o750)
    parser.add_argument("--pid-file")
    parser.add_argument("--repos-config", default=os.environ.get("COCODB_REPOS_CONFIG"))
    args = parser.parse_args(argv)
    try:
        if not 0 <= args.dir_mode <= 0o777:
            raise Error("invalid_mode")
        serve(args.socket, args.owner_root, dir_mode=args.dir_mode, pid_file=args.pid_file,
              repos_config=args.repos_config)
        return 0
    except (OSError, ValueError):
        parser.exit(1, "cocodb-fs-helper: startup failed\n")
