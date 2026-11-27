"""Single-action, fail-closed release deployment. No production paths are implicit."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile

from bridge import issue_tree, journal


class DeployError(RuntimeError):
    pass


RELEASE_INVENTORY_FROZEN = True


def _run(*args: str) -> str:
    result = subprocess.run(args, check=True, capture_output=True, text=True)
    return result.stdout.strip()


def _git(source: Path, *args: str) -> str:
    return _run("git", "-C", str(source), *args)


def _gh_json(endpoint: str, runner=None) -> list[dict]:
    try:
        response = issue_tree.api(endpoint, paginate=True, runner=runner,
                                  failure=f"GitHub query failed: {endpoint}",
                                  invalid=f"invalid GitHub response: {endpoint}")
        if not isinstance(response, list):
            raise ValueError()
        rows = issue_tree.pages(response)
        if not all(isinstance(row, dict) for row in rows):
            raise ValueError()
        return rows
    except RuntimeError as exc:
        raise DeployError(str(exc)) from exc
    except ValueError as exc:
        raise DeployError(f"invalid GitHub response: {endpoint}") from exc


def _remote_repo(source: Path, remote: str) -> str:
    url = _git(source, "remote", "get-url", remote)
    match = re.search(r"(?:github\.com[:/])([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+?)(?:\.git)?$", url)
    if not match:
        raise DeployError(f"bridge remote is not a GitHub repository: {remote}")
    return match.group(1)


def _reviewed_bridge(source: Path, commit: str, *, remote: str, branch: str,
                     min_approvals: int, runner=None, allow_unmerged: bool = False) -> dict:
    if min_approvals < 1:
        raise DeployError("minimum approvals must be at least 1")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", remote) or not re.fullmatch(r"[A-Za-z0-9_./-]+", branch):
        raise DeployError("invalid bridge remote or branch")
    ref = f"refs/remotes/{remote}/{branch}"
    try:
        head = _git(source, "rev-parse", "--verify", ref)
    except subprocess.CalledProcessError as exc:
        raise DeployError(f"bridge default branch ref missing: {ref}") from exc
    ancestor = subprocess.run(["git", "-C", str(source), "merge-base", "--is-ancestor", commit, head],
                              capture_output=True, check=False)
    if ancestor.returncode not in (0, 1):
        raise DeployError("bridge ancestry check failed")
    if ancestor.returncode and not allow_unmerged:
        raise DeployError(f"bridge commit is not an ancestor of {remote}/{branch}")
    repo = _remote_repo(source, remote)
    if allow_unmerged:
        return {"repo": repo, "pr": None, "approvals": 0,
                "default_head": head, "allow_unmerged_for_test": True}
    pulls = _gh_json(f"repos/{repo}/commits/{commit}/pulls", runner)
    if not pulls:
        raise DeployError("bridge commit has no associated PR")
    merged = [pr for pr in pulls if pr.get("merged_at") and type(pr.get("number")) is int and pr["number"] > 0]
    if not merged:
        raise DeployError("bridge commit has no merged PR")
    admitted = []
    rejections = set()
    for pr in merged:
        pr_head = pr.get("head")
        pr_head_sha = pr_head.get("sha") if isinstance(pr_head, dict) else None
        if not isinstance(pr_head_sha, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", pr_head_sha):
            rejections.add("bridge merged PR has no valid pre-merge head SHA")
            continue
        user = pr.get("user")
        author = user.get("login") if isinstance(user, dict) else None
        author = author.lower() if isinstance(author, str) else ""
        if not author:
            rejections.add("bridge merged PR has no author login")
            continue
        reviews = _gh_json(f"repos/{repo}/pulls/{pr['number']}/reviews", runner)
        latest = {}
        missing_timestamp = False
        for index, review in enumerate(reviews):
            user = review.get("user")
            login = user.get("login") if isinstance(user, dict) else None
            state = review.get("state")
            if state not in ("APPROVED", "CHANGES_REQUESTED", "DISMISSED") or not isinstance(login, str):
                continue
            login = login.lower()
            if not login or login == author:
                continue
            submitted = review.get("submitted_at")
            if not isinstance(submitted, str) or not submitted:
                missing_timestamp = True
                continue
            order = (submitted, index)
            if login not in latest or order > latest[login][0]:
                latest[login] = (order, state, review.get("commit_id"))
        if missing_timestamp:
            rejections.add("bridge review has no submitted_at timestamp")
            continue
        if any(state == "CHANGES_REQUESTED" for _, state, _ in latest.values()):
            rejections.add("bridge merged PR has current CHANGES_REQUESTED review")
            continue
        reviewers = {login for login, (_, state, review_commit) in latest.items()
                     if state == "APPROVED" and review_commit == pr_head_sha}
        if len(reviewers) >= min_approvals:
            admitted.append({"repo": repo, "pr": pr["number"], "approvals": len(reviewers),
                             "default_head": head, "allow_unmerged_for_test": allow_unmerged})
        elif any(state == "APPROVED" and
                 (not isinstance(review_commit, str) or
                  not re.fullmatch(r"[0-9a-fA-F]{40}", review_commit))
                 for _, state, review_commit in latest.values()):
            rejections.add("bridge APPROVED review has no valid commit_id")
    if admitted:
        return min(admitted, key=lambda result: result["pr"])
    for reason in ("bridge merged PR has no valid pre-merge head SHA",
                   "bridge merged PR has no author login",
                   "bridge review has no submitted_at timestamp",
                   "bridge APPROVED review has no valid commit_id",
                   "bridge merged PR has current CHANGES_REQUESTED review"):
        if reason in rejections:
            raise DeployError(reason)
    raise DeployError(f"bridge merged PR has fewer than {min_approvals} non-author APPROVED reviews")


def _validate_sa_pin(bridge: Path, sa: Path, manifest_sa: dict) -> dict:
    pin_path = bridge / "sa-pin.json"
    if not pin_path.is_file() or subprocess.run(["git", "-C", str(bridge), "ls-files", "--error-unmatch", "sa-pin.json"],
                                                capture_output=True, check=False).returncode:
        raise DeployError("tracked bridge sa-pin.json is required")
    try:
        pin = json.loads(pin_path.read_text(encoding="utf-8"))
        if set(pin) != {"repo", "commit", "tree"} or not all(isinstance(value, str) for value in pin.values()):
            raise ValueError()
    except (ValueError, TypeError) as exc:
        raise DeployError("invalid bridge sa-pin.json") from exc
    if manifest_sa["commit"] != pin["commit"] or manifest_sa["tree"] != pin["tree"]:
        raise DeployError("SA manifest commit/tree differs from bridge sa-pin.json")
    if _remote_repo(sa, "origin") != pin["repo"]:
        raise DeployError("SA source repository differs from bridge sa-pin.json")
    return pin


def _sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def tree_digest(root: Path) -> str:
    """Hash file names, permissions, bytes and symlink destinations."""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if ".g0" in path.parts or (path.is_symlink() and ".g0" in path.readlink().parts):
            raise DeployError(".g0 link is forbidden")
        if path.is_symlink():
            target = os.readlink(path)
            if not path.exists() or not path.resolve().is_relative_to(root.resolve()):
                raise DeployError(f"link escapes release source: {relative}")
            payload = b"L" + target.encode()
        elif path.is_file():
            payload = b"F" + _sha(path).encode() + str(stat.S_IMODE(path.stat().st_mode)).encode()
        elif path.is_dir():
            payload = b"D"
        else:
            raise DeployError(f"unsupported file: {relative}")
        digest.update(relative.encode() + b"\0" + payload + b"\0")
    return digest.hexdigest()


def release_inventory(root: Path, *, frozen: bool = False) -> dict[str, str]:
    """Stable per-path evidence; release.json is excluded to avoid self-reference."""
    mode = stat.S_IMODE(root.stat().st_mode)
    entries = {".": f"D:{(mode & ~0o222) if frozen else mode:o}"}
    for path in sorted(root.rglob("*")):
        name = path.relative_to(root).as_posix()
        if name == "release.json":
            continue
        if path.is_symlink():
            target = os.readlink(path)
            if ".g0" in Path(target).parts or not path.exists() or not path.resolve().is_relative_to(root.resolve()):
                raise DeployError(f"unsafe release link: {name}")
            entries[name] = "L:" + target
        elif path.is_file():
            mode = stat.S_IMODE(path.stat().st_mode)
            entries[name] = f"F:{_sha(path)}:{(mode & ~0o222) if frozen else mode:o}"
        elif path.is_dir():
            mode = stat.S_IMODE(path.stat().st_mode)
            entries[name] = f"D:{(mode & ~0o222) if frozen else mode:o}"
        else:
            raise DeployError(f"unsupported release path: {name}")
    return entries


def inventory_digest(entries: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(entries, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _validate_source(info: dict) -> Path:
    source = Path(info["source"]).resolve(strict=True)
    if not source.is_dir() or not (source / ".git").exists():
        raise DeployError(f"not a git worktree: {source}")
    if _git(source, "status", "--porcelain", "--untracked-files=all"):
        raise DeployError(f"dirty worktree: {source}")
    if _git(source, "rev-parse", "HEAD") != info["commit"]:
        raise DeployError(f"commit mismatch: {source}")
    if _git(source, "rev-parse", "HEAD^{tree}") != info["tree"]:
        raise DeployError(f"tree mismatch: {source}")
    return source


def _tracked_copy(source: Path, target: Path, commit: str) -> None:
    target.mkdir(parents=True)
    entries = subprocess.run(["git", "-C", str(source), "ls-tree", "-r", "-z", commit],
                             check=True, capture_output=True).stdout.split(b"\0")
    for raw in entries:
        if not raw:
            continue
        try:
            header, name = raw.split(b"\t", 1)
            mode, kind, blob = header.split(b" ")
        except ValueError as exc:
            raise DeployError("invalid Git tree entry") from exc
        relative = Path(os.fsdecode(name))
        if relative.is_absolute() or ".." in relative.parts or ".g0" in relative.parts:
            raise DeployError("unsafe tracked path")
        destination = target / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        if kind != b"blob" or mode not in (b"100644", b"100755", b"120000"):
            raise DeployError(f"unsupported tracked path: {relative}")
        payload = subprocess.run(["git", "-C", str(source), "cat-file", "blob", blob.decode("ascii")],
                                 check=True, capture_output=True).stdout
        if mode == b"120000":
            link = os.fsdecode(payload)
            if ".g0" in Path(link).parts or not (destination.parent / link).resolve().is_relative_to(target.resolve()):
                raise DeployError(f"unsafe source link: {relative}")
            destination.symlink_to(link)
        else:
            destination.write_bytes(payload)
            destination.chmod(0o755 if mode == b"100755" else 0o644)
    for path in target.rglob("*"):
        if path.is_symlink() and not path.exists():
            raise DeployError(f"broken source link: {path.relative_to(target)}")


def _copy_tree(source: Path, target: Path) -> None:
    if source.is_symlink() or not source.is_dir():
        raise DeployError("expected ordinary source directory")
    shutil.copytree(source, target, symlinks=True)
    tree_digest(target)  # Reject escaping or .g0 symlinks.


def _verify_sa_build_manifest(root: Path) -> str:
    """Check the E4 manifest against the source and build in this release."""
    package = root / "upstream/dsh-superagent-prototype"
    target = root / "sa-templates/build-manifest.json"
    if not target.is_file():
        raise DeployError("SA build manifest missing: sa-templates/build-manifest.json")
    try:
        manifest = json.loads(target.read_text(encoding="utf-8"))
        sources = [package / name for name in ("package.json", "tsdown.config.ts", "cordis.patch.yml")]
        for folder in ("src", "prompts", "skills", "locale"):
            sources.extend(path for path in (package / folder).rglob("*") if path.is_file())
        if any(not path.is_file() for path in sources):
            raise DeployError("SA build manifest source missing")
        digest = hashlib.sha256()
        for source in sorted(sources):
            digest.update(str(source.relative_to(package)).encode("utf-8") + b"\0")
            digest.update(hashlib.sha256(source.read_bytes()).digest())
        built = sorted((package / "lib").glob("*.js"))
        files = {path.name: _sha(path) for path in built}
        if (not built or "index.js" not in files or
                manifest["packageVersion"] != json.loads(sources[0].read_text(encoding="utf-8"))["version"] or
                manifest["sourceSha256"] != digest.hexdigest() or manifest["files"] != files):
            raise DeployError("SA build manifest does not match source or build")
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise DeployError("invalid SA build manifest") from exc
    return _sha(target)


def _sqlite_version(path: Path, *, kind: str | None = None, isolated: bool = False) -> int:
    if not path.is_file():
        raise DeployError(f"missing SQLite database: {path}")
    if isolated:
        # SQLite may create -wal/-shm even for mode=ro. Read a disposable copy.
        with tempfile.TemporaryDirectory() as scratch:
            copy = Path(scratch) / path.name
            for suffix in ("", "-wal"):
                source = Path(str(path) + suffix)
                if source.is_file():
                    shutil.copy2(source, Path(str(copy) + suffix))
            return _sqlite_version(copy, kind=kind)
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as conn:
        if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise DeployError(f"SQLite quick_check failed: {path}")
        if kind == "sa":
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='kv'").fetchone():
                raise DeployError("SA schema marker kv.schema is missing")
            row = conn.execute("SELECT value FROM kv WHERE key='schema'").fetchone()
            if row is None:
                raise DeployError("SA schema marker kv.schema is missing")
            try:
                version = json.loads(row[0])
            except (TypeError, ValueError) as exc:
                raise DeployError("invalid SA schema marker") from exc
            if type(version) is not int or version < 0:
                raise DeployError("invalid SA schema marker")
            return version
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if kind == "journal":
            tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            required = {"meta", "bindings", "owner_epochs", "operations", "reviews"}
            if not required <= tables:
                raise DeployError("incomplete bridge journal schema")
            meta_columns = {row[1] for row in conn.execute("PRAGMA table_info(meta)")}
            if "schema_version" in meta_columns:
                marks = {row[0] for row in conn.execute("SELECT schema_version FROM meta WHERE schema_version IS NOT NULL")}
                if len(marks) > 1:
                    raise DeployError("conflicting journal meta schema markers")
                if marks:
                    marker = marks.pop()
                    if type(marker) is not int or marker < 0 or (version and marker != version):
                        raise DeployError("journal schema marker mismatch")
                    version = marker
            if version == 0 and any(name.startswith("owner_") and name != "owner_epochs" for name in tables):
                raise DeployError("unversioned owner journal schema")
            if version >= 21 and not {"owner_admission_intents", "owner_control_events"} <= tables:
                raise DeployError("incomplete v21 owner journal schema")
        return version


def check_migration(kind: str, database: Path, target: int, source: Path) -> None:
    """Verify the reviewed source's migration on the isolated deployment copy."""
    if kind not in ("journal", "sa") or not source.is_dir():
        raise DeployError("invalid migration checker arguments")
    actual = _sqlite_version(database, kind=kind)
    if kind == "journal" and actual == 20 and target == 21:
        if not (source / "bridge/journal.py").is_file():
            raise DeployError("reviewed bridge journal source is missing")
        subprocess.run([sys.executable, "-B", "-E", "-c",
                        "import sys; from bridge import journal; journal.connect(sys.argv[1], write=True).close()",
                        str(database.resolve())], cwd=source, check=True)
    if _sqlite_version(database, kind=kind) != target:
        raise DeployError(f"unsupported {kind} migration edge: [{actual}, {target}]")


def _sqlite_backup(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(f"file:{source}?mode=ro", uri=True) as src:
        with sqlite3.connect(target) as dst:
            src.backup(dst)
    _sqlite_version(target)


def _copy_state(source: Path, target: Path) -> None:
    if not source.is_dir() or source.is_symlink():
        raise DeployError(f"missing SA state directory: {source}")
    target.mkdir(parents=True)
    for path in sorted(source.rglob("*")):
        relative = path.relative_to(source)
        dest = target / relative
        if path.is_symlink():
            raise DeployError(f"SA state symlink forbidden: {relative}")
        if path.is_dir():
            dest.mkdir(exist_ok=True)
        elif path.name.endswith(("-wal", "-shm")):
            continue
        elif path.suffix == ".sqlite":
            _sqlite_backup(path, dest)
        elif path.is_file():
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, dest)
        else:
            raise DeployError(f"unsupported SA state path: {relative}")


def _freeze(root: Path) -> None:
    for path in sorted(root.rglob("*"), reverse=True):
        if path.is_symlink():
            continue
        mode = stat.S_IMODE(path.stat().st_mode)
        path.chmod(mode & ~0o222)
    root.chmod(stat.S_IMODE(root.stat().st_mode) & ~0o222)


def _verify_frozen(root: Path) -> None:
    if stat.S_IMODE(root.stat().st_mode) & 0o222:
        raise DeployError(f"writable release root: {root}")
    for path in root.rglob("*"):
        if not path.is_symlink() and stat.S_IMODE(path.stat().st_mode) & 0o222:
            raise DeployError(f"writable release source: {path}")


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                     prefix=".receipt-", delete=False) as stream:
        temp = Path(stream.name)
        json.dump(value, stream, ensure_ascii=False, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)
    _fsync_dir(path.parent)


def _epoch_marks(path: Path) -> dict[tuple[str, str], int]:
    result: dict[tuple[str, str], int] = {}
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as conn:
        for table in ("bindings", "owner_epochs"):
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                continue
            for task, item, epoch in conn.execute(f"SELECT task_ref,work_item_id,MAX(owner_epoch) FROM {table} GROUP BY task_ref,work_item_id"):
                key = (task, item)
                result[key] = max(result.get(key, 0), epoch or 0)
    return result


def _invalidate_epochs(journal_path: Path, before: dict, observed: dict) -> None:
    with sqlite3.connect(journal_path) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS owner_epochs (task_ref TEXT NOT NULL, work_item_id TEXT NOT NULL, owner_epoch INTEGER NOT NULL, PRIMARY KEY(task_ref, work_item_id))")
        for key in before.keys() | observed.keys():
            epoch = max(before.get(key, 0), observed.get(key, 0)) + 1
            conn.execute("INSERT INTO owner_epochs VALUES (?,?,?) ON CONFLICT(task_ref,work_item_id) DO UPDATE SET owner_epoch=MAX(owner_epoch,excluded.owner_epoch)", (*key, epoch))


class CommandService:
    """Explicit adapter contract: executable action [service], no shell."""
    def __init__(self, executable: str, services: list[str]):
        self.executable = executable
        self.services = services

    def _call(self, action: str, service: str | None = None) -> None:
        argv = [self.executable, action] + ([service] if service else [])
        subprocess.run(argv, check=True)

    def hold(self): self._call("hold")
    def quiesce(self): self._call("quiesce")
    def stop(self):
        for service in self.services:
            self._call("stop", service)
    def release(self): self._call("release")
    def restart(self):
        for service in self.services:
            self._call("restart", service)
    def healthy(self) -> bool:
        return all(subprocess.run([self.executable, "health", service],
                                  check=False).returncode == 0 for service in self.services)
    def verify(self, release_id: str) -> bool:
        return all(subprocess.run([self.executable, "verify", service, release_id],
                                  check=False).returncode == 0 for service in self.services)
    def inspect(self) -> dict:
        identities = {}
        for service in self.services:
            output = subprocess.run([self.executable, "status", service], check=True,
                                    capture_output=True, text=True).stdout
            reported = json.loads(output)
            identities[service] = {key: reported[key] for key in
                                   ("pid", "start_marker", "executable", "version")}
        return identities


class CommandMigrationCheck:
    """Run a reviewed migration preview on an isolated SQLite copy."""
    def __init__(self, executable: str):
        self.executable = executable

    def __call__(self, kind: str, database: Path, target: int, source: Path) -> None:
        subprocess.run([self.executable, kind, str(database), str(target), str(source)], check=True)


class Deployer:
    def __init__(self, manifest: dict, *, release_root: Path, current: Path,
                 journal_path: Path, sa_state: Path, backup_root: Path, service,
                 migration_check=None, sa_build_manifest_command=None,
                 sa_install_command=None, sa_build_command=None, bridge_remote="origin",
                 bridge_branch="main", min_approvals=1, gh_runner=None,
                 allow_unmerged_for_test=False):
        if "schema" not in manifest:
            schema_file = Path(__file__).resolve().parents[1] / "deploy/release-schema.json"
            schema = json.loads(schema_file.read_text(encoding="utf-8"))["schema"]
            manifest = {**manifest, "schema": schema}
        self.manifest = manifest
        self.release_root = release_root.absolute()
        self.current = current.absolute()
        self.journal_path = journal_path.absolute()
        self.sa_state = sa_state.absolute()
        self.sa_hold = self.sa_state.parent / "sa-hold.json"
        self.backup_root = backup_root.absolute()
        self.service = service
        self.migration_check = migration_check
        self.sa_build_manifest_command = sa_build_manifest_command or ["python3", "bin/cocodb-sa-build-manifest"]
        self.sa_install_command = sa_install_command or ["pnpm", "install", "--frozen-lockfile"]
        self.sa_build_command = sa_build_command or ["pnpm", "build"]
        self.bridge_remote = bridge_remote
        self.bridge_branch = bridge_branch
        self.min_approvals = min_approvals
        self.gh_runner = gh_runner
        self.allow_unmerged_for_test = allow_unmerged_for_test
        if allow_unmerged_for_test and os.environ.get("COCODB_TEST_FIXTURE") != "1":
            raise DeployError("--allow-unmerged-for-test requires COCODB_TEST_FIXTURE=1")
        self.release_id = manifest["release_id"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,100}", self.release_id):
            raise DeployError("invalid release id")
        if self.current.parent != self.release_root:
            raise DeployError("current must be directly in release root")
        self.release = self.release_root / "releases" / self.release_id
        self.backup = self.backup_root / self.release_id
        self.receipt_path = self.backup / "receipt.json"

    def _current(self) -> str | None:
        if not self.current.is_symlink():
            if self.current.exists():
                raise DeployError("current is not a symlink")
            return None
        target = self.current.resolve(strict=True)
        if target.parent != self.release_root / "releases":
            raise DeployError("current escapes release root")
        return target.name

    def _switch(self, release_id: str | None) -> None:
        temporary = self.release_root / (".current-" + self.release_id)
        if temporary.exists() or temporary.is_symlink():
            temporary.unlink()
        if release_id is None:
            self.current.unlink(missing_ok=True)
            return
        temporary.symlink_to(Path("releases") / release_id, target_is_directory=True)
        os.replace(temporary, self.current)
        _fsync_dir(self.release_root)

    def _validate_schema(self, journal_file: Path, sa_file: Path, *, isolated: bool = False) -> dict:
        versions = {"journal": _sqlite_version(journal_file, kind="journal", isolated=isolated),
                    "sa": _sqlite_version(sa_file, kind="sa", isolated=isolated)}
        for kind, actual in versions.items():
            contract = self.manifest["schema"][kind]
            edge = [actual, contract["to"]]
            if ((kind == "journal" and contract["to"] != journal.SCHEMA_VERSION) or
                    contract["to"] < contract["from"] or
                    (actual != contract["to"] and
                     (actual != contract["from"] or edge not in contract["allowed"] or contract["to"] < actual))):
                raise DeployError(f"incompatible {kind} schema edge: {edge}")
            if contract["to"] > actual and self.migration_check is None:
                raise DeployError(f"{kind} forward migration checker is required")
        return versions

    def preflight(self, expected: str | None) -> dict:
        old = self._current()
        if old != expected:
            raise DeployError(f"current release mismatch: {old!r} != {expected!r}")
        bridge = _validate_source(self.manifest["bridge"])
        sa = _validate_source(self.manifest["sa"])
        review = _reviewed_bridge(bridge, self.manifest["bridge"]["commit"],
                                  remote=self.bridge_remote, branch=self.bridge_branch,
                                  min_approvals=self.min_approvals, runner=self.gh_runner,
                                  allow_unmerged=self.allow_unmerged_for_test)
        pin = _validate_sa_pin(bridge, sa, self.manifest["sa"])
        if (self.sa_build_manifest_command == ["python3", "bin/cocodb-sa-build-manifest"] and
                not (bridge / "bin/cocodb-sa-build-manifest").is_file()):
            raise DeployError("SA build manifest script missing: bin/cocodb-sa-build-manifest")
        config = Path(self.manifest["config"]["source"]).resolve(strict=True)
        template_rel = Path(self.manifest["sa_template"]["path"])
        if template_rel.is_absolute() or ".." in template_rel.parts:
            raise DeployError("unsafe template path")
        template = bridge / template_rel
        modules = Path(self.manifest["sa_modules"]["source"]).resolve(strict=True)
        for kind, path, expected_hash in (
            ("config", config, self.manifest["config"]["sha256"]),
            ("template", template, self.manifest["sa_template"]["sha256"]),
            ("modules", modules, self.manifest["sa_modules"]["sha256"]),
        ):
            if not path.is_dir() or tree_digest(path) != expected_hash:
                raise DeployError(f"{kind} digest mismatch")
        if not all((template / name).is_file() for name in (
                "AGENTS.md", "dsh-home/AGENTS.md", "dsh-home/cordis.patch.yml",
                "dsh-home/profiles/superagent/package.json",
                "dsh-home/profiles/superagent/cordis.yml")):
            raise DeployError("incomplete reviewed SA template")
        if ".g0" in str(template) or ".g0" in str(modules):
            raise DeployError(".g0 bootstrap forbidden")
        launcher = bridge / "bin/cocodb-sa-prod"
        if launcher.is_file() and ".g0/sa/dsh-home" in launcher.read_text(encoding="utf-8"):
            raise DeployError("legacy .g0 SA bootstrap remains in candidate")
        effective = (template / "AGENTS.md").read_text(encoding="utf-8")
        if any(phrase in effective for phrase in ("Owner 按父 Issue 切子 Issue", "调度者只调度", "sol61 审")):
            raise DeployError("obsolete SA rules in production template")
        if "cursor" in (template / "dsh-home/cordis.patch.yml").read_text(encoding="utf-8").lower():
            raise DeployError("Cursor provider in production template")
        runtime = self.manifest["runtime"]
        for name in ("hapi", "runner", "node", "dsh", "wrapper", "unit"):
            asset = runtime[name]
            path = Path(asset["path"]).resolve(strict=True)
            if ".g0" in path.parts or not path.is_file() or _sha(path) != asset["sha256"]:
                raise DeployError(f"{name} runtime digest mismatch")
            if not asset["version"]:
                raise DeployError(f"missing {name} runtime version")
        if not runtime["model_resolver_version"] or not runtime["router_migration_marker"]:
            raise DeployError("missing model/router version marker")
        if not isinstance(runtime["env_names"], list) or not all(isinstance(key, str) for key in runtime["env_names"]):
            raise DeployError("invalid environment variable names")
        env_digest = hashlib.sha256(json.dumps(runtime["nonsecret_env"], sort_keys=True).encode()).hexdigest()
        if env_digest != runtime["nonsecret_env_sha256"]:
            raise DeployError("nonsecret environment digest mismatch")
        versions = self._validate_schema(self.journal_path, self.sa_state / "orchestrator.sqlite", isolated=True)
        return {"old_release": old, "new_release": self.release_id,
                "bridge_commit": self.manifest["bridge"]["commit"],
                "sa_commit": self.manifest["sa"]["commit"],
                "bridge_review": review,
                "sa_pin": pin,
                "config_version": self.manifest["config"]["version"],
                "schema": versions, "backup": str(self.backup),
                "manifest_sha256": hashlib.sha256(json.dumps(self.manifest, sort_keys=True).encode()).hexdigest(),
                "config_sha256": self.manifest["config"]["sha256"],
                "template_sha256": self.manifest["sa_template"]["sha256"],
                "modules_sha256": self.manifest["sa_modules"]["sha256"],
                "runtime_versions": {name: runtime[name]["version"] for name in ("hapi", "runner", "node", "dsh", "wrapper", "unit")},
                "router_migration_marker": runtime["router_migration_marker"],
                "model_resolver_version": runtime["model_resolver_version"],
                "env_names": runtime["env_names"],
                "nonsecret_env_sha256": env_digest}

    def plan(self, expected: str | None) -> dict:
        return self.preflight(expected)

    def _build_release(self, bridge: Path, sa: Path) -> None:
        if self.release.exists():
            raise DeployError("release id already exists")
        staging = self.release_root / "releases" / ("." + self.release_id + ".staging")
        if staging.exists():
            shutil.rmtree(staging)
        staging.mkdir(parents=True)
        try:
            _tracked_copy(bridge, staging / "bridge", self.manifest["bridge"]["commit"])
            _tracked_copy(sa, staging / "sa", self.manifest["sa"]["commit"])
            package_link = staging / "bridge/upstream/dsh-superagent-prototype"
            package_link.parent.mkdir(parents=True, exist_ok=True)
            if package_link.exists() or package_link.is_symlink():
                raise DeployError("SA package path already exists in bridge release")
            package_link.symlink_to("../../sa", target_is_directory=True)
            for command, cwd in ((self.sa_install_command, staging / "sa"),
                                 (self.sa_build_command, staging / "sa"),
                                 (self.sa_build_manifest_command, staging / "bridge")):
                try:
                    subprocess.run(command, cwd=cwd, check=True)
                except (OSError, subprocess.CalledProcessError) as exc:
                    raise DeployError(f"SA release preparation failed: {command[0]}") from exc
            sa_build_manifest_sha256 = _verify_sa_build_manifest(staging / "bridge")
            _copy_tree(Path(self.manifest["config"]["source"]), staging / "config")
            template = staging / "bridge" / self.manifest["sa_template"]["path"]
            _copy_tree(template / "dsh-home", staging / "sa-prod" / "dsh-home")
            shutil.copy2(template / "AGENTS.md", staging / "sa-prod" / "AGENTS.md")
            modules = staging / "sa-prod" / "dsh-home" / "profiles" / "superagent" / "node_modules"
            if modules.exists() or modules.is_symlink():
                raise DeployError("template already contains node_modules")
            _copy_tree(Path(self.manifest["sa_modules"]["source"]), modules)
            metadata = {
                "release_id": self.release_id,
                "bridge": {key: self.manifest["bridge"][key] for key in ("commit", "tree")},
                "sa": {key: self.manifest["sa"][key] for key in ("commit", "tree")},
                "config": {key: self.manifest["config"][key] for key in ("version", "sha256")},
                "sa_template_sha256": self.manifest["sa_template"]["sha256"],
                "sa_modules_sha256": self.manifest["sa_modules"]["sha256"],
                "sa_build_manifest_sha256": sa_build_manifest_sha256,
                "runtime": {name: {key: self.manifest["runtime"][name][key] for key in ("path", "sha256", "version")}
                            for name in ("hapi", "runner", "node", "dsh", "wrapper", "unit")},
                "schema": self.manifest["schema"],
                "router_migration_marker": self.manifest["runtime"]["router_migration_marker"],
                "model_resolver_version": self.manifest["runtime"]["model_resolver_version"],
                "env_names": self.manifest["runtime"]["env_names"],
                "nonsecret_env_sha256": self.manifest["runtime"]["nonsecret_env_sha256"],
            }
            inventory = release_inventory(staging, frozen=RELEASE_INVENTORY_FROZEN)
            metadata["release_inventory"] = inventory
            metadata["release_tree_sha256"] = inventory_digest(inventory)
            (staging / "release.json").write_text(json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8")
            if _verify_sa_build_manifest(staging / "bridge") != sa_build_manifest_sha256:
                raise DeployError("SA build manifest changed before release seal")
            tree_digest(staging)
            _freeze(staging)
            _verify_frozen(staging)
            os.replace(staging, self.release)
            _fsync_dir(self.release.parent)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise

    def apply(self, expected: str | None) -> dict:
        previous_umask = os.umask(0o077)
        try:
            return self._apply(expected)
        finally:
            os.umask(previous_umask)

    def _apply(self, expected: str | None) -> dict:
        if self.receipt_path.is_file():
            bridge = _validate_source(self.manifest["bridge"])
            sa = _validate_source(self.manifest["sa"])
            _reviewed_bridge(bridge, self.manifest["bridge"]["commit"],
                             remote=self.bridge_remote, branch=self.bridge_branch,
                             min_approvals=self.min_approvals, runner=self.gh_runner,
                             allow_unmerged=self.allow_unmerged_for_test)
            _validate_sa_pin(bridge, sa, self.manifest["sa"])
        if not self.backup.exists():
            self.preflight(expected)  # Reject bad inputs before creating any path.
        self.release_root.mkdir(parents=True, exist_ok=True)
        self.backup_root.mkdir(parents=True, exist_ok=True)
        with (self.release_root / ".deploy.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            resume_backup = False
            if self.receipt_path.is_file():
                receipt = json.loads(self.receipt_path.read_text())
                digest = hashlib.sha256(json.dumps(self.manifest, sort_keys=True).encode()).hexdigest()
                if receipt.get("manifest_sha256") != digest:
                    raise DeployError("deployment id has a different manifest")
                if receipt["phase"] == "committed" and self._current() != self.release_id:
                    raise DeployError("committed deployment is no longer current")
                if receipt.get("backup_complete") is False:
                    if receipt["phase"] not in ("preflight", "rollback_pending", "rolled_back"):
                        raise DeployError("cannot resume incomplete backup in this phase")
                    if self.backup.is_symlink() or self.receipt_path.is_symlink():
                        raise DeployError("cannot resume incomplete backup through a symlink")
                    old_release = receipt.get("old_release")
                    if (receipt.get("new_release") != self.release_id or not old_release or
                            old_release == self.release_id or self._current() != old_release):
                        raise DeployError("cannot resume incomplete backup: unchanged previous release required")
                    if self.release.exists() or self.release.is_symlink():
                        raise DeployError("release id already exists")
                    plan = self.preflight(expected)
                    if plan["old_release"] != old_release:
                        raise DeployError("cannot resume incomplete backup: unchanged previous release required")
                    _verify_frozen(self.current.resolve())
                    receipt.update(plan)
                    receipt["phase"] = "preflight"
                    resume_backup = True
                else:
                    if receipt["phase"] not in ("committed", "rolled_back"):
                        self._restore(receipt, switched=self._current() == self.release_id)
                    return receipt
            else:
                plan = self.preflight(expected)
                if plan["old_release"] is None:
                    raise DeployError("apply requires a previous release for rollback")
                if self.backup.exists() or self.release.exists():
                    raise DeployError("deployment id already used; inspect receipt before retry")
                self.backup.mkdir(mode=0o700)
                receipt = {**plan, "phase": "preflight", "unknown_external": [],
                           "dispatch_held": False, "backup_complete": False,
                           "manual_confirmation_required": False}
            _atomic_json(self.receipt_path, receipt)
            switched = False
            try:
                self.service.hold()
                receipt["dispatch_held"] = True
                self.service.quiesce()
                if resume_backup:
                    # Replace only the incomplete backup payload, never the receipt or live state.
                    for name in ("journal.sqlite", "journal.sqlite-wal", "journal.sqlite-shm",
                                 "journal.sqlite-journal", "sa-hold.json"):
                        (self.backup / name).unlink(missing_ok=True)
                    if (self.backup / "sa-state").exists():
                        shutil.rmtree(self.backup / "sa-state")
                _sqlite_backup(self.journal_path, self.backup / "journal.sqlite")
                _copy_state(self.sa_state, self.backup / "sa-state")
                if self.sa_hold.is_symlink():
                    raise DeployError("SA hold symlink forbidden")
                if self.sa_hold.is_file():
                    shutil.copy2(self.sa_hold, self.backup / "sa-hold.json")
                    receipt["backup_sa_hold_sha256"] = _sha(self.backup / "sa-hold.json")
                else:
                    receipt["backup_sa_hold_sha256"] = None
                receipt["backup_journal_sha256"] = _sha(self.backup / "journal.sqlite")
                receipt["backup_sa_sha256"] = tree_digest(self.backup / "sa-state")
                receipt["phase"] = "backup"
                receipt["backup_complete"] = True
                _atomic_json(self.receipt_path, receipt)
                versions = self._validate_schema(self.backup / "journal.sqlite", self.backup / "sa-state/orchestrator.sqlite")
                # Exercise the bridge's additive migration against the isolated backup.
                with tempfile.TemporaryDirectory(dir=self.backup) as check_dir:
                    check_db = Path(check_dir) / "journal.sqlite"
                    _sqlite_backup(self.backup / "journal.sqlite", check_db)
                    journal_target = self.manifest["schema"]["journal"]["to"]
                    if (versions["journal"], journal_target) != (20, 21):
                        with journal.connect(check_db, write=True):
                            pass
                    if self.migration_check:
                        self.migration_check("journal", check_db, journal_target,
                                             Path(self.manifest["bridge"]["source"]))
                    if _sqlite_version(check_db, kind="journal") != journal_target:
                        raise DeployError("journal migration preview did not reach target")
                    sa_check = Path(check_dir) / "orchestrator.sqlite"
                    _sqlite_backup(self.backup / "sa-state/orchestrator.sqlite", sa_check)
                    if self.migration_check:
                        self.migration_check("sa", sa_check, self.manifest["schema"]["sa"]["to"],
                                             Path(self.manifest["sa"]["source"]))
                    if _sqlite_version(sa_check, kind="sa") != self.manifest["schema"]["sa"]["to"]:
                        raise DeployError("SA migration preview did not reach target")
                self._build_release(Path(self.manifest["bridge"]["source"]).resolve(),
                                    Path(self.manifest["sa"]["source"]).resolve())
                receipt["release_sha256"] = tree_digest(self.release)
                self._switch(self.release_id)
                switched = True
                receipt["phase"] = "switched"
                _atomic_json(self.receipt_path, receipt)
                self.service.restart()
                if not self.service.healthy():
                    raise DeployError("health check failed")
                if not self.service.verify(self.release_id):
                    raise DeployError("service release identity mismatch")
                receipt["service_identity"] = self.service.inspect()
                for kind, path in (("journal", self.journal_path), ("sa", self.sa_state / "orchestrator.sqlite")):
                    if _sqlite_version(path, kind=kind) != self.manifest["schema"][kind]["to"]:
                        raise DeployError(f"{kind} schema did not reach target")
                _verify_frozen(self.release)
                release_metadata = json.loads((self.release / "release.json").read_text(encoding="utf-8"))
                if _verify_sa_build_manifest(self.release / "bridge") != release_metadata["sa_build_manifest_sha256"]:
                    raise DeployError("SA build manifest changed after release seal")
                if tree_digest(self.release) != receipt["release_sha256"]:
                    raise DeployError("release digest changed after switch")
                for key in ("error", "rollback_error", "rollback_stage", "service_down"):
                    receipt.pop(key, None)
                receipt["phase"] = "verified"
                _atomic_json(self.receipt_path, receipt)
                # Re-applying does not confirm unknown external effects from an earlier rollback.
                if not receipt["manual_confirmation_required"]:
                    self.service.release()
                    receipt["dispatch_held"] = False
                receipt["phase"] = "committed"
                _atomic_json(self.receipt_path, receipt)
                return receipt
            except BaseException as exc:
                receipt["phase"] = "rollback_pending"
                receipt["manual_confirmation_required"] = True
                receipt["error"] = type(exc).__name__ + ": " + str(exc)
                _atomic_json(self.receipt_path, receipt)
                if receipt["dispatch_held"]:
                    self._restore(receipt, switched=switched)
                raise

    def _restore(self, receipt: dict, *, switched: bool) -> None:
        receipt["phase"] = "rollback_pending"
        receipt["manual_confirmation_required"] = True
        receipt["unknown_external"] = ["delivery", "job", "pr", "hapi_session"]
        receipt["rollback_stage"] = "hold"
        _atomic_json(self.receipt_path, receipt)
        try:
            self._restore_steps(receipt, switched=switched)
        except BaseException as exc:
            receipt["phase"] = "rollback_pending"
            receipt["rollback_error"] = type(exc).__name__ + ": " + str(exc)
            # Once services may be quiesced, failed recovery cannot certify a live old release.
            if receipt.get("dispatch_held") or receipt.get("rollback_stage") != "hold":
                receipt["service_down"] = True
            if receipt.get("service_down"):
                receipt["rollback_error"] = "service_down: " + receipt["rollback_error"]
            _atomic_json(self.receipt_path, receipt)
            if receipt.get("service_down"):
                raise DeployError(receipt["rollback_error"]) from exc
            raise

    def _restore_steps(self, receipt: dict, *, switched: bool) -> None:
        self.service.hold()
        receipt["dispatch_held"] = True
        receipt["rollback_stage"] = "quiesce"
        _atomic_json(self.receipt_path, receipt)
        self.service.quiesce()
        snapshot = self.backup / "journal.sqlite"
        if not receipt.get("backup_complete"):
            old_release = receipt.get("old_release")
            if switched or not old_release or old_release == self.release_id or self._current() != old_release:
                raise DeployError("cannot roll back incomplete backup: unchanged previous release required")
            # Failure before a complete backup and switch: live state has not been touched.
            self._finish_rollback(receipt)
            return
        if _sha(snapshot) != receipt.get("backup_journal_sha256") or tree_digest(self.backup / "sa-state") != receipt.get("backup_sa_sha256"):
            raise DeployError("backup digest mismatch")
        hold_digest = receipt.get("backup_sa_hold_sha256")
        if hold_digest is not None and _sha(self.backup / "sa-hold.json") != hold_digest:
            raise DeployError("SA hold backup digest mismatch")
        before = _epoch_marks(snapshot)
        actual = self._current()
        if actual not in (self.release_id, receipt["old_release"]):
            raise DeployError("current changed during rollback")
        receipt["rollback_stage"] = "stop"
        _atomic_json(self.receipt_path, receipt)
        self.service.stop()  # Contract: all services have closed their SQLite handles.
        observed = _epoch_marks(self.journal_path)
        if switched or actual == self.release_id:
            receipt["rollback_stage"] = "switch"
            _atomic_json(self.receipt_path, receipt)
            self._switch(receipt["old_release"])
        receipt["rollback_stage"] = "restore_state"
        _atomic_json(self.receipt_path, receipt)
        _sqlite_backup(snapshot, self.journal_path)
        shutil.rmtree(self.sa_state)
        _copy_state(self.backup / "sa-state", self.sa_state)
        if "backup_sa_hold_sha256" not in receipt:
            pass  # Legacy receipt: the external hold was never snapshotted.
        elif hold_digest is None:
            self.sa_hold.unlink(missing_ok=True)
        else:
            temporary_hold = self.sa_hold.with_name(self.sa_hold.name + ".restore-" + self.release_id)
            shutil.copy2(self.backup / "sa-hold.json", temporary_hold)
            os.replace(temporary_hold, self.sa_hold)
        _invalidate_epochs(self.journal_path, before, observed)
        self._finish_rollback(receipt)

    def _finish_rollback(self, receipt: dict) -> None:
        receipt["rollback_stage"] = "restart"
        _atomic_json(self.receipt_path, receipt)
        if self._current() != receipt["old_release"]:
            raise DeployError("previous release identity mismatch")
        self.service.restart()
        if not self.service.healthy():
            raise DeployError("previous release unhealthy after rollback")
        if not self.service.verify(receipt["old_release"]):
            raise DeployError("previous release identity mismatch")
        receipt["rollback_service_identity"] = self.service.inspect()
        if self._current() != receipt["old_release"]:
            raise DeployError("previous release identity mismatch")
        _verify_frozen(self.current.resolve())
        receipt["phase"] = "rolled_back"
        receipt.pop("rollback_error", None)
        receipt.pop("rollback_stage", None)
        receipt.pop("service_down", None)
        _atomic_json(self.receipt_path, receipt)

    def rollback(self) -> dict:
        if not self.receipt_path.is_file():
            raise DeployError("unknown deployment id")
        with (self.release_root / ".deploy.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            receipt = json.loads(self.receipt_path.read_text())
            if receipt["phase"] == "rolled_back":
                return receipt
            if receipt["phase"] == "committed" and self._current() != self.release_id:
                raise DeployError("committed release is no longer current")
            if receipt["phase"] not in ("committed", "rollback_pending"):
                raise DeployError("deployment is not ready for explicit rollback")
            if self._current() not in (self.release_id, receipt["old_release"]):
                raise DeployError("current changed during rollback")
            self._restore(receipt, switched=self._current() == self.release_id)
            return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "apply", "status", "rollback"))
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--expect-current", default=None)
    parser.add_argument("--release-root", type=Path, default=os.environ.get("COCODB_RELEASE_ROOT"))
    parser.add_argument("--current", type=Path, default=os.environ.get("COCODB_CURRENT"))
    parser.add_argument("--journal", type=Path, default=os.environ.get("COCODB_JOURNAL"))
    parser.add_argument("--sa-state", type=Path, default=os.environ.get("COCODB_SA_STATE"))
    parser.add_argument("--backup-root", type=Path, default=os.environ.get("COCODB_BACKUP_ROOT"))
    parser.add_argument("--service-control", default=os.environ.get("COCODB_SERVICE_CONTROL"))
    parser.add_argument("--migration-checker", default=os.environ.get("COCODB_MIGRATION_CHECKER"))
    parser.add_argument("--sa-build-manifest-command", default=os.environ.get("COCODB_SA_BUILD_MANIFEST_COMMAND", "python3 bin/cocodb-sa-build-manifest"))
    parser.add_argument("--service", action="append", default=[])
    parser.add_argument("--bridge-remote", default=os.environ.get("COCODB_BRIDGE_REMOTE", "origin"))
    parser.add_argument("--bridge-branch", default=os.environ.get("COCODB_BRIDGE_BRANCH", "main"))
    parser.add_argument("--min-approvals", type=int, default=os.environ.get("COCODB_MIN_APPROVALS", "1"))
    parser.add_argument("--allow-unmerged-for-test", action="store_true")
    parser.add_argument("--deployment-id")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.action in ("plan", "apply") and not args.manifest:
            raise DeployError("--manifest is required")
        if any(value is None for value in (args.release_root, args.current, args.journal, args.sa_state, args.backup_root)):
            raise DeployError("release/current/journal/sa-state/backup paths are required")
        if args.action == "rollback" and not args.deployment_id:
            raise DeployError("--deployment-id is required")
        if args.dry_run and args.action not in ("plan", "apply"):
            raise DeployError("--dry-run is only valid for plan/apply")
        manifest = json.loads(args.manifest.read_text()) if args.manifest else {"release_id": args.deployment_id or "status"}
        service = CommandService(args.service_control, args.service) if args.service_control else None
        deployer = Deployer(manifest, release_root=args.release_root, current=args.current,
                            journal_path=args.journal, sa_state=args.sa_state,
                            backup_root=args.backup_root, service=service,
                            migration_check=CommandMigrationCheck(args.migration_checker) if args.migration_checker else None,
                            sa_build_manifest_command=shlex.split(args.sa_build_manifest_command),
                            bridge_remote=args.bridge_remote, bridge_branch=args.bridge_branch,
                            min_approvals=args.min_approvals,
                            allow_unmerged_for_test=args.allow_unmerged_for_test)
        if args.action == "status":
            if not service or not args.service:
                raise DeployError("status requires --service-control and --service")
            current_release = deployer._current()
            result = {"current": current_release, "journal_schema": _sqlite_version(args.journal, kind="journal", isolated=True),
                      "sa_schema": _sqlite_version(args.sa_state / "orchestrator.sqlite", kind="sa", isolated=True),
                      "service_identity": service.inspect(),
                      "service_identity_ok": bool(current_release and service.verify(current_release))}
        elif args.action == "plan" or args.dry_run:
            result = deployer.plan(args.expect_current)
        elif args.action == "apply":
            if not service or not args.service:
                raise DeployError("apply requires --service-control and --service")
            result = deployer.apply(args.expect_current)
        else:
            if not service or not args.service:
                raise DeployError("rollback requires --service-control and --service")
            result = deployer.rollback()
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0
    except (DeployError, OSError, KeyError, ValueError, sqlite3.Error, subprocess.CalledProcessError) as exc:
        print(f"cocodb-deploy: {exc}", file=sys.stderr)
        return 1
