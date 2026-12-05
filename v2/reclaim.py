"""Kind registry and narrowly owned cleanup hooks. Closing is not reclamation."""
import json
from pathlib import Path
import shutil
import subprocess

from .hapi_client import is_archived, metadata


class Kinds:
    def __init__(self, path=None):
        self.entries = json.loads(Path(path or Path(__file__).with_name("kinds.json")).read_text())

    def get(self, kind):
        # Root Issue is the logical v4f Owner, not a sixth child kind.
        return self.entries[kind] if kind is not None else {"archive_on_close": True, "gate": {}}

    def label(self, kind):
        return self.entries.get(kind, {}).get("label")

    def title(self, kind, title):
        if kind is None:
            return title
        prefix = self.get(kind)["prefix"]
        return title if title.startswith(prefix + " ") else f"{prefix} {title}"

    def missing(self, kind, facts):
        gate = self.get(kind).get("gate", {})
        required = list(gate.get("required", []))
        required.extend(value for key, value in gate.get("when", {}).items() if facts.get(key))
        return [field for field in required if not facts.get(field)]


def owned(origin, session):
    return (session.get("id") == origin.get("session_id")
            and metadata(session).get("path") == origin.get("directory")
            and metadata(session).get("machineId") == origin.get("machine_id"))


def result(state, detail):
    return {"state": state, "detail": detail}


def run_command(args):
    return subprocess.run(args, text=True, capture_output=True, timeout=120)


class Reclaimer:
    def __init__(self, kinds, *, temporary_root=None, local_machine_id=None,
                 command=run_command, hooks=None):
        self.kinds = kinds
        self.temporary_root = Path(temporary_root).resolve() if temporary_root else None
        self.local_machine_id = local_machine_id
        self.command = command
        self.hooks = {"worktree": self.worktree, "host": self.host, **(hooks or {})}

    def reclaim(self, kind, origin, session, *, explicit=False):
        config = self.kinds.get(kind)
        if config.get("explicit_reclaim_only") and not explicit:
            return result("retained", "manual session/workspace kept by default")
        if not origin.get("stopped_at") or not owned(origin, session) or not is_archived(session):
            return result("retained", "run ownership or actual stop has not been confirmed")
        name = config.get("reclaim_hook")
        if not name:
            return result("reclaimed", "no local resource hook for this kind")
        if origin["resources"] and (not self.local_machine_id or self.local_machine_id != origin["machine_id"]):
            return result("retained", "local resource host does not match the origin machine")
        try:
            return self.hooks[name](origin)
        except (OSError, subprocess.SubprocessError, ValueError, KeyError) as exc:
            return result("retained", f"cleanup not confirmed: {exc}")

    def _git(self, path, *args):
        return self.command(["git", "-C", str(path), *args])

    def _worktrees(self, repo):
        listing = self._git(repo, "-c", "core.quotePath=false", "worktree", "list", "--porcelain")
        if listing.returncode:
            raise ValueError("cannot verify registered worktrees")
        records = []
        for item in listing.stdout.split("\n\n"):
            record = dict(line.split(" ", 1) for line in item.splitlines()
                          if " " in line)
            if "worktree" in record:
                records.append(record)
        return records

    def worktree(self, origin):
        resource = origin["resources"].get("worktree")
        if not resource:
            return result("retained", "no owned worktree was registered")
        path = Path(resource["path"])
        repo = Path(resource["repo"])
        if path.is_symlink() or not path.is_absolute() or str(path.resolve()) != origin["directory"]:
            return result("retained", "worktree path does not match its origin")
        path = path.resolve()
        records = self._worktrees(repo)
        if not records or Path(records[0]["worktree"]).resolve() == path:
            return result("retained", "the primary checkout is not a reclaim target")
        record = next((row for row in records if Path(row["worktree"]).resolve() == path), None)
        branch = resource.get("branch")
        if record is None:
            if path.exists():
                return result("retained", "path is not a registered worktree")
            branch_exists = branch and not self._git(repo, "show-ref", "--verify", "--quiet",
                                                     f"refs/heads/{branch}").returncode
            return result("partial" if branch_exists else "reclaimed",
                          "worktree already absent; no unverified branch deletion")
        if record:
            if branch and record.get("branch") != f"refs/heads/{branch}":
                return result("retained", "worktree branch identity differs")
            status = self._git(path, "status", "--porcelain", "--untracked-files=all")
            if status.returncode or status.stdout:
                return result("retained", "dirty or unreadable worktree; branch and files preserved")
            removed = self._git(repo, "worktree", "remove", "--", str(path))
            if removed.returncode:
                return result("retained", "git worktree remove did not confirm removal")
        if path.exists() or any(Path(row["worktree"]).resolve() == path for row in self._worktrees(repo)):
            return result("retained", "worktree removal not confirmed")

        # Never force-delete a branch; only a registered, explicitly merged branch.
        target = resource.get("merged_into")
        if branch and target:
            if self._git(repo, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}").returncode:
                return result("reclaimed", "worktree removed; branch already absent")
            if target.startswith("-") or self._git(repo, "merge-base", "--is-ancestor",
                                                    f"refs/heads/{branch}", target).returncode:
                return result("partial", "worktree removed; branch kept (merge not confirmed)")
            if self._git(repo, "branch", "-d", "--", branch).returncode:
                return result("partial", "worktree removed; branch retained by git")
            if not self._git(repo, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}").returncode:
                return result("partial", "worktree removed; branch removal unconfirmed")
        elif branch:
            return result("partial", "worktree removed; branch kept (no merge target registered)")
        return result("reclaimed", "owned clean worktree removed")

    def host(self, origin):
        resources, run_id = origin["resources"], origin["id"]
        # Native archive confirms the managed process tree. Any separately registered
        # local child must also be absent; never kill a process by stale PID.
        for pid in resources.get("child_pids", []):
            if not isinstance(pid, int) or pid <= 0 or Path(f"/proc/{pid}").exists():
                return result("retained", "registered child process has not been confirmed stopped")

        temporary = resources.get("temporary_dir")
        path = None
        if temporary:
            path = Path(temporary)
            if (not self.temporary_root or path.is_symlink()
                    or path.resolve() != self.temporary_root / run_id):
                return result("retained", "temporary directory is outside the registered run root")
            if path.exists() and (path / "cocodb_run").read_text().strip() != run_id:
                return result("retained", "temporary directory has no matching ownership marker")

        if resources.get("docker"):
            # Never prune, delete volumes/images, or inspect unrelated containers.
            args = ["docker", "ps", "-aq", "--no-trunc", "--filter", f"label=cocodb_run={run_id}"]
            listing = self.command(args)
            if listing.returncode:
                return result("retained", "cannot read run-labelled containers")
            ids = listing.stdout.split()
            for ident in ids:
                readback = self.command(["docker", "inspect", "--format",
                                         '{{ index .Config.Labels "cocodb_run" }}', ident])
                if readback.returncode or readback.stdout.strip() != run_id:
                    return result("retained", "container ownership is not confirmed")
            if ids and self.command(["docker", "rm", "-f", *ids]).returncode:
                return result("retained", "container cleanup not confirmed")
            readback = self.command(args)
            if readback.returncode or readback.stdout.strip():
                return result("retained", "run-labelled containers remain")
        if path and path.exists():
            shutil.rmtree(path)
            if path.exists():
                return result("retained", "temporary directory remains")
        return result("reclaimed", "registered run resources absent; persistent baseline untouched")
