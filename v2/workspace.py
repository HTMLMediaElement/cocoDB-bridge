"""Registered AGENTSDB workspaces and the directories each kind may use.

The database and optional root allowlist are injected. Discovery and validation
use the same on-disk registration contract, so an allowlist cannot bypass it.
"""
from collections.abc import Mapping
import json
import os
from pathlib import Path, PurePosixPath
import re

from .labels import check, comparable

DEFAULT_AGENTS_DB = "/home/cclt/ObsNotes/cc_notes/AGENTS"


class ProjectDirectoryError(ValueError):
    pass


def _absolute(value):
    if not isinstance(value, str) or not value or "\0" in value:
        return False
    path = PurePosixPath(value)
    return path.is_absolute() and ".." not in path.parts and str(path) == value


def parse_project_roots(value=None):
    """Parse the existing JSON or comma/newline ``project=/absolute/root`` form."""
    if value is None or value == "":
        return {}
    if isinstance(value, str):
        if value.lstrip().startswith("{"):
            value = json.loads(value)
        else:
            pairs = []
            for item in re.split(r"[,\n]", value):
                name, separator, path = item.strip().partition("=")
                if not separator:
                    raise ValueError("COCODB_PROJECT_ROOTS requires project=/absolute/root entries")
                pairs.append((name.strip(), path.strip()))
            value = pairs
    elif not isinstance(value, Mapping):
        raise ValueError("COCODB_PROJECT_ROOTS must be a mapping, JSON object or project=path list")
    result = {}
    for name, path in value.items() if isinstance(value, Mapping) else value:
        if not isinstance(name, str):
            raise ValueError("COCODB_PROJECT_ROOTS project names must be strings")
        label = check(name if name.startswith("proj:") else "proj:" + name)
        key = comparable(label)
        if not _absolute(path) or path == "/":
            raise ValueError(f"COCODB_PROJECT_ROOTS {name}: requires a canonical absolute project root")
        if key in result and result[key] != path:
            raise ValueError(f"COCODB_PROJECT_ROOTS has conflicting roots for {name}")
        result[key] = path
    return result


def _registration_fields(path):
    """Read only the three scalar frontmatter fields in the registration contract."""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError):
        return {}
    if not lines or lines[0] != "---":
        return {}
    result, section = {}, ""
    for line in lines[1:]:
        if line == "---":
            break
        match = re.fullmatch(r"( *)([a-z_]+):\s*(.*?)\s*", line)
        if not match:
            continue
        indent, key, value = match.groups()
        if not indent:
            section = key if not value else ""
        name = f"{section}.{key}" if indent else key
        if name not in ("project", "paths.workspace", "status.agents_db_mounted"):
            continue
        if value.startswith('"'):
            try:
                value, _ = json.JSONDecoder().raw_decode(value)
            except ValueError:
                continue
        elif value.startswith("'"):
            end = value.rfind("'")
            if end <= 0:
                continue
            value = value[1:end].replace("''", "'")
        else:
            value = value.split(" #", 1)[0].strip()
        result[name] = value
    return result


def _same_path(actual, expected):
    try:
        return actual.resolve(strict=True) == expected.resolve(strict=True)
    except (OSError, RuntimeError):
        return False


def validate_workspace(directory, *, agents_db=DEFAULT_AGENTS_DB, project=None):
    """Return the canonical project name and all missing registration/migration invariants."""
    directory, agents_db = Path(directory).resolve(), Path(agents_db).resolve()
    env_path = directory / ".cursor/agents-env.md"
    fields = _registration_fields(env_path)
    actual_project = fields.get("project")
    failures = []
    if (not isinstance(actual_project, str) or not actual_project
            or "/" in actual_project or actual_project in (".", "..")):
        failures.append(f"{env_path}: missing valid project")
        actual_project = None
    elif project and comparable("proj:" + actual_project) != comparable(
            project if project.startswith("proj:") else "proj:" + project):
        failures.append(f"{env_path}: project {actual_project} does not match {project}")
    if fields.get("status.agents_db_mounted") != "true":
        failures.append(f"{env_path}: status.agents_db_mounted must be true")
    workspace = fields.get("paths.workspace")
    if (not isinstance(workspace, str) or not Path(workspace).is_absolute()
            or Path(workspace).resolve() != directory):
        failures.append(f"{env_path}: paths.workspace must normalize to {directory}")
    # An explicit project still gives a useful expected target when its manifest
    # is missing; discovery always supplies the canonical directory name.
    name = actual_project or (str(project).removeprefix("proj:") if project else "<project>")
    project_root = agents_db / "projects" / name
    for filename in ("PROJECT.md", "AGENTS.md"):
        if not (project_root / filename).is_file():
            failures.append(f"missing {project_root / filename}")
    checks = ((".cursor/agents-env.md", project_root / "state/cursor/agents-env.md"),
              ("AGENTS.md", project_root / "AGENTS.md"),
              (".cursor/project", project_root), ("tasks", project_root / "tasks"))
    for filename, expected in checks:
        if not _same_path(directory / filename, expected):
            failures.append(f"{directory / filename} must resolve to {expected}")
    for alias in (".codex", ".claude"):
        path = directory / alias
        if not path.is_symlink() or os.readlink(path) != ".cursor":
            failures.append(f"{path} must be a relative symlink to .cursor")
    claude = directory / "CLAUDE.md"
    try:
        text = claude.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        text = ""
    if f"@{project_root / 'AGENTS.md'}" not in text:
        failures.append(f"{claude} must reference @{project_root / 'AGENTS.md'}")
    return actual_project, failures


def workspace_registry(project_roots=None, *, agents_db=DEFAULT_AGENTS_DB):
    """Return valid roots and diagnostics for invalid candidates, without host caches."""
    agents_db = Path(agents_db).resolve()
    if project_roots is None or project_roots == "":
        candidates = {}
        for manifest in sorted((agents_db / "projects").glob("*/state/cursor/agents-env.md")):
            workspace = _registration_fields(manifest).get("paths.workspace")
            if isinstance(workspace, str) and Path(workspace).is_absolute():
                candidates["proj:" + manifest.parents[2].name] = workspace
    else:
        candidates = parse_project_roots(project_roots)
    roots, invalid = {}, {}
    for project, directory in candidates.items():
        name, failures = validate_workspace(directory, agents_db=agents_db, project=project)
        if failures:
            invalid[directory] = failures
        else:
            roots[comparable("proj:" + name)] = str(Path(directory).resolve())
    return roots, invalid


def _git_common(directory):
    """Read Git's worktree pointer; no subprocess or repository mutation is needed."""
    dotgit = directory / ".git"
    try:
        if dotgit.is_file():
            line = dotgit.read_text(encoding="utf-8").strip()
            if not line.startswith("gitdir: "):
                return None
            gitdir = (directory / line[8:]).resolve()
        elif dotgit.is_dir():
            gitdir = dotgit.resolve()
        else:
            return None
        common = gitdir / "commondir"
        return (gitdir / common.read_text(encoding="utf-8").strip()).resolve() if common.is_file() else gitdir
    except (OSError, UnicodeError, RuntimeError):
        return None


def _matching_root(directory, roots, *, worktrees=True):
    path = Path(directory).resolve()
    descendants = [root for root in roots.values() if path.is_relative_to(root)]
    if descendants:
        return max(descendants, key=lambda root: len(Path(root).parts))
    if not worktrees:
        return None
    for project, root in roots.items():
        root_path = Path(root)
        for name in (project.removeprefix("proj:"), root_path.name):
            container = root_path.parent / (name + "-worktrees")
            if path != container and path.is_relative_to(container):
                return root
        common = _git_common(root_path)
        if common is not None:
            for ancestor in (path, *path.parents):
                if (ancestor / ".git").exists() and _git_common(ancestor) == common:
                    return root
    return None


def resolve_project_root(workspace=None, *, project=None, issue_labels=(), metadata=None,
                         project_roots=None, agents_db=DEFAULT_AGENTS_DB):
    roots, _ = workspace_registry(project_roots, agents_db=agents_db)
    if _absolute(workspace):
        if root := _matching_root(workspace, roots):
            return root
    elif isinstance(workspace, str) and workspace.startswith("proj:"):
        project = project or workspace
    if project:
        return roots.get(comparable(project if project.startswith("proj:") else "proj:" + project))
    names = [name for item in issue_labels or ()
             if (name := item.get("name", "") if isinstance(item, dict) else str(item)).startswith("proj:")]
    if names:
        candidates = {roots.get(comparable(name)) for name in names}
        return candidates.pop() if len(candidates) == 1 and None not in candidates else None
    if metadata:
        return resolve_project_root(metadata.get("workspace"), project=metadata.get("project"),
                                    issue_labels=metadata.get("labels", ()), project_roots=project_roots,
                                    agents_db=agents_db)
    return None


def directory_error(kind, directory, reasons, *, project_roots=None, agents_db=DEFAULT_AGENTS_DB):
    roots, invalid = workspace_registry(project_roots, agents_db=agents_db)
    requested = Path(directory).resolve()
    relevant = {candidate: failures for candidate, failures in invalid.items()
                if requested.is_relative_to(Path(candidate).resolve())}
    if not relevant and not _matching_root(directory, roots):
        _, failures = validate_workspace(directory, agents_db=agents_db)
        relevant[directory] = failures
    for candidate, failures in relevant.items():
        reasons.append(f"invalid registration {candidate}: " + "; ".join(failures))
    legal = ", ".join(sorted(set(roots.values()))) or "(none)"
    return ProjectDirectoryError(
        f"{kind or 'Owner'} directory {directory} rejected: {'; '.join(reasons)}. "
        f"Current legal project roots: {legal}. Fix the listed registration/migration invariants "
        f"with init-workspace/migrate-workspace against {Path(agents_db).resolve()}, "
        "choose the legal directory in --spawn-json, then retry the same --op (or --run-id).")


def validate_directory(kind, spawn, *, project_roots=None, agents_db=DEFAULT_AGENTS_DB):
    directory = spawn["directory"]
    roots, _ = workspace_registry(project_roots, agents_db=agents_db)
    runtime = any(part in ("run", "runs", "runtime") for part in Path(directory).parts)
    exemption = (spawn.get("runtime_only") is True and all(
        isinstance(spawn.get(field), str) and spawn[field].strip()
        for field in ("runtime_only_actor", "runtime_only_source")))
    root = _matching_root(directory, roots)
    malformed = "runtime_only" in spawn and not isinstance(spawn["runtime_only"], bool)
    if not malformed and kind is None:
        if directory in roots.values() and not runtime:
            return
    elif not malformed and kind == "worktree_coder":
        if root and not runtime and not spawn.get("runtime_only"):
            return
    elif not malformed and ((runtime and exemption) or (root and not runtime and not spawn.get("runtime_only"))):
        return
    reasons = []
    if malformed:
        reasons.append("runtime_only must be a boolean")
    if kind is None and root:
        reasons.append(f"Owner requires the exact registered project root; corresponding root: {root}")
    if runtime or spawn.get("runtime_only"):
        reasons.append("runtime directories require runtime_only:true, runtime_only_actor and runtime_only_source; "
                       "Owner and worktree_coder cannot use this exemption")
    if not reasons:
        reasons.append("directory is not a registered and migrated project root, descendant or managed worktree")
    raise directory_error(kind, directory, reasons, project_roots=project_roots, agents_db=agents_db)
