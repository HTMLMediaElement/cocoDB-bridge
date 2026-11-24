"""Build a fail-closed, per-session bubblewrap invocation.

This is a guard against accidental writes by processes that stay in the
namespace. It is not a security boundary against the same host UID.
"""

from contextlib import closing
import glob
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time


ROLES = frozenset({"owner", "agy_owner", "codex_worker", "dsh_worker", "sa_native"})
OWNER_ROLES = frozenset({"owner", "agy_owner"})
REAL_HOME_ROLES = frozenset({"agy_owner", "owner", "codex_worker", "dsh_worker"})
DEFAULT_PATH = "/usr/local/bin:/usr/bin:/bin"
OWNER_WRITABLE_PATHS_ENV = "COCODB_OWNER_WRITABLE_PATHS"
DEFAULT_PASS_ENV = frozenset({"USER", "LANG", "TERM", "ANTHROPIC_API_KEY",
                              "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "OPENAI_API_KEY",
                              "OPENAI_ORG_ID", "OPENAI_PROJECT_ID"})
WORKER_ROLES = frozenset({"codex_worker", "dsh_worker"})
WORKER_PASS_ENV = frozenset({"COCODB_WORKER_CREDENTIAL", "COCODB_WORKER_OPERATION_ID",
                             "COCODB_WORKER_TASK_REF", "HAPI_SESSION_ID",
                             "COCODB_OWNER_BROKER_SOCKET", "COCODB_BRIDGE_DAEMON_MODE"})
BLOCKED_ENV_PREFIXES = ("CLAUDE_HOST_TOOLS", "CLAUDE_HOST_RUN")
BLOCKED_ENV_NAMES = frozenset({"SSH_AUTH_SOCK", "DBUS_SESSION_BUS_ADDRESS",
                               "XDG_RUNTIME_DIR", "DOCKER_HOST", "CONTAINER_HOST"})


class SandboxError(ValueError):
    """The requested session cannot be launched with the configured boundary."""


def _worker_config(config_path):
    try:
        config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise SandboxError("sandbox configuration unavailable or invalid") from exc
    if not isinstance(config, dict):
        raise SandboxError("sandbox configuration must be an object")
    return config


def _worker_session_id(environ, ppid_cmdline=None):
    session = environ.get("HAPI_SESSION_ID")
    if session:
        return session
    if ppid_cmdline is None:
        try:
            ppid_cmdline = Path(f"/proc/{os.getppid()}/cmdline").read_bytes()
        except OSError:
            return None
    parts = (ppid_cmdline.split(b"\0") if isinstance(ppid_cmdline, bytes)
             else ppid_cmdline)
    args = [part.decode("utf-8", errors="replace") if isinstance(part, bytes) else part
            for part in parts]
    for index, arg in enumerate(args):
        if arg == "--hapi-session-id" and index + 1 < len(args):
            return args[index + 1] or None
        if arg.startswith("--hapi-session-id="):
            return arg.partition("=")[2] or None
    return None


def inside_worktree_roots(config_path, cwd):
    if not config_path:
        return False
    config = _worker_config(config_path)
    worktree = Path(cwd).resolve()
    return any(worktree == root or root in worktree.parents
               for root in _paths(config, "allowed_worktree_roots"))


def _worker_runner_socket(environ):
    runner_socket = environ.get("COCODB_RUNNER_BROKER_SOCKET")
    if not runner_socket and (environ.get("COCODB_BRIDGE_DAEMON_MODE") == "1" or
                              environ.get("COCODB_OWNER_BROKER_SOCKET")):
        raise SandboxError("COCODB_RUNNER_BROKER_SOCKET required in daemon mode")
    return runner_socket


def managed_worker_session(config_path, cwd, *, environ=None, ppid_cmdline=None):
    """Identify a managed HAPI worker without changing the journal."""
    env = os.environ if environ is None else environ
    runner_socket = _worker_runner_socket(env)
    if not config_path:
        return False
    config = _worker_config(config_path)
    journal = env.get("COCODB_JOURNAL")
    if not runner_socket and (not journal or not Path(journal).exists()):
        return False
    session_id = _worker_session_id(env, ppid_cmdline)
    roots = _paths(config, "allowed_worktree_roots")
    worktree = Path(cwd).resolve()
    inside = any(worktree == root or root in worktree.parents for root in roots)
    if runner_socket:
        from bridge import daemon_client
        try:
            return daemon_client.result(daemon_client.send(
                runner_socket, "wrapper.is_managed_worker",
                {"session_id": session_id, "cwd": str(worktree),
                 "allowed_worktree_roots": [str(root) for root in roots]}))["managed"]
        except daemon_client.DaemonUnavailableError as exc:
            if inside:
                raise SandboxError(daemon_client.UNAVAILABLE) from exc
            return False
        except (ValueError, KeyError, TypeError) as exc:
            raise SandboxError("worker daemon response invalid") from exc
    try:
        with closing(sqlite3.connect(f"file:{journal}?mode=ro", uri=True, timeout=5.0)) as conn:
            if session_id and (conn.execute(
                    "SELECT 1 FROM operations WHERE hapi_session_id=? AND work_item_id!='owner' LIMIT 1",
                    (session_id,)).fetchone() or conn.execute(
                    "SELECT 1 FROM bindings WHERE session_id=? AND work_item_id!='owner' "
                    "AND mode='managed' LIMIT 1", (session_id,)).fetchone()):
                return True
            return inside and conn.execute(
                "SELECT 1 FROM operations WHERE state='spawning' AND work_item_id!='owner' LIMIT 1"
            ).fetchone() is not None
    except sqlite3.Error as exc:
        if inside or session_id:
            raise SandboxError("worker journal unavailable or invalid") from exc
        return False


def claim_worker_environment(config_path, cwd):
    """Claim through the host-only runner before entering a managed worker sandbox."""
    from bridge import daemon_client, owner
    runner_socket = _worker_runner_socket(os.environ)
    if not runner_socket:
        if os.environ.get("COCODB_JOURNAL"):
            # Legacy non-daemon workers use journal-based gates, without daemon credentials.
            return
        raise SandboxError("managed worker credential required")
    session = _worker_session_id(os.environ)
    marker = owner._runner_marker(session) if session else None
    if not marker:
        raise SandboxError("hapi_runner_ancestry_missing")
    config = _worker_config(config_path)
    try:
        try:
            retry_ms = int(os.environ.get("COCODB_WORKER_CLAIM_RETRY_MS", "1500"))
        except ValueError as exc:
            raise SandboxError("COCODB_WORKER_CLAIM_RETRY_MS must be an integer") from exc
        if not 0 <= retry_ms <= 1500:
            raise SandboxError("COCODB_WORKER_CLAIM_RETRY_MS must be between 0 and 1500")
        params = {"hapi_session_id": session, "runner_marker": marker, "cwd": str(Path(cwd).resolve()),
                  "allowed_worktree_roots": [str(root) for root in _paths(config, "allowed_worktree_roots")]}
        deadline = time.monotonic() + retry_ms / 1000
        while True:
            claimed = daemon_client.result(daemon_client.send(runner_socket, "wrapper.claim_worker", params))
            if not isinstance(claimed, dict) or claimed.get("status") != "direct":
                break
            # /spawn can start this wrapper before dispatch persists hapi_session_id.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.025, remaining))
        if not isinstance(claimed, dict) or claimed.get("status") != "claimed":
            raise SandboxError("managed worker credential required")
        for key in ("credential", "operation_id", "task_ref", "work_item_id"):
            if not isinstance(claimed.get(key), str) or not claimed[key].strip():
                raise SandboxError(f"worker claim missing or invalid {key}")
        if type(claimed.get("owner_epoch")) is not int or claimed["owner_epoch"] < 0:
            raise SandboxError("worker claim missing or invalid owner_epoch")
    except (OSError, ValueError) as exc:
        raise SandboxError(str(exc)) from exc
    # Install after worker_argv validation and before os.execv starts the sandbox.
    os.environ.update(COCODB_WORKER_CREDENTIAL=claimed["credential"],
                      COCODB_WORKER_OPERATION_ID=claimed["operation_id"],
                      COCODB_WORKER_TASK_REF=claimed["task_ref"], HAPI_SESSION_ID=session,
                      COCODB_BRIDGE_DAEMON_MODE="1")
    os.environ.pop("COCODB_JOURNAL", None)


def worker_upstream(config_path, role, *, environ=None, which=shutil.which):
    """Resolve an unmanaged session's executable without altering its environment."""
    env = os.environ if environ is None else environ
    if role not in ("codex_worker", "dsh_worker"):
        raise SandboxError("unknown worker role")
    override = "COCODB_UPSTREAM_CODEX" if role == "codex_worker" else "COCODB_UPSTREAM_DSH"
    candidate = env.get(override)
    if not candidate and config_path:
        commands = _worker_config(config_path).get("worker_commands", {})
        if not isinstance(commands, dict):
            raise SandboxError("worker_commands must be a role map")
        candidate = commands.get(role)
    if not candidate:
        candidate = which("codex" if role == "codex_worker" else "dsh")
    if not candidate:
        raise SandboxError("worker command is required")
    upstream = _path(candidate, "worker command", directory=False)
    if upstream.name in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
        raise SandboxError("worker command points to a sandbox shim")
    if not os.access(upstream, os.X_OK):
        raise SandboxError("worker command is not executable")
    return str(upstream)


def _path(value, label, *, directory=None):
    if not isinstance(value, str) or not value.startswith("/"):
        raise SandboxError(f"{label} must be an absolute path")
    try:
        path = Path(value).resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise SandboxError(f"{label} does not exist") from exc
    if directory is True and not path.is_dir():
        raise SandboxError(f"{label} must be a directory")
    if directory is False and not path.is_file():
        raise SandboxError(f"{label} must be a file")
    return path


def _paths(config, name, *, allow_empty=False):
    values = config.get(name)
    if not isinstance(values, list) or (not values and not allow_empty):
        raise SandboxError(f"{name} must be a {'path' if allow_empty else 'nonempty path'} list")
    return [_path(value, name) for value in values]


def _writable_directory(value, label, forbidden):
    if not isinstance(value, str) or not value.startswith("/"):
        raise SandboxError(f"{label} must be an absolute path")
    path = Path(value).resolve(strict=False)
    if any(_overlap(path, item) for item in forbidden):
        raise SandboxError("writable path overlaps a protected or isolated path")
    path.mkdir(parents=True, exist_ok=True)
    return _path(value, label, directory=True)


def _overlap(a, b):
    return a == b or a in b.parents or b in a.parents


def _path_directory(value, label):
    if not isinstance(value, str) or not value.startswith("/") or os.pathsep in value:
        raise SandboxError(f"{label} must contain absolute directories without PATH separators")
    resolved = _path(value, label, directory=True)
    if os.pathsep in str(resolved):
        raise SandboxError(f"{label} contains a PATH separator in the resolved directory")
    return Path(os.path.abspath(value)), resolved


def _session_path(config, role, source_env, hidden, host_tools, writable, git_metadata):
    """Prepend trusted role directories without widening any writable mount."""
    roles = config.get("role_path_prepend", {})
    if not isinstance(roles, dict) or any(key not in ROLES or not isinstance(value, list)
                                          for key, value in roles.items()):
        raise SandboxError("role_path_prepend must be a role map of absolute path lists")
    role_paths = {key: [_path_directory(value, "role_path_prepend") for value in values]
                  for key, values in roles.items()}
    installed_bin = Path(__file__).resolve().parent.parent / "bin"
    bridge_bin = _path_directory(source_env.get("COCODB_BRIDGE_BIN",
                                                config.get("owner_bridge_bin", str(installed_bin))),
                                 "owner_bridge_bin")
    roots = config.get("allowed_worktree_roots", [])
    if not isinstance(roots, list) or any(not isinstance(root, str) or not root.startswith("/")
                                          for root in roots):
        raise SandboxError("allowed_worktree_roots must be an absolute path list")
    try:
        worktree_roots = [path for root in roots
                          for path in (Path(os.path.abspath(root)), Path(root).resolve(strict=False))]
    except (OSError, RuntimeError, ValueError) as exc:
        raise SandboxError("allowed_worktree_roots cannot be resolved") from exc
    forbidden = [*hidden, *host_tools, *writable, *git_metadata, *worktree_roots,
                 Path("/tmp"), Path("/var/tmp"), Path("/dev"), Path("/proc")]
    selected = role_paths.get(role, [])
    owner_bins = {installed_bin.resolve(), bridge_bin[1]}
    if role in OWNER_ROLES:
        selected = [bridge_bin, *selected]
    elif any(resolved in owner_bins for _, resolved in selected):
        raise SandboxError("Owner bridge bin is reserved for Owner roles")
    for raw, resolved in selected:
        if any(_overlap(path, item) for path in (raw, resolved) for item in forbidden):
            raise SandboxError("PATH prepend overlaps a writable, temporary or isolated path")

    prepend = list(dict.fromkeys(resolved for _, resolved in selected))
    owner_only = set()
    if role not in OWNER_ROLES:
        owner_only = owner_bins | {resolved for key in OWNER_ROLES
                                  for _, resolved in role_paths.get(key, [])}
        owner_only.difference_update(prepend)
    # A masked host tool may be a file rather than a dedicated directory. Do
    # not inherit its containing directory, but leave unrelated siblings alone.
    isolated = [*hidden, *host_tools]
    host_tool_parents = {path.parent for path in host_tools if not path.is_dir()}

    def base_entries(value):
        for entry in value.split(os.pathsep):
            if not entry.startswith("/"):
                continue
            try:
                raw = Path(os.path.abspath(entry))
                resolved = Path(entry).resolve(strict=False)
            except (OSError, RuntimeError, ValueError):
                continue
            if any(path in host_tool_parents or
                   any(path == item or item in path.parents for item in isolated)
                   for path in (raw, resolved)):
                continue
            if resolved not in owner_only and resolved not in prepend:
                yield entry

    base = list(base_entries(source_env.get("PATH") or DEFAULT_PATH))
    if not base and (role in OWNER_ROLES or not prepend):
        base = list(base_entries(DEFAULT_PATH))
    entries = [*map(str, prepend), *base]
    if not entries:
        raise SandboxError("PATH has no usable directories")
    # Preserve the inherited worker PATH ordering when no prepend is requested.
    return os.pathsep.join(dict.fromkeys(entries) if prepend else entries)


def _mount_mask(argv, path):
    if path.is_dir():
        argv.extend(("--tmpfs", str(path), "--remount-ro", str(path)))
    else:
        argv.extend(("--ro-bind", "/dev/null", str(path)))


def _home_mode(config, role):
    modes = config.get("home_mode", {})
    if not isinstance(modes, dict) or any(key not in ROLES or value not in ("real", "isolated")
                                          for key, value in modes.items()):
        raise SandboxError("home_mode must be a role map of real or isolated")
    return modes.get(role, "real" if role in REAL_HOME_ROLES else "isolated")


def _writable_paths(config, role, real_home, forbidden):
    roles = config.get("writable_paths", {})
    if not isinstance(roles, dict) or any(key not in ROLES or not isinstance(value, list)
                                           for key, value in roles.items()):
        raise SandboxError("writable_paths must be a role map of path lists")
    candidates = []
    for value in roles.get(role, []):
        if not isinstance(value, str) or not (value.startswith("/") or value.startswith("~/")):
            raise SandboxError("writable_paths must contain absolute or ~/ paths")
        expanded = str(real_home / value[2:]) if value.startswith("~/") else value
        matches = sorted(glob.glob(expanded)) if glob.has_magic(expanded) else [expanded]
        for match in matches:
            raw = Path(os.path.abspath(match))
            try:
                resolved = raw.resolve(strict=False)
            except (OSError, RuntimeError, ValueError) as exc:
                raise SandboxError("writable path cannot be resolved") from exc
            if any(_overlap(candidate, item) for candidate in (raw, resolved) for item in forbidden):
                raise SandboxError("writable path overlaps a protected or isolated path")
            if not raw.exists() and not raw.is_symlink():
                if real_home != resolved and real_home not in resolved.parents:
                    raise SandboxError("missing writable path must be under HOME")
            elif not (raw.is_file() or raw.is_dir()):
                raise SandboxError("writable path must be a file or directory")
            candidates.append(raw)
    # Validate the whole list before creating anything on the host.
    for raw in candidates:
        if not raw.exists():
            if raw.suffix or (role == "agy_owner" and raw.name == "installation_id"):
                raw.parent.mkdir(parents=True, exist_ok=True)
                raw.touch()
            else:
                raw.mkdir(parents=True, exist_ok=True)
    return [path.resolve(strict=True) for path in candidates]


def _git_metadata(worktree):
    """Find both a linked worktree's pointer and its shared Git database."""
    for root in (worktree, *worktree.parents):
        pointer = root / ".git"
        if pointer.is_symlink():
            raise SandboxError("symlink Git metadata is not supported")
        if not pointer.exists():
            continue
        if pointer.is_dir():
            gitdir = pointer.resolve(strict=True)
        else:
            text = pointer.read_text(encoding="utf-8").strip()
            if not text.startswith("gitdir: ") or "\n" in text:
                raise SandboxError("invalid worktree gitdir")
            gitdir = _path(str(root / text[8:]), "gitdir", directory=True)
        paths = {pointer, gitdir}
        common = gitdir / "commondir"
        if common.exists():
            target = common.read_text(encoding="utf-8").strip()
            paths.add(_path(str(gitdir / target), "common gitdir", directory=True))
        return sorted(paths, key=lambda path: (len(path.parts), str(path)))
    return []


def build_argv(config_path, role, worktree, home, tmp, command, *, environ=None,
               which=shutil.which):
    """Return bwrap argv; validate all host paths before starting a process."""
    if role not in ROLES:
        raise SandboxError("unknown session role")
    if not command:
        raise SandboxError("command is required")
    bwrap = which("bwrap")
    if not bwrap:
        raise SandboxError("bwrap is required")
    bwrap = str(_path(bwrap, "bwrap", directory=False))
    try:
        config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise SandboxError("sandbox configuration unavailable or invalid") from exc
    if not isinstance(config, dict):
        raise SandboxError("sandbox configuration must be an object")
    protected = _paths(config, "protected_ro")
    hidden = _paths(config, "hidden")
    source_env = os.environ if environ is None else environ
    runner_sock = source_env.get("COCODB_RUNNER_BROKER_SOCKET")
    if runner_sock:
        runner_dir = Path(os.path.abspath(runner_sock)).parent.resolve(strict=False)
        if runner_dir.exists() and runner_dir not in hidden:
            hidden.append(runner_dir)
    host_tools = _paths(config, "host_tools", allow_empty=True)
    exceptions = config.get("writable_exceptions", {})
    if not isinstance(exceptions, dict) or any(key not in ROLES for key in exceptions):
        raise SandboxError("writable_exceptions must be a role map")
    for key, values in exceptions.items():
        if not isinstance(values, list):
            raise SandboxError(f"writable_exceptions.{key} must be a path list")
    writable_exceptions = [_path(value, "writable_exceptions", directory=True)
                           for value in exceptions.get(role, [])]
    if role == "agy_owner" and writable_exceptions:
        raise SandboxError("agy_owner writable_exceptions must be empty")
    host_run = which("claude-host-run")
    if host_run:
        host_tools.append(_path(host_run, "claude-host-run", directory=False))
    elif not any(Path(value).name == "claude-host-run" for value in config["host_tools"]):
        if role != "agy_owner" and config.get("allow_missing_host_run") is not True:
            raise SandboxError("claude-host-run must be configured or discoverable")
    if type(config.get("allow_missing_host_run", False)) is not bool:
        raise SandboxError("allow_missing_host_run must be boolean")
    worktree_path = _path(str(worktree), "worktree", directory=True)
    git_metadata = _git_metadata(worktree_path) if role in REAL_HOME_ROLES else []
    if any(_overlap(path, item) for path in git_metadata for item in hidden + host_tools):
        raise SandboxError("Git metadata overlaps an isolated path")
    if any(_overlap(worktree_path, item) for item in protected + hidden + host_tools):
        raise SandboxError("writable path overlaps a protected or isolated path")
    for path in writable_exceptions:
        if any(path == item or path in item.parents for item in protected + host_tools):
            raise SandboxError("writable path overlaps a protected or isolated path")
        if _overlap(path, worktree_path):
            raise SandboxError("writable exception overlaps a session writable path")
        if any(_overlap(path, item) and path != item for item in hidden):
            raise SandboxError("writable exception must match an isolated path exactly")
    real_home = _path(source_env.get("HOME", os.environ.get("HOME", "")), "HOME", directory=True)
    if role == "agy_owner":
        for path in (real_home / ".config/cocodb-bridge", real_home / ".config/gh", real_home / ".ssh",
                     real_home / ".netrc", Path("/run/docker.sock"), Path("/var/run/docker.sock")):
            if path.exists() or path.is_socket():
                resolved = path.resolve()
                if resolved not in hidden:
                    hidden.append(resolved)
    mode = _home_mode(config, role)
    for value in (home, tmp):
        candidate = Path(str(value))
        if candidate.is_relative_to(Path(str(worktree))):
            resolved = candidate.resolve(strict=False)
            if resolved != worktree_path and worktree_path not in resolved.parents:
                raise SandboxError("session directory escapes worktree")
    if mode == "isolated":
        home_path = _writable_directory(str(home), "home", protected + hidden + host_tools + writable_exceptions)
    else:
        home_path = real_home
    tmp_path = _writable_directory(str(tmp), "tmp", protected + hidden + host_tools + writable_exceptions +
                                   ([home_path] if mode == "isolated" else []))
    writable = (worktree_path, tmp_path) if mode == "real" else (worktree_path, home_path, tmp_path)
    for i, path in enumerate(writable):
        for other in (*protected, *hidden, *host_tools, *writable[i + 1:]):
            if path == worktree_path and other in (home_path, tmp_path) and path in other.parents:
                continue
            if _overlap(path, other):
                raise SandboxError("writable path overlaps a protected or isolated path")
    extra_writable = _writable_paths(config, role, real_home, protected + hidden + host_tools)
    session_path = _session_path(config, role, source_env, hidden, host_tools,
                                 [*writable, *writable_exceptions, *extra_writable], git_metadata)
    pass_env = config.get("pass_env", [])
    if not isinstance(pass_env, list) or any(not isinstance(key, str) for key in pass_env):
        raise SandboxError("pass_env must be a list of names")
    role_env = config.get("role_pass_env", {})
    if not isinstance(role_env, dict) or any(
            key not in ROLES or not isinstance(names, list) or any(not isinstance(name, str) for name in names)
            for key, names in role_env.items()):
        raise SandboxError("role_pass_env must be a role map of name lists")
    pass_env = pass_env + role_env.get(role, [])
    for key in pass_env:
        upper = key.upper()
        if (key.startswith(BLOCKED_ENV_PREFIXES) or "HOST_TOOLS" in upper or
                "HOST_RUN" in upper or key in BLOCKED_ENV_NAMES or key == "TMPDIR"):
            raise SandboxError("pass_env includes a reserved name")
    argv = [bwrap, "--die-with-parent", "--new-session", "--unshare-user",
            "--uid", str(os.getuid()), "--gid", str(os.getgid()),
            "--unshare-pid", "--unshare-ipc", "--unshare-uts",
            "--ro-bind", "/", "/", "--dev", "/dev", "--proc", "/proc",
            "--clearenv"]
    for path in sorted(set(protected), key=str):
        argv.extend(("--ro-bind", str(path), str(path)))
    for path in sorted(set(hidden + host_tools), key=lambda p: (len(p.parts), str(p))):
        _mount_mask(argv, path)
    for path in (*writable, *writable_exceptions, *extra_writable):
        argv.extend(("--bind", str(path), str(path)))
    # Apply last, including after legacy writable_paths. Never allow a nested
    # writable mount to reopen an index, objects directory, or gitfile pointer.
    for path in git_metadata:
        for writable_path in (*writable, *writable_exceptions, *extra_writable):
            if path == writable_path or path in writable_path.parents:
                if writable_path != path:
                    argv.extend(("--ro-bind", str(writable_path), str(writable_path)))
        argv.extend(("--ro-bind", str(path), str(path)))
    if git_metadata:
        argv.extend(("--setenv", "GIT_OPTIONAL_LOCKS", "0"))
    argv.extend(("--setenv", "HOME", str(home_path), "--setenv", "TMPDIR", str(tmp_path),
                 "--setenv", "PATH", session_path))
    passed = DEFAULT_PASS_ENV | set(pass_env)
    if role in WORKER_ROLES:
        passed |= WORKER_PASS_ENV
    for key in sorted(passed - {"HOME", "PATH", "GIT_OPTIONAL_LOCKS", OWNER_WRITABLE_PATHS_ENV,
                                "COCODB_BRIDGE_BIN"}):
        # Enforce role isolation even with legacy global pass_env configurations.
        if role not in ("owner", "agy_owner") and key.startswith("COCODB_OWNER_") and not (
                role in WORKER_ROLES and key == "COCODB_OWNER_BROKER_SOCKET"):
            continue
        if role not in WORKER_ROLES and key.startswith("COCODB_WORKER_"):
            continue
        if role in ("owner", "agy_owner") and key == "COCODB_JOURNAL" and source_env.get("COCODB_BRIDGE_DAEMON_MODE") == "1":
            continue
        if role == "agy_owner" and (key.startswith(("ANTHROPIC_", "CLAUDE_", "OPENAI_", "HAPI_", "COCODB_RUNNER_")) or key in ("GH_TOKEN", "GITHUB_TOKEN", "COCODB_OWNER_CREDENTIAL")):
            continue
        if key in source_env and key not in ("HOME", "PATH"):
            argv.extend(("--setenv", key, source_env[key]))
    if role in ("owner", "agy_owner"):
        for key in ("COCODB_JOURNAL", "COCODB_OWNER_CREDENTIAL", "COCODB_OWNER_TASK_REF",
                    "COCODB_OWNER_EPOCH", "COCODB_OWNER_SLOT_ROLE", "HAPI_SESSION_ID", "COCODB_JOURNAL_REGISTRY",
                    "COCODB_OWNER_PROBE_COMMAND", "COCODB_OWNER_GUARD_RUNTIME", "COCODB_OWNER_BROKER_SOCKET",
                    "CLAUDE_BACKEND", "CLAUDE_GUARD_RUNTIME", "COCODB_BRIDGE_DAEMON_MODE"):
            if role == "agy_owner" and key.startswith("CLAUDE_"):
                continue
            if key == "COCODB_JOURNAL" and source_env.get("COCODB_BRIDGE_DAEMON_MODE") == "1":
                continue
            if key in source_env:
                argv.extend(("--setenv", key, source_env[key]))
    probe_readonly = list(git_metadata)
    if role == "agy_owner":
        if "GEMINI_FORCE_FILE_STORAGE" in source_env:
            argv.extend(("--setenv", "GEMINI_FORCE_FILE_STORAGE", source_env["GEMINI_FORCE_FILE_STORAGE"]))
        git_path = worktree_path / ".git"
        if git_path.exists():
            argv.extend(("--ro-bind", str(git_path), str(git_path)))
        agents_dir = worktree_path / ".agents"
        if (agents_dir / "hooks.json").exists() and not agents_dir.is_symlink():
            argv.extend(("--ro-bind", str(agents_dir), str(agents_dir)))
            probe_readonly.append(agents_dir)
    if role in OWNER_ROLES:
        # Probe only the paths that are expected to stay writable after the
        # final Git and hook read-only mounts. This is diagnostic data, not a
        # source of mount permissions or caller-provided environment values.
        paths = list(dict.fromkeys(str(path) for path in (*writable, *extra_writable)
                                   if not any(path == item or item in path.parents
                                              for item in probe_readonly)))
        argv.extend(("--setenv", OWNER_WRITABLE_PATHS_ENV, json.dumps(paths)))
    argv.extend(("--chdir", str(worktree_path), "--", *command))
    return argv


def worker_argv(config_path, role, cwd, command):
    """Validate a runner worktree and return launcher arguments for one worker."""
    if role not in ("codex_worker", "dsh_worker"):
        raise SandboxError("unknown worker role")
    config = _worker_config(config_path)
    roots = _paths(config, "allowed_worktree_roots")
    worktree = _path(str(cwd), "worktree", directory=True)
    if not any(worktree == root or root in worktree.parents for root in roots):
        raise SandboxError("worktree is outside allowed roots")
    commands = config.get("worker_commands", {})
    if not isinstance(commands, dict) or role not in commands:
        raise SandboxError("worker command is required")
    executable = _path(commands[role], "worker command", directory=False)
    if executable.name in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
        raise SandboxError("worker command points to a sandbox shim")
    if not os.access(executable, os.X_OK):
        raise SandboxError("worker command is not executable")
    session_key = os.environ.get("HAPI_SESSION_ID") or str(os.getpid())
    token = hashlib.sha256((role + "\0" + session_key).encode()).hexdigest()[:24]
    session_root = worktree / ".cocodb-session" / token
    home = os.environ.get("HOME", "") if _home_mode(config, role) == "real" else str(session_root / "home")
    return ["--config", str(config_path), "--role", role, "--worktree", str(worktree),
            "--home", home, "--tmp", str(session_root / "tmp"),
            "--", str(executable), *command]
