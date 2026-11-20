"""Build a fail-closed, per-session bubblewrap invocation.

This is a guard against accidental writes by processes that stay in the
namespace. It is not a security boundary against the same host UID.
"""

import json
import hashlib
import os
from pathlib import Path
import shutil


ROLES = frozenset({"owner", "codex_worker", "dsh_worker", "sa_native"})
BLOCKED_ENV_PREFIXES = ("CLAUDE_HOST_TOOLS", "CLAUDE_HOST_RUN")
BLOCKED_ENV_NAMES = frozenset({"SSH_AUTH_SOCK", "DBUS_SESSION_BUS_ADDRESS",
                               "XDG_RUNTIME_DIR", "DOCKER_HOST", "CONTAINER_HOST"})


class SandboxError(ValueError):
    """The requested session cannot be launched with the configured boundary."""


def _path(value, label, *, directory=None):
    if not isinstance(value, str) or not value.startswith("/"):
        raise SandboxError(f"{label} must be an absolute path")
    path = Path(value).resolve(strict=True)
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


def _mount_mask(argv, path):
    if path.is_dir():
        argv.extend(("--tmpfs", str(path), "--remount-ro", str(path)))
    else:
        argv.extend(("--ro-bind", "/dev/null", str(path)))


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
    host_tools = _paths(config, "host_tools", allow_empty=True)
    exceptions = config.get("writable_exceptions", {})
    if not isinstance(exceptions, dict) or any(key not in ROLES for key in exceptions):
        raise SandboxError("writable_exceptions must be a role map")
    for key, values in exceptions.items():
        if not isinstance(values, list):
            raise SandboxError(f"writable_exceptions.{key} must be a path list")
    writable_exceptions = [_path(value, "writable_exceptions", directory=True)
                           for value in exceptions.get(role, [])]
    # Host forwarding can also be reachable through the ambient PATH. Mask its
    # resolved executable even when the config lists only the stable wrapper.
    host_run = which("claude-host-run")
    if host_run:
        host_tools.append(_path(host_run, "claude-host-run", directory=False))
    elif not any(Path(value).name == "claude-host-run" for value in config["host_tools"]):
        if config.get("allow_missing_host_run") is not True:
            raise SandboxError("claude-host-run must be configured or discoverable")
    if type(config.get("allow_missing_host_run", False)) is not bool:
        raise SandboxError("allow_missing_host_run must be boolean")
    worktree_path = _path(str(worktree), "worktree", directory=True)
    if any(_overlap(worktree_path, item) for item in protected + hidden + host_tools):
        raise SandboxError("writable path overlaps a protected or isolated path")
    for path in writable_exceptions:
        if any(path == item or path in item.parents for item in protected + host_tools):
            raise SandboxError("writable path overlaps a protected or isolated path")
        if _overlap(path, worktree_path):
            raise SandboxError("writable exception overlaps a session writable path")
        if any(_overlap(path, item) and path != item for item in hidden):
            raise SandboxError("writable exception must match an isolated path exactly")
    for value in (home, tmp):
        candidate = Path(str(value))
        if candidate.is_relative_to(Path(str(worktree))):
            resolved = candidate.resolve(strict=False)
            if resolved != worktree_path and worktree_path not in resolved.parents:
                raise SandboxError("session directory escapes worktree")
    home_path = _writable_directory(str(home), "home", protected + hidden + host_tools + writable_exceptions)
    tmp_path = _writable_directory(str(tmp), "tmp", protected + hidden + host_tools + writable_exceptions + [home_path])
    writable = (worktree_path, home_path, tmp_path)
    for i, path in enumerate(writable):
        for other in (*protected, *hidden, *host_tools, *writable[i + 1:]):
            if path == worktree_path and other in (home_path, tmp_path) and path in other.parents:
                continue
            if _overlap(path, other):
                raise SandboxError("writable path overlaps a protected or isolated path")
    source_env = os.environ if environ is None else environ
    pass_env = config.get("pass_env", [])
    if not isinstance(pass_env, list) or any(not isinstance(key, str) for key in pass_env):
        raise SandboxError("pass_env must be a list of names")
    for key in pass_env:
        upper = key.upper()
        if (key.startswith(BLOCKED_ENV_PREFIXES) or "HOST_TOOLS" in upper or
                "HOST_RUN" in upper or key in BLOCKED_ENV_NAMES or
                key in ("HOME", "TMPDIR", "PATH")):
            raise SandboxError("pass_env includes a reserved name")
    argv = [bwrap, "--die-with-parent", "--new-session", "--unshare-user",
            "--unshare-pid", "--unshare-ipc", "--unshare-uts",
            "--ro-bind", "/", "/", "--dev", "/dev", "--proc", "/proc",
            "--clearenv"]
    for path in sorted(set(protected), key=str):
        argv.extend(("--ro-bind", str(path), str(path)))
    for path in sorted(set(hidden + host_tools), key=lambda p: (len(p.parts), str(p))):
        _mount_mask(argv, path)
    worktree_path, home_path, tmp_path = writable
    for path in writable:
        argv.extend(("--bind", str(path), str(path)))
    for path in writable_exceptions:
        argv.extend(("--bind", str(path), str(path)))
    argv.extend(("--setenv", "HOME", str(home_path), "--setenv", "TMPDIR", str(tmp_path),
                 "--setenv", "PATH", "/usr/local/bin:/usr/bin:/bin"))
    for key in pass_env:
        if key in source_env:
            argv.extend(("--setenv", key, source_env[key]))
    if role == "owner":
        for key in ("COCODB_JOURNAL", "COCODB_OWNER_CREDENTIAL", "COCODB_OWNER_TASK_REF",
                    "COCODB_OWNER_EPOCH", "HAPI_SESSION_ID"):
            if key in source_env:
                argv.extend(("--setenv", key, source_env[key]))
    argv.extend(("--chdir", str(worktree_path), "--", *command))
    return argv


def worker_argv(config_path, role, cwd, command):
    """Validate a runner worktree and return launcher arguments for one worker."""
    if role not in ("codex_worker", "dsh_worker"):
        raise SandboxError("unknown worker role")
    try:
        config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise SandboxError("sandbox configuration unavailable or invalid") from exc
    if not isinstance(config, dict):
        raise SandboxError("sandbox configuration must be an object")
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
    return ["--config", str(config_path), "--role", role, "--worktree", str(worktree),
            "--home", str(session_root / "home"), "--tmp", str(session_root / "tmp"),
            "--", str(executable), *command]
