"""Build a fail-closed, per-session bubblewrap invocation.

This is a guard against accidental writes by processes that stay in the
namespace. It is not a security boundary against the same host UID.
"""

import json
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


def _paths(config, name):
    values = config.get(name)
    if not isinstance(values, list) or not values:
        raise SandboxError(f"{name} must be a nonempty path list")
    return [_path(value, name) for value in values]


def _overlap(a, b):
    return a == b or a in b.parents or b in a.parents


def _mount_mask(argv, path):
    if path.is_dir():
        argv.extend(("--tmpfs", str(path)))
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
    host_tools = _paths(config, "host_tools")
    for path in protected:
        if any(_overlap(path, private) for private in hidden):
            raise SandboxError("protected and hidden paths overlap")
    # Host forwarding can also be reachable through the ambient PATH. Mask its
    # resolved executable even when the config lists only the stable wrapper.
    host_run = which("claude-host-run")
    if host_run:
        host_tools.append(_path(host_run, "claude-host-run", directory=False))
    writable = (_path(str(worktree), "worktree", directory=True),
                _path(str(home), "home", directory=True),
                _path(str(tmp), "tmp", directory=True))
    for i, path in enumerate(writable):
        for other in (*protected, *hidden, *host_tools, *writable[i + 1:]):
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
    for path in sorted(set(hidden + host_tools), key=lambda p: (len(p.parts), str(p))):
        _mount_mask(argv, path)
    for path in sorted(set(protected), key=str):
        argv.extend(("--ro-bind", str(path), str(path)))
    worktree_path, home_path, tmp_path = writable
    for path in writable:
        argv.extend(("--bind", str(path), str(path)))
    argv.extend(("--setenv", "HOME", str(home_path), "--setenv", "TMPDIR", str(tmp_path),
                 "--setenv", "PATH", "/usr/local/bin:/usr/bin:/bin"))
    for key in pass_env:
        if key in source_env:
            argv.extend(("--setenv", key, source_env[key]))
    argv.extend(("--chdir", str(worktree_path), "--", *command))
    return argv
