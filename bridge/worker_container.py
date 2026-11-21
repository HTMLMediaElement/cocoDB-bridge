"""Launch a managed Codex worker with a private home and Unix-only MCP relays."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from bridge import sandbox
from bridge.sandbox import SandboxError

DEFAULT_AGENTSDB = "/home/cclt/ObsNotes/cc_notes/AGENTS"
MCP_NAMES = frozenset({"qmd", "agentsdb_code"})
# The Owner socket is a mount only. No COCODB_OWNER_* environment is forwarded.
WORKER_PASS_ENV = frozenset({"COCODB_WORKER_CREDENTIAL", "COCODB_WORKER_OPERATION_ID",
                             "COCODB_WORKER_TASK_REF", "COCODB_BRIDGE_DAEMON_MODE"})
COMPILER_STUBS = tuple("gcc g++ cc c++ clang clang++ ld lld make ninja meson cmake "
                       "x86_64-linux-gnu-gcc x86_64-linux-gnu-g++ x86_64-linux-gnu-ld "
                       "x86_64-linux-gnu-as x86_64-linux-gnu-ar x86_64-linux-gnu-objcopy".split())
BIN = "/opt/cocodb-worker/bin"


def worker_runtime(config_path):
    config = sandbox._worker_config(config_path)
    runtimes = config.get("worker_runtime", {})
    if not isinstance(runtimes, dict) or any(v not in ("bwrap", "container")
                                            for v in runtimes.values()):
        raise SandboxError("worker_runtime values must be bwrap or container")
    return runtimes.get("codex_worker", "bwrap")


def _mount_path(path):
    value = str(path)
    if not value.startswith("/") or any(c in value for c in (":", "\n", "\r", "\0", ",")):
        raise SandboxError("mount path must be absolute and contain no mount delimiters")
    return value


def git_metadata(worktree):
    """Keep both the gitfile and its external git/common directories read-only."""
    dotgit = worktree / ".git"
    if dotgit.is_symlink():
        raise SandboxError("worktree .git must not be a symlink")
    if not dotgit.exists():
        raise SandboxError("worktree .git is required")
    paths = [dotgit]
    if dotgit.is_file():
        text = dotgit.read_text(encoding="utf-8").strip()
        if not text.startswith("gitdir: "):
            raise SandboxError("invalid worktree gitfile")
        gitdir = (worktree / text[8:]).resolve(strict=True)
        if not gitdir.is_dir():
            raise SandboxError("gitdir must be a directory")
        paths.append(gitdir)
        common = gitdir / "commondir"
        if common.exists():
            common_dir = (gitdir / common.read_text(encoding="utf-8").strip()).resolve(strict=True)
            if (not common_dir.is_dir() or common_dir.name != ".git"
                    or common_dir not in gitdir.parents
                    or not (common_dir / "HEAD").is_file() or not (common_dir / "objects").is_dir()):
                raise SandboxError("git common directory is invalid")
            paths.append(common_dir)
        elif gitdir.name != ".git":
            raise SandboxError("gitdir must point to repository .git metadata")
    # Parent mounts first, then children, so overlays never uncover metadata.
    return sorted(set(paths), key=lambda p: (len(p.parts), str(p)))


def _private_file(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)


def _toml_string(value):
    return json.dumps(value, ensure_ascii=False)


def prepare_codex_home(session_tmp, host_home, worktree, mcp_names):
    home = session_tmp / "codex-home"
    home.mkdir(mode=0o700)
    source = host_home / ".codex"
    if (source / "auth.json").is_file():
        _private_file(home / "auth.json", (source / "auth.json").read_bytes())
    config = {}
    if (source / "config.toml").is_file():
        try:
            try:
                import tomllib
            except ImportError:
                import tomli as tomllib
            config = tomllib.loads((source / "config.toml").read_text(encoding="utf-8"))
        except ImportError as exc:
            raise SandboxError("Python 3.11+ or tomli is required to filter Codex config") from exc
        except (ValueError, OSError) as exc:
            raise SandboxError("host Codex configuration invalid") from exc
    lines = []
    # No arbitrary tables, paths, commands, headers, inline secrets or env maps.
    for key in ("model", "model_provider", "model_reasoning_effort", "model_reasoning_summary",
                "model_verbosity"):
        value = config.get(key)
        if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.:-]+", value):
            lines.append(f"{key} = {_toml_string(value)}")
    provider = config.get("model_provider")
    providers = config.get("model_providers", {})
    if isinstance(provider, str) and re.fullmatch(r"[A-Za-z0-9_-]+", provider):
        settings = providers.get(provider) if isinstance(providers, dict) else None
        if isinstance(settings, dict) and settings:
            lines.append(f"\n[model_providers.{_toml_string(provider)}]")
            for key in ("name", "base_url", "wire_api", "requires_openai_auth"):
                value = settings.get(key)
                if type(value) is bool:
                    lines.append(f"{key} = {str(value).lower()}")
                elif isinstance(value, str):
                    if key == "base_url":
                        import ipaddress
                        from urllib.parse import urlsplit
                        url = urlsplit(value)
                        host = (url.hostname or "").lower()
                        blocked = (url.scheme != "https" or not host or url.username or url.password
                                   or url.query or url.fragment
                                   or host in ("localhost", "localhost.localdomain")
                                   or host.endswith((".local", ".internal", ".localhost")))
                        if not blocked:
                            try:
                                ip = ipaddress.ip_address(host)
                                if (ip.is_private or ip.is_loopback or ip.is_link_local
                                        or ip.is_multicast or ip.is_reserved or ip.is_unspecified):
                                    blocked = True
                            except ValueError:
                                pass
                        if blocked:
                            continue
                    elif not re.fullmatch(r"[A-Za-z0-9_. :+-]+", value):
                        continue
                    lines.append(f"{key} = {_toml_string(value)}")
    lines.extend([f"\n[projects.{_toml_string(str(worktree))}]", 'trust_level = "trusted"'])
    for name in sorted(mcp_names):
        if name not in MCP_NAMES:
            raise SandboxError("MCP is not in the read-only allowlist")
        lines.extend([f"\n[mcp_servers.{name}]", f"command = {_toml_string(BIN + '/mcp-stdio-bridge')}",
                      f"args = [{_toml_string('/run/cocodb-mcp/' + name + '.sock')}]", "required = true"])
    _private_file(home / "config.toml", ("\n".join(lines) + "\n").encode())
    return home


def pump_stdio(read_fd, write_fd, child, stop_event):
    """Bounded, nonblocking byte pump, also testable with pipe transports."""
    child_in, child_out = child.stdin.fileno(), child.stdout.fileno()
    for fd in {read_fd, write_fd, child_in, child_out}:
        os.set_blocking(fd, False)
    request, response = bytearray(), bytearray()
    input_eof = output_eof = stdin_closed = False
    limit = 1024 * 1024
    with selectors.DefaultSelector() as selector:
        while not stop_event.is_set():
            if input_eof and not request and not stdin_closed:
                child.stdin.close()
                stdin_closed = True
            if output_eof and not response:
                return
            wanted = {}
            def watch(fd, event):
                wanted[fd] = wanted.get(fd, 0) | event
            if not input_eof and len(request) < limit:
                watch(read_fd, selectors.EVENT_READ)
            if not output_eof and len(response) < limit:
                watch(child_out, selectors.EVENT_READ)
            if request and not stdin_closed:
                watch(child_in, selectors.EVENT_WRITE)
            if response:
                watch(write_fd, selectors.EVENT_WRITE)
            for key in list(selector.get_map().values()):
                selector.unregister(key.fd)
            for fd, events in wanted.items():
                selector.register(fd, events)
            for key, events in selector.select(timeout=0.2):
                try:
                    if events & selectors.EVENT_READ:
                        data = os.read(key.fd, 65536)
                        if key.fd == read_fd:
                            request.extend(data)
                            input_eof = not data
                        else:
                            response.extend(data)
                            output_eof = not data
                    if events & selectors.EVENT_WRITE:
                        pending = request if key.fd == child_in else response
                        del pending[:os.write(key.fd, pending)]
                except BlockingIOError:
                    continue


def relay_stdio(conn, command, environ, stop_event):
    """Byte-transparent stdio protocol; no JSON parsing or stdout decoration."""
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.DEVNULL, env=environ, start_new_session=True)
    try:
        pump_stdio(conn.fileno(), conn.fileno(), child, stop_event)
    except (OSError, ValueError):
        pass  # A disconnected client must not contaminate the app-server stream.
    finally:
        # Also stop descendants if the stdio server exited before its helpers.
        try:
            os.killpg(child.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            child.wait(timeout=1)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        child.wait()
        child.stdin.close()
        child.stdout.close()


class StdioSocketBridge:
    """One local-only listener per approved MCP, with bounded client concurrency."""

    def __init__(self, path, command, environ):
        self.path, self.command, self.environ = path, command, environ
        self.stop_event = threading.Event()
        self.clients = []
        self.slots = threading.BoundedSemaphore(4)

    def __enter__(self):
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self.listener.bind(str(self.path))
            os.chmod(self.path, 0o600)
            self.listener.listen(4)
            self.listener.settimeout(0.2)
        except BaseException:
            self.listener.close()
            raise
        self.thread = threading.Thread(target=self._accept, daemon=True)
        self.thread.start()
        return self

    def _serve(self, conn):
        try:
            with conn:
                relay_stdio(conn, self.command, self.environ, self.stop_event)
        except OSError:
            pass
        finally:
            self.slots.release()

    def _accept(self):
        while not self.stop_event.is_set():
            try:
                conn, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            if not self.slots.acquire(blocking=False):
                conn.close()
                continue
            thread = threading.Thread(target=self._serve, args=(conn,), daemon=True)
            self.clients.append((conn, thread))
            thread.start()

    def __exit__(self, *_):
        self.stop_event.set()
        self.listener.close()
        self.thread.join(timeout=1)
        for conn, thread in self.clients:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            thread.join(timeout=2)
        self.path.unlink(missing_ok=True)


def _extract_hapi_listen(command):
    """Rewrite HAPI's `--listen unix:///tmp/hapi-cx-.../engine.sock` into a private mount."""
    rewritten = list(command)
    host_sock = None
    tmp_roots = {Path("/tmp").resolve(), Path(tempfile.gettempdir()).resolve()}
    for idx, arg in enumerate(rewritten):
        prefix = None
        value = None
        if arg == "--listen" and idx + 1 < len(rewritten):
            value = rewritten[idx + 1]
            target_idx = idx + 1
            prefix = ""
        elif arg.startswith("--listen="):
            value = arg.split("=", 1)[1]
            target_idx = idx
            prefix = "--listen="
        if not value or not value.startswith("unix://"):
            continue
        raw_path = value[len("unix://"):]
        sock = Path(raw_path)
        parent = sock.parent
        if (not sock.is_absolute() or sock.name != "engine.sock"
                or not re.fullmatch(r"hapi-cx-[A-Za-z0-9_-]+", parent.name)
                or parent.is_symlink() or parent.parent.resolve() not in tmp_roots):
            raise SandboxError("unsupported codex unix listen path")
        try:
            info = os.lstat(parent)
        except OSError as exc:
            raise SandboxError("codex listen directory unavailable") from exc
        if not os.path.isdir(parent) or info.st_uid != os.getuid():
            raise SandboxError("codex listen directory owner mismatch")
        # Both checks are intentional: is_symlink() catches dangling symlinks where exists() is False.
        if sock.exists() or sock.is_symlink():
            raise SandboxError("codex listen socket already exists")
        if host_sock is not None:
            raise SandboxError("duplicate codex listen argument")
        host_sock = sock
        rewritten[target_idx] = prefix + "unix:///run/cocodb-codex/engine.sock"
    return rewritten, host_sock


def _resolve_container_sock(link_path, daemon_dir):
    if link_path.is_symlink():
        target = os.readlink(link_path)
        prefix = "/tmp/codex-daemon-0/"
        if not target.startswith(prefix):
            return None
        leaf = target[len(prefix):]
        if not leaf or "/" in leaf or leaf in (".", ".."):
            return None
        candidate = daemon_dir / leaf
        return candidate if candidate.exists() and not candidate.is_symlink() and candidate.is_socket() else None
    if (link_path.name == "engine.sock" and link_path.parent.resolve() == (daemon_dir.parent / "hapi-cx").resolve()
            and not link_path.is_symlink() and link_path.exists() and link_path.is_socket()):
        return link_path
    return None


def _pump_sockets(left, right, stop_event):
    selector = selectors.DefaultSelector()
    open_read = {left, right}
    peer = {left: right, right: left}
    try:
        for sock in (left, right):
            sock.setblocking(False)
            selector.register(sock, selectors.EVENT_READ)
        while open_read and not stop_event.is_set():
            for key, _ in selector.select(timeout=0.2):
                src = key.fileobj
                dst = peer[src]
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    selector.unregister(src)
                    open_read.discard(src)
                    try:
                        dst.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                    continue
                dst.settimeout(5.0)
                try:
                    dst.sendall(chunk)
                except OSError:
                    return
                finally:
                    dst.setblocking(False)
    finally:
        selector.close()


class UnixSocketRelay:
    """Expose the containerized codex app-server socket on HAPI's host listen path."""

    def __init__(self, host_sock, container_link, daemon_dir):
        self.host_sock = Path(host_sock)
        self.container_link = Path(container_link)
        self.daemon_dir = Path(daemon_dir)
        self.stop_event = threading.Event()
        self.listener = None
        self.bound = False
        self.clients = []
        self.slots = threading.BoundedSemaphore(16)

    def __enter__(self):
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        return self

    def _run(self):
        from bridge.breaker import _number
        target = None
        deadline = time.monotonic() + _number("COCODB_RELAY_CONNECT_TIMEOUT", 60.0, 0.01, 3600.0)
        delay = 0.05
        while not self.stop_event.is_set() and time.monotonic() < deadline:
            candidate = _resolve_container_sock(self.container_link, self.daemon_dir)
            if candidate is not None:
                try:
                    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                    probe.settimeout(0.5)
                    probe.connect(str(candidate))
                    probe.close()
                    target = candidate
                    break
                except OSError:
                    try:
                        probe.close()
                    except OSError:
                        pass
            self.stop_event.wait(min(delay, max(0.0, deadline - time.monotonic())))
            delay = min(0.5, delay * 2)
        if target is None or self.stop_event.is_set():
            return
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            listener.bind(str(self.host_sock))
            self.bound = True
            os.chmod(self.host_sock, 0o600)
            listener.listen(16)
            listener.settimeout(0.2)
            self.listener = listener
        except OSError:
            listener.close()
            return
        while not self.stop_event.is_set():
            try:
                conn, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            if not self.slots.acquire(blocking=False):
                conn.close()
                continue
            thread = threading.Thread(target=self._serve, args=(conn, target), daemon=True)
            self.clients.append((conn, thread))
            thread.start()

    def _serve(self, conn, target):
        upstream = None
        try:
            upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            upstream.settimeout(5)
            upstream.connect(str(target))
            _pump_sockets(conn, upstream, self.stop_event)
        except OSError:
            pass
        finally:
            for sock in (conn, upstream):
                if sock is not None:
                    try:
                        sock.close()
                    except OSError:
                        pass
            self.slots.release()

    def __exit__(self, *_):
        self.stop_event.set()
        if self.listener is not None:
            try:
                self.listener.close()
            except OSError:
                pass
        self.thread.join(timeout=2)
        for conn, thread in self.clients:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            thread.join(timeout=2)
        if self.bound:
            self.host_sock.unlink(missing_ok=True)


def mcp_commands(options, agentsdb, environ):
    names = options.get("mcp_allowlist", sorted(MCP_NAMES))
    if not isinstance(names, list) or any(not isinstance(name, str) or name not in MCP_NAMES for name in names):
        raise SandboxError("only qmd and agentsdb_code MCP are allowed")
    qmd_python = options.get("qmd_python", sys.executable)
    code_launcher = options.get("code_launcher", "/home/cclt/soft/secureMcp/scripts/run-code-server.sh")
    commands = {"qmd": [qmd_python, str(agentsdb / "scripts/agents_qmd_mcp.py")],
                "agentsdb_code": [code_launcher]}
    # Host MCPs may use their own local indexes; never give them Owner/runner secrets.
    env = {key: environ[key] for key in ("HOME", "PATH", "LANG", "NODE_EXTRA_CA_CERTS",
                                         "SECURE_MCP_CODE_QUERY_SOCKET") if key in environ}
    for name in names:
        command = commands[name]
        executable = sandbox._path(command[0], "MCP executable", directory=False)
        if not os.access(executable, os.X_OK):
            raise SandboxError("MCP executable is not executable")
        if name == "qmd":
            sandbox._path(command[1], "qmd script", directory=False)
        elif executable.name != "run-code-server.sh":
            raise SandboxError("code MCP must use run-code-server.sh")
    return {name: commands[name] for name in names}, env


def _validated_worktree(config, worktree, environ):
    wt = sandbox._path(str(worktree), "worktree", directory=True)
    if not any(wt == root or root in wt.parents
               for root in sandbox._paths(config, "allowed_worktree_roots")):
        raise SandboxError("worktree is outside allowed roots")
    home = sandbox._path(environ.get("HOME", str(Path.home())), "HOME", directory=True)
    # Reject broad mounts that would include host secrets or the control plane.
    forbidden = [home / ".config/cocodb-bridge", home / ".codex", Path("/var/run/docker.sock")]
    forbidden += [Path(environ[k]).resolve() for k in
                  ("COCODB_JOURNAL", "COCODB_RUNNER_BROKER_SOCKET", "DOCKER_HOST")
                  if environ.get(k, "").startswith("/")]
    forbidden += sandbox._paths(config, "hidden", allow_empty=True) if "hidden" in config else []
    forbidden += sandbox._paths(config, "protected_ro", allow_empty=True) if "protected_ro" in config else []
    if wt == home or any(sandbox._overlap(wt, p) for p in forbidden):
        raise SandboxError("worktree overlaps host private state")
    return wt, home


def claim_worker_environment(config_path, worktree, environ):
    """Use the shared P10-b helper when integrated, otherwise the same runner RPC."""
    helper = getattr(sandbox, "claim_worker_environment", None)
    if helper is not None:
        env = dict(environ)
        old = dict(os.environ)
        try:
            os.environ.clear()
            os.environ.update(env)
            helper(config_path, worktree)
            return dict(os.environ)
        finally:
            os.environ.clear()
            os.environ.update(old)
    from bridge import daemon_client, owner
    session = sandbox._worker_session_id(environ)
    runner = environ.get("COCODB_RUNNER_BROKER_SOCKET")
    marker = owner._runner_marker(session) if session else None
    if not runner or not marker:
        raise SandboxError("managed worker runner credential required")
    try:
        claimed = daemon_client.result(daemon_client.send(runner, "wrapper.claim_worker", {
            "hapi_session_id": session, "runner_marker": marker, "cwd": str(worktree)}))
        env = dict(environ)
        env.update(COCODB_WORKER_CREDENTIAL=claimed["credential"],
                   COCODB_WORKER_OPERATION_ID=claimed["operation_id"],
                   COCODB_WORKER_TASK_REF=claimed["task_ref"], HAPI_SESSION_ID=session,
                   COCODB_BRIDGE_DAEMON_MODE="1")
        return env
    except (ValueError, OSError, KeyError, TypeError) as exc:
        raise SandboxError("managed worker credential claim failed; P10-b daemon required") from exc


class WorkerContainer:
    """Owned temporary state; closing it removes the credential copy and env-file."""

    def __init__(self, config_path, worktree, command, *, environ=None, tmp_root=None):
        self.config = sandbox._worker_config(config_path)
        self.env = dict(os.environ if environ is None else environ)
        self.worktree, self.host_home = _validated_worktree(self.config, worktree, self.env)
        self.metadata = git_metadata(self.worktree)
        self.command = list(command)
        self.container_command, self.host_listen_sock = _extract_hapi_listen(self.command)
        self.options = self.config.get("worker_container", {})
        if not isinstance(self.options, dict):
            raise SandboxError("worker_container must be an object")
        self.agentsdb = sandbox._path(self.options.get("agentsdb_root", DEFAULT_AGENTSDB),
                                     "agentsdb_root", directory=True)
        if sandbox._overlap(self.worktree, self.agentsdb):
            raise SandboxError("AGENTSDB must be outside the writable worktree")
        for path in [*self.metadata, self.agentsdb]:
            if path == self.host_home or path in self.host_home.parents:
                raise SandboxError("read-only mount must not expose host HOME")
        self.commands, self.mcp_env = mcp_commands(self.options, self.agentsdb, self.env)
        session = sandbox._worker_session_id(self.env)
        if not session:
            raise SandboxError("HAPI_SESSION_ID is required")
        self.env["HAPI_SESSION_ID"] = session
        for key in ("COCODB_WORKER_CREDENTIAL", "COCODB_WORKER_OPERATION_ID", "COCODB_WORKER_TASK_REF"):
            if not isinstance(self.env.get(key), str) or not self.env[key]:
                raise SandboxError("managed worker credential, operation and task are required")
        # Label/env argv fields are metadata, never credentials.
        for key in ("HAPI_SESSION_ID", "COCODB_WORKER_OPERATION_ID", "COCODB_WORKER_TASK_REF"):
            if any(c in self.env[key] for c in ("\0", "\n", "\r")):
                raise SandboxError("worker identity contains invalid characters")
        self.tmp_root = tmp_root
        self.name = "cocodb-codex-" + uuid.uuid4().hex[:20]

    def __enter__(self):
        self.stack = ExitStack()
        try:
            self.session_tmp = Path(self.stack.enter_context(tempfile.TemporaryDirectory(
                prefix="cocodb-worker-", dir=self.tmp_root)))
            os.chmod(self.session_tmp, 0o700)
            self.codex_home = prepare_codex_home(self.session_tmp, self.host_home, self.worktree, self.commands)
            (self.session_tmp / "home").mkdir(mode=0o700)
            (self.session_tmp / "mcp").mkdir(mode=0o700)
            if self.host_listen_sock is not None:
                (self.session_tmp / "hapi-cx").mkdir(mode=0o700)
                (self.session_tmp / "codex-daemon").mkdir(mode=0o700)
            self.env_file = self.session_tmp / "worker.env"
            values = {key: self.env[key] for key in WORKER_PASS_ENV if key in self.env}
            if any(not isinstance(v, str) or any(c in v for c in ("\0", "\n", "\r")) for v in values.values()):
                raise SandboxError("worker environment contains an invalid value")
            _private_file(self.env_file, "".join(f"{k}={v}\n" for k, v in sorted(values.items())).encode())
            return self
        except BaseException:
            self.stack.close()
            raise

    def __exit__(self, *exc):
        try:
            if hasattr(self, "env_file"):
                self.env_file.unlink(missing_ok=True)
        finally:
            return self.stack.__exit__(*exc)

    def start_bridges(self):
        for name, command in self.commands.items():
            self.stack.enter_context(StdioSocketBridge(self.session_tmp / "mcp" / (name + ".sock"),
                                                       command, self.mcp_env))
        if self.host_listen_sock is not None:
            self.stack.enter_context(UnixSocketRelay(
                self.host_listen_sock, self.session_tmp / "hapi-cx" / "engine.sock",
                self.session_tmp / "codex-daemon"))

    def argv(self, docker="docker"):
        image = self.options.get("image", "cocodb-worker-codex:latest")
        if not isinstance(image, str) or not image or image.startswith("-") or any(c.isspace() for c in image):
            raise SandboxError("invalid worker container image")
        args = [docker, "run", "--name", self.name, "--user", "0:0", "--cap-drop", "ALL",
                "--security-opt", "no-new-privileges:true", "--read-only", "--tmpfs",
                "/tmp:rw,exec,nosuid,nodev,mode=1777", "--network", "bridge", "--init", "--rm", "-i",
                "--pull=never", "--label", "cocodb.managed=worker", "--label", "cocodb.role=codex_worker",
                "--label", "cocodb.operation_id=" + self.env["COCODB_WORKER_OPERATION_ID"], "--label",
                "cocodb.task_ref=" + self.env["COCODB_WORKER_TASK_REF"], "--env-file", str(self.env_file),
                "-e", "HAPI_SESSION_ID=" + self.env["HAPI_SESSION_ID"],
                "-e", "CODEX_HOME=/var/tmp/codex-home", "-e", "HOME=/var/tmp/worker-home",
                "-e", "GIT_OPTIONAL_LOCKS=0",
                "-v", f"{_mount_path(self.worktree)}:{_mount_path(self.worktree)}:rw", "-w", str(self.worktree)]
        for path in self.metadata + [self.agentsdb]:
            args += ["-v", f"{_mount_path(path)}:{_mount_path(path)}:ro"]
        owner = self.env.get("COCODB_OWNER_BROKER_SOCKET")
        if owner:
            path = Path(owner)
            if path.name != "owner.sock" or path.is_symlink() or not path.is_socket():
                raise SandboxError("Owner broker mount must be owner.sock")
            args += ["-v", f"{_mount_path(path)}:{_mount_path(path)}:ro"]
        args += ["-v", f"{self.session_tmp}/codex-home:/var/tmp/codex-home:rw", "-v",
                 f"{self.session_tmp}/home:/var/tmp/worker-home:rw", "-v",
                 f"{self.session_tmp}/mcp:/run/cocodb-mcp:ro"]
        if self.host_listen_sock is not None:
            args += ["-v", f"{self.session_tmp}/hapi-cx:/run/cocodb-codex:rw",
                     "-v", f"{self.session_tmp}/codex-daemon:/tmp/codex-daemon-0:rw"]
        args += ["--entrypoint", BIN + "/codex-entry", image, *self.container_command]
        return args


def _docker_stop(docker, name):
    subprocess.run([docker, "stop", "-t", "5", name], stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL, timeout=10, check=False)


def run_worker(config_path, worktree, command, *, environ=None, tmp_root=None):
    source = dict(os.environ if environ is None else environ)
    config = sandbox._worker_config(config_path)
    wt, _ = _validated_worktree(config, worktree, source)
    source = claim_worker_environment(config_path, wt, source)
    docker = shutil.which("docker")
    if not docker:
        raise SandboxError("docker is required")
    with WorkerContainer(config_path, wt, command, environ=source, tmp_root=tmp_root) as worker:
        worker.start_bridges()
        argv = worker.argv(docker)
        interrupted = threading.Event()
        def stop(_signum, _frame):
            interrupted.set()
        previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
        child = None
        try:
            # Separate process group keeps the CLI attached until docker stop completes.
            child = subprocess.Popen(argv, start_new_session=True)
            started = False
            stop_sent_at = None
            while child.poll() is None:
                if not started:
                    probe = subprocess.run([docker, "inspect", "--format", "{{.State.Running}}", worker.name],
                                           capture_output=True, text=True, timeout=3, check=False)
                    if probe.returncode == 0 and probe.stdout.strip() == "true":
                        worker.env_file.unlink(missing_ok=True)
                        started = True
                if interrupted.is_set():
                    now = time.monotonic()
                    if stop_sent_at is None or (not started and now - stop_sent_at >= 2.0):
                        _docker_stop(docker, worker.name)
                        stop_sent_at = now
                time.sleep(0.1)
            return child.returncode if child.returncode >= 0 else 128 - child.returncode
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
            try:
                _docker_stop(docker, worker.name)
            except (OSError, subprocess.TimeoutExpired):
                pass
            if child is not None and child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


def reap_orphan_containers(active_operation_ids, *, docker="docker"):
    """Caller supplies the live journal operations; never reap an active operation."""
    if active_operation_ids is None:
        raise SandboxError("active operations are required for orphan reaping")
    active = set(active_operation_ids)
    found = subprocess.run([docker, "ps", "-a", "--filter", "label=cocodb.managed=worker",
                            "--filter", "label=cocodb.role=codex_worker", "--format", "{{json .}}"],
                           capture_output=True, text=True, check=True, timeout=10)
    reaped = []
    for line in found.stdout.splitlines():
        row = json.loads(line)
        cid = row["ID"]
        if not re.fullmatch(r"[a-f0-9]{12,64}", cid):
            raise SandboxError("invalid container id")
        details = subprocess.run([docker, "inspect", "--format", "{{json .Config.Labels}}", cid],
                                 capture_output=True, text=True, check=True, timeout=10)
        labels = json.loads(details.stdout)
        if (labels.get("cocodb.managed") == "worker" and labels.get("cocodb.role") == "codex_worker"
                and labels.get("cocodb.operation_id") not in active):
            subprocess.run([docker, "rm", "-f", cid], capture_output=True, check=True, timeout=10)
            reaped.append(cid)
    return reaped


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--worktree", required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    try:
        return run_worker(args.config, args.worktree, command)
    except (OSError, ValueError, subprocess.SubprocessError):
        # External commands/config may contain sensitive fields; do not echo them.
        print("cocodb-worker-container: launch failed; check container configuration and managed credentials",
              file=sys.stderr)
        return 2
