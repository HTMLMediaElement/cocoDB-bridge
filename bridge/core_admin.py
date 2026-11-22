"""Local and container maintenance for private state and secret volumes."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile

from bridge.fs_helper import open_directory

MAX_SECRET = 64 * 1024
SECRET_TARGETS = {"hmac-key": "hmac.key", "gh-hosts": "gh-cocodb-agent/hosts.yml",
                  "proxy-env": "proxy.env", "hapi-token": "hapi-cli-token"}
STATE_TARGETS = {"journal/journal.sqlite", "journal.sqlite", "sa-state/orchestrator.sqlite", "sa-hold.json"}
MAX_STATE_FILE = 4 * 1024 * 1024
MAX_SQLITE_FILE = 256 * 1024 * 1024
MAX_ARCHIVE_TOTAL = 512 * 1024 * 1024


class Error(ValueError):
    pass


class AdminError(Error):
    pass


def require_operator(journal_path):
    """Authenticate the existing private-state OS principal, never a wire actor.

    Core admin/Docker exec runs inside the private control plane. Managed
    sessions have sockets, not this state volume or Docker access. Env checks
    are defense in depth; ownership, private directory and actual write access
    to the existing journal are the authority.
    """
    if any(os.environ.get(key) for key in (
            'COCODB_OWNER_CREDENTIAL', 'COCODB_WORKER_CREDENTIAL', 'HAPI_SESSION_ID')):
        raise AdminError('operator_context_required')
    path = Path(journal_path).absolute()
    try:
        if path.resolve(strict=True) != path:
            raise AdminError('operator_context_required')
        parent = path.parent.stat()
        with os.fdopen(os.open(path, os.O_RDWR | os.O_NOFOLLOW), 'rb') as stream:
            info = os.fstat(stream.fileno())
        uid = os.geteuid()
        if (parent.st_uid != uid or parent.st_mode & 0o077 or
                info.st_uid != uid or info.st_mode & 0o022 or not stat.S_ISREG(info.st_mode)):
            raise AdminError('operator_context_required')
    except OSError:
        raise AdminError('operator_context_required') from None
    return {'source': 'private_control_plane', 'uid': uid,
            'journal_device': info.st_dev, 'journal_inode': info.st_ino}


def _sha(data):
    return hashlib.sha256(data).hexdigest()[:8]


def read_secret(stream):
    data = stream.read(MAX_SECRET + 1)
    if not data or len(data) > MAX_SECRET:
        raise Error("secret must contain 1..65536 bytes")
    return data


def validate_secret(kind, data):
    if not data or len(data) > MAX_SECRET:
        raise Error("invalid secret size")
    if kind == "hmac-key":
        if len(data) < 16:
            raise Error("hmac key must contain at least 16 bytes")
        return
    try:
        text = data.decode("utf-8")
    except UnicodeError:
        raise Error("secret must be UTF-8") from None
    if "\x00" in text:
        raise Error("invalid secret format")
    if kind == "gh-hosts":
        valid = "github.com" in text or "oauth_token" in text
    elif kind == "proxy-env":
        lines = [line for line in text.splitlines() if line.strip() and not line.lstrip().startswith("#")]
        valid = bool(lines) and all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=[^\r\n]*", line) for line in lines)
    elif kind == "hapi-token":
        lines = text.splitlines()
        valid = len(lines) == 1 and bool(lines[0]) and not any(char.isspace() for char in lines[0])
    else:
        valid = False
    if not valid:
        raise Error("invalid secret format")


def _directory(path, mode=0o700):
    path = Path(path)
    path.mkdir(parents=True, exist_ok=True, mode=mode)
    fd = open_directory(path)
    os.close(fd)
    return path


def _regular(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise Error("expected a regular file")
    fd = open_directory(path.parent)
    os.close(fd)
    return info


def _read(path):
    _regular(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        return stream.read()


def atomic_write(target, data):
    _directory(target.parent)
    if target.exists() or target.is_symlink():
        _regular(target)
    fd, temporary = tempfile.mkstemp(prefix=".import-", dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)


def import_secret(secrets_dir, kind, data):
    validate_secret(kind, data)
    target = Path(secrets_dir) / SECRET_TARGETS[kind]
    atomic_write(target, data)
    return {"target": SECRET_TARGETS[kind], "bytes": len(data), "sha256_prefix": _sha(data)}


def secret_status(secrets_dir):
    output = {}
    for relative in SECRET_TARGETS.values():
        target = Path(secrets_dir) / relative
        if not target.exists() and not target.is_symlink():
            output[relative] = {"exists": False, "mode": None, "mode_ok": False,
                                "mtime": None, "bytes": 0, "sha256_prefix": None}
            continue
        info = _regular(target)
        data = _read(target)
        mode = stat.S_IMODE(info.st_mode)
        output[relative] = {"exists": True, "mode": f"{mode:04o}", "mode_ok": mode == 0o600,
                            "mtime": info.st_mtime, "bytes": len(data), "sha256_prefix": _sha(data)}
    return output


def rotate_hmac(secrets_dir, data):
    validate_secret("hmac-key", data)
    target = Path(secrets_dir) / "hmac.key"
    previous = None
    if target.exists() or target.is_symlink():
        old = _read(target)
        previous = _sha(old)
        atomic_write(target.with_name("hmac.key.prev"), old)
    atomic_write(target, data)
    return {"previous_sha256_prefix": previous, "current_sha256_prefix": _sha(data), "bytes": len(data)}


def verify_sqlite(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
        if conn.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise Error("SQLite quick_check failed")
        return conn.execute("PRAGMA user_version").fetchone()[0]


def _archive(target, files):
    fd, temporary = tempfile.mkstemp(prefix=".backup-", dir=target.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as stream:
            with tarfile.open(fileobj=stream, mode="w:gz") as archive:
                for path, relative in files:
                    archive.add(path, arcname=relative, recursive=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)


def backup(state_dir, secrets_dir, out, include_secrets=False):
    state_dir = Path(state_dir).absolute()
    out = _directory(out)
    out.chmod(0o700)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    with tempfile.TemporaryDirectory(prefix=".snapshot-", dir=out) as temporary:
        staging = Path(temporary)
        files = []
        journal = "journal/journal.sqlite" if (state_dir / "journal/journal.sqlite").exists() else "journal.sqlite"
        if not (state_dir / journal).exists() and not (state_dir / journal).is_symlink():
            raise Error("journal database is missing")
        for relative in (journal, "sa-state/orchestrator.sqlite"):
            source = state_dir / relative
            if not source.exists() and not source.is_symlink():
                continue
            _regular(source)
            target = staging / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as live:
                with closing(sqlite3.connect(target)) as snapshot:
                    live.backup(snapshot)
            verify_sqlite(target)
            files.append((target, relative))
        hold = state_dir / "sa-hold.json"
        if hold.exists() or hold.is_symlink():
            target = staging / "sa-hold.json"
            target.write_bytes(_read(hold))
            files.append((target, "sa-hold.json"))
        target = out / f"state-backup-{timestamp}.tar.gz"
        _archive(target, files)
        result = {"state_archive": str(target)}
        if include_secrets:
            secret_files = []
            for relative in (*SECRET_TARGETS.values(), "hmac.key.prev"):
                source = Path(secrets_dir) / relative
                if source.exists() or source.is_symlink():
                    target = staging / "secrets" / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(_read(source))
                    target.chmod(0o600)
                    secret_files.append((target, relative))
            target = out / f"secrets-backup-{timestamp}.tar.gz"
            _archive(target, secret_files)
            result["secrets_archive"] = str(target)
    return result


def restore(state_dir, archive):
    """Restore validated state files. Call with state writers stopped."""
    state_dir = _directory(state_dir).absolute()
    with tempfile.TemporaryDirectory(prefix=".restore-", dir=state_dir) as temporary:
        staging = Path(temporary)
        with tarfile.open(fileobj=archive if hasattr(archive, "read") else None,
                          name=None if hasattr(archive, "read") else archive, mode="r|gz") as bundle:
            names = set()
            declared_total = streamed_total = 0
            files = []
            versions = {}
            for member in bundle:
                path = PurePosixPath(member.name)
                if path.is_absolute() or ".." in path.parts or "\\" in member.name or not (member.isfile() or member.isdir()):
                    raise Error("unsafe archive member")
                name = str(path)
                if name in names or (member.isfile() and name not in STATE_TARGETS):
                    raise Error("unexpected archive member")
                names.add(name)
                if member.isdir() and name not in {"journal", "sa-state"}:
                    raise Error("unexpected archive directory")
                limit = MAX_SQLITE_FILE if path.suffix == ".sqlite" else MAX_STATE_FILE
                declared_total += member.size
                if member.size > limit or declared_total > MAX_ARCHIVE_TOTAL:
                    raise AdminError("archive_too_large")
                if member.isdir():
                    continue
                target = staging / name
                target.parent.mkdir(parents=True, exist_ok=True)
                with bundle.extractfile(member) as source, target.open("xb") as destination:
                    streamed_size = 0
                    while chunk := source.read(64 * 1024):
                        streamed_size += len(chunk)
                        streamed_total += len(chunk)
                        if streamed_size > limit or streamed_total > MAX_ARCHIVE_TOTAL:
                            raise AdminError("archive_too_large")
                        destination.write(chunk)
                target.chmod(0o600)
                if target.suffix == ".sqlite":
                    versions[member.name] = verify_sqlite(target)
                files.append((target, state_dir / member.name))
        if not files:
            raise Error("empty state archive")
        # Validate every destination before replacing any state file.
        for _source, target in files:
            _directory(target.parent)
            if target.exists() or target.is_symlink():
                _regular(target)
            if target.suffix == ".sqlite":
                for suffix in ("-wal", "-shm", "-journal"):
                    sidecar = Path(str(target) + suffix)
                    if sidecar.exists() or sidecar.is_symlink():
                        _regular(sidecar)
        for source, target in files:
            if target.suffix == ".sqlite":
                for suffix in ("-wal", "-shm", "-journal"):
                    Path(str(target) + suffix).unlink(missing_ok=True)
            os.replace(source, target)
        return {"restored": [str(target.relative_to(state_dir)) for _, target in files], "user_versions": versions}


def _docker_command(args, command):
    return ["docker", "exec", "-i", "--user", "1000:1000", args.container,
            "/usr/local/bin/python3", "/opt/cocodb/bin/cocodb-core-admin",
            "--state-dir", str(args.state_dir), "--secrets-dir", str(args.secrets_dir), *command]


def _docker_env():
    return {key: value for key, value in os.environ.items()
            if key in {"PATH", "HOME", "DOCKER_HOST", "DOCKER_CONTEXT", "XDG_RUNTIME_DIR", "DOCKER_CONFIG"}}


def _container_restore(args):
    options = {"stdout": subprocess.PIPE, "stderr": subprocess.DEVNULL, "env": _docker_env()}
    inspected = subprocess.run(["docker", "inspect", args.container], **options)
    if inspected.returncode:
        raise Error("container inspect failed")
    try:
        info = json.loads(inspected.stdout)[0]
        image = info.get("Config", {}).get("Image") or info.get("Image")
        running = info["State"]["Running"]
        mount = next(item for item in info["Mounts"] if item.get("Destination") == "/var/lib/cocodb")
        source = mount.get("Name") if mount.get("Type") == "volume" else (
            mount.get("Source") if mount.get("Type") == "bind" else None)
        if not isinstance(image, str) or not image.strip() or not isinstance(running, bool):
            raise ValueError()
        if not isinstance(source, str) or not source.strip():
            raise ValueError()
    except (ValueError, KeyError, IndexError, TypeError, AttributeError, StopIteration):
        raise Error("invalid container image, state or /var/lib/cocodb mount") from None
    # Open the archive before stopping writers so a bad local path leaves them running.
    with Path(args.archive).open("rb") as archive:
        if running:
            stopped = subprocess.run(["docker", "stop", args.container], **options)
            if stopped.returncode:
                raise Error("container stop failed")
        command = ["docker", "run", "--rm", "-i", "--user", "1000:1000",
                   "--network=none", "--read-only", "--cap-drop", "ALL", "--security-opt",
                   "no-new-privileges:true", "--tmpfs", "/tmp:rw,noexec,nosuid,size=64m",
                   "-v", f"{source}:/var/lib/cocodb", "--entrypoint", "/usr/local/bin/python3",
                   image, "/opt/cocodb/bin/cocodb-core-admin", "--state-dir", "/var/lib/cocodb",
                   "restore", "--archive", "-"]
        try:
            completed = subprocess.run(command, stdin=archive, **options)
        except (OSError, subprocess.SubprocessError):
            raise Error("container restore failed; container left stopped") from None
        if completed.returncode:
            raise Error("container restore failed; container left stopped")
    if running:
        try:
            started = subprocess.run(["docker", "start", args.container], **options)
        except (OSError, subprocess.SubprocessError):
            raise Error("container restore succeeded but container restart failed") from None
        if started.returncode:
            raise Error("container restore succeeded but container restart failed")
    sys.stdout.buffer.write(completed.stdout)
    return 0


def container_main(args):
    command = [args.command]
    payload = None
    if args.command == "import-secret":
        payload = read_secret(sys.stdin.buffer)
        validate_secret(args.kind, payload)
        command.append(args.kind)
    elif args.command == "rotate-hmac":
        if args.generate:
            command.append("--generate")
        else:
            payload = read_secret(sys.stdin.buffer)
            validate_secret("hmac-key", payload)
    elif args.command == "restore":
        return _container_restore(args)
    elif args.command == "backup":
        command += ["--out", "/tmp", "--stream"]
        if args.include_secrets:
            command.append("--include-secrets")
        out = _directory(args.out)
        out.chmod(0o700)
        process = subprocess.Popen(_docker_command(args, command), stdin=subprocess.DEVNULL,
                                   stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=_docker_env())
        result = {}
        try:
            with tarfile.open(fileobj=process.stdout, mode="r|*") as envelope:
                for member in envelope:
                    if not member.isfile() or not re.fullmatch(r"(state|secrets)-backup-[0-9TZ.]+\.tar\.gz", member.name):
                        raise Error("invalid backup stream")
                    if member.name.startswith("secrets-") and not args.include_secrets:
                        raise Error("unexpected secret archive")
                    fd, temporary = tempfile.mkstemp(prefix=".receive-", dir=out)
                    try:
                        with os.fdopen(fd, "wb") as destination, envelope.extractfile(member) as source:
                            os.fchmod(destination.fileno(), 0o600)
                            shutil.copyfileobj(source, destination)
                        target = out / member.name
                        os.replace(temporary, target)
                        result[member.name.split("-", 1)[0] + "_archive"] = str(target)
                    finally:
                        Path(temporary).unlink(missing_ok=True)
            while process.stdout.read(65536):
                pass
            if process.wait() or "state_archive" not in result:
                raise Error("container backup failed")
        finally:
            process.stdout.close()
            if process.poll() is None:
                process.kill()
            process.wait()
        print(json.dumps(result, sort_keys=True))
        return 0
    completed = subprocess.run(_docker_command(args, command), input=payload,
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=_docker_env())
    if completed.returncode:
        raise Error("container maintenance failed")
    sys.stdout.buffer.write(completed.stdout)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=Path("/var/lib/cocodb"))
    parser.add_argument("--secrets-dir", type=Path, default=Path("/var/lib/cocodb-secrets"))
    parser.add_argument("--container")
    commands = parser.add_subparsers(dest="command", required=True)
    secret = commands.add_parser("import-secret")
    secret.add_argument("kind", choices=SECRET_TARGETS)
    commands.add_parser("secret-status")
    rotate = commands.add_parser("rotate-hmac")
    rotate.add_argument("--generate", action="store_true")
    save = commands.add_parser("backup")
    save.add_argument("--out", type=Path, required=True)
    save.add_argument("--include-secrets", action="store_true")
    save.add_argument("--stream", action="store_true", help=argparse.SUPPRESS)
    load = commands.add_parser("restore")
    load.add_argument("--archive", required=True)
    args = parser.parse_args(argv)
    try:
        if args.container:
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", args.container):
                raise Error("invalid container name")
            return container_main(args)
        if args.command == "import-secret":
            result = import_secret(args.secrets_dir, args.kind, read_secret(sys.stdin.buffer))
        elif args.command == "secret-status":
            result = secret_status(args.secrets_dir)
        elif args.command == "rotate-hmac":
            result = rotate_hmac(args.secrets_dir, os.urandom(32) if args.generate else read_secret(sys.stdin.buffer))
        elif args.command == "backup":
            if args.stream:
                with tempfile.TemporaryDirectory(prefix="cocodb-backup-", dir=args.out) as temporary:
                    result = backup(args.state_dir, args.secrets_dir, Path(temporary), args.include_secrets)
                    with tarfile.open(fileobj=sys.stdout.buffer, mode="w|") as envelope:
                        for filename in result.values():
                            envelope.add(filename, arcname=Path(filename).name, recursive=False)
                return 0
            result = backup(args.state_dir, args.secrets_dir, args.out, args.include_secrets)
        else:
            result = restore(args.state_dir, sys.stdin.buffer if args.archive == "-" else args.archive)
        print(json.dumps(result, sort_keys=True))
        return 0
    except Error as exc:
        print(f"cocodb-core-admin: {exc}", file=sys.stderr)
        return 1
    except (OSError, ValueError, sqlite3.Error, tarfile.TarError):
        print("cocodb-core-admin: operation failed; check input, paths and permissions", file=sys.stderr)
        return 1
