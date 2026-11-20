"""Guard the one global journal against accidental empty replacement."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
from uuid import uuid4
from bridge import issue_tree, journal

DEFAULT_JOURNAL = Path("/home/cclt/soft/cocodb-bridge/state/journal.sqlite")

def registry_path():
    configured = os.environ.get("COCODB_JOURNAL_REGISTRY")
    if configured:
        target = Path(configured)
        if not target.is_absolute():
            raise ValueError("COCODB_JOURNAL_REGISTRY must be an absolute path")
        return target
    return Path.home() / ".config/cocodb-bridge/journal-registry.json"

def _require_isolated_registry():
    configured = os.environ.get("COCODB_JOURNAL")
    if (configured and Path(configured).resolve() != DEFAULT_JOURNAL
            and not os.environ.get("COCODB_JOURNAL_REGISTRY")):
        raise ValueError("隔离 journal 需要独立登记文件：请设置 COCODB_JOURNAL_REGISTRY")

def read_registry(path=None):
    if path is None:
        _require_isolated_registry()
    target = Path(path) if path else registry_path()
    return json.loads(target.read_text(encoding="utf-8")) if target.exists() else None

def _identity(conn, create=False, reason=None):
    row = conn.execute("SELECT journal_id,created_at FROM meta").fetchone()
    if create and row is None:
        values = (uuid4().hex, datetime.now(timezone.utc).isoformat(), reason)
        conn.execute("INSERT INTO meta VALUES (?,?,?)", values)
        return dict(zip(("journal_id", "created_at"), values))
    if reason:
        conn.execute("UPDATE meta SET force_reason=?", (reason,))
    return dict(row) if row else {}

def _write_registry(target, record):
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".journal-registry-", dir=target.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            output.write(json.dumps(record) + "\n")
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)
def _prior_trace(state_dir, runner):
    if (state_dir / "last_sync_sha").exists():
        return "state/last_sync_sha exists"
    repo = os.environ.get("COCODB_RESULTS_REPO")
    if repo and any(child.is_dir() for child in (Path(repo) / "results").glob("*")):
        return "results/ contains directories"
    hold_file = os.environ.get("COCODB_SA_HOLD_FILE")
    if (hold_file and Path(hold_file).exists()
            and json.loads(Path(hold_file).read_text(encoding="utf-8")).get("held_threads")):
        return "SA held_threads is nonempty"
    org, number = os.environ.get("COCODB_PROJECT_ORG"), os.environ.get("COCODB_PROJECT_NUMBER")
    if org or number:
        if not org or not number:
            return "Project configuration is incomplete"
        items = issue_tree.project_items(org, int(number), runner)
        if len(items) >= 1000:
            return "Project item list reached query limit"
        for item in items:
            value = item.get("Execution")
            if value.strip() if isinstance(value, str) else bool(value):
                return "Project Execution is nonempty"
    return None
def verify(path, conn, registry=None):
    _require_isolated_registry()
    record = registry if registry is not None else read_registry()
    if record is None:
        return
    actual_path = str(Path(path).resolve())
    if record.get("path") != actual_path:
        raise ValueError(f"journal path differs: registered={record.get('path')} actual={actual_path}")
    values = _identity(conn)
    if record.get("journal_id") != values.get("journal_id"):
        raise ValueError("journal_id differs: registered=" + str(record.get("journal_id"))
                         + " actual=" + str(values.get("journal_id")))
def init_journal(path, registry=None, state_dir=None, runner=None, force=False, reason=None):
    path = Path(path)
    state_dir = Path(state_dir) if state_dir else Path(__file__).resolve().parents[1] / "state"
    try:
        _require_isolated_registry()
        target = Path(registry) if registry else registry_path()
        if force != bool(reason and reason.strip()):
            raise ValueError("--force-empty requires --reason, and --reason requires --force-empty")
        record = read_registry(target)
        exists = path.exists()
        if not exists and record and not force:
            raise ValueError(f"journal missing or path changed; registered path={record.get('path')}")
        if not exists and not record and not force:
            trace = _prior_trace(state_dir, runner)
            if trace:
                raise ValueError(f"prior journal trace: {trace}")
        if exists and record and not force:
            with journal.connect(path) as conn:
                verify(path, conn, record)
            return {"status": "verified"}
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with journal.connect(path, write=True) as conn:
            values = _identity(conn, create=True, reason=reason)
        _write_registry(target, {"path": str(path.resolve()), **values})
        result = {"status": "adopted" if exists else "created"}
        if force:
            result["warning"] = f"forced empty journal override: {reason}"
        return result
    except Exception as exc:
        return {"status": "refused", "reason": str(exc)}
