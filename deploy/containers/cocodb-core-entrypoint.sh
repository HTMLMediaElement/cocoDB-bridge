#!/bin/bash
set -euo pipefail
umask 077
mkdir -p /var/lib/cocodb/journal /var/lib/cocodb/sa-state /var/lib/cocodb/prompts "$HOME"
# Keep the legacy broker's token-file adapter private to the container tmpfs.
export COCODB_HAPI_TOKEN_FILE=/tmp/cocodb-hapi-settings.json
/usr/local/bin/python3 - <<'BOOTSTRAP'
import json
import os
from pathlib import Path
import sys
import tempfile
sys.path.insert(0, "/opt/cocodb")
from bridge import journal
try:
    journal.connect(os.environ["COCODB_JOURNAL"], write=True).close()
    token = Path("/var/lib/cocodb-secrets/hapi-cli-token")
    if token.exists():
        fd, temporary = tempfile.mkstemp(prefix=".hapi-", dir="/tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                os.fchmod(stream.fileno(), 0o600)
                json.dump({"cliApiToken": token.read_text(encoding="utf-8").strip()}, stream)
            os.replace(temporary, os.environ["COCODB_HAPI_TOKEN_FILE"])
        finally:
            Path(temporary).unlink(missing_ok=True)
except Exception:
    sys.exit("cocodb-core: private state initialization failed")
BOOTSTRAP
daemon_pid=
sa_pid=
stop() {
    trap - TERM INT
    [ -z "$daemon_pid" ] || kill -TERM "$daemon_pid" 2>/dev/null || true
    [ -z "$sa_pid" ] || kill -TERM "$sa_pid" 2>/dev/null || true
    [ -z "$daemon_pid" ] || wait "$daemon_pid" 2>/dev/null || true
    [ -z "$sa_pid" ] || wait "$sa_pid" 2>/dev/null || true
}
trap 'stop; exit 0' TERM INT
trap stop EXIT
/usr/local/bin/python3 /opt/cocodb/bin/cocodb-bridge-daemon \
    --owner-socket "$COCODB_OWNER_BROKER_SOCKET" \
    --runner-socket "$COCODB_RUNNER_BROKER_SOCKET" &
daemon_pid=$!
/usr/local/bin/python3 /opt/cocodb/bin/cocodb-sa &
sa_pid=$!
set +e
wait -n "$daemon_pid" "$sa_pid"
status=$?
set -e
# Either long-lived process exiting unexpectedly must restart the container.
[ "$status" -ne 0 ] || status=1
exit "$status"
