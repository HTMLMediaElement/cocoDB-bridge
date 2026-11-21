"""Probe the bridge, helper and local SA listener without credentials."""
import sys
import os
import socket
import json
sys.path.insert(0, "/opt/cocodb")
from bridge.daemon_client import send, result
try:
    health = result(send(os.environ["COCODB_RUNNER_BROKER_SOCKET"], "health.ping", {}, timeout=3))
    if health.get("ok") is not True or health.get("fs_helper") != "ok":
        raise ValueError("unhealthy bridge")
    with socket.socket(socket.AF_UNIX) as probe:
        probe.settimeout(3)
        probe.connect(os.environ["COCODB_FS_HELPER_SOCKET"])
        probe.sendall(json.dumps({"schema_version": "cocodb-fs-helper/v1", "action": "health.ping", "params": {}}).encode() + b"\n")
        with probe.makefile("rb") as stream:
            helper = json.loads(stream.readline(4097))
        if helper.get("status") != "ok" or helper.get("result", {}).get("ok") is not True:
            raise ValueError("unhealthy helper")
    with socket.create_connection(("127.0.0.1", 33184), timeout=3):
        pass
except (OSError, ValueError, KeyError):
    sys.exit(1)
