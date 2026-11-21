"""Check the active release seal and hold SA dispatch after a mismatch."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import sys
import subprocess

from bridge import issue_tree
from bridge.deploy import (RELEASE_INVENTORY_FROZEN, DeployError, _atomic_json, _sha,
                           _verify_sa_build_manifest, inventory_digest, release_inventory)


def differences(release: Path) -> list[str]:
    metadata_path = release / "release.json"
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        expected = metadata["release_inventory"]
        if not isinstance(expected, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in expected.items()):
            raise ValueError()
        if inventory_digest(expected) != metadata["release_tree_sha256"]:
            return ["release.json"]
        actual = release_inventory(release, frozen=RELEASE_INVENTORY_FROZEN)
        changed = sorted(name for name in expected.keys() | actual.keys() if expected.get(name) != actual.get(name))
        build_manifest = release / "bridge/sa-templates/build-manifest.json"
        if not build_manifest.is_file() or _sha(build_manifest) != metadata["sa_build_manifest_sha256"]:
            changed.append("bridge/sa-templates/build-manifest.json")
        try:
            _verify_sa_build_manifest(release / "bridge")
        except (DeployError, OSError, UnicodeError):
            changed.append("bridge/sa-templates/build-manifest.json")
        return sorted(set(changed))
    except (OSError, KeyError, TypeError, ValueError, UnicodeError):
        return ["release.json"]
    except DeployError as exc:
        # Unsafe links are reported by path, without following them.
        return [str(exc).rsplit(": ", 1)[-1]]


def _hold(path: Path) -> tuple[bool, bool]:
    """Use SA's fail-closed hold format: an invalid global sentinel blocks every ticket."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with Path(str(path) + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        except (OSError, ValueError):
            state = {}
        if not isinstance(state, dict):
            state = {}
        threads = state.get("held_threads", [])
        if state.get("global_hold") == {"held": True, "reason": "drift"} and isinstance(threads, list) and "*" in threads:
            return False, not state.get("drift_alert_sent", False)
        if not isinstance(threads, list):
            threads = []
        state["held_threads"] = sorted({*(ref for ref in threads if isinstance(ref, str)), "*"})
        state["global_hold"] = {"held": True, "reason": "drift"}
        state["drift_alert_sent"] = False
        _atomic_json(path, state)
        return True, True


def _mark_alert_sent(path: Path) -> None:
    with Path(str(path) + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = json.loads(path.read_text(encoding="utf-8"))
        state["drift_alert_sent"] = True
        _atomic_json(path, state)


def check_containers(config, *, docker_runner=None, ping_fn=None) -> list[str]:
    """Return drift names for {containers: {name: {image_digest}}, runner_socket}.

    A list of {name, image_digest} entries is accepted as well. Image IDs from
    offline builds and repository manifest digests are both supported.
    """
    from bridge import daemon_client
    runner = docker_runner or subprocess.run
    ping = ping_fn or daemon_client.send
    if not isinstance(config, dict) or not isinstance(config.get("runner_socket"), str) or not config["runner_socket"].strip():
        raise DeployError("invalid container config: runner_socket required")
    entries = config.get("containers", {})
    if isinstance(entries, dict):
        if not all(isinstance(value, dict) for value in entries.values()):
            raise DeployError("invalid container configuration")
        entries = [dict(value, name=name) for name, value in entries.items()]
    if not isinstance(entries, list) or not entries:
        raise DeployError("container configuration requires containers")
    changed = []
    seen = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise DeployError("invalid container configuration")
        name = entry.get("name")
        digest = entry.get("image_digest", "")
        if not isinstance(name, str) or name not in {"cocodb-core", "cocodb-fs-helper"} or name in seen or not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise DeployError("invalid container name or pinned image_digest")
        seen.add(name)
        try:
            result = runner(["docker", "inspect", name], capture_output=True, text=True, check=False, timeout=10)
            if result.returncode:
                changed.append(f"container:{name}:unavailable")
                continue
            info = json.loads(result.stdout)[0]
            state = info.get("State", {})
            if state.get("Running") is not True:
                changed.append(f"container:{name}:not_running")
            if "Health" in state and state["Health"].get("Status") != "healthy":
                changed.append(f"container:{name}:unhealthy")
            image = info.get("Image", "")
            matches = image == digest
            if not matches and re.fullmatch(r"sha256:[0-9a-f]{64}", image):
                result = runner(["docker", "image", "inspect", image], capture_output=True, text=True, check=False, timeout=10)
                if result.returncode == 0:
                    image_info = json.loads(result.stdout)[0]
                    matches = any(value.rsplit("@", 1)[-1] == digest for value in image_info.get("RepoDigests", []) or [])
            if not matches:
                changed.append(f"container:{name}:image_digest")
        except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, subprocess.SubprocessError):
            changed.append(f"container:{name}:inspect_failed")
    try:
        response = ping(config["runner_socket"], "health.ping", {}, timeout=5)
        health = daemon_client.result(response)
        if not isinstance(health, dict) or health.get("ok") is not True or health.get("fs_helper") != "ok":
            changed.append("container:runner:health")
    except (OSError, ValueError, KeyError, TypeError):
        changed.append("container:runner:unavailable")
    return sorted(set(changed))


def check(current: Path, hold_file: Path, alert_repo: str, alert_issue: int, *, gh_runner=None, container_config=None,
          docker_runner=None, ping_fn=None) -> dict:
    if not current.is_symlink():
        raise DeployError("current release is not a symlink")
    release = current.resolve(strict=True)
    changed = differences(release)
    if container_config is not None:
        changed = sorted(set(changed + check_containers(container_config, docker_runner=docker_runner, ping_fn=ping_fn)))
    if not changed:
        return {"status": "clean", "release": release.name, "differences": []}
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", alert_repo) or alert_issue < 1:
        raise DeployError("drift alert repository and positive Issue number are required")
    hold_file.parent.mkdir(parents=True, exist_ok=True)
    with Path(str(hold_file) + ".drift-check.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        hold_written, alert_needed = _hold(hold_file)
        if alert_needed:
            body = "cocoDB release drift detected; SA global dispatch hold is active.\n\nChanged paths:\n" + "\n".join(
                f"- {json.dumps(name, ensure_ascii=True)}" for name in changed)
            try:
                issue_tree.api(f"repos/{alert_repo}/issues/{alert_issue}/comments", "POST",
                               {"body": body}, runner=gh_runner)
            except RuntimeError as exc:
                raise DeployError("drift hold written but GitHub alert failed") from exc
            _mark_alert_sent(hold_file)
    return {"status": "drift", "release": release.name, "differences": changed,
            "hold_written": hold_written, "alert_sent": alert_needed}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current", type=Path, default=os.environ.get("COCODB_CURRENT"))
    parser.add_argument("--hold-file", type=Path, default=os.environ.get("COCODB_SA_HOLD_FILE"))
    parser.add_argument("--alert-repo", default=os.environ.get("COCODB_DRIFT_ALERT_REPO"))
    parser.add_argument("--alert-issue", type=int, default=os.environ.get("COCODB_DRIFT_ALERT_ISSUE"))
    parser.add_argument("--container-config", type=Path)
    args = parser.parse_args(argv)
    try:
        if not args.current or not args.hold_file or not args.alert_repo or not args.alert_issue:
            raise DeployError("current/hold-file/alert-repo/alert-issue are required")
        options = {}
        if args.container_config:
            options["container_config"] = json.loads(args.container_config.read_text(encoding="utf-8"))
        result = check(args.current, args.hold_file, args.alert_repo, args.alert_issue, **options)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0 if result["status"] == "clean" else 2
    except (DeployError, OSError, ValueError) as exc:
        print(f"cocodb-drift-check: {exc}", file=sys.stderr)
        return 1
