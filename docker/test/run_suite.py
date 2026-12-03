"""Assemble the test-only v2 workspace inside the disposable container."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ("core", "fixture"):
        raise SystemExit("Expected core or fixture mode")
    core = sys.argv[1] == "core"
    with TemporaryDirectory(prefix="cocodb-v2-") as scratch:
        workspace = Path(scratch)
        v2 = workspace / "v2"
        if core:
            # No writes to either source worktree. The current slice supplies
            # advisor even if the core worktree also contains an advisor tree.
            shutil.copytree("/input/core", v2, symlinks=True,
                            ignore=shutil.ignore_patterns("advisor", "__pycache__", "*.pyc"))
            bridge_input = Path("/input/bridge")
            if bridge_input.is_dir():
                shutil.copytree(bridge_input, workspace / "bridge", symlinks=True,
                                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            print("2B integration: core source mounted read-only; running core and advisor unit suites")
        else:
            v2.mkdir()
            print("2B integration PENDING (fixture only; no core tests)")
        shutil.copytree("/input/advisor", v2 / "advisor", symlinks=True,
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        home = workspace / "home"
        home.mkdir()
        env = dict(os.environ, PYTHONPATH=str(workspace), HOME=str(home))

        def run(*args):
            print("+ python3", *args, flush=True)
            subprocess.run([sys.executable, *args], cwd=workspace, env=env, check=True)

        run("-m", "unittest", "discover", "-s", "v2/advisor/tests", "-v")
        if core:
            run("-m", "unittest", "discover", "-s", "v2/tests", "-v")
        run("/test/fixtures/canary.py", sys.argv[1])
        print("Disposable v2 test run: PASS")


if __name__ == "__main__":
    main()
