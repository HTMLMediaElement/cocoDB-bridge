"""Negative control: failed build leaves only a run-owned dangling image."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]

FAKE_DOCKER = r'''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

statefile = Path(os.environ["FIXTURE_DOCKER_STATE"])
state = json.loads(statefile.read_text())
args = sys.argv[1:]
def save():
    statefile.write_text(json.dumps(state))
if args[0] == "build":
    state["run_label"] = args[args.index("--label") + 1].split("=", 1)[1]
    state["owned"] = True
    save()
    sys.exit(17)  # failure after creating an untagged, labelled image
if args[:2] == ["container", "inspect"]:
    sys.exit(1)
if args[:2] == ["image", "inspect"]:
    if args[-1] == "owned-dangling" and state["owned"]:
        print(state["run_label"])
        sys.exit(0)
    sys.exit(1)
if args[:2] == ["image", "rm"]:
    if args[-1] != "owned-dangling" or not state["owned"]:
        state["unexpected_removal"] = args[-1]
        save()
        sys.exit(99)
    state["owned"] = False
    save()
    sys.exit(0)
if args[0] == "images":
    assert "-a" in args
    assert args[args.index("--filter") + 1] == "label=cocodb_run=" + state["run_label"]
    if state["owned"]:
        print("owned-dangling")
    sys.exit(0)
if args[:2] == ["ps", "-a"]:
    sys.exit(0)
sys.exit(99)
'''


class CleanupFailureTest(unittest.TestCase):
    def test_failed_build_removes_only_exact_label_dangling_image(self):
        with tempfile.TemporaryDirectory(prefix="cocodb-docker-cleanup-") as tmp:
            directory = Path(tmp)
            state = directory / "state.json"
            state.write_text(json.dumps({"owned": False, "unrelated": True}))
            docker = directory / "docker"
            docker.write_text(FAKE_DOCKER)
            docker.chmod(0o700)
            # A synthetic docker interface: no Docker daemon or production.
            env = {"PATH": str(directory) + os.pathsep + os.defpath,
                   "FIXTURE_DOCKER_STATE": str(state), "V2_SRC": str(ROOT)}
            run = subprocess.run(["bash", str(ROOT / "docker/test/run-tests.sh"), "--smoke"],
                                 cwd=ROOT, env=env, text=True, capture_output=True)
            self.assertEqual(run.returncode, 17, run.stdout + run.stderr)
            observed = json.loads(state.read_text())
            self.assertFalse(observed["owned"])
            self.assertTrue(observed["unrelated"])
            self.assertNotIn("unexpected_removal", observed)
            self.assertIn("(empty)", run.stdout)


if __name__ == "__main__":
    unittest.main()
