"""The periodic residue sweep only reports: it never prunes, removes or unlocks."""

import json
import os
import shlex
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from bridge import worktree_residue_scan as scanner

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "bin/cocodb-residue-scan"


def git(cwd, *args):
    return subprocess.run(["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t",
                           "-C", str(cwd), *args], check=True, capture_output=True,
                          env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"}).stdout


def snapshot(root):
    """Compare the complete directory structure, modes, mtimes and file bytes."""
    result = {}
    for path in [root, *sorted(root.rglob("*"))]:
        info = path.lstat()
        if stat.S_ISLNK(info.st_mode):
            content = os.readlink(path)
        elif stat.S_ISREG(info.st_mode):
            content = path.read_bytes()
        else:
            content = None
        result[str(path.relative_to(root))] = (info.st_mode, info.st_mtime_ns, content)
    return result


class ResidueScanTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.root = self.base / "ws"
        self.repo = self.root / "repo"
        self.repo.mkdir(parents=True)
        git(self.repo, "init", "-q")
        (self.repo / "f").write_text("a\n")
        (self.repo / ".gitignore").write_text("ignored/\n*.bin\n")
        git(self.repo, "add", "f", ".gitignore")
        git(self.repo, "commit", "-qm", "init")
        git(self.repo, "branch", "-M", "main")
        self.config = self.base / "config.json"
        self.report = self.base / "out" / "report.json"

    def checkout(self, name, repo=None):
        path = self.root / name
        git(repo or self.repo, "worktree", "add", "-q", "--detach", str(path))
        return path

    def scan(self, *extra, **config):
        cfg = {"roots": {"worktrees": str(self.root)}, "nested_depth": 0,
               "thresholds": {"max_share": 0, "child_gb": 0}, **config}
        self.config.write_text(json.dumps(cfg))
        proc = subprocess.run([sys.executable, "-B", str(SCRIPT), "--config", str(self.config), *extra],
                              capture_output=True, text=True, timeout=60)
        self.assertTrue(proc.stdout, proc.stderr)
        return proc.returncode, json.loads(proc.stdout), proc.stderr

    def test_sweep_reports_gone_dirty_and_missing_admin_without_touching_them(self):
        self.checkout("wt-good")
        dirty = self.checkout("wt-dirty")
        (dirty / "f").write_text("b\n")
        gone = self.checkout("wt-gone")
        git(self.repo, "worktree", "lock", str(gone))
        gone.rename(self.root / "moved-away")
        missing = self.root / "wt-noadmin"
        missing.mkdir()
        (missing / ".git").write_text("gitdir: /nonexistent/admin\n")
        before = git(self.repo, "worktree", "list", "--porcelain")

        code, doc, _ = self.scan()

        entry = doc["roots"]["worktrees"]
        self.assertEqual((code, doc["status"]), (2, "soft"))
        self.assertEqual([Path(g["worktree"]).name for g in entry["gone"]], ["wt-gone"])
        self.assertTrue(entry["gone"][0]["locked"])
        self.assertEqual([Path(p).name for p in entry["gitdir_missing"]], ["wt-noadmin"])
        self.assertEqual([(Path(r["path"]).name, r["dirty"]) for r in entry["registered"]],
                         [("wt-dirty", 1)])
        self.assertTrue(entry["registered"][0]["merged"])
        self.assertEqual(git(self.repo, "worktree", "list", "--porcelain"), before)
        self.assertTrue((self.root / "moved-away" / "f").is_file())
        self.assertTrue((self.root / "wt-noadmin" / ".git").is_file())

    def test_relative_gitdir_pointer_is_not_a_missing_admin(self):
        checkout = self.checkout("relative")
        dotgit = checkout / ".git"
        admin = Path(dotgit.read_text().split("gitdir: ", 1)[1].strip())
        dotgit.write_text(f"gitdir: {os.path.relpath(admin, checkout)}\n")
        code, doc, _ = self.scan()
        self.assertEqual(code, 0)
        entry = doc["roots"]["worktrees"]
        self.assertEqual(entry["gitdir_missing"], [])
        self.assertEqual({Path(w["path"]).name for w in entry["worktrees"]}, {"repo", "relative"})

    def test_thresholds_map_to_exit_codes_and_notify_only_on_alert(self):
        (self.root / "child-a").mkdir()
        (self.root / "child-a" / "blob.bin").write_bytes(b"\0" * 1_000_000)
        marker = self.base / "notified"
        notify = f"touch {shlex.quote(str(marker))}"

        code, doc, _ = self.scan("--hard-gb", "100", "--soft-gb", "100", "--notify-cmd", notify)
        self.assertEqual((code, doc["status"], doc["notify"]), (0, "clean", ""))
        self.assertFalse(marker.exists())

        code, doc, _ = self.scan("--hard-gb", "0.000001")
        self.assertEqual((code, doc["status"]), (3, "hard"))
        self.assertEqual(doc["alert_counts"]["hard_budget"], 1)

        code, doc, _ = self.scan("--child-gb", "0.000001", "--soft-gb", "100",
                                 "--hard-gb", "100", "--notify-cmd", notify)
        self.assertEqual(code, 2)
        self.assertTrue(marker.exists())
        self.assertIn("over share/child threshold", doc["flags"][0])

    def test_nested_checkouts_are_reported_by_who_registers_them(self):
        task = self.root / "task-a"
        task.mkdir()
        self.checkout("task-a/linux")
        other = self.root / "other"
        git(self.base, "clone", "-q", str(self.repo), str(other))
        self.checkout("task-a/mesa", repo=other)
        git(self.base, "clone", "-q", str(other), str(task / "loose"))

        code, doc, _ = self.scan(nested_depth=1)
        nested = doc["roots"]["worktrees"]["nested"]
        self.assertEqual({Path(n["path"]).name: (n["registered"], Path(n["repo"]).name)
                          for n in nested},
                         {"linux": (True, "repo"), "mesa": (True, "other"), "loose": (True, "loose")})
        self.assertEqual(code, 0)
        self.assertNotIn("nested_unregistered", doc["alert_counts"])

        (task / "linux").rename(task / "moved-away")
        code, doc, _ = self.scan(nested_depth=1)
        self.assertEqual([Path(g["worktree"]).name for g in doc["roots"]["worktrees"]["gone"]], ["linux"])
        self.assertEqual(doc["alert_counts"]["nested_unregistered"], 1)
        self.assertTrue((task / "moved-away" / ".git").is_file())
        self.assertEqual(code, 2)

        (task / "moved-away").rename(task / "linux")
        self.repo.rename(self.root / "moved")
        code, doc, _ = self.scan(nested_depth=1)
        self.assertIn(str(task / "linux"), doc["roots"]["worktrees"]["gitdir_missing"])
        self.assertTrue((self.root / "moved" / ".git").is_dir())
        self.assertTrue((task / "linux" / ".git").is_file())

    def test_notify_receives_flags_on_stdin_and_report_is_written_atomically(self):
        (self.root / "big").mkdir()
        (self.root / "big" / "blob.bin").write_bytes(b"\0" * 1_000_000)
        seen = self.base / "flags.txt"
        code, doc, _ = self.scan("--child-gb", "0.000001",
                                 "--notify-cmd", f"cat > {shlex.quote(str(seen))}",
                                 "--output", str(self.report))
        self.assertEqual(code, 2)
        self.assertEqual(seen.read_text().splitlines(), doc["flags"])
        self.assertEqual(json.loads(self.report.read_text()), doc)
        self.assertIs(doc["readonly"], True)
        self.assertEqual((doc["status"], doc["notify"]), ("soft", ""))
        self.assertEqual([p.name for p in self.report.parent.iterdir()], ["report.json"])
        # The next clean run replaces the complete report, not appends to it.
        code, doc, _ = self.scan("--output", str(self.report))
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(self.report.read_text()), doc)
        self.assertEqual([p.name for p in self.report.parent.iterdir()], ["report.json"])

    def test_failed_notify_and_bad_config_are_errors(self):
        code, doc, err = self.scan("--child-gb", "0.000001", "--notify-cmd", "exit 7")
        self.assertEqual((code, doc["status"], doc["notify"]), (1, "error", "exit 7"))
        self.assertIn("notify failed", err)
        proc = subprocess.run([sys.executable, "-B", str(SCRIPT), "--config", str(self.base / "absent")],
                              capture_output=True, text=True)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(json.loads(proc.stdout)["status"], "error")

    def test_baseline_sessions_are_listed_with_age(self):
        session = self.root / "baselines" / ".sessions" / "b1"
        session.mkdir(parents=True)
        (session / "manifest.json").write_text(json.dumps({"created": "2026-01-01T00:00:00Z"}))
        code, doc, _ = self.scan(roots={"baseline_sessions": str(session.parent)})
        listed = doc["roots"]["baseline_sessions"]["baseline_sessions"]
        self.assertEqual(code, 0)
        self.assertEqual([(s["name"], s["created"]) for s in listed], [("b1", "2026-01-01T00:00:00Z")])
        self.assertGreaterEqual(listed[0]["age_days"], 0)
        code, doc, _ = self.scan("--session-age-days", "0.01", roots={"baseline_sessions": str(session.parent)})
        self.assertEqual(code, 2)
        self.assertEqual(doc["alert_counts"]["session_age"], 1)

    def test_ignored_bytes_alert_per_worktree_and_root(self):
        first = self.checkout("wt-first")
        second = self.checkout("wt-second")
        for path in (first, second):
            (path / "ignored").mkdir()
        payload = first / "ignored" / "payload\r\n.bin"
        payload.write_bytes(b"x" * 100)
        (second / "ignored" / "more.bin").write_bytes(b"y" * 60)
        # Hard links share capacity; don't count them twice in a checkout
        # or when aggregating the checkouts of a root.
        os.link(payload, first / "ignored" / "alias.bin")
        os.link(payload, second / "ignored" / "shared.bin")
        outside = self.base / "large"
        outside.write_bytes(b"x" * 10000)
        link = first / "ignored" / "outside-link"
        link.symlink_to(outside)
        link_bytes = link.lstat().st_size
        # Tracked files and ordinary untracked files aren't ignored capacity.
        (self.repo / "tracked.bin").write_bytes(b"z" * 1000)
        git(self.repo, "add", "-f", "tracked.bin")
        git(self.repo, "commit", "-qm", "tracked ignored name")
        (first / "untracked").write_bytes(b"z" * 1000)

        code, doc, _ = self.scan("--ignored-worktree-bytes", "90", "--ignored-root-bytes", "150")
        root = doc["roots"]["worktrees"]
        measured = {Path(w["path"]).name: w["ignored_bytes"] for w in root["worktrees"]}
        self.assertEqual(measured, {"repo": 0, "wt-first": 100 + link_bytes, "wt-second": 160})
        self.assertEqual(root["ignored_bytes"], 160 + link_bytes)
        self.assertTrue(root["ignored_complete"])
        self.assertEqual(code, 2)
        self.assertEqual(doc["alert_counts"]["ignored_worktree"], 2)
        self.assertEqual(doc["alert_counts"]["ignored_root"], 1)

        # Threshold equality isn't an "above threshold" alert.
        code, doc, _ = self.scan("--ignored-worktree-bytes", str(max(measured.values())),
                                 "--ignored-root-bytes", str(root["ignored_bytes"]))
        self.assertNotIn("ignored_worktree", doc["alert_counts"])
        self.assertNotIn("ignored_root", doc["alert_counts"])

    def test_ignored_measurement_stays_on_device_and_never_follows_links(self):
        root = self.root
        (root / "mount").mkdir()
        (root / "mount" / "big").write_bytes(b"x" * 1000)
        (root / "small").write_bytes(b"a" * 13)
        (root / "link").symlink_to(root / "mount", target_is_directory=True)
        original = Path.lstat

        def lstat(path):
            value = original(path)
            if path == root / "mount":
                return mock.Mock(st_mode=value.st_mode, st_dev=value.st_dev + 1, st_ino=value.st_ino)
            return value

        with mock.patch.object(Path, "lstat", lstat):
            size, _, complete = scanner.measure_paths(root, ["small", "mount/", "mount/big", "link/big"])
        self.assertEqual((size, complete), (13, True))

    def test_nested_discovery_includes_mounted_worktree_roots(self):
        wrapper = self.root / "managed" / "repo"
        wrapper.mkdir(parents=True)
        checkout = self.checkout("managed/repo/slot")
        original = Path.lstat

        def lstat(path):
            value = original(path)
            if path == checkout:
                return mock.Mock(st_mode=value.st_mode, st_dev=value.st_dev + 1)
            return value

        with mock.patch.object(Path, "lstat", lstat):
            self.assertEqual(scanner.nested_checkouts(wrapper.parent, 2, []), [checkout])

    def test_nested_noise_defaults_and_config_override(self):
        task = self.root / "task"
        (task / "subprojects").mkdir(parents=True)
        elsewhere = self.base / "elsewhere"
        elsewhere.mkdir()
        names = ["dtc", "meson", "keycodemapdb", "openclaw", "subprojects/vendor", "real"]
        for i, name in enumerate(names):
            old = elsewhere / str(i)
            git(self.repo, "worktree", "add", "-q", "--detach", str(old))
            old.rename(task / name)
        code, doc, _ = self.scan(nested_depth=2)
        nested = doc["roots"]["worktrees"]["nested"]
        self.assertEqual({Path(r["path"]).relative_to(task).as_posix() for r in nested if r["allowlisted"]},
                         set(names) - {"real"})
        self.assertEqual(doc["alert_counts"]["nested_unregistered"], 1)
        self.assertIn(str(task / "real"), next(a["message"] for a in doc["alerts"]
                                               if a["category"] == "nested_unregistered"))
        self.assertEqual(code, 2)
        _, doc, _ = self.scan(nested_depth=2, nested_allowlist=[])
        self.assertEqual(doc["alert_counts"]["nested_unregistered"], len(names))
        _, doc, _ = self.scan(nested_depth=2, nested_allowlist=["real", "subprojects/*"])
        self.assertEqual(doc["alert_counts"]["nested_unregistered"], 4)

    def baseline_script(self, *, legacy=False):
        script = self.base / "baseline_overlay.py"
        # Match both the count/sample VM_dev API and the full-list API. Assert
        # that the only CLI action requested is residue, with no mutation flag.
        script.write_text("""
import json, os, sys
from pathlib import Path
def tree_residue(root):
    return [p.name for p in sorted(root.glob('*.o'))]
if __name__ == '__main__':
    assert len(sys.argv) == 4 and sys.argv[1:3] == ['residue', '--host-root'], sys.argv
    assert os.environ['GIT_OPTIONAL_LOCKS'] == '0'
    paths = tree_residue(Path(sys.argv[3]))
    print(json.dumps({"residue": %s, "sample": paths[:15], "removed": 0}))
""" % ("len(paths)" if legacy else "paths"))
        return script

    def test_baseline_residue_list_and_legacy_truncation(self):
        for i in range(18):
            (self.repo / f"output-{i:02}.o").write_bytes(b"x" * 10)
        for legacy in (False, True):
            with self.subTest(legacy=legacy):
                script = self.baseline_script(legacy=legacy)
                code, doc, _ = self.scan("--residue-bytes", "175", source_trees=[str(self.repo)],
                                         baseline_script=str(script))
                result = doc["baseline_residue"][str(self.repo)]
                self.assertEqual(result["status"], "ok")
                self.assertEqual(result["residue_count"], 18)
                self.assertEqual(len(result["residue"]), 18)
                self.assertEqual(result["residue_bytes"], 180)
                self.assertEqual(doc["alert_counts"]["residue_bytes"], 1)
                self.assertEqual(code, 2)

    def test_missing_baseline_script_and_missing_roots_are_skipped(self):
        code, doc, _ = self.scan(roots={"present": str(self.root), "absent": str(self.base / "absent")},
                                 source_trees=[str(self.repo)], baseline_script=str(self.base / "missing.py"))
        self.assertEqual(code, 0)
        self.assertEqual(doc["roots"]["absent"]["status"], "skipped")
        result = doc["baseline_residue"][str(self.repo)]
        self.assertEqual((result["status"], result["reason"]), ("skipped", "baseline script missing"))

    def test_baseline_failure_does_not_report_false_clean(self):
        script = self.base / "failed.py"
        script.write_text("raise SystemExit(7)\n")
        code, doc, _ = self.scan(source_trees=[str(self.repo)], baseline_script=str(script))
        self.assertEqual((code, doc["status"]), (1, "error"))
        self.assertEqual(doc["baseline_residue"][str(self.repo)]["status"], "error")

    def test_explicit_registry_detects_gone_without_surviving_checkout(self):
        isolated = self.base / "isolated"
        isolated.mkdir()
        old = isolated / "wt"
        git(self.repo, "worktree", "add", "-q", "--detach", str(old))
        old.rename(self.base / "moved")
        code, doc, _ = self.scan(roots={"isolated": str(isolated)}, registry_repos=[str(self.repo)])
        self.assertEqual(code, 2)
        self.assertEqual([g["worktree"] for g in doc["roots"]["isolated"]["gone"]], [str(old)])
        isolated.rmdir()
        code, doc, _ = self.scan(roots={"isolated": str(isolated)}, registry_repos=[str(self.repo)])
        self.assertEqual(code, 2)
        self.assertEqual(doc["roots"]["isolated"]["status"], "skipped")
        self.assertEqual(doc["alert_counts"]["gone"], 1)

    def test_full_scan_is_byte_identical_including_registry_and_refs(self):
        checkout = self.checkout("wt-clean")
        (checkout / "ignored").mkdir()
        (checkout / "ignored" / "build.bin").write_bytes(b"ignored payload")
        (checkout / "f").write_text("dirty\n")
        for i in range(17):
            (checkout / f"build-{i}.o").write_text("residue\n")
        gone = self.checkout("wt-gone")
        git(self.repo, "worktree", "lock", str(gone))
        gone.rename(self.root / "moved-away")
        session = self.root / "sessions" / "b1"
        session.mkdir(parents=True)
        (session / "manifest.json").write_text('{"created":"2020-01-01T00:00:00Z"}')
        # A configured fsmonitor helper must not be run by a read-only status.
        marker = self.base / "fsmonitor-called"
        hook = self.base / "fsmonitor"
        hook.write_text(f"#!/bin/sh\ntouch {shlex.quote(str(marker))}\n")
        hook.chmod(0o755)
        git(self.repo, "config", "core.fsmonitor", str(hook))

        script = self.baseline_script(legacy=True)
        before_tree = snapshot(self.root)
        before_registry = git(self.repo, "worktree", "list", "--porcelain")
        before_refs = git(self.repo, "show-ref")
        code, doc, _ = self.scan("--output", str(self.report), "--ignored-worktree-bytes", "1",
                                 "--residue-bytes", "1", "--session-age-days", "1",
                                 roots={"worktrees": str(self.root), "baseline_sessions": str(session.parent)},
                                 source_trees=[str(checkout)], baseline_script=str(script), nested_depth=2)
        self.assertEqual(code, 2)
        self.assertIs(doc["readonly"], True)
        self.assertEqual(json.loads(self.report.read_text()), doc)
        self.assertTrue({"ignored_worktree", "residue_bytes", "session_age", "gone", "dirty"}
                        <= doc["alert_counts"].keys())
        self.assertEqual(git(self.repo, "worktree", "list", "--porcelain"), before_registry)
        self.assertEqual(git(self.repo, "show-ref"), before_refs)
        self.assertEqual(snapshot(self.root), before_tree)
        self.assertFalse(marker.exists())

    def test_output_cannot_overwrite_scan_tree_or_admin(self):
        before = snapshot(self.root)
        for target in (self.root / "report.json", self.repo / ".git" / "HEAD"):
            with self.subTest(target=target):
                code, doc, _ = self.scan("--output", str(target))
                self.assertEqual((code, doc["status"]), (1, "error"))
                self.assertEqual(snapshot(self.root), before)
        # The owning repo need not be in the configured root.
        checkout = self.checkout("wt")
        before = snapshot(self.root)
        code, doc, _ = self.scan("--output", str(self.repo / ".git" / "HEAD"),
                                 roots={"worktrees": str(checkout)})
        self.assertEqual((code, doc["status"]), (1, "error"))
        self.assertEqual(snapshot(self.root), before)
        # Discover an externally stored, bare Git registry as well.
        bare = self.base / "bare-admin"
        git(self.base, "clone", "--bare", str(self.repo), str(bare))
        checkout = self.base / "bare-checkout"
        git(bare, "worktree", "add", "-q", "--detach", str(checkout))
        before = snapshot(bare)
        code, doc, _ = self.scan("--output", str(bare / "HEAD"), roots={"worktrees": str(checkout)})
        self.assertEqual((code, doc["status"]), (1, "error"))
        self.assertEqual(snapshot(bare), before)

    def test_example_and_timer_templates(self):
        config = json.loads((REPO / "deploy/residue-scan.example.json").read_text())
        self.assertEqual(set(config["roots"]), {"task_worktrees", "task_build_roots", "worktrees",
                                              "baseline_sessions", "cocodb_worktrees",
                                              "cocodb_bridge_worktrees", "agentsdb_worktrees"})
        self.assertEqual(config["nested_allowlist"], scanner.DEFAULT_ALLOWLIST)
        for key in ("ignored_worktree_bytes", "ignored_root_bytes", "residue_bytes"):
            self.assertGreater(config["thresholds"][key], 0)
        service = (REPO / "deploy/systemd/cocodb-residue-scan.service.tmpl").read_text()
        timer = (REPO / "deploy/systemd/cocodb-residue-scan.timer.tmpl").read_text()
        for setting in ("Nice=19", "IOSchedulingClass=idle", "SuccessExitStatus=2 3",
                        "%h/.local/state/cocodb-residue-scan/last-scan.json"):
            self.assertIn(setting, service)
        self.assertIn("OnCalendar=*-*-* 05:20:00", timer)
        self.assertIn("RandomizedDelaySec=", timer)


if __name__ == "__main__":
    unittest.main()
