"""Secret maintenance never echoes inputs; snapshots survive a corruption drill."""
from contextlib import closing
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock
from argparse import Namespace

from bridge import core_admin as admin

ROOT = Path(__file__).resolve().parents[1]


class AdminTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.state = self.root / "state"
        self.state.mkdir()
        self.secrets = self.root / "secrets"
        self.out = self.root / "backups"

    def cli(self, *args, data=b""):
        return subprocess.run([sys.executable, str(ROOT / "bin/cocodb-core-admin"),
            "--state-dir", str(self.state), "--secrets-dir", str(self.secrets), *args],
            input=data, capture_output=True)

    def database(self, relative, value=42):
        target = self.state / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(target)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA user_version=7")
        conn.execute("CREATE TABLE data(value INTEGER)")
        conn.execute("INSERT INTO data VALUES (?)", (value,))
        conn.commit()
        return conn

    def test_import_all_types_and_status_without_echo(self):
        samples = {"hmac-key": b"private-hmac-value-123456789", "gh-hosts": b"github.com:\n  oauth_token: private-gh-value\n",
                   "proxy-env": b"API_KEY=private-proxy-value\n", "hapi-token": b"private-token-value\n"}
        for kind, data in samples.items():
            with self.subTest(kind=kind):
                result = self.cli("import-secret", kind, data=data)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn(data.strip(), result.stdout + result.stderr)
                metadata = json.loads(result.stdout)
                self.assertEqual(set(metadata), {"target", "bytes", "sha256_prefix"})
                self.assertEqual(metadata["sha256_prefix"], hashlib.sha256(data).hexdigest()[:8])
                target = self.secrets / admin.SECRET_TARGETS[kind]
                self.assertEqual(target.read_bytes(), data)
                self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o600)
        status = self.cli("secret-status")
        self.assertEqual(status.returncode, 0)
        for item in json.loads(status.stdout).values():
            self.assertTrue(item["exists"])
            self.assertTrue(item["mode_ok"])
            self.assertEqual(item["mode"], "0600")
        for data in samples.values():
            self.assertNotIn(data.strip(), status.stdout)

    def test_empty_oversized_and_bad_formats_refused(self):
        for kind, data in (("hmac-key", b""), ("hmac-key", b"x" * 65537), ("hmac-key", b"short"),
                           ("gh-hosts", b"invalid"), ("proxy-env", b"bad line"),
                           ("hapi-token", b"one\ntwo"), ("hapi-token", b" \n")):
            with self.subTest(kind=kind, size=len(data)):
                result = self.cli("import-secret", kind, data=data)
                self.assertEqual(result.returncode, 1)
        self.assertFalse(self.secrets.exists())

    def test_status_missing_and_wrong_mode(self):
        self.assertTrue(all(not item["exists"] for item in admin.secret_status(self.secrets).values()))
        admin.import_secret(self.secrets, "hmac-key", b"a" * 16)
        (self.secrets / "hmac.key").chmod(0o644)
        self.assertFalse(admin.secret_status(self.secrets)["hmac.key"]["mode_ok"])

    def test_rotate_preserves_previous_and_generate(self):
        old, new = b"old-key-" * 4, b"new-key-" * 4
        admin.import_secret(self.secrets, "hmac-key", old)
        result = self.cli("rotate-hmac", data=new)
        self.assertEqual(result.returncode, 0)
        self.assertNotIn(new, result.stdout)
        self.assertNotIn(old, result.stdout)
        self.assertEqual(json.loads(result.stdout)["previous_sha256_prefix"], admin._sha(old))
        self.assertEqual((self.secrets / "hmac.key.prev").read_bytes(), old)
        self.assertEqual((self.secrets / "hmac.key").read_bytes(), new)
        result = self.cli("rotate-hmac", "--generate")
        self.assertEqual(result.returncode, 0)
        self.assertEqual((self.secrets / "hmac.key.prev").read_bytes(), new)
        self.assertEqual(len((self.secrets / "hmac.key").read_bytes()), 32)
        for relative in ("hmac.key", "hmac.key.prev"):
            self.assertEqual(stat.S_IMODE((self.secrets / relative).stat().st_mode), 0o600)

    def test_secret_symlink_root_and_target_rejected(self):
        elsewhere = self.root / "elsewhere"
        elsewhere.mkdir()
        self.secrets.symlink_to(elsewhere, target_is_directory=True)
        self.assertEqual(self.cli("import-secret", "hmac-key", data=b"a" * 32).returncode, 1)
        self.secrets.unlink()
        self.secrets.mkdir()
        target = elsewhere / "key"
        target.write_bytes(b"original")
        (self.secrets / "hmac.key").symlink_to(target)
        self.assertEqual(self.cli("import-secret", "hmac-key", data=b"a" * 32).returncode, 1)
        self.assertEqual(target.read_bytes(), b"original")

    def test_online_backup_corrupt_restore_drill_and_separate_secrets(self):
        writers = [self.database(relative) for relative in ("journal/journal.sqlite", "sa-state/orchestrator.sqlite")]
        for conn in writers:
            self.addCleanup(conn.close)
        (self.state / "sa-hold.json").write_text('{"held_threads": ["x"]}')
        admin.import_secret(self.secrets, "hmac-key", b"private-value" * 3)
        result = admin.backup(self.state, self.secrets, self.out, True)
        for filename in result.values():
            self.assertEqual(stat.S_IMODE(Path(filename).stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.out.stat().st_mode), 0o700)
        with tarfile.open(result["state_archive"]) as archive:
            self.assertEqual(set(archive.getnames()), {"journal/journal.sqlite", "sa-state/orchestrator.sqlite", "sa-hold.json"})
        with tarfile.open(result["secrets_archive"]) as archive:
            self.assertEqual(archive.getnames(), ["hmac.key"])
        # Stop writers before deliberately corrupting and restoring their files.
        for conn in writers:
            conn.close()
        for relative in ("journal/journal.sqlite", "sa-state/orchestrator.sqlite"):
            (self.state / relative).write_bytes(b"corrupt")
        (self.state / "sa-hold.json").write_text("corrupt")
        restored = admin.restore(self.state, result["state_archive"])
        self.assertEqual(set(restored["user_versions"].values()), {7})
        for relative in ("journal/journal.sqlite", "sa-state/orchestrator.sqlite"):
            with closing(sqlite3.connect(self.state / relative)) as conn:
                self.assertEqual(conn.execute("SELECT value FROM data").fetchone(), (42,))
        self.assertEqual(json.loads((self.state / "sa-hold.json").read_text()), {"held_threads": ["x"]})

    def test_legacy_journal_snapshot(self):
        with closing(self.database("journal.sqlite")):
            result = admin.backup(self.state, self.secrets, self.out)
        self.assertEqual(set(result), {"state_archive"})
        with tarfile.open(result["state_archive"]) as archive:
            self.assertEqual(archive.getnames(), ["journal.sqlite"])

    def archive(self, entries):
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode="w:gz") as archive:
            for info, content in entries:
                info.size = len(content)
                archive.addfile(info, io.BytesIO(content))
        output.seek(0)
        return output

    def test_archive_traversal_links_devices_and_unexpected_files_rejected(self):
        for name, kind in (("../escape", tarfile.REGTYPE), ("/absolute", tarfile.REGTYPE),
                           ("journal/../../escape", tarfile.REGTYPE), ("journal.sqlite", tarfile.SYMTYPE),
                           ("journal.sqlite", tarfile.LNKTYPE), ("journal.sqlite", tarfile.CHRTYPE),
                           ("hmac.key", tarfile.REGTYPE)):
            info = tarfile.TarInfo(name)
            info.type, info.linkname = kind, "outside"
            with self.subTest(name=name, kind=kind), self.assertRaises(ValueError):
                admin.restore(self.state, self.archive([(info, b"")]))
        self.assertEqual(list(self.state.iterdir()), [])

    def test_all_sqlite_checks_finish_before_any_replacement(self):
        (self.state / "sa-hold.json").write_bytes(b"original")
        bundle = self.archive([(tarfile.TarInfo("sa-hold.json"), b"replacement"),
                               (tarfile.TarInfo("journal.sqlite"), b"not sqlite")])
        with self.assertRaises(sqlite3.Error):
            admin.restore(self.state, bundle)
        self.assertEqual((self.state / "sa-hold.json").read_bytes(), b"original")
        self.assertFalse((self.state / "journal.sqlite").exists())

    def test_compressed_oversized_hold_rejected_before_extraction(self):
        hold = self.state / "sa-hold.json"
        hold.write_bytes(b"original")
        bundle = self.archive([(tarfile.TarInfo("sa-hold.json"), b"x" * (5 * 1024 * 1024))])
        self.assertLess(len(bundle.getvalue()), 16 * 1024)
        with mock.patch.object(tarfile.TarFile, "extractfile") as extract, \
             self.assertRaisesRegex(admin.AdminError, "^archive_too_large$"):
            admin.restore(self.state, bundle)
        extract.assert_not_called()
        self.assertEqual(hold.read_bytes(), b"original")
        self.assertEqual(list(self.state.iterdir()), [hold])

    def test_declared_sqlite_and_total_size_limits(self):
        cases = [({"MAX_SQLITE_FILE": 8}, [("journal/journal.sqlite", b"x" * 9)]),
                 ({"MAX_ARCHIVE_TOTAL": 10}, [("sa-hold.json", b"x" * 6),
                                             ("journal.sqlite", b"x" * 6)])]
        for limits, entries in cases:
            with self.subTest(limits=limits), mock.patch.multiple(admin, **limits), \
                 self.assertRaisesRegex(admin.AdminError, "^archive_too_large$"):
                admin.restore(self.state, self.archive([(tarfile.TarInfo(name), data) for name, data in entries]))
            self.assertEqual(list(self.state.iterdir()), [])

    def test_streamed_sizes_cannot_bypass_declared_sizes(self):
        cases = [({"MAX_STATE_FILE": 8}, [("sa-hold.json", b"x" * 9)]),
                 ({"MAX_SQLITE_FILE": 8}, [("sa-state/orchestrator.sqlite", b"x" * 9)]),
                 ({"MAX_ARCHIVE_TOTAL": 10}, [("sa-hold.json", b"x" * 6),
                                             ("journal.sqlite", b"x" * 6)])]
        for limits, entries in cases:
            bundle = mock.MagicMock()
            bundle.__enter__.return_value = bundle
            bundle.__iter__.return_value = iter([tarfile.TarInfo(name) for name, _ in entries])
            bundle.extractfile.side_effect = [io.BytesIO(data) for _, data in entries]
            with self.subTest(limits=limits), mock.patch.multiple(admin, **limits), \
                 mock.patch.object(admin.tarfile, "open", return_value=bundle), \
                 self.assertRaisesRegex(admin.AdminError, "^archive_too_large$"):
                admin.restore(self.state, io.BytesIO())
            self.assertEqual(list(self.state.iterdir()), [])

    def container_restore(self, *, mount_type="volume", running=True, restore_code=0, fallback_image=False):
        archive = self.root / "restore.tar.gz"
        archive.write_bytes(b"archive bytes")
        args = Namespace(container="cocodb-core", command="restore", archive=str(archive))
        source = "cocodb-state" if mount_type == "volume" else "/srv/cocodb/state"
        info = {"Config": {"Image": "cocodb-core:test"}, "Image": "sha256:fallback",
                "State": {"Running": running},
                "Mounts": [{"Destination": "/var/lib/cocodb", "Type": mount_type,
                            "Name": source if mount_type == "volume" else "",
                            "Source": source if mount_type == "bind" else "/ignored/volume/path"}]}
        if fallback_image:
            info["Config"] = {}
        calls = []
        def runner(argv, **kwargs):
            calls.append(argv)
            if argv[1] == "inspect":
                return subprocess.CompletedProcess(argv, 0, json.dumps([info]).encode())
            if argv[1] == "run":
                self.assertEqual(kwargs["stdin"].read(), b"archive bytes")
                return subprocess.CompletedProcess(argv, restore_code, b'{}\n')
            return subprocess.CompletedProcess(argv, 0, b"")
        stdout = io.TextIOWrapper(io.BytesIO())
        with mock.patch.object(admin.subprocess, "run", side_effect=runner), mock.patch.object(sys, "stdout", stdout):
            if restore_code:
                with self.assertRaisesRegex(admin.Error, "container restore failed; container left stopped"):
                    admin.container_main(args)
            else:
                self.assertEqual(admin.container_main(args), 0)
        return calls, source, info.get("Config", {}).get("Image") or info["Image"]

    def test_container_restore_inspect_stop_isolated_run_start(self):
        for mount_type, fallback in (("volume", False), ("bind", True)):
            with self.subTest(mount_type=mount_type):
                calls, source, image = self.container_restore(mount_type=mount_type, fallback_image=fallback)
                self.assertEqual(calls, [
                    ["docker", "inspect", "cocodb-core"], ["docker", "stop", "cocodb-core"],
                    ["docker", "run", "--rm", "-i", "--user", "1000:1000", "--network=none",
                     "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
                     "--tmpfs", "/tmp:rw,noexec,nosuid,size=64m", "-v", source + ":/var/lib/cocodb",
                     "--entrypoint", "/usr/local/bin/python3", image, "/opt/cocodb/bin/cocodb-core-admin",
                     "--state-dir", "/var/lib/cocodb", "restore", "--archive", "-"],
                    ["docker", "start", "cocodb-core"]])

    def test_container_restore_failure_does_not_restart(self):
        calls, _, _ = self.container_restore(restore_code=1)
        self.assertEqual([call[1] for call in calls], ["inspect", "stop", "run"])

    def test_container_restore_keeps_initially_stopped_container_stopped(self):
        calls, _, _ = self.container_restore(running=False)
        self.assertEqual([call[1] for call in calls], ["inspect", "run"])

    def test_container_restore_missing_mount_rejected_before_stop(self):
        info = {"Config": {"Image": "cocodb-core:test"}, "State": {"Running": True}, "Mounts": []}
        args = Namespace(container="cocodb-core", command="restore", archive="unused")
        with mock.patch.object(admin.subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 0, json.dumps([info]).encode())) as runner, \
             self.assertRaisesRegex(admin.Error, "/var/lib/cocodb mount"):
            admin.container_main(args)
        self.assertEqual([call.args[0] for call in runner.call_args_list], [["docker", "inspect", "cocodb-core"]])

    def test_container_secret_transport_is_stdin_only(self):
        data = b"private-key-value-123456789"
        args = Namespace(container="cocodb-core", state_dir=self.state, secrets_dir=self.secrets,
                         command="import-secret", kind="hmac-key")
        stdin = io.TextIOWrapper(io.BytesIO(data))
        stdout = io.TextIOWrapper(io.BytesIO())
        with mock.patch.object(sys, "stdin", stdin), mock.patch.object(sys, "stdout", stdout), \
             mock.patch.object(admin.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, b'{}\n')) as run:
            self.assertEqual(admin.container_main(args), 0)
        argv = run.call_args.args[0]
        self.assertEqual(argv[:7], ["docker", "exec", "-i", "--user", "1000:1000", "cocodb-core", "/usr/local/bin/python3"])
        self.assertNotIn(data.decode(), " ".join(argv))
        self.assertEqual(run.call_args.kwargs["input"], data)
        self.assertNotIn(data.decode(), str(run.call_args.kwargs["env"]))

    def test_container_backup_restore_stream_and_secret_commands(self):
        fake_bin = self.root / "fake-bin"
        fake_bin.mkdir()
        remote_tmp = self.root / "remote-tmp"
        remote_tmp.mkdir()
        docker = fake_bin / "docker"
        docker.write_text("#!" + sys.executable + "\n" +
            "import json, os, sys\n" +
            "if sys.argv[1] == 'inspect':\n" +
            "    print(json.dumps([{'Config': {'Image': 'test-image'}, 'State': {'Running': True},\n" +
            "        'Mounts': [{'Destination': '/var/lib/cocodb', 'Type': 'volume', 'Name': 'test-state'}]}]))\n" +
            "    sys.exit(0)\n" +
            "if sys.argv[1] in ('stop', 'start'): sys.exit(0)\n" +
            "assert sys.argv[1] in ('exec', 'run')\n" +
            "args = sys.argv[sys.argv.index('/opt/cocodb/bin/cocodb-core-admin') + 1:]\n" +
            "if sys.argv[1] == 'run': args[args.index('--state-dir') + 1] = " + repr(str(self.state)) + "\n" +
            "if '--out' in args: args[args.index('--out') + 1] = " + repr(str(remote_tmp)) + "\n" +
            "os.execv(sys.executable, [sys.executable, " + repr(str(ROOT / "bin/cocodb-core-admin")) + ", *args])\n")
        docker.chmod(0o755)
        env = {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"]}
        def run(*command, data=b""):
            return subprocess.run([sys.executable, str(ROOT / "bin/cocodb-core-admin"),
                "--container", "cocodb-core", "--state-dir", str(self.state),
                "--secrets-dir", str(self.secrets), *command], input=data, capture_output=True, env=env)
        key = b"container-private-key-12345678"
        imported = run("import-secret", "hmac-key", data=key)
        self.assertEqual(imported.returncode, 0, imported.stderr)
        self.assertNotIn(key, imported.stdout + imported.stderr)
        self.assertEqual(run("secret-status").returncode, 0)
        conn = self.database("journal.sqlite", 73)
        saved = run("backup", "--out", str(self.out), "--include-secrets")
        self.assertEqual(saved.returncode, 0, saved.stderr)
        paths = json.loads(saved.stdout)
        self.assertEqual(set(paths), {"state_archive", "secrets_archive"})
        self.assertTrue(all(Path(path).is_file() for path in paths.values()))
        self.assertEqual(list(remote_tmp.iterdir()), [])
        conn.close()
        (self.state / "journal.sqlite").write_bytes(b"corrupt")
        restored = run("restore", "--archive", paths["state_archive"])
        self.assertEqual(restored.returncode, 0, restored.stderr)
        with closing(sqlite3.connect(self.state / "journal.sqlite")) as restored_db:
            self.assertEqual(restored_db.execute("SELECT value FROM data").fetchone(), (73,))
        self.assertEqual(run("rotate-hmac", "--generate").returncode, 0)
