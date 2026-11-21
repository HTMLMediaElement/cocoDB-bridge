"""Container runtime/image health checks augment the existing release seal."""
import io
import json
import subprocess
import unittest
from unittest import mock
from contextlib import redirect_stdout

from bridge import drift
from bridge.deploy import DeployError

DIGEST = "sha256:" + "a" * 64
OTHER = "sha256:" + "b" * 64


class ContainerDriftTests(unittest.TestCase):
    def setUp(self):
        self.config = {"containers": {name: {"image_digest": DIGEST} for name in ("cocodb-core", "cocodb-fs-helper")},
                       "runner_socket": "/run/cocodb/runner/runner.sock"}
        self.info = {name: {"Image": DIGEST, "State": {"Running": True, "Health": {"Status": "healthy"}}}
                     for name in self.config["containers"]}
        self.health = {"status": "ok", "result": {"ok": True, "fs_helper": "ok"}}
        self.calls = []

    def runner(self, argv, **kwargs):
        self.calls.append(argv)
        if argv[1:3] == ["image", "inspect"]:
            output = [{"RepoDigests": ["local/cocodb@" + DIGEST]}]
        else:
            output = [self.info[argv[-1]]]
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(output))

    def check(self):
        return drift.check_containers(self.config, docker_runner=self.runner,
                                      ping_fn=lambda *args, **kwargs: self.health)

    def test_clean_health_and_digest(self):
        self.assertEqual(self.check(), [])
        self.assertEqual(len(self.calls), 2)

    def test_stopped_and_unhealthy(self):
        self.info["cocodb-core"]["State"]["Running"] = False
        self.info["cocodb-fs-helper"]["State"]["Health"]["Status"] = "starting"
        self.assertEqual(self.check(), ["container:cocodb-core:not_running", "container:cocodb-fs-helper:unhealthy"])

    def test_health_status_optional(self):
        del self.info["cocodb-core"]["State"]["Health"]
        self.assertEqual(self.check(), [])

    def test_pinned_repository_digest_resolved_from_running_image_id(self):
        self.info["cocodb-core"]["Image"] = OTHER
        self.assertEqual(self.check(), [])
        self.assertIn(["docker", "image", "inspect", OTHER], self.calls)

    def test_digest_mismatch(self):
        self.info["cocodb-core"]["Image"] = "invalid-image"
        self.assertIn("container:cocodb-core:image_digest", self.check())

    def test_runner_and_helper_health_degradation(self):
        for health in ({"ok": False, "fs_helper": "ok"}, {"ok": True, "fs_helper": "unavailable"},
                       {"ok": True, "fs_helper": "unconfigured"}):
            self.health["result"] = health
            self.assertEqual(self.check(), ["container:runner:health"])

    def test_docker_and_socket_unavailable_are_drift(self):
        def unavailable(*args, **kwargs):
            raise OSError("offline")
        result = drift.check_containers(self.config, docker_runner=unavailable, ping_fn=unavailable)
        self.assertEqual(result, ["container:cocodb-core:inspect_failed", "container:cocodb-fs-helper:inspect_failed", "container:runner:unavailable"])

    def test_invalid_digest_is_rejected(self):
        self.config["containers"]["cocodb-core"]["image_digest"] = "latest"
        with self.assertRaises(DeployError):
            self.check()

    def test_invalid_runner_socket_is_rejected_before_runtime_checks(self):
        configs = [None, [], {}, {"containers": self.config["containers"]}]
        configs += [{**self.config, "runner_socket": value} for value in (None, "", " \t", 123, False, [])]
        for config in configs:
            with self.subTest(config=config), mock.patch.object(drift.subprocess, "run") as runner, \
                 self.assertRaisesRegex(DeployError, "^invalid container config: runner_socket required$"):
                drift.check_containers(config, docker_runner=runner, ping_fn=mock.Mock())
            runner.assert_not_called()

    def test_list_configuration(self):
        self.config["containers"] = [{"name": name, "image_digest": DIGEST} for name in self.info]
        self.assertEqual(self.check(), [])

    def test_container_drift_uses_existing_hold_and_alert(self):
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            release = root / "release"
            release.mkdir()
            current = root / "current"
            current.symlink_to(release)
            hold = root / "sa-hold.json"
            self.health["result"]["fs_helper"] = "unavailable"
            with mock.patch.object(drift, "differences", return_value=[]), \
                 mock.patch.object(drift.issue_tree, "api", return_value={}) as alert:
                result = drift.check(current, hold, "org/repo", 1, container_config=self.config,
                                     docker_runner=self.runner, ping_fn=lambda *args, **kwargs: self.health)
            self.assertEqual(result["status"], "drift")
            self.assertEqual(json.loads(hold.read_text())["global_hold"], {"held": True, "reason": "drift"})
            self.assertIn("container:runner:health", alert.call_args.args[2]["body"])

    def test_cli_container_configuration_is_optional_and_additive(self):
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory() as temporary:
            config = Path(temporary) / "containers.json"
            config.write_text(json.dumps(self.config))
            with mock.patch.object(drift, "check", return_value={"status": "clean"}) as check, redirect_stdout(io.StringIO()):
                self.assertEqual(drift.main(["--current", "current", "--hold-file", "hold", "--alert-repo", "org/repo",
                    "--alert-issue", "1", "--container-config", str(config)]), 0)
            self.assertEqual(check.call_args.kwargs["container_config"], self.config)


class ContainerHealthcheckTests(unittest.TestCase):
    def test_healthcheck_uses_helper_protocol_and_sa_listener(self):
        from pathlib import Path
        import runpy
        from bridge import daemon_client
        healthcheck = Path(__file__).resolve().parents[1] / "deploy/containers/cocodb-core-healthcheck.py"
        health = {"status": "ok", "result": {"ok": True, "fs_helper": "ok"}}
        helper = mock.MagicMock()
        helper.__enter__.return_value = helper
        helper.makefile.return_value.__enter__.return_value.readline.return_value = b'{"status":"ok","result":{"ok":true}}\n'
        with mock.patch.dict("os.environ", {"COCODB_RUNNER_BROKER_SOCKET": "/runner.sock", "COCODB_FS_HELPER_SOCKET": "/helper.sock"}), \
             mock.patch.object(daemon_client, "send", return_value=health), \
             mock.patch("socket.socket", return_value=helper), \
             mock.patch("socket.create_connection") as listener:
            runpy.run_path(str(healthcheck))
        frame = json.loads(helper.sendall.call_args.args[0])
        self.assertEqual(frame, {"schema_version": "cocodb-fs-helper/v1", "action": "health.ping", "params": {}})
        listener.assert_called_once_with(("127.0.0.1", 33184), timeout=3)
