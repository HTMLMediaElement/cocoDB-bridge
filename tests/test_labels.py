import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import cli, issue_tree, journal, labels, message


def reply(value, code=0):
    return subprocess.CompletedProcess([], code, json.dumps(value), "")


class GitHub:
    """Offline gh stand-in: answers reads from fixtures and records every write."""

    def __init__(self, repo_labels=(), issues=None):
        self.repo_labels = list(repo_labels)
        self.issues = issues or {}
        self.writes = []
        self.reads = []

    def __call__(self, command, **kwargs):
        endpoint = command[2]
        if "--method" in command:
            self.writes.append((endpoint, json.loads(kwargs["input"])))
            return reply({"id": 900, "number": 8, "node_id": "N"} if endpoint.endswith("/issues")
                         else {})
        self.reads.append(endpoint)
        if "/labels?" in endpoint:
            return reply([[{"name": name} for name in self.repo_labels]])
        if "/issues?" in endpoint:
            return reply([[{"number": number, "title": item.get("title", ""),
                            "labels": [{"name": name} for name in item.get("labels", [])],
                            **({"pull_request": {}} if item.get("pr") else {})}
                           for number, item in self.issues.items()]])
        number = int(endpoint.rsplit("/", 1)[1])
        item = self.issues[number]
        return reply({"number": number, "title": item.get("title", ""),
                      "labels": [{"name": name} for name in item.get("labels", [])]})


class LabelSpecTests(unittest.TestCase):
    def test_project_is_the_nearest_named_workspace_segment(self):
        cases = {"/home/cclt/soft": "soft", "/home/cclt/dev/VM_dev": "VM_dev",
                 "/home/cclt/dev/VM_dev/qemu-xen/": "qemu-xen", "/home/cclt/ovpn": "ovpn",
                 "/home/cclt/soft/cocodb-worktrees/owner/8e1905f29fe261b15703887353af83e4": "soft",
                 "/home/cclt/dev/VM_dev/.worktrees/work/12": "VM_dev",
                 "/home/cclt": None, "/": None, "": None, None: None}
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.assertEqual(labels.project_of(path), expected)

    def test_branch_label_is_the_product_token(self):
        cases = {"amd-temp-vas-staging": "vas", "retained/cosdb-vas3-dom0-20261023": "vas3",
                 "releases/amd-vas-fairview-10.0": "vas", "auto-vas2.0": "vas2",
                 "triggerh/vas_qemu_recovery": "vas", "amd-temp-ecarx-staging": "ecarx",
                 "amd-temp-eap-staging": "eap", "vas3": "vas3",
                 # No known product: no branch label, so one-off branches add nothing.
                 "agent/github-label-spec-8e1905f29fe2": None, "canvas-fix": None,
                 "vast-cleanup": None, "": None}
        for name, expected in cases.items():
            with self.subTest(name=name):
                self.assertEqual(labels.branch_of(name), expected)

    def test_compose_prefixes_each_dimension_once_and_validates(self):
        self.assertEqual(labels.compose("/home/cclt/dev/VM_dev", "agent/vas3-multidisplay", "sa-dev"),
                         ["proj:VM_dev", "branch:vas3", "type:sa-dev"])
        self.assertEqual(labels.compose(), [])
        with self.assertRaisesRegex(ValueError, "unknown label type"):
            labels.compose(kind="bugfix")
        with self.assertRaisesRegex(ValueError, "longer than"):
            labels.compose("/srv/" + "x" * 60)
        self.assertEqual(labels.split("proj:VM_dev"), ("proj", "VM_dev"))
        self.assertEqual(labels.split("good first issue"), (None, "good first issue"))
        for bad in ("bug", "proj:", "team:sa", "proj:a b", 3):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                labels.check(bad)

    def test_synonyms_reuse_the_existing_spelling(self):
        for wanted, existing in (("proj:VM_dev", "proj:vm-dev"), ("proj:vmdev", "proj:VM_dev"),
                                 ("proj:QEMUXEN", "proj:qemu-xen"), ("type:Sa_Dev", "type:sa-dev")):
            with self.subTest(wanted=wanted):
                planned = labels.plan({1: [wanted]}, [existing])
                self.assertEqual(planned["creates"], [])
                self.assertEqual(planned["adds"], {1: [existing]})
                self.assertEqual(planned["conflicts"][0]["action"], "reused")

    def test_same_name_other_meaning_is_never_created(self):
        planned = labels.plan({1: ["proj:x"]}, ["proj-x"])
        self.assertEqual((planned["creates"], planned["adds"]), ([], {}))
        self.assertEqual(planned["conflicts"][0]["action"], "skipped")

    def test_plan_creates_once_and_skips_attached_labels(self):
        wanted = {2: ["proj:VM_dev", "branch:vas3"], 1: ["proj:vmdev", "type:sa-dev"]}
        planned = labels.plan(wanted, ["proj:OpenClaw", "branch:VAS3"], current={2: ["branch:VAS3"]})
        self.assertEqual(planned["creates"], ["proj:vmdev", "type:sa-dev"])
        self.assertEqual(planned["adds"], {1: ["proj:vmdev", "type:sa-dev"], 2: ["proj:vmdev"]})

    def test_child_inherits_parent_and_overrides_its_own_dimensions(self):
        inherited = labels.inherit(["proj:VM_dev", "branch:vas", "type:review", "bug"],
                                   ["branch:vas3", "type:sa-dev"])
        self.assertEqual(inherited, ["proj:VM_dev", "bug", "branch:vas3", "type:sa-dev"])

    def test_mapping_is_checked_before_any_read(self):
        self.assertEqual(labels.load_mapping('{"32": ["proj:VM_dev"], "33": []}'),
                         {32: ["proj:VM_dev"], 33: []})
        for text in ('["proj:x"]', '{"x": ["proj:a"]}', '{"1": ["bug"]}', '{"1": "proj:a"}', "{"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                labels.load_mapping(text)

    def test_brief_lists_mapping_creates_conflicts_and_stock_labels(self):
        issues = {32: {"title": "A|B", "labels": ["question"]}, 33: {"title": "C", "labels": []}}
        existing = ["proj:vm_dev", "question", "good first issue", "proj-soft"]
        desired = {32: ["proj:VM_dev", "type:review"], 33: ["proj:soft"]}
        stale = labels.stale_defaults(existing, ["question"])
        text = labels.brief(desired, existing, issues, stale)
        self.assertIn("| #32 A\\|B | `question` | `question` `proj:vm_dev` `type:review` |", text)
        self.assertIn("| #33 C | — | ~~`proj:soft`~~(skipped) |", text)
        self.assertIn("新建标签：`type:review`", text)
        self.assertIn("期望 `proj:VM_dev`，已有 `proj:vm_dev`（reused）", text)
        self.assertIn("期望 `proj:soft`，已有 `proj-soft`（skipped）", text)
        self.assertIn("待删 GitHub 默认标签（简报确认后另行删除，本工具不删除）：`good first issue`", text)
        # A partial read offers no deletion candidates.
        self.assertIn("本次只读取了部分 Issue", labels.brief(desired, existing, issues))

    def test_apply_creates_then_attaches_and_never_removes(self):
        gh = GitHub(["proj:VM_dev"])
        result = labels.apply("a/b", {7: ["proj:vmdev", "type:sa-dev"]}, gh.repo_labels, runner=gh)
        self.assertEqual(result["status"], "applied")
        self.assertEqual(gh.writes, [("repos/a/b/labels", {"name": "type:sa-dev", "color": "fbca04"}),
                                     ("repos/a/b/issues/7/labels",
                                      {"labels": ["proj:VM_dev", "type:sa-dev"]})])
        dry = labels.apply("a/b", {7: ["proj:soft"]}, [], runner=GitHub(), dry_run=True)
        self.assertEqual((dry["status"], dry["creates"]), ("dry-run", ["proj:soft"]))


class WorkItemInheritanceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "journal.sqlite"
        env = mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(self.root / "key"),
                                           "COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()

    def create(self, gh, own, key="child"):
        return issue_tree.create_work_item(self.path, "a/b", 7, key, "Child", "brief", "owner", gh,
                                           own_labels=own)

    def test_new_child_gets_parent_labels_plus_its_own(self):
        gh = GitHub(["proj:VM_dev", "type:review", "branch:vas"],
                    {7: {"labels": ["proj:VM_dev", "type:review"]}})
        result = self.create(gh, ["branch:VAS3", "type:sa-dev"])
        self.assertEqual(result["status"], "created")
        self.assertEqual(gh.writes[-1], ("repos/a/b/issues/8/labels",
                                         {"labels": ["proj:VM_dev", "branch:VAS3", "type:sa-dev"]}))
        self.assertEqual(result["labels"]["created"], ["branch:VAS3", "type:sa-dev"])
        # A completed create is not repeated, labels included.
        again = self.create(gh, ["type:sa-dev"])
        self.assertNotIn("labels", again)
        self.assertEqual(len(gh.writes), 5)

    def test_parent_only_inheritance_reads_no_repository_list(self):
        gh = GitHub(issues={7: {"labels": ["proj:soft"]}})
        result = self.create(gh, [])
        self.assertEqual(result["labels"]["attached"], {8: ["proj:soft"]})
        self.assertFalse(any("/labels?" in endpoint for endpoint in gh.reads))

    def test_label_failure_never_fails_the_created_child(self):
        def gh(command, **kwargs):
            if command[2] == "repos/a/b/issues/7":
                return reply({}, 1)
            return GitHub()(command, **kwargs)
        result = self.create(gh, ["type:sa-dev"])
        self.assertEqual(result["status"], "created")
        self.assertEqual(result["labels"], {"status": "failed", "error": "RuntimeError"})
        self.assertEqual(issue_tree.work_item_list(self.path, "a/b#7")[0]["issue_number"], 8)


class LabelsCommandTests(unittest.TestCase):
    def run_cli(self, *argv, env=None):
        # The suite may run inside an Owner session; its credential must not leak in.
        clean = {key: value for key, value in os.environ.items()
                 if not key.startswith("COCODB_OWNER_") and key != "COCODB_JOURNAL"}
        with mock.patch.dict(os.environ, {**clean, **(env or {})}, clear=True), \
             contextlib.redirect_stdout(io.StringIO()) as out, \
             contextlib.redirect_stderr(io.StringIO()) as err:
            try:
                code = cli.main(list(argv))
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue(), err.getvalue()

    def gh(self, gh):
        return mock.patch.object(issue_tree.subprocess, "run", gh)

    def test_plan_needs_no_journal_and_writes_nothing(self):
        gh = GitHub(["proj:vm_dev", "good first issue", "accessibility"],
                    {53: {"title": "TAG", "labels": []}})
        with self.gh(gh):
            code, out, _ = self.run_cli("labels", "plan", "--repo", "a/b", "--issue", "53",
                                        "--workspace", "/home/u/dev/VM_dev", "--branch",
                                        "amd-temp-vas-staging", "--type", "sa-dev")
        self.assertEqual(code, 0)
        planned = json.loads(out)
        self.assertEqual(planned["desired"], {"53": ["proj:VM_dev", "branch:vas", "type:sa-dev"]})
        self.assertEqual(planned["creates"], ["branch:vas", "type:sa-dev"])
        self.assertIsNone(planned["stale_defaults"])
        self.assertIn("| #53 TAG |", planned["brief"])
        with self.gh(gh):
            code, out, _ = self.run_cli("labels", "plan", "--repo", "a/b", "--state", "all")
        self.assertEqual((code, json.loads(out)["stale_defaults"]),
                         (0, ["accessibility", "good first issue"]))
        self.assertEqual(gh.writes, [])

    def test_mapping_plan_refuses_pull_requests_and_unknown_numbers(self):
        mapping = Path(tempfile.mkdtemp()) / "mapping.json"
        self.addCleanup(lambda: mapping.unlink(missing_ok=True))
        gh = GitHub([], {32: {"title": "A"}, 40: {"title": "PR", "pr": True}})
        mapping.write_text('{"32": ["proj:VM_dev"], "40": ["type:review"]}', encoding="utf-8")
        with self.gh(gh):
            code, _, err = self.run_cli("labels", "apply", "--repo", "a/b",
                                        "--mapping-file", str(mapping))
        self.assertEqual((code, gh.writes), (1, []))
        self.assertIn("no such Issue: 40", err)
        mapping.write_text('{"32": ["proj:VM_dev"]}', encoding="utf-8")
        with self.gh(gh):
            code, out, _ = self.run_cli("labels", "apply", "--repo", "a/b",
                                        "--mapping-file", str(mapping), "--dry-run")
        self.assertEqual((code, json.loads(out)["adds"], gh.writes), (0, {"32": ["proj:VM_dev"]}, []))

    def test_owner_credential_refuses_real_apply_before_github(self):
        def gh(command, **kwargs):
            raise AssertionError("no GitHub call expected")
        with self.gh(gh):
            code, _, err = self.run_cli("labels", "apply", "--repo", "a/b", "--mapping-file",
                                        "/nonexistent.json", env={"COCODB_OWNER_CREDENTIAL": "c"})
        self.assertEqual(code, 1)
        self.assertIn("labels_apply_host_only", err)

    def test_owner_inherit_is_limited_to_its_own_work_items(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / "journal.sqlite"
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT INTO work_items(task_ref,logical_key,title,created_at,evidence_refs,"
                         "work_item_id,issue_number) VALUES ('a/b#7','k','t',1,'[]','issue:8',8)")
        gh = GitHub(["proj:soft"], {7: {"labels": ["proj:soft"]}})
        env = {"COCODB_OWNER_CREDENTIAL": "c", "COCODB_JOURNAL": str(path)}
        with self.gh(gh), mock.patch("bridge.cli.owner.require_owner") as required:
            refused = self.run_cli("labels", "inherit", "--repo", "a/b", "--parent", "7",
                                   "--child", "9", env=env)
            allowed = self.run_cli("labels", "inherit", "--repo", "a/b", "--parent", "7",
                                   "--child", "8", "--type", "review", env=env)
        self.assertEqual(required.call_args.args[1:], ("a/b#7", "labels inherit"))
        self.assertEqual(refused[0], 1)
        self.assertIn("task_mismatch", refused[2])
        self.assertEqual(allowed[0], 0, allowed[2])
        self.assertEqual(gh.writes[-1], ("repos/a/b/issues/8/labels",
                                         {"labels": ["proj:soft", "type:review"]}))

    def test_work_item_create_rejects_bad_dimension_before_github(self):
        code, _, err = self.run_cli("work-item", "create", "--repo", "a/b", "--parent", "7",
                                    "--key", "k", "--title", "t", "--body-file", "/dev/null",
                                    "--role", "owner", "--type", "bugfix")
        self.assertEqual(code, 2)
        self.assertIn("invalid choice", err)


if __name__ == "__main__":
    unittest.main()
