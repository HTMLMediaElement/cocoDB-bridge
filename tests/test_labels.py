import json
import unittest
from unittest import mock

from bridge import issue_tree, labels


class LabelSpecTests(unittest.TestCase):
    def test_dimensions_are_orthogonal_and_prefixed(self):
        self.assertEqual(labels.compose("VM_dev", "vas3", "sa-dev"),
                         ["proj:VM_dev", "branch:vas3", "type:sa-dev"])
        self.assertEqual(labels.compose(project="soft"), ["proj:soft"])
        self.assertEqual(labels.compose(), [])
        self.assertEqual(labels.split("proj:VM_dev"), ("proj", "VM_dev"))
        self.assertEqual(labels.split("good first issue"), (None, "good first issue"))

    def test_project_comes_from_workspace_leaf(self):
        # A per-ticket work/ directory is an instance id, not a product name.
        path = "/home/cclt/soft/cocodb-bridge/sa-prod/sa-state/work/label-spec-abcd1234"
        self.assertIsNone(labels.project_of(workspace=path))
        self.assertEqual(labels.project_of(workspace=path, declared="agentsdb-refine"),
                         "agentsdb-refine")
        self.assertEqual(labels.project_of(workspace="/home/cclt/soft/VM_dev"), "VM_dev")
        self.assertEqual(labels.project_of(workspace="/srv/qemu-xen/"), "qemu-xen")
        self.assertEqual(labels.project_of(declared="VM_dev"), "VM_dev")
        self.assertIsNone(labels.project_of())

    def test_branch_fragment_skips_role_segments_and_ticket_ids(self):
        self.assertEqual(labels.branch_of("agent/github-label-spec-8e1905f29fe2"), "github-label-spec")
        self.assertEqual(labels.branch_of("fix/swdev608620-legacy-rate-limit"),
                         "swdev608620-legacy-rate-limit")
        self.assertEqual(labels.branch_of("feature/vas3"), "vas3")
        self.assertEqual(labels.branch_of("agent/x-11111dddcb8e-issue25"), "x")
        self.assertIsNone(labels.branch_of(""))

    def test_synonym_guard_reuses_existing_spelling(self):
        site = labels.plan({1: ["proj:VM_dev"]}, ["proj:vm_dev"])
        self.assertEqual(site["creates"], [])
        self.assertEqual(site["adds"], {1: ["proj:vm_dev"]})
        self.assertEqual(site["conflicts"][0]["wanted"], "proj:VM_dev")

    def test_alias_table_collapses_product_nicknames(self):
        self.assertEqual(labels.comparable("proj:vmdev"), labels.comparable("proj:VM_dev"))
        self.assertEqual(labels.plan({2: ["proj:VM_dev"]}, ["proj:vmdev"])["creates"], [])

    def test_plan_creates_once_and_never_doubles_a_twin_name(self):
        wanted = {1: ["proj:openclaw", "type:sa-dev"], 2: ["proj:openclaw", "branch:vas3"]}
        planned = labels.plan(wanted, ["proj:OpenClaw"])
        self.assertEqual(planned["creates"], ["branch:vas3", "type:sa-dev"])
        self.assertEqual(planned["adds"][1], ["proj:OpenClaw", "type:sa-dev"])
        # A second twin spelling is never treated as a new label to create.
        doubled = labels.plan({1: ["proj:openclaw"]}, ["proj:openclaw", "proj:OpenClaw"])
        self.assertEqual(doubled["creates"], [])

    def test_child_inherits_parent_and_keeps_its_own_dimensions(self):
        inherited = labels.inherit(["proj:VM_dev", "branch:vas3", "type:review"],
                                   project="VM_dev", branch="agent/vas3-multidisplay", kind="sa-dev")
        self.assertIn("proj:VM_dev", inherited)
        self.assertEqual(inherited[-1], "type:sa-dev")
        self.assertEqual(inherited.count("type:sa-dev"), 1)
        self.assertNotIn("type:review", inherited)
        self.assertIn("branch:vas3-multidisplay", inherited)

    def test_stale_defaults_lists_stock_labels_only(self):
        existing = ["bug", "good first issue", "question", "proj:VM_dev", "wontfix"]
        self.assertEqual(labels.stale_defaults(existing), ["bug", "good first issue", "question", "wontfix"])

    def test_mapping_table_lists_every_issue_and_the_create_list(self):
        table = labels.mapping_markdown({32: ["proj:VM_dev", "type:review"]}, ["proj:vm_dev"],
                                        {32: "待审阅"})
        self.assertIn("| #32 待审阅 | `proj:VM_dev` `type:review` |", table)
        self.assertIn("新建标签：`type:review`", table)
        self.assertIn("同义冲突", table)

    def test_apply_creates_then_attaches_through_the_authorized_gh(self):
        calls = []
        def runner(command, **kwargs):
            calls.append((command, kwargs))
            return labels.issue_tree.subprocess.CompletedProcess([], 0, "{}", "")
        result = labels.apply("a/b", {7: ["proj:VM_dev", "type:sa-dev"]}, [], runner=runner)
        self.assertEqual(result["status"], "applied")
        self.assertEqual([call[0][:5] for call in calls],
                         [["gh-cocodb-agent", "api", "repos/a/b/labels", "--method", "POST"],
                          ["gh-cocodb-agent", "api", "repos/a/b/labels", "--method", "POST"],
                          ["gh-cocodb-agent", "api", "repos/a/b/issues/7/labels", "--method", "POST"]])
        self.assertEqual([json.loads(call[1]["input"]) for call in calls],
                         [{"name": "proj:VM_dev"}, {"name": "type:sa-dev"},
                          {"labels": ["proj:VM_dev", "type:sa-dev"]}])

    def test_dry_run_writes_nothing(self):
        def runner(command, **kwargs):
            raise AssertionError("dry run must not call gh")
        result = labels.apply("a/b", {7: ["proj:VM_dev"]}, [], runner=runner, dry_run=True)
        self.assertEqual(result["status"], "dry-run")
        self.assertEqual(result["creates"], ["proj:VM_dev"])


class WorkItemLabelInheritanceTests(unittest.TestCase):
    @staticmethod
    def response(value):
        return issue_tree.subprocess.CompletedProcess([], 0, json.dumps(value), "")

    def test_created_child_gets_parent_labels_plus_its_own(self):
        import os
        import tempfile
        from pathlib import Path
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / "journal.sqlite"
        attached = []
        def runner(command, **kwargs):
            if command[1:3] == ["api", "repos/a/b/issues/7"]:
                return self.response({"labels": [{"name": "proj:VM_dev"}, {"name": "type:review"}]})
            if command[1:3] == ["api", "repos/a/b/issues/8/labels"]:
                attached.append(json.loads(kwargs["input"])["labels"])
                return self.response([])
            if command[1:3] == ["api", "repos/a/b/issues"]:
                return self.response({"id": 8, "number": 8, "node_id": "N"})
            return self.response({})
        with mock.patch.object(issue_tree, "ensure_task_directory", lambda *a, **k: {}), \
             mock.patch.object(issue_tree, "_created_project", lambda *a, **k: {}), \
             mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(Path(temp.name) / "key")}):
            from bridge import message
            message.init_key()
            issue_tree.create_work_item(str(path), "a/b", 7, "child", "Child", "brief",
                                        "owner", runner, project="VM_dev",
                                        branch="agent/vas3-multidisplay", kind="sa-dev")
        self.assertEqual(attached, [["proj:VM_dev", "branch:vas3-multidisplay", "type:sa-dev"]])


if __name__ == "__main__":
    unittest.main()


class LabelsCommandTests(unittest.TestCase):
    def test_plan_does_not_need_a_journal(self):
        from bridge import cli
        import contextlib, io
        calls = []
        def runner(command, **kwargs):
            calls.append(command)
            if command[2].endswith("/labels"):
                return issue_tree.subprocess.CompletedProcess([], 0, "[]", "")
            return issue_tree.subprocess.CompletedProcess(
                [], 0, json.dumps({"number": 53, "title": "T", "labels": []}), "")
        with mock.patch.dict("os.environ", {}, clear=False), \
             mock.patch.object(issue_tree.subprocess, "run", runner):
            with contextlib.redirect_stdout(io.StringIO()) as shown:
                code = cli.main(["labels", "plan", "--repo", "a/b", "--issue", "53",
                                 "--branch", "agent/vas3-multidisplay", "--type", "sa-dev"])
        self.assertEqual(json.loads(shown.getvalue())["desired"],
                         {"53": ["branch:vas3-multidisplay", "type:sa-dev"]})
        self.assertEqual(code, 0)
        self.assertTrue(any("issues/53" in " ".join(call) for call in calls))


class LabelsMappingPlanTests(unittest.TestCase):
    def test_string_keys_from_a_json_file_are_accepted(self):
        from bridge import cli
        import contextlib, io
        def runner(command, **kwargs):
            if command[2].endswith("/labels"):
                return issue_tree.subprocess.CompletedProcess([], 0, "[]", "")
            return issue_tree.subprocess.CompletedProcess(
                [], 0, json.dumps([{"number": 1, "title": "A"}, {"number": 2, "title": "B"}]), "")
        with mock.patch.object(issue_tree.subprocess, "run", runner):
            with contextlib.redirect_stdout(io.StringIO()) as shown:
                code = cli.main(["labels", "plan", "--repo", "a/b", "--mapping",
                                 '{"1": ["proj:VM_dev"], "2": ["type:review"]}'])
        self.assertEqual(code, 0)
        planned = json.loads(shown.getvalue())
        self.assertEqual(planned["desired"], {"1": ["proj:VM_dev"], "2": ["type:review"]})
        self.assertEqual(planned["creates"], ["proj:VM_dev", "type:review"])

    def test_a_bad_mapping_is_rejected_before_any_write(self):
        from bridge import cli
        import contextlib, io
        with contextlib.redirect_stderr(io.StringIO()) as err:
            code = cli.main(["labels", "plan", "--repo", "a/b", "--mapping", '["proj:x"]'])
        self.assertEqual(code, 1)
        self.assertIn("JSON object", err.getvalue())
