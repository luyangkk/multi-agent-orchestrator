from __future__ import annotations

import json
from pathlib import Path
import unittest
from unittest.mock import patch

from mao.errors import ValidationError
from mao.outcome_git import Git
from mao.outcome_providers import git_exclusions, _git_baseline
from mao.outcome_files import CollectionError
from mao.orchestration.automation import run_workflow
from mao.orchestration.automation_io import read_json
from mao.orchestration.schema import digest
from tests import test_workflow_automation as fixtures


class SourceWorkflowTests(unittest.TestCase):
    stop_workers = fixtures.AutomaticWorkflowTests.stop_workers
    run_auto = fixtures.AutomaticWorkflowTests.run_auto

    def setUp(self):
        fixtures.AutomaticWorkflowTests.setUp(self)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.git = Git(str(self.repo))
        self.git.run("init", "-q")
        (self.repo / "code.py").write_text("VALUE = 1\n")
        self.git.run("add", "code.py")
        self.git.run("commit", "-qm", "Fixture base")
        self.base = self.git.text("rev-parse", "HEAD")
        self.contract["scope"]["write_paths"] = [str(self.repo / "code.py")]
        self.contract["acceptance"] = [{"id": "fix", "description": "Change code.py to exactly VALUE = 2."}]
        self.policy["workspace"] = {"kind": "git_worktree", "repo_path": str(self.repo),
                                    "base_commit": self.base, "allow_temporary_refs": True}
        self.policy["verifier"]["command"].append("coding")

    def test_source_change_flows_to_independent_reviewer_and_delivery(self):
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        delivery = result["source_delivery"]
        self.assertFalse(delivery["original_updated"])
        self.assertFalse((Path(delivery["root"]) / ".mao-workflow-report.json").exists())
        self.assertEqual((Path(delivery["root"]) / "code.py").read_text(), "VALUE = 2\n")
        self.assertEqual((self.repo / "code.py").read_text(), "VALUE = 1\n")
        self.assertEqual(self.git.text("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git.run("status", "--porcelain").stdout, b"")
        journal = read_json(Path(result["session"]))
        reviewer = journal["source"]["checkouts"]["node-review"]
        self.assertEqual((Path(reviewer["root"]) / "code.py").read_text(), "VALUE = 2\n")
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(resumed["command_calls"], result["command_calls"])
        self.assertEqual(len(self.store.list_dispatches()), 2)

    def test_write_scope_escape_is_not_quality_repaired(self):
        self.contract["request"] += " source-scope-escape"
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        rejected = [event for event in result["events"] if event["kind"] == "rejected"]
        self.assertEqual(rejected[0]["failure_class"], "CONTRACT_VIOLATION")
        self.assertEqual(result["command_calls"]["planner"], 0)
        self.assertEqual(result["command_calls"]["verifier"], 0)
        self.assertFalse((self.repo / "outside.txt").exists())

    def test_rejected_source_attempt_is_not_inherited_by_repair(self):
        self.contract["request"] += " reject-initial"
        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        self.store.resolve_gate(pending["revision_approval"]["gate_id"], "approve")
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["command_calls"]["planner"], 1)
        self.assertEqual(len(self.store.list_dispatches()), 3)
        self.assertEqual((self.repo / "code.py").read_text(), "VALUE = 1\n")

    def test_original_dirty_source_is_not_ignored(self):
        (self.repo / "code.py").write_text("VALUE = 99\n")
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(self.store.list_dispatches(), [])
        self.assertEqual((self.repo / "code.py").read_text(), "VALUE = 99\n")

    def test_source_grant_cannot_expand_the_original_scope(self):
        self.contract["scope"]["write_paths"] = [str(self.root / "outside")]
        with self.assertRaises(ValidationError):
            self.run_auto()
        self.assertEqual(self.store.list_dispatches(), [])

    def test_temporary_git_refs_require_explicit_authorization(self):
        self.policy["workspace"]["allow_temporary_refs"] = False
        with self.assertRaises(ValidationError):
            self.run_auto()

    def test_changed_delivery_invalidates_completed_session(self):
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        (Path(result["source_delivery"]["root"]) / "code.py").write_text("VALUE = 123\n")
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "needs_attention", resumed)

    def test_separately_collected_report_drift_still_invalidates_acceptance(self):
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        journal = read_json(Path(result["session"]))
        root = Path(journal["source"]["checkouts"]["node-execute"]["root"])
        (root / ".mao-workflow-report.json").write_text('{"changed": true}')
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "needs_attention", resumed)

    def test_report_output_cannot_replace_an_existing_source_file(self):
        path = self.repo / ".mao-workflow-report.json"
        path.write_text('{"original": true}')
        self.git.run("add", path.name)
        self.git.run("commit", "-qm", "Existing source report")
        self.policy["workspace"]["base_commit"] = self.git.text("rev-parse", "HEAD")
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(path.read_text(), '{"original": true}')
        self.assertEqual(result["command_calls"]["verifier"], 0)

    def test_source_anchor_is_not_recreated_after_external_removal(self):
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        anchor = read_json(Path(result["session"]))["source"]["anchor"]
        self.git.run("update-ref", "-d", anchor, self.base)
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "needs_attention", resumed)
        self.assertEqual(self.git.run("rev-parse", "--verify", anchor, allowed=(0, 128)).returncode, 128)

    def test_worktree_creation_crash_is_resumed_without_another_checkout(self):
        from mao.worktrees import create_worktree

        interrupted = []

        def crash_once(*args, **kwargs):
            result = create_worktree(*args, **kwargs)
            if not interrupted:
                interrupted.append(True)
                raise RuntimeError("Interrupted after isolated checkout creation")
            return result

        with patch("mao.orchestration.source_workspaces.create_worktree", crash_once), self.assertRaises(RuntimeError):
            self.run_auto()
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(len(self.store.list_dispatches()), 2)

    def test_conflicting_candidates_are_not_silently_overwritten(self):
        self.contract["request"] += " source-conflict"
        self.contract["signals"]["parallelizable"] = True
        self.contract["acceptance"][0]["description"] = (
            "Produce independently valid VALUE = 2 or VALUE = 3 candidates; flag conflicting integration."
        )
        self.policy["verifier"]["command"].append("conflict-inputs")
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertIn("conflict", result["error"]["message"])
        self.assertEqual(len(self.store.list_dispatches()), 2)
        self.assertEqual((self.repo / "code.py").read_text(), "VALUE = 1\n")
        self.assertEqual(self.store.get_run(result["run_id"])["status"], "active")

    def test_retry_exclusion_cannot_hide_original_source_files(self):
        with self.assertRaisesRegex(CollectionError, "source files"):
            _git_baseline({
                "root": str(self.repo), "git_excluded": ["code.py"],
                "prior": {"git": {"base": self.base}}, "excluded": [],
                "dispatch_id": "retry-test", "retry_of": "old", "scope": "test",
            })


class SourceCollectorSchemaTests(unittest.TestCase):
    def test_git_exclusions_must_have_a_separately_checked_required_output(self):
        good = {"required_outcomes": [
            {"id": "changes", "kind": "git_diff", "params": {"exclude_outcomes": ["report"]}},
            {"id": "report", "kind": "structured", "params": {"path": ".mao-workflow-report.json"}},
        ]}
        self.assertEqual(git_exclusions(good), [".mao-workflow-report.json"])
        for path in ("../escape", "/absolute", ".git/config", ".", "dir\\file"):
            bad = json.loads(json.dumps(good))
            bad["required_outcomes"][1]["params"]["path"] = path
            with self.subTest(path=path), self.assertRaises(ValidationError):
                git_exclusions(bad)
        for requested in ("report", ["missing"], ["report", "report"], [True]):
            bad = json.loads(json.dumps(good))
            bad["required_outcomes"][0]["params"]["exclude_outcomes"] = requested
            with self.subTest(requested=requested), self.assertRaises(ValidationError):
                git_exclusions(bad)


if __name__ == "__main__":
    unittest.main()
