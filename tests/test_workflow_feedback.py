from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from mao.errors import ValidationError
from mao.orchestration.context import build_context
from mao.orchestration.feedback import inspect_feedback, result_example
from mao.orchestration.planning import create_plan
from mao.orchestration.schema import example_contract


class WorkflowFeedbackTests(unittest.TestCase):
    def setUp(self):
        self.plan = create_plan(example_contract())
        self.feedback = result_example(self.plan, self.plan["nodes"][0])

    def test_context_includes_structured_claim_format(self):
        context = build_context(self.plan, "execute", {"items": []})
        self.assertEqual(context["result_example"], self.feedback)
        self.assertIn("Structured result format", context["brief"])
        self.assertIn("not permission to settle", context["brief"])

    def test_unverified_criteria_require_revision(self):
        result = inspect_feedback(self.plan, "execute", self.feedback)
        self.assertTrue(result["needs_revision"])
        self.assertEqual(len(result["unresolved_criteria"]), 2)
        self.assertFalse(result["semantically_verified"])

    def test_claimed_pass_needs_evidence_and_is_never_acceptance(self):
        for criterion in self.feedback["criteria"]:
            criterion.update(verdict="pass", evidence=[{"source": "tests/example.py:10",
                                                       "observation": "Observed the asserted result."}])
        result = inspect_feedback(self.plan, "execute", self.feedback)
        self.assertEqual(result["next_action"], "independently_verify")
        self.assertFalse(result["needs_revision"])
        self.assertFalse(result["semantically_verified"])
        self.feedback["criteria"][0]["evidence"] = []
        with self.assertRaisesRegex(ValidationError, "requires cited evidence"):
            inspect_feedback(self.plan, "execute", self.feedback)

    def test_string_evidence_is_rejected_with_the_expected_object_shape(self):
        self.feedback["criteria"][0].update(verdict="pass", evidence=["Checked the supplied data."])
        with self.assertRaisesRegex(ValidationError, 'evidence entries must be objects.*source.*observation'):
            inspect_feedback(self.plan, "execute", self.feedback)

    def test_blockers_prevent_silent_progress(self):
        self.feedback["blockers"] = ["Need explicit permission for the external operation."]
        self.assertEqual(inspect_feedback(self.plan, "execute", self.feedback)["next_action"], "clarify_or_revise")

    def test_missing_duplicate_unknown_and_stale_criteria_are_rejected(self):
        for case in ("missing", "duplicate", "unknown", "stale"):
            feedback = copy.deepcopy(self.feedback)
            if case == "missing":
                feedback["criteria"].pop()
            elif case == "duplicate":
                feedback["criteria"][1]["id"] = feedback["criteria"][0]["id"]
            elif case == "unknown":
                feedback["criteria"][0]["id"] = "invented"
            else:
                feedback["node_digest"] = "0" * 64
            with self.subTest(case=case), self.assertRaises(ValidationError):
                inspect_feedback(self.plan, "execute", feedback)

    def test_feedback_cannot_add_approval_or_change_scope(self):
        self.feedback["approved"] = True
        with self.assertRaisesRegex(ValidationError, "Unknown fields"):
            inspect_feedback(self.plan, "execute", self.feedback)

    def test_feedback_cli_does_not_create_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "plan.json").write_text(json.dumps(self.plan), encoding="utf-8")
            (root / "feedback.json").write_text(json.dumps(self.feedback), encoding="utf-8")
            command = [sys.executable, str(Path(__file__).resolve().parents[1] / "bin" / "mao"),
                       "workflow", "feedback", "--plan", str(root / "plan.json"), "--node", "execute",
                       "--file", str(root / "feedback.json"), "--json"]
            result = subprocess.run(command, cwd=root, text=True, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(json.loads(result.stdout)["structurally_valid"])
            self.assertFalse((root / ".mao").exists())


if __name__ == "__main__":
    unittest.main()
