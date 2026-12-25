from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from mao.db import MaoStore
from mao.errors import ValidationError
from mao.orchestration.context import build_context, write_bundle
from mao.orchestration.planning import (
    create_plan, intake_request, planner_request, revise_plan, validate_intake, validate_plan,
)
from mao.orchestration.runtime import initial_snapshot, next_actions, validate_snapshot
from mao.orchestration.schema import digest, example_contract
from mao.orchestration.templates import TEMPLATES, instantiate


MAO = Path(__file__).resolve().parents[1] / "bin" / "mao"


def proposal_for(contract, template="direct"):
    return {"template": template, "rationale": "Use this bounded pattern for the stated task.",
            "nodes": instantiate(template, contract)}


def observed(status, principal="author", attempts=1, **extra):
    result = {"status": status, "attempts": attempts, "principal_id": principal, **extra}
    if status == "accepted":
        result["settlement_ref"] = "sealed-dispatch-" + principal
    return result


def evidence(name="source", content="Observed source data", **extra):
    return {"id": name, "kind": "evidence", "status": "verified", "source": "src/example.py:12",
            "content": content, "priority": 50, "sensitivity": "internal", **extra}


def artifact(plan, name="execute", **extra):
    node = next(node for node in plan["nodes"] if node["id"] == name)
    return evidence("artifact-" + name, kind="artifact", producer=name, producer_digest=digest(node),
                    settlement_ref="sealed-dispatch-author", **extra)


class WorkflowPlanTests(unittest.TestCase):
    def setUp(self):
        self.contract = example_contract()
        self.plan = create_plan(self.contract)

    def test_small_tasks_remain_direct_and_deterministic(self):
        self.assertEqual(self.plan["template"], "direct")
        self.assertEqual(len(self.plan["nodes"]), 2)
        self.assertEqual(self.plan, create_plan(dict(reversed(list(self.contract.items())))))
        self.assertEqual(validate_plan(self.plan), self.plan)
        self.assertEqual(self.plan["contract"]["request"], self.contract["request"])

    def test_templates_and_signal_routing(self):
        for template in TEMPLATES:
            with self.subTest(template=template):
                plan = create_plan(self.contract, proposal_for(self.contract, template))
                self.assertEqual(plan["template"], template)
        for signals, expected in [
            ({"task_type": "diagnosis"}, "investigation"),
            ({"task_type": "design"}, "deliberation"),
            ({"coupling": "high"}, "deliberation"),
            ({"ambiguity": "high", "parallelizable": True}, "deliberation"),
            ({"parallelizable": True}, "parallel"),
        ]:
            contract = copy.deepcopy(self.contract)
            contract["signals"].update(signals)
            self.assertEqual(create_plan(contract)["template"], expected)

    def test_contract_validation_and_resource_bounds(self):
        for key, value in [("max_nodes", 1), ("max_nodes", True), ("max_agent_calls", 1),
                           ("max_replans", 6), ("reserved_output_chars", 24000)]:
            contract = copy.deepcopy(self.contract)
            contract["budget"][key] = value
            with self.subTest(key=key), self.assertRaises(ValidationError):
                create_plan(contract)
        contract = copy.deepcopy(self.contract)
        contract["signals"]["task_type"] = "design"
        contract["budget"]["max_nodes"] = 4
        with self.assertRaisesRegex(ValidationError, "budget"):
            create_plan(contract)
        contract = copy.deepcopy(self.contract)
        contract["acceptance"] = []
        with self.assertRaises(ValidationError):
            create_plan(contract)

    def test_malformed_and_unsafe_proposals_fail_closed(self):
        for modification in ("cycle", "unknown_parent", "criterion", "unreviewed", "role", "authority", "path"):
            proposal = proposal_for(self.contract)
            if modification == "cycle":
                proposal["nodes"][0]["depends_on"] = ["review"]
            elif modification == "unknown_parent":
                proposal["nodes"][0]["depends_on"] = ["missing"]
            elif modification == "criterion":
                proposal["nodes"][-1]["acceptance_ids"] = ["coverage"]
            elif modification == "unreviewed":
                proposal["nodes"][-1]["depends_on"] = []
            elif modification == "role":
                proposal["nodes"][-1]["role"] = "worker"
            elif modification == "authority":
                proposal["contract"] = self.contract
            else:
                proposal["nodes"][0]["id"] = "../escape"
            with self.subTest(modification=modification), self.assertRaises(ValidationError):
                create_plan(self.contract, proposal)

    def test_deliberation_cannot_skip_blind_proposals_or_cross_critique(self):
        proposal = proposal_for(self.contract, "deliberation")
        proposal["nodes"][1]["depends_on"] = ["proposal-a"]
        with self.assertRaisesRegex(ValidationError, "proposals"):
            create_plan(self.contract, proposal)
        proposal = proposal_for(self.contract, "deliberation")
        proposal["nodes"][2]["depends_on"] = ["proposal-a"]
        with self.assertRaisesRegex(ValidationError, "Cross-critiques"):
            create_plan(self.contract, proposal)

    def test_model_can_insert_bounded_investigation_before_execution(self):
        proposal = proposal_for(self.contract)
        proposal["nodes"].insert(0, {
            "id": "inspect", "role": "researcher", "instruction": "Inspect the relevant regression tests.",
            "depends_on": [], "acceptance_ids": ["coverage"], "evidence_ids": ["tests"],
        })
        proposal["nodes"][1]["depends_on"] = ["inspect"]
        plan = create_plan(self.contract, proposal)
        self.assertEqual(len(plan["nodes"]), 3)
        self.assertEqual(plan["nodes"][1]["depends_on"], ["inspect"])

    def test_investigation_cannot_execute_before_experiments(self):
        proposal = proposal_for(self.contract, "investigation")
        proposal["nodes"][3]["depends_on"] = ["hypotheses"]
        proposal["nodes"][4]["depends_on"] = ["execute", "experiment"]
        with self.assertRaisesRegex(ValidationError, "follow an experiment"):
            create_plan(self.contract, proposal)

    def test_plan_tampering_is_detected(self):
        corrupted = copy.deepcopy(self.plan)
        corrupted["nodes"][0]["instruction"] = "Changed without a revision"
        with self.assertRaisesRegex(ValidationError, "digest"):
            validate_plan(corrupted)
        corrupted = copy.deepcopy(self.plan)
        corrupted["contract"]["goal"] = "Changed goal"
        with self.assertRaisesRegex(ValidationError, "contract digest"):
            validate_plan(corrupted)

    def test_pending_replanning_preserves_contract_and_links_versions(self):
        snapshot = initial_snapshot(self.plan)
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["instruction"] += " Inspect boundary cases."
        revised = revise_plan(self.plan, proposal, snapshot, "New evidence requires a boundary-case check.")
        self.assertEqual(revised["revision"], 2)
        self.assertEqual(revised["parent_digest"], self.plan["plan_digest"])
        self.assertEqual(revised["contract"], self.contract)
        self.assertNotEqual(revised["plan_digest"], self.plan["plan_digest"])
        with self.assertRaisesRegex(ValidationError, "different plan"):
            next_actions(revised, snapshot)

    def test_started_nodes_are_immutable(self):
        for status in ("running", "accepted", "failed"):
            snapshot = initial_snapshot(self.plan)
            snapshot["nodes"]["execute"] = observed(status)
            proposal = proposal_for(self.contract)
            proposal["nodes"][0]["instruction"] = "Replace started work in place"
            with self.subTest(status=status), self.assertRaisesRegex(ValidationError, "started node"):
                revise_plan(self.plan, proposal, snapshot, "Try to modify started work")

    def test_failed_replacement_retains_attempt_cost_and_history(self):
        snapshot = initial_snapshot(self.plan)
        snapshot["nodes"]["execute"] = observed("failed", attempts=2, failure_class="QUALITY")
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["id"] = "repair"
        proposal["nodes"][-1]["depends_on"] = ["repair"]
        revised = revise_plan(self.plan, proposal, snapshot, "Repair after a verified quality failure")
        self.assertEqual(revised["retired"][0]["node"], self.plan["nodes"][0])
        self.assertEqual(revised["retired"][0]["attempts"], 2)
        states = {node["id"]: {"status": "pending", "attempts": 0} for node in revised["nodes"]}
        result = next_actions(revised, {"plan_digest": revised["plan_digest"], "source": "Coordinator", "nodes": states})
        self.assertEqual(result["calls_used"], 2)
        with self.assertRaisesRegex(ValidationError, "initial"):
            initial_snapshot(revised)

    def test_replanning_budget_and_attempt_floor_cannot_reset(self):
        contract = copy.deepcopy(self.contract)
        contract["budget"]["max_replans"] = 0
        plan = create_plan(contract)
        proposal = proposal_for(contract)
        proposal["nodes"][0]["instruction"] += " Additional check."
        with self.assertRaisesRegex(ValidationError, "Replanning budget"):
            revise_plan(plan, proposal, initial_snapshot(plan), "Try again")
        snapshot = initial_snapshot(self.plan)
        snapshot["nodes"]["execute"] = observed("accepted", attempts=2)
        proposal = proposal_for(self.contract)
        proposal["nodes"][-1]["instruction"] += " Check edge cases."
        revised = revise_plan(self.plan, proposal, snapshot, "Improve remaining review")
        snapshot["plan_digest"] = revised["plan_digest"]
        snapshot["nodes"]["execute"]["attempts"] = 1
        with self.assertRaisesRegex(ValidationError, "attempts"):
            next_actions(revised, snapshot)

    def test_planner_request_keeps_model_outside_execution_authority(self):
        request = planner_request(self.contract)
        self.assertEqual(request["contract"], self.contract)
        self.assertIn("smallest sufficient", request["system"])
        self.assertIn("not majority voting", request["system"])
        self.assertEqual(create_plan(self.contract, request["output_example"])["template"], "direct")
        with self.assertRaises(ValidationError):
            planner_request(self.contract, self.plan)

    def test_intake_preserves_request_scope_risk_and_budget(self):
        intent = {key: self.contract[key] for key in ("request", "scope", "risk", "budget")}
        intake = intake_request(intent)
        validate_intake(self.contract, intake)
        for field in intent:
            modified = copy.deepcopy(self.contract)
            if field == "request":
                modified[field] = "A different task"
            elif field == "risk":
                modified[field] = "high"
            elif field == "scope":
                modified[field]["tools"].append("shell")
            else:
                modified[field]["max_agent_calls"] += 1
            with self.subTest(field=field), self.assertRaisesRegex(ValidationError, "immutable intake"):
                validate_intake(modified, intake)

    def test_retired_authors_cannot_become_reviewers(self):
        snapshot = initial_snapshot(self.plan)
        snapshot["nodes"]["execute"] = observed("failed", failure_class="QUALITY")
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["id"] = "repair"
        proposal["nodes"][1]["depends_on"] = ["repair"]
        revised = revise_plan(self.plan, proposal, snapshot, "Replace failed attempt")
        states = {name: {"status": "pending", "attempts": 0} for name in revised["attempts"]}
        states["review"]["principal_id"] = "author"
        with self.assertRaisesRegex(ValidationError, "independent"):
            next_actions(revised, {"plan_digest": revised["plan_digest"], "source": "Coordinator", "nodes": states})

    def test_revision_cannot_reassign_accepted_authorship(self):
        snapshot = initial_snapshot(self.plan)
        snapshot["nodes"]["execute"] = observed("accepted")
        proposal = proposal_for(self.contract)
        proposal["nodes"][-1]["instruction"] += " Inspect another edge case."
        revised = revise_plan(self.plan, proposal, snapshot, "Revise only pending review")
        snapshot["plan_digest"] = revised["plan_digest"]
        snapshot["nodes"]["execute"]["principal_id"] = "different"
        with self.assertRaisesRegex(ValidationError, "attribution"):
            next_actions(revised, snapshot)


class WorkflowRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.contract = example_contract()
        self.plan = create_plan(self.contract)
        self.snapshot = initial_snapshot(self.plan)

    def test_completion_needs_settlements_and_does_not_finish_run(self):
        with self.assertRaises(ValidationError):
            self.snapshot["nodes"]["execute"] = {"status": "accepted", "attempts": 1, "principal_id": "author"}
            next_actions(self.plan, self.snapshot)
        self.snapshot["nodes"]["execute"] = observed("accepted")
        self.snapshot["nodes"]["review"] = observed("accepted", principal="independent-reviewer")
        result = next_actions(self.plan, self.snapshot)
        self.assertEqual(result["status"], "ready_for_run_verification")
        self.assertEqual(result["actions"][0]["action"], "verify_run")

    def test_independence_and_dependency_readiness(self):
        result = next_actions(self.plan, self.snapshot)
        self.assertEqual([action["node"] for action in result["actions"]], ["execute"])
        self.snapshot["nodes"]["execute"] = observed("running")
        self.assertEqual(next_actions(self.plan, self.snapshot)["status"], "waiting")
        self.snapshot["nodes"]["review"] = observed("running", principal="reviewer")
        with self.assertRaisesRegex(ValidationError, "unsettled"):
            next_actions(self.plan, self.snapshot)
        self.snapshot["nodes"]["execute"] = observed("accepted")
        self.snapshot["nodes"]["review"] = observed("running")
        with self.assertRaisesRegex(ValidationError, "independent"):
            next_actions(self.plan, self.snapshot)

    def test_failure_class_changes_advice_not_authority(self):
        for failure, action in [
            ("INFRA", "recover_runtime"), ("QUOTA", "recover_runtime"),
            ("TRUNCATION", "rebuild_context"), ("QUALITY", "request_replan"),
            ("CONTRACT_VIOLATION", "pause"),
        ]:
            self.snapshot["nodes"]["execute"] = observed("failed", failure_class=failure)
            result = next_actions(self.plan, self.snapshot)
            self.assertTrue(result["advisory_only"])
            self.assertEqual(result["actions"][0]["action"], action)
            self.assertEqual(len(result["actions"]), 1)

    def test_questions_and_budgets_fail_closed(self):
        self.contract["questions"] = [{"id": "scope", "question": "Which repository?", "blocking": True}]
        plan = create_plan(self.contract)
        self.assertEqual(next_actions(plan, initial_snapshot(plan))["status"], "needs_clarification")
        self.snapshot["nodes"]["execute"] = observed("accepted", attempts=16)
        self.assertEqual(next_actions(self.plan, self.snapshot)["status"], "budget_exhausted")

    def test_full_budget_does_not_interrupt_running_review(self):
        self.snapshot["nodes"]["execute"] = observed("accepted", attempts=15)
        self.snapshot["nodes"]["review"] = observed("running", principal="reviewer")
        self.assertEqual(next_actions(self.plan, self.snapshot)["status"], "waiting")

    def test_snapshot_must_be_complete_and_bound_to_plan(self):
        for change in ("missing", "wrong_digest", "receipt_status", "unknown"):
            snapshot = copy.deepcopy(self.snapshot)
            if change == "missing":
                del snapshot["nodes"]["review"]
            elif change == "wrong_digest":
                snapshot["plan_digest"] = "old"
            elif change == "receipt_status":
                snapshot["nodes"]["execute"]["status"] = "completed"
            else:
                snapshot["nodes"]["execute"]["permission"] = "write"
            with self.subTest(change=change), self.assertRaises(ValidationError):
                next_actions(self.plan, snapshot)

    def test_deliberation_requires_independent_proposal_principals(self):
        plan = create_plan(self.contract, proposal_for(self.contract, "deliberation"))
        snapshot = initial_snapshot(plan)
        snapshot["nodes"]["proposal-a"]["principal_id"] = "same"
        snapshot["nodes"]["proposal-b"]["principal_id"] = "same"
        with self.assertRaisesRegex(ValidationError, "distinct principals"):
            validate_snapshot(plan, snapshot)


class WorkflowContextTests(unittest.TestCase):
    def setUp(self):
        self.contract = example_contract()
        self.plan = create_plan(self.contract)
        self.snapshot = initial_snapshot(self.plan)

    def test_pinned_contract_and_original_input_are_not_summarized(self):
        context = build_context(self.plan, "execute", {"items": [evidence()]})
        self.assertTrue(context["ready"])
        self.assertIn(self.contract["request"], context["brief"])
        self.assertIn(self.contract["acceptance"][0]["description"], context["brief"])
        self.assertEqual(context["manifest"]["included"][0]["digest"], digest(evidence()))
        self.assertEqual(context, build_context(self.plan, "execute", {"items": [evidence()]}))

    def test_explicit_sources_do_not_leak_to_unassigned_roles(self):
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["evidence_ids"] = ["ledger-a", "ledger-b"]
        plan = create_plan(self.contract, proposal)
        originals = [evidence("ledger-a", "Original ledger A says 7"),
                     evidence("ledger-b", "Original ledger B says 9")]
        catalog = {"items": [*originals, artifact(plan, content="Accepted reconciliation report")]}
        snapshot = initial_snapshot(plan)
        author = build_context(plan, "execute", catalog, snapshot, explicit_sources=True)
        self.assertIn("Original ledger A says 7", author["brief"])
        self.assertIn("Original ledger B says 9", author["brief"])
        with self.assertRaisesRegex(ValidationError, "missing from the catalog"):
            build_context(plan, "execute", {"items": originals[:1]}, snapshot, explicit_sources=True)
        snapshot["nodes"]["execute"] = observed("accepted")
        reviewer = build_context(plan, "review", catalog, snapshot, explicit_sources=True)
        self.assertTrue(reviewer["ready"])
        self.assertIn("Accepted reconciliation report", reviewer["brief"])
        self.assertNotIn("ledger-a", reviewer["brief"])
        self.assertNotIn("ledger-b", reviewer["brief"])
        self.assertEqual(reviewer["manifest"]["omitted"], [])

    def test_missing_upstream_stays_blocked_and_receipt_is_not_acceptance(self):
        context = build_context(self.plan, "review", {"items": []})
        self.assertFalse(context["ready"])
        self.assertEqual(context["manifest"]["missing_upstream"], ["execute"])
        catalog = {"items": [artifact(self.plan)]}
        self.assertFalse(build_context(self.plan, "review", catalog, self.snapshot)["ready"])
        self.snapshot["nodes"]["execute"] = observed("accepted")
        self.assertTrue(build_context(self.plan, "review", catalog, self.snapshot)["ready"])

    def test_stale_artifacts_are_excluded(self):
        self.snapshot["nodes"]["execute"] = observed("accepted")
        for change in ("producer_digest", "settlement_ref"):
            item = artifact(self.plan)
            item[change] = "stale"
            context = build_context(self.plan, "review", {"items": [item]}, self.snapshot)
            self.assertFalse(context["ready"])
            self.assertEqual(context["manifest"]["included"], [])

    def test_blind_proposals_do_not_see_each_others_artifacts(self):
        plan = create_plan(self.contract, proposal_for(self.contract, "deliberation"))
        context = build_context(plan, "proposal-b", {"items": [artifact(plan, "proposal-a")]})
        self.assertNotIn("Observed source data", context["brief"])
        self.assertEqual(context["manifest"]["omitted"][0]["reason"], "not_upstream")

    def test_sensitivity_and_required_evidence_do_not_silently_degrade(self):
        context = build_context(self.plan, "execute", {"items": [evidence(sensitivity="restricted")]})
        self.assertEqual(context["manifest"]["omitted"][0]["reason"], "sensitivity")
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["evidence_ids"] = ["source"]
        plan = create_plan(self.contract, proposal)
        with self.assertRaisesRegex(ValidationError, "missing"):
            build_context(plan, "execute", {"items": []})
        with self.assertRaisesRegex(ValidationError, "sensitivity"):
            build_context(plan, "execute", {"items": [evidence(sensitivity="restricted")]})

    def test_optional_context_has_a_budget_but_required_data_is_never_truncated(self):
        catalog = {"items": [evidence("huge", "x" * 30000), evidence("small", "Keep this fact", priority=100)]}
        context = build_context(self.plan, "execute", catalog)
        self.assertIn("Keep this fact", context["brief"])
        self.assertEqual(context["manifest"]["omitted"][0]["reason"], "context_budget")
        self.assertLessEqual(context["context_chars"], context["input_budget_chars"])
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["evidence_ids"] = ["huge"]
        plan = create_plan(self.contract, proposal)
        with self.assertRaisesRegex(ValidationError, "silently truncate"):
            build_context(plan, "execute", catalog)

    def test_mandatory_contract_overflow_is_an_error(self):
        self.contract["request"] = "Large original request " * 1000
        plan = create_plan(self.contract)
        with self.assertRaisesRegex(ValidationError, "Pinned contract"):
            build_context(plan, "execute", {"items": []})

    def test_changed_context_changes_digest_without_changing_plan(self):
        before = build_context(self.plan, "execute", {"items": [evidence()]})
        after = build_context(self.plan, "execute", {"items": [evidence(content="New evidence")]})
        self.assertNotEqual(before["context_digest"], after["context_digest"])
        self.assertEqual(before["plan_digest"], after["plan_digest"])


class WorkflowCliTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.contract = example_contract()
        self.plan = create_plan(self.contract)
        self.contract_path = self.write("contract.json", self.contract)
        self.plan_path = self.write("plan.json", self.plan)

    def write(self, name, value):
        target = self.root / name
        target.write_text(json.dumps(value), encoding="utf-8")
        return str(target)

    def run_cli(self, *args):
        environment = {key: value for key, value in os.environ.items()
                       if key not in ("MAO_STATE_DIR", "MAO_DISPATCH_ID", "MAO_TASK_ID", "MAO_LAUNCH_TOKEN")}
        return subprocess.run([sys.executable, str(MAO), *args], cwd=self.root, env=environment,
                              text=True, capture_output=True, timeout=30)

    def success(self, *args):
        process = self.run_cli(*args)
        self.assertEqual(process.returncode, 0, process.stderr)
        return json.loads(process.stdout)

    def test_all_offline_commands_leave_database_absent(self):
        self.assertEqual(self.success("workflow", "example", "--json"), self.contract)
        self.assertEqual(self.success("workflow", "plan", "--contract", self.contract_path, "--json"), self.plan)
        self.success("workflow", "templates", "--json")
        self.success("workflow", "request", "--contract", self.contract_path, "--json")
        self.success("workflow", "validate", "--plan", self.plan_path, "--json")
        snapshot = self.success("workflow", "snapshot", "--plan", self.plan_path, "--json")
        snapshot_path = self.write("snapshot.json", snapshot)
        self.success("workflow", "tick", "--plan", self.plan_path, "--snapshot", snapshot_path, "--json")
        context = self.success("workflow", "context", "--plan", self.plan_path, "--node", "execute", "--json")
        self.assertTrue(context["ready"])
        self.assertFalse((self.root / ".mao").exists())

    def test_model_proposal_and_revise_cli(self):
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["instruction"] += " Explicitly inspect error cases."
        proposal_path = self.write("proposal.json", proposal)
        result = self.success("workflow", "plan", "--contract", self.contract_path, "--proposal", proposal_path, "--json")
        self.assertEqual(result["nodes"][0]["instruction"], proposal["nodes"][0]["instruction"])
        revised = self.success("workflow", "revise", "--plan", self.plan_path, "--proposal", proposal_path,
                               "--snapshot", self.write("snapshot.json", initial_snapshot(self.plan)),
                               "--reason", "New evidence", "--json")
        self.assertEqual(revised["revision"], 2)

    def test_intake_cli_does_not_call_a_model_or_allow_scope_drift(self):
        intent = {key: self.contract[key] for key in ("request", "scope", "risk", "budget")}
        intake = self.success("workflow", "intake", "--input", self.write("intent.json", intent), "--json")
        intake_path = self.write("intake.json", intake)
        self.success("workflow", "plan", "--contract", self.contract_path, "--intake", intake_path, "--json")
        self.contract["scope"]["tools"].append("shell")
        changed_path = self.write("changed-contract.json", self.contract)
        process = self.run_cli("workflow", "plan", "--contract", changed_path, "--intake", intake_path, "--json")
        self.assertNotEqual(process.returncode, 0)
        self.assertFalse((self.root / ".mao").exists())

    def test_requirement_links_fail_closed_during_intake_compilation(self):
        intent = {key: self.contract[key] for key in ("request", "scope", "risk", "budget")}
        intent["requirements"] = [{"id": "R1", "description": "List the covered behaviors."},
                                  {"id": "R2", "description": "Cite supporting evidence."}]
        self.contract["requirements"] = copy.deepcopy(intent["requirements"])
        self.contract["acceptance"][0]["requirement_ids"] = ["R1"]
        self.contract["acceptance"][1]["requirement_ids"] = ["R2"]
        intake = self.success("workflow", "intake", "--input", self.write("intent.json", intent), "--json")
        self.assertEqual(intake["output_example"]["acceptance"][0]["requirement_ids"], ["R1", "R2"])
        intake_path = self.write("intake.json", intake)
        contract_path = self.write("linked.json", self.contract)
        result = self.success("workflow", "plan", "--contract", contract_path, "--intake", intake_path, "--json")
        self.assertEqual(result["contract"], self.contract)
        self.assertNotEqual(self.run_cli("workflow", "plan", "--contract", contract_path, "--json").returncode, 0)

        for links, message in ((["R1"], "without acceptance"), (["R2", "unknown"], "Unknown requirement IDs"),
                               (["R2", "R2"], "contains duplicates"), ([], "bounded list")):
            with self.subTest(links=links):
                changed = copy.deepcopy(self.contract)
                changed["acceptance"][1]["requirement_ids"] = links
                process = self.run_cli("workflow", "plan", "--contract", self.write("changed.json", changed),
                                       "--intake", intake_path, "--json")
                self.assertNotEqual(process.returncode, 0)
                self.assertIn(message, json.loads(process.stderr)["error"]["message"])

        changed = copy.deepcopy(self.contract)
        changed["requirements"][0]["description"] = "Vague substitute."
        with self.assertRaisesRegex(ValidationError, "immutable intake field: requirements"):
            validate_intake(changed, intake)
        with self.assertRaisesRegex(ValidationError, "immutable intake field: requirements"):
            validate_intake(example_contract(), intake)

    def test_errors_remain_structured(self):
        self.contract_path = self.write("invalid.json", {"unexpected": True})
        process = self.run_cli("workflow", "plan", "--contract", self.contract_path, "--json")
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(process.stdout, "")
        self.assertEqual(json.loads(process.stderr)["error"]["code"], "validation_error")
        self.assertFalse((self.root / ".mao").exists())

    def test_bundle_is_explicit_non_overwriting_and_registers_with_existing_dag(self):
        destination = self.root / "bundle"
        result = self.success("workflow", "bundle", "--plan", self.plan_path,
                              "--output-dir", str(destination), "--json")
        self.assertFalse((self.root / ".mao").exists())
        self.assertTrue((destination / "manifest.json").is_file())
        self.assertTrue((destination / "nodes" / "execute" / "TASK.md").is_file())
        self.assertFalse(result["tasks"][-1]["context_ready"])
        with self.assertRaisesRegex(ValidationError, "must not exist"):
            write_bundle(self.plan, {"items": []}, str(destination))
        state_dir = self.root / "state"
        for command in result["registration_argv"]:
            self.success(*command[1:], "--state-dir", str(state_dir))
        store = MaoStore(state_dir)
        tasks = store.list_tasks(run_id=result["run_id"])
        self.assertEqual(len(tasks), 2)
        self.assertEqual([task["slug"] for task in store.ready_tasks(result["run_id"])], ["execute"])
        self.assertEqual(store.list_dispatches(), [])

    def test_bundle_validation_precedes_any_writes(self):
        destination = self.root / "invalid-bundle"
        proposal = proposal_for(self.contract)
        proposal["nodes"][0]["evidence_ids"] = ["missing"]
        with self.assertRaises(ValidationError):
            write_bundle(create_plan(self.contract, proposal), {"items": []}, str(destination))
        self.assertFalse(destination.exists())


if __name__ == "__main__":
    unittest.main()
