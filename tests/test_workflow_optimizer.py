"""Regression checks for workflow selection, resource feasibility and evidence feedback."""

import json
import subprocess
import sys
import unittest
from unittest.mock import patch

from mao import registry
from mao.errors import BlockedError, ValidationError
from mao.evidence import list_evidence
from mao.orchestration.automation import preview_workflow
from mao.orchestration.optimizer import optimize
from mao.orchestration.schema import digest
from mao.orchestration.scouting import scout
from tests import test_workflow_automation as fixtures
from tests.test_selector import BUILD


class OptimizerTests(unittest.TestCase):
    stop_workers = fixtures.AutomaticWorkflowTests.stop_workers
    run_auto = fixtures.AutomaticWorkflowTests.run_auto

    def setUp(self):
        fixtures.AutomaticWorkflowTests.setUp(self)
        self.policy["contract_digest"] = digest(self.contract)
        self.routing = self.policy["routing"]
        self.evidence = self.routing["inputs"]["evidence"]
        self.report = {"local": {"agents": {"codex": {
            "binary_found": True, "headless_supported": True, "version": "1.0"}}}}

    def snapshot(self):
        return registry.snapshot(self.store, "test", self.report, self.routing["inputs"])

    def preview(self):
        return preview_workflow(self.contract, self.policy, self.snapshot())

    def test_quality_is_invariant_to_unit_rename_and_first_fit_is_a_baseline(self):
        weaker = self.evidence["worker-a"]["default"]
        weaker["stats"][BUILD]["s"] = 16
        weaker["p90_seconds"] = 90
        self.assertEqual(self.preview()["assignments"]["nodes"]["execute"]["model"], "worker-b")
        self.routing["strategy"] = "first_fit"
        self.assertEqual(self.preview()["assignments"]["nodes"]["execute"]["model"], "worker-a")
        self.routing["strategy"] = "quality"
        snapshot = self.snapshot()
        for unit in snapshot["site"]["agents"]:
            if unit["id"] == "worker-b":
                unit["id"] = "aaa"
        self.routing["units"].remove("worker-b")
        self.routing["units"].append("aaa")
        self.evidence["aaa"] = self.evidence.pop("worker-b")
        snapshot["evidence"] = self.evidence
        result = preview_workflow(self.contract, self.policy, snapshot)
        self.assertEqual(result["assignments"]["nodes"]["execute"]["model"], "worker-b")
        self.assertEqual(result["decision"]["nodes"]["execute"]["unit_id"], "aaa")

    def test_wave_limit_and_one_lane_per_pool_split_slices(self):
        self.policy["planning"] = {"mode": "fixed", "template": "parallel"}
        for key in ("worker-a", "worker-b"):
            registry.entity(self.store, "update", "pool", item={"id": key, "max_lanes": 1, "per_wave_cap": 2})
        result = self.preview()
        routes = result["routes"]
        self.assertNotEqual(routes["slice-a"]["pool_id"], routes["slice-b"]["pool_id"])
        self.assertEqual(result["decision"]["estimated_worker_seconds"], 15)
        self.assertEqual(result["decision"]["pool_calls"]["control"], 5)
        self.routing["units"].remove("worker-b")
        with self.assertRaises(BlockedError):
            self.preview()

    def test_shared_pool_queues_instead_of_aborting_second_ready_worker(self):
        self.policy["planning"] = {"mode": "fixed", "template": "parallel"}
        self.routing["units"].remove("worker-b")
        registry.entity(self.store, "update", "pool", item={"id": "worker-a", "max_lanes": 1, "per_wave_cap": 3})
        self.assertEqual(self.preview()["decision"]["estimated_worker_seconds"], 20)
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["decisions"], self.run_auto()["decisions"])

    def test_compare_falls_back_only_among_approved_templates(self):
        self.contract["signals"]["parallelizable"] = True
        self.policy["contract_digest"] = digest(self.contract)
        self.policy["planning"] = {"mode": "compare", "templates": ["parallel", "direct"]}
        self.assertEqual(self.preview()["plan"]["template"], "parallel")
        self.policy["verifier"]["max_calls"] = 3
        decision = self.preview()["decision"]
        self.assertEqual(decision["template"], "direct")
        self.assertIn("verifier", decision["alternatives"][0]["blocked"])
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["decisions"][0], decision)
        self.assertEqual(result["command_calls"]["planner"], 0)

    def test_bounded_search_reports_incomplete_comparisons(self):
        with patch("mao.orchestration.optimizer.MAX_SEARCH_STEPS", 2):
            self.assertTrue(self.preview()["decision"]["truncated"])
        with patch("mao.orchestration.optimizer.MAX_SEARCH_STEPS", 1):
            with self.assertRaises(BlockedError) as caught:
                self.preview()
        self.assertTrue(caught.exception.details["truncated"])

    def test_ineligible_effort_and_conflicting_principal_are_excluded(self):
        snapshot = self.snapshot()
        units = {unit["id"]: unit for unit in snapshot["site"]["agents"]}
        units["worker-a"]["principal_id"] = units["reviewer"]["principal_id"]
        result = preview_workflow(self.contract, self.policy, snapshot)
        self.assertEqual(result["routes"]["execute"]["unit_id"], "worker-b")
        units["worker-b"]["effort_tiers"] = ["max"]
        self.evidence["worker-b"]["max"] = self.evidence["worker-b"].pop("default")
        snapshot["evidence"] = self.evidence
        with self.assertRaises(BlockedError):
            preview_workflow(self.contract, self.policy, snapshot)

    def test_family_policy_applies_to_the_full_assignment(self):
        snapshot = self.snapshot()
        profiles = {p["id"]: p for p in snapshot["site"]["capability_profiles"]}
        profiles["reviewer"]["family"] = "worker-a"
        self.routing["different_family"] = True
        result = preview_workflow(self.contract, self.policy, snapshot)
        self.assertEqual(result["decision"]["nodes"]["execute"]["family"], "worker-b")
        profiles["worker-b"]["family"] = "worker-a"
        with self.assertRaises(BlockedError):
            preview_workflow(self.contract, self.policy, snapshot)
        self.routing["different_family"] = 1
        with self.assertRaises(ValidationError):
            preview_workflow(self.contract, self.policy, snapshot)

    def test_comparison_accounts_for_pinned_context_budget(self):
        self.contract["signals"]["parallelizable"] = True
        self.policy["contract_digest"] = digest(self.contract)
        self.policy["planning"] = {"mode": "compare", "templates": ["direct", "parallel"]}
        self.policy["source_evidence"] = {
            "items": [{"id": "large", "source": "fixture", "kind": "fact", "status": "verified",
                       "sensitivity": "internal", "content": "x" * 24000, "priority": 80}],
            "by_role": {"synthesizer": ["large"]},
        }
        decision = self.preview()["decision"]
        self.assertEqual(decision["template"], "direct")
        self.assertIn("context budget", decision["alternatives"][1]["blocked"])

    def test_shared_verifier_and_worker_wave_budget(self):
        self.policy["verifier"]["pool_id"] = "worker-a"
        registry.entity(self.store, "update", "pool", item={
            "id": "worker-a", "max_lanes": 1, "per_wave_cap": 4, "reserve_floor": 1,
        })
        self.assertEqual(self.preview()["routes"]["execute"]["unit_id"], "worker-b")
        self.store.reserve_pool("worker-a", "prior", wave_id="test")
        self.store.release_pool("worker-a", "prior")
        with self.assertRaisesRegex(BlockedError, "Verifier pool"):
            self.preview()

    def test_verifier_cooldown_blocks_before_any_worker_starts(self):
        self.store.cooldown_pool("control", 90)
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention")
        self.assertIn("cooldown", result["error"]["message"])
        self.assertEqual(self.store.list_dispatches(), [])

    def test_strategy_effort_and_stricter_criterion_gate(self):
        snapshot = self.snapshot()
        site = snapshot["site"]
        unit = next(unit for unit in site["agents"] if unit["id"] == "worker-b")
        unit["effort_tiers"] = ["low", "high"]
        site["quota_pools"]["worker-b"]["scarcity"] = "high"
        tiers = self.evidence["worker-b"]
        tiers["low"] = tiers.pop("default")
        tiers["high"] = {"stats": {BUILD: {"n": 40, "s": 40}}, "p90_seconds": 30}
        snapshot["evidence"] = self.evidence

        def choice():
            return preview_workflow(self.contract, self.policy, snapshot)["routes"]["execute"]

        self.assertEqual(choice()["effort"], "high")
        self.routing["strategy"] = "economy"
        self.assertEqual(choice()["unit_id"], "worker-a")
        self.routing["criterion_dims"] = {"digest": {"worker": {BUILD: 0.92}}}
        self.assertEqual(choice()["effort"], "high")
        self.routing["criterion_dims"]["digest"]["worker"][BUILD] = 1
        with self.assertRaises(BlockedError):
            choice()

    def test_independent_failure_prefers_alternative_and_records_evidence_once(self):
        self.contract["request"] += " reject-initial"
        self.routing["record_evidence"] = True
        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        approval = pending["revision_approval"]
        self.assertEqual(approval["assignments"]["nodes"]["execute-repair"]["model"], "worker-b")
        self.store.resolve_gate(approval["gate_id"], "approve")
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(self.run_auto()["decisions"], result["decisions"])
        records = list_evidence(self.store)
        self.assertEqual(len(records), 3, records)
        self.assertEqual({row["unit_id"] for row in records}, {"worker-a", "worker-b", "reviewer"})

    def test_no_unassigned_nodes_is_a_domain_error(self):
        with self.assertRaisesRegex(BlockedError, "No unassigned"):
            optimize({}, {}, {}, {}, {}, self.policy, 0, set())

    def test_scout_and_optimize_cli_use_only_approved_inputs(self):
        for invalid in (self.root, self.root / "missing"):
            with self.assertRaises(ValidationError):
                scout(self.contract, [invalid], ["worker"])
        source = self.root / "test_example.py"
        source.write_text("import math\ndef test_case():\n    raise AssertionError('never run')\n")
        with self.assertRaises(ValidationError):
            scout(self.contract, [__file__], ["worker"])
        link = self.root / "alias.py"
        link.symlink_to(source)
        with self.assertRaises(ValidationError):
            scout(self.contract, [link], ["worker"])
        contract = self.root / "contract.json"
        contract.write_text(json.dumps(self.contract))

        def workflow(action, *args):
            result = subprocess.run([sys.executable, "-m", "mao", "workflow", action,
                                     "--contract", str(contract), *args, "--json"], text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            return json.loads(result.stdout)

        handoff = workflow("scout", "--file", str(source), "--role", "worker")
        self.assertEqual(json.loads(handoff["items"][0]["content"])["test_functions"], 1)
        self.assertNotIn("never run", str(handoff))
        self.policy["source_evidence"] = handoff
        policy = self.root / "policy.json"
        snapshot = self.root / "snapshot.json"
        policy.write_text(json.dumps(self.policy))
        snapshot.write_text(json.dumps(self.snapshot()))
        result = workflow("optimize", "--snapshot", str(snapshot), "--policy", str(policy))
        self.assertTrue(result["advisory_only"])
        self.assertEqual(result["plan"]["nodes"][0]["evidence_ids"], handoff["by_role"]["worker"])
        self.assertEqual(result["plan"]["nodes"][1]["evidence_ids"], [])
        self.assertEqual(self.store.list_dispatches(), [])
