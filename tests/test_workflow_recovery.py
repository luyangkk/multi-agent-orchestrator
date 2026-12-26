from __future__ import annotations

import copy
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from mao import registry
from mao.db import MaoStore
from mao.errors import BlockedError, ValidationError
from mao.orchestration.automation_io import read_json
from mao.orchestration.planning import create_plan, revise_plan
from mao.orchestration.recovery import operational_failure, reroute_proposal
from mao.orchestration.runtime import initial_snapshot
from mao.orchestration.schema import example_contract
from tests import test_workflow_automation as fixtures


class RuntimeRecoveryTests(unittest.TestCase):
    stop_workers = fixtures.AutomaticWorkflowTests.stop_workers
    run_auto = fixtures.AutomaticWorkflowTests.run_auto

    def setUp(self):
        fixtures.AutomaticWorkflowTests.setUp(self)
        self.policy["recovery"] = {"max_recoveries": 1, "reroute_on": ["INFRA", "QUOTA"]}

    def test_quota_reroute_keeps_acceptance_and_never_calls_the_planner(self):
        self.contract["request"] += " runtime-quota"
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["command_calls"]["planner"], 0)
        self.assertEqual(result["runtime_recoveries"][0]["pools"], ["worker-a"])
        self.assertEqual(result["runtime_recoveries"][0]["units"], [])
        self.assertEqual(result["runtime_recoveries"][0]["status"], "applied")
        run = self.store.get_run(result["run_id"])["metadata"]["workflow_live_v1"]
        self.assertEqual(run["plan"]["revision"], 2)
        self.assertEqual(run["plan"]["contract"], self.contract)
        self.assertEqual(run["plan"]["retired"][0]["status"], "failed")
        models = [item["worker"]["model"] for item in self.store.list_dispatches(run_id=result["run_id"])]
        self.assertEqual(models.count("worker-a"), 1)
        self.assertEqual(models.count("worker-b"), 1)
        self.assertEqual(len(models), 3)
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(len(self.store.list_dispatches()), 3)

    def test_infra_excludes_the_unit_not_its_entire_pool(self):
        self.contract["request"] += " runtime-infra"
        site = registry.export_site(self.store)
        for unit in site["agents"]:
            if unit["id"] == "worker-b":
                unit["pool_id"] = "worker-a"
                registry.entity(self.store, "update", "unit", item=unit)
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["runtime_recoveries"][0]["units"], ["worker-a"])
        self.assertEqual(result["runtime_recoveries"][0]["pools"], [])
        self.assertEqual(result["command_calls"]["planner"], 0)

    def test_missing_recovery_grant_does_not_spend_another_attempt(self):
        self.contract["request"] += " runtime-quota"
        del self.policy["recovery"]
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(len(self.store.list_dispatches()), 1)
        self.assertEqual(result["command_calls"], {"planner": 0, "verifier": 0})
        self.assertEqual(result["runtime_recoveries"], [])

    def test_recovery_count_bounds_repeated_provider_failures(self):
        self.contract["request"] += " runtime-quota-always"
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertIn("budget exhausted", result["error"]["message"])
        self.assertEqual(len(result["runtime_recoveries"]), 1)
        self.assertEqual(len(self.store.list_dispatches()), 2)
        self.assertEqual(result["command_calls"]["planner"], 0)

    def test_cannot_reroute_to_an_unapproved_or_unqualified_unit(self):
        self.contract["request"] += " runtime-quota"
        self.policy["routing"]["units"].remove("worker-b")
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(len(self.store.list_dispatches()), 1)
        self.assertEqual(result["command_calls"]["planner"], 0)

    def test_contract_violation_is_never_an_authorized_runtime_recovery(self):
        self.policy["recovery"]["reroute_on"].append("CONTRACT_VIOLATION")
        with self.assertRaises(ValidationError):
            self.run_auto()
        self.assertEqual(self.store.list_dispatches(), [])

    def test_rejection_recovers_after_commit_before_workspace_release(self):
        self.contract["request"] += " runtime-quota"
        original = MaoStore.release_workspace
        interrupted = []

        def crash_once(store, *args, **kwargs):
            if not interrupted:
                interrupted.append(True)
                raise RuntimeError("Interrupted before releasing a rejected workspace")
            return original(store, *args, **kwargs)

        with patch.object(MaoStore, "release_workspace", crash_once), self.assertRaises(RuntimeError):
            self.run_auto()
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        journal = read_json(Path(result["session"]))
        self.assertTrue(all(record["completed"] for record in journal["rejections"].values()))
        self.assertEqual(sum(event["kind"] == "rejected" for event in result["events"]), 1)
        self.assertEqual(len(self.store.list_dispatches()), 3)

    def test_fixed_quality_failure_does_not_become_adaptive(self):
        self.contract["request"] += " reject-initial"
        self.policy["planning"] = {"mode": "fixed", "template": "direct"}
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(result["command_calls"]["planner"], 0)
        self.assertEqual(len(self.store.list_dispatches()), 1)

    def test_fixed_template_can_use_explicit_runtime_recovery(self):
        self.contract["request"] += " runtime-quota"
        self.policy["planning"] = {"mode": "fixed", "template": "direct"}
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["command_calls"]["planner"], 0)

    def test_runtime_revision_recovers_after_commit_without_another_attempt(self):
        from mao.orchestration.live import reconcile_workflow

        self.contract["request"] += " runtime-quota"

        def crash_after_commit(*args, **kwargs):
            reconcile_workflow(*args, **kwargs)
            raise RuntimeError("Interrupted after runtime revision commit")

        with patch("mao.orchestration.automation.reconcile_workflow", crash_after_commit), self.assertRaises(RuntimeError):
            self.run_auto()
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(len(result["runtime_recoveries"]), 1)
        self.assertEqual(result["runtime_recoveries"][0]["status"], "applied")
        self.assertEqual(len(self.store.list_dispatches()), 3)
        self.assertEqual(result["command_calls"]["planner"], 0)


class RuntimeProposalTests(unittest.TestCase):
    def test_replacements_preserve_started_acceptance_and_fit_identifier_limits(self):
        contract = example_contract()
        plan = create_plan(contract)
        snapshot = initial_snapshot(plan)
        snapshot["nodes"]["execute"] = {"status": "accepted", "attempts": 1,
                                       "principal_id": "author", "settlement_ref": "sealed"}
        snapshot["nodes"]["review"] = {"status": "failed", "attempts": 1,
                                      "principal_id": "old-reviewer", "failure_class": "INFRA"}
        original = copy.deepcopy(plan)
        proposal = reroute_proposal(plan, snapshot)
        revised = revise_plan(plan, proposal, snapshot, "Authorized runtime reroute")
        self.assertEqual(plan, original)
        self.assertEqual(revised["nodes"][0], original["nodes"][0])
        self.assertEqual(revised["bindings"]["execute"], "author")
        self.assertEqual(revised["retired"][0]["principal_id"], "old-reviewer")
        self.assertTrue(all(len(node["id"]) <= 64 for node in revised["nodes"]))

    def test_stopped_unconfirmed_or_unknown_failures_are_not_retried(self):
        store = Mock()
        store.list_failures.return_value = []
        store.has_receipt.return_value = False
        worker = {"status": "exited", "termination_reason": "normal_exit", "exit_confirmed_at": "confirmed",
                  "termination_pending": False, "exit_code": 1, "log_file": "/no/such/worker-log"}
        for changes in ({"status": "stopped"}, {"termination_reason": "stopped_by_signal"},
                        {"termination_reason": "abandoned"}, {"exit_confirmed_at": None},
                        {"termination_pending": True}, {}):
            with self.subTest(changes=changes), self.assertRaises(BlockedError):
                operational_failure(store, {"dispatch_id": "dispatch", "worker": {**worker, **changes}})

    def test_contract_violation_outranks_runtime_failure(self):
        store = Mock()
        store.list_failures.return_value = [{"failure_class": "CONTRACT_VIOLATION"}]
        worker = {"status": "exited", "termination_reason": "spawn_failed", "exit_confirmed_at": "confirmed",
                  "termination_pending": False, "exit_code": 1}
        result = operational_failure(store, {"dispatch_id": "dispatch", "worker": worker})
        self.assertEqual(result[0], "CONTRACT_VIOLATION")

    def test_successful_claim_does_not_become_quota_failure_from_log_text(self):
        store = Mock()
        store.list_failures.return_value = [{"source": "settlement", "failure_class": "QUOTA", "reason": "hint"}]
        store.has_receipt.return_value = True
        worker = {"status": "exited", "termination_reason": "normal_exit", "exit_confirmed_at": "confirmed",
                  "termination_pending": False, "exit_code": 0}
        self.assertIsNone(operational_failure(store, {"dispatch_id": "dispatch", "worker": worker}))

    def test_missing_receipt_is_truncation_not_success(self):
        store = Mock()
        store.list_failures.return_value = []
        store.has_receipt.return_value = False
        worker = {"status": "exited", "termination_reason": "normal_exit", "exit_confirmed_at": "confirmed",
                  "termination_pending": False, "exit_code": 0}
        self.assertEqual(operational_failure(store, {"dispatch_id": "dispatch", "worker": worker})[0], "TRUNCATION")


if __name__ == "__main__":
    unittest.main()
