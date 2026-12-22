from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

from mao import registry
from mao.errors import BlockedError, ValidationError
from mao.orchestration.benchmark import _blind_report, run_benchmark, summarize, validate_suite
from mao.orchestration.schema import digest
from tests import test_workflow_automation as fixtures


AUDITOR = Path(__file__).resolve().parent / "fixtures" / "workflow_auditor.py"


class BenchmarkTests(unittest.TestCase):
    stop_workers = fixtures.AutomaticWorkflowTests.stop_workers

    def setUp(self):
        fixtures.AutomaticWorkflowTests.setUp(self)
        self.policy["contract_digest"] = digest(self.contract)
        self.suite = {
            "schema_version": 1, "site": registry.export_site(self.store),
            "cases": [{"id": "simple", "contract": self.contract, "policy": self.policy}],
            "arms": [
                {"id": "direct", "planning": {"mode": "fixed", "template": "direct"}},
                {"id": "adaptive", "planning": {"mode": "adaptive"}},
            ],
            "repetitions": 1, "max_runs": 2,
            "auditor": {"command": [sys.executable, str(AUDITOR)], "pool_id": "control",
                        "principal_id": "held-out-checker", "timeout_sec": 10},
        }

    def run_suite(self):
        for case in self.suite["cases"]:
            case["policy"]["contract_digest"] = digest(case["contract"])
        return run_benchmark(self.suite, self.root / "comparison", execute=True)

    def test_matrix_preserves_equal_contracts_and_caps_and_reuses_measurements(self):
        report = self.run_suite()
        self.assertEqual(report["status"], "finished", report)
        self.assertEqual(len(report["rows"]), 2)
        self.assertEqual({row["contract_digest"] for row in report["rows"]}, {digest(self.contract)})
        self.assertEqual(len({row["policy_comparison_digest"] for row in report["rows"]}), 1)
        self.assertEqual(len({row["run_id"] for row in report["rows"]}), 2)
        for summary in report["by_arm"].values():
            self.assertEqual(summary["independently_confirmed"], 1)
            self.assertEqual(summary["false_acceptances"], 0)
            self.assertEqual(summary["worker_attempts"], 2)
            self.assertEqual(summary["planner_calls"], 0)
            self.assertEqual(summary["verifier_calls"], 3)
            self.assertIsNone(summary["billed_cost"])
            self.assertIsNone(summary["actual_human_interventions"])
        with patch("mao.orchestration.benchmark.run_workflow", side_effect=AssertionError("Must not rerun")):
            resumed = self.run_suite()
        self.assertEqual(resumed, report)

    def test_blind_report_pilot_matrix(self):
        cases = {
            "pilot-simple": "Report the total of 2, 3, and 5 as a JSON object with key total.",
            "pilot-complex": "Source a has count 2 and budget 7; source b has count 3 and budget 9. "
                             "Report both sources, total_count, and the sorted conflicting budget values in conflict.",
            "pilot-fault": "Report the total of 2, 3, and 5 as a JSON object with key total.",
        }
        self.suite["cases"] = []
        for name, requirement in cases.items():
            contract, policy = copy.deepcopy((self.contract, self.policy))
            contract.update(request=requirement, goal=requirement, acceptance=[{"id": name, "description": requirement}])
            contract["signals"]["parallelizable"] = name == "pilot-complex"
            if name == "pilot-fault":
                policy["recovery"] = {"max_recoveries": 1, "reroute_on": ["QUOTA"]}
            self.suite["cases"].append({"id": name, "contract": contract, "policy": policy})
        self.suite["arms"].insert(1, {"id": "fixed", "planning": {"mode": "fixed", "template": "parallel"}})
        self.suite["max_runs"] = 9
        self.suite["auditor"]["mode"] = "blind_report"
        home = self.root / "empty-home"
        home.mkdir()
        with patch.dict(os.environ, {"PATH": str(self.root) + ":/usr/bin:/bin", "HOME": str(home),
                                     "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
                                     "MAO_PILOT_TEST_MARKER": "synthetic-env"}, clear=True):
            report = self.run_suite()
            with patch("mao.orchestration.benchmark.run_workflow", side_effect=AssertionError("Must not rerun")):
                self.assertEqual(self.run_suite(), report)
        self.assertEqual(report["status"], "finished", report)
        self.assertEqual(len(report["rows"]), 9)
        for row in report["rows"]:
            with self.subTest(case=row["case"], arm=row["arm"]):
                self.assertEqual(row["controller_status"], "completed", row)
                self.assertEqual(row["audit"]["verdict"], "pass", row)
                fault = row["case"] == "pilot-fault"
                complex_adaptive = row["case"] == "pilot-complex" and row["arm"] == "adaptive"
                self.assertEqual(row["runtime_recoveries"], int(fault), row)
                self.assertEqual(row["retired_attempts"], int(fault), row)
                self.assertEqual(row["command_calls"]["planner"], int(complex_adaptive), row)
                self.assertEqual(row["worker_attempts"], (4 if row["arm"] == "fixed" or complex_adaptive else 2)
                                 + int(fault), row)

    def test_blind_audit_detects_a_wrong_final_report(self):
        self.suite["auditor"]["mode"] = "blind_report"
        self.contract["request"] += " pilot-wrong-report"
        self.contract["acceptance"] = [{"id": "pilot-simple", "description": "Report an exact total of 10."}]
        with patch.dict(os.environ, MAO_PILOT_TEST_MARKER="synthetic-env"):
            report = self.run_suite()
        for row in report["rows"]:
            self.assertEqual(row["controller_status"], "completed", row)
            self.assertEqual(row["audit"]["verdict"], "fail", row)
        self.assertEqual({summary["false_acceptances"] for summary in report["by_arm"].values()}, {1})

    def test_blind_audit_does_not_guess_the_deliverable(self):
        observation = {"plan": {"nodes": [{"role": "reviewer", "depends_on": ["one", "two"]}]}}
        with self.assertRaisesRegex(ValidationError, "one final report producer"):
            _blind_report(self.store, {"observation": observation})
        observation["plan"]["nodes"][0]["depends_on"] = ["one"]
        observation["snapshot"] = {"nodes": {"one": {"status": "failed"}}}
        with self.assertRaisesRegex(ValidationError, "No accepted final report"):
            _blind_report(self.store, {"observation": observation})

    def test_cli_runs_and_replays_offline_quota_recovery(self):
        self.contract["request"] += " runtime-quota"
        self.policy["contract_digest"] = digest(self.contract)
        self.policy["recovery"] = {"max_recoveries": 1, "reroute_on": ["QUOTA"]}
        self.policy["launch"]["poll_interval"] = 1
        suite_path = self.root / "suite.json"
        suite_path.write_text(json.dumps(self.suite), encoding="utf-8")
        output = self.root / "cli-comparison"
        command = [sys.executable, "-m", "mao", "workflow", "benchmark",
                   "--suite", str(suite_path), "--output-dir", str(output), "--json"]
        denied = subprocess.run(command, capture_output=True, text=True, timeout=30)
        self.assertEqual(denied.returncode, 2, denied.stdout + denied.stderr)
        self.assertIn("--execute", denied.stderr)
        self.assertFalse(output.exists())

        def execute():
            result = subprocess.run([*command, "--execute"], capture_output=True, text=True, timeout=75)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return json.loads(result.stdout)

        report = execute()
        self.assertEqual(report["status"], "finished", report)
        self.assertEqual(len(report["rows"]), 2)
        for trial in report["rows"]:
            self.assertEqual(trial["controller_status"], "completed", trial)
            self.assertEqual(trial["audit"]["verdict"], "pass")
            self.assertEqual(trial["runtime_recoveries"], 1)
            self.assertEqual(trial["retired_attempts"], 1)
            self.assertEqual(trial["worker_attempts"], 3)
            self.assertEqual(trial["command_calls"]["planner"], 0)
        self.assertEqual(json.loads((output / "report.json").read_text(encoding="utf-8")), report)
        self.assertEqual(execute(), report)

    def test_failed_trials_are_kept_in_denominators_and_adaptive_can_repair(self):
        self.contract["request"] += " reject-initial"
        pending = self.run_suite()
        self.assertEqual(pending["status"], "waiting", pending)
        self.assertFalse((Path(pending["session"]).parent / "measurement.json").exists())
        self.assertEqual(self.run_suite(), pending)
        from mao.db import MaoStore

        MaoStore(Path(pending["state_dir"])).resolve_gate(pending["revision_approval"]["gate_id"], "approve")
        report = self.run_suite()
        direct = report["by_arm"]["direct"]
        adaptive = report["by_arm"]["adaptive"]
        self.assertEqual(direct["trials"], 1)
        self.assertEqual(direct["controller_completed"], 0)
        self.assertEqual(direct["independently_confirmed_rate"], 0.0)
        self.assertEqual(adaptive["independently_confirmed"], 1)
        self.assertEqual(adaptive["first_pass_confirmed"], 0)
        self.assertEqual(adaptive["planner_calls"], 1)
        self.assertEqual(adaptive["worker_attempts"], 3)
        self.assertEqual(next(row for row in report["rows"] if row["arm"] == "adaptive")["retired_attempts"], 1)

    def test_held_out_audit_detects_false_acceptance(self):
        self.contract["request"] += " reject-initial"
        self.policy["verifier"]["command"].append("unsafe-verifier")
        report = self.run_suite()
        for arm in report["by_arm"].values():
            self.assertEqual(arm["controller_completed"], 1)
            self.assertEqual(arm["independently_confirmed"], 0)
            self.assertEqual(arm["false_acceptances"], 1)
            self.assertEqual(arm["false_acceptance_rate_of_decisively_audited_completions"], 1.0)

    def test_auditor_failure_is_unknown_not_pass_and_is_never_blindly_retried(self):
        self.suite["auditor"]["command"].append("missing-audit")
        report = self.run_suite()
        for summary in report["by_arm"].values():
            self.assertEqual(summary["completed_but_unaudited"], 1)
            self.assertEqual(summary["false_acceptances"], 0)
            self.assertIsNone(summary["false_acceptance_rate_of_decisively_audited_completions"])
        self.assertTrue(all(row["audit_error"] for row in report["rows"]))
        self.assertEqual(self.run_suite(), report)

    def test_exact_grants_matrix_size_and_checker_independence_are_required(self):
        with self.assertRaises(ValidationError):
            run_benchmark(self.suite, self.root / "comparison", execute=False)
        for bad in (
            {**self.suite, "max_runs": 1},
            {**self.suite, "arms": self.suite["arms"] + [self.suite["arms"][0]], "max_runs": 3},
            {**self.suite, "auditor": {**self.suite["auditor"], "principal_id": "worker-a"}},
            {**self.suite, "auditor": {**self.suite["auditor"], "principal_id": self.policy["verifier"]["principal_id"]}},
            {**self.suite, "auditor": {**self.suite["auditor"], "command": self.policy["verifier"]["command"]}},
        ):
            with self.subTest(bad=bad["max_runs"]), self.assertRaises(ValidationError):
                validate_suite(bad)

    def test_changed_suite_cannot_mix_with_prior_results(self):
        self.run_suite()
        self.suite["auditor"]["timeout_sec"] += 1
        with self.assertRaises(ValidationError):
            self.run_suite()

    def test_interrupt_resumes_same_cell_and_marks_time_unknown(self):
        from mao.orchestration.automation import run_workflow

        interrupted = []

        def crash_once(*args, **kwargs):
            result = run_workflow(*args, **kwargs)
            if not interrupted:
                interrupted.append(True)
                raise RuntimeError("Interrupted after first workflow completed")
            return result

        with patch("mao.orchestration.benchmark.run_workflow", side_effect=crash_once), self.assertRaises(RuntimeError):
            self.run_suite()
        report = self.run_suite()
        direct = next(row for row in report["rows"] if row["arm"] == "direct")
        self.assertIsNone(direct["elapsed_seconds"])
        self.assertEqual(direct["worker_attempts"], 2)
        self.assertEqual(direct["command_calls"]["verifier"], 3)


class BenchmarkMetricTests(unittest.TestCase):
    def test_unknown_audits_do_not_inflate_quality_and_unknown_usage_is_not_cost(self):
        prototype = {
            "arm": "adaptive", "controller_status": "completed", "audit": None,
            "revisions": 1, "rejected_attempts": 0, "worker_attempts": 2,
            "command_calls": {"planner": 1, "verifier": 3}, "audit_calls": 1, "attention_events": 0,
            "model_usage": [{"reported": False}], "elapsed_seconds": None,
        }
        rows = [prototype, {**prototype, "audit": {"verdict": "fail"}, "elapsed_seconds": 3.0},
                {**prototype, "audit": {"verdict": "pass"}, "elapsed_seconds": 5.0},
                {**prototype, "controller_status": "needs_attention"}]
        summary = summarize(rows, [{"id": "adaptive"}])["adaptive"]
        self.assertEqual(summary["trials"], 4)
        self.assertEqual(summary["independently_confirmed_rate"], .25)
        self.assertEqual(summary["false_acceptance_rate_of_decisively_audited_completions"], .5)
        self.assertEqual(summary["completed_but_unaudited"], 1)
        self.assertEqual(summary["median_elapsed_seconds"], 4.0)
        self.assertIsNone(summary["worker_usage"])
        self.assertIsNone(summary["billed_cost"])

    def test_closed_unverified_runs_are_not_counted_as_accepted(self):
        row = {"arm": "direct", "controller_status": "completed", "run_status": "completed",
               "revisions": 1, "rejected_attempts": 0, "worker_attempts": 2,
               "command_calls": {"planner": 0, "verifier": 0}, "audit_calls": 1,
               "attention_events": 0, "model_usage": [], "elapsed_seconds": None}
        rows = [{**row, "final_acceptance": "unverified", "audit": {"verdict": "pass"}},
                {**row, "final_acceptance": "fail", "audit": {"verdict": "fail"}},
                {**row, "final_acceptance": "pass", "audit": {"verdict": "pass"}}]
        summary = summarize(rows, [{"id": "direct"}])["direct"]
        self.assertEqual(summary["controller_completed"], 3)
        self.assertEqual(summary["controller_accepted"], 1)
        self.assertEqual(summary["independently_confirmed"], 1)
        self.assertEqual(summary["false_acceptances"], 0)


if __name__ == "__main__":
    unittest.main()
