from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

from mao import registry, task_profiles
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.worker import WorkerManager
from mao.orchestration.automation_io import execute_json, read_json
from mao.orchestration.benchmark import (
    _blind_report, _validate_audit, replay_fallback, run_benchmark, summarize, validate_suite,
)
from mao.orchestration.context import build_context
from mao.orchestration.planning import create_plan
from mao.orchestration.schema import digest
from mao.orchestration.templates import instantiate
from tests import test_workflow_automation as fixtures


AUDITOR = Path(__file__).resolve().parent / "fixtures" / "workflow_auditor.py"
LEDGER_REQUEST = ("Reconcile the two approved ledgers. Report both source records, total_count, and "
                  "the sorted conflicting budget values in conflict.")


def grant_ledgers(policy):
    items = [{"id": f"ledger-{key}", "kind": "evidence", "status": "verified",
              "source": f"private-ledger-{key}", "sensitivity": "internal", "priority": 100,
              "content": json.dumps({key: {"count": count, "budget": budget}})}
             for key, count, budget in (("a", 2, 7), ("b", 3, 9))]
    policy["source_evidence"] = {"items": items, "by_role": {"worker": ["ledger-a", "ledger-b"]}}
    policy["planner"]["command"].append("source-evidence")
    return {"items": items}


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

    def pinned_suite(self, *cases):
        self.suite.update(
            arms=[{"id": name, "unit_id": f"worker-{name}", "planning": {"mode": "fixed", "template": "solo"}}
                  for name in ("a", "b")],
            cases=[], max_runs=2 * len(cases),
        )
        for name in cases:
            contract, policy = copy.deepcopy((self.contract, self.policy))
            contract["budget"]["max_replans"] = 0
            contract["request"] += " " + name
            if name == "unverified-evidence":
                contract["acceptance"][0]["id"] = "evidence"
                policy["verifier"]["command"].append(name)
            if name == "false-accept":
                contract["request"] += " reject-worker-a"
                policy["verifier"]["command"].append("unsafe-verifier")
            if name == "blocked":
                policy["routing"]["inputs"]["evidence"].pop("worker-a")
            policy["routing"]["record_evidence"] = True
            policy["contract_digest"] = digest(contract)
            self.suite["cases"].append({"id": name, "contract": contract, "policy": policy})

    def test_cli_replays_verified_fallback_without_side_effects(self):
        self.contract["request"] += " codex-usage-fixture"
        self.policy["pricing"] = {
            "currency": "USD", "as_of": "2026-01-01", "commands": {"verifier": 0.01, "auditor": 0.05},
            "rates": [{"provider": "codex", "model": "worker-a", "input": 2, "output": 5},
                      {"provider": "codex", "model": "worker-b", "input": 20, "output": 50}],
        }
        self.policy["routing"]["learning"] = {"mode": "shadow", "analysis_project": "test-pair"}
        self.pinned_suite("pass", "reject-worker-a")
        report = self.run_suite()
        output = self.root / "comparison"
        self.assertEqual(report["status"], "finished")
        self.assertEqual([r["first_attempt"]["outcome"] for r in report["rows"]],
                         ["accepted", "accepted", "verified_fail", "accepted"])
        self.assertTrue(all(r["first_attempt"]["cli_version"] == "1.0.0" for r in report["rows"]))
        self.assertAlmostEqual(report["rows"][2]["workflow_usd"], 0.010075)
        self.assertAlmostEqual(report["rows"][2]["cost"]["estimated_total"], 0.060075)

        # Aggregates are expendable. Only the ledger and its frozen measurements authorize replay.
        (output / "report.json").write_text("{}", encoding="utf-8")
        suite_path = self.root / "suite.json"
        suite_path.write_text(json.dumps(self.suite), encoding="utf-8")
        command = [sys.executable, "-m", "mao", "workflow", "benchmark", "--suite", str(suite_path),
                   "--output-dir", str(output), "--state-dir", str(self.root / "unused"), "--json",
                   "--replay-fallback", "a", "b"]

        def snapshot():
            return {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in output.rglob("*")}

        before = snapshot()
        with patch("mao.orchestration.benchmark.run_workflow", side_effect=AssertionError), \
             patch("mao.orchestration.benchmark.MaoStore", side_effect=AssertionError), \
             patch("mao.orchestration.benchmark.Journal", side_effect=AssertionError), \
             patch("mao.orchestration.benchmark.session_lock", side_effect=AssertionError), \
             patch("mao.orchestration.learning.eligible_samples", side_effect=AssertionError), \
             patch("subprocess.Popen", side_effect=AssertionError), patch("socket.socket", side_effect=AssertionError):
            summary = replay_fallback(self.suite, output, "a", "b")
            reverse = replay_fallback(self.suite, output, "b", "a")
        self.assertEqual((summary["primary"], summary["fallback"]), ("a", "b"))
        self.assertEqual((summary["pairs"], summary["triggers"], summary["rescued"]), (2, 1, 1))
        self.assertEqual(summary["rescue_rate"], 1)
        self.assertEqual(summary["confirmation_rate_replay"], 1)
        self.assertAlmostEqual(summary["usd_replay"], 0.0309)
        self.assertAlmostEqual(summary["usd_experiment"], 0.24165)
        self.assertEqual(reverse["status"], "no_verified_failures")
        self.assertEqual(reverse["usd_replay"], summary["usd_b"])
        self.assertIsNone(reverse["rescue_rate"])
        for _ in range(2):
            cli = subprocess.run(command, capture_output=True, text=True, timeout=30)
            self.assertEqual(cli.returncode, 0, cli.stderr)
            self.assertEqual(json.loads(cli.stdout), summary)
            for private in (str(self.root), "reject-worker-a", "worker-a", "dispatch_id", "audit_error"):
                self.assertNotIn(private, cli.stdout)
        human = subprocess.run([arg for arg in command if arg != "--json"], capture_output=True, text=True, timeout=30)
        self.assertEqual(human.returncode, 0, human.stderr)
        self.assertIn("Offline fallback   a -> b", human.stdout)
        self.assertIn("Rescued 1/1 (100.0%)", human.stdout)
        self.assertIn("0.0309", human.stdout)
        denied = subprocess.run([*command, "--execute"], capture_output=True, text=True, timeout=30)
        self.assertEqual(denied.returncode, 2)
        self.assertFalse((self.root / "unused").exists())
        self.assertEqual(snapshot(), before)
        with patch("mao.orchestration.benchmark.run_workflow", side_effect=AssertionError):
            self.assertEqual(self.run_suite(), report)

    def test_fallback_only_triggers_on_eligible_negative_receipts(self):
        self.pinned_suite("reject-initial", "unverified-evidence", "runtime-quota", "false-accept", "blocked")
        report = self.run_suite()
        by_case = {r["case"]: r for r in report["rows"] if r["arm"] == "a"}
        for case in ("reject-initial", "unverified-evidence"):
            self.assertEqual(by_case[case]["final_acceptance"], "unverified")
            self.assertEqual(by_case[case]["rejected_attempts"], 1)
        self.assertEqual(by_case["reject-initial"]["first_attempt"]["outcome"], "verified_fail")
        self.assertEqual(by_case["unverified-evidence"]["first_attempt"]["outcome"], "unknown")
        self.assertEqual(by_case["runtime-quota"]["first_attempt"]["reason"], "quota")
        self.assertEqual(by_case["false-accept"]["audit"]["verdict"], "fail")
        self.assertEqual(by_case["blocked"]["first_attempt"]["reason"], "not_dispatched")
        summary = replay_fallback(self.suite, self.root / "comparison", "a", "b")
        self.assertEqual((summary["pairs"], summary["triggers"], summary["rescued"]), (5, 1, 0))
        self.assertEqual(summary["unknown_a"], 3)
        self.assertEqual(summary["unknown_reasons_a"], {"not_dispatched": 1, "quota": 1, "unverified": 1})
        self.assertEqual(summary["false_acceptances_a"], 1)
        self.assertEqual(summary["confirmed_replay"], 0)
        self.assertEqual(summary["rescue_rate"], 0)
        self.assertIsNone(summary["usd_replay"])
        self.assertIsNone(summary["usd_experiment"])

    def test_blind_audit_without_accepted_report_preserves_verified_failure(self):
        self.pinned_suite("reject-initial")
        self.suite["auditor"]["mode"] = "blind_report"
        report = self.run_suite()
        self.assertTrue(all(r["audit"] is None and not r["audit_calls"] for r in report["rows"]))
        summary = replay_fallback(self.suite, self.root / "comparison", "a", "b")
        self.assertEqual(summary["triggers"], 1)
        self.assertEqual(summary["rescued"], 0)
        self.assertEqual(summary["trigger_unknown"], 0)

    def test_fallback_pairs_rotated_arms_and_separates_unpriced_audits(self):
        self.contract["request"] += " codex-usage-fixture"
        self.policy["pricing"] = {
            "currency": "USD", "as_of": "2026-01-01", "commands": {"verifier": 0},
            "rates": [{"provider": "codex", "model": name, "input": 2, "output": 5}
                      for name in ("worker-a", "worker-b")],
        }
        self.pinned_suite("reject-worker-a")
        self.suite["arms"].append({"id": "routed", "planning": {"mode": "fixed", "template": "solo"}})
        self.suite.update(repetitions=2, max_runs=6)
        report = self.run_suite()
        self.assertEqual([r["arm"] for r in report["rows"]], ["a", "b", "routed", "b", "routed", "a"])
        summary = replay_fallback(self.suite, self.root / "comparison", "a", "b")
        self.assertEqual((summary["pairs"], summary["triggers"], summary["rescued"]), (2, 2, 2))
        self.assertEqual((summary["cases"], summary["trigger_cases"]), (1, 1))
        self.assertIsNone(summary["case_bootstrap_interval_95"])
        self.assertAlmostEqual(summary["usd_replay"], 0.0003)
        self.assertIsNone(summary["usd_experiment"])
        self.assertEqual(summary["required_workflows_experiment"], 4)
        self.assertEqual(summary["pricing_coverage_experiment"], 0)

    def test_matrix_reuses_measurements_only_for_the_same_suite(self):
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
            self.assertEqual(self.run_suite(), report)
            self.suite["auditor"]["timeout_sec"] += 1
            with self.assertRaisesRegex(ValidationError, "Benchmark suite or location changed"):
                self.run_suite()

    def test_route_comparison_keeps_other_limits_matched(self):
        record = self.policy["routing"]["inputs"]["evidence"]["worker-a"]["default"]
        record["stats"][fixtures.BUILD]["s"] = 16
        self.suite["arms"] = [{"id": strategy, "strategy": strategy,
                               "planning": {"mode": "fixed", "template": "direct"}}
                              for strategy in ("first_fit", "quality")]
        rows = self.run_suite()["rows"]
        self.assertEqual(len({row["policy_comparison_digest"] for row in rows}), 1)
        self.assertEqual({row["strategy"]: row["decisions"][0]["nodes"]["execute"]["unit_id"]
                          for row in rows}, {"first_fit": "worker-a", "quality": "worker-b"})

    def test_priced_pinned_and_routed_arms(self):
        self.contract["request"] += " codex-usage-fixture"
        self.policy["pricing"] = {
            "currency": "USD", "as_of": "2026-01-01", "commands": {"verifier": 0, "auditor": 0.01},
            "rates": [{"provider": "codex", "model": "worker-a", "input": 2, "output": 5}],
        }
        self.suite["arms"] = [
            {"id": "single", "planning": {"mode": "fixed", "template": "solo"}, "unit_id": "worker-a"},
            {"id": "static", "strategy": "first_fit", "planning": {"mode": "fixed", "template": "direct"}},
            {"id": "quality", "strategy": "quality", "planning": {"mode": "fixed", "template": "direct"}},
        ]
        self.suite["max_runs"] = 3
        report = self.run_suite()
        self.assertEqual(len(report["paired"]), 2)
        self.assertEqual(report["paired"][0]["baseline"], "single")
        self.assertIsNone(report["paired"][0]["case_bootstrap_interval_95"])
        self.assertIsNone(report["paired"][0]["mean_usd_delta"])
        self.assertAlmostEqual(report["by_arm"]["single"]["estimated_usd_per_confirmation"], 0.010075)
        self.assertIsNone(report["by_arm"]["quality"]["estimated_total_usd"])
        self.assertEqual(self.run_suite(), report)

    def test_blind_report_pilot_matrix(self):
        cases = {
            "pilot-simple": "Report the total of 2, 3, and 5 as a JSON object with key total.",
            "pilot-complex": LEDGER_REQUEST,
            "pilot-fault": "Report the total of 2, 3, and 5 as a JSON object with key total.",
        }
        self.suite["cases"] = []
        for name, requirement in cases.items():
            contract, policy = copy.deepcopy((self.contract, self.policy))
            contract.update(request=requirement, goal=requirement, acceptance=[{"id": name, "description": requirement}])
            contract["signals"]["parallelizable"] = name == "pilot-complex"
            if name == "pilot-complex":
                grant_ledgers(policy)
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
                self.assertEqual(len(row["worker_usage"]), row["worker_attempts"], row)
                self.assertEqual(sum(not sample["reported"] for sample in row["worker_usage"]), int(fault), row)
        for summary in report["by_arm"].values():
            self.assertEqual(summary["worker_usage_unreported_attempts"], 1)
            reported = summary["worker_attempts"] - 1
            self.assertEqual(summary["worker_usage_reports"], reported)
            self.assertEqual(summary["worker_usage"], {"input_tokens": 12 * reported, "output_tokens": 3 * reported})
            self.assertIsNone(summary["billed_cost"])

    def test_four_arm_ledger_comparison_measures_reduced_wait(self):
        self.contract.update(request=LEDGER_REQUEST, goal=LEDGER_REQUEST,
                             acceptance=[{"id": "pilot-complex", "description": LEDGER_REQUEST}])
        self.contract["signals"]["parallelizable"] = True
        self.contract["budget"].update(max_agent_calls=4, max_replans=0)
        # Use timed polls so a fast CI runner cannot exhaust the step cap while the fake I/O sleeps.
        self.policy["launch"].update(poll_interval=1, max_steps=30)
        self.suite["cases"][0]["id"] = "ledger"
        self.suite["arms"][0] = {"id": "fixed", "planning": {"mode": "fixed", "template": "parallel"}}
        self.suite["auditor"]["mode"] = "blind_report"
        catalog = grant_ledgers(self.policy)
        direct = instantiate("direct", self.contract)
        direct[0]["evidence_ids"] = self.policy["source_evidence"]["by_role"]["worker"]
        plan = create_plan(self.contract, {"template": "direct", "rationale": "Compile only", "nodes": direct})
        plain = LEDGER_REQUEST + "\n\n## Source data\n\n" + json.dumps(catalog["items"])
        compiled = build_context(plan, "execute", catalog, explicit_sources=True)["brief"]
        waits_by_arm = {}

        def wait_span(store, run_id):
            files = [Path(task["task_dir"]) / "ledger-waits.json" for task in store.list_tasks(run_id)]
            waits = [entry for path in files if path.is_file() for entry in read_json(path)]
            self.assertEqual(sorted(name for name, _, _ in waits), ["ledger-a", "ledger-b"])
            return max(end for _, _, end in waits) - min(start for _, start, _ in waits)

        with patch.dict(os.environ, MAO_PILOT_TEST_MARKER="synthetic-env", MAO_PILOT_LEDGER_WAIT="1"):
            for arm, brief in (("legacy", plain), ("compile-only", compiled)):
                state_dir = self.root / arm
                store = MaoStore(state_dir)
                task_dir = self.root / f"trial-{arm}"
                task_dir.mkdir()
                brief_path = task_dir / "TASK.md"
                brief_path.write_text(brief, encoding="utf-8")
                result_path = task_dir / "result.md"
                run = store.create_run(f"benchmark-{arm}", run_id=f"run-{arm}")
                task = store.create_task(run["run_id"], "ledger", str(brief_path), task_dir=str(task_dir),
                                         result_file=str(result_path))
                spec = task_profiles.render_profile("report", task["task_id"])
                store.set_task_spec(task["task_id"], spec)
                store.register_workspace(task["task_id"], "task_dir", str(task_dir))
                launched = WorkerManager(store).start_worker(
                    task["task_id"], adapter="codex", model="worker-a",
                    workspace_id=task["task_id"], wait=True,
                    timeout_sec=self.policy["launch"]["timeout_sec"],
                    stall_timeout_sec=self.policy["launch"]["stall_timeout_sec"],
                )
                dispatch_id = launched["dispatch"]["dispatch_id"]
                self.assertEqual(launched["dispatch"]["status"], "unverified", launched)
                self.assertEqual(len(store.list_dispatches(run_id=run["run_id"])), 1)
                store.ingest_outcome(dispatch_id)
                store.collect_outcome(dispatch_id)
                subject = store.get_outcome(dispatch_id)["subject_digest"]
                payload = {"acceptance": self.contract["acceptance"],
                           "report": read_json(result_path)["summary"]}
                request = {"phase": "benchmark_blind_report", "subject_digest": digest(payload), **payload}
                auditor = self.suite["auditor"]
                audit = execute_json(auditor["command"], request, self.root, auditor["timeout_sec"])
                _validate_audit(audit, request)
                self.assertEqual(audit["verdict"], "pass", audit)
                store.review_outcome(dispatch_id, "review", subject, auditor["principal_id"], "pass",
                                     notes=audit["evidence"])
                store.finish_outcome_dispatch(dispatch_id, seal=store.get_outcome(dispatch_id)["candidate_seal"],
                                              notes=audit["evidence"])
                store.verify_settled_outcome(dispatch_id)
                waits_by_arm[arm] = wait_span(store, run["run_id"])
            report = self.run_suite()
        self.assertEqual(report["status"], "finished", report)
        for row in report["rows"]:
            self.assertEqual(row["audit"]["verdict"], "pass", row)
            self.assertEqual(row["final_acceptance"], "pass", row)
            self.assertEqual(row["worker_attempts"], 4, row)
            self.assertEqual(row["command_calls"]["planner"], int(row["arm"] == "adaptive"), row)
            store = MaoStore(Path(row["result_path"]).parent / "state")
            waits_by_arm[row["arm"]] = wait_span(store, row["run_id"])
        print("Ledger I/O span (seconds): " + ", ".join(f"{arm}={span:.2f}" for arm, span in waits_by_arm.items()))
        for arm in ("fixed", "adaptive"):
            self.assertLess(waits_by_arm[arm], min(waits_by_arm["legacy"], waits_by_arm["compile-only"]) - 1,
                            waits_by_arm)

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
        self.assertEqual(summary["worker_usage_reports"], 0)
        self.assertEqual(summary["worker_usage_unreported_attempts"], 8)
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
