"""Workflow comparisons through isolated supervised workers and independent checks."""

from contextlib import closing
import json
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

from mao.errors import ValidationError
from mao.orchestration import learning, shadow
from tests import test_workflow_learning as fixtures
from tests.test_selector import BUILD


class WorkflowShadowTests(unittest.TestCase):
    setUp = fixtures.LearningTests.setUp
    stop_workers = fixtures.LearningTests.stop_workers
    run_session = fixtures.LearningTests.run_session
    snapshot = fixtures.LearningTests.snapshot

    def read(self, **filters):
        # Reuse this process's active connection. The subprocess test covers
        # CLI read-only snapshots without closing any of the writer's file locks.
        return shadow.report(self.store, details=True, **filters)

    def test_run_filter_and_nested_acceptance_read_share_one_snapshot(self):
        run = self.run_session("consistent")["run_id"]
        observe = shadow.observe_workflow
        trace = []

        def concurrent_commit(store, key):
            with store._connect() as nested:
                self.assertIs(nested, reader)
            with closing(sqlite3.connect(store.db_path)) as other, other:
                other.execute("UPDATE runs SET objective = 'changed' WHERE run_id = ?", (key,))
            return observe(store, key)

        with self.store._connect() as reader, patch.object(shadow, "observe_workflow", concurrent_commit):
            reader.set_trace_callback(trace.append)
            try:
                report = self.read(run_id=run)
            finally:
                reader.set_trace_callback(None)
        self.assertEqual(report["actual"]["outcomes"], {"verified": 2})
        self.assertTrue(any("workflow.shadow" in sql and "d.run_id = " in sql for sql in trace))
        self.assertEqual(self.read(run_id=run)["final_acceptance"], {"invalid": 1})

    def trained(self):
        frozen = learning.history(self.store, self.contract, self.policy)
        site = self.snapshot()["site"]
        for unit in site["agents"]:
            if unit["id"] not in ("worker-a", "worker-b"):
                continue
            profile = next(p for p in site["capability_profiles"] if p["id"] == unit["profile_id"])
            route = {**unit, "unit_id": unit["id"], "effort": "default"}
            node = {"role": "worker", "acceptance_ids": ["digest"]}
            key = learning.group_id(route, profile, "1.0.0", node, [BUILD])
            a = unit["id"] == "worker-a"
            frozen["groups"][key] = {"n": 40, "s": 25 if a else 39, "p90_seconds": 5,
                                     "ml": {"predicted_pass": 0.2 if a else 0.9, "status": "validated"}}
        return frozen

    def test_disagreement_scores_only_executed_worker_and_replay_is_readonly(self):
        self.contract["request"] += " codex-usage-fixture"
        with patch.object(learning, "history", return_value=self.trained()):
            run = self.run_session("shadow")
        self.assertEqual(run["status"], "completed", run)
        self.assertEqual(run["command_calls"], {"planner": 0, "verifier": 3})
        self.assertEqual(len(self.store.list_workers()), 2)
        with patch.object(learning, "history", side_effect=AssertionError("retrained")):
            self.assertEqual(self.run_session("shadow")["status"], "completed")
        report = self.read(role="worker")
        self.assertEqual(report["actual"]["dispatches"], 1)
        self.assertEqual(report["actual"]["outcomes"], {"verified": 1})
        self.assertEqual(report["actual"]["input_tokens"], 30)
        self.assertEqual(report["actual"]["output_tokens"], 3)
        self.assertEqual(report["actual"]["usage_reported"], 1)
        self.assertEqual(len(report["by_target"]), 1)
        self.assertEqual(report["by_target"][0]["model"], "worker-a")
        row = report["rows"][0]
        self.assertEqual(row["actual"]["unit_id"], "worker-a")
        self.assertEqual(row["votes"]["learning"]["unit_id"], "worker-b")
        self.assertEqual(row["votes"]["ml"]["unit_id"], "worker-b")
        self.assertEqual(report["pairs"]["baseline_vs_ml"]["rate"], 1)
        self.assertEqual(report["pairs"]["learning_vs_ml"]["rate"], 0)
        self.assertAlmostEqual(report["cohorts"][0]["calibration"]["ml_brier"], 0.64)
        for strategy in ("ml", "learning"):
            stats = report["strategies"][strategy]["actual_outcomes"]
            self.assertEqual(stats["disagreed"]["dispatches"], 1)
            self.assertIsNone(stats["agreed"]["graded_pass_rate"])
            self.assertFalse(report["cohorts"][0]["readiness"][strategy]["ready_for_controlled_trial"])
        cli = subprocess.run([sys.executable, "-m", "mao", "shadow", "workflow", "--role", "worker",
                              "--run", run["run_id"], "--details", "--state-dir", str(self.store.state_dir),
                              "--json"], capture_output=True, text=True)
        self.assertEqual(cli.returncode, 0, cli.stderr)
        self.assertEqual(json.loads(cli.stdout)["rows"], report["rows"])
        text = subprocess.check_output([sys.executable, "-m", "mao", "shadow", "workflow",
                                        "--state-dir", str(self.store.state_dir)], text=True)
        self.assertIn("dispatches=2", text)
        self.assertIn("worker-a", text)
        self.assertNotIn("worker-b", text)
        self.assertEqual(len(self.store.list_workers()), 2)

    def test_apply_uses_only_authorized_policy_and_keeps_negative_labels(self):
        self.routing["learning"]["mode"] = "apply"
        self.contract["request"] += " reject-initial"
        with patch.object(learning, "history", return_value=self.trained()):
            run = self.run_session("apply")
        self.assertEqual(run["status"], "needs_attention")
        data = self.read()
        self.assertEqual(data["actual"]["outcomes"], {"refuted": 1})
        self.assertEqual(data["strategies"]["learning"]["agreement"], 1)
        self.assertEqual(data["strategies"]["baseline"]["agreement"], 0)
        self.assertEqual(data["rows"][0]["actual"]["unit_id"], "worker-b")
        self.assertEqual(data["rows"][0]["executed_policy"], "learning")
        self.assertIsNone(data["actual"]["input_tokens"])

    def test_cold_start_final_failure_and_disabled_advice(self):
        self.policy["verifier"]["command"].append("fail-run")
        self.routing["learning"]["ml_advice"] = False
        self.assertEqual(self.run_session("failed")["status"], "run_verification_failed")
        report = self.read()
        self.assertEqual(report["final_acceptance"], {"fail": 1})
        self.assertEqual(report["actual"]["outcomes"], {"unverified": 2})
        self.assertIsNone(report["actual"]["graded_pass_rate"])
        self.assertEqual(report["strategies"]["learning"]["abstentions"], {"insufficient_history": 2})
        self.assertEqual(report["strategies"]["ml"]["abstentions"], {"disabled": 2})
        self.assertIsNone(report["pairs"]["baseline_vs_learning"]["rate"])
        self.assertEqual(self.read(task_family="coding")["runs"], 0)

    def test_quota_recovery_counts_costs_but_cannot_supply_extra_initial_votes(self):
        self.policy["recovery"] = {"max_recoveries": 1, "reroute_on": ["QUOTA"]}
        self.contract["request"] += " runtime-quota"
        run = self.run_session("recovery")
        self.assertEqual(run["status"], "completed", run)
        data = self.read()
        self.assertEqual(data["actual"]["outcomes"], {"operational": 1, "verified": 2})
        self.assertEqual(data["actual"]["dispatches"], 3)
        self.assertIn("QUOTA", data["rows"][0]["failure_classes"])
        self.assertEqual([r["revision"] for r in data["rows"]], [1, 2, 2])
        self.assertEqual(sum(g["readiness"]["learning"]["initial_runs"] for g in data["cohorts"]), 1)
        self.assertFalse(learning.history(self.store, self.contract, self.policy)["groups"])

    def test_registration_is_atomic_and_learning_off_records_nothing(self):
        original = shadow.record

        def fail_after_record(*args):
            original(*args)
            raise RuntimeError("abort before worker commit")

        with patch.object(shadow, "record", fail_after_record), self.assertRaises(RuntimeError):
            self.run_session("aborted")
        self.assertEqual(self.read()["rows"], [])
        self.assertEqual(self.store.list_workers(), [])
        del self.routing["learning"]
        self.assertEqual(self.run_session("off")["status"], "completed")
        self.assertEqual(self.read()["rows"], [])
        with self.assertRaises(ValidationError):
            self.read(role="unknown")

    def test_thresholds_require_distinct_graded_runs_and_count_effort_differences(self):
        rows = [{"run_id": str(i), "revision": 1, "outcome": "verified", "votes": {
            "baseline": {"unit_id": "a", "effort": "low"},
            "learning": {"unit_id": "a", "effort": "high" if i < 10 else "low"}}}
                for i in range(30)]
        def check(items):
            return shadow._readiness(items, "learning")["ready_for_controlled_trial"]

        self.assertTrue(check(rows))
        self.assertFalse(check(rows[1:] * 4))
        self.assertFalse(check(rows[1:] + [dict(rows[0], revision=2)]))
        self.assertFalse(check(rows + [dict(rows[0], run_id=str(i), outcome="unverified") for i in range(30, 40)]))
        rows[0]["votes"]["learning"] = rows[0]["votes"]["baseline"]
        self.assertFalse(check(rows))
