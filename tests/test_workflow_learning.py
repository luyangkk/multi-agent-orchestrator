"""Integration tests use temporary managed CLI fixtures, never account quota."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import subprocess
import sys
import unittest
from unittest.mock import patch

from mao import registry
from mao.errors import ValidationError
from mao.orchestration import advisor, dataset, learning
from mao.orchestration.automation import preview_workflow, run_workflow, validate_policy
from mao.orchestration.schema import digest, example_contract
from tests import test_workflow_automation as fixtures
from tests.test_selector import BUILD


class LearningTests(unittest.TestCase):
    stop_workers = fixtures.AutomaticWorkflowTests.stop_workers

    def setUp(self):
        fixtures.AutomaticWorkflowTests.setUp(self)
        self.routing = self.policy["routing"]
        self.routing.update(record_evidence=True, learning={"mode": "shadow", "ml_advice": True})
        self.policy["planning"] = {"mode": "fixed", "template": "direct"}
        self.report = {"local": {"agents": {"codex": {
            "binary_found": True, "headless_supported": True, "version": "1.0.0"}}}}

    def run_session(self, key):
        self.policy["contract_digest"] = digest(self.contract)
        return run_workflow(self.store.state_dir, self.contract, self.policy, self.root / key, execute=True)

    def snapshot(self):
        return registry.snapshot(self.store, "test", self.report, self.routing["inputs"])

    def preview(self):
        self.policy["contract_digest"] = digest(self.contract)
        return preview_workflow(self.contract, self.policy, self.snapshot(), store=self.store)

    def test_new_sessions_learn_and_replay_keeps_original_decision(self):
        self.contract["request"] += " reject-initial"
        for i in range(5):
            failed = self.run_session(str(i))
            self.assertEqual(failed["status"], "needs_attention", failed)
            self.assertEqual(failed["decisions"][0]["learning"]["fallback"], "insufficient_history")
        preview = self.preview()
        self.assertEqual(preview["routes"]["execute"]["unit_id"], "worker-a")
        choices = preview["decision"]["learning"]["nodes"]["execute"]
        self.assertEqual(choices["proposed"]["unit_id"], "worker-b")
        self.assertEqual(choices["baseline"]["unit_id"], "worker-a")
        history = next(c for c in choices["candidates"] if c["unit_id"] == "worker-a")
        self.assertEqual((history["n"], history["s"]), (5, 0))
        self.assertEqual(history["ml"]["status"], "insufficient_history")
        self.assertAlmostEqual(history["base_margin"] - history["ranking_margin"], 0.1)
        self.assertEqual(self.run_session("4")["decisions"], failed["decisions"])
        self.assertEqual(len(self.store.list_dispatches()), 5)
        diagnostics = dataset.status(self.store)
        self.assertTrue(diagnostics["groups"][0]["feedback_ready"])
        self.assertEqual(diagnostics["groups"][0]["ml"]["status"], "insufficient_history")
        self.routing["learning"]["mode"] = "apply"
        self.contract["request"] = "Summarize the test fixture."
        result = self.run_session("learned")
        self.assertEqual(result["status"], "completed", result)
        decision = result["decisions"][0]
        self.assertTrue(decision["learning"]["applied"])
        self.assertEqual(decision["nodes"]["execute"]["unit_id"], "worker-b")
        self.assertEqual(result["decisions"], self.run_session("learned")["decisions"])
        # Existing qualification gates still win over the new preferences.
        self.routing["inputs"]["evidence"]["worker-b"]["default"]["stats"][BUILD]["s"] = 0
        self.assertEqual(self.preview()["routes"]["execute"]["unit_id"], "worker-a")

    def test_success_requires_final_acceptance_and_never_uses_worker_claims(self):
        self.policy["verifier"]["command"].append("fail-run")
        result = self.run_session("rejected")
        self.assertEqual(result["status"], "run_verification_failed", result)
        history = learning.history(self.store, self.contract, self.policy)
        self.assertEqual(history["groups"], {})
        self.assertEqual(history["excluded"], {"no_final_acceptance": 2})
        self.contract["request"] += " runtime-quota"
        self.run_session("quota")
        self.assertFalse(learning.history(self.store, self.contract, self.policy)["groups"])

    def test_context_isolation_age_and_readonly_cli(self):
        self.contract["request"] += " codex-usage-fixture"
        self.assertEqual(self.run_session("verified")["status"], "completed")
        def sample():
            node = self.preview()["decision"]["learning"]["nodes"]["execute"]
            return next(c for c in node["candidates"] if c["unit_id"] == "worker-a")

        self.assertEqual(sample()["mean_tokens"], 33)
        self.assertEqual(sample()["s"], 1)
        with patch.object(advisor, "train", side_effect=RuntimeError("optional model unavailable")):
            self.assertEqual(sample()["ml"], {"status": "unavailable"})
        args = [sys.executable, "-m", "mao", "workflow", "optimize",
                "--state-dir", str(self.store.state_dir), "--json"]
        for key, value in (("policy", self.policy), ("contract", self.contract), ("snapshot", self.snapshot())):
            path = self.root / (key + ".json")
            path.write_text(json.dumps(value))
            args.extend(["--" + key, str(path)])
        result = subprocess.run(args, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["advisory_only"])
        self.assertEqual(len(self.store.list_dispatches()), 2)
        with patch.object(learning, "datetime") as clock:
            clock.now.return_value = datetime.now(timezone.utc) + timedelta(days=61)
            self.assertEqual(sample()["n"], 0)
        self.report["local"]["agents"]["codex"]["version"] = "2.0.0"
        self.assertEqual(sample()["n"], 0)
        self.report["local"]["agents"]["codex"]["version"] = "1.0.0"
        self.contract["acceptance"][0]["description"] += " Additional check."
        self.assertEqual(sample()["n"], 0)

    def test_learning_grants_are_explicit_and_bounded(self):
        for change in ({"mode": "silent"}, {"window_days": 61}, {"window_days": True},
                       {"ml_advice": 1}, {"auto_promote": True}):
            policy = deepcopy(self.policy)
            policy["routing"]["learning"].update(change)
            with self.assertRaises(ValidationError):
                validate_policy(policy, self.contract)
        self.routing["record_evidence"] = False
        with self.assertRaises(ValidationError):
            validate_policy(self.policy, self.contract)

    def test_opposing_ml_preference_never_changes_optimizer_input_or_selection(self):
        self.routing["learning"]["mode"] = "apply"
        snapshot = self.snapshot()
        groups = {}
        for unit in snapshot["site"]["agents"]:
            if unit["id"] not in ("worker-a", "worker-b"):
                continue
            profile = next(p for p in snapshot["site"]["capability_profiles"] if p["id"] == unit["profile_id"])
            route = {**unit, "unit_id": unit["id"], "effort": "default"}
            node = {"role": "worker", "acceptance_ids": ["digest"]}
            key = learning.group_id(route, profile, "1.0.0", node, [BUILD])
            groups[key] = {"n": 40, "s": 39 if unit["id"] == "worker-a" else 32, "p90_seconds": 5,
                           "ml": {"predicted_pass": 0.2 if unit["id"] == "worker-a" else 0.9}}
        frozen = {"groups": groups, "min_runs": 5, "ml_advice": True}
        with patch.object(learning, "history", return_value=frozen):
            with_advice = self.preview()
            node = with_advice["decision"]["learning"]["nodes"]["execute"]
            self.assertEqual(node["ml_preference"]["unit_id"], "worker-b")
            self.assertEqual(with_advice["routes"]["execute"]["unit_id"], "worker-a")
            frozen["ml_advice"] = False
            for stats in groups.values():
                del stats["ml"]
            without = self.preview()
            for key in ("routes", "assignments", "plan"):
                self.assertEqual(with_advice[key], without[key])

    def test_parallel_slices_contribute_one_observation_per_run_and_group(self):
        self.routing["units"].remove("worker-b")
        self.policy["planning"]["template"] = "parallel"
        result = self.run_session("parallel")
        self.assertEqual(result["status"], "completed", result)
        frozen = learning.history(self.store, self.contract, self.policy)
        self.assertEqual(frozen["excluded"]["same_run"], 1)
        summary = dataset.status(self.store)
        self.assertEqual(summary["eligible"], 3)
        self.assertEqual(summary["excluded"], frozen["excluded"])
        self.assertEqual(len(frozen["groups"]), 3)
        self.assertTrue(all(stats["n"] == 1 for stats in frozen["groups"].values()))


class AdvisorTests(unittest.TestCase):
    def test_holdout_only_feature_cannot_become_validated_during_refit(self):
        rows = self.examples()
        for sample in rows[-10:]:
            sample["features"].append("tool=network")
        model = advisor.train(rows)
        self.assertEqual(model["status"], "validated")
        contract = example_contract()
        contract["scope"]["tools"].append("network")
        self.assertEqual(advisor.advise(model, contract)["status"], "unseen_features")

    def examples(self):
        observations = []
        for i in range(40):
            contract = example_contract()
            contract["signals"]["coupling"] = "low" if i % 2 else "high"
            observations.append({"features": advisor.features(contract), "passed": bool(i % 2),
                                 "started": i, "available": i + 0.5})
        return observations

    def test_contextual_regression_beats_constant_on_future_examples(self):
        rows = self.examples()
        model = advisor.train(rows)
        self.assertEqual(model["status"], "validated")
        self.assertEqual(model, advisor.train(list(reversed(rows))))
        self.assertLess(model["brier"], model["baseline_brier"] - 0.01)
        contract = example_contract()
        result = advisor.advise(model, contract)
        self.assertGreater(result["predicted_pass"], 0.7)
        self.assertNotIn("weights", result)
        contract["signals"]["coupling"] = "high"
        self.assertLess(advisor.advise(model, contract)["predicted_pass"], 0.3)
        contract["signals"]["task_type"] = "design"
        self.assertEqual(advisor.advise(model, contract)["status"], "unseen_features")

    def test_no_advice_on_leakage_or_regression(self):
        rows = self.examples()
        for row in rows[:10]:
            row["available"] = 50
        self.assertEqual(advisor.train(rows)["status"], "insufficient_validation")
        rows = self.examples()
        for row in rows[-10:]:
            row["passed"] = not row["passed"]
        self.assertEqual(advisor.train(rows)["status"], "no_improvement")
